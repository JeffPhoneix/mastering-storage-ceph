// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef ROCKSDB_BINNED_LRU_CACHE
#define ROCKSDB_BINNED_LRU_CACHE

#include <string>
#include <mutex>
#include <boost/circular_buffer.hpp>

#include "ShardedCache.h"
#include "common/dout.h"
#include "include/ceph_assert.h"
#include "common/ceph_context.h"
#include "common/admin_socket.h"

namespace rocksdb_cache {

// LRU cache implementation

// An entry is a variable length heap-allocated structure.
// Entries are referenced by cache and/or by any external entity.
// The cache keeps all its entries in table. Some elements
// are also stored on LRU list.
//
// BinnedLRUHandle can be in these states:
// 1. Referenced externally AND in hash table.
//  In that case the entry is *not* in the LRU. (refs > 1 && in_cache == true)
// 2. Not referenced externally and in hash table. In that case the entry is
// in the LRU and can be freed. (refs == 1 && in_cache == true)
// 3. Referenced externally and not in hash table. In that case the entry is
// in not on LRU and not in table. (refs >= 1 && in_cache == false)
//
// All newly created BinnedLRUHandles are in state 1. If you call
// BinnedLRUCacheShard::Release
// on entry in state 1, it will go into state 2. To move from state 1 to
// state 3, either call BinnedLRUCacheShard::Erase or BinnedLRUCacheShard::Insert with the
// same key.
// To move from state 2 to state 1, use BinnedLRUCacheShard::Lookup.
// Before destruction, make sure that no handles are in state 1. This means
// that any successful BinnedLRUCacheShard::Lookup/BinnedLRUCacheShard::Insert have a
// matching
// RUCache::Release (to move into state 2) or BinnedLRUCacheShard::Erase (for state 3)

// RocksDBStore 选择分桶缓存时从这里创建实例，负位数表示按容量推算分片数。
std::shared_ptr<rocksdb::Cache> NewBinnedLRUCache(
    CephContext *c,
    const std::string& name,
    size_t capacity,
    int num_shard_bits = -1,
    bool strict_capacity_limit = false,
    double high_pri_pool_ratio = 0.0);

// Derives from rocksdb::Cache::Handle, the opaque type RocksDB hands back to
// its callers, so that converting between the two needs no reinterpret_cast.
// The base is empty, so this does not change the layout.
// 一个句柄同时承载键值、哈希链和淘汰链，是否在表与是否可淘汰分别判断。
struct BinnedLRUHandle : public rocksdb::Cache::Handle {
  // 指向最近入链时的计数器，窗口轮转后仍可向原桶扣账。
  std::shared_ptr<uint64_t> age_bin;
  // 保存调用方交入的对象地址，句柄只复制键的内容。
  rocksdb::Cache::ObjectPtr value;
  // 借用 RocksDB 的辅助接口，释放时按需调用其中的删除函数。
  const rocksdb::Cache::CacheItemHelper* helper;
  // 同一哈希桶内的后继，与淘汰顺序无关。
  BinnedLRUHandle* next_hash;
  // 沿淘汰链指向更新的一项，摘链后还可串起待释放对象。
  BinnedLRUHandle* next;
  // 指向较旧的邻居，离开淘汰链后清空。
  BinnedLRUHandle* prev;
  // 容量核算采用调用方给出的字节数，未另加键和句柄开销。
  size_t charge;  // TODO(opt): Only allow uint32_t?
  // 键副本的有效字节数，不依赖字符串终止符。
  size_t key_length;
  // 在表时包含一份缓存引用，脱表后剩余的都是外部引用。
  uint32_t refs;     // a number of refs to this entry
                     // cache itself is counted as 1

  // Include the following flags:
  //   in_cache:    whether this entry is referenced by the hash table.
  //   is_high_pri: whether this entry is high priority entry.
  //   in_high_pri_pool: whether this entry is in high-pri pool.
  // 四个位分别记录在表、请求高优先级、所在池和曾经命中。
  char flags;

  // 保留完整哈希，扩桶和按句柄归还都无需重新散列。
  uint32_t hash;     // Hash of key(); used for fast sharding and comparisons

  // 独立分配的键副本随句柄释放，原切片可先失效。
  char* key_data = nullptr;  // Beginning of key

  // 返回借用的键视图，使用期限不能超过其底层存储。
  rocksdb::Slice key() const {
    // For cheaper lookups, we allow a temporary Handle object
    // to store a pointer to a key in "value".
    // 自指是临时查询句柄的特殊约定，此时值字段存放切片地址。
    if (next == this) {
      return *(reinterpret_cast<rocksdb::Slice*>(value));
    } else {
      // 常规条目按原长度还原二进制键。
      return rocksdb::Slice(key_data, key_length);
    }
  }

  // 判断缓存是否持有一份引用，归还时据此决定能否重新入链。
  bool InCache() { return flags & 1; }
  // 记录插入者指定的优先级，降入普通池后仍保留。
  bool IsHighPri() { return flags & 2; }
  // 摘链时据此选择要扣减的池或年龄桶。
  bool InHighPriPool() { return flags & 4; }
  // 命中位只记录历史，当前入池判断读取的是优先级位。
  bool HasHit() { return flags & 8; }

  // 增删索引时单独更新缓存持有标志，引用计数由调用方另行维护。
  void SetInCache(bool in_cache) {
    if (in_cache) {
      flags |= 1;
    } else {
      flags &= ~1;
    }
  }

  // 只有显式指定高优先级才设置此位，其他等级共用普通路径。
  void SetPriority(rocksdb::Cache::Priority priority) {
    if (priority == rocksdb::Cache::Priority::HIGH) {
      flags |= 2;
    } else {
      flags &= ~2;
    }
  }

  // 调整实际归属时保留原始优先级，重新入链时仍可再次进入高优先级池。
  void SetInHighPriPool(bool in_high_pri_pool) {
    if (in_high_pri_pool) {
      flags |= 4;
    } else {
      flags &= ~4;
    }
  }

  // 一次成功查找就会留下命中标志。
  void SetHit() { flags |= 8; }

  // 销毁时必须没有外部持有者，允许表析构时仍保留缓存的最后一份引用。
  void Free() {
    ceph_assert((refs == 1 && InCache()) || (refs == 0 && !InCache()));
    // 只有提供删除回调时才委托 RocksDB 释放值。
    if (helper && helper->del_cb) {
      // 本实现没有传入自定义分配器，值的清理由回调完成。
      (*helper->del_cb)(value, /*allocator=*/nullptr);
    }
    // 键数组单独分配，必须先于句柄本身释放。
    delete[] key_data;
    // 析构句柄时一并放下对年龄桶计数器的共享引用。
    delete this;
  }
};

// We provide our own simple hash table since it removes a whole bunch
// of porting hacks and is also faster than some of the built-in hash
// table implementations in some of the compiler/runtime combinations
// we have tested.  E.g., readrandom speeds up by ~5% over the g++
// 4.4.3's builtin hashtable.
// 每片独享一张链式哈希表，调用方负责同步和引用计数。
class BinnedLRUHandleTable {
 public:
  // 初始化空桶数组，使第一次查找即可按掩码选桶。
  BinnedLRUHandleTable();
  // 扫描仍在表内的对象，释放仅由表持有的部分。
  ~BinnedLRUHandleTable();

  // 查找只返回借用指针，增加外部引用由分片负责。
  BinnedLRUHandle* Lookup(const rocksdb::Slice& key, uint32_t hash);
  // 发布新映射并返回被替换的对象，新增键时返回空。
  BinnedLRUHandle* Insert(BinnedLRUHandle* h);
  // 仅摘除哈希链上的节点，找到时交还原对象供分片销账。
  BinnedLRUHandle* Remove(const rocksdb::Slice& key, uint32_t hash);

  // 对所有在表条目调用访问函数，包括暂时不在淘汰链上的条目。
  template <typename T>
  void ApplyToAllCacheEntries(T func) {
    // 逐桶扫描，空桶不会触发回调。
    for (uint32_t i = 0; i < length_; i++) {
      BinnedLRUHandle* h = list_[i];
      while (h != nullptr) {
        // 在访问前保存后继，表析构时回调会销毁当前项。
        auto n = h->next_hash;
        ceph_assert(h->InCache());
        // 回调只接收当前节点，不为遍历额外增加引用。
        func(h);
        h = n;
      }
    }
  }

 private:
  // Return a pointer to slot that points to a cache entry that
  // matches key/hash.  If there is no such cache entry, return a
  // pointer to the trailing slot in the corresponding linked list.
  // 返回指向目标节点的指针槽，未命中时该槽可直接接入新节点。
  BinnedLRUHandle** FindPointer(const rocksdb::Slice& key, uint32_t hash);

  // 按元素数扩建二次幂个桶，只重排哈希链。
  void Resize();

  // The table consists of an array of buckets where each bucket is
  // a linked list of cache entries that hash into the bucket.
  // 数组每一项指向一个冲突链的首节点。
  BinnedLRUHandle** list_;
  // 桶数用于生成低位掩码，初始化后至少为十六。
  uint32_t length_;
  // 在表键的数量，同键替换不改变它。
  uint32_t elems_;
};

enum stat_e : int {
  l_capacity = 0, // capacity assigned to the shard
  l_usage,        // current usage of the shard
  l_pinned,       // size in elements currently referenced
  l_elems,        // count of separate items in shard
  l_inserts,      // increased when element inserted into the cache
  l_lookups,      // increased when trying to find element in shard
  l_hits,         // increased when lookup successful
  l_misses,       // calculated from lookups - hits
  stat_cnt
};

struct ShardStats {
  uint64_t val[stat_cnt] = {0};
  uint64_t& operator[](int idx) {
    return val[idx];
  }

  static constexpr char const* stat_name[stat_cnt] = {
    "capacity",
    "usage",
    "pinned",
    "elems",
    "inserts",
    "lookups",
    "hits",
    "misses",
  };
  static constexpr char const* stat_descr[stat_cnt] = {
    "capacity assigned",
    "current usage",
    "currently pinned size (in use)",
    "number of elems in shard",
    "inserts into shard",
    "lookups for an element",
    "lookup successful",
    "lookup failure",
  };
  void add(const ShardStats& other) {
    for (int j = 0; j < stat_cnt; j++) {
      val[j] += other.val[j];
    }
  }
  void sub(const ShardStats& other) {
    for (int j = 0; j < stat_cnt; j++) {
      val[j] -= other.val[j];
    }
  }
};

// A single shard of sharded cache.
// 每片独立维护容量、索引和两段淘汰链，按缓存行对齐存放。
class alignas(CACHE_LINE_SIZE) BinnedLRUCacheShard : public CacheShard {
 public:
  // 使用分摊后的字节限额和全局统一的优先级比例初始化分片。
  BinnedLRUCacheShard(CephContext *c, size_t capacity, bool strict_capacity_limit,
                double high_pri_pool_ratio);
  // 析构依赖成员哈希表清理留存条目，外部引用需事先归还。
  virtual ~BinnedLRUCacheShard();

  // Separate from constructor so caller can easily make an array of BinnedLRUCache
  // if current usage is more than new capacity, the function will attempt to
  // free the needed space
  // 缩容只淘汰可回收条目，无法保证立即降至目标值。
  virtual void SetCapacity(size_t capacity) override;

  // Set the flag to reject insertion if cache if full.
  // 开启后，要求返回句柄的插入也可能因空间不足而失败。
  virtual void SetStrictCapacityLimit(bool strict_capacity_limit) override;

  // Set percentage of capacity reserved for high-pri cache entries.
  // 比例缩小时将超出预算的高优先级项降入普通池。
  void SetHighPriPoolRatio(double high_pri_pool_ratio);

  // Like Cache methods, but with an extra "hash" parameter.
  // 不索取句柄时允许成功后立即丢弃，索取时成功会固定新条目。
  virtual rocksdb::Status Insert(const rocksdb::Slice& key, uint32_t hash,
                        rocksdb::Cache::ObjectPtr value,
                        const rocksdb::Cache::CacheItemHelper* helper,
                        size_t charge,
                        rocksdb::Cache::Handle** handle,
                        rocksdb::Cache::Priority priority) override;
  // 新版还支持只持有外部引用的独立对象，严格超限时由参数决定是否允许零计费。
#if CEPH_ROCKSDB_SINCE(8, 1)
  virtual rocksdb::Cache::Handle* CreateStandalone(
      const rocksdb::Slice& key, uint32_t hash,
      rocksdb::Cache::ObjectPtr value,
      const rocksdb::Cache::CacheItemHelper* helper,
      size_t charge, bool allow_uncharged) override;
#endif
  // 首次被外部持有的命中项会从淘汰链摘下。
  virtual rocksdb::Cache::Handle* Lookup(const rocksdb::Slice& key, uint32_t hash) override;
  // 直接增持现有对象，无需它仍是键的当前映射。
  virtual bool Ref(rocksdb::Cache::Handle* handle) override;
  // 最后一份外部引用归还时才决定重新入链或销毁。
  virtual bool Release(rocksdb::Cache::Handle* handle,
                       bool force_erase = false) override;
  // 按键移除缓存引用，仍被借用的值延迟到最后归还时释放。
  virtual void Erase(const rocksdb::Slice& key, uint32_t hash) override;

  // Although in some platforms the update of size_t is atomic, to make sure
  // GetUsage() and GetPinnedUsage() work correctly under any platform, we'll
  // protect them with mutex_.

  // 读取本片仍计入容量的全部字节。
  virtual size_t GetUsage() const override;
  // 从总量中扣除可淘汰量得到固定占用。
  virtual size_t GetPinnedUsage() const override;

  // 访问范围以哈希表为准，独立对象和已替换的旧版本不参与。
  virtual void ApplyToAllCacheEntries(
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value,
                             size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>& callback,
    bool thread_safe) override;

  // 批量清除淘汰链，仍在使用的条目不受影响。
  virtual void EraseUnRefEntries() override;

  virtual std::string GetPrintableOptions() const override;

  // 借用句柄内保存的辅助接口，不转移其所有权。
  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      rocksdb::Cache::Handle* handle) const override;

  void TEST_GetLRUList(BinnedLRUHandle** lru, BinnedLRUHandle** lru_low_pri);

  //  Retrieves number of elements in LRU, for unit test purpose only
  //  not threadsafe
  size_t TEST_GetLRUSize();

  //  Retrieves high pri pool ratio
  // 读取本片用于计算高优先级预算的比例。
  double GetHighPriPoolRatio() const;

  // Retrieves high pri pool usage
  // 只统计当前位于高优先级链段的字节。
  size_t GetHighPriPoolUsage() const;

  // Rotate the bins
  // 开启新的计费周期，不需要逐个移动缓存项。
  void shift_bins();

  // Get the bin count
  // 返回窗口容量，轮转次数较少时实际桶数可能更小。
  uint32_t get_bin_count() const;

  // Set the bin count
  // 调整历史长度，后续入链需要窗口中存在首桶。
  void set_bin_count(uint32_t count);

  // Get the byte counts for a range of age bins
  // 汇总起点在内、终点在外的普通池年龄区间。
  uint64_t sum_bins(uint32_t start, uint32_t end) const;

  ShardStats GetStats();
  void ClearStats();
  void print_bins(std::stringstream& out) const;

 private:
  // 借用创建缓存时传入的 Ceph 上下文。
  CephContext *cct;
  // 持片锁摘链并冲减对应池的占用，不改变总计费量。
  void LRU_Remove(BinnedLRUHandle* e);
  // 持片锁把仅剩缓存引用的对象放回相应链段。
  void LRU_Insert(BinnedLRUHandle* e);

  // Overflow the last entry in high-pri pool to low-pri pool until size of
  // high-pri pool is no larger than the size specify by high_pri_pool_pct.
  // 沿两池边界逐项降级，直到高优先级占用回到限额内。
  void MaintainPoolSize();

  // Just reduce the reference count by 1.
  // Return true if last reference
  // 仅减持并报告是否归零，销账和销毁由调用者安排。
  bool Unref(BinnedLRUHandle* e);

  // Free some space following strict LRU policy until enough space
  // to hold (usage_ + charge) is freed or the lru list is empty
  // This function is not thread safe - it needs to be executed while
  // holding the mutex_
  // 在锁内为新增字节腾空间，待释放链通过引用交回锁外。
  void EvictFromLRU(size_t charge, BinnedLRUHandle*& deleted);

  // 依次销毁待释放链上的对象并返回数量。
  int FreeDeleted(BinnedLRUHandle* deleted);

  // Initialized before use.
  // 本片预算以字节计，不能借用其他片的空余额度。
  size_t capacity_;

  // Memory size for entries in high-pri pool.
  // 高优先级链段内的计费字节，已被外部固定的条目不在其中。
  size_t high_pri_pool_usage_;

  // Whether to reject insertion if cache reaches its full capacity.
  // 严格模式限制要求返回句柄的超额插入。
  bool strict_capacity_limit_;

  // Ratio of capacity reserved for high priority cache entries.
  // 用于从本片容量划出高优先级池的比例。
  double high_pri_pool_ratio_;

  // High-pri pool size, equals to capacity * high_pri_pool_ratio.
  // Remember the value to avoid recomputing each time.
  // 缓存容量与比例的乘积，供逐项降级时比较。
  double high_pri_pool_capacity_;

  // Dummy head of LRU list.
  // lru.prev is newest entry, lru.next is oldest entry.
  // LRU contains items which can be evicted, ie reference only by cache
  // 双向循环链哨兵，沿后继先经过普通池再经过高优先级池。
  BinnedLRUHandle lru_;

  // Pointer to head of low-pri pool in LRU list.
  // 指向普通池最新项，普通池为空时指向哨兵，后继即高优先级段起点。
  BinnedLRUHandle* lru_low_pri_;

  // Info about the shard
  ShardStats stats;
  // ------------^^^^^^^^^^^^^-----------
  // Not frequently modified data members
  // ------------------------------------
  //
  // We separate data members that are updated frequently from the ones that
  // are not frequently updated so that they don't share the same cache line
  // which will lead into false cache sharing
  //
  // ------------------------------------
  // Frequently modified data members
  // ------------vvvvvvvvvvvvv-----------
  // 只索引每个键的当前版本，替换后旧句柄可在表外存活。
  BinnedLRUHandleTable table_;

  // Memory size for entries residing in the cache
  // 尚未销账的字节总量，包含脱表后仍有引用的对象。
  size_t usage_;

  // Memory size for entries residing only in the LRU list
  // 两段淘汰链上的字节之和，从总量扣除即可得到固定占用。
  size_t lru_usage_;

  // mutex_ protects the following state.
  // We don't count mutex_ as the cache's internal state so semantically we
  // don't mind mutex_ invoking the non-const actions.
  // 同一片锁保护索引、引用、链表和计费，防止命中与淘汰同时取得同一项。
  mutable std::mutex mutex_;

  // Circular buffer of byte counters for age binning
  // 最新桶在前，轮出窗口的计数器可由仍在链上的句柄继续持有。
  boost::circular_buffer<std::shared_ptr<uint64_t>> age_bins;
};

// 将连续分配的分片接入 RocksDB 块缓存和 BlueStore 内存调节路径。
class BinnedLRUCache : public ShardedCache {
 public:
  // 以全局容量和分片位数确定每片初始预算。
  BinnedLRUCache(CephContext *c, const std::string& name, size_t capacity, int num_shard_bits,
      bool strict_capacity_limit, double high_pri_pool_ratio);
  // 逐个显式析构原地构造的分片，再释放整块存储。
  virtual ~BinnedLRUCache();
  // 返回实现类型名，不随列族名称变化。
  virtual const char* Name() const override { return "BinnedLRUCache"; }
  // 按路由结果访问可修改的分片。
  virtual CacheShard* GetShard(int shard) override;
  // 为只读汇总提供对应的常量分片接口。
  virtual const CacheShard* GetShard(int shard) const override;
  // 借用句柄持有的 RocksDB 对象。
  virtual rocksdb::Cache::ObjectPtr Value(Handle* handle) override;
  // 返回该句柄实际计入分片的字节数。
  virtual size_t GetCharge(Handle* handle) const override;
  // 提取原始哈希供按句柄操作选择分片。
  virtual uint32_t GetHash(Handle* handle) const override;
  // 放弃数据后分片数组可能不可用，调用方须考虑后续访问和析构。
  virtual void DisownData() override;
  // 直接读取值的辅助接口，无需再次查表。
  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      Handle* handle) const override;
  // 新版可在句柄有效期间直接回调，传入的键视图借用句柄存储。
#if CEPH_ROCKSDB_SINCE(9, 7)
  // here rather than in ShardedCache: reporting the key needs the handle
  // layout
  virtual void ApplyToHandle(
      rocksdb::Cache* cache, Handle* handle,
      const std::function<void(const rocksdb::Slice& key,
                               rocksdb::Cache::ObjectPtr value,
                               size_t charge,
                               const rocksdb::Cache::CacheItemHelper* helper)>&
          callback) override;
#endif
  //  Retrieves number of elements in LRU, for unit test purpose only
  size_t TEST_GetLRUSize();
  // Sets the high pri pool ratio
  // 将同一高优先级比例逐片下发。
  void SetHighPriPoolRatio(double high_pri_pool_ratio);
  //  Retrieves high pri pool ratio
  // 各片按同一比例配置，查询取首片的值。
  double GetHighPriPoolRatio() const;
  // Retrieves high pri pool usage
  // 汇总各片高优先级链段的实际字节数。
  size_t GetHighPriPoolUsage() const;

  // PriorityCache
  // 向管理器报告指定优先级还缺少多少字节。
  virtual int64_t request_cache_bytes(
      PriorityCache::Priority pri, uint64_t total_cache) const;
  // 把本轮各级分配转成总容量和高优先级池比例。
  virtual int64_t commit_cache_size(uint64_t total_cache);
  // 返回已下发的目标容量，可能与实际使用量不同。
  virtual int64_t get_committed_size() const {
    return GetCapacity();
  }
  // 在各片开启新的年龄统计周期。
  virtual void shift_bins();
  // 汇总各片同一年龄区间的计费量。
  uint64_t sum_bins(uint32_t start, uint32_t end) const;
  // 用首片的窗口容量代表统一配置。
  uint32_t get_bin_count() const;
  // 逐片调整可追溯的年龄桶数。
  void set_bin_count(uint32_t count);

  // 返回管理器识别的缓存名称。
  virtual std::string get_cache_name() const {
    return "RocksDB Binned LRU Cache";
  }

 private:
  void SetupPerfCounters();
  void UpdatePerfCounters();
  void printshard(int shard_no, std::stringstream& out);
 private:
  // 上下文由上层持有，需覆盖缓存的整个生存期。
  CephContext *cct;
  // 保存创建方指定的实例名，区分不同列族的缓存。
  std::string name;
  // 指向对齐分配并逐个原地构造的分片数组。
  BinnedLRUCacheShard* shards_;
  // 构造时按分片位数计算，遍历与析构都依赖该数量。
  int num_shards_ = 0;
  PerfCounters* perfstats = nullptr;
  ShardStats prev_stats;
  class SocketHook;
  friend class SocketHook;
  AdminSocketHook* asok_hook = nullptr;
};

}  // namespace rocksdb_cache

#endif // ROCKSDB_BINNED_LRU_CACHE
