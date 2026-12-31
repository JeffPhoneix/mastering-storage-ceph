// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef ROCKSDB_SHARDED_CACHE
#define ROCKSDB_SHARDED_CACHE

#include <atomic>
#include <string>
#include <mutex>

#include "rocksdb/version.h"
#include "rocksdb/cache.h"
#if __has_include("rocksdb/advanced_cache.h")
// since RocksDB v8, rocksdb/cache.h only forward-declares rocksdb::Cache
#include "rocksdb/advanced_cache.h"
#endif
#include "include/ceph_hash.h"
#include "common/PriorityCache.h"
//#include "hash.h"

#ifndef CACHE_LINE_SIZE
#define CACHE_LINE_SIZE 64 // XXX arch-specific define 
#endif

// RocksDB reworked rocksdb::Cache one piece at a time, so each override has
// its own cut-off: v8.1 dropped "wait" from Lookup() and added
// CreateStandalone(), v8.7 gave Insert() its compressed/type parameters, and
// v9.7 added ApplyToHandle().
#define CEPH_ROCKSDB_SINCE(major, minor) \
  (ROCKSDB_MAJOR > (major) || \
   (ROCKSDB_MAJOR == (major) && ROCKSDB_MINOR >= (minor)))

namespace rocksdb_cache {

// Single cache shard interface.
// 分片接收上层算好的哈希，在本片内协调索引、引用和容量。
class CacheShard {
 public:
  // 基类不分配存储，由具体分片建立索引和淘汰队列。
  CacheShard() = default;
  // 允许经分片接口析构具体实现。
  virtual ~CacheShard() = default;

  // 插入按字节计费的值，传入非空输出地址表示还要取得一份外部引用。
  virtual rocksdb::Status Insert(const rocksdb::Slice& key, uint32_t hash,
                                 rocksdb::Cache::ObjectPtr value,
                                 const rocksdb::Cache::CacheItemHelper* helper,
                                 size_t charge,
                                 rocksdb::Cache::Handle** handle,
                                 rocksdb::Cache::Priority priority) = 0;
  // 支持独立句柄的版本可只记账不建索引，允许时可在严格限额下以零字节返回。
#if CEPH_ROCKSDB_SINCE(8, 1)
  // backs rocksdb::Cache::CreateStandalone()
  virtual rocksdb::Cache::Handle* CreateStandalone(
      const rocksdb::Slice& key, uint32_t hash,
      rocksdb::Cache::ObjectPtr value,
      const rocksdb::Cache::CacheItemHelper* helper,
      size_t charge, bool allow_uncharged) = 0;
#endif
  // 命中返回需归还的引用，未命中返回空指针。
  virtual rocksdb::Cache::Handle* Lookup(const rocksdb::Slice& key, uint32_t hash) = 0;
  // 为有效句柄再取得一份引用，每份都须配对归还。
  virtual bool Ref(rocksdb::Cache::Handle* handle) = 0;
  // 归还一份引用，强制移除仅在缓存成为唯一持有者时生效。
  virtual bool Release(rocksdb::Cache::Handle* handle, bool force_erase = false) = 0;
  // 撤销当前索引，已交给调用方的句柄仍然有效。
  virtual void Erase(const rocksdb::Slice& key, uint32_t hash) = 0;
  // 调整本片字节上限，已固定的对象可能使实际占用暂时超限。
  virtual void SetCapacity(size_t capacity) = 0;
  // 控制空间不足时能否超额接纳要求返回句柄的插入。
  virtual void SetStrictCapacityLimit(bool strict_capacity_limit) = 0;
  // 返回本片尚未销账的总字节数。
  virtual size_t GetUsage() const = 0;
  // 返回当前不能从淘汰链回收的字节数。
  virtual size_t GetPinnedUsage() const = 0;
  // 遍历在表项，要求线程安全时由本片在回调期间保持互斥。
  virtual void ApplyToAllCacheEntries(
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value,
                             size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>& callback,
    bool thread_safe) = 0;
  // 清空没有外部持有者的可淘汰项。
  virtual void EraseUnRefEntries() = 0;
  virtual std::string GetPrintableOptions() const { return ""; }
  // 通过存活句柄取得该值的辅助接口，允许没有辅助接口。
  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      rocksdb::Cache::Handle* handle) const = 0;
};

// Generic cache interface which shards cache by hash of keys. 2^num_shard_bits
// shards will be created, with capacity split evenly to each of the shards.
// Keys are sharded by the highest num_shard_bits bits of hash value.
// 同一缓存向 RocksDB 提供按键操作，向 Ceph 提供按优先级分配预算的接口。
class ShardedCache : public rocksdb::Cache, public PriorityCache::PriCache {
 public:
  // 固定路由位数并记录初始总容量与超限策略。
  ShardedCache(size_t capacity, int num_shard_bits, bool strict_capacity_limit);
  // 具体分片的存储由派生类收回。
  virtual ~ShardedCache() = default;
  // rocksdb::Cache
  // 由派生类给出 RocksDB 使用的缓存类型名。
  virtual const char* Name() const override = 0;
  // 保留基类插入重载，让不同调用形式都能进入版本匹配的实现。
  using rocksdb::Cache::Insert;
  // these must match the base declarations exactly, or they stop overriding
  // and ShardedCache stays abstract
  // 插入只把原值交给目标分片，新版额外传入的压缩数据不会进入二级缓存。
#if CEPH_ROCKSDB_SINCE(8, 7)
  virtual rocksdb::Status Insert(const rocksdb::Slice& key,
                                 rocksdb::Cache::ObjectPtr value,
                                 const rocksdb::Cache::CacheItemHelper* helper,
                                 size_t charge,
                                 rocksdb::Cache::Handle** handle,
                                 Priority priority,
                                 const rocksdb::Slice& compressed = rocksdb::Slice(),
                                 rocksdb::CompressionType type =
                                   rocksdb::CompressionType::kNoCompression) override;
#else
  virtual rocksdb::Status Insert(const rocksdb::Slice& key,
                                 rocksdb::Cache::ObjectPtr value,
                                 const rocksdb::Cache::CacheItemHelper* helper,
                                 size_t charge,
                                 rocksdb::Cache::Handle** handle,
                                 Priority priority) override;
#endif
  // 新版独立句柄只在选定分片占用预算，不能通过键再次取得。
#if CEPH_ROCKSDB_SINCE(8, 1)
  // creates an entry Lookup() cannot find, used for charging memory
  virtual rocksdb::Cache::Handle* CreateStandalone(
      const rocksdb::Slice& key, rocksdb::Cache::ObjectPtr value,
      const rocksdb::Cache::CacheItemHelper* helper,
      size_t charge, bool allow_uncharged) override;
#endif
  // 保留便捷查找重载，版本间的等待参数不改变同步查表行为。
  using rocksdb::Cache::Lookup;
#if CEPH_ROCKSDB_SINCE(8, 1)
  virtual rocksdb::Cache::Handle* Lookup(const rocksdb::Slice& key,
                                         const rocksdb::Cache::CacheItemHelper* helper,
                                         rocksdb::Cache::CreateContext* create_context,
                                         Priority priority,
                                         rocksdb::Statistics* stats) override;
#else
  virtual rocksdb::Cache::Handle* Lookup(const rocksdb::Slice& key,
                                         const rocksdb::Cache::CacheItemHelper* helper,
                                         rocksdb::Cache::CreateContext* create_context,
                                         Priority priority, bool wait,
                                         rocksdb::Statistics* stats) override;
#endif
  // 根据句柄自身的哈希回到原片增加引用。
  virtual bool Ref(rocksdb::Cache::Handle* handle) override;
  // 保留基类归还重载，具体释放判定由分片完成。
  using rocksdb::Cache::Release;
  // 返回真表示本次归还已销毁对象，返回假也可能已成功减持。
  virtual bool Release(rocksdb::Cache::Handle* handle, bool force_erase = false) override;
  // 仅在持有句柄期间借用其中的对象指针。
  virtual rocksdb::Cache::ObjectPtr Value(Handle* handle) override = 0;
  // 按键删除当前映射，不影响同键先前已脱表的版本。
  virtual void Erase(const rocksdb::Slice& key) override;
  // 为共享本缓存的使用者分配实例内编号。
  virtual uint64_t NewId() override;
  // 把总字节预算向上取整后均分到固定数量的分片。
  virtual void SetCapacity(size_t capacity) override;
  // 将严格准入策略依次下发给所有分片。
  virtual void SetStrictCapacityLimit(bool strict_capacity_limit) override;
  // 查询最近一次完成下发的全局策略。
  virtual bool HasStrictCapacityLimit() const override;
  // 返回全局目标容量，不累加各片的取整余量。
  virtual size_t GetCapacity() const override;
  // 汇总各片占用，包含已脱表但仍在使用的值。
  virtual size_t GetUsage() const override;
  // 读取指定对象的计费量，不扫描分片。
  virtual size_t GetUsage(rocksdb::Cache::Handle* handle) const override;
  // 汇总所有片中暂不可淘汰的字节。
  virtual size_t GetPinnedUsage() const override;
  // 由具体句柄布局确定计费字段的位置。
  virtual size_t GetCharge(Handle* handle) const override = 0;
  // 获取与本句柄绑定的辅助接口，供调用方解释对象。
  virtual const rocksdb::Cache::CacheItemHelper* GetCacheItemHelper(
      Handle* handle) const override;
  // 交由派生类决定是否放弃所持存储。
  virtual void DisownData() override = 0;
  // 回调逐片执行，遍历期间没有覆盖所有分片的统一快照。
  virtual void ApplyToAllEntries(
      const std::function<void(const rocksdb::Slice& key,
                               rocksdb::Cache::ObjectPtr value,
                               size_t charge,
                               const rocksdb::Cache::CacheItemHelper* helper)>& callback,
      const ApplyToAllEntriesOptions& opts) override;
  // 保留外部仍持有的对象，清理其余在表项。
  virtual void EraseUnRefEntries() override;
  virtual std::string GetPrintableOptions() const override;
  // 用已校验范围内的片号访问可修改分片。
  virtual CacheShard* GetShard(int shard) = 0;
  // 只读查询通过常量接口取得同一分片。
  virtual const CacheShard* GetShard(int shard) const = 0;
  // 取出创建句柄时保存的完整哈希，脱表后也可路由。
  virtual uint32_t GetHash(Handle* handle) const = 0;

  // 返回哈希高位中用于选片的位数，零表示只有一片。
  int GetNumShardBits() const { return num_shard_bits_; }

  // 返回年龄窗口最多保留的桶数。
  virtual uint32_t get_bin_count() const = 0;
  // 调整所有分片的年龄窗口长度。
  virtual void set_bin_count(uint32_t count) = 0;

  // PriCache
  // 读取本轮已分给指定优先级的字节，供计算剩余需求。
  virtual int64_t get_cache_bytes(PriorityCache::Priority pri) const {
    return cache_bytes[pri];
  }
  // 汇总所有等级的分配结果，提交时再按分配粒度调整。
  virtual int64_t get_cache_bytes() const {
    int64_t total = 0;
    // 首尾两级也有独立预算，必须一起计入。
    for (int i = 0; i < PriorityCache::Priority::LAST + 1; i++) {
      PriorityCache::Priority pri = static_cast<PriorityCache::Priority>(i);
      total += get_cache_bytes(pri);
    }
    return total;
  }
  // 用本轮分配值覆盖对应等级，尚未改变分片容量。
  virtual void set_cache_bytes(PriorityCache::Priority pri, int64_t bytes) {
    cache_bytes[pri] = bytes;
  }
  // 在同一轮中追加分得的字节，保留前几次分配的结果。
  virtual void add_cache_bytes(PriorityCache::Priority pri, int64_t bytes) {
    cache_bytes[pri] += bytes;
  }
  // 返回管理器分配内存时使用的缓存权重。
  virtual double get_cache_ratio() const {
    return cache_ratio;
  }
  // 由上层传入此缓存参与预算分配的比例。
  virtual void set_cache_ratio(double ratio) {
    cache_ratio = ratio;
  }
    // 中间等级用年龄桶的排他上界划分范围。
    virtual uint64_t get_bins(PriorityCache::Priority pri) const {
    if (pri > PriorityCache::Priority::PRI0 &&
        pri < PriorityCache::Priority::LAST) {
      return bins[pri];
    }
    // 首级从专用池估算，末级取剩余量，两者都没有独立桶上界。
    return 0;
  }
  // 修改单级边界后重新计算所有片需要保留的历史长度。
  virtual void set_bins(PriorityCache::Priority pri, uint64_t end_bin) {
    // 忽略不参与年龄区间划分的首尾等级。
    if (pri <= PriorityCache::Priority::PRI0 ||
        pri >= PriorityCache::Priority::LAST) {
      return;
    }
    // 保存累计上界，相邻两级的上界共同限定一个区间。
    bins[pri] = end_bin;
    uint64_t max = 0;
    // 即使原最大值被调小，也要从全部中间等级重新找最大值。
    for (int pri = 1; pri < PriorityCache::Priority::LAST; pri++) {
      if (bins[pri] > max) {
        max = bins[pri];
      }
    }
    // 将最长历史窗口应用到每一片。
    set_bin_count(max);
  }
  // 批量导入 BlueStore 配置的年龄区间，只在遍历结束后调整一次窗口。
  virtual void import_bins(const std::vector<uint64_t> &bins_v) {
    uint64_t max = 0;
    for (int pri = 1; pri < PriorityCache::Priority::LAST; pri++) {
      // 输入从下标零开始，对应首个中间等级。
      unsigned i = (unsigned) pri - 1;
      // 只读取实际提供的边界，多余配置不参与计算。
      if (i < bins_v.size()) {
        bins[pri] = bins_v[i];
        // 记录需要保留到的最远桶位置。
        if (bins[pri] > max) {
          max = bins[pri];
        }
      } else {
        // 缺少配置的等级清零，避免沿用上一轮边界。
        bins[pri] = 0;
      }
    }
    // 全零输入会把窗口容量设为零，之后访问首桶需要非空前提。
    set_bin_count(max);
  }
  // 提供优先级管理接口使用的缓存名称。
  virtual std::string get_cache_name() const = 0;

 private:
  // 按切片给出的长度散列完整键，键内的零字节也参与计算。
  static inline uint32_t HashSlice(const rocksdb::Slice& s) {
     return ceph_str_hash(CEPH_STR_HASH_RJENKINS, s.data(), s.size());
//    return Hash(s.data(), s.size(), 0);
  }

  // 取三十二位哈希的最高若干位，单片时直接返回零以避免移位三十二位。
  uint32_t Shard(uint32_t hash) const {
    // Note, hash >> 32 yields hash in gcc, not the zero we expect!
    return (num_shard_bits_ > 0) ? (hash >> (32 - num_shard_bits_)) : 0;
  }

  // 按优先级存放年龄桶的累计上界，初始未配置区间。
  uint64_t bins[PriorityCache::Priority::LAST+1] = {0};
  // 各级独立记录管理器分配的字节，和实际内存占用分开维护。
  int64_t cache_bytes[PriorityCache::Priority::LAST+1] = {0};
  // 预算分配比例由管理器调用方更新，与片内高优先级池占比不同。
  double cache_ratio = 0;

  // 构造后不再改变，保证句柄始终能找到原片。
  int num_shard_bits_;
  // 串行化全局容量与严格策略的读写，片内数据另外加锁。
  mutable std::mutex capacity_mutex_;
  // 保存调用方要求的总字节数，分片取整不回写这里。
  size_t capacity_;
  // 记录最近下发的严格准入开关。
  bool strict_capacity_limit_;
  // 跨片共享的下一个编号，分配时只要求原子递增。
  std::atomic<uint64_t> last_id_;
};

// 负数分片配置通过此函数换算成默认位数。
extern int GetDefaultCacheShardBits(size_t capacity);

}  // namespace rocksdb_cache
#endif // ROCKSDB_SHARDED_CACHE
