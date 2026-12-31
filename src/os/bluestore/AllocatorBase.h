// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_OS_BLUESTORE_ALLOCATORBASE_H
#define CEPH_OS_BLUESTORE_ALLOCATORBASE_H

#include <functional>
#include <ostream>
#include "include/ceph_assert.h"
#include "bluestore_types.h"
#include "common/ceph_mutex.h"
#include "Allocator.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"

enum {
  l_bluestore_allocator_first = 732300,
  l_bluestore_allocator_alloc_process_lat,
  l_bluestore_allocator_lock_wait_lat,
  l_bluestore_allocator_nolock_process_lat,
  l_bluestore_allocator_last
};

// 为具体算法提供实例名、按长度分桶规则及可选的空闲段缓存。
class AllocatorBase : public Allocator {
protected:

  /**
   * This is a base set of traits for logical placing entries
   * into limited collection of buckets depending on their sizes.
   * Descandants should implement get_bucket(len) method to obtain
   * bucket index using entry length.
   */
  // 把长度映射参数集中保存，供线性缓存和指数分桶共用。
  struct LenPartitionedSetTraits {
    // 桶数包含接收超长区间的末桶。
    size_t num_buckets;
    // 基准字节数的二进制指数，默认右移十二位换算为 4 KiB 单位。
    size_t base_bits; // bits in min entry size
    // 基准长度按字节保存，供边界计算和对齐检查使用。
    size_t base;      // min entry size
    // 在线性规则中放大桶宽，在指数规则中控制相邻上界相差的位数。
    size_t factor;    // additional factor to be applied
                      // to entry size when calculating
                      // target bucket


    // 由指数计算基准长度，避免分桶和反算边界使用不同单位。
    LenPartitionedSetTraits(size_t _num_buckets,
                            size_t _base_bits = 12,  //= 4096 bytes
                            size_t _factor = 1) :
      num_buckets(_num_buckets),
      base_bits(_base_bits),
      base(1ull << base_bits),
      factor(_factor)
    {
      // 两种索引公式都需要除以此因子。
      ceph_assert(factor);
    }
  };

  /**
   * This extends LenPartitionedSetTraits to implement linear bucket indexing:
   * bucket index to be determined as entry's size divided by (base * factor),
   * i.e. buckets are:
   * [0..base)
   * [base, base+base*factor)
   * [base+base*factor, base+base*factor*2)
   * [base+base*factor*2, base+base*factor*3)
   * ...
   */
  // 线性规则按固定字节跨度取整，缓存用桶号反推出段长。
  struct LenPartitionedSetTraitsLinear : public LenPartitionedSetTraits {
    using LenPartitionedSetTraits::LenPartitionedSetTraits;
    /*
     * Determines bucket index for a given extent's length in a bucket set
     * with linear (len / base / factor) indexing.
     * The first bucket is targeted for lengths < base,
     * the last bucket is used for lengths above the maximum
     * detemined by bucket count.
     */
    // 对非负长度先除因子再右移，零号桶覆盖不足一个完整跨度的长度。
    inline size_t _get_bucket(uint64_t len) const {
      size_t idx = (len / factor) >> base_bits;
      // 超过范围时饱和到末桶，缓存可把该桶留作越界标记。
      idx = idx < num_buckets ? idx : num_buckets - 1;
      return idx;
    }
    /*
     * returns upper bound of a specific bucket
     */
    // 普通桶返回下一桶起点，末桶用最大无符号值表示无更高分界。
    inline size_t _get_bucket_max(size_t bucket) const {
      return
        bucket < num_buckets - 1 ?
        base * factor * (1 + bucket) :
        std::numeric_limits<uint64_t>::max();
    }
  };

  /**
   * This extends LenPartitionedSetTraits to implement exponential bucket indexing:
   * target bucket bounds are determined as
   * [0, base]
   * (base, base*2^factor]
   * (base*2^factor, base*2^(factor*2)]
   * (base*2^(factor*2), base*2^(factor*3)]
   * ...
   *
   */
  // 指数规则让短段分得更细，长段共用较宽的长度区间。
  struct LenPartitionedSetTraitsPow2 : public LenPartitionedSetTraits {
    /*
     * Determines bucket index for a given extent's length in a bucket collection
     * with log2(len) indexing.
     * The first bucket is targeted for lengths < base,
     * The last bucket index is used for lengths above the maximum
     * detemined by bucket count.
     */
    using LenPartitionedSetTraits::LenPartitionedSetTraits;
    // 按右端闭合的长度区间选择桶号。
    inline size_t _get_bucket(uint64_t len) const {
      size_t idx;
      // 倒数第二个桶的上界决定从何处开始归入末桶。
      const size_t len_p2_max =
        base << ((factor * (num_buckets - 2)));
      // 恰好等于基准长度仍在零号桶，也避免零长度参与减一运算。
      if (len <= base) {
        idx = 0;
      // 超过所有有限上界时直接选最后一个桶。
      } else if (len > len_p2_max) {
        idx = num_buckets - 1;
      } else {
        // 先减一使恰在二次幂边界的长度留在较小的桶。
        size_t most_bit = cbits(uint64_t(len - 1)) - 1;
        // 扣去基准指数后按每组位数分档，零号桶已单独处理。
        idx = 1 + ((most_bit - base_bits) / factor);
      }
      ceph_assert(idx < num_buckets);
      return idx;
    }
    /*
     * returns upper bound of the bucket with log2(len) indexing.
     */
    // 以基准长度左移还原各桶包含的最大长度，末桶接纳所有更长段。
    inline size_t _get_bucket_max(size_t bucket) const {
      return
        bucket < num_buckets - 1 ?
        base << (factor * bucket) :
        std::numeric_limits<uint64_t>::max();
    }
  };

  /*
   * Lockless stack implementation
   * that permits put/get operation exclusively
   * if no waiting is needed.
   * Conflicting operations are omitted.
   */
  // 每个长度桶独立尝试独占栈，竞争失败的请求立即回到常规分配路径。
  class LocklessOpportunisticStack {
    // 统计正在尝试访问的操作，只有从零增到一的线程能接触槽位。
    std::atomic<size_t> ref = 0;
    // 有效槽位数同时给出下一次压栈位置。
    std::atomic<size_t> count = 0;
    // 只存物理起点，区间长度由所属桶决定。
    std::vector<uint64_t> data;
  public:
    // 在并发访问开始前一次分配固定槽位，压栈时无需扩容。
    void init(size_t size) {
      data.resize(size);
    }
    // 成功才接管这段空闲空间，失败时仍由调用方安排归还。
    bool try_put(uint64_t& v) {
      // 先取得独占资格再检查剩余槽位，竞争者不会改动数组。
      bool done = ++ref == 1 && count < data.size();
      if (done) {
        // 把偏移写入原栈顶之后的空槽并增加计数。
        data[count++] = v;
      }
      // 满栈或竞争失败也要撤销本次引用，后续请求才能进入。
      --ref;
      return done;
    }
    // 仅在成功弹栈时改写调用方的偏移。
    bool try_get(uint64_t& v) {
      // 同桶有其他访问或栈空时立即报告未命中。
      bool done = ++ref == 1 && count > 0;
      if (done) {
        // 先减计数再取最后一个有效偏移，防止下次重复领取。
        v = data[--count];
      }
      // 无论是否取到区间，都结束本次访问。
      --ref;
      return done;
    }
    // 遍历依赖外层缓存独占锁，栈本身没有阻止并发弹出的步骤。
    void foreach(std::function<void(uint64_t)> notify) {
      // 只访问有效前缀，已弹出的槽位即使仍有旧值也会跳过。
      for (size_t i = 0; i < count; i++) {
        notify(data[i]);
      }
    }
    // 移交全部区间后清零有效长度，保留已分配的数组。
    void clear() {
      count = 0;
    }
  };
  /*
   * Concurrently accessed extent (offset,length) cache
   * which permits put/get operation exclusively if no waiting is needed.
   * Implemented via a set of independent buckets (aka LocklessOpportunisticStack).
   * Each bucket keeps extents of specific size only: 4K, 8K, 12K...64K
   * which allows to avoid individual extent size tracking.
   * Each bucket permits a single operation at a given time only,
   * additional operations against the bucket are rejected meaning relevant
   * extents aren't not cached.
   */
  // 为 Btree2 的整段复用保留按长度分开的偏移栈。
  class OpportunisticExtentCache {
    // 默认以 4 KiB 为单位，超界长度饱和到没有实体栈的桶号。
    const LenPartitionedSetTraitsLinear myTraits;
    // 桶数限制可缓存的长度，单桶容量限制同长度区间数。
    enum {
      // 实体下标为零到十五，正长度中最大可缓存 60 KiB，64 KiB 对应下标十六。
      BUCKET_COUNT = 16,
      // 每种可缓存长度最多暂存十六个物理起点。
      EXTENTS_PER_BUCKET = 16, // amount of entries per single bucket,
                               // total amount of entries will be
                               // BUCKET_COUNT * EXTENTS_PER_BUCKET.
    };

    // 各桶可并行读写，同桶冲突由栈内引用计数裁决。
    std::vector<LocklessOpportunisticStack> buckets;
    // 累计成功取出的次数，排空缓存不会重置。
    std::atomic<size_t> hits = 0;
    // 快速路径尝试共享锁，遍历或排空取独占锁以稳定全部槽位。
    ceph::shared_mutex lock{
      ceph::make_shared_mutex(std::string(), false, false, false)
    };
  public:
    // 索引规则多预留一个桶，让过长区间不会挤入最后一个实体栈。
    OpportunisticExtentCache() :
      myTraits(BUCKET_COUNT + 1), // 16 regular buckets + 1 "catch-all" pseudo
                                  // one to be used for out-of-bound checking
                                  // since _get_*_size_bucket() methods imply
                                  // the last bucket usage for the entries
                                  // exceeding the max length.
      buckets(BUCKET_COUNT)
    {
      //buckets.resize(BUCKET_COUNT);
      // 为每个栈预留相同数量的偏移槽。
      for(auto& b : buckets) {
        b.init(EXTENTS_PER_BUCKET);
      }
    }
    // 尝试缓存完整归还段，失败时 Btree2 仍需将其放回树。
    bool try_put(uint64_t offset, uint64_t len) {
      // 无法立即取得共享锁就放弃缓存，避免等待全量遍历。
      if (!lock.try_lock_shared()) {
        return false;
      }
      bool ret = false;
      // 长度须能由桶号精确还原，起点也要满足基础对齐。
      ceph_assert(p2aligned(offset, myTraits.base));
      ceph_assert(p2aligned(len, myTraits.base));
      // 长度决定唯一目标桶，不能借用其他长度的空槽。
      auto idx = myTraits._get_bucket(len);
      // 排除越界桶后仍可能因栈满或竞争而失败。
      if (idx < buckets.size())
        ret = buckets[idx].try_put(offset);
      // 所有已取得共享锁的路径在返回前统一解锁。
      lock.unlock_shared();
      return ret;
    }
    // 仅尝试与请求等长的区间，命中后无需切分。
    bool try_get(uint64_t* offset, uint64_t len) {
      // 排空期间直接让调用者走树查找路径。
      if (!lock.try_lock_shared()) {
        return false;
      }
      bool ret = false;
      // 输出地址须有效，长度低位必须为零才能直接右移取桶号。
      ceph_assert(offset);
      ceph_assert(p2aligned(len, myTraits.base));
      size_t idx = len >> myTraits.base_bits;
      // 超界请求和空栈一样按未命中处理。
      if (idx < buckets.size()) {
        ret = buckets[idx].try_get(*offset);
        // 只有真正交出偏移才计一次命中。
        if (ret) {
          ++hits;
        }
      }
      // 取得或错过区间都要让出共享访问权。
      lock.unlock_shared();
      return ret;
    }
    // 原子读取累计命中数，不需要阻塞各桶访问。
    size_t get_hit_count() const {
      return hits.load();
    }
    // 在独占锁内查看全部缓存段，返回后这些段仍归缓存管理。
    void foreach(std::function<void(uint64_t offset, uint64_t length)> notify) {
      std::unique_lock _lock(lock);
      // 按桶访问有效偏移，用桶号恢复每段的字节长度。
      for (uint64_t i = 0; i < buckets.size(); i++) {
        auto cb = [&](uint64_t o) {
          notify(o, i << myTraits.base_bits);
        };
        // 同步执行回调，确保引用的桶号在本轮内有效。
        buckets[i].foreach(cb);
      }
    }
    // Hands every cached extent to notify and empties the cache. The lock
    // is taken exclusively, so concurrent try_put()/try_get() fail fast.
    // 精确占用前将缓存段交还树索引，避免遗漏尚未入树的空闲空间。
    void drain(std::function<void(uint64_t offset, uint64_t length)> notify) {
      // 独占锁覆盖移交与清空，避免同一偏移又被快速路径取走。
      std::unique_lock _lock(lock);
      for (uint64_t i = 0; i < buckets.size(); i++) {
        auto cb = [&](uint64_t o) {
          // 按原长度交付每个起点，接收方可据此与树中邻段合并。
          notify(o, i << myTraits.base_bits);
        };
        buckets[i].foreach(cb);
        // 当前桶全部通知完毕后再撤销其可用记录。
        buckets[i].clear();
      }
    }
  };

public:
  // 接收设备的字节容量、基础块大小和供派生实例使用的名称。
  AllocatorBase(std::string_view name,
		int64_t _capacity,
            int64_t _block_size);
  // 释放本实例持有的名称及关联钩子。
  virtual ~AllocatorBase();

  // 提供稳定的实例名引用，供备用分配器构造名称。
  const std::string& get_name() const override;

  // The following class implements Allocator's free extents histogram.
  // Which is a set of N buckets to track extents layout.
  // Extent matches a bucket depending on its length using the following
  // length spans:
  // [0..4K] (4K..16K] (16K..64K] .. (4M..16M] (16M..]
  // Each bucket tracks:
  // - total amount of extents of specific lengths
  // - amount of extents aligned with allocation boundary
  // - amount of allocation units in aligned extents
  //
  class FreeStateHistogram {
    const LenPartitionedSetTraitsPow2 myTraits;
    enum {
      BASE_BITS = 12, // 4096 bytes
      FACTOR = 2,
    };
    struct free_state_hist_bucket {
      size_t total = 0;
      size_t aligned = 0;
      size_t alloc_units = 0;
    };
    std::vector<free_state_hist_bucket> buckets;
  public:

    FreeStateHistogram(size_t num_buckets)
      : myTraits(num_buckets, BASE_BITS, FACTOR) {
      buckets.resize(num_buckets);
    }

    void record_extent(uint64_t alloc_unit, uint64_t off, uint64_t len);
    void foreach(
      std::function<void(uint64_t, uint64_t, uint64_t, uint64_t)> cb);
  };

private:
  class SocketHook;
  SocketHook* asok_hook = nullptr;
};

class AllocatorPerf {
private:
  CephContext* cct = nullptr;
protected:
  PerfCounters *logger = nullptr;
public:
  AllocatorPerf() = delete;
  AllocatorPerf(CephContext* cct, std::string_view name)
    : cct(cct)
  {
    _init_logger(name);
  }
  ~AllocatorPerf() {
    _shutdown_logger();
  }
private:
  void _init_logger(std::string_view name);
  void _shutdown_logger();
};

#endif
