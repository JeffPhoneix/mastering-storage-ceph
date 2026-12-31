// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_PRIORITY_CACHE_H
#define CEPH_PRIORITY_CACHE_H

#include <stdint.h>
#include <string>
#include <vector>
#include <memory>
#include <unordered_map>
#include "common/perf_counters.h"
#include "include/ceph_assert.h"

namespace PriorityCache {
  // Reserve 16384 slots for PriorityCache perf counters
  const int PERF_COUNTER_LOWER_BOUND = 1073741824;
  const int PERF_COUNTER_MAX_BOUND = 1073758208;

  enum MallocStats {
    M_FIRST = PERF_COUNTER_LOWER_BOUND,
    M_TARGET_BYTES,
    M_MAPPED_BYTES,
    M_UNMAPPED_BYTES,
    M_HEAP_BYTES,
    M_CACHE_BYTES,
    M_LAST,
  };

  // 管理器从零到十一依次满足需求，末级还可承接结余。
  enum Priority {
    PRI0,
    PRI1,
    PRI2,
    PRI3,
    PRI4,
    PRI5,
    PRI6,
    PRI7,
    PRI8,
    PRI9,
    PRI10,
    PRI11,
    // 末级本身参与分配，遍历上界需包含它。
    LAST = PRI11,
  };

  enum Extra {
    E_RESERVED = Priority::LAST+1,
    E_COMMITTED,
    E_LAST = E_COMMITTED,
  };

  // 返回含增长余量并按块向上对齐的容量，两个输入均为字节。
  int64_t get_chunk(uint64_t usage, uint64_t total_bytes);

  // 具体缓存负责估算需求和落实容量，管理器只协调各级预算。
  struct PriCache {
    // 允许通过共同接口释放不同缓存实现。
    virtual ~PriCache();

    /* Ask the cache to request memory for the given priority. Note that the
     * cache may ultimately be allocated less memory than it requests here.
     */
    // 根据总预算和本级已获份额报告仍想追加的字节数。
    virtual int64_t request_cache_bytes(PriorityCache::Priority pri, uint64_t total_cache) const = 0;

    // Get the number of bytes currently allocated to the given priority.
    // 读取指定级别的分配账目。
    virtual int64_t get_cache_bytes(PriorityCache::Priority pri) const = 0;

    // Get the number of bytes currently allocated to all priorities.
    // 汇总各级分配，用于区分基础额度与提交余量。
    virtual int64_t get_cache_bytes() const = 0;

    // Allocate bytes for a given priority.
    // 覆盖单级额度，每轮重算前由管理器清零。
    virtual void set_cache_bytes(PriorityCache::Priority pri, int64_t bytes) = 0;

    // Allocate additional bytes for a given priority.
    // 累加本轮获得的份额，保留此前轮次分配。
    virtual void add_cache_bytes(PriorityCache::Priority pri, int64_t bytes) = 0;

    /* Commit the current number of bytes allocated to the cache.  Space is
     * allocated in chunks based on the allocation size and current total size
     * of memory available for caches. */
    // 将各级额度转换为本缓存的提交容量并返回字节数。
    virtual int64_t commit_cache_size(uint64_t total_cache) = 0;

    /* Get the current number of bytes allocated to the cache. this may be
     * larger than the value returned by get_cache_bytes as it includes extra
     * space for future growth. */
    // 消费者从这里取得含额外空间的容量目标。
    virtual int64_t get_committed_size() const = 0;

    // Get the ratio of available memory this cache should target.
    // 返回参与同级分摊的相对权重。
    virtual double get_cache_ratio() const = 0;

    // Set the ratio of available memory this cache should target.
    // 调整之后轮次使用的目标比例。
    virtual void set_cache_ratio(double ratio) = 0;

    // Get the name of this cache.
    // 返回实现自身的名称，管理器另用注册名索引。
    virtual std::string get_cache_name() const = 0;

    // Rotate the bins
    // 推移统计窗口，让历史访问进入更旧的分组。
    virtual void shift_bins() = 0;

    // Import user bins (from PRI1 to LAST-1)
    // 批量设置中间优先级对应的分组边界。
    virtual void import_bins(const std::vector<uint64_t> &bins) = 0;

    // Set bins (PRI0 and LAST should be ignored)
    // 指定中间级别的结束位置，首尾级别由实现保留。
    virtual void set_bins(PriorityCache::Priority pri, uint64_t end_bin) = 0;

    // Get bins
    // 查询该优先级使用的分组边界。
    virtual uint64_t get_bins(PriorityCache::Priority pri) const = 0;
  };

  // 按进程堆用量调整总预算，再分给已注册缓存，调用方负责串行化。
  class Manager {
    // 借用上下文注册和撤销计数器，须覆盖管理器生存期。
    CephContext* cct = nullptr;
    // 管理器自行销毁总表，销毁前须从集合注销。
    PerfCounters* logger;
    // 仅启用计数器的缓存有此项，提交和移动窗口也按此表遍历。
    std::unordered_map<std::string, PerfCounters*> loggers;
    // 按注册名和级别定位该缓存的计数器编号。
    std::unordered_map<std::string, std::vector<int>> indexes;
    // 持有全部参与分配的缓存共享引用。
    std::unordered_map<std::string, std::shared_ptr<PriCache>> caches;

    // Start perf counter slots after the malloc stats.
    // 下一组编号从此边界继续，删除缓存不回收编号。
    int cur_index = MallocStats::M_LAST;

    // 缓存总预算下限，单位为字节。
    uint64_t min_mem = 0;
    // 缓存总预算上限，配置时应不低于下限。
    uint64_t max_mem = 0;
    // 用于比较堆映射量的目标字节数，区别于缓存上限。
    uint64_t target_mem = 0;
    // 最近一次调节所得的缓存总预算，供各级共同使用。
    uint64_t tuned_mem = 0;
    // 开启后先为每个缓存扣出提交时可能增加的空间。
    bool reserve_extra;
    // 用作管理器及所属缓存的计数器名称前缀。
    std::string name;
  public:
    // 从最小预算起步，构造期间即采样调节一次。
    Manager(CephContext *c, uint64_t min, uint64_t max, uint64_t target,
            bool reserve_extra, const std::string& name = std::string());
    // 先解除各缓存注册，再释放总表。
    ~Manager();
    // 更新下限，下一次调节才应用到预算。
    void set_min_memory(uint64_t min) {
      min_mem = min;
    }
    // 更新上限，不立即更改各缓存容量。
    void set_max_memory(uint64_t max) {
      max_mem = max;
    }
    // 修改堆用量目标，供后续采样比较。
    void set_target_memory(uint64_t target) {
      target_mem = target;
    }
    // 返回最近预算，实际提交容量还取决于各缓存实现。
    uint64_t get_tuned_mem() const {
      return tuned_mem;
    }
    // 名称须唯一，关闭计数器时仍参与分配但不会进入本管理器的提交循环。
    void insert(const std::string& name, const std::shared_ptr<PriCache> c,
                bool enable_perf_counters);
    // 按名注销并放下共享引用，其他持有者仍可使用缓存。
    void erase(const std::string& name);
    // 清空所有成员缓存，保留管理器总表。
    void clear();
    // 根据堆采样调整总额度，具体分配还需另行调用。
    void tune_memory();
    // 从高级到低级重新分配，再调用缓存提交容量。
    void balance();
    // 对登记在计数器表中的缓存推进统计窗口。
    void shift_bins();
  private:
    // 通过指针扣减共享余额，让下一优先级只能使用剩余字节。
    void balance_priority(int64_t *mem_avail, Priority pri);
  };
}

#endif
