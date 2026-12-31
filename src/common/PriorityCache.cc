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

#include "PriorityCache.h"
#include "common/dout.h"
#include "perfglue/heap_profiler.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_prioritycache
#undef dout_prefix
#define dout_prefix *_dout << "prioritycache "

namespace PriorityCache
{
  // 由总预算确定对齐粒度，再计算单个缓存含余量的容量。
  int64_t get_chunk(uint64_t usage, uint64_t total_bytes)
  {
    // 先用全局预算计算块长，与单个缓存占用分开。
    uint64_t chunk = total_bytes;

    // Find the nearest power of 2
    // 先减一使原本为二次幂的预算不会翻倍。
    chunk -= 1;
    // 逐步填满最高置位以下的位，加一后进到二次幂边界。
    chunk |= chunk >> 1;
    chunk |= chunk >> 2;
    chunk |= chunk >> 4;
    chunk |= chunk >> 8;
    chunk |= chunk >> 16;
    chunk |= chunk >> 32;
    chunk += 1;
    // shrink it to 1/256 of the rounded up cache size
    // 取向上舍入后预算的二百五十六分之一。
    chunk /= 256;

    // bound the chunk size to be between 4MB and 64MB
    // 将对齐粒度限制在四至六十四 MiB。
    chunk = (chunk > 4ul*1024*1024) ? chunk : 4ul*1024*1024;
    chunk = (chunk < 64ul*1024*1024) ? chunk : 64ul*1024*1024;

    /* FIXME: Hardcoded to force get_chunk to never drop below 64MB. 
     * if RocksDB is used, it's a good idea to have N MB of headroom where
     * N is the target_file_size_base value.  RocksDB will read SST files
     * into the block cache during compaction which potentially can force out
     * all existing cached data.  Once compaction is finished, the SST data is
     * released leaving an empty cache.  Having enough headroom to absorb
     * compaction reads allows the kv cache grow even during extremely heavy
     * compaction workloads.
     */
    // 在用量上另加六十四 MiB，给压缩期间临时读入的数据留空间。
    uint64_t val = usage + 64*1024*1024;
    // 用余数判断是否已落在块边界。
    uint64_t r = (val) % chunk;
    // 仅补齐最后一个不完整块，整块无需再加。
    if (r > 0)
      val = val + chunk - r;
    return val;
  }

  // 先建立预算边界和统计对象，再进行首次内存调节。
  Manager::Manager(CephContext *c,
                   uint64_t min,
                   uint64_t max,
                   uint64_t target,
                   bool reserve_extra,
		   const std::string& name) :
      cct(c),
      caches{},
      min_mem(min),
      max_mem(max),
      target_mem(target),
      // 第一次采样从下限起算。
      tuned_mem(min),
      reserve_extra(reserve_extra),
      // 未指定名称时使用默认计数器前缀。
      name(name.empty() ? "prioritycache" : name)
  {
    PerfCountersBuilder b(cct, this->name, MallocStats::M_FIRST, MallocStats::M_LAST);

    b.add_u64(MallocStats::M_TARGET_BYTES, "target_bytes",
              "target process memory usage in bytes", "t",
              PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));

    b.add_u64(MallocStats::M_MAPPED_BYTES, "mapped_bytes",
              "total bytes mapped by the process", "m",
              PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));

    b.add_u64(MallocStats::M_UNMAPPED_BYTES, "unmapped_bytes",
              "unmapped bytes that the kernel has yet to reclaim", "u",
              PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));

    b.add_u64(MallocStats::M_HEAP_BYTES, "heap_bytes",
              "aggregate bytes in use by the heap", "h",
              PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));

    b.add_u64(MallocStats::M_CACHE_BYTES, "cache_bytes",
              "current memory available for caches.", "c",
              PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));

    logger = b.create_perf_counters();
    cct->get_perfcounters_collection()->add(logger);

    // 首次调节会写入总表，因此必须在注册之后进行。
    tune_memory();
  }

  // 析构时先解除各缓存注册，最后释放管理器自身的计数器。
  Manager::~Manager()
  {
    // 清理成员缓存的计数器和共享引用。
    clear();
    // 先让集合停止引用总表，再删除对象。
    cct->get_perfcounters_collection()->remove(logger);
    delete logger;
  }

  // 以分配器报告的堆映射量为反馈，调节下一次可分配的缓存字节数。
  void Manager::tune_memory()
  {
    // 从零开始接收采样，此处不根据属性查询返回值分支。
    size_t heap_size = 0;
    size_t unmapped = 0;
    uint64_t mapped = 0;

    // 请求分配器归还空闲内存后再取样。
    ceph_heap_release_free_memory();
    // 读取堆总字节数，其中可能包含已解除映射的页。
    ceph_heap_get_numeric_property("generic.heap_size", &heap_size);
    // 单独读取页堆已解除映射的字节数。
    ceph_heap_get_numeric_property("tcmalloc.pageheap_unmapped_bytes", &unmapped);
    // 以两项之差估算映射量，不能直接当作进程常驻集。
    mapped = heap_size - unmapped;

    // 沿用上一次预算，并先按可能变更的上下限裁剪。
    uint64_t new_size = tuned_mem;
    new_size = (new_size < max_mem) ? new_size : max_mem;
    new_size = (new_size > min_mem) ? new_size : min_mem;

    // Approach the min/max slowly, but bounce away quickly.
    // 映射量低于目标时，按目标的空余比例向上限靠近。
    if ((uint64_t) mapped < target_mem) {
      double ratio = 1 - ((double) mapped / target_mem);
      // 扩张基数是距缓存上限的差额。
      new_size += ratio * (max_mem - new_size);
    } else { 
      // 达到或超过目标时以映射量为分母，要求该值非零。
      double ratio = 1 - ((double) target_mem / mapped);
      // 仅对高于缓存下限的部分按比例收缩。
      new_size -= ratio * (new_size - min_mem);
    }

    ldout(cct, 5) << __func__
                  << " target: " << target_mem
                  << " mapped: " << mapped  
                  << " unmapped: " << unmapped
                  << " heap: " << heap_size
                  << " old mem: " << tuned_mem
                  << " new mem: " << new_size << dendl;

    // 保存预算供后续分配使用，此处尚未调整具体缓存。
    tuned_mem = new_size;

    logger->set(MallocStats::M_TARGET_BYTES, target_mem);
    logger->set(MallocStats::M_MAPPED_BYTES, mapped);
    logger->set(MallocStats::M_UNMAPPED_BYTES, unmapped);
    logger->set(MallocStats::M_HEAP_BYTES, heap_size);
    logger->set(MallocStats::M_CACHE_BYTES, new_size);
  }

  // 通过唯一注册名把缓存加入分配集合。
  void Manager::insert(const std::string& name, std::shared_ptr<PriCache> c,
                       bool enable_perf_counters)
  {
    // 重名会触发断言，不能用重复注册替换缓存。
    ceph_assert(!caches.count(name));
    ceph_assert(!indexes.count(name));

    // 保存共享引用，使缓存能跨轮参与分配。
    caches.emplace(name, c);

    // 关闭统计时到此返回，后续按日志表遍历的提交也会跳过它。
    if (!enable_perf_counters) {
      return;
    }

    // TODO: If we ever assign more than
    // PERF_COUNTER_MAX_BOUND - PERF_COUNTER_LOWER_BOUND perf counters for
    // priority caching we could run out of slots.  Recycle them some day?
    // Also note that start and end are *exclusive*.
    int start = cur_index++;
    int end = cur_index + Extra::E_LAST + 1;

    ceph_assert(end < PERF_COUNTER_MAX_BOUND);
    indexes.emplace(name, std::vector<int>(Extra::E_LAST + 1));

    PerfCountersBuilder b(cct, this->name + ":" + name, start, end);

    b.add_u64(cur_index + Priority::PRI0, "pri0_bytes",
              "bytes allocated to pri0", "p0",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI1, "pri1_bytes",
              "bytes allocated to pri1", "p1",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI2, "pri2_bytes",
              "bytes allocated to pri2", "p2",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI3, "pri3_bytes",
              "bytes allocated to pri3", "p3",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI4, "pri4_bytes",
              "bytes allocated to pri4", "p4",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI5, "pri5_bytes",
              "bytes allocated to pri5", "p5",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI6, "pri6_bytes",
              "bytes allocated to pri6", "p6",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI7, "pri7_bytes",
              "bytes allocated to pri7", "p7",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI8, "pri8_bytes",
              "bytes allocated to pri8", "p8",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI9, "pri9_bytes",
              "bytes allocated to pri9", "p9",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI10, "pri10_bytes",
              "bytes allocated to pri10", "p10",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Priority::PRI11, "pri11_bytes",
              "bytes allocated to pri11", "p11",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Extra::E_RESERVED, "reserved_bytes",
              "bytes reserved for future growth.", "r",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    b.add_u64(cur_index + Extra::E_COMMITTED, "committed_bytes",
              "total bytes committed,", "c",
              PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));

    for (int i = 0; i < Extra::E_LAST+1; i++) {
      indexes[name][i] = cur_index + i;
    }

    auto l = b.create_perf_counters();
    loggers.emplace(name, l);
    cct->get_perfcounters_collection()->add(l);

    cur_index = end;
  }

  // 注销指定缓存，兼容没有单独计数器的注册项。
  void Manager::erase(const std::string& name)
  {
    auto li = loggers.find(name);
    // 只对实际登记过的计数器执行注销和释放。
    if (li != loggers.end()) {
      cct->get_perfcounters_collection()->remove(li->second);
      delete li->second;
      loggers.erase(li);
    }
    // 无论是否开启统计都撤掉索引与缓存引用。
    indexes.erase(name);
    caches.erase(name);
  }

  // 批量解除注册，保留管理器自己的预算和总表。
  void Manager::clear()
  {
    auto li = loggers.begin();
    // 逐个注销再删除，沿擦除返回的后继继续。
    while (li != loggers.end()) {
      cct->get_perfcounters_collection()->remove(li->second);
      delete li->second;
      li = loggers.erase(li);
    }
    // 计数器清完后释放索引和所有缓存引用。
    indexes.clear();
    caches.clear();
  }

  // 从本轮总预算逐级扣款，分完后再交给具体缓存提交。
  void Manager::balance()
  {
    // 用有符号余额识别预留额超过预算的情况。
    int64_t mem_avail = tuned_mem;
    // Each cache is going to get a little extra from get_chunk, so shrink the
    // available memory here to compensate.
    // 开启预留时按注册缓存数提前扣除增长空间。
    if (reserve_extra) {
      // 以一字节用量估算预留额，六十四 MiB 余量之外还会再对齐一块。
      mem_avail -= get_chunk(1, tuned_mem) * caches.size();
    }

    // 预留超支时仍要继续逐级清掉上轮旧额度。
    if (mem_avail < 0) {
      // There's so little memory available that just assigning a chunk per
      // cache pushes us over the limit. Set mem_avail to 0 and continue to
      // ensure each priority's byte counts are zeroed in balance_priority.
      mem_avail = 0;
    }

    // Assign memory for each priority level
    // 从最高级到末级共享同一份递减的余额。
    for (int i = 0; i < Priority::LAST+1; i++) {
      ldout(cct, 10) << __func__ << " assigning cache bytes for PRI: " << i << dendl;

      auto pri = static_cast<Priority>(i);
      // 每级先重置旧账，再按当前需求分摊。
      balance_priority(&mem_avail, pri);

      // Update the per-priority perf counters
      for (auto &l : loggers) {
        auto it = caches.find(l.first);
        ceph_assert(it != caches.end());

        auto bytes = it->second->get_cache_bytes(pri);
        l.second->set(indexes[it->first][pri], bytes);
      }
    }
    // assert if we assigned more memory than is available.
    // 此断言只覆盖基础分配，提交时还可能增加余量。
    ceph_assert(mem_avail >= 0);

    // 提交循环按计数器表查找缓存，未开启统计的注册项不会走到这里。
    for (auto &l : loggers) {
      auto it = caches.find(l.first);
      // 每个计数器必须仍对应一个存活缓存。
      ceph_assert(it != caches.end());

      // Commit the new cache size
      // 将总预算交给具体实现计算提交容量，供后续调整缓存使用。
      int64_t committed = it->second->commit_cache_size(tuned_mem);
      // Update the perf counters
      // 各级合计与提交值之差才是为增长留出的空间。
      int64_t alloc = it->second->get_cache_bytes();

      l.second->set(indexes[it->first][Extra::E_RESERVED], committed - alloc);
      l.second->set(indexes[it->first][Extra::E_COMMITTED], committed);
    }
  }

  // 推进已登记计数器的缓存所维护的历史窗口。
  void Manager::shift_bins()
  {
    // 这里与提交阶段使用同一组注册名。
    for (auto &l : loggers) {
      auto it = caches.find(l.first);
      // 由具体缓存决定如何轮换分组。
      it->second->shift_bins();
    }
  }

  // 在单个优先级内反复分配，满足需求的缓存退出本级竞争。
  void Manager::balance_priority(int64_t *mem_avail, Priority pri)
  {
    // 复制共享引用以便从候选表删项，分配仍写入原缓存。
    std::unordered_map<std::string, std::shared_ptr<PriCache>> tmp_caches = caches;
    // 当前轮的分母只统计仍参与竞争的权重。
    double cur_ratios = 0;
    // 单独累加下一轮权重，避免中途改变本轮分母。
    double new_ratios = 0;
    uint64_t round = 0;

    // First, zero this priority's bytes, sum the initial ratios.
    // 每次进入新级别都遍历全部缓存，即使已无余额。
    for (auto it = caches.begin(); it != caches.end(); it++) {
      // 只清当前级别，保留此前高级别已分到的额度。
      it->second->set_cache_bytes(pri, 0);
      // 汇总初始权重供首轮归一化。
      cur_ratios += it->second->get_cache_ratio();
    }

    // For other priorities, loop until caches are satisified or we run out of
    // memory (stop if we can't guarantee a full byte allocation).
    // 余额必须严格多于候选数，恰好每家一字节也会停止本轮分摊。
    while (!tmp_caches.empty() && *mem_avail > static_cast<int64_t>(tmp_caches.size())) {
      // 本轮全部候选都用同一笔起始余额计算份额。
      uint64_t total_assigned = 0;
      // 遍历过程中就地移除已满足的候选。
      for (auto it = tmp_caches.begin(); it != tmp_caches.end();) {
        // 以总预算询问当前缺口，缓存可计入此前各轮已得份额。
        int64_t cache_wants = it->second->request_cache_bytes(pri, tuned_mem);
        // Usually the ratio should be set to the fraction of the current caches'
        // assigned ratio compared to the total ratio of all caches that still
        // want memory.  There is a special case where the only caches left are
        // all assigned 0% ratios but still want memory.  In that case, give 
        // them an equal shot at the remaining memory for this priority.
        // 权重和为零时默认均分，分母取当时仍在表内的缓存数。
        double ratio = 1.0 / tmp_caches.size();
        // 有正权重时按本轮权重总和归一化。
        if (cur_ratios > 0) {
          ratio = it->second->get_cache_ratio() / cur_ratios;
        }
        // 份额截为整字节，尾数暂留在余额中。
        int64_t fair_share = static_cast<int64_t>(*mem_avail * ratio);

        ldout(cct, 10) << __func__ << " " << it->first
                       << " pri: " << (int) pri
                       << " round: " << round
                       << " wanted: " << cache_wants
                       << " ratio: " << it->second->get_cache_ratio()
                       << " cur_ratios: " << cur_ratios
                       << " fair_share: " << fair_share
                       << " mem_avail: " << *mem_avail
                       << dendl;

        // 需求超过份额的缓存仍可进入下一轮。
        if (cache_wants > fair_share) {
          // If we want too much, take what we can get but stick around for more
          // 先记入本轮可得份额，后续按新缺口再申请。
          it->second->add_cache_bytes(pri, fair_share);
          total_assigned += fair_share;
          // 只有仍未满足的缓存进入下一轮权重和。
          new_ratios += it->second->get_cache_ratio();
          ++it;
        } else {
          // Otherwise assign only what we want
          // 需求已可满足时只发正的缺口，零或负值不扣款。
          if (cache_wants > 0) {
            it->second->add_cache_bytes(pri, cache_wants);
            total_assigned += cache_wants;
          }
          // Either the cache didn't want anything or got what it wanted, so
          // remove it from the tmp list.
          // 从临时候选表退出，不影响下一优先级重新参与。
          it = tmp_caches.erase(it);
        }
      }
      // Reset the ratios 
      // 汇总扣款后才切换到下一轮权重。
      *mem_avail -= total_assigned;
      cur_ratios = new_ratios;
      // 清空累加器，避免后续轮次重复计权。
      new_ratios = 0;
      ++round;
    }

    // If this is the last priority, divide up any remaining memory based
    // solely on the ratios, on top of what the loop above granted the caches
    // that asked at this priority.
    // 末级把余款再按原始配置比例分一次，不再询问缺口。
    if (pri == Priority::LAST) {
      uint64_t total_assigned = 0;
      // 已经满足的缓存也可参与末级追加。
      for (auto it = caches.begin(); it != caches.end(); it++) {
        double ratio = it->second->get_cache_ratio();
        // 此处不归一化，配置比例之和会影响最终余款。
        int64_t fair_share = static_cast<int64_t>(*mem_avail * ratio);
        // 截断后不足一字节的份额跳过。
        if (fair_share > 0) {
          // 追加到末级已有额度上，保留此前按需分配的部分。
          it->second->add_cache_bytes(Priority::LAST, fair_share);
          total_assigned += fair_share;
        }
      }
      // 只扣实际追加数，整数截断可能留下零头。
      *mem_avail -= total_assigned;
      return;
    }
  }

  // 为通过基类释放具体缓存提供虚析构入口。
  PriCache::~PriCache()
  {
  }
}
