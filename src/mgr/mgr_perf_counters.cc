// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "mgr_perf_counters.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/ceph_context.h"

// 缓存查找会先判空，初始化前的访问只更新缓存内部统计。
PerfCounters *perfcounter = NULL;

// 为本进程建立缓存查询统计，与每个 Python 模块的资源采样分组分开。
int mgr_perf_start(CephContext *cct)
{
  // 按枚举的开区间为 mgr 组分配指标位置。
  PerfCountersBuilder plb(cct, "mgr", l_mgr_first, l_mgr_last);
  // 后续两个计数器沿用同一默认展示优先级。
  plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // LFUCache 在计入命中时递增此累计值。
  plb.add_u64_counter(l_mgr_cache_hit, "cache_hit", "Cache hits");
  // 查询关闭记账只影响本次查找，随后插入新键仍会调用 mark_miss。
  plb.add_u64_counter(l_mgr_cache_miss, "cache_miss", "Cache miss");

  // 保存构建完成的实例，供缓存路径按枚举索引递增。
  perfcounter = plb.create_perf_counters();
  // 加入当前上下文的计数器集合后即可按 mgr 分组读取。
  cct->get_perfcounters_collection()->add(perfcounter);
  // 注册路径正常走完即返回成功。
  return 0;
}

// 注销已创建的统计组，调用方须确保缓存路径不再使用该实例。
void mgr_perf_stop(CephContext *cct)
{
  // 未曾创建计数器时调用会触发断言。
  ceph_assert(perfcounter);
  // 先从上下文集合移除，避免集合继续持有即将释放的对象。
  cct->get_perfcounters_collection()->remove(perfcounter);
  // 释放后指针值仍保留，不能依赖非空检查重复清理。
  delete perfcounter;
}
