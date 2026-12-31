// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once
#include "include/common_fwd.h"

// 各缓存实例共用进程级计数器，未注册时仍可维护各自的命中统计。
extern PerfCounters* perfcounter;

// 由 MgrStandby 初始化时创建并注册 mgr 计数器组。
extern int mgr_perf_start(CephContext* cct);
// 调用前须停止所有写入，释放后全局指针不会自动置空。
extern void mgr_perf_stop(CephContext* cct);

// 构建器用首尾两个哨兵限定索引范围，中间的每个位置对应一个计数器。
enum {
  // 第一个有效索引紧随此下界。
  l_mgr_first,

  // 累计要求记账且查到有效条目的次数。
  l_mgr_cache_hit,
  // 统计启用记账的查询未命中次数，插入新键也会额外计一次。
  l_mgr_cache_miss,

  // 上界本身不占用计数槽。
  l_mgr_last,
};

