// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/perf_counters_collection.h"

namespace sync_counters {

// 数据同步线程按来源区建组，首尾编号只划定构建器的索引范围。
enum {
  l_first = 805000,

  // 每次返回传输量时采样对象字节数。
  l_fetch,
  // 拉取成功但未返回传输量时计一次。
  l_fetch_not_modified,
  // 远端对象拉取返回负值时计一次。
  l_fetch_err,

  // 复制日志请求的耗时样本。
  l_poll,
  // 日志请求在发送或收取阶段报告的错误次数。
  l_poll_err,

  // 同步租约操作的耗时样本。
  l_lock,

  l_last,
};

// 注册指定名称的指标组，调用方保留返回的管理引用。
PerfCountersRef build(CephContext *cct, const std::string& name);

} // namespace sync_counters

// 带分片标签的指标名必须共用这个基础名称。
const std::string rgw_sync_delta_counters_key = "rgw_sync_delta";

namespace sync_deltas {

// 分片时间差独立编号，避免与按来源区统计的请求混用。
enum {
  l_rgw_sync_delta_first = 806000,
  // 增量数据日志已知更新时间与本次游标时间之差。
  l_rgw_datalog_sync_delta,
  l_rgw_sync_delta_last,
};

// 每个数据同步分片在跟踪游标期间维护一组时间差指标。
class SyncDeltaCountersManager {
  // 独占指标对象，注册表仅接收其地址。
  std::unique_ptr<PerfCounters> sync_delta_counters;
  // 借用注册时的上下文，以便销毁前从同一集合移除。
  CephContext *cct;

public:
  // 名称携带本地区、来源区和分片编号。
  SyncDeltaCountersManager(const std::string& name, CephContext *cct);

  // 按索引覆盖当前时长，输入保留时间单位。
  void tset(int idx, ceph::timespan v);

  // 注销后再由成员释放指标内存。
  ~SyncDeltaCountersManager();
};

} // namespace sync_deltas
