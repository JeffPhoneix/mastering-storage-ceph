// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/ceph_context.h"
#include "rgw_sync_counters.h"
#include "common/perf_counters_key.h"

namespace sync_counters {

// 为一个来源区创建对象复制、日志读取和租约操作的统计项。
PerfCountersRef build(CephContext *cct, const std::string& name)
{
  // 仅在首尾哨兵之间分配本组指标。
  PerfCountersBuilder b(cct, name, l_first, l_last);

  // share these counters with ceph-mgr
  // 后续新增项继承可供管理器采集的优先级。
  b.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 记录每次实际传输的字节数及样本数，允许零字节对象。
  b.add_u64_avg(l_fetch, "fetch_bytes", "Number of object bytes replicated");
  // 成功却没有传输量的请求单独计数。
  b.add_u64_counter(l_fetch_not_modified, "fetch_not_modified", "Number of objects already replicated");
  // 拉取失败只增加错误次数。
  b.add_u64_counter(l_fetch_err, "fetch_errors", "Number of object replication errors");

  // 按请求采样日志轮询耗时。
  b.add_time_avg(l_poll, "poll_latency", "Average latency of replication log requests");
  // 独立累计失败次数，便于区分慢请求和失败请求。
  b.add_u64_counter(l_poll_err, "poll_errors", "Number of replication log request errors");

  // 租约操作的等待时间单独取平均。
  b.add_time_avg(l_lock, "lock_latency", "Average latency of sync lock operations");

  // 返回的独占指针携带上下文，销毁时先从集合注销再释放对象。
  auto logger = PerfCountersRef{ b.create_perf_counters(), cct };
  // 登记同一对象的地址，让集合可以采集这些样本。
  cct->get_perfcounters_collection()->add(logger.get());
  return logger;
}

} // namespace sync_counters

namespace sync_deltas {

// 为带标签的数据日志分片注册当前时间差。
void add_rgw_sync_delta_counters(PerfCountersBuilder *lpcb) {
  lpcb->set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  // 以秒展示最近一次设置的时长，不对历次差值求平均。
  lpcb->add_time(l_rgw_datalog_sync_delta, "sync_delta", "Sync delta between data log shard in seconds");
}

// 构建并注册一个分片专属的指标实例。
SyncDeltaCountersManager::SyncDeltaCountersManager(const std::string& name, CephContext *cct)
    : cct(cct)
{
  // 校验时只取基础名，建组时仍保留各区和分片标签。
  std::string_view key = ceph::perf_counters::key_name(name);
  // 传入其他指标族的名称会触发断言。
  ceph_assert(rgw_sync_delta_counters_key == key);
  // 使用时间差专属的索引区间。
  PerfCountersBuilder pcb(cct, name, l_rgw_sync_delta_first, l_rgw_sync_delta_last);
  // 先定义采样类型再创建实际存储。
  add_rgw_sync_delta_counters(&pcb);
  // 管理器持有唯一所有权，集合只借用指针。
  sync_delta_counters = std::unique_ptr<PerfCounters>(pcb.create_perf_counters());
  // 注册后即可按完整名称区分各分片。
  cct->get_perfcounters_collection()->add(sync_delta_counters.get());
}

// 数据同步准备写游标时更新差值，此时游标写入仍可能失败。
void SyncDeltaCountersManager::tset(int idx, ceph::timespan  v) {
  sync_delta_counters->tset(idx, v);
}

// 成员析构前撤销注册，避免集合继续引用已释放的对象。
SyncDeltaCountersManager::~SyncDeltaCountersManager() {
  cct->get_perfcounters_collection()->remove(sync_delta_counters.get());
}

} // namespace sync_deltas
