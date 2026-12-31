// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_MDS_PERF_COLLECTOR_H
#define CEPH_MGR_MDS_PERF_COLLECTOR_H

#include "mgr/MetricCollector.h"
#include "mgr/MDSPerfMetricTypes.h"

// MDS performance query class
// 将 MDS 分组结果与最近一份报告的时效信息一起交给模块。
class MDSPerfMetricCollector
  : public MetricCollector<MDSPerfMetricQuery, MDSPerfMetricLimit, MDSPerfMetricKey,
                           MDSPerfMetrics> {
private:
  // 全部订阅共享最近报告中指标滞后的活跃 MDS 秩集合。
  std::set<mds_rank_t> delayed_ranks;
  // 首次处理报告时才写入本机单调时钟的秒和纳秒。
  struct timespec last_updated_mono;

  // 调用者持收集器锁，复制集合而不消耗状态。
  void get_delayed_ranks(std::set<mds_rank_t> *ranks);

  // 持锁读取最近处理时刻，首份报告前本类未显式设置该值。
  void get_last_updated(utime_t *ts);
public:
  // 借用负责向 MDS 连接重发配置的监听器。
  MDSPerfMetricCollector(MetricListener &listener);

  // 接收 MDS 载荷，按分组和列覆盖已有值。
  void process_reports(const MetricPayload &payload) override;
  // 结果对象须为 MDSPerfCollector，编号不存在时不填充时效信息。
  int get_counters(PerfCollector *collector) override;
};

#endif // CEPH_MGR_MDS_PERF_COLLECTOR_H
