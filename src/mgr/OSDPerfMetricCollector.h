// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef OSD_PERF_METRIC_COLLECTOR_H_
#define OSD_PERF_METRIC_COLLECTOR_H_

#include "mgr/MetricCollector.h"
#include "mgr/OSDPerfMetricTypes.h"

// 按订阅累计各 OSD 上报的分组增量，读取时交出当前批次。
/**
 * OSD performance query class.
 */
class OSDPerfMetricCollector
  : public MetricCollector<OSDPerfMetricQuery, OSDPerfMetricLimit, OSDPerfMetricKey,
                           OSDPerfMetricReport> {
public:
  // 借用负责刷新 OSD 查询配置的监听器。
  OSDPerfMetricCollector(MetricListener &listener);

  // 接收 OSD 载荷并逐列累加同键数值。
  void process_reports(const MetricPayload &payload) override;
  // 结果对象须为 OSDPerfCollector，读取成功后该编号重新累计。
  int get_counters(PerfCollector *collector) override;
};

#endif // OSD_PERF_METRIC_COLLECTOR_H_
