// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"

#include "messages/MMgrReport.h"
#include "OSDPerfMetricCollector.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr.osd_perf_metric_collector " << __func__ << " "

// 将 OSD 查询注册和撤销接入服务端的配置通知。
OSDPerfMetricCollector::OSDPerfMetricCollector(MetricListener &listener)
  : MetricCollector<OSDPerfMetricQuery,
                    OSDPerfMetricLimit,
                    OSDPerfMetricKey,
                    OSDPerfMetricReport>(listener) {
}

// 把本批各查询的增量合入仍未被模块取走的结果。
void OSDPerfMetricCollector::process_reports(const MetricPayload &payload) {
  // 从 OSD 变体借用按查询索引的报告，沿用消息内的数据。
  const std::map<OSDPerfMetricQuery, OSDPerfMetricReport> &reports =
    std::get<OSDMetricPayload>(payload).report;

  // 串行化各批累加与模块取数，防止同一组在更新中途被移走。
  std::lock_guard locker(lock);
  // 共享逻辑负责对齐列并为每个订阅定位独立槽位。
  process_reports_generic(
    reports, [](PerformanceCounter *counter, const PerformanceCounter &update) {
      // 第一项按列累加操作次数、字节数或延迟纳秒总和。
      counter->first += update.first;
      // 延迟列还需累计样本数，供读取方按总次数计算平均值。
      counter->second += update.second;
    });
}

// 按编号移交自上次读取以来的累计结果。
int OSDPerfMetricCollector::get_counters(PerfCollector *collector) {
  // 服务端传入具体的 OSD 结果对象，基类只携带编号。
  OSDPerfCollector *c = static_cast<OSDPerfCollector *>(collector);

  // 持锁完成查找和移交，后续报告写入清空后的表。
  std::lock_guard locker(lock);
  // 未找到编号时向模块层透传负的 ENOENT。
  return get_counters_generic(c->query_id, &c->counters);
}
