// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"
#include "include/container_ios.h"

#include "messages/MMgrReport.h"
#include "mgr/MDSPerfMetricTypes.h"
#include "mgr/MDSPerfMetricCollector.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr.mds_perf_metric_collector " << __func__ << " "

// 将 MDS 查询变更交给服务端对应的监听器。
MDSPerfMetricCollector::MDSPerfMetricCollector(MetricListener &listener)
  : MetricCollector<MDSPerfMetricQuery,
                    MDSPerfMetricLimit,
                    MDSPerfMetricKey,
                    MDSPerfMetrics>(listener) {
}

// 合并一份 MDS 报告并刷新全体查询共用的时效信息。
void MDSPerfMetricCollector::process_reports(const MetricPayload &payload) {
  // 服务端已按变体分派，这里直接借用载荷中的完整报告。
  const MDSPerfMetricReport &metric_report = std::get<MDSMetricPayload>(payload).metric_report;

  // 持锁直到时钟更新完毕，避免读取者拿到新数值和旧延迟集合。
  std::lock_guard locker(lock);
  // 通用层按查询和分组定位槽位，未出现的组仍保留到读取时。
  process_reports_generic(
    metric_report.reports, [](PerformanceCounter *counter, const PerformanceCounter &update) {
      // 用本次报告覆盖两个分量，例如客户端能力缓存的命中数和未命中数。
      counter->first = update.first;
      counter->second = update.second;
    });

  // update delayed rank set
  // 用新集合整体替换旧集合，已恢复的秩随之移出。
  delayed_ranks = metric_report.rank_metrics_delayed;
  dout(20) << ": delayed ranks=[" << delayed_ranks << "]" << dendl;

  // 即使查询表为空也记录本机处理时刻，供模块判断切换后是否收到新报告。
  clock_gettime(CLOCK_MONOTONIC_COARSE, &last_updated_mono);
}

// 在一次加锁期间取走该编号的数据并复制共享状态。
int MDSPerfMetricCollector::get_counters(PerfCollector *collector) {
  // 上层按编号构造具体结果对象，此处向下转换没有运行时类型检查。
  MDSPerfCollector *c = static_cast<MDSPerfCollector *>(collector);

  // 与报告写入互斥，两个辅助函数沿用这把锁。
  std::lock_guard locker(lock);

  // 先验证结果表并移交分组，成功后该编号从空表继续收集。
  int r = get_counters_generic(c->query_id, &c->counters);
  // 编号不存在时原样返回错误，避免附上无关的全局时效信息。
  if (r != 0) {
    return r;
  }

  // 复制最近报告的滞后集合，其他编号仍可读取。
  get_delayed_ranks(&c->delayed_ranks);

  // 时间对应最近一次处理报告，未必对应每个键的最后一次更新。
  get_last_updated(&c->last_updated_mono);
  return r;
}

// 将滞后秩复制给调用方，后续报告不会改写这份副本。
void MDSPerfMetricCollector::get_delayed_ranks(std::set<mds_rank_t> *ranks) {
  // 检查外层读取仍持锁，防止与整体替换集合交错。
  ceph_assert(ceph_mutex_is_locked(lock));
  *ranks = delayed_ranks;
}

// 保留单调时钟的时间基准，将秒和纳秒转成模块读取的时间类型。
void MDSPerfMetricCollector::get_last_updated(utime_t *ts) {
  // 读写时间戳与报告状态使用同一把锁。
  ceph_assert(ceph_mutex_is_locked(lock));
  *ts = utime_t(last_updated_mono);
}
