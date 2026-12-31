// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "scrub_metrics.h"

namespace crimson::osd::scrub {

// 将所属 PG 的计数器和副本数量注册到当前 Seastar 执行分片。
void ScrubMetrics::register_metrics(
  const std::string& pool_type,
  const std::string& scrub_level,
  const std::string& pg_id)
{
  // Guard against double registration
  // 同一实例只接受首次标签，后续传入新深度也不会重建指标。
  if (metrics_registered) {
    return;
  }

  namespace sm = seastar::metrics;

  // 同一组指标共用标签，按池类型、深度标识和具体 PG 区分。
  std::vector<sm::label_instance> labels = {
    sm::label_instance("pool_type", pool_type),
    // 当前 PG 构造时传入 unknown，不能据此区分后续每轮深浅。
    sm::label_instance("scrub_level", scrub_level),
    sm::label_instance("pg_id", pg_id)
  };

  // 注册绑定成员值的指标组，采集时读取该 PG 累积的值。
  metrics.add_group("scrub", {
    // Scrub I/O metrics (common)
    // 映射头与键值内容分开计量，每类均区分调用数和字节数。
    sm::make_counter("omapgetheader_cnt", omapgetheader_cnt,
      sm::description("omap get header calls count"),
      labels),
    sm::make_counter("omapgetheader_bytes", omapgetheader_bytes,
      sm::description("bytes read by omap get header"),
      labels),
    sm::make_counter("omapget_cnt", omapget_cnt,
      sm::description("omap get calls count"),
      labels),
    sm::make_counter("omapget_bytes", omapget_bytes,
      sm::description("total bytes read by omap get"),
      labels),

    // Pool-specific I/O metrics
    // 属性和状态查询只记录次数，数据读取另记字节数。
    sm::make_counter("getattr_cnt", getattr_cnt,
      sm::description("get_attr calls count"),
      labels),
    sm::make_counter("stats_cnt", stats_cnt,
      sm::description("stats calls count"),
      labels),
    sm::make_counter("read_cnt", read_cnt,
      sm::description("read calls count"),
      labels),
    sm::make_counter("read_bytes", read_bytes,
      sm::description("total bytes read"),
      labels),

    // Scrub session metrics
    // 进入会话和经过预约是两个时间点，中途被拒绝时只到达前者。
    sm::make_counter("started_cnt", started_cnt,
      sm::description("scrubs that got started"),
      labels),
    sm::make_counter("active_started_cnt", active_started_cnt,
      sm::description("scrubs that got past replicas reservation"),
      labels),
    // 末块收尾时累计成功次数和包含预约等待的毫秒数。
    sm::make_counter("successful_cnt", successful_cnt,
      sm::description("successful scrubs count"),
      labels),
    sm::make_counter("successful_elapsed", successful_elapsed,
      sm::description("time to complete a successful scrub"),
      labels),
    // 会话失败与下方副本预约失败使用不同的累计值。
    sm::make_counter("failed_cnt", failed_cnt,
      sm::description("failed scrubs count"),
      labels),
    sm::make_counter("failed_elapsed", failed_elapsed,
      sm::description("time from start to failure"),
      labels),
    // 写与区间相交后可能抢占或等待，相交次数不能当成阻塞次数。
    sm::make_counter("write_intersects", write_intersects,
      sm::description("client write op intersects chunk range"),
      labels),
    sm::make_counter("write_blocked", write_blocked,
      sm::description("write op did not preempt the scrub"),
      labels),
    // 此项按块尝试计数，粒度不同于写准入的判定次数。
    sm::make_counter("preempted_cnt", preempted_cnt,
      sm::description("chunk scrubs preempted by client writes"),
      labels),

    // Reservation process metrics
    // 成功耗时覆盖整组副本，逐个授权不会分别增加成功数。
    sm::make_counter("rsv_successful_cnt", rsv_successful_cnt,
      sm::description("successful replicas reservation count"),
      labels),
    sm::make_counter("rsv_successful_elapsed", rsv_successful_elapsed,
      sm::description("time to complete a successful replicas reservation"),
      labels),
    // 中止、拒绝和免预约分项统计，免预约不产生失败耗时。
    sm::make_counter("rsv_aborted_cnt", rsv_aborted_cnt,
      sm::description("failed attempt to reserve replicas due to an abort"),
      labels),
    sm::make_counter("rsv_rejected_cnt", rsv_rejected_cnt,
      sm::description("reservation failed due to a 'rejected' response"),
      labels),
    sm::make_counter("rsv_skipped_cnt", rsv_skipped_cnt,
      sm::description("reservation skipped for high-priority scrubs"),
      labels),
    // 失败时长累计拒绝与中止两条路径的整毫秒数。
    sm::make_counter("rsv_failed_elapsed", rsv_failed_elapsed,
      sm::description("time for a replicas reservation process to fail"),
      labels),
    // 副本数随实际成员变化可增可减，使用当前值而非单调计数器。
    sm::make_gauge("rsv_secondaries_num", rsv_secondaries_num,
      sm::description("number of replicas"),
      labels)
  });

  // 整组注册完成后再标记，重复调用将直接返回。
  metrics_registered = true;
}

void ScrubMetrics::dump(ceph::Formatter* f) const
{
  f->open_object_section("scrub_metrics");

  f->open_object_section("io_metrics");
  f->dump_unsigned("omapgetheader_cnt", omapgetheader_cnt);
  f->dump_unsigned("omapgetheader_bytes", omapgetheader_bytes);
  f->dump_unsigned("omapget_cnt", omapget_cnt);
  f->dump_unsigned("omapget_bytes", omapget_bytes);
  f->dump_unsigned("getattr_cnt", getattr_cnt);
  f->dump_unsigned("stats_cnt", stats_cnt);
  f->dump_unsigned("read_cnt", read_cnt);
  f->dump_unsigned("read_bytes", read_bytes);
  f->close_section();

  f->open_object_section("session_metrics");
  f->dump_unsigned("started_cnt", started_cnt);
  f->dump_unsigned("active_started_cnt", active_started_cnt);
  f->dump_unsigned("successful_cnt", successful_cnt);
  f->dump_unsigned("successful_elapsed", successful_elapsed);
  f->dump_unsigned("failed_cnt", failed_cnt);
  f->dump_unsigned("failed_elapsed", failed_elapsed);
  f->dump_unsigned("write_intersects", write_intersects);
  f->dump_unsigned("write_blocked", write_blocked);
  f->dump_unsigned("preempted_cnt", preempted_cnt);
  f->close_section();

  f->open_object_section("reservation_metrics");
  f->dump_unsigned("rsv_successful_cnt", rsv_successful_cnt);
  f->dump_unsigned("rsv_successful_elapsed", rsv_successful_elapsed);
  f->dump_unsigned("rsv_aborted_cnt", rsv_aborted_cnt);
  f->dump_unsigned("rsv_rejected_cnt", rsv_rejected_cnt);
  f->dump_unsigned("rsv_skipped_cnt", rsv_skipped_cnt);
  f->dump_unsigned("rsv_failed_elapsed", rsv_failed_elapsed);
  f->dump_unsigned("rsv_secondaries_num", rsv_secondaries_num);
  f->close_section();

  f->close_section();
}

} // namespace crimson::osd::scrub
