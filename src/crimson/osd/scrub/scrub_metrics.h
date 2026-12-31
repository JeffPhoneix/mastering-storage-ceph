// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/metrics.hh>
#include <seastar/core/metrics_registration.hh>
#include "common/Formatter.h"

namespace crimson::osd::scrub {

/**
 * ScrubMetrics
 *
 * Seastar metrics for scrub operations in Crimson OSD.
 * Replaces the classic OSD perf counters with Seastar's native metrics system.
 */
// 每个 PG 控制器持有一组分片本地指标，多轮巡检共用这些累计值。
class ScrubMetrics {
public:
  // Scrub I/O metrics (common to all pool types)
  // 记录读取对象映射头的调用次数。
  uint64_t omapgetheader_cnt = 0;
  // 只累计映射头字节，不并入键值读取量。
  uint64_t omapgetheader_bytes = 0;
  // 记录对象映射读取调用次数，区别于返回的键数。
  uint64_t omapget_cnt = 0;
  // 累计调用方报告的映射数据字节数。
  uint64_t omapget_bytes = 0;

  // Pool-specific I/O metrics
  // 读取对象属性的调用次数。
  uint64_t getattr_cnt = 0;
  // 查询对象状态的调用次数。
  uint64_t stats_cnt = 0;
  // 对象数据读取次数，单个对象可有多次读取。
  uint64_t read_cnt = 0;
  // 累计对象数据读取字节数。
  uint64_t read_bytes = 0;

  // Scrub session metrics
  // 进入巡检会话的次数，包含未通过预约的尝试。
  uint64_t started_cnt = 0;
  // 通过或跳过预约并准备调度首块的次数。
  uint64_t active_started_cnt = 0;
  // 末块收尾并提交巡检结果的会话数。
  uint64_t successful_cnt = 0;
  // 完成会话累计耗时，单位为毫秒。
  uint64_t successful_elapsed = 0;
  // 显式调用失败接口的次数，不能由预约拒绝数直接推算。
  uint64_t failed_cnt = 0;
  // 失败接口收到的累计耗时，与预约阶段单独计量。
  uint64_t failed_elapsed = 0;
  // 写准入检查命中尚未放开的巡检区间的次数。
  uint64_t write_intersects = 0;
  // 命中区间且需要等待巡检的次数。
  uint64_t write_blocked = 0;
  // 主端按作废的块尝试计数，多个分片抢占同一尝试只记一次。
  uint64_t preempted_cnt = 0;

  // Reservation process metrics
  // 完成整个预约流程的次数，无副本但要求预约也可成功。
  uint64_t rsv_successful_cnt = 0;
  // 所有成功预约从开始到完成的累计毫秒数。
  uint64_t rsv_successful_elapsed = 0;
  // 析构时仍在等待预约结果的次数。
  uint64_t rsv_aborted_cnt = 0;
  // 拒绝计数按接口调用累加，同一回包可在两层各记一次。
  uint64_t rsv_rejected_cnt = 0;
  // 因紧急程度无需远端预约的会话数。
  uint64_t rsv_skipped_cnt = 0;
  // 被拒绝或提前退出的预约累计毫秒数。
  uint64_t rsv_failed_elapsed = 0;
  // 最近记录的副本数量，不含主端，也不表示已授权数。
  uint64_t rsv_secondaries_num = 0;

  // 初始各项为零，由 PG 构造路径随后注册指标组。
  ScrubMetrics() = default;

  // 使用池类型、巡检级别和 PG 标识注册一次，后续调用不替换标签。
  void register_metrics(
    const std::string& pool_type,
    const std::string& scrub_level,
    const std::string& pg_id);

  // 判断本实例是否已完成指标组注册。
  bool is_registered() const { return metrics_registered; }

  // 进入会话就计入启动，不要求已有副本授权。
  void inc_started() { ++started_cnt; }
  // 准备进入首块等待时计入活动阶段。
  void inc_active_started() { ++active_started_cnt; }
  // 一次完成同时增加会话数和从会话开始算起的整毫秒数。
  void inc_successful(uint64_t elapsed) {
    ++successful_cnt;
    successful_elapsed += elapsed;
  }
  // 由调用者显式报告一次失败及其耗时，状态迁移本身不会自动更新。
  void inc_failed(uint64_t elapsed) {
    ++failed_cnt;
    failed_elapsed += elapsed;
  }
  // 在决定写能否抢占之前计入区间相交。
  void inc_write_intersects() { ++write_intersects; }
  // 只在冲突写需要等待区间释放时递增。
  void inc_write_blocked() { ++write_blocked; }
  // 放弃块时记一次，排空余下结果不重复递增。
  void inc_preempted() { ++preempted_cnt; }

  // 每次上报记录一次对象属性读取。
  void inc_getattr() { ++getattr_cnt; }
  // 每次上报记录一次对象状态查询。
  void inc_stats() { ++stats_cnt; }
  // 读取次数和字节数分别累计，零字节也计一次调用。
  void inc_read(uint64_t bytes) {
    ++read_cnt;
    read_bytes += bytes;
  }
  // 按调用方提供的头长度累计字节和读取次数。
  void inc_omapgetheader(uint64_t bytes) {
    ++omapgetheader_cnt;
    omapgetheader_bytes += bytes;
  }
  // 按本次映射读取量累计字节，每次调用只增加一次计数。
  void inc_omapget(uint64_t bytes) {
    ++omapget_cnt;
    omapget_bytes += bytes;
  }

  // 全部必要授权齐备时累计一次成功及整段毫秒数。
  void inc_rsv_successful(uint64_t elapsed) {
    ++rsv_successful_cnt;
    rsv_successful_elapsed += elapsed;
  }
  // 未结算的预约随会话析构时记录中止。
  void inc_rsv_aborted() { ++rsv_aborted_cnt; }
  // 每次调用递增，不按请求序号去重。
  void inc_rsv_rejected() { ++rsv_rejected_cnt; }
  // 免预约路径只计跳过，不累计成功时长。
  void inc_rsv_skipped() { ++rsv_skipped_cnt; }
  // 仅累加失败预约的毫秒数，原因计数由调用者另记。
  void inc_rsv_failed(uint64_t elapsed) {
    rsv_failed_elapsed += elapsed;
  }
  // 用本次实际副本数覆盖旧值，允许成员减少。
  void set_rsv_secondaries_num(uint64_t num) {
    rsv_secondaries_num = num;
  }

  // Dump metrics for debugging/monitoring
  void dump(ceph::Formatter* f) const;

private:
  // 由此成员持有注册组，使指标绑定与所属实例共同存续。
  seastar::metrics::metric_groups metrics;
  // 注册成功后置位，避免同一实例重复添加指标组。
  bool metrics_registered = false;
};

} // namespace crimson::osd::scrub
