// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"

#include "osd/scrubber/scrub_resources.h"
#include "scrub_queue.h"

namespace crimson::osd {
class ShardServices;

// 分片服务按秒重新设置巡检定时器，区别于会话内部的块间休眠。
static constexpr int SCRUB_TICK_INTERVAL = 1; // seconds between scrub scheduler ticks

// 每个执行分片独立筛选所属 PG，跨分片汇总本地巡检资源用量。
class ScrubScheduler {
  // 借用所属服务查找 PG 并取得全 OSD 的统计。
  ShardServices &shard_services;
  /// resource reservation management
  // 只维护本分片的本地巡检占用，副本预约由单例管理。
  scrub::ScrubResources m_resource_bookkeeper;
  /// the queue of PGs waiting to be scrubbed
  // 保存本执行分片尚未启动的深浅巡检候选。
  scrub::ScrubQueue m_queue;

  // 结合恢复状态和本次采样时间异步取得环境限制。
  seastar::future<scrub::OSDRestrictions> restrictions_on_scrubbing(
    bool is_recovery_active,
    utime_t scrub_clock_now) const;
  // 将已出队的候选交回本分片 PG 复核启动条件。
  seastar::future<scrub::schedule_result_t> initiate_a_scrub(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions restrictions);
  // 返回真表示本轮命中随机退避。
  bool scrub_random_backoff() const;
  // 根据本地星期和小时判断是否在允许窗口。
  bool scrub_time_permit(utime_t now) const;
  // 当前实现始终放行负载检查。
  bool scrub_load_below_threshold() const;

public:
  // 跟随分片服务创建本地资源记录与候选队列。
  ScrubScheduler(ShardServices &shard_services)
    : shard_services(shard_services),
      m_resource_bookkeeper() {}
  // 默认释放成员，定时器与在途调度由分片服务管理。
  ~ScrubScheduler() = default;

  // 每次触发最多取出一个目标并等待启动判定。
  seastar::future<> initiate_scrub(bool is_recovery_active);
  // 同时登记任务的两个巡检层级。
  void enqueue_scrub_job(const scrub::ScrubJob& sjob);
  // 仅登记一个指定层级的调度记录。
  void enqueue_target(const scrub::SchedTarget& trgt);
  // 按分片 PG 和深浅层级撤销单项。
  void dequeue_target(spg_t pgid, scrub_level_t s_or_d);
  // 移除该 PG 所有待调度目标。
  void remove_from_osd_queue(spg_t pgid);

  // 用最早时间和紧急程度对应的限制筛选候选。
  static bool is_sched_target_eligible(
    const scrub::SchedEntry& e,
    const scrub::OSDRestrictions& r,
    utime_t time_now);
    // updating the resource counters
  // 按优先级与跨分片用量申请本地资源，失败返回空指针。
  std::unique_ptr<scrub::LocalResourceWrapper> inc_scrubs_local(
      bool is_high_priority, int scrubs_total);
  // 归还一次本分片的本地巡检占用。
  void dec_scrubs_local();
  // 返回供全 OSD 汇总的本分片计数。
  int get_scrubs_local() const;

  // 返回调度器持有的队列引用，调用方不取得所有权。
  scrub::ScrubQueue& get_queue() {
    return m_queue;
  }

  /// Dump scrub reservations for debugging
  void dump_scrub_reservations(ceph::Formatter* f) const;
  /// Handle configuration changes that affect scrub scheduling
  // 通知当前队列涉及的 PG 重新评估排期。
  void on_config_change();
};
} // namespace crimson::osd
