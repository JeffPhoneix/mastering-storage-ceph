// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
// clang-format off
/*
  ┌───────────────────────┐
  │ OSD                   │
  │ OSDService            │
  │                       │
  │ ┌─────────────────────┤
  │ │                     │
  │ │   OsdScrub          │
  │ │                    ─┼───┐
  │ │                     │   │
  └─┴─────────────────────┘   │   Owns & uses the following
                              │   ScrubQueue interfaces:
                              │
                              │
                              │   - resource management (*1)
                              │
                              │   - environment conditions (*2)
                              │
                              │   - scrub scheduling (*3)
                              │
                              │
                              │
   ScrubQueue                 │
  ┌───────────────────────────▼────────────┐
  │                                        │
  │                                        │
  │  not_before_queue_t to_scrub <>────────┼────────┐
  │                                        │        │
  │                                        │        │
  │  OSD_wide resource counters            │        │
  │                                        │        │
  │                                        │        │
  │  "env scrub conditions" monitoring     │        │
  │                                        │        │
  │                                        │        │
  │                                        │        │
  │                                        │        │
  └─▲──────────────────────────────────────┘        │
    │                                               │
    │                                               │
    │uses interface <4>                             │
    │                                               │
    │                                               │
    │            ┌──────────────────────────────────┘
    │            │
    │            │
    │      ┌─────▼──────┐
    │      │Copy of     │
    │      │job's       ├┐
    │      │sched targts││
    │      │            │┼┐
    │      │            │┼┘◄────────────────────────┐
    └──────┤            ││                          │
           │            ││                          │
           │            ││                          │
           │            ││                          │
           └┬───────────┼│                          │
            └─┼┼┼┼┼┼┼┼┼┼┼│                          │
              └──────────┘                          │
                                                    │
                                                    │                                                    │
                                                    │
  ┌─────────────────────────────────┐               │
  │                               <>│               │
  │PgScrubber                       │               │
  │               ┌─────────────────┴───┐           │
  │               │ScrubJob             │           │
  │               │                     │           │
  │               │     ┌───────────────┤           │
  │               │     │Sched target   ├───────────┘
  └───────────────┤     └───────────────┤
                  │                     │           ^
                  │     ┌───────────────┤           |
                  │     │Sched target   ├───────────┘
                  │     └───────────────┤
                  └─────────────────────┘


ScrubQueue interfaces (main functions):

<1> - OSD/PG resources management:

  - can_inc_scrubs()
  - {inc/dec}_scrubs_{local/remote}()
  - dump_scrub_reservations()

<2> - environment conditions:

  - update_loadavg()

  - scrub_load_below_threshold()
  - scrub_time_permit()

<3> - scheduling scrubs:

  - select_pg_and_scrub()
  - dump_scrubs()

<4> - manipulating a job's state:

  - remove_from_osd_queue()
  - update_job()

 */
// clang-format on

#include <algorithm>
#include <optional>

#include "common/not_before_queue.h"

#include "utime.h"
#include "osd/scrubber/scrub_job.h"
#include "osd/scrubber/scrub_queue_entry.h"
#include "osd/scrubber/scrub_resources.h"

#include "osd/osd_types.h"
#include "crimson/common/config_proxy.h"

namespace crimson::osd::scrub {

/**
 * the queue of PGs waiting to be scrubbed.
 * Main operations are scheduling/unscheduling a PG to be scrubbed at a certain
 * time.
 */
// 每个执行分片的调度器持有一份队列，队列保存调度条目副本。
class ScrubQueue {
 public:
  // 初始无待调度目标，阻塞计数为零。
  ScrubQueue() = default;
  // 默认销毁队列成员，PG 自身的登记状态由控制器管理。
  virtual ~ScrubQueue() = default;

   /**
   * remove the pg from set of PGs to be scanned for scrubbing.
   * To be used if we are no longer the PG's primary, or if the PG is removed.
   */
  // 按完整分片 PG 标识移除所有层级的待调度项。
  void remove_from_osd_queue(spg_t pgid);

  /**
   * Clear all entries from the scrub queue.
   * Used during shutdown to prevent memory leaks.
   */
  // 清空待调度条目，不负责终止已启动的会话。
  void clear_queue();

  /// A predicate over the entries in the queue
  // 第二个参数表示当前条目是否位于已到期队列。
  using EntryPred =
      std::function<bool(const SchedEntry&, bool only_eligibles)>;

  /// a predicate to check entries against some common temporary restrictions
  // 结合本轮环境限制和统一采样时间判定条目能否启动。
  using EligibilityPred = std::function<
      bool(const SchedEntry&, const OSDRestrictions&, utime_t)>;

  /**
   * the set of all PGs named by the entries in the queue (but only those
   * entries that satisfy the predicate)
   */
  // 从已到期和未到期条目中收集去重的分片 PG 标识。
  std::set<spg_t> get_pgs(const EntryPred&) const;

  /**
   * Add the scrub job (both SchedTargets) to the list of jobs (i.e. list of
   * PGs) to be periodically scrubbed by the OSD.
   */
  // 一次复制同一 PG 的浅扫和深扫目标。
  void enqueue_scrub_job(const ScrubJob& sjob);

  /**
   * copy the scheduling element (the SchedEntry sub-object) part of
   * the SchedTarget to the queue.
   */
  // 只加入指定层级当前的排期副本。
  void enqueue_target(const SchedTarget& trgt);

  // 在指定 PG 中至多移除一条匹配层级的记录。
  void dequeue_target(spg_t pgid, scrub_level_t s_or_d);

 public:
  void dump_scrubs(ceph::Formatter* f) const;

  void for_each_job(
      std::function<void(const SchedEntry&)> fn,
      int max_jobs) const;

  /// counting the number of PGs stuck while scrubbing, waiting for objects
  // 计入一次巡检等待对象的阻塞，调用方负责避免重复登记。
  void mark_pg_scrub_blocked(spg_t blocked_pg);
  // 解除一次阻塞须与先前的计入配对。
  void clear_pg_scrub_blocked(spg_t blocked_pg);
  // 返回队列维护的阻塞计数，不能据此定位具体对象。
  int get_blocked_pgs_count() const;

  /**
   * find the nearest scheduling entry that is ready to
   * to be scrubbed (taking 'restrictions' into account).
   * The selected entry in the queue is dequeued and returned.
   * nullopt is returned if no such entry exists.
   */
  // 推进时间后取走首个通过筛选的候选，无匹配项则返回空。
  std::optional<SchedEntry> pop_ready_entry(
    EligibilityPred eligibility_pred,
    OSDRestrictions restrictions,
    utime_t time_now);

  // 使用调用所在执行分片的配置视图。
  auto& conf() const { return crimson::common::local_conf(); }


  /**
   *  jobs_lock protects the job container.
   *
   *  Note that PG locks should not be acquired while holding jobs_lock.
   */

  // 此实现由所属执行分片同步操作队列，类中没有单独的任务互斥锁。
  not_before_queue_t<SchedEntry> to_scrub;

  /**
   * The scrubbing of PGs might be delayed if the scrubbed chunk of objects is
   * locked by some other operation. A bug might cause this to be an infinite
   * delay. If that happens, the OSDs "scrub resources" (i.e. the
   * counters that limit the number of concurrent scrub operations) might
   * be exhausted.
   * We do issue a cluster-log warning in such occasions, but that message is
   * easy to miss. The 'some pg is blocked' global flag is used to note the
   * existence of such a situation in the scrub-queue log messages.
   */
  // 原子量仅统计阻塞次数，不保护候选容器或维护 PG 明细。
  std::atomic_int_fast16_t blocked_scrubs_cnt{0};

protected: // used by the unit-tests
  /**
   * unit-tests will override this function to return a mock time
   */
  virtual utime_t time_now() const { return ceph_clock_now(); }
};
}
