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
  - dump_queued_scrub_targets()

<4> - manipulating a job's state:

  - remove_from_osd_queue()
  - update_job()

 */
// clang-format on

#include <algorithm>
#include <optional>

#include "common/AsyncReserver.h"
#include "common/not_before_queue.h"
#include "utime.h"
#include "osd/scrubber/scrub_job.h"
#include "osd/PG.h"

namespace Scrub {

using namespace ::std::literals;

// the OSD services provided to the scrub scheduler
// 调度器通过此接口向 OSD 取得带锁的 PG 和本机的资源信息。
class ScrubSchedListener {
 public:
  // 提供服务所属的 OSD 编号，区分不同节点的调度记录。
  virtual int get_nodeid() const = 0;  // returns the OSD number ('whoami')

  /**
   * locks the named PG, returning an RAII wrapper that unlocks upon
   * destruction.
   * returns nullopt if failing to lock.
   */
  // 释放队列锁后再查找 PG，成功时由返回的包装对象在析构时解锁。
  virtual std::optional<PGLockWrapper> get_locked_pg(spg_t pgid) = 0;

  /**
   * allow access to the scrub_reserver, the AsyncReserver that keeps track
   * of 'remote replica reservations'.
   */
  // 返回本机管理副本巡检预约的共享服务，所有权仍归 OSD。
  virtual AsyncReserver<spg_t, Finisher>& get_scrub_reserver() = 0;

  // 读取本机各主 PG 快照清理队列长度的缓存总和。
  virtual uint64_t get_snap_trim_queue_total() const = 0;

  // 允许通过监听接口析构具体服务实现。
  virtual ~ScrubSchedListener() {}
};

}  // namespace Scrub


/**
 * the queue of PGs waiting to be scrubbed.
 * Main operations are scheduling/unscheduling a PG to be scrubbed at a certain
 * time.
 */
// 按最早可执行时间维护调度项副本，原始深浅目标仍归 PG 管理。
class ScrubQueue {
 public:
  // 借用 OSD 上下文和服务接口，队列不长期持有 PG 锁。
  ScrubQueue(CephContext* cct, Scrub::ScrubSchedListener& osds);
  // 队列销毁时释放调度项副本，原作业由所属 PG 管理。
  virtual ~ScrubQueue() = default;

  friend class TestOSDScrub;
  friend class ScrubSchedTestWrapper; ///< unit-tests structure
  // 与 PG 作业共用描述调度参数的类型。
  using sched_params_t = Scrub::sched_params_t;


  /**
   * remove the pg from set of PGs to be scanned for scrubbing.
   * To be used if we are no longer the PG's primary, or if the PG is removed.
   */
  // 按分片 PG 标识撤下两个级别的候选，不修改原作业的登记标记。
  void remove_from_osd_queue(spg_t pgid);

  /// A predicate over the entries in the queue
  // 遍历谓词的布尔入参表示该项是否已进入到期队列。
  using EntryPred =
      std::function<bool(const ::Scrub::SchedEntry&, bool only_eligibles)>;

  /// a predicate to check entries against some common temporary restrictions
  // 将调度项与本轮 OSD 限制和采样时刻一起交给准入判断。
  using EligibilityPred = std::function<
      bool(const Scrub::SchedEntry&, const Scrub::OSDRestrictions&, utime_t)>;

  /**
   * the set of all PGs named by the entries in the queue (but only those
   * entries that satisfy the predicate)
   */
  // 返回符合谓词的 PG 去重集合，调用方可在解锁后逐个查找。
  std::set<spg_t> get_pgs(const EntryPred&) const;

  /**
   * Add the scrub job (both SchedTargets) to the list of jobs (i.e. list of
   * PGs) to be periodically scrubbed by the OSD.
   */
  // 同一次持锁期间登记一个作业的深浅两个候选。
  void enqueue_scrub_job(const Scrub::ScrubJob& sjob);

  /**
   * copy the scheduling element (the SchedEntry sub-object) part of
   * the SchedTarget to the queue.
   */
  // 单独加入重排或延期后的目标，队列只复制其调度字段。
  void enqueue_target(const Scrub::SchedTarget& trgt);

  // 按 PG 和级别撤下单个候选，保留另一种巡检计划。
  void dequeue_target(spg_t pgid, scrub_level_t s_or_d);

  std::ostream& gen_prefix(std::ostream& out, std::string_view fn) const;

 public:
  /**
   * dump the queued scrub targets (one object per target).
   * The enclosing array section is the caller's responsibility, as
   * the caller appends the targets that are being scrubbed (which are
   * not in the queue).
   */
  void dump_queued_scrub_targets(ceph::Formatter& f) const;

  void for_each_job(
      std::function<void(const Scrub::SchedEntry&)> fn,
      int max_jobs) const;

  /// counting the number of PGs stuck while scrubbing, waiting for objects
  // 等待对象锁达到阻塞标记条件时，由 PG 端配对登记一次。
  void mark_pg_scrub_blocked(spg_t blocked_pg);
  // 离开阻塞状态时抵消先前登记，不负责释放本地巡检名额。
  void clear_pg_scrub_blocked(spg_t blocked_pg);
  // 获取本机已标记阻塞的 PG 数量，读数不代表可用配额。
  int get_blocked_pgs_count() const;

  /**
   * find the nearest scheduling entry that is ready to
   * to be scrubbed (taking 'restrictions' into account).
   * The selected entry in the queue is dequeued and returned.
   * nullopt is returned if no such entry exists.
   */
  // 取走首个到期且符合限制的项，未命中时保留候选供后续调度。
  std::optional<Scrub::SchedEntry> pop_ready_entry(
    EligibilityPred eligibility_pred,
    Scrub::OSDRestrictions restrictions,
    utime_t time_now);

 private:
  // 借用本机 Ceph 上下文，供访问配置及日志设施。
  CephContext* cct;
  // 由 OSD 提供的服务引用，队列无需拥有服务实例。
  Scrub::ScrubSchedListener& osd_service;

#ifdef WITH_CRIMSON
  auto& conf() const { return local_conf(); }
#else
  auto& conf() const { return cct->_conf; }
#endif

  /**
   *  jobs_lock protects the job container.
   *
   *  Note that PG locks should not be acquired while holding jobs_lock.
   */
  // PG 持锁时可能反向更新队列，故持此锁期间不得再取 PG 锁。
  mutable ceph::mutex jobs_lock = ceph::make_mutex("ScrubQueue::jobs_lock");

  // 尚未到期和已到期的调度副本均由此容器管理。
  not_before_queue_t<Scrub::SchedEntry> to_scrub;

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
  // 初始无阻塞，多个 PG 可独立增减总数，具体阻塞标记保存在各自作业中。
  std::atomic_int_fast16_t blocked_scrubs_cnt{0};

  /**
   * remove the entry from the queue.
   * returns: true if it was there, false otherwise.
   */
  // 调用者须持有队列锁，返回值仅表示是否移除了一个匹配项。
  bool remove_entry_unlocked(spg_t pgid, scrub_level_t s_or_d);

protected: // used by the unit-tests
  /**
   * unit-tests will override this function to return a mock time
   */
  virtual utime_t time_now() const { return ceph_clock_now(); }
};
