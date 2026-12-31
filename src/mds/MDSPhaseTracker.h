// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Clyso Technologies Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MDS_PHASE_TRACKER_H
#define CEPH_MDS_PHASE_TRACKER_H

#include <atomic>
#include <cstdint>
#include <mutex>

#include "common/ceph_time.h"
#include "common/fair_mutex.h"

#include "include/common_fwd.h"

namespace ceph { class Formatter; }

/*
 * Where does an MDS rank's time go?
 *
 * Nearly everything a rank does is serialized by mds_lock: messages
 * dispatched by the messenger threads, contexts completed by the finisher,
 * the periodic MDSRankDispatcher::tick(), MDCache's cache-trim thread and
 * MDLog's log-trim thread all take it.  The lock, rather than any one
 * thread, is therefore the resource that saturates first, and "where did
 * mds_lock time go?" is the question that has to be answered before
 * deciding whether to scale a rank up (more cache memory) or out (more
 * ranks).
 *
 * MDSPhaseTracker answers it by charging *exclusive* wall time to a phase.
 * Each Timer is an RAII scope; timers nest, and time spent in a nested
 * timer is subtracted from its parent.  So mds_phase.cache_trim is the time
 * actually spent trimming and not the time spent trimming plus everything
 * the trim happened to dispatch into.
 *
 * Divided by wall time, the phase totals give the share of a rank spent on
 * each kind of work; summed and divided by wall time they approximate
 * mds_lock utilization, which is also reported directly (lock_held) from
 * the mutex itself.
 */

// 秩锁自身的累计量排在前面，后面的连续编号用于各执行阶段的独占耗时。
enum {
  l_mdsp_first = 2700,

  /* mds_lock itself; see ceph::fair_mutex::stats */
  l_mdsp_lock_wait,
  l_mdsp_lock_held,
  l_mdsp_lock_acquisitions,

  /* message dispatch, by message class */
  // 阶段编号从客户端请求开始，减去此值即可得到从零开始的下标。
  l_mdsp_phase_first,
  l_mdsp_client_request = l_mdsp_phase_first,
  // 客户端能力更新、释放和租约消息共享一个阶段。
  l_mdsp_client_caps,
  l_mdsp_client_session,
  l_mdsp_peer_request,
  l_mdsp_cache_message,
  l_mdsp_migrator_message,
  // 秩间锁消息单独归类，区别于客户端发来的能力通知。
  l_mdsp_locker_message,
  l_mdsp_heartbeat_message,
  l_mdsp_table_message,
  l_mdsp_quiesce_message,
  l_mdsp_scrub_message,
  l_mdsp_other_message,

  /* completions run under mds_lock outside message dispatch */
  // 外部完成入口取得秩锁后才开始计时。
  l_mdsp_io_completion,
  // 已唤醒的等待者由秩的完成队列另行计时。
  l_mdsp_finished_contexts,

  /* the periodic tick, and the more expensive things it calls */
  // 周期任务只保留扣除嵌套锁维护和均衡工作的用时。
  l_mdsp_tick,
  l_mdsp_locker_tick,
  l_mdsp_balancer_tick,

  /* the cache-trim upkeep thread */
  l_mdsp_cache_memory,
  l_mdsp_cache_trim,
  l_mdsp_client_leases,
  l_mdsp_client_recall,
  // 释放堆内存可在秩锁外执行，因此阶段总和不能精确代替持锁时长。
  l_mdsp_heap_release,

  /* the log-trim upkeep thread */
  l_mdsp_log_trim,

  // 右边界本身不能用作计时阶段。
  l_mdsp_phase_last,
  l_mdsp_last = l_mdsp_phase_last,
};

// 每个秩独立记录分发和后台工作的耗时，并从同一把秩锁读取累计量。
class MDSPhaseTracker {
public:
  // 只计算可用于阶段计时的编号，排除锁统计项。
  static constexpr int num_phases = l_mdsp_phase_last - l_mdsp_phase_first;

  // 绑定已有的公平互斥锁，建立计数器时尚未开启采样。
  MDSPhaseTracker(CephContext *cct, ceph::fair_mutex& mds_lock);
  // 析构时从进程计数器集合撤销登记。
  ~MDSPhaseTracker();

  // 跟踪器持有独立登记的计数器，不能复制其所有权。
  MDSPhaseTracker(const MDSPhaseTracker&) = delete;
  MDSPhaseTracker& operator=(const MDSPhaseTracker&) = delete;

  /**
   * Start or stop accounting.  Enabling resets the counters and the wall
   * clock they are measured against, so that a dump taken afterwards
   * describes only the period since it was enabled.
   */
  // 从关闭切换到开启时清零，重复设置相同状态保留当前周期。
  void set_enabled(bool enable);
  // 热路径只需判断是否创建计时范围，重置同步另由代数完成。
  bool is_enabled() const {
    return enabled.load(std::memory_order_relaxed);
  }

  /// map a message type to the phase its handling should be charged to
  // 仅决定消息耗时的归属，不改变消息的实际分发目标。
  static int phase_for_message(int message_type);

  /// publish mds_lock wait/hold time; called periodically from tick()
  // 周期任务只发布自上次采样以来新增的等待、持锁和取锁次数。
  void update_lock_stats();

  /// human readable breakdown, for the `dump phase times` asok command
  void dump(ceph::Formatter *f) const;

  /*
   * An RAII scope charging exclusive wall time to `phase`.  Nesting is
   * tracked per thread, so a Timer may be used from any thread; every
   * instrumented scope but l_mdsp_heap_release holds mds_lock.
   *
   * A scope may straddle a set_enabled() cycle, which resets the counters
   * from another thread; each Timer therefore remembers the generation it
   * started in and its destructor drops the sample if a reset intervened,
   * rather than charging time from before the reset into counters that are
   * supposed to cover only the period since it.
   */
  // 每个作用域只累计自身耗时，子作用域通过线程局部链条回传总时长。
  class Timer {
  public:
    // 进入阶段时决定是否采样，随后开启跟踪也不会补记本次空计时器。
    Timer(MDSPhaseTracker *tracker, int phase)
      : tracker(tracker && tracker->is_enabled() ? tracker : nullptr),
        phase(phase)
    {
      // 空指针和未启用两种情形都不改变当前线程的嵌套关系。
      if (!this->tracker) {
        return;
      }
      /* Read the generation before the clock, so that a reset() racing with
       * this constructor either has already published the generation we
       * observe -- and therefore zeroed the counters before we started
       * timing -- or publishes a newer one, and the destructor drops us. */
      // 在取起始时间之前读取已发布的代数，与重置末尾的发布操作配对。
      generation = this->tracker->generation.load(std::memory_order_acquire);
      // 保存外层计时器并把本层设为后续嵌套阶段的父节点。
      parent = tl_current;
      tl_current = this;
      start = ceph::mono_clock::now();
    }

    // 离开作用域时先恢复嵌套关系，再判断样本是否仍属于当前周期。
    ~Timer() {
      // 未入栈的计时器无需恢复父节点。
      if (!tracker) {
        return;
      }
      // 先计算包含所有后代的总耗时，只向直接父节点传一次。
      const auto total = ceph::mono_clock::now() - start;
      /* Unconditionally, and before the generation check: a parent that does
       * survive must not be charged for a child that was dropped. */
      // 即使本层随后因跨代丢弃，外层也应扣除这段时间。
      if (parent) {
        parent->children += total;
      }
      // 退栈必须早于跨代早退，否则线程会留下指向已销毁对象的指针。
      tl_current = parent;
      // 检测到重置就丢弃整个样本，避免把上一周期的工作计入新周期。
      if (generation != tracker->generation.load(std::memory_order_acquire)) {
        return;
      }
      // 只上报扣除子阶段后的时间，差值非正时按零计。
      tracker->account(phase, total > children ? total - children
                                               : ceph::timespan::zero());
    }

    // 复制会破坏线程内入栈和退栈的一一对应关系。
    Timer(const Timer&) = delete;
    Timer& operator=(const Timer&) = delete;

  private:
    // 每个线程只维护自己的栈顶，其他线程的工作不会被当作子阶段。
    static thread_local Timer *tl_current;

    // 为空表示本作用域没有开始计时。
    MDSPhaseTracker *tracker;
    // 保存计数器编号，退出时据此归入相应阶段。
    int phase;
    // 记录进入时的重置代数，供退出时判定样本是否过期。
    uint64_t generation = 0;
    // 指向同线程尚未退出的直接外层，最外层没有父节点。
    Timer *parent = nullptr;
    // 单调时钟给出本层的起点。
    ceph::mono_time start;
    // 累计直接子阶段的完整时长，已包含更深层嵌套。
    ceph::timespan children = ceph::timespan::zero();
  };

private:
  // 每次提交一个阶段的独占时长，同时计入一次执行。
  void account(int phase, ceph::timespan exclusive);
  // 同步重设锁统计基线与计时周期。
  void reset();

  // 借用进程上下文注册和移除计数器。
  CephContext *cct;
  // 引用实际参与消息分发的秩锁，读取其内部累计统计。
  ceph::fair_mutex& mds_lock;
  // 跟踪器持有注册后的计数器对象。
  PerfCounters *logger = nullptr;

  // 控制新进入的计时范围，关闭时不会主动拆除已有的计时栈。
  std::atomic<bool> enabled = false;

  /* Bumped by every reset(); see MDSPhaseTracker::Timer. */
  // 每轮重置后递增，供其他线程识别跨周期样本。
  std::atomic<uint64_t> generation = 0;

  /* Everything below is written by reset(), which runs from
   * handle_conf_change() without mds_lock, and read by update_lock_stats()
   * on the tick thread and by dump() on an asok thread.  Both readers
   * subtract one of these from a fresh mds_lock snapshot, so the snapshot
   * has to be taken under the same mutex: taken outside it, a reset()
   * landing in between would leave a newer baseline being subtracted from
   * an older total and the wrapped difference being reported. */
  // 将基线和新快照的读取放在同一临界区，防止用旧总量减去新基线。
  mutable std::mutex stats_mutex;

  /// when tracking started; dump() reports everything relative to it
  // 保存本周期的单调时钟起点，单位为纳秒。
  uint64_t since_ns = 0;
  /// mds_lock totals as of the last reset(), subtracted by dump()
  // 保留周期开始时的锁累计值，不随每次采样移动。
  ceph::fair_mutex::stats baseline_lock_stats;
  /// the last mds_lock totals published, so that deltas can be tinc()'d
  // 最近一次已发布的快照，用于避免重复累计同一段时间。
  ceph::fair_mutex::stats last_lock_stats;
};

#endif // CEPH_MDS_PHASE_TRACKER_H
