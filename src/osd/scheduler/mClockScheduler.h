// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#pragma once

#include <functional>
#include <ostream>
#include <map>
#include <vector>

#include "boost/variant.hpp"

#include "dmclock/src/dmclock_server.h"

#include "osd/scheduler/OpScheduler.h"
#include "common/config.h"
#include "common/mclock_common.h"
#include "common/ceph_context.h"
#include "osd/scheduler/OpSchedulerItem.h"


namespace ceph::osd::scheduler {

/**
 * Scheduler implementation based on mclock.
 *
 * TODO: explain configs
 */
// 每个 OSD 分片维护一套 mClock 受控队列和一组可抢先服务的优先级桶。
class mClockScheduler : public OpScheduler {

  // 借用 OSD 上下文以读取配置，生命周期覆盖分片调度器。
  CephContext *cct;
  // 非即时任务的数值优先级达到此值也能绕过配额调度。
  const unsigned cutoff_priority;

  // 按服务类别提供预留、权重和上限参数，供下方队列回调查询。
  ClientRegistry client_registry;
  // 根据介质容量和分片数配置各类别，同时提供成本换算和最长等待阈值。
  MclockConfig mclock_conf;
  // 工作线程主动拉取任务，队列以调度标识区分服务对象。
  using mclock_queue_t = crimson::dmclock::PullPriorityQueue<
    scheduler_id_t,
    OpSchedulerItem,
    true,
    true,
    2>;
  // 与外层任务的无符号优先级保持一致。
  using priority_t = unsigned;
  // 按键降序排列各桶，同一桶从链表尾部取项。
  using SubQueue = std::map<priority_t,
	std::list<OpSchedulerItem>,
	std::greater<priority_t>>;
  // 只有未被分流到优先级桶的工作才在这里按配额竞争。
  mclock_queue_t scheduler;
  /**
   * high_priority
   *
   * Holds entries to be dequeued in strict order ahead of mClock
   * Invariant: entries are never empty
   */
  // 分片锁保护桶的创建和移除，存在某个键就表示该级仍有等待项。
  SubQueue high_priority;
  // 即时类别使用无符号最大值，优先于普通数值优先级桶。
  priority_t immediate_class_priority = std::numeric_limits<priority_t>::max();

  /**
   * requeued_class_priority
   *
   * Reserved high_priority bucket for SchedulerClass::client items
   * pulled out of their normal queue position via enqueue_front() (e.g.
   * PG::requeue_map_waiters()/requeue_op(), OSDShard::_wake_pg_slot()).
   * mClock does not support inserting at the front of its own
   * reservation/weight/limit-managed queue, so a redirected item cannot
   * keep its position relative to other same-client items still sitting
   * in that queue.
   *
   * Kept well below every real high_priority value (cutoff_priority >= 64).
   * The starvation-bound forced yield must never pull from the mclock-managed
   * queue while this bucket is non-empty.Set to SchedulerClass::client's own
   * integer value purely so it self-documents in dumps/logs.
   */
  // 低于分界的客户端前插项独占此桶，其存在会禁止受控队列抢先出队。
  priority_t requeued_class_priority =
    static_cast<priority_t>(SchedulerClass::client);

  /**
   * last_mclock_service_time
   *
   * Time (per crimson::dmclock::get_time()) at which an item was last
   * successfully pulled from the mclock-managed queue (scheduler).
   * TimeZero means "never" and is treated as already-expired.
   */
  // 只在成功取出受控任务时更新，初始零值使首次有积压时即可尝试让行。
  crimson::dmclock::Time last_mclock_service_time = crimson::dmclock::TimeZero;

  /// True if the mclock-managed queue has pending work that has gone
  /// unserviced for at least high_priority_max_starve_time.
  // 以秒比较距上次受控出队的时间，队列空闲期间也计入这段间隔。
  bool mclock_queue_is_starved() const {
    // 先确认确有积压，避免仅因时间已过就向空队列拉取。
    return !scheduler.empty() &&
      (crimson::dmclock::get_time() - last_mclock_service_time) >=
        mclock_conf.get_scheduler_max_starve_time();
  }

  // 当前按任务类别和默认配置标识分组，不把 WPQ 使用的来源编号带进来。
  static scheduler_id_t get_scheduler_id(const OpSchedulerItem &item) {
    return scheduler_id_t{
      item.get_scheduler_class(),
      client_profile_id_t()
    };
  }

public: 
  // 允许指定客户空闲、清除和检查周期，分片通常使用下方的标准周期。
  template<typename Rep, typename Per>
  mClockScheduler(
    CephContext *cct, int whoami, uint32_t num_shards,
    int shard_id, bool is_rotational, unsigned cutoff_priority,
    std::chrono::duration<Rep,Per> idle_age,
    std::chrono::duration<Rep,Per> erase_age,
    std::chrono::duration<Rep,Per> check_time,
    bool init_perfcounter=true)
    : cct(cct),
      cutoff_priority(cutoff_priority),
      // 用设备类型选择容量参数，用分片总数分摊带宽，并关联 OSD 和分片编号。
      mclock_conf(cct, client_registry, num_shards,
	          is_rotational, shard_id, whoami),
      // 构造拉取队列时绑定长寿命的注册表，按入队标识查询服务参数。
      scheduler(
	std::bind(&ClientRegistry::get_info,
		  &client_registry,
		  std::placeholders::_1),
	// 依次指定转为空闲、移除记录的时限及后台检查间隔。
	idle_age, erase_age, check_time,
	// 达到上限时保留请求等待，拉取方可能只得到未来时刻。
	crimson::dmclock::AtLimit::Wait,
	// 从配置读取预期后续请求到达的等待窗口。
	cct->_conf.get_val<double>("osd_mclock_scheduler_anticipation_timeout"))
  {
    // 分摊设备带宽要求分片数为正。
    ceph_assert(num_shards > 0);
    if (init_perfcounter) {
      mclock_conf.init_logger();
    }
  }
  // OSD 分片的常规构造入口沿用 dmClock 的客户记录维护周期。
  mClockScheduler(
    CephContext *cct, int whoami, uint32_t num_shards,
    int shard_id, bool is_rotational, unsigned cutoff_priority,
    bool init_perfcounter=true) :
    mClockScheduler(
      cct, whoami, num_shards, shard_id, is_rotational, cutoff_priority,
      crimson::dmclock::standard_idle_age,
      crimson::dmclock::standard_erase_age,
      crimson::dmclock::standard_check_time,
      init_perfcounter) {}

  /// Calculate scaled cost per item
  // 返回至少为一的调度成本，小请求也按一次 I/O 的折算开销计费。
  uint32_t calc_scaled_cost(int cost);

  // Helper method to display mclock queues
  std::string display_queues() const;

  // Enqueue op in the back of the regular queue
  // 首次提交先看服务类别，再看优先级，余下任务进入受控队列。
  void enqueue(OpSchedulerItem &&item) final;

  // Enqueue the op in the front of the high priority queue
  // 前插统一走优先级桶，具体桶位决定是否受防饥饿让行影响。
  void enqueue_front(OpSchedulerItem &&item) final;

  // Return an op to be dispatch
  // 调用前需确认非空，返回任务或下次可尝试调度的绝对时刻。
  WorkItem dequeue() final;

  // Returns if the queue is empty
  // 两部分都没有任务才算空，尚未到可运行时刻的请求也算积压。
  bool empty() const final {
    return scheduler.empty() && high_priority.empty();
  }

  // Formatted output of the queue
  void dump(ceph::Formatter &f) const final;

  void print(std::ostream &ostream) const final {
    ostream << get_op_queue_type_name(get_type());
    ostream << ", cutoff=" << cutoff_priority;
  }

  // Return the scheduler type
  // 让 OSD 能识别当前使用的调度策略。
  op_queue_type_t get_type() const final {
    return op_queue_type_t::mClockScheduler;
  }

  // 返回设备带宽除以 IOPS 得到的每次 I/O 等效字节数。
  double get_cost_per_io() const {
    return mclock_conf.get_cost_per_io();
  }
private:
  // Enqueue the op to the high priority queue
  // 默认按到达顺序插入，前插时改放到同一桶的下一出队位置。
  void enqueue_high(unsigned prio, OpSchedulerItem &&item, bool front = false);
  // Return the scheduler op type - used to update perf counters
  scheduler_op_type_t get_scheduler_op_type(const OpSchedulerItem &item);
};

}
