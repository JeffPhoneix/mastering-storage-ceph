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

#include <chrono>
#include <functional>
#include <ostream>
#include <map>
#include <vector>

#include "boost/variant.hpp"

#include "dmclock/src/dmclock_server.h"
#include "crimson/osd/scheduler/scheduler.h"
#include "crimson/osd/scheduler/level_queue.h"
#include "crimson/mon/MonClient.h"

#include "common/config.h"
#include "common/ceph_context.h"
#include "common/mclock_common.h"

namespace dmc = crimson::dmclock;
using namespace std::placeholders;
using namespace std::literals;

namespace crimson::osd::scheduler {

/**
 * Scheduler implementation based on mclock.
 *
 * TODO: explain configs
 */
// 本分片先检查严格优先队列，再让各普通组的可准入队头参与 mClock 调度。
class mClockScheduler : public Scheduler, md_config_obs_t {

  // 借用 OSD 上下文，构造和析构时通过它登记及移除配置观察者。
  crimson::common::CephContext *cct;
  // 消息优先级达到此值即绕过普通标签竞争，构造后固定。
  unsigned cutoff_priority;
  PerfCounters *logger;

  // 按调度组提供保留量、权重和上限，当前复制类沿用后台恢复的配置。
  ClientRegistry client_registry;
  // 按介质能力和分片数配置服务预算，并维护单次 I/O 的折算成本。
  MclockConfig mclock_conf;

  // Crimson 的 dmClock 数据锁为空操作，清理和调度在同一分片同步访问客户记录。
  class crimson_mclock_cleaning_job_t {
    // 任务对象和挂起的协程共享控制状态，析构唤醒后协程仍可检查退出标记。
    struct job_control_t {
      // 记录下一次检查前的等待毫秒数。
      std::chrono::milliseconds period;
      // 保存底层队列绑定的清理函数，用于标记空闲客户和淘汰过期记录。
      std::function<void()> body;

      // 析构时置位，阻止协程再次访问正在销毁的队列。
      bool stopping = false;
      // 既用于周期等待，也允许析构提前唤醒清理协程。
      seastar::condition_variable cv;


      // 把调用方的时长统一换算为毫秒，并接管清理动作。
      template <typename D, typename F>
      job_control_t(D _period, F &&_body) :
	period(std::chrono::duration_cast<decltype(period)>(_period)),
	body(std::forward<F>(_body)) {
      }
    };
    // 本分片的轻量共享指针让控制状态存活到最后一次等待结束。
    seastar::lw_shared_ptr<job_control_t> control;

    // 立即执行首轮清理，此后每次醒来先检查是否已要求退出。
    static seastar::future<> run(
      seastar::lw_shared_ptr<job_control_t> control) {
      // 停止后不再调用捕获底层队列地址的清理函数。
      while (!control->stopping) {
	// 本轮清理可根据积压情况调整下一轮的等待周期。
	std::invoke(control->body);
	try {
	  // 在清理完成后才开始计时，等待期间让出本分片执行权。
	  co_await control->cv.wait(control->period);
	// 仅把条件变量超时视为正常到期，下一轮重新检查停止标记。
	} catch (const seastar::condition_variable_timed_out&) {
	  // The period elapsed; run the next cleaning pass.
	}
      }
    }
  public:
    // 创建共享控制状态后启动周期协程。
    template<typename... Args>
      crimson_mclock_cleaning_job_t(Args&&... args) :
      control(seastar::make_lw_shared<job_control_t>(
		std::forward<Args>(args)...))
    {
      // 构造方不等待协程结束，协程自行持有控制状态。
      std::ignore = run(control);
    }

    // 清理函数在挂起前更新周期，无需打断已经开始的等待。
    void try_update(milliseconds _period) {
      // Called by the cleaning body, before the next wait begins.
      control->period = _period;
    }

    // 析构只发出停止通知，协程醒来后自行退出。
    ~crimson_mclock_cleaning_job_t() {
      // 先禁止再次进入清理函数，再唤醒可能仍在计时的协程。
      control->stopping = true;
      control->cv.signal();
    }
  };
  // 拉取队列按组维护标签，只借用分层链表中的候选节点。
  using mclock_queue_base_t = crimson::dmclock::PullPriorityQueue<
    scheduler_id_t,
    LevelQueue::Entry*,
    // 延迟到队首才计算标签，每组仅有的候选入队时就已是队首。
    true,
    // 计算标签时动态查询调度组配置。
    true,
    // 底层排序堆采用二叉结构。
    2,
    // 用分片内的周期协程驱动客户记录清理。
    crimson_mclock_cleaning_job_t>;
  // dmClock calculates a tag when a head is enqueued. Keep its predecessor
  // so replacing an unserved head does not charge the class for that head.
  // Only one candidate per class/profile is ever in this queue.
  // 封装候选替换和实际选中两条路径，区分撤回标签与保留服务记录。
  class mclock_queue_t : public mclock_queue_base_t {
    // 按组保存未服务候选入队前的标签，候选失效时据此回退。
    std::map<scheduler_id_t, dmc::RequestTag> unserved;
  public:
    // 沿用底层构造参数，包括客户查询函数和清理周期。
    using mclock_queue_base_t::mclock_queue_base_t;

    // 传入节点时替换该组候选，空指针只撤回旧候选，成本已折算。
    void set_candidate(const scheduler_id_t &id, LevelQueue::Entry *entry,
                       uint32_t cost);
    // 按绝对秒数尝试拉取，只有选出请求才丢弃该组的回退记录。
    PullReq pull_candidate(double now);
  };
  // 严格优先队列使用消息优先级的无符号取值。
  using priority_t = unsigned;
  // 按优先级降序遍历，每个优先级内部仍须筛选依赖层。
  using SubQueue = std::map<priority_t, LevelQueue, std::greater<priority_t>>;
  // 只保存普通组暴露给 dmClock 的候选，不能据此判断总积压。
  mclock_queue_t scheduler;
  // 把普通组的全部等待项和底层当前引用的节点并列保存。
  struct PendingQueue {
    // 实际拥有该组所有依赖层的节点，包括暂不可选的请求。
    LevelQueue items;
    // 空指针表示尚未向底层登记候选，组内仍可能有等待者。
    LevelQueue::Entry *candidate = nullptr;
  };
  // 同一类别和配置标识共用一组标签，不按依赖层拆分预算。
  std::map<scheduler_id_t, PendingQueue> waiting;
  /**
   * high_priority
   *
   * Holds entries to be dequeued in strict order ahead of mClock
   * Invariant: entries are never empty
   */
  // 仅保留非空的严格优先级桶，桶内请求不参与标签计算。
  SubQueue high_priority;
  // 立即执行类使用可表示的最高优先级，仍须通过层级检查。
  priority_t immediate_class_priority = std::numeric_limits<priority_t>::max();

  // 由业务类别和默认配置标识确定分组，消息归属方不参与此键。
  static scheduler_id_t get_scheduler_id(const item_t &item) {
    return scheduler_id_t{
      item.params.klass,
      client_profile_id_t()
    };
  }

public:
  // 用指定的空闲、淘汰和检查时长初始化本分片调度器。
  template<typename Rep, typename Per>
  mClockScheduler(CephContext *cct, int whoami, uint32_t num_shards,
    int shard_id, bool is_rotational,
    std::chrono::duration<Rep,Per> idle_age,
    std::chrono::duration<Rep,Per> erase_age,
    std::chrono::duration<Rep,Per> check_time,
    bool init_perfcounter=true, MonClient *monc=nullptr)
  : cct(cct),
    logger(nullptr),
    // 以设备类型选容量参数，以分片总数分摊带宽。
    mclock_conf(cct, client_registry, num_shards, is_rotational, shard_id, whoami),
    scheduler(
      // 绑定本实例的注册表，让底层按调度组查询当前服务参数。
      std::bind(&ClientRegistry::get_info,
                &client_registry,
                _1),
      // 依次传入标记空闲、删除记录和周期检查所用的时长。
      idle_age, erase_age, check_time,
      // 达到服务上限时等待标签到期，保留请求供后续重试。
      dmc::AtLimit::Wait,
      // 把预期下一请求到达的时间窗口传给标签计算逻辑。
      cct->_conf.get_val<double>("osd_mclock_scheduler_anticipation_timeout"))
  {
    // 订阅配置变化，后续由成员配置对象判断是否需要重算。
    cct->_conf.add_observer(this);
    // 分摊设备能力要求调用方提供非零分片数。
    ceph_assert(num_shards > 0);
    // 把分界选项转为消息优先级阈值，区别于 WPQ 的类别阈值。
    auto get_op_queue_cut_off = [&conf = cct->_conf]() {
      // 随机模式在构造时从高低两个阈值中选定一个。
      if (conf.get_val<std::string>("osd_op_queue_cut_off") == "debug_random") {
        std::random_device rd;
        std::mt19937 random_gen(rd());
        return (random_gen() % 2 < 1) ? CEPH_MSG_PRIO_HIGH : CEPH_MSG_PRIO_LOW;
      // 高分界要求消息达到高优先级才能直接进入严格队列。
      } else if (conf.get_val<std::string>("osd_op_queue_cut_off") == "high") {
        return CEPH_MSG_PRIO_HIGH;
      // 其他选项使用低分界，更多消息可绕过普通标签竞争。
      } else {
        // default / catch-all is 'low'
        return CEPH_MSG_PRIO_LOW;
      }
    };
    // 缓存本次选择，普通入队与头插使用相同判定。
    cutoff_priority = get_op_queue_cut_off();
}
  // 工厂使用此重载，采用 dmClock 规定的三项默认清理时长。
  mClockScheduler(CephContext *cct, int whoami, uint32_t num_shards,
    int shard_id, bool is_rotational,
    bool init_perfcounter=true, MonClient *monc=nullptr) :
    mClockScheduler(
      cct, whoami, num_shards, shard_id, is_rotational,
      crimson::dmclock::standard_idle_age,
      crimson::dmclock::standard_erase_age,
      crimson::dmclock::standard_check_time,
      init_perfcounter, monc) {}
  // 释放成员前撤销本对象的配置观察关系。
  ~mClockScheduler() override;

  /// Calculate scaled cost per item
  // 按设备的每次 I/O 等效字节数为普通请求设置成本下限。
  uint32_t calc_scaled_cost(int cost);

  // Helper method to display mclock queues
  std::string display_queues() const;

  // Enqueue op in the back of the regular queue
  // 按类别和消息优先级分流，普通组等到出队时再选候选。
  void enqueue(item_t &&item) final;

  // Enqueue the op in the front of the high priority queue
  // 头插统一走严格队列，低于分界的请求使用零优先级桶。
  void enqueue_front(item_t &&item) final;

  // Return an op to be dispatch
  // 以当前实时时钟的秒数判断标签是否到期。
  WorkItem dequeue(throttle_level_t max_level) final {
    return dequeue(max_level, dmc::get_time());
  }
  // 调用方可指定同一时基下的判定时刻，层上限对两条路径均有效。
  WorkItem dequeue(throttle_level_t max_level, double now);

  // 撤回普通候选，并将异常传给两类队列的所有等待者。
  void abort(std::exception_ptr error) final;

  // Returns if the queue is empty
  // 只有普通组和严格优先级桶都消失时才没有积压。
  bool empty() const final {
    return waiting.empty() && high_priority.empty();
  }

  // Formatted output of the queue
  void dump(ceph::Formatter &f) const final;

  void print(std::ostream &ostream) const final {
    ostream << "mClockScheduer ";
    ostream << ", cutoff=" << cutoff_priority;
  }

  // 将共享配置对象关注的键提供给配置观察机制。
  std::vector<std::string> get_tracked_keys() const noexcept final;

  // 把实际变化的键交给共享配置对象筛选。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) final;

  // 返回设备带宽除以每秒 I/O 能力得到的每次 I/O 等效字节数。
  double get_cost_per_io() const {
    return mclock_conf.get_cost_per_io();
  }
private:
  // Enqueue the op to the high priority queue
  // 在指定优先级桶内按需头插，并为节点绑定排队期间的取消动作。
  void enqueue_high(unsigned prio, item_t &&item, bool front = false);
};

}
