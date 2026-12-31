// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <ostream>

#include "crimson/common/config_proxy.h"
#include "common/mclock_common.h"

namespace crimson::osd::scheduler {

// WPQ 用此标识区分同一优先级中轮转的请求归属方。
using client_t = uint64_t;

// 由申请槽位的操作提供调度参数，依赖层另随等待项传入。
struct params_t {
  // 原始调度成本默认取一，mClock 还会应用单次 I/O 的成本下限。
  int cost = 1;
  // 消息优先级默认取零，mClock 用它判断是否进入严格优先队列。
  unsigned priority = 0;
  // 归属方参与 WPQ 分组，当前 mClock 分组键不含此字段。
  client_t owner;
  // 业务类别决定调度策略，同一类别可含不同依赖层。
  SchedulerClass klass;
};

// What an operation may wait on while it holds a throttle slot.  This is
// about dependencies, not QoS: SchedulerClass decides the order in which
// operations are admitted, while the level decides whether an operation can
// be admitted at all. A slot holder must only depend on operations at lower
// levels. Reserving their capacity prevents throttle cycles; progress also
// requires the scheduler to service those dependencies.
// 层号按依赖方向递增，限流器只开放从叶子层开始的一段连续范围。
enum class throttle_level_t : uint8_t {
  // only does local work, and is waited on by other slot holders: RepRequest,
  // EC sub-ops, recovery pushes and pulls, ScrubScan
  // 叶子操作不再等待其他占槽操作，前台受限时仍可获得预留容量。
  leaf,
  // waits on leaf operations, local or remote: recover_object, backfill scans
  // 恢复操作可等待叶子操作，需给后者留出执行空间。
  recovery,
  // waits on recovery and leaf operations: client requests, snaptrim
  // 客户端等前台操作可能同时依赖恢复层和叶子层。
  foreground,
  // 仅供按层分配数组，不能作为请求层号或准入上限。
  count
};

// 排队项只携带准入所需状态，实际操作留在等待该承诺的协程中。
struct item_t {
  // 调度器从此处取得分组、优先级和成本。
  params_t params;
  // 未显式指定时按依赖范围最广的前台操作限流。
  throttle_level_t level = throttle_level_t::foreground;
  // 限流器记入在途后兑现承诺，取消和停机则以异常结束等待。
  seastar::promise<> wake;
  // 借用请求实例的中止源，空指针表示无需单独撤销排队。
  seastar::abort_source *abort = nullptr;
  // 限流器可在此撤回本层待处理计数并唤醒调度循环。
  seastar::noncopyable_function<void() noexcept> on_cancel = {};

  // 单项中止回调在节点摘除后调用此函数，中止源须仍然有效。
  void cancel() {
    // 只有安装了撤销动作的等待项才需要回调限流器。
    if (on_cancel) {
      // 先修正待处理计数，再让申请槽位的协程看到失败。
      on_cancel();
    }
    // 透传中止源携带的具体异常，使上层能区分中断原因。
    wake.set_exception(abort->abort_requested_exception_ptr());
  }
  // 返回尚未按设备能力折算的成本。
  int get_cost() const { return params.cost; }
  // 返回请求携带的优先级，供具体策略决定是否采用。
  unsigned get_priority() const { return params.priority; }
};

// 空值表示暂不可选，请求表示可准入，浮点数表示下次重试的绝对时间（秒）。
using WorkItem = std::variant<std::monostate, item_t, double>;
/**
 * Base interface for classes responsible for choosing
 * op processing order in the OSD.
 */
// 分片内的限流器负责容量和唤醒，调度器负责保管等待项及选择顺序。
class Scheduler {
public:
  // Enqueue op for scheduling
  // 接管等待项，允许在入队时同步处理已经发生的中止。
  virtual void enqueue(item_t &&item) = 0;

  // Enqueue op for processing as though it were enqueued prior
  // to other items already scheduled.
  // 请求提前排队仍受层级限制，客户端实例重排通过重新申请槽位走普通入队。
  virtual void enqueue_front(item_t &&item) = 0;

  // Returns true iff there are no ops scheduled
  // 检查全部等待项，包含当前无法获得槽位的层。
  virtual bool empty() const = 0;

  // Choose among operations whose dependency level is at most max_level.
  // A blocked operation must neither hide eligible work nor consume QoS
  // service. Return monostate when every queued operation is blocked, or
  // a timestamp when eligible work is waiting for an mClock tag.
  // 只移交层号不超过上限的请求，其余结果让限流器继续等待。
  virtual WorkItem dequeue(throttle_level_t max_level) = 0;

  // Fail and remove queued operations when their throttler stops.
  // 停止时用同一异常结束尚在队内的等待，不收回已授予的槽位。
  virtual void abort(std::exception_ptr error) = 0;

  // Dump formatted representation for the queue
  virtual void dump(ceph::Formatter &f) const = 0;

  // Print human readable brief description with relevant parameters
  virtual void print(std::ostream &out) const = 0;

  // Destructor
  // 通过基类释放所选策略的资源，排队请求由停机路径事先清退。
  virtual ~Scheduler() {};
};

std::ostream &operator<<(std::ostream &lhs, const Scheduler &);
// 每个限流器独占其调度器，队列状态不在分片间共享。
using SchedulerRef = std::unique_ptr<Scheduler>;

// 按队列配置创建本分片的策略，分片总数和介质类型用于 mClock 容量折算。
SchedulerRef make_scheduler(CephContext *cct, ConfigProxy &, int whoami, uint32_t num_shards,
                            int shard_id, bool is_rotational, bool perf_cnt);

}
