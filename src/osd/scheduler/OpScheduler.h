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

#include <ostream>
#include <variant>

#include "common/ceph_context.h"
#include "common/OpQueue.h"
#include "mon/MonClient.h"
#include "osd/scheduler/OpSchedulerItem.h"

#include "include/ceph_assert.h"

namespace ceph::osd::scheduler {

// WPQ 把请求携带的所有者编号用作同一优先级内的分组键。
using client = uint64_t;
// 工作线程以空状态开始轮询，取到任务才能执行，得到浮点数则等到指定的绝对秒数再试。
using WorkItem = std::variant<std::monostate, OpSchedulerItem, double>;

/**
 * Base interface for classes responsible for choosing
 * op processing order in the OSD.
 */
// 每个分片独立决定出队顺序，工作队列用分片锁串行化入队和取项。
class OpScheduler {
public:
  // Enqueue op for scheduling
  // 接管新任务，调用方在退出分片临界区后通知等待线程。
  virtual void enqueue(OpSchedulerItem &&item) = 0;

  // Enqueue op for processing as though it were enqueued prior
  // to other items already scheduled.
  // 让重排项在所属队列中靠前，其他优先级仍可先被选中。
  virtual void enqueue_front(OpSchedulerItem &&item) = 0;

  // Returns true iff there are no ops scheduled
  // 这里只检查调度器，已经移到 PG 槽位的等待项不计在内。
  virtual bool empty() const = 0;

  // Return next op to be processed
  // 在同一次持锁期间确认非空后调用，mClock 仍可返回未来的可调度时刻。
  virtual WorkItem dequeue() = 0;

  // Dump formatted representation for the queue
  virtual void dump(ceph::Formatter &f) const = 0;

  // Print human readable brief description with relevant parameters
  virtual void print(std::ostream &out) const = 0;

  // Get the scheduler type set for the queue
  // 允许分片查询工厂最终采用的队列类型。
  virtual op_queue_type_t get_type() const = 0;

  // 只有实现了带宽换算的调度器才能提供每次 I/O 的等效字节数。
  virtual double get_cost_per_io() const {
    // 在 WPQ 上调用属于调用方错误，不能把后面的零当作有效成本。
    ceph_assert(0 == "impossible for wpq");
    return 0.0;
  }

  // Destructor
  // 分片通过基类指针销毁实际调度器及其持有的任务。
  virtual ~OpScheduler() {};
};

std::ostream &operator<<(std::ostream &lhs, const OpScheduler &);
// 调度器随所属分片释放，工作线程只借用它。
using OpSchedulerRef = std::unique_ptr<OpScheduler>;

// 由分片提供后端、介质和优先级分界，工厂统一选择实现。
OpSchedulerRef make_scheduler(
  CephContext *cct, int whoami, uint32_t num_shards, int shard_id,
  bool is_rotational, std::string_view osd_objectstore,
  op_queue_type_t osd_scheduler, unsigned op_queue_cut_off);

/**
 * Implements OpScheduler in terms of OpQueue
 *
 * Templated on queue type to avoid dynamic dispatch, T should implement
 * OpQueue<OpSchedulerItem, client>.  This adapter is mainly responsible for
 * the boilerplate priority cutoff/strict concept which is needed for
 * OpQueue based implementations.
 */
// 将按所有者分组的队列接入分片，统一决定普通入队和重排走哪条路径。
template <typename T>
class ClassedOpQueueScheduler final : public OpScheduler {
  // 等于分界值的任务也进入严格队列。
  unsigned cutoff;
  // 具体队列保管尚未交给 PG 槽位的任务。
  T queue;

public:
  // 适配器只保存分界值，其余队列参数原样转交给具体实现。
  template <typename... Args>
  ClassedOpQueueScheduler(CephContext *cct, unsigned prio_cut, Args&&... args) :
    cutoff(prio_cut),
    queue(std::forward<Args>(args)...)
  {}

  // 新任务按消息优先级分流，调度类别不参与 WPQ 的判断。
  void enqueue(OpSchedulerItem &&item) final {
    // 在移交任务前读取分流依据和普通队列的选择成本。
    unsigned priority = item.get_priority();
    unsigned cost = item.get_cost();

    // 到达分界值后由严格队列优先服务，无需参与成本筛选。
    if (priority >= cutoff)
      // 在该优先级下按所有者归组，移交任务所有权。
      queue.enqueue_strict(
	item.get_owner(), priority, std::move(item));
    else
      // 低于分界时保留成本，供 WPQ 在多个普通优先级间选择。
      queue.enqueue(
	item.get_owner(), priority, cost, std::move(item));
  }

  // 重排仍使用原优先级和所有者，只改变组内位置。
  void enqueue_front(OpSchedulerItem &&item) final {
    unsigned priority = item.get_priority();
    unsigned cost = item.get_cost();
    // 重排时优先级恰好等于分界值的任务仍进严格队列。
    if (priority >= cutoff)
      // 严格队列的前插不会越过更高的优先级。
      queue.enqueue_strict_front(
	item.get_owner(),
	priority, std::move(item));
    else
      // 普通任务前插后仍要参加加权选择。
      queue.enqueue_front(
	item.get_owner(),
	priority, cost, std::move(item));
  }

  // WPQ 的严格队列和普通队列都耗尽时分片才可按空队列处理。
  bool empty() const final {
    return queue.empty();
  }

  // WPQ 先取严格队列的最高优先级，否则从普通队列选出一项，直接返回任务。
  WorkItem dequeue() final {
    return queue.dequeue();
  }

  void dump(ceph::Formatter &f) const final {
    return queue.dump(&f);
  }

  void print(std::ostream &out) const final {
    out << "ClassedOpQueueScheduler(queue=";
    queue.print(out);
    out << ", cutoff=" << cutoff << ")";
  }

  // 把底层队列的实际类型透传给 OSD。
  op_queue_type_t get_type() const final {
    return queue.get_type();
  }

  // 成员队列析构时一并释放尚未移出的任务。
  ~ClassedOpQueueScheduler() final {};
};

}
