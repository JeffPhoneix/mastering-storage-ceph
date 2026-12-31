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


#include <memory>
#include <functional>

#include "osd/scheduler/mClockScheduler.h"
#include "common/debug.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

namespace dmc = crimson::dmclock;
using namespace std::placeholders;
using namespace std::literals;

#define dout_context cct
#define dout_subsys ceph_subsys_mclock
#undef dout_prefix
#define dout_prefix *_dout << "mClockScheduler: "


namespace ceph::osd::scheduler {

// 将原始开销、最小值一和每次 I/O 等效字节数的整数部分取最大值。
uint32_t mClockScheduler::calc_scaled_cost(int item_cost)
{
  // 统一使用分片配置中的设备成本，避免小请求被按零成本调度。
  return mclock_conf.calc_scaled_cost(item_cost);
}

void mClockScheduler::dump(ceph::Formatter &f) const
{
  // Display queue sizes
  f.open_object_section("queue_sizes");
  f.dump_int("high_priority_queue", high_priority.size());
  f.dump_int("scheduler", scheduler.request_count());
  f.close_section();

  // client map and queue tops (res, wgt, lim)
  std::ostringstream out;
  f.open_object_section("mClockClients");
  f.dump_int("client_count", scheduler.client_count());
  out << scheduler;
  f.dump_string("clients", out.str());
  f.close_section();

  // Display sorted queues (res, wgt, lim)
  f.open_object_section("mClockQueues");
  f.dump_string("queues", display_queues());
  f.close_section();

  f.open_object_section("HighPriorityQueue");
  for (auto it = high_priority.begin();
       it != high_priority.end(); it++) {
    f.dump_int("priority", it->first);
    f.dump_int("queue_size", it->second.size());
  }
  f.close_section();
}

scheduler_op_type_t
mClockScheduler::get_scheduler_op_type(const OpSchedulerItem &item)
{
  if (item.is_peering()) {
    return scheduler_op_type_t::peering_op;
  }

  const auto op = item.maybe_get_op();
  if (!op.has_value() || !(*op) || !(*op)->get_req()) {
    return scheduler_op_type_t::unknown;
  }

  scheduler_op_type_t sch_op_type = scheduler_op_type_t::unknown;
  const auto op_type = (*op)->get_req()->get_type();
  const auto id = get_scheduler_id(item);
  switch (id.class_id) {
  case SchedulerClass::immediate: {
    if (op_type == MSG_OSD_EC_READ) {
      sch_op_type = scheduler_op_type_t::ec_read_op;
    } else if (op_type == MSG_OSD_EC_WRITE) {
      sch_op_type = scheduler_op_type_t::ec_write_op;
    }
    break;
  }
  case SchedulerClass::background_best_effort: {
    if (op_type == MSG_OSD_EC_READ) {
      sch_op_type = scheduler_op_type_t::ec_rec_read_op;
    }
    break;
  }
  default:
    break;
  }

  return sch_op_type;
}

// 首次入队决定任务参加配额调度还是直接进入优先级桶。
void mClockScheduler::enqueue(OpSchedulerItem&& item)
{
  // 在移动任务前提取服务类别和数值优先级，二者分别决定不同的分流路径。
  auto id = get_scheduler_id(item);
  unsigned priority = item.get_priority();
  scheduler_op_type_t sch_op_type = get_scheduler_op_type(item);
  // 保留原始开销，只有受控队列需要另算调度成本。
  auto item_cost = item.get_cost();

  // TODO: move this check into OpSchedulerItem, handle backwards compat
  // 即时类别先于数值分界判定，即使原优先级很低也进入最高桶。
  if (SchedulerClass::immediate == id.class_id) {
    // 使用最大桶键并按正常到达顺序插入。
    enqueue_high(immediate_class_priority, std::move(item));
  // 其他类别达到分界值时仍可凭数值优先级进入严格队列。
  } else if (priority >= cutoff_priority) {
    // 保留实际优先级，使不同级别的任务按桶键降序竞争。
    enqueue_high(priority, std::move(item));
  } else {
    // 剩余任务以设备的单次 I/O 成本为下限，避免小请求低估资源消耗。
    auto qos_cost = calc_scaled_cost(item_cost);
    // 把计费用的折算值记在任务上，原始成本仍可单独读取。
    item.set_qos_cost(qos_cost);
    dout(20) << __func__ << " " << id
             << " item_cost: " << item_cost
             << " scaled_cost: " << qos_cost
             << dendl;

    // trigger perf counter calculations first
    mclock_conf.get_mclock_counter(id, sch_op_type, item_cost);

    // Add item to scheduler queue
    // 将所有权交给拉取队列，按类别标识和折算成本计算调度顺序。
    scheduler.add_request(
      std::move(item),
      id,
      qos_cost);
  }

  dout(20) << __func__ << ": sched client_count: " << scheduler.client_count()
           << " sched queue size: " << scheduler.request_count()
           << dendl;

  auto fmt_prio = [this](priority_t p) -> std::string {
    return (p == immediate_class_priority) ? "MAX" : std::to_string(p);
  };

  dout(20) << __func__ << " high_priority queues: " << high_priority.size();
  for (const auto& [prio, queue] : high_priority) {
    *_dout << ", priority " << fmt_prio(prio) << ": " << queue.size();
  }
  *_dout << dendl;

  dout(30) << __func__ << " mClockClients: "
           << scheduler
           << dendl;
  dout(30) << __func__ << " mClockQueues: { "
           << display_queues() << " }"
           << dendl;
}

// PG 等待项被唤醒时需要前插，受控队列不支持该操作，改用不同的优先级桶。
void mClockScheduler::enqueue_front(OpSchedulerItem&& item)
{
  // 重新检查任务本身的优先级和类别，不能靠是否已有折算成本推断桶位。
  unsigned priority = item.get_priority();
  auto id = get_scheduler_id(item);

  // 即时任务仍放在最高桶，这次插到下一个可取的位置。
  if (SchedulerClass::immediate == id.class_id) {
    enqueue_high(immediate_class_priority, std::move(item), true);
  // 已达到分界的任务沿用真实优先级，即使属于客户端也先走此分支。
  } else if (priority >= cutoff_priority) {
    enqueue_high(priority, std::move(item), true);
  // 只有低于分界的客户端任务需要专用桶来阻止后来的受控请求越过它。
  } else if (SchedulerClass::client == id.class_id) {
    // mClock does not support enqueue at front, so we redirect into the
    // reserved requeued_class_priority bucket instead. dequeue() must
    // never pull from the mclock-managed queue via the starvation-bound
    // forced yield while this bucket is non-empty.
    dout(10) << __func__ << " " << item
             << " redirected into requeued_class_priority queue."
             << dendl;
    // 同一桶中最后插到队首的任务最先出队，配合逆序遍历恢复等待顺序。
    enqueue_high(requeued_class_priority, std::move(item), true);
  } else {
    // Non-client, non-immediate, lower than cutoff items redirected via
    // enqueue_front() (background_recovery/background_best_effort) --
    // no per-client tid-ordering invariant applies, so this keeps the
    // original behavior: still ahead of the mclock-managed queue, same
    // as always, but not exempted from the starvation-bound forced
    // yield the way requeued_class_priority is.
    // 后台前插项统一进零号桶，允许受控队列超时后抢先尝试一次。
    enqueue_high(0, std::move(item), true);
  }
}

// 在分片锁保护下按需创建桶，链表尾部是实际出队端。
void mClockScheduler::enqueue_high(unsigned priority,
                                   OpSchedulerItem&& item,
				   bool front)
{
  scheduler_op_type_t sch_op_type = get_scheduler_op_type(item);
  scheduler_id_t id = scheduler_id_t {
    SchedulerClass::immediate,
    client_profile_id_t()
  };

  // trigger perf counter calculations first
  mclock_conf.get_mclock_counter(id, sch_op_type, item.get_cost());

  // 前插时放到取出端，下次选中该桶就先处理此项。
  if (front) {
    high_priority[priority].push_back(std::move(item));
  } else {
    // 普通入队放在另一端，让先到的任务先从尾部取走。
    high_priority[priority].push_front(std::move(item));
  }
}

// 优先级桶通常先出队，受控队列久未获服务时可有条件地先试取一次。
WorkItem mClockScheduler::dequeue()
{
  // True iff a client-class item that was pulled out of its normal queue
  // position via enqueue_front() is currently waiting in high_priority.
  // mClock has no insert-at-front, so the starvation-bound forced
  // yield below must not pull anything from mClock managd queue while one
  // of these is pending
  // 空桶会立即删除，因此检查专用键就能知道是否还有客户端重排项。
  const bool requeued_item_pending =
    high_priority.count(requeued_class_priority) > 0;

  // 有优先级积压且没有受保护的重排项时，才检查受控队列是否需要让行。
  if (!high_priority.empty() && !requeued_item_pending &&
      mclock_queue_is_starved()) {
    // The mclock-managed queue has pending work that has gone unserviced
    // for at least high_priority_max_starve_time because high_priority
    // keeps being refilled. Give it one guaranteed try so classes like
    // background_best_effort (e.g. scrub, backfill etc.) make forward
    // progress instead of being starved indefinitely -- see tracker 69078.
    auto fmt_prio = [this](priority_t p) -> std::string {
      return (p == immediate_class_priority) ? "MAX" : std::to_string(p);
    };
    dout(10) << __func__ << " mclock queue starved for at least "
             << mclock_conf.get_scheduler_max_starve_time()
             << "s behind high_priority backlog (priority queues: "
             << high_priority.size();
    for (const auto& [prio, queue] : high_priority) {
      *_dout << ", priority " << fmt_prio(prio) << ": " << queue.size();
    }
    *_dout << "), forcing a dequeue attempt" << dendl;

    // 只尝试一次，仍遵守调度器的预留和上限约束。
    mclock_queue_t::PullReq result = scheduler.pull_request();
    // 只有实际取到请求才提前结束本轮，否则继续从优先级桶取项。
    if (result.is_retn()) {
      auto &retn = result.get_retn();

      scheduler_op_type_t op_type = scheduler_op_type_t::unknown;
      utime_t time_queued = utime_t();
      if (retn.request) {
        op_type = get_scheduler_op_type(*retn.request);
        time_queued = retn.request->get_time_queued();
      }
      mclock_conf.put_mclock_counter(retn.client, op_type, time_queued);
      // 成功服务受控队列后重新计算下一次允许让行的起点。
      last_mclock_service_time = crimson::dmclock::get_time();

      // 把任务移交工作线程，后续还要进入 PG 槽位并核对执行条件。
      return std::move(*retn.request);
    }
    // Nothing was actually ready as per mclock's own reservation/limit tags
    // -- fall through and serve high_priority as usual; the starvation check
    // will retry on the next call.
  }

  // 未触发让行或试取未成功时，优先消化现有桶，避免为未来任务停等。
  if (!high_priority.empty()) {
    // 降序映射的首个元素就是当前最高优先级。
    auto iter = high_priority.begin();
    // invariant: high_priority entries are never empty
    // 桶一旦变空必须删除，否则取尾项和判断客户端积压都会失效。
    ceph_assert(!iter->second.empty());
    const priority_t popped_priority = iter->first;
    // 先把尾项移入返回值，再移除已经交出执行对象的节点。
    WorkItem ret{std::move(iter->second.back())};
    iter->second.pop_back();
    // Capture queue size BEFORE the possible erase() below. This is to
    // ensure we don't violate the "entries are never empty" invariant,
    // which could happen if we read later on using operator[] - as it
    // would silently create a fresh empty entry.
    // 在迭代器可能失效前取剩余项数。
    const size_t remaining_in_queue = iter->second.size();
    // 最后一项移出后立即清掉桶键，使下一轮能重新判断让行条件。
    if (remaining_in_queue == 0) {
      // maintain invariant, high priority entries are never empty
      high_priority.erase(iter);
    }
    auto *item_ptr = std::get_if<OpSchedulerItem>(&ret);
    ceph_assert(item_ptr);

    scheduler_id_t id = scheduler_id_t {
      SchedulerClass::immediate,
      client_profile_id_t()
    };
    scheduler_op_type_t op_type = get_scheduler_op_type(*item_ptr);
    mclock_conf.put_mclock_counter(id, op_type, item_ptr->get_time_queued());

    // Log when a requeued_class_priority item is released.
    if (popped_priority == requeued_class_priority) {
      dout(10) << __func__ << " " << *item_ptr
               << " released from requeued_class_priority, "
               << remaining_in_queue << " item(s) still pending"
               << dendl;
    }

    // 从优先级桶出队不更新受控队列的服务时间。
    return ret;
  } else {
    // 没有优先级任务可取时，受控队列的结果决定工作线程执行还是等待。
    mclock_queue_t::PullReq result = scheduler.pull_request();
    // 受限请求仍留在队列里，返回的是可再次尝试的绝对时刻。
    if (result.is_future()) {
      // 工作线程据此释放分片锁并定时等待，提前被唤醒也要重新检查队列。
      return result.getTime();
    // 调用者已持分片锁判定非空，此时两个队列都无任务违反调用约定。
    } else if (result.is_none()) {
      ceph_assert(
	0 == "Impossible, must have checked empty() first");
      // 空状态只作为断言后的返回占位，不能当作正常限流信号。
      return {};
    } else {
      // 排除未来时刻和空结果后，必须有一个已移出的请求。
      ceph_assert(result.is_retn());

      // 从拉取结果借用记录，在其销毁前完成任务移交。
      auto &retn = result.get_retn();

      // update perf counters
      scheduler_op_type_t op_type = scheduler_op_type_t::unknown;
      utime_t time_queued = utime_t();
      if (retn.request) {
        op_type = get_scheduler_op_type(*retn.request);
        time_queued = retn.request->get_time_queued();
      }
      mclock_conf.put_mclock_counter(retn.client, op_type, time_queued);
      // 常规拉取成功也重置等待计时，避免下一轮因旧时间戳误判饥饿。
      last_mclock_service_time = crimson::dmclock::get_time();

      // 移出任务本体，返回后由分片工作线程负责排队到目标 PG。
      return std::move(*retn.request);
    }
  }
}

std::string mClockScheduler::display_queues() const
{
  std::ostringstream out;
  scheduler.display_queues(out);
  return out.str();
}

}
