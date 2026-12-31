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

#include "crimson/osd/scheduler/mclock_scheduler.h"
#include "common/debug.h"
#include "common/dout.h"

#define dout_context cct
#define dout_subsys ceph_subsys_mclock
#undef dout_prefix
#define dout_prefix *_dout << "mClockScheduler: "


namespace crimson::osd::scheduler {

// 普通候选计费时取原始成本、一和设备每次 I/O 等效字节数整数部分中的最大值。
uint32_t mClockScheduler::calc_scaled_cost(int item_cost)
{
  return mclock_conf.calc_scaled_cost(item_cost);
}

void mClockScheduler::dump(ceph::Formatter &f) const
{
  // Display queue sizes
  f.open_object_section("queue_sizes");
  f.dump_int("high_priority_queue", high_priority.size());
  size_t pending = 0;
  for (const auto &[id, queue] : waiting) {
    pending += queue.items.size();
  }
  f.dump_int("scheduler", pending);
  f.close_section();

  // client map and queue tops (res, wgt, lim)
  std::ostringstream out;
  f.open_object_section("mClockClients");
  f.dump_int("client_count", scheduler.client_count());
  //out << scheduler;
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

// 分流本分片的槽位申请，只有普通请求需要等待 mClock 标签。
void mClockScheduler::enqueue(item_t &&item)
{
  // 移动等待项之前读取消息优先级，供严格队列选桶。
  const auto priority = item.get_priority();
  // 立即执行类不经注册表查询，直接放到最高优先级桶尾。
  if (item.params.klass == SchedulerClass::immediate) {
    enqueue_high(immediate_class_priority, std::move(item));
  // 达到分界的其他类别沿用消息优先级，仍须等待可用槽位。
  } else if (priority >= cutoff_priority) {
    enqueue_high(priority, std::move(item));
  } else {
    // 普通请求按类别和配置标识归组，同组各层共享服务记录。
    auto it = waiting.try_emplace(get_scheduler_id(item)).first;
    auto &pending = it->second;
    // 先存入分层链表，等限流器给出本轮上限后再决定谁参与竞争。
    auto entry = pending.items.push(std::move(item));
    // 把组和节点的位置交给取消回调，允许排队期间按实例撤销。
    pending.items.make_abortable(entry, [this, it, entry]() noexcept {
      auto &pending = it->second;
      // 只有撤销已登记的候选才需要同步修改底层标签。
      if (pending.candidate == &*entry) {
        // 在链表节点失效之前先撤回底层引用及其未兑现的计费。
        scheduler.set_candidate(it->first, nullptr, 0);
        // 清空本地候选，下轮再从其余可准入层中选择。
        pending.candidate = nullptr;
      }
      // 解除订阅并取回承诺，避免取消后仍被正常出队。
      auto item = pending.items.erase(entry);
      // 最后一个等待项被撤销后移除整组，避免空组阻止判空。
      if (pending.items.empty()) {
        waiting.erase(it);
      }
      // 队列状态一致后，扣减待处理计数并用中止异常结束等待。
      item.cancel();
    });
  }
}

// 需要提前处理的请求全部头插到严格队列，绕过普通标签排序。
void mClockScheduler::enqueue_front(item_t&& item)
{
  // 先取消息优先级，确认头插应落入哪个桶。
  unsigned priority = item.get_priority();

  // 立即执行类插入最高优先级桶，在该桶可准入项中排到最前。
  if (SchedulerClass::immediate == item.params.klass) {
    enqueue_high(immediate_class_priority, std::move(item), true);
  // 达到分界的请求只在原优先级桶内提前。
  } else if (priority >= cutoff_priority) {
    enqueue_high(priority, std::move(item), true);
  // 低于分界时放入零号桶，排在更高的严格优先级之后、普通候选之前。
  } else {
    // mClock does not support enqueue at front, so we use
    // the high queue with priority 0
    enqueue_high(0, std::move(item), true);
  }
}

// 严格队列按优先级建桶，桶内沿用分层顺序与单项撤销机制。
void mClockScheduler::enqueue_high(unsigned priority, item_t &&item, bool front)
{
  // 同优先级共享一条分层队列，便于跨层比较入队顺序。
  auto it = high_priority.try_emplace(priority).first;
  // 由调用路径决定是追加还是提前，依赖层仍由请求自身指定。
  auto entry = it->second.push(std::move(item), front);
  // 严格队列没有底层标签，撤销只需处理本桶和限流器计数。
  it->second.make_abortable(entry, [this, it, entry]() noexcept {
    // 先解除订阅并移出请求，随后才可释放空桶。
    auto item = it->second.erase(entry);
    // 移除最后一个节点时同步删除优先级键，维持无空桶约定。
    if (it->second.empty()) {
      high_priority.erase(it);
    }
    // 用原中止原因完成该项等待，其他优先级不受影响。
    item.cancel();
  });
}

// 替换尚未取得服务的队头时回退标签，避免同一组为跳过的请求付费。
void mClockScheduler::mclock_queue_t::set_candidate(
  const scheduler_id_t &id, LevelQueue::Entry *entry, uint32_t cost)
{
  // 存在前序快照说明该组还有一个已计标签但未被拉取的候选。
  if (auto previous = unserved.find(id); previous != unserved.end()) {
    // 按组移除会清除组内全部底层请求，因此这里必须恰有一个。
    ceph_assert(client_map.at(id)->request_count() == 1);
    // 移除底层候选，实际等待节点仍归分层链表所有。
    remove_by_client(id);
    // 底层保留客户记录，可继续修正下一次计费的起点。
    auto &client = *client_map.at(id);
    // 用快照恢复可更新的标签分量及到达时间，保留当前活动计数。
    client.update_req_tag(previous->second, client.last_tick);
    // 本次回退已完成，后续候选必须重新保存自己的前序标签。
    unserved.erase(previous);
  }
  // 空指针仅用于撤回，有新候选时才重新计算标签。
  if (entry) {
    // 先查客户是否仍有历史记录，空闲过久的记录可能已被清理。
    auto client = client_map.find(id);
    // 新客户从零标签开始，已有客户保存最近一次标签供撤销时恢复。
    unserved.emplace(id, client == client_map.end()
      ? dmc::RequestTag{0, 0, 0, dmc::TimeZero}
      : client->second->get_req_tag());
    // 以最初入队的绝对秒数和折算成本计费，换队头不会重置到达时间。
    add_request_time(std::move(entry), id, dmc::ReqParams{}, entry->arrival, cost);
  }
}

// 尝试按指定时刻兑现一次服务，只有实际取出请求才确认这次计费。
mClockScheduler::mclock_queue_t::PullReq
mClockScheduler::mclock_queue_t::pull_candidate(double now)
{
  // 由底层根据保留量、权重和上限标签选择结果。
  auto result = pull_request(now);
  // 暂未到期或没有候选时继续保留快照，以便等待期间撤销。
  if (result.is_retn()) {
    // 已服务的标签成为下次计费的基础，无需再保留回退快照。
    unserved.erase(result.get_retn().client);
  }
  return result;
}

// 在限流器开放的层范围内先查严格队列，再尝试普通组。
WorkItem mClockScheduler::dequeue(throttle_level_t max_level, double now)
{
  // 优先级从高到低检查，整桶受限时继续寻找低优先级依赖项。
  for (auto it = high_priority.begin(); it != high_priority.end(); ++it) {
    // 只要本桶有可准入队头，就不再尝试普通标签队列。
    if (auto *candidate = it->second.front(max_level)) {
      // 弹出时解除排队订阅，避免后续中止撤销已经移交的请求。
      auto item = it->second.pop(candidate);
      // 最后一个节点出队后删除空桶，随即返回，不再递增该迭代器。
      if (it->second.empty()) {
        high_priority.erase(it);
      }
      // 把请求交给限流器更新在途数并唤醒申请者。
      return item;
    }
  }

  // All levels of a QoS class share its R/W/L tags. Expose its oldest
  // eligible head, retaining the original arrival time when it changes.
  // Remove all displaced heads first, so newly active classes cannot
  // inherit their unserved tags through dmClock's idle-client adjustment.
  // 第一遍先撤回所有失效候选，避免新活跃组参考尚未兑现的标签。
  for (auto &[id, pending] : waiting) {
    // 层上限变化可能换掉队头，也可能使整组暂时不可选。
    if (pending.candidate != pending.items.front(max_level)) {
      // 只撤回调度资格，原节点保留在链表中等待下一次机会。
      scheduler.set_candidate(id, nullptr, 0);
      // 清除旧地址，允许下一遍登记替代者。
      pending.candidate = nullptr;
    }
  }
  // 第二遍为有可准入请求且尚无候选的组补齐底层索引。
  for (auto &[id, pending] : waiting) {
    // 队头未变的组继续沿用已有标签，避免每轮重复计费。
    if (auto *candidate = pending.items.front(max_level);
        candidate && !pending.candidate) {
      // 按新队头的原始成本折算，不能复用上一候选的成本。
      scheduler.set_candidate(id, candidate,
        calc_scaled_cost(candidate->item.get_cost()));
      // 保存底层借用的同一节点地址，用于下轮比较和中止检查。
      pending.candidate = candidate;
    }
  }
  // 所有组都完成更新后，再以同一个时刻比较它们的标签。
  auto result = scheduler.pull_candidate(now);
  // 标签尚未到期时返回绝对秒数，限流器计算剩余等待并可提前被唤醒。
  if (result.is_future()) {
    return result.getTime();
  }
  // 没有可选候选时让限流器等状态变化，即使受限层仍有请求。
  if (result.is_none()) {
    return std::monostate{};
  }
  // 实际拉取成功后，用返回的组标识找回节点所属的分层队列。
  auto &retn = result.get_retn();
  auto it = waiting.find(retn.client);
  // 底层只借用节点，持有该节点的组必须仍存在。
  ceph_assert(it != waiting.end());
  // 解引用底层保存的指针包装，按原节点出队并解除中止订阅。
  auto item = it->second.items.pop(*retn.request);
  // 该组候选已消费，下一项要按下轮的准入上限重新选取。
  it->second.candidate = nullptr;
  // 仍有其他层积压时保留该组，即使它们当前都不可运行。
  if (it->second.items.empty()) {
    waiting.erase(it);
  }
  // 返回等待项仅代表选中，槽位由限流器记账后授予。
  return item;
}

// 限流器停止调度循环后，统一失败仍在排队的请求。
void mClockScheduler::abort(std::exception_ptr error)
{
  // 遍历普通组，包括从未获得候选资格的受限组。
  for (auto &[id, pending] : waiting) {
    // 只对已向底层登记的节点撤回引用和未服务标签。
    if (pending.candidate) {
      scheduler.set_candidate(id, nullptr, 0);
    }
    // 逐项传递停机异常并释放订阅，不走单项撤销的计数回调。
    pending.items.abort(error);
  }
  // 清空普通组后，底层已不再借用任何等待节点。
  waiting.clear();
  // 严格队列不参与标签计算，逐桶清退即可。
  for (auto &[priority, queue] : high_priority) {
    queue.abort(error);
  }
  // 清退完两条路径后，限流器统一重置待处理计数。
  high_priority.clear();
}

std::string mClockScheduler::display_queues() const
{
  std::ostringstream out;
  scheduler.display_queues(out);
  return out.str();
}


// 复用共享配置的观察键，使配置通知覆盖设备能力和服务参数。
std::vector<std::string> mClockScheduler::get_tracked_keys() const noexcept
{
  return mclock_conf.get_tracked_keys();
}

// 委托共享配置对象检查变化集合，命中关注项时重读配置。
void mClockScheduler::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string> &changed)
{
  mclock_conf.handle_conf_change(conf, changed);
}

// 解除观察关系，防止配置变更再次回调正在析构的调度器。
mClockScheduler::~mClockScheduler()
{
  cct->_conf.remove_observer(this);
}

}
