// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef ASYNC_RESERVER_H
#define ASYNC_RESERVER_H

#include "common/JSONFormatter.h"
#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "include/Context.h"

#define rdout(x) lgeneric_subdout(cct,reserver,x)

/**
 * Manages a configurable number of asynchronous reservations.
 *
 * Memory usage is linear with the number of items queued and
 * linear with respect to the total number of priorities used
 * over all time.
 */
// 按键管理并发名额，由执行器异步交付授权和抢占通知。
template <typename T, typename F>
class AsyncReserver {
  // 借用所在服务的 Ceph 上下文。
  CephContext *cct;
  // 执行器须能接收回调并存活到已提交的通知处理完毕。
  F *f;
  // 同时占用的名额上限，零暂停新授权。
  unsigned max_allowed;
  // 低于此值的请求保留在队列中，等待门槛或优先级改变。
  unsigned min_priority;
  // 同一把锁保护配置和四个索引，防止取消与授权同时接手回调。
  ceph::mutex lock = ceph::make_mutex("AsyncReserver::lock");

  // 一条记录随请求从等待队列迁入占用表。
  struct Reservation {
    // 调用者提供的唯一键，例如副本巡检使用分片 PG 标识。
    T item;
    // 数值越大越先获批，同一优先级按入队顺序选择。
    unsigned prio = 0;
    // 等待期间持有授权回调，授权时移交，提前取消时删除。
    Context *grant = 0;
    // 非空才允许抢占，正常释放名额时无需执行此通知。
    Context *preempt = 0;
    // 支持占用表按键下标创建待赋值的记录。
    Reservation() {}
    // 保存两种通知指针，复制记录不会复制回调对象。
    Reservation(T i, unsigned pr, Context *g, Context *p = 0)
      : item(i), prio(pr), grant(g), preempt(p) {}
    void dump(ceph::Formatter *f) const {
      f->dump_stream("item") << item;
      f->dump_unsigned("prio", prio);
      f->dump_bool("can_preempt", !!preempt);
    }
    friend std::ostream& operator<<(std::ostream& out, const Reservation& r) {
      return out << r.item << "(prio " << r.prio << " grant " << r.grant
		 << " preempt " << r.preempt << ")";
    }
  };

  // 每个优先级维护一个先进先出链表，调度从最大键开始。
  std::map<unsigned, std::list<Reservation>> queues;
  // 由请求键直接定位优先级和链表节点，改优先级时须重建定位。
  std::map<T, std::pair<unsigned, typename std::list<Reservation>::iterator>> queue_pointers;
  // 表项数就是已占名额数，包括授权通知尚未执行的请求。
  std::map<T,Reservation> in_progress;
  // 只收录可抢占的持有者，同优先级时按请求键排序。
  std::set<std::pair<unsigned,T>> preempt_by_prio;  ///< in_progress that can be preempted

  // 持锁撤销排序最靠前的可抢占名额，不自动把原请求重新排队。
  void preempt_one() {
    // 调用者必须先找到可撤销的候选者。
    ceph_assert(!preempt_by_prio.empty());
    // 用最低优先级候选者的键找回完整通知记录。
    auto q = in_progress.find(preempt_by_prio.begin()->second);
    // 候选索引必须对应仍然占用名额的记录。
    ceph_assert(q != in_progress.end());
    // 在移除占用记录前取出本次要交付的通知。
    Reservation victim = q->second;
    rdout(10) << __func__ << " preempt " << victim << dendl;
    // 将撤销通知交给执行器，调度无需等待原任务响应。
    f->queue(victim.preempt);
    // 局部副本不再保留已交付的指针。
    victim.preempt = nullptr;
    // 从占用表扣除一个名额，下一轮即可复用。
    in_progress.erase(q);
    // 同步删除排序项，防止下一次选中同一请求。
    preempt_by_prio.erase(preempt_by_prio.begin());
  }

  // 持锁先适应限额变化，再按优先级连续分配可用名额。
  void do_queues() {
    rdout(20) << __func__ << ":\n";
    ceph::JSONFormatter jf(true);
    jf.open_object_section("queue");
    _dump(&jf);
    jf.close_section();
    jf.flush(*_dout);
    *_dout << dendl;

    // in case min_priority was adjusted up or max_allowed was adjusted down
    // 超额或最低候选者不达标时逐个撤销，无候选者时允许暂时超额。
    while (!preempt_by_prio.empty() &&
	   (in_progress.size() > max_allowed ||
	    preempt_by_prio.begin()->first < min_priority)) {
      // 每次撤销后重新检查占用量和新的最低优先级。
      preempt_one();
    }

    // 每轮重新选择最高档，直到无请求或当前不能继续授权。
    while (!queues.empty()) {
      // choose highest priority queue
      auto it = queues.end();
      --it;
      // 空档必须在移走最后一项时删除，才能直接取队首。
      ceph_assert(!it->second.empty());
      // 最高档尚未达到门槛时，其余档也只能继续等待。
      if (it->first < min_priority) {
	break;
      }
      // 满额时只有严格高于最低可抢占者的请求才能替换它。
      if (in_progress.size() >= max_allowed &&
	  !preempt_by_prio.empty() &&
	  it->first > preempt_by_prio.begin()->first) {
	preempt_one();
      }
      // 没有空位就保留队首，同优先级不能挤走持有者。
      if (in_progress.size() >= max_allowed) {
	break; // no room
      }
      // grant
      // 先复制同档最早的请求，随后原链表节点将失效。
      Reservation p = it->second.front();
      rdout(10) << __func__ << " grant " << p << dendl;
      // 删除等待索引，使后续取消走占用表路径。
      queue_pointers.erase(p.item);
      // 移出队首，下一轮才可选择同档后继。
      it->second.pop_front();
      // 删去已耗尽的档位，保持所有队列非空。
      if (it->second.empty()) {
	queues.erase(it);
      }
      // Publish the reservation before handing the grant to the finisher, so
      // that a callback which inspects in_progress sees it.  Detach the grant
      // first: the copy stored in in_progress must not retain a pointer to a
      // Context the finisher is about to run and delete.
      // 单独取出授权通知，执行器可能在入队后立即完成并删除它。
      Context *grant = p.grant;
      // 清空待存副本中的授权指针，后续取消不能再释放它。
      p.grant = nullptr;
      // 先记入占用表，即便没有通知也消耗一个名额。
      in_progress[p.item] = p;
      // 仅为提供撤销通知的请求建立抢占排序项。
      if (p.preempt) {
	preempt_by_prio.insert(std::make_pair(p.prio, p.item));
      }
      // 同步申请没有授权回调，由返回值告知结果。
      if (grant) {
	// 异步通知入队后仍可能发生取消，接收方须核对请求是否有效。
	f->queue(grant);
      }
    }
  }
public:
  // 借用执行器并设定初始容量，默认接受优先级零。
  AsyncReserver(
    CephContext *cct,
    F *f,
    unsigned max_allowed,
    unsigned min_priority = 0)
    : cct(cct),
      f(f),
      max_allowed(max_allowed),
      min_priority(min_priority) {}

  // 调整并发名额并立即按新容量调度。
  void set_max(unsigned max) {
    // 将配置变更和重新分配与并发申请串行化。
    std::lock_guard l(lock);
    max_allowed = max;
    // 扩容可唤起等待者，缩容只能收回允许抢占的名额。
    do_queues();
  }

  // 改变进入占用表所需的最低优先级。
  void set_min_priority(unsigned min) {
    // 避免并发入队在门槛变更途中按旧值授权。
    std::lock_guard l(lock);
    min_priority = min;
    // 重新检查已有持有者和此前因门槛不足而等待的队列。
    do_queues();
  }

  /**
   * Update the priority of a reservation
   *
   * Note, on_reserved may be called following update_priority.  Thus,
   * the callback must be safe in that case.  Callback will be called
   * with no locks held.  cancel_reservation must be called to release the
   * reservation slot.
   *
   * Cases
   * 1. Item is queued, re-queue with new priority
   * 2. Item is queued, re-queue and preempt if new priority higher than an in progress item
   * 3. Item is in progress, just adjust priority if no higher priority waiting
   * 4. Item is in progress, adjust priority if higher priority items waiting preempt item
   *
   */
  // 按键调整等待位置或持有者的抢占顺序。
  void update_priority(T item, unsigned newprio) {
    // 迁移期间禁止取消方使用即将失效的链表迭代器。
    std::lock_guard l(lock);
    // 先区分尚未授权与已经占用名额的请求。
    auto i = queue_pointers.find(item);
    // 等待者改档需要保留原有的两个回调。
    if (i != queue_pointers.end()) {
      unsigned prio = i->second.first;
      // 同档更新直接返回，保留原排队次序。
      if (newprio == prio)
        return;
      // 擦除旧节点前保存请求，迁移过程中不执行通知。
      Reservation r = *i->second.second;
      rdout(10) << __func__ << " update " << r << " (was queued)" << dendl;
      // Like cancel_reservation() without preempting
      // 按旧迭代器移出请求，避免扫描同档的其他节点。
      queues[prio].erase(i->second.second);
      // 原档没有剩余请求时从优先级表中移除。
      if (queues[prio].empty()) {
	queues.erase(prio);
      }
      // 丢弃已失效的旧位置。
      queue_pointers.erase(i);

      // Like request_reservation() to re-queue it but with new priority
      // 重新入队前确认该键已脱离等待表且没有占用名额。
      ceph_assert(!queue_pointers.count(item) &&
	   !in_progress.count(item));
      // 记录内的优先级须与新档一致，后续抢占索引会使用它。
      r.prio = newprio;
      // 改档后排在目标档已有请求之后。
      queues[newprio].push_back(r);
      // 将该键重新指向新档尾节点。
      queue_pointers.insert(std::make_pair(item,
				    std::make_pair(newprio,--(queues[newprio]).end())));
    } else {
      // 没有等待位置时检查是否已获批或已经撤销。
      auto p = in_progress.find(item);
      // 仅修改仍存在的持有者，不为未知键补建请求。
      if (p != in_progress.end()) {
        // 优先级未变时无需调整抢占顺序。
        if (p->second.prio == newprio)
          return;
	rdout(10) << __func__ << " update " << p->second
		  << " (in progress)" << dendl;
        // We want to preempt if priority goes down
        // and smaller then highest priority waiting
	// 可抢占者同时存在于占用表与有序集合。
	if (p->second.preempt) {
	  // 降级时查看最高等待档，实际撤销留给统一调度决定。
	  if (newprio < p->second.prio && !queues.empty()) {
            // choose highest priority queue
            auto it = queues.end();
            --it;
            ceph_assert(!it->second.empty());
            if (it->first > newprio) {
	      rdout(10) << __func__ << " update " << p->second
		        << " lowered priority let do_queues() preempt it" << dendl;
            }
          }
	  // 更改记录前先用旧优先级移除原排序键。
	  preempt_by_prio.erase(std::make_pair(p->second.prio, p->second.item));
          // 让占用表保存的新值与即将插入的排序项一致。
          p->second.prio = newprio;
	  // 重新排序后本项可能成为下一次抢占的对象。
	  preempt_by_prio.insert(std::make_pair(p->second.prio, p->second.item));
	} else {
          // 不可抢占者只更新占用记录，降级也不建立抢占项。
          p->second.prio = newprio;
        }
      } else {
	rdout(10) << __func__ << " update " << item << " (not found)" << dendl;
      }
    }
    // 即使未找到目标也会重新检查全局队列。
    do_queues();
    return;
  }

  void dump(ceph::Formatter *f) {
    std::lock_guard l(lock);
    _dump(f);
  }
  void _dump(ceph::Formatter *f) {
    f->dump_unsigned("max_allowed", max_allowed);
    f->dump_unsigned("min_priority", min_priority);
    f->open_array_section("queues");
    for (auto& p : queues) {
      f->open_object_section("queue");
      f->dump_unsigned("priority", p.first);
      f->open_array_section("items");
      for (auto& q : p.second) {
	f->dump_object("item", q);
      }
      f->close_section();
      f->close_section();
    }
    f->close_section();
    f->open_array_section("in_progress");
    for (auto& p : in_progress) {
      f->dump_object("item", p.second);
    }
    f->close_section();
  }

  /**
   * Requests a reservation
   *
   * Note, on_reserved may be called following cancel_reservation.  Thus,
   * the callback must be safe in that case.  Callback will be called
   * with no locks held.  cancel_reservation must be called to release the
   * reservation slot.
   */
  // 提交异步申请，调用方还须按同一键取消等待或归还名额。
  void request_reservation(
    T item,                   ///< [in] reservation key
    Context *on_reserved,     ///< [in] callback to be called on reservation
    unsigned prio,            ///< [in] priority
    Context *on_preempt = 0   ///< [in] callback to be called if we are preempted (optional)
    ) {
    // 将查重、入队与尝试授权合并为一次持锁操作。
    std::lock_guard l(lock);
    // 把授权通知与可选的抢占通知绑定到同一请求。
    Reservation r(item, prio, on_reserved, on_preempt);
    rdout(10) << __func__ << " queue " << r << dendl;
    // 同一键不能重复排队或在占用期间再次申请。
    ceph_assert(!queue_pointers.count(item) &&
	   !in_progress.count(item));
    // 追加到本档尾部，避免越过先到的同档请求。
    queues[prio].push_back(r);
    // 保存尾节点位置，供取消和改档直接定位。
    queue_pointers.insert(std::make_pair(item,
				    std::make_pair(prio,--(queues[prio]).end())));
    // 当前已有空位或可以抢占时，本次调用内就可能提交授权通知。
    do_queues();
  }

  /**
   * The synchronous version of request_reservation
   * Used to handle requests from OSDs that do not support the async interface
   * to scrub replica reservations, but still must count towards the max
   * active reservations.
   */
  // 为需要立即答复的副本巡检申请名额，失败不留下等待项。
  bool request_reservation_or_fail(
      T item		     ///< [in] reservation key
  )
  {
    // 持锁跨越容量检查和入表，避免空位被其他申请拿走。
    std::lock_guard l(lock);
    // 同步与异步路径共用键空间和占用上限。
    ceph_assert(!queue_pointers.count(item) && !in_progress.count(item));

    // 满额直接拒绝，即使存在低优先级可抢占者也不替换。
    if (in_progress.size() >= max_allowed) {
      rdout(10) << fmt::format("{}: request: {} denied", __func__, item)
		<< dendl;
      // 上层可立即向主副本发送拒绝消息。
      return false;
    }

    // 以最高档进入公共调度路径，避免受最低门槛阻挡。
    const unsigned prio = UINT_MAX;
    // 无需异步通知，且获批后不允许被抢占。
    Reservation r(item, prio, nullptr, nullptr);
    // 临时入队以复用统一的名额记账逻辑。
    queues[prio].push_back(r);
    // 建立调度时要移除的等待索引。
    queue_pointers.insert(std::make_pair(
	item, std::make_pair(prio, --(queues[prio]).end())));
    // 在释放锁之前完成本次分配。
    do_queues();
    // the new request should be in_progress now
    // 返回成功前必须已经占位，不能仅停留在等待队列。
    ceph_assert(in_progress.count(item));
    rdout(10) << fmt::format("{}: request: {} granted", __func__, item)
	      << dendl;
    // 成功方仍须在巡检结束或取消时释放名额。
    return true;
  }

  /**
   * Cancels reservation
   *
   * Frees the reservation under key for use.
   * Note, after cancel_reservation, the reservation_callback may or
   * may not still be called. 
   */
  // 取消未获批请求或释放已获批名额，已交付的回调可能迟到。
  void cancel_reservation(
    T item                   ///< [in] key for reservation to cancel
    ) {
    // 用调度锁判定回调还在本地还是已经交给执行器。
    std::lock_guard l(lock);
    // 优先查等待索引，命中时没有占用名额。
    auto i = queue_pointers.find(item);
    if (i != queue_pointers.end()) {
      // 按登记的档位和迭代器取得仍由队列持有的记录。
      unsigned prio = i->second.first;
      const Reservation& r = *i->second.second;
      rdout(10) << __func__ << " cancel " << r << " (was queued)" << dendl;
      // 未授权就取消，直接销毁授权回调而不调用完成函数。
      delete r.grant;
      // 未持有过名额，也无需发送抢占通知。
      delete r.preempt;
      // 两个通知处理完毕后才销毁被引用的节点。
      queues[prio].erase(i->second.second);
      // 删除空档，防止调度选择到没有队首的队列。
      if (queues[prio].empty()) {
	queues.erase(prio);
      }
      // 清除失效位置，允许后续按同一键重新申请。
      queue_pointers.erase(i);
    } else {
      // 不在等待队列时查找已经占位的请求。
      auto p = in_progress.find(item);
      // 已抢占或已释放的键没有可再次归还的名额。
      if (p != in_progress.end()) {
	rdout(10) << __func__ << " cancel " << p->second
		  << " (was in progress)" << dendl;
	// 主动释放时撤销候选资格，不向持有者报告被抢占。
	if (p->second.preempt) {
	  // 先从有序集合移除该键，避免留下无对应占用的候选者。
	  preempt_by_prio.erase(std::make_pair(p->second.prio, p->second.item));
	  // 只销毁尚未移交的抢占通知，授权通知已不受本表控制。
	  delete p->second.preempt;
	}
	// 释放名额，迟到的授权由接收方按请求编号甄别。
	in_progress.erase(p);
      } else {
	rdout(10) << __func__ << " cancel " << item << " (not found)" << dendl;
      }
    }
    // 重新尝试满足等待请求，无需等待下一次申请到来。
    do_queues();
  }

  /**
   * Has reservations
   *
   * Return true if there are reservations in progress
   */
  // 查询是否存在已分配名额，排队中的请求不计入。
  bool has_reservation() {
    // 与授权、抢占和归还互斥读取占用表。
    std::lock_guard l(lock);
    return !in_progress.empty();
  }
  // 无符号最大值对应可提交的最高优先级。
  static const unsigned MAX_PRIORITY = (unsigned)-1;
};

#undef rdout
#endif
