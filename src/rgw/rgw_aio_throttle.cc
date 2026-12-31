// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_aio_throttle.h"

namespace rgw {

// 根据唯一等待方的目标决定本次归还是否足以唤醒它。
bool Throttle::waiter_ready() const
{
  switch (waiter) {
  // 提交方已预扣成本，总量回落到窗口内即可继续。
  case Wait::Available: return is_available();
  // 取结果只需要一个完成节点。
  case Wait::Completion: return has_completion();
  // 排空须等最后一项离开在途队列。
  case Wait::Drained: return is_drained();
  // 没有等待方时仅保留结果。
  default: return false;
  }
}

// 阻塞式提交先申请额度，启动操作后顺带交付当前完成批次。
AioResultList BlockingAioThrottle::get(rgw_raw_obj obj,
                                       OpFunc&& f,
                                       uint64_t cost, uint64_t id)
{
  // 单独分配节点，使回调持有的结果地址不随链表迁移而变化。
  auto p = std::make_unique<Pending>();
  // 保存底层对象和调用方标识，拒绝提交时也能关联原请求。
  p->obj = std::move(obj);
  p->id = id;
  // 记下归还时应释放的额度。
  p->cost = cost;

  // 让预扣、等待登记和入队与完成线程的扣减互斥。
  std::unique_lock lock{mutex};
  // 单项超过整个窗口，即使所有旧请求完成也无法放行。
  if (cost > window) {
    // 直接生成错误结果，不预扣额度也不执行提交函数。
    p->result = -EDEADLK; // would never succeed
    completed.push_back(*p);
  } else {
    // wait for the write size to become available
    // 先计入本次成本，回调只需检查总量就能判断能否放行。
    pending_size += p->cost;
    // 总量超窗才等待，等于上限仍可提交。
    if (!is_available()) {
      // 单个等待槽不能被并发提交者覆盖。
      ceph_assert(waiter == Wait::None);
      // 明确只在释放了足够额度时唤醒。
      waiter = Wait::Available;
      // 睡眠时释放锁让归还方扣减，醒来重新持锁检查以过滤虚假唤醒。
      cond.wait(lock, [this] { return is_available(); });
      // 消除本次等待状态，后续归还无需再通知它。
      waiter = Wait::None;
    }

    // register the pending write and attach a completion
    // 记录归属并先挂入在途队列，确保同步失败也能找到节点。
    p->parent = this;
    pending.push_back(*p);
    // 调用外部提交函数前释放锁，避免同步失败调用 put 时重复取锁。
    lock.unlock();
    // 把结果槽借给操作，完成责任转入提交失败路径或异步回调。
    std::move(f)(this, *static_cast<AioResult*>(p.get()));
    // 重新持锁后才取走结果，此时本次操作也可能已经完成。
    lock.lock();
  }
  // 节点已由在途或完成链表接管，局部智能指针放弃删除权。
  // coverity[leaked_storage:SUPPRESS]
  p.release();
  // 本批按完成入队顺序返回，可能为空或含先前的请求。
  return std::move(completed);
}

// 完成线程用原节点同时交付结果并归还额度。
void BlockingAioThrottle::put(AioResult& r)
{
  // 还原由本实现分配的节点以取回预扣成本。
  auto& p = static_cast<Pending&>(r);
  // 锁内完成摘链、入队及扣减，等待方看不到中间状态。
  std::scoped_lock lock{mutex};

  // move from pending to completed
  // 同一钩子须先从在途队列摘下才能挂入完成队列。
  pending.erase(pending.iterator_to(p));
  completed.push_back(p);

  // 无论操作成败都释放它占用的额度。
  pending_size -= p.cost;

  // 只在更新后的队列和成本满足等待目标时通知唯一等待者。
  if (waiter_ready()) {
    cond.notify_one();
  }
}

// 非阻塞收割当前批次，不要求所有提交都已结束。
AioResultList BlockingAioThrottle::poll()
{
  // 与完成线程入队互斥，移动之后的新结果留到下一批。
  std::unique_lock lock{mutex};
  return std::move(completed);
}

// 等待任一结果，避免在没有后续回调时无限阻塞。
AioResultList BlockingAioThrottle::wait()
{
  // 在同一把锁下检查两条队列并登记等待，避免错过通知。
  std::unique_lock lock{mutex};
  // 已有结果或根本没有在途操作时立即返回。
  if (completed.empty() && !pending.empty()) {
    // 确认没有其他等待目标，再登记为等待首个完成。
    ceph_assert(waiter == Wait::None);
    waiter = Wait::Completion;
    // 释放锁等待归还，重新持锁且完成队列非空才继续。
    cond.wait(lock, [this] { return has_completion(); });
    // 取走结果前清除已满足的等待目标。
    waiter = Wait::None;
  }
  // 返回重新获得锁时积累的全部结果。
  return std::move(completed);
}

// 收尾时等待所有回调归还，无论已有多少结果可取。
AioResultList BlockingAioThrottle::drain()
{
  // 持锁检查在途列表，防止最后一次归还发生在检查与登记之间。
  std::unique_lock lock{mutex};
  // 已经排空时不再等待通知。
  if (!pending.empty()) {
    // 只有唯一等待方能登记排空条件。
    ceph_assert(waiter == Wait::None);
    waiter = Wait::Drained;
    // 等待期间允许完成线程摘链，重获锁后复查在途列表为空。
    cond.wait(lock, [this] { return is_drained(); });
    // 排空等待结束，解除通知条件。
    waiter = Wait::None;
  }
  // 最后一批结果仍需调用方检查错误。
  return std::move(completed);
}

// 将协程令牌转成一次性恢复回调，供满足等待条件的归还路径投递。
template <typename CompletionToken>
auto YieldingAioThrottle::async_wait(CompletionToken&& token)
{
  // 唤醒只携带执行器错误码，操作错误另存于结果节点。
  using Signature = void(boost::system::error_code);
  // 由令牌适配挂起和恢复方式，登记本身不发起新的对象操作。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler) {
        // 保留处理器及其执行器，直到满足条件时移交给 post。
        completion = Completion::create(yield.get_executor(),
                                        std::move(handler));
      }, token);
}

// 协程提交借助串行执行器维护窗口，额度不足时允许其他完成回调运行。
AioResultList YieldingAioThrottle::get(rgw_raw_obj obj,
                                       OpFunc&& f,
                                       uint64_t cost, uint64_t id)
{
  // 节点由局部指针持有，挂起等待额度时尚未入队。
  auto p = std::make_unique<Pending>();
  // 保存对象和标识，失败节点也保留原请求信息。
  p->obj = std::move(obj);
  p->id = id;
  // 归还时按本节点的成本结算，无需按提交顺序完成。
  p->cost = cost;

  // 单项永远无法放入窗口时直接产生失败结果。
  if (cost > window) {
    p->result = -EDEADLK; // would never succeed
    // 放入可取回批次，跳过挂起和底层提交。
    completed.push_back(*p);
  } else {
    // wait for the write size to become available
    // 预扣包含本项的总量，旧操作归还时即可判断是否有空间。
    pending_size += p->cost;
    // 超额才让出协程，防止无须等待时额外切换。
    if (!is_available()) {
      // 等待目标和回调必须同时空闲，避免覆盖另一协程的恢复入口。
      ceph_assert(waiter == Wait::None);
      ceph_assert(!completion);

      boost::system::error_code ec;
      // 标记等待额度，部分归还不足以放行时继续挂起。
      waiter = Wait::Available;
      // 当前协程挂起，直到归还路径投递恢复回调。
      async_wait(yield[ec]);
    }

    // register the pending write and initiate the operation
    // 在执行提交函数前登记节点，使立即完成也能正常摘链。
    pending.push_back(*p);
    // 提交函数只执行一次，之后由归还路径释放额度。
    std::move(f)(this, *static_cast<AioResult*>(p.get()));
  }
  // 释放局部所有权，节点由所在链表负责销毁。
  // coverity[leaked_storage:SUPPRESS]
  p.release();
  // 一并取走挂起期间积累的结果。
  return std::move(completed);
}

// 在协程所属的串行执行器上结算单次完成。
void YieldingAioThrottle::put(AioResult& r)
{
  // 由结果基类找回附带成本的在途节点。
  auto& p = static_cast<Pending&>(r);

  // move from pending to completed
  // 先把节点从在途转为可取回，再检查等待目标。
  pending.erase(pending.iterator_to(p));
  completed.push_back(p);

  // 操作失败也退回全部预扣成本。
  pending_size -= p.cost;

  // 额度仍不足或排空尚未完成时保留原等待回调。
  if (waiter_ready()) {
    // 有等待目标时必须已有对应的恢复入口。
    ceph_assert(completion);
    // 移交唯一回调并异步唤醒，成功通知只表示等待条件成立。
    ceph::async::post(std::move(completion), boost::system::error_code{});
    // 下一次归还不再为同一次等待重复投递。
    waiter = Wait::None;
  }
}

// 同一执行器上直接移交完成队列，不挂起协程。
AioResultList YieldingAioThrottle::poll()
{
  return std::move(completed);
}

// 仅在后续还有归还机会时等待首个结果。
AioResultList YieldingAioThrottle::wait()
{
  // 空闲实例直接返回空批次，已有结果则立即取走。
  if (!has_completion() && !pending.empty()) {
    // 禁止覆盖尚未投递的等待回调。
    ceph_assert(waiter == Wait::None);
    ceph_assert(!completion);

    boost::system::error_code ec;
    // 任一节点归还即可触发恢复，包括操作失败。
    waiter = Wait::Completion;
    // 让出执行器供完成处理器入队。
    async_wait(yield[ec]);
  }
  // 恢复前可能又有操作结束，整批交给调用方。
  return std::move(completed);
}

// 协程收尾要等所有在途回调，已有结果不能提前结束等待。
AioResultList YieldingAioThrottle::drain()
{
  // 只要还有节点未归还就登记排空目标。
  if (!is_drained()) {
    // 排空与等额度、等首个结果共用一个回调槽。
    ceph_assert(waiter == Wait::None);
    ceph_assert(!completion);

    boost::system::error_code ec;
    // 只有最后一个归还者能满足这个条件。
    waiter = Wait::Drained;
    // 挂起期间其他操作仍可依次归还。
    async_wait(yield[ec]);
  }
  // 移走全部剩余结果后，两条队列都已清空。
  return std::move(completed);
}
} // namespace rgw
