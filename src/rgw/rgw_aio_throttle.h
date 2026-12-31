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

#pragma once

#include <memory>
#include "common/ceph_mutex.h"
#include "common/async/completion.h"
#include "common/async/yield_context.h"
#include "rgw_aio.h"

namespace rgw {

// 两种等待实现共用窗口记账规则和完成队列。
class Throttle {
 protected:
  // 窗口与调用方传入的成本同单位，分段读取按字节，按次限流时每次计一。
  const uint64_t window;
  // 包含已预扣但尚未发起的那一项，等待期间可暂时超过窗口。
  uint64_t pending_size = 0;

  // 已登记且尚未归还的节点，排空条件以此链表为准。
  AioResultList pending;
  // 暂存已归还的结果和单项超限错误，取走时整批移交所有权。
  AioResultList completed;

  // 预扣后总成本恰好等于窗口仍允许提交。
  bool is_available() const { return pending_size <= window; }
  // 任意一个结果就能满足等待完成的条件，包括失败结果。
  bool has_completion() const { return !completed.empty(); }
  // 零成本请求也须归还，不能只用累计成本判断排空。
  bool is_drained() const { return pending.empty(); }

  // 三种等待目标分别对应提交、取回任意结果和排空。
  enum class Wait { None, Available, Completion, Drained };
  // 每个实例只记录一个等待方，空闲时归还无需唤醒。
  Wait waiter = Wait::None;

  // 在归还节点并更新成本后判断当前等待目标。
  bool waiter_ready() const;

 public:
  // 窗口在实例生存期间固定，单项超过它就永远无法提交。
  Throttle(uint64_t window) : window(window) {}

  // 销毁前既要等完在途操作，也要取走已完成节点。
  virtual ~Throttle() {
    // must drain before destructing
    // 防止回调继续访问即将释放的限流器。
    ceph_assert(pending.empty());
    // 确认没有遗漏最后一批未移交的结果。
    ceph_assert(completed.empty());
  }
};

// a throttle for aio operations. all public functions must be called from
// the same thread
// 单一提交线程可阻塞等待，底层完成线程通过加锁归还节点。
class BlockingAioThrottle final : public Aio, private Throttle {
  // 同时保护两条队列、累计成本和等待状态，使回调与取走结果互斥。
  ceph::mutex mutex = ceph::make_mutex("AioThrottle");
  // 等待时释放互斥锁，让完成线程能够更新谓词并通知。
  ceph::condition_variable cond;

  // 在通用结果上记录阻塞路径的归属和撤销预扣所需的成本。
  struct Pending : AioResultEntry {
    // 登记时记录所属限流器，实际回调另持归还入口。
    BlockingAioThrottle *parent = nullptr;
    // 每项单独保存成本，乱序完成时也能准确扣减。
    uint64_t cost = 0;
  };
 public:
  // 创建独立的窗口和等待条件。
  BlockingAioThrottle(uint64_t window) : Throttle(window) {}

  // 析构沿用基类的排空检查，不代替调用者等待。
  virtual ~BlockingAioThrottle() override {};

  // 超过剩余额度时阻塞提交线程，单项超过整个窗口则直接返回失败节点。
  AioResultList get(rgw_raw_obj obj, OpFunc&& f,
                    uint64_t cost, uint64_t id) override final;

  // 允许完成线程归还在途节点并通知满足条件的提交线程。
  void put(AioResult& r) override final;

  // 在锁内取走现有结果，不等待新操作完成。
  AioResultList poll() override final;

  // 尚有在途项时可阻塞到出现任一结果。
  AioResultList wait() override final;

  // 等最后一个在途项归还后移交剩余批次。
  AioResultList drain() override final;
};

// a throttle that yields the coroutine instead of blocking. all public
// functions must be called within the coroutine strand
// 提交与归还必须在同一串行执行器上运行，等待只挂起当前协程。
class YieldingAioThrottle final : public Aio, private Throttle {
  // 保存挂起和恢复等待方所需的协程上下文。
  boost::asio::yield_context yield;
  // 此处仅前置声明处理器，实际等待回调由完成令牌生成。
  struct Handler;

  // completion callback associated with the waiter
  // 等待通知只传递唤醒状态，各操作的结果留在节点中。
  using Completion = ceph::async::Completion<void(boost::system::error_code)>;
  // 独占当前等待回调，满足条件后由归还路径移交执行器。
  std::unique_ptr<Completion> completion;

  // 注册唯一等待方，不能在前一次等待结束前覆盖它。
  template <typename CompletionToken>
  auto async_wait(CompletionToken&& token);

  // 每个在途节点自带归还窗口时需要减去的成本。
  struct Pending : AioResultEntry { uint64_t cost = 0; };

 public:
  // 将额度和后续等待使用的协程绑定到同一实例。
  YieldingAioThrottle(uint64_t window, boost::asio::yield_context yield)
    : Throttle(window), yield(yield)
  {}

  // 销毁前须让协程取回所有剩余节点。
  virtual ~YieldingAioThrottle() override {};

  // 窗口不足时让出执行器，恢复后再启动操作。
  AioResultList get(rgw_raw_obj obj, OpFunc&& f,
                    uint64_t cost, uint64_t id) override final;

  // 在同一串行执行器内归还并投递等待方的恢复回调。
  void put(AioResult& r) override final;

  // 直接接管当前批次，不发生协程切换。
  AioResultList poll() override final;

  // 没有现成结果但有在途项时挂起到下一次归还。
  AioResultList wait() override final;

  // 让出执行器直至最后一个在途项结束。
  AioResultList drain() override final;
};

// return a smart pointer to Aio
// 根据调用者能否让出协程选择与完成回调匹配的限流器。
inline auto make_throttle(uint64_t window_size, optional_yield y)
{
  std::unique_ptr<Aio> aio;
  // 有协程时复用它的执行器串行处理归还和唤醒。
  if (y) {
    aio = std::make_unique<YieldingAioThrottle>(window_size,
                                                y.get_yield_context());
  } else {
    // 普通线程通过条件变量等待其他线程的完成通知。
    aio = std::make_unique<BlockingAioThrottle>(window_size);
  }
  // 返回独占所有权，调用方必须让实例活到排空结束。
  return aio;
}

} // namespace rgw
