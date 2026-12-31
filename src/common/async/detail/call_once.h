// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <condition_variable>
#include <mutex>

#include <boost/intrusive/list.hpp>

#include "common/async/service.h"
#include "common/async/yield_context.h"
#include "common/async/yield_waiter.h"

namespace ceph::async::detail::call_once {

// 协程在自己的栈上提供链表节点，让同一份结果的其他请求仍能继续运行。
class AsyncWaiter : public boost::intrusive::list_base_hook<> {
  // 保存恢复协程所需的处理器、执行器工作凭据和待重取的锁。
  yield_waiter<void> impl;
 public:
  // 调用方已持有结果互斥锁并将节点挂入异步队列。
  void wait(std::unique_lock<std::mutex>& lock,
            boost::asio::yield_context yield)
  {
    // 登记处理器后才解锁挂起，正常恢复时已重新持有结果锁。
    impl.async_wait(lock, yield);
  }
  // 初始化者仍持锁，不能让恢复路径在当前调用栈内再次取锁。
  void wake()
  {
    // async_wait() may complete inline via boost::asio::dispatch(), but would
    // immediately try to reacquire the lock we're already holding. defer the
    // completion until after we've returned and dropped our lock
    // 把完成动作交回等待者的执行器，闭包引用的是挂起栈上的节点。
    boost::asio::defer(impl.get_executor(), [this] {
        // 成功码只表示可以继续读取状态，初始化异常由外层从结果中重抛。
        impl.complete(boost::system::error_code{});
      });
  }
  // 上下文关闭时丢弃尚未交付的恢复动作。
  void destroy()
  {
    // 销毁处理器并释放其工作凭据，不向协程返回成功。
    impl.shutdown();
  }
};

// 没有协程上下文的调用者用独立节点阻塞当前线程。
class SyncWaiter : public boost::intrusive::list_base_hook<> {
  // 每个条件变量只对应一个同步等待线程。
  std::condition_variable cond;
  // 结果锁保护此标记，初值表示尚未收到初始化者的通知。
  bool done = false;
 public:
  // 等待期间让出结果锁，允许初始化者重新进入并发布结果。
  void wait(std::unique_lock<std::mutex>& lock)
  {
    // 每次醒来都在锁内检查标记，避免虚假唤醒时访问尚未就绪的结果。
    cond.wait(lock, [this] { return done; });
  }
  // 初始化者持有结果锁时标记本节点已获通知。
  void wake()
  {
    // 先写谓词再通知，等待线程重取锁后才能返回。
    done = true;
    cond.notify_one();
  }
};

// 仅在一次初始化进行期间保存竞争者，两个队列共用外层结果锁。
struct WaitState : service_list_base_hook {
  // 借用首个异步等待者所在上下文的服务，纯同步路径保持为空。
  service<WaitState>* svc = nullptr;
  // 同步节点由各自的阻塞调用持有，链表只维护链接。
  boost::intrusive::list<SyncWaiter> sync_waiters;
  // 异步节点随挂起的协程栈存活，正常唤醒和服务关闭都要先摘链。
  boost::intrusive::list<AsyncWaiter> async_waiters;

  // 外层切换到完成态时撤销本等待状态的服务登记。
  ~WaitState()
  {
    // 只有曾接受协程等待的实例才需要注销。
    if (svc) {
      // 服务关闭时可能已经摘链，移除操作会检查链接状态。
      svc->remove(*this);
    }
  }

  // 竞争者在结果锁内选择等待方式，避免检查状态与排队之间漏掉通知。
  void wait(std::unique_lock<std::mutex>& lock, optional_yield y)
  {
    // 有可用的协程上下文时只挂起当前协程。
    if (y) {
      // 取出本次等待的执行器来源及恢复令牌。
      auto yield = y.get_yield_context();
      // 后续等待共用首次登记的服务，不重复挂入服务链表。
      if (!svc) {
        // on first async wait, register for service_shutdown() notifications
        // 按执行器所属上下文查找负责关闭清理的服务。
        svc = &boost::asio::use_service<service<WaitState>>(
            boost::asio::query(yield.get_executor(),
                               boost::asio::execution::context));
        // 让服务能在上下文销毁时找到仍在等待的协程。
        svc->add(*this);
      }

      // 局部节点跨挂起点存活，无需让队列分配或拥有节点。
      AsyncWaiter waiter;
      // 在释放结果锁之前让初始化者可以找到本节点。
      async_waiters.push_back(waiter);

      // 正常恢复后由外层读取完成态，原等待状态此时可能已销毁。
      waiter.wait(lock, yield);
    } else {
      // 无协程时由线程栈持有节点直到条件满足。
      SyncWaiter waiter;
      // 先登记再通过条件变量释放结果锁，避免错失唯一一次通知。
      sync_waiters.push_back(waiter);

      // 醒来并重取结果锁后才能离开节点的作用域。
      waiter.wait(lock);
    }
  }

  // 初始化者持锁通知两类等待者，随后在同一临界区把等待态替换为完成态。
  void wake_all()
  {
    // 逐个唤醒各有独立条件变量的线程。
    while (!sync_waiters.empty()) {
      auto& waiter = sync_waiters.front();
      // 先解除侵入式链接，等待返回后栈节点即可销毁。
      sync_waiters.pop_front();
      // 只设置本线程的谓词，实际结果仍保存在外层。
      waiter.wake();
    }
    // 遍历协程队列，为每个执行器安排恢复动作。
    while (!async_waiters.empty()) {
      auto& waiter = async_waiters.front();
      // 先摘链使等待状态可以销毁，无需等待执行器运行回调。
      async_waiters.pop_front();
      // 延迟完成避免当前持锁路径内联重入。
      waiter.wake();
    }
  }

  // on shutdown, destroy async waiters that didn't complete. this breaks any
  // ownership cycles between once_result and the completion handlers
  // 服务关闭只清理仍在队列中的异步等待，不替同步线程发布结果。
  void service_shutdown()
  {
    // 逐个断开处理器与挂起协程之间的持有关系。
    while (!async_waiters.empty()) {
      auto& waiter = async_waiters.front();
      // 销毁处理器可能连带释放节点所在的栈，必须先摘链。
      async_waiters.pop_front();
      // 丢弃等待而不执行正常的唤醒流程。
      waiter.destroy();
    }
  }
};

} // namespace ceph::async::detail::call_once
