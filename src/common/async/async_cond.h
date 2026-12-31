// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

/// \file common/async/async_cond.h

#include <cassert>
#include <mutex>
#include <utility>
#include <vector>

#include <boost/asio/execution/context.hpp>

#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/append.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/execution_context.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/strand.hpp>

#include <boost/system/error_code.hpp>

#include "common/async/service.h"

namespace ceph::async {
/// \brief A non-blocking condition variable
///
/// This is effectively a condition variable, but rather than
/// blocking, the `async_wait` function takes an Asio completion token
/// and invokes the associated handler on wakeup.
///
/// \tparam Executor An asio::executor
/// \tparam BasicLockable The mutex
// 用内部队列衔接释放业务锁与异步唤醒，条件本身由调用方维护。
template<typename Executor = boost::asio::any_io_executor,
         typename BasicLockable = std::mutex>
class async_cond : public service_list_base_hook {
  // 允许上下文服务在关闭时销毁尚未投递的等待。
  friend service<async_cond>;

  // 负责首次投递，也充当处理器没有关联执行器时的默认值。
  Executor executor;
  // 借用所属上下文的服务，供登记和析构摘链。
  service<async_cond>& svc;

  // 只保护等待队列，调用方的业务状态另由外层锁保护。
  std::mutex m;
  // 每项持有一次性处理器并借用原 unique_lock，锁对象须存活到回调重新加锁。
  std::vector<std::pair<
    boost::asio::any_completion_handler<void(boost::system::error_code)>,
    std::unique_lock<BasicLockable>*>> handlers;

  // 上下文关闭时直接丢弃未完成等待，不再安排恢复。
  void service_shutdown() {
    // 与登记和批量摘取互斥，防止同一处理器被取走两次。
    std::unique_lock l(m);
    // 销毁处理器也释放随令牌保存的工作守卫。
    handlers.clear();
  }

public:

  /// \brief Constructor
  ///
  /// \param executor The executor on which to post handlers.
  // 按执行器所在的上下文选择共享的关闭服务。
  async_cond(Executor executor)
    : executor(executor),
      svc(boost::asio::use_service<service<async_cond>>(
	    boost::asio::query(executor, boost::asio::execution::context))) {
    // register for service_shutdown() notifications
    // 登记当前对象，让上下文能找到尚未完成的等待。
    svc.add(*this);
  }

  /// \brief Destructor
  ///
  /// Will call `cancel`, dispatching all handlers with
  /// `asio::error::operation_aborted`.
  // 正常析构为仍在队列中的等待安排取消通知。
  ~async_cond() {
    // 已经被通知路径移出的处理器不再参与这次取消。
    cancel();
    // 从服务链表移除，避免以后回访已析构对象。
    svc.remove(*this);
  }

  // 链表按对象地址登记，禁止复制或移动登记身份。
  async_cond(const async_cond&) = delete;
  async_cond& operator =(const async_cond&) = delete;
  async_cond(async_cond&&) = delete;
  async_cond& operator =(async_cond&&) = delete;

  /// \brief Wait for notification
  ///
  /// This will dispatch the handler for the provided completion token
  /// when `notify` is called. If `notify` has already been called,
  /// dispatch immediately.
  ///
  /// \param token Boost.Asio completion token.
  ///
  /// \returns Whatever is appropriate to the completion token. See
  /// Boost.Asio documentation.
  // 调用者持锁检查业务条件后发起等待，恢复时仍持有同一把锁。
  template<boost::asio::completion_token_for<void(boost::system::error_code)>
	   CompletionToken>
  auto async_wait(std::unique_lock<BasicLockable>& caller_lock,
		  CompletionToken&& token) {
    namespace asio = boost::asio;
    namespace sys = boost::system;
    // 登记前必须仍持有条件所依赖的锁。
    assert(caller_lock.owns_lock());
    // 让等待处理器携带工作守卫，避免等待期间完成端因空闲退出。
    auto consigned = asio::consign(
      std::forward<CompletionToken>(token), asio::make_work_guard(
	asio::get_associated_executor(token, get_executor())));
    // 令牌决定何时真正发起，借用的锁在发起时仍须有效。
    return asio::async_initiate<decltype(consigned), void(sys::error_code)>(
      [this, &caller_lock](auto handler) {
	// 持业务锁取得队列锁，避免通知插入检查条件与登记之间。
	std::unique_lock l(m);
	// 先存处理器和锁地址，再让其他线程有机会修改条件。
	handlers.emplace_back(std::move(handler), &caller_lock);
	// 释放业务锁后通知方才能进入，队列锁在闭包退出时释放。
	caller_lock.unlock();
      }, consigned);
  }

  /// \brief Dispatch all handlers currently waiting
  ///
  /// Dispatches all handlers currently waiting. After this function
  /// is called, any new calls to `wait` will return immediately.
  // 只唤醒本次摘取的等待者，后来的等待不会消费历史通知。
  void notify(std::unique_lock<BasicLockable>& caller_lock) {
    namespace asio = boost::asio;
    namespace sys = boost::system;
    // 通知方应持有保护业务条件的锁。
    assert(caller_lock.owns_lock());
    // 与取消路径竞争同一批等待者。
    std::unique_lock l(m);
    // 队列为空就直接返回，不记录已通知标志。
    if (!handlers.empty()) {
      // 整批移出后，新登记的处理器归下一次通知。
      auto workhandlers = std::move(handlers);
      // 明确将移后容器置空。
      handlers.resize(0);
      // 在内部锁外投递，调用者的业务锁仍由调用者释放。
      l.unlock();
      // 每个等待者都带有自己的锁对象和恢复位置。
      for (auto&& [handler, lock] : workhandlers) {
	// 优先采用处理器关联的执行器。
	auto ex = asio::get_associated_executor(handler, executor);
	// 先排队，避免在持业务锁的通知栈上同步重取该锁。
	asio::post(executor,
		   asio::bind_executor(ex,
		     [handler = std::move(handler), lock = lock]() mutable {
		       // 等通知方释放业务锁后再恢复等待者。
		       lock->lock();
		       // 空错误码只表示收到通知，业务条件是否满足由调用方判断。
		       std::move(handler)(sys::error_code{});
		     }));
      }
    }
  }

  /// \brief Dispatch all handlers currently waiting with an error
  ///
  /// This wakes all handlers currently waiting and dispatches them with
  /// `asio::error::operation_aborted`.
  // 取消当前仍在排队的等待，不撤回已投递的成功通知。
  void cancel() {
    namespace asio = boost::asio;
    // 取消只取队列锁，无需调用者传入业务锁。
    std::unique_lock l(m);
    // 没有登记项时不产生取消回调。
    if (!handlers.empty()) {
      // 移出后并发通知将看不到这些处理器。
      auto workhandlers = std::move(handlers);
      // 清空原队列以便接收后续等待。
      handlers.resize(0);
      // 在锁外安排取消，避免持内部锁等待业务锁。
      l.unlock();
      // 逐个交还被取消的等待。
      for (auto&& [handler, lock] : workhandlers) {
	// 取消也沿用各处理器自己的关联执行器。
	auto ex = asio::get_associated_executor(handler, executor);
	// 捕获处理器和锁地址，投递后无需再访问条件变量对象。
	asio::post(executor,
		   asio::bind_executor(ex,
		     [handler = std::move(handler), lock = lock]() mutable {
		       // 错误路径同样恢复调用者的持锁状态。
		       lock->lock();
		       // 用操作中止区分取消与正常唤醒。
		       std::move(handler)(asio::error::operation_aborted);
		     }));
      }
    }
  }

  /// \brief Type of the executor we dispatch on
  // 暴露用于投递通知的执行器类型。
  using executor_type = Executor;

  /// \brief Return the executor we dispatch on
  // 返回默认执行器副本供工作守卫等使用。
  auto get_executor() const {
    return executor;
  }
};
}
