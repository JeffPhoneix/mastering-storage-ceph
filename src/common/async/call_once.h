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

#include <concepts>
#include <exception>
#include <mutex>
#include <variant>

#include <boost/asio/detail/config.hpp> // for BOOST_ASIO_HAS_BOOST_CONTEXT_FIBER
#if defined(BOOST_ASIO_HAS_BOOST_CONTEXT_FIBER)
#include <boost/context/fiber.hpp>
#endif

#include "include/function2.hpp"

#include "yield_context.h"
#include "detail/call_once.h"

namespace ceph::async {

/// Stores the result of call_once(), if any.
///
/// The cached Result type must be semiregular (copyable and default-
/// constructible).
// 同一状态对象只执行一次初始化，后来者共享返回值或普通异常。
template <std::semiregular Result>
class once_result {
 public:
  /// Call f() once and cache its return value.
  ///
  /// If a call has already completed, return the cached result. If a call
  /// is already in progress, wait for its completion and return the result.
  /// If a yield context is provided in y, its coroutine will be suspended
  /// while waiting. f() may also suspend/resume the same coroutine.
  ///
  /// f() must return a Result when called with no arguments. If it throws,
  /// that exception is stored and rethrown by all calls, whether or not it
  /// derives from std::exception.
  ///
  /// This function is thread-safe.
  // 以共享状态选择首个执行者、等待者或直接读取缓存的调用者。
  template <typename Callable>
  friend Result call_once(once_result& self, optional_yield y, Callable&& f)
      requires std::convertible_to<std::invoke_result_t<Callable>, Result>
  {
    // 选取分支和切换状态共用此锁，避免两个调用者同时开始初始化。
    auto lock = std::unique_lock{self.mutex};
    // 按当前阶段访问对应数据，等待结束后不再沿用旧阶段的引用。
    return std::visit(
        fu2::overload(
            // 首次调用负责运行传入函数。
            [&] (const Init&) { return self.do_init(lock, f); },
            // 初始化进行中时根据 y 挂起协程或阻塞线程。
            [&] (Wait& w) { return self.do_wait(lock, y, w); },
            // 已完成时无需再执行本次传入的函数。
            [] (const Complete& c) { return do_complete(c); }),
        self.state);
  }

 private:
  // 保护阶段、等待队列以及最终结果的发布。
  std::mutex mutex;

  // state machine: [Init] -> [Wait] -> [Complete]
  // 默认构造的首个分支表示从未发起。
  using Init = std::monostate;
  // 在初始化期间容纳同步与异步两类等待者。
  using Wait = detail::call_once::WaitState;
  // 成功和普通失败都进入终态。
  struct Complete {
    // 正常返回时保存可供多个调用者复制的结果。
    Result result;
    // 非空时优先重抛异常，不读取结果字段。
    std::exception_ptr eptr;
  };
  // 每次只保留当前阶段需要的数据。
  std::variant<Init, Wait, Complete> state;

  // 首个调用者负责在锁外求值并在锁内发布。
  Result do_init(std::unique_lock<std::mutex>& lock, auto&& f)
  {
    // transition to Wait state
    // 先公布正在初始化，其他调用者才能安全排队。
    auto& wait = state.template emplace<Wait>();
    // 放锁后再执行可能阻塞或让出的业务函数。
    lock.unlock();

    // 用局部状态暂存本次执行结果。
    Complete complete;
    try {
      // 业务返回的错误值也属于正常结果，是否换缓存项重试由上层决定。
      complete.result = f();
#if defined(BOOST_ASIO_HAS_BOOST_CONTEXT_FIBER)
    } catch (const boost::context::detail::forced_unwind&) {
      // f()'s coroutine is being destroyed. boost::context requires this to
      // propagate, and its fcontext_t must not be stored for other waiters.
      throw;
#endif
    // 排除启用纤程时必须继续传播的强制展开后，缓存其余异常。
    } catch (...) {
      // catch everything else: an exception escaping here would leave the
      // state in Wait, and the waiters queued behind us would never be woken
      // 保留原异常供执行者和等待者得到相同失败。
      complete.eptr = std::current_exception();
    }

    // 重新持锁以封闭等待队列并发布终态。
    lock.lock();
    // wake any waiters
    // 先唤醒再替换等待状态，等待者重获同一把锁后才能读结果。
    wait.wake_all();

    // transition to Complete state and return the result
    // 切换到完成态并让首个调用者走相同的取值或抛错路径。
    return do_complete(state.template emplace<Complete>(std::move(complete)));
  }

  // 等待者复用正在计算的结果，不再调用自己的函数。
  Result do_wait(std::unique_lock<std::mutex>& lock,
                 optional_yield y, Wait& wait)
  {
    // wait for the response to an outstanding request
    // 等待期间释放锁，恢复后重新持锁才能读取终态。
    wait.wait(lock, y);

    // state must be Complete after wakeup
    // 此时 Wait 已被替换，只能重新从变体取得 Complete。
    return do_complete(std::get<Complete>(state));
  }

  // 对所有调用者采用相同的结果解释规则。
  static Result do_complete(const Complete& complete)
  {
    // 普通异常会被后续调用重复观察，不自动重试。
    if (complete.eptr) { // rethrow cached exception
      // 保留初始化时的异常类型。
      std::rethrow_exception(complete.eptr);
    }
    // 复制返回，缓存仍可供下一位调用者读取。
    return complete.result; // return cached result
  }
};

} // namespace ceph::async
