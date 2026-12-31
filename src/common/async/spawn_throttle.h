// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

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

#include "detail/spawn_throttle_impl.h"

#include <boost/intrusive_ptr.hpp>
#include "cancel_on_error.h"

namespace ceph::async {

/// A coroutine throttle that allows a parent coroutine to spawn and manage
/// multiple child coroutines, while enforcing an upper bound on concurrency.
///
/// Child coroutines take boost::asio::yield_context as the only argument.
/// Exceptions thrown by children are reported to the caller on its next call
/// to spawn() or wait(). The cancel_on_error option controls whether these
/// exceptions trigger the cancellation of other children.
///
/// All child coroutines are canceled by cancel() or spawn_throttle destruction.
/// This allows a parent function to share memory with its child coroutines
/// without fear of dangling references.
///
/// This class is not thread-safe. Member functions should be called from the
/// parent thread of execution only.
///
/// Example:
/// @code
/// void child(boost::asio::yield_context yield);
///
/// void parent(size_t count, boost::asio::yield_context yield)
/// {
///   // spawn all children, up to 10 at a time
///   auto throttle = ceph::async::spawn_throttle{yield, 10};
///
///   for (size_t i = 0; i < count; i++) {
///     throttle.spawn(child);
///   }
///   throttle.wait();
/// }
/// @endcode
// 父协程逐个提交任务，达到并发上限时让出执行权，等子协程归还名额。
class spawn_throttle {
  // 底层以空闲链表和在途链表管理可循环使用的子协程槽位。
  using impl_type = detail::spawn_throttle_impl;
  // 完成处理器共同持有实现，确保在途槽位和取消信号仍然有效。
  boost::intrusive_ptr<impl_type> impl;

 public:
  // 上限按同时在途的子协程数计算，提交任务前至少要有一个槽位。
  spawn_throttle(boost::asio::yield_context yield, size_t limit,
                 cancel_on_error on_error = cancel_on_error::none)
    // 保存父协程上下文并建立空闲链表，默认记录首个未报告异常而不取消其他任务。
    : impl(new detail::spawn_throttle_impl(yield, limit, on_error))
  {}

  // 移动构造转交父协程一侧的管理权，源对象不再负责取消。
  spawn_throttle(spawn_throttle&&) = default;
  // 默认移动赋值替换实现引用，不会对原来管理的任务显式调用取消。
  spawn_throttle& operator=(spawn_throttle&&) = default;
  // disable copy for unique ownership
  // 禁止复制构造，避免两个管理对象在析构时取消同一批任务。
  spawn_throttle(const spawn_throttle&) = delete;
  // 禁止复制赋值，保持父协程侧的唯一管理权。
  spawn_throttle& operator=(const spawn_throttle&) = delete;

  /// Cancel outstanding coroutines on destruction.
  // 父协程退出作用域时请求终止仍在执行的子协程。
  ~spawn_throttle()
  {
    // 移走实现后源对象为空，析构时无需再次取消。
    if (impl) {
      // 对在途槽位发送取消信号，实际归还槽位仍由完成回调负责。
      impl->cancel();
    }
  }

  // 子协程沿用父协程上下文提供的执行器类型。
  using executor_type = impl_type::executor_type;
  // 获取启动子协程所需的执行器。
  executor_type get_executor()
  {
    // 从保存的父协程上下文取回执行器，调用方负责串行访问限流状态。
    return impl->get_executor();
  }

  /// Spawn a cancellable coroutine to call the given function, passing its
  /// boost::asio::yield_context as the only argument.
  ///
  /// Before spawning, this function may block until a throttle unit becomes
  /// available. If one or more previously-spawned coroutines exit with an
  /// exception, the first such exception is rethrown here.
  // 取得一个并发名额后，启动接收自身挂起上下文的子协程。
  template <typename F>
  void spawn(F&& f)
  {
    // 取名额时先检查旧异常，满额则等在途数降到上限减一，完成回调再把槽位放回空闲链表。
    boost::asio::spawn(get_executor(), std::forward<F>(f), impl->get());
  }

  /// /overload
  // 允许调用方指定子协程栈的分配器，仍受同一并发上限约束。
  template <typename StackAllocator, typename F>
  void spawn(std::allocator_arg_t arg, StackAllocator&& alloc, F&& f)
  {
    // 把分配器和任务转交给 Asio，取得槽位时若重抛旧异常就不会启动本次任务。
    boost::asio::spawn(get_executor(), arg, std::forward<StackAllocator>(alloc),
                       std::forward<F>(f), impl->get());
  }

  /// Wait for all outstanding completions before returning. If any
  /// of the spawned coroutines exits with an exception, the first exception
  /// is rethrown.
  ///
  /// After wait() completes, whether successfully or by exception, the yield
  /// throttle can be reused to spawn and await additional coroutines.
  // 等待本轮在途任务清空，批量删除可据此分隔同一键的不同处理阶段。
  void wait()
  {
    // 目标为零，正常收齐后取出并重抛首个未报告异常，即使进入时已无在途任务也会检查。
    impl->wait_for(0);
  }

  /// Cancel all outstanding coroutines.
  // 请求取消当前在途任务，也中止仍在挂起的父协程等待。
  void cancel()
  {
    // 逐项发送终止信号，若此后父协程仍在等待，则以操作中止错误唤醒它。
    impl->cancel();
  }
};

} // namespace ceph::async
