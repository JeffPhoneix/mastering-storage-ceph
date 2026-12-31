// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat <contact@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <limits>
#include <boost/intrusive_ptr.hpp>
#include "common/async/cancel_on_error.h"
#include "common/async/detail/co_throttle_impl.h"

namespace ceph::async {

/// A coroutine throttle that allows a parent coroutine to spawn and manage
/// multiple child coroutines, while enforcing an upper bound on concurrency.
///
/// Child coroutines must be of type awaitable<void>. Exceptions thrown by
/// children are rethrown to the parent on its next call to spawn() or wait().
/// The cancel_on_error option controls whether these exceptions errors trigger
/// the cancellation of other children.
///
/// All child coroutines are canceled by cancel() or co_throttle destruction.
/// This allows the parent coroutine to share memory with its child coroutines
/// without fear of dangling references.
///
/// This class is not thread-safe, so a strand executor should be used in
/// multi-threaded contexts.
///
/// Example:
/// \code
/// awaitable<void> child(task& t);
///
/// awaitable<void> parent(std::span<task> tasks)
/// {
///   // process all tasks, up to 10 at a time
///   auto ex = co_await boost::asio::this_coro::executor;
///   auto throttle = co_throttle{ex, 10};
///
///   for (auto& t : tasks) {
///     co_await throttle.spawn(child(t));
///   }
///   co_await throttle.wait();
/// }
/// \endcode
// 按在途子协程数限制并发，调用者须串行访问内部计数与等待槽。
template <boost::asio::execution::executor Executor>
class co_throttle {
  // 实现维护在途链表、空闲槽和未上报异常。
  using impl_type = detail::co_throttle_impl<Executor>;
  // 子协程回调持有实现引用，直至它交还占用的槽。
  boost::intrusive_ptr<impl_type> impl;

 public:
  // 保持子协程与等待方的执行器类型一致。
  using executor_type = Executor;
  // 取出实际用于启动子协程的执行器。
  executor_type get_executor() const noexcept { return impl->get_executor(); }

  // 默认不附加更小的限制，实际并发仍受构造参数约束。
  static constexpr size_t max_limit = std::numeric_limits<size_t>::max();

  // limit 是可同时占用的槽数，有任务要提交时应为正数。
  co_throttle(const executor_type& ex, size_t limit,
              cancel_on_error on_error = cancel_on_error::none)
    // 创建固定数量的子任务槽并登记上下文关闭通知。
    : impl(new impl_type(ex, limit, on_error))
  {
  }

  // 析构时向仍在途的子任务请求取消。
  ~co_throttle()
  {
    // 此处不等待完成，真正归还槽发生在子任务回调。
    cancel();
  }

  // 禁止复制控制对象，避免多个析构入口取消同一批任务。
  co_throttle(const co_throttle&) = delete;
  co_throttle& operator=(const co_throttle&) = delete;

  /// Try to spawn the given coroutine \ref cr. If this would exceed the
  /// concurrency limit, wait for another coroutine to complete first. This
  /// default limit can be overridden with the optional \ref smaller_limit
  /// argument.
  ///
  /// If any spawned coroutines exit with an exception, the first exception is
  /// rethrown by the next call to spawn() or wait(). If spawn() has an
  /// exception to rethrow, it will spawn \cr first only in the case of
  /// cancel_on_error::none. New coroutines can be spawned by later calls to
  /// spawn() regardless of cancel_on_error.
  // 此次提交取两个上限中的较小值，达到上限就等待空位。
  auto spawn(boost::asio::awaitable<void, executor_type> cr,
             size_t smaller_limit = max_limit)
      -> boost::asio::awaitable<void, executor_type>
  {
    // 启用出错取消时可在启动前抛错，默认策略允许先启动再报告旧异常。
    return impl->spawn(std::move(cr), smaller_limit);
  }

  /// Wait for all associated coroutines to complete. If any of these coroutines
  /// exit with an exception, the first of those exceptions is rethrown.
  // 等待在途数降到零，再传播尚未报告的异常。
  auto wait()
      -> boost::asio::awaitable<void, executor_type>
  {
    // 转交等待操作，调用者通过 co_await 观察完成。
    return impl->wait();
  }

  /// Cancel all associated coroutines.
  // 请求终止当前在途任务，后续仍可继续提交。
  void cancel()
  {
    // 实现先摘下任务再发信号，避免取消回调重入时重复摘链。
    impl->cancel();
  }
};

} // namespace ceph::async
