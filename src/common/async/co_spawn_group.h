// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <boost/asio/awaitable.hpp>
#include <boost/asio/execution/executor.hpp>
#include "cancel_on_error.h"
#include "detail/co_spawn_group.h"

namespace ceph::async {

/// \brief Tracks a group of coroutines to await all of their completions.
///
/// The wait() function can be used to await the completion of all children.
/// If any child coroutines exit with an exception, the first such exception
/// is rethrown by wait(). The cancel_on_error option controls whether these
/// exceptions trigger the cancellation of other children.
///
/// All child coroutines are canceled by cancel() or co_spawn_group destruction.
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
///   // process all tasks in parallel
///   auto ex = co_await boost::asio::this_coro::executor;
///   auto group = co_spawn_group{ex, tasks.size()};
///
///   for (auto& t : tasks) {
///     group.spawn(child(t));
///   }
///   co_await group.wait();
/// }
/// \endcode
// 按批次跟踪子协程，多线程环境须由调用方串行化组操作和完成回调。
template <boost::asio::execution::executor Executor>
class co_spawn_group {
  // 具体实现负责按提交序号记录取消槽和完成数。
  using impl_type = detail::co_spawn_group_impl<Executor>;
  // 子任务的完成处理器也持有实现，组对象析构后仍能回报。
  boost::intrusive_ptr<impl_type> impl;

 public:
  // limit 限制一批可提交的总数，默认保留失败项之外的任务。
  co_spawn_group(Executor ex, size_t limit,
                 cancel_on_error on_error = cancel_on_error::none)
    // 在目标上下文登记关闭服务并预留每个序号的取消信号。
    : impl(new impl_type(ex, limit, on_error))
  {
  }

  // 析构只请求取消，不在此同步等待子协程退出。
  ~co_spawn_group()
  {
    // 通过共享实现向已提交的任务发信号。
    impl->cancel();
  }

  // 子协程和等待操作使用同一种执行器。
  using executor_type = Executor;
  // 返回组内启动子协程所用的执行器。
  executor_type get_executor() const
  {
    return impl->get_executor();
  }

  /// Spawn the given coroutine \ref cr on the group's executor. Throws a
  /// std::length_error exception if the number of outstanding coroutines
  /// would exceed the group's limit.
  // 提交一个无返回值子协程，超过本批容量时实现抛出长度异常。
  void spawn(boost::asio::awaitable<void, executor_type> cr)
  {
    // 移交协程并分配本批序号，已完成项也要到 wait 时才重置计数。
    impl->spawn(std::move(cr));
  }

  /// Wait for all outstanding coroutines before returning. If any of the
  /// spawned coroutines exit with an exception, the first exception is
  /// rethrown.
  ///
  /// After wait() completes, whether by exception or co_return, the spawn
  /// group can be reused to spawn and await additional coroutines.
  // 等到完成数追上提交数，重置批次后再抛出首个记录的异常。
  boost::asio::awaitable<void, executor_type> wait()
  {
    // 返回等待操作，调用者须实际等待才能观察整批结果。
    return impl->wait();
  }

  /// Cancel all outstanding coroutines.
  // 对当前批次发出终止取消请求。
  void cancel()
  {
    // 取消信号不会代替各子任务的完成计数。
    impl->cancel();
  }
};

} // namespace ceph::async
