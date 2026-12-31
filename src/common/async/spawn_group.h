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
#include "detail/spawn_group.h"

namespace ceph::async {

/// \brief Tracks a group of coroutines to await all of their completions.
///
/// This class functions as a CompletionToken for calls to co_spawn(), attaching
/// a handler that notifies the group upon the child coroutine's completion.
///
/// The wait() function can be used to await the completion of all children.
/// If any child coroutines exit with an exception, the first such exception
/// is rethrown by wait(). The cancel_on_error option controls whether these
/// exceptions trigger the cancellation of other children.
///
/// All child coroutines are canceled by cancel() or spawn_group destruction.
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
///   auto group = spawn_group{ex, tasks.size()};
///
///   for (auto& t : tasks) {
///     boost::asio::co_spawn(ex, child(t), group);
///   }
///   co_await group.wait();
/// }
/// \endcode
// 数据日志恢复在同一串行执行器上登记各分片协程，整批结束后才更新恢复时间。
template <boost::asio::execution::executor Executor>
class spawn_group {
  // 实现按执行器类型保存等待者、取消信号和本批完成计数。
  using impl_type = detail::spawn_group_impl<Executor>;
  // 每个完成处理器也持有实现引用，让取消信号活到对应协程结束。
  boost::intrusive_ptr<impl_type> impl;

 public:
  // 容量按本批累计登记数计算，底层用无符号十六位整数保存，调用方需确保数值可表示。
  spawn_group(Executor ex, size_t limit,
              cancel_on_error on_error = cancel_on_error::none)
    // 按容量预分配取消信号，默认只记录异常，其他策略可取消全部或后续登记的子协程。
    : impl(new impl_type(ex, limit, on_error))
  {
  }

  // 组离开作用域时向本批子协程发出取消请求。
  ~spawn_group()
  {
    // 这里只发送终止取消信号，子协程回报完成仍走各自的处理器。
    impl->cancel();
  }

  // 组和子协程的完成处理器使用相同的执行器类型。
  using executor_type = Executor;
  // 供发起方取得组内处理完成事件的执行器。
  executor_type get_executor() const
  {
    // 返回构造时传入的执行器，多线程环境由调用方提供串行化。
    return impl->get_executor();
  }

  /// Return a cancellable co_spawn() completion handler with signature
  /// void(std::exception_ptr). Throws a std::length_error exception if the
  /// number of outstanding completion handlers would exceed the group's limit.
  ///
  /// As a convenience, you can avoid calling this function by using the
  /// spawn_group itself as a CompletionToken for co_spawn().
  // 为一个子协程登记序号，生成带独立取消槽的完成处理器。
  auto completion()
  {
    // 已登记数达到上限就抛出长度异常，先完成的子协程也要等整批重置后才能复用序号。
    return impl->completion();
  }

  /// Wait for all outstanding completion handlers before returning. If any
  /// of the spawned coroutines exit with an exception, the first exception
  /// is rethrown.
  ///
  /// After wait() completes, whether by exception or co_return, the spawn
  /// group can be reused to spawn and await additional coroutines.
  // 等待本批所有完成通知，按回报顺序传播首个子协程异常。
  boost::asio::awaitable<void, executor_type> wait()
  {
    // 还有未完成项才挂起，正常收齐后先清零两项计数，再取出并重抛已保存的异常。
    return impl->wait();
  }

  /// Cancel all outstanding coroutines.
  // 主动请求取消整批，保留计数供后续等待核对。
  void cancel()
  {
    // 从序号零开始向已登记的取消槽逐一发送终止信号。
    impl->cancel();
  }
};

} // namespace ceph::async

namespace boost::asio {

// Allow spawn_group to be used as a CompletionToken.
// 让调用方把组直接传给 co_spawn，由发起阶段为每个子协程申请处理器。
template <typename Executor, typename Signature>
struct async_result<ceph::async::spawn_group<Executor>, Signature>
{
  // 处理器用登记序号和异常指针回报完成，以便按登记顺序选择取消范围。
  using completion_handler_type =
      ceph::async::detail::spawn_group_handler<Executor>;
  // 完成状态随处理器保存，结果适配器无需另存引用。
  async_result(completion_handler_type&) {}

  // 发起操作本身没有可等待的返回值，父协程通过组统一等待。
  using return_type = void;
  // 这里只结束发起阶段，子协程的异常留给组的等待接口。
  return_type get() {}

  // 借用原组登记本次启动，保留其余启动参数的值类别。
  template <typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
                              ceph::async::spawn_group<Executor>& group,
                              Args&& ...args)
  {
    // 调用启动器之前必须先取得处理器，容量不足时本次子协程不会启动。
    return std::move(init)(group.completion(), std::forward<Args>(args)...);
  }
};

} // namespace boost::asio
