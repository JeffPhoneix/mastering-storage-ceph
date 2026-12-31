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

#include <concepts>
#include <iterator>
#include <ranges>
#include <utility>
#include <boost/asio/spawn.hpp>
#include "cancel_on_error.h"
#include "co_throttle.h"
#include "spawn_throttle.h"

namespace ceph::async {

/// Call a coroutine with each element in the given range then wait for all of
/// them to complete. The first exception is rethrown to the caller. The
/// cancel_on_error option controls whether these exceptions trigger the
/// cancellation of other children. The number of outstanding coroutines
/// is limited by the max_concurrent argument.
///
/// Example:
/// \code
/// void child(task& t, boost::asio::yield_context yield);
///
/// void parent(std::span<task> tasks, boost::asio::yield_context yield)
/// {
///   // process all tasks, up to 10 at a time
///   max_concurrent_for_each(tasks, 10, yield, child);
/// }
/// \endcode
// 在有栈协程中限制同时执行的元素操作数。
template <typename Iterator, typename Sentinel, typename Func,
          typename Reference = std::iter_reference_t<Iterator>>
    requires (std::input_iterator<Iterator> &&
              std::sentinel_for<Sentinel, Iterator> &&
              std::invocable<Func, Reference, boost::asio::yield_context>)
void max_concurrent_for_each(Iterator begin,
                             Sentinel end,
                             size_t max_concurrent,
                             boost::asio::yield_context yield,
                             Func&& func,
                             cancel_on_error on_error = cancel_on_error::none)
{
  // 空区间直接结束，不为其创建限流状态。
  if (begin == end) {
    return;
  }
  // 使用父协程的让出上下文和按任务数计的上限。
  auto throttle = spawn_throttle{yield, max_concurrent, on_error};
  // 按输入顺序提交，满额时由限流器暂停继续提交。
  for (Iterator i = begin; i != end; ++i) {
    // 子任务借用函数和当前元素，推进迭代器后元素引用仍须有效。
    throttle.spawn([&func, &val = *i] (boost::asio::yield_context yield) {
        // 使用子协程自己的让出上下文运行本项。
        func(val, yield);
      });
  }
  // 循环结束时仍可能有在途任务，等待其退出并接收异常。
  throttle.wait();
}

/// \overload
// 范围入口要求处理函数能接收元素引用和有栈协程上下文。
template <typename Range, typename Func,
          typename Reference = std::ranges::range_reference_t<Range>>
    requires (std::ranges::range<Range> &&
              std::invocable<Func, Reference, boost::asio::yield_context>)
auto max_concurrent_for_each(Range&& range,
                             size_t max_concurrent,
                             boost::asio::yield_context yield,
                             Func&& func,
                             cancel_on_error on_error = cancel_on_error::none)
{
  // 将范围拆成边界，沿用指定并发数和出错取消策略。
  return max_concurrent_for_each(std::begin(range), std::end(range),
                                 max_concurrent, yield,
                                 std::forward<Func>(func), on_error);
}

// \overload
// 无栈协程版本要求工厂生成无结果任务，并从任务推导执行器。
template <typename Iterator, typename Sentinel, typename VoidAwaitableFactory,
          typename Value = std::iter_reference_t<Iterator>,
          typename VoidAwaitable = std::invoke_result_t<
              VoidAwaitableFactory, Value>,
          typename AwaitableT = typename VoidAwaitable::value_type,
          typename AwaitableExecutor = typename VoidAwaitable::executor_type>
    requires (std::input_iterator<Iterator> &&
              std::sentinel_for<Sentinel, Iterator> &&
              std::same_as<AwaitableT, void> &&
              boost::asio::execution::executor<AwaitableExecutor>)
auto max_concurrent_for_each(Iterator begin,
                             Sentinel end,
                             size_t max_concurrent,
                             VoidAwaitableFactory&& factory,
                             cancel_on_error on_error = cancel_on_error::none)
    -> boost::asio::awaitable<void, AwaitableExecutor>
{
  // 没有元素时无需挂起等待空位。
  if (begin == end) {
    co_return;
  }
  // 使用当前协程执行器来协调子任务完成和父协程恢复。
  auto ex = co_await boost::asio::this_coro::executor;
  // 按并发数分配可复用槽，非空范围应提供正上限。
  auto throttle = co_throttle{ex, max_concurrent, on_error};
  // 每轮生成一个待启动协程。
  for (Iterator i = begin; i != end; ++i) {
    // 先构造本项，再等待允许启动的空位，返回时本项可能仍在执行。
    co_await throttle.spawn(factory(*i));
  }
  // 全部提交后等待在途数归零，并接收尚未报告的失败。
  co_await throttle.wait();
}

/// \overload
// 范围重载将元素引用类型用于推导无结果协程工厂的返回类型。
template <typename Range, typename VoidAwaitableFactory,
          typename Value = std::ranges::range_reference_t<Range>,
          typename VoidAwaitable = std::invoke_result_t<
              VoidAwaitableFactory, Value>,
          typename AwaitableT = typename VoidAwaitable::value_type,
          typename AwaitableExecutor = typename VoidAwaitable::executor_type>
    requires (std::ranges::range<Range> &&
              std::same_as<AwaitableT, void> &&
              boost::asio::execution::executor<AwaitableExecutor>)
auto max_concurrent_for_each(Range&& range,
                             size_t max_concurrent,
                             VoidAwaitableFactory&& factory,
                             cancel_on_error on_error = cancel_on_error::none)
    -> boost::asio::awaitable<void, AwaitableExecutor>
{
  // 只转交迭代器和工厂，异步遍历期间须保持其引用目标有效。
  return max_concurrent_for_each(
      std::begin(range), std::end(range), max_concurrent,
      std::forward<VoidAwaitableFactory>(factory), on_error);
}

} // namespace ceph::async
