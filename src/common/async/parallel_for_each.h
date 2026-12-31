// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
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
#include <type_traits>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/execution/executor.hpp>
#include <boost/asio/this_coro.hpp>
#include "co_spawn_group.h"

namespace ceph::async {

/// Call a coroutine with each element in the given range then wait for all
/// of them to complete. The first exception is rethrown to the caller. The
/// cancel_on_error option controls whether these exceptions trigger the
/// cancellation of other children.
///
/// Example:
/// \code
/// awaitable<void> child(task& t);
///
/// awaitable<void> parent(std::span<task> tasks)
/// {
///   co_await parallel_for_each(tasks.begin(), tasks.end(), child);
/// }
/// \endcode
// 为每个元素启动一个无结果协程，整批提交后统一等待。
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
auto parallel_for_each(Iterator begin, Sentinel end,
                       VoidAwaitableFactory&& factory,
                       cancel_on_error on_error = cancel_on_error::none)
    -> boost::asio::awaitable<void, AwaitableExecutor>
{
  // 先求距离再遍历，调用方须保证计数不会耗尽后续遍历所需的输入。
  const size_t count = std::ranges::distance(begin, end);
  // 空范围无需分配任务组和取消槽。
  if (!count) {
    co_return;
  }
  // 继承父协程执行器，多线程下应保证组内操作串行。
  auto ex = co_await boost::asio::this_coro::executor;
  // 按元素总数预留整批容量，并传递失败时的取消范围。
  auto group = co_spawn_group{ex, count, on_error};
  // 再次遍历范围，为每个元素创建独立任务。
  for (Iterator i = begin; i != end; ++i) {
    // 立即移交生成的协程，不在循环内等待单项结束。
    group.spawn(factory(*i));
  }
  // 收齐本批完成后才返回或重抛记录的首个异常。
  co_await group.wait();
}

/// \overload
// 范围重载沿用工厂返回的执行器类型。
template <typename Range, typename VoidAwaitableFactory,
          typename Value = std::ranges::range_reference_t<Range>,
          typename VoidAwaitable = std::invoke_result_t<
              VoidAwaitableFactory, Value>,
          typename AwaitableT = typename VoidAwaitable::value_type,
          typename AwaitableExecutor = typename VoidAwaitable::executor_type>
    requires (std::ranges::range<Range> &&
              std::same_as<AwaitableT, void> &&
              boost::asio::execution::executor<AwaitableExecutor>)
auto parallel_for_each(Range&& range, VoidAwaitableFactory&& factory,
                       cancel_on_error on_error = cancel_on_error::none)
    -> boost::asio::awaitable<void, AwaitableExecutor>
{
  // 返回迭代器版本的等待对象，原范围及被引用的工厂须在使用期间有效。
  return parallel_for_each(std::begin(range), std::end(range),
                           std::move(factory), on_error);
}

} // namespace ceph::async
