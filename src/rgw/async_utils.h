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

#include <exception>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/execution/executor.hpp>
#include <boost/asio/co_spawn.hpp>

#include "common/async/blocked_completion.h"
#include "common/async/concepts.h"
#include "common/async/yield_context.h"
#include "common/async/redirect_error.h"

#include "common/dout.h"
#include "common/dout_fmt.h"
#include "common/error_code.h"

#include "rgw/rgw_asio_thread.h"

/// \file rgw/async_utils
///
/// \brief Utilities for asynchrony

namespace rgw {

namespace asio = boost::asio;
namespace async = ceph::async;

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin
// 将无返回值的异步操作接入同步调用栈，执行器须能驱动该协程。
template<asio::execution::executor Executor,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<Executor, AwaitableExecutor>
inline int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  Executor executor, ///< Executor on which to run the coroutine
  asio::awaitable<void, AwaitableExecutor> coro, ///< The coroutine itself
  std::string* what ///< Where to store the result of `what()` on exception
  ) noexcept
{
  // 完成令牌把协程异常写到本次调用的栈上。
  std::exception_ptr e;
  // 阻塞前检查当前线程，告警本身不会切换执行器。
  maybe_warn_about_blocking(dpp);
  // 移交协程并阻塞到完成通知，执行器仍须有线程推进。
  asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  // 无异常返回零，异常按类型映射错误码并可选写出说明。
  return ceph::from_exception(e, what);
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin
// 让持有执行上下文的调用方复用无结果的阻塞路径。
template<async::execution_context ExecutionContext,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
inline int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  ExecutionContext& execution_context, ///< Execution context on which to run
                                      ///  the coroutine
  asio::awaitable<void, AwaitableExecutor> coro, ///< The coroutine itself
  std::string* what ///< Where to store the result of `what()` on exception
  ) noexcept
{
  // 只借用上下文取得执行器，协程所有权随移动交给下层。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro), what);
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return something
/// other than void.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin.
// 阻塞取得单个结果，整数返回值单独报告协程状态。
template<asio::execution::executor Executor,
	 typename T,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<Executor, AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  Executor executor, ///< Executor on which to run the coroutine
  asio::awaitable<T, AwaitableExecutor> coro, ///< The coroutine itself
  T& val, ///< Where to store the returned value
  std::string* what ///< Where to store the result of `what()`.
  ) noexcept
{
  std::exception_ptr e;
  // 当前线程将等待完成，先检查是否处于不宜阻塞的环境。
  maybe_warn_about_blocking(dpp);
  // 赋值早于异常转换，调用者应先检查状态再使用结果。
  val = asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  // 可用空指针省略异常文本，错误码照常返回。
  return ceph::from_exception(e, what);
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return something
/// other than void.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin.
// 由上下文提供执行器，调用方提供单值输出位置。
template<async::execution_context ExecutionContext,
	 typename T,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  ExecutionContext& execution_context, ///< Execution context on which to run the coroutine
  asio::awaitable<T, AwaitableExecutor> coro, ///< The coroutine itself
  T& val, ///< Where to store the returned value
  std::string* what ///< Where to store the result of `what()`.
  ) noexcept
{
  // 保留结果引用，让实际等待和异常转换都在执行器重载中完成。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro), val, what);
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return multiple
/// values as a tuple.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin.
// 将协程返回的元组分发给调用者绑定的多个变量。
template<asio::execution::executor Executor,
	 asio::execution::executor AwaitableExecutor,
	 typename ...Ts>
requires std::is_convertible_v<Executor, AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  Executor executor, ///< Executor on which to run the coroutine
  asio::awaitable<std::tuple<Ts...>, AwaitableExecutor> coro, ///< The coroutine itself
  std::tuple<Ts&...>&& vals, ///< Supply with std::tie
  std::string* what ///< Where to store the result of `what()`.
  ) noexcept
{
  std::exception_ptr e;
  // 多值返回同样需要当前线程等待。
  maybe_warn_about_blocking(dpp);
  // 完成时按位置赋给引用元组，各个被引用对象须存活到等待结束。
  vals = asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  // 只有状态成功时才能把整组输出当作有效结果。
  return ceph::from_exception(e, what);
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return something
/// other than void.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin.
// 接受执行上下文和临时引用元组的阻塞入口。
template<async::execution_context ExecutionContext,
	 typename... Ts,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, //< In case we're blocking
  ExecutionContext& execution_context, ///< Execution context on which to run the coroutine
  asio::awaitable<std::tuple<Ts...>, AwaitableExecutor> coro, ///< The coroutine itself
  std::tuple<Ts&...>&& vals, ///< Supply with std::tie
  std::string* what ///< Where to store the result of `what()`.
  ) noexcept
{
  // 移动的是引用元组，结果仍写回调用者绑定的变量。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro),
		  std::move(vals), what);
}

/// Call a C++ coroutine from a stacful coroutine if we can, but block
/// if we get `null_yield.` handling exceptions by returning negative
/// error codes and passing out the `what()` string.
// 将无结果协程接入可挂起的请求路径，缺少挂起上下文时阻塞。
template<asio::execution::executor Executor,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<Executor, AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  const Executor& executor, ///< Executor on which to run the coroutine
  asio::awaitable<void, AwaitableExecutor> coro, ///< The coroutine itself
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  std::exception_ptr e;
  // 有栈协程可挂起时优先使用其执行器。
  if (y) {
    auto& yield = y.get_yield_context();
    // 完成令牌恢复等待者并接收异常，等待期间让出线程。
    asio::co_spawn(yield.get_executor(), std::move(coro),
		   async::redirect_error(yield, e));
  } else {
    // 没有可恢复的调用栈时检查阻塞风险。
    maybe_warn_about_blocking(dpp);
    // 用显式传入的执行器驱动协程并等待最终通知。
    asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  }
  std::string what;
  // 两条等待路径在此统一转换协程异常。
  auto r = ceph::from_exception(e, &what);
  // 仅异常完成时按调用方提供的操作名和级别记录原因。
  if (e) [[unlikely]] {
    ldpp_dout_fmt(dpp, log_level, "{}: failed: {}", name, what);
  }
  return r;
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin
// 将执行上下文适配到可选挂起的无结果入口。
template<async::execution_context ExecutionContext,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
inline int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  ExecutionContext& execution_context, ///< Execution context on which to run
                                      ///  the coroutine
  asio::awaitable<void, AwaitableExecutor> coro, ///< The coroutine itself
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  // 上下文提供阻塞分支所需的执行器，挂起能力原样转交。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro), name, y,
		  log_level);
}


/// Call a C++ coroutine from a stackful coroutine if we can, but block
/// if we get `null_yield.` handling exceptions by returning negative
/// error codes and passing out the `what()` string. This overload
/// supports coroutines that return something other than void.
// 将单值协程适配给请求处理器，结果与执行状态分别返回。
template<asio::execution::executor Executor,
	 typename T,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<Executor, AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  Executor executor, ///< Executor on which to run the coroutine
  asio::awaitable<T, AwaitableExecutor> coro, ///< The coroutine itself
  T& val, ///< Where to store the returned value
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  std::exception_ptr e;
  // 有挂起上下文时跟随请求的执行器。
  if (y) {
    auto& yield = y.get_yield_context();
    // 恢复后写回单值，异常由重定向令牌另存。
    val = asio::co_spawn(yield.get_executor(), std::move(coro),
			 async::redirect_error(yield, e));
  } else {
    // 无挂起上下文时先检查当前线程能否安全等待。
    maybe_warn_about_blocking(dpp);
    // 在传入执行器上启动，当前调用同步取得完成值。
    val = asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  }
  std::string what;
  // 先判断此状态再消费输出，异常完成也可能已经发生赋值。
  auto r = ceph::from_exception(e, &what);
  // 操作名仅用于标识失败的异步调用。
  if (e) [[unlikely]] {
    ldpp_dout_fmt(dpp, log_level, "{}: failed: {}", name, what);
  }
  return r;
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return something
/// other than void.
// 允许直接传入存储服务的执行上下文和单值输出引用。
template<async::execution_context ExecutionContext,
	 typename T,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  ExecutionContext& execution_context, ///< Execution context on which to run the coroutine
  asio::awaitable<T, AwaitableExecutor> coro, ///< The coroutine itself
  T& val, ///< Where to store the returned value
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  // 转交结果位置、请求挂起上下文和错误日志级别。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro), val, name,
		  y, log_level);
}

/// Call a C++ coroutine from a stackful coroutine if we can, but block
/// if we get `null_yield.` handling exceptions by returning negative
/// error codes and passing out the `what()` string. This overload
/// supports coroutines that return multiple values with a tuple.
// 将一次异步操作的多个结果按引用顺序交回调用方。
template<asio::execution::executor Executor,
	 asio::execution::executor AwaitableExecutor,
	 typename ...Ts>
requires std::is_convertible_v<Executor, AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  Executor executor, ///< Executor on which to run the coroutine
  asio::awaitable<std::tuple<Ts...>, AwaitableExecutor> coro, ///< The coroutine itself
  std::tuple<Ts&...>&& vals, ///< Supply with std::tie
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  std::exception_ptr e;
  // 可挂起时由请求自身的执行器接管协程。
  if (y) {
    auto& yield = y.get_yield_context();
    // 完成后恢复调用栈，例如把日志条目、末尾游标和截断标志一起写回。
    vals = asio::co_spawn(yield.get_executor(), std::move(coro),
			  async::redirect_error(yield, e));
  } else {
    // 缺少挂起上下文时转入阻塞等待。
    maybe_warn_about_blocking(dpp);
    // 同步等待整个元组，引用绑定的变量必须保持有效。
    vals = asio::co_spawn(executor, std::move(coro), async::use_blocked[e]);
  }
  std::string what;
  // 状态码由异常决定，不能用返回元组内的游标判断操作成功。
  auto r = ceph::from_exception(e, &what);
  // 失败时用调用方给出的名称区分具体操作。
  if (e) [[unlikely]] {
    ldpp_dout_fmt(dpp, log_level, "{}: failed: {}", name, what);
  }
  return r;
}

/// Call a coroutine and block until it completes, handling exceptions
/// by returning negative error codes and passing out the `what()`
/// string. This overload supports coroutines that return something
/// other than void.
///
/// Intended for use in interactive front-ends, e.g. radosgw-admin.
// 为持有执行上下文的多值调用保留可选挂起能力。
template<async::execution_context ExecutionContext,
	 typename... Ts,
	 asio::execution::executor AwaitableExecutor>
requires std::is_convertible_v<typename ExecutionContext::executor_type,
			       AwaitableExecutor>
int run_coro(
  const DoutPrefixProvider* dpp, /// For logging
  ExecutionContext& execution_context, ///< Execution context on which to run the coroutine
  asio::awaitable<std::tuple<Ts...>, AwaitableExecutor> coro, ///< The coroutine itself
  std::tuple<Ts&...>&& vals, ///< Supply with std::tie
  std::string_view name, ///< Name, for logging errors
  optional_yield y, /// Stackful coroutine context…hopefully
  int log_level = 5 /// What level to log at
  ) noexcept
{
  // 转发引用元组和操作名，具体等待策略由执行器重载选择。
  return run_coro(dpp, execution_context.get_executor(), std::move(coro),
		  std::move(vals), name, y, log_level);
}
}
