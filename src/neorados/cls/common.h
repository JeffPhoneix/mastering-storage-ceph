// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * See file COPYING for license information.
 *
 */

#pragma once

#include <concepts>
#include <cstddef>
#include <string>
#include <type_traits>
#include <tuple>

#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/asio/experimental/co_composed.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include "include/neorados/RADOS.hpp"

#include "include/buffer.h"
#include "include/encoding.h"

#if !defined(__clang__) && defined(__GNUC__) && (__GNUC__ < 13)
#define BROKEN_CO_COMPOSED
#endif

/// \file neorados/cls/common.h
///
/// \brief Helpers for writing simple CLS clients
///
/// For writing functions that call out to the OSD, perform a CLS
/// call, and return its data in a user friendly way, we need to
/// coordinate asynchronous operation with decoding and returning the
/// relevant data.
///
/// Ideally, these functions will help.

namespace neorados::cls {
namespace detail {
// 由提取函数的返回类型推导完成处理器要接收的参数。
template<typename...>
struct return_sig;

// 普通结果占一个参数，首位留给本次操作的错误码。
template<typename T>
struct return_sig<T> {
using type = void(boost::system::error_code, T);
};
// 元组按元素展开，便于一次交回 FIFO 元数据和两项布局开销。
template<typename ...Ts>
struct return_sig<std::tuple<Ts...>> {
  using type = void(boost::system::error_code, Ts...);
};

// 让令牌约束和组合操作使用同一份完成签名。
template<typename... Ts>
using return_sig_t = typename return_sig<Ts...>::type;

// 将单个提取结果与错误码打包，供组合协程结束时分发。
template<typename T>
auto maybecat(boost::system::error_code ec,
	      T&& t)
{
  return std::make_tuple(ec, std::forward<T>(t));
}

// 已有元组只需在前面补上错误码，避免回调收到嵌套元组。
template<typename ...Ts>
auto maybecat(boost::system::error_code ec,
	      std::tuple<Ts...>&& ts)
{
  // 移动各个结果以转交其中持有的缓冲区或容器。
  return std::tuple_cat(std::tuple(ec),
			std::move(ts));
}
} // namespace detail

/// \brief Perform a CLS read operation and return the result
///
/// Asynchronously call into the OSD, decode its response and
/// pass it to a supplied function that extracts the relevant
/// information.
///
/// \tparam Rep The type of the CLS operation's result that will be
///             passed to `f`
///
/// \param r RADOS handle
/// \param oid Object name
/// \param ioc IOContext locator
/// \param cls Name of the object class
/// \param method Object class method to call
/// \param req Request (parameters to the class method). Pass nullptr if there
///            is no request structure.
/// \param f Function to extract/process call result
/// \param token Boost.Asio CompletionToken
///
/// \return The relevant data in a way appropriate to the completion
/// token. See Boost.Asio documentation. The signature is
/// void(error_code, T) if f returns a non-tuple, and
/// void(error_code, Ts...) if f returns a tuple.

// Asio's co_compse generates spurious warnings when compiled with
// -O0. the 'mismatched' `operator new` calls directly into the
// matching `operator new`, returning its result.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
// 把一次只读类方法调用、解码和结果提取合成一次异步完成。
template<std::default_initializable Rep, typename Req,
         std::invocable<Rep&&> F,
         std::default_initializable Ret = std::invoke_result_t<F&&, Rep&&>,
         boost::asio::completion_token_for<
           detail::return_sig_t<Ret>> CompletionToken,
         typename Tag, typename ClassID>
auto exec(
  RADOS& r,
  Object oid,
  IOContext ioc,
  const ClsMethod<Tag, ClassID>& method,
  const Req& req,
  F&& f,
  CompletionToken&& token)
{
  namespace asio = boost::asio;
  namespace buffer = ceph::buffer;
  using boost::system::error_code;
  using boost::system::system_error;

  // 先准备方法入参，后续异步步骤只需保留编码后的字节。
  buffer::list in;
  // 以 nullptr 类型表示无请求体，此时保留空输入。
  if (!std::is_same_v<Req, std::nullptr_t>) {
    // 在启动异步操作之前编码，编码异常不经过下面的协程收尾。
    encode(req, in);
  }
  // 由令牌决定启动方式，返回异步对象时请求可能尚未提交。
  return asio::async_initiate<CompletionToken, detail::return_sig_t<Ret>>
    (asio::experimental::co_composed<detail::return_sig_t<Ret>>
     ([](auto state, RADOS& r, Object oid, IOContext ioc,
         const ClsMethod<Tag, ClassID>& method, buffer::list in, F&& f) -> void {
       try {
         // 每次调用单独构造读操作，回复和子操作状态随协程跨越挂起点。
         ReadOp op;
         buffer::list out;
         error_code ec;
         // 把方法及两个输出地址登记到读操作，此处尚未向 OSD 发送请求。
         op.exec(method, std::move(in), &out, &ec);
         // 等待 Objecter 完成整笔读，单项输出已单独登记，无需汇总缓冲区。
         co_await r.execute(std::move(oid), std::move(ioc), std::move(op),
                            nullptr, asio::deferred);
         // 整笔等待正常返回后仍检查方法状态，失败时不解码输出。
         if (ec) {
           // 用默认结果补齐完成签名，调用方须先判断错误码。
           co_return detail::maybecat(ec, Ret{});
         }
         Rep rep;
         // 按调用方指定的回复结构还原字节，再把结果交给提取函数。
         decode(rep, out);
         // 提取成功后按约定展开返回值，完成处理器只接收所需字段。
         co_return detail::maybecat(error_code{},
                                    std::invoke(std::forward<F>(f),
                                                std::move(rep)));
       // 等待、解码或提取抛出的系统错误统一转成交给令牌的错误码。
       } catch (const system_error& e) {
         co_return detail::maybecat(e.code(), Ret{});
       }
     }, r.get_executor()),
     // 这里只借用 RADOS，调用方须让句柄在异步使用期间保持有效。
     token, std::ref(r), std::move(oid), std::move(ioc),
     method, std::move(in), std::forward<F>(f));
}

#pragma GCC diagnostic pop
} // namespace neorados::cls
