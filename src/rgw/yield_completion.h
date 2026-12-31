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

#include <boost/asio/async_result.hpp>

#include "common/async/blocked_completion.h"
#include "common/async/concepts.h"
#include "common/async/redirect_error.h"
#include "common/async/yield_context.h"

#include "common/dout.h"

#include "rgw_asio_thread.h"

namespace rgw {
namespace detail {
// 把调用现场交给 Asio，等操作发起时再根据协程上下文选择等待方式。
/// CompletionToken wrapping an optional_yield and a DoutPrefixProvider*
///
/// \note I thought briefly of whether I could justify asserting on
/// blocking in an asio thread. Unconditionally, since I didn't have a
/// CephContext* either.
///
/// \note Obviously, I could not.
///
/// \note ;(
struct maybe_completer {
  // 借用调用方的日志前缀提供者，空指针会跳过阻塞告警检查。
  const DoutPrefixProvider* dpp;
  // 只保存对现有协程上下文的可选引用，复制令牌不会延长上下文的寿命。
  optional_yield y;
};
} // namespace detail

// 调用方未指定错误接收变量时，由底层完成令牌将完成错误作为异常抛出。
/// Adapt `optional_yield` as a completion token for Asio operations
///
/// Rather than `use_blocked`, use this as a completion token when
/// calling to neorados or similar functions expecting one.
///
/// \warning Errors from calls made using this adaptor will throw.
///
/// For example, with neorados:
///
/// \code{.cpp}
/// try {
///   rados.execute(o, ioc, std::move(op), maybe_yield(dpp, y));
/// } catch (sys::system_error& e) {
///   // …
/// }
///
/// \endcode
///
/// \param[in] dpp Logging for `maybe_warn_about_blocking()`
/// \param[in] y The yield_context, maybe. Maybe not.
///
/// \note I was originally going to write an `async_result`
/// specialization for optional_yield.
inline detail::maybe_completer
maybe_yield(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 此处只组装令牌，即使传入 null_yield 也要等操作发起后才可能阻塞。
  return {dpp, y};
}

// 外层令牌按引用保存调用方的错误变量，该变量须保持有效直到操作完成。
/// Adapt `optional_yield` as a completion token for Asio operations,
/// with error diversion
///
/// Rather than `use_blocked`, use this as a completion token when
/// calling to neorados or similar functions expecting one.
///
/// \note This version diverts the error rather than throwing. The
/// type of the error (the `disposition` in Asio parlance) depends on
/// the operation. Basic neorados operations use
/// `boost::system::error_code`. Coroutines use `std::exception_ptr`.
///
/// An example for neorados,
/// \code{.cpp}
///
/// boost::system::error_code ec;
/// rados.execute(o, ioc, std::move(op), maybe_yield(dpp, y, ec));
///
/// if (ec) {
///   …
/// }
/// \endcode
///
/// \param[in] dpp Logging for `maybe_warn_about_blocking()`
/// \param[in] y The yield_context, maybe. Maybe not.
/// \param[in] disposition A disposition to redirect
///
/// \note I was going to add an overload to optional_yield for
/// `operator []` to give ergonomic error redirection. Then I
/// remembered to add maybe warn about blocking and discovered it
/// required a DoutPrefixProvider*.
template<ceph::async::disposition Disposition>
inline auto
maybe_yield(const DoutPrefixProvider* dpp, optional_yield y, Disposition& disposition)
{
  // 先写回类型匹配的首个错误参数，再转交其余结果，像配额等待的 void() 通知就不会改写错误变量。
  return ceph::async::redirect_error(maybe_yield(dpp, y), disposition);
}
} // namespace rgw

namespace boost::asio {
// 将 RGW 令牌接入 Asio 的完成机制，两种等待方式都按同一完成签名解释结果。
template <typename Signature>
struct async_result<rgw::detail::maybe_completer, Signature> {
  // 只向选中的分支转发发起函数和操作参数，调用方在完成后取得该分支的返回值。
  template <typename Initiation, typename RawCompletionToken, typename... Args>
  static auto
  initiate(Initiation&& initiation, RawCompletionToken&& token, Args&&... args)
  {
    // 只有非空时才能解引用上下文，当前线程是否运行 Asio 并不能替代这个判断。
    if (token.y) {
      // 交给现有协程挂起等待，完成处理器恢复协程，等待期间线程可继续执行其他任务。
      return async_result<yield_context, Signature>::initiate(
          std::forward<Initiation>(initiation), token.y.get_yield_context(),
          std::forward<Args>(args)...);
    } else {
      // 有日志上下文且当前为 Asio 线程时，阻塞前按配置触发断言或记录警告。
      maybe_warn_about_blocking(token.dpp);
      // 完成处理器在锁内置位并通知，调用线程按完成标志等待，即使通知先到也能返回。
      return async_result<ceph::async::use_blocked_t, Signature>::initiate(
          std::forward<Initiation>(initiation), ceph::async::use_blocked,
          std::forward<Args>(args)...);
    }
  }
};
} // namespace boost::asio
