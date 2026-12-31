// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 */

// Copyright: 2025 Contributors to the Ceph Project
// Based on boost/asio/redirect_error.hpp and
// boost/asio/impl/redirect_error.hpp which are
// Copyright (c) 2003-2024 Christopher M. Kohlhoff (chris at kohlhoff dot com)
//
// Distributed under the Boost Software License, Version 1.0. (See
// accompanying copy at http://www.boost.org/LICENSE_1_0.txt)

#pragma once

#include <type_traits>

#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/default_completion_token.hpp>
#include <boost/asio/disposition.hpp>
#include <boost/asio/handler_continuation_hook.hpp>

/// \file common/async/redirect_error.h
///
/// \brief `redirect_error` that knows about `dispositions`.
///
/// Asio has a very useful concept called a `disposition` that
/// generalizes the notion of an error code. Unfortunately
/// `redirect_error` doesn't know about dispositions, making it less
/// useful.

namespace ceph::async {

/// A @ref completion_token adapter used to specify that an error
/// produced by an asynchronous operation is captured to a specified
/// variable. The variable must be of a `disposition` type.
/**
 * The redirect_error_t class is used to indicate that any disposition produced
 * by an asynchronous operation is captured to a specified variable.
 */
// 将异步完成的首个状态参数写入外部变量，其余结果仍由原令牌接收。
template<typename CompletionToken,
         boost::asio::disposition Disposition>
class redirect_error_t {
public: // Sigh
  // 按值保存原令牌，后续用它生成实际完成处理器。
  CompletionToken token;
  // 借用调用方的错误存储，必须有效到完成处理器写回为止。
  Disposition& disposition;

  // 转发令牌并绑定同一个外部状态变量。
  template<typename CT>
  redirect_error_t(CT&& token, Disposition& disposition)
    : token(std::forward<CT>(token)), disposition(disposition) {}
};

/// A function object type that adapts a @ref completion_token to capture
/// disposition values to a variable.
/**
 * May also be used directly as a completion token, in which case it adapts the
 * asynchronous operation's default completion token (or boost::asio::deferred
 * if no default is available).
 */
// 先指定错误接收位置，允许稍后再选择完成令牌。
template<boost::asio::disposition Disposition>
class partial_redirect_error {
public:
  // 即使延迟发起也不复制调用方的状态变量。
  Disposition& disposition;

  /// Constructor that specifies the variable used to capture disposition values.
  // 构造时只记录引用，不预先清空旧错误。
  explicit partial_redirect_error(Disposition& disposition)
    : disposition(disposition) {}

  /// Adapt a @ref completion_token to specify that the completion handler
  /// should capture disposition values to a variable.
  // 补上令牌后得到完整的错误重定向适配器。
  template<typename CompletionToken>
  [[nodiscard]] constexpr inline auto
  operator ()(CompletionToken&& token) const {
    // 去掉令牌的引用限定后保存它，状态仍通过引用回写。
    return redirect_error_t<std::decay_t<CompletionToken>, Disposition>{
      std::forward<CompletionToken>(token), disposition};
  }
};

/// Create a partial completion token adapter that captures disposition values
/// to a variable.
// 单参数入口允许使用发起操作的默认完成令牌。
template<boost::asio::disposition Disposition>
[[nodiscard]] inline auto redirect_error(Disposition& d)
{
  // 返回尚未指定内层令牌的适配器。
  return partial_redirect_error<std::decay_t<Disposition>>{d};
}

/// Adapt a @ref completion_token to capture disposition values to a variable.
// 双参数入口同时指定结果消费方式和错误接收位置。
template<typename CompletionToken, boost::asio::disposition Disposition>
[[nodiscard]] inline auto redirect_error(CompletionToken&& token,
                                         Disposition& d)
{
  // 按值收纳转发的令牌，并将 d 保持为外部引用。
  return redirect_error_t<std::decay_t<CompletionToken>,
                          std::decay_t<Disposition>>{
    std::forward<CompletionToken>(token), d};
}

namespace detail {
// 在操作完成时分离状态与普通结果。
template<typename Handler, boost::asio::disposition Disposition>
class redirect_error_handler {
public:
  // 指向调用者希望读取的状态，正常完成也会覆盖旧值。
  Disposition& disposition;
  // Essentially a call-once function, invoked as an rvalue.
  // 持有接收剩余参数的最终处理器。
  Handler handler;

  // 调用结果经处理器传递，包装自身无返回值。
  using result_type = void;
  // 从完整令牌包装中取得错误引用并移动内层令牌。
  template<typename CompletionToken>
  redirect_error_handler(
    redirect_error_t<std::decay_t<CompletionToken>,
                     std::decay_t<Disposition>> re)
    : disposition(re.disposition), handler(std::move(re.token)) {}

  // 发起包装已生成处理器时直接接管它。
  template<typename RedirectedHandler>
  redirect_error_handler(Disposition &disposition, RedirectedHandler&& handler)
    // 绑定调用者的变量，保留完成时的写回目标。
    : disposition(disposition),
      // 转发处理器以支持只能移动的对象。
      handler(std::forward<RedirectedHandler>(handler)) {}


  // 零参数通知没有可写回的状态，保持外部变量原值。
  void operator ()() {
    // 直接交付一次空完成。
    std::move(handler)();
  }

  // 首参去除引用和限定后与目标状态类型不同时走普通参数路径。
  template<typename Arg0, typename ...Args>
  std::enable_if_t<!std::is_same_v<std::decay_t<Arg0>,
				   Disposition>>
  operator ()(Arg0&& arg0, Args ...args) {
    // 保留首参并转交后续参数，不改写错误接收位置。
    std::move(handler)(std::forward<Arg0>(arg0), std::forward<Args>(args)...);
  }

  // 首参匹配指定状态类型时才由本层消费。
  template<typename... Args>
  void operator ()(const Disposition& d, Args&& ...args) {
    // 在内层处理器唤醒等待者之前写回成功或失败状态。
    disposition = d;
    // 只传剩余结果，使内层令牌不再按首个状态参数抛错。
    std::move(handler)(std::forward<Args>(args)...);
  }
};

// 让 Asio 依据内层处理器判断是否为延续工作。
template<boost::asio::disposition Disposition, typename Handler>
inline bool asio_handler_is_continuation(
  redirect_error_handler<Disposition, Handler>* this_handler)
{
  using boost::asio::asio_handler_is_continuation;
  // 转交查询以保留处理器自定义的延续语义。
  return asio_handler_is_continuation(&this_handler->handler);
}

// 默认保留没有匹配状态前缀的完成签名。
template<typename Signature>
struct redirect_error_signature
{
  using type = Signature;
};

// 去掉按值传入的首个状态，剩余参数决定内层结果类型。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...)>
{
  typedef R type(Args...);
};

// 常量引用形式的状态同样从内层签名剥离。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...)>
{
  typedef R type(Args...);
};

// 剥离值状态并保留左值调用限定。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...) &>
{
  typedef R type(Args...) &;
};

// 移除常量引用状态，内层仍按左值方式调用。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...) &>
{
  typedef R type(Args...) &;
};

// 按值状态移出后保留一次性右值调用限定。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...) &&>
{
  typedef R type(Args...) &&;
};

// 常量引用状态不影响原签名的右值限定。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...) &&>
{
  typedef R type(Args...) &&;
};

// 此特化将未指定引用限定的无抛出签名映射为左值限定。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...) noexcept>
{
  typedef R type(Args...) & noexcept;
};

// 常量引用状态的无抛出签名也显式产生左值限定。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...) noexcept>
{
  typedef R type(Args...) & noexcept;
};

// 去掉值状态并保留左值限定和无抛出约束。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...) & noexcept>
{
  typedef R type(Args...) & noexcept;
};

// 左值无抛出签名只移除开头的常量引用状态。
template <typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...) & noexcept>
{
  typedef R type(Args...) & noexcept;
};

// 去掉按值状态，继续要求右值调用且不抛出。
template<typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(Disposition, Args...) && noexcept>
{
  typedef R type(Args...) && noexcept;
};

// 剥离常量引用状态后保留右值和无抛出限定。
template <typename R, boost::asio::disposition Disposition, typename... Args>
struct redirect_error_signature<R(const Disposition&, Args...) && noexcept>
{
  typedef R type(Args...) && noexcept;
};

// 类类型发起器作为基类保存，包装层可沿用其成员和关联属性。
template<typename Initiation, typename = void>
class initiation_base : public Initiation
{
public:
  // 用原发起对象构造基类部分。
  template<typename I>
  explicit initiation_base(I&& initiation)
    : Initiation(std::forward<I>(initiation)) {}
};

// 非类发起器不能作为基类，改为成员存储。
template<typename Initiation>
class initiation_base<Initiation,
		      std::enable_if_t<!std::is_class_v<Initiation>>>
{
public:
  // 转发初始化可调用成员。
  template<typename I>
  explicit initiation_base(I&& initiation)
    : initiation(std::forward<I>(initiation)) {}

  // 让成员形式的发起器也能以函数调用语法使用。
  template<typename... Args>
  void operator()(Args&&... args) const
  {
    // 将处理器和业务参数一并交给原始调用目标。
    initiation(std::forward<Args>(args)...);
  }

private:
  // 保存非类调用目标，例如函数指针。
  Initiation initiation;
};
} // namespace detail
} // namespace ceph::async

namespace boost::asio {

// 以内层令牌和调整后的完成签名决定异步接口的返回类型。
template<boost::asio::disposition Disposition, typename CompletionToken,
	 typename Signature>
struct async_result<::ceph::async::redirect_error_t<CompletionToken,
						    Disposition>, Signature>
  : async_result<CompletionToken,
		 typename ::ceph::async::detail::redirect_error_signature<
		   Signature>::type>
{
  // 包装发起过程，使底层操作仍收到能接收完整参数的处理器。
  template<typename Initiation>
    struct init_wrapper : ::ceph::async::detail::initiation_base<Initiation>
  {
    // 复用基类构造入口以保存原发起对象。
    using ::ceph::async::detail::initiation_base<Initiation>::initiation_base;

    // 一次性发起时将原类发起器作为右值调用。
    template<typename Handler, typename... Args>
    void operator ()(Handler&& handler, Disposition* d, Args&&... args) &&
    {
      // 恢复原始发起器的调用方式。
      static_cast<Initiation&&>(*this)(
	// 用外部状态引用包装已按精简签名生成的处理器。
	::ceph::async::detail::redirect_error_handler<
	decay_t<Handler>, Disposition>(
	  *d, std::forward<Handler>(handler)),
	// 仅向原发起器继续传递业务实参。
	std::forward<Args>(args)...);
    }

    // 常量左值发起路径不移走原发起器。
    template<typename Handler, typename... Args>
    void operator ()(Handler&& handler, Disposition* d, Args&&... args) const &
    {
      // 以常量引用调用原类发起器。
      static_cast<const Initiation&>(*this)(
	// 仍通过同一写回位置分离状态参数。
	::ceph::async::detail::redirect_error_handler<
	decay_t<Handler>, Disposition>(
	  *d, std::forward<Handler>(handler)),
	// 保持其他发起参数的值类别。
	std::forward<Args>(args)...);
    }
  };

  // 把外层令牌拆成内层令牌和状态地址后再次发起。
  template<typename Initiation, typename RawCompletionToken, typename... Args>
  static auto initiate(Initiation&& initiation,
		       RawCompletionToken&& token, Args&&... args)
  {
    // 让内层令牌负责决定同步等待、协程挂起或回调方式。
    return async_initiate<
      std::conditional_t<
        // 根据外层令牌是否为常量选择内层令牌限定。
        std::is_const_v<remove_reference_t<RawCompletionToken>>,
          const CompletionToken, CompletionToken>,
      // 先调整完成签名，再让内层令牌推导返回值。
      typename ::ceph::async::detail::redirect_error_signature<Signature>::type>(
	// 包装实际发起器，等内层处理器生成后再接回状态参数。
	init_wrapper<std::decay_t<Initiation>>(
	  std::forward<Initiation>(initiation)),
	// 传递外部变量地址，避免延迟发起时只修改状态副本。
	token.token, &token.disposition, std::forward<Args>(args)...);
  }
};

// 让写回包装沿用原处理器的执行器、分配器和取消槽。
template<template<typename, typename> class Associator, typename Handler,
	 typename DefaultCandidate, typename Disposition>
struct associator<Associator,
		  ::ceph::async::detail::redirect_error_handler<Handler,
								Disposition>,
		  DefaultCandidate>
  : Associator<Handler, DefaultCandidate>
{
  // 无候选值时直接查询内层处理器。
  static auto get(const ::ceph::async::detail::redirect_error_handler<
		  Handler, Disposition>& h) noexcept
  {
    return Associator<Handler, DefaultCandidate>::get(h.handler);
  }

  // 有显式后备值时将其传入内层查询。
  static auto get(const ::ceph::async::detail::redirect_error_handler<
		    Handler, Disposition>& h,
		  const DefaultCandidate& c) noexcept
  {
    return Associator<Handler, DefaultCandidate>::get(h.handler, c);
  }
};

// 仅指定错误变量时按发起器的关联执行器补齐默认令牌。
template<boost::asio::disposition Disposition, typename... Signatures>
struct async_result<::ceph::async::partial_redirect_error<Disposition>,
		     Signatures...>
{
  // 保留原始完成签名，让补齐后的适配器负责消去状态参数。
  template <typename Initiation, typename RawCompletionToken, typename... Args>
    static auto initiate(Initiation&& initiation,
			 RawCompletionToken&& token, Args&&... args)
  {
    // 使用完整令牌重新进入异步发起流程。
    return async_initiate<Signatures...>(
      std::forward<Initiation>(initiation),
      // 组合默认令牌和调用者给出的状态类型。
      ::ceph::async::redirect_error_t<
      default_completion_token_t<associated_executor_t<Initiation>>,
      Disposition>(
	// 从原发起器关联的执行器取得默认完成方式。
	default_completion_token_t<associated_executor_t<Initiation>>{},
	// 沿用原来的状态引用并继续转交业务参数。
	token.disposition), std::forward<Args>(args)...);
  }
};
} // namespace boost::asio
