// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

/// \file common/async/async_call.h
///
/// \brief Wait for functions to run on arbitrary executors

#include <concepts>
#include <type_traits>

#include <boost/asio/compose.hpp>
#include <boost/asio/defer.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>

namespace ceph::async {
/// \brief Dispatch a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 在指定执行器上求值，再向完成令牌关联的执行器交付返回值。
template<std::invocable<> F,
	 boost::asio::completion_token_for<
	   void(std::invoke_result_t<F>)> CompletionToken,
	 typename ...IOE>
auto async_dispatch(boost::asio::execution::executor auto executor,
		    F&& f, CompletionToken&& token, IOE&& ...ioe)
{
  namespace asio = boost::asio;
  // 用函数返回类型确定完成签名，令牌决定调用方如何取得结果。
  return asio::async_compose<CompletionToken, void(std::invoke_result_t<F>)>(
      // 将函数移进组合操作，引用捕获的对象仍须由调用方保活。
      [executor, f = std::move(f)](auto &self) mutable {
	// 先复制执行器，避免移动 self 时一并移走后续调度所需的成员。
	auto ex = executor;
	// 目标执行器允许时可在当前调用栈直接执行函数。
	asio::dispatch(ex, [f = std::move(f),
			    self = std::move(self)]() mutable {
	  // 例如日志代际初始化在 strand 内构造写操作，实际提交由等待方继续执行。
	  auto r = std::invoke(f);
	  // 移走组合状态之前先取出完成端执行器。
	  auto ex2 = self.get_executor();
	  // 将结果和唯一的完成状态一起转交，两个执行器相同时可能不经排队。
	  asio::dispatch(ex2, [r = std::move(r),
			       self = std::move(self)]() mutable {
	    // 到这里才把函数结果交给最终处理器。
	    self.complete(std::move(r));
	  });
        });
      },
      // 将目标执行器和额外的 I/O 对象或执行器纳入组合操作的工作跟踪。
      token, executor, std::forward<IOE>(ioe)...);
}

/// \brief Dispatch a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 无返回值的函数只需通知等待方其调用已结束。
template<std::invocable<> F,
	 boost::asio::completion_token_for<void()> CompletionToken,
	 typename ...IOE>
auto async_dispatch(boost::asio::execution::executor auto executor,
		    F&& f, CompletionToken&& token, IOE&& ...ioe)
  requires std::is_void_v<std::invoke_result_t<F>>
{
  namespace asio = boost::asio;
  // 空参数完成签名让等待方无需接收占位值。
  return asio::async_compose<
    CompletionToken, void()>(
      // 组合状态持有待执行的函数和目标执行器。
      [executor, f = std::move(f)] (auto& self) mutable {
	// 在转移组合状态前保留调度入口。
	auto ex = executor;
	// 允许已处于目标 strand 的调用直接更新受保护状态。
	asio::dispatch(ex, [f = std::move(f),
			    self = std::move(self)]() mutable {
	  // 函数正常返回后才安排完成，这里没有将异常转换为错误码。
	  std::invoke(f);
	  // 从令牌生成的处理器取得恢复位置。
	  auto ex2 = self.get_executor();
	  // 返回完成端时仍允许内联执行。
	  asio::dispatch(ex2, [self = std::move(self)]() mutable {
	    // 恢复等待方时不附带结果。
	    self.complete();
	  });
	});
      }, token, executor, std::forward<IOE>(ioe)...);
}

/// \brief Post a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 把有返回值的调用排到目标执行器上，再按令牌约定交还结果。
template<std::invocable<> F,
	 boost::asio::completion_token_for<
	   void(std::invoke_result_t<F>)> CompletionToken,
	 typename ...IOE>
auto async_post(boost::asio::execution::executor auto executor,
		F&& f, CompletionToken&& token, IOE&& ...ioe)
{
  namespace asio = boost::asio;
  // 组合操作跟踪执行器上的工作，直到完成或状态被销毁。
  return asio::async_compose<
    CompletionToken,
    void(std::invoke_result_t<F>)>(
      // 移入函数使排队任务可在发起调用返回后继续持有它。
      [executor, f = std::move(f)] (auto& self) mutable {
	// 单独保存执行器，避免依赖移动后组合对象的内容。
	auto ex = executor;
	// 即使当前已在目标执行器上，发起线程也不会在 post 内直接调用函数。
	asio::post(ex, [f = std::move(f), self = std::move(self)]() mutable {
	  // 在出队执行时生成结果，排队成功时还没有该值。
	  auto r = std::invoke(f);
	  // 先查询完成端再移走 self。
	  auto ex2 = self.get_executor();
	  // 回程使用 dispatch，首次投递的排队约束不延伸到这一步。
	  asio::dispatch(ex2, [self = std::move(self),
			       r = std::move(r)]() mutable {
	    // 将暂存值移交最终处理器。
	    self.complete(std::move(r));
	  });
	});
      }, token, executor, std::forward<IOE>(ioe)...);
}

/// \brief Post a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 无结果任务也通过 post 隔开发起栈与函数执行。
template<std::invocable<> F,
	 boost::asio::completion_token_for<void()> CompletionToken,
	 typename ...IOE>
auto async_post(boost::asio::execution::executor auto executor,
		F&& f, CompletionToken&& token, IOE&& ...ioe)
  requires std::is_void_v<std::invoke_result_t<F>>
{
  namespace asio = boost::asio;
  // 令牌接收一次无参数完成通知。
  return asio::async_compose<
    CompletionToken, void()>(
      // 把函数留存在组合状态中直到发起投递。
      [executor, f = std::move(f)] (auto& self) mutable {
	// 复制目标执行器以便同时移动 self。
	auto ex = executor;
	// 排队闭包接管函数与完成状态。
	asio::post(ex, [f = std::move(f), self = std::move(self)]() mutable {
	  // 只有函数正常结束才继续通知。
	  std::invoke(f);
	  // 恢复位置由完成处理器关联的执行器决定。
	  auto ex2 = self.get_executor();
	  // 同一执行器允许就地交付空结果。
	  asio::dispatch(ex2, [self = std::move(self)]() mutable {
	    // 结束组合操作并调用完成处理器。
	    self.complete();
	  });
	});
      }, token, executor, std::forward<IOE>(ioe)...);
}

/// \brief Defer a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 把求值任务作为后续工作延迟提交并返回计算结果。
template<std::invocable<> F,
	 boost::asio::completion_token_for<
	   void(std::invoke_result_t<F>)> CompletionToken,
	 typename ...IOE>
auto async_defer(boost::asio::execution::executor auto executor,
		 F&& f, CompletionToken&& token, IOE&& ...ioe)
{
  namespace asio = boost::asio;
  // 将函数结果类型映射为令牌要接收的单个参数。
  return asio::async_compose<
    CompletionToken,
    void(std::invoke_result_t<F>)>(
      // 保存可移动的函数供延迟任务接管。
      [executor, f = std::move(f)] (auto& self) mutable {
	// 在移动组合状态前取出提交目标。
	auto ex = executor;
	// defer 向执行器提示这是当前工作的延续，具体排队顺序由执行器决定。
	asio::defer(ex, [f = std::move(f), self = std::move(self)]() mutable {
	  // 在延迟任务中求值，结果须保留到完成端接手。
	  auto r = std::invoke(f);
	  // 获取回程执行器后才可移动 self。
	  auto ex2 = self.get_executor();
	  // 回程可直接执行，也可把结果连同状态排队。
	  asio::dispatch(ex2, [r = std::move(r),
			       self = std::move(self)]() mutable {
	    // 消费结果并结束工作跟踪。
	    self.complete(std::move(r));
	  });
	});
      }, token, executor, std::forward<IOE>(ioe)...);
}

/// \brief Defer a function on another executor and wait for it to
/// finish
///
/// Useful with strands and similar
///
/// \param executor The executor on which to call the function
/// \param f The function to call
/// \param token Boost.Asio completion token
/// \param ioe Parameter pack of executors and I/O Objects to keep live
///
/// \return The return value of `f` in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 延迟执行无返回值函数，等待方只观察完成通知。
template<std::invocable<> F,
	 boost::asio::completion_token_for<void()> CompletionToken,
	 typename ...IOE>
auto async_defer(boost::asio::execution::executor auto executor, F&& f,
		 CompletionToken&& token, IOE&& ...ioe)
  requires std::is_void_v<std::invoke_result_t<F>>
{
  namespace asio = boost::asio;
  // 额外执行器随空结果组合操作一起跟踪。
  return asio::async_compose<
    CompletionToken, void()>(
      // 函数由组合对象持有，发起后再转入任务。
      [executor, f = std::move(f)] (auto& self) mutable {
	// 保留执行器副本以免访问移走的捕获。
	auto ex = executor;
	// 按延续工作提交，避免在 defer 的调用栈内直接求值。
	asio::defer(ex, [f = std::move(f), self = std::move(self)]() mutable {
	  // 函数的副作用先于成功通知。
	  std::invoke(f);
	  // 在转交状态前确定等待方的恢复执行器。
	  auto ex2 = self.get_executor();
	  // 这里只调度完成通知，不再执行原函数。
	  asio::dispatch(ex2, [self = std::move(self)]() mutable {
	    // 以空参数恢复等待方。
	    self.complete();
	  });
	});
      }, token, executor, std::forward<IOE>(ioe)...);
}
}
