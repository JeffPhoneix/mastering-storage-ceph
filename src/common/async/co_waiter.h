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

#include <exception>
#include <optional>
#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/append.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/execution/executor.hpp>
#include <boost/asio/use_awaitable.hpp>
#include "include/ceph_assert.h"

namespace ceph::async {

/// Captures an awaitable handler for deferred completion or cancellation.
// 为一个等待中的协程保存恢复入口，登记、完成和取消须由外部串行化。
template <typename Ret, boost::asio::execution::executor Executor>
class co_waiter {
  // 异常指针决定等待端抛错还是取得返回值。
  using signature = void(std::exception_ptr, Ret);
  // 选择与目标执行器匹配的协程令牌。
  using token_type = boost::asio::use_awaitable_t<Executor>;
  // 从完成签名推导能够恢复协程的具体处理器。
  using handler_type = typename boost::asio::async_result<
      token_type, signature>::handler_type;
  // 空槽表示没有已登记的等待者，不缓存提前到达的结果。
  std::optional<handler_type> handler;

  // 将上游取消槽的信号转成等待失败。
  struct op_cancellation {
    // 借用等待对象，槽中的回调不能越过对象有效期。
    co_waiter* self;
    // 在安装取消处理器时绑定本次等待。
    op_cancellation(co_waiter* self) : self(self) {}
    // 接收等待协程传来的取消类型。
    void operator()(boost::asio::cancellation_type_t type) {
      // 忽略空信号，其余类型都走同一中止路径。
      if (type != boost::asio::cancellation_type::none) {
        // 由等待对象检查槽中是否仍有处理器。
        self->cancel();
      }
    }
  };
 public:
  // 初始为空，首次等待时才取得处理器。
  co_waiter() = default;

  // 销毁仍在等待的对象时断开指回自身的取消回调。
  ~co_waiter() {
    // Clear the cancellation slot to prevent use-after-scope
    // 只有槽中仍保存处理器时才能查询关联取消槽。
    if (handler) {
      // 通过等待者取得上游取消连接。
      auto slot = boost::asio::get_associated_cancellation_slot(*handler);
      // 跳过未连接到信号源的槽。
      if (slot.is_connected()) {
        // 移除持有裸指针的回调，避免之后访问已销毁对象。
        slot.clear();
      }
    }
  }

  // copy and move are disabled because the cancellation handler captures 'this'
  // 取消回调记录了对象地址，禁止复制等待状态。
  co_waiter(const co_waiter&) = delete;
  co_waiter& operator=(const co_waiter&) = delete;

  /// Returns true if there's a handler awaiting completion.
  // 只检查是否已经登记，不代表完成回调是否运行完毕。
  bool waiting() const { return handler.has_value(); }

  /// Returns an awaitable that blocks until complete() or cancel().
  // 返回等待操作，实际发起时才会把恢复入口放入槽中。
  boost::asio::awaitable<Ret, Executor> get()
  {
    // 不允许覆盖已经挂起的等待者。
    ceph_assert(!handler);
    token_type token;
    // 让 Asio 依据令牌创建带返回值的协程处理器。
    return boost::asio::async_initiate<token_type, signature>(
        [this] (handler_type h) {
          // 从实际处理器查询本次等待的取消槽。
          auto slot = boost::asio::get_associated_cancellation_slot(h);
          // 仅在存在上游连接时安装回调。
          if (slot.is_connected()) {
            // 任一有效取消信号都将转给当前等待对象。
            slot.template emplace<op_cancellation>(this);
          }
          // 保存恢复入口供完成方一次性取走。
          handler.emplace(std::move(h));
        }, token);
  }

  /// Schedule the completion handler with the given arguments.
  // 向唯一等待者交付异常或结果。
  void complete(std::exception_ptr eptr, Ret value)
  {
    // 正常完成必须对应已经发起的等待。
    ceph_assert(handler);
    // 将异常和结果绑定到移出的处理器上。
    auto h = boost::asio::append(std::move(*handler), eptr, std::move(value));
    // 分派前清空槽，允许同步恢复的协程立即开始下一次等待。
    handler.reset();
    // 交由关联执行器恢复，可能在此处内联执行。
    boost::asio::dispatch(std::move(h));
  }

  /// Cancel the coroutine with an operation_aborted exception.
  // 把尚未完成的等待转换为操作中止异常。
  void cancel()
  {
    // 已被完成路径取走时无需再次通知。
    if (handler) {
      // 构造等待端能够重抛的系统异常。
      auto eptr = std::make_exception_ptr(
          boost::system::system_error(
              boost::asio::error::operation_aborted));
      // 失败仍需匹配带值签名，默认值仅作占位。
      complete(eptr, Ret{});
    }
  }

  /// Destroy the completion handler.
  // 上下文关闭时直接销毁恢复入口，不再分派取消异常。
  void shutdown()
  {
    // 释放挂起协程所持资源。
    handler.reset();
  }
};

// specialization for Ret=void
// 无返回值等待只传递异常状态，同样只容纳一个等待者。
template <boost::asio::execution::executor Executor>
class co_waiter<void, Executor> {
  // 空异常指针表示成功恢复。
  using signature = void(std::exception_ptr);
  // 让等待协程沿用指定执行器类型。
  using token_type = boost::asio::use_awaitable_t<Executor>;
  // 由单参数完成签名选出恢复处理器。
  using handler_type = typename boost::asio::async_result<
      token_type, signature>::handler_type;
  // 保存挂起协程，复位后允许下一次登记。
  std::optional<handler_type> handler;

  // 将上游取消请求接入无结果等待。
  struct op_cancellation {
    // 保存等待对象地址，供信号到来时查询当前槽。
    co_waiter* self;
    // 将取消回调关联到本次登记的对象。
    op_cancellation(co_waiter* self) : self(self) {}
    // 接收上游发出的取消信号。
    void operator()(boost::asio::cancellation_type_t type) {
      // 空取消类型不应打断等待。
      if (type != boost::asio::cancellation_type::none) {
        // 将有效信号转换为一次异常完成。
        self->cancel();
      }
    }
  };
 public:
  // 构造时尚未绑定协程。
  co_waiter() = default;

  // 析构时清理仍指向本对象的取消连接。
  ~co_waiter() {
    // Clear the cancellation slot to prevent use-after-scope
    // 仅处理尚未移交的恢复入口。
    if (handler) {
      // 取得等待处理器关联的取消槽。
      auto slot = boost::asio::get_associated_cancellation_slot(*handler);
      // 只清理已经连接的槽。
      if (slot.is_connected()) {
        // 避免后续信号再通过裸指针访问本对象。
        slot.clear();
      }
    }
  }

  // copy and move are disabled because the cancellation handler captures 'this'
  // 禁止复制保存中的协程恢复权。
  co_waiter(const co_waiter&) = delete;
  co_waiter& operator=(const co_waiter&) = delete;

  /// Returns true if there's a handler awaiting completion.
  // 供任务组在达到完成计数时判断是否需要唤醒父协程。
  bool waiting() const { return handler.has_value(); }

  /// Returns an awaitable that blocks until complete() or cancel().
  // 返回空结果等待操作，供任务组等待全部完成或限流器等待空位。
  boost::asio::awaitable<void, Executor> get()
  {
    // 防止已有等待者被新登记覆盖。
    ceph_assert(!handler);
    token_type token;
    // 由令牌生成可接收异常指针的恢复入口。
    return boost::asio::async_initiate<token_type, signature>(
        [this] (handler_type h) {
          // 查询父协程传下的取消槽。
          auto slot = boost::asio::get_associated_cancellation_slot(h);
          // 无上游连接时只登记完成处理器。
          if (slot.is_connected()) {
            // 安装将信号转交本对象的回调。
            slot.template emplace<op_cancellation>(this);
          }
          // 移入处理器后完成方才可通过 waiting 看到等待者。
          handler.emplace(std::move(h));
        }, token);
  }

  /// Schedule the completion handler with the given arguments.
  // 用异常指针恢复父协程，空指针表示正常唤醒。
  void complete(std::exception_ptr eptr)
  {
    // 必须先有等待者才能完成。
    ceph_assert(handler);
    // 将异常绑定为恢复处理器的唯一参数。
    auto h = boost::asio::append(std::move(*handler), eptr);
    // 先撤销登记，防止内联恢复时误认为仍有等待者。
    handler.reset();
    // 按关联执行器分派已经绑定的通知。
    boost::asio::dispatch(std::move(h));
  }

  /// Cancel the coroutine with an operation_aborted exception.
  // 用异常唤醒尚未被取走的等待者。
  void cancel()
  {
    // 重复取消空槽不会重复恢复协程。
    if (handler) {
      // 将操作中止编码为可重抛的异常指针。
      auto eptr = std::make_exception_ptr(
          boost::system::system_error(
              boost::asio::error::operation_aborted));
      // 复用正常完成的清槽和分派顺序。
      complete(eptr);
    }
  }

  /// Destroy the completion handler.
  // 上下文关闭时放弃等待，不向已关闭的执行器提交新任务。
  void shutdown()
  {
    // 销毁处理器以解除它对协程状态的持有。
    handler.reset();
  }
};

} // namespace ceph::async
