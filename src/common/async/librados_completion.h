// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <exception>

#include <boost/asio/async_result.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include "include/rados/librados.hpp"

#include "common/error_code.h"

#include "librados/AioCompletionImpl.h"

// Allow librados::AioCompletion to be provided as a completion
// handler. This is only allowed with a signature of
// (int), (boost::system::error_code), (std::exception_ptr), or (). On
// completion the AioCompletion is completed with the error_code
// converted to an int with ceph::from_error_code. Exceptions we can't
// handle any other way are converted to -EIO.
//
// async_result::return_type is void.

namespace ceph::async {

// 通过系统错误类型接收 Asio 完成状态。
namespace bs = boost::system;
// 用 librados 原生完成句柄对接异步令牌。
namespace lr = librados;

namespace detail {

// 把 Asio 的一次完成转换为 librados 的结果发布和回调通知。
struct librados_handler {
  // 保存底层完成对象的额外引用，空指针表示已转移或已释放。
  lr::AioCompletionImpl* pc;

  // 从调用方传入的有效句柄取得底层对象。
  explicit librados_handler(lr::AioCompletion* c) : pc(c->pc) {
    // 单独增持引用，使外层句柄释放后回调仍能访问结果。
    pc->get();
  }
  // 若处理器未被调用就销毁，仍要归还持有的引用。
  ~librados_handler() {
    // 已移走或已完成时跳过释放。
    if (pc) {
      // 由底层加锁减引用，最后一个持有者负责销毁。
      pc->put();
      // 标记本处理器已不持有对象。
      pc = nullptr;
    }
  }

  // 禁止复制单次完成权和对应的引用。
  librados_handler(const librados_handler&) = delete;
  librados_handler& operator =(const librados_handler&) = delete;
  // 移动只转交现有引用，不额外增加计数。
  librados_handler(librados_handler&& rhs) {
    pc = rhs.pc;
    // 源对象析构时不能再次归还引用。
    rhs.pc = nullptr;
  }

  // 将整数结果发布给等待线程，再依次执行两类回调。
  void operator()(int r) {
    // 与读取返回值和检查完成条件的线程共用底层锁。
    pc->lock.lock();
    // 原样保存整数，允许携带成功值或负错误码。
    pc->rval = r;
    // 此时可以观察到操作完成，用户回调可能还未开始。
    pc->complete = true;
    // 在用户代码前解锁，允许回调重入查询完成状态。
    pc->lock.unlock();

    // 取出完成回调及其配套的用户参数。
    auto cb_complete = pc->callback_complete;
    auto cb_complete_arg = pc->callback_complete_arg;
    // 未注册完成回调时直接进入安全回调阶段。
    if (cb_complete)
      // 将底层完成对象传回用户，处理器持有的引用仍有效。
      cb_complete(pc, cb_complete_arg);

    // 第一段回调返回后再读取安全回调及其参数。
    auto cb_safe = pc->callback_safe;
    auto cb_safe_arg = pc->callback_safe_arg;
    // 仅调用已注册的安全回调。
    if (cb_safe)
      // 在同一完成路径上执行，此处没有额外的存储确认步骤。
      cb_safe(pc, cb_safe_arg);

    // 重新加锁发布两类回调都已返回的状态。
    pc->lock.lock();
    // 清空两个函数指针以满足等待回调结束的谓词。
    pc->callback_complete = NULL;
    pc->callback_safe = NULL;
    // 唤醒所有等待线程，让它们持锁复查各自的完成条件。
    pc->cond.notify_all();
    // 减引用并解锁，若这是最后一份引用则对象随即销毁。
    pc->put_unlock();
    // 清空本地指针以免析构重复释放。
    pc = nullptr;
  }

  // 把系统错误码适配成 librados 整数结果。
  void operator()(bs::error_code ec) {
    // 沿用同一套结果发布和引用回收流程。
    (*this)(ceph::from_error_code(ec));
  }

  // 无参数通知按成功处理。
  void operator ()() {
    // 空错误码交给通用转换路径。
    (*this)(bs::error_code{});
  }

  // 接收协程退出时传来的异常指针。
  void operator ()(std::exception_ptr e) {
    // 为异常转换提供描述缓冲，完成句柄只接收整数。
    std::string what;
    // 将空指针或异常映射为整数后执行统一通知。
    (*this)(ceph::from_exception(e, &what));
  }
};
} // namespace detail
} // namespace ceph::async


namespace boost::asio {
// 将无参数完成签名适配为原生完成句柄通知。
template<typename ReturnType>
class async_result<librados::AioCompletion*, ReturnType()> {
public:
  // 实际回调持有底层引用，结果对象无需再保存句柄。
  using completion_handler_type = ceph::async::detail::librados_handler;
  // 构造结果适配器时不等待操作。
  explicit async_result(completion_handler_type&) {};
  // 发起接口没有同步结果值。
  using return_type = void;
  // 直接返回，完成状态由调用方通过句柄读取。
  void get() {
    return;
  }
};

// 支持只回传系统错误码的异步操作。
template<typename ReturnType>
class async_result<librados::AioCompletion*,
		   ReturnType(boost::system::error_code)> {
public:
  // 由处理器的错误码重载负责转换。
  using completion_handler_type = ceph::async::detail::librados_handler;
  // 无需在结果对象内另存错误码。
  explicit async_result(completion_handler_type&) {};
  // 错误通过完成句柄传递。
  using return_type = void;
  // 发起后立即返回，不在此查询错误。
  void get() {
    return;
  }
};

// 对接无结果协程退出时的异常指针签名。
template<typename ReturnType>
class async_result<librados::AioCompletion*,
		   ReturnType(std::exception_ptr)> {
public:
  // 协程结束后由处理器统一发布结果。
  using completion_handler_type = ceph::async::detail::librados_handler;
  // 结果适配器本身不持有协程状态。
  explicit async_result(completion_handler_type&) {};
  // 异常转换后的值留在原生句柄中。
  using return_type = void;
  // 返回时协程可能尚未完成。
  void get() {
    return;
  }
};

// 整数签名可直接沿用 librados 返回值约定。
template<typename ReturnType>
class async_result<librados::AioCompletion*,
		   ReturnType(int)> {
public:
  // 用整数重载接收原始结果。
  using completion_handler_type = ceph::async::detail::librados_handler;
  // 无需额外创建同步结果存储。
  explicit async_result(completion_handler_type&) {};
  // 调用方从完成对象而非发起接口取得整数。
  using return_type = void;
  // 不阻塞等待用户回调。
  void get() {
    return;
  }
};
}
