// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <boost/range/begin.hpp>
#include <boost/range/end.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>

#include "acconfig.h"

/// optional-like wrapper for a boost::asio::yield_context. operations that take
/// an optional_yield argument will, when passed a non-empty yield context,
/// suspend this coroutine instead of the blocking the thread of execution
// 调用方用同一参数选择协程等待或同步等待，具体分支由接收方实现。
class optional_yield {
  // 只借用上下文地址，复制包装对象不会延长原协程上下文的寿命。
  boost::asio::yield_context *y = nullptr;
 public:
  /// construct with a valid io and yield_context
  // 绑定现有协程的上下文，后续异步调用可借它挂起当前协程。
  optional_yield(boost::asio::yield_context& y) noexcept : y(&y) {}

  /// type tag to construct an empty object
  // 用专门的空标记区分没有协程上下文的调用。
  struct empty_t {};
  // 保留空指针初值，让接收方选择无需挂起协程的路径。
  optional_yield(empty_t) noexcept {}

  /// implicit conversion to bool, returns true if non-empty
  // 只判断是否绑定了上下文，不表示异步操作已经完成。
  operator bool() const noexcept { return y; }

  /// return a reference to the yield_context. only valid if non-empty
  // 直接解引用借来的指针，调用方须先判非空并保证上下文仍有效。
  boost::asio::yield_context& get_yield_context() const noexcept { return *y; }
};

// type tag object to construct an empty optional_yield
// 同步调用点可传入此标记构造空包装对象。
static constexpr optional_yield::empty_t null_yield{};
