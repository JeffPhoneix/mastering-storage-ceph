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
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <assert.h>

class DoutPrefixProvider;

/// indicates whether the current thread is in boost::asio::io_context::run(),
/// used to log warnings if synchronous librados calls are made
// 前端停止时也检查此标记，避免在驱动请求的工作线程上同步等待。
extern thread_local bool is_asio_thread;

/// call when an operation will block the calling thread due to an empty
/// optional_yield. a warning is logged when is_asio_thread is true
void maybe_warn_about_blocking(const DoutPrefixProvider* dpp);

/// enables warnings while in scope. these scopes must not be nested
// 临时标记执行异步工作的线程，作用域退出时恢复未标记状态。
struct warn_about_blocking_in_scope {
  // 进入前要求标记为假，避免内层析构清除外层状态。
  warn_about_blocking_in_scope() {
    assert(!is_asio_thread);
    // 只影响当前线程，其他工作线程各自维护标记。
    is_asio_thread = true;
  }
  // 离开异步工作区间时撤销本次标记。
  ~warn_about_blocking_in_scope() {
    is_asio_thread = false;
  }
};
