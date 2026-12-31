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

#include <cstdint>

namespace ceph::async {

/// Error handling strategy for concurrent operations.
// 选择子协程抛出异常时向哪些同组任务发送取消请求。
enum class cancel_on_error : uint8_t {
  // 保留其他任务，失败仍可由父协程观察。
  none, //< No spawned coroutines are canceled on failure.
  // 只请求取消提交顺序排在失败项之后的任务。
  after, //< Cancel coroutines spawned after the failed coroutine.
  // 对组内其余在途任务发出取消，完成仍需各自回报。
  all, //< Cancel all spawned coroutines on failure.
};

} // namespace ceph::async
