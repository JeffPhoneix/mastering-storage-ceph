// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IONOS SE
 *
 * Author: Max Kellermann <max.kellermann@ionos.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_TIMEOUT_H
#define CEPH_MSG_TIMEOUT_H

#include "include/intarith.h" // for div_round_up()

#include <time.h> // for struct timeval

// 将事件中心给出的有限等待时间换算成轮询接口使用的整数毫秒。
/**
 * Convert the given `struct timeval` to milliseconds.
 *
 * This is supposed to be used as timeout parameter to system calls
 * such as poll() and epoll_wait().
 */
constexpr int
timeout_to_milliseconds(const struct timeval &tv) noexcept
{
  /* round up to the next millisecond so we don't wake up too early */
  // 整秒直接换算，剩余微秒向上取整，例如一微秒传给轮询接口的是一毫秒。
  return tv.tv_sec * 1000 + div_round_up(tv.tv_usec, 1000);
}

// 允许调用方用空指针表示没有等待期限。
/**
 * This overload makes the timeout optional; on nullptr, it returns
 * -1.
 */
constexpr int
timeout_to_milliseconds(const struct timeval *tv) noexcept
{
  // 空指针传给轮询接口的是负一，显式零时长则立即检查并返回。
  return tv != nullptr ? timeout_to_milliseconds(*tv) : -1;
}

#endif
