// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CLOCK_H
#define CEPH_CLOCK_H

#include "include/utime.h"

#include <time.h>

// 读取墙上时间，适合时间戳，校时可能使相邻读数倒退。
static inline utime_t ceph_clock_now()
{
// Linux 取实时时钟的秒和纳秒，其他平台从微秒精度的时间值转换。
#if defined(__linux__)
  struct timespec tp;
  clock_gettime(CLOCK_REALTIME, &tp);
  utime_t n(tp);
#else
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  utime_t n(&tv);
#endif
  // 两条路径都返回按秒和纳秒表示的时间。
  return n;
}

// 计算间隔时应使用同一时钟来源的两个采样值。
static inline utime_t mono_clock_now()
{
// Linux 使用单调时钟，其他平台回退到墙上时间，仍可能受校时影响。
#if defined(__linux__)
  struct timespec tp;
  clock_gettime(CLOCK_MONOTONIC, &tp);
  utime_t n(tp);
#else
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  utime_t n(&tv);
#endif
  // 统一返回类型并不意味着两种实现具有相同的时间原点。
  return n;
}

#endif
