// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Copyright (C) 2017 Red Hat Inc.
 *
 * Author: J. Eric Ivancich <ivancich@redhat.com>
 *
 * This is free software; you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License version
 * 2.1, as published by the Free Software Foundation.  See file
 * COPYING.
 */


#pragma once


#include <unistd.h>
#include <assert.h>
#include <sys/time.h>

#include <limits>
#include <cmath>
#include <chrono>


namespace crimson {
  namespace dmclock {
    // we're using double to represent time, but we could change it by
    // changing the following declarations (and by making sure a min
    // function existed)
    // 调度时间用浮点秒表示，允许在绝对时间上加减不足一秒的成本间隔。
    using Time = double;
    // 零用作初始到达时间，也表示没有设置唤醒时间。
    static const Time TimeZero = 0.0;
    // 挑选下次调度时间时从最大有限值开始，未找到更小值就没有候选。
    static const Time TimeMax = std::numeric_limits<Time>::max();
    // 提供非数值常量，与表示禁用标签的正负极值分开。
    static const double NaN = nan("");


    // 返回系统实时时钟的秒数，供请求到达、调度比较和外层定时等待共用。
    // Linux 将纳秒除以十亿，其他分支将微秒除以百万后加到整秒上。
    // 两条路径只用断言检查取时结果，没有向调度方返回错误码。
    inline Time get_time() {
#if defined(__linux__)
      struct timespec now;
      auto result = clock_gettime(CLOCK_REALTIME, &now);
      (void) result; // reference result in case assert is compiled out
      assert(0 == result);
      return now.tv_sec + (now.tv_nsec / 1.0e9);
#else
      struct timeval now;
      auto result = gettimeofday(&now, NULL);
      (void) result; // reference result in case assert is compiled out
      assert(0 == result);
      return now.tv_sec + (now.tv_usec / 1.0e6);
#endif
    }

    std::string format_time(const Time& time, unsigned modulo = 1000);

    void debugger();

  } // namespace dmclock
} // namespace crimson
