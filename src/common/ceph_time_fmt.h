// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#pragma once

#include <type_traits>
#include <time.h>

#include <fmt/chrono.h>

#include "ceph_time.h"



// concept helpers for the formatters:

// 非稳态时间点走日历转换，排除已有专用格式器的系统时钟及启用时的 UTC 时钟。
template <typename TimeP>
concept UnsteadyTimepoint =
    !TimeP::clock::is_steady &&
    !std::same_as<typename TimeP::clock, std::chrono::system_clock>
#if FMT_USE_UTC_TIME
    && !std::same_as<typename TimeP::clock, std::chrono::utc_clock>
#endif // FMT_USE_UTC_TIME
    ;

// 稳态时钟只需要提供相对自身纪元的时长。
template <typename TimeP>
concept SteadyTimepoint = TimeP::clock::is_steady;

namespace fmt {
// 墙钟格式器把绝对时刻拆为本地日历、秒内微秒和时区偏移。
template <UnsteadyTimepoint T>
struct formatter<T> {
  // 不消费自定义格式选项，调用处使用默认占位符。
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  // 直接写入调用方的输出迭代器，返回写入后的游标。
  template <typename FormatContext>
  auto format(const T& t, FormatContext& ctx) const
  {
    using namespace std::literals;
    std::tm bdt;
    // 整秒交给日历函数，亚秒部分另从原时间点取出。
    time_t tt = T::clock::to_time_t(t);
    // C++26 supposedly has `std::localtime_r` in `<ctime>` but our
    // libstdc++ doesn't.
    // 将本地时间写入本次调用自己的结构，避免共用静态结果。
    localtime_r(&tt, &bdt);
    // 秒内余数截到微秒，低于微秒的部分不会出现在文本中。
    auto us = duration_cast<std::chrono::microseconds>(t.time_since_epoch() % 1s);
    // 小数部分固定六位，末尾附本地时区相对 UTC 的偏移。
    return fmt::format_to(ctx.out(), "{:%FT%T}.{:06}{:%z}", bdt, us.count(), bdt);
  }
};

// 单调时间点缺少日历含义，只输出相对本机计时原点的秒数。
template <SteadyTimepoint T>
struct formatter<T> {
  // 此路径同样不解析额外格式选项。
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  // 将本地计时偏移换为浮点秒后附上单位。
  template <typename FormatContext>
  auto format(const T& t, FormatContext& ctx) const
  {
    // 直接追加到目标缓冲，避免将本机时间点误表示为日期。
    return fmt::format_to(
	ctx.out(), "{}s",
	std::chrono::duration<double>(t.time_since_epoch()).count());
  }
};
}  // namespace fmt
