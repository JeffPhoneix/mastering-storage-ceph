// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
/**
 * \file fmtlib formatter for utime_t
 */
#include <fmt/chrono.h>
#include <fmt/format.h>

#include "include/utime.h"

// 为 fmt 提供时间格式，按秒数大小选择时长或本地日历表示。
template <>
struct fmt::formatter<utime_t> {
  // 只消费可选的短格式标记，返回首个未消费的位置。
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    auto it = ctx.begin();
    // 先检查范围再读取字符，遇到小写 s 才切换格式。
    if (it != ctx.end() && *it == 's') {
      short_format = true;
      ++it;
    }
    return it;
  }

  // 将文本直接写入调用方提供的输出迭代器并返回新位置。
  template <typename FormatContext>
  auto format(const utime_t& utime, FormatContext& ctx) const
  {
    // 不足十个三百六十五天的值统一显示秒和六位微秒，短格式在此不生效。
    if (utime.sec() < ((time_t)(60 * 60 * 24 * 365 * 10))) {
      // raw seconds.  this looks like a relative time.
      return fmt::format_to(ctx.out(), "{}.{:06}", (long)utime.sec(),
			    utime.usec());
    }

    // this looks like an absolute time.
    // conform to http://en.wikipedia.org/wiki/ISO_8601
    // (unless short_format is set)
    // 只用整秒展开本地日历，小数部分仍从原对象读取。
    std::time_t time = utime.sec();
    std::tm aslocal;
    // 系统无法表示该本地时间时抛出格式异常，避免使用无效日历。
    if (!localtime_r(&time, &aslocal)) {
      throw fmt::format_error("time_t value out of range");
    }
    // 短格式将微秒截为三位毫秒并省去时区。
    if (short_format) {
      return fmt::format_to(ctx.out(), "{:%FT%T}.{:03}", aslocal,
			    utime.usec() / 1000);
    }
    // 默认保留六位微秒并附上该本地时间的数字时区偏移。
    return fmt::format_to(ctx.out(), "{:%FT%T}.{:06}{:%z}", aslocal,
			  utime.usec(), aslocal);
  }

  // 每个格式化器初始使用完整格式。
  bool short_format{false};
};
