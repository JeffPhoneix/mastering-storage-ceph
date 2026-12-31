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
 * Foundation.	See file COPYING.
 *
 */

// For ceph_timespec
#include "ceph_time.h"

#include <fmt/chrono.h>
#include <fmt/ostream.h>

#include "include/rados.h" // for struct ceph_timespec
#include "log/LogClock.h"
#include "config.h"
#include "strtol.h"

#include <iomanip> // for std::setw()
#include <sstream>

// 苹果平台的兼容取时实现将墙钟微秒放大为纳秒，单调计数则按时间基准换算。
#if defined(__APPLE__)
#include <mach/mach.h>
#include <mach/mach_time.h>


#ifndef NSEC_PER_SEC
#define NSEC_PER_SEC 1000000000ULL
#endif

int clock_gettime(int clk_id, struct timespec *tp)
{
  if (clk_id == CLOCK_REALTIME) {
    // gettimeofday is much faster than clock_get_time
    struct timeval now;
    int ret = gettimeofday(&now, NULL);
    if (ret)
      return ret;
    tp->tv_sec = now.tv_sec;
    tp->tv_nsec = now.tv_usec * 1000L;
  } else {
    uint64_t t = mach_absolute_time();
    static mach_timebase_info_data_t timebase_info;
    if (timebase_info.denom == 0) {
      (void)mach_timebase_info(&timebase_info);
    }
    auto nanos = t * timebase_info.numer / timebase_info.denom;
    tp->tv_sec = nanos / NSEC_PER_SEC;
    tp->tv_nsec = nanos - (tp->tv_sec * NSEC_PER_SEC);
  }
  return 0;
}
#endif

using namespace std::literals;

namespace ceph {
using std::chrono::seconds;
using std::chrono::nanoseconds;
// 将绝对时间写入协议的两个小端三十二位字段。
void real_clock::to_ceph_timespec(const time_point& t,
				  struct ceph_timespec& ts) {
  // 秒字段比内部计数窄，超出字段范围的整秒无法往返保留。
  ts.tv_sec = to_time_t(t);
  // 只保存不足一秒的纳秒余数，避免重复计算整秒。
  ts.tv_nsec = (t.time_since_epoch() % 1s).count();
}
// 需要完整协议值时在栈上构造并复用拆分逻辑。
struct ceph_timespec real_clock::to_ceph_timespec(const time_point& t) {
  struct ceph_timespec ts;
  // 两种返回形式使用相同的字段宽度。
  to_ceph_timespec(t, ts);
  return ts;
}
// 读取对象修改时间等协议字段时恢复墙钟时间点。
real_clock::time_point real_clock::from_ceph_timespec(
  const struct ceph_timespec& ts) {
  // 按各自单位相加，直接采用传入的秒内偏移。
  return time_point(seconds(ts.tv_sec) + nanoseconds(ts.tv_nsec));
}

// 粗粒度墙钟也使用相同的协议布局，不额外写入时钟类型。
void coarse_real_clock::to_ceph_timespec(const time_point& t,
					 struct ceph_timespec& ts) {
  // 整秒写入窄字段，余数仍按纳秒计。
  ts.tv_sec = to_time_t(t);
  ts.tv_nsec = (t.time_since_epoch() % seconds(1)).count();
}
// 为按值传递的协议时间构造独立副本。
struct ceph_timespec coarse_real_clock::to_ceph_timespec(
  const time_point& t) {
  struct ceph_timespec ts;
  // 复用输出参数入口以保持两种形式一致。
  to_ceph_timespec(t, ts);
  return ts;
}
// 解读协议时间时由调用者选择粗粒度墙钟类型。
coarse_real_clock::time_point coarse_real_clock::from_ceph_timespec(
  const struct ceph_timespec& ts) {
  // 重建传入值，不按当前平台的采样粒度重新取整。
  return time_point(seconds(ts.tv_sec) + nanoseconds(ts.tv_nsec));
}


using std::chrono::duration_cast;
using std::chrono::seconds;
using std::chrono::microseconds;

template<typename Clock>
requires(Clock::is_steady)
std::ostream& operator<<(std::ostream& m,
			 const std::chrono::time_point<Clock>& t) {
  return m << std::fixed << std::chrono::duration<double>(
    t.time_since_epoch()).count()
	   << 's';
}

template<typename Clock>
requires(!Clock::is_steady)
std::ostream& operator<<(std::ostream& m,
			 const std::chrono::time_point<Clock>& t) {
  m.setf(std::ios::right);
  char oldfill = m.fill();
  m.fill('0');
  // localtime.  this looks like an absolute time.
  //  conform to http://en.wikipedia.org/wiki/ISO_8601
  struct tm bdt;
  time_t tt = Clock::to_time_t(t);
  localtime_r(&tt, &bdt);
  char tz[32] = { 0 };
  strftime(tz, sizeof(tz), "%z", &bdt);
  m << std::setw(4) << (bdt.tm_year+1900)  // 2007 -> '07'
    << '-' << std::setw(2) << (bdt.tm_mon+1)
    << '-' << std::setw(2) << bdt.tm_mday
    << 'T'
    << std::setw(2) << bdt.tm_hour
    << ':' << std::setw(2) << bdt.tm_min
    << ':' << std::setw(2) << bdt.tm_sec
    << "." << std::setw(6) << duration_cast<microseconds>(
      t.time_since_epoch() % seconds(1)).count()
    << tz;
  m.fill(oldfill);
  m.unsetf(std::ios::right);
  return m;
}

template std::ostream&
operator<< <mono_clock>(std::ostream& m, const mono_time& t);
template std::ostream&
operator<< <real_clock>(std::ostream& m, const real_time& t);
template std::ostream&
operator<< <coarse_mono_clock>(std::ostream& m, const coarse_mono_time& t);
template std::ostream&
operator<< <coarse_real_clock>(std::ostream& m, const coarse_real_time& t);

// 根据时长选一个简写单位，适合概览，不能据此还原原始纳秒。
std::string timespan_str(timespan t)
{
  // FIXME: somebody pretty please make a version of this function
  // that isn't as lame as this one!
  // 统一按纳秒比较短时长，之后逐级截去小单位。
  uint64_t nsec = std::chrono::nanoseconds(t).count();
  std::ostringstream ss;
  // 不足两秒时保留浮点秒的小数部分。
  if (nsec < 2'000'000'000) {
    ss << ((float)nsec / 1'000'000'000) << "s";
    return ss.str();
  }
  // 从两秒起只用整数参与后面的单位选择。
  uint64_t sec = nsec / 1'000'000'000;
  // 不足两分钟时直接取整秒。
  if (sec < 120) {
    ss << sec << "s";
    return ss.str();
  }
  uint64_t min = sec / 60;
  // 不足两小时时取整分钟。
  if (min < 120) {
    ss << min << "m";
    return ss.str();
  }
  uint64_t hr = min / 60;
  // 不足两天时取整小时。
  if (hr < 48) {
    ss << hr << "h";
    return ss.str();
  }
  uint64_t day = hr / 24;
  // 满两天但不足两周时按整天表示。
  if (day < 14) {
    ss << day << "d";
    return ss.str();
  }
  uint64_t wk = day / 7;
  // 未满十二周时使用整周。
  if (wk < 12) {
    ss << wk << "w";
    return ss.str();
  }
  // 月按固定三十天估算，和自然月长度无关。
  uint64_t mn = day / 30;
  // 未满二十四个这样的月时使用大写月标记。
  if (mn < 24) {
    ss << mn << "M";
    return ss.str();
  }
  // 更长的时段按每年三百六十五天折算。
  uint64_t yr = day / 365;
  ss << yr << "y";
  return ss.str();
}

// 将时长由大到小分段，每输出一段就从剩余秒数扣除。
std::string exact_timespan_str(timespan t)
{
  uint64_t nsec = std::chrono::nanoseconds(t).count();
  // 先分开整秒和纳秒尾数，尾数留到最后一段。
  uint64_t sec = nsec / 1'000'000'000;
  nsec %= 1'000'000'000;
  uint64_t yr = sec / (60 * 60 * 24 * 365);
  std::ostringstream ss;
  // 满三百六十五天就先扣去完整年数。
  if (yr) {
    ss << yr << "y";
    sec -= yr * (60 * 60 * 24 * 365);
  }
  uint64_t mn = sec / (60 * 60 * 24 * 30);
  // 至少三个月才拆出月段，较短余量继续按周分解。
  if (mn >= 3) {
    ss << mn << "mo";
    sec -= mn * (60 * 60 * 24 * 30);
  }
  uint64_t wk = sec / (60 * 60 * 24 * 7);
  // 两周起才单独列出整周数。
  if (wk >= 2) {
    ss << wk << "w";
    sec -= wk * (60 * 60 * 24 * 7);
  }
  uint64_t day = sec / (60 * 60 * 24);
  // 不满两天的部分留给小时及更小单位。
  if (day >= 2) {
    ss << day << "d";
    sec -= day * (60 * 60 * 24);
  }
  uint64_t hr = sec / (60 * 60);
  // 满两小时才扣掉整小时段。
  if (hr >= 2) {
    ss << hr << "h";
    sec -= hr * (60 * 60);
  }
  uint64_t min = sec / 60;
  // 满两分钟才分出分钟，其余留给秒段。
  if (min >= 2) {
    ss << min << "m";
    sec -= min * 60;
  }
  // 没有剩余秒和纳秒就省略秒段，因此零时长得到空串。
  if (sec || nsec) {
    // 有纳秒尾数时用浮点数合成秒，精度受浮点表示限制。
    if (nsec) {
      ss << (((float)nsec / 1'000'000'000) + sec) << "s";
    } else {
      ss << sec << "s";
    }
  }
  return ss.str();
}

// 将配置中的多段整数时长累加为秒，解析失败由选项层转换为参数错误。
std::chrono::seconds parse_timespan(const std::string& s)
{
  // 单位按小写文本精确匹配，值为换算到秒的倍率。
  static std::map<std::string,int> units = {
    { "s", 1 },
    { "sec", 1 },
    { "second", 1 },
    { "seconds", 1 },
    { "m", 60 },
    { "min", 60 },
    { "minute", 60 },
    { "minutes", 60 },
    { "h", 60*60 },
    { "hr", 60*60 },
    { "hour", 60*60 },
    { "hours", 60*60 },
    { "d", 24*60*60 },
    { "day", 24*60*60 },
    { "days", 24*60*60 },
    { "w", 7*24*60*60 },
    { "wk", 7*24*60*60 },
    { "week", 7*24*60*60 },
    { "weeks", 7*24*60*60 },
    // 月固定为三十天，缩写用 mo，单独的 m 表示分钟。
    { "mo", 30*24*60*60 },
    { "month", 30*24*60*60 },
    { "months", 30*24*60*60 },
    // 年固定为三百六十五天，不按日历补闰日。
    { "y", 365*24*60*60 },
    { "yr", 365*24*60*60 },
    { "year", 365*24*60*60 },
    { "years", 365*24*60*60 },
  };

  // 空串或全为空白时保持零秒。
  auto r = 0s;
  auto pos = 0u;
  // 每轮解析一段数字和可选单位，游标从上段结尾继续。
  while (pos < s.size()) {
    // skip whitespace
    // 跳过段首空白，允许多段之间用空格分隔。
    while (std::isspace(s[pos])) {
      ++pos;
    }
    // 末尾只剩空白时无需再读数字。
    if (pos >= s.size()) {
      break;
    }

    // consume any digits
    // 记录数字起点，后续只把这一段交给整数解析器。
    auto val_start = pos;
    // 只接收连续十进制数字，不含符号或小数点。
    while (std::isdigit(s[pos])) {
      ++pos;
    }
    // 缺少数字时直接报错，不能把单位当成零值。
    if (val_start == pos) {
      throw std::invalid_argument("expected digit");
    }
    auto n = s.substr(val_start, pos - val_start);
    std::string err;
    // 按十进制严格解析，转换错误由错误字符串带回。
    auto val = strict_strtoll(n.c_str(), 10, &err);
    // 数字本身无效时抛出异常，不返回此前已累加的部分。
    if (err.size()) {
      throw std::invalid_argument(err);
    }

    // skip whitespace
    // 允许数值与其单位之间有空白。
    while (std::isspace(s[pos])) {
      ++pos;
    }

    // consume unit
    // 从当前位置读完整字母串，避免把长单位误按首字母解释。
    auto unit_start = pos;
    while (std::isalpha(s[pos])) {
      ++pos;
    }
    // 读到单位时必须能在倍率表中精确命中。
    if (unit_start != pos) {
      auto unit = s.substr(unit_start, pos - unit_start);
      auto p = units.find(unit);
      // 未知单位连同原文一起上报，不能静默当作秒。
      if (p == units.end()) {
	throw std::invalid_argument("unrecogized unit '"s + unit + "'");
      }
      // 数值转秒的乘法没有另做溢出检查。
      val *= p->second;
    // 仅最后一段允许省略单位，此时数值直接按秒计。
    } else if (pos < s.size()) {
      throw std::invalid_argument("unexpected trailing '"s + s.substr(pos) + "'");
    }
    // 本段完全通过后才并入总秒数。
    r += std::chrono::seconds(val);
  }
  // 返回所有段的合计值，供秒类型配置项保存。
  return r;
}

// 选取单一整数单位展示时长，亚秒输入也先截为整秒。
std::string
to_pretty_timedelta(timespan duration)
{
  using namespace std::chrono;

  // 所有输出值都从整秒换算，分界判断仍用原时长。
  auto duration_seconds = duration_cast<seconds>(duration).count();

  // 不足两分钟时按整秒表示。
  if (duration < seconds{120}) {
    return fmt::format("{}s", duration_seconds);
  }
  // 两小时之前换算为整分钟。
  if (duration < minutes{120}) {
    return fmt::format("{}m", duration_seconds / 60);
  }
  // 不满两天时按整小时显示。
  if (duration < hours{48}) {
    return fmt::format("{}h", duration_seconds / 3600);
  }
  // 两周之前按整天显示。
  if (duration < hours{24 * 14}) {
    return fmt::format("{}d", duration_seconds / (3600 * 24));
  }
  // 不满十二周时按七天一周换算。
  if (duration < hours{24 * 7 * 12}) {
    return fmt::format("{}w", duration_seconds / (3600 * 24 * 7));
  }
  // 满七百三十天才切换到年，此前的月数仍按三十天计算。
  if (duration < hours{24 * 365 * 2}) {
    return fmt::format("{}M", duration_seconds / (3600 * 24 * 30));
  }
  // 满两年后只返回完整年数。
  return fmt::format("{}y", duration_seconds / (3600 * 24 * 365));
}
}

namespace std {
template<typename Rep, typename Period>
ostream& operator<<(ostream& m, const chrono::duration<Rep, Period>& t) {
  if constexpr (chrono::treat_as_floating_point_v<Rep> ||
                Period::den > 1) {
    using seconds_t = chrono::duration<float>;
    ::fmt::print(m, "{:.9}", chrono::duration_cast<seconds_t>(t));
  } else {
    ::fmt::print(m, "{}", t);
  }
  return m;
}

template ostream&
operator<< <::ceph::timespan::rep,
            ::ceph::timespan::period> (ostream&, const ::ceph::timespan&);

template ostream&
operator<< <::ceph::signedspan::rep,
            ::ceph::signedspan::period> (ostream&, const ::ceph::signedspan&);

template ostream&
operator<< <chrono::seconds::rep,
            chrono::seconds::period> (ostream&, const chrono::seconds&);

template ostream&
operator<< <chrono::milliseconds::rep,
            chrono::milliseconds::period> (ostream&, const chrono::milliseconds&);

} // namespace std
