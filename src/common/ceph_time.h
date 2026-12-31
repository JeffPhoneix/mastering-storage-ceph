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

#ifndef COMMON_CEPH_TIME_H
#define COMMON_CEPH_TIME_H

#include <chrono>
#include <iosfwd>
#include <string>
#include <optional>
#include <sys/time.h>

#if defined(__APPLE__)
#include <sys/_types/_timespec.h>

#define CLOCK_REALTIME_COARSE CLOCK_REALTIME
#define CLOCK_MONOTONIC_COARSE CLOCK_MONOTONIC

int clock_gettime(int clk_id, struct timespec *tp);
#endif

#ifdef _WIN32
// Clock precision:
// mingw < 8.0.1:
//   * CLOCK_REALTIME: ~10-55ms (GetSystemTimeAsFileTime)
// mingw >= 8.0.1:
//   * CLOCK_REALTIME: <1us (GetSystemTimePreciseAsFileTime)
//   * CLOCK_REALTIME_COARSE: ~10-55ms (GetSystemTimeAsFileTime)
//
// * CLOCK_MONOTONIC: <1us if TSC is usable, ~10-55ms otherwise
//                    (QueryPerformanceCounter)
// https://github.com/mirror/mingw-w64/commit/dcd990ed423381cf35702df9495d44f1979ebe50
#ifndef CLOCK_REALTIME_COARSE
  #define CLOCK_REALTIME_COARSE CLOCK_REALTIME
#endif
#ifndef CLOCK_MONOTONIC_COARSE
  #define CLOCK_MONOTONIC_COARSE CLOCK_MONOTONIC
#endif
#endif

// 协议时间结构由公共协议头定义，和系统原生时间结构宽度不同。
struct ceph_timespec;

namespace ceph {
// Currently we use a 64-bit count of nanoseconds.

// We could, if we wished, use a struct holding a uint64_t count
// of seconds and a uint32_t count of nanoseconds.

// At least this way we can change it to something else if we
// want.
// 墙钟及非负时长使用六十四位无符号计数。
typedef uint64_t rep;


// duration is the concrete time representation for our code in the
// case that we are only interested in durations between now and the
// future. Using it means we don't have to have EVERY function that
// deals with a duration be a template. We can do so for user-facing
// APIs, however.
// 每个计数单位为一纳秒，适合表示非负等待时长。
typedef std::chrono::duration<rep, std::nano> timespan;


// Like the above but signed.
// 时间差可为负，保留符号以区分尚未到期和已超期。
typedef int64_t signed_rep;

// Similar to the above but for durations that can specify
// differences between now and a time point in the past.
// 单调时钟和各时钟相减的结果用有符号纳秒表示。
typedef std::chrono::duration<signed_rep, std::nano> signedspan;

// 将时长拆成系统接口接受的秒与微秒，未对负余数额外借位。
template<typename Duration>
struct timeval to_timeval(Duration d) {
  struct timeval tv;
  // 先截取整秒，再从原时长中扣掉该部分。
  auto sec = std::chrono::duration_cast<std::chrono::seconds>(d);
  tv.tv_sec = sec.count();
  // 余量转换为整微秒，不保留更细的纳秒尾数。
  auto usec = std::chrono::duration_cast<std::chrono::microseconds>(d-sec);
  tv.tv_usec = usec.count();
  return tv;
}

// We define our own clocks so we can have our choice of all time
// sources supported by the operating system. With the standard
// library the resolution and cost are unspecified. (For example,
// the libc++ system_clock class gives only microsecond
// resolution.)

// One potential issue is that we should accept system_clock
// timepoints in user-facing APIs alongside (or instead of)
// ceph::real_clock times.

// High-resolution real-time clock
// 墙钟用于需要日历含义或跨节点传递的时刻，可能随校时跳变。
class real_clock {
public:
  // 表示单位为纳秒，实际采样精度由系统提供。
  typedef timespan duration;
  // 时间点内部沿用无符号计数。
  typedef duration::rep rep;
  // 向标准时间库公开每个计数对应的秒数。
  typedef duration::period period;
  // The second template parameter defaults to the clock's duration
  // type.
  // 时钟类型随时间点保留，避免直接与单调时间混算。
  typedef std::chrono::time_point<real_clock> time_point;
  // 标记为非稳态，不能依赖连续采样永不回退。
  static constexpr const bool is_steady = false;

  // 从系统实时时钟获取当前绝对时刻。
  static time_point now() noexcept {
    struct timespec ts;
    // 此处假定系统取时成功，没有单独返回错误状态。
    clock_gettime(CLOCK_REALTIME, &ts);
    // 将原生秒和纳秒组合成同一条时间轴上的计数。
    return from_timespec(ts);
  }

  // 判断是否恰为纪元起点，调用者可将其约定为未设置。
  static bool is_zero(const time_point& t) {
    return (t == zero());
  }

  // 默认时间点的纪元偏移为零。
  static time_point zero() {
    return time_point();
  }

  // Allow conversion to/from any clock with the same interface as
  // std::chrono::system_clock)
  // 从兼容系统时钟导入，整秒通过共同的日历时间表示转换。
  template<typename Clock, typename Duration>
  static time_point to_system_time_point(
    const std::chrono::time_point<Clock, Duration>& t) {
    // 在整秒基础上补回原时钟的一秒内余量。
    return time_point(seconds(Clock::to_time_t(t)) +
		      std::chrono::duration_cast<duration>(t.time_since_epoch() %
							   std::chrono::seconds(1)));
  }
  // 导出到指定系统时钟时按目标时长精度保留小数部分。
  template<typename Clock, typename Duration>
  static std::chrono::time_point<Clock, Duration> to_system_time_point(
    const time_point& t) {
    // 先让目标时钟构造整秒时刻，再叠加秒内偏移。
    return (Clock::from_time_t(to_time_t(t)) +
	    std::chrono::duration_cast<Duration>(t.time_since_epoch() %
						 std::chrono::seconds(1)));
  }

  // 返回纪元以来的整秒数，舍弃亚秒部分。
  static time_t to_time_t(const time_point& t) noexcept {
    return std::chrono::duration_cast<std::chrono::seconds>(t.time_since_epoch()).count();
  }
  // 只从整秒重建墙钟时刻，秒内余量为零。
  static time_point from_time_t(const time_t& t) noexcept {
    return time_point(std::chrono::seconds(t));
  }

  // 写入原生时间结构，供系统调用及通用时间编码使用。
  static void to_timespec(const time_point& t, struct timespec& ts) {
    ts.tv_sec = to_time_t(t);
    // 取模得到秒内纳秒，不能把累计纳秒直接写入此字段。
    ts.tv_nsec = (t.time_since_epoch() % std::chrono::seconds(1)).count();
  }
  // 按值返回与输出参数版本相同的秒和纳秒。
  static struct timespec to_timespec(const time_point& t) {
    struct timespec ts;
    to_timespec(t, ts);
    return ts;
  }
  // 直接按输入字段单位合成时刻，不额外校验纳秒范围。
  static time_point from_timespec(const struct timespec& ts) {
    return time_point(std::chrono::seconds(ts.tv_sec) +
		      std::chrono::nanoseconds(ts.tv_nsec));
  }

  // 将墙钟拆入协议规定的两个三十二位字段。
  static void to_ceph_timespec(const time_point& t,
			       struct ceph_timespec& ts);
  // 按值返回可嵌入协议结构的时间戳。
  static struct ceph_timespec to_ceph_timespec(const time_point& t);
  // 从协议秒和纳秒恢复墙钟时间点。
  static time_point from_ceph_timespec(const struct ceph_timespec& ts);

  // 向微秒接口输出时保留整秒并截断亚微秒尾数。
  static void to_timeval(const time_point& t, struct timeval& tv) {
    tv.tv_sec = to_time_t(t);
    tv.tv_usec = std::chrono::duration_cast<std::chrono::microseconds>(
      t.time_since_epoch() % std::chrono::seconds(1)).count();
  }
  // 为需要值参数的系统接口构造时间副本。
  static struct timeval to_timeval(const time_point& t) {
    struct timeval tv;
    to_timeval(t, tv);
    return tv;
  }
  // 读回时按微秒解释第二字段，避免误当纳秒。
  static time_point from_timeval(const struct timeval& tv) {
    return time_point(std::chrono::seconds(tv.tv_sec) +
		      std::chrono::microseconds(tv.tv_usec));
  }

  // 返回浮点秒，大的纪元偏移可能使低位纳秒失去精度。
  static double to_double(const time_point& t) {
    return std::chrono::duration<double>(t.time_since_epoch()).count();
  }
  // 输入按秒解释，转入无符号纳秒前需确保数值可表示。
  static time_point from_double(const double d) {
    return time_point(std::chrono::duration_cast<duration>(
			std::chrono::duration<double>(d)));
  }
};

// Low-resolution but preusmably faster real-time clock
// 粗粒度墙钟保留日历语义，侵入式定时器用它记录排期。
class coarse_real_clock {
public:
  // 采样较粗仍用纳秒存储，不能由单位推断分辨率。
  typedef timespan duration;
  // 纪元偏移沿用无符号计数。
  typedef duration::rep rep;
  // 标准时间运算按纳秒周期换算。
  typedef duration::period period;
  // The second template parameter defaults to the clock's duration
  // type.
  // 独立时间点类型阻止与高精度采样直接相减。
  typedef std::chrono::time_point<coarse_real_clock> time_point;
  // 粗粒度采样同样受系统墙钟调整影响。
  static constexpr const bool is_steady = false;

  // 优先用平台的粗粒度或快速时钟，缺少相应接口时回退到实时时钟。
  static time_point now() noexcept {
    struct timespec ts;
#if defined(CLOCK_REALTIME_COARSE)
    // Linux systems have _COARSE clocks.
    clock_gettime(CLOCK_REALTIME_COARSE, &ts);
#elif defined(CLOCK_REALTIME_FAST)
    // BSD systems have _FAST clocks.
    clock_gettime(CLOCK_REALTIME_FAST, &ts);
#else
    // And if we find neither, you may wish to consult your system's
    // documentation.
#warning Falling back to CLOCK_REALTIME, may be slow.
    clock_gettime(CLOCK_REALTIME, &ts);
#endif
    // 不论取时来源，统一从秒和纳秒组装结果。
    return from_timespec(ts);
  }

  // 判断粗粒度墙钟是否处在零偏移。
  static bool is_zero(const time_point& t) {
    return (t == zero());
  }

  // 返回本时钟类型的纪元起点。
  static time_point zero() {
    return time_point();
  }

  // 取可传给日历函数的整秒值。
  static time_t to_time_t(const time_point& t) noexcept {
    return std::chrono::duration_cast<std::chrono::seconds>(
      t.time_since_epoch()).count();
  }
  // 以整秒构造粗粒度墙钟时刻。
  static time_point from_time_t(const time_t t) noexcept {
    return time_point(std::chrono::seconds(t));
  }

  // 把采样拆成整秒和秒内纳秒，不额外舍入到采样间隔。
  static void to_timespec(const time_point& t, struct timespec& ts) {
    ts.tv_sec = to_time_t(t);
    ts.tv_nsec = (t.time_since_epoch() % std::chrono::seconds(1)).count();
  }
  // 通用编码器通过这个按值接口获取原生时间字段。
  static struct timespec to_timespec(const time_point& t) {
    struct timespec ts;
    to_timespec(t, ts);
    return ts;
  }
  // 解码时保留输入的秒内纳秒，即使本机采样更粗。
  static time_point from_timespec(const struct timespec& ts) {
    return time_point(std::chrono::seconds(ts.tv_sec) +
		      std::chrono::nanoseconds(ts.tv_nsec));
  }

  // 输出到协议时间结构时仍受三十二位秒字段约束。
  static void to_ceph_timespec(const time_point& t,
			       struct ceph_timespec& ts);
  // 构造独立协议值，调用方无需预分配输出结构。
  static struct ceph_timespec to_ceph_timespec(const time_point& t);
  // 从协议字段恢复粗粒度墙钟类型。
  static time_point from_ceph_timespec(const struct ceph_timespec& ts);

  // 向微秒接口输出时仅缩减秒内部分的精度。
  static void to_timeval(const time_point& t, struct timeval& tv) {
    tv.tv_sec = to_time_t(t);
    tv.tv_usec = std::chrono::duration_cast<std::chrono::microseconds>(
      t.time_since_epoch() % std::chrono::seconds(1)).count();
  }
  // 返回按秒和微秒拆好的副本。
  static struct timeval to_timeval(const time_point& t) {
    struct timeval tv;
    to_timeval(t, tv);
    return tv;
  }
  // 按微秒尺度读入原生时间的第二字段。
  static time_point from_timeval(const struct timeval& tv) {
    return time_point(std::chrono::seconds(tv.tv_sec) +
		      std::chrono::microseconds(tv.tv_usec));
  }

  // 把粗粒度绝对时刻表示为浮点纪元秒。
  static double to_double(const time_point& t) {
    return std::chrono::duration<double>(t.time_since_epoch()).count();
  }
  // 将浮点秒截为内部纳秒计数，不重新采样时钟。
  static time_point from_double(const double d) {
    return time_point(std::chrono::duration_cast<duration>(
			std::chrono::duration<double>(d)));
  }
};

// High-resolution monotonic clock
// 单调时钟用于本机计算超时和经过时长，没有跨机器可比较的纪元。
class mono_clock {
public:
  // 有符号纳秒可表示期限相对当前时刻的正负差。
  typedef signedspan duration;
  // 底层计数带符号，便于进行期限运算。
  typedef duration::rep rep;
  // 纳秒周期决定相对时长换算的粒度。
  typedef duration::period period;
  // 类型中携带单调时钟，防止误作日历时间。
  typedef std::chrono::time_point<mono_clock> time_point;
  // 声明稳态语义，等待逻辑无需跟随墙钟校时。
  static constexpr const bool is_steady = true;

  // 读取本机单调时钟，供安全定时器确定到期顺序。
  static time_point now() noexcept {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    // 秒与纳秒同属单调纪元，组合后仍只适用于本机。
    return time_point(std::chrono::seconds(ts.tv_sec) +
		      std::chrono::nanoseconds(ts.tv_nsec));
  }

  // 判断是否为默认构造的单调时间点。
  static bool is_zero(const time_point& t) {
    return (t == zero());
  }

  // 返回本地计时原点，不表示 Unix 纪元。
  static time_point zero() {
    return time_point();
  }
};

// Low-resolution but, I would hope or there's no point, faster
// monotonic clock
// 粗粒度单调时钟适合容许采样间隔的本机周期任务。
class coarse_mono_clock {
public:
  // 与精细单调时钟共用有符号纳秒时长。
  typedef signedspan duration;
  // 以带符号整数保存本地计时偏移。
  typedef duration::rep rep;
  // 计数周期为纳秒，实际相邻读数可以相同。
  typedef duration::period period;
  // 独立类型避免将不同采样粒度的读数直接比较。
  typedef std::chrono::time_point<coarse_mono_clock> time_point;
  // 降低采样精度仍保留单调语义。
  static constexpr const bool is_steady = true;

  // 优先选择平台粗粒度或快速单调源，缺失时回退到普通单调源。
  static time_point now() noexcept {
    struct timespec ts;
#if defined(CLOCK_MONOTONIC_COARSE)
    // Linux systems have _COARSE clocks.
    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
#elif defined(CLOCK_MONOTONIC_FAST)
    // BSD systems have _FAST clocks.
    clock_gettime(CLOCK_MONOTONIC_FAST, &ts);
#else
    // And if we find neither, you may wish to consult your system's
    // documentation.
#warning Falling back to CLOCK_MONOTONIC, may be slow.
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    // 统一换算为本时钟类型的纳秒时间点。
    return time_point(std::chrono::seconds(ts.tv_sec) +
		      std::chrono::nanoseconds(ts.tv_nsec));
  }

  // 识别尚为零偏移的粗粒度单调时刻。
  static bool is_zero(const time_point& t) {
    return (t == zero());
  }

  // 返回该时钟自身的零点供初始化使用。
  static time_point zero() {
    return time_point();
  }
};

// Please note time_guard is not thread safety -- multiple threads
// updating same diff_accumulator can corrupt it.
// 以作用域限定计时区间，退出作用域时自动累计耗时。
template <class ClockT = mono_clock>
class time_guard {
  // 构造时拍下起点，此后不随累加器变化。
  const typename ClockT::time_point start;
  // 借用外部累加器，其生存期需覆盖守卫，多个写者需自行同步。
  timespan& diff_accumulator;

public:
  // 初始化即开始计时，默认时钟避免墙钟回拨。
  time_guard(timespan& diff_accumulator)
    : start(ClockT::now()),
      diff_accumulator(diff_accumulator) {
  }
  // 正常返回或提前离开作用域都会在析构时记账。
  ~time_guard() {
    // 追加本段时间差，使用无符号累加器要求差值非负。
    diff_accumulator += ClockT::now() - start;
  }
};

namespace time_detail {
// So that our subtractions produce negative spans rather than
// arithmetic underflow.
// 先把两种时长变为有符号共同类型，再对齐单位相减。
template<typename Rep1, typename Period1, typename Rep2,
	 typename Period2>
inline auto difference(std::chrono::duration<Rep1, Period1> minuend,
		       std::chrono::duration<Rep2, Period2> subtrahend)
  -> typename std::common_type<
  std::chrono::duration<typename std::make_signed<Rep1>::type,
			Period1>,
  std::chrono::duration<typename std::make_signed<Rep2>::type,
			Period2> >::type {
  // Foo.
  // 公共时长同时容纳两种计数周期，避免先用无符号数作差。
  using srep =
    typename std::common_type<
      std::chrono::duration<typename std::make_signed<Rep1>::type,
			    Period1>,
    std::chrono::duration<typename std::make_signed<Rep2>::type,
			  Period2> >::type;
  // 在统一尺度下减计数，使较早时刻减较晚时刻得到负值。
  return srep(srep(minuend).count() - srep(subtrahend).count());
}

// 仅接受同一时钟的时间点，允许各自使用不同的时长精度。
template<typename Clock, typename Duration1, typename Duration2>
inline auto difference(
  typename std::chrono::time_point<Clock, Duration1> minuend,
  typename std::chrono::time_point<Clock, Duration2> subtrahend)
  -> typename std::common_type<
  std::chrono::duration<typename std::make_signed<
			  typename Duration1::rep>::type,
			typename Duration1::period>,
  std::chrono::duration<typename std::make_signed<
			  typename Duration2::rep>::type,
			typename Duration2::period> >::type {
  // 先去掉同一个纪元，再复用有符号时长减法。
  return difference(minuend.time_since_epoch(),
		    subtrahend.time_since_epoch());
}
}

// Please note that the coarse clocks are disjoint. You cannot
// subtract a real_clock timepoint from a coarse_real_clock
// timepoint as, from C++'s perspective, they are disjoint types.

// This is not necessarily bad. If I sample a mono_clock and then a
// coarse_mono_clock, the coarse_mono_clock's time could potentially
// be previous to the mono_clock's time (just due to differing
// resolution) which would be Incorrect.

// This is not horrible, though, since you can use an idiom like
// mono_clock::timepoint(coarsepoint.time_since_epoch()) to unwrap
// and rewrap if you know what you're doing.


// Actual wall-clock times
// 高精度绝对时刻用于对象修改时间等可编码字段。
typedef real_clock::time_point real_time;
// 粗粒度绝对时刻也可按墙钟协议表示。
typedef coarse_real_clock::time_point coarse_real_time;

// Monotonic times should never be serialized or communicated
// between machines, since they are incomparable. Thus we also don't
// make any provision for converting between
// std::chrono::steady_clock time and ceph::mono_clock time.
// 本机单调期限只在共享计时基准的上下文中有意义。
typedef mono_clock::time_point mono_time;
// Objecter 等周期任务以粗粒度单调时刻安排下一次触发。
typedef coarse_mono_clock::time_point coarse_mono_time;

// 按非零步长去掉余数，负时长的整数余数规则会使结果趋向零。
template<typename Rep1, typename Ratio1, typename Rep2, typename Ratio2>
auto floor(const std::chrono::duration<Rep1, Ratio1>& duration,
	   const std::chrono::duration<Rep2, Ratio2>& precision) ->
  typename std::common_type<std::chrono::duration<Rep1, Ratio1>,
			    std::chrono::duration<Rep2, Ratio2> >::type {
  return duration - (duration % precision);
}

// 按正步长对齐到不早于输入的边界。
template<typename Rep1, typename Ratio1, typename Rep2, typename Ratio2>
auto ceil(const std::chrono::duration<Rep1, Ratio1>& duration,
	  const std::chrono::duration<Rep2, Ratio2>& precision) ->
  typename std::common_type<std::chrono::duration<Rep1, Ratio1>,
			    std::chrono::duration<Rep2, Ratio2> >::type {
  // 已经整除时余数为零，不能再多走一步。
  auto tmod = duration % precision;
  // 仅正余数需要补一个完整步长。
  return duration - tmod + (tmod > tmod.zero() ? 1 : 0) * precision;
}

// 从本时钟纪元开始划分区间，按时长余数截去末段。
template<typename Clock, typename Duration, typename Rep, typename Ratio>
auto floor(const std::chrono::time_point<Clock, Duration>& timepoint,
	   const std::chrono::duration<Rep, Ratio>& precision) ->
  std::chrono::time_point<Clock,
			  typename std::common_type<
			    Duration, std::chrono::duration<Rep, Ratio>
			    >::type> {
  // 用原时钟包回对齐后的偏移，保留共同精度。
  return std::chrono::time_point<
    Clock, typename std::common_type<
      Duration, std::chrono::duration<Rep, Ratio> >::type>(
	floor(timepoint.time_since_epoch(), precision));
}
// 将时间点推到本时钟的下一个边界，恰好对齐时保持原值。
template<typename Clock, typename Duration, typename Rep, typename Ratio>
auto ceil(const std::chrono::time_point<Clock, Duration>& timepoint,
	  const std::chrono::duration<Rep, Ratio>& precision) ->
  std::chrono::time_point<Clock,
			  typename std::common_type<
			    Duration,
			    std::chrono::duration<Rep, Ratio> >::type> {
  // 先对纪元偏移取上界再构造同类时间点。
  return std::chrono::time_point<
    Clock, typename std::common_type<
      Duration, std::chrono::duration<Rep, Ratio> >::type>(
	ceil(timepoint.time_since_epoch(), precision));
}

// 配置中的浮点秒转为有符号纳秒，亚纳秒部分截去。
inline signedspan make_timespan(const double d) {
  return std::chrono::duration_cast<signedspan>(
    std::chrono::duration<double>(d));
}
// 零秒在可选参数中表示未设置，非零值包括负值都会转换。
inline std::optional<signedspan> maybe_timespan(const double d) {
  return d ? std::make_optional(make_timespan(d)) : std::nullopt;
}

template<typename Clock>
requires(!Clock::is_steady)
std::ostream& operator<<(std::ostream& m,
			 const std::chrono::time_point<Clock>& t);
template<typename Clock>
requires(Clock::is_steady)
std::ostream& operator<<(std::ostream& m,
			 const std::chrono::time_point<Clock>& t);

// The way std::chrono handles the return type of subtraction is not
// wonderful. The difference of two unsigned types SHOULD be signed.

// 墙钟目标早于当前时间时返回负差，定时器据此处理过期期限。
inline signedspan operator -(real_time minuend,
			     real_time subtrahend) {
  return time_detail::difference(minuend, subtrahend);
}

// 粗粒度墙钟同样先转有符号数，避免回拨时差值绕回。
inline signedspan operator -(coarse_real_time minuend,
			     coarse_real_time subtrahend) {
  return time_detail::difference(minuend, subtrahend);
}

// 计算同一单调时间轴上两个时刻的有向间隔。
inline signedspan operator -(mono_time minuend,
			     mono_time subtrahend) {
  return time_detail::difference(minuend, subtrahend);
}

// 粗粒度采样相同时差为零，不会自动补一个时钟周期。
inline signedspan operator -(coarse_mono_time minuend,
			     coarse_mono_time subtrahend) {
  return time_detail::difference(minuend, subtrahend);
}

// We could add specializations of time_point - duration and
// time_point + duration to assert on overflow, but I don't think we
// should.
// 取差值的大小，负值反向后转为无符号时长。
inline timespan abs(signedspan z) {
  return z > signedspan::zero() ?
    std::chrono::duration_cast<timespan>(z) :
    timespan(-z.count());
}
// 将可能回退的测量结果限制为非负时长。
inline timespan to_timespan(signedspan z) {
  // 负差按零处理，避免无符号转换后出现巨大等待值。
  if (z < signedspan::zero()) {
    //ceph_assert(z >= signedspan::zero());
    // There is a kernel bug that seems to be triggering this assert.  We've
    // seen it in:
    //   centos 8.1: 4.18.0-147.el8.x86_64
    //   debian 10.3: 4.19.0-8-amd64
    //   debian 10.1: 4.19.67-2+deb10u1
    //   ubuntu 18.04
    // see bugs:
    //   https://tracker.ceph.com/issues/43365
    //   https://tracker.ceph.com/issues/44078
    z = signedspan::zero();
  }
  // 裁掉负值后才转入无符号纳秒。
  return std::chrono::duration_cast<timespan>(z);
}

// 返回按量级简写的时长，较小单位可能被舍弃。
std::string timespan_str(timespan t);
// 将剩余时间分解为多段文本，秒的小数部分经浮点换算。
std::string exact_timespan_str(timespan t);
// 解析整数字段和单位并累加为秒，非法文本抛出参数异常。
std::chrono::seconds parse_timespan(const std::string& s);

/**
 * Convert a duration to a human-readable string representation.
 *
 * Formats the duration using the largest appropriate time unit:
 *  - seconds (s) for durations < 2 minutes
 *  - minutes (m) for durations < 2 hours
 *  - hours (h) for durations < 2 days
 *  - days (d) for durations < 2 weeks
 *  - weeks (w) for durations < ~3 months
 *  - months (M) for durations < 2 years
 *  - years (y) for durations >= 2 years
 *
 *  @param duration The time duration to format
 *  @return A formatted string (e.g., "90m", "3h", "5d", "2y")
*/
std::string to_pretty_timedelta(timespan duration);

// detects presence of Clock::to_timespec() and from_timespec()
// 默认假定时钟不具备原生时间结构的双向转换能力。
template <typename Clock, typename = std::void_t<>>
struct converts_to_timespec : std::false_type {};

// 只有从时间点转出再转回的表达式成立时才启用此特化。
template <typename Clock>
struct converts_to_timespec<Clock, std::void_t<decltype(
  Clock::from_timespec(Clock::to_timespec(
			 std::declval<typename Clock::time_point>()))
  )>> : std::true_type {};

// 将编译期探测结果暴露为布尔常量。
template <typename Clock>
constexpr bool converts_to_timespec_v = converts_to_timespec<Clock>::value;

// 通用时间点编解码用此约束选择时钟，单调时钟没有这对转换。
template <typename Clock>
concept clock_with_timespec = converts_to_timespec_v<Clock>;

// 以指定数值类型返回秒数，整型结果会截去不足一秒的部分。
template<typename Rep, typename T>
static Rep to_seconds(T t) {
  return std::chrono::duration_cast<
    std::chrono::duration<Rep>>(t).count();
}

// 将输入时长换成微秒计数，返回类型决定是否保留小数。
template<typename Rep, typename T>
static Rep to_microseconds(T t) {
  return std::chrono::duration_cast<
    std::chrono::duration<
      Rep,
      std::micro>>(t).count();
}

} // namespace ceph

namespace std {
template<typename Rep, typename Period>
ostream& operator<<(ostream& m, const chrono::duration<Rep, Period>& t);
}

#endif // COMMON_CEPH_TIME_H
