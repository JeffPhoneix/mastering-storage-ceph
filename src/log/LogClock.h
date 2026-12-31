// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LOG_CLOCK_H
#define CEPH_LOG_CLOCK_H

#include <cstdio>
#include <chrono>
#include <ctime>
#include <sys/time.h>

#include "include/ceph_assert.h"
#include "common/ceph_time.h"

#ifndef HAVE_SUSECONDS_T
typedef long suseconds_t;
#endif

namespace ceph {
namespace logging {
namespace _logclock {
// Because the underlying representations of a duration can be any
// arithmetic type we wish, slipping a coarseness tag there is the
// least hacky way to tag them. I'd also considered doing bit-stealing
// and just setting the low bit of the representation unconditionally
// to mark it as fine, BUT that would cut our nanosecond precision in
// half which sort of obviates the point of 'fine'…admittedly real
// computers probably don't care. More to the point it wouldn't be
// durable under arithmetic unless we wrote a whole class to support
// it /anyway/, and if I'm going to do that I may as well add a bool.

// (Yes I know we don't do arithmetic on log timestamps, but I don't
// want everything to suddenly break because someone did something
// that the std::chrono::timepoint contract actually supports.)
// 把采样精度放入计数表示，使其随时间点一起进入日志队列。
struct taggedrep {
  // 作为日志时长时按纳秒计数。
  uint64_t count;
  // 真值表示取自粗粒度时钟，输出时只展示毫秒。
  bool coarse;

  // 仅给出数值时按粗粒度解释。
  explicit taggedrep(uint64_t count) : count(count), coarse(true) {}
  // 采样函数显式记录读数来自哪种时钟。
  taggedrep(uint64_t count, bool coarse) : count(count), coarse(coarse) {}

  // 转为裸整数时舍弃精度标记。
  explicit operator uint64_t() {
    return count;
  }
};

// Proper significant figure support would be a bit excessive. Also
// we'd have to know the precision of the clocks on Linux and FreeBSD
// and whatever else we want to support.
// 求和只要有一个粗粒度输入就保留粗粒度标记。
inline taggedrep operator +(const taggedrep& l, const taggedrep& r) {
  return { l.count + r.count, l.coarse || r.coarse };
}
// 时间差沿用两端中较粗的标记，计数按无符号数相减。
inline taggedrep operator -(const taggedrep& l, const taggedrep& r) {
  return { l.count - r.count, l.coarse || r.coarse };
}
// 乘积保留任一操作数带来的粗粒度限制。
inline taggedrep operator *(const taggedrep& l, const taggedrep& r) {
  return { l.count * r.count, l.coarse || r.coarse };
}
// 整数商同时合并两侧的精度标记。
inline taggedrep operator /(const taggedrep& l, const taggedrep& r) {
  return { l.count / r.count, l.coarse || r.coarse };
}
// 取余得到的计数也不能消除原有粗粒度标记。
inline taggedrep operator %(const taggedrep& l, const taggedrep& r) {
  return { l.count % r.count, l.coarse || r.coarse };
}

// You can compare coarse and fine time. You shouldn't do so in any
// case where ordering actually MATTERS but in practice people won't
// actually ping-pong their logs back and forth between them.
// 同一计数即判相等，精度标记只影响显示。
inline bool operator ==(const taggedrep& l, const taggedrep& r) {
  return l.count == r.count;
}
// 只有计数不同才判为不等。
inline bool operator !=(const taggedrep& l, const taggedrep& r) {
  return l.count != r.count;
}
// 按原始计数比较先后，不按显示的小数位截断。
inline bool operator <(const taggedrep& l, const taggedrep& r) {
  return l.count < r.count;
}
// 同一读数即使精度不同也满足小于等于关系。
inline bool operator <=(const taggedrep& l, const taggedrep& r) {
  return l.count <= r.count;
}
// 大于等于比较同样只看计数。
inline bool operator >=(const taggedrep& l, const taggedrep& r) {
  return l.count >= r.count;
}
// 严格大于要求左侧计数更大。
inline bool operator >(const taggedrep& l, const taggedrep& r) {
  return l.count > r.count;
}
}
// 为日志提供可切换采样来源的墙上时钟。
class log_clock {
public:
  // 用带标记的计数表示每一段时长。
  using rep = _logclock::taggedrep;
  // 两种来源共用纳秒单位，采样精度另行记录。
  using period = std::nano;
  // 将带标记的纳秒数封装成标准时长。
  using duration = std::chrono::duration<rep, period>;
  // The second template parameter defaults to the clock's duration
  // type.
  // 时间点相对实时时钟纪元保存，供各输出后端转换。
  using time_point = std::chrono::time_point<log_clock>;
  // 系统校时可能使读数回退，不能据此计算缓存过期时间。
  static constexpr const bool is_steady = false;

  // 创建条目时才按当前选择读取时钟。
  time_point now() noexcept {
    return appropriate_now();
  }

  // 后续采样改用粗粒度实时读数。
  void coarsen() {
    appropriate_now = coarse_now;
  }

  // 切回精细采样不会改变队列里已有时间点的标记。
  void refine() {
    appropriate_now = fine_now;
  }

  // Since our formatting is done in microseconds and we're using it
  // anyway, we may as well keep this one
  // 文本和结构化输出共用秒与微秒的拆分结果。
  static timeval to_timeval(time_point t) {
    // 取出纪元以来的计数，精度标志由文本格式化时另读。
    auto rep = t.time_since_epoch().count();
    // 先还原纳秒时长，再分别取整秒和秒内余量，舍去不足一微秒的部分。
    timespan ts(rep.count);
    #ifndef _WIN32
    return { static_cast<time_t>(std::chrono::duration_cast<std::chrono::seconds>(ts).count()),
             static_cast<suseconds_t>(std::chrono::duration_cast<std::chrono::microseconds>(
               ts % std::chrono::seconds(1)).count()) };
    #else
    return { static_cast<long>(std::chrono::duration_cast<std::chrono::seconds>(ts).count()),
             static_cast<long>(std::chrono::duration_cast<std::chrono::microseconds>(
               ts % std::chrono::seconds(1)).count()) };
    #endif
  }
private:
  // 将粗粒度实时读数标为毫秒显示。
  static time_point coarse_now() {
    return time_point(
      duration(_logclock::taggedrep(coarse_real_clock::now()
				    .time_since_epoch().count(), true)));
  }
  // 精细读数保留纳秒计数，文本输出时再截到微秒。
  static time_point fine_now() {
    return time_point(
      duration(_logclock::taggedrep(real_clock::now()
				    .time_since_epoch().count(), false)));
  }
  // 默认使用粗粒度采样，函数指针本身没有并发读写保护。
  time_point(*appropriate_now)() = coarse_now;
};
// 条目保存完整时间点，延迟格式化时仍能区分精度。
using log_time = log_clock::time_point;
// 把本地日期时间和时区写入调用方缓冲，返回所需字符数。
inline int append_time(const log_time& t, char *out, int outlen) {
  // 以创建条目时的标记为准，忽略刷新时的时钟选择。
  bool coarse = t.time_since_epoch().count().coarse;
  // 将原始读数拆成日历转换和小数部分各自需要的单位。
  auto tv = log_clock::to_timeval(t);
  std::tm bdt;
  time_t t_sec = tv.tv_sec;
  // 用调用栈上的结果缓冲转换整秒对应的本地时间。
  localtime_r(&t_sec, &bdt);
  char tz[32] = { 0 };
  // 取该时刻的本地时区偏移。
  strftime(tz, sizeof(tz), "%z", &bdt);

  int r;
  // 粗粒度路径将秒内微秒数除以一千，输出三位毫秒。
  if (coarse) {
    r = std::snprintf(out, outlen, "%04d-%02d-%02dT%02d:%02d:%02d.%03ld%s",
		      bdt.tm_year + 1900, bdt.tm_mon + 1, bdt.tm_mday,
		      bdt.tm_hour, bdt.tm_min, bdt.tm_sec,
		      static_cast<long>(tv.tv_usec / 1000), tz);
  } else {
    // 精细路径输出六位微秒，保留前导零。
    r = std::snprintf(out, outlen, "%04d-%02d-%02dT%02d:%02d:%02d.%06ld%s",
		      bdt.tm_year + 1900, bdt.tm_mon + 1, bdt.tm_mday,
		      bdt.tm_hour, bdt.tm_min, bdt.tm_sec,
		      static_cast<long>(tv.tv_usec), tz);
  }
  // Since our caller just adds the return value to something without
  // checking it…
  // 断言只排除格式化失败，调用者仍须保证缓冲足以容纳完整结果。
  ceph_assert(r >= 0);
  // 返回长度不含终止符，下一段前缀可从该位置续写。
  return r;
}
}
}

#endif
