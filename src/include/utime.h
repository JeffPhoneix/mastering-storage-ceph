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

#ifndef CEPH_UTIME_H
#define CEPH_UTIME_H

#include <math.h>
#include <sys/time.h>
#include <time.h>

#ifdef WITH_CRIMSON
#include <seastar/core/lowres_clock.hh>
#endif

#include "common/ceph_time.h"
#include "include/denc.h"
#include "include/encoding.h" // for WRITE_CLASS_ENCODER()
#include "include/rados.h" // for struct ceph_timespec

#include <iosfwd>

namespace ceph { class Formatter; }

// --------
// utime_t

// 对传入的宽秒数取三十二位上限，避免直接缩窄大值时回绕。
inline __u32 cap_to_u32_max(__u64 t) {
  return std::min(t, (__u64)std::numeric_limits<uint32_t>::max());
}
/* WARNING: If add member in utime_t, please make sure the encode/decode function
 * work well. For little-endian machine, we should make sure there is no padding
 * in 32-bit machine and 64-bit machine.
 * You should also modify the padding_check function.
 */
// 同一对无符号字段既能保存纪元时间也能保存时长，含义由调用方约定。
class utime_t {
public:
  // 整秒在前、纳秒在后，小端快速编解码依赖这两个字段连续排列。
  struct {
    // 两个字段各占四字节，秒内余量以纳秒计。
    __u32 tv_sec, tv_nsec;
  } tv;

 public:
  // 只有秒和纳秒均为零才是零值，亚秒时长仍为非零。
  bool is_zero() const {
    return (tv.tv_sec == 0) && (tv.tv_nsec == 0);
  }

  // 从纳秒字段拆出整秒，原地更新两部分。
  constexpr void normalize() {
    // 条件严格大于十亿，恰好十亿纳秒时不会进位。
    if (tv.tv_nsec > 1000000000ul) {
      // 把商计入秒数后再限制上界，余数仍单独保留。
      tv.tv_sec = cap_to_u32_max(tv.tv_sec + tv.tv_nsec / (1000000000ul));
      tv.tv_nsec %= 1000000000ul;
    }
  }

  // 最大规范时间由最大秒数和不足一秒的最大纳秒余量组成。
  static inline constexpr utime_t max() {
    return utime_t{time_t{std::numeric_limits<uint32_t>::max()}, 999'999'999ul};
  }

  // cons
  // 默认构造得到零秒零纳秒。
  constexpr utime_t() { tv.tv_sec = 0; tv.tv_nsec = 0; }
  // 先存入无符号字段再处理进位，调用方需保证输入可表示。
  constexpr utime_t(time_t s, int n) { tv.tv_sec = s; tv.tv_nsec = n; normalize(); }
  // 从协议结构读入两个小端字段。
  constexpr utime_t(const struct ceph_timespec &v) {
    decode_timeval(&v);
  }
  // 直接复制系统时间的秒和纳秒，依赖输入已规范化且秒数可表示。
  constexpr utime_t(const struct timespec v)
  {
    // NOTE: this is used by ceph_clock_now() so should be kept
    // as thin as possible.
    tv.tv_sec = v.tv_sec;
    tv.tv_nsec = v.tv_nsec;
  }
  // conversion from ceph::real_time/coarse_real_time
  // 仅接收能导出 timespec 的时钟，实际拆分交给对应时钟实现。
  template <typename Clock, typename std::enable_if_t<
            ceph::converts_to_timespec_v<Clock>>* = nullptr>
  explicit utime_t(const std::chrono::time_point<Clock>& t)
    : utime_t(Clock::to_timespec(t)) {} // forward to timespec ctor

  // 把时长分为整秒和不足一秒的余量，分别与零取较大值。
  template<class Rep, class Period>
  explicit utime_t(const std::chrono::duration<Rep, Period>& dur) {
    // 以计数类型和整数的公共类型比较，避免提前写入无符号字段。
    using common_t = std::common_type_t<Rep, int>;
    // 整秒转换舍弃小数部分，负的有符号结果按零保存。
    tv.tv_sec = std::max<common_t>(std::chrono::duration_cast<std::chrono::seconds>(dur).count(), 0);
    // 先转为纳秒再对一秒取余，避免把完整秒数重复计入。
    tv.tv_nsec = std::max<common_t>((std::chrono::duration_cast<std::chrono::nanoseconds>(dur) %
				     std::chrono::seconds(1)).count(), 0);
  }
// Crimson 分支按纪元拆分低分辨率系统时间，反向转换时按目标时钟精度截取。
#ifdef WITH_CRIMSON
  explicit utime_t(const seastar::lowres_system_clock::time_point& t) {
    tv.tv_sec = std::chrono::duration_cast<std::chrono::seconds>(
        t.time_since_epoch()).count();
    tv.tv_nsec = std::chrono::duration_cast<std::chrono::nanoseconds>(
        t.time_since_epoch() % std::chrono::seconds(1)).count();
  }
  explicit operator seastar::lowres_system_clock::time_point() const noexcept {
    using clock_t = seastar::lowres_system_clock;
    return clock_t::time_point{std::chrono::duration_cast<clock_t::duration>(
      std::chrono::seconds{tv.tv_sec} + std::chrono::nanoseconds{tv.tv_nsec})};
  }
#endif

  // 从 timeval 引用读取时间，微秒需换算为纳秒。
  utime_t(const struct timeval &v) {
    set_from_timeval(&v);
  }
  // 指针入口要求源结构非空，读取后不持有该指针。
  utime_t(const struct timeval *v) {
    set_from_timeval(v);
  }
  // 向调用方提供的 timespec 写出原始分量，保留纳秒精度。
  void to_timespec(struct timespec *ts) const {
    ts->tv_sec = tv.tv_sec;
    ts->tv_nsec = tv.tv_nsec;
  }
  // 把可表示的非负浮点秒数拆为两部分，转换到整数时截去尾数。
  void set_from_double(double d) {
    tv.tv_sec = (__u32)trunc(d);
    // 仅将扣除整秒后的部分放大十亿倍。
    tv.tv_nsec = (__u32)((d - (double)tv.tv_sec) * 1000000000.0);
  }

  // 将纪元时间转为 Ceph 实时时钟值，供对象修改时间等条件比较。
  ceph::real_time to_real_time() const {
    ceph_timespec ts;
    // 先按协议字段赋值，再由实时时钟组合两部分。
    encode_timeval(&ts);
    return ceph::real_clock::from_ceph_timespec(ts);
  }

  // accessors
  // 只返回整秒部分。
  constexpr time_t  sec()  const { return tv.tv_sec; }
  // 秒内纳秒整除一千得到微秒，舍弃不足一微秒的余量。
  constexpr long    usec() const { return tv.tv_nsec/1000; }
  // 取出秒内纳秒分量，不包含整秒。
  constexpr int     nsec() const { return tv.tv_nsec; }

  // ref accessors/modifiers
  // 返回可写秒字段，直接赋值不会执行上限检查。
  __u32&         sec_ref()  { return tv.tv_sec; }
  // 直接修改纳秒后由调用方负责进位。
  __u32&         nsec_ref() { return tv.tv_nsec; }

  // 先拓宽再乘十亿，返回包含整秒在内的总纳秒数。
  uint64_t to_nsec() const {
    return (uint64_t)tv.tv_nsec + (uint64_t)tv.tv_sec * 1000000000ull;
  }
  // 整秒折算为毫秒后加上秒内完整毫秒，不四舍五入。
  uint64_t to_msec() const {
    return (uint64_t)tv.tv_nsec / 1000000ull + (uint64_t)tv.tv_sec * 1000ull;
  }

  // 写出 timeval 时只能保留微秒精度。
  void copy_to_timeval(struct timeval *v) const {
    v->tv_sec = tv.tv_sec;
    v->tv_usec = tv.tv_nsec/1000;
  }
  // 读入 timeval 时将每微秒展开为一千纳秒。
  void set_from_timeval(const struct timeval *v) {
    tv.tv_sec = v->tv_sec;
    tv.tv_nsec = v->tv_usec*1000;
  }
  // 编译期检查对象没有额外填充，确保整块复制只覆盖两个时间字段。
  void padding_check() {
    static_assert(
      sizeof(utime_t) ==
        sizeof(tv.tv_sec) +
        sizeof(tv.tv_nsec)
      ,
      "utime_t have padding");
  }
  // 固定写入八字节，小端直接复制对象前八字节，其他平台依次编码秒和纳秒。
  void encode(ceph::buffer::list &bl) const {
#if defined(CEPH_LITTLE_ENDIAN)
    bl.append((char *)(this), sizeof(__u32) + sizeof(__u32));
#else
    using ceph::encode;
    encode(tv.tv_sec, bl);
    encode(tv.tv_nsec, bl);
#endif
  }
  // 小端直接复制八字节到对象，其他平台逐字段读取，均不校验纳秒范围或保证失败回滚。
  void decode(ceph::buffer::list::const_iterator &p) {
#if defined(CEPH_LITTLE_ENDIAN)
    p.copy(sizeof(__u32) + sizeof(__u32), (char *)(this));
#else
    using ceph::decode;
    decode(tv.tv_sec, p);
    decode(tv.tv_nsec, p);
#endif
  }

  // DENC 同样先处理秒再处理纳秒，保持与普通编解码一致的字段顺序。
  DENC(utime_t, v, p) {
    denc(v.tv.tv_sec, p);
    denc(v.tv.tv_nsec, p);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<utime_t> generate_test_instances();
  
  // 通过 ceph_timespec 的小端字段写出秒和纳秒，名称中的 timeval 不代表微秒。
  void encode_timeval(struct ceph_timespec *t) const {
    t->tv_sec = tv.tv_sec;
    t->tv_nsec = tv.tv_nsec;
  }
  // 利用协议字段的整数转换恢复主机值，直接接受原有纳秒分量。
  constexpr void decode_timeval(const struct ceph_timespec *t) {
    tv.tv_sec = t->tv_sec;
    tv.tv_nsec = t->tv_nsec;
  }

  // 按本地日历取当前分钟起点，丢弃秒和纳秒。
  utime_t round_to_minute() {
    struct tm bdt;
    time_t tt = sec();
    // 在调用线程提供的结构中展开本地时间。
    localtime_r(&tt, &bdt);
    bdt.tm_sec = 0;
    // 按本地时区把清零后的日历还原为纪元秒。
    tt = mktime(&bdt);
    return utime_t(tt, 0);
  }

  // 取本地整点，保留日期和小时。
  utime_t round_to_hour() {
    struct tm bdt;
    time_t tt = sec();
    // 先展开本地时间再清除分秒，避免假定本地整点与 UTC 整点对齐。
    localtime_r(&tt, &bdt);
    bdt.tm_sec = 0;
    bdt.tm_min = 0;
    // 按本地日历重新求秒数，返回对象的纳秒置零。
    tt = mktime(&bdt);
    return utime_t(tt, 0);
  }

  // 取本地日期的零点，不直接按固定天数取模。
  utime_t round_to_day() {
    struct tm bdt;
    time_t tt = sec();
    // 先确定本地年月日，再把时分秒全部清零。
    localtime_r(&tt, &bdt);
    bdt.tm_sec = 0;
    bdt.tm_min = 0;
    bdt.tm_hour = 0;
    // 由 mktime 解释调整后的本地时间，未单独检查失败返回值。
    tt = mktime(&bdt);
    return utime_t(tt, 0);
  }

  // cast to double
  // 合成浮点秒数，较大的整秒值可能使部分纳秒精度丢失。
  constexpr operator double() const {
    return (double)sec() + ((double)nsec() / 1000000000.0f);
  }
  // 按值生成可嵌入协议结构的秒和纳秒对。
  operator ceph_timespec() const {
    ceph_timespec ts;
    ts.tv_sec = sec();
    ts.tv_nsec = nsec();
    return ts;
  }

  // 把当前值当作相对时长让调用线程休眠。
  void sleep() const {
    struct timespec ts;
    to_timespec(&ts);
    // 不接收剩余时长也不检查返回码，被信号中断后不会自动补睡。
    nanosleep(&ts, NULL);
  }

  // output
  // 绝对时间按 UTC 输出到微秒，旧格式使用空格分隔日期和时间。
  std::ostream& gmtime(std::ostream& out, bool legacy_form=false) const;

  // output
  // 绝对时间输出九位小数，较短时长仍按微秒输出。
  std::ostream& gmtime_nsec(std::ostream& out) const;

  // output
  // 绝对时间按 UTC 生成去除行尾换行的日历文本。
  std::ostream& asctime(std::ostream& out) const;

  // 按本地时间输出，旧格式省略时区偏移。
  std::ostream& localtime(std::ostream& out, bool legacy_form=false) const;

  // 通过外部日期程序解析并回填结果，启动或读取失败返回负值。
  static int invoke_date(const std::string& date_str, utime_t *result);

  // 日期解析成功返回零，epoch 须可写，纳秒及两个文本输出可按需省略。
  static int parse_date(const std::string& date, uint64_t *epoch, uint64_t *nsec,
                        std::string *out_date=nullptr,
			std::string *out_time=nullptr);

  // 先在局部变量里解析，只有成功才替换当前对象。
  bool parse(const std::string& s) {
    uint64_t epoch, nsec;
    int r = parse_date(s, &epoch, &nsec);
    // 解析失败向调用方返回假，原有时间不变。
    if (r < 0) {
      return false;
    }
    // 把宽整数结果交给窄字段构造函数，此处没有额外范围检查。
    *this = utime_t(epoch, nsec);
    return true;
  }
};
// 为普通缓冲链和 DENC 两种调用方式注册同一时间类型。
WRITE_CLASS_ENCODER(utime_t)
WRITE_CLASS_DENC(utime_t)

// arithmetic operators
// 先用宽整数累加秒数，再由构造函数处理纳秒之和。
inline utime_t operator+(const utime_t& l, const utime_t& r) {
  __u64 sec = (__u64)l.sec() + r.sec();
  return utime_t(cap_to_u32_max(sec), l.nsec() + r.nsec());
}
// 原地相加时先限制秒数上界，再处理可能产生进位的余量。
inline utime_t& operator+=(utime_t& l, const utime_t& r) {
  l.sec_ref() = cap_to_u32_max((__u64)l.sec() + r.sec());
  l.nsec_ref() += r.nsec();
  // 纳秒相加后复用严格大于十亿的进位条件。
  l.normalize();
  return l;
}
// 按浮点秒数增加时长，整秒转为无符号值前应保证非负且可表示。
inline utime_t& operator+=(utime_t& l, double f) {
  double fs = trunc(f);
  // 小数部分换算成纳秒后按整数精度累加。
  double ns = (f - fs) * 1000000000.0;
  l.sec_ref() = cap_to_u32_max(l.sec() + (__u64)fs);
  l.nsec_ref() += (long)ns;
  // 合并两次写入后再处理纳秒进位。
  l.normalize();
  return l;
}

// 纳秒不足时从秒借一，结果用无符号字段保存，负时间差不会自动截为零。
inline utime_t operator-(const utime_t& l, const utime_t& r) {
  return utime_t( l.sec() - r.sec() - (l.nsec()<r.nsec() ? 1:0),
                  l.nsec() - r.nsec() + (l.nsec()<r.nsec() ? 1000000000:0) );
}
// 原地减去时间分量，调用方应先确认差值非负。
inline utime_t& operator-=(utime_t& l, const utime_t& r) {
  l.sec_ref() -= r.sec();
  // 本身余量足够时直接相减，包括两者相等的情况。
  if (l.nsec() >= r.nsec())
    l.nsec_ref() -= r.nsec();
  else {
    // 余量不足时补一秒的纳秒数，并在整秒字段扣掉借位。
    l.nsec_ref() += 1000000000L - r.nsec();
    l.sec_ref()--;
  }
  return l;
}
// 按浮点秒数扣减，先拆出整秒再把小数换成整数纳秒。
inline utime_t& operator-=(utime_t& l, double f) {
  double fs = trunc(f);
  double ns = (f - fs) * 1000000000.0;
  l.sec_ref() -= (long)fs;
  long nsl = (long)ns;
  // 只要截断后的纳秒差项非零就先借一秒，即使原余量足够。
  if (nsl) {
    l.sec_ref()--;
    l.nsec_ref() = 1000000000L + l.nsec_ref() - nsl;
  }
  // 多借的秒由进位逻辑归还，余量恰为十亿时仍保留这种表示。
  l.normalize();
  return l;
}


// comparators
// 先比较秒数，仅在同秒时比较纳秒。
inline bool operator>(const utime_t& a, const utime_t& b)
{
  return (a.sec() > b.sec()) || (a.sec() == b.sec() && a.nsec() > b.nsec());
}
// 排除严格较晚的情形，保留相等边界。
inline bool operator<=(const utime_t& a, const utime_t& b)
{
  return !(operator>(a, b));
}
// 按秒和纳秒的字典序判断是否更早。
inline bool operator<(const utime_t& a, const utime_t& b)
{
  return (a.sec() < b.sec()) || (a.sec() == b.sec() && a.nsec() < b.nsec());
}
// 排除严格较早的情形，相同时也成立。
inline bool operator>=(const utime_t& a, const utime_t& b)
{
  return !(operator<(a, b));
}

// 逐字段判断相等，因此一秒零纳秒与零秒十亿纳秒比较不等。
inline bool operator==(const utime_t& a, const utime_t& b)
{
  return a.sec() == b.sec() && a.nsec() == b.nsec();
}
// 任一分量不同即判为不等，比较之前不做进位。
inline bool operator!=(const utime_t& a, const utime_t& b)
{
  return a.sec() != b.sec() || a.nsec() != b.nsec();
}


// output

// ostream
// 默认流输出沿用本地时间格式及其时长判断。
inline std::ostream& operator<<(std::ostream& out, const utime_t& t)
{
  return t.localtime(out);
}

// 明确将输入视为时长，合并秒和纳秒交给统一的时长格式化函数。
inline std::string utimespan_str(const utime_t& age) {
  auto age_ts = ceph::timespan(age.nsec()) + std::chrono::seconds(age.sec());
  return ceph::timespan_str(age_ts);
}

#endif
