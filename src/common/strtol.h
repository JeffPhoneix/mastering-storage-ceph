// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_STRTOL_H
#define CEPH_COMMON_STRTOL_H

#include <charconv>
#include <cinttypes>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>


namespace ceph {
// Wrappers around std::from_chars.
//
// Why do we want this instead of strtol and friends? Because the
// string doesn't have to be NUL-terminated! (Also, for a lot of
// purposes, just putting a string_view in and getting an optional out
// is friendly.)
//
// Returns the found number on success. Returns an empty optional on
// failure OR on trailing characters.
// Sadly GCC < 11 is missing the floating point versions.
// 在视图边界内按指定进制读取整数，要求所有字节都属于该数。
template<typename T>
auto parse(std::string_view s, int base = 10)
  -> std::enable_if_t<std::is_integral_v<T>, std::optional<T>>
{
  T t;
  // 显式给出尾后地址，可安全解析没有终止符的子区间。
  auto r = std::from_chars(s.data(), s.data() + s.size(), t, base);
  // 数值越界、无数字或留下后缀都以空结果表示。
  if ((r.ec != std::errc{}) || (r.ptr != s.data() + s.size())) {
    return std::nullopt;
  }
  return t;
}

// As above, but succeed on trailing characters and trim the supplied
// string_view to remove the parsed number. Set the supplied
// string_view to empty if it ends with the number.
// 解析整数前缀并把调用方视图推进到尚未消费的部分。
template<typename T>
auto consume(std::string_view& s, int base = 10)
  -> std::enable_if_t<std::is_integral_v<T>, std::optional<T>>
{
  T t;
  // 返回指针同时给出下一字段的位置。
  auto r = std::from_chars(s.data(), s.data() + s.size(), t, base);
  // 无法转换或溢出时保留输入视图，允许调用方另选解析方式。
  if (r.ec != std::errc{})
    return std::nullopt;

  // 恰好耗尽时重置为空视图。
  if (r.ptr == s.data() + s.size()) {
    s = std::string_view{};
  } else {
    // 只移除已确认的数字前缀，分隔符留给调用方。
    s.remove_prefix(r.ptr - s.data());
  }
  return t;
}
} // namespace ceph

// 接受大小写无关的布尔词或十进制整数，布尔词分支不清空旧错误。
bool strict_strtob(std::string_view str, std::string *err);

// 按指定进制解析有符号整数，底层要求可按 C 字符串读取的存储。
long long strict_strtoll(std::string_view str, int base, std::string *err);

// 沿用无符号库函数的符号规则，失败与合法零由错误字符串区分。
unsigned long long strict_strtoull(std::string_view str, int base, std::string *err);

// 在长整数解析后再检查目标整数范围。
int strict_strtol(std::string_view str, int base, std::string *err);

// 按双精度转换到空字符，范围错误写入调用方字符串。
double strict_strtod(std::string_view str, std::string *err);

// 按单精度范围检查上溢和下溢。
float strict_strtof(std::string_view str, std::string *err);

// 按二进制倍率解析无符号容量，负数会被拒绝。
uint64_t strict_iecstrtoll(std::string_view str, std::string *err);

// 按目标类型检查移位后的范围，允许带或不带小写 i 的容量前缀。
template<typename T>
T strict_iec_cast(std::string_view str, std::string *err);

// 大写单位按千的幂缩放，配置整数使用这条路径。
template<typename T>
T strict_si_cast(std::string_view str, std::string *err);

/* On enter buf points to the end of the buffer, e.g. where the least
 * significant digit of the input number will be printed. Returns pointer to
 * where the most significant digit were printed, including zero padding.
 * Does NOT add zero at the end of buffer, this is responsibility of the caller.
 */
// 从尾后地址向低地址写无符号数字，调用者须提供足够空间和有效进制。
template<typename T, const unsigned base = 10, const unsigned width = 1>
static inline
char* ritoa(T u, char *buf)
{
  // 字符表只覆盖十六进制以内的数字，算法不生成负号。
  static_assert(std::is_unsigned_v<T>, "signed types are not supported");
  static_assert(base <= 16, "extend character map below to support higher bases");
  unsigned digits = 0;
  // 每轮取最低位并向前写一字节，商留给下一轮。
  while (u) {
    *--buf = "0123456789abcdef"[u % base];
    u /= base;
    digits++;
  }
  // 位数不足时向高位补零，输入零时完全由最小宽度决定输出。
  while (digits++ < width)
    *--buf = '0';
  // 返回有效区间起点，尾部终止符由调用方安排。
  return buf;
}

#endif
