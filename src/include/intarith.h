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

#ifndef CEPH_INTARITH_H
#define CEPH_INTARITH_H

#include <bit>
#include <climits>
#include <concepts>
#include <type_traits>

// 按非负总量和正的每份容量计算份数，调用方须确保加上余量后仍可表示。
template<typename T, typename U>
constexpr inline std::make_unsigned_t<std::common_type_t<T, U>> div_round_up(T n, U d) {
  // 除前先加上 d 减一，让不足一份的尾部也占一份。
  return (n + d - 1) / d;
}

// 对非负位置按任意正粒度向下取整，结果仍以原位置的单位计。
template<typename T, typename U>
constexpr inline std::make_unsigned_t<std::common_type_t<T, U>> round_down_to(T n, U d) {
  // 扣掉当前块内偏移即可回到块首。
  return n - n % d;
}

// 求覆盖非负长度的最小整块长度，粒度不必是二的幂。
template<typename T, typename U>
constexpr inline std::make_unsigned_t<std::common_type_t<T, U>> round_up_to(T n, U d) {
  // 余数为零时保留原长度，否则补到下一边界，计算中须容得下加法。
  return (n % d ? (n + d - n % d) : n);
}

// 按每份 2 的 y 次方个单位向上取整，移位量须使整型左移和后续加法有效。
template<typename T, typename U>
constexpr inline std::make_unsigned_t<std::common_type_t<T, U>> shift_round_up(T x, U y) {
  // 先补足可能被右移舍弃的尾数，再取高位作为份数。
  return (x + (1 << y) - 1) >> y;
}

/*
 * Wrappers for various sorts of alignment and rounding.  The "align" must
 * be a power of 2.  Often times it is a block, sector, or page.
 */

/*
 * return x rounded down to an align boundary
 * eg, p2align(1200, 1024) == 1024 (1*align)
 * eg, p2align(1024, 1024) == 1024 (1*align)
 * eg, p2align(0x1234, 0x100) == 0x1200 (0x12*align)
 * eg, p2align(0x5600, 0x100) == 0x5600 (0x56*align)
 */
// 对齐粒度须为正的二次幂，取负得到清除块内偏移的掩码。
template<typename T>
constexpr inline T p2align(T x, T align) {
  return x & -align;
}

/*
 * return whether x is aligned with (align)
 * eg, p2aligned(1200, 1024) ==> false
 * eg, p2aligned(1024, 1024) ==> true
 * eg, p2aligned(0x1234, 0x100) ==> false
 * eg, p2aligned(0x5600, 0x100) ==> true
 */
// 向下对齐后位置不变，说明低位没有块内偏移。
template<typename T>
constexpr inline bool p2aligned(T x, T align) {
  return p2align(x, align) == x;
}

/*
 * return x % (mod) align
 * eg, p2phase(0x1234, 0x100) == 0x34 (x-0x12*align)
 * eg, p2phase(0x5600, 0x100) == 0x00 (x-0x56*align)
 */
// 用粒度减一保留低位，得到从本块起点算起的偏移。
template<typename T>
constexpr inline T p2phase(T x, T align) {
  return x & (align - 1);
}

/*
 * return how much space is left in this block (but if it's perfectly
 * aligned, return 0).
 * eg, p2nphase(0x1234, 0x100) == 0xcc (0x13*align-x)
 * eg, p2nphase(0x5600, 0x100) == 0x00 (0x56*align-x)
 */
// 取负后截取低位得到补齐量，已对齐时无需再补。
template<typename T>
constexpr inline T p2nphase(T x, T align) {
  return -x & (align - 1);
}

/*
 * return how much space is left in this block,
 * when perfectly aligned, return whole block
 * eg, p2remain(0x1234, 0x100) == 0xcc
 * eg, p2remain(0x5600, 0x100) == 0x100
 */
// 从当前位置算到本块末尾可用的长度，位于块首时可以使用整块。
template<typename T>
constexpr inline T p2remain(T x, T align) {
  return align - p2phase(x, align);
}

/*
 * return x rounded up to an align boundary
 * eg, p2roundup(0x1234, 0x100) == 0x1300 (0x13*align)
 * eg, p2roundup(0x5600, 0x100) == 0x5600 (0x56*align)
 */
// 在负方向清除低位再取反向值，使用有符号数时取负和结果都须可表示。
template<typename T>
constexpr inline T p2roundup(T x, T align) {
  return -(-x & -align);
}

// count bits (set + any 0's that follow)
// 按无符号位模式计算最高有效位及其以下的总位数，零需要零位。
template<std::integral T>
unsigned cbits(T v) {
  // 从类型总位数扣除前导零，负数转换后最高位为一。
  return (sizeof(v) * CHAR_BIT) - std::countl_zero(std::make_unsigned_t<T>(v));
}

#endif
