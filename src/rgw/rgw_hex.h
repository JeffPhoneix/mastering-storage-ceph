// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cctype>
#include <cerrno>
#include <ranges>

// 把字节序列写成小写十六进制，供签名、令牌和对象摘要等文本字段使用。
inline auto
buf_to_hex(
    std::ranges::input_range auto&& in,
    std::output_iterator<char> auto out)
{
  // 固定使用小写字母，保持相同输入的编码形式一致。
  static constexpr char hexits[] = "0123456789abcdef";
  // 顺序消费输入，每个元素向输出写入两个字符。
  for (const auto c_ : std::forward<decltype(in)>(in)) {
    // 先收窄为无符号字节，避免有符号字符右移时扩展符号位。
    const auto c = static_cast<std::uint8_t>(c_);
    // 先写高四位再写低四位，前导零也会保留。
    for (const auto digit : {c >> 4, c & 0xf}) {
      // 每写一位就推进输出迭代器，调用方负责提供足够空间。
      *out++ = hexits[digit];
    }
  }
  // 返回最后一位之后的位置，范围版本不附加终止符。
  return out;
}

// 固定长度数组版本额外预留一字节，结果可作为零结尾文本使用。
template <size_t N>
inline std::array<char, N * 2 + 1>
buf_to_hex(const std::array<unsigned char, N>& buf)
{
  // 空输入只返回终止符。
  if constexpr (N == 0) {
    return std::array<char, 1>{'\0'};
  }

  // 每个源字节占两个字符，末位留给零。
  std::array<char, N * 2 + 1> hex_dest;
  // 复用顺序编码后显式封闭字符串。
  buf_to_hex(buf, hex_dest.begin());
  hex_dest[hex_dest.size() - 1] = '\0';
  return hex_dest;
}

// 将单个十六进制字符转为四位数值，非法字符返回负错误码。
static inline int hexdigit(char c)
{
  // 数字字符直接映射到零至九。
  if (c >= '0' && c <= '9')
    return (c - '0');
  // 先统一字母大小写，再接受十至十五对应的六个字母。
  c = toupper(c);
  if (c >= 'A' && c <= 'F')
    return c - 'A' + 0xa;
  // 非十六进制字符不能组成输出字节。
  return -EINVAL;
}

// 成对解码零结尾文本，成功返回写入字节数，失败不撤销已写内容。
static inline int hex_to_buf(const char *hex, char *buf, int len)
{
  // 以完整字节统计输出进度，输入指针每轮前进两个字符。
  int i = 0;
  const char *p = hex;
  // 遇到字符串结尾即停止，不给二进制结果追加终止符。
  while (*p) {
    // 写入当前字节前检查输出上限，容量不足时保留此前的结果。
    if (i >= len)
      return -EINVAL;
    // 校验高位前已清空当前槽位，错误返回时不能依赖其原值。
    buf[i] = 0;
    // 第一个字符决定目标字节的高四位。
    int d = hexdigit(*p);
    // 高位非法时直接传递字符转换错误。
    if (d < 0)
      return d;
    // 暂存高位，低位检查失败时这里可能只写入了半个字节。
    buf[i] = d << 4;
    p++;
    // 高位后立刻结束说明输入长度为奇数。
    if (!*p)
      return -EINVAL;
    // 第二个字符补齐低四位。
    d = hexdigit(*p);
    // 低位非法时不能把当前字节计入成功长度。
    if (d < 0)
      return d;
    // 两个半字节互不重叠，合并后才推进输出位置。
    buf[i] += d;
    i++;
    p++;
  }
  // 返回完整字节数，空输入对应零。
  return i;
} /* hex_to_buf */
