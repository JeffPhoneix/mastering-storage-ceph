// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <concepts>
#include <iosfwd>

// 仅当对象能以输出流为参数调用 print 且结果恰为 void 时才满足约束。
template<typename T>
concept HasPrint = requires(T t, std::ostream& u) {
  { t.print(u) } -> std::same_as<void>;
};

// 为满足约束的类型提供流插入入口，沿用类型自身的输出规则。
template<typename T> requires HasPrint<T>
static inline std::ostream& operator<<(std::ostream& out, T&& t)
{
  // 以具名对象调用成员函数，直接写入传入的流。
  t.print(out);
  // 返回同一个流，使后续插入操作沿用其状态。
  return out;
}
