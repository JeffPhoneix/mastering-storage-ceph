// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <iosfwd>
#include <iterator>
#include <fmt/ostream.h>
#include "dout.h"

/// \file dout_fmt.h
///
/// \brief dout macros to format log statements with libfmt
///
/// A set of dout macros taking a format string and its corresponding argument
/// list. Log output is written directly to the underlying std::ostream by
/// fmt::print() rather than exposing the stream for ostream operator
/// chaining.

// work around "warning: value computed is not used" with default dout_prefix
// 接收前缀表达式的结果，使自定义前缀的流写入在正文格式化前完成。
inline void dout_fmt_use_prefix(std::ostream&) {}

// 用指定子系统过滤，命中后把前缀和格式化正文写进同一条目并提交。
#define lsubdout_fmt(cct, sub, v, ...) \
  dout_impl(cct, ceph_subsys_##sub, v) \
  dout_fmt_use_prefix(dout_prefix); \
  fmt::print(*_dout, __VA_ARGS__); \
  *_dout << dendl

// 使用文件默认子系统，格式参数只在收集分支内求值。
#define ldout_fmt(cct, v, ...) \
  dout_impl(cct, dout_subsys, v) \
  dout_fmt_use_prefix(dout_prefix); \
  fmt::print(*_dout, __VA_ARGS__); \
  *_dout << dendl

// 从调用点的默认上下文取得日志配置，沿用显式上下文入口的提交步骤。
#define dout_fmt(v, ...) \
  ldout_fmt((dout_context), v, __VA_ARGS__)

// 空提供者跳过整条消息，否则按对象的动态子系统过滤，再写前缀和正文。
#define ldpp_dout_fmt(dpp, v, ...) \
  if (decltype(auto) pdpp = (dpp); pdpp) { /* workaround -Wnonnull-compare for 'this' */ \
    dout_impl(pdpp->get_cct(), ceph::dout::need_dynamic(pdpp->get_subsys()), v) \
    pdpp->gen_prefix(*_dout); \
    fmt::print(*_dout, __VA_ARGS__); \
    *_dout << dendl; \
  }
