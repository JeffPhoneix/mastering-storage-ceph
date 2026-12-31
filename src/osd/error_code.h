// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <boost/system/error_code.hpp>

#include "include/rados.h"

#include "include/err.h"

// 返回共享的 OSD 错误类别，供 Objecter 给负返回值取反后标明来源。
const boost::system::error_category& osd_category() noexcept;

// Since the OSD mostly uses POSIX error codes plus a couple
// additions, this will be a degenerate error category for now that
// mostly forwards to POSIX.

// 枚举保存正值，解释这些编号时须保留 OSD 类别，以免套用同号系统错误的含义。
enum class osd_errc {
  // 写请求要求检查快照顺序时，提交的快照上下文序号落后于对象记录。
  old_snapc = 85,  /* ORDERSNAP flag set; writer has old snapc*/
  // OSD 依据映射中的阻止名单拒绝请求。
  blocklisted = 108, /* blocklisted */
  // 比较失败统一用此基值表示，首个不匹配位置由 Objecter 从原始返回值另行解出。
  cmpext_mismatch = MAX_ERRNO /* cmpext failed */
};

namespace boost::system {
// 允许 Boost 将枚举隐式构造成携带 OSD 类别的错误码。
template<>
struct is_error_code_enum<::osd_errc> {
  static const bool value = true;
};

// 禁止把同一枚举隐式当作错误条件，调用者须明确选择比较方式。
template<>
struct is_error_condition_enum<::osd_errc> {
  static const bool value = false;
};
}

//  implicit conversion:
// 保留专用编号，之后仍能按 OSD 语义取消息或转换为负返回值。
inline boost::system::error_code make_error_code(osd_errc e) noexcept {
  return { static_cast<int>(e), osd_category() };
}

// explicit conversion:
// 显式构造同类别条件，不经过通用错误条件的等价映射。
inline boost::system::error_condition make_error_condition(osd_errc e) noexcept {
  return { static_cast<int>(e), osd_category() };
}
