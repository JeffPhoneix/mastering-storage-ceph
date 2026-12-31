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

// 返回 Monitor 专用错误类别，使调用者能区分同一错误号的来源。
const boost::system::error_category& mon_category() noexcept;

// The Monitor, like the OSD, mostly replies with POSIX error codes.

// 保留独立的错误码类型，当前没有额外定义的具名错误值。
enum class mon_errc {
};

namespace boost::system {
// 允许 Boost.System 将该枚举识别为可转换的错误码。
template<>
struct is_error_code_enum<::mon_errc> {
  static const bool value = true;
};

// 不启用枚举到错误条件的自动转换，需要时可直接调用下方工厂。
template<>
struct is_error_condition_enum<::mon_errc> {
  static const bool value = false;
};
}

//  explicit conversion:
// 按枚举原值构造带 Monitor 类别的错误码，此处不改变正负号。
inline boost::system::error_code make_error_code(mon_errc e) noexcept {
  return { static_cast<int>(e), mon_category() };
}

// implicit conversion:
// 显式调用得到的是 Monitor 类别的条件，默认条件映射则使用通用类别。
inline boost::system::error_condition make_error_condition(mon_errc e) noexcept {
  return { static_cast<int>(e), mon_category() };
}
