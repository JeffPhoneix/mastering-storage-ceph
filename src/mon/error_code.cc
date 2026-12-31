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

#include <string>

#include "common/error_code.h"
#include "common/errno.h"
#include "error_code.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"

namespace bs = boost::system;

// 把 Monitor 回复的错误接入 Boost.System，并支持转回 Ceph 的负错误码。
class mon_error_category : public ceph::converting_category {
public:
  // 类别实例不保存单次请求状态，可由所有回复共享。
  mon_error_category(){}
  // 提供错误来源的短名称。
  const char* name() const noexcept override;
  // 允许调用方提供有限长度的消息缓冲区。
  const char* message(int ev, char*, std::size_t) const noexcept override;
  // 返回由调用方持有的完整错误文本。
  std::string message(int ev) const override;
  // 将相同编号映射为通用错误条件。
  bs::error_condition default_error_condition(int ev) const noexcept
    override;
  // 支持用通用错误条件匹配 Monitor 错误码。
  bool equivalent(int ev, const bs::error_condition& c) const
    noexcept override;
  // 保留基类提供的另一方向的等价比较。
  using ceph::converting_category::equivalent;
  // 供需要整数返回码的 Ceph 接口恢复负号。
  int from_code(int ev) const noexcept override;
};

// 用固定名称标识 Monitor 返回的错误。
const char* mon_error_category::name() const noexcept {
  return "mon";
}

// 返回错误描述指针，零值可直接返回常量字符串。
const char* mon_error_category::message(int ev, char* buf,
					std::size_t len) const noexcept {
  // 成功时不写调用方缓冲区，调用者应使用实际返回的指针。
  if (ev == 0)
    return "No error";

  // 长度为零时跳过写入，也避免无符号长度减一发生下溢。
  if (len) {
    // 用与字符串重载相同的错误号解释生成文本。
    auto s = cpp_strerror(ev);
    // 预留一个字节，按实际复制的字节数补上结束符。
    auto n = s.copy(buf, len - 1);
    *(buf + n) = '\0';
  }
  return buf;
}

// 为不提供缓冲区的调用者构造完整描述。
std::string mon_error_category::message(int ev) const {
  // 零值单独表示成功，其他值按系统错误号解释。
  if (ev == 0)
    return "No error";

  return cpp_strerror(ev);
}

// 保留错误号并切换到通用类别，让上层能按标准条件分支。
bs::error_condition
mon_error_category::default_error_condition(int ev) const noexcept {
  return { ev, bs::generic_category() };
}

// 先映射为默认条件再比较，避免仅凭编号跨类别判等。
bool mon_error_category::equivalent(int ev,const bs::error_condition& c) const noexcept {
  return default_error_condition(ev) == c;
}

// MonClient 构造错误码时已将负回复取反，这里恢复原返回值。
int mon_error_category::from_code(int ev) const noexcept {
  return -ev;
}

// 复用同一静态实例，让不同请求的错误码引用同一类别对象。
const bs::error_category& mon_category() noexcept {
  static const mon_error_category c;
  return c;
}
#pragma GCC diagnostic pop
#pragma clang diagnostic pop
