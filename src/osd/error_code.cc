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
// 在 Boost 错误类别接口上补充 Ceph 的负返回值转换，供新旧调用接口共用。
class osd_error_category : public ceph::converting_category {
public:
  // 类别本身不保存请求状态，具体编号由每个错误码携带。
  osd_error_category(){}
  // 提供区分错误来源的稳定名称。
  const char* name() const noexcept override;
  // 调用者应使用返回的指针，已知消息可直接引用常量。
  const char* message(int ev, char*, std::size_t) const noexcept override;
  // 为需要持有消息的调用者返回独立字符串。
  std::string message(int ev) const override;
  // 决定将错误码转换为默认条件时保留哪个类别。
  boost::system::error_condition default_error_condition(int ev) const noexcept
    override;
  // 允许调用者用通用条件判断专用 OSD 错误。
  bool equivalent(int ev, const boost::system::error_condition& c) const
    noexcept override;
  // 保留基类以错误码和条件编号为参数的反向比较重载。
  using ceph::converting_category::equivalent;
  // 按 Ceph 整数接口的符号约定还原返回值。
  int from_code(int ev) const noexcept override;
};
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 同号错误在不同类别下含义可能不同，输出时用 osd 标识来源。
const char* osd_error_category::name() const noexcept {
  return "osd";
}

// 已知编号直接返回静态文本，只有回退到系统消息时才使用调用方缓冲区。
const char* osd_error_category::message(int ev, char* buf,
					std::size_t len) const noexcept {
  // 零表示成功，即使没有可写空间也能返回固定文本。
  if (ev == 0)
    return "No error";

  // 先识别协议专用编号，避免同值的系统错误覆盖快照、阻止名单或数据比较语义。
  switch (static_cast<osd_errc>(ev)) {
  case osd_errc::old_snapc:
    return "ORDERSNAP flag set; writer has old snapc";
  case osd_errc::blocklisted:
    return "Blocklisted";
  case osd_errc::cmpext_mismatch:
    return "CmpExt mismatch";
  }

  // 未知编号在长度为零时原样返回缓冲区指针，不写入终止符。
  if (len) {
    // 其余编号交给 Ceph 的系统错误描述函数。
    auto s = cpp_strerror(ev);
    // 预留一字节，截断时按实际复制长度定位字符串末尾。
    auto n = s.copy(buf, len - 1);
    *(buf + n) = '\0';
  }
  return buf;
}

// 字符串重载沿用相同的专用消息，回退时无需按外部缓冲区长度截断。
std::string osd_error_category::message(int ev) const {
  // 成功值单列，避免进入系统错误格式化路径。
  if (ev == 0)
    return "No error";

  // 匹配枚举的确切值，带位置偏移的比较失败须先由客户端归一化。
  switch (static_cast<osd_errc>(ev)) {
  case osd_errc::old_snapc:
    return "ORDERSNAP flag set; writer has old snapc";
  case osd_errc::blocklisted:
    return "Blocklisted";
  case osd_errc::cmpext_mismatch:
    return "CmpExt mismatch";
  }

  // 未命中专用编号时返回完整的系统错误描述。
  return cpp_strerror(ev);
}

// 选择默认条件的类别，通用条件的等价比较另由 equivalent 决定。
boost::system::error_condition osd_error_category::default_error_condition(int ev) const noexcept {
  // 三个专用值保留原编号和类别，调用方仍能区分各自的具体原因。
  if (ev == static_cast<int>(osd_errc::old_snapc) ||
      ev == static_cast<int>(osd_errc::blocklisted) ||
      ev == static_cast<int>(osd_errc::cmpext_mismatch))
    return { ev, *this };
  else
    // 普通编号沿用原值，改用通用类别参与条件比较。
    return { ev, boost::system::generic_category() };
}

// 按调用方要比较的通用条件解释专用编号，不改写原错误码。
bool osd_error_category::equivalent(int ev, const boost::system::error_condition& c) const noexcept {
  switch (static_cast<osd_errc>(ev)) {
  case osd_errc::old_snapc:
      // 快照上下文过旧可按参数无效判断。
      return c == boost::system::errc::invalid_argument;
  case osd_errc::blocklisted:
      // 阻止名单拒绝对应操作不被允许。
      return c == boost::system::errc::operation_not_permitted;
  case osd_errc::cmpext_mismatch:
      // 数据比较不一致可按操作取消判断，偏移量不参与比较。
      return c == boost::system::errc::operation_canceled;
  }
  // 其他编号用默认条件同时核对类别和值。
  return default_error_condition(ev) == c;
}

// 从正错误编号还原 Ceph 负返回值，零仍为成功。
int osd_error_category::from_code(int ev) const noexcept {
  return -ev;
}

// 所有构造入口都引用同一静态对象，使类别身份在多次调用间保持一致。
const boost::system::error_category& osd_category() noexcept {
  static const osd_error_category c;
  return c;
}
