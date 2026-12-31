// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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
#ifndef CEPH_ERRORCODE32_H
#define CEPH_ERRORCODE32_H

#include "encoding.h"
#include "int_types.h"
#include "platform_errno.h"

namespace ceph {
  class Formatter;
}

// 消息对象保存本机结果码，只在跨平台传输的边界转换编号。
struct errorcode32_t {
  // 固定为有符号的四字节整数，能表示负的 errno。
  using code_t = __s32;
  // 直接读取该字段得到本机编号，不能再做一次接收转换。
  code_t code;

  // 默认结果为零，消息可在填入实际结果前先构造。
  errorcode32_t() : code(0) {}
  // 从本机整数构造时保留原值，发送时才查平台映射。
  // cppcheck-suppress noExplicitConstructor
  explicit errorcode32_t(code_t i) : code(i) {}

  // 让消费者按普通整数判断结果的正负。
  operator code_t() const  { return code; }
  // 对非常量对象取址得到内部整数的地址，写入者须使用本机编号。
  code_t* operator&()      { return &code; }
  // 复用消息时直接替换本机结果，返回自身以支持连续赋值。
  errorcode32_t& operator=(code_t i) {
    code = i;
    return *this;
  }
  // 相等和排序都按当前保存的有符号整数比较。
  bool operator==(const errorcode32_t&) const = default;
  auto operator<=>(const errorcode32_t&) const = default;

  // 回复头单独打包时也可取出协议编号，原对象仍可供本机读取。
  inline code_t get_host_to_wire() const {
    // 无需映射的平台由 platform_errno.h 直接返回原值。
    return hostos_to_ceph_errno(code);
  }

  // 从已经读出的协议整数恢复本机编号，字节序由外层解码负责。
  inline void set_wire_to_host(code_t wire_code) {
    code = ceph_to_hostos_errno(wire_code);
  }

  // 向调用者的缓冲链追加一个结果码，不另写类型或长度。
  void encode(ceph::buffer::list &bl) const {
    using ceph::encode;
    // 先转换编号到局部变量，避免重复编码改变消息内的结果。
    auto new_code = get_host_to_wire();
    // 交给整数编码器写入四字节小端值。
    encode(new_code, bl);
  }
  // 从当前迭代位置读取结果，成功后迭代器指向下一字段。
  void decode(ceph::buffer::list::const_iterator &bl) {
    using ceph::decode;
    code_t newcode;
    // 先读临时整数，输入不足抛错时不会覆盖原有结果。
    decode(newcode, bl);
    // 完整读取后才把协议编号转换并写回对象。
    set_wire_to_host(newcode);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<errorcode32_t> generate_test_instances();
};
// 使消息的通用编解码调用能找到上述成员实现。
WRITE_CLASS_ENCODER(errorcode32_t)

#endif
