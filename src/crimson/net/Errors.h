// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <system_error>

namespace crimson::net {

// 网络协议错误按独立类别解释，数值相同的系统错误不自动等价。
/// net error codes
enum class error {
  // 零值构成无错误的错误码。
  success = 0,
  // 表示建连横幅不符合预期。
  bad_connect_banner,
  // 对端通告地址与握手期望不符时可用此码拒绝连接。
  bad_peer_address,
  // 握手协商失败及帧拆解失败都可能走这一错误路径。
  negotiation_failure,
  // 套接字在读足指定字节前已到流尾。
  read_eof,
  // 保留给消息损坏情形，不能据此推断所有帧校验失败均返回此码。
  corrupted_message,
  // 异步等待后协议状态已改变时，可用此错误终止旧流程。
  protocol_aborted,
};

// 取得整个进程共用的网络错误类别，供错误码与条件比较。
/// net error category
const std::error_category& net_category();

// 将枚举显式包装为可交给系统异常的错误码。
inline std::error_code make_error_code(error e)
{
  // 保留原枚举数值并附上网络类别。
  return {static_cast<int>(e), net_category()};
}

// 构造可与异常所携错误码匹配的条件。
inline std::error_condition make_error_condition(error e)
{
  // 条件与错误码使用同一类别，无需映射到系统错误号。
  return {static_cast<int>(e), net_category()};
}

} // namespace crimson::net

namespace std {

// 特化只启用到错误条件的隐式转换，构造错误码仍可调用上面的工厂。
/// enables implicit conversion to std::error_condition
template <>
struct is_error_condition_enum<crimson::net::error> : public true_type {};

} // namespace std
