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

#include "Errors.h"

namespace crimson::net {

// 提供地址稳定的错误类别，使各分片构造的网络错误可按同一类别比较。
const std::error_category& net_category()
{
  // 将整数到描述的映射限制在此类别内部。
  struct category : public std::error_category {
    // 返回固定类别名，标明错误来自 Crimson 网络层。
    const char* name() const noexcept override {
      return "crimson::net";
    }

    // 按网络枚举解释标准错误接口传入的整数。
    std::string message(int ev) const override {
      // 逐项区分握手、读流和协议退出原因，供系统异常生成说明。
      switch (static_cast<error>(ev)) {
        case error::success:
          return "success";
        case error::bad_connect_banner:
          return "bad connect banner";
        case error::bad_peer_address:
          return "bad peer address";
        case error::negotiation_failure:
          return "negotiation failure";
        case error::read_eof:
          return "read eof";
        case error::corrupted_message:
          return "corrupted message";
        case error::protocol_aborted:
          return "protocol aborted";
        // 未登记的整数统一给出未知描述，避免误报成某种协议故障。
        default:
          return "unknown";
      }
    }
  };
  // 首次调用时构造唯一实例，后续调用复用同一对象。
  static category instance;
  // 返回引用以保持错误类别的身份一致。
  return instance;
}

} // namespace crimson::net
