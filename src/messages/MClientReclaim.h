// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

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


#ifndef CEPH_MCLIENTRECLAIM_H
#define CEPH_MCLIENTRECLAIM_H

#include "msg/Message.h"

// 客户端按旧实例的 UUID 请求接管会话，结束阶段另发完成标志。
class MClientReclaim final : public SafeMessage {
public:
  // 首版请求按顺序携带实例标识和控制位。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 最高位必须单独使用，Server 对混用其他标志的结束请求返回 -EINVAL。
  static constexpr uint32_t FLAG_FINISH = 1U << 31;

  // 供服务端区分接管请求与结束通知。
  uint32_t get_flags() const { return flags; }
  // 返回借用消息存储的旧实例标识。
  std::string_view get_uuid() const { return uuid; }

  std::string_view get_type_name() const override { return "client_reclaim"; }
  void print(std::ostream& o) const override {
    std::ios_base::fmtflags f(o.flags());
    o << "client_reclaim(" << get_uuid() << " flags 0x" << std::hex << get_flags() << ")";
    o.flags(f);
  }

  // 先写目标标识，再写接管阶段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(uuid, payload);
    encode(flags, payload);
  }

  // 恢复服务端选择接管分支所需的两个字段。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(uuid, p);
    decode(flags, p);
  }

protected:
  // 为收到的接管请求预留空内容。
  MClientReclaim() :
    SafeMessage{CEPH_MSG_CLIENT_RECLAIM, HEAD_VERSION, COMPAT_VERSION} {}
  // 复制目标 UUID，完成通知允许传入空串。
  MClientReclaim(std::string_view _uuid, uint32_t _flags) :
    SafeMessage{CEPH_MSG_CLIENT_RECLAIM, HEAD_VERSION, COMPAT_VERSION},
    uuid(_uuid), flags(_flags) {}
private:
  ~MClientReclaim() final {}

  // 普通接管用此标识匹配旧会话。
  std::string uuid;
  // 零值未设置结束位，按普通接管处理。
  uint32_t flags = 0;

  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
