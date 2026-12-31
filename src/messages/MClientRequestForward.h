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


#ifndef CEPH_MCLIENTREQUESTFORWARD_H
#define CEPH_MCLIENTREQUESTFORWARD_H

#include "msg/Message.h"

// MDS 通知客户端将同一在途请求改投指定节点，消息本身不携带原请求正文。
class MClientRequestForward final : public SafeMessage {
private:
  // 新目标的 MDS 排名。
  int32_t dest_mds;
  // 服务端在原跳数上加一，客户端拒绝未递增或达到上限的值。
  int32_t num_fwd;
  // 指明是否由客户端重发，当前发送构造要求为真。
  bool client_must_resend;

protected:
  // 解码前以负数标记尚未获得目标和跳数。
  MClientRequestForward()
    : SafeMessage{CEPH_MSG_CLIENT_REQUEST_FORWARD},
      dest_mds(-1), num_fwd(-1), client_must_resend(false) {}
  // 根据原事务号构造改投通知。
  MClientRequestForward(ceph_tid_t t, int dm, int nf, bool cmr) :
    SafeMessage{CEPH_MSG_CLIENT_REQUEST_FORWARD},
    dest_mds(dm), num_fwd(nf), client_must_resend(cmr) {
    // 此发送路径仅允许要求客户端重新发送。
    ceph_assert(client_must_resend);
    // 沿用原事务号，使客户端找到等待中的请求。
    header.tid = t;
  }
  ~MClientRequestForward() final {}

public:
  // 客户端将目标写入待重发请求并唤醒调用者。
  int get_dest_mds() const { return dest_mds; }
  // 客户端校验跳数失败时以 -EMULTIHOP 中止请求。
  int get_num_fwd() const { return num_fwd; }
  // 读取协议中的重发责任位。
  bool must_resend() const { return client_must_resend; }

  std::string_view get_type_name() const override { return "client_request_forward"; }
  void print(std::ostream& o) const override {
    o << "client_request_forward(" << get_tid()
      << " to mds." << dest_mds
      << " num_fwd=" << num_fwd
      << (client_must_resend ? " client_must_resend":"")
      << ")";
  }

  // 事务号在消息头中，正文只传目标、跳数和重发位。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dest_mds, payload);
    encode(num_fwd, payload);
    encode(client_must_resend, payload);
  }

  // 按发送顺序恢复路由信息，跳数检查留给客户端。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dest_mds, p);
    decode(num_fwd, p);
    decode(client_must_resend, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
