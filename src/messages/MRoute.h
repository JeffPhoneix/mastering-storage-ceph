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



#ifndef CEPH_MROUTE_H
#define CEPH_MROUTE_H

#include "msg/Message.h"
#include "include/encoding.h"

// 领导监视器用此封装把处理结果交还保存客户端会话的代理监视器。
class MRoute final : public Message {
public:
  // 当前路由格式包含可选的内层消息和增量图起点。
  static constexpr int HEAD_VERSION = 3;
  // 消息头要求接收方至少支持第三版。
  static constexpr int COMPAT_VERSION = 3;

  // 代理监视器用自己的转发事务号查表，零或查不到记录时忽略此包。
  uint64_t session_mon_tid;
  // 持有内层消息的一份引用，空指针也能表示无需转交业务回复。
  Message *msg;
  // 非零时请代理从该 OSDMap 版本起发送增量，字段名中的 first 指起始版本。
  epoch_t send_osdmap_first;
  
  // 接收端从空路由开始，缺少内层消息时仍能处理增量图请求。
  MRoute() : Message{MSG_ROUTE, HEAD_VERSION, COMPAT_VERSION},
	     session_mon_tid(0),
	     msg(NULL),
	     send_osdmap_first(0) {}
  // 直接接管调用者传入的消息引用，不额外增加引用计数。
  MRoute(uint64_t t, Message *m)
    : Message{MSG_ROUTE, HEAD_VERSION, COMPAT_VERSION},
      session_mon_tid(t),
      msg(m),
      send_osdmap_first(0) {}
private:
  // 路由未成功转交时由外层消息负责释放仍持有的内层引用。
  ~MRoute() final {
    // 代理把内层消息交给客户端连接后会置空指针，避免重复释放。
    if (msg)
      msg->put();
  }

public:
  // 代理从转发事务号恢复会话关联，历史目的地址只按布局读过。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 先读代理的关联编号，再消费已停用的目的实例字段。
    decode(session_mon_tid, p);
    entity_inst_t dest_unused;
    decode(dest_unused, p);
    // 独立标志说明载荷中是否嵌入了一条完整消息。
    bool m;
    decode(m, p);
    // 仅标志为真时解出内层消息，后续转发会清空其载荷以适配客户端特性。
    if (m)
      msg = decode_message(NULL, 0, p);
    // 即使没有内层消息也必须读取增量图起点。
    decode(send_osdmap_first, p);
  }
  // 将路由元数据和可选的完整业务消息一起发给代理。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 代理按事务号找回原连接，目的实例仍按协商特性编码占位。
    encode(session_mon_tid, payload);
    entity_inst_t dest_unused;
    encode(dest_unused, payload, features);
    // 先写是否存在内层消息，允许只请求代理发送增量图。
    bool m = msg ? true : false;
    encode(m, payload);
    // 有回复时按监视器间连接的特性编码内层消息头和各段数据。
    if (msg)
      encode_message(msg, features, payload);
    // 起始版本独立于内层回复，零表示没有额外的增量图请求。
    encode(send_osdmap_first, payload);
  }

  std::string_view get_type_name() const override { return "route"; }
  void print(std::ostream& o) const override {
    if (msg)
      o << "route(" << *msg;
    else
      o << "route(no-reply";
    if (send_osdmap_first)
      o << " send_osdmap_first " << send_osdmap_first;
    if (session_mon_tid)
      o << " tid " << session_mon_tid << ")";
    else
      o << " tid (none)";
  }
private:
  // 工厂构造的外层引用负责管理尚未移交的内层消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
