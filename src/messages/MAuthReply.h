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

#ifndef CEPH_MAUTHREPLY_H
#define CEPH_MAUTHREPLY_H

#include "msg/Message.h"
#include "common/errno.h"
#include "include/errorcode32.h"

// Monitor 用此消息返回一轮认证结果，会话权限由服务端另行从连接的权限信息中装载。
class MAuthReply final : public Message {
public:
  // 协商成功时客户端据此创建或重置认证处理器，未选出协议时该值可为零。
  __u32 protocol;
  // 负值表示本轮出错，零也可能随 CephX 挑战返回，客户端仍需解析协议响应。
  errorcode32_t result;
  // 来自服务端连接上的对端全局 ID，客户端发现值变化时会重置认证处理器。
  uint64_t global_id;      // if zero, meaningless
  // 可选的可读说明，客户端认证状态机依据结果码和二进制响应推进。
  std::string result_msg;
  // 协议处理器生成的响应，客户端从头读取以判断是否还要发送下一轮请求。
  ceph::buffer::list result_bl;

  // 消息层按类型创建空回复，随后由解码过程填入本轮实际结果。
  MAuthReply() : Message(CEPH_MSG_AUTH_REPLY), protocol(0), result(0), global_id(0) {}
  // AuthMonitor 把本轮协议号、处理结果和连接上的全局 ID 一起交给回复消息。
  MAuthReply(__u32 p, ceph::buffer::list *bl = NULL, int r = 0, uint64_t gid=0, const char *msg = "") :
    Message(CEPH_MSG_AUTH_REPLY),
    protocol(p), result(r), global_id(gid),
    result_msg(msg) {
    // 未提供响应时保留空列表，有响应时复制列表以便发送过程不依赖调用方的局部变量。
    if (bl)
      result_bl = *bl;
  }
private:
  // 客户端消费回复后释放消息引用，最后一个引用释放时才销毁对象。
  ~MAuthReply() final {}

public:
  std::string_view get_type_name() const override { return "auth_reply"; }
  void print(std::ostream& o) const override {
    o << "auth_reply(proto " << protocol << " " << result << " " << cpp_strerror(result);
    if (result_msg.length())
      o << ": " << result_msg;
    o << ")";
  }

  // 回复直接从协议号开始，无需读取 MAuth 请求携带的 Paxos 服务前缀。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 首轮由 MonConnection 在处理同一条回复的响应数据前完成协议选择。
    decode(protocol, p);
    // errorcode32_t 将线上错误码转换为客户端所在系统的错误码。
    decode(result, p);
    // 客户端先同步全局 ID，再把响应交给对应会话的认证处理器。
    decode(global_id, p);
    // 这里保留协议原文，若 handle_response 返回 -EAGAIN，客户端会再发一条 MAuth。
    decode(result_bl, p);
    // 即使说明为空也要读出字符串长度，缺少该字段会导致整条回复解码失败。
    decode(result_msg, p);
  }
  // 回复采用固定字段顺序，成功和失败都发送完整布局。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写协议号，供处于协商阶段的客户端选择响应解码方式。
    encode(protocol, payload);
    // 将本机错误码转换为 Ceph 约定的有符号 32 位值。
    encode(result, payload);
    // 尚未分配全局 ID 时也保留该字段的位置。
    encode(global_id, payload);
    // 线上顺序与成员声明顺序不同，先写二进制响应，再写可读说明。
    encode(result_bl, payload);
    encode(result_msg, payload);
  }
};

#endif
