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

#ifndef CEPH_MLOGACK_H
#define CEPH_MLOGACK_H

#include <iostream>
#include <string>
#include <string_view>

#include "include/uuid.h"

#include "msg/Message.h"

// 日志监视器在提交回调中返回批次末条序号，LogClient 据此清理已确认的队首条目。
class MLogAck final : public Message {
public:
  // 回显上报消息的集群标识。
  uuid_d fsid;
  // 累计确认包含此序号本身，取值来自日志条目的 seq。
  version_t last = 0;
  // 旧载荷可省略通道名，当前 LogClient 清队列时只比较序号。
  std::string channel;

  // 默认接收对象的通道名为空，可兼容只含前两项的回复。
  MLogAck() : Message{MSG_LOGACK} {}
  // 监视器用原批次的集群标识和末条序号生成回信。
  MLogAck(uuid_d& f, version_t l) : Message{MSG_LOGACK}, fsid(f), last(l) {}
private:
  ~MLogAck() final {}

public:
  std::string_view get_type_name() const override { return "log_ack"; }
  void print(std::ostream& out) const override {
    out << "log(last " << last << ")";
  }

  // 按旧格式的两个必需字段加可选尾部的顺序编码。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写集群标识和确认上界，保留旧版布局。
    encode(fsid, payload);
    encode(last, payload);
    // 当前发送方即使没有指定通道，也编码一个空字符串。
    encode(channel, payload);
  }
  // 取回累计确认上界，队列删除由 LogClient 在 log_lock 内完成。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 接收端必须能读出集群标识和末条序号。
    decode(fsid, p);
    decode(last, p);
    // 只有还剩字节时才读取通道名，旧消息到此即可结束。
    if (!p.end())
      decode(channel, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
