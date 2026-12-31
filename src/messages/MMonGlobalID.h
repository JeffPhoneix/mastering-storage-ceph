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

#ifndef CEPH_MMONGLOBALID_H
#define CEPH_MMONGLOBALID_H

#include "messages/PaxosServiceMessage.h"

// 非领导监视器借此请求领导者扩大认证全局编号的可分配范围。
class MMonGlobalID final : public PaxosServiceMessage {
public:
  // 请求方记录自己看到的上限，领导者按本地上限增加预分配量，并未用它做条件比较。
  uint64_t old_max_id = 0;
  // 创建扩容请求时尚未指定新上限，新值由认证服务准备提案。
  MMonGlobalID() : PaxosServiceMessage{MSG_MON_GLOBAL_ID, 0}
  {}
private:
  // 释放请求不改变领导者已放入待提交队列的增量。
  ~MMonGlobalID() final {}

public:
  // 用消息名称标识编号扩容请求。
  std::string_view get_type_name() const override { return "global_id"; }
  // 显示请求方观察到的旧上限，不能据此确定扩容结果。
  void print(std::ostream& out) const override {
    out << "global_id  (" << old_max_id << ")";
  }

  // 恢复请求方的上限快照，后续交给 AuthMonitor。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先消费服务头，再读取固定宽度的旧上限。
    paxos_decode(p);
    decode(old_max_id, p);
  }
  // 传递扩容请求，无需附带单个客户端的身份。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 在公共版本和旧会话槽位之后写入请求方的上限。
    paxos_encode();
    encode(old_max_id, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
