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

#pragma once

#include <map>

#include <boost/intrusive_ptr.hpp>

#include "auth/Crypto.h" // for CryptoKey
#include "messages/PaxosServiceMessage.h"

// 监视器最低版本达到 Quincy 后，非主节点将已用过的待生效密钥汇报给主节点。
class MMonUsedPendingKeys final : public PaxosServiceMessage {
public:
  // 按认证实体保存实际使用的密钥，主节点与含未提交修改的待生效值比对后才提升。
  std::map<EntityName,CryptoKey> used_pending_keys;
  
  // 此报告不指定认证库版本，服务公共头以零初始化。
  MMonUsedPendingKeys() : PaxosServiceMessage{MSG_MON_USED_PENDING_KEYS, 0}
  {}
private:
  // 发送路径交出消息引用，最后一个引用释放时销毁密钥表。
  ~MMonUsedPendingKeys() final {}

public:
  // 标识待生效密钥使用报告，供认证服务识别。
  std::string_view get_type_name() const override { return "used_pending_keys"; }
  // 只输出汇报数量，避免在消息摘要中暴露密钥。
  void print(std::ostream& out) const override {
    out << "used_pending_keys(" << used_pending_keys.size() << " keys)";
  }

  // 先消费服务公共头，再恢复供认证服务核验的实体与密钥对。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 公共头还包含旧会话字段，必须读完才能定位密钥表。
    paxos_decode(p);
    // 解码不修改认证库，是否生成更新取决于主节点的逐项比对。
    decode(used_pending_keys, p);
  }
  // 把本轮收集的使用记录作为一个批次交给认证服务。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写版本与兼容字段，保持 Paxos 服务消息前缀一致。
    paxos_encode();
    // 传递实际值，使主节点能忽略已被新密钥取代的旧报告。
    encode(used_pending_keys, payload);
  }
private:
  // 允许消息工厂为接收端分配引用计数消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
