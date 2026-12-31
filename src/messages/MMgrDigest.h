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


#ifndef CEPH_MMGRDIGEST_H
#define CEPH_MMGRDIGEST_H

#include "msg/Message.h"

/**
 * The mgr digest is a way for the mgr to subscribe to things
 * other than the cluster maps, which are needed by 
 */
// MON 为订阅 mgrdigest 的 mgr 定期打包状态，首份摘要会解除初始化等待。
class MMgrDigest final : public Message {
public:
  // 保存 MON 的状态 JSON，Mgr 装入集群状态后通知订阅 mon_status 的模块。
  ceph::buffer::list mon_status_json;
  // 保存 HealthMonitor 生成的健康详情，与 MON 状态在同一把 ClusterState 锁下移入缓存。
  ceph::buffer::list health_json;

  std::string_view get_type_name() const override { return "mgrdigest"; }
  void print(std::ostream& out) const override {
    out << get_type_name();
  }

  // 拆出两段独立缓冲区，接收时无需在消息层解析 JSON。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 按协议先读 MON 状态，再读健康详情。
    decode(mon_status_json, p);
    decode(health_json, p);
  }
  // MON 虽先生成健康详情，在线路上仍把 MON 状态放在前面。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(mon_status_json, payload);
    encode(health_json, payload);
  }

private:
  // 由工厂为每次摘要传送建立独立的消息对象。
  MMgrDigest() :
    Message{MSG_MGR_DIGEST} {}
  // Mgr 移走两段缓冲区后即可释放消息引用。
  ~MMgrDigest() final {}

  // 将引用增减限制在消息管理机制内。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 允许常规工厂创建带引用计数的摘要。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // 允许 Crimson 工厂使用同一摘要格式。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
