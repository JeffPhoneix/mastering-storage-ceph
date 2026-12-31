// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MMDSLoadTargets_H
#define CEPH_MMDSLoadTargets_H

#include <set>

#include "msg/Message.h"
#include "mds/mdstypes.h"
#include "messages/PaxosServiceMessage.h"
#include "include/types.h"

#include <map>
using std::map;

// MDS 向监视器报告负载可迁往的 rank 集合，监视器据此更新映射中的 export_targets。
class MMDSLoadTargets final : public PaxosServiceMessage {
public:
  // 全局编号标识上报的守护进程实例，准备更新时该实例仍须占有 rank。
  mds_gid_t global_id;
  // 集合表示本次完整目标范围，监视器可直接与映射中已有集合比较。
  std::set<mds_rank_t> targets;

protected:
  // 接收端先初始化 Paxos 服务消息，随后从负载恢复服务头。
  MMDSLoadTargets() : PaxosServiceMessage(MSG_MDS_OFFLOAD_TARGETS, 0) {}
  // 复制本轮目标，后续均衡决策改变调用方集合时不会改写已构造的上报。
  MMDSLoadTargets(mds_gid_t g, std::set<mds_rank_t>& mds_targets) :
    PaxosServiceMessage(MSG_MDS_OFFLOAD_TARGETS, 0),
    global_id(g), targets(mds_targets) {}
  // 上报对象释放无需等待单独回执，监视器对此消息调用 no_reply。
  ~MMDSLoadTargets() final {}

public:
  std::string_view get_type_name() const override { return "mds_load_targets"; }
  void print(std::ostream& o) const override {
    o << "mds_load_targets(" << global_id << " " << targets << ")";
  }

  // 从同一游标依次取出服务头和上报内容。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先消费 Paxos 公共字段，后续编号才能按 MDS 实例解释。
    paxos_decode(p);
    // 监视器核验会话权限后，已知实例的目标未变即可忽略本次上报。
    decode(global_id, p);
    decode(targets, p);
  }

  // 按监视器服务消息布局封装实例及其目标。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 业务字段前必须先写 Paxos 公共头。
    paxos_encode();
    // 目标是 rank 集合，发送者使用全局编号，两者不能互换。
    encode(global_id, payload);
    encode(targets, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
