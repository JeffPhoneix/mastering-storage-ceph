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

#ifndef CEPH_MREMOVESNAPS_H
#define CEPH_MREMOVESNAPS_H

#include "messages/PaxosServiceMessage.h"

// MDS 按池提交待删除快照，支持应答的监视器用同一类型回报已处理的集合。
class MRemoveSnaps final : public PaxosServiceMessage {
public:
  // 键是池编号，值是该池的快照号列表，MDS 只确认仍在待清理集合中的交集。
  std::map<int32_t, std::vector<snapid_t>> snaps;

protected:
  // 接收或构造应答时先创建空表，不要求特定服务版本。
  MRemoveSnaps() :
    PaxosServiceMessage{MSG_REMOVE_SNAPS, 0} { }
  // 发送方将本轮收集的各池快照列表交给消息持有。
  MRemoveSnaps(std::map<int, std::vector<snapid_t>>& s) : 
    PaxosServiceMessage{MSG_REMOVE_SNAPS, 0} {
    // 与初始空表交换后调用方的表变空，消息独立持有待发送内容。
    snaps.swap(s);
  }
  // 最后一个引用释放时回收各池的快照列表。
  ~MRemoveSnaps() final {}

public:
  std::string_view get_type_name() const override { return "remove_snaps"; }
  void print(std::ostream& out) const override {
    out << "remove_snaps(" << snaps << " v" << version << ")";
  }

  // 请求与应答共享布局，接收角色决定清单的含义。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先保留服务前缀，再整体编码池到快照号列表的映射。
    paxos_encode();
    encode(snaps, payload);
  }
  // 支持应答时，监视器可直接确认已记录的删除，新记录则等提交后再回传清单。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 跳过公共前缀后从同一游标恢复池和快照的对应关系。
    paxos_decode(p);
    decode(snaps, p);
    // 当前格式不接受尾随字段，清单后仍有字节会触发断言。
    ceph_assert(p.end());
  }
private:
  // 经典消息工厂可调用受保护构造函数并接管发送清单。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂也可从受保护入口构造此消息。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
