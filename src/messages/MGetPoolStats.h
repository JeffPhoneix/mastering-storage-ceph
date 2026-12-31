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


#ifndef CEPH_MGETPOOLSTATS_H
#define CEPH_MGETPOOLSTATS_H

#include "messages/PaxosServiceMessage.h"

// Objecter 向监视器按池名查询统计，服务端先检查会话的 pg 读权限和集群标识。
class MGetPoolStats final : public PaxosServiceMessage {
public:
  // 与监视器所处集群不符时，查询在构造回复之前结束。
  uuid_d fsid;
  // 按名称逐池查找，空列表不会自动展开为全部池。
  std::vector<std::string> pools;

  // 接收对象的服务版本先置零，随后由公共前缀覆盖。
  MGetPoolStats() : PaxosServiceMessage{MSG_GETPOOLSTATS, 0} {}
  // 复制查询列表并携带 Objecter 上次见到的统计版本，重发时仍使用原操作编号。
  MGetPoolStats(const uuid_d& f, ceph_tid_t t, std::vector<std::string>& ls, version_t l) :
    PaxosServiceMessage{MSG_GETPOOLSTATS, l},
    fsid(f), pools(ls) {
    // 将请求编号放进消息头，回复靠它匹配在途查询。
    set_tid(t);
  }

private:
  ~MGetPoolStats() final {}

public:
  std::string_view get_type_name() const override { return "getpoolstats"; }
  void print(std::ostream& out) const override {
    out << "getpoolstats(" << get_tid() << " " << pools << " v" << version << ")";
  }

  // 把统计查询接在监视器服务的公共字段之后。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务版本及保留的旧会话字段。
    paxos_encode();
    // 随后写集群标识与原始池名列表，池编号由服务端当前 OSDMap 解析。
    encode(fsid, payload);
    encode(pools, payload);
  }
  // 还原查询参数，权限检查留给 MgrStatMonitor。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 消费完整公共前缀，让读取位置落到集群标识上。
    paxos_decode(p);
    // 按发送顺序取出集群标识和待查询池名。
    decode(fsid, p);
    decode(pools, p);
  }
};

#endif
