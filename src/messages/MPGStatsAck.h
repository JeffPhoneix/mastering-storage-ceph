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

#ifndef CEPH_MPGSTATSACK_H
#define CEPH_MPGSTATSACK_H

#include "include/types.h" // for epoch_t, version_t
#include "msg/Message.h"
#include "osd/osd_types.h" // for pg_t

// 按 PG 携带统计确认信息，消息工厂仍为该协议类型保留解码入口。
class MPGStatsAck final : public Message {
public:
  // 每个 PG 对应一对有序数值，线上先传版本号再传时期号。
  std::map<pg_t,std::pair<version_t,epoch_t> > pg_stat;

  // 以空确认表构造消息，事务号由通用消息头承载。
  MPGStatsAck() : Message{MSG_PGSTATSACK} {}

private:
  // 引用计数归零时释放逐 PG 确认表。
  ~MPGStatsAck() final {}

public:
  // 提供与统计上报不同的确认类型名。
  std::string_view get_type_name() const override { return "pg_stats_ack"; }
  // 摘要显示确认条目总数和消息头中的事务号。
  void print(std::ostream& out) const override {
    out << "pg_stats_ack(" << pg_stat.size() << " pgs tid " << get_tid() << ")";
  }

  // 正文只包含逐 PG 确认表，不重复写入事务号。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 按映射容器格式传送 PG 标识及对应的版本、时期对。
    encode(pg_stat, payload);
  }
  // 从正文起点恢复整张确认表，无服务公共前缀。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读出各 PG 对应的数值对，解码本身不推进上报状态。
    decode(pg_stat, p);
  }
private:
  // 消息工厂按统计确认类型构造引用计数对象。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
