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


#ifndef CEPH_MOSDPGQUERY_H
#define CEPH_MOSDPGQUERY_H

#include "common/hobject.h"
#include "msg/Message.h"

/*
 * PGQuery - query another OSD as to the contents of their PGs
 */

// 旧式批量查询把多个分片请求装入一条消息，当前 PeeringState 发送单分片的 Query2。
class MOSDPGQuery final : public Message {
private:
  // 批量协议只声明兼容第 4 版。
  static constexpr int HEAD_VERSION = 4;
  static constexpr int COMPAT_VERSION = 4;

  // 批次共用的映射纪元，查询起点版本另存于各条请求。
  version_t epoch = 0;

 public:
  // 提供消息级纪元，无需遍历各 PG。
  version_t get_epoch() const { return epoch; }
  // 以目标分片为唯一键，同一批对每个分片至多保留一条查询。
  using pg_list_t = std::map<spg_t, pg_query_t>;
  // 各项分别指定所需的摘要、增量日志或完整日志。
  pg_list_t pg_list;

  // 消息工厂按旧查询类型构造空批次。
  MOSDPGQuery() : Message{MSG_OSD_PG_QUERY,
			  HEAD_VERSION,
			  COMPAT_VERSION} {
    // 在尚未填入查询时就设置高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  // 发送构造接管整张查询表，避免复制每个分片的历史。
  MOSDPGQuery(epoch_t e, pg_list_t&& ls) :
    Message{MSG_OSD_PG_QUERY,
	    HEAD_VERSION,
	    COMPAT_VERSION},
    epoch(e),
    pg_list(std::move(ls)) {
    // 带初始条目的批次也使用高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
private:
  // 查询表随消息最后一个引用释放。
  ~MOSDPGQuery() final {}

public:  
  std::string_view get_type_name() const override { return "pg_query"; }
  void print(std::ostream& out) const override {
    out << "pg_query(";
    for (auto p = pg_list.begin(); p != pg_list.end(); ++p) {
      if (p != pg_list.begin())
	out << ",";
      out << p->first;
    }
    out << " epoch " << epoch << ")";
  }

  // 先写批次纪元，再写各目标分片和对应的请求。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    // 把连接特性传给嵌套的查询编码器。
    encode(pg_list, payload, features);
  }
  // 按旧批量布局还原纪元和以分片为键的查询表。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(epoch, p);
    decode(pg_list, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
