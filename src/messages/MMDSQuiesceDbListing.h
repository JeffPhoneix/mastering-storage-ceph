// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#pragma once

#include "messages/MMDSOp.h"
#include "mds/QuiesceDbEncoding.h"

// 在静默数据库成员之间传递来源标识和集合清单，接收方由管理器决定如何应用。
class MMDSQuiesceDbListing final : public MMDSOp {
protected:
  // 接收时仅创建清单消息，保留原始负载供分发阶段使用。
  MMDSQuiesceDbListing() : MMDSOp{MSG_MDS_QUIESCE_DB_LISTING} {}
  // 保留实参的值类别，发送方可把清单中的集合移入消息。
  MMDSQuiesceDbListing(auto&& _pl)
    : MMDSOp{MSG_MDS_QUIESCE_DB_LISTING}
    , peer_listing(std::forward<decltype(_pl)>(_pl))
    {}
  // 消息生命周期随引用结束，接收方另行持有解出的清单。
  ~MMDSQuiesceDbListing() final {}

public:
  std::string_view get_type_name() const override { return "mds_quiesce_db_listing"; }
  void print(std::ostream& o) const override {
    o << get_type_name();
  }

  // 清单连同来源一起编码，其中数据库年龄用于副本推算共同的时间起点。
  void encode_payload(uint64_t features) override { 
    ::encode(peer_listing, payload);
  }

  // 默认解码不展开集合，避免与分发阶段的显式解码重复。
  void decode_payload() override {
    // noop to prevent unnecessary overheads
  }

  // 分发函数传入自己的清单对象，解码失败由外层捕获缓冲区异常。
  void decode_payload_into(QuiesceDbPeerListing &pl) const
  {
    // 从消息开头独立建立游标，原负载仍由消息持有。
    auto p = payload.cbegin();
    // 分发方有管理器时才把结果移入 submit_peer_listing，缺少管理器时不应用清单。
    ::decode(pl, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 发送端持有的清单包括数据库版本、年龄及集合，接收端不会自动填充此成员。
  QuiesceDbPeerListing peer_listing;
};
