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


#ifndef CEPH_MMDSTABLEREQUEST_H
#define CEPH_MMDSTABLEREQUEST_H

#include "mds/mds_table_types.h"
#include "messages/MMDSOp.h"

// 表客户端和服务端共用消息类型，由 MDSRank 按操作码符号分发。
class MMDSTableRequest final : public MMDSOp {
public:
  // 表编号选择对应的客户端或服务端，例如快照表。
  __u16 table = 0;
  // 负值交给表客户端，其余交给表服务端，包含主动通知和事务交互。
  __s16 op = 0;
  // 预备阶段用请求号匹配 AGREE，提交和回滚可将它置零并使用头部事务号。
  uint64_t reqid = 0;
  // 内容由具体表操作解释，可承载预备变更或服务端返回的数据。
  ceph::buffer::list bl;

protected:
  // 接收对象先使用零值字段，解码后才能按表和操作路由。
  MMDSTableRequest() : MMDSOp{MSG_MDS_TABLE_REQUEST} {}
  // 初始化表操作及客户端请求号，尚未分配事务时可省略版本参数。
  MMDSTableRequest(int tab, int o, uint64_t r, version_t v=0) : 
    MMDSOp{MSG_MDS_TABLE_REQUEST},
    table(tab), op(o), reqid(r) {
    // 服务端分配的事务号随头部传递，重发 COMMIT 时沿用同一事务号。
    set_tid(v);
  }
  // 待重发事务由表客户端单独登记，不依赖本次消息的存活时间。
  ~MMDSTableRequest() final {}

public:
  std::string_view get_type_name() const override { return "mds_table_request"; }
  void print(std::ostream& o) const override {
    o << "mds_table_request(" << get_mdstable_name(table)
      << " " << get_mdstableserver_opname(op);
    if (reqid) o << " " << reqid;
    if (get_tid()) o << " tid " << get_tid();
    if (bl.length()) o << " " << bl.length() << " bytes";
    o << ")";
  }

  // 在分发前恢复表标识、操作、请求号和表专用数据。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取路由字段，再读取匹配请求所需的编号及内容。
    decode(table, p);
    decode(op, p);
    decode(reqid, p);
    decode(bl, p);
  }

  // 统一布局允许服务端就绪后按原请求号重发预备，按原事务号重发提交。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 负载始终保留请求号的位置，即使只需按头部事务号确认提交。
    encode(table, payload);
    encode(op, payload);
    encode(reqid, payload);
    encode(bl, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
