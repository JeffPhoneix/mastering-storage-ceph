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

#ifndef CEPH_MPOOLOP_H
#define CEPH_MPOOLOP_H

#include "messages/PaxosServiceMessage.h"


// Objecter 向监视器提交池或快照操作，用消息头事务号关联后续应答。
class MPoolOp final : public PaxosServiceMessage {
private:
  // 当前格式把 CRUSH 规则扩展为有符号十六位。
  static constexpr int HEAD_VERSION = 4;
  // 消息头声明最低兼容版本为二，解码仍保留更早的名称位置。
  static constexpr int COMPAT_VERSION = 2;

public:
  // 监视器核对目标集群，标识不符时返回参数错误。
  uuid_d fsid;
  // 目标池编号在迁移期间可能被监视器改写为快照所在的根源池编号。
  __u32 pool = 0;
  // 建池时给出池名，具名快照操作则在这里传快照名。
  std::string name;
  // 操作码决定监视器如何解释池名、快照号及规则。
  __u32 op = 0;
  // 删除非托管快照时用此编号指定目标。
  snapid_t snapid;
  // 建池使用的放置规则编号，旧格式没有该字段时解为负一。
  __s16 crush_rule = 0;

  // 接收端先建立空请求，再由公共前缀恢复服务版本。
  MPoolOp()
    : PaxosServiceMessage{CEPH_MSG_POOLOP, 0, HEAD_VERSION, COMPAT_VERSION} {}
  // Objecter 传入最近见过的 OSDMap 版本，快照号和规则按操作需要另填。
  MPoolOp(const uuid_d& f, ceph_tid_t t, int p, std::string& n, int o, version_t v)
    : PaxosServiceMessage{CEPH_MSG_POOLOP, v, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), pool(p), name(n), op(o),
      snapid(0), crush_rule(0) {
    // 事务号放在消息头，监视器应答时原样带回。
    set_tid(t);
  }

private:
  // 最后一个请求引用释放时名称也随对象销毁。
  ~MPoolOp() final {}

public:
  std::string_view get_type_name() const override { return "poolop"; }
  void print(std::ostream& out) const override {
    out << "pool_op(" << ceph_pool_op_name(op) << " pool " << pool
	<< " tid " << get_tid()
	<< " name " << name
	<< " v" << version << ")";
  }

  // 发送端固定写当前布局，历史字段的位置仍须保留。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 公共前缀携带请求所需的服务版本。
    paxos_encode();
    // 先标识集群与目标池，再给出本次操作的类型。
    encode(fsid, payload);
    encode(pool, payload);
    encode(op, payload);
    // 旧版所有者编号仍占八字节，写零使后续快照号保持原偏移。
    encode((uint64_t)0, payload);
    // 当前格式将名称置于快照编号之后。
    encode(snapid, payload);
    encode(name, payload);
    // 旧版单字节规则位置写零，完整规则紧随其后。
    __u8 pad = 0;
    encode(pad, payload);  /* for v3->v4 encoding change */
    encode(crush_rule, payload);
  }
  // 按发送方的头版本选择名称位置及规则宽度。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读完服务前缀再恢复集群和池编号。
    paxos_decode(p);
    decode(fsid, p);
    decode(pool, p);
    // 第一版在操作码前就写入了名称，后面不能重复读取。
    if (header.version < 2)
      decode(name, p);
    // 先读操作码，再越过废弃的所有者编号取快照号。
    decode(op, p);
    uint64_t old_auid;
    decode(old_auid, p);
    decode(snapid, p);
    // 第二版起从快照号之后恢复名称。
    if (header.version >= 2)
      decode(name, p);

    // 第三版起才有单字节规则槽位，第四版仍须消费它。
    if (header.version >= 3) {
      __u8 pad;
      decode(pad, p);
      // 第四版从占位字节之后读取扩宽的规则编号。
      if (header.version >= 4)
	decode(crush_rule, p);
      else
	// 第三版直接把该字节解释为规则编号。
	crush_rule = pad;
    } else
      // 更早的请求没有规则字段，以负一表示未指定。
      crush_rule = -1;
  }
private:
  // 工厂可按接收或发送路径选择相应的消息构造入口。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
