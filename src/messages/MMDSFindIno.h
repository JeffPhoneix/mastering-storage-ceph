// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MDSFINDINO_H
#define CEPH_MDSFINDINO_H

#include "common/filepath.h"
#include "messages/MMDSOp.h"

// MDCache 向候选 MDS 询问某个 inode 的路径，以便在本地发现该对象。
class MMDSFindIno final : public MMDSOp {
  // 首版只传查找事务号和目标编号。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
public:
  // 对应发起端的查找表项，轮询不同节点时沿用同一编号。
  ceph_tid_t tid {0};
  // 接收方以此编号查询自己的 inode 缓存。
  inodeno_t ino;

protected:
  // 为接收端解码查找请求准备空消息。
  MMDSFindIno() : MMDSOp{MSG_MDS_FINDINO, HEAD_VERSION, COMPAT_VERSION} {}
  // 发送时将本轮查询与待发现的对象绑定。
  MMDSFindIno(ceph_tid_t t, inodeno_t i) : MMDSOp{MSG_MDS_FINDINO, HEAD_VERSION, COMPAT_VERSION}, tid(t), ino(i) {}
  ~MMDSFindIno() final {}

public:
  std::string_view get_type_name() const override { return "findino"; }
  void print(std::ostream &out) const override {
    out << "findino(" << tid << " " << ino << ")";
  }

  // 将查找事务号作为正文首字段，随后写入目标。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(tid, payload);
    encode(ino, payload);
  }
  // 恢复查找编号和对象编号，供对端生成同号应答。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(tid, p);
    decode(ino, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
