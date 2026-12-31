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

#ifndef CEPH_MDSFINDINOREPLY_H
#define CEPH_MDSFINDINOREPLY_H

#include "common/filepath.h"
#include "messages/MMDSOp.h"

// 返回候选路径供 MDCache 发起发现，只有本地查到目标才完成等待。
class MMDSFindInoReply final : public MMDSOp {
  // 首版没有独立的结果码字段。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
public:
  // 发起方按此编号查找尚未结束的查询，已删除的表项不再处理。
  ceph_tid_t tid = 0;
  // 路径为空时继续询问其他候选节点，不能据此断言对象不存在。
  filepath path;

protected:
  // 接收端由消息体恢复查找上下文。
  MMDSFindInoReply() : MMDSOp{MSG_MDS_FINDINOREPLY, HEAD_VERSION, COMPAT_VERSION} {}
  // 先复制请求的查找号，对端命中缓存时再填路径。
  MMDSFindInoReply(ceph_tid_t t) : MMDSOp{MSG_MDS_FINDINOREPLY, HEAD_VERSION, COMPAT_VERSION}, tid(t) {}
  ~MMDSFindInoReply() final {}

public:
  std::string_view get_type_name() const override { return "findinoreply"; }
  void print(std::ostream &out) const override {
    out << "findinoreply(" << tid << " " << path << ")";
  }

  // 即使没有路径也回传查询编号，便于调用方继续查找。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(tid, payload);
    encode(path, payload);
  }
  // 取回关联编号和路径，后续路径遍历可异步重入。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(tid, p);
    decode(path, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
