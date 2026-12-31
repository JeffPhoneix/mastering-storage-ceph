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

#ifndef CEPH_MDSOPENINO_H
#define CEPH_MDSOPENINO_H

#include <ostream>
#include <vector>

#include "messages/MMDSOp.h"
#include "mds/inode_backtrace.h" // for inode_backpointer_t

// 本地按 inode 号打开对象时向候选 MDS 探询缓存位置，可附带已有的父链。
class MMDSOpenIno final : public MMDSOp {
  // 当前请求第一版依次传 inode 号与父链。
  static constexpr int HEAD_VERSION = 1;
  // 接收方须支持第一版的反向指针向量。
  static constexpr int COMPAT_VERSION = 1;
public:
  // MDCache 用目标 inode 号查缓存，并据此归并同一对象的等待者。
  inodeno_t ino;
  // 从直接父目录向上排列反向指针，缓存未命中时可据此尝试遍历。
  std::vector<inode_backpointer_t> ancestors;

protected:
  // 接收时先按打开请求类型创建对象，随后恢复目标和父链。
  MMDSOpenIno() : MMDSOp{MSG_MDS_OPENINO, HEAD_VERSION, COMPAT_VERSION} {}
  // 探询方传入本轮事务号和目标，父链指针允许为空。
  MMDSOpenIno(ceph_tid_t t, inodeno_t i, std::vector<inode_backpointer_t>* pa) :
    MMDSOp{MSG_MDS_OPENINO, HEAD_VERSION, COMPAT_VERSION}, ino(i) {
    // 事务号随消息头发送，对端构造应答时原样回显。
    header.tid = t;
    // 仅在已有可用线索时复制父链，空指针保留空向量，消息不借用调用方存储。
    if (pa)
      ancestors = *pa;
  }
  // 目录读取需要等待时重试上下文持有消息引用，最后一个引用释放后才析构。
  ~MMDSOpenIno() final {}

public:
  std::string_view get_type_name() const override { return "openino"; }
  void print(std::ostream &out) const override {
    out << "openino(" << header.tid << " " << ino << " " << ancestors << ")";
  }

  // 即使未提供父链也编码空向量，接收端按同一布局读取。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    encode(ancestors, payload);
  }
  // 解码后由 handle_open_ino 先查本地 inode，再决定是否使用父链。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 遍历返回正值表示还需异步等待，本轮不会立即发出应答。
    // 目录遍历回调带原消息重入 handle_open_ino，非父目录步骤的负返回值会转为 -EAGAIN。
    decode(ino, p);
    decode(ancestors, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
