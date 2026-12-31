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

#ifndef CEPH_MQUARANTINEDISABLE_H
#define CEPH_MQUARANTINEDISABLE_H

#include "msg/Message.h"


// MDS 通知客户端解除指定 inode 的隔离，客户端只更新仍在缓存中的非快照实例。
class MQuarantineDisable final : public SafeMessage {
 public:
  std::string_view get_type_name() const override { return "quarantine_disable";}
  void print(std::ostream& out) const override {
    out << "quarantine_disable(" << oserrno << ")";
  }

  // 同时读回目标和协议中的错误码，客户端解除隔离时直接清零本地错误。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先定位 inode，再消费随消息传来的错误码字段。
    decode(ino, p);
    decode(oserrno, p);
  }
  // MDS 填入目标编号并连同默认的零错误码发给相关客户端。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 两项按固定顺序写入，接收方不需要额外的快照编号。
    encode(ino, payload);
    encode(oserrno, payload);
  }

  // 客户端持有 client_lock 时用此编号和 CEPH_NOSNAP 查缓存，命中才清理并唤醒等待者。
  inodeno_t ino;
  // 保留线上错误码，当前客户端直接清除 qtine_errno，不从此字段赋值。
  int oserrno = 0; // used to reset in->oserrno at client side to zero to allow ops

private:
  // 经典消息工厂可调用私有构造函数创建解除通知。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂也可经此入口取得受管消息。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 第一版固定传输 inode 编号和错误码。
  static constexpr int HEAD_VERSION = 1;
  // 接收端至少需要支持第一版布局。
  static constexpr int COMPAT_VERSION = 1;

  // 私有构造入口绑定客户端解除隔离的消息类型。
  MQuarantineDisable() : 
    SafeMessage{CEPH_MSG_CLIENT_QUARANTINE_DISABLE, HEAD_VERSION, COMPAT_VERSION}
  { }
  // 消息引用耗尽即回收通知，客户端缓存的变更由接收处理函数完成。
  ~MQuarantineDisable() final {}
};

#endif
