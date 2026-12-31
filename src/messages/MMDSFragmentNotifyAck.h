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

#ifndef CEPH_MMDSFRAGMENTNOTIFYAck_H
#define CEPH_MMDSFRAGMENTNOTIFYAck_H

#include "messages/MMDSOp.h"

// 副本按通知中的应答要求回送分片变更，权威端以消息来源核销等待集合。
// 子树根分片变更时，等待相关副本确认再放开分片树写锁，避免副本先淘汰目录再收到通知。
class MMDSFragmentNotifyAck final : public MMDSOp {
private:
  // 用目录 inode 和基准分片定位 fragments 中的在途操作。
  dirfrag_t base_dirfrag;
  // 原样回传分片位数变化，正值表示拆分，负值表示合并。
  int8_t bits = 0;

 public:
  // MDCache 先按基准分片查表，再用消息头的事务号排除旧轮次。
  dirfrag_t get_base_dirfrag() const { return base_dirfrag; }
  // 读取带符号的变化量，确认路径不以它判断是否属于本轮。
  int get_bits() const { return bits; }

  // 当前确认报文不编解码此缓冲区，接收端只能依赖消息头及下列两个负载字段。
  ceph::buffer::list basebl;

protected:
  // 接收时先确定确认消息类型，分片信息由解码填入。
  MMDSFragmentNotifyAck() : MMDSOp{MSG_MDS_FRAGMENTNOTIFYACK} {}
  // 从原通知复制基准分片、位数变化和事务号。
  MMDSFragmentNotifyAck(dirfrag_t df, int b, uint64_t tid) :
    MMDSOp{MSG_MDS_FRAGMENTNOTIFYACK},
    base_dirfrag(df), bits(b) {
    // 在消息头回显事务号，避免同一分片的迟到确认释放新请求的锁。
    set_tid(tid);
  }
  // 最后一个消息引用释放时销毁，分片锁由 MDCache 另行管理。
  ~MMDSFragmentNotifyAck() final {}

public:
  std::string_view get_type_name() const override { return "fragment_notify_ack"; }
  void print(std::ostream& o) const override {
    o << "fragment_notify_ack(" << base_dirfrag << " " << (int)bits << ")";
  }

  // 按基准分片、位数变化的顺序发送，事务号随公共头传递。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(base_dirfrag, payload);
    encode(bits, payload);
  }
  // 还原通知参数，是否接受确认由当前 MDS 状态和在途记录决定。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 只有移除最后一个待确认来源才释放请求锁，清理分片还要等 finishing 成立。
    decode(base_dirfrag, p);
    decode(bits, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
