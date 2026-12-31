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

#ifndef CEPH_MMDSFRAGMENTNOTIFY_H
#define CEPH_MMDSFRAGMENTNOTIFY_H

#include "messages/MMDSOp.h"

// 权威 MDS 通知副本调整目录分片，接收端重建分片后才按需回送确认。
class MMDSFragmentNotify final : public MMDSOp {
private:
  // 第二版在原有分片数据之后追加确认请求。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 目录 inode 和本次调整的基准分片共同定位变更范围。
  dirfrag_t base_dirfrag;
  // 哈希位数的变化量，正值分裂，负值合并。
  int8_t bits = 0;
  // 默认不等待确认，旧版通知也沿用此语义。
  bool ack_wanted = false;

 public:
  // 接收端先按目录号查找持有分片树的 inode。
  inodeno_t get_ino() const { return base_dirfrag.ino; }
  // 返回调整分片树时使用的起始片段。
  frag_t get_basefrag() const { return base_dirfrag.frag; }
  // 确认消息原样带回目录和基准分片。
  dirfrag_t get_base_dirfrag() const { return base_dirfrag; }
  // 保留符号供接收方区分分裂与合并。
  int get_bits() const { return bits; }
  // 决定安装副本状态后是否需要通知发送方。
  bool is_ack_wanted() const { return ack_wanted; }
  // 发送端要求该副本回报完成，以便跟踪仍需等待的节点。
  void mark_ack_wanted() { ack_wanted = true; }

  // 串接结果分片的副本记录，接收方调整树后逐条解到缓冲区末尾。
  ceph::buffer::list basebl;

protected:
  // 为接收旧通知保留默认的无确认状态。
  MMDSFragmentNotify() :
    MMDSOp{MSG_MDS_FRAGMENTNOTIFY, HEAD_VERSION, COMPAT_VERSION} {}
  // 将基准分片、调整幅度和本次操作事务号关联。
  MMDSFragmentNotify(dirfrag_t df, int b, uint64_t tid) :
    MMDSOp{MSG_MDS_FRAGMENTNOTIFY, HEAD_VERSION, COMPAT_VERSION},
    base_dirfrag(df), bits(b) {
    // 事务号放入消息头，发送方据回送编号识别过期确认。
    set_tid(tid);
  }
  ~MMDSFragmentNotify() final {}

public: 
  std::string_view get_type_name() const override { return "fragment_notify"; }
  void print(std::ostream& o) const override {
    o << "fragment_notify(" << base_dirfrag << " " << (int)bits << ")";
  }

  // 先写分片变更参数，再附带副本内容与确认要求。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(base_dirfrag, payload);
    encode(bits, payload);
    // 完整副本缓冲区先于第二版新增标志。
    encode(basebl, payload);
    encode(ack_wanted, payload);
  }
  // 恢复分片调整所需的信息，兼容不携带确认位的旧端。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读基准位置和带符号的位数变化量。
    decode(base_dirfrag, p);
    decode(bits, p);
    decode(basebl, p);
    // 第一版到副本数据即止，不继续读取布尔值。
    if (header.version >= 2)
      decode(ack_wanted, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);  
};

#endif
