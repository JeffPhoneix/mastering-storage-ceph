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


#ifndef CEPH_MINODEFILECAPS_H
#define CEPH_MINODEFILECAPS_H

#include "messages/MMDSOp.h"

// 副本向权威 MDS 报告本地客户端所需的能力位，权威端据此重新评估相关锁。
class MInodeFileCaps final : public MMDSOp {
private:
  // 第 1 版固定携带 inode 号和能力掩码。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 接收者须能在缓存中找到此 inode 并拥有其权威。
  inodeno_t ino;
  // 位掩码表示当前需求，零值会移除该副本此前登记的需求。
  __u32     caps = 0;

public:
  // 让 Locker 按编号定位需要重新评估的 inode。
  inodeno_t get_ino() const { return ino; }
  // 返回完整需求掩码，用于替换该来源的旧记录。
  int       get_caps() const { return caps; }

protected:
  // 解码工厂用能力需求消息类型建立接收对象。
  MInodeFileCaps() : MMDSOp(MSG_MDS_INODEFILECAPS, HEAD_VERSION, COMPAT_VERSION) {}
  // 副本确认权威归属后，把目标 inode 与最新需求一起发给权威端。
  MInodeFileCaps(inodeno_t ino, int caps) :
    MMDSOp(MSG_MDS_INODEFILECAPS, HEAD_VERSION, COMPAT_VERSION) {
    // 保存 inode 编号和能力位，来源由消息头确定。
    this->ino = ino;
    this->caps = caps;
  }
  ~MInodeFileCaps() final {}

public:
  std::string_view get_type_name() const override { return "inode_file_caps";}
  void print(std::ostream& out) const override {
    out << "inode_file_caps(" << ino << " " << ccap_string(caps) << ")";
  }
  
  // 发送当前需求快照，无需传递副本上的客户端列表。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写目标编号，再写与该目标对应的能力位。
    encode(ino, payload);
    encode(caps, payload);
  }
  // 恢复副本报告，恢复阶段是否延迟处理取决于 Locker 的状态检查。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 解码得到的能力位只更新该发送者的记录，随后由 try_eval 评估锁。
    decode(ino, p);
    decode(caps, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
