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


#ifndef CEPH_MDENTRYUNLINK_H
#define CEPH_MDENTRYUNLINK_H

#include <string_view>

#include "messages/MMDSOp.h"

// 通知副本解除原目录项链接，主链接的 inode 还需转挂到暂存目录项。
class MDentryUnlink final : public MMDSOp {
private:
  // 当前第 1 版载荷只包含原位置和暂存目录项缓冲区。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  
  // 原链接所在的父目录分片，接收端可能已将其淘汰。
  dirfrag_t dirfrag;
  // 原目录项名称，和父分片一起标识要解除的链接。
  std::string dn;

 public:
  // 供副本定位旧目录，缺失时仍需清理收到的暂存目录项。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 返回消息持有的旧名称，供父目录执行查找。
  const std::string& get_dn() const { return dn; }

  // 非空时先解码暂存目录项，原主链接仍在时用它接管 inode。
  ceph::buffer::list straybl;
  // 发送端可填入快照域数据，但本类当前的编解码均未包含该字段。
  ceph::buffer::list snapbl;

protected:
  // 接收端先构造空通知，未传输的快照缓冲区保持为空。
  MDentryUnlink() :
    MMDSOp(MSG_MDS_DENTRYUNLINK, HEAD_VERSION, COMPAT_VERSION) { }
  // 先复制原目录项位置，有暂存目标时由发送方另行编码。
  MDentryUnlink(dirfrag_t df, std::string_view n) :
    MMDSOp(MSG_MDS_DENTRYUNLINK, HEAD_VERSION, COMPAT_VERSION),
    dirfrag(df),
    dn(n) {}
  // 消息销毁时释放所持缓冲区，缓存中暂存项的清理由 MDCache 负责。
  ~MDentryUnlink() final {}

public:
  std::string_view get_type_name() const override { return "dentry_unlink";}
  void print(std::ostream& o) const override {
    o << "dentry_unlink(" << dirfrag << " " << dn << ")";
  }
  
  // 从原位置读到暂存数据即结束，不能假定对端还发来了快照域。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(dn, p);
    decode(straybl, p);
  }
  // 按第 1 版布局发送旧位置和可为空的暂存数据。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(dn, payload);
    // 远程链接无需转挂 inode，此时也保留空缓冲区的编码。
    encode(straybl, payload);
  }
private:
  // 允许两套消息工厂创建解除链接通知。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
