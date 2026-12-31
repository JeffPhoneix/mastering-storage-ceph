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


#ifndef CEPH_MDENTRYLINK_H
#define CEPH_MDENTRYLINK_H

#include <string_view>

#include "messages/MMDSOp.h"

// 权威 MDS 通知副本为已有空目录项建立链接，接收端找不到目录项时会中止。
class MDentryLink final : public MMDSOp {
private:
  // 第 1 版用显式布尔标志区分后续两种链接编码。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  
  // 记录发送时的子树根，接收端实际按下方父分片寻找目录项。
  dirfrag_t subtree;
  // 承载目标目录项的父目录分片，可能位于子树根之下。
  dirfrag_t dirfrag;
  // 保存目录项名，供副本在父分片内查找空链接。
  std::string dn;
  // 真表示主链接携带 inode 副本，假表示远程链接。
  bool is_primary = false;

 public:
  // 返回发送端记录的委派边界。
  dirfrag_t get_subtree() const { return subtree; }
  // 为接收端查找父目录提供精确分片键。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 借用消息内的名字，查找期间需要保留消息引用。
  const std::string& get_dn() const { return dn; }
  // 接收端据此选择恢复 inode 副本或解码远程链接。
  bool get_is_primary() const { return is_primary; }

  // 发送端按链接类型填充缓冲区，主链接解码后可唤醒等待 inode 的请求。
  ceph::buffer::list bl;

protected:
  // 接收端先建立空消息，再从载荷确定链接类型。
  MDentryLink() :
    MMDSOp(MSG_MDS_DENTRYLINK, HEAD_VERSION, COMPAT_VERSION) { }
  // 复制子树、父分片和名称，调用方还要按同一主链接标志填充缓冲区。
  MDentryLink(dirfrag_t r, dirfrag_t df, std::string_view n, bool p) :
    MMDSOp(MSG_MDS_DENTRYLINK, HEAD_VERSION, COMPAT_VERSION),
    subtree(r),
    dirfrag(df),
    dn(n),
    is_primary(p) {}
  // 最后一个消息引用释放时回收名称和链接缓冲区。
  ~MDentryLink() final {}

public:
  std::string_view get_type_name() const override { return "dentry_link";}
  void print(std::ostream& o) const override {
    o << "dentry_link(" << dirfrag << " " << dn << ")";
  }
  
  // 恢复目录项定位信息，将链接内容留给 MDCache 在核对空目录项后解码。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(subtree, p);
    decode(dirfrag, p);
    decode(dn, p);
    // 先取得解释缓冲区所需的类型，避免用远程链接格式读取 inode。
    decode(is_primary, p);
    decode(bl, p);
  }
  // 依次发送子树边界、目录项位置和带类型标志的链接内容。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(subtree, payload);
    encode(dirfrag, payload);
    encode(dn, payload);
    // 标志与后续缓冲区必须来自同一份链接状态。
    encode(is_primary, payload);
    encode(bl, payload);
  }
private:
  // 两种消息工厂均可构造受保护的目录项链接通知。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
