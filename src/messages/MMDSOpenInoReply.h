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

#ifndef CEPH_MDSOPENINOREPLY_H
#define CEPH_MDSOPENINOREPLY_H

#include <ostream>
#include <vector>

#include "messages/MMDSOp.h"

// 返回定位 inode 的线索，接收方还需根据是否要建立副本选择后续动作。
class MMDSOpenInoReply final : public MMDSOp {
public:
  // 第一版同时传递父链、候选 rank 和错误码。
  static constexpr int HEAD_VERSION = 1;
  // 最低兼容版本与当前应答布局一致。
  static constexpr int COMPAT_VERSION = 1;
  // 接收方按 inode 查找在途记录，只接纳当前正在询问的来源。
  inodeno_t ino;
  // 权威端从目标沿父目录项上溯，逐项记录父 inode、名称和子 inode 版本。
  std::vector<inode_backpointer_t> ancestors;
  // 无父链且无错误时才尝试此提示，MDS_RANK_NONE 表示没有候选。
  mds_rank_t hint;
  // 零表示未报告错误，负值交回 do_open_ino 决定下一步。
  int32_t error;

protected:
  // 接收对象先将错误清零，解码时再以线上的值为准。
  MMDSOpenInoReply() : MMDSOp{MSG_MDS_OPENINOREPLY, HEAD_VERSION, COMPAT_VERSION}, error(0) {}
  // 允许仅返回提示或错误，命中权威 inode 时调用方另行填充父链。
  MMDSOpenInoReply(ceph_tid_t t, inodeno_t i, mds_rank_t h=MDS_RANK_NONE, int e=0) :
    MMDSOp{MSG_MDS_OPENINOREPLY, HEAD_VERSION, COMPAT_VERSION}, ino(i), hint(h), error(e) {
    // 回显原请求事务号，当前处理函数按 inode 和正在等待的来源筛选应答。
    header.tid = t;
  }


public:
  std::string_view get_type_name() const override { return "openinoreply"; }
  void print(std::ostream &out) const override {
    out << "openinoreply(" << header.tid << " "
	<< ino << " " << hint << " " << ancestors << ")";
  }

  // 三种结果共用固定布局，未使用的父链仍占一个空向量位置。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写目标和父链，再写候选 rank 与遍历返回码。
    encode(ino, payload);
    encode(ancestors, payload);
    encode(hint, payload);
    encode(error, payload);
  }
  // 还原所有线索，接收期间本地已缓存目标时优先使用本地权威信息。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    // 父链非空时可直接返回来源 rank，要求副本则继续沿父链发现对象。
    decode(ancestors, p);
    // 没有父链时先检查错误，再考虑非本机的有效提示并继续探询。
    decode(hint, p);
    decode(error, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
