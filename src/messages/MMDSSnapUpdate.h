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

#ifndef CEPH_MMDSSNAPUPDATE_H
#define CEPH_MMDSSNAPUPDATE_H

#include "messages/MMDSOp.h"

// 权威端把快照域变更发给其他 MDS，接收端按恢复进度决定能否通知客户端。
class MMDSSnapUpdate final : public MMDSOp {
private:
  // 定位持有快照域副本的 inode，本地没有副本也能处理表事务提交。
  inodeno_t ino;
  // 操作码供快照域失效和客户端通知使用。
  __s16 snap_op;

public:
  // 接收方处理表提交后才按此号查找缓存副本。
  inodeno_t get_ino() const { return ino; }
  // 传递原操作，生成全局通知时保留删除语义，其余统一为更新。
  int get_snap_op() const { return snap_op; }

  // 发送方用 encode_snap 生成一次快照域内容，分发给各目标。
  ceph::buffer::list snap_blob;

protected:
  // 接收工厂先选定快照更新类型，负载随后解码。
  MMDSSnapUpdate() : MMDSOp{MSG_MDS_SNAPUPDATE} {}
  // 关联发生变化的 inode、快照表事务及本次操作。
  MMDSSnapUpdate(inodeno_t i, version_t tid, int op) :
    MMDSOp{MSG_MDS_SNAPUPDATE}, ino(i), snap_op(op) {
      // 事务号大于零时接收方调用 SnapClient::notify_commit，零值跳过表提交。
      set_tid(tid);
    }
  // 消息销毁时释放对共享快照编码的引用。
  ~MMDSSnapUpdate() final {}

public:
  std::string_view get_type_name() const override { return "snap_update"; }
  void print(std::ostream& o) const override {
    o << "snap_update(" << ino << " table_tid " << get_tid() << ")";
  }

  // 事务号在公共头中，负载只写目标、操作和快照域内容。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    encode(snap_op, payload);
    encode(snap_blob, payload);
  }
  // 先恢复定位信息并保留快照字节，具体解码受副本状态约束。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    decode(snap_op, p);
    // 重加入期间仍在恢复的 inode 不在此处覆盖快照域，能更新但暂不能通知时会挂入待处理集合。
    decode(snap_blob, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
