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


#ifndef CEPH_MSTATFSREPLY_H
#define CEPH_MSTATFSREPLY_H

#include "include/ceph_fs_encoder.h"

// 监视器只在查询通过检查后填入统计，应答结构没有独立的错误码。
class MStatfsReply : public Message {
public:
  // 固定结构包含集群、统计版本、以 KiB 计的容量及对象个数。
  struct ceph_mon_statfs_reply h{};

  // 接收时先将统计结构置零，随后由载荷整体覆盖。
  MStatfsReply() : Message{CEPH_MSG_STATFS_REPLY} {}
  // 构造时只填应答身份和版本，统计值由监视器查询摘要后写入。
  MStatfsReply(uuid_d &f, ceph_tid_t t, epoch_t epoch)
    : Message{CEPH_MSG_STATFS_REPLY} {
    // 将请求中的集群标识按固定字节数复制到协议结构。
    memcpy(&h.fsid, f.bytes(), sizeof(h.fsid));
    // Objecter 在锁内按原事务号查找请求，已取消的请求不会再次完成。
    header.tid = t;
    // 此处记录统计服务已提交版本，客户端只用较新值推进已见进度。
    h.version = epoch;
  }

  std::string_view get_type_name() const override { return "statfs_reply"; }
  void print(std::ostream& out) const override {
    out << "statfs_reply(" << header.tid << ")";
  }

  // 统计结构整体写入载荷，事务号仍由消息头传递。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(h, payload);
  }
  // 恢复结构后由 Objecter 将统计结果交给异步完成回调。
  void decode_payload() override {
    auto p = payload.cbegin();
    decode(h, p);
  }
private:
  // 工厂可创建空应答供接收路径填充。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
