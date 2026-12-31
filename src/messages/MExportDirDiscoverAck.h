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

#ifndef CEPH_MEXPORTDIRDISCOVERACK_H
#define CEPH_MEXPORTDIRDISCOVERACK_H

#include "include/types.h"
#include "messages/MMDSOp.h"

// 报告迁移根发现阶段的结果，成功只说明目标目录 inode 已被导入方固定。
class MExportDirDiscoverAck final : public MMDSOp {
private:
  // 第 1 版同时传递根分片和发现是否成功。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 供导出端查找对应的目录和正在进行的迁移。
  dirfrag_t dirfrag;
  // 导入端不再活跃或路径遍历因静止操作返回 -EAGAIN 时显式回送失败。
  bool success;

 public:
  // 需要目录身份时可只取 inode 号。
  inodeno_t get_ino() const { return dirfrag.ino; }
  // 返回完整分片键，供导出端查找本轮迁移。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 匹配当前事务和对端后，成功则释放阻挡冻结的权威引用，失败则尝试取消导出。
  bool is_success() const { return success; }

protected:
  // 接收端在解码前尚无有效的成功标志。
  MExportDirDiscoverAck() : MMDSOp{MSG_MDS_EXPORTDIRDISCOVERACK, HEAD_VERSION, COMPAT_VERSION} {}
  // 固定目录 inode 后默认回送成功，拒绝导入时调用方须显式传入假值。
  MExportDirDiscoverAck(dirfrag_t df, uint64_t tid, bool s=true) :
    MMDSOp{MSG_MDS_EXPORTDIRDISCOVERACK, HEAD_VERSION, COMPAT_VERSION},
    dirfrag(df), success(s) {
    // 回显请求事务号，使已取消或被替换的迁移不会被旧应答推进。
    set_tid(tid);
  }
  // 应答引用释放不解除导入方对目录 inode 的固定。
  ~MExportDirDiscoverAck() final {}

public:
  std::string_view get_type_name() const override { return "ExDisA"; }
  void print(std::ostream& o) const override {
    o << "export_discover_ack(" << dirfrag;
    if (success) 
      o << " success)";
    else
      o << " failure)";
  }

  // 还原迁移根和阶段结果，旧应答由迁移器结合来源和事务号过滤。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(success, p);
  }
  // 发送根分片和布尔结果，不携带路径遍历的具体错误码。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(success, payload);
  }
private:
  // 两种消息工厂均可创建迁移发现的成功或失败应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
