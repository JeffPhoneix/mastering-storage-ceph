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

#ifndef CEPH_MEXPORTDIRPREPACK_H
#define CEPH_MEXPORTDIRPREPACK_H

#include "include/types.h"
#include "messages/MMDSOp.h"

// 导入端通过原连接报告准备结果，成功仅允许导出端进入预警阶段。
class MExportDirPrepAck final : public MMDSOp {
private:
  // 第 1 版准备回信同时包含分片和结果位。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 与来源 MDS 和消息头事务号一起匹配正在准备的导出。
  dirfrag_t dirfrag;
  // 导入端须处于活动状态、缓存可写且能依次持有根 inode 的 filelock 和 nestlock 写锁，冻结子树后才报告成功。
  bool success = false;

 public:
  // 导出端先由分片找到目录，再核对导出记录是否仍然有效。
  dirfrag_t get_dirfrag() const { return dirfrag; }

protected:
  // 消息工厂为收到的准备回信预置类型和版本。
  MExportDirPrepAck() :
    MMDSOp{MSG_MDS_EXPORTDIRPREPACK, HEAD_VERSION, COMPAT_VERSION} {}
  // 导入端把本轮准备结果与原请求的目录和事务号一起返回。
  MExportDirPrepAck(dirfrag_t df, bool s, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRPREPACK, HEAD_VERSION, COMPAT_VERSION}, dirfrag(df), success(s) {
    // 导出已撤销或同一目录开始新事务时，旧回信不能推进新事务。
    set_tid(tid);
  }
  ~MExportDirPrepAck() final {}

public:  
  // 匹配当前事务后，假值让导出端调用 export_try_cancel 取消迁移。
  bool is_success() const { return success; }
  std::string_view get_type_name() const override { return "ExPAck"; }
  void print(std::ostream& o) const override {
    o << "export_prep_ack(" << dirfrag << (success ? " success)" : " fail)");
  }

  // 按请求对象和结果位的顺序解析，结果由迁移器消费。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取目录标识，再取导入方明确给出的成功与否。
    decode(dirfrag, p);
    decode(success, p);
  }
  // 准备失败也发送同一类型的回信，失败原因不在载荷中。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写入根分片和布尔结果，事务号随公共消息头发送。
    encode(dirfrag, payload);
    encode(success, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
