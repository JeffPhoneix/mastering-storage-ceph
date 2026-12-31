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

#ifndef CEPH_MEXPORTDIRACK_H
#define CEPH_MEXPORTDIRACK_H

#include "MExportDir.h"
#include "messages/MMDSOp.h"

// 导入开始日志回调确认仍处于 IMPORT_LOGGINGSTART 后，导入方整理能力结果并发回应答。
class MExportDirAck final : public MMDSOp {
public:
  // 旧权威端用根分片定位仍被冻结且处于导出阶段的子树。
  dirfrag_t dirfrag;
  // 按 inode 号再按客户端编号保存导入结果，供旧端通知客户端切换能力。
  ceph::buffer::list imported_caps;

  // 供导出方查找对应目录和导出状态。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  
protected:
  // 接收对象先按消息类型建立，等待恢复根分片和能力结果。
  MExportDirAck() : MMDSOp{MSG_MDS_EXPORTDIRACK} {}
  // 导入方使用已记录的根分片和事务号构造本阶段应答。
  MExportDirAck(dirfrag_t df, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRACK}, dirfrag(df) {
    // 旧端核对事务号后才保存对端能力信息并进入 EXPORT_LOGGINGFINISH。
    set_tid(tid);
  }
  // 缓冲区随消息释放，旧端已解出的能力结果保存在导出状态中。
  ~MExportDirAck() final {}

public:
  std::string_view get_type_name() const override { return "ExAck"; }
  void print(std::ostream& o) const override {
    o << "export_ack(" << dirfrag << ")";
  }

  // 先定位迁移根，再取出交给迁移器解码的两级能力映射。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(imported_caps, p);
  }
  // 只回传根和能力结果，导入方仍要等待后续完成通知才能解冻。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(imported_caps, payload);
  }
private:
  // 允许两套工厂以导入事务信息创建业务应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
