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

#ifndef CEPH_MEXPORTDIRCANCEL_H
#define CEPH_MEXPORTDIRCANCEL_H

#include "include/types.h"
#include "messages/MMDSOp.h"

// 撤回发现或准备阶段的目录迁移，导入端按当前阶段逆向清理已取得的资源。
class MExportDirCancel final : public MMDSOp {
private:
  // 第 1 版只在载荷内标识迁移根，事务号随消息头传递。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 接收端按根分片查询导入状态，查不到时忽略取消。
  dirfrag_t dirfrag;

 public:
  // 返回回滚入口所用的分片键，具体清理步骤取决于本地导入进度。
  dirfrag_t get_dirfrag() const { return dirfrag; }

protected:
  // 为收到的取消请求创建尚未解码根分片的对象。
  MExportDirCancel() : MMDSOp{MSG_MDS_EXPORTDIRCANCEL, HEAD_VERSION, COMPAT_VERSION} {}
  // 导出方用被取消的根和本轮事务号构造撤回通知。
  MExportDirCancel(dirfrag_t df, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRCANCEL, HEAD_VERSION, COMPAT_VERSION}, dirfrag(df) {
    // 消息头记录原事务号，当前 handle_export_cancel 仅按分片查状态，未比较此号。
    set_tid(tid);
  }
  // 消息销毁不触发回滚，固定引用和冻结状态由导入端显式撤销。
  ~MExportDirCancel() final {}

public:
  std::string_view get_type_name() const override { return "ExCancel"; }
  void print(std::ostream& o) const override {
    o << "export_cancel(" << dirfrag << ")";
  }

  // 只发送回滚目标，不把发送方看到的迁移阶段当作对端状态。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
  }
  // 还原根分片，已准备完毕的导入需要移除固定引用、恢复权威归属并解冻。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
  }
private:
  // 两种工厂均可用迁移根和事务号构造取消消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
