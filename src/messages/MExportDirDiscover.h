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

#ifndef CEPH_MEXPORTDIRDISCOVER_H
#define CEPH_MEXPORTDIRDISCOVER_H

#include "common/filepath.h"
#include "include/types.h"
#include "messages/MMDSOp.h"

// 导出方发出发现请求后即启动冻结，保留权威引用以阻止冻结在目标固定目录 inode 前完成。
class MExportDirDiscover final : public MMDSOp {
private:
  // 第 1 版传递发起者、根分片和查找路径，重入进度留在本地。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 导出方的 MDS 编号，导入方记录为迁移对端并向其回复。
  mds_rank_t from = -1;
  // 以整个分片为导入状态的键，发现阶段先查它所属的目录 inode。
  dirfrag_t dirfrag;
  // 本地缺少目标 inode 时，导入方带上路径已锁定和导入标志遍历此路径。
  filepath path;

 public:
  // 提供发起迁移的节点，异步查找返回后还要与已登记的对端比较。
  mds_rank_t get_source_mds() const { return from; }
  // 提取目录编号，不含根分片的划分信息。
  inodeno_t get_ino() const { return dirfrag.ino; }
  // 返回完整迁移根，用以区分同一目录的不同分片。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 借用请求保存的路径，迁移器复制后交给路径遍历。
  const filepath& get_path() const { return path; }

  // 此成员不参与编解码，实际重入由回调传给 handle_export_discover 的同名参数标识。
  bool started;

protected:
  // 新接收的发现消息从未开始的初值构造。
  MExportDirDiscover() :     
    MMDSOp{MSG_MDS_EXPORTDIRDISCOVER, HEAD_VERSION, COMPAT_VERSION},
    started(false) { }
  // 复制根、路径和来源，异步等待缓存打开时可继续持有原消息。
  MExportDirDiscover(dirfrag_t df, filepath& p, mds_rank_t f, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRDISCOVER, HEAD_VERSION, COMPAT_VERSION},
    from(f), dirfrag(df), path(p), started(false) {
    // 重入时若原事务已撤销或被替换，迁移器丢弃旧回调。
    set_tid(tid);
  }
  // 等待遍历的回调持有请求引用，最后一次释放时才销毁路径副本。
  ~MExportDirDiscover() final {}

public:
  std::string_view get_type_name() const override { return "ExDis"; }
  void print(std::ostream& o) const override {
    o << "export_discover(" << dirfrag << " " << path << ")";
  }

  // 还原来源和目标位置，接收端先检查是否仍可接受导入。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(from, p);
    decode(dirfrag, p);
    decode(path, p);
  }

  // 将导出方编号与根及路径一起发送，事务号另由消息头携带。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(from, payload);
    encode(dirfrag, payload);
    encode(path, payload);
  }
private:
  // 两套消息工厂均可构造带路径的迁移发现请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
