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


#ifndef CEPH_MEXPORTDIR_H
#define CEPH_MEXPORTDIR_H

#include "messages/MMDSOp.h"

// 导出方将冻结子树交给已准备好的导入方，接收方还要记录导入开始日志。
class MExportDir final : public MMDSOp {
public:
  // 标识迁移根，接收端要求该分片处于 IMPORT_PREPPED 且来源和事务号匹配。
  dirfrag_t dirfrag;
  // 从根递归编码的目录、目录项和 inode 状态，接收端逐段恢复并记录导入内容。
  ceph::buffer::list export_data;
  // 列出递归导出停止处的子树边界，接收端校验后将边界写入导入开始日志。
  std::vector<dirfrag_t> bounds;
  // 依次封装客户端实例表和元数据表，导入端先据此准备会话再恢复目录内容。
  ceph::buffer::list client_map;

protected:
  // 为接收端预留尚未填充的迁移数据和边界列表。
  MExportDir() : MMDSOp{MSG_MDS_EXPORTDIR} {}
  // 绑定本轮迁移的根分片，实际子树和客户端数据由迁移器随后填充。
  MExportDir(dirfrag_t df, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIR}, dirfrag(df) {
    // 沿用发现和准备阶段的事务号，导入端在修改权威归属前核对。
    set_tid(tid);
  }
  // 最后一个消息引用释放时回收传输缓冲区，导入状态由迁移器继续持有。
  ~MExportDir() final {}

public:
  std::string_view get_type_name() const override { return "Ex"; }
  void print(std::ostream& o) const override {
    o << "export(" << dirfrag << ")";
  }

  // 将一个嵌套子树的根追加为边界，该调用不负责递归编码目录内容。
  void add_export(dirfrag_t df) { 
    bounds.push_back(df); 
  }

  // 线路布局先给出根和边界，再封装子树内容与会话数据。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(bounds, payload);
    // 两段数据已由迁移器编码，此处只按缓冲区写入。
    encode(export_data, payload);
    encode(client_map, payload);
  }
  // 先拆出边界及两段独立缓冲区，业务层可优先读取位于末尾的会话表。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(bounds, p);
    decode(export_data, p);
    decode(client_map, p);
  }
private:
  // 由两套消息工厂访问受保护的子树迁移构造函数。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
