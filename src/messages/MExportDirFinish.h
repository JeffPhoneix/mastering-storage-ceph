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

#ifndef CEPH_MEXPORTDIRFINISH_H
#define CEPH_MEXPORTDIRFINISH_H

#include "messages/MMDSOp.h"

// 旧权威端通知导入方推进收尾，等待其他 MDS 确认期间可先让客户端完成能力切换。
class MExportDirFinish final : public MMDSOp {
private:
  // 第 1 版通过末尾布尔值区分中间通知与最终通知。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 标识已进入应答或收尾阶段的导入子树。
  dirfrag_t dirfrag;
  // 假值让导入方保留冻结状态等待最后通知，真值允许清理导入状态并解冻。
  bool last;

 public:
  // 以迁移根查找目录和导入记录，处理前还需核对事务号。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 传给 import_finish 决定是否在能力合并后停留于 IMPORT_FINISHING。
  bool is_last() const { return last; }
  
protected:
  // 接收对象先按非最终通知初始化，实际阶段由载荷给出。
  MExportDirFinish() :
    MMDSOp{MSG_MDS_EXPORTDIRFINISH, HEAD_VERSION, COMPAT_VERSION}, last(false) {}
  // 没有其他通知应答要等时可直接发送最终通知，无需先发送假值。
  MExportDirFinish(dirfrag_t df, bool l, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRFINISH, HEAD_VERSION, COMPAT_VERSION}, dirfrag(df), last(l) {
    // 中间与最终通知共用本轮迁移事务号，接收端断言其与导入记录一致。
    set_tid(tid);
  }
  // 释放消息不改变冻结状态，只有迁移器执行最终收尾才会解冻子树。
  ~MExportDirFinish() final {}

public:
  std::string_view get_type_name() const override { return "ExFin"; }
  void print(std::ostream& o) const override {
    o << "export_finish(" << dirfrag << (last ? " last" : "") << ")";
  }
  
  // 在根分片后写入最终标志，消息类型本身无法区分两次通知。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(dirfrag, payload);
    encode(last, payload);
  }
  // 还原分片和收尾阶段，最终处理会提交完成日志、处理延迟淘汰并解冻。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(dirfrag, p);
    decode(last, p);
  }
private:
  // 为两套工厂开放指定收尾阶段的消息构造函数。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
