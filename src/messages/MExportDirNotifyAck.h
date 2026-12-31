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

#ifndef CEPH_MEXPORTDIRNOTIFYACK_H
#define CEPH_MEXPORTDIRNOTIFYACK_H

#include "messages/MMDSOp.h"

// 旁观者回报已处理通知，发送端按当前迁移阶段和回信来源推进等待集合。
class MExportDirNotifyAck final : public MMDSOp {
private:
  // 预警和最终通知共用第 1 版回信格式。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 根分片用于查找导出状态，找不到导出记录时还可能对应正在撤销的导入。
  dirfrag_t dirfrag;
  // 回显通知要求的新权威，即使旁观者没有对应目录也会携带该值。
  std::pair<__s32,__s32> new_auth;

 public:
  // 让迁移器按目录定位等待回信的状态。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 取消导出时检查第二项是否为 CDIR_AUTH_UNKNOWN，排除迟到的双权威预警回信。
  std::pair<__s32,__s32> get_new_auth() const { return new_auth; }
  
protected:
  // 接收时由消息类型选择此回信对象。
  MExportDirNotifyAck() :
    MMDSOp{MSG_MDS_EXPORTDIRNOTIFYACK, HEAD_VERSION, COMPAT_VERSION} {}
  // 沿用原通知的分片、事务号和目标权威，不附加本地更新成功标志。
  MExportDirNotifyAck(dirfrag_t df, uint64_t tid, std::pair<__s32,__s32> na) :
    MMDSOp{MSG_MDS_EXPORTDIRNOTIFYACK, HEAD_VERSION, COMPAT_VERSION}, dirfrag(df), new_auth(na) {
    // 消息头保留原事务号，通知回信处理器按阶段和来源移除等待项。
    set_tid(tid);
  }
  ~MExportDirNotifyAck() final {}

public:
  std::string_view get_type_name() const override { return "ExNotA"; }
  void print(std::ostream& o) const override {
    o << "export_notify_ack(" << dirfrag << ")";
  }

  // 把通知对象与目标权威一起回传，来源由消息头提供。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写分片再写权威对，供接收方区分不同迁移阶段。
    encode(dirfrag, payload);
    encode(new_auth, payload);
  }
  // 还原回信后由迁移器决定是否开始导出、完成导出或结束撤销。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 分片定位迁移记录，目标权威用于取消阶段的额外检查。
    decode(dirfrag, p);
    decode(new_auth, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
