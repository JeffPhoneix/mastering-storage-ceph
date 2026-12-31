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



#ifndef CEPH_MOSDALIVE_H
#define CEPH_MOSDALIVE_H

#include "messages/PaxosServiceMessage.h"

// OSD 请求监视器推进映射中的 up_thru，表明自己至少在指定时期仍存活。
class MOSDAlive final : public PaxosServiceMessage {
public:
  // OSD 在 mon_report_lock 下比较目标与当前 up_thru，只有目标更大时才发送。
  // 监视器用目标下限判重，已达到时直接回图，无需再提案。
  epoch_t want = 0;

  // h 是本机已有的映射版本，真正更新 up_thru 时用 h，w 只表示所需下限。
  MOSDAlive(epoch_t h, epoch_t w) : PaxosServiceMessage{MSG_OSD_ALIVE, h}, want(w) {}
  // 解码前两个版本均从零开始，随后分别由公共头和正文覆盖。
  MOSDAlive() : MOSDAlive{0, 0} {}
private:
  // 发送方将消息交给 MonClient，引用计数归零时释放。
  ~MOSDAlive() final {}

public:
  // 把已有版本和目标下限放到协议的不同位置。
  void encode_payload(uint64_t features) override {
    // 公共头先写已有版本，监视器仅在它超过已提交或待提交的进度时推进 up_thru。
    // 提案回调成功时按此版本回图，遇到可重试错误则重新分派请求，取消时不回图。
    paxos_encode();
    using ceph::encode;
    // 正文仅追加期望的 up_thru 下限。
    encode(want, payload);
  }
  // 接收端分别还原判重和更新需要的两个版本。
  void decode_payload() override {
    auto p = payload.cbegin();
    // 先恢复发送者已持有的版本并跨过兼容字段。
    paxos_decode(p);
    using ceph::decode;
    // 读出目标，交由监视器在检查权限、在线状态和地址后比较。
    decode(want, p);
  }

  // 区分推进 up_thru 的请求与周期性信标。
  std::string_view get_type_name() const override { return "osd_alive"; }
  // 同时展示目标和已有版本，便于区分判重条件与写入值。
  void print(std::ostream &out) const override {
    out << "osd_alive(want up_thru " << want << " have " << version << ")";
  }
private:
  // 消息工厂可以按空构造路径接收存活请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
