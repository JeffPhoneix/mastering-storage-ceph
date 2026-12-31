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

#ifndef CEPH_MCLIENTCAPRELEASE_H
#define CEPH_MCLIENTCAPRELEASE_H

#include "include/ceph_fs_encoder.h"
#include "msg/Message.h"


// 客户端按目标 MDS 合并独立的能力归还记录，Locker 逐项核验后才移除能力。
class MClientCapRelease final : public SafeMessage {
 public:
  std::string_view get_type_name() const override { return "client_cap_release";}
  void print(std::ostream& out) const override {
    out << "client_cap_release(" << caps.size() << ")";
  }

  // 从固定头取得条目数，旧版在最后一条能力记录处结束。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取出批次计数，后面的向量没有自己的长度前缀。
    decode(head, p);
    // 仅按头中指定的条数消费记录，余下字节留给版本扩展。
    ceph::decode_nohead(head.num, caps, p);
    // 第一版没有 OSDMap 屏障，沿用零值。
    if (header.version >= 2) {
      decode(osd_epoch_barrier, p);
    }
  }
  // 用发送时的实际条目数生成批头。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    head.num = caps.size();
    encode(head, payload);
    // 省略向量计数，保持首项紧接固定头。
    ceph::encode_nohead(caps, payload);
    // 整批共享一个屏障，接收端在遍历前更新 Objecter。
    encode(osd_epoch_barrier, payload);
  }

  // 固定头只为本批记录提供计数。
  struct ceph_mds_cap_release head;
  // 每项以 inode 和能力标识定位，迁移与签发序号用于识别过期归还。
  // 冻结时 Locker 保存单项参数等待解冻，重试会重新查找对象并核验能力身份。
  // 签发序号落后时只清理旧撤销历史并重新评估收回进度，保留后来签发的能力。
  std::vector<ceph_mds_cap_item> caps;

  // The message receiver must wait for this OSD epoch
  // before actioning this cap release.
  // 取消在途对象操作后要求后续操作至少看到此 OSDMap 版本，零表示无额外要求。
  // MetaSession 合并多项时只提高屏障，避免后加入的较小版本放宽前面的限制。
  epoch_t osd_epoch_barrier = 0;

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 第二版追加屏障，第一版读者仍可解析记录前缀。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 为接收解码或客户端逐项追加准备空批次。
  MClientCapRelease() : 
    SafeMessage{CEPH_MSG_CLIENT_CAPRELEASE, HEAD_VERSION, COMPAT_VERSION}
  {
    // 尚未编码时也让空批次的计数为零。
    memset(&head, 0, sizeof(head));
  }
  ~MClientCapRelease() final {}
};

#endif
