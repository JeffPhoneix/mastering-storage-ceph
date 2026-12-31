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


#ifndef CEPH_MCLIENTLEASE_H
#define CEPH_MCLIENTLEASE_H

#include <string_view>

#include "msg/Message.h"

// 客户端与 Locker 通过目录项租约协调名称缓存的撤销、释放和续期。
class MClientLease final : public SafeMessage {
public:
  // 固定头保存动作、租约代次、目录标识、快照区间和有效时长。
  struct ceph_mds_lease h;
  // Locker 在父目录内按此名称选择目录分片并查找目录项。
  std::string dname;
  
  // 客户端收到撤销后即使本地已无该目录项，也会在会话有效时回送释放消息。
  int get_action() const { return h.action; }
  // 释放或确认必须匹配当前租约序号，迟到的旧确认不能删除新租约。
  ceph_seq_t get_seq() const { return h.seq; }
  // 返回租约涵盖的权限位。
  int get_mask() const { return h.mask; }
  // 返回查找目录项所需的父目录号。
  inodeno_t get_ino() const { return inodeno_t(h.ino); }
  // 读取快照区间下界。
  snapid_t get_first() const { return snapid_t(h.first); }
  // Locker 用上界与目录号一起查找对应版本的目录。
  snapid_t get_last() const { return snapid_t(h.last); }

protected:
  // 接收端等待从消息体恢复租约。
  MClientLease() : SafeMessage(CEPH_MSG_CLIENT_LEASE) {}
  // 续期获准时复制请求内容，供 Locker 单独填写新序号和时长。
  // Locker 先检查目录项锁能否出租，获准后更新到期队列再发送副本。
  MClientLease(const MClientLease& m) :
    SafeMessage(CEPH_MSG_CLIENT_LEASE),
    h(m.h),
    dname(m.dname) {}
  // 构造暂未指定目录项名称的租约消息。
  MClientLease(int ac, ceph_seq_t seq, int m, uint64_t i, uint64_t sf, uint64_t sl) :
    SafeMessage(CEPH_MSG_CLIENT_LEASE) {
    // 将动作与本次操作针对的租约代次绑定。
    h.action = ac;
    h.seq = seq;
    h.mask = m;
    // 用目录号和快照范围限定对象版本。
    h.ino = i;
    h.first = sf;
    h.last = sl;
    // 时长以毫秒计，构造请求时尚未授予新的有效期。
    h.duration_ms = 0;
  }
  // 发送具名目录项的租约操作时复制名称，避免借用调用者的字符串。
  MClientLease(int ac, ceph_seq_t seq, int m, uint64_t i, uint64_t sf, uint64_t sl, std::string_view d) :
    SafeMessage(CEPH_MSG_CLIENT_LEASE),
    dname(d) {
    // 把权限范围和序号一起交给对端校验。
    h.action = ac;
    h.seq = seq;
    h.mask = m;
    // 同名目录项还需结合父目录及快照区间区分。
    h.ino = i;
    h.first = sf;
    h.last = sl;
    // 续期是否获准由目录项锁的可租用状态决定，此处不预设期限。
    h.duration_ms = 0;
  }
  ~MClientLease() final {}

public:
  std::string_view get_type_name() const override { return "client_lease"; }
  void print(std::ostream& out) const override {
    out << "client_lease(a=" << ceph_lease_op_name(get_action())
	<< " seq " << get_seq()
	<< " mask " << get_mask();
    out << " " << get_ino();
    if (h.last != CEPH_NOSNAP)
      out << " [" << snapid_t(h.first) << "," << snapid_t(h.last) << "]";
    if (dname.length())
      out << "/" << dname;
    out << ")";
  }

  // 按固定头、变长名称的顺序恢复租约。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(h, p);
    // 即使名称为空也要消费字符串长度。
    decode(dname, p);
  }
  // 在固定字段之后单独写入目录项名。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(h, payload);
    // 保留完整名称供接收端按目录分片查找。
    encode(dname, payload);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
