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

#ifndef CEPH_MCLIENTSNAP_H
#define CEPH_MCLIENTSNAP_H

#include <ostream>
#include <vector>

#include "msg/Message.h"

#include "include/buffer.h"
#include "include/ceph_fs.h" // for ceph_mds_snap_head
#include "include/ceph_fs_encoder.h"
#include "include/fs_types.h" // for inodeno_t

// MDS 向客户端推送快照域变化，域分裂还需要重新归属一批对象和子域。
class MClientSnap final : public SafeMessage {
public:
  // 头中保存动作、分裂目标、两个列表计数和轨迹字节数。
  ceph_mds_snap_head head;
  // 快照域轨迹供客户端更新上下文，分裂时首个域必须匹配目标。
  ceph::buffer::list bl;
  
  // (for split only)
  // 待迁移的非快照 inode 编号，客户端跳过已属于更新域的对象。
  std::vector<inodeno_t> split_inos;
  // 需调整父域的子域编号，客户端仅修改本地已有的子域。
  std::vector<inodeno_t> split_realms;

protected:
  // 为指定快照操作建立尚未填入分裂信息的消息。
  MClientSnap(int o=0) : 
    SafeMessage{CEPH_MSG_CLIENT_SNAP} {
    // 清空目标和长度字段，避免普通更新误带分裂状态。
    memset(&head, 0, sizeof(head));
    head.op = o;
  }
  ~MClientSnap() final {}

public:  
  std::string_view get_type_name() const override { return "client_snap"; }
  void print(std::ostream& out) const override {
    out << "client_snap(" << ceph_snap_op_name(head.op);
    if (head.split)
      out << " split=" << inodeno_t(head.split);
    out << " tracelen=" << bl.length();
    out << ")";
  }

  // 头中统一给出后面三个无长度前缀区段的边界。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 两个列表按元素数计量，轨迹单独按字节计量。
    head.num_split_inos = split_inos.size();
    head.num_split_realms = split_realms.size();
    head.trace_len = bl.length();
    // 先写定长头，随后按对象、子域和轨迹的顺序紧排。
    encode(head, payload);
    ceph::encode_nohead(split_inos, payload);
    ceph::encode_nohead(split_realms, payload);
    ceph::encode_nohead(bl, payload);
  }
  // 使用固定头给出的计数分别切分两个列表与轨迹。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(head, p);
    // 对象与子域均为编号列表，但客户端迁移时用途不同。
    ceph::decode_nohead(head.num_split_inos, split_inos, p);
    ceph::decode_nohead(head.num_split_realms, split_realms, p);
    // 最后仅取声明长度的快照域信息。
    ceph::decode_nohead(head.trace_len, bl, p);
    // 三个区段应耗尽载荷，否则触发断言。
    ceph_assert(p.end());
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
