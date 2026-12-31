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



#ifndef CEPH_MOSDPGTEMP_H
#define CEPH_MOSDPGTEMP_H

#include "messages/PaxosServiceMessage.h"

// OSD 按是否强制分批上报临时 acting 集合，由监视器写入 OSDMap 增量。
class MOSDPGTemp final : public PaxosServiceMessage {
public:
  // 记录提出映射时的地图版本，监视器可据此回复更新的地图。
  epoch_t map_epoch = 0;
  // 每个 PG 对应有序的 OSD 编号列表，空列表请求清除该 PG 的临时映射。
  std::map<pg_t, std::vector<int32_t> > pg_temp;
  // 强制批次跳过普通的主 OSD 和映射差异检查，仍需通过会话、权限及来源检查。
  bool forced = false;

  // 用同一个 OSDMap epoch 初始化服务版本和映射报告版本。
  MOSDPGTemp(epoch_t e)
    : PaxosServiceMessage{MSG_OSD_PGTEMP, e, HEAD_VERSION, COMPAT_VERSION},
      map_epoch(e)
  {}
  // 接收端从零版本开始，旧报文沿用非强制默认值。
  MOSDPGTemp()
    : MOSDPGTemp(0)
  {}
private:
  // 消息引用释放完毕时一并销毁这批临时映射。
  ~MOSDPGTemp() final {}

public:
  // 整批映射共用一个强制标志，发送方须将不同策略分开发送。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写 Paxos 头，再显式写出映射依据的地图版本。
    paxos_encode();
    encode(map_epoch, payload);
    // 保留向量顺序和空向量，末尾附加本批的强制策略。
    encode(pg_temp, payload);
    encode(forced, payload);
  }
  // 按消息格式版本恢复临时映射与预处理策略。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 从公共头接续读取报告版本和各 PG 的目标集合。
    paxos_decode(p);
    decode(map_epoch, p);
    decode(pg_temp, p);
    // 只有第二版起携带强制位，第一版按普通请求检查。
    if (header.version >= 2) {
      decode(forced, p);
    }
  }

  std::string_view get_type_name() const override { return "osd_pgtemp"; }
  void print(std::ostream &out) const override {
    out << "osd_pgtemp(e" << map_epoch << " " << pg_temp << " v" << version << ")";
  }
private:
  // 当前发送第二版，保留第一版可识别的映射前缀。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
