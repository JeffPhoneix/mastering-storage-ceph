// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Inktank, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_MMON_HEALTH_H
#define CEPH_MMON_HEALTH_H

#include "msg/Message.h"
#include "messages/MMonQuorumService.h"
#include "mon/mon_types.h"

// 旧版法定人数健康消息仍保留编解码格式，当前 Monitor 分派时会丢弃它。
class MMonHealth final : public MMonQuorumService {
public:
  // 旧健康协议只定义了第一版正文。
  static constexpr int HEAD_VERSION = 1;

  // 旧格式以服务编号区分统计来源。
  int service_type = 0;
  // 服务内操作编号紧跟服务类型，默认零值留待解码。
  int service_op = 0;

  // service specific data
  // 统计快照包括数据目录文件系统容量、更新时间和监视器数据库统计。
  DataStats data_stats;

  // 沿用法定人数服务的轮次头，区别于现用的健康检查消息。
  MMonHealth() : MMonQuorumService{MSG_MON_HEALTH, HEAD_VERSION} { }

private:
  // 消息释放时一并回收旧统计快照。
  ~MMonHealth() final { }

public:
  // 该名称用于识别已废弃的健康消息。
  std::string_view get_type_name() const override { return "mon_health"; }
  // 从基类读取选举纪元与轮次来标识这次统计。
  void print(std::ostream &o) const override {
    o << "mon_health("
      << " e " << get_epoch()
      << " r " << get_round()
      << " )";
  }

  // 按旧协议恢复统计快照，解码不更新健康检查表。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读取纪元和轮次，再按类型、操作和统计值的次序解析。
    service_decode(p);
    decode(service_type, p);
    decode(service_op, p);
    decode(data_stats, p);
  }

  // 保留与旧接收端一致的统计消息布局。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 基类写入纪元和轮次，后面才是服务标识与统计正文。
    service_encode();
    encode(service_type, payload);
    encode(service_op, payload);
    encode(data_stats, payload);
  }
};

#endif /* CEPH_MMON_HEALTH_H */
