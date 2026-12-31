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
#ifndef CEPH_MMON_QUORUM_SERVICE_H
#define CEPH_MMON_QUORUM_SERVICE_H

#include "msg/Message.h"

// 旧版 MMonHealth 复用此消息前缀，当前 Monitor 收到该旧类型后直接丢弃。
class MMonQuorumService : public Message {
public:
  // 服务所属的时期由派生消息填写，零为初始值。
  epoch_t epoch = 0;
  // 同一时期内的服务轮次独立传输，不能当作 OSDMap 版本。
  version_t round = 0;

protected:
  // 派生类选择消息类型和当前格式，共用的最低兼容版本为一。
  MMonQuorumService(int type, int head)
    : Message{type, head, 1}
  {}
  // 基类析构受保护，由具体消息的销毁路径调用。
  ~MMonQuorumService() override {}

public:
  // 只替换时期，切换时期时需由调用方自行设置轮次。
  void set_epoch(epoch_t e) {
    epoch = e;
  }

  // 记录服务指定的轮次，基类不自动递增。
  void set_round(version_t r) {
    round = r;
  }

  // 返回消息携带的时期，不查询本机选举状态。
  epoch_t get_epoch() const {
    return epoch;
  }

  // 读取发送端写入的轮次，便于与时期一起标识本次消息。
  version_t get_round() const {
    return round;
  }

  // 派生类先写公共前缀，再追加自己的服务字段。
  void service_encode() {
    using ceph::encode;
    // 时期在前，轮次紧随其后，两者按各自的整数宽度编码。
    encode(epoch, payload);
    encode(round, payload);
  }

  // 沿派生类传入的游标读取前缀，返回时游标指向服务专有数据。
  void service_decode(ceph::buffer::list::const_iterator &p) {
    using ceph::decode;
    // 按写入顺序恢复时期和轮次。
    decode(epoch, p);
    decode(round, p);
  }

  // 基类不知道具体服务布局，遗漏编码覆写会直接中止进程。
  void encode_payload(uint64_t features) override {
    ceph_abort_msg("MMonQuorumService message must always be a base class");
  }

  // 派生类必须接管解码，不能只读公共前缀便接受整条消息。
  void decode_payload() override {
    ceph_abort_msg("MMonQuorumService message must always be a base class");
  }

  // 提供基类类型名，具体服务可覆写。
  std::string_view get_type_name() const override { return "quorum_service"; }
};

#endif /* CEPH_MMON_QUORUM_SERVICE_H */
