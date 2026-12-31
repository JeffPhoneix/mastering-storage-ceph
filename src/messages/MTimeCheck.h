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

#ifndef CEPH_MTIMECHECK_H
#define CEPH_MTIMECHECK_H

#include <cstdint>
#include <map>

#include "include/encoding.h"
#include "include/utime.h"
#include "include/types.h" // for version_t
#include "msg/Message.h"

// 旧时钟检查协议用实体实例标识成员，当前 Monitor 分发时直接忽略该类型。
class MTimeCheck final : public Message {
public:
  // 旧消息自身使用第一版布局，与替代它的消息类型分别编号。
  static constexpr int HEAD_VERSION = 1;

  // 三种操作共用一套字段，操作码表明哪些数据有业务含义。
  enum {
    // 发起一次时钟探测。
    OP_PING = 1,
    // 携带应答侧采集的时间。
    OP_PONG = 2,
    // 携带各成员的偏差与延迟汇总。
    OP_REPORT = 3,
  };

  // 默认为零，解码或发送构造时才指定探测阶段。
  int op = 0;
  // 选举轮次标识本次检查所属的监视器任期。
  version_t epoch = 0;
  // 同一次选举内区分先后发起的检查轮次。
  version_t round = 0;

  // 探测应答的时间戳随公共布局传输。
  utime_t timestamp;
  // 旧报告按实体实例记录各成员的时钟偏差，单位为秒。
  map<entity_inst_t, double> skews;
  // 同一实例键对应以秒计的延迟，可与偏差表配对。
  map<entity_inst_t, double> latencies;

  // 保留空构造入口，使消息工厂仍可解出旧类型。
  MTimeCheck() : Message{MSG_TIMECHECK, HEAD_VERSION} {}
  // 指定操作码只选择语义，编码时不会据此省略字段。
  MTimeCheck(int op) :
    Message{MSG_TIMECHECK, HEAD_VERSION},
    op(op)
  {}

private:
  // 消息引用释放时一并销毁两张以实例为键的表。
  ~MTimeCheck() final {}

public:
  std::string_view get_type_name() const override { return "time_check"; }
  const char *get_op_name() const {
    switch (op) {
    case OP_PING: return "ping";
    case OP_PONG: return "pong";
    case OP_REPORT: return "report";
    }
    return "???";
  }
  void print(std::ostream &o) const override {
    o << "time_check( " << get_op_name()
      << " e " << epoch << " r " << round;
    if (op == OP_PONG) {
      o << " ts " << timestamp;
    } else if (op == OP_REPORT) {
      o << " #skews " << skews.size()
        << " #latencies " << latencies.size();
    }
    o << " )";
  }

  // 旧消息仍要按原布局解出，之后才由监视器决定忽略。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复操作码、选举轮次和检查轮次。
    decode(op, p);
    decode(epoch, p);
    decode(round, p);
    // 时间戳和两张实例表始终在载荷中，不能按操作码跳读。
    decode(timestamp, p);
    decode(skews, p);
    decode(latencies, p);
  }

  // 保持旧实例键格式，以免与使用整数编号的新消息混淆。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 操作与两个轮次先行，随后统一写出时间戳。
    encode(op, payload);
    encode(epoch, payload);
    encode(round, payload);
    encode(timestamp, payload);
    // 两张表的实体实例都包含地址，编码时传入对端特性。
    encode(skews, payload, features);
    encode(latencies, payload, features);
  }
private:
  // 工厂通过该入口创建旧类型消息供兼容解码。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif /* CEPH_MTIMECHECK_H */
