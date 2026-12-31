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

#pragma once

#include <cstdint>
#include <map>

#include "include/encoding.h"
#include "include/utime.h"
#include "include/types.h" // for version_t
#include "msg/Message.h"

// 监视器用成员编号交换时钟探测和汇总结果，领导者与跟随者按角色处理不同操作。
class MTimeCheck2 final : public Message {
public:
  // 新消息类型从第一版起就用整数编号索引报告。
  static constexpr int HEAD_VERSION = 1;
  // 此布局要求接收端支持新类型的第一版。
  static constexpr int COMPAT_VERSION = 1;

  // 领导者发探测并汇总结果，跟随者仅对探测回送时间戳。
  enum {
    // 领导者在本地记下发送时间后向仲裁组内其他成员发起探测。
    OP_PING = 1,
    // 跟随者沿原连接带回本地时间以及请求的选举和检查轮次。
    OP_PONG = 2,
    // 跟随者用报告中的两张表替换本地保存的检查结果。
    OP_REPORT = 3,
  };

  // 接收方先按自身角色筛选允许的操作，零不代表有效探测。
  int op = 0;
  // 跟随者丢弃与当前选举轮次不符的探测和报告。
  version_t epoch = 0;
  // 奇数轮探测、偶数轮发布报告，落后于当前轮次的消息会被忽略。
  version_t round = 0;

  // 跟随者生成应答时读取的墙钟时间，领导者用它与接收时刻比较。
  utime_t timestamp;
  // 按监视器编号记录带符号的秒级偏差，绝对时差不超过本次往返耗时时记零。
  std::map<int, double> skews;
  // 同一编号对应以秒计的往返耗时，已有样本按旧值八成、新值两成平滑。
  std::map<int, double> latencies;

  // 接收方先构造空消息，再从载荷恢复操作与轮次。
  MTimeCheck2() : Message{MSG_TIMECHECK2, HEAD_VERSION, COMPAT_VERSION} { }
  // 发送方先选探测阶段，再填入该轮的版本和测量数据。
  MTimeCheck2(int op) :
    Message{MSG_TIMECHECK2, HEAD_VERSION, COMPAT_VERSION},
    op(op)
  { }

private:
  // 引用耗尽时销毁消息持有的表，跟随者已交换取走的结果继续有效。
  ~MTimeCheck2() final { }

public:
  std::string_view get_type_name() const override { return "time_check2"; }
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

  // 不按操作码裁剪输入，先完整恢复各阶段共用的固定布局。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 角色和时序检查依赖操作码、选举轮次及检查轮次。
    decode(op, p);
    decode(epoch, p);
    decode(round, p);
    // 应答取时间戳，报告取两张表，但两类消息都要读完三项。
    decode(timestamp, p);
    decode(skews, p);
    decode(latencies, p);
  }

  // 探测、应答和报告写入相同字段，未使用的表也要编码为空表。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 操作码和轮次共同指明本次测量的阶段与归属。
    encode(op, payload);
    encode(epoch, payload);
    encode(round, payload);
    // 时间戳在两张统计表之前，接收方按同一编号关联偏差与延迟。
    encode(timestamp, payload);
    encode(skews, payload, features);
    encode(latencies, payload, features);
  }
private:
  // 工厂可创建待解码的空消息或已选定阶段的检查消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
