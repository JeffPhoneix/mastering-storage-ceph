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


#ifndef CEPH_MMONPAXOS_H
#define CEPH_MMONPAXOS_H

#include "messages/PaxosServiceMessage.h"
#include "mon/mon_types.h"
#include "include/ceph_features.h"

// 在监视器之间传递 Paxos 轮次、日志值和租约，服务自己的图版本另行管理。
class MMonPaxos final : public Message {
private:
  // 第四版在日志值之后附加会话特性统计。
  static constexpr int HEAD_VERSION = 4;
  // 第三版接收端仍可读取此前的固定字段。
  static constexpr int COMPAT_VERSION = 3;

 public:
  // op types
  // 领导者提出新提案号，收集各成员的已提交和未决状态。
  static constexpr int OP_COLLECT =   1; // proposer: propose round
  // 成员回报已接受的提案号，可能同时带回上轮未提交值。
  static constexpr int OP_LAST =      2; // voter:    accept proposed round
  // 领导者把本轮待接受的值放在下一日志版本下。
  static constexpr int OP_BEGIN =     3; // proposer: value proposed for this round
  // 单个成员确认接受，领导者收齐当前法定人数集合的确认后才开始提交。
  static constexpr int OP_ACCEPT =    4; // voter:    accept propsed value
  // 领导者在本地提交完成后向其他成员公布新提交值。
  static constexpr int OP_COMMIT =    5; // proposer: notify learners of agreed value
  // 领导者通知成员可读租约的到期时间。
  static constexpr int OP_LEASE =     6; // leader: extend peon lease
  // 成员确认续租并可回报本地会话的特性分布。
  static constexpr int OP_LEASE_ACK = 7; // peon: lease ack
  // 按协议阶段给出可读名称，无法识别的编号会触发中止。
  static const char *get_opname(int op) {
    switch (op) {
    case OP_COLLECT: return "collect";
    case OP_LAST: return "last";
    case OP_BEGIN: return "begin";
    case OP_ACCEPT: return "accept";
    case OP_COMMIT: return "commit";
    case OP_LEASE: return "lease";
    case OP_LEASE_ACK: return "lease_ack";
    default: ceph_abort(); return 0;
    }
  }

  // Monitor 按选举纪元过滤消息，防止上届成员的确认计入本轮。
  epoch_t epoch = 0;   // monitor epoch
  // 决定 Paxos 分派到恢复、正常提案还是租约处理路径。
  __s32 op = 0;          // paxos op

  // 发送方仍保留的最早提交版本，日志裁剪后可向前移动。
  version_t first_committed = 0;  // i've committed to
  // 发送方的提交进度，用于补齐缺失版本并识别过旧的确认。
  version_t last_committed = 0;  // i've committed to
  // 成员从收集请求中复制承诺起点，当前收集请求未显式填写此字段，默认是零。
  version_t pn_from = 0;         // i promise to accept after
  // 本轮提案号，领导者忽略与当前已接受提案号不符的确认。
  version_t pn = 0;              // with with proposal
  // 恢复时用它比较未决值所属的提案，零表示未报告此类提案号。
  version_t uncommitted_pn = 0;     // previous pn, if we are a LAST with an uncommitted value
  // 续租通知填绝对到期时刻，确认消息填应答时的本地时间。
  utime_t lease_timestamp;
  // 构造时记录发送方时钟，租约双方据此检查对端时间是否超前。
  utime_t sent_timestamp;

  // 单独携带的最新值版本，零时打印摘要省略该项。
  version_t latest_version = 0;
  // 与最新值版本配对的字节串，独立于按版本索引的日志集合。
  ceph::buffer::list latest_value;

  // 以 Paxos 日志版本为键，可传多个补齐值，也可只传本轮提案值。
  std::map<version_t,ceph::buffer::list> values;

  // 租约确认可附带编码后的会话特性表，领导者按来源排名保存。
  ceph::buffer::list feature_map;

  // 接收端由消息头识别协议版本，各阶段字段随后统一解码。
  MMonPaxos() : Message{MSG_MON_PAXOS, HEAD_VERSION, COMPAT_VERSION} { }
  // 发送时先确定选举纪元、操作和时间，再由各阶段填入所需版本与值。
  MMonPaxos(epoch_t e, int o, utime_t now) : 
    Message{MSG_MON_PAXOS, HEAD_VERSION, COMPAT_VERSION},
    epoch(e),
    op(o),
    first_committed(0), last_committed(0), pn_from(0), pn(0), uncommitted_pn(0),
    sent_timestamp(now),
    latest_version(0) {
  }

private:
  // 消息销毁时释放所附日志和特性表的缓冲引用。
  ~MMonPaxos() final {}

public:
  // 所有阶段共用同一消息类型，具体含义由操作码决定。
  std::string_view get_type_name() const override { return "paxos"; }

  // 同时显示日志范围和提案号，便于辨认恢复期间的未决提案。
  void print(std::ostream& out) const override {
    out << "paxos(" << get_opname(op) 
	<< " lc " << last_committed
	<< " fc " << first_committed
	<< " pn " << pn << " opn " << uncommitted_pn;
    // 只有指定最新值版本时才附上该值的字节数。
    if (latest_version)
      out << " latest " << latest_version << " (" << latest_value.length() << " bytes)";
    out <<  ")";
  }

  // 各阶段共用固定布局，未使用的字段也保留位置。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写出尾部特性表前先声明第四版格式。
    header.version = HEAD_VERSION;
    // 先写分派所需的选举纪元与操作，再写提交范围。
    encode(epoch, payload);
    encode(op, payload);
    encode(first_committed, payload);
    encode(last_committed, payload);
    // 依次传递承诺起点、本轮提案号与上轮未决提案号。
    encode(pn_from, payload);
    encode(pn, payload);
    encode(uncommitted_pn, payload);
    // 租约时间和发送时间独立编码，以免把到期时刻当成发出时刻。
    encode(lease_timestamp, payload);
    encode(sent_timestamp, payload);
    // 单独的最新值对排在按版本组织的日志集合之前。
    encode(latest_version, payload);
    encode(latest_value, payload);
    encode(values, payload);
    // 末尾保留特性表位置，未上报时编码为空缓冲。
    encode(feature_map, payload);
  }
  // 按固定前缀恢复本轮状态，是否接受由对应阶段的处理函数判断。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取选举纪元和操作，供监视器过滤及分派。
    decode(epoch, p);
    decode(op, p);
    // 恢复提交边界，再读取用于区分新旧提案的三个字段。
    decode(first_committed, p);
    decode(last_committed, p);
    decode(pn_from, p);   
    decode(pn, p);   
    decode(uncommitted_pn, p);
    // 分别恢复租约相关时刻和发送方时钟。
    decode(lease_timestamp, p);
    decode(sent_timestamp, p);
    // 消费最新值字段后才能定位按日志版本排列的值集合。
    decode(latest_version, p);
    decode(latest_value, p);
    decode(values, p);
    // 第三版消息在日志集合处结束，不再读取特性表。
    if (header.version >= 4) {
      decode(feature_map, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
