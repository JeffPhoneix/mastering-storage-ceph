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

#ifndef CEPH_MRECOVERY_H
#define CEPH_MRECOVERY_H

#include "msg/Message.h"
#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 主分片逐个申请远端恢复名额，副本可在授权之后撤销名额。
class MRecoveryReserve : public MOSDPeeringOp {
private:
  // 第三版在原有分片号之后增加恢复优先级。
  static constexpr int HEAD_VERSION = 3;
  // 第二版接收格式没有优先级，解码时可保留默认值。
  static constexpr int COMPAT_VERSION = 2;
public:
  // 保存事件接收方的 PG 编号和分片号。
  spg_t pgid;
  // 发出预留动作时所用的 OSDMap 版本。
  epoch_t query_epoch;
  // 申请和释放由主分片发起，授权和撤销由副本发回。
  enum {
    REQUEST = 0,   // primary->replica: please reserve slot
    GRANT = 1,     // replica->primary: ok, i reserved it
    RELEASE = 2,   // primary->replica: release the slot i reserved before
    REVOKE = 3,    // replica->primary: i'm taking back the slot i gave you
  };
  // 动作码决定同一载荷应生成哪一种恢复事件。
  uint32_t type;
  // 申请时参与远端排队，未携带该字段的旧消息使用零。
  uint32_t priority = 0;

  // OSD 按此分片标识把事件投入对应 PG 的队列。
  spg_t get_spg() const {
    return pgid;
  }
  // 以请求的图版本标识此次预留动作。
  epoch_t get_map_epoch() const {
    return query_epoch;
  }
  // 分发前要求本地 OSDMap 至少达到请求版本。
  epoch_t get_min_epoch() const {
    return query_epoch;
  }

  // 生成由 OSD 事件引用接管的独立对象，入队后无需保留原消息。
  PGPeeringEvent *get_event() override {
    // 将请求版本同时填入事件的发送和请求版本字段。
    switch (type) {
    // 副本按请求优先级排队，获得预留后才回送授权。
    case REQUEST:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RequestRecoveryPrio(priority));
    // 主分片收到一个授权后继续检查是否还有尚未申请的远端分片。
    case GRANT:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteRecoveryReserved());
    // 副本收到释放指令后以恢复结束事件退出预留状态。
    case RELEASE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RecoveryDone());
    // 撤销转为延迟零秒的重试事件，仍在恢复的主分片要先释放已有预留。
    case REVOKE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	DeferRecovery(0.0));
    // 非法动作没有可投递的事件，直接终止进程。
    default:
      ceph_abort();
    }
  }

  // 空消息以无效动作占位，在解码前不能据此创建事件。
  MRecoveryReserve()
    : MOSDPeeringOp{MSG_OSD_RECOVERY_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      query_epoch(0), type(-1) {}
  // 构造时指定动作的目标分片和图版本，非申请消息可省略优先级。
  MRecoveryReserve(int type,
		   spg_t pgid,
		   epoch_t query_epoch,
		   unsigned prio = 0)
    : MOSDPeeringOp{MSG_OSD_RECOVERY_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid), query_epoch(query_epoch),
      type(type), priority(prio) {}

  std::string_view get_type_name() const override {
    return "MRecoveryReserve";
  }

  void inner_print(std::ostream& out) const override {
    switch (type) {
    case REQUEST:
      out << "REQUEST";
      break;
    case GRANT:
      out << "GRANT";
      break;
    case RELEASE:
      out << "RELEASE";
      break;
    case REVOKE:
      out << "REVOKE";
      break;
    }
    if (type == REQUEST) out << " prio: " << priority;
  }

  // 按发送方版本恢复预留动作，第二版到分片号即结束。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 先取 PG 编号和图版本，再读动作码与目标分片。
    decode(pgid.pgid, p);
    decode(query_epoch, p);
    decode(type, p);
    decode(pgid.shard, p);
    // 第三版才有尾部优先级，避免读取旧载荷末尾之外的字节。
    if (header.version >= 3) {
      decode(priority, p);
    }
  }

  // 发送端沿用第二版的公共字段顺序，在末尾追加优先级。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 目标 PG 与版本先行，动作和分片共同确定事件及接收对象。
    encode(pgid.pgid, payload);
    encode(query_epoch, payload);
    encode(type, payload);
    encode(pgid.shard, payload);
    // 优先级放在分片号之后，保持旧字段的偏移不变。
    encode(priority, payload);
  }
private:
  // 消息工厂可选择空构造或带预留参数的构造入口。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
