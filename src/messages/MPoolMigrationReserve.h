// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include "msg/Message.h"
#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 迁移目标 PG 的主分片向各远端分片申请资源，收到授权后才能继续收集其余预留。
class MPoolMigrationReserve : public MOSDPeeringOp {
private:
  // 第一版同时传输预留动作、优先级和源端规模。
  static constexpr int HEAD_VERSION = 1;
  // 接收端至少要理解这套迁移专用布局。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 指向收件方的 PG 和分片，授权回包则指向主分片。
  spg_t pgid;
  // 发送时的 OSDMap 版本同时标记事件的发送和请求轮次。
  epoch_t query_epoch;
  // 协议数值区分申请、授权、拒绝、主动释放与两种撤销原因。
  enum {
    REQUEST = 0,         // primary->replica: please reserve a slot
    GRANT = 1,           // replica->primary: ok, i reserved it
    REJECT_TOOFULL = 2,  // replica->primary: too full, sorry, try again later
    RELEASE = 3,         // primary->replcia: release the slot i reserved before
    REVOKE_TOOFULL = 4,  // replica->primary: too full, stop backfilling
    REVOKE = 5,          // replica->primary: i'm taking back the slot i gave you
  };
  // 接收端据此选择要交给 PG 状态机的事件。
  uint32_t type;
  // 仅申请事件把调度优先级传给远端预留器。
  uint32_t priority;
  // 迁移源侧的字节数供目标分片估算额外空间。
  int64_t source_num_bytes;
  // 源对象个数与字节数一并参与空间预留检查。
  int64_t source_num_objects;

  // OSD 用完整分片标识定位接收事件的 PG。
  spg_t get_spg() const {
    return pgid;
  }
  // 返回构造消息时采用的图版本。
  epoch_t get_map_epoch() const {
    return query_epoch;
  }
  // 快速分发要求本地 OSDMap 至少追上同一版本。
  epoch_t get_min_epoch() const {
    return query_epoch;
  }

  // OSD 验证对端身份后接管新事件的引用，原消息可在入队后释放。
  PGPeeringEvent *get_event() override {
    // 各事件沿用同一对版本标记，只有申请需要传递规模和优先级。
    switch (type) {
    // 副本先按字节和对象数尝试预留空间，成功后才异步排队申请名额。
    case REQUEST:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationRequest(priority, source_num_bytes, source_num_objects));
    // 当前分片已获授权，主分片据此申请下一个分片或宣布全部就绪。
    case GRANT:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationReserved());
    // 空间不足导致申请未获准，主分片区分首次通知源端和后续本地重试。
    case REJECT_TOOFULL:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationRejectedTooFull());
    // 主分片主动放弃预留，接收方按取消事件清理资源。
    case RELEASE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationReservationCanceled());
    // 已授予的名额因空间不足被收回，需让迁移方感知容量限制。
    case REVOKE_TOOFULL:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationRevokedTooFull());
    // 普通撤销单独通知主分片，不能据此判定空间不足。
    case REVOKE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemotePoolMigrationRevoked());
    // 未知动作无法映射到状态机事件，直接终止进程。
    default:
      ceph_abort();
    }
  }

  // 解码前以无效动作和优先级占位，源端规模初始化为零。
  MPoolMigrationReserve()
    : MOSDPeeringOp{MSG_OSD_POOLMIGRATION_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      query_epoch(0), type(-1), priority(-1), source_num_bytes(0),
      source_num_objects(0) {}
  // 申请时提供规模和优先级，其余动作可省略这些参数但仍占据相同的线上字段。
  MPoolMigrationReserve(int type,
			spg_t pgid,
			epoch_t query_epoch,
			unsigned prio = -1,
			int64_t source_num_bytes = 0,
			int64_t source_num_objects = 0)
    : MOSDPeeringOp{MSG_OSD_POOLMIGRATION_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid), query_epoch(query_epoch),
      type(type), priority(prio), source_num_bytes(source_num_bytes),
      source_num_objects(source_num_objects) {}

  std::string_view get_type_name() const override {
    return "MPoolMigrationReserve";
  }

  void inner_print(std::ostream& out) const override {
    switch (type) {
    case REQUEST:
      out << "REQUEST";
      break;
    case GRANT:
      out << "GRANT";
      break;
    case REJECT_TOOFULL:
      out << "REJECT_TOOFULL";
      break;
    case RELEASE:
      out << "RELEASE";
      break;
    case REVOKE_TOOFULL:
      out << "REVOKE_TOOFULL";
      break;
    case REVOKE:
      out << "REVOKE";
      break;
    }
    if (type == REQUEST) out << " prio: " << priority;
    return;
  }

  // 按第一版布局还原目标、事件参数与容量估算输入。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 先读取不含分片号的 PG 标识以及事件所属图版本。
    decode(pgid.pgid, p);
    decode(query_epoch, p);
    // 动作与优先级位于分片号之前，所有动作都必须消费这两项。
    decode(type, p);
    decode(priority, p);
    // 补齐目标分片后，再按字节数、对象数的顺序恢复源端规模。
    decode(pgid.shard, p);
    decode(source_num_bytes, p);
    decode(source_num_objects, p);
  }

  // 发送前固定头版本，并为每一种动作写出相同的字段序列。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 同时声明当前格式与最早可解析此消息的格式。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // PG 编号和图版本确定消息针对的 PG 及其状态机轮次。
    encode(pgid.pgid, payload);
    encode(query_epoch, payload);
    // 优先级紧跟动作码，分片号在两者之后。
    encode(type, payload);
    encode(priority, payload);
    encode(pgid.shard, payload);
    // 即使应答事件不用规模，也按固定顺序写入两个计数。
    encode(source_num_bytes, payload);
    encode(source_num_objects, payload);
  }
};
