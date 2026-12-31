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

#ifndef CEPH_MBACKFILL_H
#define CEPH_MBACKFILL_H

#include "msg/Message.h"
#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 主副本通过 PG 事件协商回填名额，消息到达后还要由当前配对状态决定动作。
class MBackfillReserve : public MOSDPeeringOp {
private:
  // 第 5 版在原有预约信息后追加两端的数据量。
  static constexpr int HEAD_VERSION = 5;
  // 第 4 版已能区分释放与撤销，可按旧布局读取公共前缀。
  static constexpr int COMPAT_VERSION = 4;
public:
  // 目标 PG 连同分片号用于把事件投递到接收端对应的分片。
  spg_t pgid;
  // 发起本次协商时的 OSDMap 纪元，供 PG 判断事件是否过期。
  epoch_t query_epoch;
  // 请求和释放由主端发起，副本可拒绝新请求或收回已授出的名额。
  enum {
    REQUEST = 0,   // primary->replica: please reserve a slot
    GRANT = 1,     // replica->primary: ok, i reserved it
    REJECT_TOOFULL = 2,    // replica->primary: too full, sorry, try again later (*)
    RELEASE = 3,   // primary->replcia: release the slot i reserved before
    REVOKE_TOOFULL = 4,   // replica->primary: too full, stop backfilling
    REVOKE = 5,    // replica->primary: i'm taking back the slot i gave you
    // (*) NOTE: prior to luminous, REJECT was overloaded to also mean release
  };
  // 操作码决定接收端构造哪一种状态机事件。
  uint32_t type;
  // 副本申请远端恢复名额时使用的排队优先级，只有请求事件读取它。
  uint32_t priority;
  // 主端 PG 统计的逻辑字节数，供副本估算回填后的空间需求。
  int64_t primary_num_bytes;
  // 主端记录的目标分片已有字节数，估算增量时需与主端统计一起换算。
  int64_t shard_num_bytes;

  // 向 OSD 的配对事件队列提供目标分片键。
  spg_t get_spg() const {
    return pgid;
  }
  // 这类消息用查询纪元表示发送端所依据的映射版本。
  epoch_t get_map_epoch() const {
    return query_epoch;
  }
  // 接收端至少需要同一纪元的映射才能处理该请求。
  epoch_t get_min_epoch() const {
    return query_epoch;
  }

  // OSD 验证对端后用 PGPeeringEventRef 接管返回对象，原消息随后可释放。
  PGPeeringEvent *get_event() override {
    // 各事件的发送纪元与请求纪元均取自同一个查询字段。
    switch (type) {
    // 副本先检查空间，再按优先级排队，收到请求时尚未授予名额。
    case REQUEST:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RequestBackfillPrio(priority, primary_num_bytes, shard_num_bytes));
    // 主端继续申请下一个分片，遍历完所有目标才触发全部预约成功。
    case GRANT:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteBackfillReserved());
    // 旧格式复用拒绝码，具体效果还取决于接收方所在的配对状态。
    case REJECT_TOOFULL:
      // NOTE: this is replica -> primary "i reject your request"
      //      and also primary -> replica "cancel my previously-granted request"
      //                                  (for older peers)
      //      and also replica -> primary "i revoke your reservation"
      //                                  (for older peers)
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteReservationRejectedTooFull());
    // 主端通知副本取消先前的预约，释放占用的恢复资源。
    case RELEASE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteReservationCanceled());
    // 回填中因空间不足撤销时，主端暂停回填并安排延迟重试。
    case REVOKE_TOOFULL:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteReservationRevokedTooFull());
    // 单独报告名额被收回，避免将抢占误记为空间不足。
    case REVOKE:
      return new PGPeeringEvent(
	query_epoch,
	query_epoch,
	RemoteReservationRevoked());
    // 未知操作没有对应事件，直接中止而不向 PG 投递。
    default:
      ceph_abort();
    }
  }

  // 为解码预留消息，初始操作码无效，须由载荷覆盖。
  MBackfillReserve()
    : MOSDPeeringOp{MSG_OSD_BACKFILL_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      query_epoch(0), type(-1), priority(-1), primary_num_bytes(0),
      shard_num_bytes(0) {}
  // 发送端指定目标和纪元，非请求消息可以省略优先级和两端字节数。
  MBackfillReserve(int type,
		   spg_t pgid,
		   epoch_t query_epoch, unsigned prio = -1,
		   int64_t primary_num_bytes = 0,
                   int64_t shard_num_bytes = 0)
    : MOSDPeeringOp{MSG_OSD_BACKFILL_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid), query_epoch(query_epoch),
      type(type), priority(prio), primary_num_bytes(primary_num_bytes),
      shard_num_bytes(shard_num_bytes) {}

  std::string_view get_type_name() const override {
    return "MBackfillReserve";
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

  // 先按各版共有的顺序还原预约参数，分片号与 PG 编号分开存放。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    decode(pgid.pgid, p);
    decode(query_epoch, p);
    decode(type, p);
    // 优先级之后才是目标分片号，不能把开头当作完整的 spg_t 解码。
    decode(priority, p);
    decode(pgid.shard, p);
    // 只有第 5 版及以后才有用于空间预估的两个字节计数。
    if (header.version >= 5) {
      decode(primary_num_bytes, p);
      decode(shard_num_bytes, p);
    } else {
      // 旧消息缺少容量统计，主端字节数为零时跳过按两端差值估算的步骤。
      primary_num_bytes = 0;
      shard_num_bytes = 0;
    }
  }

  // 按连接协商出的恢复预约特性选择操作码和载荷布局。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 对端不支持区分撤销原因时，消息版本和最低兼容版本一起降为 3。
    if (!HAVE_FEATURE(features, RECOVERY_RESERVATION_2)) {
      header.version = 3;
      header.compat_version = 3;
      encode(pgid.pgid, payload);
      encode(query_epoch, payload);
      // 将三种结束预约的动作折叠为旧端可识别的拒绝码，保留本地操作码。
      encode((type == RELEASE || type == REVOKE_TOOFULL || type == REVOKE) ?
	       REJECT_TOOFULL : type, payload);
      encode(priority, payload);
      encode(pgid.shard, payload);
      // 旧版载荷到分片号为止，不能继续追加新版统计。
      return;
    }
    // 支持新版预约时恢复当前版本，并保留释放和两类撤销各自的操作码。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    encode(pgid.pgid, payload);
    encode(query_epoch, payload);
    encode(type, payload);
    encode(priority, payload);
    encode(pgid.shard, payload);
    // 按主端在前、目标分片在后的顺序附上字节统计。
    encode(primary_num_bytes, payload);
    encode(shard_num_bytes, payload);
  }
};

#endif
