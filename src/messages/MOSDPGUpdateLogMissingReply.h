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


#ifndef CEPH_MOSDPGUPDATELOGMISSINGREPLY_H
#define CEPH_MOSDPGUPDATELOGMISSINGREPLY_H

#include "MOSDFastDispatchOp.h"

// 副本完成日志事务后回报主分片，主分片等本地和对端全部确认才完成这次更新。
class MOSDPGUpdateLogMissingReply final : public MOSDFastDispatchOp {
private:
  // 第三版新增完整落盘进度，同时支持第一版只确认事务的回包。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 1;


public:
  // 回显原请求的发送版本和地图下限，迟到的回复不能借用更新的地图版本。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 回复送回跟踪本批日志的主分片。
  spg_t pgid;
  // 执行追加的副本分片号，须与消息来源的 OSD 编号配对。
  shard_id_t from;
  // 按此号查找等待集合，已取消或已完成的事务不会因迟到回包而重建。
  ceph_tid_t rep_tid = 0;
  // piggybacked osd state
  // 副本追加后记录的完整版本，零值只确认事务，不更新主分片保存的对端进度。
  eversion_t last_complete_ondisk;

  // 返回触发这次确认的请求版本。
  epoch_t get_epoch() const { return map_epoch; }
  // 提供持有等待集合的目标 PG 地址。
  spg_t get_pgid() const { return pgid; }
  // 查询时点沿用原请求的发送版本。
  epoch_t get_query_epoch() const { return map_epoch; }
  // 主分片用负载中的事务号定位本次日志更新。
  ceph_tid_t get_tid() const { return rep_tid; }
  // 组合出等待集合的键，只有仍在等待的分片才能被移除。
  pg_shard_t get_from() const {
    return pg_shard_t(get_source().num(), from);
  }
  // 以请求的地图版本参与回复的过期检查。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 分派回复时保留请求所要求的最低地图版本。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 按主分片地址将回复交还原 PG。
  spg_t get_spg() const override {
    return pgid;
  }

  // 接收旧版回复时，未携带的落盘进度保持默认零值。
  MOSDPGUpdateLogMissingReply()
    : MOSDFastDispatchOp{MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY, HEAD_VERSION,
			 COMPAT_VERSION}
  {}
  // 经典 OSD 在事务回调中重新持有 PG 锁，确认自请求以来未重置或删除才构造回复。
  MOSDPGUpdateLogMissingReply(
    spg_t pgid,
    shard_id_t from,
    epoch_t epoch,
    epoch_t min_epoch,
    ceph_tid_t rep_tid,
    eversion_t last_complete_ondisk)
    : MOSDFastDispatchOp{MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY, HEAD_VERSION,
			 COMPAT_VERSION},
      map_epoch(epoch),
      min_epoch(min_epoch),
      pgid(pgid),
      // 发送者填写本地分片号，事务号则沿用主分片分配的值。
      from(from),
      rep_tid(rep_tid),
      // 使用追加日志后截取的 last_complete，仍有缺失时它可能落后于日志头。
      last_complete_ondisk(last_complete_ondisk)
    {}

private:
  // 回包仅持有确认信息，生命周期不依赖原日志列表。
  ~MOSDPGUpdateLogMissingReply() final {}

public:
  std::string_view get_type_name() const override { return "PGUpdateLogMissingReply"; }
  void print(std::ostream& out) const override {
    out << "pg_update_log_missing_reply(" << pgid << " epoch " << map_epoch
	<< "/" << min_epoch
	<< " rep_tid " << rep_tid
	<< " lcod " << last_complete_ondisk << ")";
  }

  // 沿用请求的事务标识，额外回传副本落盘进度。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写请求版本、回包目标和实际应答的分片号。
    encode(map_epoch, payload);
    encode(pgid, payload);
    encode(from, payload);
    // 第一版字段止于事务号，随后依次扩展最低版本和完整进度。
    encode(rep_tid, payload);
    encode(min_epoch, payload);
    encode(last_complete_ondisk, payload);
  }
  // 解出主分片核销等待项所需的身份和可选进度。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 从固定前缀恢复路由信息和待确认的事务号。
    decode(map_epoch, p);
    decode(pgid, p);
    decode(from, p);
    decode(rep_tid, p);
    // 第二版起可独立恢复最低地图版本。
    if (header.version >= 2) {
      decode(min_epoch, p);
    } else {
      // 第一版回复只能以原发送版本作为分派下限。
      min_epoch = map_epoch;
    }
    // 第三版才有完整落盘版本，缺少它不妨碍按事务号确认。
    if (header.version >= 3) {
      decode(last_complete_ondisk, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
