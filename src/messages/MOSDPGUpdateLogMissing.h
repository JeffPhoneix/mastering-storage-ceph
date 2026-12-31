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


#ifndef CEPH_MOSDPGUPDATELOGMISSING_H
#define CEPH_MOSDPGUPDATELOGMISSING_H

#include "MOSDFastDispatchOp.h"

// 主分片分发新增日志，由各副本依据自身回填进度推导缺失集合。
class MOSDPGUpdateLogMissing final : public MOSDFastDispatchOp {
private:
  // 第三版附带裁剪和提交界限，解码仍接受第一版的基本日志批次。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 分别记录主分片发送时的地图版本和最近一次 peering 重置版本。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 每个接收分片各有自己的地址和本地缺失集合。
  spg_t pgid;
  // 这里只传发送分片号，OSD 身份由消息来源提供。
  shard_id_t from;
  // 主分片用同一复制事务号汇合本地提交和所有对端回复。
  ceph_tid_t rep_tid = 0;
  // 接收端要求批次非空且首版本高于本地 last_update，仅回填边界内的非错误项参与缺失更新。
  mempool::osd_pglog::list<pg_log_entry_t> entries;
  // piggybacked osd/pg state
  // 零版本表示未提供裁剪点，启用 EC 优化时接收端还会用可回滚界限限制裁剪。
  eversion_t pg_trim_to; // primary->replica: trim to here

  /**
   * pg_committed_to
   *
   * Propagates PeeringState::pg_committed_to to replicas as with
   * MOSDRepOp, ECSubWrite
   *
   * Historical Note: Prior to early 2024, this field was named
   * pg_roll_forward_to. pg_committed_to is a safe value to rollforward to as
   * it is a conservative bound on versions that can become divergent.  Switching
   * it to be populated by pg_committed_to rather than mlcod mirrors MOSDRepOp
   * and upgrade cases in both directions should be safe as mlcod is <= pct
   * and replicas (both ec and replicated) only actually rely on versions <= this
   * field being non-divergent. This note may be removed in main after U is
   * released.
   */
  // 非零提交界限超过当前可回滚边界时，接收端调用 roll_forward_to 推进边界。
  eversion_t pg_committed_to;

  // 异步完成回调按这个发送版本检查 PG 是否已被删除或重置。
  epoch_t get_epoch() const { return map_epoch; }
  // 返回本批日志应追加到的 PG 分片。
  spg_t get_pgid() const { return pgid; }
  // 查询接口沿用发送版本，单独的最低地图版本由 get_min_epoch 提供。
  epoch_t get_query_epoch() const { return map_epoch; }
  // 回包须原样带回负载中的复制事务号。
  ceph_tid_t get_tid() const { return rep_tid; }

  // 快速分派记录发送版本，供 PG 检查是否为旧区间的消息。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 允许接收端按最低版本判断是否还需等待地图。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 把日志批次送入目标分片的操作队列。
  spg_t get_spg() const override {
    return pgid;
  }

  // 先建立待解码的空消息，旧格式缺少的版本界限保持零值。
  MOSDPGUpdateLogMissing()
    : MOSDFastDispatchOp{MSG_OSD_PG_UPDATE_LOG_MISSING, HEAD_VERSION,
			 COMPAT_VERSION} {}
  // 主分片合入新日志后，为每个参与恢复或回填的对端复制同一批条目。
  MOSDPGUpdateLogMissing(
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    spg_t pgid,
    shard_id_t from,
    epoch_t epoch,
    epoch_t min_epoch,
    ceph_tid_t rep_tid,
    eversion_t pg_trim_to,
    eversion_t pg_committed_to)
    : MOSDFastDispatchOp{MSG_OSD_PG_UPDATE_LOG_MISSING, HEAD_VERSION,
			 COMPAT_VERSION},
      map_epoch(epoch),
      min_epoch(min_epoch),
      pgid(pgid),
      from(from),
      // 各分片共享事务号，但消息持有独立的条目列表，供异步发送。
      rep_tid(rep_tid),
      entries(entries),
      // 随批次带上发送时的两个进度界限，接收端分别决定裁剪和前滚。
      pg_trim_to(pg_trim_to),
      pg_committed_to(pg_committed_to)
  {}

private:
  // 最后一个引用释放时销毁该消息拥有的日志条目副本。
  ~MOSDPGUpdateLogMissing() final {}

public:
  std::string_view get_type_name() const override { return "PGUpdateLogMissing"; }
  void print(std::ostream& out) const override {
    out << "pg_update_log_missing(" << pgid << " epoch " << map_epoch
	<< "/" << min_epoch
	<< " rep_tid " << rep_tid
	<< " entries " << entries
	<< " trim_to " << pg_trim_to
	<< " pg_committed_to " << pg_committed_to
	<< ")";
  }

  // 先保留第一版的路由和日志布局，再追加后续版本的控制字段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 发送版本、目标 PG 和源分片共同描述这次分发。
    encode(map_epoch, payload);
    encode(pgid, payload);
    encode(from, payload);
    // 将复制事务号与有序日志列表绑定，回复无需重发条目。
    encode(rep_tid, payload);
    encode(entries, payload);
    // 第二版增加地图下限，第三版在其后追加两个日志界限。
    encode(min_epoch, payload);
    encode(pg_trim_to, payload);
    encode(pg_committed_to, payload);
  }
  // 按报文版本恢复批次，缺失集合由后续 PGLog 逐项更新。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复发送时点和两端分片信息。
    decode(map_epoch, p);
    decode(pgid, p);
    decode(from, p);
    // 取回确认所需的事务号并读取整批日志。
    decode(rep_tid, p);
    // 追加后 last_update 跟随日志头，只有缺失集合为空时 last_complete 才一同推进到头部。
    decode(entries, p);
    // 第二版起发送端可提供早于当前地图的最低版本。
    if (header.version >= 2) {
      decode(min_epoch, p);
    } else {
      // 第一版只有发送版本，接收端至少等到这张地图。
      min_epoch = map_epoch;
    }
    // 第三版以前没有进度尾部，接收端将默认零值视为未指定。
    if (header.version >= 3) {
      // 先读裁剪位置，再读允许前滚的提交界限。
      decode(pg_trim_to, p);
      decode(pg_committed_to, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
