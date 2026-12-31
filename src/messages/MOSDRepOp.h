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


#ifndef CEPH_MOSDREPOP_H
#define CEPH_MOSDREPOP_H

#include "MOSDFastDispatchOp.h"

/*
 * OSD sub op - for internal ops on pobjects between primary and replicas(/stripes/whatever)
 */

// 主分片把对象事务、PG 日志和进度发给副本，接收端先解路由前缀再由复制后端解余下字段。
class MOSDRepOp final : public MOSDFastDispatchOp {
private:
  // 发送第四版，虽然头部声明兼容第一版，完整解码仍断言版本至少为三。
  static constexpr int HEAD_VERSION = 4;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 主分片分别填入当前地图版本和最近一次 peering 重置版本。
  epoch_t map_epoch, min_epoch;

  // metadata from original request
  // 保留原始操作身份，OpRequest 在完整解码前就可提取它。
  osd_reqid_t reqid;

  // 目标包含副本分片号，供快速分派选择 PG 队列。
  spg_t pgid;

  // 跨两次解码保留同一游标，前缀读完后正好指向对象标识。
  ceph::buffer::list::const_iterator p;
  // Decoding flags. Decoding is only needed for messages caught by pipe reader.
  // 从网络接收的消息仍需解正文，本地构造的发送对象已具备字段值。
  bool final_decode_needed;

  // subop
  // 主分片身份决定回包的目标分片号。
  pg_shard_t from;
  // 副本用对象标识检查是否与当前 scrub 区间冲突以及本地是否缺失。
  hobject_t poid;

  // 经典复制后端请求 ACK 和 ONDISK 两个位，提交确认按 ONDISK 记账。
  __u8 acks_wanted;

  // transaction to exec
  // 单独编码的 PG 日志条目，即使该副本只收到空对象事务也要处理。
  ceph::buffer::list logbl;
  // 未完成回填的对端使用反映自身进度的统计，其余对端接收主分片统计。
  pg_stat_t pg_stats;

  // subop metadata
  // 本次复制写入的日志版本，与消息使用的地图 epoch 分开。
  eversion_t version;

  // piggybacked osd/og state
  // 向副本传递主分片选定的旧日志裁剪位置。
  eversion_t pg_trim_to;   // primary->replica: trim to here

  /**
   * pg_committed_to
   *
   * Used by the primary to propagate pg_committed_to to replicas for use in
   * serving replica reads.
   *
   * Because updates <= pg_committed_to cannot become divergent, replicas
   * may safely serve reads on objects which do not have more recent updates.
   *
   * See PeeringState::pg_committed_to, PeeringState::can_serve_read
   *
   * Historical note: Prior to early 2024, this field was named
   * min_last_complete_ondisk.  The replica, however, only actually relied on
   * a single property of this field -- that any objects not modified since
   * mlcod couldn't have uncommitted state.  Weakening the field to the condition
   * above is therefore safe -- mlcod is always <= pg_committed_to and
   * sending pg_committed_to to a replica expecting mlcod will work correctly
   * as it only actually uses mlcod to check replica reads. The primary difference
   * between mlcod and pg_committed_to is simply that mlcod doesn't advance past
   * objects missing on replicas, but we check for that anyway.  This note may be
   * removed in main after U is released.
   */
  // 副本用这个不再分歧的版本界限检查读取安全性，仍需排除缺失对象。
  eversion_t pg_committed_to;

  // 非空时让副本开始跟踪本次新建的临时对象。
  hobject_t new_temp_oid;      ///< new temp object that we must now start tracking
  // 停止跟踪旧临时对象，若收到空事务，经典副本还要自行安排删除。
  hobject_t discard_temp_oid;  ///< previously used temp object that we can now stop tracking

  /// non-empty if this transaction involves a hit_set history update
  // 有值时随本次日志操作更新命中集合历史。
  std::optional<pg_hit_set_history_t> updated_hit_set_history;

  /// non-empty if pool migration watermark is being updated
  // 有值时副本同步池迁移已推进到的对象位置。
  std::optional<hobject_t> migration_watermark;

  // 发送侧暂存拆分出的事务描述，编码消息时转入 middle 段。
  bufferlist txn_payload;

  // 提供发送时的地图版本，用于判断复制操作是否还属于当前区间。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 给队列提供本次操作所要求的最低地图版本。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 仅凭已解出的前缀就能将写入交给目标副本。
  spg_t get_spg() const override {
    return pgid;
  }

  // 按 data 段字节数计费，另放在 middle 的事务描述不计入此值。
  int get_cost() const override {
    return data.length();
  }

  // 事务编码分出独立数据段时，由发送方在此保存描述部分。
  void set_txn_payload(bufferlist bl)
  {
    txn_payload = bl;
  }

  // 快速路径只读取排队和跟踪请求所需的前缀。
  void decode_payload() override {
    using ceph::decode;
    // 使用成员游标，使后端稍后可以接着解码。
    p = payload.cbegin();
    // split to partial and final
    decode(map_epoch, p);
    // 第二版起最低版本和跟踪信息占用前缀中的独立位置。
    if (header.version >= 2) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 第一版前缀只有发送版本，完整解码另有更严格的版本要求。
      min_epoch = map_epoch;
    }
    // 读完原请求号与目标分片就暂停，暂不展开复制正文。
    decode(reqid, p);
    decode(pgid, p);
  }

  // 复制后端使用对象及日志字段前，从前缀终点继续解码。
  void finish_decode() {
    using ceph::decode;
    // 本地构造或已完整解码的消息无需再次移动游标。
    if (!final_decode_needed)
      return; // Message is already final decoded
    // 对象标识是延迟解码的首项。
    decode(poid, p);

    // 取出请求的确认方式和本次写版本。
    decode(acks_wanted, p);
    decode(version, p);
    // 日志、统计和裁剪点供副本更新 PG 状态，实际对象事务另行读取。
    decode(logbl, p);
    decode(pg_stats, p);
    decode(pg_trim_to, p);


    // 按开始跟踪和停止跟踪的顺序恢复两个临时对象。
    decode(new_temp_oid, p);
    decode(discard_temp_oid, p);

    // 恢复回包所需的主分片身份以及可选的命中集合更新。
    decode(from, p);
    decode(updated_hit_set_history, p);

    // 后端要求报文一定包含提交界限，旧前缀可读也不能跳过此检查。
    ceph_assert(header.version >= 3);
    decode(pg_committed_to, p);
    // 第四版才把迁移位置附在提交界限之后。
    if (header.version >= 4) {
      decode(migration_watermark, p);
    } else {
      // 第三版没有迁移字段，清空可选值以免误更新。
      migration_watermark.reset();
    }
    // 尾部读取完毕再标记完成，后续调用直接返回。
    final_decode_needed = false;
  }

  // 按两阶段解码的分界写入元数据，并单独交付事务描述。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(map_epoch, payload);
    // 发送路径要求 Octopus 特性，直接采用当前格式。
    assert(HAVE_FEATURE(features, SERVER_OCTOPUS));
    header.version = HEAD_VERSION;
    // 将地图下限和跟踪上下文放到请求标识之前。
    encode(min_epoch, payload);
    encode_trace(payload, features);
    // 原请求号与目标分片构成快速分派要读的最后两项。
    encode(reqid, payload);
    encode(pgid, payload);
    // 从对象标识起依次写入确认要求和复制版本。
    encode(poid, payload);

    encode(acks_wanted, payload);
    encode(version, payload);
    // 附带日志、统计和裁剪位置，使副本能同步 PG 元数据。
    encode(logbl, payload);
    encode(pg_stats, payload);
    encode(pg_trim_to, payload);
    // 发送临时对象的增删记录和回包所需的源分片。
    encode(new_temp_oid, payload);
    encode(discard_temp_oid, payload);
    encode(from, payload);
    // 最后携带命中历史、提交界限和第四版的迁移位置。
    encode(updated_hit_set_history, payload);
    encode(pg_committed_to, payload);
    encode(migration_watermark, payload);

    // 分段格式把事务描述交给 middle，若该段为空，经典后端从 data 读取整个事务。
    bufferlist middle(txn_payload);
    set_middle(middle);
  }

  // 网络接收对象从待解码状态开始。
  MOSDRepOp()
    : MOSDFastDispatchOp{MSG_OSD_REPOP, HEAD_VERSION, COMPAT_VERSION},
      map_epoch(0),
      final_decode_needed(true), acks_wanted (0) {}
  // 主分片直接填充复制操作，本地消息无需从负载反解字段。
  MOSDRepOp(osd_reqid_t r, pg_shard_t from,
	    spg_t p, const hobject_t& po, int aw,
	    epoch_t mape, epoch_t min_epoch, ceph_tid_t rtid, eversion_t v)
    : MOSDFastDispatchOp{MSG_OSD_REPOP, HEAD_VERSION, COMPAT_VERSION},
      map_epoch(mape),
      min_epoch(min_epoch),
      reqid(r),
      pgid(p),
      final_decode_needed(false),
      from(from),
      poid(po),
      acks_wanted(aw),
      version(v) {
    // 将复制事务号写入消息头，主分片据此匹配回包，原始请求号仍单独保留。
    set_tid(rtid);
  }

private:
  // 最后一个引用释放后，随消息回收日志和事务缓冲区引用。
  ~MOSDRepOp() final {}

public:
  std::string_view get_type_name() const override { return "osd_repop"; }
  void print(std::ostream& out) const override {
    out << "osd_repop(" << reqid
	<< " " << pgid << " e" << map_epoch << "/" << min_epoch;
    if (!final_decode_needed) {
      out << " " << poid << " v " << version;
      if (updated_hit_set_history)
        out << ", has_updated_hit_set_history";
      if (migration_watermark) {
	out << ", mw " << *migration_watermark;
      }
      out << ", pct=" << pg_committed_to;
    }
    out << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
