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

#ifndef CEPH_MOSDPGBACKFILL_H
#define CEPH_MOSDPGBACKFILL_H

#include "MOSDFastDispatchOp.h"

// 主分片向回填目标同步扫描边界和统计，目标沿同一连接回送结束确认。
class MOSDPGBackfill final : public MOSDFastDispatchOp {
private:
  // 当前布局和最低兼容版本均为 3，仍保留早期统计字段的位置。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 3;
public:
  // 操作码决定由目标更新进度，还是由主分片结束在途操作。
  enum {
    // 扫描尚未到末尾，只推进目标已回填的边界。
    OP_BACKFILL_PROGRESS = 2,
    // 目标先发确认并排入 RecoveryDone，再沿进度分支提交最终统计。
    OP_BACKFILL_FINISH = 3,
    // 主分片收到确认后结束以最大对象为标记的恢复操作，此时不能推断目标进度已落盘。
    OP_BACKFILL_FINISH_ACK = 4,
  };
  const char *get_op_name(int o) const {
    switch (o) {
    case OP_BACKFILL_PROGRESS: return "progress";
    case OP_BACKFILL_FINISH: return "finish";
    case OP_BACKFILL_FINISH_ACK: return "finish_ack";
    default: return "???";
    }
  }

  // 发送方必须选定上述操作，零值不对应任何回填阶段。
  __u32 op = 0;
  // PG 将两个纪元分别与最近一次 Peering 重置的纪元比较，任一更早就丢弃。
  epoch_t map_epoch = 0, query_epoch = 0;
  // 进度发往回填目标，确认则改指主分片。
  spg_t pgid;
  // 按对象顺序记录已回填到的位置，最大值表示已扫到末尾。
  hobject_t last_backfill;
  // 随边界携带该目标的 PG 统计，确认分支不使用它。
  pg_stat_t stats;

  // 提供发出这条控制消息时的映射版本。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 快速分发用查询纪元作为所需映射的下限。
  epoch_t get_min_epoch() const override {
    return query_epoch;
  }
  // 按接收端的 PG 和分片号定位处理队列。
  spg_t get_spg() const override {
    return pgid;
  }

  // 按历史布局还原消息，目标分片号在两份统计之后才出现。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读操作和两个纪元，供 PG 筛除过期控制消息。
    decode(op, p);
    decode(map_epoch, p);
    decode(query_epoch, p);
    // 这里只读基础 PG 标识，后面的对象边界可能还缺池号。
    decode(pgid.pgid, p);
    decode(last_backfill, p);

    // For compatibility with version 1
    // 先消费旧格式的计数部分，保持完整统计的读取位置。
    decode(stats.stats, p);

    // 后读的完整统计会覆盖刚读入的计数。
    decode(stats, p);

    // Handle hobject_t format change
    // 仅为缺池号的普通对象补上所属池，保留最大值哨兵的特殊表示。
    if (!last_backfill.is_max() &&
	last_backfill.pool == -1)
      last_backfill.pool = pgid.pool();
    // 最后补齐路由所需的目标分片。
    decode(pgid.shard, p);
  }

  // 按固定顺序写入控制字段，进度、结束和确认共用此布局。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(op, payload);
    encode(map_epoch, payload);
    encode(query_epoch, payload);
    // 基础 PG 与回填边界相邻，不能在此提前写入分片号。
    encode(pgid.pgid, payload);
    encode(last_backfill, payload);

    // For compatibility with version 1
    // 保留旧计数前缀，再发送包含这些计数的完整统计。
    encode(stats.stats, payload);

    encode(stats, payload);

    // 将分片号放在兼容前缀之后。
    encode(pgid.shard, payload);
  }

  // 接收端先按消息类型构造空载荷对象。
  MOSDPGBackfill()
    : MOSDFastDispatchOp{MSG_OSD_PG_BACKFILL, HEAD_VERSION, COMPAT_VERSION} {}
  // 发送端选定操作和目的分片后再按需填入边界及统计。
  MOSDPGBackfill(__u32 o, epoch_t e, epoch_t qe, spg_t p)
    : MOSDFastDispatchOp{MSG_OSD_PG_BACKFILL, HEAD_VERSION, COMPAT_VERSION},
      op(o),
      // 这里两个字段实际都取 e，形参 qe 未写入，确认也不会借此保留原查询纪元。
      map_epoch(e), query_epoch(e),
      pgid(p) {}
private:
  // 消息由引用计数管理，调用方通过释放引用结束持有。
  ~MOSDPGBackfill() final {}

public:
  std::string_view get_type_name() const override { return "pg_backfill"; }
  void print(std::ostream& out) const override {
    out << "pg_backfill(" << get_op_name(op)
	<< " " << pgid
	<< " e " << map_epoch << "/" << query_epoch
	<< " lb " << last_backfill
	<< ")";
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
