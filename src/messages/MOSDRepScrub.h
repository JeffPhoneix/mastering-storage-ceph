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


#ifndef CEPH_MOSDREPSCRUB_H
#define CEPH_MOSDREPSCRUB_H

#include "MOSDFastDispatchOp.h"

/*
 * instruct an OSD initiate a replica scrub on a specific PG
 */

// 主分片向副本请求指定对象区间的 ScrubMap，由副本排队生成后回送。
class MOSDRepScrub final : public MOSDFastDispatchOp {
public:
  // 第九版携带调度优先级，解码兼容到第六版。
  static constexpr int HEAD_VERSION = 9;
  static constexpr int COMPAT_VERSION = 6;

  // 指定需要生成校验结果的副本分片。
  spg_t pgid;             // PG to scrub
  // 保留增量校验的日志下界，当前分块构造路径没有单独设置它。
  eversion_t scrub_from; // only scrub log entries after scrub_from
  // 随请求保留发送侧的版本信息，经典副本按对象区间安排扫描。
  eversion_t scrub_to;   // last_update_applied when message sent (not used)
  // 主分片记录发送版本和最近一次 peering 重置版本。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 带范围的发送构造函数固定启用分块扫描。
  bool chunky;           // true for chunky scrubs
  // 扫描从这个对象开始，包含起点。
  hobject_t start;       // lower bound of scrub, inclusive
  // 遇到此对象即结束本块，终点留给后续区间。
  hobject_t end;         // upper bound of scrub, exclusive
  // 主分片指定是否深度校验，副本也据此选择块大小配置。
  bool deep;             // true if scrub should be deep
  // 允许冲突写入抢占本轮副本扫描，未显式允许时关闭。
  bool allow_preemption = false;
  // 数值为零时经典副本采用本地 PG 的 scrub 优先级。
  int32_t priority = 0;
  // 主分片有操作被校验阻塞时请求高优先级队列，与数值优先级分别传递。
  bool high_priority = false;

  // 接收端据发送版本检查是否跨越 peering 重置。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 提供开始处理所需的最低地图版本，经典副本还将其用于回包。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 将生成校验表的任务送到指定副本。
  spg_t get_spg() const override {
    return pgid;
  }

  // 为网络解码建立初始状态，尚未读入范围时不启用分块或深度校验。
  MOSDRepScrub()
    : MOSDFastDispatchOp{MSG_OSD_REP_SCRUB, HEAD_VERSION, COMPAT_VERSION},
      chunky(false),
      deep(false) { }

  // 主分片按本轮区间、校验深度和调度策略为每个副本构造请求。
  MOSDRepScrub(spg_t pgid, eversion_t scrub_to, epoch_t map_epoch, epoch_t min_epoch,
               hobject_t start, hobject_t end, bool deep,
	       bool preemption, int prio, bool highprio)
    : MOSDFastDispatchOp{MSG_OSD_REP_SCRUB, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid),
      scrub_to(scrub_to),
      map_epoch(map_epoch),
      min_epoch(min_epoch),
      // 发送端显式启用分块模式，并给出左闭右开的对象区间。
      chunky(true),
      start(start),
      end(end),
      deep(deep),
      // 抢占许可、数值优先级和是否走高优先级队列分别保留。
      allow_preemption(preemption),
      priority(prio),
      high_priority(highprio) { }


private:
  // 消息释放后，已排队的经典副本任务使用 scrubber 保存的参数。
  ~MOSDRepScrub() final {}

public:
  std::string_view get_type_name() const override { return "replica scrub"; }
  void print(std::ostream& out) const override {
    out << "replica_scrub(pg: "	<< pgid
	<< ",from:" << scrub_from
	<< ",to:" << scrub_to
        << ",epoch:" << map_epoch << "/" << min_epoch
	<< ",start:" << start << ",end:" << end
        << ",chunky:" << chunky
        << ",deep:" << deep
        << ",version:" << header.version
	<< ",allow_preemption:" << (int)allow_preemption
	<< ",priority=" << priority
	<< (high_priority ? " (high)":"")
	<< ")";
  }

  // 保留早期协议的固定字段位置，再追加地图下限和调度选项。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先发送基础 PG 号、日志范围和本次请求的地图版本。
    encode(pgid.pgid, payload);
    encode(scrub_from, payload);
    encode(scrub_to, payload);
    encode(map_epoch, payload);
    // 按分块标志、区间两端和深度标志描述扫描任务。
    encode(chunky, payload);
    encode(start, payload);
    encode(end, payload);
    encode(deep, payload);
    // 分片号单独跟在深度标志后，补齐接收地址。
    encode(pgid.shard, payload);
    // 旧 seed 字段仍占四字节，写入全一占位值以保持后续字段对齐。
    encode((uint32_t)-1, payload); // seed
    // 第七版和第八版依次增加最低地图版本与抢占许可。
    encode(min_epoch, payload);
    encode(allow_preemption, payload);
    // 第九版同时写入优先级数值和队列选择。
    encode(priority, payload);
    encode(high_priority, payload);
  }
  // 按报文版本读取扩展字段，让旧请求沿用各自缺省策略。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 从公共布局恢复基础 PG、版本范围和发送时点。
    decode(pgid.pgid, p);
    decode(scrub_from, p);
    decode(scrub_to, p);
    decode(map_epoch, p);
    // 读取分块范围及校验深度，再补齐目标分片号。
    decode(chunky, p);
    decode(start, p);
    decode(end, p);
    decode(deep, p);
    decode(pgid.shard, p);
    {
      // 旧 seed 不再参与扫描，仍须消耗它占用的字节。
      uint32_t seed;
      decode(seed, p);
    }
    // 第七版起可以单独指定最低地图版本。
    if (header.version >= 7) {
      decode(min_epoch, p);
    } else {
      // 第六版仅有发送版本，用它作等待地图的下限。
      min_epoch = map_epoch;
    }
    // 第八版之前没有抢占许可，保留默认的不可抢占状态。
    if (header.version >= 8) {
      decode(allow_preemption, p);
    }
    // 第九版之前缺少两项调度设置，经典副本沿用本地优先级和普通队列。
    if (header.version >= 9) {
      decode(priority, p);
      decode(high_priority, p);
    }
  }
};

#endif
