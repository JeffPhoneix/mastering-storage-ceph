// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef MOSDPGPUSHREPLY_H
#define MOSDPGPUSHREPLY_H

#include "MOSDFastDispatchOp.h"

// 复制后端在副本事务完成回调中发送本批确认，主分片据此续推或结束该副本的恢复。
class MOSDPGPushReply : public MOSDFastDispatchOp {
private:
  // 第 3 版追加最低映射纪元，仍兼容第 2 版确认。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 2;

public:
  // 回信副本与对象名共同定位主分片的在途推送记录。
  pg_shard_t from;
  // 整批确认共用的 PG 路由。
  spg_t pgid;
  // 副本从收到的 Push 原样带回两个纪元，避免旧推送因回信较晚而换成新纪元。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 每项只携带对象名，是否还有分段由发送端保存的进度决定。
  std::vector<PushReplyOp> replies;
  // 确认批次的调度代价与此前推送的数据长度分开计算。
  uint64_t cost = 0;

  // 以原推送的发送纪元参与过期检查。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 沿用原推送的映射下限。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 提供接收确认时的 PG 分片地址。
  spg_t get_spg() const override {
    return pgid;
  }

  // 副本先建立空消息，再接管本轮事务对应的确认列表。
  MOSDPGPushReply()
    : MOSDFastDispatchOp{MSG_OSD_PG_PUSH_REPLY, HEAD_VERSION, COMPAT_VERSION}
    {}

  // 在填完列表后按队列策略计算确认开销。
  void compute_cost(CephContext *cct) {
    // 重算时清除上一批留下的代价。
    cost = 0;
    // 逐项累计，mClock 每条确认只计 1，以便尽快续推或释放对象锁。
    for (auto i = replies.begin(); i != replies.end(); ++i) {
      cost += i->cost(cct);
    }
  }

  // 返回已算好的队列代价，无需重新访问推送数据。
  int get_cost() const override {
    return cost;
  }

  // 按协议版本读取确认，解码本身不会结束在途恢复。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复基础 PG 和原推送纪元。
    decode(pgid.pgid, p);
    decode(map_epoch, p);
    // 取回对象列表和整批代价，后端会忽略已无对应在途记录的确认。
    decode(replies, p);
    decode(cost, p);
    // 补齐路由分片，再读出确认来自哪个副本。
    decode(pgid.shard, p);
    decode(from, p);
    // 第 3 版显式保留原操作的最低纪元。
    if (header.version >= 3) {
      decode(min_epoch, p);
    } else {
      // 第 2 版只传一个纪元，兼作映射下限。
      min_epoch = map_epoch;
    }
  }

  // 保持旧确认布局，把最低纪元放在来源分片之后。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(pgid.pgid, payload);
    encode(map_epoch, payload);
    // 只编码对象确认及其代价，剩余数据范围仍由主分片跟踪。
    encode(replies, payload);
    encode(cost, payload);
    // 按目标分片、确认来源和最低纪元的顺序写入尾部。
    encode(pgid.shard, payload);
    encode(from, payload);
    encode(min_epoch, payload);
  }

  void print(std::ostream& out) const override {
    out << "MOSDPGPushReply(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << replies;
    out << ")";
  }

  std::string_view get_type_name() const override { return "MOSDPGPushReply"; }
};

#endif
