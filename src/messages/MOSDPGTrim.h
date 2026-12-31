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

#ifndef CEPH_MOSDPGTRIM_H
#define CEPH_MOSDPGTRIM_H

#include "msg/Message.h"
#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 把日志进度转换为 MTrim 事件，由接收 PG 的主副角色决定如何使用。
class MOSDPGTrim final : public MOSDPeeringOp {
private:
  // 第二版同时携带 PG 号和分片号，兼容下限也是第二版。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 2;

public:
  // 记录发送事件时的 OSDMap epoch，供 peering 判旧。
  epoch_t epoch = 0;
  // 目标 PG 分片决定该事件进入哪一个状态机。
  spg_t pgid;
  // 副本追平时上报已落盘的完整版本，副本态收到裁剪指令时则取它作裁剪界限。
  eversion_t trim_to;

  // 返回进度报告所依据的地图版本。
  epoch_t get_epoch() const { return epoch; }
  // 给事件队列提供目标 PG 及分片号。
  spg_t get_spg() const {
    return pgid;
  }
  // 以报告版本作为发送时的地图版本。
  epoch_t get_map_epoch() const {
    return epoch;
  }
  // 消息没有独立查询版本，等待地图也使用同一个 epoch。
  epoch_t get_min_epoch() const {
    return epoch;
  }
  // 创建由 OSD 接管的事件，主分片收到后更新对端进度并重算最小完整版本。
  PGPeeringEvent *get_event() override {
    // 同时标记发送和请求版本，使状态机能排除重置前的事件。
    return new PGPeeringEvent(
      epoch,
      epoch,
      // OSD 编号取自消息来源，事件中的分片号取自报文的 pgid。
      MTrim(epoch, get_source().num(), pgid.shard, trim_to));
  }

  // 接收端先建立空的 peering 消息。
  MOSDPGTrim() : MOSDPeeringOp{MSG_OSD_PG_TRIM, HEAD_VERSION, COMPAT_VERSION} {}
  // 副本将当前地图版本、主分片地址和追平的落盘版本一同上报。
  MOSDPGTrim(version_t mv, spg_t p, eversion_t tt) :
    MOSDPeeringOp{MSG_OSD_PG_TRIM, HEAD_VERSION, COMPAT_VERSION},
    epoch(mv), pgid(p), trim_to(tt) { }
private:
  // 事件已经复制所需字段，后续处理无需持有原报文。
  ~MOSDPGTrim() final {}

public:
  std::string_view get_type_name() const override { return "pg_trim"; }
  void inner_print(std::ostream& out) const override {
    out << trim_to;
  }

  // 按协议将日志版本夹在基础 PG 号和分片号之间。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先定位地图与 PG，再写进度和目标分片。
    encode(epoch, payload);
    encode(pgid.pgid, payload);
    encode(trim_to, payload);
    encode(pgid.shard, payload);
  }
  // 按发送顺序还原后续构造 MTrim 所需的值。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读取事件 epoch 和基础 PG 号。
    decode(epoch, p);
    decode(pgid.pgid, p);
    // 取出日志界限后再补齐分片地址。
    decode(trim_to, p);
    decode(pgid.shard, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
