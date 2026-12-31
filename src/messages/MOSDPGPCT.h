// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once


#include "MOSDFastDispatchOp.h"

// 复制后端可单独向其他 acting 成员通报所有副本都已提交到的 PG 版本。
class MOSDPGPCT final : public MOSDFastDispatchOp {
private:
  // 首版布局将两个映射纪元与提交版本分别编码。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  /// epoch at which the message was sent
  // 发送更新时的映射版本，PG 用它筛除旧副本操作。
  epoch_t map_epoch = 0;

  /// start epoch of the interval in which the message was sent
  // 发送方填入当前区间的起始纪元，作为分发所需映射的下限。
  epoch_t min_epoch = 0;

  /// target pg
  // 每个接收分片各有一条更新，发送端跳过自身。
  spg_t pgid;

  /**
   * pg_committed_to
   *
   * Propagates PeeringState::pg_committed_to to replicas as with
   * MOSDRepOp, ECSubWrite, MOSDPGPCT.
   */
  // 该边界及以前的版本已在所有副本提交，接收端 update_pct 直接赋值。
  eversion_t pg_committed_to;

  // 向副本操作检查提供发送纪元。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 返回区间起点，不要求调度下限追到发送时的最新映射。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 将提交进度送到对应的 PG 分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 接收端按独立的提交进度消息类型构造。
  MOSDPGPCT()
    : MOSDFastDispatchOp{MSG_OSD_PG_PCT, HEAD_VERSION,
			 COMPAT_VERSION} {}
  // 发送端确认 acting 成员支持 PCT 后，按目标封装当前提交边界。
  MOSDPGPCT(
    spg_t pgid,
    epoch_t epoch,
    epoch_t min_epoch,
    eversion_t pg_committed_to)
    : MOSDFastDispatchOp{MSG_OSD_PG_PCT, HEAD_VERSION,
			 COMPAT_VERSION},
      map_epoch(epoch),
      min_epoch(min_epoch),
      pgid(pgid),
      pg_committed_to(pg_committed_to)
  {}

private:
  // 消息释放与对象写入的提交回调相互独立。
  ~MOSDPGPCT() final {}

public:
  std::string_view get_type_name() const override { return "PGPCT"; }
  void print(std::ostream& out) const override {
    out << "pg_pct(" << pgid << " epoch " << map_epoch
	<< "/" << min_epoch
	<< " pg_committed_to " << pg_committed_to
	<< ")";
  }

  // 先写两个映射纪元及目标，再写 PG 内的提交版本。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(map_epoch, payload);
    encode(min_epoch, payload);
    encode(pgid, payload);
    encode(pg_committed_to, payload);
  }
  // 依次还原分发条件和版本，复制后端在 do_pct 中应用更新。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(map_epoch, p);
    decode(min_epoch, p);
    decode(pgid, p);
    decode(pg_committed_to, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
