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

#ifndef MOSDECSUBOPREAD_H
#define MOSDECSUBOPREAD_H

#include "MOSDFastDispatchOp.h"
#include "osd/ECMsgTypes.h"

// 主分片按目标分片拆出读请求，接收端经过 PG 的映射和区间检查后交给 EC 后端。
class MOSDECSubOpRead : public MOSDFastDispatchOp {
private:
  // 第 4 版在跟踪信息之后附加调度成本。
  static constexpr int HEAD_VERSION = 4;
  // 保留第 1 版可读的路由和读操作前缀。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 目标分片决定请求进入哪个 PG 的调度队列。
  spg_t pgid;
  // 主分片填写当前映射版本和本轮区间起点，后者是接收 PG 处理请求的最低版本。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 携带发起分片、读事务号、对象范围及所需子块，供副本执行并按事务号回传。
  ECSubRead op;
  // 保存发送端估算的读取字节成本，未携带成本的旧请求保留零值。
  uint64_t cost = 0;

  // 在主分片填好读范围后，按每块的子块数和每个子块的字节数估算工作量。
  /**
    * Calculate the cost of the SubOp read operation for mClock scheduler.
    *
    * @param *cct: *CephContext
    * @param pair<int, int>&: subchunk_count and subchunk_size
    */
  void compute_cost(CephContext *cct, std::pair<int, int> &subchunk_info) {
    // 整块读累计范围长度，碎片读按子块折算，mClock 至少计一单位，其他调度配置返回零。
    cost = op.cost(cct, subchunk_info);
  }
  // 首次排队和映射等待后的重新排队都从消息取成本。
  int get_cost() const override {
    return cost;
  }
  // 发送版本供 PG 检查来源是否已在此后下线。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 只需追到区间起点即可通过映射门槛，后续仍要检查区间是否过期。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 直接分派时用目标分片定位队列，旧格式分片号可能还需映射修正。
  spg_t get_spg() const override {
    return pgid;
  }

  // 固定读请求类型，发送端另填目标和读计划，接收端从载荷恢复。
  MOSDECSubOpRead()
    : MOSDFastDispatchOp{MSG_OSD_EC_READ, HEAD_VERSION, COMPAT_VERSION}
    {}

  // 先恢复各版本共有的读计划，再按外层消息版本读取尾部。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 连续取出目标分片和发送版本，供快速分派使用。
    decode(pgid, p);
    decode(map_epoch, p);
    // 读计划自身的版本决定如何还原对象范围和子块选择。
    decode(op, p);
    // 从第 3 版起，区间下限和跟踪上下文紧跟读计划。
    if (header.version >= 3) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 旧消息无法给出更早的安全起点，只能等到发送时的映射版本。
      min_epoch = map_epoch;
    }
    // 只在第 4 版及以后读取成本，避免越过旧载荷末尾。
    if (header.version >= 4) {
      decode(cost, p);
    }
  }

  // 按接收端读取顺序写出路由、读计划和扩展信息。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写目的 PG 分片及构造请求时所见的映射版本。
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 把协商特性传给内层读计划以选择兼容布局。
    encode(op, payload, features);
    // 保留独立的映射下限，再传播本次分片读的跟踪上下文。
    encode(min_epoch, payload);
    encode_trace(payload, features);
    // 仅在支持成本字段的消息尾部追加估算值。
    if (header.version >= 4) {
      encode(cost, payload);
    }
  }

  std::string_view get_type_name() const override { return "MOSDECSubOpRead"; }

  void print(std::ostream& out) const override {
    out << "MOSDECSubOpRead(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << op;
    out << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
