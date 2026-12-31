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

#ifndef MOSDECSUBOPWRITE_H
#define MOSDECSUBOPWRITE_H

#include "MOSDFastDispatchOp.h"
#include "osd/ECMsgTypes.h"

// 主分片把目标分片的事务和 PG 日志一起发送，副本提交后另发写回复。
class MOSDECSubOpWrite : public MOSDFastDispatchOp {
private:
  // 外层第 2 版在写操作之后增加映射下限和跟踪信息。
  static constexpr int HEAD_VERSION = 2;
  // 第 1 版可读取共同前缀，事务的分段方式由内层版本决定。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 目标 PG 的分片号对应本次事务要写入的分片。
  spg_t pgid;
  // 发送时的映射版本用于判旧，区间起点用于决定接收方是否需要等图。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 后端可修改内嵌写操作，将事务及日志交给本地提交路径。
  ECSubWrite op;

  // 消息上报零调度成本，不能据此判断分片事务是否为空。
  int get_cost() const override {
    return 0;
  }
  // 提供写请求发出时的版本供副本筛掉过期消息。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 允许副本在追到本轮区间起点后继续检查请求。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 按目标分片排队，使事务交给对应的本地 PG。
  spg_t get_spg() const override {
    return pgid;
  }

  // 为接收端构造尚未解码的写消息。
  MOSDECSubOpWrite()
    : MOSDFastDispatchOp{MSG_OSD_EC_WRITE, HEAD_VERSION, COMPAT_VERSION}
    {}
  // 发送端从已按分片拆好的写操作构造消息，随后再填路由字段。
  MOSDECSubOpWrite(ECSubWrite &in_op)
    : MOSDFastDispatchOp{MSG_OSD_EC_WRITE, HEAD_VERSION, COMPAT_VERSION} {
    // 复制标识和版本，交换事务、日志和临时对象集合，调用方不能再按原内容使用这些容器。
    op.claim(in_op);
  }

  // 外层先读取目的分片和版本，内层再恢复事务及日志。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 为可能单独传输的事务数据准备独立游标。
    auto d = data.cbegin();
    // 从载荷前缀恢复入队和判旧所需的信息。
    decode(pgid, p);
    decode(map_epoch, p);
    // 内层第 5 版起从数据段取事务数据，旧版只推进载荷游标。
    op.decode(p, d);
    // 外层第 2 版起才有独立的区间起点和跟踪上下文。
    if (header.version >= 2) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 旧写请求缺少下限，接收 PG 必须追到发送版本。
      min_epoch = map_epoch;
    }
  }

  // 将分片写操作按对端支持的事务格式封装。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写目标分片和主分片发出事务时的映射版本。
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 由内层按协商特性决定事务数据是否分离，日志仍在载荷中。
    op.encode(payload, data, features);
    // 事务描述之后写入映射下限和跟踪信息。
    encode(min_epoch, payload);
    encode_trace(payload, features);
  }

  std::string_view get_type_name() const override { return "MOSDECSubOpWrite"; }

  void print(std::ostream& out) const override {
    out << "MOSDECSubOpWrite(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << op;
    out << ")";
  }

  // 消息留作操作历史时，释放仍挂在写操作上的大块内容。
  void clear_buffers() override {
    // 换成空事务以解除消息对原事务缓冲区的引用。
    op.t = ObjectStore::Transaction();
    // 日志列表独立于事务，还要单独释放其条目。
    op.log_entries.clear();
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
