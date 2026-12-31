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

#ifndef MOSDECSUBOPWRITEREPLY_H
#define MOSDECSUBOPWRITEREPLY_H

#include "MOSDFastDispatchOp.h"
#include "osd/ECMsgTypes.h"

// 副本提交回调向主分片报告写进度，主分片按事务号扣减待提交数。
class MOSDECSubOpWriteReply : public MOSDFastDispatchOp {
private:
  // 第 2 版可独立传递回复方的区间起点。
  static constexpr int HEAD_VERSION = 2;
  // 第 1 版能读取写确认主体。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 副本把确认发往负责汇总提交的主分片。
  spg_t pgid;
  // 使用回调发出时的映射版本和区间起点，供主分片等待和判旧。
  epoch_t map_epoch = 0, min_epoch = 0;
  // ECBackend 按事务号查找在途写，只有 committed 置位才扣减计数，单有 applied 不够。
  // 队首写的提交和缓存操作都已完成时，读改写流水线才触发全部提交回调。
  ECSubWriteReply op;

  // 写确认只传进度，入队时上报零成本。
  int get_cost() const override {
    return 0;
  }
  // 主分片用发送版本排除来源下线前的旧确认。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 提供接收 PG 继续处理提交确认前必须达到的映射下限。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 把回复路由到维护在途写事务的 PG 分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 提交回调构造此类消息后再填具体的事务号和完成进度。
  MOSDECSubOpWriteReply()
    : MOSDFastDispatchOp{MSG_OSD_EC_WRITE_REPLY, HEAD_VERSION, COMPAT_VERSION}
  {}

  // 恢复写确认及其有效区间，计数更新留给后端执行。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取主分片标识和副本发送时的映射版本。
    decode(pgid, p);
    decode(map_epoch, p);
    // 还原提交状态和 last_complete，后端据此更新对端落盘进度。
    decode(op, p);
    // 新版从确认主体之后读取区间下限和跟踪信息。
    if (header.version >= 2) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 旧回复只能用发送版本作为等待门槛。
      min_epoch = map_epoch;
    }
  }

  // 写回复只编码确认元数据，无需再次发送事务内容。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写入主分片路由和答复方映射版本。
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 传递单个分片的完成状态，主分片待计数归零才尝试结束读改写。
    encode(op, payload);
    // 最后附加区间起点并传递提交路径的跟踪上下文。
    encode(min_epoch, payload);
    encode_trace(payload, features);
  }

  std::string_view get_type_name() const override { return "MOSDECSubOpWriteReply"; }

  void print(std::ostream& out) const override {
    out << "MOSDECSubOpWriteReply(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << op;
    out << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
