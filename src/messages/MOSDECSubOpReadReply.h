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

#ifndef MOSDECSUBOPREADREPLY_H
#define MOSDECSUBOPREADREPLY_H

#include "MOSDFastDispatchOp.h"
#include "osd/ECMsgTypes.h"

// 分片读结果沿请求连接返回，发起端按事务号汇合各分片的数据和错误。
class MOSDECSubOpReadReply : public MOSDFastDispatchOp {
private:
  // 第 2 版扩展了映射下限和跟踪上下文。
  static constexpr int HEAD_VERSION = 2;
  // 第 1 版仍能识别结果主体，内层数据布局另行协商。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 回复目标采用请求中记录的发起分片号。
  spg_t pgid;
  // 分别记录答复方当前映射和区间起点，避免沿用请求方的旧视图。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 按对象携带数据、属性、OMAP 结果及错误，已取消的事务在后端找不到时直接丢弃。
  // 本轮分片全部返回仍无法解码时，后端尝试补读其他来源，无法补足则记录对象错误。
  ECSubReadReply op;

  // 回复入队上报零成本，不按返回缓冲区的长度重新估算读成本。
  int get_cost() const override {
    return 0;
  }
  // 用答复时的版本检查这份结果是否来自旧区间。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 主分片据此决定是否先把回复挂入映射等待队列。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 让调度器将结果交回发起读操作的 PG 分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 区分读回复与读请求，避免把结果再次当作读计划执行。
  MOSDECSubOpReadReply()
    : MOSDFastDispatchOp{MSG_OSD_EC_READ_REPLY, HEAD_VERSION, COMPAT_VERSION}
    {}

  // 用独立游标恢复载荷中的结果描述和可能单独传输的数据。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 分离布局下，数据游标只消费各段实际返回的字节。
    auto d = data.cbegin();
    // 先恢复回复目的分片和发送方的映射版本。
    decode(pgid, p);
    decode(map_epoch, p);
    // 内层按版本从载荷直接读取旧缓冲区，或按载荷记录的长度切分数据段。
    op.decode(p, d);
    // 新版在结果之后附带独立的映射下限及跟踪上下文。
    if (header.version >= 2) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 第 1 版未传区间起点，按答复时的完整版本等待。
      min_epoch = map_epoch;
    }
  }

  // 按对端特性封装读结果，外层尾部始终接在结果描述之后。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写回请求发起分片及本次答复所用的映射版本。
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 支持 Tentacle 时将读数据单独放入 data 保持对齐，旧布局把数据内联到载荷。
    op.encode(payload, data, features);
    // 附上答复方区间起点并延续此次读操作的跟踪链。
    encode(min_epoch, payload);
    encode_trace(payload, features);
  }

  std::string_view get_type_name() const override { return "MOSDECSubOpReadReply"; }

  void print(std::ostream& out) const override {
    out << "MOSDECSubOpReadReply(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << op;
    out << ")";
  }

  // 请求进入历史记录时移除结果容器持有的接收缓冲区引用。
  void clear_buffers() override {
    // the op history keeps this message after the read is done; drop what
    // the reply carried, which points into its receive buffers
    // 先解除各对象读范围对数据段的引用。
    op.buffers_read.clear();
    // 属性、OMAP 头和键值也可能持有接收内存，须分别清空。
    op.attrs_read.clear();
    op.omap_headers_read.clear();
    op.omap_entries_read.clear();
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
