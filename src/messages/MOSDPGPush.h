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

#ifndef MOSDPGPUSH_H
#define MOSDPGPUSH_H

#include "MOSDFastDispatchOp.h"

// 既可主动向副本推送恢复数据，也可回应拉取，接收路径决定回确认还是继续拉取。
class MOSDPGPush : public MOSDFastDispatchOp {
private:
  // 当前第 4 版仍能读取缺少最低纪元和修复标记的第 2 版。
  static constexpr int HEAD_VERSION = 4;
  static constexpr int COMPAT_VERSION = 2;

public:
  // 发送数据的分片，接收方据此匹配在途拉取或回送确认。
  pg_shard_t from;
  // 本批对象共用的 PG 分发地址。
  spg_t pgid;
  // 发送时记录当前映射和最近一次 Peering 重置的纪元，回复可沿用这两个值。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 每项带数据范围和前后进度，拉取响应的零版本表示源端未能提供对象。
  std::vector<PushOp> pushes;
  // 副本在对象完整恢复且此标记为真时增加修复计数。
  bool is_repair = false;

private:
  // 缓存整批调度代价，包含数据以外的开销。
  uint64_t cost = 0;

public:
  // 按 PushOp 的计费规则重算当前批次。
  void compute_cost(CephContext *cct) {
    // 重新统计前舍弃旧总额。
    cost = 0;
    // 每项计入所含数据区间的字节数、OMAP 值长度及每对象固定代价。
    for (auto i = pushes.begin(); i != pushes.end(); ++i) {
      cost += i->cost(cct);
    }
  }

  // 按队列接口返回缓存的总开销。
  int get_cost() const override {
    return cost;
  }

  // 返回发送纪元，PG 还会检查发送方下线记录和最近一次 Peering 重置。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 提供等待 OSDMap 时使用的最低版本。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 将一批数据作为一个操作路由到 PG 分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 发送端分批时已逐项计费，可直接沿用累计值以免再遍历一次。
  void set_cost(uint64_t c) {
    cost = c;
  }

  // 建立空的推送消息，默认按普通恢复解释。
  MOSDPGPush()
    : MOSDFastDispatchOp{MSG_OSD_PG_PUSH, HEAD_VERSION, COMPAT_VERSION}
  {}

  // 按版本逐段恢复推送内容，为旧发送方补齐缺省字段。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取基础 PG 和发送纪元，分片号在数据批次之后。
    decode(pgid.pgid, p);
    decode(map_epoch, p);
    // 恢复对象分段和发送方计算的总开销。
    decode(pushes, p);
    decode(cost, p);
    // 先补齐路由分片，再读取实际数据来源。
    decode(pgid.shard, p);
    decode(from, p);
    // 第 3 版起可单独指定分发所需的映射下限。
    if (header.version >= 3) {
      decode(min_epoch, p);
    } else {
      // 旧消息没有区间信息，退回到发送纪元。
      min_epoch = map_epoch;
    }
    // 只有第 4 版及以后显式区分修复流量。
    if (header.version >= 4) {
      decode(is_repair, p);
    } else {
      // 更早的消息按普通恢复处理，不能据此增加修复计数。
      is_repair = false;
    }
  }

  // 写出兼容前缀，再依次追加最低纪元和修复标志。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(pgid.pgid, payload);
    encode(map_epoch, payload);
    // 将连接特性传给对象分段编码器，批次代价单独传送。
    encode(pushes, payload, features);
    encode(cost, payload);
    // 分片和来源之后才是两个新版字段。
    encode(pgid.shard, payload);
    encode(from, payload);
    encode(min_epoch, payload);
    encode(is_repair, payload);
  }

  std::string_view get_type_name() const override { return "MOSDPGPush"; }

  void print(std::ostream& out) const override {
    out << "MOSDPGPush(" << pgid
	<< " " << map_epoch << "/" << min_epoch
	<< " " << pushes;
    out << ")";
  }

  // Called once the op is done; it may then sit in the op history.  Every
  // buffer of a push, even a small xattr, can share the receive buffer
  // holding the whole push, so drop them all.
  // 操作处理完毕后释放各项对接收缓冲区的引用，历史记录仍可保留进度。
  void clear_buffers() override {
    // 逐个清理，遗漏任何一个共享切片都可能延长整块缓冲区的寿命。
    for (auto& p : pushes) {
      // 先释放对象数据，再清理 OMAP 头和各键值引用。
      p.data.clear();
      p.omap_header.clear();
      p.omap_entries.clear();
      // 扩展属性也可能引用同一接收缓冲区。
      p.attrset.clear();
    }
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
