// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MMONGETOSDMAP_H
#define CEPH_MMONGETOSDMAP_H

#include <iostream>
#include <string>
#include <string_view>

#include "msg/Message.h"

#include "include/types.h"

// 按版本区间补取 OSDMap，OSDMonitor 在预处理阶段用 MOSDMap 直接回复。
class MMonGetOSDMap final : public PaxosServiceMessage {
private:
  // 完整图的闭区间优先消耗本次回复的图数和字节预算。
  epoch_t full_first, full_last;
  // 增量图有独立的闭区间，只使用发送完整图后剩余的预算。
  epoch_t inc_first, inc_last;

public:
  // 两组端点均从零开始，未指定的区间不会选中正版本。
  MMonGetOSDMap()
    : PaxosServiceMessage{CEPH_MSG_MON_GET_OSDMAP, 0},
      full_first(0),
      full_last(0),
      inc_first(0),
      inc_last(0) { }
private:
  // 消息释放后，补图进度仍由请求方自行跟踪。
  ~MMonGetOSDMap() final {}

public:
  // 指定需要独立解码的完整图范围，不影响增量范围。
  void request_full(epoch_t first, epoch_t last) {
    // 允许只取一个版本，倒置区间则在构造请求时触发断言。
    ceph_assert(last >= first);
    full_first = first;
    full_last = last;
  }
  // 指定要逐版应用的增量范围，可与完整图同时请求。
  void request_inc(epoch_t first, epoch_t last) {
    // 增量的终点也包含在请求内，不能早于起点。
    ceph_assert(last >= first);
    inc_first = first;
    inc_last = last;
  }
  // 服务端取此值与最早保留版本中的较大者作为完整图起点。
  epoch_t get_full_first() const {
    return full_first;
  }
  // 完整图最多取到此版本和当前图版本中的较小者。
  epoch_t get_full_last() const {
    return full_last;
  }
  // 增量扫描也要从仍保留的版本开始。
  epoch_t get_inc_first() const {
    return inc_first;
  }
  // 即使尚未到达此上限，回复预算用尽也会结束扫描。
  epoch_t get_inc_last() const {
    return inc_last;
  }

  // 用消息名区分按区间补图和查询版本号。
  std::string_view get_type_name() const override { return "mon_get_osdmap"; }
  // 只展示两端均非零的区间，不据此判断实际返回数量。
  void print(std::ostream& out) const override {
    out << "mon_get_osdmap(";
    if (full_first && full_last)
      out << "full " << full_first << "-" << full_last;
    if (inc_first && inc_last)
      out << " inc" << inc_first << "-" << inc_last;
    out << ")";
  }

  // 固定发送两组边界，不因只请求完整图而省略增量字段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务公共字段，再依次写完整图和增量图的端点。
    paxos_encode();
    encode(full_first, payload);
    encode(full_last, payload);
    encode(inc_first, payload);
    encode(inc_last, payload);
  }
  // 保留原始请求范围，由服务端结合历史保留情况裁剪。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 跳过服务头后按两组闭区间恢复四个版本号。
    paxos_decode(p);
    decode(full_first, p);
    decode(full_last, p);
    decode(inc_first, p);
    decode(inc_last, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
