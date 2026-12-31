// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef CEPH_MOSDBACKOFF_H
#define CEPH_MOSDBACKOFF_H

#include "MOSDFastDispatchOp.h"
#include "osd/osd_types.h"

// OSD 用这条消息暂停或恢复指定对象的发送，Objecter 也用它确认已经登记退避。
class MOSDBackoff : public MOSDFastDispatchOp {
public:
  // 三种操作共用第一版布局，靠操作码区分方向。
  static constexpr int HEAD_VERSION = 1;
  // 接收端至少要能读取这一版的分片和对象范围。
  static constexpr int COMPAT_VERSION = 1;

  // Objecter 先按实际 PG 和分片查退避表，再用对象位置判断是否命中。
  spg_t pgid;
  // 确认时回送原通知的映射代次，让 OSD 能识别 PG 分裂前发出的通知。
  epoch_t map_epoch = 0;
  // BLOCK 登记范围，ACK_BLOCK 确认登记，UNBLOCK 通知客户端重新尝试发送。
  uint8_t op = 0;           ///< CEPH_OSD_BACKOFF_OP_*
  // 编号由 OSD 会话分配，不能用它跨会话查找退避，也不能当作请求的 tid。
  uint64_t id = 0;          ///< unique id within this session
  // 两端相等时仍拦住起点对象，只有两端不等时才按左闭右开区间匹配。
  hobject_t begin, end;     ///< [) range to block, unless ==, block single obj

  // 快速分发确认消息时直接取目标分片，无需再从对象名计算。
  spg_t get_spg() const override {
    return pgid;
  }
  // 交给分发路径判断处理这条消息需要哪一代映射。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }

  // 收包时先确定消息类型，具体操作和范围随后从载荷恢复。
  MOSDBackoff()
    : MOSDFastDispatchOp{CEPH_MSG_OSD_BACKOFF, HEAD_VERSION, COMPAT_VERSION} {}
  // 新建通知时带上当前范围，构造确认时则沿用收到的编号和边界。
  MOSDBackoff(spg_t pgid_, epoch_t ep, uint8_t op_, uint64_t id_,
	      hobject_t begin_, hobject_t end_)
    : MOSDFastDispatchOp{CEPH_MSG_OSD_BACKOFF, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid_),
      map_epoch(ep),
      op(op_),
      id(id_),
      begin(begin_),
      end(end_) { }

  // 各连接特性共用同一布局，确认消息也完整携带原范围。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写目标分片及映射代次，保留这次退避的路由上下文。
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 操作码说明如何更改会话中该编号对应的记录。
    encode(op, payload);
    encode(id, payload);
    // 两个端点都要传输，接收方凭相等关系识别单对象退避。
    encode(begin, payload);
    encode(end, payload);
  }

  // Objecter 解码后先持全局共享锁，再独占会话锁更新退避表，避免发送路径读到半更新的索引。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复分片和代次，供确认消息进入对应 PG。
    decode(pgid, p);
    decode(map_epoch, p);
    // Objecter 收到解除通知后按编号查表，找不到记录就不会重发。
    decode(op, p);
    decode(id, p);
    // 解除时用消息里的范围筛选同一分片上的在途请求，再逐个调用 _send_op。
    decode(begin, p);
    decode(end, p);
  }

  std::string_view get_type_name() const override { return "osd_backoff"; }

  void print(std::ostream& out) const override {
    out << "osd_backoff(" << pgid << " " << ceph_osd_backoff_op_name(op)
	<< " id " << id
	<< " [" << begin << "," << end << ")"
	<< " e" << map_epoch << ")";
  }
private:
  // 消息工厂用侵入式引用管理构造出的消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
