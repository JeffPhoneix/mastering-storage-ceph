// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Sage Weil <sage@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MOSDREPSCRUBMAP_H
#define CEPH_MOSDREPSCRUBMAP_H

#include "MOSDFastDispatchOp.h"

/*
 * pass a ScrubMap from a shard back to the primary
 */

// 副本向主分片回送本块校验结果，即使被抢占也要回报本轮状态。
class MOSDRepScrubMap final : public MOSDFastDispatchOp {
public:
  // 第二版增加抢占标志，第一版只携带路由和来源信息作为控制字段。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 指向汇集各副本校验结果的主分片。
  spg_t pgid;            // primary spg_t
  // 经典副本回填请求的最低地图版本，Crimson 路径填回复时的地图版本。
  epoch_t map_epoch = 0;
  // 主分片按此身份保存校验表并核对本轮等待集合。
  pg_shard_t from;   // whose scrubmap this is
  // 此成员未参与下方编解码，实际 ScrubMap 由调用方通过 get_data() 传输。
  ceph::buffer::list scrub_map_bl;
  // 置位表示本块扫描被抢占，主分片收齐回包后再交由状态机处理。
  bool preempted = false;

  // 基类默认也以这个版本作为处理回包所需的最低版本。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 把副本结果分派给主分片的校验流程。
  spg_t get_spg() const override {
    return pgid;
  }

  // 为旧版报文预留未抢占的初始状态。
  MOSDRepScrubMap()
    : MOSDFastDispatchOp{MSG_OSD_REP_SCRUBMAP, HEAD_VERSION, COMPAT_VERSION} {}

  // 副本先填写回包地址和来源，再单独编码校验表及设置抢占状态。
  MOSDRepScrubMap(spg_t pgid, epoch_t map_epoch, pg_shard_t from)
    : MOSDFastDispatchOp{MSG_OSD_REP_SCRUBMAP, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid),
      map_epoch(map_epoch),
      from(from) {}

private:
  // 结果由消息数据段持有，最后一个消息引用释放时解除相应引用。
  ~MOSDRepScrubMap() final {}

public:
  std::string_view get_type_name() const override { return "rep_scrubmap"; }
  void print(std::ostream& out) const override {
    out << "rep_scrubmap(" << pgid << " e" << map_epoch
	<< " from shard " << from
	<< (preempted ? " PREEMPTED":"") << ")";
  }

  // 控制负载仅描述结果归属和抢占状态，校验表单独放入数据段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先标识接收 PG 及地图版本，再指定本表来自哪个副本。
    encode(pgid, payload);
    encode(map_epoch, payload);
    encode(from, payload);
    // 即使数据段带有校验表，也需显式告知主分片扫描是否中断。
    encode(preempted, payload);
  }
  // 先恢复控制信息，实际校验表留给校验后端从数据段读取。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 还原接收地址、判旧版本和结果所属分片。
    decode(pgid, p);
    decode(map_epoch, p);
    decode(from, p);
    // 仅第二版起读取抢占位，第一版默认按未抢占处理。
    if (header.version >= 2) {
      decode(preempted, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
