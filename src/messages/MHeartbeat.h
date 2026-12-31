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


#ifndef CEPH_MHEARTBEAT_H
#define CEPH_MHEARTBEAT_H

#include "include/types.h"
#include "common/DecayCounter.h"
#include "messages/MMDSOp.h"
#include "mds/mdstypes.h"

#include <map>

// MDS 均衡器交换各节点的负载样本，用同一轮收集的数据判断如何重新分布子树。
class MHeartbeat final : public MMDSOp {
private:
  // 保存发送节点采样时的负载，包括元数据访问负载和队列长度。
  mds_load_t load;
  // 均衡轮次由编号为零的 MDS 推进，数值表示轮次而非经过的秒数。
  __s32 beat = 0;
  // 按来源 MDS 汇总导入子树的元数据负载，跳过本地来源和 stray 目录。
  std::map<mds_rank_t, float> import_map;

 public:
  // 接收端按发送者编号将样本存入本轮负载表。
  const mds_load_t& get_load() const { return load; }
  // 零号 MDS 用它过滤轮次不符的回复，其他节点可据新轮次清空旧样本。
  int get_beat() const { return beat; }

  // 接收方按发送者保存整张表，表内键仍代表各子树的来源。
  const std::map<mds_rank_t, float>& get_import_map() const { return import_map; }
  // 发送方为每个在线对端填入同一次采样得到的导入负载表。
  std::map<mds_rank_t, float>& get_import_map() { return import_map; }

protected:
  // 为接收对象初始化带衰减计数器的负载结构。
  MHeartbeat() : MMDSOp(MSG_MDS_HEARTBEAT), load(DecayRate()) {}
  // 构造时固定本轮的负载与轮次，导入分布由均衡器随后填入。
  MHeartbeat(mds_load_t& load, int beat)
    : MMDSOp(MSG_MDS_HEARTBEAT),
      load(load),
      beat(beat)
  {}
  ~MHeartbeat() final {}

public:
  std::string_view get_type_name() const override { return "HB"; }

  // 把本地样本和导入分布放在同一轮心跳中发送。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先放负载，再放轮次，最后写入按来源汇总的表。
    encode(load, payload);
    encode(beat, payload);
    encode(import_map, payload);
  }
  // 仅还原采样值，是否采纳由均衡器根据节点状态和轮次决定。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 依次取回样本、轮次和导入分布，发送者编号另由消息头提供。
    decode(load, p);
    decode(beat, p);
    decode(import_map, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
