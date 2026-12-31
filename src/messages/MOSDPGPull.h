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

#ifndef MOSDPGPULL_H
#define MOSDPGPULL_H

#include "MOSDFastDispatchOp.h"

// 向恢复源批量请求对象数据，复制后端用 Push 返回本轮能提供的分段。
class MOSDPGPull : public MOSDFastDispatchOp {
private:
  // 第 3 版在第 2 版末尾追加最低映射纪元。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 2;

  // 每项保存所需对象范围与已有进度，允许从上次接收位置继续。
  std::vector<PullOp> pulls;

public:
  // 请求分片也是恢复源回送数据的对象。
  pg_shard_t from;
  // 供接收 OSD 分发的 PG 标识，具体对端另由连接选定。
  spg_t pgid;
  // 初次拉取使用当前映射和最近重置纪元，续拉可沿用上一条 Push 的两个值。
  epoch_t map_epoch = 0, min_epoch = 0;
  // 整批调度代价由发送方计算，不能直接当作已传输的字节数。
  uint64_t cost = 0;

  // PG 用发送纪元判断这批拉取是否早于最近重置。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 映射未达到此下限时，分发可等待后续更新。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 返回整批拉取共用的分片路由。
  spg_t get_spg() const override {
    return pgid;
  }

  // 把请求向量移交 do_pull 逐项生成响应，调用后不能依赖原向量内容。
  std::vector<PullOp> take_pulls() {
    return std::move(pulls);
  }
  // 接管发往同一恢复源的请求，调用方随后按新内容重新计费。
  void set_pulls(std::vector<PullOp>&& pull_ops) {
    pulls = std::move(pull_ops);
  }

  // 先建立空批次，供发送方填充或接收方解码。
  MOSDPGPull()
    : MOSDFastDispatchOp{MSG_OSD_PG_PULL, HEAD_VERSION, COMPAT_VERSION}
  {}

  // 按当前队列配置重算整批代价。
  void compute_cost(CephContext *cct) {
    // 清掉上次结果，避免重新计算时重复累加。
    cost = 0;
    // 逐项估算本轮读取开销，mClock 将剩余数据估计限制在 1 到最大恢复块大小之间。
    for (auto i = pulls.begin(); i != pulls.end(); ++i) {
      cost += i->cost(cct);
    }
  }

  // 以调度接口要求的整型返回缓存值，不再遍历请求。
  int get_cost() const override {
    return cost;
  }

  // 先读兼容前缀，再判断消息是否提供单独的映射下限。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 基础 PG 与分片号在协议中分开存放。
    decode(pgid.pgid, p);
    decode(map_epoch, p);
    // 还原拉取进度及发送方已算好的批次代价。
    decode(pulls, p);
    decode(cost, p);
    // 目标分片之后才是请求方身份，两者用于不同方向的分发。
    decode(pgid.shard, p);
    decode(from, p);
    // 第 3 版可直接取发送方指定的最低纪元。
    if (header.version >= 3) {
      decode(min_epoch, p);
    } else {
      // 第 2 版缺少该字段，只能要求本地映射至少达到发送纪元。
      min_epoch = map_epoch;
    }
  }

  // 保持旧版字段顺序，把最低纪元附在请求方之后。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(pgid.pgid, payload);
    encode(map_epoch, payload);
    // 向嵌套请求传递协商特性，并另写整批代价。
    encode(pulls, payload, features);
    encode(cost, payload);
    // 补齐目标分片和响应所需的来源地址。
    encode(pgid.shard, payload);
    encode(from, payload);
    encode(min_epoch, payload);
  }

  std::string_view get_type_name() const override { return "MOSDPGPull"; }

  void print(std::ostream& out) const override {
    out << "MOSDPGPull(" << pgid
	<< " e" << map_epoch << "/" << min_epoch
	<< " cost " << cost
	<< ")";
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
