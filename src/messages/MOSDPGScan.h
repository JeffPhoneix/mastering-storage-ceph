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

#ifndef CEPH_MOSDPGSCAN_H
#define CEPH_MOSDPGSCAN_H

#include "MOSDFastDispatchOp.h"

// 回填双方用同一种消息请求和返回一段对象版本清单，清单本身放在 data 段。
class MOSDPGScan final : public MOSDFastDispatchOp {
private:
  // 请求和应答均要求第二版扫描格式。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 2;

public:
  // 操作码决定接收方是扫描本地对象还是接收对端的扫描结果。
  enum {
    // 主分片从上次返回的结束位置继续请求。
    OP_SCAN_GET_DIGEST = 1,      // just objects and versions
    // 回填目标返回实际扫描边界以及按对象排序的版本信息。
    OP_SCAN_DIGEST = 2,          // result
  };
  const char *get_op_name(int o) const {
    switch (o) {
    case OP_SCAN_GET_DIGEST: return "get_digest";
    case OP_SCAN_DIGEST: return "digest";
    default: return "???";
    }
  }

  // 构造请求或应答时必须指定方向，零不对应上述操作。
  __u32 op = 0;
  // 应答更新发送版本并回显查询版本，任一版本早于最近重置都会被丢弃。
  epoch_t map_epoch = 0, query_epoch = 0;
  // 主分片按返回者身份更新对应的回填区间和等待集合。
  pg_shard_t from;
  // 请求发往回填目标，应答发回主分片。
  spg_t pgid;
  // 请求只给出扫描起点，应答的结束位置供下一轮继续扫描。
  hobject_t begin, end;

  // 提供本次发送时的地图版本。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 以发起扫描时记录的 peering 重置版本作为地图下限。
  epoch_t get_min_epoch() const override {
    return query_epoch;
  }
  // 按请求或应答各自的目标分片排队。
  spg_t get_spg() const override {
    return pgid;
  }

  // 先解出扫描范围并兼容旧对象标识，清单由 do_scan 另行解码。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 识别扫描方向并保留发送和查询两个时点。
    decode(op, p);
    decode(map_epoch, p);
    decode(query_epoch, p);
    // 先取 PG 号，使旧格式的对象边界可以补齐池号。
    decode(pgid.pgid, p);
    decode(begin, p);
    decode(end, p);

    // handle hobject_t format upgrade
    // 仅为缺少池号的普通起点补值，最大哨兵必须保持原样。
    if (!begin.is_max() && begin.pool == -1)
      begin.pool = pgid.pool();
    // 终点也可能来自旧格式，保留表示扫描到头的最大哨兵。
    if (!end.is_max() && end.pool == -1)
      end.pool = pgid.pool();

    // 尾部还原发送方身份和目标 PG 的分片号。
    decode(from, p);
    decode(pgid.shard, p);
  }

  // 只编码扫描控制字段，副本另将对象版本表写入消息数据段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 记录操作方向和本次发送时的地图版本。
    encode(op, payload);
    encode(map_epoch, payload);
    // 要求对端支持 Nautilus 特性，此处没有降级编码分支。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 将查询版本与 PG 和范围绑定，使重置前的查询可被识别。
    encode(query_epoch, payload);
    encode(pgid.pgid, payload);
    encode(begin, payload);
    encode(end, payload);
    // 区分扫描结果的归属者和接收结果的分片。
    encode(from, payload);
    encode(pgid.shard, payload);
  }

  // 接收端先建立未指定操作方向的消息。
  MOSDPGScan()
    : MOSDFastDispatchOp{MSG_OSD_PG_SCAN, HEAD_VERSION, COMPAT_VERSION} {}
  // 请求携带起点，应答复用查询 epoch 并填入实际扫描区间。
  MOSDPGScan(__u32 o, pg_shard_t from,
	     epoch_t e, epoch_t qe, spg_t p, hobject_t be, hobject_t en)
    : MOSDFastDispatchOp{MSG_OSD_PG_SCAN, HEAD_VERSION, COMPAT_VERSION},
      op(o),
      map_epoch(e), query_epoch(qe),
      from(from),
      pgid(p),
      begin(be), end(en) {
  }
private:
  // 消息释放时由基类一并管理承载清单的数据段。
  ~MOSDPGScan() final {}

public:
  std::string_view get_type_name() const override { return "pg_scan"; }
  void print(std::ostream& out) const override {
    out << "pg_scan(" << get_op_name(op)
	<< " " << pgid
	<< " " << begin << "-" << end
	<< " e " << map_epoch << "/" << query_epoch
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
