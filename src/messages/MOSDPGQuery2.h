// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 针对一个 PG 分片询问状态，INFO 走通知回复，LOG 和 FULLLOG 走日志回复。
class MOSDPGQuery2 final : public MOSDPeeringOp {
private:
  // 单分片查询有独立的首版格式，载荷中没有批次头。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 目标分片即使尚不存在，也能据此定位被查询的 PG。
  spg_t spgid;
  // 请求包含来源分片、查询类型和历史，增量日志查询还指定起点。
  pg_query_t query;

  // 快速分发直接使用外层目标，不从请求来源反推。
  spg_t get_spg() const override {
    return spgid;
  }
  // 从查询本身取得发起时的映射纪元。
  epoch_t get_map_epoch() const override {
    return query.epoch_sent;
  }
  // 查询没有更早的关联请求，最低纪元也取发起纪元。
  epoch_t get_min_epoch() const override {
    return query.epoch_sent;
  }

  // 生成可在本地 PG 缺席时处理的查询事件。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      // 发送和请求纪元相同，回复会另带应答方当时的纪元。
      query.epoch_sent,
      query.epoch_sent,
      MQuery(
	spgid,
	// 将消息来源 OSD 与请求内的分片号组合成回信地址。
	pg_shard_t(get_source().num(), query.from),
	query,
	query.epoch_sent),
      // 关闭必须已有 PG 的要求，池仍存在且能连接时可回空摘要或空日志。
      false);
  }

  // 接收端先按单分片查询类型构造，再解码查询内容。
  MOSDPGQuery2() : MOSDPeeringOp{MSG_OSD_PG_QUERY2,
				  HEAD_VERSION, COMPAT_VERSION} {
    // 让 Peering 查询以高优先级传递。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  // 发送端把目标和查询一起保存，事件所需纪元已在查询内。
  MOSDPGQuery2(
    spg_t s,
    pg_query_t q)
    : MOSDPeeringOp{MSG_OSD_PG_QUERY2, HEAD_VERSION, COMPAT_VERSION},
      spgid(s),
      query(q) {
    // 带参数构造也将请求置于高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

private:
  // 事件保存查询副本，分发完成即可交还消息引用。
  ~MOSDPGQuery2() final {}

public:
  std::string_view get_type_name() const override {
    return "pg_query2";
  }
  void inner_print(std::ostream& out) const override {
    out << spgid << " " << query;
  }

  // 先写路由目标，再把协商特性传给查询编码器，当前查询格式固定为第 3 版。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(spgid, payload);
    encode(query, payload, features);
  }
  // 按发送顺序恢复目标和完整查询，纪元随查询一起读出。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(spgid, p);
    decode(query, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
