// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 单分片摘要可捎带读租约或其确认，接收端统一生成 MInfoRec。
class MOSDPGInfo2 final : public MOSDPeeringOp {
private:
  // 首版格式已为两个可选租约字段各留一个位置。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 目的分片负责接收事件，可能与摘要中的来源分片不同。
  spg_t spgid;
  // 发送这份摘要时的映射纪元。
  epoch_t epoch_sent;
  // 调用方提供的最低纪元，同时作为事件的请求纪元。
  epoch_t min_epoch;
  // 发送方的 PG 进度和历史摘要，不包含逐条对象日志。
  pg_info_t info;
  // 主分片可随摘要下发读租约。
  std::optional<pg_lease_t> lease;
  // 副本可随摘要回报已记录的租约上界。
  std::optional<pg_lease_ack_t> lease_ack;

  // 按外层分片号路由到接收方。
  spg_t get_spg() const override {
    return spgid;
  }
  // 向分发层报告实际发送纪元。
  epoch_t get_map_epoch() const override {
    return epoch_sent;
  }
  // 保留较早的请求边界，以便重置后过滤旧事件。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }

  // 将摘要及可选租约复制进事件，不附带创建 PG 的资料。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      epoch_sent,
      min_epoch,
      MInfoRec(
	// 从消息取得来源 OSD，从摘要的 PG 标识取得来源分片。
	pg_shard_t(get_source().num(), info.pgid.shard),
	info,
	epoch_sent,
	// 租约和确认独立传递，缺省时保留空值。
	lease,
	lease_ack));
  }

  // 接收对象的纪元由后续解码填入。
  MOSDPGInfo2() : MOSDPeeringOp{MSG_OSD_PG_INFO2,
				  HEAD_VERSION, COMPAT_VERSION} {
    // 接收构造沿用 PG 摘要的高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  // 发送端分别传入当前和最低纪元，并按消息方向选择租约字段。
  MOSDPGInfo2(
    spg_t s,
    pg_info_t q,
    epoch_t sent,
    epoch_t min,
    std::optional<pg_lease_t> l,
    std::optional<pg_lease_ack_t> la)
    : MOSDPeeringOp{MSG_OSD_PG_INFO2, HEAD_VERSION, COMPAT_VERSION},
      spgid(s),
      epoch_sent(sent),
      min_epoch(min),
      info(q),
      lease(l),
      lease_ack(la) {
    // 将携带状态的消息设为高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

private:
  // 事件持有自己的摘要，原消息可在入队后释放。
  ~MOSDPGInfo2() final {}

public:
  std::string_view get_type_name() const override {
    return "pg_info2";
  }
  void inner_print(std::ostream& out) const override {
    out << spgid << " " << info;
  }

  // 先写目标和两个纪元，再写摘要及其附带的租约信息。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(spgid, payload);
    encode(epoch_sent, payload);
    encode(min_epoch, payload);
    encode(info, payload);
    // 即使其中一项为空，也依次编码两个可选值。
    encode(lease, payload);
    encode(lease_ack, payload);
  }
  // 依次还原路由、事件时间范围和摘要。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(spgid, p);
    decode(epoch_sent, p);
    decode(min_epoch, p);
    decode(info, p);
    // 分别读出租约和确认，空值不能解释为零期限。
    decode(lease, p);
    decode(lease_ack, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
