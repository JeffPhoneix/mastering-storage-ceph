// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"
#include "osd/osd_types.h"

// 非主分片回报它已记录的租约上界，主分片按 acting 成员分别跟踪。
class MOSDPGLeaseAck final : public MOSDPeeringOp {
private:
  // 首版确认只携带一个纪元和一份上界记录。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 副本作出确认时的映射纪元。
  epoch_t epoch = 0;
  // 确认发回当前主分片。
  spg_t spgid;
  // 上界沿用主分片的时钟基准，不能回传副本换算后的本地截止时间。
  pg_lease_ack_t lease_ack;

public:
  // 按接收确认的主分片路由。
  spg_t get_spg() const {
    return spgid;
  }
  // 返回副本发出确认时看到的映射版本。
  epoch_t get_map_epoch() const {
    return epoch;
  }
  // 消息没有单列原租约纪元，最低纪元也取确认发送值。
  epoch_t get_min_epoch() const {
    return epoch;
  }
  // 生成 MLeaseAck，主分片在 Active 状态按来源更新已确认的上界。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      // 两个事件纪元相同，早于最近一次 Peering 重置的确认会被舍弃。
      epoch,
      epoch,
      // 用来源 OSD 匹配 acting 槽位，只有更大的上界才会推进该槽位。
      MLeaseAck(epoch, get_source().num(), lease_ack));
  }

  // 消息工厂先为收到的确认建立空对象。
  MOSDPGLeaseAck() : MOSDPeeringOp{MSG_OSD_PG_LEASE_ACK,
				   HEAD_VERSION, COMPAT_VERSION} {}
  // 副本处理租约后，以当时的映射和主分片地址构造确认。
  MOSDPGLeaseAck(version_t mv, spg_t p, pg_lease_ack_t lease_ack) :
    MOSDPeeringOp{MSG_OSD_PG_LEASE_ACK,
		  HEAD_VERSION, COMPAT_VERSION},
    epoch(mv),
    spgid(p),
    lease_ack(lease_ack) { }
private:
  // 事件保留上界值，消息无需等主分片重算期限后才释放。
  ~MOSDPGLeaseAck() final {}

public:
  std::string_view get_type_name() const override { return "pg_lease_ack"; }
  void inner_print(std::ostream& out) const override {
    out << lease_ack;
  }

  // 将确认的映射、接收分片和上界依次写入。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    encode(spgid, payload);
    encode(lease_ack, payload);
  }
  // 恢复副本报告的原始上界，是否重算可读期限由主分片判断。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(epoch, p);
    decode(spgid, p);
    decode(lease_ack, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
