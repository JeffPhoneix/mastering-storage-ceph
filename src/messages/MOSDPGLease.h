// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"
#include "osd/osd_types.h"

// 主分片单独续发读租约，活跃副本处理后向主分片回报已记录的上界。
class MOSDPGLease final : public MOSDPeeringOp {
private:
  // 首版载荷共用一个映射纪元。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 租约发出时的映射纪元，不能用它换算租约时长。
  epoch_t epoch = 0;
  // 接收租约的非主分片。
  spg_t spgid;
  // 携带可读截止时间、截止上界及租期，副本缺少时钟差下界时用本地时间加租期估算上界。
  pg_lease_t lease;

public:
  // 把续租事件送到目标副本的 PG 队列。
  spg_t get_spg() const {
    return spgid;
  }
  // 报告主分片发出租约时的映射。
  epoch_t get_map_epoch() const {
    return epoch;
  }
  // 独立续租没有关联查询，以同一纪元作为下限。
  epoch_t get_min_epoch() const {
    return epoch;
  }
  // 把租约值复制进 MLease，具体时钟换算由副本的 proc_lease 执行。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      // 事件的两个纪元都取发送值，重置前的续租会被过滤。
      epoch,
      epoch,
      // 发送方身份取自消息来源，事件不必保留原连接。
      MLease(epoch, get_source().num(), lease));
  }

  // 接收时先按租约消息类型建立待解码对象。
  MOSDPGLease() : MOSDPeeringOp{MSG_OSD_PG_LEASE,
				HEAD_VERSION, COMPAT_VERSION} {}
  // 发送时绑定本次映射、目标副本及租约快照。
  MOSDPGLease(version_t mv, spg_t p, pg_lease_t lease) :
    MOSDPeeringOp{MSG_OSD_PG_LEASE,
		  HEAD_VERSION, COMPAT_VERSION},
    epoch(mv),
    spgid(p),
    lease(lease) { }
private:
  // 排队事件持有租约副本，消息引用可独立释放。
  ~MOSDPGLease() final {}

public:
  std::string_view get_type_name() const override { return "pg_lease"; }
  void inner_print(std::ostream& out) const override {
    out << lease;
  }

  // 先写映射和目标，再写主分片给出的时间约束。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    encode(spgid, payload);
    encode(lease, payload);
  }
  // 按协议还原租约，解码阶段不延长本地可读期限。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(epoch, p);
    decode(spgid, p);
    decode(lease, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
