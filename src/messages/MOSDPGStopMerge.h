// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"
#include "messages/PaxosServiceMessage.h"

/// OSD -> mon: permanently stop PG merge shrink for a Crimson pool.
// Crimson 遇到无法执行的跨分片合并时，向监视器请求停止整个池的缩减。
class MOSDPGStopMerge : public PaxosServiceMessage {
public:
  // 标识 SeaStore 不支持本次跨分片合并，供监视器说明停止原因。
  static constexpr uint8_t REASON_CROSS_SHARD = 1;

  // 监视器按池号查找待修改的配置，负一仅为尚未填充的初值。
  int64_t pool = -1;
  // 记录触发停止的源 PG，便于定位是哪一次合并受阻。
  pg_t pgid;
  // 原因码用于解释报告，监视器另行确认目标池是否为 Crimson 池。
  uint8_t reason = REASON_CROSS_SHARD;

  // 为接收路径预留空报告，随后从公共头恢复版本。
  MOSDPGStopMerge()
    : PaxosServiceMessage{MSG_OSD_PG_STOP_MERGE, 0}
  {}
  // 发送方按池去重，再把源 PG 和原因随当前地图版本上报。
  MOSDPGStopMerge(int64_t pool, pg_t pgid, uint8_t reason, epoch_t epoch)
    : PaxosServiceMessage{MSG_OSD_PG_STOP_MERGE, epoch},
      pool(pool),
      pgid(pgid),
      reason(reason)
  {}
  // 将池级停止请求与触发它的单个 PG 一起传输。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写入包含 OSDMap epoch 的 Paxos 公共头。
    paxos_encode();
    // 依次写配置查找键、源 PG 和单字节原因码。
    encode(pool, payload);
    encode(pgid, payload);
    encode(reason, payload);
  }
  // 解出请求供监视器取消待定缩减并检查 PG 数目标。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 消费公共头后才进入停止请求的专有字段。
    paxos_decode(p);
    // 先取受影响的池，再取触发合并的 PG 和原因。
    decode(pool, p);
    decode(pgid, p);
    decode(reason, p);
  }
  std::string_view get_type_name() const override { return "osd_pg_stop_merge"; }
  void print(std::ostream &out) const {
    out << get_type_name()
        << "(pool " << pool
        << " pg " << pgid
        << " reason " << (unsigned)reason
        << " v" << version << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
