// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"
#include "messages/PaxosServiceMessage.h"

// OSD 向监视器报告 PG 已创建，监视器核验来源后把标识加入待更新列表。
class MOSDPGCreated : public PaxosServiceMessage {
public:
  // 按逻辑 PG 登记创建结果，不区分各个分片。
  pg_t pgid;
  // 为接收解码预留消息，服务版本初值为零。
  MOSDPGCreated()
    : PaxosServiceMessage{MSG_OSD_PG_CREATED, 0}
  {}
  // 报告只指定已创建的 PG，OSD 可在重连后重发。
  MOSDPGCreated(pg_t pgid)
    : PaxosServiceMessage{MSG_OSD_PG_CREATED, 0},
      pgid(pgid)
  {}
  std::string_view get_type_name() const override { return "pg_created"; }
  void print(std::ostream& out) const override {
    out << "osd_pg_created(" << pgid << ")";
  }
  // 先写 Paxos 服务公共字段，再写本次报告的 PG。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    paxos_encode();
    encode(pgid, payload);
  }
  // 监视器按相同顺序读取服务头和待登记的标识。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先推进到服务头之后，避免把服务版本当作 PG 字段。
    paxos_decode(p);
    decode(pgid, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
