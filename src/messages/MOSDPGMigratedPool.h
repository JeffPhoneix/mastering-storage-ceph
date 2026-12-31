// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include "messages/PaxosServiceMessage.h"

// OSD 向监视器报告源 PG 已迁移，监视器按当前迁移计划过滤重复或过期报告。
class MOSDPGMigratedPool final : public PaxosServiceMessage {
public:
  // 目标池编号必须与源池当前记录的迁移目标一致。
  int64_t migration_target;
  // 由源 PG 定位原池及其 migrating_pgs 集合中的待完成项。
  pg_t pgid;

  // 把报告时的映射纪元交给服务消息基类，另保存迁移两端的标识。
  MOSDPGMigratedPool(epoch_t e, int64_t migration_target, pg_t p)
    : PaxosServiceMessage{MSG_OSD_PG_MIGRATED_POOL, e},
      migration_target(migration_target),
      pgid(p)
  {}
  // 接收端用占位值构造，完整身份由载荷覆盖。
  MOSDPGMigratedPool()
    : MOSDPGMigratedPool(0, 0, pg_t())
  {}
private:
  // 消息释放不代表监视器已提交迁移状态。
  ~MOSDPGMigratedPool() final {}

public:
  // 服务头之后先写目标池，再写带源池编号的 PG。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    paxos_encode();
    encode(migration_target, payload);
    encode(pgid, payload);
  }
  // 恢复两端标识，供监视器在预处理和准备更新时分别复核。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 从服务头取得版本后才能按序读取迁移字段。
    paxos_decode(p);
    decode(migration_target, p);
    decode(pgid, p);
  }
  std::string_view get_type_name() const override { return "osd_pg_migrate_pool"; }
  void print(std::ostream &out) const {
    out << get_type_name()
	<< "( migration_target " << migration_target << " pg " << pgid << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
