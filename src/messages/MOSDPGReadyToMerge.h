// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// OSD 向监视器报告一对 PG 的合并准备情况，由监视器复核池的缩减计划。
class MOSDPGReadyToMerge : public PaxosServiceMessage {
public:
  // 以即将被并入父 PG 的源 PG 为键，监视器要求它仍是池中编号最大的 PG。
  pg_t pgid;
  // 分别记录源与目标的版本，允许合并时交给 dec_pg_num 保存合并元数据。
  eversion_t source_version, target_version;
  // 目标 PG 最近一次启动的 epoch，来自目标侧就绪记录。
  epoch_t last_epoch_started = 0;
  // 目标 PG 最近一次达到 clean 的 epoch，与启动 epoch 一同传递。
  epoch_t last_epoch_clean = 0;
  // 任一侧未就绪时发送 false，监视器据此将待定 PG 数退回当前值。
  bool ready = true;

  // 接收端先以零初始化服务版本，解码时由 Paxos 消息头填回报告版本。
  MOSDPGReadyToMerge()
    : PaxosServiceMessage{MSG_OSD_PG_READY_TO_MERGE, 0}
  {}
  // 两侧均就绪时填入版本和目标历史，撤回时 OSD 可将这四项全部置零。
  // 经典 OSD 在 merge_lock 下配对源和目标记录，并按源 PG 去重，避免两侧分别触发重复上报。
  MOSDPGReadyToMerge(pg_t p, eversion_t sv, eversion_t tv,
		     epoch_t les, epoch_t lec, bool r, epoch_t v)
    // 将报告依据的 OSDMap epoch 交给基类，供监视器回复地图时使用。
    : PaxosServiceMessage{MSG_OSD_PG_READY_TO_MERGE, v},
      pgid(p),
      source_version(sv),
      target_version(tv),
      last_epoch_started(les),
      last_epoch_clean(lec),
      ready(r)
  {}
  // 按固定布局发送准备状态，撤回报告也保留全部版本槽位。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写 Paxos 公共字段，使服务版本与后面的 PG 版本分开。
    paxos_encode();
    // 源 PG 后依次放源版本和目标版本，接收方按位置区分二者。
    encode(pgid, payload);
    encode(source_version, payload);
    encode(target_version, payload);
    // 将目标的启动和清洁历史与本次判断一起发送。
    encode(last_epoch_started, payload);
    encode(last_epoch_clean, payload);
    encode(ready, payload);
  }
  // 恢复合并报告，交由监视器结合待提交的池配置再次判断。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 公共头解码会把同一游标推进到源 PG。
    paxos_decode(p);
    decode(pgid, p);
    // 保持源在前、目标在后的版本对应关系。
    decode(source_version, p);
    decode(target_version, p);
    // 还原父 PG 的启动和清洁历史。
    decode(last_epoch_started, p);
    decode(last_epoch_clean, p);
    // 即使已就绪，若待提交的 PG 数与报告冲突，监视器也会等提案结束后重试。
    decode(ready, p);
  }
  std::string_view get_type_name() const override { return "osd_pg_ready_to_merge"; }
  void print(std::ostream &out) const {
    out << get_type_name()
        << "(" << pgid
	<< " sv " << source_version
	<< " tv " << target_version
	<< " les/c " << last_epoch_started << "/" << last_epoch_clean
	<< (ready ? " ready" : " NOT READY")
        << " v" << version << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
