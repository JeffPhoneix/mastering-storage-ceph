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


#ifndef CEPH_MMONELECTION_H
#define CEPH_MMONELECTION_H

#include "common/ceph_releases.h"
#include "msg/Message.h"
#include "mon/MonMap.h"
#include "mon/mon_types.h"

// 监视器在选举中交换成员视图、候选信息和获胜方确定的法定人数集合。
class MMonElection final : public Message {
private:
  // 第九版在尾部加入连接评分报告和选举策略。
  static constexpr int HEAD_VERSION = 9;
  // 第五版是本消息声明的最低兼容格式。
  static constexpr int COMPAT_VERSION = 5;

public:
  // 候选者向其他监视器发起本轮竞选。
  static constexpr int OP_PROPOSE = 1;
  // 让位方把自身能力和元数据回给所支持的候选者。
  static constexpr int OP_ACK     = 2;
  // 能力不满足要求时把缺少的条件告知候选者。
  static constexpr int OP_NAK     = 3;
  // 获胜者向本轮成员公布选举结果和共同能力。
  static constexpr int OP_VICTORY = 4;
  // 将选举阶段转成可读名称，未知操作会触发中止。
  static const char *get_opname(int o) {
    switch (o) {
    case OP_PROPOSE: return "propose";
    case OP_ACK: return "ack";
    case OP_NAK: return "nak";
    case OP_VICTORY: return "victory";
    default: ceph_abort(); return 0;
    }
  }

  // 随候选方的成员表携带集群标识。
  uuid_d fsid;
  // 选举阶段也决定接收方怎样解释共享数据。
  int32_t op;
  // 标识选举轮次，与所附 MonMap 自身的版本分开。
  epoch_t epoch;
  // 保存构造时的成员表快照，接收端可据此发现更新的成员视图。
  ceph::buffer::list monmap_bl;
  // 胜选通知用监视器的数字排名列出本轮成员。
  std::set<int32_t> quorum;
  // 胜选时公布成员共有的连接特性，拒绝时可填入必需特性。
  uint64_t quorum_features;
  // 投票时报告本机监视器特性，胜选时传递交集。
  mon_feature_t mon_features;
  // 提议和确认报告本机发行版，胜选通知给出成员中的最低发行版。
  ceph_release_t mon_release{ceph_release_t::unknown};
  // 提议可附连接跟踪状态，胜选附命令集，拒绝则附兼容性要求。
  ceph::buffer::list sharing_bl;
  // 单独传递供 Elector 合并的连接报告，避免与阶段专用数据混用。
  ceph::buffer::list scoring_bl;
  // 接收方检查双方选举策略是否一致，策略不同就跳过本次选举消息。
  uint8_t strategy;
  // 确认方提交本机元数据，候选者按来源排名归集。
  std::map<std::string,std::string> metadata;
  
  // 接收时先清零阶段和能力，旧格式未携带的特性保持为空。
  MMonElection() : Message{MSG_MON_ELECTION, HEAD_VERSION, COMPAT_VERSION},
    op(0), epoch(0),
    quorum_features(0),
    mon_features(0),
    strategy(0)
  { }

  // 发送时把选举轮次、策略和连接报告绑定到同一份成员视图。
  MMonElection(int o, epoch_t e, const bufferlist& bl, uint8_t s, MonMap *m)
    : Message{MSG_MON_ELECTION, HEAD_VERSION, COMPAT_VERSION},
      fsid(m->fsid), op(o), epoch(e),
      quorum_features(0),
      mon_features(0), scoring_bl(bl), strategy(s)
  {
    // encode using full feature set; we will reencode for dest later,
    // if necessary
    // 先保留完整成员信息，等确定目标连接后再选择兼容编码。
    m->encode(monmap_bl, CEPH_FEATURES_ALL);
  }
private:
  // 随消息引用释放所附成员表和选举报告。
  ~MMonElection() final {}

public:
  // 为各选举阶段提供统一的消息名称。
  std::string_view get_type_name() const override { return "election"; }
  // 显示集群、阶段和选举轮次，便于区分跨轮消息。
  void print(std::ostream& out) const override {
    out << "election(" << fsid << " " << get_opname(op)
	<< " rel " << (int)mon_release << " e" << epoch << ")";
  }

  // 按目标能力调整嵌套成员表，外层沿用选举协议字段顺序。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 已有表内容且目标特性集并非全集时才需要重编。
    if (monmap_bl.length() && (features != CEPH_FEATURES_ALL)) {
      // reencode old-format monmap
      MonMap t;
      // 先还原成员表，再清空旧字节，避免新旧编码拼接。
      t.decode(monmap_bl);
      monmap_bl.clear();
      t.encode(monmap_bl, features);
    }

    // 先传集群、操作和轮次，再传成员视图及法定人数信息。
    encode(fsid, payload);
    encode(op, payload);
    encode(epoch, payload);
    encode(monmap_bl, payload);
    encode(quorum, payload);
    encode(quorum_features, payload);
    // 两个废弃版本槽仍须占位，旧接收方才能找到共享数据。
    encode((version_t)0, payload);  // defunct
    encode((version_t)0, payload);  // defunct
    // 阶段专用数据之后依次追加各代协议引入的协商信息。
    encode(sharing_bl, payload);
    encode(mon_features, payload);
    encode(metadata, payload);
    encode(mon_release, payload);
    // 连接评分和策略配对发送，接收方可先判断策略是否一致。
    encode(scoring_bl, payload);
    encode(strategy, payload);
  }
  // 以消息头版本为界逐段恢复选举信息。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取出各版本共有的选举身份、成员表和连接能力。
    decode(fsid, p);
    decode(op, p);
    decode(epoch, p);
    decode(monmap_bl, p);
    decode(quorum, p);
    decode(quorum_features, p);
    {
      // 依次消费两个历史字段，只移动游标而不采用旧值。
      version_t v;  // defunct fields from old encoding
      decode(v, p);
      decode(v, p);
    }
    decode(sharing_bl, p);
    // 第六版起才有独立的监视器特性集合。
    if (header.version >= 6)
      decode(mon_features, p);
    // 第七版起才能从确认消息取得对端元数据。
    if (header.version >= 7)
      decode(metadata, p);
    // 第八版起直接使用发送方给出的发行版。
    if (header.version >= 8)
      decode(mon_release, p);
    else
      // 旧消息缺少发行版时根据已解出的监视器特性推断。
      mon_release = infer_ceph_release_from_mon_features(mon_features);
    // 第九版才同时携带连接报告和策略编号。
    if (header.version >= 9) {
      decode(scoring_bl, p);
      decode(strategy, p);
    } else {
      // 更早的发送端按经典选举策略参与，不能把初始零值当作策略。
      strategy = MonMap::election_strategy::CLASSIC;
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
