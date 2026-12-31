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


#ifndef CEPH_MMONPROBE_H
#define CEPH_MMONPROBE_H

#include "include/ceph_features.h"
#include "common/ceph_releases.h"
#include "msg/Message.h"
#include "mon/MonMap.h"

// 监视器启动时探测其他成员，结合成员表和日志范围决定同步、选举或申请加入。
class MMonProbe final : public Message {
public:
  // 第八版显式携带领导者排名。
  static constexpr int HEAD_VERSION = 8;
  // 第五版提供成员视图和日志边界等公共字段。
  static constexpr int COMPAT_VERSION = 5;

  // 探测协议保留旧操作编号，当前 Monitor 只分派探测、回复和能力不足通知。
  enum {
    // 询问对端的成员视图和提交进度。
    OP_PROBE = 1,
    // 正常回复给出法定人数集合、成员表及日志范围。
    OP_REPLY = 2,
    // 保留旧拉取操作的编号，当前探测分派没有对应分支。
    OP_SLURP = 3,
    // 旧协议单独标记对最新值的拉取。
    OP_SLURP_LATEST = 4,
    // 旧数据传输编号仍可由名称函数识别。
    OP_DATA = 5,
    // 连接特性不足或已知发行版过低时返回此操作。
    OP_MISSING_FEATURES = 6,
  };

  // 将当前和历史操作映射为名称，未定义的编号触发中止。
  static const char *get_opname(int o) {
    switch (o) {
    case OP_PROBE: return "probe";
    case OP_REPLY: return "reply";
    case OP_SLURP: return "slurp";
    case OP_SLURP_LATEST: return "slurp_latest";
    case OP_DATA: return "data";
    case OP_MISSING_FEATURES: return "missing_features";
    default: ceph_abort(); return 0;
    }
  }
  
  // Monitor 首先比对集群标识，异集群探测直接丢弃。
  uuid_d fsid;
  // 操作码决定接收端应应答探测还是评估对端状态。
  int32_t op = 0;
  // 对端声明的成员名可用于补齐初始成员表中的占位名称。
  std::string name;
  // 非空时说明对端报告了现有法定人数集合，成员按数字排名记录。
  std::set<int32_t> quorum;
  // 需要加入时向此排名发送 MMonJoin，负一表示尚未获知领导者。
  int leader = -1;
  // 回复携带成员表快照，符合采纳条件的新表会触发重新引导。
  ceph::buffer::list monmap_bl;
  // 对端仍保留的首个提交版本，落后到无法衔接时可能需要全量同步。
  version_t paxos_first_version = 0;
  // 对端最新提交版本，用来检查同步下限与允许的落后幅度。
  version_t paxos_last_version = 0;
  // 记录是否曾加入过法定人数集合，帮助判断能否采纳对端成员表。
  bool has_ever_joined = 0;
  // 协议为所需连接特性预留的位掩码，零值不能证明能力检查已通过。
  uint64_t required_features = 0;
  // 正常探测声明本机发行版，能力不足通知可携带所需的最低发行版。
  ceph_release_t mon_release{ceph_release_t::unknown};

  // 接收端先按未知领导者和未知发行版初始化。
  MMonProbe()
    : Message{MSG_MON_PROBE, HEAD_VERSION, COMPAT_VERSION} {}
  // 构造时确定集群、操作和成员身份，回复方再补充成员及日志状态。
  MMonProbe(const uuid_d& f, int o, const std::string& n, bool hej, ceph_release_t mr)
    : Message{MSG_MON_PROBE, HEAD_VERSION, COMPAT_VERSION},
      fsid(f),
      op(o),
      name(n),
      paxos_first_version(0),
      paxos_last_version(0),
      has_ever_joined(hej),
      required_features(0),
      mon_release{mr} {}
private:
  // 处理结束后随消息释放探测时的成员表快照。
  ~MMonProbe() final {}

public:
  // 各探测操作使用统一消息名。
  std::string_view get_type_name() const override { return "mon_probe"; }
  // 按操作与字段是否可用展示对端状态。
  void print(std::ostream& out) const override {
    out << "mon_probe(" << get_opname(op) << " " << fsid << " name " << name;
    // 没有已知法定人数集合时省略成员列表。
    if (quorum.size())
      out << " quorum " << quorum;
    out << " leader " << leader;
    // 只有普通回复才在摘要中展示日志保留范围。
    if (op == OP_REPLY) {
      out << " paxos("
	<< " fc " << paxos_first_version
	<< " lc " << paxos_last_version
	<< " )";
    }
    // 从未加入过的成员单独标记，区别于暂时离开法定人数集合的成员。
    if (!has_ever_joined)
      out << " new";
    // 仅在掩码非零时列出所需特性。
    if (required_features)
      out << " required_features " << required_features;
    // 旧消息无法给出发行版时省略该项。
    if (mon_release != ceph_release_t::unknown)
      out << " mon_release " << mon_release;
    out << ")";
  }

  // 先适配可能附带的成员表，再封装探测状态。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 只有带表且目标缺少成员表编码或新地址特性时才转换格式。
    if (monmap_bl.length() &&
	((features & CEPH_FEATURE_MONENC) == 0 ||
	 (features & CEPH_FEATURE_MSG_ADDR2) == 0)) {
      // reencode old-format monmap
      MonMap t;
      // 先解出完整对象，再清空旧内容并按目标连接能力重编。
      t.decode(monmap_bl);
      monmap_bl.clear();
      t.encode(monmap_bl, features);
    }

    // 先传集群身份与探测方向，再传对端识别成员所需的视图。
    encode(fsid, payload);
    encode(op, payload);
    encode(name, payload);
    encode(quorum, payload);
    encode(monmap_bl, payload);
    // 加入历史与两个提交边界供对端决定是否重新引导或同步。
    encode(has_ever_joined, payload);
    encode(paxos_first_version, payload);
    encode(paxos_last_version, payload);
    // 按版本演进顺序追加特性要求、发行版和领导者排名。
    encode(required_features, payload);
    encode(mon_release, payload);
    encode(leader, payload);
  }
  // 从第五版公共前缀开始解析，再按发送端版本恢复可选信息。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 取出集群、操作和成员名供探测分派检查。
    decode(fsid, p);
    decode(op, p);
    decode(name, p);
    // 恢复法定人数集合与成员表，保留加入历史供后续比较。
    decode(quorum, p);
    decode(monmap_bl, p);
    decode(has_ever_joined, p);
    // 两个版本号界定对端的 Paxos 历史，不代表 MonMap 版本。
    decode(paxos_first_version, p);
    decode(paxos_last_version, p);
    // 第六版起才有特性掩码，旧版按未提供处理。
    if (header.version >= 6)
      decode(required_features, p);
    else
      required_features = 0;
    // 第七版起可读取发行版，否则保留未知状态。
    if (header.version >= 7)
      decode(mon_release, p);
    else
      mon_release = ceph_release_t::unknown;
    // 第八版直接使用对端声明的领导者。
    if (header.version >= 8) {
      decode(leader, p);
    // 旧版只有在集合非空时才取最小排名推断领导者，否则保留负一。
    } else if (quorum.size()) {
      leader = *quorum.begin();
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
