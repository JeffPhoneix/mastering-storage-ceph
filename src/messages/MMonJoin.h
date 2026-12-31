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

#ifndef CEPH_MMONJOIN_H
#define CEPH_MMONJOIN_H

#include "messages/PaxosServiceMessage.h"

// 监视器向现有成员请求加入或修正 MonMap，是否更新取决于权限和待提交表。
class MMonJoin final : public PaxosServiceMessage {
public:
  // 第三版加入位置和覆盖标志。
  static constexpr int HEAD_VERSION = 3;
  // 第二版的地址向量是当前解码支持的最低格式。
  static constexpr int COMPAT_VERSION = 2;

  // 请求携带发起方所用 MonMap 的集群标识。
  uuid_d fsid;
  // 成员名用于查找已有条目，避免重复添加同名监视器。
  std::string name;
  // 公开地址还用于查找旧成员，重建条目时可沿用该地址关联的位置。
  entity_addrvec_t addrs;
  /* The location members are for stretch mode. crush_loc is the location
   * (generally just a "datacenter=<foo>" statement) of the monitor. The
   * force_loc is whether the mon cluster should replace a previously-known
   * location. Generally the monitor will force an update if it's given a
   * location from the CLI on boot-up, and then never force again (so that it
   * can be moved/updated via the ceph tool from elsewhere). */
  // 按层级名保存位置，拉伸模式下请求和已有地址都缺少位置会被拒绝。
  std::map<std::string,std::string> crush_loc;
  // 默认保留同地址的已有位置，强制更新时改用本次提供的位置。
  bool force_loc{false};

  // 接收时先使用空位置和不覆盖的默认值。
  MMonJoin() : PaxosServiceMessage{MSG_MON_JOIN, 0, HEAD_VERSION, COMPAT_VERSION} {}
  // 仅声明名字与地址时不主动替换已有位置。
  MMonJoin(uuid_d &f, std::string n, const entity_addrvec_t& av)
    : PaxosServiceMessage{MSG_MON_JOIN, 0, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), name(n), addrs(av)
  { }
  // 启动方可同时提交位置，并指定是否覆盖旧值。
  MMonJoin(uuid_d &f, std::string n, const entity_addrvec_t& av,
	   const std::map<std::string,std::string>& cloc, bool force)
    : PaxosServiceMessage{MSG_MON_JOIN, 0, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), name(n), addrs(av), crush_loc(cloc), force_loc(force)
  { }
  
private:
  // 待提交表持有自己的成员信息，不依赖加入消息的寿命。
  ~MMonJoin() final {}

public:
  // 标识加入请求，实际成员变更通过 MonMap 发布。
  std::string_view get_type_name() const override { return "mon_join"; }
  // 展示拟加入的名字、地址和位置，供核对成员身份。
  void print(std::ostream& o) const override {
    o << "mon_join(" << name << " " << addrs << " " << crush_loc << ")";
  }

  // 按支持多地址的协议发送成员身份和位置策略。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 公共服务头后先写集群与成员名。
    paxos_encode();
    encode(fsid, payload);
    encode(name, payload);
    // 编码前断言连接支持 Nautilus 特性，此处没有单地址降级路径。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 明确写回当前布局和接收端所需的最低版本。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 地址表示受连接特性约束，位置与覆盖标志随后成对写入。
    encode(addrs, payload, features);
    encode(crush_loc, payload);
    encode(force_loc, payload);
  }
  // 按消息版本区分只有地址和同时声明位置的请求。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取服务头与成员身份，再进入地址格式检查。
    paxos_decode(p);
    decode(fsid, p);
    decode(name, p);
    // 断言排除第一版，后续直接按地址向量解码。
    assert(header.version > 1);
    decode(addrs, p);
    // 第二版没有这两个字段，保持空位置和默认不覆盖。
    if (header.version >= 3) {
      decode(crush_loc, p);
      decode(force_loc, p);
    }
  }
};

#endif
