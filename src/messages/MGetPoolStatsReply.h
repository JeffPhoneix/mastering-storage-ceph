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


#ifndef CEPH_MGETPOOLSTATSREPLY_H
#define CEPH_MGETPOOLSTATSREPLY_H

#include "osd/osd_types.h" // for pool_stat_t

// 监视器按请求编号返回能查到的统计，Objecter 只为仍在等待的操作安排完成回调。
class MGetPoolStatsReply final : public PaxosServiceMessage {
  // 第 2 版在统计表之后增加按池统计标志。
  static constexpr int HEAD_VERSION = 2;
  // 第 1 版接收方仍可读取前面的统计表。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 服务端回显通过校验的集群标识。
  uuid_d fsid;
  // 键为请求中的池名，名称不存在或尚无统计时不插入该项。
  boost::container::flat_map<std::string, pool_stat_t> pool_stats;
  // 摘要中上报按池统计的 OSD 数等于 OSD 总数时置真，与返回的池数无关。
  bool per_pool = false;

  // 接收时先使用默认服务版本和当前支持的消息格式。
  MGetPoolStatsReply() : PaxosServiceMessage{MSG_GETPOOLSTATSREPLY, 0,
					     HEAD_VERSION, COMPAT_VERSION} {}
  // 用服务最近提交的版本构造回复，供 Objecter 推进已见版本。
  MGetPoolStatsReply(uuid_d& f, ceph_tid_t t, version_t v) :
    PaxosServiceMessage{MSG_GETPOOLSTATSREPLY, v,
			HEAD_VERSION, COMPAT_VERSION},
    fsid(f) {
    // 沿用原请求的事务号，取消后迟到的回复找不到在途操作。
    set_tid(t);
  }

private:
  ~MGetPoolStatsReply() final {}

public:
  std::string_view get_type_name() const override { return "getpoolstats"; }
  void print(std::ostream& out) const override {
    out << "getpoolstatsreply(" << get_tid();
    if (per_pool)
      out << " per_pool";
    out << " v" << version <<  ")";
  }

  // 依次封装服务前缀、集群标识、统计表和统计口径。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 公共前缀携带统计服务版本，与消息头的格式版本分开。
    paxos_encode();
    encode(fsid, payload);
    // 池统计结构按连接特性编码，末尾附上整份回复共用的标志。
    encode(pool_stats, payload, features);
    encode(per_pool, payload);
  }
  // 解码后由 Objecter 在写锁内查找操作，再把结果移交异步回调。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取服务版本和集群标识，随后恢复按名称索引的统计。
    paxos_decode(p);
    decode(fsid, p);
    decode(pool_stats, p);
    // 只有第 2 版及以后才有尾部标志，旧载荷在统计表处结束。
    if (header.version >= 2) {
      decode(per_pool, p);
    } else {
      // 旧版无法表明所有 OSD 都上报了按池统计，按假值交给调用方。
      per_pool = false;
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
