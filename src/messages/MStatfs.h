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


#ifndef CEPH_MSTATFS_H
#define CEPH_MSTATFS_H

#include <optional>
#include <sys/statvfs.h>    /* or <sys/statfs.h> */

#include "include/ceph_fs.h" // for CEPH_MSG_STATFS
#include "messages/PaxosServiceMessage.h"

// Objecter 携带最近见过的统计版本向监视器查询容量与对象数。
class MStatfs final : public PaxosServiceMessage {
private:
  // 第二版在集群标识后追加可选的池编号。
  static constexpr int HEAD_VERSION = 2;
  // 第一版仅支持全局查询，接收端仍可解析它。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 监视器检查集群标识，不匹配时忽略请求。
  uuid_d fsid;
  // 空值请求全局统计，指定的池若已删除，监视器不会返回统计应答。
  std::optional<int64_t> data_pool;

  // 接收路径先建立没有池过滤条件的空请求。
  MStatfs() : PaxosServiceMessage{CEPH_MSG_STATFS, 0, HEAD_VERSION, COMPAT_VERSION} {}
  // 发送时分别记录统计服务版本、集群标识和可选的池范围。
  MStatfs(const uuid_d& f, ceph_tid_t t, std::optional<int64_t> _data_pool,
	  version_t v)
    : PaxosServiceMessage{CEPH_MSG_STATFS, v, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), data_pool(_data_pool) {
    // Objecter 用此事务号在在途统计查询中匹配应答。
    set_tid(t);
  }

private:
  // 由消息引用管理请求的存活期。
  ~MStatfs() final {}

public:
  std::string_view get_type_name() const override { return "statfs"; }
  void print(std::ostream& out) const override {
    out << "statfs(" << get_tid() << " pool "
        << (data_pool ? *data_pool : -1) << " v" << version << ")";
  }

  // 按第二版布局写入服务进度、集群和查询范围。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 公共前缀让服务在统计版本尚未追上时等到可读再处理。
    paxos_encode();
    // 集群标识始终存在，池编号则连同是否有值的标志编码。
    encode(fsid, payload);
    encode(data_pool, payload);
  }
  // 先读两版共有的字段，再决定是否有池选择条件。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 消费服务前缀后才能按固定位置读集群标识。
    paxos_decode(p);
    decode(fsid, p);
    // 只有第二版及以上才从载荷读取可选池编号。
    if (header.version >= 2) {
      decode(data_pool, p);
    } else {
      // 旧请求显式恢复为全局范围，不能用池编号零代替空值。
      data_pool = std::optional<int64_t> ();
    }
  }
private:
  // 消息工厂可按收发方向构造统计请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
