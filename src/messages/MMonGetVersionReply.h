// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MMONGETVERSIONREPLY_H
#define CEPH_MMONGETVERSIONREPLY_H

#include "msg/Message.h"

#include "include/types.h"

/*
 * This message is sent from the monitors to clients in response to a
 * MMonGetVersion. The latest version of the requested thing is sent
 * back.
 */
// Monitor 在目标服务可读后返回已提交范围，客户端据此判断本地图是否落后。
class MMonGetVersionReply final : public Message {
private:
  // 第二版在最新版本之后追加最早保留的版本。
  static constexpr int HEAD_VERSION = 2;

public:
  // 回复使用独立消息类型，句柄和事务号由监视器从请求复制。
  MMonGetVersionReply() : Message{CEPH_MSG_MON_GET_VERSION_REPLY, HEAD_VERSION} { }

  // 标识版本查询回复，正文无需重复映射名称。
  std::string_view get_type_name() const override {
    return "mon_get_version_reply";
  }

  // 显示句柄和最新版本，便于与发送端的查询对应。
  void print(std::ostream& o) const override {
    o << "mon_get_version_reply(handle=" << handle << " version=" << version << ")";
  }

  // 保留旧版的句柄和最新版本前缀，再追加历史下界。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 回显句柄后先写最新提交版本，再写最早保留版本。
    encode(handle, payload);
    encode(version, payload);
    encode(oldest_version, payload);
  }

  // 兼容只有最新版本的旧应答。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复关联键和所有版本都提供的查询结果。
    decode(handle, p);
    decode(version, p);
    // 第一版到此结束，缺失的历史下界保持初始零值。
    if (header.version >= 2)
      decode(oldest_version, p);
  }

  // MonClient 在 monc_lock 下按句柄移除待完成项再投递回调，找不到则忽略。
  ceph_tid_t handle = 0;
  // 目标服务的最后已提交版本，不包含正在准备的变更。
  version_t version = 0;
  // 服务仍保留的最早提交版本，零值也可能表示旧协议未提供此项。
  version_t oldest_version = 0;

private:
  // 回调接收版本值，消息引用可在投递后释放。
  ~MMonGetVersionReply() final {}
};

#endif
