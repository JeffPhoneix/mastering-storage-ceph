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

#ifndef CEPH_MLOG_H
#define CEPH_MLOG_H

#include "common/LogEntry.h"
#include "messages/PaxosServiceMessage.h"

#include <deque>

// 同一消息既用于客户端批量上报集群日志，也用于监视器向日志订阅者推送条目。
class MLog final : public PaxosServiceMessage {
public:
  // 上报的集群标识必须与监视器一致，否则准备阶段不提交也不回信。
  uuid_d fsid;
  // 上报批次保留发送顺序，提交回调取末条的序号构造累计确认。
  std::deque<LogEntry> entries;

  // 接收对象先用零初始化服务版本，再由解码填入。
  MLog() : PaxosServiceMessage{MSG_LOG, 0} {}
  // 接管 LogClient 从原队列复制出的批次，原队列仍保留待确认条目。
  MLog(const uuid_d& f, std::deque<LogEntry>&& e)
    : PaxosServiceMessage{MSG_LOG, 0}, fsid(f), entries{std::move(e)} { }
  // 监视器先用集群标识创建空批次，再按订阅级别和版本填充条目。
  MLog(const uuid_d& f) : PaxosServiceMessage(MSG_LOG, 0), fsid(f) { }
private:
  ~MLog() final {}

public:
  std::string_view get_type_name() const override { return "log"; }
  void print(std::ostream& out) const override {
    out << "log(";
    if (entries.size())
      out << entries.size() << " entries from seq " << entries.front().seq
	  << " at " << entries.front().stamp;
    out << ")";
  }

  // 日志批次沿用监视器服务消息的公共前缀。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务版本和旧会话占位字段，随后标识所属集群。
    paxos_encode();
    encode(fsid, payload);
    // 把连接特性传给条目编码器，同时保留批次内的先后顺序。
    encode(entries, payload, features);
  }
  // 恢复日志批次，上报路径的权限检查和去重在 LogMonitor 中进行。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先消费服务前缀，再读取集群标识和有序条目。
    paxos_decode(p);
    decode(fsid, p);
    // 只有包含新条目的上报才进入准备阶段，全部重复时监视器不回信。
    decode(entries, p);
  }
};

#endif
