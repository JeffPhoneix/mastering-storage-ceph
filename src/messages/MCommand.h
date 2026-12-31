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

#ifndef CEPH_MCOMMAND_H
#define CEPH_MCOMMAND_H

#include <string>
#include <vector>

#include "msg/Message.h"

// 承载发往守护进程的命令，连接负责发送，调用方另按事务号等待执行结果。
class MCommand final : public Message {
public:
  // 发送方填写目标集群的标识，OSD 对命令权限的判断还依赖连接会话。
  uuid_d fsid;
  // 按调用方顺序保留命令文本片段，二进制输入放在 Message 的数据段。
  std::vector<std::string> cmd;

  // 解码器按命令消息类型创建空对象，随后从载荷填入参数。
  MCommand()
    : Message{MSG_COMMAND} {}
  // 只预填集群标识，Objecter 发送前另设命令、输入数据和事务号。
  MCommand(const uuid_d &f)
    : Message{MSG_COMMAND},
      fsid(f) { }

private:
  // 由消息引用计数控制销毁，异步命令队列可在分发返回后继续持有请求。
  ~MCommand() final {}

public:
  std::string_view get_type_name() const override { return "command"; }
  void print(std::ostream& o) const override {
    o << "command(tid " << get_tid() << ": ";
    for (unsigned i=0; i<cmd.size(); i++) {
      if (i) o << ' ';
      o << cmd[i];
    }
    o << ")";
  }
  
  // 载荷仅含集群标识与命令向量，重发所沿用的事务号位于消息头。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(fsid, payload);
    encode(cmd, payload);
  }
  // 恢复命令原文，留给接收端检查会话权限并解析命令。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(fsid, p);
    decode(cmd, p);
  }
};

#endif
