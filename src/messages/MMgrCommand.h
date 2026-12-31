// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>
#include <string>
#include <vector>

#include "msg/Message.h"

// 主 mgr 声明支持 Octopus 时，MgrClient 用此消息发送普通管理命令。
class MMgrCommand final : public Message {
public:
  // 普通命令传空集群标识，指定目标的 tell 请求另走 MCommand。
  uuid_d fsid;
  // 命令片段由 DaemonServer 按 JSON 解析，二进制输入另放在消息数据段。
  std::vector<std::string> cmd;

  // 接收端先按消息类型构造对象，再解码命令。
  MMgrCommand()
    : Message{MSG_MGR_COMMAND} {}
  // CommandOp 构造请求后还会填入命令、输入数据和用于匹配回复的事务号。
  MMgrCommand(const uuid_d &f)
    : Message{MSG_MGR_COMMAND},
      fsid(f) { }

private:
  // 由消息引用管理寿命，服务端命令上下文可持有请求直至答复。
  ~MMgrCommand() final {}

public:
  std::string_view get_type_name() const override { return "mgr_command"; }
  void print(std::ostream& o) const override {
    o << "mgr_command(tid " << get_tid() << ": ";
    for (unsigned i=0; i<cmd.size(); i++) {
      if (i) o << ' ';
      o << cmd[i];
    }
    o << ")";
  }

  // 只编码标识和命令向量，重连重发时事务号仍由消息头携带。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(fsid, payload);
    encode(cmd, payload);
  }
  // 恢复请求字段，后续 JSON 解析失败时由 DaemonServer 回复 -EINVAL。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取定长集群标识，再还原命令片段的原始顺序。
    decode(fsid, p);
    decode(cmd, p);
  }
};
