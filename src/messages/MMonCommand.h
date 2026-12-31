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

#ifndef CEPH_MMONCOMMAND_H
#define CEPH_MMONCOMMAND_H

#include "messages/PaxosServiceMessage.h"
#include "common/cmdparse.h" // for cmdmap_from_json()
#include "include/container_ios.h"

#include <vector>
#include <string>
#include <sstream>

using ceph::common::cmdmap_from_json;
using ceph::common::cmd_getval;

// MonClient 用此消息提交命令，Monitor 校验集群和会话后再按命令前缀分派。
class MMonCommand final : public PaxosServiceMessage {
public:
  // weird note: prior to octopus, MgrClient would leave fsid blank when
  // sending commands to the mgr.  Starting with octopus, this is either
  // populated with a valid fsid (tell command) or an MMgrCommand is sent
  // instead.
  // 普通监视器命令必须匹配本地 MonMap 的集群标识，否则回送 -EPERM。
  uuid_d fsid;
  // 按原顺序保留组成命令的 JSON 字符串，二进制输入另放在消息数据段。
  std::vector<std::string> cmd;

  // 接收时先建立服务版本为零的消息，再从载荷恢复请求。
  MMonCommand() : PaxosServiceMessage{MSG_MON_COMMAND, 0} {}
  // 发送端从当前 MonMap 取得目标集群标识，随后填入命令和事务号。
  MMonCommand(const uuid_d &f)
    : PaxosServiceMessage{MSG_MON_COMMAND, 0},
      fsid(f)
  { }

  // 复制命令时重建服务头，只显式继承本次调用需要的上下文。
  MMonCommand(const MMonCommand &other)
    : PaxosServiceMessage(MSG_MON_COMMAND, 0),
      fsid(other.fsid),
      cmd(other.cmd) {
    // 保留事务号，使副本的应答仍能找到原来的在途命令。
    set_tid(other.get_tid());
    // 连同命令参数之外的输入一起传递，避免副本丢失上传内容。
    set_data(other.get_data());
  }

  // 最后一个消息引用释放时一并销毁命令字符串。
  ~MMonCommand() final {}

public:
  // 请求和应答共用此名称，分派依赖消息头中的类型编号。
  std::string_view get_type_name() const override { return "mon_command"; }
  // 按命令前缀选择可显示的参数，不改写待发送的命令。
  void print(std::ostream& o) const override {
    cmdmap_t cmdmap;
    std::ostringstream ss;
    std::string prefix;
    // 这里仅尝试解析以提取前缀，解析结果不作为执行许可。
    cmdmap_from_json(cmd, &cmdmap, ss);
    cmd_getval(cmdmap, "prefix", prefix);
    // Some config values contain sensitive data, so don't log them
    o << "mon_command(";
    // 配置写入只显示配置项名称，省略所设置的值。
    if (prefix == "config set") {
      std::string name;
      cmd_getval(cmdmap, "name", name);
      o << "[{prefix=" << prefix << ", name=" << name << "}]";
    // 键值库写入使用 key 标识目标，不能沿用上面的 name。
    } else if (prefix == "config-key set") {
      std::string key;
      cmd_getval(cmdmap, "key", key);
      o << "[{prefix=" << prefix << ", key=" << key << "}]";
    } else {
      // 其余前缀按序输出全部原始片段，未识别的输入也会落在这里。
      for (unsigned i=0; i<cmd.size(); i++) {
        if (i) o << ' ';
        o << cmd[i];
      }
    }
    o << " v " << version << ")";
  }

  // 命令正文紧跟在服务公共字段之后，事务号由消息头承载。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务版本和两个保留的旧会话字段。
    paxos_encode();
    // 将目标集群与命令一起传给接收方校验。
    encode(fsid, payload);
    encode(cmd, payload);
  }
  // 还原请求后交由 Monitor 校验，需要修改 OSDMap 的命令才会走相应更新路径。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 跨过服务头后才到集群标识和 JSON 字符串列表。
    paxos_decode(p);
    decode(fsid, p);
    decode(cmd, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
