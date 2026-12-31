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

#ifndef CEPH_MMONCOMMANDACK_H
#define CEPH_MMONCOMMANDACK_H

#include "common/cmdparse.h" // for cmdmap_from_json()
#include "include/errorcode32.h"
#include "messages/PaxosServiceMessage.h"
#include "include/container_ios.h"

#include <sstream>
#include <string>
#include <vector>

using ceph::common::cmdmap_from_json;
using ceph::common::cmd_getval;

// Monitor 用此消息返回命令执行结果，MonClient 按事务号完成在途请求。
class MMonCommandAck final : public PaxosServiceMessage {
public:
  // 回显原命令供识别，客户端按事务号匹配，零号应答兼容地取首个在途项。
  std::vector<std::string> cmd;
  // MonClient 把负返回码转成监视器错误，非负值按成功回调。
  errorcode32_t r;
  // 文本说明随返回码交给调用者，大块结果另从数据段移交。
  std::string rs;

  // 接收端先创建空应答，服务版本随公共字段解出。
  MMonCommandAck() : PaxosServiceMessage{MSG_MON_COMMAND_ACK, 0} {}
  // 回复方传入本次结果对应的服务版本，拒绝请求时也可填零。
  MMonCommandAck(const std::vector<std::string>& c, int _r, auto&& s, version_t v) :
    PaxosServiceMessage{MSG_MON_COMMAND_ACK, v},
    // 复制请求参数并转发文本说明，使应答独立持有结果。
    cmd(c), r(_r), rs(std::forward<decltype(s)>(s)) { }
private:
  // 客户端移走数据段后释放应答引用，回调无需再访问消息。
  ~MMonCommandAck() final {}

public:
  // 名称与请求相同，消息编号才区分应答方向。
  std::string_view get_type_name() const override { return "mon_command"; }
  // 输出回显命令时对两种配置写入隐藏参数值。
  void print(std::ostream& o) const override {
    cmdmap_t cmdmap;
    std::ostringstream ss;
    std::string prefix;
    // 从回显的 JSON 中提取前缀，决定是否限制输出字段。
    cmdmap_from_json(cmd, &cmdmap, ss);
    cmd_getval(cmdmap, "prefix", prefix);
    // Some config values contain sensitive data, so don't log them
    o << "mon_command_ack(";
    // 配置项写入仅保留名称，结果说明仍会输出。
    if (prefix == "config set") {
      std::string name;
      cmd_getval(cmdmap, "name", name);
      o << "[{prefix=" << prefix
        << ", name=" << name << "}]"
        << "=" << r << " " << rs << " v" << version << ")";
    // 配置键写入仅保留键名，省略原值。
    } else if (prefix == "config-key set") {
      std::string key;
      cmd_getval(cmdmap, "key", key);
      o << "[{prefix=" << prefix << ", key=" << key << "}]"
        << "=" << r << " " << rs << " v" << version << ")";
    } else {
      // 未命中上述前缀时直接显示回显的命令列表。
      o << cmd;
    }
    // 公共尾部无条件输出，因此上面两个配置分支会重复显示结果。
    o << "=" << r << " " << rs << " v" << version << ")";
  }
  
  // 按服务头、结果和原命令的顺序封装应答。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 这里写入调用方提供的版本，原请求事务号由 reply_command 另行设置。
    paxos_encode();
    // 先传返回码和说明，最后附上原命令。
    encode(r, payload);
    encode(rs, payload);
    encode(cmd, payload);
  }
  // 解出结果供 MonClient 投递完成回调，迟到且找不到请求的应答会被释放。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 恢复服务版本后再按发送顺序读取结果和回显参数。
    paxos_decode(p);
    decode(r, p);
    decode(rs, p);
    decode(cmd, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
