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

#ifndef CEPH_MCOMMANDREPLY_H
#define CEPH_MCOMMANDREPLY_H

#include <string>
#include <string_view>

#include "include/errorcode32.h"
#include "msg/Message.h"
#include "MCommand.h"

// 命令执行或校验的业务应答，Objecter 先核对当前连接和在途事务再交付结果。
class MCommandReply final : public Message {
public:
  // 保存本机错误码，Objecter 遇到 -EAGAIN 会请求新映射并重发原命令。
  errorcode32_t r;
  // 携带与返回码配套的说明，命令输出字节另从消息数据段取得。
  std::string rs;
  
  // 按应答类型创建接收对象，错误码和说明由解码器补齐。
  MCommandReply()
    : Message{MSG_COMMAND_REPLY} {}
  // OSD 拒绝无会话或权限不足的命令时可直接从请求构造错误应答。
  MCommandReply(MCommand *m, int _r)
    : Message{MSG_COMMAND_REPLY}, r(_r) {
    // 只复制事务号，请求释放后应答仍能匹配在途命令。
    header.tid = m->get_tid();
  }
  // MDS now uses host errors, as defined in errno.cc, for current platform.
  // errorcode32_t is converting, internally, the error code from host to ceph, when encoding, and vice versa,
  // when decoding, resulting having LINUX codes on the wire, and HOST code on the receiver.
  // 只有结果和说明时直接复制文本，MDS 还需单独设置原请求的事务号。
  MCommandReply(int _r, std::string_view s)
    : Message{MSG_COMMAND_REPLY},
      r(_r), rs(s) { }
private:
  // 发送或接收方释放最后一个引用后，结果字符串随消息销毁。
  ~MCommandReply() final {}

public:
  std::string_view get_type_name() const override { return "command_reply"; }
  void print(std::ostream& o) const override {
    o << "command_reply(tid " << get_tid() << ": " << r << " " << rs << ")";
  }
  
  // 先由错误码包装类型转换为线上表示，再写入结果说明。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(r, payload);
    encode(rs, payload);
  }
  // 还原本机错误码和文本，Objecter 对无需重试的应答在会话写锁下移除命令并异步交付结果。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(r, p);
    decode(rs, p);
  }
};

#endif
