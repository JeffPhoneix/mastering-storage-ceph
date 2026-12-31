// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>
#include <string>
#include <string_view>

#include "include/errorcode32.h"
#include "msg/Message.h"
#include "MMgrCommand.h"

// MgrClient 在锁内按消息头事务号查找在途命令，已移除的事务会忽略迟到回复。
class MMgrCommandReply final : public Message {
public:
  // 以 32 位错误码携带执行结果，客户端将其传给完成回调。
  errorcode32_t r;
  // 文本说明交给调用方的字符串输出，二进制结果另取自数据段。
  std::string rs;

  // 接收端按回复类型创建待解码对象。
  MMgrCommandReply()
    : Message{MSG_MGR_COMMAND_REPLY} {}
  // 从请求借用事务号构造只带结果码的回复。
  MMgrCommandReply(MMgrCommand *m, int _r)
    : Message{MSG_MGR_COMMAND_REPLY}, r(_r) {
    // 复制编号后无需为匹配事务而保留请求指针。
    header.tid = m->get_tid();
  }
  // DaemonServer 走此重载，发送前另设原事务号并附上输出数据。
  MMgrCommandReply(int _r, std::string_view s)
    : Message{MSG_MGR_COMMAND_REPLY},
      r(_r), rs(s) { }
private:
  // 回复由消息引用计数回收。
  ~MMgrCommandReply() final {}

public:
  std::string_view get_type_name() const override { return "mgr_command_reply"; }
  void print(std::ostream& o) const override {
    o << "mgr_command_reply(tid " << get_tid() << ": " << r << " " << rs << ")";
  }

  // 结果码和文本按固定顺序写入，事务号单独保留在消息头。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(r, payload);
    encode(rs, payload);
  }
  // 解出结果后，MgrClient 先交付输出，再调用完成回调并移除事务。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 文本即使为空也要读取，命令成败由前面的结果码表达。
    decode(r, p);
    decode(rs, p);
  }
};
