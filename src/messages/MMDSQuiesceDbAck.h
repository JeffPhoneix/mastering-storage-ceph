// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation. See file COPYING.
 * 
 */


#pragma once

#include "messages/MMDSOp.h"
#include "mds/QuiesceDbEncoding.h"

// 静默操作的参与方把本地状态差异发往领导者，本机就是领导者时可直接提交。
class MMDSQuiesceDbAck final : public MMDSOp {
protected:
  // 接收工厂仅建立消息外壳，确认内容稍后解到分发函数的局部对象。
  MMDSQuiesceDbAck() : MMDSOp{MSG_MDS_QUIESCE_DB_ACK} {}
  // 转发带来源的确认对象，发送路径可移入差异表以交给消息持有。
  MMDSQuiesceDbAck(auto&& _ack)
    : MMDSOp{MSG_MDS_QUIESCE_DB_ACK}
    , ack(std::forward<decltype(_ack)>(_ack))
    {}
  // 最后一个引用释放时销毁消息，已移交管理器的确认对象独立存活。
  ~MMDSQuiesceDbAck() final {}

public:
  std::string_view get_type_name() const override { return "mds_quiesce_db_ack"; }
  void print(std::ostream& o) const override {
    o << get_type_name();
  }

  // 将来源和带数据库版本的根路径状态差异一起发送。
  void encode_payload(uint64_t features) override
  {
    ::encode(ack, payload);
  }

  // 常规解码有意留空，避免先填充成员再向管理器复制一份。
  void decode_payload() override {
    // noop to prevent unnecessary overheads
  }

  // quiesce_dispatch 显式指定输出对象，解码异常由该分发函数捕获。
  void decode_payload_into(QuiesceDbPeerAck &_ack) const
  {
    // 每次从负载起点读取，不消耗消息持有的原始字节。
    auto p = payload.cbegin();
    // 有管理器时调用方将结果移入 submit_peer_ack，解码成功并不保证提交成功。
    ::decode(_ack, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 仅发送路径从此成员取值，接收路径使用外部提供的确认对象。
  QuiesceDbPeerAck ack;
};
