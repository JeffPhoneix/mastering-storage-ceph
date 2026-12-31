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

#ifndef CEPH_MMONSUBSCRIBEACK_H
#define CEPH_MMONSUBSCRIBEACK_H

#include "msg/Message.h"

// 存在获准的持续订阅且对端不支持有状态订阅时，Monitor 才发送续订确认。
class MMonSubscribeAck final : public Message {
public:
  // 单位为秒，MonSub 有在途续订时从发送时刻起算半个间隔安排下次续订。
  __u32 interval;
  // 标明应答集群，MonClient 的续订计时只使用间隔。
  uuid_d fsid;
  
  // 收包前将间隔置零，等待载荷提供计时参数。
  MMonSubscribeAck() : Message{CEPH_MSG_MON_SUBSCRIBE_ACK},
		       interval(0) {
  }
  // 监视器复制本集群标识及配置的订阅间隔。
  MMonSubscribeAck(uuid_d& f, int i) : Message{CEPH_MSG_MON_SUBSCRIBE_ACK},
				       interval(i), fsid(f) { }
private:
  // MonClient 更新续订计时后释放所持消息引用。
  ~MMonSubscribeAck() final {}

public:
  // 标识订阅计时应答，不代表某一版映射已送达。
  std::string_view get_type_name() const override { return "mon_subscribe_ack"; }
  // 以秒展示完整间隔，客户端另行计算续订时刻。
  void print(std::ostream& o) const override {
    o << "mon_subscribe_ack(" << interval << "s)";
  }

  // 按协议顺序读取续订参数和集群身份。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取计时所需的秒数，再读固定的集群标识。
    decode(interval, p);
    decode(fsid, p);
  }
  // 应答只编码公共续订信息，不附各主题的处理结果。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 间隔排在集群标识之前，与成员的构造顺序无关。
    encode(interval, payload);
    encode(fsid, payload);
  }
private:
  // 允许消息工厂创建收包所需的空应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
