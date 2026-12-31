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


#ifndef CEPH_MPING_H
#define CEPH_MPING_H

#include "include/ceph_fs.h" // for CEPH_MSG_PING
#include "msg/Message.h"

// 监视器探测请求和回复共用消息类型，调用方可直接读写原始载荷。
class MPing final : public Message {
public:
  // 发起探测只需指定消息类型，无须填写业务字段。
  MPing() : Message{CEPH_MSG_PING} {}
private:
  // 探测消息由消息引用负责回收。
  ~MPing() final {}

public:
  // 接收时保留原始载荷，供探测方自行读取监视器返回的内容。
  void decode_payload() override { }
  // 监视器可先用 set_payload 装入应答，这里无需追加任何字段。
  void encode_payload(uint64_t features) override { }
  std::string_view get_type_name() const override { return "ping"; }
};

#endif
