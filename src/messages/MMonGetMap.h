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

#ifndef CEPH_MMONGETMAP_H
#define CEPH_MMONGETMAP_H

#include "msg/Message.h"

#include "include/types.h"

// 一次性索取最新 MonMap，Monitor 直接向请求连接回送 MMonMap。
class MMonGetMap final : public Message {
public:
  // 消息类型已完整表达取图请求，无需登记订阅起点。
  MMonGetMap() : Message{CEPH_MSG_MON_GET_MAP} { }
private:
  // 监视器用原连接另发成员表，回复无需持有空请求。
  ~MMonGetMap() final {}

public:
  // 用独立名称区分取图请求和携带成员表的回复。
  std::string_view get_type_name() const override { return "mon_getmap"; }
  
  // 无需指定版本，发送端不写任何正文。
  void encode_payload(uint64_t features) override { }
  // 接收方从连接取得回复目标，没有请求参数需要解码。
  void decode_payload() override { }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
