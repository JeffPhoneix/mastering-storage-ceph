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


#ifndef CEPH_MGENERICMESSAGE_H
#define CEPH_MGENERICMESSAGE_H

#include "msg/Message.h"

// 为只有消息头的已知类型提供空载荷实现，公共解码器用它承接 CEPH_MSG_SHUTDOWN。
class MGenericMessage : public Message {
private:
  // 本地名称缓冲区随消息对象存活，不进入传输载荷。
  char tname[20];
  //long pcid;

 public:
  // 调用方直接指定消息类型，分派依据是头部类型号。
  MGenericMessage(int t=0) : Message{t} {
    snprintf(tname, sizeof(tname), "generic%d", get_type());
  }

  //void set_pcid(long pcid) { this->pcid = pcid; }
  //long get_pcid() { return pcid; }

  std::string_view get_type_name() const override { return tname; }

  // 此类没有需要从载荷恢复的业务字段。
  void decode_payload() override { }
  // 发送时无需根据连接特性补写任何内容。
  void encode_payload(uint64_t features) override { }
};

#endif
