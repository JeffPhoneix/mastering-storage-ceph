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

#ifndef CEPH_MAUTH_H
#define CEPH_MAUTH_H

#include <string_view>

#include "include/encoding.h"

#include "msg/Message.h"
#include "msg/MessageRef.h"
#include "messages/PaxosServiceMessage.h"

// MonConnection 在非 msgr2 连接上用此消息发起协商，后续认证和票据续领也沿用此格式。
class MAuth final : public PaxosServiceMessage {
public:
  // 会话尚无认证处理器时，零表示请 Monitor 选择协议，直接指定协议会得到 -EINVAL。
  __u32 protocol;
  // 首包依次携带结构版本、支持的协议列表、实体名和已有全局 ID，后续内容由选定协议生成。
  ceph::buffer::list auth_payload;
  // 客户端已知的监视器映射版本，服务端在本轮完成认证且该值落后时补发最新映射。
  epoch_t monmap_epoch;

  /* if protocol == 0, then auth_payload is a set<__u32> listing protocols the client supports */

  // 服务版本从零开始，默认按协商首包初始化，未显式填写的映射版本也为零。
  MAuth() : PaxosServiceMessage{CEPH_MSG_AUTH, 0}, protocol(0), monmap_epoch(0) { }
private:
  // 由消息引用计数管理销毁，发送方交出消息后无需自行释放。
  ~MAuth() final {}

public:
  std::string_view get_type_name() const override { return "auth"; }
  void print(std::ostream& out) const override {
    out << "auth(proto " << protocol << " " << auth_payload.length() << " bytes"
	<< " epoch " << monmap_epoch << ")";
  }

  // 只拆出请求的外层字段，认证数据留给 AuthMonitor 按当前会话阶段解释。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读服务版本和保留的旧会话字段，使游标对准认证协议号。
    paxos_decode(p);
    // AuthMonitor 结合协议号和会话中已有的处理器判断是否需要协商。
    decode(protocol, p);
    // 按长度取出整段认证数据，首包内部字段解码失败由 prep_auth 回复 -EINVAL。
    decode(auth_payload, p);
    // 只要还有字节就必须读出完整版本，字段被截断时由消息层接收解码异常。
    if (!p.end())
      decode(monmap_epoch, p);
    else
      // 兼容恰好在认证数据后结束的旧请求，按客户端未报告映射版本处理。
      monmap_epoch = 0;
  }
  // 各认证协议共用同一外层布局，连接特性不改变这里的字段顺序。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 与接收端的 paxos_decode 配对，认证字段紧跟公共前缀。
    paxos_encode();
    // 首包写零，继续应答或续领票据时写入当前处理器的协议号。
    encode(protocol, payload);
    // 连同长度写入已构造的认证数据，使接收端能定位其后的映射版本。
    encode(auth_payload, payload);
    // 映射版本固定追加在末尾，即使调用方保留默认零值也会写出。
    encode(monmap_epoch, payload);
  }
  // 返回消息内认证数据的可写引用，引用的有效期受消息生命周期限制。
  ceph::buffer::list& get_auth_payload() { return auth_payload; }
};

#endif
