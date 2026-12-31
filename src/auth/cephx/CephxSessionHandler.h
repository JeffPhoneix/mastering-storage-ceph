// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "auth/AuthSessionHandler.h"
#include "auth/Auth.h"
#include "include/common_fwd.h"

// 收发双方借用消息对象读取头尾，只有发送端会改写消息尾。
class Message;

// ProtocolV1 用这个处理器校验会话内的消息，具体操作的访问权限由上层判断。
class CephxSessionHandler  : public AuthSessionHandler {
  // 借用连接所属的上下文，供配置读取和密钥操作使用。
  CephContext *cct;
  // 固定记录 CephX 协议号，便于在验签失败时辨认认证方式。
  int protocol;
  // 按值保存认证阶段取得的会话密钥，收发消息共用这份密钥。
  CryptoKey key;                // per mon authentication
  // 保存建连时协商的特性位，决定签名格式和接收端是否需要验签。
  uint64_t features;

  // 收发共用同一计算规则，只有返回零时才能读取 psig 指向的结果。
  int _calc_signature(Message *m, uint64_t *psig);

public:
  // 工厂确认 CephX 会话密钥类型非空后，将密钥和本次连接的特性绑定到一起。
  CephxSessionHandler(CephContext *cct,
		      const CryptoKey& session_key,
		      const uint64_t features)
    : cct(cct),
      protocol(CEPH_AUTH_CEPHX),
      key(session_key),
      features(features) {
  }
  // ProtocolV1 重置会话时释放处理器，密钥成员随之析构。
  ~CephxSessionHandler() override = default;

  // 在序号和校验值确定后调用，关闭签名时返回零且保留原消息尾。
  int sign_message(Message *m) override;
  // 解码后调用，返回非零时接收方应中止当前消息的分发。
  int check_message_signature(Message *m) override ;
};

