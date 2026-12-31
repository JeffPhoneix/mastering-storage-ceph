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


#ifndef CEPH_AUTHSESSIONHANDLER_H
#define CEPH_AUTHSESSIONHANDLER_H

#include "include/common_fwd.h"
#include "include/types.h"
#include "Auth.h"

// CephX 消息签名不匹配时返回此错误值。
#define SESSION_SIGNATURE_FAILURE -1

// Defines the security applied to ongoing messages in a session, once the session is established. PLR

class Message;

// 旧版消息协议在握手后通过此接口逐条签名和验签。
struct AuthSessionHandler {
  // 连接替换会话处理器时可通过基类释放旧实例。
  virtual ~AuthSessionHandler() = default;
  // 发送前把签名写入消息，非零表示操作失败。
  virtual int sign_message(Message *message) = 0;
  // 收到消息后核对签名，非零时接收路径不能正常分发。
  virtual int check_message_signature(Message *message) = 0;
};

// 为无须逐条签名的实现提供空操作，两个方向均报告成功。
struct DummyAuthSessionHandler : AuthSessionHandler {
  // 发送端保持原消息不变。
  int sign_message(Message*) final {
    return 0;
  }
  // 接收端不检查消息中的签名字段。
  int check_message_signature(Message*) final {
    return 0;
  }
};

// 消息协议用此异常标识解密失败，区别于逐条验签的返回码。
struct DecryptionError : public std::exception {};

// 按协议、会话密钥和已协商特性创建由连接持有的消息处理器。
extern AuthSessionHandler *get_auth_session_handler(
  CephContext *cct, int protocol,
  const CryptoKey& key,
  uint64_t features);

#endif
