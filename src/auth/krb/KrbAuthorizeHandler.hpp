// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2018 SUSE LLC.
 * Author: Daniel Oliveira <doliveira@suse.com>
 * 
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef KRB_AUTHORIZE_HANDLER_HPP
#define KRB_AUTHORIZE_HANDLER_HPP

#include "auth/AuthAuthorizeHandler.h"

// 注册表按认证方法缓存此处理器，每条连接的身份和权限由调用方传入。
class KrbAuthorizeHandler : public AuthAuthorizeHandler {
  // 从完整授权数据中读出实体和全局编号，解码成功时将权限标为全部允许。
  bool verify_authorizer(
    CephContext*,
    const KeyStore&,
    const bufferlist&,
    size_t,
    bufferlist *,
    EntityName *,
    uint64_t *,
    AuthCapsInfo *,
    CryptoKey *,
    std::string *connection_secret,
    std::unique_ptr<
    AuthAuthorizerChallenge>* = nullptr) override;

  // 接口声明对称认证类型，实际消息签名行为由会话处理器决定。
  int authorizer_session_crypto() override { 
    return SESSION_SYMMETRIC_AUTHENTICATE; 
  };

  // 处理器不持有连接的 GSS 上下文，销毁时无需释放握手资源。
  ~KrbAuthorizeHandler() override = default;

};


#endif    //-- KRB_AUTHORIZE_HANDLER_HPP

