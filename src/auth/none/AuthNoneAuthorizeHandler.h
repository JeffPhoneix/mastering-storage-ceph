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

#ifndef CEPH_AUTHNONEAUTHORIZEHANDLER_H
#define CEPH_AUTHNONEAUTHORIZEHANDLER_H

#include "auth/AuthAuthorizeHandler.h"
#include "include/common_fwd.h"

// 注册表按对端类型检查允许的认证方法后，可复用此对象解析不同连接的 none 授权数据。
struct AuthNoneAuthorizeHandler : public AuthAuthorizeHandler {
  // 成功时交回对端声明的名称、全局编号和全部权限，失败时调用方不能采用已写入的部分身份。
  bool verify_authorizer(
    CephContext *cct,
    const KeyStore& keys,
    const ceph::buffer::list& authorizer_data,
    size_t connection_secret_required_len,
    ceph::buffer::list *authorizer_reply,
    EntityName *entity_name,
    uint64_t *global_id,
    AuthCapsInfo *caps_info,
    CryptoKey *session_key,
    std::string *connection_secret,
    std::unique_ptr<AuthAuthorizerChallenge> *challenge) override;
  // 返回会话加密类型，区别于握手使用的认证方法编号。
  int authorizer_session_crypto() override;
};



#endif
