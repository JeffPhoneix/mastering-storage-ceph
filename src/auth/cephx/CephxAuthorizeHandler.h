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

#ifndef CEPH_CEPHXAUTHORIZEHANDLER_H
#define CEPH_CEPHXAUTHORIZEHANDLER_H

#include "auth/AuthAuthorizeHandler.h"
#include "include/common_fwd.h"

// 服务端通过统一授权接口接收 CephX 票据，连接状态由调用方持有。
struct CephxAuthorizeHandler : public AuthAuthorizeHandler {
  // 返回真才可使用身份和权限，返回假时调用方还要区分首次挑战与拒绝。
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
  // 告知会话层使用对称密钥认证。
  int authorizer_session_crypto() override;
};



#endif
