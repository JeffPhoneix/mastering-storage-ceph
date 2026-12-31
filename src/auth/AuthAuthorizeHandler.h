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

#ifndef CEPH_AUTHAUTHORIZEHANDLER_H
#define CEPH_AUTHAUTHORIZEHANDLER_H

#include "Auth.h"
#include "include/common_fwd.h"
#include "include/types.h"
#include "common/ceph_mutex.h"
// Different classes of session crypto handling

// 会话层无需执行密码运算。
#define SESSION_CRYPTO_NONE 0
// 使用对称密钥认证消息，CephX 验证器报告这一类别。
#define SESSION_SYMMETRIC_AUTHENTICATE 1
// 表示对称加密能力，与传输层协商的模式编号分开使用。
#define SESSION_SYMMETRIC_ENCRYPT 2

class KeyRing;

// 服务端按方法复用验证器，每条连接的挑战由调用方单独保存。
struct AuthAuthorizeHandler {
  // 注册表销毁时通过基类指针释放缓存的验证器。
  virtual ~AuthAuthorizeHandler() {}
  // 核验客户端提交的凭据，返回真后上层还需接纳身份和权限。
  virtual bool verify_authorizer(
    CephContext *cct,
    // 按凭据中的服务和密钥编号向调用方提供的密钥库查询。
    const KeyStore& keys,
    const ceph::buffer::list& authorizer_data,
    // 要求生成的连接材料以字节计，零表示该模式不需要。
    size_t connection_secret_required_len,
    // 回包既可能携带最终确认，也可能是要求继续握手的挑战。
    ceph::buffer::list *authorizer_reply,
    // CephX 验证成功后把票据主体、实例编号和权限交给连接。
    EntityName *entity_name,
    uint64_t *global_id,
    AuthCapsInfo *caps_info,
    // 分别交回票据会话密钥及本次连接专用材料。
    CryptoKey *session_key,
    std::string *connection_secret,
    // 空指针表示跳过挑战，首轮返回假但新建了挑战时可继续应答。
    std::unique_ptr<AuthAuthorizerChallenge> *challenge) = 0;
  // 报告该认证实现对应的会话保护类别。
  virtual int authorizer_session_crypto() = 0;
};

#endif
