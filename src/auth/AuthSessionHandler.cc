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

#include "common/debug.h"
#include "AuthSessionHandler.h"
#include "cephx/CephxSessionHandler.h"
#ifdef HAVE_GSSAPI
#include "krb/KrbSessionHandler.hpp"
#endif
#include "none/AuthNoneSessionHandler.h"

#include "common/ceph_crypto.h"
#define dout_subsys ceph_subsys_auth


// 为旧版消息连接建立逐消息保护，GSS 处理器取决于编译选项。
AuthSessionHandler *get_auth_session_handler(
  CephContext *cct, int protocol,
  const CryptoKey& key,
  uint64_t features)
{

  // Should add code to only print the SHA1 hash of the key, unless in secure debugging mode
#ifndef WITH_CRIMSON
  ldout(cct,10) << "In get_auth_session_handler for protocol " << protocol << dendl;
#endif
  // 认证协议决定处理器类型，具体消息格式还可能依赖连接特性。
  switch (protocol) {
  case CEPH_AUTH_CEPHX:
    // if there is no session key, there is no session handler.
    // CephX 未取得实际会话密钥时不安装签名处理器。
    if (key.get_type() == CEPH_CRYPTO_NONE) {
      return nullptr;
    }
    // 把协商出的特性与票据密钥一同交给 CephX 选择签名格式。
    return new CephxSessionHandler(cct, key, features);
  // 无认证协议显式使用空操作处理器。
  case CEPH_AUTH_NONE:
    return new AuthNoneSessionHandler();
#ifdef HAVE_GSSAPI
  case CEPH_AUTH_GSS: 
    return new KrbSessionHandler();
#endif
  // 对没有对应实现的协议返回空指针。
  default:
    return nullptr;
  }
}

