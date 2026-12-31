// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "AuthNoneAuthorizeHandler.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_auth

// 从对端提交的授权数据中还原连接身份，none 不查密钥库，也不生成应答、挑战或密钥。
bool AuthNoneAuthorizeHandler::verify_authorizer(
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
  std::unique_ptr<AuthAuthorizerChallenge> *challenge)
{
  using ceph::decode;
  // 上层只查看了首字节来选择认证路径，传入的缓冲区仍包含该字节。
  auto iter = authorizer_data.cbegin();

  try {
    __u8 struct_v = 1;
    // 读出首字节以对齐后续字段，初值 1 不参与版本比较。
    decode(struct_v, iter);
    // 直接写入调用方的对端名称，后续解码失败时不会回滚这次写入。
    decode(*entity_name, iter);
    // 按发送端的字段顺序读出全局编号，至此已取得本方法所需的全部字段。
    decode(*global_id, iter);
  } catch (const ceph::buffer::error &err) {
    ldout(cct, 0) << "AuthNoneAuthorizeHandle::verify_authorizer() failed to decode" << dendl;
    // 解码出错时不设置权限，也不发起挑战，调用方按认证失败收尾。
    return false;
  }

  // 让服务端在建立会话时直接授予全部权限，无需再解析权限字符串。
  caps_info->allow_all = true;

  // 返回成功后，上层仍需调用快速认证回调才能完成连接认证。
  return true;
}

// Return type of crypto used for this session's data;  for none, no crypt used

// 向授权接口报告 none 会话不使用加密算法。
int AuthNoneAuthorizeHandler::authorizer_session_crypto() 
{
  return SESSION_CRYPTO_NONE;
}
