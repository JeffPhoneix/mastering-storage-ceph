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

#include "KrbAuthorizeHandler.hpp"

#include "common/debug.h"

#define dout_subsys ceph_subsys_auth 

// 按 KrbAuthorizer 写入的顺序解码连接身份，本路径不调用 GSS 接受令牌。
bool KrbAuthorizeHandler::verify_authorizer(
  CephContext* ceph_ctx,
  const KeyStore& keys,
  const bufferlist& authorizer_data,
  size_t connection_secret_required_len,
  bufferlist *authorizer_reply,
  EntityName *entity_name,
  uint64_t *global_id,
  AuthCapsInfo *caps_info,
  CryptoKey *session_key,
  std::string *connection_secret,
  std::unique_ptr<AuthAuthorizerChallenge>* challenge)
{
  // 上层已查看首字节来分派授权模式，传入的载荷仍包含这个字节。
  auto itr(authorizer_data.cbegin());

  try {
    uint8_t value = (1);

    using ceph::decode;
    // 读入模式会覆盖初值，这里不再比较其数值。
    decode(value, itr);
    // 直接写入连接的对端实体，后续字段解码失败时不会回滚该写入。
    decode(*entity_name, itr);
    // 紧随实体的是客户端携带的全局编号，这里不分配新编号。
    decode(*global_id, itr);
  // 字段不完整等解码错误由本层转成布尔失败。
  } catch (const buffer::error& err) {
    ldout(ceph_ctx, 0) 
        << "Error: KrbAuthorizeHandler::verify_authorizer() failed!" << dendl;
    // 不生成挑战，调用方不能把已读出的部分身份当作成功结果。
    return false;
  }
  // 此处不查密钥库或 MON 权限，直接设置全放行标志。
  caps_info->allow_all = true;
  // 回复、会话密钥和连接秘密均未写入，上层仍须检查快速认证回调的结果。
  return true;
}


