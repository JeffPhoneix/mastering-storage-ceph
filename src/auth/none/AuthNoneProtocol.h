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

#ifndef CEPH_AUTHNONEPROTOCOL_H
#define CEPH_AUTHNONEPROTOCOL_H

#include "auth/Auth.h"
#include "include/common_fwd.h"

// 服务连接通过基类的 protocol 标识认证方法，通过 bl 传递对端要解码的身份字段。
struct AuthNoneAuthorizer : public AuthAuthorizer {
  // 方法编号随授权对象交给握手层，载荷首字节另有用途。
  AuthNoneAuthorizer() : AuthAuthorizer(CEPH_AUTH_NONE) { }
  // 按 verify_authorizer 的读取顺序向当前缓冲区追加一份授权数据。
  bool build_authorizer(const EntityName &ename, uint64_t global_id) {
    __u8 struct_v = 1; // see AUTH_MODE_* in Auth.h
    using ceph::encode;
    // 首字节 1 同时表示 AUTH_MODE_AUTHORIZER，接收方据此进入授权数据解析路径。
    encode(struct_v, bl);
    // 接收方将此名称记作连接对端的实体名。
    encode(ename, bl);
    // 紧随名称写入全局编号，供接收方填充连接的 peer_global_id。
    encode(global_id, bl);
    // 零在此转换为 false，客户端仍将已写入的 bl 交给握手层。
    return 0;
  }
  // none 无需校验服务端回包，直接报告成功并保持连接密钥输出不变。
  bool verify_reply(ceph::buffer::list::const_iterator& reply,
		    std::string *connection_secret) override { return true; }
  // none 服务端不会发起挑战，通用接口即使收到挑战也保留原授权数据。
  bool add_challenge(CephContext *cct, const ceph::buffer::list& ch) override {
    // 返回成功后，MonClient 仍从同一个 bl 取出回复。
    return true;
  }
};

#endif
