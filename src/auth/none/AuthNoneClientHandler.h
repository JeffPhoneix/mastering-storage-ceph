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

#ifndef CEPH_AUTHNONECLIENTHANDLER_H
#define CEPH_AUTHNONECLIENTHANDLER_H

#include "auth/AuthClientHandler.h"
#include "AuthNoneProtocol.h"
#include "common/ceph_context.h"
#include "common/config.h"

// 客户端选用 none 后，沿用 MON 分配或确认的全局编号为后续服务连接构造授权数据。
class AuthNoneClientHandler : public AuthClientHandler {

public:
  // 基类保存进程上下文，并将尚未取得的全局编号初始化为零。
  AuthNoneClientHandler(CephContext *cct_)
    : AuthClientHandler(cct_) {}

  // MonClient 为候选 MON 连接复制当前状态，让各连接独立更新自己的全局编号。
  AuthNoneClientHandler* clone() const override {
    return new AuthNoneClientHandler(*this);
  }

  // 重置握手时没有票据或挑战要清理，已有的全局编号保持不变。
  void reset() override { }

  // none 无需在构造请求前准备票据。
  void prepare_build_request() override {}
  // 返回零表示构造成功，保留调用方已有的缓冲区内容，不追加协议数据。
  int build_request(ceph::buffer::list& bl) const override { return 0; }
  // 此处忽略传入的结果码并直接返回零，不消费应答，也不写入会话密钥或连接密钥。
  int handle_response(int ret, ceph::buffer::list::const_iterator& iter,
		      CryptoKey *session_key,
		      std::string *connection_secret) override { return 0; }
  // 返回假让 MonClient 跳过轮换密钥请求的发送。
  bool build_rotating_request(ceph::buffer::list& bl) const override { return false; }

  // 让通用认证消息携带协商选定的 none 方法编号。
  int get_protocol() const override { return CEPH_AUTH_NONE; }
  
  // 各类目标服务使用相同的身份字段，无需按 service_id 选取票据。
  AuthAuthorizer *build_authorizer(uint32_t service_id) const override {
    // 每条连接使用独立的授权缓冲区，避免把本次身份追加到上次请求后面。
    AuthNoneAuthorizer *auth = new AuthNoneAuthorizer();
    if (auth) {
      // 使用进程配置中的实体名和当前全局编号，调用方只取编码结果，不检查布尔返回值。
      auth->build_authorizer(cct->_conf->name, global_id);
    }
    // 将对象交给调用方持有，MonClient 会把它保存在连接的认证元数据中。
    return auth;
  }

  // 定期检查认证状态时，none 不会触发票据续订。
  bool need_tickets() override { return false; }

  // 后续授权使用新编号，已经编码的授权缓冲区仍保留原值。
  void set_global_id(uint64_t id) override {
    global_id = id;
  }
private:
  // 基类更新所需服务集合时会调用此方法，none 无需据此计算缺少的票据。
  void validate_tickets() override {}
};

#endif
