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

#ifndef CEPH_AUTHNONESERVICEHANDLER_H
#define CEPH_AUTHNONESERVICEHANDLER_H

#include "auth/AuthServiceHandler.h"
#include "auth/Auth.h"
#include "include/common_fwd.h"

// MON 选用 none 时由此对象启动认证会话，服务连接携带的授权数据另由 AuthNoneAuthorizeHandler 解析。
class AuthNoneServiceHandler  : public AuthServiceHandler {
public:
  // 基类保存 MON 上下文，none 无需持有密钥服务器。
  explicit AuthNoneServiceHandler(CephContext *cct_)
    : AuthServiceHandler(cct_) {}
  // 会话释放处理器时，没有额外的协议资源需要回收。
  ~AuthNoneServiceHandler() override {}
  
  // 正常握手在启动阶段即可完成，后续请求不消耗输入，也不生成应答或指定长度的连接密钥。
  int handle_request(ceph::buffer::list::const_iterator& indata,
		     size_t connection_secret_required_length,
		     ceph::buffer::list *result_bl,
		     AuthCapsInfo *caps,
		     CryptoKey *session_key,
		     std::string *connection_secret) override {
    // 返回零时 MON 不会据此调用快速认证回调，已有权限和会话密钥保持不变。
    return 0;
  }

private:
  // 基类已记录实体名和全局编号，新分配与沿用编号在 none 下走同一条路径。
  int do_start_session(bool is_new_global_id,
		       ceph::buffer::list *result_bl,
		       AuthCapsInfo *caps) override {
    // 先在连接上标记全部权限，供 MON 的快速认证回调写入会话。
    caps->allow_all = true;
    // 正值表示本方法已经完成，无需在 result_bl 中附加下一轮挑战。
    return 1;
  }
};

#endif
