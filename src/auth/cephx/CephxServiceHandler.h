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

#ifndef CEPH_CEPHXSERVICEHANDLER_H
#define CEPH_CEPHXSERVICEHANDLER_H

#include "auth/AuthServiceHandler.h"
#include "auth/Auth.h"

#include "common/ceph_mutex.h"

class KeyServer;
struct CephXAuthenticate;
struct CephXServiceTicketInfo;

// 监视器为一次客户端认证保留挑战和全局编号状态。
class CephxServiceHandler  : public AuthServiceHandler {
  // 借用监视器的密钥服务，跨会话的实体记录由它管理。
  KeyServer *key_server;
  // 首轮生成的非零随机数，零表示尚未发起挑战。
  uint64_t server_challenge = 0;

  // 算法查询在此取共享锁，监视器另用自己的互斥锁保护策略数据。
  ceph::shared_mutex lock = ceph::make_shared_mutex("CephxServiceHandler::lock");

public:
  // 绑定提供实体密钥、轮换密钥和权限的服务。
  CephxServiceHandler(CephContext *cct_, KeyServer *ks);
  // 随认证会话释放，外部密钥服务由监视器持有。
  ~CephxServiceHandler() override {}
  
  // 负值表示失败，正值提示上层尝试完成认证，零也可表示普通取票完成。
  int handle_request(
    ceph::buffer::list::const_iterator& indata,
    size_t connection_secret_required_length,
    ceph::buffer::list *result_bl,
    AuthCapsInfo *caps,
    CryptoKey *session_key,
    std::string *connection_secret) override;

private:
  // 按编号来源标记待确认状态，并输出本次握手挑战。
  int do_start_session(bool is_new_global_id,
		       ceph::buffer::list *result_bl,
		       AuthCapsInfo *caps) override;

  // 核对旧票与编号，只有匹配成功才要求用旧会话密钥包裹新票。
  int verify_old_ticket(const CephXAuthenticate& req,
			CephXServiceTicketInfo& old_ticket_info,
			bool& should_enc_ticket);
  // 在各类负载前追加请求类型和协议内状态。
  void build_cephx_response_header(int request_type, int status,
				   ceph::buffer::list& bl);

  // 通过密钥服务的当前策略判断实体密钥算法是否可用。
  bool cipher_is_allowed(int type);
};

#endif
