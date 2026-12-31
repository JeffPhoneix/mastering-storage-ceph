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

#ifndef CEPH_CEPHXCLIENTHANDLER_H
#define CEPH_CEPHXCLIENTHANDLER_H

#include "auth/AuthClientHandler.h"
#include "CephxProtocol.h"
#include "auth/RotatingKeyRing.h"
#include "include/common_fwd.h"

class KeyRing;

// 管理客户端与监视器的多轮认证，并为目标服务生成连接凭据。
class CephxClientHandler : public AuthClientHandler {
  // 为真时下一份成功响应按初始挑战解析。
  bool starting = false;

  /* envelope protocol parameters */
  // 保存本轮监视器发来的随机数，重置时清零。
  uint64_t server_challenge = 0;

  // 按服务类型缓存票据和对应会话密钥。
  CephXTicketManager tickets;
  // 借用票据表中的 AUTH 项，每次准备请求时重新定位。
  CephXTicketHandler* ticket_handler = nullptr;

  // 借用守护进程的轮换密钥环，接收监视器下发的服务密钥。
  RotatingKeyRing* rotating_secrets = nullptr;
  // 从轮换密钥环取得本地实体长期密钥的查询入口。
  KeyRing *keyring = nullptr;

public:
  // 传入的密钥环须有效且覆盖处理器的使用期。
  CephxClientHandler(CephContext *cct_, RotatingKeyRing *rsecrets);
  // 处理器销毁时只释放自身持有的票据状态。
  ~CephxClientHandler();

  // 副本有自己的票据表，沿用的指针仍指向原表，组包前须用 prepare_build_request 重新定位。
  CephxClientHandler* clone() const override {
    return new CephxClientHandler(*this);
  }

  // 回到等待挑战阶段，保留重连要提交的旧票。
  void reset() override;
  // 刷新需求位并定位 AUTH 项，供只读组包阶段使用。
  void prepare_build_request() override;
  // 优先申请 AUTH 票，否则按需补领服务票。
  int build_request(ceph::buffer::list& bl) const override;
  // 同步消费一轮响应，能否按 -EAGAIN 继续取票由调用方所处的握手阶段决定。
  int handle_response(int ret, ceph::buffer::list::const_iterator& iter,
		      CryptoKey *session_key,
		      std::string *connection_secret) override;
  // 追加守护进程领取轮换密钥的请求头。
  bool build_rotating_request(ceph::buffer::list& bl) const override;

  // 供外层协商标识本处理器的认证协议。
  int get_protocol() const override { return CEPH_AUTH_CEPHX; }

  // 成功时由调用方接管新凭据，缺少对应项时返回空指针。
  AuthAuthorizer *build_authorizer(uint32_t service_id) const override;

  // 以当前时间重新判断是否需要向监视器取票。
  bool need_tickets() override;

  // 撤销所有缓存项的可用标记，保留旧票内容。
  void invalidate_all_tickets() override;

  // 同步取票请求和服务连接凭据使用的全局编号。
  void set_global_id(uint64_t id) override {
    global_id = id;
    tickets.global_id = id;
  }
private:
  // 根据目标服务集合更新已有和待取两个掩码。
  void validate_tickets() override;
  // 仅读取已计算的需求，并处理单独缺少 MGR 票的兼容情况。
  bool _need_tickets() const;
};

#endif
