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

#ifndef CEPH_AUTHCLIENTHANDLER_H
#define CEPH_AUTHCLIENTHANDLER_H


#include "auth/Auth.h"
#include "include/common_fwd.h"

class RotatingKeyRing;

// 保存客户端向监视器认证及为目标服务申请票据的协议状态。
class AuthClientHandler {
protected:
  // 借用进程上下文读取认证配置。
  CephContext *cct;
  // 本次申请票据所用的实体身份。
  EntityName name;
  // 监视器分配的实例编号，零表示尚未取得编号。
  uint64_t global_id;
  // 按服务类型置位，始终包含认证服务。
  uint32_t want;
  // 当前仍持有可用票据的服务集合。
  uint32_t have;
  // 缺少或需要续期的票据集合，续期期间可与 have 重叠。
  uint32_t need;

public:
  // 初始只要求认证服务，具体业务需要的服务由调用方补充。
  explicit AuthClientHandler(CephContext *cct_)
    : cct(cct_), global_id(0), want(CEPH_ENTITY_TYPE_AUTH), have(0), need(0)
  {}
  // 所有者可通过接口释放协议私有的票据状态。
  virtual ~AuthClientHandler() {}

  // 返回由调用方接管的协议处理器副本。
  virtual AuthClientHandler* clone() const = 0;

  // 绑定实体名，供后续生成认证请求。
  void init(const EntityName& n) { name = n; }
  
  // 更改目标服务集合后立即重新核对已缓存的票据。
  void set_want_keys(__u32 keys) {
    // 申请其他服务票据还需要认证服务自身的票据。
    want = keys | CEPH_ENTITY_TYPE_AUTH;
    // 让协议实现按新的目标更新已有和待申请集合。
    validate_tickets();
  }

  // 返回协议编号，重连时据此决定能否复用处理器。
  virtual int get_protocol() const = 0;

  // 同一方法重新握手时重置协议进度。
  virtual void reset() = 0;
  // 在生成下一轮请求前刷新票据需求等可变状态。
  virtual void prepare_build_request() = 0;
  // 在通用首包后追加方法专用字段，默认无需额外载荷。
  virtual void build_initial_request(ceph::buffer::list *bl) const {
    // this is empty for methods cephx and none.
  }
  // 根据已准备的状态编码本轮请求，由上层负责发送。
  virtual int build_request(ceph::buffer::list& bl) const = 0;
  // 消费应答并按需输出两类密钥，返回负 EAGAIN 时还要构造下一轮请求。
  virtual int handle_response(int ret, ceph::buffer::list::const_iterator& iter,
			      CryptoKey *session_key,
			      std::string *connection_secret) = 0;
  // 返回真表示已构造轮换密钥请求，可交给监视器发送路径。
  virtual bool build_rotating_request(ceph::buffer::list& bl) const = 0;

  // 为目标服务生成由调用方接管的凭据，无法构造时可返回空指针。
  virtual AuthAuthorizer *build_authorizer(uint32_t service_id) const = 0;

  // 由协议判断是否实际需要补票，不能只看需求位图。
  virtual bool need_tickets() = 0;

  // 支持票据缓存的实现可覆盖此入口，默认不做失效处理。
  virtual void invalidate_all_tickets() {} // FIXME = 0

  // 将新分配或重连沿用的编号同步给具体协议。
  virtual void set_global_id(uint64_t id) = 0;

  // 创建客户端处理器，CephX 另借用调用方提供的轮换密钥环。
  static AuthClientHandler* create(CephContext* cct, int proto, RotatingKeyRing* rkeys);
protected:
  // 由协议按票据有效期和目标服务重新计算持有及续期状态。
  virtual void validate_tickets() = 0;
};

#endif

