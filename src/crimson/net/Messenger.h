// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <seastar/core/smp.hh>

#include "Fwd.h"
#include "crimson/common/throttle.h"
#include "msg/Message.h"
#include "msg/Policy.h"

class AuthAuthorizer;

// 握手按主动和被动角色分别调用认证客户端与服务端。
namespace crimson::auth {
class AuthClient;
class AuthServer;
}

namespace crimson::net {

#ifdef UNIT_TESTS_BUILT
class Interceptor;
#endif

// 接入 Crimson 的异步配额控制，接收方可等到字节预算可用再读消息。
using Throttle = crimson::common::Throttle;
// 套接字策略把丢失处理、重连选择与限流器关联到对端类型。
using SocketPolicy = ceph::net::Policy<Throttle>;

// 信使在所属分片管理连接登记表，具体连接的收发可由其他分片承担。
class Messenger {
public:
  // 构造与绑定分开，纯出站用途可以不启动监听。
  Messenger() {}

  // 销毁前由使用者等待已绑定信使完成异步关闭。
  virtual ~Messenger() {}

  // 返回本端参与握手的实体身份。
  virtual const entity_name_t& get_myname() const = 0;

  // 从实体名提取类型，供协议通告本端角色。
  entity_type_t get_mytype() const { return get_myname().type(); }

  // 借用信使当前保存的本地地址列表。
  virtual const entity_addrvec_t &get_myaddrs() const = 0;

  // 单地址接口选取列表首项，调用前应已设置地址。
  entity_addr_t get_myaddr() const { return get_myaddrs().front(); }

  // 设置本地地址时套接字实现会统一写入本实例的进程标识。
  virtual void set_myaddrs(const entity_addrvec_t& addrs) = 0;

  // 用同地址族的候选地址补空白地址，保留原端口、类型和进程标识，返回是否匹配替换。
  virtual bool set_addr_unknowns(const entity_addrvec_t &addrs) = 0;

  // 借用主动握手所需的认证客户端。
  virtual void set_auth_client(crimson::auth::AuthClient *) = 0;

  // 借用接入握手所需的认证服务端。
  virtual void set_auth_server(crimson::auth::AuthServer *) = 0;

  // 认证对象可驻留在其他分片，握手需把调用送到指定位置。
  /// the reactor the auth client and server live on, if not this
  /// messenger's; the handshake then calls them there
  virtual void set_auth_shard(seastar::shard_id) = 0;

  // 按完整地址查找并在收发分片发起断连，找不到也正常完成。
  virtual seastar::future<> mark_down(const entity_addr_t &addr) = 0;

  // 按协议类型、主机和进程标识匹配，覆盖同一对端进程使用的多个端口。
  /// mark down every connection from the peer process at addr: same
  /// type, IP and nonce, any port
  virtual seastar::future<> mark_down_all_ports(const entity_addr_t &addr) = 0;

  // 绑定失败区分端口占用与地址不可用，供调用方分别处理。
  using bind_ertr = crimson::errorator<
    crimson::ct_error::address_in_use, // The address (range) is already bound
    crimson::ct_error::address_not_available
    >;
  // 等待监听地址绑定结果，接收连接还需启动分发。
  /// bind to the given address
  virtual bind_ertr::future<> bind(const entity_addrvec_t& addr) = 0;

  // 安装有序分发链，已有监听器时同时启动异步接入循环。
  /// start the messenger
  virtual seastar::future<> start(const dispatchers_t&) = 0;

  // 以对端地址复用连接，首次调用返回时握手可能仍在进行。
  /// either return an existing connection to the peer,
  /// or a new pending connection
  virtual ConnectionRef
  connect(const entity_addr_t& peer_addr,
          const entity_name_t& peer_name) = 0;

  // 只知道对端类型时也可启动连接。
  ConnectionRef
  connect(const entity_addr_t& peer_addr,
          const entity_type_t& peer_type) {
    // 用负一占位尚未确定的实体编号，沿用同一地址查找路径。
    return connect(peer_addr, entity_name_t(peer_type, -1));
  }

  // 按连接持有的信使实例判断归属，不能只比较分片号。
  virtual bool owns_connection(Connection &) const = 0;

  // 套接字实现只允许取一次关闭通知，等待本身不会启动关闭。
  // wait for messenger shutdown
  virtual seastar::future<> wait() = 0;

  // 清空分发链以停止上层回调，监听器和连接留给随后关闭。
  // stop dispatching events and messages
  virtual void stop() = 0;

  // 套接字实现以分发链非空判断已启动。
  virtual bool is_started() const = 0;

  // 停止分发后先撤销监听，再等接入中、已登记和关闭中的连接依次清理。
  // free internal resources before destruction, must be called after stopped,
  // and must be called if is bound.
  virtual seastar::future<> shutdown() = 0;

  virtual void print(std::ostream& out) const = 0;

  // 按对端类型取策略副本，未单独配置时沿用默认策略。
  virtual SocketPolicy get_policy(entity_type_t peer_type) const = 0;

  // 取得未指定类型覆盖项时使用的策略。
  virtual SocketPolicy get_default_policy() const = 0;

  // 修改后续查询的默认选择。
  virtual void set_default_policy(const SocketPolicy& p) = 0;

  // 为指定实体类型单独设置建连及故障处理策略。
  virtual void set_policy(entity_type_t peer_type, const SocketPolicy& p) = 0;

  // 按类型查到的策略只启用字节限流，未单独配置该类型时修改的是默认策略。
  virtual void set_policy_throttler(entity_type_t peer_type, Throttle* throttle) = 0;

  // 创建时可把分发固定在当前分片，限制监听范围要求同时启用固定分发。
  static MessengerRef
  create(const entity_name_t& name,
         const std::string& lname,
         uint64_t nonce,
         bool dispatch_only_on_this_shard,
         // 限制监听时仍需零号分片参与绑定，信使所在分片可以不是零号。
         bool listen_on_primary_only = false);

#ifdef UNIT_TESTS_BUILT
  virtual void set_interceptor(Interceptor *) = 0;
#endif
};

inline std::ostream& operator<<(std::ostream& out, const Messenger& msgr) {
  out << "[";
  msgr.print(out);
  out << "]";
  return out;
}

} // namespace crimson::net

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::Messenger> : fmt::ostream_formatter {};
#endif
