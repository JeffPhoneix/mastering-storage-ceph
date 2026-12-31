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

#include <map>
#include <set>
#include <vector>
#include <seastar/core/gate.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>

#include "crimson/net/chained_dispatchers.h"
#include "Messenger.h"
#include "Socket.h"
#include "SocketConnection.h"

namespace crimson::net {

class ShardedServerSocket;

// 信使在创建分片管理连接表和握手，套接字收发可在其他分片进行。
class SocketMessenger final : public Messenger {
// Messenger public interfaces
public:
  // 分别指定是否固定分发分片以及是否只在本信使分片监听。
  SocketMessenger(const entity_name_t& myname,
                  const std::string& logic_name,
                  uint32_t nonce,
                  bool dispatch_only_on_this_shard,
                  bool listen_on_primary_only = false);

  // 析构前须完成监听器的异步销毁。
  ~SocketMessenger() override;

  // 返回发送消息时填入来源字段的实体身份。
  const entity_name_t &get_myname() const override {
    return my_name;
  }

  // 读取包含本实例标识的本端地址集合。
  const entity_addrvec_t &get_myaddrs() const override {
    return my_addrs;
  }

  // 更新地址时统一使用本信使实例的标识。
  void set_myaddrs(const entity_addrvec_t& addr) override;

  // 按地址族为未指定的本端地址补全 IP，返回是否有匹配替换。
  bool set_addr_unknowns(const entity_addrvec_t &addr) override;

  // 在信使分片登记主动握手使用的认证接口。
  void set_auth_client(crimson::auth::AuthClient *ac) override {
    assert(seastar::this_shard_id() == sid);
    auth_client = ac;
  }

  // 在信使分片登记被动握手使用的认证接口。
  void set_auth_server(crimson::auth::AuthServer *as) override {
    assert(seastar::this_shard_id() == sid);
    auth_server = as;
  }

  // 指定协议调用认证接口时所需的执行分片。
  void set_auth_shard(seastar::shard_id shard) override {
    assert(seastar::this_shard_id() == sid);
    auth_shard = shard;
  }

  // 按给定地址和配置的重试策略建立监听。
  bind_ertr::future<> bind(const entity_addrvec_t& addr) override;

  // 安装分发链，已有监听器时启动接入。
  seastar::future<> start(const dispatchers_t& dispatchers) override;

  // 按对端地址复用或启动连接，返回时握手可能仍在进行。
  ConnectionRef connect(const entity_addr_t& peer_addr,
                        const entity_name_t& peer_name) override;

  // 用连接保存的创建者判断归属，多个信使可以位于同一分片。
  bool owns_connection(Connection &conn) const override {
    assert(seastar::this_shard_id() == sid);
    return this == &static_cast<SocketConnection&>(conn).get_messenger();
  }

  // 只允许一个等待者取得关闭完成信号。
  // can only wait once
  seastar::future<> wait() override {
    assert(seastar::this_shard_id() == sid);
    return shutdown_promise.get_future();
  }

  // 先断开上层分发入口，监听器和连接留给后续关闭流程。
  void stop() override {
    assert(seastar::this_shard_id() == sid);
    dispatchers.clear();
  }

  // 启动状态取决于分发链，纯主动连接方也可以已启动。
  bool is_started() const override {
    assert(seastar::this_shard_id() == sid);
    return !dispatchers.empty();
  }

  // 停止分发后等待监听、握手和连接关闭收尾。
  seastar::future<> shutdown() override;

  void print(std::ostream& out) const override {
    out << get_myname()
        << "(" << logic_name
        << ") " << get_myaddr();
  }

  // 按对端实体类型取得握手使用的策略副本。
  SocketPolicy get_policy(entity_type_t peer_type) const override;

  // 读取未单独配置类型所用的默认策略。
  SocketPolicy get_default_policy() const override;

  // 更新后续策略查询的默认值。
  void set_default_policy(const SocketPolicy& p) override;

  // 为特定类型覆盖默认连接策略。
  void set_policy(entity_type_t peer_type, const SocketPolicy& p) override;

  // 为指定类型配置按字节计量的接收限流器。
  void set_policy_throttler(entity_type_t peer_type, Throttle* throttle) override;

// SocketMessenger public interfaces
public:
  // 供主动握手借用已登记的认证客户端。
  crimson::auth::AuthClient* get_auth_client() const {
    assert(seastar::this_shard_id() == sid);
    return auth_client;
  }

  // 供被动握手借用认证服务端。
  crimson::auth::AuthServer* get_auth_server() const {
    assert(seastar::this_shard_id() == sid);
    return auth_server;
  }

  // 查询认证回调目标，可能与握手分片不同。
  seastar::shard_id get_auth_shard() const {
    assert(seastar::this_shard_id() == sid);
    return auth_shard;
  }

  // 以对端报告的旧值为下界分配下一次握手序号。
  uint32_t get_global_seq(uint32_t old=0);

  // 从握手获知本端地址，已确定地址时核验一致性。
  void learned_addr(const entity_addr_t &peer_addr_for_me,
                    const SocketConnection& conn);

  // 仅查询已按对端地址注册的连接，未命中返回空引用。
  SocketConnectionRef lookup_conn(const entity_addr_t& addr);

  // 在识别正式对端地址前保留新接入的连接。
  void accept_conn(SocketConnectionRef);

  // 接入转为已登记或关闭时移除临时引用。
  void unaccept_conn(SocketConnectionRef);

  // 将连接登记为此对端地址的唯一映射。
  void register_conn(SocketConnectionRef);

  // 按地址和对象身份核验后撤销映射。
  void unregister_conn(SocketConnectionRef);

  // 让已开始异步关闭的对象仍可被停机流程找到。
  void closing_conn(SocketConnectionRef);

  // 关闭收尾后释放跟踪容器持有的引用。
  void closed_conn(SocketConnectionRef);

  // 返回管理连接与协议状态的固定分片。
  seastar::shard_id get_shard_id() const {
    return sid;
  }

#ifdef UNIT_TESTS_BUILT
  void set_interceptor(Interceptor *i) override {
    interceptor = i;
  }

  Interceptor *interceptor = nullptr;
#endif

  // 在信使分片查表，向连接当前收发分片请求停用。
  seastar::future<> mark_down(const entity_addr_t& a) final {
    auto conn = lookup_conn(a);
    // 地址没有登记连接时无需再投递。
    if (conn) {
      // 目标回调只借用裸指针，后续延续在原分片持有强引用。
      return seastar::smp::submit_to(
	conn->get_shard_id(),
	[conn=conn.get()] {
	conn->mark_down();
	return seastar::now();
      // 等待停用调用返回，协议层异步清理仍可继续。
      }).then([conn] { return seastar::now(); });
    }
    return seastar::now();
  }

  // 忽略端口，批量停用同类型、同主机、同实例的连接。
  seastar::future<> mark_down_all_ports(const entity_addr_t& a) final;
private:
  // 接收跨分片套接字引用并启动服务端握手。
  seastar::future<> accept(SocketFRef &&, const entity_addr_t &);

  // 为一次具体地址尝试创建或复用监听器。
  listen_ertr::future<> do_listen(const entity_addrvec_t& addr);

  // 端口为零时扫描给定闭区间，显式端口只尝试该值。
  /// try to bind to the first unused port of given address
  bind_ertr::future<> try_bind(const entity_addrvec_t& addr,
                               uint32_t min_port, uint32_t max_port);

  // 此分片串行维护连接容器，收发迁移不转移容器。
  const seastar::shard_id sid;
  // Distinguish messengers with meaningful names for debugging
  const std::string logic_name;
  // 写入所有本端地址，用于区分同主机的不同实例。
  const uint32_t nonce;
  // 为真时将套接字分发固定在信使分片。
  const bool dispatch_only_on_sid;
  // Bind only on this messenger's shard. Per-reactor messengers must not
  // listen on every shard: those binds take the same port and the scan
  // runs out of ms_bind_port_min..max.
  // 为真时只在创建分片绑定，避免每个实例在其他分片重复占用端口。
  const bool listen_on_primary_only;

  // 本端实体类型和编号供消息头与身份交换使用。
  entity_name_t my_name;
  // 保存绑定或地址学习后的本端地址。
  entity_addrvec_t my_addrs;
  // 外部提供的主动认证对象，初始尚未登记。
  crimson::auth::AuthClient* auth_client = nullptr;
  // 外部提供的接入认证对象，初始尚未登记。
  crimson::auth::AuthServer* auth_server = nullptr;
  // 默认在当前分片认证，可由使用者重新指定。
  seastar::shard_id auth_shard = seastar::this_shard_id();

  // 首次监听时创建，停机时先摘除再异步销毁。
  ShardedServerSocket *listener = nullptr;
  // 所有新连接借用同一条上层分发链。
  ChainedDispatchers dispatchers;
  // 完整对端地址到连接的映射，也可能包含正在拨号的连接。
  std::map<entity_addr_t, SocketConnectionRef> connections;
  // 按对象保留尚在服务端握手阶段的连接。
  std::set<SocketConnectionRef> accepting_conns;
  // 在关闭完成前保留对象，避免从地址表移除后漏等。
  std::vector<SocketConnectionRef> closing_conns;
  // 集中保存默认策略和按实体类型覆盖的策略。
  ceph::net::PolicySet<Throttle> policy_set;
  // specifying we haven't learned our addr; set false when we find it.
  // 首次学到或验证本端地址后转为仅校验模式。
  bool need_addr = true;
  // 信使内共享的握手序号，独立于每条连接的消息序号。
  uint32_t global_seq = 0;
  // 当前启动查询直接检查分发链，未读取此标志。
  bool started = false;
  // 在所有关闭阶段完成后唤醒等待者。
  seastar::promise<> shutdown_promise;
};

} // namespace crimson::net

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::SocketMessenger> : fmt::ostream_formatter {};
#endif
