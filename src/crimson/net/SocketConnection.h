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

#include <seastar/core/sharded.hh>

#include "msg/Policy.h"
#include "crimson/common/throttle.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Socket.h"

namespace crimson::net {

class ProtocolV2;
class SocketMessenger;
class SocketConnection;
// 本地共享引用由信使分片持有，跨核交付时另包一层 foreign_ptr。
using SocketConnectionRef = seastar::shared_ptr<SocketConnection>;

#ifdef UNIT_TESTS_BUILT
class Interceptor;
#endif

/**
 * ConnectionHandler
 *
 * The interface class to implement Connection, called by SocketConnection.
 *
 * The operations must be done in get_shard_id().
 */
// 将用户可见的连接操作交给当前持有收发状态的处理器。
class ConnectionHandler {
public:
  // 心跳时间使用低分辨率系统时钟，与延迟确认的计时基准分开。
  using clock_t = seastar::lowres_system_clock;

  // 允许连接通过接口指针销毁具体的收发处理器。
  virtual ~ConnectionHandler() = default;

  // 处理器绑定唯一连接，不能复制或搬移已有回调指向的对象。
  ConnectionHandler(const ConnectionHandler &) = delete;
  ConnectionHandler(ConnectionHandler &&) = delete;
  ConnectionHandler &operator=(const ConnectionHandler &) = delete;
  ConnectionHandler &operator=(ConnectionHandler &&) = delete;

  // 返回当前收发分片，重连换套接字时可能改变。
  virtual seastar::shard_id get_shard_id() const = 0;

  // 在收发分片查询协议是否已通知连接建立。
  virtual bool is_connected() const = 0;

  // 接管消息并返回提交进度，交付确认由收发循环另行跟踪。
  virtual seastar::future<> send(MessageURef) = 0;

  // 提交心跳需求，允许与尚未发出的请求合并。
  virtual seastar::future<> send_keepalive() = 0;

  // 读取本地收到对端心跳的时间。
  virtual clock_t::time_point get_last_keepalive() const = 0;

  // 读取最近心跳应答回显的时间戳。
  virtual clock_t::time_point get_last_keepalive_ack() const = 0;

  // 由连接使用者在所属分片校准应答时间。
  virtual void set_last_keepalive_ack(clock_t::time_point) = 0;

  // 在收发分片停用连接并通知协议层关闭。
  virtual void mark_down() = 0;

protected:
  // 仅由具体处理器构造接口基类。
  ConnectionHandler() = default;
};

// 同一连接把握手固定在信使分片，收发和用户事件跟随套接字分片。
class SocketConnection : public Connection {
 /*
  * Connection interfaces, public to users
  * Working in ConnectionHandler::get_shard_id()
  */
 public:
  // 借用信使及其分发链，建立相互回调的协议与收发处理器。
  SocketConnection(SocketMessenger& messenger,
                   ChainedDispatchers& dispatchers);

  // 异步关闭应在最后一个连接引用释放前完成。
  ~SocketConnection() override;

  // 每次经处理器取当前归属，不能用创建分片代替。
  const seastar::shard_id get_shard_id() const override {
    return io_handler->get_shard_id();
  }

  // 对端类型和编号可能在握手的不同阶段补齐。
  const entity_name_t &get_peer_name() const override {
    return peer_name;
  }

  // 返回登记连接时使用的对端地址。
  const entity_addr_t &get_peer_addr() const override {
    return peer_addr;
  }

  // 暴露拨号目标，接入初期先用套接字所见的对端地址。
  const entity_addr_t &get_peer_socket_addr() const override {
    return target_addr;
  }

  // 返回编码消息所用的协商特性位集。
  uint64_t get_features() const override {
    return features;
  }

  // 只在当前收发分片读取连接状态。
  bool is_connected() const override;

  // 移交消息所有权，调用方无须自行切到套接字分片。
  seastar::future<> send(MessageURef msg) override;

  // 请求下一个输出批次携带心跳。
  seastar::future<> send_keepalive() override;

  // 取最近一次接收心跳时的本地时间。
  clock_t::time_point get_last_keepalive() const override;

  // 取对端最近回显的探测时间。
  clock_t::time_point get_last_keepalive_ack() const override;

  // 允许上层指定心跳应答的初始时间基准。
  void set_last_keepalive_ack(clock_t::time_point when) override;

  // 主动停用会抑制对调用方的本地重置通知。
  void mark_down() override;

  // 判断使用者是否已给此连接附加上下文。
  bool has_user_private() const override {
    return user_private != nullptr;
  }

  // 返回借用引用，读取前必须已安装上下文。
  user_private_t &get_user_private() override {
    assert(has_user_private());
    return *user_private;
  }

  // 只允许首次移入私有对象，防止替换仍被使用的上下文。
  void set_user_private(std::unique_ptr<user_private_t> new_user_private) override {
    assert(!has_user_private());
    user_private = std::move(new_user_private);
  }

  void print(std::ostream& out) const override;

 /*
  * Public to SocketMessenger
  * Working in SocketMessenger::get_shard_id();
  */
 public:
  // 新建主动连接时提供拨号地址和预期对端身份。
  /// start a handshake from the client's perspective,
  /// only call when SocketConnection first construct
  void start_connect(const entity_addr_t& peer_addr,
                     const entity_name_t& peer_name);

  // 被动接入时把已有套接字移交给握手流程。
  /// start a handshake from the server's perspective,
  /// only call when SocketConnection first construct
  void start_accept(SocketFRef&& socket,
                    const entity_addr_t& peer_addr);

  // 返回协议清理完成信号，允许信使先遍历完连接容器。
  seastar::future<> close_clean_yielded();

  // 地址学习期间从现有套接字查询本端地址。
  seastar::socket_address get_local_address() const;

  // 获取不会随收发迁移改变的协议执行分片。
  seastar::shard_id get_messenger_shard_id() const;

  // 限信使分片访问所属信使对象。
  SocketMessenger &get_messenger() const;

  // 在引用计数所属分片包装可供分发使用的连接引用。
  ConnectionRef get_local_shared_foreign_from_this();

private:
  // 握手只能补全未知类型或再次确认同一类型。
  void set_peer_type(entity_type_t peer_type);

  // 编号为 NEW 表示尚未确定，已知编号不能被改写。
  void set_peer_id(int64_t peer_id);

  // 分别核验类型和编号，允许只掌握其中一项。
  void set_peer_name(entity_name_t name) {
    set_peer_type(name.type());
    set_peer_id(name.num());
  }

  // 保存握手协商出的特性掩码。
  void set_features(uint64_t f);

  // 同步帧装配器当前持有的套接字视图。
  void set_socket(Socket *s);

#ifdef UNIT_TESTS_BUILT
  bool is_protocol_ready() const override;

  bool is_protocol_standby() const override;

  bool is_protocol_closed_clean() const override;

  bool is_protocol_closed() const override;

  // peer wins if myaddr > peeraddr
  bool peer_wins() const override;

  Interceptor *interceptor = nullptr;
#else
  // peer wins if myaddr > peeraddr
  bool peer_wins() const;
#endif

private:
  // 构造时固定，供任意分片把协议通知投回信使。
  const seastar::shard_id msgr_sid;

  /*
   * Core owner is messenger core, may allow to access from the I/O core.
   */
  // 借用创建者以查找策略、身份和连接登记表。
  SocketMessenger& messenger;

  // 每条连接独占一个握手与恢复状态机。
  std::unique_ptr<ProtocolV2> protocol;

  // 非拥有指针，尚未装入或已移交套接字时可为空。
  Socket *socket = nullptr;

  // 类型零和编号 NEW 分别表示两项身份信息尚缺。
  entity_name_t peer_name = {0, entity_name_t::NEW};

  // 协议识别出的对端地址，作为信使连接表的键。
  entity_addr_t peer_addr;

  // which of the peer_addrs we're connecting to (as client)
  // or should reconnect to (as peer)
  // 发起连接或重新拨号时实际选用的地址。
  entity_addr_t target_addr;

  // 协商前没有启用任何特性位。
  uint64_t features = 0;

  // 按对端类型取得的策略副本，决定重发和接收限流。
  ceph::net::Policy<crimson::common::Throttle> policy;

  // 认证交换使用的全局编号，独立于实体名称中的编号。
  uint64_t peer_global_id = 0;

  /*
   * Core owner is I/O core (mutable).
   */
  // 连接持有收发处理器，处理器内部切换分片上下文。
  std::unique_ptr<ConnectionHandler> io_handler;

  /*
   * Core owner is up to the connection user.
   */
  // 私有对象随连接释放，访问分片由使用者约定。
  std::unique_ptr<user_private_t> user_private;

  // 收发、握手和帧装配分别需要访问策略、身份及套接字视图。
  friend class IOHandler;
  friend class ProtocolV2;
  friend class FrameAssemblerV2;
};

} // namespace crimson::net

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::SocketConnection> : fmt::ostream_formatter {};
#endif
