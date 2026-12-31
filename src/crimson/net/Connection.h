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

#include <queue>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

#include "Fwd.h"

namespace crimson::net {

// 收发序号用无符号 64 位值表示，供消息排序和累计确认使用。
using seq_num_t = uint64_t;

// 连接把协议会话与当前负责收发的分片关联起来，持有引用不会固定分片。
/**
 * Connection
 *
 * Abstraction for messenger connections.
 *
 * Except when otherwise specified, methods must be invoked from the core on which
 * the connection originates.
 */
class Connection : public seastar::enable_shared_from_this<Connection> {
 public:
  // 保活时间戳采用低分辨率系统时钟，便于和帧中携带的时间比较。
  using clock_t = seastar::lowres_system_clock;

  // 基类不发起握手，具体连接由信使创建后启动。
  Connection() {}

  // 允许经连接基类销毁派生对象，主动断连另走 mark_down。
  virtual ~Connection() {}

  // 接受连接或重连后应重新查询事件归属，不能用创建连接的分片代替。
  /**
   * get_shard_id
   *
   * The shard id where the Connection is dispatching events and handling I/O.
   *
   * May be changed with the accept/connect events.
   */
  virtual const seastar::shard_id get_shard_id() const = 0;

  // 返回连接保存的对端实体名，类型与编号都从这里取。
  virtual const entity_name_t &get_peer_name() const = 0;

  // 实体类型用于选择对应的通信策略。
  entity_type_t get_peer_type() const { return get_peer_name().type(); }
  // 仅按类型发起连接时，初始编号可为表示未知的负一。
  int64_t get_peer_id() const { return get_peer_name().num(); }
  // 监视器专用消息可据此过滤其他来源。
  bool peer_is_mon() const { return get_peer_name().is_mon(); }
  // 识别管理器连接，供上层选择管理消息路径。
  bool peer_is_mgr() const { return get_peer_name().is_mgr(); }
  // 判断对端是否为元数据服务器。
  bool peer_is_mds() const { return get_peer_name().is_mds(); }
  // 区分其他对象存储守护进程与普通客户端。
  bool peer_is_osd() const { return get_peer_name().is_osd(); }
  // 按实体类型识别客户端，与哪端主动建连无关。
  bool peer_is_client() const { return get_peer_name().is_client(); }

  // 取得信使登记连接时使用的对端地址。
  virtual const entity_addr_t &get_peer_addr() const = 0;

  // 为接受地址向量的调用方包装当前单个地址。
  const entity_addrvec_t get_peer_addrs() const {
    // 这里只构造单元素向量，不枚举对端的其他接口。
    return entity_addrvec_t(get_peer_addr());
  }

  // 返回协议当前的目标地址，接入初期取自套接字，识别对端后可改为其通告地址。
  virtual const entity_addr_t &get_peer_socket_addr() const = 0;

  // 取得本连接协商出的特性位，供消息编码选择兼容格式。
  virtual uint64_t get_features() const = 0;

  // 检查指定掩码是否命中任何已协商特性。
  bool has_feature(uint64_t f) const {
    // 多位掩码只要有一位相交就返回真。
    return get_features() & f;
  }

  // 在当前收发分片查询协议连接状态，结果不能保证下一次异步发送成功。
  /// true if the handshake has completed and no errors have been encountered
  virtual bool is_connected() const = 0;

  // 任意分片均可移交消息，收发分片按来源分片的序号处理，迁移途中会重新定位。
  /**
   * send
   *
   * Send a message over a connection that has completed its handshake.
   *
   * May be invoked from any core, and the send order will be preserved upon
   * the call.
   *
   * The returned future will be resolved only after the message is enqueued
   * remotely.
   */
  // 正常路径等到本地发送队列接收消息，处于丢弃状态时也可直接完成，均不代表对端确认。
  virtual seastar::future<> send(
      MessageURef msg) = 0;

  // 这个预留限流入口目前不向调用者传递排队进度。
  /**
   * send_with_throttling
   *
   * Send a message over a connection that has completed its handshake.
   *
   * May be invoked from any core, and the send order will be preserved upon
   * the call.
   *
   * TODO:
   *
   * The returned future is reserved for throttling.
   *
   * Gating is needed for graceful shutdown, to wait until the message is
   * enqueued remotely.
   */
  seastar::future<> send_with_throttling(
      MessageURef msg /* , seastar::gate & */) {
    // 消息所有权交给发送路径，调用者放弃等待其结果。
    std::ignore = send(std::move(msg));
    // 立即返回就绪状态，停机时不能据此断定跨分片提交已结束。
    return seastar::now();
  }

  // 只请求发送保活帧，确认时间由收到回帧的路径更新。
  /**
   * send_keepalive
   *
   * Send a keepalive message over a connection that has completed its
   * handshake.
   *
   * May be invoked from any core, and the send order will be preserved upon
   * the call.
   */
  virtual seastar::future<> send_keepalive() = 0;

  // 在收发分片读取本端最近收到保活请求时的系统时间。
  virtual clock_t::time_point get_last_keepalive() const = 0;

  // 在收发分片取确认帧回显的时间戳，区别于本端收到确认的时刻。
  virtual clock_t::time_point get_last_keepalive_ack() const = 0;

  // 允许监视器客户端在收发分片直接更新用于判断活性的确认时间。
  // workaround for the monitor client
  virtual void set_last_keepalive_ack(clock_t::time_point when) = 0;

  // 在当前收发分片切到丢弃状态并禁止重置通知，协议关闭由后台继续。
  // close the connection and cancel any any pending futures from read/send,
  // without dispatching any reset event
  virtual void mark_down() = 0;

  // 上层可把每条连接独有的状态挂在这里，例如 OSD 的请求流水线。
  struct user_private_t {
    // 连接释放私有状态时需执行具体类型的析构。
    virtual ~user_private_t() = default;
  };

  // 首次访问前检查是否已经安装私有对象。
  virtual bool has_user_private() const = 0;

  // 返回借用引用，调用方须确保对象已安装且连接仍存活。
  virtual user_private_t &get_user_private() = 0;

  // 把唯一所有权交给连接，套接字实现要求此前没有私有对象。
  virtual void set_user_private(std::unique_ptr<user_private_t>) = 0;

  virtual void print(std::ostream& out) const = 0;

#ifdef UNIT_TESTS_BUILT
  virtual bool is_protocol_ready() const = 0;

  virtual bool is_protocol_standby() const = 0;

  virtual bool is_protocol_closed() const = 0;

  virtual bool is_protocol_closed_clean() const = 0;

  virtual bool peer_wins() const = 0;
#endif
};

inline std::ostream& operator<<(std::ostream& out, const Connection& conn) {
  out << "[";
  conn.print(out);
  out << "]";
  return out;
}

} // namespace crimson::net

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::Connection> : fmt::ostream_formatter {};
#endif
