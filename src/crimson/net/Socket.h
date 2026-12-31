// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/gate.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/sharded.hh>

#include "include/buffer.h"

#include "crimson/common/log.h"
#include "Errors.h"
#include "Fwd.h"

#ifdef UNIT_TESTS_BUILT
#include "Interceptor.h"
#endif

namespace crimson::net {

// 套接字留在创建它的分片，跨分片传递时保留原分片的销毁责任。
class Socket;
// 本地读写路径独占套接字及两条流。
using SocketRef = std::unique_ptr<Socket>;
// 信使可接收外部分片的所有权，实际读写仍须回到原分片。
using SocketFRef = seastar::foreign_ptr<SocketRef>;

// 将一条已连接的字节流封装为帧组装器需要的定长读和缓冲写。
class Socket {
  // 只有本类及监听器能提供构造标记，确保角色与端口来源匹配。
  struct construct_tag {};

public:
  // if acceptor side, peer is using a different port (ephemeral_port)
  // if connector side, I'm using a different port (ephemeral_port)
  // 角色取决于谁发起这次连接，重连替换后可能改变。
  enum class side_t {
    acceptor,
    connector
  };
  // 接管已连接的句柄，主动端可先传零等待对端告知临时端口。
  Socket(seastar::connected_socket &&, side_t, uint16_t e_port, construct_tag);

  // 调用方须先完成关闭，再在所属分片释放对象。
  ~Socket();

  // 异步回调持有对象地址，只能转移拥有它的指针。
  Socket(Socket&& o) = delete;

  // 帧组装器据此选择提交底层流操作的分片。
  seastar::shard_id get_shard_id() const {
    return sid;
  }

  // 区分临时端口属于本端还是对端。
  side_t get_side() const {
    return side;
  }

  // 返回这次传输连接的临时端口，主动端尚未获知时为零。
  uint16_t get_ephemeral_port() const {
    return ephemeral_port;
  }

  // 查询内核为本端选定的地址，供握手学习本机地址。
  seastar::socket_address get_local_address() const {
    return socket.local_address();
  }

  // 仅在所属分片检查是否已主动切断双向流。
  bool is_shutdown() const {
    assert(seastar::this_shard_id() == sid);
    return socket_is_shutdown;
  }

  // learn my ephemeral_port as connector.
  // unfortunately, there's no way to identify which port I'm using as
  // connector with current seastar interface.
  // 仅允许主动端首次记录或重复确认同一端口。
  void learn_ephemeral_port_as_connector(uint16_t port) {
    assert(side == side_t::connector &&
           (ephemeral_port == 0 || ephemeral_port == port));
    ephemeral_port = port;
  }

  // 读满指定字节才交付分段结果，同一时刻只能有一次读取使用内部累积区。
  /// read the requested number of bytes into a bufferlist
  seastar::future<bufferlist> read(size_t bytes);

  // 需要连续内存的帧字段使用此接口，短读以异常结束。
  seastar::future<bufferptr> read_exactly(size_t bytes);

  // 接管各段并写入输出流，调用者可合并多次写入后再刷新。
  seastar::future<> write(bufferlist);

  // 等待本地输出流刷新，远端消息确认另由协议跟踪。
  seastar::future<> flush();

  // 写成功后立即刷新，适用于下一步要等对端回应的握手帧。
  seastar::future<> write_flush(bufferlist);

  // 先打断在途读写，使调度循环有机会退出。
  // preemptively disable further reads or writes, can only be shutdown once.
  void shutdown();

  // 调用方须在创建分片发起关闭，并持有对象直到输入、输出流都关闭。
  /// Socket can only be closed once.
  seastar::future<> close();

  // 在调用分片发起主动连接，成功只表示传输层已接通。
  static seastar::future<SocketRef>
  connect(const entity_addr_t& peer_addr);

  /*
   * test interfaces
   */

  // shutdown for tests
  void force_shutdown() {
    assert(seastar::this_shard_id() == sid);
    socket.shutdown_input();
    socket.shutdown_output();
  }

  // shutdown input_stream only, for tests
  void force_shutdown_in() {
    assert(seastar::this_shard_id() == sid);
    socket.shutdown_input();
  }

  // shutdown output_stream only, for tests
  void force_shutdown_out() {
    assert(seastar::this_shard_id() == sid);
    socket.shutdown_output();
  }

private:
  // 创建后固定，协议切换执行分片时不会改写它。
  const seastar::shard_id sid;
  // 保留底层连接以便查询地址或中止两个方向。
  seastar::connected_socket socket;
  // 保存超出本次定长读边界的后续字节。
  seastar::input_stream<char> in;
  // 缓冲尚未刷出的发送片段。
  seastar::output_stream<char> out;
  // 仅记录是否调用过 shutdown，流是否关闭要看 close 返回的 future。
  bool socket_is_shutdown;
  // 决定临时端口的解释及能否从握手补录。
  side_t side;
  // 被动端从接入地址取得，主动端初值为零。
  uint16_t ephemeral_port;

#ifndef NDEBUG
  bool closed = false;
#endif

  // 消费器跨多次回调借用这组状态，下一次读会重置它。
  /// buffer state for read()
  struct {
    // 按到达顺序持有已消费的片段。
    bufferlist buffer;
    // 还缺的字节数，流结束时非零表示截断。
    size_t remaining;
  } r;

#ifdef UNIT_TESTS_BUILT
public:
  void set_trap(bp_type_t type, bp_action_t action, socket_blocker* blocker_);

private:
  seastar::future<> try_trap_pre(bp_action_t& trap);

  seastar::future<> try_trap_post(bp_action_t& trap);

  bp_action_t next_trap_read = bp_action_t::CONTINUE;
  bp_action_t next_trap_write = bp_action_t::CONTINUE;
  socket_blocker* blocker = nullptr;

#endif
  friend class ShardedServerSocket;
};

// 向绑定调用者区分端口占用和本机地址不可用。
using listen_ertr = crimson::errorator<
  crimson::ct_error::address_in_use, // The address is already bound
  crimson::ct_error::address_not_available // https://techoverflow.net/2021/08/06/how-i-fixed-python-oserror-errno-99-cannot-assign-requested-address/
  >;

// 每个分片保存本地监听状态，由创建方所在的主分片发起集体操作。
class ShardedServerSocket
    : public seastar::peering_sharded_service<ShardedServerSocket> {
  // 限制实例经由分片服务统一创建。
  struct construct_tag {};

public:
  // 分别指定管理分片、接入回调的落点和参与监听的分片范围。
  ShardedServerSocket(
      seastar::shard_id sid,
      bool dispatch_only_on_primary_sid,
      bool listen_on_primary_only,
      construct_tag);

  // 析构前必须已撤下监听并释放分片服务所有权。
  ~ShardedServerSocket();

  // 本地实例与服务容器及在途回调绑定，禁止复制或搬迁。
  ShardedServerSocket(ShardedServerSocket&&) = delete;
  ShardedServerSocket(const ShardedServerSocket&) = delete;
  ShardedServerSocket& operator=(ShardedServerSocket&&) = delete;
  ShardedServerSocket& operator=(const ShardedServerSocket&) = delete;

  // 信使据此判断接入回调能否直接在本分片创建协议对象。
  bool is_fixed_shard_dispatching() const {
    return dispatch_only_on_primary_sid;
  }

  // 等所有选定分片绑定完成，已绑定的实例会先撤下旧监听。
  listen_ertr::future<> listen(entity_addr_t addr);

  // 回调接管新套接字及对端传输地址，返回值跟踪此次接入移交。
  using accept_func_t =
    std::function<seastar::future<>(SocketRef, entity_addr_t)>;
  // 等各分片启动接入循环，循环本身由关闭门跟踪。
  seastar::future<> accept(accept_func_t &&_fn_accept);

  // 中止监听并排空接入回调，返回的 future 完成时服务已销毁，实例指针失效。
  seastar::future<> shutdown_destroy();

  // 经零号分片启动服务，返回调用分片的本地实例。
  static seastar::future<ShardedServerSocket*> create(
      bool dispatch_only_on_this_shard,
      bool listen_on_primary_only = false);

private:
  // 发起创建的分片，也是管理接口要求的调用位置。
  const seastar::shard_id primary_sid;
  /// XXX: Remove once all infrastructure uses multi-core messenger
  // 为真时将新连接固定交给主分片。
  const bool dispatch_only_on_primary_sid;
  // Bind and accept on primary_sid only. Used by per-reactor messengers so
  // each one takes a single port instead of listening on every reactor.
  // 限制监听注册范围，非零主分片仍需零号分片配合。
  const bool listen_on_primary_only;
  // 保存本轮绑定地址以补全对端的协议类型。
  entity_addr_t listen_addr;
  // 未参与绑定或已撤下监听时为空。
  std::optional<seastar::server_socket> listener;
  // 同时跟踪接入循环与独立运行的每次移交。
  seastar::gate shutdown_gate;
  // 各参与分片持有自己的回调副本。
  accept_func_t fn_accept;

  // 容器负责向各分片广播绑定和停止操作。
  using sharded_service_t = seastar::sharded<ShardedServerSocket>;
  // 仅零号分片保有容器所有权，停止期间移入清理回调。
  std::unique_ptr<sharded_service_t> service;
};

} // namespace crimson::net
