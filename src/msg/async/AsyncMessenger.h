// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 UnitedStack <haomai@unitedstack.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_ASYNCMESSENGER_H
#define CEPH_ASYNCMESSENGER_H

#include <map>
#include <optional>
#include <unordered_map>

#include "include/types.h"
#include "include/xlist.h"
#include "include/spinlock.h"

#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/Thread.h"

#include "msg/SimplePolicyMessenger.h"
#include "msg/DispatchQueue.h"
#include "AsyncConnection.h"
#include "Event.h"

#include "include/ceph_assert.h"
#include "common/admin_socket.h"

class AsyncMessenger;

/**
 * If the Messenger binds to a specific address, the Processor runs
 * and listens for incoming connections.
 */
// 每个监听处理器把一组地址的接入事件交给指定工作者。
class Processor {
  // 借用所属信使，成功接入后由它登记连接。
  AsyncMessenger *msgr;
  // 用信使上下文初始化网络辅助对象。
  ceph::NetHandler net;
  // 监听事件在该工作者的事件中心注册和撤销。
  Worker *worker;
  // 下标与绑定地址槽位一致，用于接入时找回监听端地址。
  std::vector<ServerSocket> listen_sockets;
  // 同一回调负责扫描本处理器的所有监听端点。
  EventCallbackRef listen_handler;

  // 由事件中心的可读通知进入接收循环。
  class C_processor_accept;

 public:
  // 构造时只关联工作者并分配回调，绑定和监听分步完成。
  Processor(AsyncMessenger *r, Worker *w, CephContext *c);
  // 停止监听后才能释放各端点共用的回调。
  ~Processor() { delete listen_handler; };

  // 在事件线程撤销可读监听并中止接入。
  void stop();
  // 按地址顺序绑定，端口为零时扫描可用端口并回填实际地址。
  int bind(const entity_addrvec_t &bind_addrs,
	   const std::set<int>& avoid_ports,
	   entity_addrvec_t* bound_addrs);
  // 将已绑定端点注册到工作者的事件中心。
  void start();
  // 每个监听端点持续接收，直到暂时没有新连接。
  void accept();
  friend class AsyncMessenger;
};

class AsyncMessengerSocketHook : public AdminSocketHook {
  std::map<std::string, AsyncMessenger*> m_msgrs;

 public:
  static constexpr std::string_view COMMAND =
      "messenger dump "
      "name=msgr,type=CephString,req=false "
      "name=dumpcontents,type=CephChoices,"
      "strings=all|listen_sockets|connections|anon_conns|accepting_conns|deleted_conns,"
      "n=N,req=false "
      "name=tcp_info,type=CephBool,req=false";
  AsyncMessengerSocketHook(AsyncMessenger& m, const std::string& name);
  int call(
      std::string_view command, const cmdmap_t& cmdmap, const bufferlist&,
      Formatter* f, std::ostream& errss, ceph::buffer::list& out) override;
  bool add_messenger(const std::string& name, AsyncMessenger& msgr);
  void remove_messenger(AsyncMessenger& msgr);
  std::list<std::string> messengers() const;
};

/*
 * AsyncMessenger is represented for maintaining a set of asynchronous connections,
 * it may own a bind address and the accepted connections will be managed by
 * AsyncMessenger.
 *
 */

// 信使管理地址到逻辑连接的映射，网络事件和消息分发分属不同执行路径。
class AsyncMessenger : public SimplePolicyMessenger {
  // First we have the public Messenger interface implementation...
public:
  /**
   * Initialize the AsyncMessenger!
   *
   * @param cct The CephContext to use
   * @param name The name to assign ourselves
   * _nonce A unique ID to use for this AsyncMessenger. It should not
   * be a value that will be repeated if the daemon restarts.
   */
  // 根据传输类型共享网络栈，为本实例建立分发队列和回环连接。
  AsyncMessenger(CephContext *cct, entity_name_t name, const std::string &type,
                 std::string mname, uint64_t _nonce);

  /**
   * Destroy the AsyncMessenger. Pretty simple since all the work is done
   * elsewhere.
   */
  // 析构前应已停止监听并完成异步清理。
  ~AsyncMessenger() override;

  /** @defgroup Accessors
   * @{
   */
  // 以同地址族的候选补齐空白地址，返回是否找到过匹配项。
  bool set_addr_unknowns(const entity_addrvec_t &addr) override;

  // 查询正在等待分发的队列长度。
  int get_dispatch_queue_len() const override {
    return dispatch_queue.get_queue_len();
  }

  // 返回最早入队消息已等待的秒数，队列为空时返回零。
  double get_dispatch_queue_max_age(utime_t now) const override {
    return dispatch_queue.get_max_age(now);
  }

  // 调整分发阶段允许占用的字节额度。
  void set_dispatch_throttle_size(uint64_t size) override {
    dispatch_queue.dispatch_throttler.reset_max(size);
  }
  /** @} Accessors */

  /**
   * @defgroup Configuration functions
   * @{
   */
  // 同类实体之间的内部协议版本必须在启动和绑定前确定。
  void set_cluster_protocol(int p) override {
    ceph_assert(!started && !did_bind);
    cluster_protocol = p;
  }

  // 兼容单地址调用，允许另外指定对外通告地址。
  int bind(const entity_addr_t& bind_addr,
	   std::optional<entity_addrvec_t> public_addrs=std::nullopt) override;
  // 关闭原监听和连接后重新选端口，调用者提供需避开的端口。
  int rebind(const std::set<int>& avoid_ports) override;
  // 批量绑定可因网络栈尚未就绪而延后执行。
  int bindv(const entity_addrvec_t& bind_addrs,
	    std::optional<entity_addrvec_t> public_addrs=std::nullopt) override;

  // 按配置为主动连接记录本地源地址，不创建监听端点。
  int client_bind(const entity_addr_t& bind_addr) override;

  // 断开现有对端连接并更换客户端地址中的实例标识。
  int client_reset() override;

  // 本端若已绑定且只通告旧版地址，主动连接也排除第二版。
  bool should_use_msgr2() override;

  /** @} Configuration functions */

  /**
   * @defgroup Startup/Shutdown
   * @{
   */
  // 确认本端身份并进入启动状态，分发线程由 ready 启动。
  int start() override;
  // 等待停止信号并收回分发线程及剩余连接。
  void wait() override;
  // 停止接入和现有连接，通知等待者执行最后清理。
  int shutdown() override;

  void dump(
      Formatter* f, std::function<bool(const std::string&)> filter =
      [](const std::string&) { return true; }) const override;

  /** @} // Startup/Shutdown */

  /**
   * @defgroup Messaging
   * @{
   */
  // 接管消息引用并按地址选择连接，返回值不报告远端处理结果。
  int send_to(Message *m, int type, const entity_addrvec_t& addrs) override;

  /** @} // Messaging */

  /**
   * @defgroup Connection Management
   * @{
   */
  // 允许回环时先判断本地目的地，远程匿名连接绕过地址表复用。
  ConnectionRef connect_to(int type,
			   const entity_addrvec_t& addrs,
			   bool anon, bool not_local_dest=false) override;
  // 返回本信使专用于投递给自己的连接。
  ConnectionRef get_loopback_connection() override;
  // 单地址按仅含该项的向量键查找。
  void mark_down(const entity_addr_t& addr) override {
    mark_down_addrs(entity_addrvec_t(addr));
  }
  // 只停止与完整地址键匹配的已登记连接。
  void mark_down_addrs(const entity_addrvec_t& addrs) override;
  // 批量停止并要求为尚未关闭的连接投递重置通知。
  void mark_down_all() override {
    shutdown_connections(true);
  }
  /** @} // Connection Management */

  /**
   * @defgroup Inner classes
   * @{
   */

  /**
   * @} // Inner classes
   */

protected:
  /**
   * @defgroup Messenger Interfaces
   * @{
   */
  /**
   * Start up the DispatchQueue thread once we have somebody to dispatch to.
   */
  // 首个分发器就位时完成延迟绑定，再启动接入和分发。
  void ready() override;
  /** @} // Messenger Interfaces */

private:

  /**
   * @defgroup Utility functions
   * @{
   */

  /**
   * Create a connection associated with the given entity (of the given type).
   * Initiate the connection. (This function returning does not guarantee
   * connection success.)
   *
   * @param addrs The address(es) of the entity to connect to.
   * @param type The peer type of the entity at the address.
   *
   * @return a pointer to the newly-created connection. Caller does not own a
   * reference; take one if you need it.
   */
  // 调用者持主锁，返回的强引用可在握手完成前用于提交消息。
  AsyncConnectionRef create_connect(const entity_addrvec_t& addrs, int type,
				    bool anon);


  // 汇总请求地址和实际监听端口，更新通告身份与回环地址。
  void _finish_bind(const entity_addrvec_t& bind_addrs,
		    const entity_addrvec_t& listen_addrs);

  // 按本端协议限制筛选对端地址，保留候选的原有顺序。
  entity_addrvec_t _filter_addrs(const entity_addrvec_t& addrs);

 private:
  // 借用上下文中按传输类型共享的网络栈。
  NetworkStack *stack;
  // 共享监听表时只需一个处理器，独立监听表则每个工作者一个。
  std::vector<Processor*> processors;
  friend class Processor;
  // 由本信使持有，承接普通分发、回环投递和连接事件。
  DispatchQueue dispatch_queue;

  // the worker run messenger's cron jobs
  // 回环连接和延迟回收事件使用的网络工作者。
  Worker *local_worker;

  // 保留的类型字段，构造时实际通过局部变量选择传输后端。
  std::string ms_type;

  /// overall lock used for AsyncMessenger data structures
  // 保护连接登记表和启停状态，批量停止时先取此锁再取连接锁。
  mutable ceph::mutex lock = ceph::make_mutex("AsyncMessenger::lock");
  // AsyncMessenger stuff
  /// approximately unique ID set by the Constructor for use in entity_addr_t
  // 写入通告地址以区分实例，重绑和客户端重置会更新此值。
  uint64_t nonce;

  /// true, specifying we haven't learned our addr; set false when we find it.
  // maybe this should be protected by the lock?
  // 首次学习地址后置假，后续握手不再覆盖本端身份。
  bool need_addr = true;

  /**
   * set to bind addresses if bind or bindv were called before NetworkStack
   * was ready to bind
   */
  // 网络栈未就绪时保存的原始绑定请求。
  entity_addrvec_t pending_bind_addrs;

  /**
   * set to public addresses (those announced by the msgr's protocols).
   * they are stored to handle the cases when either:
   *   a) bind or bindv were called before NetworkStack was ready to bind,
   *   b) rebind is called down the road.
   */
  // 单独保留与监听地址不同的通告地址，供延迟绑定或重绑使用。
  std::optional<entity_addrvec_t> saved_public_addrs;

  /**
   * false; set to true if a pending bind exists
   */
  // 为真时允许在启动后补做此前推迟的绑定。
  bool pending_bind = false;

  /**
   *  The following aren't lock-protected since you shouldn't be able to race
   *  the only writers.
   */

  /**
   *  false; set to true if the AsyncMessenger bound to a specific address;
   *  and set false again by Accepter::stop().
   */
  // 完成绑定后置真，决定主动连接是否受本端协议类型限制。
  bool did_bind = false;
  /// counter for the global seq our connection protocol uses
  // 各连接握手共用的序号，与单条消息的确认序号无关。
  __u32 global_seq = 0;
  /// lock to protect the global_seq
  // 将追平已有序号和分配新序号合在一个临界区内。
  ceph::spinlock global_seq_lock;

  /**
   * hash map of addresses to Asyncconnection
   *
   * NOTE: a Asyncconnection* with state CLOSED may still be in the map but is considered
   * invalid and can be replaced by anyone holding the msgr lock
   */
  // 完整对端地址向量是复用键，表项可能仍在握手或等待删除。
  std::unordered_map<entity_addrvec_t, AsyncConnectionRef> conns;

  /**
   * list of connection are in the process of accepting
   *
   * These are not yet in the conns map.
   */
  // 持有入站连接，常规登记成功后从这里移出。
  std::set<AsyncConnectionRef> accepting_conns;

  /// anonymous outgoing connections
  // 也保存按服务端策略无需登记地址的有损入站连接。
  std::set<AsyncConnectionRef> anon_conns;

  /**
   * list of connection are closed which need to be clean up
   *
   * Because AsyncMessenger and AsyncConnection follow a lock rule that
   * we can lock AsyncMesenger::lock firstly then lock AsyncConnection::lock
   * but can't reversed. This rule is aimed to avoid dead lock.
   * So if AsyncConnection want to unregister itself from AsyncMessenger,
   * we pick up this idea that just queue itself to this set and do lazy
   * deleted for AsyncConnection. "_lookup_conn" must ensure not return a
   * AsyncConnection in this set.
   */
  // 注销只取这把锁，回收时则先取信使主锁再取它。
  ceph::mutex deleted_lock = ceph::make_mutex("AsyncMessenger::deleted_lock");
  // 强引用保留待删除对象，以便和同地址的新连接区分。
  std::set<AsyncConnectionRef> deleted_conns;

  // 注销积累到阈值后交给本地工作者执行的回收任务。
  EventCallbackRef reap_handler;

  /// internal cluster protocol version, if any, for talking to entities of the same type.
  // 同类型实体握手使用的内部版本，默认值为零。
  int cluster_protocol = 0;

  // 等待者释放主锁睡眠，由关闭路径唤醒。
  ceph::condition_variable  stop_cond;
  // 在主锁内检查停止条件，避免仅依赖一次通知。
  bool stopped = true;

  /* You must hold this->lock for the duration of use! */
  // 返回表内引用或静态空引用，调用者必须在解锁前复制所需引用。
  const auto& _lookup_conn(const entity_addrvec_t& k) {
    static const AsyncConnectionRef nullref;
    ceph_assert(ceph_mutex_is_locked(lock));
    // 以完整键查找，单个地址相同并不意味着向量相等。
    auto p = conns.find(k);
    // 缺少表项时允许调用者在同一临界区创建连接。
    if (p == conns.end()) {
      return nullref;
    }

    // lazy delete, see "deleted_conns"
    // don't worry omit, Connection::send_message can handle this case.
    // 注销标志仅用于筛选，真正删除还要核实待回收集合。
    if (p->second->is_unregistered()) {
      // 持主锁再取删除锁，避免与批量回收重复扣减。
      std::lock_guard l{deleted_lock};
      // 只有成功取走待回收记录的路径才释放对应活动计数和表项。
      if (deleted_conns.erase(p->second)) {
	p->second->get_perf_counter()->dec(l_msgr_active_connections);
	conns.erase(p);
	return nullref;
      }
    }

    // 命中表项只表明连接可被查到，不保证协议已就绪。
    return p->second;
  }

  // 主锁内同步回环身份，使本地发送看到更新后的本端地址。
  void _init_local_connection() {
    ceph_assert(ceph_mutex_is_locked(lock));
    local_connection->peer_addrs = *my_addrs;
    local_connection->peer_type = my_name.type();
    // 回环无需网络协商即可启用全部特性。
    local_connection->set_features(CEPH_FEATURES_ALL);
    // 直接通知快速连接处理器，让其初始化本地连接上下文。
    ms_deliver_handle_fast_connect(local_connection.get());
  }

  // 统一停止接入中、按地址登记和匿名连接，参数控制重置通知。
  void shutdown_connections(bool queue_reset);

public:

  /// con used for sending messages to ourselves
  // 由信使单独持有，批量遍历远端连接时不会覆盖它。
  AsyncConnectionRef local_connection;

  /**
   * @defgroup AsyncMessenger internals
   * @{
   */
  /**
   * This wraps _lookup_conn.
   */
  // 在主锁内复制强引用，协议调用方离开临界区仍可访问对象。
  AsyncConnectionRef lookup_conn(const entity_addrvec_t& k) {
    std::lock_guard l{lock};
    return _lookup_conn(k); /* make new ref! */
  }

  // 按握手取得的对端身份登记连接，冲突时返回负值。
  int accept_conn(const AsyncConnectionRef& conn);
  // 仅首次接受对端观察到的本端地址，返回是否执行了学习。
  bool learned_addr(const entity_addr_t &peer_addr_for_me);
  // 接管套接字和工作者的负载份额，开始异步入站握手。
  void add_accept(Worker *w, ConnectedSocket cli_socket,
		  const entity_addr_t &listen_addr,
		  const entity_addr_t &peer_addr);
  // 返回当前信使共享的网络栈，供连接检查后端事件要求。
  NetworkStack *get_stack() {
    return stack;
  }

  // 取当前用于构造本端地址的实例标识。
  uint64_t get_nonce() const {
    return nonce;
  }

  /**
   * Increment the global sequence for this AsyncMessenger and return it.
   * This is for the connect protocol, although it doesn't hurt if somebody
   * else calls it.
   *
   * @return a global sequence ID that nobody else has seen.
   */
  // 分配握手序号前先追平传入的旧序号。
  __u32 get_global_seq(__u32 old=0);

  /**
   * Get the protocol version we support for the given peer type: either
   * a peer protocol (if it matches our own), the protocol version for the
   * peer (if we're connecting), or our protocol version (if we're accepting).
   */
  // 同类实体使用内部版本，异类实体按服务端类型选择公开版本。
  int get_proto_version(int peer_type, bool connect) const;

  /**
   * Fill in the address and peer type for the local connection, which
   * is used for delivering messages back to ourself.
   */
  // 加锁标明回环身份，再同步地址和特性并通知快速处理器。
  void init_local_connection() {
    std::lock_guard l{lock};
    local_connection->is_loopback = true;
    _init_local_connection();
  }

  /**
   * Unregister connection from `conns`
   *
   * See "deleted_conns"
   */
  // 连接停止时先登记延迟删除，避免反向索取信使主锁。
  void unregister_conn(const AsyncConnectionRef& conn) {
    std::lock_guard l{deleted_lock};
    // 先用集合保留引用，再让查找路径看到注销标记。
    deleted_conns.emplace(std::move(conn));
    conn->unregister();

    // 达到阈值时异步唤醒回收任务，未达阈值仍可在查找时删除。
    if (deleted_conns.size() >= cct->_conf->ms_async_reap_threshold) {
      local_worker->center.dispatch_event_external(reap_handler);
    }
  }

  /**
   * Reap dead connection from `deleted_conns`
   *
   * @return the number of dead connections
   *
   * See "deleted_conns"
   */
  // 按对象身份移除失效引用，避免误删复用同一地址的新连接。
  void reap_dead();

  /**
   * @} // AsyncMessenger Internals
   */
} ;

#endif /* CEPH_ASYNCMESSENGER_H */
