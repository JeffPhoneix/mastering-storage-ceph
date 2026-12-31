// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 XSKY <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_ASYNC_STACK_H
#define CEPH_MSG_ASYNC_STACK_H

#include "common/perf_counters.h"
#include "common/perf_counters_key.h"
#include "include/spinlock.h"
#include "msg/async/Event.h"
#include "msg/msg_types.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>

class Worker;
// 各后端通过这组操作向异步连接提供双向字节流。
class ConnectedSocketImpl {
 public:
  // 允许持有基类指针的包装对象释放具体后端。
  virtual ~ConnectedSocketImpl() {}
  // 返回正值表示传输已连通，零表示仍在等待，负值交给连接故障路径。
  virtual int is_connected() = 0;
  // 按字节上限读取，调用者依据实际长度推进未读部分。
  virtual ssize_t read(char*, size_t) = 0;
  // 从缓冲链头部发送，后续还有数据时可提示后端合并发送。
  virtual ssize_t send(ceph::buffer::list &bl, bool more) = 0;
  // 中断流上的操作，保留实现对象供后续关闭。
  virtual void shutdown() = 0;
  // 释放后端连接资源，调用前应先处理事件注册。
  virtual void close() = 0;
  // 返回供事件中心监视的描述符。
  virtual int fd() const = 0;
  // 将优先级和地址族交给对应的传输实现。
  virtual void set_priority(int sd, int prio, int domain) = 0;
};

class ConnectedSocket;
// 汇集监听、接收连接和主动连接时后端可采用的选项。
struct SocketOptions {
  // 默认让连接进度由事件循环继续推进。
  bool nonblock = true;
  // 默认请求关闭小包延迟合并。
  bool nodelay = true;
  // 接收缓冲区按字节指定，零表示沿用系统设置。
  int rcbuf_size = 0;
  // 负值表示不主动设置套接字优先级。
  int priority = -1;
  // 主动连接可按配置使用此本地地址选择源地址。
  entity_addr_t connect_bind_addr;
};

// 监听实现还要保留本地地址信息，供接入连接选择协议和地址。
/// \cond internal
class ServerSocketImpl {
 public:
  // 记录监听地址的协议类型，区别于套接字地址族。
  unsigned addr_type; ///< entity_addr_t::TYPE_*
  // 保存本地地址向量下标，多个监听端口可据此找回接入地址。
  unsigned addr_slot; ///< position of our addr in myaddrs().v
  // 创建监听对象时固定类型与下标的对应关系。
  ServerSocketImpl(unsigned type, unsigned slot)
    : addr_type(type), addr_slot(slot) {}
  // 允许通过监听接口销毁具体实现。
  virtual ~ServerSocketImpl() {}
  // 成功时填入流和对端地址，工作对象指定接管连接的执行环境。
  virtual int accept(ConnectedSocket *sock, const SocketOptions &opt, entity_addr_t *out, Worker *w) = 0;
  // 停止接入新连接，已移交的流另行管理。
  virtual void abort_accept() = 0;
  // 事件中心通过该描述符接收监听就绪通知。
  /// Get file descriptor
  virtual int fd() const = 0;
};
/// \endcond

/// \addtogroup networking-module
/// @{

/// A TCP (or other stream-based protocol) connection.
///
/// A \c ConnectedSocket represents a full-duplex stream between
/// two endpoints, a local endpoint and a remote endpoint.
// 接入方把流移交给连接对象，同时转交关闭责任。
class ConnectedSocket {
  // 空指针表示尚未装入、已经移走或已显式关闭。
  std::unique_ptr<ConnectedSocketImpl> _csi;

 public:
  // 先构造空槽，供后端在连接或接入成功时填入。
  /// Constructs a \c ConnectedSocket not corresponding to a connection
  ConnectedSocket() {};
  // 接管后端实现，之后由本包装对象负责关闭。
  /// \cond internal
  explicit ConnectedSocket(std::unique_ptr<ConnectedSocketImpl> csi)
      : _csi(std::move(csi)) {}
  /// \endcond
   // 析构时仅关闭仍由当前对象持有的流。
   ~ConnectedSocket() {
    if (_csi)
      _csi->close();
  }
  // 移动构造转交关闭责任，源对象析构时不再关闭该流。
  /// Moves a \c ConnectedSocket object.
  ConnectedSocket(ConnectedSocket&& cs) = default;
  // 移动赋值替换原实现，接管传入对象中的流。
  /// Move-assigns a \c ConnectedSocket object.
  ConnectedSocket& operator=(ConnectedSocket&& cs) = default;

  // 检查传输连接进度，消息协议仍须另行握手。
  int is_connected() {
    return _csi->is_connected();
  }
  // 允许短读，调用者负责在下一次可读时补齐剩余字节。
  /// Read the input stream with copy.
  ///
  /// Copy an object returning data sent from the remote endpoint.
  ssize_t read(char* buf, size_t len) {
    return _csi->read(buf, len);
  }
  // 返回本次发送字节数或负错误码，连接根据链中剩余数据决定是否监听可写事件。
  /// Gets the output stream.
  ///
  /// Gets an object that sends data to the remote endpoint.
  ssize_t send(ceph::buffer::list &bl, bool more) {
    return _csi->send(bl, more);
  }
  // 打断未完成的传输，调用后仍保留后端句柄。
  /// Disables output to the socket.
  ///
  /// Current or future writes that have not been successfully flushed
  /// will immediately fail with an error.  This is useful to abort
  /// operations on a socket that is not making progress due to a
  /// peer failure.
  void shutdown() {
    return _csi->shutdown();
  }
  // 显式关闭会解除所有权，后续不能再通过该对象访问描述符。
  /// Disables input from the socket.
  ///
  /// Current or future reads will immediately fail with an error.
  /// This is useful to abort operations on a socket that is not making
  /// progress due to a peer failure.
  void close() {
    _csi->close();
    // 清空指针可避免析构时二次关闭。
    _csi.reset();
  }

  // 只有持有实现时才能向事件中心提供描述符。
  /// Get file descriptor
  int fd() const {
    return _csi->fd();
  }

  // 按地址族设置传输优先级，与消息队列排序分开。
  void set_priority(int sd, int prio, int domain) {
    _csi->set_priority(sd, prio, domain);
  }

  // 只判断是否持有实现，非阻塞连接仍可能在进行中。
  explicit operator bool() const {
    return _csi.get();
  }
};
/// @}

/// \addtogroup networking-module
/// @{

// 监听句柄独占后端接入资源，可以独立于已接入的流销毁。
/// A listening socket, waiting to accept incoming network connections.
class ServerSocket {
  // 取消监听或移交所有权后此指针为空。
  std::unique_ptr<ServerSocketImpl> _ssi;
 public:
  // 允许绑定前先保留监听对象的位置。
  /// Constructs a \c ServerSocket not corresponding to a connection
  ServerSocket() {}
  // 接管后端创建的监听实现。
  /// \cond internal
  explicit ServerSocket(std::unique_ptr<ServerSocketImpl> ssi)
      : _ssi(std::move(ssi)) {}
  // 未显式取消时由析构路径停止接入。
  ~ServerSocket() {
    if (_ssi)
      _ssi->abort_accept();
  }
  /// \endcond
  // 将监听责任随实现指针转给新对象。
  /// Moves a \c ServerSocket object.
  ServerSocket(ServerSocket&& ss) = default;
  // 替换目标持有的监听实现，源对象变为空句柄。
  /// Move-assigns a \c ServerSocket object.
  ServerSocket& operator=(ServerSocket&& cs) = default;

  // 由后端取出下一条连接，失败时由接入循环判定是否继续。
  /// Accepts the next connection to successfully connect to this socket.
  ///
  /// \Accepts a \ref ConnectedSocket representing the connection, and
  ///          a \ref entity_addr_t describing the remote endpoint.
  int accept(ConnectedSocket *sock, const SocketOptions &opt, entity_addr_t *out, Worker *w) {
    return _ssi->accept(sock, opt, out, w);
  }

  // 取消后丢弃实现，析构时无需再次调用后端。
  /// Stops any \ref accept() in progress.
  ///
  /// Current and future \ref accept() calls will terminate immediately
  /// with an error.
  void abort_accept() {
    _ssi->abort_accept();
    _ssi.reset();
  }

  // 供接入线程注册或撤销监听事件。
  /// Get file descriptor
  int fd() const {
    return _ssi->fd();
  }

  // 返回接入所用的本地地址下标，不能用对端地址替代。
  /// get listen/bind addr
  unsigned get_addr_slot() {
    return _ssi->addr_slot;
  }

  // 仅表示仍有关联的监听实现。
  explicit operator bool() const {
    return _ssi.get();
  }
};
/// @}

class NetworkStack;

enum {
  l_msgr_first = 94000,
  l_msgr_recv_messages,
  l_msgr_send_messages,
  l_msgr_recv_bytes,
  l_msgr_send_bytes,
  l_msgr_created_connections,
  l_msgr_active_connections,

  l_msgr_running_total_time,
  l_msgr_running_send_time,
  l_msgr_running_recv_time,
  l_msgr_running_fast_dispatch_time,

  l_msgr_send_messages_queue_lat,
  l_msgr_handle_ack_lat,

  l_msgr_recv_encrypted_bytes,
  l_msgr_send_encrypted_bytes,

  l_msgr_last,
};

enum {
  l_msgr_labeled_first = l_msgr_last + 1,

  l_msgr_connection_ready_timeouts,
  l_msgr_connection_idle_timeouts,
  l_msgr_connection_stall_timeouts,

  l_msgr_labeled_last,
};

// 每个工作对象绑定一个事件中心，供多条异步连接共用。
class Worker {
  // 保护初始化标志，串行化线程发布就绪、查询和退出复位。
  std::mutex init_lock;
  // 在初始化状态改变时唤醒等待启动的调用者。
  std::condition_variable init_cond;
  // 仅在线程完成后端初始化后置真，退出时复位。
  bool init = false;

 public:
  // 停止请求通过原子标志跨线程传递，线程清理由等待退出确认。
  // set by NetworkStack::stop(), polled by the worker loop; relaxed is
  // enough: it guards no other data, and stop() joins the worker
  std::atomic<bool> done = false;

  // 借用栈的上下文访问配置和计数器集合。
  CephContext *cct;
  // 收发和连接统计按工作对象分别维护。
  PerfCounters *perf_logger;
  // 超时统计另按工作对象编号加标签。
  PerfCounters *perf_labeled_logger;
  // 编号与栈内下标及事件中心编号对应。
  unsigned id;

  // 原子引用数用于分配负载，减到零也不会销毁工作对象。
  std::atomic_uint references;
  // 由所属线程驱动文件事件、定时器和跨线程回调。
  EventCenter center;

  // 禁止复制已绑定线程的事件中心及其同步状态。
  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  // 从零引用开始，由栈工厂随后初始化事件驱动。
  Worker(CephContext *c, unsigned worker_id)
    : cct(c), id(worker_id), references(0), center(c) {
    char name[128];
    char name_prefix[] = "AsyncMessenger::Worker";
    sprintf(name, "%s-%u", name_prefix, id);

    // initialize perf_logger
    PerfCountersBuilder plb(cct, name, l_msgr_first, l_msgr_last);

    plb.add_u64_counter(l_msgr_recv_messages, "msgr_recv_messages", "Network received messages");
    plb.add_u64_counter(l_msgr_send_messages, "msgr_send_messages", "Network sent messages");
    plb.add_u64_counter(l_msgr_recv_bytes, "msgr_recv_bytes", "Network received bytes", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_u64_counter(l_msgr_send_bytes, "msgr_send_bytes", "Network sent bytes", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_u64(l_msgr_active_connections, "msgr_active_connections", "Active connection number");
    plb.add_u64_counter(l_msgr_created_connections, "msgr_created_connections", "Created connection number");

    plb.add_time(l_msgr_running_total_time, "msgr_running_total_time", "The total time of thread running");
    plb.add_time(l_msgr_running_send_time, "msgr_running_send_time", "The total time of message sending");
    plb.add_time(l_msgr_running_recv_time, "msgr_running_recv_time", "The total time of message receiving");
    plb.add_time(l_msgr_running_fast_dispatch_time, "msgr_running_fast_dispatch_time", "The total time of fast dispatch");

    plb.add_time_avg(l_msgr_send_messages_queue_lat, "msgr_send_messages_queue_lat", "Network sent messages lat");
    plb.add_time_avg(l_msgr_handle_ack_lat, "msgr_handle_ack_lat", "Connection handle ack lat");

    plb.add_u64_counter(l_msgr_recv_encrypted_bytes, "msgr_recv_encrypted_bytes", "Network received encrypted bytes", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_u64_counter(l_msgr_send_encrypted_bytes, "msgr_send_encrypted_bytes", "Network sent encrypted bytes", NULL, 0, unit_t(UNIT_BYTES));

    perf_logger = plb.create_perf_counters();
    cct->get_perfcounters_collection()->add(perf_logger);

    // Add labeled perfcounters
    std::string labels = ceph::perf_counters::key_create(
        name_prefix, {{"id", std::to_string(id)}});
    PerfCountersBuilder plb_labeled(
        cct, labels, l_msgr_labeled_first,
        l_msgr_labeled_last);

    plb_labeled.add_u64_counter(
        l_msgr_connection_ready_timeouts, "msgr_connection_ready_timeouts",
        "Number of not yet ready connections declared as dead", NULL,
        PerfCountersBuilder::PRIO_USEFUL);
    plb_labeled.add_u64_counter(
        l_msgr_connection_idle_timeouts, "msgr_connection_idle_timeouts",
        "Number of connections closed due to idleness", NULL,
        PerfCountersBuilder::PRIO_USEFUL);
    plb_labeled.add_u64_counter(
        l_msgr_connection_stall_timeouts, "msgr_connection_stall_timeouts",
        "Number of connections reset because no message was acknowledged",
        NULL, PerfCountersBuilder::PRIO_USEFUL);

    perf_labeled_logger = plb_labeled.create_perf_counters();
    cct->get_perfcounters_collection()->add(perf_labeled_logger);
  }
  // 销毁时先从上下文注销计数器，再释放对应对象。
  virtual ~Worker() {
    if (perf_logger) {
      cct->get_perfcounters_collection()->remove(perf_logger);
      delete perf_logger;
    }
    if (perf_labeled_logger) {
      cct->get_perfcounters_collection()->remove(perf_labeled_logger);
      delete perf_labeled_logger;
    }
  }

  // 按指定地址和槽位建立监听，成功时填入监听句柄。
  virtual int listen(entity_addr_t &addr, unsigned addr_slot,
                     const SocketOptions &opts, ServerSocket *) = 0;
  // 主动发起连接，非阻塞模式返回句柄后仍须查询进度。
  virtual int connect(const entity_addr_t &addr,
                      const SocketOptions &opts, ConnectedSocket *socket) = 0;
  // 退出事件循环时允许后端在线程内释放资源。
  virtual void destroy() {}

  // 所属线程登记完成后、发布就绪前执行后端初始化。
  virtual void initialize() {}
  // 连接借用本工作对象的收发计数器。
  PerfCounters *get_perf_counter() { return perf_logger; }
  // 超时路径使用带工作对象编号的计数器。
  PerfCounters *get_labeled_perf_counter() { return perf_labeled_logger; }
  // 归还一次分配，原子递减允许与池内选取并发。
  void release_worker() {
    int oldref = references.fetch_sub(1);
    // 递减前必须有对应占用，否则说明引用账目不匹配。
    ceph_assert(oldref > 0);
  }
  // 向启动方发布当前工作线程已经就绪。
  void init_done() {
    // 修改和通知共用等待方检查条件时持有的锁。
    init_lock.lock();
    init = true;
    init_cond.notify_all();
    init_lock.unlock();
  }
  // 在初始化锁下读取状态，供启动方跳过已就绪的对象。
  bool is_init() {
    std::lock_guard<std::mutex> l(init_lock);
    return init;
  }
  // 启动方等待后端初始化完成，即使通知发生在进入等待之前也能返回。
  void wait_for_init() {
    std::unique_lock<std::mutex> l(init_lock);
    // 等待时释放初始化锁，重新取得后复查以应对虚假唤醒。
    while (!init)
      init_cond.wait(l);
  }
  // 事件循环结束时撤销就绪状态，为再次启动清除停止请求。
  void reset() {
    // 与启动方互斥地复位并通知，等待者仍须看到真值才能通过。
    init_lock.lock();
    init = false;
    init_cond.notify_all();
    init_lock.unlock();
    // 停止标志独立于初始化条件，外层还会等待线程退出。
    done.store(false, std::memory_order_relaxed);
  }
};

// 共享传输栈负责工作对象的分配、事件线程启停和跨中心同步。
class NetworkStack {
  // 串行化启停、按负载选取以及排空标记的投递。
  ceph::spinlock pool_spin;
  // 表示已发起启动，各工作线程是否就绪另行检查。
  bool started = false;

  // 生成线程入口，返回时尚未执行循环。
  std::function<void ()> add_thread(Worker* w);

  // 派生栈按编号构造匹配传输实现的工作对象。
  virtual Worker* create_worker(CephContext *c, unsigned i) = 0;
  // 允许后端自定义工作线程名称。
  virtual void rename_thread(unsigned id) {
    static constexpr int TASK_COMM_LEN = 16;
    char tp_name[TASK_COMM_LEN];
    sprintf(tp_name, "msgr-worker-%u", id);
    ceph_pthread_setname(tp_name);
  }

 protected:
  // 上下文由外部提供，供整个线程池共用。
  CephContext *cct;
  // 栈拥有这些对象，连接只借用指针并维护分配计数。
  std::vector<Worker*> workers;

  // 构造时只记录上下文，工作池由工厂填充。
  explicit NetworkStack(CephContext *c);
 public:
  // 禁止复制拥有工作对象的栈，多个使用者应共享同一实例。
  NetworkStack(const NetworkStack &) = delete;
  NetworkStack& operator=(const NetworkStack &) = delete;
  // 调用方需先停止事件线程，再由栈逐个销毁工作对象。
  virtual ~NetworkStack() {
    for (auto &&w : workers)
      delete w;
  }

  // 依传输类型创建并初始化工作池，调用方另行启动线程。
  static std::shared_ptr<NetworkStack> create(
    CephContext *c, const std::string &type);

  // 返回真时每个工作线程都需要自己的监听表和绑定操作。
  // backend need to override this method if backend doesn't support shared
  // listen table.
  // For example, posix backend has in kernel global listen table. If one
  // thread bind a port, other threads also aware this.
  // But for dpdk backend, we maintain listen table in each thread. So we
  // need to let each thread do binding port.
  virtual bool support_local_listen_table() const { return false; }
  // 连接尚未完成时，默认注册可写事件以再次检查进度。
  virtual bool nonblock_connect_need_writable_event() const { return true; }

  // 发起启动并由发起者等待初始化，重复调用可提前返回。
  void start();
  // 唤醒并等待各线程退出，保留工作对象。
  void stop();
  // 按负载分配并增加引用，使用结束后应归还。
  virtual Worker *get_worker();
  // 按有效下标直接借用，不自动增加分配计数。
  Worker *get_worker(unsigned worker_id) {
    return workers[worker_id];
  }
  // 从池外等待每个事件中心处理到本次投递的标记。
  void drain();
  // 返回工作对象数量，线程未启动时也可用于安排监听。
  unsigned get_num_worker() const {
    return workers.size();
  }

  // direct is used in tests only
  // 后端接管线程入口并安排执行。
  virtual void spawn_worker(std::function<void ()> &&) = 0;
  // 按启动顺序等待指定线程退出。
  virtual void join_worker(unsigned i) = 0;

  // 返回假时消息器可将绑定推迟到后端就绪。
  virtual bool is_ready() { return true; };
  // 消息器通知后端进入就绪阶段，默认无需额外操作。
  virtual void ready() { };
};

#endif //CEPH_MSG_ASYNC_STACK_H
