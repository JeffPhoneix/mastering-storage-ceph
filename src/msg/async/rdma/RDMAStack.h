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

#ifndef CEPH_MSG_RDMASTACK_H
#define CEPH_MSG_RDMASTACK_H

#include <sys/eventfd.h>

#include <list>
#include <vector>
#include <thread>
#include <unordered_map>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "msg/async/Stack.h"
#include "Infiniband.h"

class RDMAConnectedSocketImpl;
class RDMAServerSocketImpl;
class RDMAStack;
class RDMAWorker;

// 同一栈的连接共用完成队列，轮询线程按本地队列对编号把完成项交回套接字。
class RDMADispatcher {
  // 注册内存块的地址随数据工作请求写入 wr_id，完成时据此找回缓冲区。
  typedef Infiniband::MemoryManager::Chunk Chunk;
  // 一个队列对承载一条连接的收发请求，关闭后还可能收到完成项。
  typedef Infiniband::QueuePair QueuePair;

  // 首次监听或主动建连时启动，停机时先等它退出再释放完成队列。
  std::thread t;
  // 从所属栈取得轮询时限和建连模式等配置。
  CephContext *cct;
  // 保持设备和注册内存池存活，直至完成项处理结束。
  std::shared_ptr<Infiniband> ib;
  // 发送完成队列同时接收数据、断连通知和销毁标记的完成项。
  Infiniband::CompletionQueue* tx_cq = nullptr;
  // 接收完成队列提供已写入的块地址和有效字节数。
  Infiniband::CompletionQueue* rx_cq = nullptr;
  // 分别监听收发通知通道，空闲时可阻塞等待任一方向的事件。
  Infiniband::CompletionChannel *tx_cc = nullptr, *rx_cc = nullptr;
  // 停机请求使轮询线程结束通道等待，仍需等队列对清空才能退出。
  bool done = false;
  // 注册表条目数包含已脱离套接字、尚待销毁标记返回的队列对。
  std::atomic<uint64_t> num_qp_conn = {0};
  // protect `qp_conns`, `dead_queue_pairs`
  // 注册、查找和移出队列对共用此锁，接收分发持锁到完成项交接结束。
  ceph::mutex lock = ceph::make_mutex("RDMADispatcher::lock");
  // qp_num -> InfRcConnection
  // The main usage of `qp_conns` is looking up connection by qp_num,
  // so the lifecycle of element in `qp_conns` is the lifecycle of qp.
  //// make qp queue into dead state
  /**
   * 1. Connection call mark_down
   * 2. Move the Queue Pair into the Error state(QueuePair::to_dead)
   * 3. Post a beacon
   * 4. Wait for beacon which indicates queues are drained
   * 5. Destroy the QP by calling ibv_destroy_qp()
   *
   * @param qp The qp needed to dead
   */
  // 本地编号映射到队列对及借用的连接指针，后者可在前者移出前置空。
  std::unordered_map<uint32_t, std::pair<QueuePair*, RDMAConnectedSocketImpl*> > qp_conns;

  /// if a queue pair is closed when transmit buffers are active
  /// on it, the transmit buffers never get returned via tx_cq.  To
  /// work around this problem, don't delete queue pairs immediately. Instead,
  /// save them in this vector and delete them at a safe time, when there are
  /// no outstanding transmit buffers to be lost.
  // 已移出注册表的队列对留到收发队列同轮均空时再释放。
  std::vector<QueuePair*> dead_queue_pairs;

  // 按等待发送内存的工作线程计数，同一线程上的多个连接只占一项。
  std::atomic<uint64_t> num_pending_workers = {0};
  // protect pending workers
  // 把工作线程的查重入队和轮询线程的取出操作串行化。
  ceph::mutex w_lock =
    ceph::make_mutex("RDMADispatcher::for worker pending list");
  // fixme: lockfree
  // 按登记顺序保存借用的工作线程指针，每次通知只取队首。
  std::list<RDMAWorker*> pending_workers;
  // 调用者已持有注册表锁时直接转入延迟销毁列表。
  void enqueue_dead_qp_lockless(uint32_t qp);
  // 发送完成路径收到销毁标记后通过此入口自行加锁。
  void enqueue_dead_qp(uint32_t qpn);

 public:
  PerfCounters *perf_logger;

  // 保存共享设备引用，完成队列留到设备初始化后创建。
  explicit RDMADispatcher(CephContext* c, std::shared_ptr<Infiniband>& ib);
  // 等待轮询结束并核对注册表和延迟销毁列表均已清空。
  virtual ~RDMADispatcher();
  // 取出并确认设备异步事件，按队列对状态决定是否通知连接故障。
  void handle_async_event();

  // 多个工作线程可重复请求启动，栈内只建一组收发队列。
  void polling_start();
  // 请求退出并回收队列与通道，未启动时无需等待。
  void polling_stop();
  // 先轮询两侧完成队列，超过忙轮询时限后切换到通道等待。
  void polling();
  // 用本地编号登记连接，供共享完成队列反查归属。
  void register_qp(QueuePair *qp, RDMAConnectedSocketImpl* csi);
  // 发送内存不足时，每个工作线程只需登记一次唤醒请求。
  void make_pending_worker(RDMAWorker* w) {
    // 查重到入队期间禁止通知方取走同一节点。
    std::lock_guard l{w_lock};
    auto it = std::find(pending_workers.begin(), pending_workers.end(), w);
    // 线程已在等待列表中时无需重复登记，回调会从本线程的待发队首开始重试。
    if (it != pending_workers.end())
      return;
    // 新请求排到队尾，计数只随实际插入增加。
    pending_workers.push_back(w);
    ++num_pending_workers;
  }
  // 持锁按本地编号查连接，队列对已标死时拒绝交付。
  RDMAConnectedSocketImpl* get_conn_lockless(uint32_t qp);
  // 持锁查队列对时还会搜索延迟销毁列表，以识别迟到的完成项。
  QueuePair* get_qp_lockless(uint32_t qp);
  // 内部加锁查找，返回的裸指针不延长队列对寿命。
  QueuePair* get_qp(uint32_t qp);
  // 套接字析构时发起排空，实际删除由轮询线程完成。
  void schedule_qp_destroy(uint32_t qp);
  // 创建队列对时绑定栈内共享的发送完成队列。
  Infiniband::CompletionQueue* get_tx_cq() const { return tx_cq; }
  // 接收完成项单独入队，发送侧的销毁标记无法证明接收侧已空。
  Infiniband::CompletionQueue* get_rx_cq() const { return rx_cq; }
  // 取出一个等待线程并向其事件中心投递重试回调。
  void notify_pending_workers();
  // 按请求标识区分数据块、断连通知和销毁标记，批量回收数据块。
  void handle_tx_event(ibv_wc *cqe, int n);
  // 归还发送块后才唤醒等待内存的工作线程。
  void post_tx_buffer(std::vector<Chunk*> &chunks);
  // 按连接聚合同批成功接收项，错误项的缓冲区就地归还。
  void handle_rx_event(ibv_wc *cqe, int rx_number);

  // 以块为单位记录已领用的发送内存，领用时可能尚未提交给设备。
  std::atomic<uint64_t> inflight = {0};

  // 连接读完或丢弃接收块后经此入口退回内存池。
  void post_chunk_to_pool(Chunk* chunk);
  // 返回实际投递的接收请求数，使用独立接收队列时必须提供队列对。
  int post_chunks_to_rq(int num, QueuePair *qp = nullptr);
};

// 每个工作线程管理自己的连接重试队列，设备完成事件由栈统一轮询。
class RDMAWorker : public Worker {
  // 表示设备返回工作完成项的队列类型。
  typedef Infiniband::CompletionQueue CompletionQueue;
  // 表示空闲等待时提供可读通知的通道类型。
  typedef Infiniband::CompletionChannel CompletionChannel;
  // 发送内存按注册块分配，调用方可只取得所需块的一部分。
  typedef Infiniband::MemoryManager::Chunk Chunk;
  // 设备内存管理器提供注册块的容量及回收接口。
  typedef Infiniband::MemoryManager MemoryManager;
  // 迭代位置指向块指针数组中的元素，单位为块。
  typedef std::vector<Chunk*>::iterator ChunkIter;
  // 与其他工作线程共享同一设备的发送内存池。
  std::shared_ptr<Infiniband> ib;
  // 反复投递同一回调对象，工作线程析构时释放。
  EventCallbackRef tx_handler;
  // 仅由所属事件线程操作，连接析构时须移除自己的裸指针。
  std::list<RDMAConnectedSocketImpl*> pending_sent_conns;
  // 通过共享分发器登记内存等待并接收跨线程唤醒。
  std::shared_ptr<RDMADispatcher> dispatcher;
  // 当前待发列表依赖事件线程串行访问，未用此锁保护。
  ceph::mutex lock = ceph::make_mutex("RDMAWorker::lock");

  // 把发送块归还后的通知转为所属事件线程上的重试。
  class C_handle_cq_tx : public EventCallback {
    // 回调借用创建它的工作线程，不能在该线程对象销毁后执行。
    RDMAWorker *worker;
    public:
    // 保存回调目标，实际重试推迟到事件中心调度时。
    explicit C_handle_cq_tx(RDMAWorker *w): worker(w) {}
    // 外部投递无需根据文件描述符选择连接。
    void do_request(uint64_t fd) {
      // 从本线程队首开始重新提交积压数据。
      worker->handle_pending_message();
    }
  };

 public:
  PerfCounters *perf_logger;
  // 按线程编号初始化基类并创建可重复使用的发送回调。
  explicit RDMAWorker(CephContext *c, unsigned i);
  // 释放本线程持有的回调对象。
  virtual ~RDMAWorker();
  // 按地址槽创建监听端，成功才向调用方交出所有权。
  virtual int listen(entity_addr_t &addr,
		     unsigned addr_slot,
		     const SocketOptions &opts, ServerSocket *) override;
  // 返回零表示已发起建连，调用者仍需检查套接字连接状态。
  virtual int connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket) override;
  // 核对创建工作线程时已注入分发器。
  virtual void initialize() override;
  // 按字节申请并返回实际块数，容量不足且有连接时安排重试。
  int get_reged_mem(RDMAConnectedSocketImpl *o, std::vector<Chunk*> &c, size_t bytes);
  // 连接析构时撤销待发列表中的引用，防止回调访问失效对象。
  void remove_pending_conn(RDMAConnectedSocketImpl *o) {
    // 列表没有独立加锁，移除必须回到所属事件线程。
    ceph_assert(center.in_thread());
    pending_sent_conns.remove(o);
  }
  // 逐连接重试，遇到内存仍不足的连接就重新排队并让出线程。
  void handle_pending_message();
  // 由栈注入所有连接共用的完成队列分发器。
  void set_dispatcher(std::shared_ptr<RDMADispatcher>& dispatcher) { this->dispatcher = dispatcher; }
  // 工作线程和分发器须使用同一设备的注册内存。
  void set_ib(std::shared_ptr<Infiniband> &ib) {this->ib = ib;}
  // 允许轮询线程发起唤醒，待发队列仍由工作线程自己访问。
  void notify_worker() {
    // 将回调交给事件中心，调用返回时可能还没有重试。
    center.dispatch_event_external(tx_handler);
  }
};

// 被动建连时把请求标识、独立事件通道和对端编号交给新套接字。
struct RDMACMInfo {
  // 仅打包接收请求时取得的资源，后续由连接接管。
  RDMACMInfo(rdma_cm_id *cid, rdma_event_channel *cm_channel_, uint32_t qp_num_)
    : cm_id(cid), cm_channel(cm_channel_), qp_num(qp_num_) {}
  // 从连接请求事件取得的子连接标识，区别于监听标识。
  rdma_cm_id *cm_id;
  // 子连接迁移到此通道后独立接收连接管理事件。
  rdma_event_channel *cm_channel;
  // 对端在请求参数中提供的队列对编号。
  uint32_t qp_num;
};

// 将队列对上的收发转换为异步消息层使用的字节流和可读通知。
class RDMAConnectedSocketImpl : public ConnectedSocketImpl {
 public:
  // 收发共用注册块类型，接收块可跨多次读取保留。
  typedef Infiniband::MemoryManager::Chunk Chunk;
  // 完成通知通道由栈共享，连接另用事件描述符通知上层。
  typedef Infiniband::CompletionChannel CompletionChannel;
  // 队列对绑定分发器提供的收发完成队列。
  typedef Infiniband::CompletionQueue CompletionQueue;

 protected:
  // 读取连接管理模式并为握手套接字提供网络配置。
  CephContext *cct;
  // 普通连接构造时创建，主动 iWARP 连接等到路由解析后才创建。
  Infiniband::QueuePair *qp = nullptr;
  // 从对端握手元数据或连接管理事件取得的远端编号。
  uint32_t peer_qpn = 0;
  // 创建队列对后保存本地编号，析构时凭它申请销毁。
  uint32_t local_qpn = 0;
  // 零表示还在建连，负值可报告拒绝，故障路径也会将此值设为 1 并另存错误。
  int connected;
  // 记录正的错误号，收发接口按各自状态返回负错误码。
  int error;
  // 保留设备引用以便投递工作请求和申请注册块。
  std::shared_ptr<Infiniband> ib;
  // 注册本地队列对并把读完的接收块交还共享分发器。
  std::shared_ptr<RDMADispatcher> dispatcher;
  // 所属工作线程负责握手事件和发送重试。
  RDMAWorker* worker;
  // 按接收顺序保留尚未读完的块，首块可能只剩部分数据。
  std::vector<Chunk*> buffers;
  // 上层监听的非阻塞事件描述符，负值表示尚不可用。
  int notify_fd = -1;
  // 暂存握手未完成或发送内存不足时已接收的字节。
  ceph::buffer::list pending_bl;

  // 轮询线程追加完成项与工作线程取走完成项互斥，发送暂存也使用此锁。
  ceph::mutex lock = ceph::make_mutex("RDMAConnectedSocketImpl::lock");
  // 等待读路径取走的成功接收项，块地址仍保存在请求标识中。
  std::vector<ibv_wc> wc;
  // 区分主动端和被动端，决定握手时由哪一方等待最后确认。
  bool is_server;
  // 普通连接在握手套接字可读时接收对端队列对参数。
  EventCallbackRef read_handler;
  // 主动端非阻塞连接就绪后发送第一份握手元数据。
  EventCallbackRef established_handler;
  // 普通路径单独用此描述符交换参数，负值表示尚未接入。
  int tcp_fd = -1;
  // 队列对已激活时才允许读数据，服务端此时仍可能等待握手确认。
  bool active;// qp is active ?
  // 标记连接已有待发任务，重试期间仍保持置位以防重复排队。
  bool pending;
  // 记录接收请求补投情况，首次补投按请求数与实际投递数之差累加。
  int post_backlog = 0;

  // 写入事件描述符，提示上层重新检查连接、数据或错误状态。
  void notify();
  // 取走接收完成项并按有效长度准备数据块，零长度按断连处理。
  void buffer_prefetch(void);
  // 最多复制指定字节数，读尽一块才归还并尝试补投接收请求。
  ssize_t read_buffers(char* buf, size_t len);
  // 将发送块串成工作请求链，返回成功只说明设备接受投递。
  int post_work_request(std::vector<Chunk*>&);
  // 从起始迭代器复制到注册块，容量不足时返回实际复制的字节数。
  size_t tx_copy_chunk(std::vector<Chunk*> &tx_buffers, size_t req_copy_len,
      decltype(std::cbegin(pending_bl.buffers()))& start,
      const decltype(std::cbegin(pending_bl.buffers()))& end);

 public:
  // 普通路径先建通知描述符再建队列对，连接管理路径由派生类补齐。
  RDMAConnectedSocketImpl(CephContext *cct, std::shared_ptr<Infiniband>& ib,
			  std::shared_ptr<RDMADispatcher>& rdma_dispatcher, RDMAWorker *w);
  // 撤销握手及待发引用，安排队列对销毁并归还未读块。
  virtual ~RDMAConnectedSocketImpl();

  // 轮询线程移交一批接收项，追加到已有项后通知读端。
  void pass_wc(std::vector<ibv_wc> &&v);
  // 读端传入空容器，在锁内交换取走已到达的完成项。
  void get_wc(std::vector<ibv_wc> &w);
  // 供异步建连状态机复查进度，后续读写还需检查错误。
  virtual int is_connected() override { return connected; }

  // 先消费通知再读取数据，当前无可读字节且无可报告错误时返回暂不可用。
  virtual ssize_t read(char* buf, size_t len) override;
  // 接管输入字节后即使仍有积压也可返回全长，不能据此判断对端已处理。
  virtual ssize_t send(ceph::buffer::list &bl, bool more) override;
  // 尚无错误时尝试投递零长度断连请求，随后停用本地连接。
  virtual void shutdown() override;
  // 普通路径标记连接关闭，描述符和队列对留给析构清理。
  virtual void close() override;
  // 返回上层应监听的通知描述符，握手套接字由内部管理。
  virtual int fd() const override { return notify_fd; }
  // 将指定套接字的优先级和地址族交给网络辅助类。
  virtual void set_priority(int sd, int prio, int domain) override;
  // 记录连接重置并唤醒上层，使其不再停留在等待建连状态。
  void fault();
  // 仅在队列对存在时可读取设备状态名称。
  const char* get_qp_state() { return Infiniband::qp_state_string(qp->get_state()); }
  // 返回握手取得的对端编号，供完成错误定位。
  uint32_t get_peer_qpn () const { return peer_qpn; }
  // 返回本地编号，供被动端填入连接接受参数。
  uint32_t get_local_qpn () const { return local_qpn; }
  // 借用队列对指针，构造失败或尚未分配时可为空。
  Infiniband::QueuePair* get_qp () const { return qp; }
  // 尝试投递积压字节，有剩余时返回暂不可用以便后续重试。
  ssize_t submit(bool more);
  // 普通路径依次切到可接收和可发送状态，主动端同时尝试发送积压数据。
  int activate();
  // 用队列对指针标识零长度请求，使发送完成路径跳过数据块回收。
  void fin();
  // 读取对端元数据，按端点角色推进参数交换和最后确认。
  void handle_connection();
  // 发起首轮握手，同步调用可传假让调用方自行处理失败。
  int handle_connection_established(bool need_set_fault = true);
  // 停用握手回调并向所属事件中心撤销监听。
  void cleanup();
  // 接管已接受的握手套接字并在目标工作线程注册读事件。
  void set_accept_fd(int sd);
  // 普通路径建立参数交换用的连接，非阻塞时由后续事件推进。
  virtual int try_connect(const entity_addr_t&, const SocketOptions &opt);
  // 申请发送块不足时据此判断是否已登记重试。
  bool is_pending() {return pending;}
  // 首次入队时置位，重试结束或不可重试时清除。
  void set_pending(bool val) {pending = val;}
  // 收到完成项后补投接收请求，把未能投递的数量计入积压。
  void post_chunks_to_rq(int num);
  // 读完接收块后尝试利用释放的内存补投积压请求。
  void update_post_backlog();
};

// 连接管理阶段也用于判断关闭时有哪些资源需要撤销。
enum RDMA_CM_STATUS {
  // 初始阶段尚未取得连接标识。
  IDLE = 1,
  // 已接管或创建标识，析构时需释放标识和通道。
  RDMA_ID_CREATED,
  // 已注册事件通道的可读回调，关闭时需撤销。
  CHANNEL_FD_CREATED,
  // 被动端已分配队列对等连接资源。
  RESOURCE_ALLOCATED,
  // 地址解析完成，可以请求解析路由。
  ADDR_RESOLVED,
  // 路由解析完成，主动端可创建队列对并发起连接。
  ROUTE_RESOLVED,
  // 收到建立事件，关闭时可请求断开。
  CONNECTED,
  // 收到断开事件，进入关闭通知路径。
  DISCONNECTED,
  // 预留的错误阶段，拒绝建连的实际返回值记录在连接字段中。
  ERROR
};

// iWARP 通过连接管理事件推进握手，数据收发沿用基类完成队列。
class RDMAIWARPConnectedSocketImpl : public RDMAConnectedSocketImpl {
  public:
  // 有请求信息时接管被动连接，否则为主动连接新建通道和标识。
  RDMAIWARPConnectedSocketImpl(CephContext *cct, std::shared_ptr<Infiniband>& ib,
			       std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
			       RDMAWorker *w, RDMACMInfo *info = nullptr);
    // 等待关闭标志后再按构造进度释放连接管理资源。
    ~RDMAIWARPConnectedSocketImpl();
    // 注册通道并发起地址解析，路由与连接结果由事件回调接收。
    virtual int try_connect(const entity_addr_t&, const SocketOptions &opt) override;
    // 按状态请求断开并通知等待析构的线程。
    virtual void close() override;
    // 只记录重置并停用数据路径，关闭通知由其他路径发出。
    virtual void shutdown() override;
    // 消费连接管理事件，推进解析、建连或断开并确认事件。
    virtual void handle_cm_connection();
    // 标记队列对和连接可用，供主动建立事件或被动接受路径调用。
    void activate();
    // 用连接标识创建队列对，成功后向共享分发器登记。
    int alloc_resource();
    // 撤销已注册的通道事件并发布关闭标志。
    void close_notify();

  private:
    // 当前连接的管理标识，创建队列对和请求断开时使用。
    rdma_cm_id *cm_id = nullptr;
    // 每个连接单独持有的管理事件通道。
    rdma_event_channel *cm_channel = nullptr;
    // 事件中心通过此回调将通道可读通知转给连接。
    EventCallbackRef cm_con_handler;
    // 在检查关闭条件和首次发布关闭标志之间提供互斥。
    std::mutex close_mtx;
    // 析构等待时释放互斥锁，唤醒后重新检查关闭标志。
    std::condition_variable close_condition;
    // 初始为假，首次关闭通知置真后后续通知不再重复唤醒。
    bool closed = false;
    // 记录管理资源和连接阶段，清理时按枚举顺序判断。
    RDMA_CM_STATUS status = IDLE;


  // 将通道事件转交给持有该标识的连接。
  class C_handle_cm_connection : public EventCallback {
    // 回调借用连接，关闭时需要撤销通道监听。
    RDMAIWARPConnectedSocketImpl *csi;
    public:
      // 绑定本次连接，避免根据描述符另查归属。
      C_handle_cm_connection(RDMAIWARPConnectedSocketImpl *w): csi(w) {}
      // 通道可读后直接从连接保存的通道取事件。
      void do_request(uint64_t fd) {
        // 在工作线程内推进一次连接管理状态。
        csi->handle_cm_connection();
      }
  };
};

// 普通监听端接受参数交换连接，并将数据连接交给选定的工作线程。
class RDMAServerSocketImpl : public ServerSocketImpl {
  protected:
    // 提供监听积压上限和连接配置。
    CephContext *cct;
    // 负责创建监听套接字及设置网络选项。
    ceph::NetHandler net;
    // 普通路径保存监听描述符，连接管理路径复用为事件通道描述符。
    int server_setup_socket;
    // 新连接沿用监听端所在栈的设备。
    std::shared_ptr<Infiniband> ib;
    // 被动创建的队列对也登记到同一分发器。
    std::shared_ptr<RDMADispatcher> dispatcher;
    // 保存监听端所属线程，新连接的目标线程由接受调用另行指定。
    RDMAWorker *worker;
    // 保留构造时传入的监听地址副本。
    entity_addr_t sa;

 public:
  // 将地址类型和槽号交给基类，便于多地址监听时区分入口。
  RDMAServerSocketImpl(CephContext *cct, std::shared_ptr<Infiniband>& ib,
                       std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
		       RDMAWorker *w, entity_addr_t& a, unsigned slot);

  // 绑定并监听握手地址，失败向工作线程返回负值。
  virtual int listen(entity_addr_t &sa, const SocketOptions &opt);
  // 输出对端地址并把新套接字交给指定线程，握手仍可继续进行。
  virtual int accept(ConnectedSocket *s, const SocketOptions &opts, entity_addr_t *out, Worker *w) override;
  // 关闭有效的监听描述符，停止接受新连接。
  virtual void abort_accept() override;
  // 向事件中心提供监听新请求的描述符。
  virtual int fd() const override { return server_setup_socket; }
};

// iWARP 监听端从管理通道取得请求并为每个子连接迁移事件通道。
class RDMAIWARPServerSocketImpl : public RDMAServerSocketImpl {
  public:
    // 沿用基类的地址槽和共享设备，监听资源在绑定时建立。
    RDMAIWARPServerSocketImpl(
      CephContext *cct, std::shared_ptr<Infiniband>& ib,
      std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
      RDMAWorker* w, entity_addr_t& addr, unsigned addr_slot);
    // 创建监听标识并将管理通道描述符交给事件中心监听。
    virtual int listen(entity_addr_t &sa, const SocketOptions &opt) override;
    // 迁移请求标识并接受连接，成功才移交新套接字。
    virtual int accept(ConnectedSocket *s, const SocketOptions &opts, entity_addr_t *out, Worker *w) override;
    // 释放监听标识及其事件通道。
    virtual void abort_accept() override;
  private:
    // 绑定本地地址的监听标识，与请求事件中的子标识分开。
    rdma_cm_id *cm_id = nullptr;
    // 接收新连接请求的监听通道，子连接另建通道。
    rdma_event_channel *cm_channel = nullptr;
};

// 为异步消息层提供共享设备和分发器，每个工作线程各有事件循环。
class RDMAStack : public NetworkStack {
  // 按启动顺序保存事件线程，独立的完成轮询线程由分发器管理。
  std::vector<std::thread> threads;
  PerfCounters *perf_counter;
  // 工作线程和分发器共同持有设备，首次监听或建连时初始化。
  std::shared_ptr<Infiniband> ib;
  // 栈内所有队列对共用这一组完成队列和等待线程列表。
  std::shared_ptr<RDMADispatcher> rdma_dispatcher;

  // 初始推迟绑定，消息层调用就绪接口后才允许执行绑定。
  std::atomic<bool> fork_finished = {false};

  // 按编号创建工作线程对象并注入栈内共享资源。
  virtual Worker* create_worker(CephContext *c, unsigned worker_id) override;

 public:
  // 创建共享对象，此时还没有启动完成轮询线程。
  explicit RDMAStack(CephContext *cct);
  // 按大页配置清理设备初始化设置的进程环境变量。
  virtual ~RDMAStack();
  // 建连进度通过可读通知报告，上层无需另等可写事件。
  virtual bool nonblock_connect_need_writable_event() const override { return false; }

  // 接管网络栈提供的事件循环函数并在新线程执行。
  virtual void spawn_worker(std::function<void ()> &&func) override;
  // 按启动下标等待指定事件线程退出。
  virtual void join_worker(unsigned i) override;
  // 消息层据此决定是否暂存绑定地址。
  virtual bool is_ready() override { return fork_finished.load(); };
  // 发布允许绑定的状态，推迟的绑定由消息层随后重试。
  virtual void ready() override { fork_finished = true; };
};


#endif
