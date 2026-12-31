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
#include "RDMAStack.h"

// TCP 建连事件只负责发起第一轮队列对参数交换。
class C_handle_connection_established : public EventCallback {
  // 回调借用连接对象，由连接清理事件时解除关联。
  RDMAConnectedSocketImpl *csi;
  // 关闭后即使进入回调也跳过握手。
  bool active = true;
 public:
  // 保存发起连接的套接字实现。
  C_handle_connection_established(RDMAConnectedSocketImpl *w) : csi(w) {}
  // 事件参数只表示触发源，握手使用连接保存的 TCP 描述符。
  void do_request(uint64_t fd) final {
    // 仅在回调仍启用时发送首包。
    if (active)
      csi->handle_connection_established();
  }
  // 先禁止回调继续访问连接，再由调用者释放处理器。
  void close() {
    active = false;
  }
};

// TCP 可读时按客户端或服务端角色推进握手。
class C_handle_connection_read : public EventCallback {
  // 连接持有握手状态和实际读取的描述符。
  RDMAConnectedSocketImpl *csi;
  // 此标志控制回调入口，与队列对是否激活分开维护。
  bool active = true;
 public:
  // 将同一处理器用于主动连接和被动接入的读事件。
  explicit C_handle_connection_read(RDMAConnectedSocketImpl *w): csi(w) {}
  // 每次触发尝试读取一条固定长度的参数记录。
  void do_request(uint64_t fd) final {
    // 清理时停用的处理器不再驱动状态转换。
    if (active)
      csi->handle_connection();
  }
  // 取消后续读取，事件注销由连接负责。
  void close() {
    active = false;
  }
};

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << " RDMAConnectedSocketImpl "

// 普通路径在构造时准备通知和可靠连接队列对，两个方向共用调度器。
RDMAConnectedSocketImpl::RDMAConnectedSocketImpl(CephContext *cct, std::shared_ptr<Infiniband> &ib,
                                                 std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
                                                 RDMAWorker *w)
  : cct(cct), connected(0), error(0), ib(ib),
    dispatcher(rdma_dispatcher), worker(w),
    is_server(false), read_handler(new C_handle_connection_read(this)),
    established_handler(new C_handle_connection_established(this)),
    active(false), pending(false)
{
  // 使用连接管理器时由派生类接管资源创建时机。
  if (!cct->_conf->ms_async_rdma_cm) {
    // Create the per-connection notify eventfd before the queue pair.  Under fd
    // pressure eventfd() can fail (-1); doing it first means a failure leaves no
    // queue pair to leak.  The two failure states are kept distinct on purpose so
    // the accept/connect paths can return an honest errno: eventfd failure ->
    // fd() < 0 && qp == nullptr; queue pair failure -> fd() >= 0 && qp == nullptr.
    // 上层监听这个非阻塞计数器，握手 TCP 描述符只在内部使用。
    notify_fd = eventfd(0, EFD_CLOEXEC|EFD_NONBLOCK);
    // 保留负描述符让调用方优先报告描述符耗尽。
    if (notify_fd < 0) {
      lderr(cct) << __func__ << " failed to create eventfd: " << cpp_strerror(errno) << dendl;
      return;
    }
    // 把本连接的发送和接收完成分别送往调度器的两个共享完成队列。
    qp = ib->create_queue_pair(cct, dispatcher->get_tx_cq(), dispatcher->get_rx_cq(), IBV_QPT_RC, NULL);
    // 保留已创建的通知描述符，调用方可据此区分队列对创建失败。
    if (!qp) {
      lderr(cct) << __func__ << " queue pair create failed" << dendl;
      return;
    }
    // 本地队列号也是完成记录反查连接的键。
    local_qpn = qp->get_local_qp_number();
    // 登记后调度器才能把接收完成分发给本对象。
    dispatcher->register_qp(qp, this);
    dispatcher->perf_logger->inc(l_msgr_rdma_created_queue_pair);
    dispatcher->perf_logger->inc(l_msgr_rdma_active_queue_pair);
  }
}

// 析构先切断事件和重试入口，再归还尚未消费的接收块。
RDMAConnectedSocketImpl::~RDMAConnectedSocketImpl()
{
  ldout(cct, 20) << __func__ << " destruct." << dendl;
  // 撤销 TCP 握手监听，避免后续事件访问即将销毁的对象。
  cleanup();
  // 从所属工作线程的缺内存等待队列移除裸指针。
  worker->remove_pending_conn(this);
  // 只有已创建的队列对才需要向调度器申请延迟销毁。
  if (qp)  // null on construction-failure paths; local_qpn 0 is unregistered
    dispatcher->schedule_qp_destroy(local_qpn);

  // 尚未预取的完成记录仍通过工作请求编号持有接收块。
  for (unsigned i=0; i < wc.size(); ++i) {
    dispatcher->post_chunk_to_pool(reinterpret_cast<Chunk*>(wc[i].wr_id));
  }
  // 已预取但未读完的块已经离开完成列表，需另行归还。
  for (unsigned i=0; i < buffers.size(); ++i) {
    dispatcher->post_chunk_to_pool(buffers[i]);
  }

  // 与完成入队共用连接锁，关闭通知描述符时排斥持锁通知。
  std::lock_guard l{lock};
  // 构造可能在创建通知描述符时提前退出。
  if (notify_fd >= 0)
    ::close(notify_fd);
  // 仅关闭已接管的握手连接，连接管理器路径无需此描述符。
  if (tcp_fd >= 0)
    ::close(tcp_fd);
  error = ECONNRESET;
}

// 调度器把同一连接的一批成功接收记录交给工作线程。
void RDMAConnectedSocketImpl::pass_wc(std::vector<ibv_wc> &&v)
{
  // 与取走整批记录互斥，防止追加过程中容器被交换。
  std::lock_guard l{lock};
  // 没有旧记录时直接接管容器，否则保留旧数据在前的读取顺序。
  if (wc.empty())
    wc = std::move(v);
  else
    wc.insert(wc.end(), v.begin(), v.end());
  // 入队后才唤醒监听通知描述符的上层。
  notify();
}

// 将待处理记录转到调用者的空向量，后续拷贝无需占用连接锁。
void RDMAConnectedSocketImpl::get_wc(std::vector<ibv_wc> &w)
{
  // 与调度器追加记录共用锁，交换后新到记录留给下一批。
  std::lock_guard l{lock};
  // 通知也可能来自握手或故障，此时没有数据记录。
  if (wc.empty())
    return ;
  w.swap(wc);
}

// 用对端公布的参数依次开启接收和发送。
int RDMAConnectedSocketImpl::activate()
{
  // 后续握手报文回填对方队列号，供对端区分首包与确认。
  qp->get_local_cm_meta().peer_qpn = qp->get_peer_cm_meta().local_qpn;
  // 接收路径未就绪就不能继续配置发送状态。
  if (qp->modify_qp_to_rtr() != 0)
    return -1;

  // 发送状态转换失败时尚未发布激活标志。
  if (qp->modify_qp_to_rts() != 0)
    return -1;

  // 客户端收到服务端参数即可尝试发送，服务端仍等最后一次确认。
  if (!is_server) {
    connected = 1; //indicate successfully
    ldout(cct, 20) << __func__ << " handle fake send, wake it up. QP: " << local_qpn << dendl;
    // 尝试投递握手期间暂存的字节，此处未检查投递返回值。
    submit(false);
  }
  // 两端在队列对可收发后都置位，服务端此时仍可能未连接完成。
  active = true;
  peer_qpn = qp->get_local_cm_meta().peer_qpn;

  return 0;
}

// 建立交换参数的 TCP 通道，返回零时握手可能仍在等待事件。
int RDMAConnectedSocketImpl::try_connect(const entity_addr_t& peer_addr, const SocketOptions &opts) {
  ldout(cct, 20) << __func__ << " nonblock:" << opts.nonblock << ", nodelay:"
                 << opts.nodelay << ", rbuf_size: " << opts.rcbuf_size << dendl;
  ceph::NetHandler net(cct);

  // we construct a socket to transport ib sync message
  // but we shouldn't block in tcp connecting
  // 按调用方选择是否等待 TCP 连接，并传入本地绑定地址。
  if (opts.nonblock) {
    tcp_fd = net.nonblock_connect(peer_addr, opts.connect_bind_addr);
  } else {
    tcp_fd = net.connect(peer_addr, opts.connect_bind_addr);
  }

  // TCP 启动失败时还没有可注册的握手事件。
  if (tcp_fd < 0) {
    return -errno;
  }

  // 在交换参数前应用延迟和接收缓冲区设置。
  int r = net.set_socket_options(tcp_fd, opts.nodelay, opts.rcbuf_size);
  // 设置失败立即关闭通道并清除描述符，避免析构重复关闭。
  if (r < 0) {
    ::close(tcp_fd);
    tcp_fd = -1;
    return -errno;
  }

  ldout(cct, 20) << __func__ << " tcp_fd: " << tcp_fd << dendl;
  // 按对端地址族设置控制连接的优先级。
  net.set_priority(tcp_fd, opts.priority, peer_addr.get_family());
  r = 0;
  // 非阻塞路径在首次读写就绪时继续握手。
  if (opts.nonblock) {
    worker->center.create_file_event(tcp_fd, EVENT_READABLE | EVENT_WRITABLE , established_handler);
  } else {
    // 同步路径直接向调用者返回首包错误，无需另行通知。
    r = handle_connection_established(false);
  }
  return r;
}

// 首次就绪后撤销建连事件，成功发送参数才改为监听回复。
int RDMAConnectedSocketImpl::handle_connection_established(bool need_set_fault) {
  ldout(cct, 20) << __func__ << " start " << dendl;
  // delete read event
  // 同时撤销读写关注，避免持续可写导致重复发首包。
  worker->center.delete_file_event(tcp_fd, EVENT_READABLE | EVENT_WRITABLE);
  // 已完成连接后再次进入首包阶段视作状态异常。
  if (1 == connected) {
    ldout(cct, 1) << __func__ << " warnning: logic failed " << dendl;
    // 异步回调没有同步返回值的消费者，需要唤醒上层处理错误。
    if (need_set_fault) {
      fault();
    }
    return -1;
  }
  // send handshake msg to server
  // 首包尚不知道服务端队列号，以零标识第一次请求。
  qp->get_local_cm_meta().peer_qpn = 0;
  // 通过 TCP 发送本地地址、队列号和初始包序号。
  int r = qp->send_cm_meta(cct, tcp_fd);
  // 首包失败时不再安装等待服务端回复的读事件。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " send handshake msg failed." << r << dendl;
    // 由事件触发时把发送失败转成连接错误。
    if (need_set_fault) {
      fault();
    }
    return r;
  }
  // 后续只在有对端参数可读时继续。
  worker->center.create_file_event(tcp_fd, EVENT_READABLE, read_handler);
  ldout(cct, 20) << __func__ << " finish " << dendl;
  return 0;
}

// 根据角色和报文中回填的队列号区分握手阶段。
void RDMAConnectedSocketImpl::handle_connection() {
  ldout(cct, 20) << __func__ << " QP: " << local_qpn << " tcp_fd: " << tcp_fd << " notify_fd: " << notify_fd << dendl;
  // 正数代表读到完整记录，零表示 TCP 对端已经关闭。
  int r = qp->recv_cm_meta(cct, tcp_fd);
  if (r <= 0) {
    // 仅暂时无数据时保留读事件等待下次机会。
    if (r != -EAGAIN) {
      dispatcher->perf_logger->inc(l_msgr_rdma_handshake_errors);
      ldout(cct, 1) << __func__ << " recv handshake msg failed." << dendl;
      // 断开、短读或其他错误都唤醒上层检查连接。
      fault();
    }
    return;
  }

  // 连接完成后又收到完整握手记录会触发故障。
  if (1 == connected) {
    ldout(cct, 1) << __func__ << " warnning: logic failed: read len: " << r << dendl;
    fault();
    return;
  }

  // 客户端从服务端回复取得配置本端所需的参数。
  if (!is_server) {// first time: cm meta sync + ack from server
    // 尚未连接时激活队列对，状态转换失败会触发断言。
    if (!connected) {
      r = activate();
      ceph_assert(!r);
    }
    // 先通知上层本地状态变化，再尝试发送最后的握手确认。
    notify();
    // 回送带服务端队列号的记录，此确认只用于建连。
    r = qp->send_cm_meta(cct, tcp_fd);
    // 即使已经发出就绪通知，末次写失败仍会记录连接错误。
    if (r < 0) {
      ldout(cct, 1) << __func__ << " send client ack failed." << dendl;
      dispatcher->perf_logger->inc(l_msgr_rdma_handshake_errors);
      fault();
    }
  } else {
    // 服务端用零值识别客户端尚未获知本端队列号的首包。
    if (qp->get_peer_cm_meta().peer_qpn == 0) {// first time: cm meta sync from client
      // 已激活时直接忽略重复首包，不再次修改队列对。
      if (active) {
        ldout(cct, 10) << __func__ << " server is already active." << dendl;
        return ;
      }
      // 先建立收发路径，再向客户端公布服务端参数。
      r = activate();
      ceph_assert(!r);
      // 回复中带上刚收到的客户端队列号。
      r = qp->send_cm_meta(cct, tcp_fd);
      // 回复失败后终止本轮握手，不能放行暂存数据。
      if (r < 0) {
        ldout(cct, 1) << __func__ << " server ack failed." << dendl;
        dispatcher->perf_logger->inc(l_msgr_rdma_handshake_errors);
        fault();
        return ;
      }
    } else { // second time: cm meta ack from client
      // 此处以非零回填值判定收到末次确认，未逐值比对队列号。
      connected = 1;
      ldout(cct, 10) << __func__ << " handshake of rdma is done. server connected: " << connected << dendl;
      //cleanup();
      // 服务端现在可以提交握手前接管的发送数据。
      submit(false);
      // 通知工作线程继续上层协议处理。
      notify();
    }
  }
}

// 把已完成的接收块作为连续字节流交给上层协议。
ssize_t RDMAConnectedSocketImpl::read(char* buf, size_t len)
{
  eventfd_t event_val = 0;
  // 消耗累积通知次数，实际可读字节由接收块决定。
  int r = eventfd_read(notify_fd, &event_val);
  ldout(cct, 20) << __func__ << " notify_fd : " << event_val << " in " << local_qpn
                 << " r = " << r << dendl;

  // 队列对尚未激活时先返回暂不可读，即使已有通知。
  if (!active) {
    ldout(cct, 1) << __func__ << " when ib not active. len: " << len << dendl;
    return -EAGAIN;
  }

  // 服务端激活到收到末次确认之间仍需等待。
  if (0 == connected) {
    ldout(cct, 1) << __func__ << " when ib not connected. len: " << len <<dendl;
    return -EAGAIN;
  }
  ssize_t read = 0;
  // 先取出已到达的数据，让错误在没有可交付字节时再返回。
  read = read_buffers(buf,len);

  // 前面已拦截未连接状态，若状态不变就不会进入此补偿分支。
  if (is_server && connected == 0) {
    ldout(cct, 20) << __func__ << " we do not need last handshake, QP: " << local_qpn << " peer QP: " << peer_qpn << dendl;
    connected = 1; //if so, we don't need the last handshake
    cleanup();
    submit(false);
  }

  // 部分读取后重新通知，避免剩余数据一直等到下次硬件完成。
  if (!buffers.empty()) {
    notify();
  }

  // 同批数据和关闭信号并存时优先返回已读字节。
  if (read == 0 && error)
    return -error;
  // 暂无数据且没有错误时让事件循环稍后再读。
  return read == 0 ? -EAGAIN : read;
}

// 将完成记录转换为带有效字节边界的接收块。
void RDMAConnectedSocketImpl::buffer_prefetch(void)
{
  std::vector<ibv_wc> cqe;
  // 先在锁内交换记录，随后在工作线程逐项消费。
  get_wc(cqe);
  // 空批次不改变之前未读完的缓冲区。
  if(cqe.empty())
    return;

  // 按调度器交付顺序处理，保持同一连接内的字节次序。
  for(size_t i = 0; i < cqe.size(); ++i) {
    ibv_wc* response = &cqe[i];
    // 失败记录应已由调度器分流并回收。
    ceph_assert(response->status == IBV_WC_SUCCESS);
    // 投递接收时保存的指针可直接找回承载数据的块。
    Chunk* chunk = reinterpret_cast<Chunk *>(response->wr_id);
    // 以设备报告的实际字节数限定本轮可读范围。
    chunk->prepare_read(response->byte_len);

    // 零长度接收代表对端关闭，不向协议层交付空消息。
    if (chunk->get_size() == 0) {
      chunk->reset_read_chunk();
      dispatcher->perf_logger->inc(l_msgr_rdma_rx_fin);
      // 已连接时记录重置错误，允许先读完其他块。
      if (connected) {
        error = ECONNRESET;
        ldout(cct, 20) << __func__ << " got remote close msg..." << dendl;
      }
      // 关闭标记没有有效载荷，可立即归还。
      dispatcher->post_chunk_to_pool(chunk);
      continue;
    } else {
      // 非空块追加到旧数据之后，读尽前不能复用。
      buffers.push_back(chunk);
      ldout(cct, 25) << __func__ << " buffers add a chunk: " << chunk->get_offset() << ":" << chunk->get_bound() << dendl;
    }
  }
  worker->perf_logger->inc(l_msgr_rdma_rx_chunks, cqe.size());
}

// 一次读取可跨越多个接收块，也可停在块内。
ssize_t RDMAConnectedSocketImpl::read_buffers(char* buf, size_t len)
{
  size_t read_size = 0, tmp = 0;
  // 先把新到完成追加到上次剩余数据之后。
  buffer_prefetch();
  auto pchunk = buffers.begin();
  // 从最早未读块开始，直到填满目标或耗尽数据。
  while (pchunk != buffers.end()) {
    // 输出位置和剩余容量都按此前已复制的字节数调整。
    tmp = (*pchunk)->read(buf + read_size, len - read_size);
    read_size += tmp;
    ldout(cct, 25) << __func__ << " read chunk " << *pchunk << " bytes length" << tmp << " offset: "
                   << (*pchunk)->get_offset() << " ,bound: " << (*pchunk)->get_bound() << dendl;

    // 只有有效载荷耗尽才释放此块并推进迭代器。
    if ((*pchunk)->get_size() == 0) {
      (*pchunk)->reset_read_chunk();
      // 将读完的块退回注册池，供后续接收请求复用。
      dispatcher->post_chunk_to_pool(*pchunk);
      // 利用刚释放的块重试之前未能投递的接收请求。
      update_post_backlog();
      ldout(cct, 25) << __func__ << " read over one chunk " << dendl;
      pchunk++;
    }

    // 目标已满时保留当前未读部分的偏移。
    if (read_size == len) {
      break;
    }
  }

  // 只移除已经归还的前缀，部分读取的块仍在队首。
  buffers.erase(buffers.begin(), pchunk);
  ldout(cct, 25) << __func__ << " got " << read_size  << " bytes, buffers size: " << buffers.size() << dendl;
  worker->perf_logger->inc(l_msgr_rdma_rx_bytes, read_size);
  return read_size;
}

// 接管调用者的字节链，正返回值只表示本层已接收这些字节。
ssize_t RDMAConnectedSocketImpl::send(ceph::buffer::list &bl, bool more)
{
  // 错误已知时在转移缓冲区所有权前返回。
  if (error) {
    // 已停用的发送端报告管道断开，仍激活时返回记录的错误。
    if (!active)
      return -EPIPE;
    return -error;
  }
  size_t bytes = bl.length();
  // 空字节链不会触发零长度的关闭请求。
  if (!bytes)
    return 0;
  {
    // 与提交路径共用锁，使追加和选择待发前缀互斥。
    std::lock_guard l{lock};
    // 把原链内容移入连接的等待队列，调用者无需再保留原段。
    pending_bl.claim_append(bl);
    // 尚未完成握手也报告接管的长度，普通路径在建连后补交。
    if (!connected) {
      ldout(cct, 20) << __func__ << " fake send to upper, QP: " << local_qpn << dendl;
      return bytes;
    }
  }
  ldout(cct, 20) << __func__ << " QP: " << local_qpn << dendl;
  // 释放追加时的锁后再进入会自行取锁的提交路径。
  ssize_t r = submit(more);
  // 注册块不足由工作线程安排重试，其他负值直接传给上层。
  if (r < 0 && r != -EAGAIN)
    return r;
  return bytes;
}

// 将一段普通缓冲区顺序复制到新取得的注册发送块中。
size_t RDMAConnectedSocketImpl::tx_copy_chunk(std::vector<Chunk*> &tx_buffers,
    size_t req_copy_len, decltype(std::cbegin(pending_bl.buffers()))& start,
    const decltype(std::cbegin(pending_bl.buffers()))& end)
{
  // 调用者必须提供非空的半开迭代区间。
  ceph_assert(start != end);
  // 本次申请追加到已有发送块之后，从新块开始写。
  auto chunk_idx = tx_buffers.size();
  // 工作线程按字节数领块，容量不足时还会登记等待重试的连接。
  if (0 == worker->get_reged_mem(this, tx_buffers, req_copy_len)) {
    ldout(cct, 1) << __func__ << " no enough buffers in worker " << worker << dendl;
    worker->perf_logger->inc(l_msgr_rdma_tx_no_mem);
    return 0;
  }

  // 至少取得一块才可按原向量长度索引。
  Chunk *current_chunk = tx_buffers[chunk_idx];
  size_t write_len = 0;
  // 外层逐段读取源链，内层允许同一段跨越多个注册块。
  while (start != end) {
    const uintptr_t addr = reinterpret_cast<uintptr_t>(start->c_str());

    size_t slice_write_len = 0;
    // 段内偏移只累计本段实际写入的长度。
    while (slice_write_len < start->length()) {
      // 写入量受当前块尾部剩余空间限制。
      size_t real_len = current_chunk->write((char*)addr + slice_write_len, start->length() - slice_write_len);

      // 分开维护段内位置、总复制量和整个区间的剩余字节。
      slice_write_len += real_len;
      write_len += real_len;
      req_copy_len -= real_len;

      // 当前块写满后才切换到下一个注册块。
      if (current_chunk->full()) {
        // 所有块耗尽时返回已复制前缀，可能停在源段中间。
        if (++chunk_idx == tx_buffers.size())
          return write_len;
        current_chunk = tx_buffers[chunk_idx];
      }
    }

    // 整段处理完才推进调用者传入的起点。
    ++start;
  }
  // 正常遍历到底时应已覆盖请求的全部字节。
  ceph_assert(req_copy_len == 0);
  return write_len;
}

// 按序准备等待链的可发送前缀，此实现不根据 more 推迟投递。
ssize_t RDMAConnectedSocketImpl::submit(bool more)
{
  // 已出错时保留等待链并向重试者报告失败。
  if (error)
    return -error;
  // 持锁贯穿选段、裁剪和投递，防止并发追加改变迭代器和顺序。
  std::lock_guard l{lock};
  size_t bytes = pending_bl.length();
  ldout(cct, 20) << __func__ << " we need " << bytes << " bytes. iov size: "
                 << pending_bl.get_num_buffers() << dendl;
  // 握手结束触发的补交可能没有任何暂存数据。
  if (!bytes)
    return 0;

  std::vector<Chunk*> tx_buffers;
  auto it = std::cbegin(pending_bl.buffers());
  auto copy_start = it;
  size_t total_copied = 0, wait_copy_len = 0;
  // 逐段区分已注册的发送内存与需要复制的普通内存。
  while (it != pending_bl.buffers().end()) {
    // 按底层分配地址判断该段是否来自发送池。
    if (ib->is_tx_buffer(it->raw_c_str())) {
      // 遇到可直接使用的块，必须先准备排在它之前的普通数据。
      if (wait_copy_len) {
        size_t copied = tx_copy_chunk(tx_buffers, wait_copy_len, copy_start, it);
        total_copied += copied;
        // 普通段只复制了一部分就停止收集，不能让后续块越过缺口。
        if (copied < wait_copy_len)
          goto sending;
        wait_copy_len = 0;
      }
      // 直接引用前要求复制起点已追上当前段。
      ceph_assert(copy_start == it);
      // 由池内地址反查块描述符，后续按块自身的写偏移投递。
      tx_buffers.push_back(ib->get_tx_chunk_by_buffer(it->raw_c_str()));
      // 直接使用的段也计入可从等待链移除的字节数。
      total_copied += it->length();
      ++copy_start;
    } else {
      // 合并相邻普通段的申请量，遇到注册段或链尾再复制。
      wait_copy_len += it->length();
    }
    ++it;
  }
  // 链尾没有下一个注册段触发复制，需要单独收尾。
  if (wait_copy_len)
    total_copied += tx_copy_chunk(tx_buffers, wait_copy_len, copy_start, it);

 sending:
  // 一个字节都未准备好时不裁剪等待链。
  if (total_copied == 0)
    return -EAGAIN;
  ceph_assert(total_copied <= pending_bl.length());
  ceph::buffer::list swapped;
  // 仅能准备前缀时，把剩余后缀留作下次提交的起点。
  if (total_copied < pending_bl.length()) {
    worker->perf_logger->inc(l_msgr_rdma_tx_parital_mem);
    // 从已准备字节之后切出后缀，再交换回连接持有的链。
    pending_bl.splice(total_copied, pending_bl.length() - total_copied, &swapped);
    pending_bl.swap(swapped);
  } else {
    // 整批已转由发送块承载，在投递前清空原链。
    pending_bl.clear();
  }

  ldout(cct, 20) << __func__ << " left bytes: " << pending_bl.length() << " in buffers "
                 << pending_bl.get_num_buffers() << " tx chunks " << tx_buffers.size() << dendl;

  // 投递失败直接返回，此处不会把此前移除的前缀放回等待链。
  int r = post_work_request(tx_buffers);
  if (r < 0)
    return r;

  ldout(cct, 20) << __func__ << " finished sending " << total_copied << " bytes." << dendl;
  // 仍有后缀时通知重试路径继续等待可用发送块。
  return pending_bl.length() ? -EAGAIN : 0;
}

// 每块构造一个带完成通知的发送请求，再将整链交给网卡。
int RDMAConnectedSocketImpl::post_work_request(std::vector<Chunk*> &tx_buffers)
{
  ldout(cct, 20) << __func__ << " QP: " << local_qpn << " " << tx_buffers[0] << dendl;
  auto current_buffer = tx_buffers.begin();
  ibv_sge isge[tx_buffers.size()];
  uint32_t current_sge = 0;
  ibv_send_wr iswr[tx_buffers.size()];
  uint32_t current_swr = 0;
  ibv_send_wr* pre_wr = NULL;

  // FIPS zeroization audit 20191115: these memsets are not security related.
  memset(iswr, 0, sizeof(iswr));
  memset(isge, 0, sizeof(isge));
 
  // 按准备顺序一一配对数据段和工作请求。
  while (current_buffer != tx_buffers.end()) {
    // 使用注册块首地址及已写字节数，末块可能未填满。
    isge[current_sge].addr = reinterpret_cast<uint64_t>((*current_buffer)->buffer);
    isge[current_sge].length = (*current_buffer)->get_offset();
    // 本地键必须来自覆盖该发送地址的注册区域。
    isge[current_sge].lkey = (*current_buffer)->mr->lkey;
    ldout(cct, 25) << __func__ << " sending buffer: " << *current_buffer << " length: " << isge[current_sge].length  << dendl;

    // 发送完成时调度器凭这个编号找回需要归还的块。
    iswr[current_swr].wr_id = reinterpret_cast<uint64_t>(*current_buffer);
    iswr[current_swr].next = NULL;
    iswr[current_swr].sg_list = &isge[current_sge];
    iswr[current_swr].num_sge = 1;
    // 双边发送需要对端已投递接收请求。
    iswr[current_swr].opcode = IBV_WR_SEND;
    // 每个块都请求完成记录，以便逐块回收。
    iswr[current_swr].send_flags = IBV_SEND_SIGNALED;

    // 字节统计在投递之前增加，不能据此判断发送成功。
    worker->perf_logger->inc(l_msgr_rdma_tx_bytes, isge[current_sge].length);
    // 从第二个请求起连接前驱，本次请求暂作链尾。
    if (pre_wr)
      pre_wr->next = &iswr[current_swr];
    pre_wr = &iswr[current_swr];
    ++current_sge;
    ++current_swr;
    ++current_buffer;
  }

  ibv_send_wr *bad_tx_work_request = nullptr;
  // 一次提交整条链，失败时没有按首个失败请求重建待发后缀。
  if (ibv_post_send(qp->get_qp(), iswr, &bad_tx_work_request)) {
    ldout(cct, 1) << __func__ << " failed to send data"
                  << " (most probably should be peer not ready): "
                  << cpp_strerror(errno) << dendl;
    worker->perf_logger->inc(l_msgr_rdma_tx_failed);
    return -errno;
  }
  // 投递成功后仍需等待发送完成队列才能复用这些块。
  worker->perf_logger->inc(l_msgr_rdma_tx_chunks, tx_buffers.size());
  ldout(cct, 20) << __func__ << " qp state is " << get_qp_state() << dendl;
  return 0;
}

// 用无数据段的发送请求通知对端关闭字节流。
void RDMAConnectedSocketImpl::fin() {
  ibv_send_wr wr;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&wr, 0, sizeof(wr));

  // 完成编号指向队列对，调度器据此区分关闭请求和普通数据块。
  wr.wr_id = reinterpret_cast<uint64_t>(qp);
  wr.num_sge = 0;
  wr.opcode = IBV_WR_SEND;
  wr.send_flags = IBV_SEND_SIGNALED;
  ibv_send_wr* bad_tx_work_request = nullptr;
  // 关闭通知投递失败只计错返回，本地关闭仍会继续。
  if (ibv_post_send(qp->get_qp(), &wr, &bad_tx_work_request)) {
    ldout(cct, 1) << __func__ << " failed to send message="
                  << " ibv_post_send failed(most probably should be peer not ready): "
                  << cpp_strerror(errno) << dendl;
    worker->perf_logger->inc(l_msgr_rdma_tx_failed);
    return ;
  }
}

// 先停用握手回调，再由事件中心撤销监听。
void RDMAConnectedSocketImpl::cleanup() {
  // 只有已取得 TCP 描述符时才进入读处理器清理分支。
  if (read_handler && tcp_fd >= 0) {
    (static_cast<C_handle_connection_read*>(read_handler))->close();
    // 同线程直接执行，跨线程等待事件删除完毕才继续释放处理器。
    worker->center.submit_to(worker->center.get_id(), [this]() {
      worker->center.delete_file_event(tcp_fd, EVENT_READABLE | EVENT_WRITABLE);
    }, false);
    delete read_handler;
    read_handler = nullptr;
  }
  // 建连处理器的释放不依赖 TCP 描述符是否创建成功。
  if (established_handler) {
    (static_cast<C_handle_connection_established*>(established_handler))->close();
    delete established_handler;
    established_handler = nullptr;
  }
}

// 通过每连接的事件计数器唤醒上层，具体原因由状态和完成列表提供。
void RDMAConnectedSocketImpl::notify()
{
  eventfd_t event_val = 1;
  // 每次写入一份通知，多个事件可以合并为一次读取。
  int r = eventfd_write(notify_fd, event_val);
  ceph_assert(r == 0);
}

// 正常停用时尝试通知对端，随后阻止继续发送。
void RDMAConnectedSocketImpl::shutdown()
{
  // 已记录错误时跳过关闭报文，避免重复投递。
  if (!error)
    fin();
  error = ECONNRESET;
  active = false;
}

// 关闭逻辑连接，描述符与队列对的回收留给析构。
void RDMAConnectedSocketImpl::close()
{
  // 首次无错关闭才尝试发送零长度标记。
  if (!error)
    fin();
  error = ECONNRESET;
  active = false;
}

// 按地址族将套接字优先级设置交给网络辅助层。
void RDMAConnectedSocketImpl::set_priority(int sd, int prio, int domain) {
    ceph::NetHandler net(cct);
    net.set_priority(sd, prio, domain);
}

// 记录重置并唤醒等待者，故障路径也会让连接检查离开等待态。
void RDMAConnectedSocketImpl::fault()
{
  ldout(cct, 1) << __func__ << " tcp fd " << tcp_fd << dendl;
  error = ECONNRESET;
  // 此处置一是为了结束连接等待，不能单凭它认定握手成功。
  connected = 1;
  notify();
}

// 接管服务端接受的 TCP 描述符并安排首次握手读取。
void RDMAConnectedSocketImpl::set_accept_fd(int sd)
{
  tcp_fd = sd;
  // 在派发事件前设置角色，决定首条参数记录的解释方式。
  is_server = true;
  // 强制异步提交到连接所属工作线程，返回时监听可能尚未安装。
  worker->center.submit_to(worker->center.get_id(), [this]() {
			   worker->center.create_file_event(tcp_fd, EVENT_READABLE, read_handler);
			   }, true);
}

// 记录本轮申请数与实际补投数之差，单位为接收请求。
void RDMAConnectedSocketImpl::post_chunks_to_rq(int num)
{
  // 每次接收完成后按实际补投条数累加缺口，读线程也会更新此计数。
  post_backlog += num - ib->post_chunks_to_rq(num, qp);
}

// 读完一个接收块后尝试补投累计欠缺的请求。
void RDMAConnectedSocketImpl::update_post_backlog()
{
  // 有欠账才再次申请，避免对空请求分配描述符。
  if (post_backlog)
    // 若期间数值不变，欠三条且只补投一条时，此式将计数更新为一。
    post_backlog -= post_backlog - dispatcher->post_chunks_to_rq(post_backlog, qp);
}
