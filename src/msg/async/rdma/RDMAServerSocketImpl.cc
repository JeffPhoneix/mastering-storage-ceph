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

#include "msg/async/net_handler.h"
#include "RDMAStack.h"

#include "include/compat.h"
#include "include/sock_compat.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << " RDMAServerSocketImpl "

// 保存监听地址类型和槽位，接入连接复用设备及完成调度器。
RDMAServerSocketImpl::RDMAServerSocketImpl(
  CephContext *cct, std::shared_ptr<Infiniband>& ib,
  std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
  RDMAWorker *w, entity_addr_t& a, unsigned slot)
  : ServerSocketImpl(a.get_type(), slot),
    cct(cct), net(cct), server_setup_socket(-1), ib(ib),
    dispatcher(rdma_dispatcher), worker(w), sa(a)
{
}

// 为普通队列对参数交换建立非阻塞 TCP 监听端。
int RDMAServerSocketImpl::listen(entity_addr_t &sa, const SocketOptions &opt)
{
  int rc = 0;
  // 按监听地址族创建允许地址复用的套接字。
  server_setup_socket = net.create_socket(sa.get_family(), true);
  // 创建失败尚无描述符需要关闭，直接向上返回错误。
  if (server_setup_socket < 0) {
    rc = -errno;
    lderr(cct) << __func__ << " failed to create server socket: "
               << cpp_strerror(errno) << dendl;
    return rc;
  }

  // 使接入循环在待接连接耗尽时能立即返回。
  rc = net.set_nonblock(server_setup_socket);
  // 从取得描述符开始，设置失败都要走统一关闭路径。
  if (rc < 0) {
    goto err;
  }

  // 对握手通道应用延迟和接收缓冲区配置。
  rc = net.set_socket_options(server_setup_socket, opt.nodelay, opt.rcbuf_size);
  // 配置失败时不继续绑定地址。
  if (rc < 0) {
    goto err;
  }

  // 按实际地址族对应的长度绑定本地端点。
  rc = ::bind(server_setup_socket, sa.get_sockaddr(), sa.get_sockaddr_len());
  // 保存系统调用错误，避免后续关闭覆盖失败原因。
  if (rc < 0) {
    rc = -errno;
    ldout(cct, 10) << __func__ << " unable to bind to " << sa.get_sockaddr()
                   << " on port " << sa.get_port() << ": " << cpp_strerror(errno) << dendl;
    goto err;
  }

  // 配置限制的是待接受的 TCP 连接数，与接收工作请求数无关。
  rc = ::listen(server_setup_socket, cct->_conf->ms_tcp_listen_backlog);
  // 监听失败即使已成功绑定也必须释放端点。
  if (rc < 0) {
    rc = -errno;
    lderr(cct) << __func__ << " unable to listen on " << sa << ": " << cpp_strerror(errno) << dendl;
    goto err;
  }

  ldout(cct, 20) << __func__ << " bind to " << sa.get_sockaddr() << " on port " << sa.get_port()  << dendl;
  return 0;

err:
  // 关闭半初始化的监听端并用负值标记不可用。
  ::close(server_setup_socket);
  server_setup_socket = -1;
  return rc;
}

// 接受控制连接，交付的套接字还要异步完成队列对握手。
int RDMAServerSocketImpl::accept(ConnectedSocket *sock, const SocketOptions &opt, entity_addr_t *out, Worker *w)
{
  ldout(cct, 15) << __func__ << dendl;

  ceph_assert(sock);

  sockaddr_storage ss;
  socklen_t slen = sizeof(ss);
  // 取出一条连接及其源地址，避免子程序继承新描述符。
  int sd = accept_cloexec(server_setup_socket, (sockaddr*)&ss, &slen);
  // 无待接连接等系统错误按负错误码交回接入循环。
  if (sd < 0) {
    return -errno;
  }

  // 新描述符单独设为非阻塞，握手读取不能阻塞工作线程。
  int r = net.set_nonblock(sd);
  // 尚无连接对象接管描述符，失败由本函数关闭。
  if (r < 0) {
    ::close(sd);
    return -errno;
  }

  // 将本次接入选项应用到新连接。
  r = net.set_socket_options(sd, opt.nodelay, opt.rcbuf_size);
  // 设置失败只关闭新描述符，监听端仍可继续接入。
  if (r < 0) {
    ::close(sd);
    return -errno;
  }

  ceph_assert(NULL != out); //out should not be NULL in accept connection

  // 地址类型沿用监听端，网络地址来自实际接受的对端。
  out->set_type(addr_type);
  out->set_sockaddr((sockaddr*)&ss);
  // 按对端地址族设置握手套接字优先级。
  net.set_priority(sd, opt.priority, out->get_family());

  // 接入方选定的工作线程负责这条连接的事件和重试队列。
  RDMAWorker *rw = dynamic_cast<RDMAWorker*>(w);
  RDMAConnectedSocketImpl* server;
  //Worker* w = dispatcher->get_stack()->get_worker();
  // 为新连接申请独立通知描述符和可靠队列对。
  server = new RDMAConnectedSocketImpl(cct, ib, dispatcher, rw);
  // Construction can fail under fd pressure (eventfd) or on queue pair creation.
  // Such a socket has fd() < 0 and/or a null qp; handing it back on the success
  // path would trip ceph_assert(socket.fd() >= 0) in AsyncConnection::accept.
  // Return an honest errno (fd-first, so eventfd exhaustion maps to -EMFILE rather
  // than -EIO) and free the half-built socket on its owning worker thread, where
  // ~RDMAConnectedSocketImpl's center.in_thread() assertion holds.
  // 在交付前排除两种半初始化状态。
  if (server->fd() < 0 || !server->get_qp()) {
    // 先查通知描述符，避免将描述符耗尽误报为队列对错误。
    int err = server->fd() < 0 ? -EMFILE : -EIO;
    lderr(cct) << __func__ << " failed to create connected socket: "
               << cpp_strerror(err) << dendl;
    // 同步回到所属线程析构，以便从该线程的待发送队列移除对象。
    rw->center.submit_to(rw->center.get_id(), [server]() { delete server; }, false);
    // 此时尚未调用接管接口，握手描述符必须由接入方释放。
    ::close(sd);
    return err;
  }
  // 转交描述符并安排读取客户端首条参数记录。
  server->set_accept_fd(sd);
  ldout(cct, 20) << __func__ << " accepted a new QP, tcp_fd: " << sd << dendl;
  // 将连接所有权移入上层套接字，成功返回不代表握手已完成。
  std::unique_ptr<RDMAConnectedSocketImpl> csi(server);
  *sock = ConnectedSocket(std::move(csi));

  return 0;
}

// 关闭监听入口，已接受的握手通道由各连接持有。
void RDMAServerSocketImpl::abort_accept()
{
  // 只对已成功取得且未在失败分支清除的描述符执行关闭。
  if (server_setup_socket >= 0)
    ::close(server_setup_socket);
}
