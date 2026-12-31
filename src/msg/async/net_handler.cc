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

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#include "net_handler.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/compat.h"
#include "include/sock_compat.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "NetHandler "

#ifndef SMCPROTO_SMC
  #define SMCPROTO_SMC           0       /* SMC protocol, IPv4 */
  #define SMCPROTO_SMC6          1       /* SMC protocol, IPv6 */
#endif

namespace ceph{

// 创建流描述符，成功后将关闭责任交给调用者。
int NetHandler::create_socket(int domain, bool reuse_addr)
{
  int s;
  int r = 0;
  // 默认选择 TCP，支持 SMC 且请求启用时按原地址族区分两种协议号。
  int protocol = IPPROTO_TCP;

#if defined(AF_SMC)
  if (this->try_smc) {
    /* check if socket is eligible for AF_SMC */
    if (domain == AF_INET || domain == AF_INET6) {
      if (domain == AF_INET)
        protocol = SMCPROTO_SMC;
      else /* AF_INET6 */
        protocol = SMCPROTO_SMC6;
      domain = AF_SMC;
    }
  }
#endif

  // 创建时设为执行新程序后关闭，失败时尚无描述符需要回收。
  if ((s = socket_cloexec(domain, SOCK_STREAM, protocol)) == -1) {
    // 在日志调用前保存套接字错误，向上返回负值。
    r = ceph_sock_errno();
    lderr(cct) << __func__ << " couldn't create socket " << cpp_strerror(r) << dendl;
    return -r;
  }

// 非 FreeBSD 路径按需启用地址复用，设置失败会关闭新描述符并返回原错误。
#if !defined(__FreeBSD__)
  /* Make sure connection-intensive things like the benchmark
   * will be able to close/open sockets a zillion of times */
  if (reuse_addr) {
    int on = 1;
    if (::setsockopt(s, SOL_SOCKET, SO_REUSEADDR, (SOCKOPT_VAL_TYPE)&on, sizeof(on)) == -1) {
      r = ceph_sock_errno();
      lderr(cct) << __func__ << " setsockopt SO_REUSEADDR failed: "
                 << strerror(r) << dendl;
      compat_closesocket(s);
      return -r;
    }
  }
#endif

  // 只有请求的创建步骤都通过才移交描述符。
  return s;
}

// 切换非阻塞模式，失败后的描述符清理由调用方负责。
int NetHandler::set_nonblock(int sd)
{
  int r = 0;
// 其他平台先取旧标志再叠加非阻塞位，任一步失败都返回负错误码。
// Windows 用控制命令切换模式，失败分支取调用返回值的相反数。
#ifdef _WIN32
  ULONG mode = 1;
  r = ioctlsocket(sd, FIONBIO, &mode);
  if (r) {
    lderr(cct) << __func__ << " ioctlsocket(FIONBIO) failed: " << r
                           << " " << WSAGetLastError() << dendl;
    return -r;
  }
#else
  int flags;

  /* Set the socket nonblocking.
   * Note that fcntl(2) for F_GETFL and F_SETFL can't be
   * interrupted by a signal. */
  if ((flags = fcntl(sd, F_GETFL)) < 0 ) {
    r = ceph_sock_errno();
    lderr(cct) << __func__ << " fcntl(F_GETFL) failed: " << cpp_strerror(r) << dendl;
    return -r;
  }
  if (fcntl(sd, F_SETFL, flags | O_NONBLOCK) < 0) {
    r = ceph_sock_errno();
    lderr(cct) << __func__ << " fcntl(F_SETFL,O_NONBLOCK): " << cpp_strerror(r) << dendl;
    return -r;
  }
#endif

  return 0;
}

// 逐项尝试传输选项，某一项失败仍会继续设置后续选项。
int NetHandler::set_socket_options(int sd, bool nodelay, int size)
{
  int r = 0;
  // disable Nagle algorithm?
  // 仅在请求低延迟时禁用小包合并等待。
  if (nodelay) {
    int flag = 1;
    r = ::setsockopt(sd, IPPROTO_TCP, TCP_NODELAY, (SOCKOPT_VAL_TYPE)&flag, sizeof(flag));
    // 将系统调用失败转换成套接字错误号供记录和返回。
    if (r < 0) {
      r = ceph_sock_errno();
      ldout(cct, 0) << "couldn't set TCP_NODELAY: " << cpp_strerror(r) << dendl;
    }
  }
  // 非零值按字节请求接收缓冲区，零值保留系统默认值。
  if (size) {
    r = ::setsockopt(sd, SOL_SOCKET, SO_RCVBUF, (SOCKOPT_VAL_TYPE)&size, sizeof(size));
    // 保存本次失败原因，后面的选项仍可能覆盖返回状态。
    if (r < 0)  {
      r = ceph_sock_errno();
      ldout(cct, 0) << "couldn't set SO_RCVBUF to " << size << ": " << cpp_strerror(r) << dendl;
    }
  }

  // 支持时额外抑制断开连接上写入产生的信号。
  // block ESIGPIPE
#ifdef CEPH_USE_SO_NOSIGPIPE
  int val = 1;
  r = ::setsockopt(sd, SOL_SOCKET, SO_NOSIGPIPE, (SOCKOPT_VAL_TYPE)&val, sizeof(val));
  if (r) {
    r = ceph_sock_errno();
    ldout(cct,0) << "couldn't set SO_NOSIGPIPE: " << cpp_strerror(r) << dendl;
  }
#endif
  // 返回最后一次尝试的状态，后项成功可能覆盖先前错误。
  return -r;
}

// 平台支持时先设置地址族对应的流量类别，再设置本地套接字优先级。
void NetHandler::set_priority(int sd, int prio, int domain)
{
// 支持流量类别时按地址族写入固定的 CS6 值，未知地址族会提前返回。
// 负优先级或缺少平台接口时直接返回，设置失败只记录错误。
#ifdef SO_PRIORITY
  if (prio < 0) {
    return;
  }
  int r = -1;
#ifdef IPTOS_CLASS_CS6
  int iptos = IPTOS_CLASS_CS6;
  switch (domain) {
  case AF_INET:
    r = ::setsockopt(sd, IPPROTO_IP, IP_TOS, (SOCKOPT_VAL_TYPE)&iptos, sizeof(iptos));
    break;
  case AF_INET6:
    r = ::setsockopt(sd, IPPROTO_IPV6, IPV6_TCLASS, (SOCKOPT_VAL_TYPE)&iptos, sizeof(iptos));
    break;
  default:
    lderr(cct) << "couldn't set ToS of unknown family (" << domain << ")"
	       << " to " << iptos << dendl;
    return;
  }
  if (r < 0) {
    r = ceph_sock_errno();
    ldout(cct,0) << "couldn't set TOS to " << iptos
		 << ": " << cpp_strerror(r) << dendl;
  }

#endif	// IPTOS_CLASS_CS6
  // setsockopt(IPTOS_CLASS_CS6) sets the priority of the socket as 0.
  // See http://goo.gl/QWhvsD and http://goo.gl/laTbjT
  // We need to call setsockopt(SO_PRIORITY) after it.
  r = ::setsockopt(sd, SOL_SOCKET, SO_PRIORITY, (SOCKOPT_VAL_TYPE)&prio, sizeof(prio));
  if (r < 0) {
    r = ceph_sock_errno();
    ldout(cct, 0) << __func__ << " couldn't set SO_PRIORITY to " << prio
		  << ": " << cpp_strerror(r) << dendl;
  }
#else
  return;
#endif	// SO_PRIORITY
}

// 统一处理主动建连，移交前发生致命错误由本函数关闭套接字。
int NetHandler::generic_connect(const entity_addr_t& addr, const entity_addr_t &bind_addr, bool nonblock)
{
  int ret;
  // 以目标地址族创建流，创建失败则直接透传负错误码。
  int s = create_socket(addr.get_family());
  if (s < 0)
    return s;

  // 异步路径须在发起连接之前切换非阻塞模式。
  if (nonblock) {
    ret = set_nonblock(s);
    // 模式设置返回负值时放弃该描述符，避免继续发起连接。
    if (ret < 0) {
      compat_closesocket(s);
      return ret;
    }
  }

  // 主动连接按全局配置尝试调优，这里没有用返回值阻止连接。
  set_socket_options(s, cct->_conf->ms_tcp_nodelay, cct->_conf->ms_tcp_rcvbuf);

  {
    // 复制本地地址，块内修改端口不会影响块外的远端目标。
    entity_addr_t addr = bind_addr;
    // 仅在配置要求且提供具体源地址时先行绑定。
    if (cct->_conf->ms_bind_before_connect && (!addr.is_blank_ip())) {
      // 只固定源地址，源端口由系统分配。
      addr.set_port(0);
      ret = ::bind(s, addr.get_sockaddr(), addr.get_sockaddr_len());
      // 绑定失败时保存错误并关闭描述符，不再尝试连接。
      if (ret < 0) {
        ret = ceph_sock_errno();
        ldout(cct, 2) << __func__ << " client bind error " << ", " << cpp_strerror(ret) << dendl;
        compat_closesocket(s);
        return -ret;
      }
    }
  }

  // 离开局部作用域后使用原始目标地址发起连接。
  ret = ::connect(s, addr.get_sockaddr(), addr.get_sockaddr_len());
  if (ret < 0) {
    // 先保存平台错误号，再判断是否可以交给事件循环继续。
    ret = ceph_sock_errno();
    // Windows can return WSAEWOULDBLOCK (converted to EAGAIN).
    // 仅非阻塞请求可把这两种等待状态当作有效描述符返回。
    if ((ret == EINPROGRESS || ret == EAGAIN) && nonblock)
      return s;

    ldout(cct, 10) << __func__ << " connect: " << cpp_strerror(ret) << dendl;
    // 其他错误不移交描述符，关闭后返回原连接错误。
    compat_closesocket(s);
    return -ret;
  }

  // 同步完成时也返回描述符，由上层继续消息协议握手。
  return s;
}

// 在同一描述符上再次调用连接接口，区分已连通、仍等待和失败。
int NetHandler::reconnect(const entity_addr_t &addr, int sd)
{
  int r = 0;
  int ret = ::connect(sd, addr.get_sockaddr(), addr.get_sockaddr_len());

  // 已连接错误等价于成功，不必另建套接字。
  if (ret < 0 && ceph_sock_errno() != EISCONN) {
    r = ceph_sock_errno();
    ldout(cct, 10) << __func__ << " reconnect: " << r
                   << " " << strerror(r) << dendl;
    // 返回一让 POSIX 包装层转换为尚未连通，等待下一次事件。
    if (r == EINPROGRESS || r == EALREADY || r == EAGAIN)
      return 1;
    // 其余错误交给连接状态机收尾，这里不关闭借入的描述符。
    return -r;
  }

  // 返回零表示传输连通，包装层会将其转换为正值。
  return 0;
}

// 阻塞调用不会把正在连接当作成功返回。
int NetHandler::connect(const entity_addr_t &addr, const entity_addr_t& bind_addr)
{
  return generic_connect(addr, bind_addr, false);
}

// 非阻塞调用允许将后续进度检查交给工作线程。
int NetHandler::nonblock_connect(const entity_addr_t &addr, const entity_addr_t& bind_addr)
{
  return generic_connect(addr, bind_addr, true);
}


}
