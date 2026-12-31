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

#include <sys/socket.h>
#include <netinet/tcp.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>

#include <algorithm>

#include "PosixStack.h"

#include "include/buffer.h"
#include "include/str_list.h"
#include "common/errno.h"
#include "common/strtol.h"
#include "common/dout.h"
#include "msg/Messenger.h"
#include "include/compat.h"
#include "include/sock_compat.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "PosixStack "

// 将一个流式套接字接入异步连接的读写和建连检查接口。
class PosixConnectedSocketImpl final : public ConnectedSocketImpl {
  // 借用创建套接字的工作线程所持网络辅助对象。
  ceph::NetHandler &handler;
  // 实际收发及注册文件事件使用同一描述符。
  int _fd;
  // 主动建连尚未完成时，用保存的对端地址再次检查连接。
  entity_addr_t sa;
  // 缓存传输层连接状态，协议握手还需由上层推进。
  bool connected;

 public:
  // 被动接入直接标为已连接，非阻塞主动连接从待检查状态开始。
  explicit PosixConnectedSocketImpl(ceph::NetHandler &h, const entity_addr_t &sa,
				    int f, bool connected)
      : handler(h), _fd(f), sa(sa), connected(connected) {}

  // 向连接状态机返回已连接、仍在进行或负错误码。
  int is_connected() override {
    // 已确认的套接字不再重复调用系统连接接口。
    if (connected)
      return 1;

    // 在原描述符上再次尝试连接，已连接错误也由辅助函数视为成功。
    int r = handler.reconnect(sa, _fd);
    // 辅助函数返回零时缓存成功，向上层转换为一。
    if (r == 0) {
      connected = true;
      return 1;
    // 确定失败时保留负错误码，供连接层识别拒绝等原因。
    } else if (r < 0) {
      return r;
    } else {
      // 辅助函数的正值表示仍在建连，返回零让上层继续等就绪事件。
      return 0;
    }
  }

  // 单次读取最多指定字节数，短读由连接层继续拼接。
  ssize_t read(char *buf, size_t len) override {
    #ifdef _WIN32
    ssize_t r = ::recv(_fd, buf, len, 0);
    #else
    ssize_t r = ::read(_fd, buf, len);
    #endif
    // 保留正字节数和零值，失败时将平台错误转换为负值。
    if (r < 0)
      r = -ceph_sock_errno();
    return r;
  }

  // 发送返回本地套接字接收的字节数，上层另查缓冲链剩余长度。
  // return the sent length
  // < 0 means error occurred
  // 非 Windows 路径每批最多取 IOV_MAX 段，后面还有分段或调用方提示时设置续发标志。
  // 每个向量元素借用原缓冲段的地址和长度，批次总字节数用来判断是否完整写出。
  // 每批遇中断重试，暂不可写则返回累计进度，短写后跳过完整段并调整首个残段的地址与长度。
  // 批次返回值计入已发字节，短于本批总长就停，正常返回前仅保留未发后缀供写事件续传。
  // 遇其他发送错误会在裁剪缓冲链之前返回，即使此前已有部分字节写入也不能据此推断未发送。
  // Windows 路径按段填充发送数组，仅在调用者提示还有数据时设置部分发送标志。
  // 系统调用成功后按输出字节数累计并裁剪已发前缀，失败时直接返回调用结果的相反数。
  #ifndef _WIN32
  static ssize_t do_sendmsg(int fd, struct msghdr &msg, unsigned len, bool more)
  {
    size_t sent = 0;
    while (1) {
      MSGR_SIGPIPE_STOPPER;
      ssize_t r;
      r = ::sendmsg(fd, &msg, MSG_NOSIGNAL | (more ? MSG_MORE : 0));
      if (r < 0) {
        int err = ceph_sock_errno();
        if (err == EINTR) {
          continue;
        } else if (err == EAGAIN) {
          break;
        }
        return -err;
      }

      sent += r;
      if (len == sent) break;

      while (r > 0) {
        if (msg.msg_iov[0].iov_len <= (size_t)r) {
          // drain this whole item
          r -= msg.msg_iov[0].iov_len;
          msg.msg_iov++;
          msg.msg_iovlen--;
        } else {
          msg.msg_iov[0].iov_base = (char *)msg.msg_iov[0].iov_base + r;
          msg.msg_iov[0].iov_len -= r;
          break;
        }
      }
    }
    return (ssize_t)sent;
  }

  ssize_t send(ceph::buffer::list &bl, bool more) override {
    size_t sent_bytes = 0;
    auto pb = std::cbegin(bl.buffers());
    uint64_t left_pbrs = bl.get_num_buffers();
    while (left_pbrs) {
      struct msghdr msg;
      struct iovec msgvec[IOV_MAX];
      uint64_t size = std::min<uint64_t>(left_pbrs, IOV_MAX);
      left_pbrs -= size;
      // FIPS zeroization audit 20191115: this memset is not security related.
      memset(&msg, 0, sizeof(msg));
      msg.msg_iovlen = size;
      msg.msg_iov = msgvec;
      unsigned msglen = 0;
      for (auto iov = msgvec; iov != msgvec + size; iov++) {
	iov->iov_base = (void*)(pb->c_str());
	iov->iov_len = pb->length();
	msglen += pb->length();
	++pb;
      }
      ssize_t r = do_sendmsg(_fd, msg, msglen, left_pbrs || more);
      if (r < 0)
        return r;

      // "r" is the remaining length
      sent_bytes += r;
      if (static_cast<unsigned>(r) < msglen)
        break;
      // only "r" == 0 continue
    }

    if (sent_bytes) {
      ceph::buffer::list swapped;
      if (sent_bytes < bl.length()) {
        bl.splice(sent_bytes, bl.length()-sent_bytes, &swapped);
        bl.swap(swapped);
      } else {
        bl.clear();
      }
    }

    return static_cast<ssize_t>(sent_bytes);
  }
  #else
  ssize_t send(bufferlist &bl, bool more) override
  {
    size_t total_sent_bytes = 0;
    auto pb = std::cbegin(bl.buffers());
    uint64_t left_pbrs = bl.get_num_buffers();
    while (left_pbrs) {
      WSABUF msgvec[IOV_MAX];
      uint64_t size = std::min<uint64_t>(left_pbrs, IOV_MAX);
      left_pbrs -= size;
      unsigned msglen = 0;
      for (auto iov = msgvec; iov != msgvec + size; iov++) {
        iov->buf = const_cast<char*>(pb->c_str());
        iov->len = pb->length();
        msglen += pb->length();
        ++pb;
      }
      DWORD sent_bytes = 0;
      DWORD flags = 0;
      if (more)
        flags |= MSG_PARTIAL;

      int ret_val = WSASend(_fd, msgvec, size, &sent_bytes, flags, NULL, NULL);
      if (ret_val)
        return -ret_val;

      total_sent_bytes += sent_bytes;
      if (static_cast<unsigned>(sent_bytes) < msglen)
        break;
    }

    if (total_sent_bytes) {
      bufferlist swapped;
      if (total_sent_bytes < bl.length()) {
        bl.splice(total_sent_bytes, bl.length()-total_sent_bytes, &swapped);
        bl.swap(swapped);
      } else {
        bl.clear();
      }
    }

    return static_cast<ssize_t>(total_sent_bytes);
  }
  #endif
  // 双向停止收发，描述符仍需另行关闭。
  void shutdown() override {
    ::shutdown(_fd, SHUT_RDWR);
  }
  // 由外层套接字显式关闭或析构时释放系统描述符。
  void close() override {
    compat_closesocket(_fd);
  }
  // 按传入地址族为指定套接字调整优先级。
  void set_priority(int sd, int prio, int domain) override {
    handler.set_priority(sd, prio, domain);
  }
  // 向事件中心提供登记和撤销监听所用的编号。
  int fd() const override {
    return _fd;
  }
  friend class PosixServerSocketImpl;
  friend class PosixNetworkStack;
};

// 监听对象持有接入入口，每次成功接入另交出一个已连接套接字。
class PosixServerSocketImpl : public ServerSocketImpl {
  // 新接入的连接沿用该监听对象借用的网络辅助对象。
  ceph::NetHandler &handler;
  // 仅用于监听和接入，独立于每次返回的数据套接字。
  int _fd;

 public:
  // 在基类保存地址类型和槽号，供接入后还原监听端信息。
  explicit PosixServerSocketImpl(ceph::NetHandler &h, int f,
				 const entity_addr_t& listen_addr, unsigned slot)
    : ServerSocketImpl(listen_addr.get_type(), slot),
      handler(h), _fd(f) {}
  // 成功时同时写出连接和对端地址，工作线程分配由上层负责。
  int accept(ConnectedSocket *sock, const SocketOptions &opts, entity_addr_t *out, Worker *w) override;
  // 停止接入时关闭监听描述符并使本地编号失效。
  void abort_accept() override {
    ::close(_fd);
    _fd = -1;
  }
  // 供接入处理器在事件中心注册监听端的可读事件。
  int fd() const override {
    return _fd;
  }
};

// 从监听队列取出一个连接，完成非阻塞设置后再交给接入处理器。
int PosixServerSocketImpl::accept(ConnectedSocket *sock, const SocketOptions &opt, entity_addr_t *out, Worker *w) {
  // 输出连接必须有接收位置。
  ceph_assert(sock);
  // 为不同地址族准备对端地址空间，传入容量由系统回填实际长度。
  sockaddr_storage ss;
  socklen_t slen = sizeof(ss);
  // 新描述符在执行新程序时关闭，原监听端仍可继续接入。
  int sd = accept_cloexec(_fd, (sockaddr*)&ss, &slen);
  // 上层遇中断会重试，暂时无连接则结束当前接入循环。
  if (sd < 0) {
    return -ceph_sock_errno();
  }

  // 将新连接单独设为非阻塞，避免后续读写阻塞工作线程。
  int r = handler.set_nonblock(sd);
  // 设置失败时尚未移交所有权，先关闭新描述符再读取套接字错误。
  if (r < 0) {
    ::close(sd);
    return -ceph_sock_errno();
  }

  // 为接入连接应用延迟发送策略和接收缓冲大小。
  r = handler.set_socket_options(sd, opt.nodelay, opt.rcbuf_size);
  // 选项设置失败也只关闭新连接，保留监听端。
  if (r < 0) {
    ::close(sd);
    return -ceph_sock_errno();
  }

  // 成功路径要求调用者提供对端地址存储。
  ceph_assert(NULL != out); //out should not be NULL in accept connection

  // 协议地址类型取自监听端，网络地址和端口取自接入结果。
  out->set_type(addr_type);
  out->set_sockaddr((sockaddr*)&ss);
  // 依据实际对端地址族设置优先级。
  handler.set_priority(sd, opt.priority, out->get_family());

  // 被动接入已完成传输层建连，无需再次发起连接检查。
  std::unique_ptr<PosixConnectedSocketImpl> csi(new PosixConnectedSocketImpl(handler, *out, sd, true));
  // 将实现对象移入输出套接字，后续由接入方启动协议握手。
  *sock = ConnectedSocket(std::move(csi));
  return 0;
}

// 工作线程直接使用通用事件循环，无额外后端启动步骤。
void PosixWorker::initialize()
{
}

// 依次创建、配置、绑定和监听，全部成功才发布监听对象。
int PosixWorker::listen(entity_addr_t &sa,
			unsigned addr_slot,
			const SocketOptions &opt,
                        ServerSocket *sock)
{
  // 按本地地址族创建流式套接字，并请求启用地址复用。
  int listen_sd = net.create_socket(sa.get_family(), true);
  // 创建失败时没有可移交的描述符。
  if (listen_sd < 0) {
    return -ceph_sock_errno();
  }

  // 监听队列耗尽后接入操作应立即返回，避免卡住事件循环。
  int r = net.set_nonblock(listen_sd);
  // 设置失败时由当前函数关闭尚未发布的套接字。
  if (r < 0) {
    ::close(listen_sd);
    return -ceph_sock_errno();
  }

  // 绑定前应用调用者指定的延迟发送策略和接收缓冲大小。
  r = net.set_socket_options(listen_sd, opt.nodelay, opt.rcbuf_size);
  // 选项失败时释放描述符，调用者不会得到监听对象。
  if (r < 0) {
    ::close(listen_sd);
    return -ceph_sock_errno();
  }

  // 将描述符绑定到选定的本地地址和端口。
  r = ::bind(listen_sd, sa.get_sockaddr(), sa.get_sockaddr_len());
  // 先保存绑定错误再关闭描述符，便于上层判断是否尝试其他端口。
  if (r < 0) {
    r = -ceph_sock_errno();
    ldout(cct, 10) << __func__ << " unable to bind to " << sa.get_sockaddr()
                   << ": " << cpp_strerror(r) << dendl;
    ::close(listen_sd);
    return r;
  }

  // 使用配置的待接入队列长度启动监听。
  r = ::listen(listen_sd, cct->_conf->ms_tcp_listen_backlog);
  // 即使已经绑定，监听失败也要关闭套接字并返回保存的错误。
  if (r < 0) {
    r = -ceph_sock_errno();
    lderr(cct) << __func__ << " unable to listen on " << sa << ": " << cpp_strerror(r) << dendl;
    ::close(listen_sd);
    return r;
  }

  // 移交监听实现并保留地址槽，接入处理器随后注册可读事件。
  *sock = ServerSocket(
          std::unique_ptr<PosixServerSocketImpl>(
	    new PosixServerSocketImpl(net, listen_sd, sa, addr_slot)));
  return 0;
}

// 发起主动连接，将是否需要继续检查建连进度编码在返回对象中。
int PosixWorker::connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket) {
  int sd;

  // 根据调用者选择决定能否在建连未完成时返回描述符。
  if (opts.nonblock) {
    // 非阻塞路径允许连接仍在进行，辅助函数按配置选择是否先绑定本地地址。
    sd = net.nonblock_connect(addr, opts.connect_bind_addr);
  } else {
    // 阻塞路径等系统连接调用完成后再返回。
    sd = net.connect(addr, opts.connect_bind_addr);
  }

  // 失败时从当前套接字错误取负值，不创建输出对象。
  if (sd < 0) {
    return -ceph_sock_errno();
  }

  // 在交给连接层之前按目标地址族设置优先级。
  net.set_priority(sd, opts.priority, addr.get_family());
  // 仅阻塞成功直接标为已连接，非阻塞路径统一留给状态机复查。
  *socket = ConnectedSocket(
      std::unique_ptr<PosixConnectedSocketImpl>(new PosixConnectedSocketImpl(net, addr, sd, !opts.nonblock)));
  return 0;
}

// 保存栈级传输选择，后续为每个工作线程创建网络辅助对象。
PosixNetworkStack::PosixNetworkStack(CephContext *c, bool try_smc)
    : NetworkStack(c), try_smc(try_smc)
{
}
