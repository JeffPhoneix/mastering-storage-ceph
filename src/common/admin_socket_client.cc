// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/admin_socket_client.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include "common/admin_socket.h"
#include "common/errno.h"
#include "common/safe_io.h"

#include "include/compat.h"
#include "include/sock_compat.h"

#include <sstream>

using std::ostringstream;

const char* get_rand_socket_path()
{
  static char *g_socket_path = NULL;

  if (g_socket_path == NULL) {
    char buf[512];
    const char *tdir = getenv("TMPDIR");
    #ifdef _WIN32
    if (tdir == NULL) {
      tdir = getenv("TEMP");
    }
    #endif /* _WIN32 */
    if (tdir == NULL) {
      tdir = "/tmp";
    }
    snprintf(buf, sizeof(((struct sockaddr_un*)0)->sun_path),
	     "%s/perfcounters_test_socket.%ld.%ld",
	     tdir, (long int)getpid(), time(NULL));
    g_socket_path = (char*)strdup(buf);
  }
  return g_socket_path;
}

// 为一次请求建立连接，两项超时都设置成功后才移交描述符。
static std::string asok_connect(const std::string &path, int *fd)
{
  // 创建本地字节流套接字，请求边界由上层协议给出。
  int socket_fd = socket_cloexec(PF_UNIX, SOCK_STREAM, 0);
  // 创建失败时调用方尚无可关闭的连接。
  if(socket_fd < 0) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "socket(PF_UNIX, SOCK_STREAM, 0) failed: " << cpp_strerror(err);
    return oss.str();
  }

  struct sockaddr_un address;
  // FIPS zeroization audit 20191115: this memset is fine.
  memset(&address, 0, sizeof(struct sockaddr_un));
  address.sun_family = AF_UNIX;
  // 路径写入受地址字段长度限制，过长时此处会截断。
  snprintf(address.sun_path, sizeof(address.sun_path), "%s", path.c_str());

  // 先连接再配置收发超时，因此后面的十秒设置不涵盖连接阶段。
  if (::connect(socket_fd, (struct sockaddr *) &address, 
	sizeof(struct sockaddr_un)) != 0) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "connect(" << socket_fd << ") failed: " << cpp_strerror(err);
    // 连接失败仍须回收已经创建的套接字。
    compat_closesocket(socket_fd);
    return oss.str();
  }

  // 接收超时按秒和微秒设置，不能据此推算整笔请求的总时限。
  struct timeval timer;
  timer.tv_sec = 10;
  timer.tv_usec = 0;
  // 无法设置接收超时就放弃连接，避免后续读取无限等待。
  if (::setsockopt(socket_fd, SOL_SOCKET, SO_RCVTIMEO, (SOCKOPT_VAL_TYPE)&timer, sizeof(timer))) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "setsockopt(" << socket_fd << ", SO_RCVTIMEO) failed: "
	<< cpp_strerror(err);
    compat_closesocket(socket_fd);
    return oss.str();
  }
  // 发送方向独立配置相同的十秒时限。
  timer.tv_sec = 10;
  timer.tv_usec = 0;
  if (::setsockopt(socket_fd, SOL_SOCKET, SO_SNDTIMEO, (SOCKOPT_VAL_TYPE)&timer, sizeof(timer))) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "setsockopt(" << socket_fd << ", SO_SNDTIMEO) failed: "
	<< cpp_strerror(err);
    // 即使接收选项已经生效，也不交付配置不全的连接。
    compat_closesocket(socket_fd);
    return oss.str();
  }

  // 从这里起由请求方负责关闭。
  *fd = socket_fd;
  return "";
}

// 发送一条带结束符的文本请求，成功只表示请求字节已写出。
static std::string asok_request(int socket_fd, std::string request)
{
  // 多发末尾的零字节，使服务端逐字节读取时能确定命令边界。
  ssize_t res = safe_send(socket_fd, request.c_str(), request.length() + 1);
  // 写入失败时直接使用封装返回的负错误码。
  if (res < 0) {
    int err = res;
    ostringstream oss;
    oss << "safe_write(" << socket_fd << ") failed to write request code: "
	<< cpp_strerror(err);
    return oss.str();
  }
  return "";
}

// 保存路径副本，探活与普通请求使用同一连接流程。
AdminSocketClient::
AdminSocketClient(const std::string &path)
  : m_path(path)
{
}

// 绑定遇到地址占用时，用协议版本命令探测是否有服务应答。
std::string AdminSocketClient::ping(bool *ok)
{
  std::string version;
  // 固定前缀对应服务端直接写入版本字节的分支。
  std::string result = do_request("{\"prefix\":\"0\"}", &version);
  // 只检查通信成功且正文恰为一字节，不比较版本内容。
  *ok = result == "" && version.length() == 1;
  return result;
}

// 在局部缓冲中收齐整帧后才替换调用方结果。
std::string AdminSocketClient::do_request(std::string request, std::string *result)
{
  int socket_fd = 0, res;
  std::string buffer;
  uint32_t message_size_raw, message_size;

  // 连接助手在失败时已自行关闭套接字。
  std::string err = asok_connect(m_path, &socket_fd);
  // 跳过公共关闭路径，避免误关初值为零的描述符。
  if (!err.empty()) {
    goto out;
  }
  // 从连接成功开始，后续错误都转到同一关闭出口。
  err = asok_request(socket_fd, request);
  if (!err.empty()) {
    goto done;
  }
  // 先收齐四字节长度头，提前遇到流结束也会返回负值。
  res = safe_recv_exact(socket_fd, &message_size_raw,
				sizeof(message_size_raw));
  // 头部不完整时不能用其中的部分字节分配正文。
  if (res < 0) {
    int e = res;
    ostringstream oss;
    oss << "safe_recv(" << socket_fd << ") failed to read message size: "
	<< cpp_strerror(e);
    err = oss.str();
    goto done;
  }
  // 将网络字节序的无符号长度还原为正文的字节数。
  message_size = ntohl(message_size_raw);
  // 直接按对端声明的长度扩容，此处没有额外的大小限制。
  buffer.resize(message_size, 0);
  // 按长度收取二进制正文，内嵌零字节不提前结束。
  res = safe_recv_exact(socket_fd, &buffer[0], message_size);
  // 正文短读时保留原结果，局部缓冲随返回释放。
  if (res < 0) {
    int e = res;
    ostringstream oss;
    oss << "safe_recv(" << socket_fd << ") failed: " << cpp_strerror(e);
    err = oss.str();
    goto done;
  }
  //printf("MESSAGE FROM SERVER: %s\n", buffer.c_str());
  // 交换字符串交付完整正文，旧内容由局部对象带走。
  std::swap(*result, buffer);
done:
  // 同一连接不复用，成功和收发失败都在这里关闭。
  compat_closesocket(socket_fd);
 out:
  return err;
}
