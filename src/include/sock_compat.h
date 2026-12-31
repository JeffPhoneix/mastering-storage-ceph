/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_SOCK_COMPAT_H
#define CEPH_SOCK_COMPAT_H

#include "include/compat.h"
#include <sys/socket.h>

/*
 * This optimization may not be available on all platforms (e.g. OSX).
 * Apparently a similar approach based on TCP_CORK can be used.
 */
// 发送端可用按位或提示还有后续数据，平台缺少该标志时零值不改变发送选项。
#ifndef MSG_MORE
# define MSG_MORE 0
#endif

/*
 * On BSD SO_NOSIGPIPE can be set via setsockopt to block SIGPIPE.
 */
// 缺少逐次发送的信号抑制选项时，优先选套接字级选项，否则选信号阻塞路径。
#ifndef MSG_NOSIGNAL
# define MSG_NOSIGNAL 0
# ifdef SO_NOSIGPIPE
#  define CEPH_USE_SO_NOSIGPIPE
# else
#  define CEPH_USE_SIGPIPE_BLOCKER
#  warning "Using SIGPIPE blocking instead of suppression; this is not well-tested upstream!"
# endif
#endif

// 按地址族、套接字类型和协议创建描述符，成功后由调用方关闭，失败返回负一。
int socket_cloexec(int domain, int type, int protocol);
// 成功返回零并交出两端，回退路径设置关闭标志失败会关闭两端，Windows 分支返回不支持。
int socketpair_cloexec(int domain, int type, int protocol, int sv[2]);
// 接收连接并回填对端地址和长度，回退路径设置标志失败只关闭新连接并保留错误码。
int accept_cloexec(int sockfd, struct sockaddr* addr, socklen_t* addrlen);

#endif
