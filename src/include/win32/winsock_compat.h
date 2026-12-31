// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2019 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef WINSOCK_COMPAT_H
#define WINSOCK_COMPAT_H 1

// 统一从包装头引入 Winsock，避免在 C++ 中抢先于 Asio 包含系统网络头。
#include "winsock_wrapper.h"

// 未定义 poll 宏时直接转给 WSAPoll，超时单位为毫秒，负值表示一直等待套接字事件。
#ifndef poll
#define poll WSAPoll
#endif

// afunix.h is available starting with Windows SDK 17063. Still, it wasn't
// picked up by mingw yet, for which reason we're going to define sockaddr_un
// here.
// 缺少系统定义时按 Windows 的本地套接字布局补齐地址族和内嵌路径。
// sun_family 填 AF_UNIX，sun_path 的 108 字节容量还要为字符串结束符留出一字节。
// 同时补齐查询对端进程号的控制码，供本地套接字控制接口使用。
#ifndef _AFUNIX_
#define UNIX_PATH_MAX 108

typedef struct sockaddr_un
{
     ADDRESS_FAMILY sun_family;     /* AF_UNIX */
     char sun_path[UNIX_PATH_MAX];  /* pathname */
} SOCKADDR_UN, *PSOCKADDR_UN;

#define SIO_AF_UNIX_GETPEERPID _WSAIOR(IOC_VENDOR, 256)
#endif /* _AFUNIX */

#endif /* WINSOCK_COMPAT_H */
