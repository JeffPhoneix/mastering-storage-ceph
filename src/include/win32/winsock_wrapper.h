// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2020 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef WINSOCK_WRAPPER_H
#define WINSOCK_WRAPPER_H 1

// C++ 编译单元先让 Asio 引入套接字依赖，C 编译单元直接使用后面的系统声明。
#ifdef __cplusplus
// Boost complains if winsock2.h (or windows.h) is included before asio.hpp.
#include <boost/asio.hpp>
#endif

// 先提供 SOCKET 和轮询接口，再引入双栈地址结构以及地址解析和转换函数。
#include <winsock2.h>
#include <ws2ipdef.h>
#include <ws2tcpip.h>

#endif /* WINSOCK_WRAPPER_H */
