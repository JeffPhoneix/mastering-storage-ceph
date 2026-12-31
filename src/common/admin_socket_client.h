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

#ifndef CEPH_COMMON_ADMIN_SOCKET_CLIENT_H
#define CEPH_COMMON_ADMIN_SOCKET_CLIENT_H

#include <string>

// 每次请求单独建立阻塞连接，实现给收发分别设置十秒超时。
/* This is a simple client that talks to an AdminSocket using blocking I/O.
 * We put a 5-second timeout on send and recv operations.
 */
class AdminSocketClient
{
public:
  // 复制目标路径，构造期间不接触服务端。
  AdminSocketClient(const std::string &path);
  // 空返回串表示收发成功，命令本身的错误仍可能在正文中。
  std::string do_request(std::string request, std::string *result);
  // 通过输出参数报告是否收到单字节版本，返回串只描述通信错误。
  std::string ping(bool *ok);
private:
  // 保存下次连接使用的本地域套接字路径。
  std::string m_path;
};

const char* get_rand_socket_path();

#endif
