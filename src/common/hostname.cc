// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/hostname.h"

#include <unistd.h>

#include "include/compat.h"

// 优先采用运行环境提供的节点名，让容器内的调用方能标识宿主节点。
std::string ceph_get_hostname()
{
  // are we in a container?  if so we would prefer the *real* hostname.
  const char *node_name = getenv("NODE_NAME");
  // 只判断变量是否存在，显式的空值也会被复制成返回字符串。
  if (node_name) {
    return node_name;
  }

  // 未设置节点名才读取系统主机名，缓冲区只在本次调用中使用。
  char buf[1024];
  // 这里依赖系统调用成功并写入结束符，未单独处理失败或截断。
  gethostname(buf, 1024);
  return std::string(buf);
}

// 为监视器上报和本地缓存归属检查提取短主机名。
std::string ceph_get_short_hostname()
{
  // 先应用节点名覆盖规则，再统一去掉域名后缀。
  std::string hostname = ceph_get_hostname();
  size_t pos = hostname.find('.');
  // 找不到点号时保留完整名称。
  if (pos == std::string::npos)
  {
    return hostname;
  }
  else
  {
    // 只保留首个点号之前的部分，首字符为点号时结果为空。
    return hostname.substr(0, pos);
  }
}
