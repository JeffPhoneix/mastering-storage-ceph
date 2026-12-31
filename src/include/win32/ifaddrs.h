// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2002-2016 Free Software Foundation, Inc.
 * Copyright (C) 2019 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef IFADDRS_H
#define IFADDRS_H

#include "winsock_compat.h"
#include <ifdef.h>

// Windows 枚举结果按单播地址建节点，同一块启用的网卡可同时贡献多个 IPv4 和 IPv6 候选。
struct ifaddrs {
  // 枚举时把新节点插到表头，选址和释放都沿此指针走到空指针为止。
  struct ifaddrs  *ifa_next;    /* Next item in list */
  // 指向本节点的 ad_name，按接口名筛选时直接与配置字符串比较。
  char            *ifa_name;    /* Name of interface */
  // 只收录运行中的适配器并置 IFF_UP，软件环回接口另置 IFF_LOOPBACK。
  unsigned int     ifa_flags;   /* Flags from SIOCGIFFLAGS */
  // 选址返回的是指向 in_addrs 的借用指针，释放链表前须把选中地址转存到结果中。
  struct sockaddr *ifa_addr;    /* Address of interface */
  // 两种地址族都指向 in_netmasks，IPv6 分支未填掩码，不能仅凭指针非空判定掩码有效。
  struct sockaddr *ifa_netmask; /* Netmask of interface */

  // IPv4 复制地址族和地址，IPv6 复制整个 sockaddr_in6，均可在系统适配器缓冲区释放后读取。
  struct sockaddr_storage in_addrs;
  // 节点由 calloc 清零，只有 IPv4 路径会把链路前缀长度转换成掩码并写入地址族。
  struct sockaddr_storage in_netmasks;

  // 保存系统返回的 AdapterName 副本，配置匹配使用此名称而非网卡的显示名称。
  char             ad_name[IF_MAX_STRING_SIZE];
  // 直接记录适配器的发送链路速率，单位为比特每秒，同一网卡的各地址共享这一速率值。
  size_t           speed;
};

// 传入可写的表头指针，返回零时接收整条链或空表，返回负一时调用方应读取 errno。
int getifaddrs(struct ifaddrs **ifap);
// 从表头逐节点释放，空表可直接传入，节点内的名称、地址和掩码无需单独释放。
void freeifaddrs(struct ifaddrs *ifa);

#endif
