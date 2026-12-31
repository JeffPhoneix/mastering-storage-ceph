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

#ifndef CEPH_COMMON_NET_UTILS_H
#define CEPH_COMMON_NET_UTILS_H
#include "common/config.h"

namespace ceph {
  // 封装流套接字的创建、连接进度探测和平台选项。
  class NetHandler {
    // 共用建连路径，返回描述符或负错误码，非阻塞时可能仍在连接。
    int generic_connect(const entity_addr_t& addr, const entity_addr_t& bind_addr, bool nonblock);

    // 借用配置上下文读取客户端绑定和传输选项。
    CephContext *cct;
    // 平台支持时对互联网地址尝试使用 SMC。
    bool try_smc;
   public:
    // 按地址族创建流，监听方可请求复用本地地址。
    int create_socket(int domain, bool reuse_addr=false);
    // 保存后端选择，实际协议在创建套接字时确定。
    explicit NetHandler(CephContext *c, bool try_smc=false): cct(c), try_smc(try_smc) {
    }
    // 将已有描述符切换为非阻塞模式，所有权仍归调用方。
    int set_nonblock(int sd);
    // 按需禁用延迟合并并设置接收缓冲字节数，零大小保留默认值。
    int set_socket_options(int sd, bool nodelay, int size);
    // 以阻塞方式连接目标，可按配置先绑定本地地址。
    int connect(const entity_addr_t &addr, const entity_addr_t& bind_addr);
    
    // 在原描述符上复查连接，正值要求等待事件后再检查。
    /**
     * Try to reconnect the socket.
     *
     * @return    0         success
     *            > 0       just break, and wait for event
     *            < 0       need to goto fail
     */
    int reconnect(const entity_addr_t &addr, int sd);
    // 返回有效描述符只表示连接请求已受理或已连通。
    int nonblock_connect(const entity_addr_t &addr, const entity_addr_t& bind_addr);
    // 负优先级跳过设置，平台支持时按地址族配置流量类别。
    void set_priority(int sd, int priority, int domain);
  };
}

#endif
