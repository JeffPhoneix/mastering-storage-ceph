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

#ifndef CEPH_MSG_ASYNC_POSIXSTACK_H
#define CEPH_MSG_ASYNC_POSIXSTACK_H

#include <thread>

#include "msg/msg_types.h"
#include "msg/async/net_handler.h"

#include "Stack.h"

// 每个工作线程用自己的网络辅助对象创建监听和主动连接套接字。
class PosixWorker : public Worker {
  // 由工作线程持有，创建出的套接字实现保存其引用。
  ceph::NetHandler net;
  // 通用线程循环已完成中心绑定，此后端无需额外初始化。
  void initialize() override;
 public:
  // 将线程编号交给基类，并向套接字工厂传递是否尝试使用 SMC。
  PosixWorker(CephContext *c, unsigned i, bool try_smc)
      : Worker(c, i), net(c, try_smc) {}
  // 成功后交出监听套接字，地址槽供接入时反查本地监听地址。
  int listen(entity_addr_t &sa,
	     unsigned addr_slot,
	     const SocketOptions &opt,
	     ServerSocket *socks) override;
  // 返回零表示已交出套接字，非阻塞连接仍需另查完成状态。
  int connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket) override;
};

// 使用标准线程运行网络栈提供的各个事件循环。
class PosixNetworkStack : public NetworkStack {
  // 按启动顺序保存可供停止阶段等待的线程对象。
  std::vector<std::thread> threads;
  // 由栈类型决定创建套接字时是否尝试使用 SMC。
  bool try_smc;

  // 给每个工作线程分配独立中心和相同的传输选择。
  virtual Worker* create_worker(CephContext *c, unsigned worker_id) override {
    return new PosixWorker(c, worker_id, try_smc);
  }

 public:
  // 保存创建工作线程时要沿用的套接字策略。
  explicit PosixNetworkStack(CephContext *c, bool try_smc);

  // 启动基类准备的循环函数，线程对象留在栈内供回收。
  void spawn_worker(std::function<void ()> &&func) override {
    threads.emplace_back(std::move(func));
  }
  // 按启动下标等待指定工作线程退出。
  void join_worker(unsigned i) override {
    // 拒绝越界编号或已无法等待的线程对象。
    ceph_assert(threads.size() > i && threads[i].joinable());
    // 等到循环结束并完成线程内清理才返回。
    threads[i].join();
  }
};

#endif //CEPH_MSG_ASYNC_POSIXSTACK_H
