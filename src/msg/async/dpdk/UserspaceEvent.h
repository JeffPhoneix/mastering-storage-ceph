// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_USERSPACEEVENT_H
#define CEPH_USERSPACEEVENT_H

#include <cstddef>
#include <errno.h>
#include <string.h>

#include <list>
#include <optional>
#include <vector>

#include "include/ceph_assert.h"
#include "include/int_types.h"

class CephContext;

// 每个 DPDKDriver 用自己的编号表汇合订阅与就绪通知，表内操作没有加锁。
class UserspaceEventManager {
  // 一个已分配的用户态描述符对应一份状态。
  struct UserspaceFDImpl {
    // 从一开始记录待交付位置，零表示尚未排队。
    uint32_t waiting_idx = 0;
    // 预留读错误槽，当前 poll 只交付掩码。
    int16_t read_errno = 0;
    // 写错误也没有经此槽传给事件循环。
    int16_t write_errno = 0;
    // 事件中心当前订阅的方向，取消订阅时按位清除。
    int8_t listening_mask = 0;
    // TCP 已通知而尚未交付的方向，可早于订阅出现。
    int8_t activating_mask = 0;
    // 固定值供检查存活槽的完整性。
    uint32_t magic = 4921;
  };
  // 借用驱动传入的上下文。
  CephContext *cct;
  // 无空闲编号时从此上界递增分配。
  int max_fd = 0;
  // 待扫描区的末下标，区间中可含已撤销的项。
  uint32_t max_wait_idx = 0;
  // 以描述符直接寻址，空槽表示已关闭。
  std::vector<std::optional<UserspaceFDImpl> > fds;
  // 保存待交付编号，用负一标记扫描时应跳过的孔洞。
  std::vector<int> waiting_fds;
  // 非尾部回收的编号按关闭顺序复用。
  std::list<uint32_t> unused_fds;

 public:
  // 先分配待扫描数组，描述符表随首次申请增长。
  explicit UserspaceEventManager(CephContext *c): cct(c) {
    waiting_fds.resize(1024);
  }

  // 返回仅在本管理器内有意义的正整数。
  int get_eventfd();

  // 追加关注方向，并补交先于订阅到达的通知。
  int listen(int fd, int mask) {
    // 负数转为无符号后也会被范围检查挡住。
    if ((size_t)fd >= fds.size())
      return -ENOENT;

    std::optional<UserspaceFDImpl> &impl = fds[fd];
    // 编号仍在表内也可能已被关闭。
    if (!impl)
      return -ENOENT;

    // 保留此前由另一方向注册的关注位。
    impl->listening_mask |= mask;
    // 有可交付位且尚未排队时才追加一次。
    if (impl->activating_mask & impl->listening_mask && !impl->waiting_idx) {
      // 与 notify 一样，这里检查旧尾标，未计入即将占用的新槽。
      if (waiting_fds.size() <= max_wait_idx)
        waiting_fds.resize(waiting_fds.size()*2);
      // 同时记录反向索引，便于撤销时定位。
      impl->waiting_idx = ++max_wait_idx;
      waiting_fds[max_wait_idx] = fd;
    }
    return 0;
  }

  // 撤销指定方向的订阅，保留未消费的激活位。
  int unlisten(int fd, int mask) {
    // 越界编号无法定位订阅。
    if ((size_t)fd >= fds.size())
      return -ENOENT;

    std::optional<UserspaceFDImpl> &impl = fds[fd];
    // 已回收槽返回查无此项。
    if (!impl)
      return -ENOENT;

    // 仅移除调用者指定的位。
    impl->listening_mask &= (~mask);
    // 若仍有别的方向可交付，就保留原队列位置。
    if (!(impl->activating_mask & impl->listening_mask) && impl->waiting_idx) {
      // 尾项可直接收短扫描范围，中间项留给轮询跳过。
      if (waiting_fds[max_wait_idx] == fd) {
        ceph_assert(impl->waiting_idx == max_wait_idx);
        --max_wait_idx;
      }
      // 标记旧位置失效，允许以后重新订阅时再次入队。
      waiting_fds[impl->waiting_idx] = -1;
      impl->waiting_idx = 0;
    }
    return 0;
  }

  // 累积就绪位，返回零也可能尚无人订阅。
  int notify(int fd, int mask);
  // 撤销待交付项并回收本地编号。
  void close(int fd);
  // 立即向两组并行数组写入最多 num_events 对编号和掩码。
  int poll(int *events, int *masks, int num_events, struct timeval *tp);

  bool check() {
    for (auto &&m : fds) {
      if (m && m->magic != 4921)
        return false;
    }
    return true;
  }
};

#endif //CEPH_USERSPACEEVENT_H
