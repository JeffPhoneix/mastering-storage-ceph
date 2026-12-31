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

#include "common/errno.h"
#include <fcntl.h>
#include "EventEpoll.h"
#include "Timeout.h"

#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "EpollDriver."

// 为中心建立独立的内核监听集合和可复用的结果数组。
int EpollDriver::init(EventCenter *c, int nevent)
{
  // 每个槽容纳一条内核返回记录，不按描述符编号寻址。
  events = (struct epoll_event*)calloc(nevent, sizeof(struct epoll_event));
  // 分配失败时尚未创建内核队列。
  if (!events) {
    lderr(cct) << __func__ << " unable to malloc memory. " << dendl;
    return -ENOMEM;
  }

  // 创建参数只是内核提示，单批结果上限另由数组容量决定。
  epfd = epoll_create(1024); /* 1024 is just an hint for the kernel */
  // 创建失败时已分配的数组仍由驱动析构释放。
  if (epfd == -1) {
    lderr(cct) << __func__ << " unable to do epoll_create: "
                       << cpp_strerror(errno) << dendl;
    return -errno;
  }
  // 禁止执行新程序后继续持有此队列。
  if (::fcntl(epfd, F_SETFD, FD_CLOEXEC) == -1) {
    // 在关闭前保存设置失败的错误码。
    int e = errno;
    // 此处关闭后成员仍保留原编号，析构也会检查该成员。
    ::close(epfd);
    lderr(cct) << __func__ << " unable to set cloexec: "
                       << cpp_strerror(e) << dendl;

    return -e;
  }

  // 资源准备成功后才公布单批等待上限。
  this->nevent = nevent;

  return 0;
}

// 将新增方向合并到该描述符的完整边沿触发订阅。
int EpollDriver::add_event(int fd, int cur_mask, int add_mask)
{
  ldout(cct, 20) << __func__ << " add event fd=" << fd << " cur_mask=" << cur_mask
                 << " add_mask=" << add_mask << " to " << epfd << dendl;
  struct epoll_event ee;
  /* If the fd was already monitored for some event, we need a MOD
   * operation. Otherwise we need an ADD operation. */
  int op;
  // 旧掩码为空时新增，否则替换内核已有条目。
  op = cur_mask == EVENT_NONE ? EPOLL_CTL_ADD: EPOLL_CTL_MOD;

  // 采用边沿触发，处理器不能指望持续就绪时反复收到通知。
  ee.events = EPOLLET;
  // 修改操作提交完整掩码，保留此前已订阅的方向。
  add_mask |= cur_mask; /* Merge old events */
  // 输入就绪可驱动接收连接或读取数据。
  if (add_mask & EVENT_READABLE)
    ee.events |= EPOLLIN;
  // 输出就绪可用于复查建连或继续短写。
  if (add_mask & EVENT_WRITABLE)
    ee.events |= EPOLLOUT;
  ee.data.u64 = 0; /* avoid valgrind warning */
  // 把描述符随事件带回，中心据此查找回调。
  ee.data.fd = fd;
  // 登记失败向中心返回负错误码，中心将其视作内部错误。
  if (epoll_ctl(epfd, op, fd, &ee) == -1) {
    lderr(cct) << __func__ << " epoll_ctl: add fd=" << fd << " failed. "
               << cpp_strerror(errno) << dendl;
    return -errno;
  }

  return 0;
}

// 按撤销后剩余的方向决定修改还是删除内核条目。
int EpollDriver::del_event(int fd, int cur_mask, int delmask)
{
  ldout(cct, 20) << __func__ << " del event fd=" << fd << " cur_mask=" << cur_mask
                 << " delmask=" << delmask << " to " << epfd << dendl;
  struct epoll_event ee = {0};
  // 仅清除请求移除的位。
  int mask = cur_mask & (~delmask);
  int r = 0;

  // 仍有方向时维持边沿触发和原描述符映射。
  if (mask != EVENT_NONE) {
    ee.events = EPOLLET;
    ee.data.fd = fd;
    // 保留读订阅可在发送队列排空后继续接收。
    if (mask & EVENT_READABLE)
      ee.events |= EPOLLIN;
    // 仅撤销读取时仍可等待输出就绪。
    if (mask & EVENT_WRITABLE)
      ee.events |= EPOLLOUT;

    // 修改失败也交给中心按错误码决定是否容忍。
    if ((r = epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ee)) < 0) {
      lderr(cct) << __func__ << " epoll_ctl: modify fd=" << fd << " mask=" << mask
                 << " failed." << cpp_strerror(errno) << dendl;
      return -errno;
    }
  } else {
    /* Note, Kernel < 2.6.9 requires a non null event pointer even for
     * EPOLL_CTL_DEL. */
    // 最后一个方向移除后整项删除，条目已消失时中心可接受缺失错误。
    if ((r = epoll_ctl(epfd, EPOLL_CTL_DEL, fd, &ee)) < 0) {
      lderr(cct) << __func__ << " epoll_ctl: delete fd=" << fd
                 << " failed." << cpp_strerror(errno) << dendl;
      return -errno;
    }
  }
  return 0;
}

// 描述符范围扩大不影响按批取回的记录数，沿用初始数组。
int EpollDriver::resize_events(int newsize)
{
  return 0;
}

// 将一次等待中的内核标志转换为中心可筛选的读写位。
int EpollDriver::event_wait(std::vector<FiredFileEvent> &fired_events, struct timeval *tvp)
{
  int retval, numevents = 0;

  // 微秒余数向上折算到毫秒，空超时指针对应无限等待。
  retval = epoll_wait(epfd, events, nevent, timeout_to_milliseconds(tvp));
  // 仅正值进入转换，超时或调用失败都沿用零计数。
  if (retval > 0) {
    numevents = retval;
    // 按有效记录数调整输出长度，避免暴露上轮残留项。
    fired_events.resize(numevents);

    // 逐项读取内核返回的有效前缀。
    for (int event_id = 0; event_id < numevents; event_id++) {
      int mask = 0;
      struct epoll_event *e = &events[event_id];

      // 同一描述符可能同时可读可写，两个方向分别累加。
      if (e->events & EPOLLIN) mask |= EVENT_READABLE;
      if (e->events & EPOLLOUT) mask |= EVENT_WRITABLE;
      // 错误同时报告两个方向，让已注册的处理器检查实际套接字状态。
      if (e->events & EPOLLERR) mask |= EVENT_READABLE|EVENT_WRITABLE;
      // 挂断也可唤起仅监听单一方向的连接。
      if (e->events & EPOLLHUP) mask |= EVENT_READABLE|EVENT_WRITABLE;
      // 回传注册时存入的编号，具体触发哪些回调由中心复查。
      fired_events[event_id].fd = e->data.fd;
      fired_events[event_id].mask = mask;
    }
  }
  return numevents;
}
