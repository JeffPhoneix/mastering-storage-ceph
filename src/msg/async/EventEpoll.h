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

#ifndef CEPH_MSG_EVENTEPOLL_H
#define CEPH_MSG_EVENTEPOLL_H

#include <unistd.h>
#include <sys/epoll.h>

#include "Event.h"

// 将中心的读写订阅映射到 Linux 边沿触发的监听集合。
class EpollDriver : public EventDriver {
  // 本驱动独占的内核事件队列描述符，初值表示尚未创建。
  int epfd;
  // 接收一次等待返回的事件数组，由驱动分配和释放。
  struct epoll_event *events;
  // 供系统调用失败时记录上下文。
  CephContext *cct;
  // 单次等待最多取出的记录数，与最大描述符编号无关。
  int nevent;

 public:
  // 先建立空资源状态，具体容量在初始化时给出。
  explicit EpollDriver(CephContext *c): epfd(-1), events(NULL), cct(c), nevent(0) {}
  // 分别清理内核队列和用户态结果数组。
  ~EpollDriver() override {
    // 根据保存的描述符值判断是否尝试关闭。
    if (epfd != -1)
      close(epfd);

    // 即使创建内核队列失败，结果数组也可能已分配。
    if (events)
      free(events);
  }

  // 分配固定批次缓冲并建立执行新程序时自动关闭的队列。
  int init(EventCenter *c, int nevent) override;
  // 首次订阅新增条目，后续订阅合并旧方向后修改条目。
  int add_event(int fd, int cur_mask, int add_mask) override;
  // 只在最后一个方向撤销后删除整个条目。
  int del_event(int fd, int cur_mask, int del_mask) override;
  // 中心扩表无需改变内核监听集合或单批容量。
  int resize_events(int newsize) override;
  // 输出就绪描述符，等待超时和系统调用失败在此均返回零条。
  int event_wait(std::vector<FiredFileEvent> &fired_events,
		 struct timeval *tp) override;
};

#endif
