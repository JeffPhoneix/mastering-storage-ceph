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

#ifndef CEPH_MSG_EVENTKQUEUE_H
#define CEPH_MSG_EVENTKQUEUE_H

#include <sys/types.h>
#include <sys/event.h>
#include <unistd.h>

#include "Event.h"

// 将读写方向分别登记为过滤器，并保留重建队列所需的订阅副本。
class KqueueDriver : public EventDriver {
  // 当前内核队列描述符，负一表示下次使用时需创建。
  int kqfd;
  // 记录上次使用的线程，用于决定是否重建队列。
  pthread_t mythread;
  // 存放本次等待返回的过滤器记录。
  struct kevent *res_events;
  // 供队列创建、恢复和等待失败时记录原因。
  CephContext *cct;
  // 初始结果数组长度，同时限定恢复扫描范围。
  int size;

  // Keep what we set on the kqfd
  // 保存一个描述符要在新队列上重新登记的方向。
  struct SaveEvent{
    // 恢复路径实际取数组下标作为描述符，未读取此字段。
    int fd;
    // 读写位的并集，零表示跳过该槽。
    int mask;
  };
  // 以描述符为下标的订阅副本，独立于等待结果数组。
  struct SaveEvent *sav_events;
  // 副本当前容量，可大于单次等待容量。
  int sav_max;
  // 将扫描范围内的非空订阅逐项加入新队列。
  int restore_events();
  // 用空变更请求探测当前队列是否可用。
  int test_kqfd();
  // 在增删和等待前检查线程与队列，必要时重建并恢复。
  int test_thread_change(const char* funcname);

 public:
  // 初始不创建队列，数组在初始化阶段分配。
  explicit KqueueDriver(CephContext *c): kqfd(-1), res_events(NULL), cct(c), 
		size(0), sav_max(0) {}
  // 释放当前队列、等待结果和订阅副本。
  virtual ~KqueueDriver() {
    // 未实际创建队列时跳过关闭。
    if (kqfd != -1)
      close(kqfd);

    // 结果数组独立于订阅副本分配。
    if (res_events)
      free(res_events);
    size = 0;
    // 释放用于重建注册项的用户态副本。
    if (sav_events)
      free(sav_events);
    sav_max = 0;
  }

  // 记录初始线程并准备两组不同用途的数组。
  int init(EventCenter *c, int nevent) override;
  // 为新增方向设置读取事件后清除状态的过滤器。
  int add_event(int fd, int cur_mask, int add_mask) override;
  // 仅删除已登记且本次要求撤销的过滤器。
  int del_event(int fd, int cur_mask, int del_mask) override;
  // 扩大按描述符索引的副本，保留原等待批次大小。
  int resize_events(int newsize) override;
  // 读写过滤器可各自返回一条记录，失败时可返回负值。
  int event_wait(std::vector<FiredFileEvent> &fired_events,
		 struct timeval *tp) override;
};

#endif
