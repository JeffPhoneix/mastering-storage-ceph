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

#ifndef CEPH_MSG_EVENTSELECT_H
#define CEPH_MSG_EVENTSELECT_H

#include "Event.h"

// 使用固定大小的描述符集合实现平台回退驱动。
class SelectDriver : public EventDriver {
  // 持久保存读写订阅，跨轮等待继续使用。
  fd_set rfds, wfds;
  /* We need to have a copy of the fd sets as it's not safe to reuse
   * FD sets after select(). */
  // 每轮交给系统改写的副本，返回后只保留就绪项。
  fd_set _rfds, _wfds;
  // 已登记过的最大编号，撤销时不下调。
  int max_fd;
  // 用于报告当前回退驱动及订阅变化。
  CephContext *cct;

 public:
  // 从零上界开始，集合由初始化函数清空。
  explicit SelectDriver(CephContext *c): max_fd(0), cct(c) {}
  // 两组集合都内嵌在驱动中，无需单独释放。
  ~SelectDriver() override {}

  // 初始化空集合，传入容量不会改变系统位集大小。
  int init(EventCenter *c, int nevent) override;
  // 按完整订阅设置位并扩大扫描上界。
  int add_event(int fd, int cur_mask, int add_mask) override;
  // 仅清除请求撤销的方向位。
  int del_event(int fd, int cur_mask, int del_mask) override;
  // 中心扩容不会扩大固定的描述符集合。
  int resize_events(int newsize) override;
  // 将同一描述符的读写结果合并后追加到输出数组。
  int event_wait(std::vector<FiredFileEvent> &fired_events,
		 struct timeval *tp) override;
};

#endif
