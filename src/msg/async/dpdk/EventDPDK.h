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

#ifndef CEPH_EVENTDPDK_H
#define CEPH_EVENTDPDK_H

#include "msg/async/Event.h"
#include "msg/async/Stack.h"
#include "UserspaceEvent.h"

// 将用户态 TCP 的就绪通知适配为事件中心的文件事件。
class DPDKDriver : public EventDriver {
  // 沿用事件中心的上下文记录订阅失败。
  CephContext *cct;

 public:
  // 同一工作线程的 TCP 和驱动共享描述符表及待处理队列。
  UserspaceEventManager manager;

  // 构造时即建立管理器，后续初始化无需打开内核轮询句柄。
  explicit DPDKDriver(CephContext *c): cct(c), manager(c) {}
  // 管理器随驱动成员一并销毁。
  virtual ~DPDKDriver() { }

  // 接受统一初始化参数，本驱动不依赖预设事件数。
  int init(EventCenter *c, int nevent) override;
  // 将新增兴趣位合并到指定用户态描述符。
  int add_event(int fd, int cur_mask, int add_mask) override;
  // 只撤销指定方向，保留其他方向的监听。
  int del_event(int fd, int cur_mask, int del_mask) override;
  // 管理器按分配的描述符扩容，此接口直接返回成功。
  int resize_events(int newsize) override;
  // 提取一批已激活且仍被监听的事件，返回实际条数。
  int event_wait(std::vector<FiredFileEvent> &fired_events, struct timeval *tp) override;
  // 事件中心持续轮询，无须通过唤醒描述符中断阻塞等待。
  bool need_wakeup() override { return false; }
};

#endif //CEPH_EVENTDPDK_H
