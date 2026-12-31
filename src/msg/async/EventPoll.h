// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Rafael Lopez <rafael.lopez@softiron.com>
 *
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_EVENTPOLL_H
#define CEPH_MSG_EVENTPOLL_H

#ifdef _WIN32
#include <winsock2.h>
#else
#include <poll.h>
#endif

#include "Event.h"

// 用统一槽类型保存平台轮询接口的输入和返回位。
typedef struct pollfd POLLFD;

// 通过线性槽数组维护监听集合，描述符编号无需与槽下标一致。
class PollDriver : public EventDriver {
  // 当前分配的槽数，也是每次轮询传入的数组长度。
  int max_pfds;
  // 单个驱动允许扩展到的最大槽数。
  int hard_max_pfds;
  // 每槽包含描述符、订阅方向和当轮返回位，负一标记空槽。
  POLLFD *pfds;
  // 供分配和容量错误使用的上下文。
  CephContext *cct;

 private:
  // 按描述符和操作码新增、修改或回收槽位。
  int poll_ctl(int, int, int);

 public:
  // 构造时只保存上下文，槽表在初始化时建立。
  explicit PollDriver(CephContext *c): cct(c) {}
  // 当前析构体为空，没有释放初始化时分配的槽表。
  ~PollDriver() override {}

  // 自行选定初始槽数，不按中心的描述符范围预分配。
  int init(EventCenter *c, int nevent) override;
  // 合并原订阅并按是否已有条目选择操作。
  int add_event(int fd, int cur_mask, int add_mask) override;
  // 局部撤销更新原槽，全部撤销释放槽位供复用。
  int del_event(int fd, int cur_mask, int del_mask) override;
  // 中心扩表时无需按描述符编号扩大轮询槽表。
  int resize_events(int newsize) override;
  // 向空结果数组追加有可识别就绪位的记录。
  int event_wait(std::vector<FiredFileEvent> &fired_events,
		 struct timeval *tp) override;
};

#endif
