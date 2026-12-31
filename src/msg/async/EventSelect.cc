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
#include "EventSelect.h"

#include <unistd.h>
#include <sys/select.h>
#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "SelectDriver."

// 清空长期订阅集合并重置扫描上界。
int SelectDriver::init(EventCenter *c, int nevent)
{
  #ifndef _WIN32
  ldout(cct, 0) << "Select isn't suitable for production env, just avoid "
                << "compiling error or special purpose" << dendl;
  #endif
  // 首次等待前读写集合都没有登记项。
  FD_ZERO(&rfds);
  FD_ZERO(&wfds);
  // 从零开始跟踪后续加入的最大描述符。
  max_fd = 0;
  return 0;
}

// 向固定集合加入读写方向，调用方需确保编号能由位集表示。
int SelectDriver::add_event(int fd, int cur_mask, int add_mask)
{
  ldout(cct, 10) << __func__ << " add event to fd=" << fd << " mask=" << add_mask
                 << dendl;

  // 合并已有订阅，设置新方向时保留另一方向。
  int mask = cur_mask | add_mask;
  // 读方向进入下一轮输入检查集合。
  if (mask & EVENT_READABLE)
    FD_SET(fd, &rfds);
  // 同一描述符可以同时加入输出检查集合。
  if (mask & EVENT_WRITABLE)
    FD_SET(fd, &wfds);
  // 只在出现更大编号时提高系统调用和结果扫描的上界。
  if (fd > max_fd)
      max_fd = fd;

  return 0;
}

// 从长期集合中撤销指定方向，不重新计算最大编号。
int SelectDriver::del_event(int fd, int cur_mask, int delmask)
{
  ldout(cct, 10) << __func__ << " del event fd=" << fd << " cur mask=" << cur_mask
                 << dendl;

  // 撤销读取不会清除写集合中的对应位。
  if (delmask & EVENT_READABLE)
    FD_CLR(fd, &rfds);
  // 写订阅只有在请求包含写位时才清除。
  if (delmask & EVENT_WRITABLE)
    FD_CLR(fd, &wfds);
  return 0;
}

// 此实现直接成功返回，固定集合仍受系统容量限制。
int SelectDriver::resize_events(int newsize)
{
  return 0;
}

// 使用临时副本等待就绪，再按描述符汇总读写结果。
int SelectDriver::event_wait(std::vector<FiredFileEvent> &fired_events, struct timeval *tvp)
{
  int retval, numevents = 0;

  // 每轮从原订阅重新复制，防止上轮未就绪项永久消失。
  memcpy(&_rfds, &rfds, sizeof(fd_set));
  memcpy(&_wfds, &wfds, sizeof(fd_set));

  // 扫描范围包含最大编号，传入的上界须比它多一。
  retval = select(max_fd+1, &_rfds, &_wfds, NULL, tvp);
  // 等待超时或失败均不追加记录，返回初始零计数。
  if (retval > 0) {
    // 逐一检查到历史最大编号，已经删除的项不会命中集合。
    for (int j = 0; j <= max_fd; j++) {
      int mask = 0;
      struct FiredFileEvent fe;
      // 只从系统改写后的读集合提取就绪位。
      if (FD_ISSET(j, &_rfds))
          mask |= EVENT_READABLE;
      // 写集合单独判断，允许同一编号同时报告两个方向。
      if (FD_ISSET(j, &_wfds))
          mask |= EVENT_WRITABLE;
      // 跳过两个集合都未命中的编号。
      if (mask) {
        fe.fd = j;
        fe.mask = mask;
        // 每个就绪描述符只追加一次，计数按记录而非方向累加。
        fired_events.push_back(fe);
        numevents++;
      }
    }
  }
  return numevents;
}
