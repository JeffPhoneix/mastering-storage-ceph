// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Rafael Lopez <rafael.lopez@softiron.com>
 *
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#include "common/errno.h"
#include "EventPoll.h"
#include "Timeout.h"

#include <unistd.h>
#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "PollDriver."

// 这些操作码仅用于区分用户态槽表的新增、替换和删除。
#ifndef POLL_ADD
#define POLL_ADD 1
#ifndef POLL_MOD
#define POLL_MOD 2
#ifndef POLL_DEL
#define POLL_DEL 3
#endif
#endif
#endif

// 独立于中心的描述符上界分配轮询槽。
int PollDriver::init(EventCenter *c, int nevent) {
  // pfds array will auto scale up to hard_max_pfds, which should be
  // greater than total daemons/op_threads (todo: cfg option?)
  // 硬上限约束单个驱动同时占用的槽数。
  hard_max_pfds = 8192;
  // 128 seems a good starting point, cover clusters up to ~350 OSDs
  // with default ms_async_op_threads
  // 从较小数组开始，只有新增找不到空槽时才扩容。
  max_pfds = 128;

  // 一次分配描述符及其输入输出标志。
  pfds = (POLLFD*)calloc(max_pfds, sizeof(POLLFD));
  // 没有可用槽表时向中心报告内存不足。
  if (!pfds) {
    lderr(cct) << __func__ << " unable to allocate memory " << dendl;
    return -ENOMEM;
  }

  //initialise pfds
  // 逐槽设为负一，避免把清零后的描述符零当作有效订阅。
  for(int i = 0; i < max_pfds; i++){
    pfds[i].fd = -1;
    pfds[i].events = 0;
    pfds[i].revents = 0;
  }
  return 0;
}

// Helper func to register/unregister interest in a FD's events by
// manipulating it's entry in pfds array
// 新增时寻找空槽，修改和删除时按描述符寻找已有槽。
int PollDriver::poll_ctl(int fd, int op, int events) {
  int pos = 0;
  // 仅首次订阅走新增路径。
  if (op == POLL_ADD) {
    // Find an empty pollfd slot
    // 从头扫描以优先复用已撤销的槽。
    for(pos = 0; pos < max_pfds ; pos++){
      // 找到空位后写入描述符和订阅位，清掉上次使用留下的返回位。
      if(pfds[pos].fd == -1){
	pfds[pos].fd = fd;
	pfds[pos].events = events;
	pfds[pos].revents = 0;
	return 0;
      }
    }
    // We ran out of slots, try to increase
    // 扫描耗尽时只有低于硬上限才能继续分配。
    if (max_pfds < hard_max_pfds) {
      ldout(cct, 10) << __func__ << " exhausted pollfd slots"
		     << ", doubling to " << max_pfds*2 << dendl;
      // 将原数组扩为两倍，保留旧槽内容。
      pfds = (POLLFD*)realloc(pfds, max_pfds*2*sizeof(POLLFD));
      // 扩容失败返回负值，中心会中止此次注册。
      if (!pfds) {
	lderr(cct) << __func__ << " unable to realloc for more pollfd slots"
		   << dendl;
	return -ENOMEM;
      }
      // Initialise new slots
      // 将新增的半段全部初始化为空槽。
      for (int i = max_pfds ; i < max_pfds*2 ; i++){
	pfds[i].fd = -1;
	pfds[i].events = 0;
	pfds[i].revents = 0;
      }
      // 扫描结束时位置恰为旧容量，可直接使用第一个新槽。
      max_pfds = max_pfds*2;
      pfds[pos].fd = fd;
      pfds[pos].events = events;
      pfds[pos].revents = 0;
      return 0;
    // 已达槽数上限时用文件过多错误拒绝新增。
    } else {
    // Hit hard limit
    lderr(cct) << __func__ << " hard limit for file descriptors per op" 
	       << " thread reached (" << hard_max_pfds << ")" << dendl;
    return -EMFILE;
    }
  // 修改操作只替换已存在的订阅位。
  } else if (op == POLL_MOD) {
    // 线性查找目标描述符，命中首项即返回。
    for (pos = 0; pos < max_pfds; pos++ ){
      if (pfds[pos].fd == fd) {
	pfds[pos].events = events;
	return 0;
      }
    }
  // 完全撤销时使原槽可被后续新增复用。
  } else if (op == POLL_DEL) {
    // 找到目标后清空描述符和输入位，无需搬移后续条目。
    for (pos = 0; pos < max_pfds; pos++ ){
      if (pfds[pos].fd == fd) {
	pfds[pos].fd = -1;
	pfds[pos].events = 0;
	return 0;
      }
    }
  }
  // 修改或删除未找到目标时也返回成功。
  return 0;
}

// 将中心的增量订阅转换为轮询槽的完整输入位。
int PollDriver::add_event(int fd, int cur_mask, int add_mask) {
  ldout(cct, 10) << __func__ << " add event to fd=" << fd << " mask="
		 << add_mask << dendl;
  int op, events = 0;
  // 初次登记要分配新槽，已有方向则原位更新。
  op = cur_mask == EVENT_NONE ? POLL_ADD: POLL_MOD;

  // 合并旧方向，防止新增写监听时丢失读监听。
  add_mask |= cur_mask; /* Merge old events */
  // 把读订阅转换为输入就绪请求。
  if (add_mask & EVENT_READABLE) {
    events |= POLLIN;
  }
  // 写订阅可以与输入请求放在同一槽内。
  if (add_mask & EVENT_WRITABLE) {
    events |= POLLOUT;
  }
  // 将槽分配或更新结果原样返回中心。
  int ret = poll_ctl(fd, op, events);
  return ret;
}

// 根据撤销后的方向决定保留还是回收轮询槽。
int PollDriver::del_event(int fd, int cur_mask, int delmask) {
  ldout(cct, 10) << __func__ << " del event fd=" << fd << " cur mask="
		 << cur_mask << dendl;
  int op, events = 0;
  // 从当前订阅扣除本次撤销的方向。
  int mask = cur_mask & (~delmask);

  // 尚有方向时重建完整输入位并修改原槽。
  if (mask != EVENT_NONE) {
    op = POLL_MOD;
    // 未撤销的读方向仍需等待输入。
    if (mask & EVENT_READABLE) {
      events |= POLLIN;
    }
    // 未撤销的写方向仍需等待输出空间。
    if (mask & EVENT_WRITABLE) {
      events |= POLLOUT;
    }
  } else {
    // 没有剩余方向时释放整个槽。
    op = POLL_DEL;
  }
  // 此处只请求修改或删除，未向上转发辅助函数返回值。
  poll_ctl(fd, op, events);
  return 0;
}

// 槽表按占用量自行扩容，中心提高描述符上界时无需调整。
int PollDriver::resize_events(int newsize) {
  return 0;
}

// 等待整个槽表并把可识别的系统返回位转换成就绪记录。
int PollDriver::event_wait(std::vector<FiredFileEvent> &fired_events,
			  struct timeval *tvp) {
  int retval, numevents = 0;
// 两个平台都把非空超时向上换算到毫秒，空指针对应无限等待。
#ifdef _WIN32
  retval = WSAPoll(pfds, max_pfds, timeout_to_milliseconds(tvp));
#else
  retval = poll(pfds, max_pfds, timeout_to_milliseconds(tvp));
#endif
  // 仅在有就绪项时扫描，超时和等待失败都返回零条。
  if (retval > 0) {
    // 系统只返回就绪数量，仍须遍历数组确定具体槽位。
    for (int j = 0; j < max_pfds; j++) {
      // 已回收的槽即使留有旧返回位也不再参与分派。
      if (pfds[j].fd != -1) {
	int mask = 0;
	struct FiredFileEvent fe;
	// 输入和输出各自检查，可在同一条记录中并存。
	if (pfds[j].revents & POLLIN) {
	  mask |= EVENT_READABLE;
	}
	// 输出就绪允许上层复查建连或继续写入。
	if (pfds[j].revents & POLLOUT) {
	  mask |= EVENT_WRITABLE;
	}
	// 挂断交给任一已登记方向检查连接状态。
	if (pfds[j].revents & POLLHUP) {
	  mask |= EVENT_READABLE | EVENT_WRITABLE;
	}
	// 套接字错误也同时唤起读写方向。
	if (pfds[j].revents & POLLERR) {
	  mask |= EVENT_READABLE | EVENT_WRITABLE;
	}
	// 只出现未映射标志的槽不会进入中心的就绪数组。
	if (mask) {
	  // 使用实际描述符作为回调表下标，槽号仅在驱动内部有效。
	  fe.fd = pfds[j].fd;
	  fe.mask = mask;
	  // 每追加一条才累计一次，最终数量可能小于系统返回值。
	  fired_events.push_back(fe);
	  numevents++;
	}
      }
    }
  }
  return numevents;
}
