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
#include "EventKqueue.h"

#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "KqueueDriver."

// 此常量用作空超时指针，取回事件时与传入零时长结构含义不同。
#define KEVENT_NOWAIT 0

// 通过不提交变更也不取结果的调用检查队列描述符。
int KqueueDriver::test_kqfd() {
  struct kevent ke[1];
  // 探测失败时返回负错误码，触发调用方重建队列。
  if (kevent(kqfd, ke, 0, NULL, 0, KEVENT_NOWAIT) == -1) {
    ldout(cct,0) << __func__ << " invalid kqfd = " << kqfd 
                 << cpp_strerror(errno) << dendl;
    return -errno;
  }
  // 成功时返回原描述符，零也属于有效结果。
  return kqfd;
}

// 将保存的订阅按描述符重放到新队列。
int KqueueDriver::restore_events() {
  // 每个描述符最多生成读写两个过滤器。
  struct kevent ke[2];
  int i;

  ldout(cct,30) << __func__ << " on kqfd = " << kqfd << dendl;
  // 恢复只扫描初始结果容量，扩展副本中更高的下标不在此范围。
  for(i=0;i<size;i++) {
    // 每个描述符重新累计本次要提交的过滤器数。
    int num = 0;
    // 零掩码对应未登记或已完全撤销的槽。
    if (sav_events[i].mask == 0 )
      continue;
    ldout(cct,30) << __func__ << " restore kqfd = " << kqfd 
                  << " fd = " << i << " mask " << sav_events[i].mask << dendl;
    // 恢复读写过滤器只使用添加标志，未沿用首次登记的清除标志。
    if (sav_events[i].mask & EVENT_READABLE)
      EV_SET(&ke[num++], i, EVFILT_READ, EV_ADD, 0, 0, NULL);
    // 同一描述符的写过滤器可与读过滤器一并提交。
    if (sav_events[i].mask & EVENT_WRITABLE)
      EV_SET(&ke[num++], i, EVFILT_WRITE, EV_ADD, 0, 0, NULL);
    // 只为可识别的方向发起系统调用。
    if (num) {
      // 首次失败即退出，此前成功恢复的条目不会在此回滚。
      if (kevent(kqfd, ke, num, NULL, 0, KEVENT_NOWAIT) == -1) {
        ldout(cct,0) << __func__ << " unable to add event: "
                     << cpp_strerror(errno) << dendl;
        return -errno;
      }
    }
  }
  return 0;
}

// 每次操作前检查调用线程和队列，必要时创建新队列并重放订阅。
int KqueueDriver::test_thread_change(const char* funcname) {
  // check to see if we changed thread, because that invalidates
  // the kqfd and we need to restore that
  // 保留旧编号用于记录重建前后的变化。
  int oldkqfd = kqfd;

  // 本实现将调用线程改变视为需要重建的条件。
  if (!pthread_equal(mythread, pthread_self())) {
    ldout(cct,20) << funcname << " We changed thread from " << mythread
                  << " to " << pthread_self() << dendl;
    // 记住新线程并使当前编号失效，此处没有关闭旧编号。
    mythread = pthread_self();
    kqfd = -1;
  // 线程未变且已有队列时仍检查描述符能否使用。
  } else if ((kqfd != -1) && (test_kqfd() < 0)) {
    // should this ever happen?
    // It would be strange to change kqfd with thread change.
    // Might nee to change this into an ceph_assert() in the future.
    ldout(cct,0) << funcname << " Warning: Recreating old kqfd. "
                 << "This should not happen!!!"  << dendl;
    kqfd = -1;
  }
  // 首次使用、线程切换和探测失败共用创建路径。
  if (kqfd == -1) {
    // 由当前执行操作的线程创建队列。
    kqfd = kqueue();
    ldout(cct,30) << funcname << " kqueue: new kqfd = " << kqfd
                  << " (was: " << oldkqfd << ")"
                  << dendl;
    // 未取得有效描述符时无法恢复监听。
    if (kqfd < 0) {
      lderr(cct) << funcname << " unable to do kqueue: "
                             << cpp_strerror(errno) << dendl;
      return -errno;
    }
    // 恢复中断时向上报错，此处没有再次将队列标为失效。
    if (restore_events()< 0) {
      lderr(cct) << funcname << " unable restore all events "
                             << cpp_strerror(errno) << dendl;
      return -errno;
    }
  }
  return 0;
}

// 预分配等待结果和订阅副本，把内核队列创建推迟到首次使用。
int KqueueDriver::init(EventCenter *c, int nevent)
{
  // keep track of possible changes of our thread
  // because change of thread kills the kqfd
  // 保存初始化线程，后续操作可能来自实际工作线程。
  mythread = pthread_self();

  // Reserve the space to accept the kevent return events.
  // 等待结果按一次最大返回条数分配。
  res_events = (struct kevent*)malloc(sizeof(struct kevent)*nevent);
  // 第一次分配失败直接返回，尚未给订阅副本指针赋值。
  if (!res_events) {
    lderr(cct) << __func__ << " unable to malloc memory: "
                           << cpp_strerror(errno) << dendl;
    return -ENOMEM;
  }
  // 清空结果存储并固定后续等待使用的容量。
  memset(res_events, 0, sizeof(struct kevent)*nevent);
  size = nevent;

  // Reserve the space to keep all of the events set, so it can be redone
  // when we change trhread ID. 
  // 另行分配可按描述符检索的恢复表。
  sav_events = (struct SaveEvent*)malloc(sizeof(struct SaveEvent)*nevent);
  // 第二次分配失败时结果数组已经存在。
  if (!sav_events) {
    lderr(cct) << __func__ << " unable to malloc memory: "
                           << cpp_strerror(errno) << dendl;
    return -ENOMEM;
  }
  // 以零掩码表示所有描述符当前都未登记。
  memset(sav_events, 0, sizeof(struct SaveEvent)*nevent);
  sav_max = nevent;

  // Delay assigning a descriptor until it is really needed.
  // kqfd = kqueue();
  // 首次操作会在检查线程后创建实际队列。
  kqfd = -1;
  return 0;
}

// 为请求的读写方向构造变更列表并在成功后更新恢复表。
int KqueueDriver::add_event(int fd, int cur_mask, int add_mask)
{
  struct kevent ke[2];
  int num = 0;

  ldout(cct,30) << __func__ << " add event kqfd = " << kqfd << " fd = " << fd 
	<< " cur_mask = " << cur_mask << " add_mask = " << add_mask 
	<< dendl;

  // 先恢复旧订阅，避免新登记被后续重建覆盖。
  int r = test_thread_change(__func__);
  // 队列不可用时不提交本次新增。
  if ( r < 0 )
    return r;

  // 读事件取出后清除过滤器状态，后续变化再触发。
  if (add_mask & EVENT_READABLE)
    EV_SET(&ke[num++], fd, EVFILT_READ, EV_ADD|EV_CLEAR, 0, 0, NULL);
  // 写方向独立登记，无需替换已有读过滤器。
  if (add_mask & EVENT_WRITABLE)
    EV_SET(&ke[num++], fd, EVFILT_WRITE, EV_ADD|EV_CLEAR, 0, 0, NULL);

  // 没有新增方向时跳过内核变更。
  if (num) {
    // 一次提交本描述符的变更，失败则不执行下方副本更新。
    if (kevent(kqfd, ke, num, NULL, 0, KEVENT_NOWAIT) == -1) {
      lderr(cct) << __func__ << " unable to add event: "
                             << cpp_strerror(errno) << dendl;
      return -errno;
    }
  }
  // keep what we set
  // 若编号仍越界则额外尝试扩充五千槽，此处未检查扩容返回值。
  if (fd >= sav_max)
    resize_events(sav_max+5000);
  // 副本需要保存全部方向，供重建时还原。
  sav_events[fd].mask = cur_mask | add_mask;
  return 0;
}

// 只撤销当前实际监听的方向并维护恢复副本。
int KqueueDriver::del_event(int fd, int cur_mask, int del_mask)
{
  struct kevent ke[2];
  int num = 0;
  // 取交集避免删除从未注册的过滤器。
  int mask = cur_mask & del_mask;

  ldout(cct,30) << __func__ << " delete event kqfd = " << kqfd 
	<< " fd = " << fd << " cur_mask = " << cur_mask 
	<< " del_mask = " << del_mask << dendl;

  // 先确保删除操作针对当前线程可用的队列。
  int r = test_thread_change(__func__);
  // 恢复失败则保留原副本并返回。
  if ( r < 0 )
    return r;

  // 读方向命中交集才生成删除请求。
  if (mask & EVENT_READABLE)
    EV_SET(&ke[num++], fd, EVFILT_READ, EV_DELETE, 0, 0, NULL);
  // 写方向也独立判断，未选中时仍保留。
  if (mask & EVENT_WRITABLE)
    EV_SET(&ke[num++], fd, EVFILT_WRITE, EV_DELETE, 0, 0, NULL);

  // 交集为空时无需访问内核变更接口。
  if (num) {
    int r = 0;
    // 删除失败直接返回，后面的副本清位不会执行。
    if ((r = kevent(kqfd, ke, num, NULL, 0, KEVENT_NOWAIT)) < 0) {
      lderr(cct) << __func__ << " kevent: delete fd=" << fd << " mask=" << mask
                 << " failed." << cpp_strerror(errno) << dendl;
      return -errno;
    }
  }
  // keep the administration
  // 按原订阅减去请求撤销的位，防止重建时恢复已删除方向。
  sav_events[fd].mask = cur_mask & ~del_mask;
  return 0;
}

// 仅扩展订阅副本，等待数组和恢复遍历上界保持原值。
int KqueueDriver::resize_events(int newsize)
{
  ldout(cct,30) << __func__ << " kqfd = " << kqfd << "newsize = " << newsize 
                << dendl;
  // 现有容量已覆盖请求时不缩表。
  if (newsize > sav_max) {
    // 重新分配后直接以返回值替换成员指针。
    sav_events = (struct SaveEvent*)realloc(sav_events, sizeof(struct SaveEvent)*newsize);
    // 分配失败路径先触发断言，后面保留内存不足返回值。
    if (!sav_events) {
      lderr(cct) << __func__ << " unable to realloc memory: "
                             << cpp_strerror(errno) << dendl;
      ceph_assert(sav_events);
      return -ENOMEM;
    }
    // 清零起点取初始容量，长度取本次增量，再次扩容时两者基准可能不同。
    memset(&sav_events[size], 0, sizeof(struct SaveEvent)*(newsize-sav_max));
    // 更新副本容量，后续据此决定是否继续扩展。
    sav_max = newsize;
  }
  return 0;
}

// 在当前线程的队列上等待并逐条转换过滤器结果。
int KqueueDriver::event_wait(std::vector<FiredFileEvent> &fired_events,
			     struct timeval *tvp)
{
  int retval, numevents = 0;
  struct timespec timeout;

  ldout(cct,10) << __func__ << " kqfd = " << kqfd << dendl;

  // 等待前也要处理首次创建或线程切换。
  int r = test_thread_change(__func__);
  // 队列恢复错误直接返回，避免在不完整的初始化路径上继续等待。
  if ( r < 0 )
    return r;

  // 中心传入时间结构时保留秒数并把微秒换算成纳秒。
  if (tvp != NULL) {
      timeout.tv_sec = tvp->tv_sec;
      timeout.tv_nsec = tvp->tv_usec * 1000;
      ldout(cct,20) << __func__ << " "
		<< timeout.tv_sec << " sec "
		<< timeout.tv_nsec << " nsec"
		<< dendl;
      // 不提交新变更，最多接收初始数组容量条记录。
      retval = kevent(kqfd, NULL, 0, res_events, size, &timeout);
  } else {
      ldout(cct,30) << __func__ << " event_wait: " << " NULL" << dendl;
      // 空指针不设等待期限，不能用它表达立即返回。
      retval = kevent(kqfd, NULL, 0, res_events, size, KEVENT_NOWAIT);
  }

  ldout(cct,25) << __func__ << " kevent retval: " << retval << dendl;
  // 等待调用失败时向中心返回负错误码。
  if (retval < 0) {
    lderr(cct) << __func__ << " kqueue error: "
                           << cpp_strerror(errno) << dendl;
    return -errno;
  // 超时没有可转换记录，保持零计数。
  } else if (retval == 0) {
    ldout(cct,5) << __func__ << " Hit timeout("
                 << timeout.tv_sec << " sec "
                 << timeout.tv_nsec << " nsec"
		 << ")." << dendl;
  } else {
    int j;

    // 按过滤器记录数分配结果，同一描述符可能出现多次。
    numevents = retval;
    fired_events.resize(numevents);
    // 每条记录重新构造方向位，不跨记录合并。
    for (j = 0; j < numevents; j++) {
      int mask = 0;
      struct kevent *e = res_events + j;

      // 根据过滤器类型区分读取和写入通知。
      if (e->filter == EVFILT_READ) mask |= EVENT_READABLE;
      if (e->filter == EVFILT_WRITE) mask |= EVENT_WRITABLE;
      // 错误同时标记两个方向，让中心依据当前订阅筛选。
      if (e->flags & EV_ERROR) mask |= EVENT_READABLE|EVENT_WRITABLE;
      // 文件过滤器以描述符作标识，直接交回中心查表。
      fired_events[j].fd = (int)e->ident;
      fired_events[j].mask = mask;

    }
  }
  return numevents;
}
