// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_TIMER_H
#define CEPH_TIMER_H

#include <map>
#include "include/common_fwd.h"
#include "ceph_time.h"
#include "ceph_mutex.h"
#include "fair_mutex.h"
#include <condition_variable>

class Context;

// 工作线程借用所属定时器，退出前定时器必须存活。
template <class Mutex> class CommonSafeTimerThread;

// 用调用方提供的锁协调业务状态、定时队列和回调执行。
template <class Mutex>
class CommonSafeTimer
{
  // 借用所属服务的上下文，供定时线程使用。
  CephContext *cct;
  // 调用方持此锁增删事件，工作线程持同一把锁取队首。
  Mutex& lock;
  // 支持不同互斥锁类型，新增更早事件或关闭时唤醒。
  std::condition_variable_any cond;
  // 为真时回调也在业务锁内执行，为假时允许取消方与回调并行。
  bool safe_callbacks;

  // 线程入口需要访问内部调度循环。
  friend class CommonSafeTimerThread<Mutex>;
  // 初始化后持有线程对象，关闭并等待退出后置空。
  class CommonSafeTimerThread<Mutex> *thread;

  // 按单调时钟处理到期事件，空闲时释放业务锁等待。
  void timer_thread();
  // 内部关闭函数只有声明，本实现的线程回收直接在公开的关闭函数中完成。
  void _shutdown();

  // 统一使用单调时间点排序，墙钟输入只在登记时换算。
  using clock_t = ceph::mono_clock;
  // 相同到期时刻可对应多个不同回调。
  using scheduled_map_t = std::multimap<clock_t::time_point, Context*>;
  // 按时间取最早项，回调执行前先摘除节点。
  scheduled_map_t schedule;
  // 反向索引以回调地址唯一定位时间表中的节点。
  using event_lookup_map_t = std::map<Context*, scheduled_map_t::iterator>;
  // 只包含仍能取消的事件，已取出的回调不在其中。
  event_lookup_map_t events;
  // 关闭后拒绝新事件，并通知工作线程退出。
  bool stopping;

  void dump(const char *caller = 0) const;

public:
  // This class isn't supposed to be copied
  // 线程和回调索引只能由一个实例管理。
  CommonSafeTimer(const CommonSafeTimer&) = delete;
  // 赋值也不能替换仍被工作线程引用的状态。
  CommonSafeTimer& operator=(const CommonSafeTimer&) = delete;

  /* Safe callbacks determines whether callbacks are called with the lock
   * held.
   *
   * safe_callbacks = true (default option) guarantees that a cancelled
   * event's callback will never be called.
   *
   * Under some circumstances, holding the lock can cause lock cycles.
   * If you are able to relax requirements on cancelled callbacks, then
   * setting safe_callbacks = false eliminates the lock cycle issue.
   * */
  // 外部锁需始终有效，默认持锁执行回调。
  CommonSafeTimer(CephContext *cct, Mutex &l, bool safe_callbacks=true);
  // 析构前调用方必须已完成线程回收。
  virtual ~CommonSafeTimer();

  /* Call with the event_lock UNLOCKED.
   *
   * Cancel all events and stop the timer thread.
   *
   * If there are any events that still have to run, they will need to take
   * the event_lock first. */
  // 创建工作线程，构造本身不启动调度。
  void init();
  // 已启动时实现要求持锁进入，等待线程退出期间会临时释放该锁。
  void shutdown();

  /* Schedule an event in the future
   * Call with the event_lock LOCKED */
  // 持锁提交相对时长，成功返回取消句柄，关闭时删除回调并返回空。
  Context* add_event_after(ceph::timespan duration, Context *callback);
  // 浮点参数以秒计，先换算为内部时长。
  Context* add_event_after(double seconds, Context *callback);
  // 单调时间点直接排队，同一回调地址不能同时登记两次。
  Context* add_event_at(clock_t::time_point when, Context *callback);
  // 墙钟期限按登记当时的差值折算，后续校时不会重排。
  Context* add_event_at(ceph::real_clock::time_point when, Context *callback);
  /* Cancel an event.
   * Call with the event_lock LOCKED
   *
   * Returns true if the callback was cancelled.
   * Returns false if you never added the callback in the first place.
   */
  // 返回假也可能是事件已被线程取走，不能据此释放回调。
  bool cancel_event(Context *callback);

  /* Cancel all events.
   * Call with the event_lock LOCKED
   *
   * When this function returns, all events have been cancelled, and there are no
   * more in progress.
   */
  // 清理仍在表中的事件，锁外运行的回调需等线程退出才能确认结束。
  void cancel_all_events();

};

// 普通互斥锁版本由实现文件集中实例化。
extern template class CommonSafeTimer<ceph::mutex>;
// 公平互斥锁版本沿用相同的调度流程。
extern template class CommonSafeTimer<ceph::fair_mutex>;
// 默认别名采用普通互斥锁，与服务自身的锁共享。
using SafeTimer = class CommonSafeTimer<ceph::mutex>;

#endif
