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

#ifndef COMMON_CEPH_TIMER_H
#define COMMON_CEPH_TIMER_H

#include <cassert>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <boost/intrusive/set.hpp>

#include "include/function2.hpp"
#include "include/compat.h"

#include "common/detail/construct_suspended.h"
#include "common/Thread.h"

namespace bi = boost::intrusive;
namespace ceph {

// Compared to the SafeTimer this does fewer allocations (you
// don't have to allocate a new Context every time you
// want to cue the next tick.)
//
// It also does not share a lock with the caller. If you call
// cancel event, it either cancels the event (and returns true) or
// you missed it. If this does not work for you, you can set up a
// flag and mutex of your own.
//
// You get to pick your clock. I like mono_clock, since I usually
// want to wait FOR a given duration. real_clock is worthwhile if
// you want to wait UNTIL a specific moment of wallclock time.  If
// you want you can set up a timer that executes a function after
// you use up ten seconds of CPU time.

// 用模板时钟决定期限语义，独立线程串行执行回调，调用者凭编号取消。
template<typename TC>
class timer {
  // 普通链接模式要求释放节点前显式从两棵树摘下。
  using sh = bi::set_member_hook<bi::link_mode<bi::normal_link>>;

  // 每个事件只分配一个对象，两套钩子分别支持按时间和编号查找。
  struct event {
    // 期限与当前定时器使用同一种时钟。
    typename TC::time_point t = typename TC::zero();
    // 编号标识一次排期，同一回调重排后会换号。
    std::uint64_t id = 0;
    // 独占可调用对象及捕获参数，允许持有只能移动的资源。
    fu2::unique_function<void()> f;

    // 时间树用此钩子维护到期顺序。
    sh schedule_link;
    // 编号树用另一钩子定位取消目标。
    sh event_link;

    // 默认构造不负责分配有效事件编号。
    event() = default;
    // 新排期把期限、编号和待调用对象放进同一节点。
    event(typename TC::time_point t, std::uint64_t id,
	  fu2::unique_function<void()> f) : t(t), id(id), f(std::move(f)) {}

    // 拷贝会产生重复身份，禁止复制已登记事件。
    event(const event&) = delete;
    event& operator =(const event&) = delete;

    // 移动会改变节点地址，使树中的链接失效。
    event(event&&) = delete;
    event& operator =(event&&) = delete;

    // 期限相同时用编号区分，避免同刻事件在集合中合并。
    bool operator <(const event& e) const noexcept {
      return t == e.t ? id < e.id : t < e.t;
    }
  };
  // 编号索引只提取事件标识，调整时间无需重建该索引。
  struct id_key {
    // 和公开取消接口使用相同宽度的键。
    using type = std::uint64_t;
    // 借用节点内编号，留在编号树期间不更改它。
    const type& operator ()(const event& e) const noexcept {
      return e.id;
    }
  };

  // 时间树首项决定工作线程的下一次唤醒期限。
  bi::set<event, bi::member_hook<event, sh, &event::schedule_link>,
	  bi::constant_time_size<false>> schedule;

  // 编号树只包含尚在排队的事件，执行中的旧编号已失效。
  bi::set<event, bi::member_hook<event, sh, &event::event_link>,
	  bi::constant_time_size<false>,
	  bi::key_of_value<id_key>> events;

  // 同一把锁保护两种索引、编号分配、暂停和执行状态。
  std::mutex lock;
  // 新首项或暂停请求需要打断工作线程的等待。
  std::condition_variable cond;

  // 指向本轮执行的节点，回调自行重排时清空以转交所有权。
  event* running = nullptr;
  // 持锁递增，首次登记使用编号一。
  std::uint64_t next_id = 0;

  // 暂停只停止消费，保留队列和原有绝对期限。
  bool suspended;
  // 每次恢复创建新线程，暂停返回前等待原线程退出。
  std::thread thread;

  // 领取到期节点后离锁执行，由是否重排决定谁回收节点。
  void timer_thread() {
    ceph_pthread_setname("ceph_timer");
    // 选取和摘除事件必须与取消、改期互斥。
    std::unique_lock l(lock);
    // 暂停状态下不再启动下一批处理。
    while (!suspended) {
      // 本批到期判断共用一次采样。
      auto now = TC::now();

      // 每次回调后重取首项，期间其他线程可能改动时间树。
      while (!schedule.empty()) {
	// 最早项尚未到期就等待，Windows 分支将一毫秒内的事件视为到期。
	auto p = schedule.begin();
	// Should we wait for the future?
        #if defined(_WIN32)
        if (p->t - now > std::chrono::milliseconds(1)) {
          // std::condition_variable::wait_for uses SleepConditionVariableSRW
          // on Windows, which has millisecond precision. Deltas <1ms will
          // lead to busy loops, which should be avoided. This situation is
          // quite common since "wait_for" often returns ~1ms earlier than
          // requested.
          break;
        }
        #else // !_WIN32
        if (p->t > now) {
          break;
        }
        #endif

	// 保存节点本身，摘除侵入式链接不会销毁载荷。
	auto& e = *p;
	// 先离开时间树，再使按旧编号取消或改期的操作失效。
	schedule.erase(e);
	events.erase(e.id);

	// Since we have only one thread it is impossible to have more
	// than one running event
	// 标明当前线程可自行重排的唯一节点。
	running = &e;

	// 释放内部锁，使回调能再次调用排期接口。
	l.unlock();
	// 同步调用用户函数，返回前本线程不会执行下一项。
	p->f();
	// 重新持锁后再判断节点是否已经回到队列。
	l.lock();

	// 仍持有节点意味着回调没有自行重排。
	if (running) {
	  // 先清执行标记，再销毁节点及其捕获资源。
	  running = nullptr;
	  delete &e;
	} // Otherwise the event requeued itself
      }

      // 回调期间可能请求了暂停，继续等待会让暂停方无法完成回收。
      if (suspended)
	break;
      // 空树只需等待排期或暂停。
      if (schedule.empty()) {
	cond.wait(l);
      } else {
	// Since wait_until takes its parameter by reference, passing
	// the time /in the event/ is unsafe, as it might be canceled
	// while we wait.
	// 复制期限以免等待期间取消事件使引用悬空。
	const auto t = schedule.begin()->t;
	// 到期、通知或意外唤醒后都回到外层复查。
	cond.wait_until(l, t);
      }
    }
  }

public:
  // 普通构造立即启动消费线程。
  timer() : suspended(false) {
    thread = std::thread(&timer::timer_thread, this);
  }

  // Create a suspended timer, jobs will be executed in order when
  // it is resumed.
  // 暂停构造允许先登记任务，恢复时按原期限处理。
  timer(construct_suspended_t) : suspended(true) {}

  // 两棵树和工作线程只能属于一个定时器实例。
  timer(const timer&) = delete;
  timer& operator =(const timer&) = delete;

  // 析构先等线程退出，防止回调在清表后重新入队。
  ~timer() {
    suspend();
    // 线程停止后再销毁保留下来的排队节点。
    cancel_all_events();
  }

  // Suspend operation of the timer (and let its thread die).
  // 暂停方须能等待工作线程，不能从其自身回调中发起。
  void suspend() {
    // 持锁检查状态，避免工作线程漏掉暂停信号。
    std::unique_lock l(lock);
    // 已暂停则无需再次等待同一线程。
    if (suspended)
      return;

    // 先发布暂停再唤醒可能正在等待的线程。
    suspended = true;
    cond.notify_one();
    // 等待退出前解锁，工作线程还需取得锁才能结束。
    l.unlock();
    // 返回时本次线程已退出，尚未领取的节点可留给恢复操作。
    thread.join();
  }

  // Resume operation of the timer. (Must have been previously
  // suspended.)
  // 上一次暂停完成后才可恢复，避免覆盖仍可等待的线程。
  void resume() {
    std::unique_lock l(lock);
    // 正在消费时不重复创建线程。
    if (!suspended)
      return;

    // 在启动前清除暂停状态，新线程取锁后即可处理到期项。
    suspended = false;
    // 原线程必须已回收。
    assert(!thread.joinable());
    thread = std::thread(&timer::timer_thread, this);
  }

  // Schedule an event in the relative future
  // 将相对时长固定为登记时的绝对期限，暂停期间时钟仍会前进。
  template<typename Callable, typename... Args>
  std::uint64_t add_event(typename TC::duration duration,
			  Callable&& f, Args&&... args) {
    // 转发可调用对象与参数，由绝对排期入口统一保存。
    return add_event(TC::now() + duration,
		     std::forward<Callable>(f),
		     std::forward<Args>(args)...);
  }

  // Schedule an event in the absolute future
  // 为一次调用分配独立编号，同一个函数可多次入队。
  template<typename Callable, typename... Args>
  std::uint64_t add_event(typename TC::time_point when,
			  Callable&& f, Args&&... args) {
    // 锁内完成编号分配和双索引发布。
    std::lock_guard l(lock);
    // 插入前由智能指针管理新节点。
    auto e = std::make_unique<event>(when, ++next_id,
                                     [f = std::forward<Callable>(f),
                                      ...args = std::forward<Args>(args)]() mutable {
                                       // 调用时移动捕获参数，自行重排不会重新构造已移走的参数。
                                       std::invoke(std::move(f), std::move(args)...);
                                     });
    // 先保存返回编号，再交出节点所有权。
    auto id = e->id;
    // 时间树插入位置用于判断是否改变最早期限。
    auto i = schedule.insert(*e);
    // 释放智能指针后由执行或取消路径负责删除节点。
    events.insert(*(e.release()));

    /* If the event we have just inserted comes before everything
     * else, we need to adjust our timeout. */
    // 新事件成为首项才需打断原来的等待。
    if (i.first == schedule.begin())
      cond.notify_one();

    // Previously each event was a context, identified by a
    // pointer, and each context to be called only once. Since you
    // can queue the same function pointer, member function,
    // lambda, or functor up multiple times, identifying things by
    // function for the purposes of cancellation is no longer
    // suitable. Thus:
    // 调用者保存编号即可取消这次排期。
    return id;
  }

  // Adjust the timeout of a currently-scheduled event (relative)
  // 从改期时的当前时间起算，保留原编号。
  bool adjust_event(std::uint64_t id, typename TC::duration duration) {
    return adjust_event(id, TC::now() + duration);
  }

  // Adjust the timeout of a currently-scheduled event (absolute)
  // 只重排仍在编号树中的事件，成功不代表已唤醒等待线程。
  bool adjust_event(std::uint64_t id, typename TC::time_point when) {
    // 锁内完成查找与重新排序，避免同时被领取。
    std::lock_guard l(lock);

    auto it = events.find(id);

    // 已取消或开始执行的编号均无法改期。
    if (it == events.end())
      return false;

    auto& e = *it;

    // 排序键只能在脱离时间树后修改。
    schedule.erase(e);
    e.t = when;
    // 重新插入不会通知条件变量，提前到期仍可能等到原唤醒点。
    schedule.insert(e);

    return true;
  }

  // Cancel an event. If the event has already come and gone (or you
  // never submitted it) you will receive false. Otherwise you will
  // receive true and it is guaranteed the event will not execute.
  // 成功只表示撤销了指定编号对应的排期。
  bool cancel_event(const std::uint64_t id) {
    // 与到期摘链互斥，命中才取得节点的删除权。
    std::lock_guard l(lock);
    auto p = events.find(id);
    // 找不到时回调可能已在锁外运行。
    if (p == events.end()) {
      return false;
    }

    auto& e = *p;
    // 从两个索引脱链后才能销毁同一个事件对象。
    events.erase(e.id);
    schedule.erase(e);
    // 直接释放尚未执行的闭包及其捕获资源。
    delete &e;

    return true;
  }

  // Reschedules a currently running event in the relative
  // future. Must be called only from an event executed by this
  // timer. If you have a function that can be called either from
  // this timer or some other way, it is your responsibility to make
  // sure it can tell the difference only does not call
  // reschedule_me in the non-timer case.
  //
  // Returns an event id. If you had an event_id from the first
  // scheduling, replace it with this return value.
  // 仅供当前回调从此刻起推迟下一次执行。
  std::uint64_t reschedule_me(typename TC::duration duration) {
    return reschedule_me(TC::now() + duration);
  }

  // Reschedules a currently running event in the absolute
  // future. Must be called only from an event executed by this
  // timer. if you have a function that can be called either from
  // this timer or some other way, it is your responsibility to make
  // sure it can tell the difference only does not call
  // reschedule_me in the non-timer case.
  //
  // Returns an event id. If you had an event_id from the first
  // scheduling, replace it with this return value.
  // 当前回调每次执行只能自行重排一次，返回新编号供后续取消。
  std::uint64_t reschedule_me(typename TC::time_point when) {
    // 限定在本定时器工作线程中使用当前执行节点。
    assert(std::this_thread::get_id() == thread.get_id());
    // 持锁复用节点并向两棵树发布新排期。
    std::lock_guard l(lock);
    // 已经脱链，可以修改期限和编号。
    running->t = when;
    // 分配新编号使旧取消句柄不能影响下一轮。
    std::uint64_t id = ++next_id;
    running->id = id;
    // 两棵树再次共享同一节点及其闭包。
    schedule.insert(*running);
    events.insert(*running);

    // Hacky, but keeps us from being deleted
    // 清掉执行标记，通知外层回调返回后保留节点。
    running = nullptr;

    // Same function, but you get a new ID.
    // 周期任务如 Objecter 的定时检查需要保存这个新编号。
    return id;
  }

  // Remove all events from the queue.
  // 批量清理仍在排队的节点，不等待已在执行的回调。
  void cancel_all_events() {
    // 持锁阻止工作线程同时从时间树取走节点。
    std::lock_guard l(lock);
    // 以编号树为准逐项清理，直到两棵树都空。
    while (!events.empty()) {
      auto p = events.begin();
      event& e = *p;
      // 两个钩子都脱链后才可释放捕获的资源。
      schedule.erase(e);
      events.erase(e.id);
      delete &e;
    }
  }
}; // timer
} // namespace ceph

#endif
