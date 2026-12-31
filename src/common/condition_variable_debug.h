// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <condition_variable>
#include <ctime>
#include <pthread.h>
#include "common/ceph_time.h"

namespace ceph {

namespace mutex_debug_detail {
  template<bool> class mutex_debug_impl;
}

// 在原生条件变量外核对等待所用的锁，并同步调试持有状态。
class condition_variable_debug {
  // 只接受非递归调试锁，等待时只释放一次原生锁。
  using mutex_debug = mutex_debug_detail::mutex_debug_impl<false>;

  // 原生等待队列使用默认时钟解释绝对期限。
  pthread_cond_t cond;
  // 首次等待绑定的锁地址，后续等待和通知仍会使用。
  mutex_debug* waiter_mutex;

  // 原生等待队列和绑定关系不能赋值或复制。
  condition_variable_debug&
  operator=(const condition_variable_debug&) = delete;
  condition_variable_debug(const condition_variable_debug&) = delete;

public:
  // 创建尚未绑定互斥锁的条件变量。
  condition_variable_debug();
  // 销毁前调用方须结束对等待队列的使用。
  ~condition_variable_debug();
  // 要求调用方已持锁，正常返回时重新持有同一把锁。
  void wait(std::unique_lock<mutex_debug>& lock);
  // 带谓词的等待只在持锁检查通过后返回。
  template<class Predicate>
  void wait(std::unique_lock<mutex_debug>& lock, Predicate pred) {
    // 被唤醒时条件可能已被其他线程消耗，需要循环复查。
    while (!pred()) {
      wait(lock);
    }
  }
  // 把调用方时钟上的绝对期限转换成原生等待所需的时间。
  template<class Clock, class Duration>
  std::cv_status wait_until(
    std::unique_lock<mutex_debug>& lock,
    const std::chrono::time_point<Clock, Duration>& when) {
    // 稳定时钟与实时时钟的起点不同，只转移剩余时长。
    if constexpr (Clock::is_steady) {
      // convert from mono_clock to real_clock
      auto real_when = ceph::real_clock::now();
      // 已过期时保留非正差值，让原生等待处理到期。
      const auto delta = when - Clock::now();
      real_when += std::chrono::ceil<typename Clock::duration>(delta);
      // 将换算后的实时时刻拆成秒和纳秒。
      timespec ts = ceph::real_clock::to_timespec(real_when);
      return _wait_until(lock.mutex(), &ts);
    } else {
      // 非稳定时钟须提供与原生绝对期限兼容的转换。
      timespec ts = Clock::to_timespec(when);
      return _wait_until(lock.mutex(), &ts);
    }
  }
  // 从当前实时时刻加上相对时长，返回此次等待是否超时。
  template<class Rep, class Period>
  std::cv_status wait_for(
    std::unique_lock<mutex_debug>& lock,
    const std::chrono::duration<Rep, Period>& awhile) {
    ceph::real_time when{ceph::real_clock::now()};
    when += awhile;
    timespec ts = ceph::real_clock::to_timespec(when);
    // 传递底层锁地址，所有权仍由调用方的锁对象管理。
    return _wait_until(lock.mutex(), &ts);
  }
  // 限时等待谓词成立，返回最终条件值。
  template<class Rep, class Period, class Pred>
  bool wait_for(
    std::unique_lock<mutex_debug>& lock,
    const std::chrono::duration<Rep, Period>& awhile,
    Pred pred) {
    // 循环外只计算一次期限，虚假唤醒不会重新获得整段等待时间。
    ceph::real_time when{ceph::real_clock::now()};
    when += awhile;
    timespec ts = ceph::real_clock::to_timespec(when);
    // 先在锁内检查，已满足时无需进入原生等待。
    while (!pred()) {
      // 超时和状态改变可能同时发生，重获锁后以最后一次检查为准。
      if ( _wait_until(lock.mutex(), &ts) == std::cv_status::timeout) {
        return pred();
      }
    }
    return true;
  }
  // 唤醒一个等待者，已绑定时要求关联锁处于锁定状态。
  void notify_one();
  // 宽松模式跳过锁状态断言并忽略广播错误。
  void notify_all(bool sloppy = false);
private:
  // 共用绝对期限等待入口，区分正常醒来、超时和其他错误。
  std::cv_status _wait_until(mutex_debug* mutex, timespec* ts);
};

} // namespace ceph
