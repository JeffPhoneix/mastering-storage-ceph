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

#ifndef CEPH_COMMON_MUTEX_DEBUG_H
#define CEPH_COMMON_MUTEX_DEBUG_H

#include <atomic>
#include <system_error>
#include <thread>

#include <pthread.h>

#include "include/ceph_assert.h"
#include "include/common_fwd.h"

#include "ceph_time.h"
#include "likely.h"
#include "lockdep.h"

namespace ceph {
namespace mutex_debug_detail {

// 互斥锁和读写锁共用锁组登记与独占持有者记录。
class mutex_debugging_base
{
protected:
  // 依赖图以组名合并同名实例。
  std::string group;
  // 负一表示尚未取得锁组编号，运行时可延迟登记。
  int id = -1;
  // 本实例是否参与全局锁序跟踪。
  bool lockdep;   // track this mutex using lockdep_*
  // 请求在依赖边或持锁记录上保留调用栈。
  bool backtrace; // gather backtrace on lock acquisition

  // 普通锁记录持有层数，读写锁只用它统计独占持有。
  std::atomic<int> nlock = 0;
  // 独占持有线程的身份，最后一层释放时清空。
  std::atomic<std::thread::id> locked_by = {};

  // 实例和全局开关同时开启才访问依赖图。
  bool _enable_lockdep() const {
    return lockdep && g_lockdep;
  }
  // 为当前组取得可复用的编号。
  void _register();
  // 在可能阻塞前检查从已有锁到目标组的依赖。
  void _will_lock(bool recursive=false); // about to lock
  // 原生加锁成功后登记到当前线程的持锁集合。
  void _locked(); // just locked
  // 在原生锁交给下一线程前撤销持有记录。
  void _will_unlock(); // about to unlock

  // 保存每个实例的跟踪选项，按需注册组名。
  mutex_debugging_base(std::string group, bool ld = true, bool bt = false);
  // 锁层数必须归零才可解除组引用。
  ~mutex_debugging_base();

public:
  // 只检查是否存在持有层，不区分持有线程。
  bool is_locked() const {
    return (nlock > 0);
  }
  // 用独占持有者记录校验当前线程，不能据此认定读锁归属。
  bool is_locked_by_me() const {
    // 先获取已发布的计数，未持有时不比较线程身份。
    if (nlock.load(std::memory_order_acquire) <= 0) {
      return false;
    }
    // 与登记时先写身份再发布计数的顺序配合。
    return locked_by.load(std::memory_order_relaxed) == std::this_thread::get_id();
  }

  // 布尔转换询问当前线程是否持有。
  operator bool() const {
    return is_locked_by_me();
  }
};

// Since this is a /debugging/ mutex just define it in terms of the
// pthread error check mutex.
// 由模板参数固定原生互斥类型与允许的持有层数。
template<bool Recursive>
class mutex_debug_impl : public mutex_debugging_base
{
private:
  // 实际阻塞和互斥由这把原生锁承担。
  pthread_mutex_t m;

  // 创建原生锁并选择递归或错误检查属性。
  void _init() {
    pthread_mutexattr_t a;
    pthread_mutexattr_init(&a);
    int r;
    // 递归实例允许同线程重复进入。
    if (recursive)
      r = pthread_mutexattr_settype(&a, PTHREAD_MUTEX_RECURSIVE);
    else
      // 普通实例使用错误检查属性以暴露错误重入。
      r = pthread_mutexattr_settype(&a, PTHREAD_MUTEX_ERRORCHECK);
    // 属性设置和原生锁初始化均要求成功。
    ceph_assert(r == 0);
    r = pthread_mutex_init(&m, &a);
    ceph_assert(r == 0);
  }

  // 决定本次操作是否执行依赖钩子。
  bool enable_lockdep(bool no_lockdep) const {
    // 递归实例跳过操作级锁序跟踪，仍维护自身层数。
    if (recursive) {
      return false;
    // 调用方可以仅对这次操作禁用依赖记录。
    } else if (no_lockdep) {
      return false;
    } else {
      // 未局部禁用时再核对实例与全局开关。
      return _enable_lockdep();
    }
  }

public:
  // 供构造和持有层检查共用的编译期策略。
  static constexpr bool recursive = Recursive;

  // 先初始化锁组信息，再建立原生互斥对象。
  mutex_debug_impl(std::string group, bool ld = true, bool bt = false)
    : mutex_debugging_base(group, ld, bt) {
    _init();
  }

  // Mutex is Destructible
  // 销毁原生锁必须成功，仍被占用会违反生命周期约束。
  ~mutex_debug_impl() {
    int r = pthread_mutex_destroy(&m);
    ceph_assert(r == 0);
  }

  // Mutex concept is non-Copyable
  // 禁止复制原生锁及其持有状态。
  mutex_debug_impl(const mutex_debug_impl&) = delete;
  mutex_debug_impl& operator =(const mutex_debug_impl&) = delete;

  // Mutex concept is non-Movable
  // 禁止移动，保持条件变量所绑定的地址稳定。
  mutex_debug_impl(mutex_debug_impl&&) = delete;
  mutex_debug_impl& operator =(mutex_debug_impl&&) = delete;

  // 竞争时进入阻塞式原生取锁路径。
  void lock_impl() {
    int r = pthread_mutex_lock(&m);
    // Allowed error codes for Mutex concept
    // 权限、死锁和忙错误携带原生错误码抛出。
    if (unlikely(r == EPERM ||
		 r == EDEADLK ||
		 r == EBUSY)) {
      throw std::system_error(r, std::generic_category());
    }
    // 其余返回只接受成功，失败不能登记持有者。
    ceph_assert(r == 0);
  }

  // 原生解锁路径不抛异常，失败按断言处理。
  void unlock_impl() noexcept {
    int r = pthread_mutex_unlock(&m);
    ceph_assert(r == 0);
  }

  // 尝试一次原生取锁，区分竞争与异常。
  bool try_lock_impl() {
    int r = pthread_mutex_trylock(&m);
    switch (r) {
    // 仅成功才允许上层登记持有状态。
    case 0:
      return true;
    // 锁忙交给调用方决定返回还是转为阻塞。
    case EBUSY:
      return false;
    // 其他错误不能作为普通竞争吞掉。
    default:
      throw std::system_error(r, std::generic_category());
    }
  }
  // 条件变量用该地址执行原子放锁等待。
  pthread_mutex_t* native_handle() {
    return &m;
  }

  // 在取得原生锁后发布线程身份和持有层数。
  void _post_lock() {
    // 非递归实例进入前必须没有旧持有层。
    if (!recursive) {
      ceph_assert(nlock.load(std::memory_order_relaxed) == 0);
    }
    // 先记录身份，再用释放语义发布新增层数。
    locked_by.store(std::this_thread::get_id(), std::memory_order_relaxed);
    nlock.fetch_add(1, std::memory_order_release);
  }

  // 放开原生锁前验证归属并扣减一层。
  void _pre_unlock() {
    const int current_nlock = nlock.load(std::memory_order_relaxed);
    // 递归锁允许多层，普通锁只能恰好持有一层。
    if (recursive) {
      ceph_assert(current_nlock > 0);
    } else {
      ceph_assert(current_nlock == 1);
    }
    // 即使计数合法也不允许其他线程代为解锁。
    ceph_assert(locked_by.load(std::memory_order_relaxed) == std::this_thread::get_id());
    // 只有最外层释放时清除身份，内层返回后仍归原线程。
    if (current_nlock == 1)
      locked_by.store(std::thread::id(), std::memory_order_relaxed);
    nlock.fetch_sub(1, std::memory_order_release);
  }

  // 非阻塞入口拒绝普通锁自重入，不预先登记等待边。
  bool try_lock(bool no_lockdep = false) {
    ceph_assert(recursive || !is_locked_by_me());
    return _try_lock(no_lockdep);
  }

  // 阻塞入口先检查锁序，再尝试无需等待的路径。
  void lock(bool no_lockdep = false) {
    ceph_assert(recursive || !is_locked_by_me());
    // 在可能阻塞前查环，避免等到双方都已睡眠才发现。
    if (enable_lockdep(no_lockdep))
      _will_lock(recursive);

    // 快路径已登记持有状态，成功时不能重复记账。
    if (_try_lock(no_lockdep))
      return;

    // 只有原生尝试报告忙才转为阻塞等待。
    lock_impl();
    // 慢路径成功取得原生锁后再登记依赖表。
    if (enable_lockdep(no_lockdep))
      _locked();
    // 最后发布本实例的持有状态。
    _post_lock();
  }

  // 在原生锁仍排斥其他进入者时撤销两类持有记录。
  void unlock(bool no_lockdep = false) {
    _pre_unlock();
    // 依赖跟踪开关应与对应取锁操作配对。
    if (enable_lockdep(no_lockdep))
      _will_unlock();
    // 最后放开原生锁，后继线程此后才能登记自己。
    unlock_impl();
  }

private:
  // 两个入口共用一次尝试，失败时不增加持有层数。
  bool _try_lock(bool no_lockdep) {
    bool locked = try_lock_impl();
    // 只有成功者才更新线程持锁集合和本地身份。
    if (locked) {
      if (enable_lockdep(no_lockdep))
	_locked();
      _post_lock();
    }
    return locked;
  }
};


} // namespace mutex_debug_detail
// 普通互斥锁禁止同线程重复持有。
typedef mutex_debug_detail::mutex_debug_impl<false> mutex_debug;
// 递归互斥锁要求每一层取得都有一次释放。
typedef mutex_debug_detail::mutex_debug_impl<true> mutex_recursive_debug;
} // namespace ceph

#endif
