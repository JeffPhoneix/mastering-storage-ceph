// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <cassert>
#include <functional>

// 前置声明解释器线程状态，使用包装类的头文件无需展开 Python.h。
struct _ts;
typedef struct _ts PyThreadState;

#include <pthread.h>


/**
 * Wrap PyThreadState to carry a record of which POSIX thread
 * the thread state relates to.  This allows the Gil class to
 * validate that we're being used from the right thread.
 */
// 将借用的解释器状态与登记它的系统线程配对，供恢复时核验。
class SafeThreadState
{
  public:
  // 已有线程状态时立即记下调用线程身份。
  explicit SafeThreadState(PyThreadState *ts_);

  // 延后绑定的实例必须先用 set 填入有效状态才能交给 Gil。
  SafeThreadState()
    : ts(nullptr), thread(0)
  {
  }

  // 所属解释器由此指针确定，包装对象不负责销毁它。
  PyThreadState *ts;
  // 复用原状态时用这个线程号排除跨线程误用。
  pthread_t thread;

  // 重新绑定时同时更新线程身份，避免沿用上一次的归属。
  void set(PyThreadState *ts_)
  {
    ts = ts_;
    thread = pthread_self();
  }
};

//
// Use one of these in any scope in which you need to hold Python's
// Global Interpreter Lock.
//
// Do *not* nest these, as a second GIL acquire will deadlock (see
// https://docs.python.org/2/c-api/init.html#c.PyEval_RestoreThread)
//
// If in doubt, explicitly put a scope around the block of code you
// know you need the GIL in.
//
// See the comment in Gil::Gil for when to set new_thread == true
//
// 让进入 Python 的原生线程在当前作用域内持有 GIL，禁止重复进入。
class Gil {
public:
  // 禁止复制或赋值，避免两个守卫释放同一次获取的锁。
  Gil(const Gil&) = delete;
  Gil& operator=(const Gil&) = delete;

  // 仅原线程可用默认参数，外来回调线程应传 true 创建独立状态。
  Gil(SafeThreadState &ts, bool new_thread = false);
  // 退出时释放 GIL，只有临时创建的状态才随之销毁。
  ~Gil();

private:
  // 借用调用方的绑定记录，其生存期必须覆盖守卫。
  SafeThreadState &pThreadState;
  // 空指针表示复用了原状态，析构时只需分离。
  PyThreadState *pNewThreadState = nullptr;
};

// because the Python runtime could relinquish the GIL when performing GC
// and re-acquire it afterwards, we should enforce following locking policy:
// 1. do not acquire locks when holding the GIL, use a without_gil or
//    without_gil_t to guard the code which acquires non-gil locks.
// 2. always hold a GIL when calling python functions, for example, when
//    constructing a PyFormatter instance.
//
// a wrapper that provides a convenient RAII-style mechinary for acquiring
// and releasing GIL, like the macros of Py_BEGIN_ALLOW_THREADS and
// Py_END_ALLOW_THREADS.
// 从已持锁的 Python 调用进入可能等待管理器锁的原生代码。
struct without_gil_t {
  // 进入时保存当前状态并让出 GIL。
  without_gil_t();
  // 仅当内部没有提前恢复状态时才重新取锁。
  ~without_gil_t();
  // 暂停当前线程对解释器的访问，不能连续释放两次。
  void release_gil();
  // 重新绑定保存的状态，之后才可构造或释放 Python 对象。
  void acquire_gil();
private:
  // 非空表示还有一次待恢复的线程状态。
  PyThreadState *save = nullptr;
  friend struct with_gil_t;
};

// 在已让出 GIL 的外层区间中临时进入 Python。
struct with_gil_t {
  // 从外层守卫取回原线程状态。
  with_gil_t(without_gil_t& allow_threads);
  // 退出内层时让外层继续在无 GIL 状态下工作。
  ~with_gil_t();
private:
  // 借用同一个守卫，使内外层共享唯一的待恢复状态。
  without_gil_t& allow_threads;
};

// invoke func with GIL acquired
// 同步执行需要 Python 对象的回调，返回时再次让出 GIL。
template<typename Func>
auto with_gil(without_gil_t& no_gil, Func&& func) {
  with_gil_t gil{no_gil};
  return std::invoke(std::forward<Func>(func));
}

// 同步执行可能阻塞的原生操作，正常返回或异常展开都会重新持有 GIL。
template<typename Func>
auto without_gil(Func&& func) {
  without_gil_t no_gil;
  return std::invoke(std::forward<Func>(func));
}
