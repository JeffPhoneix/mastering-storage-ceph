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


#include "Python.h"

#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

#include "Gil.h"

// 核对当前解释器状态确实属于执行这段代码的线程。
static void assert_gil()
{
  /* Using PyGILState_Check() isn't appropriate:
   *
   * https://docs.python.org/3/c-api/init.html#c.PyGILState_Check
   *
   * "Only if it has had its thread state initialized via PyGILState_Ensure()
   * will it return 1."
   *
   * We got away with it for a while due to:
   *
   * "Note: If the current Python process has ever created a subinterpreter,
   * this function will always return 1."
   *
   * Instead, use PyThreadState_Get() and use ts->thread_id to confirm that it's
   * the right thread (ts->thread_id isn't necessarily stable, and may need to
   * change in the future).  Once we no longer need to support python versions
   * prior to 3.13, this can be PyThreadState_GetUnchecked().
   */
  // 读取已绑定状态要求调用者已经持锁，不能用它试探能否取锁。
  auto *ts = PyThreadState_Get();
  ceph_assert(ts != nullptr);
  // 对照 Python 线程标识，排除误绑其他系统线程的状态。
  ceph_assert(ts->thread_id == PyThread_get_thread_ident());
}

// 登记已有状态，供同线程恢复或跨线程定位解释器。
SafeThreadState::SafeThreadState(PyThreadState *ts_)
    : ts(ts_)
{
  // 空状态无法提供创建临时状态所需的解释器。
  ceph_assert(ts != nullptr);
  thread = pthread_self();
}

// 在调用者指定的线程模式下进入模块所属解释器。
Gil::Gil(SafeThreadState &ts, bool new_thread) : pThreadState(ts)
{
  //
  // If called from a separate OS thread (i.e. a thread not created
  // by Python, that does't already have a python thread state that
  // was created when that thread was active), we need to manually
  // create and switch to a python thread state specifically for this
  // OS thread.
  //
  // Note that instead of requring the caller to set new_thread == true
  // when calling this from a separate OS thread, we could figure out
  // if this was necessary automatically, as follows:
  //
  //   if (pThreadState->thread_id != PyThread_get_thread_ident()) {
  //
  // However, this means we're accessing pThreadState->thread_id, but
  // the Python C API docs say that "The only public data member is
  // PyInterpreterState *interp", i.e. doing this would violate
  // something that's meant to be a black box.
  //
  // 命令完成等外来线程只复用解释器，不能沿用提交线程的执行状态。
  if (new_thread) {
    pNewThreadState = PyThreadState_New(pThreadState.ts->interp);
    // 等到取得 GIL 并绑定新状态后才能调用 Python。
    PyEval_RestoreThread(pNewThreadState);
    dout(20) << "Switched to new thread state " << pNewThreadState << dendl;
  } else {
    // Acquire the GIL, set the current thread state
    // 原线程可接续此前由 SaveThread 分离的状态。
    PyEval_RestoreThread(pThreadState.ts);
    dout(25) << "GIL acquired for thread state " << pThreadState.ts << dendl;
    // 这里比较的是登记时记录的 POSIX 线程号。
    ceph_assert(pthread_self() == pThreadState.thread);
  }
  // 两条路径都要通过解释器侧的线程身份检查。
  assert_gil();
}

// 退出 Python 时按状态的所有权决定是否回收。
Gil::~Gil()
{
  // Release the GIL, reset the thread state to NULL
  // 只有外来线程的临时状态归本守卫所有。
  if (pNewThreadState != nullptr) {
    dout(20) << "Destroying new thread state " << pNewThreadState << dendl;
    // 清理可能释放 Python 引用，必须在分离状态前完成。
    PyThreadState_Clear(pNewThreadState);
    // 先解除当前绑定并释放 GIL，再删除已分离的状态。
    PyEval_SaveThread();
    PyThreadState_Delete(pNewThreadState);
  } else {
    // 保留原线程状态供下次进入同一解释器时恢复。
    PyEval_SaveThread();
  }
  dout(25) << "GIL released for thread state " << pThreadState.ts << dendl;
}

// 从 Python 回到可能阻塞的原生代码前先核实持锁前提。
without_gil_t::without_gil_t()
{
  assert_gil();
  // 保存调用线程的状态，使其他线程能进入解释器。
  release_gil();
}

// 离开原生代码时补回尚未恢复的 GIL。
without_gil_t::~without_gil_t()
{
  // 若调用方已显式取锁，重复恢复会阻塞自己。
  if (save) {
    acquire_gil();
  }
}

// 记录本次分离的状态，供后续在同一线程上继续执行。
void without_gil_t::release_gil()
{
  save = PyEval_SaveThread();
}

// 取回 GIL 并消费一次保存的状态。
void without_gil_t::acquire_gil()
{
  // 没有待恢复状态意味着调用顺序错误。
  assert(save);
  PyEval_RestoreThread(save);
  // 清空标记，外层析构时无需再取锁。
  save = nullptr;
}

// 借外层保存的状态进入需要操作 Python 对象的短作用域。
with_gil_t::with_gil_t(without_gil_t& allow_threads)
  : allow_threads{allow_threads}
{
  allow_threads.acquire_gil();
}

// 结束临时访问，把新保存的状态交还外层守卫。
with_gil_t::~with_gil_t()
{
  allow_threads.release_gil();
}
