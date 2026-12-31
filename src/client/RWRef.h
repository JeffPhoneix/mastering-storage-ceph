// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 * ============
 *
 * This is a common read/write reference framework, which will work
 * simliarly to a RW lock, the difference here is that for the "readers"
 * they won't hold any lock but will increase a reference instead when
 * the "require" state is matched, or set a flag to tell the callers
 * that the "require" state is not matched and also there is no any
 * wait mechanism for "readers" to wait the state until it matches. It
 * will let the callers determine what to do next.
 *
 * The usage, such as in libcephfs's client/Client.cc case:
 *
 * The Readers:
 *
 *   For the ll_read()/ll_write(), etc fucntions, they will work as
 *   "readers", in the beginning they just need to define a RWRef
 *   object and in RWRef constructor it will check if the state is
 *   MOUNTED or MOUTING, if not it will fail and return directly with
 *   doing nothing, or it will increase the reference and continue.
 *   And when destructing the RWRef object, in the RWRef destructor
 *   it will decrease the reference and notify the "writers" who maybe
 *   waiting.
 *
 * The Writers:
 *
 *   And for the _unmount() function , as a "writer", in the beginning
 *   it will also just need to define a RWRef object and in RWRef
 *   constructor it will update the state to next stage first, which then
 *   will fail all the new comming "readers", and then wait for all the
 *   "readers" to finish.
 *
 * With this we can get rid of the locks for all the "readers" and they
 * can run in parallel. And we won't have any potential deadlock issue
 * with RWRef, such as:
 *
 * With RWLock:
 *
 *     ThreadA:                           ThreadB:
 *
 *     write_lock<RWLock1>.lock();        another_lock.lock();
 *     state = NEXT_STATE;                ...
 *     another_lock.lock();               read_lock<RWLock1>.lock();
 *     ...                                if (state == STATE) {
 *                                          ...
 *                                        }
 *                                        ...
 *
 * With RWRef:
 *
 *     ThreadA:                           ThreadB:
 *
 *     w = RWRef(myS, NEXT_STATE, false); another_lock.lock();
 *     another_lock.lock();               r = RWRef(myS, STATE);
 *     ...                                if (r.is_state_satisfied()) {
 *                                          ...
 *                                        }
 *                                        ...
 *
 * And also in ThreadA, if it needs to do the cond.wait(&another_lock),
 * it will goto sleep by holding the write_lock<RWLock1> for the RWLock
 * case, if the ThreadBs are for some IOs, they may stuck for a very long
 * time that may get timedout in the uplayer which may keep retrying.
 * With the RWRef, the ThreadB will fail or continue directly without any
 * stuck, and the uplayer will knew what next to do quickly.
 */

#ifndef CEPH_RWRef_Posix__H
#define CEPH_RWRef_Posix__H

#include <string>
#include "include/ceph_assert.h"
#include "common/ceph_mutex.h"

/* The status mechanism info */
// 同一状态机的所有读写引用共享阶段、在途计数和等待队列。
template<typename T>
struct RWRefState {
  public:
    // 允许引用在同一临界区内判定阶段并修改计数。
    template <typename T1> friend class RWRef;

    /*
     * This will be status mechanism. Currently you need to define
     * it by yourself.
     */
    // 客户端分别用独立实例记录初始化阶段和挂载阶段。
    T state;

    /*
     * User defined method to check whether the "require" state
     * is in the proper range we need.
     *
     * For example for the client/Client.cc:
     * In some reader operation cases we need to make sure the
     * client state is in mounting or mounted states, then it
     * will set the "require = mounting" in class RWRef's constructor.
     * Then the check_reader_state() should return truth if the
     * state is already in mouting or mounted state.
     */
    // 由派生类决定可进入的阶段，例如挂载中和已挂载均可接受低层写请求。
    virtual int check_reader_state(T require) const = 0;

    /*
     * User defined method to check whether the "require" state
     * is in the proper range we need.
     *
     * This will usually be the state migration check.
     */
    // 持锁检查当前阶段能否迁移到目标，返回非零才由本次写方发布目标。
    virtual int check_writer_state(T require) const = 0;

    /*
     * User defined method to check whether the "require"
     * state is valid or not.
     */
    // 在取锁前校验目标值是否属于该状态机的合法取值。
    virtual bool is_valid_state(T require) const = 0;

    // 只返回取锁时的阶段快照，不为调用者增加在途引用。
    int64_t get_state() const {
      // 与写方发布阶段互斥，离开函数后阶段仍可变化。
      std::scoped_lock l{lock};
      return state;
    }

    // 精确比较阶段，区别于允许多个阶段通过的读方准入检查。
    bool check_current_state(T require) const {
      // 非法阶段属于调用错误，直接触发断言。
      ceph_assert(is_valid_state(require));

      // 持锁比较以免与卸载等状态切换同时访问同一字段。
      std::scoped_lock l{lock};
      return state == require;
    }

    // 从给定阶段和已有读引用数开始，默认没有在途读方。
    RWRefState(T init_state, const char *lockname, uint64_t _reader_cnt=0)
      : state(init_state), lock(ceph::make_mutex(lockname)), reader_cnt(_reader_cnt) {}
    // 状态对象须覆盖所有借用它的引用和等待者的生命周期。
    virtual ~RWRefState() {}

  private:
    // 只保护阶段与计数的检查和更新，业务执行期间不持续持有。
    mutable ceph::mutex lock;
    // 写方在此等待最后一个已准入读方退出。
    ceph::condition_variable cond;
    // 计数单位是成功取得的读引用，文件写操作也可占一个读引用。
    uint64_t reader_cnt = 0;
};

// 用局部对象的生存期记录一次准入或阶段迁移。
template<typename T>
class RWRef {
public:
  // 禁止复制，避免只登记一次却在两次析构时扣减引用。
  RWRef(const RWRef& other) = delete;
  // 禁止赋值覆盖仍负有归还义务的引用。
  const RWRef& operator=(const RWRef& other) = delete;

  // 默认尝试取得读引用，传入 false 则尝试切换阶段。
  RWRef(RWRefState<T> &s, T require, bool ir=true)
    :S(s), is_reader(ir) {
    // 先排除不属于此状态机的目标值。
    ceph_assert(S.is_valid_state(require));

    // 将准入判断与登记放在同一锁内，卸载方不能在两者之间看到零计数。
    std::scoped_lock l{S.lock};
    // 读方只尝试一次，阶段不符时由调用者决定如何返回。
    if (likely(is_reader)) { // Readers will update the reader_cnt
      // 由具体状态机解释 require，失败时保留未满足标记。
      if (S.check_reader_state(require)) {
        // 先记入在途数量，写方随后即使切换阶段也须等此引用归还。
        S.reader_cnt++;
        satisfied = true;
      }
    } else { // Writers will update the state
      is_reader = false;

      /*
       * If the current state is not the same as "require"
       * then update the state and we are the first writer.
       *
       * Or if there already has one writer running or
       * finished, it will let user to choose to continue
       * or just break.
       */
      // 只有允许的迁移才授予本次写方推进阶段的资格。
      if (S.check_writer_state(require)) {
        first_writer = true;
        // 先发布新阶段，使后续读方立即按新条件判断。
        S.state = require;
      }
      // 写方即使未迁移也返回满足，卸载方须另查 is_first_writer。
      satisfied = true;
    }
  }

  /*
   * Whether the "require" state is in the proper range of
   * the states.
   */
  // 读取构造时的准入结果，不重新判断当前阶段。
  bool is_state_satisfied() const {
    return satisfied;
  }

  /*
   * Update the state, and only the writer could do the update.
   */
  // 供写方直接发布后续阶段，此处不再调用迁移检查。
  void update_state(T new_state) {
    // 读引用无权改写阶段，新值也必须属于合法枚举。
    ceph_assert(!is_reader);
    ceph_assert(S.is_valid_state(new_state));

    // 与新读方的准入检查串行，更新后不自动等待旧引用。
    std::scoped_lock l{S.lock};
    S.state = new_state;
  }

  /*
   * For current state whether we are the first writer or not
   */
  // 标识本实例是否在构造时完成了迁移，供重复卸载等路径早退。
  bool is_first_writer() const {
    return first_writer;
  }

  /*
   * Will wait for all the in-flight "readers" to finish
   */
  // 写方先切到拒绝新读方的阶段，再等待已登记的操作结束。
  void wait_readers_done() {
    // Only writers can wait
    // 读方若等待计数归零会把自己的引用也等在内。
    ceph_assert(!is_reader);

    // 使用计数所属的锁，Client 卸载路径在等待结束后才取 client_lock。
    std::unique_lock l{S.lock};

    // 等待期间释放状态锁让读方析构，醒来重新持锁检查计数是否归零。
    S.cond.wait(l, [this] {
      return !S.reader_cnt;
    });
  }

  // 仅归还本实例实际取得的读引用，写方退出不回滚阶段。
  ~RWRef() {
    // 归还和唤醒与写方检查计数共用一把锁。
    std::scoped_lock l{S.lock};
    // 写方从未计入在途数量。
    if (!is_reader)
      return;

    // 未通过准入的读方没有可扣减的计数。
    if (!satisfied)
      return;

    /*
     * Decrease the refcnt and notify the waiters
     */
    // 仅最后一个读方唤醒所有等待者，避免每次归还都唤醒写方。
    if (--S.reader_cnt == 0)
      S.cond.notify_all();
  }

private:
  // 借用调用者的状态对象，引用自身不拥有状态机。
  RWRefState<T> &S;
  // 读方据此判断是否已登记，写方构造后恒为真。
  bool satisfied = false;
  // 仅在本实例成功改变阶段时置位。
  bool first_writer = false;
  // 记录析构时是否应走读引用归还路径。
  bool is_reader = true;
};

#endif // !CEPH_RWRef_Posix__H
