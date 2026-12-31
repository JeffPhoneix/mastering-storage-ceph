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


#ifndef CEPH_LOCALLOCK_H
#define CEPH_LOCALLOCK_H

#include "SimpleLock.h"

// 在本 MDS 上协调目录项和 inode 的版本更新，也供 inode 静默操作排斥其他修改。
class LocalLockC : public SimpleLock {
public:
  // 把缓存对象和锁类型交给基类，等待队列按对象及锁类型区分。
  LocalLockC(MDSCacheObject *o, const LockType *t) :
    SimpleLock(o, t) {
    // 固定锁状态，能否进入由持有计数、独占请求和等待者决定。
    set_state(LOCK_LOCK); // always.
  }

  // 让 Locker 走本地申请和释放路径，无需向副本收集锁状态。
  bool is_locallock() const override {
    return true;
  }

  // 申请独占前，Locker 会先使依赖此锁的缓存失效。
  bool can_xlock_local() const {
    // 写锁须全部退出，独占请求归属则可由 set_xlock_done 在独占计数归零前清除。
    return !is_wrlocked() && !has_xlock_by();
  }

  // 允许多个写请求并存，但排队的独占请求优先于后来写者。
  bool can_wrlock() const {
    // 只要独占计数未归零或已有独占等待者，普通写请求就要等候重试。
    return !is_xlocked() && !is_waiter_for(SimpleLock::WAIT_XLOCK);
  }
  // 为本次修改登记写锁，调用方随后将锁记入自己的修改记录。
  void get_wrlock(client_t client) {
    // 直接取锁也必须满足准入条件，等待由 Locker 在调用前安排。
    ceph_assert(can_wrlock());
    // 首次持写锁时基类固定父对象，后续写者只增加计数。
    SimpleLock::get_wrlock();
    // 只记最近一次取锁的客户端，供编码 inode 时选择是否使用投影值。
    last_wrlock_client = client;
  }
  // 撤销一次持有，最后一个写者退出后由 Locker 唤醒独占等待者。
  void put_wrlock() {
    // 基类先递减计数，归零时解除对父对象的固定。
    SimpleLock::put_wrlock();
    // 还有写者时保留最近记录，即使刚退出的正是最近写者。
    if (get_num_wrlocks() == 0)
      // 清成默认客户端编号，避免空闲时沿用上一批写者的身份。
      last_wrlock_client = client_t();
  }
  // 版本锁的调用者用此值与应答目标比较，不能据此枚举当前持锁者。
  client_t get_last_wrlock_client() const {
    return last_wrlock_client;
  }

  void print(std::ostream& out) const override {
    out << "(";
    _print(out);
    if (last_wrlock_client >= 0)
      out << " last_client=" << last_wrlock_client;
    out << ")";
  }

private:
  // 初始值为 client_t 默认的负值，每次成功取写锁时覆盖。
  client_t last_wrlock_client;
};
#endif
