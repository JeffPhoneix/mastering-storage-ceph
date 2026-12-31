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


#ifndef CEPH_COND_H
#define CEPH_COND_H

#include "common/ceph_time.h" // for ceph::make_timespan()
#include "common/ceph_mutex.h"
#include "include/Context.h"

/**
 * context to signal a cond
 *
 * Generic context to signal a cond and store the return value.  We
 * assume the caller is holding the appropriate lock.
 */
// 完成方已持有等待方使用的锁时，用外部存储发布结果。
class C_Cond : public Context {
  // 借用等待方的条件变量，通知不保存结果。
  ceph::condition_variable& cond;   ///< Cond to signal
  // 调用方提供完成标志，供醒来后复查。
  bool *done;   ///< true if finish() has been called
  // 此版本必须提供可写的结果地址。
  int *rval;    ///< return value
public:
  // 绑定外部状态并在提交前重置完成标志。
  C_Cond(ceph::condition_variable &c, bool *d, int *r) : cond(c), done(d), rval(r) {
    *done = false;
  }
  // 调用者负责持锁，使等待方同时看到完成标志和返回值。
  void finish(int r) override {
    // 标记完成，稍后才进入等待的线程也能观察到。
    *done = true;
    // 写入原始结果，包括负错误码。
    *rval = r;
    // 唤醒所有等待者，重新取锁后才能读取结果。
    cond.notify_all();
  }
};

/**
 * context to signal a cond, protected by a lock
 *
 * Generic context to signal a cond under a specific lock. We take the
 * lock in the finish() callback, so the finish() caller must not
 * already hold it.
 */
// 适用于完成线程进入回调时尚未持有等待锁的场景。
class C_SafeCond : public Context {
  // 与等待方共享同一把锁，调用完成时不能重复持有它。
  ceph::mutex& lock;    ///< Mutex to take
  // 外部条件变量须比此次通知活得更久。
  ceph::condition_variable& cond;     ///< Cond to signal
  // 必填的完成标志用于区分收到通知和条件真正成立。
  bool *done;     ///< true after finish() has been called
  // 不需要业务结果时可省略该地址。
  int *rval;      ///< return value (optional)
public:
  // 构造时尚未取锁，应在向其他线程发布前完成初始化。
  C_SafeCond(ceph::mutex& l, ceph::condition_variable& c, bool *d, int *r=0)
    : lock(l), cond(c), done(d), rval(r) {
    *done = false;
  }
  // 自行取得等待锁并发布一次完成状态。
  void finish(int r) override {
    // 防止等待方检查完标志却在进入睡眠前错过通知。
    std::lock_guard l{lock};
    // 仅在提供了结果存储时写回错误码或成功值。
    if (rval)
      *rval = r;
    // 无论结果是否被保存，都结束本次等待。
    *done = true;
    // 持锁广播，等待者重新取得锁后检查完成标志。
    cond.notify_all();
  }
};

/**
 * Context providing a simple wait() mechanism to wait for completion
 *
 * The context will not be deleted as part of complete and must live
 * until wait() returns.
 */
// 把锁、完成条件和结果都放在对象内，允许调用方在栈上等待。
class C_SaferCond : public Context {
protected:
  // 序列化结果写入和所有等待方的条件检查。
  ceph::mutex lock;  ///< Mutex to take
  // 供无限等待与限时等待共用，醒来仍要复查标志。
  ceph::condition_variable cond;     ///< Cond to signal
  // 完成后保持为真，后续等待可立即读到结果。
  bool done = false; ///< true after finish() has been called
  // 初值零不能用来判定操作已经成功。
  int rval = 0;      ///< return value
public:
  // 无指定名称时使用统一的锁名。
  C_SaferCond() :
    C_SaferCond("C_SaferCond")
  {}
  // 用调用方指定的名称构造本对象独有的等待锁。
  explicit C_SaferCond(const std::string &name)
    : lock(ceph::make_mutex(name)) {}
  // 直接进入完成处理时也走保留对象的通知路径。
  void finish(int r) override { complete(r); }

  /// We overload complete in order to not delete the context
  // 覆盖默认的自删除行为，寿命仍由等待方管理。
  void complete(int r) override {
    // 在等待者重新取得锁之前完成标志和结果的写入。
    std::lock_guard l(lock);
    // 记录已收到完成，即使通知早于等待也不会丢失。
    done = true;
    // 原样保存业务返回值，不把失败转换成等待错误。
    rval = r;
    // 一次完成可唤醒所有正在等待的线程。
    cond.notify_all();
  }

  /// Returns rval once the Context is called
  // 阻塞到完成条件成立并返回业务结果。
  int wait() {
    // 使用可释放再取得的锁，让完成线程能在等待期间写入。
    std::unique_lock l{lock};
    // 先检查已完成情况，虚假唤醒后仍按同一条件复查。
    cond.wait(l, [this] { return done;});
    // 持锁复制结果，返回后调用方仍负责对象寿命。
    return rval;
  }

  /// Wait until the \c secs expires or \c complete() is called
  // 将可带小数的秒数转换成内部时长。
  int wait_for(double secs) {
    return wait_for(ceph::make_timespan(secs));
  }

  // 限时等待只限制本次阻塞时间，不撤销底层异步请求。
  int wait_for(ceph::timespan secs) {
    // 检查完成和进入限时等待使用同一把锁。
    std::unique_lock l{lock};
    // 已完成时优先返回保存的结果，零时长也适用。
    if (done) {
      return rval;
    }
    // 等待期间释放锁，到期或被通知后在锁内核对完成标志。
    if (cond.wait_for(l, secs, [this] { return done; })) {
      return rval;
    } else {
      // 超时返回正的错误号，迟到回调仍可能访问本对象。
      return ETIMEDOUT;
    }
  }
};

#endif
