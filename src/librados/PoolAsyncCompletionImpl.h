// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIBRADOS_POOLASYNCCOMPLETIONIMPL_H
#define CEPH_LIBRADOS_POOLASYNCCOMPLETIONIMPL_H

#include "common/ceph_mutex.h"

#include <boost/intrusive_ptr.hpp>

#include "include/rados/librados.h"
#include "include/rados/librados.hpp"

namespace librados {
  // 池管理请求通过这份独立状态把命令结果交给同步等待者或用户回调。
  struct PoolAsyncCompletionImpl {
    // 保护引用、回调登记以及结果和完成位的发布。
    ceph::mutex lock = ceph::make_mutex("PoolAsyncCompletionImpl lock");
    // 命令结束时唤醒所有等待同一结果的线程。
    ceph::condition_variable cond;
    // 创建者持有初始引用，异步任务借助侵入式指针另取引用。
    int ref = 1;
    // 保存命令返回码，初始零值只有在完成后才可解释为成功。
    int rval = 0;
    // 外部释放标记只用于检查重复释放，不参与完成判定。
    bool released = false;
    // 结果写入后置位，用户回调可能尚未返回。
    bool done = false;

    // 池操作只有一个可选回调入口。
    rados_callback_t callback = nullptr;
    // 回调参数由调用方保管到回调退出。
    void *callback_arg = nullptr;

    // 默认创建尚未完成且没有用户回调的句柄。
    PoolAsyncCompletionImpl() = default;

    // 将回调和参数作为一对登记，完成后再设置不会补调。
    int set_callback(void *cb_arg, rados_callback_t cb) {
      // 与完成任务读取回调及参数共用一把锁。
      std::scoped_lock l(lock);
      callback = cb;
      callback_arg = cb_arg;
      return 0;
    }
    // 仅在提交成功后等待，wait 返回零时仍须另取命令结果。
    int wait() {
      std::unique_lock l(lock);
      // 睡眠时让出锁，每次醒来重查完成位以排除虚假唤醒。
      while (!done)
	cond.wait(l);
      return 0;
    }
    // 只查询命令是否结束，不保证用户代码已退出。
    int is_complete() {
      std::scoped_lock l(lock);
      return done;
    }
    // 在锁内读取已保存的结果，本身不会阻塞等待命令结束。
    int get_return_value() {
      std::scoped_lock l(lock);
      return rval;
    }
    // 为新持有者增加引用，禁止从零恢复计数。
    void get() {
      std::scoped_lock l(lock);
      ceph_assert(ref > 0);
      // 在锁内增加计数，避免与其他持有者的归还操作相互覆盖。
      ref++;
    }
    // 此处只标记释放，IoCtxImpl::application_enable 另调 put 才归还初始引用。
    void release() {
      std::scoped_lock l(lock);
      // 持锁检查并标记，重复释放将触发断言。
      ceph_assert(!released);
      released = true;
    }
    // 归还一份引用，最后一个持有者负责销毁。
    void put() {
      std::unique_lock l(lock);
      // 在锁内确定剩余引用数，先解锁再释放内嵌互斥量。
      int n = --ref;
      l.unlock();
      // 仍有回调引用时保留对象。
      if (!n)
	delete this;
    }
  };

  // 侵入式指针取得所有权时计入池操作的引用数。
  inline void intrusive_ptr_add_ref(PoolAsyncCompletionImpl* p) {
    p->get();
  }
  // 指针销毁或重置时归还对应引用。
  inline void intrusive_ptr_release(PoolAsyncCompletionImpl* p) {
    p->put();
  }

  // 将池命令的最终状态传给等待者和可选的用户回调。
  class CB_PoolAsync_Safe {
    // 排队期间持有强引用，用户释放外部句柄后仍可交付结果。
    boost::intrusive_ptr<PoolAsyncCompletionImpl> p;

  public:
    // 池创建和删除在取得 OSDMap 后才构造此任务，此前失败会直接返回错误。
    explicit CB_PoolAsync_Safe(boost::intrusive_ptr<PoolAsyncCompletionImpl> p)
      : p(p) {}
    // 未转出时由成员析构自动归还引用。
    ~CB_PoolAsync_Safe() = default;

    // 单次消费命令结果，先发布完成状态再调用用户函数。
    void operator()(int r) {
      // 局部强引用覆盖整个调用，用户回调中释放句柄也不会提前析构。
      auto c(std::move(p));
      // 与等待者互斥，确保观察到完成时返回码也已写入。
      std::unique_lock l(c->lock);
      c->rval = r;
      c->done = true;
      // 即使没有用户回调，等待者也需要这次唤醒。
      c->cond.notify_all();

      // 有回调才在锁内取出匹配的函数与实参。
      if (c->callback) {
	rados_callback_t cb = c->callback;
	void *cb_arg = c->callback_arg;
	// 让出锁供回调重入查询，也允许等待者先于回调返回。
	l.unlock();
	cb(c.get(), cb_arg);
	// 恢复持锁状态，作用域结束时锁先于局部强引用释放。
	l.lock();
      }
    }
  };
}
#endif
