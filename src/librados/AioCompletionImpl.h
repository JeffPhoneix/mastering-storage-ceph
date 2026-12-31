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

#ifndef CEPH_LIBRADOS_AIOCOMPLETIONIMPL_H
#define CEPH_LIBRADOS_AIOCOMPLETIONIMPL_H

#include "common/ceph_mutex.h"
#include "include/buffer.h"
#include "include/xlist.h"
#include "osd/osd_types.h"

// 完成对象通过所属上下文找到回调执行器和在途写队列。
class IoCtxImpl;

// 一次异步请求共享这份状态，提交者、完成处理器和排队的回调分别持有引用。
struct librados::AioCompletionImpl {
  // 等待者与完成路径用同一把锁交接结果、回调状态和引用计数。
  ceph::mutex lock = ceph::make_mutex("AioCompletionImpl lock", false);
  // 结果就绪和回调退出都可能唤醒等待者，醒来后须重查各自条件。
  ceph::condition_variable cond;
  // 初始引用交给创建者，结果初值为零，单看这个值无法判断是否完成。
  int ref = 1, rval = 0;
  // 只记录外部句柄是否释放，防止重复归还初始引用。
  bool released = false;
  // 置位表示请求已有结果，此时用户回调可能还在队列中。
  bool complete = false;
  // Objecter 可在完成前写回对象版本，禁用读版本的路径会改填最大值。
  version_t objver = 0;
  // aio_cancel 用首次提交回填的事务号查找请求，Objecter 换号重提时不会同步更新这里。
  ceph_tid_t tid = 0;

  // 两个回调均可省略，执行完毕后清空函数指针供等待者判断。
  rados_callback_t callback_complete = nullptr, callback_safe = nullptr;
  // 两套回调各自接收注册时的用户指针，完成对象不管理其指向的内存。
  void *callback_complete_arg = nullptr, *callback_safe_arg = nullptr;

  // for read
  // 读路径设置此标志，写队列的摘除条件另看写序号。
  bool is_read = false;
  // 裸缓冲区接口借此成员让接收用的分段列表跨过提交函数的返回。
  bufferlist bl;
  // 指向需按实际长度结算的输出列表，复合读可由子操作自行接收结果。
  bufferlist *blp = nullptr;
  // 非空时记录调用者的目标地址，以便检查是否需要把数据拷回。
  char *out_buf = nullptr;

  // 借用提交上下文，排队写另由队列持有上下文引用。
  IoCtxImpl *io = nullptr;
  // 零表示未登记写，摘链后序号仍保留，不能据此判断写是否还在队列中。
  ceph_tid_t aio_write_seq = 0;
  // 内嵌节点让乱序完成的写直接将自己从链表摘下。
  xlist<AioCompletionImpl*>::item aio_write_list_item;

  // 节点反向指向本对象，队首可据此取得最早未完成的写序号。
  AioCompletionImpl() : aio_write_list_item(this) { }

  // 提交前登记函数和参数，派发任务在锁外读取它们，不能与执行中的任务并发改写。
  int set_complete_callback(void *cb_arg, rados_callback_t cb) {
    // 与完成路径检查是否需要派发回调的步骤互斥。
    std::scoped_lock l{lock};
    callback_complete = cb;
    callback_complete_arg = cb_arg;
    return 0;
  }
  // 为兼容接口独立登记安全回调，调用方应在提交前完成注册。
  int set_safe_callback(void *cb_arg, rados_callback_t cb) {
    // 在锁内成对更新函数与参数，实际调用发生在锁外。
    std::scoped_lock l{lock};
    callback_safe = cb;
    callback_safe_arg = cb_arg;
    return 0;
  }
  // 等到结果可读，返回零只表示等待结束，请求错误另取。
  int wait_for_complete() {
    std::unique_lock l{lock};
    // 等待时释放锁让完成路径写入结果，重新取锁后才能通过谓词。
    cond.wait(l, [this] { return complete; });
    return 0;
  }
  // 安全等待沿用同一个完成位，没有第二轮应答等待。
  int wait_for_safe() {
    return wait_for_complete();
  }
  // 在锁内查询结果是否就绪，不等待正在执行的用户代码。
  int is_complete() {
    std::scoped_lock l{lock};
    return complete;
  }
  // 安全状态与普通完成状态共享同一次判断。
  int is_safe() {
    return is_complete();
  }
  // 等待两种回调指针清空，stat 和 stat2 仅注册 safe 时没有任务负责清空它。
  int wait_for_complete_and_cb() {
    std::unique_lock l{lock};
    // 已登记的函数指针在调用期间仍非空，回调不能在自身内部等这个条件。
    cond.wait(l, [this] { return complete && !callback_complete && !callback_safe; });
    return 0;
  }
  // 安全接口也等待两类回调全部清空。
  int wait_for_safe_and_cb() {
    return wait_for_complete_and_cb();
  }
  // 一次持锁读取完成位和两个指针，避免拼接不同阶段的状态。
  int is_complete_and_cb() {
    std::scoped_lock l{lock};
    return complete && !callback_complete && !callback_safe;
  }
  // 非阻塞安全查询与包含回调的完成查询使用相同条件。
  int is_safe_and_cb() {
    return is_complete_and_cb();
  }
  // 读取当前结果，不隐含等待，调用方应先确认完成。
  int get_return_value() {
    std::scoped_lock l{lock};
    return rval;
  }
  // 完成后取本次请求的版本，避免混用上下文的同步操作版本。
  uint64_t get_version() {
    std::scoped_lock l{lock};
    return objver;
  }

  // 未持锁的提交路径在交出对象前先取得独立引用。
  void get() {
    std::scoped_lock l{lock};
    _get();
  }
  // 已持锁的回调构造路径直接加引用，避免重复取锁。
  void _get() {
    ceph_assert(ceph_mutex_is_locked(lock));
    // 引用归零的对象不能再交给新任务。
    ceph_assert(ref > 0);
    ++ref;
  }
  // 外部句柄只允许释放一次，已经排队的任务仍可持有对象。
  void release() {
    lock.lock();
    // 在同一临界区检查并标记，随后归还创建时的引用。
    ceph_assert(!released);
    released = true;
    put_unlock();
  }
  // 内部持有者归还自己的引用，不修改外部释放标志。
  void put() {
    lock.lock();
    put_unlock();
  }
  // 调用方交出锁和一份引用，返回后不能再假定对象存活。
  void put_unlock() {
    ceph_assert(ref > 0);
    // 在锁内决定谁负责销毁，先解锁再销毁对象内嵌的锁。
    int n = --ref;
    lock.unlock();
    // 仅最后一个持有者负责释放存储。
    if (!n)
      delete this;
  }
};

namespace librados {
// 普通请求已由完成处理器发布结果，此任务只负责用户回调及其收尾。
struct CB_AioComplete {
  // 构造时取得的引用一直保留到两类回调都返回。
  AioCompletionImpl *c;

  // 调度者已持有完成锁，入队前就要保住对象。
  explicit CB_AioComplete(AioCompletionImpl *cc) : c(cc) {
    c->_get();
  }

  // 依次在锁外调用用户函数，允许回调查询结果或释放外部句柄。
  void operator()() {
    rados_callback_t cb_complete = c->callback_complete;
    void *cb_complete_arg = c->callback_complete_arg;
    // 未注册完成回调时仍继续检查安全回调。
    if (cb_complete)
      cb_complete(c, cb_complete_arg);

    // 前一个回调返回后再取安全回调及其独立参数。
    rados_callback_t cb_safe = c->callback_safe;
    void *cb_safe_arg = c->callback_safe_arg;
    // 即使请求失败也按注册情况调用，错误从完成对象读取。
    if (cb_safe)
      cb_safe(c, cb_safe_arg);

    // 重新持锁后统一清空两个入口，等待者才能判定用户代码已退出。
    c->lock.lock();
    c->callback_complete = NULL;
    c->callback_safe = NULL;
    // 唤醒等待回调结束的线程，再归还排队时取得的引用并解锁。
    c->cond.notify_all();
    c->put_unlock();
  }
};

/**
  * Fills in all completed request data, and calls both
  * complete and safe callbacks if they exist.
  *
  * Not useful for usual I/O, but for special things like
  * flush where we only want to wait for things to be safe,
  * but allow users to specify any of the callbacks.
  */
// 刷新等路径没有普通读写完成处理器，由此任务同时发布结果并执行回调。
struct CB_AioCompleteAndSafe {
  // 指针随任务移动，执行结束时归还构造阶段取得的引用。
  AioCompletionImpl *c;


  // 调度者无需预持完成锁，构造时自行取引用。
  explicit CB_AioCompleteAndSafe(AioCompletionImpl *cc) : c(cc) {
    c->get();
  }

  // 禁止复制，避免两个任务消费同一份引用。
  CB_AioCompleteAndSafe(const CB_AioCompleteAndSafe&) = delete;
  CB_AioCompleteAndSafe& operator =(const CB_AioCompleteAndSafe&) = delete;
  // 转移执行责任并将源指针置空。
  CB_AioCompleteAndSafe(CB_AioCompleteAndSafe&& rhs) {
    c = rhs.c;
    rhs.c = nullptr;
  }
  // 赋值直接覆盖目标指针，不会替旧目标归还引用。
  CB_AioCompleteAndSafe& operator =(CB_AioCompleteAndSafe&& rhs) {
    c = rhs.c;
    rhs.c = nullptr;
    return *this;
  }

  // 无参调用按成功完成刷新，也可以显式传入错误码。
  void operator()(int r = 0) {
    // 先在锁内同时写入返回值和完成位，随后用户代码即可查询。
    c->lock.lock();
    c->rval = r;
    c->complete = true;
    // 主动唤醒安排在回调之后，提前查状态的线程此时已可能看到完成。
    c->lock.unlock();

    rados_callback_t cb_complete = c->callback_complete;
    void *cb_complete_arg = c->callback_complete_arg;
    // 若注册了完成回调，先把已发布结果的句柄交给它。
    if (cb_complete)
      cb_complete(c, cb_complete_arg);

    rados_callback_t cb_safe = c->callback_safe;
    void *cb_safe_arg = c->callback_safe_arg;
    // 安全回调沿用相同结果，无需再等一次存储应答。
    if (cb_safe)
      cb_safe(c, cb_safe_arg);

    // 取回完成锁后清空入口，使包含回调的等待条件成立。
    c->lock.lock();
    c->callback_complete = NULL;
    c->callback_safe = NULL;
    // 一并通知两种等待者，最后解锁并释放任务引用。
    c->cond.notify_all();
    c->put_unlock();
  }
};
}

#endif
