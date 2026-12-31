// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Sebastien Ponce <sebastien.ponce@cern.ch>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIBRADOSSTRIPERSTRIPER_MULTIAIOCOMPLETIONIMPL_H
#define CEPH_LIBRADOSSTRIPERSTRIPER_MULTIAIOCOMPLETIONIMPL_H

#include <list>
#include <mutex>
#include "common/ceph_mutex.h"
#include "include/radosstriper/libradosstriper.hpp"

namespace libradosstriper {

// 一次条带操作共用一个汇总对象，提交方和各对象回调共同维持其生命周期。
struct MultiAioCompletionImpl {

  // 保护引用、两路计数、返回值和回调槽，持锁执行回调时不能重入加锁接口。
  ceph::mutex lock = ceph::make_mutex("MultiAioCompletionImpl lock", false);
  // 两路通知共用条件变量，醒来后按各自的谓词重新检查。
  ceph::condition_variable cond;
  // 初始引用交给创建方，结果从零开始累计字节数或保存错误码。
  int ref, rval;
  // 分别记录尚欠的完成和安全通知数，单位是通知次数。
  int pending_complete, pending_safe;
  // 两个可选函数在各自调用返回后清空，等待者据此判断回调是否退出。
  rados_callback_t callback_complete, callback_safe;
  // 每个函数配一个不透明参数，参数引用由注册方和对应回调交接。
  void *callback_complete_arg, *callback_safe_arg;
  // 登记结束前抑制整批通知，普通轮询仍能看到暂时为零的计数。
  bool building;       ///< true if we are still building this completion
  // 保留的读缓冲成员，当前字符数组读路径实际使用用户完成对象的缓冲链。
  bufferlist bl;       /// only used for read case in C api of rados striper
  // 列表中的临时缓冲链归本对象销毁，当前分片读另用结果向量。
  std::list<bufferlist*> bllist; /// keep temporary buffer lists used for destriping

  // 从空批次开始，尚未登记请求时两个计数都为零。
  MultiAioCompletionImpl()
  : ref(1), rval(0),
    pending_complete(0), pending_safe(0),
    callback_complete(0), callback_safe(0),
    callback_complete_arg(0), callback_safe_arg(0),
    building(true) {};

  // 最后一个引用退出后逐个回收列表拥有的缓冲链。
  ~MultiAioCompletionImpl() {
    // deallocate temporary buffer lists
    // 遍历指针本身不会释放所指对象，需要逐项删除。
    for (std::list<bufferlist*>::iterator it = bllist.begin();
	 it != bllist.end();
	 it++) {
      delete *it;
    }
    bllist.clear();
  }

  // 将完成函数与实参一起替换，注册时不会补调已经发生的通知。
  int set_complete_callback(void *cb_arg, rados_callback_t cb) {
    // 与完成方串行更新，避免取到新函数和旧参数。
    std::scoped_lock l{lock};
    callback_complete = cb;
    callback_complete_arg = cb_arg;
    return 0;
  }
  // 安全通知有独立的回调和参数，可以与完成通知使用不同上下文。
  int set_safe_callback(void *cb_arg, rados_callback_t cb) {
    // 同一把锁也保护安全回调返回后清空指针的动作。
    std::scoped_lock l{lock};
    callback_safe = cb;
    callback_safe_arg = cb_arg;
    return 0;
  }
  // 等到当前完成计数为零，操作结果另由查询接口取得。
  int wait_for_complete() {
    std::unique_lock l{lock};
    // 等待时释放锁让子请求递减计数，重新持锁后复查。
    cond.wait(l, [this] { return !pending_complete; });
    return 0;
  }
  // 仅等待已登记的安全项，不检查登记是否结束。
  int wait_for_safe() {
    std::unique_lock l{lock};
    cond.wait(l, [this] { return !pending_safe; });
    // 其他完成通知也会唤醒此处，仍有安全项时继续等待。
    return 0;
  }
  // 在锁内读取完成计数快照，登记期间该值还可能增加。
  bool is_complete() {
    std::scoped_lock l{lock};
    return pending_complete == 0;
  }
  // 安全项为零即返回真，查询类请求可能从未登记安全项。
  bool is_safe() {
    std::scoped_lock l{lock};
    return pending_safe == 0;
  }
  // 除计数归零外，还要等已安装的完成函数退出。
  void wait_for_complete_and_cb() {
    std::unique_lock l{lock};
    // 回调未注册或已清空时，计数决定是否继续睡眠。
    cond.wait(l, [this] { return !pending_complete && !callback_complete; });
  }
  // 等到安全通知耗尽且安全回调槽为空。
  void wait_for_safe_and_cb() {
    std::unique_lock l{lock};
    // 重新取得锁时同时检查两项，避免误用完成路径的唤醒。
    cond.wait(l, [this] { return !pending_safe && !callback_safe; });
  }
  // 在一次加锁内检查完成计数和回调槽，避免跨两次观察拼接状态。
  bool is_complete_and_cb() {
    std::scoped_lock l{lock};
    return ((0 == pending_complete) && !callback_complete);
  }
  // 查询安全回调是否也已退出，不涉及单独提交的解锁操作。
  bool is_safe_and_cb() {
    std::scoped_lock l{lock};
    return ((0 == pending_safe) && !callback_safe);
  }
  // 读取当前汇总值，尚有请求在途时结果可能继续变化。
  int get_return_value() {
    std::scoped_lock l{lock};
    return rval;
  }
  // 外部持有者通过加锁入口取得一份引用。
  void get() {
    std::scoped_lock l{lock};
    _get();
  }
  // 已在登记临界区时直接递增，不能再取同一把锁。
  void _get() {
    ceph_assert(ceph_mutex_is_locked(lock));
    // 已降为零的对象不能重新取得引用。
    ceph_assert(ref > 0);
    ++ref;
  }
  // 释放外部引用，由内部函数负责解锁和可能的销毁。
  void put() {
    lock.lock();
    put_unlock();
  }
  // 持锁扣减引用并保存剩余数，避免解锁后再读对象字段。
  void put_unlock() {
    ceph_assert(ref > 0);
    int n = --ref;
    // 先放开成员锁，最后一份引用才可安全析构锁本身。
    lock.unlock();
    // 只有把计数降到零的线程负责删除对象。
    if (!n)
      delete this;
  }
  // 在提交前一次登记两路通知，防止快速回调先于记账。
  void add_request() {
    std::scoped_lock l{lock};
    // 完成路径持有一份引用，交给完成通知释放。
    pending_complete++;
    _get();
    // 安全路径另持一份，完成通知返回后仍可访问本对象。
    pending_safe++;
    _get();
  }
  // 名称容易误读，实际只增加完成计数，供两项异步属性查询使用。
  void add_safe_request() {
    std::scoped_lock l{lock};
    // 只配一份引用，调用方只需回报一次完成。
    pending_complete++;
    _get();
  }
  // 在登记结束且完成计数归零时持锁执行整批回调。
  void complete() {
    ceph_assert(ceph_mutex_is_locked(lock));
    // 未安装函数时仍需唤醒只等计数的线程。
    if (callback_complete) {
      // 回调直接收到当前实现指针，内部可读已受锁保护的汇总值。
      callback_complete(this, callback_complete_arg);
      // 调用返回后才清空，使等待回调的谓词成立。
      callback_complete = 0;
    }
    // 同时唤醒所有等待者，由各自的计数决定是否返回。
    cond.notify_all();
  }
  // 安全通知也在汇总锁内执行，不能从回调再次等待同一对象。
  void safe() {
    ceph_assert(ceph_mutex_is_locked(lock));
    // 只有注册过安全函数的批次才需要移交实参。
    if (callback_safe) {
      callback_safe(this, callback_safe_arg);
      // 清空函数指针标记这次安全回调已经返回。
      callback_safe = 0;
    }
    // 即使没有安全函数也要通知等待计数的线程。
    cond.notify_all();
  };

  // 合并子请求返回值并归还完成引用。
  void complete_request(ssize_t r);
  // 只合并错误并归还安全引用。
  void safe_request(ssize_t r);
  // 关闭登记并补发已经具备条件的两路通知。
  void finish_adding_requests();
};

// 智能指针复制时增加实现引用，延长到对应副本释放。
inline void intrusive_ptr_add_ref(MultiAioCompletionImpl* ptr)
{
  ptr->get();
}

// 智能指针离开作用域时归还引用，最后一个持有者可能触发析构。
inline void intrusive_ptr_release(MultiAioCompletionImpl* ptr)
{
  ptr->put();
}
}

#endif // CEPH_LIBRADOSSTRIPERSTRIPER_MULTIAIOCOMPLETIONIMPL_H
