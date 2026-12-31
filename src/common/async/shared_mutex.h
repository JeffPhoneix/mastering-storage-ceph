// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "common/async/detail/shared_mutex.h"

namespace ceph::async {

/**
 * An asynchronous shared mutex for use with boost::asio.
 *
 * A shared mutex class with asynchronous lock operations that complete on a
 * boost::asio executor. The class also has synchronous interfaces that meet
 * most of the standard library's requirements for the SharedMutex concept,
 * which makes it compatible with lock_guard, unique_lock, and shared_lock.
 *
 * All lock requests can fail with operation_aborted on cancel() or destruction.
 * The non-error_code overloads of lock() and lock_shared() will throw this
 * error as an exception of type boost::system::system_error.
 *
 * Exclusive locks are prioritized over shared locks. Locks of the same type
 * are granted in fifo order. The implementation defines a limit on the number
 * of shared locks to 65534 at a time.
 *
 * Example use:
 *
 *   boost::asio::io_context context;
 *   SharedMutex mutex{context.get_executor()};
 *
 *   mutex.async_lock([&] (boost::system::error_code ec, auto lock) {
 *       if (!ec) {
 *         // mutate shared state ...
 *       }
 *     });
 *   mutex.async_lock_shared([&] (boost::system::error_code ec, auto lock) {
 *       if (!ec) {
 *         // read shared state ...
 *       }
 *     });
 *
 *   context.run();
 */
// RGW 前端让请求共享持锁，暂停入口则独占同一把锁，等正在处理的请求退出。
template <typename Executor>
class SharedMutex {
 public:
  // 指定异步授锁时使用的默认执行器，同步等待不依赖它来唤醒线程。
  explicit SharedMutex(const Executor& ex);

  /// on destruction, all pending lock requests are canceled
  // 析构时取消仍在排队的请求，已授出的锁由各自的守卫释放。
  ~SharedMutex();

  // 沿用调用方的执行器类型，供异步操作查询。
  using executor_type = Executor;
  // 返回执行器副本，立即授锁时也要向它投递完成通知。
  executor_type get_executor() const noexcept { return ex; }

  /// initiate an asynchronous request for an exclusive lock. when the lock is
  /// granted, the completion handler is invoked with a successful error code
  /// and a std::unique_lock that owns this mutex.
  /// Signature = void(boost::system::error_code, std::unique_lock)
  // 成功时回调接管独占锁，收到取消错误时守卫不持锁。
  template <typename CompletionToken>
  auto async_lock(CompletionToken&& token);

  /// wait synchronously for an exclusive lock. if an error occurs before the
  /// lock is granted, that error is thrown as an exception
  // 阻塞当前线程直到独占，等待被取消时抛出系统异常。
  void lock();

  /// wait synchronously for an exclusive lock. if an error occurs before the
  /// lock is granted, that error is assigned to 'ec'
  // 用错误码区分获得独占权与等待被取消，只有成功后才能解锁。
  void lock(boost::system::error_code& ec);

  /// try to acquire an exclusive lock. if the lock is not immediately
  /// available, returns false
  // 只尝试从空闲切换到独占，失败时不保留排队位置。
  bool try_lock();

  /// releases an exclusive lock. not required to be called from the same thread
  /// that initiated the lock
  // 交还独占权，优先让队首写者接手。
  void unlock();

  /// initiate an asynchronous request for a shared lock. when the lock is
  /// granted, the completion handler is invoked with a successful error code
  /// and a std::shared_lock that owns this mutex.
  /// Signature = void(boost::system::error_code, std::shared_lock)
  // 成功时回调持有一份共享锁，取消时调用方应跳过受保护的操作。
  template <typename CompletionToken>
  auto async_lock_shared(CompletionToken&& token);

  /// wait synchronously for a shared lock. if an error occurs before the
  /// lock is granted, that error is thrown as an exception
  // 等待共享名额，遇到取消则以异常结束等待。
  void lock_shared();

  /// wait synchronously for a shared lock. if an error occurs before the lock
  /// is granted, that error is assigned to 'ec'
  // 同步等待结束后由调用方检查错误码，再决定能否读取共享状态。
  void lock_shared(boost::system::error_code& ec);

  /// try to acquire a shared lock. if the lock is not immediately available,
  /// returns false
  // 即使还有读者名额，已有写者排队时也会失败。
  bool try_lock_shared();

  /// releases a shared lock. not required to be called from the same thread
  /// that initiated the lock
  // 只归还当前读者的份额，最后一个读者退出时才可能转交写者。
  void unlock_shared();

  /// cancel any pending requests for exclusive or shared locks with an
  /// operation_aborted error
  // 取消当前两条等待队列，不会禁止后续申请。
  void cancel();

 private:
  // 保存默认投递目标，避免依赖构造参数的引用寿命。
  Executor ex; //< default callback executor
  // 实现对象集中保存锁状态和两条队列，守卫也持有它的引用。
  boost::intrusive_ptr<detail::SharedMutexImpl> impl;

  // allow lock guards to access impl
  // 独占守卫直接取得实现引用，以便在回调结束时归还独占权。
  friend class std::unique_lock<SharedMutex>;
  // 共享守卫通过同一实现归还读者名额。
  friend class std::shared_lock<SharedMutex>;
};


// 每次显式构造都新建一份空闲的锁状态和空队列。
template <typename Executor>
SharedMutex<Executor>::SharedMutex(const Executor& ex)
  : ex(ex), impl(new detail::SharedMutexImpl)
{
}

// 外层对象退出前尝试通知尚未获锁的等待者。
template <typename Executor>
SharedMutex<Executor>::~SharedMutex()
{
  try {
    // 把待取消请求从队列摘下后，逐个以操作中止错误完成。
    impl->cancel();
  // 完成通知抛出的标准异常不能从析构函数继续向外传播。
  } catch (const std::exception&) {
    // swallow any exceptions, the destructor can't throw
  }
}

// 发起独占申请，完成令牌决定调用方如何接收错误和守卫。
template <typename Executor>
template <typename CompletionToken>
auto SharedMutex<Executor>::async_lock(CompletionToken&& token)
{
  // 实现层在内部互斥量下检查并占锁或排队，传入当前对象供授锁时构造守卫。
  return impl->async_lock(*this, std::forward<CompletionToken>(token));
}

// 为标准锁守卫提供抛异常的阻塞式独占入口。
template <typename Executor>
void SharedMutex<Executor>::lock()
{
  // 底层先走错误码路径，再把等待错误转为系统异常。
  impl->lock();
}

// 前端暂停时可在这里等待所有持共享锁的请求离开。
template <typename Executor>
void SharedMutex<Executor>::lock(boost::system::error_code& ec)
{
  // 锁忙时把栈上请求挂入写队列，条件等待期间释放内部互斥量。
  impl->lock(ec);
}

// 立即判断能否独占，不让调用线程进入条件等待。
template <typename Executor>
bool SharedMutex<Executor>::try_lock()
{
  // 内部互斥量覆盖空闲检查和写入独占标记，避免两个申请同时成功。
  return impl->try_lock();
}

// 独占区结束时选择下一批可以运行的请求。
template <typename Executor>
void SharedMutex<Executor>::unlock()
{
  // 有写者则保留独占状态并交给队首，否则按读队列分配共享名额后再通知。
  impl->unlock();
}

// 前端请求协程用此入口等待暂停结束，等待期间可让出执行线程。
template <typename Executor>
template <typename CompletionToken>
auto SharedMutex<Executor>::async_lock_shared(CompletionToken&& token)
{
  // 写队列为空且共享计数低于上限时先计入读者再投递回调，否则进入读队列。
  return impl->async_lock_shared(*this, std::forward<CompletionToken>(token));
}

// 以异常向同步读者报告排队期间的取消。
template <typename Executor>
void SharedMutex<Executor>::lock_shared()
{
  // 成功返回时已占用一份共享名额，调用方负责配对释放。
  impl->lock_shared();
}

// 允许同步读者用错误码处理取消。
template <typename Executor>
void SharedMutex<Executor>::lock_shared(boost::system::error_code& ec)
{
  // 不能直接加入时，栈上请求等待读队列授锁或取消，再把结果写回。
  impl->lock_shared(ec);
}

// 尝试立即加入读者，不在写者前插队。
template <typename Executor>
bool SharedMutex<Executor>::try_lock_shared()
{
  // 底层在同一临界区检查写队列和计数，最多同时容纳 65534 个读者。
  return impl->try_lock_shared();
}

// 释放共享份额时根据剩余读者数决定能否移交。
template <typename Executor>
void SharedMutex<Executor>::unlock_shared()
{
  // 末位读者优先唤醒写者，满额且无写者时可直接把名额交给排队读者。
  impl->unlock_shared();
}

// 前端关闭连接时用此入口中止仍在等待授锁的申请。
template <typename Executor>
void SharedMutex<Executor>::cancel()
{
  // 内部互斥量只保护摘队过程，已获授并投递的守卫不在取消范围内。
  impl->cancel();
}

} // namespace ceph::async

#include "common/async/detail/shared_lock.h"
