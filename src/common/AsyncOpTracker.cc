// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/AsyncOpTracker.h"
#include "include/Context.h"

// 采用类内初值，从零个在途操作开始。
AsyncOpTracker::AsyncOpTracker()
{
}

// 析构只核验调用方已经排空，不会代为等待。
AsyncOpTracker::~AsyncOpTracker() {
  // 与最后一次减计数使用同一把锁读取状态。
  std::lock_guard locker(m_lock);
  // 尚有操作时销毁会使后续完成访问失效对象。
  ceph_assert(m_pending_ops == 0);
}

// 在提交可能触发回调的工作前登记一次。
void AsyncOpTracker::start_op() {
  // 与等待方的零值检查互斥，确定本次启动落在哪次排空之前。
  std::lock_guard locker(m_lock);
  // 新操作也会延后已登记等待者看到零值的时刻。
  ++m_pending_ops;
}

// 由使计数归零的线程接手等待通知。
void AsyncOpTracker::finish_op() {
  // 局部指针允许解锁后再调用外部代码。
  Context *on_finish = nullptr;
  {
    // 让减计数与摘取回调成为不可分割的一步。
    std::lock_guard locker(m_lock);
    // 拦截无对应启动的归还，避免无符号计数下溢。
    ceph_assert(m_pending_ops > 0);
    // 其余完成者只减计数，保留原等待者。
    if (--m_pending_ops == 0) {
      // 同时清空成员，避免重入时再次取到旧回调。
      std::swap(on_finish, m_on_finish);
    }
  }

  // 未登记等待者时无需通知，解锁后也不再读取成员。
  if (on_finish != nullptr) {
    // 零表示已观察到排空，单项操作的错误由业务回调传递。
    on_finish->complete(0);
  }
}

// 将等待转换为回调，调用线程无需阻塞到最后一项结束。
void AsyncOpTracker::wait_for_ops(Context *on_finish) {
  {
    // 在锁内完成检查和登记，防止最后一个完成者错过等待者。
    std::lock_guard locker(m_lock);
    // 只有一个槽位，重复登记会覆盖尚未交付的通知。
    ceph_assert(m_on_finish == nullptr);
    // 仍有在途工作时由未来的归零线程负责通知。
    if (m_pending_ops > 0) {
      // 保存指针后直接返回，调用方须允许回调在其他线程执行。
      m_on_finish = on_finish;
      return;
    }
  }
  // 空闲时由当前线程解锁后直接完成，此时可能已有新操作进入。
  on_finish->complete(0);
}

// 查询在途数的瞬时状态。
bool AsyncOpTracker::empty() {
  // 与启动和完成串行读取，返回后不再持锁。
  std::lock_guard locker(m_lock);
  // 等待回调被摘走但尚未执行时也可能返回真。
  return (m_pending_ops == 0);
}

