// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/Future.h"
#include "journal/FutureImpl.h"
#include "include/ceph_assert.h"

namespace journal {

// 空构造留给稍后接收追加结果的调用者。
Future::Future() = default;
// 复制引用即可共享同一组完成条件。
Future::Future(const Future& o) = default;
// 赋值只替换观察对象，原追加仍可由记录器持有。
Future& Future::operator=(const Future& o) = default;
// 移动构造接管实现引用。
Future::Future(Future&& o) = default;
// 移动赋值同时放弃原来的实现引用。
Future& Future::operator=(Future&& o) = default;
// 接收记录器传来的引用并转入句柄。
Future::Future(ceph::ref_t<FutureImpl> future_impl) : m_future_impl(std::move(future_impl)) {}
// 析构只释放引用，无需同步等待日志写入。
Future::~Future() = default;

// 将主动刷写和可选的结果通知一起交给实现层。
void Future::flush(Context *on_safe) {
  m_future_impl->flush(on_safe);
}

// 被动等待必须提供结果接收者。
void Future::wait(Context *on_safe) {
  ceph_assert(on_safe != NULL);
  // 实现层负责在登记和立即完成之间作原子选择。
  m_future_impl->wait(on_safe);
}

// 由实现层加锁检查两个完成标志。
bool Future::is_complete() const {
  return m_future_impl->is_complete();
}

// 实现层会断言结果已经确定。
int Future::get_return_value() const {
  return m_future_impl->get_return_value();
}

std::ostream &operator<<(std::ostream &os, const Future &future) {
  return os << *future.m_future_impl;
}

} // namespace journal

