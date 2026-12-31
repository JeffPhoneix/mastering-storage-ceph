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

namespace std {

// specialize unique_lock and shared_lock for SharedMutex to operate on
// SharedMutexImpl instead, because the locks may outlive the SharedMutex itself

// 独占锁句柄直接持有底层实现，外层互斥量销毁后仍能归还写权限。
template <typename Executor>
class unique_lock<ceph::async::SharedMutex<Executor>> {
 public:
  // 关联对象用侵入式强引用表示，复制引用本身不会取得写锁。
  using mutex_type = boost::intrusive_ptr<ceph::async::detail::SharedMutexImpl>;

  // 默认句柄没有关联对象，也不负责解锁。
  unique_lock() = default;
  // 绑定实现并等待独占授权，取锁失败时构造抛出异常。
  explicit unique_lock(ceph::async::SharedMutex<Executor>& m)
    : impl(m.impl), locked(true)
  {
    // 由底层决定立即占有还是排入写队列。
    impl->lock();
  }
  // 延迟模式只保留实现，异步取锁失败时也用它返回未持锁句柄。
  unique_lock(ceph::async::SharedMutex<Executor>& m, defer_lock_t t) noexcept
    : impl(m.impl)
  {}
  // 尝试模式直接记录非阻塞取锁结果，竞争失败时仍关联实现。
  unique_lock(ceph::async::SharedMutex<Executor>& m, try_to_lock_t t)
    : impl(m.impl), locked(impl->try_lock())
  {}
  // 接管模式要求底层已授予独占权，不能再次申请同一把锁。
  unique_lock(ceph::async::SharedMutex<Executor>& m, adopt_lock_t t) noexcept
    : impl(m.impl), locked(true)
  {}
  // 析构时只归还本句柄仍拥有的独占权。
  ~unique_lock() {
    // 空句柄、已移动或已手动解锁的句柄都无需归还。
    if (impl && locked)
      // 释放独占权可能将其直接交给队首写者。
      impl->unlock();
  }

  // 移动构造把实现引用和解锁责任一同交给新句柄。
  unique_lock(unique_lock&& other) noexcept
    : impl(std::move(other.impl)),
      locked(other.locked) {
    // 清除源句柄的持锁标记，防止重复归还。
    other.locked = false;
  }
  // 移动赋值先处理目标原先持有的写锁，再接管来源。
  unique_lock& operator=(unique_lock&& other) noexcept {
    // 目标仍持锁时必须在覆盖实现引用前解锁。
    if (impl && locked) {
      impl->unlock();
    }
    // 移入来源的实现引用和对应持锁状态。
    impl = std::move(other.impl);
    locked = other.locked;
    // 源句柄不再承担析构解锁责任。
    other.locked = false;
    return *this;
  }
  // 成对交换实现和持锁标记，使解锁责任跟随对应对象。
  void swap(unique_lock& other) noexcept {
    using std::swap;
    swap(impl, other.impl);
    swap(locked, other.locked);
  }

  // 返回实现的强引用，调用者可独立保持其生命周期。
  mutex_type mutex() const noexcept { return impl; }
  // 必须同时具有关联实现和独占授权才算持锁。
  bool owns_lock() const noexcept { return impl && locked; }
  // 条件判断反映独占权，延迟取锁的句柄为假。
  explicit operator bool() const noexcept { return impl && locked; }

  // 转交实现引用并放弃自动解锁，已持有的写锁需由接收方归还。
  mutex_type release() {
    // 移出引用使原句柄失去关联对象。
    auto result = std::move(impl);
    // 仅清除本地责任，底层锁状态不变。
    locked = false;
    return result;
  }

  // 对已关联但尚未持锁的句柄执行阻塞式独占申请。
  void lock() {
    // 没有关联实现时以操作不允许报错。
    if (!impl)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 重复申请本句柄已有的独占权会自锁，直接报告死锁风险。
    if (locked)
      throw system_error(make_error_code(errc::resource_deadlock_would_occur));
    // 等待底层授权，异常返回时不设置持锁标记。
    impl->lock();
    // 成功后才由本句柄负责解锁。
    locked = true;
  }
  // 只尝试一次独占申请，竞争失败不上队列。
  bool try_lock() {
    // 空句柄属于使用错误，不能当作普通竞争失败。
    if (!impl)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 已持锁时拒绝重复取锁，即使是非阻塞尝试也会抛错。
    if (locked)
      throw system_error(make_error_code(errc::resource_deadlock_would_occur));
    // 将尝试结果同时写入持锁标记并返回给调用方。
    return locked = impl->try_lock();
  }
  // 主动归还写权限，同时保留以后重新申请的能力。
  void unlock() {
    // 无关联或未持锁时禁止替别的持有者解锁。
    if (!impl || !locked)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 由底层完成对等待者的授权交接。
    impl->unlock();
    // 底层解锁返回后取消析构时的归还责任。
    locked = false;
  }
 private:
  // 关联实现可由本句柄与其他锁句柄共同保活。
  mutex_type impl;
  // 初始不持有独占权，单独保存以区分延迟绑定和已授权。
  bool locked{false};
};

// 共享锁句柄负责归还一个读者名额，可跨外层互斥量的生命周期持有实现。
template <typename Executor>
class shared_lock<ceph::async::SharedMutex<Executor>> {
 public:
  // 通过侵入式引用关联底层状态，引用数与读者数分开维护。
  using mutex_type = boost::intrusive_ptr<ceph::async::detail::SharedMutexImpl>;

  // 默认构造不关联任何实现，也不占读者名额。
  shared_lock() = default;
  // 绑定实现并等待读权限，构造成功后负责归还一个名额。
  explicit shared_lock(ceph::async::SharedMutex<Executor>& m)
    : impl(m.impl), locked(true)
  {
    // 底层可能因写者排队或读者数达上限而阻塞。
    impl->lock_shared();
  }
  // 只关联实现而不计入读者数，适用于异步申请出错时的返回值。
  shared_lock(ceph::async::SharedMutex<Executor>& m, defer_lock_t t) noexcept
    : impl(m.impl)
  {}
  // 非阻塞申请一个读者名额，用返回值决定是否负责归还。
  shared_lock(ceph::async::SharedMutex<Executor>& m, try_to_lock_t t)
    : impl(m.impl), locked(impl->try_lock_shared())
  {}
  // 接管已计入底层状态的读权限，避免重复增加读者数。
  shared_lock(ceph::async::SharedMutex<Executor>& m, adopt_lock_t t) noexcept
    : impl(m.impl), locked(true)
  {}

  // 析构时归还仍由本句柄持有的那一份读权限。
  ~shared_lock() {
    // 已移走、未获授权或已解锁时不改变读者数。
    if (impl && locked)
      // 最后一个读者退出时可能直接唤醒写者。
      impl->unlock_shared();
  }

  // 移动构造转交现有读权限，不新增读者。
  shared_lock(shared_lock&& other) noexcept
    : impl(std::move(other.impl)),
      locked(other.locked) {
    // 来源不再负责释放这份读权限。
    other.locked = false;
  }
  // 移动赋值先归还原有名额，再接收来源的名额。
  shared_lock& operator=(shared_lock&& other) noexcept {
    // 覆盖目标引用前先检查它是否仍算一个读者。
    if (impl && locked) {
      // 归还原实现上的读权限，避免丢失最后一次解锁机会。
      impl->unlock_shared();
    }
    // 实现引用和读权限标记必须来自同一句柄。
    impl = std::move(other.impl);
    locked = other.locked;
    // 来源以后析构时不再递减读者数。
    other.locked = false;
    return *this;
  }
  // 交换关联对象时同步交换各自的读权限标记。
  void swap(shared_lock& other) noexcept {
    using std::swap;
    swap(impl, other.impl);
    swap(locked, other.locked);
  }

  // 复制底层引用以延长实现寿命，不增加读者数。
  mutex_type mutex() const noexcept { return impl; }
  // 关联有效并且已经获准读取时才返回真。
  bool owns_lock() const noexcept { return impl && locked; }
  // 条件判断可直接检查本句柄是否持有读权限。
  explicit operator bool() const noexcept { return impl && locked; }

  // 移交实现引用，若已取得读权限则由接收方负责释放。
  mutex_type release() {
    // 移走强引用，不调用底层共享解锁。
    auto result = std::move(impl);
    // 清除本地标记，避免析构时重复归还。
    locked = false;
    return result;
  }

  // 给已绑定的句柄申请一个读者名额，必要时阻塞。
  void lock() {
    // 无关联实现时无法排队，直接报告操作不允许。
    if (!impl)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 同一句柄不能重复取得共享锁，否则无法配对释放。
    if (locked)
      throw system_error(make_error_code(errc::resource_deadlock_would_occur));
    // 等待底层计入读者数，取消导致的异常先向外传播。
    impl->lock_shared();
    // 取锁成功后才承担释放责任。
    locked = true;
  }
  // 不等待写者退出或名额腾出，直接返回本次申请结果。
  bool try_lock() {
    // 未绑定实现属于调用错误，抛出异常。
    if (!impl)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 已持有读权限时拒绝用同一句柄再次申请。
    if (locked)
      throw system_error(make_error_code(errc::resource_deadlock_would_occur));
    // 竞争失败时保留实现但不承担归还读权限的责任。
    return locked = impl->try_lock_shared();
  }
  // 释放一份读权限，关联实现仍可用于后续申请。
  void unlock() {
    // 只有本句柄持有读权限时才允许减少底层读者数。
    if (!impl || !locked)
      throw system_error(make_error_code(errc::operation_not_permitted));
    // 由底层决定递减计数还是把名额交给等待者。
    impl->unlock_shared();
    // 完成归还后析构无需再次释放。
    locked = false;
  }
 private:
  // 强引用使外层对象销毁后共享解锁仍有可用的状态。
  mutex_type impl;
  // 标志本句柄是否占用一个读者名额，默认不占用。
  bool locked{false};
};

} // namespace std
