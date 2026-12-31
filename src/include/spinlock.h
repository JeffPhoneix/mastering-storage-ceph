// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 * @author Jesse Williamson <jwilliamson@suse.de>
 *
*/

#ifndef CEPH_SPINLOCK_HPP
#define CEPH_SPINLOCK_HPP

#include <atomic>

namespace ceph {
inline namespace version_1_0 {

// 每个实例独立仲裁一组共享状态，支持标准作用域锁。
class spinlock;

// 借用已初始化的原子标志，等待取得独占访问权。
inline void spin_lock(std::atomic_flag& lock);
// 持有者须对取得时的同一标志解锁。
inline void spin_unlock(std::atomic_flag& lock);
// 包装类型也可经自由函数进入临界区。
inline void spin_lock(ceph::spinlock& lock);
// 与包装类型的加锁入口配对使用。
inline void spin_unlock(ceph::spinlock& lock);

/* A pre-packaged spinlock type modelling BasicLockable: */
// 例如每个原始缓冲区用一把锁保护缓存的 CRC 区间和校验值，实际计算在锁外完成。
class spinlock final
{
  // 初始标志为清除态，只记录占用状态，不记录持有线程或递归深度。
  std::atomic_flag af = ATOMIC_FLAG_INIT;

  public:
  // 作用域锁构造时在此等待，持有线程重复进入会一直自旋。
  void lock() {
    ceph::spin_lock(af);
  }
 
  // 作用域锁析构时清除标志，提前返回也会释放。
  void unlock() noexcept {
    ceph::spin_unlock(af);
  }
};

// Free functions:
// 竞争者反复置位，只有读到旧值为清除态的线程能进入。
inline void spin_lock(std::atomic_flag& lock)
{
 // 成功取得时的获取语义使上次释放前写入的区间和值一起可见。
 while(lock.test_and_set(std::memory_order_acquire))
  ;
}

// 退出临界区时发布本次修改，供下一个成功取得标志的线程读取。
inline void spin_unlock(std::atomic_flag& lock)
{
 // 清除后其他线程即可进入，受保护字段的修改须在此之前完成。
 lock.clear(std::memory_order_release);
}

// 指针须指向仍存活的标志，解引用后沿用同一竞争协议。
inline void spin_lock(std::atomic_flag *lock)
{
 spin_lock(*lock);
}

// 通过原标志地址释放占用，不接管其存储。
inline void spin_unlock(std::atomic_flag *lock)
{
 spin_unlock(*lock);
}

// 转交对象自身的锁实现，竞争的是对象内嵌的标志。
inline void spin_lock(ceph::spinlock& lock)
{
 lock.lock();
}

// 由对象清除其内嵌标志。
inline void spin_unlock(ceph::spinlock& lock)
{
 lock.unlock();
}

// 指针入口要求锁对象非空且在等待期间持续存活。
inline void spin_lock(ceph::spinlock *lock)
{
 spin_lock(*lock);
}

// 解锁只结束独占访问，锁对象的寿命由调用方管理。
inline void spin_unlock(ceph::spinlock *lock)
{
 spin_unlock(*lock);
}

} // inline namespace (version)
} // namespace ceph

#endif
