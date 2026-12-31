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



#ifndef CEPH_RWLock_Posix__H
#define CEPH_RWLock_Posix__H

#include <pthread.h>
#include <string>
#include "include/ceph_assert.h"
#include "acconfig.h"
#include "lockdep.h"
#include "common/valgrind.h"

#include <atomic>

// 用线程库读写锁协调共享读取与独占修改，状态计数只用于观察。
class RWLock final
{
  // 实际互斥由底层锁提供，常量对象也允许取得读锁。
  mutable pthread_rwlock_t L;
  // 为锁依赖记录提供名称。
  std::string name;
  // 保存依赖跟踪编号，尚未登记时为负一。
  mutable int id;
  // 分别统计已登记的读锁和写锁次数，不区分调用线程。
  mutable std::atomic<unsigned> nrlock = { 0 }, nwlock = { 0 };
  // 两个开关分别控制持锁计数与锁依赖记录。
  bool track, lockdep;

  // 声明用于生成锁名称的辅助接口。
  std::string unique_name(const char* name) const;

public:
  // 底层锁及其持有状态不能复制或赋值给另一实例。
  RWLock(const RWLock& other) = delete;
  const RWLock& operator=(const RWLock& other) = delete;

  // 分开配置状态跟踪和依赖记录，可在平台支持时请求写优先。
  RWLock(const std::string &n, bool track_lock=true, bool ld=true, bool prioritize_write=false)
    : name(n), id(-1), track(track_lock),
      lockdep(ld) {
// 写优先属性要求读者避免递归加锁，否则可能阻塞在等待中的写者之后。
#if defined(HAVE_PTHREAD_RWLOCKATTR_SETKIND_NP)
    if (prioritize_write) {
      pthread_rwlockattr_t attr;
      pthread_rwlockattr_init(&attr);
      // PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP
      //   Setting the lock kind to this avoids writer starvation as long as
      //   long as any read locking is not done in a recursive fashion.
      pthread_rwlockattr_setkind_np(&attr,
          PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
      pthread_rwlock_init(&L, &attr);
      pthread_rwlockattr_destroy(&attr);
    } else 
#endif 
    // Next block is in {} to possibly connect to the above if when code is used.
    {
      // 未选择写优先或系统不提供该属性时使用默认策略。
      pthread_rwlock_init(&L, NULL);
    }
    ANNOTATE_BENIGN_RACE_SIZED(&id, sizeof(id), "RWLock lockdep id");
    ANNOTATE_BENIGN_RACE_SIZED(&nrlock, sizeof(nrlock), "RWlock nrlock");
    ANNOTATE_BENIGN_RACE_SIZED(&nwlock, sizeof(nwlock), "RWlock nwlock");
    if (lockdep && g_lockdep) id = lockdep_register(name.c_str());
  }

  // 查询是否有人持锁，不能据此推断当前线程拥有锁。
  bool is_locked() const {
    // 关闭计数后无法从两个原子值推断持锁状态。
    ceph_assert(track);
    // 读者或写者任一计数非零即报告占用，读数不构成加锁操作。
    return (nrlock > 0) || (nwlock > 0);
  }

  // 查询是否记录了独占持有者。
  bool is_wlocked() const {
    // 仅允许在启用状态跟踪时检查写计数。
    ceph_assert(track);
    return (nwlock > 0);
  }
  // 销毁前须由拥有者排除仍在等待或即将进入的线程。
  ~RWLock() {
    // The following check is racy but we are about to destroy
    // the object and we assume that there are no other users.
    // 启用跟踪时额外核对没有尚未释放的持有记录。
    if (track)
      ceph_assert(!is_locked());
    // 释放底层锁资源，后续不得再有线程引用它。
    pthread_rwlock_destroy(&L);
    if (lockdep && g_lockdep) {
      lockdep_unregister(id);
    }
  }

  // 统一归还一份持锁权，调用者须已按对应模式成功获取。
  void unlock(bool lockdep=true) const {
    // 在底层释放前更新计数，避免新持有者与旧模式混淆。
    if (track) {
      // 写锁排斥其他持有者，存在写计数时本次归还的是写锁。
      if (nwlock > 0) {
        nwlock--;
      } else {
        // 其余情况必须至少还有一份读锁可归还。
        ceph_assert(nrlock > 0);
        // 多个读者可同时退出，各自仅减少一次计数。
        nrlock--;
      }
    }
    // 调用级与实例级开关都允许时才记录本次解锁。
    if (lockdep && this->lockdep && g_lockdep)
      id = lockdep_will_unlock(name.c_str(), id);
    // 完成计数更新后才允许底层锁唤醒竞争者。
    int r = pthread_rwlock_unlock(&L);
    // 解锁失败说明持锁协议未得到满足，不能按正常路径继续。
    ceph_assert(r == 0);
  }

  // read
  // 阻塞获取共享读权限，写者离开后才能读受保护数据。
  void get_read() const {
    if (lockdep && g_lockdep) id = lockdep_will_lock(name.c_str(), id);
    // 取得共享锁前不能把当前线程计入读者。
    int r = pthread_rwlock_rdlock(&L);
    // 底层获取失败时禁止进入受保护区。
    ceph_assert(r == 0);
    if (lockdep && g_lockdep) id = lockdep_locked(name.c_str(), id);
    // 成功后才增加读计数，多个并发读者分别记账。
    if (track)
      nrlock++;
  }
  // 尝试立即获得共享权限，失败时不等待也不改变计数。
  bool try_get_read() const {
    // 仅线程库返回零时建立持有记录。
    if (pthread_rwlock_tryrdlock(&L) == 0) {
      if (track)
         nrlock++;
      if (lockdep && g_lockdep) id = lockdep_locked(name.c_str(), id);
      return true;
    }
    // 所有非零状态均折叠为未取得读锁。
    return false;
  }
  // 通过公共释放路径归还一次读权限。
  void put_read() const {
    unlock();
  }
  // 提供标准共享锁包装器要求的获取入口。
  void lock_shared() {
    get_read();
  }
  // 与共享获取配对，沿用读计数维护。
  void unlock_shared() {
    put_read();
  }
  // write
  // 等待全部读者和其他写者退出，再独占修改资源。
  void get_write(bool lockdep=true) {
    // 本次调用可单独关闭依赖记录，实际互斥仍然生效。
    if (lockdep && this->lockdep && g_lockdep)
      id = lockdep_will_lock(name.c_str(), id);
    // 在底层写锁上阻塞，不能在持有同一把读锁时直接升级。
    int r = pthread_rwlock_wrlock(&L);
    // 获取失败时不得继续写入或增加持有计数。
    ceph_assert(r == 0);
    if (lockdep && this->lockdep && g_lockdep)
      id = lockdep_locked(name.c_str(), id);
    // 独占权生效后登记写者，供统一释放路径识别。
    if (track)
      nwlock++;

  }
  // 尝试立即独占，竞争失败由调用方决定下一步。
  bool try_get_write(bool lockdep=true) {
    // 只有实际取得写权限后才更新依赖和状态记录。
    if (pthread_rwlock_trywrlock(&L) == 0) {
      if (lockdep && this->lockdep && g_lockdep)
	id = lockdep_locked(name.c_str(), id);
      // 启用跟踪时登记本次成功的独占持有。
      if (track)
         nwlock++;
      return true;
    }
    // 失败不会留下需要调用方释放的锁。
    return false;
  }
  // 归还独占权，允许后续读者或写者竞争。
  void put_write() {
    unlock();
  }
  // 为标准独占锁包装器提供阻塞入口。
  void lock() {
    get_write();
  }
  // 在运行时按访问意图选择持锁模式。
  void get(bool for_write) {
    // 需要修改时选择独占，否则允许读者共享。
    if (for_write) {
      get_write();
    } else {
      get_read();
    }
  }

public:
  // 用作用域管理一次共享访问，允许在析构前显式释放。
  class RLocker {
    // 借用外部锁，锁的寿命须覆盖守卫。
    const RWLock &m_lock;

    // 记录本守卫是否仍负有解锁责任。
    bool locked;

  public:
   // 构造期间取得读锁，返回时即可读取受保护数据。
   explicit  RLocker(const RWLock& lock) : m_lock(lock) {
      m_lock.get_read();
      // 获取成功后才承担析构释放责任。
      locked = true;
    }
    // 提前结束读取，缩短阻挡写者的时间。
    void unlock() {
      // 禁止对同一守卫重复释放。
      ceph_assert(locked);
      m_lock.unlock();
      // 取消析构时的自动解锁。
      locked = false;
    }
    // 仅在没有提前释放时归还读权限。
    ~RLocker() {
      if (locked) {
        m_lock.unlock();
      }
    }
  };

  // 用作用域限定独占修改的持续时间。
  class WLocker {
    // 保存被独占的锁引用，不接管锁本身。
    RWLock &m_lock;

    // 记录当前守卫是否仍持有写权限。
    bool locked;

  public:
    // 构造返回前等待此前的读写访问全部退出。
    explicit WLocker(RWLock& lock) : m_lock(lock) {
      m_lock.get_write();
      // 取得独占权后登记自动释放责任。
      locked = true;
    }
    // 在作用域结束前允许其他线程重新竞争。
    void unlock() {
      // 防止重复归还已经释放的写锁。
      ceph_assert(locked);
      m_lock.unlock();
      // 清除标志，后续析构不再触碰底层锁。
      locked = false;
    }
    // 正常退出和提前返回都会释放仍持有的写权限。
    ~WLocker() {
      if (locked) {
        m_lock.unlock();
      }
    }
  };

  // 手动维护某次访问的锁模式，销毁上下文不会自动解锁。
  class Context {
    // 各种模式操作共用同一把外部读写锁。
    RWLock& lock;

  public:
    // 描述本上下文记录的模式，独立于全局持有计数。
    enum LockState {
      // 尚未取得权限，可发起读或写获取。
      Untaken = 0,
      // 已取得共享权限，允许发起先释放再获取的升级。
      TakenForRead = 1,
      // 已取得独占权限，下一次获取前必须释放。
      TakenForWrite = 2,
    };

  private:
    // 调用方负责使本地状态与实际加解锁保持一致。
    LockState state;

  public:
    // 默认只绑定锁，不立即获取。
    explicit Context(RWLock& l) : lock(l), state(Untaken) {}
    // 接受外部已知的持有状态，构造本身不操作底层锁。
    Context(RWLock& l, LockState s) : lock(l), state(s) {}

    // 从未持有状态进入独占模式。
    void get_write() {
      // 防止重复获取或持读锁直接阻塞等待写锁。
      ceph_assert(state == Untaken);

      // 底层获取成功返回后才将状态改成独占。
      lock.get_write();
      state = TakenForWrite;
    }

    // 从未持有状态进入共享模式。
    void get_read() {
      // 此上下文只记录一次获取，不支持嵌套读。
      ceph_assert(state == Untaken);

      // 取得底层读锁后才更新本地状态。
      lock.get_read();
      state = TakenForRead;
    }

    // 释放本上下文记录的那一次权限。
    void unlock() {
      // 空状态没有可归还的权限。
      ceph_assert(state != Untaken);
      // 底层解锁后再允许当前上下文重新获取。
      lock.unlock();
      state = Untaken;
    }

    // 升级会出现无锁窗口，取得写权限后必须复核先前读取的条件。
    void promote() {
      // 只允许从读模式发起升级。
      ceph_assert(state == TakenForRead);
      // 先放开共享锁，此时其他写者可能先行修改数据。
      unlock();
      // 重新竞争独占权限，不能假设此前读到的数据仍有效。
      get_write();
    }

    // 返回本地记录，不查询底层锁的当前持有者。
    LockState get_state() { return state; }
    // 仅同步外部管理的状态，不会实际获取或释放锁。
    void set_state(LockState s) {
      state = s;
    }

    // 判断本上下文是否登记了任意持有模式。
    bool is_locked() {
      return (state != Untaken);
    }

    // 只在本地记录为共享模式时返回真。
    bool is_rlocked() {
      return (state == TakenForRead);
    }

    // 只在本地记录为独占模式时返回真。
    bool is_wlocked() {
      return (state == TakenForWrite);
    }
  };
};

#endif // !CEPH_RWLock_Posix__H
