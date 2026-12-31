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

#ifndef CEPH_REFCOUNTEDOBJ_H
#define CEPH_REFCOUNTEDOBJ_H
 
#ifndef WITH_CRIMSON
#include "common/ceph_mutex.h"
#endif

#include "common/ref.h"
#include "include/common_fwd.h"

#include <atomic>

/* This class provides mechanisms to make a sub-class work with
 * boost::intrusive_ptr (aka ceph::ref_t).
 *
 * Generally, you'll want to inherit from RefCountedObjectSafe and not from
 * RefCountedObject directly. This is because the ::get and ::put methods are
 * public and can be used to create/delete references outside of the
 * ceph::ref_t pointers with the potential to leak memory.
 *
 * It is also suggested that you make constructors and destructors private in
 * your final class. This prevents instantiation of the object with assignment
 * to a raw pointer. Consequently, you'll want to use ceph::make_ref<> to
 * create a ceph::ref_t<> holding your object:
 *
 *    auto ptr = ceph::make_ref<Foo>(...);
 *
 * Use FRIEND_MAKE_REF(ClassName) to allow ceph::make_ref to call the private
 * constructors.
 *
 */
namespace TOPNSPC::common {
// 将原子引用计数嵌入对象，由最后一次释放决定析构时机。
class RefCountedObject {
public:
  // 替换借用的上下文指针，调用方需与并发引用操作协调。
  void set_cct(CephContext *c) {
    cct = c;
  }

  // 返回瞬时引用数，读取本身不会延长对象寿命。
  uint64_t get_nref() const {
    return nref;
  }

  // 只读持有者也可取得一份须配对归还的引用。
  const RefCountedObject *get() const {
    // 返回原地址之前先增加计数，确保新持有者接手有效引用。
    _get();
    return this;
  }
  // 可写版本同样只增加引用，不复制对象内容。
  RefCountedObject *get() {
    // 经公共检查路径增加计数，再交还可写指针。
    _get();
    return this;
  }
  // 释放本次持有权，调用后不能再依赖原指针存活。
  void put() const;

protected:
  // 初始一份引用可由智能指针直接接管。
  RefCountedObject() = default;
  // 复制时只沿用上下文，新对象从独立的一份引用开始。
  RefCountedObject(const RefCountedObject& o) : cct(o.cct) {}
  // 禁止赋值覆盖其他持有者正在使用的引用状态。
  RefCountedObject& operator=(const RefCountedObject& o) = delete;
  // 禁止通过移动构造转移已有引用所指向的对象身份。
  RefCountedObject(RefCountedObject&&) = delete;
  // 移动赋值同样不能替换目标对象的持有关系。
  RefCountedObject& operator=(RefCountedObject&&) = delete;
  // 绑定上下文不改变初始引用数，也不接管上下文寿命。
  RefCountedObject(CephContext* c) : cct(c) {}

  // 允许最后一次释放经基类指针销毁完整派生对象。
  virtual ~RefCountedObject();

private:
  // 两种取引用入口共用递增及存活性检查。
  void _get() const;

  // 从一开始计数，创建智能指针时若接管初始引用就不能再次递增。
  mutable std::atomic<uint64_t> nref{1};
  // 可选的外部上下文，引用计数不保护此指针的并发修改。
  CephContext *cct{nullptr};
};

// 隐藏手工增减接口，让智能指针经基类钩子管理引用。
class RefCountedObjectSafe : public RefCountedObject {
public:
  // 禁止通过派生类型直接取可写或只读引用。
  RefCountedObject *get() = delete;
  const RefCountedObject *get() const = delete;
  // 防止智能指针之外的直接归还使其提前失效。
  void put() const = delete;
protected:
// 将派生类构造参数转发给持有计数的基类。
template<typename... Args>
  RefCountedObjectSafe(Args&&... args) : RefCountedObject(std::forward<Args>(args)...) {}
  // 保留虚析构路径，限制外部直接销毁。
  virtual ~RefCountedObjectSafe() override {}
};

// 下方非 Crimson 实现用独立计数的条件对象跨越被等待对象的删除。
// RefCountedCond 在同一把锁下写入结果、置完成标志并广播，等待者循环复查标志后取值。
// RefCountedWaitObject 的初始引用归创建方，异步持有者经侵入式指针另取引用。
// put 和 put_wait 都先增持条件对象再递减主体计数，防止另一线程删除主体时一并释放等待设施。
// 非末次 put 直接归还临时引用，非末次 put_wait 则等到收到归零通知才归还它。
// 末次释放先调用 done 再删除主体，其他等待者醒来时主体析构未必已经返回。
// 主体析构归还条件对象的初始引用，最后一个临时持有者退出后条件对象才可销毁。
#ifndef WITH_CRIMSON

/**
 * RefCountedCond
 *
 *  a refcounted condition, will be removed when all references are dropped
 */
struct RefCountedCond : public RefCountedObject {
  RefCountedCond() = default;
  ~RefCountedCond() = default;

  int wait() {
    std::unique_lock l(lock);
    while (!complete) {
      cond.wait(l);
    }
    return rval;
  }

  void done(int r) {
    std::lock_guard l(lock);
    rval = r;
    complete = true;
    cond.notify_all();
  }

  void done() {
    done(0);
  }

private:
  bool complete = false;
  ceph::mutex lock = ceph::make_mutex("RefCountedCond::lock");
  ceph::condition_variable cond;
  int rval = 0;
};

/**
 * RefCountedWaitObject
 *
 * refcounted object that allows waiting for the object's last reference.
 * Any referrer can either put or put_wait(). A simple put() will return
 * immediately, a put_wait() will return only when the object is destroyed.
 * e.g., useful when we want to wait for a specific event completion. We
 * use RefCountedCond, as the condition can be referenced after the object
 * destruction. 
 *    
 */
struct RefCountedWaitObject {
  std::atomic<uint64_t> nref = { 1 };
  RefCountedCond *c;

  RefCountedWaitObject() {
    c = new RefCountedCond;
  }
  virtual ~RefCountedWaitObject() {
    c->put();
  }

  RefCountedWaitObject *get() {
    nref++;
    return this;
  }

  bool put() {
    bool ret = false;
    RefCountedCond *cond = c;
    cond->get();
    if (--nref == 0) {
      cond->done();
      delete this;
      ret = true;
    }
    cond->put();
    return ret;
  }

  void put_wait() {
    RefCountedCond *cond = c;

    cond->get();
    if (--nref == 0) {
      cond->done();
      delete this;
    } else {
      cond->wait();
    }
    cond->put();
  }
};

static inline void intrusive_ptr_add_ref(RefCountedWaitObject *p) {
  p->get();
}
static inline void intrusive_ptr_release(RefCountedWaitObject *p) {
  p->put();
}
#endif // ifndef WITH_CRIMSON

// 智能指针复制时通过基类接口取得新引用。
static inline void intrusive_ptr_add_ref(const RefCountedObject *p) {
  p->get();
}
// 智能指针释放时将可能的最终删除交给对象自身。
static inline void intrusive_ptr_release(const RefCountedObject *p) {
  p->put();
}
// 让独占指针以归还初始引用的方式释放对象。
struct UniquePtrDeleter
{
  // 与接管构造时已有的一份引用配对。
  void operator()(RefCountedObject *p) const
  {
    // Don't expect a call to `get()` in the ctor as we manually set nref to 1
    // 若还有其他引用，独占指针释放时对象仍会存活。
    p->put();
  }
};
} // namespace TOPNSPC::common
// 用侵入式智能指针保存基类引用，复制与释放走上述钩子。
using RefCountedPtr = ceph::ref_t<TOPNSPC::common::RefCountedObject>;

#endif
