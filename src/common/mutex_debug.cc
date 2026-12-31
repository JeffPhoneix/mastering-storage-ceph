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

#include "common/mutex_debug.h"
#include "common/perf_counters.h"
#include "common/ceph_context.h"
#include "common/config.h"

namespace ceph {
namespace mutex_debug_detail {
enum {
  l_mutex_first = 999082,
  l_mutex_wait,
  l_mutex_last
};

// 保存组名和实例选项，原生锁由派生类建立。
mutex_debugging_base::mutex_debugging_base(std::string group, bool ld, bool bt)
  : group(std::move(group)),
    lockdep(ld),
    backtrace(bt)
{
  // 全局跟踪可能晚于锁对象启用，未启用时保留未登记编号。
  if (_enable_lockdep()) {
    _register();
  }
}

// 先验证没有独占持有层，再按跟踪状态归还组引用。
mutex_debugging_base::~mutex_debugging_base() {
  ceph_assert(nlock == 0);
  // 依赖跟踪已关闭时跳过注销。
  if (_enable_lockdep()) {
    lockdep_unregister(id);
  }
}

// 同名实例共享一个依赖节点，返回编号缓存在本对象。
void mutex_debugging_base::_register() {
  id = lockdep_register(group.c_str());
}
// 在原生等待前检查依赖，保存延迟登记可能分配的新编号。
void mutex_debugging_base::_will_lock(bool recursive) { // about to lock
  id = lockdep_will_lock(group.c_str(), id, backtrace, recursive);
}
// 实际取锁成功后把该组加入当前线程的持锁记录。
void mutex_debugging_base::_locked() {    // just locked
  id = lockdep_locked(group.c_str(), id, backtrace);
}
// 释放前撤销当前线程的持有记录，保留历史锁序边。
void mutex_debugging_base::_will_unlock() {  // about to unlock
  id = lockdep_will_unlock(group.c_str(), id);
}

} // namespace mutex_debug_detail
} // namespace ceph
