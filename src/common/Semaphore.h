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


#ifndef CEPH_Sem_Posix__H
#define CEPH_Sem_Posix__H

#include "common/ceph_mutex.h"

// 用互斥量和条件变量累计许可，初始没有可领取的许可。
class Semaphore
{
  // 同一把锁串行化投放与领取，防止多个线程取走同一份许可。
  ceph::mutex m = ceph::make_mutex("Semaphore::m");
  // 无许可的线程在这里等待计数变化。
  ceph::condition_variable c;
  // 记录尚未被领取的份数，提前投放也能保留。
  int count = 0;

  public:

  // 每次投放一份许可并唤醒等待者竞争。
  void Put()
  { 
    // 持锁先增加计数，使唤醒后重新取锁的线程能看到新状态。
    std::lock_guard l(m);
    count++;
    // 广播不指定获胜者，能否领取仍由计数决定。
    c.notify_all();
  }

  // 阻塞到能在锁内扣除一份许可为止。
  void Get() 
  {
    // 使用可临时解锁的锁对象，让投放方能在等待期间进入。
    std::unique_lock l(m);
    // 醒来可能已有其他线程抢先领取，必须重新检查。
    while(count <= 0) {
      // 等待时释放互斥量，返回前重新取得它。
      c.wait(l);
    }
    // 在解锁前完成扣减，下一位领取者只能看到剩余额度。
    count--;
  }
};

#endif // !_Mutex_Posix_
