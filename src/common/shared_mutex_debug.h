// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <pthread.h>
#include <atomic>

#include "common/mutex_debug.h"

namespace ceph {

// 用原生读写锁实现共享与独占访问，分别维护两类持有计数。
class shared_mutex_debug :
    public ceph::mutex_debug_detail::mutex_debugging_base
{
  // 读者共享和写者排他均由原生对象保证。
  pthread_rwlock_t rwlock;
  // 控制本地身份与计数的维护，独立于依赖跟踪开关。
  const bool track;
  // 所有线程尚未释放的读锁总数，不记录每个读者身份。
  std::atomic<unsigned> nrlock{0};

public:
  // 分别选择状态跟踪、依赖检查和平台支持的写者优先策略。
  shared_mutex_debug(std::string group,
		     bool track_lock=true,
		     bool enable_lock_dep=true,
		     bool prioritize_write=false);
  // 对象销毁前须让读写双方都停止访问。
  ~shared_mutex_debug();
  // exclusive locking
  // 等待所有冲突持有者释放后独占进入。
  void lock();
  // 尝试取得写锁，原生锁忙时返回失败。
  bool try_lock();
  // 撤销独占持有记录并释放原生锁。
  void unlock();
  // 仅跟踪开启时才有有效的写者计数。
  bool is_wlocked() const {
    return nlock > 0;
  }
  // shared locking
  // 以共享方式进入，允许多个读者同时持有。
  void lock_shared();
  // 当前实现使用阻塞式读锁接口，调用方不能依赖立即返回。
  bool try_lock_shared();
  // 归还一份共享持有记录。
  void unlock_shared();
  // 只报告是否有登记的读者，不区分线程。
  bool is_rlocked() const {
    return nrlock > 0;
  }
  // either of them
  // 合并两类记录，关闭状态跟踪时不能反映实际占用。
  bool is_locked() const {
    return nlock > 0 || nrlock > 0;
  }
private:
  // exclusive locking
  // 在放锁前校验唯一写者并清除身份。
  void _pre_unlock();
  // 成功独占后登记当前线程。
  void _post_lock();
  // shared locking
  // 减少读者总量并检查是否有可归还的读锁。
  void _pre_unlock_shared();
  // 成功共享后增加读者总量。
  void _post_lock_shared();
};

} // namespace ceph
