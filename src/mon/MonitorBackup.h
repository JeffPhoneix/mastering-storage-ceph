// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
* Ceph - scalable distributed file system
*
* Copyright (C) 2021 B1-Systems GmbH
*
* This is free software; you can redistribute it and/or
* modify it under the terms of the GNU Lesser General Public
* License version 2.1, as published by the Free Software
* Foundation. See file COPYING.
*/


// MonitorBackupManager 借用 Monitor 和配置上下文，构造即启动线程，宿主关闭时调用 stop 等待退出。
// mutex 保护唤醒条件、停止标记、手工请求和作业号，工作线程在耗时的数据库调用前释放它。
// work_cond 只负责唤醒，tick 在锁内检查 should_stop，再置 wakeup_pending 留给下一轮消费。
// backup 和 cleanup 在同一把锁下分别设置待办位，递增共用的 last_job_id 后唤醒线程。
// 两个接口返回的是排队编号，同类请求可以合并，编号与数据库生成的备份标识相互独立。
// entry 根据 last_cleanup 和 last_backup 的时间戳判断是否到期，空指针表示尚无执行记录。
// do_cleanup 和 do_backup 在同一工作线程上串行执行，后者先用 check_free_space 检查目标卷。
// record_last_backup 在失败时保留已有备份编号，同时更新本次尝试的时间与错误信息。
#ifndef CEPH_MONITOR_BACKUP_H
#define CEPH_MONITOR_BACKUP_H

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>


#include "common/Thread.h"
#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "kv/KeyValueDB.h"
#include "mon/MonitorDBStore.h"

class Monitor;

class MonitorBackupManager : public Thread {
  CephContext *cct;
  Monitor *mon;
  ceph::mutex mutex;
  ceph::condition_variable work_cond;
  bool should_stop{false};
  // set by tick(); a sticky flag so a notification delivered before the
  // worker enters wait() is not lost. cleared each time the worker
  // re-evaluates timer triggers.
  bool wakeup_pending{false};

  bool should_backup{false};
  bool should_cleanup{false};
  uint64_t last_job_id{0};
  std::shared_ptr<KeyValueDB::BackupCleanupStats> last_cleanup;
  std::shared_ptr<KeyValueDB::BackupStats> last_backup;

  void do_backup();
  void do_cleanup();
  bool check_free_space();
  void record_last_backup(std::shared_ptr<KeyValueDB::BackupStats> stats);
protected:
  void *entry() override;

public:
  explicit MonitorBackupManager(CephContext *cct, Monitor *monitor) :
    cct(cct),
    mon(monitor),
    mutex(ceph::make_mutex("mon::BackupManager::mutex")) {
      create("mon::backups");
  }

  void tick() {
    std::lock_guard guard{mutex};
    if (should_stop) {
      return;
    }
    wakeup_pending = true;
    work_cond.notify_one();
  }

  /**
   * Stop the backup manager thread. Safe to call more than once.
   **/
  void stop();
  /**
   * Start a new backup.
   * @returns {uint64_t} new job id
   **/
  uint64_t backup() {
    std::lock_guard guard{mutex};
    should_backup = true;
    uint64_t rv = ++last_job_id;
    work_cond.notify_one();
    return rv;
  }

  /// Queue a cleanup pass.
  uint64_t cleanup() {
    std::lock_guard guard{mutex};
    should_cleanup = true;
    uint64_t rv = ++last_job_id;
    work_cond.notify_one();
    return rv;
  }

};

#endif

