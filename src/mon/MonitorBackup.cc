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

#include <chrono>
#include <filesystem>

#include "common/debug.h"
#include "common/errno.h" // for cpp_strerror()
#include "include/util.h"
#include "mon/MonitorBackup.h"
#include "mon/Monitor.h"

#define dout_subsys ceph_subsys_mon
#undef dout_context
#define dout_context cct

namespace fs = std::filesystem;

/***
 * Thread which runs monitor backup operations
 */
// 在独立线程中合并手工请求和周期检查，每次唤醒至多执行一次清理和一次备份。
void *MonitorBackupManager::entry() {
  // 与请求方共用这把锁，检查待办位和取走本轮任务之间不能插入新请求。
  std::unique_lock lock{mutex};
  // 任何一个条件成立都要结束等待，单独的时钟通知也能触发到期检查。
  auto wakeup_predicate = [this] {
    return should_stop || should_backup || should_cleanup || wakeup_pending;
  };
  while (true) {
    // Wait for any signal (tick, request, or stop) before doing
    // scheduled work. Predicate-based so notifications delivered
    // before the worker entered wait() are not lost, and so we don't
    // fire scheduled work while init() is still wiring the mon up.
    // 等待时释放锁，醒来重新持锁核对条件，避免空唤醒提前启动任务。
    work_cond.wait(lock, wakeup_predicate);
    // 停止优先于尚未取走的任务，即使待办位已设置也直接退出。
    if (should_stop) {
      return nullptr;
    }
    // 消费此前合并的时钟通知，解锁后到来的通知留给下一轮。
    wakeup_pending = false;

    // 这一轮共用同一时刻，重新读取备份位置以及以秒计的两个独立周期。
    auto now = ceph_clock_now();
    std::string backup_path = cct->_conf.get_val<std::string>("mon_backup_path");
    auto interval = cct->_conf.get_val<std::chrono::seconds>("mon_backup_interval");
    auto cleanup_interval = cct->_conf.get_val<std::chrono::seconds>("mon_backup_cleanup_interval");
    // 空路径关闭周期任务，手工入口另由 Monitor 在排队前检查路径。
    bool path_ok = !backup_path.empty();

    // 本轮重新计算到期状态，避免沿用上次唤醒的判断。
    bool timer_backup = false;
    bool timer_cleanup = false;

    // 只有路径已配置、周期为正且本机是主节点或跟随节点时才自动备份。
    if (path_ok && interval.count() > 0 &&
        (mon->is_leader() || mon->is_peon())) {
      // 没有上次记录时，首次满足条件的唤醒即可启动备份。
      if (!last_backup) {
        dout(10) << "trigger first timed backup" << dendl;
        timer_backup = true;
      // 以最近一次尝试的时间戳为基准，达到完整间隔才再次触发。
      } else if ((now - last_backup->timestamp) >= utime_t(interval.count(), 0)) {
        dout(10) << "trigger timed backup" << dendl;
        timer_backup = true;
      }
    }
    // 定时清理只检查路径和自身周期，不要求当前处于选举后的角色。
    if (path_ok && cleanup_interval.count() > 0) {
      // 没有清理记录时先执行一次，以后再按间隔判断。
      if (!last_cleanup) {
        dout(10) << "trigger first timed backup cleanup" << dendl;
        timer_cleanup = true;
      // 清理间隔单独计算，最近一次备份时间不影响它。
      } else if ((now - last_cleanup->timestamp) >= utime_t(cleanup_interval.count(), 0)) {
        dout(10) << "trigger timed backup cleanup" << dendl;
        timer_cleanup = true;
      }
    }

    // 手工请求无需等到周期届满，与同轮到期的同类工作合并。
    bool run_cleanup = should_cleanup || timer_cleanup;
    bool run_backup = should_backup || timer_backup;

    // 持锁取走两个待办位，防止任务执行期间新来的请求被事后清掉。
    should_backup = false;
    should_cleanup = false;

    // 仅收到时钟通知且没有任务到期时，回到条件等待。
    if (!run_backup && !run_cleanup) {
      continue;
    }

    // 释放调度锁让其他线程继续排队或请求停止，存储操作仍由本线程串行执行。
    lock.unlock();
    // 两项同时到期时先清理，备份检查空间时可计入本次释放的容量。
    if (run_cleanup) {
      do_cleanup();
    }
    // 即使清理返回错误，也独立检查本轮是否需要备份。
    if (run_backup) {
      do_backup();
    }
    // 重新持锁后再读停止和请求标记，执行期间积累的通知仍然有效。
    lock.lock();
  }
}

// 首次停止请求负责唤醒并等待工作线程，已取走的任务会执行完。
void MonitorBackupManager::stop() {
  {
    // 在同一临界区选出唯一负责等待线程结束的调用者。
    std::lock_guard guard{mutex};
    // 重复调用直接返回，不会再次等待首次调用者完成。
    if (should_stop) {
      return;
    }
    // 先留下停止状态再通知，线程尚未进入等待也能看见。
    should_stop = true;
    work_cond.notify_one();
  }
  // 离开锁作用域再等待，否则工作线程无法重新取锁检查停止位。
  join();
}

// 调用本机存储的保留策略清理备份，并保存这次尝试的统计。
void MonitorBackupManager::do_cleanup() {
  dout(5) << "start backup cleanup" << dendl;
  mon->logger->inc(l_mon_backup_cleanup_started);
  mon->logger->set(l_mon_backup_cleanup_running, 1);
  auto start = ceph_clock_now();
  // 同步取得后端清理结果，保留数量和释放空间由存储后端计算。
  KeyValueDB::BackupCleanupStats stats = mon->store->backup_cleanup();
  mon->logger->set(l_mon_backup_cleanup_size, stats.size);
  mon->logger->set(l_mon_backup_cleanup_kept, stats.kept);
  mon->logger->set(l_mon_backup_cleanup_freed, stats.freed);
  mon->logger->set(l_mon_backup_cleanup_deleted, stats.deleted);
  // 依据后端错误位区分成败，删除数为零也可能是成功。
  if (stats.error) {
    mon->logger->inc(l_mon_backup_cleanup_failed);
  } else {
    mon->logger->inc(l_mon_backup_cleanup_success);
  }
  // 失败结果同样替换上次记录，下一轮按返回的时间戳判断间隔。
  auto ptr = std::make_shared<KeyValueDB::BackupCleanupStats>(stats);
  last_cleanup.swap(ptr);
  auto end = ceph_clock_now();
  utime_t duration = end - start;
  mon->logger->tinc(l_mon_backup_cleanup_duration, duration);
  mon->logger->set(l_mon_backup_cleanup_running, 0);
}

// 同时保存最近尝试的状态和可供识别的旧备份编号。
void MonitorBackupManager::record_last_backup(std::shared_ptr<KeyValueDB::BackupStats> stats) {
  // 仅当本次失败且已有记录时继承编号，时间戳和错误仍属于本次。
  if (stats->error && last_backup) {
    stats->id = last_backup->id;
  }
  // 交换后旧记录由局部智能指针在离开函数时释放引用。
  last_backup.swap(stats);
}

// Returns true if there is enough free space on the backup volume.
// 在创建备份前检查目标目录及所在文件系统的可用比例。
bool MonitorBackupManager::check_free_space() {
  // 实际执行前重新取配置，排队时的路径可能已经变化。
  auto backup_path = cct->_conf.get_val<std::string>("mon_backup_path");

  std::error_code ec;
  // 路径不存在或存在性检查失败时尝试创建目录层级。
  if (!fs::exists(backup_path, ec)) {
    // 创建未成功就停止本次检查，不再查询容量。
    if (!fs::create_directories(backup_path, ec)) {
      dout(1) << "failed to create monitor backup directory '"
              << backup_path << "': " << ec.message() << dendl;
      return false;
    }
    // 仅对新建的目标目录替换权限，只允许所有者读写和进入。
    fs::permissions(backup_path, fs::perms::owner_all,
                    fs::perm_options::replace, ec);
    // 设置权限失败时返回失败，已经创建的目录仍然保留。
    if (ec) {
      dout(1) << "failed to set permissions on monitor backup directory '"
              << backup_path << "': " << ec.message() << dendl;
      return false;
    }
    dout(5) << "created monitor backup directory '" << backup_path
            << "'" << dendl;
  }

  ceph_data_stats_t stats;
  // 查询备份目标所在卷，不能用 Monitor 数据目录的剩余空间代替。
  int err = get_fs_stats(stats, backup_path.c_str());
  // 无法取得文件系统统计时也禁止启动备份。
  if (err < 0) {
    dout(1) << "error checking monitor backup directory: " << cpp_strerror(err)
            << dendl;
    return false;
  }

  // 按可用百分比判断，恰好等于最低阈值也会拒绝。
  if (stats.avail_percent <= cct->_conf.get_val<int64_t>("mon_backup_min_avail")) {
    dout(1) << "ERROR: not enough disk space to start backup: " << "(available: "
            << stats.avail_percent << "% " << byte_u_t(stats.byte_avail) << ")\n"
            << "run backup_cleanup regularly or decrease mon_backup_min_avail" << dendl;
    return false;
  }
  // 通过检查只说明此刻空间达标，并未预留写入容量。
  return true;
}

// 执行一次本地备份，将前置检查失败和后端结果汇入同一份最近记录。
void MonitorBackupManager::do_backup() {
  dout(1) << "start backup" << dendl;
  mon->logger->inc(l_mon_backup_started);
  mon->logger->set(l_mon_backup_running, 1);
  // 记录检查开始时刻，后端调用前失败时也有调度基准。
  auto start = ceph_clock_now();

  std::shared_ptr<KeyValueDB::BackupStats> result;

  // 目录、权限或容量检查任一失败都跳过数据库备份。
  if (!check_free_space()) {
    mon->logger->inc(l_mon_backup_failed);
    mon->logger->tset(l_mon_backup_last_failed, start);
    // 合成带开始时间的失败记录，统一提示无法区分具体检查原因。
    result = std::make_shared<KeyValueDB::BackupStats>();
    result->error = true;
    result->timestamp = start;
    result->msg = "insufficient free space";
  } else {
    // 等待存储后端返回实际备份编号、大小和错误状态。
    KeyValueDB::BackupStats stats = mon->store->backup();
    // 本次耗时从空间检查前算起，仅调用过后端的路径累计此值。
    utime_t duration = ceph_clock_now() - start;
    mon->logger->tinc(l_mon_backup_duration, duration);
    mon->logger->set(l_mon_backup_last_size, stats.size);
    mon->logger->set(l_mon_backup_last_files, stats.number_files);
    // 后端失败使用其返回的时间戳，不更新成功编号。
    if (stats.error) {
      mon->logger->inc(l_mon_backup_failed);
      mon->logger->tset(l_mon_backup_last_failed, stats.timestamp);
      dout(1) << "failed backup in " << utimespan_str(duration) << dendl;
    } else {
      // 只有后端报告成功才发布本次成功时间和备份编号。
      mon->logger->inc(l_mon_backup_success);
      mon->logger->tset(l_mon_backup_last_success, stats.timestamp);
      mon->logger->set(l_mon_backup_last_success_id, stats.id);
      dout(1) << "finished backup in " << utimespan_str(duration) << dendl;
    }
    // 保存后端返回的整份统计，供后续周期检查读取。
    result = std::make_shared<KeyValueDB::BackupStats>(stats);
  }

  // 先更新最近记录再清除运行标记，失败路径也在此收尾。
  record_last_backup(result);
  mon->logger->set(l_mon_backup_running, 0);
}

