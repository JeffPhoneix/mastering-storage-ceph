/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#pragma once

#include <atomic>
#include <mutex>

#include "include/ceph_assert.h"
#include "include/cephfs/types.h"
#include "include/Context.h"

/**
 * QuarantineTracker - Tracks async cap revocation work for a quarantine operation.
 *
 * Usage:
 *   1. register_callback(cb)     - set completion callback
 *   2. add_work()                - call before queueing each inode's async work
 *   3. seal()                    - call when all inodes discovered
 *   4. work_done()               - call when each inode's work completes
 *   5. When sealed AND pending==0, callback fires
 *
 * The inode's optmetadata (is_quarantined flag) is the source of truth for
 * enforcement. This class only tracks async work completion.
 */
// 每个隔离操作用一个追踪器汇合根元数据更新和子树能力回收。
class QuarantineTracker {
public:
  // 初始允许登记工作，即使计数为零也要等封口才能正常完成。
  QuarantineTracker() = default;

  // 调用方在分派前交入唯一的最终回调，此处不会补发已经发生的完成事件。
  void register_callback(Context* cb) {
    // 与领取回调的路径共用互斥锁，避免读到部分更新的状态。
    std::lock_guard<ceph::mutex> lck(m);
    on_complete = cb;
  }

  // 投递异步任务前先占一份待完成计数。
  void add_work() {
    std::lock_guard<ceph::mutex> lck(m);
    // 封口后可能已向命令端答复，禁止再扩大等待范围。
    ceph_assert(!sealed);
    // 未完成数随回调减少，累计启动数只增不减。
    ++pending;
    ++started;
  }

  // 每项工作只归还一次计数，子树回调在此只报告结束，不传递遍历结果码。
  void work_done() {
    Context* cb = nullptr;
    {
      // 在同一临界区扣减并检查封口状态，避免与封口线程互相漏掉通知。
      std::lock_guard<ceph::mutex> lck(m);
      // 没有对应登记的完成事件会使无符号计数下溢。
      ceph_assert(pending > 0);
      --pending;
      // 仍可新增工作时，暂时归零不能触发成功。
      if (sealed && pending == 0 && on_complete) {
        cb = on_complete;
        // 清空槽位后，错误路径和重复封口都不能再领取同一回调。
        on_complete = nullptr;
      }
    }
    // 锁外通知允许回调重新取根编号并获取 MDSRank 的登记表锁。
    if (cb) cb->complete(0);
  }

  // 全部工作登记后封口，兼顾任务先于封口完成的情况。
  void seal() {
    Context* cb = nullptr;
    {
      std::lock_guard<ceph::mutex> lck(m);
      // 多次封口只让第一次执行成功判定。
      if (sealed) return;  // idempotent
      sealed = true;
      // 没有在途工作时由封口者领取回调，否则留给最后一次归还。
      if (pending == 0 && on_complete) {
        cb = on_complete;
        on_complete = nullptr;
      }
    }
    // 先释放追踪器锁，再执行可能注销本对象的命令回调。
    if (cb) cb->complete(0);
  }

  // 直接交付指定结果，供早期失败或无需变更的请求绕过计数等待。
  void complete(int r) {
    Context* cb = nullptr;
    {
      // 与正常完成竞争同一个回调槽，不改动封口状态和在途数。
      std::lock_guard<ceph::mutex> lck(m);
      cb = on_complete;
      on_complete = nullptr;
    }
    // 其它路径已领取时忽略迟到的结果。
    if (cb) cb->complete(r);
  }

  // 登记表据此判断能否替换旧操作，单独调用 complete 不会使该条件成立。
  bool is_complete() const {
    std::lock_guard<ceph::mutex> lck(m);
    return sealed && pending == 0;
  }

  // Inode tracking for deferred unregistration
  // 成功占用登记表项后记录根编号，供异步收尾时注销。
  void set_qtine_ino(inodeno_t ino) {
    std::lock_guard<ceph::mutex> lck(m);
    qtine_ino = ino;
  }
  // 在追踪器锁下取出登记键，零表示未取得表项。
  inodeno_t get_qtine_ino() const {
    std::lock_guard<ceph::mutex> lck(m);
    return qtine_ino;
  }

  // Reference counting
  // 单独记录工作路径持有的逻辑引用，不增加待完成数。
  void get() { ++ref; }
  // 归还逻辑引用时不负责销毁共享对象。
  void put() { --ref; }
  // 原子读取逻辑引用数，不能据此判断工作是否完成。
  int get_ref() const { return ref; }

  // Stats
  // 统计本操作累计登记的工作项数。
  uint64_t get_started() const {
    std::lock_guard<ceph::mutex> lck(m);
    return started;
  }
  // 同一锁下取两个计数的差，避免夹入新的登记。
  uint64_t get_finished() const {
    std::lock_guard<ceph::mutex> lck(m);
    return started - pending;
  }
  // 返回此刻尚未归还的工作数，封口前仍可能增加。
  uint64_t get_pending() const {
    std::lock_guard<ceph::mutex> lck(m);
    return pending;
  }

private:
  // 串行化工作记账、回调领取和根编号访问，允许只读查询加锁。
  mutable ceph::mutex m = ceph::make_mutex("QuarantineTracker::m");
  // 已登记且尚未调用 work_done 的工作项数。
  uint64_t pending = 0;
  // 包含已完成项在内的累计登记数。
  uint64_t started = 0;
  // 置位表示发现阶段结束，之后只允许归还工作。
  bool sealed = false;
  // 非空时仍有一个结果等待交付，领取者负责在锁外完成它。
  Context* on_complete = nullptr;
  // 独立于共享指针所有权和工作计数的原子引用数。
  std::atomic_int ref{0};
  // 保存成功登记的子卷根编号，早退路径保留零值。
  inodeno_t qtine_ino{0};
};

// 请求、登记表和回调共享追踪器，AUTH 请求结束后工作仍可继续。
using QtineMgrRef = std::shared_ptr<QuarantineTracker>;
