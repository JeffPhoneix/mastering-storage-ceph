// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */


#pragma once

#include <atomic>

#include "common/Thread.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

class RGWRados;

// 将后台任务的一轮工作与线程启停、等待策略分开。
class RGWRadosThread {
  // 工作线程借用外层处理器，在入口循环中调用它的虚函数。
  class Worker : public Thread, public DoutPrefixProvider {
    // 保存所属网关上下文，供处理器通过前缀提供者取用。
    CephContext *cct;
    // 处理器必须存活到工作线程退出。
    RGWRadosThread *processor;
    // 等待和通知共用此锁，它不保护处理器执行或外层指针寿命。
    ceph::mutex lock = ceph::make_mutex("RGWRadosThread::Worker");
    // 通知可提前结束等待，条件变量本身不保存停机状态。
    ceph::condition_variable cond;

    // 间隔为零时在本轮结束后无限期等待。
    void wait() {
      std::unique_lock l{lock};
      // 等待原子释放锁，唤醒后重新持锁，调用方再检查停机标志。
      cond.wait(l);
    };

    // 正间隔只等待扣除本轮执行耗时后的剩余时长。
    void wait_interval(const ceph::real_clock::duration& wait_time) {
      std::unique_lock l{lock};
      // 超时和通知都可返回，离开作用域后才开始下一轮判断。
      cond.wait_for(l, wait_time);
    }

  public:
    // 启动前绑定处理器及其上下文。
    Worker(CephContext *_cct, RGWRadosThread *_p) : cct(_cct), processor(_p) {}
    // 每轮调用一次处理器，负返回值只记录，退出由停机标志决定。
    void *entry() override;
    // 唤醒当前等待者，不对未来的等待保留通知。
    void signal() {
      // 与进入等待的临界区互斥，通知时不修改停机标志。
      std::lock_guard l{lock};
      cond.notify_all();
    }

  CephContext *get_cct() const { return cct; }
  unsigned get_subsys() const { return ceph_subsys_rgw; }
  std::ostream& gen_prefix(std::ostream& out) const { return out << "rgw rados thread: "; }

  };

  // 启动时分配，停止时等待退出后删除并置空。
  Worker *worker;

protected:
  // 从存储实例取得的共享上下文。
  CephContext *cct;
  // 后台任务借用的存储实例须覆盖线程寿命。
  RGWRados *store;

  // 停机方写入，工作循环在处理后和等待后读取。
  std::atomic<bool> down_flag = { false };

  // 创建系统线程时使用的名称。
  std::string thread_name;

  // 每轮重新读取毫秒间隔，耗时已达间隔时立即进入下一轮。
  virtual uint64_t interval_msec() = 0;
  // 派生类可在等待线程退出前中断自己的阻塞操作。
  virtual void stop_process() {}
public:
  // 构造仅记录依赖，实际线程由启动接口创建。
  RGWRadosThread(RGWRados *_store, const std::string& thread_name = "radosgw")
    : worker(NULL), cct(_store->ctx()), store(_store), thread_name(thread_name) {}
  // 析构时收回工作线程，避免继续引用外层对象。
  virtual ~RGWRadosThread() {
    stop();
  }

  // 默认无需额外初始化，启动函数不会代为调用此钩子。
  virtual int init(const DoutPrefixProvider *dpp) { return 0; }
  // 派生类完成一轮工作，线程自身提供调用上下文。
  virtual int process(const DoutPrefixProvider *dpp) = 0;

  // 单独置位不会唤醒已睡眠的线程。
  void set_down_flag() { down_flag = true; }
  // 查询跨线程可见的退出请求。
  bool going_down() { return down_flag; }

  // 创建并运行一个工作线程，调用者需避免重复启动。
  void start();
  // 先请求停机并通知，再等待退出和释放线程对象。
  void stop();

  // 向现有工作线程转发通知，调用方需协调与销毁的时序。
  void signal() {
    // 尚未启动或停止完成时没有通知对象。
    if (worker) {
      worker->signal();
    }
  }
};

