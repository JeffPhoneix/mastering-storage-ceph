// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_HEARTBEATMAP_H
#define CEPH_HEARTBEATMAP_H

#include <list>
#include <atomic>
#include <string>
#include <pthread.h>

#include "common/ceph_time.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

namespace ceph {

/*
 * HeartbeatMap -
 *
 * Maintain a set of handles for internal subsystems to periodically
 * check in with a health check and timeout.  Each user can register
 * and get a handle they can use to set or reset a timeout.  
 *
 * A simple is_healthy() method checks for any users who are not within
 * their grace period for a heartbeat.
 */

// 每次登记产生一个句柄，注销前须停止所有借用方的更新。
struct heartbeat_handle_d {
  // 名称随句柄保存，供检查方标明超时来源。
  const std::string name;
  // 登记时填入目标线程，严重超时向它发送信号。
  pthread_t thread_id = 0;
  // 用粗粒度单调时钟计时，避免墙上时间调整改变期限。
  using clock = ceph::coarse_mono_clock;
  // 两种截止点都使用同一时钟的绝对时间。
  using time = ceph::coarse_mono_time;
  // 普通截止点为零时跳过健康判定，线程可独立原子更新它。
  std::atomic<time> timeout = clock::zero();
  // 强制终止期限独立启停，与普通期限不构成一次原子更新。
  std::atomic<time> suicide_timeout = clock::zero();
  // 保存上次指定的普通宽限时长供日志引用，检查以截止点为准。
  ceph::timespan grace = ceph::timespan::zero();
  // 记录强制终止的相对时长，清除期限时仍保留此值。
  ceph::timespan suicide_grace = ceph::timespan::zero();
  // 保存本节点的位置，注销时无需按名称搜索。
  std::list<heartbeat_handle_d*>::iterator list_item;

  // 接管名称，两个期限初始均关闭。
  explicit heartbeat_handle_d(std::string&& n)
    : name(std::move(n))
  { }
};

// 汇总进程内工作线程的进展，供健康检查和心跳文件更新使用。
class HeartbeatMap {
 public:
  // register/unregister
  // 返回由表管理的句柄，调用者还需设置首次期限。
  heartbeat_handle_d *add_worker(std::string&& name, pthread_t thread_id);
  // 注销立即释放句柄，不能重复注销或再用它续期。
  void remove_worker(const heartbeat_handle_d *h);

  // reset the timeout so that it expects another touch within grace amount of time
  // 续期前检查旧期限，只有强制终止时长非正才关闭对应检查。
  void reset_timeout(heartbeat_handle_d *h,
		     ceph::timespan grace,
		     ceph::timespan suicide_grace);
  // clear the timeout so that it's not checked on
  // 保留登记，检查旧期限后暂停两种计时。
  void clear_timeout(heartbeat_handle_d *h);

  // return false if any of the timeouts are currently expired.
  // 扫描全部登记项，严重超时可能直接终止进程。
  bool is_healthy();

  // touch cct->_conf->heartbeat_file if is_healthy()
  // 配置了路径且本轮检查通过时才尝试刷新文件时间。
  void check_touch_file();

  // get the number of unhealthy workers
  // 读取扫描发布的普通超时数，不主动检查期限。
  int get_unhealthy_workers() const;

  // get the number of total workers
  // 返回扫描时的登记总数，随后增删不会即时反映。
  int get_total_workers() const;

  // 借用上下文获取心跳配置，要求其寿命覆盖本表。
  explicit HeartbeatMap(CephContext *cct);
  // 销毁前各线程应已归还句柄。
  ~HeartbeatMap();

 private:
  // 扫描与工作线程必须按相同的时钟比较期限。
  using clock = ceph::coarse_mono_clock;
  // 上下文由外部持有，表不负责释放。
  CephContext *m_cct;
  // 独占锁保护链表增删，共享锁固定扫描期间的节点寿命，续期不取此锁。
  ceph::shared_mutex m_rwlock =
    ceph::make_shared_mutex("HeartbeatMap::m_rwlock");
  // 在此单调时间点之前，即使所有线程正常也返回不健康。
  clock::time_point m_inject_unhealthy_until;
  // 链表持有登记的句柄，移除节点时一并销毁。
  std::list<heartbeat_handle_d*> m_workers;
  // 仅统计扫描中普通期限已过的线程。
  std::atomic<unsigned> m_unhealthy_workers = { 0 };
  // 两个计数各自原子发布，分开读取可能跨越扫描轮次。
  std::atomic<unsigned> m_total_workers = { 0 };

  // 用调用处名称标明检查来源，按传入的统一时刻判定两种超时。
  bool _check(const heartbeat_handle_d *h, const char *who,
	      ceph::coarse_mono_time now);
};

}
#endif
