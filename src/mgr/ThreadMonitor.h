// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM Corporation
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <unistd.h>

#include "PyModule.h"
#include "common/ceph_time.h" // for ceph::mono_clock
#include "common/config_obs.h" // for md_config_obs_t
#include "common/debug.h"

// 由 Python 模块注册表持有，按模块记录线程 CPU 和整个 mgr 进程的常驻内存。
class ThreadMonitor : public md_config_obs_t {
public:
  // 从进程配置读取初始间隔，采样线程由注册表在初始化 Python 后另行启动。
  ThreadMonitor(CephContext *cct)
    : m_cct(cct),
      running(false),
      monitoring_interval(std::chrono::seconds(m_cct->_conf.get_val<int64_t>("mgr_module_monitor_interval")))
  {
    // 订阅间隔变更，使运行中的采样器能响应配置更新。
    m_cct->_conf.add_observer(this);
    // 读取每秒时钟滴答数，用于把线程 CPU 计数换算成秒。
    m_clock_ticks_per_sec = sysconf(_SC_CLK_TCK);
    // 取得单页字节数，用于换算进程常驻页数。
    m_page_size = sysconf(_SC_PAGESIZE);
  }

  // 在成员销毁前撤销配置订阅并收尾采样线程。
  ~ThreadMonitor() {
    // 先移除观察者，避免停止后再由配置回调启动。
    m_cct->_conf.remove_observer(this);
    // 正常运行时等待工作线程退出后才销毁其访问的注册表。
    stop_monitoring();
  }

  // 启动后台循环，已标记运行时跳过重复启动。
  void start_monitoring();
  // 请求循环退出并等待正在运行的采样线程结束，保留已有采样基线。
  void stop_monitoring();
  // 用模块 Finisher 的线程号登记模块名和共享引用，第二个线程号为零时跳过 serve 采样。
  void register_thread(const pid_t thread_id, const pid_t serve_thread_id, const std::string& name, const PyModuleRef py_module);

protected:
  // 只订阅模块采样间隔，单位为秒。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{"mgr_module_monitor_interval"};
  }
  // 间隔变为零时停采，改为非零时按运行状态决定是否启动。
  void handle_conf_change(const ConfigProxy& conf,
    const std::set<std::string> &changed) override;
private:
  // 借用进程上下文访问配置，析构撤销订阅时仍需有效。
  CephContext *m_cct;
  // 保存相邻两轮求差所需的累计值和单调时钟读数。
  struct ThreadSnapshot {
    // 用户态累计滴答数，注册时尚未读取，初值为零。
    long long utime = 0;
    // 内核态累计滴答数，与用户态增量合计为线程 CPU 用时。
    long long stime = 0;
    // 进程常驻页数只在 Finisher 对应的快照中更新。
    long long rss_pages = 0;
    // 注册时记录起点，随后使用该线程上一次成功采样的时间。
    ceph::mono_clock::time_point timestamp;
  };

  // Information about a thread that is currently being monitored
  // 一条记录将同一模块的两个线程关联起来，二者各自计算 CPU 增量。
  struct MonitoredThreadInfo {
    // 用于将线程号对应到注册时的模块名。
    std::string name;
    // 持有模块共享引用，通过模块自己的计数器发布采样值。
    PyModuleRef py_module;
    // Finisher 的 CPU 基线兼存该模块上次发布时的进程常驻页数。
    ThreadSnapshot last_snapshot;
    // 零表示本轮及后续各轮都不再尝试读取这个 serve 线程。
    pid_t serve_thread_id = 0; // TID of the thread runner
    // 单独记录 serve 的累计滴答和采样时刻。
    ThreadSnapshot last_serve_snapshot; // Last snapshot of the thread runner
  };

  // 在锁内复制一轮所需的数据，慢速读取期间不持有注册表的锁。
  struct ThreadEntry {
    // 用 Finisher 线程号把锁外结果关联回注册表。
    pid_t tid;
    // 本轮可选的模块运行线程号。
    pid_t serve_tid;
    // 保留模块名供锁外采样日志使用。
    std::string name;
    // 复制共享引用，使这批采样数据持有模块直至副本释放。
    PyModuleRef py_module;
    // 锁外计算 Finisher 用量时只读这份基线。
    ThreadSnapshot last_snapshot;
    // serve 的用量从自身基线求差。
    ThreadSnapshot last_serve_snapshot;
  };

  // 锁外生成的采样结果，回写时先检查读取标志再使用对应数值。
  struct ThreadResult {
    // 仅以 Finisher 线程号定位待更新的记录。
    pid_t tid;
    // 读取 Finisher 失败会移除整条记录。
    bool main_ok = false;
    // 未尝试或读取失败时均为假，回写时还要检查是否登记过 serve。
    bool serve_ok = false;
    // 本轮 Finisher 的用户态和内核态累计滴答，供下一轮求差。
    long long new_utime = 0, new_stime = 0;
    // 读取 Finisher 统计前取得的单调时钟时间。
    ceph::mono_clock::time_point new_ts;
    // 按单核计算的 Finisher 使用百分比，写入计数器时舍去小数。
    double cpu_pct = 0;
    // 读取成功后才保存 serve 的两项累计滴答。
    long long new_serve_utime = 0, new_serve_stime = 0;
    // serve 的独立采样时刻，用于计算实际经过的秒数。
    ceph::mono_clock::time_point new_serve_ts;
    // serve 单独发布的 CPU 百分比，不与 Finisher 相加。
    double serve_cpu_pct = 0;
  };

  // 按 Finisher 线程号索引，重复登记不会替换原有模块或快照。
  std::map<pid_t, MonitoredThreadInfo> monitored_threads;

  // 串行化注册、复制快照和回写删除，读取线程文件时释放。
  std::mutex monitored_threads_mutex;
  // 原子标志用于请求退出和判定重复启停，不能表示线程已经结束。
  std::atomic<bool> running;
  // 独占后台线程对象，正常停止时由发起停止的一方等待退出。
  std::unique_ptr<std::thread> monitor_thread;
  // 构造时用配置秒数覆盖此初值，循环在每轮采样后按此时长休眠。
  ceph::mono_clock::duration monitoring_interval = std::chrono::seconds(2);
  // 每秒滴答数必须为正，作为 CPU 百分比计算的分母因子。
  long m_clock_ticks_per_sec = 0;
  // 每页字节数必须为正，否则采样循环提前退出。
  long m_page_size = 0; 

  // 逐轮发布进程内存、采集线程 CPU 并回写仍在表中的记录。
  void monitoring_loop();
  // 从指定线程的 stat 读取两项累计滴答，打不开或缺少名称括号时返回假。
  bool read_thread_stat(pid_t tid, long long& utime, long long& stime);
  // 从当前进程的 statm 读取常驻页数，打开失败时返回假。
  bool read_process_statm(long long& rss_pages);
  // 声明每秒滴答数的查询接口，当前采样路径直接使用缓存值。
  long get_clock_ticks_per_sec() const;
  // 声明页大小查询接口，当前内存换算直接使用缓存的字节数。
  long get_page_size() const;
  // 按实际经过的秒数折算两种 CPU 滴答增量，时间非正时返回零。
  double calculate_cpu_percentage(long long utime_diff, long long stime_diff, double elapsed_seconds);
  // 只用本轮副本采集一对线程，保留各自成败供持锁阶段处理。
  ThreadResult process_thread_stats(const ThreadEntry& e);
};
