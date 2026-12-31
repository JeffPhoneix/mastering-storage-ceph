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

#include "ThreadMonitor.h"

#include <fstream>
#include <iomanip> // for std::setprecision()

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr[ThreadMonitor] " << __func__ << " "

// 注册表初始化和间隔变更都能进入这里，启动前只检查运行标志。
void ThreadMonitor::start_monitoring() {
  // 交换返回旧值，已经标记运行时保留现有线程。
  if (running.exchange(true)) {
    return;
  }

  dout(20) << "Starting monitoring thread." << dendl;
  // 后台入口借用当前对象，启动本身不等待首轮采样完成。
  monitor_thread = std::make_unique<std::thread>(&ThreadMonitor::monitoring_loop, this);
}

// 停止采样循环，不清除模块登记和上次读数。
void ThreadMonitor::stop_monitoring() {
  // 先请求退出，旧值为假时直接返回，不再检查线程对象。
  if (!running.exchange(false)) {
    return;
  }

  // 只对仍可等待的线程对象执行 join。
  if (monitor_thread && monitor_thread->joinable()) {
    // 休眠不会被标志变化唤醒，调用方可能要等本轮采样和休眠结束。
    monitor_thread->join();
    dout(20) << "Monitoring thread stopped." << dendl;
  }
}

// 活动模块启动后将 Finisher 和执行 serve 的线程登记为同一组。
void ThreadMonitor::register_thread(const pid_t thread_id,
  const pid_t serve_thread_id,
  const std::string& thread_name,
  const PyModuleRef py_module_) {
  // 把查重和插入放在同一临界区，采样线程只能复制到完整的记录。
  std::lock_guard<std::mutex> lock(monitored_threads_mutex);

  // 已有同号 Finisher 时保留旧基线，即使传入新的 serve 线程号也不覆盖。
  if (monitored_threads.count(thread_id)) {
    dout(20) << "Attempted to register already known thread (TID: " << thread_id << ")." << dendl;
    return;
  }

  // 构造新记录时累计滴答和常驻页数都从零开始。
  MonitoredThreadInfo info;
  // 沿用模块名标识这一对线程。
  info.name = thread_name;
  // 保留模块共享引用，后续通过它访问模块计数器。
  info.py_module = py_module_;
  // 运行线程尚未发布线程号时可能读到零，此处不会等待它就绪。
  info.serve_thread_id = serve_thread_id;
  // 这里只记录注册时刻，首次 CPU 差值也会包含注册前已累计的滴答。
  info.last_snapshot.timestamp = ceph::mono_clock::now();
  // 为 serve 单独确定第一次计算用量的时间起点。
  info.last_serve_snapshot.timestamp = ceph::mono_clock::now();
  // 以 Finisher 线程号发布记录，已复制完快照的轮次要到下一轮才能看到它。
  monitored_threads[thread_id] = info;
  dout(0) << "Registered thread: '" << thread_name << "' (TID: " << thread_id << ") module: "
    << (py_module_ ? py_module_->get_name() : "unknown") << dendl;
}

// 观察配置更新并调整后台采样，改动间隔不会重置历史快照。
void ThreadMonitor::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string> &changed) {
  // 只在变更集合包含采样间隔时重新读取配置。
  if (changed.count("mgr_module_monitor_interval")) {
    // 从当前进程上下文取生效值，配置单位为秒。
    int interval = m_cct->_conf.get_val<int64_t>("mgr_module_monitor_interval");
    // 更新后续休眠使用的时长，已经开始的休眠仍按原时长执行。
    monitoring_interval = std::chrono::seconds(interval);
    dout(20) << "Updated monitoring interval to " << interval << " seconds." << dendl;
    // 配置变更为零时主动停采，启动入口本身没有零值判断。
    if (interval == 0) {
      stop_monitoring();
    // 非零间隔只在未运行时触发启动，运行中无需重建线程。
    } else if (!running) {
      start_monitoring();
    }
  }
}

// 每轮共用同一个进程内存读数，两个线程的 CPU 则分别计算。
void ThreadMonitor::monitoring_loop() {
  // 缺少任一换算参数就无法同时给出字节数和 CPU 百分比。
  if (m_clock_ticks_per_sec <= 0 || m_page_size <= 0) {
    derr << "Failed to retrieve system configuration "
         << "(clock ticks per second or page size). Monitoring will not start." << dendl;
    // 清除运行标志后直接退出，此分支没有回收 std::thread 对象。
    running = false;
    return;
  }

  // 只在轮次边界查看停止请求，轮内不打断已复制的采样任务。
  while (running) {
    // Phase 1: under lock — update RSS counters and copy all state needed for CPU computation.
    // 先在注册表锁外读取一次进程常驻页数。
    long long process_rss_pages = 0;
    // 无法打开进程统计文件时连同本轮线程采样一起跳过，旧基线保留。
    if (!read_process_statm(process_rss_pages)) {
      derr << "Failed to read process memory info from /proc/self/statm." << dendl;
      // 等待一个间隔再回到循环条件，避免读取失败后立即重复尝试。
      std::this_thread::sleep_for(monitoring_interval);
      continue;
    }

    // 为本轮固定待采样线程及其基线，避免锁外持有表内引用。
    std::vector<ThreadEntry> entries;
    {
      // 与模块登记互斥，保证内存基线更新和复制来自同一条记录。
      std::lock_guard<std::mutex> lock(monitored_threads_mutex);
      // 给每条登记记录分发同一进程读数，各自与上次记录的页数比较。
      for (auto& [tid, info] : monitored_threads) {
        // 没有模块或计数器时跳过内存发布，仍将线程纳入 CPU 采样。
        if (info.py_module && info.py_module->perfcounter) {
          // 把进程常驻页数换为字节，各模块看到的是同一总量。
          long long rss_bytes = process_rss_pages * m_page_size;
          // 首次以零页为基线，之后差值可随进程释放内存而为负。
          long long rss_change = rss_bytes - info.last_snapshot.rss_pages * m_page_size;
          // 覆盖当前常驻字节数，跨模块相加会重复计算同一进程。
          info.py_module->perfcounter->set(info.py_module->l_pym_mem_rss_current, rss_bytes);
          // set 接收无符号整数，负差值会转换为很大的无符号值。
          info.py_module->perfcounter->set(info.py_module->l_pym_mem_rss_change, rss_change);
          // 保存原始页数，供下次发布时使用相同的页大小换算。
          info.last_snapshot.rss_pages = process_rss_pages;
          dout(20) << "Module '" << info.name << "' (TID: " << tid << "): "
                   << "Memory RSS: " << rss_bytes << " bytes"
                   << ", Change: " << rss_change << " bytes" << dendl;
        }
        // 连同模块引用复制两份快照，释放锁后再访问各线程的 stat。
        entries.push_back({tid, info.serve_thread_id, info.name,
                           info.py_module, info.last_snapshot, info.last_serve_snapshot});
      }
    }

    // Phase 2: no lock — do slow /proc reads and CPU calculations using copied snapshots.
    // 先收集全部结果，再集中持锁更新注册表。
    std::vector<ThreadResult> results;
    // 每份线程副本对应一个结果，读取失败也会占一个位置。
    results.reserve(entries.size());
    // 逐组读取两个线程，单组失败不妨碍其他模块采样。
    for (const auto& e : entries) {
      // 保存成功标志和新基线，此时还未发布 CPU 指标。
      results.push_back(process_thread_stats(e));
    }

    // Phase 3: under lock — write results back; remove dead threads.
    {
      // 重新取得登记锁，把基线更新和失效记录清理放在同一临界区。
      std::lock_guard<std::mutex> lock(monitored_threads_mutex);
      // 逐条按 Finisher 线程号重新定位，避免沿用锁外的表项地址。
      for (const auto& r : results) {
        auto it = monitored_threads.find(r.tid);
        // 表项已不存在时丢弃结果，不能通过下标访问重新创建。
        if (it == monitored_threads.end()) {
          continue; // deregistered between phase 1 and 3
        }
        MonitoredThreadInfo& info = it->second;
        // Finisher 读取失败即按失效处理，文件打开或格式错误也会进入此分支。
        if (!r.main_ok) {
          dout(0) << "Removing dead thread '" << info.name << "' (TID: " << r.tid << ")" << dendl;
          // 移除整组后不再尝试 serve 采样，恢复跟踪需要重新登记。
          monitored_threads.erase(it);
          continue;
        }
        // 保存累计滴答和本轮时间，下轮只计算此后增加的 CPU 用时。
        info.last_snapshot.utime = r.new_utime;
        info.last_snapshot.stime = r.new_stime;
        info.last_snapshot.timestamp = r.new_ts;
        // 即使没有计数器也已推进基线，存在发布目标时才写入整数百分比。
        if (info.py_module && info.py_module->perfcounter) {
          info.py_module->perfcounter->set(info.py_module->l_pym_cpu_usage,
                                            static_cast<uint64_t>(r.cpu_pct));
        }
        // 仅为登记过非零线程号的模块处理 serve 结果。
        if (info.serve_thread_id) {
          // serve 读取失败只停采这一侧，保留 Finisher 记录和已发布的旧值。
          if (!r.serve_ok) {
            info.serve_thread_id = 0;
          } else {
            // 成功时同时推进 serve 的两项累计读数和时间基线。
            info.last_serve_snapshot.utime = r.new_serve_utime;
            info.last_serve_snapshot.stime = r.new_serve_stime;
            info.last_serve_snapshot.timestamp = r.new_serve_ts;
            // 向独立的 serve 指标写入去掉小数部分的百分比。
            if (info.py_module && info.py_module->perfcounter) {
              info.py_module->perfcounter->set(info.py_module->l_pym_serve_cpu_usage,
                                               static_cast<uint64_t>(r.serve_cpu_pct));
            }
          }
        }
      }
    }

    // 释放登记锁后再休眠，实际采样间隔还包括遍历和读取耗时。
    std::this_thread::sleep_for(monitoring_interval);
  }
}

// 根据锁内复制的旧值计算本轮用量，交由主循环统一回写。
ThreadMonitor::ThreadResult ThreadMonitor::process_thread_stats(const ThreadEntry& e) {
  ThreadResult r;
  // 先保留记录键，读取失败时也能定位需要移除的条目。
  r.tid = e.tid;
  long long utime, stime;
  // 用单调时钟标记读取起点，避免系统时间校正改变采样跨度。
  r.new_ts = ceph::mono_clock::now();
  // 先读决定整组是否保留的 Finisher 线程。
  r.main_ok = read_thread_stat(e.tid, utime, stime);
  // 主线程统计不可用时直接带回失败标志，不再读取 serve。
  if (!r.main_ok) {
    dout(20) << "Thread '" << e.name << "' (TID: " << e.tid << ") may have exited." << dendl;
    return r;
  }
  // 按两次采样时刻的实际间距换算为秒，保留不足一秒的部分。
  double elapsed = std::chrono::duration_cast<std::chrono::duration<double>>(
                     r.new_ts - e.last_snapshot.timestamp).count();
  // 分别扣除上次累计的用户态和内核态滴答，再按本轮时间归一化。
  r.cpu_pct = calculate_cpu_percentage(utime - e.last_snapshot.utime,
                                        stime - e.last_snapshot.stime, elapsed);
  // 先保存 Finisher 读数，后面读取 serve 会复用同一对局部变量。
  r.new_utime = utime;
  r.new_stime = stime;
  dout(20) << "Module '" << e.name << "' (TID: " << e.tid << "): "
           << "CPU: " << std::fixed << std::setprecision(2) << r.cpu_pct << "%" << dendl;

  // 零线程号表示只采集 Finisher，此时无需访问第二个线程文件。
  if (!e.serve_tid) {
    return r;
  }
  // 单独记下 serve 的采样起点，避免沿用 Finisher 的时间基线。
  r.new_serve_ts = ceph::mono_clock::now();
  // 将第二次读取的成败单独返回，避免覆盖已成功的 Finisher 结果。
  r.serve_ok = read_thread_stat(e.serve_tid, utime, stime);
  // 保留前半轮结果，让回写方只清除 serve 线程号。
  if (!r.serve_ok) {
    dout(20) << "Serve thread (TID: " << e.serve_tid << ") may have exited." << dendl;
    return r;
  }
  // 用 serve 自己的前后时间戳计算经过的秒数。
  double serve_elapsed = std::chrono::duration_cast<std::chrono::duration<double>>(
                           r.new_serve_ts - e.last_serve_snapshot.timestamp).count();
  // 只扣除 serve 上次累计值，避免混入同模块其他线程的用时。
  r.serve_cpu_pct = calculate_cpu_percentage(utime - e.last_serve_snapshot.utime,
                                              stime - e.last_serve_snapshot.stime, serve_elapsed);
  // 带回累计读数，下一轮以它们为起点。
  r.new_serve_utime = utime;
  r.new_serve_stime = stime;
  dout(20) << "Serve thread (TID: " << e.serve_tid << "): "
           << "CPU: " << std::fixed << std::setprecision(2) << r.serve_cpu_pct << "%" << dendl;
  return r;
}

// 按 Linux 线程号定位本进程的任务统计，读取用户态和内核态 CPU 时间。
bool ThreadMonitor::read_thread_stat(pid_t tid, long long& utime, long long& stime) {
  std::string stat_path = "/proc/self/task/" + std::to_string(tid) + "/stat";
  std::ifstream stat_file(stat_path);
  // 复制线程号后目标可能已经退出，打开失败统一报告给回写阶段。
  if (!stat_file.is_open()) {
    dout(20) << __func__ << "Could not open " << stat_path << dendl;
    return false;
  }
  std::string line;
  // 读取整行后再定位名称边界，避免名称里的空格改变后续列号。
  std::getline(stat_file, line);
  size_t start = line.find('(');
  // 取最后一个右括号，以容纳线程名称内部的括号。
  size_t end = line.rfind(')');
  // 缺少任一括号时无法按名称后的相对位置定位时间字段。
  if (start == std::string::npos || end == std::string::npos) {
    dout(20) << __func__ << "Malformed stat file for TID " << tid << dendl;
    return false;
  }

  // 从线程状态字段开始分列，此处假定右括号后紧跟空格。
  std::string remainder = line.substr(end + 2); // +2 to skip ") "
  std::stringstream ss(remainder);
  std::string val;

  // skip 11 fields before utime/stime: 
  // state ppid pgrp session tty_nr tpgid flags minflt cminflt majflt cmajflt
  // 跳过第 3 至 13 列，下一对字段才是该线程自身的 CPU 滴答。
  for (int i = 0; i < 11; ++i) {
    ss >> val;
  }
  // 按用户态、内核态顺序提取，返回前未再检查数值提取是否成功。
  ss >> utime >> stime;
  return true;
}

// 读取 mgr 进程共享的常驻集大小，输出单位仍为页。
bool ThreadMonitor::read_process_statm(long long& rss_pages) {
  std::string statm_path = "/proc/self/statm";
  std::ifstream statm_file(statm_path);

  // 打开失败由外层循环延后重试，不据此删除任何线程。
  if (!statm_file.is_open()) {
    dout(20) << __func__ << "Could not open " << statm_path << dendl;
    return false;
  }

  // 跳过虚拟地址空间页数，取第二列常驻页数，此处未检查流的提取状态。
  long long vsize_pages;
  statm_file >> vsize_pages >> rss_pages;
  return true;
}

// 以单个逻辑处理器为基准，把采样窗口内的 CPU 时间换算为百分比。
double ThreadMonitor::calculate_cpu_percentage(long long utime_diff, long long stime_diff, 
                                              double elapsed_seconds) {
  // 时间窗口非正时没有有效分母，按零使用率返回。
  if (elapsed_seconds <= 0) {
    return 0.0;
  }
  // 合并用户态与内核态在此窗口内消耗的滴答数。
  long long total_jiffies = utime_diff + stime_diff;
  // 分母为单核在这段时间内的总滴答数，结果乘百后不做上限裁剪。
  return (static_cast<double>(total_jiffies) / (m_clock_ticks_per_sec * elapsed_seconds)) * 100.0;
}
