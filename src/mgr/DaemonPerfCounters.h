// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef DAEMON_PERF_COUNTERS_H_
#define DAEMON_PERF_COUNTERS_H_

#include <map>
#include <string>

namespace ceph {
  class Formatter;
}

class MMgrReport;
class PerfCounterType;
class PerfCounterInstance;

// 用完整计数器路径查找解码所需的类型标志及单位等元数据。
typedef std::map<std::string, PerfCounterType> PerfCounterTypes;

// Performance counters for one daemon
// 每个 DaemonState 持有一组样本，连接会话另行维护本次传输的路径集合。
class DaemonPerfCounters
{
  public:
  // The record of perf stat types, shared between daemons
  // 借用共享类型表，清除某个守护进程的样本时保留路径定义。
  PerfCounterTypes &types;

  // 绑定外部类型表，首次收到路径的数值后才创建实例。
  explicit DaemonPerfCounters(PerfCounterTypes &types_);
  // 随守护进程状态释放样本，共享表仍由外部持有。
  ~DaemonPerfCounters() noexcept;

  // 保存该守护进程各计数器最近的样本，供模块按路径查询。
  std::map<std::string, PerfCounterInstance> instances;

  // 调用方持有守护进程锁，按报告所属连接的声明顺序解包。
  void update(const MMgrReport& report);

  // 打开已有守护进程的新会话时清除历史样本，不撤销连接声明。
  void clear();
};

#endif
