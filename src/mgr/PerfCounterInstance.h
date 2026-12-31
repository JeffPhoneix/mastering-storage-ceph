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

#ifndef PERF_COUNTER_INSTANCE_H_
#define PERF_COUNTER_INSTANCE_H_

#include <cstdint>

#include <boost/circular_buffer.hpp>

#include "common/perf_counters.h" // for enum perfcounter_type_d
#include "include/utime.h"

// 为单个守护进程的一条计数器路径保留最近二十个样本。
// An instance of a performance counter type, within
// a particular daemon.
class PerfCounterInstance
{
  // 普通计数器每次上报只占一个数值槽。
  class DataPoint
  {
    public:
    // 使用管理器处理整份报告时取得的时间。
    utime_t t;
    // 原样保留上报值，单位由该路径的计数器类型决定。
    uint64_t v;
    // 将同一批次的时间与解码出的数值绑定。
    DataPoint(utime_t t_, uint64_t v_)
      : t(t_), v(v_)
    {}
  };

  // 长期平均值保留总和和计数，读取方可自行选择计算区间。
  class AvgDataPoint
  {
    public:
    // 与同一报告内普通样本共用接收时间。
    utime_t t;
    // 累计总和沿用上报单位，此处不做除法。
    uint64_t s;
    // 保存报告中的第一个平均计数，计算均值前需判断是否为零。
    uint64_t c;
    // 同时保存总和与对应样本数，避免分开取值。
    AvgDataPoint(utime_t t_, uint64_t s_, uint64_t c_)
      : t(t_), s(s_), c(c_)
    {}
  };

  // 普通类型使用此环形缓冲，满后淘汰最早插入的样本。
  boost::circular_buffer<DataPoint> buffer;
  // 仅长期平均类型为这条历史分配容量。
  boost::circular_buffer<AvgDataPoint> avg_buffer;

  public:
  // 借用普通样本序列，调用方须防止读取期间实例被清除或改写。
  const boost::circular_buffer<DataPoint> & get_data() const
  {
    return buffer;
  }
  // 只在普通缓冲已有样本时取尾项，返回引用随缓冲更新可能失效。
  const DataPoint& get_latest_data() const
  {
    return buffer.back();
  }
  // 按插入顺序借用长期平均样本，读取不会清空历史。
  const boost::circular_buffer<AvgDataPoint> & get_data_avg() const
  {
    return avg_buffer;
  }
  // 调用方须确认长期平均缓冲非空，尾项同时提供总和与计数。
  const AvgDataPoint& get_latest_data_avg() const
  {
    return avg_buffer.back();
  }
  // 为普通类型记录一个带时间的原始值。
  void push(utime_t t, uint64_t const &v);
  // 为长期平均类型记录同一次上报的两个累积量。
  void push_avg(utime_t t, uint64_t const &s, uint64_t const &c);

  // 依据类型位为两种样本格式中的一种预留空间。
  PerfCounterInstance(enum perfcounter_type_d type)
  {
    // 长期平均标志可与其他类型位共存，因此按位检查。
    if (type & PERFCOUNTER_LONGRUNAVG)
      // 容量按上报次数计，实际覆盖时长取决于上报周期。
      avg_buffer = boost::circular_buffer<AvgDataPoint>(20);
    else
      // 普通类型只保留时间和值，另一缓冲维持零容量。
      buffer = boost::circular_buffer<DataPoint>(20);
  };
};

#endif
