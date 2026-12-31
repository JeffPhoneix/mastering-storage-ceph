// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 OVH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/perf_histogram.h"

#include <limits>

// 导出单轴的刻度与区间，让消费者按桶号解释计数。
void PerfHistogramCommon::dump_formatted_axis(
    ceph::Formatter *f, const PerfHistogramCommon::axis_config_d &ac) {
  f->open_object_section("axis");

  // Dump axis configuration
  f->dump_string("name", ac.m_name);
  f->dump_int("min", ac.m_min);
  f->dump_int("quant_size", ac.m_quant_size);
  f->dump_int("buckets", ac.m_buckets);
  // 把内部刻度枚举映射到输出中的线性或对数标记。
  switch (ac.m_scale_type) {
    case SCALE_LINEAR:
      f->dump_string("scale_type", "linear");
      break;
    case SCALE_LOG2:
      f->dump_string("scale_type", "log2");
      break;
    default:
      // 未知刻度无法解释桶边界，直接中止。
      ceph_abort_msg("Invalid scale type");
  }

  {
    // Dump concrete ranges for axis buckets
    f->open_array_section("ranges");
    // 用与写入相同的量化规则反算每个桶的闭区间。
    auto ranges = get_axis_bucket_ranges(ac);
    // 依桶号顺序输出，便于与值数组逐项对齐。
    for (int i = 0; i < ac.m_buckets; ++i) {
      f->open_object_section("bucket");
      // 首桶向下覆盖所有更小的值，因此省略下界。
      if (i > 0) {
        f->dump_int("min", ranges[i].first);
      }
      // 末桶接收越过上界的值，单桶情形两端都省略。
      if (i < ac.m_buckets - 1) {
        f->dump_int("max", ranges[i].second);
      }
      f->close_section();
    }
    f->close_section();
  }

  f->close_section();
}

// 计算第 i 个正向边界距起点多少个量化单位。
int64_t get_quants(int64_t i, PerfHistogramCommon::scale_type_d st) {
  switch (st) {
    // 线性刻度每过一个桶增加一个单位。
    case PerfHistogramCommon::SCALE_LINEAR:
      return i;
    // 对数边界从一开始倍增，调用处的 i 从一开始。
    case PerfHistogramCommon::SCALE_LOG2:
      return int64_t(1) << (i - 1);
  }
  // 无法识别刻度时不能给出有效边界。
  ceph_abort_msg("Invalid scale type");
}

// 把单个原始坐标归到有效桶号，超出范围时落到边缘桶。
int64_t PerfHistogramCommon::get_bucket_for_axis(
    int64_t value, const PerfHistogramCommon::axis_config_d &ac) {
  // 先分流小于起点的值，后续只对非负偏移做整除。
  if (value < ac.m_min) {
    return 0;
  }

  // 减去起点再除以步长，得到经过的完整量化单位数。
  value -= ac.m_min;
  value /= ac.m_quant_size;

  switch (ac.m_scale_type) {
    case SCALE_LINEAR:
      // 线性桶为零号桶让出一位，过大的下标截到末桶。
      return std::min<int64_t>(value + 1, ac.m_buckets - 1);

    case SCALE_LOG2:
      // 从一号桶开始查找第一个严格大于量化值的上界。
      for (int64_t i = 1; i < ac.m_buckets; ++i) {
        // 恰好等于边界时继续搜索，归入右侧区间。
        if (value < get_quants(i, SCALE_LOG2)) {
          return i;
        }
      }
      // 超过全部边界或仅配置一个桶时仍返回末桶。
      return ac.m_buckets - 1;
  }
  // 未知刻度不能推断样本位置。
  ceph_abort_msg("Invalid scale type");
}

// 从采样规则反推出每个桶可接收的整数闭区间。
std::vector<std::pair<int64_t, int64_t>>
PerfHistogramCommon::get_axis_bucket_ranges(
    const PerfHistogramCommon::axis_config_d &ac) {
  std::vector<std::pair<int64_t, int64_t>> ret;
  // 每个桶对应一个上下界对，索引与计数数组一致。
  ret.resize(ac.m_buckets);

  // First bucket is for value < min
  // 第一个普通桶从配置起点开始。
  int64_t min = ac.m_min;
  // 只计算中间桶，首尾的开放边界留到最后补齐。
  for (int64_t i = 1; i < ac.m_buckets - 1; i++) {
    // 按刻度求量化单位数，再换回样本的原始单位。
    int64_t max_exclusive =
        ac.m_min + get_quants(i, ac.m_scale_type) * ac.m_quant_size;

    // Dump bucket range
    // 上界减一后才是本桶能容纳的最后一个整数。
    ret[i].first = min;
    ret[i].second = max_exclusive - 1;

    // Shift min to next bucket
    // 下一桶从本桶排除的第一个值起步，区间连续且不重叠。
    min = max_exclusive;
  }

  // Fill up first and last element, note that in case m_buckets == 1
  // those will point to the same element, the order is important here
  // 首桶截止到起点之前，末桶从剩余区间的起点开始。
  ret.front().second = ac.m_min - 1;
  ret.back().first = min;

  // 用整数极值覆盖两端，只有一个桶时两次赋值落在同一对上。
  ret.front().first = std::numeric_limits<int64_t>::min();
  ret.back().second = std::numeric_limits<int64_t>::max();
  return ret;
}
