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

#ifndef CEPH_COMMON_PERF_HISTOGRAM_H
#define CEPH_COMMON_PERF_HISTOGRAM_H

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

#include "common/Formatter.h"
#include "include/ceph_assert.h"

// 各维共用分桶和区间计算规则，保证读者可从轴配置解释样本位置。
class PerfHistogramCommon {
public:
  // 刻度决定量化后各桶上界的增长方式。
  enum scale_type_d : uint8_t {
    // 线性刻度的中间桶各占一个量化单位。
    SCALE_LINEAR = 1,
    // 对数刻度的正向边界依次为一、二、四个量化单位。
    SCALE_LOG2 = 2,
  };

  // 一条轴的配置同时用于写入定位和读取区间。
  struct axis_config_d {
    // 轴名按指针借用，输出时仍须有效。
    const char *m_name = nullptr;
    // 默认按等宽区间划分。
    scale_type_d m_scale_type = SCALE_LINEAR;
    // 低于此值的样本落到零号桶。
    int64_t m_min = 0;
    // 量化步长与输入同单位，构造直方图时必须为正。
    int64_t m_quant_size = 0;
    // 桶总数包含首尾两个边界位置，只有一个桶时接收所有值。
    int32_t m_buckets = 0;
    // 默认配置只是占位，零桶和零步长不能直接用于采样。
    axis_config_d() = default;
    // 一次指定名称、刻度、起点、步长和总桶数。
    axis_config_d(const char* name,
		  scale_type_d scale_type,
		  int64_t min,
		  int64_t quant_size,
		  int32_t buckets)
      : m_name(name),
	m_scale_type(scale_type),
	m_min(min),
	m_quant_size(quant_size),
	m_buckets(buckets)
    {}
  };

protected:
  // 输出单轴配置和按桶号排列的范围。
  /// Dump configuration of one axis to a formatter
  static void dump_formatted_axis(ceph::Formatter *f, const axis_config_d &ac);

  // 将原始测量值转换为该轴内的有效桶号。
  /// Quantize given value and convert to bucket number on given axis
  static int64_t get_bucket_for_axis(int64_t value, const axis_config_d &ac);

  // 用闭区间描述各桶覆盖的整数值。
  /// Calculate inclusive ranges of axis values for each bucket on that axis
  static std::vector<std::pair<int64_t, int64_t>> get_axis_bucket_ranges(
      const axis_config_d &ac);
};

// 一个样本在每条轴上各选一桶，最终只增加一个组合位置的计数。
/// PerfHistogram does trace a histogram of input values. It's an extended
/// version of a standard histogram which does trace characteristics of a single
/// one value only. In this implementation, values can be traced in multiple
/// dimensions - i.e. we can create a histogram of input request size (first
/// dimension) and processing latency (second dimension). Creating standard
/// histogram out of such multidimensional one is trivial and requires summing
/// values across dimensions we're not interested in.
template <int DIM = 2>
class PerfHistogram : public PerfHistogramCommon {
public:
  // 构造时按传入顺序固定各轴，后续样本必须沿用这一顺序。
  /// Initialize new histogram object
  PerfHistogram(std::initializer_list<axis_config_d> axes_config) {
    // 轴数与模板维数不符会使递归索引失去对应配置。
    ceph_assert(axes_config.size() == DIM &&
		"Invalid number of axis configuration objects");

    int i = 0;
    // 逐轴检查后再分配整个组合空间。
    for (const auto &ac : axes_config) {
      // 至少保留一个接收样本的桶，并排除除零和负步长。
      ceph_assertf(ac.m_buckets > 0, "Must have at least one bucket on axis");
      ceph_assertf(ac.m_quant_size > 0,
             "Quantization unit must be non-zero positive integer value");

      // 按位置复制配置，首轴对应调用时的第一个坐标。
      m_axes_config[i++] = ac;
    }

    // 一次分配各轴桶数乘积个原子计数，并全部置零。
    m_rawData.reset(new std::atomic<uint64_t>[get_raw_size()] {});
  }

  /// Copy from other histogram object
  // 复制时独立分配桶数组，逐桶读取得到的值可能来自不同时刻。
  PerfHistogram(const PerfHistogram &other)
      : m_axes_config(other.m_axes_config) {
    int64_t size = get_raw_size();
    m_rawData.reset(new std::atomic<uint64_t>[size] {});
    // 每个目标桶保存源桶的一次原子读数，两张表不共享可写存储。
    for (int64_t i = 0; i < size; i++) {
      m_rawData[i] = other.m_rawData[i].load();
    }
  }

  /// Set all histogram values to 0
  // 逐桶清零，不会冻结并发采样或一次性切换整张表。
  void reset() {
    auto size = get_raw_size();
    // 从最后一个有效下标倒序覆盖到零号桶。
    for (auto i = size; --i >= 0;) {
      m_rawData[i] = 0;
    }
  }

  /// Increase counter for given axis values by one
  // 接收原始测量值，先分桶再累加。
  template <typename... T>
  void inc(T... axis) {
    // 各轴分别量化后合成唯一的一维位置。
    auto index = get_raw_index_for_value(axis...);
    // 并发命中同一组合时用原子递增保留各次采样。
    m_rawData[index]++;
  }

  /// Increase counter for given axis buckets by one
  // 调用方已提供桶号时跳过量化，只做范围检查和展开。
  template <typename... T>
  void inc_bucket(T... bucket) {
    // 按坐标顺序求下标，再增加这一桶的计数。
    auto index = get_raw_index_for_bucket(bucket...);
    m_rawData[index]++;
  }

  /// Read value from given bucket
  // 直接按桶坐标读取一次原子计数。
  template <typename... T>
  uint64_t read_bucket(T... bucket) const {
    auto index = get_raw_index_for_bucket(bucket...);
    return m_rawData[index];
  }

  /// Dump data to a Formatter object
  // 先输出轴的解释信息，再按相同顺序输出嵌套计数。
  void dump_formatted(ceph::Formatter *f) const {
    // Dump axes configuration
    f->open_array_section("axes");
    // 每条轴的区间顺序与对应数组的下标一致。
    for (auto &ac : m_axes_config) {
      dump_formatted_axis(f, ac);
    }
    f->close_section();

    // Dump histogram values
    // 逐层展开全部桶组合，包括尚无样本的位置。
    dump_formatted_values(f);
  }

protected:
  // 独占连续的原子数组，随直方图销毁自动释放。
  /// Raw data stored as linear space, internal indexes are calculated on
  /// demand.
  std::unique_ptr<std::atomic<uint64_t>[]> m_rawData;

  // 维数编译时固定，每维桶数由运行时配置决定。
  /// Configuration of axes
  std::array<axis_config_d, DIM> m_axes_config;

  // 进入维度时打开数组，叶节点输出计数，退出时配对关闭。
  /// Dump histogram counters to a formatter
  void dump_formatted_values(ceph::Formatter *f) const {
    visit_values([f](int) { f->open_array_section("values"); },
                 [f](int64_t value) { f->dump_unsigned("value", value); },
                 [f](int) { f->close_section(); });
  }

  /// Get number of all histogram counters
  // 全部坐标组合的数量就是一维数组所需的元素数。
  int64_t get_raw_size() {
    int64_t ret = 1;
    // 逐轴乘入桶数，配置方须确保乘积可表示且可分配。
    for (const auto &ac : m_axes_config) {
      ret *= ac.m_buckets;
    }
    return ret;
  }

  /// Calculate m_rawData index from axis values
  // 要求每轴恰有一个测量值，从零偏移开始递归量化。
  template <typename... T>
  int64_t get_raw_index_for_value(T... axes) const {
    static_assert(sizeof...(T) == DIM, "Incorrect number of arguments");
    // 把单轴分桶函数交给通用下标计算过程。
    return get_raw_index_internal<0>(get_bucket_for_axis, 0, axes...);
  }

  /// Calculate m_rawData index from axis bucket numbers
  // 已量化坐标也必须与维数一一对应。
  template <typename... T>
  int64_t get_raw_index_for_bucket(T... buckets) const {
    static_assert(sizeof...(T) == DIM, "Incorrect number of arguments");
    // 逐维检查桶号，负值和达到桶数的下标都会触发断言。
    return get_raw_index_internal<0>(
        [](int64_t bucket, const axis_config_d &ac) {
          ceph_assertf(bucket >= 0, "Bucket index can not be negative");
          ceph_assertf(bucket < ac.m_buckets, "Bucket index too large");
          return bucket;
        },
        0, buckets...);
  }

  // 每深入一维就把已有前缀乘以该轴桶数，再加当前桶号。
  template <int level = 0, typename F, typename... T>
  int64_t get_raw_index_internal(F bucket_evaluator, int64_t startIndex,
                                 int64_t value, T... tail) const {
    // 已处理维数加剩余参数数目必须恰好覆盖全部轴。
    static_assert(level + 1 + sizeof...(T) == DIM,
                  "Internal consistency check");
    // 按照当前层选择配置，再由传入策略量化或检查坐标。
    auto &ac = m_axes_config[level];
    auto bucket = bucket_evaluator(value, ac);
    // 二维时最终偏移为横轴桶号乘纵轴桶数再加纵轴桶号。
    return get_raw_index_internal<level + 1>(
        bucket_evaluator, ac.m_buckets * startIndex + bucket, tail...);
  }

  // 用尽坐标后返回累积偏移，此时必须恰好处理完所有轴。
  template <int level, typename F>
  int64_t get_raw_index_internal(F, int64_t startIndex) const {
    static_assert(level == DIM, "Internal consistency check");
    return startIndex;
  }

  // 按与写入相同的下标顺序递归遍历，最后一维变化最快。
  /// Visit all histogram counters, call onDimensionEnter / onDimensionLeave
  /// when starting / finishing traversal
  /// on given axis, call onValue when dumping raw histogram counter value.
  template <typename FDE, typename FV, typename FDL>
  void visit_values(FDE onDimensionEnter, FV onValue, FDL onDimensionLeave,
                    int level = 0, int startIndex = 0) const {
    // 到达叶子时只读取一个原子值，随后返回上层。
    if (level == DIM) {
      onValue(m_rawData[startIndex]);
      return;
    }

    // 先通知访问者进入本维，为各子坐标准备外层容器。
    onDimensionEnter(level);
    auto &ac = m_axes_config[level];
    // 把前缀下标换成这一维第一个桶的位置。
    startIndex *= ac.m_buckets;
    // 每轮固定本轴一个桶，递归枚举剩余轴的所有组合。
    for (int32_t i = 0; i < ac.m_buckets; ++i, ++startIndex) {
      visit_values(onDimensionEnter, onValue, onDimensionLeave, level + 1,
                   startIndex);
    }
    // 兄弟桶全部访问完毕后结束本层容器。
    onDimensionLeave(level);
  }
};

#endif
