// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 * Copyright 2013 Inktank
 */

#ifndef CEPH_HISTOGRAM_H
#define CEPH_HISTOGRAM_H

#include <list>
#include "include/encoding.h"
#include "include/intarith.h"

namespace ceph {
  class Formatter;
}

/**
 * power of 2 histogram
 */
// 缓存代理按对象热度的有效位数聚合样本，桶内不再区分精确热度。
struct pow2_hist_t { //
  /**
   * histogram
   *
   * bin size is 2^index
   * value is count of elements that are <= the current bin but > the previous bin.
   */
  // 下标零只收零值，正下标 n 对应从 2 的 n−1 次方到 2 的 n 次方减一。
  std::vector<int32_t> h;

private:
  /// expand to at least another's size
  // 只补齐缺失的桶，合并较短的直方图时保留已有高位计数。
  void _expand_to(unsigned s) {
    if (s > h.size())
      // 新增的中间桶也要从零计数，不能跳过未采样的区间。
      h.resize(s, 0);
  }
  /// drop useless trailing 0's
  // 从尾部寻找最后一个有计数的桶，保留内部空桶的下标。
  void _contract() {
    unsigned p = h.size();
    // 先判长度再减一，允许所有计数同时归零。
    while (p > 0 && h[p-1] == 0)
      --p;
    // 缩短逻辑长度，不要求向分配器退还容量。
    h.resize(p);
  }

public:
  // 丢弃所有样本，下一次写入重新确定桶数。
  void clear() {
    h.clear();
  }
  // 这里只检查桶数组长度，不遍历验证计数。
  bool empty() const {
    return h.empty();
  }
  // 按非负桶号覆盖计数，调用方已经完成分桶。
  void set_bin(int bin, int32_t count) {
    // 桶号从零起算，所需长度比目标下标多一。
    _expand_to(bin + 1);
    h[bin] = count;
    // 覆盖为零可能使最高几个桶一起失效。
    _contract();
  }

  // 记录一次采样，缓存代理在查询当前位置之前调用。
  void add(int32_t v) {
    // 例如 4 和 7 的有效位数都是三，二者累加到同一桶。
    int bin = cbits(v);
    // 首次遇到更高热度时才扩展数组。
    _expand_to(bin + 1);
    h[bin]++;
    // 计数调整后统一去掉末尾的零桶。
    _contract();
  }

  // 比较完整桶序列，尾部多出的零也会影响相等判断。
  bool operator==(const pow2_hist_t &r) const {
    return h == r.h;
  }

  /// get a value's position in the histogram.
  ///
  /// positions are represented as values in the range [0..1000000]
  /// (millionths on the unit interval).
  ///
  /// @param v [in] value (non-negative)
  /// @param lower [out] pointer to lower-bound (0..1000000)
  /// @param upper [out] pointer to the upper bound (0..1000000)
  // 以百万分比返回所在桶的累计区间，按频率解释时各桶计数应非负。
  int get_position_micro(int32_t v, uint64_t *lower, uint64_t *upper) {
    // 负值没有可查询的位置，两个输出都保持原值。
    if (v < 0)
      return -1;
    // 与采样使用同一映射，超出最高桶也无需扩容。
    unsigned bin = cbits(v);
    uint64_t lower_sum = 0, upper_sum = 0, total = 0;
    // 遍历全部桶，因为目标桶之后的样本仍计入分母。
    for (unsigned i=0; i<h.size(); ++i) {
      // 上界包含本桶全部样本，缓存代理用一百万减去上界后与淘汰力度比较。
      if (i <= bin)
	upper_sum += h[i];
      // 下界排除整个目标桶，无法从桶内恢复精确排名。
      if (i < bin)
	lower_sum += h[i];
      total += h[i];
    }
    // 总数为零时仍返回成功，调用方须自行预置两个输出。
    if (total > 0) {
      // 先放大再整除，两个端点各自向下取整。
      *lower = lower_sum * 1000000 / total;
      *upper = upper_sum * 1000000 / total;
    }
    return 0;
  }

  // 合并同一分桶规则下的样本，较短的一侧按零补齐。
  void add(const pow2_hist_t& o) {
    _expand_to(o.h.size());
    // 只遍历来源已有的桶，目的端更高的桶不受影响。
    for (unsigned p = 0; p < o.h.size(); ++p)
      h[p] += o.h[p];
    _contract();
  }
  // 按桶扣除贡献，调用者负责避免扣出负数。
  void sub(const pow2_hist_t& o) {
    _expand_to(o.h.size());
    // 来源超出原长度时也会相减，结果不会截断到零。
    for (unsigned p = 0; p < o.h.size(); ++p)
      h[p] -= o.h[p];
    _contract();
  }

  // 按桶数组长度计算二的幂，空数组返回一，调用方需注意移位宽度。
  int32_t upper_bound() const {
    return 1 << h.size();
  }

  /// decay histogram by N bits (default 1, for a halflife)
  // 每个桶独立右移指定位数，默认将历史权重减半。
  void decay(int bits = 1);

  void dump(ceph::Formatter *f) const;
  // 将桶数组追加到调用方的缓冲链。
  void encode(ceph::buffer::list &bl) const;
  // 从当前位置读回计数并推进迭代器。
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<pow2_hist_t> generate_test_instances();
};
// 让外层结构通过通用编解码入口调用成员函数。
WRITE_CLASS_ENCODER(pow2_hist_t)

#endif /* CEPH_HISTOGRAM_H */
