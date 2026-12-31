// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <iterator>
#include <random>

// 按权重不放回地排列候选项，调用方须提供等长、可交换且下标一一对应的候选区间和权重区间。
template <class RandomIt, class DistIt, class URBG>
void weighted_shuffle(RandomIt first, RandomIt last,
		      DistIt weight_first, DistIt weight_last,
		      URBG &&g)
{
  // 已经排定全部候选时，空区间上没有可供抽取的下标。
  // MonClient 传入非负整数权重，剩余权重全零时保留尾段当前顺序，候选仍可用于连接。
  if (first == last) {
    return;
  } else if (std::accumulate(weight_first, weight_last, 0) == 0) {
    return;
  } else {
    // 每轮只用尚未排定的权重构造分布，下标相对于本轮区间起点。
    std::discrete_distribution d{weight_first, weight_last};
    // 抽到零表示首项已经就位，仍需继续排列后面的候选。
    if (auto n = d(g); n > 0) {
      // 把抽中的监视器移到前面，MonClient 会按并行连接数取排列的前几项。
      std::iter_swap(first, std::next(first, n));
      // 同步交换权重，否则被换到尾段的候选会沿用已选项的权重。
      std::iter_swap(weight_first, std::next(weight_first, n));
    }
    // 两个起点一起越过已选项，下一轮沿用同一随机数引擎的当前状态。
    weighted_shuffle(++first, last, ++weight_first, weight_last, std::move(g));
  }
}
