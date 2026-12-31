// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "CDC.h"

// 按逻辑字节位置等距分块，缓冲段边界不影响结果。
class FixedCDC : public CDC {
private:
  // 除末块外每块占用的字节数，也是推进起点的步长。
  size_t chunk_size;

public:
  // 默认指数 18 对应每块 256 KiB。
  FixedCDC(int target = 18, int window_bits = 0) {
    // 复用运行期设置入口计算初始步长。
    set_target_bits(target, window_bits);
  };

  // 固定长度不使用窗口，调用方须传入有效的移位位数。
  void set_target_bits(int target, int window_bits) override {
    chunk_size = 1ul << target;
  }
  // 按起点升序追加区间，末块允许短于步长。
  void calc_chunks(
    const bufferlist& bl,
    std::vector<std::pair<uint64_t, uint64_t>> *chunks) const override;
};
