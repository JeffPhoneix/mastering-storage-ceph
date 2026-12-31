// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "CDC.h"

// Based on this paper:
//   https://www.usenix.org/system/files/conference/atc16/atc16-paper-xia.pdf
//
// Changes:
//   - window size fixed at 64 bytes (to match our word size)
//   - use XOR instead of +
//   - match mask instead of 0
//   - use target mask when close to target size (instead of
//     small/large mask).  The idea here is to try to use a consistent (target)
//     mask for most cut points if we can, and only resort to small/large mask
//     when we are (very) small or (very) large.

// Note about the target_bits: The goal is an average chunk size of 1
// << target_bits.  However, in reality the average is ~1.25x that
// because of the hard mininum chunk size.

// 用滚动指纹选择切点，输出位置仍按整条缓冲链计数。
class FastCDC : public CDC {
private:
  // 目标长度指数同时决定中间区间需要匹配的位数。
  int target_bits;  ///< target chunk size bits (1 << target_bits)
  // 非尾块到达这个指数对应的长度后才开始检查切点。
  int min_bits;     ///< hard minimum chunk size bits (1 << min_bits)
  // 到达上限即截断，即使指纹始终未命中。
  int max_bits;     ///< hard maximum chunk size bits (1 << max_bits)

  // 接近目标长度时按基准位数检查指纹。
  uint64_t target_mask;  ///< maskA in the paper (target_bits set)
  // 短块要求更多位置为一，减少过早切分。
  uint64_t small_mask;   ///< maskS in the paper (more bits set)
  // 长块放宽匹配条件，增加到达硬上限前切分的机会。
  uint64_t large_mask;   ///< maskL in the paper (fewer bits set)

  /// lookup table with pseudorandom values for each byte
  // 按无符号字节索引固定序列中的混合值，跨缓冲段沿用同一张表。
  uint64_t table[256];

  /// window size in bytes
  // 每输入一个字节左移一位，经过 64 字节后旧指纹的位全部移出。
  const size_t window = sizeof(uint64_t)*8; // bits in uint64_t

  // 重建长度限制、字节表和三档掩码，窗口参数为零时取默认跨度。
  void _setup(int target, int window_bits);

public:
  // 默认目标为 256 KiB，构造时一次备齐扫描参数。
  FastCDC(int target = 18, int window_bits = 0) {
    _setup(target, window_bits);
  };

  // 重设时会改写扫描所读的表和掩码，调用方需与分块操作串行执行。
  void set_target_bits(int target, int window_bits) override {
    _setup(target, window_bits);
  }

  // 扫描时只借用缓冲段，并把各块的字节范围追加到结果向量。
  void calc_chunks(
    const bufferlist& bl,
    std::vector<std::pair<uint64_t, uint64_t>> *chunks) const override;
};
