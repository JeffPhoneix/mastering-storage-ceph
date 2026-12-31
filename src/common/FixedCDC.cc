// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma

#include "FixedCDC.h"

// 只从总长度推导区间，无需访问各段内容。
void FixedCDC::calc_chunks(
  const bufferlist& bl,
  std::vector<std::pair<uint64_t, uint64_t>> *chunks) const
{
  // 以整条缓冲链的字节数限定最后一个区间。
  size_t len = bl.length();
  // 空对象不产生零长度块。
  if (!len) {
    return;
  }
  // 每次跨过一个完整步长，直到起点到达或超过末尾。
  for (size_t pos = 0; pos < len; pos += chunk_size) {
    // 剩余字节不足一块时截短长度，供后续 substr_of 直接使用。
    chunks->push_back(std::pair<uint64_t,uint64_t>(pos, std::min(chunk_size,
								 len - pos)));
  }
}
