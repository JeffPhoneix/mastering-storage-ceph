// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/histogram.h"
#include "common/Formatter.h"

// -- pow2_hist_t --
void pow2_hist_t::dump(ceph::Formatter *f) const
{
  f->open_array_section("histogram");
  for (std::vector<int32_t>::const_iterator p = h.begin(); p != h.end(); ++p)
    f->dump_int("count", *p);
  f->close_section();
  f->dump_int("upper_bound", upper_bound());
}

// 只持久化各桶计数，查询时再计算累计位置。
void pow2_hist_t::encode(ceph::buffer::list& bl) const
{
  // 当前版本和最低兼容版本均为一。
  ENCODE_START(1, 1, bl);
  // 按下标顺序写出向量，内部的零桶也占一个位置。
  encode(h, bl);
  // 回填本段长度，供解码端判断边界。
  ENCODE_FINISH(bl);
}

// 从外层缓冲链中消费一段直方图记录。
void pow2_hist_t::decode(ceph::buffer::list::const_iterator& p)
{
  // 检查版本和记录边界后再读取向量。
  DECODE_START(1, p);
  // 直接恢复编码中的桶数，不在读入时裁掉尾零。
  decode(h, p);
  // 按记录长度越过未读取的兼容扩展。
  DECODE_FINISH(p);
}

std::list<pow2_hist_t> pow2_hist_t::generate_test_instances()
{
  std::list<pow2_hist_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().h.push_back(1);
  ls.back().h.push_back(3);
  ls.back().h.push_back(0);
  ls.back().h.push_back(2);
  return ls;
}

// 缓存代理定期降低旧热度样本的权重。
void pow2_hist_t::decay(int bits)
{
  // 每桶单独右移，非负奇数计数的余数不会传入相邻桶。
  for (std::vector<int32_t>::iterator p = h.begin(); p != h.end(); ++p) {
    *p >>= bits;
  }
  // 最高桶可能已经归零，重新收缩到仍有贡献的范围。
  _contract();
}
