// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "DecayCounter.h"
#include "Formatter.h"
#include "StackStringStream.h"

#include "include/encoding.h"

// 写出发送时刻的计数快照，接收方无需解释发送方的单调时钟。
void DecayCounter::encode(ceph::buffer::list& bl) const
{
  // 先结算旧值，避免把尚未扣除的时间一起带到接收端。
  decay();
  // 写入版本五及兼容版本四的结构头。
  ENCODE_START(5, 4, bl);
  // 正文只保存合并后的数值，结束时回填结构长度。
  encode(val, bl);
  ENCODE_FINISH(bl);
}

// 按历史版本消费字段，并把各版本的计数恢复为单一数值。
void DecayCounter::decode(ceph::buffer::list::const_iterator &p)
{
  // 兼容版本四以前缺少新式兼容信息和长度的布局。
  DECODE_START_LEGACY_COMPAT_LEN(5, 4, 4, p);
  // 版本一在计数前多一个浮点字段，只消费字节以对齐后续读取。
  if (struct_v < 2) {
    double k = 0.0;
    decode(k, p);
  }
  // 版本一和二还要跳过一个旧字段，版本一会依次进入两个分支。
  if (struct_v < 3) {
    double k = 0.0;
    decode(k, p);
  }
  // 不同版本共有的计数值从当前位置读出。
  decode(val, p);
  // 旧格式单独编码尚待合并的增量和速度。
  if (struct_v < 5) {
    double delta, _;
    decode(delta, p);
    // 把增量并回基值，避免升级后漏计。
    val += delta;
    // 读过已废弃的速度字段，保持迭代器位置正确。
    decode(_, p); /* velocity */
  }
  // 以本地解码时刻重新计时，不补扣传输途中经过的时间。
  last_decay = clock::now();
  // 按结构边界结束解码，留给外层读取后续字段。
  DECODE_FINISH(p);
}

void DecayCounter::dump(ceph::Formatter *f) const
{
  decay();
  f->dump_float("value", val);
  f->dump_float("halflife", rate.get_halflife());
}

std::list<DecayCounter> DecayCounter::generate_test_instances()
{
  std::list<DecayCounter>ls;

  DecayCounter counter;
  counter.val = 3.0;
  ls.push_back(std::move(counter));
  counter = DecayCounter();
  ls.push_back(std::move(counter));
  return ls;
}

// 一次取时同时确定本轮衰减间隔和下轮起点。
void DecayCounter::decay(double delta) const
{
  // 使用粗粒度单调时钟，避免按墙上时间的调整计算热度。
  auto now = clock::now();

  // calculate new value.  The clock is coarse, so hits in quick succession
  // land on the tick of the last one: then nothing has decayed, and since
  // exp(0) is exactly 1 the result is the same without calling it.
  double newval;
  // 同一刻度内历史值不变，只需叠加本次增量。
  if (now == last_decay) {
    newval = val + delta;
  } else {
    // 将两次更新之间的时长换成浮点秒，与速率单位一致。
    double el = std::chrono::duration<double>(now - last_decay).count();
    // 仅历史计数乘衰减因子，新到的增量按全额计入。
    newval = val * exp(el * rate.k) + delta;
  }
  // 小于百分之一的结果统一清零，包括负调整产生的负数。
  if (newval < .01) {
    newval = 0.0;
  }

  // 同时保存新值和对应时间，后续只扣除尚未结算的间隔。
  val = newval;
  last_decay = now;
}

std::ostream& operator<<(std::ostream& out, const DecayCounter& d) {
  CachedStackStringStream css;
  css->precision(2);
  double val = d.get();
  *css << "[C " << std::scientific << val << "]";
  return out << css->strv();
}
