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

#include "PerfCounterInstance.h"

// 追加普通样本，时间由解析整份报告的调用方提供。
void PerfCounterInstance::push(utime_t t, uint64_t const &v)
{
  // 环形缓冲满时覆盖最旧项，不改变上报值的单位。
  buffer.push_back({t, v});
}

// 保存一次长期平均计数器上报的原始累计量。
void PerfCounterInstance::push_avg(utime_t t, uint64_t const &s,
                                   uint64_t const &c)
{
  // 将时间、总和和计数作为一项淘汰，零计数也能原样保存。
  avg_buffer.push_back({t, s, c});
}
