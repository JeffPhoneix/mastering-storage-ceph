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

#ifndef CEPH_DECAYCOUNTER_H
#define CEPH_DECAYCOUNTER_H

#include "include/buffer.h"
#include "common/ceph_time.h"

#include <cmath>
#include <list>

namespace ceph { class Formatter; }

/**
 *
 * TODO: normalize value based on some function of half_life, 
 *  so that it can be interpreted as an approximation of a
 *  moving average of N seconds.  currently, changing half-life
 *  skews the scale of the value, even at steady state.  
 *
 */

// 把半衰期预先换算为按秒使用的指数系数，供计数器反复计算。
class DecayRate {
public:
  // 允许计数器直接读取系数，避免每次命中都重新取对数。
  friend class DecayCounter;

  // 默认系数为零，时间流逝不会降低计数。
  DecayRate() {}
  // 传入秒数时立即换算系数，允许从数值隐式构造。
  // cppcheck-suppress noExplicitConstructor
  DecayRate(double hl) { set_halflife(hl); }
  // 复制已经换算好的系数，不再反算半衰期。
  DecayRate(const DecayRate &dr) : k(dr.k) {}

  // 调用方应提供正的半衰期秒数，此处不检查零或负值。
  void set_halflife(double hl) {
    // 经过一个半衰期时，指数因子恰为二分之一。
    k = log(.5) / hl;
  }
  // 从系数反推秒数，默认零系数没有有限的半衰期。
  double get_halflife() const {
    return log(.5) / k;
  }

private:
  // 每秒的指数系数，正半衰期对应负值。
  double k = 0;             // k = ln(.5)/half_life
};

// 按需更新累计热度，读取当前值也会修改缓存，跨线程访问需外部同步。
class DecayCounter {
public:
  // 用粗粒度单调时间点记录最近一次更新。
  using time = ceph::coarse_mono_time;
  // 相邻命中可能落在同一时钟刻度。
  using clock = ceph::coarse_mono_clock;

  // 默认构造沿用零系数，适合先接收一个计数快照。
  DecayCounter() : DecayCounter(DecayRate()) {}
  // 从构造时刻开始计时，并在本地保存速率副本。
  explicit DecayCounter(const DecayRate &rate) : last_decay(clock::now()), rate(rate) {}

  // 追加当前值的版本化快照，不传输本机单调时间点。
  void encode(ceph::buffer::list& bl) const;
  // 从迭代器恢复数值，沿用接收对象已有的衰减率。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<DecayCounter> generate_test_instances();

  /**
   * reading
   */

  // 读取前先结算从上次更新到现在的衰减。
  double get() const {
    decay();
    return val;
  }

  // 直接取缓存值，不修改计数或时间基准。
  double get_last() const {
    return val;
  }
  
  // 返回缓存值对应的时间点，不推进时钟。
  time get_last_decay() const {
    return last_decay; 
  }

  /**
   * adjusting
   */

  // 先折减历史贡献再加本次权重，返回更新后的热度供上层判断。
  double hit(double v = 1.0) {
    decay(v);
    return val;
  }
  // 按同样规则加入调整量，调用方不需要返回值。
  void adjust(double v = 1.0) {
    decay(v);
  }

  // 只缩放已保存的值，未结算的时间仍留到下次更新。
  void scale(double f) {
    val *= f;
  }

  /**
   * decay etc.
   */

  // 把计数和时间基准一起重置，保留原衰减率。
  void reset() {
    last_decay = clock::now();
    val = 0;
  }

protected:
  // 按经过的秒数衰减旧值，再合并当前增量。
  void decay(double delta) const;
  // 读取和编码以零增量触发结算。
  void decay() const {decay(0.0);}

private:
  // 最近一次结算后的累计值，允许只读接口按当前时间刷新。
  mutable double val = 0.0;           // value
  // 与缓存数值配套的单调时间点，用于计算下一次间隔。
  mutable time last_decay = clock::zero();   // time of last decay
  // 每个计数器独立保存衰减系数，解码不会覆盖它。
  DecayRate rate;
};

// 让通用编码入口沿用计数器自身的版本格式。
inline void encode(const DecayCounter &c, ceph::buffer::list &bl) {
  c.encode(bl);
}
// 通用解码直接更新目标对象，保留其本地速率设置。
inline void decode(DecayCounter &c, ceph::buffer::list::const_iterator &p) {
  c.decode(p);
}

std::ostream& operator<<(std::ostream& out, const DecayCounter& d);

#endif
