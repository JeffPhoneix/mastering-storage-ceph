// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Sage Weil <sage@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_TIERAGENT_H
#define CEPH_OSD_TIERAGENT_H

#include <ctime>
#include <list>
#include <map>
#include <utility>

#include "common/Formatter.h"
#include "common/histogram.h"
#include "common/hobject.h"

#include "osd/HitSet.h"

// 每个缓存层主 PG 保存一份扫描状态，代理线程释放调度队列锁后再持 PG 锁推进它。
struct TierAgentState {
  /// current position iterating across pool
  // 下批列举对象的起点，到达最大标识后回绕到对象空间开头。
  hobject_t position;
  /// Count of agent_work since "start" position of object hash space
  // 自本轮起点以来已发起的驱逐或刷写数，不随异步完成回减。
  int started;
  // 初次从 PG 内随机位置开始，回绕后跨过此位置才算扫完一轮。
  hobject_t start;
  // 一整轮未启动任何操作时暂停调度，定时回调清除此标志后重选模式。
  bool delaying;

  /// histogram of ages we've encountered
  // 汇总候选对象的热度分布，部分驱逐时用分位数筛选冷对象。
  pow2_hist_t temp_hist;
  // 按扫描批次累加，超过配置的半衰期批次数时归零并衰减直方图。
  int hist_age;

  /// past HitSet(s) (not current)
  // 用窗口起始秒作键，估算热度时可逆序读取最近的历史窗口。
  std::map<time_t,HitSetRef> hit_set_map;

  /// a few recent things we've seen that are clean
  // 保存干净对象标识的列表，当前扫描路径直接检查候选对象状态。
  std::list<hobject_t> recent_clean;

  // 脏对象刷写模式参与 OSD 级并发配额选择。
  enum flush_mode_t {
    // 不发起刷写，仍可单独驱逐干净对象。
    FLUSH_MODE_IDLE,   // nothing to flush
    // 没有高档刷写任务时，代理按低档并发上限分配额度。
    FLUSH_MODE_LOW, // flush dirty objects with a low speed
    // 进入高档会增加 OSD 的高档 PG 数，使代理采用总操作上限。
    FLUSH_MODE_HIGH, //flush dirty objects with a high speed
  } flush_mode;     ///< current flush behavior
  static const char *get_flush_mode_name(flush_mode_t m) {
    switch (m) {
    case FLUSH_MODE_IDLE: return "idle";
    case FLUSH_MODE_LOW: return "low";
    case FLUSH_MODE_HIGH: return "high";
    default: ceph_abort_msg("bad flush mode");
    }
  }
  const char *get_flush_mode_name() const {
    return get_flush_mode_name(flush_mode);
  }

  // 驱逐模式决定通过基本安全检查后是否还要按年龄和热度筛选。
  enum evict_mode_t {
    // 跳过驱逐尝试，脏对象仍可走刷写路径。
    EVICT_MODE_IDLE,      // no need to evict anything
    // 接近容量目标时优先淘汰满足最小年龄的冷对象。
    EVICT_MODE_SOME,      // evict some things as we are near the target
    // 超出容量上限后跳过年龄与热度门槛，仍受对象状态约束。
    EVICT_MODE_FULL,      // evict anything
  } evict_mode;     ///< current evict behavior
  static const char *get_evict_mode_name(evict_mode_t m) {
    switch (m) {
    case EVICT_MODE_IDLE: return "idle";
    case EVICT_MODE_SOME: return "some";
    case EVICT_MODE_FULL: return "full";
    default: ceph_abort_msg("bad evict mode");
    }
  }
  const char *get_evict_mode_name() const {
    return get_evict_mode_name(evict_mode);
  }

  /// approximate ratio of objects (assuming they are uniformly
  /// distributed) that i should aim to evict.
  // 以百万分数表示目标驱逐比例，量化后的数值也用于代理队列排序。
  unsigned evict_effort;

  // 初始两种模式均空闲，主 PG 随后选取扫描起点并根据缓存占用选择模式。
  TierAgentState()
    : started(0),
      delaying(false),
      hist_age(0),
      flush_mode(FLUSH_MODE_IDLE),
      evict_mode(EVICT_MODE_IDLE),
      evict_effort(0)
  {}

  /// false if we have any work to do
  // 调度前先判断本 PG 当前能否发起任一种代理工作。
  bool is_idle() const {
    return
      // 延迟期间即便保留着非空闲模式也不扫描。
      delaying ||
      // 未暂停时，只有刷写和驱逐同时关闭才算空闲。
      (flush_mode == FLUSH_MODE_IDLE &&
      evict_mode == EVICT_MODE_IDLE);
  }

  /// add archived HitSet
  // 接收刚封存或从归档读回的窗口引用，供后续扫描复用。
  void add_hit_set(time_t start, HitSetRef hs) {
    // 按秒插入，同一秒已有记录时保留原引用，不覆盖旧窗口。
    hit_set_map.insert(std::make_pair(start, hs));
  }

  /// remove old/trimmed HitSet
  // 超过内存保留数量时由主 PG 反复调用，每次移除最早的一窗。
  void remove_oldest_hit_set() {
    // 空表无需裁剪，也没有可供删除的首元素。
    if (!hit_set_map.empty())
      // 仅释放代理持有的引用，磁盘归档由主 PG 另行裁剪。
      hit_set_map.erase(hit_set_map.begin());
  }

  /// discard all open hit sets
  // 清空代理的历史窗口缓存，不影响主 PG 正在记录的窗口。
  void discard_hit_sets() {
    hit_set_map.clear();
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("flush_mode", get_flush_mode_name());
    f->dump_string("evict_mode", get_evict_mode_name());
    f->dump_unsigned("evict_effort", evict_effort);
    f->dump_stream("position") << position;
    f->open_object_section("temp_hist");
    temp_hist.dump(f);
    f->close_section();
  }
};

#endif
