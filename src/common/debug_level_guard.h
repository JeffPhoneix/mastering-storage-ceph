// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_DEBUG_LEVEL_GUARD_H
#define CEPH_DEBUG_LEVEL_GUARD_H

#include <array>
#include <chrono>
#include <string>
#include <vector>

#include "common/ceph_time.h"
#include "common/subsys_types.h"
#include "log/SubsystemMap.h"

// 守护进程跨轮保留同一个实例，调用方需串行更新各子系统的计时状态。
/// Tracks per-subsystem debug levels and identifies subsystems that have
/// been excessively high for longer than a timeout. Called periodically
/// from daemon tick functions.
///
/// On each check:
///  - If a subsystem's level is below threshold, its level is recorded
///    as the "safe" level to revert to.
///  - If a subsystem's level is at or above threshold and was not
///    previously elevated, the elevation timestamp is recorded.
///  - If a subsystem has been elevated longer than the timeout, it is
///    reported for revert.
class DebugLevelGuard {
public:
  // 首次巡检就遇到高等级时，先用编译期默认值作为恢复目标。
  DebugLevelGuard() {
    // Seed safe levels from compiled defaults. This is only a fallback
    // for a first-tick race: if a subsystem is already at/above threshold
    // on the very first check() call, we have no prior observation to
    // revert to. Under normal operation these get overwritten with the
    // live user config value on the first check() where the subsystem
    // is seen below threshold.
    // 默认表与运行时子系统编号共用下标，逐项保存写出和收集两个等级。
    constexpr auto defaults = ceph_subsys_get_as_array();
    for (std::size_t i = 0; i < defaults.size(); ++i) {
      m_state[i].safe_log = defaults[i].log_level;
      m_state[i].safe_gather = defaults[i].gather_level;
    }
  }

  // 一次回退建议自带配置名和目标值，离开本轮扫描后仍可交给配置层。
  struct RevertAction {
    // 对应本轮扫描的子系统下标。
    unsigned subsys_id;
    // 保存可直接传给 set_val 的完整选项名。
    std::string name;      // e.g. "debug_osd"
    // 记录触发回退时的写出等级，供调用者报告变化。
    int from_level;        // current log level (the one causing I/O)
    // 最近一次低于阈值时保存的写出等级，未观测到时用默认值。
    int to_log;            // safe log level to revert to
    // 与目标写出等级来自同一次采样，恢复时拼成一对。
    int to_gather;         // safe gather level to revert to
  };

  // 每次检查只推进计时并返回到期项，实际写配置由 CephContext 完成。
  /// Check all subsystems against the threshold and timeout. Returns
  /// a list of subsystems that should be reverted. Does NOT apply the
  /// revert — the caller is responsible for that.
  ///
  /// After a subsystem is reported for revert, its elevated flag is
  /// cleared. If the caller does not actually revert the level, it
  /// will be re-detected on the next call.
  std::vector<RevertAction> check(
    const ceph::logging::SubsystemMap& subsys,
    int threshold,
    std::chrono::seconds timeout);

  // 健康指标只看当前写出等级，无需等待超时，也不改变回退计时。
  /// Count subsystems with log level at or above threshold.
  /// Returns {count, max_log_level}. For health metric reporting.
  static std::pair<uint32_t, uint32_t> count_elevated(
    const ceph::logging::SubsystemMap& subsys,
    int threshold)
  {
    // 禁用阈值时直接上报零个子系统和零峰值。
    if (threshold <= 0) return {0, 0};
    uint32_t count = 0;
    uint32_t max_level = 0;
    // 逐项读取写出等级，单独调高内存收集等级不会增加计数。
    for (unsigned i = 0; i < subsys.get_num(); ++i) {
      auto lvl = subsys.get_log_level(i);
      // 等于阈值也计入，同时保留所有命中项中的最大值。
      if (lvl >= threshold) {
        count++;
        max_level = std::max(max_level, static_cast<uint32_t>(lvl));
      }
    }
    // 管理端跨守护进程累加第一项、取第二项的最大值，无命中时两项都为零。
    return {count, max_level};
  }

private:
  // 每个子系统独立保存上一次安全配置和本轮连续超阈的起点。
  struct SubsysState {
    // 仅在 elevated 为真时才使用这个单调时钟时间点。
    ceph::mono_clock::time_point elevated_since;
    // 写出等级低于阈值时更新恢复目标。
    uint8_t safe_log = 0;
    // 收集等级可高于阈值，仍随写出等级一起保存。
    uint8_t safe_gather = 0;
    // 区分首次观察到高等级与后续检查，避免每轮重设计时。
    bool elevated = false;
  };

  // 按编译期子系统总数分配固定槽位，巡检期间无需插入或删除。
  std::array<SubsysState, ceph_subsys_get_num()> m_state;
};

#endif
