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

#include "common/debug_level_guard.h"

#include <fmt/format.h>

// 按子系统比较持续超阈的时长，收集本轮需交给配置层的回退动作。
std::vector<DebugLevelGuard::RevertAction>
DebugLevelGuard::check(
  const ceph::logging::SubsystemMap& subsys,
  int threshold,
  std::chrono::seconds timeout)
{
  // 每轮从空列表开始，历史计时单独保存在实例中。
  std::vector<RevertAction> actions;

  // 非正阈值跳过整个扫描，已有的计时和恢复目标也保持原样。
  if (threshold <= 0) {
    return actions;
  }

  // 全表共用一个单调时间点，避免系统时间调整影响持续时长。
  auto now = ceph::mono_clock::now();
  auto num = subsys.get_num();

  // 用同一编号读取当前等级并定位跨轮状态。
  for (unsigned i = 0; i < num; ++i) {
    int log_level = subsys.get_log_level(i);
    int gather_level = subsys.get_gather_level(i);

    // Only check the log level, not the gather level. High gather
    // levels are safe because those messages stay in memory for crash
    // dumps and don't cause the disk I/O floods this guard prevents.
    // 只要写出等级降到阈值以下，就把当前两级作为下次回退的目标。
    if (log_level < threshold) {
      m_state[i].safe_log = log_level;
      m_state[i].safe_gather = gather_level;
      // 低等级采样中断连续计时，下次升高从头开始。
      m_state[i].elevated = false;
      // 首次达到阈值只记起点，此后只要不低于阈值，调级也不重计。
    } else if (!m_state[i].elevated) {
      m_state[i].elevated = true;
      m_state[i].elevated_since = now;
    } else {
      // 向下取整到秒，与配置给出的秒数比较。
      auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
	now - m_state[i].elevated_since);
      // 超时必须为正，满指定秒数即触发，超时关闭时仍保留起点。
      if (timeout.count() > 0 && elapsed >= timeout) {
	// 复制当前等级和历史目标，调用方可在扫描结束后统一应用配置。
	actions.push_back({
	  i,
	  // Config option name is "debug_" + subsystem name; this is the
	  // string the caller passes to set_val() to revert the level.
	  fmt::format("debug_{}", subsys.get_name(i)),
	  log_level,
	  m_state[i].safe_log,
	  m_state[i].safe_gather
	});
	// 生成动作即结束本轮计时，若配置仍高，下次扫描会重新计时。
	m_state[i].elevated = false;
      }
    }
  }

  // 空列表让调用方省去一次 apply_changes。
  return actions;
}
