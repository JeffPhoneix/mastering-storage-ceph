// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "nvmeof/NVMeofGwUtils.h"

// 按子系统生成差异，保留完整的新旧列表直到双向查找结束。
void determine_subsystem_changes(const BeaconSubsystems& old_subsystems,
                                BeaconSubsystems& new_subsystems) {
  // 暂存输出，避免第一轮过滤掉的未变项在第二轮被误判为删除。
  BeaconSubsystems result;

  // for each subsystem in new_subsystems, check if it's added or changed
  // 先按新快照顺序输出新增和修改，删除项留到末尾。
  for (const auto& new_sub : new_subsystems) {
    // 以 NQN 为身份键，找到首个同名旧条目后再比较内容。
    auto old_it = std::find_if(old_subsystems.begin(), old_subsystems.end(),
                              [&](const BeaconSubsystem& s) { return s.nqn == new_sub.nqn; });
    // 旧快照中没有该名称时，监视器需要完整的子系统描述。
    if (old_it == old_subsystems.end()) {
      // Subsystem not found in old list - it's new
      BeaconSubsystem added = new_sub;
      // 在副本上标记新增，原条目仍供反向查找使用。
      added.change_descriptor = subsystem_change_t::SUBSYSTEM_ADDED;
      result.push_back(std::move(added));
    } else {
      // subsystem exists - check if it changed
      // 相等比较包含有序的监听器和命名空间列表，忽略变化标记，单纯换序也可能触发更新。
      if (!(*old_it == new_sub)) {
        // 修改项携带整个新子系统，接收端可据此替换旧内容。
        BeaconSubsystem changed = new_sub;
        changed.change_descriptor = subsystem_change_t::SUBSYSTEM_CHANGED;
        result.push_back(std::move(changed));
      }
      // else: unchanged, do not add
    }
  }

  // for any subsystem in old_subsystems not present in new_subsystems, add as deleted
  // 反向遍历旧快照才能发现本轮不再上报的 NQN。
  for (const auto& old_sub : old_subsystems) {
    // 用完整的新列表确认是否仍存在，不能只查已经产生的差异。
    auto found = std::find_if(new_subsystems.begin(), new_subsystems.end(),
                             [&](const BeaconSubsystem& s) { return s.nqn == old_sub.nqn; });
    // 只有名称消失才发删除，同名内容变化已在上一轮处理。
    if (found == new_subsystems.end()) {
      // 从旧条目复制被删除的子系统，再标记删除操作。
      BeaconSubsystem deleted_sub = old_sub;
      deleted_sub.change_descriptor = subsystem_change_t::SUBSYSTEM_DELETED;
      result.push_back(std::move(deleted_sub));
    }
  }

  // 替换调用方传入的副本，若两个快照相同则结果为空。
  new_subsystems = std::move(result);
}

