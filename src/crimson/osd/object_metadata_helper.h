#pragma once

#include <vector>

#include "osd/osd_types_fmt.h"

namespace crimson::osd {

// 副本恢复可尝试从一个已有克隆复用的字节范围。
struct clone_candidate_t {
  // 需要复查缺失状态并尝试取得读锁的源对象。
  hobject_t clone;
  // 从目标到该版本沿途都保持相同的区间，以字节为单位。
  interval_set<uint64_t> overlap;
};

/// Pure overlap plan: candidates in preference order (best-first).
/// Locking / committing a candidate is the caller's responsibility.
// 只计算候选，副本恢复后端锁定可用来源后才扣除复用范围。
struct clone_overlap_plan_t {
  // 目标大小内待恢复的脏区间，尚未扣减候选重叠。
  interval_set<uint64_t> data_subset;
  // 从目标向较旧版本排列，优先尝试最近的克隆。
  std::vector<clone_candidate_t> older_candidates;
  // 从目标向较新克隆排列，头对象没有这一侧的候选。
  std::vector<clone_candidate_t> newer_candidates;
};

// 已选定复制来源后交给恢复请求的两类区间。
struct subsets_t {
  // 仍需通过恢复传输的数据字节范围。
  interval_set<uint64_t> data_subset;
  // 按源克隆标识分组的可复用区间。
  std::map<hobject_t, interval_set<uint64_t>> clone_subsets;
};

// 在缺失表和回填边界约束下分别向克隆两侧寻找来源。
clone_overlap_plan_t calc_clone_subsets(
  SnapSet& snapset, const hobject_t& soid,
  const pg_missing_t& missing,
  const hobject_t &last_backfill);
// 用头对象逻辑字节大小限制脏区间，只向旧克隆查找。
clone_overlap_plan_t calc_head_subsets(
  uint64_t obj_size,
  SnapSet& snapset,
  const hobject_t& head,
  const pg_missing_t& missing,
  const hobject_t &last_backfill);

/// Build final subsets from a plan, taking the first candidate in each
/// list (no locking). Used by unit tests.
subsets_t commit_subsets_unlocked(clone_overlap_plan_t plan);

// 将确定后的传输范围和克隆范围装入对象恢复信息。
void set_subsets(
  const subsets_t& subsets,
  ObjectRecoveryInfo& recovery_info);
}
