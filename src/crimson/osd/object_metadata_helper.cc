// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "crimson/osd/object_metadata_helper.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

/*
 *   The clone object content may already overlap with the
 *   next older and the next newest clone obejct.
 *   Use the existing (next) clones object overlaps instead
 *   of pushing the whole clone object to the replica.
 *
 *   Returns candidates in preference order (closest first).
 *   The caller locks the first usable candidate from each list.
 */

// 为副本恢复计算克隆两侧可复用的区间，实际选源由持锁方决定。
clone_overlap_plan_t calc_clone_subsets(
  SnapSet& snapset, const hobject_t& soid,
  const pg_missing_t& missing,
  const hobject_t &last_backfill)
{
  clone_overlap_plan_t plan;
  logger().debug("{}: {} clone_overlap {} ",
                 __func__, soid, snapset.clone_overlap);
  // 目标必须位于传入的缺失表中，才能据其干净区间推导差异。
  assert(missing.get_items().contains(soid));
  const pg_missing_item &missing_item = missing.get_items().at(soid);
  // 从缺失记录中取仍需修复的逻辑字节范围。
  auto dirty_regions = missing_item.clean_regions.get_dirty_regions();
  // 没有脏数据时返回空计划，不再枚举邻近克隆。
  if (dirty_regions.empty()) {
    logger().debug(
      "{} {} not touched, no need to recover, skipping",
      __func__,
      soid);
    return plan;
  }
  // 以目标克隆当时的大小为界，不能用当前头对象大小替代。
  uint64_t size = snapset.clone_size[soid.snap];
  // 零字节对象保持空区间，避免插入零长度范围。
  if (size) {
    plan.data_subset.insert(0, size);
  }

  // let data_subset store only the modified content of the object.
  // 将脏范围裁到对象末尾，暂不扣除尚未锁定的来源。
  plan.data_subset.intersection_of(dirty_regions);
  logger().debug("{} {} data_subset {}",
                 __func__, soid, plan.data_subset);

  // 生产路径关闭克隆重叠优化时只返回上述脏区间。
  // TODO: make sure CEPH_FEATURE_OSD_CACHEPOOL is not supported in Crimson
  // Skips clone subsets if caching was enabled (allow_incomplete_clones).

#ifndef UNIT_TESTS_BUILT
  if (!crimson::common::local_conf()->osd_recover_clone_overlap) {
    logger().debug("{} {} -- osd_recover_clone_overlap is disabled",
                   __func__, soid);
    return plan;
  }
#endif

  // 无克隆可选时保留直接传输计划。
  if (snapset.clones.empty()) {
    logger().debug("{} {} -- no clones", __func__, soid);
    return plan;
  }

  // 在有序版本列表中定位目标，后续两次扫描都从相邻位置开始。
  auto soid_snap_iter = find(snapset.clones.begin(),
                             snapset.clones.end(),
                             soid.snap);
  // 列表非空时要求目标克隆确实在表中。
  assert(soid_snap_iter != snapset.clones.end());
  auto soid_snap_index = soid_snap_iter - snapset.clones.begin();

  // older clones, closest first
  // 以目标完整字节范围为起点，向旧版本累计求交。
  interval_set<uint64_t> prev;
  if (size) {
    prev.insert(0, size);
  }
  // 从紧邻的旧克隆向最早版本扫描，即使某个来源不可用也要跨过这条边。
  for (int i = soid_snap_index - 1; i >= 0; i--) {
    hobject_t clone = soid;
    clone.snap = snapset.clones[i];
    // clone_overlap of i holds the overlap between i to i+1
    // 当前旧克隆记录了它与后一版本的重叠，跨多代只能保留各段交集。
    prev.intersection_of(snapset.clone_overlap[snapset.clones[i]]);
    // 源必须不缺失且严格位于回填边界之前，等于边界也不采纳。
    if (!missing.is_missing(clone) && clone < last_backfill) {
      logger().debug("{} {} candidate prev {} overlap {}",
                     __func__, soid, clone, prev);
      // 保存当前交集的副本，后续扫描会继续缩小累计范围。
      plan.older_candidates.push_back(
        clone_candidate_t{clone, prev});
    } else {
      logger().debug("{} {} does not have prev {} overlap {}",
                     __func__, soid, clone, prev);
    }
  }

  // newer clones, closest first
  // 向新版本扫描时重新从目标全长开始，不能沿用另一侧的交集。
  interval_set<uint64_t> next;
  if (size) {
    next.insert(0, size);
  }
  // 只遍历目标之后的克隆，不把头对象加入候选。
  for (unsigned i = soid_snap_index + 1;
       i < snapset.clones.size(); i++) {
    hobject_t clone = soid;
    clone.snap = snapset.clones[i];
    // clone_overlap of i-1 holds the overlap between i-1 to i
    // 向较新版本走时，所跨边的重叠记录在前一个克隆上。
    next.intersection_of(snapset.clone_overlap[snapset.clones[i - 1]]);
    // The snapset may have been stored with an overlap that extends beyond the
    // end of clone i (see https://tracker.ceph.com/issues/85645). There is
    // nothing to copy from there.
    // 有大小记录时还要剔除越过该来源末尾的字节。
    if (auto next_size = snapset.clone_size.find(snapset.clones[i]);
        next_size != snapset.clone_size.end()) {
      interval_set<uint64_t> in_clone;
      // 若来源大小为零，参与求交的范围保持为空。
      if (next_size->second) {
        in_clone.insert(0, next_size->second);
      }
      // 修正累计交集，后续更远的候选也不能重新获得越界部分。
      next.intersection_of(in_clone);
    }
    // 与旧版本一样先筛掉缺失或尚未越过回填边界的来源。
    if (!missing.is_missing(clone) && clone < last_backfill) {
      logger().debug("{} {} candidate next {} overlap {}",
                     __func__, soid, clone, next);
      // 按距离保存候选，这里没有额外过滤空交集。
      plan.newer_candidates.push_back(
        clone_candidate_t{clone, next});
    } else {
      logger().debug("{} {} does not have next {} overlap {}",
                     __func__, soid, clone, next);
    }
  }

  logger().debug("{} {} data_subset {} older_candidates {} newer_candidates {}",
                 __func__, soid, plan.data_subset,
                 plan.older_candidates.size(), plan.newer_candidates.size());
  // 只返回规划结果，尚未锁定来源或改变待传输范围。
  return plan;
}

/*
 * Instead of pushing the whole object to the replica,
 * make use of:
 * 1) ObjectCleanRegion - push modified content only.
 *    - See: dev/osd_internals/partial_object_recovery
 * 2) The modified content may already overlap with the
 *    next older clone obejct. Use the existing clone
 *    object overlap as well.
 *
 * Returns older candidates in preference order (newest clone first).
 */

// 头对象只向旧版本查找来源，并预先过滤与脏数据无交集的克隆。
clone_overlap_plan_t calc_head_subsets(
  uint64_t obj_size,
  SnapSet& snapset,
  const hobject_t& head,
  const pg_missing_t& missing,
  const hobject_t &last_backfill)
{
  logger().debug("{}: {} clone_overlap {} ",
                 __func__, head, snapset.clone_overlap);

  clone_overlap_plan_t plan;

// 1) Calculate modified content only
  // 用头对象当前的逻辑字节大小界定可恢复范围。
  if (obj_size) {
    plan.data_subset.insert(0, obj_size);
  }
  // 必须有对应的缺失记录才能确定哪些字节仍需传输。
  assert(missing.get_items().contains(head));
  const pg_missing_item &missing_item = missing.get_items().at(head);
  // let data_subset store only the modified content of the object.
  // 先扣除已知干净的数据，再考虑能否从旧克隆复用。
  plan.data_subset.intersection_of(missing_item.clean_regions.get_dirty_regions());
  logger().debug("{} {} data_subset {}",
                 __func__, head, plan.data_subset);

  // 生产配置可关闭克隆复用，此时仍保留部分恢复计算的结果。
  // TODO: make sure CEPH_FEATURE_OSD_CACHEPOOL is not supported in Crimson
  // Skips clone subsets if caching was enabled (allow_incomplete_clones).

#ifndef UNIT_TESTS_BUILT
  if (!crimson::common::local_conf()->osd_recover_clone_overlap) {
    logger().debug("{} {} -- osd_recover_clone_overlap is disabled",
                   __func__, head);
    return plan;
  }
#endif

  // 没有旧版本时只按脏区间传输。
  if (snapset.clones.empty()) {
    logger().debug("{} {} -- no clones", __func__, head);
    return plan;
  }

  // 2) Candidates: next older clones, newest first
  // 以头对象全长初始化累计重叠，另用副本计算每个候选的贡献。
  interval_set<uint64_t> prev;
  hobject_t clone = head;
  if (obj_size) {
    prev.insert(0, obj_size);
  }
  // 从最新克隆向前遍历，保持最近版本优先的尝试顺序。
  for (int i = snapset.clones.size()-1; i >= 0; i--) {
    clone.snap = snapset.clones[i];
    // let prev store only the overlap with clone i
    // 即使中间克隆不能充当来源，它的重叠也约束更早版本。
    prev.intersection_of(snapset.clone_overlap[snapset.clones[i]]);
    // 只考虑未缺失且排在回填进度之前的克隆。
    if (!missing.is_missing(clone) && clone < last_backfill) {
      interval_set<uint64_t> overlap = prev;
      // 复用范围只需覆盖头对象本次要恢复的脏字节。
      overlap.intersection_of(plan.data_subset);
      // 空交集无法减少传输，不为它保留候选。
      if (overlap.empty()) {
        logger().debug("{} {} candidate prev {} overlap empty after data_subset",
                       __func__, head, clone);
      } else {
        logger().debug("{} {} candidate prev {} overlap {}",
                       __func__, head, clone, overlap);
        // 保存独立的交集结果，原累计范围留给下一轮。
        plan.older_candidates.push_back(
          clone_candidate_t{clone, std::move(overlap)});
      }
    } else {
      logger().debug("{} {} does not have prev {} overlap {}",
                     __func__, head, clone, prev);
    }
  }

  logger().debug("{} {} data_subset {} older_candidates {}",
                 __func__, head, plan.data_subset,
                 plan.older_candidates.size());
  // 返回候选供副本恢复后端重新检查缺失并尝试非阻塞读锁。
  return plan;
}

subsets_t commit_subsets_unlocked(clone_overlap_plan_t plan)
{
  subsets_t subsets;
  subsets.data_subset = std::move(plan.data_subset);
  interval_set<uint64_t> cloning;
  if (!plan.older_candidates.empty()) {
    const auto& c = plan.older_candidates.front();
    subsets.clone_subsets[c.clone] = c.overlap;
    cloning.union_of(c.overlap);
  }
  if (!plan.newer_candidates.empty()) {
    const auto& c = plan.newer_candidates.front();
    subsets.clone_subsets[c.clone] = c.overlap;
    cloning.union_of(c.overlap);
  }
  subsets.data_subset.subtract(cloning);
  return subsets;
}

// 将选源完成后的实际分工写入恢复描述。
void set_subsets(
  const subsets_t& subsets,
  ObjectRecoveryInfo& recovery_info)
{
  // 直接复制范围只包含扣除已选克隆重叠后仍需传输的数据。
  recovery_info.copy_subset = subsets.data_subset;
  // 接收端依据源克隆到字节区间的映射复用已有数据。
  recovery_info.clone_subset = subsets.clone_subsets;
}


}
