// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <map>
#include <vector>

#include "common/config_proxy.h"
#include "common/scrub_types.h"
#include "crimson/common/log.h"
#include "osd/osd_types.h"

namespace crimson::osd::scrub {

// 主分片在创建巡检策略时固定比较条件，同一轮校验按这份配置解释各份扫描表。
struct chunk_validation_policy_t {
  // 用 PG 成员身份识别主副本，不能用当前执行线程的编号代替。
  pg_shard_t primary;

  // osd_max_object_size
  // 按对象信息记录的逻辑字节数判断是否超过上限。
  size_t max_object_size;

  // osd_hit_set_namespace
  // 命中集归档按命名空间单独累计对象数和字节数。
  std::string hitset_namespace;

  // osd_deep_scrub_large_omap_object_key_threshold
  // osd_deep_scrub_large_omap_object_value_sum_threshold
  // 单个对象的键数严格超过此值即算大对象。
  uint64_t omap_key_limit;
  // 值的总字节数也可独立触发大对象告警。
  size_t omap_bytes_limit;

  // PG identity and scrub mode description, used to generate classic-format
  // log messages in evaluate_snapset() (e.g. "scrub 1.0 ... : snaps.seq not set")
  // 为快照错误保留含分片号的 PG 标识。
  spg_t pgid;
  // 模式名用于消息文本，摘要能否回写还由调用方检查。
  std::string mode_desc;  // "scrub" or "deep-scrub"

  // True when this is a repair scrub.  Controls whether a digest mismatch
  // between the stored OI and the freshly-computed value is force-written
  // back (matches classic OSD should_fix_digest: force only in repair mode).
  // 默认只巡检，显式修复时才允许用实测值覆盖不同的摘要。
  bool is_repair{false};

  // 普通补写要求距本地修改超过指定秒数，非正值关闭年龄检查。
  int64_t deep_scrub_update_digest_min_age{0};
  // 按获取策略时的时刻计算年龄，零值让校验器现场取时。
  utime_t chunk_started{};

  // 当前入口排除纠删码池，预留的哈希信息检查不会执行。
  bool is_ec() const {
    // FIXME: See scrub_backend in classic for reference.
    return false;
  }

  // 副本池按原字节数比较逻辑长度和盘上长度。
  size_t logical_to_ondisk_size(size_t size) const {
    // FIXME: See scrub_backend in classic for how to handle EC.
    return size;
  }
};

// 每个 PG 分片提供一份同范围的对象表，缺对象与尚未收到表由不同层判断。
using scrub_map_set_t = std::map<pg_shard_t, ScrubMap>;

/**
 * Digest values computed during deep scrub that need to be written back
 * to the object's object_info_t attribute.  Mirrors classic OSD's
 * ScrubBackend::missing_digest / PrimaryLogScrub::submit_digest_fixes.
 */
// 一项描述一个对象待写入的摘要，提交事务由后续巡检操作负责。
struct digest_update_t {
  // 保留快照号，确保克隆的更新落在对应版本上。
  hobject_t oid;
  // 空值保留原数据摘要，数值零也可表示有效摘要。
  std::optional<uint32_t> data_digest;  ///< nullopt → no update
  // 对象映射摘要可独立补写，无需同时更新数据摘要。
  std::optional<uint32_t> omap_digest;  ///< nullopt → no update
};

// 同步校验把统计、错误和待办项一起交回扫描状态机。
struct chunk_result_t {
  /* Scrub interacts with stats in two ways:
   * 1. scrub accumulates a subset of object_stat_sum_t members to
   *    to ultimately compare to the object_stat_sum_t value maintained
   *    by the OSD. These members will be referred to as
   *    *scrub_checked_stats*.
   *    See iterate_scrub_checked_stats() for the relevant members.
   * 2. scrub also updates some members that can't be maintained online
   *    (like num_omap_*, num_large_omap_objects) or that pertain
   *    specifically to scrub (like num_shallow_scrub_errors).
   *    Let these by referred to as *scrub_maintained_stats*.
   *    See iterate_scrub_maintained_stats() for the relevant members.
   *
   * The following stats member contains both, but the two sets are
   * disjoint and treated seperately.
   */
  // 调用方先将本块计数累加到整轮，再移交结果。
  object_stat_sum_t stats;

  // detected errors
  // 主路径的快照报告可同时包含头对象与各克隆。
  std::vector<inconsistent_snapset_wrapper> snapset_errors;
  // 每个不一致对象保留跨副本错误和各分片的详情。
  std::vector<inconsistent_obj_wrapper> object_errors;

  // Classic-compatible log messages emitted while SnapSet data is available
  // in evaluate_snapset().  Replayed by emit_chunk_result() in pg_scrubber.cc
  // so the OSD log matches the classic scrubber line for line.
  // Each entry is (level, message) where level is 'E' (error) or 'I' (info).
  // 只收集主路径的快照消息，保留产生顺序和级别。
  std::vector<std::pair<char, std::string>> snapset_log_messages;

  // Digests computed during deep scrub that must be written back to oi.
  // Populated when auth shard has omap/data digest present but oi does not.
  // 除缺失摘要外，修复时也可携带需要覆盖的旧值。
  std::vector<digest_update_t> missing_digest;

  // Cluster-log messages emitted by the fix_digest path.
  // Each entry is the full formatted message (without trailing newline).
  // Replayed as clog.error() in emit_chunk_result(), matching classic OSD's
  // errstream output from match_in_shards() lines 1328-1330.
  // 强制修复分支单独生成消息，不能据此判断事务已完成。
  std::vector<std::string> repair_messages;

  // Snapset errors detected from non-primary shard SnapSet evaluation.
  // These are logged (for visibility/debugging) but NOT stored into
  // m_stored_snapset_errors and NOT counted in num_scrub_errors, because
  // replica-side SnapSet corruptions are already captured as
  // SNAPSET_INCONSISTENCY in object_errors.
  // 副本报告单列，未选出权威对象信息时部分属性错误仍会补计。
  std::vector<inconsistent_snapset_wrapper> replica_snapset_errors;

  // Map from hobject_t to itself, keyed by full object identity (including snap).
  // Using the full hobject_t as key avoids collisions when multiple clones of the
  // same base object each have errors (e.g. obj5:1 and obj5:2 both missing).
  // 以含快照号的完整标识索引出错对象，避免同名克隆互相覆盖。
  std::map<hobject_t, hobject_t> object_hoids;

  // Large-omap objects detected during deep scrub.
  // Each entry carries enough information to reproduce the classic cluster-log
  // WARN line "Large omap object found. Object: ... PG: ... Key count: ...
  // Size (bytes): ..." emitted by ScrubBackend::collect_omap_stats().
  // Populated by add_object_to_stats() in scrub_validator.cc; replayed as
  // clog.warn() in PGScrubber::emit_chunk_result().
  // 超限记录保留当次扫描值，调用方无需重读对象。
  struct large_omap_entry_t {
    // 标识触发告警的具体对象版本。
    hobject_t hoid;
    // 本对象扫描到的键数。
    uint64_t key_count{0};
    // 本对象所有值合计的字节数。
    uint64_t value_size{0};
  };
  // 每个超限对象只追加一项，即使两项阈值都超过。
  std::vector<large_omap_entry_t> large_omap_warnings;

  // 任一类报告非空即返回真，待写摘要和超限告警本身不算错误。
  bool has_errors() const {
    return !snapset_errors.empty() || !object_errors.empty() ||
           !replica_snapset_errors.empty();
  }
};

/**
 * validate_chunk
 *
 * Compares shard chunks and based on policy and returns a chunk_result_t
 * containing the results.  See chunk_result_t for details.
 */
// 调用方须先收齐同一范围的有效扫描表，本函数只返回比较结果和回写意图。
chunk_result_t validate_chunk(
  DoutPrefixProvider &dpp,
  const chunk_validation_policy_t &policy,
  const scrub_map_set_t &in);

/**
 * iterate_scrub_checked_stats
 *
 * For each scrub_checked_stat member of object_stat_sum_t, invokes
 * op with three arguments:
 * - name of member (string_view)
 * - pointer to member (T object_stat_sum_t::*)
 * - function to corresponding pg_stat_t invalid member
 *   (bool func(const pg_stat_t &))
 *
 * Should be used to perform operations on all scrub_checked_stat members
 * such as checking the accumlated scrub stats against the maintained
 * pg stats.
 */
// 逐项交给调用者核对，谓词为真表示该项在线统计失效。
template <typename Func>
void foreach_scrub_checked_stat(Func &&op) {
  using namespace std::string_view_literals;
  // 对象总数没有单项失效标记。
  op("num_objects"sv,
     &object_stat_sum_t::num_objects,
     [](const pg_stat_t &in) { return false; });
  // 总字节数核对时包含扣除共享区间后的克隆用量。
  op("num_bytes"sv,
     &object_stat_sum_t::num_bytes,
     [](const pg_stat_t &in) { return false; });
  // 克隆数独立核对，避免对象总数相等掩盖类别差异。
  op("num_object_clones"sv,
     &object_stat_sum_t::num_object_clones,
     [](const pg_stat_t &in) { return false; });
  // 删除占位对象数也始终参与核对。
  op("num_whiteouts"sv,
     &object_stat_sum_t::num_whiteouts,
     [](const pg_stat_t &in) { return false; });
  // 脏对象统计失效时跳过该项差异。
  op("num_objects_dirty"sv,
     &object_stat_sum_t::num_objects_dirty,
     [](const pg_stat_t &in) { return in.dirty_stats_invalid; });
  // 此处核对带对象映射的对象数，键数另由深度巡检维护。
  op("num_objects_omap"sv,
     &object_stat_sum_t::num_objects_omap,
     [](const pg_stat_t &in) { return in.omap_stats_invalid; });
  // 缓存固定状态有独立的统计有效位。
  op("num_objects_pinned"sv,
     &object_stat_sum_t::num_objects_pinned,
     [](const pg_stat_t &in) { return in.pin_stats_invalid; });
  // 命中集归档数量与字节数分别判断是否可比。
  op("num_objects_hit_set_archive"sv,
     &object_stat_sum_t::num_objects_hit_set_archive,
     [](const pg_stat_t &in) { return in.hitset_stats_invalid; });
  // 归档用量只看字节统计的失效位。
  op("num_bytes_hit_set_archive"sv,
     &object_stat_sum_t::num_bytes_hit_set_archive,
     [](const pg_stat_t &in) { return in.hitset_bytes_stats_invalid; });
  // 含清单对象的数量受清单统计有效位约束。
  op("num_objects_manifest"sv,
     &object_stat_sum_t::num_objects_manifest,
     [](const pg_stat_t &in) { return in.manifest_stats_invalid; });
}

/**
 * iterate_scrub_maintained_stats
 *
 * For each scrub_maintained_stat member of object_stat_sum_t, invokes
 * op with three arguments:
 * - name of member (string_view)
 * - pointer to member (T object_stat_sum_t::*)
 * - skip for shallow (bool)
 *
 * Should be used to perform operations on all scrub_maintained_stat members
 * such as updating the pg maintained instance once scrub is complete.
 */
// 末参为真时浅巡检保留上次深度巡检的值。
template <typename Func>
void foreach_scrub_maintained_stat(Func &&op) {
  using namespace std::string_view_literals;
  // 总数在核对在线统计后还要重新合计。
  op("num_scrub_errors"sv, &object_stat_sum_t::num_scrub_errors, false);
  // 每轮都用本轮发现的浅层错误替换旧值。
  op("num_shallow_scrub_errors"sv,
     &object_stat_sum_t::num_shallow_scrub_errors,
     false);
  // 浅巡检不能清除先前发现的深层错误。
  op("num_deep_scrub_errors"sv, &object_stat_sum_t::num_deep_scrub_errors, true);
  // 映射值字节数依赖深度扫描。
  op("num_omap_bytes"sv, &object_stat_sum_t::num_omap_bytes, true);
  // 键总量只在深度巡检后刷新。
  op("num_omap_keys"sv, &object_stat_sum_t::num_omap_keys, true);
  // 大对象数依赖同一次深度扫描的键数与值大小。
  op("num_large_omap_objects"sv,
     &object_stat_sum_t::num_large_omap_objects,
     true);
}

// 区分整体失效后的统计重建与有效字段逐项不符。
struct scrub_stats_update_t {
  /// pg_stats were flagged invalid (e.g. after split/merge) and their
  /// scrub_checked_stats have been replaced by the scrubbed values
  // 仅整体失效并已覆盖核对字段时置位。
  bool repaired_invalid_stats = false;

  /// one entry per scrub_checked_stat not matching the stored pg value
  // 每条差异带字段名、巡检值和 PG 原值。
  std::vector<std::string> stat_mismatches;
};

/**
 * update_stats_from_scrub
 *
 * Applies the stats accumulated by a completed scrub to the pg's history
 * and stats (see PgScrubber::scrub_finish() in classic):
 * - scrub_maintained_stats are replaced by the scrubbed values, except for
 *   those only measured by a deep scrub, which a shallow scrub leaves as-is
 * - each mismatching scrub_checked_stat counts as a shallow scrub error
 * - num_scrub_errors is recomputed as the sum of the shallow and deep
 *   errors, so that a shallow scrub retains previously found deep errors
 * - the last_scrub, last_deep_scrub & last_clean_scrub history entries
 *   are updated
 */
// 按整轮结果原地更新给定的历史和统计，返回重建标志与差异明细。
scrub_stats_update_t update_stats_from_scrub(
  bool deep,
  const object_stat_sum_t &scrubbed,
  eversion_t last_update,
  utime_t now,
  pg_history_t &history,
  pg_stat_t &pg_stats);

}

template <>
struct fmt::formatter<crimson::osd::scrub::chunk_result_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(
    const crimson::osd::scrub::chunk_result_t &result, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "chunk_result_t("
      "num_scrub_errors: {}, "
      "num_deep_scrub_errors: {}, "
      "snapset_errors: [{}{}{}], "
      "object_errors: [{}], "
      "missing_digest: {})",
      result.stats.num_scrub_errors,
      result.stats.num_deep_scrub_errors,
      result.snapset_errors,
      (!result.snapset_errors.empty() && !result.replica_snapset_errors.empty())
        ? ", " : "",
      result.replica_snapset_errors,
      result.object_errors,
      result.missing_digest.size()
    );
  }
};
