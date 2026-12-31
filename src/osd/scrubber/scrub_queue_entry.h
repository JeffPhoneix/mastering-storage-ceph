// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <compare>
#include <string_view>

#include "include/utime.h"
#include "osd/osd_types.h"
#include "osd/scrubber_common.h"

namespace ceph {
class Formatter;
}  // namespace ceph

namespace Scrub {

/**
 * Possible urgency levels for a specific scheduling target (shallow or deep):
 *
 * (note: the 'urgency' attribute conveys both the relative priority for
 * scheduling and the behavior of the scrub). The urgency levels are:
 *                    ^^^^^^^^^^^^^^^^^^^^^
 *
 * periodic scrubs:
 * ---------------
 *
 * 'periodic_regular' - the "standard" shallow/deep scrub performed
 *      periodically on each PG.
 *
 *
 * priority scrubs (termed 'required' or 'must' in the legacy code):
 * ---------------------------------------------------------------
 * In order of ascending priority:
 *
 * 'must_scrub' - the PG info is not valid (i.e. we do not have a valid
 *     'last-scrub' stamp). A high-priority shallow scrub is required.
 *
 * 'after_repair' - triggered immediately after a recovery process
 *   ('m_after_repair_scrub_required' was set).
 *   This type of scrub is always deep, and never auto-repairs.
 *
 * 'repairing' - the target is currently being deep-scrubbed with the repair
 *   flag set. Triggered by a previous shallow scrub that ended with errors.
 *
 * 'operator_requested' - the target was manually requested for scrubbing by
 *   an administrator.
 *
 * 'must_repair' - the target is required to be deep-scrubbed with the
 *   repair flag set, initiated by a message specifying 'do_repair'.
 */
// 紧急度按枚举值递增，队列排序和各项调度豁免都依赖这个次序。
enum class urgency_t {
  // 普通周期任务从历史时间重新计算带随机偏移的计划。
  periodic_regular,
  // PG 统计失效且配置要求补查时，提升浅巡检的优先级。
  must_scrub,
  // 修复后的深巡检只复核结果，避免再次触发自动修复。
  after_repair,
  // 浅巡检发现错误后，可转为带修复意图的深巡检。
  repairing,
  // 管理员点名巡检，可绕过常规并发和恢复限制。
  operator_requested,
  // 显式修复请求优先级最高，普通手工巡检不能将它降级。
  must_repair,
};

/**
 * SchedEntry holds the scheduling details for scrubbing a specific PG at
 * a specific scrub level. Namely - it identifies the [pg,level] combination,
 * the 'urgency' attribute of the scheduled scrub (which determines most of
 * its behavior and scheduling decisions) and the actual time attributes
 * for scheduling (target time & not_before).
 */
// 每个队列项只描述一个 PG 分片的一种巡检，入队标记留在调度方。
struct SchedEntry {
  // 先固定目标身份，重建时其余字段恢复为周期任务的默认值。
  constexpr SchedEntry(spg_t pgid, scrub_level_t level)
      : pgid{pgid}
      , level{level}
  {}

  // 队列可按值保存计划，之后修改 PG 内的目标不会同步修改副本。
  SchedEntry(const SchedEntry&) = default;
  SchedEntry(SchedEntry&&) = default;
  SchedEntry& operator=(const SchedEntry&) = default;
  SchedEntry& operator=(SchedEntry&&) = default;

  // 按分片标识可一次撤下同一 PG 的深浅两项。
  spg_t pgid;
  // 时间和紧急度相同时，深巡检的枚举值更大。
  scrub_level_t level;

  // 新目标默认受全部周期调度限制。
  urgency_t urgency{urgency_t::periodic_regular};

  /// scheduled_at and not-before times
  // 两个时间初值均为最大值，排期后原计划用于排序，执行下限可因重试后移。
  Scrub::scrub_schedule_t schedule;

  /// either 'none', or the reason for the latest failure/delay (for
  /// logging/reporting purposes)
  // 这里只记最近一次推迟的原因，是否到期要查时间下限。
  delay_cause_t last_issue{delay_cause_t::none};

  void dump(ceph::Formatter& f) const;
};


// 两项均已到期时，返回 less 表示队列优先选择左项。
static inline std::weak_ordering cmp_ripe_entries(
    const Scrub::SchedEntry& l,
    const Scrub::SchedEntry& r) noexcept
{
  // for 'higher is better' sub elements - the 'r.' is on the left
  // 紧急度越高越靠前，故反向比较枚举值。
  if (auto cmp = r.urgency <=> l.urgency; cmp != 0) {
    return cmp;
  }
  // the 'utime_t' operator<=> is 'partial_ordering', it seems.
  // 同等紧急时先看原计划，较早计划的浅巡检也能排在深巡检之前。
  if (auto cmp = std::weak_order(
	  double(l.schedule.scheduled_at), double(r.schedule.scheduled_at));
      cmp != 0) {
    return cmp;
  }
  // 原计划也相同才优先选深巡检。
  if (auto cmp = r.level <=> l.level; cmp != 0) {
    return cmp;
  }
  // 最后用包含重试延迟的时间下限打破平局。
  if (auto cmp = std::weak_order(
	  double(l.schedule.not_before), double(r.schedule.not_before));
      cmp != 0) {
    return cmp;
  }
  // 全部相同时也返回 greater，两个方向的严格小于判断均为假。
  return std::weak_ordering::greater;
}

// 两项都尚未到期时，先找最早可以重新尝试的目标。
static inline std::weak_ordering cmp_future_entries(
    const Scrub::SchedEntry& l,
    const Scrub::SchedEntry& r) noexcept
{
  // 即使右项更紧急，也不能越过更早的可执行时间。
  if (auto cmp = std::weak_order(
	  double(l.schedule.not_before), double(r.schedule.not_before));
      cmp != 0) {
    return cmp;
  }
  // for 'higher is better' sub elements - the 'r.' is on the left
  // 同时到期才让较高紧急度优先。
  if (auto cmp = r.urgency <=> l.urgency; cmp != 0) {
    return cmp;
  }
  // 紧急度相同则按原计划时间从早到晚排列。
  if (auto cmp = std::weak_order(
	  double(l.schedule.scheduled_at), double(r.schedule.scheduled_at));
      cmp != 0) {
    return cmp;
  }
  // 时间和优先级都相等时让深巡检先行。
  if (auto cmp = r.level <=> l.level; cmp != 0) {
    return cmp;
  }
  // 调用方只在得到 less 时选左项，平局落到右项。
  return std::weak_ordering::greater;
}

// 用同一个时刻划分到期与未到期目标，避免比较途中跨过时间下限。
static inline std::weak_ordering cmp_entries(
    utime_t t,
    const Scrub::SchedEntry& l,
    const Scrub::SchedEntry& r) noexcept
{
  // 到达下限的瞬间就具备时间资格，其他启动条件由调度器检查。
  bool l_ripe = l.schedule.not_before <= t;
  bool r_ripe = r.schedule.not_before <= t;
  if (l_ripe) {
    // 两项都到期才按紧急度和原计划竞争。
    if (r_ripe) {
      return cmp_ripe_entries(l, r);
    }
    // 只有左项能立即尝试，无须比较紧急度。
    return std::weak_ordering::less;
  }
  // 左项仍需等待时，已到期的右项直接胜出。
  if (r_ripe) {
    return std::weak_ordering::greater;
  }
  // 均未到期则按未来时间排序，此时胜出也不能立即执行。
  return cmp_future_entries(l, r);
}

// ---  the interface required by 'not_before_queue_t':

// 队列按这个时间将候选项转入可执行集合。
static inline const utime_t& project_not_before(const Scrub::SchedEntry& e)
{
  return e.schedule.not_before;
}

// 移除键省略巡检级别，使深浅目标能按 PG 一起撤销。
static inline const spg_t& project_removal_class(const Scrub::SchedEntry& e)
{
  return e.pgid;
}


/// 'not_before_queue_t' requires a '<' operator, to be used for
/// eligible entries:
// 可执行集合只使用已到期规则，时间资格由队列另行维护。
static inline bool operator<(
    const Scrub::SchedEntry& lhs,
    const Scrub::SchedEntry& rhs)
{
  return cmp_ripe_entries(lhs, rhs) == std::weak_ordering::less;
}

}  // namespace Scrub


namespace fmt {

// clang-format off
template <>
struct formatter<Scrub::urgency_t> : formatter<std::string_view> {
  template <typename FormatContext>
  auto format(Scrub::urgency_t urg, FormatContext& ctx) const
  {
    using enum Scrub::urgency_t;
    std::string_view desc;
    switch (urg) {
      case periodic_regular:    desc = "periodic-regular"; break;
      case must_scrub:          desc = "must-scrub"; break;
      case after_repair:        desc = "after-repair"; break;
      case repairing:           desc = "repairing"; break;
      case operator_requested:  desc = "operator-requested"; break;
      case must_repair:         desc = "must-repair"; break;
      // better to not have a default case, so that the compiler will warn
    }
    return formatter<string_view>::format(desc, ctx);
  }
};
// clang-format on

template <>
struct formatter<Scrub::SchedEntry> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const Scrub::SchedEntry& st, FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(), "{}/{},nb:{:s},({},tr:{:s})", st.pgid.pgid,
	(st.level == scrub_level_t::deep ? "dp" : "sh"), st.schedule.not_before,
	st.urgency, st.schedule.scheduled_at);
  }
};
}  // namespace fmt

#ifdef WITH_CRIMSON
namespace crimson::osd::scrub {
using namespace ::Scrub;
}
#endif
