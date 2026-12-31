// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <compare>
#include <iostream>
#include <memory>
#include <random>
#include <vector>

#include "common/ceph_atomic.h"
#include "common/fmt_common.h"
#include "include/utime_fmt.h"
#include "osd/osd_types.h"
#include "osd/osd_types_fmt.h"
#include "osd/scrubber_common.h"
#include "scrub_queue_entry.h"

namespace Scrub {

// 区分建议执行的巡检和必须安排的巡检。
enum class must_scrub_t { not_mandatory, mandatory };

// 提议时间与强制要求可以一起传递，实际排队还需完整目标。
struct sched_params_t {
  // 记录建议的绝对时刻，默认由空时间戳初始化。
  utime_t proposed_time{};
  // 未明确指定时按非强制请求表示。
  must_scrub_t is_must{must_scrub_t::not_mandatory};
};

/**
 *  A collection of the configuration parameters (pool & OSD) that affect
 *  scrub scheduling.
 */
// 汇集池与 OSD 的有效配置，让同一次深浅排期使用一致的参数。
struct sched_conf_t {
  /// the desired interval between shallow scrubs
  // 浅巡检基准间隔以秒计，随机延迟叠加在此基础上。
  double shallow_interval{0.0};

  /// the desired interval between deep scrubs
  // 深巡检以这个秒数为随机间隔的均值。
  double deep_interval{0.0};

  /**
   * interval_randomize_ratio
   *
   * We add an extra random duration to the configured times when doing
   * scheduling. An event configured with an interval of <interval> will
   * actually be scheduled at a time selected uniformly from
   * [<interval>, (1+<interval_randomize_ratio>) * <interval>)
   */
  // 浅巡检最多额外等待的时间占基准间隔的比例。
  double interval_randomize_ratio{0.0};

  /**
   * a randomization factor aimed at preventing 'thundering herd' problems
   * upon deep-scrubs common intervals. The actual deep scrub interval will
   * be selected with a normal distribution around the configured interval,
   * with a standard deviation of <deep_randomize_ratio> * <interval>.
   */
  // 深巡检用此比例换算标准差，实际取值还要截断。
  double deep_randomize_ratio{0.0};

  /**
   * must we schedule a scrub with high urgency if we do not have a valid
   * last scrub stamp?
   */
  // PG 统计无效时，允许调度方把浅巡检提到必须执行级别。
  bool mandatory_on_invalid{true};
};


/**
 * a wrapper around a Scrub::SchedEntry, adding some state flags
 * to be used only by the Scrubber. Note that the SchedEntry itself is known to
 * multiple objects (and must be kept small in size).
*/
// 在 PG 侧保留目标原件，队列只需复制其中的调度信息。
struct SchedTarget {
  // 同一 PG 分别构造深浅目标，避免共用一份重试时间。
  constexpr explicit SchedTarget(spg_t pg_id, scrub_level_t scrub_level)
      : sched_info{pg_id, scrub_level}
  {}

  /// our ID and scheduling parameters
  // 封装交给队列排序和筛选的全部字段。
  SchedEntry sched_info;

  /**
   * is this target (meaning - a copy of this specific combination of
   * PG and scrub type) currently in the queue?
   */
  // 调度器弹出副本后，主端取得 PG 锁才更新此标记，期间两者可能短暂不同步。
  bool queued{false};

  // some helper functions

  /// resets to the after-construction state
  // 保留分片和级别，清掉旧计划、失败记录及入队标记。
  void reset();

  /// set the urgency to the max of the current and the provided urgency
  // 合并请求时只能提高紧急度，保留已有的更强要求。
  void up_urgency_to(urgency_t u);

  /// access that part of the SchedTarget that is queued in the scrub queue
  // 调度器从这里读取可复制的队列项。
  const SchedEntry& queued_element() const { return sched_info; }

  // 判断是否按深巡检的规则选择配置和行为。
  bool is_deep() const { return sched_info.level == scrub_level_t::deep; }

  // 识别只安排浅巡检的目标。
  bool is_shallow() const { return sched_info.level == scrub_level_t::shallow; }

  // 失败重排时用级别找回作业内对应的目标。
  scrub_level_t level() const { return sched_info.level; }

  // 由具体紧急度决定哪些检查可豁免。
  urgency_t urgency() const { return sched_info.urgency; }

  /**
   * a loose definition of 'high priority' scrubs. Can only be used for
   * logs and user messages. Actual scheduling decisions should be based
   * on the 'urgency' attribute and its fine-grained characteristics.
   */
  bool is_high_priority() const
  {
    return urgency() != urgency_t::periodic_regular;
  }

  // 最近有过推迟记录时返回真，即便此刻已到重试时间。
  bool was_delayed() const { return sched_info.last_issue != delay_cause_t::none; }

  /// provides r/w access to the scheduling sub-object
  // 修改的是 PG 内的原件，队列中的旧副本需由调用方更新。
  SchedEntry& sched_info_ref() { return sched_info; }
};



// 一个作业跟随一个 PG，分别保留下一次浅巡检与深巡检的计划。
class ScrubJob {
 public:
  /// pg to be scrubbed
  // 两个目标共用的分片标识，也是整组出队的键。
  spg_t pgid;

  /// the OSD id (for the log)
  // 本地 OSD 编号，和 PG 的分片编号含义不同。
  int whoami;

  /*
   * the schedule for the next scrub at the specific level. Also - the
   * urgency and characteristics of the scrub (e.g. - high priority,
   * must-repair, ...)
   */
  // 浅巡检按最近一次巡检时间排期。
  SchedTarget shallow_target;
  // 深巡检单独跟踪最近一次深度检查。
  SchedTarget deep_target;

  /**
   * Set whenever the PG scrubs are managed by the OSD (i.e. - from becoming
   * an active Primary till the end of the interval).
   */
  // 主 PG 纳入本机调度后置位，正在执行时仍可保持注册。
  bool registered{false};

  /// how the last attempt to scrub this PG ended
  // 作业级字段独立于单个目标，失败退避实际写入目标内的记录。
  delay_cause_t last_issue{delay_cause_t::none};

  /**
   * the scrubber is waiting for locked objects to be unlocked.
   * Set after a grace period has passed.
   */
  // 等待对象解锁超过宽限期后才标记为长时间阻塞。
  bool blocked{false};
  // 告警触发时记下进入等待的时刻，计算阻塞时长时也算上宽限期。
  utime_t blocked_since{};

  // 经典 OSD 借用此上下文读取按原因区分的重试配置。
  CephContext* cct;

  /// random generator for the randomization of the scrub times
  /// \todo consider using one common generator in the OSD service
  // 创建作业时为本地随机引擎提供种子。
  std::random_device random_dev;
  // 深浅排期共用该作业的随机序列。
  std::mt19937 random_gen;

// 两种构造入口都绑定本机和 PG，经典 OSD 还需传入配置上下文。
#ifdef WITH_CRIMSON
  ScrubJob(const spg_t& pg, int node_id);
#else
  ScrubJob(CephContext* cct, const spg_t& pg, int node_id);
#endif

  /**
   * returns a possible reference to the earliest target that is eligible. If
   * both the shallow and the deep targets have their n.b. in the future,
   * nullopt is returned.
   */
  // 返回已到期目标的可写引用，两项都要等待时返回空。
  std::optional<std::reference_wrapper<SchedTarget>> earliest_eligible(
      utime_t scrub_clock_now);
  // 只读查询也以调用方提供的同一时刻检查两项。
  std::optional<std::reference_wrapper<const SchedTarget>> earliest_eligible(
      utime_t scrub_clock_now) const;

  /**
   * the target with the earliest 'not-before' time (i.e. - assuming
   * both targets are in the future).
   * \attn: might return the wrong answer if both targets are eligible.
   * If a need arises, a version that accepts the current time as a parameter
   * should be added. Then - a correct determination can be made for
   * all cases.
   */
  // 无当前时刻时只能按未来目标的规则找最早下限。
  const SchedTarget& earliest_target() const;
  // 可写版本允许调整选中的计划，不检查它是否到期。
  SchedTarget& earliest_target();

  /**
   * the target that will be scrubbed first. Basically - used
   * cmp_entries() to determine the order of the two targets.
   * Which means: if only one of the targets is eligible, it will be returned.
   * If both - the one with the highest priority -> level -> target time.
   * Otherwise - the one with the earliest not-before.
   */
  // 两项均到期时实际先比紧急度，再比原计划时间，最后才比较级别和下限。
  const SchedTarget& earliest_target(utime_t scrub_clock_now) const;
  // 返回排序靠前的原件，即使两项都在未来也有结果。
  SchedTarget& earliest_target(utime_t scrub_clock_now);

  /// the not-before of our earliest target (either shallow or deep)
  // 返回深浅两项中更早的可执行下限。
  utime_t get_sched_time() const;

  std::string_view state_desc() const
  {
    return registered ? (is_queued() ? "queued" : "registered")
		      : "not-registered";
  }

  // 按级别取得原件，供强制请求或中止恢复修改。
  SchedTarget& get_target(scrub_level_t s_or_d);

  /**
   * Given a proposed time for the next scrub, and the relevant
   * configuration, adjust_schedule() determines the actual target time
   * and the 'not_before' time for the scrub.
   * The new values are updated into the scrub-job.
   *
   * Specifically:
   * - for high-priority scrubs: the 'not_before' is set to the
   *   (untouched) proposed target time.
   * - for regular scrubs: the proposed time is adjusted (delayed) based
   *   on the configuration; the n.b. is reset to the target.
   */
  // 以最近巡检时间为基准重排周期浅巡检，保留指定任务的原计划。
  void adjust_shallow_schedule(
    utime_t last_scrub,
    const Scrub::sched_conf_t& app_conf);

  // 深巡检独立使用深巡检历史和正态分布参数。
  void adjust_deep_schedule(
    utime_t last_deep,
    const Scrub::sched_conf_t& app_conf);

  /**
   * For the level specified, set the 'not-before' time to 'now+delay',
   * so that this scrub target would not be retried before the required
   * delay seconds have passed.
   * The delay is determined based on the 'cause' parameter.
   * The 'last_issue' is updated to the cause of the delay.
   * \returns a reference to the target that was modified.
   */
  // 从当前时刻与已有下限中较晚者起算退避，返回被修改的目标。
  [[maybe_unused]] SchedTarget& delay_on_failure(
      scrub_level_t level,
      delay_cause_t delay_cause,
      utime_t scrub_clock_now);

  /**
   * the operator requested a scrub (shallow, deep or repair).
   * Set the selected target to the requested urgency, adjusting scheduling
   * parameters.
   */
  // 指定级别立即具备时间资格，显式修复另有更高紧急度。
  void operator_forced(scrub_level_t s_or_d, scrub_type_t scrub_type);

  /**
   * calculate a time offset large enough, so that once the relevant
   * last-scrub timestamp is forced back by this amount, the PG is
   * eligible for a periodic scrub of the specified level.
   * Used by the scrubber upon receiving a 'fake a scheduled scrub' request
   * from the operator.
   */
  // 返回足以让周期目标到期的回拨秒数，供调用方调整历史时间。
  double guaranteed_offset(
      scrub_level_t s_or_d,
      const Scrub::sched_conf_t& app_conf);

  // 仅查询本机是否管理该 PG 的巡检。
  bool is_registered() const { return registered; }

  /// are any of our two SchedTargets queued in the scrub queue?
  // 任一目标标记在队即返回真。
  bool is_queued() const;

  /// mark both targets as queued / not queued
  // 整组撤下后同步本地记录，函数本身不操作队列。
  void clear_both_targets_queued();
  // 两项交给调度器后同步标记在队。
  void set_both_targets_queued();

  /**
   * a text description of the "scheduling intentions" of this PG:
   * are we already scheduled for a scrub/deep scrub? when?
   */
  std::string scheduling_state(utime_t now_is) const;

  std::ostream& gen_prefix(std::ostream& out, std::string_view fn) const;
  std::string log_msg_prefix;



 /*
 * Restrictions and limitations that apply to each urgency level:
 * -------------------------------------------------------------
 * Some types of scrubs are exempt from some or all of the preconditions and
 * limitations that apply to regular scrubs. The following table
 * details the specific set of exemptions per 'urgency' level:
 *
 * The relevant limitations are:
 * - reservation: the scrub must reserve replicas;
 * - dow/time: the scrub must adhere to the allowed days-of-week/hours;
 * - ext-sleep: if initiated during allowed hours, the scrub is penalized
 *   if continued into the forbidden times, by having a longer sleep time;
 *   (note that this is only applicable to the wq scheduler).
 * - load: the scrub must not be initiated if the OSD is under heavy CPU load;
 * - trims: the scrub must not be initiated if the OSD has too many snap-trim
 *   jobs pending;
 * - noscrub: the scrub is aborted if the 'noscrub' flag (or the
 *  'nodeep-scrub' flag for deep scrubs) is set;
 * - randomization: the scrub's target time is extended by a random
 *   duration. This only applies to periodic scrubs.
 * - configuration changes: the target time may be modified following
 *   a change in the configuration. This only applies to periodic scrubs.
 * - max-scrubs: the scrub must not be initiated if the OSD is already
 *   scrubbing too many PGs (the 'osd_max_scrubs' limit).
 * - backoff: the scrub must not be initiated this tick if a dice roll
 *   failed.
 * - recovery: the scrub must not be initiated if the OSD is currently
 *   recovering PGs.
 *
 * The following table summarizes the limitations in effect per urgency level:
 *
 *  +------------+---------+--------------+---------+----------+-------------+
 *  | limitation |  must-  | after-repair |repairing| operator | must-repair |
 *  |            |  scrub  |(aft recovery)|(errors) | request  |             |
 *  +------------+---------+--------------+---------+----------+-------------+
 *  | reservation|    yes  |      no      |    no   |     no   |      no     |
 *  | dow/time   |    yes  |      yes     |    no   |     no   |      no     |
 *  | ext-sleep  |    no   |      no      |    no   |     no   |      no     |
 *  | load       |    yes  |      no      |    no   |     no   |      no     |
 *  | trims      |    yes  |      yes     |    no   |     no   |      no     |
 *  | noscrub    |    yes  |      no      |    no   |     no   |      no     |
 *  | max-scrubs |    yes  |      yes     |    Yes  |     no   |      no     |
 *  | backoff    |    yes  |      no      |    no   |     no   |      no     |
 *  | recovery   |    yes  |      yes     |    Yes  |     no   |      no     |
 *  +------------+---------+--------------+---------+----------+-------------+
 */

  // a set of helper functions for determining, for each urgency level, what
  // restrictions and limitations apply to that level.

  // 判断是否受禁止浅巡检或深巡检的标志约束。
  static bool observes_noscrub_flags(urgency_t urgency);

  // 判断是否必须处在配置的巡检时段内才能启动。
  static bool observes_allowed_hours(urgency_t urgency);

  // 判断跨出允许时段后是否延长块间休眠。
  static bool observes_extended_sleep(urgency_t urgency);

  // 判断主机负载过高时是否应推迟启动。
  static bool observes_load_limit(urgency_t urgency);

  // 判断 OSD 积压的快照清理任务是否限制本目标。
  static bool observes_trims_load(urgency_t urgency);

  // 判断主 PG 是否需要先向副本逐个预留资源。
  static bool requires_reservation(urgency_t urgency);

  // 判断是否从历史时间重新抽取周期偏移。
  static bool requires_randomization(urgency_t urgency);

  // 判断是否受本机同时巡检数量上限约束。
  static bool observes_max_concurrency(urgency_t urgency);

  // 判断本轮调度随机退让时是否跳过该任务。
  static bool observes_random_backoff(urgency_t urgency);

  // 判断恢复期间的巡检限制是否适用。
  static bool observes_recovery(urgency_t urgency);

  // translating the 'urgency' into scrub behavior traits

  // 判断是否达到管理员请求级别，函数本身不执行入队。
  static bool has_high_queue_priority(urgency_t urgency);

  // 查询紧急度本身是否已携带修复意图。
  static bool is_repair_implied(urgency_t urgency);

  // 判断该类巡检能否参与自动修复，实际启用还取决于调用方。
  static bool is_autorepair_allowed(urgency_t urgency);

  /**
   * should we cancel the repair if the number of damaged objects
   * exceeds the configured limit ('osd_scrub_auto_repair_num_errors')?
   * This does not apply to any repair that was operator-initiated.
   */
  // 判断损坏对象过多时是否应取消修复。
  static bool is_repairs_count_limited(urgency_t urgency);
};
}  // namespace Scrub

namespace std {
std::ostream& operator<<(std::ostream& out, const Scrub::ScrubJob& pg);
}  // namespace std

namespace fmt {

template <>
struct formatter<Scrub::sched_params_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const Scrub::sched_params_t& pm, FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(), "proposed:{:s},must:{:c}", pm.proposed_time,
	pm.is_must == Scrub::must_scrub_t::mandatory ? 'y' : 'n');
  }
};

template <>
struct formatter<Scrub::SchedTarget> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const Scrub::SchedTarget& st, FormatContext& ctx) const
  {
     return fmt::format_to(
 	ctx.out(), "{},q:{:c},issue:{}", st.sched_info,
 	st.queued ? '+' : '-', st.sched_info.last_issue);
  }
};

template <>
struct formatter<Scrub::ScrubJob> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const Scrub::ScrubJob& sjob, FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(), "pg[{}]:sh:{}/dp:{}<{}>",
	sjob.pgid, sjob.shallow_target, sjob.deep_target, sjob.state_desc());
  }
};

template <>
struct formatter<Scrub::sched_conf_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const Scrub::sched_conf_t& cf, FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(),
	"periods:s:{},d:{},iv-ratio:{},deep-rand:{},on-inv:{}",
	cf.shallow_interval, cf.deep_interval,
	cf.interval_randomize_ratio, cf.deep_randomize_ratio,
	cf.mandatory_on_invalid);
  }
};
}  // namespace fmt

#ifdef WITH_CRIMSON
namespace crimson::osd::scrub {
using namespace ::Scrub;
}
#endif
