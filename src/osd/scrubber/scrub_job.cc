// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrub_job.h"

#ifdef WITH_CRIMSON
#include "crimson/osd/scrub/pg_scrubber.h"
#include "crimson/common/log.h"
#else
#include "common/debug.h"
#include "pg_scrubber.h"
#endif
#include "common/Formatter.h"

#ifdef WITH_CRIMSON
#define get_conf() crimson::common::local_conf()
SET_SUBSYS(osd);
#define CRIMSON_LOG_PREFIX(...) LOG_PREFIX(__VA_ARGS__)
#define CRIMSON_DEBUG(...) DEBUG(__VA_ARGS__)
using namespace crimson::osd::scrub;
#else
#define get_conf() cct->_conf
#define CRIMSON_LOG_PREFIX(...)
#undef CRIMSON_DEBUG
#define CRIMSON_DEBUG(...) dout(10) << fmt::format(__VA_ARGS__) << dendl
#endif
using must_scrub_t = Scrub::must_scrub_t;
using sched_params_t = Scrub::sched_params_t;
using OSDRestrictions = Scrub::OSDRestrictions;
using sched_conf_t = Scrub::sched_conf_t;
using scrub_schedule_t = Scrub::scrub_schedule_t;
using ScrubJob = Scrub::ScrubJob;
using namespace std::chrono;

using SchedEntry = Scrub::SchedEntry;

// ////////////////////////////////////////////////////////////////////////// //
// SchedEntry

void SchedEntry::dump(ceph::Formatter& f) const
{
  f.dump_named_fmt("pgid", "{}", pgid);
  f.dump_string("level", level == scrub_level_t::shallow ? "shallow" : "deep");
  f.dump_named_fmt("urgency", "{}", urgency);
  f.dump_named_fmt("sched_time", "{}", schedule.not_before);
  f.dump_named_fmt("orig_sched_time", "{}", schedule.scheduled_at);
  f.dump_named_fmt("last_issue", "{}", last_issue);
  f.dump_bool("forced", urgency >= urgency_t::operator_requested);
}

// ////////////////////////////////////////////////////////////////////////// //
// SchedTarget

using SchedTarget = Scrub::SchedTarget;

// 复用构造默认值重置单个目标，避免把上次请求的紧急度带到下一轮。
void SchedTarget::reset()
{
  // a bit convoluted, but the standard way to guarantee we keep the
  // same set of member defaults as the constructor
  // 先取出不会随排期变化的 PG 和级别，再覆盖整个目标。
  *this = SchedTarget{sched_info.pgid, sched_info.level};
}

// 多个请求落到同一目标时保留其中最紧急的一项。
void SchedTarget::up_urgency_to(urgency_t u)
{
  sched_info.urgency = std::max(sched_info.urgency, u);
}


// ////////////////////////////////////////////////////////////////////////// //
// ScrubJob
#ifndef WITH_CRIMSON
#define dout_subsys ceph_subsys_osd
#undef dout_context
#define dout_context (cct)
#undef dout_prefix
#define dout_prefix _prefix_fn(_dout, this, __func__)

template <class T>
static std::ostream& _prefix_fn(std::ostream* _dout, T* t, std::string fn = "")
{
  return t->gen_prefix(*_dout, fn);
}
#endif
// 两种实现都为同一分片建立独立的深浅计划，并为作业的随机排期引擎播种。
#ifdef WITH_CRIMSON
ScrubJob::ScrubJob(const spg_t& pg, int node_id)
    : pgid{pg}
    , whoami{node_id}
    , shallow_target{pg, scrub_level_t::shallow}
    , deep_target{pg, scrub_level_t::deep}
    , random_gen{random_dev()}
{}
#else
ScrubJob::ScrubJob(CephContext* cct, const spg_t& pg, int node_id)
    : pgid{pg}
    , whoami{node_id}
    , shallow_target{pg, scrub_level_t::shallow}
    , deep_target{pg, scrub_level_t::deep}
    , cct{cct}
    , random_gen{random_dev()}
    , log_msg_prefix{fmt::format("osd.{} scrub-job:pg[{}]:", node_id, pgid)}
{}
#endif
// debug usage only
namespace std {
ostream& operator<<(ostream& out, const ScrubJob& sjob)
{
  return out << fmt::format("{}", sjob);
}
}  // namespace std


// 返回作业内的目标引用，修改会保留到后续重新入队。
SchedTarget& ScrubJob::get_target(scrub_level_t s_or_d)
{
  return (s_or_d == scrub_level_t::deep) ? deep_target : shallow_target;
}


// 只要深浅任一目标仍标记在队，整组就视为在队。
bool ScrubJob::is_queued() const
{
  return shallow_target.queued || deep_target.queued;
}


// 整组撤下时清除两项本地标记，实际移除由调度方完成。
void ScrubJob::clear_both_targets_queued()
{
  shallow_target.queued = false;
  deep_target.queued = false;
}


// 深浅计划一并提交后记录两项都在队。
void ScrubJob::set_both_targets_queued()
{
  shallow_target.queued = true;
  deep_target.queued = true;
}


// 以 PG 最近一次巡检时间为起点，计算浅巡检何时可以参与调度。
void ScrubJob::adjust_shallow_schedule(
    utime_t last_scrub,
    const Scrub::sched_conf_t& app_conf)
{
  CRIMSON_LOG_PREFIX(ScrubJob::adjust_shallow_schedule);
  CRIMSON_DEBUG(
    "at entry: shallow target:{}, conf:{}, last-stamp:{:s}",
    shallow_target, app_conf, last_scrub);

  // 直接更新浅目标，深目标继续使用自己的历史时间。
  auto& sh_times = shallow_target.sched_info.schedule;	// shorthand

  // 只有普通周期任务才覆盖原计划，强制任务保留调用方指定的时刻。
  if (ScrubJob::requires_randomization(shallow_target.urgency())) {
    // 下限先取上次巡检时刻，随后只向后移动。
    utime_t adj_not_before = last_scrub;
    utime_t adj_target = last_scrub;

    // add a random delay to the proposed scheduled time
    // 先完整等待配置的浅巡检间隔，单位为秒。
    adj_target += app_conf.shallow_interval;
    // 在零到一的左闭右开区间均匀取样，让不同 PG 错开执行。
    std::uniform_real_distribution<double> dist{0.0, 1.0};
    double r = dist(random_gen);
    // 比例只作用于额外延迟，不缩短基准间隔。
    adj_target +=
	app_conf.shallow_interval * app_conf.interval_randomize_ratio * r;

    // 选择历史时刻与抽样结果中较晚者作为下限。
    if (adj_not_before < adj_target) {
      adj_not_before = adj_target;
    }
    // 分开保存排序用的原计划和允许重试的下限。
    sh_times.scheduled_at = adj_target;
    sh_times.not_before = adj_not_before;

  } else {

    // the target time is already set. Make sure to reset the n.b.
    // 非周期任务重新对齐指定时间，撤销原先附加的退避。
    sh_times.not_before = sh_times.scheduled_at;
  }

  CRIMSON_DEBUG(
    "adjusted: nb:{:s} target:{:s} ({})", sh_times.not_before,
    sh_times.scheduled_at, state_desc());
}


// 为模拟周期到期计算历史时间应回拨的秒数，无需提高任务紧急度。
double ScrubJob::guaranteed_offset(
    scrub_level_t s_or_d,
    const Scrub::sched_conf_t& app_conf)
{
  // 深巡检的实际偏移截在两倍标准差以内，这里按三倍留余量。
  if (s_or_d == scrub_level_t::deep) {
    // use the sdv of the deep scrub distribution, times 3 (3-sigma...)
    const double sdv = app_conf.deep_interval * app_conf.deep_randomize_ratio;
    // note: the '+10.0' is there just to guarantee inequality if '._ratio' is 0
    // 再加十秒使标准差为零时也能越过到期边界。
    return app_conf.deep_interval + std::abs(3 * sdv) + 10.0;
  }

  // shallow scrub
  // 浅巡检在最大随机延迟之外再多回拨一个基准间隔。
  return app_conf.shallow_interval * (2.0 + app_conf.interval_randomize_ratio);
}

#ifdef WITH_CRIMSON
using PG_Scrubber = crimson::osd::scrub::PGScrubber;
#else
using PG_Scrubber = PgScrubber;
#endif
// 只改管理员选中的目标，后续仍需调度器把它交给主 PG。
void ScrubJob::operator_forced(scrub_level_t s_or_d, scrub_type_t scrub_type)
{
  auto& trgt = get_target(s_or_d);
  // 显式修复比普通手工巡检更紧急，已有更高要求时保留。
  trgt.up_urgency_to(
      (scrub_type == scrub_type_t::do_repair) ? urgency_t::must_repair
					      : urgency_t::operator_requested);
  // 经典 OSD 和 Crimson 都把原计划和执行下限设为同一极早时间戳，清除旧退避。
  trgt.sched_info.schedule.scheduled_at = PG_Scrubber::scrub_must_stamp();
  trgt.sched_info.schedule.not_before = PG_Scrubber::scrub_must_stamp();
}


// 从深浅计划中选出当前可以尝试的优先目标。
std::optional<std::reference_wrapper<SchedTarget>> ScrubJob::earliest_eligible(
    utime_t scrub_clock_now)
{
  // 比较器优先选择已到期项，两个都未到期时仍会给出顺序。
  std::weak_ordering compr = cmp_entries(
      scrub_clock_now, shallow_target.queued_element(),
      deep_target.queued_element());

  // 仅浅目标严格领先时选浅，否则返回深目标的引用。
  auto poss_ret = (compr == std::weak_ordering::less)
		      ? std::ref<SchedTarget>(shallow_target)
		      : std::ref<SchedTarget>(deep_target);
  // 再核对时间下限，排在前面也可能还没到期。
  if (poss_ret.get().sched_info.schedule.not_before <= scrub_clock_now) {
    return poss_ret;
  }
  // 最早的也未到期，本轮没有可执行目标。
  return std::nullopt;
}

// 只读查询沿用相同的时间资格和优先级规则。
std::optional<std::reference_wrapper<const SchedTarget>>
ScrubJob::earliest_eligible(utime_t scrub_clock_now) const
{
  std::weak_ordering compr = cmp_entries(
      scrub_clock_now, shallow_target.queued_element(),
      deep_target.queued_element());

  // 用只读引用保留原目标身份，避免复制后与作业状态脱节。
  auto poss_ret = (compr == std::weak_ordering::less)
		      ? std::cref<SchedTarget>(shallow_target)
		      : std::cref<SchedTarget>(deep_target);
  // 两项都在未来时排除比较器选出的候选。
  if (poss_ret.get().sched_info.schedule.not_before <= scrub_clock_now) {
    return poss_ret;
  }
  return std::nullopt;
}


// 未提供当前时刻时按执行下限选取可修改的目标。
SchedTarget& ScrubJob::earliest_target()
{
  std::weak_ordering compr = cmp_future_entries(
      shallow_target.queued_element(), deep_target.queued_element());
  return (compr == std::weak_ordering::less) ? shallow_target : deep_target;
}

// 只读查询最近的排期，不判断两个已到期目标的执行优先级。
const SchedTarget& ScrubJob::earliest_target() const
{
  std::weak_ordering compr = cmp_future_entries(
      shallow_target.queued_element(), deep_target.queued_element());
  return (compr == std::weak_ordering::less) ? shallow_target : deep_target;
}


// 结合当前时刻排序，调用方可继续修改排在前面的目标。
SchedTarget& ScrubJob::earliest_target(utime_t scrub_clock_now)
{
  std::weak_ordering compr = cmp_entries(scrub_clock_now,
      shallow_target.queued_element(), deep_target.queued_element());
  return (compr == std::weak_ordering::less) ? shallow_target : deep_target;
}

// 只读选择当前领先项，两项均未到期时取下限更早的一项。
const SchedTarget& ScrubJob::earliest_target(utime_t scrub_clock_now) const
{
  std::weak_ordering compr = cmp_entries(scrub_clock_now,
      shallow_target.queued_element(), deep_target.queued_element());
  return (compr == std::weak_ordering::less) ? shallow_target : deep_target;
}


// 取最近允许尝试的时刻，失败退避会影响这个值。
utime_t ScrubJob::get_sched_time() const
{
  return earliest_target().sched_info.schedule.not_before;
}


// 从最近一次深巡检时间独立推算下一次深巡检。
void ScrubJob::adjust_deep_schedule(
    utime_t last_deep,
    const Scrub::sched_conf_t& app_conf)
{
  CRIMSON_LOG_PREFIX(ScrubJob::adjust_deep_schedule);
  CRIMSON_DEBUG(
    "at entry: deep target:{}, conf:{}, last-stamp:{:s}", deep_target,
    app_conf, last_deep);

  auto& dp_times = deep_target.sched_info.schedule;  // shorthand

  // 已指定时刻的高紧急度任务跳过随机采样。
  if (ScrubJob::requires_randomization(deep_target.urgency())) {
    utime_t adj_target = last_deep;

    // add a random delay to the proposed scheduled time
    // 基准秒数乘随机比例得到标准差，采样可早于也可晚于均值。
    const double sdv = app_conf.deep_interval * app_conf.deep_randomize_ratio;
    std::normal_distribution<double> normal_dist{app_conf.deep_interval, sdv};
    // 将间隔限制在均值上下各两个标准差之间。
    auto next_delay = std::clamp(
	normal_dist(random_gen), app_conf.deep_interval - 2 * sdv,
	app_conf.deep_interval + 2 * sdv);
    // 将抽出的相对秒数加到深巡检历史时间上。
    adj_target += next_delay;

    CRIMSON_DEBUG("deep scrubbing: next_delay={:.0f} (interval={:.0f}, "
                  "ratio={:.3f}), adjusted:{:s}",
                  next_delay, app_conf.deep_interval,
                  app_conf.deep_randomize_ratio, adj_target);

    // 新周期没有额外退避，原计划与执行下限一致。
    dp_times.scheduled_at = adj_target;
    dp_times.not_before = adj_target;
  } else {
    // the target time is already set. The n.b. is set to same
    // 沿用已指定的深巡检时间，清掉此前的延迟。
    dp_times.not_before = dp_times.scheduled_at;
  }

  CRIMSON_DEBUG(
    "adjusted: nb:{:s} target:{:s} ({})", dp_times.not_before,
   dp_times.scheduled_at, state_desc());
}


// 只推迟指定级别的执行下限，保留原计划供到期后排序。
SchedTarget& ScrubJob::delay_on_failure(
    scrub_level_t level,
    delay_cause_t delay_cause,
    utime_t scrub_clock_now)
{
  // 未单独配置原因的失败使用通用重试间隔。
  const char* delay_param = "osd_scrub_retry_delay";
  switch (delay_cause) {
    // 禁止巡检标志可能持续生效，按专用间隔复查。
    case delay_cause_t::flags:
      delay_param = "osd_scrub_retry_after_noscrub";
      break;
    // PG 状态不满足启动条件时使用状态重试间隔。
    case delay_cause_t::pg_state:
      delay_param = "osd_scrub_retry_pg_state";
      break;
    // 快照清理运行中或等待清理时，给清理流程留出时间。
    case delay_cause_t::snap_trimming:
      delay_param = "osd_scrub_retry_trimming";
      break;
    // PG 进入新映射区间后按区间变更策略推迟。
    case delay_cause_t::interval:
      delay_param = "osd_scrub_retry_new_interval";
      break;
    // 副本拒绝预留也走默认分支，与本地资源不足、普通中止共用重试间隔。
    case delay_cause_t::local_resources:
    case delay_cause_t::aborted:
    default:
      // for all other possible delay causes: use the default delay
      break;
  }
  // 配置按整秒读取，再转换成可叠加到绝对时间的时长。
  const seconds delay = seconds(get_conf().get_val<int64_t>(delay_param));

  // 另一级别是否也要推迟由调用方依据紧急度决定。
  auto& delayed_target =
      (level == scrub_level_t::deep) ? deep_target : shallow_target;
  // 尚未到期就再次失败时，在已有下限上追加延迟。
  delayed_target.sched_info.schedule.not_before =
      std::max(scrub_clock_now, delayed_target.sched_info.schedule.not_before) +
      utime_t{delay};
  // 记录最后一次推迟原因，供重新调度时识别曾经退避的目标。
  delayed_target.sched_info.last_issue = delay_cause;
  CRIMSON_LOG_PREFIX(ScrubJob::delay_on_failure);
  CRIMSON_DEBUG(
    "delayed {}scrub due to {} for {}s. Updated: {}",
    (level == scrub_level_t::deep ? "deep " : ""), delay_cause,
     delay.count(), delayed_target);

  // 返回已更新的原件，交由调用方决定如何重新入队。
  return delayed_target;
}


std::string ScrubJob::scheduling_state(utime_t now_is) const
{
  // if not registered, not a candidate for scrubbing on this OSD (or at all)
  if (!registered) {
    return "not registered for scrubbing";
  }
  if (!is_queued()) {
    // if not currently queued - we are being scrubbed
    return "scrubbing";
  }

  const auto first_ready = earliest_eligible(now_is);
  if (first_ready) {
    // the target is ready to be scrubbed
    return fmt::format(
	"queued for {}scrub at {:s}",
	(first_ready->get().is_deep() ? "deep " : ""),
	first_ready->get().sched_info.schedule.scheduled_at);
  } else {
    // both targets are in the future
    const auto& nearest = earliest_target();
    return fmt::format(
	"{}scrub scheduled @ {:s} ({:s})", (nearest.is_deep() ? "deep " : ""),
	nearest.sched_info.schedule.not_before,
	nearest.sched_info.schedule.scheduled_at);
  }
}

std::ostream& ScrubJob::gen_prefix(std::ostream& out, std::string_view fn) const
{
  return out << log_msg_prefix << fn << ": ";
}

// a set of static functions to determine, given a scheduling target's urgency,
// what restrictions apply to that target (and what exemptions it has).

// 从修复后复核级别起，禁止巡检的标志不再拦截任务。
bool ScrubJob::observes_noscrub_flags(urgency_t urgency)
{
  return urgency < urgency_t::after_repair;
}

// 修复后复核仍受时间窗口限制，从修复级别起可跳过时段检查。
bool ScrubJob::observes_allowed_hours(urgency_t urgency)
{
  return urgency < urgency_t::repairing;
}

// 仅周期巡检在跨出允许时段后延长休眠。
bool ScrubJob::observes_extended_sleep(urgency_t urgency)
{
  return urgency == urgency_t::periodic_regular;
}

// 负载检查只限制周期巡检和统计失效触发的补查。
bool ScrubJob::observes_load_limit(urgency_t urgency)
{
  return urgency < urgency_t::after_repair;
}

// 修复级别起可忽略全机清理积压，PG 自身的清理状态另行检查。
bool ScrubJob::observes_trims_load(urgency_t urgency)
{
  return urgency < urgency_t::repairing;
}

// 普通周期和必须补查的任务要先取得副本预留。
bool ScrubJob::requires_reservation(urgency_t urgency)
{
  return urgency < urgency_t::after_repair;
}

// 只给周期任务加随机偏移，避免推迟明确指定的请求。
bool ScrubJob::requires_randomization(urgency_t urgency)
{
  return urgency == urgency_t::periodic_regular;
}

// 只有管理员请求及更高级别可绕过本机并发上限。
bool ScrubJob::observes_max_concurrency(urgency_t urgency)
{
  return urgency < urgency_t::operator_requested;
}

// 修复后复核及更紧急的请求免于本轮随机退让。
bool ScrubJob::observes_random_backoff(urgency_t urgency)
{
  return urgency < urgency_t::after_repair;
}

// 后台修复仍受恢复限制，管理员请求起才豁免。
bool ScrubJob::observes_recovery(urgency_t urgency)
{
  return urgency < urgency_t::operator_requested;
}

// 工作队列的高优先级门槛高于普通的非周期任务。
bool ScrubJob::has_high_queue_priority(urgency_t urgency)
{
  return urgency >= urgency_t::operator_requested;
}

// 自动升级的修复与显式修复都携带修复意图。
bool ScrubJob::is_repair_implied(urgency_t urgency)
{
  return urgency == urgency_t::repairing || urgency == urgency_t::must_repair;
}

// 修复后复核不能再次自动修复，白名单中的任务还需满足深巡检及后端配置条件。
bool ScrubJob::is_autorepair_allowed(urgency_t urgency)
{
  // note: 'after-repair' scrubs are not allowed to auto-repair
  return urgency == urgency_t::periodic_regular ||
	 urgency == urgency_t::operator_requested ||
	 urgency == urgency_t::repairing || urgency == urgency_t::must_repair;
}

// 管理员发起的请求不因损坏对象数超过自动修复阈值而受限。
bool ScrubJob::is_repairs_count_limited(urgency_t urgency)
{
  return urgency < urgency_t::operator_requested;
}
