// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./osd_scrub.h"

#include "osd/OSD.h"
#include "osd/osd_perf_counters.h"
#include "osdc/Objecter.h"

#include "pg_scrubber.h"
#include "common/debug.h"

using namespace ::std::chrono;
using namespace ::std::chrono_literals;
using namespace ::std::literals;
using schedule_result_t = Scrub::schedule_result_t;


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

// 让资源账本与候选队列共用当前 OSD 的配置和服务环境。
OsdScrub::OsdScrub(
    CephContext* cct,
    Scrub::ScrubSchedListener& osd_svc,
    const ceph::common::ConfigProxy& config)
    : cct{cct}
    , m_osd_svc{osd_svc}
    , conf{config}
    // 账本经回调借用本实例输出消息，队列另行管理待执行的调度项。
    , m_resource_bookkeeper{[this](std::string msg) { log_fwd(msg); }, conf}
    , m_queue{cct, m_osd_svc}
    , m_log_prefix{fmt::format("osd.{} osd-scrub:", m_osd_svc.get_nodeid())}
{
  create_scrub_perf_counters();
}

// 注销本实例创建的计数器，避免上下文继续引用已释放的对象。
OsdScrub::~OsdScrub()
{
  destroy_scrub_perf_counters();
}

std::ostream& OsdScrub::gen_prefix(std::ostream& out, std::string_view fn) const
{
  if (fn.starts_with("operator")) {
    // it's a lambda, and __func__ is not available
    return out << m_log_prefix;
  } else {
    return out << m_log_prefix << fn << ": ";
  }
}

void OsdScrub::dump_scrubs(ceph::Formatter* f) const
{
  ceph_assert(f != nullptr);
  Formatter::ArraySection all_scrubs_section{*f, "scrubs"sv};

  // the targets waiting in the scrub queue (the queue lock is held only
  // for the duration of this call)
  m_queue.dump_queued_scrub_targets(*f);

  // followed by the targets that are being scrubbed. Those are not in
  // the scrub queue.
  // Note that the two sets are sampled separately (and under two
  // different locks). A PG that is just now starting or completing a scrub
  // session might, on rare occasions, be listed as both queued and active,
  // or not be listed at all.
  for (const auto& e : m_resource_bookkeeper.get_active_scrubs()) {
    Formatter::ObjectSection job_section{*f, "scrub"sv};
    e.dump(*f);
    f->dump_bool("eligible", true);
    f->dump_bool("queued", false);
    f->dump_bool("active", true);
  }
}

void OsdScrub::dump_scrub_reservations(ceph::Formatter* f) const
{
  m_resource_bookkeeper.dump_scrub_reservations(f);
  Formatter::ObjectSection rmt_section{*f, "remote_scrub_reservations"sv};
  m_osd_svc.get_scrub_reserver().dump(f);
}

void OsdScrub::log_fwd(std::string_view text)
{
  dout(20) << text << dendl;
}

// 为这一轮调度抽取一次随机退避结果，所有候选共享同一结果。
bool OsdScrub::scrub_random_backoff() const
{
  // 命中配置概率时设置退避条件，是否跳过具体候选由其紧急度决定。
  if (random_bool_with_probability(conf->osd_scrub_backoff_ratio)) {
    dout(20) << fmt::format(
		    "lost coin flip, randomly backing off (ratio: {:.3f})",
		    conf->osd_scrub_backoff_ratio)
	     << dendl;
    return true;  // backing off
  }
  return false;
}

void OsdScrub::debug_log_all_jobs() const
{
  m_queue.for_each_job([this](const Scrub::SchedEntry& sj) {
    dout(20) << fmt::format("\tscrub-queue jobs: {}", sj) << dendl;
  }, 20);
}


// 活动 OSD 每次定时调度至多尝试启动一个 PG 的一次巡检。
void OsdScrub::initiate_scrub(bool is_recovery_active)
{
  if (auto blocked_pgs = get_blocked_pgs_count(); blocked_pgs > 0) {
    // some PGs managed by this OSD were blocked by a locked object during
    // scrub. This means we might not have the resources needed to scrub now.
    dout(10)
	<< fmt::format(
	       "PGs are blocked while scrubbing due to locked objects ({} PGs)",
	       blocked_pgs)
	<< dendl;
  }

  {
    auto stqt = m_osd_svc.get_snap_trim_queue_total();
    dout(20) << fmt::format("snap_trim_queue_total: {}", stqt) << dendl;
  }

  // 固定本轮时刻，让允许时段判断、队列到期迁移和逐项检查使用同一时间。
  const utime_t scrub_time = ceph_clock_now();

  // check the OSD-wide environment conditions (scrub resources, time, etc.).
  // These may restrict the type of scrubs we are allowed to start, or just
  // prevent us from starting any non-operator-initiated scrub at all.
  // 先收集全机限制，避免扫描候选时为每一项重新采样或抽签。
  const auto env_restrictions =
      restrictions_on_scrubbing(is_recovery_active, scrub_time);

  dout(10) << fmt::format(
		  "scrub scheduling (@tick) starts. "
		  "time now:{:s}, recovery is active?:{} restrictions:{}",
		  scrub_time, is_recovery_active, env_restrictions)
	   << dendl;

  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>() &&
      !env_restrictions.max_concurrency_reached &&
      !env_restrictions.random_backoff_active) {
    debug_log_all_jobs();
  }

  // 从已到期目标中取走首个通过限制检查的副本，此时尚未锁住 PG。
  auto candidate = m_queue.pop_ready_entry(
      is_sched_target_eligible, env_restrictions, scrub_time);
  // 没有符合条件的目标就结束本轮，未选中项保留在队列里。
  if (!candidate) {
    dout(20) << "no PGs are ready for scrubbing" << dendl;
    return;
  }

  // 出队后只尝试这个候选，本轮失败不会继续选取下一个 PG。
  switch (initiate_a_scrub(*candidate, env_restrictions)) {
    // 目标状态不符和全机资源不足都在此结束尝试，是否延期重排由 PG 侧决定。
    case schedule_result_t::target_specific_failure:
    case schedule_result_t::osd_wide_failure:
      // No scrub this tick.
      // someone else will requeue the target, if needed.
      break;

    // 启动成功表示 PG 已排入巡检工作，副本扫描和结果核对仍在后面。
    case schedule_result_t::scrub_initiated:
      dout(20) << fmt::format("scrub initiated for pg[{}]", candidate->pgid)
	       << dendl;
      break;
  }
}


/*
 * Note: only checking those conditions that are frequent, and should not cause
 * a queue reshuffle.
 */
// 在队列锁内仅依据调度副本和本轮限制判断，PG 实时状态留到出队后复查。
bool OsdScrub::is_sched_target_eligible(
    const Scrub::SchedEntry& e,
    const Scrub::OSDRestrictions& r,
    utime_t time_now)
{
  using ScrubJob = Scrub::ScrubJob;
  // 最早执行时间对所有紧急度生效，时钟回拨时也不能提前放行。
  if (e.schedule.not_before > time_now) {
    return false;
  }
  // 本机并发已满时，低于操作员请求级别的目标需等待名额。
  if (r.max_concurrency_reached &&
      ScrubJob::observes_max_concurrency(e.urgency)) {
    return false;
  }
  // 随机退避只拦截普通周期巡检和 must_scrub 级别的目标。
  if (r.random_backoff_active &&
      ScrubJob::observes_random_backoff(e.urgency)) {
    return false;
  }
  // 允许时段之外，达到 repairing 级别的目标可越过时段限制。
  if (r.restricted_time && ScrubJob::observes_allowed_hours(e.urgency)) {
    return false;
  }
  // 负载过高不阻止 after_repair 及更紧急的巡检。
  if (r.cpu_overloaded && ScrubJob::observes_load_limit(e.urgency)) {
    return false;
  }
  // 这里检查全机快照清理积压，即使通过，PG 仍须检查自身清理状态。
  if (r.overload_of_snap_trimming &&
      ScrubJob::observes_trims_load(e.urgency)) {
    return false;
  }
  // 恢复期间的限制只约束低于操作员请求级别的目标。
  if (r.recovery_in_progress && ScrubJob::observes_recovery(e.urgency)) {
    return false;
  }
  // 通过筛选只获得出队资格，此处并未预留本地或远端资源。
  return true;
}


// 将影响本轮调度的各项条件分别记录，供不同紧急度按需检查。
Scrub::OSDRestrictions OsdScrub::restrictions_on_scrubbing(
    bool is_recovery_active,
    utime_t scrub_clock_now) const
{
  Scrub::OSDRestrictions env_conditions;

  // some "environmental conditions" prevent all but specific types
  // (urgency levels) of scrubs

  // 只查询当前并发余量，实际预约时资源账本还要在锁内重新判断。
  if (!m_resource_bookkeeper.can_inc_scrubs()) {
    // our local OSD is already running too many scrubs
    dout(15) << "OSD cannot inc scrubs" << dendl;
    env_conditions.max_concurrency_reached = true;

  // 并发检查通过才抽取退避结果，两个限制不会同时由本次检查置位。
  } else if (scrub_random_backoff()) {
    // dice-roll says we should not scrub now
    dout(15) << "Lost on the dice. Regular scheduled scrubs are not permitted."
	     << dendl;
    env_conditions.random_backoff_active = true;
  }

  // 只有恢复正在进行且配置不允许同时巡检时才启用恢复限制。
  if (is_recovery_active && !conf->osd_scrub_during_recovery) {
    dout(15) << "recovery in progress. Operator-initiated scrubs only."
	     << dendl;
    env_conditions.recovery_in_progress = true;
  }

  // 把时间窗口和负载的放行结果取反，统一表示当前是否受限。
  env_conditions.restricted_time = !scrub_time_permit(scrub_clock_now);
  env_conditions.cpu_overloaded = !scrub_load_below_threshold();
  // 读取以排队条目数计的全机快照清理上限，零表示关闭此项限制。
  const auto snaptrims_limit =
      cct->_conf.get_val<uint64_t>("osd_scrub_queued_snaptrims_limit");
  // 本机各主 PG 的缓存队列长度之和严格超过上限才限流，等于上限仍可通过。
  env_conditions.overload_of_snap_trimming =
      (snaptrims_limit > 0) &&
      (m_osd_svc.get_snap_trim_queue_total() > snaptrims_limit);

  return env_conditions;
}


// 在不持有队列锁的情况下查找并锁住候选 PG，将启动决定交给该 PG。
Scrub::schedule_result_t OsdScrub::initiate_a_scrub(
    const Scrub::SchedEntry& candidate,
    Scrub::OSDRestrictions restrictions)
{
  dout(20) << fmt::format(
		  "trying pg[{}] (target:{})", candidate.pgid, candidate)
	   << dendl;

  // we have a candidate to scrub. We need some PG information to
  // know if scrubbing is allowed

  // 从出队到查找之间 PG 可能被移除，成功返回的包装对象负责离开作用域时解锁。
  auto locked_pg = m_osd_svc.get_locked_pg(candidate.pgid);
  // 无法取得 PG 时没有可更新的原始目标，按单个候选失败返回。
  if (!locked_pg) {
    // the PG was dequeued in the short timespan between querying the
    // scrub queue - and now.
    dout(5) << fmt::format("pg[{}] not found", candidate.pgid) << dendl;
    return Scrub::schedule_result_t::target_specific_failure;
  }

  // note: the 'candidate' (a SchedEntry, identifying PG & level)
  // was already dequeued. The "original" scrub job cannot be accessed from
  // here directly. Thus - we leave it to start_scrubbing() (via a call
  // to PgScrubber::start_scrub_session()) to mark it as dequeued.
  // 持 PG 锁进入启动路径，按级别定位原目标并复核主角色、清理状态和本地名额。
  return locked_pg->pg()->start_scrubbing(candidate, restrictions);
}


// 调度配置变化后，逐个通知仍能找到的排队 PG 重算计划。
void OsdScrub::on_config_change()
{
  // 同时收集已到期和未到期项，按 PG 去重并在取 PG 锁前释放队列锁。
  auto to_notify = m_queue.get_pgs(
      [](const Scrub::SchedEntry& sj, bool) -> bool { return true; });

  // 每轮只持有当前 PG 的锁，避免把多个 PG 的重排串在同一临界区。
  for (const auto& p : to_notify) {
    dout(30) << fmt::format("rescheduling pg[{}] scrubs", p) << dendl;
    // 候选集合只是先前的快照，需按标识重新取得带锁的 PG。
    auto locked_pg = m_osd_svc.get_locked_pg(p);
    // 已消失的 PG 直接跳过，继续通知其余候选。
    if (!locked_pg)
      continue;

    dout(15) << fmt::format(
		    "updating scrub schedule on {}",
		    (locked_pg->pg())->get_pgid())
	     << dendl;
    // PG 可在持有自身锁时更新队列，调用返回后本轮的包装对象随即解锁。
    locked_pg->pg()->on_scrub_schedule_input_change();
  }
}


// ////////////////////////////////////////////////////////////////////////// //
// CPU load tracking and related

// 刷新负载计算的分母，并向调用方返回未经归一化的一分钟平均负载。
std::optional<double> OsdScrub::update_load_average()
{
  // cache the number of CPUs
  // 在线 CPU 数查询失败或为零时按一计算，后续除法不会使用零分母。
  loadavg_cpu_count = std::max(sysconf(_SC_NPROCESSORS_ONLN), 1L);

  double loadavg;
  // 未取到一个样本时仅返回空值，已经刷新的 CPU 数仍然保留。
  if (getloadavg(&loadavg, 1) != 1) {
    return std::nullopt;
  }
  return loadavg;
}


// 调度当下重新采样一分钟负载，按最近缓存的在线 CPU 数归一化。
bool OsdScrub::scrub_load_below_threshold() const
{
  // fetch an up-to-date load average.
  // For the number of CPUs - rely on the last known value, fetched in the
  // 'heartbeat' thread.
  double loadavg;
  // 此处采样失败以零负载继续比较，与更新接口返回空值的约定不同。
  if (getloadavg(&loadavg, 1) != 1) {
    loadavg = 0;
  }

  // 将整机平均负载折算为每个 CPU 的负载，阈值并非百分比。
  const double loadavg_per_cpu = loadavg / loadavg_cpu_count;
  // 只有严格低于配置阈值才放行，恰好相等也会设置过载限制。
  if (loadavg_per_cpu < conf->osd_scrub_load_threshold) {
    dout(20) << fmt::format(
		    "loadavg per cpu {:.3f} < max {:.3f} (#CPUs:{}) = yes",
		    loadavg_per_cpu, conf->osd_scrub_load_threshold,
		    loadavg_cpu_count)
	     << dendl;
    return true;
  }

  dout(5) << fmt::format(
		  "loadavg {:.3f} >= max {:.3f} (#CPUs:{}) = no",
		  loadavg_per_cpu, conf->osd_scrub_load_threshold,
		  loadavg_cpu_count)
	   << dendl;
  return false;
}


// ////////////////////////////////////////////////////////////////////////// //

// checks for half-closed ranges. Modify the (p<till)to '<=' to check for
// closed.
// 在循环的星期或小时范围中判断左闭右开区间，允许跨周或跨午夜。
static inline bool isbetween_modulo(int64_t from, int64_t till, int p)
{
  // the 1st condition is because we have defined from==till as "always true"
  // 两端相等时全放行，跨界时允许大于等于起点或严格小于终点的值。
  return (till == from) || ((till >= from) ^ (p >= from) ^ (p < till));
}

// 同时满足本地星期窗口和小时窗口才允许按常规时段调度。
bool OsdScrub::scrub_time_permit(utime_t now) const
{
  // 取秒级时间转换为本地日历，星期和小时来自同一个采样点。
  const time_t tt = now.sec();
  tm bdt;
  localtime_r(&tt, &bdt);

  // 按本地星期编号判断，星期日为零。
  bool day_permits = isbetween_modulo(
      conf->osd_scrub_begin_week_day, conf->osd_scrub_end_week_day,
      bdt.tm_wday);
  // 星期不符合时直接拒绝，小时窗口不能单独放行。
  if (!day_permits) {
    dout(20) << fmt::format(
		    "should run between week day {} - {} now {} - no",
		    conf->osd_scrub_begin_week_day,
		    conf->osd_scrub_end_week_day, bdt.tm_wday)
	     << dendl;
    return false;
  }

  // 在允许的星期内再核对小时，结束小时本身不计入窗口。
  bool time_permits = isbetween_modulo(
      conf->osd_scrub_begin_hour, conf->osd_scrub_end_hour, bdt.tm_hour);
  dout(20) << fmt::format(
		  "should run between {} - {} now {} = {}",
		  conf->osd_scrub_begin_hour, conf->osd_scrub_end_hour,
		  bdt.tm_hour, (time_permits ? "yes" : "no"))
	   << dendl;
  return time_permits;
}


// 为已经启动的巡检计算相邻分块间的等待时间，不在此阻塞线程。
std::chrono::milliseconds OsdScrub::scrub_sleep_time(
    utime_t t_now,
    bool scrub_respects_ext_sleep) const
{
  // 常规配置以秒计，乘千后截为整数毫秒，负值按零处理。
  const milliseconds regular_sleep_period =
      milliseconds{int64_t(std::max(0.0, 1'000 * conf->osd_scrub_sleep))};

  // 不遵守延长休眠的目标直接用常规值，其他目标在允许时段内也用常规值。
  if (!scrub_respects_ext_sleep || scrub_time_permit(t_now)) {
    return regular_sleep_period;
  }

  // relevant if scrubbing started during allowed time, but continued into
  // forbidden hours
  // 窗口外将延长休眠配置从秒换算成毫秒。
  const milliseconds extended_sleep =
      milliseconds{int64_t(1'000 * conf->osd_scrub_extended_sleep)};
  dout(20) << fmt::format(
		  "scrubbing started during allowed time, but continued into "
		  "forbidden hours. regular_sleep_period {} extended_sleep {}",
		  regular_sleep_period, extended_sleep)
	   << dendl;
  // 取两者较大值，避免延长配置反而缩短常规等待。
  return std::max(extended_sleep, regular_sleep_period);
}


// ////////////////////////////////////////////////////////////////////////// //
// scrub-related performance counters

void OsdScrub::create_scrub_perf_counters()
{
  auto idx = perf_counters_indices.begin();
  // create a separate set for each pool type & scrub level
  for (const auto& label : perf_labels) {
    PerfCounters* counters = build_scrub_labeled_perf(cct, label);
    ceph_assert(counters);
    cct->get_perfcounters_collection()->add(counters);
    m_perf_counters[*(idx++)] = counters;
  }
}

void OsdScrub::destroy_scrub_perf_counters()
{
  for (const auto& [label, counters] : m_perf_counters) {
    std::ignore = label;
    cct->get_perfcounters_collection()->remove(counters);
    delete counters;
  }
  m_perf_counters.clear();
}

PerfCounters* OsdScrub::get_perf_counters(int pool_type, scrub_level_t level)
{
  return m_perf_counters[pc_index_t{level, pool_type}];
}

// ////////////////////////////////////////////////////////////////////////// //
// forwarders to the queue


// 将 PG 作业的两个调度目标一起交给本机队列登记。
void OsdScrub::enqueue_scrub_job(const Scrub::ScrubJob& sjob)
{
  m_queue.enqueue_scrub_job(sjob);
}

// 单个目标延期或紧急度改变后，只把该目标的新调度副本入队。
void OsdScrub::enqueue_target(const Scrub::SchedTarget& trgt)
{
  m_queue.enqueue_target(trgt);
}

// 按 PG 和级别移除旧副本，另一目标可以继续排队。
void OsdScrub::dequeue_target(spg_t pgid, scrub_level_t s_or_d)
{
  m_queue.dequeue_target(pgid, s_or_d);
}

// 整个 PG 暂停参与调度时一次撤下它的全部候选。
void OsdScrub::remove_from_osd_queue(spg_t pgid)
{
  m_queue.remove_from_osd_queue(pgid);
}

// 为已选目标尝试占用本地资源，返回对象的生命周期决定名额何时归还。
std::unique_ptr<Scrub::LocalResourceWrapper> OsdScrub::inc_scrubs_local(
    bool is_high_priority,
    const Scrub::SchedEntry& active_target)
{
  // 账本在资源锁内检查优先级和余量并登记活动目标，普通请求满额时返回空指针。
  return m_resource_bookkeeper.inc_scrubs_local(
      is_high_priority, active_target);
}

// 将 PG 端的对象锁等待登记到 OSD 级计数中。
void OsdScrub::mark_pg_scrub_blocked(spg_t blocked_pg)
{
  m_queue.mark_pg_scrub_blocked(blocked_pg);
}

// PG 解除阻塞时只扣回阻塞计数，不替代预约对象的析构。
void OsdScrub::clear_pg_scrub_blocked(spg_t blocked_pg)
{
  m_queue.clear_pg_scrub_blocked(blocked_pg);
}

// 汇总已标记阻塞的 PG 数量，供调度时观察名额占用情况。
int OsdScrub::get_blocked_pgs_count() const
{
  return m_queue.get_blocked_pgs_count();
}
