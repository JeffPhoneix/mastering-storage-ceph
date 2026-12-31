// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#include "include/random.h" // for ceph::util::generate_random_number()

#include "crimson/osd/scrub/scrub_scheduler.h"
#include "crimson/osd/shard_services.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
SET_SUBSYS(osd);
namespace crimson::osd {

// 将 PG 的整份计划转交所属分片队列。
void ScrubScheduler::enqueue_scrub_job(const scrub::ScrubJob& sjob)
{
  // 浅扫和深扫分别入队，保留各自的时间与紧急程度。
  m_queue.enqueue_scrub_job(sjob);
}

// 单个层级重新排期时只添加该目标。
void ScrubScheduler::enqueue_target(const scrub::SchedTarget& trgt)
{
  // 由队列保存当前调度条目副本。
  m_queue.enqueue_target(trgt);
}

// 撤销指定 PG 的单个层级，不影响另一层级。
void ScrubScheduler::dequeue_target(spg_t pgid, scrub_level_t s_or_d)
{
  // 按分片标识和深浅类型共同定位待移除项。
  m_queue.dequeue_target(pgid, s_or_d);
}

// 主端注销任务时移除整个 PG 的候选。
void ScrubScheduler::remove_from_osd_queue(spg_t pgid)
{
  // 队列按 PG 类别同时清理已到期和未到期项。
  m_queue.remove_from_osd_queue(pgid);
}

// 判断循环时间轴上的左闭右开区间，允许跨午夜或跨周。
static inline bool isbetween_modulo(int64_t from, int64_t till, int p)
{
  // the 1st condition is because we have defined from==till as "always true"
  // 两端相等表示全时段，起点较大时取尾段与首段的并集。
  return (till == from) || ((till >= from) ^ (p >= from) ^ (p < till));
}

// 将同一时刻换算为本地星期和小时，两个窗口都须满足。
bool ScrubScheduler::scrub_time_permit(utime_t now) const
{
  LOG_PREFIX(ScrubScheduler::scrub_time_permit);
  // 以整秒转换本地日历，亚秒部分不影响窗口。
  const time_t tt = now.sec();
  tm bdt;
  // 写入本次调用自己的日历结构。
  localtime_r(&tt, &bdt);

  // 先按星期筛选，星期日对应零。
  bool day_permits = isbetween_modulo(
      crimson::common::local_conf().get_val<int64_t>("osd_scrub_begin_week_day"),
      crimson::common::local_conf().get_val<int64_t>("osd_scrub_end_week_day"),
      bdt.tm_wday);
  // 星期不允许时无需再检查小时。
  if (!day_permits) {
    DEBUG("week day {} outside permitted scrub days [{},{}]",
          bdt.tm_wday,
          crimson::common::local_conf().get_val<int64_t>("osd_scrub_begin_week_day"),
          crimson::common::local_conf().get_val<int64_t>("osd_scrub_end_week_day"));
    return false;
  }
  // 小时窗口也支持跨午夜，结束小时本身不计入。
  bool time_permits = isbetween_modulo(
      crimson::common::local_conf().get_val<int64_t>("osd_scrub_begin_hour"),
      crimson::common::local_conf().get_val<int64_t>("osd_scrub_end_hour"),
      bdt.tm_hour);
  DEBUG("hour {} {} permitted scrub hours [{},{}]",
        bdt.tm_hour,
        time_permits ? "within" : "outside",
        crimson::common::local_conf().get_val<int64_t>("osd_scrub_begin_hour"),
        crimson::common::local_conf().get_val<int64_t>("osd_scrub_end_hour"));
  // 星期已通过，最终由小时窗口决定。
  return time_permits;
}
// 当前负载检查尚未采样，调度器不会据此标记过载。
bool ScrubScheduler::scrub_load_below_threshold() const
{
  return true;
}

// 按配置概率为本轮调度抽取一次退避结果。
bool ScrubScheduler::scrub_random_backoff() const
{
  LOG_PREFIX(ScrubScheduler::scrub_random_backoff);
  DEBUG("evaluating random backoff for scrub scheduling");
  // 读取比例值，后续按候选紧急程度决定是否受它约束。
  auto ratio = crimson::common::local_conf().get_val<double>("osd_scrub_backoff_ratio");
  // 随机值严格小于比例时标记退避，比例为零不会触发。
  if (ceph::util::generate_random_number<double>(0.0, 1.0) < ratio) {
    DEBUG("random backoff ratio {} triggered, delaying scrub", ratio);
    return true;
  }
  return false;
}

// 汇总本轮环境限制，具体目标是否豁免留给筛选函数。
seastar::future<scrub::OSDRestrictions> ScrubScheduler::restrictions_on_scrubbing(
    bool is_recovery_active,
    utime_t scrub_clock_now) const
{
  LOG_PREFIX(ScrubScheduler::restrictions_on_scrubbing);
  DEBUG("evaluating restrictions on scrubbing at time {}", scrub_clock_now);
  // 从默认限制集合开始，只置位本轮满足的条件。
  scrub::OSDRestrictions env_conditions;

  // some "environmental conditions" prevent all but specific types
  // (urgency levels) of scrubs

  // 从本执行分片的配置读取全 OSD 本地巡检上限。
  auto max_scrubs = crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs");
  // 异步汇总各分片本地占用，得到采样值而未预留名额。
  auto scrubs_total = co_await shard_services.get_scrubs_total();
  // 达到上限即标记并发限制，高优先级目标仍可能通过。
  if (scrubs_total >= max_scrubs) {
    // our local shard is already running too many scrubs
    DEBUG("max concurrency reached, cannot start new scrubs");
    env_conditions.max_concurrency_reached = true;

  // 只有未满额才抽取随机退避，本轮不会同时置这两项。
  } else if (scrub_random_backoff()) {
    // dice-roll says we should not scrub now
    DEBUG("random backoff active, delaying scrub");
    env_conditions.random_backoff_active = true;
  }

  // 正在恢复且配置禁止并行巡检时才设置恢复限制。
  if (is_recovery_active && 
    ! crimson::common::local_conf().get_val<bool>("osd_scrub_during_recovery")) {
    INFO("recovery in progress. Operator-initiated scrubs only, delaying normal scrub");
    env_conditions.recovery_in_progress = true;
  }

  // 允许窗口取反得到受限标志，与恢复条件独立。
  env_conditions.restricted_time = !scrub_time_permit(scrub_clock_now);
  // 负载检查当前恒真，因此此处不会置位。
  env_conditions.cpu_overloaded = !scrub_load_below_threshold();

  co_return env_conditions;
}

// 用已出队的调度副本在所属执行分片尝试启动。
seastar::future<scrub::schedule_result_t> ScrubScheduler::initiate_a_scrub(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions restrictions)
{
  // TODO check if pg can do scrub, classic use try lock pg
  // 先按完整 PG 标识查找本地实例。
  auto pg = shard_services.get_pg(candidate.pgid);
  // PG 已不存在时仅报告此候选失败，无法交给控制器重排。
  if (!pg) {
    co_return scrub::schedule_result_t::target_specific_failure;
  }
  // 等待 PG 复核角色、状态与资源的结果，不等待巡检跑完。
  co_return co_await pg->start_scrubbing(candidate, restrictions);
}
// 先核对时间下限，再按目标紧急程度逐项应用限制。
bool ScrubScheduler::is_sched_target_eligible(
    const scrub::SchedEntry& e,
    const scrub::OSDRestrictions& r,
    utime_t time_now)
{
  LOG_PREFIX(ScrubScheduler::is_sched_target_eligible);
  using ScrubJob = scrub::ScrubJob;
  // 即使高优先级也不能早于最早执行时刻，等于时即可继续。
  if (e.schedule.not_before > time_now) {
    DEBUG("target not eligible yet, scheduled for {}, current time is {}",
          e.schedule.not_before, time_now);
    return false;
  }
  // 只有遵守并发上限的目标才因名额用尽被跳过。
  if (r.max_concurrency_reached &&
      ScrubJob::observes_max_concurrency(e.urgency)) {
    DEBUG("max concurrency reached, target urgency {}, not eligible to start scrub",
          e.urgency);
    return false;
  }
  // 命中随机退避时仍允许豁免该限制的任务。
  if (r.random_backoff_active &&
      ScrubJob::observes_random_backoff(e.urgency)) {
    DEBUG("random backoff active, target urgency {}, not eligible to start scrub",
          e.urgency);
    return false;
  }
  // 对遵守时间窗口的任务同时约束星期和小时。
  if (r.restricted_time && ScrubJob::observes_allowed_hours(e.urgency)) {
    DEBUG("current time outside allowed scrub hours, target urgency {}, not eligible to start scrub",
          e.urgency);
    return false;
  }
  // 保留负载筛选分支，当前环境采样不会主动置位过载。
  if (r.cpu_overloaded && ScrubJob::observes_load_limit(e.urgency)) {
    DEBUG("CPU overloaded, target urgency {}, not eligible to start scrub",
          e.urgency);
    return false;
  }
  // 恢复期间只延后须避让恢复的任务。
  if (r.recovery_in_progress && ScrubJob::observes_recovery(e.urgency)) {
    DEBUG("recovery in progress, target urgency {}, not eligible to start scrub",
          e.urgency);
    return false;
  }
  // 通过队列筛选后仍需 PG 自行确认可以启动。
  return true;
}
// 分片定时器触发一轮调度，每次至多尝试一个候选。
seastar::future<> ScrubScheduler::initiate_scrub(bool is_recovery_active)
{
  LOG_PREFIX(ScrubScheduler::initiate_scrub);
  // to do check pg blocked ref: Chunkisbusy ScrubFindRange 
  DEBUG("checking for scrub candidates...");
  // 固定本轮时刻，异步汇总返回后仍用它判断是否到期。
  const utime_t scrub_time = ceph_clock_now();
  // 先等待跨分片资源采样，期间本地队列仍可能变化。
  const auto env_restrictions =
    co_await restrictions_on_scrubbing(is_recovery_active, scrub_time);

  // 从当前队列取走首个符合条件的候选。
  auto candidate = m_queue.pop_ready_entry(
      is_sched_target_eligible, env_restrictions, scrub_time);
  // 未命中时保留队列等待下一次定时触发。
  if (!candidate) {
    DEBUG("no eligible scrub candidate found");
    co_return;
  }
  DEBUG("found scrub candidate: pg {}, urgency {}, scheduled at {}, not before {}",
        candidate->pgid, candidate->urgency, candidate->schedule.scheduled_at,
        candidate->schedule.not_before);
  // 出队后由 PG 启动路径按具体失败原因决定是否重新排期。
  auto result = co_await initiate_a_scrub(*candidate, env_restrictions);
  // 本轮仅观察启动结果，各分支都不会继续弹出第二项。
  switch (result) {
    // PG 不存在或自身条件不符只影响该目标。
    case scrub::schedule_result_t::target_specific_failure:
      DEBUG("scrub initiation failed for {}, reason is target_specific_failure", *candidate);
      break;
    // 本地名额申请失败可能影响整个 OSD。
    case scrub::schedule_result_t::osd_wide_failure:
      DEBUG("scrub initiation failed for {}, reason is osd_wide_failure", *candidate);
      break;

    // 启动成功后由 PG 状态机继续预约、扫描及收尾。
    case scrub::schedule_result_t::scrub_initiated:
      DEBUG("scrub initiated for {}", *candidate);
      break;
  }
  co_return;
}

// 依据全局采样值尝试增加本分片占用。
std::unique_ptr<scrub::LocalResourceWrapper> ScrubScheduler::inc_scrubs_local(
    bool is_high_priority, int scrubs_total)
{
  // 高优先级可越过上限，成功返回随析构归还名额的包装对象。
  return m_resource_bookkeeper.inc_scrubs_local(is_high_priority, scrubs_total);
}

// 显式归还本分片的一份巡检占用。
void ScrubScheduler::dec_scrubs_local()
{
  // 仅调整资源记录，不改变任务队列。
  m_resource_bookkeeper.dec_scrubs_local();
}
// 提供本地计数供分片服务跨核求和。
int ScrubScheduler::get_scrubs_local() const {
  return m_resource_bookkeeper.get_scrubs_local();
}

void ScrubScheduler::dump_scrub_reservations(ceph::Formatter* f) const
{
  // Dump local resource bookkeeper info
  m_resource_bookkeeper.dump_scrub_reservations(f);

  // TODO: Crimson doesn't have remote scrub reservations like classic OSD
  // Classic OSD also dumps m_osd_svc.get_scrub_reserver().dump(f) for remote reservations
  // but Crimson's architecture is different and doesn't have a separate remote reserver
}

// 配置变化后重新评估队列中受影响的 PG。
void ScrubScheduler::on_config_change()
{
  LOG_PREFIX(ScrubScheduler::on_config_change);
  DEBUG("handling config change for scrub scheduling");

  // Get all PGs that have scrub jobs in the queue
  // 先取两类队列的去重快照，避免通知时重排使遍历失效。
  auto to_notify = m_queue.get_pgs(
      [](const scrub::SchedEntry& sj, bool) -> bool { return true; });

  // 每个 PG 只通知一次，由该 PG 统一更新深浅目标。
  for (const auto& pgid : to_notify) {
    DEBUG("rescheduling pg[{}] scrubs", pgid);
    // 从所属分片重新查找实例，快照只保存标识。
    auto pg = shard_services.get_pg(pgid);
    // 已移除的 PG 无需重排，继续处理其余成员。
    if (!pg) {
      DEBUG("pg[{}] not found, skipping", pgid);
      continue;
    }

    DEBUG("updating scrub schedule on {}", pg->get_pgid());
    // PG 仅在仍为主端且没有已排定或活动会话时更新任务。
    pg->on_scrub_schedule_input_change();
  }
}
} // namespace crimson::osd