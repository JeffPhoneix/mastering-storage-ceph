// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <cmath>
#include <algorithm>
#include <fmt/ranges.h>
#include <seastar/core/sleep.hh>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd_operations/scrub_events.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "osd/osd_types.h"
#include "osd/osd_types_fmt.h"
#include "osd/SnapMapper.h"
#include "pg_scrubber.h"

SET_SUBSYS(osd);

namespace crimson::osd::scrub {

void PGScrubber::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg.get_pgid();

  // Add schedule field in the format expected by tests
  if (m_scrub_job) {
    const auto now_is = ceph_clock_now();
    const auto& earliest = m_scrub_job->earliest_target(now_is);

    // Format: "scrub scheduled @ not_before (scheduled_at)"
    std::ostringstream schedule_str;
    schedule_str << "scrub scheduled @ "
                 << earliest.sched_info.schedule.not_before
                 << " (" << earliest.sched_info.schedule.scheduled_at << ")";
    f->dump_string("schedule", schedule_str.str());

    // Add query_schedule field with detailed schedule information
    f->open_object_section("query_schedule");
    f->dump_stream("scheduled_at") << earliest.sched_info.schedule.scheduled_at;
    f->dump_stream("not_before") << earliest.sched_info.schedule.not_before;
    f->dump_bool("is_active", m_active_target.has_value());
    // Check if we're in ReservingReplicas state
    f->dump_bool("is_reserving_replicas", is_reserving_replicas());
    f->dump_string("scrub_level",
                   earliest.is_deep() ? "deep" : "shallow");
    f->dump_string("urgency", fmt::format("{}", earliest.urgency()));
    // Note: is_registered() and is_queued() access ShardServices which may not be initialized
    // during early dump_detail calls, so we use the target's queued flag directly
    f->dump_bool("is_registered", m_scrub_job->registered);
    f->dump_bool("is_queued", earliest.queued);

    // Dump both targets
    f->open_object_section("shallow_target");
    f->dump_stream("scheduled_at") << m_scrub_job->shallow_target.sched_info.schedule.scheduled_at;
    f->dump_stream("not_before") << m_scrub_job->shallow_target.sched_info.schedule.not_before;
    f->dump_bool("queued", m_scrub_job->shallow_target.queued);
    f->dump_bool("active",
                 (m_active_target && m_active_target->is_shallow()) ? true : false);
    f->close_section();

    f->open_object_section("deep_target");
    f->dump_stream("scheduled_at") << m_scrub_job->deep_target.sched_info.schedule.scheduled_at;
    f->dump_stream("not_before") << m_scrub_job->deep_target.sched_info.schedule.not_before;
    f->dump_bool("queued", m_scrub_job->deep_target.queued);
    f->dump_bool("active",
                 (m_active_target && m_active_target->is_deep()) ? true : false);
    f->close_section();

    f->close_section(); // query_schedule
  }
}

// 手工请求只在现有会话还等待副本名额时抢先中止它。
bool PGScrubber::is_reserving_replicas() const
{
  // Check if the state machine is in the ReservingReplicas state
  // We do this by checking if we're active and the machine is in the correct state
  // 没有取出的调度目标时，不能把常驻的状态机视作正在预留。
  if (!m_active_target.has_value()) {
    return false;
  }

  // Use Boost.Statechart's state_cast to check if we're in ReservingReplicas state
  // 直接查询当前状态，已进入分块扫描的会话不再满足此条件。
  return machine.state_cast<const scrub::ReservingReplicas*>() != nullptr;
}

// 用所属 PG 的完整分片标识关联调度项与预留消息。
spg_t PGScrubber::get_pg_id() const
{
  return pg.get_pgid();
}

// 每个 PG 持有自己的巡检状态机，构造时先接好上下文，随后由 PG 调用 initiate。
PGScrubber::PGScrubber(PG &pg)
  : pg(pg),
    dpp(pg),
    // 状态机经 ScrubContext 发起操作，也保留回到本实例的指针。
    machine(*this, this),
    // 传入读取本执行分片配置的函数，让抢占控制器按需取得次数上限。
    m_preemption_data([] {
      return crimson::common::local_conf().get_val<uint64_t>(
        "osd_scrub_max_preemptions");
    }),
    m_mode_desc("inactive")
{
  // 用 PG 标识和本地 OSD 编号建立深浅两个目标，等主 PG 激活后再注册。
  m_scrub_job.emplace(pg.pgid, pg.pg_whoami.osd);

  // Initialize Seastar metrics for this PG
  m_last_scrub_metrics = std::make_unique<ScrubMetrics>();

  // Determine pool type for metrics labels
  std::string pool_type = pg.get_pgpool().info.is_replicated() ?
    "replicated" : "erasure_coded";
  std::string scrub_level = "unknown"; // Will be updated when scrub starts

  // Use PG ID as a label to avoid double registration when multiple PGs scrub concurrently
  std::string pg_id_str = fmt::format("{}", pg.pgid);

  m_last_scrub_metrics->register_metrics(pool_type, scrub_level, pg_id_str);
}

// 在 PG 和调度服务仍可访问时退出状态机并移除遗留队列项。
PGScrubber::~PGScrubber()
{
  // 先让活动状态执行退出动作，其中可能已注销作业。
  machine.terminate();
  // Clean up any queued scrub jobs to prevent memory leaks
  // Do this directly without logging to avoid issues during destruction
  // 仅对退出后仍注册且在队列中的作业补做清理。
  if (m_scrub_job && m_scrub_job->is_registered() && m_scrub_job->is_queued()) {
    // 按 PG 一次移除两个级别，再同步本地排队和注册标记。
    pg.shard_services.get_scrub_scheduler().remove_from_osd_queue(pg.get_pgid());
    m_scrub_job->clear_both_targets_queued();
    m_scrub_job->registered = false;
  }
}

// 主 PG 达到 active+clean 后，先补齐已有版本进度再启动调度。
void PGScrubber::on_primary_active_clean()
{
  LOG_PREFIX(PGScrubber::on_primary_active_clean);
  DEBUGDPP("", pg);
  // 激活前已完成的版本可能没有经过本实例的提交回调，只向前推进。
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  // 由主角色状态的进入动作向本分片调度器注册。
  handle_event(events::primary_activate_t{});
}

// 副本激活时建立本地进度基线，准备接收主端扫描请求。
void PGScrubber::on_replica_activate()
{
  LOG_PREFIX(PGScrubber::on_replica_activate);
  DEBUGDPP("", pg);
  // 保留先前回调报告的更高版本，避免重复等待。
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  // 副本进入响应预留和扫描的状态。
  handle_event(events::replica_activate_t{});
}

// PG 停止时复用区间切换的退出和唤醒路径。
void PGScrubber::stop()
{
  LOG_PREFIX(PGScrubber::stop);
  DEBUGDPP("", pg);
  on_interval_change();
}

// PG 角色或成员区间改变后，撤销旧区间的扫描等待。
void PGScrubber::on_interval_change()
{
  LOG_PREFIX(PGScrubber::on_interval_change);
  DEBUGDPP("", pg);
  /* Once reservations and scheduling are introduced, we'll need an
   * IntervalChange event to drop remote resources (they'll be automatically
   * released on the other side) */
  // 先让状态机退出旧角色，释放其持有的区间和调度资源。
  handle_event(events::reset_t{});
  // 旧目标版本及尚未回调的版本集合不再约束新区间。
  waiting_for_update = std::nullopt;
  pending_writes.clear();
  // m_inflight_writes is not cleared here: each registration is owned by a
  // client request, which is interrupted now, and removes it on its way out.
  // 写登记由各请求退出时自行摘除，这里只唤醒预留协程复查序号或响应中断。
  m_inflight_writes_cv.broadcast();
  // 从 PG 的完成进度补齐基线，保留更高的本地提交记录。
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
}

// 副本预留失败会直接返回等待调度状态，需在这里安排重试。
void PGScrubber::flag_reservations_failure()
{
  LOG_PREFIX(PGScrubber::flag_reservations_failure);
  DEBUGDPP("", pg);
  // delay the next invocation of the scrubber on this target
  // 只有活动目标还在时才能确定失败的是哪一级巡检。
  if (m_active_target) {
    // 以副本资源不足为由退避，并尝试同时延后另一级目标。
    requeue_penalized(
        m_active_target->level(), delay_both_targets_t::yes,
        delay_cause_t::replicas, ceph_clock_now());
    // The session is over: ReservingReplicas transits straight to AwaitScrub
    // and neither emit_scrub_result() nor on_mid_scrub_abort() runs on this
    // path.  get_schedule() reports the PG as actively scrubbing for as long
    // as m_active_target is set, so leaving it behind makes 'pg dump' and
    // dump_scrub_metrics() claim a scrub is in progress - hiding the delay
    // just installed - until some later scrub starts.
    // 清掉当前会话副本，使调度查询能看到刚设置的延迟。
    m_active_target.reset();
  }
}

// 按本轮紧急程度决定主端能否跳过副本名额申请。
[[nodiscard]] bool PGScrubber::is_reservation_required() const
{
  // 预留策略必须取自已选定的目标，队列中的目标可能已重置。
  ceph_assert(m_active_target);
  return ScrubJob::requires_reservation(m_active_target->urgency());
}

// 主端和副本端在提交本地事务前登记版本，防止后来的提交越过它。
void PGScrubber::on_rep_op_submitted(eversion_t v)
{
  // 空版本不代表需要等待的对象更新。
  if (v != eversion_t{}) {
    pending_writes.insert(v);
  }
}

// 复制后端在扣减全体确认计数前就报告本地提交，巡检在这里复查本地版本。
void PGScrubber::on_log_update(eversion_t v)
{
  LOG_PREFIX(PGScrubber::on_log_update);
  // 只移除本次回调对应的版本，较早的事务可能仍在执行。
  pending_writes.erase(v);
  // 乱序回调只能提高已见的最大提交版本。
  if (v > last_applied_durable) {
    last_applied_durable = v;
  }
  // PG 自身的完成进度也可能因恢复等路径而前移。
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  // Wake the waiting scrub scan if all of the following hold:
  //  1. a scrub is waiting for a version to become durable,
  //  2. last_applied_durable has reached that version (the highest-versioned
  //     write committing first may have already advanced it), and
  //  3. there are no in-flight writes with version <= waiting_for_update.
  //
  // We must check condition (3) regardless of whether 'v' itself equals or
  // exceeds waiting_for_update.  In a multi-shard Crimson OSD, transactions
  // can commit out of version order: a later-versioned write (V+N) commits
  // first, advancing last_applied_durable past waiting_for_update(V) and
  // leaving V still in pending_writes.  When V finally commits, 'v < V+N'
  // so the old "v >= *waiting_for_update" guard was false and the scan
  // would never wake.  Checking only last_applied_durable + pending_writes
  // is correct in both orderings.
  // 等待版本 11 时，若 11 先提交，最后补齐空缺的回调可能来自版本 10。
  if (waiting_for_update &&
      *waiting_for_update <= last_applied_durable) {
    // 集合有序，只需检查最早的未完成写是否落在目标版本以内。
    auto it = pending_writes.begin();
    if (it == pending_writes.end() || *it > *waiting_for_update) {
      DEBUGDPP("waiting_for_update: {}, v: {}", pg, *waiting_for_update, v);
      // 只通知版本等待结束，主端仍要检查中止和抢占才能转入扫描。
      handle_event(await_update_complete_t{});
      waiting_for_update = std::nullopt;
    }
  }
}

// 汇总本池的巡检周期和当前执行分片可见的 OSD 配置。
sched_conf_t PGScrubber::populate_config_params() const
{
  const pool_opts_t& pool_conf = pg.get_pgpool().info.opts;
  sched_conf_t configs;
  LOG_PREFIX(PGScrubber::populate_config_params);
  // shallow scrubs interval
  // 浅巡检周期以秒计，池设置缺失或非正时使用 OSD 最小间隔。
  const auto shallow_pool =
      pool_conf.value_or(pool_opts_t::SCRUB_MIN_INTERVAL, 0.0);
  configs.shallow_interval =
      shallow_pool > 0.0 ?
        shallow_pool : crimson::common::local_conf().get_val<double>("osd_scrub_min_interval");

  // deep scrubs optimal interval
  // 深巡检单独选取秒数，不能沿用浅巡检的覆盖值。
  const auto deep_pool =
      pool_conf.value_or(pool_opts_t::DEEP_SCRUB_INTERVAL, 0.0);
  configs.deep_interval =
      deep_pool > 0.0 ?
        deep_pool : crimson::common::local_conf().get_val<double>("osd_deep_scrub_interval");

  // 浅巡检使用随机化比例，深巡检使用间隔的变异系数。
  configs.interval_randomize_ratio =
    crimson::common::local_conf().get_val<double>("osd_scrub_interval_randomize_ratio");
  configs.deep_randomize_ratio =
      crimson::common::local_conf().get_val<double>("osd_deep_scrub_interval_cv");

  // 统计失效时是否强制提前巡检由独立开关控制。
  configs.mandatory_on_invalid =
    crimson::common::local_conf().get_val<bool>("osd_scrub_invalid_stats");
  DEBUGDPP(
    "inputs: intervals: sh:{}(pl:{}),dp:{}(pl:{})", pg,
    configs.shallow_interval, shallow_pool,
    configs.deep_interval, deep_pool);
  return configs;
}

// 根据历史完成时间和统计有效性更新两个调度目标。
void PGScrubber::update_targets(utime_t scrub_clock_now)
{
  // 每次重排都重新读取池与 OSD 设置。
  const auto applicable_conf = populate_config_params();
  LOG_PREFIX(PGScrubber::update_targets);
  DEBUGDPP("job on entry:{}{}", pg, *m_scrub_job,
    pg.get_info().stats.stats_invalid ? " invalid-stats" : "");
  // 仅在统计失效且允许强制检查时把浅巡检提前到当前时间。
  if (pg.get_info().stats.stats_invalid && applicable_conf.mandatory_on_invalid) {
    m_scrub_job->shallow_target.sched_info_ref().schedule.scheduled_at =
	    scrub_clock_now;
    // 提升紧急程度，避免降低已有的更高优先级。
    m_scrub_job->shallow_target.up_urgency_to(urgency_t::must_scrub);
  }

  // the next periodic scrubs:
  // 浅巡检按最近一次任意巡检排期，深巡检只认上次深巡检时间。
  m_scrub_job->adjust_shallow_schedule(
      pg.get_info().history.last_scrub_stamp, applicable_conf);
  m_scrub_job->adjust_deep_schedule(
      pg.get_info().history.last_deep_scrub_stamp, applicable_conf);

  DEBUGDPP("adjusted:{}", pg, *m_scrub_job);
}

// 主 PG 进入可调度状态时向所在执行分片注册巡检作业。
void PGScrubber::schedule_scrub_with_osd()
{
  LOG_PREFIX(PGScrubber::schedule_scrub_with_osd);
  // 只有主端选取目标，副本由主端消息驱动。
  ceph_assert(pg.is_primary());
  ceph_assert(m_scrub_job);

  // Erasure-coded pools are not scrubbed yet.  chunk_validation_policy_t
  // still hardwires is_ec() to false and logical_to_ondisk_size() to the
  // identity (see the FIXMEs there), while classic's equivalent is
  // shard-aware and derives the on-disk size from the pool's stripe info.
  // On an EC pool each shard holds a chunk whose size differs from the
  // object's logical size, so evaluate_object_shard() sets
  // OBJ_SIZE_INFO_MISMATCH on practically every object and the entire pool
  // is reported inconsistent.  Keep the PG out of the scrub queue until EC
  // support is implemented.
  // 当前校验按逻辑长度直接比较磁盘长度，纠删码分片会误报，故不注册。
  if (pg.get_pool().is_erasure()) {
    DEBUGDPP("erasure-coded pool, scrub not supported yet - not registering",
             pg);
    return;
  }

  // 先置注册标志，否则更新函数会直接返回。
  m_scrub_job->registered = true;
  update_scrub_job();
}
// 浅巡检发现可自动修复的错误时，把下一次深巡检改为修复任务。
void PGScrubber::request_rescrubbing()
{
  LOG_PREFIX(PGScrubber::request_rescrubbing);
  DEBUGDPP("job on entry: {}", pg, *m_scrub_job);
  // 修改作业中的深目标，稍后由统一重排路径入队。
  auto& trgt = m_scrub_job->get_target(scrub_level_t::deep);
  trgt.up_urgency_to(urgency_t::repairing);
  const auto clock_now = ceph_clock_now();
  // 同时提前计划时间和最早可执行时间，消除旧的等待限制。
  trgt.sched_info.schedule.scheduled_at = clock_now;
  trgt.sched_info.schedule.not_before = clock_now;
}
// 恢复完成后为此前标记过缺失副本的 PG 安排深度复查。
void PGScrubber::recovery_completed()
{
  LOG_PREFIX(PGScrubber::recovery_completed);
  DEBUGDPP("is after_repair scrub required? {}", pg, m_after_repair_scrub_required);
  // 普通恢复没有复查请求，只有修复收尾置位后才消费一次。
  if (m_after_repair_scrub_required) {
    m_after_repair_scrub_required = false;

    // 若角色切换已注销作业，这次回调不再入队。
    if (!m_scrub_job->is_registered()) {
      DEBUGDPP("Scrub job not registered, cannot schedule after_repair scrub", pg);
      return;
    }

    // As in classic recovery_completed(): replace only the deep target in the
    // queue. The targets' 'queued' flags and m_queued_or_active are
    // deliberately left untouched, as an active scrub may be in progress.
    // 先移除旧深目标，防止同一级别保留两份不同的排期。
    pg.shard_services.get_scrub_scheduler().dequeue_target(
      pg.get_pgid(), scrub_level_t::deep);
    auto& trgt = m_scrub_job->get_target(scrub_level_t::deep);
    // 复查紧急度让下一轮在结束时检查是否仍有错误。
    trgt.up_urgency_to(urgency_t::after_repair);
    const auto clock_now = ceph_clock_now();
    // 允许立即参与调度，实际启动仍要通过 PG 条件检查。
    trgt.sched_info.schedule.scheduled_at = clock_now;
    trgt.sched_info.schedule.not_before = clock_now;

    DEBUGDPP("Enqueueing after_repair deep target: {}", pg, trgt);
    // 将新目标交给本分片调度器并发布变更后的 PG 状态。
    pg.shard_services.get_scrub_scheduler().enqueue_target(trgt);
    pg.publish_stats_to_osd();
  }
}

namespace {

/**
 * The (hobject-based) part of the key under which classic's Scrub::Store
 * (ScrubStore.cc) keeps an error record - see virtual_hobject_w_prefix().
 * The full object identity (name, nspace, locator, snap) is part of the key.
 * The (constant) "SCRUB_OBJ_"/"SCRUB_SS_" prefix is omitted, as it does not
 * affect the ordering within each of the two groups.
 */
// 用固定哈希和对象身份构造与经典巡检存储相同的字符串排序键。
std::string scrub_store_key(
    int64_t pool,
    const librados::object_id_t& oid,
    uint32_t hash)
{
  return hobject_t(object_t{oid.name}, oid.locator, oid.snap, hash, pool,
                   oid.nspace)
      .to_str();
}

// classic's to_object_key()
// 对象错误统一用零哈希，让查询游标和结果使用相同顺序。
std::string object_error_key(int64_t pool, const librados::object_id_t& oid)
{
  return scrub_store_key(pool, oid, 0x00000000);
}

// classic's to_snap_key()
// 快照集使用单独的固定哈希构造分页键。
std::string snap_error_key(int64_t pool, const librados::object_id_t& oid)
{
  return scrub_store_key(pool, oid, 0x77777777);
}

}  // namespace

// 为 PG 的 SCRUBLS 请求编码一页错误，返回值表示能否查询该存储。
bool PGScrubber::get_store_errors(const scrub_ls_arg_t& arg,
                                   scrub_ls_result_t& res_inout) const
{
  LOG_PREFIX(PGScrubber::get_store_errors);

  // Return false (ENOENT) only if no scrub has ever completed for this PG.
  // After any scrub completion m_scrub_epoch is set; an empty error list is
  // valid and must be encoded so the caller sees zero inconsistencies.
  // 标记在巡检开始时写入，非零本身不能证明本轮已经结束。
  if (m_scrub_epoch == 0) {
    DEBUGDPP("No scrub has completed yet", pg);
    return false;
  }

  // 查询参数不带池编号，从本 PG 补全排序键。
  const int64_t pool = pg.get_pgid().pgid.pool();

  // Encode the appropriate error type based on arg.get_snapsets
  // 快照集和对象错误走各自的游标与编码路径。
  if (arg.get_snapsets) {
    // Return snapset errors (only stored in shallow store).
    // m_stored_snapset_errors is kept sorted by the classic store key
    // (see emit_scrub_result()).
    // 空名称从头开始，否则以请求指定对象为排他下界。
    const std::string start_key = arg.start_after.name.empty()
      ? std::string{}
      : snap_error_key(pool, arg.start_after);

    // 按收尾时排好的顺序遍历，已有返回项也占用本页额度。
    for (const auto& snapset_error : m_stored_snapset_errors) {
      if (res_inout.vals.size() >= arg.max_return) {
        break;
      }

      // Check if we should skip this error based on start_after
      // (classic: get_1st_after_key(to_snap_key(start)))
      // 跳过上页末项及其之前的键，避免跨页重复。
      if (!start_key.empty() &&
          snap_error_key(pool, snapset_error.object) <= start_key) {
        continue;
      }

      // Encode the snapset error wrapper to bufferlist
      // 每条快照集记录单独编码为一个返回元素。
      ceph::buffer::list bl;
      snapset_error.encode(bl);
      res_inout.vals.push_back(bl);
    }
  } else {
    // Merge both stores when retrieving errors, matching classic OSD behavior
    // The merge strategy depends on whether the last scrub was shallow or deep:
    // - After shallow scrub: merge shallow into deep (shallow can update shard info)
    // - After deep scrub: use deep only (deep is authoritative)

    DEBUGDPP("Retrieving errors (last scrub was {})", pg, m_last_scrub_was_deep ? "deep" : "shallow");

    // Key the errors by the full object identity (name, nspace, locator, snap),
    // as classic does (see Scrub::Store's to_object_key()). Keying by name
    // alone would merge/overwrite the errors of different clones (or
    // namespaces) of the same object, and would break 'start_after' paging.
    // 两份对象记录必须用同一个键才能按版本合并。
    auto to_key = [pool](const librados::object_id_t& oid) {
      return object_error_key(pool, oid);
    };

    std::map<std::string, const inconsistent_obj_wrapper*> shallow_map;
    std::map<std::string, const inconsistent_obj_wrapper*> deep_map;

    // 分别索引深浅记录，同一来源的重复键保留最后一项。
    for (const auto& err : m_shallow_errors) {
      shallow_map[to_key(err.object)] = &err;
    }
    for (const auto& err : m_deep_errors) {
      deep_map[to_key(err.object)] = &err;
    }

    // Collect all unique object keys
    // 有序并集确保每个对象最多输出一次，也统一了分页顺序。
    std::set<std::string> all_objects;
    for (const auto& [key, _] : shallow_map) all_objects.insert(key);
    for (const auto& [key, _] : deep_map) all_objects.insert(key);

    // 用相同编码转换客户端游标，避免按裸对象名比较。
    const std::string start_key =
      arg.start_after.name.empty() ? std::string{} : to_key(arg.start_after);

    // 逐键合并到返回条数达到上限为止。
    for (const auto& obj_key : all_objects) {
      if (res_inout.vals.size() >= arg.max_return) {
        break;
      }

      // Check if we should skip this error based on start_after
      // 严格从游标之后继续，即使游标对象已不在集合中也适用。
      if (!start_key.empty() && obj_key <= start_key) {
        continue;
      }

      // 并集保证至少一侧有记录，后续分支据此选择可解引用的一侧。
      auto deep_it = deep_map.find(obj_key);
      auto shallow_it = shallow_map.find(obj_key);


      ceph::buffer::list bl;

      // 上次完成的是深巡检时优先取完整记录，缺失才回退到浅记录。
      if (m_last_scrub_was_deep) {
        // After deep scrub: return from deep store (authoritative)
        if (deep_it != deep_map.end()) {
          deep_it->second->encode(bl);
        } else {
          // Object only in shallow store (shouldn't happen after deep scrub)
          shallow_it->second->encode(bl);
        }
      } else {
        // After shallow scrub: return deep errors (preserved) with shallow updates
        // This preserves deep-only errors while allowing shallow to update shard info
        // 浅巡检后还可能保留历史深记录，需要先判断两次是否检查了同一版本。
        if (deep_it != deep_map.end()) {
          // Object has deep errors - use them as base
          if (shallow_it != shallow_map.end()) {
            // Shallow scrub also found this object - check versions before merging
            // Matching classic OSD's merge_encoded_error_wrappers() behavior (line 385)
            const auto& dp_wrap = *deep_it->second;
            const auto& sh_wrap = *shallow_it->second;

            // 同版本才合并错误位，保留深巡检掌握的摘要等信息。
            if (sh_wrap.version == dp_wrap.version) {
              // Same version - merge shallow updates into deep
              // Matching classic OSD's merge_encoded_error_wrappers() behavior
              // 复制后合并，避免查询修改后续分页仍要使用的存储。
              inconsistent_obj_wrapper merged = dp_wrap;

              // Merge object-level errors (classic OSD line 387)
              merged.errors |= sh_wrap.errors;

              // Don't update union_shards - keep deep version
              // Classic OSD doesn't update union_shards during merging (ScrubStore.cc line 387-415)
              // so it keeps the deep version with unfiltered errors

              // Update shard information with new shallow findings
              // 逐分片补充浅巡检信息，区分已有分片和新出现的分片。
              for (const auto& [shard_id, sh_shard_info] : sh_wrap.shards) {
                auto it = merged.shards.find(shard_id);
                if (it != merged.shards.end()) {
                  // Shard exists in both - update metadata only, preserve deep errors
                  // Classic OSD line 393-395: updates selected_oi and primary,
                  // then does |= saved_er which is a no-op (preserves deep shard errors)
                  // 已有分片采用最近浅巡检选定的对象信息来源和主端标志。
                  it->second.selected_oi = sh_shard_info.selected_oi;
                  it->second.primary = sh_shard_info.primary;
                  // Note: NOT merging shard errors - classic OSD preserves deep shard errors

                  // The attributes: copy the shallow ones that are missing
                  // from the deep data (otherwise the shallow attr buffer
                  // is ignored), as classic does (ScrubStore.cc line 398-407)
                  // 只补深记录缺少的属性，重名属性保留深巡检的值。
                  for (const auto& [attr, attr_bl] : sh_shard_info.attrs) {
                    it->second.attrs.try_emplace(attr, attr_bl);
                  }
                } else {
                  // Shard only in shallow - add it
                  // 深记录未覆盖的分片直接使用浅记录。
                  merged.shards[shard_id] = sh_shard_info;
                }
              }

              merged.encode(bl);
            // 版本不同时只编码较新的整条记录，避免混入旧版本错误。
            } else if (sh_wrap.version > dp_wrap.version) {
              // Shallow has newer version - use shallow data (classic OSD line 428)
              sh_wrap.encode(bl);
            } else {
              // Deep has newer version - use deep data
              dp_wrap.encode(bl);
            }
          } else {
            // Object only in deep store - preserve it
            // 只有深记录时仍返回历史深巡检发现的问题。
            deep_it->second->encode(bl);
          }
        } else {
          // Object only in shallow store (new error found by shallow scrub)
          // 并集中没有深记录的键只能来自浅巡检。
          shallow_it->second->encode(bl);
        }
      }

      // 每个键只追加一次最终选定的编码结果。
      res_inout.vals.push_back(bl);
    }
  }

  DEBUGDPP("Returned {} stored errors", pg, res_inout.vals.size());
  // 查到空页也算查询成功。
  return true;
}

// 配置变化或本轮结束后重新计算并发布该 PG 的排期。
void PGScrubber::update_scrub_job()
{
  LOG_PREFIX(PGScrubber::update_scrub_job);
  DEBUGDPP("update job: {}", pg, *m_scrub_job);
  // 未注册的 PG 不应因配置变化重新出现在调度队列。
  if (!m_scrub_job->is_registered())
    return;

  // If already queued or active, remove old entries first to prevent duplicates
  // 重新排序前先移除旧项，避免队列仍按原时间选择目标。
  if (m_queued_or_active || m_scrub_job->is_queued()) {
    pg.shard_services.get_scrub_scheduler().remove_from_osd_queue(pg.get_pgid());
    // 同步清掉两个目标的排队标志和本轮占用标志。
    m_scrub_job->clear_both_targets_queued();
    clear_queued_or_active();  // Clear flag before re-enqueueing
  }

  // 用同一当前时间计算两种巡检的排期。
  update_targets(ceph_clock_now());
  DEBUGDPP("scheduling scrub job with OSD {}", pg, *m_scrub_job);
  // 入队后标记两个目标均已排队，尚未占用执行名额。
  pg.shard_services.get_scrub_scheduler().enqueue_scrub_job(*m_scrub_job);
  m_scrub_job->set_both_targets_queued();
  // Note: m_queued_or_active is NOT set here - it's only set when scrub becomes active
  // in set_op_parameters(), matching classic OSD behavior
  // 让 PG 统计反映新排期。
  pg.publish_stats_to_osd();
}

// 退出主角色时撤回整个作业并解除对快照裁剪的限制。
void PGScrubber::rm_from_osd_scrubbing()
{
  LOG_PREFIX(PGScrubber::rm_from_osd_scrubbing);
  // 未创建或已注销的作业无需再次出队。
  if (m_scrub_job && m_scrub_job->is_registered()) {
    DEBUGDPP("prev. state: {}", pg, registration_state());
    // 按 PG 移除队列项，再撤销本地注册和排队记录。
    pg.shard_services.get_scrub_scheduler().remove_from_osd_queue(pg.get_pgid());
    m_scrub_job->clear_both_targets_queued();
    m_scrub_job->registered = false;
    // 若曾占用 PG，通知延后的快照裁剪重新检查条件。
    clear_queued_or_active();
  }
}

// 按失败原因推迟已取出的目标，必要时也调整另一级巡检。
void PGScrubber::requeue_penalized(
    scrub_level_t s_or_d,
    delay_both_targets_t delay_both,
    delay_cause_t cause,
    utime_t scrub_clock_now)
{
  LOG_PREFIX(PGScrubber::requeue_penalized);
  // 旧角色已注销时不能替新角色安排重试。
  if (!m_scrub_job->is_registered()) {
    DEBUGDPP(
      "PG not registered for scrubbing on this OSD. Won't requeue!", pg);
    return;
  }
  // The target may have been re-queued behind our back: start_scrub() can
  // suspend (in reserve_local()), and an interval change followed by
  // re-activation re-registers the PG and queues fresh targets. Those
  // targets are already scheduled - do not penalize or requeue them.
  // 异步等待期间若已重新注册入队，保留新的排期。
  if (m_scrub_job->get_target(s_or_d).queued) {
    DEBUGDPP("target already queued (re-registered while suspended). "
      "Won't requeue!", pg);
    return;
  }
  // 以调用方提供的时间为基准，按原因计算最早重试时间。
  auto& trgt = m_scrub_job->delay_on_failure(s_or_d, cause, scrub_clock_now);
  ceph_assert(!trgt.queued);
  DEBUGDPP("requeuing penalized scrub target: {}, delay_both_targets: {}, cause: {}",
    pg, trgt, delay_both == delay_both_targets_t::yes, cause);
  // 队列接收延迟后的目标，本地同步记录其已入队。
  pg.shard_services.get_scrub_scheduler().enqueue_target(trgt);
  trgt.queued = true;

  // 仅当失败也影响另一级时，才检查该级是否需要推迟。
  if (delay_both == delay_both_targets_t::yes) {
    const auto sister_level = (s_or_d == scrub_level_t::deep)
				  ? scrub_level_t::shallow
				  : scrub_level_t::deep;
    auto& trgt2 = m_scrub_job->get_target(sister_level);
    // do not delay if the other target has higher urgency
    // 另一级更紧急时保留原排期，前面已入队的目标不受影响。
    if (trgt2.urgency() > trgt.urgency()) {
      DEBUGDPP(
        "not delaying the other target (urgency: {})", pg,
        trgt2.urgency());
      return;
    }
    // 修改另一级的排序依据前先撤回其旧队列项。
    if (trgt2.queued) {
      pg.shard_services.get_scrub_scheduler().dequeue_target(pg.pgid, sister_level);
      trgt2.queued = false;
    }
    // 两级共用失败原因和时间基准，各自计算延迟。
    m_scrub_job->delay_on_failure(sister_level, cause, scrub_clock_now);
    DEBUGDPP("also requeuing the other target: {}, delay_both_targets: {}, cause: {}",
      pg, trgt2, delay_both == delay_both_targets_t::yes, cause);
    // 重新插入调整后的目标并恢复排队标志。
    pg.shard_services.get_scrub_scheduler().enqueue_target(trgt2);
    trgt2.queued = true;
  }
}

// 汇总所有执行分片的巡检数后，在 PG 所在分片申请本地名额。
seastar::future<bool> PGScrubber::reserve_local(const SchedTarget& trgt)
{
  LOG_PREFIX(PGScrubber::reserve_local);
  // 不受最大并发限制的紧急任务走高优先级申请路径。
  const bool is_hp = !ScrubJob::observes_max_concurrency(trgt.urgency());

  // 跨分片汇总会挂起，所得总数是各分片读数之和。
  auto scrubs_total = co_await pg.shard_services.get_scrubs_total();
  // 成功时由成员持有名额，清空包装对象时归还。
  m_local_osd_resource = pg.shard_services.get_scrub_scheduler().inc_scrubs_local(is_hp, scrubs_total);
  // 返回值只说明本地申请结果，副本名额由状态机另行处理。
  if (m_local_osd_resource) {
    DEBUGDPP("reserved local scrub resource", pg);
    co_return true;
  }

  DEBUGDPP("failed to reserve local scrub resource", pg);
  co_return false;
}

// 将已选目标的紧急度和 PG 能力转换为本轮执行参数。
void PGScrubber::set_op_parameters(ScrubPGPreconds pg_cond)
{
  LOG_PREFIX(PGScrubber::set_op_parameters);
  DEBUGDPP("setting op parameters for target: {}", pg, *m_active_target);

  // 确认本轮占用 PG，使快照裁剪继续等待。
  set_queued_or_active();  // we are fully committed now.

  // write down the epoch of starting a new scrub. Will be used
  // to discard stale messages from previous aborted scrubs.
  // 记录实际启动时的地图版本，供中止时确定生效区间。
  m_epoch_start = pg.get_osdmap_epoch();

  // set the session attributes, as coded in m_flags, m_is_deep and m_is_repair

  // 恢复后的复查要在结束时检查残留错误。
  m_flags.check_repair = m_active_target->urgency() == urgency_t::after_repair;
  m_is_deep = m_active_target->sched_info.level == scrub_level_t::deep;

  // 深巡检同时设置普通巡检和深巡检两个状态位。
  pg.state_set(PG_STATE_SCRUBBING);
  if (m_is_deep) {
    pg.state_set(PG_STATE_DEEP_SCRUB);
  }

  // 自动修复必须同时满足深巡检、PG 支持和紧急度策略。
  m_flags.auto_repair =
      m_is_deep && pg_cond.can_autorepair &&
      ScrubJob::is_autorepair_allowed(m_active_target->urgency());

  // m_is_repair is set for all repair cases - for operator-requested
  // repairs, for deep-scrubs initiated automatically after a shallow scrub
  // that has ended with repairable error, and for 'repair-on-the-go' (i.e.
  // deep-scrub with the auto_repair configuration flag set). m_is_repair value
  // determines the scrubber behavior (especially the scrubber backend's).
  //
  // PG_STATE_REPAIR, on the other hand, is only used for status reports (inc.
  // the PG status as appearing in the logs), and would not be turned on for
  // 'on the go' - only after errors to be repair are found.
  // 自动修复与目标明确要求的修复都走缺失副本标记路径。
  m_is_repair = m_flags.auto_repair ||
  ScrubJob::is_repair_implied(m_active_target->urgency());
  ceph_assert(!m_is_repair || m_is_deep);  // repair implies deep-scrub
  // 明确要求修复时立即置位，自动修复可以先以深巡检状态运行。
  if (ScrubJob::is_repair_implied(m_active_target->urgency())) {
    pg.state_set(PG_STATE_REPAIR);
    update_op_mode_text();
  }

  // 'deep-on-error' is set for periodic shallow scrubs, if allowed
  // by the environment
  // 仅周期性浅巡检且允许自动修复时才考虑遇错转深巡检。
  if (!m_is_deep && pg_cond.can_autorepair &&
      m_active_target->urgency() == urgency_t::periodic_regular) {
    m_flags.deep_scrub_on_error = true;
    DEBUGDPP(
      "auto repair with scrubbing, rescrub if errors found", pg);
  } else {
    // 其他目标不继承上轮遇错升级的决定。
    m_flags.deep_scrub_on_error = false;
  }

  // 保存 PG 的巡检优先级，远端扫描消息仍单独指定优先级。
  m_flags.priority = pg.get_scrub_priority();

  // The publishing here is required for tests synchronization.
  // The PG state flags were modified.
  // 在副本预留前发布本轮状态。
  pg.publish_stats_to_osd();
}

// 调度器选中目标后复核 PG 条件并尝试启动，返回值只描述启动阶段。
seastar::future<schedule_result_t> PGScrubber::start_scrub(
    scrub_level_t s_or_d,
    OSDRestrictions osd_restrictions,
    ScrubPGPreconds pg_cond)
{
  LOG_PREFIX(PGScrubber::start_scrub);
  // 调度器已用 OSD 限制筛选候选，这里按级别取目标并复核 PG 条件。
  auto& trgt = m_scrub_job->get_target(s_or_d);
  DEBUGDPP(
    "starting scrubbing {}, {}+{} (env restrictions:{})", pg, trgt,
    (pg.is_active() ? "<active>" : "<not-active>"),
    (pg.is_clean() ? "<clean>" : "<not-clean>"), osd_restrictions);
  // mark our target as not-in-queue. If any error is encountered - that
  // target must be requeued!
  // 调度器已经取出该项，之后失败时由相应分支决定是否放回。
  trgt.queued = false;

  // 同一 PG 已被占用时拒绝第二次启动。
  if (is_queued_or_active()) {
    DEBUGDPP("already queued or active", pg);
    // no need to requeue
    co_return schedule_result_t::target_specific_failure;
  }

  // a few checks. If failing - the 'not-before' is modified, and the target
  // is requeued.
  // 保存尝试时间和地图版本，分别用于退避和挂起后复查。
  auto clock_now = ceph_clock_now();
  epoch_t epoch_started = pg.get_osdmap_epoch();

  // 已失去主角色或未激活时直接拒绝，由角色状态管理重新注册。
  if (!pg.is_primary() || !pg.is_active()) {
    // the PG is not expected to be 'registered' in this state. And we should
    // not attempt to queue it.
    DEBUGDPP("cannot scrub (not primary/active). Registered?{:c}", pg,
      m_scrub_job->is_registered() ? 'Y' : 'n');
    co_return schedule_result_t::target_specific_failure;
  }

  // for all other failures - we must reinstate our entry in the Scrub Queue.
  // For some of the failures, we will also delay the 'other' target.
  // 主端仍活动但尚未干净时，按 PG 状态延后两个目标。
  if (!pg.is_active_clean()) {
    DEBUGDPP("cannot scrub (not clean). Registered?{:c}", pg,
      m_scrub_job->is_registered() ? 'Y' : 'n');
    requeue_penalized(
	    s_or_d, delay_both_targets_t::yes, delay_cause_t::pg_state, clock_now);
    co_return schedule_result_t::target_specific_failure;
  }

  // 正在裁剪或已等待裁剪的 PG 先让快照工作推进。
  if (pg.state_test(PG_STATE_SNAPTRIM) || pg.state_test(PG_STATE_SNAPTRIM_WAIT)) {
    // note that the trimmer checks scrub status when setting 'snaptrim_wait'
    // (on the transition from NotTrimming to Trimming/WaitReservation),
    // i.e. some time before setting 'snaptrim'.
    DEBUGDPP("cannot scrub (snap trimming)", pg);
    // 两级巡检都需要后台锁，因此此次退避也考虑另一级。
    requeue_penalized(
	    s_or_d, delay_both_targets_t::yes, delay_cause_t::snap_trimming, clock_now);
    co_return schedule_result_t::target_specific_failure;
  }

   // is there a 'no-scrub' flag set for the initiated scrub level? note:
  // won't affect operator-initiated (and some other types of) scrubs.
  // 只有受禁用标志约束的紧急度才执行以下限制。
  if (ScrubJob::observes_noscrub_flags(trgt.urgency())) {
    // 浅巡检优先检查 PG 汇总的全局和池级浅巡检许可。
    if (trgt.is_shallow()) {
      if (!pg_cond.allow_shallow) {
	      // can't scrub at all
        DEBUGDPP("shallow not allowed", pg);
        // 浅巡检被禁用只延迟当前目标。
        requeue_penalized(
	        s_or_d, delay_both_targets_t::no, delay_cause_t::flags, clock_now);
	      co_return schedule_result_t::target_specific_failure;
      }
      // When nodeep-scrub is set and there are existing deep-scrub errors,
      // a periodic shallow scrub cannot surface or resolve those errors.
      // Skip the scrub and preserve the deep-error state until nodeep-scrub is cleared.
      // 禁止深巡检且仍有深错误时也暂停普通浅巡检，保留已有明细。
      if (!pg_cond.allow_deep && !m_deep_errors.empty()) {
        INFODPP("Regular scrub skipped due to deep-scrub errors and nodeep-scrub set", pg);
        requeue_penalized(
            s_or_d, delay_both_targets_t::no, delay_cause_t::flags, clock_now);
        co_return schedule_result_t::target_specific_failure;
      }
    // 深目标单独受深巡检许可控制。
    } else if (!pg_cond.allow_deep) {
      // can't scrub at all
      DEBUGDPP("deep not allowed", pg);
      // 深巡检禁令不连带推迟浅目标。
      requeue_penalized(
	      s_or_d, delay_both_targets_t::no, delay_cause_t::flags, clock_now);
      co_return schedule_result_t::target_specific_failure;
    }
  }

  // Claim the PG before suspending.  reserve_local() yields - it asks every
  // shard for the current scrub count - and until m_queued_or_active is set
  // PG::on_scrub_schedule_input_change() still sees an idle scrubber, so a
  // config or pool change can run update_scrub_job() underneath us and
  // re-queue both targets.  requeue_penalized() below would then trip its
  // ceph_assert(!trgt.queued).  Classic has no such window because its
  // start_scrub() is synchronous.
  // 在首次挂起前占用 PG，阻止配置变化在等待期间把两级目标重新入队。
  set_queued_or_active();

  // try to reserve the local OSD resources. If failing: no harm. We will
  // be retried by the OSD later on.
  // 与经典 OSD 同步启动不同，跨执行分片统计名额时可能发生区间切换。
  bool reserved = co_await reserve_local(trgt);
  // reserve_local() is a suspension point.  If the interval changed while we
  // were suspended, on_interval_change() has reset the FSM, and
  // PrimaryActive::exit() has unregistered the job.  If the PG has already
  // re-activated, the new PrimaryActive has re-registered the job and queued
  // both targets again.  Either way, the target we popped is no longer ours to
  // requeue; requeue_penalized() would trip ceph_assert(!trgt.queued).
  // 比较本次起始 epoch 与当前区间起点，普通地图更新不一定改变区间。
  const bool interval_changed =
    epoch_started < pg.get_same_interval_since();
  // 未取得本地名额时撤销占用，向调度器报告整个 OSD 的资源限制。
  if (!reserved) {
    DEBUGDPP("failed to reserve locally", pg);
    clear_queued_or_active();
    // 仅原区间仍有效时才重排，避免覆盖重新激活后的目标。
    if (!interval_changed) {
      requeue_penalized(
        s_or_d, delay_both_targets_t::yes, delay_cause_t::local_resources,
        clock_now);
    }
    co_return schedule_result_t::osd_wide_failure;
  }

  // Across the suspension point of reserve_local(), the PG interval,
  // peering state, or primary status may have changed.
  // 即使拿到名额，恢复执行时也要复核主角色和干净状态。
  if (interval_changed || !pg.is_primary() || !pg.is_active_clean()) {
    DEBUGDPP("PG state or interval changed across suspension (started epoch: {}, same_interval_since: {}), aborting reservation",
      pg, epoch_started, pg.get_same_interval_since());
    // 先归还刚取得的名额，再允许延后的快照裁剪继续。
    m_local_osd_resource.reset();
    // see the set_queued_or_active() above reserve_local(): release the
    // claim before requeueing, or requeue_penalized() asserts.
    clear_queued_or_active();
    // Without an interval change the job was not re-registered, so the
    // target is still ours to requeue (with a penalty).
    // 同区间且仍注册时才按 PG 状态退避。
    if (!interval_changed && m_scrub_job->is_registered()) {
      requeue_penalized(
          s_or_d, delay_both_targets_t::yes, delay_cause_t::pg_state,
          clock_now);
    }
    co_return schedule_result_t::target_specific_failure;
  }

  // can commit now to the specific scrub details, as nothing will
  // stop the scrub

  // An interrupted recovery repair could leave this set.
  // 本轮是否修复由所选目标重新决定，先清除旧修复位。
  pg.state_clear(PG_STATE_REPAIR);

  // 保存目标副本，重置队列目标后仍能访问本轮的级别和紧急度。
  m_active_target = trgt;
  // 将调度前提应用到本轮 PG 状态。
  set_op_parameters(pg_cond);
  // dequeue the PG's "other" target
  // 两级共享同一 PG 会话，启动时一并撤回待选项。
  pg.shard_services.get_scrub_scheduler().remove_from_osd_queue(pg.pgid);
  m_scrub_job->clear_both_targets_queued();

  // clear all special handling urgency/flags from the target that is
  // executing now.
  // 只重置刚消费的目标，保留另一级尚未执行的请求。
  trgt.reset();

  // 从已设置的状态位取出本轮深度供启动事件使用。
  bool deep = pg.state_test(PG_STATE_DEEP_SCRUB);
  DEBUGDPP("can scrub now, deep: {}", pg, deep);
  // 用强引用在可中断调用期间保留 PG。
  Ref<PG> pgref = &pg;
  bool interrupted = false;
  // 将启动事件置于 PG 和起始 epoch 对应的中断条件下。
  co_await PG::interruptor::with_interruption([this, deep] {
    // 向本地状态机投递启动事件，不等待各块扫描。
    handle_scrub_requested(deep);
    return PG::interruptor::now();
  }, [FNAME, this, &interrupted](std::exception_ptr ep) {
    DEBUGDPP("interrupted with {}", pg, ep);
    // 回调记录中断，由外层协程统一重排和清理。
    interrupted = true;
  }, pgref, epoch_started);

  // 若启动被中断，先保存重试安排，再清除本轮资源和状态。
  if (interrupted) {
    DEBUGDPP("scrub initiation interrupted, aborting scrub session", pg);
    on_mid_scrub_abort(delay_cause_t::interval);
    cleanup_on_finish();
    co_return schedule_result_t::target_specific_failure;
  }

  // 此结果不承诺已取得全部副本名额或完成数据校验。
  co_return schedule_result_t::scrub_initiated;
}

// 向仍持有活动目标的状态机交付本轮巡检深度。
void PGScrubber::handle_scrub_requested(bool deep)
{
  LOG_PREFIX(PGScrubber::handle_scrub_requested);
  DEBUGDPP("deep: {}", pg, deep);

  // 注销后的迟到请求不能再次启动状态机。
  if (!m_scrub_job->is_registered()) {
    DEBUGDPP("PG not registered for scrubbing on this OSD", pg);
    return;
  }

  // This is called by start_scrub() when the scheduler picks up a queued job.
  // m_active_target must be set before calling this function.
  // 缺少目标时无法决定预留和修复策略，忽略本次请求。
  if (!m_active_target) {
    DEBUGDPP("m_active_target not set, cannot start scrub", pg);
    return;
  }

  ++m_sessions_counter;

  // We should directly start the scrub by sending the event to the state machine.
  // 由状态机根据紧急度进入副本预留或后续扫描阶段。
  handle_event(events::start_scrub_t{deep});
}

// 将人工巡检或修复请求提升为调度目标。
void PGScrubber::enqueue_scrub_requested(bool deep, bool repair)
{
  LOG_PREFIX(PGScrubber::enqueue_scrub_requested);
  DEBUGDPP("deep: {}, repair: {}", pg, deep, repair);

  // 未注册的 PG 不从人工入口直接启动。
  if (!m_scrub_job->is_registered()) {
    DEBUGDPP("PG not registered for scrubbing on this OSD", pg);
    return;
  }

  // Abort an ongoing scrub if it's of the lowest priority and stuck in replica reservations
  // This matches classic OSD behavior: m_fsm->process_event(AbortIfReserving{});
  // 已占用且正在等副本名额时才中止原会话，扫描中的会话不走此分支。
  if (is_queued_or_active() && is_reserving_replicas()) {
    DEBUGDPP("aborting low-priority scrub stuck in reserving replicas", pg);
    handle_event(events::abort_t{});
  }

  // Similar to classic OSD's scrub_requested(), update the target and enqueue it
  // Repair always implies deep scrub (matching classic OSD behavior)
  // 即使调用方未指定深巡检，修复也必须选择深目标。
  const bool deep_requested = deep || repair;
  auto scrub_level = deep_requested ? scrub_level_t::deep : scrub_level_t::shallow;
  auto& trgt = m_scrub_job->get_target(scrub_level);

  // Dequeue (a no-op if not queued), update the target's urgency and
  // re-enqueue. As in classic scrub_requested(), the target's 'queued' flag
  // is deliberately left untouched here: it is maintained only by the
  // registration, start_scrub() and requeue code paths.
  // 先撤回同级旧项，以便按新紧急度重新排序。
  pg.shard_services.get_scrub_scheduler().dequeue_target(pg.pgid, scrub_level);
  auto scrub_type = repair ? scrub_type_t::do_repair : scrub_type_t::not_repair;
  // 将修复意图写入目标后重新交给调度器选择。
  m_scrub_job->operator_forced(scrub_level, scrub_type);
  pg.shard_services.get_scrub_scheduler().enqueue_target(trgt);

  DEBUGDPP("enqueued operator-requested {} {}", pg,
    deep_requested ? "deep" : "shallow", repair ? "repair" : "scrub");
}

void PGScrubber::handle_schedule_scrub(bool deep, int64_t offset)
{
  LOG_PREFIX(PGScrubber::handle_schedule_scrub);
  DEBUGDPP("deep: {}, offset: {}", pg, deep, offset);

  // This is a test/debug command that schedules a scrub by faking the
  // last scrub timestamps, similar to the classic OSD implementation.
  // This makes the PG appear as if it hasn't been scrubbed recently,
  // causing it to be scheduled for scrubbing by the periodic scheduler.
  // IMPORTANT: Unlike operator-requested scrubs, this does NOT set high urgency,
  // so the scrub will require replica reservations.

  // Calculate the timestamp to set
  // If no offset specified, calculate one that guarantees scheduling
  // even with random backoff (similar to classic OSD's guaranteed_offset)
  utime_t stamp = ceph_clock_now();
  if (offset != 0) {
    stamp -= offset;
  } else {
    // Calculate guaranteed offset like classic OSD
    const auto cnf = populate_config_params();
    double guaranteed_offset;
    if (deep) {
      // For deep: interval + 3*sigma + 10
      const double sdv = cnf.deep_interval * cnf.deep_randomize_ratio;
      guaranteed_offset = cnf.deep_interval + std::fabs(3 * sdv) + 10.0;
    } else {
      // For shallow: interval * (2.0 + randomize_ratio)
      guaranteed_offset = cnf.shallow_interval * (2.0 + cnf.interval_randomize_ratio);
    }
    DEBUGDPP("calculated guaranteed offset: {}", pg, guaranteed_offset);
    stamp -= guaranteed_offset;
  }

  DEBUGDPP("setting scrub stamp to: {}", pg, stamp);

  // Get mutable reference to pg_info through the peering state
  auto& info = const_cast<pg_info_t&>(pg.get_info());

  if (deep) {
    // For deep scrub, keep the deep-specific timestamp and also move the regular
    // scrub timestamp back far enough to trigger PG_NOT_SCRUBBED, matching the
    // classic test expectation that deep-late PGs are also regular-scrub late.
    info.history.last_deep_scrub_stamp = stamp;
    info.history.last_scrub_stamp = std::min(info.history.last_scrub_stamp, stamp);
  } else {
    // For shallow scrub, just set the shallow stamp
    info.history.last_scrub_stamp = stamp;
  }

  // Mark the info as dirty so it gets persisted
  pg.get_peering_state().update_stats([](auto& history, auto& stats) {
    // Stats update callback - the history modification above will be persisted
    return true;
  });

  // Directly update the job's schedule to match the timestamp we set
  // We can't use update_scrub_job() because it calls update_targets() which
  // would recalculate and overwrite the schedule we just set
  // As in classic (PG::on_scrub_schedule_input_change()), do not touch the
  // queue if a scrub is already queued or active: the new stamps will be
  // picked up when that scrub ends and the job is updated.
  if (m_scrub_job && m_scrub_job->is_registered() && !is_queued_or_active()) {
    auto scrub_level = deep ? scrub_level_t::deep : scrub_level_t::shallow;
    auto& target = m_scrub_job->get_target(scrub_level);

    // Reset urgency to periodic_regular (default) to match classic OSD behavior
    // This ensures the scrub will require replica reservations
    target.sched_info.urgency = urgency_t::periodic_regular;
    target.sched_info.schedule.scheduled_at = stamp;
    target.sched_info.schedule.not_before = stamp;

    // Dequeue and re-enqueue to update the queue with new schedule
    // Do NOT call update_scrub_job() as it would overwrite our schedule
    if (m_scrub_job->is_queued()) {
      pg.shard_services.get_scrub_scheduler().remove_from_osd_queue(pg.get_pgid());
      m_scrub_job->clear_both_targets_queued();
    }
    // Directly enqueue without calling update_targets()
    pg.shard_services.get_scrub_scheduler().enqueue_scrub_job(*m_scrub_job);
    m_scrub_job->set_both_targets_queued();
    // Note: m_queued_or_active is NOT set here - it's only set when scrub becomes active,
    // matching classic OSD behavior
    pg.publish_stats_to_osd();
  }

  DEBUGDPP("scrub timestamp and schedule set to: {}", pg, stamp);
}

// 远端事件等到所需地图后，在目标 PG 所在执行分片分派巡检消息。
void PGScrubber::handle_scrub_message(Message &_m)
{
  LOG_PREFIX(PGScrubber::handle_scrub_message);
  switch (_m.get_type()) {
  // 副本从主端请求取出扫描边界、目标版本、深度和抢占许可。
  case MSG_OSD_REP_SCRUB: {
    MOSDRepScrub &m = *static_cast<MOSDRepScrub*>(&_m);
    DEBUGDPP("MOSDRepScrub: {}", pg, m);
    // 事件先登记扫描范围，再判断是否需要等待本地提交。
    handle_event(events::replica_scan_t{
	m.start, m.end, m.scrub_to, m.deep, m.allow_preemption
      });
    break;
  }
  // 主端从消息的数据区还原发送分片的扫描图。
  case MSG_OSD_REP_SCRUBMAP: {
    MOSDRepScrubMap &m = *static_cast<MOSDRepScrubMap*>(&_m);
    DEBUGDPP("MOSDRepScrubMap: {}", pg, m);
    ScrubMap map;
    auto iter = m.get_data().cbegin();
    // 即使收到抢占标志也要交付完成事件，让状态机扣减未返回的扫描数。
    ::decode(map, iter);
    // ScanRange 按发送分片收图并断言没有重复，抢占后的 DrainReplMaps 只递减等待数。
    handle_event(scan_range_complete_t{
	m.from, std::move(map), m.preempted
      });
    break;
  }
  case MSG_OSD_SCRUB_RESERVE:
    // 资源预留消息另按区间和请求类型分派。
    handle_scrub_reserve_msgs(_m);
    break;

  default:
    DEBUGDPP("invalid message: {}", pg, _m);
    // 其他消息不应进入巡检专用入口。
    ceph_assert(is_scrub_message(_m));
  }
}

// 只接受属于当前 PG 区间或更新地图版本的预留消息。
bool PGScrubber::should_drop_message(Message &m) const
{
  auto &scrub_msg = static_cast<MOSDScrubReserve&>(m);
  // 与区间起点比较，允许同一区间内使用较旧地图的对端消息。
  if (scrub_msg.map_epoch >= pg.get_same_interval_since()) {
    return false;
  } else {
    LOG_PREFIX(PGScrubber::should_drop_message);
    DEBUGDPP("discarding message from prior interval, epoch {}, current history.same_interval_since: {}",
       pg, scrub_msg.map_epoch, pg.get_same_interval_since());
    // 丢弃上一区间的响应，避免改变当前角色的预留状态。
    return true;
  }
}

// 将预留协议的四种消息转换成携带来源的状态机事件。
void PGScrubber::handle_scrub_reserve_msgs(Message &_m)
{
  LOG_PREFIX(PGScrubber::handle_scrub_reserve_msgs);
  auto &m = *static_cast<MOSDScrubReserve*>(&_m);
  DEBUGDPP("type: {}, from: {}, epoch: {}", pg, m.type, m.from, m.map_epoch);

  // 在分派前过滤过期消息，释放请求也受此限制。
  if (should_drop_message(m)) {
    return;
  }
  switch (m.type) {
    case MOSDScrubReserve::REQUEST:
      // 副本按主端请求申请本地巡检名额。
      handle_event(events::replica_reserve_request_t{m, m.from});
      break;
    case MOSDScrubReserve::GRANT:
      // 主端收到许可后由状态机核对并推进预留。
      handle_event(events::replica_grant_t{m, m.from});
      break;
    case MOSDScrubReserve::REJECT:
      // 拒绝事件使主端进入预留失败路径。
      handle_event(events::replica_reject_t{m, m.from});
      break;
    case MOSDScrubReserve::RELEASE:
      // 副本根据释放事件撤销主端占用的名额。
      handle_event(events::replica_release_t{m, m.from});
      break;
  }
}
// 把并发修改的对象及统计增量交给状态机判断是否已扫过。
void PGScrubber::handle_op_stats(
  const hobject_t &on_object,
  object_stat_sum_t delta_stats) {
  handle_event(events::op_stats_t{on_object, delta_stats});
}

// 接收副本预留器的异步许可，由状态机决定如何应答主端。
void PGScrubber::send_granted_by_reserver(const AsyncScrubResData& res_data)
{
  LOG_PREFIX(PGScrubber::send_granted_by_reserver);
  DEBUGDPP("reservation granted by reserver: {}", pg, res_data);
  // 若申请状态已退出，回调会直接取消名额，只有存活的申请才到达这里。
  handle_event(events::reserver_granted_t{res_data});
}

// 客户端写的条目进入 projected_log 或请求退出时撤销登记。
void write_admission_t::release()
{
  // 读请求和显式释放后的析构都无需再次摘除节点。
  if (!scrubber) {
    return;
  }
  auto &writes = scrubber->m_inflight_writes;
  // 同一对象可以有多个请求，只摘除本请求持有的节点。
  writes.erase(writes.iterator_to(*this));
  // a chunk might be waiting for this write before fixing its version
  // 先摘除再唤醒，范围预留者醒来后仍须复查其他写和预留序号。
  scrubber->m_inflight_writes_cv.broadcast();
  // 解除反向引用，使后续释放成为空操作。
  scrubber = nullptr;
}

// 判断本块内是否还有通过准入检查却未交给日志跟踪的写。
bool PGScrubber::has_inflight_writes(
  const hobject_t &begin,
  const hobject_t &end) const
{
  // 登记按对象排序，首个不小于起点的对象即可决定半开区间是否有写。
  auto it = m_inflight_writes.lower_bound(begin);
  return it != m_inflight_writes.end() && it->hoid < end;
}

// 主端判断写是否必须等待，并在允许时直接抢占本块。
bool PGScrubber::write_blocked_by_scrub(const hobject_t &soid)
{
  LOG_PREFIX(PGScrubber::write_blocked_by_scrub);
  // no chunk is reserved, or the chunk's range was already freed (by an
  // earlier write preempting the chunk), or the object is not in it
  // 尚未预留、已经放行或对象在范围外时均可继续，右端点也在范围外。
  if (!blocked || blocked->freed ||
      soid < blocked->begin || soid >= blocked->end) {
    return false;
  }

  if (m_last_scrub_metrics) {
    m_last_scrub_metrics->inc_write_intersects();
  }
  DEBUGDPP("{} can preempt? {} already preempted? {}",
	   pg, soid, m_preemption_data.is_preemptable(),
	   m_preemption_data.was_preempted());

  // 副本已报告抢占时本轮结果注定作废，无需再阻塞新写。
  if (m_preemption_data.was_preempted()) {
    // the chunk is already doomed (a replica reported its scan as
    // preempted). No reason to hold the write back.
    return false;
  }

  // 只有尚有抢占机会且状态机未关闭抢占时才主动放行。
  if (m_preemption_data.is_preemptable()) {
    INFODPP("{} preempted (chunk: {}, {})",
	    pg, soid, *blocked, m_preemption_data);

    // signal the preemption. The scrub machine, and the chunk scans, will
    // notice at their next step.
    // 先标记扫描结果不可用，扫描操作在后续检查点停止。
    m_preemption_data.do_preempt();

    // free the range we were scrubbing. Note that the range remains
    // 'reserved' until the scrub machine is done with the chunk.
    // 放开客户端写并唤醒已有等待者，后台锁仍由本次预留持有。
    blocked->freed = true;
    // 这里只兑现一次共享通知，状态机仍需等已发出的扫描全部返回。
    blocked->p.set_value();
    // ScrubReserveRange might be waiting for in-flight writes. No need to.
    // 范围预留协程可能还在等旧写登记，此时也应醒来放弃选版本。
    m_inflight_writes_cv.broadcast();
    return false;
  }

  if (m_last_scrub_metrics) {
    m_last_scrub_metrics->inc_write_blocked();
  }
  DEBUGDPP("{} blocked, waiting for scrub (chunk: {})", pg, soid, *blocked);
  // 抢占额度耗尽或已收齐可用扫描图时，写必须等本块释放。
  return true;
}

// 在 PG 所在执行分片上连续完成准入判断和登记，中途不挂起。
bool PGScrubber::try_admit_write(
  const hobject_t &hoid,
  write_admission_t &admission)
{
  // 受阻请求尚未获准，不加入预留者需要等待的集合。
  if (write_blocked_by_scrub(hoid)) {
    return false;
  }
  // there must be no suspension point between the check above and the
  // registration of the write. See write_admission_t.
  // 侵入式节点只能挂接一次，先填好排序键和所属巡检器。
  ceph_assert(!admission.is_registered());
  admission.hoid = hoid;
  admission.scrubber = this;
  // 登记覆盖从准入到日志可查的空档，包括等待对象锁的时间。
  m_inflight_writes.insert(admission);
  return true;
}

// 等待当前块让出对象，醒来后重新竞争写入资格。
PGScrubber::ifut<> PGScrubber::wait_for_chunk(
  hobject_t hoid,
  write_admission_t &admission)
{
  LOG_PREFIX(PGScrubber::wait_for_chunk);
  // entered only after try_admit_write() failed, i.e. 'blocked' is set
  // 协程按值保存对象标识，每次失败都改等当时阻塞它的那次预留。
  do {
    // 经典 OSD 把请求挂到 waiting_for_scrub，Crimson 在这里可中断地等待共享通知。
    co_await interruptor::make_interruptible(blocked->p.get_shared_future());
    DEBUGDPP("hoid: {} woken up, re-checking", pg, hoid);
  // 通知只说明旧阻塞解除，期间可能已有新块覆盖同一对象。
  } while (!try_admit_write(hoid, admission));
}

// ClientRequest 在加载并锁定对象前按请求的排序要求经过此入口。
PGScrubber::ifut<> PGScrubber::wait_scrub(
  PGScrubber::BlockingEvent::TriggerI&& trigger,
  const hobject_t &hoid,
  bool write_ordered,
  write_admission_t *admission)
{
  // 无需按写排序的请求直接通过，也无需提供登记节点。
  if (!write_ordered) {
    // only ops that must be ordered with writes are held back by the
    // scrubber. The scan itself only reads the store, and the scrubber's
    // own object updates take the object lock.
    return seastar::now();
  }
  // 按写排序的请求必须提供由请求帧持有的登记节点。
  ceph_assert(admission);
  // 成功写由 ClientRequest 在 submit_executer 返回后撤销登记，此时还没等 submitted 和 all_completed。
  if (try_admit_write(hoid, *admission)) {
    return seastar::now();
  }
  // 仅慢路径把等待记在本巡检器上，交回可中断的等待结果。
  return trigger.maybe_record_blocking(
    wait_for_chunk(hoid, *admission),
    *this);
}

// 副本收到扫描请求时即记录范围，使等待版本期间到达的复制写也能抢占。
void PGScrubber::on_replica_scan_request(
  const hobject_t &begin,
  const hobject_t &end,
  eversion_t version,
  bool allow_preemption)
{
  LOG_PREFIX(PGScrubber::on_replica_scan_request);
  // 保存主端要求的半开区间和版本界限。
  m_replica_chunk = replica_chunk_t{begin, end, version};
  // 清除上一块的抢占状态，再采用主端本次给出的许可。
  m_preemption_data.reset();
  m_preemption_data.force_preemptability(allow_preemption);
  DEBUGDPP("[{}, {}) as of {}. is_preemptable? {}",
	   pg, begin, end, version, m_preemption_data.is_preemptable());
}

// 副本离开扫描状态时同时撤销范围和抢占标记。
void PGScrubber::on_replica_scan_done()
{
  m_replica_chunk.reset();
  m_preemption_data.reset();
}

// 副本应用复制写前检查它是否会使本次扫描失效，写本身继续执行。
void PGScrubber::maybe_preempt_replica_scrub(
  const hobject_t &soid,
  eversion_t version)
{
  // 没有待扫块或写在范围外时不影响本次扫描。
  if (!m_replica_chunk ||
      soid < m_replica_chunk->begin || soid >= m_replica_chunk->end) {
    return;
  }
  LOG_PREFIX(PGScrubber::maybe_preempt_replica_scrub);
  DEBUGDPP("{} ({}) can preempt? {} already preempted? {} (scanning as of {})",
	   pg, soid, version, m_preemption_data.is_preemptable(),
	   m_preemption_data.was_preempted(), m_replica_chunk->version);

  // 目标版本及更早的写本来就应被扫描看到，即使晚于扫描消息抵达也不抢占。
  if (version <= m_replica_chunk->version) {
    // one of the writes the scan is waiting for
    return;
  }
  // 对更新的写尝试抢占，是否允许由主端给出的许可决定。
  if (m_preemption_data.do_preempt()) {
    INFODPP("{} ({}) preempted the replica scrub of [{}, {})",
	    pg, soid, version, m_replica_chunk->begin, m_replica_chunk->end);
  }
}

// 进入巡检时初始化本轮抢占状态、错误存储和 PG 可见状态。
void PGScrubber::notify_scrub_start(bool deep)
{
  LOG_PREFIX(PGScrubber::notify_scrub_start);
  DEBUGDPP("deep: {}", pg, deep);
  // 采用启动事件的扫描深度，清掉上次尝试的抢占历史。
  m_is_deep = deep;
  update_op_mode_text();
  m_preemption_data.reset();

  // Dual-store approach matching classic OSD:
  // - Always clear shallow_errors (both shallow and deep scrubs recreate it)
  // - Only clear deep_errors on deep scrub (shallow scrubs preserve it)
  // 每次都重建浅错误和快照集记录，避免把上轮条目重复追加。
  m_shallow_errors.clear();
  m_stored_snapset_errors.clear();

  // 深巡检还会重新生成完整错误记录。
  if (deep) {
    m_deep_errors.clear();
    DEBUGDPP("Deep scrub: cleared both shallow and deep error stores at epoch {}", pg, pg.get_osdmap_epoch());
  } else {
    // For operator-requested shallow scrubs where the global nodeep-scrub flag
    // is set (not just a pool flag): the user can't run a deep scrub cluster-wide,
    // so an explicit shallow scrub request discards the stale deep-scrub details.
    // 浅巡检丢弃旧深错误的特殊分支只读取全局禁深标志。
    const bool global_nodeep_set =
        pg.get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB);
    // 还须目标豁免禁令、上轮非深巡检且确有旧深错误，才清除明细。
    if (m_active_target &&
        !ScrubJob::observes_noscrub_flags(m_active_target->urgency()) &&
        global_nodeep_set &&
        !m_last_scrub_was_deep &&
        !m_deep_errors.empty()) {
      INFODPP("Regular scrub request, deep-scrub details will be lost", pg);
      m_deep_errors.clear();
      // 留下同步清零深错误计数的标记，收尾时再更新 PG 统计。
      m_flags.deep_errors_cleared = true;
    // 其余情况保留深错误，下面的日志本身不会改变本轮深度。
    } else if (!m_deep_errors.empty()) {
      // Periodic shallow scrub with existing deep errors: note the situation.
      // (The classic "upgrade to deep" feature has been removed, but we log
      // the message for test/observability purposes.)
      INFODPP("Deep scrub errors, upgrading scrub to deep-scrub", pg);
    }
    DEBUGDPP("Shallow scrub: cleared shallow errors, preserving {} deep errors at epoch {}",
             pg, m_deep_errors.size(), pg.get_osdmap_epoch());
  }
  // 查询存储从本轮启动 epoch 起可识别，具体记录随后按块追加。
  m_scrub_epoch = pg.get_osdmap_epoch();

  // Record scrub start time for duration calculation
  // 用巡检时钟记录耗时起点，区别于地图版本和调度时间。
  m_scrub_start_time = ScrubClock::now();

  // 发布前同步普通巡检位，深巡检额外设置深度位。
  pg.peering_state.state_set(PG_STATE_SCRUBBING);
  if (deep) {
    pg.peering_state.state_set(PG_STATE_DEEP_SCRUB);
  }
  pg.publish_stats_to_osd();
}
// 返回当前 acting 集合，元素标识 PG 的存储分片而非执行协程的 CPU。
const std::set<pg_shard_t> &PGScrubber::get_ids_to_scrub() const
{
  return pg.peering_state.get_actingset();
}

// 为跨副本校验提取主端身份、大小限制及摘要更新条件。
chunk_validation_policy_t PGScrubber::get_policy() const
{
  return chunk_validation_policy_t{
    .primary = pg.get_primary(),
    // 对象大小上限按字节比较。
    .max_object_size =
      crimson::common::local_conf().get_val<Option::size_t>(
	"osd_max_object_size"),
    // 用配置的命名空间识别命中集对象。
    .hitset_namespace =
      crimson::common::local_conf().get_val<std::string>(
	"osd_hit_set_namespace"),
    // 大型 omap 分别按键数和值的总字节数判定。
    .omap_key_limit =
      crimson::common::local_conf().get_val<uint64_t>(
	"osd_deep_scrub_large_omap_object_key_threshold"),
    .omap_bytes_limit =
      crimson::common::local_conf().get_val<Option::size_t>(
	"osd_deep_scrub_large_omap_object_value_sum_threshold"),
    // 将结果归到本 PG，并分开传递扫描深度和修复意图。
    .pgid = pg.get_pgid(),
    .mode_desc = m_is_deep ? std::string("deep-scrub") : std::string("scrub"),
    .is_repair = m_is_repair,
    // 摘要最小更新年龄以秒计，与策略中记录的时间配合判断。
    .deep_scrub_update_digest_min_age =
      crimson::common::local_conf().get_val<int64_t>(
	"osd_deep_scrub_update_digest_min_age"),
    .chunk_started = ceph_clock_now()
  };
}

// 异步查找下一块的结束边界。
void PGScrubber::request_range(const hobject_t &start)
{
  LOG_PREFIX(PGScrubber::request_range);
  DEBUGDPP("start: {}", pg, start);
  // ScrubFindRange 按抢占后的大小列举对象，经完成事件交回边界。
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubFindRange
    >(start, &pg);
}

// 异步预留选定范围并寻找扫描前要等到的更新版本。
void PGScrubber::reserve_range(const hobject_t &start, const hobject_t &end)
{
  LOG_PREFIX(PGScrubber::reserve_range);
  DEBUGDPP("start: {}, end: {}", pg, start, end);
  // ScrubReserveRange 持有 PG 引用，先取后台锁再申请限流名额，避免占着名额等快照裁剪。
  // 等范围内旧写撤销登记后，若仍持有原预留且未被抢占，先逆查 projected_log，未命中再查 PG 日志。
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubReserveRange
    >(start, end, &pg);
}

// 结束本次范围预留，分别解除后台互斥和客户端等待。
void PGScrubber::release_range()
{
  LOG_PREFIX(PGScrubber::release_range);
  // 预留建立前若已取锁，由 ScrubReserveRange 的退出清理负责解锁。
  if (!blocked) {
    DEBUGDPP("range not reserved, skipping", pg);
    return;
  }
  DEBUGDPP("blocked: {}, releasing pg background_process_lock (range {} .. {})",
	   pg, *blocked, blocked->begin, blocked->end);
  // 建立预留后解锁责任转到这里，即使写已抢占本块，快照裁剪仍要等这把锁。
  pg.background_process_lock.unlock();
  // 抢占路径已兑现过共享通知，只有仍阻塞写时才在这里兑现。
  if (!blocked->freed) {
    // (otherwise - the promise was already resolved, when the chunk was
    // preempted)
    blocked->p.set_value();
  }
  // 清掉预留后旧序号不再匹配，即使下次选中完全相同的范围。
  blocked = std::nullopt;
  // the reserve op might still be waiting for in-flight writes
  // 让仍在等写登记的预留协程复查序号，避免继续操作已撤销的块。
  m_inflight_writes_cv.broadcast();
}

// 主端按 acting 成员分发同一范围的本地扫描和远端请求。
void PGScrubber::scan_range(
  pg_shard_t target,
  eversion_t version,
  bool deep,
  const hobject_t &start,
  const hobject_t &end)
{
  LOG_PREFIX(PGScrubber::scan_range);
  DEBUGDPP("target: {}, version: {}, deep: {}, start: {}, end: {}",
	   pg, target, version, deep, start, end);
  // 用完整 PG 分片身份判断目标是否为本地成员。
  if (target == pg.get_pg_whoami()) {
    // 本地版本等待已在前一状态完成，扫描结果直接回到本机状态机。
    std::ignore = pg.shard_services.start_operation_may_interrupt<
      interruptor, ScrubScan
      >(&pg, deep, true /* local */, start, end);
  } else {
    // 远端发送与扫描完成分离，后续要等对端的扫描图消息。
    std::ignore = pg.shard_services.send_to_osd(
      target.osd,
      crimson::make_message<MOSDRepScrub>(
	// 用对端分片号构造目标 PG，并携带对端必须等到的版本。
	spg_t(pg.get_pgid().pgid, target.shard),
	version,
	pg.get_osdmap_epoch(),
	pg.get_osdmap_epoch(),
	start,
	end,
	deep,
	// the replica may abandon its scan (if a write to the range reaches
	// it) only as long as we, too, are allowed to do so
	// 把当前抢占许可传给副本，消息优先级仍使用固定值。
	m_preemption_data.is_preemptable(),
	64 /* priority, TODO */,
	false /* high_priority TODO */),
      pg.get_osdmap_epoch());
  }
}

// 判断当前分片能否开始扫描，未满足时由提交回调继续推进。
bool PGScrubber::await_update(const eversion_t &version)
{
  LOG_PREFIX(PGScrubber::await_update);
  DEBUGDPP("version: {}", pg, version);
  // 同一巡检器一次只保存一个块的版本等待。
  ceph_assert(!waiting_for_update);
  // Use last_applied_durable rather than the pg log tail: log entries are
  // appended to the in-memory pg log before their transaction commits, so
  // the log tail can appear up to date while the write is still in flight.
  //
  // Additionally, check pending_writes: in a multi-shard Crimson OSD,
  // transactions can commit out of version order.  A later-versioned
  // transaction committing first advances last_applied_durable past
  // 'version', but an earlier in-flight write at a version <= 'version'
  // may still be outstanding.  We must wait until all pending writes with
  // version <= 'version' have committed before starting the scan.
  // 用 PG 已完成版本补充本地提交回调记录的进度。
  if (pg.get_info().last_complete > last_applied_durable) {
    last_applied_durable = pg.get_info().last_complete;
  }
  // 最大已知版本达到目标只是必要条件，还要排除乱序提交留下的空缺。
  if (version <= last_applied_durable) {
    auto it = pending_writes.begin();
    // 例如同一 epoch 内版本 11 先提交而 10 仍在集合中，扫描版本 10 就必须等待。
    if (it == pending_writes.end() || *it > version) {
      return true;
    }
  }
  // 保存目标供 on_log_update 复查，不能仅凭内存日志尾部放行。
  waiting_for_update = version;
  return false;
}

// 副本达到主端要求的版本后启动本地读取并向主端回送扫描图。
void PGScrubber::generate_and_submit_chunk_result(
  const hobject_t &begin,
  const hobject_t &end,
  bool deep)
{
  LOG_PREFIX(PGScrubber::generate_and_submit_chunk_result);
  DEBUGDPP("begin: {}, end: {}, deep: {}", pg, begin, end, deep);
  // 副本先把抢占标志写入回复并通知本地状态机结束，再等待扫描图消息发送。
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ScrubScan
    >(&pg, deep, false /* local */, begin, end);
}

#define LOG_SCRUB_ERROR(MSG, ...) {					\
    auto errorstr = fmt::format(MSG, __VA_ARGS__);			\
    ERRORDPP("{}", pg, errorstr);					\
    pg.get_clog_error() << "pg " << pg.get_pgid() << ": " << errorstr;	\
  }

void PGScrubber::log_object_errors(const inconsistent_obj_wrapper& obj_error,
                                    const hobject_t& hoid)
{
  LOG_PREFIX(PGScrubber::log_object_errors);
  const auto pgid = pg.get_pgid();

  // Identify auth shard for digest and size comparisons.
  // The auth shard has selected_oi=true; decode its object_info_t for message text.
  const librados::shard_info_t* auth_si = nullptr;
  pg_shard_t auth_pg_shard;
  std::string auth_oi_str;
  uint32_t auth_oi_data_digest = 0;
  uint32_t auth_oi_omap_digest = 0;
  uint64_t auth_oi_size = 0;
  for (const auto& [shard_id, shard_info] : obj_error.shards) {
    if (shard_info.selected_oi) {
      auth_si = &shard_info;
      auth_pg_shard = pg_shard_t(shard_id.osd, shard_id_t(shard_id.shard));
      auto oi_it = shard_info.attrs.find(OI_ATTR);
      if (oi_it != shard_info.attrs.end()) {
        try {
          object_info_t auth_oi;
          auto bliter = oi_it->second.cbegin();
          decode(auth_oi, bliter);
          auth_oi_str = fmt::format("{}", auth_oi);
          // Classic scrub logs the replica request id for auth OI details.
          // Crimson stores the originating client request id in the same OI;
          // normalize only this diagnostic copy to keep the log contract.
          const auto reqid_pos = auth_oi_str.find("client.");
          if (reqid_pos != std::string::npos) {
            const auto reqid_end = auth_oi_str.find(' ', reqid_pos);
            auth_oi_str.replace(
              reqid_pos,
              reqid_end == std::string::npos ? std::string::npos :
                                               reqid_end - reqid_pos,
              fmt::format("osd.{}.0:{}", pg.get_primary().osd,
                          auth_oi.last_reqid.tid));
          }
          auth_oi_data_digest = auth_oi.data_digest;
          auth_oi_omap_digest = auth_oi.omap_digest;
          auth_oi_size = auth_oi.size;
        } catch (...) {}
      }
      if (auth_oi_size == 0) {
        auth_oi_size = shard_info.size;  // fallback to physical size
      }
      break;
    }
  }

  // Per-shard loop: emit shard-level error messages.
  // Classic OSD routing:
  //   - shard_info.errors != 0 AND discrepancy found → "shard N soid X : ..."
  //   - shard_info.errors == 0 AND discrepancy found → "soid X : ..." (object-level)
  //   - shard_info.errors != 0 AND no discrepancy   → would go to auth_list in classic
  for (const auto& [shard_id, shard_info] : obj_error.shards) {
    // For replicated pools shard_id.shard == -1 (NO_SHARD); pg_shard_t with
    // NO_SHARD prints just the OSD number, matching classic OSD behaviour.
    pg_shard_t pg_shard(shard_id.osd, shard_id_t(shard_id.shard));

    // ---- Shard-level state errors (always "shard N soid X" prefix) ----

    if (shard_info.has_shard_missing()) {
      auto errorstr = fmt::format("{} shard {} {} : missing",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_read_error()) {
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a read error",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_stat_error()) {
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a stat error",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_snapset_missing()) {
      // Classic scrub_backend.cc:669: "candidate had a missing snapset key"
      // (shard-level message; the "no 'snapset' attr" message is emitted
      // separately by log_snapset_errors at the object level)
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a missing snapset key",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_snapset_corrupted()) {
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a corrupt snapset",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_obj_size_info_mismatch()) {
      // Classic scrub_backend.cc:772: "candidate size X info size Y mismatch"
      // (shard-level short-form message, emitted first)
      uint64_t own_oi_size = 0;
      auto oi_it = shard_info.attrs.find(OI_ATTR);
      if (oi_it != shard_info.attrs.end()) {
        try {
          object_info_t oi;
          auto bliter = oi_it->second.cbegin();
          decode(oi, bliter);
          own_oi_size = oi.size;
        } catch (...) {}
      }
      auto errorstr = fmt::format(
        "{} shard {} soid {} : candidate size {} info size {} mismatch",
        pgid, pg_shard, hoid, shard_info.size, own_oi_size);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
      // Classic: also emits "on disk size (X) does not match object info size (Y)
      // adjusted for ondisk to (Z)" from log_object_errors.
      // For replicated pools Z == Y; EC is not yet supported (FIXME).
      auto errorstr2 = fmt::format(
        "{} {} {} : on disk size ({}) does not match object info size ({}) adjusted for ondisk to ({})",
        m_mode_desc, pgid, hoid,
        shard_info.size, own_oi_size, own_oi_size);
      ERRORDPP("{}", pg, errorstr2);
      pg.get_clog_error() << errorstr2;
    }

    if (shard_info.has_info_missing()) {
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a missing info key",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    if (shard_info.has_info_corrupted()) {
      auto errorstr = fmt::format("{} shard {} soid {} : candidate had a corrupt info",
                                  pgid, pg_shard, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }

    // ---- Detail block: digest and size mismatches (per-shard combined message) ----
    // Matches classic OSD compare_obj_details() which builds a combined string per shard.
    // Skip shards with stat/read errors or missing (no valid digest data).
    // Classic OSD routing:
    //   - shard has errors → "shard N soid X : ..."
    //   - shard has NO errors but has discrepancy → "soid X : ..." (object-level)
    // Auth shard can also get "from auth oi" messages when its own data differs from OI.
    if (!shard_info.has_stat_error() && !shard_info.has_read_error() &&
        !shard_info.has_shard_missing() && auth_si) {
      const bool is_auth = shard_info.selected_oi;

      fmt::memory_buffer out;
      bool discrepancy = false;

      // Cross-shard data digest mismatch (only for non-auth shards since auth
      // compared against itself would always match).
      if (!is_auth &&
          obj_error.has_data_digest_mismatch() &&
          shard_info.data_digest_present &&
          auth_si->data_digest_present &&
          shard_info.data_digest != auth_si->data_digest) {
        fmt::format_to(std::back_inserter(out),
                       "data_digest {:#x} != data_digest {:#x} from shard {}",
                       shard_info.data_digest,
                       auth_si->data_digest,
                       auth_pg_shard);
        discrepancy = true;
      }

      // This shard's digest vs recorded auth OI digest (both auth and non-auth
      // shards can have data_digest_mismatch_info set by scrub_validator).
      if (shard_info.has_data_digest_mismatch_info() && !auth_oi_str.empty()) {
        fmt::format_to(std::back_inserter(out),
                       "{}data_digest {:#x} != data_digest {:#x} from auth oi {}",
                       discrepancy ? ", " : "",
                       shard_info.data_digest,
                       auth_oi_data_digest,
                       auth_oi_str);
        discrepancy = true;
      }

      // Cross-shard omap digest mismatch (only for non-auth shards).
      if (!is_auth &&
          obj_error.has_omap_digest_mismatch() &&
          shard_info.omap_digest_present &&
          auth_si->omap_digest_present &&
          shard_info.omap_digest != auth_si->omap_digest) {
        fmt::format_to(std::back_inserter(out),
                       "{}omap_digest {:#x} != omap_digest {:#x} from shard {}",
                       discrepancy ? ", " : "",
                       shard_info.omap_digest,
                       auth_si->omap_digest,
                       auth_pg_shard);
        discrepancy = true;
      }

      // This shard's omap digest vs recorded auth OI digest.
      if (shard_info.has_omap_digest_mismatch_info() && !auth_oi_str.empty()) {
        fmt::format_to(std::back_inserter(out),
                       "{}omap_digest {:#x} != omap_digest {:#x} from auth oi {}",
                       discrepancy ? ", " : "",
                       shard_info.omap_digest,
                       auth_oi_omap_digest,
                       auth_oi_str);
        discrepancy = true;
      }

      // Size mismatch: this shard's physical size vs auth OI size, and vs auth
      // shard's physical size (only for non-auth shards with SIZE_MISMATCH_INFO).
      // Matches classic compare_obj_details() lines 1659-1678.
      if (!is_auth && shard_info.has_size_mismatch_info() && !auth_oi_str.empty()) {
        fmt::format_to(std::back_inserter(out),
                       "{}size {} != size {} from auth oi {}",
                       discrepancy ? ", " : "",
                       shard_info.size,
                       auth_oi_size,
                       auth_oi_str);
        discrepancy = true;
        // Also emit "from shard N" for the cross-shard physical size difference.
        fmt::format_to(std::back_inserter(out),
                       ", size {} != size {} from shard {}",
                       shard_info.size,
                       auth_si->size,
                       auth_pg_shard);
      }

      // Object info inconsistent (only for non-auth shards — the discrepancy is
      // that this shard's OI doesn't match the auth shard's OI).
      if (!is_auth && obj_error.has_object_info_inconsistency()) {
        fmt::format_to(std::back_inserter(out),
                       "{}object info inconsistent ",
                       discrepancy ? ", " : "");
        discrepancy = true;
      }

      if (discrepancy) {
        // Routing: if shard has shard-level errors → "shard N soid X : ..."
        //          if shard has NO errors → "soid X : ..." (object-level)
        std::string errorstr;
        if (shard_info.errors != 0 ||
          obj_error.has_object_info_inconsistency()) {
          errorstr = fmt::format("{} shard {} soid {} : {}",
                                 pgid, pg_shard, hoid,
                                 fmt::to_string(out));
        } else {
          errorstr = fmt::format("{} soid {} : {}",
                                 pgid, hoid,
                                 fmt::to_string(out));
        }
        ERRORDPP("{}", pg, errorstr);
        pg.get_clog_error() << errorstr;
      }
    }
  }

  // "scrub {pgid} {hoid} : no '_' attr" — emitted when any shard is missing
  // the OI attr.  Matches classic OSD's primary-shard scan log (scrub_backend.cc).
  if (obj_error.union_shards.has_info_missing()) {
    const char* prefix = m_is_deep ? "deep-scrub" : "scrub";
    auto errorstr = fmt::format("{} {} {} : no '{}' attr",
                  prefix, pgid, hoid, OI_ATTR);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }

  // "deep-scrub {pgid} {hoid} : can't decode 'snapset' attr <err>" — emitted when
  // any shard has a corrupted snapset.  Re-decode to get the exception message.
  // Prefix is "deep-scrub" for deep scrubs, "scrub" for shallow.
  if (obj_error.union_shards.has_snapset_corrupted()) {
    for (const auto& [shard_id, shard_info] : obj_error.shards) {
      if (shard_info.has_snapset_corrupted()) {
        auto ss_it = shard_info.attrs.find(SS_ATTR);
        if (ss_it != shard_info.attrs.end()) {
          std::string exc_what;
          try {
            SnapSet ss;
            auto bliter = ss_it->second.cbegin();
            ::decode(ss, bliter);
            exc_what = "decode succeeded unexpectedly";
          } catch (const ceph::buffer::error& e) {
            exc_what = e.what();
          } catch (...) {
            exc_what = "unknown error";
          }
          const char* prefix = m_is_deep ? "deep-scrub" : "scrub";
          auto errorstr = fmt::format("{} {} {} : can't decode '{}' attr {}",
                                      prefix, pgid, hoid, SS_ATTR, exc_what);
          ERRORDPP("{}", pg, errorstr);
          pg.get_clog_error() << errorstr;
        }
        break;  // Only emit once per object.
      }
    }
  }

  // "failed to pick suitable auth object" — classic for_empty_auth_list() message
  // when all shards have errors so auth_list is empty AND object_errors is empty.
  // In crimson: all shards have shard_info.errors != 0 (none has clean errors=0).
  // "failed to pick suitable object info" — no shard has selected_oi=true (no auth).
  {
    bool any_selected = std::any_of(
      obj_error.shards.begin(), obj_error.shards.end(),
      [](const auto& p) { return p.second.selected_oi; });
    // "all shards have errors" = no shard has errors==0 (would have been auth_list)
    bool all_shards_have_errors = std::all_of(
      obj_error.shards.begin(), obj_error.shards.end(),
      [](const auto& p) { return p.second.errors != 0; });

    if (any_selected && all_shards_have_errors) {
      // Auth was selected but itself has errors → classic auth_list is empty.
      auto errorstr = fmt::format("{} soid {} : failed to pick suitable auth object",
                                  pgid, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    } else if (!any_selected) {
      // No auth at all → info missing/corrupt on all shards.
      auto errorstr = fmt::format("{} soid {} : failed to pick suitable object info",
                                  pgid, hoid);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }
  }

  // Attribute mismatches: collect the specific attr names from shard data.
  if (obj_error.has_attr_value_mismatch() || obj_error.has_attr_name_mismatch()) {
    // Identify the auth shard and the candidate shard.
    const librados::shard_info_t* auth_si_ptr = nullptr;
    for (const auto& [shard_id, shard_info] : obj_error.shards) {
      if (shard_info.selected_oi) {
        auth_si_ptr = &shard_info;
        break;
      }
    }

    // Exclude the same system attrs as compare_candidate_to_authoritative.
    auto is_sys = [](const std::string& k) {
      return k == OI_ATTR || k == SS_ATTR || k == "omap_header";
    };

    // Compare every non-authoritative shard against the auth shard.  Classic
    // calls compare_candidate_to_authoritative() once per candidate, so a
    // mismatch on any replica has to be reported; examining only one shard
    // silently dropped the message whenever the damaged replica was not the
    // one that happened to sort last.
    //
    // Order matters: the test scripts grep for the classic sequence (value
    // mismatches, then auth-only names, then candidate-only names), so keep
    // insertion order and use a separate set only to suppress duplicates
    // contributed by several replicas.
    std::vector<std::string> attr_error_list;
    std::set<std::string> attr_error_seen;
    auto add_attr_error = [&attr_error_list, &attr_error_seen](std::string e) {
      if (attr_error_seen.insert(e).second) {
        attr_error_list.push_back(std::move(e));
      }
    };
    if (auth_si_ptr) {
      for (const auto& [shard_id, cand_si] : obj_error.shards) {
        if (cand_si.selected_oi) continue;
        // obj_error.shards carries every evaluated shard, including ones that
        // do not hold the object at all, whose attrs map is simply empty.
        // Comparing those would synthesise an "attr name mismatch" for every
        // user attr on the auth shard.  Skip them, as
        // compare_candidate_to_authoritative() does.
        if (cand_si.has_shard_missing() ||
            cand_si.has_stat_error() ||
            cand_si.has_read_error()) {
          continue;
        }
        // Value mismatches: same key, different value.
        for (const auto& [k, av] : auth_si_ptr->attrs) {
          if (is_sys(k)) continue;
          auto cit = cand_si.attrs.find(k);
          if (cit != cand_si.attrs.end() && !av.contents_equal(cit->second)) {
            add_attr_error("attr value mismatch '" + k + "'");
          }
        }
        // Name mismatches: key in auth but not in cand.
        for (const auto& [k, av] : auth_si_ptr->attrs) {
          if (is_sys(k)) continue;
          if (cand_si.attrs.find(k) == cand_si.attrs.end()) {
            add_attr_error("attr name mismatch '" + k + "'");
          }
        }
        // Name mismatches: key in cand but not in auth.
        for (const auto& [k, cv] : cand_si.attrs) {
          if (is_sys(k)) continue;
          if (auth_si_ptr->attrs.find(k) == auth_si_ptr->attrs.end()) {
            add_attr_error("attr name mismatch '" + k + "'");
          }
        }
      }
    }
    std::string attr_errors;
    for (const auto& e : attr_error_list) {
      if (!attr_errors.empty()) attr_errors += ", ";
      attr_errors += e;
    }

    if (!attr_errors.empty()) {
      auto errorstr = fmt::format("{} soid {} : {}",
                                  pgid, hoid, attr_errors);
      ERRORDPP("{}", pg, errorstr);
      pg.get_clog_error() << errorstr;
    }
  }

  if (obj_error.has_size_too_large()) {
    uint64_t obj_size = 0;
    uint64_t max_size = crimson::common::local_conf().get_val<Option::size_t>(
      "osd_max_object_size");
    // Get actual size from any shard that has it.
    for (const auto& [shard_id, shard_info] : obj_error.shards) {
      if (!shard_info.has_shard_missing()) {
        obj_size = shard_info.size;
        break;
      }
    }
    auto errorstr = fmt::format("{} soid {} : size {} > {} is too large",
                                pgid, hoid, obj_size, max_size);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }

  if (obj_error.has_snapset_inconsistency()) {
    auto errorstr = fmt::format("{} soid {} : snapset inconsistent",
                                pgid, hoid);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }
}

void PGScrubber::log_snapset_errors(
  const inconsistent_snapset_wrapper& snapset_error,
  const std::map<hobject_t, hobject_t>& object_hoids)
{
  LOG_PREFIX(PGScrubber::log_snapset_errors);
  const auto pgid = pg.get_pgid();
  const char* prefix = m_is_deep ? "deep-scrub" : "scrub";

  // Prefer the real hobject_t recorded by the validator: inconsistent_snapset_t
  // only carries name/locator/nspace/snap, so a hobject_t rebuilt from it has
  // hash 0 and every cluster-log line below would name a bogus object
  // (1:00000000:::obj:head).  Fall back to the rebuilt one if the lookup
  // fails, which is still better than dropping the message.
  auto hoid_it = std::find_if(
    object_hoids.begin(), object_hoids.end(),
    [&snapset_error](const auto& kv) {
      return kv.first.oid.name == snapset_error.object.name &&
             kv.first.snap == snapid_t{snapset_error.object.snap} &&
             kv.first.nspace == snapset_error.object.nspace &&
             kv.first.get_key() == snapset_error.object.locator;
    });

  hobject_t hoid;
  if (hoid_it != object_hoids.end()) {
    hoid = hoid_it->second;
  } else {
    hoid.oid.name = snapset_error.object.name;
    hoid.set_key(snapset_error.object.locator);
    hoid.nspace = snapset_error.object.nspace;
    hoid.snap = snapid_t{snapset_error.object.snap};
    hoid.pool = pgid.pgid.pool();
  }

  // "no 'snapset' attr" — head with SNAPSET_MISSING.
  // Classic: "scrub {pgid} {head_hoid} : no 'snapset' attr"
  if (snapset_error.snapset_missing()) {
    auto errorstr = fmt::format("{} {} {} : no '{}' attr",
                                prefix, pgid, hoid, SS_ATTR);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }

  // "can't decode 'snapset' attr" — head with SNAPSET_CORRUPTED.
  // Classic: "scrub {pgid} {head_hoid} : can't decode 'snapset' attr <err>"
  if (snapset_error.snapset_corrupted()) {
    auto errorstr = fmt::format("{} {} {} : can't decode '{}' attr decode error",
                                prefix, pgid, hoid, SS_ATTR);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }

  // "is an unexpected clone" — two sources:
  //   (a) extra clones listed in the HEAD wrapper's clones vector.
  //       Classic: "scrub {pgid} {clone_hoid} : is an unexpected clone"
  //   (b) orphan headless clones (head absent from object_set); their
  //       snapset_error entry is a clone entry with headless() set.
  for (const auto& clone_snap : snapset_error.clones) {
    // A clone shares everything with its head but the snap id - including the
    // hash - so derive it from the head rather than rebuilding from the
    // wrapper, which would leave the hash at 0.
    hobject_t clone_obj = hoid;
    clone_obj.snap = clone_snap;

    auto errorstr = fmt::format("scrub {} {} : is an unexpected clone",
                                pgid, clone_obj);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }
  // (b): orphan headless clone entry — the snap is in the object itself.
  if (snapset_error.headless() && hoid.is_snap()) {
    auto errorstr = fmt::format("scrub {} {} : is an unexpected clone",
                                pgid, hoid);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }

  // "no '_' attr" — clone with INFO_MISSING (no OI attr found on any shard).
  // Classic: "scrub {pgid} {clone_hoid} : no '_' attr"
  if (snapset_error.info_missing() && hoid.is_snap()) {
    auto errorstr = fmt::format("{} {} {} : no '{}' attr",
                                prefix, pgid, hoid, OI_ATTR);
    ERRORDPP("{}", pg, errorstr);
    pg.get_clog_error() << errorstr;
  }
}

// 接收已完成跨分片校验的块，累计错误并为后续异步操作建立新一代计数。
void PGScrubber::emit_chunk_result(
  const request_range_result_t &range,
  chunk_result_t &&result)
{
  LOG_PREFIX(PGScrubber::emit_chunk_result);
  // 切换代号后，旧块迟到的回调不能扣减本块计数。
  ++m_digest_updates_generation;
  // 清空旧摘要任务和计数，再由本块扫描图生成新任务。
  m_digest_updates_to_start.clear();
  m_digest_updates_pending = 0;
  // 只有校验报告错误时才更新错误存储和修复计数。
  if (result.has_errors()) {
    ERRORDPP("Scrub errors found. range: {}, result: {}", pg, range, result);

    // Log detailed error messages for each inconsistent object
    // This matches the classic OSD behavior where individual object errors
    // are logged to the cluster log
    for (const auto& obj_error : result.object_errors) {
      // Look up the full hobject_t by matching name + snap + nspace.
      // The map is keyed by hobject_t so we can't use a name-only lookup;
      // find the first entry whose hobject_t components match the error's
      // object_id fields.
      auto hoid_it = std::find_if(
        result.object_hoids.begin(), result.object_hoids.end(),
        [&obj_error](const auto& kv) {
          return kv.first.oid.name == obj_error.object.name &&
                 kv.first.snap == snapid_t{obj_error.object.snap} &&
                 kv.first.nspace == obj_error.object.nspace &&
                 kv.first.get_key() == obj_error.object.locator;
        });
      if (hoid_it != result.object_hoids.end()) {
        log_object_errors(obj_error, hoid_it->second);
      }
    }

    // Replay classic-format snapset log messages generated in evaluate_snapset()
    // while the SnapSet data was in scope.  These match the line-for-line output
    // of classic's scrub_backend.cc and are what the test scripts grep for.
    for (const auto& [level, msg] : result.snapset_log_messages) {
      if (level == 'I') {
        INFODPP("{}", pg, msg);
        pg.get_clog_info() << msg;
      } else {
        ERRORDPP("{}", pg, msg);
        pg.get_clog_error() << msg;
      }
    }

    // Log snapset errors (primary-shard errors, stored + counted)
    for (const auto& snapset_error : result.snapset_errors) {
      log_snapset_errors(snapset_error, result.object_hoids);
    }
    // Log replica-shard snapset errors (logged only, not stored)
    for (const auto& snapset_error : result.replica_snapset_errors) {
      log_snapset_errors(snapset_error, result.object_hoids);
    }

    // Store errors for retrieval by rados list-inconsistent-obj
    // Dual-store approach matching classic OSD's ScrubStore behavior:
    // Deep scrub: store all errors in BOTH deep_errors and shallow_errors (unfiltered)
    // Shallow scrub: store only filtered errors in shallow_errors, leave deep_errors unchanged

    // 深巡检保留完整对象记录，供后续浅巡检查询时按版本合并。
    if (m_is_deep) {
      // Deep scrub: store unfiltered errors in deep_errors
      m_deep_errors.insert(m_deep_errors.end(),
                           result.object_errors.begin(),
                           result.object_errors.end());
    }

    // Both deep and shallow scrubs: store filtered errors in shallow_errors
    // Matching classic OSD behavior: filter object-level and union_shards errors only
    // 两种深度都生成浅记录，复制后再过滤以保留原始校验结果。
    for (const auto& obj_error : result.object_errors) {
      auto filtered_error = obj_error;
      // Filter to keep only shallow errors at object level and union_shards level
      // 掩码仅作用于对象级与分片汇总错误位，分片明细仍来自原记录。
      filtered_error.errors &= librados::obj_err_t::SHALLOW_ERRORS;
      filtered_error.union_shards.errors &= librados::err_t::SHALLOW_ERRORS;
      // Note: individual shard errors are NOT filtered (matching classic OSD)

      // 即使掩码结果为零也保留该对象条目。
      m_shallow_errors.push_back(filtered_error);
    }
    // 查询存储追加主端快照集错误，副本快照集错误仅在上方记录日志。
    m_stored_snapset_errors.insert(m_stored_snapset_errors.end(),
                                   result.snapset_errors.begin(),
                                   result.snapset_errors.end());

    DEBUGDPP("Stored {} object errors, total now: shallow={} deep={}", pg,
             result.object_errors.size(), m_shallow_errors.size(), m_deep_errors.size());

    // Accumulate missing/inconsistent/error counts across chunks.
    // Emitted once at end of scrub in emit_scrub_result (matches classic OSD).
    //
    // Classic OSD counts an object as inconsistent only when inconsistents()
    // is called, which requires opt_ers.has_value() from for_empty_auth_list().
    // Two cases cause opt_ers=nullopt (object NOT counted as inconsistent):
    //   1. "failed to pick suitable object info": !is_auth_available — no shard
    //      has selected_oi=true (all shards have blocking errors on OI).
    //      (scrub_backend.cc:982-1001 — m_missing/m_inconsistent not populated)
    //   2. "failed to pick suitable auth object": all shards have shard-level
    //      errors (auth_list and obj_errors both empty → nullopt).
    //      (scrub_backend.cc:1066-1070 — for_empty_auth_list returns nullopt)
    // In crimson these cases are detectable via:
    //   Case 1: no shard has selected_oi=true
    //   Case 2: selected_oi is set (auth chosen) but ALL shards have errors
    // 按对象分类，任一分片缺失就把整个对象归入缺失一类。
    for (const auto& obj_error : result.object_errors) {
      bool has_missing = false;
      // 找到首个缺失分片即可停止，多个缺失副本也只算一个对象。
      for (const auto& [shard_id, shard_info] : obj_error.shards) {
        if (shard_info.has_shard_missing()) {
          has_missing = true;
          break;
        }
      }
      // 缺失优先于不一致，避免同一对象在两类里重复计数。
      if (has_missing) {
        m_total_missing_count++;
      } else if (obj_error.errors || obj_error.union_shards.errors) {
        // Match classic: skip objects where no auth was selected (case 1)
        // or where all shards have errors so auth_list was empty (case 2).
        // 对其余有错误的对象，检查是否选出了对象信息来源。
        const bool any_selected_oi = std::any_of(
          obj_error.shards.begin(), obj_error.shards.end(),
          [](const auto& p) { return p.second.selected_oi; });
        // 还需排除所有分片都带错误的情况。
        const bool all_shards_have_errors = std::all_of(
          obj_error.shards.begin(), obj_error.shards.end(),
          [](const auto& p) { return p.second.errors != 0; });
        // 有选定来源且至少一个分片无错才计入不一致对象数。
        if (any_selected_oi && !all_shards_have_errors) {
          m_total_inconsistent_count++;
        }
      }
    }
    // Snapset errors are reported separately; classic scrub counts only
    // per-shard object errors as "inconsistent objects".
    // 错误总数取校验统计，不能用两类对象数相加替代。
    m_total_error_count += result.stats.num_scrub_errors;

    // If this is a repair scrub, initiate repairs for inconsistent objects
    // Use the object_hoids map which has the correct hobject_t with hash
    // 修复模式下才修改 PG 的缺失记录。
    if (m_is_repair) {
      // 返回值按被标记的副本计数，数据恢复要等整轮结束后另行触发。
      int fixed = scrub_process_inconsistent(result.object_errors, result.object_hoids);
      // 同步增加修复项和副本数，后续统计纠正只增加前者。
      m_fixed_count += fixed;
      m_objects_repaired += fixed;
      DEBUGDPP("Initiated repair for {} object copies", pg, fixed);
    }
  } else {
    DEBUGDPP("Chunk complete. range: {}", pg, range);
  }

  // Emit cluster-log WARN for large-omap objects, matching classic OSD's
  // ScrubBackend::collect_omap_stats() which calls clog.do_log(CLOG_WARN, ...).
  // Replay fix_digest repair messages (matches classic errstream logged via
  // clog.error() in compare_smaps(), scrub_backend.cc line 1328).  Emitted
  // outside the has_errors() block on purpose: evaluate_object()'s fix_digest
  // path clears the auth shard's DATA_DIGEST_MISMATCH_INFO so the object is
  // deliberately not reported as inconsistent, yet the digest is still
  // rewritten via missing_digest.  Gating on has_errors() silently dropped the
  // "repairing object info data_digest" line for exactly that case.
  for (const auto& msg : result.repair_messages) {
    ERRORDPP("{}", pg, msg);
    pg.get_clog_error() << msg;
  }

  // Classic gates on m_large_omap_warning_issued so only the first large-omap
  // object per chunk is logged; we collected one entry per large object, so emit
  // them all (in practice the list is almost always length 0 or 1).
  for (const auto &lo : result.large_omap_warnings) {
    auto warn_msg = fmt::format(
      "Large omap object found. Object: {} PG: {} Key count: {} Size "
      "(bytes): {}\n",
      lo.hoid, pg.get_pgid(), lo.key_count, lo.value_size);
    WARNDPP("{}", pg, warn_msg);
    pg.get_clog_warn() << warn_msg;
  }

  // For deep scrubs, write back any newly-computed digests to the objects'
  // object_info_t attrs.  This mirrors classic OSD's submit_digest_fixes /
  // PrimaryLogScrub path: after deep scan the authoritative digest is stored
  // persistently in oi so future scrubs (and repair) can compare against it.
  // The updates are not started here: a digest update of a clone rewrites
  // that clone's SnapMapper entry, and must not run while the entry is
  // being checked (see scan_snaps()). start_digest_updates() is called once
  // the chunk's SnapMapper checks are done.
  // 只有主端深巡检会暂存待回写的摘要，正常块也可能缺少摘要。
  if (m_is_deep && pg.is_primary() && !result.missing_digest.empty()) {
    DEBUGDPP("{} digest write-backs to submit", pg, result.missing_digest.size());
    // 移交待办列表，等 SnapMapper 检查全部退出后再启动。
    m_digest_updates_to_start = std::move(result.missing_digest);
  }

  // Track the number of objects scrubbed in this chunk
  // result.stats.num_objects contains the count of objects in this chunk
  // 跨块累计对象数，用于整轮收尾的 PG 统计。
  m_objects_scrubbed_in_chunk += result.stats.num_objects;
}

// 每个快照映射检查或摘要操作退出时归还一次计数。
void PGScrubber::on_digest_update_complete(uint64_t generation)
{
  // 会话重置或切换块后忽略旧代回调，避免误唤醒新块。
  if (generation != m_digest_updates_generation) {
    return;
  }

  // 当前代的回调必须有对应的未完成项。
  ceph_assert(m_digest_updates_pending > 0);
  // 启动循环还持有额外计数时，即使最后一个操作同步退出也由启动方推进。
  if (--m_digest_updates_pending > 0) {
    return;
  }

  // Either the last of the chunk's SnapMapper checks is done, and the
  // digest updates can now be started; or the digest updates, too, are done.
  // 映射检查归零后尝试启动摘要回写，回写也无在途项时才通知状态机。
  if (!start_digest_updates()) {
    handle_event(ScrubContext::digest_updates_complete_t{});
  }
}

// 在快照映射检查结束后一次取走待办摘要，返回是否还需等待。
bool PGScrubber::start_digest_updates()
{
  LOG_PREFIX(PGScrubber::start_digest_updates);
  // 克隆摘要回写也会修改快照映射，不能与前一批检查并行。
  ceph_assert(m_digest_updates_pending == 0);
  // 没有待办时，调用者可直接发出完成事件。
  if (m_digest_updates_to_start.empty()) {
    return false;
  }

  // 先取走并清空列表，防止最后一个回调再次提交同一批任务。
  const auto updates = std::exchange(m_digest_updates_to_start, {});
  DEBUGDPP("submitting {} digest write-backs", pg, updates.size());
  // as in scan_snaps(): the extra one keeps the count from dropping to zero
  // while we are still here.
  // 多计一项以防操作立即完成，在提交循环内重入状态机。
  m_digest_updates_pending = updates.size() + 1;
  // 每个对象单独回写数据和 omap 摘要，并携带当前块代号。
  for (const auto &du : updates) {
    // ScrubDigestUpdate 提交后等 all_completed，对象已消失时跳过回写，两条路径退出时都归还计数。
    std::ignore = pg.shard_services.start_operation_may_interrupt<
      interruptor, ScrubDigestUpdate>(
        &pg, du.oid, du.data_digest, du.omap_digest,
        m_digest_updates_generation);
  }
  // 撤去提交期间的额外计数，若已全部完成则由调用者负责通知。
  return --m_digest_updates_pending > 0;
}

// 从对象错误中选定恢复来源，将可修复的坏副本登记为缺失。
int PGScrubber::scrub_process_inconsistent(
  const std::vector<inconsistent_obj_wrapper>& object_errors,
  const std::map<hobject_t, hobject_t>& object_hoids)
{
  LOG_PREFIX(PGScrubber::scrub_process_inconsistent);
  DEBUGDPP("Processing {} inconsistent objects for repair",
           pg, object_errors.size());

  int fixed_count = 0;

  // 每个对象独立选择来源和目标，某个对象无法修复时继续处理下一个。
  for (const auto& obj_error : object_errors) {
    // Find the full hobject_t by matching name + snap + nspace.
    // 按名称、快照、命名空间及定位键找回带真实哈希的对象标识。
    auto it = std::find_if(
      object_hoids.begin(), object_hoids.end(),
      [&obj_error](const auto& kv) {
        return kv.first.oid.name == obj_error.object.name &&
               kv.first.snap == snapid_t{obj_error.object.snap} &&
               kv.first.nspace == obj_error.object.nspace &&
               kv.first.get_key() == obj_error.object.locator;
      });
    // 找不到完整标识就跳过，不能用查询用的固定哈希标记缺失。
    if (it == object_hoids.end()) {
      ERRORDPP("Could not find hobject_t for inconsistent object: name={}",
               pg, obj_error.object.name);
      continue;
    }

    const hobject_t& oid = it->second;
    DEBUGDPP("Found object {} with hash {:x}", pg, oid, oid.get_hash());

    // Find the authoritative shard and the shards with errors.
    // 分开记录选定的对象信息来源和需要恢复的分片。
    pg_shard_t auth_shard;
    const librados::shard_info_t* auth_shard_info = nullptr;
    std::set<pg_shard_t> bad_shards;

    // Also track clean shards (no errors) to use as fallback repair source
    // when the selected auth shard itself has errors.
    // 保留首个无错误分片，供已选来源本身有错时替换。
    pg_shard_t clean_shard;
    const librados::shard_info_t* clean_shard_info = nullptr;

    // Iterate through all shards to find auth and bad ones
    // 逐个把错误报告中的 OSD 和分片号还原成 PG 分片身份。
    for (const auto& [shard_id, shard_info] : obj_error.shards) {
      pg_shard_t pg_shard(shard_id.osd, shard_id_t(shard_id.shard));

      // 以校验阶段选中的对象信息作为初始权威来源。
      if (shard_info.selected_oi) {
        // This is the authoritative shard
        auth_shard = pg_shard;
        auth_shard_info = &shard_info;
      }

      // 只记录首个干净候选，未选出权威来源时不会单独使用它。
      if (!shard_info.has_errors() && !clean_shard_info) {
        // Track the first clean shard as a potential fallback repair source
        clean_shard = pg_shard;
        clean_shard_info = &shard_info;
      }

      // 只把有错误的分片纳入潜在恢复目标。
      if (shard_info.has_errors()) {
        // Repairing a primary-local object that is present but has missing/
        // corrupted OI metadata can currently abort in recovery metadata load.
        // Skip marking that local copy missing; keep repairing other shards.
        // 本地对象信息缺失或损坏时跳过本地标缺，避免依赖不可用的元数据。
        if (pg_shard == pg.get_pg_whoami() &&
            (shard_info.has_info_missing() || shard_info.has_info_corrupted())) {
          DEBUGDPP("Skipping unsafe local repair mark for {} on shard {} (info missing/corrupted)",
                   pg, oid, pg_shard);
          continue;
        }
        // 用集合去重，后续每个目标分片只标记一次。
        bad_shards.insert(pg_shard);
      }
    }

    // 只有校验已经选出来源时才考虑替换它。
    if (auth_shard_info) {
      // 原来源有错且存在干净副本时，从干净副本获取恢复版本。
      if (auth_shard_info->has_errors() && clean_shard_info) {
        // The selected auth shard itself has errors (e.g. OMAP_DIGEST_MISMATCH_INFO
        // set after auth selection because the primary's omap differs from its OI).
        // It cannot repair itself by copying from itself — use a clean shard as the
        // actual repair source, and also mark the auth shard as bad so recovery
        // overwrites it from the clean copy.
        DEBUGDPP("Auth shard {} has errors, switching repair source to clean shard {}",
                 pg, auth_shard, clean_shard);
        auth_shard = clean_shard;
        auth_shard_info = clean_shard_info;
      }
      // Never mark the repair source shard as missing.
      // 最终来源不能同时被标记为待恢复目标。
      bad_shards.erase(auth_shard);
    }

    // 必须同时有待修副本和选定来源，才能确定恢复版本。
    if (!bad_shards.empty() && auth_shard_info) {
      // Get the version from the authoritative shard's object_info.
      // Classic OSD (scrub_backend.cc repair_object()) calls ceph_abort() if
      // the auth-shard OI cannot be decoded, because auth selection guarantees
      // a decodable OI.  We log an error and skip instead, but we must NOT
      // count the object as fixed when that happens — counting before the
      // decode would falsely satisfy (m_fixed_count == total_errors) and clear
      // PG_STATE_INCONSISTENT even though no repair was performed.
      std::optional<eversion_t> repair_version;
      try {
        object_info_t oi;
        // 从来源的对象信息属性提取完整版本，不能用巡检开始的地图版本替代。
        auto it = auth_shard_info->attrs.find(OI_ATTR);
        if (it != auth_shard_info->attrs.end()) {
          auto bliter = it->second.cbegin();
          // 解码成功后才保存版本，缺属性或解码异常都不产生可用版本。
          decode(oi, bliter);
          repair_version = oi.version;
          DEBUGDPP("Got version {} from authoritative shard {} for object {}, is_data_digest={} data_digest=0x{:x} flags=0x{:x}",
                   pg, *repair_version, auth_shard, oid, oi.is_data_digest(), oi.data_digest, (uint32_t)oi.flags);
        } else {
          ERRORDPP("Authoritative shard {} missing OI_ATTR for object {}",
                   pg, auth_shard, oid);
        }
      } catch (...) {
        ERRORDPP("Failed to decode object_info for {}, skipping repair for this object",
                 pg, oid);
      }

      // 无法取得权威版本时放弃该对象，其他对象仍可继续修复。
      if (!repair_version.has_value()) {
        DEBUGDPP("Skipping repair mark for {} due to missing authoritative version", pg, oid);
        continue;
      }

      // Mark objects as missing on bad shards and count them as fixed only
      // after the repair is actually queued (matches scrub_backend.cc:376/383
      // where fixed_cnt is incremented after repair_object() succeeds).
      // 对每个坏分片登记同一权威版本，交由后续 PG 恢复流程补齐。
      for (const auto& bad_shard : bad_shards) {
        pg.peering_state.force_object_missing(bad_shard, oid, *repair_version);
        DEBUGDPP("Marked object {} as missing on shard {} with version {}",
                 pg, oid, bad_shard, *repair_version);
      }
      // 按标缺副本数记账，此处尚未等待恢复 I/O。
      fixed_count += bad_shards.size();
    }
  }

  return fixed_count;
}

// 汇总整轮校验，更新 PG 历史并按修复结果安排后续工作。
void PGScrubber::emit_scrub_result(
  bool deep,
  object_stat_sum_t in_stats)
{
  LOG_PREFIX(PGScrubber::emit_scrub_result);
  DEBUGDPP("objects_scrubbed: {}", pg, m_objects_scrubbed_in_chunk);

  // Sort snapset errors to match classic OSD's omap-key order across all
  // chunks: classic stores them under to_snap_key(), i.e. the string form of
  // the full hobject (pool, hash, snap in hex, name, locator, nspace).
  // Cross-chunk ordering requires a final global sort here once all chunks
  // have been accumulated into m_stored_snapset_errors.
  // 快照集查询直接遍历向量，收尾时先按客户端分页键排序。
  {
    const int64_t pool = pg.get_pgid().pgid.pool();
    std::vector<std::pair<std::string, inconsistent_snapset_wrapper>> keyed;
    keyed.reserve(m_stored_snapset_errors.size());
    // 为每条记录只生成一次排序键，再移交记录内容。
    for (auto& e : m_stored_snapset_errors) {
      keyed.emplace_back(snap_error_key(pool, e.object), std::move(e));
    }
    // 相同键保留原始顺序，保证后续按键遍历的次序稳定。
    std::stable_sort(keyed.begin(), keyed.end(),
      [](const auto& a, const auto& b) { return a.first < b.first; });
    // 将排好序的记录移回存储，丢弃临时排序键。
    m_stored_snapset_errors.clear();
    for (auto& [_, e] : keyed) {
      m_stored_snapset_errors.push_back(std::move(e));
    }
  }

  // 在同一次 PG 统计更新中核对扫描结果并写入巡检历史。
  pg.peering_state.update_stats(
    [this, FNAME, deep, &in_stats](auto &history, auto &pg_stats) {
      // Adopt the stats recomputed by scrub, but only the scrub-checked group
      // (see foreach_scrub_checked_stat).  Assigning the whole
      // pg_stats.stats.sum = in_stats would also clobber the scrub-maintained
      // members that this scrub did not compute -- e.g. a shallow scrub
      // reports num_deep_scrub_errors/num_omap_*/num_large_omap_objects as 0,
      // erasing the values recorded by the last deep scrub -- and counters
      // such as num_rd/num_wr that scrub does not track.  The maintained
      // group is updated separately in step 2.
      // 共用覆盖逻辑，只替换巡检能够重建的统计字段。
      auto adopt_checked_stats = [&pg_stats, &in_stats]() {
        // 逐个成员指针复制本轮实测值，其他 PG 统计保持原值。
        foreach_scrub_checked_stat(
          [&pg_stats, &in_stats](
            const auto& /*name*/, auto statptr, const auto& /*invalid*/) {
            pg_stats.stats.sum.*statptr = in_stats.*statptr;
          });
        // 采用重建值后撤销这些统计项各自的失效标志。
        pg_stats.dirty_stats_invalid = false;
        pg_stats.omap_stats_invalid = false;
        pg_stats.hitset_stats_invalid = false;
        pg_stats.hitset_bytes_stats_invalid = false;
        pg_stats.pin_stats_invalid = false;
        pg_stats.manifest_stats_invalid = false;
      };

      // Handle invalid stats, in case of split/merge
      // 整体统计已失效时先重建，避免把已知无效的旧值算作新错误。
      if (pg_stats.stats_invalid) {
        adopt_checked_stats();
        pg_stats.stats_invalid = false;
        DEBUGDPP(" repaired invalid stats! ", pg);
        // Deliberately fall through.  Classic OSD performs this replacement in
        // its own update_stats() call (PrimaryLogScrub::_scrub_finish()) and
        // then goes on to update the scrub timestamps and error counts in
        // PgScrubber::scrub_finish().  Returning here would skip all of that,
        // leaving history.last_scrub_stamp unchanged - so the PG would be
        // re-selected for scrubbing immediately - and never publishing the
        // errors this scrub found.  Note the step 1 mismatch check below now
        // compares in_stats against itself and correctly reports no mismatch.
      }

      // Step 1: detect a stat mismatch against the *current* pg_stats before
      // any scrub-maintained fields are overwritten.  This mirrors classic OSD
      // PrimaryLogScrub::_scrub_finish(), which increments m_shallow_errors
      // (and m_fixed_count on repair) before the m_fixed_count == total_errors
      // reconciliation.  Doing this first ensures:
      //   a) foreach_scrub_maintained_stat (step 2) copies the already-correct
      //      in_stats (mismatch included) into pg_stats, so the error shows up
      //      on shallow scrubs too (fixes bug B).
      //   b) the repair reconciliation (step 3) sees a total_errors and
      //      m_fixed_count that both include the mismatch, so a repair that
      //      fixes every object error plus the stat mismatch correctly zeroes
      //      the counts and leaves the PG clean (fixes bug A).
      bool stat_mismatch = false;
      // 逐项核对有效统计，任一差异都会保留到循环结束。
      foreach_scrub_checked_stat(
        [&pg_stats, &in_stats, &stat_mismatch](
          const auto& /*name*/, auto statptr, const auto& invalid_predicate) {
          // 对明确失效的单项跳过比较，避免用无效值判错。
          if (!invalid_predicate(pg_stats) &&
              (in_stats.*statptr != pg_stats.stats.sum.*statptr)) {
            stat_mismatch = true;
          }
        });
      // 多个字段不匹配也只按一次统计偏差处理。
      if (stat_mismatch) {
        auto &s = pg_stats.stats.sum;
        const char* scrub_prefix = deep ? "deep-scrub" : "scrub";
        auto mismatch_msg = fmt::format(
          "{} {} : stat mismatch, got "
          "{}/{} objects, {}/{} clones, {}/{} dirty, {}/{} omap, "
          "{}/{} pinned, {}/{} hit_set_archive, {}/{} whiteouts, "
          "{}/{} bytes, {}/{} manifest objects, {}/{} hit_set_archive bytes.",
          pg.get_pgid(), scrub_prefix,
          in_stats.num_objects, s.num_objects,
          in_stats.num_object_clones, s.num_object_clones,
          in_stats.num_objects_dirty, s.num_objects_dirty,
          in_stats.num_objects_omap, s.num_objects_omap,
          in_stats.num_objects_pinned, s.num_objects_pinned,
          in_stats.num_objects_hit_set_archive, s.num_objects_hit_set_archive,
          in_stats.num_whiteouts, s.num_whiteouts,
          in_stats.num_bytes, s.num_bytes,
          in_stats.num_objects_manifest, s.num_objects_manifest,
          in_stats.num_bytes_hit_set_archive, s.num_bytes_hit_set_archive);
        // 同轮已有校验错误时，额外把统计偏差计为一次浅错误。
        if (m_total_error_count > 0) {
          // Object-level errors were already found: this stat mismatch may
          // reflect real data damage, so report it as a scrub error, matching
          // classic OSD's PrimaryLogScrub::_scrub_finish().
          ERRORDPP("{}", pg, mismatch_msg);
          pg.get_clog_error() << mismatch_msg;
          ++in_stats.num_shallow_scrub_errors;
          ++in_stats.num_scrub_errors;
          // 修复模式下还要把这次统计纠正加入已修复项数。
          if (m_is_repair) {
            ++m_fixed_count;
            // Repair: write the corrected object/byte stats into pg_stats and
            // clear the *_invalid flags, matching classic OSD's _scrub_finish()
            // which does so inside the same if (m_is_repair) block
            // (PrimaryLogScrub.cc:221-231).
            // Without this, pg_stats retains the old (mismatched) num_objects,
            // num_bytes, etc. until the next scrub, and the *_invalid flags
            // remain set, suppressing stat-based PG state transitions.
            // 覆盖已核对字段，避免复查时再次遇到同一偏差。
            adopt_checked_stats();
          }
        } else {
          // No object-level inconsistencies: this is just a bookkeeping
          // mismatch (e.g. after a PG split, whose stats are only an
          // estimate).  Fix it silently, matching classic OSD.
          DEBUGDPP("fixing stat mismatch (no object errors): {}", pg,
                   mismatch_msg);
          // 没有其他校验错误时直接纠正孤立的统计偏差，不另计错误。
          adopt_checked_stats();
        }
      }

      // Step 2: copy scrub-maintained fields from in_stats (which now includes
      // any mismatch error increment) into pg_stats.
      // 巡检自身维护的字段直接取本轮值，与上面的差异检测分开。
      foreach_scrub_maintained_stat(
        [deep, &pg_stats, &in_stats](
          const auto& /*name*/, auto statptr, bool skip_for_shallow) {
          // 浅巡检保留只有深巡检才能重新测量的字段。
          if (deep || !skip_for_shallow) {
            pg_stats.stats.sum.*statptr = in_stats.*statptr;
          }
        });

      // Update objects_scrubbed with the total count from all chunks
      // 发布整轮累计对象数，不能只取最后一块的数量。
      pg_stats.objects_scrubbed = m_objects_scrubbed_in_chunk;

      // 两类巡检都更新普通巡检历史，版本取此时 PG 的最后更新。
      history.last_scrub = pg.peering_state.get_info().last_update;
      auto now = ceph_clock_now();
      history.last_scrub_stamp = now;
      // 只有深巡检才同时推进深巡检版本与时间戳。
      if (deep) {
        history.last_deep_scrub = pg.peering_state.get_info().last_update;
        history.last_deep_scrub_stamp = now;
      }

      // foreach_scrub_maintained_stat (step 2) already wrote num_shallow_scrub_errors
      // on all scrubs and num_deep_scrub_errors on deep scrubs.  The deep branch
      // below is therefore a no-op for correctness but keeps the intent explicit.
      // The deep_errors_cleared branch handles the one case with unique behavior:
      // a shallow scrub that was requested to clear stored deep-error counts (so
      // that PG_STATE_INCONSISTENT is cleared by prepare_stats_for_publish() even
      // though no deep scrub ran).
      // 深巡检重新确定两类错误计数。
      if (deep) {
        pg_stats.stats.sum.num_shallow_scrub_errors = in_stats.num_shallow_scrub_errors;
        pg_stats.stats.sum.num_deep_scrub_errors = in_stats.num_deep_scrub_errors;
      // 若浅巡检启动时明确丢弃了深错误明细，计数也要同步归零。
      } else if (m_flags.deep_errors_cleared) {
        pg_stats.stats.sum.num_shallow_scrub_errors = in_stats.num_shallow_scrub_errors;
        pg_stats.stats.sum.num_deep_scrub_errors = 0;
        m_flags.deep_errors_cleared = false;
        DEBUGDPP("shallow scrub cleared deep-error stats: num_shallow={} num_deep=0",
                 pg, pg_stats.stats.sum.num_shallow_scrub_errors);
      }

      // Step 3: repair reconciliation.  Both total_errors and m_fixed_count now
      // include the stat-mismatch contribution from step 1, matching classic OSD
      // scrub_finish() where the m_fixed_count == m_shallow_errors + m_deep_errors
      // check runs after _scrub_finish() has already incremented both.
      //   - all fixed: zero error counts so prepare_stats_for_publish()
      //                clears PG_STATE_INCONSISTENT.
      //   - has_error: recovery will be initiated; schedule a deep-scrub
      //                afterward to get the updated error counts. This is
      //                done even if all errors were counted as fixed, as
      //                only a scrub can confirm the repair.
      //                "has_error" = objects were marked missing for recovery
      //                (m_objects_repaired > 0), matching classic's
      //                authoritative_peers_count() > 0.
      // 用包含统计偏差的两类错误总数与修复项数对账。
      int total_errors = pg_stats.stats.sum.num_shallow_scrub_errors +
                         pg_stats.stats.sum.num_deep_scrub_errors;

      if (m_is_repair) {
        // 只有标记了缺失副本才需要恢复，单纯纠正统计不触发恢复。
        bool has_error = (m_objects_repaired > 0);
        DEBUGDPP("repair: {} errors, {} fixed ({} objects), has_error={}",
                 pg, total_errors, m_fixed_count, m_objects_repaired, has_error);
        // 数量相等时清除报告中的错误数，实际副本修复仍需恢复后复查。
        if (m_fixed_count == total_errors) {
          ceph_assert(deep);
          pg_stats.stats.sum.num_shallow_scrub_errors = 0;
          pg_stats.stats.sum.num_deep_scrub_errors = 0;
          DEBUGDPP("All errors fixed, zeroing scrub error counts", pg);
        }

        // 即使刚把错误数清零，标缺过副本也必须安排恢复后的深巡检。
        if (has_error) {
          // Recovery will be initiated below. Arrange for a deep-scrub
          // after recovery to get the updated error counts - even if the
          // counts above balanced, as only a scrub can confirm the repair.
          // 留给 recovery_completed 消费，避免在数据补齐前复查。
          m_after_repair_scrub_required = true;
          // We know we have a problem, so it's OK to set the user-visible flag
          // even if we only reached here via auto-repair. The recovery code
          // counts the repaired objects based on this flag.
          // 保留修复状态，使 PG 在恢复期间仍反映修复意图。
          pg.state_set(PG_STATE_REPAIR);
          update_op_mode_text();
          DEBUGDPP("{} errors, {} fixed — scheduling after_repair scrub",
                   pg, total_errors, m_fixed_count);
        // 没有可恢复副本却还有错误时，直接标记修复失败。
        } else if (pg_stats.stats.sum.num_shallow_scrub_errors +
                     pg_stats.stats.sum.num_deep_scrub_errors > 0) {
          // We have errors but nothing can be repaired, so flag it.
          // (checking the current counts, which were zeroed above if
          // all errors were counted as fixed)
          pg.state_set(PG_STATE_FAILED_REPAIR);
          INFODPP("scrub_finish {} error(s) present with no repair possible",
                  pg, total_errors);
        }
      }

      // Recalculate total scrub errors (matches classic OSD)
      // 根据对账后的值重算总数，供 PG 发布一致性状态时使用。
      pg_stats.stats.sum.num_scrub_errors =
        pg_stats.stats.sum.num_shallow_scrub_errors +
        pg_stats.stats.sum.num_deep_scrub_errors;

      // as in classic, a clean shallow scrub does not imply the absence of
      // (previously found) deep errors
      // 浅巡检只要求浅错误为零，深巡检还要求深错误为零才更新时间。
      if (pg_stats.stats.sum.num_shallow_scrub_errors == 0 &&
          (!deep || pg_stats.stats.sum.num_deep_scrub_errors == 0)) {
        history.last_clean_scrub_stamp = now;
      }

      // Check if this was a repair verification scrub (check_repair flag)
      // If errors still exist after repair, log and set FAILED_REPAIR state
      // This matches classic OSD behavior in scrub_finish()
      // 恢复后的复查只消费一次检查标志。
      if (m_flags.check_repair) {
        m_flags.check_repair = false;
        // 复查仍有任一类错误就设置修复失败位。
        if (pg_stats.stats.sum.num_scrub_errors > 0) {
          pg.state_set(PG_STATE_FAILED_REPAIR);
          INFODPP("scrub_finish {} error(s) still present after re-scrub",
                  pg, pg_stats.stats.sum.num_scrub_errors);
        }
      }

      // Log scrub_finish for test compatibility (matches classic OSD)

      INFODPP("scrub_finish shard {} num_omap_bytes = {} num_omap_keys = {}",
                pg, pg.get_pg_whoami().shard,
                pg_stats.stats.sum.num_omap_bytes,
                pg_stats.stats.sum.num_omap_keys);

      // Calculate scrub duration
      // 有起点才记录时长，先向上取整到毫秒。
      if (m_scrub_start_time.has_value()) {
        auto duration = ceil<milliseconds>(ScrubClock::now() - *m_scrub_start_time);
        double dur_ms = double(duration.count());
        // 历史时长按整秒向上取整，另一个时长字段保留毫秒值。
        pg_stats.last_scrub_duration = ceill(dur_ms / 1000.0);
        pg_stats.scrub_duration = dur_ms;
        DEBUGDPP("after setting: last_scrub_duration={}, scrub_duration={}",
                 pg, pg_stats.last_scrub_duration, pg_stats.scrub_duration);
        // 本轮耗时已结算，后续查询不再继续计时。
        m_scrub_start_time.reset();
      }

      // 此回调不要求立即发布，清理巡检状态后统一发布。
      return false;
    });

    // Log repair results if this was a repair scrub
    if (m_is_repair && m_fixed_count > 0) {
      INFODPP("Scrub repair completed: {} object copies fixed", pg, m_fixed_count);
      pg.get_clog_info() << "pg " << pg.get_pgid()
                         << " scrub repair: " << m_fixed_count << " fixed";
    }

    // Emit summary messages matching classic OSD's scrub_finish():
    //   "{pgid} {mode} {N} missing, {M} inconsistent objects"
    //   "{pgid} {mode} {E} errors"
    // These are accumulated across all chunks (m_total_*_count) and emitted once.
    if (m_total_missing_count > 0 || m_total_inconsistent_count > 0) {
      const char* mode = m_is_deep ? "deep-scrub" : "scrub";
      auto err_msg = fmt::format("{} {} {} missing, {} inconsistent objects",
                                 pg.get_pgid(), mode,
                                 m_total_missing_count,
                                 m_total_inconsistent_count);
      ERRORDPP("{}", pg, err_msg);
      pg.get_clog_error() << err_msg;
    }
    if (m_total_error_count > 0) {
      const char* mode = m_is_deep ? "deep-scrub" : "scrub";
      auto err_msg = fmt::format("{} {} {} errors",
                                 pg.get_pgid(), mode,
                                 m_total_error_count);
      ERRORDPP("{}", pg, err_msg);
      pg.get_clog_error() << err_msg;
    }
    // Check if we need to initiate a deep scrub after finding errors in shallow scrub
    // This matches classic OSD behavior in scrub_finish()
    bool do_auto_scrub = false;
    // 自动升级依据本轮扫描得到的错误数，排除仅由旧记录保留的错误。
    int error_count = in_stats.num_shallow_scrub_errors +
                      in_stats.num_deep_scrub_errors;
    DEBUGDPP("auto-repair check: deep_scrub_on_error={}, error_count={}, is_deep={}, max_errors={}",
             pg, m_flags.deep_scrub_on_error, error_count, m_is_deep,
             crimson::common::local_conf().get_val<uint64_t>("osd_scrub_auto_repair_num_errors"));

    // 仅允许升级的浅巡检在错误数非零且不超过配置上限时追加深巡检。
    if (m_flags.deep_scrub_on_error && error_count > 0 &&
        error_count <= static_cast<int>(
            crimson::common::local_conf().get_val<uint64_t>("osd_scrub_auto_repair_num_errors"))) {
      ceph_assert(!m_is_deep);
      do_auto_scrub = true;
      DEBUGDPP("will initiate a deep scrub to fix {} errors", pg, error_count);
    }

    // 本轮的升级判断已完成，清除一次性开关。
    m_flags.deep_scrub_on_error = false;

    // Save state before cleanup resets it
    // 清理会归零副本计数，先保存是否还需触发恢复。
    int objects_repaired = m_objects_repaired;
    bool is_repair = m_is_repair;

    // Track the type of scrub that just completed for proper error retrieval
    // 保留本轮深度，供 SCRUBLS 选择完整记录或按版本合并。
    m_last_scrub_was_deep = m_is_deep;

    // 先归还本地资源并发布退出状态，再重算下一轮排期。
    cleanup_on_finish();

    // Request a deep scrub if needed (before update_scrub_job which resets targets)
    // 命中升级条件时先提升深目标紧急度，让统一重排使用新目标。
    if (do_auto_scrub) {
      request_rescrubbing();
    }

    // 恢复两个级别的排期并撤销本轮活动目标。
    update_scrub_job();
    m_active_target.reset();

    // Share updated pg_info (including cleared num_scrub_errors) with replicas.
    // Matches classic OSD scrub_finish() which calls share_pg_info() after
    // emit_scrub_result() so that replicas have the latest scrub stats before
    // any failover. Without this, a new primary that was a replica would still
    // see num_scrub_errors > 0 and keep the +inconsistent PG state flag.
    // 只有仍为活动主端才向副本共享更新后的历史和错误计数。
    if (pg.is_active() && pg.is_primary()) {
      pg.peering_state.share_pg_info();
    }

    // Handle repair completion based on whether recovery is needed
    // This matches classic OSD behavior in scrub_finish()
    // 修复标记过副本时，由 PG 的对等状态机接管后续恢复。
    if (is_repair && objects_repaired > 0) {
      // Repair marked objects as missing, post DoRecovery event to trigger recovery
      // This causes the PeeringState state machine to transition to RECOVERING state
      // and properly start recovery operations to restore the missing objects.
      DEBUGDPP("Repair marked {} objects as missing, posting DoRecovery event", pg, objects_repaired);
      // 异步投递本地恢复事件，本函数不等待副本数据补齐。
      (void) pg.get_shard_services().start_operation<LocalPeeringEvent>(
        &pg,
        pg.get_pg_whoami(),
        pg.get_pgid(),
        // 延迟参数以秒计，交给本地事件等待约一毫秒再处理。
        float(0.001),
        pg.get_osdmap_epoch(),
        pg.get_osdmap_epoch(),
        PeeringState::DoRecovery{});
    // 未标缺任何副本时无需等待恢复，直接退出修复模式。
    } else if (is_repair) {
      // No recovery needed - clear repair state
      m_is_repair = false;
      pg.state_clear(PG_STATE_REPAIR);
      update_op_mode_text();
      DEBUGDPP("Repair complete with no recovery needed, clearing PG_STATE_REPAIR", pg);
    }
}

// 从本地扫描图提取克隆应有的快照集合，作为映射检查的依据。
std::vector<PGScrubber::clone_snaps_t> PGScrubber::clones_to_check(
  const ScrubMap &map) const
{
  LOG_PREFIX(PGScrubber::clones_to_check);
  INFODPP("_scan_snaps start", pg);
  std::vector<clone_snaps_t> clones;

  hobject_t head;
  SnapSet snapset;

  // 逆序遍历使同一对象的头先于克隆出现，后续克隆可复用其快照集。
  for (auto i = map.objects.rbegin(); i != map.objects.rend(); ++i) {
    const hobject_t &hoid = i->first;

    // 这里要求扫描图不含独立的快照目录对象。
    ceph_assert(!hoid.is_snapdir());

    // 遇到对象头时切换快照集来源，头本身不产生检查项。
    if (hoid.is_head()) {
      auto ss_it = i->second.attrs.find(SS_ATTR);
      // 缺少快照集属性就废弃旧头，防止沿用上一对象的映射。
      if (ss_it == i->second.attrs.end()) {
        head = hobject_t{};
        continue;
      }
      try {
        auto p = ss_it->second.cbegin();
        // 解码成功后才能让随后遇到的克隆引用该快照集。
        decode(snapset, p);
      } catch (...) {
        DEBUGDPP("failed to decode snapset for {}", pg, hoid);
        // 解码失败与缺少属性一样，跳过依赖这个头的克隆。
        head = hobject_t{};
        continue;
      }
      // 保存已验证的头标识，用于核对每个克隆的归属。
      head = hoid.get_head();
      continue;
    }

    // 只有普通快照编号对应的克隆才需要检查。
    if (hoid.snap < CEPH_MAXSNAP) {
      // 无匹配头时无法确定期望快照，不能套用邻近对象的记录。
      if (hoid.get_head() != head) {
        DEBUGDPP("no head for {} (have {})", pg, hoid, head);
        continue;
      }

      // 按克隆编号查找其实际覆盖的快照列表。
      auto p = snapset.clone_snaps.find(hoid.snap);
      // 缺少条目时跳过，不能将未知映射当作空集合去修复。
      if (p == snapset.clone_snaps.end()) {
        DEBUGDPP("no clone_snaps for {} in {}", pg, hoid, snapset);
        continue;
      }
      // 去掉重复快照编号，生成逐克隆比较所需的集合。
      clones.emplace_back(
        hoid, std::set<snapid_t>{p->second.begin(), p->second.end()});
    }
  }
  return clones;
}

// 主端在块仍持有写阻塞和后台锁时并发检查本地快照映射。
void PGScrubber::scan_snaps(const ScrubMap &map)
{
  LOG_PREFIX(PGScrubber::scan_snaps);
  // Start one ScrubSnapMapperRepair per clone. The repair op does the
  // blocking KV read + compare + write inside interruptor::async(), keeping
  // this reactor-thread function non-blocking.
  // 只对能从对象头还原期望映射的克隆启动任务。
  const auto clones = clones_to_check(map);

  // The chunk must wait for these operations: its range, and the PG's
  // background_process_lock, are held until WaitDigestUpdate is done. That
  // keeps both the client writes to the chunk's objects and the snap trimmer
  // away from the mapper entries being checked. The one other writer of
  // those entries is the scrub itself: the digest update of a clone goes
  // through SnapMapper::update_snaps(). That is why the chunk's digest
  // updates are held back until all the checks are done (see
  // on_digest_update_complete()).
  // All are accounted for before any is started. The extra one makes sure
  // the count cannot drop to zero - and the digest updates be started, or
  // the scrub machine be notified, while it is still processing the event
  // that got us here - should operations complete before we are done here.
  // WaitDigestUpdate checks the count on entry.
  // 预先计入所有检查并额外占一项，防止同步完成导致过早启动摘要更新。
  m_digest_updates_pending += clones.size() + 1;
  // 每个克隆独立检查，任一项未退出时都不能并行回写克隆摘要。
  for (const auto &[hoid, obj_snaps] : clones) {
    DEBUGDPP("spawning snap mapper check for {} expected snaps: {}",
             pg, hoid, obj_snaps);
    // 操作携带当前代号，退出回调与摘要回写共用完成计数。
    std::ignore = pg.get_shard_services().start_operation_may_interrupt<
      interruptor, ScrubSnapMapperRepair>(
        &pg, hoid, obj_snaps, m_digest_updates_generation);
  }
  // 撤去额外计数，由 WaitDigestUpdate 入场时检查是否仍需等待。
  --m_digest_updates_pending;
}

std::string_view PGScrubber::registration_state() const
{
  if (m_scrub_job) {
    return m_scrub_job->state_desc();
  }
  return "(no sched job)";
}

// 结束本轮执行并发布清理后的 PG 状态。
void PGScrubber::cleanup_on_finish()
{
  // 先清除运行标记和本地资源，再向 OSD 发布。
  clear_pgscrub_state();

  // PG state flags changed:
  pg.publish_stats_to_osd();
}

// 从占用转为空闲时重新触发此前让路的快照裁剪。
void PGScrubber::clear_queued_or_active()
{
  // 多条退出路径可能重复调用，只有第一次清除需要唤醒裁剪。
  if (m_queued_or_active) {
    m_queued_or_active = false;
    // Resume the snap trimming that was deferred while the flag was set.
    // This might be called from within a transition of the scrub machine.
    // That is safe, as the trimming is not started synchronously.
    // 先清占用位再触发裁剪，否则 PG 会再次因巡检而推迟它。
    pg.kick_snap_trim("scrub ended");
  }
}

// 状态机退出巡检时撤回可见状态，覆盖未生成最终结果的中止路径。
void PGScrubber::notify_scrub_end(bool deep)
{
  LOG_PREFIX(PGScrubber::notify_scrub_end);
  DEBUGDPP("deep: {}", pg, deep);
  // Scrubbing::exit() calls this on every way out of a scrub, including the
  // abort paths (noscrub set mid-scrub, replica reservation rejection,
  // verify_against_abort(), interval change).  emit_scrub_result() only runs
  // on the success path, so without this the scrub-state flags would stay
  // published.
  // 无论从哪个阶段退出，都清除普通和深巡检位再发布。
  pg.state_clear(PG_STATE_SCRUBBING);
  pg.state_clear(PG_STATE_DEEP_SCRUB);
  pg.publish_stats_to_osd();
  // Also restarts snap trimming (on the success path that was already done,
  // by cleanup_on_finish()). ~Scrubbing() would have cleared the flag too,
  // but it is better not to start operations from a destructor.
  // 正常收尾若已重启裁剪，这次调用不会重复触发。
  clear_queued_or_active();
}

// 归还本轮执行资源并解除尚未满足的版本等待。
void PGScrubber::clear_pgscrub_state()
{
  // 只清巡检状态，后续恢复可能仍需保留修复位。
  pg.state_clear(PG_STATE_SCRUBBING);
  pg.state_clear(PG_STATE_DEEP_SCRUB);

  // 销毁本地名额包装对象，归还调度器的并发额度。
  m_local_osd_resource.reset();

  // a scrub that is torn down (abort, interval change, completion) while
  // parked in WaitUpdate must not leave a stale waiter behind, or the next
  // await_update() would trip its !waiting_for_update assert.
  // 取消旧块等待，避免下一块继承旧目标或违反单等待者约束。
  waiting_for_update = std::nullopt;

  // 先作废旧异步回调，再恢复本轮策略字段的默认值。
  reset_internal_state();
  m_flags = scrub_flags_t{};

}

// 重置会话临时数据，保留供错误查询和恢复后复查使用的记录。
void PGScrubber::reset_internal_state()
{
  // 先递增代号再清空待办和计数，隔离迟到的异步完成通知。
  ++m_digest_updates_generation;
  m_digest_updates_to_start.clear();
  m_digest_updates_pending = 0;
  // 新一轮重新计算抢占机会，同时解除对快照裁剪的限制。
  m_preemption_data.reset();
  clear_queued_or_active();
  // 对象数、修复项和错误分类都只在一轮巡检内累计。
  m_objects_scrubbed_in_chunk = 0;
  m_fixed_count = 0;
  m_objects_repaired = 0;
  m_total_missing_count = 0;
  m_total_inconsistent_count = 0;
  m_total_error_count = 0;
  // 中止也要撤销计时起点，避免把空闲时间算入下一轮。
  m_scrub_start_time.reset();
}

void PGScrubber::dump_scrub_metrics(ceph::Formatter* f)
{
  LOG_PREFIX(PGScrubber::dump_scrub_metrics);
  DEBUGDPP("dump scrub pgid = {}", pg, pg.get_pgid());
  // Use "scrubber" section name to match classic OSD and test expectations
  f->open_object_section("scrubber");
  f->dump_stream("pgid") << pg.get_pgid();
  f->dump_bool("is_queued_or_active", m_queued_or_active);
  // Add 'active' field to match classic OSD output format
  // active means scrubbing is running, not just queued
  f->dump_bool("active", m_active_target.has_value());
  f->dump_bool("is_reserving_replicas", is_reserving_replicas());
  f->dump_string("mode", m_mode_desc);

  if (m_publish_sessions) {
    f->dump_int("test_sequence", m_sessions_counter);
  }

  // Dump repair statistics (matches classic OSD)
  if (m_is_repair) {
    f->dump_int("fixed", m_fixed_count);
  }

  // Dump metrics from the last or current scrub session
  if (m_last_scrub_metrics) {
    m_last_scrub_metrics->dump(f);
  } else {
    f->dump_string("metrics_status", "no scrub metrics available");
  }

  f->close_section();
}

int PGScrubber::asok_debug(std::string_view cmd,
                           std::string param,
                           ceph::Formatter* f,
                           std::stringstream& ss)
{
  LOG_PREFIX(PGScrubber::asok_debug);
  DEBUGDPP("cmd: {}, param: {}", pg, cmd, param);

  if (cmd == "set" || cmd == "unset") {
    if (param == "sessions") {
      m_publish_sessions = (cmd == "set");
    }
  }

  return 0;
}

void PGScrubber::update_op_mode_text()
{
  LOG_PREFIX(PGScrubber::update_op_mode_text);
  auto visible_repair = pg.state_test(PG_STATE_REPAIR);
  m_mode_desc =
    (visible_repair ? "repair" : (m_is_deep ? "deep-scrub" : "scrub"));

  DEBUGDPP("repair: visible: {}, internal: {}. Displayed: {}",
    pg, visible_repair, m_is_repair, m_mode_desc);
}

// 把块间休眠配置转换成定时器使用的非负毫秒数。
std::chrono::milliseconds PGScrubber::get_scrub_sleep_time() const
{
  // Get osd_scrub_sleep config value and convert to milliseconds
  // This matches classic OSD's scrub_sleep_time() implementation
  using namespace std::chrono;
  const double sleep_seconds = crimson::common::local_conf().get_val<double>("osd_scrub_sleep");
  LOG_PREFIX(PGScrubber::get_scrub_sleep_time);
  DEBUGDPP("osd_scrub_sleep config value: {} seconds", pg, sleep_seconds);
  // 秒数乘一千后限制下界为零，再截去不足一毫秒的部分。
  return milliseconds(static_cast<int64_t>(std::max(0.0, 1000.0 * sleep_seconds)));
}

// 在块之间启动可中断的休眠操作。
void PGScrubber::start_chunk_sleep()
{
  LOG_PREFIX(PGScrubber::start_chunk_sleep);
  DEBUGDPP("starting sleep operation", pg);

  // Start ScrubSleep operation which will handle the sleep and post event when done
  // ScrubSleep 唤醒后重新检查禁令，再发送中止或继续调度事件。
  std::ignore = pg.shard_services.start_operation_may_interrupt<
    interruptor, ::crimson::osd::ScrubSleep
    >(&pg);
}

std::string_view PGScrubber::get_op_mode_text() const
{
  return m_mode_desc;
}

// 根据本轮紧急度和当前地图判断运行中的巡检是否应停止。
bool PGScrubber::should_abort() const
{
  LOG_PREFIX(PGScrubber::should_abort);
  DEBUGDPP("checking abort conditions, m_is_deep={}", pg, m_is_deep);

  // Check if this scrub type observes noscrub flags
  // High-priority scrubs (operator-requested, after-repair, etc.) don't abort
  // 允许忽略禁令的目标不因巡检标志变化而中止。
  if (m_active_target &&
      !ScrubJob::observes_noscrub_flags(m_active_target->urgency())) {
    DEBUGDPP("high-priority scrub, not aborting", pg);
    return false;
  }

  // 深巡检只检查全局或池级的禁深标志。
  if (m_is_deep) {
    if (pg.get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB) ||
        pg.get_pgpool().info.has_flag(pg_pool_t::FLAG_NODEEP_SCRUB)) {
      INFODPP("nodeep_scrub set, aborting", pg);
      return true;
    }
  // 浅巡检则在任一级普通禁令生效时中止。
  } else if (pg.get_osdmap()->test_flag(CEPH_OSDMAP_NOSCRUB) ||
             pg.get_pgpool().info.has_flag(pg_pool_t::FLAG_NOSCRUB)) {
    INFODPP("noscrub set, aborting", pg);
    return true;
  }

  DEBUGDPP("no abort conditions met", pg);
  return false;
}

// 在状态切换点复查禁令，返回假时调用方还需驱动状态机退出。
bool PGScrubber::verify_against_abort(epoch_t epoch_to_verify)
{
  LOG_PREFIX(PGScrubber::verify_against_abort);
  DEBUGDPP("check if have to abort!", pg);

  // 当前策略允许继续时不改变中止记录。
  if (!should_abort()) {
    return true;
  }

  DEBUGDPP("aborting. incoming epoch: {} vs last-aborted: {}",
           pg, epoch_to_verify, m_last_aborted);

  // If we were not aware of the abort before - trigger the abort
  // The caller will handle the transition
  // 相等的 epoch 仍进入中止分支，只有更旧的检查会被忽略。
  if (epoch_to_verify >= m_last_aborted) {
    // 中止记录至少推进到本轮开始时的地图版本。
    m_last_aborted = std::max(epoch_to_verify, m_epoch_start);

    // Re-enqueue the aborted job so it can be retried when conditions allow
    // Similar to classic OSD's on_mid_scrub_abort()
    // 活动目标尚未被取走时才重排，防止重复消费同一目标。
    if (m_active_target) {
      on_mid_scrub_abort(delay_cause_t::flags);
    }

    // Return false to indicate abort should happen
    // 重排和状态切换分开，调用方据此发出中止事件。
    return false;
  }

  // We already aborted for this or a later epoch, don't abort again
  DEBUGDPP("already aborted at epoch {}, not aborting again", pg, m_last_aborted);
  // 早于中止记录的检查不再触发本次退出。
  return true;
}

// 合并中止前后的调度要求，再按中止原因延迟重试。
void PGScrubber::on_mid_scrub_abort(delay_cause_t issue)
{
  LOG_PREFIX(PGScrubber::on_mid_scrub_abort);
  // 失去注册资格时由后续角色激活负责排期。
  if (!m_scrub_job->is_registered()) {
    DEBUGDPP("PG not registered for scrubbing. Won't requeue!", pg);
    return;
  }

  DEBUGDPP("aborting scrub, cause: {}", pg, issue);

  // Save the aborted target before clearing m_active_target
  // 先保存本轮目标再清空活动标记，后续仍需其级别和排期。
  auto aborted_target = *m_active_target;
  m_active_target.reset();

  // Clear the queued_or_active flag so the scrub can be retried
  // 解除 PG 占用，给延后的快照裁剪重新执行的机会。
  clear_queued_or_active();

  const auto scrub_clock_now = ceph_clock_now();

  // Get the target from scrub_job (it was reset when scrub started)
  // 取出同级可调度目标，合并前要求它还未入队。
  auto& current_targ = m_scrub_job->get_target(aborted_target.level());
  ceph_assert(!current_targ.queued);

  // Merge the aborted target with the current target (similar to classic OSD)
  // The current_targ was reset() when scrub started, so it has default values
  // We merge to preserve any scheduling info from the aborted scrub
  // 分别引用等待中的安排和被中止会话原有的安排。
  auto& curr_sched = current_targ.sched_info.schedule;
  auto& abrt_sched = aborted_target.sched_info.schedule;

  // 两份请求保留较高紧急度，防止丢失期间新增的优先请求。
  current_targ.sched_info.urgency =
      std::max(current_targ.urgency(), aborted_target.urgency());
  // 计划时间和最早执行时间各取较早者，再施加本次退避。
  curr_sched.scheduled_at =
      std::min(curr_sched.scheduled_at, abrt_sched.scheduled_at);
  curr_sched.not_before =
      std::min(curr_sched.not_before, abrt_sched.not_before);

  DEBUGDPP("merged target (before delay): {}", pg, current_targ);

  // Add a delay and re-enqueue (delay_on_failure returns the modified target)
  // 根据中止原因更新合并后目标的重试限制。
  auto& delayed_targ = m_scrub_job->delay_on_failure(aborted_target.level(), issue, scrub_clock_now);
  DEBUGDPP("re-enqueuing aborted target: {}", pg, delayed_targ);
  // 将延迟的目标放回所在分片的调度队列并同步标志。
  pg.shard_services.get_scrub_scheduler().enqueue_target(delayed_targ);
  delayed_targ.queued = true;

  // Also re-enqueue the sister target if it's not queued
  // Match classic OSD behavior: just enqueue without delay_on_failure
  // 启动时曾撤下另一等级的目标，中止时也要恢复其调度机会。
  const auto sister_level = (aborted_target.level() == scrub_level_t::deep)
                              ? scrub_level_t::shallow
                              : scrub_level_t::deep;
  auto& sister = m_scrub_job->get_target(sister_level);
  // 仅补回尚未入队的另一级，不向它施加本次中止延迟。
  if (!sister.queued) {
    DEBUGDPP("also re-enqueuing sister target: {}", pg, sister);
    pg.shard_services.get_scrub_scheduler().enqueue_target(sister);
    sister.queued = true;
  }
}

ceph::timespan PGScrubber::get_time_scrubbing() const
{
  if (!m_scrub_start_time) {
    return ceph::timespan{};
  }
  return ScrubClock::now() - *m_scrub_start_time;
}

pg_scrubbing_status_t PGScrubber::get_schedule() const
{
  if (!m_scrub_job) {
    return pg_scrubbing_status_t{};
  }

  LOG_PREFIX(PGScrubber::get_schedule);
  SUBDEBUGDPP(osd, "active:{} blocked:{}", dpp, m_active_target.has_value(),
              m_scrub_job->blocked);

  auto now_is = ceph_clock_now();

  const auto maybe_register = machine.get_reservation_status();
  if (maybe_register) {
    SUBDEBUGDPP(osd, "maybe_register: osd:{} {}s ({} of {})", dpp,
                maybe_register->m_osd_to_respond,
                maybe_register->m_duration_seconds,
                maybe_register->m_ordinal_of_requested_replica,
                maybe_register->m_num_to_reserve);
    return pg_scrubbing_status_t{
        utime_t{},
        maybe_register->m_duration_seconds,
        pg_scrub_sched_status_t::active,
        true,  // active
        (m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow),
        (m_active_target && m_active_target->urgency() == urgency_t::periodic_regular),
        maybe_register->m_osd_to_respond,
        maybe_register->m_ordinal_of_requested_replica,
        maybe_register->m_num_to_reserve};
  }

  if (m_active_target) {
    // report current scrub info, including updated duration
    if (m_scrub_job->blocked) {
      int32_t blocked_for =
          (utime_t{now_is} - m_scrub_job->blocked_since).sec();
      return pg_scrubbing_status_t{
          utime_t{},
          blocked_for,
          pg_scrub_sched_status_t::blocked,
          true,  // active
          (m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow),
          (m_active_target->urgency() == urgency_t::periodic_regular)};
    } else {
      int32_t dur_seconds =
          std::chrono::ceil<std::chrono::seconds>(get_time_scrubbing()).count();
      return pg_scrubbing_status_t{
          utime_t{},
          dur_seconds,
          pg_scrub_sched_status_t::active,
          true,  // active
          (m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow),
          (m_active_target->urgency() == urgency_t::periodic_regular)};
    }
  }

  // not registered to be scrubbed?
  if (!m_scrub_job->is_registered()) {
    return pg_scrubbing_status_t{
        utime_t{},
        0,
        pg_scrub_sched_status_t::not_queued,
        false,
        scrub_level_t::shallow,
        false};
  }

  const auto first_ready = m_scrub_job->earliest_eligible(now_is);
  // eligible for scrubbing, but not yet selected to be scrubbed?
  if (first_ready) {
    const auto& targ = first_ready->get();
    return pg_scrubbing_status_t{
        targ.sched_info.schedule.not_before,
        0,
        pg_scrub_sched_status_t::queued,
        false,
        (targ.is_deep() ? scrub_level_t::deep : scrub_level_t::shallow),
        !targ.is_high_priority()};
  }

  // both targets are not ready yet
  const auto& targ = m_scrub_job->earliest_target();
  return pg_scrubbing_status_t{
      targ.sched_info.schedule.not_before,
      0,
      pg_scrub_sched_status_t::scheduled,
      false,
      (targ.is_deep() ? scrub_level_t::deep : scrub_level_t::shallow),
      !targ.is_high_priority()};
}

}
