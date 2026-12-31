// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=2 sw=2 sts=2 expandtab

#include "./pg_scrubber.h"  // '.' notation used to affect clang-format order

#include <fmt/ranges.h>

#include <cmath>
#include <iostream>
#include <span>
#include <sstream>
#include <vector>

#include "debug.h"

#include "common/ceph_time.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "messages/MOSDScrubReserve.h"
#include "osd/OSD.h"
#include "osd/PG.h"
#include "include/utime_fmt.h"
#include "osd/osd_types_fmt.h"

#include "ScrubStore.h"
#include "scrub_backend.h"
#include "scrub_machine.h"

using std::list;
using std::pair;
using std::stringstream;
using std::vector;
using namespace Scrub;
using namespace std::chrono;
using namespace std::chrono_literals;
using namespace std::literals;

#define dout_context (m_osds->cct)
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

template <class T>
static ostream& _prefix(std::ostream* _dout, T* t)
{
  return t->gen_prefix(*_dout);
}

ostream& operator<<(ostream& out, const scrub_flags_t& sf)
{
  if (sf.auto_repair)
    out << " AUTO_REPAIR";
  if (sf.check_repair)
    out << " CHECK_REPAIR";
  if (sf.deep_scrub_on_error)
    out << " DEEP_SCRUB_ON_ERROR";

  return out;
}

// 副本激活后由状态机接管远端预约和分块请求。
void PgScrubber::on_replica_activate()
{
  dout(10) << __func__ << dendl;
  m_fsm->process_event(ReplicaActivate{});
}


/*
 * if the incoming message is from a previous interval, it must mean
 * PrimaryLogPG::on_change() was called when that interval ended. We can safely
 * discard the stale message.
 */
// 以本次 PG 区间的起始图版本为下界，区间内更新过 OSDMap 仍可通过。
bool PgScrubber::check_interval(epoch_t epoch_to_verify) const
{
  return epoch_to_verify >= m_pg->get_same_interval_since();
}

// 按发送时的图版本过滤跨区间的副本消息。
bool PgScrubber::should_drop_message(OpRequestRef &op) const
{
  // 通过区间检查只表示无需在此丢弃，来源和等待状态还要另查。
  if (check_interval(op->sent_epoch)) {
    return false;
  } else {
    dout(10) << __func__ <<  ": discarding message " << *(op->get_req())
	     << " from prior interval, epoch " << op->sent_epoch
	     << ".  Current history.same_interval_since: "
             << m_pg->info.history.same_interval_since << dendl;
    return true;
  }
}

// 主端异步事件进入状态机前复核当前巡检是否仍能继续。
bool PgScrubber::is_message_relevant(epoch_t epoch_to_verify)
{
  // 已退出活动阶段时，迟到的通知不能重新启动扫描。
  if (!m_active) {
    // not scrubbing. We can assume that the scrub was already terminated, and
    // we can silently discard the incoming event.
    return false;
  }

  // is this a message from before we started this scrub?
  // 丢弃早于记录下界的事件，该下界可重设为区间起点，不能区分同一版本的不同会话。
  if (epoch_to_verify < m_epoch_start) {
    return false;
  }

  // has a new interval started?
  // 区间切换会改变参与分片，即使通过起点检查也要丢弃旧事件。
  if (!check_interval(epoch_to_verify)) {
    // if this is a new interval, on_change() has already terminated that
    // old scrub.
    return false;
  }

  // 只有主端活动会话才使用这组检查。
  ceph_assert(is_primary());

  // were we instructed to abort?
  // 禁用标志可能在排队期间变化，最后一次检查还可能触发重置。
  return verify_against_abort(epoch_to_verify);
}

// 将当前策略要求的中止转换成状态机事件，并拒绝原通知。
bool PgScrubber::verify_against_abort(epoch_t epoch_to_verify)
{
  // 无需中止时才允许调用者投递原事件。
  if (!should_abort()) {
    return true;
  }

  dout(10) << __func__ << " aborting. incoming epoch: " << epoch_to_verify
	   << " vs last-aborted: " << m_last_aborted << dendl;

  // if we were not aware of the abort before - kill the scrub.
  // 仅跳过严格早于上次中止记录的重置，相等仍会发送 FullReset。
  if (epoch_to_verify >= m_last_aborted) {
    // 活动状态退出时按中止原因重排已注册目标，会话退出时再释放预约和本机名额。
    m_fsm->process_event(FullReset{});
    // 记录值至少覆盖会话起点，较早的通知不能把它回退。
    m_last_aborted = std::max(epoch_to_verify, m_epoch_start);
  }
  // 即使没有再次重置，也不再消费触发检查的事件。
  return false;
}

// 按活动目标的紧急程度和深度判断运行中是否应停止。
bool PgScrubber::should_abort() const
{
  // 紧急程度达到 after_repair 的目标不因运行中设置禁巡检标志而中止。
  if (!ScrubJob::observes_noscrub_flags(m_active_target->urgency())) {
    // not aborting some types of high-priority scrubs
    return false;
  }

  // note: deep scrubs are allowed even if 'no-scrub' is set (but not
  // 'no-deepscrub')
  // 深巡检只查集群和池各自的禁深巡检标志，任一生效即可中止。
  if (m_is_deep) {
    if (get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB) ||
	m_pg->pool.info.has_flag(pg_pool_t::FLAG_NODEEP_SCRUB)) {
      dout(10) << "nodeep_scrub set, aborting" << dendl;
      return true;
    }
  // 浅巡检单独服从 NOSCRUB，不能从禁止深巡检推导出禁止浅巡检。
  } else if (get_osdmap()->test_flag(CEPH_OSDMAP_NOSCRUB) ||
	     m_pg->pool.info.has_flag(pg_pool_t::FLAG_NOSCRUB)) {
    dout(10) << "noscrub set, aborting" << dendl;
    return true;
  }

  return false;
}

//   initiating state-machine events --------------------------------

/*
 * a note re the checks performed before sending scrub-initiating messages:
 *
 * For those scrub-initiation messages ('StartScrub') that
 * possibly were in the queue while the PG changed state and became unavailable
 * for scrubbing:
 *
 * The check_interval() catches all major changes to the PG. As for the other
 * conditions we may check (and see is_message_relevant() above):
 *
 * - we are not 'active' yet, so must not check against is_active(), and:
 *
 * - the 'abort' flags were just verified (when the triggering message was
 * queued). As those are only modified in human speeds - they need not be
 * queried again.
 *
 * Some of the considerations above are also relevant to the replica-side
 * initiation
 */

// 主端启动项出队时还未进入活动阶段，只核对区间。
void PgScrubber::initiate_regular_scrub(epoch_t epoch_queued)
{
  dout(10) << fmt::format(
		  "{}: epoch:{} is PrimaryIdle:{}", __func__, epoch_queued,
		  m_fsm->is_primary_idle())
	   << dendl;

  // we may have lost our Primary status while the message languished in the
  // queue
  // 排队后若发生重新配对，原主端不能再用旧目标发起预约。
  if (check_interval(epoch_queued)) {
    dout(10) << "scrubber event -->> StartScrub epoch: " << epoch_queued
	     << dendl;
    m_fsm->process_event(StartScrub{});
    dout(10) << "scrubber event --<< StartScrub" << dendl;
  }
}

// 为新副本请求换令牌，使同一区间内上一请求的续扫项失效。
void PgScrubber::advance_token()
{
  m_current_token++;
}

// 对象解除阻塞后，只唤醒仍有效的主端会话重新选段。
void PgScrubber::send_scrub_unblock(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 解阻可能晚于会话退出，确认仍有效再唤醒。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(Unblocked{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 把调度队列交还的执行机会送给当前主端状态。
void PgScrubber::send_scrub_resched(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 已过期的调度项不能驱动当前扫描游标。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(InternalSchedScrub{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 副本首个工作项出队时重新核实角色和请求身份。
void PgScrubber::send_start_replica(epoch_t epoch_queued,
				    Scrub::act_token_t token)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << " token: " << token << dendl;
  // 已升为主端的 PG 不再执行旧副本扫描。
  if (is_primary()) {
    // shouldn't happen. Ignore
    dout(1) << "got a replica scrub request while Primary!" << dendl;
    return;
  }

  // 区间挡住旧分片配置，令牌再区分同一区间内的请求。
  if (check_interval(epoch_queued) && is_token_current(token)) {
    m_fsm->process_event(StartReplica{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 副本续扫沿用首次排队的令牌，避免用新游标继续旧工作。
void PgScrubber::send_sched_replica(epoch_t epoch_queued,
				    Scrub::act_token_t token)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << " token: " << token << dendl;
  // 续排期间若主端已另发请求，旧令牌不能再推进新图。
  if (check_interval(epoch_queued) && is_token_current(token)) {
    m_fsm->process_event(SchedReplica{});  // retest for map availability
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 恢复推送数变化时通知主端复查，事件本身不代表计数归零。
void PgScrubber::active_pushes_notification(epoch_t epoch_queued)
{
  // note: Primary only
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 通知排队期间可能已换区间，复核后才交给等待推送的状态。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(ActivePushesUpd{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 版本应用通知出队后再次过滤已中止的巡检。
void PgScrubber::update_applied_notification(epoch_t epoch_queued)
{
  // note: Primary only
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 只有当前主端仍在活动时才转交版本达标通知。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(UpdatesApplied{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 将摘要更新进展交给等待状态，由它复查剩余数量。
void PgScrubber::digest_update_notification(epoch_t epoch_queued)
{
  // note: Primary only
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 旧会话的摘要回调不能绕过当前中止策略。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(DigestUpdate{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 让有效会话消费本地图完成事件，再进入等待副本阶段。
void PgScrubber::send_local_map_done(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 本地图事件同样可能落后于会话清理。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(Scrub::IntLocalMapDone{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 副本回包排队后可能已重置，先复核再通知状态机检查收齐条件。
void PgScrubber::send_replica_maps_ready(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 即使收图时仍有效，出队前也可能已切换区间。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(GotReplicas{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 副本按区间接收推送进展，不使用主端活动目标的中止策略。
void PgScrubber::send_replica_pushes_upd(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 推送变化通知只带区间信息，不校验分段令牌。
  if (check_interval(epoch_queued)) {
    m_fsm->process_event(ReplicaPushesUpd{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 选段成功的异步结果仅交给仍在同一区间的状态机。
void PgScrubber::send_chunk_free(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 旧分片配置下选出的范围不能继续用于当前扫描。
  if (check_interval(epoch_queued)) {
    m_fsm->process_event(Scrub::SelectedChunkFree{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 让状态机等待对象解阻，跨区间的忙通知不再生效。
void PgScrubber::send_chunk_busy(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 区间已经改变时不进入旧范围的阻塞等待。
  if (check_interval(epoch_queued)) {
    m_fsm->process_event(Scrub::ChunkIsBusy{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 摘要阶段结束后，只有仍有效的会话才能开始下一段。
void PgScrubber::send_get_next_chunk(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;
  // 下一段排队期间若策略要求中止，此处先触发重置。
  if (is_message_relevant(epoch_queued)) {
    m_fsm->process_event(Scrub::NextChunk{});
  }
  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 将结束通知直接送入状态机，此入口没有按活动位或参数版本过滤。
void PgScrubber::send_scrub_is_finished(epoch_t epoch_queued)
{
  dout(10) << "scrubber event -->> " << __func__ << " epoch: " << epoch_queued
	   << dendl;

  // can't check for "active"

  m_fsm->process_event(Scrub::ScrubFinished{});

  dout(10) << "scrubber event --<< " << __func__ << dendl;
}

// 异步预约获准时按原申请的区间过滤，再交状态机核对请求。
void PgScrubber::send_granted_by_reserver(const AsyncScrubResData& req)
{
  dout(10) << "scrubber event -->> granted_by_reserver" << dendl;
  // 授权对应的是申请时的区间，不能按授权到达时间判断。
  if (check_interval(req.request_epoch)) {
    m_fsm->process_event(Scrub::ReserverGranted{req});
  }
  dout(10) << "scrubber event --<< granted_by_reserver" << dendl;
}

// -----------------

// 供调度路径区分正在等待预约和已经开始扫描的阶段。
bool PgScrubber::is_reserving() const
{
  return m_fsm->is_reserving();
}

// 在会话外把事件过滤起点重设为当前区间下界。
void PgScrubber::reset_epoch()
{
  dout(10) << __func__ << " state deep? " << state_test(PG_STATE_DEEP_SCRUB)
	   << dendl;
  // 主端从空闲态处理启动事件时调用，必须尚未进入预约会话。
  m_fsm->assert_not_in_session();

  // 这里会覆盖排队时保存的版本，因此过滤下界可能早于本次实际启动时间。
  m_epoch_start = m_pg->get_same_interval_since();
  // 核实内部深度与 PG 对外状态一致后再刷新模式描述。
  ceph_assert(m_is_deep == state_test(PG_STATE_DEEP_SCRUB));
  update_op_mode_text();
}

// 主端续排以本轮保存的数值优先级为基础。
unsigned int PgScrubber::scrub_requeue_priority(
  Scrub::scrub_prio_t with_priority) const
{
  unsigned int qu_priority = m_flags.priority;

  // 高优先级续排至少与客户端操作同级，保留原本更高的值。
  if (with_priority == Scrub::scrub_prio_t::high_priority) {
    qu_priority =
      std::max(qu_priority,
	       (unsigned int)m_pg->get_cct()->_conf->osd_client_op_priority);
  }
  return qu_priority;
}

// 有显式建议值时以它为基准，普通续排原样返回。
unsigned int PgScrubber::scrub_requeue_priority(
  Scrub::scrub_prio_t with_priority,
  unsigned int suggested_priority) const
{
  // 副本收到提级要求时也使用本机客户端优先级作为下限。
  if (with_priority == Scrub::scrub_prio_t::high_priority) {
    suggested_priority =
      std::max(suggested_priority,
	       (unsigned int)m_pg->get_cct()->_conf->osd_client_op_priority);
  }
  return suggested_priority;
}

// ///////////////////////////////////////////////////////////////////// //
// scrub-op registration handling

/* on_new_interval
 *
 * Responsible for resetting any scrub state and releasing any resources.
 * Any inflight events will be ignored via check_interval/should_drop_message
 * or canceled.
 * Specifically:
 * - if Primary and in an active session - the IntervalChanged handler takes
 *   care of discarding the remote reservations, and transitioning out of
 *   Session. That resets both the scrubber and the FSM.
 * - if we are a reserved replica - we need to free ourselves;
 */
// 区间切换使旧参与集合上的预约、扫描和复查意图失效。
void PgScrubber::on_new_interval()
{
  dout(10) << fmt::format(
		  "{}: current role:{} active?{} q/a:{}", __func__,
		  (is_primary() ? "Primary" : "Replica/other"),
		  is_scrub_active(), is_queued_or_active())
	   << dendl;
  // 新区间不能继承上一轮恢复后的复查请求。
  m_after_repair_scrub_required = false;
  // 通过状态退出路径释放旧角色的资源。
  m_fsm->process_event(IntervalChanged{});
  // the following asserts were added due to a past bug, where PG flags were
  // left set in some scenarios.
  // 在事件返回时核实连已排队但未启动的占用也已清除。
  ceph_assert(!is_queued_or_active());
  ceph_assert(!state_test(PG_STATE_SCRUBBING));
  ceph_assert(!state_test(PG_STATE_DEEP_SCRUB));
}

// 作业存在且已注册才归本机调度，暂时出队仍可保持注册。
bool PgScrubber::is_scrub_registered() const
{
  return m_scrub_job && m_scrub_job->is_registered();
}

std::string_view PgScrubber::registration_state() const
{
  if (m_scrub_job) {
    return m_scrub_job->state_desc();
  }
  return "(no sched job)"sv;
}

// 注销时先移除调度器持有的目标，再清除本地记录。
void PgScrubber::rm_from_osd_scrubbing()
{
  // 重复注销或作业已经销毁时无需访问队列。
  if (m_scrub_job && m_scrub_job->is_registered()) {
    dout(15) << fmt::format(
		    "{}: prev. state: {}", __func__, registration_state())
	     << dendl;
    // 按 PG 一次撤下浅、深两个目标。
    m_osds->get_scrub_services().remove_from_osd_queue(m_pg_id);
    // 分别清掉在队状态和允许后续重排的注册状态。
    m_scrub_job->clear_both_targets_queued();
    m_scrub_job->registered = false;
  }
}


// 依据历史完成时间和当前配置重新计算两种深度的计划。
void PgScrubber::update_targets(utime_t scrub_clock_now)
{
  // 本次计算共用同一组池级覆盖值和全局默认值。
  const auto applicable_conf = populate_config_params();

  dout(10) << fmt::format(
		  "{}: config:{} job on entry:{}{}", __func__, applicable_conf,
		  *m_scrub_job,
		  m_pg->info.stats.stats_invalid ? " invalid-stats" : "")
	   << dendl;
  // 统计失效且配置要求重建时，将浅巡检提前到现在并提高紧急程度。
  if (m_pg->info.stats.stats_invalid && applicable_conf.mandatory_on_invalid) {
    m_scrub_job->shallow_target.sched_info_ref().schedule.scheduled_at =
	scrub_clock_now;
    m_scrub_job->shallow_target.up_urgency_to(urgency_t::must_scrub);
  }

  // the next periodic scrubs:
  // 浅巡检以最近一次任意深度的巡检为基准。
  m_scrub_job->adjust_shallow_schedule(
      m_pg->info.history.last_scrub_stamp, applicable_conf);
  // 深巡检只参考上次深巡检，浅巡检不会推迟它。
  m_scrub_job->adjust_deep_schedule(
      m_pg->info.history.last_deep_scrub_stamp, applicable_conf);

  dout(10) << fmt::format("{}: adjusted:{}", __func__, *m_scrub_job) << dendl;
}


// 主端注册作业后才允许更新逻辑把目标送入 OSD 队列。
void PgScrubber::schedule_scrub_with_osd()
{
  ceph_assert(is_primary());
  ceph_assert(m_scrub_job);

  dout(20) << fmt::format(
		  "{}: state at entry: {}", __func__, m_scrub_job->state_desc())
	   << dendl;
  // 先置注册位，否则更新入口会提前返回。
  m_scrub_job->registered = true;
  update_scrub_job();
}


// 主 PG 达到活动且干净的状态后通知状态机进入主端流程。
void PgScrubber::on_primary_active_clean()
{
  dout(10) << fmt::format(
		  "{}: reg state: {}", __func__, m_scrub_job->state_desc())
	   << dendl;
  m_fsm->process_event(PrimaryActivate{});
}


/*
 * A note re the call to publish_stats_to_osd() below:
 * - we are called from either request_rescrubbing() or scrub_requested().
 * Update: also from scrub_finish() & schedule_scrub_with_osd().
 * - in all cases - the schedule was modified, and needs to be published;
 * - we are a Primary.
 * - in the 1st case - the call is made as part of scrub_finish(), which
 *   guarantees that the PG is locked and the interval is still the same.
 * - in the 2nd case - we know the PG state and we know we are only called
 *   for a Primary.
 */
// 在 PG 锁下替换调度器中的旧计划并发布新状态。
void PgScrubber::update_scrub_job()
{
  // 失去主角色或作业已销毁时不再代此 PG 安排巡检。
  if (!is_primary() || !m_scrub_job) {
    dout(10) << fmt::format(
		    "{}: PG[{}]: not Primary or no scrub-job", __func__,
		    m_pg_id)
	     << dendl;
    return;
  }

  dout(15) << fmt::format("{}: job on entry:{}", __func__, *m_scrub_job)
	   << dendl;

  // if we were marked as 'not registered' - do not try to push into
  // the queue. And if we are already in the queue - dequeue.
  // 未注册期间的配置变化不能自行恢复调度。
  if (!m_scrub_job->is_registered()) {
    dout(10) << fmt::format("{}: PG[{}] not registered", __func__, m_pg_id)
	     << dendl;
    return;
  }
  // 持锁串行化目标修改与 PG 角色变化，避免撤队后按过期状态重排。
  ceph_assert(m_pg->is_locked());
  // 任一目标仍在队列就先撤下旧副本，避免同时存在两份计划。
  if (m_scrub_job->is_queued()) {
    // one or both of the targets are in the queue. Remove them.
    m_osds->get_scrub_services().remove_from_osd_queue(m_pg_id);
    // 本地在队位与调度队列分开维护。
    m_scrub_job->clear_both_targets_queued();
    dout(20) << fmt::format(
		    "{}: PG[{}] dequeuing for an update", __func__, m_pg_id)
	     << dendl;
  }

  // 用当前时间处理需要立即执行的目标。
  update_targets(ceph_clock_now());
  // 先提交两份计划，再更新 PG 内的在队标记并发布统计。
  m_osds->get_scrub_services().enqueue_scrub_job(*m_scrub_job);
  m_scrub_job->set_both_targets_queued();
  m_pg->publish_stats_to_osd();
  dout(10) << fmt::format("{}: job on exit:{}", __func__, *m_scrub_job)
	   << dendl;
}


// 把外部请求写入对应深度的计划，返回选择的级别。
scrub_level_t PgScrubber::scrub_requested(
    scrub_level_t scrub_level,
    scrub_type_t scrub_type)
{
  // 修复需要深巡检，即使传入浅级别也要升级。
  const bool repair_requested = (scrub_type == scrub_type_t::do_repair);
  const bool deep_requested =
      (scrub_level == scrub_level_t::deep) || repair_requested;
  scrub_level = deep_requested ? scrub_level_t::deep : scrub_level_t::shallow;
  dout(10) << fmt::format(
		  "{}: {}{} scrub requested. "
		  "@entry:last-stamp:{:s},Registered?{}",
		  __func__,
		  (scrub_type == scrub_type_t::do_repair ? "repair + "
							 : "not-repair + "),
		  (deep_requested ? "deep" : "shallow"),
		  m_scrub_job->get_sched_time(), registration_state())
	   << dendl;

  // if we were marked as 'not registered' - do not try to push into
  // the queue.
  // 未注册时不排队，返回浅级别占位，不能据此认定请求已接受。
  if (!m_scrub_job->is_registered()) {
    dout(10) << fmt::format(
		    "{}: pg[{}]: not registered for scrubbing on this OSD",
		    __func__, m_pg_id)
	     << dendl;
    return scrub_level_t::shallow;
  }

  // abort an ongoing scrub, if it's of the lowest priority
  // and stuck in replica reservations.
  // 若还在预约阶段，先让状态机撤销预约以便新请求生效。
  m_fsm->process_event(AbortIfReserving{});

  // update the relevant SchedTarget (either shallow or deep). Set its urgency
  // to either operator_requested or must_repair. Push it into the queue
  // 仅替换所选深度的队列项，另一深度保留原计划。
  auto& trgt = m_scrub_job->get_target(scrub_level);
  m_osds->get_scrub_services().dequeue_target(m_pg_id, scrub_level);
  // 写入强制请求的紧急程度后再把更新过的目标放回调度器。
  m_scrub_job->operator_forced(scrub_level, scrub_type);
  m_osds->get_scrub_services().enqueue_target(trgt);

  return scrub_level;
}


// 恢复结束时消费此前修复留下的一次性深巡检请求。
void PgScrubber::recovery_completed()
{
  dout(15) << fmt::format(
		  "{}: is scrub required? {}", __func__,
		  m_after_repair_scrub_required)
	   << dendl;
  // 普通恢复没有复查标记，不改变已有巡检计划。
  if (m_after_repair_scrub_required) {
    m_after_repair_scrub_required = false;
    // 修改前撤下深目标，防止队列仍按旧时间排序。
    m_osds->get_scrub_services().dequeue_target(m_pg_id, scrub_level_t::deep);
    auto& trgt = m_scrub_job->get_target(scrub_level_t::deep);
    // 提高复查紧急程度，同时保留更紧急的既有要求。
    trgt.up_urgency_to(urgency_t::after_repair);
    const auto clock_now = ceph_clock_now();
    // 计划时间和最早可执行时间一起提前，解除原先的等待限制。
    trgt.sched_info.schedule.scheduled_at = clock_now;
    trgt.sched_info.schedule.not_before = clock_now;
    // 这里只安排复查，复查结果要等下一次巡检结算。
    m_osds->get_scrub_services().enqueue_target(trgt);
  }
}


// 供 PG 在恢复结束时判断是否还有修复验证工作。
bool PgScrubber::is_after_repair_required() const
{
  return m_after_repair_scrub_required;
}


/**
 * mark for a deep-scrub after the current scrub ended with errors.
 * Note that no need to requeue the target, as it will be requeued
 * when the scrub ends.
 */
// 浅巡检发现可自动处理的异常时准备紧接着执行的深巡检。
void PgScrubber::request_rescrubbing()
{
  dout(10) << fmt::format("{}: job on entry: {}", __func__, *m_scrub_job)
           << dendl;
  auto& trgt = m_scrub_job->get_target(scrub_level_t::deep);
  // 提升为修复目标，由正常收尾的作业更新统一入队。
  trgt.up_urgency_to(urgency_t::repairing);
  const auto clock_now = ceph_clock_now();
  // 两个时间都设为当前值，避免沿用周期目标的延迟。
  trgt.sched_info.schedule.scheduled_at = clock_now;
  trgt.sched_info.schedule.not_before = clock_now;
}


/*
 * Implementation:
 * try to create the reservation object (which translates into asking the
 * OSD for a local scrub resource). The object returned is a
 * a wrapper around the actual reservation, and that object releases
 * the local resource automatically when reset.
 */
// 申请本 OSD 的巡检名额，成功后由成员持有到清理阶段。
bool PgScrubber::reserve_local(const Scrub::SchedTarget& trgt)
{
  // 不受常规并发上限约束的目标走高优先级申请。
  const bool is_hp = !ScrubJob::observes_max_concurrency(trgt.urgency());

  // release any resource we might still be holding, before asking for a
  // new one. Otherwise, as the old resource is only released after the new
  // one was granted, its release would remove us from the OSD's list of
  // active scrubs.
  // 先放掉旧凭据，避免新申请获准后旧凭据析构又撤销本 PG 的登记。
  m_local_osd_resource.reset();
  // 把目标信息交给本机服务，返回的资源对象负责归还名额。
  m_local_osd_resource = m_osds->get_scrub_services().inc_scrubs_local(
      is_hp, trgt.queued_element());
  // 只有取得本地资源才可继续，副本预约仍在后续阶段。
  if (m_local_osd_resource) {
    dout(10) << __func__ << ": local resources reserved" << dendl;
    return true;
  }

  dout(15) << __func__ << ": failed to reserve local scrub resources" << dendl;
  // 空凭据让调度器按本机资源不足处理。
  return false;
}


// 汇总浅、深两种周期计划使用的配置。
Scrub::sched_conf_t PgScrubber::populate_config_params() const
{
  const pool_opts_t& pool_conf = m_pg->get_pgpool().info.opts;
  const auto& conf = get_pg_cct()->_conf;  // for brevity
  Scrub::sched_conf_t configs;

  // shallow scrubs interval
  // 浅巡检最小间隔以秒计，池配置缺失或非正时取全局值。
  const auto shallow_pool =
      pool_conf.value_or(pool_opts_t::SCRUB_MIN_INTERVAL, 0.0);
  configs.shallow_interval =
      shallow_pool > 0.0 ? shallow_pool : conf->osd_scrub_min_interval;

  // deep scrubs optimal interval
  // 深巡检间隔独立选择，不能沿用浅巡检的池级覆盖。
  const auto deep_pool =
      pool_conf.value_or(pool_opts_t::DEEP_SCRUB_INTERVAL, 0.0);
  configs.deep_interval =
      deep_pool > 0.0 ? deep_pool : conf->osd_deep_scrub_interval;

  // 浅巡检用随机化比例，深巡检用变异系数控制时间分散程度。
  configs.interval_randomize_ratio = conf->osd_scrub_interval_randomize_ratio;
  configs.deep_randomize_ratio =
      conf.get_val<double>("osd_deep_scrub_interval_cv");
  // 记录统计失效是否应触发强制巡检。
  configs.mandatory_on_invalid = conf->osd_scrub_invalid_stats;

  dout(15) << fmt::format(
		  "{}: inputs: intervals: sh:{}(pl:{}),dp:{}(pl:{})",
		  __func__, configs.shallow_interval, shallow_pool,
		  configs.deep_interval, deep_pool)
	   << dendl;
  dout(10) << fmt::format("{}: updated config:{}", __func__, configs) << dendl;
  return configs;
}


// handling Asok's "scrub" & "deep-scrub" commands

namespace {
void asok_response_section(
    ceph::Formatter* f,
    bool is_periodic,
    scrub_level_t scrub_level,
    utime_t stamp = utime_t{})
{
  Formatter::ObjectSection asok_resp_section{*f, "result"sv};
  f->dump_bool("deep", (scrub_level == scrub_level_t::deep));
  f->dump_bool("must", !is_periodic);
  f->dump_named_fmt("stamp", "{}", stamp);
}
}  // namespace

// when asked to force a "periodic" scrub by faking the timestamps
// 通过回拨历史时间改变周期调度的到期判断。
void PgScrubber::on_operator_periodic_cmd(
    ceph::Formatter* f,
    scrub_level_t scrub_level,
    int64_t offset)
{
  // if 'offset' wasn't specified - find a value that guarantees the scrub
  // target will appear ready for scrubbing (even after random adjustments)
  // 偏移为零时按相应深度的配置计算足以到期的秒数。
  if (offset == 0) {
    const auto cnf = populate_config_params();
    offset = m_scrub_job->guaranteed_offset(scrub_level, cnf);
    dout(15) << fmt::format(
		    "{}: {} (calculated offset:{}) conf:{}", __func__,
		    (scrub_level == scrub_level_t::deep ? "deep" : "shallow"),
		    offset, cnf)
	     << dendl;
  } else {
    dout(15) << fmt::format(
		    "{}: {} command offset:{}", __func__,
		    (scrub_level == scrub_level_t::deep ? "deep" : "shallow"),
		    offset)
	     << dendl;
  }
  // move the relevant time-stamp backwards - enough to trigger a scrub
  // 从当前时间扣除偏移，生成用于重新计算计划的历史戳。
  utime_t stamp = ceph_clock_now();
  stamp -= offset;  // can't combine with prev line

  dout(10) << fmt::format("{}: calculated stamp:{:s}", __func__, stamp)
	   << dendl;
  asok_response_section(f, true, scrub_level, stamp);

  // 只调整深巡检时先保留普通巡检的原时间。
  if (scrub_level == scrub_level_t::deep) {
    const auto saved_shallow_stamp = m_pg->info.history.last_scrub_stamp;
    // this call sets both stamps
    m_pg->set_last_deep_scrub_stamp(stamp);
    // restore the shallow stamp, as otherwise it will be scheduled before
    // the deep, failing whatever test code called us (this is a test-only
    // interface).
    // 恢复深巡检时间更新连带改动的普通时间戳。
    m_pg->set_last_scrub_stamp(saved_shallow_stamp);
  } else {
    // 浅级别只调整普通巡检的历史基准。
    m_pg->set_last_scrub_stamp(stamp);
  }
}

// when asked to force a high-priority scrub
// 强制巡检沿用外部请求路径，不附带显式修复要求。
void PgScrubber::on_operator_forced_scrub(
    ceph::Formatter* f,
    scrub_level_t scrub_level)
{
  auto deep_req = scrub_requested(scrub_level, scrub_type_t::not_repair);
  asok_response_section(f, false, deep_req);
}


/**
 * Operation:
 * - if the PG is being scrubbed - just send the operator-abort event to
 *   the FSM. That would stop the ongoing scrub session, and remove the
 *   (possible) operator-requested priority from both PG targets (shallow
 *   and deep).
 * - otherwise - manually manipulate the two urgencies.
 */
// 区分活动会话、启动过渡期和仅有计划的作业来撤销请求。
void PgScrubber::on_operator_abort_scrub(ceph::Formatter* f)
{
  Formatter::ObjectSection asok_resp_section{*f, "result"sv};
  // 非主端或缺少作业时没有可撤销的本地主计划。
  if (!is_primary() || !m_scrub_job) {
    dout(10) << fmt::format(
		    "{}: pg[{}]: not Primary or no scrub-job", __func__,
		    m_pg_id.pgid)
	     << dendl;
    f->dump_bool("applicable", false);
    f->dump_bool("active", false);
    return;
  }

  dout(5) << fmt::format(
                 "{}: pg[{}]: job on entry: {}", __func__, m_pg_id.pgid,
                 *m_scrub_job)
          << dendl;
  // 持有 PG 锁检查活动位并修改计划，避免与启动路径交错。
  ceph_assert(m_pg->is_locked());
  // 已活动时由状态机退出会话并处理重排。
  if (is_scrub_active()) {
    m_fsm->process_event(OperatorAbort{});
    f->dump_bool("applicable", true);
    f->dump_bool("active", true);

  // 已占用但尚未活动时拒绝本次撤销，调用方需重试。
  } else if (is_queued_or_active()) {
    // instead of adding logic to the FSM to handle this rare
    // occasion, we will simply ignore it (and let the operators
    // know they can reissue the command, if still needed).
    const auto err_text = fmt::format(
        "{}: pg[{}] scrub not stopped due to transitory state. Reissue!",
        __func__, m_pg_id.pgid);
    dout(10) << err_text << dendl;

    f->dump_bool("applicable", false);
    f->dump_bool("active", true);
    f->dump_string("error", err_text);

  // 未注册且没有会话时不能通过撤销操作创建新计划。
  } else if (!m_scrub_job->is_registered()) {
    const auto err_text = fmt::format(
        "{}: pg[{}] is not registered for scrubbing", __func__, m_pg_id.pgid);
    dout(5) << err_text << dendl;
    f->dump_bool("applicable", false);
    f->dump_bool("active", false);
    f->dump_string("error", err_text);

  } else {
    // not scrubbing now. Remove any operator-requested priority from
    // both targets.

    // 修改空闲作业前先撤下两种深度的旧队列项。
    if (m_scrub_job->is_queued()) {
      // one or both of the targets are in the queue. Remove them.
      m_osds->get_scrub_services().remove_from_osd_queue(m_pg_id);
      m_scrub_job->clear_both_targets_queued();
      dout(20) << fmt::format(
                      "{}: pg[{}] dequeuing for an update", __func__,
                      m_pg_id.pgid)
               << dendl;
    }

    // if any of the targets was set to operator-initiated urgency -
    // remove that designation, and reschedule both.
    const auto scrub_time_now = ceph_clock_now();
    // 两个目标分别尝试降级，不能因浅目标已改变就跳过深目标。
    const bool adj_shallow = downgrade_on_operator_abort(
        m_scrub_job->get_target(scrub_level_t::shallow), scrub_time_now);
    // note: must not short-circuit!
    const bool adj_deep = downgrade_on_operator_abort(
        m_scrub_job->get_target(scrub_level_t::deep), scrub_time_now);
    // 任一强制要求被撤回都要重新计算周期时间。
    if (adj_shallow || adj_deep) {
      update_targets(scrub_time_now);
      dout(10) << fmt::format("{}: adjusted job: {}", __func__, *m_scrub_job)
               << dendl;
    }
    // 即使无须降级，也要恢复此前撤下的作业和在队标记。
    m_osds->get_scrub_services().enqueue_scrub_job(*m_scrub_job);
    m_scrub_job->set_both_targets_queued();
    f->dump_bool("applicable", true);
    f->dump_bool("active", false);
  }
  dout(5) << fmt::format(
                 "{}: pg[{}] job at exit: {}", __func__, m_pg_id.pgid,
                 *m_scrub_job)
          << dendl;
  // 发布本次撤销处理后的 PG 状态。
  m_pg->publish_stats_to_osd();
}


// ----------------------------------------------------------------------------

// 用本地已应用版本判断本段要求的更新是否已可见。
bool PgScrubber::has_pg_marked_new_updates() const
{
  auto last_applied = m_pg->recovery_state.get_last_update_applied();
  dout(10) << __func__ << " recovery last: " << last_applied
	   << " vs. scrub's: " << m_subset_last_update << dendl;

  // 主端等本段更新应用后才索取副本图，涵盖纠删码读改写仍在读旧数据的窗口。
  return last_applied >= m_subset_last_update;
}

// 保存从本段对象日志筛出的版本下界。
void PgScrubber::set_subset_last_update(eversion_t e)
{
  m_subset_last_update = e;
  dout(15) << __func__ << " last-update: " << e << dendl;
}

// 主端应用写入后，仅在状态机等待且版本达标时安排唤醒。
void PgScrubber::on_applied_when_primary(const eversion_t& applied_version)
{
  // we are only interested in updates if we are the Primary, and in state
  // WaitLastUpdate
  if (m_fsm->is_accepting_updates() &&
      (applied_version >= m_subset_last_update)) {
    // 已有操作被巡检阻塞时把提级需求一并交给队列。
    m_osds->queue_scrub_applied_update(m_pg, m_pg->is_scrub_blocking_ops());
    dout(15) << __func__ << " update: " << applied_version
	     << " vs. required: " << m_subset_last_update << dendl;
  }
}


namespace {

/**
 * an aux function to be used in select_range() below, to
 * select the correct chunk size based on the type of scrub
 */
// 为块大小上下限分别选择深浅配置。
int64_t size_from_conf(
    bool is_deep,
    const ceph::common::ConfigProxy& conf,
    const md_config_cacher_t<int64_t>& deep_opt,
    const md_config_cacher_t<int64_t>& shallow_opt)
{
  // 浅巡检允许单独指定对象数，零表示复用深巡检配置。
  if (!is_deep) {
    auto sz = *shallow_opt;
    if (sz != 0) {
      // assuming '0' means that no distinction was yet configured between
      // deep and shallow scrubbing
      return sz;
    }
  }
  // 深巡检总是直接取通用值。
  return *deep_opt;
}
}  // anonymous namespace

// 把延时回调交给 OSD 定时器，返回可用于取消的事件指针。
PgScrubber::scrubber_callback_cancel_token_t
PgScrubber::schedule_callback_after(
  ceph::timespan duration, scrubber_callback_t &&cb)
{
  // 用定时器锁串行化登记与取消，锁的作用域只覆盖本次登记。
  std::lock_guard l(m_osds->sleep_lock);
  return m_osds->sleep_timer.add_event_after(
    duration,
    new LambdaContext(
      // 回调接管函数并持有 PG 引用，保存登记时的图版本供到期复核。
      [this, pg=PGRef(m_pg), cb=std::move(cb), epoch=get_osdmap_epoch()] {
	// 定时器在释放计时锁后执行回调，取 PG 锁再读可能已经改变的区间。
	pg->lock();
	// 跨区间时不再向新状态机阶段投递旧事件。
	if (check_interval(epoch)) {
	  cb();
	}
	// 无论是否执行回调都在此交还 PG 锁。
	pg->unlock();
      }));
}

// 尝试撤下仍在定时器队列里的事件。
void PgScrubber::cancel_callback(scrubber_callback_cancel_token_t token)
{
  // 与添加事件共用计时锁，不能据此推断已出队的回调已经结束。
  std::lock_guard l(m_osds->sleep_lock);
  // 若事件已被取走，状态机回调还会检查自身的取消标记。
  m_osds->sleep_timer.cancel_event(token);
}

LogChannelRef& PgScrubber::get_clog() const
{
  return m_osds->clog;
}

// 返回本机 OSD 编号，区别于带分片号的 PG 成员身份。
int PgScrubber::get_whoami() const
{
  return m_osds->whoami;
}

// 已选定活动目标后，按紧急程度决定是否还要预约副本资源。
[[nodiscard]] bool PgScrubber::is_reservation_required() const
{
  ceph_assert(m_active_target);
  return ScrubJob::requires_reservation(m_active_target->urgency());
}

/*
 * The selected range is set directly into 'm_start' and 'm_end'
 * setting:
 * - m_subset_last_update
 * - m_max_end
 * - end
 * - start
 * returns:
 * - std::nullopt if the range is blocked
 * - otherwise, the number of objects in the selected range
 */
// 从当前起点列出候选对象，确定不遗漏新克隆的半开扫描区间。
std::optional<uint64_t> PgScrubber::select_range()
{
  // 后端替换本段收图和错误记录，保留跨段汇总。
  m_be->new_chunk();

  /* get the start and end of our scrub chunk
   *
   * Our scrub chunk has an important restriction we're going to need to
   * respect. We can't let head be start or end.
   * Using a half-open interval means that if end == head,
   * we'd scrub/lock head and the clone right next to head in different
   * chunks which would allow us to miss clones created between
   * scrubbing that chunk and scrubbing the chunk including head.
   * This isn't true for any of the other clones since clones can
   * only be created "just to the left of" head.  There is one exception
   * to this: promotion of clones which always happens to the left of the
   * left-most clone, but promote_object checks the scrubber in that
   * case, so it should be ok.  Also, it's ok to "miss" clones at the
   * left end of the range if we are a tier because they may legitimately
   * not exist (see _scrub).
   */

  const auto& conf = m_pg->get_cct()->_conf;
  dout(20) << fmt::format(
		  "{} {} mins: {}d {}s, max: {}d {}s", __func__,
		  (m_is_deep ? "D" : "S"),
		  *osd_scrub_chunk_min,
		  *osd_shallow_scrub_chunk_min,
		  *osd_scrub_chunk_max,
		  *osd_shallow_scrub_chunk_max)
	   << dendl;

  // 上下限分别解析，浅巡检可以只覆盖其中一项。
  const int min_from_conf = static_cast<int>(size_from_conf(
      m_is_deep, conf, osd_scrub_chunk_min, osd_shallow_scrub_chunk_min));
  const int max_from_conf = static_cast<int>(size_from_conf(
      m_is_deep, conf, osd_scrub_chunk_max, osd_shallow_scrub_chunk_max));

  // 至少请求三个对象，为调整末尾的克隆边界留出余量。
  const int min_chunk_sz = std::max(3, min_from_conf);
  // 抢占重试用除数缩小上限，但不能低于本次最小对象数。
  const int divisor = static_cast<int>(preemption_data.chunk_divisor());
  const int max_chunk_sz = std::max(min_chunk_sz, max_from_conf / divisor);

  dout(10) << fmt::format(
		  "{}: Min: {} Max: {} Div: {}", __func__, min_chunk_sz,
		  max_chunk_sz, divisor)
	   << dendl;

  // 先用临时边界试选，确认可用后再发布给写入检查路径。
  hobject_t start = m_start;
  hobject_t candidate_end;
  std::vector<hobject_t> objects;
  // 后端返回对象列表以及下一段可从何处继续的候选键。
  int ret = m_pg->get_pgbackend()->objects_list_partial(
      start, min_chunk_sz, max_chunk_sz, &objects, &candidate_end);
  // 枚举失败触发断言，不能当成范围暂忙重试。
  ceph_assert(ret >= 0);

  // 只有非空列表才有末尾对象可用于校正边界。
  if (!objects.empty()) {

    hobject_t back = objects.back();
    // 若下一键是末尾克隆的头对象，把相邻克隆也留到下一段，避免漏扫新克隆。
    while (candidate_end.is_head() && candidate_end == back.get_head()) {
      candidate_end = back;
      // 同步缩减列表，后续调度成本只计留在本段的对象。
      objects.pop_back();
      // 回退后必须还能找到前一对象，否则本段无法推进。
      if (objects.empty()) {
	ceph_assert(0 ==
		    "Somehow we got more than 2 objects which"
		    " have the same head but are not clones");
      }
      // 用新的末尾对象继续核对调整后的右边界。
      back = objects.back();
    }

    // 若仍落在另一个头对象上，改用该对象的边界键。
    if (candidate_end.is_head()) {
      ceph_assert(candidate_end != back.get_head());
      candidate_end = candidate_end.get_object_boundary();
    }

  } else {
    // 无对象时只接受到达最大键的结果。
    ceph_assert(candidate_end.is_max());
  }

  // is that range free for us? if not - we will be rescheduled later by whoever
  // triggered us this time

  // PG 遇到被阻塞的对象会登记解阻唤醒，此时不提交候选范围。
  if (!m_pg->_range_available_for_scrub(m_start, candidate_end)) {
    // we'll be requeued by whatever made us unavailable for scrub
    dout(10) << __func__ << ": scrub blocked somewhere in range "
	     << "[" << m_start << ", " << candidate_end << ")" << dendl;
    return std::nullopt;
  }

  // 确认可用后才让写入检查看到本次右端点。
  m_end = candidate_end;
  // 保留曾经覆盖的最远边界，抢占缩段时不能把它一同缩回。
  if (m_end > m_max_end)
    m_max_end = m_end;

  dout(15) << __func__ << " range selected: " << m_start << " //// " << m_end
	   << " //// " << m_max_end << dendl;

  // debug: be 'blocked' if told so by the 'pg scrub_debug block' asok command
  if (m_debug_blockrange > 0) {
    m_debug_blockrange--;
    return std::nullopt;
  }
  // 返回零也是选段成功，只有空的可选值才表示忙。
  return objects.size();
}

// 将选段结果转换成后续工作项，避免在当前状态转换中重入。
void PgScrubber::select_range_n_notify()
{
  get_labeled_counters()->inc(scrbcnt_chunks_selected);
  // 取得本段对象数或暂不可用的标记。
  auto num_chunk_objects = select_range();
  // 空段也沿成功路径推进，以便识别 PG 末尾。
  if (num_chunk_objects.has_value()) {
    // the next chunk to handle is not blocked
    dout(20) << __func__ << ": selection OK" << dendl;
    // 按实际选中的对象数估算这次排队的开销。
    auto cost = get_scrub_cost(num_chunk_objects.value());
    // 先排入可扫描通知，出队后还要等推送和版本应用。
    m_osds->queue_scrub_chunk_free(m_pg, Scrub::scrub_prio_t::low_priority, cost);
  } else {
    // we will wait for the objects range to become available for scrubbing
    dout(10) << __func__ << ": selected chunk is busy" << dendl;
    // 忙通知引导状态机等待对象解除阻塞。
    m_osds->queue_scrub_chunk_busy(m_pg, Scrub::scrub_prio_t::low_priority);
    get_labeled_counters()->inc(scrbcnt_chunks_busy);
  }
}

// 依据 OSD 队列类型把对象数量换算成调度成本。
uint64_t PgScrubber::get_scrub_cost(uint64_t num_chunk_objects)
{
  const auto& conf = m_pg->get_cct()->_conf;
  // 加权优先级队列沿用固定巡检成本。
  if (op_queue_type_t::WeightedPriorityQueue == m_osds->osd->osd_op_queue_type()) {
    // if the osd_op_queue is WPQ, we will use the default osd_scrub_cost value
    return conf->osd_scrub_cost;
  }
  uint64_t cost = 0;
  // 其他队列按每个对象一次元数据访问估算基本开销。
  double scrub_metadata_cost = m_osds->get_cost_per_io();
  // 深巡检还需读取内容，用 PG 平均对象字节数估算每个对象的额外成本。
  if (m_is_deep) {
    auto pg_avg_object_size = m_pg->get_average_object_size();
    cost = conf->osd_scrub_event_cost + (num_chunk_objects
    * (scrub_metadata_cost + pg_avg_object_size));
    dout(20) << fmt::format("{} : deep-scrub cost = {}", __func__, cost) << dendl;
    return cost;
  } else {
    // 浅巡检只叠加事件固定开销和逐对象元数据成本。
    cost = conf->osd_scrub_event_cost + (num_chunk_objects *  scrub_metadata_cost);
    dout(20) << fmt::format("{} : shallow-scrub cost = {}", __func__, cost) << dendl;
    return cost;
  }
}

// 写入命中巡检范围时决定放行、抢占扫描或让写入等待。
bool PgScrubber::write_blocked_by_scrub(const hobject_t& soid)
{
  // 没有已排队或活动的工作就不限制写入。
  if (!is_queued_or_active()) {
    return false;
  }

  // 右端点属于下一段，该对象的写入无需等待本段。
  if (soid < m_start || soid >= m_end) {
    return false;
  }

  const auto& unlabeled_cntrs_idx = get_unlabeled_counters();
  get_osd_perf_counters()->inc(unlabeled_cntrs_idx.write_intersects);
  dout(20) << __func__ << " " << soid << " can preempt? "
	   << preemption_data.is_preemptable() << " already preempted? "
	   << preemption_data.was_preempted() << dendl;

  // 已经放弃本段时继续放行，避免后到的写入错过唤醒。
  if (preemption_data.was_preempted()) {
    // otherwise - write requests arriving while 'already preempted' is set
    // but 'preemptable' is not - will not be allowed to continue, and will
    // not be requeued on time.
    return false;
  }

  // 允许抢占时让写入先行，当前段将重新选择。
  if (preemption_data.is_preemptable()) {

    dout(10) << __func__ << " " << soid << " preempted" << dendl;

    // signal the preemption
    // 标记本段结果不可用于比较，再把本地阻塞范围收为空集。
    preemption_data.do_preempt();
    m_end = m_start;  // free the range we were scrubbing

    return false;
  }

  // 既未被抢占也不允许让步时，返回真让 PG 暂存写请求。
  get_osd_perf_counters()->inc(unlabeled_cntrs_idx.write_blocked);
  return true;
}

// 检查外部范围是否碰到可能已通知副本的最远扫描范围。
bool PgScrubber::range_intersects_scrub(const hobject_t& start,
					const hobject_t& end)
{
  // does [start, end] intersect [scrubber.start, scrubber.m_max_end)
  // 外部终点等于本段起点算相交，外部起点等于最远右界则不算。
  return (start < m_max_end && end >= m_start);
}

// 找出本段扫描前必须等待应用的最新对象版本。
eversion_t PgScrubber::search_log_for_updates() const
{
  // 先查尚在预计日志中的更新，避免只看 PG 日志漏掉在途写入。
  auto& projected = m_pg->projected_log.log;
  // 从新到旧查找首个对象键落在本段的条目。
  auto pi = find_if(projected.crbegin(),
		    projected.crend(),
		    [this](const auto& e) -> bool {
		      return e.soid >= m_start && e.soid < m_end;
		    });

  // 预计日志命中即可确定下界，无需再查较旧的日志。
  if (pi != projected.crend())
    return pi->version;

  // there was no relevant update entry in the log

  // 没有预计更新时才倒查恢复状态持有的 PG 日志。
  auto& log = m_pg->recovery_state.get_pg_log().get_log().log;
  auto p = find_if(log.crbegin(), log.crend(), [this](const auto& e) -> bool {
    return e.soid >= m_start && e.soid < m_end;
  });

  // 两处都没有匹配项时以零版本表示无需额外等待。
  if (p == log.crend())
    return eversion_t{};
  else
    return p->version;
}

// 主端为本段向当前 acting 集合的其他分片索取巡检图。
void PgScrubber::get_replicas_maps(bool replica_can_preempt)
{
  dout(10) << __func__ << " started in epoch/interval: " << m_epoch_start << "/"
	   << m_interval_start << " pg same_interval_since: "
	   << m_pg->info.history.same_interval_since << dendl;

  // 每段重置构图游标，收图状态中的本地就绪位却会保留到会话清理。
  m_primary_scrubmap_pos.reset();

  // ask replicas to scan and send maps
  // 逐个分片登记和发送，纠删码分片身份也参与匹配。
  for (const auto& i : m_pg->get_actingset()) {

    // 本地分片单独标记就绪，不加入远端等待表。
    if (i == m_pg_whoami)
      continue;

    // 先记下待回包分片，发出请求不能抵消这笔等待。
    m_maps_status.mark_replica_map_request(i);
    // 把主端已等到的版本写入 scrub_to，副本按同一范围、深度和抢占许可扫描。
    _request_scrub_map(i,
		       m_subset_last_update,
		       m_start,
		       m_end,
		       m_is_deep,
		       replica_can_preempt);
  }

  dout(10) << __func__ << " awaiting" << m_maps_status << dendl;
}

// 根据 PG 区间起点判断参与集合是否已经失效。
bool PgScrubber::was_epoch_changed() const
{
  // for crimson we have m_pg->get_info().history.same_interval_since
  dout(10) << __func__ << " epoch_start: " << m_interval_start
	   << " from pg: " << m_pg->get_history().same_interval_since << dendl;

  // 普通图版本递增而区间未变时仍返回假。
  return m_interval_start < m_pg->get_history().same_interval_since;
}

// 通知收图状态本地一侧不再需要等待。
void PgScrubber::mark_local_map_ready()
{
  m_maps_status.mark_local_map_ready();
}

// 本地就绪标记和远端等待表共同决定能否结束等待。
bool PgScrubber::are_all_maps_available() const
{
  return m_maps_status.are_all_maps_available();
}

std::string PgScrubber::dump_awaited_maps() const
{
  return m_maps_status.dump();
}

void PgScrubber::update_op_mode_text()
{
  auto visible_repair = state_test(PG_STATE_REPAIR);
  m_mode_desc =
    (visible_repair ? "repair" : (m_is_deep ? "deep-scrub" : "scrub"));

  dout(10) << __func__
	   << ": repair: visible: " << (visible_repair ? "true" : "false")
	   << ", internal: " << (m_is_repair ? "true" : "false")
	   << ". Displayed: " << m_mode_desc << dendl;
}

std::string_view PgScrubber::get_op_mode_text() const
{
  return m_mode_desc;
}

// 为一个远端分片构造并发送本段扫描请求。
void PgScrubber::_request_scrub_map(pg_shard_t replica,
				    eversion_t version,
				    hobject_t start,
				    hobject_t end,
				    bool deep,
				    bool allow_preemption)
{
  // 本地分片不能通过网络路径请求自己的图。
  ceph_assert(replica != m_pg_whoami);
  dout(10) << __func__ << " scrubmap from osd." << replica
	   << (deep ? " deep" : " shallow") << dendl;

  // 目标带副本分片号，消息分别携带对象版本、当前图版本和最近配对重置版本。
  auto repscrubop = new MOSDRepScrub(spg_t(m_pg->info.pgid.pgid, replica.shard),
				     version,
				     get_osdmap_epoch(),
				     m_pg->get_last_peering_reset(),
				     start,
				     end,
				     deep,
				     allow_preemption,
				     // 除数值优先级外，还告知副本当前是否已有操作在等巡检。
				     m_flags.priority,
				     m_pg->ops_blocked_by_scrub());

  // default priority. We want the replica-scrub processed prior to any recovery
  // or client io messages (we are holding a lock!)
  // 发送后由主端收图路径核销等待项，这里不等待响应。
  m_osds->send_message_osd_cluster(replica.osd, repscrubop, get_osdmap_epoch());
}

// only called on interval change. Both DBs are to be removed.
// 把结果库清理并入调用方事务，延长旧库寿命到事务完成。
void PgScrubber::cleanup_store(ObjectStore::Transaction* t)
{
  // 尚未建立结果库或已转交清理时无须再登记回调。
  if (!m_store)
    return;

  // 完成上下文只负责持有旧库，销毁时随之释放。
  struct OnComplete : Context {
    // 独占指针接管旧实例，允许巡检器脱离这份存储。
    std::unique_ptr<Scrub::Store> store;
    explicit OnComplete(std::unique_ptr<Scrub::Store>&& store)
	: store(std::move(store))
    {}
    void finish(int) override {}
  };
  // 先把删除操作写入事务，再移交实例的所有权。
  m_store->cleanup(t);
  // 移交后成员立即变空，应用与提交两路回调都释放引用后才销毁旧库。
  t->register_on_complete(new OnComplete(std::move(m_store)));
  ceph_assert(!m_store);
}


// 在主端开始新会话前按本轮深度准备不一致记录库。
void PgScrubber::reinit_scrub_store()
{
  // Entering, 0 to 3 of the following objects(*) may exist:
  // ((*)'objects' here: both code objects (the ScrubStore object) and
  // actual Object Store objects).
  // 1. The ScrubStore object itself.
  // 2,3. The two special hobjects in the coll (the PG data) holding the last
  //      scrub's results.
  //
  // The Store object can be deleted and recreated, as a way to guarantee
  // no junk is left. We won't do it here, but we will clear the at_level_t
  // structures.
  // The hobjects: possibly. The shallow DB object is always cleared. The
  // deep one - only if running a deep scrub.
  ObjectStore::Transaction t;
  // 复用旧库时先把缓存变化放进同一事务。
  if (m_store) {
    dout(10) << __func__ << " reusing existing store" << dendl;
    m_store->flush(&t);
  } else {
    dout(10) << __func__ << " creating new store" << dendl;
    // 首次建立时绑定本 PG 的集合和底层对象存储。
    m_store = std::make_unique<Scrub::Store>(
	*this, *m_pg->osd->store, &t, m_pg->info.pgid, m_pg->coll);
  }

  // regardless of whether the ScrubStore object was recreated or reused, we need to
  // (possibly) clear the actual DB objects in the Object Store.
  // 每轮清除浅层结果，只有深巡检才同时清除深层结果。
  m_store->reinit(&t, m_active_target->level());
  // 初始化事务交给 PG 集合队列，此处不等完成通知。
  m_pg->osd->store->queue_transaction(m_pg->ch, std::move(t), nullptr);
}


// 主端进入活动阶段时建立跨段使用的后端和本轮扫描起点。
void PgScrubber::on_init()
{
  // going upwards from 'inactive'
  // 防止重复初始化覆盖仍在使用的会话进度。
  ceph_assert(!is_scrub_active());
  // 清零上报的对象数，恢复首段的抢占预算。
  m_pg->reset_objects_scrubbed();
  preemption_data.reset();
  // 保存开始时的区间，后续可检测重新配对。
  m_interval_start = m_pg->get_history().same_interval_since;
  dout(10) << __func__ << " start same_interval:" << m_interval_start << dendl;

  // 后端按本轮修复策略、深度和 acting 集合汇总各分片结果。
  m_be = std::make_unique<ScrubBackend>(
    *this,
    *m_pg,
    m_pg_whoami,
    m_is_repair,
    m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow,
    m_pg->get_actingset());

  // create or reuse the 'known errors' store
  // 清理对应深度的历史结果后再开始收集本轮异常。
  reinit_scrub_store();

  // 从 PG 键空间起点开始，至此活动事件可以访问后端。
  m_start = m_pg->info.pgid.pgid.get_hobj_start();
  m_active = true;
  ++m_sessions_counter;
  // publish the session counter and the fact the we are scrubbing.
  // 将新会话的活动状态和清零后的进度发布给 OSD。
  m_pg->publish_stats_to_osd();
}


// 副本按主端请求给出的深度准备本地扫描后端。
void PgScrubber::on_replica_init()
{
  dout(10) << __func__ << " called with 'active' "
	   << (m_active ? "set" : "cleared") << dendl;
  // 已有活动后端时保留它，避免重复初始化覆盖进度。
  if (!m_active) {
    // 副本只构建自己的图，不承担主端的跨分片汇总。
    m_be = std::make_unique<ScrubBackend>(
      *this, *m_pg, m_pg_whoami, m_is_repair,
      m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow);
    m_active = true;
    ++m_sessions_counter;
  }
}


// 主端用后端持有的本地图和独立游标续扫当前段。
int PgScrubber::build_primary_map_chunk()
{
  epoch_t map_building_since = m_pg->get_osdmap_epoch();
  dout(20) << __func__ << ": initiated at epoch " << map_building_since
	   << dendl;

  // 将本轮半开边界与深度传给主副本共用的扫描过程。
  auto ret = build_scrub_map_chunk(m_be->get_primary_scrubmap(),
				   m_primary_scrubmap_pos,
				   m_start,
				   m_end,
				   m_is_deep);

  // 只在尚未扫完时安排续跑，保留已有图和对象内进度。
  if (ret == -EINPROGRESS) {
    // reschedule another round of asking the backend to collect the scrub data
    // 主动重新排队，状态机无需再登记完成回调。
    m_osds->queue_for_scrub_resched(m_pg, Scrub::scrub_prio_t::low_priority);
  }
  // 主端状态机只特殊处理进行中返回值，其他返回值沿本地完成分支继续。
  return ret;
}


// 副本按扫描结果决定续排、修正元数据并回包或终止。
int PgScrubber::build_replica_map_chunk()
{
  dout(10) << __func__ << " interval start: " << m_interval_start
	   << " current token: " << m_current_token
	   << " epoch: " << m_epoch_start << " deep: " << m_is_deep << dendl;

  ceph_assert(m_be);

  // 使用副本请求独有的图和游标，跨多个工作项保留扫描进度。
  auto ret = build_scrub_map_chunk(replica_scrubmap,
				   replica_scrubmap_pos,
				   m_start,
				   m_end,
				   m_is_deep);

  switch (ret) {

    // 分次扫描未结束，不能提前向主端返回部分结果。
    case -EINPROGRESS:
      // must wait for the backend to finish. No external event source.
      // (note: previous version used low priority here. Now switched to using
      // the priority of the original message)
      // 续排保留主端要求的优先级和本次令牌，过期后可被丢弃。
      m_osds->queue_for_rep_scrub_resched(m_pg,
					  m_replica_request_priority,
					  m_flags.priority,
					  m_current_token);
      break;

    // 只有扫描完成才检查本地快照元数据。
    case 0: {
      // finished!

      // 告知后端是否到达末段，以便处理跨段保留的快照信息。
      auto required_fixes = m_be->replica_clean_meta(replica_scrubmap,
						     m_end.is_max(),
						     m_start,
						     get_snap_mapper_accessor());
      // actuate snap-mapper changes:
      // 在发图前按检查结果修正本地快照索引。
      apply_snap_mapper_fixes(required_fixes);

      // the local map has been created. Send it to the primary.
      // Note: once the message reaches the Primary, it may ask us for another
      // chunk - and we better be done with the current scrub. The clearing of
      // state must be complete before we relinquish the PG lock.

      // 编码并发出正常结果，主端是否已经收到仍未知。
      send_replica_map(prep_replica_map_msg(PreemptionNoted::no_preemption));
      dout(15) << fmt::format("{}: chunk map sent", __func__) << dendl;
    }
    break;

    // 常规对象读错已记录在图内，其他未识别的后端错误走致命分支。
    default:
      // build_scrub_map_chunk() signalled an error
      // Pre-Pacific code ignored this option, treating it as a success.
      // Now: "regular" I/O errors were already handled by the backend (by
      // setting the error flag in the scrub-map). We are left with the
      // "unknown" error case - and we have no mechanism to handle it.
      // Thus - we must abort.
      dout(1) << "Error! Aborting. ActiveReplica::react(SchedReplica) Ret: "
	      << ret << dendl;
      ceph_abort_msg("backend error");
      break;
  };

  return ret;
}

// 主副本共用分段扫描，游标保存枚举列表和对象内的读取进度。
int PgScrubber::build_scrub_map_chunk(ScrubMap& map,
				      ScrubMapBuilder& pos,
				      hobject_t start,
				      hobject_t end,
				      bool deep)
{
  dout(10) << __func__ << " [" << start << "," << end << ") "
	   << " pos " << pos << " Deep: " << deep << dendl;

  // start
  // 仅首次进入空游标时枚举，续扫沿用原列表。
  while (pos.empty()) {

    // 固定本段扫描深度，并在图上记录此时 PG 的更新版本。
    pos.deep = deep;
    map.valid_through = m_pg->info.last_update;

    // objects
    // 回滚对象单独收集，避免作为当前对象参与比较。
    vector<ghobject_t> rollback_obs;
    // 按已选边界枚举，不再依据配置重新划分范围。
    pos.ret = m_pg->get_pgbackend()->objects_list_range(start,
							end,
							&pos.ls,
							&rollback_obs);
    dout(10) << __func__ << " while pos empty " << pos.ret << dendl;
    // 枚举错误按原码返回，不能把失败解释为空段。
    if (pos.ret < 0) {
      dout(5) << "objects_list_range error: " << pos.ret << dendl;
      return pos.ret;
    }
    dout(10) << __func__ << " pos.ls.empty()? " << (pos.ls.empty() ? "+" : "-")
	     << dendl;
    // 普通对象列表为空就结束枚举，即使只列出回滚对象也不会走下方清理。
    if (pos.ls.empty()) {
      break;
    }
    // 先把游标定位到首个对象，以便处理回滚对象后能继续。
    pos.pos = 0;
    // 清除过期回滚对象的事务排队后就让出执行机会，续扫从首个普通对象开始。
    if (m_pg->_scan_rollback_obs(rollback_obs)) {
      // we had to perform some real work (queue a transaction
      // to discard obsolete rollback versions of objects in the
      // selected range). Let's reschedule the scrub.
      return -EINPROGRESS;
    }
  }

  // scan objects
  // 每次交给后端处理游标指向的对象，直到列表耗尽。
  while (!pos.done()) {
    // 元数据读取遇到 ENOENT 时从图中移除对象，遇到 EIO 则保留并标记 stat_error。
    // 深巡检时副本池还要遍历 OMAP，纠删码池按分块大小对齐步长读取本地分片。
    int r =
	m_pg->get_pgbackend()->be_scan_list(get_unlabeled_counters(), map, pos);
    dout(30) << __func__ << " BE returned " << r << dendl;
    // 对象尚未读完就返回，让下一工作项接续而非忙等。
    if (r == -EINPROGRESS) {
      dout(20) << __func__ << " in progress" << dendl;
      return r;
    }
  }

  // finish
  // 成功返回前要求游标确实到达本段终点。
  ceph_assert(pos.done());
  dout(20) << fmt::format("{}: done. {} objects in scrub-map", __func__,
                          map.objects.size())
           << dendl;
  return 0;
}


// 取走当前批次的回调，执行中新增的回调留在成员列表里。
void PgScrubber::run_callbacks()
{
  std::list<Context*> to_run;
  // 先交换再调用，防止回调重入时重复完成同一上下文。
  to_run.swap(m_callbacks);

  // 逐个以零完成等待者，重置路径也使用此通知。
  for (auto& tr : to_run) {
    tr->complete(0);
  }
}

// 把本段发现的不一致记录写入该 PG 的结果库。
void PgScrubber::persist_scrub_results(inconsistent_objs_t&& all_errors)
{
  dout(10) << __func__ << " " << all_errors.size() << " errors" << dendl;

  // 逐条访问具体错误类型，按池编号交由对应重载保存。
  for (auto& e : all_errors) {
    std::visit([this](auto& e) { m_store->add_error(m_pg->pool.id, e); }, e);
  }

  ObjectStore::Transaction t;
  // 将暂存记录写入事务，再交给集合队列异步执行。
  m_store->flush(&t);
  // 此处不等待提交确认，不能用扫描游标推断结果已持久化。
  m_osds->store->queue_transaction(m_pg->ch, std::move(t), nullptr);
}

// 将一批快照索引修正放进同一事务并在入队成功后等待应用。
void PgScrubber::apply_snap_mapper_fixes(
  const std::vector<snap_mapper_fix_t>& fix_list)
{
  dout(15) << __func__ << " " << fix_list.size() << " fixes" << dendl;

  // 无修正项就不建立事务和等待上下文。
  if (fix_list.empty()) {
    return;
  }

  ObjectStore::Transaction t;
  // 让索引驱动把所有增删写进同一底层事务。
  OSDriver::OSTransaction t_drv(m_pg->osdriver.get_transaction(&t));

  // 每个对象使用检查得出的快照集合，旧集合仅用于说明差异。
  for (auto& [fix_op, hoid, snaps, bogus_snaps] : fix_list) {

    // 补缺直接添加，替换已有映射时先删除旧条目。
    if (fix_op != snap_mapper_op_t::add) {

      // must remove the existing snap-set before inserting the correct one
      // 删除失败要区分正常更新与原索引本身已损坏的情况。
      if (auto r = m_pg->snap_mapper.remove_oid(hoid, &t_drv); r < 0) {

	derr << __func__ << ": remove_oid returned " << cpp_strerror(r)
	     << dendl;
	// 正常更新依赖旧项可删除，失败就终止，而不一致项仍尝试重建。
	if (fix_op == snap_mapper_op_t::update) {
	  // for inconsistent snapmapper objects (i.e. for
	  // snap_mapper_op_t::inconsistent), we don't fret if we can't remove
	  // the old entries
	  ceph_abort();
	}
      }

      m_osds->clog->error() << fmt::format(
	"osd.{} found snap mapper error on pg {} oid {} snaps in mapper: {}, "
	"oi: "
	"{} ...repaired",
	m_pg_whoami,
	m_pg_id,
	hoid,
	bogus_snaps,
	snaps);

    } else {

      m_osds->clog->error() << fmt::format(
	"osd.{} found snap mapper error on pg {} oid {} snaps missing in "
	"mapper, should be: {} ...repaired",
	m_pg_whoami,
	m_pg_id,
	hoid,
	snaps);
    }

    // now - insert the correct snap-set
    // 各条可继续的路径最终都写入期望的快照集合。
    m_pg->snap_mapper.add_oid(hoid, snaps, &t_drv);
  }

  // wait for repair to apply to avoid confusing other bits of the system.
  {
    dout(15) << __func__ << " wait on repair!" << dendl;

    // 局部锁和条件变量只协调本次应用回调与等待线程。
    ceph::condition_variable my_cond;
    ceph::mutex my_lock = ceph::make_mutex("PG::_scan_snaps my_lock");
    int e = 0;
    bool done{false};

    // 提前注册同步应用回调，由它设置完成标志并唤醒等待者。
    t.register_on_applied_sync(new C_SafeCond(my_lock, my_cond, &done, &e));

    // 入队失败只记录错误并跳过等待，函数没有向调用者返回失败码。
    if (e = m_pg->osd->store->queue_transaction(m_pg->ch, std::move(t));
	e != 0) {
      derr << __func__ << ": queue_transaction got " << cpp_strerror(e)
	   << dendl;
    } else {
      // 取得与回调共用的锁再查完成标志，覆盖回调先到的情形。
      std::unique_lock l{my_lock};
      // 等待只释放局部锁，调用方仍持有 PG 锁，唤醒后复查应用标志，不等提交确认。
      my_cond.wait(l, [&done] { return done; });
      // 这里只断言存储对象仍存在，未按应用回调写入的结果码分支。
      ceph_assert(m_pg->osd->store);  // RRR why?
    }
    dout(15) << __func__ << " wait on repair - done" << dendl;
  }
}

// 主端在收齐且未被抢占后比较各图，处理差异并释放本段。
void PgScrubber::maps_compare_n_cleanup()
{
  // 进度按本地图中实际对象数累加，不把各副本的对象重复相加。
  m_pg->add_objects_scrubbed_count(std::ssize(m_be->get_primary_scrubmap().objects));

  // 后端选择权威版本并检查快照元数据，末段还需结算跨段信息。
  auto required_fixes =
    m_be->scrub_compare_maps(m_end.is_max(), get_snap_mapper_accessor());
  // 只有存在不一致记录才提交结果库事务。
  if (!required_fixes.inconsistent_objs.empty()) {
    // perform the ordered scrub-store I/O.
    // Note: the results are stored for repair scrubs, too. If the repair
    // fixes any object, the 'after-repair' deep scrub will rewrite the
    // store. If nothing can be repaired, there is no follow-up scrub, and
    // these entries are the only details of the errors the PG is flagged for.
    // 转交异常记录，后续索引修正仍使用独立的修正列表。
    persist_scrub_results(std::move(required_fixes.inconsistent_objs));
  }

  // actuate snap-mapper changes:
  // 本地快照索引修正与保存异常记录使用不同事务。
  apply_snap_mapper_fixes(required_fixes.snap_fix_list);

  // 取本段错误数分别累加，供整轮结束时更新 PG 统计。
  auto chunk_err_counts = m_be->get_error_counts();
  m_shallow_errors += chunk_err_counts.shallow_errors;
  m_deep_errors += chunk_err_counts.deep_errors;

  // 下一段从本段排他右端开始，此时摘要更新仍可能在途。
  m_start = m_end;
  // 边界前移后再通知等待者，避免重入时仍看到旧范围。
  run_callbacks();

  // requeue the writes from the chunk that just finished
  // 将等巡检的操作交回 PG 队列重新判定能否执行。
  requeue_waiting();
}

// 状态机与写入检查共享同一份抢占状态。
Scrub::preemption_t& PgScrubber::get_preemptor()
{
  return preemption_data;
}

/*
 * Process note: called for the arriving "give me your map, replica!" request.
 * Unlike the original implementation, we do not requeue the Op waiting for
 * updates. Instead - we trigger the FSM.
 */
// 副本接收主端划定的范围并准备首个异步扫描项。
void PgScrubber::replica_scrub_op(OpRequestRef op)
{
  // 标记消息已开始处理，再读取主端下发的扫描参数。
  op->mark_started();
  auto msg = op->get_req<MOSDRepScrub>();
  dout(10) << __func__ << " pg:" << m_pg->pg_id
	   << " Msg: map_epoch:" << msg->map_epoch
	   << " min_epoch:" << msg->min_epoch << " deep?" << msg->deep << dendl;

  // 先拒绝旧区间请求，防止它覆盖当前请求的图和游标。
  if (should_drop_message(op)) {
    return;
  }

  // 新请求从空图和新游标开始，不能沿用上一段的局部结果。
  replica_scrubmap = ScrubMap{};
  replica_scrubmap_pos = ScrubMapBuilder{};

  // 副本等待本地恢复推送排空，不用请求中的 scrub_to 再等一次对象版本。
  // 回包沿用请求的 min_epoch，消息版本低于 7 时解码器用 map_epoch 补齐此值。
  m_replica_min_epoch = msg->min_epoch;
  // 以主端边界初始化扫描和相交检查，不在副本重新选段。
  m_start = msg->start;
  m_end = msg->end;
  // 本次请求的终点也是副本检查范围相交时的初始最远边界。
  m_max_end = msg->end;
  // 沿用主端深度，同时记录副本本地的当前区间。
  m_is_deep = msg->deep;
  m_interval_start = m_pg->info.history.same_interval_since;
  // 是否提级和数值优先级是两个独立输入。
  m_replica_request_priority = msg->high_priority
				 ? Scrub::scrub_prio_t::high_priority
				 : Scrub::scrub_prio_t::low_priority;
  // 消息优先级为零时改用本 PG 默认值。
  m_flags.priority = msg->priority ? msg->priority : m_pg->get_scrub_priority();

  // 清除上次抢占结果，再以主端许可覆盖本地选择。
  preemption_data.reset();
  preemption_data.force_preemptability(msg->allow_preemption);

  // 先占用巡检状态再换令牌，使晚到的旧工作项失效。
  set_queued_or_active();
  // 队列项携带本次令牌，之后才到达的旧续排项不能复用新图。
  advance_token();
  const auto& conf = m_pg->get_cct()->_conf;
  // 副本尚未枚举对象，只能用配置上限估算成本。
  const int max_from_conf = size_from_conf(
    m_is_deep, conf, osd_scrub_chunk_max, osd_shallow_scrub_chunk_max);
  auto cost = get_scrub_cost(max_from_conf);
  // 首次排队只移交执行权，扫描和回包在后续状态完成。
  m_osds->queue_for_rep_scrub(m_pg,
			      m_replica_request_priority,
			      m_flags.priority,
			      m_current_token,
			      cost);
}

// 主端取得本机资源后，将活动目标转换成当前会话参数。
void PgScrubber::set_op_parameters(ScrubPGPreconds pg_cond)
{
  dout(10) << fmt::format("{}: target: {}", __func__, *m_active_target)
	   << dendl;

  // 从此刻起阻止重复启动，即使状态机还未进入活动阶段。
  set_queued_or_active();  // we are fully committed now.

  // write down the epoch of starting a new scrub. Will be used
  // to discard stale messages from previous aborted scrubs.
  // 先保存排队时的图版本，启动事件进入预约前还会把它改成区间起点。
  m_epoch_start = m_pg->get_osdmap_epoch();

  // set the session attributes, as coded in m_flags, m_is_deep and m_is_repair

  // 恢复后的验证目标需要在结果发布时重新检查错误总数。
  m_flags.check_repair = m_active_target->urgency() == urgency_t::after_repair;
  // 主端按选中的调度级别构图，副本则从消息读取同一深度。
  m_is_deep = m_active_target->sched_info.level == scrub_level_t::deep;

  // 先设置通用巡检位，只有深目标再设置深巡检位。
  state_set(PG_STATE_SCRUBBING);
  if (m_is_deep) {
    state_set(PG_STATE_DEEP_SCRUB);
  }

  // can_autorepair 同时要求开启自动修复和后端支持，副本池依赖存储内建校验，两个 EC 后端均支持。
  // 还须是允许自动修复的深目标，恢复后的复查不会再次自动修复。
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
  // 自动修复或目标隐含的修复要求都启用内部修复模式。
  m_is_repair = m_flags.auto_repair ||
		ScrubJob::is_repair_implied(m_active_target->urgency());
  ceph_assert(!m_is_repair || m_is_deep);  // repair implies deep-scrub
  // 浅检升级的 repairing 和显式 must_repair 都立即置位，其他自动修复等发现异常再置位。
  if (ScrubJob::is_repair_implied(m_active_target->urgency())) {
    state_set(PG_STATE_REPAIR);
    update_op_mode_text();
  }


  // 'deep-on-error' is set for periodic shallow scrubs, if allowed
  // by the environment
  // 可自动修复的普通周期浅巡检才允许遇错后升级为深巡检。
  if (!m_is_deep && pg_cond.can_autorepair &&
      m_active_target->urgency() == urgency_t::periodic_regular) {
    m_flags.deep_scrub_on_error = true;
    dout(10) << fmt::format(
		    "{}: auto repair with scrubbing, rescrub if errors found",
		    __func__)
	     << dendl;
  } else {
    // 其他目标清除此意图，防止沿用上轮策略。
    m_flags.deep_scrub_on_error = false;
  }

  // 保存 PG 优先级供后续重排和副本请求使用。
  m_flags.priority = m_pg->get_scrub_priority();

  // The publishing here is required for tests synchronization.
  // The PG state flags were modified.
  // 发布已占用的 PG 状态，此时尚未完成副本预约。
  m_pg->publish_stats_to_osd();
}


// 把副本图、抢占标记和原请求的最低版本封装为待发送结果。
ScrubMachineListener::MsgAndEpoch PgScrubber::prep_replica_map_msg(
  PreemptionNoted was_preempted)
{
  dout(10) << __func__ << " min epoch:" << m_replica_min_epoch << dendl;

  // 目标使用主分片号，消息另带本地分片身份供主端核销。
  auto reply = make_message<MOSDRepScrubMap>(
    spg_t(m_pg->info.pgid.pgid, m_pg->get_primary().shard),
    m_replica_min_epoch,
    m_pg_whoami);

  // 抢占状态独立于图内容，主端即使收到图也可能需要重扫。
  reply->preempted = (was_preempted == PreemptionNoted::preempted);
  ::encode(replica_scrubmap, reply->get_data());

  // 将发送所需的版本与消息一起交给调用者。
  return ScrubMachineListener::MsgAndEpoch{reply, m_replica_min_epoch};
}

// 按准备消息时保留的版本向主端发送，发送路径不等待比较结果。
void PgScrubber::send_replica_map(const MsgAndEpoch& preprepared)
{
  m_pg->send_cluster_message(m_pg->get_primary().osd,
			     preprepared.m_msg,
			     preprepared.m_epoch,
			     false);
}

// 副本被写入抢占时也要回包，让主端能收完本轮响应。
void PgScrubber::send_preempted_replica()
{
  auto reply = make_message<MOSDRepScrubMap>(
    spg_t{m_pg->info.pgid.pgid, m_pg->get_primary().shard},
    m_replica_min_epoch,
    m_pg_whoami);

  // 标明本段不可比较，仍编码图以满足主端先解码的读取顺序。
  reply->preempted = true;
  ::encode(replica_scrubmap,
	   reply->get_data());	// skipping this crashes the scrubber
  // 按原请求最低版本发送抢占通知。
  m_pg->send_cluster_message(m_pg->get_primary().osd,
			     reply,
			     m_replica_min_epoch,
			     false);
}

/*
 *  - if the replica lets us know it was interrupted, we mark the chunk as
 * interrupted. The state-machine will react to that when all replica maps are
 * received.
 *  - when all maps are received, we signal the FSM with the GotReplicas event
 * (see scrub_send_replmaps_ready()). Note that due to the no-reentrancy
 * limitations of the FSM, we do not 'process' the event directly. Instead - it
 * is queued for the OSD to handle.
 */
// 主端接收副本图，按分片核销等待并在满足条件后异步唤醒。
void PgScrubber::map_from_replica(OpRequestRef op)
{
  auto m = op->get_req<MOSDRepScrubMap>();
  dout(15) << __func__ << " " << *m << dendl;

  // 上游已检查活动状态，这里再拒绝旧区间回包。
  if (should_drop_message(op)) {
    return;
  }

  // note: we check for active() before map_from_replica() is called. Thus, we
  // know m_be is initialized
  // 先按来源解码到后端，再检查是否在等待表中，二者顺序不可混淆。
  m_be->decode_received_map(m->from, *m);

  // 仅核销确实在等的分片，重复或未请求的回包不推进等待进度。
  auto [is_ok, err_txt] = m_maps_status.mark_arriving_map(m->from);
  // 异常来源到此返回，不处理其抢占标记或触发就绪通知。
  if (!is_ok) {
    // previously an unexpected map was triggering an assert. Now, as scrubs can
    // be aborted at any time, the chances of this happening have increased, and
    // aborting is not justified
    dout(1) << __func__ << err_txt << " from OSD " << m->from << dendl;
    // 此时解码已发生，返回只能阻止后续状态推进。
    return;
  }

  // 副本被抢占时尝试放弃整段，仍须等其余分片返回。
  if (m->preempted) {
    dout(10) << __func__ << " replica was preempted, setting flag" << dendl;
    preemption_data.do_preempt();
  }

  // 后续段可能沿用已置位的本地标记，提前排队的通知不能代替本段构图完成事件。
  // 进入 WaitReplicas 时会主动复查，收齐且关闭抢占时确认本段未让步才比较。
  if (m_maps_status.are_all_maps_available()) {
    dout(15) << __func__ << " all repl-maps available" << dendl;
    // 通过 OSD 队列通知状态机，避免在消息处理栈中直接启动比较。
    m_osds->queue_scrub_got_repl_maps(m_pg, m_pg->is_scrub_blocking_ops());
  }
}

/**
 * route incoming replica-reservations requests/responses to the
 * appropriate handler.
 * As the ReplicaReservations object is to be owned by the ScrubMachine, we
 * send the relevant messages to the ScrubMachine.
 */
// 把资源预约协议消息按方向交给主端或副本状态处理。
void PgScrubber::handle_scrub_reserve_msgs(OpRequestRef op)
{
  dout(10) << fmt::format("{}: {}", __func__, *op->get_req()) << dendl;
  op->mark_started();
  // 旧区间的授予和释放都不能作用于当前预约。
  if (should_drop_message(op)) {
    return;
  }
  auto m = op->get_req<MOSDScrubReserve>();
  switch (m->type) {
    // 主端向副本请求本机名额。
    case MOSDScrubReserve::REQUEST:
      m_fsm->process_event(ReplicaReserveReq{op, m->from});
      break;
    // 主端收到一个分片的授权，交给预约流程核实进度。
    case MOSDScrubReserve::GRANT:
      m_fsm->process_event(ReplicaGrant{op, m->from});
      break;
    // 副本拒绝由主端处理失败和后续重排。
    case MOSDScrubReserve::REJECT:
      m_fsm->process_event(ReplicaReject{op, m->from});
      break;
    // 主端要求副本交还此前申请的名额。
    case MOSDScrubReserve::RELEASE:
      m_fsm->process_event(ReplicaRelease{op, m->from});
      break;
  }
}

// 在扫描真正启动前就标记 PG 已被本轮工作占用。
void PgScrubber::set_queued_or_active()
{
  m_queued_or_active = true;
}

// 正常结束和中止都会解除占用，只有首次清除才通知快照清理路径。
void PgScrubber::clear_queued_or_active()
{
  // 重复清理不会再次唤醒快照清理状态机。
  if (m_queued_or_active) {
    m_queued_or_active = false;
    // and just in case snap trimming was blocked by the aborted scrub
    // 只有活动且干净的主 PG 仍有待清理快照时，才向清理状态机投递 ScrubComplete。
    m_pg->snap_trimmer_scrub_complete();
  }
}

// 同时覆盖尚在工作队列和已经活动的阶段。
bool PgScrubber::is_queued_or_active() const
{
  return m_queued_or_active;
}

// 对象阻塞超过宽限期后登记 PG 阻塞状态。
void PgScrubber::set_scrub_blocked(utime_t since)
{
  // 同一次阻塞只允许登记一次。
  ceph_assert(!m_scrub_job->blocked);
  // we are called from a time-triggered lambda,
  // thus - not under PG-lock
  // 此调用会再次请求 PG 锁，定时回调路径在进入状态机前也已请求该锁。
  PGRef pg = m_osds->osd->lookup_lock_pg(m_pg_id);
  ceph_assert(pg); // 'this' here should not exist if the PG was removed
  // 将本 PG 纳入 OSD 的阻塞记录。
  m_osds->get_scrub_services().mark_pg_scrub_blocked(m_pg_id);
  // 保存进入阻塞状态的时间，而非告警到达时刻。
  m_scrub_job->blocked_since = since;
  m_scrub_job->blocked = true;
  // 发布完成后释放本次查找取得的锁。
  m_pg->publish_stats_to_osd();
  pg->unlock();
}

// 与超时登记配对撤销阻塞记录。
void PgScrubber::clear_scrub_blocked()
{
  ceph_assert(m_scrub_job->blocked);
  // 先撤销 OSD 记录，再清除作业标志并发布状态。
  m_osds->get_scrub_services().clear_pg_scrub_blocked(m_pg_id);
  m_scrub_job->blocked = false;
  m_pg->publish_stats_to_osd();
}

// 将副本预约失败归为两种深度都可能遇到的资源问题。
void PgScrubber::flag_reservations_failure()
{
  dout(10) << __func__ << dendl;
  // delay the next invocation of the scrubber on this target. Note that
  // we use 'delay_both_targets_t::yes', as requeue_penalized() knows not to
  // penalize the sister target if its priority is higher.
  // 以当前时间计算退避，另一目标若更紧急仍可保留原计划。
  requeue_penalized(
      m_active_target->level(), delay_both_targets_t::yes,
      delay_cause_t::replicas, ceph_clock_now());
}

/*
 * note: only called for the Primary.
 */
// 主端整轮扫描结束后结算统计、安排必要的恢复并重建调度计划。
void PgScrubber::scrub_finish()
{
  dout(10) << __func__ << " before flags: " << m_flags << ". repair state: "
	   << (state_test(PG_STATE_REPAIR) ? "repair" : "no-repair")
	   << ". deep_scrub_on_error: " << m_flags.deep_scrub_on_error << dendl;

  // 持 PG 锁修改恢复状态与作业，要求本轮仍持有巡检占用。
  ceph_assert(m_pg->is_locked());
  ceph_assert(is_queued_or_active());

  // if the repair request comes from auto-repair and there is a large
  // number of objects known to be damaged, we cancel the auto-repair
  // 仅对受数量限制的自动修复检查阈值，按有权威来源的异常对象数判断。
  if (m_is_repair && m_flags.auto_repair &&
      ScrubJob::is_repairs_count_limited(m_active_target->urgency()) &&
      m_be->authoritative_peers_count() >
	  static_cast<int>(
	      m_pg->cct->_conf->osd_scrub_auto_repair_num_errors)) {

    dout(5) << fmt::format(
		   "{}: undoing the repair. Damaged objects count ({}) is "
		   "above configured limit ({})",
		   __func__, m_be->authoritative_peers_count(),
		   m_pg->cct->_conf->osd_scrub_auto_repair_num_errors)
	    << dendl;
    // 超限时撤销修复意图，仍保留巡检发现的错误。
    state_clear(PG_STATE_REPAIR);  // not expected to be set, anyway
    m_is_repair = false;
    update_op_mode_text();
  }

  // 在处理不一致对象前把最终修复决定同步给后端。
  m_be->update_repair_status(m_is_repair);

  // if the count of damaged objects found in shallow-scrubbing is not
  // too high - do a deep scrub to auto repair
  bool do_auto_scrub = false;
  // 浅巡检遇到可修复对象且数量未超限时，记下后续深巡检要求。
  if (m_flags.deep_scrub_on_error && m_be->authoritative_peers_count() &&
      m_be->authoritative_peers_count() <=
	static_cast<int>(m_pg->cct->_conf->osd_scrub_auto_repair_num_errors)) {
    ceph_assert(!m_is_deep);
    // 先用局部变量保存决定，稍后清理会重置本轮标志。
    do_auto_scrub = true;
    dout(10) << fmt::format("{}: will initiate a deep scrub to fix {} errors",
                            __func__,
                            m_be->authoritative_peers_count())
             << dendl;
  }

  // 消费本次遇错升级意图，防止下轮重复触发。
  m_flags.deep_scrub_on_error = false;

  // type-specific finish (can tally more errors)
  // 主日志实现核对 PG 统计，修复统计差异时也会增加 m_fixed_count。
  _scrub_finish();

  /// \todo fix the relevant scrub test so that we would not need the extra log
  /// line here (even if the following 'if' is false)

  // 有可用权威来源时汇总缺失与不一致对象，是否修复另行判断。
  if (m_be->authoritative_peers_count()) {

    auto err_msg = fmt::format("{} {} {} missing, {} inconsistent objects",
			       m_pg->info.pgid,
			       m_mode_desc,
			       m_be->m_missing.size(),
			       m_be->m_inconsistent.size());

    dout(2) << err_msg << dendl;
    m_osds->clog->error() << fmt::to_string(err_msg);
  }

  // note that the PG_STATE_REPAIR might have changed above
  // 有权威来源且允许修复时才将异常分片交给恢复路径。
  if (m_be->authoritative_peers_count() && m_is_repair) {

    // 在登记缺失前撤销干净状态，防止把待恢复 PG 视作完整。
    state_clear(PG_STATE_CLEAN);
    // we know we have a problem, so it's OK to set the user-visible flag
    // even if we only reached here via auto-repair
    // 此时自动修复也要对外显示为修复中。
    state_set(PG_STATE_REPAIR);
    update_op_mode_text();
    // 确认修复模式后才允许后端修改缺失记录。
    m_be->update_repair_status(true);
    // 按权威版本登记缺失并累加待恢复分片数，其中也可能包含主分片。
    m_fixed_count += m_be->scrub_process_inconsistent();
  }

  // 此标志表示修复需要后续恢复，单纯发现不可修复的错误不会置位。
  bool has_error = (m_be->authoritative_peers_count() > 0) && m_is_repair;

  {
    stringstream oss;
    oss << m_pg->info.pgid.pgid << " " << m_mode_desc << " ";
    int total_errors = m_shallow_errors + m_deep_errors;
    if (total_errors)
      oss << total_errors << " errors";
    else
      oss << "ok";
    if (!m_is_deep && m_pg->info.stats.stats.sum.num_deep_scrub_errors)
      oss << " ( " << m_pg->info.stats.stats.sum.num_deep_scrub_errors
	  << " remaining deep scrub error details lost)";
    if (m_is_repair)
      oss << ", " << m_fixed_count << " fixed";
    if (total_errors)
      m_osds->clog->error(oss);
    else
      m_osds->clog->debug(oss);
  }

  // Since we don't know which errors were fixed, we can only clear them
  // when every one has been fixed.
  // 只有修复模式才尝试抵扣错误并决定是否需要验证。
  if (m_is_repair) {
    dout(15) << fmt::format("{}: {} errors. {} errors fixed",
			    __func__,
			    m_shallow_errors + m_deep_errors,
			    m_fixed_count)
	     << dendl;
    // 修复数恰好抵消错误数时暂清计数，不能由此确认副本已经一致。
    if (m_fixed_count == m_shallow_errors + m_deep_errors) {

      ceph_assert(m_is_deep);
      // 两类计数一起清零，后续恢复复查仍可重新发现错误。
      m_shallow_errors = 0;
      m_deep_errors = 0;
      dout(20) << __func__ << " All may be fixed" << dendl;
    }

    // 即使账面错误为零，只要登记了缺失仍需在恢复后复查。
    if (has_error) {

      // Copies were marked missing, and a recovery will be initiated (below).
      // Arrange for a deep-scrub after the recovery, to get the updated error
      // counts - even if the counts above balanced: the balance is a
      // bookkeeping heuristic, and only a scrub can confirm the repair.
      // 把复查意图留给恢复完成通知，本轮退出时保留。
      m_after_repair_scrub_required = true;
      dout(20) << fmt::format(
		      "{}: setting for deep-scrub-after-repair ({} errors. {} "
		      "errors fixed)",
		      __func__, m_shallow_errors + m_deep_errors, m_fixed_count)
	       << dendl;

    // 没有可交给恢复的对象却仍有错误时标记修复失败。
    } else if (m_shallow_errors || m_deep_errors) {

      // We have errors but nothing can be fixed, so there is no repair
      // possible.
      state_set(PG_STATE_FAILED_REPAIR);
      dout(10) << __func__ << " " << (m_shallow_errors + m_deep_errors)
	       << " error(s) present with no repair possible" << dendl;
    }
  }

  // 在清理计数和后端前把本轮结果写入 PG 历史及统计。
  emit_scrub_result();

  // 有待修分片时异步请求配对状态机启动恢复。
  if (has_error) {
    // 事件使用当前图版本，排队返回不代表数据已经补齐。
    m_pg->queue_peering_event(PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(get_osdmap_epoch(),
				       get_osdmap_epoch(),
				       PeeringState::DoRecovery())));
  } else {
    // 不需要恢复时立即撤下修复模式，避免延续到下一轮。
    m_is_repair = false;
    state_clear(PG_STATE_REPAIR);
    update_op_mode_text();
  }

  // 清除本轮占用并发布退出状态，再丢弃活动目标快照。
  cleanup_on_finish();
  m_active_target.reset();
  // 需要升级的浅巡检在重建计划前先提升深目标。
  if (do_auto_scrub) {
    // 先写入深目标的修复意图，随后统一刷新队列。
    request_rescrubbing();
  }
  // determine the next scrub time
  // 重新按更新后的历史时间和紧急程度排队。
  update_scrub_job();

  // 仍为活动主端时才向其他成员分享最新 PG 信息。
  if (m_pg->is_active() && m_pg->is_primary()) {
    m_pg->recovery_state.share_pg_info();
  }
}

// 在恢复状态的统计更新回调中同步修改历史和错误汇总。
void
PgScrubber::emit_scrub_result()
{
  ObjectStore::Transaction t;
  // 让恢复状态把本轮统计改动纳入同一事务。
  m_pg->recovery_state.update_stats(
      [this](auto& history, auto& stats) {
        dout(10) << "m_pg->recovery_state.update_stats() errors:"
                 << m_shallow_errors << "/" << m_deep_errors << " deep? "
                 << m_is_deep << dendl;
        // 以结算时间和 PG 当前更新版本标记最近一次巡检。
        utime_t now = ceph_clock_now();
        // 普通历史记录所有深度的巡检，以便重新计算浅目标。
        history.last_scrub = m_pg->recovery_state.get_info().last_update;
        history.last_scrub_stamp = now;
        // 深巡检同时更新普通和深巡检历史。
        if (m_is_deep) {
          history.last_deep_scrub = m_pg->recovery_state.get_info().last_update;
          history.last_deep_scrub_stamp = now;
        }

        // 深巡检可替换两个层次的错误数和整轮 OMAP 统计。
        if (m_is_deep) {
          // 两类错误都已清零才刷新本次深巡检的无错时间。
          if ((m_shallow_errors == 0) && (m_deep_errors == 0)) {
            history.last_clean_scrub_stamp = now;
          }
          // 深巡检重新给出两类计数，不沿用此前统计。
          stats.stats.sum.num_shallow_scrub_errors = m_shallow_errors;
          stats.stats.sum.num_deep_scrub_errors = m_deep_errors;
          // 读取后端跨段累计的大对象数、字节数和键数。
          auto omap_stats = m_be->this_scrub_omapstats();
          stats.stats.sum.num_large_omap_objects = omap_stats.large_omap_objects;
          stats.stats.sum.num_omap_bytes = omap_stats.omap_bytes;
          stats.stats.sum.num_omap_keys = omap_stats.omap_keys;
          dout(19) << "scrub_finish shard " << m_pg_whoami
                   << " num_omap_bytes = " << stats.stats.sum.num_omap_bytes
                   << " num_omap_keys = " << stats.stats.sum.num_omap_keys
                   << dendl;
        } else {
          // 浅巡检仅覆盖浅层错误，保留上轮深巡检发现的问题。
          stats.stats.sum.num_shallow_scrub_errors = m_shallow_errors;
          // XXX: last_clean_scrub_stamp doesn't mean the pg is not inconsistent
          // because of deep-scrub errors
          // 即使仍有旧深层错误，本轮浅检无错也会刷新此时间。
          if (m_shallow_errors == 0) {
            history.last_clean_scrub_stamp = now;
          }
        }

        // 总错误数由保存后的两类计数求和，不能只看本轮浅检。
        stats.stats.sum.num_scrub_errors =
            stats.stats.sum.num_shallow_scrub_errors +
            stats.stats.sum.num_deep_scrub_errors;

        // 恢复后复查只消费一次验证标记。
        if (m_flags.check_repair) {
          // 清除检查标记避免后续普通巡检重复结算同一次复查。
          m_flags.check_repair = false;
          // PG 汇总中仍有巡检错误就设置修复失败状态。
          if (m_pg->info.stats.stats.sum.num_scrub_errors) {
            state_set(PG_STATE_FAILED_REPAIR);
            dout(10) << "scrub_finish "
                     << m_pg->info.stats.stats.sum.num_scrub_errors
                     << " error(s) still present after re-scrub" << dendl;
          }
        }
        // 返回真告知恢复状态本次统计有更新。
        return true;
      },
      &t);
  // 将历史和统计事务移入 PG 集合队列。
  int tr = m_osds->store->queue_transaction(m_pg->ch, std::move(t), nullptr);
  // 断言检查入队返回码，不等待存储提交回调。
  ceph_assert(tr == 0);
}


// 每次进入摘要等待状态或收到完成通知时判断能否继续。
void PgScrubber::on_digest_updates()
{
  dout(10) << __func__ << " #pending: " << num_digest_updates_pending << " "
	   << (m_end.is_max() ? " <last chunk>" : " <mid chunk>")
	   << (is_queued_or_active() ? "" : " ** not marked as scrubbing **")
	   << dendl;

  // 仍有摘要操作在途就等待，最后一个成功回调将计数减到零时再排队通知。
  if (num_digest_updates_pending > 0) {
    // do nothing for now. We will be called again when new updates arrive
    return;
  }

  // got all updates, and finished with this chunk. Any more?
  // 找不到对象上下文或对象名不符的修正也会扣减计数，归零只说明无需再等。
  if (m_end.is_max()) {
    // 末段只排入结束事件，WaitDigestUpdate 消费它时才调用 scrub_finish。
    m_osds->queue_scrub_is_finished(m_pg);
  } else {
    // go get a new chunk (via "requeue")
    // 进入全新分段时重置抢占预算和缩段比例。
    preemption_data.reset();
    // 若客户端还在等巡检，下一段工作可请求提级。
    m_osds->queue_scrub_next_chunk(m_pg, m_pg->is_scrub_blocking_ops());
  }
}

// 撤销人工强制要求时把适用的目标恢复到周期调度。
bool PgScrubber::downgrade_on_operator_abort(
    Scrub::SchedTarget& targ,
    utime_t scrub_clock_now)
{
  // 普通周期或内部恢复要求不因人工撤销而一并降级。
  if (targ.urgency() != urgency_t::operator_requested &&
      targ.urgency() != urgency_t::must_repair) {
    return false;  // no need to downgrade
  }

  // 同时撤销特殊紧急程度和原先的强制时间安排。
  targ.sched_info.urgency = urgency_t::periodic_regular;
  targ.sched_info.schedule.scheduled_at = scrub_clock_now;
  targ.sched_info.schedule.not_before = scrub_clock_now;
  dout(10)
      << fmt::format(
             "{}: removing operator-requested urgency from target. Updated: {}",
             __func__, targ)
      << dendl;
  // 返回真表示原强制计划不能再合并回去。
  return true;
}


/**
 * The scrub session was aborted. We are left with two sets of parameters
 * as to when the next scrub of this PG should take place, and what should
 * it be like. One set of parameters is the one that was used to start the
 * scrub, and that was 'frozen' by set_op_parameters(). It has its own
 * scheduling target, priority, not-before, etc'.
 * The other set is the updated state of the current scrub-job. It may
 * have had its priority, flags, or schedule modified in the meantime.
 * And - it does not (at least initially, i.e. immediately after
 * set_op_parameters()), have high priority.
 *
 * Updated functionality ('Tentacle', 2025): if the abort cause was an explicit
 * operator request - make sure we are not left with a high-priority
 * target (one that would immediately restart, against the operator wishes).
 */
// 中途退出时结合启动时的目标和运行期间更新的计划安排重试。
void PgScrubber::on_mid_scrub_abort(Scrub::delay_cause_t issue)
{
  // 作业已注销时不向本机队列重新添加目标。
  if (!m_scrub_job->is_registered()) {
    dout(5) << fmt::format(
		    "{}: PG not registered for scrubbing on this OSD. Won't "
		    "requeue!",
		    __func__)
	     << dendl;
    return;
  }

  dout(10) << fmt::format(
		  "{}: executing target: {}. Session flags: {} up-to-date job: "
		  "{}. Abort cause: {}",
		  __func__, *m_active_target, m_flags, *m_scrub_job, issue)
	   << dendl;

  // copy the aborted target
  // 先复制启动时的快照，再解除它与活动会话的关联。
  auto aborted_target = *m_active_target;
  m_active_target.reset();

  const auto scrub_clock_now = ceph_clock_now();
  // 找到同一深度的后续计划，合并前它必须处于队列外。
  auto& current_targ = m_scrub_job->get_target(aborted_target.level());
  ceph_assert(!current_targ.queued);

  // if the abort trigger was an explicit operator abort command, and the
  // aborted target had operator-initiated urgency:
  // - do not perform a 'merge' of the aborted target and the 'next'
  //   target in the scrub-job. Instead - just reinstate the 'next' target.
  //   (the aborted target has more than its urgency attribute wrong. The
  //   scheduled-at was also made irrelevant by the original operator
  //   command that initiated the aborted scrub).
  bool should_merge = true;
  // 人工中止若撤销了强制要求，就舍弃旧目标的特殊时间与优先级。
  if (issue == delay_cause_t::operator_abort) {
    // 已撤销的人工请求不能再通过合并把计划提前。
    should_merge = !downgrade_on_operator_abort(aborted_target, scrub_clock_now);
  }

  // 其他情况需要兼顾中止的工作和期间新增的需求。
  if (should_merge) {
    // the regular case. merge the aborted target with the current one
    auto& curr_sched = current_targ.sched_info.schedule;
    auto& abrt_sched = aborted_target.sched_info.schedule;

    // 紧急程度取较高值，避免降低任一方的优先级。
    current_targ.sched_info.urgency =
        std::max(current_targ.urgency(), aborted_target.urgency());
    // 计划时间与最早可执行时间各取较早值，再统一施加失败延迟。
    curr_sched.scheduled_at =
        std::min(curr_sched.scheduled_at, abrt_sched.scheduled_at);
    curr_sched.not_before =
        std::min(curr_sched.not_before, abrt_sched.not_before);
    dout(10) << fmt::format(
		    "{}: merged target (before delay): {}", __func__,
		    current_targ)
	     << dendl;
  } else {
    dout(10) << fmt::format(
                    "{}: aborted oper-urgency target discarded: {}",
                    __func__, current_targ)
             << dendl;
  }

  // affect a delay, as there was a failure mid-scrub
  // 按中止原因更新可重试时间，再将当前深度送回队列。
  m_scrub_job->delay_on_failure(current_targ.level(), issue, scrub_clock_now);
  m_osds->get_scrub_services().enqueue_target(current_targ);
  // 目标入队后同步本地记录，供后续更新判断是否先撤队。
  current_targ.queued = true;

  // our sister target is off the queue, too:
  // 另一个深度也可能在启动时被一并撤下。
  auto& sister = m_scrub_job->get_target(
      aborted_target.level() == scrub_level_t::deep ? scrub_level_t::shallow
						    : scrub_level_t::deep);
  // if 'operator-aborted' - that one should be downgraded, too (the scenario
  // we are trying to help the operator with: trying to recover from a set of
  // scrub requests issued by mistake).
  // 已恢复入队的目标不重复添加。
  if (!sister.queued) {
    // 人工中止也要检查另一深度是否遗留强制要求。
    if (issue == delay_cause_t::operator_abort) {
      downgrade_on_operator_abort(sister, scrub_clock_now);
    }
    // 将缺席的另一目标按其自身计划重新入队。
    m_osds->get_scrub_services().enqueue_target(sister);
    sister.queued = true;
  }
}


// 按失败影响范围延迟本目标，并酌情调整另一深度。
void PgScrubber::requeue_penalized(
    scrub_level_t s_or_d,
    delay_both_targets_t delay_both,
    Scrub::delay_cause_t cause,
    utime_t scrub_clock_now)
{
  // 注销意味着本机不再负责重试。
  if (!m_scrub_job->is_registered()) {
    dout(10) << fmt::format(
		    "{}: PG not registered for scrubbing on this OSD. Won't "
		    "requeue!",
		    __func__)
	     << dendl;
    return;
  }

  // 根据失败原因和同一时钟基准推迟目标的可执行时间。
  auto& trgt = m_scrub_job->delay_on_failure(s_or_d, cause, scrub_clock_now);
  // 本目标已经出队，只需重新插入一次并设置在队位。
  ceph_assert(!trgt.queued);
  m_osds->get_scrub_services().enqueue_target(trgt);
  trgt.queued = true;

  // 只有共享的阻碍条件才需要考虑另一深度。
  if (delay_both == delay_both_targets_t::yes) {
    const auto sister_level = (s_or_d == scrub_level_t::deep)
				  ? scrub_level_t::shallow
				  : scrub_level_t::deep;
    auto& trgt2 = m_scrub_job->get_target(sister_level);
    // do not delay if the other target has higher urgency
    // 另一目标更紧急时保留原定时间，不连带延迟。
    if (trgt2.urgency() > trgt.urgency()) {
      dout(10) << fmt::format(
		      "{}: not delaying the other target (urgency: {})",
		      __func__, trgt2.urgency())
	       << dendl;
      return;
    }
    // 队列中已有另一目标时先撤下，避免留下原时间的副本。
    if (trgt2.queued) {
      m_osds->get_scrub_services().dequeue_target(m_pg_id, sister_level);
      trgt2.queued = false;
    }
    // 按相同原因重新计算另一目标的延迟并恢复在队标记。
    m_scrub_job->delay_on_failure(sister_level, cause, scrub_clock_now);
    m_osds->get_scrub_services().enqueue_target(trgt2);
    trgt2.queued = true;
  }
}


// OSD 调度器选出候选后，在 PG 锁下复核是否可以启动。
Scrub::schedule_result_t PgScrubber::start_scrub_session(
    scrub_level_t s_or_d,
    Scrub::OSDRestrictions osd_restrictions,
    Scrub::ScrubPGPreconds pg_cond)
{
  // 按候选深度取回 PG 当前目标，此处使用 pg_cond 复核准入，不再读取 osd_restrictions。
  auto& trgt = m_scrub_job->get_target(s_or_d);
  dout(10) << fmt::format(
		  "{}: pg[{}] {} {} target: {}", __func__, m_pg_id,
		  (m_pg->is_active() ? "<active>" : "<not-active>"),
		  (m_pg->is_clean() ? "<clean>" : "<not-clean>"), trgt)
	   << dendl;
  // mark our target as not-in-queue. If any error is encountered - that
  // target must be requeued!
  // 调度器已经取走候选项，此处同步 PG 保存的在队状态。
  trgt.queued = false;

  // 已有巡检占用时不重复启动，现有会话收尾会重新安排计划。
  if (is_queued_or_active()) {
    dout(10) << __func__ << ": scrub already in progress" << dendl;
    // no need to requeue
    return schedule_result_t::target_specific_failure;
  }

  // a few checks. If failing - the 'not-before' is modified, and the target
  // is requeued.
  // 同一轮准入失败均以此时刻计算重试时间。
  auto clock_now = ceph_clock_now();

  // 已不再是活动主端时直接拒绝，不能在此替旧角色重新排队。
  if (!is_primary() || !m_pg->is_active()) {
    // the PG is not expected to be 'registered' in this state. And we should
    // not attempt to queue it.
    dout(10) << __func__ << ": cannot scrub (not an active primary)"
	     << dendl;
    return schedule_result_t::target_specific_failure;
  }

  // for all other failures - we must reinstate our entry in the Scrub Queue.
  // For some of the failures, we will also delay the 'other' target.
  // PG 尚未干净时两种深度都受影响，按 PG 状态退避。
  if (!m_pg->is_clean()) {
    dout(10) << fmt::format(
		    "{}: cannot scrub (not clean). Registered?{:c}", __func__,
		    m_scrub_job->is_registered() ? 'Y' : 'n')
	     << dendl;
    requeue_penalized(
	s_or_d, delay_both_targets_t::yes, delay_cause_t::pg_state, clock_now);
    return schedule_result_t::target_specific_failure;
  }

  // 快照清理正在执行或等待执行时均让巡检退让。
  if (state_test(PG_STATE_SNAPTRIM) || state_test(PG_STATE_SNAPTRIM_WAIT)) {
    // note that the trimmer checks scrub status when setting 'snaptrim_wait'
    // (on the transition from NotTrimming to Trimming/WaitReservation),
    // i.e. some time before setting 'snaptrim'.
    dout(10) << __func__ << ": cannot scrub while snap-trimming" << dendl;
    // 以快照清理为由重排，允许更紧急的另一目标保留优先权。
    requeue_penalized(
	s_or_d, delay_both_targets_t::yes, delay_cause_t::snap_trimming,
	clock_now);
    return schedule_result_t::target_specific_failure;
  }

  // is there a 'no-scrub' flag set for the initiated scrub level? note:
  // won't affect operator-initiated (and some other types of) scrubs.
  // 仅对遵守禁用标志的目标应用集群和池的限制。
  if (ScrubJob::observes_noscrub_flags(trgt.urgency())) {
    // 浅目标只看浅巡检许可。
    if (trgt.is_shallow()) {
      if (!pg_cond.allow_shallow) {
	// can't scrub at all
	dout(10) << __func__ << ": shallow not allowed" << dendl;
	// 禁止浅巡检只延迟当前目标，深目标仍可独立竞争。
	requeue_penalized(
	    s_or_d, delay_both_targets_t::no, delay_cause_t::flags, clock_now);
	return schedule_result_t::target_specific_failure;
      }
    // 深目标单独看深巡检许可，不受浅目标判断影响。
    } else if (!pg_cond.allow_deep) {
      // can't scrub at all
      dout(10) << __func__ << ": deep not allowed" << dendl;
      // 深巡检被禁用时也只重排对应深度。
      requeue_penalized(
	  s_or_d, delay_both_targets_t::no, delay_cause_t::flags, clock_now);
      return schedule_result_t::target_specific_failure;
    }
  }

  // try to reserve the local OSD resources. If failing: no harm. We will
  // be retried by the OSD later on.
  // 通过 PG 级检查后才申请本机名额，避免提前占用资源。
  if (!reserve_local(trgt)) {
    dout(10) << __func__ << ": failed to reserve locally" << dendl;
    // 本机资源紧张可同时影响两种目标。
    requeue_penalized(
	s_or_d, delay_both_targets_t::yes, delay_cause_t::local_resources,
	clock_now);
    // 返回 OSD 级失败，让调度器区分单个 PG 暂不可用的情形。
    return schedule_result_t::osd_wide_failure;
  }

  // can commit now to the specific scrub details, as nothing will
  // stop the scrub

  // An interrupted recovery repair could leave this set.
  // 清掉此前恢复中断可能遗留的修复位，再根据新目标重设。
  state_clear(PG_STATE_REPAIR);

  // 复制活动目标，后续清空调度目标不会抹去本轮策略。
  m_active_target = trgt;
  // 确定本轮标志和优先级，并声明已占用该 PG。
  set_op_parameters(pg_cond);
  // dequeue the PG's "other" target
  // 撤下另一深度的候选，避免同一 PG 并行启动两轮。
  m_osds->get_scrub_services().remove_from_osd_queue(m_pg_id);
  m_scrub_job->clear_both_targets_queued();

  // clear all special handling urgency/flags from the target that is
  // executing now.
  // 原目标恢复默认值，运行期间的新请求可独立记录。
  trgt.reset();

  // using the OSD queue, as to not execute the scrub code as part of the tick.
  dout(10) << __func__ << ": queueing" << dendl;
  // 将启动交给 OSD 工作队列，调度线程不直接执行扫描。
  m_osds->queue_for_scrub(m_pg, Scrub::scrub_prio_t::low_priority);
  // 成功只表示启动项已入队，后续按紧急程度决定是否预约副本，再进入扫描。
  return schedule_result_t::scrub_initiated;
}


///\todo modify the fields dumped here to match the new scrub-job structure
void PgScrubber::dump_scrubber(ceph::Formatter* f) const
{
  Formatter::ObjectSection scrubber_section{*f, "scrubber"sv};

  if (m_active_target) {
    f->dump_bool("active", true);
    dump_active_scrubber(f);
  } else {
    f->dump_bool("active", false);
    const auto now_is = ceph_clock_now();
    const auto& earliest = m_scrub_job->earliest_target(now_is);
    f->dump_bool("must_scrub", earliest.is_high_priority());
    f->dump_bool(
        "must_deep_scrub", m_scrub_job->deep_target.is_high_priority());
    // the following data item is deprecated. Will be replaced by a set
    // of reported attributes that match the updated scrub-job state.
    f->dump_bool("must_repair", earliest.urgency() == urgency_t::must_repair);
    f->dump_named_fmt(
        "sched_time", "{}", earliest.sched_info.schedule.not_before);
    auto sched_state = m_scrub_job->scheduling_state(now_is);
    f->dump_string("schedule", sched_state);
    f->dump_named_fmt("urgency", "{}", earliest.urgency());
  }

  if (m_publish_sessions) {
    // this is a test-only feature. It is not expected to be used in production.
    // The 'test_sequence' is an ever-increasing number used by tests.
    f->dump_int("test_sequence", m_sessions_counter);
  }

  // always (also) dump the two targets (as some tests expect their specific
  // format)
  const auto query_time = ceph_clock_now();
  {
    Formatter::ObjectSection shallow_section{*f, "shallow-target"sv};
    m_scrub_job->shallow_target.queued_element().dump(*f);
    f->dump_bool(
        "eligible",
        m_scrub_job->shallow_target.queued_element().schedule.not_before <=
            query_time);
    f->dump_bool("queued", m_scrub_job->shallow_target.queued);
    f->dump_bool(
        "active",
        (m_active_target && m_active_target->is_shallow()) ? true : false);
  }
  {
    Formatter::ObjectSection deep_section{*f, "deep-target"sv};
    m_scrub_job->deep_target.queued_element().dump(*f);
    f->dump_bool(
        "eligible",
        m_scrub_job->deep_target.queued_element().schedule.not_before <=
            query_time);
    f->dump_bool("queued", m_scrub_job->deep_target.queued);
    f->dump_bool(
        "active",
        (m_active_target && m_active_target->is_deep()) ? true : false);
  }
}


void PgScrubber::dump_active_scrubber(ceph::Formatter* f) const
{
  f->dump_named_fmt("epoch_start", "{}", m_interval_start);
  f->dump_named_fmt("start", "{}", m_start);
  f->dump_named_fmt("end", "{}", m_end);
  f->dump_named_fmt("max_end", "{}", m_max_end);
  f->dump_named_fmt("subset_last_update", "{}", m_subset_last_update);
  f->dump_bool("deep", m_active_target->is_deep());

  // dump the scrub-type flags
  f->dump_bool("req_scrub", m_active_target->is_high_priority());
  f->dump_bool("auto_repair", m_flags.auto_repair);
  f->dump_bool("check_repair", m_flags.check_repair);
  f->dump_bool("deep_scrub_on_error", m_flags.deep_scrub_on_error);
  f->dump_unsigned("priority", m_flags.priority);

  f->dump_int("shallow_errors", m_shallow_errors);
  f->dump_int("deep_errors", m_deep_errors);
  f->dump_int("fixed", m_fixed_count);
  f->with_array_section(
      "waiting_on_whom"sv, m_maps_status.get_awaited(),
      [](Formatter& f, const pg_shard_t& sh) {
        f.dump_named_fmt("shard", "{}", sh);
      });

  if (m_scrub_job->blocked) {
    f->dump_string("schedule", "blocked");
  } else {
    f->dump_string("schedule", "scrubbing");
  }
  const auto maybe_register = m_fsm->get_reservation_status();
  if (maybe_register && maybe_register->m_num_to_reserve != 0) {
    f->dump_bool("is_reserving_replicas", true);
    f->dump_int("osd_to_respond", maybe_register->m_osd_to_respond);
    f->dump_int("duration_seconds", maybe_register->m_duration_seconds);
    f->dump_int(
        "requested_in_order", maybe_register->m_ordinal_of_requested_replica);
    f->dump_int("num_to_reserve", maybe_register->m_num_to_reserve);
  } else {
    f->dump_bool("is_reserving_replicas", false);
  }
  f->dump_named_fmt("urgency", "{}", m_active_target->urgency());
}

pg_scrubbing_status_t PgScrubber::get_schedule() const
{
  if (!m_scrub_job) {
    return pg_scrubbing_status_t{};
  }

  dout(25) << fmt::format(
		  "{}: active:{} blocked:{}", __func__, m_active,
		  m_scrub_job->blocked)
	   << dendl;

  auto now_is = ceph_clock_now();

  if (m_active) {
    // report current scrub info, including updated duration

    if (m_scrub_job->blocked) {
      // a bug. An object is held locked.
      int32_t blocked_for =
	  (utime_t{now_is} - m_scrub_job->blocked_since).sec();
      return pg_scrubbing_status_t{
	  utime_t{},
	  blocked_for,
	  pg_scrub_sched_status_t::blocked,
	  true,	 // active
	  (m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow),
	  (m_active_target->urgency() == urgency_t::periodic_regular)};

    } else {
      int32_t dur_seconds =
	  ceil<seconds>(m_fsm->get_time_scrubbing()).count();
      return pg_scrubbing_status_t{
	  utime_t{},
	  dur_seconds,
	  pg_scrub_sched_status_t::active,
	  true,	 // active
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

  // in session, but still reserving replicas?
  const auto maybe_register = m_fsm->get_reservation_status();
  if (maybe_register) {
    // note that if we are here, we are scrubbing (even though
    // m_active is false). The 'maybe_register' attests to being in
    // ReservingReplicas state, and m_active wasn't set yet.
    dout(20) << fmt::format(
		    "{}:maybe_register: osd:{} {}s ({} of {})", __func__,
		    maybe_register->m_osd_to_respond,
		    maybe_register->m_duration_seconds,
		    maybe_register->m_ordinal_of_requested_replica,
		    maybe_register->m_num_to_reserve)
	     << dendl;
    return pg_scrubbing_status_t{
	utime_t{},
	maybe_register->m_duration_seconds,
	pg_scrub_sched_status_t::active,
	true,  // active
	(m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow),
	(m_active_target->urgency() == urgency_t::periodic_regular),
	maybe_register->m_osd_to_respond,
	maybe_register->m_ordinal_of_requested_replica,
	maybe_register->m_num_to_reserve};
  }

  const auto first_ready = m_scrub_job->earliest_eligible(now_is);
  // eligible for scrubbing, but not yet selected to be scrubbed?
  // (not taking 'no-*scrub' flags into account here.)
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
  const auto targ = m_scrub_job->earliest_target();
  return pg_scrubbing_status_t{
      targ.sched_info.schedule.not_before,
      0,
      pg_scrub_sched_status_t::scheduled,
      false,
      (targ.is_deep() ? scrub_level_t::deep : scrub_level_t::shallow),
      !targ.is_high_priority()};
}


void PgScrubber::handle_query_state(ceph::Formatter* f)
{
  dout(15) << __func__ << dendl;

  Formatter::ObjectSection scrub_section{*f, "scrub"sv};
  f->dump_named_fmt("scrubber.epoch_start", "{}", m_interval_start);
  f->dump_bool("scrubber.active", m_active);
  f->dump_named_fmt("scrubber.start", "{}", m_start);
  f->dump_named_fmt("scrubber.end", "{}", m_end);
  f->dump_named_fmt("scrubber.max_end", "{}", m_max_end);
  f->dump_named_fmt("scrubber.subset_last_update", "{}", m_subset_last_update);
  f->dump_bool("scrubber.deep", m_is_deep);
  f->with_array_section(
      "waiting_on_whom"sv, m_maps_status.get_awaited(),
      [](Formatter& f, const pg_shard_t& sh) {
        f.dump_named_fmt("shard", "{}", sh);
      });
  f->dump_string("comment", "DEPRECATED - may be removed in the next release");
}

// 销毁前先按区间变化退出状态机，再释放调度作业。
PgScrubber::~PgScrubber()
{
  // 退出动作仍可能访问作业，因此不能提前销毁它。
  m_fsm->process_event(IntervalChanged{});
  m_scrub_job.reset();
}

// 绑定所属 PG、本机服务及分片身份，初始化动态配置缓存。
PgScrubber::PgScrubber(PG* pg)
    : m_pg{pg}
    , m_pg_id{pg->pg_id}
    , m_osds{m_pg->osd}
    , m_pg_whoami{pg->pg_whoami}
    , osd_scrub_chunk_max{m_osds->cct->_conf, "osd_scrub_chunk_max"}
    , osd_shallow_scrub_chunk_max{m_osds->cct->_conf,
				  "osd_shallow_scrub_chunk_max"}
    , osd_scrub_chunk_min{m_osds->cct->_conf, "osd_scrub_chunk_min"}
    , osd_shallow_scrub_chunk_min{m_osds->cct->_conf,
				  "osd_shallow_scrub_chunk_min"}
    , osd_stats_update_period_scrubbing{
	m_osds->cct->_conf, "osd_stats_update_period_scrubbing"}
    , osd_stats_update_period_not_scrubbing{
	m_osds->cct->_conf, "osd_stats_update_period_not_scrubbing"}
    , preemption_data{pg}
{
  // 由本对象充当状态机监听者，把状态动作接回 PG。
  m_fsm = std::make_unique<ScrubMachine>(m_pg, this);
  // 状态机先进入初始状态，后续由 PG 激活事件确定角色。
  m_fsm->initiate();
  // 建立本地作业，注册入队要等主端调度路径。
  m_scrub_job.emplace(m_osds->cct, m_pg->pg_id, m_osds->get_nodeid());
}

// 将状态机计得的毫秒时长写入 PG 的两种统计口径。
void PgScrubber::set_scrub_duration(std::chrono::milliseconds duration)
{
  dout(20) << fmt::format("{}: to {}", __func__, duration) << dendl;
  double dur_ms = double(duration.count());
  // 通过恢复状态更新，秒数字段向上取整，毫秒字段保留原值。
  m_pg->recovery_state.update_stats([=](auto& history, auto& stats) {
    stats.last_scrub_duration = ceill(dur_ms / 1000.0);
    stats.scrub_duration = dur_ms;
    return true;
  });
}

PerfCounters* PgScrubber::get_osd_perf_counters() const
{
  return m_osds->logger;
}

// 按池类型选择后端扫描及写入冲突所用的计数器索引。
const Scrub::ScrubCounterSet& PgScrubber::get_unlabeled_counters() const
{
  return m_pg->pool.info.is_replicated() ? io_counters_replicated
					 : io_counters_ec;
}

// 以池类型和本轮深度共同定位分段统计。
PerfCounters* PgScrubber::get_labeled_counters() const
{
  return m_osds->get_scrub_services().get_perf_counters(
      (m_pg->pool.info.is_replicated() ? pg_pool_t::TYPE_REPLICATED
                                       : pg_pool_t::TYPE_ERASURE),
      (m_is_deep ? scrub_level_t::deep : scrub_level_t::shallow));
}

// 正常结束时先释放会话占用再发布 PG 统计。
void PgScrubber::cleanup_on_finish()
{
  dout(10) << __func__ << dendl;
  // 统一清理供成功与中止路径共用的状态。
  clear_pgscrub_state();

  // PG state flags changed:
  m_pg->publish_stats_to_osd();
}

/*
 * note: does not access the state-machine
 */
// 主端在 PG 锁内清除巡检位、归还资源并唤醒等待操作。
void PgScrubber::clear_pgscrub_state()
{
  dout(10) << __func__ << dendl;
  // PG 状态和等待队列必须与新写入及调度检查串行修改。
  ceph_assert(m_pg->is_locked());

  // 此处只清巡检及深度位，修复状态可能还要延续到恢复阶段。
  state_clear(PG_STATE_SCRUBBING);
  state_clear(PG_STATE_DEEP_SCRUB);

  // 销毁资源凭据以归还本机并发名额。
  m_local_osd_resource.reset();
  // 让被巡检挡住的操作回到 PG 队列，而非直接完成请求。
  requeue_waiting();

  // 重置主副本共用进度后清掉主端本轮策略。
  reset_internal_state();
  m_flags = scrub_flags_t{};

  // type-specific state clear
  // 交由具体实现丢弃本轮累计的对象统计。
  _scrub_clear_state();
}

// 副本处理结束或角色退出时撤销预先设置的扫描状态。
void PgScrubber::replica_handling_done()
{
  dout(10) << __func__ << dendl;

  state_clear(PG_STATE_SCRUBBING);
  state_clear(PG_STATE_DEEP_SCRUB);

  // 即使启动项尚未执行，接收请求时写入的范围也必须清除。
  reset_internal_state();
}

// 按当前时间与目标是否服从延长休眠策略计算段间等待毫秒数。
std::chrono::milliseconds PgScrubber::get_scrub_sleep_time() const
{
  return m_osds->get_scrub_services().scrub_sleep_time(
      ceph_clock_now(),
      ScrubJob::observes_extended_sleep(m_active_target->urgency()));
}

// 将主端续扫按状态机指定的优先级交回 OSD 队列。
void PgScrubber::queue_for_scrub_resched(Scrub::scrub_prio_t prio)
{
  m_osds->queue_for_scrub_resched(m_pg, prio);
}

/*
 * note: performs run_callbacks()
 * note: reservations-related variables are not reset here
 */
// 丢弃本轮扫描现场，确保下一轮不继承旧边界、等待项或错误数。
void PgScrubber::reset_internal_state()
{
  dout(10) << __func__ << dendl;

  // 清除抢占结果，并重置本地就绪标记与远端等待表。
  preemption_data.reset();
  m_maps_status.reset();

  // 同时清空实际阻塞范围、历史最远端点和对象版本门槛。
  m_start = hobject_t{};
  m_end = hobject_t{};
  m_max_end = hobject_t{};
  m_subset_last_update = eversion_t{};
  // 两类错误和修复计数都只在一轮内累计。
  m_shallow_errors = 0;
  m_deep_errors = 0;
  m_fixed_count = 0;

  // 即使中途退出也要释放已登记的等待回调。
  run_callbacks();

  // 废弃未完成的摘要计数及主副本扫描游标。
  num_digest_updates_pending = 0;
  m_primary_scrubmap_pos.reset();
  // 副本图直接保存在巡检器内，需独立清空。
  replica_scrubmap = ScrubMap{};
  replica_scrubmap_pos.reset();

  // 先让迟到的活动事件失效，再解除对快照清理的占用。
  m_active = false;
  clear_queued_or_active();
  ++m_sessions_counter;
  // 最后销毁持有本轮分片图及权威对象记录的后端。
  m_be.reset();
}

// 判断副本工作项是否仍能使用当前请求的扫描现场。
bool PgScrubber::is_token_current(Scrub::act_token_t received_token)
{
  // 零令牌跳过匹配，非零令牌必须等于最新请求的令牌。
  if (received_token == 0 || received_token == m_current_token) {
    return true;
  }
  dout(5) << fmt::format("{}: obsolete token {} does not match current ({})",
                  __func__, received_token, m_current_token)
           << dendl;
  // 丢弃已被后续请求取代的工作项。
  return false;
}

// 读取所属 PG 当前采用的图，供区间检查和消息发送使用。
const OSDMapRef& PgScrubber::get_osdmap() const
{
  return m_pg->get_osdmap();
}

LoggerSinkSet& PgScrubber::get_logger() const { return *m_osds->clog.get(); }

ostream& operator<<(ostream& out, const PgScrubber& scrubber)
{
  return out << scrubber.m_flags;
}

std::ostream& PgScrubber::gen_prefix(std::ostream& out) const
{
  if (m_pg) {
    return m_pg->gen_prefix(out) << "scrubber<" << m_fsm_state_name << ">: ";
  } else {
    return out << " scrubber [" << m_pg_id << "]: ";
  }
}

void PgScrubber::log_cluster_warning(const std::string& warning) const
{
  m_osds->clog->do_log(CLOG_WARN, warning);
}


ostream& PgScrubber::show_concise(ostream& out) const
{
  /*
  * 'show_concise()' is only used when calling operator<< thru the ScrubPgIF,
  * i.e. only by the PG when creating a standard log entry.
  *
  * desired outcome (only relevant for Primaries):
  *
  * if scrubbing:
  *   (urgency,flags)
  *   or (if blocked)
  *   (*blocked*,urgency,flags)
  *
  * if not scrubbing:
  *   either nothing (if only periodic scrubs are scheduled)
  *   or [next-scrub: effective-lvl, urgency]
  */
  if (!is_primary()) {
    return out;
  }

  if (m_active) {
    const auto flags_txt = fmt::format("{}", m_flags);
    const std::string sep = (flags_txt.empty() ? "" : ",");
    if (m_active_target) {
      return out << fmt::format(
		 "({}{}{}{})", (m_scrub_job->blocked ? "*blocked*," : ""),
		 m_active_target->urgency(), sep, flags_txt);
    } else {
      // only expected in a couple of messages during scrub termination
      return out << fmt::format(
		 "(teardown{}{}{})", (m_scrub_job->blocked ? "-*blocked*" : ""),
		 sep, flags_txt);
    }
  }

  // not actively scrubbing now. Show some info about the next scrub
  const auto now_is = ceph_clock_now();
  const auto& next_scrub = m_scrub_job->earliest_target(now_is);
  if (!next_scrub.is_high_priority()) {
    // no interesting flags to report
    return out;
  }
  return out << fmt::format(
	     "[next-scrub:{},{:10.10}]", (next_scrub.is_deep() ? "dp" : "sh"),
	     next_scrub.urgency());
}

int PgScrubber::asok_debug(std::string_view cmd,
			   std::string param,
			   Formatter* f,
			   stringstream& ss)
{
  dout(10) << __func__ << " cmd: " << cmd << " param: " << param << dendl;

  if (cmd == "block") {
    // 'm_debug_blockrange' causes the next 'select_range' to report a blocked
    // object
    m_debug_blockrange = 10;  // >1, so that will trigger fast state reports

  } else if (cmd == "unblock") {
    // send an 'unblock' event, as if a blocked range was freed
    m_debug_blockrange = 0;
    m_fsm->process_event(Unblocked{});

  } else if ((cmd == "set") || (cmd == "unset")) {

    if (param == "sessions") {
      // set/reset the inclusion of the scrub sessions counter in 'query' output
      m_publish_sessions = (cmd == "set");

    } else if (param == "block") {
      if (cmd == "set") {
	// set a flag that will cause the next 'select_range' to report a
	// blocked object
	m_debug_blockrange = 10;  // >1, so that will trigger fast state reports
      } else {
	// send an 'unblock' event, as if a blocked range was freed
	m_debug_blockrange = 0;
	m_fsm->process_event(Unblocked{});
      }
    }
  }

  return 0;
}

/*
 * Note: under PG lock
 */
// 按活动状态限制向 OSD 发布巡检统计的频率。
void PgScrubber::update_scrub_stats(ceph::coarse_real_clock::time_point now_is)
{
  using clock = ceph::coarse_real_clock;
  using namespace std::chrono;

  // 活动期配置以秒计，零会关闭本函数的全部周期发布。
  const seconds period_active = seconds(*osd_stats_update_period_scrubbing);
  if (!period_active.count()) {
    // a way for the operator to disable these stats updates
    return;
  }
  // 空闲期按 PG 种子增加零到二十九秒偏移，分散发布时间。
  const seconds period_inactive = seconds(
      *osd_stats_update_period_not_scrubbing +
      m_pg_id.pgid.m_seed % 30);

  // determine the required update period, based on our current state
  auto period{period_inactive};
  // 只有进入活动阶段后才切换到活动期频率。
  if (m_active) {
    period = m_debug_blockrange ? 2s : period_active;
  }

  /// \todo use the date library (either the one included in Arrow or directly)
  /// to get the formatting of the time_points.
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 25>()) {
    // will only create the debug strings if required
    std::time_t time = clock::to_time_t(m_last_stat_upd);
    std::tm tm_local;
    if (!localtime_r(&time, &tm_local)) {
      throw fmt::format_error("time_t value out of range");
    }
    dout(20) << fmt::format("{}: period: {}/{}-> {} last:{:%FT%T}",
			    __func__,
			    period_active,
			    period_inactive,
			    period,
			    tm_local)
	     << dendl;
  }

  // 距上次更新严格超过当前周期才发布，并记录本次检查时间。
  if (now_is - m_last_stat_upd > period) {
    m_pg->publish_stats_to_osd();
    m_last_stat_upd = now_is;
  }
}


// ///////////////////// preemption_data_t //////////////////////////////////

// 从 PG 配置取得每段可被抢占的初始次数。
PgScrubber::preemption_data_t::preemption_data_t(PG* pg) :
  osd_scrub_max_preemptions{pg->cct->_conf, "osd_scrub_max_preemptions"}
{
  m_left = *osd_scrub_max_preemptions;
}

// 开始新段或退出会话时整体恢复抢占参数。
void PgScrubber::preemption_data_t::reset()
{
  // 与调整预算和关闭抢占共用锁，避免只重置其中一部分。
  std::lock_guard<ceph::mutex> lk{m_preemption_lock};

  // 先关闭许可并清除上次结果，下一次选段再决定能否抢占。
  m_preemptable = false;
  m_preempted = false;
  // 重新读取次数上限，除数恢复为一表示不缩段。
  m_left = *osd_scrub_max_preemptions;
  m_size_divisor = 1;
}

namespace Scrub {

// ///////////////////// MapsCollectionStatus ////////////////////////////////

// 用回包的完整分片身份核销一条请求。
auto MapsCollectionStatus::mark_arriving_map(pg_shard_t from)
  -> std::tuple<bool, std::string_view>
{
  // 在尚未答复的分片中查找发送方。
  auto fe =
    std::find(m_maps_awaited_for.begin(), m_maps_awaited_for.end(), from);
  // 仅命中时删除对应项，其他分片的等待不受影响。
  if (fe != m_maps_awaited_for.end()) {
    // we are indeed waiting for a map from this replica
    m_maps_awaited_for.erase(fe);
    return std::tuple{true, ""sv};
  } else {
    // 未请求或已经核销的来源返回失败，交由主端停止处理。
    return std::tuple{false, " unsolicited scrub-map"sv};
  }
}

// 会话清理时同时清空等待列表并撤销本地就绪标记。
void MapsCollectionStatus::reset()
{
  *this = MapsCollectionStatus{};
}

std::string MapsCollectionStatus::dump() const
{
  std::string all;
  for (const auto& rp : m_maps_awaited_for) {
    all.append(rp.get_osd() + " "s);
  }
  return all;
}

ostream& operator<<(ostream& out, const MapsCollectionStatus& sf)
{
  out << " [ ";
  for (const auto& rp : sf.m_maps_awaited_for) {
    out << rp.get_osd() << " ";
  }
  if (!sf.m_local_map_ready) {
    out << " local ";
  }
  return out << " ] ";
}

}  // namespace Scrub
