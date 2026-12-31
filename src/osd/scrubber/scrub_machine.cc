// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "scrub_machine.h"

#include <chrono>
#include <typeinfo>

#include <boost/core/demangle.hpp>

#include "osd/OSD.h"
#include "osd/OpRequest.h"

#include "ScrubStore.h"
#include "common/ceph_time_fmt.h"
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << " scrubberFSM "

using namespace std::chrono;
using namespace std::chrono_literals;

#define DECLARE_LOCALS                                           \
  auto& machine = context<ScrubMachine>();			 \
  std::ignore = machine;					 \
  ScrubMachineListener* scrbr = machine.m_scrbr;		 \
  std::ignore = scrbr;                                           \
  auto pg_id = machine.m_pg_id;					 \
  std::ignore = pg_id;

NamedSimply::NamedSimply(ScrubMachineListener* scrubber, const char* name)
{
  scrubber->set_state_name(name);
}

namespace Scrub {

// --------- trace/debug auxiliaries -------------------------------

void on_event_creation(std::string_view nm)
{
  dout(20) << " event: --vvvv---- " << nm << dendl;
}

void on_event_discard(std::string_view nm)
{
  dout(20) << " event: --^^^^---- " << nm << dendl;
}

// 重设会话区间前检查旧会话已完全退出，预留阶段也算在内。
void ScrubMachine::assert_not_in_session() const
{
  ceph_assert(!state_cast<const Session*>());
}

// 只有正在申请副本资源的子状态可被预留专用中止事件打断。
bool ScrubMachine::is_reserving() const
{
  return state_cast<const ReservingReplicas*>();
}

// 区分已激活并等待调度的主端和还未确定角色的 PG。
bool ScrubMachine::is_primary_idle() const
{
  return state_cast<const PrimaryIdle*>();
}

// 为应用进度通知判断当前主端是否正在等待本块版本。
bool ScrubMachine::is_accepting_updates() const
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 副本使用独立的推送通知路径，不能在此查询主端状态。
  ceph_assert(scrbr->is_primary());

  // 仅等待更新的阶段需要由写入应用事件唤醒。
  return state_cast<const WaitLastUpdate*>();
}

// for the rest of the code in this file - we know what PG we are dealing with:
#undef dout_prefix
#define dout_prefix _prefix(_dout, this->context<ScrubMachine>())

template <class T>
static ostream& _prefix(std::ostream* _dout, T& t)
{
  return t.gen_prefix(*_dout);
}

std::ostream& ScrubMachine::gen_prefix(std::ostream& out) const
{
  return m_scrbr->gen_prefix(out) << "FSM: ";
}

// 计算从会话进入预留阶段起经过的时长。
ceph::timespan ScrubMachine::get_time_scrubbing() const
{
  // 未启动或成功路径已清除起点时返回零时长。
  if (!m_session_started_at) {
    dout(30) << fmt::format("{}: no session_start time", __func__) << dendl;
    return ceph::timespan{};
  }

  // 保留时钟原始精度，调用方按需要换算秒或毫秒。
  const auto dur = ScrubClock::now() - *m_session_started_at;
  dout(20) << fmt::format(
		    "{}: session_started_at: {} duration:{}ms", __func__,
		    *m_session_started_at,
		    ceil<milliseconds>(dur).count())
	     << dendl;
  return dur;
}

// 只有预留阶段才向调用方暴露当前请求进度。
std::optional<pg_scrubbing_status_t> ScrubMachine::get_reservation_status()
    const
{
  const auto resv_state = state_cast<const ReservingReplicas*>();
  // 扫描阶段仍持有预留对象，但此时不再报告申请进度。
  if (!resv_state) {
    return std::nullopt;
  }
  const auto session = state_cast<const Session*>();
  dout(30) << fmt::format(
		  "{}: we are reserving {:p}-{:p}", __func__, (void*)session,
		  (void*)resv_state)
	   << dendl;
  // 缺少外层会话或尚未构造预留管理器时没有可查询的请求。
  if (!session || !session->m_reservations) {
    dout(20) << fmt::format("{}: no reservations data", __func__) << dendl;
    return std::nullopt;
  }
  // 从会话持有的管理器提取发送进度。
  return session->get_reservation_status();
}

// ////////////// the actual actions

// ----------------------- NotActive -----------------------------------------

// 初始状态或区间结束后，撤销旧角色留下的巡检占用。
NotActive::NotActive(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "NotActive")
{
  dout(10) << "-- state -->> NotActive" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 若原来确有占用，清标记还会通知等待巡检结束的快照清理器。
  scrbr->clear_queued_or_active();
}


// ----------------------- PrimaryActive --------------------------------

// 主 PG 激活后先登记调度作业，等待工作项再开启会话。
PrimaryActive::PrimaryActive(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "PrimaryActive")
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "-- state -->> PrimaryActive" << dendl;
  // insert this PG into the OSD scrub queue. Calculate initial schedule
  // 注册后按 PG 历史及有效配置计算深浅计划并入队。
  scrbr->schedule_scrub_with_osd();
}

// 退出主角色时也要覆盖工作已排队但会话还未创建的窗口。
PrimaryActive::~PrimaryActive()
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // we may have set some PG state flags without reaching Session.
  // And we may be holding a 'local resource'.
  // 持 PG 锁清理状态位、归还本机配额并重新排队等待写入。
  scrbr->clear_pgscrub_state();
  // 撤下本 PG 的调度项，避免失去主角色后继续发起巡检。
  scrbr->rm_from_osd_scrubbing();
}


// ---------------- PrimaryActive/PrimaryIdle ---------------------------

// 主端在两次会话之间停留于此，等待新的启动事件。
PrimaryIdle::PrimaryIdle(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "PrimaryActive/PrimaryIdle")
{
  dout(10) << "-- state -->> PrimaryActive/PrimaryIdle" << dendl;
}

// 调度工作项已通过区间检查，此时才开始一次主端会话。
sc::result PrimaryIdle::react(const StartScrub&)
{
  dout(10) << "PrimaryIdle::react(const StartScrub&)" << dendl;
  DECLARE_LOCALS;
  // 在进入会话前保存当前区间起点并核对深巡检标志。
  scrbr->reset_epoch();
  // 先进入外层会话，再由预留子状态判断是否需要副本授权。
  return transit<ReservingReplicas>();
}

// 空闲时收到复位也可能已有启动工作排队。
void PrimaryIdle::clear_state(const FullReset&) {
  dout(10) << "PrimaryIdle::react(const FullReset&): clearing state flags"
           << dendl;
  DECLARE_LOCALS;
  // 没有会话析构可代劳，直接清理预设状态和本地资源。
  scrbr->clear_pgscrub_state();
}

// ----------------------- Session -----------------------------------------

// 把预留等待和所有分块扫描计入同一次会话。
Session::Session(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "PrimaryActive/Session")
{
  dout(10) << "-- state -->> PrimaryActive/Session" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // 计时从申请远端资源之前开始，成功收尾还会用它判断退出原因。
  machine.m_session_started_at = ScrubClock::now();

  // 缓存本轮带标签指标、本机计数器及相应下标，供各子状态共用。
  m_perf_set = scrbr->get_labeled_counters();
  m_osd_counters = scrbr->get_osd_perf_counters();
  m_counters_idx = &scrbr->get_unlabeled_counters();
  // 此处只累计启动尝试，真正进入扫描另有计数。
  m_osd_counters->inc(m_counters_idx->started_cnt);
}

// 成功、拒绝和中止都会从这里释放会话持有的资源。
Session::~Session()
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 销毁预留管理器，向仍在释放范围内的副本发送释放请求。
  m_reservations.reset();
  // 清除本轮计时，避免下一轮沿用旧起点。
  machine.m_session_started_at.reset();

  // note the interaction between clearing the 'queued' flag and two
  // other states: the snap-mapper and the scrubber internal state.
  // All of these must be cleared in the correct order, and the snap mapper
  // (re-triggered by resetting the 'queued' flag) must not resume before
  // the scrubber is reset.
  // 清理范围和等待操作后撤销占用，让等待中的快照清理有机会恢复。
  scrbr->clear_pgscrub_state();
}

// 区间已变，旧副本各自清理资源，主端退出当前角色。
sc::result Session::react(const IntervalChanged&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "Session::react(const IntervalChanged&)" << dendl;

  // 进入预留阶段即建立管理器，即使本次免预留也应存在。
  ceph_assert(m_reservations);
  // 先清空释放名单，避免会话析构再向旧区间发送释放消息。
  m_reservations->discard_remote_reservations();
  // 让扫描阶段的退出逻辑区分区间变化和普通中止。
  m_abort_reason = delay_cause_t::interval;
  // 退出会话及主角色，等待 PG 再次激活。
  return transit<NotActive>();
}

// 管理员要求停止当前会话，PG 仍保持主角色。
sc::result Session::react(const OperatorAbort&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "Session::react(const OperatorAbort&)" << dendl;
  ceph_assert(m_reservations);
  // 保存显式中止原因，恢复调度时可撤销原手工请求的优先级。
  m_abort_reason = delay_cause_t::operator_abort;
  // 离开会话触发资源清理，仍可接收新的巡检请求。
  return transit<PrimaryIdle>();
}

// 将预留请求的位置转换为当前副本、申请序号和总数。
std::optional<pg_scrubbing_status_t> Session::get_reservation_status() const
{
  // 尚无管理器时不构造空进度。
  if (!m_reservations) {
    return std::nullopt;
  }
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 最近发送的对象可能仍在等待配额，不能据此判定已授权。
  const auto req = m_reservations->get_last_sent();
  pg_scrubbing_status_t s;
  // 没有已发请求时用零填充，需结合序号区分真实的 OSD 0。
  s.m_osd_to_respond = req ? req->osd : 0;
  // 序号按已经发出的请求数计算，包含正在等答复的这一份。
  s.m_ordinal_of_requested_replica = m_reservations->active_requests_cnt();
  // 从当前参与分片数中扣除主端自身。
  s.m_num_to_reserve = scrbr->get_pg()->get_actingset().size() - 1;
  // 状态对外按整秒向上取整，包含本轮预留等待。
  s.m_duration_seconds = ceil<seconds>(machine.get_time_scrubbing()).count();
  return s;
}


// ----------------------- ReservingReplicas ---------------------------------

// 在会话中创建按分片顺序逐个申请资源的管理器。
ReservingReplicas::ReservingReplicas(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/ReservingReplicas")
{
  dout(10) << "-- state -->> ReservingReplicas" << dendl;
  auto& session = context<Session>();
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // initiate the reservation process
  // 管理器借用主角色保存的序号，必要时构造期间就发送第一份请求。
  session.m_reservations.emplace(
      *scrbr, context<PrimaryActive>().last_request_sent_nonce,
      *session.m_counters_idx);

  // 无其他分片或当前紧急度免预留时，都没有已发请求。
  if (!session.m_reservations->get_last_sent()) {
    // no replicas to reserve
    dout(10) << "no replicas to reserve" << dendl;
    // can't transit directly from here
    // 构造结束后再切换状态，无须等待不存在的授权回复。
    post_event(RemotesReserved{});
  }
}

// 收到单份授权后，交由预留管理器核对并尝试下一个副本。
sc::result ReservingReplicas::react(const ReplicaGrant& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReservingReplicas::react(const ReplicaGrant&)" << dendl;
  // 从原消息取出请求序号，来源分片另由事件提供。
  const auto& m = ev.m_op->get_req<MOSDScrubReserve>();

  auto& session = context<Session>();
  ceph_assert(session.m_reservations);
  // 管理器兼容零序号旧回复，非零序号匹配但授权来源错误时会终止进程。
  if (session.m_reservations->handle_reserve_grant(*m, ev.m_from)) {
    // we are done with the reservation process
    // 所需资源均已获批，开始准备扫描后端。
    return transit<ActiveScrubbing>();
  }
  // 有效授权若触发下一份申请也返回假，与忽略过期答复一样留在预留阶段。
  return discard_event();
}

// 拒绝可能来自早已撤销的尝试，先判断是否仍适用于本轮。
sc::result ReservingReplicas::react(const ReplicaReject& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  auto& session = context<Session>();
  dout(10) << "ReservingReplicas::react(const ReplicaReject&)" << dendl;
  ceph_assert(session.m_reservations);
  // 保留消息中的序号供管理器和最近一次发送记录比对。
  const auto m = ev.m_op->get_req<MOSDScrubReserve>();

  // Verify that the message is from the replica we were expecting a reply from,
  // and that the message is not stale. If all is well - this is a real rejection:
  // - log required details;
  // - manipulate the 'next to reserve' iterator to exclude
  //   the rejecting replica from the set of replicas requiring release
  // 序号过期则忽略，序号有效但来源异常仍按拒绝处理并保留释放范围。
  if (!session.m_reservations->handle_reserve_rejection(*m, ev.m_from)) {
    // stale or unexpected
    return discard_event();
  }

  // The rejection was carrying the correct reservation_nonce. It was
  // logged by handle_reserve_rejection().
  // Set 'reservation failure' as the scrub termination cause (affecting
  // the rescheduling of this PG)
  // 按副本拒绝原因延迟重排，另一目标更紧急时不连带推迟。
  scrbr->flag_reservations_failure();

  // 'Session' state dtor stops the scrubber
  // 正常拒绝已从释放名单剔除该副本，退出会话时只向此前获批的副本发释放请求。
  return transit<PrimaryIdle>();
}


// ----------------------- ActiveScrubbing -----------------------------------

// 资源条件满足后才进入实际扫描阶段。
ActiveScrubbing::ActiveScrubbing(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/ActiveScrubbing")
{
  dout(10) << "-- state -->> ActiveScrubbing" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  auto& session = context<Session>();

  // 将进入扫描的次数与仅开始预留的尝试分开统计。
  session.m_osd_counters->inc(session.m_counters_idx->active_started_cnt);
  scrbr->get_clog()->debug()
      << fmt::format("{} {} starts", pg_id.pgid, scrbr->get_op_mode_text());

  // 初始化后端、错误记录和范围起点，并发布正在巡检的状态。
  scrbr->on_init();
}

/**
 *  upon exiting the Active state
 */
// 退出扫描阶段时借会话起点识别未走完正常收尾的情况。
ActiveScrubbing::~ActiveScrubbing()
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  auto& session = context<Session>();
  dout(15) << __func__ << dendl;

  // if the begin-time stamp was not set 'off' (as done if the scrubbing
  // completed successfully), we use it now to set the 'failed scrub' duration.
  // 正常结束已清空起点，仍有起点说明扫描被打断。
  if (machine.m_session_started_at) {
    // delay the next invocation of the scrubber on this target
    // 通知巡检器按原因恢复目标，未指定原因时按普通中止退避。
    scrbr->on_mid_scrub_abort(
	session.m_abort_reason.value_or(Scrub::delay_cause_t::aborted));

    // 失败时长也从预留开始计，随后会话析构才清掉起点。
    auto logged_duration = ScrubClock::now() - *machine.m_session_started_at;
    session.m_osd_counters->tinc(session.m_counters_idx->failed_elapsed,
                                 logged_duration);
    // 只统计已经进入扫描的失败，预留被拒不会经过此处。
    session.m_osd_counters->inc(session.m_counters_idx->failed_cnt);
  }
}

// ----------------------- RangeBlocked -----------------------------------

/*
 * Blocked. Will be released by kick_object_context_blocked() (or upon
 * an abort)
 *
 * Note: we are never expected to be waiting for long for a blocked object.
 * Unfortunately we know from experience that a bug elsewhere might result
 * in an indefinite wait in this state, for an object that is never released.
 * If that happens, all we can do is to issue a warning message to help
 * with the debugging.
 */
// 选块遇到忙对象后等待解锁，宽限期只控制何时报告阻塞。
RangeBlocked::RangeBlocked(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/RangeBlocked")
{
  dout(10) << "-- state -->> Session/Act/RangeBlocked" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // 从 PG 巡检器取得本次等待的告警宽限时长。
  auto grace = scrbr->get_range_blocked_grace();
  // 零值禁用告警，仍须等解除阻塞事件或退出会话。
  if (grace == ceph::timespan{}) {
    // we will not be sending any alarms re the blocked object
    dout(10)
      << __func__
      << ": blocked-alarm disabled ('osd_blocked_scrub_grace_period' set to 0)"
      << dendl;
  } else {
    // Schedule an event to warn that the pg has been blocked for longer than
    // the timeout, see RangeBlockedAlarm handler below
    dout(20) << fmt::format(": timeout:{}",
			    std::chrono::duration_cast<seconds>(grace))
	     << dendl;

    // 把告警令牌留在当前状态，提前离开时自动取消。
    m_timeout_token = machine.schedule_timer_event_after<RangeBlockedAlarm>(
      grace);
  }
}

// 宽限期届满时登记长时间阻塞，扫描仍停在当前范围。
sc::result RangeBlocked::react(const RangeBlockedAlarm&)
{
  DECLARE_LOCALS;
  char buf[50];
  // 用进入等待时的时间换算整秒，避免把告警时刻当成阻塞起点。
  std::time_t now_c = ScrubClock::to_time_t(entered_at);
  strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", std::localtime(&now_c));
  dout(10)
    << "PgScrubber: " << scrbr->get_spgid()
    << " blocked on an object for too long (since " << buf << ")" << dendl;
  scrbr->get_clog()->warn()
    << "osd." << scrbr->get_whoami()
    << " PgScrubber: " << scrbr->get_spgid()
    << " blocked on an object for too long (since " << buf
    << ")";

  // 将原始等待起点交给巡检器同步作业和 OSD 的阻塞记录。
  scrbr->set_scrub_blocked(utime_t{now_c, 0});
  // 累计一次超出宽限期的阻塞，随后继续等待解锁。
  context<Session>().m_perf_set->inc(scrbcnt_blocked);
  return discard_event();
}

// ----------------------- PendingTimer -----------------------------------

/**
 *  Sleeping till timer reactivation - or just requeuing
 */
// 首块、后续块和抢占重试都通过这里让出执行机会。
PendingTimer::PendingTimer(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/PendingTimer")
{
  dout(10) << "-- state -->> Session/Act/PendingTimer" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // 按当前时段和任务紧急度取得休眠毫秒数。
  auto sleep_time = scrbr->get_scrub_sleep_time();
  // 非零时先等计时器，避免立即占用下一次调度机会。
  if (sleep_time.count()) {
    // the following log line is used by osd-scrub-test.sh
    dout(20) << __func__ << " scrub state is PendingTimer, sleeping" << dendl;

    dout(20) << "PgScrubber: " << scrbr->get_spgid()
	     << " sleeping for " << sleep_time << dendl;
    // 状态持有唤醒令牌，中途复位会取消尚未分派的事件。
    m_sleep_timer = machine.schedule_timer_event_after<SleepComplete>(
      sleep_time);
  } else {
    // 无须休眠也走高优先级工作队列，由回送事件驱动选块。
    scrbr->queue_for_scrub_resched(Scrub::scrub_prio_t::high_priority);
  }
}

// 休眠结束后只安排续跑，仍由工作队列决定执行时机。
sc::result PendingTimer::react(const SleepComplete&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "PendingTimer::react(const SleepComplete&)" << dendl;

  auto slept_for = ScrubClock::now() - entered_at;
  dout(20) << "PgScrubber: " << scrbr->get_spgid()
	   << " slept for " << slept_for << dendl;

  // 休眠过的任务以低优先级排队，留在本状态等待实际调度。
  scrbr->queue_for_scrub_resched(Scrub::scrub_prio_t::low_priority);
  return discard_event();
}

// ----------------------- NewChunk -----------------------------------

/**
 *  Preconditions:
 *  - preemption data was set
 *  - epoch start was updated
 */
// 开始新一次范围选择，可能是同一起点被抢占后的重试。
NewChunk::NewChunk(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/NewChunk")
{
  dout(10) << "-- state -->> Session/Act/NewChunk" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // 上次若被抢占就消耗额度并增大块大小除数，额度耗尽后禁止再抢占。
  scrbr->get_preemptor().adjust_parameters();

  //  choose range to work on
  //  select_range_n_notify() will signal either SelectedChunkFree or
  //  ChunkIsBusy. If 'busy', we transition to Blocked, and wait for the
  //  range to become available.
  // 巡检器将可用或繁忙结果排入工作队列，此处不直接推进范围。
  scrbr->select_range_n_notify();
}

// 已选中可读范围，再确定开始扫描前必须应用到哪个版本。
sc::result NewChunk::react(const SelectedChunkFree&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "NewChunk::react(const SelectedChunkFree&)" << dendl;

  // 先倒查预计写入，再查 PG 日志，保存半开区间内最新版本或零版本。
  scrbr->set_subset_last_update(scrbr->search_log_for_updates());
  // 版本条件和恢复推送分开等待，先让本地在途推送结束。
  return transit<WaitPushes>();
}

// ----------------------- WaitPushes -----------------------------------

// 每块进入推送等待时都要覆盖本来就没有推送的情况。
WaitPushes::WaitPushes(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/WaitPushes")
{
  dout(10) << " -- state -->> Session/Act/WaitPushes" << dendl;
  // 主动投递一次复查，避免计数已归零后再无外部通知。
  post_event(ActivePushesUpd{});
}

/*
 * Triggered externally, by the entity that had an update re pushes
 */
// 推送进度通知只是检查机会，以当前 PG 计数为准。
sc::result WaitPushes::react(const ActivePushesUpd&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10)
    << "WaitPushes::react(const ActivePushesUpd&) pending_active_pushes: "
    << scrbr->pending_active_pushes() << dendl;

  // 本地恢复推送归零后才能继续核对本块写入进度。
  if (!scrbr->pending_active_pushes()) {
    // done waiting
    return transit<WaitLastUpdate>();
  }

  // 有推送仍在途，保留范围并等待下一次通知。
  return discard_event();
}

// ----------------------- WaitLastUpdate -----------------------------------

// 进入版本等待时先检查现有进度，避免错过更早完成的更新。
WaitLastUpdate::WaitLastUpdate(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/WaitLastUpdate")
{
  dout(10) << " -- state -->> Session/Act/WaitLastUpdate" << dendl;
  // 内部投递和外部应用通知共用同一版本判断。
  post_event(UpdatesApplied{});
}

/**
 *  Note:
 *  Updates are locally readable immediately. Thus, on the replicas we do need
 *  to wait for the update notifications before scrubbing. For the Primary it's
 *  a bit different: on EC (and only there) rmw operations have an additional
 *  read roundtrip. That means that on the Primary we need to wait for
 *  last_update_applied (the replica side, even on EC, is still safe
 *  since the actual transaction will already be readable by commit time.
 */
// 主端必须等本地已应用版本覆盖本块，尤其要考虑纠删码读改写。
void WaitLastUpdate::on_new_updates(const UpdatesApplied&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "WaitLastUpdate::on_new_updates(const UpdatesApplied&)" << dendl;

  // 以已应用版本大于等于范围最新版本为准，收到通知本身还不够。
  if (scrbr->has_pg_marked_new_updates()) {
    // 达标才允许下一事件请求副本扫描，未达标则等后续应用通知。
    post_event(InternalAllUpdates{});
  } else {
    // will be requeued by op_applied
    dout(10) << "wait for EC read/modify/writes to queue" << dendl;
  }
}

/*
 *  request maps from the replicas in the acting set
 */
// 本块的恢复推送和版本条件都已满足，可以并行收集主副本图。
sc::result WaitLastUpdate::react(const InternalAllUpdates&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "WaitLastUpdate::react(const InternalAllUpdates&)" << dendl;

  // 遍历参与分片时跳过主端，对每个副本先登记待回图再发送范围、版本及抢占许可。
  scrbr->get_replicas_maps(scrbr->get_preemptor().is_preemptable());
  // 发出请求即开始本地建图，远端回复由后续状态核对。
  return transit<BuildMap>();
}

// ----------------------- BuildMap -----------------------------------

// 每次获得工作队列执行机会时，从保存的进度继续主端建图。
BuildMap::BuildMap(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/BuildMap")
{
  dout(10) << " -- state -->> Session/Act/BuildMap" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  auto& session = context<Session>();

  // no need to check for an epoch change, as all possible flows that brought
  // us here have a check_interval() verification of their final event.

  // 本地写入或副本上报的抢占都可能使本次结果失效。
  if (scrbr->get_preemptor().was_preempted()) {

    // we were preempted, either directly or by a replica
    dout(10) << __func__ << " preempted!!!" << dendl;
    // 解除收图条件中的本地等待，放弃的图不能用于比较。
    scrbr->mark_local_map_ready();
    // 构造结束后转入排空状态，等待本轮已发出的副本请求收尾。
    post_event(IntBmPreempted{});
    session.m_perf_set->inc(scrbcnt_preempted);

  } else {

    // note that build_primary_map_chunk() may return -EINPROGRESS, but no
    // other error value (as those errors would cause it to crash the OSD).
    // 只有负 EINPROGRESS 会停下等已排队的续跑工作项。
    if (scrbr->build_primary_map_chunk() == -EINPROGRESS) {
      // must wait for the backend to finish. No specific event provided.
      // build_primary_map_chunk() has already requeued us.
      dout(20) << "waiting for the backend..." << dendl;

    } else {

      // the local map was created
      // 主端对其余返回值都投递完成事件，连列举对象失败返回的其他负值也走此分支。
      post_event(IntLocalMapDone{});
    }
  }
}

// 本地扫描分支结束，把后续推进条件交给收图状态。
sc::result BuildMap::react(const IntLocalMapDone&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "BuildMap::react(const IntLocalMapDone&)" << dendl;

  // 先记本地就绪，随后即便远端回复早已全部到达也可通过检查。
  scrbr->mark_local_map_ready();
  // 进入等待状态时会主动复查，无须副本重复通知。
  return transit<WaitReplicas>();
}

// ----------------------- DrainReplMaps -----------------------------------

// 本地建图中途被抢占，先收完旧请求的回复再重选范围。
DrainReplMaps::DrainReplMaps(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/DrainReplMaps")
{
  dout(10) << "-- state -->> Session/Act/DrainReplMaps" << dendl;
  // we may have got all maps already. Send the event that will make us check.
  // 副本可能早已回完，主动检查以免永久等待下一条消息。
  post_event(GotReplicas{});
}

// 排空阶段只消费回复，不比较结果或累计本块进度。
sc::result DrainReplMaps::react(const GotReplicas&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "DrainReplMaps::react(const GotReplicas&)" << dendl;

  // 本地等待已解除，此时还需待回图分片集合为空。
  if (scrbr->are_all_maps_available()) {
    // NewChunk will handle the preemption that brought us to this state
    // 保留当前起点，重新调度后按抢占结果调整下一次尝试。
    return transit<PendingTimer>();
  }

  dout(15) << "DrainReplMaps::react(const GotReplicas&): still draining "
	      "incoming maps: "
	   << scrbr->dump_awaited_maps() << dendl;
  // 仍有副本未回，继续等待而不发第二批请求。
  return discard_event();
}

// ----------------------- WaitReplicas -----------------------------------

// 本地建图结束后等待副本，允许远端先于本地完成。
WaitReplicas::WaitReplicas(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/WaitReplicas")
{
  dout(10) << "-- state -->> Session/Act/WaitReplicas" << dendl;
  // 主动发起一次复查，兼顾没有副本和所有回复已先到的情况。
  post_event(GotReplicas{});
}

/**
 * note: now that maps_compare_n_cleanup() is "futurized"(*), and we remain in
 * this state for a while even after we got all our maps, we must prevent
 * are_all_maps_available() (actually - the code after the if()) from being
 * called more than once.
 * This is basically a separate state, but it's too transitory and artificial
 * to justify the cost of a separate state.

 * (*) "futurized" - in Crimson, the call to maps_compare_n_cleanup() returns
 * immediately after initiating the process. The actual termination of the
 * maps comparing etc' is signalled via an event. As we share the code with
 * "classic" OSD, here too maps_compare_n_cleanup() is responsible for
 * signalling the completion of the processing.
 */
// 收齐结果后只启动一次比较，已发生抢占则整块重试。
sc::result WaitReplicas::react(const GotReplicas&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "WaitReplicas::react(const GotReplicas&)" << dendl;

  // 先排除已处理的通知，再查本地就绪标记和按来源分片逐个核销的待回图集合。
  if (!all_maps_already_called && scrbr->are_all_maps_available()) {
    dout(10) << "WaitReplicas::react(const GotReplicas&) got all" << dendl;

    // 在调用比较逻辑前记下已处理，防止重复消费同一批图。
    all_maps_already_called = true;

    // were we preempted?
    // 与写入抢占共用抢占锁，在锁内关闭新抢占并读取此前结果。
    if (scrbr->get_preemptor().disable_and_test()) {  // a test&set


      dout(10) << "WaitReplicas::react(const GotReplicas&) PREEMPTED!" << dendl;
      // 发生过抢占时跳过比图，保留原起点重新调度。
      return transit<PendingTimer>();

    } else {
      // 经典后端比较各图、处理快照映射修正、推进起点并唤醒等待写入。
      scrbr->maps_compare_n_cleanup();
      // 范围已经推进，仍须等本块的摘要修改收尾。
      return transit<WaitDigestUpdate>();
    }
  } else {
    // 尚缺图或本批已处理时不重复启动比较。
    return discard_event();
  }
}

// 收图阶段的摘要通知不符合当前顺序，不能据此推进范围。
sc::result WaitReplicas::react(const DigestUpdate&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  auto warn_msg =
    "WaitReplicas::react(const DigestUpdate&): Unexpected DigestUpdate event"s;
  dout(10) << warn_msg << dendl;
  scrbr->log_cluster_warning(warn_msg);
  return discard_event();
}

// ----------------------- WaitDigestUpdate -----------------------------------

// 比图结束后检查本块是否还有未完成的摘要修改。
WaitDigestUpdate::WaitDigestUpdate(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "Session/Act/WaitDigestUpdate")
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "-- state -->> Session/Act/WaitDigestUpdate" << dendl;

  // perform an initial check: maybe we already
  // have all the updates we need:
  // (note that DigestUpdate is usually an external event)
  // 没有需要修改的摘要时不会收到成功回调，先主动检查一次。
  post_event(DigestUpdate{});
}

// 由巡检器决定继续等待、安排下一块或汇总整个 PG。
sc::result WaitDigestUpdate::react(const DigestUpdate&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "WaitDigestUpdate::react(const DigestUpdate&)" << dendl;

  // on_digest_updates() will either:
  // - do nothing - if we are still waiting for updates, or
  // - finish the scrubbing of the current chunk, and:
  //  - send NextChunk, or
  //  - send ScrubFinished
  // 摘要待办清零才按范围终点排队，缺少对象上下文或对象名不符而跳过的项也会扣减。
  scrbr->on_digest_updates();
  // 实际转换由稍后的下一块或结束事件触发。
  return discard_event();
}

// 收到末块完成事件后结算整次主端巡检。
sc::result WaitDigestUpdate::react(const ScrubFinished&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "WaitDigestUpdate::react(const ScrubFinished&)" << dendl;
  auto& session = context<Session>();

  // 会话成功走完不代表所有对象都一致，错误由巡检器汇总。
  session.m_osd_counters->inc(session.m_counters_idx->successful_cnt);

  // set the 'scrub duration'
  // 在清空起点前取完整会话耗时。
  auto duration = machine.get_time_scrubbing();
  // 向上取整到毫秒交给 PG 记录，性能计数仍使用原始时长。
  scrbr->set_scrub_duration(ceil<milliseconds>(duration));
  // 标记正常结束，使退出扫描状态时不再安排失败重试。
  machine.m_session_started_at.reset();
  session.m_osd_counters->tinc(
      session.m_counters_idx->successful_elapsed, duration);

  // 汇总错误并更新历史，修复时标为缺失的分片还要另行恢复，恢复后再安排深巡检。
  scrbr->scrub_finish();
  // 回到主端空闲，退出会话时释放预留及本地资源。
  return transit<PrimaryIdle>();
}

// 复制分片标识并借用所属巡检器，状态对象通过它操作 PG。
ScrubMachine::ScrubMachine(PG* pg, ScrubMachineListener* pg_scrub)
    : m_pg_id{pg->pg_id}
    , m_scrbr{pg_scrub}
{}

// 具体资源由持有它们的状态对象在退出时清理。
ScrubMachine::~ScrubMachine() = default;


// -------- for replicas -----------------------------------------------------

// ----------------------- ReplicaActive --------------------------------

// 副本激活时绑定本区间内处理请求所需的 PG 和 OSD 服务。
ReplicaActive::ReplicaActive(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "ReplicaActive")
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "-- state -->> ReplicaActive" << dendl;
  // 从监听器取得所属 PG，后续授权回复按它的主分片寻址。
  m_pg = scrbr->get_pg();
  // 借助受限访问接口获取提供本机预留器的服务。
  m_osds = m_pg->get_pg_osd(ScrubberPasskey());
}

// 退出副本角色时同时兜底清理预留和未正式启动的范围请求。
ReplicaActive::~ReplicaActive()
{
  DECLARE_LOCALS;
  // 没收到过预留请求也可能正常退出，因此空释放无需告警。
  clear_remote_reservation(false);

  // Guard against replica_scrub_op() having set m_start/m_end/preemption
  // state directly (ahead of the FSM) and an interval change then taking us
  // out of ReplicaActive before ReplicaActiveOp was ever entered - in which
  // case ~ReplicaActiveOp() (and its call to replica_handling_done()) would
  // never run, leaving that state stale for the next interval.
  // 即使尚未进入单块状态，也要清除消息入口提前写下的边界和抢占信息。
  scrbr->replica_handling_done();
}

void ReplicaActive::exit()
{
  dout(20) << "ReplicaActive::exit()" << dendl;
}


/*
 * Note: we are expected to be in the ReplicaIdle sub-state: the current
 * scrub code on the primary side would never interlace chunk ops with
 * reservation requests. But 'badly timed' requests are not blocked
 * on the replica side: while requests arriving while in ReplicaActiveOp
 * are at this time probably a bug; but a future Primary scrub code
 * would possibly treat 'reservation' & 'scrubbing' as (almost)
 * totally orthogonal.
 */
// 在副本外层接收新预留，资源占用可跨越多次分块请求。
sc::result ReplicaActive::react(const ReplicaReserveReq& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReplicaActive::react(const ReplicaReserveReq&)" << dendl;

  // 旧申请可能正在排队，也可能已经获批，两种情况都不能直接覆盖。
  if (m_reservation_status != reservation_status_t::unreserved) {
    // we are not expected to be in this state when a new request arrives.
    // Clear the existing reservation - be it granted or pending.
    const auto& m = *(ev.m_op->get_req<MOSDScrubReserve>());
    dout(1) << fmt::format(
		   "ReplicaActive::react(const ReplicaReserveReq&): unexpected "
		   "request. Discarding existing "
		   "reservation (was granted?:{}). Incoming request: {}",
		   reservation_granted, m)
	    << dendl;
    // 先按 PG 撤销旧申请，再让新请求接管本机资源。
    clear_remote_reservation(true);
  }

  // 按请求方能力和本机配置选择答复方式，不切换建图状态。
  handle_reservation_request(ev);
  return discard_event();
}


/*
 * Process:
 * - for async requests:
 *   - enqueue the request with reserver, noting the nonce;
 *   - no reply is expected by the caller
 * - for legacy requests:
 *   - ask the OSD for the "reservation resource";
 *   - send grant/reject to the requesting primary;
 *   - update 'reservation_granted'
 */
// 副本按协议决定等资源可用后再授权，还是立即答复成败。
void ReplicaActive::handle_reservation_request(const ReplicaReserveReq& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 从请求中取出等待许可和要在回复中回传的序号。
  const auto& m = *(ev.m_op->get_req<MOSDScrubReserve>());

  // should we handle the request asynchronously, using the reserver?
  // 读取本机是否禁用异步预留排队。
  const auto async_disabled = scrbr->get_pg_cct()->_conf.get_val<bool>(
      "osd_scrub_disable_reservation_queuing");
  // 只有本机允许且主端愿意等待时才进入异步分支。
  const bool async_request = !async_disabled && m.wait_for_resources;
  dout(10) << fmt::format(
		  "{}: Message:{}. async request?:{} disabled?:{} -> async? {}",
		  __func__, m, m.wait_for_resources, async_disabled,
		  async_request)
	   << dendl;

  // 两种模式都向同一 OSD 预留器申请该 PG 的配额。
  auto& reserver = m_osds->get_scrub_reserver();

  // 异步申请可能当场分到配额，但要等获批回调通过检查才向主端答复。
  if (async_request) {
    // the request is to be handled asynchronously
    // 保留请求来源、映射版本和序号，供延后处理时识别原申请。
    AsyncScrubResData request_details{
	pg_id, ev.m_from, ev.m_op->sent_epoch, m.reservation_nonce};
    dout(15) << fmt::format(
		    "{}: async request: {} details:{}", __func__,
		    ev, request_details)
	     << dendl;

    // 在交出回调前记住待批序号，以便拒收取消后迟到的授权。
    pending_reservation_nonce = m.reservation_nonce;
    // 回调持有 PG 强引用，获批时重新取 PG 锁并复查区间。
    const auto reservation_cb = new RtReservationCB(m_pg, request_details);
    // 以零优先级交给预留器，排队中取消会删除回调，获批则转交 Finisher 执行。
    reserver.request_reservation(pg_id, reservation_cb, /*prio=*/0, nullptr);
    // 从排队开始就负有撤销责任，具体是否已批由单独标志记录。
    m_reservation_status = reservation_status_t::requested_or_granted;

  } else {
    // an immediate yes/no is required
    Message* reply{nullptr};
    // 即时路径没有后续获批回调，直接使用本次尝试的结果。
    reservation_granted = reserver.request_reservation_or_fail(pg_id);
    // 成功时先登记释放责任再构造授权消息。
    if (reservation_granted) {
      dout(10) << fmt::format("{}: reserved? yes", __func__) << dendl;
      m_reservation_status = reservation_status_t::requested_or_granted;
      // 回传原请求版本和序号，目标使用主分片标识。
      reply = new MOSDScrubReserve(
	  spg_t(pg_id.pgid, m_pg->get_primary().shard), ev.m_op->sent_epoch,
	  MOSDScrubReserve::GRANT, m_pg->pg_whoami, m.reservation_nonce);

    } else {
      dout(10) << fmt::format("{}: reserved? no", __func__) << dendl;
      // 未取得配额就立即拒绝，主端据此决定是否退避。
      reply = new MOSDScrubReserve(
	  spg_t(pg_id.pgid, m_pg->get_primary().shard), ev.m_op->sent_epoch,
	  MOSDScrubReserve::REJECT, m_pg->pg_whoami, m.reservation_nonce);
    }

    // 即时模式沿原请求连接回复，发送后仍由主端核验。
    m_osds->send_message_osd_cluster(
	reply, ev.m_op->get_req()->get_connection());
  }
}


// 预留器的回调已通过区间检查，还要排除同一区间内被替换的请求。
sc::result ReplicaActive::react(const ReserverGranted& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 使用提交申请时保存的快照，避免把迟到回调归给新请求。
  const AsyncScrubResData& reservation = ev.value;
  dout(10)
      << fmt::format(
	     "ReplicaActive::react(const ReserverGranted&). Reservation:{}",
	     reservation)
      << dendl;

  /**
   * discard (and log) unexpected 'reservation granted' messages
   * from the async reserver. 'Unexpected' here - either not carrying the
   * ID of our last request from the reserver, or arriving when there is
   * no 'open request' made to the reserver.
   * As canceled reservations may still be triggered, this is not
   * necessarily a bug.
   */
  // 序号不匹配时丢弃回调，不得改写当前申请或发出授权。
  if (reservation.nonce != pending_reservation_nonce) {
    dout(5) << fmt::format(
		   "ReplicaActive::react(const ReserverGranted&):  "
		   "reservation_nonce mismatch: {} != {}",
		   reservation.nonce, pending_reservation_nonce)
	    << dendl;
    return discard_event();
  }

  // 由待批转为持有配额，后续释放依靠获批标志识别。
  reservation_granted = true;
  pending_reservation_nonce = 0;  // no longer pending

  // notify the primary
  // 授权回复沿用请求的版本和序号，便于主端匹配本轮申请。
  auto grant_msg = make_message<MOSDScrubReserve>(
      spg_t(pg_id.pgid, m_pg->get_primary().shard), reservation.request_epoch,
      MOSDScrubReserve::GRANT, m_pg->pg_whoami, reservation.nonce);
  // 消息交给集群发送路径，此时主端尚需接收并验证授权。
  m_pg->send_cluster_message(
      m_pg->get_primary().osd, grant_msg, reservation.request_epoch, false);
  return discard_event();
}


// 按 PG 统一撤销等待中的申请或释放已经占用的配额。
void ReplicaActive::clear_remote_reservation(bool warn_if_no_reservation)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << fmt::format(
		  "ReplicaActive::clear_remote_reservation(): "
		  "pending_reservation_nonce {}, reservation_granted {}",
		  pending_reservation_nonce, reservation_granted)
	   << dendl;
  // 获批标志与非零待批序号分别覆盖已分配和仍排队的情况。
  if (reservation_granted || pending_reservation_nonce) {
    // 撤销该 PG 的申请或归还配额，已经交给 Finisher 的回调仍可能到达。
    m_osds->get_scrub_reserver().cancel_reservation(pg_id);
    // 同时清除获批和待批记录，使旧序号无法继续授权。
    reservation_granted = false;
    pending_reservation_nonce = 0;
    // 撤销前应已登记释放责任，核对后恢复空闲状态。
    ceph_assert(m_reservation_status != reservation_status_t::unreserved);
    m_reservation_status = reservation_status_t::unreserved;

  // 空释放只在调用方要求时报告，无需再次操作预留器。
  } else if (warn_if_no_reservation) {
    const auto msg =
	"ReplicaActive::clear_remote_reservation(): "
	"not reserved!";
    dout(5) << msg << dendl;
    scrbr->get_clog()->info() << msg;
  }
}


// 副本空闲时收到主端释放消息，保留当前副本角色。
sc::result ReplicaActive::react(const ReplicaRelease& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << fmt::format(
		  "ReplicaActive::react(const ReplicaRelease&) from {}",
		  ev.m_from)
	   << dendl;
  // 释放本机配额或取消等待，不另发释放确认。
  clear_remote_reservation(true);
  return discard_event();
}


// 普通复位不会让副本退出当前角色或主动撤销预留。
void ReplicaActive::reset_ignored(const FullReset&)
{
  dout(10) << "ReplicaActive::react(const FullReset&): FullReset ignored"
	   << dendl;
}


// ---------------- ReplicaActive/ReplicaIdle ---------------------------

// 副本在块与块之间等待下一条请求，外层仍可持有配额。
ReplicaIdle::ReplicaIdle(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "ReplicaActive/ReplicaIdle")
{
  dout(10) << "-- state -->> ReplicaActive/ReplicaIdle" << dendl;
}


// 开始本块前排除仍在等待本机预留器授权的异常情况。
sc::result ReplicaIdle::react(const StartReplica& ev)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReplicaIdle::react(const StartReplica&)" << dendl;

  // if we are waiting for a reservation grant from the reserver (an
  // illegal scenario!), that reservation must be cleared.
  // 非零序号表示尚未获批，主端却已要求扫描。
  if (context<ReplicaActive>().pending_reservation_nonce) {
    scrbr->get_clog()->warn() << fmt::format(
	"osd.{} pg[{}]: new chunk request while still waiting for "
	"reservation",
	scrbr->get_whoami(), scrbr->get_spgid());
    // 撤销异常挂起的预留，避免其回调在建图途中再发送授权。
    context<ReplicaActive>().clear_remote_reservation(true);
  }
  // 预先投递推送检查，待进入本块的等待子状态后再消费。
  post_event(ReplicaPushesUpd{});
  // 单块操作负责后端初始化及结束后的范围清理。
  return transit<ReplicaActiveOp>();
}


// ------------- ReplicaActive/ReplicaActiveOp --------------------------

// 为主端指定的这一个范围准备副本扫描环境。
ReplicaActiveOp::ReplicaActiveOp(my_context ctx)
    : my_base(ctx)
    , NamedSimply(context<ScrubMachine>().m_scrbr, "ReplicaActiveOp")
{
  dout(10) << "-- state -->> ReplicaActive/ReplicaActiveOp" << dendl;
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  // 巡检器在尚未活动时创建副本后端并标记活动。
  scrbr->on_replica_init();
}


// 正常回图、抢占及中途释放都要清理单块状态。
ReplicaActiveOp::~ReplicaActiveOp()
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << __func__ << dendl;
  // 释放 PG 锁前清理范围和后端，防止下一请求沿用旧进度。
  scrbr->replica_handling_done();
}

// 前一块尚未退出又收到开始事件时，改为处理新请求。
sc::result ReplicaActiveOp::react(const StartReplica&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReplicaActiveOp::react(const StartReplica&)" << dendl;

  const auto msg = fmt::format(
      "osd.{} pg[{}]: new chunk request while still handling the previous one",
      scrbr->get_whoami(), scrbr->get_spgid());
  dout(1) << msg << dendl;
  scrbr->get_clog()->warn() << msg;

  // exit & re-enter the state
  // 为重新进入的等待子状态安排首次推送检查。
  post_event(ReplicaPushesUpd{});
  // 自转换先析构旧操作再初始化新操作，不并行维护两块进度。
  return transit<ReplicaActiveOp>();
}


// 主端在建图期间释放预留时，连同本块一起终止。
sc::result ReplicaActiveOp::react(const ReplicaRelease& ev)
{
  dout(10) << "ReplicaActiveOp::react(const ReplicaRelease&)" << dendl;
  // 重入副本外层会触发旧状态析构，清掉单块状态和资源预留。
  return transit<ReplicaActive>();
}


// ------------- ReplicaActive/ReplicaWaitUpdates ------------------------

// 副本进入等待推送阶段，首次检查事件已由启动路径投递。
ReplicaWaitUpdates::ReplicaWaitUpdates(my_context ctx)
    : my_base(ctx)
    , NamedSimply(
	  context<ScrubMachine>().m_scrbr,
	  "ReplicaActive/ReplicaActiveOp/ReplicaWaitUpdates")
{
  dout(10) << "-- state -->> ReplicaActive/ReplicaActiveOp/ReplicaWaitUpdates"
	   << dendl;
}


/*
 * Triggered externally, by the entity that had an update re pushes
 */
// 副本按本地恢复推送的实际计数判断能否开始建图。
sc::result ReplicaWaitUpdates::react(const ReplicaPushesUpd&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReplicaWaitUpdates::react(const ReplicaPushesUpd&): "
	   << scrbr->pending_active_pushes() << dendl;

  // 本机推送全部结束即可扫描，此处没有主端的版本等待阶段。
  if (scrbr->pending_active_pushes() == 0) {
    // done waiting
    return transit<ReplicaBuildingMap>();
  }

  // 推送仍在途，留在当前状态等待下次进度通知。
  return discard_event();
}


// ----------------------- ReplicaBuildingMap -----------------------------------

// 本地推送结束后准备开始第一步副本建图。
ReplicaBuildingMap::ReplicaBuildingMap(my_context ctx)
    : my_base(ctx)
    , NamedSimply(
	  context<ScrubMachine>().m_scrbr,
	  "ReplicaActive/ReplicaActiveOp/ReplicaBuildingMap")
{
  dout(10) << "-- state -->> ReplicaActive/ReplicaActiveOp/ReplicaBuildingMap"
	   << dendl;
  // 将首次扫描延至状态构造完成后，后续分步扫描也使用同种事件。
  post_event(SchedReplica{});
}


// 副本每次获得执行机会先核对抢占，再从保存的位置续扫。
sc::result ReplicaBuildingMap::react(const SchedReplica&)
{
  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases
  dout(10) << "ReplicaBuildingMap::react(const SchedReplica&). is_preemptable? "
	   << scrbr->get_preemptor().is_preemptable() << dendl;

  // 两次扫描之间可能插入冲突写入，已被抢占就放弃本块。
  if (scrbr->get_preemptor().was_preempted()) {
    dout(10) << "replica scrub job preempted" << dendl;

    // 仍向主端回传带抢占标志的消息，让主端消去本副本的等待项。
    scrbr->send_preempted_replica();
    // 退出单块操作，等待主端重新选择范围。
    return transit<ReplicaIdle>();
  }

  // start or check progress of build_replica_map_chunk()
  // 巡检器遇到 -EINPROGRESS 会带本轮令牌排队续跑，遇到其他建图错误则终止进程。
  if (scrbr->build_replica_map_chunk() == -EINPROGRESS) {
    // Must ask the backend for the next stride shortly.
    // build_replica_map_chunk() has already requeued us.
    dout(20) << "waiting for the backend..." << dendl;
    // 保留本块扫描位置，等待工作项再次送来调度事件。
    return discard_event();
  }

  // Note: build_replica_map_chunk() aborts the OSD on any backend retval
  // which is not -EINPROGRESS or 0 ('done').
  dout(10) << "ReplicaBuildingMap::react(const SchedReplica&): chunk done"
	   << dendl;
  // 副本已处理快照映射修正并向主端发送巡检图，主端还需按来源分片核销等待项。
  return transit<ReplicaIdle>();
}

}  // namespace Scrub
