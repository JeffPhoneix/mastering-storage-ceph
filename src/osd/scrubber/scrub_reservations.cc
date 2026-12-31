// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrub_reservations.h"

#include <span>

#include "common/ceph_time.h"
#include "common/debug.h"
#include "osd/OSD.h"
#include "osd/PG.h"
#include "osd/osd_types_fmt.h"

#include "pg_scrubber.h"

using namespace Scrub;
using namespace std::chrono;
using namespace std::chrono_literals;

#define dout_context (m_osds->cct)
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix_fn(_dout, this, __func__)
template <class T>
static std::ostream& _prefix_fn(std::ostream* _dout, T* t, std::string fn = "")
{
  return t->gen_prefix(*_dout, fn);
}

namespace Scrub {

// 进入 ReservingReplicas 时建立本轮副本列表，并按目标策略启动串行预留。
ReplicaReservations::ReplicaReservations(
    ScrubMachineListener& scrbr,
    reservation_nonce_t& nonce,
    const ScrubCounterSet& pc)
    // 从同一个监听器取得 PG 和不含分片号的消息目标标识。
    : m_scrubber{scrbr}
    , m_pg{m_scrubber.get_pg()}
    , m_pgid{m_scrubber.get_spgid().pgid}
    // 借用该 PG 的 OSD 服务写入本轮计数器。
    , m_osds{m_pg->get_pg_osd(ScrubberPasskey())}
    // 将新请求的序号写回外层状态，避免重试时复用上一轮的起始值。
    , m_last_request_sent_nonce{nonce}
    , m_perf_indices{pc}
{
  // the acting set is sorted by pg_shard_t. The reservations are to be issued
  // in this order, so that the OSDs will receive the requests in a consistent
  // order. This is done to reduce the chance of having two PGs that share some
  // of their acting-set OSDs, consistently interfering with each other's
  // reservation process.
  // 沿用分片排序，让共享多个 OSD 的 PG 尽量按相同顺序申请名额。
  auto acting = m_pg->get_actingset();
  m_sorted_secondaries.reserve(acting.size());
  // 主分片已经走过本地名额申请，只把其余分片加入远端序列。
  std::copy_if(
      acting.cbegin(), acting.cend(), std::back_inserter(m_sorted_secondaries),
      [whoami = m_pg->pg_whoami](const pg_shard_t& shard) {
	return shard != whoami;
      });
  // 记录候选副本总数，即使本轮策略允许跳过远端申请也保留该值。
  m_osds->logger->set(
      m_perf_indices.rsv_secondaries_num, m_sorted_secondaries.size());

  // 从空的已发范围开始，跳过预留时也能据此告知状态机无需等待。
  m_next_to_request = m_sorted_secondaries.cbegin();
  // 远端预留由活动目标的紧急程度决定，判断阈值与本地并发限制分开。
  if (m_scrubber.is_reservation_required()) {
    // send out the 1'st request (unless we have no replicas)
    // 整轮只取一次起点，后续逐个等待副本的时间都计入其中。
    m_process_started_at = ScrubClock::now();
    // 空列表在这里直接计成功，构造结束后状态机自行投递 RemotesReserved。
    send_next_reservation_or_complete();
  } else {
    // for high-priority scrubs (i.e. - user-initiated), no reservations are
    // needed. Note: not perf-counted as either success or failure.
    dout(10) << "high-priority scrub - no reservations needed" << dendl;
    // 跳过时不启动计时，析构也就不会补记为中止。
    m_osds->logger->inc(m_perf_indices.rsv_skipped_cnt);
  }
}

// 会话收尾时通知所有可能已获准或仍在副本端排队的分片撤销预留。
void ReplicaReservations::release_all()
{
  // 半开区间排除尚未申请的分片，也排除已明确拒绝并回退游标的末项。
  std::span<const pg_shard_t> replicas{
      m_sorted_secondaries.cbegin(), m_next_to_request};
  dout(10) << fmt::format("releasing {}", replicas) << dendl;
  // 整批释放使用收尾时的映射版本。
  epoch_t epoch = m_pg->get_osdmap_epoch();

  // send 'release' messages to all replicas we have managed to reserve
  // 每个目标按自己的分片号定位 PG，释放无需应答，故序号填零。
  for (const auto& peer : replicas) {
    auto m = make_message<MOSDScrubReserve>(
	spg_t{m_pgid, peer.shard}, epoch, MOSDScrubReserve::RELEASE,
	m_pg->pg_whoami, 0);
    // 不附带映射更新，发送调用返回时无法确认对端是否已归还名额。
    m_pg->send_cluster_message(peer.osd, m, epoch, false);
  }

  // 用完引用列表的视图后再清空容器，并重新取得有效的空范围起点。
  m_sorted_secondaries.clear();
  m_next_to_request = m_sorted_secondaries.cbegin();
}

// 区间切换时由副本自行清理，提前清空范围使随后析构不再联系旧成员。
void ReplicaReservations::discard_remote_reservations()
{
  dout(10) << "reset w/o issuing messages" << dendl;
  m_sorted_secondaries.clear();
  m_next_to_request = m_sorted_secondaries.cbegin();
}

// 需要预留且副本列表为空，或已收到全部授权时，结算一次成功预留。
void ReplicaReservations::log_success_and_duration()
{
  // 成功路径必须有未结算的起点，跳过预留的会话不能走到这里。
  ceph_assert(m_process_started_at.has_value());
  // 以首个请求前的起点计算总耗时，连同成功次数按会话统计。
  auto logged_duration = ScrubClock::now() - m_process_started_at.value();
  m_osds->logger->tinc(m_perf_indices.rsv_successful_elapsed, logged_duration);
  m_osds->logger->inc(m_perf_indices.rsv_successful_cnt);
  // 成功直方图的两维分别取副本数和时长的纳秒计数。
  m_osds->logger->hinc(
      l_osd_scrub_reservation_dur_hist, std::ssize(m_sorted_secondaries),
      logged_duration.count());
  // 结束计时但继续持有副本名额，直到巡检会话退出。
  m_process_started_at.reset();
}

// 拒绝和析构中止共用失败耗时，只给最先结算的原因计数。
void ReplicaReservations::log_failure_and_duration(int failure_cause_counter)
{
  // 跳过预留、已成功或已记拒绝时，析构的兜底调用无事可做。
  if (!m_process_started_at.has_value()) {
    // outcome (success/failure) already logged
    return;
  }
  auto logged_duration = ScrubClock::now() - m_process_started_at.value();
  // 包括先前已获授权的副本所花的时间，随后清除起点以防重复计入。
  m_osds->logger->tinc(m_perf_indices.rsv_failed_elapsed, logged_duration);
  m_process_started_at.reset();
  // note: not counted into l_osd_scrub_reservation_dur_hist
  // 调用方传入拒绝或中止的计数器索引。
  m_osds->logger->inc(failure_cause_counter);
}

// Session 销毁预留对象时，先发起远端清理，再为未决的预留补记中止。
ReplicaReservations::~ReplicaReservations()
{
  release_all();
  log_failure_and_duration(m_perf_indices.rsv_aborted_cnt);
}

// 兼容不携带序号的旧应答，同一映射版本内的多次申请靠非零序号区分。
bool ReplicaReservations::is_reservation_response_relevant(
    reservation_nonce_t msg_nonce) const
{
  return (msg_nonce == 0) || (msg_nonce == m_last_request_sent_nonce);
}

// 串行申请只允许最近一个目标应答，空范围没有可匹配的来源。
bool ReplicaReservations::is_msg_source_correct(pg_shard_t from) const
{
  const auto exp_source = get_last_sent();
  return exp_source && from == *exp_source;
}

// 校验授权后才推进串行申请，全部完成时通知调用方进入 ActiveScrubbing。
bool ReplicaReservations::handle_reserve_grant(
    const MOSDScrubReserve& msg,
    pg_shard_t from)
{
  // 先过滤旧序号，避免把上一请求的迟到授权误判为当前请求的来源错误。
  if (!is_reservation_response_relevant(msg.reservation_nonce)) {
    // this is a stale response to a previous request (e.g. one that
    // timed-out). See m_last_request_sent_nonce for details.
    dout(1) << fmt::format(
		   "stale reservation response from {} with nonce {} vs. "
		   "expected {} (e:{})",
		   from, msg.reservation_nonce, m_last_request_sent_nonce,
		   msg.map_epoch)
	    << dendl;
    return false;
  }

  // verify that the grant is from the peer we expected. If not?
  // for now - abort the OSD. There is no known scenario in which a
  // grant message with a correct nonce can arrive from the wrong peer.
  // (we would not abort for arriving messages with nonce 0, as those
  // are legacy messages, for which the nonce was not verified).
  // 即使零序号通过了兼容检查，也必须核对实际应答的分片。
  if (!is_msg_source_correct(from)) {
    const auto error_text = fmt::format(
	"unexpected reservation grant from {} vs. the expected {} (e:{} "
	"message nonce:{})",
	from, get_last_sent().value_or(pg_shard_t{}), msg.map_epoch,
	msg.reservation_nonce);
    dout(1) << error_text << dendl;
    // 非零序号吻合却来自错误分片时，写集群错误日志并终止 OSD。
    if (msg.reservation_nonce != 0) {
      m_osds->clog->error() << error_text;
      ceph_abort_msg(error_text);
    }
    // 旧协议无法凭序号排除迟到消息，忽略这次授权并继续等候。
    return false;
  }

  // 单次应答耗时在日志里换算为毫秒，整轮计时起点保持不变。
  auto elapsed = ScrubClock::now() - m_last_request_sent_at;
  dout(10) << fmt::format(
		  "(e:{} nonce:{}) granted by {} ({} of {}) in {}ms",
		  msg.map_epoch, msg.reservation_nonce, from,
		  active_requests_cnt(), m_sorted_secondaries.size(),
		  duration_cast<milliseconds>(elapsed).count())
	   << dendl;
  // 当前目标已授权，若还有下一项便发起申请并返回假，状态机留在预留阶段。
  return send_next_reservation_or_complete();
}

// 构造时或上一项授权后调用，每次至多提交一条新请求。
bool ReplicaReservations::send_next_reservation_or_complete()
{
  // 只有在上述调用时机，游标到尾才代表空列表或最后一份授权已经到达。
  if (m_next_to_request == m_sorted_secondaries.cend()) {
    // granted by all replicas
    dout(10) << "remote reservation complete" << dendl;
    // 结算预留成功，副本仍留在列表中供会话结束时释放。
    log_success_and_duration();
    return true;  // done
  }

  // send the next reservation request
  // 目标取自会话开始时的列表，消息则携带本次申请时的映射版本。
  const auto peer = *m_next_to_request;
  const auto epoch = m_pg->get_osdmap_epoch();
  // 每发起一项就递增共享序号，后续应答按这个值筛选。
  m_last_request_sent_nonce++;

  // 用目标分片号寻址，附上主分片身份和供副本回传的序号。
  auto m = make_message<MOSDScrubReserve>(
      spg_t{m_pgid, peer.shard}, epoch, MOSDScrubReserve::REQUEST, m_pg->pg_whoami,
      m_last_request_sent_nonce);
  // 不请求附带映射更新，PG 找不到连接时也会直接返回，不能由此推断送达。
  m_pg->send_cluster_message(peer.osd, m, epoch, false);
  // 记下最近一次提交时间，供匹配的授权计算等待时长。
  m_last_request_sent_at = ScrubClock::now();
  dout(10) << fmt::format(
		  "reserving {} (the {} of {} replicas) e:{} nonce:{}",
		  *m_next_to_request, active_requests_cnt() + 1,
		  m_sorted_secondaries.size(), epoch, m_last_request_sent_nonce)
	   << dendl;
  // 提交后就把目标纳入释放范围，即使游标已到尾也要等待本项授权。
  m_next_to_request++;
  return false;
}

// 判断拒绝是否终止本轮，并为会话析构划定仍需释放的范围。
bool ReplicaReservations::handle_reserve_rejection(
    const MOSDScrubReserve& msg,
    pg_shard_t from)
{
  // a convenient log message for the reservation process conclusion
  // (matches the one in send_next_reservation_or_complete())
  dout(10) << fmt::format(
		  "remote reservation failure. Rejected by {} ({})", from, msg)
	   << dendl;

  // 过期拒绝不改变当前计时和游标，状态机继续等待当前副本。
  if (!is_reservation_response_relevant(msg.reservation_nonce)) {
    // this is a stale response to a previous request (e.g. one that
    // timed-out). See m_last_request_sent_nonce for details.
    dout(10) << fmt::format(
		    "stale reservation response from {} with reservation_nonce "
		    "{} vs. expected {} (e:{})",
		    from, msg.reservation_nonce, m_last_request_sent_nonce,
		    msg.map_epoch)
	     << dendl;
    return false;
  }

  // 序号检查通过即按拒绝结算，来源检查只决定能否缩小释放范围。
  log_failure_and_duration(m_perf_indices.rsv_rejected_cnt);

  // we should never see a rejection carrying a valid
  // reservation nonce - arriving while we have no pending requests
  // 只有缺少有效序号的兼容消息允许在跟踪范围为空时到达。
  ceph_assert(get_last_sent().has_value() || msg.reservation_nonce == 0);

  // verify that the denial is from the peer we expected. If not?
  // There is no known scenario in which this can happen, but if it does -
  // we should treat it as though the *correct* peer has rejected the request,
  // but remember to release that peer, too.
  // 预期分片明确拒绝时只排除它，保留此前已授权的全部分片。
  if (is_msg_source_correct(from)) {
    m_next_to_request--;  // no need to release this one
  } else {
    // 来源不符时无法确定预期分片是否占用资源，保留末项并告警。
    m_osds->clog->warn() << fmt::format(
	"unexpected reservation denial from {} vs the expected {} (e:{} "
	"message reservation_nonce:{})",
	from, get_last_sent().value_or(pg_shard_t{}), msg.map_epoch,
	msg.reservation_nonce);
  }
  // 状态机据此延后重调度并退出 Session，由析构路径发起释放。
  return true;
}

// 从下一申请位置向前取一项，用于核对应答来源和查询预留进度。
std::optional<pg_shard_t> ReplicaReservations::get_last_sent() const
{
  // 从未申请或已清空跟踪范围时，起点之前没有可读分片。
  if (m_next_to_request == m_sorted_secondaries.cbegin()) {
    return std::nullopt;
  }
  return *(m_next_to_request - 1);
}

// 计算游标之前的项数，等待第二个副本应答时该值已是二，即使只收到一份授权。
size_t ReplicaReservations::active_requests_cnt() const
{
  return m_next_to_request - m_sorted_secondaries.cbegin();
}

std::ostream& ReplicaReservations::gen_prefix(
    std::ostream& out,
    std::string fn) const
{
  return m_pg->gen_prefix(out)
	 << fmt::format("scrubber::ReplicaReservations:{}: ", fn);
}

} // namespace Scrub
