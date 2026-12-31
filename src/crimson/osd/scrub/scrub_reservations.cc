// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrub_reservations.h"

#include <span>

#include "common/ceph_time.h"
#include "common/debug.h"
#include "crimson/common/log.h"
#include "crimson/osd/scrub/pg_scrubber.h"
#include "crimson/osd/osd.h"
#include "crimson/osd/pg.h"
#include "osd/osd_types_fmt.h"


using namespace crimson::osd::scrub;
SET_SUBSYS(osd);
#define CRIMSON_LOG_PREFIX(...) LOG_PREFIX(__VA_ARGS__)
#define CRIMSON_DEBUG(...) DEBUG(__VA_ARGS__)
#define CRIMSON_INFO(...) INFO(__VA_ARGS__)
#define CRIMSON_CLOG_ERROR() m_pg->get_clog_error()
#define CRIMSON_CLOG_WARN() m_pg->get_clog_warn()
using namespace std::chrono;
using namespace std::chrono_literals;

namespace crimson::osd::scrub {
// 主端进入预约阶段时建立本轮有序副本清单。
ReplicaReservations::ReplicaReservations(
  PGScrubber& scrubber,
  reservation_nonce_t& nonce,
  const ScrubMetrics& sm)
  : m_scrubber{scrubber}
  , m_pg{&m_scrubber.get_pg()}
  , m_pgid{m_scrubber.get_pg_id().pgid}
  // 按引用保留序号，递增结果会写回主端活动状态。
  , m_last_request_sent_nonce{nonce}
  , m_metrics{sm}
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::ReplicaReservations");
  // 取当前 PG 实际成员的有序快照。
  auto acting = m_pg->get_acting_shards();
  // 按成员数预留空间，填完清单后才保存迭代器。
  m_sorted_secondaries.reserve(acting.size());
  // 保持集合原有顺序，后续一次只向一个副本申请。
  std::copy_if(
    acting.cbegin(), acting.cend(), std::back_inserter(m_sorted_secondaries),
    [whoami = m_pg->get_pg_whoami()](const pg_shard_t& shard) {
      // 排除主端自己，本地名额已由启动路径单独申请。
      return shard != whoami;
    });
  // Set the number of secondaries in metrics
  // 记录候选副本数，即使本次策略最终跳过预约也会更新。
  const_cast<ScrubMetrics&>(m_metrics).set_rsv_secondaries_num(m_sorted_secondaries.size());

  // 初始已申请前缀为空。
  m_next_to_request = m_sorted_secondaries.cbegin();
  // 依据活动目标的紧急程度决定是否需要远端名额。
  if (m_scrubber.is_reservation_required()) {
    // 整段计时从首个请求之前开始，包含逐个等待的时间。
    m_process_started_at = ScrubClock::now();
    // 无副本时在此直接结算成功，外层通过空发送记录推进。
    send_next_reservation_or_complete();
  } else {
    CRIMSON_DEBUG("high-priority scrub - no reservations needed");
    // 免预约只计跳过，未启动的计时不会在析构时被算作中止。
    const_cast<ScrubMetrics&>(m_metrics).inc_rsv_skipped();
  }
}
// 会话退出时将释放请求发给已申请的副本。
void ReplicaReservations::release_all()
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::release_all");
  // 仅遍历游标前缀，最后一项即使还在排队也需要取消。
  std::span<const pg_shard_t> replicas{
      m_sorted_secondaries.cbegin(), m_next_to_request};
  CRIMSON_DEBUG("releasing {}", replicas);
  // 释放使用此刻的地图版本，无需保存各次申请的版本。
  epoch_t epoch = m_pg->get_osdmap_epoch();

  // send 'release' messages to all replicas we have managed to reserve
  // 每个已申请成员单独收到针对其 PG 分片的释放请求。
  for (const auto& peer : replicas) {
    // 释放消息使用零序号，不再等待授权匹配。
    auto m = make_message<MOSDScrubReserve>(
      spg_t{m_pgid, peer.shard}, epoch, MOSDScrubReserve::RELEASE,
      m_pg->get_pg_whoami(), 0);
    // 将消息移交分片服务，不等待对端实际归还名额。
    std::ignore = m_pg->get_shard_services().send_to_osd(peer.osd, std::move(m), epoch);
  }

  // 清空已处理的成员并重新绑定迭代器，避免析构再次发送。
  m_sorted_secondaries.clear();
  m_next_to_request = m_sorted_secondaries.cbegin();
}

// 在调用者已解除远端释放责任时仅丢弃本地记录。
void ReplicaReservations::discard_remote_reservations()
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::discard_remote_reservations");
  CRIMSON_DEBUG("reset w/o issuing messages");
  // 清空清单使以后释放的前缀为空，计时状态独立保留。
  m_sorted_secondaries.clear();
  m_next_to_request = m_sorted_secondaries.cbegin();
}

// 所有必要的远端名额已取得，结算整段耗时。
void ReplicaReservations::log_success_and_duration()
{
  // 成功必须对应一次已启动且尚未结算的预约。
  ceph_assert(m_process_started_at.has_value());
  // 从整轮申请起点计算，区别于最后一份请求的响应时间。
  auto logged_duration = ScrubClock::now() - m_process_started_at.value();
  // For Crimson, use metrics instead of perf counters
  // inc_rsv_successful handles both count and elapsed time
  // 截断为整毫秒后同时累计成功次数和时长。
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(logged_duration).count();
  const_cast<ScrubMetrics&>(m_metrics).inc_rsv_successful(elapsed_ms);
  // Note: Seastar metrics don't use histograms like classic OSD perf counters
  // 清除计时起点，析构时不再判作中止。
  m_process_started_at.reset();
}

// 为拒绝或提前退出结算失败耗时，原因计数由调用处另记。
void ReplicaReservations::log_failure_and_duration(int failure_cause_counter)
{
  // 未开始或已经结算时不重复计入失败时长。
  if (!m_process_started_at.has_value()) {
    // outcome (success/failure) already logged
    return;
  }
  // 从预约开始算到失败处理时刻。
  auto logged_duration = ScrubClock::now() - m_process_started_at.value();
  // For Crimson, use metrics instead of perf counters
  // 只累计整毫秒，传入的原因编号在此未使用。
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(logged_duration).count();
  const_cast<ScrubMetrics&>(m_metrics).inc_rsv_failed(elapsed_ms);
  // failure_cause_counter is handled separately by caller
  // 先结束计时，防止同一次拒绝在析构时再按中止结算。
  m_process_started_at.reset();
}

// 由外层会话销毁预约记录时统一归还副本资源。
ReplicaReservations::~ReplicaReservations()
{
  // 无论是否集齐授权都释放已申请的前缀。
  release_all();
  // For Crimson, track aborted count separately
  // 仍在计时说明既未全部获准也未经拒绝路径结算。
  if (m_process_started_at.has_value()) {
    // 将提前退出的等待时间并入失败耗时。
    log_failure_and_duration(0);  // log duration
    // 单独增加中止次数，与显式拒绝区分。
    const_cast<ScrubMetrics&>(m_metrics).inc_rsv_aborted();
  }
}

// 先用请求序号排除与最近申请无关的回复。
bool ReplicaReservations::is_reservation_response_relevant(
    reservation_nonce_t msg_nonce) const
{
  // 零序号兼容旧消息，只能再靠来源判断。
  return (msg_nonce == 0) || (msg_nonce == m_last_request_sent_nonce);
}

// 按请求顺序核实答复者的完整分片身份。
bool ReplicaReservations::is_msg_source_correct(pg_shard_t from) const
{
  // 当前唯一可能等待的成员位于游标前一位。
  const auto exp_source = get_last_sent();
  // 未发过申请时任何来源都无法匹配。
  return exp_source && from == *exp_source;
}

// 收到授权后先核对序号与来源，再决定是否续发。
bool ReplicaReservations::handle_reserve_grant(
    const MOSDScrubReserve& msg,
    pg_shard_t from)
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::handle_reserve_grant");
  // 非零旧序号不改变游标，也不结算本轮计时。
  if (!is_reservation_response_relevant(msg.reservation_nonce)) {
    // this is a stale response to a previous request (e.g. one that
    // timed-out). See m_last_request_sent_nonce for details.
    CRIMSON_INFO("stale reservation response from {} with nonce {} vs. "
     "expected {} (e:{})",
     from, msg.reservation_nonce, m_last_request_sent_nonce,
     msg.map_epoch);

    return false;
  }

  // verify that the grant is from the peer we expected. If not?
  // for now - abort the OSD. There is no known scenario in which a
  // grant message with a correct nonce can arrive from the wrong peer.
  // (we would not abort for arriving messages with nonce 0, as those
  // are legacy messages, for which the nonce was not verified).
  // 序号可接受仍需检查是否来自刚申请的副本。
  if (!is_msg_source_correct(from)) {
    const auto error_text = fmt::format(
      "unexpected reservation grant from {} vs. the expected {} (e:{} "
      "message nonce:{})",
      from, get_last_sent().value_or(pg_shard_t{}), msg.map_epoch,
      msg.reservation_nonce);
    CRIMSON_INFO("{}", error_text.c_str());
    // 非零序号匹配却来源错误视为协议异常，记错并终止进程。
    if (msg.reservation_nonce != 0) {
      CRIMSON_CLOG_ERROR() << error_text;
      ceph_abort_msg(error_text.c_str());
    }
    // 零序号无法排除历史授权，来源不符时仅忽略。
    return false;
  }

  // 单个副本的响应耗时从最近一次发送算起。
  auto elapsed = ScrubClock::now() - m_last_request_sent_at;
  CRIMSON_DEBUG(
		  "(e:{} nonce:{}) granted by {} ({} of {}) in {}ms",
		  msg.map_epoch, msg.reservation_nonce, from,
		  active_requests_cnt(), m_sorted_secondaries.size(),
		  duration_cast<milliseconds>(elapsed).count());

  // 只有已无下一个成员时才返回真，允许主端开始块调度。
  return send_next_reservation_or_complete();
}

// 推进串行预约，区分等待下一份回复和整个过程完成。
bool ReplicaReservations::send_next_reservation_or_complete()
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::send_next_reservation_or_complete");
  // 在构造时清单为空或最后一份授权到达时成立。
  if (m_next_to_request == m_sorted_secondaries.cend()) {
    // granted by all replicas
    CRIMSON_DEBUG("remote reservation complete");
    // 结算一次整段成功耗时，远端名额仍由会话保留。
    log_success_and_duration();
    return true;  // done
  }

  // send the next reservation request
  // 本次只选游标指向的一个副本。
  const auto peer = *m_next_to_request;
  // 以发送时的地图版本构造消息并交给发送服务。
  const auto epoch = m_pg->get_osdmap_epoch();
  // 先更新共享序号，随后用同一值匹配授权或拒绝。
  m_last_request_sent_nonce++;
  // 目标使用副本分片号，来源填写当前主端身份。
  auto m = make_message<MOSDScrubReserve>(
      spg_t{m_pgid, peer.shard}, epoch, MOSDScrubReserve::REQUEST, m_pg->get_pg_whoami(),
      m_last_request_sent_nonce);
  // 提交后依靠协议回包推进，此处不等待发送完成。
  std::ignore = m_pg->get_shard_services().send_to_osd(peer.osd, std::move(m), epoch);
  // 单独记录本次发送时刻供授权到达时计算延迟。
  m_last_request_sent_at = ScrubClock::now();
  CRIMSON_DEBUG(
		  "reserving {} (the {} of {} replicas) e:{} nonce:{}",
		  *m_next_to_request, active_requests_cnt() + 1,
		  m_sorted_secondaries.size(), epoch, m_last_request_sent_nonce);

  // 从此该成员已纳入释放前缀，即便尚未收到授权。
  m_next_to_request++;
  // 留在预约阶段，最后一份请求发出也必须等答复。
  return false;
}

// 处理拒绝时先决定是否结束预约，再决定是否缩小释放范围。
bool ReplicaReservations::handle_reserve_rejection(
    const MOSDScrubReserve& msg,
    pg_shard_t from)
{
  CRIMSON_LOG_PREFIX("ReplicaReservations::handle_reserve_rejection");
  // a convenient log message for the reservation process conclusion
  // (matches the one in send_next_reservation_or_complete())
  CRIMSON_DEBUG(
		  "remote reservation failure. Rejected by {} ({})", from, msg);

  // 非零序号过期时保留原等待状态和清单。
  if (!is_reservation_response_relevant(msg.reservation_nonce)) {
    // this is a stale response to a previous request (e.g. one that
    // timed-out). See m_last_request_sent_nonce for details.
    CRIMSON_DEBUG(
		    "stale reservation response from {} with reservation_nonce "
		    "{} vs. expected {} (e:{})",
		    from, msg.reservation_nonce, m_last_request_sent_nonce,
		    msg.map_epoch);

    return false;
  }

  // 序号可接受就结算失败时长，此时尚未检查来源。
  log_failure_and_duration(0);  // log duration
  // 本层累计一次拒绝，状态机接受此返回值后也会递增同一指标。
  const_cast<ScrubMetrics&>(m_metrics).inc_rsv_rejected();

  // we should never see a rejection carrying a valid
  // reservation nonce - arriving while we have no pending requests
  // 带有效非零序号的答复必须对应一个已申请成员。
  ceph_assert(get_last_sent().has_value() || msg.reservation_nonce == 0);

  // verify that the denial is from the peer we expected. If not?
  // There is no known scenario in which this can happen, but if it does -
  // we should treat it as though the *correct* peer has rejected the request,
  // but remember to release that peer, too.
  // 仅当来源与最近申请一致时才确定该成员未占用名额。
  if (is_msg_source_correct(from)) {
    // 回退一位，析构只释放更早申请的成员。
    m_next_to_request--;  // no need to release this one
  } else {
    // 来源异常则保留全部释放义务并告警。
    CRIMSON_CLOG_WARN() << fmt::format(
	"unexpected reservation denial from {} vs the expected {} (e:{} "
	"message reservation_nonce:{})",
	from, get_last_sent().value_or(pg_shard_t{}), msg.map_epoch,
	msg.reservation_nonce);
  }
  // 即使来源异常也返回真，外层会结束本轮并安排重试。
  return true;
}

// 从释放前缀推导最后一次请求对应的成员。
std::optional<pg_shard_t> ReplicaReservations::get_last_sent() const
{
  // 游标位于起点时没有可安全回退的位置。
  if (m_next_to_request == m_sorted_secondaries.cbegin()) {
    return std::nullopt;
  }
  // 返回前缀末项，不要求它已经回复。
  return *(m_next_to_request - 1);
}

// 用游标距离计算仍在释放清单内的请求数。
size_t ReplicaReservations::active_requests_cnt() const
{
  // 此数量包含最后一个尚未回复的请求，不等于已授权数。
  return m_next_to_request - m_sorted_secondaries.cbegin();
}
} // namespace Scrub
