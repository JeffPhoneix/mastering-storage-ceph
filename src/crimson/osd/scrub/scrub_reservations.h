// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <chrono>
#include <optional>
#include <string_view>
#include <vector>

#include "messages/MOSDScrubReserve.h"
#include "osd/scrubber_common.h"

#include "crimson/osd/scrub/scrub_queue.h"
#include "crimson/osd/scrub/scrub_metrics.h"
namespace crimson::osd {
  class PG;
}
namespace crimson::osd::scrub {
  class PGScrubber;
}

namespace crimson::osd::scrub {
// 使用协议定义的预约序号类型，回复须回显主端申请序号。
using reservation_nonce_t = MOSDScrubReserve::reservation_nonce_t;

/**
 * Reserving/freeing scrub resources at the replicas.
 *
 * When constructed - sends reservation requests to the acting_set OSDs, one
 * by one.
 * Once a replica's OSD replies with a 'grant'ed reservation, we send a
 * reservation request to the next replica.
 * A rejection triggers a "couldn't acquire the replicas' scrub resources"
 * event. All granted reservations are released.
 *
 * Reserved replicas should be released at the end of the scrub session. The
 * one exception is if the scrub terminates upon an interval change. In that
 * scenario - the replicas discard their reservations on their own accord
 * when noticing the change in interval, and there is no need (and no
 * guaranteed way) to send them the release message.
 *
 * Timeouts:
 *
 *  Slow-Secondary Warning:
 *  Warn if a replica takes more than <conf> milliseconds to reply to a
 *  reservation request. Only one warning is issued per session.
 *
 *  Reservation Timeout:
 *  We limit the total time we wait for the replicas to respond to the
 *  reservation request. If the reservation back-and-forth does not complete
 *  within <conf> milliseconds, we give up and release all the reservations
 *  that have been acquired until that moment.
 *  (Why? because we have encountered instances where a reservation request was
 *  lost - either due to a bug or due to a network issue.)
 *
 * Keeping primary & replica in sync:
 *
 * Reservation requests may be canceled by the primary independently of the
 * replica's response. Depending on timing, a cancellation by the primary might
 * or might not be processed by a replica prior to sending a response (either
 * rejection or success).  Thus, we associate each reservation request with a
 * nonce incremented with each reservation during an interval and drop any
 * responses that do not match our current nonce.
 * This check occurs after rejecting any messages from prior intervals, so
 * reusing nonces between intervals is not a problem.  Note that epoch would
 * not suffice as it is possible for this sequence to occur several times
 * without a new map epoch.
 * Note - 'release' messages, which are not replied to by the replica,
 * do not need or use that field.
 */
// 主端会话持有的副本预约记录，按照实际成员顺序逐个请求。
class ReplicaReservations {
  // 借用所属控制器判断本轮紧急程度是否要求预约。
  crimson::osd::scrub::PGScrubber& m_scrubber;
  // 通过当前 PG 获取成员、地图版本和所属执行分片的发送服务。
  crimson::osd::PG* m_pg;

  /// shorthand for m_scrubber.get_spgid().pgid
  // 保存不含分片号的 PG 标识，发往各端时再拼接目标分片。
  const pg_t m_pgid;

  /// for dout && when queueing messages to the FSM

  /// the acting set (not including myself), sorted by pg_shard_t
  // 从有序实际成员集合排除自己，发送期间用同一份顺序定位答复。
  std::vector<pg_shard_t> m_sorted_secondaries;

  /// the next replica to which we will send a reservation request
  // 指向首个未请求成员，此前的前缀包含尚在等待答复的成员。
  std::vector<pg_shard_t>::const_iterator m_next_to_request;

  /// for logs, and for detecting slow peers
  // 最近一次提交发送的时间，只用于单个副本响应耗时。
  ScrubTimePoint m_last_request_sent_at;

  /**
   * A ref to PrimaryActive::last_request_sent_nonce.
   * Identifies a specific request sent, to verify against grant/deny
   * responses.
   * See PrimaryActive::last_request_sent_nonce for details.
   */
  // 借用主端活动状态的序号，使同一状态内后续申请可识别旧回包。
  reservation_nonce_t& m_last_request_sent_nonce;

  // 引用 PG 共用指标对象，预约代码通过去除常量限定更新计数。
  const ScrubMetrics& m_metrics;
  /// used only for the 'duration of the reservation process' perf counter.
  /// discarded once the success or failure are recorded
  // 有值表示预约仍在计时，跳过或已结算时为空。
  std::optional<ScrubTimePoint> m_process_started_at;

 public:
   // 构造即决定是否发首份申请，调用者通过最近发送目标判断是否需要等待。
   ReplicaReservations(crimson::osd::scrub::PGScrubber& scrubber,
                       reservation_nonce_t& nonce,
                       const ScrubMetrics& sm);
  // 退出时归还已申请的前缀，尚未结算的过程记作中止。
  ~ReplicaReservations();

  /**
   * The OK received from the replica (after verifying that it is indeed
   * the replica we are expecting a reply from) is noted, and triggers
   * one of two: either sending a reservation request to the next replica,
   * or notifying the scrubber that we have reserved them all.
   *
   * \returns true if there are no more replicas to send reservation requests
   * (i.e., the scrubber should proceed to the next phase), false otherwise.
   */
  // 返回真才可进入块调度，假值也可能表示已发出下一份申请。
  bool handle_reserve_grant(const MOSDScrubReserve& msg, pg_shard_t from);

  /**
   * React to an incoming reservation rejection.
   *
   * Verify that the sender of the received rejection is the replica we
   * were expecting a reply from, and that the message isn't stale (see
   * m_last_request_sent_nonce for details).
   * If a valid rejection: log it, and mark the fact that the specific peer
   * need not be released.
   *
   * Note - the actual handling of scrub session termination and of
   * releasing the reserved replicas is done by the caller (the FSM).
   *
   * Returns true if the rejection is valid, false otherwise.
   */
  // 过期序号返回假，来源异常但序号可接受的拒绝仍返回真。
  bool handle_reserve_rejection(const MOSDScrubReserve& msg, pg_shard_t from);

  /**
   * Notifies implementation that it is no longer responsible for releasing
   * tracked remote reservations.
   *
   * The intended usage is upon interval change.  In general, replicas are
   * responsible for releasing their own resources upon interval change without
   * coordination from the primary.
   *
   * Sends no messages.
   */
  // 只丢弃本地释放清单，不向副本发送消息。
  void discard_remote_reservations();

  /// the only replica we are expecting a reply from
  // 返回已申请前缀的最后一个成员，前缀为空时无值。
  std::optional<pg_shard_t> get_last_sent() const;

  /**
   * if the start time is still set, i.e. we have not yet marked
   * this as a success or a failure - log its duration as that of a failure.
   */
  // 只结算一次失败耗时，当前实现未按传入的原因编号分类。
  void log_failure_and_duration(int failure_cause_counter);

  // note: 'public', as accessed via the 'standard' dout_prefix() macro
  std::ostream& gen_prefix(std::ostream& out, std::string fn) const;

  /// The number of requests that have been sent (and not rejected) so far.
  // 统计已申请前缀长度，包含可能尚未答复的最后一项。
  size_t active_requests_cnt() const;

 private:
  /// send 'release' messages to all replicas we have managed to reserve
  // 向释放清单中的每个分片提交释放后清空记录。
  void release_all();

  /**
   * Send a reservation request to the next replica.
   * - if there are no more replicas to send requests to, return true
   */
  // 若有剩余成员就申请一个并返回假，否则记录整段预约成功。
  bool send_next_reservation_or_complete();

  /**
   * is this is a reply to our last request?
   * Checks response once against m_last_request_sent_nonce. See
   * m_last_request_sent_nonce for details.
   */
  // 兼容零序号，其他序号须匹配最近一次申请。
  bool is_reservation_response_relevant(reservation_nonce_t msg_nonce) const;

  /**
   * is this reply coming from the expected replica?
   * Now that we check the nonce before checking the sender - this
   * check should never fail.
   */
  // 核对完整来源分片是否等于最近请求的成员。
  bool is_msg_source_correct(pg_shard_t from) const;

  // ---   perf counters helpers

  /**
   * log the duration of the reservation process as that of a success.
   */
  // 累加整段成功预约的毫秒数并关闭计时。
  void log_success_and_duration();
};

} // namespace Scrub
