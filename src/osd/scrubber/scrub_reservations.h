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

#include "osd_scrub_sched.h"
#include "scrub_machine_lstnr.h"

namespace Scrub {

// 沿用预留消息的请求序号类型，旧版应答解码后以零表示缺少序号。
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
// 主 PG 的 Session 持有这份远端预留记录，进入实际巡检后仍需保留到会话退出。
class ReplicaReservations {
  // 从状态机监听器取得当前 PG，并按本轮目标的紧急程度决定是否请求副本。
  ScrubMachineListener& m_scrubber;
  // 借用所属 PG 读取 acting 集合和当前映射版本，并经其发送集群消息。
  PG* m_pg;

  /// shorthand for m_scrubber.get_spgid().pgid
  // 只保存各分片共用的 PG 标识，构造消息时再配上目标副本的分片号。
  const pg_t m_pgid;

  /// for dout && when queueing messages to the FSM
  // 通过 PG 所属的 OSD 服务记录整轮预留结果和异常来源。
  OSDService* m_osds;

  /// the acting set (not including myself), sorted by pg_shard_t
  // 固定本轮的副本顺序，申请和清理都沿用这份列表。
  std::vector<pg_shard_t> m_sorted_secondaries;

  /// the next replica to which we will send a reservation request
  // 游标之前是仍需发释放消息的范围，末项可能还在等待授权。
  std::vector<pg_shard_t>::const_iterator m_next_to_request;

  /// for logs, and for detecting slow peers
  // 每次请求交给发送路径后覆盖，用于计算单个副本的应答耗时。
  ScrubTimePoint m_last_request_sent_at;

  /**
   * A ref to PrimaryActive::last_request_sent_nonce.
   * Identifies a specific request sent, to verify against grant/deny
   * responses.
   * See PrimaryActive::last_request_sent_nonce for details.
   */
  // 引用外层 PrimaryActive 的序号，同一 PG 区间内重建 Session 时继续递增。
  reservation_nonce_t& m_last_request_sent_nonce;

  /// the performance counters relevant to this scrub
  // 借用会话选定的计数器索引，将成功、拒绝、跳过和中止分别记账。
  const ScrubCounterSet& m_perf_indices;

  /// used only for the 'duration of the reservation process' perf counter.
  /// discarded once the success or failure are recorded
  // 有值表示整轮预留尚未结算，跳过预留或已记录结果时为空。
  std::optional<ScrubTimePoint> m_process_started_at;

 public:
  // 策略要求预留且存在副本时立即申请首项，调用方可用 get_last_sent 判断是否需要等待。
  ReplicaReservations(
      ScrubMachineListener& scrubber,
      reservation_nonce_t& nonce,
      const ScrubCounterSet& pc);

  // 会话退出时清理仍跟踪的副本，并为尚未结算的预留补记中止。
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
  // 仅最后一份有效授权返回真，已请求下一副本或忽略应答时均返回假。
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
  // 返回真要求状态机终止本轮并延后调度，来源异常时仍保留对预期副本的释放责任。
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
  // PG 区间改变后放弃向旧集合发送释放消息，由各副本自行清理。
  void discard_remote_reservations();

  /// the only replica we are expecting a reply from
  // 返回跟踪范围的最后一个分片，范围为空时无值，不能据此判断是否已获授权。
  std::optional<pg_shard_t> get_last_sent() const;

  /**
   * if the start time is still set, i.e. we have not yet marked
   * this as a success or a failure - log its duration as that of a failure.
   */
  // 只在计时尚未结算时累加失败耗时，并递增调用方指定的原因计数器。
  void log_failure_and_duration(int failure_cause_counter);

  // note: 'public', as accessed via the 'standard' dout_prefix() macro
  std::ostream& gen_prefix(std::ostream& out, std::string fn) const;

  /// The number of requests that have been sent (and not rejected) so far.
  // 等待期间表示当前申请到第几个副本，包含已发起但尚未收到应答的那一项。
  size_t active_requests_cnt() const;

 private:
  /// send 'release' messages to all replicas we have managed to reserve
  // 对仍可能占用名额或排队的副本逐一发起释放，随后清空本地记录。
  void release_all();

  /**
   * Send a reservation request to the next replica.
   * - if there are no more replicas to send requests to, return true
   */
  // 仅在初始化或收到有效授权后调用，此时没有下一项才可判定预留成功。
  bool send_next_reservation_or_complete();

  /**
   * is this is a reply to our last request?
   * Checks response once against m_last_request_sent_nonce. See
   * m_last_request_sent_nonce for details.
   */
  // 非零序号必须与最近请求一致，零序号留给兼容路径继续检查来源。
  bool is_reservation_response_relevant(reservation_nonce_t msg_nonce) const;

  /**
   * is this reply coming from the expected replica?
   * Now that we check the nonce before checking the sender - this
   * check should never fail.
   */
  // 来源须与最近跟踪的 OSD 和分片号同时匹配。
  bool is_msg_source_correct(pg_shard_t from) const;

  // ---   perf counters helpers

  /**
   * log the duration of the reservation process as that of a success.
   */
  // 汇总整个副本序列的预留耗时，统计到此为止，后续扫描另计。
  void log_success_and_duration();
};

} // namespace Scrub
