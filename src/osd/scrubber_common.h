// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>
#include <set>
#include <string>
#include <string_view>

#include <fmt/ranges.h>

#include "common/ceph_time.h"
#include "common/fmt_common.h"
#include "common/scrub_types.h"
#include "include/random.h" // for ceph::util::generate_random_number()
#include "include/types.h"
#include "messages/MOSDScrubReserve.h"
#include "os/ObjectStore.h"
#include "osd/osd_perf_counters.h" // for osd_counter_idx_t

#include "ECUtil.h"
#ifndef WITH_CRIMSON
#include "OpRequest.h"
#endif
namespace ceph {
class Formatter;
}

struct PGPool;
// 巡检用粗粒度实时时钟记录会话与副本预留的起止时刻。
using ScrubClock = ceph::coarse_real_clock;
// 保存该时钟上的时间点，两个时刻之差才是耗时。
using ScrubTimePoint = ScrubClock::time_point;

namespace Scrub {
  // 主分片的会话持有预留对象，按顺序向其他分片申请资源。
  class ReplicaReservations;
  // 副本状态负责跟踪尚在排队的申请与已取得的资源。
  struct ReplicaActive;
  // 每个主 PG 的巡检任务分别维护浅巡检和深巡检目标。
  class ScrubJob;
  // 调度队列按目标保存条目，出队后仍需在 PG 锁内复核状态。
  struct SchedEntry;
}

// 副本异步等待本地名额时复制请求信息，排入预留器尚未向主分片授权。
/// reservation-related data sent by the primary to the replicas,
/// and used to match the responses to the requests
struct AsyncScrubResData {
  // 标识申请资源的本地 PG 分片，预留和取消均以它为键。
  spg_t pgid;
  // 记录发起申请的主分片，实际回包发往通过区间检查后的当前主分片。
  pg_shard_t from;
  // 保存原请求的发送纪元，回调先检查区间是否仍有效，回包也沿用此值。
  epoch_t request_epoch;
  // 副本用此序号排除已取消请求的迟到回调，主分片兼容序号为零的旧回包。
  MOSDScrubReserve::reservation_nonce_t nonce;
  // 按值保存请求上下文，回调另持 PG 引用并在取得 PG 锁后向状态机交付。
  AsyncScrubResData(
      spg_t pgid,
      pg_shard_t from,
      epoch_t request_epoch,
      MOSDScrubReserve::reservation_nonce_t nonce)
      : pgid{pgid}
      , from{from}
      , request_epoch{request_epoch}
      , nonce{nonce}
  {}
  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(), "pg[{}],f:{},ep:{},n:{}", pgid, from, request_epoch, nonce);
  }
};

// 经典 OSD 的巡检友元才能构造访问凭证，凭证限制接口调用方，不负责加锁。
#ifndef WITH_CRIMSON
/// Facilitating scrub-related object access to private PG data
class ScrubberPasskey {
private:
  friend class Scrub::ReplicaReservations;
  friend struct Scrub::ReplicaActive;
  friend class PrimaryLogScrub;
  friend class PgScrubber;
  friend class ScrubBackend;
  ScrubberPasskey() {}
  ScrubberPasskey(const ScrubberPasskey&) = default;
  ScrubberPasskey& operator=(const ScrubberPasskey&) = delete;
};
#endif
// 调度器用一次随机抽样决定本轮是否让遵守退避策略的目标暂缓。
/// randomly returns true with probability equal to the passed parameter
static inline bool random_bool_with_probability(double probability) {
  // 严格小于才触发，概率为零时不会随机退避。
  return (ceph::util::generate_random_number<double>(0.0, 1.0) < probability);
}
namespace Scrub {
// 高优先级事件重新排队时至少采用客户端操作的优先级，低档沿用原值。
/// high/low OP priority
enum class scrub_prio_t : bool { low_priority = false, high_priority = true };

// 同一映射区间内也可能多次启动副本扫描，排队事件须同时核对区间与激活令牌。
/// Identifies a specific scrub activation within an interval,
/// see ScrubPGgIF::m_current_token
using act_token_t = uint32_t;

// 每轮调度采集一次本地限制，各目标按紧急程度选择需要遵守的条件。
/// "environment" preconditions affecting which PGs are eligible for scrubbing
/// (note: struct size should be kept small, as it is copied around)
struct OSDRestrictions {
  /// high local OSD concurrency. Thus - only high priority scrubs are allowed
  // 本地巡检名额已满，受并发上限约束的目标暂不出队。
  bool max_concurrency_reached{false};

  /// rolled a dice, and decided not to scrub in this tick
  // 仅在本地并发未满时抽取，本轮跳过遵守随机退避的目标。
  bool random_backoff_active{false};

  /// the CPU load is high. No regular scrubs are allowed.
  // 当前负载未通过检查，限制需要考虑负载的巡检。
  bool cpu_overloaded:1{false};

  /// long snap-trimming queues.
  // 全 OSD 的快照清理队列总量严格超过正阈值时置位，阈值为零则关闭此限制。
  bool overload_of_snap_trimming:1{false};

  /// outside of allowed scrubbing hours/days
  // 当前日期或时段不允许常规巡检，紧急目标可按策略豁免。
  bool restricted_time:1{false};

  /// the OSD is performing a recovery & osd_scrub_during_recovery is 'false'
  // 恢复正在进行且配置不允许同时巡检时，过滤受此限制的目标。
  bool recovery_in_progress:1{false};
};
// 限制按值传递的环境快照大小，新增条件也须满足此约束。
static_assert(sizeof(Scrub::OSDRestrictions) <= sizeof(uint32_t));

// PG 在锁内合并集群标志、池标志和后端能力，供本次会话选择参数。
/// concise passing of PG state affecting scrub to the
/// scrubber at the initiation of a scrub
struct ScrubPGPreconds {
  // 集群或池设置禁止浅巡检标志时为假，仅约束遵守该标志的目标。
  bool allow_shallow{true};
  // 深巡检单独检查禁止深巡检标志，不从浅巡检许可推导。
  bool allow_deep{true};
  // 自动修复配置和后端支持必须同时成立，具体是否修复还取决于巡检结果。
  bool can_autorepair{false};
};
// PG 的启动条件也须能放入四字节以内。
static_assert(sizeof(Scrub::ScrubPGPreconds) <= sizeof(uint32_t));

// 调度器每轮只尝试一个出队目标，失败时由相应路径决定如何重新入队。
/// possible outcome when trying to select a PG and scrub it
enum class schedule_result_t {
  // 已把启动事件交给 OSD 队列，尚不能推断副本已授权或扫描已完成。
  scrub_initiated,	    // successfully started a scrub
  // 失败限于当前目标，例如 PG 未清洁或正在等待快照清理名额。
  target_specific_failure,  // failed to scrub this specific target
  // 本地名额预留失败会推迟该 PG 的巡检，其他目标也可能受同一资源限制。
  osd_wide_failure	    // failed to scrub any target
};

// 分别记录最早允许启动的时刻和排队比较所用的原定时刻。
/// a collection of the basic scheduling information of a scrub target:
/// target time to scrub, and the 'not before'.
struct scrub_schedule_t {
  /**
   * the time at which we are allowed to start the scrub. Never
   * decreasing after 'scheduled_at' is set.
   */
  // 初值让目标暂不可选，失败重试从当前时间和已有门槛的较晚者再加延时。
  utime_t not_before{utime_t::max()};

  /**
   * the 'scheduled_at' is the time at which we intended the scrub to be scheduled.
   * For periodic (regular) scrubs, it is set to the time of the last scrub
   * plus the scrub interval (plus some randomization). Priority scrubs
   * have their own specific rules for the target time. E.g.:
   * - for operator-initiated scrubs: 'target' is set to 'scrub_must_stamp';
   * - same for re-scrubbing (deep scrub after a shallow scrub that ended with
   *   errors;
   * - when requesting a scrub after a repair (the highest priority scrub):
   *   the target is set to '0' (beginning of time);
   */
  // 保存原定巡检时间，失败推迟准入时仍可按原计划比较先后。
  utime_t scheduled_at{utime_t::max()};

  // 调度器先筛掉尚未到期的目标，再比较同等准入状态的计划。
  std::partial_ordering operator<=>(const scrub_schedule_t& rhs) const
  {
    // when compared - the 'not_before' is ignored, assuming
    // we never compare jobs with different eligibility status.
    // 两项计划即使重试门槛不同，原定时间相同也会在排序中等价。
    return scheduled_at <=> rhs.scheduled_at;
  };

  // 默认相等比较同时检查两个时间字段，比上面的排序等价条件更严格。
  bool operator==(const scrub_schedule_t& rhs) const = default;
};

}  // namespace Scrub

namespace fmt {
template <>
struct formatter<Scrub::ScrubPGPreconds> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const Scrub::ScrubPGPreconds& conds, FormatContext& ctx) const
  {
    return fmt::format_to(
	ctx.out(), "allowed(shallow/deep):{:1}/{:1},can-autorepair:{:1}",
	conds.allow_shallow, conds.allow_deep, conds.can_autorepair);
  }
};

template <>
struct formatter<Scrub::OSDRestrictions> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const Scrub::OSDRestrictions& conds, FormatContext& ctx) const {
    return fmt::format_to(
	ctx.out(), "<{}.{}.{}.{}.{}.{}>",
	conds.max_concurrency_reached ? "max-scrubs" : "",
	conds.random_backoff_active ? "backoff" : "",
	conds.cpu_overloaded ? "high-load" : "",
	conds.overload_of_snap_trimming ? "trim-overload" : "",
	conds.restricted_time ? "time-restrict" : "",
	conds.recovery_in_progress ? "recovery" : "");
  }
};

template <>
struct formatter<Scrub::scrub_schedule_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const Scrub::scrub_schedule_t& sc, FormatContext& ctx) const {
    return fmt::format_to(
	ctx.out(), "nb:{:s}(at:{:s})", sc.not_before, sc.scheduled_at);
  }
};

}  // namespace fmt
namespace Scrub {

// 记录最近一次调度受阻的原因，重新排队时据此选择以秒计的延迟配置。
/**
 * the result of the last attempt to schedule a scrub for a specific PG.
 * The enum value itself is mostly used for logging purposes.
 */
enum class delay_cause_t {
  // 本次尝试没有需要记录的阻碍。
  none,		    ///< scrub attempt was successful
  // 副本拒绝预留后退出本次会话，按默认延迟重试。
  replicas,	    ///< failed to reserve replicas
  // 当前级别受禁止巡检标志限制，仅推迟受影响的目标。
  flags,	    ///< noscrub or nodeep-scrub
  // PG 尚未清洁时按状态重试间隔推迟巡检。
  pg_state,	    ///< not active+clean
  // 本 PG 已在清理快照或等待清理名额，与全 OSD 队列超限分开判断。
  snap_trimming,    ///< snap-trimming is in progress
  // 表示时间窗口或负载限制，调度初筛也可直接跳过目标。
  restricted_time,  ///< time restrictions or busy CPU
  // 出队后本地预留仍可能失败，重试使用默认间隔。
  local_resources,  ///< too many scrubbing PGs
  // 未细分原因的中止沿用通用重试间隔。
  aborted,	    ///< scrub was aborted w/ unspecified reason
  // 映射区间切换使本轮失效，按新区间重试配置安排后续尝试。
  interval,	    ///< the interval had ended mid-scrub
  // 记录所选巡检模式与当前许可不符的情况。
  scrub_params,     ///< the specific scrub type is not allowed
  // 区分管理员主动终止和运行中自行中止。
  operator_abort    ///< operator-requested abort
};
}  // namespace Scrub

namespace fmt {
// clang-format off
template <>
struct formatter<Scrub::delay_cause_t> : ::fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(Scrub::delay_cause_t cause, FormatContext& ctx) const
  {
    using enum Scrub::delay_cause_t;
    std::string_view desc;
    switch (cause) {
      case none:                desc = "ok"; break;
      case replicas:            desc = "replicas"; break;
      case flags:               desc = "noscrub"; break;
      case pg_state:            desc = "pg-state"; break;
      case snap_trimming:       desc = "snap-trim"; break;
      case restricted_time:     desc = "time/load"; break;
      case local_resources:     desc = "local-cnt"; break;
      case aborted:             desc = "aborted"; break;
      case interval:            desc = "interval"; break;
      case scrub_params:        desc = "scrub-mode"; break;
      case operator_abort:      desc = "operator-abort"; break;
      // better to not have a default case, so that the compiler will warn
    }
    return ::fmt::formatter<string_view>::format(desc, ctx);
  }
};
// clang-format on
}  // namespace fmt


namespace Scrub {

// 经典 OSD 的巡检后端通过下列接口读取池配置、主分片和 PG 信息，修复时把坏分片及对象版本交给恢复状态机。
// 比对大小时按分片和旧版纠删码布局折算落盘字节数，不能成为主分片的旧副本不作为权威来源。
// 纠删码校验需先确认元数据要求、可解码分片及插件校验和能力，再按条带布局选择编码或重建路径。
#ifndef WITH_CRIMSON
/// PG services used by the scrubber backend
struct PgScrubBeListener {
  virtual ~PgScrubBeListener() = default;

  virtual const PGPool& get_pgpool() const = 0;
  virtual pg_shard_t get_primary() const = 0;
  virtual void force_object_missing(ScrubberPasskey,
                                    const std::set<pg_shard_t>& peer,
                                    const hobject_t& oid,
                                    eversion_t version) = 0;
  virtual const pg_info_t& get_pg_info(ScrubberPasskey) const = 0;

  // query the PG backend for the on-disk size of an object
  virtual uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool object_is_legacy_ec) const = 0;

  // used to verify our "cleanliness" before scrubbing
  virtual bool is_waiting_for_unreadable_object() const = 0;

  // A non-primary shard is one which can never become primary. It may
  // have an old version and cannot be considered authoritative.
  virtual bool get_is_nonprimary_shard(const pg_shard_t &pg_shard) const = 0;

  // hinfo objects are not used for some EC configurations. Do not raise scrub
  // errors on hinfo if they should not exist.
  virtual bool get_is_hinfo_required() const = 0;

  // If true, the EC optimisations have been enabled.
  virtual bool get_is_ec_optimized() const = 0;

  // If true, EC can decode all shards using the available shards
  virtual bool ec_can_decode(const shard_id_set& available_shards) const = 0;

  // Returns a map of the data + encoded parity shards when supplied with
  // a bufferlist containing the data shards
  virtual shard_id_map<bufferlist> ec_encode_acting_set(
      const bufferlist& in_bl) const = 0;

  // Returns a map of all shards when given a map with missing shards that need
  // to be decoded
  virtual shard_id_map<bufferlist> ec_decode_acting_set(
      const shard_id_map<bufferlist>& shard_map, int chunk_size) const = 0;

  // If true, the EC profile supports passing CRCs through the EC plugin encode
  // and decode functions to get a resulting CRC that is the same as if you were
  // to encode or decode the data and take the CRC of the resulting shards
  virtual bool get_ec_supports_crc_encode_decode() const = 0;

  // Returns the stripe_info_t used by the PG in EC
  virtual ECUtil::stripe_info_t get_ec_sinfo() const = 0;
};
#endif
// defining a specific subset of performance counters. Each of the members
// is set to (the index of) the corresponding performance counter.
// Separate sets are used for replicated and erasure-coded pools.
struct ScrubCounterSet {
  osd_counter_idx_t getattr_cnt; ///< get_attr calls count
  osd_counter_idx_t stats_cnt;  ///< stats calls count
  osd_counter_idx_t read_cnt;   ///< read calls count
  osd_counter_idx_t read_bytes;  ///< total bytes read
  osd_counter_idx_t omapgetheader_cnt; ///< omap get header calls count
  osd_counter_idx_t omapgetheader_bytes;  ///< bytes read by omap get header
  osd_counter_idx_t omapget_cnt;  ///< omap get calls count
  osd_counter_idx_t omapget_bytes;  ///< total bytes read by omap get
  osd_counter_idx_t started_cnt; ///< the number of times we started a scrub
  osd_counter_idx_t active_started_cnt; ///< scrubs that got past reservation
  osd_counter_idx_t successful_cnt; ///< successful scrubs count
  osd_counter_idx_t successful_elapsed; ///< time to complete a successful scrub
  osd_counter_idx_t failed_cnt; ///< failed scrubs count
  osd_counter_idx_t failed_elapsed; ///< time from start to failure
  osd_counter_idx_t write_intersects; ///< client write op intersects chunk range
  osd_counter_idx_t write_blocked; ///< write op did not preempt the scrub
  // reservation process related:
  osd_counter_idx_t rsv_successful_cnt; ///< completed reservation processes
  osd_counter_idx_t rsv_successful_elapsed; ///< time to all-reserved
  osd_counter_idx_t rsv_aborted_cnt; ///< failed due to an abort
  osd_counter_idx_t rsv_rejected_cnt; ///< 'rejected' response
  osd_counter_idx_t rsv_skipped_cnt; ///< high-priority. No reservation
  osd_counter_idx_t rsv_failed_elapsed; ///< time for reservation to fail
  osd_counter_idx_t rsv_secondaries_num; ///< number of replicas (EC or rep)
};

}  // namespace Scrub

// 经典 OSD 的 PG 通过下列接口驱动巡检，启动入队、资源授权、分块扫描和会话清理各有独立的完成条件。
// 主分片等本地已应用版本追上当前块要求后才推进扫描，发出副本请求时先登记待收分片。
// 本地扫描图就绪且待收集合清空后才可比较，被写入抢占的块会重新调度。
// 摘要更新全部返回后才转到下一块，末块则排入结束事件，清理期间仍须阻止重复启动。
// 会话退出时在 PG 锁内释放本地名额、唤醒等待者并重置扫描状态，清除排队标志时通知快照清理器。
// 区间内的写入若能抢占就放开当前块，已被抢占时也可继续，只有无法抢占且仍在扫描时才阻塞。
// 主分片只为扫描起点之前的对象补记统计变化，后面的对象在扫描到时再计入。
// 清除错误记录时由事务完成回调持有存储对象，修复后的深巡检则等恢复完成通知再按需入队。
#ifndef WITH_CRIMSON
/**
 *  The interface used by the PG when requesting scrub-related info or services
 */
struct ScrubPgIF {

  virtual ~ScrubPgIF() = default;

  friend std::ostream& operator<<(std::ostream& out, const ScrubPgIF& s) {
    return s.show_concise(out);
  }

  virtual std::ostream& show_concise(std::ostream& out) const = 0;

  // --------------- triggering state-machine events:

  virtual void initiate_regular_scrub(epoch_t epoch_queued) = 0;

  virtual void send_scrub_resched(epoch_t epoch_queued) = 0;

  virtual void active_pushes_notification(epoch_t epoch_queued) = 0;

  virtual void update_applied_notification(epoch_t epoch_queued) = 0;

  virtual void digest_update_notification(epoch_t epoch_queued) = 0;

  virtual void send_scrub_unblock(epoch_t epoch_queued) = 0;

  virtual void send_replica_maps_ready(epoch_t epoch_queued) = 0;

  virtual void send_replica_pushes_upd(epoch_t epoch_queued) = 0;

  virtual void send_start_replica(epoch_t epoch_queued,
				  Scrub::act_token_t token) = 0;

  virtual void send_sched_replica(epoch_t epoch_queued,
				  Scrub::act_token_t token) = 0;

  virtual void send_chunk_free(epoch_t epoch_queued) = 0;

  virtual void send_chunk_busy(epoch_t epoch_queued) = 0;

  virtual void send_local_map_done(epoch_t epoch_queued) = 0;

  virtual void send_get_next_chunk(epoch_t epoch_queued) = 0;

  virtual void send_scrub_is_finished(epoch_t epoch_queued) = 0;

  virtual void send_granted_by_reserver(const AsyncScrubResData& req) = 0;

  virtual void on_applied_when_primary(const eversion_t& applied_version) = 0;

  // --------------------------------------------------

  [[nodiscard]] virtual bool are_callbacks_pending() const = 0;	 // currently
								 // only used
								 // for an
								 // assert

  /**
   * the scrubber is marked 'active':
   * - for the primary: when all replica OSDs grant us the requested resources
   * - for replicas: upon receiving the scrub request from the primary
   */
  [[nodiscard]] virtual bool is_scrub_active() const = 0;

  /**
   * 'true' until after the FSM processes the 'scrub-finished' event,
   * and scrubbing is completely cleaned-up.
   *
   * In other words - holds longer than is_scrub_active(), thus preventing
   * a rescrubbing of the same PG while the previous scrub has not fully
   * terminated.
   */
  [[nodiscard]] virtual bool is_queued_or_active() const = 0;

  /**
   * Manipulate the 'scrubbing request has been queued, or - we are
   * actually scrubbing' Scrubber's flag
   *
   * clear_queued_or_active() will also restart any blocked snaptrimming.
   */
  virtual void set_queued_or_active() = 0;
  virtual void clear_queued_or_active() = 0;

  /// are we waiting for resource reservation grants form our replicas?
  [[nodiscard]] virtual bool is_reserving() const = 0;

  /// handle a message carrying a replica map
  virtual void map_from_replica(OpRequestRef op) = 0;

  virtual void replica_scrub_op(OpRequestRef op) = 0;

  /**
   * attempt to initiate a scrub session.
   * param s_or_d: the scrub level to start. This identifies the specific
   *   target to be scrubbed.
   * @param osd_restrictions limitations on the types of scrubs that can
   *   be initiated on this OSD at this time.
   * @param preconds the PG state re scrubbing at the time of the request,
   *   affecting scrub parameters.
   * @param requested_flags the set of flags that determine the scrub type
   *   and attributes (to be removed in the next iteration).
   * @return the result of the scrub initiation attempt. A success,
   *   or either a failure due to the specific PG, or a failure due to
   *   external reasons.
   */
  virtual Scrub::schedule_result_t start_scrub_session(
      scrub_level_t s_or_d,
      Scrub::OSDRestrictions osd_restrictions,
      Scrub::ScrubPGPreconds pg_cond) = 0;

  virtual void set_op_parameters(Scrub::ScrubPGPreconds pg_cond) = 0;

  /// stop any active scrubbing (on interval end) and unregister from
  /// the OSD scrub queue
  virtual void on_new_interval() = 0;

  /// we are peered as primary, and the PG is active and clean
  /// Scrubber's internal FSM should be ActivePrimary
  virtual void on_primary_active_clean() = 0;

  /// we are peered as a replica
  virtual void on_replica_activate() = 0;

  virtual void handle_query_state(ceph::Formatter* f) = 0;

  virtual pg_scrubbing_status_t get_schedule() const = 0;

  // // perform 'scrub'/'deep_scrub' asok commands

  /// ... by faking the "last scrub" stamps
  virtual void on_operator_periodic_cmd(
    ceph::Formatter* f,
    scrub_level_t scrub_level,
    int64_t offset) = 0;

  /// ... by requesting an "operator initiated" scrub
  virtual void on_operator_forced_scrub(
    ceph::Formatter* f,
    scrub_level_t scrub_level) = 0;

  /// abort an ongoing scrub, and cancel any pending operator scrub request
  virtual void on_operator_abort_scrub(
    ceph::Formatter* f) = 0;

  virtual void dump_scrubber(ceph::Formatter* f) const = 0;

  /**
   * Return true if soid is currently being scrubbed and pending IOs should
   * block. May have a side effect of preempting an in-progress scrub -- will
   * return false in that case.
   *
   * @param soid object to check for ongoing scrub
   * @return boolean whether a request on soid should block until scrub
   * completion
   */
  virtual bool write_blocked_by_scrub(const hobject_t& soid) = 0;

  /// Returns whether any objects in the range [begin, end] are being scrubbed
  virtual bool range_intersects_scrub(const hobject_t& start,
				      const hobject_t& end) = 0;

  /// the op priority, taken from the primary's request message
  virtual Scrub::scrub_prio_t replica_op_priority() const = 0;

  /// the priority of the on-going scrub (used when requeuing events)
  virtual unsigned int scrub_requeue_priority(
    Scrub::scrub_prio_t with_priority) const = 0;
  virtual unsigned int scrub_requeue_priority(
    Scrub::scrub_prio_t with_priority,
    unsigned int suggested_priority) const = 0;

  virtual void add_callback(Context* context) = 0;

  /// add to scrub statistics, but only if the soid is below the scrub start
  virtual void stats_of_handled_objects(const object_stat_sum_t& delta_stats,
					const hobject_t& soid) = 0;

  /**
   * clears both internal scrub state, and some PG-visible flags:
   * - the two scrubbing PG state flags;
   * - primary/replica scrub position (chunk boundaries);
   * - primary/replica interaction state;
   * - the backend state
   * Also runs pending callbacks, and clears the active flags.
   * Does not try to invoke FSM events.
   */
  virtual void clear_pgscrub_state() = 0;

  virtual void cleanup_store(ObjectStore::Transaction* t) = 0;

  virtual bool get_store_errors(const scrub_ls_arg_t& arg,
				scrub_ls_result_t& res_inout) const = 0;

  /**
   * force a periodic 'publish_stats_to_osd()' call, to update scrub-related
   * counters and statistics.
   */
  virtual void update_scrub_stats(
    ceph::coarse_real_clock::time_point now_is) = 0;

  /**
   * Recalculate scrub (both deep & shallow) schedules
   *
   * Dequeues the scrub job, and re-queues it with the new schedule.
   */
  virtual void update_scrub_job() = 0;

  virtual scrub_level_t scrub_requested(
      scrub_level_t scrub_level,
      scrub_type_t scrub_type) = 0;

  /**
   * let the scrubber know that a recovery operation has completed.
   * This might trigger an 'after repair' scrub.
   */
  virtual void recovery_completed() = 0;

  /**
   * m_after_repair_scrub_required is set, and recovery_complete() is
   * expected to trigger a deep scrub
   */
  virtual bool is_after_repair_required() const = 0;


  // --------------- reservations -----------------------------------

  /**
   * route incoming replica-reservations requests/responses to the
   * appropriate handler.
   * As the ReplicaReservations object is to be owned by the ScrubMachine, we
   * send all relevant messages to the ScrubMachine.
   */
  virtual void handle_scrub_reserve_msgs(OpRequestRef op) = 0;

  // --------------- debugging via the asok ------------------------------

  virtual int asok_debug(std::string_view cmd,
			 std::string param,
			 Formatter* f,
			 std::stringstream& ss) = 0;
};
#endif

#ifdef WITH_CRIMSON
namespace crimson::osd::scrub {
using namespace ::Scrub;
}
#endif
