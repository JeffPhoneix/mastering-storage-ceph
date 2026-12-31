// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// clang-format off
/*

Main Scrubber interfaces:

┌──────────────────────────────────────────────────┬────┐
│                                                  │    │
│       PG                                         │    │
│       (implements <<PgScrubBeListener>>)         │    │
│                                                  │    │
├──────────────────────────────────────────────────┘    │
│                                                       │
│       PrimaryLogPG                                    │
└──────────────────────────┬────────────────────────────┘
                           │
                           │ owns & uses
                           │
┌──────────────────────────▼────────────────────────────┐
│                   <<ScrubPgIF>>                       │
└──────────────────────────▲────────────────────────────┘
                           │
                           │ implements
                           │
┌──────────────────────────┴──────────────┬──────┐        ┌──────────────────────────────────┐
│                                         │      │        │                                  │
│       PgScrubber                        │      ├───────►│    <<ScrubMachineListener>>      │
│                                         │      │        │                                  │
│                                         │      │        └──────────────────────────────▲───┘
│                                         │      │implements                             │
│                                         │      │        ┌──────────────────────────┐   │
│                                         │      ├───────►│    <<ScrubBeListener>>   │   │
│                                         │      │        │                          │   │
├─────────────────────────────────────────┘      │        └─────────────────▲────────┘   │
│                                                │                          │            │
│       PrimaryLogScrub                          │                     uses │       uses │
│                                                │                          │            │
└─────┬──────────────────┬──────────────┬────────┘                          │            │
      │                  │              │                                   │            │
      │   owns & uses    │  owns & uses │  owns & uses                      │            │
      │                  │              │                                   │            │
      │                  │        ┌─────▼──────────────────────────┐        │            │
      │                  │        │                                ├────────┘            │
      │                  │        │    ScrubBackend                │                     │
      │                  │        │    (also uses                  │                     │
      │                  │        │     <<PgScrubBeListener>>)     │                     │
      │                  │        │                                │                     │
      │                  │        └────────────────────────────────┘                     │
      │                  │                                                               │
      │    ┌─────────────▼─────────────────────────────┐                                 │
      │    │             <<ScrubFsmIf>>                │                                 │
      │    └────────────────────▲──────────────────────┘                                 │
      │                         │                                                        │
      │                         │ implements                                             │
      │                         │                                                        │
      │    ┌────────────────────┴──────────────────────┐                                 │
      │    │                                           ├─────────────────────────────────┘
      │    │        ScrubMachine                       │
      │    │                                           │
      │    └───────────────────────────────────────────┘
      │
  ┌───▼─────────────────────────────────┐
  │                                     │
  │       Scrub::Store                  │
  │                                     │
  └─────────────────────────────────────┘

*/
// clang-format on


#include <cassert>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/config_proxy.h"
#include "common/config_cacher.h"
#include "osd/PG.h"
#include "osd/scrubber_common.h"

#include "ScrubStore.h"
#include "osd_scrub_sched.h"
#include "scrub_backend.h"
#include "scrub_machine_lstnr.h"
#include "scrub_machine_if.h"
#include "scrub_reservations.h"

namespace Scrub {
class ScrubMachine;
struct BuildMap;
class LocalResourceWrapper;


/**
 * Once all replicas' scrub maps are received, we go on to compare the maps.
 * That is - unless we we have not yet completed building our own scrub map.
 * MapsCollectionStatus combines the status of waiting for both the local map
 * and the replicas, without resorting to adding dummy entries into a list.
 */
// 主端分别跟踪本地扫描进度和各远端分片的回复。
class MapsCollectionStatus {

  // 本地构图完成或被抢占都会置位，换段不清零，不能据此判定本段图已生成。
  bool m_local_map_ready{false};
  // 每项是一个已请求但尚未核销的分片，保留纠删码分片号。
  std::vector<pg_shard_t> m_maps_awaited_for;

 public:
  // 只有本地标记已置位且所有远端请求都核销才返回真。
  [[nodiscard]] bool are_all_maps_available() const
  {
    return m_local_map_ready && m_maps_awaited_for.empty();
  }

  // 本地完成不删除任何远端等待项。
  void mark_local_map_ready() { m_local_map_ready = true; }

  // 发送前登记预期回复的分片，每次登记增加一项等待。
  void mark_replica_map_request(pg_shard_t from_whom)
  {
    m_maps_awaited_for.push_back(from_whom);
  }

  /// @returns true if indeed waiting for this one. Otherwise: an error string
  // 返回是否核销成功，失败时同时给出原因。
  auto mark_arriving_map(pg_shard_t from) -> std::tuple<bool, std::string_view>;

  // 按值返回尚未答复的分片，调用方不能修改内部等待表。
  [[nodiscard]] std::vector<pg_shard_t> get_awaited() const
  {
    return m_maps_awaited_for;
  }

  // 清理会话时一起撤销本地完成标记和远端等待项。
  void reset();

  std::string dump() const;

  friend ostream& operator<<(ostream& out, const MapsCollectionStatus& sf);
};


// links to the two sets of I/O performance counters used by PgScrubber
// (one to be used when in a replicated pool, and one for EC))
static inline constexpr ScrubCounterSet io_counters_replicated{
  .getattr_cnt = l_osd_scrub_rppool_getattr_cnt,
  .stats_cnt = l_osd_scrub_rppool_stats_cnt,
  .read_cnt = l_osd_scrub_rppool_read_cnt,
  .read_bytes = l_osd_scrub_rppool_read_bytes,
  .omapgetheader_cnt = l_osd_scrub_omapgetheader_cnt,
  .omapgetheader_bytes = l_osd_scrub_omapgetheader_bytes,
  .omapget_cnt = l_osd_scrub_omapget_cnt,
  .omapget_bytes = l_osd_scrub_omapget_bytes,
  .started_cnt = l_osd_scrub_rppool_started,
  .active_started_cnt = l_osd_scrub_rppool_active_started,
  .successful_cnt = l_osd_scrub_rppool_successful,
  .successful_elapsed = l_osd_scrub_rppool_successful_elapsed,
  .failed_cnt = l_osd_scrub_rppool_failed,
  .failed_elapsed = l_osd_scrub_rppool_failed_elapsed,
  .write_intersects = l_osd_scrub_rppool_write_intersects,
  .write_blocked = l_osd_scrub_rppool_write_blocked,
  // replica-reservation-related:
  .rsv_successful_cnt = l_osd_scrub_rppool_reserv_success,
  .rsv_successful_elapsed = l_osd_scrub_rppool_reserv_successful_elapsed,
  .rsv_aborted_cnt = l_osd_scrub_rppool_reserv_aborted,
  .rsv_rejected_cnt = l_osd_scrub_rppool_reserv_rejected,
  .rsv_skipped_cnt = l_osd_scrub_rppool_reserv_skipped,
  .rsv_failed_elapsed = l_osd_scrub_rppool_reserv_failed_elapsed,
  .rsv_secondaries_num = l_osd_scrub_rppool_reserv_secondaries_num
};

static inline constexpr ScrubCounterSet io_counters_ec{
  .getattr_cnt = l_osd_scrub_ec_getattr_cnt,
  .stats_cnt = l_osd_scrub_ec_stats_cnt,
  .read_cnt = l_osd_scrub_ec_read_cnt,
  .read_bytes = l_osd_scrub_ec_read_bytes,
  .omapgetheader_cnt = l_osd_scrub_omapgetheader_cnt,
  .omapgetheader_bytes = l_osd_scrub_omapgetheader_bytes,
  .omapget_cnt = l_osd_scrub_omapget_cnt,
  .omapget_bytes = l_osd_scrub_omapget_bytes,
  .started_cnt = l_osd_scrub_ec_started,
  .active_started_cnt = l_osd_scrub_ec_active_started,
  .successful_cnt = l_osd_scrub_ec_successful,
  .successful_elapsed = l_osd_scrub_ec_successful_elapsed,
  .failed_cnt = l_osd_scrub_ec_failed,
  .failed_elapsed = l_osd_scrub_ec_failed_elapsed,
  .write_intersects = l_osd_scrub_ec_write_intersects,
  .write_blocked = l_osd_scrub_ec_write_blocked,
  // replica-reservation-related:
  .rsv_successful_cnt = l_osd_scrub_ec_reserv_success,
  .rsv_successful_elapsed = l_osd_scrub_ec_reserv_successful_elapsed,
  .rsv_aborted_cnt = l_osd_scrub_ec_reserv_aborted,
  .rsv_rejected_cnt = l_osd_scrub_ec_reserv_rejected,
  .rsv_skipped_cnt = l_osd_scrub_ec_reserv_skipped,
  .rsv_failed_elapsed = l_osd_scrub_ec_reserv_failed_elapsed,
  .rsv_secondaries_num = l_osd_scrub_ec_reserv_secondaries_num
};
}  // namespace Scrub


/**
 * the scrub operation flags. Primary only.
 * Set at scrub start. Checked in multiple locations - mostly
 * at finish.
 */
// 保存本轮巡检的调度优先级和收尾时还需使用的决策。
struct scrub_flags_t {

  // 数值优先级供工作项重排使用，副本收到零值时另取 PG 默认值。
  unsigned int priority{0};

  /**
   * set by set_op_parameters() for deep scrubs, if the hardware
   * supports auto repairing and osd_scrub_auto_repair is enabled.
   */
  // 本轮允许尝试自动修复，超出对象数限制时仍可撤销。
  bool auto_repair{false};

  /// this flag indicates that we are scrubbing post repair to verify everything
  /// is fixed (otherwise - PG_STATE_FAILED_REPAIR will be asserted.)
  /// Update (July 2024): now reflects an 'after-repair' urgency.
  // 标记本轮用于验证此前恢复，结算时检查是否仍有错误。
  bool check_repair{false};

  /// checked at the end of the scrub, to possibly initiate a deep-scrub
  // 普通浅巡检可在异常对象数符合条件时安排深度修复。
  bool deep_scrub_on_error{false};
};

ostream& operator<<(ostream& out, const scrub_flags_t& sf);

namespace fmt {
template <>
struct formatter<scrub_flags_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const scrub_flags_t& sf, FormatContext& ctx) const
  {
    std::string txt;
    bool sep{false};
    if (sf.auto_repair) {
      txt = "auto-repair";
      sep = true;
    }
    if (sf.check_repair) {
      txt += sep ? ",check-repair" : "check-repair";
      sep = true;
    }
    if (sf.deep_scrub_on_error) {
      txt += sep ? ",deep-scrub-on-error" : "deep-scrub-on-error";
      sep = true;
    }
    return fmt::format_to(ctx.out(), "{}", txt);
  }
};
}  // namespace fmt


/**
 * The part of PG-scrubbing code that isn't state-machine wiring.
 *
 * Why the separation? I wish to move to a different FSM implementation. Thus I
 * am forced to strongly decouple the state-machine implementation details from
 * the actual scrubbing code.
 */
// 把 PG 请求、状态机动作和巡检后端接到同一份会话状态。
class PgScrubber : public ScrubPgIF,
                   public ScrubMachineListener,
                   public ScrubBeListener {
 public:
  // 由所属 PG 构造，巡检器借用 PG 和它的 OSD 服务。
  explicit PgScrubber(PG* pg);

  // 后端可直接访问巡检器内部状态，双方按会话共同使用扫描结果。
  friend class ScrubBackend;  // will be replaced by a limited interface

  //  ------------------  the I/F exposed to the PG (ScrubPgIF) -------------

  /// are we waiting for resource reservation grants form our replicas?
  // 判断主端是否仍在等待副本资源，供新请求决定能否打断预约。
  [[nodiscard]] bool is_reserving() const final;

  // 调度候选出队后在 PG 锁内尝试启动，返回值区分目标失败和本机资源不足。
  Scrub::schedule_result_t start_scrub_session(
      scrub_level_t s_or_d,
      Scrub::OSDRestrictions osd_restrictions,
      Scrub::ScrubPGPreconds pg_cond) final;

  // 启动工作项出队后按排队时的区间决定是否发起会话。
  void initiate_regular_scrub(epoch_t epoch_queued) final;

  // 将当前主端的续扫机会交还状态机。
  void send_scrub_resched(epoch_t epoch_queued) final;

  // 通知主端复查恢复推送数，不能由一次通知推断所有推送结束。
  void active_pushes_notification(epoch_t epoch_queued) final;

  // 通知等待版本的主端检查本地写入是否已经应用。
  void update_applied_notification(epoch_t epoch_queued) final;

  // 对象解除阻塞后允许当前会话重试选段。
  void send_scrub_unblock(epoch_t epoch_queued) final;

  // 摘要写入进展到达后由状态机决定是否结束本段。
  void digest_update_notification(epoch_t epoch_queued) final;

  // 收图条件满足后异步通知主端，比较前仍须检查是否被抢占。
  void send_replica_maps_ready(epoch_t epoch_queued) final;

  // 已升为主端时丢弃副本启动项，否则核对区间及非零令牌。
  void send_start_replica(epoch_t epoch_queued, Scrub::act_token_t token) final;

  // 副本分次构图沿用原令牌，已被替换的请求不能再续扫。
  void send_sched_replica(epoch_t epoch_queued, Scrub::act_token_t token) final;

  // 让副本重新检查本地推送是否排空。
  void send_replica_pushes_upd(epoch_t epoch_queued) final;
  /**
   * The PG has updated its 'applied version'. It might be that we are waiting
   * for this information: after selecting a range of objects to scrub, we've
   * marked the latest version of these objects in m_subset_last_update. We will
   * not start the map building before we know that the PG has reached this
   * version.
   */
  // 主端写入应用路径传入已应用版本，达标时才排队唤醒。
  void on_applied_when_primary(const eversion_t& applied_version) final;

  // 候选范围可用时通知状态机继续检查版本和推送。
  void send_chunk_free(epoch_t epoch_queued) final;

  // 候选范围被占用时转入等待解阻流程。
  void send_chunk_busy(epoch_t epoch_queued) final;

  // 主端本地构图结束通知与远端回包分开处理。
  void send_local_map_done(epoch_t epoch_queued) final;

  // 摘要等待结束且尚有对象时请求推进一段。
  void send_get_next_chunk(epoch_t epoch_queued) final;

  // 末段无需再等摘要时排入的结束通知，交给 WaitDigestUpdate 执行结算。
  void send_scrub_is_finished(epoch_t epoch_queued) final;

  // 用原申请携带的版本过滤异步到达的资源授权。
  void send_granted_by_reserver(const AsyncScrubResData& req) final;

  /**
   *  we allow some number of preemptions of the scrub, which mean we do
   *  not block.  Then we start to block.  Once we start blocking, we do
   *  not stop until the scrub range is completed.
   */
  // 返回真时 PG 应暂存写入，返回假也可能意味着本段已让出并需要重扫。
  bool write_blocked_by_scrub(const hobject_t& soid) final;

  /// true if the given range intersects the scrub interval in any way
  // 用可能发给副本的最远右界判断相交，覆盖抢占后缩短的范围。
  bool range_intersects_scrub(const hobject_t& start,
			      const hobject_t& end) final;

  /**
   * route incoming replica-reservations requests/responses to the
   * appropriate handler.
   * As the ReplicaReservations object is to be owned by the ScrubMachine, we
   * send all relevant messages to the ScrubMachine.
   */
  // 区分预约申请、授权、拒绝和释放，旧区间消息直接失效。
  void handle_scrub_reserve_msgs(OpRequestRef op) final;

  // managing scrub op registration

  // 持 PG 锁刷新已注册作业的两种目标并发布计划。
  void update_scrub_job() final;

  // 撤下该 PG 所有目标并停止本机重排。
  void rm_from_osd_scrubbing() final;

  // 注册主端作业并按当前历史安排巡检。
  void schedule_scrub_with_osd() final;

  // 强制请求可提升所选深度，修复请求总是使用深目标。
  scrub_level_t scrub_requested(
      scrub_level_t scrub_level,
      scrub_type_t scrub_type) final;

  // 活动时请求中止，空闲时撤销强制计划，启动过渡期可能要求重试。
  void on_operator_abort_scrub(
      ceph::Formatter* f) final;

  /**
   * let the scrubber know that a recovery operation has completed.
   * This might trigger an 'after repair' scrub.
   */
  // 当 PG 完成恢复时按保留的复查意图安排深巡检。
  void recovery_completed() final;

  // 表示仍等恢复路径触发验证，本身不表示修复成功。
  bool is_after_repair_required() const final;

  /**
   * Reserve local scrub resources (managed by the OSD)
   *
   * Fails if OSD's local-scrubs budget was exhausted
   * \returns were local resources reserved?
   */
  // 成功时持有本机并发凭据，远端资源需另行申请。
  bool reserve_local(const Scrub::SchedTarget& trgt);

  void handle_query_state(ceph::Formatter* f) final;

  pg_scrubbing_status_t get_schedule() const final;

  // 按秒回拨历史时间，让指定深度按周期规则到期。
  void on_operator_periodic_cmd(
    ceph::Formatter* f,
    scrub_level_t scrub_level,
    int64_t offset) final;

  // 直接提升指定深度的调度要求，不显式请求修复。
  void on_operator_forced_scrub(
    ceph::Formatter* f,
    scrub_level_t scrub_level) final;

  void dump_scrubber(ceph::Formatter* f) const final;

  // used if we are a replica

  // 副本从消息接收范围和策略，排入携带新令牌的扫描工作。
  void replica_scrub_op(OpRequestRef op) final;

  /// the op priority, taken from the primary's request message
  // 副本续排继承主端请求的提级类别。
  Scrub::scrub_prio_t replica_op_priority() const final
  {
    return m_replica_request_priority;
  };

  // 使用指定数值为基础，高优先级时至少提升至客户端操作级别。
  unsigned int scrub_requeue_priority(
    Scrub::scrub_prio_t with_priority,
    unsigned int suggested_priority) const final;
  /// the version that refers to m_flags.priority
  // 未指定数值时从本轮标志读取基础优先级。
  unsigned int scrub_requeue_priority(
    Scrub::scrub_prio_t with_priority) const final;

  // 移交上下文，本段比较结束或会话重置都会调用 complete(0)，零值不保证巡检成功。
  void add_callback(Context* context) final { m_callbacks.push_back(context); }

  // 检查还有没有尚未取走的完成回调。
  [[nodiscard]] bool are_callbacks_pending() const final  // used for an assert
							  // in PG.cc
  {
    return !m_callbacks.empty();
  }

  /// handle a message carrying a replica map
  // 主端仅在活动期间接收副本图，并按发送分片核销等待。
  void map_from_replica(OpRequestRef op) final;

  // 区间变化通知要求旧角色退出并释放已排队的占用。
  void on_new_interval() final;

  // 活动且干净的主 PG 通知状态机进入主端调度。
  void on_primary_active_clean() final;

  // 副本激活后才由相应状态接收资源和构图请求。
  void on_replica_activate() final;

  // 覆盖已承诺启动但尚未建立扫描后端的时间窗。
  bool is_queued_or_active() const final;

  /**
   *  add to scrub statistics, but only if the soid is below the scrub start
   */
  // 具体实现补计游标之前已扫描对象的统计变化，基类不支持直接调用。
  void stats_of_handled_objects(const object_stat_sum_t& delta_stats,
				const hobject_t& soid) override
  {
    ceph_assert(false);
  }

  /**
   * finalize the parameters of the initiated scrubbing session:
   */
  // 将准入条件和活动目标固化为本轮深度、修复策略和 PG 状态。
  void set_op_parameters(Scrub::ScrubPGPreconds pg_cond) final;

  // 把结果库清理追加到调用方事务，完成前由回调持有旧库。
  void cleanup_store(ObjectStore::Transaction* t) final;

  // 基类不提供错误列表，实际查询由主日志巡检实现接管。
  bool get_store_errors(const scrub_ls_arg_t& arg,
			scrub_ls_result_t& res_inout) const override
  {
    return false;
  }

  // 以传入的粗粒度实时时钟检查是否应发布进度。
  void update_scrub_stats(ceph::coarse_real_clock::time_point now_is) final;

  int asok_debug(std::string_view cmd,
		 std::string param,
		 Formatter* f,
		 std::stringstream& ss) override;

  int m_debug_blockrange{0};

  // --------------------------------------------------------------------------
  // the I/F used by the state-machine (i.e. the implementation of
  // ScrubMachineListener)

  LogChannelRef &get_clog() const final;
  // 取得本地 OSD 编号，用于区分服务节点。
  int get_whoami() const final;
  // 返回包含分片号的 PG 标识，供状态机定位本地成员。
  spg_t get_spgid() const final { return m_pg->get_pgid(); }
  // 返回借用的所属 PG 指针，所有权仍在调用侧。
  PG* get_pg() const final { return m_pg; }
  // 供状态机将本轮工作量计入所属 OSD。
  PerfCounters* get_osd_perf_counters() const final;
  // 按副本池或纠删码池选择扫描计数器索引。
  const Scrub::ScrubCounterSet& get_unlabeled_counters() const final;
  // 按池类型与巡检深度选择本轮分段计数器。
  PerfCounters* get_labeled_counters() const final;

  /// delay next retry of this PG after a replica reservation failure
  // 副本预约失败后按共享资源限制安排重试。
  void flag_reservations_failure();

  // 延时任务持有 PG 引用，到期取得 PG 锁并复核区间后调用。
  scrubber_callback_cancel_token_t schedule_callback_after(
    ceph::timespan duration, scrubber_callback_t &&cb);

  // 尝试取消尚未被计时线程取走的任务，不能等待在途回调退出。
  void cancel_callback(scrubber_callback_cancel_token_t);

  // 返回范围持续阻塞多久后才登记告警。
  ceph::timespan get_range_blocked_grace() {
    int grace = get_pg_cct()->_conf->osd_blocked_scrub_grace_period;
    // 零值使状态机跳过告警定时器，仍需等待对象解除阻塞。
    if (grace == 0) {
      return ceph::timespan{};
    }
    // 配置按秒解释，转换为定时器使用的时间跨度。
    ceph::timespan grace_period{
      m_debug_blockrange ?
      std::chrono::seconds(4) :
      std::chrono::seconds{grace}};
    return grace_period;
  }

  // 从 PG 当前恢复状态读取角色，不能沿用入队时的判断。
  [[nodiscard]] bool is_primary() const final
  {
    return m_pg->recovery_state.is_primary();
  }

  /// is this scrub's urgency high enough, or must it reserve its replicas?
  // 根据活动目标紧急程度决定是否需要副本预约。
  [[nodiscard]] bool is_reservation_required() const final;

  void set_state_name(const char* name) final
  {
    m_fsm_state_name = name;
  }

  // 选取下一段后排入可用或繁忙通知。
  void select_range_n_notify() final;

  // 以进入阻塞状态的时间登记超过宽限期的等待。
  void set_scrub_blocked(utime_t since) final;
  // 解除已登记的阻塞状态并更新 PG 统计。
  void clear_scrub_blocked() final;


  /// walk the log to find the latest update that affects our chunk
  // 倒查范围内最新更新，找不到匹配项时返回零版本。
  eversion_t search_log_for_updates() const final;

  // 读取本 PG 已应用的版本，供状态机与本段门槛比较。
  eversion_t get_last_update_applied() const final
  {
    return m_pg->recovery_state.get_last_update_applied();
  }

  // 当前尚未结束的恢复推送数量，归零后才能继续相应扫描阶段。
  int pending_active_pushes() const final { return m_pg->active_pushes; }

  // 主端为本轮创建比较后端、结果库和初始扫描范围。
  void on_init() final;
  // 副本按收到的请求准备本地构图环境。
  void on_replica_init() final;
  // 副本退出时清除范围，包括已收到请求但未启动的情形。
  void replica_handling_done() final;

  // 持 PG 锁释放主端资源并唤醒因巡检等待的操作。
  void clear_pgscrub_state() final;

  // 按调度策略返回段间休眠毫秒数。
  std::chrono::milliseconds get_scrub_sleep_time() const final;
  // 以指定提级类别异步安排主端续扫。
  void queue_for_scrub_resched(Scrub::scrub_prio_t prio) final;

  // 为每个远端分片登记等待并下发相同的抢占许可。
  void get_replicas_maps(bool replica_can_preempt) final;

  // 摘要尚未全部处理时留在等待阶段，否则安排下段或结算。
  void on_digest_updates() final;

  // 结算扫描结果，必要时另行发起恢复，随后重建巡检计划。
  void scrub_finish() final;

  // 按中止原因决定如何合并旧目标和新计划并延迟重试。
  void on_mid_scrub_abort(Scrub::delay_cause_t issue) final;

  /**
   *  an auxiliary used by on_mid_scrub_abort()
   *  If the target has operator-initiated urgency (either 'must_repair' -
   *  operator-requested repair or 'operator_requested' - operator-requested
   *  scrub) - downgrade it to regular periodic.
   *  \retval true: the urgency was downgraded
   */
  // 只撤销人工强制的紧急程度，返回真表示确实执行了降级。
  bool downgrade_on_operator_abort(
    Scrub::SchedTarget& targ,
    utime_t scrub_clock_now);

  // 编码副本图并保留主端要求的消息版本，暂不发送。
  ScrubMachineListener::MsgAndEpoch prep_replica_map_msg(
    Scrub::PreemptionNoted was_preempted) final;

  // 将已准备的图发往主端，完成发送调用不等于主端已核销。
  void send_replica_map(
    const ScrubMachineListener::MsgAndEpoch& preprepared) final;

  // 被抢占也要回复，避免主端一直等待该分片。
  void send_preempted_replica() final;

  /**
   *  does the PG have newer updates than what we (the scrubber) know?
   */
  // 判断已应用版本是否达到本段下界。
  [[nodiscard]] bool has_pg_marked_new_updates() const final;

  // 固定选中范围需要等待的对象版本。
  void set_subset_last_update(eversion_t e) final;

  // 比较后端收集的图，处理本地修正并推进扫描边界。
  void maps_compare_n_cleanup() final;

  // 暴露本对象持有的抢占状态供状态机调整和关闭抢占。
  Scrub::preemption_t& get_preemptor() final;

  // 主端返回进行中时已安排继续扫描。
  int build_primary_map_chunk() final;

  // 副本完成时负责发送结果，进行中时自行安排续扫。
  int build_replica_map_chunk() final;

  // 比较区间起点，单纯 OSDMap 更新不足以使结果失效。
  [[nodiscard]] bool was_epoch_changed() const final;

  // 在启动事件出队前独占本 PG 的巡检机会。
  void set_queued_or_active() final;
  /// Clears `m_queued_or_active` and restarts snap-trimming
  // 释放占用时让 PG 检查能否恢复快照清理。
  void clear_queued_or_active() final;

  // 标记本地一侧无需再等待，不代替副本回包。
  void mark_local_map_ready() final;

  // 检查本地标记及远端等待表，图能否比较还取决于抢占状态。
  [[nodiscard]] bool are_all_maps_available() const final;

  std::string dump_awaited_maps() const final;

  // 接收毫秒时长，同时维护按秒向上取整的历史字段。
  void set_scrub_duration(std::chrono::milliseconds duration) final;

  std::ostream& gen_prefix(std::ostream& out) const final;

  /// facilitate scrub-backend access to SnapMapper mappings
  // 后端通过只读接口核对 PG 的快照索引，修正另走事务。
  Scrub::SnapMapReaderI& get_snap_mapper_accessor()
  {
    return m_pg->snap_mapper;
  }

  void log_cluster_warning(const std::string& warning) const final;

 protected:
  // 检查所属 PG 对外可见的状态位。
  bool state_test(uint64_t m) const { return m_pg->state_test(m); }
  // 将巡检阶段变化写到 PG 的共享状态中。
  void state_set(uint64_t m) { m_pg->state_set(m); }
  // 仅清除指定掩码覆盖的 PG 状态位。
  void state_clear(uint64_t m) { m_pg->state_clear(m); }

  // 注册资格独立于两个目标是否暂时离队。
  [[nodiscard]] bool is_scrub_registered() const;

  /// the 'is-in-scheduling-queue' status, using relaxed-semantics access to the
  /// status
  std::string_view registration_state() const;

  // 具体实现可在公共状态清理后丢弃自己的对象统计。
  virtual void _scrub_clear_state() {}

  /// the sub-object that manages this PG's scheduling parameters.
  /// An Optional instead of a regular member, as we wish to directly
  /// control the order of construction/destruction.
  // 一个作业管理两种深度的计划，存在并不意味着已注册。
  std::optional<Scrub::ScrubJob> m_scrub_job;


  /// the scrubber has initiated a recovery, and is waiting for the recovery
  /// to complete (in order to perform an 'after-repair' scrub)
  // 为修复启动的恢复保留一次复查意图，区间变化时作废。
  bool m_after_repair_scrub_required{false};

  ostream& show_concise(ostream& out) const override;

 public:
  //  ------------------  the I/F used by the ScrubBackend (ScrubBeListener)

  // note: the reason we must have these forwarders, is because of the
  //  artificial PG vs. PrimaryLogPG distinction. Some of the services used
  //  by the scrubber backend are PrimaryLog-specific.

  // 后端将对象统计交给具体主日志实现累计，基类调用会触发断言。
  void add_to_stats(const object_stat_sum_t& stat) override
  {
    ceph_assert(0 && "expecting a PrimaryLogScrub object");
  }

  // 由具体实现提交摘要修正并追踪完成数，基类没有提交路径。
  void submit_digest_fixes(const digests_fixes_t& fixes) override
  {
    ceph_assert(0 && "expecting a PrimaryLogScrub object");
  }

  // 借用所属 PG 的上下文读取配置。
  CephContext* get_pg_cct() const final { return m_pg->cct; }
 
  LoggerSinkSet& get_logger() const final;

  // 为后端提供带本地分片号的 PG 身份。
  spg_t get_pgid() const final { return m_pg->get_pgid(); }

  /// Returns reference to current osdmap
  // 发送消息及判断禁用标志时使用 PG 当前采用的图。
  const OSDMapRef& get_osdmap() const final;


  // ---------------------------------------------------------------------------

  friend ostream& operator<<(ostream& out, const PgScrubber& scrubber);

  // 返回固定的极早时间戳，不能当作实际巡检完成时间。
  static utime_t scrub_must_stamp() { return utime_t(1, 1); }

  // 退出状态机后再销毁调度作业。
  virtual ~PgScrubber();  // must be defined separately, in the .cc file

  // 表示已进入活动阶段，单纯排队时仍为假。
  [[nodiscard]] bool is_scrub_active() const final { return m_active; }

 private:
  // 清空跨工作项保存的游标、计数、等待项和后端。
  void reset_internal_state();

  // 零令牌免检，其他令牌必须与副本当前请求一致。
  bool is_token_current(Scrub::act_token_t received_token);

  // 按巡检等待类别把受阻请求交回 PG 重新排队。
  void requeue_waiting() const
  {
    m_pg->requeue_ops(m_pg->waiting_for_scrub, PG::OpWaitingList::SCRUB);
  }

  /// Modify the token identifying the current replica scrub operation
  // 副本接收新段时推进令牌，让旧段的续排失效。
  void advance_token();

  /**
   *  mark down some parameters of the initiated scrub:
   *  - the epoch when started;
   *  - the depth of the scrub requested (from the PG_STATE variable)
   */
  // 会话外将主端过滤下界重设为区间起点。
  void reset_epoch() final;

  // 取走并完成当前批次，回调新登记的上下文不会混入本批。
  void run_callbacks();

  // 'query' command data for an active scrub
  void dump_active_scrubber(ceph::Formatter* f) const;

  /**
   * Used as a parameter of requeue_penalized() to indicate whether the
   * both targets of this PG should be delayed (and not just the named one).
   */
  // 指定退避是否还要考虑另一深度，更紧急的目标可免于连带延迟。
  enum class delay_both_targets_t { no, yes };

  /**
   * move the 'not before' to a later time (with a delay amount that is
   * based on the delay cause). Also saves the cause.
   * Pushes the updated scheduling entry into the OSD's queue.
   * @param s_or_d - the specific target (shallow or deep) to delay;
   * @param delay_both - should both targets be delayed? note - the
   *  'other' target will not be delayed if it has higher priority.
   */
  // 按原因延迟已出队目标并恢复队列记录。
  void requeue_penalized(
      scrub_level_t s_or_d,
      delay_both_targets_t delay_both,
      Scrub::delay_cause_t cause,
      utime_t scrub_clock_now);

  // -----     methods used to verify the relevance of incoming events:

  /**
   * should_drop_message
   *
   * Returns false if message was sent in the current epoch.  Otherwise,
   * returns true and logs a debug message.
   */
  // 发送版本早于当前区间才丢弃，无需与当前图版本完全相等。
  bool should_drop_message(OpRequestRef &op) const;

  /**
   *  is the incoming event still relevant and should be forwarded to the FSM?
   *
   *  It isn't if:
   *  - (1) we are no longer 'actively scrubbing'; or
   *  - (2) the message is from an epoch prior to when we started the current
   * scrub session; or
   *  - (3) the message epoch is from a previous interval; or
   *  - (4) the 'abort' configuration flags were set.
   *
   *  For (1) & (2) - the incoming message is discarded, w/o further action.
   *
   *  For (3): (see check_interval() for a full description) if we have not
   *  reacted yet to this specific new interval, we do now:
   *   - replica reservations are silently discarded (we count on the replicas to
   *     notice the interval change and un-reserve themselves);
   *  - the scrubbing is halted.
   *
   *  For (4): the message will be discarded, but also:
   *    if this is the first time we've noticed the 'abort' request, we perform
   *    the abort.
   *
   *  \returns should the incoming event be processed?
   */
  // 主端活动事件需通过会话、区间和中止检查，旧区间本身只导致返回假。
  bool is_message_relevant(epoch_t epoch_to_verify);

  /**
   * check the 'no scrub' configuration options.
   */
  // 按目标紧急程度和本轮深度判断是否服从禁用标志。
  [[nodiscard]] bool should_abort() const;

  /**
   * Check the 'no scrub' configuration flags.
   *
   * Reset everything if the abort was not handled before.
   * @returns false if the message was discarded due to abort flag.
   */
  // 需要中止时总是拒绝事件，版本达到记录下界时还会触发重置。
  [[nodiscard]] bool verify_against_abort(epoch_t epoch_to_verify);

  // 接受当前区间起点及其后的图版本。
  [[nodiscard]] bool check_interval(epoch_t epoch_to_verify) const;

  // 上一次处理禁用请求时记录的版本下界，相等时仍可重置。
  epoch_t m_last_aborted{};  // last time we've noticed a request to abort

  /**
   * once we acquire the local OSD resource, this is set to a wrapper that
   * guarantees that the resource will be released when the scrub is done
   */
  // 本机名额的独占凭据，释放指针即归还资源。
  std::unique_ptr<Scrub::LocalResourceWrapper> m_local_osd_resource;

  /**
   * clearing the scrubber state & the PG's scrub-related flags
   * (calls clear_pgscrub_state()).
   * Also - publishes the PG stats.
   */
  // 正常结束时在清除会话后发布统计。
  void cleanup_on_finish();

 protected:
  // 借用拥有巡检器的 PG，跨定时任务另用强引用延长其寿命。
  PG* const m_pg;

  /**
   * the derivative-specific scrub-finishing touches:
   */
  // 由具体实现完成对象统计核对，公共路径再结算修复结果。
  virtual void _scrub_finish() {}

  /**
   *  update the PG's state and stats
   */
  // 将本轮进度、错误数和历史时间写入 PG 统计事务。
  void emit_scrub_result();

  // common code used by build_primary_map_chunk() and
  // build_replica_map_chunk():
  // 对半开范围增量构图，返回进行中时调用方需保留图及游标。
  int build_scrub_map_chunk(ScrubMap& map,  // primary or replica?
			    ScrubMapBuilder& pos,
			    hobject_t start,
			    hobject_t end,
			    bool deep);

  // 独占主副本共用的状态机，角色变化通过事件驱动。
  std::unique_ptr<Scrub::ScrubFsmIf> m_fsm;
  /// the FSM state, as a string for logging
  const char* m_fsm_state_name{nullptr};
  // 本地分片 PG 标识，用于按 PG 撤队和重新查找加锁。
  const spg_t m_pg_id;	///< a local copy of m_pg->pg_id
  // 借用所属 OSD 的服务，负责工作队列、定时器和分片间通信。
  OSDService* const m_osds;
  // 本地成员由 OSD 号和分片号共同标识，发图请求时跳过自身。
  const pg_shard_t m_pg_whoami;	 ///< a local copy of m_pg->pg_whoami;

  // 初始化扫描时的区间起点，供后续检查参与集合是否变化。
  epoch_t m_interval_start{0};	///< interval's 'from' of when scrubbing was
				///< first scheduled

  /*
   * the exact epoch when the scrubbing actually started (started here - cleared
   * checks for no-scrub conf). Incoming events are verified against this, with
   * stale events discarded.
   */
  // 排队时取当前图版本，进入预约前改为区间起点，无法区分同一区间的两轮巡检。
  epoch_t m_epoch_start{0};  ///< the actual epoch when scrubbing started

  /**
   * (replica) a tag identifying a specific replica operation, i.e. the
   * creation of the replica scrub map for a single chunk.
   *
   * Background: the backend is asynchronous, and the specific
   * operations are size-limited. While the scrubber handles a specific
   * request, it is continuously triggered to poll the backend for the
   * full results for the chunk handled.
   * Once the chunk request becomes obsolete, either following an interval
   * change or if a new request was received, we must not send the stale
   * data to the primary. The polling of the obsolete chunk request must
   * stop, and the stale backend response should be discarded.
   * In other words - the token should be read as saying "the primary has
   * lost interest in the results of all operations identified by mismatched
   * token values".
   */
  // 副本每接收新段就推进一次，非零旧令牌不能操作新游标。
  Scrub::act_token_t m_current_token{1};

  /**
   * (primary/replica) a test aid. A counter that is incremented whenever a
   * scrub starts, and again when it terminates. Exposed as part of the 'pg
   * query' command, to be used by test scripts.
   *
   * @ATTN: not guaranteed to be accurate. To be only used for tests. This is
   * why it is initialized to a meaningless number;
   */
  int32_t m_sessions_counter{
    (int32_t)((int64_t)(this) & 0x0000'0000'00ff'fff0)};
  bool m_publish_sessions{false};  //< will the counter be part of 'query'
				   //output?

  /**
   * the scrub operation flags.
   * Set at scrub start. Checked in multiple locations - mostly
   * at finish.
   * Note: replicas only use the 'priority' field.
   */
  // 跨工作项保留本轮决策，副本只取其中的数值优先级。
  scrub_flags_t m_flags;

  // 后端初始化后置位，清理时撤销，主端按它过滤迟到通知。
  bool m_active{false};

  /**
   * a flag designed to prevent the initiation of a second scrub on a PG for
   * which scrubbing has been initiated.
   *
   * set once scrubbing was initiated (i.e. - even before the FSM event that
   * will trigger a state-change out of Inactive was handled), and only reset
   * once the FSM is back in Inactive.
   * In other words - its ON period encompasses:
   *   - the time period covered today by 'queued', and
   *   - the time when m_active is set, and
   *   - all the time from scrub_finish() calling update_stats() till the
   *     FSM handles the 'finished' event
   *
   * Compared with 'm_active', this flag is asserted earlier and remains ON for
   * longer.
   */
  // 从启动承诺到清理持续占用，防止重复启动并协调快照清理。
  bool m_queued_or_active{false};

  /// A copy of the specific scheduling target (either shallow_target or
  /// deep_target in the scrub_job) that was selected for this active scrub
  // 冻结本轮选中的目标，调度作业中的下一轮计划仍可更新。
  std::optional<Scrub::SchedTarget> m_active_target;

  // 当前范围要求的最低已应用版本，恢复到零时不额外限制扫描。
  eversion_t m_subset_last_update{};

  // 保存可供后续查询的异常记录，清理时转交事务回调持有。
  std::unique_ptr<Scrub::Store> m_store;

  /**
   * the ScrubStore sub-object caches and manages the database of known
   * scrub errors. reinit_scrub_store() clears the database and re-initializes
   * the ScrubStore object.
   *
   * in the next iteration - reinit_..() potentially deletes only the
   * shallow errors part of the database.
   */
  // 深巡检重建两层结果，浅巡检保留原有深层结果。
  void reinit_scrub_store();

  // 本段尚需等待的摘要修正数，跳过无效对象和已提交操作成功都会扣减。
  int num_digest_updates_pending{0};
  // 本段包含起点而排除终点，成功比较后用终点接续下一段。
  hobject_t m_start, m_end;  ///< note: half-closed: [start,end)

  /// Returns epoch of current osdmap
  // 取得 PG 当前图版本，区别于对象更新版本和副本请求令牌。
  epoch_t get_osdmap_epoch() const { return get_osdmap()->get_epoch(); }

  // 根据对象数、队列类型和扫描深度估算排队开销。
  uint64_t get_scrub_cost(uint64_t num_chunk_objects);

  // collected statistics
  // 跨段累加本轮浅层错误，深巡检也会更新该值。
  int m_shallow_errors{0};
  // 跨段累加内容检查错误，浅巡检结算不覆盖历史深层计数。
  int m_deep_errors{0};
  // 合计已修正的 PG 统计差异和交给恢复的异常分片数，不代表恢复完成。
  int m_fixed_count{0};

 protected:
  /**
   * 'm_is_deep' - is the running scrub a deep one?
   *
   * Note that most of the code directly checks PG_STATE_DEEP_SCRUB, which is
   * primary-only (and is set earlier - when scheduling the scrub). 'm_is_deep'
   * is meaningful both for the primary and the replicas, and is used as a
   * parameter when building the scrub maps.
   */
  // 主副本构图都依赖该深度，副本从请求读取。
  bool m_is_deep{false};

  /**
   * If set: affects the backend & scrubber-backend functions called after all
   * scrub maps are available.
   *
   * Replaces code that directly checks PG_STATE_REPAIR (which was meant to be
   * a "user facing" status display only).
   */
  // 内部是否按修复策略处理异常，可能先于 PG 的可见修复位生效。
  bool m_is_repair{false};

  /**
   * User-readable summary of the scrubber's current mode of operation. Used for
   * both osd.*.log and the cluster log.
   * One of:
   *    "repair"
   *    "deep-scrub",
   *    "scrub
   *
   * Note: based on PG_STATE_REPAIR, and not on m_is_repair. I.e. for
   * auto_repair will show as "deep-scrub" and not as "repair" (until the first
   * error is detected).
   */
  std::string_view m_mode_desc;

  void update_op_mode_text();

  std::string_view get_op_mode_text() const final;

 private:
  /**
   * initiate a deep-scrub after the current scrub ended with errors.
   */
  // 将后续深目标提升为修复任务，实际入队由收尾路径负责。
  void request_rescrubbing();

  /**
   * combine cluster & pool configuration options into a single struct
   * of scrub-related parameters.
   */
  // 合并池级间隔和全局调度参数，供两个目标共同使用。
  Scrub::sched_conf_t populate_config_params() const;

  /**
   * recompute the two ScrubJob targets, taking into account not
   * only the up-to-date 'last' stamps, but also the 'urgency'
   * attributes of both targets.
   */
  // 从两份历史时间重算计划，统计失效时可立即提高浅目标紧急程度。
  void update_targets(utime_t scrub_clock_now);

  /*
   * Select a range of objects to scrub.
   *
   * By:
   * - setting tentative range based on conf and divisor
   * - requesting a partial list of elements from the backend;
   * - handling some head/clones issues
   *
   * The selected range is set directly into 'm_start' and 'm_end'
   *
   * Returns std::nullopt if the range is busy otherwise returns the
   * number of objects in the range.
   */
  // 返回本段对象数，零表示合法空段，无值才表示范围暂不可用。
  std::optional<uint64_t> select_range();

  // 待完成的上下文列表，正常推进和中止清理都会取走当前批次。
  std::list<Context*> m_callbacks;

  // 记录可能已通知副本的最远右界，写入抢占缩段时保留此值。
  hobject_t m_max_end;	///< Largest end that may have been sent to replicas
  // 主端分次扫描的位置，实际对象图由后端持有。
  ScrubMapBuilder m_primary_scrubmap_pos;

  // 向单个分片发送主端已应用的版本下界、扫描边界、深度和抢占许可。
  void _request_scrub_map(pg_shard_t replica,
			  eversion_t version,
			  hobject_t start,
			  hobject_t end,
			  bool deep,
			  bool allow_preemption);


  // 主端用本地就绪位和各分片待答项决定何时通知状态机。
  Scrub::MapsCollectionStatus m_maps_status;

  // 将每类异常对象交给结果库缓存并提交刷新事务。
  void persist_scrub_results(inconsistent_objs_t&& all_errors);
  // 批量重建快照索引，成功入队后等到应用回调再返回。
  void apply_snap_mapper_fixes(
    const std::vector<Scrub::snap_mapper_fix_t>& fix_list);

  // our latest periodic 'publish_stats_to_osd()'. Required frequency depends on
  // scrub state.
  // 上次周期发布时的粗粒度实时时钟值，用于节流。
  ceph::coarse_real_clock::time_point m_last_stat_upd{};

  // ------------------ cached (frequently used) configuration values

  /// initial (& max) number of objects to scrub in one pass - deep scrub
  // 通用分段对象数上限，抢占重试时按除数缩小。
  md_config_cacher_t<int64_t> osd_scrub_chunk_max;
  /// initial (& max) number of objects to scrub in one pass - shallow
  // 浅巡检独立上限，零表示沿用通用值。
  md_config_cacher_t<int64_t> osd_shallow_scrub_chunk_max;

  /// chunk size won't be reduced (when preempted) below this
  /// value (deep scrub)
  // 通用分段最小对象数，实际选段时至少请求三个。
  md_config_cacher_t<int64_t> osd_scrub_chunk_min;
  /// chunk size won't be reduced below this value (shallow scrub)
  // 浅巡检独立下限，零表示回退到通用下限。
  md_config_cacher_t<int64_t> osd_shallow_scrub_chunk_min;

  /// stats update (publish_stats_to_osd()) interval while scrubbing
  // 活动时发布统计的间隔秒数，零禁用周期更新。
  md_config_cacher_t<int64_t> osd_stats_update_period_scrubbing;
  /// stats update interval while not scrubbing
  // 空闲时发布统计的基础秒数，另加按 PG 分散的偏移。
  md_config_cacher_t<int64_t> osd_stats_update_period_not_scrubbing;

  // ------------ members used if we are a replica

  // 副本保存主端要求的最低图版本，构造回包时复用。
  epoch_t m_replica_min_epoch;	///< the min epoch needed to handle this message

  // 副本在续排间保留的对象列表、对象索引和对象内读取进度。
  ScrubMapBuilder replica_scrubmap_pos;
  // 副本当前请求的结果图，接到新请求时替换。
  ScrubMap replica_scrubmap;

  // the backend, handling the details of comparing maps & fixing objects
  // 会话内持有比较与快照检查所需的后端，重置时释放。
  std::unique_ptr<ScrubBackend> m_be;

  /**
   * we mark the request priority as it arrived. It influences the queuing
   * priority when we wait for local updates
   */
  // 主端要求的提级类别，副本首次排队与续排都使用它。
  Scrub::scrub_prio_t m_replica_request_priority;

  /**
   * the 'preemption' "state-machine".
   * Note: I was considering an orthogonal sub-machine implementation, but as
   * the state diagram is extremely simple, the added complexity wasn't
   * justified.
   */
  // 将当前段是否让步、剩余次数和重试时的缩段比例放在一起管理。
  class preemption_data_t : public Scrub::preemption_t {
   public:
    // 从 PG 的配置缓存取得每段初始抢占预算。
    explicit preemption_data_t(PG* pg);	 // the PG access is used for conf
					 // access (and logs)

    // 快速读取当前许可，最终关闭与检查由带锁操作完成。
    [[nodiscard]] bool is_preemptable() const final { return m_preemptable; }

    // 禁止复制，避免写入路径和状态机各持独立的抢占结果。
    preemption_data_t(const preemption_data_t&) = delete;
    // 固定抢占对象的位置，调用方通过引用共享它。
    preemption_data_t(preemption_data_t&&) = delete;

    // 尝试把本段标为已抢占，实际扣减次数留到重新选段。
    bool do_preempt() final
    {
      // 已经让步或没有许可时无需重复登记。
      if (m_preempted || !m_preemptable)
	return false;

      // 与比较前关闭抢占的路径互斥，取锁后必须重查许可。
      std::lock_guard<ceph::mutex> lk{m_preemption_lock};
      // 若比较方已先关闭抢占，就不能再使当前结果作废。
      if (!m_preemptable)
	return false;

      // 记录本段需要放弃，让收图路径绕过比较。
      m_preempted = true;
      return true;
    }

    /// same as 'do_preempt()' but w/o checks (as once a replica
    /// was preempted, we cannot continue)
    // 直接记录副本抢占，不在此接口检查本地预算。
    void replica_preempted() { m_preempted = true; }

    // 只有仍有次数且本段尚未放弃时才开放抢占。
    void enable_preemption()
    {
      // 持锁检查预算和本轮结果，避免覆盖同时发生的状态调整。
      std::lock_guard<ceph::mutex> lk{m_preemption_lock};
      if (are_preemptions_left() && !m_preempted) {
	m_preemptable = true;
      }
    }

    /// used by a replica to set preemptability state according to the Primary's
    /// request
    // 副本按主端下发的许可初始化本次请求，不自行决定预算。
    void force_preemptability(bool is_allowed)
    {
      // note: no need to lock for a replica
      // 清掉上次请求的抢占结果后再安装本次许可。
      m_preempted = false;
      m_preemptable = is_allowed;
    }

    // 比较前关闭新抢占，并返回此前是否已经让步。
    bool disable_and_test() final
    {
      // 将禁止抢占与读取既有结果放在同一临界区，和登记抢占互斥。
      std::lock_guard<ceph::mutex> lk{m_preemption_lock};
      m_preemptable = false;
      return m_preempted;
    }

    // 只观察既有结果，不像比较前检查那样同时关闭抢占。
    [[nodiscard]] bool was_preempted() const { return m_preempted; }

    // 返回缩小配置上限所用的除数，初值一表示原始大小。
    [[nodiscard]] size_t chunk_divisor() const { return m_size_divisor; }

    // 新段开始时重装预算，清除抢占结果和缩段比例。
    void reset();

    // 每次重新选段前根据上一轮是否被抢占调整本次许可。
    void adjust_parameters() final
    {
      // 把消费抢占标记和更新预算放在同一临界区。
      std::lock_guard<ceph::mutex> lk{m_preemption_lock};

      // 仅实际被抢占的尝试才消耗次数，清除标记以免下一次重复扣减。
      if (m_preempted) {
	m_preempted = false;
	// 扣减后若已无剩余次数，本次重试就必须阻塞冲突写入。
	m_preemptable = adjust_left();
      } else {
	// 未发生抢占时保持剩余次数，只按余额决定是否开放。
	m_preemptable = are_preemptions_left();
      }
    }

   private:
    // 串行化登记、关闭和调整等复合操作，简单查询本身没有取这把锁。
    mutable ceph::mutex m_preemption_lock = ceph::make_mutex("preemption_lock");
    // 当前是否允许写入打断本段，比较前关闭。
    bool m_preemptable{false};
    // 本次尝试是否已经让步，保持到重选范围或整体重置。
    bool m_preempted{false};

    /// the number of preemptions allowed before we start blocking
    // 配置给出的每段最大抢占次数，重置时重新读取。
    md_config_cacher_t<uint64_t> osd_scrub_max_preemptions;
    // 本段剩余让步次数，耗尽后冲突写入需要等待。
    int m_left;
    // 缩段除数从一开始，每消费一次抢占翻倍。
    size_t m_size_divisor{1};
    // 只有正余额才能继续允许抢占。
    bool are_preemptions_left() const { return m_left > 0; }

    // 消费一次预算并返回下一次扫描还能否让步。
    bool adjust_left()
    {
      // 无余额时不继续缩段，避免无效重试改变边界。
      if (m_left > 0) {
	--m_left;
	// 除数翻倍使配置上限减半，选段仍会应用最小对象数限制。
	m_size_divisor *= 2;
      }
      return m_left > 0;
    }
  };

  // 每个 PG 独立持有一份抢占状态，跨同一段的重试保留预算。
  preemption_data_t preemption_data;
};
