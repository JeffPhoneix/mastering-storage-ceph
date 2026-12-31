// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include <boost/intrusive/set.hpp>
#include <fmt/format.h>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/shared_future.hh>

#include "crimson/common/operation.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "msg/Message.h"
#include "osd/scrubber_common.h"
#include "scrub_machine.h"
#include "osd/scrubber/scrub_job.h"
#include "scrub_queue.h"
#include "osd/scrubber/scrub_resources.h"

namespace crimson::osd {
class PG;
class ScrubScan;
class ScrubFindRange;
class ScrubReserveRange;
class ScrubSleep;
}

namespace crimson::osd::scrub {

using PG = crimson::osd::PG;

class ScrubMetrics;

// 一次主端范围预留同时管理客户端写等待和 PG 后台锁的持有期。
struct blocked_range_t {
  // 按对象排序包含起点。
  hobject_t begin;
  // 终点不属于本块，可作为下一块的起点。
  hobject_t end;
  // 同一预留内被挡住的写共享此通知，醒来后各自重查范围。
  seastar::shared_promise<> p;
  /// identifies this specific reservation of the range. See
  /// PGScrubber::is_range_reserved().
  // 预留建立时分配序号，区分同一范围的多次尝试。
  uint64_t serial{0};
  /**
   * Set when the chunk is preempted by a client write: client writes are
   * no longer held back by the range ('p' was already resolved).
   * The range is still 'reserved', though: the chunk still holds the PG's
   * background_process_lock, and may still have scans in progress.
   */
  // 为真表示已放行写，后台锁仍要等释放范围时归还。
  bool freed{false};
};

class PGScrubber;

/**
 * write_admission_t
 *
 * The registration of a client write with the scrubber, from the moment
 * the write passes the scrub gate (PGScrubber::wait_scrub()) and until
 * its log entry can be found in the PG's projected log.
 *
 * Passing the gate and logging the write are not one step: an admitted
 * write must still lock and load its object, and execute, before it is
 * assigned a version. A chunk reserving its range in that window would not
 * find the write in the log, and the shards might then scan the object on
 * either side of the write. That is why ScrubReserveRange waits for the
 * writes registered in its range before fixing the version to scrub.
 *
 * Owned by the client request. The registration is dropped by release(),
 * or when the object is destroyed (e.g. when the request is interrupted).
 */
// 客户端请求持有此侵入式节点，跟踪已通过检查但日志尚不可查的写。
class write_admission_t : public boost::intrusive::set_base_hook<> {
  friend class PGScrubber;
  // 空指针表示未登记或已摘除，非空时指向接收本次登记的巡检器。
  PGScrubber *scrubber{nullptr};
  // 用请求目标作为范围查询的排序键，挂接期间保持不变。
  hobject_t hoid;

 public:
  // 请求在检查前构造空节点，读路径可以始终不挂接。
  write_admission_t() = default;
  // 已挂接节点由地址标识，禁止复制节点及其归属关系。
  write_admission_t(const write_admission_t &) = delete;
  write_admission_t &operator=(const write_admission_t &) = delete;
  // 请求被中断或提前退出时也会撤销尚未释放的登记。
  ~write_admission_t() { release(); }

  // 准入时用此标志排除重复挂接。
  bool is_registered() const { return scrubber != nullptr; }
  // 当日志已可查或请求放弃修改时摘除节点并通知范围等待者。
  void release();

  // 让侵入式多重集合直接按对象标识查找，无需构造请求节点。
  struct key_of_t {
    // 查找键与预留区间边界使用相同的对象类型。
    using type = hobject_t;
    // 直接借用节点内的键，避免复制对象标识。
    const type &operator()(const write_admission_t &w) const {
      return w.hoid;
    }
  };
};

/**
 * the scrub operation flags. Primary only.
 * Set at scrub start. Checked in multiple locations - mostly
 * at finish.
 */
// 主端启动时确定本轮策略，收尾或中止后恢复默认值。
struct scrub_flags_t {

  // 保存 PG 提供的巡检优先级，初始零值尚未取自 PG。
  unsigned int priority{0};

  /**
   * set by set_op_parameters() for deep scrubs, if the hardware
   * supports auto repairing and osd_scrub_auto_repair is enabled.
   */
  // 深巡检同时满足配置、后端能力和目标策略时允许自动修复。
  bool auto_repair{false};

  /// this flag indicates that we are scrubbing post repair to verify everything
  /// is fixed (otherwise - PG_STATE_FAILED_REPAIR will be asserted.)
  /// Update (July 2024): now reflects an 'after-repair' urgency.
  // 恢复后的复查若仍有错误，收尾时设置修复失败位。
  bool check_repair{false};

  /// checked at the end of the scrub, to possibly initiate a deep-scrub
  // 允许周期性浅巡检在错误数不超过上限时追加深度修复。
  bool deep_scrub_on_error{false};

  /// set when an operator-requested shallow scrub discards the stored deep-scrub
  /// error details; used to also zero the pg-stat error counters at scrub end
  // 浅巡检已丢弃旧深错误明细时，收尾还需清零对应统计。
  bool deep_errors_cleared{false};
};

// 每个 PG 内嵌一个巡检器，在所属执行分片上连接客户端等待、调度器和状态机。
class PGScrubber : public crimson::BlockerT<PGScrubber>, ScrubContext {
  // 扫描和范围操作直接把结果送回本 PG 的状态机。
  friend class ::crimson::osd::ScrubScan;
  friend class ::crimson::osd::ScrubFindRange;
  friend class ::crimson::osd::ScrubReserveRange;
  friend class ::crimson::osd::ScrubSleep;
  // 请求节点释放时需要从本实例的在途写集合摘除自身。
  friend class write_admission_t;

  // 区间变化或 PG 停止可中断依赖当前角色的异步操作。
  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;
  // 写等待返回携带同一 PG 中断条件的 future。
  template <typename T = void>
  using ifut =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;

  // 借用持有本实例的 PG，通过它访问后端与所在分片的服务。
  PG &pg;

  /// PG alias for logging in header functions
  // 与所属 PG 共用日志前缀来源。
  DoutPrefixProvider &dpp;

  // 主端和副本事件都由此实例按当前角色分派。
  ScrubMachine machine;

  // 仅在本块实际建立预留后有值，放行写不会立即清空它。
  std::optional<blocked_range_t> blocked;

  /// the preemption state of the chunk being scrubbed (primary), or of the
  /// chunk scan requested by the primary (replica).
  // 主端跟踪重试额度和块大小，副本采用主端指定的抢占许可。
  preemption_data_t m_preemption_data;

  /**
   * Replica only: the chunk scan requested by the primary, from the moment
   * the request was received (i.e. possibly before the scan itself has
   * started) and until that scan is done.
   */
  // 副本在等待本地版本之前就保存扫描条件，以便识别插入的复制写。
  struct replica_chunk_t {
    // 包含主端请求的首个对象。
    hobject_t begin;
    // 复制写恰好命中此上界时不影响该块。
    hobject_t end;
    /// the scan is of the range as of this version: all writes up to it
    /// are waited for before scanning.
    // 不超过该版本的写属于本次扫描应等待的更新。
    eversion_t version;
  };
  // 退出副本块状态即清空，包括尚未扫描就被放弃的情况。
  std::optional<replica_chunk_t> m_replica_chunk;

  /// the serial number given to the last reservation of a range
  // 在本 PG 内逐次递增，供挂起后检查预留是否仍属原来的块。
  uint64_t m_last_range_serial{0};

  /// the client writes that are past the scrub gate, but not yet in the
  /// projected log. See write_admission_t.
  // 同一对象的多个请求可同时登记，各自独立退出集合。
  using inflight_writes_t = boost::intrusive::multiset<
    write_admission_t,
    boost::intrusive::key_of_value<write_admission_t::key_of_t>>;
  // 集合只链接请求拥有的节点，不接管请求寿命。
  inflight_writes_t m_inflight_writes;

  /// signalled whenever ScrubReserveRange should re-evaluate its wait for
  /// in-flight writes: a write admission was released, or the reserved
  /// range is no more.
  // 写退出、块被抢占或释放时广播，唤醒后必须重新判断等待条件。
  seastar::condition_variable m_inflight_writes_cv;

  /// is any object in [begin, end) the target of a registered (i.e.
  /// admitted, but not yet logged) client write?
  // 查询半开区间内是否还有未转入日志跟踪的写。
  bool has_inflight_writes(const hobject_t &begin, const hobject_t &end) const;

  /// is the range reserved by the reservation identified by 'serial' still
  /// held? (it is not, if the chunk was abandoned)
  // 只核对预留身份，抢占导致写放行后仍可能返回真。
  bool is_range_reserved(uint64_t serial) const {
    return blocked && blocked->serial == serial;
  }

  /**
   * write_blocked_by_scrub
   *
   * Must the write-ordered op targeting 'soid' wait for the chunk being
   * scrubbed? Mirrors the classic PgScrubber::write_blocked_by_scrub():
   * - the op is not affected if its object is not in the chunk;
   * - if the chunk may still be preempted, the op preempts it. The chunk
   *   is marked as preempted, and its range is freed: this op, and all the
   *   following ones, may proceed. The scrub will discard whatever was
   *   collected for the chunk, and re-try it (as a smaller chunk);
   * - otherwise (the number of preemptions allowed for the chunk was
   *   exhausted, or its scrub maps were already collected) - the op waits.
   */
  // 返回真才需要等待，此检查也可能主动抢占并放开范围。
  bool write_blocked_by_scrub(const hobject_t &soid);

  /**
   * the scrub-gate check performed for a write-ordered op. If the op may
   * proceed (see write_blocked_by_scrub()), it is registered as an
   * in-flight write, and 'true' is returned.
   * Never suspends: the check and the registration are one step.
   */
  // 成功时已同步挂接请求节点，失败时由调用方转入等待。
  bool try_admit_write(const hobject_t &hoid, write_admission_t &admission);

  /// the slow path of wait_scrub(): wait for the chunk to complete, then
  /// re-check (as a new chunk might have reserved the range by then).
  // 保存对象标识并反复等到准入成功，登记节点由请求帧保活。
  ifut<> wait_for_chunk(hobject_t hoid, write_admission_t &admission);

  // 每个 PG 的巡检器至多等一个本地目标版本，完成通知或重置后清空。
  std::optional<eversion_t> waiting_for_update;

  /* The highest version known to be durably applied to the local object
   * store, as reported by on_log_update() (which is only invoked once the
   * corresponding ObjectStore transaction has committed).  await_update()
   * must check against this instead of the in-memory pg log tail, since
   * log entries are appended to the pg log before the transaction commits
   * -- using the log tail there would let the scrub chunk scan race ahead
   * of an in-flight write. */
  // 取已见提交版本和 PG 的 last_complete 的最大值，乱序完成时仍可能有更早的写未提交。
  eversion_t last_applied_durable;

  /* Versions of rep-op transactions that have been submitted to the
   * object store but whose commits have not yet been acknowledged via
   * on_log_update().  In a multi-shard Crimson OSD, transactions can
   * commit out of version order: a higher-versioned transaction may
   * complete before a lower-versioned one.  Tracking in-flight versions
   * prevents await_update(V) from being satisfied prematurely -- we must
   * ensure no pending write with version <= V exists before allowing a
   * scrub chunk scan to proceed. */
  // 按版本跟踪本 PG 待本地提交的复制写，不记录远端还欠多少份确认。
  std::set<eversion_t> pending_writes;

  /// the sub-object that manages this PG's scheduling parameters.
  /// An Optional instead of a regular member, as we wish to directly
  /// control the order of construction/destruction.
  // 本 PG 的常驻调度作业，包含深浅两个可独立重排的目标。
  std::optional<ScrubJob> m_scrub_job;
  /**
   * once we acquire the local OSD resource, this is set to a wrapper that
   * guarantees that the resource will be released when the scrub is done
   */
  // 持有本执行分片计入的本地名额，重置时归还。
  std::unique_ptr<LocalResourceWrapper> m_local_osd_resource;
  // 从申请本地名额前就占用 PG，与调度目标仅在队列中等待相区别。
  bool m_queued_or_active{false};
  // 保存本轮取出的目标副本，队列目标重置后仍可用于重试。
  std::optional<SchedTarget> m_active_target;
  // 本轮实际启动的地图版本，用作中止记录的下界。
  epoch_t m_epoch_start{0};  ///< the actual epoch when scrubbing started
  // 仅早于此版本的中止检查会被忽略。
  epoch_t m_last_aborted{0}; ///< epoch of last abort to avoid duplicate resets
  // 当前主端会话的修复、复查和错误保留策略。
  scrub_flags_t m_flags;
  // 当前扫描深度决定块大小配置及哪些统计可被覆盖。
  bool m_is_deep{false};
  // 是否执行修复逻辑，自动修复时可先于 PG 修复状态位置真。
  bool m_is_repair{false};
  // 标记缺失副本后保留到恢复完成，再安排一次深巡检。
  bool m_after_repair_scrub_required{false}; ///< schedule after_repair scrub after recovery
  // 选择是否连带推迟另一级目标，更紧急的另一级仍可豁免。
  enum class delay_both_targets_t { no, yes };

  // 在本执行分片直接分派事件，异步操作完成后另送事件推进状态。
  template <typename E>
  void handle_event(E &&e)
  {
    LOG_PREFIX(PGScrubber::handle_event);
    SUBDEBUGDPP(osd, "handle_event: {}", dpp, e);
    // 保留事件的值类别，使携带扫描图的事件可转交状态机。
    machine.process_event(std::forward<E>(e));
  }

public:
  static constexpr const char *type_name = "PGScrubber";
  using Blocker = PGScrubber;
  void dump_detail(Formatter *f) const;
  // 返回调度和消息路由使用的完整 PG 标识。
  spg_t get_pg_id() const;
  // 状态机借此访问同一 PG 的角色、地图与分片服务。
  PG& get_pg() { return pg; }

  // 仅识别扫描请求、扫描图回复和预留协议三类消息。
  static inline bool is_scrub_message(Message &m) {
    switch (m.get_type()) {
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    case MSG_OSD_SCRUB_RESERVE:
      // 具体预留子类型和区间有效性由消息处理入口再检查。
      return true;
    default:
      // 其他 OSD 消息交回各自处理路径。
      return false;
    }
    return false;
  }

  // 用固定的早期时间戳标识强制调度项。
  static utime_t scrub_must_stamp() { return utime_t(1, 1); }
  // 建立与 PG 的关联，状态机由独立入口启动。
  PGScrubber(PG &pg);
  // 退出状态机并撤销仍留在调度器中的作业。
  virtual ~PGScrubber();

  /// setup scrub machine state
  // PG 初始化时建立状态机初态，后续激活事件决定角色。
  void initiate() { machine.initiate(); }

  /// notify machine on primary that PG is active+clean
  // 主端达到活动且干净状态后才能进入巡检调度。
  void on_primary_active_clean();

  /// notify machine on replica that PG is active
  // 副本激活后准备响应主端请求。
  void on_replica_activate();

  /// stop the scrubber on PG shutdown
  // PG 停止时终止本区间的巡检等待。
  void stop();

  /// notify machine of interval change
  // 区间切换时重置角色并唤醒旧范围的等待者。
  void on_interval_change();

  /// notify machine that PG has committed up to versino v
  // 本地提交完成后报告版本，只有满足等待条件才发出完成事件。
  void on_log_update(eversion_t v);

  /// notify scrubber that a rep-op transaction at version v has been
  /// submitted to the object store (before commit).  Must be paired with
  /// a subsequent on_log_update(v) call once the transaction commits.
  // 在事务提交前登记非空版本，防止较晚版本先完成而过早开扫。
  void on_rep_op_submitted(eversion_t v);

  /// notify scrubber that recovery has completed
  // 有待复查标记时将深目标改为恢复后复查。
  void recovery_completed();

  // 调度器取出候选后异步申请名额，结果区分启动、目标失败和 OSD 资源失败。
  seastar::future<schedule_result_t> start_scrub(
    scrub_level_t s_or_d,
    OSDRestrictions osd_restrictions,
    ScrubPGPreconds pg_cond);

  /// handle scrub request (called by start_scrub when scheduler picks up a job)
  // 将选定的扫描深度交给已具备活动目标的状态机。
  void handle_scrub_requested(bool deep);

  /// enqueue a manually requested scrub (called by admin command)
  // 人工请求通过队列生效，要求修复时强制选择深巡检。
  void enqueue_scrub_requested(bool deep, bool repair = false);

  /// handle schedule-scrub command (test/debug only)
  void handle_schedule_scrub(bool deep, int64_t offset);

  /// is this scrub's urgency high enough, or must it reserve its replicas?
  // 依据活动目标的紧急度判断是否必须预留副本。
  [[nodiscard]] bool is_reservation_required() const;


  /// handle other scrub message
  // 将已路由到本 PG 的巡检消息转换成状态机事件。
  void handle_scrub_message(Message &m);

  /// notify machine of a mutation of on_object resulting in delta_stats
  // 把已扫过对象的并发统计变化补入本轮结果。
  void handle_op_stats(
    const hobject_t &on_object,
    object_stat_sum_t delta_stats);

  /// async scrub reservation granted by singleton-side reserver callback
  // 将异步取得名额的消息交给副本状态机核对。
  void send_granted_by_reserver(const AsyncScrubResData& res_data);

  /// delay next retry of this PG after a replica reservation failure
  // 主端预留失败后推迟重试并撤销当前目标。
  void flag_reservations_failure();

  /**
   * wait_scrub
   *
   * The scrub 'gate' every client op passes before locking its object.
   * A write-ordered op targeting an object in the chunk being scrubbed
   * either preempts that chunk, or is blocked until that chunk is done
   * (see write_blocked_by_scrub()). Other ops (i.e. reads) are not
   * checked, as in the classic OSD (see PrimaryLogPG::do_op()).
   *
   * A write-ordered op that is let through is registered in 'admission'.
   * The caller must hold on to that registration until the op's log entry
   * is in the projected log (or the op is done). See write_admission_t.
   */
  // 只有按写排序的请求需要非空登记节点，成功返回后由调用方维持其寿命。
  ifut<> wait_scrub(
    PGScrubber::BlockingEvent::TriggerI&& trigger,
    const hobject_t &hoid,
    bool write_ordered,
    write_admission_t *admission);

  /// replica: the primary has requested a scan of [begin, end) as of
  /// 'version'
  // 在副本等待目标版本前先记录主端给定的范围和抢占许可。
  void on_replica_scan_request(
    const hobject_t &begin,
    const hobject_t &end,
    eversion_t version,
    bool allow_preemption);

  /// replica: the requested chunk scan was completed (or dropped)
  // 无论正常结束还是放弃都撤销副本扫描记录。
  void on_replica_scan_done();

  /**
   * maybe_preempt_replica_scrub
   *
   * Replica only. To be called for each replicated write, before it is
   * applied. If the object written is in the range the primary has asked us
   * to scan, and the primary allowed that scan to be preempted, the scan
   * is marked as preempted. It will stop at its next step, and will tell the
   * primary so (MOSDRepScrubMap::preempted).
   *
   * Only a write that is newer than the version the scan was requested for
   * preempts it: the older ones are those the scan is told to wait for, and
   * may reach us after the scan request did (the two travel through
   * different pipelines).
   *
   * The write itself is never held back.
   */
  // 新于扫描版本的范围内复制写可尝试抢占，复制写无需等待。
  void maybe_preempt_replica_scrub(const hobject_t &soid, eversion_t version);

  /// Update scrub job scheduling (called when config changes or pool info changes)
  // 依据最新配置和 PG 历史重算已注册作业的两级排期。
  void update_scrub_job();
  /// Request a deep scrub to repair errors found in shallow scrub
  // 将深目标提升为修复任务，供随后统一重排。
  void request_rescrubbing();

  /// Get scrub store errors for SCRUBLS operation
  // 为 SCRUBLS 追加一页错误，返回假时 PG 向客户端报告存储尚不可用。
  bool get_store_errors(const scrub_ls_arg_t& arg,
                        scrub_ls_result_t& res_inout) const;

  /// Check if scrub is queued or actively running
  // 供排期更新和快照裁剪判断 PG 是否已被本轮巡检占用。
  bool is_queued_or_active() const {
    return m_queued_or_active;
  }

  /// Check if scrub is currently reserving replicas
  // 只有活动目标处在等待副本名额阶段时才返回真。
  bool is_reserving_replicas() const;

  /// Debug / test control: enable/disable session publishing and test counters
  int asok_debug(std::string_view cmd,
                 std::string param,
                 ceph::Formatter* f,
                 std::stringstream& ss);

  /// Dump scrub metrics (if scrubbing is active)
  void dump_scrub_metrics(ceph::Formatter* f);

  /// Access to metrics for scrub machine states
  ScrubMetrics* get_scrub_metrics() {
    return m_last_scrub_metrics.get();
  }

  /// Get scrub sleep time in milliseconds (like classic OSD)
  // 返回非负的整毫秒休眠间隔。
  std::chrono::milliseconds get_scrub_sleep_time() const;

  /// Return current scrub scheduling status for PG stats reporting
  pg_scrubbing_status_t get_schedule() const;
  ceph::timespan get_time_scrubbing() const;

  /// are any of the chunk's SnapMapper checks, or of its digest updates,
  /// still in progress?
  // 快照映射检查和摘要回写任一批仍有在途操作时都需等待。
  bool has_pending_digest_updates() const {
    return m_digest_updates_pending != 0;
  }

  /// called by each SnapMapper check, and by each digest update, when done
  // 操作退出时按启动代号归还计数，跳过回写也会通知，旧代通知无效。
  void on_digest_update_complete(uint64_t generation);

  /**
   * start_digest_updates
   *
   * Start the digest updates recorded by emit_chunk_result() for the
   * current chunk. Must only be called when none of the chunk's SnapMapper
   * checks is still in progress: a digest update of a clone modifies the
   * SnapMapper entry of that clone.
   *
   * @return whether there are digest updates to wait for
   */
  // 仅在映射检查已结束时启动回写，返回真表示仍有回调未到。
  bool start_digest_updates();

  /// Check if scrub should abort due to noscrub/nodeep-scrub flags
  // 根据本轮紧急度判断当前全局或池级禁令是否生效。
  bool should_abort() const;

  /// Verify if scrub should continue or abort, handling epoch tracking
  // 返回假表示调用方应触发状态机中止，必要的重排已由此入口发起。
  bool verify_against_abort(epoch_t epoch_to_verify);

  /// Handle mid-scrub abort by re-enqueuing the job
  // 合并被中止目标和待调度目标的要求，按原因退避。
  void on_mid_scrub_abort(delay_cause_t issue);

  /// a clone, and the snaps it should be mapped to in the SnapMapper
  // 用克隆的完整标识关联其应覆盖的快照编号集合。
  using clone_snaps_t = std::pair<hobject_t, std::set<snapid_t>>;

  /**
   * clones_to_check
   *
   * Extract, from the local scrub map of a chunk, the clones in that
   * chunk and the snaps each of them belongs to - according to the
   * snapset stored in the SS_ATTR of the matching head object. These are
   * the entries the local SnapMapper is expected to hold.
   */
  // 只提取能在匹配对象头的快照集中找到映射的克隆。
  std::vector<clone_snaps_t> clones_to_check(const ScrubMap &map) const;

  /**
   * scan_snaps
   *
   * Primary only. Validate the local SnapMapper against the chunk's
   * snapsets (see clones_to_check()), repairing any discrepancy.
   *
   * Called once all the maps of the chunk are in, and the chunk can no
   * longer be discarded. One ScrubSnapMapperRepair operation is started
   * per clone. The chunk is not done until all of them are. Moreover: the
   * chunk's digest updates, recorded by emit_chunk_result(), are only
   * started once all the checks are done (must be called after
   * emit_chunk_result(), which resets the count of operations in progress).
   *
   * (a replica checks its SnapMapper as part of its chunk scan - see
   * ScrubScan::run())
   *
   * @param map  The local shard's scrub map for the current chunk
   */
  // 主端收齐可用扫描图后启动本地映射检查，完成前暂缓摘要更新。
  void scan_snaps(const ScrubMap &map);

  /// Metrics for the last or current scrub session
  /// Persists across state transitions so it can be queried after scrub completes
  std::unique_ptr<ScrubMetrics> m_last_scrub_metrics;

  /// Track scrub start time to calculate duration
  // 本轮计时起点，正常结算或状态重置后清空。
  std::optional<ScrubTimePoint> m_scrub_start_time;

  /// Track the total number of objects scrubbed across all chunks
  // 虽然名称含块，实际累计本轮所有已接纳块的对象数。
  int64_t m_objects_scrubbed_in_chunk{0};

  /// the number of operations started for the current chunk and not yet
  /// completed. These are, first, the SnapMapper checks & repairs; then,
  /// once all of those are done, the digest updates.
  // 两阶段共用的未完成数，启动循环中额外保留一项防止回调重入。
  unsigned m_digest_updates_pending{0};
  // 新块或会话重置时递增，隔离异步操作的迟到回调。
  uint64_t m_digest_updates_generation{0};

  /// the digest updates of the current chunk, waiting for the chunk's
  /// SnapMapper checks to complete
  // 暂存已校验块的摘要任务，待快照映射检查结束后一次取走。
  std::vector<digest_update_t> m_digest_updates_to_start;

  /// Track the total number of items fixed during repair scrub (object copies + stat corrections)
  // 统计纠正和标缺副本都计入此数，用于与错误总数对账。
  int m_fixed_count{0};
  /// Track the number of object copies marked missing for recovery
  // 仅计入标缺的副本数，非零才需投递恢复事件。
  int m_objects_repaired{0};

  /// Accumulated missing/inconsistent/error counts across all chunks.
  /// Emitted once in emit_scrub_result to match classic OSD's scrub_finish() summary.
  // 任一副本缺失即按一个缺失对象累计。
  int m_total_missing_count{0};
  // 无缺失且有选定来源和无错分片的不一致对象数。
  int m_total_inconsistent_count{0};
  // 各块上报的错误总数，不含整轮收尾时追加的统计偏差。
  int m_total_error_count{0};

  /// Test / debug sequence counter and publishing flag
  int32_t m_sessions_counter{0};
  bool m_publish_sessions{false};

  /// Store scrub results for retrieval by rados list-inconsistent-obj
  // 本轮开始时记录的地图版本，零值使错误查询返回存储未初始化。
  epoch_t m_scrub_epoch{0};
  // Dual-store approach matching classic OSD's shallow_db and deep_db
  // shallow_errors: cleared on every scrub, stores filtered shallow-only errors
  // deep_errors: cleared only on deep scrub, stores all errors
  // 每轮重建，保存过滤浅错误位后的对象记录。
  std::vector<inconsistent_obj_wrapper> m_shallow_errors;
  // 深巡检生成的完整记录，普通浅巡检通常保留以供合并查询。
  std::vector<inconsistent_obj_wrapper> m_deep_errors;
  // 本轮快照集错误，结束后按分页键稳定排序。
  std::vector<inconsistent_snapset_wrapper> m_stored_snapset_errors;
  // Track the type of the last completed scrub for proper retrieval
  // 上轮完成时的深度决定对象错误查询是否需要合并两份记录。
  bool m_last_scrub_was_deep{false};

  /// Start sleep operation between chunks
  // 启动块间定时等待，唤醒后复查能否继续。
  void start_chunk_sleep();

  // 在异步申请名额前占用 PG，避免挂起期间重复调度。
  void set_queued_or_active() {
    m_queued_or_active = true;
  }
  /// Clears `m_queued_or_active` and restarts snap-trimming, which is
  /// deferred for as long as that flag is set
  // 从占用转为空闲时重新触发快照裁剪。
  void clear_queued_or_active();

private:
  DoutPrefixProvider &get_dpp() override { return dpp; }
  // 状态机和扫描操作共享当前块的抢占判定。
  preemption_data_t &get_preemptor() override { return m_preemption_data; }

  // 主端激活时为支持巡检的池注册作业。
  void schedule_scrub_with_osd() override;
  // 退出主角色时同时撤回两个级别的排期。
  void rm_from_osd_scrubbing() override;
  // 清除执行位、版本等待和本地名额，作废旧块回调。
  void clear_pgscrub_state() override;
  // 状态退出时撤销对外发布的巡检状态，包括中止路径。
  void notify_scrub_end(bool deep) override;

  // 开始一轮时初始化错误存储、耗时起点和扫描深度。
  void notify_scrub_start(bool deep) override;
  // 将失败目标延迟入队，可选择是否同时调整另一级。
  void requeue_penalized(
      scrub_level_t s_or_d,
      delay_both_targets_t delay_both,
      delay_cause_t cause,
      utime_t scrub_clock_now);
  // 汇总跨执行分片的用量后尝试在当前分片取得名额。
  seastar::future<bool> reserve_local(const SchedTarget& trgt);

  // 返回参与扫描的 acting 分片集合，包含主端自身。
  const std::set<pg_shard_t> &get_ids_to_scrub() const override;

  // 提供跨分片比较对象、omap 和摘要时使用的限制。
  chunk_validation_policy_t get_policy() const override;

  // 从指定对象起异步确定不拆分快照组的块边界。
  void request_range(const hobject_t &start) override;
  // 预留半开区间，等待此前放行的写进入可查询日志后再选版本。
  void reserve_range(const hobject_t &start, const hobject_t &end) override;
  // 退出块时归还后台锁，必要时唤醒仍被阻塞的写。
  void release_range() override;
  // 本地成员启动扫描操作，其他成员接收带版本要求的扫描消息。
  void scan_range(
    pg_shard_t target,
    eversion_t version,
    bool deep,
    const hobject_t &start,
    const hobject_t &end) override;
  // 真表示当前可扫，假表示后续提交回调负责通知。
  bool await_update(const eversion_t &version) override;
  // 副本启动扫描并把扫描图或抢占结果发回主端。
  void generate_and_submit_chunk_result(
    const hobject_t &begin,
    const hobject_t &end,
    bool deep) override;
  // 接管本块校验结果，登记错误和待回写摘要。
  void emit_chunk_result(
    const request_range_result_t &range,
    chunk_result_t &&result) override;
  // 整轮结束后更新 PG 统计、历史和后续恢复安排。
  void emit_scrub_result(
    bool deep,
    object_stat_sum_t scrub_stats) override;

  /**
   * log_object_errors
   *
   * Log detailed error messages for an inconsistent object to the cluster log.
   * This matches the classic OSD behavior where individual object errors
   * are logged with specific details about what's wrong.
   *
   * @param obj_error The inconsistent object with error details
   * @param hoid      Full hobject_t (with hash) for the object — used to
   *                  produce the canonical oid string in log messages.
   */
  void log_object_errors(const inconsistent_obj_wrapper& obj_error,
                         const hobject_t& hoid);

  /**
   * log_snapset_errors
   *
   * Log detailed error messages for an inconsistent snapset to the cluster log.
   * This matches the classic OSD behavior where snapset errors are logged
   * with specific details about what's wrong (missing clones, unexpected clones, etc).
   *
   * @param snapset_error The inconsistent snapset with error details
   */
  void log_snapset_errors(
    const inconsistent_snapset_wrapper& snapset_error,
    const std::map<hobject_t, hobject_t>& object_hoids);

  /**
   * scrub_process_inconsistent
   *
   * Process inconsistent objects found during scrub and initiate repairs.
   * Similar to classic OSD's ScrubBackend::scrub_process_inconsistent().
   * Spawns async repair operations in the background.
   *
   * @param object_errors Vector of inconsistent objects with error details
   * @param object_hoids Map from full hobject_t to hobject_t with correct hash
   * @return Number of object copies being repaired
   */
  // 返回标为缺失的副本数，恢复事件由整轮收尾阶段投递。
  int scrub_process_inconsistent(
    const std::vector<inconsistent_obj_wrapper>& object_errors,
    const std::map<hobject_t, hobject_t>& object_hoids);

  /**
   * repair_object
   *
   * Repair a single object by marking it as missing on bad shards,
   * then triggering recovery if the primary has a bad copy.
   * Follows the classic OSD pattern from ScrubBackend::repair_object()
   * but uses Crimson's async PG::repair_object() to trigger recovery.
   *
   * @param soid Object to repair
   * @param auth_shard Authoritative shard with good copy
   * @param bad_shards Set of shards with bad/missing copies
   * @param version Object version for repair
   * @return Future that completes when repair is initiated
   */
  // 此处仅声明单对象修复接口，本文件的批量修复直接调用对等状态标缺。
  ::crimson::interruptible::interruptible_future<
    ::crimson::osd::IOInterruptCondition, void> repair_object(
    const hobject_t& soid,
    pg_shard_t auth_shard,
    const std::set<pg_shard_t>& bad_shards,
    uint64_t version);

  // 合并池级周期与本地配置，取得排期参数。
  sched_conf_t populate_config_params() const;
  // 使用同一时间基准调整两个级别的目标。
  void update_targets(utime_t scrub_clock_now);
  // 根据活动目标和 PG 前提确定深度及自动修复策略。
  void set_op_parameters(ScrubPGPreconds pg_cond);
  // 释放本轮资源后向 OSD 发布更新后的 PG 状态。
  void cleanup_on_finish();
  // 清零会话计数并让旧代异步通知失效。
  void reset_internal_state();
  std::string_view registration_state() const;
  // 仅用于预留协议，丢弃早于当前区间的消息。
  bool should_drop_message(Message &m) const;
  // 按预留子类型向主端或副本状态机分发事件。
  void handle_scrub_reserve_msgs(Message &m);

  /**
   * a text description of the current scrub mode (repair/deep-scrub/scrub)
   *
   * Note: based on PG_STATE_REPAIR, and not on m_is_repair. I.e. for
   * auto_repair will show as "deep-scrub" and not as "repair" (until the first
   * error is detected).
   */
  std::string_view m_mode_desc;

  void update_op_mode_text();

  std::string_view get_op_mode_text() const;

};

} // namespace crimson::osd::scrub

namespace fmt {

template <>
struct formatter<crimson::osd::scrub::blocked_range_t> {
  constexpr auto parse(format_parse_context& ctx) {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(const crimson::osd::scrub::blocked_range_t& r,
              FormatContext& ctx) const {
    return fmt::format_to(
        ctx.out(),
        "blocked_range[{} -> {}{}]",
        r.begin,
        r.end,
        r.freed ? " (freed)" : "");
  }
};

} // namespace fmt
