// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
/**
 * \file the PgScrubber interface used by the scrub FSM
 */
#include "common/LogClient.h"
#include "common/version.h"
#include "include/Context.h"
#include "osd/osd_types.h"
#include "osd/scrubber_common.h"

class PG;

namespace Scrub {

// 回图携带本次扫描是否被抢占，供主端决定能否使用这批结果。
enum class PreemptionNoted { no_preemption, preempted };

/// the interface exposed by the PgScrubber into its internal
/// preemption_data object
// 巡检器持有每块的抢占状态，状态机通过引用访问同一份记录。
struct preemption_t {

  // 支持通过接口释放具体的抢占控制对象。
  virtual ~preemption_t() = default;

  // 抢占许可与本块已发生的抢占必须保存在同一个实例中。
  preemption_t() = default;
  preemption_t(const preemption_t&) = delete;
  preemption_t(preemption_t&&) = delete;

  // 查询本块是否允许冲突写入打断扫描。
  [[nodiscard]] virtual bool is_preemptable() const = 0;

  // 查询是否已经发生抢占，和当前是否允许抢占分开判断。
  [[nodiscard]] virtual bool was_preempted() const = 0;

  // 选块前根据上一次抢占消耗额度并调整块大小。
  virtual void adjust_parameters() = 0;

  /**
   *  Try to preempt the scrub.
   *  'true' (i.e. - preempted) if:
   *   preemptable && not already preempted
   */
  // 只有本次成功把可抢占的扫描标成已抢占时才返回真。
  virtual bool do_preempt() = 0;

  /**
   *  disables preemptions.
   *  Returns 'true' if we were already preempted
   */
  // 在同一临界区关闭后续抢占并读出此前结果，决定能否开始比图。
  virtual bool disable_and_test() = 0;
};

}  // namespace Scrub

// 状态机决定何时切换阶段，PG 巡检器在这些回调中操作队列、消息和后端。
struct ScrubMachineListener {
  // 从所属 PG 的配置读取副本预留是否允许排队。
  virtual CephContext *get_pg_cct() const = 0;
  virtual LogChannelRef &get_clog() const = 0;
  virtual int get_whoami() const = 0;
  virtual spg_t get_spgid() const = 0;
  // 借用当前 PG，异步预留回调另持强引用以覆盖等待期。
  virtual PG* get_pg() const = 0;

  /**
   * the OSD's performance counters interface ("logger")
   */
  // 会话从这里取得 OSD 级计数器，配合当前级别的下标使用。
  virtual PerfCounters* get_osd_perf_counters() const = 0;

  // 返回本轮深浅巡检对应的一组计数器下标。
  virtual const Scrub::ScrubCounterSet& get_unlabeled_counters() const = 0;

  /**
   * the set of labeled performance counters relevant to this scrub
   * (one of the four sets of counters maintained by the OSD)
   */
  // 返回记录对象阻塞、抢占等事件的带标签计数器。
  virtual PerfCounters* get_labeled_counters() const = 0;

  // 延时任务封装待投递事件，不要求定时器理解状态机类型。
  using scrubber_callback_t = std::function<void(void)>;
  // 句柄供取消同一个定时回调使用，由定时器管理其指向的上下文。
  using scrubber_callback_cancel_token_t = Context*;

  /**
   * schedule_callback_after
   *
   * cb will be invoked after least duration time has elapsed.
   * Interface implementation is responsible for maintaining and locking
   * a PG reference.  cb will be silently discarded if the interval has changed
   * between the call to schedule_callback_after and when the pg is locked.
   *
   * Returns an associated token to be used in cancel_callback below.
   */
  // 实现持有 PG 引用，到时取 PG 锁并验证映射区间后才调用回调。
  virtual scrubber_callback_cancel_token_t schedule_callback_after(
    ceph::timespan duration, scrubber_callback_t &&cb) = 0;

  /**
   * cancel_callback
   *
   * Attempts to cancel the callback to which the passed token is associated.
   * cancel_callback is best effort, the callback may still fire.
   * cancel_callback guarantees that exactly one of the two things will happen:
   * - the callback is destroyed and will not be invoked
   * - the callback will be invoked
   */
  // 取消时回调可能已离开定时队列，调用方仍须阻止迟到事件生效。
  virtual void cancel_callback(scrubber_callback_cancel_token_t) = 0;

  // 返回等待对象解锁的告警宽限时长，零表示不设告警。
  virtual ceph::timespan get_range_blocked_grace() = 0;

  // 将编码好的回图与请求对应的最小映射版本一起保留。
  struct MsgAndEpoch {
    // 引用保持回复消息存活到发送阶段。
    MessageRef m_msg;
    // 发送时沿用准备消息时保存的版本，避免读取下一请求的值。
    epoch_t m_epoch;
  };

  // 通过监听接口销毁实现时也要执行具体巡检器的清理。
  virtual ~ScrubMachineListener() = default;

  /// set the string we'd use in logs to convey the current state-machine
  /// state.
  virtual void set_state_name(const char* name) = 0;

  /// access the text specifying scrub level and whether it is a repair
  virtual std::string_view get_op_mode_text() const = 0;

  // 只有主端才按本地已应用版本等待本块更新。
  [[nodiscard]] virtual bool is_primary() const = 0;

  /// dequeue this PG from the OSD's scrub-queue
  // 退出主角色时注销本 PG 的调度并移除在队目标。
  virtual void rm_from_osd_scrubbing() = 0;

  /**
   * the FSM has entered the PrimaryActive state. That happens when
   * peered as a Primary, and achieving the 'active' state.
   */
  // 成为活动主 PG 后注册作业并排定深浅两项。
  virtual void schedule_scrub_with_osd() = 0;

  // 选择当前范围并排队通知可用或忙，调用返回时仍需等待结果事件。
  virtual void select_range_n_notify() = 0;

  /// walk the log to find the latest update that affects our chunk
  // 从预计写入日志和 PG 日志倒查范围内最新版本，无匹配时返回零版本。
  virtual eversion_t search_log_for_updates() const = 0;

  // 读取本地已应用进度，和本块所需的更新版本比较。
  virtual eversion_t get_last_update_applied() const = 0;

  // 返回本 PG 仍在向本地存储推送的恢复操作数。
  virtual int pending_active_pushes() const = 0;

  // 主端按保存的位置分步建图，返回负 EINPROGRESS 时已安排续跑。
  virtual int build_primary_map_chunk() = 0;

  // 副本返回零前已发图，返回 -EINPROGRESS 时已安排续跑，其他建图错误会终止进程。
  virtual int build_replica_map_chunk() = 0;

  // 在预留阶段结束后初始化主端后端、起始对象和统计。
  virtual void on_init() = 0;

  // 为副本收到的当前范围请求准备巡检后端。
  virtual void on_replica_init() = 0;

  // 清理单次回图使用的范围和后端，跨块预留由外层状态管理。
  virtual void replica_handling_done() = 0;

  /**
   * clears both internal scrub state, and some PG-visible flags:
   * - the two scrubbing PG state flags;
   * - primary/replica scrub position (chunk boundaries);
   * - primary/replica interaction state;
   * - the backend state;
   * Also runs pending callbacks, and clears the active flags.
   * Does not try to invoke FSM events.
   */
  // 持 PG 锁清理巡检标志、本地配额和等待操作，重置内部扫描状态。
  virtual void clear_pgscrub_state() = 0;

  /// Get time to sleep before next scrub
  // 以毫秒返回块间休眠时长，零仍需经工作队列重新调度。
  virtual std::chrono::milliseconds get_scrub_sleep_time() const = 0;

  /// Queues InternalSchedScrub for later
  // 按指定优先级排队续跑，工作项稍后才投递调度事件。
  virtual void queue_for_scrub_resched(Scrub::scrub_prio_t prio) = 0;

  /**
   * Ask all replicas for their scrub maps for the current chunk.
   */
  // 先登记每个待回图分片，再把范围、版本和抢占许可发给副本。
  virtual void get_replicas_maps(bool replica_can_preempt) = 0;

  // 复查摘要待办数，清零后按范围终点安排下一块或排队通知巡检结束。
  virtual void on_digest_updates() = 0;

  /// the part that actually finalizes a scrub
  // 汇总主端结果、更新巡检历史并安排后续巡检。
  virtual void scrub_finish() = 0;

  /**
   * The scrub session was aborted. We must restore the scheduling object
   * that triggered the scrub back to the queue - but we may have to update
   * it with changes requested (e.g. by an operator command).
   */
  // 按中止原因恢复调度，已经注销的 PG 不再重新入队。
  virtual void on_mid_scrub_abort(Scrub::delay_cause_t cause) = 0;

  /**
   * Prepare a MOSDRepScrubMap message carrying the requested scrub map
   * @param was_preempted - were we preempted?
   * @return the message, and the current value of 'm_replica_min_epoch' (which
   * is used when sending the message, but will be overwritten before that).
   */
  // 将副本图和抢占标记编码到回复，保留本次请求的版本。
  [[nodiscard]] virtual MsgAndEpoch prep_replica_map_msg(
    Scrub::PreemptionNoted was_preempted) = 0;

  /**
   * Send to the primary the pre-prepared message containing the requested map
   */
  // 把准备好的消息交给集群发送路径，主端另行核对收图状态。
  virtual void send_replica_map(const MsgAndEpoch& preprepared) = 0;

  /**
   * Let the primary know that we were preempted while trying to build the
   * requested map.
   */
  // 即使放弃扫描也要回报抢占，主端才可消掉该分片的等待记录。
  virtual void send_preempted_replica() = 0;

  // 本地已应用版本达到本块要求时才允许请求副本图。
  [[nodiscard]] virtual bool has_pg_marked_new_updates() const = 0;

  // 保存本块需要等待的最新版本，作为后续复查基准。
  virtual void set_subset_last_update(eversion_t e) = 0;

  // 检查当前 PG 区间起点是否已晚于本轮扫描记录的起点。
  [[nodiscard]] virtual bool was_epoch_changed() const = 0;

  // 借用巡检器内的控制对象，让写入路径与比图路径共享抢占结果。
  virtual Scrub::preemption_t& get_preemptor() = 0;

  /**
   *  a "technical" collection of the steps performed once all
   *  rep maps are available:
   *  - the maps are compared
   *  - the scrub region markers (start_ & end_) are advanced
   *  - callbacks and ops that were pending are allowed to run
   */
  // 比图后推进范围并释放等待写入，摘要更新仍可能在途。
  virtual void maps_compare_n_cleanup() = 0;

  // 记录向上取整到毫秒的完整会话耗时。
  virtual void set_scrub_duration(std::chrono::milliseconds duration) = 0;

  /**
   * Manipulate the 'I am being scrubbed now' Scrubber's flag
   */
  // 标记本轮已排队或正在执行，覆盖尚未开始建图的窗口。
  virtual void set_queued_or_active() = 0;
  // 清除本轮占用标记，和下次计划是否入队分开维护。
  virtual void clear_queued_or_active() = 0;

  /// note the epoch when the scrub session started
  // 进入会话前记录当前 PG 映射区间的起始版本。
  virtual void reset_epoch() = 0;

  /**
   * Our scrubbing is blocked, waiting for an excessive length of time for
   * our target chunk to be unlocked. We will set the corresponding flags,
   * both in the OSD_wide scrub-queue object, and in our own scrub-job object.
   * Both flags are used to report the unhealthy state in the log and in
   * response to scrub-queue queries.
   */
  // 超过宽限期后记录最初被阻塞的时刻并更新 OSD 统计。
  virtual void set_scrub_blocked(utime_t since) = 0;
  // 撤销已登记的长时间阻塞标记，调用前需确认已置位。
  virtual void clear_scrub_blocked() = 0;

  /**
   * the FSM interface into the "are we waiting for maps, either our own or from
   * replicas" state.
   * The FSM can only:
   * - mark the local map as available, and
   * - query status
   */
  // 解除本地建图等待，抢占后也可置位以便排空远端回复。
  virtual void mark_local_map_ready() = 0;

  // 同时要求本地已就绪和待回图分片集合为空。
  [[nodiscard]] virtual bool are_all_maps_available() const = 0;

  /// a log/debug interface
  virtual std::string dump_awaited_maps() const = 0;

  /// exposed to be used by the scrub_machine logger
  virtual std::ostream& gen_prefix(std::ostream& out) const = 0;

  /// sending cluster-log warnings
  virtual void log_cluster_warning(const std::string& msg) const = 0;

  /// delay next retry of this PG after a replica reservation failure
  // 有效拒绝触发按副本资源不足退避，并考虑另一级别的紧急度。
  virtual void flag_reservations_failure() = 0;

  /// is this scrub's urgency high enough, or must it reserve its replicas?
  // 按当前目标的紧急度判断是否需要向副本申请资源。
  [[nodiscard]] virtual bool is_reservation_required() const = 0;
};
