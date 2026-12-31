// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>

#include <boost/statechart/custom_reaction.hpp>
#include <boost/statechart/event.hpp>
#include <boost/statechart/event_base.hpp>
#include <boost/statechart/simple_state.hpp>
#include <boost/statechart/state.hpp>
#include <boost/statechart/state_machine.hpp>
#include <boost/statechart/transition.hpp>

#include "crimson/osd/projected_log.h"
#include "osd/recovery_types.h"
#include "osd/PGLog.h"
#include "osd/PeeringState.h"

namespace crimson::osd {

namespace sc = boost::statechart;

// 主端按对象顺序比较各分片的扫描结果，跨事件保存进度并委托监听器发起异步工作。
// 恢复消息由 PGShardManager 按 PG 映射送到执行核，区间表中的分片号只用于标识数据目标。
struct BackfillState {
  // 由 PGRecovery 承接扫描、恢复和预约回调。
  struct BackfillListener;
  // 提供配对目标、完成边界和已保留日志。
  struct PeeringFacade;
  // 提供主端尚在后端处理的日志视图。
  struct PGFacade;

  // events comes first
  // 本地扫描协程返回一个主端区间。
  struct PrimaryScanned : sc::event<PrimaryScanned> {
    // 同一对象可携带多个数据分片的版本。
    PrimaryBackfillInterval result;
    // 将扫描容器移入事件，接收端再补上发起扫描时保存的版本。
    PrimaryScanned(PrimaryBackfillInterval&& result)
      : result(std::move(result)) {
    }
  };

  // 对端摘要解码后连同来源一起交给等待中的扫描状态。
  struct ReplicaScanned : sc::event<ReplicaScanned> {
    // 按 OSD 和数据分片定位本轮请求，不能只按 OSD 匹配。
    pg_shard_t from;
    // 记录该目标返回的对象版本及本批的结束位置。
    ReplicaBackfillInterval result;
    // 移交摘要所有权，允许各目标按不同顺序返回。
    ReplicaScanned(pg_shard_t from, ReplicaBackfillInterval&& result)
      : from(std::move(from)),
        result(std::move(result)) {
    }
  };

  // 后端按对象报告一次推送完成，目标列表由恢复路径管理。
  struct ObjectPushed : sc::event<ObjectPushed> {
    // TODO: implement replica management; I don't want to follow
    // current convention where the backend layer is responsible
    // for tracking replicas.
    // 用对象键查找有序进度表中的待完成项。
    hobject_t object;
    // 完成时并入对端的统计，当前生产事件使用默认构造值。
    pg_stat_t stat;
    // PGRecovery 只传对象标识，事件不携带逐目标确认。
    ObjectPushed(hobject_t object)
      : object(std::move(object)) {
    }
  };

  // 首次预约启动比较，暂停后再次预约则唤醒原状态。
  struct Triggered : sc::event<Triggered> {
  };

  // 最后一个目标完成确认后请求进入终态。
  struct RequestDone : sc::event<RequestDone> {
  };

  // 暂停派发新工作，已发出的请求仍可回报结果。
  struct SuspendBackfill : sc::event<SuspendBackfill> {
  };

  // 预算耗尽且进度表为空时切换到专门等待额度的状态。
  struct RequestBudgetBlocked : sc::event<RequestBudgetBlocked> {
  };

  // 监听器取得并保留恢复额度后通知状态机重试。
  struct BudgetAvailable : sc::event<BudgetAvailable> {
  };

private:
  // internal events
  // 当前主端区间需要重新读取或续扫。
  struct RequestPrimaryScanning : sc::event<RequestPrimaryScanning> {
  };

  // 请求所有影响下一次比较的目标补充摘要。
  struct RequestReplicasScanning : sc::event<RequestReplicasScanning> {
  };

  // 暂停比较，等待推送回调或最后的完成确认。
  struct RequestWaiting : sc::event<RequestWaiting> {
  };

  // 跨扫描批次维护按对象排序的未结算操作。
  class ProgressTracker;

public:

  // 记录本轮起点，等待首次触发。
  struct Initial;
  // 合并主端与目标区间并派发差异。
  struct Enqueuing;
  // 等待本地后端列出对象版本。
  struct PrimaryScanning;
  // 汇集多个目标各自的摘要。
  struct ReplicasScanning;
  // 等待已派发工作的进度通知。
  struct Waiting;
  // 将回填完成交回配对流程。
  struct Done;
  // 没有可依赖的对象回调时单独等待恢复额度。
  struct BudgetBlocked;

  // 各短期状态通过同一台机器访问整轮回填的数据。
  struct BackfillMachine : sc::state_machine<BackfillMachine, Initial> {
    // 借用外层状态和监听器，接管两种门面的所有权。
    BackfillMachine(BackfillState& backfill_state,
                    BackfillListener& backfill_listener,
                    std::unique_ptr<PeeringFacade> peering_state,
                    std::unique_ptr<PGFacade> pg);
    // 机器销毁时释放门面，外部 PG 仍由调用方管理。
    ~BackfillMachine();
    // 状态切换后仍能访问原有区间和进度表。
    BackfillState& backfill_state;
    // 监听器由拥有本轮回填的恢复处理器提供。
    BackfillListener& backfill_listener;
    // 唯一持有访问配对状态的适配对象。
    std::unique_ptr<PeeringFacade> peering_state;
    // 唯一持有读取主端在途日志的适配对象。
    std::unique_ptr<PGFacade> pg;
    // 将事件排到当前反应之后，避免同步完成时递归分派。
    void post_event(const sc::event_base &e) {
      sc::state_machine<BackfillMachine, Initial>::post_event(e);
    }
  };

private:
  // 通过具体状态的上下文取得共享依赖，各状态无需另存一套引用。
  template <class S>
  struct StateHelper {
    StateHelper();
    ~StateHelper();

    // 取本轮可修改的区间和暂停标记。
    BackfillState& backfill_state() {
      return static_cast<S*>(this) \
        ->template context<BackfillMachine>().backfill_state;
    }
    // 把异步请求交给创建状态机的恢复处理器。
    BackfillListener& backfill_listener() {
      return static_cast<S*>(this) \
        ->template context<BackfillMachine>().backfill_listener;
    }
    // 更新统计时需要可写的配对门面。
    PeeringFacade& peering_state() {
      return *static_cast<S*>(this) \
        ->template context<BackfillMachine>().peering_state;
    }
    // 读取扫描后新增的主端日志。
    PGFacade& pg() {
      return *static_cast<S*>(this)->template context<BackfillMachine>().pg;
    }

    // 区间判定只需查看目标集合和边界。
    const PeeringFacade& peering_state() const {
      return *static_cast<const S*>(this) \
        ->template context<BackfillMachine>().peering_state;
    }
    // 只读判定沿用同一轮回填数据。
    const BackfillState& backfill_state() const {
      return static_cast<const S*>(this) \
        ->template context<BackfillMachine>().backfill_state;
    }
  };

public:

  // states
  // 未列入当前反应表的事件进入此状态并终止进程。
  struct Crashed : sc::simple_state<Crashed, BackfillMachine>,
                   StateHelper<Crashed> {
    // 将非法事件顺序作为不可恢复的内部错误。
    explicit Crashed();
  };

  // 初始状态只接受预约成功的触发事件。
  struct Initial : sc::state<Initial, BackfillMachine>,
                   StateHelper<Initial> {
    // 先匹配启动事件，其余事件落到兜底转移。
    using reactions = boost::mpl::list<
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    // 构造时固定最低进度和应收确认数。
    explicit Initial(my_context);
    // initialize after triggering backfill by on_activate_complete().
    // transit to Enqueuing.
    // 生产入口是 on_backfill_reserved，激活完成回调只清理旧状态。
    sc::result react(const Triggered&);
  };

  // 进入状态即比较一批对象，通过内部事件选择接下来的等待点。
  struct Enqueuing : sc::state<Enqueuing, BackfillMachine>,
                     StateHelper<Enqueuing> {
    // 根据缺少的区间、在途工作和额度选择下一状态。
    using reactions = boost::mpl::list<
      sc::transition<RequestPrimaryScanning, PrimaryScanning>,
      sc::transition<RequestReplicasScanning, ReplicasScanning>,
      sc::transition<RequestWaiting, Waiting>,
      sc::transition<RequestBudgetBlocked, BudgetBlocked>,
      sc::transition<sc::event_base, Crashed>>;
    // 本轮比较在构造期间执行，转移事件排在当前反应之后。
    explicit Enqueuing(my_context);

    // indicate whether there is any remaining work to do when it comes
    // to comparing the hobject_t namespace between primary and replicas.
    // true doesn't necessarily mean backfill is done -- there could be
    // in-flight pushes or drops which had been enqueued but aren't
    // completed yet.
    // 主端和所有目标都扫到末尾且对象已取尽才返回真。
    static bool all_enqueued(
      const PeeringFacade& peering_state,
      const PrimaryBackfillInterval& backfill_info,
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info);

  private:
    // 用常规日志和在途日志修正主端区间内的对象版本。
    void maybe_update_range();
    // 去掉已处理的前缀，避免重扫后重复派发。
    void trim_backfill_infos();

    // these methods take BackfillIntervals instead of extracting them from
    // the state to emphasize the relationships across the main loop.
    // 只判断当前各批是否耗尽，后面仍可能有下一批。
    bool all_emptied(
      const PrimaryBackfillInterval& local_backfill_info,
      const std::map<pg_shard_t,
                     ReplicaBackfillInterval>& peer_backfill_info) const;
    // 找到所有目标中最早需要比较的对象或区间边界。
    hobject_t earliest_peer_backfill(
      const std::map<pg_shard_t,
                     ReplicaBackfillInterval>& peer_backfill_info) const;
    // 任一目标需要续扫就暂停对象比较。
    bool should_rescan_replicas(
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
      const PrimaryBackfillInterval& backfill_info) const;
    // indicate whether a particular acting primary needs to scanned again
    // to process next piece of the hobject_t's namespace.
    // the logic is per analogy to replica_needs_scan(). See comments there.
    // 主端空批次挡住下一次比较且仍有后续区间时续扫。
    bool should_rescan_primary(
      const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
      const PrimaryBackfillInterval& backfill_info) const;

    // the result_t is intermediary between {remove,update}_on_peers() and
    // updating ReplicaBackfillIntervals in
    // trim_backfilled_object_from_intervals. This step is important
    // because it affects the main loop's condition, and thus deserves to be
    // exposed instead of being called deeply from {remove,update}_on_peers().
    // 将本次比较的消费范围交回主循环统一推进。
    struct [[nodiscard]] result_t {
      // 只收集首项命中的目标，缺少该对象的目标不能弹出首项。
      std::set<pg_shard_t> pbi_targets;
      // 本轮已作出处理决定的对象键，可能尚未推送完成。
      hobject_t new_last_backfill_started;
    };
    // 消费命中的目标首项并推进全局派发位置。
    void trim_backfilled_object_from_intervals(
      result_t&&,
      hobject_t& last_backfill_started,
      std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info);
    // 为主端缺少的对象安排逐目标删除。
    result_t remove_on_peers(const hobject_t& check);
    // 为缺失或版本不符的目标合并推送请求。
    result_t update_on_peers(const hobject_t& check);
  };

  // 主端扫描进行期间仍可接收早先对象的推送结果。
  struct PrimaryScanning : sc::state<PrimaryScanning, BackfillMachine>,
                           StateHelper<PrimaryScanning> {
    // 将扫描结果、推送完成、暂停恢复和最终确认分别分派。
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<PrimaryScanned>,
      sc::transition<RequestDone, Done>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    // 取得扫描版本基线并请求本地后端列举对象。
    explicit PrimaryScanning(my_context);
    // 结算已完成前缀，继续等待主端区间。
    sc::result react(ObjectPushed);
    // collect scanning result and transit to Enqueuing.
    // 接收区间，暂停期间只保存结果和继续比较的意图。
    sc::result react(PrimaryScanned);
    // 保留本次主端扫描的上下文。
    sc::result react(SuspendBackfill);
    // 仅在暂停期间已收到区间时直接恢复比较。
    sc::result react(Triggered);
  };

  // 一轮可同时等待多个目标，最后一份所需摘要才解除等待。
  struct ReplicasScanning : sc::state<ReplicasScanning, BackfillMachine>,
                            StateHelper<ReplicasScanning> {
    // 目标摘要和对象完成可以交错到达。
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::custom_reaction<ReplicaScanned>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<RequestDone, Done>,
      sc::transition<sc::event_base, Crashed>>;
    // 只向影响当前比较的目标发送请求。
    explicit ReplicasScanning(my_context);
    // collect scanning result; if all results are collected, transition
    // to Enqueuing will happen.
    // 结算先前推送，保留尚未返回的目标集合。
    sc::result react(ObjectPushed);
    // 按来源收取摘要并检查本轮是否收齐。
    sc::result react(ReplicaScanned);
    // 暂停后继续接收已请求的摘要。
    sc::result react(SuspendBackfill);
    // 根据暂停期间收齐与否选择比较或继续等。
    sc::result react(Triggered);

    // indicate whether a particular peer should be scanned to retrieve
    // ReplicaBackfillInterval for new range of hobject_t namespace.
    // true when bi.objects is exhausted, replica bi's end is not MAX,
    // and primary bi'begin is further than the replica's one.
    // 目标区间耗尽且边界不晚于主端时才可能需要下一批。
    static bool replica_needs_scan(
      const ReplicaBackfillInterval& replica_backfill_info,
      const PrimaryBackfillInterval& local_backfill_info);

  private:
    // 每个已请求但未收取摘要的目标占一项。
    std::set<pg_shard_t> waiting_on_backfill;
  };

  // 停止主动扫描，依靠后续完成事件推动状态转移。
  struct Waiting : sc::state<Waiting, BackfillMachine>,
                   StateHelper<Waiting> {
    // 推送完成可重启比较，全部目标确认则直接结束。
    using reactions = boost::mpl::list<
      sc::custom_reaction<ObjectPushed>,
      sc::transition<RequestDone, Done>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    // 进入等待时不再发起额外请求。
    explicit Waiting(my_context);
    // 先结算对象再决定是否重新检查预算和区间。
    sc::result react(ObjectPushed);
    // 记录暂停，允许已派发推送完成。
    sc::result react(SuspendBackfill);
    // 暂停期间已有推送回报时重新检查可派发工作。
    sc::result react(Triggered);
  };

  // 进入终态即向监听器报告本轮结束。
  struct Done : sc::state<Done, BackfillMachine>,
                StateHelper<Done> {
    // 只容忍迟到的暂停通知。
    using reactions = boost::mpl::list<
      sc::custom_reaction<SuspendBackfill>,
      sc::transition<sc::event_base, Crashed>>;
    // 通知配对状态机安排后续处理。
    explicit Done(my_context);
    // 回填已结束，暂停不再产生待恢复工作。
    sc::result react(SuspendBackfill) {
      return discard_event();
    }
  };

  // 进度表为空时通过额度回调打破无对象可唤醒的等待。
  struct BudgetBlocked : sc::state<BudgetBlocked, BackfillMachine>,
                         StateHelper<BudgetBlocked> {
    // 额度到达与暂停恢复的先后次序由暂停标记协调。
    using reactions = boost::mpl::list<
      sc::custom_reaction<BudgetAvailable>,
      sc::custom_reaction<SuspendBackfill>,
      sc::custom_reaction<Triggered>,
      sc::transition<sc::event_base, Crashed>>;
    // 请监听器异步获取一个恢复额度。
    explicit BudgetBlocked(my_context ctx);
    // 有额度时恢复比较，暂停中则记下唤醒。
    sc::result react(BudgetAvailable);
    // 保留正在等待的额度请求。
    sc::result react(SuspendBackfill);
    // 若额度尚未到达，恢复后仍留在当前状态。
    sc::result react(Triggered);
  };

  // 创建一轮回填并进入初态，由监听器另行触发派发。
  BackfillState(BackfillListener& backfill_listener,
                std::unique_ptr<PeeringFacade> peering_state,
                std::unique_ptr<PGFacade> pg);
  // 丢弃本轮暂存的扫描和进度数据。
  ~BackfillState();

  // 外部回调在没有事件正在处理时同步分派，参数持有事件直至调用返回。
  void process_event(
    boost::intrusive_ptr<const sc::event_base> evt) {
    backfill_machine.process_event(*std::move(evt));
  }

  // 允许 PG 在区间比较之外为指定目标登记并请求对象推送。
  void enqueue_standalone_push(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);
  // 将额外删除交给已有恢复流程，实际版本取自各目标缺失记录。
  void enqueue_standalone_delete(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);


  // 当前反应尚未退出时由监听器排队投递完成事件。
  void post_event(boost::intrusive_ptr<const sc::event_base> evt) {
    backfill_machine.post_event(*std::move(evt));
  }

  // 检查是否正在处理事件，供同步返回的回调选择投递方式。
  bool is_triggered() const {
    return backfill_machine.triggering_event() != nullptr;
  }

  // 返回已开始处理的位置，不能据此认定对端已确认。
  hobject_t get_last_backfill_started() const {
    return last_backfill_started;
  }

  // 每次 FINISH_ACK 消耗一个名额，此处没有按来源去重。
  // 对端先发起确认发送再提交进度事务，收到确认不能证明该事务已落盘。
  void backfill_target_done() {
    // 拒绝在计数耗尽后继续扣减。
    ceph_assert(replicas_in_backfill > 0);
    replicas_in_backfill--;
    // 只有最后一次确认才直接派发结束事件。
    if (!replicas_in_backfill) {
      backfill_machine.process_event(RequestDone{});
    }
  }
private:
  // 分开记录调度暂停和等待条件是否已经满足。
  struct backfill_suspend_state_t {
    // 为真时结果仍可记账，但暂缓回到比较循环。
    bool suspended = false;
    // 等待中的结果在暂停期间到达时置位。
    bool should_go_enqueuing = false;
  } backfill_suspend_state;
  // 供各异步结果处理函数检查是否允许立即比较。
  bool is_suspended() const {
    return backfill_suspend_state.suspended;
  }
  // 新一次暂停必须从运行中进入，并清除上次唤醒意图。
  void on_suspended() {
    ceph_assert(!is_suspended());
    backfill_suspend_state = {true, false};
  }
  // 取出延迟的转移决定并一次性清除两项标记。
  bool on_resumed() {
    auto go_enqueuing = backfill_suspend_state.should_go_enqueuing;
    backfill_suspend_state = {false, false};
    return go_enqueuing;
  }
  // 只允许在暂停期间登记延迟唤醒，多次登记合并为一次。
  void go_enqueuing_on_resume() {
    ceph_assert(is_suspended());
    backfill_suspend_state.should_go_enqueuing = true;
  }
  // 所有目标共享的派发游标，完成边界由进度表另行推进。
  hobject_t last_backfill_started;
  // 主端当前批次及其日志重放基线。
  PrimaryBackfillInterval backfill_info;
  // 按目标保存独立区间，允许快慢目标处在不同位置。
  std::map<pg_shard_t, ReplicaBackfillInterval> peer_backfill_info;
  // 持有当前状态和事件队列，供后声明的跟踪器引用。
  BackfillMachine backfill_machine;
  // 同一轮的推送可跨多次状态切换后才完成。
  std::unique_ptr<ProgressTracker> progress_tracker;
  // 剩余目标确认数，进入初态时按目标数初始化。
  size_t replicas_in_backfill = 0;
};

// BackfillListener -- an interface used by the backfill FSM to request
// low-level services like issueing `MOSDPGPush` or `MOSDPGBackfillRemove`.
// The goals behind the interface are: 1) unittestability; 2) possibility
// to retrofit classical OSD with BackfillState. For the second reason we
// never use `seastar::future` -- instead responses to the requests are
// conveyed as events; see ObjectPushed as an example.
// 回填机只发出请求，异步等待、限流和消息发送由 PGRecovery 承担。
struct BackfillState::BackfillListener {
  // 请求目标从指定边界返回一批摘要，响应通过 ReplicaScanned 交回。
  virtual void request_replica_scan(
    const pg_shard_t& target,
    const hobject_t& begin,
    const hobject_t& end) = 0;

  // 从主端指定位置扫描，结果由 PrimaryScanned 带回。
  virtual void request_primary_scan(
    const hobject_t& begin) = 0;

  // 按对象和所需版本向一组目标发起恢复，完成后按对象通知。
  virtual void enqueue_push(
    const hobject_t& obj,
    const eversion_t& v,
    const std::vector<pg_shard_t> &peers) = 0;

  // 将目标摘要中的对象和版本暂存到该目标的删除消息。
  virtual void enqueue_drop(
    const pg_shard_t& target,
    const hobject_t& obj,
    const eversion_t& v) = 0;

  // 对已在恢复的对象按目标缺失记录发送恢复删除。
  virtual void send_recovery_deletes(
    const hobject_t& obj,
    const std::vector<pg_shard_t>& peers) = 0;

  // 发送暂存的回填删除消息并清空批次。
  virtual void maybe_flush() = 0;

  // 只推进落后的目标，到最大边界时发送结束消息。
  virtual void update_peers_last_backfill(
    const hobject_t& new_last_backfill) = 0;

  // 检查已有预留额度或恢复限流器是否允许继续。
  virtual bool budget_available() const = 0;

  // 让配对流程接收回填结束事件。
  virtual void backfilled() = 0;

  // 在没有在途对象可唤醒时异步等待额度并回送 BudgetAvailable。
  virtual void request_budget_retry() = 0;

  // 允许实现类通过监听接口析构。
  virtual ~BackfillListener() = default;
};

// PeeringFacade -- a facade (in the GoF-defined meaning) simplifying
// the interface of PeeringState. The motivation is to have an inventory
// of behaviour that must be provided by a unit test's mock.
// 把区间比较所需的目标、日志和统计操作限制在配对接口内。
struct BackfillState::PeeringFacade {
  // 返回各目标已完成位置的最小值。
  virtual hobject_t earliest_backfill() const = 0;
  // 提供本轮要比较的目标分片集合。
  virtual const std::set<pg_shard_t>& get_backfill_targets() const = 0;
  // 查询单个目标已处理到的对象键。
  virtual const hobject_t& get_peer_last_backfill(pg_shard_t peer) const = 0;
  // 借用常规 PG 日志以检查可重放内容。
  virtual const PGLog& get_pg_log() const = 0;
  // 给主端扫描提供已提交版本基线。
  virtual eversion_t get_pg_committed_to() const = 0;
  // 判断某次扫描之后的日志是否仍完整保留。
  virtual const eversion_t& get_log_tail() const = 0;

  // the performance impact of `std::function` has not been considered yet.
  // If there is any proof (from e.g. profiling) about its significance, we
  // can switch back to the template variant.
  // 回调逐条借用日志项，直接修正当前主端区间。
  using scan_log_func_t = std::function<void(const pg_log_entry_t&)>;
  // 从所给版本之后按序重放常规日志。
  virtual void scan_log_after(eversion_t, scan_log_func_t) const = 0;

  // 检查返回摘要的来源是否仍是目标。
  virtual bool is_backfill_target(pg_shard_t peer) const = 0;
  // 在发布新边界之前累计该对象对各落后目标的统计。
  virtual void update_complete_backfill_object_stats(const hobject_t &hoid,
                                             const pg_stat_t &stats) = 0;
  // 确认配对流程已进入回填阶段。
  virtual bool is_backfilling() const = 0;
  // 为目标缺失表登记需要恢复的对象版本。
  virtual void prepare_backfill_for_missing(
    const hobject_t &soid,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers) = 0;
  // 读取数据分片编号映射所需的池信息。
  virtual const pg_pool_t& get_pool() const = 0;
  // 由机器通过基类指针释放具体门面。
  virtual ~PeeringFacade() {}
};

// PGFacade -- a facade (in the GoF-defined meaning) simplifying the huge
// interface of crimson's PG class. The motivation is to have an inventory
// of behaviour that must be provided by a unit test's mock.
// 提供主端提交给后端但尚未全部反映在常规日志中的变更视图。
struct BackfillState::PGFacade {
  // 给区间更新提供应追到的最新版本。
  virtual const eversion_t& get_projected_last_update() const = 0;
  // 读取常规日志之外的在途条目。
  virtual const ProjectedLog& get_projected_log() const = 0;

  virtual std::ostream &print(std::ostream &out) const = 0;
  // 释放适配对象时不转移 PG 的所有权。
  virtual ~PGFacade() {}
};
std::ostream &operator<<(std::ostream &out, const BackfillState::PGFacade &pg);

// 将可能乱序返回的对象完成事件折算为可以连续推进的进度。
class BackfillState::ProgressTracker {
  // TODO: apply_stat,
  // 区分必须等回调的推送、无需单独回调的删除和已返回的推送。
  enum class op_stage_t {
    // 此对象阻止完成边界越过它。
    enqueued_push,
    // 删除可随连续前缀一起结算。
    enqueued_drop,
    // 已收到回调，可能还被更早的推送挡住。
    completed_push,
  };

  // 每个对象共用一份阶段和待累加统计。
  struct registry_item_t {
    // 决定是否可从有序表头移除该对象。
    op_stage_t stage;
    // 推送回报前为空，删除从登记时就带默认统计。
    std::optional<pg_stat_t> stats;
  };

  // 借用所属机器以取得同一轮的区间与监听器。
  BackfillMachine& backfill_machine;
  // 对象键排序决定统计和完成边界的发布顺序。
  std::map<hobject_t, registry_item_t> registry;
  // count of registry entries at enqueued_push stage, awaiting ObjectPushed.
  // 按对象计数，多目标共享一次推送回报。
  size_t num_pending_pushes = 0;

  // 检查区间是否已全部派发并更新最终游标。
  BackfillState& backfill_state() {
    return backfill_machine.backfill_state;
  }
  // 读取最低边界并向配对状态累计统计。
  PeeringFacade& peering_state() {
    return *backfill_machine.peering_state;
  }
  // 通过监听器向目标发布新的完成边界。
  BackfillListener& backfill_listener() {
    return backfill_machine.backfill_listener;
  }
  PGFacade& pg() {
    return *backfill_machine.pg;
  }

public:
  // 跟踪器随外层回填状态销毁，引用的机器先于它构造。
  ProgressTracker(BackfillMachine& backfill_machine)
    : backfill_machine(backfill_machine) {
  }

  // 表为空才表示没有待结算对象，删除也算在内。
  bool tracked_objects_completed() const;

  // true when no push operations are awaiting ObjectPushed completion.
  // 只检查未回报的推送，允许表中仍存在删除项。
  bool tracked_pushes_completed() const {
    return num_pending_pushes == 0;
  }

  // 首次插入该对象返回真，重复登记不增加待回报数。
  bool enqueue_push(const hobject_t&);
  // 同一对象在多个目标上的删除合并记账。
  void enqueue_drop(const hobject_t&);
  // 记录一次完成并释放连续前缀，布尔值控制能否直接发布最大边界。
  void complete_to(const hobject_t&, const pg_stat_t&, bool may_push_to_max);

  // drain all remaining drop entries from the registry, updating stats.
  // 所有推送完成后结算剩余删除，避免等待不存在的删除回调。
  void complete_drops();
};

} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::BackfillState::PGFacade>
  : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::osd::BackfillState::BudgetBlocked>
  : fmt::ostream_formatter {};
#endif

