// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <utility>

#include "crimson/common/operation.h"
#include "crimson/net/Connection.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/scheduler/scheduler.h"
#include "osd/osd_types.h"

namespace crimson::os::seastore {
  template<class OpT>
  class OperationProxyT;
}

namespace crimson::osd {

/// Ordering stages for a class of operations ordered by PG.
// 连接侧在确定目标执行核前，按阶段保持同类请求的进入顺序。
struct ConnectionPipeline {
  // 先等本地 OSD 激活，后续请求不能在此阶段抢先通过。
  struct AwaitActive : OrderedExclusivePhaseT<AwaitActive> {
    static constexpr auto type_name =
      "ConnectionPipeline::await_active";
  } await_active;

  // 串行等待请求所需的 OSDMap 纪元。
  struct AwaitMap : OrderedExclusivePhaseT<AwaitMap> {
    static constexpr auto type_name =
      "ConnectionPipeline::await_map";
  } await_map;

  // 映射就绪后按 PG 标识取得或建立执行核与存储索引的对应关系。
  struct GetPGMapping : OrderedExclusivePhaseT<GetPGMapping> {
    static constexpr auto type_name =
      "ConnectionPipeline::get_pg_mapping";
  } get_pg_mapping;
};

// 由目标执行分片提供的排队阶段，供能够创建 PG 的操作使用。
struct PerShardPipeline {
  // 在目标核上串行协调 PG 创建或等待已有创建完成。
  struct CreateOrWaitPG : OrderedExclusivePhaseT<CreateOrWaitPG> {
    static constexpr auto type_name =
      "PerShardPipeline::create_or_wait_pg";
  } create_or_wait_pg;
};

// 每个 PG 单独排列对等事件，分开等待映射和修改对等状态。
struct PGPeeringPipeline {
  // 对等事件先按顺序等到所需映射。
  struct AwaitMap : OrderedExclusivePhaseT<AwaitMap> {
    static constexpr auto type_name = "PeeringEvent::PGPipeline::await_map";
  } await_map;
  // 同一 PG 的对等处理阶段一次只运行一个事件。
  struct Process : OrderedExclusivePhaseT<Process> {
    static constexpr auto type_name = "PeeringEvent::PGPipeline::process";
  } process;
};

// 请求从 PG 级排队转入对象级排队前共用的阶段。
struct CommonPGPipeline {
  // 允许并发等待映射和激活，离开时仍遵循进入顺序。
  struct WaitPGReady : OrderedConcurrentPhaseT<WaitPGReady> {
    static constexpr auto type_name = "CommonPGPipeline:::wait_pg_ready";
  } wait_pg_ready;
  // 串行确定对象排序入口，随后可按不同头对象分别推进。
  struct GetOBC : OrderedExclusivePhaseT<GetOBC> {
    static constexpr auto type_name = "CommonPGPipeline:::get_obc";
  } get_obc;
};

// 副本操作和纠删码网络子写按 PG 组织提交及回复顺序。
struct PGRepopPipeline {
  // 独占处理直到日志登记并发起存储提交，快照索引等待也在此阶段内。
  struct Process : OrderedExclusivePhaseT<Process> {
    static constexpr auto type_name = "PGRepopPipeline::process";
  } process;
  // 多个事务可以同时等待本地提交，即使后发事务先完成也要按进入顺序退出。
  struct WaitCommit : OrderedConcurrentPhaseT<WaitCommit> {
    static constexpr auto type_name = "PGRepopPipeline::wait_repop";
  } wait_commit;
  // 提交成功后顺序进入发送阶段，防止后续确认越过前序确认。
  struct SendReply : OrderedExclusivePhaseT<SendReply> {
    static constexpr auto type_name = "PGRepopPipeline::send_reply";
  } send_reply;
};

// 头对象提供的流水线让针对同一快照族的请求按序移交。
struct CommonOBCPipeline {
  // 串行执行对象操作和发起提交，避免同一对象的后续修改抢先。
  struct Process : OrderedExclusivePhaseT<Process> {
    static constexpr auto type_name = "CommonOBCPipeline::process";
  } process;
  // 允许多个操作同时等待全部提交，按进入顺序转向回复阶段。
  struct WaitRepop : OrderedConcurrentPhaseT<WaitRepop> {
    static constexpr auto type_name = "CommonOBCPipeline::wait_repop";
  } wait_repop;
  // 同一对象流水线中的请求依次发送结果。
  struct SendReply : OrderedExclusivePhaseT<SendReply> {
    static constexpr auto type_name = "CommonOBCPipeline::send_reply";
  } send_reply;
};


// 操作类型值同时作为分片内注册表的下标。
enum class OperationTypeCode {
  // 外部客户端请求与内部发起的对象请求分开登记。
  client_request = 0,
  // 对等事件、推进映射和建立 PG 各有独立登记位置。
  peering_event,
  pg_advance_map,
  pg_creation,
  // 副本请求和确认分别登记，纠删码子操作另有类型。
  replicated_request,
  replicated_request_reply,
  // 区分调度恢复的父操作和派生的子操作。
  background_recovery,
  background_recovery_sub,
  internal_client_request,
  historic_client_request,
  historic_slow_client_request,
  // 缺失日志更新和对应应答按方向登记。
  logmissing_request,
  logmissing_request_reply,
  // 快照裁剪批次和具体对象的裁剪工作分别跟踪。
  snaptrim_event,
  snaptrimobj_subevent,
  scrub_requested,
  scrub_message,
  scrub_find_range,
  scrub_reserve_range,
  scrub_scan,
  scrub_sleep,
  scrub_digest_update,
  scrub_snap_mapper_repair,
  pgpct_request,
  // 纠删码子读、子写及其回复共用此类操作入口。
  ecrep_request,
  snap_trim_initiate,
  // 末尾哨兵给出类型总数，不能作为实际操作下标。
  last_op
};

static constexpr const char* const OP_NAMES[] = {
  "client_request",
  "peering_event",
  "pg_advance_map",
  "pg_creation",
  "replicated_request",
  "replicated_request_reply",
  "background_recovery",
  "background_recovery_sub",
  "internal_client_request",
  "historic_client_request",
  "historic_slow_client_request",
  "logmissing_request",
  "logmissing_request_reply",
  "snaptrim_event",
  "snaptrimobj_subevent",
  "scrub_requested",
  "scrub_message",
  "scrub_find_range",
  "scrub_reserve_range",
  "scrub_scan",
  "scrub_sleep",
  "scrub_digest_update",
  "scrub_snap_mapper_repair",
  "pgpct_request",
  "ecrep_request",
  "snap_trim_initiate",
};

// prevent the addition of OperationTypeCode-s with no matching OP_NAMES entry:
static_assert(
  (sizeof(OP_NAMES)/sizeof(OP_NAMES[0])) ==
  static_cast<int>(OperationTypeCode::last_op));

// 为 OSD 操作统一指定 PG 区间变化及停止时的中断条件。
struct InterruptibleOperation : Operation {
  // 异步结果在延续执行前可按操作起始纪元检查 PG 状态。
  template <typename ValuesT = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, ValuesT>;
  // 将普通等待包装成受相同条件约束的等待链。
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
};

// 从具体操作类型取得注册表索引，并提供跨异步阶段持有操作的引用。
template <typename T>
struct OperationT : InterruptibleOperation {
  static constexpr const char *type_name = OP_NAMES[static_cast<int>(T::type)];
  // 可变引用随请求移交，跨核派发前要求只剩一个持有者。
  using IRef = boost::intrusive_ptr<T>;
  // 只读引用也能延长操作生存期。
  using ICRef = boost::intrusive_ptr<const T>;

  // 注册和迁移操作时用此编号选择对应的操作链表。
  unsigned get_type() const final {
    return static_cast<unsigned>(T::type);
  }

  const char *get_type_name() const final {
    return T::type_name;
  }

  // 允许经基类销毁具体操作及其持有的资源。
  virtual ~OperationT() = default;

private:
  virtual void dump_detail(ceph::Formatter *f) const = 0;
};

// 请求移交给 PG 所属执行核时，将本地连接引用改为可跨核持有的引用。
class RemoteOperation {
  // 接收核上的原始连接引用，准备移交时移出。
  crimson::net::ConnectionRef l_conn;
  // 目标核持有的跨核连接引用，同核派发也会建立这种表示。
  crimson::net::ConnectionXcoreRef r_conn;

public:
  // 新收到的请求先接管本地连接，尚未执行分片移交。
  RemoteOperation(crimson::net::ConnectionRef &&conn)
    : l_conn(std::move(conn)) {}

  // 只允许在移交前访问本地连接，例如为跨核排序分配序号。
  crimson::net::Connection &get_local_connection() {
    assert(l_conn);
    assert(!r_conn);
    return *l_conn;
  };

  // 移交结束后取连接，调用方无须根据是否真正跨核再分支。
  crimson::net::Connection &get_foreign_connection() {
    assert(r_conn);
    assert(!l_conn);
    return *r_conn;
  };

  // 在接收核封装原连接引用，供分片管理器随操作一起移交。
  crimson::net::ConnectionFFRef prepare_remote_submission() {
    assert(l_conn);
    assert(!r_conn);
    // 外部引用让原连接引用能回到所属核释放。
    auto ret = seastar::make_foreign(std::move(l_conn));
    // 清空本地槽，此后要等目标核完成接管才能再次取连接。
    l_conn.reset();
    return ret;
  }

  // 在目标执行核接收连接封装，只能接管一次。
  void finish_remote_submission(crimson::net::ConnectionFFRef conn) {
    assert(conn);
    assert(!l_conn);
    assert(!r_conn);
    // 在当前核建立可共享的外部引用，连接本身仍属于原核。
    r_conn = make_local_shared_foreign(std::move(conn));
  }

  // 允许移交前后共用此访问入口，移交途中两个槽都为空时不能调用。
  crimson::net::Connection &get_connection() const {
    // 尚在接收阶段就使用本地引用。
    if (l_conn) {
      return *l_conn;
    } else {
      // 本地槽已空时必须已经在目标端完成接管。
      assert(r_conn);
      return *r_conn;
    }
  }

  /**
   * get_remote_connection
   *
   * Return a reference to the remote connection to allow caller to
   * perform a copy only as needed.
   */
  // 借出跨核引用槽，让确需延长连接寿命的调用方再复制。
  crimson::net::ConnectionXcoreRef &get_remote_connection() {
    return r_conn;
  }
};

// 为具体操作提供带等待事件的异步调用入口。
template <class T>
class TrackableOperationT : public OperationT<T> {
  T* that() {
    return static_cast<T*>(this);
  }
  const T* that() const {
    return static_cast<const T*>(this);
  }

protected:
  template<class EventT>
  decltype(auto) get_event() {
    // all out derivates are supposed to define the list of tracking
    // events accessible via `std::get`. This will usually boil down
    // into an instance of `std::tuple`.
    return std::get<EventT>(that()->tracking_events);
  }

  template<class EventT>
  decltype(auto) get_event() const {
    return std::get<EventT>(that()->tracking_events);
  }

  using OperationT<T>::OperationT;

  struct StartEvent : TimeEvent<StartEvent> {};
  struct CompletionEvent : TimeEvent<CompletionEvent> {};

  template <class EventT, class... Args>
  void track_event(Args&&... args) {
    // the idea is to have a visitor-like interface that allows to double
    // dispatch (backend, blocker type)
    get_event<EventT>().trigger(*that(), std::forward<Args>(args)...);
  }

  // 将请求实例和对应阻塞事件绑定，供阶段或等待器使用。
  template <class BlockingEventT>
  typename BlockingEventT::template Trigger<T>
  get_trigger() {
    return {get_event<BlockingEventT>(), *that()};
  }

  // 按调用方选择决定是否把阻塞等待纳入中断链。
  template <class BlockingEventT, class InterruptorT=void, class F>
  auto with_blocking_event(F&& f) {
    // 先把触发器传给实际排队逻辑，取得等待结果。
    auto ret = std::forward<F>(f)(get_trigger<BlockingEventT>());
    // 未指定中断器时原样返回等待结果。
    if constexpr (std::is_same_v<InterruptorT, void>) {
      return ret;
    } else {
      using ret_t = decltype(ret);
      // 指定中断器时保留结果类型并转交等待状态。
      return typename InterruptorT::template futurize_t<ret_t>{std::move(ret)};
    }
  }

public:
  static constexpr bool is_trackable = true;
  // 默认要求找到 PG，允许无需 PG 的派生操作覆盖该约束。
  virtual bool requires_pg() const {
    return true;
  }
};

// 通过具体请求持有的句柄在连接、执行分片和 PG 阶段之间移交。
template <class T>
class PhasedOperationT : public TrackableOperationT<T> {
  // 继承具体操作的事件和等待封装。
  using base_t = TrackableOperationT<T>;

  // 取回实际请求以访问它选择的流水线句柄。
  T* that() {
    return static_cast<T*>(this);
  }
  // 在只读访问中保留具体请求的常量限定。
  const T* that() const {
    return static_cast<const T*>(this);
  }

protected:
  using TrackableOperationT<T>::TrackableOperationT;

  // 进入下一阶段前可能需要等待上一阶段的退出屏障。
  template <class InterruptorT=void, class StageT>
  auto enter_stage(StageT& stage) {
    // 将目标阶段的排队等待与调用方指定的中断器关联。
    return this->template with_blocking_event<typename StageT::BlockingEvent,
	                                      InterruptorT>(
      [&stage, this] (auto&& trigger) {
        // delegated storing the pipeline handle to let childs to match
        // the lifetime of pipeline with e.g. ConnectedSocket (important
        // for ConnectionPipeline).
        // 由请求保存句柄，使阶段占用能跨越当前异步调用。
        return that()->get_handle().template enter<T>(stage, std::move(trigger));
    });
  }

  // 仅在上一阶段退出和下一阶段进入都无需等待时同步切换。
  template <class StageT>
  void enter_stage_sync(StageT& stage) {
    // 子写从独占处理转入并发等提交时，用同步切换固定排队顺序。
    that()->get_handle().template enter_sync<T>(
        stage, this->template get_trigger<typename StageT::BlockingEvent>());
  }

  // 允许存储操作代理使用受保护的阶段切换接口。
  template <class OpT>
  friend class crimson::os::seastore::OperationProxyT;

  // PGShardManager::start_pg_operation needs access to enter_stage, we can make this
  // more sophisticated later on
  // 分片管理器在定位 PG 前负责驱动连接侧阶段。
  friend class PGShardManager;
};

/**
 * Maintains a set of lists of all active ops.
 */
// 每个执行分片按操作类型保存登记链表，跨核时从源表移入目标表。
struct OSDOperationRegistry : OperationRegistryT<
  static_cast<size_t>(OperationTypeCode::last_op)
> {
  // 使用本核编号区分各执行分片创建的操作编号。
  OSDOperationRegistry();

  // 停机时由基类调用清理钩子，随后等待注册项排空。
  void do_stop() override;

  void put_historic(const class ClientRequest& op);
  void _put_historic(
    op_list& list,
    const class ClientRequest& op,
    uint64_t max);

  size_t dump_historic_client_requests(ceph::Formatter* f) const;
  size_t dump_slowest_historic_client_requests(ceph::Formatter* f) const;
  void visit_ops_in_flight(std::function<void(const ClientRequest&)>&& visit);

private:
  size_t num_recent_ops = 0;
  size_t num_slow_ops = 0;
};
/**
 * Limit concurrent operations while reserving capacity for their dependencies.
 * Dependency levels decide which operations can run; the scheduler chooses
 * among those operations and charges QoS service only when they are admitted.
 */
// 在当前执行分片按依赖层级限制并发，再由调度器选择可运行请求。
class OperationThrottler : public BlockerT<OperationThrottler>,
			private md_config_obs_t {
  friend BlockerT<OperationThrottler>;
  friend class OperationThrottlerTest;
  static constexpr const char* type_name = "OperationThrottler";

  // Perf counters used to capture mClock throttling behavior per op class
  std::unordered_map<SchedulerClass, uint64_t> throttled_ops;
  std::unordered_map<SchedulerClass, uint64_t> total_wait_ms;
  std::unordered_map<SchedulerClass, uint64_t> max_wait_ms;
  std::unordered_map<SchedulerClass, seastar::metrics::histogram> wait_hist;
  seastar::metrics::metric_groups metrics;

public:
  // 订阅并发配置，调度器由初始化入口另行创建。
  OperationThrottler(ConfigProxy &conf);
  // 启动一次后台出队循环，重复启动不会创建第二个循环。
  void start();
  // 停止出队并中止尚在调度器排队的等待项。
  seastar::future<> stop();

  // 监听调度并发上限的变化。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 收到配置变化后重读并发额度。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) final;
  // 非零上限至少容纳各层预留和一个前台请求，更新后唤醒调度循环。
  void update_from_config(const ConfigProxy &conf);

  // 叶子操作、恢复和前台请求按依赖深度分层，独立于服务质量类别。
  using throttle_level_t = crimson::osd::scheduler::throttle_level_t;

  // true if an operation at the given level would be admitted right now
  // 检查本层及其依赖层的剩余额度，不代表已经取得名额。
  bool available(throttle_level_t level) const;

  // The returned guard releases concurrency capacity, not QoS service
  // already charged at admission. Hold it for the throttled operation's whole
  // lifetime.  Dropping it at acquisition frees the slot immediately and the
  // operation never counts against max_in_progress.
  // 取得名额后由唯一守卫跨异步等待保留，作用域结束时自动归还。
  class [[nodiscard("discarding the guard releases the throttle slot immediately")]] ThrottleReleaser {
    // 指向负责记账的限流器，移交后的源守卫置空。
    OperationThrottler *parent = nullptr;
    // 保存准入层级，释放时必须扣减同一层的计数。
    throttle_level_t level = throttle_level_t::foreground;
  public:
    // 只在排队获准后构造与本次准入匹配的守卫。
    ThrottleReleaser(OperationThrottler *parent, throttle_level_t level)
      : parent(parent), level(level) {}
    // 禁止复制，避免一份额度归还两次。
    ThrottleReleaser(const ThrottleReleaser &) = delete;
    // 移动时一并撤销源对象的释放责任。
    ThrottleReleaser(ThrottleReleaser &&rhs) noexcept
      : parent(std::exchange(rhs.parent, nullptr)), level(rhs.level) {}

    // 正常退出或异常展开都会尝试归还名额。
    ~ThrottleReleaser() {
      // 仅仍拥有额度的守卫负责扣减计数并唤醒调度循环。
      if (parent) {
	parent->release_throttle(level);
      }
    }
  };

  void record_throttle_wait(SchedulerClass op_class, uint64_t wait_ms);
  // 以调度参数和依赖层级申请名额，可附带排队取消源。
  auto get_throttle(crimson::osd::scheduler::params_t params,
                    throttle_level_t level,
                    seastar::abort_source *abort = nullptr) {
    auto start = seastar::steady_clock_type::now();
    // 等到后台循环把请求从排队转为在执行，取消或停机异常不会创建守卫。
    return acquire_throttle(
      params, level, abort
    ).then([this, start, klass = params.klass, level] {
      auto wait_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      seastar::steady_clock_type::now() - start).count();
      record_throttle_wait(klass, wait_ms);
      // 返回值必须由请求保留到受限工作结束。
      return ThrottleReleaser{this, level};
    });
  }
  void register_metrics(const std::string &sched_type);
  // 根据本核编号、设备类型和配置创建调度器并装入并发上限。
  void initialize_scheduler(CephContext* cct, ConfigProxy &conf, bool is_rotational, int whoami);
private:
  void dump_detail(Formatter *f) const final;

  // 调度器保管等待项，并在允许的依赖层级内选择下一项。
  crimson::osd::scheduler::SchedulerRef scheduler;

  // 层级枚举的末尾哨兵决定计数数组长度。
  static constexpr size_t num_levels = std::to_underlying(throttle_level_t::count);
  // 每跨一层为下层依赖保留一个执行位置。
  static constexpr uint64_t reserved_per_level = 1;
  // 最小非零上限还须给前台工作本身留下一个位置。
  static constexpr uint64_t min_in_progress =
    1 + reserved_per_level * (num_levels - 1);

  // 数组下标为依赖层级，数值为操作个数。
  using level_counts_t = std::array<uint64_t, num_levels>;
  // All levels share max_in_progress. Each higher level leaves one slot
  // for each level below it.
  // 零表示不施加并发数量限制，请求仍经调度器排队。
  uint64_t max_in_progress = 0;
  // 每层已经准入且尚未归还名额的请求数。
  level_counts_t in_progress = {};
  // 每层已排队但尚未获准的请求数，取消时也要扣减。
  level_counts_t pending = {};
  // 防止重复启动后台出队任务。
  bool started = false;
  // 停机期间拒绝新申请，并使后台循环退出。
  bool stopped = false;

  // 入队、释放、调额和停止都可唤醒等待中的调度循环。
  seastar::condition_variable cv;
  // 保存后台循环的完成信号，停止时等待它退出。
  std::optional<seastar::future<>> bg_future;

  // 通知后台任务重新检查可用额度及队列。
  void wake();

  // 入队前检查停止与取消状态，排队后由调度器兑现等待项。
  seastar::future<> acquire_throttle(
    crimson::osd::scheduler::params_t params,
    throttle_level_t level, seastar::abort_source *abort);

  // 从给定下标累加到最高层，默认统计全部层级。
  static uint64_t count_from(const level_counts_t &counts, size_t level = 0);
  // 按原层级归还并发名额，已消耗的调度服务量不退回。
  void release_throttle(throttle_level_t level);
  // 挑选可准入层级，先更新计数再唤醒选中的请求。
  seastar::future<> background_task();
};

}
