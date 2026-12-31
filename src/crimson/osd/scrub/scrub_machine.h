// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/int_types.h"

#include <string>
#include <ranges>

#include <boost/optional.hpp>
#include <boost/statechart/custom_reaction.hpp>
#include <boost/statechart/deferral.hpp>
#include <boost/statechart/event.hpp>
#include <boost/statechart/event_base.hpp>
#include <boost/statechart/in_state_reaction.hpp>
#include <boost/statechart/simple_state.hpp>
#include <boost/statechart/state.hpp>
#include <boost/statechart/state_machine.hpp>
#include <boost/statechart/transition.hpp>

#include "common/fmt_common.h"
#include "common/hobject.h"
#include "crimson/common/log.h"
#include "osd/osd_types_fmt.h"
#include "osd/scrubber_common.h"
#include "crimson/osd/scrub/scrub_reservations.h"
#include "scrub_validator.h"
#include "scrub_metrics.h"
#include "scrub_preemption.h"

namespace crimson::osd {
  class PG;
}

namespace crimson::osd::scrub {

// Forward declaration to break circular dependency
// 副本按是否负有撤销义务区分状态，具体是否已获准另行记录。
enum class reservation_status_t {
  // 当前没有需要向本地预约器撤销的登记。
  unreserved,
  // 即使还在队列里，离开副本角色也必须取消。
  requested_or_granted ///< i.e. must be released
};

class PGScrubber;

// Event tracking stubs (no-ops for now)
inline void on_event_creation(const char*) {}
inline void on_event_discard(const char*) {}

/* Development Notes
 *
 * Notes:
 * - We're leaving out all of the throttle waits.  We actually want to handle
 *   that using crimson's operation throttler machinery.
 *
 * TODOs:
 * - Leaving SnapMapper validation to later work
 *   - Note, each replica should validate and repair locally as the SnapMapper
 *     is meant to be a local index of the local object contents
 * - Leaving scheduling for later, for now the only way to trigger a scrub
 *   is via the ceph tell <pgid> [deep_]scrub command
 */

namespace sc = boost::statechart;

// 仅靠事件类型触发迁移，适用于无需附带数据的完成通知。
template <typename T>
struct simple_event_t : sc::event<T> {
  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext & ctx) const {
    return fmt::format_to(ctx.out(), "{}", T::event_name);
  }
};

// 按值保存异步操作结果，让排队事件独立于发起者的栈帧。
template <typename T, fmt::formattable V>
struct value_event_t : sc::event<T> {
  // 事件构造后只读，反应函数不能借此修改原操作的状态。
  const V value;

  // 转发实参直接构造载荷，供范围和扫描结果等不同类型复用。
  template <typename... Args>
  value_event_t(Args&&... args) : value(std::forward<Args>(args)...) {}

  value_event_t(const value_event_t &) = default;
  value_event_t(value_event_t &&) = default;
  value_event_t &operator=(const value_event_t&) = default;
  value_event_t &operator=(value_event_t&&) = default;

  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext & ctx) const {
    return fmt::format_to(ctx.out(), "{}", T::event_name);
  }
};


// 声明只传递状态变化的具体事件类型。
#define SIMPLE_EVENT(T) struct T : simple_event_t<T> {			\
    static constexpr const char * event_name = #T;			\
  };

// 为带结果的事件生成转发构造函数。
#define VALUE_EVENT(T, V) struct T : value_event_t<T, V> {		\
    static constexpr const char * event_name = #T;			\
									\
    template <typename... Args>						\
    T(Args&&... args) : value_event_t(					\
      std::forward<Args>(args)...) {}					\
  };

 // 预约协议事件借用收到的消息，跨异步边界前须取出所需字段。
 template <typename EV>
 struct OpCarryingEvent : sc::event<EV> {
  static constexpr const char* event_name = "<>";
  // 引用不延长网络消息的生存期。
  const Message &m;
  // 按值保存来源的 OSD 和 PG 分片号，用于匹配当前申请。
  const pg_shard_t m_from;
  // 绑定消息与发送方，供同步状态反应读取。
  OpCarryingEvent(Message &_m, pg_shard_t from) : m{_m}, m_from{from}
  {
    on_event_creation(static_cast<EV*>(this)->event_name);
  }

  OpCarryingEvent(const OpCarryingEvent&) = default;
  OpCarryingEvent(OpCarryingEvent&&) = default;
  OpCarryingEvent& operator=(const OpCarryingEvent&) = default;
  OpCarryingEvent& operator=(OpCarryingEvent&&) = default;

  void print(std::ostream* out) const
  {
    *out << fmt::format("{} (from: {})", EV::event_name, m_from);
  }
  std::string fmt_print() const
  {
    return fmt::format("{} (from: {})", EV::event_name, m_from);
  }
  std::string_view print() const { return EV::event_name; }
  ~OpCarryingEvent() { on_event_discard(EV::event_name); }
};
// 将各类预约消息分派为不同的状态机事件。
#define OP_EV(T)                                                     \
  struct T : OpCarryingEvent<T> {                                    \
    static constexpr const char* event_name = #T;                    \
    template <typename... Args>                                      \
    T(Args&&... args) : OpCarryingEvent(std::forward<Args>(args)...) \
    {                                                                \
    }                                                                \
  }
/**
 * ScrubContext
 *
 * Interface to external PG/OSD/IO machinery.
 *
 * Methods which may take time return immediately and define an event which
 * will be asynchronously delivered to the state machine with the result.  This
 * is a bit clumsy to use, but should render this component highly testable.
 *
 * Events sent as a completion to a ScrubContext interface method are defined
 * within ScrubContext.  Other events are defined within ScrubMachine.
 */
// 由 PG 的巡检控制器实现，状态机经此接口发起操作并接收后续事件。
struct ScrubContext {
  /// return ids to scrub
  // 返回实际参与扫描的成员集合，包含主分片。
  virtual const std::set<pg_shard_t> &get_ids_to_scrub() const = 0;

  /// iterates over each pg_shard_t to scrub
  // 在当前调用中逐个分发，调用结束不代表扫描完成。
  template <typename F>
  void foreach_id_to_scrub(F &&f) {
    // 对每个 PG 分片调用一次，纠删码分片身份也保留在标识中。
    for (const auto &id : get_ids_to_scrub()) {
      std::invoke(f, id);
    }
  }

  // 主端激活后将本 PG 的巡检计划登记到所属执行分片。
  virtual void schedule_scrub_with_osd() = 0;
  // 调度输入变化时重算 PG 的任务安排。
  virtual void update_scrub_job() = 0;
  // 主端退出时撤销队列中的深浅目标。
  virtual void rm_from_osd_scrubbing() = 0;
  // 清理 PG 巡检标志、本地资源和等待版本。
  virtual void clear_pgscrub_state() = 0;

  /// return struct defining chunk validation rules
  // 提取本轮各块共用的主分片身份与校验阈值。
  virtual chunk_validation_policy_t get_policy() const = 0;

  /// notifies implementation of scrub start
  // 按深浅模式初始化抢占预算和错误记录。
  virtual void notify_scrub_start(bool deep) = 0;

  /// notifies implementation of scrub end; default no-op, override to observe.
  /// Pure virtual on purpose: a defaulted no-op here let the PGScrubber
  /// override be dropped silently, which stalled snap trimming after an
  /// aborted scrub.  Keep implementers honest.
  // 正常结束和中止都需撤销对外发布的巡检状态。
  virtual void notify_scrub_end(bool deep) = 0;

  /// requests range to scrub starting at start
  // 选区结果描述同一块内所有扫描共用的半开区间。
  struct request_range_result_t {
    // 包含此对象位置，首次选区从默认游标开始。
    hobject_t start;
    // 排除此位置，最大哨兵表示已到 PG 末尾。
    hobject_t end;

    // 复制两个边界，使结果脱离后端列举操作的局部变量。
    request_range_result_t(
      const hobject_t &start,
      const hobject_t &end) : start(start), end(end) {}

    auto fmt_print_ctx(auto &ctx) const -> decltype(ctx.out()) {
      return fmt::format_to(ctx.out(), "start: {}, end: {}", start, end);
    }
  };
  // 异步列举结束后把完整区间带回选区状态。
  VALUE_EVENT(request_range_complete_t, request_range_result_t);
  // 从指定位置列举对象并按快照边界划分块。
  virtual void request_range(
    const hobject_t &start) = 0;

  /// reserves range [start, end)
  // 区间登记完成时携带目标版本，尚须单独判断持久化进度。
  VALUE_EVENT(reserve_range_complete_t, eversion_t);
  // 协调后台锁与客户端写准入，等已放行的写记入日志或退出。
  virtual void reserve_range(
    const hobject_t &start,
    const hobject_t &end) = 0;

  /// waits until implementation has committed up to version
  // 等待版本的条件满足时唤醒主端或副本。
  SIMPLE_EVENT(await_update_complete_t);
  // 返回真可立即扫描，返回假则由控制器保留唯一的等待版本。
  virtual bool await_update(
    const eversion_t &version) = 0;

  /// cancel in progress or currently reserved range
  // 解除后台锁，必要时唤醒阻塞写并清除区间登记。
  virtual void release_range() = 0;

  /// scans [begin, end) on target as of version
  // 本地扫描与远端回包在主端统一为同一种结果。
  struct scan_range_value_t {
    // 用实际 PG 分片标识区分同一块的各份结果。
    pg_shard_t from;
    // 保存对象和快照信息，被抢占时内容可能不完整。
    ScrubMap map;
    /// the scan was cut short, as the chunk was preempted. The map is
    /// not to be used.
    // 为真时仍须计作一次返回，但整组图不能用于校验。
    bool preempted;

    // 接收来源、扫描图和可选抢占标记，未指定时按正常完成处理。
    template <typename Map>
    scan_range_value_t(
      pg_shard_t from,
      Map &&map,
      bool preempted = false)
      : from(from), map(std::forward<Map>(map)), preempted(preempted) {}

    // 按来源生成插入校验集合所需的键值对。
    auto to_pair() const { return std::make_pair(from, map); }
    auto fmt_print_ctx(auto &ctx) const -> decltype(ctx.out()) {
      return fmt::format_to(
        ctx.out(), "from: {}{}", from, preempted ? " (preempted)" : "");
    }
  };
  // 每次扫描返回一份完成事件，事件本身不带块编号。
  VALUE_EVENT(scan_range_complete_t, scan_range_value_t);
  // 本地启动扫描操作，远端则发送带版本和深度的扫描请求。
  virtual void scan_range(
    pg_shard_t target,
    eversion_t version,
    bool deep,
    const hobject_t &start,
    const hobject_t &end) = 0;

  /// instructs implmentatino to scan [begin, end) and emit result to primary
  // 副本编码完结果就可退出当前块，此事件先于网络发送完成。
  SIMPLE_EVENT(generate_and_submit_chunk_result_complete_t);
  // 以副本模式扫描指定区间并将结果发往主端。
  virtual void generate_and_submit_chunk_result(
    const hobject_t &begin,
    const hobject_t &end,
    bool deep) = 0;

  /// notifies implementation of chunk scrub results
  // 接管本块校验结果，汇集错误并保存待写回的摘要。
  virtual void emit_chunk_result(
    const request_range_result_t &range,
    chunk_result_t &&result) = 0;

  // 快照映射检查和后续摘要更新都收尾后才允许推进块。
  SIMPLE_EVENT(digest_updates_complete_t);

  /// notifies implementation of full scrub results
  // 最后一块完成后向 PG 提交本轮模式与累计统计。
  virtual void emit_scrub_result(
    bool deep,
    object_stat_sum_t scrub_stats) = 0;

  /// the preemption state (and budget) of the chunk being scrubbed
  // 返回所属 PG 的共享抢占状态，供写路径和扫描路径共同访问。
  virtual preemption_data_t &get_preemptor() = 0;

  /// get dpp instance for logging
  virtual DoutPrefixProvider &get_dpp() = 0;
};

struct Crash;
struct Inactive;

namespace events {
/// reset ScrubMachine
// 区间变更使原角色和未完成的会话失效。
SIMPLE_EVENT(reset_t);

/// abort scrub and return to AwaitScrub (stays in PrimaryActive)
// 中止本轮但允许主端保留重新调度的计划。
SIMPLE_EVENT(abort_t);

/// internal event to schedule next chunk after sleep
// 块间休眠结束后触发下一次选区。
SIMPLE_EVENT(internal_sched_scrub_t);

/// start (deep) scrub
// 调度通过后携带本轮实际采用的深浅模式。
struct start_scrub_event_t {
  // 默认浅扫，真值要求深度巡检。
  bool deep = false;

  // 固定本次启动模式，供后续内部事件转交。
  start_scrub_event_t(bool deep) : deep(deep) {}

  auto fmt_print_ctx(auto &ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "deep: {}", deep);
  }
};
// 只有等待启动的主端会据此建立新会话。
VALUE_EVENT(start_scrub_t, start_scrub_event_t);

/// notifies ScrubMachine about a write on oid resulting in delta_stats
// 客户端操作的统计变化按对象位置决定是否并入本轮。
struct op_stat_event_t {
  // 与下一块起点比较，区分已扫和未扫部分。
  hobject_t oid;
  // 只保存变化量，避免重复计入已扫描的对象基数。
  object_stat_sum_t delta_stats;

  // 将对象位置与同一次操作的统计增量一起交给状态机。
  op_stat_event_t(
    hobject_t oid,
    object_stat_sum_t delta_stats) : oid(oid), delta_stats(delta_stats) {}

  auto fmt_print_ctx(auto &ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "oid: {}", oid);
  }
};
// 主端巡检期间用此事件修正已扫区间统计。
VALUE_EVENT(op_stats_t, op_stat_event_t);

/// Prepares statemachine for primary events
// 主端进入活动且干净的阶段后登记调度。
SIMPLE_EVENT(primary_activate_t);

/// Prepares statemachine for replica events
// 副本激活后开始接受主端预约和扫描请求。
SIMPLE_EVENT(replica_activate_t);

/// Instructs replica to (deep) scrub [start, end) as of version version
// 副本跨版本等待保存主端指定的扫描条件。
struct replica_scan_event_t {
  // 区间包含的起点。
  hobject_t start;
  // 区间不包含的上界。
  hobject_t end;
  // 本地必须追上的版本，同时区分应等待的旧写与可能抢占的新写。
  eversion_t version;
  // 与主端本次扫描深度保持一致。
  bool deep = false;
  /// may the scan be abandoned if a write to the range arrives?
  // 默认禁止副本自行放弃，主端显式许可后才可抢占。
  bool allow_preemption = false;

  // 先让副本块状态拥有参数存储，随后由重投的扫描事件填充。
  replica_scan_event_t() = default;

  // 同时复制区间、版本和两个独立开关。
  replica_scan_event_t(
    hobject_t start,
    hobject_t end,
    eversion_t version,
    bool deep,
    bool allow_preemption)
    : start(start), end(end), version(version), deep(deep),
      allow_preemption(allow_preemption) {}

  auto fmt_print_ctx(auto &ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(
      ctx.out(),
      "start: {}, end: {}, version: {}, deep: {}, allow_preemption: {}",
      start, end, version, deep, allow_preemption);
  }
};
// 由主端扫描消息转入副本的版本等待路径。
VALUE_EVENT(replica_scan_t, replica_scan_event_t);

/// Primary requests reservation from replica
// 主端请求在本副本所在的 OSD 取得巡检名额。
OP_EV(replica_reserve_request_t);

/// Primary releases reservation from replica
// 主端通知副本取消排队或归还名额。
OP_EV(replica_release_t);

/// Replica has granted reservation request
// 副本向主端确认已取得名额。
OP_EV(replica_grant_t);

/// Replica has rejected reservation request
// 副本告知主端本次申请未获准。
OP_EV(replica_reject_t);

/// All replicas have granted reservation
// 主端未发出任何预约时用本地通知推进。
SIMPLE_EVENT(remotes_reserved_t);

/// the async-reserver granted our reservation request
// 副本本地预约器回调携带原申请信息，仍须核对序号。
VALUE_EVENT(reserver_granted_t, AsyncScrubResData);
}
/**
 * ScrubMachine
 *
 * Manages orchestration of rados's distributed scrub process.
 *
 * There are two general ways in which ScrubMachine may need to release
 * resources:
 * - interval_change_t -- represents case where PG as a whole undergoes
 *   a distributed mapping change.  Distributed resources are released
 *   implicitly as remote PG instances receive the new map.  Local
 *   resources are still released by ScrubMachine via ScrubContext methods
 *   generally via state destructors
 * - otherwise, ScrubMachine is responsible for notifying remote PG
 *   instances via the appropriate ScrubContext methods again generally
 *   from state destructors.
 *
 * TODO: interval_change_t will be added with remote reservations.
 */
// 每个 PG 的巡检机从未激活状态开始，角色由后续激活事件决定。
class ScrubMachine
  : public sc::state_machine<ScrubMachine, Inactive> {
public:
  static constexpr std::string_view full_name = "ScrubMachine";

  // 通用操作通过上下文接口调用，引用由所属控制器维持。
  ScrubContext &context;
  // 具体控制器提供中止复查、摘要更新等扩展操作。
  PGScrubber* m_scrbr;
  // 保留分片 PG 标识字段，当前构造函数未从控制器填入该值。
  spg_t m_pg_id;
  // 绑定上下文和控制器，状态机不接管两者的所有权。
  ScrubMachine(ScrubContext &context, PGScrubber* scrbr) : context(context), m_scrbr(scrbr) {}

  std::optional<pg_scrubbing_status_t> get_reservation_status() const;
};

/**
 * ScrubState
 *
 * Template defining machinery/state common to all scrub state machine
 * states.
 */
// 嵌套状态通过同一个外层状态机访问所属 PG 的控制器。
template <typename S, typename P, typename... T>
struct ScrubState : sc::state<S, P, T...> {
  using sc_base = sc::state<S, P, T...>;
  DoutPrefixProvider &dpp;

  /* machinery for populating a full_name member for each ScrubState with
   * ScrubMachine/.../ParentState/ChildState full_name */
  template <std::string_view const &PN, typename PI,
	    std::string_view const &CN, typename CI>
  struct concat;

  template <std::string_view const &PN, std::size_t... PI,
	    std::string_view const &CN, std::size_t... CI>
  struct concat<PN, std::index_sequence<PI...>, CN, std::index_sequence<CI...>> {
    static constexpr size_t value_size = PN.size() + CN.size() + 1;
    static constexpr const char value[value_size]{PN[PI]..., '/', CN[CI]...};
  };

  template <std::string_view const &PN, std::string_view const &CN>
  struct join {
    using conc = concat<
      PN, std::make_index_sequence<PN.size()>,
      CN, std::make_index_sequence<CN.size()>>;
    static constexpr std::string_view value{
      conc::value,
      conc::value_size
    };
  };

  /// Populated with ScrubMachine/.../Parent/Child for each state Child
  static constexpr std::string_view full_name =
    join<P::full_name, S::state_name>::value;

  // 先建立父子状态关系，再从外层上下文取得日志前缀。
  template <typename C>
  explicit ScrubState(C ctx) : sc_base(ctx), dpp(get_scrub_context().get_dpp()) {
    LOG_PREFIX(ScrubState::ScrubState);
    SUBDEBUGDPP(osd, "entering state {}", dpp, full_name);
  }

  ~ScrubState() {
    LOG_PREFIX(ScrubState::~ScrubState);
    SUBDEBUGDPP(osd, "exiting state {}", dpp, full_name);
  }

  // 沿状态树取回绑定的操作接口，析构时需改用事先缓存的引用。
  auto &get_scrub_context() {
    return sc_base::template context<ScrubMachine>().context;
  }
};

// 未被明确接收的事件进入此状态并终止进程。
struct Crash : ScrubState<Crash, ScrubMachine> {
  static constexpr std::string_view state_name = "Crash";
  // 触发兜底迁移表示事件与当前状态的约定被破坏。
  explicit Crash(my_context ctx) : ScrubState(ctx) {
    ceph_abort_msg("Crash state impossible");
  }

};

struct PrimaryActive;
struct ReplicaActive;
// 初始化或重置后等待角色确定，旧异步结果不得重启扫描。
struct Inactive : ScrubState<Inactive, ScrubMachine> {
  static constexpr std::string_view state_name = "Inactive";
  explicit Inactive(my_context ctx) : ScrubState(ctx) {}

  // 两种激活事件选择角色，其余列出的旧消息由本状态消耗。
  using reactions = boost::mpl::list<
    sc::transition<events::primary_activate_t, PrimaryActive>,
    sc::transition<events::replica_activate_t, ReplicaActive>,
    sc::custom_reaction<events::reset_t>,
    sc::custom_reaction<events::start_scrub_t>,
    sc::custom_reaction<events::op_stats_t>,
    // Discard stale async completions and network messages that arrive after a
    // reset (e.g. when on_interval_change() resets the machine to Inactive
    // while any of the following are still in flight):
    //   - ScrubSleep          -> internal_sched_scrub_t
    //   - ScrubFindRange      -> request_range_complete_t
    //   - ScrubReserveRange   -> reserve_range_complete_t
    //   - await_update        -> await_update_complete_t
    //   - ScrubScan (local)   -> scan_range_complete_t
    //   - MSG_OSD_REP_SCRUBMAP -> scan_range_complete_t
    //   - ScrubDigestUpdate   -> digest_updates_complete_t
    //   - replica ScrubScan   -> generate_and_submit_chunk_result_complete_t
    //   - async reserver      -> reserver_granted_t
    //   - MSG_OSD_REP_SCRUB   -> replica_scan_t
    //   - reserve messages    -> replica_reserve_request_t / replica_release_t
    //                           / replica_grant_t / replica_reject_t
    // Without these handlers the event_base catch-all below would fire,
    // transitioning to Crash and aborting the OSD.
    sc::custom_reaction<events::internal_sched_scrub_t>,
    sc::custom_reaction<events::replica_release_t>,
    sc::custom_reaction<events::replica_scan_t>,
    sc::custom_reaction<events::replica_reserve_request_t>,
    sc::custom_reaction<events::replica_grant_t>,
    sc::custom_reaction<events::replica_reject_t>,
    sc::custom_reaction<events::reserver_granted_t>,
    sc::custom_reaction<ScrubContext::request_range_complete_t>,
    sc::custom_reaction<ScrubContext::reserve_range_complete_t>,
    sc::custom_reaction<ScrubContext::await_update_complete_t>,
    sc::custom_reaction<ScrubContext::scan_range_complete_t>,
    sc::custom_reaction<ScrubContext::digest_updates_complete_t>,
    sc::custom_reaction<ScrubContext::generate_and_submit_chunk_result_complete_t>,
    // 未列入可丢弃集合的事件仍按非法迁移处理。
    sc::transition< boost::statechart::event_base, Crash >
    >;

  // 重复重置不改变未激活状态。
  sc::result react(const events::reset_t &) {
    return discard_event();
  }
  // 尚无主端角色，忽略此前排入的启动。
  sc::result react(const events::start_scrub_t &) {
    return discard_event();
  }
  // 无活动会话可累加对象变化。
  sc::result react(const events::op_stats_t &) {
    return discard_event();
  }
  // 旧休眠到期不能为新角色选区。
  sc::result react(const events::internal_sched_scrub_t &) {
    return discard_event();
  }
  // 原副本退出时已负责撤销名额。
  sc::result react(const events::replica_release_t &) {
    return discard_event();
  }
  // 此时不能替旧主端开始扫描。
  sc::result react(const events::replica_scan_t &) {
    return discard_event();
  }
  // 没有副本身份时不向单例申请名额。
  sc::result react(const events::replica_reserve_request_t &) {
    return discard_event();
  }
  // 原主端预约对象已退出，忽略授权。
  sc::result react(const events::replica_grant_t &) {
    return discard_event();
  }
  // 过期拒绝不应改变新一轮的调度时间。
  sc::result react(const events::replica_reject_t &) {
    return discard_event();
  }
  // 旧副本授权事件不再生成网络回复。
  sc::result react(const events::reserver_granted_t &) {
    return discard_event();
  }
  // 旧选区结果尚未持锁，可直接丢弃。
  sc::result react(const ScrubContext::request_range_complete_t &) {
    return discard_event();
  }
  // 迟到的预约完成可能已安装区间，必须补做释放。
  sc::result react(const ScrubContext::reserve_range_complete_t &) {
    // By the time ScrubReserveRange posts this event it has already taken
    // pg.background_process_lock and installed scrubber.blocked, and its
    // finally() block deliberately does not unlock once that happened.
    // Simply discarding the event would therefore leak the lock: every
    // client write landing in the reserved range would block in wait_scrub()
    // forever, and the next scrub would trip ceph_assert(!scrubber.blocked).
    // Release the range here, where we know the event is being dropped.
    // 若区间仍存在则解锁并通知写方，已经释放时控制器直接返回。
    get_scrub_context().release_range();
    return discard_event();
  }
  // 原等待版本已失效，不再开始扫描。
  sc::result react(const ScrubContext::await_update_complete_t &) {
    return discard_event();
  }
  // 没有可接收旧扫描图的块。
  sc::result react(const ScrubContext::scan_range_complete_t &) {
    return discard_event();
  }
  // 原会话结束后不能再推进游标。
  sc::result react(const ScrubContext::digest_updates_complete_t &) {
    return discard_event();
  }
  // 副本已退出，无需再转入空闲子状态。
  sc::result react(const ScrubContext::generate_and_submit_chunk_result_complete_t &) {
    return discard_event();
  }
};

struct AwaitScrub;
// 主端活动期跨越多轮巡检，初始在等待子状态接受调度。
struct PrimaryActive : ScrubState<PrimaryActive, ScrubMachine, AwaitScrub> {
  static constexpr std::string_view state_name = "PrimaryActive";
  // 缓存控制器引用供状态树拆除期间清理使用。
  explicit PrimaryActive(my_context ctx) : ScrubState(ctx), scrub_context(get_scrub_context()) {
    // 激活即登记 PG 计划，真正启动还需调度器选中。
    scrub_context.schedule_scrub_with_osd();
  }

  // 状态机直接销毁时补做正常迁移可能跳过的清理。
  ~PrimaryActive() {
    LOG_PREFIX(PrimaryActive::~PrimaryActive);
    SUBDEBUGDPP(osd, "destructor called, cleanup_done={}", dpp, cleanup_done);
    // Ensure cleanup happens even if exit() wasn't called.
    // This can happen when the state machine is terminated without a proper
    // state transition (e.g., during PG shutdown). We must clean up resources
    // to prevent memory leaks.
    // 正常退出已注销过的任务不再重复移除。
    if (!cleanup_done) {
      do_cleanup();
    }
  }

  // 正常迁移离开主端角色时主动清理。
  void exit() {
    LOG_PREFIX(PrimaryActive::exit);
    SUBDEBUGDPP(osd, "exit called, cleanup_done={}", dpp, cleanup_done);
    // Match classic OSD behavior: clear scrub state before removing from OSD queue
    // exit() is called during normal state transitions while context is valid
    // 与析构路径共用一次性标记。
    if (!cleanup_done) {
      do_cleanup();
    }
  }

private:
  // 析构时不依赖仍可向上遍历状态树。
  ScrubContext& scrub_context;
  // 标记清理是否已由另一条退出路径完成。
  bool cleanup_done = false;

  // 按先清 PG 再注销调度的顺序结束主端职责。
  void do_cleanup() {
    LOG_PREFIX(PrimaryActive::do_cleanup);
    SUBDEBUGDPP(osd, "performing cleanup", dpp);
    // 归还本地资源并清除可能残留的版本等待。
    scrub_context.clear_pgscrub_state();
    // 将该 PG 的调度目标从本执行分片移除。
    scrub_context.rm_from_osd_scrubbing();
    // 两项清理都执行后才标为完成。
    cleanup_done = true;
  }

public:
  // 同一主端状态中的远端申请共用递增序号，处理回复时兼容零序号。
  reservation_nonce_t last_request_sent_nonce{1};

  // 重置退出整个角色，子状态未消费的已知事件由此层兜底。
  using reactions = boost::mpl::list<
    sc::transition<events::reset_t, Inactive>,
    sc::custom_reaction<events::abort_t>,
    sc::custom_reaction<events::primary_activate_t>,
    sc::custom_reaction<events::start_scrub_t>,
    sc::custom_reaction<events::op_stats_t>,
    // Discard stale replica messages that arrive while in any PrimaryActive
    // substate that doesn't handle them (e.g. AwaitScrub, WaitUpdate,
    // WaitDigestUpdate).  Without these handlers the event_base catch-all
    // below would fire, transitioning to Crash and aborting the OSD.
    sc::custom_reaction<events::replica_grant_t>,
    sc::custom_reaction<events::replica_reject_t>,
    sc::custom_reaction<events::replica_release_t>,
    sc::custom_reaction<events::replica_reserve_request_t>,
    sc::custom_reaction<events::replica_scan_t>,
    // Discard stale async completions that arrive in AwaitScrub (or any
    // PrimaryActive substate) after an abort_t has cancelled a Scrubbing
    // session.  Without these handlers the event_base catch-all below
    // would fire, transitioning to Crash and aborting the OSD.
    sc::custom_reaction<events::internal_sched_scrub_t>,
    sc::custom_reaction<events::reserver_granted_t>,
    sc::custom_reaction<events::remotes_reserved_t>,
    sc::custom_reaction<ScrubContext::request_range_complete_t>,
    sc::custom_reaction<ScrubContext::reserve_range_complete_t>,
    sc::custom_reaction<ScrubContext::await_update_complete_t>,
    sc::custom_reaction<ScrubContext::scan_range_complete_t>,
    sc::custom_reaction<ScrubContext::digest_updates_complete_t>,
    sc::custom_reaction<ScrubContext::generate_and_submit_chunk_result_complete_t>,
    sc::transition< boost::statechart::event_base, Crash >
    >;

  // 空闲时忽略迟到中止，避免重新登记覆盖刚设置的延迟。
  sc::result react(const events::abort_t &) {
    // Only reached when no Scrubbing subtree is active (i.e. we are sitting
    // in AwaitScrub), because Scrubbing handles abort_t itself.  There is
    // nothing to abort, and transitioning to AwaitScrub from here would exit
    // and reconstruct PrimaryActive - running do_cleanup()/
    // rm_from_osd_scrubbing() and then re-registering the scrub job, which
    // recomputes the schedule from last_scrub_stamp and discards the delay
    // the abort path had just applied.
    return discard_event();
  }
  // 重复激活无需再注册一份任务。
  sc::result react(const events::primary_activate_t &) {
    return discard_event();
  }
  // 未由等待态接收的启动不能创建并发会话。
  sc::result react(const events::start_scrub_t &) {
    return discard_event();
  }
  // 没有活动统计接收者时丢弃操作增量。
  sc::result react(const events::op_stats_t &) {
    return discard_event();
  }
  // 预约阶段已结束，迟到授权不能再推动进度。
  sc::result react(const events::replica_grant_t &) {
    return discard_event();
  }
  // 迟到拒绝不影响已经离开预约阶段的会话。
  sc::result react(const events::replica_reject_t &) {
    return discard_event();
  }
  // 主端无需按旧副本身份释放本地预约。
  sc::result react(const events::replica_release_t &) {
    return discard_event();
  }
  // 主端不代替副本受理名额申请。
  sc::result react(const events::replica_reserve_request_t &) {
    return discard_event();
  }
  // 旧副本扫描请求不能启动主端选区。
  sc::result react(const events::replica_scan_t &) {
    return discard_event();
  }
  // 只允许等待定时器的子状态响应到期事件。
  sc::result react(const events::internal_sched_scrub_t &) {
    return discard_event();
  }
  // 旧副本角色的本地授权无需再转发。
  sc::result react(const events::reserver_granted_t &) {
    return discard_event();
  }
  // 未在预约阶段时忽略不需要远端申请的通知。
  sc::result react(const events::remotes_reserved_t &) {
    return discard_event();
  }
  // 旧选区结果不能覆盖当前块边界。
  sc::result react(const ScrubContext::request_range_complete_t &) {
    return discard_event();
  }
  // 若预约完成已无人接收，仍需撤销操作留下的区间。
  sc::result react(const ScrubContext::reserve_range_complete_t &) {
    // By the time ScrubReserveRange posts this event it has already taken
    // pg.background_process_lock and installed scrubber.blocked, and its
    // finally() block deliberately does not unlock once that happened.
    // Simply discarding the event would therefore leak the lock: every
    // client write landing in the reserved range would block in wait_scrub()
    // forever, and the next scrub would trip ceph_assert(!scrubber.blocked).
    // Release the range here, where we know the event is being dropped.
    // 解除已安装的后台锁和写阻塞，不能只丢弃消息。
    get_scrub_context().release_range();
    return discard_event();
  }
  // 未处于版本等待阶段时不启动额外扫描。
  sc::result react(const ScrubContext::await_update_complete_t &) {
    return discard_event();
  }
  // 只有收图和排空状态能消费扫描计数。
  sc::result react(const ScrubContext::scan_range_complete_t &) {
    return discard_event();
  }
  // 旧摘要完成消息不得重复推进巡检进度。
  sc::result react(const ScrubContext::digest_updates_complete_t &) {
    return discard_event();
  }
  // 主端不使用副本编码结束通知驱动状态切换。
  sc::result react(const ScrubContext::generate_and_submit_chunk_result_complete_t &) {
    return discard_event();
  }
};

namespace internal_events {
// 从等待态向新建会话转交扫描深度。
VALUE_EVENT(set_deep_t, bool);
}

struct Scrubbing;
// 已注册的主端停在此处，等待调度通过后的启动通知。
struct AwaitScrub : ScrubState<AwaitScrub, PrimaryActive> {
  static constexpr std::string_view state_name = "AwaitScrub";
  // 空闲状态本身不持有块或远端名额。
  explicit AwaitScrub(my_context ctx) : ScrubState(ctx) {}

  // 启动与重复激活分别处理，后者不能改变原排期。
  using reactions = boost::mpl::list<
    sc::custom_reaction<events::start_scrub_t>,
    sc::custom_reaction<events::primary_activate_t>
    >;

  // 先排入模式事件，切换后由新会话接收。
  sc::result react(const events::start_scrub_t &event) {
    // 将深浅标志按值保存，避免依赖启动事件的寿命。
    post_event(internal_events::set_deep_t{event.value.deep});
    // 建立会话并进入首个子状态申请副本资源。
    return transit<Scrubbing>();
  }

  // 已在等待启动时忽略重复激活。
  sc::result react(const events::primary_activate_t &) {
    // Already in PrimaryActive state, discard redundant activation event
    // This can happen when PG transitions to Active+Clean after recovery
    return discard_event();
  }
};

struct ReservingReplicas;
struct ChunkState;
// 单轮巡检持有副本预约、跨块统计和下一块起点。
struct Scrubbing : ScrubState<Scrubbing, PrimaryActive, ReservingReplicas> {
  static constexpr std::string_view state_name = "Scrubbing";
  // 构造时取校验策略并开始计时，初始子状态负责预约。
  explicit Scrubbing(my_context ctx);

  // 析构兜底释放远端名额并清除本地会话状态。
  ~Scrubbing() {
    // Match classic OSD behavior: release reservations and clear state
    // See Session::~Session() in src/osd/scrubber/scrub_machine.cc
    // 正常退出已清空可选值时不再重复发送释放。
    if (m_reservations) {
      // 销毁预约对象会向已申请的副本发送释放。
      m_reservations.reset();
    }
    // Use the cached reference rather than context<ScrubMachine>(), because
    // in the destructor the state machine vtable is already rewound to the
    // base class, causing polymorphic_downcast to fail.
    // 通过缓存接口归还本地名额并撤销版本等待。
    m_scrub_context.clear_pgscrub_state();
  }

  using reactions = boost::mpl::list<
    // Handle abort_t here rather than letting it propagate to PrimaryActive.
    // Scrubbing and AwaitScrub are siblings, so their innermost common
    // context is PrimaryActive and only the Scrubbing subtree is torn down.
    // Declared on PrimaryActive the source would be PrimaryActive itself,
    // whose innermost common context with its own inner state AwaitScrub is
    // ScrubMachine - which would exit and reconstruct PrimaryActive.
    // 同级迁移保留主端调度登记，避免丢失中止路径设置的延迟。
    sc::transition<events::abort_t, AwaitScrub>,
    sc::custom_reaction<internal_events::set_deep_t>,
    sc::custom_reaction<events::op_stats_t>
    >;

  /// Cached at construction to avoid calling context<ScrubMachine>() from
  /// the destructor (where the state machine vtable is already rewound to
  /// the base class, causing polymorphic_downcast to fail).
  // 控制器比本轮状态活得久，析构无需再查询状态机。
  ScrubContext &m_scrub_context;

  // 整轮各块比较时使用同一份校验参数。
  chunk_validation_policy_t policy;
  // 离开预约子状态后仍持有名额，直到整个会话退出。
  std::optional<ReplicaReservations> m_reservations{std::nullopt};

  /// hobjects < current have been scrubbed
  // 下一块的包含起点，也是操作统计是否需要补记的分界。
  hobject_t current;

  /// true for deep scrub
  // 由内部模式事件设置，后续块都沿用这一深度。
  bool deep = false;

  /// stats for objects < current, maintained via events::op_stats_t
  // 汇总完成块与已扫区间后续操作的统计。
  object_stat_sum_t stats;

  /// timestamp when scrubbing started, for elapsed time calculation (using ScrubClock)
  // 从会话建立时计时，成功耗时包括预约和块间等待。
  ScrubTimePoint scrub_start_time;

  // 成功完成非末块时把右开边界变成下一块起点。
  void advance_current(const hobject_t &next) {
    current = next;
  }

  // Access metrics for dumping - returns pointer from PGScrubber
  // 借用所属 PG 指标对象，供预约和块状态更新。
  ScrubMetrics* get_metrics();

  // 收到内部模式事件后初始化本轮 PG 巡检状态。
  sc::result react(const internal_events::set_deep_t &event) {
    // 先保存模式供扫描及退出通知共用。
    deep = event.value;
    // 按本轮深度重置错误记录和抢占预算。
    get_scrub_context().notify_scrub_start(deep);
    return discard_event();
  }

  // 正常迁移离开会话时释放副本资源并通知 PG。
  void exit() {
    // Release replica reservations if they were acquired
    // 无论成功、中止还是拒绝，都归还已申请名额。
    if (m_reservations) {
      m_reservations.reset();
    }
    // 清除对外发布的巡检标志，并允许恢复快照裁剪。
    get_scrub_context().notify_scrub_end(deep);
  }

  // 把已经扫过的对象在扫描后的变化补入累计结果。
  sc::result react(const events::op_stats_t &event) {
    // 当前起点及以后的对象会由后续扫描覆盖，不能提前累加。
    if (event.value.oid < current) {
      // 仅合并已扫部分的变化量，避免重复统计。
      stats.add(event.value.delta_stats);
    }
    return discard_event();
  }
};

// 主端逐个申请副本名额，全部获准或免预约后再调度首块。
struct ReservingReplicas : ScrubState<ReservingReplicas, Scrubbing> {
  static constexpr std::string_view state_name = "ReservingReplicas";
  // 建立外层预约对象并决定是否等待首份授权。
  explicit ReservingReplicas(my_context ctx);
  // 退出此子状态不销毁外层持有的预约。
  ~ReservingReplicas() = default;

  /// Track which replicas have granted reservations
  // 此集合未参与当前授权判断，实际进度由预约对象的迭代器维护。
  std::set<pg_shard_t> granted_replicas;

  /// Track total replicas we're waiting for
  // 此字段未用于逐个预约的完成判断，勿与块内扫描计数混用。
  unsigned waiting_on = 0;

  // 授权、拒绝、免等待各有独立出口，中止直接返回等待态。
  using reactions = boost::mpl::list<
    sc::custom_reaction<events::replica_grant_t>,
    sc::custom_reaction<events::replica_reject_t>,
    sc::custom_reaction<events::remotes_reserved_t>,
    sc::transition<events::abort_t, AwaitScrub>
    >;

  // 校验授权并继续申请，全部完成时启动块调度。
  sc::result react(const events::replica_grant_t &);
  // 处理有效拒绝并设置重新调度延迟。
  sc::result react(const events::replica_reject_t &);
  // 无远端申请时从本地事件进入块调度。
  sc::result react(const events::remotes_reserved_t &);
};

struct PendingTimer;
struct GetRange;
// 一次块尝试从选区到写回共用范围、目标版本和在途扫描数。
struct ChunkState : ScrubState<ChunkState, Scrubbing, GetRange> {
  static constexpr std::string_view state_name = "ChunkState";
  // 新尝试从选区开始，抢占预算由外部 PG 保留。
  explicit ChunkState(my_context ctx) : ScrubState(ctx) {}

  /// Current chunk includes objects in [range_start, range_end)
  // 异步列举返回前尚无边界，选定后跨子状态保留。
  boost::optional<ScrubContext::request_range_result_t> range;

  /// true once we have requested that the range be reserved
  // 表示已承担释放责任，实际后台锁可能尚未取得。
  bool range_reserved = false;

  /// version of last update for the reserved chunk
  // 扫描必须覆盖的区间更新版本，传给副本作为等待条件。
  eversion_t version;

  /// the number of chunk scans requested (one per shard, the primary
  /// included) that have not reported yet.
  /// As a scan result does not identify the chunk it was created for, a
  /// chunk - even a preempted one - must not be left (to be re-tried, or
  /// for the next chunk) before all of its scans have reported.
  // 已发出但未收到结果的扫描数，包含主端本地扫描。
  unsigned waiting_on = 0;

  /// note the preemption of this attempt at scrubbing the chunk
  // 记录本块尝试作废，重试时才调整预算。
  void on_preempted() {
    // 若有指标对象则按块尝试计一次抢占。
    if (auto *metrics = context<Scrubbing>().get_metrics()) {
      metrics->inc_preempted();
    }
  }

  // 块完成、重试或中止都通过退出路径归还区间。
  void exit() {
    // 选区期间尚未申请时无需释放。
    if (range_reserved) {
      // 控制器释放后台锁，若抢占时已唤醒等待写入的请求就不再重复通知。
      get_scrub_context().release_range();
    }
  }
};

/// State between chunks - sleeps for osd_scrub_sleep duration before next chunk
// 在会话内等待首块或下一次尝试，期间不持有上个块的区间。
struct PendingTimer : ScrubState<PendingTimer, Scrubbing> {
  static constexpr std::string_view state_name = "PendingTimer";
  // 进入时启动可中断的块间休眠。
  explicit PendingTimer(my_context ctx);

  using reactions = boost::mpl::list<
    // 仅在内部调度通知到达时建立新块。
    sc::transition<events::internal_sched_scrub_t, ChunkState>
    >;
};

struct WaitUpdate;
// 从会话游标开始按剩余抢占预算确定块范围。
struct GetRange : ScrubState<GetRange, ChunkState> {
  static constexpr std::string_view state_name = "GetRange";
  // 每次尝试都重新计算选区大小上限。
  explicit GetRange(my_context ctx) : ScrubState(ctx) {
    LOG_PREFIX(GetRange::GetRange);
    // A new attempt at a chunk: either a new chunk, or - following a
    // preemption - a second go at the one just abandoned. In the latter
    // case, the preemption is now charged to the chunk's budget, and the
    // chunk to be selected will be smaller.
    // (the classic scrubber does the same in its NewChunk state)
    // 读取上一块尝试与写路径共享的抢占记录。
    auto &preemptor = get_scrub_context().get_preemptor();
    // 只有上一轮被抢占才消耗一次预算并增加缩小倍数。
    preemptor.adjust_parameters();
    SUBDEBUGDPP(osd, "preemption data: {}", dpp, preemptor);
    // 异步列举从当前起点开始的对象，重试仍沿用原起点。
    get_scrub_context().request_range(context<Scrubbing>().current);
  }

  using reactions = boost::mpl::list<
    sc::custom_reaction<ScrubContext::request_range_complete_t>
    >;

  // 列举完成后把区间移交到跨状态的块上下文。
  sc::result react(const ScrubContext::request_range_complete_t &event) {
    // 保存两个边界，后续扫描不再依赖完成事件。
    context<ChunkState>().range = event.value;
    // 区间已选定，仍需取得后台锁并核对更新版本。
    return transit<WaitUpdate>();
  }
};

struct ScanRange;
struct DrainReplMaps;
// 主端分两步等待范围登记和范围内旧写持久化。
struct WaitUpdate : ScrubState<WaitUpdate, ChunkState> {
  static constexpr std::string_view state_name = "WaitUpdate";
  // 进入时先核对中止条件，再发起可中断的区间预约。
  explicit WaitUpdate(my_context ctx);

  using reactions = boost::mpl::list<
    // 预约事件给出版本，只有等待未立即满足时才需第二种事件。
    sc::custom_reaction<ScrubContext::reserve_range_complete_t>,
    sc::custom_reaction<ScrubContext::await_update_complete_t>
    >;

  // 用预约结果确定目标版本，遇到抢占则放弃本次尝试。
  sc::result react(const ScrubContext::reserve_range_complete_t &e);
  // 延后唤醒时重新判断中止和抢占，避免扫描过期范围。
  sc::result react(const ScrubContext::await_update_complete_t &);
};

// 主端向所有实际成员分发并汇集本块扫描。
struct ScanRange : ScrubState<ScanRange, ChunkState> {
  static constexpr std::string_view state_name = "ScanRange";
  // 构造时对本地和远端各发起一次对应扫描。
  explicit ScanRange(my_context ctx);

  // 按来源分片保存结果，离开收图状态即丢弃。
  scrub_map_set_t maps;

  using reactions = boost::mpl::list<
    sc::custom_reaction<ScrubContext::scan_range_complete_t>
    >;

  // 核对来源唯一性并扣减在途数，全部可用才校验。
  sc::result react(const ScrubContext::scan_range_complete_t &);
};

/**
 * DrainReplMaps
 *
 * The chunk was preempted while some of its scans were still in progress.
 * The chunk is to be re-tried, but not before all the outstanding scans
 * have reported: their maps (which are discarded here) would otherwise be
 * taken for the results of the next scans requested.
 *
 * The equivalent of the classic scrubber's state of the same name. Note
 * that here the scan we are waiting for might be the primary's own.
 */
// 抢占后只等余下扫描返回，防止不带块编号的旧图混入下次尝试。
struct DrainReplMaps : ScrubState<DrainReplMaps, ChunkState> {
  static constexpr std::string_view state_name = "DrainReplMaps";
  // 进入时记录一次抢占，剩余计数沿用外层块。
  explicit DrainReplMaps(my_context ctx);

  using reactions = boost::mpl::list<
    sc::custom_reaction<ScrubContext::scan_range_complete_t>
    >;

  // 只扣减计数，最后一份返回后才允许重试。
  sc::result react(const ScrubContext::scan_range_complete_t &);
};

// 保持区间直到快照检查及必要的摘要写回结束。
struct WaitDigestUpdate : ScrubState<WaitDigestUpdate, ChunkState> {
  static constexpr std::string_view state_name = "WaitDigestUpdate";
  // 有检查在途就等待，否则尝试启动待写回摘要。
  explicit WaitDigestUpdate(my_context ctx);

  using reactions = boost::mpl::list<
    sc::custom_reaction<ScrubContext::digest_updates_complete_t>
    >;

  // 完成后重置抢占预算，再按区间末端决定继续或结束。
  sc::result react(const ScrubContext::digest_updates_complete_t &);
};

// -------- for replicas -----------------------------------------------------
struct ReplicaIdle;
// 副本角色跨多个块持有本地预约，默认等待主端扫描请求。
struct ReplicaActive :
    ScrubState<ReplicaActive, ScrubMachine, ReplicaIdle> {
  static constexpr std::string_view state_name = "ReplicaActive";
  // 绑定所属 PG 和用于单例登记的分片标识。
  explicit ReplicaActive(my_context ctx);
  // 使在途回调失效，丢弃待补发申请并撤销旧名额。
  ~ReplicaActive();

  // 返回可等待取消完成的 future，布尔参数只决定空闲时是否提示。
  seastar::future<> clear_remote_reservation(bool warn_if_no_reservation);
  // 重置退出副本角色，预约相关事件可由多个子状态共享处理。
  using reactions = boost::mpl::list<
    sc::transition<events::reset_t, Inactive>,
    sc::custom_reaction<events::start_scrub_t>,
    sc::custom_reaction<events::op_stats_t>,
    sc::custom_reaction<events::reserver_granted_t>,
    sc::custom_reaction<events::replica_reserve_request_t>,
    sc::custom_reaction<events::replica_release_t>,
    sc::transition< boost::statechart::event_base, Crash >
    >;

  // 副本不按本地调度启动主端巡检流程。
  sc::result react(const events::start_scrub_t &) {
    return discard_event();
  }

  // 副本无需修正主端的全 PG 累计统计。
  sc::result react(const events::op_stats_t &) {
    return discard_event();
  }
  // 本地排队成功后匹配待授权序号并答复主端。
  sc::result react(const events::reserver_granted_t &);
  // 已登记时先撤销旧申请，并合并等待期间到达的新申请。
  sc::result react(const events::replica_reserve_request_t &);
  // 释放时连同尚未补发的替换申请一起撤销。
  sc::result react(const events::replica_release_t &);

  // 非零值标识排队等待的申请，授权或取消后清零。
  MOSDScrubReserve::reservation_nonce_t pending_reservation_nonce{0};

  /// Discard any pending re-request parameters stored for the in-flight
  /// cancel-and-rerequest chain, preventing a spurious request_reservation
  /// once the chain completes.  Must be called before clear_remote_reservation
  /// whenever we do not want a subsequent request_reservation.
  // 仅清空待补发参数，在途取消标记由链尾复位。
  void discard_pending_rerequest() { m_pending_rerequest_params.reset(); }

  private:
    /// Cached at construction to avoid calling context<ScrubMachine>() from
    /// the destructor (where the state machine vtable is already rewound to
    /// the base class, causing polymorphic_downcast to fail).
    // 缓存所属 PG 引用，退出时仍需通过它访问分片服务。
    crimson::osd::PG &m_pg;
    // 单例按完整分片 PG 标识登记和取消名额。
    spg_t m_pg_id;
    // 仅表示已经获准，排队期间也可能负有取消义务。
    bool reservation_granted{false};
    // 是否需要向单例取消由登记状态决定。
    reservation_status_t m_reservation_status{reservation_status_t::unreserved};
    /// true while a cancel-and-rerequest future chain is already in flight;
    /// additional requests arriving during that window update the stored
    /// parameters instead of spawning a second chain (which would cause a
    /// double-registration assert in AsyncReserver).
    // 同一时刻仅由一条取消延续负责重新申请。
    bool m_pending_rerequest{false};
    /// Shared alive-flag: set to false by the destructor so that any
    /// in-flight cancel-and-rerequest future chain can detect that
    /// ReplicaActive has been destroyed and skip accessing *this.
    // 与回调共享失效标志，延长的是标志寿命而非副本状态寿命。
    std::shared_ptr<bool> m_alive{std::make_shared<bool>(true)};
    // 保存取消在途时最后一份替换请求的完整参数。
    struct PendingRerequestParams {
      // 回复应发往的申请方 PG 分片。
      pg_shard_t from;
      // 重发申请沿用收到消息时的地图版本。
      epoch_t map_epoch{0};
      // 主端用来关联回复的序号。
      MOSDScrubReserve::reservation_nonce_t reservation_nonce{0};
      // 为真仅表示允许排队，仍受本端配置约束。
      bool wait_for_resources{false};
    };
    // 没有替换请求或已收到释放时为空。
    std::optional<PendingRerequestParams> m_pending_rerequest_params;
    // 按排队许可选择单例回调或一次性尝试，结果都回到所属分片。
    void handle_reservation_request(
      pg_shard_t from,
      epoch_t map_epoch,
      MOSDScrubReserve::reservation_nonce_t reservation_nonce,
      bool wait_for_resources);

    // 把单例预约器的完成通知转换为副本事件或过期清理。
    struct RtReservationCB : public Context {
    // 借用 PG 访问控制器与分片服务，回调不持有副本状态指针。
    crimson::osd::PG &pg;
    // 独立保存原申请的键、来源、版本与序号。
    AsyncScrubResData res_data;
    /// Shared alive-flag from the owning ReplicaActive.  If false when the
    /// reserver fires the callback, the ReplicaActive has been destroyed and
    /// the just-granted reservation must be cancelled immediately to avoid
    /// leaking an entry in AsyncReserver.
    // 即便原副本状态已析构，回调仍可判定授权是否过期。
    std::shared_ptr<bool> alive;

    // 复制申请数据并接管共享标志的一份引用。
    explicit RtReservationCB(crimson::osd::PG& pg,
                             AsyncScrubResData request_details,
                             std::shared_ptr<bool> alive)
 : pg{pg}
 , res_data{request_details}
 , alive{std::move(alive)}
    {}

    // 获准后才触发，旧角色已失效时发起取消。
    void finish(int) override;
  };
};

struct ReplicaChunkState;
// 副本在两次扫描之间停留于此，名额仍由外层角色持有。
struct ReplicaIdle : ScrubState<ReplicaIdle, ReplicaActive> {
  static constexpr std::string_view state_name = "ReplicaIdle";
  // 空闲期尚未登记任何新块的写冲突范围。
  explicit ReplicaIdle(my_context ctx) : ScrubState(ctx) {}

  using reactions = boost::mpl::list<
    sc::custom_reaction<events::replica_scan_t>
    >;

  // 将主端请求重投给新建的副本块状态。
  sc::result react(const events::replica_scan_t &event);
};

struct ReplicaWaitUpdate;
// 副本块跨越版本等待与本地扫描，退出时撤销范围登记。
struct ReplicaChunkState : ScrubState<ReplicaChunkState, ReplicaActive, ReplicaWaitUpdate> {
  static constexpr std::string_view state_name = "ReplicaChunkState";
  // 默认先进入等待态，再接收空闲态重投的请求。
  explicit ReplicaChunkState(my_context ctx) : ScrubState(ctx) {}

  // 扫描参数和中途释放均在块级处理。
  using reactions = boost::mpl::list<
    sc::custom_reaction<events::replica_scan_t>,
    sc::custom_reaction<events::replica_release_t>
    >;


  // 持有主端指定的范围、版本、深度和抢占许可。
  events::replica_scan_event_t to_scan;

  // 在判断版本是否满足前先登记复制写的抢占范围。
  sc::result react(const events::replica_scan_t &event);
  // 收到释放即退出当前块并重建副本活动态。
  sc::result react(const events::replica_release_t &event);

  /// the chunk scan requested by the primary is done with
  // 撤销复制写使用的区间和抢占标记。
  void exit();
};

struct ReplicaScanChunk;
// 副本等待目标版本及此前在途写全部达到本地持久化条件。
struct ReplicaWaitUpdate : ScrubState<ReplicaWaitUpdate, ReplicaChunkState> {
  static constexpr std::string_view state_name = "ReplicaWaitUpdate";
  // 由外层块登记目标，等待态只负责响应完成。
  explicit ReplicaWaitUpdate(my_context ctx) : ScrubState(ctx) {}

  using reactions = boost::mpl::list<
    // 立即满足和异步唤醒共用此迁移。
    sc::transition<ScrubContext::await_update_complete_t, ReplicaScanChunk>
    >;
};

// 以副本模式生成主端所需的扫描图。
struct ReplicaScanChunk : ScrubState<ReplicaScanChunk, ReplicaChunkState> {
  static constexpr std::string_view state_name = "ReplicaScanChunk";
  // 使用外层保存的块参数启动异步扫描。
  explicit ReplicaScanChunk(my_context ctx);

  using reactions = boost::mpl::list<
    // 编码后先返回空闲，网络发送仍可能在途。
    sc::transition<ScrubContext::generate_and_submit_chunk_result_complete_t,
		   ReplicaIdle>
    >;
};

#undef SIMPLE_EVENT
#undef VALUE_EVENT

}
