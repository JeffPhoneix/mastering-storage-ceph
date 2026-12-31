// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <optional>
#include <string>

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
#include "include/Context.h"
#include "common/version.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "osd/scrubber_common.h"

#include "scrub_machine_if.h"
#include "scrub_machine_lstnr.h"
#include "scrub_reservations.h"

/// a wrapper that sets the FSM state description used by the
/// PgScrubber
/// \todo consider using the full NamedState as in Peering
struct NamedSimply {
  explicit NamedSimply(ScrubMachineListener* scrubber, const char* name);
};

class PG;  // holding a pointer to that one - just for testing
class PgScrubber;

namespace Scrub {

namespace sc = ::boost::statechart;
namespace mpl = ::boost::mpl;

// 副本用两态判断是否负有释放责任，是否已经获批还要看单独的标志。
enum class reservation_status_t {
  // 没有需要向本机预留器撤销的请求。
  unreserved,
  // 排队中和已经占用配额都必须在释放时清理。
  requested_or_granted ///< i.e. must be released
};

//
//  EVENTS
//

void on_event_creation(std::string_view nm);
void on_event_discard(std::string_view nm);


// 预留协议事件保留原消息与来源分片，便于状态处理时核对答复。
template <typename EV>
struct OpCarryingEvent : sc::event<EV> {
  static constexpr const char* event_name = "<>";
  // 持有请求引用，延长消息和回复连接的可访问期。
  const OpRequestRef m_op;
  // 来源分片用于匹配主端最近请求的对象。
  const pg_shard_t m_from;
  // 将协议消息连同发送者交给具体事件类型。
  OpCarryingEvent(OpRequestRef op, pg_shard_t from) : m_op{op}, m_from{from}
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

#define OP_EV(T)                                                     \
  struct T : OpCarryingEvent<T> {                                    \
    static constexpr const char* event_name = #T;                    \
    template <typename... Args>                                      \
    T(Args&&... args) : OpCarryingEvent(std::forward<Args>(args)...) \
    {                                                                \
    }                                                                \
  }


// reservation events carry peer's request/response data:

/// a replica has granted our reservation request
// 主端收到单个副本的授权，仍需校验来源和请求序号。
OP_EV(ReplicaGrant);

/// a replica has denied our reservation request
// 主端收到拒绝，由会话决定是否退避。
OP_EV(ReplicaReject);

/// received Primary request for scrub reservation
// 副本接到预留请求后再决定排队还是立即答复。
OP_EV(ReplicaReserveReq);

/// explicit release request from the Primary
// 主端通知副本撤销排队或释放已获资源。
OP_EV(ReplicaRelease);

// 异步通知按值保存投递时的上下文，避免依赖请求对象的寿命。
template <typename T, fmt::formattable V>
struct value_event_t : sc::event<T> {
  // 回调携带的快照在事件分派前保持不变。
  const V value;

  // 用回调提供的参数直接构造事件负载。
  template <typename... Args>
  value_event_t(Args&&... args) : value(std::forward<Args>(args)...)
  {
    on_event_creation(T::event_name);
  }

  value_event_t(const value_event_t&) = default;
  value_event_t(value_event_t&&) = default;
  value_event_t& operator=(const value_event_t&) = default;
  value_event_t& operator=(value_event_t&&) = default;
  ~value_event_t() { on_event_discard(T::event_name); }

  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(), "{}({})", T::event_name, value);
  }
};

#define VALUE_EVENT(T, V)                                          \
  struct T : value_event_t<T, V> {                                 \
    static constexpr const char* event_name = #T;                  \
    template <typename... Args>                                    \
    T(Args&&... args) : value_event_t(std::forward<Args>(args)...) \
    {                                                              \
    }                                                              \
  };


/// the async-reserver granted our reservation request
// 本机预留器已分配资源，副本仍须核对请求后才能通知主端。
VALUE_EVENT(ReserverGranted, AsyncScrubResData);

#define MEV(E)                                          \
  struct E : sc::event<E> {                             \
    inline static int actv{0};                          \
    E()                                                 \
    {                                                   \
      if (!actv++)                                      \
	on_event_creation(#E);                          \
    }                                                   \
    ~E()                                                \
    {                                                   \
      if (!--actv)                                      \
	on_event_discard(#E);                           \
    }                                                   \
    void print(std::ostream* out) const { *out << #E; } \
    std::string_view print() const { return #E; }       \
  };

/// all replicas have granted our reserve request
// 无需发出预留请求时也走这个内部事件进入扫描。
MEV(RemotesReserved)

/// abort the scrub session, if in ReservingReplicas state
/// (used when the operator issues a scrub request, and we no longer
/// need the reservations)
// 仅在预留阶段响应，让新手工请求有机会重新安排任务。
MEV(AbortIfReserving)

/// initiate a new scrubbing session (relevant if we are a Primary)
// OSD 工作项通过区间检查后才请求主端开启会话。
MEV(StartScrub)

/// triggered when the PG unblocked an object that was marked for scrubbing.
/// Via the PGScrubUnblocked op
// 对象解除阻塞后重新调度选块，原范围仍要复查。
MEV(Unblocked)

// 工作队列回送的调度机会，可用于开始选块或续建本地图。
MEV(InternalSchedScrub)

// 超过对象等待宽限期只触发告警，不解除阻塞。
MEV(RangeBlockedAlarm)

// 休眠到期后还要排队，不能直接开始扫描。
MEV(SleepComplete)

// 范围可用后才能固定本块需要等到的更新版本。
MEV(SelectedChunkFree)

// 本块遇到忙对象，进入等待解锁状态。
MEV(ChunkIsBusy)

/// Update to active_pushes. 'active_pushes' represents recovery that
/// is in-flight to the local ObjectStore
// 通知主端复查本地恢复推送计数，事件本身不保证归零。
MEV(ActivePushesUpd)

/// (Primary only) all updates are committed
// 此事件也可由状态入口主动投递，是否已应用必须比较版本。
MEV(UpdatesApplied)

/// the internal counterpart of UpdatesApplied
// 主端确认已应用版本覆盖本块后才投递此事件。
MEV(InternalAllUpdates)

/// got a map from a replica
// 提醒复查本地与远端的收集状态，进入等待状态时也会主动投递。
MEV(GotReplicas)

/// internal - BuildMap preempted. Required, as detected within the ctor
// 主端停止本地扫描后先收完已经请求的副本回复。
MEV(IntBmPreempted)

// 本地建图分支结束，可以转入副本等待阶段。
MEV(IntLocalMapDone)

/// external. called upon success of a MODIFY op. See
/// scrub_snapshot_metadata()
// 摘要更新完成或首次进入等待状态时复查剩余数量。
MEV(DigestUpdate)

/// peered as Primary - and clean
// 主 PG 激活后开始管理周期调度。
MEV(PrimaryActivate)

/// we are a replica for this PG
// 副本激活后可以接收资源预留和分块扫描请求。
MEV(ReplicaActivate)

/// initiating replica scrub
// 副本工作项通过区间及令牌检查后开始处理一个范围。
MEV(StartReplica)

// 首次扫描与后端分步续跑共用同一个事件。
MEV(SchedReplica)

/// Update to active_pushes. 'active_pushes' represents recovery
/// that is in-flight to the local ObjectStore
// 副本收到通知后也要读取本机在途推送数。
MEV(ReplicaPushesUpd)

/**
 * IntervalChanged
 * The only path from PrimaryActive or ReplicaActive down to NotActive.
 *
 * Note re reserved replicas:
 * This event notifies the ScrubMachine that it is no longer responsible for
 * releasing replica state.  It will generally be submitted upon a PG interval
 * change.
 *
 * This event is distinct from FullReset because replicas are always responsible
 * for releasing any interval specific state (including but certainly not limited to
 * scrub reservations) upon interval change, without coordination from the
 * Primary.  This event notifies the ScrubMachine that it can forget about
 * such remote state.
 */
// 区间变化使旧角色失效，主端忘记远端预留，副本自行释放。
MEV(IntervalChanged)

/**
 * stops the scrubbing session, and resets the scrubber.
 * For a replica - aborts the handling of the current request.
 * In both cases - a transition to the peering mode quiescent state (i.e.
 * PrimaryIdle or ReplicaIdle).
 */
// 主端复位到空闲，副本外层对该事件注册的是忽略动作。
MEV(FullReset)

/**
 * (Primary only) stops the running scrub. Removes any higher-than-periodic
 * 'urgency' attributes.
 */
// 管理员中止保留主角色，退出扫描时按专用原因恢复排期。
MEV(OperatorAbort)

/// finished handling this chunk. Go get the next one
// 本块摘要不再有待办且尚未到 PG 末尾，回到块间调度。
MEV(NextChunk)

/// all chunks handled
// 末块且摘要待办清零后，主端可以汇总会话结果。
MEV(ScrubFinished)

//
//  STATES
//

struct NotActive;	    ///< the quiescent state. No active scrubbing.
struct ReservingReplicas;   ///< securing scrub resources from replicas' OSDs
struct ActiveScrubbing;	    ///< the active state for a Primary. A sub-machine.

// the states for a Primary:
// note: PrimaryActive <==> in the OSD scrub queue
struct PrimaryActive;	   ///< base state for a Primary
struct PrimaryIdle;	   ///< ready for a new scrub request
struct Session;            ///< either reserving or actively scrubbing

// the Replica states:
struct ReplicaActive;  ///< base state for when peered as a replica

/// Inactive replica state
struct ReplicaIdle;

// and when handling a single chunk scrub request op:
struct ReplicaActiveOp;
// its sub-states:
struct ReplicaWaitUpdates;
struct ReplicaBuildingMap;


// 每个实例围绕一个 PG 分片分派事件，初始状态等待角色激活。
class ScrubMachine : public ScrubFsmIf, public sc::state_machine<ScrubMachine, NotActive> {
 public:
  friend class PgScrubber;

  // 从 PG 取分片身份，借用巡检器执行实际存储和调度操作。
  explicit ScrubMachine(PG* pg, ScrubMachineListener* pg_scrub);
  // 状态退出时由各层对象分别清理会话资源。
  virtual ~ScrubMachine();

  // 状态切换时保留相同的 PG 分片标识。
  spg_t m_pg_id;
  // 监听器由外部持有，定时器和各层状态都通过它访问 PG。
  ScrubMachineListener* m_scrbr;
  std::ostream& gen_prefix(std::ostream& out) const;

  // 重设起始区间前排除仍处于预留或扫描中的情况。
  void assert_not_in_session() const final;
  // 供外部识别可由新请求打断的预留阶段。
  [[nodiscard]] bool is_reserving() const final;
  // 只有主端等待应用进度时才需要更新通知。
  [[nodiscard]] bool is_accepting_updates() const final;
  // 判断主端是否可接收新会话的启动事件。
  [[nodiscard]] bool is_primary_idle() const final;

  /// elapsed time for the currently active scrub.session
  // 返回从预留开始计算的会话时长。
  ceph::timespan get_time_scrubbing() const final;

  /// replica reservation process status
  // 仅在预留子状态中提供当前申请进度。
  std::optional<pg_scrubbing_status_t> get_reservation_status() const final;

  // 初始化状态树后才能分派角色激活事件。
  void initiate() final { sc::state_machine<ScrubMachine, NotActive>::initiate(); }

  // 交给当前状态处理，构造状态期间的内部事件通过投递延后分派。
  void process_event(const boost::statechart::event_base& evt) final {
    sc::state_machine<ScrubMachine, NotActive>::process_event(evt);
  }

  /// the time when the session was initiated
  // 记录会话起点，成功路径提前清空它以免析构时误判为中止。
  std::optional<ScrubTimePoint> m_session_started_at;


  // ///////////////// aux declarations & functions //////////////////////// //

private:

  /**
   * scheduled_event_state_t
   *
   * Heap allocated, ref-counted state shared between scheduled event callback
   * and timer_event_token_t.  Ensures that callback and timer_event_token_t
   * can be safely destroyed in either order while still allowing for
   * cancellation.
   */
  // 令牌和回调共享这份状态，任一方先销毁都不会留下悬空的取消标记。
  struct scheduled_event_state_t {
    // 定时器已取走回调时，靠该标记阻止它继续投递事件。
    bool canceled = false;
    // 非空表示仍持有可尝试取消的底层回调句柄。
    ScrubMachineListener::scrubber_callback_cancel_token_t cb_token = nullptr;

    // 这里只检查底层句柄，外层令牌可能仍然存在。
    operator bool() const {
      return nullptr != cb_token;
    }

    // 最后一份引用消失前，触发或取消路径必须已清掉句柄。
    ~scheduled_event_state_t() {
      /* For the moment, this assert encodes an assumption that we always
       * retain the token until the event either fires or is canceled.
       * If a user needs/wants to relax that requirement, this assert can
       * be removed */
      ceph_assert(!cb_token);
    }
  };
public:
  /**
   * timer_event_token_t
   *
   * Represents in-flight timer event.  Destroying the object or invoking
   * release() directly will cancel the in-flight timer event preventing it
   * from being delivered.  The intended usage is to invoke
   * schedule_timer_event_after in the constructor of the state machine state
   * intended to handle the event and assign the returned timer_event_token_t
   * to a member of that state. That way, exiting the state will implicitly
   * cancel the event.  See RangedBlocked::m_timeout_token and
   * RangeBlockedAlarm for an example usage.
   */
  // 将定时事件的取消责任绑定到等待它的状态对象。
  class timer_event_token_t {
    friend ScrubMachine;

    // invariant: (bool)parent == (bool)event_state
    // 借用所属状态机，通过其监听器取消底层回调。
    ScrubMachine *parent = nullptr;
    // 即便定时器先触发，令牌仍能看到清空后的句柄。
    std::shared_ptr<scheduled_event_state_t> event_state;

    // 只有状态机能将取消责任和共享记录配成有效令牌。
    timer_event_token_t(
      ScrubMachine *parent,
      std::shared_ptr<scheduled_event_state_t> event_state)
      :  parent(parent), event_state(event_state) {
      ceph_assert(*this);
    }

    // 同时交换所属状态机和记录，避免向错误的监听器取消。
    void swap(timer_event_token_t &rhs) {
      std::swap(parent, rhs.parent);
      std::swap(event_state, rhs.event_state);
    }

  public:
    // 默认空令牌适用于未开启告警或无需休眠的状态。
    timer_event_token_t() = default;
    // 从空令牌接管责任，移出方析构时不会再取消。
    timer_event_token_t(timer_event_token_t &&rhs) {
      swap(rhs);
      ceph_assert(static_cast<bool>(parent) == static_cast<bool>(event_state));
    }

    // 旧令牌转交给右侧对象，由其后续释放或析构。
    timer_event_token_t &operator=(timer_event_token_t &&rhs) {
      swap(rhs);
      ceph_assert(static_cast<bool>(parent) == static_cast<bool>(event_state));
      return *this;
    }

    // 判断是否持有记录，不能据此断定事件尚未触发。
    operator bool() const {
      ceph_assert(static_cast<bool>(parent) == static_cast<bool>(event_state));
      return parent;
    }

    // 退出等待状态时撤销尚未投递的事件，重复释放空令牌无副作用。
    void release() {
      // 只有持有共享记录时才能检查底层句柄。
      if (*this) {
	// 已触发的回调在分派前会清空句柄，避免在状态析构中再次取消。
	if (*event_state) {
	  // 监听器在 OSD 的休眠锁下尝试移除定时任务。
	  parent->m_scrbr->cancel_callback(event_state->cb_token);
	  // 回调若已在等 PG 锁，获得锁后会据此放弃投递。
	  event_state->canceled = true;
	  // 取消后不再允许复用原句柄。
	  event_state->cb_token = nullptr;
	}
	// 放下本端引用，尚在途的闭包仍能读取取消标记。
	event_state.reset();
	parent = nullptr;
      }
    }

    // 等待状态被区间变化等事件提前退出时也会走取消路径。
    ~timer_event_token_t() {
      release();
    }
  };

  /**
   * schedule_timer_event_after
   *
   * Schedules event EventT{Args...} to be delivered duration in the future.
   * The implementation implicitly drops the event on interval change.  The
   * returned timer_event_token_t can be used to cancel the event prior to
   * its delivery -- it should generally be embedded as a member in the state
   * intended to handle the event.  See the comment on timer_event_token_t
   * for further information.
   */
  // 为当前状态安排一次延时事件，调用方保留返回的令牌控制取消。
  template <typename EventT, typename... Args>
  timer_event_token_t schedule_timer_event_after(
    ceph::timespan duration, Args&&... args) {
    // 每次调度独占一份记录，避免上轮回调误读下一轮令牌。
    auto token = std::make_shared<scheduled_event_state_t>();
    // 监听器持有 PG 引用，到时加 PG 锁并复核区间后才进入闭包。
    token->cb_token = m_scrbr->schedule_callback_after(
      duration,
      // 按值保留事件及共享记录，使它们能跨过等待期。
      [this, token, event=EventT(std::forward<Args>(args)...)] {
	// 状态可能在回调取得 PG 锁之前已经退出。
	if (!token->canceled) {
	  // 先清句柄再分派，事件可能同步销毁持有令牌的状态。
	  token->cb_token = nullptr;
	  process_event(std::move(event));
	} else {
	  // 已取消的迟到回调只能核对清理结果，不能触碰原状态机。
	  ceph_assert(nullptr == token->cb_token);
	}
      }
    );
    // 返回令牌把取消责任交给安排定时器的状态。
    return timer_event_token_t{this, token};
  }
};


// ///////////////// the states //////////////////////// //

/*
 * When not scrubbing, the FSM is in one of three states:
 *
 * <> PrimaryActive - we are a Primary and active. The PG
 * is queued for some future scrubs in the OSD's scrub queue.
 *
 * <> ReplicaActive - we are a replica. In this state, we are
 * expecting either a replica reservation request from the Primary, or a
 * scrubbing request for a specific chunk.
 *
 * <> NotActive - the quiescent state. No active scrubbing.
 * We are neither an active Primary nor a replica.
 */
// 尚未激活角色时只接受主端或副本激活事件。
struct NotActive : sc::state<NotActive, ScrubMachine>, NamedSimply {
  // 进入静止状态时清掉旧的排队或活动标记。
  explicit NotActive(my_context ctx);

  using reactions = mpl::list<
      // peering done, and we are a replica
      // 副本进入等待请求的空闲子状态。
      sc::transition<ReplicaActivate, ReplicaActive>,
      // peering done, and we are a Primary
      // 主端登记调度作业后进入空闲子状态。
      sc::transition<PrimaryActivate, PrimaryActive>>;
};

// ----------------------- when Primary --------------------------------------
// ---------------------------------------------------------------------------


/*
 *  The primary states:
 *
 *  PrimaryActive - starts when peering ends with us as a primary,
 *     and we are active and clean.
 *   - when in this state - we (our scrub targets) are queued in the
 *     OSD's scrub queue.
 *
 *  Sub-states:
 *     - PrimaryIdle - ready for a new scrub request
 *          * initial state of PrimaryActive
 *
 *     - Session - handling a single scrub session
 */

struct PrimaryIdle;

/**
 *  PrimaryActive
 *
 *  The basic state for an active Primary. Ready to accept a new scrub request.
 *  State managed here: being in the OSD's scrub queue (unless when scrubbing).
 *
 *  Scrubbing is triggered by a 'StartScrub' event, which is issued by
 *  PG::scrub(), following a queued "PGScrub" op.
 */
// 主角色跨越多次会话，保留同一区间内连续的预留序号。
struct PrimaryActive : sc::state<PrimaryActive, ScrubMachine, PrimaryIdle>,
			 NamedSimply {
  // 激活时注册本 PG 的深浅巡检计划。
  explicit PrimaryActive(my_context ctx);
  // 失去主角色时释放本地资源并撤下调度项。
  ~PrimaryActive();

  using reactions = mpl::list<
      // when the interval ends - we may not be a primary anymore
      // 即使尚未启动会话，区间变化也会终止主角色。
      sc::transition<IntervalChanged, NotActive>>;

 /**
  * Identifies a specific reservation request.
  * The primary is permitted to cancel outstanding reservation requests without
  * waiting for the pending response from the replica.  Thus, we may, in general,
  * see responses from prior reservation attempts that we need to ignore.  Each
  * reservation request is therefore associated with a nonce incremented within
  * an interval with each reservation request.  Any response with a non-matching
  * nonce must be from a reservation request we canceled.  Note that this check
  * occurs after validating that the message is from the current interval, so
  * reusing nonces between intervals is safe.
  *
  * 0 is a special value used to indicate that the sender did not include a nonce due
  * to not being a sufficiently recent version.
  */
  // 每次发送前递增，跨会话保留以识别迟到回复，零留给旧协议。
  reservation_nonce_t last_request_sent_nonce{1};
};

/**
 * \ATTN: set_op_parameters() is called while we are still in this state (waiting
 * for a queued OSD message to trigger the transition into Session). Thus,
 * even in this 'idle' state - there is some state we must take care to reset.
 * Specifically - the PG state flags we were playing with in set_op_parameters().
 */
// 主端已接管调度但没有正在执行的会话。
struct PrimaryIdle : sc::state<PrimaryIdle, PrimaryActive>, NamedSimply {
  // 初次激活和会话退出后都在此等待工作项。
  explicit PrimaryIdle(my_context ctx);
  ~PrimaryIdle() = default;
  // 尚未进入会话就复位时也要撤掉预设的 PG 标志。
  void clear_state(const FullReset&);

  using reactions = mpl::list<
      sc::custom_reaction<StartScrub>,
      // undoing set_op_params(), if aborted before starting the scrub:
      sc::in_state_reaction<FullReset, PrimaryIdle, &PrimaryIdle::clear_state>>;

  // 记录区间起点后进入副本预留阶段。
  sc::result react(const StartScrub&);
};

/**
 *  Session
 *
 *  This state encompasses the two main "active" states: ReservingReplicas and
 *  ActiveScrubbing.
 *  'Session' is the owner of all the resources that are allocated for a
 *  scrub session performed as a Primary.
 *
 *  Exit from this state is either following an interval change, or with
 *  'FullReset' (that would cover all other completion/termination paths).
 *  Note that if terminating the session following an interval change - no
 *  reservations are released. This is because we know that the replicas are
 *  also resetting their reservations.
 */
// 会话包含预留及全部分块扫描，共享一组远端资源。
struct Session : sc::state<Session, PrimaryActive, ReservingReplicas>,
                 NamedSimply {
  // 预留开始即计入会话耗时。
  explicit Session(my_context ctx);
  // 退出时先销毁预留管理器，再清理本轮 PG 状态。
  ~Session();

  // 普通复位退出会话但保留主角色，区间变化还会退出主角色。
  using reactions = mpl::list<sc::transition<FullReset, PrimaryIdle>,
                              sc::custom_reaction<IntervalChanged>,
                              sc::custom_reaction<OperatorAbort>>;

  // 区间变化时先放弃远端释放责任再离开会话。
  sc::result react(const IntervalChanged&);

  // 管理员中止时保留原因以区分普通失败。
  sc::result react(const OperatorAbort&);

  /// managing the scrub session's reservations (optional, as
  /// it's an RAII wrapper around the state of 'holding reservations')
  // 从预留子状态构造起持有，跨越各块直到整个会话退出。
  std::optional<ReplicaReservations> m_reservations{std::nullopt};

  /// the relevant set of labeled performance counters for this session
  /// (relevant, i.e. for this pool type X scrub level)
  // 按池类型和巡检级别记录抢占及阻塞事件。
  PerfCounters* m_perf_set{nullptr};

  /// the OSD's unlabeled performance counters access point
  // 借用本机计数器记录会话次数和耗时。
  PerfCounters* m_osd_counters{nullptr};

  /// the set of performance counters for this session (relevant, i.e. for
  /// this pool type)
  // 保存本次巡检适用的指标下标，退出时仍需使用。
  const ScrubCounterSet* m_counters_idx{nullptr};

  /// abort reason - if known. Determines the delay time imposed on the
  /// failed scrub target.
  // 未指定原因时，扫描阶段按普通中止处理。
  std::optional<Scrub::delay_cause_t> m_abort_reason{std::nullopt};

  /// when reserving replicas: fetch the reservation status
  // 取最近发出的请求、序号和总副本数。
  std::optional<pg_scrubbing_status_t> get_reservation_status() const;
};

// 顺序申请各副本配额，最后一份有效授权才允许扫描。
struct ReservingReplicas : sc::state<ReservingReplicas, Session>, NamedSimply {
  // 构造预留管理器并根据是否发出请求选择等待或直接继续。
  explicit ReservingReplicas(my_context ctx);
  ~ReservingReplicas() = default;
  using reactions = mpl::list<
      sc::custom_reaction<ReplicaGrant>,
      sc::custom_reaction<ReplicaReject>,
      // 手工请求可终止尚未开始扫描的会话。
      sc::transition<AbortIfReserving, PrimaryIdle>,
      // 无需等待授权时由内部事件触发同一条扫描入口。
      sc::transition<RemotesReserved, ActiveScrubbing>>;

  // 记录本预留状态的进入时刻，会话总耗时另有起点。
  ScrubTimePoint entered_at = ScrubClock::now();

  /// a "raw" event carrying a peer's grant response
  // 核对授权后决定继续请求还是结束预留。
  sc::result react(const ReplicaGrant&);

  /// a "raw" event carrying a peer's denial response
  // 拒绝被判定有效时退避并退出会话。
  sc::result react(const ReplicaReject&);
};


// the "active" sub-states

/// the objects range is blocked
struct RangeBlocked;

/// either delaying the scrub by some time and requeuing, or just requeue
struct PendingTimer;

/// select a chunk to scrub, and verify its availability
struct NewChunk;

struct WaitPushes;
struct WaitLastUpdate;
struct BuildMap;

/// a problem during BuildMap. Wait for all replicas to report, then restart.
struct DrainReplMaps;

/// wait for all replicas to report
struct WaitReplicas;

struct WaitDigestUpdate;

// 主端真正扫描的阶段，首次选块也先经块间调度。
struct ActiveScrubbing
    : sc::state<ActiveScrubbing, Session, PendingTimer>, NamedSimply {

  // 初始化后端和 PG 内的扫描起点。
  explicit ActiveScrubbing(my_context ctx);
  // 依据会话起点是否已清空区分中止和正常完成。
  ~ActiveScrubbing();
};

// 对象繁忙时停在这里，超时告警与解除阻塞分开处理。
struct RangeBlocked : sc::state<RangeBlocked, ActiveScrubbing>, NamedSimply {
  // 根据宽限期决定是否挂告警定时器。
  explicit RangeBlocked(my_context ctx);
  using reactions = mpl::list<
    sc::custom_reaction<RangeBlockedAlarm>,
    // 解锁后重新参与调度，避免沿用先前的范围判断。
    sc::transition<Unblocked, PendingTimer>>;

  // 阻塞开始时间早于告警触发时间。
  ScrubTimePoint entered_at = ScrubClock::now();
  // 离开等待状态时自动取消尚未触发的告警。
  ScrubMachine::timer_event_token_t m_timeout_token;
  // 宽限期届满只标记阻塞，继续等对象释放。
  sc::result react(const RangeBlockedAlarm&);
};

/**
 * PendingTimer
 *
 * Represents period between chunks.  Waits get_scrub_sleep_time() (if non-zero)
 * by scheduling a SleepComplete event and then queues an InternalSchedScrub
 * to start the next chunk.
 */
// 每轮选块前决定先休眠还是直接排队。
struct PendingTimer : sc::state<PendingTimer, ActiveScrubbing>, NamedSimply {

  // 按监听器返回的毫秒数安排唤醒。
  explicit PendingTimer(my_context ctx);

  using reactions = mpl::list<
    // 只有工作队列回送调度事件后才正式选块。
    sc::transition<InternalSchedScrub, NewChunk>,
    sc::custom_reaction<SleepComplete>>;

  // 记录本轮休眠等待起点。
  ScrubTimePoint entered_at = ScrubClock::now();
  // 中途退出时阻止旧的唤醒事件影响下轮巡检。
  ScrubMachine::timer_event_token_t m_sleep_timer;
  // 到时把选块工作重新交给 OSD 调度。
  sc::result react(const SleepComplete&);
};

// 为下一次尝试确定范围，抢占后也会从这里重选。
struct NewChunk : sc::state<NewChunk, ActiveScrubbing>, NamedSimply {

  // 调整抢占预算再异步取得选块结果。
  explicit NewChunk(my_context ctx);

  // 忙对象需要等解锁，可用范围则继续建立版本门槛。
  using reactions = mpl::list<sc::transition<ChunkIsBusy, RangeBlocked>,
			      sc::custom_reaction<SelectedChunkFree>>;

  // 固定范围内最新更新版本并开始等待恢复推送。
  sc::result react(const SelectedChunkFree&);
};

/**
 * initiate the update process for this chunk
 *
 * Wait fo 'active_pushes' to clear.
 * 'active_pushes' represents recovery that is in-flight to the local
 * Objectstore, hence scrub waits until the correct data is readable
 * (in-flight data to the Objectstore is not readable until written to
 * disk, termed 'applied' here)
 */
// 先等主端本地恢复推送结束，再查已应用版本。
struct WaitPushes : sc::state<WaitPushes, ActiveScrubbing>, NamedSimply {

  // 进入时主动检查，覆盖计数原本为零的情况。
  explicit WaitPushes(my_context ctx);

  using reactions = mpl::list<sc::custom_reaction<ActivePushesUpd>>;

  // 每次通知重新读取计数，有在途操作就留在原状态。
  sc::result react(const ActivePushesUpd&);
};

// 等本地应用进度覆盖所选范围内的最新更新。
struct WaitLastUpdate : sc::state<WaitLastUpdate, ActiveScrubbing>,
			NamedSimply {

  // 主动触发一次版本比较，无须依赖新的写操作唤醒。
  explicit WaitLastUpdate(my_context ctx);

  // 进度不足时继续等待，达标后投递内部事件。
  void on_new_updates(const UpdatesApplied&);

  using reactions =
    mpl::list<sc::custom_reaction<InternalAllUpdates>,
	      sc::in_state_reaction<UpdatesApplied,
				    WaitLastUpdate,
				    &WaitLastUpdate::on_new_updates>>;

  // 向副本请求同一范围的图并开始本地扫描。
  sc::result react(const InternalAllUpdates&);
};

// 主端分步建立本地图，副本此时可以并行回图。
struct BuildMap : sc::state<BuildMap, ActiveScrubbing>, NamedSimply {
  // 每次进入先检查抢占，再从保存的扫描位置继续。
  explicit BuildMap(my_context ctx);

  // possible error scenarios:
  // - an error reported by the backend will cause the scrubber to
  //   ceph_abort() the OSD. No need to handle it here.
  // - if preempted, we switch to DrainReplMaps, where we will wait for all
  //   replicas to send their maps before acknowledging the preemption;
  // - an interval change will be handled by the relevant 'send-event'
  //   functions, translated into an IntervalChanged event (handled by
  //   the 'Session' state).
  // 被抢占后只收齐回复，不比较这批图。
  using reactions = mpl::list<sc::transition<IntBmPreempted, DrainReplMaps>,
			      // looping, waiting for the backend to finish:
			      // 后端尚未完成时经工作队列重入本状态。
			      sc::transition<InternalSchedScrub, BuildMap>,
			      sc::custom_reaction<IntLocalMapDone>>;

  // 本地完成后标记就绪并检查远端进度。
  sc::result react(const IntLocalMapDone&);
};

/*
 *  "drain" scrub-maps responses from replicas
 */
// 放弃当前块后收完已请求的图，防止把旧回复当成重试结果。
struct DrainReplMaps : sc::state<DrainReplMaps, ActiveScrubbing>, NamedSimply {
  // 进入时主动检查是否还缺回复。
  explicit DrainReplMaps(my_context ctx);

  using reactions =
    // all replicas are accounted for:
    mpl::list<sc::custom_reaction<GotReplicas>>;

  // 收齐后回到调度阶段，不推进对象边界。
  sc::result react(const GotReplicas&);
};

// 等本地已就绪且所有远端回复都已入账。
struct WaitReplicas : sc::state<WaitReplicas, ActiveScrubbing>, NamedSimply {
  // 主动检查早于本地完成到达的回复。
  explicit WaitReplicas(my_context ctx);

  using reactions = mpl::list<
    // all replicas are accounted for:
    sc::custom_reaction<GotReplicas>,
    sc::custom_reaction<DigestUpdate>>;

  // 收齐后关闭抢占窗口，再决定重试或比较。
  sc::result react(const GotReplicas&);
  // 过早的摘要通知不能代替收图事件。
  sc::result react(const DigestUpdate&);
  // 每块仅允许第一次满足条件的通知启动比较。
  bool all_maps_already_called{false};	// see comment in react code
};

// 比图之后等摘要更新，最终去向由范围终点决定。
struct WaitDigestUpdate : sc::state<WaitDigestUpdate, ActiveScrubbing>,
			  NamedSimply {
  // 主动检查本块是否根本没有待更新的摘要。
  explicit WaitDigestUpdate(my_context ctx);

  using reactions = mpl::list<sc::custom_reaction<DigestUpdate>,
			      sc::custom_reaction<ScrubFinished>,
			      // 尚有下一块时恢复块间调度。
			      sc::transition<NextChunk, PendingTimer>>;
  // 委托巡检器复核剩余更新数。
  sc::result react(const DigestUpdate&);
  // 末块完成后汇总耗时和结果，退出整个会话。
  sc::result react(const ScrubFinished&);
};


// ---------------------------------------------------------------------------
// ----------------------------- the "replica active" states -----------------

/*
 *  The replica states:
 *
 *  ReplicaActive - starts after being peered as a replica. Ends on interval.
 *   - maintain the "I am reserved by a primary" state;
 *   - handles reservation requests
 *
 *  - ReplicaIdle - ready for a new scrub request
 *
 *    - initial state of ReplicaActive
 *    - No scrubbing is performed in this state, but reservation-related
 *      events are handled.
 *
 *  - ReplicaActiveOp - handling a single map request op
 *      * ReplicaWaitUpdates
 *      * ReplicaBuildingMap
 */
/*
 * AsyncReserver for scrub 'remote' reservations
 * -----------------------------------------------
 *
 * Unless disabled by 'osd_scrub_disable_reservation_queuing' (*), scrub
 * reservation requests are handled by an async reserver: they are queued,
 * until the number of concurrent scrubs is below the configured limit.

 * (*) Note: the 'osd_scrub_disable_reservation_queuing' option is a temporary
 * debug measure, and will be removed without deprecation in a future release.
 *
 * On the replica side, all reservations are treated as having the same priority.
 * Note that 'high priority' scrubs, e.g. user-initiated scrubs, do not perform
 * reservations on replicas at all.
 *
 * A queued scrub reservation request is cancelled by any of the following events:
 *
 * - a new interval: in this case, we do not expect to see a cancellation request
 *   from the primary, and we can simply remove the request from the queue;
 *
 * - a cancellation request from the primary: probably a result of timing out on
 *   the reservation process. Here, we can simply remove the request from the queue.
 *
 * - a new reservation request for the same PG: this is a bug. We had missed the
 *   previous cancellation request, which could never happen.
 *   We cancel the previous request, and replace
 *   it with the new one. We would also issue an error log message.
 *
 * Primary/Replica with differing versions:
 *
 * The updated version of MOSDScrubReserve contains a new 'wait_for_resources'
 * field. For legacy Primary OSDs, this field is decoded as 'false', and the
 * replica responds immediately, with grant/rejection.
*/


struct ReplicaIdle;

// 副本角色管理跨块的资源预留，每次建图另有子状态。
struct ReplicaActive : sc::state<ReplicaActive, ScrubMachine, ReplicaIdle>,
		       NamedSimply {
  // 绑定当前 PG 和提供预留器的 OSD 服务。
  explicit ReplicaActive(my_context ctx);
  // 区间结束时撤销预留并清理可能已提前写入的范围。
  ~ReplicaActive();
  void exit();

  /**
   * cancel a granted or pending reservation
   *
   * warn_if_no_reservation is set to true if the call is in response to a
   * cancellation from the primary.  In that event, we *must* find a
   * a granted or pending reservation and failing to do so warrants
   * a warning to clog as it is a bug.
   */
  // 同时支持撤销排队与归还已获配额，参数只决定空释放是否告警。
  void clear_remote_reservation(bool warn_if_no_reservation);

  // 副本忽略普通复位，区间变化另走角色退出。
  void reset_ignored(const FullReset&);

  using reactions = mpl::list<
      // 区间结束时副本自行释放资源，无需等主端通知。
      sc::transition<IntervalChanged, NotActive>,
      sc::custom_reaction<ReserverGranted>,
      sc::custom_reaction<ReplicaReserveReq>,
      sc::custom_reaction<ReplicaRelease>,
      sc::in_state_reaction<
	  FullReset,
	  ReplicaActive,
	  &ReplicaActive::reset_ignored>>;

  /// handle a reservation request from a primary
  // 新预留到来时先撤销同一 PG 遗留的旧请求。
  sc::result react(const ReplicaReserveReq& ev);

  /*
   * the Primary released the reservation.
   * Note: The ActiveReplicaOp state will handle this event as well.
   */
  // 没有正在处理的块时，释放只改变预留状态。
  sc::result react(const ReplicaRelease&);

  /**
   * the queued reservation request was granted by the async reserver.
   * Notify the Primary.
   */
  // 核对异步回调的序号后再给主端发授权消息。
  sc::result react(const ReserverGranted&);

  /**
   * a reservation request with this nonce is queued at the scrub_reserver,
   * and was not yet granted.
   */
  // 非零表示仍等本机预留器回调，获批或撤销后清零。
  MOSDScrubReserve::reservation_nonce_t pending_reservation_nonce{0};

 private:
  // 当前副本所属 PG，异步等待另用强引用。
  PG* m_pg;
  // 用于申请本机巡检配额和发送即时答复。
  OSDService* m_osds;

  // --- remote reservation machinery

  /*
   * 'reservation_granted' is set to 'true' when we have grant confirmation
   *  to the primary, and the reservation has not yet been canceled (either
   *  by the primary or following an interval change).
   *
   * Note the interaction with 'pending_reservation_nonce': the combination
   * of these two variables is used to track the state of the reservation
   * with the scrub_reserver. The possible combinations:
   * - pending_reservation_nonce == 0 && !reservation_granted -- no reservation
   *    was granted, and none is pending;
   * - pending_reservation_nonce != 0 && !reservation_granted -- we have a
   *   pending cb in the AsyncReserver for a request with nonce
   *   'pending_reservation_nonce'
   * - pending_reservation_nonce == 0 && reservation_granted -- we have sent
   *   a response to the primary granting the reservation
   * (invariant: !((pending_reservation_nonce != 0) && reservation_granted)
   *
   * Note that in the event that the primary is too old to support asynchronous
   * reservation, MOSDScrubReserve::wait_for_resources will be set to false by
   * the decoder and we bypass the 2'nd case above.
   */
  // 已经获得本机资源时置位，不能用排队成功替代。
  bool reservation_granted{false};

  // 将待批和获批合并判断，防止新请求覆盖尚未释放的旧请求。
  reservation_status_t m_reservation_status{reservation_status_t::unreserved};

  /**
   * React to the reservation request.
   * Called after any existing pending/granted request was released.
   *
   * Async requests are sent to the reserver.
   * For old-style synchronous requests, the reserver is queried using
   * its 'immediate' interface, and the response is sent back to the primary.
   */
  // 按本机开关及请求方是否允许等待选择异步或即时分配。
  void handle_reservation_request(const ReplicaReserveReq& ev);

  // clang-format off
  // 预留器回调跨越排队期，不能假定原先的副本请求仍有效。
  struct RtReservationCB : public Context {
    // 持有 PG 强引用，避免等待期间 PG 对象被销毁。
    PGRef pg;
    // 保存申请时的快照，回调按请求版本检查区间，再用序号识别同一区间内的旧申请。
    AsyncScrubResData res_data;

    // 将 PG 和请求快照交给回调对象独立持有。
    explicit RtReservationCB(PGRef pg, AsyncScrubResData request_details)
	: pg{pg}
	, res_data{request_details}
    {}

    // 预留器通知获批时回到 PG 的事件处理路径。
    void finish(int) override {
      // 取 PG 锁串行化区间切换、撤销请求和本次授权。
      pg->lock();
      // 先按请求版本排除旧区间，再由副本状态核对序号。
      pg->m_scrubber->send_granted_by_reserver(res_data);
      // 即使旧回调遭丢弃也要释放 PG 锁。
      pg->unlock();
    }
  };
  // clang-format on
};


// 副本当前没有建图任务，仍可能为主端保留跨块配额。
struct ReplicaIdle : sc::state<ReplicaIdle, ReplicaActive>, NamedSimply {
  // 等待本区间内的下一次范围请求。
  explicit ReplicaIdle(my_context ctx);
  ~ReplicaIdle() = default;
  using reactions = mpl::list<sc::custom_reaction<StartReplica>>;

  // 清理异常的待批请求，再启动本块的推送检查。
  sc::result react(const StartReplica& ev);
};


/**
 * ReplicaActiveOp
 *
 * Lifetime matches handling for a single map request op.
 */
// 单个副本回图操作覆盖等待推送和分步建图两个阶段。
struct ReplicaActiveOp
    : sc::state<ReplicaActiveOp, ReplicaActive, ReplicaWaitUpdates>,
      NamedSimply {
  // 初次进入时准备该块使用的后端。
  explicit ReplicaActiveOp(my_context ctx);
  // 离开本块即清理范围和后端，外层预留另行释放。
  ~ReplicaActiveOp();

  using reactions = mpl::list<
      sc::custom_reaction<StartReplica>,
      sc::custom_reaction<ReplicaRelease>>;

  /**
   * Handling the unexpected (read - caused by a bug) case of receiving a
   * new chunk request while still handling the previous one.
   * To note:
   * - the primary is evidently no longer waiting for the results of the
   *   previous request. On the other hand
   * - we must respond to the new request, as the primary would wait for
   *   it "forever"`,
   * - and we should log this unexpected scenario clearly in the cluster log.
   */
  // 新块意外重叠时退出旧操作并重新进入。
  sc::result react(const StartReplica&);

  /**
   * a 'release' was send by the primary. Possible scenario: 'no-scrub'
   * abort. We abort the current chunk handling and re-enter ReplicaActive,
   * releasing the reservation on the way.
   */
  // 处理中收到释放请求时终止当前块并重入副本外层。
  sc::result react(const ReplicaRelease&);
};

/*
 * Waiting for 'active_pushes' to complete
 *
 * When in this state:
 * - the details of the Primary's request were internalized by PgScrubber;
 * - 'active' scrubbing is set
 */
// 副本只在本地恢复推送结束后开始读取对象。
struct ReplicaWaitUpdates : sc::state<ReplicaWaitUpdates, ReplicaActiveOp>,
			    NamedSimply {
  // 首次检查由发起本块操作的状态预先投递。
  explicit ReplicaWaitUpdates(my_context ctx);
  using reactions = mpl::list<sc::custom_reaction<ReplicaPushesUpd>>;

  // 推送数仍非零时等待下一次进度通知。
  sc::result react(const ReplicaPushesUpd&);
};

// 分步生成副本图，完成或被抢占都要向主端回复。
struct ReplicaBuildingMap : sc::state<ReplicaBuildingMap, ReplicaActiveOp>,
			    NamedSimply {
  // 进入后投递首次建图事件。
  explicit ReplicaBuildingMap(my_context ctx);
  using reactions = mpl::list<sc::custom_reaction<SchedReplica>>;

  // 每次续跑先检查是否已被抢占，再决定是否继续读取。
  sc::result react(const SchedReplica&);
};

}  // namespace Scrub
