// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <utility>
#include <vector>

#include "common/ceph_time.h"
#include "include/types.h"
#include "include/utime.h"
#include "msg/Connection.h"
#include "osd/osd_types.h"

/**
 * Routing the ops of an Objecter's OSD session to the reactor cores of a
 * Crimson OSD.
 *
 * A Crimson OSD listening for clients on a port per reactor core attaches
 * to its op replies an osd_core_hint_t: the core owning the op's PG, and
 * the port of that core's listener. The session opens a connection to
 * that port, on the OSD's address its main connection uses, and, once it
 * is connected, sends the PG's ops on it, saving the OSD a cross-core hop
 * per op.
 *
 * Reachability: a lossy client connection that cannot connect (e.g. a
 * firewall letting only the OSD's main ports through) is not reset by
 * the messenger: it keeps retrying, holding the messages queued on it.
 * So a PG is routed to a core connection only once its handshake
 * completed (SessionRoutes::admit_core_con()). One not connected in time
 * is given up on, and its host is blocked for a while (HostBlocks).
 *
 * Connection limit: a session keeps at most config_t::max_core_cons core
 * connections (connecting or connected). Beyond it, a hint of a new core
 * is ignored, and its PG stays on its current connection: guarding
 * against an OSD hinting more cores than it has.
 *
 * Turning the routing off at runtime: every PG's target is then the main
 * connection (config_t::enabled). A PG switches back as it would to a
 * core, once it drains; the core connections no PG uses any more are then
 * closed.
 *
 * Liveness: a connected core connection that silently stops working (e.g.
 * a firewall dropping its flow, without a reset) would hold its ops until
 * the messenger's idle timeout. Those carrying laggy ops are probed with
 * a keepalive, and given up on if it is not answered.
 *
 * Ordering: the OSD orders a client's ops per connection. A PG's route
 * changes only while none of its ops may still be on the way to the OSD
 * on the current connection: none in flight, and none canceled but not
 * answered yet (see unanswered_op_t). A PG kept busy would never switch;
 * after a grace period, its new ops are held until it drains (see
 * pg_route_t::holding).
 *
 * Activation: a session tracks its ops only once it followed a hint of its
 * OSD (with the routing on): before that, every op goes on the main
 * connection, and no route is kept (e.g. for Classic OSDs, that send no
 * hints). Only the canceled ops are: their answers are awaited all the
 * same (see unanswered_op_t). The first hint followed counts the session's
 * ops as in flight on the main connection, and the canceled ones as
 * unanswered (so that their PGs switch only once they drain). A session
 * reset makes the session inactive again.
 *
 * Routes left idle (see config_t::route_idle_ttl) are forgotten by the
 * periodic check: e.g. those of PGs that moved to other OSDs.
 *
 * SessionRoutes holds the routing state of one OSD session, and makes the
 * routing decisions. The Objecter does the rest: sending, holding and
 * resending ops, the hold timers, connecting, perf counters and logging.
 * It drives SessionRoutes by events, each applying a complete transition
 * of the state, and returning what the Objecter is to do:
 *  - follow_hint(): an op reply carried a hint;
 *  - admit_core_con(): a connection completed its handshake;
 *  - route_or_hold(): an op is to be sent;
 *  - retire_op(): an op left the session (answered, or moved away);
 *  - retire_canceled_op(): an op is canceled;
 *  - canceled_op_answered(): a reply to an op no longer in the session;
 *  - release_drained_holds(): the Objecter may send ops (see there);
 *  - expire_hold(): the timer of a hold fired;
 *  - drop_core_con(): a core connection reset, or is to be closed;
 *  - reset_session(): all of the session's connections reset;
 *  - periodic_timeouts_check(): the Objecter's tick.
 * Its state is private: the accessors are for logging and tests. All of
 * it is protected by its OSD session's lock (OSDSession::lock), except
 * has_drained_holds().
 */
namespace osdc::core_route {

// 用粗粒度单调时钟计量路由等待，保活回显另用 utime_t。
using time_point = ceph::coarse_mono_time;

/// a reactor core of a Crimson OSD (as in osd_core_hint_t::core)
// 核号只在所属 OSD 内解释，零号核也是有效目标。
using core_id_t = uint32_t;

/// The routing configuration. The Objecter keeps it, refreshed as its
/// options change, and passes it to the events that use it
// Objecter 将配置中的秒数换成时长，各事件使用调用时的配置。
struct config_t {
  /// objecter_use_osd_core_hints. Off: every PG's target is the main
  /// connection
  // 关闭后忽略新提示，已有路由仍需按顺序退回主连接。
  bool enabled = false;
  /// objecter_osd_core_switch_grace: how long a busy PG may be due to
  /// switch connections before its new ops are held (0: never hold)
  // 正值才允许在切换等待期满后暂扣新请求，零表示一直放行。
  ceph::timespan grace = ceph::timespan::zero();
  /// objecter_osd_core_switch_max_hold: the longest hold. Also how long a
  /// canceled op is awaited
  // 同一时长分别限制一轮暂扣和每笔取消请求的待答时间。
  ceph::timespan max_hold = ceph::timespan::zero();
  /// ms_connection_ready_timeout: a core connection not connected by then
  /// is given up on
  // 从登记连接开始计算允许握手的时长。
  ceph::timespan connect_deadline = ceph::timespan::zero();
  /// objecter_timeout: a keepalive probe not answered by then: the
  /// connection is given up on
  // 从本轮保活探测开始计算等待回显的时长。
  ceph::timespan probe_deadline = ceph::timespan::zero();
  /// objecter_osd_core_max_connections: the most core connections of the
  /// session (connecting or connected). Lowering it closes none
  // 建连中的核也占名额，调低上限只限制新增连接。
  uint16_t max_core_cons = 128;
  /// (not an option) a route not used for that long, with no op in flight
  /// or awaited and no hold, is forgotten by the periodic check
  // 默认闲置十分钟后才允许巡检删除路由。
  ceph::timespan route_idle_ttl = std::chrono::minutes(10);
};

/// The route of an op (kept in each of the Objecter's ops). Set and
/// cleared by the events only
// 每个 Op 自带上一次路由记录，重发或移出会话时据此撤销旧记账。
struct op_route_t {
  /// the PG the op was sent (routed) or held for
  // 保存当时的实际 PG 和分片，映射重算后仍能找到原路由。
  std::optional<spg_t> pgid;
  /// sent: the core connection it was sent on (nullopt: the session's
  /// main connection)
  // 已发送时空值代表主连接，暂扣中的请求尚未选定连接。
  std::optional<core_id_t> core;
  /// sent: the generation of its PG's route at the time. A reset of the
  /// connection starts a new one, as does a route forgotten and created
  /// again: the op is then no longer accounted for as in flight
  /// (SessionRoutes::is_in_flight()). 0 (with pgid set): sent while the
  /// session was inactive, untracked
  // 路由代号用于核销在途计数，零表示未按 PG 记账。
  uint64_t gen = 0;
  /// held, not sent: the id of the hold (pg_route_t::hold_seq; 0: not
  /// held). The op is held while that hold lasts (SessionRoutes::is_held())
  // 非零值指向曾加入的暂扣批次，是否仍被扣留还要核对 PG 状态。
  uint64_t hold_seq = 0;
};

/// how a PG's ops are routed to the OSD core owning it
// 同一会话内每个实际 PG 独立决定何时换连接，以维持到达顺序。
struct pg_route_t {
  /// the core the OSD last hinted for the PG
  // 最近采纳的目标核可能还在握手，不能直接用来发送。
  std::optional<core_id_t> hinted_core;
  /// the core connection the PG's ops are sent on (nullopt: the main
  /// connection). Changed only while the PG is not busy(), so that its
  /// ops arrive in order: all of its ops in flight were sent on it
  // 当前发送路径在排空前保持不变，空值选主连接。
  std::optional<core_id_t> core;
  /// the PG's ops in flight (sent, and still assigned to the session)
  // 统计本代记作在途的请求，首次激活时也可能计入尚未发送的请求。
  unsigned in_flight = 0;
  /// the PG's ops canceled after being sent, and not answered yet
  // 本地已取消但仍等 OSD 回复的请求也阻止切换。
  unsigned unanswered = 0;
  /// the generation of the route: starts anew when the connection its ops
  /// were sent on resets (see op_route_t::gen). Unique in the process (as
  /// routes are forgotten and created again): 0 is none
  // 重置当前连接或重建路由时换代，普通排空切换沿用原代号。
  uint64_t gen = 0;
  /// when an op of the PG was last routed, a hint for it followed, or the
  /// route last found busy (or holding) by the periodic check (see
  /// config_t::route_idle_ttl)
  // 路由使用、采纳提示或巡检发现仍有工作时刷新空闲计时基准。
  time_point last_used;
  /// since when the PG has been due to switch to another connection,
  /// but could not, being busy(). Unset: not due to switch
  // 本轮宽限期起点，暂扣超时且仍忙时从头计算。
  std::optional<time_point> switch_pending_since;
  /// whether, while due to switch, the PG was kept from switching
  /// only by canceled ops not answered yet (for the perf counters)
  // 标记本次切换是否已经统计过仅因取消请求而延迟的情况。
  bool delayed_by_unanswered = false;
  /// since when the PG has been due to switch, and the holds started
  /// since; unlike switch_pending_since, not restarted by an expired
  /// hold (for the perf counters)
  // 保存首次等待时刻，跨多轮暂扣计算总切换延迟。
  std::optional<time_point> switch_due_since;
  // 累计此次等待期间启动过的暂扣轮数。
  unsigned switch_holds = 0;
  /// After a switch has been pending for config_t::grace, the PG's new
  /// ops are held (op_route_t::hold_seq), so that its ops in flight
  /// drain, and the PG switches. The hold ends once they drain, or after
  /// config_t::max_hold at most (the held ops are then sent on the current
  /// connection, and the cycle restarts).
  ///
  /// The Objecter arms a timer for each hold, to call expire_hold(). A
  /// hold that ends earlier does not cancel it: the timer fires later, and
  /// finds no hold with its id. That costs the timer thread a wakeup, and
  /// short holds of the Objecter's rwlock (shared) and of the session's
  /// lock, up to max_hold later; cancelling it would cost the timer's
  /// mutex, and two set erases, on the op-reply path. Holds are rare
  /// (none in the fio comparisons: busy PGs mostly drain within the
  /// grace), at worst about one per busy PG when the routing is turned on
  /// or off. Hold ids are unique in the process, so a late timer never
  /// ends a newer hold.
  // 开启后同一 PG 的新请求只登记批次，不增加在途数。
  bool holding = false;
  // 以本轮起点计算实际暂扣时长。
  time_point hold_since;
  // 批次号在结束后仍保留，须与 holding 一起判断。
  uint64_t hold_seq = 0;

  /// whether ops of the PG may still be on their way to (or queued at)
  /// the OSD on the route's connection: the route may not change
  // 只要任一类旧请求尚未核销，新连接上的请求就可能抢先到达。
  bool busy() const { return in_flight + unanswered > 0; }

  /// the PG is no longer due to switch: it switched, the hint went
  /// away, or the route was reset
  // 切换完成或取消时一并清除宽限期和跨轮统计。
  void end_switch_wait() {
    // 下一次目标变化重新开始等待。
    switch_pending_since.reset();
    // 允许下次切换再次记录首次受取消请求阻挡的事件。
    delayed_by_unanswered = false;
    // 结束总延迟计时并清零轮数。
    switch_due_since.reset();
    switch_holds = 0;
  }
};

/// An op canceled after it was sent (e.g. timed out): the OSD may still
/// execute it, on the connection it was sent on, and it still answers
/// it. Until the answer arrives (or the connection resets), a new op of
/// the PG on another connection could overtake it.
// 请求退出会话后仅保留按事务号清理顺序约束所需的信息。
struct unanswered_op_t {
  // 迟到回复按此键扣减原 PG 的待答数。
  spg_t pgid;
  /// the core connection it was sent on (nullopt: the main connection)
  // 连接失效时只清理经该连接发出的取消请求。
  std::optional<core_id_t> core;
  // 等待期限从取消时开始计算。
  time_point since;
};

/// canceled ops no longer awaited: (tid, PG)
// 返回停止等待的事务号和 PG，供 Objecter 记录清理结果。
using forgotten_t = std::vector<std::pair<ceph_tid_t, spg_t>>;

/// opens a connection to the core listener at the address; null if it
/// could not
// 调用方提供建连入口，返回连接引用仍须等待握手通知。
using connect_fn_t = std::function<ConnectionRef(const entity_addr_t&)>;

/// visits an op of the session: its PG, and its route
// 访问者按实际 PG 回填请求自身的路由记录。
using op_visitor_t = std::function<void(const spg_t&, op_route_t&)>;
/// calls the visitor for each op of the session (sent or not)
// 首次激活时由 Objecter 枚举会话内全部普通请求。
using for_each_op_fn_t = std::function<void(const op_visitor_t&)>;

/// what following a hint did (SessionRoutes::follow_hint())
// 返回提示的采纳结果，供调用方区分复用、建连和拒绝原因。
struct hint_followed_t {
  // 只有 changed 会写入新的提示核。
  enum class what_t {
    // 同一 PG 已记住该核，无需再检查端口。
    unchanged,       ///< the PG was hinted to this core already
    // 功能关闭或地址不可用时不采纳。
    invalid,         ///< ignored: the routing is off, or no port (or the
                     ///< main connection's), or no OSD address to use it on
    // 主机仍处于建连退避期。
    blocked,         ///< ignored: connecting to the core's host is blocked
    // 本次未取得连接引用，后续提示仍可重试。
    connect_failed,  ///< ignored: the connection could not be opened
    // 新核会超出会话配额，保留原提示。
    too_many_cores,  ///< ignored: a new core, with the session's core
                     ///< connections at their limit (config_t::max_core_cons)
    // 新提示已登记，实际切换留到发送时判断。
    changed,         ///< the PG is hinted to a new core
  };
  // 默认表示无需更新提示。
  what_t what = what_t::unchanged;
  /// changed: the core hinted before
  // 保存被替换的提示核，可能与实际发送核不同。
  std::optional<core_id_t> prev_core;
  /// changed: the connection opened to the core (null: it was open
  /// already). Not routed to until connected (admit_core_con())
  // 仅新开连接时返回引用，复用已有连接时为空。
  ConnectionRef opened;
  /// all but unchanged and invalid: the address of the core's listener
  /// (the main connection's msgr2 address, on the hinted port)
  // 取主连接对端的 msgr2 地址并替换为提示端口。
  entity_addr_t addr;
};

/// a core connection admitted for routing (SessionRoutes::admit_core_con())
// 只有首次确认待握手连接时才返回准入结果。
struct core_con_admitted_t {
  // 此核可参与后续选路。
  core_id_t core;
  /// the block of its host was lifted
  // 表示成功握手同时清除了主机退避记录。
  bool unblocked = false;
};

/// what routing (or holding) an op did (SessionRoutes::route_or_hold())
// 返回本次请求的发送路径或暂扣批次，实际发消息由 Objecter 负责。
struct routing_t {
  // 调用方先区分是否暂扣，再解释连接字段。
  enum class what_t {
    // 保持原路径，也涵盖未激活时直接走主连接。
    stayed,    ///< sent: the PG stays on its connection
    // 旧请求已排空，本次使用新路径。
    switched,  ///< sent: the PG switched to another connection
    // 尚未排空，本次仍从旧连接发送。
    pending,   ///< sent: the PG is due to switch, but is busy()
    // 本次不发送，等待本批释放。
    held,      ///< not sent: held until its PG switches
  };
  // 默认沿用当前路径。
  what_t what = what_t::stayed;
  /// sent: the core connection the op is to be sent on (nullopt: the main
  /// connection), and the connection itself (null: the main one)
  // 实际选中的核也用于记录 watch 注册位置。
  std::optional<core_id_t> core;
  // 允许发送时空引用让调用方取会话主连接。
  ConnectionRef con;
  /// sent: the connection the PG should be on
  // 期望路径可能与本次发送路径不同。
  std::optional<core_id_t> desired;
  /// switched after having been due to (for a while): how long, and the
  /// holds of the PG's ops it took
  // 仅在经历等待后切换时返回总延迟。
  std::optional<ceph::timespan> switch_delay;
  // 切换前共经历多少轮暂扣。
  unsigned switch_holds = 0;
  /// pending: the PG has just become due to switch
  // 标识本次请求是否启动了新一轮宽限期。
  bool pending_started = false;
  /// pending: the PG has no op in flight, only canceled ops not answered
  /// yet; and whether that is first noticed for this switch
  // 计入本次请求前仅取消待答项阻止了切换。
  bool pending_unanswered = false;
  // 同一次切换只向调用方报告一次首次阻挡。
  bool first_delayed_by_unanswered = false;
  /// held: the hold's id; and whether the hold started with this op. If
  /// so, the Objecter arms a timer of config_t::max_hold, to call
  /// expire_hold()
  // Objecter 按此批次匹配定时器和待发请求。
  uint64_t hold_seq = 0;
  // 仅启动本批的请求需要安排定时器。
  bool hold_started = false;
  /// canceled ops given up on: awaited for config_t::max_hold
  // 汇总选路过程中超过等待期限的取消请求。
  forgotten_t forgotten;
};

/// A hold that ended (SessionRoutes::release_drained_holds(),
/// expire_hold()). Its ops (op_route_t::hold_seq) are no longer held: the
/// Objecter sends them
// 一批暂扣结束后，调用方据此重新调度该批中未处于暂停状态的请求。
struct hold_end_t {
  // 标明解除暂扣的实际 PG。
  spg_t pgid;
  // 只放行仍带有该批次号的请求。
  uint64_t hold_seq = 0;
  // 从开始暂扣到解除的单调时钟差值。
  ceph::timespan held_for;
  /// whether the PG drained: its held ops then switch it. Else the hold
  /// expired: they go on its current connection, and the PG waits for the
  /// grace period again
  // 为真表示解除时已排空，最终路径由再次选路决定。
  bool drained = false;
  /// expire_hold(): canceled ops given up on
  // 定时器触发时顺带清理的过期待答记录。
  forgotten_t forgotten;
};

/// why a core connection is dropped (SessionRoutes::drop_core_con())
// 断开原因决定是否需要重新核实条件及启动主机退避。
enum class drop_why_t {
  // 消息层通知连接重置。
  reset,            ///< it reset (the messenger's ms_handle_reset())
  // 已连接但保活回显逾期。
  unresponsive,     ///< it did not answer a keepalive probe in time
  // 待握手连接超过建连期限。
  connect_timeout,  ///< it did not connect in time
  // 停用按核路由后回收闲置连接。
  unused,           ///< the routing is off, and nothing uses it
};

/// what dropping a core connection did (SessionRoutes::drop_core_con())
// 单核连接移除后交给 Objecter 的清理与重发依据。
struct core_con_dropped_t {
  // 用原核号筛选受影响的在途请求。
  core_id_t core;
  /// the connection, no longer the session's: to be marked down
  // 调用方解除会话关联并标记连接断开。
  ConnectionRef con;
  /// the PGs whose ops were sent on it: back on the main connection. Their
  /// ops in flight are no longer accounted for: the Objecter resends them
  // 只有原本经该核发送的 PG 才需要重置在途记账。
  std::set<spg_t> rerouted;
  /// the holds that ended: their held ops are to be sent
  // 当前核或提示核失效都可能释放暂扣批次。
  std::vector<std::pair<spg_t, uint64_t>> released_holds;
  /// the canceled ops sent on it: their answers will not arrive
  // 该核上停止等待的取消请求无需重发。
  forgotten_t forgotten;
  /// connect_timeout: how long its host is blocked
  // 仅建连超时且能识别主机时返回剩余退避时长。
  ceph::timespan blocked_for = ceph::timespan::zero();
};

/// what resetting the session did (SessionRoutes::reset_session())
// 会话整体重置后由调用方关闭所有核连接并重新安排请求。
struct session_reset_t {
  /// the core connections (by core), no longer the session's: to be
  /// marked down
  // 按核移交连接引用，不含会话主连接。
  std::map<core_id_t, ConnectionRef> cons;
  /// the canceled ops: their answers will not arrive
  // 汇总所有路径上的取消待答记录。
  forgotten_t forgotten;
};

/// what the periodic check found (SessionRoutes::periodic_timeouts_check())
// 巡检只列出待探测和待关闭的连接，实际网络操作交给调用方。
struct timeouts_checked_t {
  /// canceled ops given up on: awaited for config_t::max_hold
  // 本轮超过取消等待期限的事务。
  forgotten_t forgotten;
  /// core connections carrying laggy ops: the Objecter sends each a
  /// keepalive
  // 每轮新探测只需发送一次保活。
  std::vector<ConnectionRef> to_probe;
  /// core connections to drop (drop_core_con(), with the matching
  /// drop_why_t), by core: not answering their probes; not connected in
  /// time; and, with the routing off, used by nothing (the Objecter
  /// first moves the watches registered on them)
  // 回显未及时到达，交由断连路径重排请求。
  std::vector<std::pair<core_id_t, ConnectionRef>> unresponsive;
  // 握手逾期候选，处理时还须排除刚完成握手的连接。
  std::vector<std::pair<core_id_t, ConnectionRef>> connect_timed_out;
  // 停用后可回收的候选，调用方另行检查 watch 注册。
  std::vector<std::pair<core_id_t, ConnectionRef>> unused;
  /// the PGs holding their ops, and those due to switch but busy
  // 当前正在暂扣新请求的 PG 数。
  uint64_t pgs_holding = 0;
  // 仍忙且等待切换的 PG 数，不重复计入暂扣中的 PG。
  uint64_t pgs_switch_pending = 0;
  /// the idle routes forgotten (config_t::route_idle_ttl)
  // 本轮实际删除的空闲路由条数。
  uint64_t routes_pruned = 0;
};

/**
 * The hosts whose per-core listeners could not be connected to (e.g. a
 * firewall letting only the OSD's main ports through), shared by all the
 * sessions of an Objecter: no core connection is opened to them for a
 * while, starting at initial_backoff and doubling, up to max_backoff, each
 * time they fail again after a block ended. A connection that does connect
 * lifts the block. Thread safe.
 */
// 同一 Objecter 的多个会话共享主机退避，避免反复尝试不可达端口。
class HostBlocks {
public:
  // 首次握手超时后暂停新建核连接一分钟。
  static constexpr ceph::timespan initial_backoff = std::chrono::minutes(1);
  // 连续失败时单轮退避最长一小时。
  static constexpr ceph::timespan max_backoff = std::chrono::hours(1);

  /// the host of addr (port and nonce cleared), as blocked
  // 清除端口和实例标识，让同一主机的核监听地址共用记录。
  static entity_addr_t host_of(const entity_addr_t& addr);

  /// whether opening core connections to host is blocked at 'now'
  // 仅在截止时刻之前拒绝新连接。
  bool is_blocked(const entity_addr_t& host, time_point now) const;

  /// a core connection to host did not connect: block it, unless it is
  /// blocked already (e.g. other connections to it, opened before the
  /// block, timing out too: that is still the same failure). Returns for
  /// how long it is blocked from now
  // 同一退避期内重复超时只返回剩余时长。
  ceph::timespan block(const entity_addr_t& host, time_point now);

  /// a core connection to host connected: lift its block, and reset its
  /// backoff. Returns whether there was any
  // 握手成功时删除历史记录，使下次失败从初始时长开始。
  bool unblock(const entity_addr_t& host);

private:
  // 每台主机分别保存本轮期限和下次递增的依据。
  struct block_t {
    // 到达该单调时刻即可重试。
    time_point until;
    // 本轮完整时长在过期后仍保留。
    ceph::timespan backoff;
  };
  // 各会话锁彼此独立，用此互斥量串行读写共享表。
  mutable std::mutex lock;
  /// expired blocks are kept, for their backoff
  // 按去掉端口和实例标识的地址索引，过期不自动删除。
  std::map<entity_addr_t, block_t> blocks;
  /// blocks is not empty: lets the common case skip the lock
  // 原子标志仅供空表快查，非空时仍须加锁查期限。
  std::atomic<bool> any = false;
};

/// the routing state of an OSD session (see above)
// 调用方持 OSDSession 的锁更新路由，只有排空提示可在锁外读取。
class SessionRoutes {
public:
  // -- events

  /// An op reply hinted the core owning pgid. main_con: the session's main
  /// connection, whose address (and OSD instance) the core's listener is
  /// reached at, on the hinted port. A new connection to the core is
  /// opened with connect(), unless its host is blocked; a hint it is not
  /// opened for is not recorded: a later one will try again. Neither is a
  /// hint of a new core with the session's core connections at their
  /// limit (config_t::max_core_cons). With the routing off
  /// (config_t::enabled), hints are ignored: no connection would be used.
  /// The first hint followed activates the session: the ops for_each_op()
  /// visits are then accounted for as in flight on the main connection
  // 接受提示后先建立跟踪关系，握手与 PG 切换另行完成。
  hint_followed_t follow_hint(const spg_t& pgid,
                              const osd_core_hint_t& hint,
                              const ConnectionRef& main_con,
                              time_point now,
                              HostBlocks& blocks,
                              const connect_fn_t& connect,
                              const for_each_op_fn_t& for_each_op,
                              const config_t& cfg);

  /// con completed its handshake. If it is a core connection not
  /// connected yet, its core may now be routed to, and its host is no
  /// longer blocked
  // 按连接对象确认握手，忽略迟到或重复的通知。
  std::optional<core_con_admitted_t> admit_core_con(const ConnectionRef& con,
                                                    HostBlocks& blocks);

  /// An op of pgid is to be sent: choose its connection, and account for
  /// it as in flight on it; or hold it, if its PG holds its new ops to
  /// switch. A previous route (or hold) of the op is void. An inactive
  /// session (see above) sends it on the main connection, and does not
  /// account for it: it only notes it as sent (see op_route_t::gen)
  // 每次发送前撤销旧记录，再为实际 PG 选择路径或暂扣。
  routing_t route_or_hold(const spg_t& pgid,
                          op_route_t& op,
                          time_point now,
                          const config_t& cfg);

  /// The op is not sent (any more): no longer accounted for as in flight
  /// or held. A hold whose PG drains with it ends on the next
  /// release_drained_holds()
  // 请求移出或重发时清理旧记录，排空后只登记待释放的 PG。
  void retire_op(op_route_t& op);

  /// The op (tid) is canceled. If it is in flight (or was sent while the
  /// session was inactive), its PG stays busy until the OSD answers it
  /// (canceled_op_answered()), or the connection it was sent on resets, or
  /// after config_t::max_hold. Returns it then
  // 取消时把仍需等待的请求转入事务号表，返回新增记录。
  std::optional<unanswered_op_t> retire_canceled_op(ceph_tid_t tid,
                                                    op_route_t& op,
                                                    time_point now);

  /// A reply to a tid no longer in the session arrived: if it answers a
  /// canceled op, that op is no longer awaited. Returns its PG
  // 只核销仍在等待的事务号，重复或无关回复返回空值。
  std::optional<spg_t> canceled_op_answered(ceph_tid_t tid);

  /// End the holds whose PGs drained (see has_drained_holds()). Called by
  /// the Objecter where it may send ops: where a drain is noticed, it may
  /// be iterating the session's ops, or no longer hold its rwlock
  // 调用方具备发送条件时再复查候选并取回已结束的批次。
  std::vector<hold_end_t> release_drained_holds(time_point now);

  /// The timer of the hold hold_seq of pgid fired: end the hold, unless it
  /// ended already (see pg_route_t::holding)
  // 仅匹配当前批次的定时器可以结束暂扣。
  std::optional<hold_end_t> expire_hold(const spg_t& pgid,
                                        uint64_t hold_seq,
                                        time_point now,
                                        const config_t& cfg);

  /// Drop the core connection con, for 'why': forget it, the hints to its
  /// core (so that the next one reconnects), and the canceled ops sent on
  /// it. Its PGs fall back to the main connection, and their holds end.
  /// nullopt if con is not (or no longer) one of the session's core
  /// connections, or no longer qualifies: connect_timeout, but connected
  /// since; unused, but used since. connect_timeout blocks its host
  // 按连接身份和丢弃原因复查候选，失效通知不影响替代连接。
  std::optional<core_con_dropped_t> drop_core_con(const ConnectionRef& con,
                                                  drop_why_t why,
                                                  time_point now,
                                                  HostBlocks& blocks);

  /// All of the session's connections reset: forget the core connections,
  /// all routes and canceled ops (ending all holds), and the session is
  /// inactive again. Nothing is in flight any more: the Objecter resends
  /// (or moves away) all of the session's ops
  // 清空整个会话的路由状态，下一次接受提示时重新激活。
  session_reset_t reset_session();

  /// The Objecter's periodic check: forget canceled ops awaited for
  /// max_hold, and idle routes (route_idle_ttl); probe the core
  /// connections carrying laggy ops (the cores of the laggy ops sent on
  /// core connections), and find those not answering, those not connected
  /// in time, and (the routing off) those unused. now: as for the other
  /// events; probe_now: the clock of the keepalives
  /// (Connection::get_last_keepalive_ack())
  // 路由期限用单调时间，探测用与保活回显可比较的时间。
  timeouts_checked_t periodic_timeouts_check(time_point now,
                                             utime_t probe_now,
                                             const std::set<core_id_t>& laggy,
                                             const config_t& cfg);

  // -- accessors (for logging and tests)

  /// whether the session tracks its ops (see above)
  bool is_active() const { return active; }

  /// the route of pgid (nullptr: none)
  // 查找已有路由而不创建，返回的指针依赖表项仍然有效。
  const pg_route_t* route_of(const spg_t& pgid) const;

  /// the connection to core (null: none)
  ConnectionRef core_con(core_id_t core) const;

  /// the core of con, if it is one of the session's core connections
  // 通过连接引用确认归属，主连接不在核连接表内。
  std::optional<core_id_t> core_of(const ConnectionRef& con) const;

  /// whether the connection to core is opened but not connected yet
  bool is_connecting(core_id_t core) const { return connecting.contains(core); }

  // 统计占用配额的全部核连接，包括尚未握手的连接。
  size_t num_core_cons() const { return core_cons.size(); }

  /// whether canceled ops are awaited
  bool has_unanswered() const { return !unanswered.empty(); }

  /// whether op is accounted for as in flight
  // 仅匹配当前路由代号的非暂扣请求占用在途计数。
  bool is_in_flight(const op_route_t& op) const;

  /// whether op was sent while the session is (still) inactive
  // 识别未激活时留下的主连接发送记录。
  bool is_sent_untracked(const op_route_t& op) const;

  /// whether op is held by its PG's hold
  // 批次已结束时请求上残留的序号不能继续阻止发送。
  bool is_held(const op_route_t& op) const;

  /// whether holds may end, their PGs having drained
  /// (release_drained_holds()); readable without the session's lock
  // 锁外只读原子提示，取会话锁后才能消费候选集合。
  bool has_drained_holds() const { return drained_flag; }

private:
  /// what probing a core connection found (probe_core())
  // 每个滞后核独立推进一次保活探测。
  enum class probe_t {
    // 首次发现滞后，交给调用方发保活。
    send,   ///< a probe starts: send a keepalive
    // 仍在期限内，沿用原探测起点。
    wait,   ///< not answered yet, and not overdue
    // 已见足够新的回显，请求本身仍可能未完成。
    alive,  ///< answered: the connection works (its ops are just slow)
    // 超过等待期限且没有对应回显。
    dead,   ///< not answered in time: the connection likely stopped working
  };

  /// whether the session tracks its ops: its OSD sent a hint (see above)
  // 首次采纳提示后持续记账，直至会话重置。
  bool active = false;
  /// connections to the per-core listeners of the OSD, by core; in
  /// addition to the session's main connection
  // 以核号共享连接引用，多个 PG 可复用同一连接。
  std::map<core_id_t, ConnectionRef> core_cons;
  /// the core connections not connected yet, since when. Their cores are
  /// not routed to
  // 保存尚未准入的核及开始建连的单调时刻。
  std::map<core_id_t, time_point> connecting;
  /// the keepalive probes of core connections: when each was sent, by core
  // 每核最多保留一个待确认的保活时间戳。
  std::map<core_id_t, utime_t> probes;
  /// by PG
  // 按实际 PG 和分片隔离切换状态。
  std::map<spg_t, pg_route_t> pg_routes;
  /// by tid
  // 事务号索引在未激活阶段也能接收取消请求。
  std::map<ceph_tid_t, unanswered_op_t> unanswered;
  /// the PGs whose hold may end, their ops having drained
  // 对可能排空的 PG 去重，实际放行前复查。
  std::set<spg_t> drained_holds;
  /// whether drained_holds is not empty: readable without the lock
  // 锁外快查避免每次回复后都重新取得会话锁。
  std::atomic<bool> drained_flag = false;

  /// the core connection a PG's ops should be sent on (nullopt: the main
  /// connection): the hinted core's, once connected to it, if the routing
  /// is enabled
  // 仅在功能开启且提示核已准入时返回核号。
  std::optional<core_id_t> desired_core(const pg_route_t& route,
                                        bool enabled) const;

  /// the route of pgid, created (with a new generation) if none
  // 首次建表时分配新代号，已有记录保留在途计数。
  pg_route_t& route_for(const spg_t& pgid, time_point now);

  /// start tracking the session's ops: account for those visited as in
  /// flight on the main connection, and for the canceled ones awaited as
  /// unanswered
  // 把已有请求及取消待答项补记到各自主连接路由。
  void activate(time_point now, const for_each_op_fn_t& for_each_op);

  /// account for op as in flight on its PG's connection, switching it if
  /// due and possible
  // 决定是否切换并记录本次实际使用的连接和代号。
  void route_op(const spg_t& pgid,
                pg_route_t& route,
                op_route_t& op,
                time_point now,
                const config_t& cfg,
                routing_t& out);

  /// whether the core connection of core is used: a PG is routed via it,
  /// or holds its ops to switch to it, or a canceled op sent on it
  /// awaits its answer
  // 核实当前路径、暂扣目标和取消待答项是否仍依赖该核。
  bool is_used(core_id_t core) const;

  /// probe the core connection of core (see periodic_timeouts_check()).
  /// last_ack: the time of its last answered keepalive
  // 用最近回显与本轮起点比较，决定发送、等待或结束探测。
  probe_t probe_core(core_id_t core, utime_t now, utime_t last_ack,
                     ceph::timespan deadline);

  // 为同一 PG 的后续请求分配共同的暂扣批次。
  void start_hold(pg_route_t& route, time_point now);
  // 解除批次并记录耗时，未排空时重启宽限期。
  hold_end_t end_hold(const spg_t& pgid, pg_route_t& route, bool drained,
                      time_point now);

  /// forget the core connection of core, and its hints; its PGs fall back
  /// to the main connection, with a new generation
  // 清除失效核的提示，仅让实际使用该核的路由换代。
  void reset_core(core_id_t core, core_con_dropped_t& out);

  /// note that the PG's hold may end, if the route is no longer busy
  // 暂扣中的 PG 排空后只入候选集合，不在遍历请求时重发。
  void note_if_drained(const spg_t& pgid, const pg_route_t& route);

  /// forget the canceled ops matching pred; returns them
  // 按连接或时间条件批量撤销待答记录并同步 PG 计数。
  template <typename Pred>
  forgotten_t forget_unanswered_if(Pred&& pred);

  /// forget the canceled ops awaited since before now - max_hold
  // 只清理等待时长严格超过上限的取消请求。
  forgotten_t prune_unanswered(time_point now, const config_t& cfg);
};

} // namespace osdc::core_route
