// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#include "osdc/crimson_core_route/session_routes.h"

#include <algorithm>

#include "include/ceph_assert.h"

namespace osdc::core_route {

namespace {
/// the last hold id: unique in the process, so that the timer of an
/// ended hold never ends a newer one (whatever its session or Objecter)
// 各会话共用原子序号，旧定时器即使遇到重建的同名 PG 也无法误放行。
std::atomic<uint64_t> last_hold_seq{0};
/// the last route generation: unique in the process, so that an op sent
/// before its route was reset, or forgotten and created again, is never
/// taken as in flight on the new one
// 跨会话分配路由代号，使重建前的请求无法扣减新路由的在途数。
std::atomic<uint64_t> last_route_gen{0};
} // namespace

// -- events: connections

// 依据回复提示准备核连接并记录目标，保留当前发送路径直到可以切换。
hint_followed_t SessionRoutes::follow_hint(const spg_t& pgid,
                                           const osd_core_hint_t& hint,
                                           const ConnectionRef& main_con,
                                           time_point now,
                                           HostBlocks& blocks,
                                           const connect_fn_t& connect,
                                           const for_each_op_fn_t& for_each_op,
                                           const config_t& cfg)
{
  // 停用期间不缓存提示，重新启用后由新回复触发建连。
  if (!cfg.enabled) {
    // not recorded: once the routing is turned on, the next hint connects
    return hint_followed_t{.what = hint_followed_t::what_t::invalid};
  }
  // 按请求当前的实际 PG 查询已采纳的提示。
  const auto existing = pg_routes.find(pgid);
  // 同核提示直接返回，端口变化本身不会触发重连。
  if (existing != pg_routes.end() &&
      existing->second.hinted_core == hint.core) {
    // the common case
    return hint_followed_t{.what = hint_followed_t::what_t::unchanged};
  }

  // 缺少监听端口或主连接时无法定位核监听地址。
  if (hint.port == 0 || !main_con) {
    return hint_followed_t{.what = hint_followed_t::what_t::invalid};
  }
  // the core's listener: the OSD instance's address we already use (as
  // the reply came from it), on the hinted port
  // 沿用主连接的 msgr2 对端，提示只提供核号和端口。
  hint_followed_t out{.addr = main_con->get_peer_addrs().msgr2_addr()};
  // 排除空地址及主监听端口，避免把主连接纳入核连接的清理范围。
  if (out.addr.is_blank_ip() || out.addr.get_port() == hint.port) {
    // (the main connection's own port: the messenger would hand back the
    // main connection itself, or open a second one to the main listener)
    return hint_followed_t{.what = hint_followed_t::what_t::invalid};
  }
  // 保留原 OSD 实例信息，只替换监听端口。
  out.addr.set_port(hint.port);

  // 同一核即使尚在握手也复用已有记录，不重复发起连接。
  if (!core_cons.contains(hint.core)) {
    // 只有新增核才检查上限，握手中的连接也已占用配额。
    if (core_cons.size() >= cfg.max_core_cons) {
      // more cores than the OSD should have: kept on its current connection
      out.what = hint_followed_t::what_t::too_many_cores;
      return out;
    }
    // 按主机而非单个端口检查其他会话可能设置的退避。
    if (blocks.is_blocked(HostBlocks::host_of(out.addr), now)) {
      out.what = hint_followed_t::what_t::blocked;
      return out;
    }
    // Objecter 通过消息层取得连接并关联会话，握手完成另有通知。
    auto con = connect(out.addr);
    // 取不到连接时不写入提示，允许下一次回复重试。
    if (!con) {
      out.what = hint_followed_t::what_t::connect_failed;
      return out;
    }
    // 防止核连接回收时连带关闭主连接。
    if (con == main_con) {
      // (never to be marked down as a core connection)
      out.what = hint_followed_t::what_t::invalid;
      return out;
    }
    // not routed to until connected (admit_core_con())
    // 会话保留一份连接引用，供握手回调按对象查找核号。
    core_cons[hint.core] = con;
    // 开始计时并禁止选用此核，直至准入时删除该项。
    connecting[hint.core] = now;
    // 把新开连接的引用交给调用方，复用路径不会设置此字段。
    out.opened = std::move(con);
  }
  // 只有首次成功采纳提示才需要遍历整个会话。
  if (!active) {
    // the first hint followed: track the session's ops from now on. (Not
    // for hints ignored: e.g. a host blocked by a firewall would cost the
    // tracking, with nothing to route to)
    // 把现有请求补记到主连接，防止后续请求抢先切到新核。
    activate(now, for_each_op);
  }
  // (a route is created only for a hint followed)
  // 激活过程可能已为该 PG 建表，取回时须保留刚补记的计数。
  auto& route =
    existing != pg_routes.end() ? existing->second : route_for(pgid, now);
  // 采纳提示也算使用路由，重新计算闲置期限。
  route.last_used = now;
  // 返回变更前的提示，当前发送核仍由后续选路决定。
  out.what = hint_followed_t::what_t::changed;
  out.prev_core = route.hinted_core;
  // 只更新期望核，不迁移在途请求。
  route.hinted_core = hint.core;
  return out;
}

// 收到握手完成通知后允许后续请求选用该核。
std::optional<core_con_admitted_t>
SessionRoutes::admit_core_con(const ConnectionRef& con, HostBlocks& blocks)
{
  // 用连接对象区分同一核重连前后的通知。
  const auto core = core_of(con);
  // 只有成功移除待握手记录的首次通知才生效。
  if (!core || !connecting.erase(*core)) {
    // the main connection, not ours (any more), or connected already
    return std::nullopt;
  }
  core_con_admitted_t out{*core};
  // 缺少对端地址不影响准入，只是无法定位退避记录。
  if (const auto& addrs = con->get_peer_addrs(); !addrs.empty()) {
    // 有一次握手成功即可清除该主机跨会话的失败历史。
    out.unblocked = blocks.unblock(HostBlocks::host_of(addrs.front()));
  }
  return out;
}

// 复核待移除连接，撤销相关路由并返回调用方需要清理和重发的范围。
std::optional<core_con_dropped_t>
SessionRoutes::drop_core_con(const ConnectionRef& con,
                             drop_why_t why,
                             time_point now,
                             HostBlocks& blocks)
{
  // 巡检与实际断连之间可能已经换过连接，先按引用查归属。
  const auto core = core_of(con);
  // 旧对象已脱离本会话时不触碰新连接。
  if (!core) {
    // the main connection, or dropped (or replaced) already
    return std::nullopt;
  }
  // 仅建连超时和闲置回收需要重查各自的前提。
  switch (why) {
  case drop_why_t::connect_timeout:
    // 等待 Objecter 重新取锁期间若握手成功，撤销超时处置。
    if (!connecting.contains(*core)) {
      // connected since
      return std::nullopt;
    }
    break;
  case drop_why_t::unused:
    // 新增的路由依赖会使先前的闲置判断失效。
    if (is_used(*core)) {
      return std::nullopt;
    }
    break;
  // 重置和探测失败即使仍有在途请求也要断开。
  case drop_why_t::reset:
  case drop_why_t::unresponsive:
    break;
  }

  core_con_dropped_t out{*core};
  // 先摘除连接并结束相关暂扣，保留其他核的在途记账。
  reset_core(*core, out);
  // their answers will not arrive
  // 只撤销经失效核发出的取消待答项，主连接上的仍须等待。
  out.forgotten = forget_unanswered_if([&core](const unanswered_op_t& u) {
    return u.core == core;
  });
  // 仅握手超时触发主机退避，已连接后的重置不走此分支。
  if (why == drop_why_t::connect_timeout) {
    // 从实际连接取对端地址，空地址无法建立退避键。
    if (const auto& addrs = out.con->get_peer_addrs(); !addrs.empty()) {
      // 向调用方返回从现在起还须等待的时长。
      out.blocked_for = blocks.block(HostBlocks::host_of(addrs.front()), now);
    }
  }
  return out;
}

// 会话整体失效时交出全部核连接，重发和迁移由 Objecter 统一安排。
session_reset_t SessionRoutes::reset_session()
{
  session_reset_t out;
  // 交换容器让调用方持有旧引用，随后逐条解除关联并关闭。
  out.cons.swap(core_cons);
  // 旧连接的握手期限和保活探测不再有效。
  connecting.clear();
  probes.clear();
  // 趁各 PG 计数仍在，核销包括主连接在内的所有待答项。
  out.forgotten = forget_unanswered_if([](const unanswered_op_t&) {
    return true;
  });
  // what was in flight went with the connections, and the holds end. (The
  // ops keep their routes: their generations are no longer used)
  // 删除路由使旧代号和暂扣批次失效，无需逐个改写 Op。
  pg_routes.clear();
  // 一并清除候选集合和供锁外读取的提示。
  drained_holds.clear();
  drained_flag = false;
  // until the OSD (maybe another instance) hints again
  // 后续请求先走主连接，直到再次采纳提示，此时 OSD 实例可能已经改变。
  active = false;
  return out;
}

// 巡检待答项、连接和闲置路由，将网络操作留给 Objecter 执行。
timeouts_checked_t
SessionRoutes::periodic_timeouts_check(time_point now,
                                       utime_t probe_now,
                                       const std::set<core_id_t>& laggy,
                                       const config_t& cfg)
{
  timeouts_checked_t out;
  // 未激活的会话也可能有主连接上的取消请求。
  if (!unanswered.empty()) {
    // 先清理过期项，本轮判断占用和排空时即可看到更新后的计数。
    out.forgotten = prune_unanswered(now, cfg);
  }
  // 未采纳过提示时没有核连接或 PG 路由需要扫描。
  if (!active) {
    // nothing else is tracked
    return out;
  }

  // 逐核检查仍在等待握手的连接。
  for (const auto& [core, since] : connecting) {
    // 严格超过期限才列为候选，保留引用供稍后复核身份。
    if (since + cfg.connect_deadline < now) {
      out.connect_timed_out.emplace_back(core, core_cons.at(core));
    }
  }

  // the cores no longer laggy are no longer probed
  // 只保留本轮仍有滞后请求的探测，避免下次滞后沿用旧起点。
  std::erase_if(probes, [&laggy](const auto& probe) {
    return !laggy.contains(probe.first);
  });
  // 每个滞后核只检查一次，不按请求数重复探测。
  for (auto core : laggy) {
    auto c = core_cons.find(core);
    // 已移除或尚未准入的连接不参与保活判断。
    if (c == core_cons.end() || connecting.contains(core)) {
      continue;
    }
    // 读取消息层最近一次回显，按保活时钟推进探测。
    switch (probe_core(core, probe_now, c->second->get_last_keepalive_ack(),
                       cfg.probe_deadline)) {
    case probe_t::send:
      // 新探测交给 Objecter 发送，等待期间不重复排队。
      out.to_probe.push_back(c->second);
      break;
    case probe_t::dead:
      // 回显逾期时交出原连接引用，供断连路径筛选重发请求。
      out.unresponsive.emplace_back(core, c->second);
      break;
    // 尚可等待或已经收到回显时都保留连接。
    case probe_t::wait:
    case probe_t::alive:
      break;
    }
  }

  // 关闭按核路由后才主动回收无依赖的连接。
  if (!cfg.enabled) {
    // 逐核排除仍承载请求或暂扣目标的连接。
    for (const auto& [core, con] : core_cons) {
      // 调用方还会检查注册在该连接上的 watch。
      if (!is_used(core)) {
        out.unused.emplace_back(core, con);
      }
    }
  }

  // 逐个检查 PG，删除时直接使用返回的后继迭代器。
  for (auto i = pg_routes.begin(); i != pg_routes.end();) {
    auto& route = i->second;
    // 暂扣中的 PG 即使刚排空也必须保留，等待调用方放行。
    if (route.holding) {
      ++out.pgs_holding;
      // 暂扣时间不计入闲置期。
      route.last_used = now;
    // 只有不在暂扣中的忙碌 PG 才另计等待切换数。
    } else if (route.busy()) {
      // 总等待起点跨越多轮暂扣，超时放行后仍可计入。
      if (route.switch_due_since) {
        ++out.pgs_switch_pending;
      }
      // (an op may stay in flight for long: the route is idle only from
      // when it is no longer busy)
      // 长请求存续期间不断刷新最近使用时刻。
      route.last_used = now;
    // 无暂扣且两类计数均归零后才可按闲置期限淘汰。
    } else if (route.last_used + cfg.route_idle_ttl < now) {
      // e.g. the PG moved to another OSD. (Were it to come back, its first
      // op goes on the main connection, and the hint in its reply
      // switches it again)
      // 删除后再次访问将从主连接和新代号开始。
      i = pg_routes.erase(i);
      ++out.routes_pruned;
      continue;
    }
    ++i;
  }
  return out;
}

// -- events: ops

// 为一次发送尝试选择连接，必要时把请求加入 PG 的暂扣批次。
routing_t SessionRoutes::route_or_hold(const spg_t& pgid,
                                       op_route_t& op,
                                       time_point now,
                                       const config_t& cfg)
{
  // a previous send (or hold) of op is void
  // 用旧记录中的 PG 撤账，避免重发或映射改变后重复占用在途数。
  retire_op(op);
  routing_t out;
  // 未激活时默认走主连接，不为普通请求建立 PG 表项。
  if (!active) {
    // on the main connection, untracked (see SessionRoutes). Only noted as
    // sent, in case it is canceled (see retire_canceled_op())
    // 留下实际 PG 和零代号，便于随后取消时登记待答项。
    op.pgid = pgid;
    return out;
  }
  // 获取本次映射对应的路由，首次访问从主连接起步。
  auto& route = route_for(pgid, now);
  // 仅当宽限期大于零且已届满、PG 仍忙且仍需换路时，才考虑开始暂扣。
  if (!route.holding && route.switch_pending_since && route.busy() &&
      desired_core(route, cfg.enabled) != route.core &&
      cfg.grace > ceph::timespan::zero() &&
      *route.switch_pending_since + cfg.grace <= now) {
    // due to switch for the grace period, but still busy: hold its new
    // ops, so that it drains. Unless only canceled ops kept it busy, whose
    // answers might never arrive
    // 先检查是否只剩已经过期的取消请求阻碍切换。
    if (route.unanswered > 0) {
      // 清理会扫描整个会话，其他 PG 也可能因此排空。
      out.forgotten = prune_unanswered(now, cfg);
    }
    // 清理后仍忙才阻止新请求继续进入旧连接。
    if (route.busy()) {
      // 为这一轮请求分配共用批次号。
      start_hold(route, now);
      // 仅首个请求通知 Objecter 安排到期回调。
      out.hold_started = true;
    }
  }
  // 已有暂扣时后续请求直接加入，避免不断延长排空时间。
  if (route.holding) {
    // 请求只记 PG 和批次，不占用任何连接的在途数。
    op.pgid = pgid;
    op.hold_seq = route.hold_seq;
    // 返回暂扣结果让 _send_op 在构造消息前退出。
    out.what = routing_t::what_t::held;
    out.hold_seq = route.hold_seq;
    return out;
  }
  // 未暂扣的请求在此确定实际路径并记入在途数。
  route_op(pgid, route, op, now, cfg, out);
  return out;
}

// 在计入新请求之前检查旧路径是否排空，并保存本次发送依据。
void SessionRoutes::route_op(const spg_t& pgid,
                             pg_route_t& route,
                             op_route_t& op,
                             time_point now,
                             const config_t& cfg,
                             routing_t& out)
{
  // 每次放行请求都刷新路由的闲置起点。
  route.last_used = now;
  // 按当前开关和握手结果重算目标，不能直接采用提示核。
  out.desired = desired_core(route, cfg.enabled);
  // 期望路径已与当前一致时取消之前的切换等待。
  if (out.desired == route.core) {
    route.end_switch_wait();
  } else {
    // 仅需换路时才在发送路径上主动清理逾期待答项。
    if (route.unanswered > 0) {
      // the answers of canceled ops might never arrive
      // 过期的取消记录不再阻止本次切换。
      auto forgotten = prune_unanswered(now, cfg);
      // 合并本次清理结果，保留进入选路前已清理的记录。
      out.forgotten.insert(out.forgotten.end(),
                           forgotten.begin(), forgotten.end());
    }
    // 在途和取消待答均为零时，下一笔请求才能先走新路径。
    if (!route.busy()) {
      // 空目标表示退回主连接，也遵守相同的排空条件。
      route.core = out.desired;
      // 经历过延迟才报告耗时和轮数，立即切换无需计时。
      if (route.switch_due_since) {
        // the switch was delayed
        // 用首次等待时刻计算总延迟，包含中间所有暂扣时间。
        out.switch_delay = now - *route.switch_due_since;
        out.switch_holds = route.switch_holds;
      }
      // 先保存统计结果，再清空本次等待状态。
      route.end_switch_wait();
      out.what = routing_t::what_t::switched;
    } else {
      // to switch once the PG's ops drain
      // 仍忙时本次请求继续走旧连接，pending 不表示暂扣。
      out.what = routing_t::what_t::pending;
      // 首次发现阻塞才启动宽限期，后续流量不能推迟截止时刻。
      if (!route.switch_pending_since) {
        route.switch_pending_since = now;
        // 通知调用方本轮等待刚开始。
        out.pending_started = true;
      }
      // 保留跨轮起点，暂扣超时只重启宽限期。
      if (!route.switch_due_since) {
        route.switch_due_since = route.switch_pending_since;
      }
      // 已知路由仍忙，在途为零说明只剩取消请求待答。
      if (route.in_flight == 0) {
        // but for canceled ops not answered yet, the PG would switch
        out.pending_unanswered = true;
        // 同一次切换多次遇到此状态也只报告一次首次延迟。
        if (!route.delayed_by_unanswered) {
          route.delayed_by_unanswered = true;
          out.first_delayed_by_unanswered = true;
        }
      }
    }
  }

  // 选路完成即开始记账，此时 Objecter 尚未把消息交给连接。
  ++route.in_flight;
  // 固定本次实际 PG、路径和代号，供以后重发或移出时核销。
  op.pgid = pgid;
  op.core = route.core;
  op.gen = route.gen;
  // 清掉暂扣标识，使这笔请求可按在途项识别。
  op.hold_seq = 0;
  // 返回实际使用的核，可能与期望核不同。
  out.core = route.core;
  // 仅核路径提供连接引用，主路径由 Objecter 取会话主连接。
  if (route.core) {
    out.con = core_cons.at(*route.core);
  }
}

// 撤销请求上一次的路由记录，必要时标记刚排空的暂扣批次。
void SessionRoutes::retire_op(op_route_t& op)
{
  // 仅当前代在途请求可以减计数，旧代和暂扣请求直接清记录。
  if (is_in_flight(op)) {
    // 使用发送时保存的 PG，避免映射重算后扣错路由。
    const auto pgid = *op.pgid;
    auto& route = pg_routes.at(pgid);
    // 每笔有效在途记录都应对应一个尚未核销的名额。
    ceph_assert(route.in_flight > 0);
    --route.in_flight;
    // 最后一笔退出可能使整批请求具备放行条件。
    note_if_drained(pgid, route);
  }
  // 清空后再次撤销不会重复扣减，也不再匹配原暂扣批次。
  op = op_route_t{};
}

// 本地取消后保留可能仍在 OSD 执行的请求，避免换连接后被新请求越过。
std::optional<unanswered_op_t>
SessionRoutes::retire_canceled_op(ceph_tid_t tid,
                                  op_route_t& op,
                                  time_point now)
{
  std::optional<unanswered_op_t> awaited;
  // 仅当前代在途项需要从在途计数转入待答计数。
  if (is_in_flight(op)) {
    // (noted before the op is retired: its PG stays busy)
    // 保存取消时刻和原连接，以便超时或断连时定向清理。
    const unanswered_op_t u{*op.pgid, op.core, now};
    // 按事务号去重，先增加待答数再撤销在途数，避免短暂误判排空。
    if (unanswered.emplace(tid, u).second) {
      ++pg_routes.at(u.pgid).unanswered;
      // 返回新登记的记录供调用方统计。
      awaited = u;
    }
  // 未激活时发出的请求也可能在首次采纳提示后阻挡换路。
  } else if (is_sent_untracked(op)) {
    // sent while the session was inactive: no route accounts for it yet
    // (see activate()). Its answer is awaited all the same: were the
    // session to activate, a new op of its PG on a core connection could
    // overtake it
    // 此时只能走主连接，等激活时再补记 PG 计数。
    const unanswered_op_t u{*op.pgid, std::nullopt, now};
    // 仅首次登记保留原始等待起点。
    if (unanswered.emplace(tid, u).second) {
      awaited = u;
    }
  }
  // 暂扣未发的请求只撤销批次关联，无需等待 OSD 回复。
  retire_op(op);
  return awaited;
}

// 对会话请求表中已找不到的事务号，尝试核销一次取消待答记录。
std::optional<spg_t> SessionRoutes::canceled_op_answered(ceph_tid_t tid)
{
  auto op = unanswered.find(tid);
  // 无关、重复或已过期的回复不改变任何 PG 计数。
  if (op == unanswered.end()) {
    return std::nullopt;
  }
  // 先取出原 PG 再删除事务号，后续重复回复不会再次命中。
  const auto pgid = op->second.pgid;
  unanswered.erase(op);
  // 只有激活后待答表才同时反映在 PG 计数中。
  if (active) {
    auto& route = pg_routes.at(pgid);
    // 表中每笔待答项应有对应计数，核销后检查是否可放行。
    ceph_assert(route.unanswered > 0);
    --route.unanswered;
    // 只标记候选，回复处理结束后由 Objecter 重新取锁放行。
    note_if_drained(pgid, route);
  }
  // 返回原 PG 供调用方识别迟到回复，不再次完成已取消的请求。
  return pgid;
}

// -- events: holds

// 在允许发送的调用点复查排空候选，返回本次真正解除的批次。
std::vector<hold_end_t> SessionRoutes::release_drained_holds(time_point now)
{
  std::vector<hold_end_t> ended;
  // 没有候选时省去集合搬移和路由查询。
  if (!drained_flag) {
    return ended;
  }
  // 取走本轮候选并同步清空集合与原子提示。
  auto candidates = std::move(drained_holds);
  drained_holds.clear();
  drained_flag = false;
  // 同一 PG 即使多次被标记，本轮也只检查一次。
  for (const auto& pgid : candidates) {
    // 候选登记后路由可能已重置，查找时不创建新表项。
    auto route = pg_routes.find(pgid);
    // (a hold may have ended since, or another one started)
    // 只按当前批次和当前忙闲状态决定是否放行。
    if (route != pg_routes.end() && route->second.holding &&
        !route->second.busy()) {
      // 记录正常排空结果，调用方再按批次筛选请求。
      ended.push_back(end_hold(pgid, route->second, true, now));
    }
  }
  return ended;
}

// 处理暂扣定时器，允许已提前放行的旧回调安全返回。
std::optional<hold_end_t> SessionRoutes::expire_hold(const spg_t& pgid,
                                                     uint64_t hold_seq,
                                                     time_point now,
                                                     const config_t& cfg)
{
  // 按 PG 查找现存路由，不为迟到回调重建状态。
  auto i = pg_routes.find(pgid);
  // 路由消失、暂扣结束或批次已换时都忽略本次回调。
  if (i == pg_routes.end() || !i->second.holding ||
      i->second.hold_seq != hold_seq) {
    // the hold ended already
    return std::nullopt;
  }
  auto& route = i->second;
  forgotten_t forgotten;
  // 有取消待答项时先清理过期记录，再判断是否排空。
  if (route.unanswered > 0) {
    forgotten = prune_unanswered(now, cfg);
  }
  // 到期必定解除本批暂扣，是否已排空影响下一轮宽限期。
  auto ended = end_hold(pgid, route, !route.busy(), now);
  // 把本次放弃等待的事务一并交回调用方。
  ended.forgotten = std::move(forgotten);
  return ended;
}

// -- accessors

// 查询现存 PG 路由，缺失时返回空指针并保持表不变。
const pg_route_t* SessionRoutes::route_of(const spg_t& pgid) const
{
  auto route = pg_routes.find(pgid);
  return route == pg_routes.end() ? nullptr : &route->second;
}

ConnectionRef SessionRoutes::core_con(core_id_t core) const
{
  auto con = core_cons.find(core);
  return con == core_cons.end() ? nullptr : con->second;
}

// 按连接对象反查核号，供会话校验回复来源和连接事件。
std::optional<core_id_t> SessionRoutes::core_of(const ConnectionRef& con) const
{
  // 只遍历该会话的核连接，主连接由会话单独识别。
  for (const auto& [core, core_con] : core_cons) {
    // 比较引用指向的对象，避免同地址的新连接接收旧事件。
    if (core_con == con) {
      return core;
    }
  }
  // 未找到时调用方不能按核连接处理。
  return std::nullopt;
}

// 判断该请求是否仍计入当前 PG 的在途数。
bool SessionRoutes::is_in_flight(const op_route_t& op) const
{
  // 未选路或暂扣未发的请求没有在途名额。
  if (!op.pgid || op.hold_seq) {
    return false;
  }
  // 按旧记录定位路由，重建后的同名 PG 还须比较代号。
  const auto route = route_of(*op.pgid);
  // 路由消失或换代后，旧记录不再参与撤账。
  return route && route->gen == op.gen;
}

// 区分未激活时走主连接的请求和从未选路的请求。
bool SessionRoutes::is_sent_untracked(const op_route_t& op) const
{
  // 须同时有发送 PG、无暂扣批次且代号为零，激活后改按路由核算。
  return !active && op.pgid && !op.hold_seq && op.gen == 0;
}

// 判断请求所属的暂扣批次是否仍有效。
bool SessionRoutes::is_held(const op_route_t& op) const
{
  // 缺少 PG 或批次号时无需等待放行。
  if (!op.pgid || !op.hold_seq) {
    return false;
  }
  // 回查当前路由，不能仅凭请求上残留的批次号判断。
  const auto route = route_of(*op.pgid);
  // 只有同一批次仍在暂扣时才继续阻止发送。
  return route && route->holding && route->hold_seq == op.hold_seq;
}

// -- the rest

// 获取实际 PG 的路由，新建时分配独立于映射版本的代号。
pg_route_t& SessionRoutes::route_for(const spg_t& pgid, time_point now)
{
  // 重用已有表项，保留其当前路径、计数和暂扣状态。
  auto [i, added] = pg_routes.try_emplace(pgid);
  // 只有新建路由才初始化代号和闲置起点。
  if (added) {
    // 即使同名 PG 曾被淘汰，旧请求也不会匹配新代号。
    i->second.gen = ++last_route_gen;
    i->second.last_used = now;
  }
  return i->second;
}

// 首次接受提示时补齐会话中原先未按 PG 跟踪的请求。
void SessionRoutes::activate(time_point now,
                             const for_each_op_fn_t& for_each_op)
{
  // 同一激活期只能补记一次，避免待答数翻倍。
  ceph_assert(!active);
  active = true;
  // the canceled ops sent while inactive, still awaited
  // 先恢复取消请求的顺序约束，这些事务已不在普通请求表中。
  for (const auto& [tid, u] : unanswered) {
    // 每个事务只增加所属 PG 的待答数。
    ++route_for(u.pgid, now).unanswered;
  }
  // 未提供枚举回调时仅恢复待答项。
  if (!for_each_op) {
    return;
  }
  // Some may not have been sent yet: their next route_or_hold() retires
  // them first. Until then, they keep their PGs busy: an op left unsent
  // for long (e.g. paused, or its PG backed off) delays its PG's switch,
  // possibly through holds expiring, until it is sent
  // 遍历会话全部普通请求，暂停或受退避限制的请求也暂按在途处理。
  for_each_op([this, now](const spg_t& pgid, op_route_t& op) {
    // 已经属于当前代的记录无需重复计入。
    if (is_in_flight(op)) {
      // visited already
      return;
    }
    // 按访问者提供的实际 PG 归组，为旧请求建立主连接记录。
    auto& route = route_for(pgid, now);
    // 下次发送会先撤销该名额，避免补记与实际发送重复计数。
    ++route.in_flight;
    op = op_route_t{.pgid = pgid, .core = std::nullopt, .gen = route.gen};
  });
}

// 根据当前配置和准入状态求出期望路径，不在此改变实际连接。
std::optional<core_id_t> SessionRoutes::desired_core(const pg_route_t& route,
                                                     bool enabled) const
{
  // 提示核必须仍在连接表中且已移出握手等待表。
  if (enabled && route.hinted_core &&
      core_cons.contains(*route.hinted_core) &&
      !connecting.contains(*route.hinted_core)) {
    return route.hinted_core;
  }
  // 关闭功能、缺少提示或握手未完成时都以主连接为目标。
  return std::nullopt;
}

// 回收前检查核连接是否仍被路由或取消请求引用。
bool SessionRoutes::is_used(core_id_t core) const
{
  // 遍历本会话所有 PG，即使当前没有在途请求也要检查路径。
  for (const auto& [pgid, route] : pg_routes) {
    // 保留当前连接及暂扣期间拟切入的核，未暂扣时仅有提示不足以保留目标连接。
    if (route.core == core || (route.holding && route.hinted_core == core)) {
      return true;
    }
  }
  // 另查已退出普通请求表但仍等待回复的事务。
  for (const auto& [tid, u] : unanswered) {
    // 取消前经该核发送的请求仍依赖原连接接收回复。
    if (u.core == core) {
      return true;
    }
  }
  // 路由层已无依赖，调用方另行处理 watch 注册。
  return false;
}

// 为滞后核维护一次保活探测，区分连接无响应和请求执行缓慢。
SessionRoutes::probe_t SessionRoutes::probe_core(core_id_t core,
                                                 utime_t now,
                                                 utime_t last_ack,
                                                 ceph::timespan deadline)
{
  // 重复巡检保留最初时间戳，避免每次检查都推迟超时。
  auto [probe, added] = probes.try_emplace(core, now);
  // 仅新建记录时要求调用方发送保活。
  if (added) {
    return probe_t::send;
  }
  // 用原探测起点核对回显及等待时长。
  const auto sent = probe->second;
  // 先判断回显，即使巡检已晚于期限也优先承认有效应答。
  if (last_ack >= sent) {
    // (the answer echoes the time the keepalive was sent)
    // 本轮结束，下次仍滞后时可重新发起探测。
    probes.erase(probe);
    return probe_t::alive;
  }
  // 将时长换成浮点秒与 utime_t 差值比较，达到期限即超时。
  if (static_cast<double>(now - sent) >=
      std::chrono::duration<double>(deadline).count()) {
    // 删除本轮探测，连接的实际移除留给调用方。
    probes.erase(probe);
    return probe_t::dead;
  }
  // 尚未到期时保留原起点继续等待。
  return probe_t::wait;
}

// 开始一轮暂扣，让旧路径上的请求有机会排空。
void SessionRoutes::start_hold(pg_route_t& route, time_point now)
{
  // 同一 PG 同时只能有一个有效批次。
  ceph_assert(!route.holding);
  // 开启暂扣并记录本轮计时起点。
  route.holding = true;
  route.hold_since = now;
  // 分配进程内唯一批次号，隔离此前未取消的定时器。
  route.hold_seq = ++last_hold_seq;
  // 跨轮累计本次切换付出的暂扣次数。
  ++route.switch_holds;
}

// 结束本轮暂扣并返回批次信息，实际发送时才重新决定路径。
hold_end_t SessionRoutes::end_hold(const spg_t& pgid,
                                   pg_route_t& route,
                                   bool drained,
                                   time_point now)
{
  // 只有仍在暂扣的路由才能结算本轮等待。
  ceph_assert(route.holding);
  // 先撤销暂扣状态，使后续选路不再加入旧批次。
  route.holding = false;
  // 保留原批次号和实际等待时长，供调用方筛选和统计。
  hold_end_t ended{pgid, route.hold_seq, now - route.hold_since, drained};
  // 到期仍忙时先让请求沿原连接继续发送。
  if (!drained) {
    // the held ops go on the current connection. Wait for the grace
    // period again before holding again.
    // 重新给予完整宽限期，保留首次等待起点以统计总延迟。
    route.switch_pending_since = now;
  }
  return ended;
}

// 摘除单个核连接，分别处理提示指向它和实际经它发送的 PG。
void SessionRoutes::reset_core(core_id_t core, core_con_dropped_t& out)
{
  // 调用方已核对连接身份，此处应仍能按核号找到引用。
  auto con = core_cons.find(core);
  ceph_assert(con != core_cons.end());
  // 把引用移交给调用方执行断连，再从可选连接表移除。
  out.con = std::move(con->second);
  core_cons.erase(con);
  // 清除旧握手和探测时间，避免影响同核重连。
  connecting.erase(core);
  probes.erase(core);

  // 一个核可能服务多个 PG，需要检查全部路由。
  for (auto& [pgid, route] : pg_routes) {
    // 当前路径和提示目标都无关的 PG 保持原状态。
    if (route.hinted_core != core && route.core != core) {
      continue;
    }
    // a new start for the route
    // 目标或当前路径失效后，原切换等待不再适用。
    route.end_switch_wait();
    // 即使只丢失提示核也要解除正在等待切换的批次。
    if (route.holding) {
      route.holding = false;
      // 返回批次号，供 Objecter 将暂扣请求与重发请求按事务号排序。
      out.released_holds.emplace_back(pgid, route.hold_seq);
    }
    // 只清除指向失效核的提示，让下次同核提示可重新建连。
    if (route.hinted_core == core) {
      route.hinted_core.reset();
    }
    // 仅实际使用该核的 PG 才丢失原在途记账。
    if (route.core == core) {
      // all of its ops in flight were sent on that connection
      // 先恢复主连接路径，其他仍有效的提示可在下次选路时生效。
      route.core.reset();
      // 旧在途数整体作废，取消待答项由外层按核另行核销。
      route.in_flight = 0;
      // 换代防止重发前撤销旧记录时误减新计数。
      route.gen = ++last_route_gen;
      // 记录实际回退的 PG，区别于仅撤销提示的 PG。
      out.rerouted.insert(pgid);
    }
  }
}

// 在撤账处登记可放行的 PG，避免遍历会话请求时直接触发发送。
void SessionRoutes::note_if_drained(const spg_t& pgid,
                                    const pg_route_t& route)
{
  // 必须在暂扣中且在途与待答两项都已清零。
  if (route.holding && !route.busy()) {
    // 集合按 PG 去重，放行时仍需复查当前状态。
    drained_holds.insert(pgid);
    // 插入后发布原子提示，让回复路径决定是否重新取锁。
    drained_flag = true;
  }
}

// 按给定条件批量停止等待取消请求，并同步维护已激活路由的计数。
template <typename Pred>
forgotten_t SessionRoutes::forget_unanswered_if(Pred&& pred)
{
  forgotten_t forgotten;
  // 遍历整个会话的待答表，允许一次清理影响多个 PG。
  for (auto op = unanswered.begin(); op != unanswered.end();) {
    // 未满足连接或时间条件的记录继续等待。
    if (!pred(op->second)) {
      ++op;
      continue;
    }
    // 删除前保存事务号与 PG，供调用方追踪清理结果。
    const auto pgid = op->second.pgid;
    forgotten.emplace_back(op->first, pgid);
    // 从删除操作返回的后继继续，避免跳过相邻命中项。
    op = unanswered.erase(op);
    // 未激活时没有对应的 PG 计数可减。
    if (active) {
      auto& route = pg_routes.at(pgid);
      // 每条删除记录只核销一次，不能让无符号计数下溢。
      ceph_assert(route.unanswered > 0);
      --route.unanswered;
      // 最后一条阻塞项消失时登记待放行的 PG。
      note_if_drained(pgid, route);
    }
  }
  return forgotten;
}

// 对可能永远收不到回复的取消请求设置等待上限。
forgotten_t SessionRoutes::prune_unanswered(time_point now,
                                            const config_t& cfg)
{
  // the OSD may have dropped them (e.g. at an interval change): their
  // answers would never arrive
  // 按取消时间统一筛选，与请求本身的发送时间无关。
  return forget_unanswered_if([now, &cfg](const unanswered_op_t& u) {
    // 恰好达到上限仍保留，超过后才停止等待。
    return u.since + cfg.max_hold < now;
  });
}

// -- HostBlocks

// 把核监听地址归并为多个会话可以共用的主机键。
entity_addr_t HostBlocks::host_of(const entity_addr_t& addr)
{
  // 修改副本，避免破坏实际用于连接的对端地址。
  auto host = addr;
  // 去掉端口和实例标识，让同主机不同核共用退避期限。
  host.set_port(0);
  host.set_nonce(0);
  return host;
}

// 查询当前时刻是否应跳过这台主机的新建连尝试。
bool HostBlocks::is_blocked(const entity_addr_t& host, time_point now) const
{
  // 原子标志表明表为空时无需竞争跨会话互斥量。
  if (!any) {
    // the common case
    return false;
  }
  // 与超时写入和握手解封共用锁，查找和读取期限期间表项不会失效。
  std::lock_guard l{lock};
  auto i = blocks.find(host);
  // 到期即允许重试，保留条目供再次失败时递增时长。
  return i != blocks.end() && now < i->second.until;
}

// 握手超时后按主机更新退避，合并同一时段内的多次失败。
ceph::timespan HostBlocks::block(const entity_addr_t& host, time_point now)
{
  // 锁住查表和期限更新，避免多个会话同时把同一次故障计为多轮。
  std::lock_guard l{lock};
  // 首次失败从初始时长开始，已有记录保留上轮退避值。
  auto [i, added] = blocks.try_emplace(host, block_t{now, initial_backoff});
  auto& b = i->second;
  // 仅首次失败或前一轮已到期才设置新期限。
  if (added || now >= b.until) {
    // 已有记录到期后再次失败才加倍。
    if (!added) {
      // failing again after its previous block ended: back off further
      // 退避时长受一小时上限约束。
      b.backoff = std::min(b.backoff * 2, max_backoff);
    }
    // 新一轮从本次失败时刻起算。
    b.until = now + b.backoff;
  }
  // (else blocked already: e.g. other connections to the host, opened
  // before the block, timing out too. The block stands as it is)
  // 写入记录后通知其他会话查询共享表。
  any = true;
  // 同轮重复失败只返回剩余时间，不延长截止时刻。
  return b.until - now;
}

// 核连接成功握手后撤销整台主机的退避及递增历史。
bool HostBlocks::unblock(const entity_addr_t& host)
{
  // 共享表为空时没有可撤销的记录。
  if (!any) {
    return false;
  }
  // 删除和更新空表标志在同一把锁内完成，避免覆盖并发新增状态。
  std::lock_guard l{lock};
  // 已过期但仍保存递增历史的条目也会被删除。
  const bool erased = blocks.erase(host) > 0;
  // 其他主机仍有记录时继续启用查表路径。
  any = !blocks.empty();
  // 仅实际移除了记录才向准入路径报告解封。
  return erased;
}

} // namespace osdc::core_route
