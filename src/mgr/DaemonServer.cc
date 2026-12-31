// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "DaemonServer.h"
#include "DaemonState.h"
#include "Mgr.h"
#include "MgrSession.h"

#include "include/stringify.h"
#include "include/str_list.h"
#include "include/variant_print.h"
#include "auth/RotatingKeyRing.h"
#include "json_spirit/json_spirit_writer.h"

#include "mgr/mgr_commands.h"
#include "mgr/DaemonHealthMetricCollector.h"
#include "mgr/OSDPerfMetricCollector.h"
#include "mgr/MDSPerfMetricCollector.h"
#include "mgr/MgrOpRequest.h"
#include "mon/MonClient.h"
#include "mon/MonCommand.h"
#include "msg/Messenger.h"

#include "messages/MMgrOpen.h"
#include "messages/MMgrUpdate.h"
#include "messages/MMgrClose.h"
#include "messages/MMgrConfigure.h"
#include "messages/MMonMgrReport.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MMgrCommand.h"
#include "messages/MMgrCommandReply.h"
#include "messages/MMgrReport.h"
#include "messages/MPGStats.h"
#include "messages/MOSDScrub2.h"
#include "messages/MOSDForceRecovery.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/pick_address.h"
#include "common/TextTable.h"
#include "crush/CrushWrapper.h"

#include <boost/algorithm/string.hpp>

#include <iomanip>

#include <list>
#include <map>
#include <string>
#include <vector>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr.server " << __func__ << " "

using namespace TOPNSPC::common;
using namespace std::literals;

using std::list;
using std::ostream;
using std::ostringstream;
using std::string;
using std::stringstream;
using std::vector;
using std::unique_ptr;

namespace {
  template <typename Map>
  bool map_compare(Map const &lhs, Map const &rhs) {
    return lhs.size() == rhs.size()
      && std::equal(lhs.begin(), lhs.end(), rhs.begin(),
                    [] (auto a, auto b) { return a.first == b.first && a.second == b.second; });
  }
}

// 由活跃 Mgr 注入共享状态和模块注册表，监听端点留到 init 再创建。
DaemonServer::DaemonServer(MonClient *monc_,
                           Finisher &finisher_,
			   DaemonStateIndex &daemon_state_,
			   ClusterState &cluster_state_,
			   PyModuleRegistry &py_modules_,
			   LogChannelRef clog_,
			   LogChannelRef audit_clog_)
    : Dispatcher(g_ceph_context),
      // 各类对端分别限制在途字节和消息数，避免大量小消息绕过字节限制。
      client_byte_throttler(new Throttle(g_ceph_context, "mgr_client_bytes",
					 g_conf().get_val<Option::size_t>("mgr_client_bytes"))),
      client_msg_throttler(new Throttle(g_ceph_context, "mgr_client_messages",
					g_conf().get_val<uint64_t>("mgr_client_messages"))),
      osd_byte_throttler(new Throttle(g_ceph_context, "mgr_osd_bytes",
				      g_conf().get_val<Option::size_t>("mgr_osd_bytes"))),
      osd_msg_throttler(new Throttle(g_ceph_context, "mgr_osd_messages",
				     g_conf().get_val<uint64_t>("mgr_osd_messages"))),
      mds_byte_throttler(new Throttle(g_ceph_context, "mgr_mds_bytes",
				      g_conf().get_val<Option::size_t>("mgr_mds_bytes"))),
      mds_msg_throttler(new Throttle(g_ceph_context, "mgr_mds_messages",
				     g_conf().get_val<uint64_t>("mgr_mds_messages"))),
      mon_byte_throttler(new Throttle(g_ceph_context, "mgr_mon_bytes",
				      g_conf().get_val<Option::size_t>("mgr_mon_bytes"))),
      mon_msg_throttler(new Throttle(g_ceph_context, "mgr_mon_messages",
				     g_conf().get_val<uint64_t>("mgr_mon_messages"))),
      // 服务端 Messenger 独立创建，向 MON 发命令仍借用 Mgr 的客户端。
      msgr(nullptr),
      monc(monc_),
      finisher(finisher_),
      daemon_state(daemon_state_),
      cluster_state(cluster_state_),
      py_modules(py_modules_),
      clog(clog_),
      audit_clog(audit_clog_),
      asok_hook(nullptr),
      // 首轮 PG 统计尚未收齐，定时器用服务端锁串行执行回调。
      pgmap_ready(false),
      timer(g_ceph_context, lock),
      tick_event(nullptr),
      // 收集器通过各自的监听器通知查询变化，回调再按对端类型下发。
      osd_perf_metric_collector_listener(this),
      osd_perf_metric_collector(osd_perf_metric_collector_listener),
      mds_perf_metric_collector_listener(this),
      mds_perf_metric_collector(mds_perf_metric_collector_listener),
      op_tracker(g_ceph_context, g_ceph_context->_conf->mgr_enable_op_tracker,
                                 g_ceph_context->_conf->mgr_num_op_tracker_shard),
      // 以启动时的上报间隔作为队列恢复后可回落的基准秒数。
      stats_autotuner(std::make_unique<StatsAutotuner>(
        g_conf().get_val<int64_t>("mgr_stats_period")))
{
  // 从构造阶段开始接收统计间隔和阈值变更。
  g_conf().add_observer(this);
  /* define op size and time for mgr daemon */
  op_tracker.set_complaint_and_threshold(cct->_conf->mgr_op_complaint_time,
                                         cct->_conf->mgr_op_log_threshold);
  op_tracker.set_history_size_and_duration(cct->_conf->mgr_op_history_size,
                                           cct->_conf->mgr_op_history_duration);
  op_tracker.set_history_slow_op_size_and_threshold(cct->_conf->mgr_op_history_slow_op_size,
                                                    cct->_conf->mgr_op_history_slow_op_threshold);
}

class DaemonServerHook : public AdminSocketHook {
  DaemonServer *daemon_server;
public:
  explicit DaemonServerHook(DaemonServer *o) : daemon_server(o) {}
  int call(std::string_view admin_command,
           const cmdmap_t& cmdmap,
           const bufferlist&,
           Formatter *f,
           std::ostream& errss,
           bufferlist& out) override {
    stringstream outss;
    int r = 0;
    try {
      r = daemon_server->asok_command(admin_command, cmdmap, f, outss);
      out.append(outss);
    } catch (const TOPNSPC::common::bad_cmd_get& e) {
      errss << e.what();
      r = -EINVAL;
    }
    return r;
  }
};

// Mgr 显式关闭时先排空并停止自己的 Finisher，析构也会调用此入口。
void DaemonServer::shutdown()
{
  bool expected = false;
  // 原子交换失败即返回，重复调用者不会等待首个调用者完成。
  if (!shutting_down.compare_exchange_strong(expected, true)) {
    return;
  }

  op_tracker.on_shutdown();

  {
    // 与定时回调共用锁，停止后不再由 tick 发起报告或安排下一轮。
    std::lock_guard l(lock);
    // 定时器退出后才继续拆除消息端点，避免下一轮调节再使用它。
    timer.shutdown();
  }

  if (asok_hook) {
    AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
    admin_socket->unregister_commands(asok_hook);
    delete asok_hook;
    asok_hook = nullptr;
  }

  // 初始化可能只完成了 Messenger 创建，按实际持有的资源收尾。
  if (msgr) {
    // 先停止收发，再在服务端锁外等待分发线程退出，避免阻塞仍要取锁的处理器。
    msgr->shutdown();
    msgr->wait();
    delete msgr;
    msgr = nullptr;
  }

  // 解除借用方保存的认证回调，防止后续握手引用已销毁的服务端。
  monc->set_handle_authentication_dispatcher(nullptr);

  // 撤销构造时登记的配置观察者。
  g_conf().remove_observer(this);
}

// 即使上层已显式关闭，析构也可安全复用一次性关闭入口。
DaemonServer::~DaemonServer() {
  shutdown();
}

// Mgr 等到 last_failure_osd_epoch 所指的 OSDMap 后启动监听，此时尚未启动活跃模块。
int DaemonServer::init(uint64_t gid, entity_addrvec_t client_addrs)
{
  // Initialize Messenger
  // 公网未单独指定传输实现时沿用通用配置。
  std::string public_msgr_type = g_conf()->ms_public_type.empty() ?
    g_conf().get_val<std::string>("ms_type") : g_conf()->ms_public_type;
  // 为当前实例生成独立随机标识，实体编号仍取自 MON 分配的 gid。
  msgr = Messenger::create(g_ceph_context, public_msgr_type,
			   entity_name_t::MGR(gid),
			   "mgr",
			   Messenger::get_random_nonce());
  // 分发队列的总字节预算独立于各类对端的限流器。
  msgr->set_dispatch_throttle_size(
      g_conf().get_val<Option::size_t>("mgr_dispatch_throttle_bytes"));
  // 未单列的对端使用无状态服务策略。
  msgr->set_default_policy(Messenger::Policy::stateless_server(0));
  // throttle policy
  // OSD 连接须支持 Luminous 服务端特性。
  msgr->set_policy(entity_name_t::TYPE_OSD,
                   Messenger::Policy::stateless_server(
                     CEPH_FEATURE_SERVER_LUMINOUS));
  // 对 MON 使用允许丢失连接状态的客户端策略，并要求两项协议特性。
  msgr->set_policy(entity_name_t::TYPE_MON,
                   Messenger::Policy::lossy_client(CEPH_FEATURE_UID |
                                                   CEPH_FEATURE_PGID64));
  // MDS 与 OSD 使用相同的最低特性要求。
  msgr->set_policy(entity_name_t::TYPE_MDS,
                   Messenger::Policy::stateless_server(
                     CEPH_FEATURE_SERVER_LUMINOUS));

  // 出站认证沿用 MonClient 持有的身份。
  msgr->set_auth_client(monc);

  // throttle clients
  // 将客户端的消息数和字节预算绑定到同一对端策略。
  msgr->set_policy_throttlers(entity_name_t::TYPE_CLIENT,
			      client_byte_throttler.get(),
			      client_msg_throttler.get());

  // servers
  // OSD 的统计流量单独计费。
  msgr->set_policy_throttlers(entity_name_t::TYPE_OSD,
			      osd_byte_throttler.get(),
			      osd_msg_throttler.get());
  // MDS 报告不占用 OSD 的接收额度。
  msgr->set_policy_throttlers(entity_name_t::TYPE_MDS,
			      mds_byte_throttler.get(),
			      mds_msg_throttler.get());
  // 为 MON 流量保留独立的两类限额。
  msgr->set_policy_throttlers(entity_name_t::TYPE_MON,
			      mon_byte_throttler.get(),
			      mon_msg_throttler.get());

  entity_addrvec_t addrs;
  // 从公网配置选取监听地址，选址失败时直接把错误传给 Mgr。
  int r = pick_addresses(cct, CEPH_PICK_ADDRESS_PUBLIC, &addrs);
  if (r < 0) {
    return r;
  }
  dout(20) << __func__ << " will bind to " << addrs << dendl;
  // 绑定失败也返回负值，Mgr 初始化路径会退出进程。
  r = msgr->bindv(addrs);
  if (r < 0) {
    derr << "unable to bind mgr to " << addrs << dendl;
    return r;
  }

  // 用客户端已知地址补全监听地址中尚未确定的部分。
  msgr->set_myname(entity_name_t::MGR(gid));
  msgr->set_addr_unknowns(client_addrs);

  // 启动传输并把本对象接入消息分发链尾部。
  msgr->start();
  msgr->add_dispatcher_tail(this);

  // 入站认证由 MonClient 执行，再回调本对象建立连接会话。
  msgr->set_auth_server(monc);
  monc->set_handle_authentication_dispatcher(this);

  // 首轮 PG 报告的等待时间从服务启动算起。
  started_at = ceph_clock_now();

  // 在同一锁内启动定时器并安装首个事件，避免与重排事件交错。
  std::lock_guard l(lock);
  timer.init();

  // 按秒安排首轮调节，后续由 tick 自行安排下一轮。
  schedule_tick_locked(
    g_conf().get_val<std::chrono::seconds>("mgr_tick_period").count());

  op_tracker.set_tracking(cct->_conf->mgr_enable_op_tracker);

  AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
  asok_hook = new DaemonServerHook(this);
  r = admin_socket->register_command("dump_ops_in_flight " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show the ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show the blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops_count " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show the count of blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show recent ops");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_slow_ops " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show slowest recent ops");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops_by_duration " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show slowest recent ops, sorted by duration");
  ceph_assert(r == 0);
  return 0;
}

// 返回实际监听地址，供 MgrStandby 在可用时随信标公布。
entity_addrvec_t DaemonServer::get_myaddrs() const
{
  return msgr->get_myaddrs();
}

// 把握手取得的实体和权限绑定到这条连接，供后续命令鉴权。
bool DaemonServer::ms_handle_fast_authentication(Connection *con)
{
  auto s = ceph::make_ref<MgrSession>(cct);
  // 连接持有会话引用，命令处理可从私有数据取回同一身份。
  con->set_priv(s);
  s->inst.addr = con->get_peer_addr();
  s->entity_name = con->peer_name;
  dout(10) << __func__ << " new session " << s << " con " << con
	   << " entity " << con->peer_name
	   << " addr " << con->get_peer_addrs()
	   << dendl;

  // 权限取自认证结果，不能由命令参数自报。
  auto& caps_info = con->get_peer_caps_info();
  // 全权标志优先，未设置且权限串为空时保留默认权限集。
  if (caps_info.allow_all) {
    dout(10) << " session " << s << " " << s->entity_name
	     << " allow_all" << dendl;
    s->caps.set_allow_all();
  // 非空权限先从线格式解码为文本，再按 mgr 权限语法解析。
  } else if (caps_info.caps.length() > 0) {
    auto p = caps_info.caps.cbegin();
    string str;
    try {
      decode(str, p);
    }
    // 损坏的编码使本次认证失败，不能继续接入。
    catch (buffer::error& e) {
      dout(10) << " session " << s << " " << s->entity_name
               << " failed to decode caps" << dendl;
      return false;
    }
    // 文本可解码但规则非法时同样拒绝连接。
    if (!s->caps.parse(str)) {
      dout(10) << " session " << s << " " << s->entity_name
	       << " failed to parse caps '" << str << "'" << dendl;
      return false;
    }
    dout(10) << " session " << s << " " << s->entity_name
             << " has caps " << s->caps << " '" << str << "'" << dendl;
  }
  return true;
}

// 接受 OSD 连接时就建立命令路由，无需等待统计会话打开。
void DaemonServer::ms_handle_accept(Connection* con)
{
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_OSD) {
    // 复用认证时保存的实体名，按其中的数字编号归组。
    auto s = ceph::ref_cast<MgrSession>(con->get_priv());
    // 与重置和命令发送共用锁，保证编号赋值与连接登记连贯。
    std::lock_guard l(lock);
    s->osd_id = atoi(s->entity_name.get_id().c_str());
    dout(10) << "registering osd." << s->osd_id << " session "
	     << s << " con " << con << dendl;
    // 同一编号可同时保留多条连接。
    osd_cons[s->osd_id].insert(con);
  }
}

// 重置仅撤销这条连接的路由和配置订阅，服务记录另由关闭或超时清理。
bool DaemonServer::ms_handle_reset(Connection *con)
{
  // 持锁修改两个索引，避免广播遍历到一半发生删除。
  std::lock_guard l(lock);
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_OSD) {
    auto priv = con->get_priv();
    auto session = static_cast<MgrSession*>(priv.get());
    // 认证会话存在时才有可用的 OSD 编号。
    if (session) {
      dout(10) << "unregistering osd." << session->osd_id
               << "  session " << session << " con " << con << dendl;
      // 只删除集合成员，最后一条连接移除后编号键仍可能存在。
      osd_cons[session->osd_id].erase(con);
    }
  }

  // 配置订阅与 OSD 路由独立登记，非 OSD 也要检查。
  auto iter = daemon_connections.find(con);
  if (iter != daemon_connections.end()) {
    dout(10) << "removing daemon connection " << con
             << " peer " << con->get_peer_addr()
             << dendl;
    daemon_connections.erase(iter);
  } else {
    dout(10) << "reset for untracked daemon connection " << con
             << " peer " << con->get_peer_addr()
             << dendl;
  }
  // 清理完成后仍允许后续分发器接收重置通知。
  return false;
}

// 本分发器不接管连接被拒后的重试。
bool DaemonServer::ms_handle_refused(Connection *con)
{
  // do nothing for now
  return false;
}

// 按消息类型分派，返回值表示是否接手消息，异步命令可能尚未回包。
Dispatcher::dispatch_result_t DaemonServer::ms_dispatch2(const ref_t<Message>& m)
{
  // Note that we do *not* take ::lock here, in order to avoid
  // serializing all message handling.  It's up to each handler
  // to take whatever locks it needs.
  switch (m->get_type()) {
    // PG 统计先进入集群增量路径，再按消息来源计入首报集合。
    case MSG_PGSTATS:
      cluster_state.ingest_pgstats(ref_cast<MPGStats>(m));
      // 即使原始来源已从 OSDMap 移除而整报被忽略，仍按消息来源检查首报进度。
      maybe_ready(m->get_source().num());
      return true;
    // 常规守护进程报告更新计数器和健康信息，不参与首轮 PG 收齐判断。
    case MSG_MGR_REPORT:
      return handle_report(ref_cast<MMgrReport>(m));
    // 打开会话时下发配置并建立本轮统计基线。
    case MSG_MGR_OPEN:
      return handle_open(ref_cast<MMgrOpen>(m));
    // 单独的更新消息只补充已知守护进程的元数据。
    case MSG_MGR_UPDATE:
      return handle_update(ref_cast<MMgrUpdate>(m));
    // 主动关闭会删除状态并回送确认。
    case MSG_MGR_CLOSE:
      return handle_close(ref_cast<MMgrClose>(m));
    // 两套命令协议共用执行路径，回包仍须匹配原消息类型。
    case MSG_COMMAND:
      return handle_command(ref_cast<MCommand>(m));
    // 专用请求保留自己的消息类型，完成后由原事务号关联回复。
    case MSG_MGR_COMMAND:
      return handle_command(ref_cast<MMgrCommand>(m));
    // 未识别的消息留给其他分发器。
    default:
      dout(1) << "Unhandled message type " << m->get_type() << dendl;
      return false;
  };
}

void DaemonServer::dump_pg_ready(ceph::Formatter *f)
{
  f->dump_bool("pg_ready", pgmap_ready.load());
}

// 启动期按 OSD 去重，在首次覆盖当前全部在线成员时提前报告。
void DaemonServer::maybe_ready(int32_t osd_id)
{
  // 就绪标志一旦置位，后续统计无需再维护启动集合。
  if (pgmap_ready.load()) {
    // Fast path: we don't need to take lock because pgmap_ready
    // is already set
  } else {
    // 取锁后不复查就绪标志，等锁期间若已超时放行，本次仍可能更新首报集合。
    std::lock_guard l(lock);

    // 同一来源的重复报告不会触发在线集合重算。
    if (reported_osds.find(osd_id) == reported_osds.end()) {
      dout(4) << "initial report from osd " << osd_id << dendl;
      reported_osds.insert(osd_id);
      std::set<int32_t> up_osds;

      // 每遇到新来源都重新读取当前在线成员，避免固定使用启动时的名单。
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
          osdmap.get_up_osds(up_osds);
      });

      std::set<int32_t> unreported_osds;
      // 用在线集合减去已报告集合，已下线的成员不再阻塞首报。
      std::set_difference(up_osds.begin(), up_osds.end(),
                          reported_osds.begin(), reported_osds.end(),
                          std::inserter(unreported_osds, unreported_osds.begin()));

      // 差集为空才从收齐路径放行，另有超时路径可放行不完整统计。
      if (unreported_osds.size() == 0) {
        dout(4) << "all osds have reported, sending PG state to mon" << dendl;
        // 先公布就绪并释放启动集合，再在锁内直接发起上报。
        pgmap_ready = true;
        reported_osds.clear();
        // Avoid waiting for next tick
        // 直接走报告路径，不会像完整定时轮次那样接着调整池参数。
        send_report();
      } else {
        dout(4) << "still waiting for " << unreported_osds.size() << " osds"
                   " to report in before PGMap is ready" << dendl;
      }
    }
  }
}

// 定时器持服务端锁执行一轮统计上报、池参数调节和重新排期。
void DaemonServer::tick()
{
  dout(10) << dendl;
  auto tick_period = g_conf().get_val<std::chrono::seconds>("mgr_tick_period").count();
  utime_t now = ceph_clock_now();

  // 仅在启用自动调节且距上次检查足够久时采样分发队列。
  if (g_conf().get_val<bool>("mgr_stats_period_autotune") &&
      stats_autotuner->should_check_now(now, tick_period)) {
    dout(20) << "checking whether to adjust stats period" << dendl;
    maybe_adjust_stats_period();
  }
  // 报告可能因首轮统计不足提前返回，随后仍会调用池调节。
  send_report();
  // 以本地可见的映射和统计规划下一步，不依赖本轮报告已被 MON 接收。
  adjust_pgs();

  // 重新读取当前周期，从本轮结束处安排下一次回调。
  schedule_tick_locked(
    g_conf().get_val<std::chrono::seconds>("mgr_tick_period").count());
}

// 用本地分发队列的消息积压量估算下一次统计上报间隔。
void DaemonServer::maybe_adjust_stats_period() {
  int64_t queue_depth = msgr->get_dispatch_queue_len();
  int64_t current_period = g_conf().get_val<int64_t>("mgr_stats_period");
  int64_t queue_threshold = g_conf().get_val<int64_t>("mgr_stats_period_autotune_queue_threshold");
  // 计算只给出建议值，配置写入成功后才记录本轮变更。
  auto result = stats_autotuner->evaluate_adjustment(queue_depth, current_period, queue_threshold);

  // 建议未变化时避免触发配置观察者和连接广播。
  if (result.new_period != current_period) {
    dout(10) << "Adjusting mgr_stats_period from " << current_period
      << " to " << result.new_period << " seconds ("
      << result.reason_str()
      << ")" << dendl;

    std::stringstream ss;
    // 修改本进程的秒数配置，失败时保留原自动调节记录。
    int r = cct->_conf.set_val("mgr_stats_period", std::to_string(result.new_period), &ss);
    if (r != 0) {
      derr << "Failed to update mgr_stats_period: " << ss.str() << dendl;
      return;
    }
    // 先记下自身写入值，再通知观察者，避免把自动延长的周期当成新基准。
    stats_autotuner->record_our_change(result.new_period);  // Track that we made this change
    // 应用变更会触发配置观察者，实际向对端发送由完成队列接手。
    cct->_conf.apply_changes(nullptr);
  }
}

// Currently modules do not set health checks in response to events delivered to
// all modules (e.g. notify) so we do not risk a thundering hurd situation here.
// if this pattern emerges in the future, this scheduler could be modified to
// fire after all modules have had a chance to set their health checks.
// 持锁用新延迟替换现有事件，模块健康变化也可把下一轮提前。
void DaemonServer::schedule_tick_locked(double delay_sec)
{
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  // 尝试撤销旧事件并丢弃句柄，避免多个待执行事件各自续排。
  if (tick_event) {
    timer.cancel_event(tick_event);
    tick_event = nullptr;
  }

  // 定时器接管回调对象，延迟以秒为单位。
  tick_event = timer.add_event_after(delay_sec,
    new LambdaContext([this](int r) {
      tick();
  }));
}

// 外部调用者先取得定时器共用锁，零延迟也交由定时器执行。
void DaemonServer::schedule_tick(double delay_sec)
{
  // 模块健康检查变化时上层先释放模块锁，避免与上报读取模块状态形成反向锁序。
  std::lock_guard l(lock);
  schedule_tick_locked(delay_sec);
}

// OSD 查询变化后把重新配置移交给 Mgr 的完成队列。
void DaemonServer::handle_osd_perf_metric_query_updated()
{
  dout(10) << dendl;

  // Send a fresh MMgrConfigure to all clients, so that they can follow
  // the new policy for transmitting stats
  // 回调执行时才取得服务端锁并查看仍登记的连接。
  finisher.queue(new LambdaContext([this](int r) {
        std::lock_guard l(lock);
        for (auto &c : daemon_connections) {
          // 只向 OSD 发送届时的查询全集。
          if (c->peer_is_osd()) {
            _send_configure(c);
          }
        }
      }));
}

// MDS 查询变化独立触发配置更新，无需重发 OSD 查询。
void DaemonServer::handle_mds_perf_metric_query_updated()
{
  dout(10) << dendl;

  // Send a fresh MMgrConfigure to all clients, so that they can follow
  // the new policy for transmitting stats
  // 排队后返回，实际遍历与连接重置在同一把锁下串行。
  finisher.queue(new LambdaContext([this](int r) {
        std::lock_guard l(lock);
        for (auto &c : daemon_connections) {
          // 仅为 MDS 对端构造对应的指标配置。
          if (c->peer_is_mds()) {
            _send_configure(c);
          }
        }
      }));
}

// 显式服务名优先于传输层类型，使以客户端身份连接的服务也有独立索引。
static DaemonKey key_from_service(
  const std::string& service_name,
  int peer_type,
  const std::string& daemon_name)
{
  if (!service_name.empty()) {
    return DaemonKey{service_name, daemon_name};
  } else {
    return DaemonKey{ceph_entity_type_name(peer_type), daemon_name};
  }
}

// 为缺少状态的原生守护进程异步向 MON 补取元数据。
void DaemonServer::fetch_missing_metadata(const DaemonKey& key,
					  const entity_addr_t& addr)
{
  // 跳过已在查询的键，服务守护进程的元数据由打开消息提供。
  if (!daemon_state.is_updating(key) &&
      (key.type == "osd" || key.type == "mds" || key.type == "mon")) {
    std::ostringstream oss;
    // MetadataUpdate 构造时登记在途键，完成时先清除标记，再校验返回的元数据。
    auto c = new MetadataUpdate(daemon_state, cluster_state, key);
    // OSD 编号作为数值传给 MON。
    if (key.type == "osd") {
      oss << "{\"prefix\": \"osd metadata\", \"id\": "
	  << key.name<< "}";
    // MDS 按名称查询，回复缺地址时用连接来源补齐。
    } else if (key.type == "mds") {
      c->set_default("addr", stringify(addr));
      oss << "{\"prefix\": \"mds metadata\", \"who\": \""
	  << key.name << "\"}";
    // MON 的标识按字符串编码。
    } else if (key.type == "mon") {
      oss << "{\"prefix\": \"mon metadata\", \"id\": \""
	  << key.name << "\"}";
    } else {
      ceph_abort();
    }
    // MonClient 填好回调内的输出再通知完成，命令失败或缺 hostname 时由后续请求重新触发补查。
    monc->start_mon_command({oss.str()}, {}, &c->outbl, &c->outs, c);
  }
}

// 打开统计会话时区分自带元数据的服务与依赖 MON 元数据的原生进程。
bool DaemonServer::handle_open(const ref_t<MMgrOpen>& m)
{
  // 保护待发布服务图和连接集合，缺元数据时允许提前解锁。
  std::unique_lock l(lock);

  // 与关闭路径使用相同的服务类型和实例名组合键。
  DaemonKey key = key_from_service(m->service_name,
				   m->get_connection()->get_peer_type(),
				   m->daemon_name);

  auto con = m->get_connection();
  dout(10) << "from " << key << " " << con->get_peer_addr() << dendl;

  // 在核实本地状态之前就发送配置，收到配置不能证明会话已被保留。
  _send_configure(con);

  DaemonStatePtr daemon;
  // 重连时复用已有状态，避免丢掉此前从 MON 取得的元数据。
  if (daemon_state.exists(key)) {
    dout(20) << "updating existing DaemonState for " << key << dendl;
    daemon = daemon_state.get(key);
  }
  if (!daemon) {
    // 只有自报服务身份的实例可在这里直接新建索引项。
    if (m->service_daemon) {
      dout(4) << "constructing new DaemonState for " << key << dendl;
      daemon = std::make_shared<DaemonState>(daemon_state.types);
      daemon->key = key;
      daemon->service_daemon = true;
      // 先登记新对象，随后通过索引统一刷新元数据关联。
      daemon_state.insert(daemon);
    } else {
      /* A normal Ceph daemon has connected but we are or should be waiting on
       * metadata for it. Close the session so that it tries to reconnect.
       */
      dout(2) << "ignoring open from " << key << " " << con->get_peer_addr()
              << "; not ready for session (expect reconnect)" << dendl;
      // 主动断开以促使对端重开，在锁外发起补查后结束本次打开。
      con->mark_down();
      l.unlock();
      // 对端 MgrClient 发现当前连接重置后按可用性和重试间隔重连，补查回调不会重开会话。
      fetch_missing_metadata(key, m->get_source_addr());
      return true;
    }
  }
  if (daemon) {
    if (m->service_daemon) {
      // update the metadata through the daemon state index to
      // ensure it's kept up-to-date
      // 通过索引更新服务元数据，使关联查询也看到变化。
      daemon_state.update_metadata(daemon, m->daemon_metadata);
    }

    // 在服务端锁内再锁单个实例，清空上一会话的计数器。
    std::lock_guard l(daemon->lock);
    daemon->perf_counters.clear();

    // 以本次打开声明决定后续报告是否刷新服务心跳。
    daemon->service_daemon = m->service_daemon;
    if (m->service_daemon) {
      daemon->service_status = m->daemon_status;

      utime_t now = ceph_clock_now();
      // 按服务和实例名查找或创建待发布记录。
      auto [d, added] = pending_service_map.get_daemon(m->service_name,
						       m->daemon_name);
      // 仅新记录或全局编号变化才重写启动信息，同一实例重连不会重置启动时间。
      if (added || d->gid != (uint64_t)m->get_source().num()) {
	dout(10) << "registering " << key << " in pending_service_map" << dendl;
	d->gid = m->get_source().num();
	d->addr = m->get_source_addr();
	// 启动版本取待发送的服务图版本，时间取本机接收时刻。
	d->start_epoch = pending_service_map.epoch;
	d->start_stamp = now;
	d->metadata = m->daemon_metadata;
	// 标记当前版本有改动，留待报告路径编码。
	pending_service_map_dirty = pending_service_map.epoch;
      }
    }

    auto p = m->config_bl.cbegin();
    // 有配置载荷才依次替换分层配置和被忽略的 MON 配置。
    if (p != m->config_bl.end()) {
      decode(daemon->config, p);
      decode(daemon->ignored_mon_config, p);
      dout(20) << " got config " << daemon->config
	       << " ignored " << daemon->ignored_mon_config << dendl;
    }
    // 新默认值按编码形式保存，同时使先前解码的缓存失效。
    daemon->config_defaults_bl = m->config_defaults_bl;
    daemon->config_defaults.clear();
    dout(20) << " got config_defaults_bl " << daemon->config_defaults_bl.length()
	     << " bytes" << dendl;
  }

  // 只有非客户端且未指定服务名的连接加入后续配置广播集合。
  if (con->get_peer_type() != entity_name_t::TYPE_CLIENT &&
      m->service_name.empty())
  {
    // Store in set of the daemon/service connections, i.e. those
    // connections that require an update in the event of stats
    // configuration changes.
    daemon_connections.insert(con);
  }

  return true;
}

// 更新消息只改变已有索引项，不承担首次注册。
bool DaemonServer::handle_update(const ref_t<MMgrUpdate>& m)
{
  DaemonKey key;
  // 允许具名服务覆盖连接类型，保持与打开路径一致的键。
  if (!m->service_name.empty()) {
    key.type = m->service_name;
  } else {
    key.type = ceph_entity_type_name(m->get_connection()->get_peer_type());
  }
  key.name = m->daemon_name;

  dout(10) << "from " << m->get_connection() << " " << key << dendl;

  // 普通客户端未声明服务时断开连接并消费该消息。
  if (m->get_connection()->get_peer_type() == entity_name_t::TYPE_CLIENT &&
      m->service_name.empty()) {
    // Clients should not be sending us update request
    dout(10) << "rejecting update request from non-daemon client " << m->daemon_name
	     << dendl;
    clog->warn() << "rejecting report from non-daemon client " << m->daemon_name
		 << " at " << m->get_connection()->get_peer_addrs();
    m->get_connection()->mark_down();
    return true;
  }


  {
    // 与打开和关闭串行，避免在本次更新中途撤销登记。
    std::unique_lock locker(lock);

    DaemonStatePtr daemon;
    // Look up the DaemonState
    // 未找到实例时忽略更新，不在此触发补查。
    if (daemon_state.exists(key)) {
      dout(20) << "updating existing DaemonState for " << key << dendl;

      daemon = daemon_state.get(key);
      // 明确请求刷新且携带非空元数据才更新索引。
      if (m->need_metadata_update &&
          !m->daemon_metadata.empty()) {
        daemon_state.update_metadata(daemon, m->daemon_metadata);
      }
    }
  }

  return true;
}

// 主动关闭按实例键注销状态，即使记录已消失也回送确认。
bool DaemonServer::handle_close(const ref_t<MMgrClose>& m)
{
  // 使本地索引删除与待发服务图修改相对于打开操作串行。
  std::lock_guard l(lock);

  DaemonKey key = key_from_service(m->service_name,
				   m->get_connection()->get_peer_type(),
				   m->daemon_name);
  dout(4) << "from " << m->get_connection() << "  " << key << dendl;

  if (daemon_state.exists(key)) {
    // 先持有实例引用，移出索引后仍可在实例锁下读取服务身份。
    DaemonStatePtr daemon = daemon_state.get(key);
    daemon_state.rm(key);
    {
      std::lock_guard l(daemon->lock);
      // 仅服务实例需要从待发布图中移除并标记本版有变更。
      if (daemon->service_daemon) {
	pending_service_map.rm_daemon(m->service_name, m->daemon_name);
	// 本地删除先记入当前待发版本，再向请求者确认关闭。
	pending_service_map_dirty = pending_service_map.epoch;
      }
    }
  }

  // send same message back as a reply
  // 回送原消息确认本地关闭，不等待 MON 接收服务图。
  m->get_connection()->send_message2(m);
  return true;
}

// 将任务状态写入待发布服务图，使它能随下一次报告传给 MON。
void DaemonServer::update_task_status(
  DaemonKey key,
  const std::map<std::string,std::string>& task_status)
{
  dout(10) << "got task status from " << key << dendl;

  // 查找时可创建缺失条目，是否标脏只取决于任务内容变化。
  [[maybe_unused]] auto [daemon, added] =
    pending_service_map.get_daemon(key.type, key.name);
  // 相同任务快照不会单独触发新一版服务图。
  if (daemon->task_status != task_status) {
    daemon->task_status = task_status;
    // 任务快照随服务图发布，独立于仅在本地维护的服务状态。
    pending_service_map_dirty = pending_service_map.epoch;
  }
}

// 消费周期报告，实例状态更新与独立指标收集分阶段进行。
bool DaemonServer::handle_report(const ref_t<MMgrReport>& m)
{
  DaemonKey key;
  // 具名服务用服务名定位，否则取连接对端类型。
  if (!m->service_name.empty()) {
    key.type = m->service_name;
  } else {
    key.type = ceph_entity_type_name(m->get_connection()->get_peer_type());
  }
  key.name = m->daemon_name;

  dout(10) << "from " << m->get_connection() << " " << key << dendl;

  // 无服务身份的普通客户端不能上报统计，断开后不再解析载荷。
  if (m->get_connection()->get_peer_type() == entity_name_t::TYPE_CLIENT &&
      m->service_name.empty()) {
    // Clients should not be sending us stats unless they are declaring
    // themselves to be a daemon for some service.
    dout(10) << "rejecting report from non-daemon client " << m->daemon_name
	     << dendl;
    clog->warn() << "rejecting report from non-daemon client " << m->daemon_name
		 << " at " << m->get_connection()->get_peer_addrs();
    m->get_connection()->mark_down();
    return true;
  }


  {
    // 先取服务端锁，协调会话关闭、任务状态和连接索引的修改。
    std::unique_lock locker(lock);

    DaemonStatePtr daemon;
    // Look up the DaemonState
    // 找不到实例时当前报告无法归属，不能用统计载荷代替元数据。
    if (daemon = daemon_state.get(key); daemon != nullptr) {
      dout(20) << "updating existing DaemonState for " << key << dendl;
    } else {
      // 锁外提交补查，期间允许其他会话事件推进。
      locker.unlock();

      // we don't know the hostname at this stage, reject MMgrReport here.
      dout(5) << "rejecting report from " << key << ", since we do not have its metadata now."
              << dendl;
      // issue metadata request in background
      fetch_missing_metadata(key, m->get_source_addr());

      // 重取锁后不再查索引，即使补查已经成功也不会重放本次报告。
      locker.lock();

      // kill session
      auto priv = m->get_connection()->get_priv();
      auto session = static_cast<MgrSession*>(priv.get());
      // 私有会话已不存在时直接返回未接手。
      if (!session) {
        return false;
      }
      // 使对端重新建立会话，随后清理本地保留的连接引用。
      m->get_connection()->mark_down();

      dout(10) << "unregistering osd." << session->osd_id
               << "  session " << session << " con " << m->get_connection() << dendl;
      
      // 若有对应编号，只移除这条失效连接。
      if (osd_cons.find(session->osd_id) != osd_cons.end()) {
        osd_cons[session->osd_id].erase(m->get_connection());
      }

      // 同时停止向该连接广播新的统计配置。
      auto iter = daemon_connections.find(m->get_connection());
      if (iter != daemon_connections.end()) {
        daemon_connections.erase(iter);
      }

      return false;
    }

    // Update the DaemonState
    ceph_assert(daemon != nullptr);
    {
      // 内层实例锁保护计数器、配置、服务时间戳与健康指标的更新。
      std::lock_guard l(daemon->lock);
      auto &daemon_counters = daemon->perf_counters;
      // 按本次报告的声明和数据更新该实例的性能计数器。
      daemon_counters.update(*m.get());

      auto p = m->config_bl.cbegin();
      // 省略配置块表示沿用已有配置。
      if (p != m->config_bl.end()) {
        decode(daemon->config, p);
        decode(daemon->ignored_mon_config, p);
        dout(20) << " got config " << daemon->config
                 << " ignored " << daemon->ignored_mon_config << dendl;
      }

      utime_t now = ceph_clock_now();
      // 服务报告即使省略状态也刷新存活时间。
      if (daemon->service_daemon) {
        // 只有显式携带状态时才替换内容并刷新状态时间戳。
        if (m->daemon_status) {
          daemon->service_status_stamp = now;
          daemon->service_status = *m->daemon_status;
        }
        daemon->last_service_beacon = now;
      // 非服务实例附带的服务状态不会写入缓存。
      } else if (m->daemon_status) {
        derr << "got status from non-daemon " << key << dendl;
      }
      // update task status
      // 任务快照可独立更新待发图并刷新心跳。
      if (m->task_status) {
        update_task_status(key, *m->task_status);
        daemon->last_service_beacon = now;
      }
      // 只接收 OSD 和 MON 的健康指标，整批替换上次内容。
      if (m->get_connection()->peer_is_osd() || m->get_connection()->peer_is_mon()) {
        // only OSD and MON send health_checks to me now
        daemon->daemon_health_metrics = std::move(m->daemon_health_metrics);
        dout(10) << "daemon_health_metrics " << daemon->daemon_health_metrics
                 << dendl;
      }
    }
  }

  // if there are any schema updates, notify the python modules
  /* no users currently
  if (!m->declare_types.empty() || !m->undeclare_types.empty()) {
    py_modules.notify_all("perf_schema_update", ceph::to_string(key));
  }
  */

  // 释放两层锁后处理 OSD 专用指标字段。
  if (m->get_connection()->peer_is_osd()) {
    // 专用字段交由 OSD 收集器匹配现有查询并累积计数。
    osd_perf_metric_collector.process_reports(m->osd_perf_metric_reports);
  }

  // 通用指标消息另按载荷类型分派，与前一字段可同时存在。
  if (m->metric_report_message) {
    const MetricReportMessage &message = *m->metric_report_message;
    // 访问器按具体载荷选择收集器，未知类型会触发中止。
    std::visit(HandlePayloadVisitor(this), message.payload);
  }

  return true;
}


// 把命令参数展开为权限规则可匹配的字符串表。
void DaemonServer::_generate_command_map(
  cmdmap_t& cmdmap,
  std::map<string,string> &param_str_map)
{
  // 遍历解析后的键值，命令前缀另作独立匹配。
  for (auto p = cmdmap.begin();
       p != cmdmap.end(); ++p) {
    if (p->first == "prefix")
      continue;
    // 权限列表按服务名和规则成对展开，便于分别约束各服务。
    if (p->first == "caps") {
      std::vector<string> cv;
      // 只有成功取出偶数个元素时才跳过通用转换。
      if (cmd_getval(cmdmap, "caps", cv) &&
	  cv.size() % 2 == 0) {
	// 每两项写入一个带服务名的键，同名项以后一次为准。
	for (unsigned i = 0; i < cv.size(); i += 2) {
	  string k = string("caps_") + cv[i];
	  param_str_map[k] = cv[i + 1];
	}
	continue;
      }
    }
    // 普通参数以及未能成对展开的权限参数统一转成字符串。
    param_str_map[p->first] = cmd_vartype_stringify(p->second);
  }
}

// 在内置命令表中返回首个描述串以请求前缀开头的条目。
const MonCommand *DaemonServer::_get_mgrcommand(
  const string &cmd_prefix,
  const std::vector<MonCommand> &cmds)
{
  const MonCommand *this_cmd = nullptr;
  for (const auto &cmd : cmds) {
    // 此处只比较指定长度，不检验后续字符是否为词边界。
    if (cmd.cmdstring.compare(0, cmd_prefix.size(), cmd_prefix) == 0) {
      this_cmd = &cmd;
      break;
    }
  }
  return this_cmd;
}

// 将命令声明的权限需求与认证会话、参数和来源地址一起核验。
bool DaemonServer::_allowed_command(
  MgrSession *s,
  const string &service,
  const string &module,
  const string &prefix,
  const cmdmap_t& cmdmap,
  const std::map<string,string>& param_str_map,
  const MonCommand *this_cmd) {

  // 信任 MON 已对代转请求完成鉴权，直接放行该身份。
  if (s->entity_name.is_mon()) {
    // mon is all-powerful.  even when it is forwarding commands on behalf of
    // old clients; we expect the mon is validating commands before proxying!
    return true;
  }

  // 分别提取读、写、执行要求，允许同一命令要求多项权限。
  bool cmd_r = this_cmd->requires_perm('r');
  bool cmd_w = this_cmd->requires_perm('w');
  bool cmd_x = this_cmd->requires_perm('x');

  // 服务名和模块名单独传入，使模块级规则可限制特定处理者。
  bool capable = s->caps.is_capable(
    g_ceph_context,
    s->entity_name,
    service, module, prefix, param_str_map,
    cmd_r, cmd_w, cmd_x,
    s->get_peer_addr());

  dout(10) << " " << s->entity_name << " "
	   << (capable ? "" : "not ") << "capable" << dendl;
  return capable;
}

/**
 * The working data for processing an MCommand.  This lives in
 * a class to enable passing it into other threads for processing
 * outside of the thread/locks that called handle_command.
 */
// 让同步处理、MON 完成回调和模块队列共用请求及响应缓冲区。
class CommandContext {
public:
  // 保存通用命令消息，也用于兼容旧客户端。
  ceph::ref_t<MCommand> m_tell;
  // 新版 mgr 命令由另一种消息承载，两者只持有其一。
  ceph::ref_t<MMgrCommand> m_mgr;
  // 命令片段直接引用所持消息，跨线程时须保留整个上下文。
  const std::vector<std::string>& cmd;  ///< ref into m_tell or m_mgr
  // 输入缓冲区同样由原请求持有。
  const bufferlist& data;               ///< ref into m_tell or m_mgr
  // 本地结果和 MON 返回数据可在回包前合并。
  bufferlist odata;
  // JSON 解析结果同时供权限匹配和具体处理器使用。
  cmdmap_t cmdmap;

  // 先持有通用请求，再把公共视图绑定到它的载荷。
  explicit CommandContext(ceph::ref_t<MCommand> m)
    : m_tell{std::move(m)},
      cmd(m_tell->cmd),
      data(m_tell->get_data()) {
  }
  // mgr 专用请求沿用同一视图，保留原类型以选择回复协议。
  explicit CommandContext(ceph::ref_t<MMgrCommand> m)
    : m_mgr{std::move(m)},
      cmd(m_mgr->cmd),
      data(m_mgr->get_data()) {
  }

  // 将流中的说明文字交给统一回包路径。
  void reply(int r, const std::stringstream &ss) {
    reply(r, ss.str());
  }

  // 按原协议回传状态码、说明和数据，事务号取自原请求。
  void reply(int r, const std::string &rs) {
    // Let the connection drop as soon as we've sent our response
    // 从仍在上下文中的请求取连接，连接缺失时不尝试发送。
    ConnectionRef con = m_tell ? m_tell->get_connection()
      : m_mgr->get_connection();
    if (con) {
      // 允许连接在本次应答发送后释放。
      con->mark_disposable();
    }

    if (r == 0) {
      dout(20) << "success" << dendl;
    } else {
      derr << __func__ << " " << cpp_strerror(r) << " " << rs << dendl;
    }
    if (con) {
      // 通用命令必须用对应的回复类型关联原事务。
      if (m_tell) {
	MCommandReply *reply = new MCommandReply(r, rs);
	reply->set_tid(m_tell->get_tid());
	reply->set_data(odata);
	// 交给原连接发送后本地不再等待对端确认。
	con->send_message(reply);
      } else {
	// 专用协议独立复制事务号，输出缓冲区沿用公共结果。
	MMgrCommandReply *reply = new MMgrCommandReply(r, rs);
	reply->set_tid(m_mgr->get_tid());
	reply->set_data(odata);
	con->send_message(reply);
      }
    }
  }
};

/**
 * A context for receiving a bufferlist/error string from a background
 * function and then calling back to a CommandContext when it's done
 */
// 等 MON 命令完成后再向最初的请求者回包。
class ReplyOnFinish : public Context {
  // 强引用使请求和已生成的本地输出跨过异步等待。
  std::shared_ptr<CommandContext> cmdctx;
  // 保留操作引用以记录 MON 处理结束的时点。
  MgrOpRequestRef op;

public:
  // 接收调用点选择保留的 MON 二进制结果。
  bufferlist from_mon;
  // 接收 MON 返回的状态说明，未传输出指针时保持为空。
  string outs;

  // 在提交命令前固定回包目标与操作引用。
  explicit ReplyOnFinish(const std::shared_ptr<CommandContext> &cmdctx_,
                         MgrOpRequestRef op_)
    : cmdctx(cmdctx_),
      op(op_)
    {}
  // MonClient 收到应答或判定超时后异步通知完成，Context::complete 在此函数返回后释放回调。
  void finish(int r) override {
    if (op) {
      op->mark_finish_mon_command();
    }
    // 移交 MON 数据并追加到已有结果之后，保留先前的调节方案。
    cmdctx->odata.claim_append(from_mon);
    // 状态说明和返回码取自完成通知，原命令在这里结束等待。
    cmdctx->reply(r, outs);
  }
};

// 通用命令在服务端锁下分派，排队后由共享上下文延续请求。
bool DaemonServer::handle_command(const ref_t<MCommand>& m)
{
  std::lock_guard l(lock);
  auto cmdctx = std::make_shared<CommandContext>(m);
  try {
    return _handle_command(cmdctx);
  // 参数提取异常转成协议错误，阻止异常逸出消息分发线程。
  } catch (const bad_cmd_get& e) {
    cmdctx->reply(-EINVAL, e.what());
    return true;
  }
}

// 专用命令同样持锁访问连接和待发服务图，并保留专用回包类型。
bool DaemonServer::handle_command(const ref_t<MMgrCommand>& m)
{
  std::lock_guard l(lock);
  auto cmdctx = std::make_shared<CommandContext>(m);
  try {
    return _handle_command(cmdctx);
  // 同步解析或参数类型错误直接回复无效参数。
  } catch (const bad_cmd_get& e) {
    cmdctx->reply(-EINVAL, e.what());
    return true;
  }
}

// 记录拒绝访问的来源及命令，并为客户端补充权限提示。
void DaemonServer::log_access_denied(
    std::shared_ptr<CommandContext>& cmdctx,
    MgrSession* session, std::stringstream& ss) {
  dout(1) << " access denied" << dendl;
  audit_clog->info() << "from='" << session->inst << "' "
                     << "entity='" << session->entity_name << "' "
                     << "cmd=" << cmdctx->cmd << ":  access denied";
  ss << "access denied: does your client key have mgr caps? "
        "See http://docs.ceph.com/en/latest/mgr/administrator/"
        "#client-authentication";
}

// 模拟一组 OSD 同时离线，检查受影响的 PG 还能否满足池要求。
void DaemonServer::_check_offlines_pgs(
  const ContainerType& osds,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  offline_pg_report *report)
{
  // reset output
  // 每轮试探重新分类，避免沿用上一批候选的失败记录。
  *report = offline_pg_report();
  report->osds = osds;

  // whether one of the OSDs being checked is `osd`
  // 停机集合按键查找，升级向量保留候选顺序并线性查找。
  auto in_set = [&osds](int osd) -> bool {
    return std::visit([osd](auto& container) -> bool {
      using T = std::decay_t<decltype(container)>;
      if constexpr (std::is_same_v<T, std::set<int>>) {
        return container.count(osd) > 0;
      } else if constexpr (std::is_same_v<T, std::vector<int>>) {
        return std::find(container.begin(), container.end(), osd) !=
               container.end();
      } else {
        return false;
      }
    }, osds);
  };

  // 逐个 PG 独立计算排除候选后仍可用的不同 OSD。
  for (const auto& q : pgmap.pg_stat) {
    std::set<int32_t> pg_acting;  // net acting sets (with no missing if degraded)
    // true once ANY member of the acting set is one of the OSDs being
    // checked: it must stick for the rest of the loop, not reflect the
    // last member only, or a PG whose last acting OSD is not in the set
    // would be skipped altogether.
    bool found = false;
    // 在判断成员交集前就记录未知状态，因此无关 PG 也可能阻止放行。
    if (q.second.state == 0) {
      report->unknown.insert(q.first);
      continue;
    }
    // 已降级时只考虑确认没有缺失数据的可用成员。
    if (q.second.state & PG_STATE_DEGRADED) {
      for (auto& anm : q.second.avail_no_missing) {
        // 命中拟停成员就记下影响，同时从剩余集合排除它。
        if (in_set(anm.osd)) {
          found = true;
          continue;
        }
	// 缺位标记不能充当可用副本。
	if (anm.osd != CRUSH_ITEM_NONE) {
	  pg_acting.insert(anm.osd);
	}
      }
    } else {
      // 非降级 PG 按实际服务成员计算，排除全部拟停编号和空位。
      for (auto& a : q.second.acting) {
        if (in_set(a)) {
          found = true;
          continue;
        }
	if (a != CRUSH_ITEM_NONE) {
	  pg_acting.insert(a);
	}
      }
    }
    // 已知状态且可用成员未命中候选时无需检查该池。
    if (!found) {
      continue;
    }
    // 从 OSDMap 取池规则，PGMap 仍有统计时池可能已经消失。
    const pg_pool_t *pi = osdmap.get_pg_pool(q.first.pool());
    bool dangerous = false;
    // 找不到池就无法判定最低可用条件，保守列入危险集合。
    if (!pi) {
      report->bad_no_pool.insert(q.first); // pool is creating or deleting
      dangerous = true;
    }
    // 已不活跃的受影响 PG 单独归因，各失败原因可以重叠。
    if (!(q.second.state & PG_STATE_ACTIVE)) {
      report->bad_already_inactive.insert(q.first);
      dangerous = true;
    }
    // 委托 OSDMap 按池规则判断剩余成员是否低于最低要求。
    bool below_min_size = pi && osdmap.num_acting_below_min_size(
      *pi, std::vector<int>(pg_acting.begin(), pg_acting.end()));
    if (below_min_size) {
      report->bad_become_inactive.insert(q.first);
      dangerous = true;
    }
    // 任一危险条件成立就禁止整组停机。
    if (dangerous) {
      report->not_ok.insert(q.first);
    } else {
      report->ok.insert(q.first);
      // 仍可用也可能进一步降级，按原有状态区分影响。
      if (q.second.state & PG_STATE_DEGRADED) {
	report->ok_become_more_degraded.insert(q.first);
      } else {
	report->ok_become_degraded.insert(q.first);
      }
    }
  }
  dout(20) << osds << " -> " << report->ok.size() << " ok, "
	   << report->not_ok.size() << " not ok, "
	   << report->unknown.size() << " unknown"
	   << dendl;
}

// 从指定集合出发沿 CRUSH 父级逐层尝试扩大可同时停机的批次。
void DaemonServer::_maximize_ok_to_stop_set(
  const std::set<int>& orig_osds,
  unsigned max,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  offline_pg_report *out_report)
{
  dout(20) << "orig_osds " << orig_osds << " max " << max << dendl;
  // 先验证原始集合，原集合不安全时不尝试删减用户指定成员。
  _check_offlines_pgs(orig_osds, osdmap, pgmap, out_report);
  if (!out_report->ok_to_stop()) {
    return;
  }
  // 已达数量限制时直接保留首轮结果。
  if (orig_osds.size() >= max) {
    // already at max
    return;
  }

  // semi-arbitrarily start with the first osd in the set
  offline_pg_report report;
  std::set<int> osds = orig_osds;
  // 从集合中编号最小的 OSD 开始寻找邻近候选。
  int parent = *osds.begin();
  std::set<int> children;

  while (true) {
    // identify the next parent
    // 逐轮向上一级查找，找不到父级时保留最近一次安全结果。
    int r = osdmap.crush->get_immediate_parent_id(parent, &parent);
    if (r < 0) {
      return;  // just go with what we have so far!
    }

    // get candidate additions that are beneath this point in the tree
    // 每层重新收集全部后代，查询失败也不丢弃已验证的集合。
    children.clear();
    r = osdmap.crush->get_all_children(parent, &children);
    if (r < 0) {
      return;  // just go with what we have so far!
    }
    dout(20) << "  parent " << parent << " children " << children << dendl;

    // try adding in more osds
    int failed = 0;  // how many children we failed to add to our set
    // 仅试探在线且尚未入选的叶子，跳过负编号的桶。
    for (auto o : children) {
      if (o >= 0 && osdmap.is_up(o) && osds.count(o) == 0) {
	osds.insert(o);
	// 加入一个候选后按整组重新计算，单独安全并不代表同时安全。
	_check_offlines_pgs(osds, osdmap, pgmap, &report);
	// 回退本次新增项，继续检查同层其他成员。
	if (!report.ok_to_stop()) {
	  osds.erase(o);
	  ++failed;
	  continue;
	}
	// 仅成功时替换输出，达到上限立即停止。
	*out_report = report;
	if (osds.size() == max) {
	  dout(20) << " hit max" << dendl;
	  return;  // yay, we hit the max
	}
      }
    }

    // 本层有失败便不再上探，结果不保证是全局最大集合。
    if (failed) {
      // we hit some failures; go with what we have
      dout(20) << " hit some peer failures" << dendl;
      return;
    }
  }
}

// 将原始范围、当前建议批次、已升级项和未知版本项一起替换。
void DaemonServer::_update_upgraded_osds(
  const std::vector<int>& orig_osds,
  const std::vector<int>& to_upgrade,
  const std::vector<int>& upgraded,
  const std::vector<int>& version_unknown,
  upgrade_osd_report *report)
{
  // reset output
  *report = upgrade_osd_report();
  report->osds = orig_osds;
  report->ok_upgrade = to_upgrade;
  report->ok_upgraded = upgraded;
  report->bad_no_version = version_unknown;
}

// 限制升级检查可展开的 CRUSH 层级，空名称也不接受。
bool DaemonServer::_valid_bucket_type_for_upgrade_check(
  std::string_view bucket_type_str)
{
  if (bucket_type_str.empty()) {
    dout(20) << "bucket type string is empty!" << dendl;
    return false;
  }

  // 仅支持机架、机箱、主机和单个 OSD。
  return (bucket_type_str == "rack" || bucket_type_str == "chassis" ||
          bucket_type_str == "host" || bucket_type_str == "osd");
}

// 从指定 CRUSH 项展开升级候选，并优先排列承载 PG 较少的 OSD。
int DaemonServer::_populate_crush_bucket_osds(
  const int item_id,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  std::vector<int>& crush_bucket_osds,
  std::ostream *ss)
{
  int r = 0;
  // 桶类型查询返回负值时按类型零的叶子处理。
  int btype = osdmap.crush->get_bucket_type(item_id);
  if (btype < 0) {
    // For negative type an OSD may be assumed
    btype = 0;
  }
  // 解析名称和类型，便于向调用者指出不支持的层级。
  std::string item_name = osdmap.crush->get_item_name(item_id);
  std::string bucket_type_str = osdmap.crush->get_type_name(btype);
  // 类型不在允许范围时返回不支持，说明流允许为空。
  if (!_valid_bucket_type_for_upgrade_check(bucket_type_str)) {
    ostringstream os;
    os << "crush bucket \"" << item_name << "\" of type "
       << "\"" << bucket_type_str << "\" is incompatible for "
       << "upgradability check; valid types are: 'rack', 'chassis', "
       << "'host' and 'osd'";
    if (ss) {
      *ss << os.str();
    }
    dout(20) << os.str() << dendl;
    return -ENOTSUP;
  }
  dout(20) << "bucket type of parent " << item_name << " is "
             << bucket_type_str << dendl;

  std::vector<std::string> bucket_names;
  // get candidate additions that are beneath this point in the tree
  // 机架和机箱先分解为直接子项，再分别展开其下的 OSD。
  if (bucket_type_str == "rack" || bucket_type_str == "chassis") {
    std::list<int> crush_bucket_children;
    // Get the list of children
    // 没有可枚举的子项时返回未找到。
    if (osdmap.crush->get_children(item_id, &crush_bucket_children) <= 0) {
      ostringstream os;
      os << "crush bucket \"" << item_name << "\" of type: "
         << bucket_type_str << " has no children!";
      if (ss) {
        *ss << os.str();
      }
      dout(20) << os.str() << dendl;
      return -ENOENT;
    }
    // create a list of bucket names pertaining to each child in the tree
    // 将子项编号转成后续按名称查询所需的键。
    for (const auto &child : crush_bucket_children) {
      bucket_names.push_back(osdmap.crush->get_item_name(child));
    }
  // 主机和单个 OSD 直接使用自身名称。
  } else if (bucket_type_str == "host" || bucket_type_str == "osd") {
    bucket_names.push_back(item_name);
  }

  // The following struct is to help re-order the
  // osds based on the number of pgs on them.
  // 暂存排序所需的编号和负载，避免比较时重复查图。
  struct pgs_per_osd {
    // 同等负载下按编号确定先后。
    int osd_id;
    // 记录该 OSD 在本次 PGMap 中的 PG 数。
    size_t num_pgs;
  };
  std::vector<pgs_per_osd> child_bucket_pgs_per_osd;
  // get osds under each child bucket and associate with their PG counts
  // 每个名称单独展开为去重集合，再合入全局排序列表。
  for (const auto &name : bucket_names) {
    std::set<int> tmp_bucket_osds;
    // 任一名称解析失败即返回原错误，不输出部分排序结果。
    r = osdmap.get_osds_by_bucket_name(name, &tmp_bucket_osds);
    if (r < 0) {
      ostringstream os;
      os << "cannot parse crush bucket:\"" << name
         << "\" of type: " << bucket_type_str << ". "
         << "got error code: " << r;
      if (ss) {
        *ss << os.str();
      }
      dout(20) << os.str() << dendl;
      return r;
    }
    // 对每个叶子从 PGMap 取得本轮负载。
    for (const auto &osd : tmp_bucket_osds) {
      child_bucket_pgs_per_osd.push_back({osd, pgmap.get_num_pg_by_osd(osd)});
    }
    dout(20) << "picked osds: " << tmp_bucket_osds
             << " from bucket: " << name << dendl;
  }

  /**
   * Sort all collected osds globally based on the number of pgs (ascending)
   * they host and update the crush_bucket_osds vector with the same order.
   */
  // 跨子项按 PG 数升序排列，数量相同再按编号升序排列。
  std::sort(child_bucket_pgs_per_osd.begin(), child_bucket_pgs_per_osd.end(),
            [](const pgs_per_osd& a, const pgs_per_osd& b) {
      return std::tie(a.num_pgs, a.osd_id) < std::tie(b.num_pgs, b.osd_id);
  });
  crush_bucket_osds.reserve(
    crush_bucket_osds.size() + child_bucket_pgs_per_osd.size());
  // 将排好序的编号追加给调用者，后面的缩减步骤会保留前缀。
  for (const auto &item : child_bucket_pgs_per_osd) {
    crush_bucket_osds.push_back(item.osd_id);
  }

  return r;
}

// 先筛版本，再用停机检查缩小升级批次并逐个尝试补足。
void DaemonServer::_maximize_ok_to_upgrade_set(
  const std::vector<int>& orig_osds,
  unsigned max,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  std::string_view ceph_version_new,
  upgrade_osd_report *out_osd_report,
  offline_pg_report *out_pg_report,
  std::ostream *ss)
{
  std::vector<int> to_upgrade;
  std::vector<int> upgraded;
  std::vector<int> version_unknown;

  dout(20) << "orig_osds " << orig_osds
           << " new ceph_version " << ceph_version_new << dendl;
  // Filter osds not yet running the new ceph_version.
  // Limit the check for safe upgrade to only the set
  // of OSDs that are still running the older version.
  // 保留按 PG 数排好的次序，逐个查看缓存中的短版本。
  for (const auto& osd : orig_osds) {
    auto osd_id = "osd." + std::to_string(osd);
    auto ver = get_osd_metadata("ceph_version_short", osd_id);
    if (ver.has_value()) {
      // 只比较是否完全相等，版本不同即列为候选，不判断新旧方向。
      if (*ver != ceph_version_new) {
        to_upgrade.push_back(osd);
      } else {
        upgraded.push_back(osd);
      }
    } else {
      derr << "couldn't determine 'ceph_version_short' for "
           << osd_id << dendl;
      // 未知版本单独记录，不能当成待升级项。
      version_unknown.push_back(osd);
    }
  }

  dout(20) << "osds to upgrade: " << to_upgrade << dendl;
  dout(20) << "osds upgraded: " << upgraded << " running new version("
           << ceph_version_new << ")" << dendl;

  // Check if all OSDs are upgraded
  // 先生成完整分类，使提前退出也能说明原因。
  _update_upgraded_osds(orig_osds, to_upgrade, upgraded,
    version_unknown, out_osd_report);
  // 任一版本未知就结束本次检查，保留已分类的候选，尚未验证它们能否同时停机。
  if (!out_osd_report->bad_no_version.empty()) {
    dout(20) << "'ceph_version_short' on osds couldn't be determined" << dendl;
    return;
  }
  // 全部匹配目标时无需再模拟停机。
  if (out_osd_report->all_osds_upgraded()) {
    dout(20) << "all osds are upgraded!" << dendl;
    return;
  }

  // Re-try until we can find a safe subset of OSDs to upgrade.
  // On each attempt reduce the original set of OSDs to check by a
  // factor defined by 'mgr_osd_upgrade_check_convergence_factor'.
  // If no safe number can be found after all attempts, a minimum of
  // 1 OSD is attempted.
  // 收敛系数决定一次失败后保留的候选前缀比例。
  const double convergence_factor =
    g_conf().get_val<double>("mgr_osd_upgrade_check_convergence_factor");
  size_t osd_subset_count = to_upgrade.size();
  std::vector<int> osds = to_upgrade;
  // 从全部待升级项开始，每轮针对当前前缀重算 PG 影响。
  while (true) {
    // reset pg report
    *out_pg_report = offline_pg_report();
    // Check impact to PGs with the filtered set. Use the existing
    // ok-to-stop logic for this purpose.
    // 复用停机判断，降级但仍满足池最低要求的批次仍可能通过。
    _check_offlines_pgs(osds, osdmap, pgmap, out_pg_report);
    // 先满足可同时停机的条件，再应用用户指定的数量上限。
    if (out_pg_report->ok_to_stop()) {
      // we have a set that can be upgraded. But if it still exceeds
      // the 'max' criteria set by the user, prune the to_upgrade
      // vector further to hold only 'max' number of osds. For
      // safety, run the offline pg check before returning.
      // 截断后回到循环重新验证，确保两份报告对应同一集合。
      if (osd_subset_count > max) {
        osd_subset_count = max;
        osds.resize(osd_subset_count);
        continue;
      }
      // 用验证通过的子集替换初始候选，保留全桶的版本分类。
      _update_upgraded_osds(orig_osds, osds, upgraded,
                            version_unknown, out_osd_report);
      if (out_osd_report->ok_to_upgrade()) {
        // Found a safe subset! Break and generate the output.
        dout(20) << "found " << osd_subset_count << " OSDs that are "
                 << "safe to upgrade." << dendl;
        break;
      }
    }
    // The offline pg check failed. Trigger the reduction logic.
    // 缩到首个候选仍失败时清空建议批次，不会改试其他单项。
    if (osd_subset_count == 1) {
      // This means that there's no safe set of OSDs to upgrade.
      // This probably indicates a problem with the cluster configuration.
      osds.clear();
      _update_upgraded_osds(orig_osds, osds, upgraded,
        version_unknown, out_osd_report);
      return;
    }
    // Reduce the number of OSDs in the set by the convergence factor.
    // 按比例取整并至少保留一个候选，供下一轮验证。
    osd_subset_count = std::max<size_t>(
      1, static_cast<size_t>(osd_subset_count * convergence_factor));
    // Prune the 'to-upgrade' set to hold the new subset of OSDs
    // 只截去尾部，优先保留 PG 数较少的候选。
    osds.resize(osd_subset_count);
  }

  // 安全前缀已达上限时无需补选。
  if (osds.size() == max) {
   // already at max
   dout(20) << "to_upgrade(" << osds.size() << ") == "
            <<  " max(" << max << ")" << dendl;
   return;
  }

  /**
   * Handle case if 'max' criteria is not met and there are OSDs
   * not yet considered from the to_upgrade vector. This can
   * happen depending on the value of the convergence factor
   * resulting in some residual OSDs in the crush bucket
   * not participating in the initial offline pg check. Consider
   * the residual OSDs and try maximizing the upgrade set.
   */
  // 尚有剩余名额和被截掉的候选时才逐项扩展。
  if (osds.size() < max && osds.size() < to_upgrade.size()) {
    // Avoid reallocations as we won't exceed max
    osds.reserve(max);
    int failed = 0;
    dout(20) << "Maximization phase: testing candidate subset [ ";
    for (auto it = to_upgrade.begin() + osd_subset_count;
         it != to_upgrade.end();
         ++it) {
      *_dout << *it << " ";
    }
    *_dout << "]" << dendl;

    // 从前缀末尾继续检查，失败的候选不阻止试探后续项。
    for(size_t i = osd_subset_count;
        i < to_upgrade.size() && osds.size() < max;
        ++i) {
      int candidate = to_upgrade[i];
      osds.push_back(candidate);
      // offline pg check with new osd
      offline_pg_report _pg_report;
      // 临时加入一项后重算整组，避免覆盖上一次安全报告。
      _check_offlines_pgs(osds, osdmap, pgmap, &_pg_report);
      if (_pg_report.ok_to_stop()) {
        upgrade_osd_report _osd_report;
        _update_upgraded_osds(orig_osds, osds, upgraded,
                              version_unknown, &_osd_report);
        // 两份判断均通过才一起移交结果并保留该成员。
        if (_osd_report.ok_to_upgrade()) {
          // avoid deep copies as the reports may be huge
          *out_pg_report = std::move(_pg_report);
          *out_osd_report = std::move(_osd_report);
          continue;
        }
      }
      // pg check or osd report failed, disregard osd
      // 本轮未通过时仅撤销最后加入的候选。
      osds.pop_back();
      ++failed;
    }
    if (osds.size() == max) {
      dout(20) << " hit max" << dendl;
    }
    if (osds.size() > osd_subset_count) {
      dout(20) << "found " << osds.size() - osd_subset_count
               << " additional OSD(s) to upgrade" << dendl;
    }
    if (failed) {
      // we hit some failures; go with what we have
      dout(20) << " hit some peer failures" << dendl;
    }
  }
}

// 从本地守护进程索引读取非空元数据，缺失时不阻塞等待 MON。
std::optional<std::string> DaemonServer::get_osd_metadata(
  const std::string& name,
  const std::string& osd_id)
{
    if (g_conf().get_val<bool>("mgr_test_metadata_error")) {
      return std::nullopt;
    }

    // 先将带类型的名称解析为索引键，格式错误返回空值。
    auto [key, valid] = DaemonKey::parse(osd_id);
    if (!valid) {
      derr << "invalid daemon name: use <type>.<id>" << dendl;
      return std::nullopt;
    }
    // 未登记的 OSD 无法参与版本判断。
    DaemonStatePtr daemon = daemon_state.get(key);
    if (!daemon) {
      derr << "daemon " << osd_id << " not found!" << dendl;
      return std::nullopt;
    }

    // 在实例锁内查找并复制值，避免并发元数据刷新使迭代器失效。
    std::lock_guard l(daemon->lock);
    auto p = daemon->metadata.find(name);
    // 缺字段和空字符串统一视为版本未知。
    if (p != daemon->metadata.end() && !p->second.empty()) {
      return p->second;
    }
    return std::nullopt;
}

void upgrade_osd_report::dump(Formatter *f) const {
  f->dump_bool("ok_to_upgrade", ok_to_upgrade());
  f->dump_bool("all_osds_upgraded", all_osds_upgraded());

  f->open_array_section("osds_in_crush_bucket");
  for (auto o : osds) {
    f->dump_int("osd", o);
  }
  f->close_section();

  f->open_array_section("osds_ok_to_upgrade");
  for (auto o : ok_upgrade) {
    f->dump_int("ok_upgrade", o);
  }
  f->close_section();

  f->open_array_section("osds_upgraded");
  for (auto o : ok_upgraded) {
    f->dump_int("ok_upgraded", o);
  }
  f->close_section();

  f->open_array_section("bad_no_version");
  for (auto o : bad_no_version) {
    f->dump_int("bad_no_version", o);
  }
  f->close_section();
}

// 共用命令入口先确定协议和权限，再选择本地、MON 或模块执行路径。
bool DaemonServer::_handle_command(
  std::shared_ptr<CommandContext>& cmdctx)
{
  MessageRef m;
  bool admin_socket_cmd = false;
  // 通用消息还要区分定向管理命令和旧式 mgr 命令。
  if (cmdctx->m_tell) {
    m = cmdctx->m_tell;
    // a blank fsid in MCommand signals a legacy client sending a "mon-mgr" CLI
    // command.
    // 非零集群标识选择管理套接字路径，这里只检查是否为空。
    admin_socket_cmd = (cmdctx->m_tell->fsid != uuid_d());
  } else {
    m = cmdctx->m_mgr;
  }
  // 从连接私有数据取认证会话，缺失时消费消息且不回包。
  auto priv = m->get_connection()->get_priv();
  auto session = static_cast<MgrSession*>(priv.get());
  if (!session) {
    return true;
  }
  // 首条命令补全来源实例名，权限主体仍取自认证会话。
  if (session->inst.name == entity_name_t()) {
    session->inst.name = m->get_source();
  }

  std::map<string,string> param_str_map;
  std::stringstream ss;
  int r = 0;

  // 命令片段无法解析为参数表时立即返回解析说明。
  if (!cmdmap_from_json(cmdctx->cmd, &(cmdctx->cmdmap), ss)) {
    cmdctx->reply(-EINVAL, ss);
    return true;
  }

  string prefix;
  // 取出统一路由键，后续权限和处理器选择使用同一前缀。
  cmd_getval(cmdctx->cmdmap, "prefix", prefix);
  dout(10) << "decoded-size=" << cmdctx->cmdmap.size() << " prefix=" << prefix << dendl;

  boost::scoped_ptr<Formatter> f;
  {
    std::string format;
    // 带指定后缀的命令强制使用 JSON，其余默认使用纯文本。
    if (boost::algorithm::ends_with(prefix, "_json")) {
      format = "json";
    } else {
      format = cmd_getval_or<string>(cmdctx->cmdmap, "format", "plain");
    }
    f.reset(Formatter::create(format));
  }

  // this is just for mgr commands - admin socket commands will fall
  // through and use the admin socket version of
  // get_command_descriptions
  // 普通命令发现请求在执行权限检查前汇总注册表和内置描述。
  if (prefix == "get_command_descriptions" && !admin_socket_cmd) {
    dout(10) << "reading commands from python modules" << dendl;
    // 从注册表取得转换为 MON 命令格式的模块描述。
    const auto py_commands = py_modules.get_commands();

    int cmdnum = 0;
    JSONFormatter f;
    f.open_object_section("command_descriptions");

    auto dump_cmd = [&cmdnum, &f, m](const MonCommand &mc){
      ostringstream secname;
      secname << "cmd" << std::setfill('0') << std::setw(3) << cmdnum;
      // 按连接协商的特性编码描述，使客户端能解析参数和权限要求。
      dump_cmddesc_to_json(&f, m->get_connection()->get_features(),
                           secname.str(), mc.cmdstring, mc.helpstring,
                           mc.module, mc.req_perms, 0);
      cmdnum++;
    };

    // 模块命令与内置命令共用连续编号。
    for (const auto &pyc : py_commands) {
      dump_cmd(pyc);
    }

    for (const auto &mgr_cmd : mgr_commands) {
      dump_cmd(mgr_cmd);
    }

    f.close_section();	// command_descriptions
    // 完整描述写入数据区后直接回包，不执行具体命令。
    f.flush(cmdctx->odata);
    cmdctx->reply(0, ss);
    return true;
  }

  // lookup command
  // 先查内置描述，再为参数级权限规则准备字符串表。
  const MonCommand *mgr_cmd = _get_mgrcommand(prefix, mgr_commands);
  _generate_command_map(cmdctx->cmdmap, param_str_map);

  bool is_allowed = false;
  ModuleCommand py_command;
  // 定向管理命令必须具备全部权限。
  if (admin_socket_cmd) {
    // admin socket commands require all capabilities
    is_allowed = session->caps.is_allow_all();
  // 只有未匹配内置描述时才从注册表解析模块归属。
  } else if (!mgr_cmd) {
    // Resolve the command to the name of the module that will
    // handle it (if the command exists)
    // 汇总各模块加载时登记的命令描述，匹配到前缀后仍须另查模块是否启用和激活。
    auto py_commands = py_modules.get_py_commands();
    for (const auto &pyc : py_commands) {
      // 从带参数说明的描述提取命令前缀，模块命令要求精确相等。
      auto pyc_prefix = cmddesc_get_prefix(pyc.cmdstring);
      if (pyc_prefix == prefix) {
        py_command = pyc;
        break;
      }
    }

    // 将模块声明的权限和实际模块名一起交给会话检查。
    MonCommand pyc = {"", "", "py", py_command.perm};
    is_allowed = _allowed_command(session, "py", py_command.module_name,
                                  prefix, cmdctx->cmdmap, param_str_map,
                                  &pyc);
  } else {
    // validate user's permissions for requested command
    // 内置命令以描述中的服务名和权限位检查访问。
    is_allowed = _allowed_command(session, mgr_cmd->module, "",
      prefix, cmdctx->cmdmap,  param_str_map, mgr_cmd);
  }

  // 拒绝时先写审计信息，再以权限错误终止分发。
  if (!is_allowed) {
      log_access_denied(cmdctx, session, ss);
      cmdctx->reply(-EACCES, ss);
      return true;
  }

  audit_clog->debug()
    << "from='" << session->inst << "' "
    << "entity='" << session->entity_name << "' "
    << "cmd=" << cmdctx->cmd << ": dispatch";

  if (admin_socket_cmd) {
    // 将原消息移交管理套接字队列，此处不再发送普通命令回复。
    cct->get_admin_socket()->queue_tell_command(cmdctx->m_tell);
    return true;
  }

  // Track non-admin mgr ops only
  MessageRef mref = m.get();
  MgrOpRequestRef op = op_tracker.create_request<MgrOpRequest, MessageRef>(mref);

  op->mark_started();

  // ----------------
  // service map commands
  // 服务图查询读取 ClusterState 已收到的版本。
  if (prefix == "service dump") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    cluster_state.with_servicemap([&](const ServiceMap &service_map) {
	f->dump_object("service_map", service_map);
      });
    f->flush(cmdctx->odata);
    cmdctx->reply(0, ss);
    return true;
  }
  // 状态查询实际遍历待发服务图，因此成员可能与已收到的版本不同。
  if (prefix == "service status") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    // only include state from services that are in the persisted service map
    f->open_object_section("service_status");
    for (auto& [type, service] : pending_service_map.services) {
      // 跳过原生 Ceph 实体，只查看服务实例。
      if (ServiceMap::is_normal_ceph_entity(type)) {
        continue;
      }

      f->open_object_section(type.c_str());
      for (auto& q : service.daemons) {
	f->open_object_section(q.first.c_str());
	DaemonKey key{type, q.first};
	// 此路径要求每个待发服务实例都已建索引。
	ceph_assert(daemon_state.exists(key));
	auto daemon = daemon_state.get(key);
	// 在实例锁内一并读取状态、状态更新时间和最近心跳。
	std::lock_guard l(daemon->lock);
	f->dump_stream("status_stamp") << daemon->service_status_stamp;
	f->dump_stream("last_beacon") << daemon->last_service_beacon;
	f->open_object_section("status");
	for (auto& r : daemon->service_status) {
	  f->dump_string(r.first.c_str(), r.second);
	}
	f->close_section();
	f->close_section();
      }
      f->close_section();
    }
    f->close_section();
    f->flush(cmdctx->odata);
    cmdctx->reply(0, ss);
    return true;
  }

  // 修改当前进程的配置，成功时才通知观察者。
  if (prefix == "config set") {
    std::string key;
    std::string val;
    cmd_getval(cmdctx->cmdmap, "key", key);
    cmd_getval(cmdctx->cmdmap, "value", val);
    r = cct->_conf.set_val(key, val, &ss);
    if (r == 0) {
      cct->_conf.apply_changes(nullptr);
    }
    // 此处固定回复零，设置失败的说明由输出流携带。
    cmdctx->reply(0, ss);
    return true;
  }

  // -----------
  // PG commands

  // 单个 PG 的清理或修复请求发往当前实际主 OSD。
  if (prefix == "pg scrub" ||
      prefix == "pg repair" ||
      prefix == "pg deep-scrub") {
    string scrubop = prefix.substr(3, string::npos);
    pg_t pgid;
    spg_t spgid;
    string pgidstr;
    cmd_getval(cmdctx->cmdmap, "pgid", pgidstr);
    // 先区分编号格式错误与合法编号对应的 PG 不存在。
    if (!pgid.parse(pgidstr.c_str())) {
      ss << "invalid pgid '" << pgidstr << "'";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    bool pg_exists = false;
    // 用当前池和 PG 范围验证目标是否存在。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	pg_exists = osdmap.pg_exists(pgid);
      });
    if (!pg_exists) {
      ss << "pg " << pgid << " does not exist";
      cmdctx->reply(-ENOENT, ss);
      return true;
    }
    int acting_primary = -1;
    epoch_t epoch;
    // 再次读图时一起取得版本和主分片，供 OSD 判断请求所依据的映射。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	epoch = osdmap.get_epoch();
	osdmap.get_primary_shard(pgid, &acting_primary, &spgid);
      });
    // 尚未选出主 OSD 时让调用方稍后重试。
    if (acting_primary == -1) {
      ss << "pg " << pgid << " has no primary osd";
      cmdctx->reply(-EAGAIN, ss);
      return true;
    }
    // 路由表缺少主 OSD 编号时返回可重试错误。
    auto p = osd_cons.find(acting_primary);
    if (p == osd_cons.end()) {
      ss << "pg " << pgid << " primary osd." << acting_primary
	 << " is not currently connected";
      cmdctx->reply(-EAGAIN, ss);
      return true;
    }
    // 逐连接发送，编号键存在但集合为空时循环也可能一次都不执行。
    for (auto& con : p->second) {
      assert(HAVE_FEATURE(con->get_features(), SERVER_OCTOPUS));
      std::vector<spg_t> pgs = { spgid };
      // 消息携带集群标识、映射版本和分片，并区分修复与深度清理。
      con->send_message(new MOSDScrub2(monc->get_fsid(),
				       epoch,
				       pgs,
				       scrubop == "repair",
				       scrubop == "deep-scrub"));
    }
    ss << "instructing pg " << spgid << " on osd." << acting_primary
       << " to " << scrubop;
    // 此处没有等待 OSD 完成清理。
    cmdctx->reply(0, ss);
    return true;
  // 按 OSD 发起时先把目标表达式展开为在线编号集合。
  } else if (prefix == "osd scrub" ||
	      prefix == "osd deep-scrub" ||
	      prefix == "osd repair") {
    string whostr;
    cmd_getval(cmdctx->cmdmap, "who", whostr);
    std::vector<string> pvec;
    get_str_vec(prefix, pvec);

    std::set<int> osds;
    // 三种通配写法均枚举当前所有在线 OSD。
    if (whostr == "*" || whostr == "all" || whostr == "any") {
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	  for (int i = 0; i < osdmap.get_max_osd(); i++)
	    if (osdmap.is_up(i)) {
	      osds.insert(i);
	    }
	});
    } else {
      // 单目标先解析编号，非法输入直接报参数错误。
      long osd = parse_osd_id(whostr.c_str(), &ss);
      if (osd < 0) {
	ss << "invalid osd '" << whostr << "'";
	cmdctx->reply(-EINVAL, ss);
	return true;
      }
      // 通过映射核实在线状态，离线时提示稍后重试。
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	  if (osdmap.is_up(osd)) {
	    osds.insert(osd);
	  }
	});
      if (osds.empty()) {
	ss << "osd." << osd << " is not up";
	cmdctx->reply(-EAGAIN, ss);
	return true;
      }
    }
    std::set<int> sent_osds, failed_osds;
    // 每个目标独立生成主分片列表，分别统计路由命中和缺失。
    for (auto osd : osds) {
      std::vector<spg_t> spgs;
      epoch_t epoch;
      // 从 PGMap 取关联 PG，再用 OSDMap 筛出由此 OSD 担任主角色的分片。
      cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pgmap) {
	  epoch = osdmap.get_epoch();
	  auto p = pgmap.pg_by_osd.find(osd);
	  if (p != pgmap.pg_by_osd.end()) {
	    for (auto pgid : p->second) {
	      int primary;
	      spg_t spg;
	      osdmap.get_primary_shard(pgid, &primary, &spg);
	      // 排除仅承载副本的 PG。
	      if (primary == osd) {
		spgs.push_back(spg);
	      }
	    }
	  }
	});
      auto p = osd_cons.find(osd);
      // 按编号键是否存在分类，缺少路由时仍继续其他目标。
      if (p == osd_cons.end()) {
	failed_osds.insert(osd);
      } else {
        sent_osds.insert(osd);
        for (auto& con : p->second) {
	  // 同一目标的主分片合并到一条消息，按连接分别发送。
	  con->send_message(new MOSDScrub2(monc->get_fsid(),
                                           epoch,
                                           spgs,
                                           pvec.back() == "repair",
                                           pvec.back() == "deep-scrub"));
        }
      }
    }
    // 全部路由缺失时生成失败说明，部分缺失则同时列出两组编号。
    if (failed_osds.size() == osds.size()) {
      ss << "failed to instruct osd(s) " << osds << " to " << pvec.back()
	 << " (not connected)";
      r = -EAGAIN;
    } else {
      ss << "instructed osd(s) " << sent_osds << " to " << pvec.back();
      if (!failed_osds.empty()) {
	ss << "; osd(s) " << failed_osds << " were not connected";
      }
      r = 0;
    }
    // 实际回复固定传零，即使上面已将局部返回码设为可重试错误。
    cmdctx->reply(0, ss);
    return true;
  // 以池为范围时先按主 OSD 汇总各池分片。
  } else if (prefix == "osd pool scrub" ||
             prefix == "osd pool deep-scrub" ||
             prefix == "osd pool repair") {
    std::vector<string> pool_names;
    cmd_getval(cmdctx->cmdmap, "who", pool_names);
    // 必须指定至少一个池，避免空请求被当作全部池。
    if (pool_names.empty()) {
      ss << "must specify one or more pool names";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    epoch_t epoch;
    std::map<int32_t, std::vector<pg_t>> pgs_by_primary; // legacy
    std::map<int32_t, std::vector<spg_t>> spgs_by_primary;
    // 在同一次读图中解析所有池并记录发送所需版本。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
      epoch = osdmap.get_epoch();
      for (auto& pool_name : pool_names) {
        auto pool_id = osdmap.lookup_pg_pool_name(pool_name);
        // 任何池名无效都停止分组，发送前统一返回错误。
        if (pool_id < 0) {
          ss << "unrecognized pool '" << pool_name << "'";
          r = -ENOENT;
          return;
        }
        auto pool_pg_num = osdmap.get_pg_num(pool_id);
        // 按当前 PG 数枚举池内编号，无法取得主分片的项跳过。
        for (int i = 0; i < pool_pg_num; i++) {
          pg_t pg(i, pool_id);
          int primary;
          spg_t spg;
          auto got = osdmap.get_primary_shard(pg, &primary, &spg);
          if (!got)
            continue;
          pgs_by_primary[primary].push_back(pg);
          // 实际发送使用含分片号的分组。
          spgs_by_primary[primary].push_back(spg);
        }
      }
    });
    if (r < 0) {
      cmdctx->reply(r, ss);
      return true;
    }
    // 每个主 OSD 一组，前面已发出的消息不会因后续失败而撤销。
    for (auto& it : spgs_by_primary) {
      auto primary = it.first;
      auto p = osd_cons.find(primary);
      // 缺少任一主路由便立即回复可重试错误。
      if (p == osd_cons.end()) {
        ss << "osd." << primary << " is not currently connected";
        cmdctx->reply(-EAGAIN, ss);
        return true;
      }
      for (auto& con : p->second) {
        // 向该编号下每条连接提交整组清理或修复请求。
        con->send_message(new MOSDScrub2(monc->get_fsid(),
                                         epoch,
                                         it.second,
                                         prefix == "osd pool repair",
                                         prefix == "osd pool deep-scrub"));
      }
    }
    // 分组遍历结束即回包，不等待各 PG 执行结果。
    cmdctx->reply(0, "");
    return true;
  // 按 PG 分布或空间利用率计算 OSD 权重调整方案。
  } else if (prefix == "osd reweight-by-pg" ||
	     prefix == "osd reweight-by-utilization" ||
	     prefix == "osd test-reweight-by-pg" ||
	     prefix == "osd test-reweight-by-utilization") {
    bool by_pg =
      prefix == "osd reweight-by-pg" || prefix == "osd test-reweight-by-pg";
    // 预览与实际调整共用计算过程，预览跳过向 MON 提交。
    bool dry_run =
      prefix == "osd test-reweight-by-pg" ||
      prefix == "osd test-reweight-by-utilization";
    // 过载阈值按平均水平的百分比给出，默认值为 120%。
    int64_t oload = cmd_getval_or<int64_t>(cmdctx->cmdmap, "oload", 120);
    std::set<int64_t> pools;
    std::vector<string> poolnames;
    cmd_getval(cmdctx->cmdmap, "pools", poolnames);
    // 将可选池名转换为编号集合，任一池不存在都不进入计算。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	for (const auto& poolname : poolnames) {
	  int64_t pool = osdmap.lookup_pg_pool_name(poolname);
	  if (pool < 0) {
	    ss << "pool '" << poolname << "' does not exist";
	    r = -ENOENT;
	  }
	  pools.insert(pool);
	}
      });
    if (r) {
      cmdctx->reply(r, ss);
      return true;
    }
    
    // 配置提供单个权重变动上限，命令可覆盖但必须为正。
    double max_change = g_conf().get_val<double>("mon_reweight_max_change");
    cmd_getval(cmdctx->cmdmap, "max_change", max_change);
    if (max_change <= 0.0) {
      ss << "max_change " << max_change << " must be positive";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    // 单次允许调整的 OSD 数量同样要求为正。
    int64_t max_osds = g_conf().get_val<int64_t>("mon_reweight_max_osds");
    cmd_getval(cmdctx->cmdmap, "max_osds", max_osds);
    if (max_osds <= 0) {
      ss << "max_osds " << max_osds << " must be positive";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    bool no_increasing = false;
    // 兼容旧布尔参数表示，可限制方案只降低权重。
    cmd_getval_compat_cephbool(cmdctx->cmdmap, "no_increasing", no_increasing);
    string out_str;
    mempool::osdmap::map<int32_t, uint32_t> new_weights;
    // 在同一次联合读图中计算方案，空池集合表示不限定池。
    r = cluster_state.with_osdmap_and_pgmap([&](const OSDMap &osdmap, const PGMap& pgmap) {
	return reweight::by_utilization(osdmap, pgmap,
					oload,
					max_change,
					max_osds,
					by_pg,
					pools.empty() ? NULL : &pools,
					no_increasing,
					&new_weights,
					&ss, &out_str, f.get());
      });
    if (r >= 0) {
      dout(10) << "reweight::by_utilization: finished with " << out_str << dendl;
    }
    // 先保存本地计算输出，异步回包时还可追加 MON 数据。
    if (f) {
      f->flush(cmdctx->odata);
    } else {
      cmdctx->odata.append(out_str);
    }
    // 计算失败直接返回，未向 MON 请求变更。
    if (r < 0) {
      ss << "FAILED reweight-by-pg";
      cmdctx->reply(r, ss);
      return true;
    // 没有调整项或只做预览时就地回包，保留计算返回码。
    } else if (r == 0 || dry_run) {
      ss << "no change";
      cmdctx->reply(r, ss);
      return true;
    } else {
      json_spirit::Object json_object;
      // 把各 OSD 的新权重组织为批量命令所需的字符串映射。
      for (const auto& osd_weight : new_weights) {
	json_spirit::Config::add(json_object,
				 std::to_string(osd_weight.first),
				 std::to_string(osd_weight.second));
      }
      string s = json_spirit::write(json_object);
      // 替换内层引号后将整张表嵌入外层命令的字符串参数。
      std::replace(begin(s), end(s), '\"', '\'');
      const string cmd =
	"{"
	"\"prefix\": \"osd reweightn\", "
	"\"weights\": \"" + s + "\""
	"}";
      op->mark_start_mon_command();
      // 回调接管最终应答，提交成功本身不能证明新权重已生效。
      auto on_finish = new ReplyOnFinish(cmdctx, op);
      // 由 MON 执行批量权重更新，完成时合并其数据和状态。
      monc->start_mon_command({cmd}, {},
			      &on_finish->from_mon, &on_finish->outs, on_finish);
      return true;
    }
  } else if (prefix == "osd df") {
    string method, filter;
    cmd_getval(cmdctx->cmdmap, "output_method", method);
    cmd_getval(cmdctx->cmdmap, "filter", filter);
    stringstream rs;
    r = cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pgmap) {
        // sanity check filter(s)
        if (!filter.empty() &&
             osdmap.lookup_pg_pool_name(filter) < 0 &&
            !osdmap.crush->class_exists(filter) &&
            !osdmap.crush->name_exists(filter)) {
          rs << "'" << filter << "' not a pool, crush node or device class name";
          return -EINVAL;
        }
	print_osd_utilization(osdmap, pgmap, ss,
                              f.get(), method == "tree", filter);
	cmdctx->odata.append(ss);
	return 0;
      });
    cmdctx->reply(r, rs);
    return true;
  } else if (prefix == "osd pool stats") {
    string pool_name;
    cmd_getval(cmdctx->cmdmap, "pool_name", pool_name);
    int64_t poolid = -ENOENT;
    bool one_pool = false;
    r = cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pg_map) {
        if (!pool_name.empty()) {
          poolid = osdmap.lookup_pg_pool_name(pool_name);
          if (poolid < 0) {
            ceph_assert(poolid == -ENOENT);
            ss << "unrecognized pool '" << pool_name << "'";
            return -ENOENT;
          }
          one_pool = true;
        }
        stringstream rs;
        if (f)
          f->open_array_section("pool_stats");
        else {
          if (osdmap.get_pools().empty()) {
            ss << "there are no pools!";
            goto stats_out;
          }
        }
        for (auto &p : osdmap.get_pools()) {
          if (!one_pool) {
            poolid = p.first;
          }
          pg_map.dump_pool_stats_and_io_rate(poolid, osdmap, f.get(), &rs); 
          if (one_pool) {
            break;
          }
        }
      stats_out:
        if (f) {
          f->close_section();
          f->flush(cmdctx->odata);
        } else {
          cmdctx->odata.append(rs.str());
        }
        return 0;
      });
    if (r != -EOPNOTSUPP) {
      cmdctx->reply(r, ss);
      return true;
    }
  // 永久移除前先判断是否仍有数据依赖，查询和执行共用检查。
  } else if (prefix == "osd safe-to-destroy" ||
	     prefix == "osd destroy" ||
	     prefix == "osd purge") {
    std::set<int> osds;
    int r = 0;
    // 安全性查询接受编号列表，解析后至少要有一个目标。
    if (prefix == "osd safe-to-destroy") {
      std::vector<string> ids;
      cmd_getval(cmdctx->cmdmap, "ids", ids);
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
				  r = osdmap.parse_osd_id_list(ids, &osds, &ss);
				});
      if (!r && osds.empty()) {
	ss << "must specify one or more OSDs";
	r = -EINVAL;
      }
    } else {
      int64_t id;
      // 实际销毁或清除要求提供单个编号。
      if (!cmd_getval(cmdctx->cmdmap, "id", id)) {
	r = -EINVAL;
	ss << "must specify OSD id";
      } else {
	osds.insert(id);
      }
    }
    // 输入错误直接返回，尚未进入可强制跳过的安全检查。
    if (r < 0) {
      cmdctx->reply(r, ss);
      return true;
    }
    std::set<int> active_osds, missing_stats, stored_pgs, safe_to_destroy;
    int affected_pgs = 0;
    // 结合当前映射和 PG 统计判断每个目标能否移除。
    cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pg_map) {
	// 只要存在未知 PG 就无法据此给出安全结论。
	if (pg_map.num_pg_unknown > 0) {
	  ss << pg_map.num_pg_unknown << " pgs have unknown state; cannot draw"
	     << " any conclusions";
	  r = -EAGAIN;
	  return;
	}
	int num_active_clean = 0;
	// 累加同时具备活跃和干净标志的状态组，允许附带其他标志。
	for (auto& p : pg_map.num_pg_by_state) {
	  unsigned want = PG_STATE_ACTIVE|PG_STATE_CLEAN;
	  if ((p.first & want) == want) {
	    num_active_clean += p.second;
	  }
	}
	// 逐个分类，已经不在图中的编号直接列为安全。
	for (auto osd : osds) {
	  if (!osdmap.exists(osd)) {
	    safe_to_destroy.insert(osd);
	    continue;  // clearly safe to destroy
	  }
	  auto q = pg_map.num_pg_by_osd.find(osd);
	  if (q != pg_map.num_pg_by_osd.end()) {
	    // 仍在实际集合或仅在预期集合的 OSD 都有 PG 依赖。
	    if (q->second.acting > 0 || q->second.up_not_acting > 0) {
	      active_osds.insert(osd);
	      // XXX: For overlapping PGs, this counts them again
	      affected_pgs += q->second.acting + q->second.up_not_acting;
	      continue;
	    }
	  }
	  // 全局并非全部活跃且干净时，还需检查目标本地是否仍存 PG。
	  if (num_active_clean < pg_map.num_pg) {
	    // all pgs aren't active+clean; we need to be careful.
	    auto p = pg_map.osd_stat.find(osd);
	    // 无统计或已离线时无法确认本地已清空。
	    if (p == pg_map.osd_stat.end() || !osdmap.is_up(osd)) {
	      missing_stats.insert(osd);
	      continue;
	    // 即便已退出映射集合，最近报告仍存 PG 也会阻止移除。
	    } else if (p->second.num_pgs > 0) {
	      stored_pgs.insert(osd);
	      continue;
	    }
	  }
	  safe_to_destroy.insert(osd);
	}
      });
    // 未知 PG 导致的查询失败在结构化输出前就返回。
    if (r && prefix == "osd safe-to-destroy") {
      cmdctx->reply(r, ss); // regardless of formatter
      return true;
    }
    // 汇总部分安全和各类阻塞原因，便于调用者区分处理。
    if (!r && (!active_osds.empty() ||
               !missing_stats.empty() || !stored_pgs.empty())) {
       if (!safe_to_destroy.empty()) {
         ss << "OSD(s) " << safe_to_destroy
            << " are safe to destroy without reducing data durability. ";
       }
       if (!active_osds.empty()) {
         ss << "OSD(s) " << active_osds << " have " << affected_pgs
            << " pgs currently mapped to them. ";
       }
       if (!missing_stats.empty()) {
         ss << "OSD(s) " << missing_stats << " have no reported stats, and not all"
            << " PGs are active+clean; we cannot draw any conclusions. ";
       }
       if (!stored_pgs.empty()) {
         ss << "OSD(s) " << stored_pgs << " last reported they still store some PG"
            << " data, and not all PGs are active+clean; we cannot be sure they"
            << " aren't still needed.";
       }
       // 有明确依赖时返回忙，仅缺少可信统计时允许稍后重试。
       if (!active_osds.empty() || !stored_pgs.empty()) {
         r = -EBUSY;
       } else {
         r = -EAGAIN;
       }
    }

    // 纯查询到此结束，不会提交删除命令。
    if (prefix == "osd safe-to-destroy") {
      if (!r) {
        ss << "OSD(s) " << osds << " are safe to destroy without reducing data"
           << " durability.";
      }
      if (f) {
        f->open_object_section("osd_status");
        f->open_array_section("safe_to_destroy");
        for (auto i : safe_to_destroy)
          f->dump_int("osd", i);
        f->close_section();
        f->open_array_section("active");
        for (auto i : active_osds)
          f->dump_int("osd", i);
        f->close_section();
        f->open_array_section("missing_stats");
        for (auto i : missing_stats)
          f->dump_int("osd", i);
        f->close_section();
        f->open_array_section("stored_pgs");
        for (auto i : stored_pgs)
          f->dump_int("osd", i);
        f->close_section();
        f->close_section(); // osd_status
        f->flush(cmdctx->odata);
        // 结构化查询以分类数据表达检查结果，并将本次返回码重置为零。
        r = 0;
        std::stringstream().swap(ss);
      }
      cmdctx->reply(r, ss);
      return true;
    }

    // 实际移除遇到安全检查失败时才读取强制确认参数。
    if (r) {
      bool force = false;
      cmd_getval(cmdctx->cmdmap, "force", force);
      // 未开启强制选项时兼容旧式确认参数。
      if (!force) {
        // Backward compat
        cmd_getval(cmdctx->cmdmap, "yes_i_really_mean_it", force);
      }
      // 未确认则保留错误和风险提示，明确确认才清除本地检查错误。
      if (!force) {
        ss << "\nYou can proceed by passing --force, but be warned that"
              " this will likely mean real, permanent data loss.";
      } else {
        r = 0;
      }
    }
    if (r) {
      cmdctx->reply(r, ss);
      return true;
    }
    // 将已经过检查或明确强制的请求转换为 MON 的实际执行命令。
    const string cmd =
      "{"
      "\"prefix\": \"" + prefix + "-actual\", "
      "\"id\": " + stringify(osds) + ", "
      "\"yes_i_really_mean_it\": true"
      "}";
    op->mark_start_mon_command();
    // 完成回调保留原始事务，此处只接收 MON 的说明和状态码。
    auto on_finish = new ReplyOnFinish(cmdctx, op);
    // 将实际操作交给 MON，调用方等待回调而非本地检查结果。
    monc->start_mon_command({cmd}, {}, nullptr, &on_finish->outs, on_finish);
    return true;
  // 评估临时停机后 PG 是否仍可用，不执行停机操作。
  } else if (prefix == "osd ok-to-stop") {
    std::vector<string> ids;
    cmd_getval(cmdctx->cmdmap, "ids", ids);
    std::set<int> osds;
    int64_t max = 1;
    cmd_getval(cmdctx->cmdmap, "max", max);
    int r;
    // 解析并去重请求编号，空集合不能作为扩展搜索起点。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	r = osdmap.parse_osd_id_list(ids, &osds, &ss);
      });
    if (!r && osds.empty()) {
      ss << "must specify one or more OSDs";
      r = -EINVAL;
    }
    // 数量上限只能限制新增成员，不能截断指定集合。
    if (max < (int)osds.size()) {
      max = osds.size();
    }
    if (r < 0) {
      cmdctx->reply(r, ss);
      return true;
    }
    offline_pg_report out_report;
    // 在同一组图上验证原始集合及每次扩展。
    cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pg_map) {
	_maximize_ok_to_stop_set(
	  osds, max, osdmap, pg_map,
	  &out_report);
      });
    if (!f) {
      f.reset(Formatter::create("json"));
    }
    f->dump_object("ok_to_stop", out_report);
    f->flush(cmdctx->odata);
    cmdctx->odata.append("\n");
    // 未知状态先触发可重试应答，此分支没有提前返回。
    if (!out_report.unknown.empty()) {
      ss << out_report.unknown.size() << " pgs have unknown state; "
	 << "cannot draw any conclusions";
      cmdctx->reply(-EAGAIN, ss);
    }
    // 未知集合非空也会使判断失败，因此还会调用一次忙错误应答。
    if (!out_report.ok_to_stop()) {
      ss << "unsafe to stop osd(s) at this time (" << out_report.not_ok.size() << " PGs are or would become offline)";
      cmdctx->reply(-EBUSY, ss);
    } else {
      cmdctx->reply(0, ss);
    }
    return true;
  // 按 CRUSH 范围和目标短版本选择可同时升级的批次。
  } else if (prefix == "osd ok-to-upgrade") {
    std::string crush_bucket_name;
    cmd_getval(cmdctx->cmdmap, "crush_bucket", crush_bucket_name);
    std::string ceph_version;
    cmd_getval(cmdctx->cmdmap, "ceph_version", ceph_version);
    int64_t max = 0; // default value
    cmd_getval(cmdctx->cmdmap, "max", max);
    int r;
    std::vector<int> osds_in_crush_bucket;
    // Validate max parameter
    // 负上限非法，零留作按桶大小确定上限的标记。
    if (max < 0) {
      ss << "Invalid 'max' value: " << max << ". 'max' must be non-negative.";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    // Validate ceph_version format. The pattern is generic and  matches
    // the upstream and downstream version formats. Note that the suffix
    // matches either the upstream Git format or the downstream OS format.
    std::regex ceph_version_pattern
      (R"(^(\d+)\.(\d+)\.(\d+)-(\d+)(-g[0-9a-f]+|\.el\d+[a-z]+)$)");
    std::smatch matches;
    // 短版本须整体匹配支持的构建后缀，解析失败不再展开拓扑。
    if (!std::regex_match(ceph_version, matches, ceph_version_pattern)) {
      ss << "Invalid Ceph version (short) format. The format to use is the"
         << " same as 'ceph_version_short' found in OSD metadata."
         << " Examples: \"20.3.0-3803-g63ca1ffb5a2\", \"20.1.0-144.el9cp\".";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    // Validate the crush bucket name & type. For this command the
    // bucket type is limited to 'rack', 'chassis', 'host' or 'osd'.
    // This is to help limit the number of OSDs and avoid
    // performance issues during the upgrade check.
    cluster_state.with_osdmap_and_pgmap([&](
      const OSDMap& osdmap, const PGMap& pgmap) {
        // Validate crush bucket
        // 先确认名称存在，再用对应编号展开受支持的层级。
        if (!osdmap.crush->name_exists(crush_bucket_name)) {
          ss << "\"" << crush_bucket_name << "\" does not exist";
          r = -ENOENT;
          return;
        }
        int id = osdmap.crush->get_item_id(crush_bucket_name);
        // get candidate additions that are beneath this point in the tree
        // 根据这次读图的 PG 数决定后续候选优先级。
        r = _populate_crush_bucket_osds(id, osdmap, pgmap,
                                        osds_in_crush_bucket, &ss);
        if (r != 0) {
          return;
        }
    });
    // 向调用者传递拓扑解析错误，空桶也无法选出批次。
    if (r < 0) {
      cmdctx->reply(r, ss);
      return true;
    }
    dout(20) << "Crush Bucket OSDs: " << osds_in_crush_bucket << dendl;
    if ((int)osds_in_crush_bucket.size() == 0) {
      ss << "no osds found in crush bucket: \"" << crush_bucket_name << "\"";
      cmdctx->reply(-ENOENT, ss);
      return true;
    }
    // If 'max' is not specified, limit it to the number of osds
    // in the crush bucket
    // 未指定正上限时允许检查整个候选列表。
    if (max == 0) {
      max = (int)osds_in_crush_bucket.size();
      dout(0) << "Override 'max' to " << max << ", which is the total number "
              << "of osds in crush bucket " << crush_bucket_name << dendl;
    }
    upgrade_osd_report osd_upgrade_report;
    offline_pg_report pg_offline_report;
    // 再次联合读图评估离线影响，沿用先前排列的候选顺序。
    cluster_state.with_osdmap_and_pgmap([&](
      const OSDMap& osdmap, const PGMap& pg_map) {
        _maximize_ok_to_upgrade_set(
          osds_in_crush_bucket, max, osdmap, pg_map, ceph_version,
          &osd_upgrade_report, &pg_offline_report, &ss);
      });
    if (!f) {
      f.reset(Formatter::create("json"));
    }
    f->dump_object("ok_to_upgrade", osd_upgrade_report);
    f->flush(cmdctx->odata);
    cmdctx->odata.append("\n");
    // 没有建议批次时区分统计未知、版本缺失、不可停机和全部完成。
    if (!osd_upgrade_report.ok_to_upgrade()) {
      // 未知 PG 先回复忙，后面的不可停机判断仍会执行。
      if (!pg_offline_report.unknown.empty()) {
        ss << pg_offline_report.unknown.size() << " pgs have unknown state; "
           << "cannot draw any conclusions at this time; re-try after pgs "
           << "transition to known states";
        cmdctx->reply(-EBUSY, ss);
      }
      // 缺少短版本时提示等待元数据后重试。
      if (!osd_upgrade_report.bad_no_version.empty()) {
        ss << osd_upgrade_report.bad_no_version.size()
           << " osds have unknown version; cannot draw any conclusions";
        cmdctx->reply(-EAGAIN, ss);
      }
      // 停机判断独立执行，未知 PG 也会使此条件成立。
      if (!pg_offline_report.ok_to_stop()) {
        ss << "unsafe to upgrade OSD(s) at this time (one or more"
           << " PG(s) will become offline if any OSD out of the "
           << osds_in_crush_bucket.size() << " in CRUSH bucket '"
           << crush_bucket_name << "' is stopped)";
        cmdctx->reply(-EBUSY, ss);
      }
      // ok_to_upgrade() would be false in case all osds are upgraded
      // 全部已是目标版本时按成功返回，无需选出待升级项。
      if (osd_upgrade_report.all_osds_upgraded()) {
        ss << "all " << osds_in_crush_bucket.size()
           << " osd(s) are running the new Ceph version("
           << ceph_version << ")";
        cmdctx->reply(0, ss);
      }
    } else {
      cmdctx->reply(0, ss);
    }
    return true;
  // 强制恢复、回填及取消操作共用候选筛选和主分片路由。
  } else if (prefix == "pg force-recovery" ||
  	     prefix == "pg force-backfill" ||
  	     prefix == "pg cancel-force-recovery" ||
  	     prefix == "pg cancel-force-backfill" ||
             prefix == "osd pool force-recovery" ||
             prefix == "osd pool force-backfill" ||
             prefix == "osd pool cancel-force-recovery" ||
             prefix == "osd pool cancel-force-backfill") {
    std::vector<string> vs;
    get_str_vec(prefix, vs);
    // 首词区分单 PG 列表与池范围，末词决定操作位。
    auto& granularity = vs.front();
    auto& forceop = vs.back();
    std::vector<pg_t> pgs;

    // figure out actual op just once
    int actual_op = 0;
    // 恢复与回填各有独立标志，取消时保留原类型并加取消位。
    if (forceop == "force-recovery") {
      actual_op = OFR_RECOVERY;
    } else if (forceop == "force-backfill") {
      actual_op = OFR_BACKFILL;
    } else if (forceop == "cancel-force-backfill") {
      actual_op = OFR_BACKFILL | OFR_CANCEL;
    } else if (forceop == "cancel-force-recovery") {
      actual_op = OFR_RECOVERY | OFR_CANCEL;
    }

    // 集合消除重复 PG，避免同批请求重复下发。
    std::set<pg_t> candidates; // deduped
    if (granularity == "pg") {
      // covnert pg names to pgs, discard any invalid ones while at it
      std::vector<string> pgids;
      cmd_getval(cmdctx->cmdmap, "pgid", pgids);
      for (auto& i : pgids) {
        pg_t pgid;
        // 无效 PG 编号保留错误说明，继续解析其余编号。
        if (!pgid.parse(i.c_str())) {
          ss << "invlaid pgid '" << i << "'; ";
          r = -EINVAL;
          continue;
        }
        candidates.insert(pgid);
      }
    } else {
      // per pool
      std::vector<string> pool_names;
      cmd_getval(cmdctx->cmdmap, "who", pool_names);
      // 池级请求必须给出非空池名列表。
      if (pool_names.empty()) {
        ss << "must specify one or more pool names";
        cmdctx->reply(-EINVAL, ss);
        return true;
      }
      // 按当前池规模展开全部 PG，遇到未知池则整批停止。
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
        for (auto& pool_name : pool_names) {
          auto pool_id = osdmap.lookup_pg_pool_name(pool_name);
          if (pool_id < 0) {
            ss << "unrecognized pool '" << pool_name << "'";
            r = -ENOENT;
            return;
          }
          auto pool_pg_num = osdmap.get_pg_num(pool_id);
          for (int i = 0; i < pool_pg_num; i++)
            candidates.insert({(unsigned int)i, (uint64_t)pool_id});
        }
      });
      // 池名解析失败时尚未发送任何操作。
      if (r < 0) {
        cmdctx->reply(r, ss);
        return true;
      }
    }

    // 按本地统计逐个剔除无需执行或无法判断的候选。
    cluster_state.with_pgmap([&](const PGMap& pg_map) {
      for (auto& i : candidates) {
	auto it = pg_map.pg_stat.find(i);
	// 缺失统计时记录未找到并继续筛选其他 PG。
	if (it == pg_map.pg_stat.end()) {
	  ss << "pg " << i << " does not exist; ";
	  r = -ENOENT;
          continue;
	}
        auto state = it->second.state;
	// discard pgs for which user requests are pointless
	switch (actual_op) {
        case OFR_RECOVERY:
          // 未降级且不在等待或执行恢复时跳过，允许状态已先行恢复。
          if ((state & (PG_STATE_DEGRADED |
                        PG_STATE_RECOVERY_WAIT |
                        PG_STATE_RECOVERING)) == 0) {
            // don't return error, user script may be racing with cluster.
            // not fatal.
            ss << "pg " << i << " doesn't require recovery; ";
            continue;
          // 重复强制恢复视为参数错误。
          } else  if (state & PG_STATE_FORCED_RECOVERY) {
            ss << "pg " << i << " recovery already forced; ";
            // return error, as it may be a bug in user script
            r = -EINVAL;
            continue;
          }
          break;
        case OFR_BACKFILL:
          // 回填检查使用自己的等待和执行标志，也接受降级状态。
          if ((state & (PG_STATE_DEGRADED |
                        PG_STATE_BACKFILL_WAIT |
                        PG_STATE_BACKFILLING)) == 0) {
            ss << "pg " << i << " doesn't require backfilling; ";
            continue;
          // 重复强制回填同样不下发。
          } else if (state & PG_STATE_FORCED_BACKFILL) {
            ss << "pg " << i << " backfill already forced; ";
            r = -EINVAL;
            continue;
          }
          break;
        case OFR_BACKFILL | OFR_CANCEL:
          // 未处于强制回填时无需取消。
          if ((state & PG_STATE_FORCED_BACKFILL) == 0) {
            ss << "pg " << i << " backfill not forced; ";
            continue;
          }
          break;
        case OFR_RECOVERY | OFR_CANCEL:
          // 取消恢复只作用于已带强制恢复标志的 PG。
          if ((state & PG_STATE_FORCED_RECOVERY) == 0) {
            ss << "pg " << i << " recovery not forced; ";
            continue;
          }
          break;
        default:
          ceph_abort_msg("actual_op value is not supported");
        }
	// 仅通过对应状态判断的 PG 进入发送列表。
	pgs.push_back(i);
      } // for
    });

    // respond with error only when no pgs are correct
    // yes, in case of mixed errors, only the last one will be emitted,
    // but the message presented will be fine
    // 至少一个 PG 可处理时清除前面逐项筛选的错误码，保留文字说明。
    if (pgs.size() != 0) {
      // clear error to not confuse users/scripts
      r = 0;
    }

    // optimize the command -> messages conversion, use only one
    // message per distinct OSD
    // 重新按当前映射分组，获取不到主分片的 PG 不会进入消息。
    cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	// group pgs to process by osd
	std::map<int, std::vector<spg_t>> osdpgs;
	for (auto& pgid : pgs) {
	  int primary;
	  spg_t spg;
	  if (osdmap.get_primary_shard(pgid, &primary, &spg)) {
	    osdpgs[primary].push_back(spg);
	  }
	}
	for (auto& i : osdpgs) {
	  // 只对在线主 OSD 查找连接。
	  if (osdmap.is_up(i.first)) {
	    auto p = osd_cons.find(i.first);
	    // 路由缺失会重新置为可重试错误，但不影响其余组发送。
	    if (p == osd_cons.end()) {
	      ss << "osd." << i.first << " is not currently connected";
	      r = -EAGAIN;
	      continue;
	    }
	    // 每条连接发送该主 OSD 的全部目标分片和操作位。
	    for (auto& con : p->second) {
	      con->send_message(
		new MOSDForceRecovery(monc->get_fsid(), i.second, actual_op));
	    }
	    ss << "instructing pg(s) " << i.second << " on osd." << i.first
	       << " to " << forceop << "; ";
	  }
	}
      });
    ss << std::endl;
    // 返回筛选和路由结果，不等待恢复或回填完成。
    cmdctx->reply(r, ss);
    return true;
  } else if (prefix == "config show" ||
	     prefix == "config show-with-defaults") {
    string who;
    cmd_getval(cmdctx->cmdmap, "who", who);
    // 将请求中的进程名解析为索引键，缺类型或编号时拒绝查询。
    auto [key, valid] = DaemonKey::parse(who);
    if (!valid) {
      ss << "invalid daemon name: use <type>.<id>";
      cmdctx->reply(-EINVAL, ss);
      return true;
    }
    /*
     *  RGW has the daemon name stored in the daemon metadata
     *  and uses the GID as key in the service_map.
     *  We need to match the user's query with the daemon name to
     *  find the correct key for retrieving daemon state.
     */
    string daemon_name = key.name;
    auto p = daemon_name.find("rgw");
    // 名称部分含有对应服务标识时，从网关元数据反查实际索引键。
    if (p != daemon_name.npos) {
      auto rgw_daemons = daemon_state.get_by_service("rgw");
      for (auto& rgw_daemon : rgw_daemons) {
	DaemonStatePtr daemon = rgw_daemon.second;
	string name;
	{
	  // 在实例锁内读取端口标识，此处依赖元数据中已存在该字段。
	  std::lock_guard l(daemon->lock);
	  name = daemon->metadata.find("id")->second;
	}
	/*
	 * The id stored in the metadata is the port number
	 * for the RGW daemon.
	 * In the case of multiple RGW daemons, the user might
	 * use the port number (rgw.8000) to specify the daemon.
	 */
	auto p = daemon_name.find('.');
	// 未指定端口时循环仍会继续，后续实例可覆盖先前选中的键。
	if (p == key.name.npos) {
          key = daemon->key;
	} else {
	  // if user has specified port number in the query
	  // 指定端口则取第一个标识匹配的实例。
	  if (daemon_name.substr(p + 1) == name) {
	    key = daemon->key;
	    break;
	  }
        }
      }
    }
    // 查询依赖已有配置快照，找不到实例时不向远端实时补取。
    DaemonStatePtr daemon = daemon_state.get(key);
    if (!daemon) {
      ss << "no config state for daemon " << who;
      cmdctx->reply(-ENOENT, ss);
      return true;
    }

    // 在实例锁内读取分层配置及延迟解码的默认值。
    std::lock_guard l(daemon->lock);

    int r = 0;
    string name;
    if (cmd_getval(cmdctx->cmdmap, "key", name)) {
      // handle special options
      // 集群标识直接取自 MonClient，无需查守护进程的配置层。
      if (name == "fsid") {
       cmdctx->odata.append(stringify(monc->get_fsid()) + "\n");
       cmdctx->reply(r, ss);
       return true;
      }
      // 优先返回已上报配置中优先级最高的一层。
      auto p = daemon->config.find(name);
      if (p != daemon->config.end() &&
	  !p->second.empty()) {
	cmdctx->odata.append(p->second.rbegin()->second + "\n");
      } else {
	// 没有显式值时再读取缓存的默认配置。
	auto& defaults = daemon->_get_config_defaults();
	auto q = defaults.find(name);
	if (q != defaults.end()) {
	  cmdctx->odata.append(q->second + "\n");
	// 仅 mgr 在普通默认配置也未命中时继续查模块选项。
	} else if (key.type == "mgr") {
	  // check mgr module options (key format: "mgr/<module>/<option>")
	  // name may already carry the "mgr/" prefix (e.g. "mgr/telemetry/contact")
	  // or may omit it (e.g. "telemetry/contact"); normalise to the stored form.
	  std::string lookup_key =
	    name.starts_with("mgr/") ? name : ("mgr/" + name);
	  std::string value;
	  // 统一使用带管理器前缀的键，注册表查找失败则返回未找到。
	  if (py_modules.get_module_option(lookup_key, &value)) {
	    cmdctx->odata.append(value + "\n");
	  } else {
	    r = -ENOENT;
	  }
	} else {
	  r = -ENOENT;
	}
      }
    } else if (daemon->config_defaults_bl.length() > 0) {
      TextTable tbl;
      if (f) {
	f->open_array_section("config");
      } else {
	tbl.define_column("NAME", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("VALUE", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("SOURCE", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("OVERRIDES", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("IGNORES", TextTable::LEFT, TextTable::LEFT);
      }
      if (prefix == "config show") {
	// show
	for (auto& i : daemon->config) {
	  dout(20) << " " << i.first << " -> " << i.second << dendl;
	  if (i.second.empty()) {
	    continue;
	  }
	  if (f) {
	    f->open_object_section("value");
	    f->dump_string("name", i.first);
	    f->dump_string("value", i.second.rbegin()->second);
	    f->dump_string("source", ceph_conf_level_name(
			     i.second.rbegin()->first));
	    if (i.second.size() > 1) {
	      f->open_array_section("overrides");
	      auto j = i.second.rend();
	      for (--j; j != i.second.rbegin(); --j) {
		f->open_object_section("value");
		f->dump_string("source", ceph_conf_level_name(j->first));
		f->dump_string("value", j->second);
		f->close_section();
	      }
	      f->close_section();
	    }
	    if (daemon->ignored_mon_config.count(i.first)) {
	      f->dump_string("ignores", "mon");
	    }
	    f->close_section();
	  } else {
	    tbl << i.first;
	    tbl << i.second.rbegin()->second;
	    tbl << ceph_conf_level_name(i.second.rbegin()->first);
	    if (i.second.size() > 1) {
	      list<string> ov;
	      auto j = i.second.rend();
	      for (--j; j != i.second.rbegin(); --j) {
		if (j->second == i.second.rbegin()->second) {
		  ov.push_front(string("(") + ceph_conf_level_name(j->first) +
				string("[") + j->second + string("]") +
				string(")"));
		} else {
                  ov.push_front(ceph_conf_level_name(j->first) +
                                string("[") + j->second + string("]"));

		}
	      }
	      tbl << ov;
	    } else {
	      tbl << "";
	    }
	    tbl << (daemon->ignored_mon_config.count(i.first) ? "mon" : "");
	    tbl << TextTable::endrow;
	  }
	}
	// also show mgr module options that were explicitly set
	// 查询管理器时还要合入模块注册表保存的显式配置。
	if (key.type == "mgr") {
	  for (auto& [k, v] : py_modules.get_module_config_snapshot()) {
	    // keys are "mgr/<module>/<option>"; strip the leading "mgr/"
	    std::string_view opt = std::string_view(k).substr(4);
	    if (f) {
	      f->open_object_section("value");
	      f->dump_string("name", opt);
	      f->dump_string("value", v);
	      f->dump_string("source", "mgr_module");
	      f->close_section();
	    } else {
	      tbl << opt << v << "mgr_module" << "" << "" << TextTable::endrow;
	    }
	  }
	}
      } else {
	// show-with-defaults
	auto& defaults = daemon->_get_config_defaults();
	for (auto& i : defaults) {
	  if (f) {
	    f->open_object_section("value");
	    f->dump_string("name", i.first);
	  } else {
	    tbl << i.first;
	  }
	  auto j = daemon->config.find(i.first);
	  if (j != daemon->config.end() && !j->second.empty()) {
	    // have config
	    if (f) {
	      f->dump_string("value", j->second.rbegin()->second);
	      f->dump_string("source", ceph_conf_level_name(
			       j->second.rbegin()->first));
	      if (j->second.size() > 1) {
		f->open_array_section("overrides");
		auto k = j->second.rend();
		for (--k; k != j->second.rbegin(); --k) {
		  f->open_object_section("value");
		  f->dump_string("source", ceph_conf_level_name(k->first));
		  f->dump_string("value", k->second);
		  f->close_section();
		}
		f->close_section();
	      }
	      if (daemon->ignored_mon_config.count(i.first)) {
		f->dump_string("ignores", "mon");
	      }
	      f->close_section();
	    } else {
	      tbl << j->second.rbegin()->second;
	      tbl << ceph_conf_level_name(j->second.rbegin()->first);
	      if (j->second.size() > 1) {
		list<string> ov;
		auto k = j->second.rend();
		for (--k; k != j->second.rbegin(); --k) {
		  if (k->second == j->second.rbegin()->second) {
		    ov.push_front(string("(") + ceph_conf_level_name(k->first) +
				  string("[") + k->second + string("]") +
				  string(")"));
		  } else {
                    ov.push_front(ceph_conf_level_name(k->first) +
                                  string("[") + k->second + string("]"));
		  }
		}
		tbl << ov;
	      } else {
		tbl << "";
	      }
	      tbl << (daemon->ignored_mon_config.count(i.first) ? "mon" : "");
	      tbl << TextTable::endrow;
	    }
	  } else {
	    // only have default
	    if (f) {
	      f->dump_string("value", i.second);
	      f->dump_string("source", ceph_conf_level_name(CONF_DEFAULT));
	      f->close_section();
	    } else {
	      tbl << i.second;
	      tbl << ceph_conf_level_name(CONF_DEFAULT);
	      tbl << "";
	      tbl << "";
	      tbl << TextTable::endrow;
	    }
	  }
	}
	// also show mgr module options (set values and defaults) for mgr daemons
	if (key.type == "mgr") {
	  // 一次取出模块配置快照，供各个已启用模块的选项查找。
	  auto mod_config_snapshot = py_modules.get_module_config_snapshot();
	  for (auto& module : py_modules.get_modules()) {
	    // 未启用的模块不参与默认值合并。
	    if (!module->is_enabled()) {
	      continue;
	    }
	    const std::string& mod_name = module->get_name();
	    // 逐项构造持久化配置键，显式值优先于模块声明的默认值。
	    for (auto& [opt_name, opt] : module->get_options()) {
	      std::string display_name = mod_name + "/" + opt_name;
	      std::string config_key = "mgr/" + display_name;
	      std::string value;
	      std::string source;
	      auto it = mod_config_snapshot.find(config_key);
	      if (it != mod_config_snapshot.end()) {
		value = it->second;
		source = "mgr_module";
	      } else {
		value = opt.default_value;
		source = "default";
	      }
	      if (f) {
		f->open_object_section("value");
		f->dump_string("name", display_name);
		f->dump_string("value", value);
		f->dump_string("source", source);
		f->close_section();
	      } else {
		tbl << display_name << value << source << "" << ""
		    << TextTable::endrow;
	      }
	    }
	  }
	}
      }
      if (f) {
	f->close_section();
	f->flush(cmdctx->odata);
      } else {
	cmdctx->odata.append(stringify(tbl));
      }
    }
    cmdctx->reply(r, ss);
    return true;
  } else if (prefix == "device ls") {
    std::set<string> devids;
    TextTable tbl;
    if (f) {
      f->open_array_section("devices");
      daemon_state.with_devices([&f](const DeviceState& dev) {
	  f->dump_object("device", dev);
	});
      f->close_section();
      f->flush(cmdctx->odata);
    } else {
      tbl.define_column("DEVICE", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("HOST:DEV", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("DAEMONS", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("WEAR", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("LIFE EXPECTANCY", TextTable::LEFT, TextTable::LEFT);
      auto now = ceph_clock_now();
      daemon_state.with_devices([&tbl, now](const DeviceState& dev) {
	  string h;
	  for (auto& i : dev.attachments) {
	    if (h.size()) {
	      h += " ";
	    }
	    h += std::get<0>(i) + ":" + std::get<1>(i);
	  }
	  string d;
	  for (auto& i : dev.daemons) {
	    if (d.size()) {
	      d += " ";
	    }
	    d += to_string(i);
	  }
	  char wear_level_str[16] = {0};
	  if (dev.wear_level >= 0) {
	    snprintf(wear_level_str, sizeof(wear_level_str)-1, "%d%%",
		     (int)(100.1 * dev.wear_level));
	  }
	  tbl << dev.devid
	      << h
	      << d
	      << wear_level_str
	      << dev.get_life_expectancy_str(now)
	      << TextTable::endrow;
	});
      cmdctx->odata.append(stringify(tbl));
    }
    cmdctx->reply(0, ss);
    return true;
  } else if (prefix == "device ls-by-daemon") {
    string who;
    cmd_getval(cmdctx->cmdmap, "who", who);
    if (auto [k, valid] = DaemonKey::parse(who); !valid) {
      ss << who << " is not a valid daemon name";
      r = -EINVAL;
    } else {
      auto dm = daemon_state.get(k);
      if (dm) {
	if (f) {
	  f->open_array_section("devices");
	  for (auto& i : dm->devices) {
	    daemon_state.with_device(i.first, [&f] (const DeviceState& dev) {
		f->dump_object("device", dev);
	      });
	  }
	  f->close_section();
	  f->flush(cmdctx->odata);
	} else {
	  TextTable tbl;
	  tbl.define_column("DEVICE", TextTable::LEFT, TextTable::LEFT);
	  tbl.define_column("HOST:DEV", TextTable::LEFT, TextTable::LEFT);
	  tbl.define_column("EXPECTED FAILURE", TextTable::LEFT,
			    TextTable::LEFT);
	  auto now = ceph_clock_now();
	  for (auto& i : dm->devices) {
	    daemon_state.with_device(
	      i.first, [&tbl, now] (const DeviceState& dev) {
		string h;
		for (auto& i : dev.attachments) {
		  if (h.size()) {
		    h += " ";
		  }
		  h += std::get<0>(i) + ":" + std::get<1>(i);
		}
		tbl << dev.devid
		    << h
		    << dev.get_life_expectancy_str(now)
		    << TextTable::endrow;
	      });
	  }
	  cmdctx->odata.append(stringify(tbl));
	}
      } else {
	r = -ENOENT;
	ss << "daemon " << who << " not found";
      }
      cmdctx->reply(r, ss);
    }
  } else if (prefix == "device ls-by-host") {
    string host;
    cmd_getval(cmdctx->cmdmap, "host", host);
    std::set<string> devids;
    daemon_state.list_devids_by_server(host, &devids);
    if (f) {
      f->open_array_section("devices");
      for (auto& devid : devids) {
	daemon_state.with_device(
	  devid, [&f] (const DeviceState& dev) {
	    f->dump_object("device", dev);
	  });
      }
      f->close_section();
      f->flush(cmdctx->odata);
    } else {
      TextTable tbl;
      tbl.define_column("DEVICE", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("DEV", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("DAEMONS", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("EXPECTED FAILURE", TextTable::LEFT, TextTable::LEFT);
      auto now = ceph_clock_now();
      for (auto& devid : devids) {
	daemon_state.with_device(
	  devid, [&tbl, &host, now] (const DeviceState& dev) {
	    string n;
	    for (auto& j : dev.attachments) {
	      if (std::get<0>(j) == host) {
		if (n.size()) {
		  n += " ";
		}
		n += std::get<1>(j);
	      }
	    }
	    string d;
	    for (auto& i : dev.daemons) {
	      if (d.size()) {
		d += " ";
	      }
	      d += to_string(i);
	    }
	    tbl << dev.devid
		<< n
		<< d
		<< dev.get_life_expectancy_str(now)
		<< TextTable::endrow;
	  });
      }
      cmdctx->odata.append(stringify(tbl));
    }
    cmdctx->reply(0, ss);
    return true;
  } else if (prefix == "device info") {
    string devid;
    cmd_getval(cmdctx->cmdmap, "devid", devid);
    int r = 0;
    ostringstream rs;
    if (!daemon_state.with_device(devid,
				  [&f, &rs] (const DeviceState& dev) {
	  if (f) {
	    f->dump_object("device", dev);
	  } else {
	    dev.print(rs);
	  }
	})) {
      ss << "device " << devid << " not found";
      r = -ENOENT;
    } else {
      if (f) {
	f->flush(cmdctx->odata);
      } else {
	cmdctx->odata.append(rs.str());
      }
    }
    cmdctx->reply(r, ss);
    return true;
  // 设置设备预计失效时间范围，先校验输入再更新索引和 MON 存储。
  } else if (prefix == "device set-life-expectancy") {
    string devid;
    cmd_getval(cmdctx->cmdmap, "devid", devid);
    string from_str, to_str;
    cmd_getval(cmdctx->cmdmap, "from", from_str);
    cmd_getval(cmdctx->cmdmap, "to", to_str);
    utime_t from, to;
    // 起始时间必填，解析失败时不修改设备记录。
    if (!from.parse(from_str)) {
      ss << "unable to parse datetime '" << from_str << "'";
      r = -EINVAL;
      cmdctx->reply(r, ss);
    // 结束时间允许省略，提供时也必须能解析。
    } else if (to_str.size() && !to.parse(to_str)) {
      ss << "unable to parse datetime '" << to_str << "'";
      r = -EINVAL;
      cmdctx->reply(r, ss);
    // 零值表示未限定结束时间，否则不能早于起始时间。
    } else if (to != utime_t() && from > to) {
      ss << "'from' time " << from << " is after 'to' time " << to;
      r = -EINVAL;
      cmdctx->reply(r, ss);
    } else {
      std::map<string,string> meta;
      // 在设备索引写锁内查找或创建记录，先更新本地状态。
      daemon_state.with_device_create(
	devid,
	[from, to, &meta] (DeviceState& dev) {
	  // 用当前时刻标记本次预测，并在锁内复制更新后的完整元数据。
	  dev.set_life_expectancy(from, to, ceph_clock_now());
	  meta = dev.metadata;
	});
      json_spirit::Object json_object;
      // 序列化全部字段，避免写入预计寿命时丢掉其他设备属性。
      for (auto& i : meta) {
	json_spirit::Config::add(json_object, i.first, i.second);
      }
      bufferlist json;
      json.append(json_spirit::write(json_object));
      // 按设备编号构造 MON 键，元数据作为独立数据载荷提交。
      const string cmd =
	"{"
	"\"prefix\": \"config-key set\", "
	"\"key\": \"device/" + devid + "\""
	"}";
      op->mark_start_mon_command();
      // 本地索引已改，完成回调转发 MON 返回码且不在此回滚。
      auto on_finish = new ReplyOnFinish(cmdctx, op);
      // 仅传入完成回调，不要求 MON 另行填充数据或说明缓冲区。
      monc->start_mon_command({cmd}, std::move(json), nullptr, nullptr, on_finish);
    }
    return true;
  // 移除预计寿命时保留设备上的其他元数据。
  } else if (prefix == "device rm-life-expectancy") {
    string devid;
    cmd_getval(cmdctx->cmdmap, "devid", devid);
    std::map<string,string> meta;
    // 在索引写锁内仅更新已有记录，复制删除后的剩余字段。
    if (daemon_state.with_device_write(devid, [&meta] (DeviceState& dev) {
	  dev.rm_life_expectancy();
	  meta = dev.metadata;
	})) {
      string cmd;
      bufferlist json;
      // 没有剩余字段才删除整个设备键。
      if (meta.empty()) {
	cmd =
	  "{"
	  "\"prefix\": \"config-key rm\", "
	  "\"key\": \"device/" + devid + "\""
	  "}";
      } else {
	// 还有其他属性时用剩余内容覆盖原值。
	json_spirit::Object json_object;
	for (auto& i : meta) {
	  json_spirit::Config::add(json_object, i.first, i.second);
	}
	json.append(json_spirit::write(json_object));
	cmd =
	  "{"
	  "\"prefix\": \"config-key set\", "
	  "\"key\": \"device/" + devid + "\""
	  "}";
      }
      op->mark_start_mon_command();
      // 两种写法共用完成回调，提交时移交命令和数据缓冲区。
      auto on_finish = new ReplyOnFinish(cmdctx, op);
      // 设备写锁已释放，MON 失败时这里没有恢复旧元数据的操作。
      monc->start_mon_command({std::move(cmd)}, std::move(json), nullptr, nullptr, on_finish);
    } else {
      // 本地没有该设备时直接按成功应答，不再向 MON 发删除请求。
      cmdctx->reply(0, ss);
    }
    return true;
  } else {
    // 首轮统计未就绪只附加警告，仍允许查询已有 PG 状态。
    if (!pgmap_ready) {
      ss << "Warning: due to ceph-mgr restart, some PG states may not be up to date\n";
    }
    if (f) {
       f->open_object_section("pg_info");
       f->dump_bool("pg_ready", pgmap_ready);
    }

    // fall back to feeding command to PGMap
    // 本地专门分支未命中时，先让通用 PGMap 处理器尝试执行。
    r = cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pg_map) {
	return process_pg_map_command(prefix, cmdctx->cmdmap, pg_map, osdmap,
				      f.get(), &ss, &cmdctx->odata);
      });

    if (f) {
      f->close_section();
    }
    // 只有明确表示不支持才继续找模块，其余结果包括错误都在此回包。
    if (r != -EOPNOTSUPP) {
      if (f) {
	f->flush(cmdctx->odata);
      }
      cmdctx->reply(r, ss);
      return true;
    }
  }

  // Was the command unfound?
  // 鉴权阶段未解析到模块描述且本地没有处理者时返回无效命令。
  if (py_command.cmdstring.empty()) {
    ss << "No handler found for '" << prefix << "'";
    dout(4) << "No handler found for '" << prefix << "'" << dendl;
    cmdctx->reply(-EINVAL, ss);
    return true;
  }

  // Validate that the module is enabled
  auto& py_handler_name = py_command.module_name;
  // 用已匹配的命令所属模块查注册表，要求描述与注册对象一致。
  PyModuleRef module = py_modules.get_module(py_handler_name);
  ceph_assert(module);
  // 已登记命令不代表模块已启用，未启用时不投递。
  if (!module->is_enabled()) {
    ss << "Module '" << py_handler_name << "' is not enabled (required by "
          "command '" << prefix << "'): use `ceph mgr module enable "
          << py_handler_name << "` to enable it";
    dout(4) << ss.str() << dendl;
    cmdctx->reply(-EOPNOTSUPP, ss);
    return true;
  }

  // Validate that the module is active
  auto& mod_name = py_command.module_name;
  // 活跃模块表中找不到该名称就立即回复超时，这里不等待初始化。
  if (!py_modules.is_module_active(mod_name)) {
    ss << "Module '" << mod_name << "' did not initialize in time (required by "
          "command '" << prefix << "'): see https://docs.ceph.com/en/latest/rados/operations/health-checks/#mgr-module-error "
	  "for troubleshooting tips.";
    dout(4) << ss.str() << dendl;
    cmdctx->reply(-ETIMEDOUT, ss);
    return true;
  }

  op->mark_queued_for_module();

  dout(10) << "passing through command '" << prefix << "' size " << cmdctx->cmdmap.size() << dendl;
  // 选取目标模块的完成队列，把执行移出当前消息处理栈。
  Finisher& mod_finisher = py_modules.get_active_module_finisher(mod_name);

  // 队列持有请求上下文和模块引用，session 只捕获裸指针，依赖连接仍持有原会话。
  mod_finisher.queue(new LambdaContext([this, cmdctx, session, py_command, prefix, op, py_handler_name, module]
                                       (int r_) mutable {
    std::stringstream ss;

    dout(10) << "dispatching command '" << prefix << "' size " << cmdctx->cmdmap.size() << dendl;

    // Hack: allow the self-test method to run on unhealthy modules.
    // Fix this in future by creating a special path for self test rather
    // than having the hook be a normal module command.
    std::string self_test_prefix = py_handler_name + " " + "self-test";

    // Validate that the module is healthy
    bool accept_command;
    // 出队时再检查加载和运行状态，排队期间模块可能已失败。
    if (module->is_loaded()) {
      // 普通业务命令要求模块允许运行且未标记失败。
      if (module->get_can_run() && !module->is_failed()) {
        // Healthy module
        accept_command = true;
      } else if (self_test_prefix == prefix) {
        // Unhealthy, but allow because it's a self test command
        accept_command = true;
      } else {
        accept_command = false;
        ss << "Module '" << py_handler_name << "' has experienced an error and "
              "cannot handle commands: " << module->get_error_string();
      }
    } else {
      // Module not loaded
      // 未加载的模块无法执行，附带注册表中记录的加载错误。
      accept_command = false;
      ss << "Module '" << py_handler_name << "' failed to load and "
            "cannot handle commands: " << module->get_error_string();
    }

    // 出队时不满足条件就回复输入输出错误，不再进入模块。
    if (!accept_command) {
      dout(4) << ss.str() << dendl;
      cmdctx->reply(-EIO, ss);
      return;
    }

    std::stringstream ds;
    // 为模块准备独立的输入缓冲区视图，输出与状态说明分开收集。
    bufferlist inbl = cmdctx->data;
    op->mark_reached(py_command.module_name.c_str());
    // 注册表缺少活跃模块集合时返回 -EAGAIN，集合存在但已找不到目标模块时返回 -ENOENT。
    int r = py_modules.handle_command(py_command, *session, cmdctx->cmdmap,
                                      inbl, &ds, &ss);
    // 模块内部仍可拒绝请求，此时补记访问审计。
    if (r == -EACCES) {
      log_access_denied(cmdctx, session, ss);
    }

    // 数据流写入响应载荷，状态码和说明由同一回调发回原连接。
    cmdctx->odata.append(ds);
    cmdctx->reply(r, ss);
    dout(10) << " command returned " << r << dendl;
  }));
  // 此时只表示请求已移交，分发线程无需等待模块执行。
  return true;
}

// 在编码服务图前剔除失效实例，并把删除计入本轮版本。
void DaemonServer::_prune_pending_service_map()
{
  // 用本机当前时间减去允许的心跳宽限秒数，得到过期界线。
  utime_t cutoff = ceph_clock_now();
  cutoff -= g_conf().get_val<double>("mgr_service_beacon_grace");
  auto p = pending_service_map.services.begin();
  // 外层按服务类型遍历，内层删除实例时沿用删除操作返回的下一位置。
  while (p != pending_service_map.services.end()) {
    auto q = p->second.daemons.begin();
    while (q != p->second.daemons.end()) {
      DaemonKey key{p->first, q->first};
      // 索引缺项时区分由原生集群图管理的实体和外部服务。
      if (!daemon_state.exists(key)) {
        // 原生实体已从索引消失时同时撤下服务图中的记录。
        if (ServiceMap::is_normal_ceph_entity(p->first)) {
          dout(10) << "daemon " << key << " in service map but not in daemon state "
                   << "index -- force pruning" << dendl;
          q = p->second.daemons.erase(q);
          pending_service_map_dirty = pending_service_map.epoch;
        } else {
          // 外部服务缺索引时只记录异常，保留条目并继续检查下一项。
          derr << "missing key " << key << dendl;
          ++q;
        }

        continue;
      }

      auto daemon = daemon_state.get(key);
      // 用实例锁与报告更新互斥，确保比较的是同一次读出的心跳。
      std::lock_guard l(daemon->lock);
      // 尚无本地心跳时从现在重新计时，给接管前已登记的实例一次宽限。
      if (daemon->last_service_beacon == utime_t()) {
	// we must have just restarted; assume they are alive now.
	daemon->last_service_beacon = ceph_clock_now();
	++q;
	continue;
      }
      // 严格早于界线才过期，恰在界线上的实例仍保留。
      if (daemon->last_service_beacon < cutoff) {
	dout(10) << "pruning stale " << p->first << "." << q->first
		 << " last_beacon " << daemon->last_service_beacon << dendl;
	// 从待发图删除并标脏，不在这里立即删除本地状态索引。
	q = p->second.daemons.erase(q);
	pending_service_map_dirty = pending_service_map.epoch;
      } else {
	++q;
      }
    }
    // 最后一个实例消失时一并移除空服务类型。
    if (p->second.daemons.empty()) {
      p = pending_service_map.services.erase(p);
      pending_service_map_dirty = pending_service_map.epoch;
    } else {
      ++p;
    }
  }
}

// 在服务端锁下合并模块、PG 和守护进程状态，向 MON 提交一份报告。
void DaemonServer::send_report()
{
  // 首报尚未收齐时按当前统计周期计算等待上限。
  if (!pgmap_ready) {
    // 自启动严格超过四个上报周期后即使仍缺 OSD 也开始发送。
    if (ceph_clock_now() - started_at > g_conf().get_val<int64_t>("mgr_stats_period") * 4.0) {
      pgmap_ready = true;
      // 超时放行后清空首报集合，后续不再重新等待。
      reported_osds.clear();
      dout(1) << "Giving up on OSDs that haven't reported yet, sending "
              << "potentially incomplete PG state to mon" << dendl;
    } else {
      dout(1) << "Not sending PG status to monitor yet, waiting for OSDs"
              << dendl;
      // 等待期间整份报告都不发送，待处理的服务图也留到后续轮次。
      return;
    }
  }

  auto m = ceph::make_message<MMonMgrReport>();
  // MON 只在报告的 gid 非零且与当前活跃编号不符时按身份丢弃报告。
  m->gid = monc->get_global_id();
  // 从模块注册表取得健康检查和进度事件，随后再合并集群检查。
  py_modules.get_health_checks(&m->health_checks);
  py_modules.get_progress_events(&m->progress_events);

  // 持 ClusterState 锁应用积累的 PG 增量，避免与接收统计交错。
  cluster_state.with_mutable_pgmap([&](PGMap& pg_map) {
      // 推进本地 PGMap 版本并重置增量，使摘要包含本轮已采纳的统计。
      cluster_state.update_delta_stats();

      // 等收到初始服务图并取得待发版本后才能清理和附带服务图。
      if (pending_service_map.epoch) {
	// 先清理再检查脏版本，使本轮发现的过期也能随报告发送。
	_prune_pending_service_map();
	// 仅当前版本有变更时附带完整服务图，未变更则沿用 MON 已有内容。
	if (pending_service_map_dirty >= pending_service_map.epoch) {
	  pending_service_map.modified = ceph_clock_now();
	  // 在递增版本前编码，消息中携带的是本次修改所属版本。
	  encode(pending_service_map, m->service_map_bl, CEPH_FEATURES_ALL);
	  dout(10) << "sending service_map e" << pending_service_map.epoch
		   << dendl;
	  // 编码后就推进待发版本，若没有新改动，下一轮不会因缺少确认而重发服务图。
	  pending_service_map.epoch++;
	}
      }

      // 在 PGMap 仍受保护时读取 OSDMap，生成摘要和相应健康检查。
      cluster_state.with_osdmap([&](const OSDMap& osdmap) {
	  // FIXME: no easy way to get mon features here.  this will do for
	  // now, though, as long as we don't make a backward-incompat change.
	  // 数据区携带 PG 摘要，服务图另有独立字段。
	  pg_map.encode_digest(osdmap, m->get_data(), CEPH_FEATURES_ALL);
	  dout(10) << pg_map << dendl;

	  // 将 PG 产生的健康项并入已有模块检查。
	  pg_map.get_health_checks(g_ceph_context, osdmap,
				   &m->health_checks);

	  dout(10) << m->health_checks.checks.size() << " health checks"
		   << dendl;
	  dout(20) << "health checks:\n";
	  JSONFormatter jf(true);
	  jf.dump_object("health_checks", m->health_checks);
	  jf.flush(*_dout);
	  *_dout << dendl;
          if (osdmap.require_osd_release >= ceph_release_t::luminous) {
              clog->debug() << "pgmap v" << pg_map.version << ": " << pg_map;
          }
	});
    });

  // 离开集群图回调后按指标类型跨实例聚合。
  std::map<daemon_metric, unique_ptr<DaemonHealthMetricCollector>> accumulated;
  // 这里只汇总报告路径保留健康指标的两类原生守护进程。
  for (auto service : {"osd", "mon"} ) {
    auto daemons = daemon_state.get_by_service(service);
    for (const auto& [key,state] : daemons) {
      // 逐实例加锁，防止遍历期间报告处理替换整批指标。
      std::lock_guard l{state->lock};
      for (const auto& metric : state->daemon_health_metrics) {
        auto acc = accumulated.find(metric.get_type());
        // 每种类型首次出现时创建一个本轮共用的收集器。
        if (acc == accumulated.end()) {
          auto collector = DaemonHealthMetricCollector::create(metric.get_type());
          // 无法识别的指标只跳过当前项，其他指标仍能汇总。
          if (!collector) {
            derr << __func__ << " " << key
		 << " sent me an unknown health metric: "
		 << std::hex << static_cast<uint8_t>(metric.get_type())
		 << std::dec << dendl;
            continue;
          }
          tie(acc, std::ignore) = accumulated.emplace(metric.get_type(),
              std::move(collector));
        }
        // 传入来源键，让聚合结果能关联产生指标的守护进程。
        acc->second->update(key, metric);
      }
    }
  }
  // 全部实例遍历结束后再按类型生成健康检查。
  for (const auto& acc : accumulated) {
    acc.second->summarize(m->health_checks);
  }
  // TODO? We currently do not notify the PyModules
  // TODO: respect needs_send, so we send the report only if we are asked to do
  //       so, or the state is updated.
  // MonClient 暂无活动连接时先排队，MON 对这种报告不单独回包。
  monc->send_mon_message(std::move(m));
}

// 依据图中的目标值和当前统计计算本轮步长，退出读图回调后再向 MON 提交。
void DaemonServer::adjust_pgs()
{
  dout(20) << dendl;
  // 全局同时创建预算按 PG 个数计算，配置为零时也至少取一。
  uint64_t max = std::max<uint64_t>(
    1,
    g_conf().get_val<uint64_t>("mgr_max_pg_creating"));
  // 以错位对象比例控制放置变动，调试开关可绕过部分限制。
  double max_misplaced = g_conf().get_val<double>("target_max_misplaced_ratio");
  bool aggro = g_conf().get_val<bool>("mgr_debug_aggressive_pg_num_changes");

  // 分别暂存每个池的实际 PG 数和放置用 PG 数，避免直接修改所读映射。
  std::map<string,unsigned> pg_num_to_set;
  std::map<string,unsigned> pgp_num_to_set;
  // 合并参与者的显式映射按 PG 去重，池名另按编号保留。
  std::set<pg_t> upmaps_to_clear;
  std::map<uint64_t,string> current_pools; // pid -> pool_name
  // 先锁定 ClusterState 再通过 Objecter 读图，两份状态的更新时刻仍可能不同。
  cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap, const PGMap& pg_map) {
      unsigned creating_or_unknown = 0;
      // 按状态组合计数，正在创建和状态未知的 PG 都占用预算。
      for (auto& i : pg_map.num_pg_by_state) {
	if ((i.first & (PG_STATE_CREATING)) ||
	    i.first == 0) {
	  creating_or_unknown += i.second;
	}
      }
      unsigned left = max;
      // 达到全局上限就退出整个读图回调，本轮也不会继续规划放置变动。
      if (creating_or_unknown >= max) {
	return;
      }
      // 扣除已有负担后，各池共享余下的分裂名额。
      left -= creating_or_unknown;
      dout(10) << "creating_or_unknown " << creating_or_unknown
	       << " max_creating " << max
               << " left " << left
               << dendl;

      // FIXME: These checks are fundamentally racy given that adjust_pgs()
      // can run more frequently than we get updated pg stats from OSDs.  We
      // may make multiple adjustments with stale informaiton.
      double misplaced_ratio, degraded_ratio;
      double inactive_pgs_ratio, unknown_pgs_ratio;
      // 从本地 PGMap 取全局恢复比例，调节频率可能快于 OSD 统计刷新。
      pg_map.get_recovery_stats(&misplaced_ratio, &degraded_ratio,
				&inactive_pgs_ratio, &unknown_pgs_ratio);
      dout(20) << "misplaced_ratio " << misplaced_ratio
	       << " degraded_ratio " << degraded_ratio
	       << " inactive_pgs_ratio " << inactive_pgs_ratio
	       << " unknown_pgs_ratio " << unknown_pgs_ratio
	       << "; target_max_misplaced_ratio " << max_misplaced
	       << dendl;

      // 按图中顺序逐池规划，前面池的分裂会减少后续可用名额。
      for (auto& i : osdmap.get_pools()) {
	const pg_pool_t& p = i.second;
        const auto& pool_name = osdmap.get_pool_name(i.first);
        // 保存编号与名称的对应关系，供锁外按池清除主映射。
        current_pools[i.first] = pool_name;

        //If it has the nopgchange flag skip the pool
        // 禁止变更的池同时跳过数量调整和放置调整。
        if (p.has_flag(pg_pool_t::FLAG_NOPGCHANGE)) {
          dout(10) << "Pool " << i.first << " has the flag NOPGCHANGE "
                   << "so will be skipped" << dendl;
          continue;
        }

	// adjust pg_num?
	// 最终目标与当前实际数量有差距时才考虑合并或分裂。
	if (p.get_pg_num_target() != p.get_pg_num()) {
	  dout(20) << "pool " << i.first
		   << " pg_num " << p.get_pg_num()
		   << " target " << p.get_pg_num_target()
		   << dendl;
	  // 初始 PG 仍在创建时跳过本段数量调整，后面仍会检查放置参数。
	  if (p.has_flag(pg_pool_t::FLAG_CREATING)) {
	    dout(10) << "pool " << i.first
		     << " pg_num_target " << p.get_pg_num_target()
		     << " pg_num " << p.get_pg_num()
		     << " - still creating initial pgs"
		     << dendl;
	  } else if (p.get_pg_num_target() < p.get_pg_num()) {
	    // pg_num decrease (merge)
	    // 收缩只尝试将编号最大的 PG 合入其父 PG。
	    pg_t merge_source(p.get_pg_num() - 1, i.first);
	    pg_t merge_target = merge_source.get_parent();
	    bool ok = true;

	    // 上一次合并尚有待生效数量时不能再发起下一次收缩。
	    if (p.get_pg_num() != p.get_pg_num_pending()) {
	      dout(10) << "pool " << i.first
		       << " pg_num_target " << p.get_pg_num_target()
		       << " pg_num " << p.get_pg_num()
		       << " - decrease and pg_num_pending != pg_num, waiting"
		       << dendl;
	      ok = false;
	    // 放置数与实际数量相等时须先降低放置数，避免合并后超过实际数量。
	    } else if (p.get_pg_num() == p.get_pgp_num()) {
	      dout(10) << "pool " << i.first
		       << " pg_num_target " << p.get_pg_num_target()
		       << " pg_num " << p.get_pg_num()
		       << " - decrease blocked by pgp_num "
		       << p.get_pgp_num()
		       << dendl;
	      ok = false;
	    }
	    std::vector<int32_t> source_acting;
            // 先检查源再检查目标，即使已受阻也会收集需要清理的显式映射。
            for (auto &merge_participant : {merge_source, merge_target}) {
              bool is_merge_source = merge_participant == merge_source;
              // 任一参与者有显式映射就先安排清理，推迟本次合并。
              if (osdmap.have_pg_upmaps(merge_participant)) {
                dout(10) << "pool " << i.first
                         << " pg_num_target " << p.get_pg_num_target()
                         << " pg_num " << p.get_pg_num()
                         << (is_merge_source ? " - merge source " : " - merge target ")
                         << merge_participant
                         << " has upmap" << dendl;
                // 把清理请求留到退出读图回调后执行，本轮不假定清理已生效。
                upmaps_to_clear.insert(merge_participant);
                ok = false;
              }
              // 分别查找两端的 PG 状态，缺项时将本轮合并标为不可行。
              auto q = pg_map.pg_stat.find(merge_participant);
              if (q == pg_map.pg_stat.end()) {
	        dout(10) << "pool " << i.first
		         << " pg_num_target " << p.get_pg_num_target()
		         << " pg_num " << p.get_pg_num()
		         << " - no state for " << merge_participant
		         << (is_merge_source ? " (merge source)" : " (merge target)")
		         << dendl;
	        ok = false;
	      // 两端都须同时活跃且干净，其他附加标志不影响此判断。
	      } else if ((q->second.state & (PG_STATE_ACTIVE | PG_STATE_CLEAN)) !=
                                            (PG_STATE_ACTIVE | PG_STATE_CLEAN)) {
	        dout(10) << "pool " << i.first
		         << " pg_num_target " << p.get_pg_num_target()
		         << " pg_num " << p.get_pg_num()
		         << (is_merge_source ? " - merge source " : " - merge target ")
                         << merge_participant
		         << " not clean (" << pg_state_string(q->second.state)
		         << ")" << dendl;
	        ok = false;
	      }
	      // 源分支依赖查询命中，缺项时上面虽已否决合并，这里仍会解引用尾迭代器。
	      if (is_merge_source) {
		source_acting = q->second.acting;
	      // 其他条件通过后还要求两端实际成员及顺序一致。
	      } else if (ok && q->second.acting != source_acting) {
		dout(10) << "pool " << i.first
		         << " pg_num_target " << p.get_pg_num_target()
		         << " pg_num " << p.get_pg_num()
		         << (is_merge_source ? " - merge source " : " - merge target ")
                         << merge_participant
			 << " acting does not match (source " << source_acting
			 << " != target " << q->second.acting
			 << ")" << dendl;
		ok = false;
	      }
            }

	    // 条件全部满足时只请求减少一个 PG，实际合并由后续图更新推进。
	    if (ok) {
	      unsigned target = p.get_pg_num() - 1;
	      dout(10) << "pool " << i.first
		       << " pg_num_target " << p.get_pg_num_target()
		       << " pg_num " << p.get_pg_num()
		       << " -> " << target
		       << " (merging " << merge_source
		       << " and " << merge_target
		       << ")" << dendl;
	      // MON 接受收缩请求时先设置待生效数量，实际数量仍要等待合并推进。
	      pg_num_to_set[osdmap.get_pool_name(i.first)] = target;
              // 已安排合并的池本轮不再同时调整放置数。
              continue;
	    }
	  } else if (p.get_pg_num_target() > p.get_pg_num()) {
	    // pg_num increase (split)
	    bool active = true;
	    // 扩容前按池检查已有 PG 的每一种状态组合。
	    auto q = pg_map.num_pg_by_pool_state.find(i.first);
	    if (q != pg_map.num_pg_by_pool_state.end()) {
	      for (auto& j : q->second) {
		// 每一组至少具备活跃或已完成对等协商标志之一，否则暂停分裂。
		if ((j.first & (PG_STATE_ACTIVE|PG_STATE_PEERED)) == 0) {
		  dout(20) << "pool " << i.first << " has " << j.second
			   << " pgs in " << pg_state_string(j.first)
			   << dendl;
		  active = false;
		  break;
		}
	      }
	    } else {
	      // 缺少该池统计也不能假定已有 PG 均已就绪。
	      active = false;
	    }
	    // 已有数量与放置数之差占用本池允许的最大变化幅度。
	    unsigned pg_gap = p.get_pg_num() - p.get_pgp_num();
	    unsigned max_jump = cct->_conf->mgr_max_pg_num_change;
	    if (!active) {
	      dout(10) << "pool " << i.first
		       << " pg_num_target " << p.get_pg_num_target()
		       << " pg_num " << p.get_pg_num()
		       << " - not all pgs active"
		       << dendl;
	    // 差距已达上限时先让放置数追赶，暂不增加 PG。
	    } else if (pg_gap >= max_jump) {
	      dout(10) << "pool " << i.first
		       << " pg_num " << p.get_pg_num()
		       << " - pgp_num " << p.get_pgp_num()
		       << " gap >= max_pg_num_change " << max_jump
		       << " - must scale pgp_num first"
		       << dendl;
	    } else {
	      // 新增数同时受全局余量、本池剩余幅度和目标差额限制。
	      unsigned add = std::min(
		std::min(left, max_jump - pg_gap),
		p.get_pg_num_target() - p.get_pg_num());
	      unsigned target = p.get_pg_num() + add;
	      // 规划时立即扣减共享预算，无需等 MON 回应才约束后续池。
	      left -= add;
	      dout(10) << "pool " << i.first
		       << " pg_num_target " << p.get_pg_num_target()
		       << " pg_num " << p.get_pg_num()
		       << " -> " << target << dendl;
	      // 这里仅保存下一步实际值，后面的放置计算仍读取原图。
	      pg_num_to_set[osdmap.get_pool_name(i.first)] = target;
	    }
	  }
	}

	// adjust pgp_num?
	// 放置目标不能超过待生效的 PG 数，尤其要考虑尚未完成的收缩。
	unsigned target = std::min(p.get_pg_num_pending(),
				   p.get_pgp_num_target());
	if (target != p.get_pgp_num()) {
	  dout(20) << "pool " << i.first
		   << " pgp_num_target " << p.get_pgp_num_target()
		   << " pgp_num " << p.get_pgp_num()
		   << " -> " << target << dendl;
	  // 当前放置数已追平实际 PG 数时不能再提高。
	  if (target > p.get_pgp_num() &&
	      p.get_pgp_num() == p.get_pg_num()) {
	    dout(10) << "pool " << i.first
		     << " pgp_num_target " << p.get_pgp_num_target()
		     << " pgp_num " << p.get_pgp_num()
		     << " - increase blocked by pg_num " << p.get_pg_num()
		     << dendl;
	  // 常规模式下全局存在不活跃、降级或未知状态时暂缓改变放置。
	  } else if (!aggro && (inactive_pgs_ratio > 0 ||
				degraded_ratio > 0 ||
				unknown_pgs_ratio > 0)) {
	    dout(10) << "pool " << i.first
		     << " pgp_num_target " << p.get_pgp_num_target()
		     << " pgp_num " << p.get_pgp_num()
		     << " - inactive|degraded|unknown pgs, deferring pgp_num"
		     << " update" << dendl;
	  // 错位比例严格超限也暂停，等于上限仍进入步长计算。
	  } else if (!aggro && (misplaced_ratio > max_misplaced)) {
	    dout(10) << "pool " << i.first
		     << " pgp_num_target " << p.get_pgp_num_target()
		     << " pgp_num " << p.get_pgp_num()
		     << " - misplaced_ratio " << misplaced_ratio
		     << " > max_misplaced " << max_misplaced
		     << ", deferring pgp_num update" << dendl;
	  } else {
	    // NOTE: this calculation assumes objects are
	    // basically uniformly distributed across all PGs
	    // (regardless of pool), which is probably not
	    // perfectly correct, but it's a start.  make no
	    // single adjustment that's more than half of the
	    // max_misplaced, to somewhat limit the magnitude of
	    // our potential error here.
	    unsigned next;
	    static constexpr unsigned MAX_NUM_OBJECTS_PER_PG_FOR_LEAP = 1;
	    // 读取池对象总数，估计直接跳到目标是否只影响很少对象。
	    pool_stat_t s = pg_map.get_pg_pool_sum_stat(i.first);
	    // 激进模式或满足稀疏条件的放置扩容可直接采用受限目标。
	    if (aggro ||
		// pool is (virtually) empty; just jump to final pgp_num?
		(p.get_pgp_num_target() > p.get_pgp_num() &&
		 s.stats.sum.num_objects <= (MAX_NUM_OBJECTS_PER_PG_FOR_LEAP *
					     p.get_pgp_num_target()))) {
	      next = target;
	    } else {
	      // 常规调整最多使用剩余错位空间和阈值一半中的较小者。
	      double room =
		std::min<double>(max_misplaced - misplaced_ratio,
				 max_misplaced / 2.0);
	      // 按当前 PG 数折算整数步长，即使剩余比例为零也至少取一。
	      unsigned estmax = std::max<unsigned>(
		(double)p.get_pg_num() * room, 1u);
	      unsigned next_min = 0;
	      // 先检查减法范围，防止无符号下界回绕。
	      if (p.get_pgp_num() > estmax) {
	        next_min = p.get_pgp_num() - estmax;
	      }
	      // 将目标限制在以当前放置数为中心的单步范围内。
	      next = std::clamp(target,
				next_min,
				p.get_pgp_num() + estmax);
	      dout(20) << " room " << room << " estmax " << estmax
		       << " delta " << (target-p.get_pgp_num())
		       << " next " << next << dendl;
	      // 两个目标同步收缩时还要限制放置数领先实际合并的幅度。
	      if (p.get_pgp_num_target() == p.get_pg_num_target() &&
		  p.get_pgp_num_target() < p.get_pg_num()) {
		// since pgp_num is tracking pg_num, ceph is handling
		// pgp_num.  so, be responsible: don't let pgp_num get
		// too far out ahead of merges (if we are merging).
		// this avoids moving lots of unmerged pgs onto a
		// small number of OSDs where we might blow out the
		// per-osd pg max.
		// 允许放置数领先合并的最大差距取八与当前 PG 数乘错位阈值的较大值。
		unsigned max_outpace_merges =
		  std::max<unsigned>(8, p.get_pg_num() * max_misplaced);
		// 如果放置数下降过快就抬高下一步下界，避免未合并 PG 过度集中。
		if (next + max_outpace_merges < p.get_pg_num()) {
		  next = p.get_pg_num() - max_outpace_merges;
		  dout(10) << "  using next " << next
			   << " to avoid outpacing merges (max_outpace_merges "
			   << max_outpace_merges << ")" << dendl;
		}
	      }
	    }
	    // 经过全部限制后实际有变化才记录命令。
	    if (next != p.get_pgp_num()) {
	      dout(10) << "pool " << i.first
		       << " pgp_num_target " << p.get_pgp_num_target()
		       << " pgp_num " << p.get_pgp_num()
		       << " -> " << next << dendl;
	      // 按池名保存这一步的放置数，供锁外构造命令。
	      pgp_num_to_set[osdmap.get_pool_name(i.first)] = next;
	    }
	  }
	}
	// 分裂名额耗尽即结束遍历，已暂存的命令仍会在回调外提交。
	if (left == 0) {
	  return;
	}
      }
    });
  // 先按池提交实际 PG 数调整，目标值仍由 OSDMap 中的目标字段决定。
  for (auto i : pg_num_to_set) {
    const string cmd =
      "{"
      "\"prefix\": \"osd pool set\", "
      "\"pool\": \"" + i.first + "\", "
      "\"var\": \"pg_num_actual\", "
      "\"val\": \"" + stringify(i.second) + "\""
      "}";
    // 不接收 MON 执行结果，后续 tick 依据届时的图重算，图未更新时可能再次提交相同值。
    monc->start_mon_command({cmd}, {}, nullptr, nullptr, nullptr);
  }
  // 再提交放置数调整，两组命令之间没有等待前一组完成。
  for (auto i : pgp_num_to_set) {
    const string cmd =
      "{"
      "\"prefix\": \"osd pool set\", "
      "\"pool\": \"" + i.first + "\", "
      "\"var\": \"pgp_num_actual\", "
      "\"val\": \"" + stringify(i.second) + "\""
      "}";
    // 只请求改变实际放置数，不在本地提前修改图。
    monc->start_mon_command({cmd}, {}, nullptr, nullptr, nullptr);
  }
  std::set<uint64_t> affected_pools;
  // 逐个清理阻塞合并的 PG，并仅从这批 PG 收集受影响的池。
  for (auto pg : upmaps_to_clear) {
    affected_pools.emplace(pg.pool());
    const string cmd =
      "{"
      "\"prefix\": \"osd rm-pg-upmap\", "
      "\"pgid\": \"" + stringify(pg) + "\""
      "}";
    // 先请求移除整组映射覆盖。
    monc->start_mon_command({cmd}, {}, nullptr, nullptr, nullptr);
    const string cmd2 =
      "{"
      "\"prefix\": \"osd rm-pg-upmap-items\", "
      "\"pgid\": \"" + stringify(pg) + "\"" +
      "}";
    // 再独立请求移除逐项替换规则，两次提交均不等待结果。
    monc->start_mon_command({cmd2}, {}, nullptr, nullptr, nullptr);
   }
  // remove all pg_upmap_primary mappings from any pool where pg_num was changed.
  // 此处遍历的是有待清理映射的池，并非所有已规划数量变更的池。
  for (auto pool_id : affected_pools) {
   std::string pool_name;
   auto it = current_pools.find(pool_id);
   // 只有在本轮记录中能解析出池名时才发池级命令。
   if (it != current_pools.end()) {
     pool_name = it->second;
     const string cmd =
       "{"
       "\"prefix\": \"osd rm-pg-upmap-primary-all\", "
       "\"pool\": \"" + pool_name + "\"" +
       "}";
     // 请求清除该池全部主 OSD 覆盖，后续读图再判定能否合并。
     monc->start_mon_command({cmd}, {}, nullptr, nullptr, nullptr);
   }
  }
}

// Mgr 收到服务图并写入 ClusterState 后，用它初始化或核对待发版本。
void DaemonServer::got_service_map()
{
  // 与打开、关闭和报告编码共用服务端锁，避免覆盖正在修改的待发图。
  std::lock_guard l(lock);

  // 在集群状态锁内读取已收到的服务图。
  cluster_state.with_servicemap([&](const ServiceMap& service_map) {
      // 待发版本为零表示尚未建立本地基线。
      if (pending_service_map.epoch == 0) {
	// we just started up
	dout(10) << "got initial map e" << service_map.epoch << dendl;
	ceph_assert(pending_service_map_dirty == 0);
	// 复制已有成员并预留下一版本，本次复制本身不标脏。
	pending_service_map = service_map;
	pending_service_map.epoch = service_map.epoch + 1;
      // 接管期间若又收到追上待发版本的图，只允许在尚无本地脏版本时替换。
      } else if (pending_service_map.epoch <= service_map.epoch) {
	// we just started up but got one more not our own map
	dout(10) << "got newer initial map e" << service_map.epoch << dendl;
	// 若本地已经标脏，此处会触发断言，不能把新图无条件覆盖到待发图。
	ceph_assert(pending_service_map_dirty == 0);
	pending_service_map = service_map;
	pending_service_map.epoch = service_map.epoch + 1;
      // 待发版本领先时沿用本地内容，不能让较旧回传覆盖新登记。
      } else {
	// we already active and therefore must have persisted it,
	// which means ours is the same or newer.
	dout(10) << "got updated map e" << service_map.epoch << dendl;
      }
    });

  // cull missing daemons, populate new ones
  std::set<std::string> types;
  // 从最终保留的待发图重建服务类型和每类实例的存活名单。
  for (auto& [type, service] : pending_service_map.services) {
    // 原生实体由各自集群图维护，不在此按服务实例补建。
    if (ServiceMap::is_normal_ceph_entity(type)) {
      continue;
    }

    types.insert(type);

    std::set<std::string> names;
    for (auto& q : service.daemons) {
      names.insert(q.first);
      DaemonKey key{type, q.first};
      // 只为缺失的服务创建状态，避免覆盖重连后已更新的实例。
      if (!daemon_state.exists(key)) {
	auto daemon = std::make_shared<DaemonState>(daemon_state.types);
	daemon->key = key;
	// 从服务图恢复元数据及服务身份，心跳由后续报告或首次清理补上。
	daemon->set_metadata(q.second.metadata);
	daemon->service_daemon = true;
	daemon_state.insert(daemon);
	dout(10) << "added missing " << key << dendl;
      }
    }
    // 清除仍存在的服务类型下已经消失的实例。
    daemon_state.cull(type, names);
  }
  // 再清除整类已不在名单中的服务。
  daemon_state.cull_services(types);
}

// 按最新 MgrMap 维护管理器元数据索引，主备选择由上层完成。
void DaemonServer::got_mgr_map()
{
  // 与会话处理串行地构造活跃和备用实例的共同名单。
  std::lock_guard l(lock);
  std::set<std::string> have;
  // 从 ClusterState 读取 Mgr 已安装的管理器图。
  cluster_state.with_mgrmap([&](const MgrMap& mgrmap) {
      auto md_update = [&] (DaemonKey key) {
        std::ostringstream oss;
        // 每个缺失实例独立持有查询结果和完成回调。
        auto c = new MetadataUpdate(daemon_state, cluster_state, key);
	// FIXME remove post-nautilus: include 'id' for luminous mons
        oss << "{\"prefix\": \"mgr metadata\", \"who\": \""
	    << key.name << "\", \"id\": \"" << key.name << "\"}";
        // 异步提交给 MON，返回后仍需等待元数据回调填充状态。
        monc->start_mon_command({oss.str()}, {}, &c->outbl, &c->outs, c);
      };
      // 没有活跃名称时仍继续检查备用列表。
      if (mgrmap.active_name.size()) {
	DaemonKey key{"mgr", mgrmap.active_name};
	have.insert(mgrmap.active_name);
	// 已登记或正在补查的实例无需再次请求元数据。
	if (!daemon_state.exists(key) && !daemon_state.is_updating(key)) {
	  md_update(key);
	  dout(10) << "triggered addition of " << key << " via metadata update" << dendl;
	}
      }
      // 所有备用名称也加入保留集合，角色切换本身不要求重建同名状态。
      for (auto& i : mgrmap.standbys) {
        DaemonKey key{"mgr", i.second.name};
	have.insert(i.second.name);
	// 对缺失的备用实例采用相同的在途检查。
	if (!daemon_state.exists(key) && !daemon_state.is_updating(key)) {
	  md_update(key);
	  dout(10) << "triggered addition of " << key << " via metadata update" << dendl;
	}
      }
    });
  // 按图中名称剔除离开的管理器，无需等待新实例的查询完成。
  daemon_state.cull("mgr", have);
}

// 仅统计优先级门槛和上报周期变化会通过此观察者触发重配置。
std::vector<std::string> DaemonServer::get_tracked_keys() const noexcept
{
  return {
    "mgr_stats_threshold"s,
    "mgr_stats_period"s
  };
}

// 区分外部修改和自动调节，再把新策略排队广播。
void DaemonServer::handle_conf_change(const ConfigProxy& conf,
				      const std::set <std::string> &changed)
{

  // 两项中任一变化都需刷新已登记连接的配置。
  if (changed.count("mgr_stats_threshold") || changed.count("mgr_stats_period")) {
    dout(4) << "Updating stats threshold/period on "
            << daemon_connections.size() << " clients" << dendl;
    // 只有周期变更才可能重设自动恢复的基准秒数。
    if (changed.count("mgr_stats_period")) {
      int64_t new_period = g_conf().get_val<int64_t>("mgr_stats_period");
      // 新值偏离最近记录才按外部变更处理，避免自动延长周期后无法回落。
      if (stats_autotuner->was_changed_by_user(new_period)) {
        // 重设恢复基准和比较值，后续降载恢复不会沿用旧配置。
        stats_autotuner->set_baseline_period(new_period); // user changed
      }
    }
    // Send a fresh MMgrConfigure to all clients, so that they can follow
    // the new policy for transmitting stats
    // 配置回调只提交任务，连接集合在任务执行时才加锁遍历。
    finisher.queue(new LambdaContext([this](int r) {
      std::lock_guard l(lock);
      for (auto &c : daemon_connections) {
        // 对每条仍登记的连接重新读取配置和相应查询。
        _send_configure(c);
      }
    }));
  }
}

// 为一条连接构造完整统计策略，打开会话与后续广播共用。
void DaemonServer::_send_configure(ConnectionRef c)
{
  // 要求调用者持有服务端锁，使下发与连接登记或移除串行。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  auto configure = make_message<MMgrConfigure>();
  // 周期以秒传递，门槛用于对端筛选达到指定优先级的计数器。
  configure->stats_period = g_conf().get_val<int64_t>("mgr_stats_period");
  configure->stats_threshold = g_conf().get_val<int64_t>("mgr_stats_threshold");

  // OSD 查询通过专用字段传输。
  if (c->peer_is_osd()) {
    // 从收集器读取发送时的查询集合，排队期间的变化也会反映在内。
    configure->osd_perf_metric_queries =
        osd_perf_metric_collector.get_queries();
  // MDS 查询封装在通用指标配置载荷内。
  } else if (c->peer_is_mds()) {
    configure->metric_config_message =
      MetricConfigMessage(MDSConfigPayload(mds_perf_metric_collector.get_queries()));
  }

  // 交给连接异步发送，本地不等待对端应用配置。
  c->send_message2(configure);
}

// 为 OSD 查询分配独立编号，收集器按查询和可选限制决定是否通知下发。
MetricQueryID DaemonServer::add_osd_perf_query(
    const OSDPerfMetricQuery &query,
    const std::optional<OSDPerfMetricLimit> &limit)
{
  return osd_perf_metric_collector.add_query(query, limit);
}

// 移除指定编号及对应计数，未知编号返回未找到。
int DaemonServer::remove_osd_perf_query(MetricQueryID query_id)
{
  return osd_perf_metric_collector.remove_query(query_id);
}

// 按调用者提供的编号移出并清空本轮 OSD 累积值。
int DaemonServer::get_osd_perf_counters(OSDPerfCollector *collector)
{
  return osd_perf_metric_collector.get_counters(collector);
}

// 将 MDS 查询和可选限制登记在独立的收集器中。
MetricQueryID DaemonServer::add_mds_perf_query(
    const MDSPerfMetricQuery &query,
    const std::optional<MDSPerfMetricLimit> &limit)
{
  return mds_perf_metric_collector.add_query(query, limit);
}

// 注销 MDS 查询，是否需要重发由剩余订阅决定。
int DaemonServer::remove_mds_perf_query(MetricQueryID query_id)
{
  return mds_perf_metric_collector.remove_query(query_id);
}

// 重新触发监听器下发既有查询，不分配新的查询编号。
void DaemonServer::reregister_mds_perf_queries()
{
  mds_perf_metric_collector.reregister_queries();
}

// 取走 MDS 计数，成功时一并返回报告延迟的 MDS rank 和最近更新时间。
int DaemonServer::get_mds_perf_counters(MDSPerfCollector *collector)
{
  return mds_perf_metric_collector.get_counters(collector);
}

bool DaemonServer::asok_command(
  std::string_view admin_command,
  const cmdmap_t& cmdmap,
  Formatter *f,
  ostream& ss)
{
  int ret = 0;
  std::lock_guard l(lock);
  if (admin_command == "dump_ops_in_flight" ||
      admin_command == "dump_blocked_ops" ||
      admin_command == "dump_blocked_ops_count" ||
      admin_command == "dump_historic_ops" ||
      admin_command == "dump_historic_ops_by_duration" ||
      admin_command == "dump_historic_slow_ops") {

    const string error_str = "op_tracker tracking is not enabled now, so no ops are tracked currently, \
even those get stuck. Please enable \"mgr_enable_op_tracker\", and the tracker \
will start to track new ops received afterwards.";

    std::set<string> filters;
    std::vector<string> filter_str;
    if (cmd_getval(cmdmap, "filterstr", filter_str)) {
        copy(filter_str.begin(), filter_str.end(),
           inserter(filters, filters.end()));
    }

    if (admin_command == "dump_ops_in_flight") {
      if (!op_tracker.dump_ops_in_flight(f, false, filters)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    } else if (admin_command == "dump_blocked_ops") {
      if (!op_tracker.dump_ops_in_flight(f, true, filters)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    } else if (admin_command == "dump_blocked_ops_count") {
      if (!op_tracker.dump_ops_in_flight(f, true, filters, true)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    } else if (admin_command == "dump_historic_ops") {
      if (!op_tracker.dump_historic_ops(f, false, filters)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    } else if (admin_command == "dump_historic_ops_by_duration") {
      if (!op_tracker.dump_historic_ops(f, true, filters)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    } else if (admin_command == "dump_historic_slow_ops") {
      if (!op_tracker.dump_historic_ops(f, true, filters)) {
        ss << error_str;
        ret = -EINVAL;
        goto out;
      }
    }
  }
  dout(10) << "ret := " << ret << dendl;
  return true;

out:
  return false;
}
