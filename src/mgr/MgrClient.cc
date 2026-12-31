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


#include "MgrClient.h"

#include <algorithm>

#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "mgr/MgrContext.h"
#include "mon/MonMap.h"

#include "msg/Messenger.h"
#include "messages/MMgrMap.h"
#include "messages/MMgrReport.h"
#include "messages/MMgrOpen.h"
#include "messages/MMgrUpdate.h"
#include "messages/MMgrClose.h"
#include "messages/MMgrConfigure.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MMgrCommand.h"
#include "messages/MMgrCommandReply.h"
#include "messages/MPGStats.h"

using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::make_message;

namespace {

std::string format_counter_path(std::string path)
{
  std::replace(path.begin(), path.end(), '\0', ' ');
  return path;
}

} // anonymous namespace
using ceph::ref_cast;
using ceph::ref_t;

#define dout_subsys ceph_subsys_mgrc
#undef dout_prefix
#define dout_prefix *_dout << "mgrc " << __func__ << " "

// 保存外部通信依赖，使定时任务与消息分派共用客户端锁。
MgrClient::MgrClient(CephContext *cct_, Messenger *msgr_, MonMap *monmap_)
  : Dispatcher(cct_),
    cct(cct_),
    msgr(msgr_),
    monmap(monmap_),
    // 默认安全回调模式下，定时器持这把锁进入重连或上报。
    timer(cct_, lock)
{
  // 后续配置读取依赖有效上下文，通信器可稍后再设置。
  ceph_assert(cct != nullptr);
}

// 析构本身不发注销消息，主动清理由 shutdown 执行。
MgrClient::~MgrClient() = default;

// 启动定时器并允许处理消息，实际连接等待地图驱动。
void MgrClient::init()
{
  // 与消息分派互斥，避免定时器未启动时安排连接重试。
  std::lock_guard l(lock);

  // 进入可用阶段前必须已经提供通信器。
  ceph_assert(msgr != nullptr);

  // 先启用定时任务，再发布初始化标志并解除消息屏蔽。
  timer.init();
  initialized = true;
  dead = false;
}

// 关闭客户端时停止重试、撤销未完成命令并尝试注销服务。
void MgrClient::shutdown()
{
  // 使用可释放的独占锁，限时等待注销时允许其他线程进入。
  std::unique_lock l(lock);
  ldout(cct, 10) << dendl;

  // 从这里起分派入口会提前返回，关闭回包也受此判断影响。
  dead = true;

  // 撤销尚未执行的连接重试，避免等待期间重新建连。
  if (connect_retry_callback) {
    timer.cancel_event(connect_retry_callback);
    connect_retry_callback = nullptr;
  }

  // forget about in-flight commands if we are prematurely shut down
  // (e.g., by control-C)
  // 清表只销毁请求记录，既不调用完成回调，也不释放记录中的裸指针所指对象。
  command_table.clear();
  // 仅已注册服务、有连接且对端支持注销协议时发送关闭消息。
  if (service_daemon &&
      session &&
      session->con &&
      HAVE_FEATURE(session->con->get_features(), SERVER_MIMIC)) {
    ldout(cct, 10) << "closing mgr session" << dendl;
    // 以注册时的实例名和服务名定位服务端待移除记录。
    auto m = make_message<MMgrClose>();
    m->daemon_name = daemon_name;
    m->service_name = service_name;
    // 将注销请求交给连接，发送返回时尚未确认服务端删除。
    session->con->send_message2(m);
    // 配置以秒指定等待上限，转换成条件变量使用的时长。
    auto timeout = ceph::make_timespan(cct->_conf.get_val<double>(
			      "mgr_client_service_daemon_unregister_timeout"));
    // 等待会释放锁，未检查唤醒原因，超时后也继续关闭。
    shutdown_cond.wait_for(l, timeout);
  }

  // 停止定时器，结束尚未执行的报告调度。
  timer.shutdown();
  // 若仍有会话，先停用连接再释放其声明集合。
  if (session) {
    session->con->mark_down();
    session.reset();
  }
}

// 统一接收管理器控制消息和兼容两种协议的命令回复。
Dispatcher::dispatch_result_t MgrClient::ms_dispatch2(const ref_t<Message>& m)
{
  // 分派期间持锁，连接切换不能与事务回填交错。
  std::lock_guard l(lock);

  // 关闭标志优先于消息类型检查，包括关闭确认在内都会被跳过。
  if (dead) {
    return false;
  }

  switch(m->get_type()) {
  case MSG_MGR_MAP:
    // 地图可能改变连接目标，交由会话路径判断是否重连。
    return handle_mgr_map(ref_cast<MMgrMap>(m));
  case MSG_MGR_CONFIGURE:
    // 配置消息决定计数器筛选和报告周期。
    return handle_mgr_configure(ref_cast<MMgrConfigure>(m));
  case MSG_MGR_CLOSE:
    // 关闭处理只有在入口未被关闭标志挡住时才能执行。
    return handle_mgr_close(ref_cast<MMgrClose>(m));
  case MSG_COMMAND_REPLY:
    // 通用命令回包也可能来自其他服务，只接管管理器来源。
    if (m->get_source().type() == CEPH_ENTITY_TYPE_MGR) {
      MCommandReply *c = static_cast<MCommandReply*>(m.get());
      // 按事务号交给统一完成路径，分派结果与业务返回码分开。
      handle_command_reply(c->get_tid(), c->get_data(), c->rs, c->r);
      return true;
    } else {
      return false;
    }
  case MSG_MGR_COMMAND_REPLY:
    // 专用回包也先核对来源类型，避免误用其他实体的事务号。
    if (m->get_source().type() == CEPH_ENTITY_TYPE_MGR) {
      MMgrCommandReply *c = static_cast<MMgrCommandReply*>(m.get());
      // 两种回包共用同一在途命令表。
      handle_command_reply(c->get_tid(), c->get_data(), c->rs, c->r);
      return true;
    } else {
      return false;
    }
  default:
    ldout(cct, 30) << "Not handling " << *m << dendl; 
    return false;
  }
}

// 持锁切换到当前活动管理器，保留并重发仍在等待的命令。
void MgrClient::reconnect()
{
  // 地图分派、连接重置和定时重试都须在客户端锁内进入。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  // 有旧会话时先撤销连接和对应的报告计划。
  if (session) {
    ldout(cct, 4) << "Terminating session with "
		  << session->con->get_peer_addr() << dendl;
    // 停用旧连接，随会话一起丢弃旧端已知的计数器声明。
    session->con->mark_down();
    session.reset();
    // 周期归零，使新端首次下发非零周期时立即触发报告。
    stats_period = 0;
    // 取消旧事件并清除句柄，防止它向新会话发送旧计划的报告。
    if (report_callback != nullptr) {
      timer.cancel_event(report_callback);
      report_callback = nullptr;
    }
  }

  // 地图尚未通告可用时保留命令，等待后续连接机会。
  if (!map.get_available()) {
    ldout(cct, 4) << "No active mgr available yet" << dendl;
    return;
  }

  // 第一次连接不受重试间隔限制。
  if (!clock_t::is_zero(last_connect_attempt)) {
    auto now = clock_t::now();
    // 从上次实际尝试起按配置秒数计算最早可重连时刻。
    auto when = last_connect_attempt +
      ceph::make_timespan(
        cct->_conf.get_val<double>("mgr_connect_retry_interval"));
    // 间隔未满时只安排延迟重试，本次不创建会话。
    if (now < when) {
      // 多次地图或重置事件共用同一个待执行回调。
      if (!connect_retry_callback) {
	connect_retry_callback = timer.add_event_at(
	  when,
	  new LambdaContext([this](int r){
	      // 执行前清空事件指针，再按届时最新地图重新判断。
	      connect_retry_callback = nullptr;
	      reconnect();
	    }));
      }
      ldout(cct, 4) << "waiting to retry connect until " << when << dendl;
      return;
    }
  }

  // 已能立即连接时取消旧定时任务，避免它再次拆掉新连接。
  if (connect_retry_callback) {
    timer.cancel_event(connect_retry_callback);
    connect_retry_callback = nullptr;
  }

  ldout(cct, 4) << "Starting new session with " << map.get_active_addrs()
		<< dendl;
  // 记录发起尝试的时间，无需等待连接确认。
  last_connect_attempt = clock_t::now();

  // 新会话从空声明集合开始，首份报告会重新声明类型。
  session.reset(new MgrSessionState());
  // 使用活动地址向管理器实体发起连接。
  session->con = msgr->connect_to(CEPH_ENTITY_TYPE_MGR,
				  map.get_active_addrs());

  // 服务重连后重发最近状态，即使上次打包后内容未变。
  if (service_daemon) {
    daemon_dirty_status = true;
  }
  // 任务状态也需交给新的接收端。
  task_dirty_status = true;

  // Don't send an open if we're just a client (i.e. doing
  // command-sending, not stats etc)
  // 普通命令客户端无需登记，服务客户端和守护进程才发开启消息。
  if (msgr->get_mytype() != CEPH_ENTITY_TYPE_CLIENT || service_daemon) {
    _send_open();
  }

  // resend any pending commands
  // 从命令表逐项恢复未完成请求，沿用原事务号。
  auto p = command_table.get_commands().begin();
  while (p != command_table.get_commands().end()) {
    auto tid = p->first;
    auto& op = p->second;
    ldout(cct,10) << "resending " << tid << (op.tell ? " (tell)":" (cli)") << dendl;
    MessageRef m;
    // 定向请求必须结合保存的名称判断是否还能重发。
    if (op.tell) {
      // 非空目标已不再活动时，不能把指定实例的命令转给继任者。
      if (op.name.size() && op.name != map.active_name) {
	ldout(cct, 10) << "active mgr " << map.active_name << " != target "
		       << op.name << dendl;
	// 目标不符时不回填输出，若有回调则在客户端锁内以 -ENXIO 通知它。
	if (op.on_finish) {
	  op.on_finish->complete(-ENXIO);
	}
	// 先前移迭代器再删旧键，继续处理其他命令。
	++p;
	command_table.erase(tid);
	continue;
      }
      // Set fsid argument to signal that this is really a tell message (and
      // we are not a legacy client sending a non-tell command via MCommand).
      // 定向消息使用集群标识和通用命令格式，服务端据此区分旧客户端。
      m = op.get_message(monmap->fsid, false);
    } else {
      // 普通命令按新管理器的特性重选消息格式，集群标识留空。
      m = op.get_message(
	{},
	HAVE_FEATURE(map.active_mgr_features, SERVER_OCTOPUS));
    }
    ceph_assert(session);
    ceph_assert(session->con);
    // 重发只把消息交给连接，命令仍在表中等待回包。
    session->con->send_message2(std::move(m));
    ++p;
  }
}

// 向当前管理器登记报告身份和配置基线。
void MgrClient::_send_open()
{
  // 会话不存在时不构造消息，重连路径会按身份决定是否开启。
  if (session && session->con) {
    auto open = make_message<MMgrOpen>();
    // 有显式服务名时使用登记的服务与实例组合。
    if (!service_name.empty()) {
      open->service_name = service_name;
      open->daemon_name = daemon_name;
    } else {
      // 未指定服务时沿用本地实体的实例编号。
      open->daemon_name = cct->_conf->name.get_id();
    }
    // 只有服务注册路径在开启时附带进程元数据。
    if (service_daemon) {
      open->service_daemon = service_daemon;
      open->daemon_metadata = daemon_metadata;
    }
    // 从版本零请求运行配置，并保存本次编码版本供报告比较。
    cct->_conf.get_config_bl(0, &open->config_bl, &last_config_bl_version);
    // 编译默认值单独发送，服务端可以延迟解码。
    cct->_conf.get_defaults_bl(&open->config_defaults_bl);
    // 服务端收到开启消息后下发上报配置，普通进程缺资料时可能被断开。
    session->con->send_message2(open);
  }
}

// 通过独立消息更新已登记进程的元数据。
void MgrClient::_send_update()
{
  // 无连接时直接返回，函数本身不保留重试事件。
  if (session && session->con) {
    auto update = make_message<MMgrUpdate>();
    // 优先沿用调用方指定的服务身份，否则取本地实例编号。
    if (!service_name.empty()) {
      update->service_name = service_name;
      update->daemon_name = daemon_name;
    } else {
      update->daemon_name = cct->_conf->name.get_id();
    }
    // 只有设置更新标志时才复制属性表。
    if (need_metadata_update) {
      update->daemon_metadata = daemon_metadata;
    }
    // 将更新意图一同传给服务端，由它核对已有记录和非空数据。
    update->need_metadata_update = need_metadata_update;
    // 发送后没有在此等待服务端更新索引。
    session->con->send_message2(update);
  }
}

// 接收新地图后以会话和地址决定是否重建连接。
bool MgrClient::handle_mgr_map(ref_t<MMgrMap> m)
{
  // 分派入口已持锁，替换地图与选择对端共用这一临界区。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  ldout(cct, 20) << *m << dendl;

  // 先保存整张地图，使重连看到新的可用标志和协议特性。
  map = m->get_map();
  ldout(cct, 4) << "Got map version " << map.epoch << dendl;

  ldout(cct, 4) << "Active mgr is now " << map.get_active_addrs() << dendl;

  // Reset session?
  // 没有会话或地址向量变化才重连，单纯版本变化不会触发。
  if (!session ||
      session->con->get_peer_addrs() != map.get_active_addrs()) {
    reconnect();
  }

  return true;
}

// 仅当前会话的连接重置需要本客户端恢复。
bool MgrClient::ms_handle_reset(Connection *con)
{
  // 在锁内比较连接并重连，避免旧连接通知拆掉继任会话。
  std::lock_guard l(lock);
  // 过期连接或其他服务的连接重置交回分派链。
  if (session && con == session->con) {
    ldout(cct, 4) << __func__ << " con " << con << dendl;
    reconnect();
    return true;
  }
  return false;
}

// 此处不安排拒连重试，返回未处理。
bool MgrClient::ms_handle_refused(Connection *con)
{
  // do nothing for now
  return false;
}

// 发送本轮两类消息，再读取当前周期决定是否继续。
void MgrClient::_send_stats()
{
  // 先打包进程报告并清除本轮报告事件指针。
  _send_report();
  // 另发可选的归置组统计，二者使用不同消息。
  _send_pgstats();
  // 零周期阻止下一次调度，但不会撤回刚发送的本轮数据。
  if (stats_period != 0) {
    // 以秒为单位从本轮发送后重新计时，保留事件指针供重连取消。
    report_callback = timer.add_event_after(
      stats_period,
      new LambdaContext([this](int) {
	  // 定时器持客户端锁进入下一轮，沿用届时的上报配置。
	  _send_stats();
	}));
  }
}

// 将本轮计数器变化、状态和指标组织成单个会话报告。
void MgrClient::_send_report()
{
  // 打包依赖稳定的当前会话，且会改写声明集合和待发标志。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));
  ceph_assert(session);
  // 当前事件已开始执行，不能再把它作为待取消事件。
  report_callback = nullptr;

  auto report = make_message<MMgrReport>();
  // 从进程上下文取得本地性能计数器集合。
  auto pcc = cct->get_perfcounters_collection();

  // 在集合提供的访问范围内比较路径和读取样本。
  pcc->with_counters([this, report](
        const PerfCountersCollectionImpl::CounterMap &by_path)
  {
    // Helper for checking whether a counter should be included
    auto include_counter = [this](
			       const PerfCounters::perf_counter_data_any_d &ctr,
			       const PerfCounters &perf_counters) {
      // 用调整后的优先级筛选，等于阈值也会上报。
      return perf_counters.get_adjusted_priority(ctr.prio) >= (int)stats_threshold;
    };

    // Helper for cases where we want to forget a counter
    // 撤销类型时需同时更新线上变更列表和本地声明集合。
    auto undeclare = [report, this](const std::string &path)
    {
      // 通知接收方后续打包值中不再包含该路径。
      report->undeclare_types.push_back(path);
      ldout(cct,20) << " undeclare " << format_counter_path(path) << dendl;
      // 从本地集合删除，使以后重新入选时可以再次声明。
      session->declared.erase(path);
    };

    // 为紧凑的计数器值序列写入编码版本。
    ENCODE_START(1, 1, report->packed);

    // Find counters that no longer exist, and undeclare them
    // 先扫描上轮声明，找出本轮集合中已经消失的路径。
    for (auto p = session->declared.begin(); p != session->declared.end(); ) {
      // 取当前路径时先前移迭代器，允许撤销函数删除当前项。
      const auto &path = *(p++);
      // 本地已不存在的计数器无需再等阈值筛选。
      if (by_path.count(path) == 0) {
        undeclare(path);
      }
    }

    // 按路径顺序打包，接收方将按声明集合的顺序解码。
    for (const auto &i : by_path) {
      auto& path = i.first;
      auto& data = *(i.second.data);
      auto& perf_counters = *(i.second.perf_counters);

      // Find counters that still exist, but are no longer permitted by
      // stats_threshold
      // 仍存在但低于当前阈值的路径不再发送样本。
      if (!include_counter(data, perf_counters)) {
        // 仅对已经声明过的路径发送撤销通知。
        if (session->declared.count(path)) {
          undeclare(path);
        }
        continue;
      }

      // 首次入选或撤销后重新入选的路径需要携带类型信息。
      if (session->declared.count(path) == 0) {
        ldout(cct, 20) << " declare " << format_counter_path(path) << dendl;
        PerfCounterType type;
        type.path = path;
        // 描述和短名可缺省，只有提供时才复制。
        if (data.description) {
          type.description = data.description;
        }
        if (data.nick) {
          type.nick = data.nick;
        }
        // 类型决定接收方要解码的字段数，优先级和单位随声明发送。
        type.type = data.type;
        type.priority = perf_counters.get_adjusted_priority(data.prio);
        type.unit = data.unit;
        // 将声明放入本轮报告，并记住后续只需发送样本。
        report->declare_types.push_back(std::move(type));
        session->declared.insert(path);
      }

      // 每个入选路径先写一个无符号六十四位值，不重复写路径。
      encode(static_cast<uint64_t>(data.u64), report->packed);
      // 长期平均值额外携带两个计数字段，接收方按同一类型读取。
      if (data.type & PERFCOUNTER_LONGRUNAVG) {
        encode(static_cast<uint64_t>(data.avgcount), report->packed);
        encode(static_cast<uint64_t>(data.avgcount2), report->packed);
      }
    }
    // 封闭本轮编码区间，让接收端按版本读取。
    ENCODE_FINISH(report->packed);

    ldout(cct, 20) << "sending " << session->declared.size() << " counters ("
                      "of possible " << by_path.size() << "), "
		   << report->declare_types.size() << " new, "
                   << report->undeclare_types.size() << " removed"
                   << dendl;
  });

  ldout(cct, 20) << "encoded " << report->packed.length() << " bytes" << dendl;

  // 实例名优先取已登记的名称，缺省时取本地实体编号。
  if (daemon_name.size()) {
    report->daemon_name = daemon_name;
  } else {
    report->daemon_name = cct->_conf->name.get_id();
  }
  // 服务名与实例名共同供服务端查找进程状态。
  report->service_name = service_name;

  // 只有状态变化或重连要求重发时才携带服务状态。
  if (daemon_dirty_status) {
    report->daemon_status = daemon_status;
    // 打包后立即清除标志，此时还没有发送确认。
    daemon_dirty_status = false;
  }

  // 任务状态独立判断，允许只更新任务而不更新服务。
  if (task_dirty_status) {
    report->task_status = task_status;
    task_dirty_status = false;
  }

  // 健康指标移入本轮消息，后续需要生产方重新提供。
  report->daemon_health_metrics = std::move(daemon_health_metrics);

  // 配置版本变化才附带新编码并推进本地版本记录。
  cct->_conf.get_config_bl(last_config_bl_version, &report->config_bl,
			    &last_config_bl_version);

  // 安装了指标收集函数时才生成查询对应的报告载荷。
  if (get_perf_report_cb) {
    report->metric_report_message = MetricReportMessage(get_perf_report_cb());
  }

  // 提交给连接发送，服务端应用报告的时刻由接收路径决定。
  session->con->send_message2(report);

  // The mgr sends nothing back on this lossy session, and the idle check
  // counts only received traffic. Send a keepalive once half of our
  // ms_connection_idle_timeout has passed since the last one, so its ack
  // keeps the session from being reset.
  // 按单调时钟比较距上次保活发送的时长。
  auto now = ceph::mono_clock::now();
  // 达到空闲超时的一半时借保活应答补充入站流量。
  if (now - session->last_keepalive >=
      ceph::make_timespan(cct->_conf->ms_connection_idle_timeout / 2.0)) {
    session->con->send_keepalive();
    // 记录的是保活发出时间，无需等待应答。
    session->last_keepalive = now;
  }
}

// 为外部主动上报提供带锁入口。
void MgrClient::send_pgstats()
{
  // 锁住会话选择与回调读取，避免重连期间使用失效连接。
  std::lock_guard l(lock);
  _send_pgstats();
}

// 由调用方持锁，在有接收端时才采集归置组统计。
void MgrClient::_send_pgstats()
{
  // 会话和消息生成函数缺一时跳过，避免无目标采集。
  if (pgstats_cb && session) {
    // 将回调生成的独立统计消息交给当前连接。
    session->con->send_message(pgstats_cb());
  }
}

// 应用管理器下发的报告筛选条件、指标查询和周期。
bool MgrClient::handle_mgr_configure(ref_t<MMgrConfigure> m)
{
  // 调用方持锁，配置变更与定时打包不会交错。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  ldout(cct, 20) << *m << dendl;

  // 会话已消失时消费并丢弃配置，不启动报告任务。
  if (!session) {
    lderr(cct) << "dropping unexpected configure message" << dendl;
    return true;
  }

  ldout(cct, 4) << "stats_period=" << m->stats_period << dendl;

  // 新阈值在下次打包时生效，届时再撤销被排除的路径。
  if (stats_threshold != m->stats_threshold) {
    ldout(cct, 4) << "updated stats threshold: " << m->stats_threshold << dendl;
    stats_threshold = m->stats_threshold;
  }

  // 旧格式的存储指标查询非空时优先使用它。
  if (!m->osd_perf_metric_queries.empty()) {
    handle_config_payload(m->osd_perf_metric_queries);
  // 否则按通用指标消息中的载荷类型分派。
  } else if (m->metric_config_message) {
    const MetricConfigMessage &message = *m->metric_config_message;
    // 访问具体变体并调用对应配置回调。
    std::visit(HandlePayloadVisitor(this), message.payload);
  }

  // 只在从停用切到启用时立即上报，非零周期间切换不重排已有事件。
  bool starting = (stats_period == 0) && (m->stats_period != 0);
  // 当前周期决定下一轮是否续排，置零也不会在此取消旧事件。
  stats_period = m->stats_period;
  if (starting) {
    // 先发首份报告，再由发送路径安排定时器。
    _send_stats();
  }

  return true;
}

// 收到关闭消息时撤销本地服务标记并通知注销等待者。
bool MgrClient::handle_mgr_close(ref_t<MMgrClose> m)
{
  service_daemon = false;
  // 通知只负责唤醒，等待路径未用服务标志作为谓词。
  shutdown_cond.notify_all();
  return true;
}

// 登记普通管理器命令，允许在没有会话时先保留请求。
int MgrClient::start_command(vector<string>&& cmd, bufferlist&& inbl,
			     bufferlist *outbl, string *outs,
			     Context *onfinish)
{
  // 在锁内完成事务分配和首次发送判断，重连不会漏扫刚登记的命令。
  std::lock_guard l(lock);

  ldout(cct, 20) << "cmd: " << cmd << dendl;

  // 仅在允许缺少管理器且尚无地图时同步拒绝，不登记回调。
  if (map.epoch == 0 && mgr_optional) {
    ldout(cct,20) << " no MgrMap, assuming EACCES" << dendl;
    return -EACCES;
  }

  // 分配事务号并在表中保留输入，以便连接切换后重建消息。
  auto &op = command_table.start_command();
  op.cmd = std::move(cmd);
  op.inbl = std::move(inbl);
  // 表项只保存输出和回调的裸指针，调用方等待超时不会自动撤销这笔事务。
  op.outbl = outbl;
  op.outs = outs;
  op.on_finish = onfinish;

  // 有连接则立即发送，否则留在表中等待重连。
  if (session && session->con) {
    // Leaving fsid argument null because it isn't used historically, and
    // we can use it as a signal that we are sending a non-tell command.
    // 根据活动端是否支持 Octopus 特性选择专用或兼容消息。
    auto m = op.get_message(
      {},
      HAVE_FEATURE(map.active_mgr_features, SERVER_OCTOPUS));
    // 交给连接后仍保留事务，最终状态由回包提供。
    session->con->send_message2(std::move(m));
  } else {
    ldout(cct, 5) << "no mgr session (no running mgr daemon?), waiting" << dendl;
  }
  // 零只表示已受理，包含尚未发出的情况。
  return 0;
}

// 登记带目标的定向命令，保留目标供重连时复核。
int MgrClient::start_tell_command(
  string&& name,
  vector<string>&& cmd, bufferlist&& inbl,
  bufferlist *outbl, string *outs,
  Context *onfinish)
{
  // 与地图替换和命令重发共用客户端锁。
  std::lock_guard l(lock);

  ldout(cct, 20) << "target: " << name << " cmd: " << cmd << dendl;

  // 兼容无管理器的集群时，无地图直接返回权限错误。
  if (map.epoch == 0 && mgr_optional) {
    ldout(cct,20) << " no MgrMap, assuming EACCES" << dendl;
    return -EACCES;
  }

  // 建立事务并标记定向模式，重连路径据此选择消息格式。
  auto &op = command_table.start_command();
  op.tell = true;
  // 名称所有权移交给表项，后续重发读取保存的名称。
  op.name = std::move(name);
  op.cmd = std::move(cmd);
  op.inbl = std::move(inbl);
  // 保留调用方输出位置和完成上下文，待响应或目标失效时处理。
  op.outbl = outbl;
  op.outs = outs;
  op.on_finish = onfinish;

  // 首发判断读取已移动的形参，其内容未指定，不能据此保证核对了原目标。
  if (session && session->con && (name.size() == 0 || map.active_name == name)) {
    // Set fsid argument to signal that this is really a tell message (and
    // we are not a legacy client sending a non-tell command via MCommand).
    // 显式携带集群标识，以通用命令格式表明定向请求。
    auto m = op.get_message(monmap->fsid, false);
    // 发出后继续保留表项，未满足首发条件时也不立即报错。
    session->con->send_message2(std::move(m));
  } else {
    ldout(cct, 5) << "no mgr session (no running mgr daemon?), or "
		  << name << " not active mgr, waiting" << dendl;
  }
  // 返回受理状态，重连时目标不符可另以错误完成。
  return 0;
}

// 统一按事务号完成普通和定向命令，先写结果再唤醒调用方。
bool MgrClient::handle_command_reply(
  uint64_t tid,
  bufferlist& data,
  const std::string& rs,
  int r)
{
  // 整个查找、回调和删除过程由分派方持锁串行化。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  ldout(cct, 20) << "tid " << tid << " r " << r << dendl;

  // 未知或已完成的事务直接消费，重复回复不会再次触发回调。
  if (!command_table.exists(tid)) {
    ldout(cct, 4) << "handle_command_reply tid " << tid
            << " not found" << dendl;
    return true;
  }

  // 按事务号取回输出和回调，分派入口只筛选来源类型，此处不比较回复连接与当前会话。
  auto &op = command_table.get_command(tid);
  // 需要二进制输出时转移回包数据，避免再复制一份。
  if (op.outbl) {
    *op.outbl = std::move(data);
  }

  // 有文本输出位置时写入服务端说明，失败回包也可提供说明。
  if (op.outs) {
    *(op.outs) = rs;
  }

  // 按需回填输出后在客户端锁内调用回调，回调不能同步重入需要这把锁的接口。
  if (op.on_finish) {
    op.on_finish->complete(r);
  }

  // 回调返回后移除事务，后续重连不再重发。
  command_table.erase(tid);
  return true;
}

// 非服务进程可单独提交元数据，例如监视器发现本地版本变化时。
int MgrClient::update_daemon_metadata(
  const std::string& service,
  const std::string& name,
  const std::map<std::string,std::string>& metadata)
{
  // 身份、属性和发送标记在同一临界区更新。
  std::lock_guard l(lock);
  // 已注册服务使用开启消息传递属性，此入口拒绝覆盖它。
  if (service_daemon) {
    return -EEXIST;
  }
  ldout(cct,1) << service << "." << name << " metadata " << metadata << dendl;
  // 保存服务和实例标识，后续消息沿用这组身份。
  service_name = service;
  daemon_name = name;
  daemon_metadata = metadata;
  // 下一次报告也会尝试携带状态。
  daemon_dirty_status = true;

  // 仅首次满足更新标志且属性非空时尝试发送。
  if (need_metadata_update &&
      !daemon_metadata.empty()) {
    _send_update();
    // 即使没有会话导致发送函数提前返回，此处也会清除更新标志。
    need_metadata_update = false;
  }

  return 0;
}

// 登记服务身份，允许普通客户端建连后再开始服务上报。
int MgrClient::service_daemon_register(
  const std::string& service,
  const std::string& name,
  const std::map<std::string,std::string>& metadata)
{
  // 让并发注册与重连对服务身份的读取互斥。
  std::lock_guard l(lock);
  // 同一客户端不能重复登记服务身份。
  if (service_daemon) {
    return -EEXIST;
  }
  ldout(cct,1) << service << "." << name << " metadata " << metadata << dendl;
  // 先保存服务标志、名称和属性，后续重连据此重新开启。
  service_daemon = true;
  service_name = service;
  daemon_name = name;
  daemon_metadata = metadata;
  // 使第一份报告带上当前状态，哪怕状态表为空。
  daemon_dirty_status = true;

  // late register?
  // 已连接的普通客户端此前跳过了开启消息，此时补发登记。
  if (msgr->get_mytype() == CEPH_ENTITY_TYPE_CLIENT && session && session->con) {
    _send_open();
  }

  // 返回本地登记结果，未等待服务端发布服务地图。
  return 0;
}

// 缓存最新服务状态，交由下一轮报告发送。
int MgrClient::service_daemon_update_status(
  std::map<std::string,std::string>&& status)
{
  // 在报告打包使用的锁内同时替换状态和设置待发标记。
  std::lock_guard l(lock);
  ldout(cct,10) << status << dendl;
  // 多次更新只保留最后一份完整状态表。
  daemon_status = std::move(status);
  daemon_dirty_status = true;
  return 0;
}

// 更新任务状态并单独安排它随报告发送。
int MgrClient::service_daemon_update_task_status(
  std::map<std::string,std::string> &&status) {
  // 与报告读取和清除任务标志的操作互斥。
  std::lock_guard l(lock);
  ldout(cct,10) << status << dendl;
  // 以新表覆盖前一批任务状态，下一轮按标志复制。
  task_status = std::move(status);
  task_dirty_status = true;
  return 0;
}

// 接收供下一次上报的健康指标集合。
void MgrClient::update_daemon_health(std::vector<DaemonHealthMetric>&& metrics)
{
  // 与报告移出指标的操作串行，避免同时移动同一容器。
  std::lock_guard l(lock);
  // 替换尚未上报的内容，本地不按批次累加。
  daemon_health_metrics = std::move(metrics);
}

