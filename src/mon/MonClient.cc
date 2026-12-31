// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include <algorithm>
#include <iterator>
#include <random>

#include <boost/asio/post.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/filtered.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <boost/range/algorithm_ext/copy_n.hpp>
#include "common/weighted_shuffle.h"

#include "include/random.h"
#include "include/scope_guard.h"
#include "include/stringify.h"

#include "msg/Messenger.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MMonMap.h"
#include "messages/MConfig.h"
#include "messages/MAuth.h"
#include "messages/MLogAck.h"
#include "messages/MAuthReply.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MPing.h"

#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"
#include "common/errno.h"
#include "common/hostname.h"
#include "common/LogClient.h"

#include "MonClient.h"
#include "error_code.h"
#include "MonMap.h"
#include "mon_types.h" // for ceph::features::mon::*

#include "auth/Auth.h"
#include "auth/KeyRing.h"
#include "auth/AuthClientHandler.h"
#include "auth/AuthRegistry.h"
#include "auth/RotatingKeyRing.h"

#define dout_subsys ceph_subsys_monc

/* Used by both MonClient and MonConnection. */
// 将认证失败按进程配置转换为立即退出或访问被拒绝。
static int handle_auth_failure(CephContext* cct)
{
  // 读取失败时使用的退出码，负值允许调用链自行收尾。
  int ecode = cct->_conf.get_val<int64_t>("auth_exit_on_failure");
  // 零也会触发立即退出，不再返回给认证等待者。
  if (ecode >= 0) {
    lderr(cct) << __func__ << " exiting with " << ecode << " due to auth failure" << dendl;
    _exit(ecode);
  }
  // 保留进程时用负错误码通知上层。
  return -EACCES;
}

#undef dout_prefix
#define dout_prefix *_dout << "monclient" << (_hunting() ? "(hunting)":"") << ": "

namespace asio = boost::asio;
namespace bs = boost::system;
using std::string;
using namespace std::literals;

// 构造时绑定定时器锁和外部事件循环，尚未启动网络会话。
MonClient::MonClient(CephContext *cct_, boost::asio::io_context& service) :
  Dispatcher(cct_),
  AuthServer(cct_),
  messenger(NULL),
  // 维护回调与收包路径共用客户端锁。
  timer(cct_, monc_lock),
  service(service),
  initialized(false),
  log_client(NULL),
  more_log_pending(false),
  // 首次收到监视器映射前取图调用需要等待。
  want_monmap(true),
  had_a_connection(false),
  // 首轮寻找监视器从最小间隔倍数开始。
  reopen_interval_multiplier(
    cct_->_conf.get_val<double>("mon_client_hunt_interval_min_multiple")),
  // 命令和版本查询各自从一开始分配编号。
  last_mon_command_tid(0),
  version_req_id(0)
{}

// 析构体不主动停机，已初始化实例由调用者先执行关闭流程。
MonClient::~MonClient()
{
}

// 根据本地配置准备联系监视器所需的初始地址表。
int MonClient::build_initial_monmap()
{
  ldout(cct, 10) << __func__ << dendl;
  // 按普通客户端模式构图，保留失败码供引导流程判断。
  int r = monmap.build_initial(cct, false, std::cerr);
  ldout(cct,10) << "monmap:\n";
  monmap.print(*_dout);
  *_dout << dendl;
  return r;
}

// 请求持续接收监视器映射，并等待首次取图条件满足。
int MonClient::get_monmap()
{
  ldout(cct, 10) << __func__ << dendl;
  // 将登记订阅和检查等待条件与收图回调串行化。
  std::unique_lock l(monc_lock);

  // 起点零请求当前映射，标志零表示后续仍关注变化。
  sub.want("monmap", 0, 0);
  // 已有候选时沿用正在进行的握手，此处不会单独刷新待发项。
  if (!_opened())
    // 重开路径会装载订阅并安排发送。
    _reopen_session();
  // 等待时释放锁，醒来后复查标志，配置通知也可能唤醒此处。
  map_cond.wait(l, [this] { return !want_monmap; });
  ldout(cct, 10) << __func__ << " done" << dendl;
  return 0;
}

// 在正式通信器安装前用临时会话同步取得启动配置。
int MonClient::get_monmap_and_config()
{
  ldout(cct, 10) << __func__ << dendl;
  // 此路径会接管并删除临时通信器，要求入口没有外部通信器。
  ceph_assert(!messenger);

  // 取配置最多进入十轮，初始化和认证错误会提前结束。
  int tries = 10;

  // 在创建认证会话前准备进程的加密环境。
  cct->init_crypto();
  // 退出时在临时通信器清理之后配对释放。
  auto shutdown_crypto = make_scope_guard([this] {
    cct->shutdown_crypto();
  });

  // 先从本地确定可联系的地址，避免依赖尚未获取的集群配置。
  int r = build_initial_monmap();
  // 无法定位监视器时原样返回构图错误。
  if (r < 0) {
    lderr(cct) << __func__ << " cannot identify monitors to contact" << dendl;
    return r;
  }

  // 为本次引导单独建立客户端通信器。
  messenger = Messenger::create_client_messenger(
    cct, "temp_mon_client");
  ceph_assert(messenger);
  // 先挂入高优先级分发器，再启动收发线程。
  messenger->add_dispatcher_head(this, Dispatcher::PRIORITY_HIGH);
  messenger->start();
  // 让提前返回也能停止临时通信器并回收资源。
  auto shutdown_msgr = make_scope_guard([this] {
    messenger->shutdown();
    // 等待通信器停止后才能删除并清空成员指针。
    messenger->wait();
    delete messenger;
    messenger = nullptr;
    // 已知集群标识时在清理阶段写回上下文，即使取配置失败也会检查。
    if (!monmap.fsid.is_zero()) {
      cct->_conf.set_val("fsid", stringify(monmap.fsid));
    }
  });

  // 切换到引导模式，让收包线程只暂存配置。
  want_bootstrap_config = true;
  auto shutdown_config = make_scope_guard([this] {
    // 与配置到达互斥地退出引导模式并释放未取走的消息。
    std::unique_lock l(monc_lock);
    want_bootstrap_config = false;
    bootstrap_config.reset();
  });

  // 单独保留成功取出的消息，便于解锁后同步应用。
  ceph::ref_t<MConfig> config;
  // 每轮重新准备客户端状态，复用外层临时通信器。
  while (tries-- > 0) {
    // 安装认证与定时维护所需的对象。
    r = init();
    // 初始化失败直接返回，由外层守卫清理临时资源。
    if (r < 0) {
      return r;
    }
    // 按挂载超时秒数等待认证，握手同时登记映射和配置订阅。
    r = authenticate(
      cct->_conf.get_val<std::chrono::seconds>("client_mount_timeout").count());
    // 认证失败跳出重试循环，进入下方统一关闭路径。
    if (r < 0) {
      break;
    }
    {
      // 在同一把锁下读取映射特性和配置引用。
      std::unique_lock l(monc_lock);
      // 只有已知非零版本且缺少相应特性时，才能判定旧集群无需取配置。
      if (monmap.get_epoch() &&
	  !monmap.persistent_features.contains_all(
	    ceph::features::mon::FEATURE_MIMIC)) {
	ldout(cct,10) << __func__ << " pre-mimic monitor, no config to fetch"
		      << dendl;
	r = 0;
	break;
      }
      // 正常情况下同时等到配置和非零映射，任一到达都会唤醒复查。
      while ((!bootstrap_config || monmap.get_epoch() == 0) && r == 0) {
	ldout(cct,20) << __func__ << " waiting for monmap|config" << dendl;
	// 每次等待都释放客户端锁，以一次寻址间隔为限。
	auto status = map_cond.wait_for(l, ceph::make_timespan(
	    cct->_conf->mon_client_hunt_interval));
	// 超时只终止内层等待，下面仍会检查已到达的配置。
	if (status == std::cv_status::timeout) {
	  r = -ETIMEDOUT;
	}
      }

      // 即便映射仍为零，超时后已有配置也会被接收并清除错误。
      if (bootstrap_config) {
	ldout(cct,10) << __func__ << " success" << dendl;
	// 移走消息引用，使退出守卫不会提前释放待应用的配置。
	config = std::move(bootstrap_config);
	r = 0;
	break;
      }
    }
    lderr(cct) << __func__ << " failed to get config" << dendl;
    // 缺少配置时先停掉本轮客户端，再尝试重新初始化。
    shutdown();
    continue;
  }

  // 旧集群或失败路径没有配置消息可应用。
  if (config) {
    // apply the bootstrap config to ensure its applied prior to completing
    // the bootstrap
    // 在返回引导结果前同步写入配置，后续初始化即可读取。
    cct->_conf.set_mon_vals(cct, config->config, config_cb);
  }

  // 先停客户端，再由作用域守卫清理临时通信器和加密环境。
  shutdown();
  return r;
}


/**
 * Ping the monitor with id @p mon_id and set the resulting reply in
 * the provided @p result_reply, if this last parameter is not NULL.
 *
 * So that we don't rely on the MonClient's default messenger, set up
 * during connect(), we create our own messenger to comunicate with the
 * specified monitor.  This is advantageous in the following ways:
 *
 * - Isolate the ping procedure from the rest of the MonClient's operations,
 *   allowing us to not acquire or manage the big monc_lock, thus not
 *   having to block waiting for some other operation to finish before we
 *   can proceed.
 *   * for instance, we can ping mon.FOO even if we are currently hunting
 *     or blocked waiting for auth to complete with mon.BAR.
 *
 * - Ping a monitor prior to establishing a connection (using connect())
 *   and properly establish the MonClient's messenger.  This frees us
 *   from dealing with the complex foo that happens in connect().
 *
 * We also don't rely on MonClient as a dispatcher for this messenger,
 * unlike what happens with the MonClient's default messenger.  This allows
 * us to sandbox the whole ping, having it much as a separate entity in
 * the MonClient class, considerably simplifying the handling and dispatching
 * of messages without needing to consider monc_lock.
 *
 * Current drawback is that we will establish a messenger for each ping
 * we want to issue, instead of keeping a single messenger instance that
 * would be used for all pings.
 */
int MonClient::ping_monitor(const string &mon_id, string *result_reply)
{
  ldout(cct, 10) << __func__ << dendl;

  string new_mon_id;
  if (monmap.contains("noname-"+mon_id)) {
    new_mon_id = "noname-"+mon_id;
  } else {
    new_mon_id = mon_id;
  }

  if (new_mon_id.empty()) {
    ldout(cct, 10) << __func__ << " specified mon id is empty!" << dendl;
    return -EINVAL;
  } else if (!monmap.contains(new_mon_id)) {
    ldout(cct, 10) << __func__ << " no such monitor 'mon." << new_mon_id << "'"
                   << dendl;
    return -ENOENT;
  }

  // N.B. monc isn't initialized

  auth_registry.refresh_config();

  KeyRing keyring;
  CachedStackStringStream css;
  int keyload = keyring.from_ceph_context(cct, css.get());
  if (keyload < 0) {
    ldout(cct, 10) << "could not load key: " << css->strv() << dendl;
    // asking for cephx means providing a key, even when another method is
    // allowed too. cephx is still listed if refresh_config() loaded the key
    // and this load did not.
    if (auth_registry.no_keyring_disabled_cephx(CEPH_ENTITY_TYPE_MON) ||
        auth_registry.is_supported_method(CEPH_ENTITY_TYPE_MON,
                                          CEPH_AUTH_CEPHX)) {
      return keyload;
    }
  }
  RotatingKeyRing rkeyring(cct, cct->get_module_type(), &keyring);

  MonClientPinger *pinger = new MonClientPinger(cct,
						&rkeyring,
						result_reply);

  Messenger *smsgr = Messenger::create_client_messenger(cct, "temp_ping_client");
  smsgr->add_dispatcher_head(pinger, Dispatcher::PRIORITY_HIGH);
  smsgr->set_auth_client(pinger);
  smsgr->start();

  ConnectionRef con;
  {
    // The pinger runs without monc_lock on purpose (see above), so its
    // MonConnection is guarded by the pinger's own lock, which the AuthClient
    // callbacks take before reaching into it.
    //
    // Take that lock before connecting rather than just around the assignment
    // below: the messenger already has the pinger as its auth client, so as
    // soon as the connection starts a msgr worker can call into those
    // callbacks, and they dereference mc.  Holding it from here makes the
    // worker wait for mc instead of racing with it or finding it null.
    std::lock_guard l(pinger->lock);
    con = smsgr->connect_to_mon(monmap.get_addrs(new_mon_id));
    ldout(cct, 10) << __func__ << " ping mon." << new_mon_id
                   << " " << con->get_peer_addr() << dendl;

    pinger->mc.reset(new MonConnection(cct, con, 0, &auth_registry,
				       pinger->lock));
    pinger->mc->start(monmap.get_epoch(), entity_name);
  }
  con->send_message(new MPing);

  int ret = pinger->wait_for_reply(cct->_conf->mon_client_ping_timeout);
  if (ret == 0) {
    ldout(cct,10) << __func__ << " got ping reply" << dendl;
  } else {
    ret = -ret;
  }

  con->mark_down();
  pinger->mc.reset();
  // ~AsyncConnection uses its messenger, so drop ours before deleting it
  con.reset();
  smsgr->shutdown();
  smsgr->wait();
  delete smsgr;
  delete pinger;
  return ret;
}

// 按消息类型和连接归属分发，返回假时保留引用给后续处理者。
bool MonClient::ms_dispatch(Message *m)
{
  ldout(cct, 25) << __func__ << " processing " << m << dendl;
  // we only care about these message types
  // 先筛选本组件负责的消息，其他映射由各自消费者处理。
  switch (m->get_type()) {
  case CEPH_MSG_MON_MAP:
  case CEPH_MSG_AUTH_REPLY:
  case CEPH_MSG_MON_SUBSCRIBE_ACK:
  case CEPH_MSG_MON_GET_VERSION_REPLY:
  case MSG_MON_COMMAND_ACK:
  case MSG_COMMAND_REPLY:
  case MSG_LOGACK:
  case MSG_CONFIG:
    break;
  case CEPH_MSG_PING:
    m->put();
    return true;
  default:
    // 例如 OSDMap 由对象客户端或守护进程消费，MgrMap 由管理服务客户端消费。
    return false;
  }

  // 串行检查停止标志、会话归属及随后对请求表的修改。
  std::lock_guard lock(monc_lock);

  // 关闭后只释放已接管的消息，避免再次推进会话。
  if (stopping) {
    ldout(cct, 5) << " dropping because stopping: " << *m << dendl;
    m->put();
    return true;
  }

  // 普通监视器消息须来自本轮连接，匿名定向连接另行匹配。
  if (!m->get_connection()->is_anon() &&
      m->get_source().type() == CEPH_ENTITY_TYPE_MON) {
    // 选址期间还没有胜出的主会话，允许当前候选返回应答。
    if (_hunting()) {
      // 以连接实例查表，过滤上轮同地址连接的迟到消息。
      auto p = _find_pending_con(m->get_connection());
      if (p == pending_cons.end()) {
	// ignore any messages outside hunting sessions
	ldout(cct, 10) << "discarding stray monitor message " << *m << dendl;
	m->put();
	return true;
      }
    // 选址结束后只接收主连接上的普通监视器消息。
    } else if (!active_con || active_con->get_con() != m->get_connection()) {
      // ignore any messages outside our session(s)
      ldout(cct, 10) << "discarding stray monitor message " << *m << dendl;
      m->put();
      return true;
    }
  }

  switch (m->get_type()) {
  case CEPH_MSG_MON_MAP:
    // 先更新本地映射，再决定原消息引用归谁释放。
    handle_monmap(static_cast<MMonMap*>(m));
    // 透传时后续分发器仍能读取完整消息。
    if (passthrough_monmap) {
      return false;
    } else {
      // 未启用透传时由本入口释放映射引用。
      m->put();
    }
    break;
  case CEPH_MSG_AUTH_REPLY:
    // 旧协议认证处理函数接管回复并推进对应握手。
    handle_auth(static_cast<MAuthReply*>(m));
    break;
  case CEPH_MSG_MON_SUBSCRIBE_ACK:
    // 订阅确认仅参与续订计时，不推进任何映射版本。
    handle_subscribe_ack(static_cast<MMonSubscribeAck*>(m));
    break;
  case CEPH_MSG_MON_GET_VERSION_REPLY:
    // 版本查询按句柄完成，与主动推送的映射分开。
    handle_get_version_reply(static_cast<MMonGetVersionReply*>(m));
    break;
  case MSG_MON_COMMAND_ACK:
    // 主会话命令回执按事务号归还结果。
    handle_mon_command_ack(static_cast<MMonCommandAck*>(m));
    break;
  case MSG_COMMAND_REPLY:
    // 通用命令回复只有来自匿名监视器连接时才归本客户端。
    if (m->get_connection()->is_anon() &&
        m->get_source().type() == CEPH_ENTITY_TYPE_MON) {
      // this connection is from 'tell'... ignore everything except our command
      // reply.  (we'll get misc other message because we authenticated, but we
      // don't need them.)
      // 把定向命令结果交给统一完成路径。
      handle_command_reply(static_cast<MCommandReply*>(m));
      return true;
    }
    // leave the message for another dispatch handler (e.g., Objecter)
    return false;
  case MSG_LOGACK:
    // 有日志来源时先消费确认，再决定是否续发积压。
    if (log_client) {
      log_client->handle_log_ack(static_cast<MLogAck*>(m));
      m->put();
      // 上批之后仍有待发日志才立即取下一批。
      if (more_log_pending) {
	send_log();
      }
    } else {
      m->put();
    }
    break;
  case MSG_CONFIG:
    // 引导期转移消息引用，运行期交给事件循环处理。
    handle_config(static_cast<MConfig*>(m));
    break;
  }
  return true;
}

// 从外部日志队列取一批，借用主会话发送。
void MonClient::send_log(bool flush)
{
  // 未绑定日志客户端时无需取消息。
  if (log_client) {
    // 由日志客户端根据刷新标志决定本批内容。
    auto lm = log_client->get_mon_log_message(flush);
    // 有实际载荷时才移交给发送路径。
    if (lm)
      _send_mon_message(std::move(lm));
    // 重新记录积压状态，供确认回调决定是否续发。
    more_log_pending = log_client->are_pending();
  }
}

// 在与定时发送相同的锁下尝试发送一批日志。
void MonClient::flush_log()
{
  std::lock_guard l(monc_lock);
  // 此处沿用默认刷新参数，返回时不保证远端已接收。
  send_log();
}

/* Unlike all the other message-handling functions, we don't put away a reference
* because we want to support MMonMap passthrough to other Dispatchers. */
// 安装收到的监视器映射，复查连接、认证材料和等待条件。
void MonClient::handle_monmap(MMonMap *m)
{
  ldout(cct, 10) << __func__ << " " << *m << dendl;
  // 保留来源地址，分别在替换前后的地址表中查找对端。
  auto con_addrs = m->get_source_addrs();
  string old_name = monmap.get_name(con_addrs);
  // 分别记录成员映射版本和认证版本，两者触发不同动作。
  const auto old_epoch = monmap.get_epoch();
  const auto old_auth_epoch = monmap.auth_epoch;

  auto p = m->monmapbl.cbegin();
  // 直接解码到客户端持有的映射，后续判断使用新内容。
  decode(monmap, p);

  ldout(cct, 10) << " got monmap " << monmap.epoch
		 << " from mon." << old_name
		 << " (according to old e" << monmap.get_epoch() << ")"
 		 << dendl;
  ldout(cct, 10) << "dump:\n";
  monmap.print(*_dout);
  *_dout << dendl;

  // 版本变化后序号可能重新分配，旧的已尝试集合不再适用。
  if (old_epoch != monmap.get_epoch()) {
    tried.clear();
  }
  // 原映射无法确定对端身份时重新选址。
  if (old_name.size() == 0) {
    ldout(cct,10) << " can't identify which mon we were connected to" << dendl;
    _reopen_session();
  } else {
    // 用同一来源地址检查新映射是否仍包含该监视器。
    auto new_name = monmap.get_name(con_addrs);
    // 来源地址已消失时不能继续依赖原会话。
    if (new_name.empty()) {
      ldout(cct, 10) << "mon." << old_name << " at " << con_addrs
		     << " went away" << dendl;
      // can't find the mon we were talking to (above)
      _reopen_session();
    // 本端希望使用新版协议且新表提供新版地址时，升级旧连接。
    } else if (messenger->should_use_msgr2() &&
	       monmap.get_addrs(new_name).has_msgr2() &&
	       !con_addrs.has_msgr2()) {
      ldout(cct,1) << " mon." << new_name << " has (v2) addrs "
		   << monmap.get_addrs(new_name) << " but i'm connected to "
		   << con_addrs << ", reconnecting" << dendl;
      _reopen_session();
    }
  }

  // 把最新监视器地址同步给共享上下文。
  cct->set_mon_addrs(monmap);

  // 只有认证版本严格前进才作废本地认证材料。
  if (old_auth_epoch < monmap.auth_epoch) {
    ldout(cct, 1) << "auth epoch has changed: invalidating tickets and rotating secrets" << dendl;
    // 清除旧票据后尝试在可用会话上更新。
    _wipe_secrets_and_tickets();
  }

  // 报告已安装的版本，使持续订阅下次从后一版接续。
  sub.got("monmap", monmap.get_epoch());
  // 通知和清标志都在锁内，等待者重新获得锁后才会检查条件。
  map_cond.notify_all();
  want_monmap = false;

  // 新版握手在初始映射版本为零时可把认证收尾留到这里。
  if (authenticate_err == 1) {
    _finish_auth(0);
  }
}

// 将配置消息交给引导等待者或运行期的串行执行器。
void MonClient::handle_config(MConfig *m)
{
  ldout(cct,10) << __func__ << " " << *m << dendl;

  // 引导阶段必须由调用线程在返回前同步应用配置。
  if (want_bootstrap_config) {
    // get_monmap_and_config is waiting for config which it will apply
    // synchronously
    // 接管已有引用并唤醒等待者，此分支不再手动释放消息。
    bootstrap_config = ceph::ref_t<MConfig>(m, false);
    map_cond.notify_all();
    return;
  }

  // Take the sledgehammer approach to ensuring we don't depend on
  // anything in MonClient.
  // 捕获上下文引用和回调副本，排队任务无需继续访问客户端对象。
  boost::asio::post(finish_strand,
		    [m, cct = boost::intrusive_ptr<CephContext>(cct),
		     config_notify_cb = config_notify_cb,
		     config_cb = config_cb]() {
		      // 先写入监视器配置，再通知依赖新配置的组件。
		      cct->_conf.set_mon_vals(cct.get(), m->config, config_cb);
		      // 未注册通知时只应用配置。
		      if (config_notify_cb) {
			config_notify_cb();
		      }
		      // 最后释放分发入口移交的消息引用。
		      m->put();
		    });
}

// ----------------------

// 准备认证材料和消息入口，启动维护定时器。
int MonClient::init()
{
  ldout(cct, 10) << __func__ << dendl;

  // 初始化期间阻止收包和定时维护看到半成品状态。
  std::lock_guard l(monc_lock);
  // 允许引导重试复用曾经关闭的实例。
  stopping = false;

  // 从当前配置取得本轮认证实体名。
  entity_name = cct->_conf->name;

  // 刷新认证方法列表后再判断是否必须加载密钥。
  auth_registry.refresh_config();

  // 每轮创建新的本地密钥环。
  keyring.reset(new KeyRing);
  CachedStackStringStream css;
  // 保留加载结果，由实际启用的认证方式决定是否致命。
  int keyload = keyring->from_ceph_context(cct, css.get());
  // 仍支持 CephX 时本次读取必须成功。
  if (auth_registry.is_supported_method(messenger->get_mytype(),
					CEPH_AUTH_CEPHX)) {
    // this should succeed, because auth_registry just checked!
    // 注册表检查后密钥仍可能发生变化，向上返回实际读取错误。
    if (keyload < 0) {
      // but be somewhat graceful in case there was a race condition
      lderr(cct) << css->strv() << dendl;
      return keyload;
    }
  // 其他认证方式可在缺少本地密钥时继续。
  } else if (keyload < 0) {
    ldout(cct, 5) << "Key loading failed with: " << css->strv() << dendl;
  }
  // 没有任何可用方法时终止初始化，避免进入无效握手。
  if (!auth_registry.any_supported_methods(messenger->get_mytype())) {
    lderr(cct) << "No supported authentication method found! Is the keyring missing?" << dendl;
    if (keyload < 0) {
      lderr(cct) << "Key loading failed with: " << css->strv() << dendl;
    }
    lderr(cct) << "Try debugging using arguments: --debug_monc=20 --debug_auth=5" << dendl;
    return -ENOENT;
  }

  // 用本地密钥环和模块类型初始化轮换密钥管理。
  rotating_secrets.reset(
    new RotatingKeyRing(cct, cct->get_module_type(), keyring.get()));

  // 材料准备好后允许命令入口接收工作。
  initialized = true;

  // 让通信器把握手回调和高优先级消息交给本实例。
  messenger->set_auth_client(this);
  messenger->add_dispatcher_head(this, Dispatcher::PRIORITY_HIGH);

  // 启动持锁定时器并安排第一次会话检查。
  timer.init();
  schedule_tick();

  cct->get_admin_socket()->register_command(
    "rotate-key",
    this,
    "rotate live authentication key");
  cct->get_admin_socket()->register_command(
    "wipe-rotating-secrets",
    this,
    "wipe rotating secrets");

  return 0;
}

// 停止客户端工作并将仍在等待的请求交给各自的取消路径。
void MonClient::shutdown()
{
  ldout(cct, 10) << __func__ << dendl;

  cct->get_admin_socket()->unregister_commands(this);
  
  // 持锁标记停止，阻止应答和重开路径插入清理过程。
  monc_lock.lock();
  stopping = true;
  // 逐一移交版本回调，关闭错误与重连时的可重试错误分开。
  while (!version_requests.empty()) {
    ldout(cct, 20) << __func__ << " canceling and discarding version request "
		   << version_requests.begin()->first << dendl;
    // 异步投递关闭错误，两个版本占位值均为零。
    asio::post(service.get_executor(),
               asio::append(std::move(version_requests.begin()->second),
                            make_error_code(monc_errc::shutting_down), 0, 0));
    // 回调已移走，删除索引以免迟到回复再次完成。
    version_requests.erase(version_requests.begin());
  }
  // 取消会删除当前命令，每轮重新取表首。
  while (!mon_commands.empty()) {
    auto tid = mon_commands.begin()->first;
    // 复用命令超时收尾，因此在途命令收到超时结果。
    _cancel_mon_command(tid);
  }
  ldout(cct, 20) << __func__ << " discarding " << waiting_for_session.size()
		 << " pending message(s)" << dendl;
  // 丢弃尚未移交给连接的消息引用。
  waiting_for_session.clear();

  // 释放主会话和全部候选，连接析构时标记断开。
  active_con.reset();
  pending_cons.clear();

  // 清除客户端持有的认证器及本轮认证状态。
  auth.reset();
  global_id = 0;
  authenticate_err = 0;
  authenticated = false;

  // 请求和连接清理完毕后先释放锁，停止标志仍然有效。
  monc_lock.unlock();

  if (initialized) {
    initialized = false;
  }
  // 按定时器要求重新持锁停机，阻止维护回调继续排队。
  monc_lock.lock();
  timer.shutdown();
  monc_lock.unlock();
}

// 预先登记基础订阅，再等待会话选定或认证失败。
int MonClient::authenticate(double timeout)
{
  // 会话检查与进入条件等待使用同一把锁，等待时交给认证回调。
  std::unique_lock lock{monc_lock};

  // 已有主连接时直接成功，不重复发起握手。
  if (active_con) {
    ldout(cct, 5) << "already authenticated" << dendl;
    return 0;
  }
  // 有本地版本时只要求后一版，否则从零请求当前监视器映射。
  sub.want("monmap", monmap.get_epoch() ? monmap.get_epoch() + 1 : 0, 0);
  // 同时登记持续配置订阅，由重开路径一起发送。
  sub.want("config", 0, 0);
  // 已有候选就等待其结果，避免替换正在认证的连接。
  if (!_opened())
    _reopen_session();

  // 将秒数转换为单调时钟的固定截止点，反复唤醒不延长期限。
  auto until = ceph::mono_clock::now();
  until += ceph::make_timespan(timeout);
  if (timeout > 0.0)
    ldout(cct, 10) << "authenticate will time out at " << until << dendl;
  // 没有主连接且尚无负错误时继续等待。
  while (!active_con && authenticate_err >= 0) {
    // 正超时使用绝对截止点，非正值走无限等待分支。
    if (timeout > 0.0) {
      auto r = auth_cond.wait_until(lock, until);
      // 超时返回后再次核对主连接，避免覆盖刚完成的认证。
      if (r == std::cv_status::timeout && !active_con) {
	ldout(cct, 0) << "authenticate timed out after " << timeout << dendl;
	authenticate_err = -ETIMEDOUT;
      }
    } else {
      // 释放锁等待通知，恢复后由外层循环检查真实状态。
      auth_cond.wait(lock);
    }
  }

  // 只有观察到主连接才设置同步认证成功标记。
  if (active_con) {
    ldout(cct, 5) << __func__ << " success, global_id "
		  << active_con->get_global_id() << dendl;
    // active_con should not have been set if there was an error
    ceph_assert(authenticate_err >= 0);
    authenticated = true;
  }

  // 失败且因缺少密钥禁用 CephX 时补充原因，保留原结果。
  if (authenticate_err < 0 && auth_registry.no_keyring_disabled_cephx()) {
    lderr(cct) << __func__ << " NOTE: no keyring found; disabled cephx authentication" << dendl;
  }

  // 返回共享认证结果，超时本身不会在此拆除候选连接。
  return authenticate_err;
}

// 作废与旧认证版本关联的本地密钥和服务票据。
void MonClient::_wipe_secrets_and_tickets()
{
  // 要求当前线程持锁，避免续票与清除交错。
  ceph_assert(ceph_mutex_is_locked_by_me(monc_lock));
  ldout(cct, 5) << " wiping rotating secrets and invalidating tickets" << dendl;
  // 先清除用于验证入站凭据的轮换密钥。
  rotating_secrets->wipe();
  // 再使出站服务票据失效。
  auth->invalidate_all_tickets();
  // 若当前会话可用则立即发起刷新，否则留给后续维护。
  _check_auth_tickets();
}

int MonClient::call(
    std::string_view command,
    const cmdmap_t& cmdmap,
    const ceph::buffer::list &inbl,
    ceph::Formatter *f,
    std::ostream& errss,
    ceph::buffer::list& out)
{
  if (command == "rotate-key") {
    CryptoKey key;
    try {
      key.decode_base64(inbl.to_str());
    } catch (buffer::error& e) {
      errss << "error decoding key: " << e.what();
      return -EINVAL;
    }
    if (keyring) {
      ldout(cct, 1) << "rotate live key for " << entity_name << dendl;
      keyring->add(entity_name, key);
    } else {
      errss << "cephx not enabled; no key to rotate";
      return -EINVAL;
    }
  } else if (command == "wipe-rotating-secrets") {
    ldout(cct, 1) << __func__ << ": " << command << dendl;
    std::lock_guard l{monc_lock};
    _wipe_secrets_and_tickets();
  }
  return 0;
}

// 在分发锁下把旧协议认证回复送回对应的连接状态机。
void MonClient::handle_auth(MAuthReply *m)
{
  ceph_assert(ceph_mutex_is_locked(monc_lock));

  // 匿名连接只为定向命令服务，不能接管主会话。
  if (m->get_connection()->is_anon()) {
    // anon connection, used for mon tell commands
    // 在未完成命令中查找持有该连接的请求。
    for (auto& p : mon_commands) {
      // 仅匹配当前尝试使用的连接，旧尝试的回复不再生效。
      if (p.second->target_con == m->get_connection()) {
	auto& mc = p.second->target_session;
	// 该握手只申请监视器服务票据，后续命令由连接自行发送。
	int ret = mc->handle_auth(m, entity_name,
				  CEPH_ENTITY_TYPE_MON,
				  rotating_secrets.get());
	(void)ret; // we don't care
	break;
      }
    }
    // 无论是否找到命令都在这里释放匿名回复。
    m->put();
    return;
  }

  // 候选已清空时，普通回复用于主会话上的认证交互。
  if (!_hunting()) {
    // 认证器平时由客户端持有，临时交回连接解析此次回复。
    std::swap(active_con->get_auth(), auth);
    int ret = active_con->authenticate(m);
    // 响应数据消费完即可释放消息，再把认证器换回客户端。
    m->put();
    std::swap(auth, active_con->get_auth());
    // 对端改号时仅报告差异，此处不改客户端保存的编号。
    if (global_id != active_con->get_global_id()) {
      lderr(cct) << __func__ << " peer assigned me a different global_id: "
		 << active_con->get_global_id() << dendl;
    }
    // 仍需下一轮交互时延后通知，否则按最终结果收尾。
    if (ret != -EAGAIN) {
      _finish_auth(ret);
    }
    return;
  }

  // hunting
  // 分发入口已过滤候选之外的连接，此处取回对应握手状态。
  auto found = _find_pending_con(m->get_connection());
  ceph_assert(found != pending_cons.end());
  // 各候选独立处理应答，共用本地实体和服务票据需求。
  int auth_err = found->second.handle_auth(m, entity_name, want_keys,
					   rotating_secrets.get());
  // 连接处理完载荷后由本层释放消息。
  m->put();
  // 下一轮请求已发出，保留该候选等待后续回复。
  if (auth_err == -EAGAIN) {
    return;
  }
  // 本次失败只淘汰当前连接。
  if (auth_err) {
    pending_cons.erase(found);
    // 其他候选仍可能成功，暂不唤醒认证等待者。
    if (!pending_cons.empty()) {
      // keep trying with pending connections
      return;
    }
    // the last try just failed, give up.
  } else {
    auto& mc = found->second;
    // 只有已经建立会话的连接才能成为主连接。
    ceph_assert(mc.have_session());
    // 移走胜出的连接再清表，其他候选随析构断开。
    active_con.reset(new MonConnection(std::move(mc)));
    pending_cons.clear();
  }

  // 先处理选址结果和排队消息，再向认证等待者公布结果。
  _finish_hunting(auth_err);
  _finish_auth(auth_err);
}

// 保存认证结果，处理续票、重试和失败退出策略。
void MonClient::_finish_auth(int auth_err)
{
  ldout(cct,10) << __func__ << " " << auth_err << dendl;
  // 先记录原结果，重开会话时会重新标为进行中。
  authenticate_err = auth_err;
  // _resend_mon_commands() could _reopen_session() if the connected mon is not
  // the one the MonCommand is targeting.
  // 命令重发可能已切换目标，必须重新检查主连接。
  if (!auth_err && active_con) {
    ceph_assert(auth);
    // 主连接仍在时检查票据和轮换密钥是否需补取。
    _check_auth_tickets();
  // 暂时无法认证且没有主连接时重新发起选址。
  } else if (auth_err == -EAGAIN && !active_con) {
    ldout(cct,10) << __func__
                  << " auth returned EAGAIN, reopening the session to try again"
                  << dendl;
    _reopen_session();
  } else {
    // 其他情况按配置决定是否立即退出，未退出时保留原结果。
    [[maybe_unused]] int rc = handle_auth_failure(cct);
  }
  // 同时唤醒认证与密钥等待者，由各自条件决定能否返回。
  auth_cond.notify_all();
}

// ---------

// 读取当前通信器实际使用的本地地址。
entity_addrvec_t MonClient::get_myaddrs() const {
  return messenger->get_myaddrs();
}

// 接管消息引用，并在主连接稳定时决定消息去向。
void MonClient::send_mon_message(MessageRef m)
{
  // 与会话重建互斥，防止选好连接后又被清理。
  std::lock_guard l{monc_lock};
  _send_mon_message(std::move(m));
}

// 将消息移交给已选连接，或暂存到本轮会话等待队列。
void MonClient::_send_mon_message(MessageRef m)
{
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 主连接已选定时可直接向通信器提交。
  if (active_con) {
    auto cur_con = active_con->get_con();
    ldout(cct, 10) << "_send_mon_message to mon."
		   << monmap.get_name(cur_con->get_peer_addr())
		   << " at " << cur_con->get_peer_addr() << dendl;
    // 移交引用只表示进入发送路径，远端结果另由应答处理。
    cur_con->send_message2(std::move(m));
  } else {
    // 保留消息直到选址成功，重开或关闭会丢弃旧队列。
    waiting_for_session.push_back(std::move(m));
  }
}

// 重建主会话，分别处理可重放订阅、旧消息和一次性查询。
void MonClient::_reopen_session(int rank)
{
  // 调用者持锁覆盖整轮替换，认证回调不能中途选定旧连接。
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 停机后拒绝重新创建连接。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return;
  }
  ldout(cct, 10) << __func__ << " rank " << rank << dendl;

  // 放弃原主连接和未完成的候选，保留客户端持有的认证器。
  active_con.reset();
  pending_cons.clear();

  // 清除上一轮结果，让同步等待者继续等待。
  authenticate_err = 1;  // == in progress

  // 清空候选后才调整新一轮寻址退避。
  _start_hunting();

  // 调用方未指定序号时才采用配置中的固定目标。
  if (rank == -1) {
    rank = cct->_conf.get_val<int64_t>("mon_client_target_rank");
  }

  // 非负序号只连接指定成员，其他情况按优先级挑选候选。
  if (rank >= 0) {
    _add_conn(rank);
  } else {
    _add_conns();
  }

  // throw out old queued messages
  // 原队列中的消息属于旧会话，订阅稍后由记录重建。
  waiting_for_session.clear();

  // throw out version check requests
  // 每份旧版本查询都要明确通知调用者重新提交。
  while (!version_requests.empty()) {
    ldout(cct, 20) << __func__ << " canceling and discarding version request "
		   << version_requests.begin()->first << dendl;
    // 投递会话重置错误，两个零值不能当作真实版本。
    asio::post(service.get_executor(),
               asio::append(std::move(version_requests.begin()->second),
                            make_error_code(monc_errc::session_reset), 0, 0));
    // 移除旧句柄，之后的迟到回复不会再触发回调。
    version_requests.erase(version_requests.begin());
  }

  // 为本轮每条候选连接启动独立握手。
  for (auto& c : pending_cons) {
    // 传入当前监视器映射版本和客户端身份。
    c.second.start(monmap.get_epoch(), entity_name);
  }

  // 把已发送主题补回待发表，同名新要求优先。
  if (sub.reload()) {
    // 此时已有候选，订阅消息先进入本轮等待队列。
    _renew_subs();
  }
}

// 为一名监视器创建候选连接和专属认证状态。
void MonClient::_add_conn(unsigned rank)
{
  // 持锁完成建连与登记，避免握手回调先于候选入表。
  ceph_assert(ceph_mutex_is_locked_by_me(monc_lock));
  // 按当前映射把序号解析为对端地址向量。
  auto peer = monmap.get_addrs(rank);
  // 向通信器申请监视器连接，认证结果稍后返回。
  auto conn = messenger->connect_to_mon(peer);
  // 新候选沿用客户端编号并使用客户端锁保护握手。
  MonConnection mc(cct, conn, global_id, &auth_registry, monc_lock);
  // 已有认证器时为各候选复制独立状态。
  if (auth) {
    mc.get_auth().reset(auth->clone());
  }
  // 以地址向量登记，后续回调还会核对连接实例。
  pending_cons.insert(std::make_pair(peer, std::move(mc)));
  ldout(cct, 10) << "picked mon." << monmap.get_name(rank)
                 << " con " << conn
                 << " addr " << peer
                 << dendl;
}

// 在未尝试成员中优先选出数值最小的一组，再决定并行范围。
void MonClient::_add_conns()
{
  // collect the next batch of candidates who are listed right next to the ones
  // already tried
  // 每次依据当前已尝试集合重新构造候选批次。
  auto get_next_batch = [this]() -> std::vector<unsigned> {
    // 同一优先级允许多个序号，按数值升序排列。
    std::multimap<uint16_t, unsigned> ranks_by_priority;
    boost::copy(
      monmap.mon_info | boost::adaptors::filtered(
        [this](auto& info) {
          auto rank = monmap.get_rank(info.first);
          // 跳过本轮已联系过的成员。
          return tried.count(rank) == 0;
        }) | boost::adaptors::transformed(
          [this](auto& info) {
            auto rank = monmap.get_rank(info.first);
            // 保留优先级与序号的对应关系，供后面整组提取。
            return std::make_pair(info.second.priority, rank);
          }), std::inserter(ranks_by_priority, end(ranks_by_priority)));
    // 没有剩余成员时交给外层重置遍历进度。
    if (ranks_by_priority.empty()) {
      return {};
    }
    // only choose the monitors with lowest priority
    // 只取最小键的全部成员，权重不会跨优先级生效。
    auto cands = boost::make_iterator_range(
      ranks_by_priority.equal_range(ranks_by_priority.begin()->first));
    std::vector<unsigned> ranks;
    // 提取序号以便按权重打乱顺序。
    boost::range::copy(cands | boost::adaptors::map_values,
		       std::back_inserter(ranks));
    return ranks;
  };
  auto ranks = get_next_batch();
  // 所有成员都试过后重新允许选择整张表。
  if (ranks.empty()) {
    tried.clear();  // start over
    ranks = get_next_batch();
  }
  // 重置后仍为空说明没有可用的初始成员表。
  ceph_assert(!ranks.empty());
  // 单个候选无需随机排序。
  if (ranks.size() > 1) {
    std::vector<uint16_t> weights;
    // 按序号列表的相同顺序读取各成员权重。
    for (auto i : ranks) {
      auto rank_name = monmap.get_name(i);
      weights.push_back(monmap.get_weight(rank_name));
    }
    random_device_t rd;
    // 总权重为零时改用均匀随机排列。
    if (std::accumulate(begin(weights), end(weights), 0u) == 0) {
      std::shuffle(begin(ranks), end(ranks), std::mt19937{rd()});
    } else {
      // 有非零权重时使用加权随机顺序决定谁先进入本批。
      weighted_shuffle(begin(ranks), end(ranks), begin(weights), end(weights),
		       std::mt19937{rd()});
    }
  }
  ldout(cct, 10) << __func__ << " ranks=" << ranks << dendl;
  // 配置限制本批并行尝试数。
  unsigned n = cct->_conf->mon_client_hunt_parallel;
  // 零表示不限制，过大的上限也只能取当前这一组。
  if (n == 0 || n > ranks.size()) {
    n = ranks.size();
  }
  // 仅为排在前面的指定数量成员建立连接。
  for (unsigned i = 0; i < n; i++) {
    _add_conn(ranks[i]);
    // 只标记实际选中的序号，未入选者留到后续轮次。
    tried.insert(ranks[i]);
  }
}

// 根据重置连接的角色分别恢复定向命令或主会话。
bool MonClient::ms_handle_reset(Connection *con)
{
  // 持锁核对连接身份，避免重试与命令收尾同时改表。
  std::lock_guard lock(monc_lock);

  // 非监视器连接留给其他组件处理。
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_MON)
    return false;

  // 匿名连接的失败只影响使用它的定向请求。
  if (con->is_anon()) {
    auto p = mon_commands.begin();
    // 遍历仍在等待的命令，找到对应连接后即停止。
    while (p != mon_commands.end()) {
      auto cmd = p->second;
      // 重发可能删除当前项，先保存后继位置。
      ++p;
      // 只有仍指向这条连接的请求才需要重试。
      if (cmd->target_con == con) {
	_send_command(cmd); // may retry or fail
	break;
      }
    }
    return true;
  }

  // 正在选址时只区分候选和过期连接，由定时维护继续下一轮。
  if (_hunting()) {
    if (pending_cons.count(con->get_peer_addrs())) {
      ldout(cct, 10) << __func__ << " hunted mon " << con->get_peer_addrs()
		     << dendl;
    } else {
      ldout(cct, 10) << __func__ << " stray mon " << con->get_peer_addrs()
		     << dendl;
    }
    return true;
  } else {
    // 非选址期间仅主连接重置需要重建会话。
    if (active_con && con == active_con->get_con()) {
      ldout(cct, 10) << __func__ << " current mon " << con->get_peer_addrs()
		     << dendl;
      // 重开会话后返回假，允许其他分发器继续观察此次重置。
      _reopen_session();
      return false;
    } else {
      ldout(cct, 10) << "ms_handle_reset stray mon " << con->get_peer_addrs()
		     << dendl;
      // 旧连接的重置无需影响当前会话。
      return true;
    }
  }
}

// 判断是否已启动会话流程，避免重复发起选址。
bool MonClient::_opened() const
{
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 候选尚未认证完成时也允许把消息排入等待队列。
  return active_con || _hunting();
}

// 候选表非空表示仍在等待本轮握手结果。
bool MonClient::_hunting() const
{
  return !pending_cons.empty();
}

// 每轮重新选址前按历史状态调整下次等待时间。
void MonClient::_start_hunting()
{
  // 开始新一轮前旧的候选必须全部释放。
  ceph_assert(!_hunting());
  // adjust timeouts if necessary
  // 尚未结束过首轮选址时保持初始倍率。
  if (!had_a_connection)
    return;
  // 将现有倍数乘以配置的退避因子。
  reopen_interval_multiplier *= cct->_conf->mon_client_hunt_interval_backoff;
  // 连续重试时限制最大间隔倍数。
  if (reopen_interval_multiplier >
      cct->_conf->mon_client_hunt_interval_max_multiple) {
    reopen_interval_multiplier =
      cct->_conf->mon_client_hunt_interval_max_multiple;
  }
}

// 在候选全部清理后结束本轮选址，成功时恢复积压工作。
void MonClient::_finish_hunting(int auth_err)
{
  ldout(cct,10) << __func__ << " " << auth_err << dendl;
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // the pending conns have been cleaned.
  // 失败需淘汰最后一条候选，成功则应已移走胜者并清表。
  ceph_assert(!_hunting());
  if (active_con) {
    auto con = active_con->get_con();
    ldout(cct, 1) << "found mon."
		  << monmap.get_name(con->get_peer_addr())
		  << dendl;
  } else {
    ldout(cct, 1) << "no mon sessions established" << dendl;
  }

  // 即使本轮全部失败也记录已结束过选址。
  had_a_connection = true;
  // 结束一轮后将退避倍数下调一步。
  _un_backoff();

  // 仅成功选出会话才放行排队消息和未完成命令。
  if (!auth_err) {
    // 清除旧连接上的轮换密钥请求时间，允许新会话立即刷新。
    last_rotating_renew_sent = utime_t();
    // 按入队顺序取出等待消息，其中包括重新封装的订阅。
    while (!waiting_for_session.empty()) {
      // 此时已有主连接，消息会交给通信器。
      _send_mon_message(std::move(waiting_for_session.front()));
      // 移交引用后移除队首。
      waiting_for_session.pop_front();
    }
    // 按命令表恢复请求，旧版定向命令可能再次触发重连。
    _resend_mon_commands();
    // 尝试随恢复的会话刷新日志，若已重开则可能重新排队。
    send_log(true);
    // 只有重发后仍存在主连接才能接管其认证状态。
    if (active_con) {
      // 将胜出连接的认证器移到客户端，供续票和服务认证复用。
      auth = std::move(active_con->get_auth());
      // 旧编号非零且发生变化时记录重新分配情况。
      if (global_id && global_id != active_con->get_global_id()) {
	lderr(cct) << __func__ << " global_id changed from " << global_id
		   << " to " << active_con->get_global_id() << dendl;
      }
      // 保存本次分配的编号供后续重连使用。
      global_id = active_con->get_global_id();
    }
  }
}

// 定时器持客户端锁执行维护，检查会话、订阅和活性。
void MonClient::tick()
{
  ldout(cct, 10) << __func__ << dendl;

  // 停机时在创建重排守卫之前返回，避免再次安排回调。
  if (stopping) {
    ldout(cct, 1) << "skipping tick on shutdown" << dendl;
    return;
  }

  // 本轮保活和日志间隔共用当前时间。
  utime_t now = ceph_clock_now();

  // 其他提前返回也要根据最终连接状态安排下一轮。
  auto reschedule_tick = make_scope_guard([this] {
      schedule_tick();
    });

  // 先检查现有票据，再检查独立定向连接的重试期限。
  _check_auth_tickets();
  _check_tell_commands();
  
  // 到检查时仍有未决候选，就更换一批并重放订阅。
  if (_hunting()) {
    ldout(cct, 1) << "continuing hunt" << dendl;
    return _reopen_session();
  // 只有主连接存在时才进行续订和保活。
  } else if (active_con) {
    // just renew as needed
    auto cur_con = active_con->get_con();
    // 对端支持有状态订阅时跳过基于回执的周期续订。
    if (!cur_con->has_feature(CEPH_FEATURE_MON_STATEFUL_SUB)) {
      // 旧协议用单调时钟比较上次回执算出的阈值。
      const bool maybe_renew = sub.need_renew();
      ldout(cct, 10) << "renew subs? -- " << (maybe_renew ? "yes" : "no")
		     << dendl;
      // 到期只触发发送检查，没有待发项时仍会直接返回。
      if (maybe_renew) {
	_renew_subs();
      }
    }

    // 距上次发送超过配置秒数才发起新一轮保活。
    if (now > last_keepalive + cct->_conf->mon_client_ping_interval) {
      cur_con->send_keepalive();
      // 记录发送时刻，超时判断另看最近一次应答。
      last_keepalive = now;

      // 仅启用正超时且对端支持新版保活应答时检查失联。
      if (cct->_conf->mon_client_ping_timeout > 0 &&
	  cur_con->has_feature(CEPH_FEATURE_MSGR_KEEPALIVE2)) {
	// 以最后一次确认时间计算无响应秒数。
	utime_t lk = cur_con->get_last_keepalive_ack();
	utime_t interval = now - lk;
	// 超过阈值立即重开会话，跳过本轮余下维护。
	if (interval > cct->_conf->mon_client_ping_timeout) {
	  ldout(cct, 1) << "no keepalive since " << lk << " (" << interval
			<< " seconds), reconnecting" << dendl;
	  return _reopen_session();
	}
      }

      // 此次保活检查未触发重连，逐步缩短将来的重连间隔。
      _un_backoff();
    }

    // 日志按独立间隔取下一批，避免每次维护都尝试发送。
    if (now > last_send_log + cct->_conf->mon_client_log_interval) {
      send_log();
      // 记录此次周期检查时间，即便没有日志可发。
      last_send_log = now;
    }
  }
}

// 逐步撤销寻址退避，保持配置规定的最小倍率。
void MonClient::_un_backoff()
{
  // un-backoff our reconnect interval
  // 将当前倍数除以退避因子后取下限。
  reopen_interval_multiplier = std::max(
    cct->_conf.get_val<double>("mon_client_hunt_interval_min_multiple"),
    reopen_interval_multiplier /
    cct->_conf.get_val<double>("mon_client_hunt_interval_backoff"));
  ldout(cct, 20) << __func__ << " reopen_interval_multipler now "
		 << reopen_interval_multiplier << dendl;
}

// 根据当前是否已有主会话选择下一次维护延迟。
void MonClient::schedule_tick()
{
  // 定时器接管回调，触发时在客户端锁下执行维护。
  auto do_tick = make_lambda_context([this](int) { tick(); });
  // 没有主连接时用寻址间隔乘当前退避倍数。
  if (!is_connected()) {
    // start another round of hunting
    const auto hunt_interval = (cct->_conf->mon_client_hunt_interval *
				reopen_interval_multiplier);
    // 按计算出的秒数安排下一次检查。
    timer.add_event_after(hunt_interval, do_tick);
  } else {
    // keep in touch
    // 已连接时取保活与日志间隔中较小的秒数。
    timer.add_event_after(std::min(cct->_conf->mon_client_ping_interval,
				   cct->_conf->mon_client_log_interval),
			  do_tick);
  }
}

// ---------

// 将当前待发主题打包成一条订阅消息并更新本地记录。
void MonClient::_renew_subs()
{
  // 锁覆盖快照、排队和记账，防止期间新增的要求被一并清掉。
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 只看待发表，旧协议计时到期也不会自动装回已发项。
  if (!sub.have_new()) {
    ldout(cct, 10) << __func__ << " - empty" << dendl;
    return;
  }

  ldout(cct, 10) << __func__ << dendl;
  // 尚未选址时由重开路径装载全部订阅并回到此处。
  if (!_opened())
    _reopen_session();
  else {
    // 一批主题共享一条消息，各自保留起点和标志。
    auto m = ceph::make_message<MMonSubscribe>();
    // 复制各主题的请求快照，监视器按主题检查已有版本和后续更新。
    m->what = sub.get_subs();
    // 附上短主机名供监视器关联远端会话。
    m->hostname = ceph_get_short_hostname();
    // 只有候选时先排队，主会话选定后才交给连接。
    _send_mon_message(std::move(m));
    // 排队即记为已发，既不等待回执，也不表示映射已到达。
    sub.renewed();
  }
}

// 使用旧协议回执更新续订时间，不完成版本查询。
void MonClient::handle_subscribe_ack(MMonSubscribeAck *m)
{
  // 对端提供的间隔以秒计，由订阅表折半计算。
  sub.acked(m->interval);
  // 计时信息已复制，可以释放回执。
  m->put();
}

// 在已认证会话上按需发起票据和轮换密钥更新。
int MonClient::_check_auth_tickets()
{
  ldout(cct, 10) << __func__ << dendl;
  // 续票与认证器移交、关闭共用客户端锁。
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 必须同时具备发送连接和已接管的认证器。
  if (active_con && auth) {
    // 由具体协议判断所需服务票据是否需要刷新。
    if (auth->need_tickets()) {
      ldout(cct, 10) << __func__ << " getting new tickets!" << dendl;
      // 创建独立认证消息并沿用当前协议号。
      auto m = ceph::make_message<MAuth>();
      m->protocol = auth->get_protocol();
      // 先准备本轮协议状态，再将请求写入认证载荷。
      auth->prepare_build_request();
      auth->build_request(m->auth_payload);
      // 交给会话发送，更新结果由后续认证回复带回。
      _send_mon_message(m);
    }

    // 服务票据仍有效时也要单独检查轮换密钥。
    _check_auth_rotating();
  }
  return 0;
}

// 判断本实体是否需要向监视器请求新的轮换密钥。
int MonClient::_check_auth_rotating()
{
  // 持锁检查密钥状态和上次发送时间，避免并发重复刷新。
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  // 没有轮换密钥环或实体无需此类密钥时直接完成检查。
  if (!rotating_secrets ||
      !auth_principal_needs_rotating_keys(entity_name)) {
    ldout(cct, 20) << "_check_auth_rotating not needed by " << entity_name << dendl;
    return 0;
  }

  // 会话或认证器尚未就绪时留待后续维护再试。
  if (!active_con || !auth) {
    ldout(cct, 10) << "_check_auth_rotating waiting for auth session" << dendl;
    return 0;
  }

  // 服务票据有效期按秒参与两个时间界限的计算。
  double auth_service_ticket_ttl = cct->_conf.get_val<double>("auth_service_ticket_ttl");

  utime_t now = ceph_clock_now();
  utime_t cutoff = now;
  // 检查点向过去偏移有效期的四分之一，最多偏移三十秒。
  cutoff -= std::min(30.0, auth_service_ticket_ttl / 4.0);
  utime_t issued_at_lower_bound = now;
  // 以一个完整有效期前的时刻检查异常过早的过期时间。
  issued_at_lower_bound -= auth_service_ticket_ttl;
  // 密钥数量足够且当前密钥的过期时间晚于检查点时，无需刷新。
  if (!rotating_secrets->need_new_secrets(cutoff)) {
    ldout(cct, 10) << "_check_auth_rotating have uptodate secrets (they expire after " << cutoff << ")" << dendl;
    rotating_secrets->dump_rotating();
    return 0;
  }

  ldout(cct, 10) << "_check_auth_rotating renewing rotating keys (they expired before " << cutoff << ")" << dendl;
  // 密钥数量足够但当前密钥在一个有效期前就已过期时，提示可能存在时钟偏差。
  if (!rotating_secrets->need_new_secrets() &&
      rotating_secrets->need_new_secrets(issued_at_lower_bound)) {
    // the key has expired before it has been issued?
    lderr(cct) << __func__ << " possible clock skew, rotating keys expired way too early"
               << " (before " << issued_at_lower_bound << ")" << dendl;
  }
  // 时间向前且距上次发送不足一秒时跳过本次请求。
  if ((now > last_rotating_renew_sent) &&
      double(now - last_rotating_renew_sent) < 1) {
    ldout(cct, 10) << __func__ << " called too often (last: "
                   << last_rotating_renew_sent << "), skipping refresh" << dendl;
    return 0;
  }
  // 使用当前认证协议构造轮换请求。
  auto m = ceph::make_message<MAuth>();
  m->protocol = auth->get_protocol();
  // 只有协议实际生成请求时才更新限频时间并发送。
  if (auth->build_rotating_request(m->auth_payload)) {
    last_rotating_renew_sent = now;
    _send_mon_message(std::move(m));
  }
  // 返回零只表示检查结束，密钥是否可用由等待路径复核。
  return 0;
}

// 等待本地密钥环满足本次调用固定的有效期要求。
int MonClient::wait_auth_rotating(double timeout)
{
  // 等待期间释放客户端锁，让认证回复有机会更新密钥。
  std::unique_lock l(monc_lock);

  // Must be initialized
  // 进入等待前必须已经取得认证器。
  ceph_assert(auth != nullptr);

  // 无认证协议无需等待轮换密钥。
  if (auth->get_protocol() == CEPH_AUTH_NONE)
    return 0;
  
  // 未配置密钥环时也没有等待对象。
  if (!rotating_secrets)
    return 0;

  double auth_service_ticket_ttl = cct->_conf.get_val<double>("auth_service_ticket_ttl");

  ldout(cct, 10) << __func__ << " waiting for " << timeout << dendl;
  utime_t cutoff = ceph_clock_now();
  // 与主动刷新采用同一宽限值，唤醒后不重新移动检查点。
  cutoff -= std::min(30.0, auth_service_ticket_ttl / 4.0);
  // 按传入秒数限时等待，其他认证通知也会触发条件复查。
  if (auth_cond.wait_for(l, ceph::make_timespan(timeout), [this, cutoff] {
    // 实体无需轮换或密钥已满足检查点均可结束等待。
    return (!auth_principal_needs_rotating_keys(entity_name) ||
	    !rotating_secrets->need_new_secrets(cutoff));
  })) {
    ldout(cct, 10) << __func__ << " done" << dendl;
    return 0;
  } else {
    ldout(cct, 0) << __func__ << " timed out after " << timeout << dendl;
    // 到期仍不满足条件时报告超时，不撤回已发送的更新请求。
    return -ETIMEDOUT;
  }
}

// ---------

// 将事务号与完成处理器绑定，按配置为整条命令设置期限。
MonClient::MonCommand::MonCommand(MonClient& monc, uint64_t t, CommandCompletion&& onfinish)
  : tid(t), onfinish(std::move(onfinish)) {
  // 读取以秒为单位的操作超时，重发不会重新构造定时器。
  auto timeout =
      monc.cct->_conf.get_val<std::chrono::seconds>("rados_mon_op_timeout");
  // 非正超时不安装自动取消任务。
  if (timeout.count() > 0) {
    // 在外部事件循环上安排一次相对时间等待。
    cancel_timer.emplace(monc.service, timeout);
    cancel_timer->async_wait(
      [this, &monc](boost::system::error_code ec) {
        // 等待被取消或发生其他错误时不再执行超时收尾。
        if (ec)
          return;
        // 正常到期后持客户端锁，与应答路径串行操作命令表。
        std::scoped_lock l(monc.monc_lock);
        // 到期处理器通过捕获的命令对象读取事务号，再调用统一取消路径。
        monc._cancel_mon_command(tid);
      });
  }
}

// 默认析构同时释放输入和可选定时器。
MonClient::MonCommand::~MonCommand() = default;

// 按定向要求和集群最低版本选择发送方式，失败时可直接完成请求。
void MonClient::_send_command(MonCommand *r)
{
  // 普通命令跳过定向重试计数及目标检查。
  if (r->is_tell()) {
    // 每次进入定向发送都先计数，包括首次尝试。
    ++r->send_attempts;
    // 超过上限后以监视器不可用结束，调用者不能再访问该请求。
    if (r->send_attempts > cct->_conf->mon_client_directed_command_retry) {
      _finish_command(r, make_error_code(monc_errc::mon_unavailable),
		      "mon unavailable", {});
      return;
    }
    // tell-style command
    // 从 Octopus 起可在独立匿名连接上发送定向命令。
    if (monmap.min_mon_release >= ceph_release_t::octopus) {
      // 再次尝试前先断开旧目标连接。
      if (r->target_con) {
	r->target_con->mark_down();
      }
      // 非负序号优先按当前映射解析。
      if (r->target_rank >= 0) {
	// 序号已越界时立即报告目标序号不存在。
	if (r->target_rank >= (int)monmap.size()) {
	  ldout(cct, 10) << " target " << r->target_rank
			 << " >= max mon " << monmap.size() << dendl;
	  _finish_command(r, make_error_code(monc_errc::rank_dne),
			  "mon rank dne"sv, {});
	  return;
	}
	// 以匿名方式连接指定成员，避免改变主会话的订阅。
	r->target_con = messenger->connect_to_mon(
	  monmap.get_addrs(r->target_rank), true /* anon */);
      } else {
	// 按名称定向时也要在每次发送前检查成员是否仍存在。
	if (!monmap.contains(r->target_name)) {
	  ldout(cct, 10) << " target " << r->target_name
			 << " not present in monmap" << dendl;
	  _finish_command(r, make_error_code(monc_errc::mon_dne),
			  "mon dne"sv, {});
	  return;
	}
	// 通过当前名称对应的地址建立专属连接。
	r->target_con = messenger->connect_to_mon(
	  monmap.get_addrs(r->target_name), true /* anon */);
      }

      // 匿名会话以零编号独立启动认证，仍受客户端锁保护。
      r->target_session.reset(new MonConnection(cct, r->target_con, 0,
						&auth_registry, monc_lock));
      // 启动目标握手，完成回调会查找本命令保存的连接。
      r->target_session->start(monmap.get_epoch(), entity_name);
      // 记录这次尝试的开始时间，供周期重试检查。
      r->last_send_attempt = ceph_clock_now();

      // 构造携带集群标识和原事务号的通用命令。
      MCommand *m = new MCommand(monmap.fsid);
      m->set_tid(r->tid);
      // 从请求保留的副本填充参数和输入，方便再次尝试。
      m->cmd = r->cmd;
      m->set_data(r->inbl);
      // 暂存到专属会话，由认证回复路径移交给连接。
      r->target_session->queue_command(m);
      return;
    }

    // ugly legacy handling of pre-octopus mons
    entity_addr_t peer;
    // 旧版监视器只能借助主连接定向，先查当前对端。
    if (active_con) {
      peer = active_con->get_con()->get_peer_addr();
    }

    // 指定序号与主连接不匹配时需要先切换会话。
    if (r->target_rank >= 0 &&
	r->target_rank != monmap.get_rank(peer)) {
      ldout(cct, 10) << __func__ << " " << r->tid << " " << r->cmd
		     << " wants rank " << r->target_rank
		     << ", reopening session"
		     << dendl;
      // 重开前验证序号，避免访问已移除的成员。
      if (r->target_rank >= (int)monmap.size()) {
	ldout(cct, 10) << " target " << r->target_rank
		       << " >= max mon " << monmap.size() << dendl;
	_finish_command(r, make_error_code(monc_errc::rank_dne),
			"mon rank dne"sv, {});
	return;
      }
      // 命令留在表中，目标会话建立后由重发路径继续。
      _reopen_session(r->target_rank);
      return;
    }
    // 按名称指定且当前对端不同也要切换主连接。
    if (r->target_name.length() &&
	r->target_name != monmap.get_name(peer)) {
      ldout(cct, 10) << __func__ << " " << r->tid << " " << r->cmd
		     << " wants mon " << r->target_name
		     << ", reopening session"
		     << dendl;
      // 目标名称已消失时以名称不存在完成请求。
      if (!monmap.contains(r->target_name)) {
	ldout(cct, 10) << " target " << r->target_name
		       << " not present in monmap" << dendl;
	_finish_command(r, make_error_code(monc_errc::mon_dne),
			"mon dne"sv, {});
	return;
      }
      // 用当前映射将名称转换为重开所需序号。
      _reopen_session(monmap.get_rank(r->target_name));
      return;
    }
    // fall-thru to send 'normal' CLI command
  }

  // normal CLI command
  // 保存实际发送目标，尚无主连接时留空以便后续重发判断。
  r->sent_name = active_con ? monmap.get_name(active_con->get_con()->get_peer_addr()) : "";
  ldout(cct, 10) << __func__ << " " << r->tid << " " << r->cmd << dendl;
  // 普通命令和已对准目标的旧版定向命令共用监视器命令格式。
  auto m = ceph::make_message<MMonCommand>(monmap.fsid);
  // 沿用原事务号并复制输入，重试时仍可匹配同一条记录。
  m->set_tid(r->tid);
  m->cmd = r->cmd;
  m->set_data(r->inbl);
  // 无主连接时进入会话等待队列，命令表仍持有完成处理器。
  _send_mon_message(std::move(m));
  return;
}

// 周期扫描独立定向请求，重试超过寻址间隔的尝试。
void MonClient::_check_tell_commands()
{
  // resend any requests
  auto now = ceph_clock_now();
  auto p = mon_commands.begin();
  // 逐条检查仍在表内的命令。
  while (p != mon_commands.end()) {
    auto cmd = p->second;
    // 重发可能直接删除当前项，先前移迭代器。
    ++p;
    // 只重试已有非零尝试时间且等待超过配置秒数的定向请求。
    if (cmd->is_tell() &&
	cmd->last_send_attempt != utime_t() &&
	now - cmd->last_send_attempt > cct->_conf->mon_client_hunt_interval) {
      ldout(cct,5) << __func__ << " timeout tell command " << cmd->tid << dendl;
      // 重试沿用计数上限，耗尽时由发送函数收尾。
      _send_command(cmd); // might remove cmd from mon_commands
    }
  }
}

// 主连接选定后按请求记录恢复仍依赖主会话的命令。
void MonClient::_resend_mon_commands()
{
  // resend any requests
  auto p = mon_commands.begin();
  // 遍历未完成事务，重发期间当前项可能被移除。
  while (p != mon_commands.end()) {
    auto cmd = p->second;
    // 在可能触发删除的调用前保存后继位置。
    ++p;
    // 使用专属匿名连接的命令由自身的重试周期负责。
    if (cmd->is_tell() && monmap.min_mon_release >= ceph_release_t::octopus) {
      // starting with octopus, tell commands use their own connetion and need no
      // special resend when we finish hunting.
    } else {
      // 禁止重发时另选目标的配置要求优先找回原监视器。
      if (!cct->_conf->mon_client_hunt_on_resend) {
        // Ensure the target name of the resend mon command matches the rank
        // of the current active connection.
        ldout(cct, 20) << __func__ << " " << cmd->tid << " " << cmd->cmd
                       << " last sent_name " << cmd->sent_name << dendl;
        // 上次目标已不在当前映射时沿用本轮选出的成员。
        if (!monmap.contains(cmd->sent_name)) {
          ldout(cct, 20) << __func__ << " " << cmd->tid << " " << cmd->cmd
                        << " sent_name " << cmd->sent_name << " not in monmap using mon:" <<
                        monmap.get_name(active_con->get_con()->get_peer_addr()) << dendl;
        // 原成员仍在且与当前主连接不同，才按原名称重新选址。
        } else if (active_con && cmd->sent_name.length() &&
                   cmd->sent_name != monmap.get_name(active_con->get_con()->get_peer_addr()) &&
                   monmap.contains(cmd->sent_name)) {
          ldout(cct, 20) << __func__ << " " << cmd->tid << " " << cmd->cmd
                         << " wants mon " << cmd->sent_name
                         << " current connection is " << monmap.get_name(active_con->get_con()->get_peer_addr())
                         << ", reopening session" << dendl;
          // 重开会清空主连接，随后发送可能转入等待队列。
          _reopen_session(monmap.get_rank(cmd->sent_name));
        }
      }
      // 再次按命令类型决定直接发送、排队或以错误结束。
      _send_command(cmd); // might remove cmd from mon_commands
    }
  }
}

// 匹配监视器命令回执并把状态、文本和数据移交给调用者。
void MonClient::handle_mon_command_ack(MMonCommandAck *ack)
{
  MonCommand *r = NULL;
  uint64_t tid = ack->get_tid();

  // 旧回执未提供事务号时假定它对应表中最小的未完成编号。
  if (tid == 0 && !mon_commands.empty()) {
    r = mon_commands.begin()->second;
    ldout(cct, 10) << __func__ << " has tid 0, assuming it is " << r->tid << dendl;
  } else {
    // 带编号的回复只能完成对应事务。
    auto p = mon_commands.find(tid);
    // 请求可能已超时或被取消，释放迟到回执后结束。
    if (p == mon_commands.end()) {
      ldout(cct, 10) << __func__ << " " << ack->get_tid() << " not found" << dendl;
      ack->put();
      return;
    }
    r = p->second;
  }

  ldout(cct, 10) << __func__ << " " << r->tid << " " << r->cmd << dendl;
  // 将监视器负返回值取反包装为错误码，非负值视为成功。
  auto ec = ack->r < 0 ? bs::error_code(-ack->r, mon_category())
    : bs::error_code();
  // 移交数据并复制结果文本，随后即可释放原回执。
  _finish_command(r, ec, ack->rs,
		  std::move(ack->get_data()));
  ack->put();
}

// 处理专属匿名连接返回的通用命令结果。
void MonClient::handle_command_reply(MCommandReply *reply)
{
  MonCommand *r = NULL;
  uint64_t tid = reply->get_tid();

  // 零编号回复也按最小在途编号兼容匹配。
  if (tid == 0 && !mon_commands.empty()) {
    r = mon_commands.begin()->second;
    ldout(cct, 10) << __func__ << " has tid 0, assuming it is " << r->tid
		   << dendl;
  } else {
    // 正常按原事务号查找，重试不会更换编号。
    auto p = mon_commands.find(tid);
    // 未命中时只释放回复，避免重复通知调用者。
    if (p == mon_commands.end()) {
      ldout(cct, 10) << __func__ << " " << reply->get_tid() << " not found"
		     << dendl;
      reply->put();
      return;
    }
    r = p->second;
  }

  ldout(cct, 10) << __func__ << " " << r->tid << " " << r->cmd << dendl;
  // 将远端错误归入监视器错误类别，区别于本地取消。
  auto ec = reply->r < 0 ? bs::error_code(-reply->r, mon_category())
    : bs::error_code();
  // 将结果交给统一收尾，由它断开匿名连接。
  _finish_command(r, ec, reply->rs, std::move(reply->get_data()));
  reply->put();
}

// 把异步命令结果适配为旧式输出参数和完成回调。
class MonClient::ContextVerter {
  // 借用可选的文本输出位置，调用方需保持其有效。
  std::string* outs;
  // 可选的二进制输出位置，完成时移入结果。
  ceph::bufferlist* outbl;
  // 输出写完后才触发的旧式完成通知，可为空。
  Context* onfinish;

public:
  // 保存调用方指定的位置，构造时尚无结果可写。
  ContextVerter(std::string* outs, ceph::bufferlist* outbl, Context* onfinish)
    : outs(outs), outbl(outbl), onfinish(onfinish) {}
  // 适配器副本只保留外部地址，析构不触发完成通知。
  ~ContextVerter() = default;
  ContextVerter(const ContextVerter&) = default;
  ContextVerter& operator =(const ContextVerter&) = default;
  ContextVerter(ContextVerter&&) = default;
  ContextVerter& operator =(ContextVerter&&) = default;

  // 在完成处理器执行时先交付输出，再报告状态。
  void operator()(boost::system::error_code e,
		  std::string s,
		  ceph::bufferlist bl) {
    // 调用者要求文本时才转移字符串。
    if (outs)
      *outs = std::move(s);
    // 二进制结果可独立于文本接收。
    if (outbl)
      *outbl = std::move(bl);
    // 有通知对象时把错误码转成旧接口使用的整数结果。
    if (onfinish)
      onfinish->complete(ceph::from_error_code(e));
  }
};

// 将无目标的旧接口调用转交给异步命令入口。
void MonClient::start_mon_command(std::vector<std::string>&& cmd, bufferlist&& inbl,
				  bufferlist *outbl, std::string *outs,
				  Context *onfinish)
{
  // 移交命令输入，输出指针留待适配器完成时填写。
  start_mon_command(std::move(cmd), std::move(inbl),
		    ContextVerter(outs, outbl, onfinish));
}

// 保留调用者指定的监视器序号并适配完成通知。
void MonClient::start_mon_command(int mon_rank, std::vector<std::string>&& cmd,
				  bufferlist&& inbl, bufferlist *outbl, std::string *outs,
				  Context *onfinish)
{
  // 由序号重载统一负责建表和管理超时。
  start_mon_command(mon_rank, std::move(cmd), std::move(inbl),
		    ContextVerter(outs, outbl, onfinish));
}

// 将名称定向的旧接口接入相同的异步完成机制。
void MonClient::start_mon_command(std::string&& mon_name,  ///< mon name, with mon. prefix
				  std::vector<std::string>&& cmd, bufferlist&& inbl,
				  bufferlist *outbl, std::string *outs,
				  Context *onfinish)
{
  // 交给名称重载判断字符串是否代表序号。
  start_mon_command(std::move(mon_name), std::move(cmd), std::move(inbl),
		    ContextVerter(outs, outbl, onfinish));
}

// 按事务号取消一条仍在等待的本地命令。
int MonClient::_cancel_mon_command(uint64_t tid)
{
  // 与应答路径共用同一把锁，查找和移除之间不能插入另一轮完成。
  ceph_assert(ceph_mutex_is_locked(monc_lock));

  // 只取消仍在命令表中的请求。
  auto it = mon_commands.find(tid);
  // 已完成的事务返回不存在，不再投递第二份结果。
  if (it == mon_commands.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne" << dendl;
    return -ENOENT;
  }

  ldout(cct, 10) << __func__ << " tid " << tid << dendl;

  MonCommand *cmd = it->second;
  // 定时到期和停机清理都沿此路径向调用者报告超时。
  _finish_command(cmd, make_error_code(monc_errc::timed_out),
		  "timed out"sv, {});
  return 0;
}

// 把结果交给事件循环并回收请求及其专属连接。
void MonClient::_finish_command(MonCommand *r, bs::error_code ret,
				std::string_view rs, ceph::buffer::list&& bl)
{
  ldout(cct, 10) << __func__ << " " << r->tid << " = " << ret << " " << rs
		 << dendl;
  // 移走处理器和数据并复制文本，使异步完成不再依赖请求对象。
  asio::post(service.get_executor(),
	     asio::append(std::move(r->onfinish), ret, std::string(rs),
			  std::move(bl)));
  // 仅断开该命令专用的匿名连接，保留共享主会话。
  if (r->target_con) {
    r->target_con->mark_down();
  }
  // 先清除事务索引，再销毁请求及其可选定时器。
  mon_commands.erase(r->tid);
  delete r;
}

// ---------

// 按句柄交付版本范围，查询完成不会推进订阅起点。
void MonClient::handle_get_version_reply(MMonGetVersionReply* m)
{
  // 在重连和关闭清表所用的锁下取走处理器。
  ceph_assert(ceph_mutex_is_locked(monc_lock));
  auto iter = version_requests.find(m->handle);
  // 旧会话或重复应答找不到处理器时不再通知。
  if (iter == version_requests.end()) {
    ldout(cct, 0) << __func__ << " version request with handle " << m->handle
		  << " not found" << dendl;
  } else {
    // 将一次性处理器从表项中移出。
    auto req = std::move(iter->second);
    ldout(cct, 10) << __func__ << " finishing " << iter->first << " version "
		   << m->version << dendl;
    // 投递前删除句柄，其他完成路径不能再认领这次查询。
    version_requests.erase(iter);
    // 按最新版本、最早版本的顺序异步交付结果。
    asio::post(service.get_executor(),
	       asio::append(std::move(req), bs::error_code(),
			    m->version, m->oldest_version));
  }
  // 命中与否都释放分发入口交来的消息引用。
  m->put();
}

// 为出站连接构造新版认证首包，监视器与其他服务使用不同凭据。
int MonClient::get_auth_request(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint32_t *auth_method,
  std::vector<uint32_t> *preferred_modes,
  ceph::buffer::list *bl)
{
  // 在连接所属的命令或候选被替换前完成查找和请求构造。
  std::lock_guard l(monc_lock);
  ldout(cct,10) << __func__ << " con " << con << " auth_method " << *auth_method
		<< dendl;

  // 关闭后不再读取认证状态，要求通信器取消握手。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return -ECANCELED;
  }

  // connection to mon?
  // 连接监视器时使用独立握手，不应已有服务凭据。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    ceph_assert(!auth_meta->authorizer);
    // 匿名连接先按定向命令保存的目标连接查找。
    if (con->is_anon()) {
      for (auto& i : mon_commands) {
	// 命中后使用该命令独有的会话生成认证请求。
	if (i.second->target_con == con) {
	  return i.second->target_session->get_auth_request(
	    auth_method, preferred_modes, bl,
	    entity_name, want_keys, rotating_secrets.get());
	}
      }
    }
    // 普通连接逐条匹配本轮候选。
    for (auto& i : pending_cons) {
      if (i.second.is_con(con)) {
	// 将身份、票据需求和密钥环交给匹配的连接状态机。
	return i.second.get_auth_request(
	  auth_method, preferred_modes, bl,
	  entity_name, want_keys, rotating_secrets.get());
      }
    }
    // 已被淘汰的连接不能再发起本轮认证。
    return -ENOENT;
  }

  // generate authorizer
  // 向其他服务出示凭据前必须已取得主会话认证器。
  if (!auth) {
    lderr(cct) << __func__ << " but no auth handler is set up" << dendl;
    return -EACCES;
  }
  // 按对端服务类型构造凭据，所有权交给该连接的元数据。
  auth_meta->authorizer.reset(auth->build_authorizer(con->get_peer_type()));
  // 无法生成凭据时拒绝此次连接。
  if (!auth_meta->authorizer) {
    lderr(cct) << __func__ << " failed to build_authorizer for type "
	       << ceph_entity_type_name(con->get_peer_type()) << dendl;
    return -EACCES;
  }
  // 使用凭据实际采用的协议查询适用的传输模式。
  auth_meta->auth_method = auth_meta->authorizer->protocol;
  auth_registry.get_supported_modes(con->get_peer_type(),
				    auth_meta->auth_method,
				    preferred_modes);
  // 将凭据载荷交给通信器作为首包。
  *bl = auth_meta->authorizer->bl;
  return 0;
}

// 处理新版握手中间应答或其他服务发来的凭据挑战。
int MonClient::handle_auth_reply_more(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  const ceph::buffer::list& bl,
  ceph::buffer::list *reply)
{
  // 锁住连接归属和协议状态，避免重试替换正在使用的会话。
  std::lock_guard l(monc_lock);

  // 停机后不再生成下一轮认证数据。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return -ECANCELED;
  }

  // 监视器应答必须回到发起该轮握手的连接。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    // 匿名连接从在途命令中查找专属握手。
    if (con->is_anon()) {
      for (auto& i : mon_commands) {
	if (i.second->target_con == con) {
	  // 只更新此目标会话的认证状态和回复缓冲区。
	  return i.second->target_session->handle_auth_reply_more(
	    auth_meta, bl, reply);
	}
      }
    }
    // 未被匿名命令接管时继续查候选连接。
    for (auto& i : pending_cons) {
      if (i.second.is_con(con)) {
	// 让原候选处理协议载荷并生成下一轮响应。
	return i.second.handle_auth_reply_more(auth_meta, bl, reply);
      }
    }
    // 找不到对应连接时丢弃过期握手。
    return -ENOENT;
  }

  // authorizer challenges
  // 服务挑战要求本地认证器和该连接的凭据都仍可用。
  if (!auth || !auth_meta->authorizer) {
    lderr(cct) << __func__ << " no authorizer?" << dendl;
    return -1;
  }
  // 把挑战并入已有凭据，再交回更新后的载荷。
  auth_meta->authorizer->add_challenge(cct, bl);
  *reply = auth_meta->authorizer->bl;
  return 0;
}

// 处理新版最终认证应答，选定主连接或校验其他服务的回复。
int MonClient::handle_auth_done(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint64_t global_id,
  uint32_t con_mode,
  const ceph::buffer::list& bl,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  // 持锁决定胜出的候选，避免多个成功回调同时接管主连接。
  std::lock_guard l(monc_lock);

  // 已停机的实例拒绝迟到的握手完成通知。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return -ECANCELED;
  }

  // 监视器握手由各自的连接状态机解析。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    // 匿名命令的认证完成不参与主会话选举。
    if (con->is_anon()) {
      for (auto& i : mon_commands) {
	if (i.second->target_con == con) {
	  // 把分配的编号和最终载荷交给独立目标会话。
	  return i.second->target_session->handle_auth_done(
	    auth_meta, global_id, bl,
	    session_key, connection_secret);
	}
      }
    }
    // 逐条比对当前候选，只有命中的实例能推进本轮选址。
    for (auto& i : pending_cons) {
      if (i.second.is_con(con)) {
	// 先解析最终应答，再按协议返回值决定是否采用该连接。
	int r = i.second.handle_auth_done(
	  auth_meta, global_id, bl,
	  session_key, connection_secret);
	// 非零结果淘汰本候选。
	if (r) {
	  pending_cons.erase(i.first);
	  // 其他候选尚未结束时只向当前通信器回调返回错误。
	  if (!pending_cons.empty()) {
	    return r;
	  }
	} else {
	  // 将成功连接移出候选表后再销毁剩余候选。
	  active_con.reset(new MonConnection(std::move(i.second)));
	  pending_cons.clear();
	  // 胜出的连接必须已进入会话状态。
	  ceph_assert(active_con->have_session());
	}

	// 选址结束可先发送已排队订阅，通知认证等待者还要检查结果和映射版本。
	_finish_hunting(r);
	// 失败或已有非零映射时立即收尾，否则由首次收图路径继续。
	if (r || monmap.get_epoch() > 0) {
	  _finish_auth(r);
	}
	return r;
      }
    }
    // 已过期的连接无法再次完成本轮选址。
    return -ENOENT;
  } else {
    // verify authorizer reply
    // 对其他服务的应答使用原出站凭据进行验证。
    auto p = bl.begin();
    // 验证失败时不接受对端返回的会话信息。
    if (!auth_meta->authorizer->verify_reply(p, &auth_meta->connection_secret)) {
      ldout(cct, 0) << __func__ << " failed verifying authorizer reply"
		    << dendl;
      return -EACCES;
    }
    // 校验通过后把会话密钥保存在连接元数据中。
    auth_meta->session_key = auth_meta->authorizer->session_key;
    return 0;
  }
}

// 处理对端拒绝认证方法的通知，决定换方法还是结束本轮尝试。
int MonClient::handle_auth_bad_method(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint32_t old_auth_method,
  int result,
  const std::vector<uint32_t>& allowed_methods,
  const std::vector<uint32_t>& allowed_modes)
{
  // 在命令和候选表稳定时修改对应连接的协议选择。
  std::lock_guard l(monc_lock);

  // 关闭后不再为连接选择替代方法。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return -ECANCELED;
  }

  // 保留对端允许的方法，供连接后续协商使用。
  auth_meta->allowed_methods = allowed_methods;

  // 仅监视器连接在此尝试其他握手方法。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    // 匿名连接的协商失败只影响与它绑定的定向命令。
    if (con->is_anon()) {
      for (auto& i : mon_commands) {
	if (i.second->target_con == con) {
	  // 由专属连接按本地偏好选择下一个共同方法。
	  int r = i.second->target_session->handle_auth_bad_method(
	    old_auth_method,
	    result,
	    allowed_methods,
	    allowed_modes);
	  // 已无替代方法时将认证错误交给命令完成处理器。
	  if (r < 0) {
	    auto ec = bs::error_code(-r, mon_category());
	    _finish_command(i.second, ec, "auth failed"sv, {});
	  }
	  // 直接返回，失败收尾可能已删除当前命令。
	  return r;
	}
      }
    }
    // 普通监视器连接只在本轮候选中查找。
    for (auto& i : pending_cons) {
      if (i.second.is_con(con)) {
	// 让匹配的候选更新下一次首包使用的方法。
	int r = i.second.handle_auth_bad_method(old_auth_method,
						result,
						allowed_methods,
						allowed_modes);
	// 零表示仍可在原连接尝试另一方法，保留候选。
	if (r == 0) {
	  return r; // try another method on this con
	}
	// 尝试耗尽时从本轮候选中删除该连接。
	pending_cons.erase(i.first);
	// 尚有其他候选时不结束整体认证。
	if (!pending_cons.empty()) {
	  return r;  // fail this con, maybe another con will succeed
	}
	// fail hunt
	// 最后一条候选也失败才收尾选址并通知认证等待者。
	_finish_hunting(r);
	_finish_auth(r);
	return r;
      }
    }
    // 迟到的拒绝通知不影响当前会话。
    return -ENOENT;
  } else {
    // huh...
    ldout(cct,10) << __func__ << " hmm, they didn't like " << old_auth_method
		  << " result " << cpp_strerror(result)
		  << " and auth is " << (auth ? auth->get_protocol() : 0)
		  << dendl;
    // 其他服务拒绝凭据时执行配置的认证失败策略。
    return handle_auth_failure(cct);
  }
}

// 作为服务端验证入站凭据，区分接纳、继续交互和拒绝。
int MonClient::handle_auth_request(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  bool more,
  uint32_t auth_method,
  const ceph::buffer::list& payload,
  ceph::buffer::list *reply)
{
  // 验证时持锁，防止密钥轮换和认证材料清除交错。
  std::lock_guard l(monc_lock);

  // 停机后拒绝新的认证工作。
  if (stopping) {
    ldout(cct, 5) << __func__ << " dropping because stopping" << dendl;
    return -ECANCELED;
  }

  // 空载荷只能走兼容旧通道的快速接纳路径。
  if (payload.length() == 0) {
    // for some channels prior to nautilus (osd heartbeat), we
    // tolerate the lack of an authorizer.
    // 通信器明确允许省略凭据时才询问业务分发器。
    if (!con->get_messenger()->require_authorizer) {
      // 还需已注册的分发器同意接纳，返回一表示握手完成。
      if (handle_authentication_dispatcher != nullptr &&
          handle_authentication_dispatcher->ms_handle_fast_authentication(con)) {
        return 1;
      }
    }
    // 其他空载荷情况统一执行失败策略。
    return handle_auth_failure(cct);
  }
  // 非空载荷的首字节标明认证模式。
  auth_meta->auth_mode = payload[0];
  // 模式不在服务凭据范围内时拒绝继续解析。
  if (auth_meta->auth_mode < AUTH_MODE_AUTHORIZER ||
      auth_meta->auth_mode > AUTH_MODE_AUTHORIZER_MAX) {
    return handle_auth_failure(cct);
  }
  // 按对端实体类型与认证方法选择验证器。
  AuthAuthorizeHandler *ah = get_auth_authorize_handler(con->get_peer_type(),
							auth_method);
  // 无对应验证器时返回不支持该方法，供传输层判断。
  if (!ah) {
    lderr(cct) << __func__ << " no AuthAuthorizeHandler found for auth method "
	       << auth_method << dendl;
    return -EOPNOTSUPP;
  }

  // 默认允许验证器通过连接元数据保存跨轮挑战。
  auto ac = &auth_meta->authorizer_challenge;
  // 禁用挑战时传空指针，验证器不能通过此参数发起新挑战。
  if (auth_meta->skip_authorizer_challenge) {
    ldout(cct, 10) << __func__ << " skipping challenge on " << con << dendl;
    ac = nullptr;
  }

  // 保存调用前是否已有挑战，用于区分首次交互与重复失败。
  bool was_challenge = (bool)auth_meta->authorizer_challenge;
  // 使用轮换密钥验证凭据，并填充对端身份、权限和连接密钥。
  bool isvalid = ah->verify_authorizer(
    cct,
    *rotating_secrets,
    payload,
    auth_meta->get_connection_secret_length(),
    reply,
    &con->peer_name,
    &con->peer_global_id,
    &con->peer_caps_info,
    &auth_meta->session_key,
    &auth_meta->connection_secret,
    ac);
  // 凭据有效之后仍需业务层接纳该连接。
  if (isvalid) {
    // 把已填入身份的连接交给快速认证分发器确认。
    if (handle_authentication_dispatcher != nullptr &&
        handle_authentication_dispatcher->ms_handle_fast_authentication(con)) {
      return 1;
    }
    // 缺少接纳方或接纳失败都按认证失败处理。
    return handle_auth_failure(cct);
  }
  // 只有首轮验证新生成挑战时返回零，要求对端继续响应。
  if (!more && !was_challenge && auth_meta->authorizer_challenge) {
    ldout(cct,10) << __func__ << " added challenge on " << con << dendl;
    return 0;
  }
  ldout(cct,10) << __func__ << " bad authorizer on " << con << dendl;
  // discard old challenge
  // 最终拒绝前清除旧挑战，避免残留到下一轮。
  auth_meta->authorizer_challenge.reset();
  return handle_auth_failure(cct);
}

// 为指定服务创建出站凭据，调用方接管返回对象。
AuthAuthorizer* MonClient::build_authorizer(int service_id) const {
  // 持锁避免构造期间认证器被主会话切换移走。
  std::lock_guard l(monc_lock);
  // 存在认证器时交给对应协议构造凭据。
  if (auth) {
    return auth->build_authorizer(service_id);
  } else {
    ldout(cct, 0) << __func__ << " for " << ceph_entity_type_name(service_id)
		  << ", but no auth is available now" << dendl;
    // 暂无认证器时返回空指针。
    return nullptr;
  }
}

#define dout_subsys ceph_subsys_monc
#undef dout_prefix
#define dout_prefix *_dout << "monclient" << (have_session() ? ": " : "(hunting): ")

// 保存连接引用和可沿用的编号，认证状态由传入的锁保护。
MonConnection::MonConnection(
  CephContext *cct, ConnectionRef con, uint64_t global_id,
  AuthRegistry *ar, ceph::mutex& m)
  : cct(cct), con(con), global_id(global_id), auth_registry(ar), auth_lock(m)
{}

// 销毁未胜出的候选或被替换的主会话时断开连接。
MonConnection::~MonConnection()
{
  // 已移交给主会话的候选不再持有连接，无需重复断开。
  if (con) {
    // 先通知通信器停用连接，再放弃本地引用。
    con->mark_down();
    con.reset();
  }
}

// 只有握手状态已转为会话就绪才返回真。
bool MonConnection::have_session() const
{
  return state == State::HAVE_SESSION;
}

// 根据实际连接地址选择新版传输层握手或旧版消息协商。
void MonConnection::start(epoch_t epoch,
			  const EntityName& entity_name)
{
  using ceph::encode;
  // 记录握手起点，供新版连接初始化保活时间。
  auth_start = ceph_clock_now();

  // 新版连接由通信器驱动认证回调，无需发送旧版协商首包。
  if (con->get_peer_addr().is_msgr2()) {
    ldout(cct, 10) << __func__ << " opening mon connection" << dendl;
    // 直接进入认证阶段并提交取图请求，促使连接建立。
    state = State::AUTHENTICATING;
    con->send_message(new MMonGetMap());
    return;
  }

  // restart authentication handshake
  // 旧协议先等待监视器选择双方可用的方法。
  state = State::NEGOTIATING;

  // send an initial keepalive to ensure our timestamp is valid by the
  // time we are in an OPENED state (by sequencing this before
  // authentication).
  // 在认证消息前排入保活，以便建立会话时已有时间基准。
  con->send_keepalive();

  // 构造尚未选定认证协议的首条消息。
  auto m = new MAuth;
  m->protocol = CEPH_AUTH_UNKNOWN;
  // 携带本地监视器映射版本，让对端了解客户端进度。
  m->monmap_epoch = epoch;
  __u8 struct_v = 1;
  // 先编码协商结构版本，再编码支持的方法列表。
  encode(struct_v, m->auth_payload);
  std::vector<uint32_t> auth_supported;
  // 查询面向监视器的本地方法，交由对端选择。
  auth_registry->get_supported_methods(con->get_peer_type(), &auth_supported);
  encode(auth_supported, m->auth_payload);
  // 附上本地实体名和尝试沿用的全局编号。
  encode(entity_name, m->auth_payload);
  encode(global_id, m->auth_payload);
  // 将协商消息交给连接，等旧协议认证回复继续推进。
  con->send_message(m);
}

// 为新版监视器握手选择方法和传输模式并编码首包。
int MonConnection::get_auth_request(
  uint32_t *method,
  std::vector<uint32_t> *preferred_modes,
  ceph::buffer::list *bl,
  const EntityName& entity_name,
  uint32_t want_keys,
  RotatingKeyRing* keyring)
{
  // 由连接所属对象的锁保护方法选择与认证器初始化。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  using ceph::encode;
  // choose method
  // 尚未选择方法才从头挑选，重试时沿用拒绝回调选出的下一项。
  if (auth_method < 0) {
    std::vector<uint32_t> as;
    // 按本地偏好取出适用于此对端的认证方法。
    auth_registry->get_supported_methods(con->get_peer_type(), &as);
    // 没有可用方法时无法开始协商。
    if (as.empty()) {
      return handle_auth_failure(cct);
    }
    // 首次尝试采用本地列表中的第一项。
    auth_method = as.front();
  }
  // 把选中的方法号和支持的传输模式返回给通信器。
  *method = auth_method;
  auth_registry->get_supported_modes(con->get_peer_type(), auth_method,
				     preferred_modes);
  ldout(cct,10) << __func__ << " method " << *method
		<< " preferred_modes " << *preferred_modes << dendl;
  // 选定的方法没有可用传输模式时结束握手。
  if (preferred_modes->empty()) {
    return handle_auth_failure(cct);
  }

  // 按新版协议初始化认证器，要求本地列出的方法有实际实现。
  int r = _init_auth(*method, entity_name, want_keys, keyring, true);
  ceph_assert(r == 0);

  // initial requset includes some boilerplate...
  // 首包先声明监视器认证模式，再写实体和全局编号。
  encode((char)AUTH_MODE_MON, *bl);
  encode(entity_name, *bl);
  encode(global_id, *bl);

  // and (maybe) some method-specific initial payload
  // 公共字段之后由选定协议追加自己的初始载荷。
  auth->build_initial_request(bl);

  return 0;
}

// 解析新版中间应答，将协议要求的下一轮数据交还通信器。
int MonConnection::handle_auth_reply_more(
  AuthConnectionMeta *auth_meta,
  const ceph::buffer::list& bl,
  ceph::buffer::list *reply)
{
  // 读取和推进协议状态时必须持有所属对象的锁。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  ldout(cct, 10) << __func__ << " payload " << bl.length() << dendl;
  ldout(cct, 30) << __func__ << " got\n";
  bl.hexdump(*_dout);
  *_dout << dendl;

  auto p = bl.cbegin();
  ldout(cct, 10) << __func__ << " payload_len " << bl.length() << dendl;
  // 把本轮得到的密钥材料写入当前连接的认证元数据。
  int r = auth->handle_response(0, p, &auth_meta->session_key,
				&auth_meta->connection_secret);
  // 协议返回负的 EAGAIN 表示还需交互，不能结束会话。
  if (r == -EAGAIN) {
    // 准备下一轮状态并把请求写入调用方提供的回复缓冲区。
    auth->prepare_build_request();
    auth->build_request(*reply);
    ldout(cct, 10) << __func__ << " responding with " << reply->length()
		   << " bytes" << dendl;
    // 已生成后续请求时向传输层返回零，允许继续交换。
    r = 0;
  // 其他负值作为协议错误原样传回。
  } else if (r < 0) {
    lderr(cct) << __func__ << " handle_response returned " << r << dendl;
  } else {
    ldout(cct, 10) << __func__ << " authenticated!" << dendl;
    // FIXME
    // 中间应答意外返回完成状态时当前实现会中止进程。
    ceph_abort(cct, "write me");
  }
  return r;
}

// 处理新版最终应答并返回协议解析结果。
int MonConnection::handle_auth_done(
  AuthConnectionMeta *auth_meta,
  uint64_t new_global_id,
  const ceph::buffer::list& bl,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  // 与首包和中间应答使用同一把连接所属锁。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  ldout(cct,10) << __func__ << " global_id " << new_global_id
		<< " payload " << bl.length()
		<< dendl;
  // 先把对端分配的编号同步到连接和认证器。
  global_id = new_global_id;
  auth->set_global_id(global_id);
  auto p = bl.begin();
  // 最终密钥写入认证元数据，供传输层随后使用。
  int auth_err = auth->handle_response(0, p, &auth_meta->session_key,
				       &auth_meta->connection_secret);
  // 只有非负结果才把本连接标为会话就绪。
  if (auth_err >= 0) {
    state = State::HAVE_SESSION;
  }
  // 保活基准取握手开始时间，包含握手期间的耗时。
  con->set_last_keepalive_ack(auth_start);

  // 此处只检查暂存命令是否存在，移交动作不受上面的成功分支约束。
  if (pending_tell_command) {
    con->send_message2(std::move(pending_tell_command));
  }
  // 返回最终解析结果，由上层决定是否选用这条连接。
  return auth_err;
}

// 从刚被拒绝的方法之后继续寻找双方都支持的认证方法。
int MonConnection::handle_auth_bad_method(
  uint32_t old_auth_method,
  int result,
  const std::vector<uint32_t>& allowed_methods,
  const std::vector<uint32_t>& allowed_modes)
{
  // 持锁更换下次握手使用的方法，避免首包读取中间状态。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  ldout(cct,10) << __func__ << " old_auth_method " << old_auth_method
		<< " result " << cpp_strerror(result)
		<< " allowed_methods " << allowed_methods << dendl;
  std::vector<uint32_t> auth_supported;
  // 重新读取本地有序方法列表。
  auth_registry->get_supported_methods(con->get_peer_type(), &auth_supported);
  // 定位已尝试的方法，要求它仍在本地支持列表内。
  auto p = std::find(auth_supported.begin(), auth_supported.end(),
		     old_auth_method);
  ceph_assert(p != auth_supported.end());
  // 按本地顺序搜索后续交集，跳过已经尝试过的选项。
  p = std::find_first_of(std::next(p), auth_supported.end(),
			 allowed_methods.begin(), allowed_methods.end());
  // 没有可重试的方法时进一步区分方法不兼容和认证失败。
  if (p == auth_supported.end()) {
    auto s_allowed_methods = std::set<uint32_t>(allowed_methods.begin(), allowed_methods.end());
    auto s_auth_supported = std::set<uint32_t>(auth_supported.begin(), auth_supported.end());
    // 检查服务端允许集合是否包含本地全部方法，仅用于区分错误原因。
    bool is_subset = std::includes(s_allowed_methods.begin(), s_allowed_methods.end(),
                                   s_auth_supported.begin(), s_auth_supported.end());
    if (!is_subset) {
      lderr(cct) << __func__ << " server allowed_methods " << allowed_methods
	         << " and I support " << auth_supported << dendl;
    } else {
      lderr(cct) << __func__ << " failed to auth with my available methods: " << cpp_strerror(result) << dendl;
    }
    // 两种原因最终都遵循相同的认证失败策略。
    return handle_auth_failure(cct);
  }
  // 记住下一种方法，返回零让通信器重新请求首包。
  auth_method = *p;
  ldout(cct,10) << __func__ << " will try " << auth_method << " next" << dendl;
  return 0;
}

// 驱动旧协议从首次协商到多轮认证的状态迁移。
int MonConnection::handle_auth(MAuthReply* m,
			       const EntityName& entity_name,
			       uint32_t want_keys,
			       RotatingKeyRing* keyring)
{
  // 连接拥有者负责串行化应答和状态更新。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  // 仅首个协商回复需要选择认证器。
  if (state == State::NEGOTIATING) {
    int r = _negotiate(m, entity_name, want_keys, keyring);
    // 协商失败直接上报，不能继续使用尚未建立的认证状态。
    if (r) {
      return r;
    }
    // 协商结束后后续应答直接进入协议处理。
    state = State::AUTHENTICATING;
  }
  // 同一条首个回复还可能带有协议数据，须继续解析。
  int r = authenticate(m);
  // 只有零结果才标记成功，等待下一轮时保持认证中。
  if (!r) {
    state = State::HAVE_SESSION;
  }
  return r;
}

// 根据旧协议应答指定的方法初始化认证器。
int MonConnection::_negotiate(MAuthReply *m,
			      const EntityName& entity_name,
			      uint32_t want_keys,
			      RotatingKeyRing* keyring)
{
  ldout(cct, 10) << __func__ << dendl;
  // 传入旧协议标志，允许按对端特性调整服务票据需求。
  int r = _init_auth(m->protocol, entity_name, want_keys, keyring, false);
  // 本地无法初始化所选方法时采用监视器返回的协商结果。
  if (r == -ENOTSUP) {
    if (m->result == -ENOTSUP) {
      ldout(cct, 10) << "none of our auth protocols are supported by the server"
		     << dendl;
    }
    // 此分支透传对端结果，不直接返回本地不支持错误。
    return m->result;
  }
  return r;
}

// 为当前连接复用或创建认证器并设置请求身份。
int MonConnection::_init_auth(
  uint32_t method,
  const EntityName& entity_name,
  uint32_t want_keys,
  RotatingKeyRing* keyring,
  bool msgr2)
{
  // 持锁保护认证器替换，避免其他应答使用被释放的实例。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  ldout(cct, 10) << __func__ << " method " << method << dendl;
  // 已有相同协议的认证器时仅重置握手状态并返回。
  if (auth && auth->get_protocol() == (int)method) {
    ldout(cct, 10) << __func__ << " already have auth, reseting" << dendl;
    auth->reset();
    return 0;
  }

  ldout(cct, 10) << __func__ << " creating new auth" << dendl;
  // 协议变化时通过工厂创建绑定密钥环的新实例。
  auth.reset(AuthClientHandler::create(cct, method, keyring));
  // 缺少对应协议实现时报告不支持。
  if (!auth) {
    ldout(cct, 10) << " no handler for protocol " << method << dendl;
    return -ENOTSUP;
  }

  // do not request MGR key unless the mon has the SERVER_KRAKEN
  // feature.  otherwise it will give us an auth error.  note that
  // we have to use the FEATUREMASK because pre-jewel the kraken
  // feature bit was used for something else.
  // 旧协议还要通过完整特性掩码判断对端能否签发管理服务票据。
  if (!msgr2 &&
      (want_keys & CEPH_ENTITY_TYPE_MGR) &&
      !(con->has_features(CEPH_FEATUREMASK_SERVER_KRAKEN))) {
    ldout(cct, 1) << __func__
		  << " not requesting MGR keys from pre-kraken monitor"
		  << dendl;
    // 仅清除此连接请求副本中的管理服务位。
    want_keys &= ~CEPH_ENTITY_TYPE_MGR;
  }
  // 先设置服务类型位掩码，再初始化实体和沿用的全局编号。
  auth->set_want_keys(want_keys);
  auth->init(entity_name);
  auth->set_global_id(global_id);
  return 0;
}

// 消费旧协议应答，必要时发送下一轮认证请求。
int MonConnection::authenticate(MAuthReply *m)
{
  // 必须持有所属锁并已完成认证器选择。
  ceph_assert(ceph_mutex_is_locked_by_me(auth_lock));
  ceph_assert(auth);
  // 对端编号为零时记录异常，当前实现仍继续处理。
  if (!m->global_id) {
    ldout(cct, 1) << "peer sent an invalid global_id" << dendl;
  }
  // 编号变化意味着会话切换，旧握手状态不能直接沿用。
  if (m->global_id != global_id) {
    // it's a new session
    // 重置协议状态并同步新的连接编号。
    auth->reset();
    global_id = m->global_id;
    auth->set_global_id(global_id);
    ldout(cct, 10) << "my global_id is " << m->global_id << dendl;
  }
  auto p = m->result_bl.cbegin();
  // 将对端状态码和结果载荷交给认证器，旧协议不在此输出连接密钥。
  int ret = auth->handle_response(m->result, p, nullptr, nullptr);
  // 需要继续交互时创建同协议的新认证消息。
  if (ret == -EAGAIN) {
    auto ma = new MAuth;
    ma->protocol = auth->get_protocol();
    // 先准备协议状态再生成下一轮请求载荷。
    auth->prepare_build_request();
    auth->build_request(ma->auth_payload);
    // 发送后仍返回原来的重试状态，让上层保留该候选。
    con->send_message(ma);
  }
  // 旧协议只有明确成功时才移交暂存的定向命令。
  if (ret == 0 && pending_tell_command) {
    con->send_message2(std::move(pending_tell_command));
  }

  return ret;
}

// 注册监视器配置写入时使用的回调。
void MonClient::register_config_callback(md_config_t::config_callback fn) {
  // 禁止覆盖已经安装的配置回调。
  ceph_assert(!config_cb);
  config_cb = fn;
}

// 按值返回配置回调，便于引导和正式客户端传递。
md_config_t::config_callback MonClient::get_config_callback() {
  return config_cb;
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"
class monc_error_category : public ceph::converting_category {
public:
  monc_error_category(){}
  const char* name() const noexcept override;
  const char* message(int ev, char*, std::size_t) const noexcept override;
  std::string message(int ev) const override;
  bs::error_condition default_error_condition(int ev) const noexcept
    override;
  bool equivalent(int ev, const bs::error_condition& c) const
    noexcept override;
  using ceph::converting_category::equivalent;
  int from_code(int ev) const noexcept override;
};
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 以独立类别名称区分客户端本地错误和监视器返回的错误。
const char* monc_error_category::name() const noexcept {
  return "monc";
}

// 为本地错误码返回固定文本，无需借用调用者的缓冲区。
const char* monc_error_category::message(int ev, char*, std::size_t) const noexcept {
  if (ev == 0)
    return "No error";

  switch (static_cast<monc_errc>(ev)) {
  case monc_errc::shutting_down: // Command failed due to MonClient shutting down
    return "Command failed due to MonClient shutting down";
  case monc_errc::session_reset:
    return "Monitor session was reset";
  case monc_errc::rank_dne:
    return "Requested monitor rank does not exist";
  case monc_errc::mon_dne:
    return "Requested monitor does not exist";
  case monc_errc::timed_out:
    return "Monitor operation timed out";
  case monc_errc::mon_unavailable:
    return "Monitor unavailable";
  }

  return "Unknown error";
}

// 字符串接口复用相同的错误文本映射。
std::string monc_error_category::message(int ev) const {
  return message(ev, nullptr, 0);
}

// 将客户端错误归入调用者可比较的通用错误条件。
bs::error_condition monc_error_category::default_error_condition(int ev) const noexcept {
  switch (static_cast<monc_errc>(ev)) {
  case monc_errc::shutting_down:
    return bs::errc::operation_canceled;
  // 会话重置表示原版本查询可在新会话重新提交。
  case monc_errc::session_reset:
    return bs::errc::resource_unavailable_try_again;
  // 名称和序号缺失都表示目标不在当前映射。
  case monc_errc::rank_dne:
    [[fallthrough]];
  case monc_errc::mon_dne:
    return ceph::errc::not_in_map;
  case monc_errc::timed_out:
    return bs::errc::timed_out;
  case monc_errc::mon_unavailable:
    return bs::errc::no_such_device;
  }
  // 未识别的数值保留客户端错误类别。
  return { ev, *this };
}

// 为旧调用者兼容使用文件不存在条件判断目标缺失的方式。
bool monc_error_category::equivalent(int ev, const bs::error_condition& c) const noexcept {
  switch (static_cast<monc_errc>(ev)) {
  case monc_errc::rank_dne:
    [[fallthrough]];
  case monc_errc::mon_dne:
      // 两种寻址失败在此均与通用的不存在条件比较。
      return c == bs::errc::no_such_file_or_directory;
  default:
    // 其他错误沿用默认条件映射。
    return default_error_condition(ev) == c;
  }
}

// 把异步错误转换为旧式完成接口使用的负错误码。
int monc_error_category::from_code(int ev) const noexcept {
  if (ev == 0)
    return 0;

  switch (static_cast<monc_errc>(ev)) {
  case monc_errc::shutting_down:
    return -ECANCELED;
  // 重置映射为可重试错误，区别于停机取消。
  case monc_errc::session_reset:
    return -EAGAIN;
  // 按名称或序号查找失败均返回目标不存在。
  case monc_errc::rank_dne:
    [[fallthrough]];
  case monc_errc::mon_dne:
    return -ENOENT;
  case monc_errc::timed_out:
    return -ETIMEDOUT;
  case monc_errc::mon_unavailable:
    return -ENXIO;
  }
  // 未知本地错误转换为负的 EDOM。
  return -EDOM;
}

// 所有调用共享同一个静态错误类别实例。
const bs::error_category& monc_category() noexcept {
  static const monc_error_category c;
  return c;
}
