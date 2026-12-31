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

#include "common/LogClient.h"
#include "include/str_map.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "msg/Messenger.h"
#include "mon/MonMap.h"
#include "common/Graylog.h"

#include <algorithm>
#include <iterator>
#include <sstream>

#define dout_subsys ceph_subsys_monc

using std::map;
using std::ostream;
using std::ostringstream;
using std::string;

#undef dout_prefix
#define dout_prefix _prefix(_dout, this)
static ostream& _prefix(std::ostream *_dout, LogClient *logc) {
  return *_dout << "log_client ";
}

static ostream& _prefix(std::ostream *_dout, LogChannel *lc) {
  return *_dout << "log_channel(" << lc->get_log_channel() << ") ";
}

// 新通道先记住所属客户端和名称，等配置生效后再向外转发。
LogChannel::LogChannel(CephContext *cct, LogClient *lc, const string &channel)
  : cct(cct), parent(lc),
    log_channel(channel), log_to_syslog(false), log_to_monitors(false)
{
}

// 即使预填了设施和级别，也要另行开启对应的输出开关。
LogChannel::LogChannel(CephContext *cct, LogClient *lc,
                       const string &channel, const string &facility,
                       const string &prio)
  : cct(cct), parent(lc),
    log_channel(channel), log_prio(prio), syslog_facility(facility),
    log_to_syslog(false), log_to_monitors(false)
{
}

// 同一客户端的通道共用从零起步的序号和发送游标，监视器身份决定是否走回环。
LogClient::LogClient(CephContext *cct, Messenger *m, MonMap *mm,
		     enum logclient_flag_t flags)
  : cct(cct), messenger(m), monmap(mm), is_mon(flags & FLAG_MON),
    last_log_sent(0), last_log(0)
{
}

// 单独切换监视器输出时也要与本通道正在分发的条目串行。
void LogChannel::set_log_to_monitors(bool v)
{
  // 从检查开关到重置父队列都持有通道锁，内部再取客户端锁。
  std::lock_guard l(channel_lock);
  _set_log_to_monitors(v);
}

// 供两条配置路径复用，调用方已经持锁，不能再次取同一把锁。
void LogChannel::_set_log_to_monitors(bool v)
{
  ceph_assert(ceph_mutex_is_locked(channel_lock));
  // 同值刷新保留待确认条目，开启和关闭两种变化都会触发重置。
  if (log_to_monitors != v) {
    log_to_monitors = v;
    // 清空范围覆盖父客户端的所有通道，其他通道并不各有一份队列。
    parent->reset();
  }
}

// 将一次解析出的目标设置应用到当前通道。
void LogChannel::update_config(const clog_targets_conf_t& conf_strings)
{
  ldout(cct, 20) << __func__ << " log_to_monitors " << conf_strings.log_to_monitors
		 << " log_to_syslog " << conf_strings.log_to_syslog
		 << " log_channels " << conf_strings.log_channels
		 << " log_prios " << conf_strings.log_prios
		 << dendl;

  // hold channel_lock so that a concurrent do_log() cannot decide to
  // queue an entry for the monitors based on the old log_to_monitors
  // and then queue it after we have reset the queue.
  // 本通道的单条日志要么使用更新前的整组设置，要么等更新结束。
  std::lock_guard l(channel_lock);

  // 三个开关分别要求精确匹配小写真值，空串也会关闭对应输出。
  bool to_monitors = (conf_strings.log_to_monitors == "true");
  bool to_syslog = (conf_strings.log_to_syslog == "true");
  bool to_graylog = (conf_strings.log_to_graylog == "true");
  // 端口按十进制解析，无法读出数字时得到零。
  auto graylog_port = atoi(conf_strings.log_to_graylog_port.c_str());

  // 先处理可能清空共享队列的开关，再更新本地系统日志的过滤参数。
  _set_log_to_monitors(to_monitors);
  set_log_to_syslog(to_syslog);
  // 这里的配置项提供系统日志设施，条目仍使用原通道名。
  set_syslog_facility(conf_strings.log_channels);
  set_log_prio(conf_strings.log_prios);

  // 首次启用时创建集群日志专用发送器，后续刷新复用其压缩缓冲。
  if (to_graylog && !graylog) { /* should but isn't */
    graylog = std::make_shared<ceph::logging::Graylog>("clog");
  } else if (!to_graylog && graylog) { /* shouldn't but is */
    // 关闭时放掉本通道的引用，后续条目不再进入此发送器。
    graylog.reset();
  }

  // 即使目的地址不变，也要刷新随每条消息携带的集群和主机标识。
  if (to_graylog && graylog) {
    graylog->set_fsid(conf_strings.fsid);
    graylog->set_hostname(conf_strings.host);
  }

  // 缺主机或端口为零时跳过解析，复用的发送器可能仍保留旧端点。
  if (graylog && !conf_strings.log_to_graylog_host.empty() && (graylog_port != 0)) {
    graylog->set_destination(conf_strings.log_to_graylog_host, graylog_port);
  }

  ldout(cct, 10) << __func__
		 << " to_monitors: " << (to_monitors ? "true" : "false")
		 << " to_syslog: " << (to_syslog ? "true" : "false")
		 << " syslog_facility: " << conf_strings.log_channels
		 << " prio: " << conf_strings.log_prios
		 << " to_graylog: " << (to_graylog ? "true" : "false")
		 << " graylog_host: " << conf_strings.log_to_graylog_host
		 << " graylog_port: " << graylog_port
		 << ")" << dendl;
}

// 在通道锁外读取配置，应用后把同一份解析结果返回调用方。
clog_targets_conf_t LogChannel::parse_client_options(CephContext* conf_cct)
{
  // 允许配置来源与通道保存的运行上下文分开。
  auto parsed_options = parse_log_client_options(conf_cct);
  // 在更新函数内统一串行化对发送目标的修改。
  update_config(parsed_options);
  return parsed_options;
}

// 各选项独立传入通道名和默认键，实际取值由字符串映射解析器决定。
clog_targets_conf_t LogChannel::parse_log_client_options(CephContext* cct)
{
  clog_targets_conf_t targets;

  // 此版本的三参数解析器对多项映射返回空串，单项键正好匹配通道时返回键名。
  // 监视器选项的返回值将决定条目是否进入共享队列。
  targets.log_to_monitors =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_monitors"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  // 系统日志开关独立于监视器，关闭上报仍可在本机记录。
  targets.log_to_syslog =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_syslog"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  // 取日志设施用于路由，另取级别作为严重性门槛。
  targets.log_channels =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_syslog_facility"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  targets.log_prios =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_syslog_level"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  // 分别读取远端开关、目的主机和端口，启用本身不保证端点可用。
  targets.log_to_graylog =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_graylog"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  targets.log_to_graylog_host =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_graylog_host"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);
  targets.log_to_graylog_port =
    get_value_via_strmap(cct->_conf.get_val<string>("clog_to_graylog_port"),
                         log_channel, CLOG_CONFIG_DEFAULT_KEY);

  // 这两个字段描述日志来源，与接收端地址分开保存。
  targets.fsid = cct->_conf.get_val<uuid_d>("fsid");
  targets.host = cct->_conf->host;
  return targets;
}

// 临时输出流析构时把累积文本交给这里逐行分发。
void LogChannel::do_log(clog_type prio, std::stringstream& ss)
{
  // 每轮从流的当前读位置取一行，直到读到末尾。
  while (!ss.eof()) {
    string s;
    getline(ss, s);
    // 空行不分配序号，多行文本中的每个非空行独立取锁。
    if (!s.empty())
      do_log(prio, s);
  }
}

// 为一行正文构造一份来源快照，再按通道配置分发给各个目标。
void LogChannel::do_log(clog_type prio, const std::string& s)
{
  // 持锁跨过开关判断、父队列入队和同步转发，避免中途更换发送器。
  std::lock_guard l(channel_lock);
  // 错误级别用更低的调试输出门槛，后面的目标选择仍按各自配置判断。
  if (CLOG_ERROR == prio) {
    ldout(cct,-1) << "log " << prio << " : " << s << dendl;
  } else {
    ldout(cct,0) << "log " << prio << " : " << s << dendl;
  }
  LogEntry e;
  // 在分发前取一次时间，让各目标看到同一事件时间。
  e.stamp = ceph_clock_now();
  // seq and who should be set for syslog/graylog/log_to_mon
  // 地址和通信身份取自消息器，配置实体名另存，三者随条目复制。
  e.addrs = parent->get_myaddrs();
  e.name = parent->get_myname();
  e.rank = parent->get_myrank();
  e.prio = prio;
  e.msg = s;
  // 保存通道名供监视器按通道归档。
  e.channel = get_log_channel();

  // log to monitor?
  // 需要上报时由父客户端在同一临界区内编号并保存副本。
  if (log_to_monitors) {
    e.seq = parent->queue(e);
  } else {
    // 仅本地输出也消耗共享序号，监视器队列因此可能跳号。
    e.seq = parent->get_next_seq();
  }

  // log to syslog?
  // 通道开关和必要字符串齐备后，条目还要按严重性过滤。
  if (do_log_to_syslog()) {
    e.log_to_syslog(get_log_prio(), get_syslog_facility());
  }

  // log to graylog?
  // 发送器仅在本次调用中借用栈上条目，返回后无需保留其地址。
  if (do_log_to_graylog()) {
    graylog->log_log_entry(&e);
  }
}

// 由监视器客户端取一批消息，新会话可请求重新定位游标。
ceph::ref_t<Message> LogClient::get_mon_log_message(bool flush)
{
  // 将队首读取和组包放在同一把锁下，避免确认路径中途删掉队首。
  std::lock_guard l(log_lock);
  if (flush) {
    // 空队列没有可供定位的序号。
    if (log_queue.empty())
      return nullptr;
    // reset session
    // 会话建立后只重选队首之后的条目，若仅剩队首，本次不会发出消息。
    last_log_sent = log_queue.front().seq;
  }
  // 返回消息交给调用方发送，空结果表示本轮无需交给消息器。
  return _get_mon_log_message();
}

// 判断还有没有未组包的队尾，供确认回调决定是否继续发送。
bool LogClient::are_pending()
{
  // 在确认删除和新条目追加之间读取一致的队尾与游标。
  std::lock_guard l(log_lock);
  // 已组包但尚未确认的条目仍在队列里，单看非空会误判。
  return !log_queue.empty() && log_queue.back().seq > last_log_sent;
}

// 在客户端锁内复制一批条目并同步推进发送游标。
ceph::ref_t<Message> LogClient::_get_mon_log_message()
{
  ceph_assert(ceph_mutex_is_locked(log_lock));
  // 配置变化可能已经清空队列，此时序号仍可非零。
  if (log_queue.empty())
    return {};

  // only send entries that haven't been sent yet during this mon
  // session!  monclient needs to call reset_session() on mon session
  // reset for this to work right.

  // 游标已追上全局分配位置时，队列里至多剩下已组包的条目。
  if (last_log_sent == last_log)
    return {};

  // last_log is bumped for *every* log entry, including those that are
  // not queued for the monitors (see LogChannel::do_log()), and any
  // channel sharing this LogClient may empty the queue via reset().
  // last_log - last_log_sent is therefore not a count of queued entries
  // that we have yet to send: find the first unsent entry -- if any --
  // by walking the (seq-ordered) queue instead.
  // 严格按游标选取，刷新后曾经组包的条目也可能再次入选。
  auto p = std::find_if(log_queue.begin(), log_queue.end(),
			[this](const LogEntry& e) {
			  return e.seq > last_log_sent;
			});
  // 即使全局序号有增长，也可能只有未上报的本地日志。
  if (p == log_queue.end())
    return {};

  // limit entries per message
  // 从首个未发送位置到队尾的距离才是本轮可选条数。
  unsigned num_unsent = (unsigned)std::distance(p, log_queue.end());
  unsigned num_send;
  // 正上限按条数截断，非正值允许本批取完剩余条目。
  if (cct->_conf->mon_client_max_log_entries_per_message > 0)
    num_send = std::min(num_unsent, (unsigned)cct->_conf->mon_client_max_log_entries_per_message);
  else
    num_send = num_unsent;

  ldout(cct,10) << " log_queue is " << log_queue.size() << " last_log " << last_log << " sent " << last_log_sent
		<< " num " << log_queue.size()
		<< " unsent " << num_unsent
		<< " sending " << num_send << dendl;
  ceph_assert(num_unsent <= log_queue.size());
  std::deque<LogEntry> o;
  // 每轮复制一条到消息专用队列，客户端保留原件等待累计确认。
  while (num_send--) {
    ceph_assert(p != log_queue.end());
    o.push_back(*p);
    // 游标标记已选入消息的最后序号，此时消息尚未交给连接。
    last_log_sent = p->seq;
    ldout(cct,10) << " will send " << *p << dendl;
    ++p;
  }
  
  // 连同当前集群标识移交整批副本，由消息编码层按连接特性序列化。
  return ceph::make_message<MLog>(monmap->get_fsid(),
				  std::move(o));
}

// 监视器自身产生的日志通过本地连接交给监视器消息分发路径。
void LogClient::_send_to_mon()
{
  ceph_assert(ceph_mutex_is_locked(log_lock));
  // 客户端角色和消息器身份都必须允许回环投递。
  ceph_assert(is_mon);
  ceph_assert(messenger->get_myname().is_mon());
  ldout(cct,10) << __func__ << " log to self" << dendl;
  // 沿用持锁组包入口，避免重复获取客户端锁。
  auto log = _get_mon_log_message();
  // 移交消息引用后仍须等待监视器回送确认。
  messenger->get_loopback_connection()->send_message2(std::move(log));
}

// 为上报条目分配序号并保存副本，返回值也供其他输出目标使用。
version_t LogClient::queue(LogEntry &entry)
{
  // 序号递增和追加不可分开，否则并发通道可能按相反顺序入队。
  std::lock_guard l(log_lock);
  entry.seq = ++last_log;
  // 复制完成后调用方可以继续使用自己的条目。
  log_queue.push_back(entry);

  // 监视器立即回环，普通守护进程留给监视器客户端拉取。
  if (is_mon) {
    _send_to_mon();
  }

  return entry.seq;
}

// 通道开关改变时丢弃共享积压，保留已分配的序号。
void LogClient::reset()
{
  // 与组包和确认互斥，避免遍历过程中清空队列。
  std::lock_guard l(log_lock);
  // 清空本地副本不会撤回已经移交给消息器的 MLog。
  if (log_queue.size()) {
    log_queue.clear();
  }
  // 游标追到当前序号，后续新条目继续递增。
  last_log_sent = last_log;
}

// 为无需上报的条目从相同序列取号。
uint64_t LogClient::get_next_seq()
{
  // 与入队路径共用锁，避免不同通道重复分配序号。
  std::lock_guard l(log_lock);
  return ++last_log;
}

// 按值取本端地址向量，供条目独立保存。
entity_addrvec_t LogClient::get_myaddrs()
{
  return messenger->get_myaddrs();
}

// 取消息器当前实体身份作为去重键的一部分。
entity_name_t LogClient::get_myrank()
{
  return messenger->get_myname();
}

// 借用配置中的实体名，分发时复制到条目。
const EntityName& LogClient::get_myname()
{
  return cct->_conf->name;
}

// 借用回执删除队列前缀，MonClient 在返回后释放消息并按需发送下一批。
bool LogClient::handle_log_ack(MLogAck *m)
{
  // 在客户端锁内遍历和删除，组包路径不会同时持有失效的迭代器。
  std::lock_guard l(log_lock);
  ldout(cct,10) << "handle_log_ack " << *m << dendl;

  // LogMonitor 的提交回调收到 -EAGAIN 也会尝试回执，不能据此推断每条日志已持久化。
  // 上界取自原消息末条的发送序号，跨通道生效，和监视器按时间排序的次序无关。
  version_t last = m->last;

  auto q = log_queue.begin();
  // 从最旧条目起连续检查，重复或过期回执可一条也不删。
  while (q != log_queue.end()) {
    const LogEntry &entry(*q);
    // 首个更大序号及其后的条目仍需保留。
    if (entry.seq > last)
      break;
    ldout(cct,10) << " logged " << entry << dendl;
    // 从删除返回的位置继续，避免再使用已释放的条目引用。
    q = log_queue.erase(q);
  }
  // 返回值表示回执已处理，即使本次没有释放副本。
  return true;
}
