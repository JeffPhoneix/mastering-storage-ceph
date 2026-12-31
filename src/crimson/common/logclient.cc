#include "crimson/common/logclient.h"
#include <algorithm>
#include <iterator>
#include <fmt/ranges.h>
#include "include/str_map.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "messages/MMonGetVersion.h"
#include "crimson/net/Messenger.h"
#include "crimson/mon/MonClient.h"
#include "mon/MonMap.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Graylog.h"

using std::map;
using std::ostream;
using std::ostringstream;
using std::string;
using crimson::common::local_conf;

namespace {
  seastar::logger& logger()
  {
    return crimson::get_logger(ceph_subsys_monc);
  }
}

//TODO: in order to avoid unnecessary maps declarations and moving around,
//	create a named structure containing the maps and return optional
//	fit to it.
// 依次填入按通道索引的配置表，首个解析错误直接返回，先前写入的表不会回滚。
int parse_log_client_options(CephContext *cct,
			     map<string,string> &log_to_monitors,
			     map<string,string> &log_to_syslog,
			     map<string,string> &log_channels,
			     map<string,string> &log_prios,
			     map<string,string> &log_to_graylog,
			     map<string,string> &log_to_graylog_host,
			     map<string,string> &log_to_graylog_port,
			     uuid_d &fsid,
			     string &host)
{
  // 当前 get_conf_str_map_helper 总是返回零，下方负值检查保留了解析失败时的退出路径。
  ostringstream oss;

  // 先解析哪些通道向监视器排队，只有单个无值键时解析器将其改存为默认值。
  int r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_monitors"), oss,
    &log_to_monitors, CLOG_CONFIG_DEFAULT_KEY);
  // 监视器开关解析失败时不能继续把这组输出当成完整配置。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_monitors'", __func__);
    return r;
  }

  // 单独解析系统日志开关，同一条记录可同时发往多个目标。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_syslog"), oss,
                              &log_to_syslog, CLOG_CONFIG_DEFAULT_KEY);
  // 保留解析器的错误码，停止读取后续路由参数。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_syslog'", __func__);
    return r;
  }

  // 将系统日志的设施名按通道保存，供写入时选择日志类别。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_syslog_facility"), oss,
    &log_channels, CLOG_CONFIG_DEFAULT_KEY);
  // 设施表无效时还没有读取级别表。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_syslog_facility'", __func__);
    return r;
  }

  // 解析系统日志的级别配置，单条记录自身的优先级由调用点决定。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_syslog_level"), oss,
    &log_prios, CLOG_CONFIG_DEFAULT_KEY);
  // 级别配置解析失败时不再填写 Graylog 各表。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_syslog_level'", __func__);
    return r;
  }

  // 按通道解析是否需要创建 Graylog 输出对象。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_graylog"), oss,
    &log_to_graylog, CLOG_CONFIG_DEFAULT_KEY);
  // 开关表无效时不继续解析目的地址。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_graylog'", __func__);
    return r;
  }

  // 主机和端口分别查表，允许各自回退到默认键。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_graylog_host"), oss,
    &log_to_graylog_host, CLOG_CONFIG_DEFAULT_KEY);
  // 主机表失败时保留之前各表的解析结果并返回错误。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_graylog_host'", __func__);
    return r;
  }

  // 端口先保留字符串形式，选中具体通道后才转换成整数。
  r = get_conf_str_map_helper(
    cct->_conf.get_val<string>("clog_to_graylog_port"), oss,
    &log_to_graylog_port, CLOG_CONFIG_DEFAULT_KEY);
  // 端口表解析失败时还没有更新输出的集群和主机标识。
  if (r < 0) {
    logger().error("{} error parsing 'clog_to_graylog_port'", __func__);
    return r;
  }

  // 所有配置表均已解析，最后补齐 Graylog 使用的来源信息。
  fsid = cct->_conf.get_val<uuid_d>("fsid");
  host = cct->_conf->host;
  return 0;
}

// 通道借用父客户端，初始关闭监视器和系统日志输出。
LogChannel::LogChannel(LogClient *lc, const string &channel)
  : parent(lc), log_channel(channel), log_to_syslog(false),
    log_to_monitors(false)
{
}

// 预设设施和级别也不会自动开启对应的输出开关。
LogChannel::LogChannel(LogClient *lc, const string &channel,
                       const string &facility, const string &prio)
  : parent(lc), log_channel(channel), log_prio(prio),
    syslog_facility(facility), log_to_syslog(false),
    log_to_monitors(false)
{
}

// 客户端借用信使提供发送方身份，所有通道共享从零开始的两个序号游标。
LogClient::LogClient(crimson::net::Messenger *m,
		     logclient_flag_t flags)
  : messenger(m), is_mon(flags & FLAG_MON),
    last_log_sent(0), last_log(0)
{
}

// 切换监视器路由会影响父客户端中所有通道共用的队列。
void LogChannel::set_log_to_monitors(bool v)
{
  // 重复应用相同开关不清队列，避免丢弃尚未确认的记录。
  if (log_to_monitors != v) {
    // 改开关之前清掉整个客户端的积压项，已分配的序号仍继续递增。
    parent->reset();
    log_to_monitors = v;
  }
}

// 为当前通道选择各配置项，缺少专属值时再取默认配置。
void LogChannel::update_config(map<string,string> &log_to_monitors,
			       map<string,string> &log_to_syslog,
			       map<string,string> &log_channels,
			       map<string,string> &log_prios,
			       map<string,string> &log_to_graylog,
			       map<string,string> &log_to_graylog_host,
			       map<string,string> &log_to_graylog_port,
			       uuid_d &fsid,
			       string &host)
{
  logger().debug(
    "{} log_to_monitors {} log_to_syslog {} log_channels {} log_prios {}",
    __func__, log_to_monitors, log_to_syslog, log_channels, log_prios);
  // 开关按字符串精确匹配 true，不能把任意非空值解释为启用。
  bool to_monitors = (get_str_map_key(log_to_monitors, log_channel,
                                      &CLOG_CONFIG_DEFAULT_KEY) == "true");
  // 独立决定是否向系统日志输出。
  bool to_syslog = (get_str_map_key(log_to_syslog, log_channel,
                                    &CLOG_CONFIG_DEFAULT_KEY) == "true");
  // 设施名决定系统日志分类，级别配置另行选择。
  string syslog_facility = get_str_map_key(log_channels, log_channel,
					   &CLOG_CONFIG_DEFAULT_KEY);
  // 取出写系统日志时传给 LogEntry 的优先级参数。
  string prio = get_str_map_key(log_prios, log_channel,
				&CLOG_CONFIG_DEFAULT_KEY);
  // Graylog 有自己的开关，与是否排队给监视器无关。
  bool to_graylog = (get_str_map_key(log_to_graylog, log_channel,
				     &CLOG_CONFIG_DEFAULT_KEY) == "true");
  // 这里选的是接收端主机，后面的 host 标识日志来源。
  string graylog_host = get_str_map_key(log_to_graylog_host, log_channel,
				       &CLOG_CONFIG_DEFAULT_KEY);
  // 端口表中若连默认键也没有，查找会返回空串。
  string graylog_port_str = get_str_map_key(log_to_graylog_port, log_channel,
					    &CLOG_CONFIG_DEFAULT_KEY);
  // 无可转换数字时得到零，稍后跳过目的地址更新。
  int graylog_port = atoi(graylog_port_str.c_str());

  // 先处理可能重置共享队列的监视器开关。
  set_log_to_monitors(to_monitors);
  // 保存系统日志开关、设施与级别，实际输出时还要检查通道和级别非空。
  set_log_to_syslog(to_syslog);
  set_syslog_facility(syslog_facility);
  set_log_prio(prio);

  // 首次开启时才分配输出对象，持续开启时复用已有实例。
  if (to_graylog && !graylog) { /* should but isn't */
    graylog = seastar::make_shared<ceph::logging::Graylog>("clog");
  // 关闭后清空通道持有的引用，后续记录将跳过该目标。
  } else if (!to_graylog && graylog) { /* shouldn't but is */
    graylog = nullptr;
  }

  // 每次启用配置生效时刷新来源集群和主机，即使对象是复用的。
  if (to_graylog && graylog) {
    graylog->set_fsid(fsid);
    graylog->set_hostname(host);
  }

  // 仅在主机非空且端口非零时设置目的地，否则已有对象保留原设置。
  if (graylog && (!graylog_host.empty()) && (graylog_port != 0)) {
    graylog->set_destination(graylog_host, graylog_port);
  }

  logger().debug("{} to_monitors: {} to_syslog: {}"
	  "syslog_facility: {} prio: {} to_graylog: {} graylog_host: {}"
	  "graylog_port: {}", __func__, (to_monitors ? "true" : "false"),
	  (to_syslog ? "true" : "false"), syslog_facility, prio,
	  (to_graylog ? "true" : "false"), graylog_host, graylog_port);
}

// 将流按行拆成独立记录，使多行消息中的每条非空行各自获得序号。
void LogChannel::do_log(clog_type prio, std::stringstream& ss)
{
  // 逐次读到换行或流尾，最后一行无需以换行结束。
  while (!ss.eof()) {
    string s;
    getline(ss, s);
    // 空行不生成记录，也不消耗客户端序号。
    if (!s.empty()) {
      do_log(prio, s);
    }
  }
}

// 先写本地日志，再按通道开关把同一条集群日志分发到各目标。
void LogChannel::do_log(clog_type prio, const std::string& s)
{
  // 本地只区分错误和警告两档，集群记录仍保留调用方传入的原级别。
  if (CLOG_ERROR == prio) {
    logger().error("log {} : {}", prio, s);
  } else {
    logger().warn("log {} : {}", prio, s);
  }
  // 生成记录时一次采集时间、信使地址和身份，重发时沿用队列副本。
  LogEntry e;
  e.stamp = ceph_clock_now();
  e.addrs = parent->get_myaddrs();
  // 配置中的实体名和信使的实体标识分别填入 name 和 rank。
  e.name = parent->get_myname();
  e.rank = parent->get_myrank();
  e.prio = prio;
  e.msg = s;
  // 写入通道名，多个通道合批后仍可区分来源。
  e.channel = get_log_channel();

  // seq and who should be set for syslog/graylog/log_to_mon
  // log to monitor?
  // 开启上报才保留待确认副本，实际发包由 MonClient 发起。
  if (log_to_monitors) {
    e.seq = parent->queue(e);
  } else {
    // 只走其他输出的记录也占用序号，因此上报队列的序号可能不连续。
    e.seq = parent->get_next_seq();
  }

  // log to syslog?
  // 系统日志要求开关开启且级别和通道名都非空。
  if (do_log_to_syslog()) {
    logger().warn("{} log to syslog", __func__);
    // 用通道的级别与设施设置输出已分配序号的记录。
    e.log_to_syslog(get_log_prio(), get_syslog_facility());
  }

  // log to graylog?
  // 是否调用 Graylog 取决于输出对象是否存在。
  if (do_log_to_graylog()) {
    logger().warn("{} log to graylog", __func__);
    // 此处传入栈上记录的地址，监视器队列持有的是另一份副本。
    graylog->log_log_entry(&e);
  }
}

// 按当前会话游标构造一批消息，返回空指针表示本轮没有可发项。
MessageURef LogClient::get_mon_log_message(log_flushing_t flush_flag)
{
  // 指定 FLUSH 时先重设游标，普通定时发送则沿用上次位置。
  if (flush_flag == log_flushing_t::FLUSH) {
    // 队列为空时没有可用的首项序号。
    if (log_queue.empty()) {
      return {};
    }
    // reset session
    // 后续筛选严格大于游标，因此这里设为队首序号会跳过队首本身。
    last_log_sent = log_queue.front().seq;
  }
  // 组包和实际发送分开，MonClient 接到非空消息才调用 send_message。
  return _get_mon_log_message();
}

// 只检查是否还有未组包的条目，已组包但未确认的条目不算待发。
bool LogClient::are_pending() const
{
  return !log_queue.empty() && log_queue.back().seq > last_log_sent;
}

// 从按序保留的记录中复制一批，原队列留给确认处理。
MessageURef LogClient::_get_mon_log_message()
{
  // 即使分配过序号，队列也可能已被确认或重置清空。
  if (log_queue.empty()) {
    return {};
  }

  // only send entries that haven't been sent yet during this mon
  // session!  monclient needs to call reset_session() on mon session
  // reset for this to work right.

  // 游标已到最新分配号时无需再扫描，反过来两者不同也可能无记录可发。
  if (last_log_sent == last_log) {
    return {};
  }

  // last_log is bumped for *every* log entry, including those that are
  // not queued for the monitors (see LogChannel::do_log()), and any
  // channel sharing this LogClient may empty the queue via reset().
  // last_log - last_log_sent is therefore not a count of queued entries
  // that we have yet to send: find the first unsent entry -- if any --
  // by walking the (seq-ordered) queue instead.
  // 从队首寻找第一个严格超过游标的实际条目，跳过已组包的前缀。
  auto log_iter = std::find_if(log_queue.begin(), log_queue.end(),
			       [this](const LogEntry& e) {
				 return e.seq > last_log_sent;
			       });
  // 序号差可能全来自未上报的通道，此时无需构造空消息。
  if (log_iter == log_queue.end()) {
    return {};
  }

  // limit entries per message
  // 以剩余队列元素个数计算批量，配置上限的单位是条目。
  const int64_t num_unsent = std::distance(log_iter, log_queue.end());
  int64_t num_to_send;
  // 正上限取配置值与剩余条目数中的较小者。
  if (local_conf()->mon_client_max_log_entries_per_message > 0) {
    num_to_send = std::min(num_unsent,
		 local_conf()->mon_client_max_log_entries_per_message);
  } else {
    // 非正上限表示本次取完剩余条目。
    num_to_send = num_unsent;
  }

  logger().debug("log_queue is {} last_log {} sent {} num {} unsent {}"
		" sending {}", log_queue.size(), last_log,
		last_log_sent, log_queue.size(), num_unsent, num_to_send);
  // 待发部分必须是当前队列的一个后缀。
  ceph_assert((unsigned)num_unsent <= log_queue.size());
  std::deque<LogEntry> out_log_queue; /* will send the logs contained here */
  // 按序复制选定条数，每轮推进迭代器和发送游标。
  while (num_to_send--) {
    ceph_assert(log_iter != log_queue.end());
    // 保留原条目，直到收到覆盖其序号的累计确认或队列被重置。
    out_log_queue.push_back(*log_iter);
    // 游标在交给网络之前就已前移，不能据此推断对端已经接收。
    last_log_sent = log_iter->seq;
    logger().debug(" will send {}", *log_iter);
    ++log_iter;
  }
  
  // 将批次所有权交给带集群标识的 MLog，调用者负责后续发送。
  return crimson::make_message<MLog>(m_fsid,
				  std::move(out_log_queue));
}

// 给原记录和入队副本赋同一个序号，供多个输出目标关联。
version_t LogClient::queue(LogEntry &entry)
{
  // 先递增再复制，确保队列中保存的是分配后的序号。
  entry.seq = ++last_log;
  log_queue.push_back(entry);

  return entry.seq;
}

// 丢弃所有通道的待确认记录，同时保留序号递增历史。
void LogClient::reset()
{
  // 只要队列中还有记录就一并清除，包括已组包但未确认的前缀。
  if (log_queue.size()) {
    log_queue.clear();
  }
  // 即使原队列为空也把发送位置追到当前已分配的最大序号。
  last_log_sent = last_log;
}

// 仅领取序号，不向监视器队列插入占位项。
uint64_t LogClient::get_next_seq()
{
  return ++last_log;
}

// 从信使读取当前对外公布的地址集合。
entity_addrvec_t LogClient::get_myaddrs() const
{
  return messenger->get_myaddrs();
}

// 日志的 rank 字段使用信使提供的实体标识。
entity_name_t LogClient::get_myrank()
{
  return messenger->get_myname();
}

// 借用本分片配置里的实体名，写入记录时再复制。
const EntityName& LogClient::get_myname() const
{
  return local_conf()->name;
}

// 处理监视器的累计确认，按序移除已覆盖的前缀。
seastar::future<> LogClient::handle_log_ack(Ref<MLogAck> m)
{
  logger().debug("handle_log_ack {}", *m);

  // last 是包含在确认范围内的最后一个序号。
  version_t last = m->last;

  auto q = log_queue.begin();
  // 删除后继续检查返回的下一个迭代器，避免使用失效位置。
  while (q != log_queue.end()) {
    const LogEntry &entry(*q);
    // 第一个更大的序号及其后缀都要保留，重复的旧确认不会多删。
    if (entry.seq > last)
      break;
    logger().debug(" logged {}", entry);
    // 只移除队列副本，无需回退已组包的游标。
    q = log_queue.erase(q);
  }
  // 本地清理已结束，MonClient 的后续回调再判断是否续发。
  return seastar::now();
}

// 按名字复用同一通道对象，使已有引用共享配置变更。
LogChannelRef LogClient::create_channel(const std::string& name) {
  auto it = channels.find(name);
  // 仅首次创建时建立指向本客户端的反向借用。
  if (it == channels.end()) {
    it = channels.insert(it,
           {name, seastar::make_lw_shared<LogChannel>(this, name)});
  }
  // 返回本分片共享引用，移除名称映射不会立即销毁外部持有的通道。
  return it->second;
}

// 更新后续组包使用的集群标识，返回的就绪结果只表示本地赋值完成。
seastar::future<> LogClient::set_fsid(const uuid_d& fsid) {
  m_fsid = fsid;
  return seastar::now();
}

