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


/*

  -- Storage scheme --

  Pre-quincy:

    - LogSummary contains last N entries for every channel
    - LogSummary (as "full") written on every commit
    - LogSummary contains "keys" which LogEntryKey hash_set for the
      same set of entries (for deduping)

  Quincy+:

    - LogSummary contains, for each channel,
       - start seq
       - end seq (last written seq + 1)
    - LogSummary contains an LRUSet for tracking dups
    - LogSummary written every N commits
    - each LogEntry written in a separate key
       - "%s/%08x" % (channel, seq) -> LogEntry
    - per-commit record includes channel -> begin (trim bounds)
    - 'external_log_to' meta records version to which we have logged externally

*/



#include <boost/algorithm/string/predicate.hpp>

#include <iterator>
#include <sstream>
#include <syslog.h>

#include "LogMonitor.h"
#include "Monitor.h"
#include "MonitorDBStore.h"
#include "MonMap.h"

#include "messages/MMonCommand.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "msg/Messenger.h"
#include "common/Graylog.h"
#include "common/Journald.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "common/strtol.h"
#include "include/ceph_assert.h"
#include "include/str_list.h"
#include "include/str_map.h"
#include "include/stringify.h"
#include "include/compat.h"
#include "include/utime_fmt.h"

#define dout_subsys ceph_subsys_mon

using namespace TOPNSPC::common;
using namespace std::literals;

using std::cerr;
using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::multimap;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;

// 根据实际通道展开文件路径，使共用默认模板的通道也能分别输出。
string LogMonitor::log_channel_info::get_log_file(const string &channel)
{
  dout(25) << __func__ << " for channel '"
	   << channel << "'" << dendl;

  // 每个通道只在首次查询时展开，重载配置会清空这份缓存。
  if (expanded_log_file.count(channel) == 0) {
    string fname = expand_channel_meta(
      // 优先使用通道专属模板，缺少时仍用实际通道名替换默认模板中的占位符。
      get_str_map_key(log_file, channel, &CLOG_CONFIG_DEFAULT_KEY),
      channel);
    // 空路径也缓存，文件输出据此跳过打开操作。
    expanded_log_file[channel] = fname;

    dout(20) << __func__ << " for channel '"
	     << channel << "' expanded to '"
	     << fname << "'" << dendl;
  }
  return expanded_log_file[channel];
}


// 对可提前展开的配置表逐项替换通道名。
void LogMonitor::log_channel_info::expand_channel_meta(map<string,string> &m)
{
  dout(20) << __func__ << " expand map: " << m << dendl;
  // 每项使用自己的配置键作为替换文本，文件模板另在取用时展开。
  for (map<string,string>::iterator p = m.begin(); p != m.end(); ++p) {
    m[p->first] = expand_channel_meta(p->second, p->first);
  }
  dout(20) << __func__ << " expanded map: " << m << dendl;
}

// 替换模板中所有通道占位符，保留前后路径片段。
string LogMonitor::log_channel_info::expand_channel_meta(
    const string &input,
    const string &change_to)
{
  size_t pos = string::npos;
  string s(input);
  // 每轮从更新后的字符串中查找下一处占位符。
  while ((pos = s.find(LOG_META_CHANNEL)) != string::npos) {
    string tmp = s.substr(0, pos) + change_to;
    // 占位符不在末尾时还需接回剩余文本。
    if (pos+LOG_META_CHANNEL.length() < s.length())
      tmp += s.substr(pos+LOG_META_CHANNEL.length());
    s = tmp;
  }
  dout(20) << __func__ << " from '" << input
	   << "' to '" << s << "'" << dendl;

  return s;
}

// 从通道配置或默认项解析是否向系统日志输出。
bool LogMonitor::log_channel_info::do_log_to_syslog(const string &channel) {
  string v = get_str_map_key(log_to_syslog, channel,
                             &CLOG_CONFIG_DEFAULT_KEY);
  // We expect booleans, but they are in k/v pairs, kept
  // as strings, in 'log_to_syslog'. We must ensure
  // compatibility with existing boolean handling, and so
  // we are here using a modified version of how
  // md_config_t::set_val_raw() handles booleans. We will
  // accept both 'true' and 'false', but will also check for
  // '1' and '0'. The main distiction between this and the
  // original code is that we will assume everything not '1',
  // '0', 'true' or 'false' to be 'false'.
  bool ret = false;

  // 文本布尔值忽略大小写。
  if (boost::iequals(v, "false")) {
    ret = false;
  } else if (boost::iequals(v, "true")) {
    ret = true;
  } else {
    std::string err;
    // 其他写法按十进制严格解析，只有无错误且值为一才开启。
    int b = strict_strtol(v.c_str(), 10, &err);
    ret = (err.empty() && b == 1);
  }

  return ret;
}

// 按通道延迟创建并复用外部日志发送对象。
ceph::logging::Graylog::Ref LogMonitor::log_channel_info::get_graylog(
    const string &channel)
{
  dout(25) << __func__ << " for channel '"
	   << channel << "'" << dendl;

  // 缓存未命中才读取目标配置，重载后按新配置重新创建。
  if (graylogs.count(channel) == 0) {
    auto graylog(std::make_shared<ceph::logging::Graylog>("mon"));

    // 为发送的日志附上本集群和本机身份。
    graylog->set_fsid(g_conf().get_val<uuid_d>("fsid"));
    graylog->set_hostname(g_conf()->host);
    // 主机和端口分别回退到默认配置，端口字符串在这里转为整数。
    graylog->set_destination(get_str_map_key(log_to_graylog_host, channel,
					     &CLOG_CONFIG_DEFAULT_KEY),
			     atoi(get_str_map_key(log_to_graylog_port, channel,
						  &CLOG_CONFIG_DEFAULT_KEY).c_str()));

    // 缓存共享引用，后续同通道条目复用同一目标。
    graylogs[channel] = graylog;
    dout(20) << __func__ << " for channel '"
	     << channel << "' to graylog host '"
	     << log_to_graylog_host[channel] << ":"
	     << log_to_graylog_port[channel]
	     << "'" << dendl;
  }
  return graylogs[channel];
}

// 启用 journald 的通道共享一个输出对象。
ceph::logging::JournaldClusterLogger &LogMonitor::log_channel_info::get_journald()
{
  dout(25) << __func__ << dendl;

  // 第一次实际输出时才分配，配置清空后可重新创建。
  if (!journald) {
    journald = std::make_unique<ceph::logging::JournaldClusterLogger>();
  }
  return *journald;
}

// 重载前丢弃旧配置和派生缓存，已打开的文件由外层单独关闭。
void LogMonitor::log_channel_info::clear()
{
  log_to_syslog.clear();
  syslog_facility.clear();
  // 路径模板改变后，之前按通道展开的结果也必须失效。
  log_file.clear();
  expanded_log_file.clear();
  log_level.clear();
  log_to_graylog.clear();
  log_to_graylog_host.clear();
  log_to_graylog_port.clear();
  log_to_journald.clear();
  // 释放缓存中的发送对象，避免继续沿用旧目标。
  graylogs.clear();
  journald.reset();
}

// 通道配置初始为空，服务初始化时才解析配置。
LogMonitor::log_channel_info::log_channel_info() = default;
// 在输出对象类型完整的位置析构通道缓存。
LogMonitor::log_channel_info::~log_channel_info() = default;


#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, get_last_committed())
static ostream& _prefix(std::ostream *_dout, Monitor &mon, version_t v) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").log v" << v << " ";
}

ostream& operator<<(ostream &out, const LogMonitor &pm)
{
  return out << "log";
}

/*
 Tick function to update the map based on performance every N seconds
*/

// 周期入口不推进日志版本，摘要更新由共识刷新驱动。
void LogMonitor::tick() 
{
  if (!is_active()) return;

  dout(10) << *this << dendl;

}

// 在集群首次创建时为初始提案加入一条建库记录。
void LogMonitor::create_initial()
{
  dout(10) << "create_initial -- creating initial map" << dendl;
  LogEntry e;
  // 用本监视器的名称、编号和监听地址标识记录来源。
  e.name = g_conf()->name;
  e.rank = entity_name_t::MON(mon.rank);
  e.addrs = mon.messenger->get_myaddrs();
  // 创建时间也作为待提交队列中的排序依据。
  e.stamp = ceph_clock_now();
  // 把建库事件归入集群通道，按信息级别参与订阅筛选。
  e.prio = CLOG_INFO;
  e.channel = CLOG_CHANNEL_CLUSTER;
  std::stringstream ss;
  // 消息带上集群标识，便于区分不同集群的起始记录。
  ss << "mkfs " << mon.monmap->get_fsid();
  e.msg = ss.str();
  // 此条由监视器生成，不占用客户端上报序号。
  e.seq = 0;
  // 先加入待提交批次，订阅者只能从已提交增量中读到它。
  pending_log.insert(pair<utime_t,LogEntry>(e.stamp, e));
}

// 从最近的完整摘要和后续增量恢复日志状态，再通知订阅者。
void LogMonitor::update_from_paxos(bool *need_bootstrap)
{
  dout(10) << __func__ << dendl;
  // 固定本轮要追到的日志服务版本，通道条目序号另行维护。
  version_t version = get_last_committed();
  dout(10) << __func__ << " version " << version
           << " summary v " << summary.version << dendl;

  // 先补到现有摘要的位置，即使摘要没有变化，本机输出仍可能落后。
  log_external_backlog();

  // 摘要已追平时不重复应用条目或扫描订阅。
  if (version == summary.version)
    return;
  // 本地摘要不能领先于服务提交记录。
  ceph_assert(version >= summary.version);

  // 查找可用的完整摘要，缩短重放区间。
  version_t latest_full = get_version_latest_full();
  dout(10) << __func__ << " latest full " << latest_full << dendl;
  // 零表示没有快照，旧快照也不能覆盖较新的内存状态。
  if ((latest_full > 0) && (latest_full > summary.version)) {
    bufferlist latest_bl;
    // 已发布的快照索引必须指向非空内容。
    get_version_full(latest_full, latest_bl);
    ceph_assert(latest_bl.length() != 0);
    dout(7) << __func__ << " loading summary e" << latest_full << dendl;
    auto p = latest_bl.cbegin();
    // 用快照内的版本确定下一条待读增量。
    decode(summary, p);
    dout(7) << __func__ << " loaded summary e" << summary.version << dendl;
  }

  // walk through incrementals
  // 每轮只应用紧邻摘要的下一版，直到赶上提交上界。
  while (version > summary.version) {
    bufferlist bl;
    // 保留区间内缺版或空记录都会触发断言，不能跳过后继续计数。
    int err = get_version(summary.version+1, bl);
    ceph_assert(err == 0);
    ceph_assert(bl.length());

    auto p = bl.cbegin();
    __u8 struct_v;
    // 首字节区分旧式连续条目和带条数及裁剪边界的新格式。
    decode(struct_v, p);
    if (struct_v == 1) {
      // legacy pre-quincy commits
      // 旧格式没有条数，需一直读到缓冲区末尾。
      while (!p.end()) {
	LogEntry le;
	le.decode(p);
	dout(7) << "update_from_paxos applying incremental log "
		<< summary.version+1 <<  " " << le << dendl;
	// 同步维护旧版的分通道尾部列表和去重键集合。
	summary.add_legacy(le);
      }
    } else {
      uint32_t num;
      // 新格式先取条数，避免把末尾的通道裁剪表误解成日志。
      decode(num, p);
      // 每读出一条就更新其所属通道和最近上报记录。
      while (num--) {
	LogEntry le;
	le.decode(p);
	dout(7) << "update_from_paxos applying incremental log "
		<< summary.version+1 <<  " " << le << dendl;
	// 去重键由来源、时间戳和发送序号组成。
	summary.recent_keys.insert(le.key());
	// 后边界指向下一可用序号，每应用一条向后移动一次。
	summary.channel_info[le.channel].second++;
	// we may have logged past the (persisted) summary in a prior quorum
	// 这里比较的是本轮目标版本和本机输出进度，循环内各版共用这一判断。
	if (version > external_log_to) {
	  // 对外输出不参与共识，应与下面的订阅发送分开看。
	  log_external(le);
	}
      }
      map<string,version_t> prune_channels_to;
      // 读完条目才到达本批持久化的各通道新起点。
      decode(prune_channels_to, p);
      // 只更新本批发生裁剪的通道，其他通道保留原起点。
      for (auto& [channel, prune_to] : prune_channels_to) {
	dout(20) << __func__ << " channel " << channel
		 << " pruned to " << prune_to << dendl;
	// 起点指向仍保留的第一条，之前的独立键已随事务删除。
	summary.channel_info[channel].first = prune_to;
      }
      // zero out pre-quincy fields (encode_pending needs this to reliably detect
      // upgrade)
      // 清空旧式尾部及其索引，避免下一次提案再次迁移旧条目。
      summary.tail_by_channel.clear();
      summary.keys.clear();
    }

    // 一批条目和裁剪边界都应用完才推进一版。
    summary.version++;
    // 按条数约束旧式通道尾部和新式最近键集合，去重范围有限。
    summary.prune(g_conf()->mon_log_max_summary);
  }
  dout(10) << " summary.channel_info " << summary.channel_info << dendl;
  // 记录本机已处理到的版本，不代表各外部目标都成功接收。
  external_log_to = version;
  // 进度另写本机元数据，此处没有依据写入返回值重试。
  mon.store->write_meta("external_log_to", stringify(external_log_to));

  // 在完整应用本轮版本后按每个订阅的起点发送增量。
  check_subs();
}

// 将已提交条目按通道配置分发到本机启用的外部目标。
void LogMonitor::log_external(const LogEntry& le)
{
  string channel = le.channel;
  // 兼容不带通道名的旧条目，按集群通道查找配置。
  if (channel.empty()) { // keep retrocompatibility
    channel = CLOG_CHANNEL_CLUSTER;
  }

  // 所有外部目标共用这一严重程度门槛，订阅筛选另用订阅名中的级别。
  string level = channels.get_log_level(channel);
  if (int log_level = LogEntry::str_to_level(level);log_level > le.prio) {
    // Do not log LogEntry to any external entity if le.prio is
    // less than channel log level.
    return;
  }

  // 此处直接写标准错误，末尾还有一次独立的格式化输出。
  if (g_conf().get_val<bool>("mon_cluster_log_to_stderr")) {
    cerr << channel << " " << le << std::endl;
  }

  // 各输出目标独立启用，系统日志配置不全不阻断后续目标。
  if (channels.do_log_to_syslog(channel)) {
    string facility = channels.get_facility(channel);
    // 缺少级别或设施时跳过本次系统日志调用。
    if (level.empty() || facility.empty()) {
      derr << __func__ << " unable to log to syslog -- level or facility"
	   << " not defined (level: " << level << ", facility: "
	   << facility << ")" << dendl;
    } else {
      // 交给条目对象按指定设施和级别写入系统日志。
      le.log_to_syslog(level, facility);
    }
  }

  // 仅为开启远程输出的通道获取发送对象。
  if (channels.do_log_to_graylog(channel)) {
    // 持有共享引用期间将当前条目交给远程输出对象。
    ceph::logging::Graylog::Ref graylog = channels.get_graylog(channel);
    if (graylog) {
      graylog->log_log_entry(&le);
    }
    dout(7) << "graylog: " << channel << " " << graylog
	    << " host:" << channels.log_to_graylog_host << dendl;
  }

  // 按通道开关决定是否将条目交给本机 journald。
  if (channels.do_log_to_journald(channel)) {
    auto &journald = channels.get_journald();
    journald.log_log_entry(le);
    dout(7) << "journald: " << channel << dendl;
  }

  bool do_stderr = g_conf().get_val<bool>("mon_cluster_log_to_stderr");
  int fd = -1;
  // 文件输出关闭时保留轮转标记，等下一次进入文件路径再处理。
  if (g_conf()->mon_cluster_log_to_file) {
    // 原子交换同时取走并清除轮转请求，之后到达的新请求仍会保留。
    if (this->log_rotated.exchange(false)) {
      // 轮转针对所有缓存的通道文件，当前通道随后按路径重新打开。
      this->log_external_close_fds();
    }

    // 按通道复用描述符，避免每条日志都打开文件。
    auto p = channel_fds.find(channel);
    // 首次写入或旧描述符已失效时才解析实际路径。
    if (p == channel_fds.end()) {
      string log_file = channels.get_log_file(channel);
      dout(20) << __func__ << " logging for channel '" << channel
	       << "' to file '" << log_file << "'" << dendl;
      // 空路径禁用该通道的文件输出。
      if (!log_file.empty()) {
	// 以追加模式打开，新建时只向所有者授予读写权限，并避免跨程序执行继承。
	fd = ::open(log_file.c_str(), O_WRONLY|O_APPEND|O_CREAT|O_CLOEXEC, 0600);
	// 打开失败不缓存负描述符，下条日志还会尝试打开。
	if (fd < 0) {
	  int err = -errno;
	  dout(1) << "unable to write to '" << log_file << "' for channel '"
		  << channel << "': " << cpp_strerror(err) << dendl;
	} else {
	  // 只缓存有效描述符供同一通道后续追加。
	  channel_fds[channel] = fd;
	}
      }
    } else {
      // 命中缓存时直接沿用上次打开的文件。
      fd = p->second;
    }
  }
  // 有文本输出目标才把本条日志连同行尾写入复用缓冲区。
  if (do_stderr || fd >= 0) {
    fmt::format_to(std::back_inserter(log_buffer), "{}\n", le);

    if (fd >= 0) {
      // 按已格式化的字节数写入文件，这里没有请求同步刷盘。
      int err = safe_write(fd, log_buffer.data(), log_buffer.size());
      // 写入失败时放弃该描述符，本条不会在此重写。
      if (err < 0) {
	dout(1) << "error writing to '" << channels.get_log_file(channel)
		<< "' for channel '" << channel
		<< ": " << cpp_strerror(err) << dendl;
	// 先关闭再移除缓存，使下一条可重新打开路径。
	::close(fd);
	channel_fds.erase(channel);
      }
    }

    // 标准错误输出不依赖文件写入是否成功。
    if (do_stderr) {
      fmt::print(std::cerr, "{} {}", channel, std::string_view(log_buffer.data(), log_buffer.size()));
    }

    // 清空已使用的内容，防止下一条重复附带本条文字。
    log_buffer.clear();
  }
}

// 轮转或配置更新时关闭所有通道当前持有的文件。
void LogMonitor::log_external_close_fds()
{
  // 遍历整张描述符表，只关闭有效句柄。
  for (auto& [channel, fd] : channel_fds) {
    if (fd >= 0) {
      dout(10) << __func__ << " closing " << channel << " (" << fd << ")" << dendl;
      ::close(fd);
    }
  }
  // 清除映射，避免后续写入复用已经关闭的编号。
  channel_fds.clear();
}

// 按本机保存的进度补发旧摘要覆盖的日志。
/// catch external logs up to summary.version
void LogMonitor::log_external_backlog()
{
  // 内存进度为零时尝试读取本机上次记录的版本。
  if (!external_log_to) {
    std::string cur_str;
    int r = mon.store->read_meta("external_log_to", &cur_str);
    // 元数据存在时按无符号整数恢复，后续从其下一版读取。
    if (r == 0) {
      external_log_to = std::stoull(cur_str);
      dout(10) << __func__ << " initialized external_log_to = " << external_log_to
	       << " (recorded log_to position)" << dendl;
    } else {
      // pre-quincy, we assumed that anything through summary.version was
      // logged externally.
      // 只允许记录缺失这一兼容情形，此时假定旧摘要范围已输出。
      ceph_assert(r == -ENOENT);
      external_log_to = summary.version;
      dout(10) << __func__ << " initialized external_log_to = " << external_log_to
	       << " (summary v " << summary.version << ")" << dendl;
    }
  }
  // we may have logged ahead of summary.version, but never ahead of paxos
  // 本机重建后若进度超过共识记录，先退回当前提交上界。
  if (external_log_to > get_last_committed()) {
    derr << __func__ << " rewinding external_log_to from " << external_log_to
	 << " -> " << get_last_committed() << " (sync_force? mon rebuild?)" << dendl;
    external_log_to = get_last_committed();
  }
  // 已覆盖现有摘要时无需补发，即使后面还有新版本要应用。
  if (external_log_to >= summary.version) {
    return;
  }
  // 进度落到裁剪范围外时移到首个保留版本，下面从它的下一版开始。
  if (auto first = get_first_committed(); external_log_to < first) {
    derr << __func__ << " local logs at " << external_log_to
	 << ", skipping to " << first << dendl;
    external_log_to = first;
    // FIXME: write marker in each channel log file?
  }
  // 每消费一整版才推进输出进度，终点是进入刷新时的摘要版本。
  for (; external_log_to < summary.version; ++external_log_to) {
    bufferlist bl;
    // 下一版必须存在且非空，缺失时不会静默跳过。
    int err = get_version(external_log_to+1, bl);
    ceph_assert(err == 0);
    ceph_assert(bl.length());
    auto p = bl.cbegin();
    __u8 v;
    decode(v, p);
    // 负二代表旧格式按缓冲区末尾终止，新格式用显式条数。
    int32_t num = -2;
    if (v >= 2) {
      decode(num, p);
    }
    // 按格式逐条读取，跳过新格式末尾不需要对外输出的裁剪信息。
    while ((num == -2 && !p.end()) || (num >= 0 && num--)) {
      LogEntry le;
      le.decode(p);
      // 补发也经过当前通道的级别和目标配置。
      log_external(le);
    }
  }
  // 整段补发结束后才保存进度，中途退出可能再次处理同一段。
  mon.store->write_meta("external_log_to", stringify(external_log_to));
}

// 开始新一轮提案时同步重置排序队列和批内去重集合。
void LogMonitor::create_pending()
{
  pending_log.clear();
  // 保留已提交摘要中的去重信息，只清除上批暂存键。
  pending_keys.clear();
  dout(10) << "create_pending v " << (get_last_committed() + 1) << dendl;
}

// 把通道名和通道内序号追加成独立条目的存储键。
void LogMonitor::generate_logentry_key(
  const std::string& channel,
  version_t v,
  std::string *out)
{
  // 通道前缀隔离不同通道中相同的序号。
  out->append(channel);
  out->append("/");
  char vs[10];
  // 序号以十六进制输出，最少补到八位，缓冲区最多容纳九位和结束符。
  snprintf(vs, sizeof(vs), "%08llx", (unsigned long long)v);
  out->append(vs);
}

// 将日志增量、独立条目和裁剪操作合并到调用方提供的事务。
void LogMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  // 一批共用一个日志服务版本，与通道内逐条递增的序号分开。
  version_t version = get_last_committed() + 1;
  bufferlist bl;
  dout(10) << __func__ << " v" << version << dendl;

  // 按监视器映射规定的最低发行版选择兼容的增量格式。
  if (mon.monmap->min_mon_release < ceph_release_t::quincy) {
    // legacy encoding for pre-quincy quorum
    __u8 struct_v = 1;
    encode(struct_v, bl);
    // 旧格式按时间戳顺序连续编码，读取方靠缓冲区末尾判断结束。
    for (auto& p : pending_log) {
      // 使用参与共识的监视器共同支持的特性编码条目。
      p.second.encode(bl, mon.get_quorum_con_features());
    }
    // 旧格式只写版本增量和提交标记，不建立每条日志的独立键。
    put_version(t, version, bl);
    put_last_committed(t, version);
    return;
  }
  
  // 新格式的版本字节告诉读取方还需解析条数和裁剪表。
  __u8 struct_v = 2;
  encode(struct_v, bl);

  // first commit after upgrading to quincy?
  // 仍有旧摘要尾部说明需要把其中保留的条目迁入新格式。
  if (!summary.tail_by_channel.empty()) {
    // include past log entries
    // 遍历旧摘要各通道，把历史条目按时间戳混入本批。
    for (auto& p : summary.tail_by_channel) {
      for (auto& q : p.second) {
	pending_log.emplace(make_pair(q.second.stamp, q.second));
      }
    }
  }

  // record new entries
  // 用摘要副本分配序号，避免在提交前改变对读者可见的边界。
  auto pending_channel_info = summary.channel_info;
  // 条数包含刚迁入的历史记录，解码端据此找到末尾裁剪表。
  uint32_t num = pending_log.size();
  encode(num, bl);
  dout(20) << __func__ << " writing " << num << " entries" << dendl;
  // 按时间戳依次写条目，相同时间戳可以保留多条。
  for (auto& p : pending_log) {
    bufferlist ebl;
    // 单独编码一次，供通道查询和版本重放共用。
    p.second.encode(ebl, mon.get_quorum_con_features());

    // 新通道的边界从零开始，已有通道从原来的尾端继续。
    auto& bounds = pending_channel_info[p.second.channel];
    // 先取当前尾端作为条目序号，再推进下一个可用位置。
    version_t v = bounds.second++;
    std::string key;
    // 独立键按通道和序号定位，供按通道读取与裁剪。
    generate_logentry_key(p.second.channel, v, &key);
    // 将单条记录加入事务，尚未发布新的摘要范围。
    t->put(get_service_name(), key, ebl);
    
    // 把同一份编码追加到版本增量，订阅重放无需逐键查询。
    bl.claim_append(ebl);
  }

  // prune log entries?
  map<string,version_t> prune_channels_to;
  // 裁剪依据是提交前的摘要范围，本批新增导致的超限不会在这里计入。
  for (auto& [channel, info] : summary.channel_info) {
    // 每个通道独立按保留条数判断，等于上限时无需删除。
    if (info.second - info.first > g_conf()->mon_log_max) {
      const version_t from = info.first;
      // 从旧尾端倒推新的首条保留序号。
      const version_t to = info.second - g_conf()->mon_log_max;
      dout(10) << __func__ << " pruning channel " << channel
	       << " " << from << " -> " << to << dendl;
      // 把新起点记入增量，其他监视器重放时据此更新摘要。
      prune_channels_to[channel] = to;
      pending_channel_info[channel].first = to;
      // 删除从旧起点到新起点之前的独立键，保留新起点本身。
      for (version_t v = from; v < to; ++v) {
	std::string key;
	// 用与写入完全相同的键格式定位待删除条目。
	generate_logentry_key(channel, v, &key);
	t->erase(get_service_name(), key);
      }
    }
  }
  dout(20) << __func__ << " prune_channels_to " << prune_channels_to << dendl;
  // 即使没有通道被裁剪也写入空表，保证解码布局一致。
  encode(prune_channels_to, bl);

  // 版本增量和提交标记与上述逐条变更共用同一事务。
  put_version(t, version, bl);
  put_last_committed(t, version);
}

// 判断本次提案前是否应保存当前已提交摘要。
bool LogMonitor::should_stash_full()
{
  // 旧格式每次都保存摘要，升级后才按版本间隔保存。
  if (mon.monmap->min_mon_release < ceph_release_t::quincy) {
    // commit a LogSummary on every commit
    return true;
  }

  // store periodic summary
  // 用日志历史保留版本数限制快照间隔，避免间隔配置过大。
  auto period = std::min<uint64_t>(
    g_conf()->mon_log_full_interval,
    g_conf()->mon_max_log_epochs
    );
  // 版本差必须严格超过间隔，刚好相等时仍不保存。
  return (get_last_committed() - get_version_latest_full() > period);
}


// 保存提案前的完整摘要，用于恢复时跳过更早的增量。
void LogMonitor::encode_full(MonitorDBStore::TransactionRef t)
{
  dout(10) << __func__ << " log v " << summary.version << dendl;
  // 要求摘要已追平当前提交号，不能把未应用的版本标作快照。
  ceph_assert(get_last_committed() == summary.version);

  bufferlist summary_bl;
  // 使用参与共识的监视器共同支持的特性序列化摘要。
  encode(summary, summary_bl, mon.get_quorum_con_features());

  // 摘要内容和指向它的最新版本索引一起写入事务。
  put_version_full(t, summary.version, summary_bl);
  put_version_latest_full(t, summary.version);
}

// 计算按服务版本裁剪的边界，独立于按通道条数删除日志键。
version_t LogMonitor::get_trim_to() const
{
  // 只有领导者提出历史裁剪，其他监视器返回零。
  if (!mon.is_leader())
    return 0;

  unsigned max = g_conf()->mon_max_log_epochs;
  version_t version = get_last_committed();
  // 超过保留版本数才作减法，否则保持现有历史。
  if (version > max)
    return version - max;
  return 0;
}

// 区分监视器命令与批量日志上报，能就地结束时阻止继续转发。
bool LogMonitor::preprocess_query(MonOpRequestRef op)
{
  op->mark_logmon_event("preprocess_query");
  auto m = op->get_req<PaxosServiceMessage>();
  dout(10) << "preprocess_query " << *m << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 命令预处理返回假才需进入领导者写路径。
      return preprocess_command(op);
    // 参数类型错误立即答复，避免生成无效的日志条目。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

  case MSG_LOG:
    // 对发送方权限和已提交重复项的检查可在转发前完成。
    return preprocess_log(op);

  default:
    // 其他消息类型违反本服务的分派约定。
    ceph_abort();
    return true;
  }
}

// 在可写领导者上分别准备命令写入和批量日志提案。
bool LogMonitor::prepare_update(MonOpRequestRef op)
{
  op->mark_logmon_event("prepare_update");
  auto m = op->get_req<PaxosServiceMessage>();
  dout(10) << "prepare_update " << *m << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 命令成功后由命令回调答复，批量上报则使用序号确认。
      return prepare_command(op);
    // 参数异常已直接答复，但返回真仍会让基类评估提案条件。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  case MSG_LOG:
    // 批量上报需在领导者再次检查集群身份和批内重复项。
    return prepare_log(op);
  default:
    // 未知消息不能作为日志提案编码。
    ceph_abort();
    return false;
  }
}

// 过滤没有写权限或整批都已出现在摘要中的上报。
bool LogMonitor::preprocess_log(MonOpRequestRef op)
{
  op->mark_logmon_event("preprocess_log");
  auto m = op->get_req<MLog>();
  dout(10) << "preprocess_log " << *m << " from " << m->get_orig_source() << dendl;
  int num_new = 0;

  MonSession *session = op->get_session();
  // 缺少会话时也跳到公共出口，但下游 no_reply 会访问会话的代理连接。
  if (!session)
    goto done;
  // 要求日志服务写权限，订阅读权限不足以提交日志。
  if (!session->is_capable("log", MON_CAP_W)) {
    dout(0) << "preprocess_log got MLog from entity with insufficient privileges "
	    << session->caps << dendl;
    goto done;
  }
  
  // 遍历本次上报，仅统计摘要去重窗口之外的条目。
  for (auto p = m->entries.begin();
       p != m->entries.end();
       ++p) {
    // 此时还没检查领导者的待提交集合，计数只用于判断是否继续。
    if (!summary.contains(p->key()))
      num_new++;
  }
  // 空批次或全为已知条目都不进入准备阶段。
  if (!num_new) {
    dout(10) << "  nothing new" << dendl;
    goto done;
  }

  // 至少一条可能为新记录，交给基类转发或等待可写。
  return false;

 done:
  // 不发日志序号确认，代理转发的请求仍需用空路由消息收尾。
  mon.no_reply(op);
  return true;
}

// 保持原上报请求直到提交等待结束，以便从原始批次取确认序号。
struct LogMonitor::C_Log : public C_MonOp {
  // 服务指针用于回调，原请求引用由基类持有。
  LogMonitor *logmon;
  C_Log(LogMonitor *p, MonOpRequestRef o) :
    C_MonOp(o), logmon(p) {}
  // 基类记录完成状态后把原返回码传到这里。
  void _finish(int r) override {
    // 这里只对取消直接返回，收到 EAGAIN 也会继续走确认路径。
    if (r == -ECANCELED) {
      return;
    }
    // 使用原始消息完成应答，不从排序后的待提交队列取序号。
    logmon->_updated_log(op);
  }
};

// 校验集群身份并合并批量上报，把确认推迟到等待回调执行。
bool LogMonitor::prepare_log(MonOpRequestRef op) 
{
  op->mark_logmon_event("prepare_log");
  auto m = op->get_req<MLog>();
  dout(10) << "prepare_log " << *m << " from " << m->get_orig_source() << dendl;

  // 集群标识不符时既不写队列也不登记确认回调。
  if (m->fsid != mon.monmap->fsid) {
    dout(0) << "handle_log on fsid " << m->fsid << " != " << mon.monmap->fsid 
	    << dendl;
    mon.no_reply(op);
    return false;
  }

  // 逐条复核，因为预处理只保证整批中曾有候选新记录。
  for (auto p = m->entries.begin();
       p != m->entries.end();
       ++p) {
    dout(10) << " logging " << *p << dendl;
    // 同时排除摘要中已知的条目和本轮已暂存的条目。
    if (!summary.contains(p->key()) &&
	!pending_keys.count(p->key())) {
      // 先登记去重键，让同一消息中的后续副本也能被识别。
      pending_keys.insert(p->key());
      // 时间戳决定编码顺序，同时间的不同记录不会相互覆盖。
      pending_log.insert(pair<utime_t,LogEntry>(p->stamp, *p));
    }
  }
  // 即使候选项都已在本批暂存，仍为这次上报登记独立确认。
  wait_for_commit(op, new C_Log(this, op));
  return true;
}

// 按发送方批次的最后一个序号确认，供日志客户端清理发送队列。
void LogMonitor::_updated_log(MonOpRequestRef op)
{
  auto m = op->get_req<MLog>();
  dout(7) << "_updated_log for " << m->get_orig_source_inst() << dendl;
  // 预处理已排除空批次，客户端据此移除不大于该序号的队首记录。
  mon.send_reply(op, new MLogAck(m->fsid, m->entries.rbegin()->seq));
}

// 根据待提交条数决定是否跳过基类的合批延迟。
bool LogMonitor::should_propose(double& delay)
{
  // commit now if we have a lot of pending events
  // 正阈值达到时保留分派方初始化的零秒延迟，立即请求提案。
  if (g_conf()->mon_max_log_entries_per_event > 0 &&
      pending_log.size() >= (unsigned)g_conf()->mon_max_log_entries_per_event)
    return true;

  // otherwise fall back to generic policy
  // 阈值未启用或尚未达到时，基类按启动阶段和最近提交时间计算等待秒数。
  return PaxosService::should_propose(delay);
}


// 先校验命令和会话，未在此处答复的写入继续走准备阶段。
bool LogMonitor::preprocess_command(MonOpRequestRef op)
{
  op->mark_logmon_event("preprocess_command");
  auto m = op->get_req<MMonCommand>();
  int r = -EINVAL;
  bufferlist rdata;
  stringstream ss;

  cmdmap_t cmdmap;
  // 解析失败立即返回原因，避免进入后续提案。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }
  MonSession *session = op->get_session();
  // 没有会话时明确返回拒绝访问，与批量上报的无应答路径不同。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  if (prefix == "log last") {
    int64_t num = 20;
    cmd_getval(cmdmap, "num", num);
    if (f) {
      f->open_array_section("tail");
    }

    std::string level_str;
    clog_type level;
    if (cmd_getval(cmdmap, "level", level_str)) {
      level = LogEntry::str_to_level(level_str);
      if (level == CLOG_UNKNOWN) {
        ss << "Invalid severity '" << level_str << "'";
        mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
        return true;
      }
    } else {
      level = CLOG_INFO;
    }

    std::string channel;
    if (!cmd_getval(cmdmap, "channel", channel)) {
      channel = CLOG_CHANNEL_DEFAULT;
    }

    // We'll apply this twice, once while counting out lines
    // and once while outputting them.
    auto match = [level](const LogEntry &entry) {
      return entry.prio >= level;
    };

    ostringstream ss;
    if (!summary.tail_by_channel.empty()) {
      // pre-quincy compat
      // Decrement operation that sets to container end when hitting rbegin
      if (channel == "*") {
	list<LogEntry> full_tail;
	summary.build_ordered_tail_legacy(&full_tail);
	auto rp = full_tail.rbegin();
	for (; num > 0 && rp != full_tail.rend(); ++rp) {
	  if (match(*rp)) {
	    num--;
	  }
	}
	if (rp == full_tail.rend()) {
	  --rp;
	}

	// Decrement a reverse iterator such that going past rbegin()
	// sets it to rend().  This is for writing a for() loop that
	// goes up to (and including) rbegin()
	auto dec = [&rp, &full_tail] () {
		     if (rp == full_tail.rbegin()) {
		       rp = full_tail.rend();
		     } else {
		       --rp;
		     }
		   };

	// Move forward to the end of the container (decrement the reverse
	// iterator).
	for (; rp != full_tail.rend(); dec()) {
	  if (!match(*rp)) {
	    continue;
	  }
	  if (f) {
	    f->dump_object("entry", *rp);
	  } else {
	    ss << *rp << "\n";
	  }
	}
      } else {
	auto p = summary.tail_by_channel.find(channel);
	if (p != summary.tail_by_channel.end()) {
	  auto rp = p->second.rbegin();
	  for (; num > 0 && rp != p->second.rend(); ++rp) {
	    if (match(rp->second)) {
	      num--;
	    }
	  }
	  if (rp == p->second.rend()) {
	    --rp;
	  }

	  // Decrement a reverse iterator such that going past rbegin()
	  // sets it to rend().  This is for writing a for() loop that
	  // goes up to (and including) rbegin()
	  auto dec = [&rp, &p] () {
		       if (rp == p->second.rbegin()) {
			 rp = p->second.rend();
		       } else {
			 --rp;
		       }
		     };
	  
	  // Move forward to the end of the container (decrement the reverse
	  // iterator).
	  for (; rp != p->second.rend(); dec()) {
	    if (!match(rp->second)) {
	      continue;
	    }
	    if (f) {
	      f->dump_object("entry", rp->second);
	    } else {
	      ss << rp->second << "\n";
	    }
	  }
	}
      }
    } else {
      // quincy+
      if (channel == "*") {
	// tail all channels; we need to mix by timestamp
	multimap<utime_t,LogEntry> entries;  // merge+sort all channels by timestamp
	for (auto& p : summary.channel_info) {
	  version_t from = p.second.first;
	  version_t to = p.second.second;
	  version_t start;
	  if (to > (version_t)num) {
	    start = std::max(to - num, from);
	  } else {
	    start = from;
	  }
	  dout(10) << __func__ << " channel " << p.first
		   << " from " << from << " to " << to << dendl;
	  for (version_t v = start; v < to; ++v) {
	    bufferlist ebl;
	    string key;
	    generate_logentry_key(p.first, v, &key);
	    int r = mon.store->get(get_service_name(), key, ebl);
	    if (r < 0) {
	      derr << __func__ << " missing key " << key << dendl;
	      continue;
	    }
	    LogEntry le;
	    auto p = ebl.cbegin();
	    decode(le, p);
	    entries.insert(make_pair(le.stamp, le));
	  }
	}
	while ((int)entries.size() > num) {
	  entries.erase(entries.begin());
	}
	for (auto& p : entries) {
	  if (!match(p.second)) {
	    continue;
	  }
	  if (f) {
	    f->dump_object("entry", p.second);
	  } else {
	    ss << p.second << "\n";
	  }
	}
      } else {
	// tail one channel
	auto p = summary.channel_info.find(channel);
	if (p != summary.channel_info.end()) {
	  version_t from = p->second.first;
	  version_t to = p->second.second;
	  version_t start;
	  if (to > (version_t)num) {
	    start = std::max(to - num, from);
	  } else {
	    start = from;
	  }
	  dout(10) << __func__ << " from " << from << " to " << to << dendl;
	  for (version_t v = start; v < to; ++v) {
	    bufferlist ebl;
	    string key;
	    generate_logentry_key(channel, v, &key);
	    int r = mon.store->get(get_service_name(), key, ebl);
	    if (r < 0) {
	      derr << __func__ << " missing key " << key << dendl;
	      continue;
	    }
	    LogEntry le;
	    auto p = ebl.cbegin();
	    decode(le, p);
	    if (match(le)) {
	      if (f) {
	        f->dump_object("entry", le);
	      } else {
	        ss << le << "\n";
	      }
	    }
	  }
	}
      }
    }
    if (f) {
      f->close_section();
      f->flush(rdata);
    } else {
      rdata.append(ss.str());
    }
    r = 0;
  } else {
    // 未被读命令消费的请求交回基类检查领导权。
    return false;
  }

  string rs;
  getline(ss, rs);
  mon.reply_command(op, r, rs, rdata, get_last_committed());
  return true;
}


// 将日志写命令构造成一条记录并等待服务版本推进。
bool LogMonitor::prepare_command(MonOpRequestRef op)
{
  op->mark_logmon_event("prepare_command");
  auto m = op->get_req<MMonCommand>();
  stringstream ss;
  string rs;
  int err = -EINVAL;

  cmdmap_t cmdmap;
  // 准备阶段重新解析原始命令，失败时直接报告原因。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    // ss has reason for failure
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  MonSession *session = op->get_session();
  // 缺失会话就无法确定日志作者，拒绝写入。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", get_last_committed());
    return true;
  }

  // 只将写日志命令转换成待提交条目。
  if (prefix == "log") {
    vector<string> logtext;
    cmd_getval(cmdmap, "logtext", logtext);
    LogEntry le;
    // 使用原始来源和会话身份，避免把转发监视器记作作者。
    le.rank = m->get_orig_source();
    le.addrs.v.push_back(m->get_orig_source_addr());
    le.name = session->entity_name;
    // 用消息接收时间排序，命令生成的条目固定使用序号零。
    le.stamp = m->get_recv_stamp();
    le.seq = 0;
    // 未指定严重程度时按信息级别记入默认通道。
    string level_str = cmd_getval_or<string>(cmdmap, "level", "info");
    le.prio = LogEntry::str_to_level(level_str);
    le.channel = CLOG_CHANNEL_DEFAULT;
    // 将分词后的命令参数用空格拼回日志正文。
    le.msg = str_join(logtext, " ");
    // 记录去重键但不检查插入结果，命令路径仍会将条目入队。
    pending_keys.insert(le.key());
    pending_log.insert(pair<utime_t,LogEntry>(le.stamp, le));
    // 成功答复携带下一服务版本，收到 EAGAIN 时命令回调重新分派。
    wait_for_commit(op, new Monitor::C_Command(
          mon, op, 0, string(), get_last_committed() + 1));
    return true;
  }

  // 未识别的命令沿用初始的无效参数错误，不发起提案。
  getline(ss, rs);
  mon.reply_command(op, err, rs, get_last_committed());
  return false;
}

void LogMonitor::dump_info(Formatter *f)
{
  f->dump_unsigned("logm_first_committed", get_first_committed());
  f->dump_unsigned("logm_last_committed", get_last_committed());
}

// 把日志订阅名转换为严重程度门槛，供注册和刷新两条路径共用。
int LogMonitor::sub_name_to_id(const string& n)
{
  // 只有前缀正确且带有级别文本才尝试解析。
  if (n.substr(0, 4) == "log-" && n.size() > 4) {
    return LogEntry::str_to_level(n.substr(4));
  } else {
    // 其他订阅类型返回未知级别，避免当成日志订阅。
    return CLOG_UNKNOWN;
  }
}

// 本机追平日志摘要后检查所有已注册的日志订阅。
void LogMonitor::check_subs()
{
  dout(10) << __func__ << dendl;
  // 会话表按订阅名分组，每组内可能有多个不同进度的会话。
  for (map<string, xlist<Subscription*>*>::iterator i = mon.session_map.subs.begin();
       i != mon.session_map.subs.end();
       ++i) {
    // 逐个检查组内订阅，其他映射和配置键由各自服务负责。
    for (xlist<Subscription*>::iterator j = i->second->begin(); !j.end(); ++j) {
      // 只把能解析成非负日志级别的订阅交给发送路径。
      if (sub_name_to_id((*j)->type) >= 0)
	check_sub(*j);
    }
  }
}

// 按订阅起点和严重程度生成消息，再决定移除或保留订阅。
void LogMonitor::check_sub(Subscription *s)
{
  dout(10) << __func__ << " client wants " << s->type << " ver " << s->next << dendl;

  // 调用方已识别日志订阅，重新解析出本次筛选的最低级别。
  int sub_level = sub_name_to_id(s->type);
  ceph_assert(sub_level >= 0);

  // 以已应用的摘要版本作为本次读取上界。
  version_t summary_version = summary.version;
  // 请求尚未发布的版本时保留原游标，不消耗一次性订阅。
  if (s->next > summary_version) {
    dout(10) << __func__ << " client " << s->session->name
	    << " requested version (" << s->next << ") is greater than ours (" 
	    << summary_version << "), which means we already sent him" 
	    << " everything we have." << dendl;
    return;
  } 
 
  // 以本集群标识构造发往订阅者的日志消息。
  MLog *mlog = new MLog(mon.monmap->fsid);

  // 起点零表示首次订阅，只从最新已提交批次开始。
  if (s->next == 0) { 
    /* First timer, heh? */
    _create_sub_incremental(mlog, sub_level, get_last_committed());
  } else {
    /* let us send you an incremental log... */
    // 续订从请求版本本身开始，历史缺口在组装时标记。
    _create_sub_incremental(mlog, sub_level, s->next);
  }

  dout(10) << __func__ << " sending message to " << s->session->name
	  << " with " << mlog->entries.size() << " entries"
	  << " (version " << mlog->version << ")" << dendl;
  
  // 有符合条件的记录或缺口警告才将消息交给连接。
  if (!mlog->entries.empty()) {
    s->session->con->send_message(mlog);
  } else {
    // 空消息没有交给连接，由此处释放引用。
    mlog->put();
  }
  // 一次性订阅即使没有匹配条目也会从会话表移除。
  if (s->onetime)
    // 从会话和订阅类型两个索引中摘除并释放订阅，此后不能再访问它。
    mon.session_map.remove_sub(s);
  else
    // 持续订阅跳过整个已扫描范围，避免反复读取被过滤的版本。
    s->next = summary_version+1;
}

// 从保留范围内逐版恢复条目，按优先级下限筛选。
/**
 * Create an incremental log message from version \p sv to \p summary.version
 *
 * @param mlog	Log message we'll send to the client with the messages received
 *		since version \p sv, inclusive.
 * @param level	The max log level of the messages the client is interested in.
 * @param sv	The version the client is looking for.
 */
void LogMonitor::_create_sub_incremental(MLog *mlog, int level, version_t sv)
{
  dout(10) << __func__ << " level " << level << " ver " << sv 
	  << " cur summary ver " << summary.version << dendl; 

  // 订阅起点早于保留范围时无法还原缺失的日志。
  if (sv < get_first_committed()) {
    dout(10) << __func__ << " skipped from " << sv
	     << " to first_committed " << get_first_committed() << dendl;
    LogEntry le;
    // 用当前时间合成缺口警告，区别于历史条目自带的时间。
    le.stamp = ceph_clock_now();
    le.prio = CLOG_WARN;
    ostringstream ss;
    ss << "skipped log messages from " << sv << " to " << get_first_committed();
    le.msg = ss.str();
    // 警告直接加入结果，不经过下方的级别过滤。
    mlog->entries.push_back(le);
    // 从最早仍可读的版本继续，而非尝试读取已裁剪数据。
    sv = get_first_committed();
  }

  version_t summary_ver = summary.version;
  // 版本零没有增量，非零起点一直读到摘要版本并包含该版。
  while (sv && sv <= summary_ver) {
    bufferlist bl;
    // 保留范围内要求增量存在且非空，缺失会触发断言。
    int err = get_version(sv, bl);
    ceph_assert(err == 0);
    ceph_assert(bl.length());
    auto p = bl.cbegin();
    __u8 v;
    // 先识别布局，才能决定在哪里停止解码条目。
    decode(v, p);
    int32_t num = -2;
    // 新格式取明确条数，旧格式保留负二作为读到末尾的标记。
    if (v >= 2) {
      decode(num, p);
      dout(20) << __func__ << " sv " << sv << " has " << num << " entries" << dendl;
    }
    // 按条数停止可避免把新格式的裁剪表误当日志。
    while ((num == -2 && !p.end()) || (num >= 0 && num--)) {
      LogEntry le;
      le.decode(p);
      // 严重程度低于门槛才丢弃，相等级别仍会发送。
      if (le.prio < level) {
	dout(20) << __func__ << " requested " << level 
		 << ", skipping " << le << dendl;
	continue;
      }
      // 跨版本依次追加，保留每批中的编码顺序。
      mlog->entries.push_back(le);
    }
    // 即使本版全部被过滤，消息版本也记录已扫描到的位置。
    mlog->version = sv++;
  }

  dout(10) << __func__ << " incremental message ready (" 
	   << mlog->entries.size() << " entries)" << dendl;
}

// 服务初始化和配置变更共用同一套通道配置重建流程。
void LogMonitor::update_log_channels()
{
  ostringstream oss;

  // 先清空旧表，后续任一解析失败都会提前结束，没有回滚旧配置。
  channels.clear();

  // 将系统日志开关解析为通道表，未显式指定通道时使用默认键。
  int r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_syslog"),
    oss, &channels.log_to_syslog,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_syslog'" << dendl;
    return;
  }

  // 系统日志设施与开关分别配置，输出时两者共同决定是否可写。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_syslog_facility"),
    oss, &channels.syslog_facility,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_syslog_facility'"
         << dendl;
    return;
  }

  // 保存路径模板，等实际通道第一次写入时再展开。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_file"), oss,
    &channels.log_file,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_file'" << dendl;
    return;
  }

  // 各通道的严重程度下限同时作用于所有外部目标。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_level"), oss,
    &channels.log_level,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_level'"
         << dendl;
    return;
  }

  // 远程日志开关按通道独立选择。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_graylog"), oss,
    &channels.log_to_graylog,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_graylog'"
         << dendl;
    return;
  }

  // 目标主机按通道保存，创建发送对象时再查询。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_graylog_host"), oss,
    &channels.log_to_graylog_host,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_graylog_host'"
         << dendl;
    return;
  }

  // 端口先保留字符串形式，实际创建目标时才转换。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_graylog_port"), oss,
    &channels.log_to_graylog_port,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_graylog_port'"
         << dendl;
    return;
  }

  // 日记服务开关解析失败也会跳过末尾的文件关闭步骤。
  r = get_conf_str_map_helper(
    g_conf().get_val<string>("mon_cluster_log_to_journald"), oss,
    &channels.log_to_journald,
    CLOG_CONFIG_DEFAULT_KEY);
  if (r < 0) {
    derr << __func__ << " error parsing 'mon_cluster_log_to_journald'"
         << dendl;
    return;
  }

  // 只有全部解析成功才展开可预先替换的通道占位符。
  channels.expand_channel_meta();
  // 关闭旧路径的描述符，让下一次文件写入按新配置打开。
  log_external_close_fds();
}

// 向配置观察机制声明哪些变更需要重新建立通道状态。
std::vector<std::string> LogMonitor::get_tracked_keys() const noexcept
{
  return {
    "mon_cluster_log_to_syslog"s,
    "mon_cluster_log_to_syslog_facility"s,
    "mon_cluster_log_file"s,
    "mon_cluster_log_level"s,
    "mon_cluster_log_to_graylog"s,
    "mon_cluster_log_to_graylog_host"s,
    "mon_cluster_log_to_graylog_port"s,
    "mon_cluster_log_to_journald"s,
    "mon_cluster_log_to_file"s
  };}

// 收到一批配置变更后只需重建一次通道表。
void LogMonitor::handle_conf_change(const ConfigProxy& conf,
                                    const std::set<std::string> &changed)
{
  // 任一目标、级别或文件开关发生变化就重新读取整套配置。
  if (changed.count("mon_cluster_log_to_syslog") ||
      changed.count("mon_cluster_log_to_syslog_facility") ||
      changed.count("mon_cluster_log_file") ||
      changed.count("mon_cluster_log_level") ||
      changed.count("mon_cluster_log_to_graylog") ||
      changed.count("mon_cluster_log_to_graylog_host") ||
      changed.count("mon_cluster_log_to_graylog_port") ||
      changed.count("mon_cluster_log_to_journald") ||
      changed.count("mon_cluster_log_to_file")) {
    // 重建时同时使旧的发送对象和路径缓存失效。
    update_log_channels();
  }
}
