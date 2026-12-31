// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

//
#include <syslog.h>
#include <boost/algorithm/string/predicate.hpp>

#include "LogEntry.h"
#include "Formatter.h"
#include "include/stringify.h"

using std::list;
using std::map;
using std::make_pair;
using std::pair;
using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

// ----
// LogEntryKey

void LogEntryKey::dump(Formatter *f) const
{
  f->dump_stream("rank") << rank;
  f->dump_stream("stamp") << stamp;
  f->dump_unsigned("seq", seq);
}

list<LogEntryKey> LogEntryKey::generate_test_instances()
{
  list<LogEntryKey> o;
  o.emplace_back();
  o.push_back(LogEntryKey(entity_name_t::CLIENT(1234), utime_t(1,2), 34));
  return o;
}

// 将级别文本统一为小写后解析，支持的别名少于通用转换入口。
clog_type LogEntry::str_to_level(std::string const &str)
{
  std::string level_str = str;
  // 在副本上逐字符转换，保留调用者传入的原文。
  std::transform(level_str.begin(), level_str.end(), level_str.begin(),
      [](char c) {return std::tolower(c);});

  if (level_str == "debug") {
    return CLOG_DEBUG;
  } else if (level_str == "info") {
    return CLOG_INFO;
  // 安全级别在这里仅接受短名。
  } else if (level_str == "sec") {
    return CLOG_SEC;
  // 警告和错误各接受两种拼写。
  } else if (level_str == "warn" || level_str == "warning") {
    return CLOG_WARN;
  } else if (level_str == "error" || level_str == "err") {
    return CLOG_ERROR;
  } else {
    // 无法识别时返回哨兵，避免静默选定有效级别。
    return CLOG_UNKNOWN;
  }
}

// ----

// 系统日志的优先级顺序与集群枚举不同，须显式映射。
int clog_type_to_syslog_level(clog_type t)
{
  switch (t) {
    case CLOG_DEBUG:
      return LOG_DEBUG;
    case CLOG_INFO:
      return LOG_INFO;
    case CLOG_WARN:
      return LOG_WARNING;
    case CLOG_ERROR:
      return LOG_ERR;
    // 安全事件按严重级别发送，过滤时比普通错误更优先。
    case CLOG_SEC:
      return LOG_CRIT;
    default:
      // 此路径要求调用方已排除未知级别。
      ceph_abort();
      return 0;
  }
}

// 不区分大小写地识别完整名称和日志常用的三字母缩写。
clog_type string_to_clog_type(const string& s)
{
  if (boost::iequals(s, "debug") ||
      boost::iequals(s, "dbg"))
    return CLOG_DEBUG;
  if (boost::iequals(s, "info") ||
      boost::iequals(s, "inf"))
    return CLOG_INFO;
  if (boost::iequals(s, "warning") ||
      boost::iequals(s, "warn") ||
      boost::iequals(s, "wrn"))
    return CLOG_WARN;
  if (boost::iequals(s, "error") ||
      boost::iequals(s, "err"))
    return CLOG_ERROR;
  // 此入口同时接受安全级别的全称和缩写。
  if (boost::iequals(s, "security") ||
      boost::iequals(s, "sec"))
    return CLOG_SEC;

  // 未匹配的输入留给上层决定是否拒绝。
  return CLOG_UNKNOWN;
}

// 将系统日志配置转换为允许通过的最大优先级数值。
int string_to_syslog_level(string s)
{
  if (boost::iequals(s, "debug"))
    return LOG_DEBUG;
  // 通知和信息共用信息级门槛。
  if (boost::iequals(s, "info") ||
      boost::iequals(s, "notice"))
    return LOG_INFO;
  if (boost::iequals(s, "warning") ||
      boost::iequals(s, "warn"))
    return LOG_WARNING;
  if (boost::iequals(s, "error") ||
      boost::iequals(s, "err"))
    return LOG_ERR;
  // 紧急和严重两类输入都折算成同一个严重级别。
  if (boost::iequals(s, "crit") ||
      boost::iequals(s, "critical") ||
      boost::iequals(s, "emerg"))
    return LOG_CRIT;

  // err on the side of noise!
  // 无效门槛退回调试级别，让所有已映射的消息通过。
  return LOG_DEBUG;
}

// 按设施名称选择系统日志路由，匹配时忽略大小写。
int string_to_syslog_facility(string s)
{
  if (boost::iequals(s, "auth"))
    return LOG_AUTH;
  if (boost::iequals(s, "authpriv"))
    return LOG_AUTHPRIV;
  if (boost::iequals(s, "cron"))
    return LOG_CRON;
  if (boost::iequals(s, "daemon"))
    return LOG_DAEMON;
  if (boost::iequals(s, "ftp"))
    return LOG_FTP;
  if (boost::iequals(s, "kern"))
    return LOG_KERN;
  // 八个本地设施分别映射，保留管理员配置的路由编号。
  if (boost::iequals(s, "local0"))
    return LOG_LOCAL0;
  if (boost::iequals(s, "local1"))
    return LOG_LOCAL1;
  if (boost::iequals(s, "local2"))
    return LOG_LOCAL2;
  if (boost::iequals(s, "local3"))
    return LOG_LOCAL3;
  if (boost::iequals(s, "local4"))
    return LOG_LOCAL4;
  if (boost::iequals(s, "local5"))
    return LOG_LOCAL5;
  if (boost::iequals(s, "local6"))
    return LOG_LOCAL6;
  if (boost::iequals(s, "local7"))
    return LOG_LOCAL7;
  if (boost::iequals(s, "lpr"))
    return LOG_LPR;
  if (boost::iequals(s, "mail"))
    return LOG_MAIL;
  if (boost::iequals(s, "news"))
    return LOG_NEWS;
  if (boost::iequals(s, "syslog"))
    return LOG_SYSLOG;
  if (boost::iequals(s, "user"))
    return LOG_USER;
  if (boost::iequals(s, "uucp"))
    return LOG_UUCP;

  // default to USER
  // 未识别的设施使用用户类默认路由。
  return LOG_USER;
}

// 生成远端日志的优先级字段，采用系统日志风格的短名。
string clog_type_to_string(clog_type t)
{
  switch (t) {
    case CLOG_DEBUG:
      return "debug";
    case CLOG_INFO:
      return "info";
    case CLOG_WARN:
      return "warn";
    case CLOG_ERROR:
      return "err";
    // 安全事件写成严重级别，不能依赖此文本反向恢复原枚举。
    case CLOG_SEC:
      return "crit";
    default:
      // 未知级别在此没有可用的输出名称。
      ceph_abort();
  }
}

// 先判断本条是否达到门槛，再组装系统日志参数。
void LogEntry::log_to_syslog(string level, string facility) const
{
  // 配置门槛和实际级别分别转换到同一数值体系。
  int min = string_to_syslog_level(level);
  int l = clog_type_to_syslog_level(prio);
  // 系统日志数值越小越严重，恰好等于门槛也会发送。
  if (l <= min) {
    // 只有通过过滤才需要解析设施名。
    int f = string_to_syslog_facility(facility);
    // 将设施和级别合并，正文作为字符串参数传递。
    syslog(l | f, "%s %s %llu : %s",
	   name.to_cstr(),
	   stringify(rank).c_str(),
	   (long long unsigned)seq,
	   msg.c_str());
  }
}

// 以第五版布局向缓冲区追加完整条目。
void LogEntry::encode(bufferlist& bl, uint64_t features) const
{
  // 写端要求具备新版服务端特性，没有降级为单地址的编码分支。
  assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
  // 当前版本和最低兼容版本都为五，结束时回填记录长度。
  ENCODE_START(5, 5, bl);
  // 用固定宽度保存优先级，避免依赖枚举的本机大小。
  __u16 t = prio;
  // 依次写入配置名和通信身份，二者可有不同表示。
  encode(name, bl);
  encode(rank, bl);
  // 地址向量的具体布局由协商特性决定。
  encode(addrs, bl, features);
  // 时间和序号与前面的通信身份共同构成去重键。
  encode(stamp, bl);
  encode(seq, bl);
  // 正文之前写级别，最后追加通道名称。
  encode(t, bl);
  encode(msg, bl);
  encode(channel, bl);
  ENCODE_FINISH(bl);
}

// 按结构版本选择来源身份布局，解码异常交给外层处理。
void LogEntry::decode(bufferlist::const_iterator& bl)
{
  // 从第二版起读取兼容版本和长度信息。
  DECODE_START_LEGACY_COMPAT_LEN(5, 2, 2, bl);
  // 旧格式把消息器身份和单个地址合在一个实例里。
  if (struct_v < 5) {
    __u16 t;
    entity_inst_t who;
    // 从旧实例拆出用于去重的身份。
    decode(who, bl);
    rank = who.name;
    // 先去掉原有地址，避免复用对象时混入其他发送者。
    addrs.v.clear();
    addrs.v.push_back(who.addr);
    // 按旧布局取时间、序号、级别和正文。
    decode(stamp, bl);
    decode(seq, bl);
    decode(t, bl);
    prio = (clog_type)t;
    decode(msg, bl);
    // 第三版起正文后面才有通道名。
    if (struct_v >= 3) {
      decode(channel, bl);
    } else {
      // prior to having logging channels we only had a cluster log.
      // Ensure we keep that appearance when the other party has no
      // clue of what a 'channel' is.
      // 更早的日志全部归入集群通道。
      channel = CLOG_CHANNEL_CLUSTER;
    }
    // 第四版把配置名放在尾部，更早版本不会写入此成员。
    if (struct_v >= 4) {
      decode(name, bl);
    }
  } else {
    __u16 t;
    // 新布局将配置名移到开头，地址按向量恢复。
    decode(name, bl);
    decode(rank, bl);
    decode(addrs, bl);
    decode(stamp, bl);
    decode(seq, bl);
    // 先读固定宽度的整数再转回枚举，此处不校验枚举范围。
    decode(t, bl);
    prio = (clog_type)t;
    decode(msg, bl);
    decode(channel, bl);
  }
  // 按带长度的记录边界收尾，供外层继续解码下一条。
  DECODE_FINISH(bl);
}

void LogEntry::dump(Formatter *f) const
{
  f->dump_stream("name") << name;
  f->dump_stream("rank") << rank;
  f->dump_object("addrs", addrs);
  f->dump_stream("stamp") << stamp;
  f->dump_unsigned("seq", seq);
  f->dump_string("channel", channel);
  f->dump_stream("priority") << prio;
  f->dump_string("message", msg);
}

list<LogEntry> LogEntry::generate_test_instances()
{
  list<LogEntry> o;
  o.emplace_back();
  return o;
}


// -----

// 按旧摘要分配的全局序号归并各通道尾部。
void LogSummary::build_ordered_tail_legacy(list<LogEntry> *tail) const
{
  // 结果替换调用方原有内容。
  tail->clear();
  // channel -> (begin, end)
  map<string,pair<list<pair<uint64_t,LogEntry>>::const_iterator,
		  list<pair<uint64_t,LogEntry>>::const_iterator>> pos;
  // 为每个通道保留下一条候选位置和结束位置。
  for (auto& i : tail_by_channel) {
    pos.emplace(i.first, make_pair(i.second.begin(), i.second.end()));
  }
  // 每轮只输出全局最早的一条，再重新比较各通道。
  while (true) {
    // 旧摘要先递增再编号，因此零可表示尚未找到候选。
    uint64_t min_seq = 0;
    list<pair<uint64_t,LogEntry>>::const_iterator *minp = 0;
    // 只需比较各有序列表当前的首条记录。
    for (auto& i : pos) {
      // 该通道已耗尽时跳过，其他通道仍可能有记录。
      if (i.second.first == i.second.second) {
	continue;
      }
      // 首条候选或更小序号替换当前选择。
      if (min_seq == 0 || i.second.first->first < min_seq) {
	min_seq = i.second.first->first;
	// 保存游标本身的地址，方便稍后只推进获选通道。
	minp = &i.second.first;
      }
    }
    // 所有通道都耗尽时结束，空摘要也走这里。
    if (min_seq == 0) {
      break; // done
    }
    // 复制日志正文及元数据，丢掉只用于归并的摘要编号。
    tail->push_back((*minp)->second);
    // 推进获选位置，其他通道的候选留到下一轮。
    ++(*minp);
  }
}

// 在旧摘要字段之后追加新版通道范围和近期键。
void LogSummary::encode(bufferlist& bl, uint64_t features) const
{
  // 摘要本身要求相应服务端特性，内含条目还有各自的编码要求。
  assert(HAVE_FEATURE(features, SERVER_MIMIC));
  // 写第四版结构，保留第三版读端可识别的前缀。
  ENCODE_START(4, 3, bl);
  // 日志服务版本和旧摘要序号分开保存。
  encode(version, bl);
  encode(seq, bl);
  // 将特性位继续传给旧尾部中每条日志的编码器。
  encode(tail_by_channel, bl, features);
  // 新版范围与近期键独立保存，不另外写旧尾部的派生索引。
  encode(channel_info, bl);
  recent_keys.encode(bl);
  ENCODE_FINISH(bl);
}

// 恢复摘要的持久化字段并重建旧格式的内存索引。
void LogSummary::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
  // 所有支持的布局先读取版本、顺序号和分通道尾部。
  decode(version, bl);
  decode(seq, bl);
  decode(tail_by_channel, bl);
  // 第四版才加入这两个字段，读更早版本时已有的通道范围和近期键保持原样。
  if (struct_v >= 4) {
    decode(channel_info, bl);
    // LRUSet 解码后插入的键仍缓存零散列值，用条目新建的键查重时可能落入不同的桶。
    recent_keys.decode(bl);
  }
  DECODE_FINISH(bl);
  // 清掉原有旧索引，避免已淘汰的条目继续命中。
  keys.clear();
  // 遍历每个通道保存的全部尾部记录。
  for (auto& i : tail_by_channel) {
    for (auto& e : i.second) {
      // 从原条目构造键，重新计算供查重使用的散列值。
      keys.insert(e.second.key());
    }
  }
}

void LogSummary::dump(Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->open_object_section("tail_by_channel");
  for (auto& i : tail_by_channel) {
    f->open_object_section(i.first.c_str());
    for (auto& j : i.second) {
      string s = stringify(j.first);
      f->dump_object(s.c_str(), j.second);
    }
    f->close_section();
  }
  f->close_section();
}

list<LogSummary> LogSummary::generate_test_instances()
{
  list<LogSummary> o;
  o.emplace_back();
  // more!
  return o;
}

// 流式输出保留发送端序号和通道，便于关联同源条目。
std::ostream& operator<<(std::ostream& out, const LogEntry& e)
{
  return out << e.stamp << " " << e.name << " (" << e.rank << ") "
	     << e.seq << " : "
             << e.channel << " " << e.prio << " " << e.msg;
}

// 格式化输出使用短级别名并直接返回写入后的迭代器。
auto fmt::formatter<LogEntry>::format(const LogEntry& e, format_context& ctx) const -> format_context::iterator
{
  return fmt::format_to(ctx.out(), "{} {} ({}) {} : {} [{}] {}",
			e.stamp, e.name, e.rank, e.seq, e.channel,
			LogEntry::level_to_str(e.prio), e.msg);
}
