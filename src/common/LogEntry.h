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

#ifndef CEPH_LOGENTRY_H
#define CEPH_LOGENTRY_H

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "include/types.h" // for version_t
#include "include/utime.h"
#include "include/utime_fmt.h"
#include "msg/msg_fmt.h"
#include "msg/msg_types.h"
#include "common/entity_name.h"
#include "ostream_temp.h"
#include "LRUSet.h"

#include <cstdint>
#include <iostream>
#include <list>
#include <map>
#include <string>
#include <unordered_set>

namespace ceph {
  class Formatter;
}

// 显式的无通道标记与空字符串有别。
static const std::string CLOG_CHANNEL_NONE    = "none";
// 未指定名称的客户端通道与集群日志同名。
static const std::string CLOG_CHANNEL_DEFAULT = "cluster";
// 旧版条目缺少通道字段时归到集群日志。
static const std::string CLOG_CHANNEL_CLUSTER = "cluster";
// 审计记录使用独立名称以便单独配置目标。
static const std::string CLOG_CHANNEL_AUDIT   = "audit";

// this is the key name used in the config options for the default, e.g.
//   default=true foo=false bar=false
// 默认配置键用于解析输出选项，不写入条目的通道字段。
static const std::string CLOG_CONFIG_DEFAULT_KEY = "default";

/*
 * Given a clog log_type, return the equivalent syslog priority
 */
// 把已知集群级别映射到系统日志数值，未知枚举会中止。
int clog_type_to_syslog_level(clog_type t);

// 接受完整名称和常用缩写，无法识别时保留未知状态。
clog_type string_to_clog_type(const std::string& s);
// 把门槛文本换成可与系统日志优先级直接比较的值。
int string_to_syslog_level(std::string s);
// 将设施名转成可与优先级按位合并的路由值。
int string_to_syslog_facility(std::string s);

// 为远端日志生成级别文本，安全事件使用严重级别名称。
std::string clog_type_to_string(clog_type t);


// 监视器以发送者、时间和发送序号识别重复条目。
struct LogEntryKey {
private:
  // 缓存供哈希容器选桶，默认构造时为零。
  uint64_t _hash = 0;

  // 仅混合实体身份和序号，时间戳仍参与完整相等判断。
  void _calc_hash() {
    std::hash<entity_name_t> h;
    _hash = seq + h(rank);
  }

  // 发送消息的实体身份，区分不同来源的同号条目。
  entity_name_t rank;
  // 记录生成时间，区分同一实体复用的序号。
  utime_t stamp;
  // 客户端分配的序号，跨其所有通道递增。
  uint64_t seq = 0;

public:
  // 留给逐字段解码的空键，散列缓存保持初值。
  LogEntryKey() {}
  // 从日志构造完整键时同步计算缓存。
  LogEntryKey(const entity_name_t& w, utime_t t, uint64_t s)
    : rank(w), stamp(t), seq(s) {
    _calc_hash();
  }

  // 返回现存缓存，查询时不会重新计算。
  uint64_t get_hash() const {
    return _hash;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<LogEntryKey> generate_test_instances();

  // 三项都相同才判重，哈希碰撞本身不足以认定重复。
  friend bool operator==(const LogEntryKey& l, const LogEntryKey& r) {
    return l.rank == r.rank && l.stamp == r.stamp && l.seq == r.seq;
  }

  // 线上只保存身份三元组，省略本地散列缓存。
  void encode(bufferlist& bl) const {
    using ceph::encode;
    encode(rank, bl);
    encode(stamp, bl);
    encode(seq, bl);
  }
  // 按写入顺序推进迭代器，此路径没有重算缓存。
  void decode(bufferlist::const_iterator &p) {
    using ceph::decode;
    decode(rank, p);
    decode(stamp, p);
    decode(seq, p);
  }
};
WRITE_CLASS_ENCODER(LogEntryKey)


namespace std {
// 标准容器与近期键集合都通过此特化取散列值。
template<> struct hash<LogEntryKey> {
  // 直接使用键内缓存，解码所得键的缓存可能与新建键不同。
  size_t operator()(const LogEntryKey& r) const {
    return r.get_hash();
  }
};
} // namespace std

// 一条集群日志同时携带发送者快照、分发标签和正文。
struct LogEntry {
  // 配置实体名，与消息器的数字身份分别编码。
  EntityName name;
  // 去重键使用的消息器身份。
  entity_name_t rank;
  // 来源地址向量，旧格式只能恢复一个地址。
  entity_addrvec_t addrs;
  // 生成日志时的时间，监视器据此排列待提交条目。
  utime_t stamp;
  // 发送端序号，用于整批日志的累计确认。
  uint64_t seq;
  // 集群严重性枚举，编码时以十六位整数保存。
  clog_type prio;
  // 持有正文副本，入队后不再依赖原输出流。
  std::string msg;
  // 监视器据此选择各通道的保留范围。
  std::string channel;

  // 尚未分配客户端序号的条目从零和调试级别开始。
  LogEntry() : seq(0), prio(CLOG_DEBUG) {}

  // 从条目重建去重键，正文和通道均不参与比较。
  LogEntryKey key() const { return LogEntryKey(rank, stamp, seq); }

  // 仅当级别达到配置门槛时调用系统日志接口。
  void log_to_syslog(std::string level, std::string facility) const;

  // 编码地址向量时沿用消息层传入的特性位。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 兼容旧版单地址布局和没有通道字段的记录。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<LogEntry> generate_test_instances();
  // 将配置文本转换成级别，无法识别时交由调用者判断。
  static clog_type str_to_level(std::string const &str);
  // 提供格式化用的短标签，未知值也能输出。
  static std::string_view level_to_str(clog_type t) {
    switch (t) {
    case CLOG_DEBUG:
      return "DBG";
    case CLOG_INFO:
      return "INF";
    case CLOG_SEC:
      return "SEC";
    case CLOG_WARN:
      return "WRN";
    case CLOG_ERROR:
      return "ERR";
    case CLOG_UNKNOWN:
      return "UNKNOWN";
    }
    // 枚举范围外的数值使用占位符。
    return "???";
  }
};
WRITE_CLASS_ENCODER_FEATURES(LogEntry)

// 监视器在版本回放间保留通道范围和有限的去重历史。
struct LogSummary {
  // 已回放到的日志服务版本，一次更新可以包含多条日志。
  version_t version;

  // ---- pre-quincy ----
  // channel -> [(seq#, entry), ...]
  // 旧格式按通道保留带全局顺序号的尾部条目。
  std::map<std::string,std::list<std::pair<uint64_t,LogEntry>>> tail_by_channel;
  // 旧摘要内部的跨通道序号，与发送者分配的条目序号分开。
  uint64_t seq = 0;
  // 从旧尾部条目派生的去重索引，可在解码后重建。
  std::unordered_set<LogEntryKey> keys;

  // ---- quincy+ ----
  // 新格式只保留有限个近期键供查重。
  LRUSet<LogEntryKey> recent_keys;
  // 各通道的起点包含在内，终点指向下一条可写位置。
  std::map<std::string, std::pair<uint64_t,uint64_t>> channel_info; // channel -> [begin, end)

  // 空摘要从版本零开始回放。
  LogSummary() : version(0) {}

  // 将旧格式的多个有序尾部归并到调用者提供的列表。
  void build_ordered_tail_legacy(std::list<LogEntry> *tail) const;

  // 回放旧记录时同步更新索引和通道尾部。
  void add_legacy(const LogEntry& e) {
    // 先登记发送端的去重键。
    keys.insert(e.key());
    // 分配从一开始的摘要顺序号，以便恢复跨通道次序。
    tail_by_channel[e.channel].push_back(std::make_pair(++seq, e));
  }
  // 旧尾部按通道限长，近期键按整个集合限长。
  void prune(size_t max) {
    // 每个通道单独享有相同的保留条数。
    for (auto& i : tail_by_channel) {
      // 从最旧记录开始淘汰，零上限会清空该通道。
      while (i.second.size() > max) {
	// 在释放条目之前用它的键撤销索引。
	keys.erase(i.second.front().second.key());
	i.second.pop_front();
      }
    }
    // 新格式按近期集合自身的顺序淘汰超额键。
    recent_keys.prune(max);
  }
  // 兼顾旧尾部和新近期键，任一命中都视为已见。
  bool contains(const LogEntryKey& k) const {
    return keys.count(k) || recent_keys.contains(k);
  }

  // 持久化版本、旧尾部和新版范围及近期键。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 恢复摘要后从旧尾部重建派生索引。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<LogSummary> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(LogSummary)

// 流式日志使用带方括号的级别标签。
inline std::ostream& operator<<(std::ostream& out, const clog_type t)
{
  switch (t) {
  case CLOG_DEBUG:
    return out << "[DBG]";
  case CLOG_INFO:
    return out << "[INF]";
  case CLOG_SEC:
    return out << "[SEC]";
  case CLOG_WARN:
    return out << "[WRN]";
  case CLOG_ERROR:
    return out << "[ERR]";
  // 未知级别只写占位符，保留其余日志内容。
  default:
    return out << "[???]";
  }
}

// 按时间、来源、序号及通道输出条目。
std::ostream& operator<<(std::ostream& out, const LogEntry& e);

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<clog_type> : fmt::ostream_formatter {};
#endif

// 格式化实体名时复用字符串视图的格式规则。
template <> struct fmt::formatter<EntityName> : fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const EntityName& e, FormatContext& ctx) const {
    return formatter<std::string_view>::format(e.to_str(), ctx);
  }
};

// 条目格式化器直接向调用方的输出位置写入整行。
template <> struct fmt::formatter<LogEntry> : fmt::formatter<std::string_view> {
  auto format(const LogEntry& e, format_context& ctx) const -> format_context::iterator;
};

#endif
