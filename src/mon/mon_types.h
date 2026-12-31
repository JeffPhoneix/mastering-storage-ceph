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

#ifndef CEPH_MON_TYPES_H
#define CEPH_MON_TYPES_H

#include <iomanip>
#include <list>
#include <map>
#include <sstream>
#include <string>

#include "include/ceph_features.h" // for CEPH_FEATURE_*
#include "include/container_ios.h"
#include "include/util.h"
#include "include/utime.h"
#include "common/Formatter.h"
#include "common/bit_str.h"
#include "common/ceph_releases.h"
#include "msg/msg_types.h" // for entity_addrvec_t
#include "common/Clock.h"

// use as paxos_service index
// Monitor 按这些下标注册和分派服务，各服务共用同一个 Paxos 实例。
enum {
  // MDSMonitor 维护文件系统及其元数据服务器状态。
  PAXOS_MDSMAP,
  // OSDMonitor 维护 OSDMap 和存储池配置。
  PAXOS_OSDMAP,
  // LogMonitor 接收并汇集集群日志。
  PAXOS_LOG,
  // MonmapMonitor 提交成员变更和持久特性更新。
  PAXOS_MONMAP,
  // AuthMonitor 管理认证密钥与权限。
  PAXOS_AUTH,
  // MgrMonitor 跟踪活跃和备用管理器。
  PAXOS_MGR,
  // MgrStatMonitor 保存管理器上报的统计摘要及进度。
  PAXOS_MGRSTAT,
  // HealthMonitor 汇总成员健康检查结果。
  PAXOS_HEALTH,
  // ConfigMonitor 管理集群配置项。
  PAXOS_CONFIG,
  // KVMonitor 为集群键值数据提供独立的服务入口。
  PAXOS_KV,
  // NVMeofGwMon 维护 NVMe-oF 网关状态。
  PAXOS_NVMEGW,
  // 末尾哨兵给出服务数组长度，本身没有对应的服务。
  PAXOS_NUM
};

// 创建 Monitor 存储时写入此标识，启动时据此检查磁盘格式。
#define CEPH_MON_ONDISK_MAGIC "ceph mon volume v012"

// map of entity_type -> features -> count
// 从节点随租约应答上报本地统计，主节点按来源保存快照供兼容性检查。
struct FeatureMap {
  // 外层按实体类型分组，内层按完整连接特性掩码计数，同一实体的多条会话可分别计入。
  std::map<uint32_t,std::map<uint64_t,uint64_t>> m;

  // 会话表在加入连接特性非零的会话时登记一次。
  void add(uint32_t type, uint64_t features) {
    // Monitor 由各节点自行登记，互连会话会让同一成员重复计数。
    if (type == CEPH_ENTITY_TYPE_MON) {
      return;
    }
    // 新组合从零开始，只有掩码完全相同的会话才共用计数。
    m[type][features]++;
  }

  // Monitor 初始化时用自身连接的特性登记本节点，独立于对端会话的增删。
  void add_mon(uint64_t features) {
    m[CEPH_ENTITY_TYPE_MON][features]++;
  }

  // 会话移除时按登记时的类型和掩码撤销一次计数。
  void rm(uint32_t type, uint64_t features) {
    // 断开 Monitor 间的连接不应扣除本节点的登记。
    if (type == CEPH_ENTITY_TYPE_MON) {
      return;
    }
    // 删除路径只查已有分组，缺失类型说明增删没有配对。
    auto p = m.find(type);
    ceph_assert(p != m.end());
    // 同类型可能有多组能力，找不到原掩码时触发断言，不能从零递减。
    auto q = p->second.find(features);
    ceph_assert(q != p->second.end());
    // 同组还有其他会话时保留递减后的计数。
    if (--q->second == 0) {
      // 最后一条会话离开后移除该掩码，避免兼容性检查仍命中空组。
      p->second.erase(q);
      // 仅在该类型的所有掩码都已移除时清理外层条目。
      if (p->second.empty()) {
	m.erase(p);
      }
    }
  }

  // 汇总时先加本地表，再逐个加其他 quorum 成员的快照，重复加入会重复计数。
  FeatureMap& operator+=(const FeatureMap& o) {
    // 每轮为一个来源类型找到或创建目标分组。
    for (auto& p : o.m) {
      auto &v = m[p.first];
      // 分别累加每种完整掩码的数量，保留缺少某项能力的会话组。
      for (auto& q : p.second) {
	v[q.first] += q.second;
      }
    }
    // 返回已更新的汇总表，允许继续累加下一份快照。
    return *this;
  }

  // 将两层计数表作为版本一快照写入租约应答的特性字段。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(m, bl);
    ENCODE_FINISH(bl);
  }

  // 主节点用本次应答替换该来源的旧快照，跨节点求和留给查询时执行。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(m, p);
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    for (auto& p : m) {
      f->open_array_section(ceph_entity_type_name(p.first));
      for (auto& q : p.second) {
	f->open_object_section("group");
        std::stringstream ss;
        ss << "0x" << std::hex << q.first << std::dec;
        f->dump_string("features", ss.str());
	f->dump_string("release", ceph_release_name(
			 ceph_release_from_features(q.first)));
	f->dump_unsigned("num", q.second);
	f->close_section();
      }
      f->close_section();
    }
  }

  static std::list<FeatureMap> generate_test_instances() {
    std::list<FeatureMap> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().add(CEPH_ENTITY_TYPE_OSD, CEPH_FEATURE_UID);
    ls.back().add(CEPH_ENTITY_TYPE_OSD, CEPH_FEATURE_NOSRCADDR);
    ls.back().add(CEPH_ENTITY_TYPE_OSD, CEPH_FEATURE_PGID64);
    ls.back().add(CEPH_ENTITY_TYPE_OSD, CEPH_FEATURE_INCSUBOSDMAP);
    return ls;
  }
};
// 让租约消息的通用编解码调用转到上述快照格式。
WRITE_CLASS_ENCODER(FeatureMap)

/**
 * monitor db store stats
 */
// 健康检查用数据库估算大小判断是否达到 MON_DISK_BIG 告警阈值。
struct MonitorDBStoreStats {
  // 存储后端返回的估算总字节数，独立于文件系统已用空间。
  uint64_t bytes_total;
  // 后端归入 SST 文件的字节数。
  uint64_t bytes_sst;
  // 数据库日志文件占用的字节数。
  uint64_t bytes_log;
  // 后端归入其他文件的字节数。
  uint64_t bytes_misc;
  // 数据库统计自己的时间戳，外层采样时间单独记录。
  utime_t last_update;

  // 未填入后端估算值时，各项大小均从零开始。
  MonitorDBStoreStats() :
    bytes_total(0),
    bytes_sst(0),
    bytes_log(0),
    bytes_misc(0)
  {}

  void dump(ceph::Formatter *f) const {
    ceph_assert(f != NULL);
    f->dump_int("bytes_total", bytes_total);
    f->dump_int("bytes_sst", bytes_sst);
    f->dump_int("bytes_log", bytes_log);
    f->dump_int("bytes_misc", bytes_misc);
    f->dump_stream("last_updated") << last_update;
  }

  // 按总量、分类大小和时间戳的顺序保存数据库快照。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes_total, bl);
    encode(bytes_sst, bl);
    encode(bytes_log, bl);
    encode(bytes_misc, bl);
    encode(last_update, bl);
    ENCODE_FINISH(bl);
  }

  // 以字节为单位恢复各项大小，数据库时间戳位于四项大小之后。
  void decode(ceph::buffer::list::const_iterator &p) {
    DECODE_START(1, p);
    decode(bytes_total, p);
    decode(bytes_sst, p);
    decode(bytes_log, p);
    decode(bytes_misc, p);
    decode(last_update, p);
    DECODE_FINISH(p);
  }

  static std::list<MonitorDBStoreStats> generate_test_instances() {
    std::list<MonitorDBStoreStats> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().bytes_total = 1024*1024;
    ls.back().bytes_sst = 512*1024;
    ls.back().bytes_log = 256*1024;
    ls.back().bytes_misc = 256*1024;
    ls.back().last_update = utime_t();
    return ls;
  }
};
WRITE_CLASS_ENCODER(MonitorDBStoreStats)

// data stats

// 将 Monitor 数据目录所在文件系统的余量与数据库自身占用放在同一份采样中。
struct DataStats {
  // 容量以字节计，健康检查用可用百分比依次判断严重和一般空间告警。
  ceph_data_stats_t fs_stats;
  // data dir
  // 成员健康检查完成本次空间采样时记录的时间。
  utime_t last_update;
  // 数据库大小可独立触发告警，即使所在文件系统仍有充足空间。
  MonitorDBStoreStats store_stats;

  void dump(ceph::Formatter *f) const {
    ceph_assert(f != NULL);
    f->dump_int("kb_total", (fs_stats.byte_total/1024));
    f->dump_int("kb_used", (fs_stats.byte_used/1024));
    f->dump_int("kb_avail", (fs_stats.byte_avail/1024));
    f->dump_int("avail_percent", fs_stats.avail_percent);
    f->dump_stream("last_updated") << last_update;
    f->open_object_section("store_stats");
    store_stats.dump(f);
    f->close_section();
  }
  static std::list<DataStats> generate_test_instances() {
    std::list<DataStats> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().fs_stats.byte_total = 1024*1024;
    ls.back().fs_stats.byte_used = 512*1024;
    ls.back().fs_stats.byte_avail = 256*1024;
    ls.back().fs_stats.avail_percent = 50;
    ls.back().last_update = utime_t();
    ls.back().store_stats.bytes_total = 1024*1024;
    ls.back().store_stats.bytes_sst = 512*1024;
    ls.back().store_stats.bytes_log = 256*1024;
    ls.back().store_stats.bytes_misc = 256*1024;
    ls.back().store_stats.last_update = utime_t();
    return ls;
  }

  // 第三版直接写入字节数，随后保留可用百分比、采样时间和数据库快照。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(3, 1, bl);
    encode(fs_stats.byte_total, bl);
    encode(fs_stats.byte_used, bl);
    encode(fs_stats.byte_avail, bl);
    encode(fs_stats.avail_percent, bl);
    encode(last_update, bl);
    encode(store_stats, bl);
    ENCODE_FINISH(bl);
  }
  // 按发送端版本统一容量单位，再读取各版本共有的字段。
  void decode(ceph::buffer::list::const_iterator &p) {
    DECODE_START(3, p);
    // we moved from having fields in kb to fields in byte
    // 第三版起总量、已用量和可用量都可直接使用。
    if (struct_v > 2) {
      decode(fs_stats.byte_total, p);
      decode(fs_stats.byte_used, p);
      decode(fs_stats.byte_avail, p);
    } else {
      // 前两版以 KiB 传输，三项各自乘以 1024，不能用总量减已用量代替可用量。
      uint64_t t;
      decode(t, p);
      fs_stats.byte_total = t*1024;
      decode(t, p);
      fs_stats.byte_used = t*1024;
      decode(t, p);
      fs_stats.byte_avail = t*1024;
    }
    // 百分比与时间戳不参与容量换算。
    decode(fs_stats.avail_percent, p);
    decode(last_update, p);
    // 第一版没有数据库快照，跳过时保留目标对象原有的字段值。
    if (struct_v > 1)
      decode(store_stats, p);

    DECODE_FINISH(p);
  }
};
WRITE_CLASS_ENCODER(DataStats)

// Monitor 按同步前缀核对本批存储内容，扫描时排除可能带有额外提案状态的 paxos 前缀。
struct ScrubResult {
  // 同一前缀按扫描顺序对值延续计算 CRC32C，键名不参与计算。
  std::map<std::string,uint32_t> prefix_crc;  ///< prefix -> crc
  // 记录每个前缀实际扫描到的键数，独立检查条目数量。
  std::map<std::string,uint64_t> prefix_keys; ///< prefix -> key count

  // 主节点逐个对照本地结果，前缀缺失、校验值或键数不同都会记为不一致。
  bool operator!=(const ScrubResult& other) {
    return prefix_crc != other.prefix_crc || prefix_keys != other.prefix_keys;
  }

  // 巡检应答先携带校验表，再携带相同批次的键数表。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(prefix_crc, bl);
    encode(prefix_keys, bl);
    ENCODE_FINISH(bl);
  }
  // 还原两张表后才能按前缀与主节点的结果比较。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(prefix_crc, p);
    decode(prefix_keys, p);
    DECODE_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->open_object_section("crc");
    for (auto p = prefix_crc.begin(); p != prefix_crc.end(); ++p)
      f->dump_unsigned(p->first.c_str(), p->second);
    f->close_section();
    f->open_object_section("keys");
    for (auto p = prefix_keys.begin(); p != prefix_keys.end(); ++p)
      f->dump_unsigned(p->first.c_str(), p->second);
    f->close_section();
  }
  static std::list<ScrubResult> generate_test_instances() {
    std::list<ScrubResult> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().prefix_crc["foo"] = 123;
    ls.back().prefix_keys["bar"] = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(ScrubResult)

inline std::ostream& operator<<(std::ostream& out, const ScrubResult& r) {
  return out << "ScrubResult(keys " << r.prefix_keys << " crc " << r.prefix_crc << ")";
}

// 选举应答携带成员的字符串属性表，候选者按来源保存这些元数据。
/// for information like os, kernel, hostname, memory info, cpu model.
typedef std::map<std::string, std::string> Metadata;

namespace ceph {
  namespace features {
    namespace mon {
      /**
       * Get a feature's name based on its value.
       *
       * @param b raw feature value
       *
       * @remarks
       *    Consumers should not assume this interface will never change.
       * @remarks
       *    As the number of features increase, so may the internal representation
       *    of the raw features. When this happens, this interface will change
       *    accordingly. So should consumers of this interface.
       */
      static inline const char *get_feature_name(uint64_t b);
    }
  }
}

// Monitor 专用能力集与连接协商的特性掩码分开计算，选举胜方分别求交集。
class mon_feature_t {

  // 前者标识当前编码版本，后者声明能读取该布局的最低版本。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // mon-specific features
  // 每个置位表示一项能力，可同时携带多个发行版标志和独立功能位。
  uint64_t features;

public:

  // 显式接收原始掩码，保留尚未命名的位。
  explicit constexpr
  mon_feature_t(const uint64_t f) : features(f) { }

  // 默认构造得到空集，未收到能力信息时不预设任何支持位。
  mon_feature_t() :
    features(0) { }

  // 按值复制全部位，后续对副本求交不会改变来源。
  constexpr
  mon_feature_t(const mon_feature_t &o) :
    features(o.features) { }

  // 胜选时逐个并入成员的限制，任何成员缺少的位都会从共同能力中消失。
  mon_feature_t& operator&=(const mon_feature_t other) {
    features &= other.features;
    return (*this);
  }

  /**
   * Obtain raw features
   *
   * @remarks
   *    Consumers should not assume this interface will never change.
   * @remarks
   *    As the number of features increase, so may the internal representation
   *    of the raw features. When this happens, this interface will change
   *    accordingly. So should consumers of this interface.
   */
  uint64_t get_raw() const {
    // 返回当前布局的原始位值，调用方不应把它当作发行版编号。
    return features;
  }

  // 生成独立交集，供 MonmapMonitor 从共同能力中筛选可持久化的位。
  constexpr
  friend mon_feature_t operator&(const mon_feature_t a,
                                 const mon_feature_t b) {
    return mon_feature_t(a.features & b.features);
  }

  // 将新增位并入待提交的持久集合，保留此前已经要求的能力。
  mon_feature_t& operator|=(const mon_feature_t other) {
    features |= other.features;
    return (*this);
  }

  // MonMap 将持久位和已启用的可选位合并为选举需要的完整集合。
  constexpr
  friend mon_feature_t operator|(const mon_feature_t a,
                                 const mon_feature_t b) {
    return mon_feature_t(a.features | b.features);
  }

  // 异或保留两侧不同的位，只有已知旧集被新集包含时才等价于取新增位。
  constexpr
  friend mon_feature_t operator^(const mon_feature_t a,
                                 const mon_feature_t b) {
    return mon_feature_t(a.features ^ b.features);
  }

  // 原地翻转指定的位，重复应用同一掩码会恢复原值。
  mon_feature_t& operator^=(const mon_feature_t other) {
    features ^= other.features;
    return (*this);
  }

  // 精确比较整组能力，额外支持一位也会使两组不相等。
  bool operator==(const mon_feature_t other) const {
    return (features == other.features);
  }

  // 任一位发生变化就报告差异，不区分新增和移除。
  bool operator!=(const mon_feature_t other) const {
    return (features != other.features);
  }

  // 差集为空表示没有缺项，交集为空则表示没有共同能力。
  bool empty() const {
    return features == 0;
  }

  /**
   * Set difference of our features in respect to @p other
   *
   * Returns all the elements in our features that are not in @p other
   *
   * @returns all the features not in @p other
   */
  mon_feature_t diff(const mon_feature_t other) const {
    // 以必需集为左侧、对端声明为右侧，只留下对端缺失的必需位。
    return mon_feature_t((features ^ other.features) & features);
  }

  /**
   * Set intersection of our features and @p other
   *
   * Returns all the elements common to both our features and the
   * features of @p other
   *
   * @returns the features common to @p other and us
   */
  mon_feature_t intersection(const mon_feature_t other) const {
    // 只保留双方都置位的能力，不修改参与检查的两个集合。
    return mon_feature_t((features & other.features));
  }

  /**
   * Checks whether we have all the features in @p other
   *
   * Returns true if we have all the features in @p other
   *
   * @returns true if we contain all the features in @p other
   * @returns false if we do not contain some of the features in @p other
   */
  bool contains_all(const mon_feature_t other) const {
    // 选举应答必须覆盖 MonMap 的全部要求，额外的能力不影响通过。
    mon_feature_t d = intersection(other);
    // 空要求也满足此条件。
    return d == other;
  }

  /**
   * Checks whether we contain any of the features in @p other.
   *
   * @returns true if we contain any of the features in @p other
   * @returns false if we don't contain any of the features in @p other
   */
  bool contains_any(const mon_feature_t other) const {
    // 只需命中一位，传入空集时始终返回假。
    mon_feature_t d = intersection(other);
    return !d.empty();
  }

  // 一次启用掩码中的所有位，重复设置不会清除已有位。
  void set_feature(const mon_feature_t f) {
    features |= f.features;
  }

  // 只清除指定掩码，哪些持久位允许变更由上层决定。
  void unset_feature(const mon_feature_t f) {
    features &= ~(f.features);
  }

  void print(std::ostream& out) const {
    out << "[";
    print_bit_str(features, out, ceph::features::mon::get_feature_name);
    out << "]";
  }

  void print_with_value(std::ostream& out) const {
    out << "[";
    print_bit_str(features, out, ceph::features::mon::get_feature_name, true);
    out << "]";
  }

  void dump(ceph::Formatter *f, const char *sec_name = NULL) const {
    f->open_array_section((sec_name ? sec_name : "features"));
    dump_bit_str(features, f, ceph::features::mon::get_feature_name);
    f->close_section();
  }

  void dump_with_value(ceph::Formatter *f, const char *sec_name = NULL) const {
    f->open_array_section((sec_name ? sec_name : "features"));
    dump_bit_str(features, f, ceph::features::mon::get_feature_name, true);
    f->close_section();
  }

  // 选举消息和 MonMap 使用同一版本封装传递完整的 Monitor 能力掩码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(HEAD_VERSION, COMPAT_VERSION, bl);
    encode(features, bl);
    ENCODE_FINISH(bl);
  }
  // 先校验编码兼容性，再恢复原始位，是否满足选举要求由接收方另行判断。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(COMPAT_VERSION, p);
    decode(features, p);
    DECODE_FINISH(p);
  }

  static std::list<mon_feature_t> generate_test_instances() {
    std::list<mon_feature_t> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().features = 1;
    ls.emplace_back();
    ls.back().features = 2;
    return ls;
  }
};
// 将能力集接入消息和映射共用的编解码接口。
WRITE_CLASS_ENCODER(mon_feature_t)

namespace ceph {
  namespace features {
    namespace mon {
      // 发行版位与功能位共用协议编号，旧消息推断版本时只检查发行版位。
      constexpr mon_feature_t FEATURE_KRAKEN(     (1ULL << 0));
      constexpr mon_feature_t FEATURE_LUMINOUS(   (1ULL << 1));
      constexpr mon_feature_t FEATURE_MIMIC(      (1ULL << 2));
      // OSDMonitor 单独检查裁剪 OSDMap 的能力，此位不代表新的发行版。
      constexpr mon_feature_t FEATURE_OSDMAP_PRUNE (1ULL << 3);
      constexpr mon_feature_t FEATURE_NAUTILUS(    (1ULL << 4));
      constexpr mon_feature_t FEATURE_OCTOPUS(    (1ULL << 5));
      constexpr mon_feature_t FEATURE_PACIFIC(    (1ULL << 6));
      // elector pinging and CONNECTIVITY mode:
      // 连接质量选举依赖成员间探测，启用前要核对整个 quorum 的支持情况。
      constexpr mon_feature_t FEATURE_PINGING(    (1ULL << 7));
      constexpr mon_feature_t FEATURE_QUINCY(     (1ULL << 8));
      constexpr mon_feature_t FEATURE_REEF(       (1ULL << 9));
      constexpr mon_feature_t FEATURE_SQUID(      (1ULL << 10));
      constexpr mon_feature_t FEATURE_TENTACLE(   (1ULL << 11));
      constexpr mon_feature_t FEATURE_UMBRELLA(   (1ULL << 12));
      constexpr mon_feature_t FEATURE_VAMPIRE(    (1ULL << 13));  

      // Release-independent features
      // CephX 认证和 NVMe-oF 信标差量上报各自协商，不能只凭发行版位推断。
      constexpr mon_feature_t FEATURE_CEPHX_AUTH_AES256K(   (1ULL << 31));
      constexpr mon_feature_t FEATURE_NVMEOF_BEACON_DIFF(   (1ULL << 32));

      // 最高位保留，不在本版本声明的支持集合中。
      constexpr mon_feature_t FEATURE_RESERVED(   (1ULL << 63));
      // 零掩码既表示空集，也用作按名称查找失败的返回值。
      constexpr mon_feature_t FEATURE_NONE(       (0ULL));

      /**
       * All the features this monitor supports
       *
       * If there's a feature above, it should be OR'ed to this list.
       */
      constexpr mon_feature_t get_supported() {
        // 本机发送选举提议和应答时声明这些能力，胜选后还要逐个与成员声明求交。
        return (
	  FEATURE_KRAKEN |
	  FEATURE_LUMINOUS |
	  FEATURE_MIMIC |
          FEATURE_OSDMAP_PRUNE |
	  FEATURE_NAUTILUS |
	  FEATURE_OCTOPUS |
	  FEATURE_PACIFIC |
	  FEATURE_PINGING |
	  FEATURE_QUINCY |
	  FEATURE_REEF |
	  FEATURE_SQUID |
	  FEATURE_TENTACLE |
	  FEATURE_UMBRELLA |
	  FEATURE_VAMPIRE |

	  // Release-independent features
	  FEATURE_NVMEOF_BEACON_DIFF |
	  FEATURE_CEPHX_AUTH_AES256K |

	  FEATURE_NONE
	  );
      }
      /**
       * All the features that, once set, cannot be removed.
       *
       * Features should only be added to this list if you want to make
       * sure downgrades are not possible after a quorum supporting all
       * these features has been formed.
       *
       * Any feature in this list will be automatically set on the monmap's
       * features once all the monitors in the quorum support it.
       */
      constexpr mon_feature_t get_persistent() {
        // 自动提升要求 MonMap 全员进入 quorum，服务可写后才将共同支持的候选位并入待提交映射。
        return (
	  FEATURE_KRAKEN |
	  FEATURE_LUMINOUS |
	  FEATURE_MIMIC |
	  FEATURE_NAUTILUS |
	  FEATURE_OSDMAP_PRUNE |
	  FEATURE_OCTOPUS |
	  FEATURE_PACIFIC |
	  FEATURE_PINGING |
	  FEATURE_QUINCY |
	  FEATURE_REEF |
	  FEATURE_SQUID |
	  FEATURE_TENTACLE |
	  FEATURE_UMBRELLA |
	  FEATURE_VAMPIRE |

	  // Release-independent features
	  FEATURE_NVMEOF_BEACON_DIFF |
	  FEATURE_CEPHX_AUTH_AES256K |

	  FEATURE_NONE
	  );
      }

      // 裁剪位也列在持久集合中，两份清单有重叠，不能用差集推导此清单。
      constexpr mon_feature_t get_optional() {
        return (
          FEATURE_OSDMAP_PRUNE |
          FEATURE_NONE
          );
      }

      // 将命令传入的单个特性名解析为掩码，未知名称交给调用方报错。
      static inline mon_feature_t get_feature_by_name(const std::string &n);
    }
  }
}

// 旧选举消息和旧 MonMap 缺少显式版本时，从新到旧返回首个命中的发行版。
static inline ceph_release_t infer_ceph_release_from_mon_features(mon_feature_t f)
{
  // 同时声明多个版本时取最高者，独立功能位和保留位不参与排序。
  if (f.contains_all(ceph::features::mon::FEATURE_VAMPIRE)) {
    return ceph_release_t::vampire;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_UMBRELLA)) {
    return ceph_release_t::umbrella;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_TENTACLE)) {
    return ceph_release_t::tentacle;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_SQUID)) {
    return ceph_release_t::squid;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_REEF)) {
    return ceph_release_t::reef;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_QUINCY)) {
    return ceph_release_t::quincy;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_PACIFIC)) {
    return ceph_release_t::pacific;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_OCTOPUS)) {
    return ceph_release_t::octopus;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_NAUTILUS)) {
    return ceph_release_t::nautilus;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_MIMIC)) {
    return ceph_release_t::mimic;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_LUMINOUS)) {
    return ceph_release_t::luminous;
  }
  if (f.contains_all(ceph::features::mon::FEATURE_KRAKEN)) {
    return ceph_release_t::kraken;
  }
  // 即使掩码非零，只有功能位时也无法推断发行版。
  return ceph_release_t::unknown;
}

static inline const char *ceph::features::mon::get_feature_name(uint64_t b) {
  mon_feature_t f(b);

  if (f == FEATURE_KRAKEN) {
    return "kraken";
  } else if (f == FEATURE_LUMINOUS) {
    return "luminous";
  } else if (f == FEATURE_MIMIC) {
    return "mimic";
  } else if (f == FEATURE_OSDMAP_PRUNE) {
    return "osdmap-prune";
  } else if (f == FEATURE_NAUTILUS) {
    return "nautilus";
  } else if (f == FEATURE_PINGING) {
    return "elector-pinging";
  } else if (f == FEATURE_OCTOPUS) {
    return "octopus";
  } else if (f == FEATURE_PACIFIC) {
    return "pacific";
  } else if (f == FEATURE_QUINCY) {
    return "quincy";
  } else if (f == FEATURE_REEF) {
    return "reef";
  } else if (f == FEATURE_SQUID) {
    return "squid";
  } else if (f == FEATURE_TENTACLE) {
    return "tentacle";
  } else if (f == FEATURE_UMBRELLA) {
    return "umbrella";
  } else if (f == FEATURE_VAMPIRE) {
    return "vampire";
  // Release-independent features
  } else if (f == FEATURE_NVMEOF_BEACON_DIFF) {
    return "nvmeof_beacon_diff";
  } else if (f == FEATURE_CEPHX_AUTH_AES256K) {
    return "cephx_auth_aes256k";
  } else if (f == FEATURE_RESERVED) {
    return "reserved";
  }
  return "unknown";
}

// MonmapMonitor 按完整名称精确匹配，一次只解析一个请求启用的特性。
inline mon_feature_t ceph::features::mon::get_feature_by_name(const std::string &n) {

  // 发行版名称和独立功能名分别映射到固定协议位。
  if (n == "kraken") {
    return FEATURE_KRAKEN;
  } else if (n == "luminous") {
    return FEATURE_LUMINOUS;
  } else if (n == "mimic") {
    return FEATURE_MIMIC;
  } else if (n == "osdmap-prune") {
    return FEATURE_OSDMAP_PRUNE;
  } else if (n == "nautilus") {
    return FEATURE_NAUTILUS;
  } else if (n == "feature-pinging") {
    // 此处接受 feature-pinging，反向显示使用的 elector-pinging 无法由此分支解析。
    return FEATURE_PINGING;
  } else if (n == "octopus") {
    return FEATURE_OCTOPUS;
  } else if (n == "pacific") {
    return FEATURE_PACIFIC;
  } else if (n == "quincy") {
    return FEATURE_QUINCY;
  } else if (n == "reef") {
    return FEATURE_REEF;
  } else if (n == "squid") {
    return FEATURE_SQUID;
  } else if (n == "tentacle") {
    return FEATURE_TENTACLE;
  } else if (n == "umbrella") {
    return FEATURE_UMBRELLA;
  } else if (n == "vampire") {
    return FEATURE_VAMPIRE;
  // Release-independent features
  } else if (n == "nvmeof_beacon_diff") {
    return FEATURE_NVMEOF_BEACON_DIFF;
  } else if (n == "cephx_auth_aes256k") {
    return FEATURE_CEPHX_AUTH_AES256K;
  } else if (n == "reserved") {
    // 名称可解析不代表 quorum 支持，命令路径仍会检查共同能力。
    return FEATURE_RESERVED;
  }
  // 未命中时命令路径返回 -ENOENT，不生成 MonMap 提案。
  return FEATURE_NONE;
}

inline std::ostream& operator<<(std::ostream& out, const mon_feature_t& f) {
  out << "mon_feature_t(";
  f.print(out);
  out << ")";
  return out;
}


// MgrStatMonitor 将管理器上报的进度事件随统计摘要一起提交。
struct ProgressEvent {
  // 旧版事件还用描述是否为空决定是否进入集群状态摘要。
  std::string message;                  ///< event description
  // 进度按零到一的比例传输，编解码时不换算为百分数。
  float progress = 0.0f;                  ///< [0..1]
  // 新建事件默认不加入状态摘要，由上报方显式选择。
  bool add_to_ceph_s = false;
  // 第二版在描述与进度之后追加显示标志，保留第一版的字段顺序。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(message, bl);
    encode(progress, bl);
    encode(add_to_ceph_s, bl);
    ENCODE_FINISH(bl);
  }
  // 恢复事件时兼容尚未单独传输显示标志的记录。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(2, p);
    decode(message, p);
    decode(progress, p);
    // 第二版起直接采用上报值，即使描述非空也可隐藏。
    if (struct_v >= 2){
	decode(add_to_ceph_s, p);
    } else {
      // 第一版只有非空描述才置位，空描述不会重写目标对象已有的标志。
      if (!message.empty()) {
	add_to_ceph_s = true;
      }
    }
    DECODE_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_string("message", message);
    f->dump_float("progress", progress);
    f->dump_bool("add_to_ceph_s", add_to_ceph_s);
  }
  static std::list<ProgressEvent> generate_test_instances() {
    std::list<ProgressEvent> o;
    o.emplace_back();
    o.emplace_back();
    o.back().message = "test message";
    o.back().progress = 0.5;
    o.back().add_to_ceph_s = true;
    return o;
  }
};
// 供进度事件表逐条编码和恢复。
WRITE_CLASS_ENCODER(ProgressEvent)

// 主节点按池编号维护待提交记录，MgrStatMonitor 在同一把锁下更新和编码这张表。
struct PoolAvailability {
  // 每次统计从 OSDMap 刷新名称，池改名不改变外层索引。
  std::string pool_name  = "";
  // 新增池或清空历史统计时重新记录统计起点。
  utime_t started_at = ceph_clock_now();
  // 按整秒累计，当前恢复分支也把距上次不可用采样的间隔加到这里。
  uint64_t uptime = 0;
  // 可用状态下计算下一段时长的起点，连续可用时每次采样都会推进。
  utime_t last_uptime = ceph_clock_now();
  // 连续两次采样均不可用时累加其间的秒数。
  uint64_t downtime = 0;
  // 转入不可用时设置，此后每次连续不可用采样都更新计时起点。
  utime_t last_downtime = ceph_clock_now();
  // 仅从可用转为不可用时加一，同一次故障持续多个采样周期只计一次。
  uint64_t num_failures = 0;
  // 初始按可用处理，后续依据摘要中该池的不可用 PG 集合是否为空更新。
  bool is_avail = true;

  // 清空统计时用默认对象替换旧记录，同时重置计数和计时起点。
  PoolAvailability() {}

  void dump(ceph::Formatter *f) const {
    ceph_assert(f != NULL);
    f->dump_stream("pool_name") << pool_name;
    f->dump_stream("started_at") << started_at;
    f->dump_int("uptime", uptime);
    f->dump_stream("last_uptime") << last_uptime;
    f->dump_int("downtime", downtime);
    f->dump_stream("last_downtime") << last_downtime;
    f->dump_int("num_failures", num_failures);
    f->dump_bool("is_avail", is_avail);
  }

  // 随统计服务版本保存累计量和采样起点，便于后续继续计时。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(pool_name, bl);
    encode(started_at, bl);
    // 每项累计秒数后紧跟对应的时间戳。
    encode(uptime, bl);
    encode(last_uptime, bl);
    encode(downtime, bl);
    encode(last_downtime, bl);
    // 同时保留故障次数和最近状态，下一次采样才能识别新故障。
    encode(num_failures, bl);
    encode(is_avail, bl);
    ENCODE_FINISH(bl);
  }

  // 从已提交的统计版本恢复单池历史，覆盖构造时设置的本地时间。
  void decode(ceph::buffer::list::const_iterator &p) {
    DECODE_START(1, p);
    decode(pool_name, p);
    decode(started_at, p);
    // 按写入顺序恢复两组累计秒数和计时起点。
    decode(uptime, p);
    decode(last_uptime, p);
    decode(downtime, p);
    decode(last_downtime, p);
    // 最后恢复故障计数及决定下次状态转换的可用标志。
    decode(num_failures, p);
    decode(is_avail, p);
    DECODE_FINISH(p);
  }

  static std::list<PoolAvailability> generate_test_instances() {
    std::list<PoolAvailability> o;
    o.emplace_back();
    o.back().started_at = utime_t(123, 456);
    o.back().last_uptime = utime_t(123, 456);
    o.back().last_downtime = utime_t(123, 456);
    o.emplace_back();
    o.back().pool_name = "foo";
    o.back().started_at = utime_t(123, 456);
    o.back().uptime = 100;
    o.back().last_uptime = utime_t(123, 456);
    o.back().downtime = 15;
    o.back().last_downtime = utime_t(123, 456);
    o.back().num_failures = 2;
    o.back().is_avail = true;
    return o;
  }  
};
// 让按池编号组织的统计表复用单池记录的版本格式。
WRITE_CLASS_ENCODER(PoolAvailability)

#endif
