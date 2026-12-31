// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_TYPES_H
#define CEPH_OSD_TYPES_H

#include <atomic>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <ostream>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <variant>

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#ifdef WITH_CRIMSON
#include <boost/smart_ptr/local_shared_ptr.hpp>
#endif

#include "include/mempool.h"
#include "common/fmt_common.h"

#include "msg/msg_types.h"
#include "include/common_fwd.h" // for CephContext
#include "include/compat.h"
#include "include/container_ios.h"
#include "include/errorcode32.h"
#include "include/utime.h"
#include "include/CompatSet.h"
#include "common/bitset_set.h"
#include "common/dout.h"
#include "common/histogram.h" // for pow2_hist_t
#include "include/interval_set.h"
#include "include/inline_memory.h"
#include "common/hobject.h"
#include "common/ceph_mutex.h"
#include "HitSet.h"
#include "librados/ListObjectImpl.h"
#include "pg_features.h"
#include "ECTypes.h" // for raw_shard_id_t

namespace ceph { class Formatter; }
class CrushWrapper;
class SnapContext;

// 卷标用于识别磁盘格式，具体哪些特性会阻止旧程序打开卷由超级块的兼容集记录。
#define CEPH_OSD_ONDISK_MAGIC "ceph osd volume v026"

// 下面的编号是持久化的不兼容特性标识，已有编号不能随声明顺序重排。
#define CEPH_OSD_FEATURE_INCOMPAT_BASE CompatSet::Feature(1, "initial feature set(~v.18)")
#define CEPH_OSD_FEATURE_INCOMPAT_PGINFO CompatSet::Feature(2, "pginfo object")
#define CEPH_OSD_FEATURE_INCOMPAT_OLOC CompatSet::Feature(3, "object locator")
#define CEPH_OSD_FEATURE_INCOMPAT_LEC  CompatSet::Feature(4, "last_epoch_clean")
#define CEPH_OSD_FEATURE_INCOMPAT_CATEGORIES  CompatSet::Feature(5, "categories")
#define CEPH_OSD_FEATURE_INCOMPAT_HOBJECTPOOL  CompatSet::Feature(6, "hobjectpool")
#define CEPH_OSD_FEATURE_INCOMPAT_BIGINFO CompatSet::Feature(7, "biginfo")
#define CEPH_OSD_FEATURE_INCOMPAT_LEVELDBINFO CompatSet::Feature(8, "leveldbinfo")
#define CEPH_OSD_FEATURE_INCOMPAT_LEVELDBLOG CompatSet::Feature(9, "leveldblog")
#define CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER CompatSet::Feature(10, "snapmapper")
#define CEPH_OSD_FEATURE_INCOMPAT_SHARDS CompatSet::Feature(11, "sharded objects")
#define CEPH_OSD_FEATURE_INCOMPAT_HINTS CompatSet::Feature(12, "transaction hints")
#define CEPH_OSD_FEATURE_INCOMPAT_PGMETA CompatSet::Feature(13, "pg meta object")
#define CEPH_OSD_FEATURE_INCOMPAT_MISSING CompatSet::Feature(14, "explicit missing set")
#define CEPH_OSD_FEATURE_INCOMPAT_FASTINFO CompatSet::Feature(15, "fastinfo pg attr")
#define CEPH_OSD_FEATURE_INCOMPAT_RECOVERY_DELETES CompatSet::Feature(16, "deletes in missing set")
#define CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER2 CompatSet::Feature(17, "new snapmapper key structure")


/// pool priority range set by user
// 池优先级在各类恢复任务的基准值上微调，正负偏移共用同一上限。
#define OSD_POOL_PRIORITY_MAX 10
#define OSD_POOL_PRIORITY_MIN -OSD_POOL_PRIORITY_MAX

/// min recovery priority for MBackfillReserve
#define OSD_RECOVERY_PRIORITY_MIN 0

// base pool-migration priority
// 迁移、普通回填、降级回填和恢复依次提高基准优先级。
#define OSD_POOL_MIGRATION_PRIORITY_BASE 60

/// base backfill priority for MBackfillReserve
#define OSD_BACKFILL_PRIORITY_BASE 100

/// base backfill priority for MBackfillReserve (degraded PG)
#define OSD_BACKFILL_DEGRADED_PRIORITY_BASE 140

/// base recovery priority for MBackfillReserve
#define OSD_RECOVERY_PRIORITY_BASE 180

/// base backfill priority for MBackfillReserve (inactive PG)
// PG 无法提供服务时，回填和恢复使用相同的较高基准值。
#define OSD_BACKFILL_INACTIVE_PRIORITY_BASE 220

/// base recovery priority for MRecoveryReserve (inactive PG)
#define OSD_RECOVERY_INACTIVE_PRIORITY_BASE 220

/// max manually/automatically set recovery priority for MBackfillReserve
// 普通恢复的上限留出两个更高的值，供强制回填和强制恢复使用。
#define OSD_RECOVERY_PRIORITY_MAX 253

/// backfill priority for MBackfillReserve, when forced manually
#define OSD_BACKFILL_PRIORITY_FORCED 254

/// recovery priority for MRecoveryReserve, when forced manually
#define OSD_RECOVERY_PRIORITY_FORCED 255

/// priority for pg deletion when osd is not fullish
// 空间越紧张，删除任务越靠前，以便尽早释放容量。
#define OSD_DELETE_PRIORITY_NORMAL 179

/// priority for pg deletion when osd is approaching full
#define OSD_DELETE_PRIORITY_FULLISH 219

/// priority when more full
#define OSD_DELETE_PRIORITY_FULL 255

// 集合枚举用对象排序键记录续读位置，调用方可从该边界继续扫描。
typedef hobject_t collection_list_handle_t;

/// convert a single CPEH_OSD_FLAG_* to a std::string
const char *ceph_osd_flag_name(unsigned flag);
/// convert a single CEPH_OSD_OF_FLAG_* to a std::string
const char *ceph_osd_op_flag_name(unsigned flag);

/// convert CEPH_OSD_FLAG_* op flags to a std::string
std::string ceph_osd_flag_string(unsigned flags);
/// conver CEPH_OSD_OP_FLAG_* op flags to a std::string
std::string ceph_osd_op_flag_string(unsigned flags);
/// conver CEPH_OSD_ALLOC_HINT_FLAG_* op flags to a std::string
std::string ceph_osd_alloc_hint_flag_string(unsigned flags);

typedef std::map<std::string,std::string> osd_alert_list_t;
/// map osd id -> alert_list_t
typedef std::map<int, osd_alert_list_t> osd_alerts_t;
void dump(ceph::Formatter* f, const osd_alerts_t& alerts);


// 用连续区间压缩快照编号，区间索引的内存计入 OSDMap。
typedef interval_set<
  snapid_t,
  mempool::osdmap::flat_map> snap_interval_set_t;

// 每个分片编号占一个位，集合容量为 128 个编号。
using shard_id_set = bitset_set<128, shard_id_t>;
WRITE_CLASS_DENC(shard_id_set)

// 区分单键删除、写入和范围删除，后者需要解释区间边界。
enum class OmapUpdateType : uint8_t {Remove, Insert, RemoveRange};

/**
 * osd request identifier
 *
 * caller name + incarnation# + tid to unique identify this request.
 */
// 主 PG 用这个三元组查找写入或缓存请求的历史结果，重发应沿用原请求身份。
struct osd_reqid_t {
  // MOSDOp 未显式给出实体和事务号时，用原始来源、实例号和消息头事务号还原请求身份。
  entity_name_t name; // who
  // 发起方分配的事务号只在相应实体及其实例范围内区分请求。
  ceph_tid_t    tid;
  // 实例号用于区分同一实体不同实例重复使用的事务号。
  int32_t       inc;  // incarnation

  // 默认值可充当无客户端请求的占位符，日志建索引时还会检查操作类型。
  osd_reqid_t()
    : tid(0), inc(0)
  {}
  // 构造参数先给实例号再给事务号，注意与下方编码顺序的差异。
  osd_reqid_t(const entity_name_t& a, int i, ceph_tid_t t)
    : name(a), tid(t), inc(i)
  {}

  // 请求标识按实体、事务号、实例号写入，解码必须遵循同一顺序。
  DENC(osd_reqid_t, v, p) {
    // 专用编码宏把兼容版本固定为 2，此处结构版本也为 2。
    DENC_START_OSD_REQID(2, 2, p);
    denc(v.name, p);
    denc(v.tid, p);
    denc(v.inc, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<osd_reqid_t> generate_test_instances();
};
WRITE_CLASS_DENC(osd_reqid_t)



// 标识某个 OSD 承担的 PG 分片，恢复时可据此区分同一对象的不同数据来源。
struct pg_shard_t {
  // 映射中的空槽使用这个正值，与尚未指定目标的负值分开。
  static const int32_t NO_OSD = 0x7fffffff;
  // 记录承载分片的 OSD 编号，复制后端按完整成员身份逐个核销提交确认。
  int32_t osd;
  // 纠删码池还需指出条带中的分片位置，副本池使用 NO_SHARD。
  shard_id_t shard;
  // 尚未选定节点时把 OSD 编号置为负一。
  pg_shard_t() : osd(-1), shard(shard_id_t::NO_SHARD) {}
  // 仅指定节点适用于无需区分分片位置的副本。
  explicit pg_shard_t(int osd) : osd(osd), shard(shard_id_t::NO_SHARD) {}
  // 对纠删码成员同时保留节点和分片号。
  pg_shard_t(int osd, shard_id_t shard) : osd(osd), shard(shard) {}
  // 这里只判断节点是否尚未指定，NO_OSD 空槽不会命中。
  bool is_undefined() const {
    return osd == -1;
  }
  std::string get_osd() const { return (osd == NO_OSD ? "NONE" : std::to_string(osd)); }
  // 把节点和分片作为一个成员身份传递给对端。
  void encode(ceph::buffer::list &bl) const;
  // 从当前位置依次恢复成员的两个标识。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_shard_t> generate_test_instances() {
    std::list<pg_shard_t> o;
    o.emplace_back();
    o.push_back(pg_shard_t(1));
    o.push_back(pg_shard_t(1, shard_id_t(2)));
    return o;
  }
  // 集合先按节点再按分片区分成员，不能只按节点去重。
  auto operator<=>(const pg_shard_t&) const = default;
};
WRITE_CLASS_ENCODER(pg_shard_t)
std::ostream& operator<<(std::ostream &lhs, const pg_shard_t &rhs);

// 按对象汇集持有它的分片，供逐对象判断恢复条件。
using HobjToShardSetMapping = std::map<hobject_t, std::set<pg_shard_t>>;

// 具体后端根据编码方式判断现有分片能否重建数据。
class IsPGRecoverablePredicate {
public:
  /**
   * have encodes the shards available
   */
  // 副本池有一份可用副本即可恢复，纠删码池要由编码插件判断现有片能否解码。
  virtual bool operator()(const std::set<pg_shard_t> &have) const = 0;
  virtual ~IsPGRecoverablePredicate() {}
};

// 让后端独立判断当前成员能否服务读取，恢复条件与读取条件可分别实现。
class IsPGReadablePredicate {
public:
  /**
   * have encodes the shards available
   */
  // 副本池要求本地成员在集合中，纠删码池还要求现有片足以恢复数据。
  virtual bool operator()(const std::set<pg_shard_t> &have) const = 0;
  virtual ~IsPGReadablePredicate() {}
};

std::ostream& operator<<(std::ostream& out, const osd_reqid_t& r);

// 只有三个字段都相同才能复用请求结果，哈希相同还需经过这里确认。
inline bool operator==(const osd_reqid_t& l, const osd_reqid_t& r) {
  return (l.name == r.name) && (l.inc == r.inc) && (l.tid == r.tid);
}
// 任一身份分量变化都应视作另一个请求。
inline bool operator!=(const osd_reqid_t& l, const osd_reqid_t& r) {
  return (l.name != r.name) || (l.inc != r.inc) || (l.tid != r.tid);
}
// 有序容器先分实体和实例，再按事务号排序，这个顺序不代表 PG 提交顺序。
inline bool operator<(const osd_reqid_t& l, const osd_reqid_t& r) {
  return std::tie(l.name, l.inc, l.tid) < std::tie(r.name, r.inc, r.tid);
}
// 含等号的比较沿用同一字典序。
inline bool operator<=(const osd_reqid_t& l, const osd_reqid_t& r) {
  return std::tie(l.name, l.inc, l.tid) <= std::tie(r.name, r.inc, r.tid);
}
// 反向比较复用已有顺序，避免引入另一套请求排序规则。
inline bool operator>(const osd_reqid_t& l, const osd_reqid_t& r) { return !(l <= r); }
inline bool operator>=(const osd_reqid_t& l, const osd_reqid_t& r) { return !(l < r); }

namespace std {
  // 请求索引只用数值部分选桶，实体类型不同也可能落在同一桶。
  template<> struct hash<osd_reqid_t> {
    size_t operator()(const osd_reqid_t &r) const { 
      static hash<uint64_t> H;
      // 异或允许碰撞，最终用完整请求标识判等。
      return H(r.name.num() ^ r.tid ^ r.inc);
    }
  };
} // namespace std


// -----

// a locator constrains the placement of an object.  mainly, which pool
// does it go in.
// 定位信息与对象名分开传递，OSDMap 据此选择池并计算原始 PG 种子。
struct object_locator_t {
  // You specify either the hash or the key -- not both
  // 指定目标池，负一表示尚无有效定位。
  std::int64_t pool;     ///< pool id
  // 非空时替代对象名参与散列，使不同名称的对象可以采用相同的放置键。
  std::string key;       ///< key string (if non-empty)
  // 命名空间既区分同名对象，也参与常规散列。
  std::string nspace;    ///< namespace
  // 非负值直接提供原始种子，此时编码要求放置键为空。
  std::int64_t hash;     ///< hash position (if >= 0)

  // 空定位同时关闭显式散列，便于作为无重定向的默认值。
  explicit object_locator_t()
    : pool(-1), hash(-1) {}
  // 只给池时使用默认命名空间并由对象名决定放置。
  explicit object_locator_t(int64_t po)
    : pool(po), hash(-1)  {}
  // 非负种子可跳过散列计算，但 OSDMap 找不到目标池时仍返回 -ENOENT。
  explicit object_locator_t(int64_t po, int64_t ps)
    : pool(po), hash(ps)  {}
  // 指定命名空间后仍由常规路径计算散列。
  explicit object_locator_t(int64_t po, std::string_view ns)
    : pool(po), nspace(ns), hash(-1) {}
  // 即使跳过散列计算也要保留命名空间以识别对象。
  explicit object_locator_t(int64_t po, std::string_view ns, int64_t ps)
    : pool(po), nspace(ns), hash(ps) {}
  // 选择放置键后将显式散列留为负一，避免两种定位依据冲突。
  explicit object_locator_t(int64_t po, std::string_view ns, std::string_view s)
    : pool(po), key(s), nspace(ns), hash(-1) {}
  // 从对象恢复池、键和命名空间，后续重新计算位置，不沿用对象中缓存的散列。
  explicit object_locator_t(const hobject_t& soid)
    : pool(soid.pool), key(soid.get_key()), nspace(soid.nspace), hash(-1) {}

  // 映射前用池号查找对应的池配置。
  int64_t get_pool() const {
    return pool;
  }

  // 复用定位器前清除所有上次请求留下的放置条件。
  void clear() {
    pool = -1;
    key = "";
    nspace = "";
    hash = -1;
  }

  // 空值只看池号，空键和默认命名空间本身都是合法输入。
  bool empty() const {
    return pool == -1;
  }

  // 写出显式散列时要求解码方至少支持版本 6，避免老端忽略指定位置。
  void encode(ceph::buffer::list& bl) const;
  // 兼容旧池号宽度，缺少散列字段时恢复为负一，并检查键与散列互斥。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<object_locator_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(object_locator_t)

// 比较完整定位条件，即使两个定位器恰好映射到同一 PG 也可能不同。
inline bool operator==(const object_locator_t& l, const object_locator_t& r) {
  return l.pool == r.pool && l.key == r.key && l.nspace == r.nspace && l.hash == r.hash;
}
// 复用全字段判等以识别任一定位条件的变化。
inline bool operator!=(const object_locator_t& l, const object_locator_t& r) {
  return !(l == r);
}

std::ostream& operator<<(std::ostream& out, const object_locator_t& loc);

// OSD 在回复中给出新的请求目标，Objecter 据此调整后续寻址。
struct request_redirect_t {
private:
  // 新定位器整体替换旧值，包括其中的空键和空命名空间。
  object_locator_t redirect_locator; ///< this is authoritative
  // 只有显式提供非空名称才改变请求的对象名。
  std::string redirect_object; ///< If non-empty, the request goes to this object name
  // 池迁移另带对象排序边界，供客户端更新迁移进度。
  std::optional<hobject_t> redirect_migration_watermark; ///< Migration watermark for pool migration

  friend std::ostream& operator<<(std::ostream& out, const request_redirect_t& redir);
public:

  // 默认没有目标池或改名要求。
  request_redirect_t() {}
  // 跨池重定向保留原有定位条件，仅替换池号。
  explicit request_redirect_t(const object_locator_t& orig, int64_t rpool) :
      redirect_locator(orig) { redirect_locator.pool = rpool; }
  // 主 PG 只传已提交的迁移水位，避免客户端把尚未迁完的对象直接发往目标池。
  explicit request_redirect_t(const object_locator_t& orig, int64_t rpool, hobject_t migration_watermark) :
      redirect_locator(orig) {
    // 先确定目标池，再保存与本次迁移对应的对象边界。
    redirect_locator.pool = rpool;
    redirect_migration_watermark = migration_watermark;
  }
  // 已知完整目标时直接采用给定定位器。
  explicit request_redirect_t(const object_locator_t& rloc) :
      redirect_locator(rloc) {}
  // 同时指定定位信息和替代对象名，供对象级重定向使用。
  explicit request_redirect_t(const object_locator_t& orig,
                              const std::string& robj) :
      redirect_locator(orig), redirect_object(robj) {}

  // 水位不单独构成目标，只有定位器和名称都空才算无重定向。
  bool empty() const { return redirect_locator.empty() &&
			      redirect_object.empty(); }

  // Objecter 处理普通重定向时改写目标后重新提交，池迁移另按水位决定重发范围。
  void combine_with_locator(object_locator_t& orig, std::string& obj) const {
    // 即使新定位器某些字段为空，也不能从原定位器逐项补回。
    orig = redirect_locator;
    // 未指定改名时保留调用方原来的对象名。
    if (!redirect_object.empty())
      obj = redirect_object;
  }
  // 水位存在即表示池迁移，指定 OSD 的直读按 -EAGAIN 处理，允许重试时才重新选路。
  bool is_pool_migration() const {
    return redirect_migration_watermark.has_value();
  }
  // 调用方先判定为迁移，再把回复中的边界复制到输出对象。
  void update_migration_watermark(hobject_t & obj) const {
    // 普通重定向没有可解引用的水位。
    ceph_assert(is_pool_migration());
    obj = *redirect_migration_watermark;
  }
  // 编码保留废弃指令的长度槽，版本 2 在其后追加可选水位。
  void encode(ceph::buffer::list& bl) const;
  // 读取旧消息时跳过遗留指令字节，只有版本 2 及以上才读取水位。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<request_redirect_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(request_redirect_t)

std::ostream& operator<<(std::ostream& out, const request_redirect_t& redir);

/**
 * osd_core_hint_t
 *
 * Sent by a Crimson OSD in MOSDOpReply (an optional field of v9, which
 * older decoders ignore): the reactor core that owns the PG addressed by
 * the op, and the port on which that core accepts client connections -
 * on the IP of the OSD's address the client already uses. Advisory only:
 * an op sent to any of the OSD's addresses is still served. Versioned, so
 * that it may carry more (e.g. a per-core IP) later.
 */
// Crimson 通过回复提示客户端应连接哪个核心，客户端仍可使用原有地址。
struct osd_core_hint_t {
  // 标识负责目标 PG 的反应器核心。
  uint16_t core = 0;  // no more cores than ports
  // 端口与客户端正在使用的 OSD 地址搭配使用。
  uint16_t port = 0;

  // 默认构造将两个提示值清零。
  osd_core_hint_t() = default;
  // 同时保存核心和对应监听端口，供后续连接选择使用。
  osd_core_hint_t(uint16_t core, uint16_t port)
    : core(core), port(port) {}

  // 核心或端口变化都意味着提示发生变化。
  bool operator==(const osd_core_hint_t&) const = default;

  // 按独立版本封装提示，便于回复协议扩展。
  void encode(ceph::buffer::list& bl) const;
  // 从回复的可选字段恢复核心与端口。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<osd_core_hint_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(osd_core_hint_t)

namespace fmt {
template <>
struct formatter<osd_core_hint_t> {
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const osd_core_hint_t& h, FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "core {} port {}", h.core, h.port);
  }
};
} // namespace fmt

// Internal OSD op flags - set by the OSD based on the op types
// 一个请求可合并多个子操作，权限、读写排序和缓存处理分别检查相应标志位。
enum {
  // 标记常规读取需求，允许与写入位同时出现。
  CEPH_OSD_RMW_FLAG_READ        = (1 << 1),
  // 可能修改对象的请求需要进入写入检查路径。
  CEPH_OSD_RMW_FLAG_WRITE       = (1 << 2),
  // 对象类方法声明的读权限单独记录。
  CEPH_OSD_RMW_FLAG_CLASS_READ  = (1 << 3),
  // 类方法即使没有显式写子操作也可能要求写权限。
  CEPH_OSD_RMW_FLAG_CLASS_WRITE = (1 << 4),
  // PG 级操作无需按普通单对象操作解释。
  CEPH_OSD_RMW_FLAG_PGOP        = (1 << 5),
  // 缓存操作也可能改变状态，主 PG 会为其检查重复请求。
  CEPH_OSD_RMW_FLAG_CACHE       = (1 << 6),
  // 要求将对象提升至缓存层后再处理。
  CEPH_OSD_RMW_FLAG_FORCE_PROMOTE   = (1 << 7),
  // 跳过常规缓存层处理入口。
  CEPH_OSD_RMW_FLAG_SKIP_HANDLE_CACHE = (1 << 8),
  // 即使存在缓存层也抑制提升动作。
  CEPH_OSD_RMW_FLAG_SKIP_PROMOTE      = (1 << 9),
  // 请求要求按写入顺序执行，主端再结合是否读取数据选择写锁或排他锁。
  CEPH_OSD_RMW_FLAG_RWORDERED         = (1 << 10),
  // 允许写回复携带逐操作结果，重发时需能恢复这些结果。
  CEPH_OSD_RMW_FLAG_RETURNVEC = (1 << 11),
  // 有写入排序要求且要读取对象内容时，主端需用排他锁阻止读写越序。
  CEPH_OSD_RMW_FLAG_READ_DATA  = (1 << 12),
  // 纠删码直读优先读取本地片，遇到 -EIO 时转入修复判断。
  CEPH_OSD_RMW_FLAG_EC_DIRECT_READ  = (1 << 13),
  // 非直读的纠删码请求置此位时同步读取，否则由读完成回调继续执行。
  CEPH_OSD_RMW_FLAG_EC_SYNC_READ    = (1 << 14),
  // 纠删码池声明类方法读权限时就置位，按写排序的读请求因此要取排他锁。
  CEPH_OSD_RMW_FLAG_CLASS_READ_DATA = (1 << 15),
  // 限制请求只能由主分片处理。
  CEPH_OSD_RMW_FLAG_PRIMARY_ONLY    = (1 << 16),
};


// pg stuff

// 超级块对象与其 OMAP 键使用约定名称，供启动时定位本地状态。
#define OSD_SUPERBLOCK_GOBJECT ghobject_t(hobject_t(sobject_t(object_t("osd_superblock"), 0)))
#define OSD_SUPERBLOCK_OMAP_KEY "osd_superblock"

// placement seed (a hash value)
// 原始散列与归并后的 PG 种子共用这个无符号宽度。
typedef uint32_t ps_t;

// old (v1) pg_t encoding (wrap old struct ceph_pg)
// 旧版 PG 标识按协议结构的原始布局读写。
struct old_pg_t {
  ceph_pg v;
  // 保持旧结构的字段宽度和排列，供旧协议使用。
  void encode(ceph::buffer::list& bl) const {
    ceph::encode_raw(v, bl);
  }
  // 从迭代器取出完整旧结构后再转换为当前标识。
  void decode(ceph::buffer::list::const_iterator& bl) {
    ceph::decode_raw(v, bl);
  }
};
WRITE_CLASS_ENCODER(old_pg_t)

// placement group id
// 池号限定 PG 编号空间，种子是否已按池的 PG 数归并取决于调用阶段。
struct pg_t {
  // 池号采用 64 位，转换到旧格式前必须检查表示范围。
  uint64_t m_pool;
  // 种子低位决定对象在 PG 分裂后的归属。
  uint32_t m_seed;

  // 默认构造将池与种子清零。
  pg_t() : m_pool(0), m_seed(0) {}
  // 构造时先传种子再传池号，与成员声明顺序相反。
  constexpr pg_t(ps_t seed, uint64_t pool) :
    m_pool(pool), m_seed(seed) {}
  // 从协议结构提取池和种子，丢弃废弃的首选节点信息。
  // cppcheck-suppress noExplicitConstructor
  pg_t(const ceph_pg& cpg) :
    m_pool(cpg.pool), m_seed(cpg.ps) {}

  // 旧包装类型也通过协议结构转换到当前表示。
  // cppcheck-suppress noExplicitConstructor
  pg_t(const old_pg_t& opg) {
    *this = opg.v;
  }

  // 为仍使用窄池号的消费者生成旧格式。
  old_pg_t get_old_pg() const {
    old_pg_t o;
    // 超出旧格式可表示范围时终止转换，防止截断后指向其他池。
    ceph_assert(m_pool < 0xffffffffull);
    o.v.pool = m_pool;
    o.v.ps = m_seed;
    // 旧字段写负一表示不指定首选节点。
    o.v.preferred = (__s16)-1;
    return o;
  }

  // 取出当前种子，不在这里按池规模归并。
  ps_t ps() const {
    return m_seed;
  }
  // 以有符号池号与对象和池配置接口衔接。
  int64_t pool() const {
    return m_pool;
  }

  // 为最大池号、十六进制种子、后缀和结束符预留空间。
  static const uint8_t calc_name_buf_size = 36;  // max length for max values len("18446744073709551615.ffffffff") + future suffix len("_head") + '\0'
  // 从缓冲区末端反向拼接名称，返回实际字符串起点。
  char *calc_name(char *buf, const char *suffix_backwords) const;

  // 归并或分裂计算可单独改写种子。
  void set_ps(ps_t p) {
    m_seed = p;
  }
  // 更换所属池时保留现有种子。
  void set_pool(uint64_t p) {
    m_pool = p;
  }

  // 清除最高有效种子位得到上一级父 PG。
  pg_t get_parent() const;
  // 按旧 PG 数对当前种子做稳定取模，得到旧布局中的祖先。
  pg_t get_ancestor(unsigned old_pg_num) const;

  // 向有长度上限的缓冲区输出池号和种子。
  int print(char *o, int maxlen) const;
  // 按十进制池号和十六进制种子解析 PG 名称。
  bool parse(const char *s);

  // 扩容时判断是否产生子 PG，调用方可传空指针省去子集合输出。
  bool is_split(unsigned old_pg_num, unsigned new_pg_num, std::set<pg_t> *pchildren) const;

  // 缩容时判断本 PG 是否被并入其他 PG，按需返回接收方。
  bool is_merge_source(unsigned old_pg_num, unsigned new_pg_num, pg_t *parent) const;
  // 只有缩容后仍存在且反向扩容会产生子 PG 的成员才是合并目标。
  bool is_merge_target(unsigned old_pg_num, unsigned new_pg_num) const {
    return ps() < new_pg_num && is_split(new_pg_num, old_pg_num, nullptr);
  }

  /**
   * Returns b such that for all object o:
   *   ~((~0)<<b) & o.hash) == 0 iff o is in the pg for *this
   */
  // 根据当前 PG 数计算本 PG 匹配对象所需的低位数。
  unsigned get_split_bits(unsigned pg_num) const;

  // 对存储层对象同时检查逻辑池与散列低位，临时池按逻辑归属匹配。
  bool contains(int bits, const ghobject_t& oid) const {
    return
      (int64_t)m_pool == oid.hobj.get_logical_pool() &&
      oid.match(bits, ps());
  }
  // 普通对象也须先匹配池号，单凭种子无法区分跨池对象。
  bool contains(int bits, const hobject_t& oid) const {
    return
      (int64_t)m_pool == oid.get_logical_pool() &&
      oid.match(bits, ps());
  }

  // 构造按对象顺序扫描本 PG 时的起始边界。
  hobject_t get_hobj_start() const;
  // 结束边界取决于当前分裂位数，池扩缩后需要重新计算。
  hobject_t get_hobj_end(unsigned pg_num) const;

  // strong ordering is supported
  // 默认顺序先比较池号再比较种子。
  auto operator<=>(const pg_t&) const noexcept = default;

  // 写出当前 PG 标识以供消息或持久化记录引用。
  void encode(ceph::buffer::list& bl) const;
  // 读取当前表示并推进输入迭代器。
  void decode(ceph::buffer::list::const_iterator& bl);
  // 专门读取旧布局，保留旧记录的池和种子含义。
  void decode_old(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_t)

std::ostream& operator<<(std::ostream& out, const pg_t &pg);

namespace std {
  // 池号的高低两半都参与选桶，避免只用种子聚集不同池的 PG。
  template<> struct hash< pg_t >
  {
    size_t operator()( const pg_t& x ) const
    {
      static hash<uint32_t> H;
      // xor (s32)-1 in there to preserve original m_preferred result (paranoia!)
      return H((x.pool() & 0xffffffff) ^ (x.pool() >> 32) ^ x.ps() ^ (int32_t)(-1));
    }
  };
} // namespace std

// 在逻辑 PG 上附加本地分片号，供集合与 PG 元数据寻址。
struct spg_t {
  // 池号与种子共同选择逻辑 PG。
  pg_t pgid;
  // 分片号选择该 PG 的具体编码片，副本池不区分片号。
  shard_id_t shard;
  // 默认不指定分片位置。
  spg_t() : shard(shard_id_t::NO_SHARD) {}
  // 已知分片位置时完整保存二者。
  constexpr spg_t(pg_t pgid, shard_id_t shard) : pgid(pgid), shard(shard) {}
  // 单从 PG 构造时不会推断纠删码片号。
  explicit spg_t(pg_t pgid) : pgid(pgid), shard(shard_id_t::NO_SHARD) {}
  // 同一 PG 的不同片在有序索引中各占一项。
  auto operator<=>(const spg_t&) const = default;
  // 分裂位数由逻辑 PG 决定，各片使用相同边界。
  unsigned get_split_bits(unsigned pg_num) const {
    return pgid.get_split_bits(pg_num);
  }
  // 返回父 PG 中与当前片号对应的分片。
  spg_t get_parent() const {
    return spg_t(pgid.get_parent(), shard);
  }
  // 取逻辑种子供分队列或匹配对象使用。
  ps_t ps() const {
    return pgid.ps();
  }
  // 各分片共享所属池号。
  uint64_t pool() const {
    return pgid.pool();
  }
  // 已确定本地角色后可单独更新分片号。
  void reset_shard(shard_id_t s) {
    shard = s;
  }

  // 名称缓冲区还需容纳分片标记及十进制片号。
  static const uint8_t calc_name_buf_size = pg_t::calc_name_buf_size + 4; // 36 + len('s') + len("255");
  // 反向写入带分片后缀的名称并返回起点。
  char *calc_name(char *buf, const char *suffix_backwords) const;
  // and a (limited) version that uses an internal buffer:
  // 返回独立持有的分片名称。
  std::string calc_name_sring() const;
 
  // 从文本同时解析 PG 和可选分片号。
  bool parse(const char *s);
  // 字符串输入复用同一解析规则。
  bool parse(const std::string& s) {
    return parse(s.c_str());
  }

  // 回溯旧布局时保留原分片位置。
  spg_t get_ancestor(unsigned old_pg_num) const {
    return spg_t(pgid.get_ancestor(old_pg_num), shard);
  }

  // 先在逻辑 PG 上判断分裂，再为调用方补回分片号。
  bool is_split(unsigned old_pg_num, unsigned new_pg_num,
		std::set<spg_t> *pchildren) const {
    std::set<pg_t> _children;
    // 只问是否分裂时不收集子 PG。
    std::set<pg_t> *children = pchildren ? &_children : NULL;
    // 将旧规模和新规模交给逻辑 PG 计算。
    bool is_split = pgid.is_split(old_pg_num, new_pg_num, children);
    // 确有子 PG 且请求输出时才填充集合。
    if (pchildren && is_split) {
      // 为每个新 PG 构造同一分片位置的标识。
      for (std::set<pg_t>::iterator i = _children.begin();
	   i != _children.end();
	   ++i) {
	pchildren->insert(spg_t(*i, shard));
      }
    }
    // 即使未请求输出集合也返回分裂判定。
    return is_split;
  }
  // 合并接收方由种子和规模变化决定。
  bool is_merge_target(unsigned old_pg_num, unsigned new_pg_num) const {
    return pgid.is_merge_target(old_pg_num, new_pg_num);
  }
  // 判断是否被合并，成功时可输出同分片的父 PG。
  bool is_merge_source(unsigned old_pg_num, unsigned new_pg_num,
		       spg_t *parent) const {
    // 复制当前标识以保留片号，仅让下层改写逻辑 PG。
    spg_t out = *this;
    bool r = pgid.is_merge_source(old_pg_num, new_pg_num, &out.pgid);
    // 失败或未提供输出地址时不写回父标识。
    if (r && parent) {
      *parent = out;
    }
    return r;
  }

  // 判断是否省略了分片维度。
  bool is_no_shard() const {
    return shard == shard_id_t::NO_SHARD;
  }

  // PG 元数据对象与业务对象分开命名，并绑定到具体分片。
  ghobject_t make_pgmeta_oid() const {
    return ghobject_t::make_pgmeta(pgid.pool(), pgid.ps(), shard);
  }

  // 快照反向索引使用专用对象标识，避免与 PG 元数据混用。
  ghobject_t make_snapmapper_oid() const {
    return ghobject_t::make_snapmapper(pgid.pool(), pgid.ps(), shard);
  }

  // 将逻辑 PG 和分片号一起序列化。
  void encode(ceph::buffer::list &bl) const;
  // 解码后可用于定位本地分片集合。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<spg_t> generate_test_instances() {
    std::list<spg_t> o;
    o.emplace_back();
    o.push_back(spg_t(pg_t(1, 2), shard_id_t(3)));
    return o;
  }
  // 临时对象沿用 PG 种子和分片号，使用派生的临时池隔离名称。
  ghobject_t make_temp_ghobject(const std::string& name) const {
    return ghobject_t(
      hobject_t(object_t(name), "", CEPH_NOSNAP,
		pgid.ps(),
		// 从逻辑池生成临时池号，归属检查仍能还原原池。
		hobject_t::get_temp_pool(pgid.pool()),
		""),
      ghobject_t::NO_GEN,
      shard);
  }

  // 按种子对非零队列数取模，同一逻辑 PG 的各片得到相同下标。
  unsigned hash_to_shard(unsigned num_shards) const {
    return ps() % num_shards;
  }
};
WRITE_CLASS_ENCODER(spg_t)

namespace std {
  // 哈希容器还混入分片号，以区分同一 PG 的多个片。
  template<> struct hash< spg_t >
  {
    size_t operator()( const spg_t& x ) const
      {
      static hash<uint32_t> H;
      // Historically a "shard" was an int8_t, hence the unexpected cast in
      // this XOR.
      return H(hash<pg_t>()(x.pgid) ^ static_cast<int8_t>(x.shard));
    }
  };
} // namespace std

std::ostream& operator<<(std::ostream& out, const spg_t &pg);

// ----------------------

// 存储层用集合标识区分全局元数据、PG 数据及临时数据。
class coll_t {
  // 类型编号参与持久化，废弃值仍保留原位置。
  enum type_t : uint8_t {
    TYPE_META = 0,
    TYPE_LEGACY_TEMP = 1,  /* no longer used */
    TYPE_PG = 2,
    TYPE_PG_TEMP = 3,
  };
  // 类型决定后续 PG 标识是否有效。
  type_t type;
  // 常规集合和临时集合通过同一分片标识关联。
  spg_t pgid;
  // 旧删除序号不再编码，也不参与集合判等。
  uint64_t removal_seq;  // note: deprecated, not encoded

  // 名称保存在实例内部，反向构造后起点可能位于缓冲区中间。
  char _str_buff[spg_t::calc_name_buf_size];
  // 指针借用本实例的缓冲区，复制集合时必须重新定位。
  char *_str;

  // 根据类型与分片重建名称缓存。
  void calc_str();

  // 内部构造允许显式选择临时集合类型。
  coll_t(type_t t, spg_t p, uint64_t r)
    : type(t), pgid(p), removal_seq(r) {
    calc_str();
  }

  friend class denc_coll_t;
public:
  // 无参数时指向 OSD 全局元数据集合。
  coll_t() : type(TYPE_META), removal_seq(0)
  {
    calc_str();
  }

  // 复制逻辑字段后重新生成名称，避免指向源对象的缓冲区。
  coll_t(const coll_t& other)
    : type(other.type), pgid(other.pgid), removal_seq(other.removal_seq) {
    calc_str();
  }

  // 用分片标识创建常规 PG 集合。
  explicit coll_t(spg_t pgid)
    : type(TYPE_PG), pgid(pgid), removal_seq(0)
  {
    calc_str();
  }

  // 赋值后也要让缓存指针指向接收对象自己的存储。
  coll_t& operator=(const coll_t& rhs)
  {
    this->type = rhs.type;
    this->pgid = rhs.pgid;
    this->removal_seq = rhs.removal_seq;
    // 所有身份字段更新完毕后再刷新名称。
    this->calc_str();
    return *this;
  }

  // named constructors
  // 取得全局元数据集合标识。
  static coll_t meta() {
    return coll_t();
  }
  // 由分片确定存放业务对象的集合。
  static coll_t pg(spg_t p) {
    return coll_t(p);
  }

  // 返回名称副本，允许调用方在集合销毁后继续使用。
  const std::string to_str() const {
    return std::string(_str);
  }
  // 借用名称指针，集合赋值或销毁后不可依赖原内容。
  const char *c_str() const {
    return _str;
  }

  // 识别集合名并恢复相应类型与 PG 标识。
  bool parse(const std::string& s);

  // 先按类型分组，再按分片标识排序。
  int operator<(const coll_t &rhs) const {
    return type < rhs.type ||
		  (type == rhs.type && pgid < rhs.pgid);
  }

  // 全局元数据集合不对应业务 PG。
  bool is_meta() const {
    return type == TYPE_META;
  }
  // 常规和临时集合都能提取 PG 前缀，成功时要求输出地址有效。
  bool is_pg_prefix(spg_t *pgid_) const {
    if (type == TYPE_PG || type == TYPE_PG_TEMP) {
      *pgid_ = pgid;
      return true;
    }
    return false;
  }
  // 只接受常规 PG 数据集合。
  bool is_pg() const {
    return type == TYPE_PG;
  }
  // 仅匹配常规集合时写回所属分片。
  bool is_pg(spg_t *pgid_) const {
    if (type == TYPE_PG) {
      *pgid_ = pgid;
      return true;
    }
    return false;
  }
  // 临时集合使用独立类型标记。
  bool is_temp() const {
    return type == TYPE_PG_TEMP;
  }
  // 匹配临时集合后输出对应分片，失败时保留原输出值。
  bool is_temp(spg_t *pgid_) const {
    if (type == TYPE_PG_TEMP) {
      *pgid_ = pgid;
      return true;
    }
    return false;
  }
  // 从嵌入的 PG 提取池号，调用方需先确认集合有 PG 归属。
  int64_t pool() const {
    return pgid.pool();
  }

  // 持久化集合身份，无需写出进程内的名称指针。
  void encode(ceph::buffer::list& bl) const;
  // 从编码恢复集合字段和名称缓存。
  void decode(ceph::buffer::list::const_iterator& bl);
  // 供调用方按集合布局预估编码空间。
  size_t encoded_size() const;

  // 集合身份只取决于类型及该类型有效的分片标识。
  inline bool operator==(const coll_t& rhs) const {
    // only compare type if meta
    // 不同类型即使属于同一 PG 也不能互换。
    if (type != rhs.type)
      return false;
    // 所有元数据集合表示同一个全局集合。
    if (type == TYPE_META)
      return true;
    return type == rhs.type && pgid == rhs.pgid;
  }
  // 复用类型敏感的判等规则。
  inline bool operator!=(const coll_t& rhs) const {
    return !(*this == rhs);
  }

  // get a TEMP collection that corresponds to the current collection,
  // which we presume is a pg collection.
  // 只能从常规 PG 集合派生对应的临时集合。
  coll_t get_temp() const {
    ceph_assert(type == TYPE_PG);
    return coll_t(TYPE_PG_TEMP, pgid, 0);
  }

  // 为集合扫描构造起始对象，按集合类型设置池和分片边界。
  ghobject_t get_min_hobj() const {
    ghobject_t o;
    switch (type) {
    // 常规集合的起点带上目标池与本地片号。
    case TYPE_PG:
      o.hobj.pool = pgid.pool();
      o.set_shard(pgid.shard);
      break;
    // 元数据对象使用专用池号负一。
    case TYPE_META:
      o.hobj.pool = -1;
      break;
    // 其他类型保留默认对象边界。
    default:
      break;
    }
    return o;
  }

  // 将常规集合分派到所属 PG 的队列。
  unsigned hash_to_shard(unsigned num_shards) const {
    if (type == TYPE_PG)
      return pgid.hash_to_shard(num_shards);
    // 无常规 PG 归属的集合统一使用下标零。
    return 0;  // whatever.
  }

  void dump(ceph::Formatter *f) const;
  static std::list<coll_t> generate_test_instances();
};

WRITE_CLASS_ENCODER(coll_t)

std::ostream& operator<<(std::ostream& out, const coll_t& c);

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<coll_t> : fmt::ostream_formatter {};
#endif

namespace std {
  // 以集合名称的字节序列计算哈希，避免依赖缓存地址。
  template<> struct hash<coll_t> {
    size_t operator()(const coll_t &c) const { 
      size_t h = 0;
      std::string str(c.to_str());
      std::string::const_iterator end(str.end());
      // 依次混入每个字符，使名称的不同位置影响后续结果。
      for (std::string::const_iterator s = str.begin(); s != end; ++s) {
	h += *s;
	h += (h << 10);
	h ^= (h >> 6);
      }
      // 所有字符处理完后再混合各位。
      h += (h << 3);
      h ^= (h >> 11);
      h += (h << 15);
      return h;
    }
  };
} // namespace std

std::ostream& operator<<(std::ostream& out, const ceph_object_layout &ol);

// 紧凑编码只抽取集合身份字段，不序列化名称缓存。
struct denc_coll_t {
  // 包装完整集合以复用其比较和复制规则。
  coll_t coll;

  // 常量访问供编码读取类型，可写引用供解码填充类型。
  auto &get_type() const { return coll.type; }
  auto &get_type() { return coll.type; }
  // 直接访问嵌入的分片标识，避免编码时解析集合名。
  auto &get_pgid() const { return coll.pgid; }
  auto &get_pgid() { return coll.pgid; }

  // 默认、复制和移动构造沿用内部集合的构造规则。
  denc_coll_t() = default;
  denc_coll_t(const denc_coll_t &) = default;
  denc_coll_t(denc_coll_t &&) = default;

  // 赋值由内部集合维护名称缓存。
  denc_coll_t &operator=(const denc_coll_t &) = default;
  denc_coll_t &operator=(denc_coll_t &&) = default;

  // 从已有集合复制身份，包装对象独立持有副本。
  explicit denc_coll_t(const coll_t &coll) : coll(coll) {}
  // 按值取回集合，复制构造会根据解码后的字段重建名称。
  operator coll_t() const {
    return coll;
  }

  // 与普通集合保持相同排序，便于替换索引的编码表示。
  bool operator<(const denc_coll_t &rhs) const {
    return coll < rhs.coll;
  }

  // 版本 1 按类型、池、种子和分片号依次读写。
  DENC(denc_coll_t, v, p) {
    DENC_START(1, 1, p);
    // 先区分集合用途，再恢复所属分片的各个数值字段。
    denc(v.get_type(), p);
    denc(v.get_pgid().pgid.m_pool, p);
    denc(v.get_pgid().pgid.m_seed, p);
    denc(v.get_pgid().shard.id, p);
    DENC_FINISH(p);
  }
};
WRITE_CLASS_DENC(denc_coll_t)


// compound rados version type
/* WARNING: If add member in eversion_t, please make sure the encode/decode function
 * work well. For little-endian machine, we should make sure there is no padding
 * in 32-bit machine and 64-bit machine.
 */
// PG 日志用映射纪元和递增序号排序，客户端看到的用户版本另行保存。
class eversion_t {
public:
  // 主 PG 从预计的最新序号加一分配新版本，计入已经发出但尚未全部提交的写入。
  version_t version;
  // 取分配版本时的 OSDMap 纪元，跨纪元比较时优先判断它。
  epoch_t epoch;
  // 填充只用于内存布局，编码和判等均只取前两个字段。
  __u32 __pad;
  // 零版本可标记没有对应日志更新的操作，检查提交进度时会跳过这类临时操作。
  eversion_t() : version(0), epoch(0), __pad(0) {}
  // 参数先纪元后序号，磁盘编码顺序恰好相反。
  eversion_t(epoch_t e, version_t v) : version(v), epoch(e), __pad(0) {}

  // 从协议字段恢复内部版本并清零填充。
  // cppcheck-suppress noExplicitConstructor
  eversion_t(const ceph_eversion& ce) :
    version(ce.version),
    epoch(ce.epoch),
    __pad(0) { }

  // 从缓冲区开头读取一个版本。
  explicit eversion_t(ceph::buffer::list& bl) : __pad(0) { decode(bl); }

  // 利用两个无符号字段的最大值构造排序上界。
  static const eversion_t& max() {
    static const eversion_t max(-1,-1);
    return max;
  }

  // 转回协议结构时仅复制有效字段。
  operator ceph_eversion() {
    ceph_eversion c;
    c.epoch = epoch;
    c.version = version;
    return c;
  }

  // 日志键把纪元和序号分别补齐到固定十进制宽度，使字典序与版本序一致。
  std::string get_key_name() const;

  // key must point to the beginning of a block of 32 chars
  // 调用方至少提供 32 字节，容纳十位纪元、分隔符、二十位序号及结束符。
  void get_key_name(char* key) const;

  // 先写八字节序号再写四字节纪元，小端主机直接取连续内存。
  void encode(ceph::buffer::list &bl) const;
  // 从当前位置消费这十二字节，允许后面紧跟其他字段。
  void decode(ceph::buffer::list::const_iterator &bl);
  // 整个缓冲区作为输入时从头建立迭代器。
  void decode(ceph::buffer::list& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<eversion_t> generate_test_instances() {
    std::list<eversion_t> o;
    o.emplace_back();
    o.push_back(eversion_t(1, 2));
    return o;
  }
};
WRITE_CLASS_ENCODER(eversion_t)

// 两个字段都一致才是同一 PG 版本。
inline bool operator==(const eversion_t& l, const eversion_t& r) {
  return (l.epoch == r.epoch) && (l.version == r.version);
}
// 同序号跨纪元仍可表示不同更新。
inline bool operator!=(const eversion_t& l, const eversion_t& r) {
  return (l.epoch != r.epoch) || (l.version != r.version);
}
// 比较日志先后时先看纪元，只有同纪元才比较序号。
inline bool operator<(const eversion_t& l, const eversion_t& r) {
  return (l.epoch == r.epoch) ? (l.version < r.version):(l.epoch < r.epoch);
}
// 含上界的版本范围会包含边界对应的更新。
inline bool operator<=(const eversion_t& l, const eversion_t& r) {
  return (l.epoch == r.epoch) ? (l.version <= r.version):(l.epoch <= r.epoch);
}
// 检查新分配版本是否严格越过已有日志头时使用此顺序。
inline bool operator>(const eversion_t& l, const eversion_t& r) {
  return (l.epoch == r.epoch) ? (l.version > r.version):(l.epoch > r.epoch);
}
// 判断进度是否已到达或越过指定版本。
inline bool operator>=(const eversion_t& l, const eversion_t& r) {
  return (l.epoch == r.epoch) ? (l.version >= r.version):(l.epoch >= r.epoch);
}
std::ostream& operator<<(std::ostream& out, const eversion_t& e);

namespace std {
// 混合纪元和旋转后的序号，版本相等性仍由两个字段确定。
template <>
struct hash<eversion_t> {
  size_t operator()(const eversion_t& ev) const noexcept
  {
    // Combine epoch and version with a simple shift-based mix
    // This is fast and works well when differences are small
    return (size_t)ev.epoch ^ ((size_t)ev.version << 8 |
			       (size_t)ev.version >> (sizeof(size_t) * 8 - 8));
  }
};
}  // namespace std

/**
 * objectstore_perf_stat_t
 *
 * current perf information about the osd
 */
struct objectstore_perf_stat_t {
  // cur_op_latency is in ns since double add/sub are not associative
  uint64_t os_commit_latency_ns;
  uint64_t os_apply_latency_ns;

  objectstore_perf_stat_t() :
    os_commit_latency_ns(0), os_apply_latency_ns(0) {}

  bool operator==(const objectstore_perf_stat_t &r) const {
    return os_commit_latency_ns == r.os_commit_latency_ns &&
      os_apply_latency_ns == r.os_apply_latency_ns;
  }

  void add(const objectstore_perf_stat_t &o) {
    os_commit_latency_ns += o.os_commit_latency_ns;
    os_apply_latency_ns += o.os_apply_latency_ns;
  }
  void sub(const objectstore_perf_stat_t &o) {
    os_commit_latency_ns -= o.os_commit_latency_ns;
    os_apply_latency_ns -= o.os_apply_latency_ns;
  }
  void dump(ceph::Formatter *f) const;
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<objectstore_perf_stat_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(objectstore_perf_stat_t)

/*
 * pg states
 */
// PG 状态可叠加，已激活表示能服务请求，达到完整冗余另由 CLEAN 表示。
#define PG_STATE_CREATING           (1ULL << 0)  // creating
#define PG_STATE_ACTIVE             (1ULL << 1)  // i am active.  (primary: replicas too)
#define PG_STATE_CLEAN              (1ULL << 2)  // peers are complete, clean of stray replicas.
#define PG_STATE_DOWN               (1ULL << 4)  // a needed replica is down, PG offline
#define PG_STATE_RECOVERY_UNFOUND   (1ULL << 5)  // recovery stopped due to unfound
#define PG_STATE_BACKFILL_UNFOUND   (1ULL << 6)  // backfill stopped due to unfound
#define PG_STATE_PREMERGE           (1ULL << 7)  // i am prepare to merging
#define PG_STATE_SCRUBBING          (1ULL << 8)  // scrubbing
//#define PG_STATE_SCRUBQ           (1ULL << 9)  // queued for scrub
// 对象冗余不足与成员数量不足分别记录，不能只按成员数判断对象完整性。
#define PG_STATE_DEGRADED           (1ULL << 10) // pg contains objects with reduced redundancy
#define PG_STATE_INCONSISTENT       (1ULL << 11) // pg replicas are inconsistent (but shouldn't be)
#define PG_STATE_PEERING            (1ULL << 12) // pg is (re)peering
#define PG_STATE_REPAIR             (1ULL << 13) // pg should repair on next scrub
#define PG_STATE_RECOVERING         (1ULL << 14) // pg is recovering/migrating objects
#define PG_STATE_BACKFILL_WAIT      (1ULL << 15) // [active] reserving backfill
#define PG_STATE_INCOMPLETE         (1ULL << 16) // incomplete content, peering failed.
#define PG_STATE_STALE              (1ULL << 17) // our state for this pg is stale, unknown.
#define PG_STATE_REMAPPED           (1ULL << 18) // pg is explicitly remapped to different OSDs than CRUSH
#define PG_STATE_DEEP_SCRUB         (1ULL << 19) // deep scrub: check CRC32 on files
// 正在回填、等待预约和空间不足分别占位，便于决定何时继续。
#define PG_STATE_BACKFILLING        (1ULL << 20) // [active] backfilling pg content
#define PG_STATE_BACKFILL_TOOFULL   (1ULL << 21) // backfill can't proceed: too full
#define PG_STATE_RECOVERY_WAIT      (1ULL << 22) // waiting for recovery reservations
#define PG_STATE_UNDERSIZED         (1ULL << 23) // pg acting < pool size
// 完成对等协商后仍可能只能恢复，尚未达到激活条件。
#define PG_STATE_ACTIVATING         (1ULL << 24) // pg is peered but not yet active
#define PG_STATE_PEERED             (1ULL << 25) // peered, cannot go active, can recover
#define PG_STATE_SNAPTRIM           (1ULL << 26) // trimming snaps
#define PG_STATE_SNAPTRIM_WAIT      (1ULL << 27) // queued to trim snaps
#define PG_STATE_RECOVERY_TOOFULL   (1ULL << 28) // recovery can't proceed: too full
#define PG_STATE_SNAPTRIM_ERROR     (1ULL << 29) // error stopped trimming snaps
#define PG_STATE_FORCED_RECOVERY    (1ULL << 30) // force recovery of this pg before any other
#define PG_STATE_FORCED_BACKFILL    (1ULL << 31) // force backfill of this pg before any other
#define PG_STATE_FAILED_REPAIR      (1ULL << 32) // A repair failed to fix all errors
// 读租约续期滞后与等待旧区间可读期限结束是两种不同的读阻塞原因。
#define PG_STATE_LAGGY              (1ULL << 33) // PG is laggy/unreabable due to slow/delayed pings
#define PG_STATE_WAIT               (1ULL << 34) // PG is waiting for prior intervals' readable period to expire
// 迁移分别标记等待、执行和三种无法继续推进的原因。
#define PG_STATE_MIGRATION_WAIT     (1ULL << 35) // PG is waiting to start migration to a new pool
#define PG_STATE_MIGRATING          (1ULL << 36) // PG is migrating
#define PG_STATE_MIGRATION_TOOFULL  (1ULL << 37) // PG migration can't proceed: too full
#define PG_STATE_MIGRATION_UNFOUND  (1ULL << 38) // PG migration can't proceed: unreadable object
#define PG_STATE_MIGRATION_ERROR    (1ULL << 39) // PG migration can't proceed: other error

std::string pg_state_string(uint64_t state);
std::string pg_vector_string(const std::vector<int32_t> &a);
std::optional<uint64_t> pg_string_state(const std::string& state);


/*
 * pool_snap_info_t
 *
 * attributes for a single pool snapshot.  
 */
// 池管理的快照按编号保存创建信息。
struct pool_snap_info_t {
  // 编号用于查找快照和构造写入所需的快照上下文。
  snapid_t snapid;
  // 记录创建时刻，不能用它代替快照序号排序。
  utime_t stamp;
  // 名称供池内按名查找编号。
  std::string name;

  void dump(ceph::Formatter *f) const;
  // 按接收方支持的格式写入快照信息。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 解码恢复编号、时间和名称。
  void decode(ceph::buffer::list::const_iterator& bl);
  static std::list<pool_snap_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(pool_snap_info_t)

std::ostream& operator<<(std::ostream& out, const pool_snap_info_t& si);

/*
 * pool_opts_t
 *
 * pool options.
 */

// The order of items in the list is important, therefore,
// you should always add to the end of the list when adding new options.

// 池级覆盖项只保存显式设置的值，缺省策略由读取方决定。
class pool_opts_t {
public:
  // 选项键用于定位强类型值，已有编号也用于编码。
  enum key_t {
    SCRUB_MIN_INTERVAL,
    SCRUB_MAX_INTERVAL,
    DEEP_SCRUB_INTERVAL,
    RECOVERY_PRIORITY,
    RECOVERY_OP_PRIORITY,
    SCRUB_PRIORITY,
    COMPRESSION_MODE,
    COMPRESSION_ALGORITHM,
    COMPRESSION_REQUIRED_RATIO,
    COMPRESSION_MAX_BLOB_SIZE,
    COMPRESSION_MIN_BLOB_SIZE,
    CSUM_TYPE,
    CSUM_MAX_BLOCK,
    CSUM_MIN_BLOCK,
    FINGERPRINT_ALGORITHM,
    // 自动伸缩可分别配置 PG 下限、预期字节数和容量比例。
    PG_NUM_MIN,         // min pg_num
    TARGET_SIZE_BYTES,  // total bytes in pool
    TARGET_SIZE_RATIO,  // fraction of total cluster
    PG_AUTOSCALE_BIAS,
    // 读租约时长与按内容去重的目标池、分块策略分别配置。
    READ_LEASE_INTERVAL,
    DEDUP_TIER,
    DEDUP_CHUNK_ALGORITHM,
    DEDUP_CDC_CHUNK_SIZE,
    PG_NUM_MAX, // max pg_num
    READ_RATIO, // read ration for the read balancer work [0-100]
    /**
     * PCT_UPDATE_DELAY
     *
     * Time to wait (seconds) after there are no in progress writes before
     * updating pg_committed_to on replicas.  If the period between writes on
     * a PG is usually longer than this value, most writes will trigger an
     * extra message.
     *
     * The primary reason to enable this feature would be to limit the time
     * between a write and when that write is available to be read on replicas.
     *
     * A value <= 0 will cause the update to be sent immediately upon write
     * completion if there are no other in progress writes.
     */
    PCT_UPDATE_DELAY,
  };

  // 描述符限定可存储的三类选项值。
  enum type_t {
    STR,
    INT,
    DOUBLE,
  };

  // 将外部选项名关联到内部键及期望类型。
  struct opt_desc_t {
    // 键用于查询池自己的覆盖表。
    key_t key;
    // 类型决定解析后应读取哪一种值。
    type_t type;

    // 建立名称表时同时绑定键与类型。
    opt_desc_t(key_t k, type_t t) : key(k), type(t) {}

    // 同名映射必须同时具有相同的键和类型才可等同。
    bool operator==(const opt_desc_t& rhs) const {
      return key == rhs.key && type == rhs.type;
    }
  };

  // 数值分别以有符号整数和双精度浮点数保存。
  typedef std::variant<std::string,int64_t,double> value_t;

  // 先确认名称已注册再取描述符。
  static bool is_opt_name(const std::string& name);
  // 用选项名取得键和取值类型。
  static opt_desc_t get_opt_desc(const std::string& name);

  // 新池默认没有显式覆盖项。
  pool_opts_t() : opts() {}

  // 检查键是否存在，允许区分值为零与未设置。
  bool is_set(key_t key) const;

  // 设置已存在的键时覆盖旧值，缺失时插入新项。
  template<typename T>
  void set(key_t key, T &&val) {
    opts.insert_or_assign(key, std::forward<T>(val));
  }

  // 按约定类型读取，缺项时返回假且不改写输出。
  template<typename T>
  bool get(key_t key, T *val) const {
    opts_t::const_iterator i = opts.find(key);
    // 查不到时由调用方保留预置的默认值。
    if (i == opts.end()) {
      return false;
    }
    *val = std::get<T>(i->second);
    return true;
  }

  // 允许调用方直接提供未配置时使用的回退值。
  template<typename T>
  T value_or(key_t key, T&& default_value) const {
    auto i = opts.find(key);
    // 只有缺项才采用默认值，类型不匹配仍由变体访问检查。
    if (i == opts.end()) {
      return std::forward<T>(default_value);
    }
    return std::get<T>(i->second);
  }

  // 直接借用已设置选项的值，调用方应先确认键存在。
  const value_t& get(key_t key) const;

  // 删除显式覆盖项并报告是否发生删除。
  bool unset(key_t key);

  void dump(const std::string& name, ceph::Formatter *f) const;

  void dump(ceph::Formatter *f) const;
  // 按对端特性选择池选项的编码格式。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 恢复选项键及其带类型的值。
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<pool_opts_t> generate_test_instances();

private:
  // 每个键最多保留一个覆盖值。
  typedef std::map<key_t, value_t> opts_t;
  opts_t opts;

  friend std::ostream& operator<<(std::ostream& out, const pool_opts_t& opts);
};
WRITE_CLASS_ENCODER_FEATURES(pool_opts_t)

// 缩减 PG 数时记录最近一次合并双方的版本和协商历史。
struct pg_merge_meta_t {
  // 指明哪个 PG 被并入目标。
  pg_t source_pgid;
  // 记录合并准备就绪时的映射纪元。
  epoch_t ready_epoch = 0;
  // 保留最近启动纪元，供合并后继承历史。
  epoch_t last_epoch_started = 0;
  // 保存最近一次达到干净状态的纪元。
  epoch_t last_epoch_clean = 0;
  // 源 PG 的更新边界与目标端分开记录。
  eversion_t source_version;
  // 目标 PG 在合并时有自己的日志版本。
  eversion_t target_version;

  // 将双方进度随合并元数据传递。
  void encode(ceph::buffer::list& bl) const;
  // 读取合并记录时恢复源标识与两端版本。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_merge_meta_t> generate_test_instances() {
    std::list<pg_merge_meta_t> o;
    o.emplace_back();
    o.emplace_back();
    o.back().source_pgid = pg_t(1,2);
    o.back().ready_epoch = 1;
    o.back().last_epoch_started = 2;
    o.back().last_epoch_clean = 3;
    o.back().source_version = eversion_t(4,5);
    o.back().target_version = eversion_t(6,7);
    return o;
  }
};
WRITE_CLASS_ENCODER(pg_merge_meta_t)

class OSDMap;

/*
 * pg_pool
 */
// 池配置同时约束对象放置、可用分片、读写能力以及快照和迁移策略。
struct pg_pool_t {
  // 应用元数据按使用者名称分组，同一池可关联多个应用。
  inline static constexpr const char *APPLICATION_NAME_CEPHFS = "cephfs";
  inline static constexpr const char *APPLICATION_NAME_RBD = "rbd";
  inline static constexpr const char *APPLICATION_NAME_RGW = "rgw";

  // 副本与纠删码使用不同的分片位置和恢复规则。
  enum {
    TYPE_REPLICATED = 1,     // replication
    //TYPE_RAID4 = 2,   // raid4 (never implemented)
    TYPE_ERASURE = 3,      // erasure-coded
  };
  // 保留映射空槽值，与成员标识中的 NO_OSD 对应。
  static constexpr uint32_t pg_CRUSH_ITEM_NONE = 0x7fffffff; /* can't import crush.h here */
  static std::string_view get_type_name(int t) {
    switch (t) {
    case TYPE_REPLICATED: return "replicated";
      //case TYPE_RAID4: return "raid4";
    case TYPE_ERASURE: return "erasure";
    default: return "???";
    }
  }
  std::string_view get_type_name() const {
    return get_type_name(type);
  }

  // 位标志允许同时表达布局、访问限制、空间压力及兼容要求。
  enum {
    FLAG_HASHPSPOOL = 1<<0, // hash pg seed and pool together (instead of adding)
    FLAG_FULL       = 1<<1, // pool is full
    // 开启纠删码覆盖写会改变追加对齐要求。
    FLAG_EC_OVERWRITES = 1<<2, // enables overwrites, once enabled, cannot be disabled
    FLAG_INCOMPLETE_CLONES = 1<<3, // may have incomplete clones (bc we are/were an overlay)
    FLAG_NODELETE = 1<<4, // pool can't be deleted
    FLAG_NOPGCHANGE = 1<<5, // pool's pg and pgp num can't be changed
    FLAG_NOSIZECHANGE = 1<<6, // pool's size and min size can't be changed
    FLAG_WRITE_FADVISE_DONTNEED = 1<<7, // write mode with LIBRADOS_OP_FLAG_FADVISE_DONTNEED
    FLAG_NOSCRUB = 1<<8, // block periodic scrub
    FLAG_NODEEP_SCRUB = 1<<9, // block periodic deep-scrub
    // 配额耗尽会同时置满标志，单看满标志无法判断原因。
    FLAG_FULL_QUOTA = 1<<10, // pool is currently running out of quota, will set FLAG_FULL too
    FLAG_NEARFULL = 1<<11, // pool is nearfull
    FLAG_BACKFILLFULL = 1<<12, // pool is backfillfull
    // 池管理快照与调用方自行管理快照分别标记。
    FLAG_SELFMANAGED_SNAPS = 1<<13, // pool uses selfmanaged snaps
    FLAG_POOL_SNAPS = 1<<14,        // pool has pool snaps
    FLAG_CREATING = 1<<15,          // initial pool PGs are being created
    FLAG_EIO = 1<<16,               // return EIO for all client ops
    FLAG_BULK = 1<<17, //pool is large
    // PGs from this pool are allowed to be created on crimson osds.
    // Pool features are restricted to those supported by crimson-osd.
    // Note, does not prohibit being created on classic osd.
    FLAG_CRIMSON = 1<<18,
    // 纠删码优化、客户端拆读和 OMAP 能力分别协商。
    FLAG_EC_OPTIMIZATIONS = 1<<19, // enable optimizations, once enabled, cannot be disabled
    FLAG_CLIENT_SPLIT_READS = 1<<20, // Optimized EC is permitted to do direct reads.
    FLAG_OMAP = 1<<21, // Pool is permitted to perform OMAP operations
    // Allow decreasing pg_num/pgp_num (PG merge) for crimson pools.
    // Note: requires that the pool is currently all bluestore.
    FLAG_CRIMSON_ALLOW_PG_MERGE = 1<<22,
  };

  static const char *get_flag_name(uint64_t f) {
    switch (f) {
    case FLAG_HASHPSPOOL: return "hashpspool";
    case FLAG_FULL: return "full";
    case FLAG_EC_OVERWRITES: return "ec_overwrites";
    case FLAG_INCOMPLETE_CLONES: return "incomplete_clones";
    case FLAG_NODELETE: return "nodelete";
    case FLAG_NOPGCHANGE: return "nopgchange";
    case FLAG_NOSIZECHANGE: return "nosizechange";
    case FLAG_WRITE_FADVISE_DONTNEED: return "write_fadvise_dontneed";
    case FLAG_NOSCRUB: return "noscrub";
    case FLAG_NODEEP_SCRUB: return "nodeep-scrub";
    case FLAG_FULL_QUOTA: return "full_quota";
    case FLAG_NEARFULL: return "nearfull";
    case FLAG_BACKFILLFULL: return "backfillfull";
    case FLAG_SELFMANAGED_SNAPS: return "selfmanaged_snaps";
    case FLAG_POOL_SNAPS: return "pool_snaps";
    case FLAG_CREATING: return "creating";
    case FLAG_EIO: return "eio";
    case FLAG_BULK: return "bulk";
    case FLAG_CRIMSON: return "crimson";
    case FLAG_EC_OPTIMIZATIONS: return "ec_optimizations";
    case FLAG_CLIENT_SPLIT_READS: return "split_reads";
    case FLAG_OMAP: return "supports_omap";
    case FLAG_CRIMSON_ALLOW_PG_MERGE: return "crimson_allow_pg_merge";
    default: return "???";
    }
  }
  static std::string get_flags_string(uint64_t f) {
    std::string s;
    for (unsigned n=0; f && n<64; ++n) {
      if (f & (1ull << n)) {
	if (s.length())
	  s += ",";
	s += get_flag_name(1ull << n);
      }
    }
    return s;
  }
  std::string get_flags_string() const {
    return get_flags_string(flags);
  }
  // 将配置名称转换为单个位掩码，未知名称返回零。
  static uint64_t get_flag_by_name(const std::string& name) {
    if (name == "hashpspool")
      return FLAG_HASHPSPOOL;
    if (name == "full")
      return FLAG_FULL;
    if (name == "ec_overwrites")
      return FLAG_EC_OVERWRITES;
    if (name == "incomplete_clones")
      return FLAG_INCOMPLETE_CLONES;
    if (name == "nodelete")
      return FLAG_NODELETE;
    if (name == "nopgchange")
      return FLAG_NOPGCHANGE;
    if (name == "nosizechange")
      return FLAG_NOSIZECHANGE;
    if (name == "write_fadvise_dontneed")
      return FLAG_WRITE_FADVISE_DONTNEED;
    if (name == "noscrub")
      return FLAG_NOSCRUB;
    if (name == "nodeep-scrub")
      return FLAG_NODEEP_SCRUB;
    if (name == "full_quota")
      return FLAG_FULL_QUOTA;
    if (name == "nearfull")
      return FLAG_NEARFULL;
    if (name == "backfillfull")
      return FLAG_BACKFILLFULL;
    if (name == "selfmanaged_snaps")
      return FLAG_SELFMANAGED_SNAPS;
    if (name == "pool_snaps")
      return FLAG_POOL_SNAPS;
    if (name == "creating")
      return FLAG_CREATING;
    if (name == "eio")
      return FLAG_EIO;
    if (name == "bulk")
      return FLAG_BULK;
    if (name == "crimson")
      return FLAG_CRIMSON;
    if (name == "crimson_allow_pg_merge")
      return FLAG_CRIMSON_ALLOW_PG_MERGE;
    if (name == "ec_optimizations")
      return FLAG_EC_OPTIMIZATIONS;
    if (name == "split_reads")
      return FLAG_CLIENT_SPLIT_READS;
    if (name == "supports_omap")
      return FLAG_OMAP;
    return 0;
  }

  /// converts the acting/up vector to a set of pg shards
  // 从节点向量构造成员集合，跳过空槽但保留纠删码分片的原下标。
  void convert_to_pg_shards(const std::vector<int> &from, std::set<pg_shard_t>* to) const;

  // 缓存模式决定未命中时由客户端改投、由 OSD 代理还是提升对象。
  typedef enum {
    CACHEMODE_NONE = 0,                  ///< no caching
    CACHEMODE_WRITEBACK = 1,             ///< write to cache, flush later
    CACHEMODE_FORWARD = 2,               ///< forward if not in cache
    CACHEMODE_READONLY = 3,              ///< handle reads, forward writes [not strongly consistent]
    CACHEMODE_READFORWARD = 4,           ///< forward reads, write to cache flush later
    CACHEMODE_READPROXY = 5,             ///< proxy reads, write to cache flush later
    CACHEMODE_PROXY = 6,                 ///< proxy if not in cache
  } cache_mode_t;
  static const char *get_cache_mode_name(cache_mode_t m) {
    switch (m) {
    case CACHEMODE_NONE: return "none";
    case CACHEMODE_WRITEBACK: return "writeback";
    case CACHEMODE_FORWARD: return "forward";
    case CACHEMODE_READONLY: return "readonly";
    case CACHEMODE_READFORWARD: return "readforward";
    case CACHEMODE_READPROXY: return "readproxy";
    case CACHEMODE_PROXY: return "proxy";
    default: return "unknown";
    }
  }
  // 从配置解析缓存行为，未知名称返回负一以区别显式关闭。
  static cache_mode_t get_cache_mode_from_str(const std::string& s) {
    if (s == "none")
      return CACHEMODE_NONE;
    if (s == "writeback")
      return CACHEMODE_WRITEBACK;
    if (s == "forward")
      return CACHEMODE_FORWARD;
    if (s == "readonly")
      return CACHEMODE_READONLY;
    if (s == "readforward")
      return CACHEMODE_READFORWARD;
    if (s == "readproxy")
      return CACHEMODE_READPROXY;
    if (s == "proxy")
      return CACHEMODE_PROXY;
    return (cache_mode_t)-1;
  }
  const char *get_cache_mode_name() const {
    return get_cache_mode_name(cache_mode);
  }
  // 只有需要写回的三种模式依赖命中记录。
  bool cache_mode_requires_hit_set() const {
    switch (cache_mode) {
    // 不缓存、转发、只读及纯代理路径不要求维护命中集合。
    case CACHEMODE_NONE:
    case CACHEMODE_FORWARD:
    case CACHEMODE_READONLY:
    case CACHEMODE_PROXY:
      return false;
    // 写回及两种读写分流模式都需跟踪对象热度。
    case CACHEMODE_WRITEBACK:
    case CACHEMODE_READFORWARD:
    case CACHEMODE_READPROXY:
      return true;
    default:
      // 新增模式若未定义命中集合策略则立即中止。
      ceph_abort_msg("implement me");
    }
  }

  // 区分禁用、仅告警、自动调整和未知配置。
  enum class pg_autoscale_mode_t : uint8_t {
    OFF = 0,
    WARN = 1,
    ON = 2,
    UNKNOWN = UINT8_MAX,
  };
  static const char *get_pg_autoscale_mode_name(pg_autoscale_mode_t m) {
    switch (m) {
    case pg_autoscale_mode_t::OFF: return "off";
    case pg_autoscale_mode_t::ON: return "on";
    case pg_autoscale_mode_t::WARN: return "warn";
    default: return "???";
    }
  }
  // 只接受已定义的模式名称，解析失败不隐式开启调整。
  static pg_autoscale_mode_t get_pg_autoscale_mode_by_name(const std::string& m) {
    if (m == "off") {
      return pg_autoscale_mode_t::OFF;
    }
    if (m == "warn") {
      return pg_autoscale_mode_t::WARN;
    }
    if (m == "on") {
      return pg_autoscale_mode_t::ON;
    }
    return pg_autoscale_mode_t::UNKNOWN;
  }

  // 保留池创建时间，与后续配置变化纪元分开。
  utime_t create_time;
  // 各能力和限制可通过位运算独立变更。
  uint64_t flags = 0;           ///< FLAG_*
  // 决定使用副本还是纠删码语义。
  __u8 type = 0;                ///< TYPE_*
  // 前者是期望成员数，后者是服务所需的最小规模约束。
  __u8 size = 0, min_size = 0;  ///< number of osds in each pg
  // 分区布局按区记录副本数。
  __u8 replica = 0;             ///< number of replicas per zone
  // 默认所有成员在同一区内，分片换算要求区数非零。
  __u8 num_zones = 1;           ///< number of zones
  // 指定从放置种子选择节点所用的 CRUSH 规则。
  __u8 crush_rule = 0;          ///< crush placement rule
  // 选择从对象放置键计算原始种子的散列算法。
  __u8 object_hash = 0;         ///< hash mapping object name to ps
  // 未知模式与明确禁用分开，便于兼容缺少该字段的配置。
  pg_autoscale_mode_t pg_autoscale_mode = pg_autoscale_mode_t::UNKNOWN;

private:
  // 前者控制对象归属的 PG 数，后者控制计算放置种子时的规模。
  __u32 pg_num = 0, pgp_num = 0;  ///< number of pgs
  // 缩容准备阶段可以先设置待合并规模，当前映射仍使用生效值。
  __u32 pg_num_pending = 0;       ///< pg_num we are about to merge down to
  // 自动调整希望最终达到的 PG 数。
  __u32 pg_num_target = 0;        ///< pg_num we should converge toward
  // 放置规模可独立向目标值收敛。
  __u32 pgp_num_target = 0;       ///< pgp_num we should converge toward

public:
  std::map<std::string, std::string> properties;  ///< OBSOLETE
  // 从 OSDMap 按名称查找纠删码参数。
  std::string erasure_code_profile; ///< name of the erasure code profile in OSDMap
  // Profile values stored in integer format to allow reading efficiently
  // without parsing the erasure_code_profile string
  // 可直接携带数据片数和校验片数，旧配置可能缺少这些值。
  std::optional<uint8_t> ec_data_shard_count, ec_coding_shard_count; ///< ec profile values
  // 普通配置变更使用此纪元，快照变更另有记录。
  epoch_t last_change = 0;      ///< most recent epoch changed, exclusing snapshot changes
  // If non-zero, require OSDs in at least this many different instances...
  // 非零时启用跨故障域的对等协商约束。
  uint32_t peering_crush_bucket_count = 0;
  // of this bucket type...
  // 指定统计不同故障域时使用的 CRUSH 层级。
  uint32_t peering_crush_bucket_barrier = 0;
  // including this one
  // 要求集合覆盖的指定成员，空槽值表示未指定。
  int32_t peering_crush_mandatory_member = pg_CRUSH_ITEM_NONE;
  // The per-bucket replica count is calculated with this "target"
  // instead of the above crush_bucket_count. This means we can maintain a
  // target size of 4 without attempting to place them all in 1 DC
  // 记录期望覆盖的桶数，与最低约束分开。
  uint32_t peering_crush_bucket_target = 0;
  /// last epoch that forced clients to resend
  // 请求使用的映射过旧时可据此触发重发。
  epoch_t last_force_op_resend = 0;
  /// last epoch that forced clients to resend (pre-nautilus clients only)
  // 为早于 Nautilus 的客户端保留单独的重发边界。
  epoch_t last_force_op_resend_prenautilus = 0;
  /// last epoch that forced clients to resend (pre-luminous clients only)
  // 更早的客户端使用 Luminous 之前的兼容边界。
  epoch_t last_force_op_resend_preluminous = 0;

  /// metadata for the most recent PG merge
  // 最近一次缩容记录随池配置传播。
  pg_merge_meta_t last_pg_merge_meta;
  
  // 分配快照编号和构建快照上下文时使用的序列值。
  snapid_t snap_seq = 0;        ///< seq for per-pool snapshot
  // 标记最近快照变更对应的映射纪元。
  epoch_t snap_epoch = 0;       ///< osdmap epoch of last snap
  // 保留旧的池所有者编号。
  uint64_t auid = 0;            ///< who owns the pg

  // 容量配额按字节计，零表示未设置此上限。
  uint64_t quota_max_bytes = 0; ///< maximum number of bytes for this pool
  // 对象数量配额独立于字节配额。
  uint64_t quota_max_objects = 0; ///< maximum number of objects for this pool

  /*
   * Pool snaps (global to this pool).  These define a SnapContext for
   * the pool, unless the client manually specifies an alternate
   * context.
   */
  // 池管理模式按编号保存仍存在的快照。
  std::map<snapid_t, pool_snap_info_t> snaps;
  /*
   * Alternatively, if we are defining non-pool snaps (e.g. via the
   * Ceph MDS), we must track @removed_snaps (since @snaps is not
   * used).  Snaps and removed_snaps are to be used exclusive of each
   * other!
   */
  // 旧格式按区间记录已删除的快照编号。
  interval_set<snapid_t> removed_snaps;

  // 两种规模各自缓存掩码，变更规模后要同步重算。
  unsigned pg_num_mask = 0, pgp_num_mask = 0;

  // 基础池记录附属层的池号集合。
  std::set<uint64_t> tiers;      ///< pools that are tiers of us
  // 当前池作为附属层时指向基础池，负一表示没有归属。
  int64_t tier_of = -1;         ///< pool for which we are a tier
  // Note that write wins for read+write ops
  // 客户端可将读请求改投到配置的读层。
  int64_t read_tier = -1;       ///< pool/tier for objecter to direct reads to
  // 写请求有独立的目标层，负一表示无此覆盖。
  int64_t write_tier = -1;      ///< pool/tier for objecter to direct writes to
  // 默认不启用缓存行为。
  cache_mode_t cache_mode = CACHEMODE_NONE;  ///< cache pool mode

  // 根据是否记录基础池判断自身是否为附属层。
  bool is_tier() const { return tier_of >= 0; }
  // 从反方向检查是否有其他池附属于本池。
  bool has_tiers() const { return !tiers.empty(); }
  // 解除归属时一并清除读写目标和缓存调节参数。
  void clear_tier() {
    tier_of = -1;
    // 分别撤销两类请求的路由覆盖。
    clear_read_tier();
    clear_write_tier();
    // 清除策略时仍须保留历史克隆可能不完整的事实。
    clear_tier_tunables();
  }
  // 非负池号表示已设置读目标，清除时恢复负一。
  bool has_read_tier() const { return read_tier >= 0; }
  void clear_read_tier() { read_tier = -1; }
  // 写目标与读目标可独立查询和撤销。
  bool has_write_tier() const { return write_tier >= 0; }
  void clear_write_tier() { write_tier = -1; }
  // 将分层策略恢复为禁用状态。
  void clear_tier_tunables() {
    // 曾启用缓存的池可能留下不完整克隆，退层后仍需允许这种状态。
    if (cache_mode != CACHEMODE_NONE)
      flags |= FLAG_INCOMPLETE_CLONES;
    cache_mode = CACHEMODE_NONE;

    // 清空容量目标及依赖这些目标的比例。
    target_max_bytes = 0;
    target_max_objects = 0;
    cache_target_dirty_ratio_micro = 0;
    cache_target_dirty_high_ratio_micro = 0;
    cache_target_full_ratio_micro = 0;
    // 删除命中记录策略和派生的评分表。
    hit_set_params = HitSet::Params();
    hit_set_period = 0;
    hit_set_count = 0;
    hit_set_grade_decay_rate = 0;
    hit_set_search_last_n = 0;
    grade_table.resize(0);
  }

  // 这里只检查池管理的快照表。
  bool has_snaps() const {
    return snaps.size() > 0;
  }

  // 通过协商所需桶数判断是否为拉伸池。
  bool is_stretch_pool() const {
    return peering_crush_bucket_count != 0;
  }
  
  // 以可选元组返回拉伸池的故障域约束。
  std::optional<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> maybe_peering_crush_data() const {
    // 普通池没有附加约束，返回空值。
    if (!is_stretch_pool()) {
        return std::nullopt;
    } else {
        // 按最低桶数、目标桶数、层级和必选成员的顺序传出。
        return std::make_optional(std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>(peering_crush_bucket_count,
                                                                    peering_crush_bucket_target ,
                                                                    peering_crush_bucket_barrier,
                                                                    peering_crush_mandatory_member
                                                                    ));
    }
  }

  // 结合当前映射检查候选节点集合能否跨指定故障域完成协商。
  bool stretch_set_can_peer(const std::set<int>& want, const OSDMap& osdmap,
			    std::ostream *out) const;
  // 接受节点向量并复用集合形式的检查。
  bool stretch_set_can_peer(const std::vector<int>& want, const OSDMap& osdmap,
			    std::ostream *out) const {
    // 普通池无需额外的拉伸布局检查。
    if (!is_stretch_pool()) return true;
    std::set<int> swant;
    // 相同节点只计一次，防止重复位置虚增覆盖数。
    for (auto i : want) swant.insert(i);
    // 将去重后的节点交给实际故障域检查。
    return stretch_set_can_peer(swant, osdmap, out);
  }

  // 缓存层的目标容量以字节计。
  uint64_t target_max_bytes = 0;   ///< tiering: target max pool size
  // 对象数是另一项独立的缓存目标。
  uint64_t target_max_objects = 0; ///< tiering: target max pool size

  // 脏数据目标占比以百万分之一为单位。
  uint32_t cache_target_dirty_ratio_micro = 0; ///< cache: fraction of target to leave dirty
  // 超过更高的脏数据比例后加速刷回。
  uint32_t cache_target_dirty_high_ratio_micro = 0; ///< cache: fraction of  target to flush with high speed
  // 达到该占用比例后加强驱逐，比例同样按百万分之一计。
  uint32_t cache_target_full_ratio_micro = 0;  ///< cache: fraction of target to fill before we evict in earnest

  // 对象至少经过指定秒数才允许刷回。
  uint32_t cache_min_flush_age = 0;  ///< minimum age (seconds) before we can flush
  // 驱逐另有最短等待秒数。
  uint32_t cache_min_evict_age = 0;  ///< minimum age (seconds) before we can evict

  // 决定命中集合的具体表示方式。
  HitSet::Params hit_set_params; ///< The HitSet params to use on this pool
  // 每个命中集合覆盖的时长以秒计。
  uint32_t hit_set_period = 0;   ///< periodicity of HitSet segments (seconds)
  // 保留周期数也决定评分表的长度。
  uint32_t hit_set_count = 0;    ///< number of periods to retain
  // 指定归档命中集合时是否按格林尼治时间命名。
  bool use_gmt_hitset = true;	 ///< use gmt to name the hitset archive object
  // 读触发提升前检查近期命中的范围。
  uint32_t min_read_recency_for_promote = 0;   ///< minimum number of HitSet to check before promote on read
  // 写触发提升可采用独立的近期命中要求。
  uint32_t min_write_recency_for_promote = 0;  ///< minimum number of HitSet to check before promote on write
  // 按百分比逐期衰减历史命中的权重。
  uint32_t hit_set_grade_decay_rate = 0; ///< current hit_set has highest priority on objects
                                         ///< temperature count,the follow hit_set's priority decay
                                         ///< by this params than pre hit_set
  // 汇总对象热度时限制回查的历史集合数。
  uint32_t hit_set_search_last_n = 0;    ///< accumulate atmost N hit_sets for temperature

  // 纠删码完整条带的字节宽度也用作追加对齐单位。
  uint32_t stripe_width = 0;        ///< erasure coded stripe size in bytes

  // 预计对象数量用于容量规划，零表示没有提供估计。
  uint64_t expected_num_objects = 0; ///< expected number of objects on this pool, a value of 0 indicates
                                     ///< user does not specify any expected value
  // 是否允许使用快速读取策略。
  bool fast_read = false;            ///< whether turn on fast read on the pool or not
  // 部分写布局中不能承担主角色的分片按位记录。
  shard_id_set nonprimary_shards; ///< EC partial writes: shards that cannot become a primary

  // Pool migration
  // 目标池记住数据来自哪个池。
  std::optional<int64_t> migration_src; ///< pool we are migrating from
  // 源池记录请求应当转向的目标池。
  std::optional<int64_t> migration_target; ///< pool we are migrating to
  // 链式迁移另存起始源池，避免混淆直接来源与根来源。
  std::optional<int64_t> migration_root; ///< chain-root source pool, recorded on
                                          ///< the migration tip. Set while this pool
                                          ///< is the tip, cleared when it becomes a
                                          ///< source stub. Permanent across
                                          ///< migration completion (unlike
                                          ///< migration_src).
  // 显式记录迁移尚在进行的 PG，判断完成时需要排除这些例外。
  std::set<pg_t> migrating_pgs; ///< PGs currently migrating. Any higher value PGs have completed migration
  // 按种子记录已经完成迁移的最低编号。
  uint32_t lowest_migrated_pg = 0; ///< PG with the lowest ID that has completed migration

  // 清空进行中集合不会同时撤销池间迁移关系。
  void clear_migrating_pgs() { migrating_pgs.clear(); }

  // 有来源或有目标均表明池参与迁移。
  bool is_migrating() const { return migration_src.has_value() || migration_target.has_value(); }
  // 源端通过目标池字段识别。
  bool is_migration_src() const { return migration_target.has_value(); }
  // 目标端反向检查来源字段。
  bool is_migration_target() const { return migration_src.has_value(); }
  // 在进行中集合中按完整 PG 标识查找。
  bool is_pg_migrating(pg_t pgid) const { return migrating_pgs.contains(pgid); }
  // 只有源池达到已迁移下界且未列为进行中的 PG 才算完成。
  bool has_pg_migrated(pg_t pgid) const {
    return is_migration_src() &&
      (pgid.ps() >= lowest_migrated_pg) &&
      !is_pg_migrating(pgid);
  }
  // 保存本池对通用策略的显式覆盖项。
  pool_opts_t opts; ///< options

  // 内容指纹用于块级去重，与按请求号抑制写重试相互独立。
  typedef enum {
    TYPE_FINGERPRINT_INVALID = -1,
    TYPE_FINGERPRINT_NONE = 0,
    TYPE_FINGERPRINT_SHA1 = 1,     
    TYPE_FINGERPRINT_SHA256 = 2,     
    TYPE_FINGERPRINT_SHA512 = 3,     
  } fingerprint_t;
  // 解析指纹策略，明确禁用与无法识别分别返回不同枚举值。
  static fingerprint_t get_fingerprint_from_str(const std::string& s) {
    if (s == "none")
      return TYPE_FINGERPRINT_NONE;
    if (s == "sha1")
      return TYPE_FINGERPRINT_SHA1;
    if (s == "sha256")
      return TYPE_FINGERPRINT_SHA256;
    if (s == "sha512")
      return TYPE_FINGERPRINT_SHA512;
    // 空字符串也走无效分支，不自动选取算法。
    return TYPE_FINGERPRINT_INVALID;
  }
  // 从池选项读取指纹策略，未配置时解析空串。
  const fingerprint_t get_fingerprint_type() const {
    std::string fp_str;
    opts.get(pool_opts_t::FINGERPRINT_ALGORITHM, &fp_str);
    return get_fingerprint_from_str(fp_str);
  }
  const char *get_fingerprint_name() const {
    std::string fp_str;
    fingerprint_t fp_t;
    opts.get(pool_opts_t::FINGERPRINT_ALGORITHM, &fp_str);
    fp_t = get_fingerprint_from_str(fp_str);
    return get_fingerprint_name(fp_t);
  }
  static const char *get_fingerprint_name(fingerprint_t m) {
    switch (m) {
    case TYPE_FINGERPRINT_NONE: return "none";
    case TYPE_FINGERPRINT_SHA1: return "sha1";
    case TYPE_FINGERPRINT_SHA256: return "sha256";
    case TYPE_FINGERPRINT_SHA512: return "sha512";
    default: return "unknown";
    }
  }

  // 分块方式决定对象内容如何切分，指纹算法另行指定。
  typedef enum {
    TYPE_DEDUP_CHUNK_INVALID = -1,
    TYPE_DEDUP_CHUNK_NONE = 0,
    TYPE_DEDUP_CHUNK_FASTCDC = 1,     
    TYPE_DEDUP_CHUNK_FIXEDCDC = 2,     
  } dedup_chunk_algo_t;
  // 区分关闭、内容定义分块和固定分块，拒绝未知名称。
  static dedup_chunk_algo_t get_dedup_chunk_algorithm_from_str(const std::string& s) {
    if (s == "none")
      return TYPE_DEDUP_CHUNK_NONE;
    if (s == "fastcdc")
      return TYPE_DEDUP_CHUNK_FASTCDC;
    if (s == "fixed")
      return TYPE_DEDUP_CHUNK_FIXEDCDC;
    return TYPE_DEDUP_CHUNK_INVALID;
  }
  // 从池的分块配置获取对应枚举。
  const dedup_chunk_algo_t get_dedup_chunk_algorithm_type() const {
    std::string algo_str;
    opts.get(pool_opts_t::DEDUP_CHUNK_ALGORITHM, &algo_str);
    return get_dedup_chunk_algorithm_from_str(algo_str);
  }
  const char *get_dedup_chunk_algorithm_name() const {
    std::string dedup_chunk_algo_str;
    dedup_chunk_algo_t dedup_chunk_algo_t;
    opts.get(pool_opts_t::DEDUP_CHUNK_ALGORITHM, &dedup_chunk_algo_str);
    dedup_chunk_algo_t = get_dedup_chunk_algorithm_from_str(dedup_chunk_algo_str);
    return get_dedup_chunk_algorithm_name(dedup_chunk_algo_t);
  }
  static const char *get_dedup_chunk_algorithm_name(dedup_chunk_algo_t m) {
    switch (m) {
    case TYPE_DEDUP_CHUNK_NONE: return "none";
    case TYPE_DEDUP_CHUNK_FASTCDC: return "fastcdc";
    case TYPE_DEDUP_CHUNK_FIXEDCDC: return "fixed";
    default: return "unknown";
    }
  }

  // 读取去重目标池，未设置时保留零值。
  int64_t get_dedup_tier() const {
    int64_t tier_id = 0;
    opts.get(pool_opts_t::DEDUP_TIER, &tier_id);
    return tier_id;
  }
  // 按字节读取分块大小，缺项时返回零。
  int64_t get_dedup_cdc_chunk_size() const {
    int64_t chunk_size = 0;
    opts.get(pool_opts_t::DEDUP_CDC_CHUNK_SIZE, &chunk_size);
    return chunk_size;
  }

  /// application -> key/value metadata
  // 外层按应用名隔离，内层保存该应用自己的键值。
  std::map<std::string, std::map<std::string, std::string>> application_metadata;

private:
  // 缓存每个历史命中周期的整数权重。
  std::vector<uint32_t> grade_table;
  // 纠删码直接读按原始片号索引实际片号。
  std::vector<shard_id_t> shard_mapping; // Used by EC direct reads.

public:
  // 查找指定周期对热度的贡献。
  uint32_t get_grade(unsigned i) const {
    // 超出保留范围的历史命中不计分。
    if (grade_table.size() <= i)
      return 0;
    return grade_table[i];
  }
  // 从百万分的初值按周期递推权重。
  void calc_grade_table() {
    unsigned v = 1000000;
    // 表长与保留的命中集合数一致。
    grade_table.resize(hit_set_count);
    // 每轮先按百分比衰减再存入，首项也已衰减一次。
    for (unsigned i = 0; i < hit_set_count; i++) {
      v = v * (1 - (hit_set_grade_decay_rate / 100.0));
      grade_table[i] = v;
    }
  }

  // 各字段使用声明处的初值，实际布局需由池配置补齐。
  pg_pool_t() = default;

  // When `crush` is non-null, `show_rule_names` is true, and the
  // pool's crush rule still exists, an extra `crush_rule_name`
  // string is emitted alongside the (always-int) `crush_rule`
  // field. Defaults preserve the existing JSON schema.
  void dump(ceph::Formatter *f,
            const CrushWrapper *crush = nullptr,
            bool show_rule_names = false) const;

  // Renders the pool fields used by `pg_pool_t`'s stream operator
  // (which delegates here with `crush == nullptr`). When `crush`
  // is non-null and the pool's rule still exists, `crush_rule` is
  // rendered as the rule name instead of the numeric id; otherwise
  // the numeric id is used so the output is never misleading.
  void print(std::ostream& out, const CrushWrapper *crush = nullptr) const;

  // 取创建时间时借用池内记录。
  const utime_t &get_create_time() const { return create_time; }
  // 读取全部标志，调用方也可只检查关心的掩码。
  uint64_t get_flags() const { return flags; }
  // 传入多位时任一位命中即为真。
  bool has_flag(uint64_t f) const { return flags & f; }
  // 按位添加能力，保留其他设置。
  void set_flag(uint64_t f) { flags |= f; }
  // 清除指定掩码覆盖的位。
  void unset_flag(uint64_t f) { flags &= ~f; }

  // 纠删码池需要记录可供回滚的修改信息。
  bool require_rollback() const {
    return is_erasure();
  }

  /// true if incomplete clones may be present
  // 启用缓存或保留历史标记时都允许快照克隆不完整。
  bool allow_incomplete_clones() const {
    return cache_mode != CACHEMODE_NONE || has_flag(FLAG_INCOMPLETE_CLONES);
  }

  // 由池类型选择副本或纠删码后端。
  unsigned get_type() const { return type; }
  // 目标规模和最低服务规模分别读取。
  unsigned get_size() const { return size; }
  unsigned get_min_size() const { return min_size; }
  // 区数与区内副本数共同描述分区布局。
  unsigned get_num_zones() const { return num_zones; }
  unsigned get_replica() const { return replica; }
  // 取放置规则编号供 CRUSH 映射使用。
  int get_crush_rule() const { return crush_rule; }
  // 按池配置选择对象名散列函数。
  int get_object_hash() const { return object_hash; }
  const char *get_object_hash_name() const {
    return ceph_str_hash_name(get_object_hash());
  }
  // 最近常规配置变更与强制重发边界用途不同。
  epoch_t get_last_change() const { return last_change; }
  // 当前协议按此纪元判断旧请求是否需要重发。
  epoch_t get_last_force_op_resend() const { return last_force_op_resend; }
  // 兼容较早协议时取其专用重发纪元。
  epoch_t get_last_force_op_resend_prenautilus() const {
    return last_force_op_resend_prenautilus;
  }
  // 对早于 Luminous 的旧端使用另一条兼容边界。
  epoch_t get_last_force_op_resend_preluminous() const {
    return last_force_op_resend_preluminous;
  }
  // 快照纪元反映映射变化，序列值用于快照上下文。
  epoch_t get_snap_epoch() const { return snap_epoch; }
  snapid_t get_snap_seq() const { return snap_seq; }
  // 取出保留的所有者编号。
  uint64_t get_auid() const { return auid; }

  // 优先使用显式数据片数，缺失时用每区非主片数量加一推算。
  uint8_t get_ec_data_shard_count() const {
    return ec_data_shard_count.value_or(
      nonprimary_shards.size() / get_num_zones() + 1);
  }

  // 分别推进快照序列与描述它的映射纪元。
  void set_snap_seq(snapid_t s) { snap_seq = s; }
  void set_snap_epoch(epoch_t e) { snap_epoch = e; }

  // 设置与读取条带宽度均按字节计。
  void set_stripe_width(uint32_t s) { stripe_width = s; }
  uint32_t get_stripe_width() const { return stripe_width; }

  // 副本池的不同位置承载可互换的完整副本。
  bool is_replicated()   const { return get_type() == TYPE_REPLICATED; }
  // 纠删码池按分片位置解释数据和校验内容。
  bool is_erasure() const { return get_type() == TYPE_ERASURE; }

  // 副本池默认支持 OMAP，其他池需要能力位。
  bool supports_omap() const {
    return has_flag(FLAG_OMAP) || is_replicated();
  }

  // 未启用覆盖写的纠删码池要求对齐追加。
  bool requires_aligned_append() const {
    return is_erasure() && !has_flag(FLAG_EC_OVERWRITES);
  }
  // 对齐单位取完整条带字节数。
  uint64_t required_alignment() const { return stripe_width; }

  // 单独检查是否开启纠删码覆盖写。
  bool allows_ecoverwrites() const {
    return has_flag(FLAG_EC_OVERWRITES);
  }

  // 优化能力与允许覆盖写使用不同标志。
  bool allows_ecoptimizations() const {
    return has_flag(FLAG_EC_OPTIMIZATIONS);
  }

  // 附属层、带附属层的基础池及配置正值去重目标的池不能经此检查放行非主读。
  bool allows_nonprimary_reads() const {
    return !is_tier() && !has_tiers() && (get_dedup_tier() <= 0);
  }

  // 检查该池是否选择 Crimson。
  bool is_crimson() const {
    return has_flag(FLAG_CRIMSON);
  }

  // 判断是否声明为大容量池。
  bool is_bulk() const {
    return has_flag(FLAG_BULK);
  }

  // 判断节点缺位后能否移动后续节点填补空槽。
  bool can_shift_osds() const {
    switch (get_type()) {
    // 副本角色可互换，位置前移不会改变数据含义。
    case TYPE_REPLICATED:
      return true;
    // 纠删码位置决定编码片身份，空槽必须保留。
    case TYPE_ERASURE:
      return false;
    default:
      // 未知池类型没有安全的移位规则。
      ceph_abort_msg("unhandled pool type");
    }
  }

  // 当前 PG 数用于对象归属，放置计算另取生效的放置规模。
  unsigned get_pg_num() const { return pg_num; }
  unsigned get_pgp_num() const { return pgp_num; }
  // 读取目标规模不会立刻改变现有映射。
  unsigned get_pg_num_target() const { return pg_num_target; }
  unsigned get_pgp_num_target() const { return pgp_num_target; }
  // 获取合并准备阶段公布的待生效规模。
  unsigned get_pg_num_pending() const { return pg_num_pending; }

  // 两类稳定取模分别使用与其规模配套的掩码。
  unsigned get_pg_num_mask() const { return pg_num_mask; }
  unsigned get_pgp_num_mask() const { return pgp_num_mask; }

  // if pg_num is not a multiple of two, pgs are not equally sized.
  // return, for a given pg, the fraction (denominator) of the total
  // pool size that it represents.
  // 估算指定 PG 所占份额时考虑尚未均匀分裂的布局。
  unsigned get_pg_num_divisor(pg_t pgid) const;

  // 未显式设置最小 PG 数时返回零。
  int64_t get_pg_num_min() const {
    int64_t pg_num_min = 0;
    opts.get(pool_opts_t::PG_NUM_MIN, &pg_num_min);
    return pg_num_min;
  }

  // 读取自动伸缩上限，缺项保留零。
  int64_t get_pg_num_max() const {
    int64_t pg_num_max = 0;
    opts.get(pool_opts_t::PG_NUM_MAX, &pg_num_max);
    return pg_num_max;
  }

  // 按字节取目标容量，独立于强制配额。
  int64_t get_target_size_bytes() const {
    int64_t target_size_bytes = 0;
    opts.get(pool_opts_t::TARGET_SIZE_BYTES, &target_size_bytes);
    return target_size_bytes;
  }

  // 按比例配置的目标容量使用浮点数，未指定时为零。
  double get_target_size_ratio() const {
    double target_size_ratio = 0.0;
    opts.get(pool_opts_t::TARGET_SIZE_RATIO, &target_size_ratio);
    return target_size_ratio;
  }

  // 检查待合并关系并通过输出参数区分接收方。
  bool is_pending_merge(pg_t pgid, bool *target) const;

  // 直接设置生效规模时同步重置待生效值。
  void set_pg_num(int p) {
    pg_num = p;
    pg_num_pending = p;
    // 规模变化会改变对象归并所需的掩码。
    calc_pg_masks();
  }
  // 更新放置规模后重算掩码，不改逻辑 PG 数。
  void set_pgp_num(int p) {
    pgp_num = p;
    calc_pg_masks();
  }
  // 先登记待合并规模，当前 PG 数保持不变。
  void set_pg_num_pending(int p) {
    pg_num_pending = p;
    calc_pg_masks();
  }
  // 单独调整目标 PG 数，不立即重新映射对象。
  void set_pg_num_target(int p) {
    pg_num_target = p;
  }
  // 放置目标也可单独调整。
  void set_pgp_num_target(int p) {
    pgp_num_target = p;
  }
  // 每次合并减少一个 PG，并保留此次合并的版本依据。
  void dec_pg_num(pg_t source_pgid,
		  epoch_t ready_epoch,
		  eversion_t source_version,
		  eversion_t target_version,
		  epoch_t last_epoch_started,
		  epoch_t last_epoch_clean) {
    --pg_num;
    // 标记被合并的源 PG 和准备就绪纪元。
    last_pg_merge_meta.source_pgid = source_pgid;
    last_pg_merge_meta.ready_epoch = ready_epoch;
    // 保存两端各自的日志进度，避免只留下合并后的单一版本。
    last_pg_merge_meta.source_version = source_version;
    last_pg_merge_meta.target_version = target_version;
    // 记录协商与完整性历史以便后续恢复。
    last_pg_merge_meta.last_epoch_started = last_epoch_started;
    last_pg_merge_meta.last_epoch_clean = last_epoch_clean;
    // 按缩减后的规模刷新映射掩码。
    calc_pg_masks();
  }

  // 以字节更新容量配额。
  void set_quota_max_bytes(uint64_t m) {
    quota_max_bytes = m;
  }
  // 读取当前容量上限供用量检查。
  uint64_t get_quota_max_bytes() {
    return quota_max_bytes;
  }

  // 对象个数限制可独立于字节数设置。
  void set_quota_max_objects(uint64_t m) {
    quota_max_objects = m;
  }
  // 获取数量配额时不做容量换算。
  uint64_t get_quota_max_objects() {
    return quota_max_objects;
  }

  // 将同一次强制重发事件同步到各代协议使用的纪元。
  void set_last_force_op_resend(uint64_t t) {
    last_force_op_resend = t;
    last_force_op_resend_prenautilus = t;
    last_force_op_resend_preluminous = t;
  }

  // 根据 PG 数和放置规模重建各自的低位掩码。
  void calc_pg_masks();

  /*
   * we have two snap modes:
   *  - pool global snaps
   *    - snap existence/non-existence defined by snaps[] and snap_seq
   *  - user managed snaps
   *    - removal governed by removed_snaps
   *
   * we know which mode we're using based on whether removed_snaps is empty.
   * If nothing has been created, both functions report false.
   */
  // 检查是否使用池统一管理的快照。
  bool is_pool_snaps_mode() const;
  // 判断快照序列是否由调用方管理。
  bool is_unmanaged_snaps_mode() const;
  // 按当前快照模式判断编号是否已删除。
  bool is_removed_snap(snapid_t s) const;

  // 在池快照表按名称查找对应编号。
  snapid_t snap_exists(std::string_view s) const;
  // 分配池快照并记录名称和创建时间。
  void add_snap(const char *n, utime_t stamp);
  // 自管理模式分配编号时按兼容要求维护旧格式信息。
  uint64_t add_unmanaged_snap(bool preoctopus_compat);
  // 删除池管理的指定快照。
  void remove_snap(snapid_t s);
  // 移除自管理快照时按旧版本兼容要求更新记录。
  void remove_unmanaged_snap(snapid_t s, bool preoctopus_compat);

  // 按当前序列和有效池快照构造写入上下文。
  SnapContext get_snap_context() const;

  /// hash a object name+namespace key to a hash position
  // 对命名空间与选定的放置键进行池指定的散列。
  uint32_t hash_key(const std::string& key, const std::string& ns) const;

  /// round a hash position down to a pg num
  // 用当前 PG 数将原始散列归并到有效编号。
  uint32_t raw_hash_to_pg(uint32_t v) const;

  /*
   * map a raw pg (with full precision ps) into an actual pg, for storage
   */
  // 转换逻辑 PG 时保留池号，只归并种子。
  pg_t raw_pg_to_pg(pg_t pg) const;
  
  /*
   * map raw pg (full precision ps) into a placement seed.  include
   * pool id in that value so that different pools don't use the same
   * seeds.
   */
  // 计算交给 CRUSH 的放置种子时使用放置规模，并按池标志混入池号。
  ps_t raw_pg_to_pps(pg_t pg) const;

  /// choose a random hash position within a pg
  // 从给定种子生成仍落在指定 PG 的散列位置。
  uint32_t get_random_pg_position(pg_t pgid, uint32_t seed) const;

  /// EC partial writes: test if a shard is a non-primary. A shard of a zone
  /// that the pool no longer has is one if its relative shard is.
  // 有禁选集合时按区内相对位置检查主角色资格。
  bool is_nonprimary_shard(const shard_id_t shard) const {
    return !nonprimary_shards.empty() &&
      nonprimary_shards.contains(get_relative_shard(shard));
  }

  // 保存直接读取时从原始片号到实际片号的映射。
  void set_shard_mapping(std::vector<shard_id_t> && mapping) {
    shard_mapping = mapping;
  }

  // 把原始片号转换为可用于寻址的分片号。
  shard_id_t get_shard(raw_shard_id_t raw) const {
    // 没有重排表时沿用原编号。
    if (shard_mapping.empty()) {
      return shard_id_t((int)raw);
    }
    // 有重排表时仅在下标范围内取对应项。
    if (std::cmp_less((int)raw, shard_mapping.size())) {
      return shard_mapping[(int)raw];
    } else {
      // 表中没有该位置则返回无分片哨兵。
      return shard_id_t::NO_SHARD;
    }
  }

  // 均分总成员数得到每区位置数。
  int get_zone_size() const {
    return size / get_num_zones();
  }

  /// EC multi-zone: convert absolute shard ID to relative shard ID
  /// For multi-zone EC pools: absolute_shard = relative_shard + zone * (k+m)
  /// where k+m = pool.size
  // 将绝对片号折算到区内，供不同区域复用同一位置规则。
  shard_id_t get_relative_shard(const shard_id_t shard) const {

    // Fast path for common case (id < size) and negative shards
    // 首区编号和负哨兵原样保留。
    if (std::cmp_less(shard.id, get_zone_size())) {
      return shard;
    }
    // Convert absolute to relative using modulo
    // 后续区按区宽取余去掉区偏移。
    return shard_id_t(shard.id % get_zone_size());
  }

  // 按连续片号所在的区间计算区号。
  int get_shard_zone(const shard_id_t shard) const {
    // 首区范围及较小的哨兵值都归入第零区。
    if (std::cmp_less(shard.id, get_zone_size())) {
      return 0;
    }
    return shard.id / get_zone_size();
  }

  /// EC multi-zone: inverse of get_relative_shard() for the given zone
  // 将区起点加上区内片号还原绝对位置。
  shard_id_t get_abs_shard(const shard_id_t rel_shard, int zone) const {
    return shard_id_t(rel_shard.id + zone * get_zone_size());
  }

  // 根据接收方特性选择池配置的兼容布局。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 恢复池配置和映射所需的派生状态。
  void decode(ceph::buffer::list::const_iterator& bl);

  static std::list<pg_pool_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(pg_pool_t)

std::ostream& operator<<(std::ostream& out, const pg_pool_t& p);


/**
 * a summation of object stats
 *
 * This is just a container for object stats; we don't know what for.
 *
 * If you add members in object_stat_sum_t, you should make sure there are
 * not padding among these members.
 * You should also modify the padding_check function.

 */
// PG 更新用有符号计数表达增减量，汇总时可直接并入现有统计。
struct object_stat_sum_t {
  /**************************************************************************
   * WARNING: be sure to update operator==, floor, and split when
   * adding/removing fields!
   **************************************************************************/
  // 逻辑字节数和对象数独立记录，克隆与副本还有单独的计数。
  int64_t num_bytes{0};    // in bytes
  int64_t num_objects{0};
  int64_t num_object_clones{0};
  int64_t num_object_copies{0};  // num_objects * num_replicas
  // 区分主端缺失、冗余不足以及找不到恢复来源的对象。
  int64_t num_objects_missing_on_primary{0};
  int64_t num_objects_degraded{0};
  int64_t num_objects_unfound{0};
  // 读写次数与以 KiB 计的传输量分别累积。
  int64_t num_rd{0};
  int64_t num_rd_kb{0};
  int64_t num_wr{0};
  int64_t num_wr_kb{0};
  int64_t num_scrub_errors{0};	// total deep and shallow scrub errors
  // 恢复工作量按对象、字节和键数分别统计。
  int64_t num_objects_recovered{0};
  int64_t num_bytes_recovered{0};
  int64_t num_keys_recovered{0};
  int64_t num_shallow_scrub_errors{0};
  int64_t num_deep_scrub_errors{0};
  // 缓存脏对象、删除占位和带 OMAP 的对象可能需要不同的后台处理。
  int64_t num_objects_dirty{0};
  int64_t num_whiteouts{0};
  int64_t num_objects_omap{0};
  int64_t num_objects_hit_set_archive{0};
  int64_t num_objects_misplaced{0};
  int64_t num_bytes_hit_set_archive{0};
  // 刷回与驱逐分别记录次数和数据量，提升另计次数。
  int64_t num_flush{0};
  int64_t num_flush_kb{0};
  int64_t num_evict{0};
  int64_t num_evict_kb{0};
  int64_t num_promote{0};
  // 单个 PG 用零或一表示所处模式，聚合后可得到各模式的 PG 数。
  int32_t num_flush_mode_high{0};  // 1 when in high flush mode, otherwise 0
  int32_t num_flush_mode_low{0};   // 1 when in low flush mode, otherwise 0
  int32_t num_evict_mode_some{0};  // 1 when in evict some mode, otherwise 0
  int32_t num_evict_mode_full{0};  // 1 when in evict full mode, otherwise 0
  int64_t num_objects_pinned{0};
  int64_t num_objects_missing{0};
  // 旧快照集只记录数量上界，分裂时不能因均摊为零而漏判。
  int64_t num_legacy_snapsets{0}; ///< upper bound on pre-luminous-style SnapSets
  int64_t num_large_omap_objects{0};
  int64_t num_objects_manifest{0};
  // OMAP 容量与键数分开，迁移也分别累计对象和字节。
  int64_t num_omap_bytes{0};
  int64_t num_omap_keys{0};
  int64_t num_objects_repaired{0};
  int64_t num_objects_migrated{0};
  int64_t num_bytes_migrated{0};

  object_stat_sum_t() = default;

  // 将各计数限制在指定下界，避免差量计算后留下过小的值。
  void floor(int64_t f) {
#define FLOOR(x) if (x < f) x = f
    FLOOR(num_bytes);
    FLOOR(num_objects);
    FLOOR(num_object_clones);
    FLOOR(num_object_copies);
    FLOOR(num_objects_missing_on_primary);
    FLOOR(num_objects_missing);
    FLOOR(num_objects_degraded);
    FLOOR(num_objects_misplaced);
    FLOOR(num_objects_unfound);
    FLOOR(num_rd);
    FLOOR(num_rd_kb);
    FLOOR(num_wr);
    FLOOR(num_wr_kb);
    FLOOR(num_large_omap_objects);
    FLOOR(num_objects_manifest);
    FLOOR(num_omap_bytes);
    FLOOR(num_omap_keys);
    FLOOR(num_shallow_scrub_errors);
    FLOOR(num_deep_scrub_errors);
    // 分项修正后重新求和，保持校验错误总数与分项一致。
    num_scrub_errors = num_shallow_scrub_errors + num_deep_scrub_errors;
    FLOOR(num_objects_recovered);
    FLOOR(num_bytes_recovered);
    FLOOR(num_keys_recovered);
    FLOOR(num_objects_migrated);
    FLOOR(num_bytes_migrated);
    FLOOR(num_objects_dirty);
    FLOOR(num_whiteouts);
    FLOOR(num_objects_omap);
    FLOOR(num_objects_hit_set_archive);
    FLOOR(num_bytes_hit_set_archive);
    FLOOR(num_flush);
    FLOOR(num_flush_kb);
    FLOOR(num_evict);
    FLOOR(num_evict_kb);
    FLOOR(num_promote);
    FLOOR(num_flush_mode_high);
    FLOOR(num_flush_mode_low);
    FLOOR(num_evict_mode_some);
    FLOOR(num_evict_mode_full);
    FLOOR(num_objects_pinned);
    FLOOR(num_legacy_snapsets);
    FLOOR(num_objects_repaired);
#undef FLOOR
  }

  // PG 分裂时按输出槽数平分计数，余数依次分给靠前的槽。
  void split(std::vector<object_stat_sum_t> &out) const {
#define SPLIT(PARAM)                            \
    for (unsigned i = 0; i < out.size(); ++i) { \
      out[i].PARAM = PARAM / out.size();        \
      if (i < (PARAM % out.size())) {           \
	out[i].PARAM++;                         \
      }                                         \
    }
#define SPLIT_PRESERVE_NONZERO(PARAM)		\
    for (unsigned i = 0; i < out.size(); ++i) { \
      if (PARAM)				\
	out[i].PARAM = 1 + PARAM / out.size();	\
      else					\
	out[i].PARAM = 0;			\
    }

    SPLIT(num_bytes);
    SPLIT(num_objects);
    SPLIT(num_object_clones);
    SPLIT(num_object_copies);
    SPLIT(num_objects_missing_on_primary);
    SPLIT(num_objects_missing);
    SPLIT(num_objects_degraded);
    SPLIT(num_objects_misplaced);
    SPLIT(num_objects_unfound);
    SPLIT(num_rd);
    SPLIT(num_rd_kb);
    SPLIT(num_wr);
    SPLIT(num_wr_kb);
    SPLIT(num_large_omap_objects);
    SPLIT(num_objects_manifest);
    SPLIT(num_omap_bytes);
    SPLIT(num_omap_keys);
    SPLIT(num_objects_repaired);
    // 无法确定错误落在哪个子 PG 时，每个子 PG 都保留非零提示。
    SPLIT_PRESERVE_NONZERO(num_shallow_scrub_errors);
    SPLIT_PRESERVE_NONZERO(num_deep_scrub_errors);
    // 按子 PG 各自的深浅校验结果重算总数。
    for (unsigned i = 0; i < out.size(); ++i) {
      out[i].num_scrub_errors = out[i].num_shallow_scrub_errors +
				out[i].num_deep_scrub_errors;
    }
    SPLIT(num_objects_recovered);
    SPLIT(num_bytes_recovered);
    SPLIT(num_keys_recovered);
    SPLIT(num_objects_migrated);
    SPLIT(num_bytes_migrated);
    SPLIT(num_objects_dirty);
    SPLIT(num_whiteouts);
    SPLIT(num_objects_omap);
    SPLIT(num_objects_hit_set_archive);
    SPLIT(num_bytes_hit_set_archive);
    SPLIT(num_flush);
    SPLIT(num_flush_kb);
    SPLIT(num_evict);
    SPLIT(num_evict_kb);
    SPLIT(num_promote);
    SPLIT(num_flush_mode_high);
    SPLIT(num_flush_mode_low);
    SPLIT(num_evict_mode_some);
    SPLIT(num_evict_mode_full);
    SPLIT(num_objects_pinned);
    // 旧快照集可能在任一子 PG 内，保守保留存在性。
    SPLIT_PRESERVE_NONZERO(num_legacy_snapsets);
#undef SPLIT
#undef SPLIT_PRESERVE_NONZERO
  }

  // 整块清零后可复用为下一次差量的初值。
  void clear() {
    // FIPS zeroization audit 20191117: this memset is not security related.
    memset(this, 0, sizeof(*this));
  }

  // 以逻辑对象数和指定副本倍数估算副本总数。
  void calc_copies(int nrep) {
    num_object_copies = nrep * num_objects;
  }

  // 全部字节为零才表示没有统计变化。
  bool is_zero() const {
    return mem_is_zero((char*)this, sizeof(*this));
  }

  // 将一批对象更新的计数增量并入当前值。
  void add(const object_stat_sum_t& o);
  // 扣除旧贡献，便于用新统计替换。
  void sub(const object_stat_sum_t& o);

  void dump(ceph::Formatter *f) const;
  // 整块访问依赖成员间没有隐藏填充，增减字段需同步核对大小。
  void padding_check() {
    static_assert(
      sizeof(object_stat_sum_t) ==
        sizeof(num_bytes) +
        sizeof(num_objects) +
        sizeof(num_object_clones) +
        sizeof(num_object_copies) +
        sizeof(num_objects_missing_on_primary) +
        sizeof(num_objects_degraded) +
        sizeof(num_objects_unfound) +
        sizeof(num_rd) +
        sizeof(num_rd_kb) +
        sizeof(num_wr) +
        sizeof(num_wr_kb) +
        sizeof(num_scrub_errors) +
        sizeof(num_large_omap_objects) +
        sizeof(num_objects_manifest) +
        sizeof(num_omap_bytes) +
        sizeof(num_omap_keys) +
        sizeof(num_objects_repaired) +
        sizeof(num_objects_recovered) +
        sizeof(num_bytes_recovered) +
        sizeof(num_keys_recovered) +
        sizeof(num_objects_migrated) +
        sizeof(num_bytes_migrated) +
        sizeof(num_shallow_scrub_errors) +
        sizeof(num_deep_scrub_errors) +
        sizeof(num_objects_dirty) +
        sizeof(num_whiteouts) +
        sizeof(num_objects_omap) +
        sizeof(num_objects_hit_set_archive) +
        sizeof(num_objects_misplaced) +
        sizeof(num_bytes_hit_set_archive) +
        sizeof(num_flush) +
        sizeof(num_flush_kb) +
        sizeof(num_evict) +
        sizeof(num_evict_kb) +
        sizeof(num_promote) +
        sizeof(num_flush_mode_high) +
        sizeof(num_flush_mode_low) +
        sizeof(num_evict_mode_some) +
        sizeof(num_evict_mode_full) +
        sizeof(num_objects_pinned) +
        sizeof(num_objects_missing) +
        sizeof(num_legacy_snapsets)
      ,
      "object_stat_sum_t have padding");
  }
  // 按版本保存对象计数，供 PG 信息持久化。
  void encode(ceph::buffer::list& bl) const;
  // 从对应格式恢复各类对象计数。
  void decode(ceph::buffer::list::const_iterator& bl);
  static std::list<object_stat_sum_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(object_stat_sum_t)

bool operator==(const object_stat_sum_t& l, const object_stat_sum_t& r);

/**
 * a collection of object stat sums
 *
 * This is a collection of stat sums over different categories.
 */
// 集合包装保留统一汇总入口，实际数值集中在总计中。
struct object_stat_collection_t {
  /**************************************************************************
   * WARNING: be sure to update the operator== when adding/removing fields! *
   **************************************************************************/
  // 所有对象类别共用这一份合计。
  object_stat_sum_t sum;

  // 以同一副本倍数更新集合的副本数。
  void calc_copies(int nrep) {
    sum.calc_copies(nrep);
  }

  void dump(ceph::Formatter *f) const;
  // 编码集合及其对象总计。
  void encode(ceph::buffer::list& bl) const;
  // 恢复集合中的累计值。
  void decode(ceph::buffer::list::const_iterator& bl);
  static std::list<object_stat_collection_t> generate_test_instances();

  // 用总计判断集合是否没有贡献。
  bool is_zero() const {
    return sum.is_zero();
  }

  // 清空累计结果以重新汇总。
  void clear() {
    sum.clear();
  }

  // 在总计上统一施加下界。
  void floor(int64_t f) {
    sum.floor(f);
  }

  // 单批差量可以直接并入总计。
  void add(const object_stat_sum_t& o) {
    sum.add(o);
  }

  // 合并另一集合时只取其汇总值。
  void add(const object_stat_collection_t& o) {
    sum.add(o.sum);
  }
  // 删除集合贡献时按相同维度扣减。
  void sub(const object_stat_collection_t& o) {
    sum.sub(o.sum);
  }
};
WRITE_CLASS_ENCODER(object_stat_collection_t)

inline bool operator==(const object_stat_collection_t& l,
		       const object_stat_collection_t& r) {
  return l.sum == r.sum;
}

enum class scrub_level_t : bool { shallow = false, deep = true };
enum class scrub_type_t : bool { not_repair = false, do_repair = true };

/// is there a scrub in our future?
enum class pg_scrub_sched_status_t : uint16_t {
  unknown,         ///< status not reported yet
  not_queued,	   ///< not in the OSD's scrub queue. Probably not active.
  active,          ///< scrubbing
  scheduled,	   ///< scheduled for a scrub at an already determined time
  queued,	   ///< queued to be scrubbed
  blocked	   ///< blocked waiting for objects to be unlocked
};

struct pg_scrubbing_status_t {
  utime_t m_scheduled_at{};
  int32_t m_duration_seconds{0}; // relevant when scrubbing
  pg_scrub_sched_status_t m_sched_status{pg_scrub_sched_status_t::unknown};
  bool m_is_active{false};
  scrub_level_t m_is_deep{scrub_level_t::shallow};
  bool m_is_periodic{true};
  // the following are only relevant when we are reserving replicas:
  uint16_t m_osd_to_respond{0};
  /// this is the n'th replica we are reserving (out of m_num_to_reserve)
  uint8_t m_ordinal_of_requested_replica{0};
  /// the number of replicas we are reserving for scrubbing. 0 means we are not
  /// in the process of reserving replicas.
  uint8_t m_num_to_reserve{0};
};

bool operator==(const pg_scrubbing_status_t& l, const pg_scrubbing_status_t& r);

/** pg_stat
 * aggregate stats for a single PG.
 */
// PG 持久化状态中同时保留更新进度、成员映射及对象统计。
struct pg_stat_t {
  /**************************************************************************
   * WARNING: be sure to update the operator== when adding/removing fields! *
   **************************************************************************/
  // 数据版本与下方统计上报序号各自推进。
  eversion_t version;
  version_t reported_seq;  // sequence number
  epoch_t reported_epoch;  // epoch of this report
  uint64_t state;
  utime_t last_fresh;   // last reported
  utime_t last_change;  // new state != previous state
  utime_t last_active;  // state & PG_STATE_ACTIVE
  utime_t last_peered;  // state & PG_STATE_ACTIVE || state & PG_STATE_PEERED
  utime_t last_clean;   // state & PG_STATE_CLEAN
  utime_t last_degraded; // state & (PG_STATE_DEGRADED | PG_STATE_UNDERSIZED)
  utime_t last_unstale; // (state & PG_STATE_STALE) == 0
  utime_t last_undegraded; // (state & PG_STATE_DEGRADED) == 0
  utime_t last_fullsized; // (state & PG_STATE_UNDERSIZED) == 0

  // 活动日志覆盖左开右闭区间，磁盘上可能还保留更早的记录。
  eversion_t log_start;         // (log_start,version]
  eversion_t ondisk_log_start;  // there may be more on disk

  epoch_t created;
  epoch_t last_epoch_clean;
  pg_t parent;
  __u32 parent_split_bits;

  eversion_t last_scrub;
  eversion_t last_deep_scrub;
  utime_t last_scrub_stamp;
  utime_t last_deep_scrub_stamp;
  utime_t last_clean_scrub_stamp;
  int32_t last_scrub_duration{0};

  // 对象变化在此汇总，快速更新只覆盖其中常变的部分。
  object_stat_collection_t stats;

  // 完整日志项、裁剪后保留的去重项和磁盘日志分开计数。
  int64_t log_size;
  int64_t log_dups_size;
  int64_t ondisk_log_size;    // >= active_log_size
  int64_t objects_scrubbed;
  double scrub_duration;

  // 期望位置和实际服务成员可能不同，不能互换使用。
  std::vector<int32_t> up, acting;
  // 无缺失分片和按对象位置分组的数量用于描述副本分布。
  std::vector<pg_shard_t> avail_no_missing;
  std::map< std::set<pg_shard_t>, int32_t > object_location_counts;
  epoch_t mapping_epoch;

  std::vector<int32_t> blocked_by;  ///< osds on which the pg is blocked

  // 已清理的快照按连续编号区间记录。
  interval_set<snapid_t> purged_snaps;  ///< recently removed snaps that we've purged

  utime_t last_became_active;
  utime_t last_became_peered;

  /// up, acting primaries
  // 期望主节点与实际提供服务的主节点分开记录。
  int32_t up_primary;
  int32_t acting_primary;

  // snaptrimq.size() is 64bit, but let's be serious - anything over 50k is
  // absurd already, so cap it to 2^32 and save 4 bytes at the same time
  uint32_t snaptrimq_len;
  int64_t objects_trimmed;
  double snaptrim_duration;

  pg_scrubbing_status_t scrub_sched_status;

  // 各类计数可独立失效，聚合时需保留这些标记。
  bool stats_invalid:1;
  /// true if num_objects_dirty is not accurate (because it was not
  /// maintained starting from pool creation)
  bool dirty_stats_invalid:1;
  bool omap_stats_invalid:1;
  bool hitset_stats_invalid:1;
  bool hitset_bytes_stats_invalid:1;
  bool pin_stats_invalid:1;
  bool manifest_stats_invalid:1;

  // 初始没有上报进度或主节点，计数与失效位分别清零。
  pg_stat_t()
    : reported_seq(0),
      reported_epoch(0),
      state(0),
      created(0), last_epoch_clean(0),
      parent_split_bits(0),
      log_size(0), log_dups_size(0),
      ondisk_log_size(0),
      objects_scrubbed(0),
      scrub_duration(0),
      mapping_epoch(0),
      up_primary(-1),
      acting_primary(-1),
      snaptrimq_len(0),
      objects_trimmed(0),
      snaptrim_duration(0.0),
      stats_invalid(false),
      dirty_stats_invalid(false),
      omap_stats_invalid(false),
      hitset_stats_invalid(false),
      hitset_bytes_stats_invalid(false),
      pin_stats_invalid(false),
      manifest_stats_invalid(false)
  { }

  // 当前仍干净时可把上报纪元作为已知干净进度。
  epoch_t get_effective_last_epoch_clean() const {
    if (state & PG_STATE_CLEAN) {
      // we are clean as of this report, and should thus take the
      // reported epoch
      return reported_epoch;
    } else {
      // 否则只能使用上次记录的干净纪元。
      return last_epoch_clean;
    }
  }

  // 按上报纪元和序号判断统计新旧，不能拿它比较对象更新。
  std::pair<epoch_t, version_t> get_version_pair() const {
    return { reported_epoch, reported_seq };
  }

  // 对对象统计、日志长度及快照清理队列长度施加下界。
  void floor(int64_t f) {
    stats.floor(f);
    if (log_size < f)
      log_size = f;
    if (ondisk_log_size < f)
      ondisk_log_size = f;
    if (snaptrimq_len < f)
      snaptrimq_len = f;
  }

  // 参与加减的任一方不可信时，结果也保留对应失效位。
  void add_sub_invalid_flags(const pg_stat_t& o) {
    // adding (or subtracting!) invalid stats render our stats invalid too
    stats_invalid |= o.stats_invalid;
    dirty_stats_invalid |= o.dirty_stats_invalid;
    omap_stats_invalid |= o.omap_stats_invalid;
    hitset_stats_invalid |= o.hitset_stats_invalid;
    hitset_bytes_stats_invalid |= o.hitset_bytes_stats_invalid;
    pin_stats_invalid |= o.pin_stats_invalid;
    manifest_stats_invalid |= o.manifest_stats_invalid;
  }
  // 汇总对象和日志计数，并限制无符号队列长度的累加范围。
  void add(const pg_stat_t& o) {
    stats.add(o.stats);
    log_size += o.log_size;
    log_dups_size += o.log_dups_size;
    ondisk_log_size += o.ondisk_log_size;
    // 先扩宽再相加，结果最多保留到二的三十一次方。
    snaptrimq_len = std::min((uint64_t)snaptrimq_len + o.snaptrimq_len,
                             (uint64_t)(1ull << 31));
    add_sub_invalid_flags(o);
  }
  // 撤销统计贡献时单独防止无符号队列长度下溢。
  void sub(const pg_stat_t& o) {
    stats.sub(o.stats);
    log_size -= o.log_size;
    log_dups_size -= o.log_dups_size;
    ondisk_log_size -= o.ondisk_log_size;
    // 只在剩余量为正时相减，否则归零。
    if (o.snaptrimq_len < snaptrimq_len) {
      snaptrimq_len -= o.snaptrimq_len;
    } else {
      snaptrimq_len = 0;
    }
    // 扣减不能自动恢复失效统计的可信度。
    add_sub_invalid_flags(o);
  }

  // 根据主节点限制检查给定节点是否属于服务集合。
  bool is_acting_osd(int32_t osd, bool primary) const;
  void dump(ceph::Formatter *f) const;
  void dump_brief(ceph::Formatter *f) const;
  std::string dump_scrub_schedule() const;
  // 将 PG 统计作为状态的一部分编码。
  void encode(ceph::buffer::list &bl) const;
  // 恢复统计版本、成员和计数信息。
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<pg_stat_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_stat_t)

bool operator==(const pg_stat_t& l, const pg_stat_t& r);

/** store_statfs_t
 * ObjectStore full statfs information
 */
struct store_statfs_t
{
  uint64_t total = 0;                  ///< Total bytes
  uint64_t available = 0;              ///< Free bytes available
  uint64_t internally_reserved = 0;    ///< Bytes reserved for internal purposes

  int64_t allocated = 0;               ///< Bytes allocated by the store

  int64_t data_stored = 0;                ///< Bytes actually stored by the user
  int64_t data_compressed = 0;            ///< Bytes stored after compression
  int64_t data_compressed_allocated = 0;  ///< Bytes allocated for compressed data
  int64_t data_compressed_original = 0;   ///< Bytes that were compressed

  int64_t omap_allocated = 0;         ///< approx usage of omap data
  int64_t internal_metadata = 0;      ///< approx usage of internal metadata

  void reset() {
    *this = store_statfs_t();
  }
  void floor(int64_t f) {
#define FLOOR(x) if (int64_t(x) < f) x = f
    FLOOR(total);
    FLOOR(available);
    FLOOR(internally_reserved);
    FLOOR(allocated);
    FLOOR(data_stored);
    FLOOR(data_compressed);
    FLOOR(data_compressed_allocated);
    FLOOR(data_compressed_original);

    FLOOR(omap_allocated);
    FLOOR(internal_metadata);
#undef FLOOR
  }

  bool operator ==(const store_statfs_t& other) const;
  bool is_zero() const {
    return *this == store_statfs_t();
  }

  uint64_t get_used() const {
    return total - available - internally_reserved;
  }

  // this accumulates both actually used and statfs's internally_reserved
  uint64_t get_used_raw() const {
    return total - available;
  }

  float get_used_raw_ratio() const {
    if (total) {
      return (float)get_used_raw() / (float)total;
    } else {
      return 0.0;
    }
  }

  // helpers to ease legacy code porting
  uint64_t kb_avail() const {
    return available >> 10;
  }
  uint64_t kb() const {
    return total >> 10;
  }
  uint64_t kb_used() const {
    return (total - available - internally_reserved) >> 10;
  }
  uint64_t kb_used_raw() const {
    return get_used_raw() >> 10;
  }

  uint64_t kb_used_data() const {
    return allocated >> 10;
  }
  uint64_t kb_used_omap() const {
    return omap_allocated >> 10;
  }

  uint64_t kb_used_internal_metadata() const {
    return internal_metadata >> 10;
  }

  void add(const store_statfs_t& o) {
    total += o.total;
    available += o.available;
    internally_reserved += o.internally_reserved;
    allocated += o.allocated;
    data_stored += o.data_stored;
    data_compressed += o.data_compressed;
    data_compressed_allocated += o.data_compressed_allocated;
    data_compressed_original += o.data_compressed_original;
    omap_allocated += o.omap_allocated;
    internal_metadata += o.internal_metadata;
  }
  void sub(const store_statfs_t& o) {
    total -= o.total;
    available -= o.available;
    internally_reserved -= o.internally_reserved;
    allocated -= o.allocated;
    data_stored -= o.data_stored;
    data_compressed -= o.data_compressed;
    data_compressed_allocated -= o.data_compressed_allocated;
    data_compressed_original -= o.data_compressed_original;
    omap_allocated -= o.omap_allocated;
    internal_metadata -= o.internal_metadata;
  }
  void dump(ceph::Formatter *f) const;
  DENC(store_statfs_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.total, p);
    denc(v.available, p);
    denc(v.internally_reserved, p);
    denc(v.allocated, p);
    denc(v.data_stored, p);
    denc(v.data_compressed, p);
    denc(v.data_compressed_allocated, p);
    denc(v.data_compressed_original, p);
    denc(v.omap_allocated, p);
    denc(v.internal_metadata, p);
    DENC_FINISH(p);
  }
  static std::list<store_statfs_t> generate_test_instances();
};
WRITE_CLASS_DENC(store_statfs_t)

std::ostream &operator<<(std::ostream &lhs, const store_statfs_t &rhs);

/** osd_stat
 * aggregate stats for an osd
 */
struct osd_stat_t {
  store_statfs_t statfs;
  std::vector<int> hb_peers;
  int32_t snap_trim_queue_len, num_snap_trimming;
  uint64_t num_shards_repaired;

  pow2_hist_t op_queue_age_hist;

  objectstore_perf_stat_t os_perf_stat;
  osd_alerts_t os_alerts;

  epoch_t up_from = 0;
  uint64_t seq = 0;

  uint32_t num_pgs = 0;

  uint32_t num_osds = 0;
  uint32_t num_per_pool_osds = 0;
  uint32_t num_per_pool_omap_osds = 0;

  struct Interfaces {
    uint32_t last_update;  // in seconds
    uint32_t back_pingtime[3];
    uint32_t back_min[3];
    uint32_t back_max[3];
    uint32_t back_last;
    uint32_t front_pingtime[3];
    uint32_t front_min[3];
    uint32_t front_max[3];
    uint32_t front_last;
  };
  std::map<int, Interfaces> hb_pingtime;  ///< map of osd id to Interfaces

  osd_stat_t() : snap_trim_queue_len(0), num_snap_trimming(0),
       num_shards_repaired(0)	{}

 void add(const osd_stat_t& o) {
    statfs.add(o.statfs);
    snap_trim_queue_len += o.snap_trim_queue_len;
    num_snap_trimming += o.num_snap_trimming;
    num_shards_repaired += o.num_shards_repaired;
    op_queue_age_hist.add(o.op_queue_age_hist);
    os_perf_stat.add(o.os_perf_stat);
    num_pgs += o.num_pgs;
    num_osds += o.num_osds;
    num_per_pool_osds += o.num_per_pool_osds;
    num_per_pool_omap_osds += o.num_per_pool_omap_osds;
    for (const auto& a : o.os_alerts) {
      auto& target = os_alerts[a.first];
      for (auto& i : a.second) {
	target.emplace(i.first, i.second);
      }
    }
  }
  void sub(const osd_stat_t& o) {
    statfs.sub(o.statfs);
    snap_trim_queue_len -= o.snap_trim_queue_len;
    num_snap_trimming -= o.num_snap_trimming;
    num_shards_repaired -= o.num_shards_repaired;
    op_queue_age_hist.sub(o.op_queue_age_hist);
    os_perf_stat.sub(o.os_perf_stat);
    num_pgs -= o.num_pgs;
    num_osds -= o.num_osds;
    num_per_pool_osds -= o.num_per_pool_osds;
    num_per_pool_omap_osds -= o.num_per_pool_omap_osds;
    for (const auto& a : o.os_alerts) {
      auto& target = os_alerts[a.first];
      for (auto& i : a.second) {
        target.erase(i.first);
      }
      if (target.empty()) {
	os_alerts.erase(a.first);
      }
    }
  }
  void dump(ceph::Formatter *f, bool with_net = true) const;
  void dump_ping_time(ceph::Formatter *f) const;
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<osd_stat_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(osd_stat_t)

inline bool operator==(const osd_stat_t& l, const osd_stat_t& r) {
  return l.statfs == r.statfs &&
    l.snap_trim_queue_len == r.snap_trim_queue_len &&
    l.num_snap_trimming == r.num_snap_trimming &&
    l.num_shards_repaired == r.num_shards_repaired &&
    l.hb_peers == r.hb_peers &&
    l.op_queue_age_hist == r.op_queue_age_hist &&
    l.os_perf_stat == r.os_perf_stat &&
    l.num_pgs == r.num_pgs &&
    l.num_osds == r.num_osds &&
    l.num_per_pool_osds == r.num_per_pool_osds &&
    l.num_per_pool_omap_osds == r.num_per_pool_omap_osds;
}
inline bool operator!=(const osd_stat_t& l, const osd_stat_t& r) {
  return !(l == r);
}

std::ostream& operator<<(std::ostream& out, const osd_stat_t& s);

/*
 * summation over an entire pool
 */
struct pool_stat_t {
  object_stat_collection_t stats;
  store_statfs_t store_stats;
  int64_t log_size;
  int64_t ondisk_log_size;    // >= active_log_size
  int32_t up;       ///< number of up replicas or shards
  int32_t acting;   ///< number of acting replicas or shards
  int32_t num_store_stats; ///< amount of store_stats accumulated

  pool_stat_t() : log_size(0), ondisk_log_size(0), up(0), acting(0),
    num_store_stats(0)
  { }

  void floor(int64_t f) {
    stats.floor(f);
    store_stats.floor(f);
    if (log_size < f)
      log_size = f;
    if (ondisk_log_size < f)
      ondisk_log_size = f;
    if (up < f)
      up = f;
    if (acting < f)
      acting = f;
    if (num_store_stats < f)
      num_store_stats = f;
  }

  void add(const store_statfs_t& o) {
    store_stats.add(o);
    ++num_store_stats;
  }
  void sub(const store_statfs_t& o) {
    store_stats.sub(o);
    --num_store_stats;
  }

  void add(const pg_stat_t& o) {
    stats.add(o.stats);
    log_size += o.log_size;
    ondisk_log_size += o.ondisk_log_size;
    up += o.up.size();
    acting += o.acting.size();
  }
  void sub(const pg_stat_t& o) {
    stats.sub(o.stats);
    log_size -= o.log_size;
    ondisk_log_size -= o.ondisk_log_size;
    up -= o.up.size();
    acting -= o.acting.size();
  }

  bool is_zero() const {
    return (stats.is_zero() &&
            store_stats.is_zero() &&
	    log_size == 0 &&
	    ondisk_log_size == 0 &&
	    up == 0 &&
	    acting == 0 &&
	    num_store_stats == 0);
  }

  // helper accessors to retrieve used/netto bytes depending on the
  // collection method: new per-pool objectstore report or legacy PG
  // summation at OSD.
  // In legacy mode used and netto values are the same. But for new per-pool
  // collection 'used' provides amount of space ALLOCATED at all related OSDs 
  // and 'netto' is amount of stored user data.
  uint64_t get_allocated_data_bytes(bool per_pool) const {
    if (per_pool) {
      return store_stats.allocated;
    } else {
      // legacy mode, use numbers from 'stats'
      return stats.sum.num_bytes + stats.sum.num_bytes_hit_set_archive;
    }
  }
  uint64_t get_allocated_omap_bytes(bool per_pool_omap) const {
    if (per_pool_omap) {
      return store_stats.omap_allocated;
    } else {
      // omap is not broken out by pool by nautilus bluestore; report the
      // scrub value.  this will be imprecise in that it won't account for
      // any storage overhead/efficiency.
      return stats.sum.num_omap_bytes;
    }
  }
  uint64_t get_user_data_bytes(float raw_used_rate, ///< space amp factor
			       bool per_pool) const {
    // NOTE: we need the space amp factor so that we can work backwards from
    // the raw utilization to the amount of data that the user actually stored.
    if (per_pool) {
      return raw_used_rate ? store_stats.data_stored / raw_used_rate : 0;
    } else {
      // legacy mode, use numbers from 'stats'.  note that we do NOT use the
      // raw_used_rate factor here because we are working from the PG stats
      // directly.
      return stats.sum.num_bytes + stats.sum.num_bytes_hit_set_archive;
    }
  }
  uint64_t get_user_omap_bytes(float raw_used_rate, ///< space amp factor
			       bool per_pool_omap) const {
    if (per_pool_omap) {
      return raw_used_rate ? store_stats.omap_allocated / raw_used_rate : 0;
    } else {
      // omap usage is lazily reported during scrub; this value may lag.
      return stats.sum.num_omap_bytes;
    }
  }

  void dump(ceph::Formatter *f) const;
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator &bl);
  static std::list<pool_stat_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(pool_stat_t)


// -----------------------------------------

/**
 * pg_hit_set_info_t - information about a single recorded HitSet
 *
 * Track basic metadata about a HitSet, like the number of insertions
 * and the time range it covers.
 */
// 每段命中归档由时间范围、写入版本和命名方式共同识别。
struct pg_hit_set_info_t {
  // 时间范围用于定位归档覆盖的访问周期。
  utime_t begin, end;   ///< time interval
  // 保存写入归档对象时分配的 PG 版本。
  eversion_t version;   ///< version this HitSet object was written
  // 重新定位老归档时必须沿用创建时的时区规则。
  bool using_gmt;	///< use gmt for creating the hit_set archive object name

  // 归档时间相同但版本或命名方式不同也不能视作同一记录。
  friend bool operator==(const pg_hit_set_info_t& l,
			 const pg_hit_set_info_t& r) {
    return
      l.begin == r.begin &&
      l.end == r.end &&
      l.version == r.version &&
      l.using_gmt == r.using_gmt;
  }

  // 新归档默认使用格林尼治时间命名。
  explicit pg_hit_set_info_t(bool using_gmt = true)
    : using_gmt(using_gmt) {}

  // 保存后续查找归档所需的时间和版本。
  void encode(ceph::buffer::list &bl) const;
  // 解码时恢复创建时使用的命名方式。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_hit_set_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_hit_set_info_t)

/**
 * pg_hit_set_history_t - information about a history of hitsets
 *
 * Include information about the currently accumulating hit set as well
 * as archived/historical ones.
 */
// PG 同时保存当前命中集合的进度和已归档周期。
struct pg_hit_set_history_t {
  // 标出当前集合已经纳入的最后一次更新。
  eversion_t current_last_update;  ///< last version inserted into current set
  // 历史由旧到新排列，便于从前端淘汰过期项。
  std::list<pg_hit_set_info_t> history; ///< archived sets, sorted oldest -> newest

  // 当前进度与归档列表都相同才可复用历史。
  friend bool operator==(const pg_hit_set_history_t& l,
			 const pg_hit_set_history_t& r) {
    return
      l.current_last_update == r.current_last_update &&
      l.history == r.history;
  }

  // 将命中进度和有序归档记录一并写出。
  void encode(ceph::buffer::list &bl) const;
  // 恢复当前集合与历史集合的衔接位置。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_hit_set_history_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_hit_set_history_t)


// -----------------------------------------

/**
 * pg_history_t - information about recent pg peering/mapping history
 *
 * This is aggressively shared between OSDs to bound the amount of past
 * history they need to worry about.
 */
// 对等协商时合并各分片掌握的历史，确定哪些旧区间仍可能影响当前读写。
struct pg_history_t {
  // PG 可因分裂晚于池创建，两个创建纪元分别保存。
  epoch_t epoch_created = 0;       // epoch in which *pg* was created (pool or pg)
  // 池的创建纪元限定可以追溯的映射历史。
  epoch_t epoch_pool_created = 0;  // epoch in which *pool* was created
			       // (note: may be pg creation epoch for
			       // pre-luminous clusters)
  // 汇总各端已知的最近启动纪元下界，不限于本机。
  epoch_t last_epoch_started = 0;;  // lower bound on last epoch started (anywhere, not necessarily locally)
                                    // https://docs.ceph.com/docs/master/dev/osd_internals/last_epoch_started/
  // 记录该次启动所属区间的开始纪元，用来关联旧读租约。
  epoch_t last_interval_started = 0;; // first epoch of last_epoch_started interval
  // 最近一次已知全体完整的纪元可缩短需要调查的历史。
  epoch_t last_epoch_clean = 0;;    // lower bound on last epoch the PG was completely clean.
  // 保存干净状态所在区间的起点。
  epoch_t last_interval_clean = 0;; // first epoch of last_epoch_clean interval
  // 作为父或子参与分裂时都要保留这次边界。
  epoch_t last_epoch_split = 0;;    // as parent or child
  // 池满或集群满都可能影响跨纪元重试的写入。
  epoch_t last_epoch_marked_full = 0;;  // pool or cluster

  /**
   * In the event of a map discontinuity, same_*_since may reflect the first
   * map the osd has seen in the new map sequence rather than the actual start
   * of the interval.  This is ok since a discontinuity at epoch e means there
   * must have been a clean interval between e and now and that we cannot be
   * in the active set during the interval containing e.
   */
  // 记录已知的期望成员集合稳定起点，映射有断档时可能晚于实际变化。
  epoch_t same_up_since = 0;;       // same acting set since
  // 当前映射区间从这里开始，判断还需考虑实际服务成员等条件。
  epoch_t same_interval_since = 0;;   // same acting AND up set since
  // 主节点保持不变的范围可能跨越多个成员区间。
  epoch_t same_primary_since = 0;;  // same primary at least back through this epoch.

  // 普通校验和深度校验各有独立的版本进度。
  eversion_t last_scrub;
  eversion_t last_deep_scrub;
  // 校验时间与版本分别合并，另记最后一次无错误的时间。
  utime_t last_scrub_stamp;
  utime_t last_deep_scrub_stamp;
  utime_t last_clean_scrub_stamp;

  /// upper bound on how long prior interval readable (relative to encode time)
  // 保存旧区间可能仍可读的剩余时长上界，零表示无需额外等待。
  ceph::timespan prior_readable_until_ub = ceph::timespan::zero();

  /**
   * PG vulnerability-window onset, merged across peers (unlike pg_stat_t's
   * same-named fields, which are only ever wholesale-copied, never merged
   * -- see merge() below). last_degraded stays pinned at the true onset
   * once latched; vuln_window_reported is a separate "recorded up to"
   * marker (the time of the clean publish that closed the last window)
   * that gates re-recording, so last_degraded itself never needs to be
   * artificially moved. last_clean is set to vuln_window_reported's value
   * on each close and is not read by newer code; it is kept for peers on
   * older code, whose merge() anchors on it. None of these fields change
   * on an ordinary clean publish, so that publish can still persist via
   * _fastinfo.
   */
  // 降级起点和恢复干净的时刻共同界定风险窗口。
  utime_t last_degraded;
  utime_t last_clean;
  // 记录已上报的窗口边界，防止旧历史重新打开已结束的窗口。
  utime_t vuln_window_reported;

  /**
   * Active-rebuild span onset (pg_rebuild_duration's counterpart to
   * last_degraded above), merged across peers the same way -- see merge()
   * below. Unlike last_degraded, which closes when the PG reaches clean,
   * a rebuild span closes whenever Recovering/Backfilling simply ends,
   * independent of whether the PG ever reaches clean:
   * rebuild_span_reported is this field's own "recorded up to" marker,
   * serving the same role vuln_window_reported serves for last_degraded.
   */
  // 重建开始时间与最近已上报边界配对判断当前阶段是否仍开放。
  utime_t last_rebuild_active_start;
  utime_t rebuild_span_reported;

  /**
   * Active-rebuild time accrued by the current episode's already-
   * paused spans (each one folded in by PeeringState::
   * pause_rebuild_span()), excluding any still-armed span. Means
   * nothing on its own -- only relative to last_rebuild_active_start,
   * so it travels with whichever side's onset wins in merge() below,
   * rather than being merged independently. Recorded, together with
   * that still-armed span, by PeeringState::close_rebuild_span();
   * zeroed after recording.
   */
  // 只累计重建实际活跃的时长，合并历史时需与对应起点一起选取。
  utime_t rebuild_active_accum;

  // 比较历史时也要检查租约剩余时间和重建进度。
  friend bool operator==(const pg_history_t& l, const pg_history_t& r) {
    return
      l.epoch_created == r.epoch_created &&
      l.epoch_pool_created == r.epoch_pool_created &&
      l.last_epoch_started == r.last_epoch_started &&
      l.last_interval_started == r.last_interval_started &&
      l.last_epoch_clean == r.last_epoch_clean &&
      l.last_interval_clean == r.last_interval_clean &&
      l.last_epoch_split == r.last_epoch_split &&
      l.last_epoch_marked_full == r.last_epoch_marked_full &&
      l.same_up_since == r.same_up_since &&
      l.same_interval_since == r.same_interval_since &&
      l.same_primary_since == r.same_primary_since &&
      l.last_scrub == r.last_scrub &&
      l.last_deep_scrub == r.last_deep_scrub &&
      l.last_scrub_stamp == r.last_scrub_stamp &&
      l.last_deep_scrub_stamp == r.last_deep_scrub_stamp &&
      l.last_clean_scrub_stamp == r.last_clean_scrub_stamp &&
      l.prior_readable_until_ub == r.prior_readable_until_ub &&
      l.last_degraded == r.last_degraded &&
      l.last_clean == r.last_clean &&
      l.vuln_window_reported == r.vuln_window_reported &&
      l.last_rebuild_active_start == r.last_rebuild_active_start &&
      l.rebuild_span_reported == r.rebuild_span_reported &&
      l.rebuild_active_accum == r.rebuild_active_accum;
  }

  // 空历史使用零纪元表示还未获知创建与启动信息。
  pg_history_t() {}
  // 新建时以创建纪元初始化各稳定边界，以创建时刻作为校验调度基准。
  pg_history_t(epoch_t created, utime_t stamp)
    : epoch_created(created),
      epoch_pool_created(created),
      same_up_since(created),
      same_interval_since(created),
      same_primary_since(created),
      last_scrub_stamp(stamp),
      last_deep_scrub_stamp(stamp),
      last_clean_scrub_stamp(stamp) {}
  
  // 合并对端掌握的更新历史，返回本地字段是否发生变化。
  bool merge(const pg_history_t &other) {
    // Here, we only update the fields which cannot be calculated from the OSDmap.
    bool modified = false;
    // 保留较新的 PG 创建边界。
    if (epoch_created < other.epoch_created) {
      epoch_created = other.epoch_created;
      modified = true;
    }
    // 池创建历史单独推进，不能直接用分裂生成的 PG 创建时间代替。
    if (epoch_pool_created < other.epoch_pool_created) {
      // FIXME: for jewel compat only; this should either be 0 or always the
      // same value across all pg instances.
      epoch_pool_created = other.epoch_pool_created;
      modified = true;
    }
    // 只提高已知启动纪元的下界。
    if (last_epoch_started < other.last_epoch_started) {
      last_epoch_started = other.last_epoch_started;
      modified = true;
    }
    // 新启动区间使旧区间对应的剩余可读时限失效。
    if (last_interval_started < other.last_interval_started) {
      last_interval_started = other.last_interval_started;
      // if we are learning about a newer *started* interval, our
      // readable_until_ub is obsolete
      // 与启动区间一起接管对端的等待上界。
      prior_readable_until_ub = other.prior_readable_until_ub;
      modified = true;
    // 同一启动区间可采纳更短的安全上界，避免不必要的等待。
    } else if (other.last_interval_started == last_interval_started &&
	       other.prior_readable_until_ub < prior_readable_until_ub) {
      // if other is the *same* interval, than pull our upper bound in
      // if they have a tighter bound.
      prior_readable_until_ub = other.prior_readable_until_ub;
      modified = true;
    }
    // 对端确认过更晚的干净状态时推进本地记录。
    if (last_epoch_clean < other.last_epoch_clean) {
      last_epoch_clean = other.last_epoch_clean;
      modified = true;
    }
    // 干净区间起点也独立取较新值。
    if (last_interval_clean < other.last_interval_clean) {
      last_interval_clean = other.last_interval_clean;
      modified = true;
    }
    // 记录任一方知道的最近分裂。
    if (last_epoch_split < other.last_epoch_split) {
      last_epoch_split = other.last_epoch_split; 
      modified = true;
    }
    // 避免旧历史抹去较新的满状态事件。
    if (last_epoch_marked_full < other.last_epoch_marked_full) {
      last_epoch_marked_full = other.last_epoch_marked_full;
      modified = true;
    }
    // 普通校验只向更高版本推进。
    if (other.last_scrub > last_scrub) {
      last_scrub = other.last_scrub;
      modified = true;
    }
    // 校验时刻单独更新，版本相同也可能再次做过校验。
    if (other.last_scrub_stamp > last_scrub_stamp) {
      last_scrub_stamp = other.last_scrub_stamp;
      modified = true;
    }
    // 深度校验进度不能从普通校验推断。
    if (other.last_deep_scrub > last_deep_scrub) {
      last_deep_scrub = other.last_deep_scrub;
      modified = true;
    }
    // 保留较新的深度校验时间。
    if (other.last_deep_scrub_stamp > last_deep_scrub_stamp) {
      last_deep_scrub_stamp = other.last_deep_scrub_stamp;
      modified = true;
    }
    // 只有更新的无错误校验时刻才能替换原值。
    if (other.last_clean_scrub_stamp > last_clean_scrub_stamp) {
      last_clean_scrub_stamp = other.last_clean_scrub_stamp;
      modified = true;
    }

    // vuln_window_reported only ever advances, so a plain max-merge. It
    // is merged first because it anchors the onset merge below.
    // 先统一已上报边界，再判断双方的降级窗口是否尚未结束。
    if (other.vuln_window_reported > vuln_window_reported) {
      vuln_window_reported = other.vuln_window_reported;
      modified = true;
    }
    // last_clean is not read by newer code (see the field comment above);
    // a plain max-merge keeps it meaningful for peers on older code.
    // 最近一次干净状态取双方较晚的观测值。
    if (other.last_clean > last_clean) {
      last_clean = other.last_clean;
      modified = true;
    }
    // Vulnerability-window onset: not monotonic, so take the EARLIEST
    // still-open onset (whoever noticed the transition first), anchored
    // against the merged vuln_window_reported. If neither side is open,
    // both onsets are just stale leftovers, so fall back to a plain max.
    {
      // 双方用同一个已上报边界判断降级起点是否仍有效。
      const bool mine_open = last_degraded > vuln_window_reported;
      const bool other_open = other.last_degraded > vuln_window_reported;
      utime_t merged_last_degraded;
      // 两端都处于未上报窗口时保留更早的起点，避免缩短持续时间。
      if (mine_open && other_open) {
        merged_last_degraded = std::min(last_degraded, other.last_degraded);
      // 只有本地窗口仍开放时保留本地起点。
      } else if (mine_open) {
        merged_last_degraded = last_degraded;
      // 只有对端仍有未上报窗口时接管其起点。
      } else if (other_open) {
        merged_last_degraded = other.last_degraded;
      } else {
        // Neither side shows a currently-open window, so last_degraded is
        // just a stale marker from a past (already-closed) episode on each
        // side -- treat it as an ordinary monotonic value here and take the
        // max, exactly like vuln_window_reported above.
        // 两边都已结束时只保留较新的历史时间。
        merged_last_degraded = std::max(last_degraded, other.last_degraded);
      }
      // 合并值确有变化才标记需要更新。
      if (merged_last_degraded != last_degraded) {
        last_degraded = merged_last_degraded;
        modified = true;
      }
    }

    // Active-rebuild span onset + its pause accumulator
    // (rebuild_active_accum). Like last_degraded, non-monotonic, but
    // there's no "clean" field to anchor against -- a span closes on a
    // pause OR a genuine finish alike (pause_rebuild_span()/
    // close_rebuild_span()). So rebuild_span_reported instead marks
    // "this side's most recent transition of either kind": whichever
    // side's is strictly newer simply has newer information and its
    // onset+accum pair wins outright -- the two always travel together,
    // since accum only means anything relative to the onset it was
    // accrued against. Equal reported values (the ordinary case right
    // after a handover) fall back to the earliest-open-onset rule above.
    // 对端重建上报边界更晚时，起点与累计时长必须整组采用。
    if (other.rebuild_span_reported > rebuild_span_reported) {
      rebuild_span_reported = other.rebuild_span_reported;
      last_rebuild_active_start = other.last_rebuild_active_start;
      rebuild_active_accum = other.rebuild_active_accum;
      modified = true;
    // 边界相同时才比较未结束的重建阶段。
    } else if (other.rebuild_span_reported == rebuild_span_reported) {
      const bool mine_open = last_rebuild_active_start > rebuild_span_reported;
      const bool other_open = other.last_rebuild_active_start > rebuild_span_reported;
      // Adopt other's onset+accum if it has something open that this
      // side doesn't, or started earlier (earliest open onset wins).
      utime_t merged_onset = last_rebuild_active_start;
      utime_t merged_accum = rebuild_active_accum;
      // 本地没有开放阶段或对端起步更早时选择对端。
      bool adopt_other = other_open &&
        (!mine_open || other.last_rebuild_active_start < last_rebuild_active_start);
      // 同一起点必须配套使用该端的累计时长，不能将两端时长相加。
      if (adopt_other) {
        merged_onset = other.last_rebuild_active_start;
        merged_accum = other.rebuild_active_accum;
      }
      // 分别检查起点和累计值是否需要写回。
      if (merged_onset != last_rebuild_active_start) {
        last_rebuild_active_start = merged_onset;
        modified = true;
      }
      // 即使起点不变，累计值的改变也要向调用方报告。
      if (merged_accum != rebuild_active_accum) {
        rebuild_active_accum = merged_accum;
        modified = true;
      }
    }
    // 调用方可据此判断是否需要持久化合并结果。
    return modified;
  }

  // 序列化跨区间协商所需的持久历史。
  void encode(ceph::buffer::list& bl) const;
  // 读取对端或磁盘历史以供后续合并。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_history_t> generate_test_instances();

  // 将相对于 OSD 启动时刻的截止点换算为可保存的剩余时长。
  ceph::signedspan refresh_prior_readable_until_ub(
    ceph::signedspan now,  ///< now, relative to osd startup_time
    ceph::signedspan ub) { ///< ub, relative to osd startup_time
    // 到达截止点后清零，避免重启时重新等待过期租约。
    if (now >= ub) {
      // prior interval(s) are unreadable; we can zero the upper bound
      prior_readable_until_ub = ceph::signedspan::zero();
      return ceph::signedspan::zero();
    } else {
      // 仍有效时只保存差值，返回值仍使用原时间基准。
      prior_readable_until_ub = ub - now;
      return ub;
    }
  }
  // 在当前启动时间轴上重建先前区间的可读上界。
  ceph::signedspan get_prior_readable_until_ub(ceph::signedspan now) {
    // 零时长保留无等待哨兵，不把当前时间误作截止点。
    if (prior_readable_until_ub == ceph::signedspan::zero()) {
      return ceph::signedspan::zero();
    }
    // 用当前相对时刻加剩余时长恢复截止点。
    return now + prior_readable_until_ub;
  }
};
WRITE_CLASS_ENCODER(pg_history_t)

std::ostream& operator<<(std::ostream& out, const pg_history_t& h);


/**
 * pg_info_t - summary of PG statistics.
 *
 * some notes: 
 *  - last_complete implies we have all objects that existed as of that
 *    stamp, OR a newer object, OR have already applied a later delete.
 *  - if last_complete >= log.tail, then we know pg contents thru log.head.
 *    otherwise, we have no idea what the pg is supposed to contain.
 */
// 每个分片用这份摘要参与对等协商，既描述日志进度也记录对象回填范围。
struct pg_info_t {
  // 归属精确到池、PG 种子和本地片号。
  spg_t pgid;
  // 本地更新进度不能单独证明所有副本已提交，重发应答还要检查复制队列。
  eversion_t last_update;      ///< last object version applied to store.
  // 截至该版本所需的对象更新均已齐备，缺失对象会使它落后于更新进度。
  eversion_t last_complete;    ///< last version pg was complete through.
  // 本地曾启动的最近纪元与全局历史下界分开记录。
  epoch_t last_epoch_started;  ///< last epoch at which this pg started on this osd
  // 保存本地最近启动所属的区间起点。
  epoch_t last_interval_started; ///< first epoch of last_epoch_started interval
  
  // 客户端可见的版本另行推进，内部日志更新未必修改它。
  version_t last_user_version; ///< last user object version applied to store

  // 作为日志覆盖范围的开边界，增量同步需检查请求起点是否落在范围内。
  eversion_t log_tail;         ///< oldest log entry.

  // 用对象排序位置描述回填边界，最大对象哨兵表示扫描已覆盖全范围。
  hobject_t last_backfill;     ///< objects >= this and < last_complete may be missing

  // 记录已清理的快照区间，避免对等端重复安排清理。
  interval_set<snapid_t> purged_snaps;

  // 按片保存部分写未触及该片时可以推进的完整版本范围。
  std::map<shard_id_t,std::pair<eversion_t, eversion_t>>
    partial_writes_last_complete; ///< last_complete for shards not modified by a partial write
  // 记录范围最后更新的映射纪元，帮助判断跨区间信息是否适用。
  epoch_t partial_writes_last_complete_epoch; ///< epoch when pwlc was last updated

  // 保存对象与日志统计，常变字段可通过快速信息覆盖。
  pg_stat_t stats;

  // 协商历史与本分片进度独立合并。
  pg_history_t history;
  // 缓存命中归档状态随 PG 摘要一起保存。
  pg_hit_set_history_t hit_set;

  // 判断整份信息是否一致时也包含回填、部分写和历史字段。
  friend bool operator==(const pg_info_t& l, const pg_info_t& r) {
    return
      l.pgid == r.pgid &&
      l.last_update == r.last_update &&
      l.last_complete == r.last_complete &&
      l.last_epoch_started == r.last_epoch_started &&
      l.last_interval_started == r.last_interval_started &&
      l.last_user_version == r.last_user_version &&
      l.log_tail == r.log_tail &&
      l.last_backfill == r.last_backfill &&
      l.purged_snaps == r.purged_snaps &&
      l.partial_writes_last_complete == r.partial_writes_last_complete &&
      l.partial_writes_last_complete_epoch == r.partial_writes_last_complete_epoch &&
      l.stats == r.stats &&
      l.history == r.history &&
      l.hit_set == r.hit_set;
  }

  // 空摘要默认没有更新，回填位置则从最大哨兵开始。
  pg_info_t()
    : last_epoch_started(0),
      last_interval_started(0),
      last_user_version(0),
      last_backfill(hobject_t::get_max()),
      partial_writes_last_complete_epoch(0)
  { }
  // 已知分片时直接绑定身份，其余进度仍取初始值。
  // cppcheck-suppress noExplicitConstructor
  pg_info_t(spg_t p)
    : pgid(p),
      last_epoch_started(0),
      last_interval_started(0),
      last_user_version(0),
      last_backfill(hobject_t::get_max()),
      partial_writes_last_complete_epoch(0)
  { }
  
  // 按对象顺序更新回填游标，不能传入日志版本代替。
  void set_last_backfill(hobject_t pos) {
    last_backfill = pos;
  }

  // 没有更新序号的 PG 可以已经创建。
  bool is_empty() const { return last_update.version == 0; }
  // 是否存在由创建历史判定，与是否写过对象分开。
  bool dne() const { return history.epoch_created == 0; }

  // 完整进度落后表明仍有更新需要补齐。
  bool has_missing() const { return last_complete != last_update; }
  // 即使两个版本相等，未到最大对象的回填游标仍表示范围不完整。
  bool is_incomplete() const { return !last_backfill.is_max(); }

  // 持久化完整摘要以供重启或对等协商读取。
  void encode(ceph::buffer::list& bl) const;
  // 恢复完整基础信息后才能应用更晚的快速记录。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_info_t)

std::ostream& operator<<(std::ostream& out, const pg_info_t& pgi);

/**
 * pg_fast_info_t - common pg_info_t fields
 *
 * These are the fields of pg_info_t (and children) that are updated for
 * most IO operations.
 *
 * ** WARNING **
 * Because we rely on these fields to be applied to the normal
 * info struct, adding a new field here that is not also new in info
 * means that we must set an incompat OSD feature bit!
 */
// 快速记录仅覆盖常变字段，未包含的历史和回填信息继续取自完整摘要。
struct pg_fast_info_t {
  // 更新版本决定这份记录能否覆盖基础摘要。
  eversion_t last_update;
  // 同时记录完整边界，不能假设每次更新后都已补齐缺失对象。
  eversion_t last_complete;
  // 保存与此次更新对应的用户可见进度。
  version_t last_user_version = 0;
  // 分片完整范围与其更新纪元必须一起恢复。
  std::map<shard_id_t,std::pair<eversion_t,eversion_t>> partial_writes_last_complete;
  epoch_t partial_writes_last_complete_epoch = 0;
  // 只保留普通写入经常改变的统计字段。
  struct { // pg_stat_t stats
    eversion_t version;
    version_t reported_seq = 0;
    // 保存各状态最后一次被观察到的时间，避免恢复时丢失新进度。
    utime_t last_fresh;
    utime_t last_active;
    utime_t last_peered;
    utime_t last_clean;
    utime_t last_unstale;
    utime_t last_undegraded;
    utime_t last_fullsized;
    // 快速格式只存一份日志长度，回填到两处长度字段。
    int64_t log_size = 0;  // (also ondisk_log_size, which has the same value)
    struct { // object_stat_collection_t stats;
      struct { // objct_stat_sum_t sum
	// 容量、对象数和副本数均为快照值，应用时直接覆盖。
	int64_t num_bytes = 0;    // in bytes
	int64_t num_objects = 0;
	int64_t num_object_copies = 0;
	// 读写分别保存次数和 KiB 数，另带缓存脏对象数。
	int64_t num_rd = 0;
	int64_t num_rd_kb = 0;
	int64_t num_wr = 0;
	int64_t num_wr_kb = 0;
	int64_t num_objects_dirty = 0;
      } sum;
    } stats;
  } stats;

  // 从同一份完整摘要提取快速记录，字段需与写回路径对应。
  void populate_from(const pg_info_t& info) {
    last_update = info.last_update;
    last_complete = info.last_complete;
    last_user_version = info.last_user_version;
    // 连同更新纪元复制部分写的分片范围。
    partial_writes_last_complete = info.partial_writes_last_complete;
    partial_writes_last_complete_epoch = info.partial_writes_last_complete_epoch;
    // 统计版本和上报序号取自统计子结构。
    stats.version = info.stats.version;
    stats.reported_seq = info.stats.reported_seq;
    stats.last_fresh = info.stats.last_fresh;
    stats.last_active = info.stats.last_active;
    stats.last_peered = info.stats.last_peered;
    stats.last_clean = info.stats.last_clean;
    stats.last_unstale = info.stats.last_unstale;
    stats.last_undegraded = info.stats.last_undegraded;
    stats.last_fullsized = info.stats.last_fullsized;
    // 此格式不能分别表达两种日志长度。
    stats.log_size = info.stats.log_size;
    // 复制对象总量和读写计数，未选中的统计留在完整记录中。
    stats.stats.sum.num_bytes = info.stats.stats.sum.num_bytes;
    stats.stats.sum.num_objects = info.stats.stats.sum.num_objects;
    stats.stats.sum.num_object_copies = info.stats.stats.sum.num_object_copies;
    stats.stats.sum.num_rd = info.stats.stats.sum.num_rd;
    stats.stats.sum.num_rd_kb = info.stats.stats.sum.num_rd_kb;
    stats.stats.sum.num_wr = info.stats.stats.sum.num_wr;
    stats.stats.sum.num_wr_kb = info.stats.stats.sum.num_wr_kb;
    stats.stats.sum.num_objects_dirty = info.stats.stats.sum.num_objects_dirty;
  }

  // 仅用严格更新的快速记录覆盖已有摘要。
  bool try_apply_to(pg_info_t* info) {
    // 同版或更旧时立即返回，保证基础摘要完全不变。
    if (last_update <= info->last_update)
      return false;
    // 通过版本检查后一次恢复更新、完整和用户版本。
    info->last_update = last_update;
    info->last_complete = last_complete;
    info->last_user_version = last_user_version;
    // 同步更新部分写进度及其纪元。
    info->partial_writes_last_complete = partial_writes_last_complete;
    info->partial_writes_last_complete_epoch = partial_writes_last_complete_epoch;
    // 恢复相应统计序号和最近状态时间。
    info->stats.version = stats.version;
    info->stats.reported_seq = stats.reported_seq;
    info->stats.last_fresh = stats.last_fresh;
    info->stats.last_active = stats.last_active;
    info->stats.last_peered = stats.last_peered;
    info->stats.last_clean = stats.last_clean;
    info->stats.last_unstale = stats.last_unstale;
    info->stats.last_undegraded = stats.last_undegraded;
    info->stats.last_fullsized = stats.last_fullsized;
    // 把唯一保存的长度同时用于活动和磁盘日志。
    info->stats.log_size = stats.log_size;
    info->stats.ondisk_log_size = stats.log_size;
    // 覆盖累计计数而非再次叠加，避免重复计量。
    info->stats.stats.sum.num_bytes = stats.stats.sum.num_bytes;
    info->stats.stats.sum.num_objects = stats.stats.sum.num_objects;
    info->stats.stats.sum.num_object_copies = stats.stats.sum.num_object_copies;
    info->stats.stats.sum.num_rd = stats.stats.sum.num_rd;
    info->stats.stats.sum.num_rd_kb = stats.stats.sum.num_rd_kb;
    info->stats.stats.sum.num_wr = stats.stats.sum.num_wr;
    info->stats.stats.sum.num_wr_kb = stats.stats.sum.num_wr_kb;
    info->stats.stats.sum.num_objects_dirty = stats.stats.sum.num_objects_dirty;
    // 返回成功表示这些字段已合入内存摘要。
    return true;
  }

  // 只写出快速格式所选的字段。
  void encode(ceph::buffer::list& bl) const;
  // 解码本身不会覆盖基础摘要，仍需执行版本检查。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_fast_info_t> generate_test_instances() {
    std::list<pg_fast_info_t> o;
    o.emplace_back();
    o.emplace_back();
    o.back().last_update = eversion_t(1, 2);
    o.back().last_complete = eversion_t(3, 4);
    o.back().last_user_version = version_t(5);
    o.back().stats.version = eversion_t(7, 8);
    o.back().stats.reported_seq = 9;
    o.back().stats.last_fresh = utime_t(10, 0);
    o.back().stats.last_active = utime_t(11, 0);
    o.back().stats.last_peered = utime_t(12, 0);
    o.back().stats.last_clean = utime_t(13, 0);
    o.back().stats.last_unstale = utime_t(14, 0);
    return o;
  }
};
WRITE_CLASS_ENCODER(pg_fast_info_t)


/**
 * PastIntervals -- information needed to determine the PriorSet and
 * the might_have_unfound set
 */
// 历史映射区间用于找出可能持有已确认写入的旧成员，供重新协商时探查。
class PastIntervals {
#ifdef WITH_CRIMSON
  using OSDMapRef = boost::local_shared_ptr<const OSDMap>;
#else
  using OSDMapRef = std::shared_ptr<const OSDMap>;
#endif
public:
  // 在映射稳定的一段连续纪元内记录成员与可能的读写活动。
  struct pg_interval_t {
    // 期望集合和实际服务集合都保留原位置顺序。
    std::vector<int32_t> up, acting;
    // 此处首尾都是区间内的纪元，外层查询边界时使用右开区间。
    epoch_t first, last;
    // 表示当时可能提供过读写，不能由此断言已发生写入。
    bool maybe_went_rw;
    // 当时实际负责服务的主节点。
    int32_t primary;
    // 映射期望的主节点，可能与实际主节点不同。
    int32_t up_primary;

    // 默认区间没有已选主节点或已知可写历史。
    pg_interval_t()
      : first(0), last(0),
	maybe_went_rw(false),
	primary(-1),
	up_primary(-1)
      {}

    // 保存一次区间切换前的成员、起止纪元和可写性判断。
    pg_interval_t(
      std::vector<int32_t> &&up,
      std::vector<int32_t> &&acting,
      epoch_t first,
      epoch_t last,
      bool maybe_went_rw,
      int32_t primary,
      int32_t up_primary)
      : up(up), acting(acting), first(first), last(last),
	maybe_went_rw(maybe_went_rw), primary(primary), up_primary(up_primary)
      {}

    // 将单个历史区间写入缓冲区。
    void encode(ceph::buffer::list& bl) const;
    // 恢复成员位置及该区间是否可能读写。
    void decode(ceph::buffer::list::const_iterator& bl);
    void dump(ceph::Formatter *f) const;
    std::string fmt_print() const;
    static std::list<pg_interval_t> generate_test_instances();
  };

  // 默认采用紧凑表示，避免长期保存每轮映射的完整向量。
  PastIntervals();
  // 移动时转交底层表示的独占所有权。
  PastIntervals(PastIntervals &&rhs) = default;
  PastIntervals &operator=(PastIntervals &&rhs) = default;

  // 复制时克隆底层表示，两份历史可分别推进。
  PastIntervals(const PastIntervals &rhs);
  PastIntervals &operator=(const PastIntervals &rhs);

  // 通过统一接口隐藏历史压缩方式，精简表示不一定能还原全部区间。
  class interval_rep {
  public:
    // 返回表示所保留的状态规模。
    virtual size_t size() const = 0;
    // 判断是否还保存可用的历史范围。
    virtual bool empty() const = 0;
    // 清除历史区间及成员摘要。
    virtual void clear() = 0;
    // 返回覆盖纪元的左闭右开范围。
    virtual std::pair<epoch_t, epoch_t> get_bounds() const = 0;
    // 汇集历史参与者，纠删码池还需区分位置。
    virtual std::set<pg_shard_t> get_all_participants(
      bool ec_pool) const = 0;
    // 追加区间时按池类型解释成员向量。
    virtual void add_interval(bool ec_pool, const pg_interval_t &interval) = 0;
    // 为值复制提供独立的历史副本。
    virtual std::unique_ptr<interval_rep> clone() const = 0;
    virtual std::ostream &print(std::ostream &out) const = 0;
    // 写出当前表示掌握的历史状态。
    virtual void encode(ceph::buffer::list &bl) const = 0;
    // 按对应表示恢复可用于协商的信息。
    virtual void decode(ceph::buffer::list::const_iterator &bl) = 0;
    virtual void dump(ceph::Formatter *f) const = 0;
    virtual std::string print() const = 0;
    // 逆序枚举可能可写且结束纪元不早于启动边界的区间。
    virtual void iterate_mayberw_back_to(
      epoch_t les,
      std::function<void(epoch_t, const std::set<pg_shard_t> &)> &&f) const = 0;

    // 默认不承诺可还原完整区间。
    virtual bool has_full_intervals() const { return false; }
    // 只有支持完整历史的实现才能逐段返回原始记录。
    virtual void iterate_all_intervals(
      std::function<void(const pg_interval_t &)> &&f) const {
      ceph_assert(!has_full_intervals());
      // 不支持时立即中止，避免误把压缩摘要当作完整历史。
      ceph_abort_msg("not valid for this implementation");
    }
    // 需要覆盖更早的干净纪元时向前调整起点。
    virtual void adjust_start_backwards(epoch_t last_epoch_clean) = 0;

    virtual ~interval_rep() {}
  };
  friend class pi_compact_rep;
private:

  // 外层独占具体表示，交换历史时只需交换所有权。
  std::unique_ptr<interval_rep> past_intervals;

  // 接管调用方提供的具体表示。
  explicit PastIntervals(interval_rep *rep) : past_intervals(rep) {}

public:
  // 追加前要求已有有效表示，再由它按池类型压缩成员信息。
  void add_interval(bool ec_pool, const pg_interval_t &interval) {
    ceph_assert(past_intervals);
    return past_intervals->add_interval(ec_pool, interval);
  }

  // 编码时标明内部表示以便对端选择解码方式。
  void encode(ceph::buffer::list &bl) const;
  // 根据输入重建相应的区间历史。
  void decode(ceph::buffer::list::const_iterator &bl);

  void dump(ceph::Formatter *f) const {
    ceph_assert(past_intervals);
    past_intervals->dump(f);
  }

  std::string fmt_print() const;

  static std::list<PastIntervals> generate_test_instances();

  /**
   * Determines whether there is an interval change
   */
  // 比较新旧成员、池规模、分裂合并和恢复策略等条件，判断此 PG 是否进入新区间。
  static bool is_new_interval(
    int old_acting_primary,
    int new_acting_primary,
    const std::vector<int> &old_acting,
    const std::vector<int> &new_acting,
    int old_up_primary,
    int new_up_primary,
    const std::vector<int> &old_up,
    const std::vector<int> &new_up,
    int old_size,
    int new_size,
    int old_min_size,
    int new_min_size,
    unsigned old_pg_num,
    unsigned new_pg_num,
    unsigned old_pg_num_pending,
    unsigned new_pg_num_pending,
    bool old_sort_bitwise,
    bool new_sort_bitwise,
    bool old_recovery_deletes,
    bool new_recovery_deletes,
    uint32_t old_crush_count,
    uint32_t new_crush_count,
    uint32_t old_crush_target,
    uint32_t new_crush_target,
    uint32_t old_crush_barrier,
    uint32_t new_crush_barrier,
    int32_t old_crush_member,
    int32_t new_crush_member,
    bool old_allow_ec_optimizations,
    bool new_allow_ec_optimizations,
    const std::set<pg_t>& old_migrating_pgs,
    const std::set<pg_t>& new_migrating_pgs,
    pg_t pgid
    );

  /**
   * Determines whether there is an interval change
   */
  // 已有两版映射时从映射提取池约束，再结合实际成员判断区间变化。
  static bool is_new_interval(
    int old_acting_primary,                     ///< [in] primary as of lastmap
    int new_acting_primary,                     ///< [in] primary as of lastmap
    const std::vector<int> &old_acting,              ///< [in] acting as of lastmap
    const std::vector<int> &new_acting,              ///< [in] acting as of osdmap
    int old_up_primary,                         ///< [in] up primary of lastmap
    int new_up_primary,                         ///< [in] up primary of osdmap
    const std::vector<int> &old_up,                  ///< [in] up as of lastmap
    const std::vector<int> &new_up,                  ///< [in] up as of osdmap
    const OSDMap *osdmap,  ///< [in] current map
    const OSDMap *lastmap, ///< [in] last map
    pg_t pgid                                   ///< [in] pgid for pg
    );

  /**
   * Integrates a new map into *past_intervals, returns true
   * if an interval was closed out.
   */
  // 若发生切换则评估旧区间能否曾经激活，并将必要历史交给调用方。
  static bool check_new_interval(
    int old_acting_primary,                     ///< [in] primary as of lastmap
    int new_acting_primary,                     ///< [in] primary as of osdmap
    const std::vector<int> &old_acting,              ///< [in] acting as of lastmap
    const std::vector<int> &new_acting,              ///< [in] acting as of osdmap
    int old_up_primary,                         ///< [in] up primary of lastmap
    int new_up_primary,                         ///< [in] up primary of osdmap
    const std::vector<int> &old_up,                  ///< [in] up as of lastmap
    const std::vector<int> &new_up,                  ///< [in] up as of osdmap
    epoch_t same_interval_since,                ///< [in] as of osdmap
    epoch_t last_epoch_clean,                   ///< [in] current
    const OSDMap *osdmap,      ///< [in] current map
    const OSDMap *lastmap,     ///< [in] last map
    pg_t pgid,                                  ///< [in] pgid for pg
    const IsPGRecoverablePredicate &could_have_gone_active, ///< [in] predicate whether the pg can be active
    PastIntervals *past_intervals,              ///< [out] intervals
    std::ostream *out = 0                            ///< [out] debug ostream
    );
  // 共享引用保证比较期间两版映射存活。
  static bool check_new_interval(
    int old_acting_primary,                     ///< [in] primary as of lastmap
    int new_acting_primary,                     ///< [in] primary as of osdmap
    const std::vector<int> &old_acting,              ///< [in] acting as of lastmap
    const std::vector<int> &new_acting,              ///< [in] acting as of osdmap
    int old_up_primary,                         ///< [in] up primary of lastmap
    int new_up_primary,                         ///< [in] up primary of osdmap
    const std::vector<int> &old_up,                  ///< [in] up as of lastmap
    const std::vector<int> &new_up,                  ///< [in] up as of osdmap
    epoch_t same_interval_since,                ///< [in] as of osdmap
    epoch_t last_epoch_clean,                   ///< [in] current
    OSDMapRef osdmap,      ///< [in] current map
    OSDMapRef lastmap,     ///< [in] last map
    pg_t pgid,                                  ///< [in] pgid for pg
    const IsPGRecoverablePredicate &could_have_gone_active, ///< [in] predicate whether the pg can be active
    PastIntervals *past_intervals,              ///< [out] intervals
    std::ostream *out = 0                            ///< [out] debug ostream
    ) {
    // 借用映射指针调用同一套判断，保持新旧参数的对应关系。
    return check_new_interval(
      old_acting_primary, new_acting_primary,
      old_acting, new_acting,
      old_up_primary, new_up_primary,
      old_up, new_up,
      same_interval_since, last_epoch_clean,
      osdmap.get(), lastmap.get(),
      pgid,
      could_have_gone_active,
      past_intervals,
      out);
  }

  friend std::ostream& operator<<(std::ostream& out, const PastIntervals &i);

  // 将历史起点和实际成员集合逐段交给调用方检查。
  template <typename F>
  void iterate_mayberw_back_to(
    epoch_t les,
    F &&f) const {
    ceph_assert(past_intervals);
    // 由具体表示控制逆序遍历与截止条件。
    past_intervals->iterate_mayberw_back_to(les, std::forward<F>(f));
  }
  // 丢弃已不再需要追溯的历史，保留可复用的表示对象。
  void clear() {
    ceph_assert(past_intervals);
    past_intervals->clear();
  }

  /**
   * Should return a value which gives an indication of the amount
   * of state contained
   */
  // 读取压缩后的状态规模，不能直接当作经历过的映射数。
  size_t size() const {
    ceph_assert(past_intervals);
    return past_intervals->size();
  }

  // 通过底层表示判断历史是否为空。
  bool empty() const {
    ceph_assert(past_intervals);
    return past_intervals->empty();
  }

  // 交换所有权，避免逐个复制区间和成员。
  void swap(PastIntervals &other) {
    using std::swap;
    swap(other.past_intervals, past_intervals);
  }

  /**
   * Return all shards which have been in the acting set back to the
   * latest epoch to which we have trimmed except for pg_whoami
   */
  // 为找不到来源的对象收集潜在持有者。
  std::set<pg_shard_t> get_might_have_unfound(
    pg_shard_t pg_whoami,
    bool ec_pool) const {
    ceph_assert(past_intervals);
    // 先取历史成员并集，保留纠删码位置。
    auto ret = past_intervals->get_all_participants(ec_pool);
    // 排除本分片，剩余成员才是需要向外查询的候选者。
    ret.erase(pg_whoami);
    return ret;
  }

  /**
   * Return all shards which we might want to talk to for peering
   */
  // 构造协商探查范围时返回所有历史参与者。
  std::set<pg_shard_t> get_all_probe(
    bool ec_pool) const {
    ceph_assert(past_intervals);
    return past_intervals->get_all_participants(ec_pool);
  }

  /* Return the set of epochs [start, end) represented by the
   * past_interval set.
   */
  // 获取历史覆盖的起点和首个未覆盖纪元。
  std::pair<epoch_t, epoch_t> get_bounds() const {
    ceph_assert(past_intervals);
    return past_intervals->get_bounds();
  }

  // 将更早的干净边界传给具体表示调整覆盖范围。
  void adjust_start_backwards(epoch_t last_epoch_clean) {
    ceph_assert(past_intervals);
    past_intervals->adjust_start_backwards(last_epoch_clean);
  }

  // 区分当前在线、暂时离线、已不存在以及已宣告丢失的节点。
  enum osd_state_t {
    UP,
    DOWN,
    DNE,
    LOST
  };
  // 探查集合与阻塞原因分开保存，便于新映射到来时判断是否重启协商。
  struct PriorSet {
    // 纠删码模式下成员位置决定分片身份。
    bool ec_pool = false;
    // 保存可探查的分片，包括当前成员和仍在线的历史成员。
    std::set<pg_shard_t> probe; ///< current+prior OSDs we need to probe.
    // 以节点为粒度记录当前不可探查的历史参与者。
    std::set<int> down;  ///< down osds that would normally be in @a probe and might be interesting.
    // 对阻塞节点保存当时观察到的丢失纪元，用于检测后续声明变化。
    std::map<int, epoch_t> blocked_by;  ///< current lost_at values for any OSDs in cur set for which (re)marking them lost would affect cur set

    // 某个可能可写的区间仍需等待离线节点时置位。
    bool pg_down = false;   ///< some down osds are included in @a cur; the DOWN pg state bit should be set.
    // 借用后端的可恢复性判定器，决定某组分片是否足够。
    const IsPGRecoverablePredicate* pcontdec = nullptr;

    // 默认构造尚未收集候选者，移动可转交已建立的集合。
    PriorSet() = default;
    PriorSet(PriorSet &&) = default;
    PriorSet &operator=(PriorSet &&) = default;

    // 禁止复制，避免隐式复制整组探查状态。
    PriorSet &operator=(const PriorSet &) = delete;
    PriorSet(const PriorSet &) = delete;

    // 判等比较协商结果，不要求判定器指针相同。
    bool operator==(const PriorSet &rhs) const {
      return (ec_pool == rhs.ec_pool) &&
	(probe == rhs.probe) &&
	(down == rhs.down) &&
	(blocked_by == rhs.blocked_by) &&
	(pg_down == rhs.pg_down);
    }

    // 检查节点状态或丢失声明的变化是否使已有结论失效。
    bool affected_by_map(
      const OSDMap &osdmap,
      const DoutPrefixProvider *dpp) const;

    std::string fmt_print() const;

    // For verifying tests
    PriorSet(
      bool ec_pool,
      std::set<pg_shard_t> probe,
      std::set<int> down,
      std::map<int, epoch_t> blocked_by,
      bool pg_down,
      const IsPGRecoverablePredicate *pcontdec)
      : ec_pool(ec_pool), probe(probe), down(down), blocked_by(blocked_by),
	pg_down(pg_down), pcontdec(pcontdec) {}

  private:
    // 由历史、当前成员及节点状态查询函数共同构造探查集合。
    template <typename F>
    PriorSet(
      const PastIntervals &past_intervals,
      bool ec_pool,
      epoch_t last_epoch_started,
      const IsPGRecoverablePredicate *c,
      F f,
      const std::vector<int> &up,
      const std::vector<int> &acting,
      const DoutPrefixProvider *dpp);

    friend class PastIntervals;
  };

  // 将当前历史作为构造输入，其余协商参数原样转交。
  template <typename... Args>
  PriorSet get_prior_set(Args&&... args) const {
    return PriorSet(*this, std::forward<Args>(args)...);
  }
};
WRITE_CLASS_ENCODER(PastIntervals)
WRITE_CLASS_ENCODER(PastIntervals::pg_interval_t)

std::ostream& operator<<(std::ostream& out, const PastIntervals::pg_interval_t& i);
std::ostream& operator<<(std::ostream& out, const PastIntervals &i);
std::ostream& operator<<(std::ostream& out, const PastIntervals::PriorSet &i);

// 先收集探查对象，再逐区间判断是否有无法排除的离线写入来源。
template <typename F>
PastIntervals::PriorSet::PriorSet(
  const PastIntervals &past_intervals,
  bool ec_pool,
  epoch_t last_epoch_started,
  const IsPGRecoverablePredicate *c,
  F f,
  const std::vector<int> &up,
  const std::vector<int> &acting,
  const DoutPrefixProvider *dpp)
  : ec_pool(ec_pool), pg_down(false), pcontdec(c)
{
  /*
   * We have to be careful to gracefully deal with situations like
   * so. Say we have a power outage or something that takes out both
   * OSDs, but the monitor doesn't mark them down in the same epoch.
   * The history may look like
   *
   *  1: A B
   *  2:   B
   *  3:       let's say B dies for good, too (say, from the power spike)
   *  4: A
   *
   * which makes it look like B may have applied updates to the PG
   * that we need in order to proceed.  This sucks...
   *
   * To minimize the risk of this happening, we CANNOT go active if
   * _any_ OSDs in the prior set are down until we send an MOSDAlive
   * to the monitor such that the OSDMap sets osd_up_thru to an epoch.
   * Then, we have something like
   *
   *  1: A B
   *  2:   B   up_thru[B]=0
   *  3:
   *  4: A
   *
   * -> we can ignore B, bc it couldn't have gone active (alive_thru
   *    still 0).
   *
   * or,
   *
   *  1: A B
   *  2:   B   up_thru[B]=0
   *  3:   B   up_thru[B]=2
   *  4:
   *  5: A
   *
   * -> we must wait for B, bc it was alive through 2, and could have
   *    written to the pg.
   *
   * If B is really dead, then an administrator will need to manually
   * intervene by marking the OSD as "lost."
   */

  // Include current acting and up nodes... not because they may
  // contain old data (this interval hasn't gone active, obviously),
  // but because we want their pg_info to inform choose_acting(), and
  // so that we know what they do/do not have explicitly before
  // sending them any new info/logs/whatever.
  // 实际服务集合中的每个有效位置都需要探查。
  for (unsigned i = 0; i < acting.size(); i++) {
    // 跳过空槽，纠删码片号仍采用原下标，不能因空槽前移。
    if (acting[i] != pg_pool_t::pg_CRUSH_ITEM_NONE)
      probe.insert(pg_shard_t(acting[i], ec_pool ? shard_id_t(i) : shard_id_t::NO_SHARD));
  }
  // It may be possible to exclude the up nodes, but let's keep them in
  // there for now.
  // 再纳入期望集合，集合判等会合并重复分片。
  for (unsigned i = 0; i < up.size(); i++) {
    // 同样排除没有实际节点的映射位置。
    if (up[i] != pg_pool_t::pg_CRUSH_ITEM_NONE)
      probe.insert(pg_shard_t(up[i], ec_pool ? shard_id_t(i) : shard_id_t::NO_SHARD));
  }

  // 旧区间成员可能已离开当前集合，仍需独立检查。
  std::set<pg_shard_t> all_probe = past_intervals.get_all_probe(ec_pool);
  ldpp_dout(dpp, 10) << "build_prior all_probe " << all_probe << dendl;
  // 逐一按当前状态分类，第一轮不需要区间特定的丢失纪元。
  for (auto &&i: all_probe) {
    switch (f(0, i.osd, nullptr)) {
    // 在线历史分片可直接加入探查集合。
    case UP: {
      probe.insert(i);
      break;
    }
    // 不存在、已宣告丢失和离线的成员先统一登记为不可探查。
    case DNE:
    case LOST:
    case DOWN: {
      down.insert(i.osd);
      break;
    }
    }
  }

  // 从最近可能可写的区间向前回溯，止于最后启动边界。
  past_intervals.iterate_mayberw_back_to(
    last_epoch_started,
    [&](epoch_t start, const std::set<pg_shard_t> &acting) {
      ldpp_dout(dpp, 10) << "build_prior maybe_rw interval:" << start
			 << ", acting: " << acting << dendl;

      // look at candidate osds during this interval.  each falls into
      // one of three categories: up, down (but potentially
      // interesting), or lost (down, but we won't wait for it).
      // 每个区间独立计算可用性，不能拼接不同区间的成员凑足恢复条件。
      std::set<pg_shard_t> up_now;
      // 暂存本区间可能导致阻塞的节点及其丢失纪元。
      std::map<int, epoch_t> candidate_blocked_by;
      // any candidates down now (that might have useful data)
      bool any_down_now = false;

      // consider ACTING osds
      // 按该区间起点重新解释每个成员的丢失声明。
      for (auto &&so: acting) {
	epoch_t lost_at = 0;
	switch (f(start, so.osd, &lost_at)) {
	// 在线成员计入本区间的可恢复性判断。
	case UP: {
	  // include past acting osds if they are up.
	  up_now.insert(so);
	  break;
	}
	// 已不存在的节点既不提供可用片也不列为等待对象。
	case DNE: {
	  ldpp_dout(dpp, 10) << "build_prior  prior osd." << so.osd
			     << " no longer exists" << dendl;
	  break;
	}
	// 已宣告丢失的成员在本次阻塞判断中计入集合，但不会因此变成可读来源。
	case LOST: {
	  ldpp_dout(dpp, 10) << "build_prior  prior osd." << so.osd
			     << " is down, but lost_at " << lost_at << dendl;
	  up_now.insert(so);
	  break;
	}
	// 尚未宣告丢失的离线节点可能持有更新，先记作阻塞候选。
	case DOWN: {
	  ldpp_dout(dpp, 10) << "build_prior  prior osd." << so.osd
			     << " is down" << dendl;
	  candidate_blocked_by[so.osd] = lost_at;
	  any_down_now = true;
	  break;
	}
	}
      }

      // if not enough osds survived this interval, and we may have gone rw,
      // then we need to wait for one of those osds to recover to
      // ensure that we haven't lost any information.
      // 只有本区间不满足后端恢复条件且还有离线成员可等时，才判定阻塞。
      if (!(*pcontdec)(up_now) && any_down_now) {
	// fixme: how do we identify a "clean" shutdown anyway?
	ldpp_dout(dpp, 10) << "build_prior  possibly went active+rw,"
			   << " insufficient up; including down osds" << dendl;
	// 已发现离线成员就必须有对应的候选记录。
	ceph_assert(!candidate_blocked_by.empty());
	// 任一区间无法排除风险都足以让 PG 处于不可用状态。
	pg_down = true;
	// 汇总各阻塞区间的候选节点，供后续映射变化检查。
	blocked_by.insert(
	  candidate_blocked_by.begin(),
	  candidate_blocked_by.end());
      }
    });

  ldpp_dout(dpp, 10) << "build_prior final: probe " << probe
	   << " down " << down
	   << " blocked_by " << blocked_by
	   << (pg_down ? " pg_down":"")
	   << dendl;
}

// 分片向对端通知自身摘要时附上查询和发送两个纪元。
struct pg_notify_t {
  // 对应触发这次通知的查询纪元。
  epoch_t query_epoch;
  // 实际发出通知时的映射纪元可晚于查询。
  epoch_t epoch_sent;
  // 携带源分片的版本及完整性状态。
  pg_info_t info;
  // 目标分片决定由哪个本地 PG 接收。
  shard_id_t to;
  // 来源片号必须与摘要中的归属一致。
  shard_id_t from;
  // 历史区间供对端追查旧写入。
  PastIntervals past_intervals;
  // 未声明额外能力时使用空特性集合。
  pg_feature_vec_t pg_features = PG_FEATURE_NONE;
  // 空通知不指定任一端的片号。
  pg_notify_t() :
    query_epoch(0), epoch_sent(0), to(shard_id_t::NO_SHARD),
    from(shard_id_t::NO_SHARD) {}
  // 构造时保存独立的摘要和历史，供稍后发送。
  pg_notify_t(
    shard_id_t to,
    shard_id_t from,
    epoch_t query_epoch,
    epoch_t epoch_sent,
    const pg_info_t &info,
    const PastIntervals& pi,
    pg_feature_vec_t pg_features)
    : query_epoch(query_epoch),
      epoch_sent(epoch_sent),
      info(info), to(to), from(from),
      past_intervals(pi), pg_features(pg_features) {
    // 防止把一个分片的进度归到另一个分片。
    ceph_assert(from == info.pgid.shard);
  }
  // 序列化对等通知及所带历史。
  void encode(ceph::buffer::list &bl) const;
  // 从消息中恢复双端身份与源端状态。
  void decode(ceph::buffer::list::const_iterator &p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_notify_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_notify_t)
std::ostream &operator<<(std::ostream &lhs, const pg_notify_t &notify);


/** 
 * pg_query_t - used to ask a peer for information about a pg.
 *
 * note: if version=0, type=LOG, then we just provide our full log.
 */
// 对等查询按需要索取摘要、增量日志、缺失集合或完整日志。
struct pg_query_t {
  // 类型值用于协议分派，旧编号中的空缺需保留。
  enum {
    INFO = 0,
    LOG = 1,
    MISSING = 4,
    FULLLOG = 5,
  };
  std::string_view get_type_name() const {
    switch (type) {
    case INFO: return "info";
    case LOG: return "log";
    case MISSING: return "missing";
    case FULLLOG: return "fulllog";
    default: return "???";
    }
  }

  // 类型决定是否解释下方起始版本。
  __s32 type;
  // 增量日志请求以此为已有进度边界。
  eversion_t since;
  // 请求端携带已知历史，帮助对端识别映射区间。
  pg_history_t history;
  // 标明查询所依据的发送纪元。
  epoch_t epoch_sent;
  // 请求投递到指定的远端片号。
  shard_id_t to;
  // 回复需要回到发起查询的片号。
  shard_id_t from;

  // 默认类型无效，等待解码或完整构造。
  pg_query_t() : type(-1), epoch_sent(0), to(shard_id_t::NO_SHARD),
		 from(shard_id_t::NO_SHARD) {}
  // 无起始版本的构造用于摘要、缺失集合和全日志查询。
  pg_query_t(
    int t,
    shard_id_t to,
    shard_id_t from,
    const pg_history_t& h,
    epoch_t epoch_sent)
    : type(t),
      history(h),
      epoch_sent(epoch_sent),
      to(to), from(from) {
    // 增量查询必须使用提供版本的重载。
    ceph_assert(t != LOG);
  }
  // 显式起始版本只用于请求增量日志。
  pg_query_t(
    int t,
    shard_id_t to,
    shard_id_t from,
    eversion_t s,
    const pg_history_t& h,
    epoch_t epoch_sent)
    : type(t), since(s), history(h),
      epoch_sent(epoch_sent), to(to), from(from) {
    // 避免把带版本的查询错误地解释为全量请求。
    ceph_assert(t == LOG);
  }
  
  // 按对端能力编码查询和历史。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 解码后根据类型解释请求范围。
  void decode(ceph::buffer::list::const_iterator &bl);

  void dump(ceph::Formatter *f) const;
  static std::list<pg_query_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(pg_query_t)

std::ostream& operator<<(std::ostream& out, const pg_query_t& q);

/**
 * pg_lease_t - readable lease metadata, from primary -> non-primary
 *
 * This metadata serves to increase either or both of the lease expiration
 * and upper bound on the non-primary.
 */
// 主端下发读租约以限制非主分片服务读取的时间范围。
struct pg_lease_t {
  /// pg readable_until value; replicas must not be readable beyond this
  // 副本不得越过该期限继续提供读取。
  ceph::signedspan readable_until = ceph::signedspan::zero();

  /// upper bound on any acting osd's readable_until
  // 覆盖所有服务成员可读期限的上界，供区间切换时限制新读写。
  ceph::signedspan readable_until_ub = ceph::signedspan::zero();

  /// duration of the lease (in case clock deltas aren't available)
  // 缺少时钟差估计时可使用相对租期。
  ceph::signedspan interval = ceph::signedspan::zero();

  // 默认各时限为零，尚未提供有效续期信息。
  pg_lease_t() {}
  // 同时传递可读截止点、全体上界及相对时长。
  pg_lease_t(ceph::signedspan ru, ceph::signedspan ruub,
	     ceph::signedspan i)
    : readable_until(ru),
      readable_until_ub(ruub),
      interval(i) {}

  // 把租约时间信息发往非主成员。
  void encode(ceph::buffer::list &bl) const;
  // 接收端恢复期限后仍需结合本地时钟解释。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_lease_t> generate_test_instances();

  friend std::ostream& operator<<(std::ostream& out, const pg_lease_t& l);
};
WRITE_CLASS_ENCODER(pg_lease_t)

/**
 * pg_lease_ack_t - lease ack, from non-primary -> primary
 *
 * This metadata acknowledges to the primary what a non-primary's noted
 * upper bound is.
 */
// 副本向主端确认已记录的读租约上界，与写入提交确认无关。
struct pg_lease_ack_t {
  /// highest upper bound non-primary has recorded (primary's clock)
  // 按主端时间基准表示副本已知的最高上界。
  ceph::signedspan readable_until_ub = ceph::signedspan::zero();

  // 空确认将上界初始化为零。
  pg_lease_ack_t() {}
  // 用已记录的上界构造回执。
  pg_lease_ack_t(ceph::signedspan ub)
    : readable_until_ub(ub) {}

  // 编码副本所确认的期限。
  void encode(ceph::buffer::list &bl) const;
  // 主端读取回执以跟踪对端已知上界。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_lease_ack_t> generate_test_instances();

  friend std::ostream& operator<<(std::ostream& out, const pg_lease_ack_t& l);
};
WRITE_CLASS_ENCODER(pg_lease_ack_t)



class PGBackend;
// 日志项用修改描述保存本地撤销所需的旧状态，消费时按记录类型分派。
class ObjectModDesc {
  // 为假时本地信息不足以还原这次修改。
  bool can_local_rollback;
  // 已记录足够还原初态的信息时，后续普通修改无需继续追加旧值。
  bool rollback_info_completed;

  // version required to decode, reflected in encode/decode version
  // 记录读取这些修改所需的最高格式版本。
  __u8 max_required_version = 1;
public:
  // 不同后端可按需实现各类撤销动作，默认空实现不改变存储。
  class Visitor {
  public:
    // 追加操作保留原末尾字节位置，回滚时可截断新增部分。
    virtual void append(uint64_t old_offset) {}
    // 旧属性值为空可选项时表示此前没有该属性。
    virtual void setattrs(std::map<std::string, std::optional<ceph::buffer::list>> &attrs) {}
    // 纠删码的 OMAP 记录携带清空要求、可选头及有序键更新。
    virtual void ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
      std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates) {}
    // 删除操作用版本号定位暂存的旧对象。
    virtual void rmobject(version_t old_version) {}
    /**
     * Used to support the unfound_lost_delete log event: if the stashed
     * version exists, we unstash it, otherwise, we do nothing.  This way
     * each replica rolls back to whatever state it had prior to the attempt
     * at mark unfound lost delete
     */
    // 允许旧对象未被暂存的删除可单独覆写，默认沿用普通删除处理。
    virtual void try_rmobject(version_t old_version) {
      rmobject(old_version);
    }
    // 创建前对象不存在，撤销时无需恢复旧数据。
    virtual void create() {}
    // 用此前的快照集合恢复归属关系。
    virtual void update_snaps(const std::set<snapid_t> &old_snaps) {}
    // 按暂存代号、字节范围、对象大小和涉及的片恢复覆盖写。
    virtual void rollback_extents(
      const version_t gen,
      const std::vector<std::pair<uint64_t, uint64_t>> &extents,
      const uint64_t object_size,
      const std::vector<shard_id_set> &shards) {}
    virtual ~Visitor() {}
  };
  // 顺序解析修改缓冲区，将各条记录交给调用方提供的访问者。
  void visit(Visitor *visitor) const;
  // 缓冲区保存编码后的撤销记录，允许在常量接口中整理底层存储。
  mutable ceph::buffer::list bl;
  // 操作编号写入日志，解析时据此选择参数布局。
  enum ModID {
    APPEND = 1,
    SETATTRS = 2,
    DELETE = 3,
    CREATE = 4,
    UPDATE_SNAPS = 5,
    TRY_DELETE = 6,
    ROLLBACK_EXTENTS = 7,
    EC_OMAP = 8
  };
  // 初始允许本地回滚，但还没有足以结束记录的操作。
  ObjectModDesc() : can_local_rollback(true), rollback_info_completed(false) {
    // 将回滚数据占用计入 PG 日志内存池。
    bl.reassign_to_mempool(mempool::mempool_osd_pglog);
  }
  // 接管对方缓冲区及两个回滚状态位，此处未交换格式版本。
  void claim(ObjectModDesc &other) {
    bl = std::move(other.bl);
    can_local_rollback = other.can_local_rollback;
    rollback_info_completed = other.rollback_info_completed;
  }
  // 将另一段撤销信息拼入当前描述，来源缓冲区可被取走。
  void claim_append(ObjectModDesc &other) {
    // 本地已不可回滚或初态已有完整记录时不再追加。
    if (!can_local_rollback || rollback_info_completed) {
      return;
    }
    // 后段无法回滚时不能只保留前段而声称可以撤销整次修改。
    if (!other.can_local_rollback) {
      // 清除已积累的局部记录并取消回滚资格。
      mark_unrollbackable();
      return;
    }
    // 合并缓冲区后继承后段是否已完整记录初态的标记。
    bl.claim_append(other.bl);
    rollback_info_completed = other.rollback_info_completed;
  }
  // 交换两份描述时连同状态位与所需格式版本一起交换。
  void swap(ObjectModDesc &other) {
    bl.swap(other.bl);

    using std::swap;
    swap(other.can_local_rollback, can_local_rollback);
    swap(other.rollback_info_completed, rollback_info_completed);
    swap(other.max_required_version, max_required_version);
  }
  // 给下一条撤销记录写入操作类型。
  void append_id(ModID id);
  // 保存追加前的对象字节数。
  void append(uint64_t old_size);
  // 记录被修改属性的旧值以及原本不存在的键。
  void setattrs(std::map<std::string, std::optional<ceph::buffer::list>> &old_attrs);
  // 保存纠删码 OMAP 的清空标记、头和键级更新。
  void ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates);
  // 记录删除所用的暂存版本，返回是否实际写入了撤销记录。
  bool rmobject(version_t deletion_version);
  // 为可能没有旧副本的删除记录可选恢复动作。
  bool try_rmobject(version_t deletion_version);
  // 创建记录足以描述对象原来不存在的状态。
  void create();
  // 保存修改前的快照编号集合。
  void update_snaps(const std::set<snapid_t> &old_snaps);
  // 记录按分片恢复指定字节区间所需的旧代及对象大小。
  void rollback_extents(
   const version_t gen,
   const std::vector<std::pair<uint64_t, uint64_t>> &extents,
   const uint64_t object_size,
   const std::vector<shard_id_set> &shards);

  // Version for legacy EC (can be deleted when EC*L.cc is deleted.
  // 仅提供代号和范围时使用简化的区间记录接口。
  void rollback_extents(
   const version_t gen,
   const std::vector<std::pair<uint64_t, uint64_t>> &extents);

  // cannot be rolled back
  // 一旦无法本地撤销就丢弃不完整的旧状态。
  void mark_unrollbackable() {
    can_local_rollback = false;
    bl.clear();
  }
  // 查询本地是否保有回滚资格，不能仅检查缓冲区长度。
  bool can_rollback() const {
    return can_local_rollback;
  }
  // 不可回滚也会清空缓冲区，因此只有仍可回滚且无记录才算空修改。
  bool empty() const {
    return can_local_rollback && (bl.length() == 0);
  }

  // 所需格式达到版本 2 时要求支持 Kraken 对应能力。
  bool requires_kraken() const {
    return max_required_version >= 2;
  }

  /**
   * Create fresh copy of bl bytes to avoid keeping large buffers around
   * in the case that bl contains ptrs which point into a much larger
   * message buffer
   */
  // 整理非空缓冲区，避免长期引用多余的底层存储。
  void trim_bl() const {
    // 无记录时无需重新分配缓冲区。
    if (bl.length() > 0) {
      bl.rebuild();
    }
  }
  // 编码回滚状态及具体修改序列。
  void encode(ceph::buffer::list &bl) const;
  // 恢复描述后可按修改编号逐条访问。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<ObjectModDesc> generate_test_instances();
};
WRITE_CLASS_ENCODER(ObjectModDesc)

// 记录从旧对象到目标版本之间仍可复用的数据区间，供恢复时缩小传输范围。
class ObjectCleanRegions {
private:
  // 标记无法依赖原对象存在的情形。
  bool new_object;
  // OMAP 的可复用性独立于数据字节范围。
  bool clean_omap;
  // 以字节偏移和长度保存确定未修改的区间。
  interval_set<uint64_t> clean_offsets;
  // 实例共享原子区间数上限，限制零碎写入造成的记录膨胀。
  inline static std::atomic<uint32_t> max_num_intervals{10};

  /**
   * trim the number of intervals if clean_offsets.num_intervals()
   * exceeds the given upbound max_num_intervals
   * etc. max_num_intervals=2, clean_offsets:{[5~10], [20~5]}
   * then new interval [30~10] will evict out the shortest one [20~5]
   * finally, clean_offsets becomes {[5~10], [30~10]}
   */
  // 超限时舍弃短的干净区间，代价是恢复时可能多传数据。
  void trim();
  friend std::ostream& operator<<(std::ostream& out, const ObjectCleanRegions& ocr);
public:
  // 初始假定旧对象和 OMAP 均可复用，后续逐次扣除改写范围。
  ObjectCleanRegions() : new_object(false), clean_omap(true) {
    // 用最大长度覆盖从零开始的候选字节范围。
    clean_offsets.insert(0, (uint64_t)-1);
  }
  // 只信任给定范围时显式指定起点、长度及 OMAP 是否干净。
  ObjectCleanRegions(uint64_t offset, uint64_t len, bool co)
    : new_object(false), clean_omap(co) {
    clean_offsets.insert(offset, len);
  }
  // 判等同时考虑对象是否为新建、OMAP 状态和数据区间。
  bool operator==(const ObjectCleanRegions &orc) const {
    return new_object == orc.new_object && clean_omap == orc.clean_omap && clean_offsets == orc.clean_offsets;
  }
  // 更新所有实例共用的区间数量上限。
  static void set_max_num_intervals(uint32_t num);
  // 数据取干净区间交集，OMAP 仅在两边都干净时继续复用。
  void merge(const ObjectCleanRegions &other);
  // 从可复用范围扣除本次写入的字节段，再限制区间数。
  void mark_data_region_dirty(uint64_t offset, uint64_t len);
  // 单独取消 OMAP 的复用资格。
  void mark_omap_dirty();
  // 标记不能假定旧对象存在，不在这里清空数据区间。
  void mark_object_new();
  // 同时取消数据、OMAP 和原对象的复用条件。
  void mark_fully_dirty();
  // 从完整范围减去干净区间，得到待恢复字节段。
  interval_set<uint64_t> get_dirty_regions() const;
  // 返回 OMAP 是否需要恢复。
  bool omap_is_dirty() const;
  // 根据新建标志判断能否假定原对象存在，不访问底层存储。
  bool object_is_exist() const;
  // 只有整个给定范围都落在干净区间内才可跳过传输。
  bool is_clean_region(uint64_t offset, uint64_t len) const;

  // 将可复用区间和状态位随日志或缺失项写出。
  void encode(ceph::buffer::list &bl) const;
  // 恢复区间元数据，供后续继续合并变化。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  std::string fmt_print() const;
  static std::list<ObjectCleanRegions> generate_test_instances();
};
WRITE_CLASS_ENCODER(ObjectCleanRegions)
std::ostream& operator<<(std::ostream& out, const ObjectCleanRegions& ocr);


// 一个客户端请求可包含多个子操作，各自保存参数、输入、输出和返回值。
struct OSDOp {
  // 协议头按操作码解释联合字段，载荷长度用于切分消息数据。
  ceph_osd_op op;

  // 输入和输出分别保存，写操作也可以返回数据。
  // 纠删码异步读借用 outdata 的地址，主 PG 保留操作上下文，等整批读完再继续执行。
  ceph::buffer::list indata, outdata;
  // 读请求收尾时，未设置允许失败标志的负返回值会成为整体错误。
  errorcode32_t rval;

  // 清零协议头以免未使用的联合字段残留旧参数。
  OSDOp() {
    // FIPS zeroization audit 20191115: this memset clean for security
    memset(&op, 0, sizeof(ceph_osd_op));
  }

  // 已知操作码时先初始化整个协议头，再指定参数类型。
  OSDOp(const int op_code) {
    // FIPS zeroization audit 20191115: this memset clean for security
    memset(&op, 0, sizeof(ceph_osd_op));
    op.op = op_code;
  }

  /**
   * split a ceph::buffer::list into constituent indata members of a vector of OSDOps
   *
   * @param ops [out] vector of OSDOps
   * @param in  [in] combined data buffer
   */
  // 按操作向量的顺序拆分共用输入缓冲区。
  template<typename V>
  static void split_osd_op_vector_in_data(V& ops,
					  ceph::buffer::list& in) {
    // 所有子操作共用一个推进的迭代器。
    ceph::buffer::list::iterator datap = in.begin();
    // 每个操作只消费自己声明的字节数。
    for (unsigned i = 0; i < ops.size(); i++) {
      // 零长度操作不移动游标，下一项从原位置继续。
      if (ops[i].op.payload_len) {
	// 将当前段交给对应操作，输入不足时由缓冲区读取报告越界。
	datap.copy(ops[i].op.payload_len, ops[i].indata);
      }
    }
  }

  /**
   * merge indata members of a vector of OSDOp into a single ceph::buffer::list
   *
   * Notably this also encodes certain other OSDOp data into the data
   * buffer, including the sobject_t soid.
   *
   * @param ops [in] vector of OSDOps
   * @param out [out] combined data buffer
   */
  // 按相同顺序拼接请求载荷，并更新非空项的协议长度。
  template<typename V>
  static void merge_osd_op_vector_in_data(V& ops, ceph::buffer::list& out) {
    // 逐项追加到调用方提供的输出缓冲区。
    for (unsigned i = 0; i < ops.size(); i++) {
      // 空输入不会重写原长度，调用方应保证空项头部长度已正确初始化。
      if (ops[i].indata.length()) {
	// 先记录本项字节数，使对端能够从连续数据中还原边界。
	ops[i].op.payload_len = ops[i].indata.length();
	// 追加当前输入后下一项紧接其末尾。
	out.append(ops[i].indata);
      }
    }
  }

  /**
   * split a ceph::buffer::list into constituent outdata members of a vector of OSDOps
   *
   * @param ops [out] vector of OSDOps
   * @param in  [in] combined data buffer
   */
  // 接收回复时按各项声明的长度拆出输出。
  static void split_osd_op_vector_out_data(std::vector<OSDOp>& ops, ceph::buffer::list& in);

  /**
   * merge outdata members of a vector of OSDOps into a single ceph::buffer::list
   *
   * @param ops [in] vector of OSDOps
   * @param out [out] combined data buffer
   */
  // 发送回复前合并子操作输出并记录各自的字节数。
  static void merge_osd_op_vector_out_data(std::vector<OSDOp>& ops, ceph::buffer::list& out);

  /**
   * Clear data as much as possible, leave minimal data for historical op dump
   *
   * @param ops [in] vector of OSDOps
   */
  template<typename V>
  static void clear_data(V& ops) {
    for (unsigned i = 0; i < ops.size(); i++) {
      OSDOp& op = ops[i];
      op.outdata.clear();
      if (ceph_osd_op_type_attr(op.op.op) &&
	  op.op.xattr.name_len &&
	  op.indata.length() >= op.op.xattr.name_len) {
	ceph::buffer::list bl;
	bl.push_back(ceph::buffer::ptr_node::create(op.op.xattr.name_len));
	bl.begin().copy_in(op.op.xattr.name_len, op.indata);
	op.indata = std::move(bl);
      } else if (ceph_osd_op_type_exec(op.op.op) &&
		 op.op.cls.class_len &&
		 op.indata.length() >
	         (op.op.cls.class_len + op.op.cls.method_len)) {
	__u8 len = op.op.cls.class_len + op.op.cls.method_len;
	ceph::buffer::list bl;
	bl.push_back(ceph::buffer::ptr_node::create(len));
	bl.begin().copy_in(len, op.indata);
	op.indata = std::move(bl);
      } else {
	op.indata.clear();
      }
    }
  }
};
std::ostream& operator<<(std::ostream& out, const OSDOp& op);
template <> struct fmt::formatter<OSDOp> : fmt::ostream_formatter {};

// PG 日志按子操作顺序保存可重放的回复结果，避免重试时重新执行修改。
struct pg_log_op_return_item_t {
  // 保留该子操作的返回值，包括失败码。
  int32_t rval;
  // 保存对应输出字节，允许结果只有状态而没有数据。
  ceph::buffer::list bl;
  // 把返回值和输出一起持久化。
  void encode(ceph::buffer::list& p) const;
  // 恢复单项结果以重新构造回复向量。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_log_op_return_item_t> generate_test_instances() {
    std::list<pg_log_op_return_item_t> o;
    o.emplace_back();
    o.back().rval = 0;
    o.emplace_back();
    o.back().rval = 1;
    o.back().bl.append("asdf");
    return o;
  }
  // 状态相同后还需比较实际字节内容，缓冲区分段方式不影响判等。
  friend bool operator==(const pg_log_op_return_item_t& lhs,
			 const pg_log_op_return_item_t& rhs) {
    return lhs.rval == rhs.rval &&
      lhs.bl.contents_equal(rhs.bl);
  }
  // 任一返回值或输出内容不同都说明回复不等价。
  friend bool operator!=(const pg_log_op_return_item_t& lhs,
			 const pg_log_op_return_item_t& rhs) {
    return !(lhs == rhs);
  }
  friend std::ostream& operator<<(std::ostream& out, const pg_log_op_return_item_t& i);
};
WRITE_CLASS_ENCODER(pg_log_op_return_item_t)
namespace fmt {
template <>
struct formatter<pg_log_op_return_item_t> {
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const pg_log_op_return_item_t& litm, FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "r={}+{}b", litm.rval, litm.bl.length());
  }
};
} // namespace fmt

/**
 * pg_log_entry_t - single entry/event in pg log
 *
 */
// 一条 PG 日志同时服务对象恢复和请求去重，这两类索引接收的操作并不相同。
struct pg_log_entry_t {
  // 操作类型决定如何更新缺失集合，以及是否允许按请求标识查询。
  enum {
    MODIFY = 1,   // some unspecified modification (but not *all* modifications)
    CLONE = 2,    // cloned object from head
    DELETE = 3,   // deleted object
    //BACKLOG = 4,  // event invented by generate_backlog [obsolete]
    // 丢失后回退、删除和标记分别表达不同的目标状态。
    LOST_REVERT = 5, // lost new version, revert to an older version.
    LOST_DELETE = 6, // lost new version, revert to no object (deleted).
    LOST_MARK = 7,   // lost new version, now EIO
    PROMOTE = 8,     // promoted object from another tier
    CLEAN = 9,       // mark an object clean
    // 主 PG 用 ERROR 记录只需查重的结果，写失败和未改动对象的成功写都可能走这条路径。
    ERROR = 10,      // write that returned an error
    REPLACE = 11,    // replace (delete + recreate) operation
  };
  static const char *get_op_name(int op) {
    switch (op) {
    case MODIFY:
      return "modify";
    case PROMOTE:
      return "promote";
    case CLONE:
      return "clone";
    case DELETE:
      return "delete";
    case LOST_REVERT:
      return "l_revert";
    case LOST_DELETE:
      return "l_delete";
    case LOST_MARK:
      return "l_mark";
    case CLEAN:
      return "clean";
    case ERROR:
      return "error";
    case REPLACE:
      return "replace";
    default:
      return "unknown";
    }
  }
  const char *get_op_name() const {
    return get_op_name(op);
  }

  // describes state for a locally-rollbackable entry
  // 分叉日志需要撤销时，后端从这里取得旧状态。
  ObjectModDesc mod_desc;
  // 克隆项用编码缓冲区保存对应快照信息。
  ceph::buffer::list snaps;   // only for clone entries
  // 对象索引按包含快照和放置位置的完整身份查找。
  hobject_t  soid;
  // 主 PG 在取对象锁前先查 projected_log，再查恢复状态中的 PG 日志，命中即退出新写路径。
  osd_reqid_t reqid;  // caller+tid to uniquely identify request
  // 额外请求各有用户版本，命中完整日志时共用外层的内部版本和逐项结果。
  mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > extra_reqids;

  /// map extra_reqids by index to error return code (if any)
  // 键是额外请求在向量中的下标，外层未失败时可用对应错误码覆盖结果。
  mempool::osd_pglog::map<uint32_t, int> extra_reqid_return_codes;

  // 依次为本次更新、原对象和丢失回退目标的版本。
  // 纠删码类调用可能让出执行权，主 PG 在执行完子操作后才取本次写入的版本。
  eversion_t version, prior_version, reverting_to;
  // 客户端重试应得到原用户版本，不能拿当前日志头代替。
  version_t user_version; // the user version for this entry
  // 保存用户对象的修改时间，不能据此推断副本提交顺序。
  utime_t     mtime;  // this is the _user_ mtime, mind you
  // 格式 14 起非 ERROR 项也编码整体返回码，普通写允许返回向量时会保留执行结果。
  int32_t return_code; // only stored for ERRORs for dup detection

  // 保存逐项返回值和数据，供允许返回向量的写入及错误回复使用。
  std::vector<pg_log_op_return_item_t> op_returns;

  // 决定这条记录描述数据更新、删除还是仅记录结果。
  __s32      op;
  // 旧对象标识可能缺少可靠散列，需要后续补齐。
  bool invalid_hash; // only when decoding sobject_t based entries
  // 老格式未携带池号时由外部上下文补充。
  bool invalid_pool; // only when decoding pool-less hobject based entries
  // 未受此次操作影响的字节可在增量恢复时复用。
  ObjectCleanRegions clean_regions;

  // 部分写显式列出更新过的片，空集合约定为所有片都适用。
  shard_id_set written_shards; // EC partial writes do not update every shard

  // 默认记录尚无操作类型，解码前先初始化兼容标志。
  pg_log_entry_t()
   : user_version(0), return_code(0), op(0),
     invalid_hash(false), invalid_pool(false) {
    // 快照载荷计入 PG 日志的内存占用。
    snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
  }
  // 构造完整记录时将请求身份、前后版本和返回码绑定到同一对象。
  pg_log_entry_t(int _op, const hobject_t& _soid,
                const eversion_t& v, const eversion_t& pv,
                version_t uv,
                const osd_reqid_t& rid, const utime_t& mt,
                int return_code)
   : soid(_soid), reqid(rid), version(v), prior_version(pv), user_version(uv),
     mtime(mt), return_code(return_code), op(_op),
     invalid_hash(false), invalid_pool(false) {
    // 新建记录与默认解码路径使用相同的快照内存归属。
    snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
  }

  // 克隆事件会影响快照对象的恢复。
  bool is_clone() const { return op == CLONE; }
  // 普通修改可按主请求标识建立索引。
  bool is_modify() const { return op == MODIFY; }
  // 从基础层提升也会产生对象更新。
  bool is_promote() const { return op == PROMOTE; }
  // 清除脏状态属于对象状态更新。
  bool is_clean() const { return op == CLEAN; }
  // 丢失回退需另外解释目标版本。
  bool is_lost_revert() const { return op == LOST_REVERT; }
  // 丢失删除与普通删除共享删除语义。
  bool is_lost_delete() const { return op == LOST_DELETE; }
  // 标记丢失仍需传播对象状态。
  bool is_lost_mark() const { return op == LOST_MARK; }
  // 仅凭 ERROR 类型无法断定请求失败，实际结果要看 return_code。
  bool is_error() const { return op == ERROR; }
  // 替换操作既更新对象又可按请求查重。
  bool is_replace() const { return op == REPLACE; }

  // 判断是否需要恢复一个更新后的对象，排除删除和纯错误记录。
  bool is_update() const {
    return
      is_clone() || is_modify() || is_promote() || is_clean() ||
      is_lost_revert() || is_lost_mark() || is_replace();
  }
  // 两种删除都要求目标端不再保留原对象。
  bool is_delete() const {
    return op == DELETE || op == LOST_DELETE;
  }

  // 本地是否可回滚由具体修改描述决定。
  bool can_rollback() const {
    return mod_desc.can_rollback();
  }

  // 放弃回滚时同步清理描述中的旧数据。
  void mark_unrollbackable() {
    mod_desc.mark_unrollbackable();
  }

  // 根据修改记录的最低解码要求判断兼容性。
  bool requires_kraken() const {
    return mod_desc.requires_kraken();
  }

  // Errors are only used for dup detection, whereas
  // the index by objects is used by recovery, copy_get,
  // and other facilities that don't expect or need to
  // be aware of error entries.
  // 错误项不能遮住同一对象上一条实际修改。
  bool object_is_indexed() const {
    return !is_error();
  }

  // 只有具备真实请求标识且类型符合条件的项才进入主请求索引。
  bool reqid_is_indexed() const {
    // 空请求号不会让无关的内部操作互相命中。
    return reqid != osd_reqid_t() &&
      // ERROR 可复用已记录的结果，克隆和提升即使有请求号也不走这个主索引。
      (op == MODIFY || op == DELETE || op == ERROR || op == REPLACE);
  }

  // 从执行完毕的子操作中固定逐项回复，供日志查重返回。
  void set_op_returns(const std::vector<OSDOp>& ops) {
    // 结果槽与原操作一一对应，包含没有输出数据的项。
    op_returns.resize(ops.size());
    // 按原下标同时保留返回值和输出，不能只收集失败项。
    for (unsigned i = 0; i < ops.size(); ++i) {
      op_returns[i].rval = ops[i].rval;
      op_returns[i].bl = ops[i].outdata;
    }
  }

  // 用定宽版本串生成有序的日志存储键。
  std::string get_key_name() const;

  /// EC partial writes: test if a shard was written
  // 空片集兼容未细分写入位置的记录，非空时才检查具体片号。
  bool is_written_shard(const shard_id_t shard) const {
    return written_shards.empty() || written_shards.contains(shard);
  }

  // 对编码后的单条日志计算 CRC32C，再将载荷与校验值一起写出。
  void encode_with_checksum(ceph::buffer::list& bl) const;
  // 校验不符时抛出格式错误，避免将损坏载荷解释为对象更新。
  void decode_with_checksum(ceph::buffer::list::const_iterator& p);

  // 按记录类型组织版本和返回码，丢失回退还需保留旧格式字段顺序。
  void encode(ceph::buffer::list &bl) const;
  // 解码旧版时标记无效散列或缺失池号，不能直接假定对象标识完整。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  std::string fmt_print() const;
  static std::list<pg_log_entry_t> generate_test_instances();

};
WRITE_CLASS_ENCODER(pg_log_entry_t)

std::ostream& operator<<(std::ostream& out, const pg_log_entry_t& e);

// 完整日志被裁剪后，在保留窗口内用精简记录继续回答重复请求。
struct pg_log_dup_t {
  // 去重索引仍按原始请求三元组查询。
  osd_reqid_t reqid;  // caller+tid to uniquely identify request
  // 主 PG 检查复制队列中不晚于此版本的非零版本，任一未提交就把重试挂到此版本下。
  // 区间切换取消复制时，仍任主端才将等待者和原请求一起重新入队。
  eversion_t version;
  // 回复沿用对应请求当时的用户版本。
  version_t user_version; // the user version for this entry
  // 等待期间若复制操作返回负值则优先报该错误，否则沿用查重时保存的返回码。
  int32_t return_code; // only stored for ERRORs for dup detection

  // 新格式还可携带逐操作返回向量。
  std::vector<pg_log_op_return_item_t> op_returns;

  // 默认用户版本和整体返回码为零。
  pg_log_dup_t()
    : user_version(0), return_code(0)
  {}
  // 从完整日志裁剪主请求时一并复制逐项返回数据。
  explicit pg_log_dup_t(const pg_log_entry_t& entry)
    : reqid(entry.reqid), version(entry.version),
      user_version(entry.user_version),
      return_code(entry.return_code),
      op_returns(entry.op_returns)
  {}
  // 裁剪额外请求时只保留两个版本、请求号和整体返回码，之后命中此项拿不到逐项结果。
  pg_log_dup_t(const eversion_t& v, version_t uv,
	       const osd_reqid_t& rid, int return_code)
    : reqid(rid), version(v), user_version(uv),
      return_code(return_code)
  {}

  // 存储键只拼接 dup_ 和定宽版本串，同版本的不同请求会生成相同的键。
  std::string get_key_name() const;
  // 版本 2 在请求、两个版本和返回码之后写出结果向量。
  void encode(ceph::buffer::list &bl) const;
  // 旧版只读取整体结果，版本 2 起才解码逐项数据。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_log_dup_t> generate_test_instances();

  // 请求身份相同还需核对版本和全部返回内容才能认定记录一致。
  bool operator==(const pg_log_dup_t &rhs) const {
    return reqid == rhs.reqid &&
      version == rhs.version &&
      user_version == rhs.user_version &&
      return_code == rhs.return_code &&
      op_returns == rhs.op_returns;
  }
  // 复用完整记录比较检测结果差异。
  bool operator!=(const pg_log_dup_t &rhs) const {
    return !(*this == rhs);
  }

  friend std::ostream& operator<<(std::ostream& out, const pg_log_dup_t& e);
};
WRITE_CLASS_ENCODER(pg_log_dup_t)

std::ostream& operator<<(std::ostream& out, const pg_log_dup_t& e);

/**
 * pg_log_t - incremental log of recent pg changes.
 *
 *  serves as a recovery queue for recent changes.
 */
// PG 日志维护可增量同步的版本区间，另保留一段只用于识别重试的历史。
struct pg_log_t {
  /*
   *   head - newest entry (update|delete)
   *   tail - entry previous to oldest (update|delete) for which we have
   *          complete negative information.  
   * i.e. we can infer pg contents for any store whose last_update >= tail.
   */
  // 最新更新边界，即使完整项已裁完也可保留非零版本。
  eversion_t head;    // newest entry
  // 最早完整项之前的开边界，对端进度早于这里时仅凭本日志不足以补齐。
  eversion_t tail;    // version prior to oldest

protected:
  // We can rollback rollback-able entries > can_rollback_to
  // 只可对高于该边界且具有撤销信息的项执行本地回滚。
  eversion_t can_rollback_to;

  // always <= can_rollback_to, indicates how far stashed rollback
  // data can be found
  // 标记暂存撤销数据已清理到哪里，不应超过可回滚边界。
  eversion_t rollback_info_trimmed_to;

public:
  // the actual log
  // 完整记录按版本从旧到新排列，用于同步和分叉处理。
  mempool::osd_pglog::list<pg_log_entry_t> log;

  // entries just for dup op detection ordered oldest to newest
  // 精简记录同样从旧到新排列，但不再描述对象变更。
  mempool::osd_pglog::list<pg_log_dup_t> dups;

  // 默认日志以零版本和空列表开始。
  pg_log_t() = default;
  // 接管已有内存池列表并保留四个独立进度边界。
  pg_log_t(const eversion_t &last_update,
	   const eversion_t &log_tail,
	   const eversion_t &can_rollback_to,
	   const eversion_t &rollback_info_trimmed_to,
	   mempool::osd_pglog::list<pg_log_entry_t> &&entries,
	   mempool::osd_pglog::list<pg_log_dup_t> &&dup_entries)
    : head(last_update), tail(log_tail), can_rollback_to(can_rollback_to),
      rollback_info_trimmed_to(rollback_info_trimmed_to),
      log(std::move(entries)), dups(std::move(dup_entries)) {}
  // 输入为普通列表时逐条复制到日志专属内存池。
  pg_log_t(const eversion_t &last_update,
	   const eversion_t &log_tail,
	   const eversion_t &can_rollback_to,
	   const eversion_t &rollback_info_trimmed_to,
	   const std::list<pg_log_entry_t> &entries,
	   const std::list<pg_log_dup_t> &dup_entries)
    : head(last_update), tail(log_tail), can_rollback_to(can_rollback_to),
      rollback_info_trimmed_to(rollback_info_trimmed_to) {
    // 按原有顺序保留完整项。
    for (auto &&entry: entries) {
      log.push_back(entry);
    }
    // 去重历史单独复制，不能混入对象更新序列。
    for (auto &&entry: dup_entries) {
      dups.push_back(entry);
    }
  }

  // 重置日志时同步清空版本范围、回滚进度和去重历史。
  void clear() {
    eversion_t z;
    // 四个边界同时归零，防止新日志沿用旧回滚范围。
    rollback_info_trimmed_to = can_rollback_to = head = tail = z;
    // 同时清除两类列表，避免旧请求继续命中。
    log.clear();
    dups.clear();
  }

  // 读取已经回收撤销信息的进度。
  eversion_t get_rollback_info_trimmed_to() const {
    return rollback_info_trimmed_to;
  }
  // 查询仍可尝试回退到的版本边界。
  eversion_t get_can_rollback_to() const {
    return can_rollback_to;
  }


  // 按对象散列将子 PG 的完整项移出，父子分别保留可用的去重历史。
  pg_log_t split_out_child(pg_t child_pgid, unsigned split_bits) {
    mempool::osd_pglog::list<pg_log_entry_t> oldlog, childlog;
    // 暂存原列表，再按原顺序重建父子两条日志。
    oldlog.swap(log);

    eversion_t old_tail;
    // 只比较分裂后用于确定 PG 的低位。
    unsigned mask = ~((~0)<<split_bits);
    // 顺序处理每个旧项，确保同一子集的版本相对顺序不变。
    for (auto i = oldlog.begin();
	 i != oldlog.end();
      ) {
      // 匹配子种子的对象归入子日志。
      if ((i->soid.get_hash() & mask) == child_pgid.m_seed) {
	childlog.push_back(*i);
      } else {
	// 未命中的对象仍由父 PG 跟踪。
	log.push_back(*i);
      }
      // 保存下一迭代位置后销毁已分流的旧项。
      oldlog.erase(i++);
    }

    // osd_reqid is unique, so it doesn't matter if there are extra
    // dup entries in each pg. To avoid storing oid with the dup
    // entries, just copy the whole list.
    // 精简记录没有对象散列，无法按位置拆分，因此子 PG 复制整份列表。
    auto childdups(dups);

    // 父子继承相同的版本和回滚边界，即使各自的日志出现序号空洞。
    return pg_log_t(
      head,
      tail,
      can_rollback_to,
      rollback_info_trimmed_to,
      std::move(childlog),
      std::move(childdups));
    }

  // 回退日志头并交回分叉项，实际撤销对象修改由调用方处理。
  mempool::osd_pglog::list<pg_log_entry_t> rewind_from_head(eversion_t newhead, bool *dirty_log = nullptr) {
    // 目标不能早于本日志掌握的完整范围。
    ceph_assert(newhead >= tail);

    mempool::osd_pglog::list<pg_log_entry_t>::iterator p = log.end();
    mempool::osd_pglog::list<pg_log_entry_t> divergent;
    // 从最新项反向寻找应保留的最后一个序号。
    while (true) {
      // 扫到开头仍未找到保留点时，剩余整条日志均属分叉。
      if (p == log.begin()) {
	// yikes, the whole thing is divergent!
	using std::swap;
	swap(divergent, log);
	break;
      }
      --p;
      // 此处特意只比较序号，避免不同纪元中同一请求的更新因纪元较小而被保留。
      if (p->version.version <= newhead.version) {
	/*
	 * look at eversion.version here.  we want to avoid a situation like:
	 *  our log: 100'10 (0'0) m 10000004d3a.00000000/head by client4225.1:18529
	 *  new log: 122'10 (0'0) m 10000004d3a.00000000/head by client4225.1:18529
	 *  lower_bound = 100'9
	 * i.e, same request, different version.  If the eversion.version is > the
	 * lower_bound, we it is divergent.
	 */
	// 越过保留项，将后面的分叉范围按原序移出。
	++p;
	divergent.splice(divergent.begin(), log, p, log.end());
	break;
      }
      // 被判为分叉的项还必须满足完整版本晚于目标的约束。
      ceph_assert(p->version > newhead);
    }
    // 更新逻辑头，即使列表中没有恰好等于目标的记录。
    head = newhead;

    // 回滚许可边界不能超出新的日志头。
    if (can_rollback_to > newhead) {
      can_rollback_to = newhead;
      // 调用方提供脏标志时通知它持久化边界变化。
      if (dirty_log) {
	*dirty_log = true;
      }
    }

    // 撤销数据清理进度也要截到新头以内。
    if (rollback_info_trimmed_to > newhead) {
      rollback_info_trimmed_to = newhead;
      // 只有传入输出指针才写回变更标记。
      if (dirty_log) {
	*dirty_log = true;
      }
    }

    // 返回分叉序列供上层逐项处理。
    return divergent;
  }

  // PG 合并后从共同版本重新建立日志范围，旧请求结果仍需保留。
  void merge_from(const std::vector<pg_log_t*>& slogs, eversion_t last_update) {
    // 清除本端原有的完整更新序列。
    log.clear();

    // sort and merge dups
    // 同版本可能挂有多个请求，用多重映射排序以免相互覆盖。
    std::multimap<eversion_t,pg_log_dup_t> sorted;
    // 先收集目标 PG 已有的去重记录。
    for (auto& d : dups) {
      sorted.emplace(d.version, d);
    }
    // 再逐个合并源 PG 的去重结果。
    for (auto l : slogs) {
      for (auto& d : l->dups) {
	sorted.emplace(d.version, d);
      }
    }
    // 按全局版本顺序重建去重列表。
    dups.clear();
    for (auto& i : sorted) {
      dups.push_back(i.second);
    }

    // 全部边界收敛到合并版本，旧完整日志不再提供增量或回滚范围。
    head = last_update;
    tail = last_update;
    can_rollback_to = last_update;
    rollback_info_trimmed_to = last_update;
  }

  // 只判断完整项列表，结果为空时仍可能命中去重记录。
  bool empty() const {
    return log.empty();
  }

  // 零日志头才表示没有版本历史，与列表为空不同。
  bool null() const {
    return head.version == 0 && head.epoch == 0;
  }

  // 用首尾序号差估算长度，分裂产生的空洞会影响精度。
  uint64_t approx_size() const {
    return head.version - tail.version;
  }

  // 按导入 PG 和当前映射分流日志，保留不属于目标的拒收项。
  static void filter_log(spg_t import_pgid, const OSDMap &curmap,
    const std::string &hit_set_namespace, const pg_log_t &in,
    pg_log_t &out, pg_log_t &reject);

  /**
   * copy entries from the tail of another pg_log_t
   *
   * @param other pg_log_t to copy from
   * @param from copy entries after this version
   */
  // 复制给定版本之后的更新，用于已有共同进度的增量同步。
  void copy_after(CephContext* cct, const pg_log_t &other, eversion_t from);

  /**
   * copy up to N entries
   *
   * @param other source log
   * @param max max number of entries to copy
   */
  // 从最新项向前最多取指定条数，并调整覆盖范围的开边界。
  void copy_up_to(CephContext* cct, const pg_log_t &other, int max);

  std::ostream& print(std::ostream& out) const;

  // 将版本范围、完整项和去重信息一并编码。
  void encode(ceph::buffer::list &bl) const;
  // 读取缺少池号的旧记录时可由调用方提供池上下文。
  void decode(ceph::buffer::list::const_iterator &bl, int64_t pool = -1);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_log_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_log_t)

std::ostream& operator<<(std::ostream& out, const pg_log_t& log);


/**
 * pg_missing_t - summary of missing objects.
 *
 *  kept in memory, as a supplement to pg_log_t
 *  also used to pass missing info in messages.
 */
// 每个缺失对象同时记录目标版本和本地基础，决定需要补数据还是补删除。
struct pg_missing_item {
  // 前者是应恢复到的版本，后者是本地可用版本，零表示没有已知基础。
  eversion_t need, have;
  // 汇总从已有版本到所需版本仍可复用的范围。
  ObjectCleanRegions clean_regions;
  // 删除标志说明恢复目标是让对象消失。
  enum missing_flags_t {
    FLAG_NONE = 0,
    FLAG_DELETE = 1,
  } flags;
  // 默认按普通缺失项初始化。
  pg_missing_item() : flags(FLAG_NONE) {}
  // 仅指定目标时已有版本保持默认零值。
  explicit pg_missing_item(eversion_t n) : need(n), flags(FLAG_NONE) {}  // have no old version
  // 已知两端进度时同时指定删除语义与是否缺少区间信息。
  pg_missing_item(eversion_t n, eversion_t h, bool is_delete=false, bool old_style = false) :
    need(n), have(h) {
    // 先记录目标是删除还是普通更新。
    set_delete(is_delete);
    // 旧格式无法证明哪些部分可复用，保守地标记全部为脏。
    if (old_style)
      clean_regions.mark_fully_dirty();
    // 缺少已有版本时不能假定本地对象存在。
    if (have == eversion_t())
      clean_regions.mark_object_new();
  }

  // 根据对端特性选择是否携带细粒度恢复信息。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从缺失记录恢复所需和已有版本。
  void decode(ceph::buffer::list::const_iterator& bl);

  // 用布尔值统一设置或清除删除标记。
  void set_delete(bool is_delete) {
    flags = is_delete ? FLAG_DELETE : FLAG_NONE;
  }

  // 接收恢复任务时据此区分补删除和补对象内容。
  bool is_delete() const {
    return (flags & FLAG_DELETE) == FLAG_DELETE;
  }

  std::string flag_str() const {
    if (flags == FLAG_NONE) {
      return "none";
    } else {
      return "delete";
    }
  }

  void dump(ceph::Formatter *f) const;
  static std::list<pg_missing_item> generate_test_instances() {
    std::list<pg_missing_item> o;
    o.emplace_back();
    o.emplace_back();
    o.back().need = eversion_t(1, 2);
    o.back().have = eversion_t(1, 1);
    o.emplace_back();
    o.back().need = eversion_t(3, 5);
    o.back().have = eversion_t(3, 4);
    o.back().clean_regions.mark_data_region_dirty(4096, 8192);
    o.back().clean_regions.mark_omap_dirty();
    o.back().flags = FLAG_DELETE;
    return o;
  }
  // 这里只比较版本和删除标志，干净区间差异不影响判等。
  bool operator==(const pg_missing_item &rhs) const {
    return need == rhs.need && have == rhs.have && flags == rhs.flags;
  }
  // 沿用相同的缺失身份比较规则。
  bool operator!=(const pg_missing_item &rhs) const {
    return !(*this == rhs);
  }
};
WRITE_CLASS_ENCODER_FEATURES(pg_missing_item)
std::ostream& operator<<(std::ostream& out, const pg_missing_item &item);
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<pg_missing_item> : fmt::ostream_formatter {};
#endif

// 只读视图让恢复逻辑共享查询接口，无需知道集合是否跟踪持久化变更。
class pg_missing_const_i {
public:
  // 借用按对象排列的缺失记录，修改集合后需重新确认迭代位置。
  virtual const std::map<hobject_t, pg_missing_item> &
    get_items() const = 0;
  // 反向索引按所需版本定位对象，同一版本允许临时对应多个对象。
  virtual const std::multimap<eversion_t, hobject_t> &get_rmissing() const = 0;
  // 声明集合是否允许包含待执行的删除。
  virtual bool get_may_include_deletes() const = 0;
  // 按正向表统计缺失对象数。
  virtual unsigned int num_missing() const = 0;
  // 判断是否还存在任何恢复目标。
  virtual bool have_missing() const = 0;
  // 按对象查询，命中时可选取回缺失记录副本。
  virtual bool is_missing(const hobject_t& oid, pg_missing_item *out = nullptr) const = 0;
  // 限定版本后只报告截至该版本已经需要的更新。
  virtual bool is_missing(const hobject_t& oid, eversion_t v) const = 0;
  virtual ~pg_missing_const_i() {}
};


// 未启用跟踪时省去变更集合，所有追踪动作均为空操作。
template <bool Track>
class ChangeTracker {
public:
  // 普通集合修改后无需登记持久化差量。
  void changed(const hobject_t &obj) {}
  // 没有待枚举的键，因此不会调用传入的回调。
  template <typename F>
  void get_changed(F &&f) const {}
  // 无跟踪模式下不需要清理变更记录。
  void flush() {}
  // 此处干净只说明没有跟踪项，不能推断没有缺失对象。
  bool is_clean() const {
    return true;
  }
};
// 开启跟踪后按对象记录自上次清理以来发生过变化的键。
template <>
class ChangeTracker<true> {
  // 同一对象多次更新只保留一份键。
  std::set<hobject_t> _changed;
public:
  // 增加、修改和删除都需登记，最终状态由正向表决定。
  void changed(const hobject_t &obj) {
    _changed.insert(obj);
  }
  // 将本轮所有变更对象依次交给调用方。
  template <typename F>
  void get_changed(F &&f) const {
    // 遍历去重后的对象键，包括已经从缺失表移除的对象。
    for (auto const &i: _changed) {
      f(i);
    }
  }
  // 仅清除内存变更标记，这一步不会提交存储事务。
  void flush() {
    _changed.clear();
  }
  // 判断是否还有尚未清理的变更键。
  bool is_clean() const {
    return _changed.empty();
  }
};

// 缺失集合同时支持按对象查状态和按版本选取最早恢复目标。
template <bool TrackChanges>
class pg_missing_set : public pg_missing_const_i {
  using item = pg_missing_item;
  // 正向表为每个对象保留一份目标和已有版本。
  std::map<hobject_t, item> missing;  // oid -> (need v, have v)
  /**
   * rmissing
   *
   * Reverse mapping from pg_missing_item::need -> object
   *
   * This mapping uses eversion_t as a key because although the log
   * and missing sets may not contain two entries with the same version,
   * this doesn't hold *during* the log merge process because
   * the order of divergent entries may not match the order of the
   * corresponding entries in the authoritiative log.
   *
   * See https://tracker.ceph.com/issues/74306
   */
  // 合并分叉与权威日志时更新顺序可能不同，反向表允许同版本短暂对应多个对象。
  std::multimap<eversion_t, hobject_t> rmissing;  // v -> oid
  // 仅需增量写回的实例记录变更键。
  ChangeTracker<TrackChanges> tracker;
private:
  // Private wrapper functions for rmissing manipulation
  // These ensure rmissing can only be modified through controlled interfaces
  
  // Erase a version mapping, returns count of erased elements (0 or 1)
  // 删除反向索引时必须同时匹配目标版本和对象。
  size_t rmissing_erase(const eversion_t& version, const hobject_t& oid) {
    // 将搜索范围限制到同一版本的所有项。
    auto range = rmissing.equal_range(version);
    // 逐个核实对象，保留同版本的其他恢复目标。
    for (auto it = range.first; it != range.second; ++it) {
      // 找到精确配对后只删这一项，返回删除数量。
      if (it->second == oid) {
        rmissing.erase(it);
        return 1;
      }
    }
    // If we get here, the (version, oid) pair wasn't found
    // 返回零表示没有该配对，要求两表一致的调用方会据此断言。
    return 0;
  }

  // Insert a version-to-object mapping while allowing distinct objects to
  // legitimately share the same version. The same object still may not be
  // inserted twice for that version.
  // 为所需版本添加反向映射，禁止重复插入完全相同的配对。
  void rmissing_insert(
      const eversion_t& version,
      const hobject_t& object) {
    // 先取潜在插入位置，避免无同版本项时额外遍历。
    auto it = rmissing.lower_bound(version);

    // 只有版本已存在时才需要逐个检查对象。
    if (it != rmissing.end() && it->first == version) {
      auto range = rmissing.equal_range(version);
      // 同版本不同对象可以共存。
      for (auto check_it = range.first; check_it != range.second; ++check_it) {
        // 相同配对已存在时直接结束。
        if (check_it->second == object) {
          return; // Entry already exists.
        }
      }
    }

    // 使用先前找到的位置提示插入，维持版本有序。
    rmissing.insert(it, {version, object});
  }

public:
  // 初始两张表都为空，默认不包含删除目标。
  pg_missing_set() = default;

  // 从其他缺失视图构造时同时继承两张索引及删除语义。
  template <typename missing_type>
  pg_missing_set(const missing_type &m) {
    missing = m.get_items();
    rmissing = m.get_rmissing();
    may_include_deletes = m.get_may_include_deletes();
    // 新实例若启用跟踪，所有导入对象都需登记为变化。
    for (auto &&i: missing)
      tracker.changed(i.first);
  }

  // 表示允许保存删除事件，不能据此断定当前必有删除。
  bool may_include_deletes = false;

  // 返回正向表的常量引用，生命周期由当前集合管理。
  const std::map<hobject_t, item> &get_items() const override {
    return missing;
  }
  // 允许按版本遍历恢复目标，不开放对反向表的单独修改。
  const std::multimap<eversion_t, hobject_t> &get_rmissing() const override {
    return rmissing;
  }
  // 读取集合所采用的删除跟踪模式。
  bool get_may_include_deletes() const override {
    return may_include_deletes;
  }
  // 以对象数量衡量剩余任务。
  unsigned int num_missing() const override {
    return missing.size();
  }
  // 任一正向项都代表尚有恢复工作。
  bool have_missing() const override {
    return !missing.empty();
  }
  // 将已有对象基础之后发生的变化合并到可复用区间。
  void merge(const pg_log_entry_t& e) {
    auto miter = missing.find(e.soid);
    // 只处理存在缺失项、已知本地版本且事件更新的情形。
    if (miter != missing.end() && miter->second.have != eversion_t() && e.version > miter->second.have)
      // 取干净范围交集，以免漏掉跨多次更新的脏区间。
      miter->second.clean_regions.merge(e.clean_regions);
  }
  // 查询对象是否缺失，可只检查存在性而不复制结果。
  bool is_missing(const hobject_t& oid, pg_missing_item *out = nullptr) const override {
    auto iter = missing.find(oid);
    // 未命中立即返回，输出参数保持原样。
    if (iter == missing.end())
      return false;
    // 只有调用方请求详情时才复制记录。
    if (out)
      *out = iter->second;
    return true;
  }
  // 判断指定版本边界内是否存在该对象的缺失任务。
  bool is_missing(const hobject_t& oid, eversion_t v) const override {
    std::map<hobject_t, item>::const_iterator m =
      missing.find(oid);
    // 没有记录表示当前无需为这个对象恢复。
    if (m == missing.end())
      return false;
    const item &item(m->second);
    // 所需版本晚于查询上界时，不计入该范围。
    if (item.need > v)
      return false;
    return true;
  }

  // 用同一对象头和所有克隆的排序边界检查整个对象族。
  bool is_missing_any_head_or_clone_of(const hobject_t& oid) const {
    // 两个下界迭代器不同表示范围内至少有一项。
    return missing.lower_bound(oid.get_object_boundary()) !=
      missing.lower_bound(oid.get_max_object_boundary());
  }

  // 找到最早尚未补齐的版本，供推进完整进度使用。
  eversion_t get_oldest_need() const {
    // 空集合用零版本表示没有等待目标。
    if (missing.empty()) {
      return eversion_t();
    }
    // 取反向表首项，再回正向表核对真实目标。
    auto it = missing.find(rmissing.begin()->second);
    // 反向表不能引用已经删除的对象。
    ceph_assert(it != missing.end());
    return it->second.need;
  }

  // 仅无变更跟踪的实例允许直接接管两张索引，此处不转移删除模式。
  void claim(pg_missing_set&& o) requires(!TrackChanges) {
    missing = std::move(o.missing);
    rmissing = std::move(o.rmissing);
  }

  /*
   * this needs to be called in log order as we extend the log.  it
   * assumes missing is accurate up through the previous log entry.
   */
  // 按日志顺序推进缺失状态，调用前集合必须已反映上一条日志。
  void add_next_event(const pg_log_entry_t& e, const pg_pool_t &pool, shard_id_t shard) {
    std::map<hobject_t, item>::iterator missing_it;
    // 先查对象是否已有待恢复记录，决定保留还是重建本地基础。
    missing_it = missing.find(e.soid);
    bool is_missing_divergent_item = missing_it != missing.end();
    // 标记本次写入是否完全跳过当前分片。
    bool skipped = false;
    // 前版本为零或新建克隆时，没有可沿用的旧对象内容。
    if (e.prior_version == eversion_t() || e.is_clone()) {
      // new object.
      // 若已有分叉缺失项，先撤销旧版本到对象的映射。
      if (is_missing_divergent_item) {  // use iterator
        auto erased = rmissing_erase(missing_it->second.need, e.soid);
        // 每条正向记录应恰好对应一个反向配对。
        ceph_assert(erased == 1);  // Should always erase exactly one entry
        // .have = nil
        // 重建目标并清零已有版本，不能继续借用分叉对象。
        missing_it->second = item(e.version, eversion_t(), e.is_delete());
        // 重新创建时数据和 OMAP 均需完整恢复。
        missing_it->second.clean_regions.mark_fully_dirty();
      // 无旧缺失项且非主片未参与部分写时，不为它新增恢复任务。
      } else if (pool.is_nonprimary_shard(shard) &&
                 !e.is_written_shard(pool.get_relative_shard(shard))) {
	// new object, partial write and not already missing - skip
	skipped = true;
      } else {
         // create new element in missing map
         // .have = nil
        // 其他新对象按当前事件设置目标及删除状态。
        missing[e.soid] = item(e.version, eversion_t(), e.is_delete());
        // 这里没有可信的基础版本可用于区间复用。
        missing[e.soid].clean_regions.mark_fully_dirty();
      }
    // 对象已经缺失时保留原有本地版本，只推进所需进度。
    } else if (is_missing_divergent_item) {
      // already missing (prior).
      // 先移除旧反向键，避免同一对象同时阻塞两个版本。
      auto erased = rmissing_erase((missing_it->second).need, e.soid);
      ceph_assert(erased == 1);  // Should always erase exactly one entry
      // 目标版本和删除标志都以最新事件为准。
      missing_it->second.need = e.version;  // leave .have unchanged.
      missing_it->second.set_delete(e.is_delete());
      // 丢失回退改变了数据基础，必须放弃增量复用。
      if (e.is_lost_revert())
        missing_it->second.clean_regions.mark_fully_dirty();
      else
        // 普通更新继续收窄自已有版本以来始终干净的范围。
        missing_it->second.clean_regions.merge(e.clean_regions);
    // 首次遇到普通缺失时，同样排除部分写未涉及的非主片。
    } else if (pool.is_nonprimary_shard(shard) && !e.is_written_shard(pool.get_relative_shard(shard))) {
      // existing object, partial write and not already missing - skip
      skipped = true;
    } else {
      // not missing, we must have prior_version (if any)
      ceph_assert(!is_missing_divergent_item);
      // 使用事件的前版本作为本地起点，当前版本作为恢复目标。
      missing[e.soid] = item(e.version, e.prior_version, e.is_delete());
      // 丢失回退不能仅凭前版本推断可复用范围。
      if (e.is_lost_revert())
        missing[e.soid].clean_regions.mark_fully_dirty();
      else
        // 首条普通事件直接继承日志中的干净区间。
        missing[e.soid].clean_regions = e.clean_regions;
    }
    // 跳过的片没有新增缺失项，也不应留下反向键或脏标记。
    if (!skipped) {
      // 按新目标登记恢复顺序。
      rmissing_insert(e.version, e.soid);
      // 记录需要写回的对象身份。
      tracker.changed(e.soid);
    }
  }

  // 显式修订恢复目标时缺少连续事件依据，保守地要求完整恢复。
  void revise_need(hobject_t oid, eversion_t need, bool is_delete) {
    auto p = missing.find(oid);
    // 已登记对象必须先撤销旧版本的反向配对。
    if (p != missing.end()) {
      auto erased = rmissing_erase((p->second).need, oid);
      ceph_assert(erased == 1);  // Should always erase exactly one entry
      // 保留已有版本，但用新目标重置删除语义和区间。
      p->second.need = need;          // do not adjust .have
      p->second.set_delete(is_delete);
      p->second.clean_regions.mark_fully_dirty();
    } else {
      // 新增目标没有已知基础，不能沿用任何旧内容。
      missing[oid] = item(need, eversion_t(), is_delete);
      missing[oid].clean_regions.mark_fully_dirty();
    }
    // 统一按新版本重建反向索引并登记变化。
    rmissing_insert(need, oid);
    tracker.changed(oid);
  }

  // 修订本地已有进度不会改变按目标版本排列的反向表。
  void revise_have(hobject_t oid, eversion_t have) {
    auto p = missing.find(oid);
    // 只更新现有缺失记录，不凭已有版本创建新任务。
    if (p != missing.end()) {
      tracker.changed(oid);
      (p->second).have = have;
    }
  }

  // 取消指定对象的全部增量恢复依据。
  void mark_fully_dirty(const hobject_t& oid) {
    auto p = missing.find(oid);
    // 对象仍在缺失表中才需要标记变更和清空可复用范围。
    if (p != missing.end()) {
      tracker.changed(oid);
      (p->second).clean_regions.mark_fully_dirty();
    }
  }

  // 仅有版本信息时按旧格式创建全脏项，已有目标变更应走修订接口。
  void add(const hobject_t& oid, eversion_t need, eversion_t have,
	   bool is_delete) {
    missing[oid] = item(need, have, is_delete, true);
    // 补上版本索引并登记该对象待写回。
    rmissing_insert(need, oid);
    tracker.changed(oid);
  }

  // 插入完整缺失项可保留区间信息，调用方应保证对象尚未登记。
  void add(const hobject_t& oid, pg_missing_item&& item) {
    // 在移动记录前取出所需版本建立反向映射。
    rmissing_insert(item.need, oid);
    missing.insert({oid, std::move(item)});
    tracker.changed(oid);
  }

  // 带版本的移除只清理不晚于给定进度的恢复任务。
  void rm(const hobject_t& oid, eversion_t v) {
    std::map<hobject_t, item>::iterator p = missing.find(oid);
    // 迟到的旧事件不能抹去更新的恢复目标。
    if (p != missing.end() && p->second.need <= v)
      rm(p);
  }

  // 已知迭代器时同时从两张表移除并登记删除。
  void rm(std::map<hobject_t, item>::const_iterator m) {
    // 先保留对象键以便持久化层删除旧记录。
    tracker.changed(m->first);
    // 迭代器还有效时按版本和对象清除反向项。
    auto erased = rmissing_erase(m->second.need, m->first);
    ceph_assert(erased == 1);  // Should always erase exactly one entry
    // 最后释放正向记录，之后不能再解引用该迭代器。
    missing.erase(m);
  }

  // 收到恢复完成通知时要求确有相应任务。
  void got(const hobject_t& oid, eversion_t v) {
    std::map<hobject_t, item>::iterator p = missing.find(oid);
    ceph_assert(p != missing.end());
    // 普通数据必须达到所需版本，删除任务可不满足这个数值条件。
    ceph_assert(p->second.need <= v || p->second.is_delete());
    // 检查通过后按迭代器清除两张索引。
    got(p);
  }

  // 已确认恢复完成时撤销该对象的缺失状态。
  void got(std::map<hobject_t, item>::const_iterator m) {
    // 从表中删除也是需要写回的变化。
    tracker.changed(m->first);
    // 先解除版本阻塞，再删除对象记录。
    auto erased = rmissing_erase(m->second.need, m->first);
    ceph_assert(erased == 1);  // Should always erase exactly one entry
    missing.erase(m);
  }

  // PG 分裂时把属于子 PG 的缺失任务转交给子集合。
  void split_into(
    pg_t child_pgid,
    unsigned split_bits,
    pg_missing_set *omissing) {
    // 子集合沿用父集合对删除事件的解释。
    omissing->may_include_deletes = may_include_deletes;
    // 以分裂后的低位掩码判断对象归属。
    unsigned mask = ~((~0)<<split_bits);
    // 遍历期间会删除迁出的项，因此每个分支分别推进迭代器。
    for (std::map<hobject_t, item>::iterator i = missing.begin();
	 i != missing.end();
      ) {
      // 仅将匹配子种子的对象移出。
      if ((i->first.get_hash() & mask) == child_pgid.m_seed) {
	// 通过版本重载重新登记，保留删除标志但按全脏项恢复。
	omissing->add(i->first, i->second.need, i->second.have,
		      i->second.is_delete());
	// 先取得下一位置再从父集合清除当前项。
	rm(i++);
      } else {
	// 仍归父 PG 的项只需跳过。
	++i;
      }
    }
  }

  // 清空前记录每个旧键，便于后续清除持久化的缺失记录。
  void clear() {
    // 跟踪模式下逐对象登记，避免丢失删除差量。
    for (auto const &i: missing)
      tracker.changed(i.first);
    // 正向与反向索引一起清空。
    missing.clear();
    rmissing.clear();
  }

  // 按对端特性序列化缺失对象及删除语义。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 解码旧对象标识时可额外传入池号。
  void decode(ceph::buffer::list::const_iterator &bl, int64_t pool = -1);
  void dump(ceph::Formatter *f) const;
  // 按调用方谓词删除对象，返回真表示移除。
  template <typename F>
  void filter_objects(F &&f) {
    // 每轮只检查一个正向键，由删除接口维护反向索引。
    for (auto i = missing.begin(); i != missing.end();) {
      // 命中时先推进迭代器再移除，未命中则保留。
      if (f(i->first)) {
	rm(i++);
      } else {
        ++i;
      }
    }
  }
  static std::list<pg_missing_set> generate_test_instances() {
    std::list<pg_missing_set> o;
    o.emplace_back();
    o.back().may_include_deletes = true;
    o.emplace_back();
    o.back().add(
      hobject_t(object_t("foo"), "foo", 123, 456, 0, ""),
      eversion_t(5, 6), eversion_t(5, 1), false);
    o.back().may_include_deletes = true;
    o.emplace_back();
    o.back().add(
      hobject_t(object_t("foo"), "foo", 123, 456, 0, ""),
      eversion_t(5, 6), eversion_t(5, 1), true);
    o.back().may_include_deletes = true;
    return o;
  }
  // 把变更键交给持久化路径，当前记录可能已被删除。
  template <typename F>
  void get_changed(F &&f) const {
    tracker.get_changed(f);
  }
  // 结束本轮跟踪，不改变实际缺失对象集合。
  void flush() {
    tracker.flush();
  }
  // 检查是否还有待处理的变更标记。
  bool is_clean() const {
    return tracker.is_clean();
  }
  template <typename missing_t>
  bool debug_verify_from_init(
    const missing_t &init_missing,
    std::ostream *oss) const {
    if (!TrackChanges)
      return true;
    auto check_missing(init_missing.get_items());
    tracker.get_changed([&](const hobject_t &hoid) {
	check_missing.erase(hoid);
	if (missing.count(hoid)) {
	  check_missing.insert(*(missing.find(hoid)));
	}
      });
    bool ok = true;
    if (check_missing.size() != missing.size()) {
      if (oss) {
	*oss << "Size mismatch, check: " << check_missing.size()
	     << ", actual: " << missing.size() << "\n";
      }
      ok = false;
    }
    for (auto &i: missing) {
      if (!check_missing.count(i.first)) {
	if (oss)
	  *oss << "check_missing missing " << i.first << "\n";
	ok = false;
      } else if (check_missing[i.first] != i.second) {
	if (oss)
	  *oss << "check_missing missing item mismatch on " << i.first
	       << ", check: " << check_missing[i.first]
	       << ", actual: " << i.second << "\n";
	ok = false;
      }
    }
    if (oss && !ok) {
      *oss << "check_missing: " << check_missing << "\n";
      std::set<hobject_t> changed;
      tracker.get_changed([&](const hobject_t &hoid) { changed.insert(hoid); });
      *oss << "changed: " << changed << "\n";
    }
    return ok;
  }
};
// 通用编码入口将协商特性传给具体集合。
template <bool TrackChanges>
void encode(
  const pg_missing_set<TrackChanges> &c, ceph::buffer::list &bl, uint64_t features=0) {
  ENCODE_DUMP_PRE();
  c.encode(bl, features);
  ENCODE_DUMP_POST(cl);
}
// 通用解码入口复用集合自身的索引恢复逻辑。
template <bool TrackChanges>
void decode(pg_missing_set<TrackChanges> &c, ceph::buffer::list::const_iterator &p) {
  c.decode(p);
}
template <bool TrackChanges>
std::ostream& operator<<(std::ostream& out, const pg_missing_set<TrackChanges> &missing)
{
  out << "missing(" << missing.num_missing()
      << " may_include_deletes = " << missing.may_include_deletes;
  //if (missing.num_lost()) out << ", " << missing.num_lost() << " lost";
  out << ")";
  return out;
}

// 普通缺失表只维护恢复索引。
using pg_missing_t = pg_missing_set<false>;
// 需要增量持久化的版本还跟踪变更对象。
using pg_missing_tracker_t = pg_missing_set<true>;




/**
 * pg list objects response format
 *
 */

// 跨命名空间列举时，每项必须携带独立的命名空间和放置键。
template<typename T>
struct pg_nls_response_template {
  // 返回下一批枚举使用的对象排序游标。
  collection_list_handle_t handle;
  // 结果类型需提供命名空间、对象名和定位键。
  std::vector<T> entries;

  // 先编码续读位置，再写本页记录数及各条记录。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(handle, bl);
    // 条目数以无符号 32 位传输。
    __u32 n = (__u32)entries.size();
    encode(n, bl);
    // 按当前顺序逐项写出三元组，便于接收端重建完整定位。
    for (auto i = entries.begin(); i != entries.end(); ++i) {
      encode(i->nspace, bl);
      encode(i->oid, bl);
      encode(i->locator, bl);
    }
    ENCODE_FINISH(bl);
  }
  // 从一页回复恢复游标和对象列表。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先读取后续请求使用的位置。
    decode(handle, bl);
    __u32 n;
    decode(n, bl);
    // 清空上次结果，避免重用响应对象时混入旧页。
    entries.clear();
    // 按声明的条数读取，每轮完整解码一个对象后再加入结果。
    while (n--) {
      T i;
      decode(i.nspace, bl);
      decode(i.oid, bl);
      decode(i.locator, bl);
      entries.push_back(i);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<pg_nls_response_template> generate_test_instances();
};

// 客户端列举接口使用 librados 的对象表示接收结果。
using pg_nls_response_t = pg_nls_response_template<librados::ListObjectImpl>;

WRITE_CLASS_ENCODER(pg_nls_response_t)

// For backwards compatibility with older OSD requests
// 旧式列举回复只随对象名返回定位键。
struct pg_ls_response_t {
  // 下一次枚举从该位置继续。
  collection_list_handle_t handle; 
  // 每项保存对象名和放置键，命名空间不单列。
  std::list<std::pair<object_t, std::string> > entries;

  // 写出旧格式分页结果。
  void encode(ceph::buffer::list& bl) const;
  // 从旧回复恢复续读位置和对象对。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_ls_response_t> generate_test_instances();
};

WRITE_CLASS_ENCODER(pg_ls_response_t)

/**
 * object_copy_cursor_t
 */
// 跨多次请求复制对象时，属性、数据和 OMAP 分别跟踪进度。
struct object_copy_cursor_t {
  // 下一段对象数据的起始字节偏移。
  uint64_t data_offset;
  // 保存上轮最后输出的键，继续枚举时从严格大于它的位置开始。
  std::string omap_offset;
  // 属性复制完成后后续分段无需重复发送。
  bool attr_complete;
  // 字节数据结束不代表键值也已传完。
  bool data_complete;
  // OMAP 枚举结束后才置此标记。
  bool omap_complete;

  // 初始从零偏移和空键开始，三个阶段均未完成。
  object_copy_cursor_t()
    : data_offset(0),
      attr_complete(false),
      data_complete(false),
      omap_complete(false)
  {}

  // 以属性尚未完成且两种位置都未推进识别首轮。
  bool is_initial() const {
    return !attr_complete && data_offset == 0 && omap_offset.empty();
  }
  // 三部分全部完成才允许结束复制。
  bool is_complete() const {
    return attr_complete && data_complete && omap_complete;
  }

  static std::list<object_copy_cursor_t> generate_test_instances();
  // 持久化或传递当前位置供下一段使用。
  void encode(ceph::buffer::list& bl) const;
  // 恢复游标时需同时保留完成标志和位置。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(object_copy_cursor_t)

/**
 * object_copy_data_t
 *
 * Return data from a copy request. The semantics are a little strange
 * as a result of the encoding's heritage.
 *
 * In particular, the sender unconditionally fills in the cursor (from what
 * it receives and sends), the size, and the mtime, but is responsible for
 * figuring out whether it should put any data in the attrs, data, or
 * omap members (corresponding to xattrs, object data, and the omap entries)
 * based on external data (the client includes a max amount to return with
 * the copy request). The client then looks into the attrs, data, and/or omap
 * based on the contents of the cursor.
 */
struct watch_info_t;

// 分段复制除了对象内容还可携带快照、观察者与近期请求结果。
struct object_copy_data_t {
  // 两个摘要分别有有效位，不能按摘要数值判断是否存在。
  enum {
    FLAG_DATA_DIGEST = 1<<0,
    FLAG_OMAP_DIGEST = 1<<1,
  };
  // 本段完成后用该游标向源端请求剩余内容。
  object_copy_cursor_t cursor;
  // 整个对象的字节长度，可大于本次携带的数据量。
  uint64_t size;
  // 保留源对象的用户修改时刻。
  utime_t mtime;
  // 数据与 OMAP 的摘要分别校验。
  uint32_t data_digest, omap_digest;
  // 由标志指明哪些摘要可用。
  uint32_t flags;
  // 属性按名称保存二进制值。
  std::map<std::string, ceph::buffer::list, std::less<>> attrs;
  // 当前分段承载的对象内容。
  ceph::buffer::list data;
  // OMAP 头与后面的键值序列分开传输。
  ceph::buffer::list omap_header;
  // 编码后的键值可跨多个回复发送。
  ceph::buffer::list omap_data;

  /// which snaps we are defined for (if a snap and not the head)
  // 克隆携带它覆盖的快照编号。
  std::vector<snapid_t> snaps;
  /// latest snap seq for the object (if head)
  // 头对象携带最新快照序列。
  snapid_t snap_seq;

  /// recent reqids on this object
  // 近期请求号与用户版本随复制转交，目标端可将它们加入日志的额外请求索引。
  mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > reqids;

  /// map reqids by index to error return code (if any)
  // 错误码按上述向量的下标对应，转交时必须维持原顺序。
  mempool::osd_pglog::map<uint32_t, int> reqid_return_codes;

  // 截断序列用来区分多次截断的先后。
  uint64_t truncate_seq;
  // 对应截断后的对象字节长度。
  uint64_t truncate_size;

  // 由观察者标记与实体共同区分持久订阅。
  std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> watchers;

public:
  // 初始大小尚未获知，摘要有效位清零，截断进度从零开始。
  object_copy_data_t() :
    size((uint64_t)-1), data_digest(-1),
    omap_digest(-1), flags(0),
    truncate_seq(0),
    truncate_size(0),
    watchers() {}

  static std::list<object_copy_data_t> generate_test_instances();
  // 根据接收方能力写出分段内容及附加状态。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 读取本段结果后由游标决定是否继续复制。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER_FEATURES(object_copy_data_t)

/**
 * pg creation info
 */
// 创建 PG 时传递创建纪元及可能的分裂来源。
struct pg_create_t {
  // 指定此 PG 开始存在的映射纪元。
  epoch_t created;   // epoch pg created
  // 因扩容创建时指出父 PG。
  pg_t parent;       // split from parent (if != pg_t())
  // 分裂位数用于划分原有对象的归属。
  __s32 split_bits;

  // 默认还没有指定创建纪元或分裂位数。
  pg_create_t()
    : created(0), split_bits(0) {}
  // 将新 PG 的创建依据与父级布局一起保存。
  pg_create_t(unsigned c, pg_t p, int s)
    : created(c), parent(p), split_bits(s) {}

  // 编码创建记录供 OSD 建立 PG。
  void encode(ceph::buffer::list &bl) const;
  // 解码恢复创建纪元和分裂参数。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<pg_create_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(pg_create_t)

// -----------------------------------------

// 缓存层将一次对象内连续访问映射到调用方缓冲区中可能分散的多个区段。
class ObjectExtent {
  /**
   * ObjectExtents are used for specifying IO behavior against RADOS
   * objects when one is using the ObjectCacher.
   *
   * To use this in a real system, *every member* must be filled
   * out correctly. In particular, make sure to initialize the
   * oloc correctly, as its default values are deliberate poison
   * and will cause internal ObjectCacher asserts.
   *
   * Similarly, your buffer_extents vector *must* specify a total
   * size equal to your length. If the buffer_extents inadvertently
   * contain less space than the length member specifies, you
   * will get unintelligible asserts deep in the ObjectCacher.
   *
   * If you are trying to do testing and don't care about actual
   * RADOS function, the simplest thing to do is to initialize
   * the ObjectExtent (truncate_size can be 0), create a single entry
   * in buffer_extents matching the length, and set oloc.pool to 0.
   */
 public:
  // 目标对象名需结合下方定位器才能寻址。
  object_t    oid;       // object id
  // 保存条带布局中的对象编号。
  uint64_t    objectno;
  // 从对象起点计算的字节偏移。
  uint64_t    offset;    // in object
  // 本次访问的总字节数必须与缓冲区各段长度之和一致。
  uint64_t    length;    // in object
  // 文件截断位置已换算为这个对象内的字节数。
  uint64_t    truncate_size;	// in object

  // 必须显式填入有效池号，默认定位器不能直接用于缓存请求。
  object_locator_t oloc;   // object locator (pool etc)

  // 每对数值是缓冲区中的字节偏移和长度，条带化后可有多段。
  std::vector<std::pair<uint64_t,uint64_t> >  buffer_extents;  // off -> len.  extents in buffer being mapped (may be fragmented bc of striping!)
  
  // 默认只清零数值，提交前仍需补齐目标和缓冲区映射。
  ObjectExtent() : objectno(0), offset(0), length(0), truncate_size(0) {}
  // 指定对象范围的构造也不会自动生成定位器和缓冲区段。
  ObjectExtent(object_t o, uint64_t ono, uint64_t off, uint64_t l, uint64_t ts) :
    oid(o), objectno(ono), offset(off), length(l), truncate_size(ts) { }
};

std::ostream& operator<<(std::ostream& out, const ObjectExtent &ex);


// ---------------------------------------

// 超级块记录本地 OSD 身份、磁盘兼容要求及可用映射历史。
class OSDSuperblock {
private:
  // 仅映射纪元区间由内部互斥锁保护，其他超级块字段不在这把锁的保护范围内。
  class GuardedMap {
private:
  // 常量查询也必须与裁剪、插入和解码串行访问同一个区间集合。
  mutable ceph::mutex map_lock = ceph::make_mutex("map_lock");
  // 本地映射可能存在断档，不能只用最早和最新纪元推断全部可用版本。
  interval_set<epoch_t> maps;

  // 调用方已持有映射锁时直接计算最新纪元，避免重复加锁。
  epoch_t calc_newest_map() const {
    // 非空时区间结束位置是开边界，减一才是最后一个已有纪元。
    if (!maps.empty()) {
      // maps stores [oldest_map, newest_map) (exclusive)
      return maps.range_end() - 1;
    }
    // 空集合用零表示没有最新映射。
    return 0;
  }
  // 在已持锁的临界区内读取最早边界。
  epoch_t calc_oldest_map() const {
    // 首区间的起点就是最早保留的映射。
    if (!maps.empty()) {
      return maps.range_start();
    }
    // 没有任何区间时返回零。
    return 0;
  }
public:
  // 新实例拥有独立的锁和空映射集合。
  GuardedMap() = default;
  // 复制构造时目标尚未共享，只需保护来源不被并发修改。
  GuardedMap(const GuardedMap& other)
    : map_lock(ceph::make_mutex("map_lock"))
  {
    // 持有源锁直到区间副本完成，离开作用域自动释放。
    std::lock_guard l(other.map_lock);  // Lock before copying shared state
    maps = other.maps;
  }

  // 赋值时源与目标都可能被其他线程访问。
  GuardedMap& operator=(const GuardedMap& other) {
    // 排除自赋值，避免对同一个互斥量加锁两次。
    if (this != &other) {
      // 同时取得两把锁再复制，防止反向赋值形成锁顺序死锁。
      std::scoped_lock l(map_lock, other.map_lock);
      maps = other.maps;
    }
    return *this;
  }

  // 移动构造创建自己的锁，仅转移区间内容。
  GuardedMap(GuardedMap&& other)
    :map_lock(ceph::make_mutex("map_lock"))
  {
    // 移出也会修改源集合，因此要与源端查询互斥。
    std::lock_guard l(other.map_lock);
    maps = std::move(other.maps);
  }

  // 移动赋值会同时改变两个已有实例。
  GuardedMap& operator=(GuardedMap&& other) noexcept {
    // 自移动不改变内容，也不重复获取同一把锁。
    if (this != &other) {
      // 在两端锁的共同保护下转移区间，返回前自动解锁。
      std::scoped_lock l(map_lock, other.map_lock);
      maps = std::move(other.maps);
    }
    return *this;
  }

  // 判空只反映本次加锁期间观察到的状态。
  bool is_maps_empty() const {
    std::lock_guard lock(map_lock);
    return maps.empty();
  }

  // 裁剪一次只移除最早的一个纪元，调用方需确保存在可裁剪映射。
  void erase_oldest_maps() {
    // 查找最早位置和删除必须在同一临界区完成，避免中途被其他裁剪推进。
    std::lock_guard lock(map_lock);
    maps.erase(calc_oldest_map());
  }

  // 返回连续区间段数，不能当作映射总数。
  interval_set<epoch_t>::size_type get_maps_num_intervals() const {
    // 持锁读取，避免插入合并相邻区间时观察中间状态。
    std::lock_guard lock(map_lock);
    return maps.num_intervals();
  }

  // 返回独立副本，调用方遍历时不必继续持有内部锁。
  interval_set<epoch_t> get_maps() const {
    // 在锁内完成复制，后续插入和删除不会改变已返回的快照。
    std::lock_guard lock(map_lock);
    return maps;
  }

  // 读取当前最早保留的映射纪元。
  epoch_t get_oldest_map() const {
    // 保护判空与取首元素的整个过程。
    std::lock_guard lock(map_lock);
    return calc_oldest_map();
  }

  // 读取当前可用的最新纪元。
  epoch_t get_newest_map() const {
    // 锁内计算末端，避免与映射插入交错。
    std::lock_guard lock(map_lock);
    return calc_newest_map();
  }

  // 合入一批首尾均包含的映射，末尾必须成为合并后的最新纪元。
  void insert_osdmap_epochs(epoch_t first, epoch_t last) {
    // 先检查顺序，避免无符号长度下溢。
    ceph_assert(std::cmp_less_equal(first, last));
    interval_set<epoch_t> message_epochs;
    // 区间接口接收长度，包含末尾需要加一。
    message_epochs.insert(first, last - first + 1);
    // 局部区间准备好后才加锁，保护共享集合的合并和结果检查。
    std::lock_guard lock(map_lock);
    // 取并集保留旧映射及中间仍未补齐的断档。
    maps.union_of(message_epochs);
    // 只补入较旧区间且末尾落后于现有最新纪元会违反这里的约束。
    ceph_assert(last == calc_newest_map());
  }

  // 持锁编码集合，防止裁剪改变正在写出的区间。
  void encode(ceph::buffer::list &bl) const;
  // 解码替换区间时也与并发查询互斥。
  void decode(ceph::buffer::list::const_iterator &bl);

};
  WRITE_CLASS_ENCODER(GuardedMap);
  // 对外访问映射范围统一经过这份带锁状态。
  GuardedMap mapc;
public:
  // 集群标识和本地 OSD 实例标识用于区分所属集群与具体卷。
  uuid_d cluster_fsid, osd_fsid;
  // 尚未绑定 OSD 编号时取负一。
  int32_t whoami = -1;    // my role in this fs.
  // 当前使用的映射纪元与本地存储区间分别维护。
  epoch_t current_epoch = 0;             // most recent epoch

  // 查询是否有任何保留映射。
  bool is_maps_empty() const {
    return mapc.is_maps_empty();
  }

  // OSD 裁剪旧映射时同步从超级块撤销最早纪元。
  void erase_oldest_maps() {
    mapc.erase_oldest_maps();
  }

  // 通过区间数判断保留历史是否分段。
  interval_set<epoch_t>::size_type get_maps_num_intervals() const {
    return mapc.get_maps_num_intervals();
  }

  // 取出当前映射区间快照，不泄露内部可变引用。
  interval_set<epoch_t> get_maps() const {
    return mapc.get_maps();
  }

  // 取裁剪起点，单次查询不会锁住后续存储事务。
  epoch_t get_oldest_map() const {
    return mapc.get_oldest_map();
  }

  // 取得本地最新保留映射的纪元。
  epoch_t get_newest_map() const {
    return mapc.get_newest_map();
  }

  // 收到一批映射后将其闭区间并入超级块。
  void insert_osdmap_epochs(epoch_t first, epoch_t last) {
    mapc.insert_osdmap_epochs(first, last);
  }

  // 记录本地权重值，独立于映射纪元集合。
  double weight = 0.0;

  // 记录读写磁盘内容所要求的兼容特性。
  CompatSet compat_features;

  // last interval over which i mounted and was then active
  // 标记最近挂载时的映射纪元。
  epoch_t mounted = 0;     // last epoch i mounted
  // 保存上一次活动且干净的进度边界。
  epoch_t clean_thru = 0;  // epoch i was active and clean thru

  // 记录已处理清除快照信息的纪元进度。
  epoch_t purged_snaps_last = 0;
  // 快照清除记录的最近校验时间单独保存。
  utime_t last_purged_snaps_scrub;

  // 记录已知的集群映射裁剪下界。
  epoch_t cluster_osdmap_trim_lower_bound = 0;

  // 将身份和映射历史编码为超级块内容，实际写入由外层事务完成。
  void encode(ceph::buffer::list &bl) const;
  // 读取旧格式时可从首尾纪元构建连续区间。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<OSDSuperblock> generate_test_instances();

  // Allow default operators to avoid crimson related errors
  // 默认移动操作由内部带锁对象负责安全转移映射集合。
  OSDSuperblock(OSDSuperblock&&) noexcept = default;
  OSDSuperblock& operator=(OSDSuperblock&&) noexcept = default;
  // 默认复制操作同样复用映射集合的加锁复制规则。
  OSDSuperblock(const OSDSuperblock&) = default;
  OSDSuperblock& operator=(const OSDSuperblock&) = default;
  // 初始身份未分配，映射区间为空。
  OSDSuperblock() = default;
};
WRITE_CLASS_ENCODER(OSDSuperblock)

std::ostream& operator<<(std::ostream& out, const OSDSuperblock& sb);


// -------






/*
 * attached to object head.  describes most recent snap context, and
 * set of existing clones.
 */
// 同一对象的快照集维护克隆顺序、覆盖的快照和相邻版本共享的字节范围。
struct SnapSet {
  // 表示对象已处理到的快照序列，写入时据此识别更新的快照上下文。
  snapid_t seq;
  // 克隆编号从旧到新排列，便于定位相邻版本。
  std::vector<snapid_t> clones;   // ascending
  // 按克隆编号保存与下一个较新版本重叠的字节区间。
  std::map<snapid_t, interval_set<uint64_t> > clone_overlap;  // overlap w/ next newest
  // 每个克隆有自己的逻辑字节长度，截断后可能与头对象不同。
  std::map<snapid_t, uint64_t> clone_size;
  // 一个克隆可服务多个快照，所含编号按降序排列。
  std::map<snapid_t, std::vector<snapid_t>> clone_snaps; // descending

  // 尚未处理快照时从零序列开始。
  SnapSet() : seq(0) {}
  // 从快照集属性的起始位置解码整个克隆关系。
  explicit SnapSet(ceph::buffer::list& bl) {
    auto p = std::cbegin(bl);
    decode(p);
  }

  /// populate SnapSet from a librados::snap_set_t
  // 将客户端枚举结果转换为内部快照集，按兼容参数处理旧布局。
  void from_snap_set(const librados::snap_set_t& ss, bool legacy);

  /// get space accounted to clone
  // 从克隆长度扣除与较新版本重叠的字节，避免重复计量。
  uint64_t get_clone_bytes(snapid_t clone) const;

  // 将克隆关系编码到快照集属性。
  void encode(ceph::buffer::list& bl) const;
  // 恢复序列、克隆及共享区间供后续写入使用。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<SnapSet> generate_test_instances();

  // 只收集不晚于指定编号的快照，由新到旧构造当时的上下文。
  SnapContext get_ssc_as_of(snapid_t as_of) const;
};
WRITE_CLASS_ENCODER(SnapSet)

std::ostream& operator<<(std::ostream& out, const SnapSet& cs);

// 已有克隆或客户端带来比当前序列更新的快照时，删除头对象需要保留删除占位。
bool should_whiteout(
  const SnapSet &ss,
  const SnapContext &client_snapc);

// 对象信息和快照集使用不同的扩展属性键。
#define OI_ATTR "_"
#define SS_ATTR "snapset"

// 持久观察记录保存重连时识别订阅所需的标记、超时与地址。
struct watch_info_t {
  // 同一客户端用不同标记区分多个订阅。
  uint64_t cookie;
  // 断开后可等待观察者的时长按秒计。
  uint32_t timeout_seconds;
  // 记录观察者使用的网络地址。
  entity_addr_t addr;

  // 默认订阅尚未设置标记与超时。
  watch_info_t() : cookie(0), timeout_seconds(0) { }
  // 注册时把标记和等待秒数绑定到客户端地址。
  watch_info_t(uint64_t c, uint32_t t, const entity_addr_t& a) : cookie(c), timeout_seconds(t), addr(a) {}

  // 地址表示按接收方支持的特性编码。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 兼容旧版多出的版本字段及没有地址的布局。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  std::string fmt_print() const;
  static std::list<watch_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(watch_info_t)

// 比较订阅内容时地址和超时变化也算不同。
static inline bool operator==(const watch_info_t& l, const watch_info_t& r) {
  return l.cookie == r.cookie && l.timeout_seconds == r.timeout_seconds
	    && l.addr == r.addr;
}

std::ostream& operator<<(std::ostream& out, const watch_info_t& w);

// 一次通知保留发起方标记和独立通知编号，供后续确认关联。
struct notify_info_t {
  // 沿用客户端传入的通知标记。
  uint64_t cookie;
  // OSD 分配后在操作输出中返回，确认消息引用这个编号。
  uint64_t notify_id;
  // 超时以秒计，客户端传零时主端先选用默认时长。
  uint32_t timeout;
  // 保存待分发给观察者的通知载荷。
  ceph::buffer::list bl;
};

std::ostream& operator<<(std::ostream& out, const notify_info_t& n);

// 清单变更按目标对象累计净引用变化，合并抵消的增减操作。
class object_ref_delta_t {
  // 正值表示需增加的引用数，负值表示需释放的数量。
  std::map<hobject_t, int> ref_delta;

public:
  // 默认没有待变更引用，复制和移动沿用内部映射的值语义。
  object_ref_delta_t() = default;
  object_ref_delta_t(const object_ref_delta_t &) = default;
  object_ref_delta_t(object_ref_delta_t &&) = default;

  // 接管已经算好的引用差量，无需逐项重算。
  object_ref_delta_t(decltype(ref_delta) &&ref_delta)
    : ref_delta(std::move(ref_delta)) {}
  // 调用方还需保留原映射时复制一份。
  object_ref_delta_t(const decltype(ref_delta) &ref_delta)
    : ref_delta(ref_delta) {}

  // 赋值替换整份差量，不与已有计数相加。
  object_ref_delta_t &operator=(const object_ref_delta_t &) = default;
  object_ref_delta_t &operator=(object_ref_delta_t &&) = default;

  // 将要释放的引用折算为负差量，默认减少一次。
  void dec_ref(const hobject_t &hoid, unsigned num=1) {
    mut_ref(hoid, -num);
  }
  // 新引用以正差量并入同一目标，默认增加一次。
  void inc_ref(const hobject_t &hoid, unsigned num=1) {
    mut_ref(hoid, num);
  }
  // 统一计算一个目标在本轮变更后的净引用数。
  void mut_ref(const hobject_t &hoid, int num) {
    // 首次遇到的对象从零开始，已有对象继续累积。
    [[maybe_unused]] auto [iter, _] = ref_delta.try_emplace(hoid, 0);
    iter->second += num;
    // 增减完全抵消时删除该键，后续无需对它发起引用更新。
    if (iter->second == 0)
      ref_delta.erase(iter);
  }

  // 只读遍历从首个仍有净变化的对象开始。
  auto begin() const { return ref_delta.begin(); }
  // 尾迭代器也用来识别查询未命中。
  auto end() const { return ref_delta.end(); }
  // 按完整对象身份查询该目标的累计变化。
  auto find(hobject_t &key) const { return ref_delta.find(key); }

  // 只有目标集合及每项净变化都一致才相等。
  bool operator==(const object_ref_delta_t &rhs) const {
    return ref_delta == rhs.ref_delta;
  }
  // 复用映射判等检测是否存在差量差异。
  bool operator!=(const object_ref_delta_t &rhs) const {
    return !(*this == rhs);
  }
  // 所有增减已抵消时无需发起引用更新。
  bool is_empty() {
    return ref_delta.empty();
  }
  // 返回受影响的对象数，单个对象可对应多次引用变化。
  uint64_t size() {
    return ref_delta.size();
  }
  friend std::ostream& operator<<(std::ostream& out, const object_ref_delta_t & ci);
};

// 分块清单中的一项描述源数据应从哪个目标对象的哪段读取。
struct chunk_info_t {
  // 脏状态、缺失状态、已建引用和存在指纹分别用位记录。
  typedef enum {
    FLAG_DIRTY = 1, 
    FLAG_MISSING = 2,
    FLAG_HAS_REFERENCE = 4,
    FLAG_HAS_FINGERPRINT = 8,
  } cflag_t;
  // 在目标块对象内开始读取的字节偏移。
  uint32_t offset;
  // 本段从目标对象引用的字节数。
  uint32_t length;
  // 目标对象的池、名称、快照和放置身份。
  hobject_t oid;
  // 同一个块可以同时带有多种状态。
  cflag_t flags;   // FLAG_*

  // 默认范围为空且没有状态标记。
  chunk_info_t() : offset(0), length(0), flags((cflag_t)0) { }
  // 指定目标和范围时仍需由调用方设置引用及指纹状态。
  chunk_info_t(uint32_t offset, uint32_t length, hobject_t oid) : 
    offset(offset), length(length), oid(oid), flags((cflag_t)0) { }

  static std::string get_flag_string(uint64_t flags) {
    std::string r;
    if (flags & FLAG_DIRTY) {
      r += "|dirty";
    }
    if (flags & FLAG_MISSING) {
      r += "|missing";
    }
    if (flags & FLAG_HAS_REFERENCE) {
      r += "|has_reference";
    }
    if (flags & FLAG_HAS_FINGERPRINT) {
      r += "|has_fingerprint";
    }
    if (r.length())
      return r.substr(1);
    return r;
  }
  // 传入组合掩码时要求所有指定位都存在。
  bool test_flag(cflag_t f) const {
    return (flags & f) == f;
  }
  // 增加状态位时保留其他已有标记。
  void set_flag(cflag_t f) {
    flags = (cflag_t)(flags | f);
  }
  // 用整组新状态替换原标志。
  void set_flags(cflag_t f) {
    flags = f;
  }
  // 只清除给定掩码对应的状态。
  void clear_flag(cflag_t f) {
    flags = (cflag_t)(flags & ~f);
  }
  // 重置所有标志但保留目标与范围。
  void clear_flags() {
    flags = (cflag_t)0;
  }
  // 判断本段内容是否已发生修改。
  bool is_dirty() const {
    return test_flag(FLAG_DIRTY);
  }
  // 查询当前是否缺少这段内容。
  bool is_missing() const {
    return test_flag(FLAG_MISSING);
  }
  // 检查是否已有需要维护的目标引用。
  bool has_reference() const {
    return test_flag(FLAG_HAS_REFERENCE);
  }
  // 判断是否可用指纹名称识别该块。
  bool has_fingerprint() const {
    return test_flag(FLAG_HAS_FINGERPRINT);
  }
  // 编码目标身份、区间及其状态。
  void encode(ceph::buffer::list &bl) const;
  // 恢复清单项供读取和引用核算使用。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<chunk_info_t> generate_test_instances();
  friend std::ostream& operator<<(std::ostream& out, const chunk_info_t& ci);
  // 左侧带指纹时只比较对象名，否则还要匹配偏移和长度。
  bool operator==(const chunk_info_t& cit) const;
  // 这里由右侧调用判等，比较时选用哪一侧的指纹标志取决于调用方向。
  bool operator!=(const chunk_info_t& cit) const {
    return !(cit == *this);
  }
};
WRITE_CLASS_ENCODER(chunk_info_t)
std::ostream& operator<<(std::ostream& out, const chunk_info_t& ci);

struct object_info_t;
// 对象清单可将全部内容转向单一目标，或按字节位置拆分到多个块。
struct object_manifest_t {
  // 类型值决定下方应解释哪个目标字段。
  enum {
    TYPE_NONE = 0,
    TYPE_REDIRECT = 1, 
    TYPE_CHUNKED = 2, 
  };
  // 通过类型判断清单是否生效，不以分块表是否为空判断。
  uint8_t type;  // redirect, chunked, ...
  // 整体重定向时保存目标对象的完整身份。
  hobject_t redirect_target;
  // 按源对象的字节偏移索引各块，块内另有目标偏移。
  std::map<uint64_t, chunk_info_t> chunk_map;

  // 新清单默认不改变读取路径。
  object_manifest_t() : type(0) { }
  // 创建重定向清单时显式传入类型和目标。
  object_manifest_t(uint8_t type, const hobject_t& redirect_target) 
    : type(type), redirect_target(redirect_target) { }

  // 无清单类型表示不使用间接寻址。
  bool is_empty() const {
    return type == TYPE_NONE;
  }
  // 判断能否从单一目标解析整个对象。
  bool is_redirect() const {
    return type == TYPE_REDIRECT;
  }
  // 分块类型需要按请求范围寻找各个目标块。
  bool is_chunked() const {
    return type == TYPE_CHUNKED;
  }
  static std::string_view get_type_name(uint8_t m) {
    switch (m) {
    case TYPE_NONE: return "none";
    case TYPE_REDIRECT: return "redirect";
    case TYPE_CHUNKED: return "chunked";
    default: return "unknown";
    }
  }
  std::string_view get_type_name() const {
    return get_type_name(type);
  }
  // 清除类型时同时释放两种目标信息，避免复用旧映射。
  void clear() {
    type = 0;
    redirect_target = hobject_t();
    chunk_map.clear();
  }

  /**
   * calc_refs_to_inc_on_set
   *
   * Takes a manifest and returns the set of refs to
   * increment upon set-chunk
   *
   * l should be nullptr if there are no clones, or 
   * l and g may each be null if the corresponding clone does not exist.
   * *this contains the set of new references to set
   *
   */
  // 设置分块时结合较新、较旧两侧的可选清单计算需增加的引用。
  void calc_refs_to_inc_on_set(
    const object_manifest_t* g, ///< [in] manifest for clone > *this
    const object_manifest_t* l, ///< [in] manifest for clone < *this
    object_ref_delta_t &delta   ///< [out] set of refs to drop
  ) const;

  /**
   * calc_refs_to_drop_on_modify
   *
   * Takes a manifest and returns the set of refs to
   * drop upon modification 
   *
   * l should be nullptr if there are no clones, or 
   * l may be null if the corresponding clone does not exist.
   *
   */
  // 修改对象时根据干净区间和前一克隆仍持有的引用决定哪些引用可以撤销。
  void calc_refs_to_drop_on_modify(
    const object_manifest_t* l, ///< [in] manifest for previous clone 
    const ObjectCleanRegions& clean_regions, ///< [in] clean regions
    object_ref_delta_t &delta    ///< [out] set of refs to drop
  ) const;

  /**
   * calc_refs_to_drop_on_removal
   *
   * Takes the two adjacent manifests and returns the set of refs to
   * drop upon removal of the clone containing *this.
   *
   * g should be nullptr if *this is on HEAD, l should be nullptr if
   * *this is on the oldest clone (or head if there are no clones).
   */
  // 删除克隆时比较两侧邻居，位于头部或最旧端时相应邻居可为空。
  void calc_refs_to_drop_on_removal(
    const object_manifest_t* g, ///< [in] manifest for clone > *this
    const object_manifest_t* l, ///< [in] manifest for clone < *this
    object_ref_delta_t &delta    ///< [out] set of refs to drop
  ) const;

  static std::list<object_manifest_t> generate_test_instances();
  void encode(ceph::buffer::list &bl) const;
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  friend std::ostream& operator<<(std::ostream& out, const object_info_t& oi);
};
WRITE_CLASS_ENCODER(object_manifest_t)
std::ostream& operator<<(std::ostream& out, const object_manifest_t& oi);

// 主 PG 准备事务时在新对象状态中更新这份元数据，复制提交进度另由在途请求维护。
struct object_info_t {
  // 对象完整身份包含放置位置和快照，省略身份的编码需由外部键补回。
  hobject_t soid;
  // 写后对象仍存在才保存新旧版本，普通写的对象锁由 RepGather 接管，移出复制队列时释放。
  eversion_t version, prior_version;
  // 用户修改取 PG 和对象已有用户版本的较大值加一，再以内部序号为下限，成功读取返回用户版本。
  version_t user_version;
  // 这里只记最后写入对象元数据的请求，主 PG 查重依赖日志索引，删除对象后仍可能命中。
  osd_reqid_t last_reqid;

  // 对象的逻辑字节长度，不能从本次写入的载荷长度直接推算。
  uint64_t size;
  // 用户提供的修改时间可与本地处理时刻不同。
  utime_t mtime;
  // 主端接受新的修改时间时另记本地时刻。
  utime_t local_mtime; // local mtime

  // note: these are currently encoded into a total 16 bits; see
  // encode()/decode() for the weirdness.
  // 对象状态位分别控制可读性、缓存处理和可选元数据的解释。
  typedef enum {
    // 标记数据已丢失，普通读路径需单独处理。
    FLAG_LOST        = 1<<0,
    // 删除占位仍有元数据，但不应当作普通现存对象返回。
    FLAG_WHITEOUT    = 1<<1, // object logically does not exist
    // 缓存层用脏标志跟踪尚需刷回的修改。
    FLAG_DIRTY       = 1<<2, // object has been modified since last flushed or undirtied
    // 标记对象使用 OMAP，独立于其摘要是否有效。
    FLAG_OMAP        = 1<<3, // has (or may have) some/any omap data
    // 数据和 OMAP 两种摘要的有效性彼此独立。
    FLAG_DATA_DIGEST = 1<<4, // has data crc
    FLAG_OMAP_DIGEST = 1<<5, // has omap crc
    // 缓存固定标志限制对象驱逐。
    FLAG_CACHE_PIN   = 1<<6, // pin the object in cache tier
    // 带清单的对象读取时可能需要访问其他目标。
    FLAG_MANIFEST    = 1<<7, // has manifest
    // 保留旧式 TMAP 格式的使用状态。
    FLAG_USES_TMAP   = 1<<8, // deprecated; no longer used
    // 重定向目标已建立引用时，移除映射也要考虑释放引用。
    FLAG_REDIRECT_HAS_REFERENCE = 1<<9, // has reference
  } flag_t;

  // 统一保存可组合的对象状态。
  flag_t flags;

  static std::string get_flag_string(flag_t flags) {
    std::string s;
    std::vector<std::string> sv = get_flag_vector(flags);
    for (auto ss : sv) {
      s += std::string("|") + ss;
    }
    if (s.length())
      return s.substr(1);
    return s;
  }
  static std::vector<std::string> get_flag_vector(flag_t flags) {
    std::vector<std::string> sv;
    if (flags & FLAG_LOST)
      sv.insert(sv.end(), "lost");
    if (flags & FLAG_WHITEOUT)
      sv.insert(sv.end(), "whiteout");
    if (flags & FLAG_DIRTY)
      sv.insert(sv.end(), "dirty");
    if (flags & FLAG_USES_TMAP)
      sv.insert(sv.end(), "uses_tmap");
    if (flags & FLAG_OMAP)
      sv.insert(sv.end(), "omap");
    if (flags & FLAG_DATA_DIGEST)
      sv.insert(sv.end(), "data_digest");
    if (flags & FLAG_OMAP_DIGEST)
      sv.insert(sv.end(), "omap_digest");
    if (flags & FLAG_CACHE_PIN)
      sv.insert(sv.end(), "cache_pin");
    if (flags & FLAG_MANIFEST)
      sv.insert(sv.end(), "manifest");
    if (flags & FLAG_REDIRECT_HAS_REFERENCE)
      sv.insert(sv.end(), "redirect_has_reference");
    return sv;
  }
  std::string get_flag_string() const {
    return get_flag_string(flags);
  }

  // 截断大小以字节计，只有请求序号较新且读区间末端和对象大小都超过请求截断点，才按该点限制读取。
  uint64_t truncate_seq, truncate_size;

  // 观察标记与客户端实体构成联合键，避免不同客户端的同号订阅冲突。
  std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> watchers;

  // opportunistic checksums; may or may not be present
  // 数据摘要只有对应有效位置位时才可使用。
  __u32 data_digest;  ///< data crc32c
  // 键值摘要独立保存，修改 OMAP 后可单独失效。
  __u32 omap_digest;  ///< omap crc32c
  
  // alloc hint attribute
  // 期望对象大小和单次写入量均为字节级分配提示，不代表当前长度。
  uint64_t expected_object_size, expected_write_size;
  // 向存储层传递预期访问模式。
  uint32_t alloc_hint_flags;

  // 当清单标志生效时解释实际重定向或分块目标。
  struct object_manifest_t manifest;

  // 纠删码部分写可能留下不同版本的片，按区内片号保留例外进度。
  std::map<shard_id_t,eversion_t> shard_versions;

  // 头对象生成克隆时复制大小、时间、用户版本、截断和摘要等字段，克隆身份另设。
  void copy_user_bits(const object_info_t& other);

  // 组合查询要求掩码内所有位都已设置。
  bool test_flag(flag_t f) const {
    return (flags & f) == f;
  }
  // 增加对象状态而不影响其他位。
  void set_flag(flag_t f) {
    flags = (flag_t)(flags | f);
  }
  // 撤销选定状态，保留无关能力。
  void clear_flag(flag_t f) {
    flags = (flag_t)(flags & ~f);
  }
  // 读路径据此识别已标记丢失的对象。
  bool is_lost() const {
    return test_flag(FLAG_LOST);
  }
  // 判断当前元数据是否仅用于表达删除。
  bool is_whiteout() const {
    return test_flag(FLAG_WHITEOUT);
  }
  // 判断缓存修改是否仍待刷回。
  bool is_dirty() const {
    return test_flag(FLAG_DIRTY);
  }
  // 检查对象是否标记使用 OMAP。
  bool is_omap() const {
    return test_flag(FLAG_OMAP);
  }
  // 使用数据摘要前先检查有效位。
  bool is_data_digest() const {
    return test_flag(FLAG_DATA_DIGEST);
  }
  // OMAP 摘要是否有效由自己的标志决定。
  bool is_omap_digest() const {
    return test_flag(FLAG_OMAP_DIGEST);
  }
  // 驱逐前检查缓存固定要求。
  bool is_cache_pinned() const {
    return test_flag(FLAG_CACHE_PIN);
  }
  // 判断是否需要进一步解释对象清单。
  bool has_manifest() const {
    return test_flag(FLAG_MANIFEST);
  }
  // 更新数据摘要时同步声明该值有效。
  void set_data_digest(__u32 d) {
    set_flag(FLAG_DATA_DIGEST);
    data_digest = d;
  }
  // 更新键值摘要不改变数据摘要状态。
  void set_omap_digest(__u32 d) {
    set_flag(FLAG_OMAP_DIGEST);
    omap_digest = d;
  }
  // 先撤销数据摘要有效位，再写入无效占位值。
  void clear_data_digest() {
    clear_flag(FLAG_DATA_DIGEST);
    data_digest = -1;
  }
  // 清理 OMAP 摘要时同样撤销有效位并重置数值。
  void clear_omap_digest() {
    clear_flag(FLAG_OMAP_DIGEST);
    omap_digest = -1;
  }
  // 新对象不能继承此前内容的任何摘要。
  void new_object() {
    clear_data_digest();
    clear_omap_digest();
  }

  // 按区内片号取得该分片实际应有的版本。
  eversion_t get_version_for_shard(shard_id_t shard) const {
    auto iter = shard_versions.find(shard);

    // If the shard_versions is not included, then it is the same as this.
    // 没有单独记录时沿用对象版本，不能将缺项解释为零版本。
    if (iter == shard_versions.end()) {
      return version;
    }
    // Otherwise, the shard_versions should be fully populated.
    // 部分写留下单独版本时优先使用该值。
    return iter->second;
  }

  /// the version of each shard of an object of an erasure coded pool; the
  /// shards of every zone have the versions of the first zone's shards
  // 将区内版本表展开成整个池布局中每个绝对片号的版本。
  std::map<shard_id_t, eversion_t> get_shard_versions(
    const pg_pool_t& pool) const {
    std::map<shard_id_t, eversion_t> versions;
    // 遍历所有区域的全部成员位置。
    for (unsigned i = 0; i < pool.get_size(); ++i) {
      const shard_id_t shard(i);
      // 用相对片号查版本，用绝对片号保存结果，使对应位置共享同一版本。
      versions[shard] = get_version_for_shard(pool.get_relative_shard(shard));
    }
    return versions;
  }

  // 编码保留旧定位器和观察者兼容信息，并按特性选择字段布局。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从当前位置恢复对象身份、版本和可选状态。
  void decode(ceph::buffer::list::const_iterator& bl);
  // 完整缓冲区重载从首字节开始解码。
  void decode(const ceph::buffer::list& bl) {
    auto p = std::cbegin(bl);
    decode(p);
  }

  // 外部已有对象键时用最大对象哨兵代替真实身份，沿用统一编码布局。
  void encode_no_oid(ceph::buffer::list& bl, uint64_t features) {
    // TODO: drop soid field and remove the denc no_oid methods
    // 先构造占位对象，临时变量随后接管原始身份。
    auto tmp_oid = hobject_t(hobject_t::get_max());
    // 交换期间本实例的对象名已改变，调用方需避免并发读取该实例。
    tmp_oid.swap(soid);
    // 仍调用完整编码入口，使其他元数据字段保持一致。
    encode(bl, features);
    // 正常编码返回后恢复原始身份。
    soid = tmp_oid;
  }
  // 读取省略身份的格式时先按普通布局解码。
  void decode_no_oid(ceph::buffer::list::const_iterator& bl) {
    decode(bl);
    // 断言占位符确为最大对象，防止误用包含真实身份的格式。
    ceph_assert(soid.is_max());
  }
  // 从完整属性缓冲区读取并校验占位身份。
  void decode_no_oid(const ceph::buffer::list& bl) {
    auto p = std::cbegin(bl);
    decode_no_oid(p);
  }
  // 外层已从存储键得到对象身份时可直接传入补齐。
  void decode_no_oid(const ceph::buffer::list& bl, const hobject_t& _soid) {
    auto p = std::cbegin(bl);
    // 先验证占位，再允许外层身份覆盖。
    decode_no_oid(p);
    soid = _soid;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<object_info_t> generate_test_instances();

  // 初始对象长度、版本和分配提示为零，两种摘要都未生效。
  explicit object_info_t()
    : user_version(0), size(0), flags((flag_t)0),
      truncate_seq(0), truncate_size(0),
      data_digest(-1), omap_digest(-1),
      expected_object_size(0), expected_write_size(0),
      alloc_hint_flags(0)
  {}

  // 已知对象身份时直接绑定，其余字段仍采用未写入的默认状态。
  explicit object_info_t(const hobject_t& s)
    : soid(s),
      user_version(0), size(0), flags((flag_t)0),
      truncate_seq(0), truncate_size(0),
      data_digest(-1), omap_digest(-1),
      expected_object_size(0), expected_write_size(0),
      alloc_hint_flags(0)
  {}

  // 带完整身份的属性可直接解码成对象信息。
  explicit object_info_t(const ceph::buffer::list& bl) {
    decode(bl);
  }

  // 使用外部身份构造时要求缓冲区内原身份已被省略。
  explicit object_info_t(const ceph::buffer::list& bl, const hobject_t& _soid) {
    decode_no_oid(bl);
    // 校验占位符通过后恢复真实对象键。
    soid = _soid;
  }
};
WRITE_CLASS_ENCODER_FEATURES(object_info_t)

std::ostream& operator<<(std::ostream& out, const object_info_t& oi);



// Object recovery
// 恢复计划区分必须传输的数据和目标端能从其他克隆复用的范围。
struct ObjectRecoveryInfo {
  // 标明要补齐的具体对象或快照克隆。
  hobject_t soid;
  // 目标版本供接收端核对本轮恢复内容。
  eversion_t version;
  // 逻辑字节长度可大于实际要传输的区间总长。
  uint64_t size;
  // 单独记录 OMAP 键数，数据长度无法代表键值工作量。
  uint64_t num_omap_keys;
  // 对象元数据随恢复计划传递以重建版本与属性。
  object_info_t oi;
  // 快照共享关系是选择本地克隆来源的依据。
  SnapSet ss;   // only populated if soid is_snap()
  // 从源端复制的字节区间可能不连续。
  interval_set<uint64_t> copy_subset;
  // 按可复用的本地克隆对象分别记录其贡献的字节区间。
  std::map<hobject_t, interval_set<uint64_t>> clone_subset;
  // 标识能否依赖目标端已有对象，影响增量写入和重新创建的选择。
  bool object_exist;

  // 默认假定存在可用基础，缺失记录可推翻这一假设。
  ObjectRecoveryInfo() : size(0), num_omap_keys(0), object_exist(true) { }

  static std::list<ObjectRecoveryInfo> generate_test_instances();
  // 根据接收方能力编码恢复目标和各类数据来源。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 旧布局缺少池信息时可由调用方补充。
  void decode(ceph::buffer::list::const_iterator &bl, int64_t pool = -1);
  std::string fmt_print() const;
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER_FEATURES(ObjectRecoveryInfo)
std::ostream& operator<<(std::ostream& out, const ObjectRecoveryInfo &inf);

// 分段恢复在每轮传输后更新字节和键值游标，两部分可独立结束。
struct ObjectRecoveryProgress {
  // 数据游标表示已推进到的字节位置，并非累计传输量。
  uint64_t data_recovered_to{0};
  // 恢复分段保存首个尚未发送的键，下一段从大于或等于该键的位置继续。
  std::string omap_recovered_to;
  // 首段可附带初始化对象所需的信息。
  bool first{true};
  // 记录数据阶段的完成状态，下面的完成判定另按范围计算。
  bool data_complete{false};
  // 即使对象没有待传字节，也必须确认 OMAP 已经结束。
  bool omap_complete{false};
  // 单独记录恢复错误，调用方不能只凭游标判断操作成功。
  bool error{false};

  // 新任务从首段开始，两个完成标记和错误标记均为假。
  ObjectRecoveryProgress() {}

  // 以计划中最后一个必传区间的末端和 OMAP 是否结束共同判断进度。
  bool is_complete(const ObjectRecoveryInfo& info) const {
    return (data_recovered_to >= (
      // 待复制区间为空时数据门槛为零，不对空集合求末端。
      info.copy_subset.empty() ?
      0 : info.copy_subset.range_end())) &&
      // 只有键值也传完才达到本计划的完成位置。
      omap_complete;
  }

  // 用逻辑长度减数据游标粗估剩余字节，未扣除空洞和可复用区段。
  uint64_t estimate_remaining_data_to_recover(const ObjectRecoveryInfo& info) const {
    // Overestimates in case of clones, but avoids traversing copy_subset
    return info.size - data_recovered_to;
  }

  static std::list<ObjectRecoveryProgress> generate_test_instances();
  // 写出可供对端续传的阶段与游标。
  void encode(ceph::buffer::list &bl) const;
  // 读取上一轮进度以准备下一段。
  void decode(ceph::buffer::list::const_iterator &bl);
  std::ostream &print(std::ostream &out) const;
  std::string fmt_print() const;
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(ObjectRecoveryProgress)
std::ostream& operator<<(std::ostream& out, const ObjectRecoveryProgress &prog);

// 推送回执用对象身份关联发送端已保存的在途进度。
struct PushReplyOp {
  // 同一批回执可按对象分别推进。
  hobject_t soid;

  static std::list<PushReplyOp> generate_test_instances();
  // 回执只需编码对应的对象标识。
  void encode(ceph::buffer::list &bl) const;
  // 解码后由发送端查找相应的推送状态。
  void decode(ceph::buffer::list::const_iterator &bl);
  std::ostream &print(std::ostream &out) const;
  void dump(ceph::Formatter *f) const;

  // 使用 mClock 时按最低代价调度，尽快释放对象或继续下一段。
  uint64_t cost(CephContext *cct) const;
};
WRITE_CLASS_ENCODER(PushReplyOp)
std::ostream& operator<<(std::ostream& out, const PushReplyOp &op);

// 拉取请求将目标计划及已完成位置交给持有数据的分片。
struct PullOp {
  // 指定请求恢复的对象。
  hobject_t soid;

  // 约束源端应准备的版本和字节区间。
  ObjectRecoveryInfo recovery_info;
  // 告知源端从何处继续，避免重复发送已处理部分。
  ObjectRecoveryProgress recovery_progress;

  static std::list<PullOp> generate_test_instances();
  // 编码时向恢复信息传递协商特性。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 解码后可按游标生成下一段推送。
  void decode(ceph::buffer::list::const_iterator &bl);
  std::ostream &print(std::ostream &out) const;
  void dump(ceph::Formatter *f) const;

  // mClock 将估计剩余量限制在一到单次恢复块上限之间。
  uint64_t cost(CephContext *cct) const;
};
WRITE_CLASS_ENCODER_FEATURES(PullOp)
std::ostream& operator<<(std::ostream& out, const PullOp &op);

// 推送消息将本次载荷和传输前后的进度交给恢复接收端。
struct PushOp {
  // 标识本段数据所属的对象或克隆。
  hobject_t soid;
  // 记录源端推送的实际版本。
  eversion_t version;
  // 按下方区间顺序拼接本段对象数据。
  ceph::buffer::list data;
  // 记录每段字节应写回的对象内位置，可包含不连续范围。
  interval_set<uint64_t> data_included;
  // OMAP 头与具体键值分别处理。
  ceph::buffer::list omap_header;
  // 本次恢复分段内包含的键值项。
  std::map<std::string, ceph::buffer::list> omap_entries;
  // 属性集合用于恢复对象元数据。
  std::map<std::string, ceph::buffer::list, std::less<>> attrset;

  // 完整计划界定本段在整个恢复任务中的位置。
  ObjectRecoveryInfo recovery_info;
  // 传输前的游标标明本批从哪里开始。
  ObjectRecoveryProgress before_progress;
  // 本段处理后的游标用于判断继续拉取还是结束。
  ObjectRecoveryProgress after_progress;

  static std::list<PushOp> generate_test_instances();
  // 将数据、区间和两端游标连同恢复计划一起编码。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 接收端从消息恢复载荷及其对应的写入区间。
  void decode(ceph::buffer::list::const_iterator &bl);
  std::ostream &print(std::ostream &out) const;
  void dump(ceph::Formatter *f) const;

  // 按传输区间字节数、OMAP 值长度和每对象固定开销计算队列代价。
  uint64_t cost(CephContext *cct) const;
};
WRITE_CLASS_ENCODER_FEATURES(PushOp)
std::ostream& operator<<(std::ostream& out, const PushOp &op);

/*
 * summarize pg contents for purposes of a scrub
 *
 * If members are added to ScrubMap, make sure to modify swap().
 */
// 校验映射按完整对象身份汇集各分片的检查结果，增量通过版本边界衔接。
struct ScrubMap {
  // 单个对象的校验记录将内容不一致与读取失败分开表达。
  struct object {
    // 保存待比较的对象属性及原始字节值。
    std::map<std::string, ceph::buffer::list, std::less<>> attrs;
    // 记录观察到的对象字节长度。
    uint64_t size;
    // OMAP 与对象数据各有独立摘要。
    __u32 omap_digest;         ///< omap crc32c
    __u32 digest;              ///< data crc32c
    // 增量中的负项要求从旧映射删除该对象。
    bool negative:1;
    // 只有对应存在位置位才可比较摘要值。
    bool digest_present:1;
    bool omap_digest_present:1;
    // 区分数据读取错误与获取对象状态失败。
    bool read_error:1;
    bool stat_error:1;
    // 纠删码片的散列和长度不匹配分别报告。
    bool ec_hash_mismatch:1;
    bool ec_size_mismatch:1;
    // 检出过大的 OMAP 时额外保留键数和值的总字节数。
    bool large_omap_object_found:1;
    uint64_t large_omap_object_key_count = 0;
    uint64_t large_omap_object_value_size = 0;
    // 常规键值容量和键数也按对象累计。
    uint64_t object_omap_bytes = 0;
    uint64_t object_omap_keys = 0;

    // 默认大小未知，摘要尚不可用，检查错误尚未置位。
    object() :
      // Init invalid size so it won't match if we get a stat EIO error
      size(-1), omap_digest(0), digest(0),
      negative(false), digest_present(false), omap_digest_present(false),
      read_error(false), stat_error(false), ec_hash_mismatch(false),
      ec_size_mismatch(false), large_omap_object_found(false) {}

    // 编码该对象的校验依据及失败状态。
    void encode(ceph::buffer::list& bl) const;
    // 恢复单个对象的比较数据。
    void decode(ceph::buffer::list::const_iterator& bl);
    void dump(ceph::Formatter *f) const;
    static std::list<object> generate_test_instances();
  };
  WRITE_CLASS_ENCODER(object)

  // 以对象顺序保存本批校验内容。
  std::map<hobject_t,object> objects;
  // 当前结果已覆盖到的版本。
  eversion_t valid_through;
  // 增量要求基础映射恰好推进到该版本。
  eversion_t incr_since;
  // 记录整批是否发现过大的键值集合。
  bool has_large_omap_object_errors{false};
  // 标记是否带有 OMAP 键信息。
  bool has_omap_keys{false};

  // 先核对版本连续，再删除负项对应的旧对象并覆盖其余更新。
  void merge_incr(const ScrubMap &l);
  // 从指定对象开始清除后缀，包含恰好等于起点的项。
  void clear_from(const hobject_t& start) {
    objects.erase(objects.lower_bound(start), objects.end());
  }
  // 批量补入尚不存在的键，已存在项不会被覆盖。
  void insert(const ScrubMap &r) {
    objects.insert(r.objects.begin(), r.objects.end());
  }
  // 交换结果时一并转移版本范围及 OMAP 状态，保持与对象表匹配。
  void swap(ScrubMap &r) {
    using std::swap;
    swap(objects, r.objects);
    swap(valid_through, r.valid_through);
    swap(incr_since, r.incr_since);
    swap(has_large_omap_object_errors, r.has_large_omap_object_errors);
    swap(has_omap_keys, r.has_omap_keys);
  }

  // 序列化本轮对象检查结果和适用范围。
  void encode(ceph::buffer::list& bl) const;
  // 读取旧格式时可借助外部池号恢复对象身份。
  void decode(ceph::buffer::list::const_iterator& bl, int64_t pool=-1);
  void dump(ceph::Formatter *f) const;
  static std::list<ScrubMap> generate_test_instances();
};
WRITE_CLASS_ENCODER(ScrubMap::object)
WRITE_CLASS_ENCODER(ScrubMap)

// 分步构建校验映射时保存当前对象及其内部扫描位置。
struct ScrubMapBuilder {
  // 深度校验还需要读取内容并计算摘要。
  bool deep = false;
  // 本批待检查的对象按向量顺序处理。
  std::vector<hobject_t> ls;
  // 表示当前对象的元数据阶段是否已完成。
  bool metadata_done = false;
  // 当前对象在待检查向量中的下标。
  size_t pos = 0;
  // 非负值为数据字节位置，负值表示数据扫描结束。
  int64_t data_pos = 0;
  // 记录键值迭代的续读位置。
  std::string omap_pos;
  // 保存本次处理的返回状态。
  int ret = 0;
  // 跨数据分段累积当前对象的摘要。
  ceph::buffer::hash data_hash;  ///< accumulating hash value
  // 键值使用独立的摘要累积值。
  uint32_t omap_hash;
  // 统计当前对象已扫描的键数和字节数。
  uint64_t omap_keys = 0;
  uint64_t omap_bytes = 0;

  // 判断本批是否分配了对象。
  bool empty() {
    return ls.empty();
  }
  // 游标到达向量末尾即表示本批已遍历完。
  bool done() {
    return pos >= ls.size();
  }
  // 以新建状态替换整个构建器，清除批次和游标。
  void reset() {
    *this = ScrubMapBuilder();
  }

  // 用负偏移表示数据阶段已经结束。
  bool data_done() {
    return data_pos < 0;
  }

  // 切到下一对象，同时重置逐对象的阶段和计量状态。
  void next_object() {
    ++pos;
    // 新对象必须重新读取元数据，并从头扫描数据与键值。
    metadata_done = false;
    data_pos = 0;
    omap_pos.clear();
    // 键数和字节数不能累计到下一个对象。
    omap_keys = 0;
    omap_bytes = 0;
  }

  std::string fmt_print() const;

  friend std::ostream& operator<<(std::ostream& out, const ScrubMapBuilder& pos);
};

// 客户端列举观察者时，每项都需要携带实体和对应订阅标记。
struct watch_item_t {
  // 发起订阅的客户端身份。
  entity_name_t name;
  // 同一实体可用不同标记区分订阅。
  uint64_t cookie;
  // 观察者等待超时按秒返回。
  uint32_t timeout_seconds;
  // 保存该订阅关联的网络地址。
  entity_addr_t addr;

  // 默认条目尚未指定订阅标记和超时时间。
  watch_item_t() : cookie(0), timeout_seconds(0) { }
  // 将客户端身份和观察记录合成可返回的一项。
  watch_item_t(entity_name_t name, uint64_t cookie, uint32_t timeout,
     const entity_addr_t& addr)
    : name(name), cookie(cookie), timeout_seconds(timeout),
    addr(addr) { }

  // 按协议特性选择地址编码。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 还原观察者身份及其订阅参数。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<watch_item_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(watch_item_t)

// 跨对象汇集观察者时保留具体对象与订阅的配对关系。
struct obj_watch_item_t {
  // 指明观察者所订阅的对象。
  hobject_t obj;
  // 携带订阅实体、标记和地址等信息。
  watch_item_t wi;
};

/**
 * obj list watch response format
 *
 */
// 单对象观察者列举回复由多个订阅项组成。
struct obj_list_watch_response_t {
  // 允许同一实体的多个订阅分别返回。
  std::list<watch_item_t> entries;

  // 将接收方特性传给各观察者条目的编码。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 解码后可按条目枚举该对象的订阅。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<obj_list_watch_response_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(obj_list_watch_response_t)

/**
 * get internal versions response format
 *
 */
// 内部版本查询按分片返回对象进度，适用于部分写造成的片间差异。
struct internal_versions_v2_response_t {
  // 以分片号为键保存该片应有的内部版本。
  std::map<shard_id_t, eversion_t> shard_versions;

  // 使用独立结构版本封装整张分片版本表。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 一次写出片号与版本的对应关系。
    encode(shard_versions, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本化布局读取回复。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 恢复映射后可按片号核对对象版本。
    decode(shard_versions, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    Formatter::ArraySection svs_section(*f, "shard_versions");
    for (const auto& [key, value] : shard_versions) {
      Formatter::ObjectSection sv_section(*f, "shard_version");
      key.dump(f);
      value.dump(f);
    }
  }
};
WRITE_CLASS_ENCODER(internal_versions_v2_response_t)

// 列举快照时用一条记录描述一个克隆及其共享空间。
struct clone_info {
  // 标识克隆，头对象使用无快照哨兵。
  snapid_t cloneid;
  // 保存能从该克隆读取的快照编号。
  std::vector<snapid_t> snaps;  // ascending
  // 按字节偏移和长度列出与较新版本共享的区间。
  std::vector< std::pair<uint64_t,uint64_t> > overlap;
  // 克隆自身的逻辑长度以字节计。
  uint64_t size;

  // 默认采用头对象标识，初始大小为零。
  clone_info() : cloneid(CEPH_NOSNAP), size(0) {}

  // 写出克隆编号、覆盖快照和范围信息。
  void encode(ceph::buffer::list& bl) const;
  // 还原单个克隆的大小及重叠关系。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<clone_info> generate_test_instances();
};
WRITE_CLASS_ENCODER(clone_info)

/**
 * obj list snaps response format
 *
 */
// 快照列举回复同时描述对象版本链和本次快照序列。
struct obj_list_snap_response_t {
  // 按克隆组织结果，单个克隆可对应多个快照。
  std::vector<clone_info> clones;   // ascending
  // 标明返回的克隆关系对应哪个快照序列。
  snapid_t seq;

  // 将克隆列表与快照序列一起编码。
  void encode(ceph::buffer::list& bl) const;
  // 从同一回复恢复快照序列和各个克隆。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<obj_list_snap_response_t> generate_test_instances();
};

WRITE_CLASS_ENCODER(obj_list_snap_response_t)

// PromoteCounter

// 缓存提升按尝试数、完成对象数和字节量分别做原子统计。
struct PromoteCounter {
  // 即使最终没有完成提升也可以记录一次尝试。
  std::atomic<unsigned long long>  attempts{0};
  // 已完成的对象单独计数。
  std::atomic<unsigned long long>  objects{0};
  // 按完成时传入的对象大小累计字节数。
  std::atomic<unsigned long long>  bytes{0};

  // 发起提升时只增加尝试次数。
  void attempt() {
    attempts++;
  }

  // 完成后分别更新对象数与字节量，两次原子更新不构成联合快照。
  void finish(uint64_t size) {
    objects++;
    bytes += size;
  }

  // 将三个计数分别读入输出参数，再把历史贡献降为一半。
  void sample_and_attenuate(uint64_t *a, uint64_t *o, uint64_t *b) {
    // 分次读取允许并发更新穿插，结果仅适合估计近期负载。
    *a = attempts;
    *o = objects;
    *b = bytes;
    // 回写折半值与前面的读取不是一次原子读改写，期间的增量可能被覆盖。
    attempts = *a / 2;
    objects = *o / 2;
    bytes = *b / 2;
  }
};

// 保存各池随映射变化的 PG 数，供追溯分裂、合并和删除。
struct pool_pg_num_history_t {
  /// last epoch updated
  // 记录这份历史已经更新到的纪元。
  epoch_t epoch = 0;
  /// poolid -> epoch -> pg_num
  // 先按池定位，再按变更纪元查找当时生效的 PG 数。
  std::map<int64_t, std::map<epoch_t,uint32_t>> pg_nums;
  /// pair(epoch, poolid)
  // 删除记录按纪元优先排列，便于从最早删除事件开始裁剪。
  std::set<std::pair<epoch_t,int64_t>> deleted_pools;

  // 同一池在同一纪元再次登记时以最后给出的规模为准。
  void log_pg_num_change(epoch_t epoch, int64_t pool, uint32_t pg_num) {
    pg_nums[pool][epoch] = pg_num;
  }
  // 先登记删除事件，仍需追溯旧映射时保留该池历史。
  void log_pool_delete(epoch_t epoch, int64_t pool) {
    deleted_pools.insert(std::make_pair(epoch, pool));
  }

  /// prune history based on oldest osdmap epoch in the cluster
  // 清理早于最老映射的已删除池，其他池还保留边界前最近一次规模记录。
  void prune(epoch_t oldest_epoch);

  // 持久化进度、规模变化和待清理的删除事件。
  void encode(ceph::buffer::list& bl) const;
  // 恢复后可从已记录纪元继续更新历史。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<pool_pg_num_history_t> generate_test_instances();
  friend std::ostream& operator<<(std::ostream& out, const pool_pg_num_history_t& h);
};
WRITE_CLASS_ENCODER(pool_pg_num_history_t)

// prefix pgmeta_oid keys with _ so that PGLog::read_log_and_missing() can
// easily skip them
// PG 元数据对象通过独立键保存结构版本、基础摘要和可分开更新的信息。
static const std::string_view infover_key = "_infover";
// 基础摘要不重复保存已清除的快照区间。
static const std::string_view info_key = "_info";
// 历史映射区间和已清除的快照可能较大，按需单独写入。
static const std::string_view biginfo_key = "_biginfo";
// PG 所在的映射纪元可独立更新。
static const std::string_view epoch_key = "_epoch";
// 快速记录仅在更新版本严格领先时才可覆盖基础摘要。
static const std::string_view fastinfo_key = "_fastinfo";

// 初始化 PG 元数据时写入当前磁盘结构版本。
static const __u8 pg_latest_struct_v = 10;
// v10 is the new past_intervals encoding
// v9 was fastinfo_key addition
// v8 was the move to a per-pg pgmeta object
// v7 was SnapMapper addition in 86658392516d5175b2756659ef7ffaaf95b0f8ad
// (first appeared in cuttlefish).
// 读取路径以兼容版本判断是否支持既有布局。
static const __u8 pg_compat_struct_v = 10;

// 准备事务所需的键值及待删键，只有快速记录能完整重现新摘要时才省去全量写入。
int prepare_info_keymap(
  CephContext* cct,
  std::map<std::string,ceph::buffer::list> *km,
  std::string *key_to_remove,
  epoch_t epoch,
  pg_info_t &info,
  pg_info_t &last_written_info,
  PastIntervals &past_intervals,
  bool dirty_big_info,
  bool dirty_epoch,
  bool try_fast_info,
  PerfCounters *logger = nullptr,
  DoutPrefixProvider *dpp = nullptr);

namespace ceph::os {
  class Transaction;
};

// 在调用方事务中按分片标识和分裂位数创建集合，提交由外层负责。
void create_pg_collection(
  ceph::os::Transaction& t, spg_t pgid, int bits);

// 在事务中初始化 PG 元数据对象和布局版本，有池配置时还提供对象数提示。
void init_pg_ondisk(
  ceph::os::Transaction& t, spg_t pgid, const pg_pool_t *pool);

// filter for pg listings
// PG 列举通过过滤器选择要读取的属性和允许返回的对象。
class PGLSFilter {
  // 保留过滤器使用的 Ceph 上下文指针。
  CephContext* cct;
protected:
  // 派生类从请求参数中取得需要读取的属性名。
  std::string xattr;
public:
  // 创建过滤器后仍需解析请求携带的参数。
  PGLSFilter();
  // 允许通过基类指针释放具体过滤器。
  virtual ~PGLSFilter();
  // 根据候选对象及其属性内容判断是否保留这一项。
  virtual bool filter(const hobject_t &obj,
                      const ceph::buffer::list& xattr_data) const = 0;

  /**
   * Arguments passed from the RADOS client.  Implementations must
   * handle any encoding errors, and return an appropriate error code,
   * or 0 on valid input.
   */
  // 从迭代器读取过滤条件，参数无效时由实现返回错误码。
  virtual int init(ceph::buffer::list::const_iterator &params) = 0;

  /**
   * xattr key, or empty string.  If non-empty, this xattr will be fetched
   * and the value passed into ::filter
   */
  // 由列举路径查询需要预取的属性名称。
  virtual const std::string& get_xattr() const { return xattr; }

  /**
   * If true, objects without the named xattr (if xattr name is not empty)
   * will be rejected without calling ::filter
   */
  // 指定属性名而对象缺少该属性时，默认直接排除对象，不再调用过滤函数。
  virtual bool reject_empty_xattr() const { return true; }
};

// 简单过滤器逐字节比较指定扩展属性与请求给出的值。
class PGLSPlainFilter : public PGLSFilter {
  // 保存待匹配的完整属性值，比较时显式使用长度。
  std::string val;
public:
  // 依次解码属性名和值，缓冲区解析失败返回参数错误。
  int init(ceph::buffer::list::const_iterator &params) override;
  ~PGLSPlainFilter() override {}
  // 只有属性字节内容与期望值完全一致才返回真。
  bool filter(const hobject_t& obj,
              const ceph::buffer::list& xattr_data) const override;
};

// alias name for this structure:
// 该别名按对象关联两个可独立缺省的数值，与按版本维护的恢复缺失表不同。
using missing_map_t = std::map<hobject_t,
  std::pair<std::optional<uint32_t>,
    std::optional<uint32_t>>>;

/**
 * op_queue_type_t
 *
 * Supported op queue types
 */
// 请求队列可选择加权优先级、时钟调度或优先级队列。
enum class op_queue_type_t : uint8_t {
  WeightedPriorityQueue = 0,
  mClockScheduler,
  PrioritizedQueue
};
std::string_view get_op_queue_type_name(const op_queue_type_t &q);
// 按配置名解析队列类型，无法识别时用空可选值报告。
std::optional<op_queue_type_t> get_op_queue_type_by_name(
  const std::string_view &s);

#ifdef WITH_CRIMSON
#include <fmt/format.h>

namespace fmt {

template <>
struct formatter<scrub_level_t> {
  constexpr auto parse(format_parse_context& ctx) {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(scrub_level_t level,
              FormatContext& ctx) const {
    using T = scrub_level_t;

    switch (level) {
      case T::shallow:
        return format_to(ctx.out(), "shallow");
      case T::deep:
        return format_to(ctx.out(), "deep");
    }

    return format_to(ctx.out(), "unknown");
  }
};

} // namespace fmt
#endif
#endif
