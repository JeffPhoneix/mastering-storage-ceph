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

#ifndef __CEPH_OS_HOBJECT_H
#define __CEPH_OS_HOBJECT_H

#include <fmt/compile.h>
#include <fmt/format.h>

#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "json_spirit/json_spirit_value.h"
#include "include/ceph_assert.h"   // spirit clobbers it!
#include "include/encoding.h"
#include "include/object.h" // for object_t
#include "include/shard_id.h"
#include "include/types.h" // for version_t

#include "reverse.h"

#include <cstdint>
#include <iosfwd>
#include <set>
#include <string>

namespace ceph {
  class Formatter;
}

#ifndef UINT64_MAX
#define UINT64_MAX (18446744073709551615ULL)
#endif
#ifndef INT64_MIN
#define INT64_MIN ((int64_t)0x8000000000000000ll)
#endif

// 将对象名、定位键、快照和放置域合成有序标识，供日志和对象索引共用。
struct hobject_t {
public:
  // 元数据池占用负一，与普通池和临时池区分。
  static const int64_t POOL_META = -1;
  // 临时池从负二向更小的编号分配。
  static const int64_t POOL_TEMP_START = -2; // and then negative

  // 单看编号范围也会命中最小哨兵，判断实际对象要用实例方法。
  static bool is_temp_pool(int64_t pool) {
    return pool <= POOL_TEMP_START;
  }
  // 用负二减去原编号，重复映射一次即可还原普通池号。
  static int64_t get_temp_pool(int64_t pool) {
    return POOL_TEMP_START - pool;
  }
  // 只有保留编号负一代表元数据池。
  static bool is_meta_pool(int64_t pool) {
    return pool == POOL_META;
  }
  // 将临时对象归回原池，其他池号维持原值。
  static int64_t get_logical_pool(int64_t pool) {
    if (is_temp_pool(pool))
      return get_temp_pool(pool);  // it's reversible
    else
      return pool;
  }

public:
  // 对象名也充当未指定定位键时的比较键。
  object_t oid;
  // 区分快照副本、当前版本和快照目录。
  snapid_t snap;
private:
  // 保留原始放置哈希，低位用于匹配归属。
  uint32_t hash;
  // 最大哨兵通过独立标志排在所有普通对象之后。
  bool max;
  // 按十六进制位倒序的缓存用于快照映射文本键。
  uint32_t nibblewise_key_cache;
  // 按位倒序的缓存参与有序比较，使相同低位前缀的对象相邻。
  uint32_t hash_reverse_bits;
public:
  // 有符号池号同时容纳内部保留编号和最小哨兵。
  int64_t pool;
  // 同一池内可用命名空间隔离同名对象。
  std::string nspace;

private:
  // 空串表示沿用对象名，编码时不必再保存一份相同内容。
  std::string key;

  // 用专用标签触发最大哨兵的构造或赋值。
  class hobject_t_max {};

public:
  // 返回实际保存的定位键，可能为空。
  const std::string& get_key() const {
    return key;
  }

  // 设键前须先确定对象名，才能识别可省略的重复值。
  void set_key(const std::string& key_) {
    // 显式指定对象名作为定位键与省略定位键采用同一表示。
    if (key_ == oid.name)
      key.clear();
    else
      key = key_;
  }

  // 生成以点分隔的快照映射键主体。
  std::string to_str() const;
  
  // 返回未反转的哈希，供放置和低位匹配使用。
  uint32_t get_hash() const { 
    return hash;
  }
  // 更新原始哈希时同步刷新两种排序表示。
  void set_hash(uint32_t value) { 
    hash = value;
    // 避免后续文本键和有序比较仍引用旧哈希。
    build_hash_cache();
  }

  // 只比较指定数量的低位，零位时不限制哈希。
  static bool match_hash(uint32_t to_check, uint32_t bits, uint32_t match) {
    return (match & ~((~0)<<bits)) == (to_check & ~((~0)<<bits));
  }
  // 用当前对象的原始哈希检查给定匹配模式。
  bool match(uint32_t bits, uint32_t match) const {
    return match_hash(hash, bits, match);
  }

  // 最小哨兵也落在负数区间，须显式排除。
  bool is_temp() const {
    return is_temp_pool(pool) && pool != INT64_MIN;
  }
  // 根据保留池号识别元数据对象。
  bool is_meta() const {
    return is_meta_pool(pool);
  }
  // 以当前池号求对应的逻辑池号。
  int64_t get_logical_pool() const {
    return get_logical_pool(pool);
  }

  // 默认值构成排序下界，零快照和零哈希与最小值检查一致。
  hobject_t() : snap(0), hash(0), max(false), pool(INT64_MIN) {
    // 即使只是边界对象也要初始化排序缓存。
    build_hash_cache();
  }

  // 复制和移动均连同原始哈希及两份缓存一起传递。
  hobject_t(const hobject_t &rhs) = default;
  hobject_t(hobject_t &&rhs) = default;
  // 先构造规范下界，再仅置最大标志。
  hobject_t(hobject_t_max &&singleton) : hobject_t() {
    max = true;
  }
  // 普通赋值同步替换标识字段与派生缓存。
  hobject_t &operator=(const hobject_t &rhs) = default;
  hobject_t &operator=(hobject_t &&rhs) = default;
  // 从标签赋值时先消除旧对象名、池号和哈希。
  hobject_t &operator=(hobject_t_max &&singleton) {
    *this = hobject_t();
    max = true;
    return *this;
  }

  // maximum sorted value.
  // 返回构造标签，检查已有对象是否为上界应调用最大值谓词。
  static hobject_t_max get_max() {
    return hobject_t_max();
  }

  // 从完整放置信息构造对象，直接使用调用方计算的哈希。
  hobject_t(const object_t& oid, const std::string& key, snapid_t snap,
            uint32_t hash, int64_t pool, const std::string& nspace)
    : oid(oid), snap(snap), hash(hash), max(false),
      pool(pool), nspace(nspace),
      key(oid.name == key ? std::string() : key) {
    // 定位键与名称相同时已折叠为空串，再从原始哈希生成排序键。
    build_hash_cache();
  }

  // 从带快照的对象沿用名称和快照号，补入池与命名空间。
  hobject_t(const sobject_t &soid, const std::string &key, uint32_t hash,
	    int64_t pool, const std::string& nspace)
    : oid(soid.oid), snap(soid.snap), hash(hash), max(false),
      pool(pool), nspace(nspace),
      key(soid.oid.name == key ? std::string() : key) {
    // 初始化两种索引使用的反转表示。
    build_hash_cache();
  }

  // used by Crimson
  // 此入口把传入字符串当作对象名，哈希参数已经按位反转。
  hobject_t(const std::string &key, snapid_t snap, uint32_t reversed_hash,
            int64_t pool, const std::string& nspace)
    : oid(key), snap(snap), max(false), pool(pool), nspace(nspace) {
    // 通过逆变换恢复原始哈希，同时补齐另一种缓存。
    set_bitwise_key_u32(reversed_hash);
  }

  /// @return min hobject_t ret s.t. ret.hash == this->hash
  // 取同池同哈希范围的起点，清空名称、定位键和快照等后续排序字段。
  hobject_t get_boundary() const {
    // 最大哨兵没有可展开的普通哈希范围。
    if (is_max())
      return *this;
    hobject_t ret;
    // 复用设置接口，确保边界对象的排序键与原对象一致。
    ret.set_hash(hash);
    ret.pool = pool;
    return ret;
  }

  /// @return min hobject_t ret s.t. ret.get_head() == get_head()
  // 只把快照号降到零，供缺失对象索引定位这一组版本的开头。
  hobject_t get_object_boundary() const {
    // 避免修改最大哨兵的规范表示。
    if (is_max())
      return *this;
    hobject_t ret = *this;
    ret.snap = 0;
    return ret;
  }

  /// @return max hobject_t ret s.t. ret.get_head() == get_head()
  // 取同一对象所有版本的上边界。
  hobject_t get_max_object_boundary() const {
    // 已到全局上界时直接保留哨兵。
    if (is_max())
      return *this;
    // CEPH_SNAPDIR happens to sort above HEAD and MAX_SNAP and is no longer used
    // for actual objects
    // 借用排在当前版本之后的快照目录编号作范围终点。
    return get_snapdir();
  }

  /// @return head version of this hobject_t
  // 在副本上换成当前版本号，原标识仍可用于查询快照。
  hobject_t get_head() const {
    hobject_t ret(*this);
    ret.snap = CEPH_NOSNAP;
    return ret;
  }

  /// @return snapdir version of this hobject_t
  // 保留对象放置信息，只切换为快照目录编号。
  hobject_t get_snapdir() const {
    hobject_t ret(*this);
    ret.snap = CEPH_SNAPDIR;
    return ret;
  }

  /// @return true if object is snapdir
  // 检查快照号是否为目录保留值。
  bool is_snapdir() const {
    return snap == CEPH_SNAPDIR;
  }

  /// @return true if object is head
  // 当前可写版本使用无快照标记。
  bool is_head() const {
    return snap == CEPH_NOSNAP;
  }

  /// @return true if object is neither head nor snapdir nor max
  // 排除最大值和两个特殊快照号，此处未另行排除最小值。
  bool is_snap() const {
    return !is_max() && !is_head() && !is_snapdir();
  }

  /// @return true iff the object should have a snapset in it's attrs
  // 当前版本或历史快照目录才是快照集合属性的承载位置。
  bool has_snapset() const {
    return is_head() || is_snapdir();
  }

  /* Do not use when a particular hash function is needed */
  // 简化入口使用元数据池和标准散列，指定放置算法的路径需传入既有哈希。
  explicit hobject_t(const sobject_t &o) :
    oid(o.oid), snap(o.snap), max(false), pool(POOL_META) {
    set_hash(std::hash<sobject_t>()(o));
  }

  // 置位时同时校验其余字段与规范上界一致。
  bool is_max() const {
    ceph_assert(!max || (*this == hobject_t(hobject_t::get_max())));
    return max;
  }
  // 按默认构造的四个标量识别下界，不逐一检查字符串。
  bool is_min() const {
    // this needs to match how it's constructed
    return snap == 0 &&
	   hash == 0 &&
	   !max &&
	   pool == INT64_MIN;
  }

  // 逐位颠倒三十二位哈希，同一变换也可还原原值。
  static uint32_t _reverse_bits(uint32_t v) {
    return reverse_bits(v);
  }
  // 只调换十六进制数位顺序，每组四位内部保持原样。
  static uint32_t _reverse_nibbles(uint32_t retval) {
    return reverse_nibbles(retval);
  }

  /**
   * Returns set S of strings such that for any object
   * h where h.match(bits, mask), there is some string
   * s \f$\in\f$ S such that s is a prefix of h.to_str().
   * Furthermore, for any s \f$\in\f$ S, s is a prefix of
   * h.str() implies that h.match(bits, mask).
   */
  // 为给定池和低位模式枚举完整十六进制前缀，供快照映射筛选键。
  static std::set<std::string> get_prefixes(
    uint32_t bits,
    uint32_t mask,
    int64_t pool);

  // filestore nibble-based key
  // 窄接口无法表示超出普通哈希范围的最大哨兵。
  uint32_t get_nibblewise_key_u32() const {
    ceph_assert(!max);
    return nibblewise_key_cache;
  }
  // 扩到六十四位后用二的三十二次方表示最大值。
  uint64_t get_nibblewise_key() const {
    return max ? 0x100000000ull : nibblewise_key_cache;
  }

  // newer bit-reversed key
  // 取普通对象的逐位反转值，调用前须排除最大哨兵。
  uint32_t get_bitwise_key_u32() const {
    ceph_assert(!max);
    return hash_reverse_bits;
  }
  // 有序比较使用宽值，让最大标记排在所有三十二位键之后。
  uint64_t get_bitwise_key() const {
    return max ? 0x100000000ull : hash_reverse_bits;
  }

  // please remember to update set_bitwise_key_u32() also
  // once you change build_hash_cache()
  // 从同一个原始哈希生成两份用途不同的索引键。
  void build_hash_cache() {
    nibblewise_key_cache = _reverse_nibbles(hash);
    hash_reverse_bits = _reverse_bits(hash);
  }
  // 输入已经是按位倒序的排序键，先恢复放置哈希。
  void set_bitwise_key_u32(uint32_t value) {
    hash = _reverse_bits(value);
    // below is identical to build_hash_cache() and shall be
    // updated correspondingly if you change build_hash_cache() 
    // 十六进制位缓存仍需从原始哈希计算。
    nibblewise_key_cache = _reverse_nibbles(hash);
    // 原输入可直接复用，避免重复反转。
    hash_reverse_bits = value;
  }

  // 显式定位键优先，为空时借用对象名参与比较。
  const std::string& get_effective_key() const {
    if (key.length())
      return key;
    return oid.name;
  }

  // 在对应临时池中创建同哈希的当前版本，不沿用原命名空间。
  hobject_t make_temp_hobject(const std::string& name) const {
    return hobject_t(object_t(name), "", CEPH_NOSNAP,
		     hash,
		     get_temp_pool(pool),
		     "");
  }

  // 连同快照、池和两份派生键交换完整标识。
  void swap(hobject_t &o) {
    hobject_t temp(o);
    o = (*this);
    (*this) = temp;
  }

  // 返回对象持有的命名空间引用。
  const std::string &get_namespace() const {
    return nspace;
  }

  /**
   * PG_LOCAL_NS
   *
   * Used exclusively by crimson at this time.
   *
   * Namespace for objects maintained by the local pg instantiation updated
   * independently of the pg log.  librados IO to this namespace should fail.
   * Listing operations related to pg objects should exclude objects in this
   * namespace along with temp objects, ec rollback objects, and the pg
   * meta object. Such operations include:
   * - scrub
   * - backfill
   * - pgls
   * See crimson/osd/pg_backend PGBackend::list_objects
   */
  // 保留给本地归置组独立维护的对象，客户端请求和普通枚举需识别它。
  static constexpr std::string_view INTERNAL_PG_LOCAL_NS = ".internal_pg_local";
  // 仅按命名空间判定，供枚举路径跳过内部对象。
  bool is_internal_pg_local() const {
    return nspace == INTERNAL_PG_LOCAL_NS;
  }

  bool parse(const std::string& s);

  // 将原始标识追加到缓冲链，派生排序键不占编码空间。
  void encode(ceph::buffer::list& bl) const;
  // 按记录版本读取字段并重建排序缓存。
  void decode(ceph::bufferlist::const_iterator& bl);
  void decode(json_spirit::Value& v);
  void dump(ceph::Formatter *f) const;
  static std::list<hobject_t> generate_test_instances();
  // 整数比较接口与下方三路比较遵循相同的字段次序。
  friend int cmp(const hobject_t& l, const hobject_t& r);
  // 按首个不同字段决定次序，使同一对象的多个快照连续排列。
  constexpr auto operator<=>(const hobject_t &rhs) const noexcept {
    // 最大标志优先于池号，规范上界即使持有最小池号也排在最后。
    auto cmp = max <=> rhs.max;
    if (cmp != 0) return cmp;
    // 池号不同即可确定顺序，后续只比较同池对象。
    cmp = pool <=> rhs.pool;
    if (cmp != 0) return cmp;
    // 使用逐位反转值，让原哈希低位优先参与排序。
    cmp = get_bitwise_key() <=> rhs.get_bitwise_key();
    if (cmp != 0) return cmp;
    // 哈希相同再按命名空间分组。
    cmp = nspace <=> rhs.nspace;
    if (cmp != 0) return cmp;
    // 两边都省略定位键时，直接比较对象名即可。
    if (!(get_key().empty() && rhs.get_key().empty())) {
      // 只有一边省略时要用该侧对象名补足比较键。
      cmp = get_effective_key() <=> rhs.get_effective_key();
      if (cmp != 0) return cmp;
    }
    // 相同定位键仍可能对应不同对象名。
    cmp = oid <=> rhs.oid;
    if (cmp != 0) return cmp;
    // 最后按快照号排列同名对象的版本。
    return snap <=> rhs.snap;
  }
  // 相等与排序等价共用判定，避免两套规则分歧。
  constexpr bool operator==(const hobject_t& rhs) const noexcept {
    return operator<=>(rhs) == 0;
  }
  friend struct ghobject_t;
  friend struct test_hobject_fmt_t;
};
// 接入通用编解码重载，供归置组日志等外层记录嵌套使用。
WRITE_CLASS_ENCODER(hobject_t)

namespace std {
// 无序容器只用原哈希和快照号选桶，碰撞后仍需比较完整标识。
template<> struct hash<hobject_t> {
  size_t operator()(const hobject_t &r) const {
    static rjhash<uint64_t> RJ;
    return RJ(r.get_hash() ^ r.snap);
  }
};
} // namespace std

namespace fmt {
template <>
struct formatter<hobject_t> {

  template <typename FormatContext>
  static inline auto
  append_sanitized(FormatContext& ctx, const std::string& in, int sep = 0)
  {
    for (const auto i : in) {
      if (i == '%' || i == ':' || i == '/' || i < 32 || i >= 127) {
	fmt::format_to(
	    ctx.out(), FMT_COMPILE("%{:02x}"), static_cast<unsigned char>(i));
      } else {
	fmt::format_to(ctx.out(), FMT_COMPILE("{:c}"), i);
      }
    }
    if (sep) {
      fmt::format_to(
	  ctx.out(), FMT_COMPILE("{:c}"), sep);
    }
    return ctx.out();
  }

  constexpr auto parse(format_parse_context& ctx) const { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const hobject_t& ho, FormatContext& ctx) const
  {
    if (ho == hobject_t{}) {
      return fmt::format_to(ctx.out(), "MIN");
    }

    if (ho.is_max()) {
      return fmt::format_to(ctx.out(), "MAX");
    }

    fmt::format_to(
	ctx.out(), FMT_COMPILE("{}:{:08x}:"), static_cast<uint64_t>(ho.pool),
	ho.get_bitwise_key_u32());
    append_sanitized(ctx, ho.nspace, ':');
    append_sanitized(ctx, ho.get_key(), ':');
    append_sanitized(ctx, ho.oid.name);
    return fmt::format_to(ctx.out(), FMT_COMPILE(":{}"), ho.snap);
  }
};
}  // namespace fmt


std::ostream& operator<<(std::ostream& out, const hobject_t& o);

// 将编译期失败推迟到具体的异类比较被实例化时。
template <typename T>
struct always_false {
  using value = std::false_type;
};

// 拒绝把普通标识与最大值构造标签直接判等。
template <typename T>
inline bool operator==(const hobject_t &lhs, const T&) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return lhs.is_max();
}
// 交换操作数也触发相同的编译期约束。
template <typename T>
inline bool operator==(const T&, const hobject_t &rhs) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return rhs.is_max();
}
// 不等比较同样要求两侧都是实际对象标识。
template <typename T>
inline bool operator!=(const hobject_t &lhs, const T&) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return !lhs.is_max();
}
// 防止标签作为左操作数绕过类型检查。
template <typename T>
inline bool operator!=(const T&, const hobject_t &rhs) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return !rhs.is_max();
}

// 返回负数、零或正数，表示两个完整标识的顺序。
extern int cmp(const hobject_t& l, const hobject_t& r);
// 拒绝用构造标签作为整数比较的右参数。
template <typename T>
static inline int cmp(const hobject_t &l, const T&) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return l.is_max() ? 0 : -1;
}
// 左参数同样必须先构造成对象标识。
template <typename T>
static inline int cmp(const T&, const hobject_t&r) {
  static_assert(always_false<T>::value::value, "Do not compare to get_max()");
  return r.is_max() ? 0 : 1;
}



// 代号沿用版本号类型，区分同一对象的存储实例。
typedef version_t gen_t;

// 在逻辑对象外再区分分片和代号，供对象存储层寻址。
struct ghobject_t {
  // 代号全一表示没有指定额外代次。
  static const gen_t NO_GEN = UINT64_MAX;

  // 外层上界标志独立于内层对象的最大标志。
  bool max = false;
  // 未指定分片时使用专用哨兵，零仍是有效分片号。
  shard_id_t shard_id = shard_id_t::NO_SHARD;
  // 内层标识保留对象放置和快照信息。
  hobject_t hobj;
  // 默认实例没有附加代号。
  gen_t generation = NO_GEN;

  // 默认字段组合也是外层范围的最小边界。
  ghobject_t() = default;

  // 仅包装逻辑标识，分片和代号保持缺省。
  explicit ghobject_t(const hobject_t &obj)
    : hobj(obj) {}

  // 纠删码事务传入目标分片和代号以区分实际存储对象。
  ghobject_t(const hobject_t &obj, gen_t gen, shard_id_t shard)
    : shard_id(shard),
      hobj(obj),
      generation(gen) {}

  // used by Crimson
  // 从已排序的哈希键构造分片对象，由内层还原原始哈希。
  ghobject_t(shard_id_t shard, int64_t pool, uint32_t reversed_hash,
             const std::string& nspace, const std::string& oid,
             snapid_t snap, gen_t gen)
    : shard_id(shard),
      hobj(oid, snap, reversed_hash, pool, nspace),
      generation(gen) {}

  // 以空对象名、当前版本和指定哈希构造归置组元数据键。
  static ghobject_t make_pgmeta(int64_t pool, uint32_t hash, shard_id_t shard) {
    hobject_t h(object_t(), std::string(), CEPH_NOSNAP, hash, pool, std::string());
    return ghobject_t(h, NO_GEN, shard);
  }
  // 同时要求非负池和空名称，避免把默认下界当成元数据。
  bool is_pgmeta() const {
    // make sure we are distinct from hobject_t(), which has pool INT64_MIN
    return hobj.pool >= 0 && hobj.oid.name.empty();
  }

  // 分片和代次不影响本地命名空间判定。
  bool is_internal_pg_local() const {
    return hobj.is_internal_pg_local();
  }

  /**
   * SNAPMAPPER_OID, make_snapmapper, is_snapmapper
   *
   * Used exclusively by crimson at this time.
   * 
   * Unlike classic, crimson uses a snap mapper object for each pg.
   * The snapmapper object provides an index for efficient trimming of clones as
   * snapshots are removed.
   *
   * As with the pgmeta object, we pin the hash to the pg hash.
   */
  // 本地快照索引使用固定名称，由池、哈希和分片区分归属。
  static constexpr std::string_view SNAPMAPPER_OID = "snapmapper";
  // 将快照索引放入内部命名空间，沿用归置组哈希。
  static ghobject_t make_snapmapper(
    int64_t pool, uint32_t hash, shard_id_t shard) {
    hobject_t h(object_t(SNAPMAPPER_OID), std::string(),
		CEPH_NOSNAP, hash, pool,
		std::string(hobject_t::INTERNAL_PG_LOCAL_NS));
    return ghobject_t(h, NO_GEN, shard);
  }

  // 归属判断只依赖内层放置哈希的低位。
  bool match(uint32_t bits, uint32_t match) const {
    return hobj.match_hash(hobj.hash, bits, match);
  }
  /// @return min ghobject_t ret s.t. ret.hash == this->hash
  // 构造同分片同池同哈希的边界，其余字段使用默认值。
  ghobject_t get_boundary() const {
    // 内层已经是最大值时保留原有的外层信息。
    if (hobj.is_max())
      return *this;
    ghobject_t ret;
    // 重新建立哈希缓存并沿用分片和池号。
    ret.hobj.set_hash(hobj.hash);
    ret.shard_id = shard_id;
    ret.hobj.pool = hobj.pool;
    return ret;
  }
  // 转发内层窄键访问，最大值不适用。
  uint32_t get_nibblewise_key_u32() const {
    return hobj.get_nibblewise_key_u32();
  }
  // 返回类型只有三十二位，内层最大值的额外高位会被截去。
  uint32_t get_nibblewise_key() const {
    return hobj.get_nibblewise_key();
  }

  // 两个扩展字段均缺省时可只看内层标识来描述普通对象。
  bool is_degenerate() const {
    return generation == NO_GEN && shard_id == shard_id_t::NO_SHARD;
  }

  // 检查是否省略代号，与是否指定分片无关。
  bool is_no_gen() const {
    return generation == NO_GEN;
  }

  // 检查是否使用无分片标记。
  bool is_no_shard() const {
    return shard_id == shard_id_t::NO_SHARD;
  }

  // 只改变存储分片，不重新计算内层哈希。
  void set_shard(shard_id_t s) {
    shard_id = s;
  }

  bool parse(const std::string& s);

  // maximum sorted value.
  // 同时设置两层最大标志，保证取出内层仍是上界。
  static ghobject_t get_max() {
    ghobject_t h;
    h.max = true;
    h.hobj = hobject_t::get_max();  // so that is_max() => hobj.is_max()
    return h;
  }
  // 只检查外层标志，内层最大值本身不能推出外层最大。
  bool is_max() const {
    return max;
  }
  // 与完整默认对象比较，分片和代号也须匹配。
  bool is_min() const {
    return *this == ghobject_t();
  }

  // 将分片、代号和内层对象作为整体互换。
  void swap(ghobject_t &o) {
    ghobject_t temp(o);
    o = (*this);
    (*this) = temp;
  }

  // 使用单一版本头编码内外字段。
  void encode(ceph::buffer::list& bl) const;
  // 兼容缺少分片、代号或外层最大标志的旧记录。
  void decode(ceph::buffer::list::const_iterator& bl);
  void decode(json_spirit::Value& v);
  // 计算当前版本占用的字节数，包含记录头和字符串长度。
  size_t encoded_size() const;
  void dump(ceph::Formatter *f) const;
  static std::list<ghobject_t> generate_test_instances();
  // 兼容需要整数结果的存储层比较接口。
  friend int cmp(const ghobject_t& l, const ghobject_t& r);
  // 默认比较按声明顺序依次检查上界、分片、内层对象和代号。
  constexpr auto operator<=>(const ghobject_t&) const = default;
  // 全部成员相等才视为同一存储实例。
  bool operator==(const ghobject_t&) const = default;
};
// 让外层容器直接编解码分片对象标识。
WRITE_CLASS_ENCODER(ghobject_t)

namespace std {
  // 在内层散列基础上混入代号与分片，区分同一逻辑对象的实例。
  template<> struct hash<ghobject_t> {
    size_t operator()(const ghobject_t &r) const {
      static rjhash<uint64_t> RJ;
      static hash<hobject_t> HO;
      size_t hash = HO(r.hobj);
      // 代号先与内层结果混合，再异或分片编号。
      hash = RJ(hash ^ r.generation);
      hash = hash ^ r.shard_id.id;
      return hash;
    }
  };
} // namespace std

std::ostream& operator<<(std::ostream& out, const ghobject_t& o);

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<ghobject_t> : fmt::ostream_formatter {};
#endif

// 按外层对象顺序返回三态整数结果。
extern int cmp(const ghobject_t& l, const ghobject_t& r);


#endif
