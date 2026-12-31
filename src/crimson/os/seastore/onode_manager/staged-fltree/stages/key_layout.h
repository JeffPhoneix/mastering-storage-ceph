// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <limits>
#include <optional>
#include <ostream>

#include "common/hobject.h"
#include "crimson/os/seastore/onode.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/fwd.h"

namespace crimson::os::seastore::onode {

// 分片号保留有符号表示，参与完整键的首轮比较。
using shard_t = int8_t;
// 池号保留原始编码，临时池转换只用于读取逻辑池。
using pool_t = int64_t;
// Note: this is the reversed version of the object hash
// 树中按对象哈希的反位序值排序。
using crush_hash_t = uint32_t;
// 快照号是同名对象版本排序的第一部分。
using snap_t = uint64_t;
// 代次在快照号相等时进一步区分版本。
using gen_t = uint64_t;
// 核对紧凑键各字段与对象标识的宽度，防止转换时截断。
static_assert(sizeof(shard_t) == sizeof(ghobject_t().shard_id.id));
static_assert(sizeof(pool_t) == sizeof(ghobject_t().hobj.pool));
static_assert(sizeof(crush_hash_t) == sizeof(ghobject_t().hobj.get_bitwise_key_u32()));
static_assert(sizeof(snap_t) == sizeof(ghobject_t().hobj.snap.val));
static_assert(sizeof(gen_t) == sizeof(ghobject_t().generation));

// 构造树内上界时为每个数值分量选用对应类型的最大值。
constexpr auto MAX_SHARD = std::numeric_limits<shard_t>::max();
constexpr auto MAX_POOL = std::numeric_limits<pool_t>::max();
constexpr auto MAX_CRUSH = std::numeric_limits<crush_hash_t>::max();
constexpr auto MAX_SNAP = std::numeric_limits<snap_t>::max();
constexpr auto MAX_GEN = std::numeric_limits<gen_t>::max();

class NodeExtentMutable;
class key_view_t;
class key_hobj_t;
// 同一套分阶段算法接收节点视图或持有对象标识的键。
enum class KeyT { VIEW, HOBJ };
// 用编译期标签选择完整键的具体表示。
template <KeyT> struct _full_key_type;
// 复制节点内已有键时可沿用借用视图。
template<> struct _full_key_type<KeyT::VIEW> { using type = key_view_t; };
// 从对象标识构造或重放时使用持有数据的键。
template<> struct _full_key_type<KeyT::HOBJ> { using type = key_hobj_t; };
// 让阶段模板按标签声明统一的完整键参数。
template <KeyT type>
using full_key_t = typename _full_key_type<type>::type;

// 变长数据后的偏移字段可能未对齐，按紧凑结构读取。
struct node_offset_packed_t {
  // 字节距离的参照点由使用该字段的布局决定。
  node_offset_t value;
} __attribute__((packed));

/**
 * string_key_view_t
 *
 * The layout to store char array as an oid or an ns string which may be
 * compressed.
 *
 * (TODO) If compressed, the physical block only stores an unsigned int of
 * string_size_t, with value MARKER_MIN denoting Type::MIN, and value
 * MARKER_MAX denoting Type::MAX.
 *
 * If not compressed (Type::STR), the physical block stores the char array and
 * a valid string_size_t value.
 */
// 从字符串右端反向定位正文，保留值另作上下界解释。
struct string_key_view_t {
  // 普通串排在两个边界之间，空串也属于普通串。
  enum class Type {MIN, STR, MAX};
  // 长度类型的最大值保留给上界。
  static constexpr auto MARKER_MAX = std::numeric_limits<string_size_t>::max();
  // 次大值保留给下界，数值大小不代表键的排序。
  static constexpr auto MARKER_MIN = std::numeric_limits<string_size_t>::max() - 1;
  // 最大可用正文长度必须避开两个保留值。
  static constexpr auto VALID_UPPER_BOUND = std::numeric_limits<string_size_t>::max() - 2;
  // 校验字节数能否直接编码为普通长度。
  static bool is_valid_size(size_t size) {
    return size <= VALID_UPPER_BOUND;
  }

  // 给定排他右端，先读尾部长度再决定是否存在正文。
  string_key_view_t(const char* p_end) {
    // 长度字段紧贴右端，不依赖正文是否为空。
    p_length = p_end - sizeof(string_size_t);
    // 字段地址可能未对齐，复制到本地成员再读取。
    std::memcpy(&length, p_length, sizeof(string_size_t));
    // 普通长度允许为零，此时正文起点与长度字段重合。
    if (is_valid_size(length)) {
      auto _p_key = p_length - length;
      p_key = static_cast<const char*>(_p_key);
    } else {
      // 两个边界都没有正文，用空指针区分空字符串。
      assert(length == MARKER_MAX || length == MARKER_MIN);
      p_key = nullptr;
    }
  }
  // 将长度位置的保留值还原为有序边界类型。
  Type type() const {
    // 次大编码表示排序下界。
    if (length == MARKER_MIN) {
      return Type::MIN;
    // 最大编码表示排序上界。
    } else if (length == MARKER_MAX) {
      return Type::MAX;
    } else {
      // 其余编码必须能作为普通串长度。
      assert(is_valid_size(length));
      return Type::STR;
    }
  }
  // 返回该编码实际占用的最低地址。
  const char* p_start() const {
    // 有正文时从首字节开始，空串也走此分支。
    if (p_key) {
      return p_key;
    } else {
      // 边界只占长度字段本身。
      return p_length;
    }
  }
  // 给对象名解析器提供紧邻命名空间的右端。
  const char* p_next_end() const {
    // 普通串之前紧接另一段独立编码。
    if (p_key) {
      return p_start();
    } else {
      // 两个分量共享同一边界标记，下一次仍从原右端解析。
      return p_length + sizeof(string_size_t);
    }
  }
  // 按正文长度加尾部字段计算普通串占用，标记由组合视图单独计量。
  node_offset_t size() const {
    size_t ret = length + sizeof(string_size_t);
    // 单串编码必须小于节点大小上限。
    assert(ret < MAX_NODE_SIZE);
    return ret;
  }
  // 逻辑长度只包含普通字符串的正文。
  node_offset_t size_logical() const {
    assert(type() == Type::STR);
    assert(is_valid_size(length));
    return length;
  }
  // 普通串除正文外只需要一个长度字段。
  node_offset_t size_overhead() const {
    assert(type() == Type::STR);
    return sizeof(string_size_t);
  }

  // 借用节点中的字符区，按记录的长度读取而不查找终止符。
  std::string_view to_string_view() const {
    assert(type() == Type::STR);
    assert(is_valid_size(length));
    return {p_key, length};
  }
  // 比较编码所代表的内容，忽略其在节点中的位置。
  bool operator==(const string_key_view_t& x) const {
    // 同类边界无需读取正文即可判等。
    if (type() == x.type() && type() != Type::STR)
      return true;
    // 类型不同即不相等，尤其要区分下界和空串。
    if (type() != x.type())
      return false;
    // 两个普通串长度不同就不再逐字节比较。
    if (length != x.length)
      return false;
    // 相同长度下比较全部正文，内嵌零字节也参与。
    return (memcmp(p_key, x.p_key, length) == 0);
  }
  // 不等判断复用同一套边界和正文规则。
  bool operator!=(const string_key_view_t& x) const { return !(*this == x); }

  // 按相同布局复制节点后，按原相对偏移重定位普通串视图。
  void reset_to(const char* origin_base,
                const char* new_base,
                extent_len_t node_size) {
    // 正文与长度字段分别重定位，前者必须是有效的节点内指针。
    reset_ptr(p_key, origin_base, new_base, node_size);
    reset_ptr(p_length, origin_base, new_base, node_size);
#ifndef NDEBUG
    string_size_t current_length;
    std::memcpy(&current_length, p_length, sizeof(string_size_t));
    assert(length == current_length);
#endif
  }

  // 通过可写节点逆向写正文和长度，更新调用方游标。
  static void append_str(
      NodeExtentMutable&, std::string_view, char*& p_append);

  static void test_append_str(std::string_view str, char*& p_append) {
    assert(is_valid_size(str.length()));
    p_append -= sizeof(string_size_t);
    string_size_t len = str.length();
    std::memcpy(p_append, &len, sizeof(string_size_t));
    p_append -= len;
    std::memcpy(p_append, str.data(), len);
  }

  // 写入共享边界标记，调用方必须指定下界或上界。
  static void append_dedup(
      NodeExtentMutable&, const Type& dedup_type, char*& p_append);

  static void test_append_dedup(const Type& dedup_type, char*& p_append) {
    p_append -= sizeof(string_size_t);
    string_size_t len;
    if (dedup_type == Type::MIN) {
      len = MARKER_MIN;
    } else if (dedup_type == Type::MAX) {
      len = MARKER_MAX;
    } else {
      ceph_abort_msg("impossible path");
    }
    std::memcpy(p_append, &len, sizeof(string_size_t));
  }

  // 借用正文首地址，仅边界标记使用空指针。
  const char* p_key;
  // 指向节点中实际存放长度或标记的位置。
  const char* p_length;
  // TODO: remove if p_length is aligned
  // 缓存复制出的长度值，避免反复从未对齐地址取数。
  string_size_t length;
};

/**
 * string_view_masked_t
 *
 * A common class to hide the underlying string implementation regardless of a
 * string_key_view_t (maybe compressed), a string/string_view, or a compressed
 * string. And leverage this consistant class to do compare, print, convert and
 * append operations.
 */
// 统一表示节点中的字符串、外部字符串和无正文的边界。
class string_view_masked_t {
 public:
  // 沿用节点编码的三种类别以保持比较语义一致。
  using Type = string_key_view_t::Type;
  // 从节点解出的类型决定能否借用实际字符。
  explicit string_view_masked_t(const string_key_view_t& index)
      : type{index.type()} {
    // 只有普通串才有可访问的正文视图。
    if (type == Type::STR) {
      view = index.to_string_view();
    }
  }
  // 外部字符串始终按普通串处理，长度不得占用标记值。
  explicit string_view_masked_t(std::string_view str)
      : type{Type::STR}, view{str} {
    assert(string_key_view_t::is_valid_size(view.size()));
  }

  // 调用方可先辨认边界再决定是否读取正文。
  Type get_type() const { return type; }
  // 取出的字符串仍借用原始存储，边界禁止转换。
  std::string_view to_string_view() const {
    assert(get_type() == Type::STR);
    return view;
  }
  // 返回可编码的正文字节数，长度头另算。
  string_size_t size() const {
    assert(get_type() == Type::STR);
    assert(string_key_view_t::is_valid_size(view.size()));
    return view.size();
  }
  // 判等先处理没有正文的标记，再比较普通串。
  bool operator==(const string_view_masked_t& x) const {
    // 两个相同边界直接相等。
    if (get_type() == x.get_type() && get_type() != Type::STR)
      return true;
    // 类型不同即结束，防止读取标记的空视图。
    if (get_type() != x.get_type())
      return false;
    // 长度相等才可按共同字节数比较。
    if (size() != x.size())
      return false;
    return (memcmp(view.data(), x.view.data(), size()) == 0);
  }
  // 与外部普通串比较时，先按自身类别确定边界顺序。
  auto operator<=>(std::string_view rhs) const {
    using Type = string_view_masked_t::Type;
    assert(string_key_view_t::is_valid_size(rhs.size()));
    auto lhs_type = get_type();
    // 下界比任何普通串都小，包括空串。
    if (lhs_type == Type::MIN) {
      return std::strong_ordering::less;
    // 上界比任何普通串都大。
    } else if (lhs_type == Type::MAX) {
      return std::strong_ordering::greater;
    } else { // r_type == Type::STR
      assert(string_key_view_t::is_valid_size(size()));
      // 两侧都是正文时按字符串字典序比较。
      return to_string_view() <=> rhs;
    }
  }
  // 增量流按读取顺序先写长度或标记，再写可选正文。
  void encode(ceph::bufferlist& bl) const {
    // 下界只需一个编码值。
    if (get_type() == Type::MIN) {
      ceph::encode(string_key_view_t::MARKER_MIN, bl);
    // 上界同样不跟随正文。
    } else if (get_type() == Type::MAX) {
      ceph::encode(string_key_view_t::MARKER_MAX, bl);
    } else {
      // 普通串先写字节数，再写不重复携带长度的原始内容。
      ceph::encode(size(), bl);
      ceph::encode_nohead(view, bl);
    }
  }
  // 构造排在所有普通串之前的查找边界。
  static auto min() { return string_view_masked_t{Type::MIN}; }
  // 构造排在所有普通串之后的查找边界。
  static auto max() { return string_view_masked_t{Type::MAX}; }
  // 解码结果借用调用方提供的字符串存储，使用期间须保持其有效。
  static string_view_masked_t decode(
      std::string& str_storage, ceph::bufferlist::const_iterator& delta) {
    string_size_t size;
    // 先消费长度字段，再决定是否继续从增量中读取正文。
    ceph::decode(size, delta);
    // 下界不消耗后面的任何字符串字节。
    if (size == string_key_view_t::MARKER_MIN) {
      return min();
    // 上界也直接还原为无正文视图。
    } else if (size == string_key_view_t::MARKER_MAX) {
      return max();
    } else {
      // 按已读长度填充外部存储，返回指向该存储的视图。
      ceph::decode_nohead(size, str_storage, delta);
      return string_view_masked_t(str_storage);
    }
  }

 private:
  // 仅供边界工厂使用，构造时无需提供字符区。
  explicit string_view_masked_t(Type type)
      : type{type} {}

  // 决定比较顺序以及是否允许访问正文。
  Type type;
  // 借用原字符缓冲区，仅普通串使用。
  std::string_view view;
};

// 两个带标记的视图比较时，显式实现下界、普通串、上界的顺序。
inline auto operator<=>(const string_view_masked_t& l, const string_view_masked_t& r) {
  using Type = string_view_masked_t::Type;
  auto l_type = l.get_type();
  auto r_type = r.get_type();
  // 两个普通串直接比较正文，与来源及存储地址无关。
  if (l_type == Type::STR && r_type == Type::STR) {
    assert(string_key_view_t::is_valid_size(l.size()));
    assert(string_key_view_t::is_valid_size(r.size()));
    return l.to_string_view() <=> r.to_string_view();
  // 剩余同类组合只能是同一种边界。
  } else if (l_type == r_type) {
    return std::strong_ordering::equal;
  // 左为下界或右为上界时，排除同类后左侧必小。
  } else if (l_type == Type::MIN || r_type == Type::MAX) {
    return std::strong_ordering::less;
  } else { // l_type == Type::MAX || r_type == Type::MIN
    // 剩余情形为左上界或右下界。
    return std::strong_ordering::greater;
  }
}

inline std::ostream& operator<<(std::ostream& os, const string_view_masked_t& masked) {
  using Type = string_view_masked_t::Type;
  auto type = masked.get_type();
  if (type == Type::MIN) {
    return os << "MIN";
  } else if (type == Type::MAX) {
    return os << "MAX";
  } else { // type == Type::STR
    auto view = masked.to_string_view();
    if (view.length() <= 12) {
      os << "\"" << view << "\"";
    } else {
      os << "\"" << std::string_view(view.data(), 4) << ".."
         << std::string_view(view.data() + view.length() - 2, 2)
         << "/" << view.length() << "B\"";
    }
    return os;
  }
}

// 将命名空间和对象名作为一个字符串阶段键。
struct ns_oid_view_t {
  // 两个分量使用同一种边界编码。
  using Type = string_key_view_t::Type;

  // 先从高地址读命名空间，再用它给出的边界读对象名。
  ns_oid_view_t(const char* p_end) : nspace(p_end), oid(nspace.p_next_end()) {}
  // 组合标记由两个分量共享，可从对象名取得。
  Type type() const { return oid.type(); }
  // 对象名位于低地址端，其起点即整个键的起点。
  const char* p_start() const { return oid.p_start(); }
  // 计算组合键实际占用的节点字节数。
  node_offset_t size() const {
    // 普通键的两个字符串各带自己的长度字段。
    if (type() == Type::STR) {
      size_t ret = nspace.size() + oid.size();
      assert(ret < MAX_NODE_SIZE);
      return ret;
    } else {
      // 共享边界只计一次，不能把保留值当正文长度。
      return sizeof(string_size_t);
    }
  }
  // 只累计两个普通串的字符字节。
  node_offset_t size_logical() const {
    assert(type() == Type::STR);
    return nspace.size_logical() + oid.size_logical();
  }
  // 统计两个长度字段占用的管理空间。
  node_offset_t size_overhead() const {
    assert(type() == Type::STR);
    return nspace.size_overhead() + oid.size_overhead();
  }
  // 命名空间相同后才有必要比较对象名。
  bool operator==(const ns_oid_view_t& x) const {
    return (string_view_masked_t{nspace} == string_view_masked_t{x.nspace} &&
            string_view_masked_t{oid} == string_view_masked_t{x.oid});
  }

  // 将两个分量的内部指针一起转到等布局的新节点。
  void reset_to(const char* origin_base,
                const char* new_base,
                extent_len_t node_size) {
    // 先重定位高地址端的命名空间。
    nspace.reset_to(origin_base, new_base, node_size);
    // 再调整对象名，避免同一个键引用两个节点副本。
    oid.reset_to(origin_base, new_base, node_size);
  }

  // 估算完整键中仅字符串阶段所需的物理空间。
  template <typename Key>
  static node_offset_t estimate_size(const Key& key);

  // 将完整键的字符串部分逆向写入目标节点。
  template <typename Key>
  static void append(NodeExtentMutable&,
                     const Key& key,
                     char*& p_append);

  // 从已有节点视图复制字符串对，保留其标记语义。
  static void append(NodeExtentMutable& mut,
                     const ns_oid_view_t& view,
                     char*& p_append) {
    // 普通键要分别复制两个分量。
    if (view.type() == Type::STR) {
      // 先写命名空间，使它紧靠高地址端。
      string_key_view_t::append_str(mut, view.nspace.to_string_view(), p_append);
      // 再写对象名，写后游标指向整个组合键起点。
      string_key_view_t::append_str(mut, view.oid.to_string_view(), p_append);
    } else {
      // 边界只写一个共享字段，避免重复计算空间。
      string_key_view_t::append_dedup(mut, view.type(), p_append);
    }
  }

  template <typename Key>
  static void test_append(const Key& key, char*& p_append);

  // 靠近右端，构造顺序必须早于依赖它的对象名。
  string_key_view_t nspace;
  // 位于低地址端，边界情形复用命名空间的标记。
  string_key_view_t oid;
};
inline std::ostream& operator<<(std::ostream& os, const ns_oid_view_t& ns_oid) {
  return os << string_view_masked_t{ns_oid.nspace} << ","
            << string_view_masked_t{ns_oid.oid};
}
// 两个节点键按逻辑字段顺序比较，与内存中的正向排列相反。
inline auto operator<=>(const ns_oid_view_t& l, const ns_oid_view_t& r) {
  auto ret = (string_view_masked_t{l.nspace} <=> string_view_masked_t{r.nspace});
  // 命名空间已分出先后时无需访问对象名。
  if (ret != 0)
    return ret;
  // 同一命名空间内再按对象名及其边界类型排序。
  return string_view_masked_t{l.oid} <=> string_view_masked_t{r.oid};
}

// 用默认对象标识表示树的最小查找边界。
inline const ghobject_t _MIN_OID() {
  assert(ghobject_t().is_min());
  // don't extern _MIN_OID
  return ghobject_t();
}

/*
 * Unfortunally the ghobject_t representitive as tree key doesn't have max
 * field, so we define our own _MAX_OID and translate it from/to
 * ghobject_t::get_max() if necessary.
 */
// 将外部最大哨兵映射到树内各字段可表达的上界。
inline const ghobject_t _MAX_OID() {
  auto ret = ghobject_t(shard_id_t(MAX_SHARD), MAX_POOL, MAX_CRUSH,
                        "MAX", "MAX", MAX_SNAP, MAX_GEN);
  // 哈希各位均为一，反转后不变，构造上界时两种表示一致。
  assert(ret.hobj.get_hash() == ret.hobj.get_bitwise_key_u32());
  return ret;
}

// the valid key stored in tree should be in the range of (_MIN_OID, _MAX_OID)
// 可存储对象必须严格位于两个搜索边界之间。
template <typename Key>
bool is_valid_key(const Key& key);

/**
 * key_hobj_t
 *
 * A specialized implementation of a full_key_t storing a ghobject_t passed
 * from user.
 */
// 持有完整对象标识，使查找和重放不依赖源节点的存活。
class key_hobj_t {
 public:
  // number of ns/oid comparisons this query key participated in during lookup.
  // Only incremented under CRIMSON_DETAILED_SAMPLING; otherwise stays zero.
  mutable uint64_t ncmp_str = 0;

  // 查询允许两个端点，只有存储实际键时才要求开区间。
  explicit key_hobj_t(const ghobject_t& _ghobj) {
    // 外部最大标志没有单独的树字段，先替换为约定上界。
    if (_ghobj.is_max()) {
      ghobj = _MAX_OID();
    } else {
      // including when _ghobj.is_min()
      // 普通对象及最小边界保留原始标识。
      ghobj = _ghobj;
    }
    // I can be in the range of [_MIN_OID, _MAX_OID]
    // 检查转换后的查询键没有越过树内可表示范围。
    assert(ghobj >= _MIN_OID());
    assert(ghobj <= _MAX_OID());
  }
  /*
   * common interfaces as a full_key_t
   */
  // 把对象分片转换为紧凑键使用的有符号值。
  shard_t shard() const {
    return static_cast<shard_t>(ghobj.shard_id);
  }
  // 读取参与键排序和地址提示的原始池号。
  pool_t pool() const {
    return ghobj.hobj.pool;
  }
  // 需要归属池时将临时池映射回逻辑池。
  pool_t logical_pool() const {
    return ghobj.hobj.get_logical_pool();
  }
  // 取反位序哈希，与节点中的固定前缀逐位对应。
  crush_hash_t crush() const {
    // Note: this is the reversed version of the object hash
    return ghobj.hobj.get_bitwise_key_u32();
  }
  // 以分片、池和哈希生成 onode 逻辑地址提示，默认使用地址单位大小。
  laddr_hint_t create_onode_hint(
    extent_len_t block_size = laddr_t::UNIT_SIZE) const {
    return laddr_hint_t::create_onode_hint(
      shard(), pool(), crush(), block_size);
  }
  // 新对象数据的地址提示由对象前缀和块大小生成。
  laddr_hint_t create_fresh_object_data_hint(
    extent_len_t block_size) const {
    return laddr_hint_t::create_fresh_object_data_hint(
      shard(), pool(), crush(), block_size);
  }
  // 新对象元数据走独立的提示接口，传入相同对象前缀。
  laddr_hint_t create_fresh_object_md_hint(
    extent_len_t block_size) const {
    return laddr_hint_t::create_fresh_object_md_hint(
      shard(), pool(), crush(), block_size);
  }
  // 临时对象数据还需本地对象号来区分同前缀的分配。
  laddr_hint_t create_temp_object_data_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_temp_object_data_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 临时对象元数据使用本地对象号和调用方指定的块大小。
  laddr_hint_t create_temp_object_md_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_temp_object_md_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 克隆数据沿用对象前缀，并传入克隆对应的本地编号。
  laddr_hint_t create_clone_object_data_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_clone_object_data_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 克隆元数据按独立用途生成提示，不在此分配区间。
  laddr_hint_t create_clone_object_md_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_clone_object_md_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 返回持有对象中的命名空间，视图不能比键本身存活更久。
  std::string_view nspace() const {
    // TODO(cross-node string dedup)
    return ghobj.hobj.nspace;
  }
  // 将命名空间包装为可参与统一比较和增量编码的普通串。
  string_view_masked_t nspace_masked() const {
    // TODO(cross-node string dedup)
    return string_view_masked_t{nspace()};
  }
  // 对象名直接借用对象标识中的名称字节。
  std::string_view oid() const {
    // TODO(cross-node string dedup)
    return ghobj.hobj.oid.name;
  }
  // 增量编码通过同一种带类型视图读取对象名。
  string_view_masked_t oid_masked() const {
    // TODO(cross-node string dedup)
    return string_view_masked_t{oid()};
  }
  // 指示节点写入方选择普通双串或共享标记表示。
  ns_oid_view_t::Type dedup_type() const {
    return _dedup_type;
  }
  // 同名对象先按快照号区分。
  snap_t snap() const {
    return ghobj.hobj.snap;
  }
  // 同一快照下再按代次区分。
  gen_t gen() const {
    return ghobj.generation;
  }

  std::ostream& dump(std::ostream& os) const {
    os << "key_hobj(" << (int)shard() << ","
       << pool() << ",0x" << std::hex << crush() << std::dec << "; "
       << string_view_masked_t{nspace()} << ","
       << string_view_masked_t{oid()} << "; "
       << snap() << "," << gen() << ")";
    return os;
  }

  // 将可查询端点排除在实际可存储键之外。
  bool is_valid() const {
    return is_valid_key(*this);
  }

  // 按完整键的增量编码顺序重建持有对象标识的键。
  static key_hobj_t decode(ceph::bufferlist::const_iterator& delta) {
    // 依次还原分片、原始池号和反位序哈希。
    shard_t shard;
    ceph::decode(shard, delta);
    pool_t pool;
    ceph::decode(pool, delta);
    // Note: this is the reversed version of the object hash
    crush_hash_t crush;
    ceph::decode(crush, delta);
    // 命名空间正文写入本地字符串，供后续构造对象标识。
    std::string nspace;
    [[maybe_unused]] auto nspace_masked = string_view_masked_t::decode(nspace, delta);
    // TODO(cross-node string dedup)
    // 当前完整键重放要求真实字符串，不能仅凭下界或上界还原名称。
    assert(nspace_masked.get_type() == string_view_masked_t::Type::STR);
    // 对象名使用独立存储，避免覆盖刚解出的命名空间。
    std::string oid;
    [[maybe_unused]] auto oid_masked = string_view_masked_t::decode(oid, delta);
    // TODO(cross-node string dedup)
    // 对象名也必须为普通串。
    assert(oid_masked.get_type() == string_view_masked_t::Type::STR);
    // 最后读取快照号和代次，恢复完整版本身份。
    snap_t snap;
    ceph::decode(snap, delta);
    gen_t gen;
    ceph::decode(gen, delta);
    // 用已解出的各分量构造自持有键，局部字符串随后可销毁。
    return key_hobj_t(ghobject_t(
        shard_id_t(shard), pool, crush, nspace, oid, snap, gen));
  }

 private:
  // 当前对象键默认用两段普通字符串编码。
  ns_oid_view_t::Type _dedup_type = ns_oid_view_t::Type::STR;
  // 由键自身持有，所有字符串访问器都借用其内部数据。
  ghobject_t ghobj;
};
inline std::ostream& operator<<(std::ostream& os, const key_hobj_t& key) {
  return key.dump(os);
}

struct shard_pool_t;
struct crush_t;
struct shard_pool_crush_t;
struct snap_gen_t;

/**
 * key_view_t
 *
 * A specialized implementation of a full_key_t pointing to the locations
 * storing the full key in a tree node.
 */
// 按阶段收集节点内的键片段，视图本身不拥有底层字节。
class key_view_t {
 public:
  /**
   * common interfaces as a full_key_t
   */
  // 从已绑定的分片池片段取得分片号。
  inline shard_t shard() const;
  // 获取原始池号以保持与节点排序一致。
  inline pool_t pool() const;
  // 获取临时池所对应的逻辑池号。
  inline pool_t logical_pool() const;
  // 读取树中已有的反位序哈希。
  inline crush_hash_t crush() const;
  // 从节点前缀生成 onode 地址提示，无须先还原完整对象。
  laddr_hint_t create_onode_hint(
    extent_len_t block_size = laddr_t::UNIT_SIZE) const {
    return laddr_hint_t::create_onode_hint(
      shard(), pool(), crush(), block_size);
  }
  // 生成新对象数据提示时沿用调用方的块大小。
  laddr_hint_t create_fresh_object_data_hint(
    extent_len_t block_size) const {
    return laddr_hint_t::create_fresh_object_data_hint(
      shard(), pool(), crush(), block_size);
  }
  // 以同一键前缀生成新对象的元数据提示。
  laddr_hint_t create_fresh_object_md_hint(
    extent_len_t block_size) const {
    return laddr_hint_t::create_fresh_object_md_hint(
      shard(), pool(), crush(), block_size);
  }
  // 临时数据提示额外使用本地对象号。
  laddr_hint_t create_temp_object_data_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_temp_object_data_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 临时元数据提示同样需要本地编号区分对象。
  laddr_hint_t create_temp_object_md_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_temp_object_md_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 用传入的本地对象号和块大小生成克隆数据地址提示。
  laddr_hint_t create_clone_object_data_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_clone_object_data_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 克隆元数据按自身用途传递键前缀、编号与块大小。
  laddr_hint_t create_clone_object_md_hint(
    local_object_id_t object_id,
    extent_len_t block_size) const {
    return laddr_hint_t::create_clone_object_md_hint(
      shard(), pool(), crush(), object_id, block_size);
  }
  // 普通命名空间可直接借用节点中的连续字符区。
  std::string_view nspace() const {
    // TODO(cross-node string dedup)
    return ns_oid_view().nspace.to_string_view();
  }
  // 需要保留边界语义时包装整个命名空间视图。
  string_view_masked_t nspace_masked() const {
    // TODO(cross-node string dedup)
    return string_view_masked_t{ns_oid_view().nspace};
  }
  // 读取对象名正文要求已绑定普通字符串键。
  std::string_view oid() const {
    // TODO(cross-node string dedup)
    return ns_oid_view().oid.to_string_view();
  }
  // 比较或编码时保留对象名可能携带的边界标记。
  string_view_masked_t oid_masked() const {
    // TODO(cross-node string dedup)
    return string_view_masked_t{ns_oid_view().oid};
  }
  // 字符串阶段决定写回时是否只占一个标记。
  ns_oid_view_t::Type dedup_type() const {
    return ns_oid_view().type();
  }
  // 从末级版本片段读取快照号。
  inline snap_t snap() const;
  // 从同一版本片段读取代次。
  inline gen_t gen() const;

  /**
   * key_view_t specific interfaces
   */
  // 分片和池共用一个指针，一起出现或缺失。
  bool has_shard_pool() const {
    return p_shard_pool != nullptr;
  }
  // 哈希可由独立阶段填入，需单独判断。
  bool has_crush() const {
    return p_crush != nullptr;
  }
  // 可选视图存在才表示已定位字符串阶段。
  bool has_ns_oid() const {
    return p_ns_oid.has_value();
  }
  // 末级指针非空表示已取得快照和代次。
  bool has_snap_gen() const {
    return p_snap_gen != nullptr;
  }

  // 访问前要求组合前缀已绑定，返回节点内引用。
  const shard_pool_t& shard_pool_packed() const {
    assert(has_shard_pool());
    return *p_shard_pool;
  }
  // 取出已定位的紧凑哈希供复制或比较。
  const crush_t& crush_packed() const {
    assert(has_crush());
    return *p_crush;
  }
  // 返回已解析的字符串对，避免再次从节点反向解码。
  const ns_oid_view_t& ns_oid_view() const {
    assert(has_ns_oid());
    return *p_ns_oid;
  }
  // 借用最后阶段的固定版本键。
  const snap_gen_t& snap_gen_packed() const {
    assert(has_snap_gen());
    return *p_snap_gen;
  }

  // 计算完整逻辑键的字节数，不计长度字段、槽偏移及前缀共享。
  size_t size_logical() const {
    return sizeof(shard_t) + sizeof(pool_t) + sizeof(crush_hash_t) +
           sizeof(snap_t) + sizeof(gen_t) + ns_oid_view().size_logical();
  }

  // 将完整且可存储的视图还原为独立对象标识。
  ghobject_t to_ghobj() const {
    // 排除仅用于查找的上下界。
    assert(is_valid_key(*this));
    return ghobject_t(
        shard_id_t(shard()), pool(), crush(),
        // 复制两个字符串，使结果不依赖原节点内存。
        std::string(nspace()), std::string(oid()), snap(), gen());
  }

  // 改指向新的哈希片段，允许覆盖先前的定位。
  void replace(const crush_t& key) { p_crush = &key; }
  // 首次设置哈希时拒绝覆盖已有片段。
  void set(const crush_t& key) {
    assert(!has_crush());
    replace(key);
  }
  // 此重载仅替换分片池指针，哈希指针独立维护。
  inline void replace(const shard_pool_crush_t& key);
  // 首次绑定组合键时同时设置哈希和分片池。
  inline void set(const shard_pool_crush_t& key);
  // 复制字符串视图本身，正文仍留在原节点。
  void replace(const ns_oid_view_t& key) { p_ns_oid = key; }
  // 首次装配字符串阶段时要求尚未保存视图。
  void set(const ns_oid_view_t& key) {
    assert(!has_ns_oid());
    replace(key);
  }
  // 重新定位版本片段，不影响前面的共享前缀。
  void replace(const snap_gen_t& key) { p_snap_gen = &key; }
  // 首次装配版本键时检查没有重复设置。
  void set(const snap_gen_t& key) {
    assert(!has_snap_gen());
    replace(key);
  }

  // 节点按原布局复制到新基址后，只调整已绑定的片段。
  void reset_to(const char* origin_base,
                const char* new_base,
                extent_len_t node_size) {
    // 保持分片池在节点内的原字节位置。
    if (p_shard_pool != nullptr) {
      reset_ptr(p_shard_pool, origin_base, new_base, node_size);
    }
    // 哈希与分片池独立定位，不能假设两者都存在。
    if (p_crush != nullptr) {
      reset_ptr(p_crush, origin_base, new_base, node_size);
    }
    // 字符串视图包含多个内部指针，交给组合视图分别重定位。
    if (p_ns_oid.has_value()) {
      p_ns_oid->reset_to(origin_base, new_base, node_size);
    }
    // 尚未下降到版本层时跳过空指针。
    if (p_snap_gen != nullptr) {
      reset_ptr(p_snap_gen, origin_base, new_base, node_size);
    }
  }

  std::ostream& dump(std::ostream& os) const {
    os << "key_view(";
    if (has_shard_pool()) {
      os << (int)shard() << "," << pool() << ",";
    } else {
      os << "X,X,";
    }
    if (has_crush()) {
      os << "0x" << std::hex << crush() << std::dec << "; ";
    } else {
      os << "X; ";
    }
    if (has_ns_oid()) {
      os << ns_oid_view() << "; ";
    } else {
      os << "X,X; ";
    }
    if (has_snap_gen()) {
      os << snap() << "," << gen() << ")";
    } else {
      os << "X,X)";
    }
    return os;
  }

 private:
  // 借用分片与池的连续编码，空值表示尚未取得。
  const shard_pool_t* p_shard_pool = nullptr;
  // 借用独立或复合槽中的哈希字段。
  const crush_t* p_crush = nullptr;
  // 就地保存解析结果，字符区仍归节点所有。
  std::optional<ns_oid_view_t> p_ns_oid;
  // 指向快照和代次，初始未绑定。
  const snap_gen_t* p_snap_gen = nullptr;
};

// 模板只接收持有对象标识或引用节点片段的两类键。
template<typename T>
concept IsFullKey = std::same_as<T, key_hobj_t> || std::same_as<T, key_view_t>;

// TODO: consider alignments
// 将分片和原始池号紧凑存放，作为复合前缀的第一段。
struct shard_pool_t {
  // 默认比较按声明顺序先分片后池号。
  auto operator<=>(const shard_pool_t&) const = default;

  // 按值取出紧凑字段中的原始池号。
  pool_t pool() const { return _pool; }

  // 从两类完整键构造相同的分片池编码。
  template <IsFullKey Key>
  static shard_pool_t from_key(const Key& key) {
    // 节点视图已有所需的紧凑片段，可直接复制。
    if constexpr (std::same_as<Key, key_view_t>) {
      return key.shard_pool_packed();
    } else {
      // 对象键按声明顺序组合两个数值。
      return {key.shard(), key.pool()};
    }
  }

  // 分片在复合键中最先参与比较。
  shard_t shard;
  // 存原始池号以保留临时池和普通池的区别。
  pool_t _pool;
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const shard_pool_t& sp) {
  return os << (int)sp.shard << "," << sp.pool();
}

// Note: this is the reversed version of the object hash
// 反位序哈希既能独立成槽，也能嵌入复合前缀。
struct crush_t {
  // 按已变换后的无符号数值比较哈希。
  auto operator<=>(const crush_t&) const = default;

  // 从完整键取得节点使用的紧凑哈希。
  template <IsFullKey Key>
  static crush_t from_key(const Key& key) {
    // 视图中已有反位序结果，不能再次反转。
    if constexpr (std::same_as<Key, key_view_t>) {
      return key.crush_packed();
    } else {
      // 对象键通过访问器取得相同位序的值。
      return {key.crush()};
    }
  }

  // 该值相同仍需通过字符串层区分对象。
  crush_hash_t crush;
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const crush_t& c) {
  return os << "0x" << std::hex << c.crush << std::dec;
}

// N0 将分片、池与哈希组合为一个固定槽键。
struct shard_pool_crush_t {
  // 默认比较先处理分片池，只有相等才比较哈希。
  auto operator<=>(const shard_pool_crush_t&) const = default;

  // 分别提取两段，保持与独立片段一致的编码。
  template <IsFullKey Key>
  static shard_pool_crush_t from_key(const Key& key) {
    return {shard_pool_t::from_key(key), crush_t::from_key(key)};
  }

  // 复合前缀的高优先级排序分量。
  shard_pool_t shard_pool;
  // 同一分片和池内再按哈希分组。
  crush_t crush;
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const shard_pool_crush_t& spc) {
  return os << spc.shard_pool << ",0x" << std::hex << spc.crush << std::dec;
}

// 最后一级固定键用于区分同名对象的多个版本。
struct snap_gen_t {
  // 按成员顺序先比较快照，随后比较代次。
  auto operator<=>(const snap_gen_t&) const = default;

  // 将完整键的版本信息转换为紧凑末级键。
  template <IsFullKey Key>
  static snap_gen_t from_key(const Key& key) {
    // 已有节点视图可直接复用配对字段。
    if constexpr (std::same_as<Key, key_view_t>) {
      return key.snap_gen_packed();
    } else {
      // 新对象键按快照、代次的顺序填入。
      return {key.snap(), key.gen()};
    }
  }

  // 同一对象下用于分组的快照号。
  snap_t snap;
  // 快照相同后的最终排序字段。
  gen_t gen;
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const snap_gen_t& sg) {
  return os << sg.snap << "," << sg.gen;
}

// 分片从共享前缀读取，依赖分片池已绑定。
shard_t key_view_t::shard() const {
  return shard_pool_packed().shard;
}

// 直接保留节点中的池号编码。
pool_t key_view_t::pool() const {
  return shard_pool_packed().pool();
}

// 读取逻辑池时才还原临时池映射。
pool_t key_view_t::logical_pool() const {
  auto pool = shard_pool_packed().pool();
  // 临时池编码可逆，应用相同转换得到原池号。
  if (unlikely(hobject_t::is_temp_pool(pool))) {
    return hobject_t::get_temp_pool(pool);
  }
  // 普通池保持原值。
  return pool;
}

// 哈希已经按树序保存，读取时直接返回。
crush_hash_t key_view_t::crush() const {
  return crush_packed().crush;
}

// 版本组合键中的第一项为快照号。
snap_t key_view_t::snap() const {
  return snap_gen_packed().snap;
}

// 版本组合键中的第二项为代次。
gen_t key_view_t::gen() const {
  return snap_gen_packed().gen;
}

// 替换复合前缀时这里只更新分片池，原哈希指针保持不动。
void key_view_t::replace(const shard_pool_crush_t& key) {
  p_shard_pool = &key.shard_pool;
}

// 初次设置复合前缀时分两步绑定两个独立指针。
void key_view_t::set(const shard_pool_crush_t& key) {
  // 先通过单字段接口检查并绑定哈希。
  set(key.crush);
  // 再确认分片池未设置，避免覆盖已有前缀。
  assert(!has_shard_pool());
  replace(key);
}

// 按增量重放约定顺序编码完整键，与节点内逆向字符串布局分开。
template <IsFullKey Key>
void encode_key(const Key& key, ceph::bufferlist& bl) {
  // 固定前缀按分片、原始池号和反位序哈希依次写入。
  ceph::encode(key.shard(), bl);
  ceph::encode(key.pool(), bl);
  ceph::encode(key.crush(), bl);
  // 两段字符串独立编码，各自携带长度或边界信息。
  key.nspace_masked().encode(bl);
  key.oid_masked().encode(bl);
  // 最后写入版本对，与对象键解码顺序一致。
  ceph::encode(key.snap(), bl);
  ceph::encode(key.gen(), bl);
}

// 完整键按七个分量依次比较，首个差异决定树序。
template<IsFullKey LHS, IsFullKey RHS>
std::strong_ordering operator<=>(const LHS& lhs, const RHS& rhs) noexcept {
  // 分片不同即可结束，不再读取后续键片段。
  auto ret = lhs.shard() <=> rhs.shard();
  if (ret != 0)
    return ret;
  // 同一分片内按原始池号排序。
  ret = lhs.pool() <=> rhs.pool();
  if (ret != 0)
     return ret;
  // 池号相同后比较反位序哈希。
  ret = lhs.crush() <=> rhs.crush();
  if (ret != 0)
    return ret;
  // 哈希冲突时先比较命名空间，此接口要求有实际正文。
  ret = lhs.nspace() <=> rhs.nspace();
  if (ret != 0)
    return ret;
  // 命名空间相同才需要比较对象名。
  ret = lhs.oid() <=> rhs.oid();
  if (ret != 0)
    return ret;
  // 对象名也一致时进入版本比较。
  ret = lhs.snap() <=> rhs.snap();
  if (ret != 0)
    return ret;
  // 前六项相同时，代次决定次序或完整相等。
  return lhs.gen() <=> rhs.gen();
}

// 有效存储键严格排除两端哨兵，即使它们能用于查询。
template <typename Key>
bool is_valid_key(const Key& key) {
  static_assert(IsFullKey<Key>);
  return (key > key_hobj_t(ghobject_t()) &&
          key < key_hobj_t(ghobject_t::get_max()));
}

inline std::ostream& operator<<(std::ostream& os, const key_view_t& key) {
  return key.dump(os);
}

// 只比较分片池片段，相等表示可以继续检查后续阶段。
template <IsFullKey T>
auto operator<=>(const T& key, const shard_pool_t& target) {
  auto ret = key.shard() <=> target.shard;
  // 分片不同便确定顺序，同分片才比较池号。
  if (ret != 0)
    return ret;
  return key.pool() <=> target.pool();
}

// 哈希阶段只匹配反位序值，忽略字符串和版本。
template <IsFullKey T>
auto operator<=>(const T& key, const crush_t& target) {
  return key.crush() <=> target.crush;
}

// 将完整键与 N0 的复合前缀按相同分量顺序比较。
template <IsFullKey T>
auto operator<=>(const T& key, const shard_pool_crush_t& target) {
  auto ret = key <=> target.shard_pool;
  // 分片池相等时才继续比较哈希。
  if (ret != 0)
    return ret;
  return key <=> target.crush;
}

// 字符串阶段以节点侧的带标记视图参与比较。
template <IsFullKey T>
auto operator<=>(const T& key, const ns_oid_view_t& target) {
#ifdef CRIMSON_DETAILED_SAMPLING
  // only key_hobj_t carries the counter
  if constexpr (requires { key.ncmp_str; }) {
    ++key.ncmp_str;
  }
#endif
  // 先比较命名空间，差异足以确定整个字符串阶段的顺序。
  auto ret = key.nspace() <=> string_view_masked_t{target.nspace};
  if (ret != 0)
    return ret;
  // 同一命名空间内再比较对象名。
  return key.oid() <=> string_view_masked_t{target.oid};
}

// 与末级键比较时只检查快照和代次。
template <IsFullKey T>
auto operator<=>(const T& key, const snap_gen_t& target) {
  auto ret = key.snap() <=> target.snap;
  // 快照相同才需读取代次。
  if (ret != 0)
    return ret;
  return key.gen() <=> target.gen;
}

// 相等的范围由右操作数决定，片段相等只代表本阶段命中。
template <IsFullKey LHS, typename RHS>
bool operator==(LHS lhs, RHS rhs) {
  return lhs <=> rhs == 0;
}

// 按写入时的实际表示估算字符串对占用，单位为字节。
template <typename Key>
node_offset_t ns_oid_view_t::estimate_size(const Key& key) {
  static_assert(IsFullKey<Key>);
  // 节点视图可直接取得包含长度字段的物理大小。
  if constexpr (std::same_as<Key, key_view_t>) {
    return key.ns_oid_view().size();
  } else {
    // 共享标记只需一次长度字段的空间。
    if (key.dedup_type() != Type::STR) {
      // size after deduplication
      return sizeof(string_size_t);
    } else {
      // 普通键包括两份长度及两段正文，空串也要计长度。
      return 2 * sizeof(string_size_t) + key.nspace().size() + key.oid().size();
    }
  }
}

// 从完整键向低地址写入字符串对，并交回新的左边界。
template <typename Key>
void ns_oid_view_t::append(
    NodeExtentMutable& mut, const Key& key, char*& p_append) {
  static_assert(IsFullKey<Key>);
  // 只有普通键才可通过正文访问器读取两个字符串。
  if (key.dedup_type() == Type::STR) {
    // 先写靠高地址端的命名空间。
    string_key_view_t::append_str(mut, key.nspace(), p_append);
    // 接着写对象名，使其起点成为下级数据的右界。
    string_key_view_t::append_str(mut, key.oid(), p_append);
  } else {
    // 边界键统一写一份共享标记，和预估大小保持一致。
    string_key_view_t::append_dedup(mut, key.dedup_type(), p_append);
  }
}

template <typename Key>
void ns_oid_view_t::test_append(const Key& key, char*& p_append) {
  static_assert(IsFullKey<Key>);
  if (key.dedup_type() == Type::STR) {
    string_key_view_t::test_append_str(key.nspace(), p_append);
    string_key_view_t::test_append_str(key.oid(), p_append);
  } else {
    string_key_view_t::test_append_dedup(key.dedup_type(), p_append);
  }
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::onode::key_hobj_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::onode::key_view_t> : fmt::ostream_formatter {};
#endif
