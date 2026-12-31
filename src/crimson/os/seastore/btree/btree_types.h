// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive/set.hpp>

#include "crimson/common/log.h"

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"

namespace crimson::os::seastore {
// 树操作只借用缓存，具体读写由调用方传入的缓存实例承担。
class Cache;

// 树遍历和由它生成的游标共享同一组缓存与事务引用。
struct op_context_t {
  // 查找树根和加载节点时使用这份缓存。
  Cache &cache;
  // 决定读取哪个节点版本，复制上下文不会延长事务的生命周期。
  Transaction &trans;
};

// 正向树按逻辑地址划分键域，反向树按物理地址划分键域。
template <typename bound_t>
struct fixed_kv_node_meta_t {
  // 节点负责的下界也用于沿父节点的分隔键找回子槽位。
  bound_t begin = min_max_t<bound_t>::min;
  // 上界不属于本节点，初始时与下界相同，表示空区间。
  bound_t end = min_max_t<bound_t>::min;
  // 叶层为 1，每向上一级加 1，默认的 0 尚未指定有效层级。
  depth_t depth = 0;

  // 从子节点回溯时核对层级和路由键，这里只检查子区间的起点。
  bool is_parent_of(const fixed_kv_node_meta_t &other) const {
    // 祖先也可能覆盖该键，只有相差一层才可能是直接父节点。
    return (depth == other.depth + 1) &&
      (begin <= other.begin) &&
      (end > other.begin);
  }

  // 相邻节点共用分界键，恰好命中分界时归右侧节点。
  bool is_in_range(const bound_t key) const {
    return begin <= key && end > key;
  }

  // 布局层传入右半部的首键，分裂只改变两边的覆盖范围，保留原层级。
  std::pair<fixed_kv_node_meta_t, fixed_kv_node_meta_t> split_into(bound_t pivot) const {
    return std::make_pair(
      fixed_kv_node_meta_t{begin, pivot, depth},
      fixed_kv_node_meta_t{pivot, end, depth});
  }

  // 调用方按键序传入相邻节点，合并后撤掉两者之间的分界。
  static fixed_kv_node_meta_t merge_from(
    const fixed_kv_node_meta_t &lhs, const fixed_kv_node_meta_t &rhs) {
    // 跨层合并会破坏父子路由的深度约束。
    ceph_assert(lhs.depth == rhs.depth);
    return fixed_kv_node_meta_t{lhs.begin, rhs.end, lhs.depth};
  }

  // 重分配条目后用新的分隔键同时更新左右边界，保持总覆盖范围不变。
  static std::pair<fixed_kv_node_meta_t, fixed_kv_node_meta_t>
  rebalance(const fixed_kv_node_meta_t &lhs, const fixed_kv_node_meta_t &rhs, bound_t pivot) {
    // 两个替换节点共用左节点的深度，要求原节点同层。
    ceph_assert(lhs.depth == rhs.depth);
    return std::make_pair(
      fixed_kv_node_meta_t{lhs.begin, pivot, lhs.depth},
      fixed_kv_node_meta_t{pivot, rhs.end, lhs.depth});
  }

  // 用是否覆盖整个键域识别根，只有一层的树也可由叶节点充当根。
  bool is_root() const {
    return begin == min_max_t<bound_t>::min && end == min_max_t<bound_t>::max;
  }
};

template <typename bound_t>
inline std::ostream &operator<<(
  std::ostream &lhs,
  const fixed_kv_node_meta_t<bound_t> &rhs)
{
  return lhs << "btree_node_meta_t("
	     << "begin=" << rhs.begin
	     << ", end=" << rhs.end
	     << ", depth=" << rhs.depth
	     << ")";
}

/**
 * fixed_kv_node_meta_le_t
 *
 * On disk layout for fixed_kv_node_meta_t
 */
// 紧凑布局按固定顺序保存两端边界和深度，供节点缓冲区直接存取。
template <typename bound_le_t>
struct __attribute__((packed)) fixed_kv_node_meta_le_t {
  // 下界采用对应地址类型的盘上编码。
  bound_le_t begin = bound_le_t(0);
  // 盘上保留排他上界，读回时无需推算最后一个键。
  bound_le_t end = bound_le_t(0);
  // 深度按小端保存，零值与内存中的未定层级对应。
  depth_le_t depth = init_depth_le(0);

  // 默认构造沿用字段初值，尚未填入节点的实际范围。
  fixed_kv_node_meta_le_t() = default;
  // 复制已编码的元数据时沿用原有字节序。
  fixed_kv_node_meta_le_t(
    const fixed_kv_node_meta_le_t<bound_le_t> &) = default;
  // 写入布局时分别编码地址边界，再将层级转为小端。
  explicit fixed_kv_node_meta_le_t(
    const fixed_kv_node_meta_t<typename bound_le_t::orig_type> &val)
    : begin(val.begin),
      end(val.end),
      depth(init_depth_le(val.depth)) {}

  // 读回原地址类型后即可按键序比较范围并校验父子关系。
  operator fixed_kv_node_meta_t<typename bound_le_t::orig_type>() const {
    return fixed_kv_node_meta_t<typename bound_le_t::orig_type>{
	    begin, end, depth };
  }
};

namespace lba {

/**
 * lba_map_val_t
 *
 * struct representing a single lba mapping
 */
// 正向树的键给出逻辑起点，叶值描述这段逻辑空间如何找到数据。
struct lba_map_val_t {
  // 从逻辑起点算起的字节数，范围查询用它判断首条映射是否与请求相交。
  extent_len_t len = 0;  ///< length of mapping
  // 直接映射保存物理地址，间接映射保存局部克隆标识，需结合当前键重建中间键。
  pladdr_t pladdr;         ///< direct addr of mapping or
			   //	laddr of a direct lba mapping(see btree_lba_manager.h)
  // 提升到缓存层时可保留原物理地址，降级时恢复该地址并将影子地址清为 P_ADDR_NULL。
  paddr_t shadow_paddr;
  // 映射引用计数降到零时，LBA 管理器从树中移除该项。
  extent_ref_count_t refcount = 0; ///< refcount
  // 事务管理器经直接映射读取数据块时，把这里的校验值传给缓存。
  checksum_t checksum = 0; ///< checksum of original block written at paddr (TODO)
  // 标识所映射的数据块类型，读取实际类型的游标接口要求已脱离 NONE 初值。
  extent_types_t type = extent_types_t::NONE;

  // 默认值尚未描述有长度的映射。
  lba_map_val_t() = default;
  // 用调用方提供的地址和引用状态组成一条叶值，逻辑起点由树键另存。
  lba_map_val_t(
    extent_len_t len,
    pladdr_t pladdr,
    paddr_t shadow_paddr,
    extent_ref_count_t refcount,
    checksum_t checksum,
    extent_types_t type)
    : len(len), pladdr(pladdr), shadow_paddr(shadow_paddr),
      refcount(refcount), checksum(checksum), type(type) {}
  // 所有字段都参与比较，只有影子地址或引用计数变化也会判为不同。
  bool operator==(const lba_map_val_t&) const = default;
};

std::ostream& operator<<(std::ostream& out, const lba_map_val_t&);

/**
 * lba_map_val_le_t
 *
 * On disk layout for lba_map_val_t.
 */
// 正向叶的定长盘上值，直接和间接映射共用同一个地址字段。
struct __attribute__((packed)) lba_map_val_le_t {
  // 小端长度仍以字节计。
  extent_len_le_t len = init_extent_len_le(0);
  // 编码时保留物理地址与局部克隆标识的区别。
  pladdr_le_t pladdr;
  // 影子地址独立编码，读回后仍可判断是否能恢复原位置。
  paddr_le_t shadow_paddr;
  // 保存映射的引用数，与内存中持有游标的引用数无关。
  extent_ref_count_le_t refcount{0};
  // 保存对应数据块的校验值，作用范围不含整个叶节点。
  checksum_le_t checksum{0};
  // 未填充时使用盘上类型上界，写入实际映射时由其类型覆盖。
  extent_types_le_t type{EXTENT_TYPES_MAX};

  // 默认构造保留各盘上字段的初始编码。
  lba_map_val_le_t() = default;
  // 在布局间复制同类值时无需解码地址。
  lba_map_val_le_t(const lba_map_val_le_t &) = default;
  // 从内存值构造紧凑记录，长度和两个地址分别使用对应的盘上表示。
  explicit lba_map_val_le_t(const lba_map_val_t &val)
    : len(init_extent_len_le(val.len)),
      pladdr(pladdr_le_t(val.pladdr)),
      shadow_paddr(paddr_le_t(val.shadow_paddr)),
      refcount(val.refcount),
      checksum(val.checksum),
      type(static_cast<extent_types_le_t>(val.type)) {}

  // 读叶槽位时还原各字段，间接映射仍需由上层查找直接映射。
  operator lba_map_val_t() const {
    return lba_map_val_t{
      len,
      pladdr,
      shadow_paddr,
      refcount,
      checksum,
      static_cast<extent_types_t>(type)};
  }
};

} // namespace lba

namespace backref {

// 反向树以物理起点为键，回收器据此取得待核实的区间及其归属。
struct backref_map_val_t {
  // 物理区间的字节数，起点早于扫描范围的条目也可能与其重叠。
  extent_len_t len = 0;	///< length of extents
  // 回查逻辑块是否仍存活时，以此地址和长度查询当前正向映射。
  laddr_t laddr = L_ADDR_MIN; ///< logical address of extents
  // 回收时据此区分逻辑块与需要按物理节点核实的块。
  extent_types_t type = extent_types_t::NONE;

  // 默认构造的零长度值尚未指定有效块类型。
  backref_map_val_t() = default;
  // 记录物理键对应的长度、逻辑地址及块类型，供区间扫描取回。
  backref_map_val_t(
    extent_len_t len,
    laddr_t laddr,
    extent_types_t type)
    : len(len), laddr(laddr), type(type) {}

  // 相等只要求长度和逻辑地址一致，调用方不能据此推断块类型也相同。
  bool operator==(const backref_map_val_t& rhs) const noexcept {
    return len == rhs.len && laddr == rhs.laddr;
  }
};

std::ostream& operator<<(std::ostream &out, const backref_map_val_t& val);

// 反向叶的定长盘上值，物理地址保存在键区。
struct __attribute__((packed)) backref_map_val_le_t {
  // 区间字节数按小端写入。
  extent_len_le_t len = init_extent_len_le(0);
  // 用逻辑地址的盘上表示保存反查起点。
  laddr_le_t laddr = laddr_le_t(L_ADDR_MIN);
  // 即使内存值的相等比较跳过类型，持久化仍须保留它。
  extent_types_le_t type = 0;

  // 默认构造从零长度和最小逻辑地址开始。
  backref_map_val_le_t() = default;
  // 同类复制保留已编码的三个字段。
  backref_map_val_le_t(const backref_map_val_le_t &) = default;
  // 将反向映射转换为叶节点布局使用的小端字段。
  explicit backref_map_val_le_t(const backref_map_val_t &val)
    : len(init_extent_len_le(val.len)),
      laddr(val.laddr),
      type(extent_types_le_t(val.type)) {}

  // 读取槽位时一并恢复块类型，供回收器选择存活性检查路径。
  operator backref_map_val_t() const {
    return backref_map_val_t{len, laddr, (extent_types_t)type};
  }
};

} // namespace backerf

/**
 * BtreeCursor
 *
 * BtreeCursor is the type-erased wrapper for FixedKVBtree::iterator, stores
 * a key-value mapping's location and the snapshot of its data at construction
 * time.
 */
// 游标保留键和叶内位置，值仍从叶中读取，侵入式引用计数本身不提供跨线程同步。
template <typename key_t, typename val_t, typename ParentT>
struct BtreeCursor
  : public boost::intrusive_ref_counter<
      BtreeCursor<key_t, val_t, ParentT>, boost::thread_unsafe_counter> {
  // 树迭代器处理完叶边界后，将同一叶的引用、修改次数和槽位交给游标。
  BtreeCursor(
    op_context_t &ctx,
    TCachedExtentRef<ParentT> parent,
    uint64_t modifications,
    ParentT::iterator &&iter)
      // 复制的是引用上下文，接管叶引用后才能在原树迭代器销毁后继续定位。
      : ctx(ctx),
	parent(std::move(parent)),
	modifications(modifications),
	iter(std::move(iter)),
        // 尾后位置没有可读的键，以键域上界代表它，普通位置则单独保存键。
	key(iter == this->parent->end()
	    ? min_max_t<key_t>::max
	    : iter.get_key())
  {
    // 逻辑键只允许配正向映射值。
    if constexpr (std::is_same_v<key_t, laddr_t>) {
      static_assert(std::is_same_v<val_t, lba::lba_map_val_t>,
        "the value type of laddr_t for BtreeCursor should be lba_map_val_t");
    } else {
      // 余下的合法组合只有物理键与反向映射值。
      static_assert(std::is_same_v<key_t, paddr_t>,
        "the key type of BtreeCursor should be either laddr_t or paddr_t");
      static_assert(std::is_same_v<val_t, backref::backref_map_val_t>,
        "the value type should be either lba_map_val_t or backref_map_val_t");
    }
  }

  // 可见性绑定到这里借用的事务，回收器切换事务时会重建反向游标。
  op_context_t ctx;
  // 持有包含映射的叶节点，节点仍可能因树结构变化而失效。
  TCachedExtentRef<ParentT> parent;
  // 定位时记录的叶修改次数，刷新位置时须同步更新。
  uint64_t modifications;
  // 叶内迭代器指向原槽位或尾后位置，叶被改写后不能直接解引用。
  ParentT::iterator iter;
  // 与槽位分开保存的键，旧叶失效后仍能用它重新查树。
  key_t key = min_max_t<key_t>::null;

  // NOTE: The overhead of calling is_viewable() might be not negligible in the
  // case of the parent extent is stable and shared by multiple transactions.
  // The best practice is to only hold cursors whose parent is pending in
  // current transaction in the long term.
  // 仅当叶有效、修改次数一致且事务仍能看到该版本时，才可复用位置。
  bool is_viewable() const;

  // 在当前事务仍能使用该位置的前提下，判断是否已经越过叶内最后一项。
  bool is_end() const {
    assert(is_viewable());
    return iter == parent->end();
  }

  // 从当前叶值取得映射覆盖的字节数。
  extent_len_t get_length() const {
    // 先排除失效槽位，再排除可见但没有对应叶值的尾后位置。
    assert(is_viewable());
    assert(!is_end());
    return iter.get_val().len;
  }

  // 返回叶内槽位下标，重建树迭代器时还需配合叶引用和保存的键。
  uint16_t get_pos() const {
    return iter.get_offset();
  }

  // 直接读取保存的键，无需访问可能已经失效的叶内条目。
  key_t get_key() const {
    return key;
  }
};

template <typename key_t, typename val_t, typename ParentT>
std::ostream &operator<<(
  std::ostream &out, const BtreeCursor<key_t, val_t, ParentT> &cursor)
{
  if constexpr (std::is_same_v<key_t, laddr_t>) {
    out << "LBACursor(";
  } else {
    out << "BackrefCursor(";
  }
  out << (void*)cursor.parent.get()
      << "@" << cursor.iter.get_offset()
      << "#" << cursor.modifications;
  if (cursor.is_viewable()) {
    out << ",";
    if (cursor.is_end()) {
      return out << "END)";
    }
    return out << "," << cursor.iter.get_key()
	       << "~" << cursor.iter.get_val()
	       << ")";
  }
  return out;
}

} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::lba::lba_map_val_t> : fmt::ostream_formatter {};
#endif
