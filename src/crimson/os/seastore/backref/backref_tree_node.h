// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/btree/fixed_kv_node.h"

namespace crimson::os::seastore {
class LogicalChildNode;
}

namespace crimson::os::seastore::backref {

// 节点元数据用物理地址界定子树的键区间，并记录节点深度。
using backref_node_meta_t = fixed_kv_node_meta_t<paddr_t>;
// 写入节点时将区间边界和深度编码为小端格式。
using backref_node_meta_le_t = fixed_kv_node_meta_le_t<paddr_le_t>;

/**
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]               4B
 *   size       : ceph_le32[1]               4B
 *   meta       : backref_node_meta_le_t[1]  20B
 *   keys       : paddr_le_t[CAPACITY]       (254*8)B
 *   values     : paddr_le_t[CAPACITY]       (254*8)B
 *                                           = 4092B
 *
 * TODO: make the above capacity calculation part of FixedKVNodeLayout
 * TODO: the above alignment probably isn't portable without further work
 */
// 内部节点每个槽保存分隔键和子节点地址，容量按槽数计算。
constexpr size_t INTERNAL_NODE_CAPACITY = 254;

/**
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]                    4B
 *   size       : ceph_le32[1]                    4B
 *   meta       : backref_node_meta_le_t[1]       20B
 *   keys       : paddr_le_t[CAPACITY]            (140*8)B
 *   values     : backref_map_val_le_t[CAPACITY]  (140*21)B
 *                                                = 4088B
 *
 * TODO: update FixedKVNodeLayout to handle the above calculation
 * TODO: the above alignment probably isn't portable without further work
 */
// 叶值还要容纳长度、逻辑地址和类型，同一块内可放的条目更少。
constexpr size_t LEAF_NODE_CAPACITY = 140;

// 以物理地址为键的公共节点接口供树遍历不同层级。
using BackrefNode = FixedKVNode<paddr_t>;

// 内部节点按物理区间选择子树，值指向下一级节点。
class BackrefInternalNode
  : public FixedKVInternalNode<
      INTERNAL_NODE_CAPACITY,
      paddr_t, paddr_le_t,
      BACKREF_NODE_SIZE,
      BackrefInternalNode> {
  // 布局变化后在编译期核对全部槽位能否装入一个节点。
  static_assert(
    check_capacity(BACKREF_NODE_SIZE),
    "INTERNAL_NODE_CAPACITY doesn't fit in BACKREF_NODE_SIZE");
public:
  // 父层路由和子树边界使用同一种物理地址键。
  using key_type = paddr_t;
  // 取零关闭子指针数组按固定步长扩缩的分支。
  static constexpr uint32_t CHILD_VEC_UNIT = 0;
  // 把缓存创建或复制节点时的参数原样转给通用内部节点。
  template <typename... T>
  BackrefInternalNode(T&&... t) :
    FixedKVInternalNode(std::forward<T>(t)...) {}

  // 缓存按此类型区分反向树内部节点和叶节点。
  static constexpr extent_types_t TYPE = extent_types_t::BACKREF_INTERNAL;

  // 通过通用区间接口访问时仍能识别内部节点。
  extent_types_t get_type() const final {
    return TYPE;
  }
};
// 持有内部节点引用，使异步查找期间的路径节点保持存活。
using BackrefInternalNodeRef = BackrefInternalNode::Ref;

// 叶节点用物理起点索引区间信息，叶值不持有子节点指针。
class BackrefLeafNode
  : public FixedKVLeafNode<
      LEAF_NODE_CAPACITY,
      paddr_t, paddr_le_t,
      backref_map_val_t, backref_map_val_le_t,
      BACKREF_NODE_SIZE,
      BackrefInternalNode,
      BackrefLeafNode> {
  // 按小端键值的实际布局检查叶槽容量。
  static_assert(
    check_capacity(BACKREF_NODE_SIZE),
    "LEAF_NODE_CAPACITY doesn't fit in BACKREF_NODE_SIZE");
public:
  // 叶键是被映射区间的物理起点，与叶节点自身的存放地址无关。
  using key_type = paddr_t;
  // 由通用叶节点构造缓存中的节点实例。
  template <typename... T>
  BackrefLeafNode(T&&... t) :
    FixedKVLeafNode(std::forward<T>(t)...) {}

  // 回收路径据此选择叶层的存活检查。
  static constexpr extent_types_t TYPE = extent_types_t::BACKREF_LEAF;

  // 从缓存区间的多态接口返回叶节点类型。
  extent_types_t get_type() const final  {
    return TYPE;
  }

  // 在树已选定的槽位插入一条物理区间映射。
  const_iterator insert(
    const_iterator iter,
    paddr_t key,
    backref_map_val_t val) final {
    // 只有处于待修改状态的旧节点才提供增量缓冲，布局层始终执行插入。
    journal_insert(
      iter,
      key,
      val,
      maybe_get_delta_buffer());
    // 插入后原槽位对应新条目，调用方可据此构造游标。
    return iter;
  }

  // 保留物理键并整体替换叶值，这里无需按修改种类区分子指针操作。
  void update(
    const_iterator iter,
    backref_map_val_t val,
    modification_t) final {
    // 有增量缓冲时先按原键记录新值，再改写槽位。
    return journal_update(
      iter,
      val,
      maybe_get_delta_buffer());
  }

  // 删除指定槽位，并在需要增量时保留移位前的物理键。
  void remove(const_iterator iter) final {
    return journal_remove(
      iter,
      maybe_get_delta_buffer());
  }

  // 重写只需通用层复制叶内容，没有下级节点需要重新挂接。
  void do_on_rewrite(Transaction &t, CachedExtent &extent) final {}
  // 替换旧版本时无需从旧叶接管子指针。
  void do_on_replace_prior() final {}
  // 叶值只保存区间信息，提交前无需同步子节点状态。
  void do_prepare_commit() final {}


  // 分裂后的映射由通用层分配到左右叶，无附属引用要拆分。
  void on_split(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right) final {}

  // 合并键值后无需合并额外的子节点关系。
  void on_merge(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right) final {}

  // 重新平衡只移动映射槽位，不按分界下标迁移子指针。
  void on_balance(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right,
    uint32_t pivot_idx,
    BackrefLeafNode &replacement_left,
    BackrefLeafNode &replacement_right) final {}

  // 分裂时不维护叶下子节点的复制来源和目标。
  void adjust_copy_src_dest_on_split(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right) final {}

  // 合并时无需把两侧的复制关系转给新叶。
  void adjust_copy_src_dest_on_merge(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right) final {}

  // 两片替换叶无需按分界位置重建复制关系。
  void adjust_copy_src_dest_on_balance(
    Transaction &t,
    BackrefLeafNode &left,
    BackrefLeafNode &right,
    uint32_t pivot_idx,
    BackrefLeafNode &replacement_left,
    BackrefLeafNode &replacement_right) final {}
  // backref leaf nodes don't have to resolve relative addresses
  // 物理键已是绝对地址，叶值中也没有要按块基址换算的物理指针。
  void resolve_relative_addrs(paddr_t base) final {}

  // 读取一段叶值时可直接使用其中的逻辑地址。
  void node_resolve_vals(iterator from, iterator to) const final {}

  // 写回该段叶值也无需执行逆向地址换算。
  void node_unresolve_vals(iterator from, iterator to) const final {}
};
// 叶引用让游标在树遍历结束后仍能持有对应的缓存页。
using BackrefLeafNodeRef = BackrefLeafNode::Ref;

// 游标保留叶位置和修改计数，供回收事务检查原映射是否仍可读。
struct BackrefCursor :
  BtreeCursor<paddr_t, backref::backref_map_val_t, BackrefLeafNode>
{
  // 通用游标把物理键、反向映射值和所属叶类型绑定在一起。
  using Base = BtreeCursor<paddr_t,
			   backref::backref_map_val_t,
			   BackrefLeafNode>;
  // 沿用基类构造过程，从叶迭代器保存键快照。
  using Base::BtreeCursor;
  // 物理起点直接取自游标构造时保存的键。
  paddr_t get_paddr() const {
    // 禁止把尚未解析的相对地址交给回收路径。
    assert(key.is_absolute());
    return key;
  }
  // 逻辑地址来自当前叶槽，读取前必须验证位置。
  laddr_t get_laddr() const {
    // 叶已失效、修改计数变化或事务不可见时不能沿用原槽。
    assert(is_viewable());
    // 尾位置只表示遍历完成，没有映射值。
    assert(!is_end());
    return iter.get_val().laddr;
  }
  // 取出被映射区间的类型，供回收方选择对应的读取路径。
  extent_types_t get_type() const {
    // 尾位置检查同时通过基类校验游标可见性。
    assert(!is_end());
    return iter.get_val().type;
  }

  // 回收从读事务转入写事务时沿用原叶位置，不重新查树。
  BackrefCursor* renew_cursor(Transaction &t) {
    // 保留同一缓存，把可见性检查切换到接收游标的事务。
    auto c = op_context_t{ctx.cache, t};
    // 转移叶引用和迭代器并保留原修改计数，换事务不会刷新叶版本。
    return new BackrefCursor(
      c,
      std::move(parent),
      modifications,
      std::move(iter));
  }

};
// 映射对象通过侵入式引用计数管理游标寿命。
using BackrefCursorRef = boost::intrusive_ptr<BackrefCursor>;

} // namespace crimson::os::seastore::backref

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::backref::backref_map_val_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::backref::BackrefInternalNode> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::backref::BackrefLeafNode> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::backref::backref_node_meta_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::backref::BackrefCursor> : fmt::ostream_formatter {};
#endif
