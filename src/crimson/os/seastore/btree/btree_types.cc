// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"
#include "crimson/os/seastore/lba/btree_lba_manager.h"

namespace crimson::os::seastore {

namespace lba {

std::ostream& operator<<(std::ostream& out, const lba_map_val_t& v)
{
  out << "lba_map_val_t(";
  if (v.shadow_paddr != P_ADDR_NULL) {
    out << '[' << v.pladdr << ',' << v.shadow_paddr << ']';
  } else {
    out << v.pladdr;
  }
  return out << "~0x" << std::hex << v.len
             << ", type=" << (extent_types_t)v.type
             << ", checksum=0x" << v.checksum
             << ", refcount=" << std::dec << v.refcount
             << ", type=" << v.type
             << ")";
}

} // namespace lba

namespace backref {

std::ostream& operator<<(std::ostream &out, const backref_map_val_t& val) {
  return out << "backref_map_val_t("
	     << val.laddr
	     << "~0x" << std::hex << val.len << std::dec
	     << ")";
}

} // namespace backref

namespace {
// 两棵树共用游标检查，按键类型选择记录修改次数的具体叶节点。
template <typename key_t, typename T>
bool modified_since(T &&extent, uint64_t iter_modifications) {
  using backref::BackrefLeafNode;
  using lba::LBALeafNode;
  // 逻辑地址索引正向映射，向下转换前核对缓存块的实际类型。
  if constexpr (std::is_same_v<key_t, laddr_t>) {
    assert(extent->get_type() == extent_types_t::LADDR_LEAF);
    auto leaf = extent->template cast<LBALeafNode>();
    // 叶节点要求快照计数不超过当前值，计数不同就不能沿用旧槽位。
    return leaf->modified_since(iter_modifications);
  } else {
    // 物理地址索引反向映射，比较的是反向树叶自身的修改次数。
    assert(extent->get_type() == extent_types_t::BACKREF_LEAF);
    auto leaf = extent->template cast<BackrefLeafNode>();
    return leaf->modified_since(iter_modifications);
  }
}
}

// 先检查保存的位置是否仍可信，再检查所属事务能否继续读取这个版本。
template <typename key_t, typename val_t, typename ParentT>
bool BtreeCursor<key_t, val_t, ParentT>::is_viewable() const {
  LOG_PREFIX(BtreeCursor::is_viewable());
  // 引用只维持叶对象的生命周期，失效时短路，避免对失效块查询事务视图。
  if (!parent->is_valid() ||
      // 即使目标键没被删除，在它之前插入一项也可能改变它的下标。
      modified_since<key_t>(parent, modifications)) {
    // 这里只拒绝复用，LBA 游标可由 refresh 按保存的键重新定位。
    return false;
  }

  // 待提交叶须属于本事务，稳定叶若已被本事务另建修改副本或淘汰则不可见。
  auto [viewable, state] = parent->is_viewable_by_trans(ctx.trans);
  SUBTRACET(seastore_cache, "{} with viewable state {}",
            ctx.trans, *parent, state);
  return viewable;
}

// 为正向查址和按物理区间反查分别实例化游标的事务可见性检查。
template struct BtreeCursor<laddr_t, lba::lba_map_val_t, lba::LBALeafNode>;
template struct BtreeCursor<paddr_t, backref::backref_map_val_t, backref::BackrefLeafNode>;

} // namespace crimson::os::seastore
