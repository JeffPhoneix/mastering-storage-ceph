// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <memory>
#include <string.h>

#include "include/buffer.h"
#include "include/byteorder.h"

#include "crimson/os/seastore/lba/btree_lba_manager.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/logical_child_node.h"

SET_SUBSYS(seastore_lba);

namespace crimson::os::seastore::lba {

std::ostream &LBALeafNode::print_detail(std::ostream &out) const
{
  out << ", size=" << this->get_size()
      << ", meta=" << this->get_meta()
      << ", modifications=" << this->modifications
      << ", my_tracker=" << (void*)this->my_tracker;
  if (this->my_tracker) {
    out << ", my_tracker->parent=" << (void*)this->my_tracker->get_parent().get();
  }
  return out << ", root_block=" << (void*)this->parent_of_root.get();
}

// 以调用方给出的块或记录基址还原叶内的相对物理地址。
void LBALeafNode::resolve_relative_addrs(paddr_t base)
{
  LOG_PREFIX(LBALeafNode::resolve_relative_addrs);
  // 每个槽位独立编码，整页读入后要逐项检查。
  for (auto i: *this) {
    auto val = i->get_val();
    // 间接项保存克隆标识，已解析的物理地址也不能再次叠加基址。
    if (val.pladdr.is_paddr() &&
	val.pladdr.get_paddr().is_relative()) {
      // 用相对量得到实际位置，保留长度、引用计数和校验值。
      val.pladdr = base.add_relative(val.pladdr.get_paddr());
      TRACE("{} -> {}", i->get_val().pladdr, val.pladdr);
      // 将改过的值写回页内布局，后续查找才能看到解析结果。
      i->set_val(val);
    }
  }
}

// 在事务持有的叶版本中改值，保留原键和槽位。
void LBALeafNode::update(
  internal_const_iterator_t iter,
  lba_map_val_t val,
  modification_t mod)
{
  LOG_PREFIX(LBALeafNode::update);
  // 写入必须已经归属事务，稳定页不能直接作为修改目标。
  assert(this->t != nullptr);
  SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}",
    this->t->get_trans_id(),
    iter.get_offset());
  // 只有用户修改推进游标版本，同步地址时保留现有定位。
  if (likely(mod == modification_t::USER_MODIFY)) {
    this->on_modify();
  }
  // 仅物理地址参与转换，新叶将记录相对量改为本块相对量。
  if (val.pladdr.is_paddr()) {
    val.pladdr = maybe_generate_relative(val.pladdr.get_paddr());
  }
  // 修改已有页时同时积累增量，新建页通过整页写出。
  return this->journal_update(
    iter,
    val,
    this->maybe_get_delta_buffer());
}

// 在给定槽位插入逻辑区间，返回指向新项的位置。
LBALeafNode::internal_const_iterator_t LBALeafNode::insert(
  internal_const_iterator_t iter,
  laddr_t addr,
  lba_map_val_t val)
{
  LOG_PREFIX(LBALeafNode::insert);
  // 上层须先取得属于当前事务的可写叶。
  assert(this->t != nullptr);
  SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, key {}",
    this->t->get_trans_id(),
    iter.get_offset(),
    addr);
  // 插入会改变后续槽号，旧游标可据修改计数重新定位。
  this->on_modify();
  // 间接项保留原编码，直接项按叶的写入方式选择相对基址。
  if (val.pladdr.is_paddr()) {
    val.pladdr = maybe_generate_relative(val.pladdr.get_paddr());
  }
  // 在页内移位并写入键值，只有修改已有页才提供增量缓冲。
  this->journal_insert(
    iter,
    addr,
    val,
    this->maybe_get_delta_buffer());
  // 原插入位置现在对应新键。
  return iter;
}

// 以保存的逻辑键校正游标，按父叶状态决定是否重新走树。
base_iertr::future<> LBACursor::refresh()
{
  LOG_PREFIX(LBACursor::refresh);

  // 先取得本事务的树视图，跨页重查也使用同一上下文。
  auto btree = co_await get_btree<LBABtree>(ctx.cache, ctx);
  ctx.trans.cursor_stats.num_refresh_parent_total++;

  // 父叶已失效时，其槽号和页内搜索范围都不能复用。
  if (!parent->is_valid()) {
    ctx.trans.cursor_stats.num_refresh_invalid_parent++;
    SUBTRACET(
      seastore_lba,
      "cursor {} parent is invalid, re-search from scratch",
       ctx.trans, *this);
    // 从根重新查找，等待路径上的节点可读。
    lba::LBABtree::iterator it = co_await btree.lower_bound(
      ctx, this->get_laddr());
    // 刷新要求原键仍在，不能把相邻的后继当作原映射。
    assert(this->get_laddr() == it.get_key());
    // 用新叶和页内下标一起重建迭代器。
    iter = LBALeafNode::iterator(
      it.get_leaf_node().get(),
      it.get_leaf_pos());
    // 持有新父叶并记录本次定位时的修改计数。
    auto leaf = it.get_leaf_node();
    parent = leaf;
    modifications = leaf->modifications;
    co_return;
  }
  // 有效父叶只能来自稳定版本或本事务的待提交版本。
  assert(parent->is_stable() ||
    parent->is_pending_in_trans(ctx.trans.get_trans_id()));
  auto leaf = parent->cast<lba::LBALeafNode>();
  // 对自己的待提交叶，比较修改计数即可判断槽号是否过期。
  if (leaf->is_pending_in_trans(ctx.trans.get_trans_id())) {
    // 计数改变时继续走到下方的页内查找。
    if (leaf->modified_since(modifications)) {
      ctx.trans.cursor_stats.num_refresh_modified_viewable_parent++;
      SUBTRACET(seastore_lba, "cursor {} pending leaf modified, re-lower_bound",
        ctx.trans, *this);
    } else {
      // no need to refresh
      // 未发生影响定位的修改，可直接复用原槽。
      co_return;
    }
  } else {
    // 稳定叶可能已有本事务的写时复制版本，按键确定应读哪一页。
    auto [viewable, l] = leaf->resolve_transaction(ctx.trans, get_laddr());
      SUBTRACET(seastore_lba, "cursor: {} viewable: {}",
        ctx.trans, *this, viewable);
    // 原页不可见时把游标改挂到解析出的替代叶。
    if (!viewable) {
      leaf = l;
      ctx.trans.cursor_stats.num_refresh_unviewable_parent++;
      parent = leaf;
    } else {
      // 稳定页仍可见且对象相同，原迭代器继续有效。
      assert(leaf.get() == l.get());
      assert(leaf->is_stable());
      co_return;
    }
  }

  // 记录新版本并在当前页内重定位，不再从根下降。
  modifications = leaf->modifications;
  iter = leaf->lower_bound(get_laddr());
  if (iter == leaf->end()) {
    SUBTRACET(seastore_lba, "cursor {} lower_bound({}) -> end",
      ctx.trans, *this, get_laddr());
  } else {
    SUBTRACET(seastore_lba, "cursor {} lower_bound({}) -> {}",
      ctx.trans, *this, get_laddr(), iter.get_key());
  }
  // 允许停在页尾，落到其他有效键则违反刷新约定。
  assert(iter == leaf->end() || iter.get_key() == get_laddr());
  assert(is_viewable());
}

}
