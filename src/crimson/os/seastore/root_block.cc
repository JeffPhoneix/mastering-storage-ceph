// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/root_block.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"
#include "crimson/os/seastore/linked_tree_node.h"

namespace crimson::os::seastore {

// 缓存替换旧根版本时，分别恢复逻辑地址树和反向引用树的内存链接。
void RootBlock::on_replace_prior(Transaction &t) {
  // 新版本缺少链接或正在重写时沿用旧树根，普通事务已有的新链接保留。
  if (!lba_root_node ||
      // for rewrite transactions, we keep the prior extents instead of
      // the new ones.
      // A rewritten root is a fresh extent, so this link is stale, see
      // RootChildNode::set_root_parent_from_rewritten_prior().
      is_rewrite_transaction(t.get_src())) {
    // 从当前修改版本关联的前一实例取得可继承的根节点。
    auto &prior = static_cast<RootBlock&>(*get_prior_instance());
    // 旧版本未缓存逻辑地址树根时不在这里触发读盘。
    if (prior.lba_root_node) {
      // 用带引用计数的当前根块作为重新链接的父对象。
      RootBlockRef this_ref = this;
      // 先按公共逻辑地址树节点读取深度，再选择具体节点类型。
      auto lba_root = static_cast<
	lba::LBANode*>(prior.lba_root_node);
      // 深度大于一表示根下还有子层，须按内部节点重新建立链接。
      if (likely(lba_root->range.depth > 1)) {
	// 将旧内部节点接到当前根块，更新对应的父子关系。
	TreeRootLinker<RootBlock, lba::LBAInternalNode>::link_root(
	  this_ref,
	  static_cast<lba::LBAInternalNode*>(prior.lba_root_node)
	);
      } else {
	// 其余合法根只能是深度一的叶节点，转换前检查该前提。
	assert(lba_root->range.depth == 1);
	// 单层树直接把旧叶节点连接到新根块。
	TreeRootLinker<RootBlock, lba::LBALeafNode>::link_root(
	  this_ref,
	  static_cast<lba::LBALeafNode*>(prior.lba_root_node)
	);
      }
    }
  }
  // 反向引用树独立判断，逻辑地址树是否换根不决定这里的选择。
  if (!backref_root_node ||
      // for rewrite transactions, we keep the prior extents instead of
      // the new ones.
      is_rewrite_transaction(t.get_src())) {
    // 仍从同一前一版本读取反向引用树链接。
    auto &prior = static_cast<RootBlock&>(*get_prior_instance());
    // 没有缓存的旧树根时跳过，不凭盘上地址构造内存指针。
    if (prior.backref_root_node) {
      // 为反向引用树的链接操作持有当前根块引用。
      RootBlockRef this_ref = this;
      // 先借用通用反向引用节点以检查树深度。
      auto backref_root = static_cast<
	backref::BackrefNode*>(prior.backref_root_node);
      // 多层树需要内部节点类型的链接器。
      if (likely(backref_root->range.depth > 1)) {
	// 将旧反向引用内部根关联到当前根块。
	TreeRootLinker<RootBlock, backref::BackrefInternalNode>::link_root(
	  this_ref,
	  static_cast<backref::BackrefInternalNode*>(prior.backref_root_node)
	);
      } else {
	// 排除零等非法深度，确保下方按叶节点解释有效。
	assert(backref_root->range.depth == 1);
	// 单层反向引用树直接恢复叶根与当前根块的关系。
	TreeRootLinker<RootBlock, backref::BackrefLeafNode>::link_root(
	  this_ref,
	  static_cast<backref::BackrefLeafNode*>(prior.backref_root_node)
	);
      }
    }
  }
}

} // namespace crimson::os::seastore
