// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <seastar/core/metrics.hh>

#include "include/buffer.h"
#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/lba/btree_lba_manager.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_lba);
/*
 * levels:
 * - INFO:  mkfs
 * - DEBUG: modification operations
 * - TRACE: read operations, DEBUG details
 */

/**
 * \file
 * This file implements BtreeLBAManager - the LBA (logical → physical) address
 * translation layer.
 */

template <> struct fmt::formatter<
  crimson::os::seastore::lba::LBABtree::iterator>
    : public fmt::formatter<std::string_view>
{
  using Iter = crimson::os::seastore::lba::LBABtree::iterator;

  template <typename FmtCtx>
  auto format(const Iter &iter, FmtCtx &ctx) const
      -> decltype(ctx.out()) {
    if (iter.is_end()) {
      return fmt::format_to(ctx.out(), "end");
    }
    return fmt::format_to(ctx.out(), "{}~{}", iter.get_key(), iter.get_val());
  }
};

// -------------------------------------------------------------------------
// Template specializations for the LBA tree.
// These wire the generic FixedKVBtree infrastructure to the LBA-specific
// root, stats, and node types.
// -------------------------------------------------------------------------

namespace crimson::os::seastore {

/** get_tree_stats<LBABtree> → Transaction::lba_tree_stats */
// 将通用树操作产生的统计归入当前事务的 LBA 树。
template <typename T>
Transaction::tree_stats_t& get_tree_stats(Transaction &t)
{
  return t.get_lba_tree_stats();
}

// 为逻辑地址树生成对应的统计访问入口。
template Transaction::tree_stats_t&
get_tree_stats<
  crimson::os::seastore::lba::LBABtree>(
  Transaction &t);

/** get_phy_tree_root<LBABtree> → root_t::lba_root (paddr + depth of tree root) */
// 选取根块中保存 LBA 根物理地址和深度的字段。
template <typename T>
phy_tree_root_t& get_phy_tree_root(root_t &r)
{
  return r.lba_root;
}

// 显式实例化使通用树能按具体树类型取得根描述。
template phy_tree_root_t&
get_phy_tree_root<
  crimson::os::seastore::lba::LBABtree>(root_t &r);

/**
 * Synchronous root-node fetch: returns the LBA root node extent from cache.
 * If the root_block is pending (being mutated), the root node is fetched
 * from the prior (stable) instance.  Asserts the node is in cache.
 */
// 同步路径要求根节点已经在缓存中，不能在这里等待装载。
template <>
CachedExtentRef get_phy_tree_root_node_sync<
  crimson::os::seastore::lba::LBABtree>(
  const RootBlockRef &root_block, op_context_t c)
{
  // 先看当前根块是否已经关联本事务要使用的根页。
  auto lba_root = root_block->lba_root_node;
  // 只有待提交根块才允许在缺少链接时借用前一版本。
  if (!lba_root) {
    ceph_assert(root_block->is_pending());
    // 根块的其他字段可能已修改，未换根时仍沿用旧页。
    auto &prior = static_cast<RootBlock&>(*root_block->get_prior_instance());
    lba_root = prior.lba_root_node;
  } else {
    // 直接链接的新根页应与根块的待提交状态相符。
    ceph_assert(lba_root->is_initial_pending()
      == root_block->is_pending());
  }
  // 同步查找没有读盘后备路径，缺根违反调用前提。
  ceph_assert(lba_root);
  // 按事务选择缓存中的可见版本，避免直接返回其他视图的页。
  auto ret = c.cache.peek_extent_viewable_by_trans(c.trans, lba_root);
  return ret;
}

/**
 * Async root-node fetch: returns (found, future<node>).  If the root node
 * pointer is known (lba_root_node != null), returns {true, future} that
 * resolves via get_extent_viewable_by_trans (may block if not yet readable).
 * Otherwise returns {false, ready-future} signaling the caller should fall
 * back to reading from disk via get_internal_node/get_leaf_node.
 */
// 返回是否已有根链接以及取得可见页的异步结果。
template <>
const get_phy_tree_root_node_ret get_phy_tree_root_node<
  crimson::os::seastore::lba::LBABtree>(
  const RootBlockRef &root_block, op_context_t c)
{
  // 先检查当前根块，已换根时不能优先访问旧树。
  auto lba_root = root_block->lba_root_node;
  if (lba_root) {
    // 初次待写的根页只能挂在待提交根块上。
    ceph_assert(lba_root->is_initial_pending()
      == root_block->is_pending());
    // 命中链接后仍可能等待在途写入，调用者需继续等待返回的结果。
    return {true,
            c.cache.get_extent_viewable_by_trans(c.trans, lba_root)};
  // 当前根块待提交却没有新链接时，尝试沿用稳定根块的链接。
  } else if (root_block->is_pending()) {
    auto &prior = static_cast<RootBlock&>(*root_block->get_prior_instance());
    lba_root = prior.lba_root_node;
    // 旧根提供定位线索，实际返回版本仍按本事务解析。
    if (lba_root) {
      return {true,
              c.cache.get_extent_viewable_by_trans(c.trans, lba_root)};
    } else {
      // 两个版本都未挂根页，通知通用树按根地址和深度装载。
      return {false,
              Cache::get_extent_iertr::make_ready_future<CachedExtentRef>()};
    }
  } else {
    // 稳定根块没有前一版本可查，空结果只表示未命中内存链接。
    return {false,
            Cache::get_extent_iertr::make_ready_future<CachedExtentRef>()};
  }
}

/**
 * TreeRootLinker specialization for LBA tree.  Bidirectionally links the
 * RootBlock and the LBA root node (internal or leaf) so that the tree can
 * be traversed from the root, and the root node can find its way back to
 * the RootBlock.
 */
// 内部根和叶根共用根块中的 LBA 链接槽。
template <typename RootT>
class TreeRootLinker<RootBlock, RootT> {
public:
  // 建立根块到页的快捷入口，并让根页能反查所属根块。
  static void link_root(RootBlockRef &root_block, RootT* lba_root) {
    root_block->lba_root_node = lba_root;
    ceph_assert(lba_root != nullptr);
    // 根页保存根块引用，以便根页替换时识别上层。
    lba_root->parent_of_root = root_block;
  }
  // 这里只清空根块一侧的入口，未直接改写持久化根地址。
  static void unlink_root(RootBlockRef &root_block) {
    root_block->lba_root_node = nullptr;
  }
};

// 树增高后由内部页充当根。
template class TreeRootLinker<RootBlock, lba::LBAInternalNode>;
// 空树和单层树直接以叶页为根。
template class TreeRootLinker<RootBlock, lba::LBALeafNode>;

}

namespace crimson::os::seastore::lba {

// ---------------------------------------------------------------------------
// Public API implementations
// ---------------------------------------------------------------------------

/**
 * mkfs: create the initial empty LBA tree (single empty leaf root).
 */
// 在格式化事务内创建首个叶页并保存根描述。
BtreeLBAManager::mkfs_ret
BtreeLBAManager::mkfs(
  Transaction &t)
{
  LOG_PREFIX(BtreeLBAManager::mkfs);
  INFOT("start", t);
  // 等待缓存返回此事务的根块，写入前必须已经取得可修改版本。
  auto croot = co_await cache.get_root(t);
  assert(croot);
  assert(croot->is_mutation_pending());
  // 创建空树成功后才把根地址和深度写入根块。
  croot->get_root().lba_root =
    co_await LBABtree::mkfs(croot, get_context(t)
    ).handle_error_interruptible(
      // 只向上传递格式化接口声明的错误，其他错误触发断言。
      mkfs_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
}

/**
 * get_cursors (public): fetch the btree, then delegate to the internal
 * overload that takes an op_context + btree reference.
 */
// 以事务可见的树为起点查询一个逻辑字节区间。
BtreeLBAManager::get_cursors_ret
BtreeLBAManager::get_cursors(
  Transaction &t,
  laddr_t laddr,
  extent_len_t length)
{
  LOG_PREFIX(BtreeLBAManager::get_cursors);
  TRACET("{}~0x{:x} ...", t, laddr, length);
  // 固定本次查询使用的缓存和事务。
  auto c = get_context(t);

  // 取得树后再遍历区间，等待所有跨叶访问完成。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  co_return co_await get_cursors(c, btree, laddr, length);
}

/**
 * get_cursor (by laddr): exact match or containing-range match.
 */
// 按调用者是否允许区间内偏移选择查找语义。
BtreeLBAManager::get_cursor_ret
BtreeLBAManager::get_cursor(
  Transaction &t,
  laddr_t laddr,
  bool search_containing)
{
  LOG_PREFIX(BtreeLBAManager::get_cursor);
  TRACET("{} ... search_containing={}", t, laddr, search_containing);
  auto c = get_context(t);
  // 两种查找使用相同根视图，差别只在候选项的边界检查。
  auto btree = co_await get_btree<LBABtree>(cache, c);

  // 包含查找允许返回起始键更小的前一项。
  if (search_containing) {
    auto ret = co_await get_containing_cursor(c, btree, laddr);
    assert(ret->contains(laddr));
    co_return ret;
  } else {
    // 精确查找必须命中原键，不能只满足地址被覆盖。
    auto ret = co_await get_cursor(c, btree, laddr);
    assert(laddr == ret->get_laddr());
    co_return ret;
  }
}

/**
 * get_cursor (by extent): navigates from the data extent up to its parent
 * leaf node via get_parent_node(), then constructs a cursor at the extent's
 * laddr.  Avoids a full root-to-leaf tree traversal.
 */
// 利用已缓存子块的父链接在叶内定位，省去从根逐层查找。
BtreeLBAManager::get_cursor_ret
BtreeLBAManager::get_cursor(
  Transaction &t,
  LogicalChildNode &extent)
{
  LOG_PREFIX(BtreeLBAManager::get_cursor);
  TRACET("{}", t, extent);
#ifndef NDEBUG
  if (extent.is_mutation_pending()) {
    auto &prior = static_cast<LogicalChildNode&>(
      *extent.get_prior_instance());
    assert(prior.peek_parent_node()->is_valid());
  } else {
    assert(extent.peek_parent_node()->is_valid());
  }
#endif
  auto c = get_context(t);
  // 取得用于构造游标的事务树视图。
  auto btree = co_await get_btree<LBABtree>(cache, c);

  // 按事务解析父页，写时复制后它可能已不同于原父页。
  auto leaf = co_await extent.get_parent_node(c.trans, c.cache);

  if (leaf->is_pending()) {
    TRACET("find pending extent {} for {}",
	   c.trans, (void*)leaf.get(), extent);
  }
#ifndef NDEBUG
  auto it = leaf->lower_bound(extent.get_laddr());
  assert(it != leaf->end() && it.get_key() == extent.get_laddr());
#endif
  // 用实际父页和子块起始键建立游标。
  co_return btree.get_cursor(c, leaf, extent.get_laddr());
}

/**
 * get_cursors (internal): range query.  Starts with upper_bound_right(laddr)
 * to find the first entry whose range overlaps the query, then iterates
 * forward collecting cursors until key >= laddr + length.
 */
// 按键序返回所有与请求相交的映射，保留各自完整边界。
BtreeLBAManager::get_cursors_ret
BtreeLBAManager::get_cursors(
  op_context_t c,
  LBABtree& btree,
  laddr_t laddr,
  extent_len_t length)
{
  LOG_PREFIX(BtreeLBAManager::get_cursors);
  TRACET("{}~0x{:x} ...", c.trans, laddr, length);

  std::list<LBACursorRef> ret;

  // 先检查可能跨过左边界的前一项，避免漏掉从区间中部开始的读。
  auto pos = co_await btree.upper_bound_right(c, laddr);
  while (true) {
    // 到树尾或触及请求右端时停止，右端相邻项不属于本次查询。
    if (pos.is_end() || pos.get_key() >= (laddr + length)) {
      TRACET("{}~0x{:x} done with {} results, stop at {}",
	     c.trans, laddr, length, ret.size(), pos);
      break;
    }
    TRACET("{}~0x{:x} got {}, repeat ...",
	   c.trans, laddr, length, pos);
    // 被收集项的右端必须严格越过查询起点。
    ceph_assert((pos.get_key() + pos.get_val().len) > laddr);
    // 保存当前位置后再异步前进，跨叶时由树恢复遍历路径。
    ret.emplace_back(pos.get_cursor(c));
    pos = co_await pos.next(c);
  }
  // 空洞可以返回空列表，区别于单点查询的未找到错误。
  co_return ret;
}

/**
 * resolve_indirect_cursor: given an indirect mapping (laddr → local_clone_id),
 * reconstruct the intermediate key and look up the direct mapping that owns
 * the physical data.  Asserts exactly one direct cursor is found.
 */
// 解析克隆引用，要求一个直接项覆盖整个中间区间。
BtreeLBAManager::resolve_indirect_cursor_ret
BtreeLBAManager::resolve_indirect_cursor(
  op_context_t c,
  LBABtree& btree,
  const LBACursor &indirect_cursor)
{
  // 间接项只能携带逻辑目标，影子地址属于直接项。
  ceph_assert(indirect_cursor.is_indirect());
  ceph_assert(!indirect_cursor.has_shadow_paddr());
  // 用中间键和引用长度做范围查找，允许目标落在直接项内部。
  return get_cursors(
    c,
    btree,
    indirect_cursor.get_intermediate_key(),
    indirect_cursor.get_length()
  ).si_then([&indirect_cursor](auto cursors) {
    // 异步查询结束后仍需原游标核对边界，多个命中也违反约定。
    ceph_assert(cursors.size() == 1);
    auto& direct_cursor = cursors.front();
    [[maybe_unused]] auto intermediate_key = indirect_cursor.get_intermediate_key();
    // 排除间接引用链，并检查左右两端均未越出直接项。
    assert(!direct_cursor->is_indirect());
    assert(direct_cursor->get_laddr() <= intermediate_key);
    assert(direct_cursor->get_laddr() + direct_cursor->get_length()
	   >= intermediate_key + indirect_cursor.get_length());
    // 将唯一游标移出临时列表，交给后续数据访问。
    return std::move(direct_cursor);
  });
}

/** lower_bound: simple btree lower_bound, returns cursor at first entry >= laddr. */
// 按起始键定位下界，保留树尾作为合法插入提示。
BtreeLBAManager::lower_bound_ret
BtreeLBAManager::lower_bound(
  Transaction &t,
  laddr_t laddr)
{
  auto c = get_context(t);
  // 先装入事务树视图，再沿该树寻找首个不小于目标的键。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = co_await btree.lower_bound(c, laddr);
  // 将路径迭代器转为保存叶位置的游标。
  co_return iter.get_cursor(c);
}

// 为降级遍历寻找起点，此入口要求返回键不早于请求地址。
BtreeLBAManager::upper_bound_right_ret
BtreeLBAManager::upper_bound_right(
  Transaction &t,
  laddr_t laddr)
{
  auto c = get_context(t);
  // 底层查询也会检查覆盖起点的前驱，调用方需满足下方键序约束。
  auto btree = co_await get_btree<LBABtree>(c);
  auto iter = co_await btree.upper_bound_right(c, laddr);
  // 区间右侧已无候选时返回未找到，降级调用方可据此结束遍历。
  if (iter.is_end()) {
    co_await upper_bound_right_iertr::future<LBACursorRef>(
      crimson::ct_error::enoent::make());
  }
  // 此处的起点约束比内部区间查找更严格。
  assert(iter.get_key() >= laddr);
  co_return iter.get_cursor(c);
}

// 将直接映射提升到新位置，同时保留原位置供降级使用。
BtreeLBAManager::promote_extent_ret
BtreeLBAManager::promote_extent(
  Transaction &t,
  LBACursor &cursor,
  std::vector<LogicalChildNodeRef> extents)
{
  LOG_PREFIX(BtreeLBAManager::promote_extent);
  auto laddr = cursor.get_laddr();
  // 至少要有一个目标块，且首块必须从原直接项的起点开始。
  ceph_assert(!extents.empty());
  ceph_assert(!cursor.is_indirect());
  ceph_assert(laddr == extents.front()->get_laddr());
  DEBUGT("promote cursor {} with {} extents",
	 t, cursor, extents.size());
  auto c = get_context(t);
  // 从游标恢复页内位置，先保存原值供各个提升片段继承。
  auto btree = co_await get_btree<LBABtree>(c);
  auto iter = btree.make_partial_iter(c, cursor);
  auto orig_val = iter.get_val();
  // 单块提升能复用原键和长度，只替换地址并关联新子块。
  if (extents.size() == 1) {
    auto new_val = orig_val;
    ceph_assert(new_val.pladdr.is_paddr());
    // 先保存原主地址，随后才将主地址切到提升后的块。
    new_val.shadow_paddr = new_val.pladdr.get_paddr();
    auto extent = extents.front().get();
    auto paddr = extent->get_paddr();
    new_val.pladdr = pladdr_t(paddr);
    TRACET("promote {} from {} to {}",
	   t, iter.get_key(), new_val.shadow_paddr, paddr);
    // 新块仍在事务中等待提交，尚未挂到任何父叶。
    assert(extent->is_pending());
    assert(!extent->has_parent_tracker());
    // 更新叶项时建立父子关系，返回后子块应能反查父页。
    iter = btree.update(c, iter, new_val, extent);
    assert(extent->has_parent_tracker());
  } else {
    // 多块提升先移除整项，以删除后的后继作为首个插入位置。
    auto insert_iter = co_await btree.remove(c, std::move(iter));
    // 每个新块独立记录它在原副本中对应的字节位置。
    for (auto &extent : extents) {
      auto offset = extent->get_laddr().get_byte_distance<extent_len_t>(laddr);
      auto new_val = orig_val;
      // 影子地址沿原块偏移，主地址、长度和校验值取自新块。
      new_val.shadow_paddr = orig_val.pladdr.get_paddr().add_offset(offset);
      new_val.pladdr = pladdr_t(extent->get_paddr());
      new_val.len = extent->get_length();
      new_val.checksum = extent->get_last_committed_crc();
      TRACET("insert promoted cursor {} {}",
	     c.trans, extent->get_laddr(), new_val);
      assert(!extent->has_parent_tracker());
      // 插入片段并关联实际子块，已有同键项会破坏拆分结果。
      auto [iter, inserted] = co_await btree.insert(
	c, std::move(insert_iter), extent->get_laddr(), new_val, extent.get());
      ceph_assert(inserted);
      assert(extent->has_parent_tracker());
      // 以插入后的真实位置向右推进，兼容插入触发的分裂。
      insert_iter = co_await iter.next(c);
    }
  }
  co_return;
}
// 将已提升的直接项切回影子地址，返回修改后的游标。
BtreeLBAManager::demote_extent_ret
BtreeLBAManager::demote_extent(
  Transaction &t,
  LBACursor &cursor,
  LogicalChildNode &extent)
{
  // 必须能解引用当前项，且确有可接管主位置的影子副本。
  assert(cursor.is_viewable());
  assert(!cursor.is_end());
  assert(!cursor.is_indirect());
  assert(cursor.has_shadow_paddr());
  auto c = get_context(t);
  // 先取得事务树，再由统一更新路径处理叶版本和子块链接。
  auto btree = co_await get_btree<LBABtree>(c);
  auto ret = co_await _update_mapping(
    t,
    cursor,
    [&extent](lba_map_val_t val) {
      assert(val.pladdr.is_paddr());
      // 验证传入子块正是影子副本，避免把无关地址切为主地址。
      assert(val.shadow_paddr == extent.get_paddr());
      val.pladdr = pladdr_t(val.shadow_paddr);
      // 副本已成为主位置，清空影子字段以免重复降级。
      val.shadow_paddr = P_ADDR_NULL;
      return val;
    },
    &extent
  ).handle_error_interruptible(
    // 已有游标对应的项不应消失，仅透传接口允许的错误。
    demote_extent_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected enoent"));
  co_return ret;
}

/**
 * reserve_region: insert a zero-mapping (P_ADDR_ZERO) at the specified laddr.
 * Uses the cursor as a btree insertion hint.  The reserved_ptr child pointer
 * marks this leaf entry as a placeholder (no real data extent yet).
 */
// 在指定逻辑位置创建零映射，不为预留范围挂接真实数据块。
BtreeLBAManager::alloc_extent_ret
BtreeLBAManager::reserve_region(
  Transaction &t,
  LBACursorRef cursor,
  laddr_t addr,
  extent_len_t len,
  extent_types_t type)
{
  LOG_PREFIX(BtreeLBAManager::reserve_region);
  DEBUGT("{} {}~{}", t, *cursor, addr, len);
  // 插入提示须仍然对应当前事务可见的页。
  assert(cursor->is_viewable());
  auto c = get_context(t);
  // 从已有提示恢复局部迭代器，避免为选址重新扫描。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = btree.make_partial_iter(c, *cursor);
  // 用字节长度和类型描述预留范围，主地址为零且没有影子副本。
  lba_map_val_t val{
    len,
    pladdr_t{P_ADDR_ZERO},
    P_ADDR_NULL,
    EXTENT_DEFAULT_REF_COUNT,
    0,
    type};
  // 叶内用保留指针标记此槽无需装载数据子块。
  auto p = co_await btree.insert(
    c, iter, addr, val,
    get_reserved_ptr<LBALeafNode, laddr_t>()
  );
  // 指定键必须是新项，返回插入后所在叶的游标。
  ceph_assert(p.second);
  iter = p.first;
  co_return iter.get_cursor(c);
}

/**
 * alloc_extents (with cursor hint): insert mappings for extents that already
 * have assigned laddrs, using 'cursor' as a btree hint.  Processes extents
 * in reverse order so each insertion stays near the hint position (since the
 * hint is at the end of the target range).
 */
// 从目标范围右侧向左插入已经确定逻辑地址的一批子块。
BtreeLBAManager::alloc_extents_ret
BtreeLBAManager::alloc_extents(
  Transaction &t,
  LBACursorRef cursor,
  std::vector<LogicalChildNodeRef> extents)
{
  LOG_PREFIX(BtreeLBAManager::alloc_extents);
  DEBUGT("{}", t, *cursor);
  auto c = get_context(t);
  // 从提示游标恢复首轮插入位置。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = btree.make_partial_iter(c, *cursor);
  std::vector<LBACursorRef> ret;
  // 逆序处理使刚插入的键恰好成为下一项的右邻。
  for (auto eiter = extents.rbegin(); eiter != extents.rend(); ++eiter) {
    auto ext = *eiter;
    // 这条路径不另行选址，按每块实际字节数累计分配量。
    assert(ext->has_laddr());
    stats.num_alloc_extents += ext->get_length();
    // 写入块的物理位置和校验值，并把块本身挂接到叶槽。
    auto p = co_await btree.insert(
      c,
      iter,
      ext->get_laddr(),
      lba_map_val_t{
	ext->get_length(),
	pladdr_t{ext->get_paddr()},
        P_ADDR_NULL,
	EXTENT_DEFAULT_REF_COUNT,
	ext->get_last_committed_crc(),
        ext->get_type()},
      ext.get()
    );
    auto &[it, inserted] = p;
    // 键已存在意味着预先选定的范围不再可用，按约定必须插入成功。
    ceph_assert(inserted);
    TRACET("inserted {}", c.trans, *ext);
    // 头插恢复输入顺序，下一轮沿用更新后的页和槽位。
    ret.emplace(ret.begin(), it.get_cursor(c));
    iter = it;
#ifndef NDEBUG
    if (eiter != extents.rend()) {
      auto key = iter.get_key();
      auto it = co_await iter.prev(c);
      assert(key >= it.get_key() + it.get_val().len);
    }
#endif
  }
  co_return ret;
}

/**
 * clone_mapping: create an indirect mapping at 'laddr' that references the
 * direct mapping 'mapping' via inter_key.  The indirect entry stores
 * inter_key.get_local_clone_id() as its pladdr.  If updateref is true,
 * the target direct mapping's refcount is incremented first.
 */
// 在目标逻辑区间建立指向已有直接项的克隆引用。
BtreeLBAManager::clone_mapping_ret
BtreeLBAManager::clone_mapping(
  Transaction &t,
  LBACursorRef pos,
  LBACursorRef mapping,
  laddr_t laddr,
  laddr_t inter_key,
  extent_len_t len,
  bool updateref)
{
  LOG_PREFIX(BtreeLBAManager::clone_mapping);
  // 插入位置和直接映射都必须对当前事务可见。
  assert(pos->is_viewable());
  assert(mapping->is_viewable());
  DEBUGT("pos={}, mapping={}, laddr={}~{}, inter_key={} updateref={}",
	 t, *pos, *mapping, laddr, len, inter_key, updateref);
  // 中间起点相对直接项的字节距离加引用长度不得超过原长度。
  assert(inter_key.get_byte_distance<extent_len_t>(mapping->get_laddr()) + len
	 <= mapping->get_length());
  auto c = get_context(t);
  // 仅新增引用时先递增直接项计数，并接收更新后的游标。
  if (updateref) {
    mapping = co_await update_mapping_refcount(c.trans, mapping, 1);
  }
  // 引用数修改可能替换插入提示所在的叶，使用前先刷新。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  co_await pos->refresh();
  // 新区间不能跨过右邻，且中间键与新键应属于不同克隆前缀。
  assert(laddr + len <= pos->get_laddr());
  assert(inter_key.get_clone_prefix() != laddr.get_clone_prefix());
  // 目标叶只存局部克隆标识和占位指针，数据仍由直接项持有。
  auto p = co_await btree.insert(
    c,
    btree.make_partial_iter(c, *pos),
    laddr,
    lba_map_val_t{
      len,
      pladdr_t{inter_key.get_local_clone_id()},
      P_ADDR_NULL,
      EXTENT_DEFAULT_REF_COUNT,
      0,
      mapping->get_extent_type()},
    get_reserved_ptr<LBALeafNode, laddr_t>());
  auto &[iter, inserted] = p;
  // 插入可能分裂直接项所在页，刷新后成对返回间接项和直接项。
  co_await mapping->refresh();
  co_return clone_mapping_ret_t{
    iter.get_cursor(c),
    mapping};
}

// ---------------------------------------------------------------------------
// Internal lookup helpers
// ---------------------------------------------------------------------------

/**
 * get_cursor (internal, exact): lower_bound + check for exact key match.
 * Returns enoent if laddr is not found.
 */
// 在现有树视图中查找精确起始键。
BtreeLBAManager::get_cursor_ret
BtreeLBAManager::get_cursor(
  op_context_t c,
  LBABtree& btree,
  laddr_t laddr)
{
  LOG_PREFIX(BtreeLBAManager::get_cursor);
  TRACET("{} ...", c.trans, laddr);
  // 等待下界定位后再判断该键是否确实存在。
  return btree.lower_bound(
    c, laddr
  ).si_then([FNAME, c, laddr](auto iter) -> get_cursor_ret {
    // 下界可能是后继或树尾，两种情况都向上返回未找到。
    if (iter.is_end() || iter.get_key() != laddr) {
      ERRORT("{} doesn't exist", c.trans, laddr);
      return crimson::ct_error::enoent::make();
    }
    TRACET("{} got value {}", c.trans, laddr, iter.get_val());
    // 命中后直接从叶位置创建结果，无需再次访问缓存。
    return get_cursor_ret(
      interruptible::ready_future_marker{},
      iter.get_cursor(c));
  });
}

// ---------------------------------------------------------------------------
// Address allocation internals
// ---------------------------------------------------------------------------

/**
 * search_insert_position: find a free laddr near 'hint' that can accommodate
 * 'length' bytes without overlapping existing mappings.
 *
 * Algorithm:
 *   1. Start at upper_bound_right(hint.lower_boundary()) - first entry that
 *      could conflict with the hint range.
 *   2. While there is a conflict (overlap or hint-policy violation):
 *      a. gen_random policy: pick a new random hint and re-search.
 *      b. linear policy: advance hint past the conflicting entry and try
 *         the next position.  May loop back to the beginning of the
 *         address space if the hint wraps past the object boundary.
 *   3. Return the chosen laddr and the btree iterator at the insertion point.
 *
 * Warns if > 32 attempts (possible fragmentation or misconfigured hints).
 */
// 为整批映射寻找足够长的逻辑空隙，同时保留插入路径。
BtreeLBAManager::search_insert_position_ret
BtreeLBAManager::search_insert_position(
  op_context_t c,
  LBABtree &btree,
  laddr_hint_t hint,
  extent_len_t length)
{
  LOG_PREFIX(BtreeLBAManager::search_insert_position);
  // 提示及其起始地址必须有效，搜索不会自行选择默认命名空间。
  assert(hint != LADDR_HINT_NULL);
  assert(hint.addr != L_ADDR_NULL);
  // 保留初始提示，线性推进越界时仍按原地址类别决定回绕位置。
  auto orig_hint = hint;
  auto loop_threshold = 32;
  auto next_warn = 1;
  auto lookup_attempts = 1;
  // 每轮对当前候选重新计算区间，捕获的提示会随冲突而改变。
  auto check_conflict = [&](LBABtree::iterator &iter) {
    assert(!iter.is_end());
    // 将请求和既有映射都表示成左闭右开的字节范围。
    auto &hint_begin = hint.addr;
    auto hint_end = hint_begin + length;
    auto mapping_begin = iter.get_key();
    auto mapping_end = iter.get_key() + iter.get_val().len;
    // 区间相交即冲突，互不相交时仍可能违反对象或克隆前缀约束。
    return ((hint_begin < mapping_end) && (hint_end > mapping_begin))
	|| hint.conflict_with(mapping_begin);
  };

  TRACET("hint: {}~{}", c.trans, hint, length);
  // 从冲突策略给出的下界搜索，前缀约束可能要求从提示地址之前开始。
  auto iter = co_await btree.upper_bound_right(c, hint.lower_boundary());

  // 遍历到树尾或首个无冲突位置即可退出。
  while (!iter.is_end() && check_conflict(iter)) {
    TRACET("hint {}~{} conflict with {} {}",
	   c.trans, hint, length, iter.get_key(), iter.get_val());

    // 固定地址请求不允许改址，发生冲突直接触发断言。
    ceph_assert(hint.condition != laddr_conflict_condition_t::all_at_never);

    // 初次查找已计为一次，每次冲突另计一次尝试。
    lookup_attempts++;
    if (lookup_attempts / loop_threshold == next_warn) {
      next_warn++;
      WARNT("attempt searching LBABtree voer {} times -- "
	    "orig_hint: {}, cur_hint: {}, cur_iter: {}",
	    c.trans, lookup_attempts, orig_hint,
	    hint, iter);
    }

    // 随机策略可能跳到当前路径之外，必须按新提示重新检索。
    if (hint.policy == laddr_conflict_policy_t::gen_random) {
      hint.find_next_random();
      TRACET("re-search with random hint {}", c.trans, hint);
      // 新一轮仍从策略下界检查，不能只比较随机生成的单个键。
      iter = co_await btree.upper_bound_right(c, hint.lower_boundary());
      continue;
    }

    // linear search
    // 线性推进仅适用于允许改变块偏移或对象内容的提示。
    ceph_assert(
      hint.condition == laddr_conflict_condition_t::all_at_block_offset ||
      hint.condition == laddr_conflict_condition_t::all_at_object_content);

    // 跳过整个冲突项，从其右端开始尝试，转换时检查逻辑地址对齐。
    hint.addr = (iter.get_key() + iter.get_val().len).checked_to_laddr();
    bool loop_back = false;

    // 全局地址越出原对象前缀后回到逻辑地址空间起点。
    if (orig_hint.addr.is_global_address()) {
      if (orig_hint.addr.get_object_prefix() !=
	  hint.addr.get_object_prefix()) {
	hint.addr = L_ADDR_MIN;
	loop_back = true;
      }
    // 对象节点的局部对象编号变为非零时，重置编号和对象内位置。
    } else if (orig_hint.addr.is_onode_extent_address()) {
      if (hint.addr.get_local_object_id() != LOCAL_OBJECT_ID_ZERO) {
	hint.addr.set_local_object_id(LOCAL_OBJECT_ID_ZERO);
	hint.addr.set_object_content(0);
	loop_back = true;
      }
    } else {
      // 元数据只能在原克隆前缀内移动，越界后从该前缀的零块开始。
      assert(orig_hint.addr.is_metadata());
      if (orig_hint.addr.get_clone_prefix() !=
	  hint.addr.get_clone_prefix()) {
	hint.addr = orig_hint.addr.with_offset_by_blocks(0);
	loop_back = true;
      }
    }

    TRACET("move to next hint: {} loop_back: {}", c.trans, hint, loop_back);

    // 回绕后旧路径不再指向候选位置，按新起点重查下界。
    if (loop_back) {
      iter = co_await btree.lower_bound(c, hint.addr);
    } else {
      // 未回绕时只需检查冲突项的后继，跨页访问在此等待。
      iter = co_await iter.next(c);
    }
  }

  DEBUGT("hint: {}~{}, allocated laddr: {}, insert position: {}"
	 "done with {} attempts",
	 c.trans, orig_hint, length,
	 hint.addr, iter, lookup_attempts);
  // 此处累计查找尝试次数，包含首查和随机重查。
  stats.num_alloc_extents_iter_nexts += lookup_attempts;
  // 将最终起点和右邻迭代器一起交给批量插入路径。
  co_return insert_position_t{hint.addr, iter};
}

/**
 * alloc_contiguous_mappings: allocate a contiguous block of laddrs for
 * multiple mappings.  search_insert_position finds a single starting laddr
 * for the total length; each info's key is then set sequentially from that
 * base.  All entries are inserted via insert_mappings.
 */
// 先为整批未定址项选择一段连续空间，再依次填入实际键。
BtreeLBAManager::alloc_mappings_ret
BtreeLBAManager::alloc_contiguous_mappings(
  Transaction &t,
  laddr_hint_t hint,
  std::vector<alloc_mapping_info_t> &alloc_infos)
{
  // 选址需要有效起点，所有成员的键都应留空。
  ceph_assert(hint.addr != L_ADDR_NULL);
  extent_len_t total_len = 0;
  // 累加各项字节长度，保证中间不会插入其他已有映射。
  for (auto &info : alloc_infos) {
    assert(info.key == L_ADDR_NULL);
    total_len += info.value.len;
  }

  auto c = get_context(t);
  // 在同一树视图内串接选址和插入，描述数组由调用方保持存活。
  return with_btree<LBABtree>(
    cache,
    c,
    [this, c, hint, &alloc_infos, total_len](auto &btree)
  {
    // 一次性检查总跨度，成功后才修改各描述的键。
    return search_insert_position(c, btree, hint, total_len
    ).si_then([this, c, &alloc_infos, &btree](insert_position_t res) {
      extent_len_t offset = 0;
      // 每个起点等于所选基址加此前所有项的字节总长。
      for (auto &info : alloc_infos) {
	info.key = (res.laddr + offset).checked_to_laddr();
	offset += info.value.len;
      }
      // 移交搜索留下的插入位置，避免从根重复定位。
      return insert_mappings(
	c, btree, std::move(res.insert_iter), alloc_infos);
    });
  });
}

/**
 * alloc_sparse_mappings: allocate mappings at pre-assigned, non-contiguous
 * laddrs.  Each info already has a key; the base offset is adjusted by the
 * difference between hint.addr and the allocated starting laddr.  The
 * entries must be sorted and non-overlapping.
 */
// 为带空隙的一组有序映射检查完整跨度，保留原有相对间距。
BtreeLBAManager::alloc_mappings_ret
BtreeLBAManager::alloc_sparse_mappings(
  Transaction &t,
  laddr_hint_t hint,
  std::vector<alloc_mapping_info_t> &alloc_infos)
{
  // 提示地址是计算所有稀疏偏移的共同基准。
  ceph_assert(hint.addr != L_ADDR_NULL);
#ifndef NDEBUG
  assert(alloc_infos.front().key != L_ADDR_NULL);
  for (size_t i = 1; i < alloc_infos.size(); i++) {
    auto &prev = alloc_infos[i - 1];
    auto &cur = alloc_infos[i];
    assert(cur.key != L_ADDR_NULL);
    assert(prev.key + prev.value.len <= cur.key);
  }
#endif
  // 用提示起点到最后一项右端的字节距离把空隙也计入请求。
  auto total_len = hint.addr.get_byte_distance<extent_len_t>(
    alloc_infos.back().key + alloc_infos.back().value.len);
  auto c = get_context(t);
  // 保持树可用直到位置搜索和随后的批量插入都结束。
  return with_btree<LBABtree>(
    cache,
    c,
    [this, c, hint, &alloc_infos, total_len](auto &btree)
  {
    // 按整个跨度排除冲突，避免目标范围中混入既有键。
    return search_insert_position(c, btree, hint, total_len
    ).si_then([this, c, hint, &alloc_infos, &btree](auto res) {
      // 固定选址保留原键，允许移动时才逐项平移。
      if (hint.condition != laddr_conflict_condition_t::all_at_never) {
	for (auto &info : alloc_infos) {
	  // 用旧键到原提示的字节距离在新基址上重建键。
	  auto offset = info.key.get_byte_distance<extent_len_t>(hint.addr);
	  info.key = (res.laddr + offset).checked_to_laddr();
	}
      } // deterministic guarantees hint == res.laddr
      // 复用选址返回的右邻，空隙本身不创建映射。
      return insert_mappings(
	c, btree, std::move(res.insert_iter), alloc_infos);
    });
  });
}

/**
 * insert_mappings: the inner loop that inserts all alloc_infos into the btree.
 *
 * Phase 1 (forward): for each info, call btree.insert() at 'iter', advance
 *   iter to next.  For direct mappings, sets the extent's laddr if not yet
 *   assigned.  Uses reserved_ptr for indirect/zero mappings (no real child).
 *
 * Phase 2 (backward): walk iter backward alloc_infos.size() times to collect
 *   cursors for all inserted entries.  This is necessary because forward
 *   insertions can invalidate previously-created cursors (splits reallocate
 *   leaf nodes), so cursors are only safe to create after all inserts complete.
 */
// 先顺序插入，再从最终树形中反向取得所有游标。
BtreeLBAManager::alloc_mappings_ret
BtreeLBAManager::insert_mappings(
  op_context_t c,
  LBABtree &btree,
  LBABtree::iterator iter,
  std::vector<alloc_mapping_info_t> &alloc_infos)
{
  // 让可变迭代器和结果列表存活到两轮异步遍历结束。
  return seastar::do_with(
    std::move(iter), std::list<LBACursorRef>(),
    [c, &btree, &alloc_infos]
    (LBABtree::iterator &iter, std::list<LBACursorRef> &ret)
  {
    // 各轮共享插入位置，必须等待上一项完成再处理下一项。
    return trans_intr::do_for_each(
      alloc_infos.begin(),
      alloc_infos.end(),
      [c, &btree, &iter](auto &info)
    {
      // 到此每项都应已定址，后续不会再搜索空闲区间。
      assert(info.key != L_ADDR_NULL);
      // 间接引用和预留项都没有可挂接的真实子块。
      bool need_reserved_ptr =
        info.is_indirect_mapping() || info.is_zero_mapping();
      // 按映射种类传入占位指针或实际子块，让树同步维护父子关系。
      return btree.insert(
	c, iter, info.key, info.value,
        need_reserved_ptr
          ? get_reserved_ptr<LBALeafNode, laddr_t>()
          : static_cast<BaseChildNode<LBALeafNode, laddr_t>*>(info.extent)
      ).si_then([c, &iter, &info](auto p) {
	// 必须新插入成功，再采用可能经过分裂调整的位置。
	ceph_assert(p.second);
	iter = std::move(p.first);
	// 只有真实子块才需要核对物理地址、长度并同步逻辑键。
	if (is_valid_child_ptr(info.extent)) {
	  ceph_assert(info.value.pladdr.is_paddr());
	  assert(info.value.pladdr == iter.get_val().pladdr);
	  assert(info.value.len == iter.get_val().len);
	  assert(info.extent->is_logical());
	  // 重映射已有键时要求描述、子块和树内键完全一致。
	  if (info.extent->has_laddr()) {
	    // see TM::remap_pin()
	    assert(info.key == info.extent->get_laddr());
	    assert(info.key == iter.get_key());
	  } else {
	    // see TM::alloc_non_data_extent()
	    //     TM::alloc_data_extents()
	    // 新分配的块在插入成功后才取得最终逻辑地址。
	    info.extent->set_laddr(iter.get_key());
	  }
	}
	// 等待后继位置就绪，最后一轮也要前进以便随后反向收集。
	return iter.next(c).si_then([&iter](auto p) {
	  iter = std::move(p);
	});
      });
    }).si_then([&ret, &iter, alloc_infos, c] {
      // 全部插入成功才开始回扫，避免使用早先分裂掉的叶。
      return trans_intr::do_for_each(
	boost::make_counting_iterator<size_t>(0),
	boost::make_counting_iterator<size_t>(alloc_infos.size()),
	[&ret, &iter, c](auto) {
	// 每轮回退一项并头插结果，使返回顺序与输入一致。
	return iter.prev(c).si_then([c, &ret, &iter](auto it) {
	  ret.push_front(it.get_cursor(c));
	  // 将本次位置保存为下一次回退的起点。
	  iter = std::move(it);
	});
      });
    }).si_then([&ret] {
      // 两轮都完成才移交列表，失败不会把部分列表作为成功结果返回。
      return alloc_mappings_iertr::make_ready_future<
	std::list<LBACursorRef>>(std::move(ret));
    });
  });
}

// ---------------------------------------------------------------------------
// Extent lifecycle - cache warm-up, GC, rewrite
// ---------------------------------------------------------------------------

// 按缓存对象的实际类型判断它是否属于逻辑地址树。
static bool is_lba_node(const CachedExtent &e)
{
  return is_lba_node(e.get_type());
}

/**
 * _init_cached_extent: determine if extent 'e' is live in the LBA tree.
 * For logical (data) extents: lower_bound(laddr), check paddr match, and
 *   if live, link the extent into the leaf's children[] array.
 * For tree nodes (internal/leaf): delegate to btree.init_cached_extent.
 */
// 挂载恢复时分别核实逻辑子块和树节点是否仍可从当前根到达。
base_iertr::template future<>
_init_cached_extent(
  op_context_t c,
  const CachedExtentRef &e,
  LBABtree &btree,
  bool &ret)
{
  // 逻辑块用自己的起始键查叶项，单有缓存对象不足以证明存活。
  if (e->is_logical()) {
    auto logn = e->cast<LogicalChildNode>();
    // 等待查找到候选叶，同时保留被检查块的引用。
    return btree.lower_bound(
      c,
      logn->get_laddr()
    ).si_then([e, c, logn, &ret](auto iter) {
      LOG_PREFIX(BtreeLBAManager::init_cached_extent);
      // 键必须精确匹配且直接指向同一物理地址，旧位置不能重新挂回树中。
      if (!iter.is_end() &&
	  iter.get_key() == logn->get_laddr() &&
	  iter.get_val().pladdr.is_paddr() &&
	  iter.get_val().pladdr.get_paddr() == logn->get_paddr()) {
	// 只在稳定叶的对应槽位恢复父子链接。
	assert(iter.get_leaf_node()->is_stable());
	iter.get_leaf_node()->link_child(logn.get(), iter.get_leaf_pos());
	// 以树中键确认子块地址，并要求两边记录的字节长度一致。
	logn->set_laddr(iter.get_key());
	ceph_assert(iter.get_val().len == e->get_length());
	DEBUGT("logical extent {} live", c.trans, *logn);
	ret = true;
      } else {
	DEBUGT("logical extent {} not live", c.trans, *logn);
	// 缺键、已改为间接项或物理位置改变都表示该缓存副本不再存活。
	ret = false;
      }
    });
  } else {
    // 树页由通用树核对路径并恢复节点关系，直接沿用其存活判断。
    return btree.init_cached_extent(c, e
    ).si_then([&ret](bool is_alive) {
      ret = is_alive;
    });
  }
}

// 等待缓存对象的可达性检查完成，向缓存初始化流程交回布尔结果。
BtreeLBAManager::init_cached_extent_ret
BtreeLBAManager::init_cached_extent(
  Transaction &t,
  CachedExtentRef e)
{
  LOG_PREFIX(BtreeLBAManager::init_cached_extent);
  TRACET("{}", t, *e);
  // 将结果存储保留到异步检查结束，捕获引用使被查对象不会提前释放。
  return seastar::do_with(bool(), [this, e, &t](bool &ret) {
    auto c = get_context(t);
    // 在挂载事务可见的树中检查，访问错误继续沿异步链上传。
    return with_btree<LBABtree>(
      cache, c,
      [c, e, &ret](auto &btree) -> base_iertr::future<> {
	LOG_PREFIX(BtreeLBAManager::init_cached_extent);
	DEBUGT("extent {}", c.trans, *e);
	// 只有辅助函数成功完成后才读取它写回的存活标志。
	return _init_cached_extent(c, e, btree, ret);
      }
    ).si_then([&ret] { return ret; });
  });
}

#ifdef UNIT_TESTS_BUILT
BtreeLBAManager::check_child_trackers_ret
BtreeLBAManager::check_child_trackers(
  Transaction &t) {
  auto c = get_context(t);
  return with_btree<LBABtree>(
    cache, c,
    [c](auto &btree) {
    return btree.check_child_trackers(c);
  });
}
#endif

/**
 * scan_mappings: iterate all direct mappings in [begin, end), calling f
 * for each.  Indirect mappings (pladdr.is_laddr()) are skipped.
 */
// 扫描与指定逻辑范围相交的直接项，向回调同时提供主地址和影子地址。
BtreeLBAManager::scan_mappings_ret
BtreeLBAManager::scan_mappings(
  Transaction &t,
  laddr_t begin,
  laddr_t end,
  scan_mappings_func_t &&f)
{
  LOG_PREFIX(BtreeLBAManager::scan_mappings);
  DEBUGT("begin: {}, end: {}", t, begin, end);

  auto c = get_context(t);
  // 将回调所有权移入树访问过程，跨页遍历仍能调用它。
  return with_btree<LBABtree>(
    cache,
    c,
    [c, f=std::move(f), begin, end](auto &btree) mutable {
      // 由树迭代器逐项推进，从可能覆盖左端的前驱开始。
      return LBABtree::iterate_repeat(
	c,
	btree.upper_bound_right(c, begin),
	[f=std::move(f), begin, end](auto &pos) {
	  // 到达树尾或下一项起点已在范围外时通知遍历器停止。
	  if (pos.is_end() || pos.get_key() >= end) {
	    return typename LBABtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::yes);
	  }
	  // 每个候选都应覆盖左端或位于左端右侧。
	  ceph_assert((pos.get_key() + pos.get_val().len) > begin);
	  // 这里只按物理编码筛选，零映射也会进入回调。
	  if (pos.get_val().pladdr.is_paddr()) {
	    f(pos.get_key(), pos.get_val().pladdr.get_paddr(),
	      pos.get_val().shadow_paddr, pos.get_val().len);
	  }
	  // 间接项虽不触发回调，仍须继续向后遍历。
	  return LBABtree::iterate_repeat_ret_inner(
	    interruptible::ready_future_marker{},
	    seastar::stop_iteration::no);
	});
    });
}

/**
 * rewrite_extent: GC entry point - relocate an LBA tree node to a new
 * segment.  Only processes LBA internal/leaf nodes; skips non-LBA extents.
 * Delegates to LBABtree::rewrite_extent which allocates a fresh copy and
 * patches the parent pointer.
 */
// 在当前回收事务中迁移仍有效的 LBA 树节点。
BtreeLBAManager::rewrite_extent_ret
BtreeLBAManager::rewrite_extent(
  Transaction &t,
  CachedExtentRef extent)
{
  LOG_PREFIX(BtreeLBAManager::rewrite_extent);
  // 分段清理器在外层持有分片写入许可直至提交结束，这里只负责树内迁移。
  // 已失效节点不能再次作为迁移来源，遇到它直接终止。
  if (extent->has_been_invalidated()) {
    ERRORT("extent has been invalidated -- {}", t, *extent);
    ceph_abort();
  }
  // 逻辑数据块的搬迁由事务管理器另行分派。
  assert(!extent->is_logical());

  // 仅 LBA 树页需要通过这棵树修改上层指针。
  if (is_lba_node(*extent)) {
    DEBUGT("rewriting lba extent -- {}", t, *extent);
    auto c = get_context(t);
    // 保留原页引用直到通用树完成新页分配和链接更新。
    return with_btree<LBABtree>(
      cache,
      c,
      [c, extent](auto &btree) mutable {
	// 通用树先改父项或根，再在事务中退役旧页，段释放另由清理器决定。
	return btree.rewrite_extent(c, extent);
      });
  } else {
    DEBUGT("skip non lba extent -- {}", t, *extent);
    // 其他物理节点在此直接成功返回，不产生树修改。
    return rewrite_extent_iertr::now();
  }
}

// ---------------------------------------------------------------------------
// Update operations
// ---------------------------------------------------------------------------

/**
 * update_mapping: update a single mapping's paddr, length, and checksum.
 * Called during commit when a data extent has been relocated.  Validates
 * old paddr/length match before patching.  Returns the new refcount.
 */
// 以旧位置识别发生迁移的副本，在原逻辑键下更新叶值。
BtreeLBAManager::update_mapping_ret
BtreeLBAManager::update_mapping(
  Transaction& t,
  LBACursorRef cursor,
  extent_len_t prev_len,
  paddr_t prev_addr,
  LogicalChildNode& nextent)
{
  LOG_PREFIX(BtreeLBAManager::update_mapping);
  // 先取出新块的位置、字节长度和校验值，供异步更新回调使用。
  auto laddr = cursor->get_laddr();
  auto addr = nextent.get_paddr();
  auto len = nextent.get_length();
  auto checksum = nextent.get_last_committed_crc();
  TRACET("laddr={}, paddr {}~0x{:x} => {}~0x{:x}, crc=0x{:x}",
         t, laddr, prev_addr, prev_len, addr, len, checksum);
  // 本次只允许物理位置变化或长度调整，逻辑起点必须相同。
  assert(laddr == nextent.get_laddr());
  assert(!addr.is_null());
  // 让统一更新路径依据当前叶值验证旧位置并连接新块。
  auto res = co_await _update_mapping(
    t,
    *cursor,
    [prev_addr, addr, prev_len, len, checksum](
      const lba_map_val_t &in) {
      assert(!addr.is_null());
      // 复制旧值以保留引用计数和类型，只有直接项允许迁移。
      lba_map_val_t ret = in;
      ceph_assert(in.pladdr.is_paddr());
      // 旧长度不符意味着不能将当前项当作预期的迁移来源。
      ceph_assert(in.len == prev_len);
      // 迁移主副本时同步更新长度和校验值。
      if (prev_addr == in.pladdr.get_paddr()) {
        ret.pladdr = addr;
        ret.len = len;
        ret.checksum = checksum;
        // 若仍有影子副本，主副本不能与它位于同一设备。
        if (ret.shadow_paddr != P_ADDR_NULL) {
          ceph_assert(
            addr.get_device_id() != ret.shadow_paddr.get_device_id());
        }
      } else {
        // 旧位置未命中主地址时必须命中影子地址，此时只改影子位置。
        ceph_assert(in.shadow_paddr == prev_addr);
        ret.shadow_paddr = addr;
      }
      return ret;
    },
    &nextent
  ).handle_error_interruptible(
    // 迁移要求原项存在，未找到不属于可正常返回的结果。
    update_mapping_iertr::pass_further{},
    /* ENOENT in particular should be impossible */
    crimson::ct_error::assert_all(
      "Invalid error in BtreeLBAManager::update_mapping"
    )
  );
  DEBUGT("laddr={}, paddr {}~0x{:x} => {}~0x{:x}, crc=0x{:x} done -- {}",
	 t, laddr, prev_addr, prev_len, addr, len, checksum, *cursor);
  // 读取新游标的引用数，避免继续依赖修改前的页位置。
  co_return res->get_refcount();
}

/**
 * update_mappings: batch version - for each extent, navigate from the data
 * extent up to its parent leaf (via get_parent_node), construct a cursor,
 * then call _update_mapping to patch paddr + checksum.  The nullptr child
 * argument means the child pointer is already correct in the leaf.
 */
// 在提交过程中逐个同步已关联子块的物理地址和校验值。
BtreeLBAManager::update_mappings_ret
BtreeLBAManager::update_mappings(
  Transaction& t,
  const std::list<LogicalChildNodeRef>& extents)
{
  LOG_PREFIX(BtreeLBAManager::update_mappings);
  auto c = get_context(t);
  // 整批复用同一棵事务树，调用方需在异步遍历期间保留列表。
  return with_btree<LBABtree>(
    cache,
    c,
    [c, &extents, FNAME, this](auto &btree) {
    // 顺序修改各项，后续子块按前一轮修改后的树取得父页。
    return trans_intr::do_for_each(
      extents,
      [this, FNAME, c, &btree](auto &extent) {
      // 从子块沿父链接取得事务可见版本，避免逐块从根查找。
      return extent->get_parent_node(c.trans, c.cache
      ).si_then([c, &extent, FNAME, &btree, this](auto leaf) {
	if (leaf->is_pending()) {
	  TRACET("find pending extent {} for {}",
		 c.trans, (void*)leaf.get(), *extent);
	}
	// 为本轮取得的游标延长生命周期，直至异步更新结束。
	return seastar::do_with(
	  btree.get_cursor(c, leaf, extent->get_laddr()),
	  [this, c, &extent, FNAME](auto &cursor) {
	  // 反查结果必须精确对应当前子块。
	  assert(!cursor->is_end() &&
	    cursor->get_laddr() == extent->get_laddr());
	  // 取出并清除保存的旧地址，没有迁移记录时以当前地址参与比较。
	  auto prev_addr = extent->get_prior_paddr_and_reset();
	  // 新位置和校验值来自已经完成地址分配的子块。
	  auto len = extent->get_length();
	  auto addr = extent->get_paddr();
	  auto checksum = extent->get_last_committed_crc();
	  TRACET("cursor={}, paddr {}~0x{:x} => {}, crc=0x{:x}",
		 c.trans, *cursor, prev_addr, len, addr, checksum);
	  assert(!addr.is_null());
	  // 复用叶值更新路径，已关联的块无需再次安装子指针。
	  return this->_update_mapping(
	    c.trans,
	    *cursor,
	    [prev_addr, addr, len, checksum, extent, c](
	      const lba_map_val_t &in) {
	      lba_map_val_t ret = in;
	      // 批量同步只处理长度不变的直接项。
	      ceph_assert(in.pladdr.is_paddr());
	      ceph_assert(in.len == len);
	      // 叶项仍指向旧位置时才切换主地址。
	      if (likely(in.pladdr.get_paddr() == prev_addr)) {
                ret.pladdr = addr;
                // 清理脏块产生的新内容不能再沿用旧影子副本。
                if (c.trans.get_src() == transaction_type_t::TRIM_DIRTY) {
                  // This is a dirty onode/omap extent that are rewritten,
                  // the shadow extent should be removed.
                  ret.shadow_paddr = P_ADDR_NULL;
                }
              } else {
                // this can only happen when the extent is EXIST_CLEAN
                // and is demoted onto the cold tier by a DEMOTE trans.
                // 地址已切换的例外要求干净块已从热层降到冷层且影子已清空。
                assert(in.shadow_paddr == P_ADDR_NULL);
                assert(extent->is_exist_clean());
                assert(extent->get_paddr() == in.pladdr.get_paddr());
                assert(c.cache.is_on_cold_tier(extent->get_paddr()));
                assert(!c.cache.is_on_cold_tier(prev_addr));
              }
	      // 无论地址是否已提前切换，都用当前子块校验值收尾。
	      ret.checksum = checksum;
	      return ret;
	    },
	    nullptr   // all the extents should have already been
		      // added to the fixed_kv_btree
	  ).si_then([c, prev_addr, len, addr,
		    checksum, FNAME](auto res) {
	      DEBUGT("paddr {}~0x{:x} => {}, crc=0x{:x} done -- {}",
		     c.trans, prev_addr, len,
		     addr, checksum, *res);
	      // 当前项完成后允许异步遍历进入下一项。
	      return update_mapping_iertr::make_ready_future();
	    },
	    // 已关联子块不应丢失映射，预期之外的错误触发断言。
	    update_mapping_iertr::pass_further{},
	    /* ENOENT in particular should be impossible */
	    crimson::ct_error::assert_all(
	      "Invalid error in BtreeLBAManager::update_mappings"
	    )
	  );
	});
      });
    });
  });
}

/**
 * get_physical_extent_if_live: check if an LBA tree node at (type, paddr,
 * laddr) is still reachable from the tree root.  Used by the cleaner/GC
 * to decide whether an on-disk node needs to be rewritten or can be
 * reclaimed.  Delegates to btree.get_internal_if_live or get_leaf_if_live.
 */
// 为分段回收核验未命中缓存的树页，物理位置已被替换时返回空引用。
BtreeLBAManager::get_physical_extent_if_live_ret
BtreeLBAManager::get_physical_extent_if_live(
  Transaction &t,
  extent_types_t type,
  paddr_t addr,
  laddr_t laddr,
  extent_len_t len)
{
  LOG_PREFIX(BtreeLBAManager::get_physical_extent_if_live);
  DEBUGT("{}, laddr={}, paddr={}, length={}",
         t, type, laddr, addr, len);
  // 候选必须是 LBA 节点，逻辑块另走区间映射查询。
  ceph_assert(is_lba_node(type));
  auto c = get_context(t);
  // 以本事务可见的树路径为准，反向索引提供的旧位置只作候选。
  return with_btree<LBABtree>(
    cache,
    c,
    [c, type, addr, laddr, len](auto &btree) {
      // 内部页可能位于多层，沿逻辑键的查找路径逐层比对物理地址。
      if (type == extent_types_t::LADDR_INTERNAL) {
	return btree.get_internal_if_live(c, addr, laddr, len);
      } else {
	// 叶类型走同一条核验路径，只比较最终定位的叶页地址。
	assert(type == extent_types_t::LADDR_LEAF ||
	       type == extent_types_t::DINK_LADDR_LEAF);
	return btree.get_leaf_if_live(c, addr, laddr, len);
      }
    });
}

/**
 * Register Seastar metrics under the "LBA" group: alloc_extents (bytes)
 * and alloc_extents_iter_nexts (search iterations).
 */
void BtreeLBAManager::register_metrics(store_index_t store_index)
{
  LOG_PREFIX(BtreeLBAManager::register_metrics);
  DEBUG("start");
  stats = {};
  namespace sm = seastar::metrics;
  metrics.add_group(
    "LBA",
    {
      sm::make_counter(
        "alloc_extents",
        stats.num_alloc_extents,
        sm::description("total number of lba alloc_extent operations"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "alloc_extents_iter_nexts",
        stats.num_alloc_extents_iter_nexts,
        sm::description("total number of iterator next operations during extent allocation"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
}

/**
 * _update_mapping: core update primitive.
 * Creates a partial iterator from the cursor, applies f(old_val) to compute
 * the new value.  If refcount drops to 0 → btree.remove (entry is deleted).
 * Otherwise → btree.update (in-place value change with CoW).
 * The LogicalChildNode* is linked as the leaf's child pointer when non-null
 * and not already tracked.
 */
// 消费当前叶值并按回调算出的引用数选择更新或删除。
BtreeLBAManager::_update_mapping_ret
BtreeLBAManager::_update_mapping(
  Transaction &t,
  LBACursor &cursor,
  update_func_t f,
  LogicalChildNode* nextent)
{
  // 新子块参数允许为空或真实节点，不能用预留指针代替。
  assert(!is_reserved_ptr(nextent));
  assert(cursor.is_viewable());
  auto c = get_context(t);
  // 复用可见游标的页和槽位，在本事务的树上恢复局部迭代器。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = btree.make_partial_iter(c, cursor);
  // 回调只计算新值，实际树修改由下方两个分支统一完成。
  auto ret = f(iter.get_val());
  // 最后一个引用消失时移除整项，等待可能发生的合并或重平衡。
  if (ret.refcount == 0) {
    iter = co_await btree.remove(
      c,
      iter
    );
    // 删除后游标指向后继，删去末项时可以停在树尾。
    co_return iter.get_cursor(c);
  } else {
    // 仍有引用时保留原键，将计算出的值写入可写叶。
    iter = btree.update(
      c,
      iter,
      ret,
      // child-ptr may already be correct,
      // see LBAManager::update_mappings()
      // 已有父跟踪关系的子块无需重新挂接。
      nextent && !nextent->has_parent_tracker()
        ? nextent : nullptr
    );
    // 提供了子块时，其父链接最终必须指向更新后的实际叶页。
    assert(!nextent ||
	   (nextent->has_parent_tracker()
	    && nextent->peek_parent_node().get() == iter.get_leaf_node().get()));
    // 使用新位置构造可解引用的游标，避免复用写时复制前的版本。
    LBACursorRef cursor = iter.get_cursor(c);
    assert(!cursor->is_end());
    co_return cursor;
  }
}

/**
 * scan_mapped_space: two-pass full tree scan for space accounting.
 *
 * Pass 1 (data): iterate all leaf entries from L_ADDR_MIN; for each direct
 *   mapping (non-indirect, non-zero paddr), invoke scan_visitor with the
 *   physical address, length, type, and laddr.
 *
 * Pass 2 (tree nodes): re-traverse from L_ADDR_MIN with a tree_visitor
 *   callback that fires for every internal and leaf node visited during
 *   the descent.  This captures the tree's own metadata space usage.
 */
// 挂载扫描分开统计数据区间和树页，避免克隆重复计算共享空间。
BtreeLBAManager::scan_mapped_space_ret
BtreeLBAManager::scan_mapped_space(
  Transaction &t,
  BtreeLBAManager::scan_mapped_space_func_t &&f)
{
  LOG_PREFIX(BtreeLBAManager::scan_mapped_space);
  DEBUGT("scan lba tree", t);
  auto c = get_context(t);
  // 将访问器保存在协程中，供两轮跨页遍历共同调用。
  auto scan_visitor = std::move(f);
  auto btree = co_await crimson::os::seastore::get_btree<LBABtree>(c);
  // 按缓存提供的设备块大小检查字节长度对齐。
  auto block_size = cache.get_block_size();
  // 从最小逻辑键开始，第一轮只检查叶项代表的数据区间。
  auto pos = co_await btree.lower_bound(c, L_ADDR_MIN);
  while (!pos.is_end()) {
    // 间接项共享已有数据，零映射尚未占用物理空间，两者均跳过。
    if (pos.get_val().pladdr.is_laddr() ||
        pos.get_val().pladdr.get_paddr().is_zero()) {
      // 跳过时也要先推进，否则会反复检查同一项。
      pos = co_await pos.next(c);
      continue;
    }
    TRACET("tree value {}~{} {}~{} used, type {}",
           c.trans,
           pos.get_key(),
           pos.get_val().len,
           pos.get_val().pladdr.get_paddr(),
           pos.get_val().len,
           pos.get_val().type);
    // 交给空间管理器的区间必须非空且包含整数个设备块。
    ceph_assert(pos.get_val().len > 0 &&
                pos.get_val().len % block_size == 0);
    ceph_assert(pos.get_val().pladdr != pladdr_t{LOCAL_CLONE_ID_NULL});
    // 每项只报告主物理位置、长度、类型和逻辑键。
    scan_visitor(
        pos.get_val().pladdr.get_paddr(),
        pos.get_val().len,
        pos.get_val().type,
        pos.get_key());
    // 当前项记账后再等待下一个叶位置。
    pos = co_await pos.next(c);
  }

  // 第二轮由路径访问器报告内部页和叶页本身占用的空间。
  LBABtree::mapped_space_visitor_t tree_visitor =
    [&scan_visitor, block_size, FNAME, c](
      paddr_t paddr, laddr_t key, extent_len_t len,
      depth_t depth, extent_types_t type, LBABtree::iterator&) {
    TRACET("tree node {}~{} {}, depth={} used",
           c.trans, paddr, len, type, depth);
    // 树页须有绝对地址且长度按块对齐，叶层深度为一。
    ceph_assert(paddr.is_absolute());
    ceph_assert(len > 0 && len % block_size == 0);
    ceph_assert(depth >= 1);
    // 复用同一访问器，键在此表示节点管辖区间的起点。
    return scan_visitor(paddr, len, type, key);
  };

  // 首次下降也要传入访问器，才能覆盖根页和最左路径。
  pos = co_await btree.lower_bound(c, L_ADDR_MIN, &tree_visitor);
  while (!pos.is_end()) {
    // 继续向右遍历，在进入新节点时补记其占用。
    pos = co_await pos.next(c, &tree_visitor);
  }
}

/**
 * get_containing_cursor: find the mapping whose range [key, key+len)
 * contains laddr.  Uses upper_bound_right(laddr) and checks bounds.
 * Returns enoent if no mapping spans laddr.
 */
// 在任意逻辑偏移处查找包含该字节的映射。
BtreeLBAManager::get_cursor_ret
BtreeLBAManager::get_containing_cursor(
  op_context_t c,
  LBABtree &btree,
  laddr_t laddr)
{
  LOG_PREFIX(BtreeLBAManager::get_containing_cursor);
  TRACET("{}", c.trans, laddr);
  // 允许命中下界的前一项，因为它可能跨过查询位置。
  return btree.upper_bound_right(c, laddr
  ).si_then([c, laddr, FNAME](LBABtree::iterator iter)
	    -> get_cursor_ret {
    // 排除树尾、空洞和恰好等于映射右端的地址。
    if (iter.is_end() ||
	iter.get_key() > laddr ||
	iter.get_key() + iter.get_val().len <=laddr) {
      ERRORT("laddr={} doesn't exist", c.trans, laddr);
      // 缺少覆盖项时返回未找到，不把右邻当成命中。
      return crimson::ct_error::enoent::make();
    }
    TRACET("{} got {}, {}",
	   c.trans, laddr, iter.get_key(), iter.get_val());
    // 返回原始整项的游标，保留起点供调用者计算片内偏移。
    return get_cursor_iertr::make_ready_future<
      LBACursorRef>(iter.get_cursor(c));
  });
}

#ifdef UNIT_TESTS_BUILT
BtreeLBAManager::get_end_mapping_ret
BtreeLBAManager::get_end_mapping(
  Transaction &t)
{
  LOG_PREFIX(BtreeLBAManager::get_end_mapping);
  DEBUGT("", t);
  auto c = get_context(t);
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = co_await btree.end(c);
  co_return iter.get_cursor(c);
}
#endif

/**
 * remap_mappings: split/shrink an existing mapping into multiple pieces
 * according to the remap entries.  Each remap specifies an (offset, length)
 * sub-range of the original mapping.
 *
 * The first remap replaces the original entry (via btree.replace); subsequent
 * remaps are inserted as new entries (via btree.insert).  For indirect
 * mappings, the local_clone_id is preserved; for direct mappings, the paddr
 * is adjusted by the sub-range offset.  After all modifications, cursors are
 * refreshed in parallel since inserts may have invalidated earlier ones.
 */
// 把一个映射改写为调用方指定的保留片段，最后统一校正游标。
BtreeLBAManager::remap_ret
BtreeLBAManager::remap_mappings(
  Transaction &t,
  LBACursorRef cursor,
  std::vector<remap_entry_t> remaps)
{
  LOG_PREFIX(BtreeLBAManager::remap_mappings);
  DEBUGT("{}", t, *cursor);
  // 改树前记录原键、类型和长度，后续偏移均以原区间为准。
  assert(cursor->is_viewable());
  auto orig_indirect = cursor->is_indirect();
  auto orig_laddr = cursor->get_laddr();
  [[maybe_unused]] auto orig_len = cursor->get_length();
  auto c = get_context(t);
  // 从当前游标建立替换位置，先取得用于校验的原叶值。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto iter = btree.make_partial_iter(c, *cursor);
  auto orig_val = iter.get_val();
  std::vector<LBACursorRef> ret;
  // 只允许拆分默认引用数的项，直接项还须有绝对物理地址。
  assert(orig_val.refcount == EXTENT_DEFAULT_REF_COUNT);
  assert(orig_indirect ||
	 (orig_val.pladdr.is_paddr() &&
	  orig_val.pladdr.get_paddr().is_absolute()));
  auto type = cursor->get_extent_type();
  // 记录上一片段的起始偏移和取值位置，用于逐段平移。
  auto off = 0;
  auto last_iter = iter;
  // 按输入顺序生成片段，每段都必须处在原字节范围内。
  for (auto &remap : remaps) {
    assert(remap.offset + remap.len <= orig_len);
    // 只有直接项才为片段传入实体子块。
    assert((bool)remap.extent == !orig_indirect);
    // 将原逻辑键加字节偏移，检查结果能表示对齐的逻辑键。
    auto new_key = (orig_laddr + remap.offset).checked_to_laddr();
    auto f = [&last_iter, &remap, &off, &t, FNAME, type] {
      // 从保存的迭代器取值，用相邻起点之差计算本轮地址增量。
      lba_map_val_t val = last_iter.get_val();
      auto cur_off = remap.offset - off;
      // 间接项保留局部克隆标识，片段位置由新逻辑键体现。
      if (val.pladdr.is_laddr()) {
        DEBUGT("{} + {:#x}",
          t,
          val.pladdr.get_local_clone_id(),
          remap.offset);
      } else {
        // 直接项的物理起点随片段平移。
        auto paddr = val.pladdr.get_paddr();
        val.pladdr = paddr + cur_off;
        // 若有影子副本，必须取它的同一字节片段。
        if (val.shadow_paddr != P_ADDR_NULL) {
          val.shadow_paddr = val.shadow_paddr.add_offset(cur_off);
        }
      }
      // 每段使用自己的长度和默认引用数，原整段校验值不能复用。
      val.len = remap.len;
      val.refcount = EXTENT_DEFAULT_REF_COUNT;
      // Checksum will be updated when the committing the transaction
      val.checksum = CRC_NULL;
      val.type = type;
      return val;
    };
    // committing the transaction
    // 首段替换原项，若新键越过本叶范围则由树跨页插入并删除旧键。
    if (remap.offset == remaps.front().offset) {
      iter = co_await btree.replace(
        c, std::move(iter), new_key,
        std::move(f),
        // 间接片段使用占位指针，直接片段关联各自的子块。
        orig_indirect
          ? get_reserved_ptr<LBALeafNode, laddr_t>()
          : remap.extent);
      // 保存首段游标，并将插入位置推进到它的右邻。
      ret.push_back(iter.get_cursor(c));
      iter = co_await iter.next(c);
    } else {
      // 后续片段作为新键插入，沿用首段对指针种类的约束。
      auto p = co_await btree.insert(
        c, iter, new_key, f(),
        orig_indirect
          ? get_reserved_ptr<LBALeafNode, laddr_t>()
          : remap.extent);
      auto &[it, inserted] = p;
      // 已存在同键项违反片段独立插入的约定。
      ceph_assert(inserted);
      ret.push_back(it.get_cursor(c));
      // 保存新插入项供下一轮取值，插入位置另行向右推进。
      last_iter = it;
      iter = co_await it.next(c);
    }
    // 保存本段相对原键的字节偏移，供下一段求差。
    off = remap.offset;
  }
  // 叶分裂可能使早先位置失效，等所有游标并行刷新完成后才返回。
  co_await trans_intr::parallel_for_each(
    ret,
    [](auto &cursor) {
      return cursor->refresh();
    });
  co_return ret;
}

/**
 * update_paddr_sync: synchronous paddr update for a mapping already in cache.
 * Used when a background rewrite transaction has relocated an extent --
 * the current transaction's pending leaf already has the entry, and we
 * just need to patch its paddr.  Uses lower_bound_sync (no I/O).
 */
// 在不发起读盘的前提下修正已复制到目标区间的物理地址。
void BtreeLBAManager::update_paddr_sync(
  Transaction &t,
  laddr_t laddr,
  paddr_t paddr,
  extent_len_t len,
  std::optional<paddr_t> shadow)
{
  LOG_PREFIX(BtreeLBAManager::update_paddr_sync);
  DEBUGT("laddr={}, paddr={}", t, laddr, paddr);
  auto c = get_context(t);
  // 同步取得缓存中的树和首个起点不小于目标键的项。
  auto btree = get_btree_sync<LBABtree>(c);
  auto iter = btree.lower_bound_sync(c, laddr);
  // 只修补右端未越出目标范围的完整片段。
  while (iter.get_key() + iter.get_val().len <= laddr + len) {
    // 该入口预期处理本事务已触及的待提交叶。
    assert(iter.get_leaf_node()->is_pending());
    // 克隆引用和零映射都不应接收实体块的新位置。
    if (iter.get_val().pladdr.is_laddr() ||
        iter.get_val().pladdr.get_paddr().is_zero()) {
      TRACET("skipping mapping {}~{}", t, iter.get_key(), iter.get_val());
      // 缓存路径无法继续时结束同步，不能在回调中切换为异步查找。
      if (!iter.next_sync(c)) {
        // can't reach the next mapping, which means the next
        // mapping mustn't have been touched by the current
        // transactions, we don't need to continue, just leave
        return;
      }
      continue;
    }
    // 按当前页槽和键同步解析子块，实体映射必须有有效子块。
    auto child = iter.get_leaf_node()->get_child_sync<LogicalChildNode>(
      c.trans, c.cache, iter.get_leaf_pos(), iter.get_key());
    ceph_assert(is_valid_child_ptr(child.get()));
    // 首次待写的块有自己的新位置，不能用旧来源的迁移结果覆盖。
    if (child->is_initial_pending()) {
      TRACET("{} is initial_pending, skipping", t, *child);
      // 跳过新块后也只能沿已经缓存的路径前进。
      if (!iter.next_sync(c)) {
        // can't reach the next mapping, which means the next
        // mapping mustn't have been touched by the current
        // transactions, we don't need to continue, just leave
        return;
      }
      continue;
    }
    // 剩余待修正对象应是引用已有数据的干净块。
    ceph_assert(child->is_exist_clean());
    auto cursor = iter.get_cursor(c);
    // 片段起点到目标基址的字节距离同时适用于主副本和影子副本。
    extent_len_t off = cursor->get_laddr().get_byte_distance<
      extent_len_t>(laddr);
    paddr_t shadow_paddr;
    // 可选参数有值表示显式修改影子地址，其中空地址表示删除副本。
    if (shadow) {
      // the committing txn changed the shadow
      // to *shadow
      shadow_paddr = *shadow;
      // 只对真实影子地址增加片段偏移，空地址保持原样。
      if (shadow_paddr != P_ADDR_NULL) {
        shadow_paddr = shadow_paddr + off;
      }
    // 未指定修改时沿用片段继承的影子位置，无需再次平移。
    } else if (cursor->has_shadow_paddr()) {
      // shadow is preserved by the committer,
      // and the copy inherited one, so the source
      // was promoted when it's copied
      shadow_paddr = cursor->get_shadow_paddr();
    } else {
      // shadow is preserved, and nothing is
      // inherited: not currently promoted
      // 既无显式修改也无继承副本，继续保持空影子地址。
      shadow_paddr = P_ADDR_NULL;
    }
    // 按片段偏移回填新主地址，保留片段自己的引用数和校验值。
    iter = btree.update(
      c,
      std::move(iter),
      lba_map_val_t{
        cursor->get_length(),
        pladdr_t{paddr + off},
        shadow_paddr,
        cursor->get_refcount(),
        cursor->get_checksum(),
        cursor->get_extent_type()},
      nullptr,
      // 同步更新不推进用户修改计数，原槽位仍可供游标使用。
      modification_t::TRANS_SYNC);
    // 无法同步到达下一项时结束，已完成的更新留在当前事务中。
    if (!iter.next_sync(c)) {
      // can't reach the next mapping, which means the next
      // mapping mustn't have been touched by the current
      // transactions, we don't need to continue, just leave
      return;
    }
  }
}

// ---------------------------------------------------------------------------
// Move / clone operations
// ---------------------------------------------------------------------------

/**
 * _copy_mapping: copy the mapping at 'src' to 'dest_laddr' without removing
 * src.  Steps:
 *   1. Build partial iterators for both src and dest cursors.
 *   2. Determine the pladdr: for indirect → local_clone_id, for direct → paddr.
 *   3. Register the key copy with the transaction (new_lba_key_copied) so
 *      that if a background rewrite changes src's paddr before commit, the
 *      dest copy gets patched too (via update_paddr_sync callback).
 *   4. btree.copy() inserts the new entry using src's value.
 *   5. Refresh src (may have been invalidated by the insert's splits).
 */
// 建立目标项并保留源项，供普通移动和移动后克隆共用。
BtreeLBAManager::move_mapping_ret
BtreeLBAManager::_copy_mapping(
  op_context_t c,
  LBABtree &btree,
  LBACursorRef src,
  laddr_t dest_laddr,
  LBACursorRef dest,
  LogicalChildNode *extent)
{
  LOG_PREFIX(BtreeLBAManager::_copy_mapping);
  // 目标可指向树尾，源必须是可见且有实际内容的单引用项。
  assert(src && dest);
  assert(dest->is_viewable());
  assert(src->is_viewable());
  assert(!src->is_end());
  assert(src->get_refcount() == EXTENT_DEFAULT_REF_COUNT);
  // 直接项必须携带子块，间接项则只需占位槽。
  assert(!src->is_indirect() == (bool)extent);
  DEBUGT("src={} dest={} dest_laddr={}", c.trans, *src, *dest, dest_laddr);
  // 将两个游标移入结果对象，等待复制时仍持有源和目标页。
  move_mapping_ret_t ret{std::move(src), std::move(dest)};
  auto &cursor = *ret.dest;
  // 从右邻恢复插入位置，从源游标恢复要复制的叶项。
  auto iter = btree.make_partial_iter(c, cursor);
  auto &scursor = *ret.src;
  auto src_iter = btree.make_partial_iter(c, scursor);
  // 目标右侧已有映射时，整个复制区间都须位于它之前。
  if (!iter.is_end()) {
    assert(iter.get_key() >= dest_laddr + ret.src->get_length());
  }
  // insert the src mapping to dest
  // attach extent to the new mapping if it exists
  pladdr_t addr;
  // 这里区分两种地址编码，下方复制操作实际传入的是源迭代器。
  if (ret.src->is_indirect()) {
    addr = ret.src->get_intermediate_key().get_local_clone_id();
  } else {
    addr = ret.src->get_paddr();
  }
  // 在事务中登记源键、目标键和字节长度，供按源键查找同步目标。
  c.trans.new_lba_key_copied(
    ret.src->get_key(),
    dest_laddr,
    ret.src->get_length(),
    [this, c](laddr_t laddr, paddr_t paddr,
              extent_len_t len, std::optional<paddr_t> shadow) {
      // 若事务调用同步回调，则在复制目标的缓存范围内修补位置。
      update_paddr_sync(c.trans, laddr, paddr, len, shadow);
    });
  // 等待通用树复制源值，直接项关联原有子块，间接项使用预留槽。
  auto [niter, inserted] = co_await btree.copy(
      c,
      std::move(iter),
      dest_laddr,
      std::move(src_iter),
      extent ? extent : get_reserved_ptr<LBALeafNode, laddr_t>());
  // 目标必须是新键，以插入后的真实位置替换原提示游标。
  ceph_assert(inserted);
  ret.dest = niter.get_cursor(c);
  // 插入可能改变源所在的叶页，返回前重新解析源位置。
  co_await ret.src->refresh();
  co_return ret;
}

/**
 * _move_mapping: copy src to dest_laddr, then remove src by decrementing
 * its refcount to 0 (which triggers _update_mapping → btree.remove).
 * After removal, refreshes dest and advances dest's cursor to the next
 * entry (so the caller gets the position after the moved mapping).
 */
// 将单引用映射移到目标键，并返回两处可继续遍历的位置。
BtreeLBAManager::move_mapping_ret
BtreeLBAManager::_move_mapping(
  Transaction &t,
  LBACursorRef src,
  laddr_t dest_laddr,
  LBACursorRef dest,
  LogicalChildNode *extent) {
  LOG_PREFIX(BtreeLBAManager::_move_mapping);
  // 两个位置都须可见，源项引用数必须允许一次递减就删除。
  assert(src && dest);
  assert(dest->is_viewable());
  assert(src->is_viewable());
  assert(!src->is_end());
  assert(src->get_refcount() == EXTENT_DEFAULT_REF_COUNT);
  DEBUGT("src={} dest={}", t, *src, *dest);
  auto c = get_context(t);
  // 在同一事务内先建立目标，复制失败时不会进入删除步骤。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto ret = co_await _copy_mapping(
    c, btree, std::move(src), dest_laddr, std::move(dest), extent);

  // 源引用归零后返回其后继，随后不能再按旧源键刷新。
  ret.src = co_await update_mapping_refcount(
    c.trans, ret.src, -1
  ).handle_error_interruptible(
    // 仅传递移动接口声明的错误，意外错误按约定终止。
    move_mapping_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error"));

  // 删除可能合并目标所在叶，先刷新目标再计算后继。
  co_await ret.dest->refresh();
  auto iter = btree.make_partial_iter(c, *ret.dest);
  // 目标游标前进一步，因此返回值并不停在新插入项上。
  iter = co_await iter.next(c);
  ret.dest = iter.get_cursor(c);

  co_return ret;
}

/**
 * move_and_clone_direct_mapping: copy src to dest_laddr (transferring the
 * data extent), then convert the original src mapping into an indirect one
 * that points to the new dest mapping.  This is used during snapshot
 * operations: the data extent lives at the new location, and the old laddr
 * becomes a clone reference to it.
 *
 * After converting src to indirect, its child pointer is reset (the data
 * extent is now owned by dest, not src).
 */
// 将直接项移到新键，同时保留原键作为间接引用。
BtreeLBAManager::move_mapping_ret
BtreeLBAManager::move_and_clone_direct_mapping(
  Transaction &t,
  LBACursorRef src,
  laddr_t dest_laddr,
  LBACursorRef dest,
  LogicalChildNode &extent)
{
  LOG_PREFIX(BtreeLBAManager::move_and_clone_direct_mapping);
  // 要求源是可见的单引用直接项，目标提供有效插入位置。
  assert(src && dest);
  assert(dest->is_viewable());
  assert(src->is_viewable());
  assert(!src->is_indirect());
  assert(!src->is_end());
  assert(src->get_refcount() == EXTENT_DEFAULT_REF_COUNT);
  DEBUGT("src={} dest={}", t, *src, *dest);
  auto c = get_context(t);
  // 先把实体子块和直接映射复制到目标，等待目标键可用。
  auto btree = co_await get_btree<LBABtree>(cache, c);
  auto ret = co_await _copy_mapping(
    c, btree, std::move(src), dest_laddr, std::move(dest), &extent);

  // turn the src mapping into an indirect one pointing to
  // the previously inserted mapping
  // 在原键下改值而不删除源项，使原地址仍能访问同一数据。
  auto cursor = co_await _update_mapping(
    c.trans,
    *ret.src,
    [&ret](const auto &in) {
      lba_map_val_t val = in;
      // 源项只保存目标的局部克隆标识，校验和影子位置归直接项。
      val.pladdr = ret.dest->get_key().get_local_clone_id();
      val.checksum = 0;
      val.shadow_paddr = P_ADDR_NULL;
      return val;
    },
    nullptr
  ).handle_error_interruptible(
    // 源项刚刚刷新过，转换时遇到预期外错误视为约定被破坏。
    move_mapping_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error"));

  // 按更新后的间接项重新取得叶槽，不能沿用复制前的位置。
  assert(cursor->is_indirect());
  auto iter = btree.make_partial_iter(c, *cursor);
  DEBUGT("resetting child ptr, leaf: {}, pos: {}",
	 t, *iter.get_leaf_node(), iter.get_leaf_pos());
  // 将原槽改为预留指针，防止源和目标同时跟踪同一实体。
  iter.get_leaf_node()->reset_child_ptr(iter.get_leaf_pos());
  // 返回转换后的源项，目标也需刷新以反映同页修改。
  ret.src = std::move(cursor);
  co_await ret.dest->refresh();
  co_return ret;
}

// 把有符号引用变化量应用到当前项，由统一更新逻辑决定是否删除。
base_iertr::future<LBACursorRef>
BtreeLBAManager::update_mapping_refcount(
  Transaction &t,
  LBACursorRef cursor,
  int delta)
{
  // 只改引用数，无需传入新的数据子块。
  co_return co_await _update_mapping(
    t,
    *cursor,
    [delta](lba_map_val_t ret) {
      // 先按有符号数检查递减结果，避免引用计数下溢。
      ceph_assert((int)ret.refcount + delta >= 0);
      ret.refcount += delta;
      return ret;
    },
    nullptr
  ).handle_error_interruptible(
    // 基础访问错误继续上传，接口之外的错误触发断言。
    base_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error")
  );
}

}
