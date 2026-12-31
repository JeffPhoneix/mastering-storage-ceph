// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/**
 * =============================================================================
 * BtreeLBAManager - the concrete LBA (Logical Block Address) manager backed
 * by a wandering B+tree (FixedKVBtree).
 *
 * This is the primary address-translation layer in Crimson Seastore.  It maps
 * logical addresses (laddr_t) to physical addresses (paddr_t) and manages the
 * lifecycle of those mappings: allocation, lookup, update, cloning (indirect
 * mappings for snapshots), remapping, and removal.
 *
 * The underlying tree is an LBABtree = FixedKVBtree<laddr_t, lba_map_val_t,
 * LBAInternalNode, LBALeafNode, LBACursor, 4096>.
 *
 * All operations are transaction-scoped - they read/modify a Transaction and
 * become visible only after commit.  The tree is copy-on-write ("wandering"):
 * modified nodes are duplicated, never updated in place.
 *
 * Key abstractions:
 *   LBACursor  - a lightweight handle to a single leaf entry (see lba_btree_node.h)
 *   LBAMapping - a higher-level wrapper combining direct + optional indirect cursors
 *                (see lba_mapping.h)
 *   alloc_mapping_info_t - describes one mapping to be inserted (key, value, extent)
 * =============================================================================
 */

#pragma once

#include <iostream>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "include/buffer_fwd.h"
#include "include/interval_set.h"
#include "common/interval_map.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/btree/fixed_kv_btree.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/cache.h"

#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/btree/btree_types.h"

namespace crimson::os::seastore {
class LogicalCachedExtent;
}

namespace crimson::os::seastore::lba {
class BtreeLBAManager;

/**
 * The concrete btree type: keys are laddr_t, values are lba_map_val_t
 * (length, pladdr, refcount, checksum, extent-type), nodes are 4096 bytes.
 */
// 将通用定长树绑定到逻辑地址键、映射值和两种 LBA 页。
using LBABtree = FixedKVBtree<
  laddr_t, lba_map_val_t, LBAInternalNode,
  LBALeafNode, LBACursor, LBA_BLOCK_SIZE>;

/**
 * BtreeLBAManager
 *
 * Uses a wandering btree to track two things:
 * 1) lba state including laddr_t -> paddr_t mapping
 * 2) reverse paddr_t -> laddr_t mapping for gc (TODO)
 *
 * Generally, any transaction will involve
 * 1) deltas against lba tree nodes
 * 2) new lba tree nodes
 *    - Note, there must necessarily be a delta linking
 *      these new nodes into the tree -- might be a
 *      bootstrap_state_t delta if new root
 *
 * get_mappings, alloc_extent_*, etc populate a Transaction
 * which then gets submitted
 *
 * Some additional implementation notes:
 *
 * Transaction flow:
 *   1. Read operations (get_cursor, get_cursors, scan_mappings) traverse the
 *      tree within the transaction's view and return LBACursorRef handles.
 *   2. Write operations (alloc_extent, reserve_region, clone_mapping, etc.)
 *      produce deltas against tree nodes (CoW) and/or allocate new nodes.
 *   3. On commit, new/modified tree nodes are written out; the root pointer
 *      is atomically updated.
 *
 * Mapping types:
 *   - Direct:   laddr → paddr (normal data extent)
 *   - Indirect: laddr → intermediate_laddr (clone/snapshot, points to another
 *               LBA entry that holds the actual paddr)
 *   - Zero:     laddr → P_ADDR_ZERO (reserved region, no data yet)
 */
// 管理事务视图中的正向映射，回收候选的反向索引由独立管理器维护。
class BtreeLBAManager : public LBAManager {
public:
  // 与事务管理器共享缓存，实例编号用于区分分片内的存储实例。
  BtreeLBAManager(Cache &cache, store_index_t store_index)
    : cache(cache)
  {
    register_metrics(store_index);
  }

  // ---------------------------------------------------------------------------
  // Lookup operations - read the LBA tree to find mappings.
  // All return LBACursorRef handles into the tree within the transaction's view.
  // ---------------------------------------------------------------------------

  /**
   * Create the initial empty LBA tree (single empty leaf as root).
   */
  // 在格式化事务的可写根块中安装初始叶根。
  mkfs_ret mkfs(
    Transaction &t) final;

  /**
   * Find all mappings that overlap the range [offset, offset+length).
   * Uses upper_bound_right to find the first overlapping entry, then
   * iterates forward.  Returns a list of cursors.
   */
  // 返回与指定字节范围相交的完整映射游标，空洞不产生占位结果。
  get_cursors_ret get_cursors(
    Transaction &t,
    laddr_t offset, extent_len_t length) final;

  /**
   * Find the mapping at exactly 'offset', or (if search_containing) the
   * mapping whose range contains 'offset'.  Returns enoent if not found.
   */
  // 默认要求起始键相等，开启包含查找后允许地址落在映射内部。
  get_cursor_ret get_cursor(
    Transaction &t,
    laddr_t offset,
    bool search_containing = false) final;

  /**
   * Find the mapping for a known LogicalChildNode by navigating up from
   * the extent to its parent leaf node (avoids a full tree traversal).
   */
  // 从已跟踪的逻辑子块反查本事务可见的父叶。
  get_cursor_ret get_cursor(
    Transaction &t,
    LogicalChildNode &extent) final;

  /**
   * Standard btree lower_bound - returns cursor to first entry >= laddr.
   */
  // 按起始键找第一个不小于给定地址的项，允许返回末尾游标。
  lower_bound_ret lower_bound(
    Transaction &t,
    laddr_t laddr) final;

  // 供区间降级定位首项，走到树尾时以找不到映射的错误结束。
  upper_bound_right_ret upper_bound_right(
    Transaction &t,
    laddr_t laddr) final;

  // 提升后由新块提供主地址，原位置保留为影子地址。
  promote_extent_ret promote_extent(
    Transaction &t,
    LBACursor &cursor,
    std::vector<LogicalChildNodeRef> extents) final;

  // 将直接映射切回已有影子副本，并清除影子标记。
  demote_extent_ret demote_extent(
    Transaction &t,
    LBACursor &cursor,
    LogicalChildNode &extent) final;

   // ---------------------------------------------------------------------------
   // Allocation operations - insert new mappings into the LBA tree.
   // ---------------------------------------------------------------------------

  /**
   * Reserve a region at a specific laddr (inserts a zero-mapping with
   * P_ADDR_ZERO).  'pos' is a cursor used as an insertion hint.
   */
  // 在给定游标之前按指定地址预留逻辑字节范围。
  alloc_extent_ret reserve_region(
    Transaction &t,
    LBACursorRef pos,
    laddr_t laddr,
    extent_len_t len,
    extent_types_t type) final;

  /**
   * Reserve a region using a hint-based address search.  Delegates to
   * alloc_contiguous_mappings with a single zero-mapping info.
   */
  // 按提示寻找能容纳整个零映射的空隙。
  alloc_extent_ret reserve_region(
    Transaction &t,
    laddr_hint_t hint,
    extent_len_t len,
    extent_types_t type) final
  {
    // 零映射只占逻辑范围，此时不绑定数据子块。
    std::vector<alloc_mapping_info_t> alloc_infos = {
      alloc_mapping_info_t::create_zero(len, type)};
    // 等待选址和插入都完成，描述数组在协程帧内保持有效。
    auto cursors = co_await alloc_contiguous_mappings(
      t, hint, alloc_infos);
    // 单项请求恰好取得一个游标，将其交给调用者。
    assert(cursors.size() == 1);
    co_return std::move(cursors.front());
  }

  // ---------------------------------------------------------------------------
  // Clone / move operations - support for snapshots and defragmentation.
  // ---------------------------------------------------------------------------

  /**
   * Create an indirect mapping (clone) at 'laddr' that points to 'inter_key'
   * within the direct mapping 'mapping'.  Optionally increments the refcount
   * of the target mapping (updateref=true).
   * 'pos' is used as an insertion hint for the new indirect entry.
   */
  // 克隆可只覆盖直接项的一段，是否增加直接项引用由调用方决定。
  clone_mapping_ret clone_mapping(
    Transaction &t,
    LBACursorRef pos,
    LBACursorRef mapping,
    laddr_t laddr,
    laddr_t inter_key,
    extent_len_t len,
    bool updateref) final;

  /**
   * Move an indirect mapping: copy src to dest_laddr, then remove src.
   */
  // 移动间接项只需复制克隆标识，无需传入数据块。
  move_mapping_ret move_indirect_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest) final {
    // 间接项不能持有影子物理地址。
    assert(src->is_indirect());
    assert(!src->has_shadow_paddr());
    // 空子块参数让目标叶使用占位指针。
    return _move_mapping(
      t, std::move(src), dest_laddr, std::move(dest), nullptr);
  }

  /**
   * Move a direct mapping: copy src to dest_laddr (re-linking the data
   * extent), then remove src.
   */
  // 移动直接项时需同时将逻辑子块关联到新位置。
  move_mapping_ret move_direct_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode &extent) final {
    // 只有直接项能把实体子块传给复制路径。
    assert(!src->is_indirect());
    return _move_mapping(
      t, std::move(src), dest_laddr, std::move(dest), &extent);
  }

  /**
   * Move a direct mapping and set up a clone: copies src to dest, then
   * converts the original src mapping into an indirect mapping pointing
   * at the new location.  Used during snapshot operations.
   */
  // 保留原键作为间接引用，目标键接管直接映射。
  move_mapping_ret move_and_clone_direct_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode &extent) final;

#ifdef UNIT_TESTS_BUILT
  get_end_mapping_ret get_end_mapping(Transaction &t) final;
#endif

  /**
   * Insert mappings for a vector of extents at their pre-assigned laddrs,
   * using 'pos' as a btree insertion hint.  Inserts in reverse order for
   * efficiency (each insertion stays near the hint).
   */
  // 从右侧提示位置逆序插入已定址的块，结果仍按输入顺序排列。
  alloc_extents_ret alloc_extents(
    Transaction &t,
    LBACursorRef pos,
    std::vector<LogicalChildNodeRef> ext) final;

  /**
   * Allocate a single extent: finds a free laddr near 'hint', inserts the
   * mapping (laddr -> ext.paddr), and assigns the laddr to the extent.
   * Delegates to alloc_contiguous_mappings with a single direct mapping info.
   */
  // 为尚未取得逻辑键的单块寻找空间，保留调用方给出的引用数。
  alloc_extent_ret alloc_extent(
    Transaction &t,
    laddr_hint_t hint,
    LogicalChildNode &ext,
    extent_ref_count_t refcount) final
  {
    // The real checksum will be updated upon transaction commit
    // 此入口要求新块尚无已提交校验值和逻辑地址。
    assert(ext.get_last_committed_crc() == 0);
    assert(!ext.has_laddr());
    // 空键表示等待选址，物理位置和长度取自当前块。
    std::vector<alloc_mapping_info_t> alloc_infos = {
      alloc_mapping_info_t::create_direct(
	L_ADDR_NULL,
	ext.get_length(),
	ext.get_paddr(),
	refcount,
	ext.get_last_committed_crc(),
	ext)};
    // 等待分配器将实际键写回子块，再交回对应游标。
    auto cursors = co_await alloc_contiguous_mappings(
      t, hint, alloc_infos
    );
    assert(cursors.size() == 1);
    co_return std::move(cursors.front());
  }

  /**
   * Allocate multiple extents.  If extents already have laddrs assigned
   * (has_laddr), uses alloc_sparse_mappings (each at its own address).
   * Otherwise, uses alloc_contiguous_mappings (packed sequentially from
   * a single hint-based starting point).
   */
  // 批量请求须统一使用预设键或统一由分配器连续选址。
  alloc_extents_ret alloc_extents(
    Transaction &t,
    laddr_hint_t hint,
    std::vector<LogicalChildNodeRef> extents,
    extent_ref_count_t refcount) final
  {
    std::vector<alloc_mapping_info_t> alloc_infos;
    // 由首块决定整批选址模式，空批次无法作此判断。
    assert(!extents.empty());
    auto has_laddr = extents.front()->has_laddr();
    // 每个描述借用对应子块，协程中的引用列表保证其存活。
    for (auto &extent : extents) {
      assert(extent);
      // 混用已定址和未定址的块会破坏批量偏移计算。
      assert(extent->has_laddr() == has_laddr);
      // 同时保留每个块自己的长度、地址、校验值和类型。
      alloc_infos.emplace_back(
	alloc_mapping_info_t::create_direct(
	  extent->has_laddr() ? extent->get_laddr() : L_ADDR_NULL,
	  extent->get_length(),
	  extent->get_paddr(),
	  refcount,
	  extent->get_last_committed_crc(),
	  *extent));
    }
    std::list<LBACursorRef> cursors;
    // 已有逻辑地址时要求固定选址，连同键间空隙一起检查冲突。
    if (has_laddr) {
      assert(hint.condition == laddr_conflict_condition_t::all_at_never);
      // 稀疏插入保留各块原键，结果应与描述逐项对应。
      cursors = co_await alloc_sparse_mappings(
        t, hint, alloc_infos);
      assert(alloc_infos.size() == cursors.size());
#ifndef NDEBUG
      auto info_p = alloc_infos.begin();
      auto cursor_p = cursors.begin();
      for (; info_p != alloc_infos.end(); info_p++, cursor_p++) {
	auto &cursor = *cursor_p;
	assert(cursor->get_laddr() == info_p->key);
      }
#endif
    } else {
      // 从同一个起点紧密排列所有未定址的块。
      cursors = co_await alloc_contiguous_mappings(t, hint, alloc_infos);
    }
    // 以输入顺序向事务管理器交回各块的游标。
    co_return std::vector<LBACursorRef>(cursors.begin(), cursors.end());
  }

   // ---------------------------------------------------------------------------
   // Update operations - modify existing mappings in the tree.
   // ---------------------------------------------------------------------------

  /**
   * Adjust a mapping's refcount by 'delta'.  If refcount reaches 0,
   * _update_mapping removes the entry entirely.
   */
  // 引用归零时返回被删项的后继，否则返回更新后的当前项。
  base_iertr::future<LBACursorRef> update_mapping_refcount(
    Transaction &t,
    LBACursorRef cursor,
    int delta) final;

  /**
   * Split or shrink an existing mapping according to the remap entries.
   * Used by the remap_pin flow to adjust mapping boundaries (e.g. when
   * an extent is partially overwritten).
   */
  // 按相对原映射起点的字节偏移保留指定片段。
  remap_ret remap_mappings(
    Transaction &t,
    LBACursorRef mapping,
    std::vector<remap_entry_t> remaps) final;

  // ---------------------------------------------------------------------------
  // Extent lifecycle - cache warm-up, GC, and commit-time updates.
  // ---------------------------------------------------------------------------

  /**
   * init_cached_extent
   *
   * Checks whether e is live (reachable from lba tree) and drops or initializes
   * accordingly.
   *
   * Returns if e is live.
   */
  /**
   * For logical extents: looks up e's laddr and checks if the tree entry
   * points to e's paddr.  If live, links the extent into the parent leaf's
   * child-tracking array.
   * For tree nodes (internal/leaf): delegates to LBABtree::init_cached_extent.
   */
  // 挂载时检查缓存对象能否从当前树到达，并恢复有效链接。
  init_cached_extent_ret init_cached_extent(
    Transaction &t,
    CachedExtentRef e) final;

#ifdef UNIT_TESTS_BUILT
  check_child_trackers_ret check_child_trackers(Transaction &t) final;
#endif

  /**
   * Iterate all direct mappings in [begin, end) and invoke f for each.
   * Skips indirect mappings.
   */
  // 向回调报告相交的物理地址编码项，包括零映射及影子地址字段。
  scan_mappings_ret scan_mappings(
    Transaction &t,
    laddr_t begin,
    laddr_t end,
    scan_mappings_func_t &&f) final;

  /**
   * GC/cleaner entry point: relocate an LBA tree node (internal or leaf)
   * to a new segment.  Delegates to LBABtree::rewrite_extent which
   * allocates a new copy and patches the parent pointer.  Skips non-LBA
   * extents.
   */
  // 只重写树节点，返回的异步结果覆盖本事务内的树修改。
  rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent) final;

  /**
   * Update a mapping's paddr, length, and checksum after a data extent
   * has been rewritten (e.g. during commit when extents move from
   * initial-write segment to their final location).  Validates that the
   * old paddr/length match before updating.
   */
  // 按旧地址区分主块和影子块的迁移，返回更新后的引用数。
  update_mapping_ret update_mapping(
    Transaction& t,
    LBACursorRef cursor,
    extent_len_t prev_len,
    paddr_t prev_addr,
    LogicalChildNode&) final;

  /**
   * Batch version of update_mapping for multiple extents.  For each
   * extent, navigates to its parent leaf (via get_parent_node) and
   * updates paddr + checksum.
   */
  // 批量消费子块保存的旧地址，在提交前同步已有叶项。
  update_mappings_ret update_mappings(
    Transaction& t,
    const std::list<LogicalChildNodeRef>& extents);

  /**
   * GC helper: check if a tree node at (type, paddr, laddr) is still
   * live in the tree.  Returns the extent if live, null otherwise.
   */
  // 按逻辑键重走树路径，返回物理地址仍匹配的节点或空引用。
  get_physical_extent_if_live_ret get_physical_extent_if_live(
    Transaction &t,
    extent_types_t type,
    paddr_t addr,
    laddr_t laddr,
    extent_len_t len) final;

  /**
   * Full tree scan: iterate every mapping from L_ADDR_MIN to end,
   * invoking f with (laddr, paddr, len, type) for each entry plus
   * (paddr, len) for each internal tree node.  Used for space accounting.
   */
  // 分两遍报告实际数据位置和树自身占用，供挂载时恢复空间账目。
  scan_mapped_space_ret scan_mapped_space(
    Transaction &t,
    scan_mapped_space_func_t &&f) final;

private:
  // 缓存由外部持有，树操作需要用它解析事务可见版本。
  Cache &cache;

  /**
   * Performance counters registered as Seastar metrics under the "LBA" group.
   * num_alloc_extents:            total bytes allocated via alloc_extent paths
   * num_alloc_extents_iter_nexts: total btree iterator steps during
   *                               search_insert_position (measures conflict
   *                               resolution cost when hints collide)
   */
  struct {
    uint64_t num_alloc_extents = 0;
    uint64_t num_alloc_extents_iter_nexts = 0;
  } stats;

  /**
   * Describes one mapping to be inserted into the tree.  Used by
   * alloc_contiguous_mappings, alloc_sparse_mappings, and insert_mappings.
   *
   * Three factory methods produce the three mapping flavors:
   *   create_zero     - reserved region, paddr = P_ADDR_ZERO, no data extent
   *   create_indirect - clone entry, pladdr holds a local_clone_id pointing to
   *                     the direct mapping that owns the physical data
   *   create_direct   - normal mapping, pladdr holds the paddr, 'extent'
   *                     points to the in-memory data extent for child-tracking
   */
  // 将选址所需的逻辑键、待写叶值和内存子块放在同一描述中。
  struct alloc_mapping_info_t {
    // 空键等待分配，确定后插入必须命中这个位置。
    laddr_t key = L_ADDR_NULL; // once assigned, the allocation to
			       // key must be exact and successful
    // 叶值包含字节长度、主地址或克隆标识、影子地址和引用等属性。
    lba_map_val_t value;
    // 借用真实子块用于建立父子链接，零映射和间接项无需子块。
    LogicalChildNode* extent = nullptr;

    // 必须先判别地址类型，克隆标识不能按物理零地址解释。
    bool is_zero_mapping() const {
      return value.pladdr.is_paddr() && value.pladdr.get_paddr().is_zero();
    }

    // 逻辑地址编码意味着要再查直接映射才能找到数据。
    bool is_indirect_mapping() const {
      return value.pladdr.is_laddr();
    }

    // 构造尚未选址的预留项，使用默认引用数和空影子地址。
    static alloc_mapping_info_t create_zero(
      extent_len_t len,
      extent_types_t type) {
      return {
	L_ADDR_NULL,
	{
	  len,
	  // 零地址表示已预留逻辑区间，区别于没有影子副本的空地址。
	  pladdr_t(P_ADDR_ZERO),
	  P_ADDR_NULL,
	  EXTENT_DEFAULT_REF_COUNT,
	  0,
	  type
	}};
    }
    // 间接项只保存局部克隆标识，查找时再结合本项键重建目标。
    static alloc_mapping_info_t create_indirect(
      laddr_t laddr,
      extent_len_t len,
      laddr_t intermediate_key) {
      return {
	laddr,
	{
	  len,
	  // 目标逻辑地址的其余上下文由游标提供。
	  pladdr_t(intermediate_key.get_local_clone_id()),
	  P_ADDR_NULL,
	  EXTENT_DEFAULT_REF_COUNT,
	  0,	// crc will only be used and checked with LBA direct mappings
		// also see pin_to_extent(_by_type)
	  // only OBJECT_DATA_BLOCK support indirect mapping for now
	  extent_types_t::OBJECT_DATA_BLOCK
	}};
    }
    // 直接项从子块取得类型，既可携带指定键也可留待分配。
    static alloc_mapping_info_t create_direct(
      laddr_t laddr,
      extent_len_t len,
      paddr_t paddr,
      extent_ref_count_t refcount,
      checksum_t checksum,
      LogicalChildNode& extent) {
      return {
	laddr,
	// 新描述不带影子副本，保留传入的引用数和校验值。
	{len, pladdr_t(paddr), P_ADDR_NULL, refcount, checksum, extent.get_type()},
	&extent
      };
    }
  };

  /**
   * Bundle cache + transaction into the op_context_t passed throughout
   * the btree operations.
   */
  // 将共享缓存与当前事务配对，后续查找和修改使用同一视图。
  op_context_t get_context(Transaction &t) {
    return op_context_t{cache, t};
  }

  seastar::metrics::metric_group metrics;
  void register_metrics(store_index_t store_index);

  // -------------------------------------------------------------------------
  // Internal helpers for move/copy operations.
  // -------------------------------------------------------------------------

  /*
   * _move_mapping
   *
   * copy the mapping "src" to "dest" and remove the "src" mapping.
   * If extent != null (direct mapping), re-links the data extent to the
   * new mapping.
   *
   * Return: the mappings next to "src" and the "dest" mapping
   */
  // 普通移动删除源项后返回源和目标两处的后继游标。
  move_mapping_ret _move_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode *extent);

  /*
   * _copy_mapping
   * The data extent (if any) is linked to the new destination entry.
   *
   * copy the mapping "src" to "dest", the extent attached to
   * "src" will also be attached to the dest. This is the building
   * block for _move_mapping and move_and_clone_direct_mapping
   *
   * Return: the "src" and the new "dest"
   */
  // 只建立目标项并刷新源游标，源项的去留由上层决定。
  move_mapping_ret _copy_mapping(
    op_context_t c,
    LBABtree &btree,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode *extent);

  /**
   * update_paddr_sync
   *
   * This is basically for updating the paddr of the mapping
   * that has been copied by the transaction t and modified
   * by some background rewrite transaction.
   *
   * Synchronous - requires the leaf to already be cached.
   */
  // 同步修补已缓存的目标片段，未提供影子参数时保留目标原值。
  void update_paddr_sync(
    Transaction &t,
    laddr_t laddr,
    paddr_t paddr,
    extent_len_t len,
    std::optional<paddr_t> shadow);


  /**
   * _update_mapping
   *
   * Updates mapping, removes if f returns nullopt
   *
   * Core update primitive.  Applies f(old_val) -> new_val on the mapping
   * at cursor's position.  If the resulting refcount is 0, removes the
   * entry (btree.remove).  Otherwise, updates in place (btree.update).
   *
   * Used by update_mapping_refcount, update_mapping (paddr change), and
   * remap_mappings.  The LogicalChildNode* parameter, when non-null and
   * not yet tracked, is linked as the leaf's child pointer for the entry.
   */
  // 更新可能跨页删除，异步结果携带修改后可继续访问的位置。
  using _update_mapping_ret = ref_iertr::future<LBACursorRef>;
  // 回调由旧值计算完整新值，删除条件由新引用数表示。
  using update_func_t = std::function<
    lba_map_val_t(const lba_map_val_t &v)
    >;
  // 统一执行值更新或删除，必要时为新子块建立父链接。
  _update_mapping_ret _update_mapping(
    Transaction &t,
    LBACursor &cursor,
    update_func_t f,
    LogicalChildNode*);

  // -------------------------------------------------------------------------
  // Address allocation - finding free space in the logical address range.
  // -------------------------------------------------------------------------

  /**
   * Result of search_insert_position: the chosen laddr and a btree iterator
   * positioned just past it (suitable as an insertion hint).
   */
  // 同时返回选定地址和可用于插入的右邻位置。
  struct insert_position_t {
    // 逻辑区间的实际起点，可能已按冲突策略移动。
    laddr_t laddr;
    // 保留查找路径，避免写入时再次从根定位。
    LBABtree::iterator insert_iter;
  };

  /**
   * Find a free laddr near 'hint' that doesn't conflict with existing
   * mappings.  Uses upper_bound_right + forward scan (linear or random
   * retry depending on hint.policy) to skip past occupied regions.
   * Tracks iteration cost in stats.num_alloc_extents_iter_nexts.
   */
  // 选址沿用树访问的基础错误集合。
  using search_insert_position_iertr = base_iertr;
  // 异步查找成功后地址与迭代器一同交付。
  using search_insert_position_ret =
      search_insert_position_iertr::future<insert_position_t>;
  // 按提示的冲突条件为整个字节跨度找空隙。
  search_insert_position_ret search_insert_position(
    op_context_t c,
    LBABtree &btree,
    laddr_hint_t hint,
    extent_len_t length);

  // 批量插入将树访问错误沿原异步链传回。
  using alloc_mappings_iertr = base_iertr;
  // 成功时每条输入描述对应一个按键排序的游标。
  using alloc_mappings_ret =
      alloc_mappings_iertr::future<std::list<LBACursorRef>>;

  /**
   * alloc_contiguous_mappings
   *
   * Insert a range of contiguous mappings into the LBA btree.
   *
   * hint is a non-null laddr hint for allocation. All alloc_infos' key
   * should be L_ADDR_NULL, the final laddr is relative to the allocated
   * laddr based on preceding mappings' total length.
   */
  // 未定址的各项按累计字节数在同一空隙中展开。
  alloc_mappings_ret alloc_contiguous_mappings(
    Transaction &t,
    laddr_hint_t hint,
    std::vector<alloc_mapping_info_t> &alloc_infos);

  /**
   * alloc_sparse_mappings
   *
   * Insert a range of sparse mappings into the LBA btree.
   *
   * hint is a non-null laddr hint for allocation. All of alloc_infos' key
   * are non-null laddr hints and must be incremental, each mapping's final
   * laddr maintains same offset to allocated laddr as original to hint.
   */
  // 已排序的稀疏项按首尾跨度选址，保留中间空隙。
  alloc_mappings_ret alloc_sparse_mappings(
    Transaction &t,
    laddr_hint_t hint,
    std::vector<alloc_mapping_info_t> &alloc_infos);

  /**
   * insert_mappings
   *
   * Insert all lba mappings built from alloc_infos into LBA btree before
   * iter and return the inserted LBACursors.
   *
   * NOTE: There is no guarantee that the returned cursors are all valid
   * since the successive insertion is possible to invalidate the parent
   * extent of predecessively returned LBACursor.
   */
  // 顺序插入完成后再反向收集游标，避免沿用分裂前的页位置。
  alloc_mappings_ret insert_mappings(
    op_context_t c,
    LBABtree &btree,
    LBABtree::iterator iter,
    std::vector<alloc_mapping_info_t> &alloc_infos);

  // -------------------------------------------------------------------------
  // Internal lookup helpers (take op_context + btree, avoid redundant root fetch).
  // -------------------------------------------------------------------------

  /**
   * Exact-match lookup: lower_bound(offset), return enoent if no match.
   */
  // 已持有树时直接检索相等键，后继键不能替代缺失项。
  get_cursor_ret get_cursor(
    op_context_t c,
    LBABtree& btree,
    laddr_t offset);

  /**
   * Containing-match: upper_bound_right(laddr) to find the mapping whose
   * range [key, key+len) contains laddr.
   */
  // 查找覆盖指定地址的映射，地址落在空洞时返回未找到。
  get_cursor_ret get_containing_cursor(
    op_context_t c,
    LBABtree &btree,
    laddr_t laddr);

  /**
   * Range lookup: upper_bound_right + iterate while key < offset+length.
   */
  // 共用现有树视图，按逻辑起点顺序收集相交项。
  get_cursors_ret get_cursors(
    op_context_t c,
    LBABtree& btree,
    laddr_t offset,
    extent_len_t length);

  /**
   * Resolve an indirect cursor to its target direct cursor.  An indirect
   * mapping stores a local_clone_id; get_intermediate_key() reconstructs
   * the full laddr of the direct mapping.  get_cursors() on that key
   * returns the single direct cursor that owns the physical data.
   */
  // 解析结果只应包含一个覆盖整个间接区间的直接项。
  using resolve_indirect_cursor_ret = base_iertr::future<LBACursorRef>;
  // 在给定树内按中间键及长度核实直接项覆盖关系。
  resolve_indirect_cursor_ret resolve_indirect_cursor(
    op_context_t c,
    LBABtree& btree,
    const LBACursor& indirect_cursor);

  /**
   * Convenience overload that fetches the btree internally.
   */
  // 调用方只提供上下文时，先取得树再执行同一解析。
  resolve_indirect_cursor_ret resolve_indirect_cursor(
    op_context_t c,
    const LBACursor& indirect_cursor) {
    // 仅间接项能还原中间键，引用需存活到异步查询结束。
    assert(indirect_cursor.is_indirect());
    // 树对象的使用期由异步包装延长到回调返回的操作完成。
    return with_btree<LBABtree>(
      cache,
      c,
      [c, &indirect_cursor, this](auto &btree) {
      // 复用已取到的树，避免在区间查询前再取一次根。
      return resolve_indirect_cursor(c, btree, indirect_cursor);
    });
  }
};
// 具体管理器由唯一所有者管理，缓存仍由外部持有。
using BtreeLBAManagerRef = std::unique_ptr<BtreeLBAManager>;

}
