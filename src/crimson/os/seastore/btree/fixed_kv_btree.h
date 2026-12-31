// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

/**
 * FixedKVBtree - a generic, persistent, copy-on-write B+tree for Seastore.
 *
 * This template is the shared implementation for both the LBA tree (logical ->
 * physical address mapping) and the Backref tree (physical -> logical reverse
 * mapping).  It is parameterized on:
 *   - node_key_t   : key type stored in nodes (laddr_t for LBA, paddr_t for backref)
 *   - node_val_t   : value type in leaf nodes (lba_map_val_t / backref_map_val_t)
 *   - internal_node_t / leaf_node_t : concrete extent types for inner/leaf nodes
 *   - cursor_t     : type-erased handle returned to callers (LBACursor / BackrefCursor)
 *   - node_size    : on-disk node size (typically 4096)
 *
 * The tree is "wandering": writes never update nodes in place.  Instead, nodes
 * are duplicated (CoW) via cache.duplicate_for_write(), and parent pointers are
 * updated up to the root.  All operations are transaction-scoped - mutations
 * are visible only within the transaction until commit.
 *
 * Key concepts:
 *   - iterator     : a stack of (node, position) pairs from root to leaf that
 *                    represents a position in the tree.  Can be "full" (every
 *                    level populated) or "partial" (only leaf + some parents).
 *   - cursor_t     : a lightweight, type-erased reference to a leaf entry,
 *                    created from an iterator via get_cursor().
 *   - op_context_t : bundles {Cache&, Transaction&} for passing through the tree.
 */

#pragma once

#include <boost/container/static_vector.hpp>
#include <sys/mman.h>
#include <memory>
#include <string.h>

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/root_block.h"
#include "crimson/os/seastore/linked_tree_node.h"

namespace crimson::os::seastore {

// 区分映射本身的变更和事务内地址同步，决定是否让既有游标感知修改。
enum modification_t {
  // 用户修改需要通知叶节点更新修改计数。
  USER_MODIFY,  // logical update (affects node state)
  // 同一份数据换物理地址时保留游标所依据的逻辑版本。
  TRANS_SYNC    // synchronization-only update (should NOT count
                // as modification and should avoid on_modify(),
                // for example, BtreeLBAManager::update_paddr_sync
                // does not change the logical mapping, only the
                // physical location (paddr) of the same data, so
                // TRANS_SYNC is used.
};

/**
 * Forward declarations - specialized per tree type (LBA or Backref) in
 * their respective .cc files.  These extract the tree-specific root pointer,
 * root node, and per-transaction stats from the global root_t / Transaction.
 */

// 由树类型选择全局根块中对应的根地址和深度字段。
template <typename T>
phy_tree_root_t& get_phy_tree_root(root_t& r);

// 布尔值表示能否沿已有链接取根，命中后仍需等待事务可见的节点。
using get_phy_tree_root_node_ret =
  std::pair<bool, get_child_iertr::future<CachedExtentRef>>;

// 同步入口只沿现有根链接取得当前事务的视图。
template <typename T>
CachedExtentRef get_phy_tree_root_node_sync(
  const RootBlockRef &root_block,
  op_context_t c);

// 异步入口允许等待根节点就绪，缺少链接时由查找方按地址读取。
template <typename T>
const get_phy_tree_root_node_ret get_phy_tree_root_node(
  const RootBlockRef &root_block,
  op_context_t c);

/**
 * Returns this tree type's stats accumulator within the transaction (e.g.
 * Transaction::lba_tree_stats or backref_tree_stats).
 */
// 按树类型分开累计本事务的深度、节点增减和操作次数。
template <typename T>
Transaction::tree_stats_t& get_tree_stats(Transaction &t);

/**
 * =============================================================================
 * FixedKVBtree<...> - the B+tree implementation.
 *
 * Template parameters:
 *   node_key_t       - key type (laddr_t or paddr_t)
 *   node_val_t       - leaf value type (lba_map_val_t or backref_map_val_t)
 *   internal_node_t  - CachedExtent subclass for internal nodes
 *   leaf_node_t      - CachedExtent subclass for leaf nodes
 *   cursor_t         - type-erased leaf position handle (LBACursor / BackrefCursor)
 *   node_size        - on-disk extent size (4096)
 * =============================================================================
 */
// 逻辑地址树和反向映射树共用路径维护算法，各自提供键值、节点、游标类型和节点字节数。
template <
  typename node_key_t,
  typename node_val_t,
  typename internal_node_t,
  typename leaf_node_t,
  typename cursor_t,
  size_t node_size>
class FixedKVBtree {
  // 路径用定长容器存放内部层，叶层单独保存。
  static constexpr size_t MAX_DEPTH = 8;
  // 用完整实例类型选择根字段和事务统计的特化。
  using self_type = FixedKVBtree<
    node_key_t,
    node_val_t,
    internal_node_t,
    leaf_node_t,
    cursor_t,
    node_size>;
public:
  // 内部节点引用使下降过程中访问过的父节点仍可用于回溯。
  using InternalNodeRef = TCachedExtentRef<internal_node_t>;
  // 叶引用保持键值槽位所在的缓存对象存活。
  using LeafNodeRef = TCachedExtentRef<leaf_node_t>;

  // 迭代器保存定位路径，允许从已知叶逐层补齐祖先。
  class iterator;
  // 查找和跨叶移动通过可中断的异步结果交还路径。
  using iterator_fut = base_iertr::future<iterator>;
  /**
   * True when leaf nodes can have child extents (LBA tree leaves point to
   * data extents; backref leaves do not).
   */
  // 只有具备父节点能力的叶才维护映射对应的子对象链接。
  static constexpr bool leaf_has_children =
    std::is_base_of_v<ParentNode<leaf_node_t, node_key_t>, leaf_node_t>;

  /**
   * Callback invoked during tree traversal to visit every node/leaf encountered.
   */
  // 扫描回调接收物理地址、范围起点、字节数、层深、类型和当时的路径。
  using mapped_space_visitor_t = std::function<
    void(paddr_t, node_key_t, extent_len_t, depth_t, extent_types_t, iterator&)>;

  // =========================================================================

  /**
   * iterator - a root-to-leaf path through the tree.
   *
   * Holds a node_position_t<leaf_node_t> for the leaf level and a stack of
   * node_position_t<internal_node_t> for depths 2..N (depth 1 is the leaf).
   *
   * An iterator can be "full" (all levels populated) or "partial" (only the
   * leaf is known; internal entries are lazily filled via ensure_internal()
   * when needed - e.g. for prev(), handle_boundary(), or split/merge).
   *
   * "at_boundary()" means the leaf position is past the end of the current
   * leaf node.  This happens naturally during forward iteration (next());
   * handle_boundary() advances to the next leaf via the internal stack.
   */
  // 路径副本共享节点引用，各自保存槽号，移动时可以单独推进副本。
  class iterator {
  public:
#ifndef NDEBUG
    iterator(const iterator &rhs) noexcept :
      internal(rhs.internal), leaf(rhs.leaf), state(rhs.state) {}
    iterator(iterator &&rhs) noexcept :
      internal(std::move(rhs.internal)), leaf(std::move(rhs.leaf)),
      state(rhs.state) {}
#else
    iterator(const iterator &rhs) noexcept :
      internal(rhs.internal), leaf(rhs.leaf) {}
    iterator(iterator &&rhs) noexcept :
      internal(std::move(rhs.internal)), leaf(std::move(rhs.leaf)) {}
#endif

    // 复制赋值保留两条路径，移动赋值接管源路径的节点引用。
    iterator &operator=(const iterator &) = default;
    iterator &operator=(iterator &&) = default;

#ifndef NDEBUG
    enum class state_t {
      PARTIAL,
      FULL
    };

    bool is_partial() const {
      return state == state_t::PARTIAL;
    }

    bool is_full() const {
      return state == state_t::FULL;
    }
#endif

    /**
     * Advance to the next entry.  Increments leaf.pos; if that moves past
     * the end of the current leaf, handle_boundary() walks up the internal
     * stack to find the next leaf (or reaches tree-end).
     */
    // 返回后继路径，跨叶读取期间调用方需保持可选访问器有效。
    iterator_fut next(
      op_context_t c,
      mapped_space_visitor_t *visitor=nullptr) const
    {
#ifndef NDEBUG
      assert_valid();
#endif
      // 尾后位置没有后继，不能再递增。
      assert(!is_end());

      // 在副本上推进，异步读取失败也不会改写调用者的槽号。
      auto ret = *this;
      ret.leaf.pos++;
      // 当前叶耗尽时才需要回到祖先寻找右侧子树。
      if (ret.at_boundary()) {
        // 让副本存活到跨叶查找完成，失败时跳过成功回调。
        return seastar::do_with(
          ret,
          [c, visitor](auto &ret) mutable {
            // 补齐下一条路径后再移出副本，最右叶则保留尾后位置。
            return ret.handle_boundary(
              c, visitor
            ).si_then([&ret] {
              return std::move(ret);
            });
          });
      } else {
        // 叶内还有键，直接交还已就绪的结果。
        return iterator_fut(
          interruptible::ready_future_marker{},
          ret);
      }

    }

    // return true if reached the next mapping and false otherwise
    // 同步版本原地推进，返回假既可能到末尾，也可能无法同步取得下一节点。
    bool next_sync(op_context_t c) {
#ifndef NDEBUG
      assert_valid();
#endif
      // 同步跨叶不能等待补齐缺失的父链。
      assert(is_full());
      assert(!is_end());
      leaf.pos++;
      // 只有槽号越过本叶最后一项才检查右邻。
      if (at_boundary()) {
        return handle_boundary_sync(c);
      } else {
        return true;
      }
    }

    /**
     * Move to the previous entry.  If already at position 0 in the current
     * leaf, walks up the internal stack (ensure_internal_bottom_up) to find
     * an ancestor with room to move left, then descends to the rightmost
     * entry of the preceding subtree.
     */
    // 返回前驱路径，允许从非空树的尾后位置退到最后一项。
    iterator_fut prev(op_context_t c) const
    {
#ifndef NDEBUG
      assert_valid();
#endif
      // 全树首项没有前驱。
      assert(!is_begin());

      auto ret = *this;

      // Fast path: still within the same leaf node.
      // 本叶左侧还有槽时，无需查父节点。
      if (ret.leaf.pos > 0) {
        ret.leaf.pos--;
        return iterator_fut(
          interruptible::ready_future_marker{},
          ret);
      }

      // Slow path: need to move to the previous leaf.
      // Walk up from depth 2 until we find a level where pos > 0 (has a
      // left sibling), decrement there, then descend to the last entry at
      // each level below.
      // 从叶的父层开始找左邻，保存两类取末项的函数直到下降结束。
      return seastar::do_with(
        (depth_t)2,
        std::move(ret),
        [](const internal_node_t &internal) { return --internal.end(); },
        [](const leaf_node_t &leaf) { return --leaf.end(); },
        [c] (auto &depth_with_space, auto &ret, auto &li, auto &ll) {
        // 对部分路径按需取父节点，遇到第一个能左移的槽就停止。
        return ret.ensure_internal_bottom_up(
          c,
          depth_with_space,
          [&ret](auto depth_with_space) {
          return ret.get_internal(depth_with_space).pos > 0;
        }).si_then([&ret, c, &li, &ll](auto depth_with_space) {
          // 排除了全树起点，路径上必有一层能左移。
          assert(depth_with_space <= ret.get_depth()); // must not be begin()
          // Clear intermediate levels that will be re-populated by the descent.
          // 切换子树前丢弃分叉点以下的旧路径。
          for (depth_t depth = 2; depth < depth_with_space; ++depth) {
            ret.get_internal(depth).reset();
          }
          ret.leaf.reset();
          // 选中左邻子树，再逐层取最右一项。
          ret.get_internal(depth_with_space).pos--;
          // Descend using "last entry" lambdas (li, ll) at each level.
          // note, cannot result in at_boundary() by construction
          // 下降到叶后才能返回有效前驱，反向遍历不传扫描回调。
          return lookup_depth_range(
            c, ret, depth_with_space - 1, 0, li, ll, nullptr
          ).si_then([&ret] {
            assert(!ret.at_boundary());
            return std::move(ret);
          });
        });
      });
    }

#ifndef NDEBUG
    void assert_valid() const {
      assert(leaf.node);
      assert(leaf.pos <= leaf.node->get_size());

      bool hit_partial_null = false;
      for (auto &i: internal) {
        if (i.node) {
          assert(!hit_partial_null);
          assert(i.pos < i.node->get_size());
        } else {
          assert(is_partial());
          // the rest internal nodes must be null.
          hit_partial_null = true;
        }
      }
    }
#endif

    // 深度从叶的第一层算起，尚未填充的祖先也占一层。
    depth_t get_depth() const {
      return internal.size() + 1;
    }

    // 深度为二的层保存叶的父节点，在内部路径中下标为零。
    auto &get_internal(depth_t depth) {
      assert(depth > 1);
      assert((depth - 2) < internal.size());
      return internal[depth - 2];
    }

    // 只读访问同样按层深换算下标，槽位可能尚未补齐。
    const auto &get_internal(depth_t depth) const {
      assert(depth > 1);
      assert((depth - 2) < internal.size());
      return internal[depth - 2];
    }

    /**
     * Lazily populate a specific internal level of a partial iterator.
     * A partial iterator knows its leaf but may not have references to
     * all ancestor nodes.  This method navigates from a known child up
     * to its parent (via get_parent_node()), fills in the internal entry
     * at 'depth', and sets the correct position within that parent.
     */
    // 补父链沿用取子节点的错误类型，成功时直接填充路径。
    using ensure_internal_iertr = get_child_iertr;
    using ensure_internal_ret = ensure_internal_iertr::template future<>;
    // 从紧邻的下一层反查父节点，调用前须先填好子层。
    ensure_internal_ret ensure_internal(op_context_t c, depth_t depth) {
      LOG_PREFIX(iterator::ensure_internal);
      assert(depth > 1);
      assert((depth - 2) < internal.size());
      auto &i = internal[depth - 2];

      // Read and write must not be concurrent in the same transaction,
      // otherwise the nodes tracked here can become outdated unexpectedly.
      // 已有引用可直接复用，非弱事务还要求该节点对当前事务可见。
      if (i.node.get()) {
        assert(i.node->is_valid());
        assert(c.trans.is_weak() ||
          i.node->is_viewable_by_trans(c.trans).first);
        return ensure_internal_iertr::now();
      }

      // 取父节点期间保留子引用，成功后把子范围一起交给定位步骤。
      auto get_parent = [c](auto &node) {
        return node->get_parent_node(c.trans, c.cache
        ).si_then([node](auto parent) {
          auto child_meta = node->get_node_meta();
          return std::make_pair(child_meta, std::move(parent));
        });
      };

      // 第二层从叶回溯，更高层从下标小一位的内部节点回溯。
      auto fut = (depth == 2)
          ? get_parent(leaf.node)
          : get_parent(internal[depth-3].node);

      // 父节点取回后核对范围包含关系和事务视图，再写入路径。
      return fut.si_then([FNAME, c, depth, this, &i](auto p) {
        auto [child_meta, parent] = std::move(p);
        assert(parent->is_valid());
        assert(parent->get_node_meta().is_parent_of(child_meta));
        assert(parent->is_viewable_by_trans(c.trans).first);
        std::ignore = c;
        std::ignore = this;
        // 分隔键是子范围下界，取首个更大键的前一槽才能覆盖起点。
        auto iter = parent->upper_bound(child_meta.begin);
        assert(iter != parent->begin());
        --iter;
        // 同时保存父引用和指向该子节点的槽号，供后续横移使用。
        i.node = parent;
        i.pos = iter->get_offset();
        SUBDEBUG(seastore_fixedkv_tree,
                 "found parent for partial iter: {}, pos: {}, depth {}",
                 (void*)parent.get(), i.pos, depth);
#ifndef NDEBUG
        if (depth - 1 == internal.size()) {
          state = state_t::FULL;
        }
#endif
      });
    }

    /**
     * Return the key at the current leaf position.
     */
    // 尾后位置没有键，实际键从叶内槽位读取。
    node_key_t get_key() const {
      assert(!is_end());
      return leaf.node->iter_idx(leaf.pos).get_key();
    }

    /**
     * Return the value at the current leaf position.  For the LBA tree,
     * relative physical addresses stored in the leaf are resolved against
     * the leaf's own paddr (they may be stored as offsets within the same
     * segment to save space).
     */
    // 取出值的副本供上层使用，地址换算不改动叶内编码。
    node_val_t get_val() const {
      assert(!is_end());
      auto ret = leaf.node->iter_idx(leaf.pos).get_val();
      // 仅逻辑地址树的值包含需要区分地址类型的映射。
      if constexpr (
        std::is_same_v<crimson::os::seastore::lba::lba_map_val_t,
                       node_val_t>) {
        // 物理地址以叶地址为基准解析相对量，间接逻辑地址保持原值。
        if (ret.pladdr.is_paddr()) {
          ret.pladdr = ret.pladdr.get_paddr().maybe_relative_to(
            leaf.node->get_paddr());
        }
      }
      return ret;
    }

    // 完成跨叶调整后，叶尾才代表整棵树的尾后位置。
    bool is_end() const {
      // external methods may only resolve at a boundary if at end
      return at_boundary();
    }

    // 首槽还必须位于覆盖最小键的叶，其他叶的首槽仍有前驱。
    bool is_begin() const {
      return leaf.pos == 0 &&
          leaf.node->get_node_meta().begin ==
          min_max_t<node_key_t>::min;
    }

    // handle_boundary() must be called before get_cursor
    // 游标记录叶引用、修改计数和槽位，供后续判断定位是否仍可复用。
    boost::intrusive_ptr<cursor_t> get_cursor(op_context_t ctx) const {
      return new cursor_t(
        ctx,
	leaf.node,
        leaf.node->modifications,
        typename leaf_node_t::iterator(leaf.node.get(), leaf.pos));
    }

    // 交出叶的强引用，让调用者可在路径销毁后继续持有节点。
    typename leaf_node_t::Ref get_leaf_node() {
      return leaf.node;
    }

    // 返回叶内从零开始的槽号，尾后时等于项数。
    uint16_t get_leaf_pos() {
      return leaf.pos;
    }
  private:
    // 构造路径必须指定树深，内部层预留的槽数比树深少一。
    iterator() = delete;
#ifndef NDEBUG
    iterator(depth_t depth, state_t state) noexcept
        : internal(depth - 1), state(state) {}
#else
    iterator(depth_t depth) noexcept
        : internal(depth - 1) {}
#endif

    // 允许外层树在下降和结构变更时重建私有路径。
    friend class FixedKVBtree;
    // 最大十六位无符号数标记尚未定位的槽，区别于有效的首槽零。
    static constexpr uint16_t INVALID = std::numeric_limits<uint16_t>::max();
    /**
     * A (node-ref, position-within-node) pair.  One of these exists for
     * each level in the iterator's path: one leaf entry + up to MAX_DEPTH-1
     * internal entries.
     */
    // 把节点与其中的槽号成对保存，跨子树时一起失效。
    template <typename NodeType>
    struct node_position_t {
      // 空引用表示此层尚未装入或已从路径移除。
      typename NodeType::Ref node;
      // 槽号按项计数，不是节点内字节偏移。
      uint16_t pos = INVALID;

      // 默认构造留下空位置，供部分路径延迟补齐。
      node_position_t() = default;
      // 已知节点和槽号时可直接建立这一层的位置。
      node_position_t(
        typename NodeType::Ref node,
        uint16_t pos)
        : node(node), pos(pos) {}

      // 恢复空引用和无效槽号，避免沿旧分支继续下降。
      void reset() {
	*this = node_position_t{};
      }

      // 只为真实条目生成节点迭代器，未定位和尾后位置均不可解引用。
      auto get_iter() {
	assert(pos != INVALID);
	assert(pos < node->get_size());
	return node->iter_idx(pos);
      }
    };

    /**
     * Stack of internal node positions, indexed by (depth - 2).  Depth 1 is
     * the leaf; depth 2 is the lowest internal node, etc.  For a partial
     * iterator, entries may be null (node == nullptr) for levels not yet
     * resolved.
     */
    // 内部路径从叶父层排到根，容量固定，实际长度随根升降调整。
    boost::container::static_vector<
      node_position_t<internal_node_t>, MAX_DEPTH> internal;
    // 叶层单独保存，允许槽号恰好等于叶项数。
    node_position_t<leaf_node_t> leaf;
#ifndef NDEBUG
    state_t state;
#endif

    // 这里只判断当前叶是否耗尽，尚未检查右侧是否还有叶。
    bool at_boundary() const {
      assert(leaf.pos <= leaf.node->get_size());
      return leaf.pos == leaf.node->get_size();
    }

    /**
     * Walk up from 'start_from' toward the root, calling ensure_internal()
     * at each level, until stop_f(depth) returns true.  Returns the depth
     * at which stop_f was satisfied.  Used by prev() and handle_boundary()
     * to find the nearest ancestor that has room to move laterally.
     */
    // 向上搜索返回停止层深，超过树深一层表示未找到。
    using ensure_internal_bottom_up_ret =
      ensure_internal_iertr::template future<depth_t>;
    // 逐层补齐路径并执行停止条件，条件本身也可返回异步结果。
    template <typename Func>
    ensure_internal_bottom_up_ret ensure_internal_bottom_up(
      op_context_t c,
      depth_t start_from,
      Func &&stop_f)
    {
      // 让可变层号和判定函数跨多轮异步调用存活。
      return seastar::do_with(
        start_from,
        std::move(stop_f),
        [c, this](auto &start_from, auto &stop_f) {
        // 每轮先检查是否已越过根，避免访问路径之外的槽。
        return trans_intr::repeat([this, c, &stop_f, &start_from] {
          if (start_from > get_depth()) {
            return ensure_internal_iertr::template make_ready_future<
              seastar::stop_iteration>(seastar::stop_iteration::yes);
          }
          // 父层准备好后才允许判定函数读取该层。
          return ensure_internal(c, start_from
          ).si_then([&stop_f, &start_from] {
            return seastar::futurize_invoke(stop_f, start_from);
          }).si_then([&start_from](bool stop) {
            // 满足条件时保留当前层号，否则继续向根移动。
            if (stop) {
              return seastar::stop_iteration::yes;
            } else {
              start_from++;
              return seastar::stop_iteration::no;
            }
          });
        }).si_then([&start_from] {
          // 将命中层或越根哨兵交给跨叶、分裂或合并逻辑。
          return start_from;
        });
      });
    }

    // return true if reached the next mapping and false otherwise
    // 仅靠完整路径和同步可用的子链接切换到下一叶。
    bool handle_boundary_sync(op_context_t c) {
      assert(at_boundary());
      assert(is_full());
      depth_t depth = 2;
      // find the first level (from the leaf's parent up) with a right sibling
      // 从叶父层向上找第一个存在右邻槽的祖先。
      for (; depth <= get_depth(); depth++) {
        auto &internal = get_internal(depth);
        auto it = internal.node->iter_idx(internal.pos + 1);
        if (it != internal.node->end()) {
          break;
        }
      }
      // 所有祖先都在末槽，当前叶就是最右叶。
      if (depth > get_depth()) {
        return false; // no next leaf (end)
      }
      // step to the right sibling at that level, then descend leftmost to the leaf
      // 先推进分叉层，再沿右邻子树最左路径下降。
      get_internal(depth).pos++;
      while (depth > 2) {
        auto &internal = get_internal(depth);
        auto it = get_internal(depth).node->iter_idx(internal.pos);
        // 按选中槽的键取得事务可见的内部子节点。
        auto child = get_internal(depth).node->template get_child_sync<
          internal_node_t>(c.trans, c.cache, internal.pos, it.get_key());
        // 同步取不到子节点就停止，已推进的祖先槽不会回滚。
        if (!is_valid_child_ptr(child.get())) {
          return false;
        }
        depth--;
        // 新子树的后续各层均从首槽开始。
        get_internal(depth).node = child;
        get_internal(depth).pos = 0;
      }
      assert(depth == 2);
      // position `leaf` at the next leaf
      // 第二层直接指向叶，用父槽号取叶，键参数来自父节点首项。
      auto &parent = get_internal(depth);
      auto it = parent.node->begin();
      auto child = parent.node->template get_child_sync<
        leaf_node_t>(c.trans, c.cache, parent.pos, it.get_key());
      // 叶链接不可用时也返回假，调用方不能据此断定到达全树末尾。
      if (!is_valid_child_ptr(child.get())) {
        return false;
      }
      // 取得有效叶后才把位置切换到首项。
      leaf.node = child;
      leaf.pos = 0;
      return true;
    }

    /**
     * Called when leaf.pos has advanced past the end of the current leaf
     * (at_boundary() == true).  Walks up the internal stack to find the
     * first ancestor whose position can be incremented (i.e. has a right
     * sibling), then descends back down to the leftmost entry of the next
     * subtree, populating internal and leaf positions along the way.
     * If no ancestor has a right sibling, the iterator becomes end().
     */
    // 跨叶时沿用树查找的错误通道，成功结果直接写回路径。
    using handle_boundary_ertr = base_iertr;
    using handle_boundary_ret = handle_boundary_ertr::future<>;
    // 异步寻找下一叶，允许从仅含叶的部分路径开始。
    handle_boundary_ret handle_boundary(
      op_context_t c,
      mapped_space_visitor_t *visitor)
    {
      assert(at_boundary());
      return seastar::do_with(
        (depth_t)2,
        [c, this, visitor](auto &depth_with_space) {
        // 自下而上补祖先，直到当前槽右边仍有条目。
        return ensure_internal_bottom_up(
          c,
          depth_with_space,
          [this](auto depth_with_space) {
          return this->get_internal(depth_with_space).pos + 1 <
              this->get_internal(depth_with_space).node->get_size();
        }).si_then([c, this, visitor](auto depth_with_space) {
          // 找到分叉层后，内部层和叶层都选新子树的首项。
          if (depth_with_space <= get_depth()) {
            return seastar::do_with(
              [](const internal_node_t &internal) { return internal.begin(); },
              [](const leaf_node_t &leaf) { return leaf.begin(); },
              [this, c, depth_with_space, visitor](auto &li, auto &ll) {
                // 清掉分叉层以下的旧引用，保留其上仍然共用的路径。
                for (depth_t depth = 2; depth < depth_with_space; ++depth) {
                  get_internal(depth).reset();
                }
                leaf.reset();
                // 只在分叉层右移一次，随后按新路径逐层读到叶。
                get_internal(depth_with_space).pos++;
                // note, cannot result in at_boundary() by construction
                // 把访问器传给新进入的层，避免重复报告共用祖先。
                return lookup_depth_range(
                  c, *this, depth_with_space - 1, 0, li, ll, visitor
                );
              });
          } else {
            // end
            // 越过根仍无右邻时保留当前叶尾，正常结束遍历。
            return lookup_depth_range_iertr::now();
          }
        });
      });
    }

    /**
     * Pre-insertion check: scan upward from the leaf to find the first
     * level that is not at max capacity.  Returns the depth from which
     * splitting must begin (0 = no split needed, get_depth() = need a
     * new root).  Used by handle_split() to know how far up the split
     * cascade must go.
     */
    // 分裂预检返回最高待拆层，补路径失败沿取节点通道传播。
    using check_split_iertr = ensure_internal_iertr;
    using check_split_ret = check_split_iertr::template future<depth_t>;
    // 从叶向上计算连续满节点的范围，供自顶向下拆分。
    check_split_ret check_split(op_context_t c) {
      // 叶还有空槽时返回零，即使父层已满也不用拆分。
      if (!leaf.node->at_max_capacity()) {
	return check_split_iertr::template make_ready_future<depth_t>(0);
      }
      return seastar::do_with(
        (depth_t)1,
        [c, this](auto &split_from) {
        // 从第二层找首个能容纳新增分隔键的祖先。
        return ensure_internal_bottom_up(
          c,
          split_from + 1,
          [this](auto depth) {
          return !this->get_internal(depth).node->at_max_capacity();
        }).si_then([this](auto depth) {
          assert(depth > 1);
          // 可容纳分隔键的层自身无需拆分，下一层才是起点。
          auto split_from = depth - 1;
          // 满节点一直延伸到根时，由调用方先增设新根。
          if (split_from >= get_depth()) {
            return get_depth();
          } else {
            return split_from;
          }
        });
      });
    }
  };

  /**
   * Construct a tree handle rooted at the given RootBlock.  The RootBlock
   * stores the physical address and depth of this tree's root node.
   */
  // 持有当前根块的引用，树对象本身不复制节点内容。
  FixedKVBtree(RootBlockRef &root_block) : root_block(root_block) {}

  /**
   * Access the tree-specific root descriptor (paddr + depth) from the
   * global root_t stored in the RootBlock.
   */
  // 返回本树根描述的引用，供写入新地址和深度。
  auto& get_root() {
    return get_phy_tree_root<self_type>(root_block->get_root());
  }

  // 只读查找也从当前持有的根块取得相同的树描述。
  auto& get_root() const {
    return get_phy_tree_root<self_type>(root_block->get_root());
  }

  /**
   * Link a new root node into the RootBlock's parent-tracking system.
   */
  // 将新根节点与根块建立内存链接，根描述中的地址另行更新。
  template <typename T>
  void set_root_node(const TCachedExtentRef<T> &root_node) {
    static_assert(std::is_base_of_v<typename internal_node_t::base_t, T>);
    TreeRootLinker<RootBlock, T>::link_root(root_block, root_node.get());
  }

  /**
   * Retrieve the root node extent (may trigger async I/O if not cached).
   */
  // 通过树类型选择对应的缓存根链接并请求事务视图。
  auto get_root_node(op_context_t c) const {
    return get_phy_tree_root_node<self_type>(root_block, c);
  }

  /**
   * Synchronous variant - asserts the root node is already in cache.
   */
  // 同步查找要求根节点已经可直接访问。
  auto get_root_node_sync(op_context_t c) const {
    return get_phy_tree_root_node_sync<self_type>(root_block, c);
  }

  /**
   * mkfs
   * Create the initial (empty) tree during mkfs.  Allocates a single empty
   * leaf node as the root, links it to the RootBlock, and returns the
   * tree's root descriptor.
   */
  // 初始化通过异步结果交还根描述，供管理器写入根块。
  using mkfs_iertr = base_iertr;
  using mkfs_ret = mkfs_iertr::future<phy_tree_root_t>;
  // 在可修改的根块上建立只有一个空叶的树。
  static mkfs_ret mkfs(RootBlockRef &root_block, op_context_t c) {
    assert(root_block->is_mutation_pending());
    LeafNodeRef root_leaf;
    // 分配成功前保持根叶为空，暂时缺少资源时等待后台推进。
    while (!root_leaf) {
      try {
        // 按节点字节数在本事务分配热元数据，使用初始代次。
        root_leaf = c.cache.template alloc_new_non_data_extent<leaf_node_t>(
          c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
      // 暂不可分配时落入下方等待路径，空间耗尽则按异常前提终止。
      } catch (crimson::ct_error::eagain&) {
      } catch (crimson::ct_error::enospc&) {
        ceph_abort("shouldn't have no space");
      }
      if (!root_leaf) {
        // 唤醒后台工作后可中断地等待，醒来再尝试分配。
        c.cache.get_epm().maybe_wake_background();
        co_await trans_intr::make_interruptible(
          c.cache.get_epm().wait_background());
      }
    }
    // 空根虽无键值，仍负责整个键域且深度为一。
    root_leaf->set_size(0);
    fixed_kv_node_meta_t<node_key_t> meta{min_max_t<node_key_t>::min, min_max_t<node_key_t>::max, 1};
    // 同步设置节点元数据和缓存中的范围。
    root_leaf->set_meta(meta);
    root_leaf->range = meta;
    // 在本事务记录树深和新增节点数，尚未提交日志。
    get_tree_stats<self_type>(c.trans).depth = 1u;
    get_tree_stats<self_type>(c.trans).extents_num_delta++;
    // 建立内存链接后把根物理地址和层数交回调用方。
    TreeRootLinker<RootBlock, leaf_node_t>::link_root(root_block, root_leaf.get());
    co_return phy_tree_root_t{root_leaf->get_paddr(), 1u};
  }

  /**
   * Build a partial iterator from an existing cursor.  The cursor already
   * holds a leaf node reference and position; the internal levels are left
   * unpopulated (they'll be lazily filled by ensure_internal() if needed).
   */
  // 复用游标保存的叶、键和槽号，暂不遍历根到叶的路径。
  iterator make_partial_iter(
    op_context_t c,
    cursor_t &cursor)
  {
    return make_partial_iter(
      c,
      cursor.parent->template cast<leaf_node_t>(),
      cursor.get_key(),
      cursor.get_pos());
  }

  // 在指定叶内取首个不小于目标键的位置来构造游标。
  boost::intrusive_ptr<cursor_t> get_cursor(
    op_context_t c,
    TCachedExtentRef<leaf_node_t> leaf,
    node_key_t key)
  {
    auto it = leaf->lower_bound(key);
    // 要求找到实际条目，此重载没有检查键相等。
    assert(it != leaf->end());
    return new cursor_t(
      c, leaf, leaf->modifications,
      typename leaf_node_t::iterator(leaf.get(), it.get_offset()));
  }

  // 已知槽号时直接读值，并用键核实槽位未偏移。
  boost::intrusive_ptr<cursor_t> get_cursor(
    op_context_t c,
    TCachedExtentRef<leaf_node_t> leaf,
    node_key_t key,
    uint16_t pos)
  {
    // 尾后没有可缓存的值，必须指向叶内条目。
    assert(leaf->get_size() != pos);
    auto it = leaf->iter_idx(pos);
    assert(it.get_key() == key);
    return new cursor_t(c, leaf, leaf->modifications, key, it.get_val(), pos);
  }

  /**
   * Synchronous lower_bound - requires all nodes along the path to already
   * be in cache.  Used on hot paths where blocking is unacceptable (e.g.
   * transaction commit).  Walks from root to leaf using get_child_sync().
   */
  // 同步查找依赖整条路径可立即取得，返回的是目标叶内的下界。
  iterator lower_bound_sync(
    op_context_t c,
    node_key_t addr)
  {
    LOG_PREFIX(FixedKVBtree::lower_bound_sync);
    auto depth = get_root().get_depth();
#ifndef NDEBUG
    iterator iter{depth, iterator::state_t::FULL};
#else
    iterator iter{depth};
#endif
    // 按根深决定将缓存根解释为叶还是内部节点。
    auto root_node = get_root_node_sync(c);
    if (depth == 1) {
      iter.leaf.node = root_node->template cast<leaf_node_t>();
      auto &root_entry = iter.leaf;
      // 单层树直接记录叶内下界，空树得到尾后位置。
      auto riter = root_entry.node->lower_bound(addr);
      SUBDEBUGT(
        seastore_fixedkv_tree,
        "leaf addr {}, got ret offset {}, size {}, end {}",
        c.trans,
        addr,
        riter.get_offset(),
        root_entry.node->get_size(),
        riter == root_entry.node->end());
      root_entry.pos = riter->get_offset();
      return iter;
    }
    // 多层树先保存根引用，再按分隔键逐层下降。
    iter.get_internal(depth).node =
      root_node->template cast<internal_node_t>();
    assert(depth > 1);
    // 每层记录覆盖目标键的子槽，为后续同步移动保留路径。
    while (depth > 1) {
      auto &entry = iter.get_internal(depth);
      // 首个严格更大的分隔键之前一项才包含目标地址。
      auto riter = entry.node->upper_bound(addr);
      assert(riter != entry.node->begin());
      --riter;
      entry.pos = riter.get_offset();
      depth--;
      // 尚未到叶层时必须同步取得有效内部节点，缺失会触发断言。
      if (depth > 1) {
        auto child = entry.node->template get_child_sync<internal_node_t>(
          c.trans, c.cache, entry.pos, riter.get_key());
        ceph_assert(is_valid_child_ptr(child.get()));
        iter.get_internal(depth).node = child;
      } else {
        // 最后一跳按叶类型取子节点并保存其引用。
        auto child = entry.node->template get_child_sync<leaf_node_t>(
          c.trans, c.cache, entry.pos, riter.get_key());
        ceph_assert(is_valid_child_ptr(child.get()));
        iter.leaf.node = child;
      }
    }
    // 记录叶内下界，若恰在叶尾这里不会自动跨叶。
    auto it = iter.leaf.node->lower_bound(addr);
    iter.leaf.pos = it->get_offset();
    SUBDEBUGT(
      seastore_fixedkv_tree,
      "leaf addr {}, got ret offset {}, size {}, end {}",
      c.trans,
      addr,
      it.get_offset(),
      iter.leaf.node->get_size(),
      it == iter.leaf.node->end());
    return iter;
  }

  /**
   * lower_bound (async) - the primary tree lookup.
   *
   * Returns the first iterator whose key >= addr.  Internally, this calls
   * lookup() which: (1) resolves the root node, (2) at each internal level
   * calls upper_bound(addr) and backs up one to find the child that could
   * contain addr, (3) at the leaf calls lower_bound(addr) to land on the
   * exact position.
   *
   * min_depth > 1 is used by update_internal_mapping() to stop the descent
   * early and land on an internal node rather than a leaf.
   *
   * The optional visitor callback is invoked at each node visited during
   * the descent (used for space accounting / scanning).
   *
   * @param c [in] context
   * @param addr [in] ddr
   * @return least iterator >= key
   */
  // 异步查找首个不小于目标的键，也允许只定位到指定内部层。
  iterator_fut lower_bound(
    op_context_t c,
    node_key_t addr,
    mapped_space_visitor_t *visitor=nullptr,
    depth_t min_depth = 1) const
  {
    LOG_PREFIX(FixedKVBtree::lower_bound);
    // 将内部层选路和叶内定位分别交给通用下降流程。
    return lookup(
      c,
      [addr](const internal_node_t &internal) {
        assert(internal.get_size() > 0);
        // 分隔键等于目标时应走该槽，所以先找严格上界再回退。
        auto iter = internal.upper_bound(addr);
        assert(iter != internal.begin());
        --iter;
        return iter;
      },
      [FNAME, c, addr](const leaf_node_t &leaf) {
        // 叶中存放实际键值，直接取下界以保留相等项。
        auto ret = leaf.lower_bound(addr);
        SUBTRACET(
          seastore_fixedkv_tree,
          "leaf addr {}, got ret offset {}, size {}, end {}",
          c.trans,
          addr,
          ret.get_offset(),
          leaf.get_size(),
          ret == leaf.end());
        return ret;
      },
      min_depth,
      visitor
    // 下降成功后移交路径，提前停在内部层时不要求叶已填充。
    ).si_then([FNAME, c, min_depth](auto &&ret) {
      SUBTRACET(
        seastore_fixedkv_tree,
        "ret.leaf.pos {}",
        c.trans,
        ret.leaf.pos);
      std::ignore = min_depth;
#ifndef NDEBUG
      if (min_depth == 1) {
        ret.assert_valid();
      }
#endif
      return std::move(ret);
    });
  }


  /**
   * upper_bound
   *
   * Implemented as lower_bound + skip-if-exact-match.
   *
   * @param c [in] context
   * @param addr [in] ddr
   * @return least iterator > key
   */
  // 查找严格大于目标的第一项。
  iterator_fut upper_bound(
    op_context_t c,
    node_key_t addr
  ) const {
    // 先查下界，只有精确命中才要再向前走一步。
    return lower_bound(
      c, addr
    ).si_then([c, addr](auto iter) {
      // 避免解引用尾后位置，相等时由异步推进负责跨叶。
      if (!iter.is_end() && iter.get_key() == addr) {
	return iter.next(c);
      } else {
	// 已越过目标或到达末尾时直接复用原路径。
	return iterator_fut(
	  interruptible::ready_future_marker{},
	  iter);
      }
    });
  }

  /**
   * upper_bound_right - find the entry whose range *contains* addr.
   *
   * Returns the least iterator i such that i.key + i.val.len > addr.
   * This is the key lookup for range-based queries: given an address that
   * may fall in the middle of a mapping, find the mapping that contains it.
   *
   * Algorithm: lower_bound(addr), then check whether the *previous* entry's
   * range (key..key+len) spans addr.  If so, return that previous entry.
   * Used by BtreeLBAManager::get_cursors() to find the first mapping that
   * overlaps a query range.
   *
   * @param c [in] context
   * @param addr [in] addr
   * @return least iterator i s.t. i.get_key() + i.get_val().len > key
   */
  // 按映射右端查找，兼顾起点小于目标但仍覆盖目标的区间。
  iterator_fut upper_bound_right(
    op_context_t c,
    node_key_t addr) const
  {
    // 先按起点定位，再检查紧邻的前一个区间。
    return lower_bound(
      c, addr
    ).si_then([c, addr](auto iter) {
      // 已在全树开头时没有更早的区间可检查。
      if (iter.is_begin()) {
	return iterator_fut(
	  interruptible::ready_future_marker{},
	  iter);
      } else {
	// 前驱可能位于上一叶，保留下界供未覆盖时返回。
	return iter.prev(
	  c
	).si_then([iter, addr](auto prev) {
	  // 区间右端不包含在内，恰好等于目标时仍取原下界。
	  if ((prev.get_key() + prev.get_val().len) > addr) {
	    return iterator_fut(
	      interruptible::ready_future_marker{},
	      prev);
	  } else {
	    return iterator_fut(
	      interruptible::ready_future_marker{},
	      iter);
	  }
	});
      }
    });
  }

  // 用键域最小值定位首项，空树时同时也是尾后位置。
  iterator_fut begin(op_context_t c) const {
    return lower_bound(c, min_max_t<node_key_t>::min);
  }
  // 取最大键的严格上界以构造全树尾后路径。
  iterator_fut end(op_context_t c) const {
    return upper_bound(c, min_max_t<node_key_t>::max);
  }

  /**
   * =========================================================================
   * Unit-test-only validation helpers.
   *
   * check_node(): for every entry in 'node', verifies that the child pointer
   * tracking (parent->child and child->parent) is consistent - the child
   * extent references its parent correctly, and the parent's children[]
   * array points back.  Handles stable, pending, and mutation_pending states.
   *
   * check_child_trackers(): full-tree validation - iterates every node via
   * lower_bound + iterate_repeat and calls check_node() at each level.
   * =========================================================================
   */
#ifdef UNIT_TESTS_BUILT
  template <typename child_node_t, typename node_t, bool lhc = leaf_has_children,
           typename std::enable_if<lhc, int>::type = 0>
  void check_node(
    op_context_t c,
    TCachedExtentRef<node_t> node)
  {
    for (auto i : *node) {
      CachedExtentRef child_node;
      Transaction::get_extent_ret ret;

      if constexpr (std::is_base_of_v<typename internal_node_t::base_t, child_node_t>) {
        assert(i->get_val() != P_ADDR_ZERO);
        ret = c.trans.get_extent(
          i->get_val().maybe_relative_to(node->get_paddr()),
          &child_node);
      } else {
        if (i->get_val().pladdr.is_laddr()) {
          assert(!node->children[i->get_offset()] ||
                  is_reserved_ptr(node->children[i->get_offset()]));
          continue;
        }
        ret = c.trans.get_extent(
          i->get_val().pladdr.get_paddr().maybe_relative_to(node->get_paddr()),
          &child_node);
        if (i->get_val().pladdr.get_paddr() == P_ADDR_ZERO) {
          assert(ret == Transaction::get_extent_ret::ABSENT);
        }
      }
      if (ret == Transaction::get_extent_ret::PRESENT) {
        if (child_node->is_stable_ready()) {
          assert(child_node->is_valid());
          auto cnode = child_node->template cast<child_node_t>();
          assert(cnode->has_parent_tracker());
          if (node->is_pending()) {
            auto &n = node->get_stable_for_key(i->get_key());
            assert(cnode->peek_parent_node().get() == &n);
            [[maybe_unused]] auto pos = n.lower_bound(i->get_key()).get_offset();
            assert(pos < n.get_size());
            assert(n.children[pos] == cnode.get());
          } else {
            assert(cnode->peek_parent_node().get() == node.get());
            assert(node->children[i->get_offset()] == cnode.get());
          }
        } else if (child_node->is_pending()) {
          if (child_node->is_mutation_pending()) {
            [[maybe_unused]] auto &prior =
              (child_node_t &)*child_node->get_prior_instance();
            assert(prior.is_valid());
            assert(prior.is_parent_valid());
            if (node->is_pending()) {
              auto &n = node->get_stable_for_key(i->get_key());
              assert(prior.peek_parent_node().get() == &n);
              [[maybe_unused]] auto pos = n.lower_bound(i->get_key()).get_offset();
              assert(pos < n.get_size());
              assert(n.children[pos] == &prior);
            } else {
              assert(prior.peek_parent_node().get() == node.get());
              assert(node->children[i->get_offset()] == &prior);
            }
          } else {
            auto cnode = child_node->template cast<child_node_t>();
            auto pos = node->find(i->get_key()).get_offset();
            [[maybe_unused]] auto child = node->children[pos];
            assert(child);
            assert(child == cnode.get());
            assert(cnode->is_parent_valid());
          }
        } else {
          ceph_assert(!child_node->is_valid());
          ceph_abort_msg("impossible");
        }
      } else if (ret == Transaction::get_extent_ret::ABSENT) {
        BaseChildNode<std::remove_reference_t<decltype(*node)>,
                      node_key_t>* child = nullptr;
        if (node->is_pending()) {
          auto &n = node->get_stable_for_key(i->get_key());
          auto pos = n.lower_bound(i->get_key()).get_offset();
          assert(pos < n.get_size());
          child = n.children[pos];
        } else {
          child = node->children[i->get_offset()];
        }

        if (!is_valid_child_ptr(child)) {
          if constexpr (
            std::is_base_of_v<typename internal_node_t::base_t, child_node_t>)
          {
            assert(!c.cache.test_query_cache(i->get_val()));
          } else {
            assert(i->get_val().pladdr.is_paddr()
              ? (bool)!c.cache.test_query_cache(
                  i->get_val().pladdr.get_paddr())
              : true);
          }
          if (is_reserved_ptr(child)) {
            if constexpr(
              !std::is_base_of_v<typename internal_node_t::base_t,
                                 child_node_t>) {
              assert(i->get_val().pladdr.is_paddr());
              assert(i->get_val().pladdr.get_paddr() == P_ADDR_ZERO);
            } else {
              ceph_abort();
            }
          }
        } else {
          [[maybe_unused]] auto c = static_cast<child_node_t*>(child);
          assert(c->has_parent_tracker());
          assert(c->peek_parent_node().get() == node.get()
            || (node->is_pending() && c->is_stable()
                && c->peek_parent_node().get() == &node->get_stable_for_key(
                  i->get_key())));
        }
      } else {
        ceph_abort_msg("impossible");
      }
    }
  }

  using check_child_trackers_ret = base_iertr::future<>;
  template <bool lhc = leaf_has_children,
            typename std::enable_if<lhc, int>::type = 0>
  check_child_trackers_ret check_child_trackers(
    op_context_t c) {
    mapped_space_visitor_t checker = [c, this](
      paddr_t,
      node_key_t,
      extent_len_t,
      depth_t depth,
      extent_types_t,
      iterator& iter) {
      if (depth == 1) {
        return seastar::now();
      }
      assert(iter.is_full());
      if (depth > 1) {
        auto &node = iter.get_internal(depth).node;
        assert(node->is_valid());
        if (depth > 2 ) {
          check_node<internal_node_t>(c, node);
        } else {
          check_node<leaf_node_t>(c, node);
        }
      } else {
        assert(depth == 1);
        auto &node = iter.leaf.node;
        assert(node->is_valid());
        check_node<typename leaf_node_t::child_t>(c, node);
      }
      return seastar::now();
    };

    return seastar::do_with(
      std::move(checker),
      [this, c](auto &checker) {
      return iterate_repeat(
        c,
        lower_bound(
          c,
          min_max_t<node_key_t>::min,
          &checker),
        [](auto &pos) {
          if (pos.is_end()) {
            return base_iertr::make_ready_future<
              seastar::stop_iteration>(
                seastar::stop_iteration::yes);
          }
          return base_iertr::make_ready_future<
            seastar::stop_iteration>(
              seastar::stop_iteration::no);
        },
        &checker);
    });
  }
#endif

  /**
   * Generic forward iteration helper.  Calls f(iter) repeatedly; if 'f'
   * returns stop_iteration::no, advances iter via next() and repeats.
   * Continues until 'f' returns stop_iteration::yes (typically when iter
   * reaches end()).  Used by check_child_trackers and callers that need
   * to scan a range of entries.
   */
  // 单轮异步结果控制是否继续，外层只向调用方报告遍历完成或失败。
  using iterate_repeat_ret_inner = base_iertr::future<
    seastar::stop_iteration>;
  // 从给定查找结果开始串行访问，是否在尾后停止由回调判断。
  template <typename F>
  static base_iertr::future<> iterate_repeat(
    op_context_t c,
    iterator_fut &&iter_fut,
    F &&f,
    mapped_space_visitor_t *visitor=nullptr) {
    // 起点查找成功才进入循环，转移回调所有权以跨越等待。
    return std::move(
      iter_fut
    ).si_then([c, visitor, f=std::forward<F>(f)](auto iter) {
      // 保持当前位置和回调存活，访问器指针仍由外部管理。
      return seastar::do_with(
	iter,
	std::move(f),
	[c, visitor](auto &pos, auto &f) {
	  // 每轮等待本项处理结束，事务中断或异步错误会阻止继续推进。
	  return trans_intr::repeat(
	    [c, visitor, &f, &pos] {
	      // 先交给回调判断当前位置，空树也会传入尾后位置。
	      return f(
		pos
	      ).si_then([c, visitor, &pos](auto done) {
		// 请求结束就直接停止，避免为已满足的范围读取下一叶。
		if (done == seastar::stop_iteration::yes) {
		  return iterate_repeat_ret_inner(
		    interruptible::ready_future_marker{},
		    seastar::stop_iteration::yes);
		} else {
		  // 要求继续时必须尚有当前项，尾后不能再推进。
		  ceph_assert(!pos.is_end());
		  // 跨叶时沿用扫描访问器，下一位置就绪后才覆盖原路径。
		  return pos.next(
		    c, visitor
		  ).si_then([&pos](auto next) {
		    pos = next;
		    return iterate_repeat_ret_inner(
		      interruptible::ready_future_marker{},
		      seastar::stop_iteration::no);
		  });
		}
	      });
	    });
	});
    });
  }

  /**
   * insert
   *
   * Inserts val at laddr with iter as a hint.  If element at laddr already
   * exists returns iterator to that element unchanged and returns false.
   *
   * Implementation steps:
   *   1. find_insertion() adjusts iter to the correct insertion point.
   *   2. If the key already exists, return (iter, false) without modifying.
   *   3. handle_split() splits any full nodes along the path (CoW).
   *   4. duplicate_for_write() the leaf if not already mutable.
   *   5. Insert the entry at the correct position within the leaf.
   *   6. If the leaf tracks child pointers (LBA tree), insert the child ptr.
   *
   * Returns (iterator-to-entry, true) on success, or (iterator-to-existing, false)
   * if the key was already present.
   *
   * IMPORTANT: invalidates all outstanding iterators for this tree within
   * the transaction, because splits may reallocate nodes.
   *
   * @param c [in] op context
   * @param iter [in] hint, insertion constant if immediately prior to iter
   * @param laddr [in] addr at which to insert
   * @param val [in] val to insert
   * @return pair<iter, bool> where iter points to element at addr, bool true
   *         iff element at laddr did not exist.
   */
  // 插入返回定位结果和是否新增的标志，重复键通过正常结果报告。
  using insert_iertr = base_iertr;
  using insert_ret = insert_iertr::future<std::pair<iterator, bool>>;
  // 从调用者提供的下界路径插入，必要时先调整归属叶并拆分满节点。
  insert_ret insert(
    op_context_t c,
    iterator iter,
    node_key_t laddr,
    node_val_t val,
    BaseChildNode<leaf_node_t, node_key_t> *child
  ) {
    LOG_PREFIX(FixedKVBtree::insert);
    SUBTRACET(
      seastore_fixedkv_tree,
      "inserting laddr {} at iter {}",
      c.trans,
      laddr,
      iter.is_end() ? min_max_t<node_key_t>::max : iter.get_key());
    // 逻辑映射不能把全局根块作为被映射的数据类型。
    if constexpr (std::is_same_v<node_key_t, laddr_t>) {
      // avoid unexpect default extent type for lba btree
      assert(val.type != extent_types_t::ROOT);
    }
    // 保存可改写的路径，让定位和拆分使用同一组槽位。
    return seastar::do_with(
      iter,
      [this, c, laddr, val, child](auto &ret) {
        // 下界可能已经跨到下一叶，先找实际负责新键的叶。
        return find_insertion(
          c, laddr, ret
        ).si_then([this, c, laddr, val, &ret, child] {
          // 叶尾不能取键，已有同键时返回原条目和假，不覆盖旧值。
          if (!ret.at_boundary() && ret.get_key() == laddr) {
            return insert_ret(
              interruptible::ready_future_marker{},
              std::make_pair(ret, false));
          } else {
            // 仅新增路径计入插入次数，随后为新条目腾出槽位。
            ++(get_tree_stats<self_type>(c.trans).num_inserts);
            // 拆分完成后路径可能指向新叶，必须按更新后的路径写入。
            return handle_split(
              c, ret
            ).si_then([c, laddr, val, &ret, child] {
              // 稳定叶需先取得事务可写副本，刚拆出的可写叶可直接使用。
              if (!ret.leaf.node->is_mutable()) {
                CachedExtentRef mut = c.cache.duplicate_for_write(
                  c.trans, ret.leaf.node
                );
                ret.leaf.node = mut->cast<leaf_node_t>();
              }
              // 用最终叶和槽号重新构造位置，检查排序和半开范围约束。
              auto iter = typename leaf_node_t::const_iterator(
                  ret.leaf.node.get(), ret.leaf.pos);
              assert(iter == ret.leaf.node->lower_bound(laddr));
              assert(iter == ret.leaf.node->end() || iter->get_key() > laddr);
              assert(laddr >= ret.leaf.node->get_meta().begin &&
                     laddr < ret.leaf.node->get_meta().end);
              // 将键值写入事务中的叶，节点负责记录相应变更。
              ret.leaf.node->insert(iter, laddr, val);
              // 维护子链接的叶还要按插入前的项数挪动指针数组。
              if constexpr (std::is_base_of_v<
                  ParentNode<leaf_node_t, node_key_t>, leaf_node_t>) {
                ret.leaf.node->insert_child_ptr(
                  ret.leaf.pos, child, ret.leaf.node->get_size() - 1);
              }
              (void)child;
              // 返回新条目所在路径和真，提交仍由外层事务负责。
              return insert_ret(
                interruptible::ready_future_marker{},
                std::make_pair(ret, true));
            });
          }
        });
      });
  }

  /**
   * copy
   *
   * Copy is pretty similar as Insert, the difference is that it's
   * inserting the val copied from src_iter into the position
   * corresponding to laddr.
   *
   * The reason we are introducing this method is that, since rewrite
   * transactions are not invalidating other ones, we can't allow
   * the val retrieved from one iterator be passed across the boundary
   * of continuations, we must pass the iterator to be copied instead.
   */
  // 复制映射沿用插入的返回约定，保留目标位置和新增标志。
  using copy_iertr = base_iertr;
  using copy_ret = copy_iertr::future<std::pair<iterator, bool>>;
  // 以新逻辑键写入源条目的值，子链接由调用者指定。
  copy_ret copy(
    op_context_t c,
    iterator iter,
    laddr_t laddr,
    iterator src_iter,
    BaseChildNode<leaf_node_t, node_key_t> *child)
  {
    LOG_PREFIX(FixedKVBtree::insert);
    SUBTRACET(
      seastore_fixedkv_tree,
      "copying laddr {} at iter {}",
      c.trans,
      laddr,
      iter.is_end() ? min_max_t<node_key_t>::max : iter.get_key());
    // 源映射也必须排除全局根块类型。
    if constexpr (std::is_same_v<node_key_t, laddr_t>) {
      // avoid unexpect default extent type for lba btree
      assert(src_iter.get_val().type != extent_types_t::ROOT);
    }
    // 同时保留源路径和目标路径，目标拆分后仍需读取源值。
    return seastar::do_with(
      iter,
      src_iter,
      [this, c, laddr, child](auto &ret, auto &src_iter) {
        // 按目标键修正插入位置，源路径不参与选路。
        return find_insertion(
          c, laddr, ret
        ).si_then([this, c, laddr, &ret, child, &src_iter] {
          // 目标键已存在就返回假，既不复制也不分裂。
          if (!ret.at_boundary() && ret.get_key() == laddr) {
            return insert_ret(
              interruptible::ready_future_marker{},
              std::make_pair(ret, false));
          } else {
            // 对新目标计一次插入，再沿目标路径拆分满节点。
            ++(get_tree_stats<self_type>(c.trans).num_inserts);
            return handle_split(
              c, ret
            ).si_then([c, laddr, &ret, child, &src_iter] {
              // 拆分后若目标仍是不可写叶，向缓存申请事务副本。
              if (!ret.leaf.node->is_mutable()) {
                CachedExtentRef mut = c.cache.duplicate_for_write(
                  c.trans, ret.leaf.node
                );
                ret.leaf.node = mut->cast<leaf_node_t>();
              }
              // 重新定位目标槽，核验其下界和所属叶范围。
              auto iter = typename leaf_node_t::const_iterator(
                  ret.leaf.node.get(), ret.leaf.pos);
              assert(iter == ret.leaf.node->lower_bound(laddr));
              assert(iter == ret.leaf.node->end() || iter->get_key() > laddr);
              assert(laddr >= ret.leaf.node->get_meta().begin &&
                     laddr < ret.leaf.node->get_meta().end);
              // 从源路径取解析后的值，让目标叶按自身位置编码地址。
              ret.leaf.node->insert(iter, laddr, src_iter.get_val());
              // 仅带子链接的叶需要为目标槽插入调用方提供的指针。
              if constexpr (std::is_base_of_v<
                  ParentNode<leaf_node_t, node_key_t>, leaf_node_t>) {
                ret.leaf.node->insert_child_ptr(
                  ret.leaf.pos, child, ret.leaf.node->get_size() - 1);
              }
              (void)child;
              // 返回目标路径以便调用者继续处理新映射。
              return insert_ret(
                interruptible::ready_future_marker{},
                std::make_pair(ret, true));
            });
          }
        });
      });
  }

  /**
   * Convenience overload: perform a lower_bound lookup first, then insert.
   */
  // 未提供路径时先查下界，再复用带定位提示的插入流程。
  insert_ret insert(
    op_context_t c,
    node_key_t laddr,
    node_val_t val,
    BaseChildNode<leaf_node_t, node_key_t> *child) {
    // 查找失败直接向上传播，成功后才进入重复键检查。
    return lower_bound(
      c, laddr
    ).si_then([child, this, c, laddr, val](auto iter) {
      return this->insert(c, iter, laddr, val, child);
    });
  }

  /**
   * update
   *
   * CoWs the leaf node if needed (duplicate_for_write), then overwrites the
   * value at iter's position.  Does NOT change the key.  For the LBA tree
   * this is used to update the physical address or refcount of a mapping
   * without changing the logical address.
   *
   * Invalidates all outstanding iterators for this tree on this transaction.
   *
   * @param c [in] op context
   * @param iter [in] iterator to element to update, must not be end
   * @param val [in] val with which to update
   * @return iterator to newly updated element
   */
  // 保持键和槽位不变，返回指向事务可写叶的路径。
  iterator update(
    op_context_t c,
    iterator iter,
    node_val_t val,
    BaseChildNode<leaf_node_t, node_key_t> *child,
    modification_t mod = modification_t::USER_MODIFY)
  {
    LOG_PREFIX(FixedKVBtree::update);
    SUBTRACET(
      seastore_fixedkv_tree,
      "update element at {}",
      c.trans,
      iter.is_end() ? min_max_t<node_key_t>::max : iter.get_key());
    // 仅同步事务地址时不能替换子链接，调用者必须传空指针。
    if (mod == modification_t::TRANS_SYNC) {
      assert(child == nullptr);
    }
    // 不可写叶先经缓存复制，避免改动其他事务仍在读取的版本。
    if (!iter.leaf.node->is_mutable()) {
      CachedExtentRef mut = c.cache.duplicate_for_write(
        c.trans, iter.leaf.node
      );
      iter.leaf.node = mut->cast<leaf_node_t>();
    }
    // 两种更新都计入事务操作次数，叶的逻辑修改计数另由修改类型控制。
    ++(get_tree_stats<self_type>(c.trans).num_updates);
    // 将修改类型传到叶，地址同步仍写值但跳过逻辑修改通知。
    iter.leaf.node->update(
      iter.leaf.node->iter_idx(iter.leaf.pos),
      val,
      mod);
    // 只有维护子对象的叶才有指针数组。
    if constexpr (std::is_base_of_v<
        ParentNode<leaf_node_t, node_key_t>, leaf_node_t>) {
      // 空指针表示保留原链接，提供新对象时才改对应槽。
      if (child) {
        iter.leaf.node->update_child_ptr(iter.leaf.pos, child);
      }
    }
    // 交回可能已经切换到可写副本的路径。
    return iter;
  }

  /**
   * replace
   *
   * Replace the entry pointed by iter with the key and val. key
   * must be within the range iter.get_key()~iter.get_length()
   *
   * If the new key still belongs to the same leaf node, a simple in-place
   * replace is done.  If the new key falls beyond the current leaf's key
   * range (rare edge case during extent splits/remaps), the entry is
   * inserted into the next leaf and the original is removed.
   *
   * @param c [in] op context
   * @param iter [in] iterator to element to update, must not be end
   * @param key [in] key with which to replace
   * @param val [in] val with which to replace
   * @return iterator to newly replaced element
   */
  // 换键可能跨叶并触发结构调整，异步结果定位到替换后的条目。
  using replace_iertr = base_iertr;
  using replace_ret = replace_iertr::future<iterator>;
  // 由调用者在实际写入位置确定后计算新值。
  using get_val_func_t = std::function<node_val_t ()>;
  // 新键须落在原映射区间内，使其排序位置仍在原条目与后继之间。
  replace_ret replace(
    op_context_t c,
    iterator iter,
    node_key_t key,
    get_val_func_t func,
    BaseChildNode<leaf_node_t, node_key_t> *child)
  {
    LOG_PREFIX(FixedKVBtree::replace);
    SUBTRACET(
      seastore_fixedkv_tree,
      "replace element at {} with {}",
      c.trans,
      iter.is_end() ? min_max_t<node_key_t>::max : iter.get_key(),
      key);
    // 在新键不早于旧键的前提下，只需检查是否越过当前叶的右界。
    if (likely(iter.leaf.node->get_meta().end > key)) {
      // the replacing key is also within the range of the current
      // leaf node, so do the replacing directly
      // 同叶换键先取得可写版本，无需为新条目腾出空间。
      if (!iter.leaf.node->is_mutable()) {
        CachedExtentRef mut = c.cache.duplicate_for_write(
          c.trans, iter.leaf.node
        );
        iter.leaf.node = mut->cast<leaf_node_t>();
      }
      // 同槽替换计作更新，在写入时求出新值。
      ++(get_tree_stats<self_type>(c.trans).num_updates);
      iter.leaf.node->replace(
        iter.leaf.node->iter_idx(iter.leaf.pos),
        key,
        func());
      // 带子链接的叶仅在调用者提供新指针时同步替换。
      if constexpr (std::is_base_of_v<
          ParentNode<leaf_node_t, node_key_t>, leaf_node_t>) {
        if (child) {
          iter.leaf.node->update_child_ptr(iter.leaf.pos, child);
        }
      }
      // 项数未变，原槽仍指向替换后的映射。
      co_return iter;
    }
    // the replacing key fall beyond the end of the current leaf
    // node, insert it into the next leaf node and remove the
    // original key
    // 越过叶界时先找后继，新键应插在这个更大键之前。
    auto niter = co_await iter.next(c);
    assert(!niter.is_end());
    assert(niter.get_key() > key);
    // 在目标叶留出空间，拆分可能改变后继所在的节点。
    co_await handle_split(c, niter);
    // 目标叶尚不可写时切换到事务副本。
    if (!niter.leaf.node->is_mutable()) {
      CachedExtentRef mut = c.cache.duplicate_for_write(
        c.trans, niter.leaf.node
      );
      niter.leaf.node = mut->cast<leaf_node_t>();
    }
    // 用拆分后的槽位插入，先确认目标叶覆盖新键。
    auto it = typename leaf_node_t::const_iterator(
        niter.leaf.node.get(), niter.leaf.pos);
    assert(key >= niter.leaf.node->get_meta().begin &&
           key < niter.leaf.node->get_meta().end);
    // 先写新条目，使删除旧条目后返回的后继正是新键。
    niter.leaf.node->insert(it, key, func());
    // 子链接与新增条目同步插入，移动范围按旧项数计算。
    if constexpr (std::is_base_of_v<
        ParentNode<leaf_node_t, node_key_t>, leaf_node_t>) {
      niter.leaf.node->insert_child_ptr(
        niter.leaf.pos, child, niter.leaf.node->get_size() - 1);
    }
    (void)child;
    // TODO: the keys pointed by iter and niter are overlapped which
    // is against the invariant of the lba/backref tree, but since
    // remove directly removes the iter, it wouldn't cause any issue
    // for the time being.
    // 短暂重叠期间按原路径直接删除旧项，采用合并修正后的后继。
    niter = co_await remove(c, std::move(iter));
    assert(niter.get_key() == key);
    co_return niter;
  }

  /**
   * remove
   *
   * Steps:
   *   1. CoW the leaf (duplicate_for_write) if not already mutable.
   *   2. Remove the entry from the leaf.
   *   3. handle_merge() rebalances or merges underflowing nodes up the tree.
   *   4. If the iterator lands at a boundary after removal, handle_boundary()
   *      advances it to the next valid position (or end).
   *
   * Returns an iterator pointing to the entry that now occupies the removed
   * entry's position (or end if it was the last entry).
   *
   * Invalidates all outstanding iterators for this tree on this transaction.
   *
   * @param c [in] op context
   * @param iter [in] iterator to element to remove, must not be end
   */
  // 删除的异步结果指向后继，也可能是整棵树的尾后位置。
  using remove_iertr = base_iertr;
  using remove_ret = remove_iertr::future<iterator>;
  // 删除指定槽并修复节点占用率，调用方可从返回位置继续扫描。
  remove_ret remove(
    op_context_t c,
    iterator iter)
  {
    LOG_PREFIX(FixedKVBtree::remove);
    SUBTRACET(
      seastore_fixedkv_tree,
      "remove element at {}",
      c.trans,
      iter.is_end() ? min_max_t<node_key_t>::max : iter.get_key());
    // 尾后无项可删，合法删除先在本事务计数。
    assert(!iter.is_end());
    ++(get_tree_stats<self_type>(c.trans).num_erases);
    // 保持路径跨越可能异步读取兄弟节点的合并阶段。
    return seastar::do_with(
      iter,
      [this, c](auto &ret) {
        // 先隔离不可写叶，避免删除改变其他视图的槽位。
        if (!ret.leaf.node->is_mutable()) {
          CachedExtentRef mut = c.cache.duplicate_for_write(
            c.trans, ret.leaf.node
          );
          ret.leaf.node = mut->cast<leaf_node_t>();
        }
        // 按槽删除后，原槽可能指向左移过来的后继或叶尾。
        ret.leaf.node->remove(
          ret.leaf.node->iter_idx(ret.leaf.pos));

        // 先合并或重新分配，再用调整后的路径判断是否需要跨叶。
        return handle_merge(
          c, ret
        ).si_then([&ret, c] {
          // 到达本叶尾部时还不能断定全树耗尽。
          if (ret.is_end()) {
            // 同时位于全树起点和叶尾表示只剩空根叶。
            if (ret.is_begin()) {
              assert(ret.leaf.node->get_node_meta().is_root());
              return remove_iertr::make_ready_future<iterator>(std::move(ret));
            } else {
              // 非空树在叶尾继续找右邻，找不到时保留尾后位置。
              return ret.handle_boundary(c, nullptr
              ).si_then([&ret] {
                return std::move(ret);
              });
            }
          } else {
            // 当前槽已有后继，直接交还修复后的路径。
            return remove_iertr::make_ready_future<iterator>(std::move(ret));
          }
        });
      });
  }

  /**
   * init_cached_extent
   *
   * Checks whether e is live (reachable from fixed kv tree) and drops or initializes
   * accordingly.
   *
   * Called during cache warm-up or replay to determine if a cached extent
   * is still part of the tree (hasn't been replaced by a CoW copy).
   * Performs a lower_bound on the extent's begin key and checks whether the
   * node found at the appropriate depth is the same object as e.
   *
   * Returns true if live (still reachable from the root), false otherwise.
   */
  // 缓存初始化返回对象是否保留，查找错误与返回假分开传播。
  using init_cached_extent_iertr = base_iertr;
  using init_cached_extent_ret = init_cached_extent_iertr::future<bool>;
  // 按当前树路径核对已缓存的物理节点是否仍被引用。
  init_cached_extent_ret init_cached_extent(
    op_context_t c,
    CachedExtentRef e)
  {
    // 逻辑数据块的存活判断由上层映射管理器负责。
    assert(!e->is_logical());
    LOG_PREFIX(FixedKVTree::init_cached_extent);
    SUBTRACET(seastore_fixedkv_tree, "extent {}", c.trans, *e);
    // 内部节点携带层深和范围起点，可据此在当前树中找对应对象。
    if (e->get_type() == internal_node_t::TYPE) {
      auto eint = e->cast<internal_node_t>();
      // 用候选范围起点查路径，保留原引用直到异步比对完成。
      return lower_bound(
        c, eint->get_node_meta().begin
      ).si_then([e, c, eint](auto iter) {
        // Note, this check is valid even if iter.is_end()
        LOG_PREFIX(FixedKVTree::init_cached_extent);
        depth_t cand_depth = eint->get_node_meta().depth;
        // 树可能已降高，只有该层仍存在且对象身份相同才算命中。
        if (cand_depth <= iter.get_depth() &&
            &*iter.get_internal(cand_depth).node == &*eint) {
          SUBTRACET(
            seastore_fixedkv_tree,
            "extent {} is live",
            c.trans,
            *eint);
          return true;
        } else {
          SUBTRACET(
            seastore_fixedkv_tree,
            "extent {} is not live",
            c.trans,
            *eint);
          // 层已消失或节点已替换，旧缓存对象不再属于当前路径。
          return false;
        }
      });
    // 叶节点固定在第一层，无需按候选深度取内部槽。
    } else if (e->get_type() == leaf_node_t::TYPE) {
      auto eleaf = e->cast<leaf_node_t>();
      // 从叶范围起点重新查找，核对当前路径实际指向的叶。
      return lower_bound(
        c, eleaf->get_node_meta().begin
      ).si_then([c, e, eleaf](auto iter) {
        // Note, this check is valid even if iter.is_end()
        LOG_PREFIX(FixedKVTree::init_cached_extent);
        // 比较缓存对象本身，仅覆盖相同键域不足以证明仍是原叶。
        if (iter.leaf.node == &*eleaf) {
          SUBTRACET(
            seastore_fixedkv_tree,
            "extent {} is live",
            c.trans,
            *eleaf);
          return true;
        } else {
          SUBTRACET(
            seastore_fixedkv_tree,
            "extent {} is not live",
            c.trans,
            *eleaf);
          // 路径已指向另一叶，返回假让上层识别失效对象。
          return false;
        }
      });
    } else {
      SUBTRACET(
        seastore_fixedkv_tree,
        "found other extent {} type {}",
        c.trans,
        *e,
        e->get_type());
      // 其他类型不由这棵树筛除，直接放行。
      return init_cached_extent_ret(
        interruptible::ready_future_marker{},
        true);
    }
  }

  /**
   * get_leaf_if_live: get leaf node at laddr/addr if still live
   * Used by GC/cleaner to check if an on-disk leaf extent is still
   * reachable before deciding to rewrite it.
   */
  // 回收查叶返回仍在使用的缓存引用，空引用表示未命中。
  using get_leaf_if_live_iertr = base_iertr;
  using get_leaf_if_live_ret = get_leaf_if_live_iertr::future<CachedExtentRef>;
  // 用范围起点定位叶，再按物理地址识别待回收的旧副本。
  get_leaf_if_live_ret get_leaf_if_live(
    op_context_t c,
    paddr_t addr,
    node_key_t laddr,
    extent_len_t len)
  {
    LOG_PREFIX(FixedKVBtree::get_leaf_if_live);
    // 先读取本事务看到的映射路径，读取失败不会被当作节点已死。
    return lower_bound(
      c, laddr
    ).si_then([FNAME, c, addr, laddr, len](auto iter) {
      // 存活条件是叶地址相同，候选字节长度只用于跟踪输出。
      if (iter.leaf.node->get_paddr() == addr) {
        SUBTRACET(
          seastore_fixedkv_tree,
          "extent laddr {} addr {}~{} found: {}",
          c.trans,
          laddr,
          addr,
          len,
          *iter.leaf.node);
        // 交出强引用，供上层在回收事务中继续处理。
        return CachedExtentRef(iter.leaf.node);
      } else {
        SUBTRACET(
          seastore_fixedkv_tree,
          "extent laddr {} addr {}~{} is not live, does not match node {}",
          c.trans,
          laddr,
          addr,
          len,
          *iter.leaf.node);
        // 地址已变就返回空，避免搬迁同一键域的过期节点。
        return CachedExtentRef();
      }
    });
  }


  /**
   * get_internal_if_live: get internal node at laddr/addr if still live
   * Walks the iterator's internal stack to find a node at the matching paddr.
   */
  // 内部节点查活也用空引用表示路径上没有该地址。
  using get_internal_if_live_iertr = base_iertr;
  using get_internal_if_live_ret = get_internal_if_live_iertr::future<CachedExtentRef>;
  // 候选没有提供层深，需逐层比对起点所在路径上的内部节点。
  get_internal_if_live_ret get_internal_if_live(
    op_context_t c,
    paddr_t addr,
    node_key_t laddr,
    extent_len_t len)
  {
    LOG_PREFIX(FixedKVBtree::get_internal_if_live);
    // 按候选起点取得完整路径，长度不参与地址匹配。
    return lower_bound(
      c, laddr
    ).si_then([FNAME, c, addr, laddr, len](auto iter) {
      // 从叶的父层一直检查到根，单叶树不会进入循环。
      for (depth_t d = 2; d <= iter.get_depth(); ++d) {
        CachedExtent &node = *iter.get_internal(d).node;
        auto internal_node = node.cast<internal_node_t>();
        // 物理地址命中后还要求范围起点与候选一致。
        if (internal_node->get_paddr() == addr) {
          SUBTRACET(
            seastore_fixedkv_tree,
            "extent laddr {} addr {}~{} found: {}",
            c.trans,
            laddr,
            addr,
            len,
            *internal_node);
          assert(internal_node->get_node_meta().begin == laddr);
          return CachedExtentRef(internal_node);
        }
      }
      SUBTRACET(
        seastore_fixedkv_tree,
        "extent laddr {} addr {}~{} is not live, no matching internal node",
        c.trans,
        laddr,
        addr,
        len);
      // 整条路径均未命中，正常返回空引用。
      return CachedExtentRef();
    });
  }


  /**
   * rewrite_extent - GC/cleaner entry point for relocating a tree node.
   *
   * Rewrites a fresh copy of extent into transaction and updates internal
   * references.
   *
   * Process:
   * Allocates a fresh copy of the extent (at a new physical address with
   * the target rewrite generation), copies the content via rewrite(),
   * then calls update_internal_mapping() to patch the parent's pointer
   * from old_paddr -> new_paddr.  Finally retires the old extent.
   *
   * This is how the "wandering tree" handles segment cleaning: stale nodes
   * are rewritten to new segments without changing the logical tree structure.
   */
  // 重写的异步完成点是本事务内换址并登记旧节点退役。
  using rewrite_extent_iertr = base_iertr;
  using rewrite_extent_ret = rewrite_extent_iertr::future<>;
  // 为存活的映射树节点分配新位置并修正指向它的上层链接。
  rewrite_extent_ret rewrite_extent(
    op_context_t c,
    CachedExtentRef e) {
    LOG_PREFIX(FixedKVBtree::rewrite_extent);
    // 此处只接收逻辑地址树或反向映射树的物理节点。
    assert(is_lba_backref_node(e->get_type()));

    // 对实际节点类型实例化同一搬迁过程，保留原节点布局。
    auto do_rewrite = [&](auto &fixed_kv_extent) -> rewrite_extent_ret {
      // 继承原放置提示并使用目标重写代次，交给分配器选择位置。
      auto opt = Cache::alloc_option_t {
        fixed_kv_extent.get_user_hint(),
        // get target rewrite generation
        fixed_kv_extent.get_rewrite_generation()
      };
      TCachedExtentRef<std::remove_reference_t<
        decltype(fixed_kv_extent)>> n_fixed_kv_extent;
      // 尚未取得新节点时循环分配，旧节点此时仍在树中。
      while (!n_fixed_kv_extent) {
        try {
          // 在当前事务申请与原节点类型和字节长度相同的元数据区。
          n_fixed_kv_extent = c.cache.template alloc_new_non_data_extent<
            std::remove_reference_t<decltype(fixed_kv_extent)>
            >(
            c.trans,
            fixed_kv_extent.get_length(),
            opt);
        // 这里只捕获暂时不可分配的错误，其他异常继续向上传播。
        } catch (crimson::ct_error::eagain&) {}
        if (!n_fixed_kv_extent) {
          // 唤醒后台工作并可中断地等待，醒来后重新申请空间。
          c.cache.get_epm().maybe_wake_background();
          co_await trans_intr::make_interruptible(
            c.cache.get_epm().wait_background());
        }
      }
      // 从零偏移复制整个节点，传入假表示内容不再修改，可继承上次提交的校验值。
      n_fixed_kv_extent->rewrite(c.trans, fixed_kv_extent, 0, false);

      SUBTRACET(
        seastore_fixedkv_tree,
        "rewriting {} into {}",
        c.trans,
        fixed_kv_extent,
        *n_fixed_kv_extent);
      
      // 按原范围和深度更新父槽或根块，等待成功后才能退役旧节点。
      co_await update_internal_mapping(
        c,
        n_fixed_kv_extent->get_node_meta().depth,
        n_fixed_kv_extent->get_node_meta().begin,
        e->get_paddr(),
        n_fixed_kv_extent->get_paddr(),
        n_fixed_kv_extent);
      // 向缓存登记本事务退役的旧对象，物理空间的回收仍依赖后续提交。
      c.cache.retire_extent(c.trans, e);
    };

    // 内部节点按内部布局复制并重建其关联关系。
    if (e->get_type() == internal_node_t::TYPE) {
      auto lint = e->cast<internal_node_t>();
      co_await do_rewrite(*lint);
    } else {
      // 另一分支必须是本树的叶，按叶类型执行相同的换址步骤。
      assert(e->get_type() == leaf_node_t::TYPE);
      auto lleaf = e->cast<leaf_node_t>();
      co_await do_rewrite(*lleaf);
    }
  }

  /**
   * update_internal_mapping - patch a parent pointer after a child is rewritten.
   *
   * After rewrite_extent() creates a new copy of a node at a different
   * physical address, this method finds the parent that points to the old
   * address and updates it to point to the new address.
   *
   * Uses lower_bound() with min_depth = depth+1 to land on the parent node,
   * then validates that the parent's entry matches old_addr before patching.
   *
   * If the rewritten node is the root, updates the RootBlock directly.
   * Otherwise, CoWs the parent and updates the child pointer in place.
   */
  // 换址异步等待父路径就绪，成功时上层引用已在事务中更新。
  using update_internal_mapping_iertr = base_iertr;
  using update_internal_mapping_ret = update_internal_mapping_iertr::future<>;
  // 新对象只能是本树的内部节点或叶，类型决定根链接的具体实现。
  template <typename T>
  requires std::is_same_v<internal_node_t, T> || std::is_same_v<leaf_node_t, T>
  update_internal_mapping_ret update_internal_mapping(
    op_context_t c,
    depth_t depth,
    node_key_t laddr,
    paddr_t old_addr,
    paddr_t new_addr,
    TCachedExtentRef<T> nextent)
  {
    LOG_PREFIX(FixedKVBtree::update_internal_mapping);
    SUBTRACET(
      seastore_fixedkv_tree,
      "updating laddr {} at depth {} from {} to {}, nextent {}",
      c.trans,
      laddr,
      depth,
      old_addr,
      new_addr,
      *nextent);

    // 查到目标的父层即可，根节点没有父层时按树深识别根块分支。
    return lower_bound(
      c, laddr, nullptr, depth + 1
    ).si_then([=, this](auto iter) {
      assert(iter.get_depth() >= depth);
      // 被搬迁层与树深相同，指向它的地址存于全局根块。
      if (depth == iter.get_depth()) {
        SUBTRACET(seastore_fixedkv_tree, "update at root", c.trans);

        // 根必须覆盖最小键，违反此约束会触发断言而非查找重试。
        if (laddr != min_max_t<node_key_t>::min) {
          SUBERRORT(
            seastore_fixedkv_tree,
            "updating root laddr {} at depth {} from {} to {},"
            "laddr is not 0",
            c.trans,
            laddr,
            depth,
            old_addr,
            new_addr,
            get_root().get_location());
          ceph_assert(0 == "impossible");
        }

        // 必须仍指向预期旧地址，地址不符时终止以免覆盖另一根。
        if (get_root().get_location() != old_addr) {
          SUBERRORT(
            seastore_fixedkv_tree,
            "updating root laddr {} at depth {} from {} to {},"
            "root addr {} does not match",
            c.trans,
            laddr,
            depth,
            old_addr,
            new_addr,
            get_root().get_location());
          ceph_assert(0 == "impossible");
        }

        // 取得根块的事务可写版本，再修改其中本树的描述。
        root_block = c.cache.duplicate_for_write(
          c.trans, root_block)->template cast<RootBlock>();
        // 保持树深不变，同时更新根物理地址和内存链接。
        get_root().set_location(new_addr);
        set_root_node(nextent);
      } else {
        // 非根节点由上一层选中的父槽引用。
        auto &parent = iter.get_internal(depth + 1);
        assert(parent.node);
        assert(parent.pos < parent.node->get_size());
        auto piter = parent.node->iter_idx(parent.pos);

        // 仅覆盖目标键还不够，父槽分隔键必须恰为被搬迁范围的起点。
        if (piter->get_key() != laddr) {
          SUBERRORT(
            seastore_fixedkv_tree,
            "updating laddr {} at depth {} from {} to {},"
            "node {} pos {} val pivot addr {} does not match",
            c.trans,
            laddr,
            depth,
            old_addr,
            new_addr,
            *(parent.node),
            parent.pos,
            piter->get_key());
          ceph_assert(0 == "impossible");
        }


        // 核实父槽仍保存旧物理地址，失配按不变量破坏处理。
        if (piter->get_val() != old_addr) {
          SUBERRORT(
            seastore_fixedkv_tree,
            "updating laddr {} at depth {} from {} to {},"
            "node {} pos {} val addr {} does not match",
            c.trans,
            laddr,
            depth,
            old_addr,
            new_addr,
            *(parent.node),
            parent.pos,
            piter->get_val());
          ceph_assert(0 == "impossible");
        }

        // 在事务可写的父节点上换址，保留原路径用于定位槽位。
        CachedExtentRef mut = c.cache.duplicate_for_write(
          c.trans,
          parent.node
        );
        typename internal_node_t::Ref mparent = mut->cast<internal_node_t>();
        // 一并写入新地址和子链接，旧迭代器随后丢弃。
        mparent->update(piter, new_addr, nextent.get());

        /* Note, iter is now invalid as we didn't udpate either the parent
         * node reference to the new mutable instance nor did we update the
         * child pointer to the new node.  Not a problem as we'll now just
         * destruct it.
         */
      }
      // 两条分支都只完成当前事务内的引用切换。
      return seastar::now();
    });
  }


private:
  // 持有全局根块的当前视图，升降树高或重写根时可切换到可写副本。
  RootBlockRef root_block;  // handle to the global root; stores this tree's root paddr + depth

  /**
   * Build a partial iterator from a known leaf, key, and position.
   * Internal levels are left empty (state = PARTIAL if depth > 1).
   */
  // 用已知叶恢复路径，内部层按当前树深预留并在需要时补齐。
  iterator make_partial_iter(
    op_context_t c,
    TCachedExtentRef<leaf_node_t> leaf,
    node_key_t key,
    uint16_t pos)
  {
    // 调用方须提供仍有效且当前事务可见的叶版本。
    assert(leaf->is_valid());
    assert(leaf->is_viewable_by_trans(c.trans).first);

    // 单层树只凭叶就有完整路径，多层树仍缺祖先。
    auto depth = get_root().get_depth();
#ifndef NDEBUG
    auto ret = iterator(
      depth,
      depth == 1
        ? iterator::state_t::FULL
        : iterator::state_t::PARTIAL);
#else
    auto ret = iterator(depth);
#endif
    // 保存叶和槽号，不为创建迭代器重新读取父链。
    ret.leaf.node = leaf;
    ret.leaf.pos = pos;
    // 尾后位置没有键，其他位置必须与游标保存的键一致。
    if (!ret.is_end()) {
      ceph_assert(key == ret.get_key());
    }
    return ret;
  }

  // 复用迭代器的节点位置类型，供结构调整同时修改节点和槽号。
  template <typename T>
  using node_position_t = typename iterator::template node_position_t<T>;

  /**
   * get_internal_node - read or retrieve an internal node extent from cache.
   *
   * Calls cache.maybe_get_absent_extent() which either returns the node
   * from the transaction/cache (cache hit) or reads it from disk (cache
   * miss).  On first load, init_internal links the node into the parent
   * tracking system (either as a child of parent_pos, or as the tree root).
   *
   * After loading, validates the in-extent checksum against the committed
   * CRC and asserts that the node metadata (depth, begin, end) matches
   * expectations.
   */
  // 内部节点读取通过异步结果交还带类型的缓存引用。
  using get_internal_node_iertr = base_iertr;
  using get_internal_node_ret = get_internal_node_iertr::future<InternalNodeRef>;
  // 按物理地址读取内部节点，并核对父层推导出的键域和深度。
  static get_internal_node_ret get_internal_node(
    op_context_t c,
    depth_t depth,
    paddr_t offset,
    node_key_t begin,
    node_key_t end,
    typename std::optional<node_position_t<internal_node_t>> parent_pos)
  {
    LOG_PREFIX(FixedKVBtree::get_internal_node);
    SUBTRACET(
      seastore_fixedkv_tree,
      "reading internal at offset {}, depth {}, begin {}, end {}",
      c.trans,
      offset,
      depth,
      begin,
      end);
    // 第一层只存叶，不能按内部节点布局读取。
    assert(depth > 1);
    // 将父位置移入初始化回调，使异步读入后仍能找到应挂接的槽。
    auto init_internal = [c, depth, begin, end,
                          parent_pos=std::move(parent_pos)]
                          (internal_node_t &node) {
      using tree_root_linker_t = TreeRootLinker<RootBlock, internal_node_t>;
      // 初始化只接收尚未建立链接的稳定节点。
      assert(node.is_stable());
      assert(!node.is_linked());
      // 按父层提供的半开区间恢复缓存范围，稍后与节点内元数据比对。
      node.range = fixed_kv_node_meta_t<node_key_t>{begin, end, depth};
      // 有父槽时直接建立子链接，缺少父槽则必须是整树的根。
      if (parent_pos) {
        auto &parent = parent_pos->node;
        parent->link_child(&node, parent_pos->pos);
      } else {
        assert(node.range.is_root());
        // 当前事务已经取得根块，可直接查看其版本状态。
        auto root_block = c.cache.get_root_fast(c.trans);
        // 根块正被修改时，将读出的稳定节点挂到修改前的稳定根块。
        if (root_block->is_mutation_pending()) {
          auto &stable_root = (RootBlockRef&)*root_block->get_prior_instance();
          tree_root_linker_t::link_root(stable_root, &node);
        } else {
          assert(root_block->is_stable());
          // 未发生根块写时复制时，直接链接当前稳定根块。
          tree_root_linker_t::link_root(root_block, &node);
        }
      }
    };
    // 以节点字节数请求缓存，缺失时通过初始化回调补齐关联。
    return c.cache.template maybe_get_absent_extent<internal_node_t>(
      c.trans,
      offset,
      node_size,
      init_internal
    ).si_then([FNAME, c, offset, init_internal, depth, begin, end](
              typename internal_node_t::Ref ret) {
      // 节点内校验和与最近提交的校验值冲突时立即终止，不重试读盘。
      if (unlikely(ret->get_in_extent_checksum()
          != ret->get_last_committed_crc())) {
        SUBERRORT(
          seastore_fixedkv_tree,
          "internal fixedkv extent checksum inconsistent, "
          "recorded: {}, actually: {}",
          c.trans,
          ret->get_in_extent_checksum(),
          ret->get_last_committed_crc());
        ceph_abort();
      }
      SUBTRACET(
        seastore_fixedkv_tree,
        "read internal at offset {} {}",
        c.trans,
        offset,
        *ret);
      // This can only happen during init_cached_extent
      // or when backref extent being rewritten by gc space reclaiming
      // 缓存初始化或回收反向映射节点时，已缓存的稳定节点也可能尚未挂接。
      if (ret->is_stable() && !ret->is_linked()) {
        assert(ret->is_stable_dirty() || is_backref_node(ret->get_type()));
        // 复用读入回调恢复范围和父链接，避免二次加载。
        init_internal(*ret);
      }
      auto meta = ret->get_meta();
      // 非空节点的首尾分隔键都须落在声明的半开区间内。
      if (ret->get_size()) {
        ceph_assert(meta.begin <= ret->begin()->get_key());
        ceph_assert(meta.end > (ret->end() - 1)->get_key());
      }
      // 即使节点没有条目，层深和两端边界也必须与父层一致。
      ceph_assert(depth == meta.depth);
      ceph_assert(begin == meta.begin);
      ceph_assert(end == meta.end);
      // 所有检查通过才将内部节点交回下降流程。
      return get_internal_node_ret(
        interruptible::ready_future_marker{},
        ret);
    });
  }


  /**
   * Analogous to get_internal_node, but for leaf extents.  Same cache-or-disk
   * fetch, parent linking, checksum validation, and metadata assertion logic.
   */
  // 叶读取返回叶引用，缓存读取错误沿异步结果传回。
  using get_leaf_node_iertr = base_iertr;
  using get_leaf_node_ret = get_leaf_node_iertr::future<LeafNodeRef>;
  // 按给定物理地址和父层划出的范围恢复叶节点。
  static get_leaf_node_ret get_leaf_node(
    op_context_t c,
    paddr_t offset,
    node_key_t begin,
    node_key_t end,
    typename std::optional<node_position_t<internal_node_t>> parent_pos)
  {
    LOG_PREFIX(FixedKVBtree::get_leaf_node);
    SUBTRACET(
      seastore_fixedkv_tree,
      "reading leaf at offset {}, begin {}, end {}",
      c.trans,
      offset,
      begin,
      end);
    // 保存可选父槽供读入后链接，单叶树不提供父槽。
    auto init_leaf = [c, begin, end,
                      parent_pos=std::move(parent_pos)]
                      (leaf_node_t &node) {
      using tree_root_linker_t = TreeRootLinker<RootBlock, leaf_node_t>;
      // 只为稳定且尚未链接的叶初始化缓存范围。
      assert(node.is_stable());
      assert(!node.is_linked());
      // 叶的层深固定为一，范围边界取自上层分隔键。
      node.range = fixed_kv_node_meta_t<node_key_t>{begin, end, 1};
      // 普通叶挂到父槽，根叶则直接与全局根块关联。
      if (parent_pos) {
        auto &parent = parent_pos->node;
        parent->link_child(&node, parent_pos->pos);
      } else {
        assert(node.range.is_root());
        // 从事务取得已加载的根块，选择与稳定叶对应的版本。
        auto root_block = c.cache.get_root_fast(c.trans);
        // 根块有待提交修改时，应通过它的前一版本链接稳定叶。
        if (root_block->is_mutation_pending()) {
          auto &stable_root = (RootBlockRef&)*root_block->get_prior_instance();
          tree_root_linker_t::link_root(stable_root, &node);
        } else {
          assert(root_block->is_stable());
          // 当前根块本身稳定时无需回溯版本。
          tree_root_linker_t::link_root(root_block, &node);
        }
      }
    };
    // 按固定节点字节数取叶，缓存缺失时传入挂接回调。
    return c.cache.template maybe_get_absent_extent<leaf_node_t>(
      c.trans,
      offset,
      node_size,
      init_leaf
    ).si_then([FNAME, c, offset, init_leaf, begin, end]
      (typename leaf_node_t::Ref ret) {
      // 叶中记录的校验和不符会终止进程，不能当作映射缺失。
      if (unlikely(ret->get_in_extent_checksum()
          != ret->get_last_committed_crc())) {
        SUBERRORT(
          seastore_fixedkv_tree,
          "leaf fixedkv extent checksum inconsistent, recorded: {}, actually: {}",
          c.trans,
          ret->get_in_extent_checksum(),
          ret->get_last_committed_crc());
        ceph_abort();
      }
      SUBTRACET(
        seastore_fixedkv_tree,
        "read leaf at offset {} {}",
        c.trans,
        offset,
        *ret);
      // This can only happen during init_cached_extent
      // or when backref extent being rewritten by gc space reclaiming
      // 已在缓存但尚未挂接的稳定脏叶或反向映射叶仍需初始化。
      if (ret->is_stable() && !ret->is_linked()) {
        assert(ret->is_stable_dirty() || is_backref_node(ret->get_type()));
        // 为这类缓存命中补上与新读入叶相同的链接。
        init_leaf(*ret);
      }
      auto meta = ret->get_meta();
      // 空根叶没有首尾键，只有非空叶才检查键是否落在范围内。
      if (ret->get_size()) {
        ceph_assert(meta.begin <= ret->begin()->get_key());
        ceph_assert(meta.end > (ret->end() - 1)->get_key());
      }
      // 所有叶都须位于第一层并与预期范围完全一致。
      ceph_assert(1 == meta.depth);
      ceph_assert(begin == meta.begin);
      ceph_assert(end == meta.end);
      // 返回核验后的强引用，供迭代器保存。
      return get_leaf_node_ret(
        interruptible::ready_future_marker{},
        ret);
    });
  }

  /**
   * lookup_root - resolve the root node and populate the top of the iterator.
   *
   * First tries get_root_node() which checks if the root is already cached
   * in the transaction.  If not, falls back to get_internal_node() or
   * get_leaf_node() to fetch it from disk.  Sets the root's position in
   * the iterator and optionally invokes the visitor callback.
   */
  // 查根直接填入传入的路径，返回值只表示异步操作是否完成。
  using lookup_root_iertr = base_iertr;
  using lookup_root_ret = lookup_root_iertr::future<>;
  // 先尝试根块上的链接，缺失时用根描述中的地址装入节点。
  lookup_root_ret lookup_root(
    op_context_t c,
    iterator &iter,
    mapped_space_visitor_t *visitor) const {
    LOG_PREFIX(FixedKVBtree::lookup_root);
    SUBTRACET(seastore_fixedkv_tree,
      "looking up root on {}",
      c.trans,
      *root_block);

    // checking the lba root node must be atomic with creating
    // and linking the absent root node
    // 命中标志只决定是否已有取根途径，节点可用仍须等待异步结果。
    auto [found, fut] = get_root_node(c);

    // 内部根到达后占据最高层，具体子槽由后续查找策略选择。
    auto on_found_internal =
      [this, visitor, &iter](InternalNodeRef &root_node) {
      iter.get_internal(get_root().get_depth()).node = root_node;
      // 扫描时报告根占用的物理区间，此时根槽号还未定位。
      if (visitor) (*visitor)(
        root_node->get_paddr(),
        root_node->get_node_meta().begin,
        root_node->get_length(),
        get_root().get_depth(),
        internal_node_t::TYPE,
        iter);
      return lookup_root_iertr::now();
    };
    // 单叶树把根放入叶位置，不访问空的内部路径。
    auto on_found_leaf =
      [visitor, &iter, this](LeafNodeRef root_node) {
      iter.leaf.node = root_node;
      // 按叶类型报告根节点字节数，供扫描方统计空间。
      if (visitor) (*visitor)(
        root_node->get_paddr(),
        root_node->get_node_meta().begin,
        root_node->get_length(),
        get_root().get_depth(),
        leaf_node_t::TYPE,
        iter);
      return lookup_root_iertr::now();
    };

    // 已有链接时等待当前事务的根视图，错误直接向上传播。
    if (found) {
      return fut.si_then(
        [this, c, on_found_internal=std::move(on_found_internal),
        on_found_leaf=std::move(on_found_leaf)](auto root) {
        LOG_PREFIX(FixedKVBtree::lookup_root);
        ceph_assert(root);
        SUBTRACET(seastore_fixedkv_tree,
          "got root node on {}, res: {}",
          c.trans,
          *root_block,
          *root);

        // 根据根描述中的层数选择节点类型和对应的路径写入回调。
        if (get_root().get_depth() > 1) {
          auto root_node = root->template cast<internal_node_t>();
          return on_found_internal(root_node);
        } else {
          // 深度为一时无需再查子节点。
          auto root_node = root->template cast<leaf_node_t>();
          return on_found_leaf(root_node);
        }
      });
    } else {
      // 缺少链接的多层树从根物理地址读取覆盖整个键域的内部节点。
      if (get_root().get_depth() > 1) {
        return get_internal_node(
          c,
          get_root().get_depth(),
          get_root().get_location(),
          min_max_t<node_key_t>::min,
          min_max_t<node_key_t>::max,
          std::nullopt
        ).si_then([on_found=std::move(on_found_internal)](InternalNodeRef root_node) {
          // 读入和链接命中共用同一回调，统一保存根并报告空间。
          return on_found(root_node);
        });
      } else {
        // 单叶树按完整键域加载根叶，空父位置让初始化回调链接根块。
        return get_leaf_node(
          c,
          get_root().get_location(),
          min_max_t<node_key_t>::min,
          min_max_t<node_key_t>::max,
          std::nullopt
        ).si_then([on_found=std::move(on_found_leaf)](LeafNodeRef root_node) {
          // 叶校验成功后才填入路径并通知访问器。
          return on_found(root_node);
        });
      }
    }
  }

  /**
   * lookup_internal_level - descend one internal level during a lookup.
   *
   * Given an iterator with the parent level (depth+1) already populated,
   * fetches the child internal node at the parent's current position.
   * First checks if the child is already tracked via get_child() (in-memory
   * parent->child link); if so, uses it directly.  Otherwise, reads from
   * disk via get_internal_node().
   *
   * After fetching, calls the lookup function f() on the child to determine
   * which entry to descend into next, and stores the result in iter.
   */
  // 单层查找的结果写入路径，下一层必须等待本层成功。
  using lookup_internal_level_iertr = base_iertr;
  using lookup_internal_level_ret = lookup_internal_level_iertr::future<>;
  // 从已经选定的父槽进入一个内部节点，再由策略选定下一跳。
  template <typename F>
  static lookup_internal_level_ret lookup_internal_level(
    op_context_t c,
    depth_t depth,
    iterator &iter,
    F &f,
    mapped_space_visitor_t *visitor
  ) {
    assert(depth > 1);
    // 上一层记录的槽号同时确定子节点的分隔键和物理地址。
    auto &parent_entry = iter.get_internal(depth + 1);
    auto parent = parent_entry.node;
    auto node_iter = parent->iter_idx(parent_entry.pos);

    // 缓存命中和按地址读入都在这里完成本层定位。
    auto on_found = [depth, visitor, &iter, &f](InternalNodeRef node) {
      auto &entry = iter.get_internal(depth);
      entry.node = node;
      // 内部层必须选中实际子槽，不能像叶那样停在尾后。
      auto node_iter = f(*node);
      assert(node_iter != node->end());
      entry.pos = node_iter->get_offset();
      // 存好本层节点和槽位后再向可选访问器报告空间。
      if (visitor)
        (*visitor)(
          node->get_paddr(),
          node->get_node_meta().begin,
          node->get_length(),
          depth,
          node->get_type(),
          iter);
      return seastar::now();
    };

    // 用父槽及对应键请求子节点，允许缓存返回需要挂接的位置。
    auto v = parent->template get_child<internal_node_t>(
      c.trans, c.cache, node_iter.get_offset(), node_iter.get_key());
    // checking the lba child must be atomic with creating
    // and linking the absent child
    // 已有子链接时等待事务可见的引用，并保留父位置用于核验。
    if (v.has_child()) {
      return std::move(v.get_child_fut()
      ).si_then([on_found=std::move(on_found), node_iter, c,
                parent_entry](auto child) {
        LOG_PREFIX(FixedKVBtree::lookup_internal_level);
        SUBTRACET(seastore_fixedkv_tree,
          "got child on {}, pos: {}, res: {}",
          c.trans,
          *parent_entry.node,
          parent_entry.pos,
          *child);
        [[maybe_unused]] auto &cnode = (typename internal_node_t::base_t &)*child;
        // 子范围必须从父分隔键开始，且上界严格大于该键。
        assert(cnode.get_node_meta().begin == node_iter.get_key());
        assert(cnode.get_node_meta().end > node_iter.get_key());
        std::ignore = node_iter;
        // 类型转换后交由本层策略选路。
        return on_found(child->template cast<internal_node_t>());
      });
    }

    // 未命中时保留缓存指定的挂接位置，它可能来自稳定父版本。
    auto child_pos = v.get_child_pos();
    auto next_iter = node_iter + 1;
    auto begin = node_iter->get_key();
    // 最后一槽沿用父范围右界，其余槽以后一分隔键为右界。
    auto end = next_iter == parent->end()
      ? parent->get_node_meta().end
      : next_iter->get_key();
    // 以父节点物理地址解析相对地址，携带预期层深和范围读取子节点。
    return get_internal_node(
      c,
      depth,
      node_iter->get_val().maybe_relative_to(parent->get_paddr()),
      begin,
      end,
      std::make_optional<node_position_t<internal_node_t>>(
        child_pos.get_parent(),
        child_pos.get_pos())
    ).si_then([on_found=std::move(on_found)](InternalNodeRef node) {
      // 读入完成后沿用相同的选槽与访问器逻辑。
      return on_found(node);
    });
  }

  /**
   * Analogous to lookup_internal_level but for the final descent to a
   * leaf node.  Reads the leaf from the depth-2 parent's child pointer,
   * calls the leaf lookup function f() to set the leaf position in iter.
   */
  // 叶层查找与内部层共用基础错误类型，定位结果保存在路径中。
  using lookup_leaf_iertr = base_iertr;
  using lookup_leaf_ret = lookup_leaf_iertr::future<>;
  // 从第二层选中的子槽取得叶并应用叶内定位策略。
  template <typename F>
  static lookup_internal_level_ret lookup_leaf(
    op_context_t c,
    iterator &iter,
    F &f,
    mapped_space_visitor_t *visitor
  ) {
    // 根叶在查根阶段已处理，进入这里必须有叶的直接父节点。
    auto &parent_entry = iter.get_internal(2);
    auto parent = parent_entry.node;
    assert(parent);
    auto node_iter = parent->iter_idx(parent_entry.pos);

    // 两条读取路径共用回调，允许叶内策略返回尾后位置。
    auto on_found = [visitor, &iter, &f](LeafNodeRef node) {
      iter.leaf.node = node;
      auto node_iter = f(*node);
      iter.leaf.pos = node_iter->get_offset();
      // 先保存槽号再报告叶占用，跨叶调整由外层负责。
      if (visitor)
        (*visitor)(
          node->get_paddr(),
          node->get_node_meta().begin,
          node->get_length(),
          1,
          node->get_type(),
          iter);
      return seastar::now();
    };

    // 用父槽和分隔键请求当前事务可见的叶链接。
    auto v = parent->template get_child<leaf_node_t>(
      c.trans, c.cache, node_iter.get_offset(), node_iter.get_key());
    // checking the lba child must be atomic with creating
    // and linking the absent child
    // 已有链接时等待叶就绪，保留父引用以便比较分隔键。
    if (v.has_child()) {
      return std::move(v.get_child_fut()
      ).si_then([on_found=std::move(on_found), node_iter, c,
                parent_entry](auto child) {
        LOG_PREFIX(FixedKVBtree::lookup_leaf);
        SUBTRACET(seastore_fixedkv_tree,
          "got child on {}, pos: {}, res: {}",
          c.trans,
          *parent_entry.node,
          parent_entry.pos,
          *child);
        [[maybe_unused]] auto &cnode = (typename internal_node_t::base_t &)*child;
        // 叶的起点须与父槽吻合，且范围不能为空。
        assert(cnode.get_node_meta().begin == node_iter.get_key());
        assert(cnode.get_node_meta().end > node_iter.get_key());
        std::ignore = node_iter;
        // 转回具体叶类型后执行叶内查找。
        return on_found(child->template cast<leaf_node_t>());
      });
    }

    // 链接缺失时取得实际挂接位置，再从相邻分隔键推导键域。
    auto child_pos = v.get_child_pos();
    auto next_iter = node_iter + 1;
    auto begin = node_iter->get_key();
    // 末槽没有下一分隔键，故继承父节点的右界。
    auto end = next_iter == parent->end()
      ? parent->get_node_meta().end
      : next_iter->get_key();

    // 解析相对于父节点的地址，读入叶并在缓存指定的槽建立链接。
    return get_leaf_node(
      c,
      node_iter->get_val().maybe_relative_to(parent->get_paddr()),
      begin,
      end,
      std::make_optional<node_position_t<internal_node_t>>(
        child_pos.get_parent(),
        child_pos.get_pos())
    ).si_then([on_found=std::move(on_found)](LeafNodeRef node) {
      // 读入成功后与已有链接走相同的叶定位流程。
      return on_found(node);
    });
  }

  /**
   * lookup_depth_range - descend from depth 'from' down to depth 'to'
   * (exclusive), calling lookup_internal_level at each internal level and
   * lookup_leaf at depth 1.
   *
   * li: function(internal_node) -> iterator  - selects position at internal levels
   * ll: function(leaf_node) -> iterator      - selects position at leaf level
   *
   * This is the inner descent loop used by both lookup() and
   * handle_boundary().  NOTE: may leave the iterator at_boundary()
   * (past the end of a leaf); callers must call handle_boundary() before
   * exposing the iterator externally.
   */
  // 按层下降的异步结果只报告完成状态，路径由各层依次填入。
  using lookup_depth_range_iertr = base_iertr;
  using lookup_depth_range_ret = lookup_depth_range_iertr::future<>;
  // 从起始层向叶下降，包含起始层但排除结束层。
  template <typename LI, typename LL>
  static lookup_depth_range_ret lookup_depth_range(
    op_context_t c, ///< [in] context
    iterator &iter, ///< [in,out] iterator to populate
    depth_t from,   ///< [in] from inclusive
    depth_t to,     ///< [in] to exclusive, (to <= from, to == from is a noop)
    LI &li,         ///< [in] internal->iterator
    LL &ll,         ///< [in] leaf->iterator
    mapped_space_visitor_t *visitor ///< [in] mapped space visitor
  ) {
    LOG_PREFIX(FixedKVBtree::lookup_depth_range);
    SUBTRACET(seastore_fixedkv_tree, "{} -> {}", c.trans, from, to);
    // 保存可递减的层号，路径和两种选槽策略由外层维持生命周期。
    return seastar::do_with(
      from,
      [c, to, visitor, &iter, &li, &ll](auto &d) {
	// 每轮只访问一层，父槽就绪后下一轮才能读子节点。
	return trans_intr::repeat(
	  [c, to, visitor, &iter, &li, &ll, &d] {
	    // 起止层相同或已越过终止层时直接结束。
	    if (d > to) {
	      return [&] {
		// 深度大于一时按内部节点选路，更新下一跳的父槽。
		if (d > 1) {
		  return lookup_internal_level(
		    c,
		    d,
		    iter,
		    li,
		    visitor);
		} else {
		  // 深度一使用叶策略，只有结束层为零才会走到这里。
		  assert(d == 1);
		  return lookup_leaf(
		    c,
		    iter,
		    ll,
		    visitor);
		}
	      }().si_then([&d] {
		// 成功后才递减层号，读取出错时不会继续使用未填好的路径。
		--d;
		return lookup_depth_range_iertr::make_ready_future<
		  seastar::stop_iteration
		  >(seastar::stop_iteration::no);
	      });
	    } else {
	      // 到达排除边界，已有路径可交还调用者。
	      return lookup_depth_range_iertr::make_ready_future<
		seastar::stop_iteration
		>(seastar::stop_iteration::yes);
	    }
	  });
      });
  }

  /**
   * lookup - the core top-to-bottom tree traversal.
   *
   * This is the backbone of lower_bound() and all read operations.
   * Steps:
   *   1. lookup_root() - fetch and position at the root node.
   *   2. Apply the internal lookup function (li) at the root if internal,
   *      or the leaf lookup function (ll) if root is a leaf.
   *   3. lookup_depth_range() - descend through remaining levels.
   *   4. If the descent lands at_boundary(), call handle_boundary() to
   *      advance to the next leaf (unless this is a min_depth > 1 lookup
   *      for update_internal_mapping, which stops at an internal level).
   *
   * Returns a fully-populated iterator pointing at the result.
   */
  // 通用查找返回一条路径，提前停止时只保证已访问的层可用。
  using lookup_iertr = base_iertr;
  using lookup_ret = lookup_iertr::future<iterator>;
  // 组合查根、按层下降和叶尾调整，供下界查找与父映射更新复用。
  template <typename LI, typename LL>
  lookup_ret lookup(
    op_context_t c,
    LI &&lookup_internal,
    LL &&lookup_leaf,
    depth_t min_depth,
    mapped_space_visitor_t *visitor
  ) const {
    LOG_PREFIX(FixedKVBtree::lookup);
    // 最浅访问层从一计数，后续会减一作为排除边界。
    assert(min_depth > 0);
    // 让路径和两种定位函数共同存活到最后一次异步访问结束。
    return seastar::do_with(
#ifndef NDEBUG
      iterator{get_root().get_depth(), iterator::state_t::FULL},
#else
      iterator{get_root().get_depth()},
#endif
      std::forward<LI>(lookup_internal),
      std::forward<LL>(lookup_leaf),
      [FNAME, this, visitor, c, min_depth](auto &iter, auto &li, auto &ll) {
	// 根引用就绪后才能决定采用内部层还是叶层定位策略。
	return lookup_root(
	  c, iter, visitor
	).si_then([FNAME, this, visitor, c, &iter, &li, &ll, min_depth] {
	  // 多层树在路径最高层选择根的子槽。
	  if (iter.get_depth() > 1) {
	    auto &root_entry = *(iter.internal.rbegin());
	    root_entry.pos = li(*(root_entry.node)).get_offset();
	  } else {
	    // 根就是叶时直接算出结果槽号，允许空根返回叶尾。
	    auto &root_entry = iter.leaf;
	    auto riter = ll(*(root_entry.node));
	    root_entry.pos = riter->get_offset();
	  }
	  SUBTRACET(seastore_fixedkv_tree, "got root, depth {}",
            c.trans, get_root().get_depth());
	  // 根已经处理，从根下一层降到指定层，最小层深减一作为终点。
	  return lookup_depth_range(
	    c,
	    iter,
	    get_root().get_depth() - 1,
            min_depth - 1,
	    li,
	    ll,
	    visitor
	  ).si_then([c, visitor, &iter, min_depth] {
            // It's only when the lookup is triggered by
            // update_internal_mapping() that min_depth is
            // NOT 1
	    // 只有实际查到叶时才处理叶尾，更新父映射的路径可以没有叶。
	    if (min_depth == 1 && iter.at_boundary()) {
	      // 下界落在叶尾时尝试跨叶，只有没有右邻才保留尾后结果。
	      return iter.handle_boundary(c, visitor);
	    } else {
	      return lookup_iertr::now();
	    }
	  });
	}).si_then([&iter] {
	  // 所有阶段成功后移出路径，中途失败不会交出半成品。
	  return std::move(iter);
	});
      });
  }

  /**
   * find_insertion - adjust an iterator (from lower_bound) to the exact
   * insertion point for a new key.
   *
   *
   * Prepare iter for insertion.  iter should begin pointing at
   * the valid insertion point (lower_bound(laddr)).
   *
   * Upon completion, iter will point at the
   * position at which laddr should be inserted.  iter may, upon completion,
   * point at the end of a leaf other than the end leaf if that's the correct
   * insertion point.
   *
   * Three cases:
   *   1. Exact match (key exists): return immediately (insert will detect dup).
   *   2. Key is within the current leaf's range: already at the right spot.
   *   3. Key is before the current leaf's begin: the insertion point is at
   *      the end of the *previous* leaf.  Call prev() and advance one past
   *      it.  This is the only case where the iterator intentionally points
   *      at the boundary (end) of a non-end leaf.
   */
  // 插入前的定位修正可能异步读取前一叶，结果直接更新传入路径。
  using find_insertion_iertr = base_iertr;
  using find_insertion_ret = find_insertion_iertr::future<>;
  // 将查找下界转换为负责新键的叶内插入位置。
  static find_insertion_ret find_insertion(
    op_context_t c,
    node_key_t laddr,
    iterator &iter)
  {
    // 调用方须传入不早于目标的下界，或全树尾后位置。
    assert(iter.is_end() || iter.get_key() >= laddr);
    // 精确命中时保持原位置，由插入方报告重复键。
    if (!iter.is_end() && iter.get_key() == laddr) {
      return seastar::now();
    // 本叶起点未越过目标，直接沿用叶内下界。
    } else if (iter.leaf.node->get_node_meta().begin <= laddr) {
#ifndef NDEBUG
      auto p = iter;
      if (p.leaf.pos > 0) {
        --p.leaf.pos;
        assert(p.get_key() < laddr);
      }
#endif
      return seastar::now();
    } else {
      // 若本叶起点已大于目标，下界应是跨叶后得到的首槽。
      assert(iter.leaf.pos == 0);
      // 回到前一叶末项，核实它位于目标左侧且该叶覆盖新键。
      return iter.prev(
        c
      ).si_then([laddr, &iter](auto p) {
        boost::ignore_unused(laddr); // avoid clang warning;
        assert(p.leaf.node->get_node_meta().begin <= laddr);
        assert(p.get_key() < laddr);
        // Note, this is specifically allowed to violate the iterator
        // invariant that pos is a valid index for the node in the event
        // that the insertion point is at the end of a node.
        // 只递增叶内槽号以保留前一叶的尾部插入点，不能再次跨叶。
        p.leaf.pos++;
        assert(p.at_boundary());
        // 用修正后的路径替换提示，供后续分裂和插入使用。
        iter = p;
        return seastar::now();
      });
    }
  }

  /**
   * handle_split
   *
   * Split nodes in iter as needed for insertion. First, scan iter from leaf
   * to find first non-full level.  Then, split from there towards leaf.
   *
   * Upon completion, iter will point at the newly split insertion point.  As
   * with find_insertion, iter's leaf pointer may be end without iter being
   * end.
   *
   * All splits are CoW: new nodes are allocated, the old ones are retired.
   * The tree_stats extents_num_delta is incremented for each split (net +1
   * node per split, since one node becomes two).
   */
  // 分裂异步完成时，传入路径已经指向可容纳新条目的位置。
  using handle_split_iertr = base_iertr;
  using handle_split_ret = handle_split_iertr::future<>;
  // 先找最高满层，再自顶向下拆分，确保父节点能接纳新分隔键。
  handle_split_ret handle_split(
    op_context_t c,
    iterator &iter)
  {
    LOG_PREFIX(FixedKVBtree::handle_split);

    // 等待必要的祖先补齐，返回零时下方分裂循环不会执行。
    auto split_from = co_await iter.check_split(c);
    SUBTRACET(seastore_fixedkv_tree,
      "split_from {}, depth {}", c.trans, split_from, iter.get_depth());

    // 满层延伸到根时先增高一层，让旧根也能按普通子节点拆分。
    if (split_from == iter.get_depth()) {
      assert(iter.is_full());
      InternalNodeRef nroot;
      // 新根分配成功前不改根描述，暂时缺少资源时重试。
      while (!nroot) {
        try {
          // 按固定节点字节数分配热元数据内部节点。
          nroot = c.cache.template alloc_new_non_data_extent<internal_node_t>(
            c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
        } catch (crimson::ct_error::eagain&) {}
        // 分配暂不可用时唤醒后台并可中断地等待下一次机会。
        if (!nroot) {
          c.cache.get_epm().maybe_wake_background();
          co_await trans_intr::make_interruptible(
            c.cache.get_epm().wait_background());
        }
      }
      // 新根覆盖完整键域，层深比原根多一。
      fixed_kv_node_meta_t<node_key_t> meta{
        min_max_t<node_key_t>::min, min_max_t<node_key_t>::max, iter.get_depth() + 1};
      nroot->set_meta(meta);
      nroot->range = meta;
      // 先用最小键和旧根地址建立首槽，稍后拆分时重写该槽。
      nroot->journal_insert(
        nroot->begin(),
        min_max_t<node_key_t>::min,
        get_root().get_location(),
        nullptr);
      // 将新根压到路径末端，初始选中唯一的子槽。
      iter.internal.push_back({nroot, 0});

      // 单独记入增高带来的新节点，后续拆分另算净增量。
      get_tree_stats<self_type>(c.trans).depth = iter.get_depth();
      get_tree_stats<self_type>(c.trans).extents_num_delta++;

      // 先取得可写根块，再同步修改根描述的地址和深度。
      root_block = c.cache.duplicate_for_write(
        c.trans, root_block)->template cast<RootBlock>();
      get_root().set_location(nroot->get_paddr());
      get_root().set_depth(iter.get_depth());
      // 检查高度上限并把新根挂到当前根块。
      ceph_assert(get_root().get_depth() <= MAX_DEPTH);
      set_root_node(nroot);
    }

    /* pos may be either node_position_t<leaf_node_t> or
     * node_position_t<internal_node_t> */
    // 单层拆分返回左右节点，父槽和新增分隔键在此一并更新。
    auto split_level = [&, c, FNAME](auto &parent_pos, auto &pos)
                        -> handle_split_iertr::future<std::pair<
                          decltype(pos.node), decltype(pos.node)>> {
      decltype(pos.node) left, right;
      // 分隔键初始为空，只有同时取得左右节点后才可使用。
      node_key_t pivot = min_max_t<node_key_t>::null;
      // 每次尝试都要求尚未接收任何一半的结果。
      while (!left) {
        assert(!right);
        assert(pivot == min_max_t<node_key_t>::null);
        try {
          // 从满节点生成左右两半和右半范围的起始键。
          auto t = pos.node->make_split_children(c);
          left = std::get<0>(t);
          right = std::get<1>(t);
          pivot = std::get<2>(t);
        } catch (crimson::ct_error::eagain&) {}
        // 暂时无法生成两半时等待后台推进，不提前修改父槽。
        if (!left) {
          c.cache.get_epm().maybe_wake_background();
          co_await trans_intr::make_interruptible(
            c.cache.get_epm().wait_background());
        }
      }

      // 分配成功后取得可写父节点和指向旧节点的槽。
      auto parent_node = parent_pos.node;
      auto parent_iter = parent_pos.get_iter();

      // 左半继承旧下界，只需替换该槽的地址和子链接。
      parent_node->update(
        parent_iter,
        left->get_paddr(),
        left.get());
      // 在紧邻的右槽插入新分隔键以及右半的地址和链接。
      parent_node->insert(
        parent_iter + 1,
        pivot,
        right->get_paddr(),
        right.get());

      SUBTRACET(
        seastore_fixedkv_tree,
        "splitted {} into left: {}, right: {}",
        c.trans,
        *pos.node,
        *left,
        *right);
      // 父层已指向两份新节点，此时才把旧节点登记为退役。
      c.cache.retire_extent(c.trans, pos.node);

      // 一个节点换成两个，事务内节点数净增一。
      get_tree_stats<self_type>(c.trans).extents_num_delta++;
      co_return std::make_pair(left, right);
    };

    // 从最高满层逐层降到叶，每次沿修正后的路径继续。
    for (; split_from > 0; --split_from) {
      auto &parent_pos = iter.get_internal(split_from + 1);
      // 父层尚不可写时先替换为事务副本，后续更新不会改动稳定版本。
      if (!parent_pos.node->is_mutable()) {
        parent_pos.node = c.cache.duplicate_for_write(
          c.trans, parent_pos.node
        )->template cast<internal_node_t>();
      }

      // 内部层的槽指向已有子节点，拆分后必须跟随该子节点。
      if (split_from > 1) {
        auto &pos = iter.get_internal(split_from);
        SUBTRACET(
          seastore_fixedkv_tree,
          "splitting internal {} at depth {}, parent: {} at pos: {}",
          c.trans,
          *pos.node,
          split_from,
          *parent_pos.node,
          parent_pos.pos);
        // 等待父槽更新完成，再按左半项数换算拆分前的子槽位置。
        auto [left, right] = co_await split_level(parent_pos, pos);

        // 槽号等于左半项数时已是右半首项，不能留在左半尾后。
        if (pos.pos < left->get_size()) {
          pos.node = left;
        } else {
          // 选择右半时减去左半项数，同时把父槽移到新分隔键。
          pos.node = right;
          pos.pos -= left->get_size();

          parent_pos.pos += 1;
        }
      } else {
        // 到叶层后需要保留的是待插入空隙，而非已存在的子槽。
        auto &pos = iter.leaf;
        SUBTRACET(
          seastore_fixedkv_tree,
          "splitting leaf {}, parent: {} at pos: {}",
          c.trans,
          *pos.node,
          *parent_pos.node,
          parent_pos.pos);
        // 拆分叶后依照插入点相对分隔键的位置选择目标叶。
        auto [left, right] = co_await split_level(parent_pos, pos);

        /* right->get_node_meta().begin == pivot == right->begin()->get_key()
         * Thus, if pos.pos == left->get_size(), we want iter to point to
         * left with pos.pos at the end rather than right with pos.pos = 0
         * since the insertion would be to the left of the first element
         * of right and thus necessarily less than right->get_node_meta().begin.
         */
        // 恰在两半交界时新键小于右半首键，应追加在左叶末尾。
        if (pos.pos <= left->get_size()) {
          pos.node = left;
        } else {
          // 插入点严格越过左叶末尾才改用右叶，并同步调整父槽。
          pos.node = right;
          pos.pos -= left->get_size();

          parent_pos.pos += 1;
        }
      }
    }
  }


  /**
   * handle_merge - rebalance or merge underflowing nodes after a remove.
   *
   * Starting from the leaf, checks if below_min_capacity().  If so:
   *   1. ensure_internal() populates the parent level.
   *   2. merge_level() either merges with a sibling (if sibling is also at
   *      minimum) or rebalances entries between the two nodes.
   *   3. Walks upward: if the parent also became under-capacity after losing
   *      a child entry, repeat at the next level.
   *   4. At the root: if the root has only one child after a merge, collapse
   *      the root (reduce tree depth by 1).
   *
   * All merges/rebalances are CoW: new nodes replace old ones.
   */
  // 合并结果直接修正删除路径，读取兄弟节点的错误向上传播。
  using handle_merge_iertr = base_iertr;
  using handle_merge_ret = handle_merge_iertr::future<>;
  // 从删除所在的叶开始向上修复占用不足的层。
  handle_merge_ret handle_merge(
    op_context_t c,
    iterator &iter)
  {
    LOG_PREFIX(FixedKVBtree::handle_merge);
    // 根叶允许为空，普通叶达到最低容量时也无需调整。
    if (iter.get_depth() == 1 ||
        !iter.leaf.node->below_min_capacity()) {
      SUBTRACET(
        seastore_fixedkv_tree,
        "no need to merge leaf, leaf size {}, depth {}",
        c.trans,
        iter.leaf.node->get_size(),
        iter.get_depth());
      return seastar::now();
    }

    // 从第一层开始保存本轮待修复的层号。
    return seastar::do_with(
      depth_t{1},
      [FNAME, this, c, &iter](auto &to_merge) {
      // 每次只修复一层，父节点失去子槽后可能引发下一轮。
      return trans_intr::repeat(
        [FNAME, this, c, &iter, &to_merge] {
        SUBTRACET(
          seastore_fixedkv_tree,
          "merging depth {}",
          c.trans,
          to_merge);
        // 部分路径先补齐直接父层，才能查找同父的相邻节点。
        return iter.ensure_internal(c, to_merge + 1
        ).si_then([c, &to_merge, &iter, this, FNAME] {
          auto &parent_pos = iter.get_internal(to_merge + 1);
          auto merge_fut = handle_merge_iertr::now();
          // 首轮使用叶位置，后续轮次使用受下层合并影响的内部位置。
          if (to_merge > 1) {
            auto &pos = iter.get_internal(to_merge);
            // 对缺项的内部节点和兄弟节点重新分配子槽或合并。
            merge_fut = merge_level(c, to_merge, parent_pos, pos);
          } else {
            auto &pos = iter.leaf;
            // 在叶层重排键值，同时修正被删项后继的位置。
            merge_fut = merge_level(c, to_merge, parent_pos, pos);
          }

          // 等待本层父槽修改完成，再检查上一层是否也需要调整。
          return merge_fut.si_then([FNAME, this, c, &iter, &to_merge] {
            ++to_merge;
            auto &pos = iter.get_internal(to_merge);
            // 已到根时不再向上找兄弟，只判断能否降低树高。
            if (to_merge == iter.get_depth()) {
              assert(iter.is_full());
              // 根只剩唯一子节点时，可直接提升该子节点为根。
              if (pos.node->get_size() == 1) {
                SUBTRACET(seastore_fixedkv_tree, "collapsing root", c.trans);
                // 在当前事务登记旧根退役，唯一有效子槽必须为零。
                c.cache.retire_extent(c.trans, pos.node);
                assert(pos.pos == 0);
                // 取出唯一子槽的迭代器，随后从路径弹出旧根层。
                auto node_iter = pos.get_iter();
                iter.internal.pop_back();
                // 将降低后的深度和减少的一个节点记入本事务。
                get_tree_stats<self_type>(c.trans).depth = iter.get_depth();
                get_tree_stats<self_type>(c.trans).extents_num_delta--;

                // 取得可写根块，以便为提升后的子节点更新根描述。
                root_block = c.cache.duplicate_for_write(
                  c.trans, root_block
                )->template cast<RootBlock>();
                // 子地址可能相对旧根编码，写入根描述前需按旧根地址解析。
                get_root().set_location(
                  node_iter->get_val().maybe_relative_to(pos.node->get_paddr()));
                get_root().set_depth(iter.get_depth());
                // 降高后按剩余层数选择内部根或根叶的链接类型。
                if (iter.get_depth() > 1) {
                  auto root_node = iter.get_internal(iter.get_depth()).node;
                  set_root_node(root_node);
                } else {
                  // 只剩一层时让根块直接指向路径中的叶。
                  set_root_node(iter.leaf.node);
                }
              } else {
                SUBTRACET(seastore_fixedkv_tree, "no need to collapse root", c.trans);
              }
              // 到根即停止，根有多个子槽时保持现有高度。
              return seastar::stop_iteration::yes;
            // 非根父节点也低于最低容量时，下一轮继续向上修复。
            } else if (pos.node->below_min_capacity()) {
              SUBTRACET(
                seastore_fixedkv_tree,
                "continuing, next node {} depth {} at min",
                c.trans,
                *pos.node,
                to_merge);
              return seastar::stop_iteration::no;
            } else {
              SUBTRACET(
                seastore_fixedkv_tree,
                "complete, next node {} depth {} not min",
                c.trans,
                *pos.node,
                to_merge);
              // 父层仍满足容量约束，更高层无需调整。
              return seastar::stop_iteration::yes;
            }
          });
        });
      });
    });
  }

  // 合并叶时使用第一层的读入逻辑，并转交兄弟节点的挂接位置。
  template <typename NodeType,
            std::enable_if_t<std::is_same_v<NodeType, leaf_node_t>, int> = 0>
  base_iertr::future<typename NodeType::Ref> get_node(
    op_context_t c,
    depth_t depth,
    paddr_t addr,
    node_key_t begin,
    node_key_t end,
    typename std::optional<node_position_t<internal_node_t>> parent_pos) {
    assert(depth == 1);
    return get_leaf_node(c, addr, begin, end, std::move(parent_pos));
  }

  // 合并内部节点时保留实际层深，供读入后核对元数据。
  template <typename NodeType,
            std::enable_if_t<std::is_same_v<NodeType, internal_node_t>, int> = 0>
  base_iertr::future<typename NodeType::Ref> get_node(
    op_context_t c,
    depth_t depth,
    paddr_t addr,
    node_key_t begin,
    node_key_t end,
    typename std::optional<node_position_t<internal_node_t>> parent_pos) {
    return get_internal_node(c, depth, addr, begin, end, std::move(parent_pos));
  }

  /**
   * merge_level - merge or rebalance a single under-capacity node with a
   * sibling at the given depth.
   *
   * Picks the adjacent sibling (preferring left if pos is the rightmost
   * child).  Then:
   *   - If sibling is also at minimum capacity: make_full_merge() combines
   *     both into one node; the parent loses an entry (extents_num_delta--).
   *   - Otherwise: make_balanced() redistributes entries between the two
   *     nodes around a new pivot; the parent's key is updated.
   *
   * In both cases, old nodes are retired and new CoW copies replace them.
   * The iterator (parent_pos, pos) is updated to reflect the new structure.
   */
  // 在同一父节点下合并或重分配相邻两项指向的节点，并修正路径。
  template <typename NodeType>
  handle_merge_ret merge_level(
    op_context_t c,
    depth_t depth,
    node_position_t<internal_node_t> &parent_pos,
    node_position_t<NodeType> &pos)
  {
    LOG_PREFIX(FixedKVBtree::merge_level);
    // 两种方案都要改父槽，先为当前事务准备可写父节点。
    if (!parent_pos.node->is_mutable()) {
      parent_pos.node = c.cache.duplicate_for_write(
        c.trans, parent_pos.node
      )->template cast<internal_node_t>();
    }

    // 从可写父节点重新取得当前槽，随后选择同父兄弟。
    auto iter = parent_pos.get_iter();
    assert(iter.get_offset() < parent_pos.node->get_size());
    // 优先取右邻，当前已是最后一槽时才改取左邻。
    bool donor_is_left = ((iter.get_offset() + 1) == parent_pos.node->get_size());
    auto donor_iter = donor_is_left ? (iter - 1) : (iter + 1);
    auto next_iter = donor_iter + 1;
    // 兄弟的范围从其分隔键起，到下一分隔键或父范围末尾为止。
    auto begin = donor_iter->get_key();
    auto end = next_iter == parent_pos.node->end()
      ? parent_pos.node->get_node_meta().end
      : next_iter->get_key();
    
    SUBTRACET(seastore_fixedkv_tree, "parent: {}, node: {}", c.trans, *parent_pos.node, *pos.node);
    // 取得兄弟后共用同一套重排逻辑，按引用回填父层和当前层位置。
    auto do_merge = [c, iter, donor_iter, donor_is_left, &parent_pos, &pos](
                typename NodeType::Ref donor) -> handle_merge_ret {
      LOG_PREFIX(FixedKVBtree::merge_level);
      // 先按键序排列两个节点，使后续算法无需区分缺项发生在哪边。
      auto [l, r] = donor_is_left ?
        std::make_pair(donor, pos.node) : std::make_pair(pos.node, donor);

      // 父槽也按同样的左右次序排列，保证写回地址与范围一致。
      auto [liter, riter] = donor_is_left ?
        std::make_pair(donor_iter, iter) : std::make_pair(iter, donor_iter);

      // 兄弟恰处于最低容量时无法再借项，将两个节点合成一个。
      if (donor->at_min_capacity()) {
        typename NodeType::Ref replacement;
        // 循环到合并节点分配成功，期间保留两份原节点。
        while (!replacement) {
          try {
            // 以左节点为起点，按键序合入右节点全部条目。
            replacement = l->make_full_merge(c, r);
          } catch (crimson::ct_error::eagain&) {}
          // 分配暂不可用时唤醒后台并等待，父层仍指向原节点。
          if (!replacement) {
            c.cache.get_epm().maybe_wake_background();
            co_await trans_intr::make_interruptible(
              c.cache.get_epm().wait_background());
          }
        }

        // 左槽保留原分隔键，改指向覆盖两段范围的新节点。
        parent_pos.node->update(
          liter,
          replacement->get_paddr(),
          replacement.get());
        // 右槽已被左槽覆盖，移除它会使父节点少一项。
        parent_pos.node->remove(riter);

        // 当前路径改指合并结果，原先在左半时槽号无需变化。
        pos.node = replacement;
        // 原位置在右半时加上左侧项数，父路径退回保留的左槽。
        if (donor_is_left) {
          pos.pos += l->get_size();
          parent_pos.pos--;
        }

        SUBTRACET(seastore_fixedkv_tree, "l: {}, r: {}, replacement: {}", c.trans, *l, *r, *replacement);
        // 两份旧节点均登记退役，两旧换一新使节点数净减一。
        c.cache.retire_extent(c.trans, l);
        c.cache.retire_extent(c.trans, r);
        get_tree_stats<self_type>(c.trans).extents_num_delta--;
      } else {
        // 兄弟有余量时计算新的切分下标，保持两个节点。
        auto pivot_idx = l->get_balance_pivot_idx(*l, *r);
        LOG_PREFIX(FixedKVBtree::merge_level);
        typename NodeType::Ref replacement_l, replacement_r;
        node_key_t pivot = min_max_t<node_key_t>::null;
        // 左右替代节点及新分隔键必须一起就绪，才能改写父层。
        while (!replacement_l) {
          assert(!replacement_r);
          assert(pivot == min_max_t<node_key_t>::null);
          try {
            // 按切分下标重排两边条目，取得右侧的新起始键。
            auto t = l->make_balanced(c, r, pivot_idx);
            replacement_l = std::get<0>(t);
            replacement_r = std::get<1>(t);
            pivot = std::get<2>(t);
          } catch (crimson::ct_error::eagain&) {}
          // 暂不可分配时可中断地等待后台工作，然后重新尝试整对分配。
          if (!replacement_l) {
            c.cache.get_epm().maybe_wake_background();
            co_await trans_intr::make_interruptible(
              c.cache.get_epm().wait_background());
          }
        }

        // 左范围起点不变，更新左槽物理地址和链接即可。
        parent_pos.node->update(
          liter,
          replacement_l->get_paddr(),
          replacement_l.get());
        // 右范围起点可能移动，须连同分隔键一起替换。
        parent_pos.node->replace(
          riter,
          pivot,
          replacement_r->get_paddr(),
          replacement_r.get());

        // 先把父路径统一指到左槽，再按新分界决定是否右移。
        if (donor_is_left) {
          assert(parent_pos.pos > 0);
          parent_pos.pos--;
        }

        // 将原槽换算为两节点拼接序列中的下标，保留删除后的后继位置。
        auto orig_position = donor_is_left ?
          l->get_size() + pos.pos :
          pos.pos;
        // 新左节点仍包含该位置时，拼接下标就是左侧槽号。
        if (orig_position < replacement_l->get_size()) {
          pos.node = replacement_l;
          pos.pos = orig_position;
        } else {
          // 其余位置转到右节点，减去新左侧项数并同步推进父槽。
          parent_pos.pos++;
          pos.node = replacement_r;
          pos.pos = orig_position - replacement_l->get_size();
        }

        SUBTRACET(
          seastore_fixedkv_tree,
          "l: {}, r: {}, replacement_l: {}, replacement_r: {}",
          c.trans, *l, *r, *replacement_l, *replacement_r);
        // 两旧换两新，只登记退役，不改变节点数净增量。
        c.cache.retire_extent(c.trans, l);
        c.cache.retire_extent(c.trans, r);
      }
    };

    // 用兄弟槽号及其分隔键获取当前事务可见的兄弟节点。
    auto v = parent_pos.node->template get_child<NodeType>(
      c.trans, c.cache, donor_iter.get_offset(), donor_iter.get_key());
    // checking the lba child must be atomic with creating
    // and linking the absent child
    // 已有子链接时等待读取就绪，无需再按物理地址发起查找。
    if (v.has_child()) {
      auto child = co_await std::move(v.get_child_fut());
      SUBTRACET(seastore_fixedkv_tree,
        "got child on {}, pos: {}, res: {}",
        c.trans,
        *parent_pos.node,
        donor_iter.get_offset(),
        *child);
      std::ignore = donor_is_left;
      std::ignore = pos;
      [[maybe_unused]] auto &node = (typename internal_node_t::base_t&)*child;
      // 根据兄弟方向核对相邻边界，避免把不连续的键域拼在一起。
      assert(donor_is_left ?
        node.get_node_meta().end == pos.node->get_node_meta().begin :
        node.get_node_meta().begin == pos.node->get_node_meta().end);
      // 兄弟起点还必须等于选中的父分隔键。
      assert(node.get_node_meta().begin == donor_iter.get_key());
      assert(node.get_node_meta().end > donor_iter.get_key());
      // 核验通过后执行重排，完成或错误直接交还上层合并循环。
      co_return co_await do_merge(child->template cast<NodeType>());
    }

    // 链接缺失时保留实际父槽，供读入后建立关联。
    auto child_pos = v.get_child_pos();
    // 按兄弟类型和层深读取节点，物理地址以父节点为基准解析。
    auto donor = co_await get_node<NodeType>(
      c,
      depth,
      donor_iter.get_val().maybe_relative_to(parent_pos.node->get_paddr()),
      begin,
      end,
      std::make_optional<node_position_t<internal_node_t>>(
        child_pos.get_parent(),
        child_pos.get_pos()));
    // 等待读入路径完成相同的合并或重分配步骤。
    co_await do_merge(donor);
  }
};


// =============================================================================
// Type trait and free-function helpers for working with FixedKVBtree instances.
// =============================================================================

/**
 * is_fixed_kv_tree<T>::value is true for FixedKVBtree instantiations.
 */
// 默认不启用固定键值树专用的辅助函数重载。
template <typename T>
struct is_fixed_kv_tree : std::false_type {};

/**
 * Synchronous btree construction - asserts root is already cached.
 */
// 同步构造要求事务已持有根块，且根块没有待完成的读写。
template <typename tree_type_t>
tree_type_t get_btree_sync(op_context_t c) {
  assert(!c.trans.peek_root()->is_pending_io());
  // 借助事务现有根引用建立树视图，避免再异步取根。
  auto root = c.trans.peek_root();
  return tree_type_t(root);
}

/**
 * Async btree construction - fetches the root block from cache (may do I/O).
 */
// 从操作上下文的缓存异步取得本事务的根块再构造树。
template <typename tree_type_t>
Cache::get_root_iertr::future<tree_type_t>
get_btree(op_context_t c) {
  // 等待根可用，取根失败时不会生成树对象。
  auto cache_root = co_await c.cache.get_root(c.trans);
  co_return tree_type_t(cache_root);
}

// 匹配任意键值和节点布局的固定键值树实例，启用下方重载。
template <
  typename node_key_t,
  typename node_val_t,
  typename internal_node_t,
  typename leaf_node_t,
  typename cursor_t,
  size_t node_size>
struct is_fixed_kv_tree<
  FixedKVBtree<
    node_key_t,
    node_val_t,
    internal_node_t,
    leaf_node_t,
    cursor_t,
    node_size>> : std::true_type {};

// 显式指定缓存时，仅为固定键值树提供按事务取根的重载。
template <typename tree_type_t,
          std::enable_if_t<is_fixed_kv_tree<tree_type_t>::value, int> = 0>
Cache::get_root_iertr::future<tree_type_t>
get_btree(Cache &cache, op_context_t c)
{
  // 从传入的缓存等待根块，返回的树对象持有该根引用。
  auto croot = co_await cache.get_root(c.trans);
  co_return tree_type_t{croot};
}

/**
 * Convenience: fetch the btree and invoke f(btree) with the tree held in a
 * do_with scope (so it stays alive across continuations).
 */
// 在当前事务的树视图上执行回调，树的生命期覆盖回调的异步操作。
template <
  typename tree_type_t,
  typename F,
  std::enable_if_t<is_fixed_kv_tree<tree_type_t>::value, int> = 0>
auto with_btree(
  Cache &cache,
  op_context_t c,
  F &&f) {
  // 取得根块后才调用传入的函数，取根错误直接返回。
  return cache.get_root(
    c.trans
  ).si_then([f=std::forward<F>(f)](RootBlockRef croot) mutable {
    // 由异步作用域持有临时树，直到回调返回的操作结束。
    return seastar::do_with(
      tree_type_t(croot),
      [f=std::move(f)](auto &btree) mutable {
        // 将业务回调的结果或错误原样传给调用方。
        return f(btree);
      });
  });
}

/**
 * Like with_btree, but also holds a State object across the operation.
 * f(btree, state) can accumulate results into state; the final state is
 * returned as the future's value.  Two overloads: one takes an initial
 * state, the other default-constructs it.
 */
// 在异步树操作期间保存累积状态，成功时将状态作为结果移出。
template <
  typename tree_type_t,
  typename State,
  typename F,
  std::enable_if_t<is_fixed_kv_tree<tree_type_t>::value, int> = 0>
auto with_btree_state(
  Cache &cache,
  op_context_t c,
  State &&init,
  F &&f) {
  // 接管初始状态，保证取根和后续回调期间引用有效。
  return seastar::do_with(
    std::forward<State>(init),
    [&cache, c, f=std::forward<F>(f)](auto &state) mutable {
      // 复用树的异步作用域，将树引用与状态引用一并传给业务函数。
      return with_btree<tree_type_t>(
        cache,
        c,
        [&state, f=std::move(f)](auto &btree) mutable {
        // 等待回调完成，失败时跳过移交状态的成功分支。
        return f(btree, state);
      }).si_then([&state] {
        // 成功后移动返回累积结果，避免复制整个状态。
        return seastar::make_ready_future<State>(std::move(state));
      });
    });
}

// 无显式初值时默认构造状态并沿用相同的异步移交约定。
template <
  typename tree_type_t,
  typename State,
  typename F,
  std::enable_if_t<is_fixed_kv_tree<tree_type_t>::value, int> = 0>
auto with_btree_state(
  Cache &cache,
  op_context_t c,
  F &&f) {
  return crimson::os::seastore::with_btree_state<tree_type_t, State>(
    cache, c, State{}, std::forward<F>(f));
}

}
