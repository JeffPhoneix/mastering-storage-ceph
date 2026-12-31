// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <compare>
#include <map>
#include <memory>
#include <ostream>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "node_extent_mutable.h"
#include "stages/key_layout.h"
#include "stages/stage_types.h"
#include "super.h"
#include "value.h"

/**
 * Tree example (2 levels):
 *
 * Root node keys:               [  3  7  ]
 *           values:             [p1 p2 p3]
 *                                /  |   \
 *                         -------   |    -------
 *                         |         |          |
 *                         V         V          V
 * Leaf node keys:   [ 1  2  3] [ 4  5  7] [ 9 11 12]
 *           values: [v1 v2 v3] [v4 v5 v6] [v7 v8 v9]
 *
 * Tree structure properties:
 * - As illustrated above, the parent key is strictly equal to its left child's
 *   largest key;
 * - If a tree is indexing multiple seastore transactions, each transaction
 *   will be mapped to a Super which points to a distinct root node. So the
 *   transactions are isolated at tree level. However, tree nodes from
 *   different transactions can reference the same seastore CachedExtent before
 *   modification;
 * - The resources of the transactional tree are tracked by tree_cursor_ts held
 *   by users. As long as any cursor is alive, the according tree hierarchy is
 *   alive and keeps tracked. See the reversed resource management sections
 *   below;
 */

namespace crimson::os::seastore::onode {

// 叶节点管理记录槽位和指向它们的活动游标。
class LeafNode;
// 内部节点以子树最大键和逻辑地址组织路由。
class InternalNode;
// 公共节点负责根、父引用和跨层结构调整。
class Node;
// 多个上层句柄可共享同一个受跟踪的树游标。
class tree_cursor_t;

// Provide intrusive_ptr ADL functions for Node hierarchy.
// boost::intrusive_ref_counter defines them in boost::sp_adl_block,
// which is not reachable by ADL when these types are in crimson::os::seastore::onode.
// These must be declared before boost/intrusive_ptr.hpp is included.
// 游标使用独立的侵入式计数，最后一次释放时注销叶中登记。
inline void intrusive_ptr_add_ref(const tree_cursor_t* p) noexcept;
inline void intrusive_ptr_release(const tree_cursor_t* p) noexcept;
// 所有节点通过基类的同一个计数控制生存期。
inline void intrusive_ptr_add_ref(const Node* p) noexcept;
inline void intrusive_ptr_release(const Node* p) noexcept;
// 内部节点的引用操作转交给基类。
inline void intrusive_ptr_add_ref(const InternalNode* p) noexcept;
inline void intrusive_ptr_release(const InternalNode* p) noexcept;
// 叶引用也参与同一条向上保活的引用链。
inline void intrusive_ptr_add_ref(const LeafNode* p) noexcept;
inline void intrusive_ptr_release(const LeafNode* p) noexcept;

} // namespace crimson::os::seastore::onode

#include <boost/intrusive_ptr.hpp>
#include "crimson/common/type_helpers.h"

namespace crimson::os::seastore::onode {

// 布局序号只在所属叶内比较，用于识别槽位重排。
using layout_version_t = uint32_t;
// 缓存是否仍可用取决于布局和底层区间两个维度。
struct node_version_t {
  // 布局变化后旧键值的字节偏移可能失效。
  layout_version_t layout;
  // 区间状态前进可能只换了缓冲区，原偏移仍可用。
  nextent_state_t state;

  // 两个分量都相同才表示版本相同。
  bool operator==(const node_version_t& rhs) const {
    return (layout == rhs.layout && state == rhs.state);
  }
  // 任一分量变化都需重新检查缓存。
  bool operator!=(const node_version_t& rhs) const {
    return !(*this == rhs);
  }
};

/**
 * tree_cursor_t
 *
 * A cursor points to a position (LeafNode and search_position_t) of the tree
 * where it can find the according key and value pair. The position is updated
 * by LeafNode insert/split/delete/merge internally and is kept valid. It also
 * caches the key-value information for a specific node layout version.
 *
 * Exposes public interfaces for Btree::Cursor.
 */
// 游标以稳定对象地址登记在叶中，侵入式引用计数不提供跨线程同步。
class tree_cursor_t final
  : public boost::intrusive_ref_counter<
           tree_cursor_t, boost::thread_unsafe_counter> {
 public:
  // 最后一次释放时只注销仍对应实际记录的游标。
  ~tree_cursor_t();
  // 禁止复制或移动对象本身，避免叶表中的地址失效。
  tree_cursor_t(const tree_cursor_t&) = delete;
  tree_cursor_t(tree_cursor_t&&) = delete;
  tree_cursor_t& operator=(const tree_cursor_t&) = delete;
  tree_cursor_t& operator=(tree_cursor_t&&) = delete;

  // public to Btree

  /**
   * is_end
   *
   * Represents one-past-the-last of all the sorted key-value
   * pairs in the tree. An end cursor won't contain valid key-value
   * information.
   */
  // 末尾保有最右叶引用，可作为追加位置。
  bool is_end() const { return !!ref_leaf_node && position.is_end(); }

  /**
   * is_tracked
   *
   * Represents a key-value pair stored in the tree, which is always tracked
   * across insert/split/erase/merge operations.
   */
  // 只有仍绑定叶和普通槽位的游标可解引用。
  bool is_tracked() const { return !!ref_leaf_node && !position.is_end(); }

  /**
   * is_invalid
   *
   * Represents an invalid cursor which was once valid and tracked by the tree
   * but is now erased and untracked. User may still hold an invalid cursor.
   */
  // 失效以叶引用为空判定，旧位置本身不再有意义。
  bool is_invalid() const { return !ref_leaf_node; }

  /// Returns the key view in tree if it is not an end cursor.
  // 读取前按值类型和当前位置刷新借用的键视图。
  const key_view_t& get_key_view(value_magic_t magic) const {
    assert(is_tracked());
    return cache.get_key_view(magic, position);
  }

  /// Returns the next tree_cursor_t in tree, can be end if there's no next.
  // 跨叶后继可能异步加载，越过全树最大键返回末尾游标。
  eagain_ifuture<Ref<tree_cursor_t>> get_next(context_t);

  /// Check that this is next to prv
  // 调试检查后继顺序及同叶、跨叶各自的位置约束。
  void assert_next_to(const tree_cursor_t&, value_magic_t) const;

  /// Erases the key-value pair from tree.
  // 请求后继时随结构调整跟踪它，无后继或未请求时返回空引用。
  template <bool FORCE_MERGE = false>
  eagain_ifuture<Ref<tree_cursor_t>> erase(context_t, bool get_next);

  // 比较时将所有不指向实键的游标归在实键之后。
  std::strong_ordering compare_to(const tree_cursor_t&, value_magic_t) const;

  // public to Value

  /// Get the latest value_header_t pointer for read.
  // 取当前区间中的值头地址，布局或副本变化后应重新获取。
  const value_header_t* read_value_header(value_magic_t magic) const {
    assert(is_tracked());
    return cache.get_p_value_header(magic, position);
  }

  /// Prepare the node extent to be mutable and recorded.
  // 返回当前值的可写载荷与可空的增量记录器。
  std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  prepare_mutate_value_payload(context_t c) {
    assert(is_tracked());
    // 同一游标多次写入只记一次更新，新插入游标已预先置位。
    if (!is_mutated) {
      is_mutated = true;
      // 计数归入调用上下文的事务，和实际写入字节数无关。
      ++(c.t.get_onode_tree_stats().num_updates);
    }
    // 计数已完成仍须检查缓存是否因移位或复制而失效。
    return cache.prepare_mutate_value_payload(c, position);
  }

  /// Extends the size of value payload.
  // 载荷扩展量以字节计，当前叶实现会终止调用。
  eagain_ifuture<> extend_value(context_t, value_size_t);

  /// Trim and shrink the value payload.
  // 载荷缩减量以字节计，当前叶实现尚未支持。
  eagain_ifuture<> trim_value(context_t, value_size_t);

  // 创建无叶引用的占位游标，不能用作末尾插入位置。
  static Ref<tree_cursor_t> get_invalid() {
    Ref<tree_cursor_t> INVALID = new tree_cursor_t();
    return INVALID;
  }

 private:
  // create from insert
  // 新插入记录只有位置，首次取值时补齐缓存。
  tree_cursor_t(Ref<LeafNode>, const search_position_t&);
  // create from lookup
  // 查找路径可用已解出的键视图和值头初始化缓存。
  tree_cursor_t(Ref<LeafNode>, const search_position_t&,
                const key_view_t&, const value_header_t*);
  // lookup reaches the end, contain leaf node for further insert
  // 末尾游标保留叶，但不占用普通位置登记。
  tree_cursor_t(Ref<LeafNode>);
  // create an invalid tree_cursor_t
  // 默认构造只绑定缓存所观察的叶成员。
  tree_cursor_t() : cache{ref_leaf_node} {}

  // 位置引用跟随游标移动而改变，不能用作旧位置快照。
  const search_position_t& get_position() const { return position; }
  // 复制强引用，使调用方能在异步操作期间保留所属叶。
  Ref<LeafNode> get_leaf_node() const { return ref_leaf_node; }
  // 原登记移除后切换叶和位置，中间态允许延后校验。
  template <bool VALIDATE>
  void update_track(Ref<LeafNode>, const search_position_t&);
  // 同一叶内再次查到记录时刷新借用视图。
  void update_cache_same_node(const key_view_t&,
                              const value_header_t*) const;
  // 被删游标断开叶引用，调用者还需清除反向登记。
  void invalidate();

  // 为新建槽位创建已计入插入统计的游标。
  static Ref<tree_cursor_t> create_inserted(
      Ref<LeafNode> node, const search_position_t& pos) {
    return new tree_cursor_t(node, pos);
  }

  // 首次查到实际记录时登记带缓存的游标。
  static Ref<tree_cursor_t> create_tracked(
      Ref<LeafNode> node, const search_position_t& pos,
      const key_view_t& key, const value_header_t* p_header) {
    return new tree_cursor_t(node, pos, key, p_header);
  }

  // 以最右叶构造全树末尾哨兵。
  static Ref<tree_cursor_t> create_end(Ref<LeafNode> node) {
    return new tree_cursor_t(node);
  }

  /**
   * Reversed resource management (tree_cursor_t)
   *
   * tree_cursor_t holds a reference to the LeafNode, so the LeafNode will be
   * alive as long as any of it's cursors is still referenced by user.
   */
  // 强引用经叶和祖先保活本事务的树路径。
  Ref<LeafNode> ref_leaf_node;
  // 分阶段槽坐标由叶维护，普通位置和末尾哨兵共用此类型。
  search_position_t position;

  // account 1 update even if there are multiple updates to the same value
  // 标记本游标是否已计过更新或已按新插入处理。
  bool is_mutated = false;

  /** Cache
   *
   * Cached memory pointers or views which may be outdated due to
   * extent copy-on-write or asynchronous leaf node updates.
   */
  // 缓存只借用叶内存，按版本决定重取槽位或重定位指针。
  class Cache {
   public:
    // 绑定游标的叶引用成员，以跟随跨叶迁移。
    Cache(Ref<LeafNode>&);
    // 调试时从实际槽位复核版本和指针。
    void validate_is_latest(const search_position_t&) const;
    // 重新登记后即使版本号相同也必须整体刷新。
    void invalidate() { needs_update_all = true; }
    // 以同一版本的键和值头替换缓存，并撤销旧写视图。
    void update_all(const node_version_t&, const key_view_t&, const value_header_t*);
    // 取得与当前位置一致的键视图。
    const key_view_t& get_key_view(
        value_magic_t magic, const search_position_t& pos) {
      // 键段可能借用旧区间，返回前先检查版本。
      make_latest(magic, pos);
      return *key_view;
    }
    // 取得经过类型标记核对的值头。
    const value_header_t* get_p_value_header(
        value_magic_t magic, const search_position_t& pos) {
      // 写时复制可能只改变值头地址，亦须刷新。
      make_latest(magic, pos);
      return p_value_header;
    }
    // 首次写入时从节点可写区间截取本值的载荷。
    std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
    prepare_mutate_value_payload(context_t, const search_position_t&);

   private:
    // 布局未变时按新旧基址换算借用指针。
    void maybe_duplicate(const node_version_t&);
    // 按失效标记、布局序号和区间状态选择刷新方式。
    void make_latest(value_magic_t, const search_position_t&);

    // metadata about how cache is valid
    // 引用游标中的强引用成员，自身不额外持有旧叶。
    Ref<LeafNode>& ref_leaf_node;
    // 初始尚无快照，首次访问必须按槽位取值。
    bool needs_update_all = true;
    // 记录下面一组借用地址所对应的叶版本。
    node_version_t version;

    // cached key value info
    // 写时复制前的基址用于计算节点内的相对字节偏移。
    const char* p_node_base = nullptr;
    // 首次填充前为空，填充后各键段可能直接引用区间。
    std::optional<key_view_t> key_view;
    // 指向同一槽的值头，不能跨布局直接复用。
    const value_header_t* p_value_header = nullptr;

    // cached data-structures to update value payload
    // 尚未准备写入或缓存整体更新后，此载荷写视图为空。
    std::optional<NodeExtentMutable> value_payload_mut;
    // 借用区间记录器的值编码器，新鲜区间可直接写入而无需它。
    ValueDeltaRecorder* p_value_recorder = nullptr;
  };
  // 只读接口也可刷新视图，不改变游标代表的逻辑记录。
  mutable Cache cache;

  friend class LeafNode;
  friend class Node; // get_position(), get_leaf_node()
};

/**
 * Node
 *
 * An abstracted class for both InternalNode and LeafNode.
 *
 * Exposes public interfaces for Btree.
 */
// 公共节点把事务内的反向引用管理与具体字节布局分开。
class Node
  : public boost::intrusive_ref_counter<
           Node, boost::thread_unsafe_counter> {
 public:
  // public to Btree
  // 下界结果同时携带可继续操作的游标和分阶段匹配信息。
  struct search_result_t {
    // 空树或超过最大键时，下界落在全树末尾。
    bool is_end() const { return p_cursor->is_end(); }
    // 强引用保留从结果叶到根的访问路径。
    Ref<tree_cursor_t> p_cursor;
    // 未命中时仍保留具体匹配状态，供插入估算键开销。
    match_stat_t mstat;

    // 对外只暴露精确相等与不等两种判定。
    MatchKindBS match() const {
      assert(mstat >= MSTAT_MIN && mstat <= MSTAT_MAX);
      // 只有完整匹配才算已存在，部分前缀相同仍可插入。
      return (mstat == MSTAT_EQ ? MatchKindBS::EQ : MatchKindBS::NE);
    }

    // 调试时核对下界语义，失效游标不能作为搜索结果。
    void validate_input_key(const key_hobj_t& key, value_magic_t magic) const {
#ifndef NDEBUG
      if (match() == MatchKindBS::EQ) {
        assert(key == p_cursor->get_key_view(magic));
      } else {
        assert(match() == MatchKindBS::NE);
        if (p_cursor->is_tracked()) {
          assert(key < p_cursor->get_key_view(magic));
        } else if (p_cursor->is_end()) {
          // good
        } else {
          assert(p_cursor->is_invalid());
          ceph_abort_msg("impossible");
        }
      }
#endif
    }
  };

  // 析构时解除内存登记，节点区间另由事务路径退役。
  virtual ~Node();
  // 节点以对象地址登记，调用者只能转交引用。
  Node(const Node&) = delete;
  Node(Node&&) = delete;
  Node& operator=(const Node&) = delete;
  Node& operator=(Node&&) = delete;

  /**
   * level
   *
   * A positive value denotes the level (or height) of this node in tree.
   * 0 means LeafNode, positive means InternalNode.
   */
  // 层号从叶的零开始，根层号加一得到树深。
  level_t level() const;

  /**
   * lookup_smallest
   *
   * Returns a cursor pointing to the smallest key in the sub-tree formed by
   * this node.
   *
   * Returns an end cursor if it is an empty root node.
   */
  // 沿最左分支找最小键，空叶根返回末尾。
  virtual eagain_ifuture<Ref<tree_cursor_t>> lookup_smallest(context_t) = 0;

  /**
   * lookup_largest
   *
   * Returns a cursor pointing to the largest key in the sub-tree formed by
   * this node.
   *
   * Returns an end cursor if it is an empty root node.
   */
  // 从根沿层尾分支找最大键，空叶根返回末尾。
  virtual eagain_ifuture<Ref<tree_cursor_t>> lookup_largest(context_t) = 0;

  /**
   * lower_bound
   *
   * Returns a cursor pointing to the first element in the range [first, last)
   * of the sub-tree which does not compare less than the input key. The
   * result also denotes whether the pointed key is equal to the input key.
   *
   * Returns an end cursor with MatchKindBS::NE if:
   * - It is an empty root node;
   * - Or the input key is larger than all the keys in the sub-tree;
   */
  // 返回第一个不小于输入键的游标及其匹配状态。
  eagain_ifuture<search_result_t> lower_bound(context_t c, const key_hobj_t& key);

  /**
   * insert
   *
   * Try to insert a key-value pair into the sub-tree formed by this node.
   *
   * Returns a boolean denoting whether the insertion is successful:
   * - If true, the returned cursor points to the inserted element in tree;
   * - If false, the returned cursor points to the conflicting element in tree;
   */
  // 移交入口引用，返回游标和是否新建，重复键保留原值。
  eagain_ifuture<std::pair<Ref<tree_cursor_t>, bool>> insert(
      context_t, const key_hobj_t&, value_config_t, Ref<Node>&&);

  /**
   * erase
   *
   * Removes a key-value pair from the sub-tree formed by this node.
   *
   * Returns the number of erased key-value pairs (0 or 1).
   */
  // 仅精确命中才删除，返回零或一。
  eagain_ifuture<std::size_t> erase(context_t, const key_hobj_t&, Ref<Node>&&);

  /// Recursively collects the statistics of the sub-tree formed by this node
  eagain_ifuture<tree_stats_t> get_tree_stats(context_t);

  /// Returns an ostream containing a dump of all the elements in the node.
  std::ostream& dump(std::ostream&) const;

  /// Returns an ostream containing an one-line summary of this node.
  std::ostream& dump_brief(std::ostream&) const;

  /// Print the node name
  const std::string& get_name() const;

  /// Initializes the tree by allocating an empty root node.
  // 建立并登记一棵以空叶为根的树。
  static eagain_ifuture<> mkfs(context_t, RootNodeTracker&);

  /// Loads the tree root. Returns null if the tree does not exist, see
  /// NodeExtentManager::get_super().
  // 从事务的根元数据装载节点，树不存在时允许空结果。
  static eagain_ifuture<Ref<Node>> load_root(context_t, RootNodeTracker&);

  // Only for unit test purposes.
  void test_make_destructable(context_t, NodeExtentMutable&, Super::URef&&);
  virtual eagain_ifuture<> test_clone_root(context_t, RootNodeTracker&) const = 0;

 protected:
  virtual eagain_ifuture<> test_clone_non_root(context_t, Ref<InternalNode>) const {
    ceph_abort_msg("impossible path");
  }
  // 下降时共享分阶段匹配历史，叶端生成最终结果。
  virtual eagain_ifuture<search_result_t> lower_bound_tracked(
      context_t, const key_hobj_t&, MatchHistory&) = 0;
  virtual eagain_ifuture<> do_get_tree_stats(context_t, tree_stats_t&) = 0;

  // 判断是否还登记着子节点或游标，退役前必须全部移走。
  virtual bool is_tracking() const = 0;

  // 将右侧活动对象按合并阶段及原左末项坐标迁入本节点。
  virtual void track_merge(Ref<Node>, match_stage_t, search_position_t&) = 0;

 protected:
  // 接管布局实现，父关系由装载或插入流程另行建立。
  Node(NodeImplURef&&);

  // 已挂接的节点只能由 Super 或直接父节点之一跟踪。
  bool is_tracked() const {
    assert(!(super && _parent_info.has_value()));
    return (super || _parent_info.has_value());
  }

  // 已挂接且没有父信息的节点才是根。
  bool is_root() const {
    assert(is_tracked());
    return !_parent_info.has_value();
  }

  // as root
  // 写入根逻辑地址并把当前节点登记为事务根。
  void make_root(context_t c, Super::URef&& _super);
  // 初次建树要求 Super 尚无根地址。
  void make_root_new(context_t c, Super::URef&& _super) {
    assert(_super->get_root_laddr() == L_ADDR_NULL);
    make_root(c, std::move(_super));
  }
  // 换根前核对旧根地址，防止交接对象不匹配。
  void make_root_from(context_t c, Super::URef&& _super, laddr_t from_addr) {
    assert(_super->get_root_laddr() == from_addr);
    make_root(c, std::move(_super));
  }
  // 已有根地址正确时仅建立内存跟踪。
  void as_root(Super::URef&& _super);
  // 分裂根之前创建更高一层的内部根。
  eagain_ifuture<> upgrade_root(context_t, laddr_hint_t);

  // 解除根登记并转移 Super 所有权。
  Super::URef deref_super();

  // as child/non-root
  // 挂接到指定父槽，索引暂时过期时可推迟一致性检查。
  template <bool VALIDATE = true>
  void as_child(const search_position_t&, Ref<InternalNode>);

  // 子节点记录反向路径，父表只保存借用指针。
  struct parent_info_t {
    // 本节点在父布局中的坐标，末尾表示无键尾子。
    search_position_t position;
    // 强引用使父节点至少存活到子节点解除关系。
    Ref<InternalNode> ptr;
  };
  // 仅在父关系有效期间借用，解除关系会销毁该对象。
  const parent_info_t& parent_info() const { return *_parent_info; }

  // 注销父表项、清空父信息并返回父引用。
  Ref<InternalNode> deref_parent();

  // 让父层接收左右子节点，布尔值指示右侧上界是否待修。
  eagain_ifuture<> apply_split_to_parent(context_t, Ref<Node>&&, Ref<Node>&&, bool);
  // 非层尾子树耗尽后从父层继续查找后继。
  eagain_ifuture<Ref<tree_cursor_t>> get_next_cursor_from_parent(context_t);
  // 检查同父邻居能否容纳合并结果，必要时同步修键。
  template <bool FORCE_MERGE = false>
  eagain_ifuture<> try_merge_adjacent(context_t, bool, Ref<Node>&&);
  // 删除无下级引用的非根节点并递归调整父层。
  eagain_ifuture<> erase_node(context_t, Ref<Node>&&);
  // 子树最大键改变时请求父层重插索引，可附带降根检查。
  template <bool FORCE_MERGE = false>
  eagain_ifuture<> fix_parent_index(context_t, Ref<Node>&&, bool);
  // 为跨区间合并取得可整块写入的目标，逻辑地址可能变化。
  eagain_ifuture<NodeExtentMutable> rebuild_extent(context_t);
  // 消费已摘除节点的最后一个引用，等待事务内区间移除。
  eagain_ifuture<> retire(context_t, Ref<Node>&&);
  // 将最右侧幸存节点改为层尾，内部末子改用无键地址。
  void make_tail(context_t);

 private:
  /**
   * Reversed resource management (Node)
   *
   * Root Node holds a reference to its parent Super class, so its parent
   * will be alive as long as this root node is alive.
   *
   * None-root Node holds a reference to its parent Node, so its parent will
   * be alive as long as any of it's children is alive.
   */
  // as root
  // 只有根持有 Super，换根时随登记关系转移。
  Super::URef super;
  // as child/non-root
  // 非根通过可选父信息维持向上引用，解除时重置。
  std::optional<parent_info_t> _parent_info;

 private:
  // 按事务逻辑地址读区间，并核验预期的层尾属性。
  static eagain_ifuture<Ref<Node>> load(context_t, laddr_t, bool expect_is_level_tail);

  // 独占解释节点字节布局的实现，派生类另存借用指针。
  NodeImplURef impl;
  friend class InternalNode;
};
inline std::ostream& operator<<(std::ostream& os, const Node& node) {
  return node.dump_brief(os);
}

/**
 * InternalNode
 *
 * A concrete implementation of Node class that represents an internal tree
 * node. Its level is always positive and its values are logical block
 * addresses to its child nodes. An internal node cannot be empty.
 */
// 内部节点以普通槽的最大键和层尾额外地址路由到下层。
class InternalNode final : public Node {
 public:
  // public to Node
  // 两个参数指向同一实现，所有权交给基类。
  InternalNode(InternalNodeImpl*, NodeImplURef&&);
  // 孩子会保活父节点，故析构时反向表必须为空。
  ~InternalNode() override { assert(tracked_child_nodes.empty()); }
  // 禁止改变已登记内部节点的对象地址。
  InternalNode(const InternalNode&) = delete;
  InternalNode(InternalNode&&) = delete;
  InternalNode& operator=(const InternalNode&) = delete;
  InternalNode& operator=(InternalNode&&) = delete;

  // 给定刚遍历完的子槽，查找下一棵子树的最小键。
  eagain_ifuture<Ref<tree_cursor_t>> get_next_cursor(context_t, const search_position_t&);

  // 右半接管原槽，左半以新分隔键插入，必要时继续分裂。
  eagain_ifuture<> apply_child_split(context_t, Ref<Node>&& left, Ref<Node>&& right, bool);

  // 登记已持有本父节点的子对象，允许修键过程推迟校验。
  template <bool VALIDATE>
  void do_track_child(Node& child) {
    // 正常挂接前核对层号、地址和分隔键。
    if constexpr (VALIDATE) {
      validate_child(child);
    }
    // 以子节点保存的父坐标为唯一索引，不增加子引用计数。
    auto& child_pos = child.parent_info().position;
    assert(tracked_child_nodes.find(child_pos) == tracked_child_nodes.end());
    tracked_child_nodes[child_pos] = &child;
  }

  // 在子节点清空父信息前删除借用指针。
  void do_untrack_child(const Node& child) {
    // 先核对对象身份，避免误删已占用同一位置的其他节点。
    assert(check_is_tracking(child));
    auto& child_pos = child.parent_info().position;
    [[maybe_unused]] auto removed = tracked_child_nodes.erase(child_pos);
    assert(removed);
  }

  // 位置命中且对象地址一致才表示正在跟踪这个孩子。
  bool check_is_tracking(const Node& child) const {
    auto& child_pos = child.parent_info().position;
    auto found = tracked_child_nodes.find(child_pos);
    if (found != tracked_child_nodes.end() && found->second == &child) {
      // 反向命中时子节点也应持有当前父节点。
      assert(child.parent_info().ptr == this);
      return true;
    } else {
      return false;
    }
  }

  // 返回同父的直接左右邻居，任一侧均可能为空。
  eagain_ifuture<std::pair<Ref<Node>, Ref<Node>>> get_child_peers(
      context_t, const search_position_t&);

  // 删除整个子映射，必要时切换层尾、递归合并或降根。
  eagain_ifuture<> erase_child(context_t, Ref<Node>&&);

  // 用当前子树最大键重建分隔项，长度变化可能导致分裂。
  template <bool FORCE_MERGE = false>
  eagain_ifuture<> fix_index(context_t, Ref<Node>&&, bool);

  // 合并后保留右槽的边界并改指左节点，再删除旧左槽。
  template <bool FORCE_MERGE = false>
  eagain_ifuture<> apply_children_merge(
      context_t, Ref<Node>&& left, laddr_t, Ref<Node>&& right, bool update_index);

  // 同时验证布局映射和内存表中登记的对象身份。
  void validate_child_tracked(const Node& child) const {
    validate_child(child);
    assert(tracked_child_nodes.find(child.parent_info().position) !=
           tracked_child_nodes.end());
    assert(tracked_child_nodes.find(child.parent_info().position)->second == &child);
  }

  // 修键前只允许索引键过期，地址与父关系仍须一致。
  void validate_child_inconsistent(const Node& child) const;

  // 批量移位结束后复核所有已加载子项。
  void validate_tracked_children() const {
#ifndef NDEBUG
    for (auto& kv : tracked_child_nodes) {
      assert(kv.first == kv.second->parent_info().position);
      validate_child(*kv.second);
    }
#endif
  }

  // 将已跟踪的原末项位置改成无键尾位置。
  void track_make_tail(const search_position_t&);

  // 在旧根之上分配新根，并用旧根地址初始化尾指针。
  static eagain_ifuture<Ref<InternalNode>> allocate_root(
      context_t, laddr_hint_t, level_t, laddr_t, Super::URef&&);

 protected:
  // 从首槽进入最左子树。
  eagain_ifuture<Ref<tree_cursor_t>> lookup_smallest(context_t) override;
  // 仅适用于层尾内部节点，沿尾子继续下降。
  eagain_ifuture<Ref<tree_cursor_t>> lookup_largest(context_t) override;
  // 根据键下界选择子地址并延续匹配历史。
  eagain_ifuture<search_result_t> lower_bound_tracked(
      context_t, const key_hobj_t&, MatchHistory&) override;
  eagain_ifuture<> do_get_tree_stats(context_t, tree_stats_t&) override;
  // 只统计当前仍在内存中受跟踪的孩子。
  bool is_tracking() const override {
     return !tracked_child_nodes.empty();
  }
  // 按阶段偏移迁移右侧子项，尾指针单独迁移。
  void track_merge(Ref<Node>, match_stage_t, search_position_t&) override;

  eagain_ifuture<> test_clone_root(context_t, RootNodeTracker&) const override;

 private:
  // 根只剩尾子时下移根入口并退役旧根。
  eagain_ifuture<> try_downgrade_root(context_t, Ref<Node>&&);

  // 空结果表示原节点已容纳新索引，否则返回待上报的右节点。
  eagain_ifuture<Ref<InternalNode>> insert_or_split(
      context_t, const search_position_t&, const key_view_t&, Ref<Node>,
      // 可选的旧键子项仍要跟踪，待结构调整完再修其上界。
      Ref<Node> outdated_child=nullptr);

  // XXX: extract a common tracker for InternalNode to track Node,
  // and LeafNode to track tree_cursor_t.
  // 按槽位复用活动子对象，未命中时按逻辑地址读入。
  eagain_ifuture<Ref<Node>> get_or_track_child(context_t, const search_position_t&, laddr_t);
  // 后移同一阶段范围内的旧登记，再挂接新孩子。
  template <bool VALIDATE = true>
  void track_insert(
      const search_position_t&, match_stage_t, Ref<Node>, Ref<Node> nxt_child = nullptr);
  // 保留原槽位置并切换子对象，允许新子上界暂时过期。
  void replace_track(Ref<Node> new_child, Ref<Node> old_child, bool);
  // 将分界及其右侧的登记换算成右节点局部位置。
  void track_split(const search_position_t&, Ref<InternalNode>);
  // 被删子项已摘除后，前移同组其余子项。
  template <bool VALIDATE = true>
  void track_erase(const search_position_t&, match_stage_t);
  // 核对子层号、父槽地址和非尾子树的最大键。
  void validate_child(const Node& child) const;

  // 新分配内部节点与初始写视图成对交付。
  struct fresh_node_t {
    // 节点强引用维持新分配区间的生命周期。
    Ref<InternalNode> node;
    // 写视图供填充尾地址或接收分裂出的索引。
    NodeExtentMutable mut;
    // 向通用布局调用方提供基类引用和相同的写视图。
    std::pair<Ref<Node>, NodeExtentMutable> make_pair() {
      return std::make_pair(Ref<Node>(node), mut);
    }
  };
  // 按分配提示、字段类型、层尾属性及层号创建内部节点。
  static eagain_ifuture<fresh_node_t> allocate(context_t, laddr_hint_t, field_type_t, bool, level_t);

 private:
  /**
   * Reversed resource management (InternalNode)
   *
   * InteralNode keeps track of its child nodes which are still alive in
   * memory, and their positions will be updated throughout
   * insert/split/delete/merge operations of this node.
   */
  // XXX: leverage intrusive data structure to control memory overhead
  // 按父槽索引活动子对象，借用指针避免与子持父的强引用成环。
  std::map<search_position_t, Node*> tracked_child_nodes;
  // 借用基类独占的内部布局实现。
  InternalNodeImpl* impl;
};

/**
 * LeafNode
 *
 * A concrete implementation of Node class that represents a leaf tree node.
 * Its level is always 0. A leaf node can only be empty if it is root.
 */
// 叶节点负责实键值及其共享游标，只有叶根允许为空。
class LeafNode final : public Node {
 public:
  // public to tree_cursor_t
  // 游标强引用保活叶，析构时普通游标应已全部注销。
  ~LeafNode() override { assert(tracked_cursors.empty()); }
  // 叶对象地址须与游标所持引用一致，禁止复制移动。
  LeafNode(const LeafNode&) = delete;
  LeafNode(LeafNode&&) = delete;
  LeafNode& operator=(const LeafNode&) = delete;
  LeafNode& operator=(LeafNode&&) = delete;

  // 判断局部末尾能否直接解释为全树末尾。
  bool is_level_tail() const;
  // 提供布局序号和区间状态供游标检查缓存。
  node_version_t get_version() const;
  // 返回当前节点只读字节基址。
  const char* read() const;
  // 返回整个节点区间的字节长度，供检查指针范围。
  extent_len_t get_node_size() const;
  // 按普通槽坐标取得借用的键视图和值头指针。
  std::tuple<key_view_t, const value_header_t*> get_kv(const search_position_t&) const;
  // 查找本叶或后续叶的下一项，遍历结束返回末尾游标。
  eagain_ifuture<Ref<tree_cursor_t>> get_next_cursor(context_t, const search_position_t&);

  /**
   * erase
   *
   * Removes a key-value pair from the position.
   *
   * If get_next is true, returns the cursor pointing to the next key-value
   * pair that followed the erased element, which can be nullptr if is end.
   */
  // 可先取后继再删除，删除接口以空引用表示无后继。
  template <bool FORCE_MERGE>
  eagain_ifuture<Ref<tree_cursor_t>> erase(
      context_t, const search_position_t&, bool get_next);

  // 按普通槽位登记唯一游标，分裂过渡期可延后校验。
  template <bool VALIDATE>
  void do_track_cursor(tree_cursor_t& cursor) {
    // 最终位置已确定时核对游标与槽中键值。
    if constexpr (VALIDATE) {
      validate_cursor(cursor);
    }
    // 叶只借用游标地址，不能覆盖同一槽位已有的登记。
    auto& cursor_pos = cursor.get_position();
    assert(tracked_cursors.find(cursor_pos) == tracked_cursors.end());
    tracked_cursors.emplace(cursor_pos, &cursor);
  }
  // 最后一个游标引用释放时清除叶表中的借用指针。
  void do_untrack_cursor(const tree_cursor_t& cursor) {
    // 注销前检查该游标仍能读到当前槽。
    validate_cursor(cursor);
    auto& cursor_pos = cursor.get_position();
    // 只有登记对象完全相同才允许按位置移除。
    assert(check_is_tracking(cursor));
    [[maybe_unused]] auto removed = tracked_cursors.erase(cursor_pos);
    assert(removed);
  }
  // 检查当前槽位是否仍登记指定游标对象。
  bool check_is_tracking(const tree_cursor_t& cursor) const {
    auto& cursor_pos = cursor.get_position();
    auto found = tracked_cursors.find(cursor_pos);
    // 移位期间原位置可能已归其他游标，须同时比较对象地址。
    if (found != tracked_cursors.end() && found->second == &cursor) {
      assert(cursor.ref_leaf_node == this);
      return true;
    } else {
      return false;
    }
  }

  // 按字节扩展指定值，当前实现尚未支持。
  eagain_ifuture<> extend_value(context_t, const search_position_t&, value_size_t);
  // 按字节裁减指定值，当前实现尚未支持。
  eagain_ifuture<> trim_value(context_t, const search_position_t&, value_size_t);

  // 提供节点级写视图和可选记录器，值范围由游标截取。
  std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  prepare_mutate_value_payload(context_t);

 protected:
  // 非空叶读取首槽，空根返回末尾。
  eagain_ifuture<Ref<tree_cursor_t>> lookup_smallest(context_t) override;
  // 非空叶读取末槽，空根返回末尾。
  eagain_ifuture<Ref<tree_cursor_t>> lookup_largest(context_t) override;
  // 在叶内完成分阶段查找并返回实际匹配状态。
  eagain_ifuture<search_result_t> lower_bound_tracked(
      context_t, const key_hobj_t&, MatchHistory&) override;
  eagain_ifuture<> do_get_tree_stats(context_t, tree_stats_t&) override;
  // 有普通游标登记时不能退役整叶。
  bool is_tracking() const override {
    return !tracked_cursors.empty();
  }
  // 将右叶已有游标逐批重新绑定到合并后的左叶。
  void track_merge(Ref<Node>, match_stage_t, search_position_t&) override;

  eagain_ifuture<> test_clone_root(context_t, RootNodeTracker&) const override;

 private:
  // 接管叶布局并保留派生类型的访问指针。
  LeafNode(LeafNodeImpl*, NodeImplURef&&);
  // 用下界位置及匹配信息插入未命中的键，必要时分裂。
  eagain_ifuture<Ref<tree_cursor_t>> insert_value(
      context_t, const key_hobj_t&, value_config_t,
      const search_position_t&, const MatchHistory&,
      match_stat_t mstat);
  // 创建尚无任何记录的初始叶根并登记事务根地址。
  static eagain_ifuture<Ref<LeafNode>> allocate_root(context_t, RootNodeTracker&);
  friend class Node;

 private:
  // XXX: extract a common tracker for InternalNode to track Node,
  // and LeafNode to track tree_cursor_t.
  // 同一位置重复查找时返回同一个游标并刷新缓存。
  Ref<tree_cursor_t> get_or_track_cursor(
      const search_position_t&, const key_view_t&, const value_header_t*);
  // 按插入阶段后移旧游标，返回新记录的游标。
  Ref<tree_cursor_t> track_insert(
      const search_position_t&, match_stage_t, const value_header_t*);
  // 按分界将后半游标及其叶引用转交右叶。
  void track_split(const search_position_t&, Ref<LeafNode>);
  // 使被删游标失效并前移受影响的后继。
  void track_erase(const search_position_t&, match_stage_t);
  // 在结构调整稳定后复核所有活动游标的位置和内容。
  void validate_tracked_cursors() const {
#ifndef NDEBUG
    for (auto& kv : tracked_cursors) {
      assert(kv.first == kv.second->get_position());
      validate_cursor(*kv.second);
    }
#endif
  }
  // 校验游标归属、区间有效性及实际槽位的键值。
  void validate_cursor(const tree_cursor_t& cursor) const;
  // invalidate p_value pointers in tree_cursor_t
  // 布局一变即推进版本，让未移位的游标也能发现地址失效。
  void on_layout_change() { ++layout_version; }

  // 新叶和初始化所需的写视图一起返回。
  struct fresh_node_t {
    // 强引用保活将要填充的叶区间。
    Ref<LeafNode> node;
    // 写视图直接指向新鲜区间，供分裂时写入右半。
    NodeExtentMutable mut;
    // 将叶引用提升为通用节点引用并保留写视图。
    std::pair<Ref<Node>, NodeExtentMutable> make_pair() {
      return std::make_pair(Ref<Node>(node), mut);
    }
  };
  // 按字段布局和层尾标记创建零层节点。
  static eagain_ifuture<fresh_node_t> allocate(context_t, laddr_hint_t, field_type_t, bool);

 private:
  /**
   * Reversed resource management (LeafNode)
   *
   * LeafNode keeps track of the referencing cursors which are still alive in
   * memory, and their positions will be updated throughout
   * insert/split/delete/merge operations of this node.
   */
  // XXX: leverage intrusive data structure to control memory overhead
  // 仅登记普通记录的活动游标，位置有序便于成批调整。
  std::map<search_position_t, tree_cursor_t*> tracked_cursors;
  // 叶专用访问指针借用基类所持实现。
  LeafNodeImpl* impl;
  // 新叶从零开始计数，区间复制但布局不变时无需递增。
  layout_version_t layout_version = 0;
};

// Provide intrusive_ptr ADL functions for Node hierarchy.
// boost::intrusive_ref_counter defines them in boost::sp_adl_block,
// which is not reachable by ADL when these types are in crimson::os::seastore::onode.
// 游标引用增加时使用游标自身的非线程安全计数。
inline void intrusive_ptr_add_ref(const tree_cursor_t* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_add_ref(
    static_cast<const boost::intrusive_ref_counter<
      tree_cursor_t, boost::thread_unsafe_counter>*>(p));
}
// 最后一个游标引用释放时触发注销和叶引用释放。
inline void intrusive_ptr_release(const tree_cursor_t* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_release(
    static_cast<const boost::intrusive_ref_counter<
      tree_cursor_t, boost::thread_unsafe_counter>*>(p));
}

// 节点层次共用基类中的侵入式引用计数。
inline void intrusive_ptr_add_ref(const Node* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_add_ref(
    static_cast<const boost::intrusive_ref_counter<
      Node, boost::thread_unsafe_counter>*>(p));
}
// 最后一个节点引用释放时经虚析构解除跟踪。
inline void intrusive_ptr_release(const Node* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_release(
    static_cast<const boost::intrusive_ref_counter<
      Node, boost::thread_unsafe_counter>*>(p));
}

// 内部节点引用增加也记在同一个基类计数中。
inline void intrusive_ptr_add_ref(const InternalNode* p) noexcept {
  intrusive_ptr_add_ref(static_cast<const Node*>(p));
}
// 通过基类释放，避免分开计算派生和基类引用。
inline void intrusive_ptr_release(const InternalNode* p) noexcept {
  intrusive_ptr_release(static_cast<const Node*>(p));
}

// 叶引用与通用节点引用共同保活同一对象。
inline void intrusive_ptr_add_ref(const LeafNode* p) noexcept {
  intrusive_ptr_add_ref(static_cast<const Node*>(p));
}
// 游标放下叶引用时也经基类计数决定是否析构。
inline void intrusive_ptr_release(const LeafNode* p) noexcept {
  intrusive_ptr_release(static_cast<const Node*>(p));
}

}
