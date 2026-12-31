// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string.h>

#include "include/buffer.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/omap_manager/btree/string_kv_node_layout.h"
#include "crimson/os/seastore/omap_manager/btree/omap_types.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node.h"

namespace crimson::os::seastore::omap_manager {

// 返回指定树类型的叶区间字节数，分配首根和读取叶时须一致。
extent_len_t get_leaf_size(omap_type_t type);

/**
 * OMapInnerNode
 *
 * Abstracts operations on and layout of internal nodes for the
 * omap Tree.
 *
 * Layout (4k):
 *   num_entries:   meta    :    keys    :  values  :
 */

// 内部节点既管理下层指针，也可能作为非根节点被上层引用。
struct OMapInnerNode
  : OMapNode,
    StringKVInnerNodeLayout,
    ParentNode<OMapInnerNode, std::string>,
    ChildNode<OMapInnerNode, OMapInnerNode, std::string> {
  // 强引用用于在异步分配和结构调整之间保留内部节点。
  using OMapInnerNodeRef = TCachedExtentRef<OMapInnerNode>;
  // 查找使用只读槽位，修改时需在可写版本上重新定位。
  using internal_const_iterator_t = const_iterator;
  using internal_iterator_t = iterator;
  // 父侧维护子槽数组，子侧维护自身到上层节点的跟踪关系。
  using parent_node_t = ParentNode<OMapInnerNode, std::string>;
  using base_child_t = BaseChildNode<OMapInnerNode, std::string>;
  using child_node_t = ChildNode<OMapInnerNode, OMapInnerNode, std::string>;
  // 子指针数组按一百二十八个槽向上取整扩容。
  static constexpr uint32_t CHILD_VEC_UNIT = 128;

  // 接管完整缓冲区后直接让路由布局指向其中的字节。
  explicit OMapInnerNode(ceph::bufferptr &&ptr)
    : OMapNode(std::move(ptr)),
      StringKVInnerNodeLayout(get_bptr().c_str()),
      parent_node_t(0) {
    // 根据布局记录的项数为内存中的子指针预留位置。
    this->parent_node_t::sync_children_capacity();
  }
  // Must be identical with OMapInnerNode(ptr) after on_fully_loaded()
  // 只有长度时先使用空布局指针，待读全后再绑定。
  explicit OMapInnerNode(extent_len_t length)
    : OMapNode(length),
      StringKVInnerNodeLayout(nullptr),
      parent_node_t(0) {}
  // 复制版本必须把布局重新绑定到副本自己的缓冲区。
  OMapInnerNode(const OMapInnerNode &rhs)
    : OMapNode(rhs),
      StringKVInnerNodeLayout(get_bptr().c_str()),
      parent_node_t(0) {
    // 按复制后的项数准备槽位，子引用另由版本替换路径接管。
    this->parent_node_t::sync_children_capacity();
  }

  // 使父节点的通用遍历从首个路由槽开始。
  iterator begin() {
    return iter_begin();
  }

  // 尾迭代器指向最后一个有效槽之后。
  iterator end() {
    return iter_end();
  }

  // 重写内部区间时登记旧节点与新副本的关系。
  void do_on_rewrite(Transaction &t, LogicalCachedExtent &extent) final {
    auto &ext = static_cast<OMapInnerNode&>(extent);
    // 由父侧区分稳定源和正在修改的源，后者还有待迁移的子指针。
    this->parent_node_t::on_rewrite(t, ext);
    // 对齐新布局所需的槽容量，避免沿用不足的数组。
    this->sync_children_capacity();
    // During rewriting, an omap node may not be seen by users yet.
    // If it becomes seen upon commiting, we need to fix the rewritting
    // extent in prepare_commit().
    // 已经被用户路径访问过的节点才有可继承的键域。
    if (likely(is_seen_by_users())) {
      assert(ext.is_seen_by_users());
      // 从旧区间恢复边界，完整范围也会带回根身份。
      init_range(ext.get_begin(), ext.get_end());
    }
  }

  // 在提交准备阶段补齐重写开始后才建立的树链接。
  void prepare_commit(Transaction &t) final {
    // a rewritten node replaces its prior in the cache, so it takes over
    // the prior's parent tracker (and children) as well
    // 未经用户访问的副本应来自重写，不能假定已有父节点。
    if (unlikely(!is_seen_by_users())) {
      ceph_assert(is_rewrite());
      // 重新检查旧版本，覆盖重写期间用户首次访问的情形。
      auto &prior = *get_prior_instance()->template cast<OMapInnerNode>();
      // 旧版本仍未挂入用户树时，没有可移交的树关系。
      if (!prior.is_seen_by_users()) {
	return;
      }
      // Here the prior that becomes seen after do_on_rewrite(),
      // we need to initialize the rewritting extent accordingly.
      // 旧版本已被访问，先同步可见标记和路由范围。
      set_seen_by_users();
      init_range(prior.get_begin(), prior.get_end());
    }
    // 新节点从重写前版本或分裂合并的稳定来源接管孩子。
    this->parent_node_t::prepare_commit();
    // 重写还要处理本节点作为孩子时的上行关系。
    if (is_rewrite()) {
      auto &prior = *get_prior_instance()->template cast<OMapInnerNode>();
      assert(prior.is_seen_by_users());
      // Chances are that this transaction is in parallel with another
      // user transaction that set the prior's root to true, so we need
      // to do this.
      // 以提交前旧版本的最新身份为准，期间它可能已升为根。
      set_root(prior.is_btree_root());
      // 只有非根节点需要指向父槽的跟踪器。
      if (!is_btree_root()) {
	assert(prior.base_child_t::has_parent_tracker());
	assert(prior.is_seen_by_users());
	// unlike fixed-kv nodes, rewriting child nodes of the omap tree
	// won't affect parent nodes, so we have to manually take prior
	// instances' parent trackers here.
	// 重写不修改父布局，须在这里主动接过旧版本的父关系。
	this->child_node_t::take_parent_from_prior();
      }
    }
  }

  // 普通写入替换旧版本时同时修复上下两侧的链接。
  void do_on_replace_prior(Transaction &t) final {
    // 重写事务的关系交接有独立路径，避免重复接管。
    if (is_rewrite_transaction(t.get_src())) {
      return;
    }
    // 先接回旧版本管理的孩子，再处理自身的父槽。
    this->parent_node_t::on_replace_prior();
    // 根由逻辑地址定位，无需向上更新父指针。
    if (!this->is_btree_root()) {
      [[maybe_unused]] auto &prior =
        *get_prior_instance()->template cast<OMapInnerNode>();
      assert(prior.base_child_t::has_parent_tracker());
      // 让父槽改指向替换后的内部节点。
      this->child_node_t::on_replace_prior();
    }
  }

  // 区间失效时通知子节点基类清理上行链接。
  void lcn_on_invalidated(Transaction &t) final {
    this->child_node_t::on_invalidated();
  }

  // 初次写入时检查节点最终是否成为树根。
  void on_initial_write() final {
    if (this->is_btree_root()) {
      //TODO: should involve RootChildNode
      // 根不应保留作为普通子节点时的父跟踪器。
      this->child_node_t::reset_parent_tracker();
    }
  }

  // 将布局选出的分裂位置转换为子指针数组的槽下标。
  btreenode_pos_t get_node_split_pivot() const {
    return this->get_split_pivot().get_offset();
  }

  // 从内部块头取深度，决定下一层采用哪种布局。
  omap_node_meta_t get_node_meta() const final { return get_meta(); }
  // 内部项只额外存变长键和定长描述，不计用户值的长度。
  bool extent_will_overflow(size_t ksize, std::optional<size_t> vsize) const {
    return is_overflow(ksize);
  }
  // 右节点全部已用字节能放入本块空闲区才可合并。
  bool can_merge(OMapNodeRef right) const {
    return !is_overflow(*right->cast<OMapInnerNode>());
  }
  // 用布局的半容量阈值判断是否应请求父层修复。
  bool extent_is_below_min() const { return below_min(); }
  // 路由项数也是可下探的孩子数。
  uint32_t get_node_size() { return get_size(); }

  // 完整读取结束后才把原先为空的布局指针指向块内容。
  void on_fully_loaded() final {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 读到干净节点后按头部项数建立子槽容量。
  void on_clean_read() final {
    this->sync_children_capacity();
  }

  // 为事务复制可写版本，源上不应残留待编码的增量。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    assert(delta_buffer.empty());
    return CachedExtentRef(new OMapInnerNode(*this));
  }

  // 暂存本次修改对路由表的操作，供构造日志记录时编码。
  delta_inner_buffer_t delta_buffer;
  // 只有带变更的版本需要收集增量，空指针让布局只改节点内容。
  delta_inner_buffer_t *maybe_get_delta_buffer() {
    return has_mutation() ? &delta_buffer : nullptr;
  }

  // 按键选择唯一子树，转交点查结果。
  get_value_ret get_value(omap_context_t oc, std::string key) final;

  // 子层分裂时在当前层补路由，空间不足则继续向上传递。
  insert_ret insert(
    omap_context_t oc,
    std::string key,
    ceph::bufferlist value) final;

  // 单个分隔键和逻辑地址的预算最多占可用容量四分之一。
  bool exceeds_max_kv_limit(
    const std::string &key,
    const ceph::bufferlist &value) const final {
    return (key.length() + sizeof(laddr_le_t)) > (capacity() / 4);
  }

  // 删除后由当前层为欠满孩子寻找相邻节点。
  rm_key_ret rm_key(
    omap_context_t oc,
    std::string key) final;

  // 按共享起点下探，返回时协助定位跨叶删除的后继。
  rm_key_range_ret rm_key_range(
    omap_context_t oc,
    key_range_t &key_range) final;

  // 依次进入子树，回调停止时不再打开后续孩子。
  iterate_ret iterate(
    omap_context_t oc,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback) final;

  // 只向首尾子树传入对应边界，并扣除已有结果条数。
  list_ret list(
    omap_context_t oc,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    omap_list_config_t config) final;

  // 按后代在先的顺序解除子树映射引用。
  clear_ret clear(omap_context_t oc) final;

  // 分裂异步返回两个内部节点以及右侧的起始键。
  using split_children_iertr = base_iertr;
  using split_children_ret = split_children_iertr::future
          <std::tuple<OMapInnerNodeRef, OMapInnerNodeRef, std::string>>;
  // 把原有路由和子槽按同一个分界拆到新块。
  split_children_ret make_split_children(omap_context_t oc);

  // 将相邻内部节点的路由及子指针汇入一个替代块。
  full_merge_ret make_full_merge(
    omap_context_t oc, OMapNodeRef right) final;

  // 依照拼接后的槽下标重新分配两个内部节点的内容。
  make_balanced_ret make_balanced(
    omap_context_t oc, OMapNodeRef right, uint32_t pivot_idx) final;

  // 父层容不下新增路由时返回可继续向上传递的结构状态。
  using make_split_insert_iertr = base_iertr; 
  using make_split_insert_ret = make_split_insert_iertr::future<mutation_result_t>;
  // 先拆当前节点，再把待插入的孩子接到分隔键对应的一侧。
  make_split_insert_ret make_split_insert(
    omap_context_t oc, internal_const_iterator_t iter,
    std::string key, OMapNodeRef &node);

  // 修复欠满孩子后，父节点自身也可能需要继续调整。
  using merge_entry_iertr = base_iertr;
  using merge_entry_ret = merge_entry_iertr::future<mutation_result_t>;
  // 根据兄弟合计占用选择完全合并或重平衡。
  merge_entry_ret merge_entry(
    omap_context_t oc,
    internal_const_iterator_t iter, OMapNodeRef entry);

  // 接收子层分裂的接口与插入共享尺寸错误类型。
  using handle_split_iertr = base_iertr::extend<
    crimson::ct_error::value_too_large>;
  using handle_split_ret = handle_split_iertr::future<mutation_result_t>;
  // 原槽改指左节点，右节点另占一个新槽。
  handle_split_ret handle_split(
    omap_context_t oc, internal_const_iterator_t iter,
    mutation_result_t mresult);

  std::ostream &print_detail_l(std::ostream &out) const final;

  // 区间类型标识供缓存区分内部布局与叶布局。
  static constexpr extent_types_t TYPE = extent_types_t::OMAP_INNER;
  // 通过缓存基类也能取得具体的内部节点类型。
  extent_types_t get_type() const final {
    return TYPE;
  }

  // 提取待写入日志的路由操作序列，空序列返回空缓冲区。
  ceph::bufferlist get_delta() final {
    ceph::bufferlist bl;
    // 有操作时先编码，再清空已交出的增量。
    if (!delta_buffer.empty()) {
      encode(delta_buffer, bl);
      delta_buffer.clear();
    }
    return bl;
  }

  // 重放非空路由增量，恢复布局及其内存槽容量。
  void apply_delta(const ceph::bufferlist &bl) final {
    assert(bl.length());
    delta_inner_buffer_t buffer;
    auto bptr = bl.cbegin();
    // 按编码顺序解出操作并应用到当前节点。
    decode(buffer, bptr);
    buffer.replay(*this);
    // 重放可能改变孩子数，需要重新对齐指针数组。
    this->parent_node_t::sync_children_capacity();
  }

  // 查找下界不大于目标键的最后一条路由。
  internal_const_iterator_t get_containing_child(const std::string &key);

  // 返回首个大于等于指定键的分隔项。
  internal_iterator_t lower_bound(const std::string &key) {
    return string_lower_bound(key);
  }

  // 返回首个严格大于指定键的分隔项。
  internal_iterator_t upper_bound(const std::string &key) {
    return string_upper_bound(key);
  }

  // 右边界属于下一棵子树，不能在当前节点命中。
  bool is_in_range(const std::string &key) const {
    return get_begin() <= key && get_end() > key;
  }

  // 仅已稳定且仍挂在父槽的非根节点需要在析构时解绑。
  ~OMapInnerNode() {
    if (this->is_stable()
	&& !this->is_btree_root()
	// dirty omap extent may not be accessed/linked yet
	&& this->base_child_t::has_parent_tracker()) {
      // 尚未建立父跟踪关系的脏节点不会进入此处。
      this->child_node_t::destroy();
    }
  }
private:
  // 用一个新孩子取代两个旧孩子，并向上报告本层占用变化。
  merge_entry_ret do_merge(
    omap_context_t oc,
    internal_const_iterator_t liter,
    internal_const_iterator_t riter,
    OMapNodeRef l,
    OMapNodeRef r);

  // 保留两个孩子的数量，按新分界改写右侧路由。
  merge_entry_ret do_balance(
    omap_context_t oc,
    internal_const_iterator_t liter,
    internal_const_iterator_t riter,
    OMapNodeRef l,
    OMapNodeRef r);

  // 取孩子可能需要等待事务视图或实际区间读取。
  using get_child_node_iertr = base_iertr;
  using get_child_node_ret = get_child_node_iertr::future<OMapNodeRef>;
  // 已定位槽位时直接查内存子指针，缺失再按地址读。
  get_child_node_ret get_child_node(
    omap_context_t oc,
    internal_const_iterator_t child_pt);

  // 按键取孩子的调用先转换为按槽取孩子。
  get_child_node_ret get_child_node(omap_context_t oc, const std::string &key) {
    auto child_pt = get_containing_child(key);
    // 目标键必须落入有效路由，尾位置没有子地址。
    assert(child_pt != iter_cend());
    return get_child_node(oc, child_pt);
  }
};
// 供分裂结果持有具体内部节点的缓存引用。
using OMapInnerNodeRef = OMapInnerNode::OMapInnerNodeRef;

/**
 * OMapLeafNode
 *
 * Abstracts operations on and layout of leaf nodes for the
 * OMap Tree.
 *
 * Layout (4k):
 *   num_entries:   meta   :   keys   :  values  :
 */

// 叶节点保存实际键值，只需维护自身作为孩子的关系。
struct OMapLeafNode
  : OMapNode,
    StringKVLeafNodeLayout,
    ChildNode<OMapInnerNode, OMapLeafNode, std::string> {
  // 叶引用在替换路由前保住新分配的键值块。
  using OMapLeafNodeRef = TCachedExtentRef<OMapLeafNode>;
  // 只读迭代器描述叶槽位置，父关系通过内部节点跟踪。
  using internal_const_iterator_t = const_iterator;
  using base_child_t = BaseChildNode<OMapInnerNode, std::string>;
  using child_node_t = ChildNode<OMapInnerNode, OMapLeafNode, std::string>;

  // 重写叶块时沿用已建立的键域，未访问的叶留待提交时复查。
  void do_on_rewrite(Transaction &t, LogicalCachedExtent &extent) final {
    // During rewriting, an omap node may not be seen by users yet.
    // If it becomes seen upon commiting, we need to fix the rewritting
    // extent in prepare_commit().
    // 只有用户访问过的版本才已具备可复制的路由边界。
    if (likely(is_seen_by_users())) {
      // 通过当前副本保存的前一版本取回叶节点。
      auto &ext = static_cast<OMapLeafNode&>(*get_prior_instance());
      assert(ext.is_seen_by_users());
      // 继承完整键域时叶本身也是树根。
      init_range(ext.get_begin(), ext.get_end());
    }
  }

  // 叶区间失效后由子节点基类解除已有的父关系。
  void lcn_on_invalidated(Transaction &t) final {
    this->child_node_t::on_invalidated();
  }

  // 提交前核对重写期间叶节点的可见性和根身份。
  void prepare_commit(Transaction &t) final {
    // a rewritten node replaces its prior in the cache, so it takes over
    // the prior's parent tracker (and children) as well
    // 未建立键域的叶副本只允许来自重写。
    if (unlikely(!is_seen_by_users())) {
      ceph_assert(is_rewrite());
      // 查询旧叶的最新状态，避免漏掉并发的首次读取。
      auto &prior = *get_prior_instance()->template cast<OMapLeafNode>();
      // 两个版本都未被访问则无需接管父槽。
      if (!prior.is_seen_by_users()) {
	return;
      }
      // Here the prior that becomes seen after do_on_rewrite(),
      // we need to initialize the rewritting extent accordingly.
      // 补记用户访问并同步此前缺失的范围。
      set_seen_by_users();
      init_range(prior.get_begin(), prior.get_end());
    }
    // 重写完成前旧叶可能已经从普通孩子变为单叶根。
    if (is_rewrite()) {
      auto &prior = *get_prior_instance()->template cast<OMapLeafNode>();
      assert(prior.is_seen_by_users());
      // Chances are that this transaction is in parallel with another
      // user transaction that set the prior's root to true, so we need
      // to do this.
      // 复制最终的根标记，决定是否还应从父节点查找。
      set_root(prior.is_btree_root());
      // 非根的已访问旧叶必须具备父跟踪器。
      if (!is_btree_root()) {
	assert(prior.base_child_t::has_parent_tracker());
	assert(prior.is_seen_by_users());
	// unlike fixed-kv nodes, rewriting child nodes of the omap tree
	// won't affect parent nodes, so we have to manually take prior
	// instances' parent trackers here.
	// 父节点没有随叶重写，需显式转移它的跟踪关系。
	this->child_node_t::take_parent_from_prior();
      }
    }
  }

  // 普通叶版本替换只需处理指向该叶的上层链接。
  void do_on_replace_prior(Transaction &t) final {
    // 重写副本应通过提交准备完成交接。
    ceph_assert(!this->is_rewrite());
    // 单叶根没有父槽，重写事务也跳过这条普通替换路径。
    if (!this->is_btree_root() && !is_rewrite_transaction(t.get_src())) {
      [[maybe_unused]] auto &prior =
        *get_prior_instance()->template cast<OMapLeafNode>();
      assert(prior.base_child_t::has_parent_tracker());
      // 用新叶接替父槽所引用的旧叶。
      this->child_node_t::on_replace_prior();
    }
  }

  // 析构时只解除稳定、非根且已经建立的父链接。
  ~OMapLeafNode() {
    if (this->is_stable()
	&& !this->is_btree_root()
	// dirty omap extent may not be accessed/linked yet
	&& this->base_child_t::has_parent_tracker()) {
      // 尚未被用户访问的脏叶可能从未挂到父节点。
      this->child_node_t::destroy();
    }
  }

  // 已有缓冲区时同时绑定首地址和实际字节数。
  explicit OMapLeafNode(ceph::bufferptr &&ptr)
    : OMapNode(std::move(ptr)) {
    this->set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }
  // Must be identical with OMapLeafNode(ptr) after on_fully_loaded()
  // 仅知道长度时把布局初始化推迟到完整读取之后。
  explicit OMapLeafNode(extent_len_t length)
    : OMapNode(length) {}
  // 复制叶版本时让布局使用新缓冲区及其实际长度。
  OMapLeafNode(const OMapLeafNode &rhs)
    : OMapNode(rhs) {
    this->set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }

  // 叶头记录的深度用于判断范围删除是否已到根层。
  omap_node_meta_t get_node_meta() const final { return get_meta(); }
  // 叶项必须提供值长度，容量估算还包含键和固定槽开销。
  bool extent_will_overflow(
    size_t ksize, std::optional<size_t> vsize) const {
    return is_overflow(ksize, *vsize);
  }
  // 用右叶的完整占用与当前叶剩余空间比较。
  bool can_merge(OMapNodeRef right) const {
    return !is_overflow(*right->cast<OMapLeafNode>());
  }
  // 空闲超过半块可用容量时提示上层调整。
  bool extent_is_below_min() const { return below_min(); }
  // 返回键值对数量，用于换算分裂后的下标。
  uint32_t get_node_size() { return get_size(); }

  // 读全后用实际区间长度确定反向偏移的块尾基准。
  void on_fully_loaded() final {
    this->set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }

  // 源叶的待写增量须为空，副本从独立的操作序列开始。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    assert(delta_buffer.empty());
    return CachedExtentRef(new OMapLeafNode(*this));
  }

  // 叶增量以插入和按键删除表示覆盖及批量修改。
  delta_leaf_buffer_t delta_buffer;
  // 无需增量时返回空指针，布局操作仍会修改叶内容。
  delta_leaf_buffer_t *maybe_get_delta_buffer() {
    return has_mutation() ? &delta_buffer : nullptr;
  }

  // 精确命中返回二进制值，缺键则返回空可选值。
  get_value_ret get_value(
    omap_context_t oc, std::string key) final;

  // 同名键更新和新键插入都可能先触发分裂。
  insert_ret insert(
    omap_context_t oc,
    std::string key,
    ceph::bufferlist value) final;

  // 键与值合计恰好达到可用容量四分之一仍允许写入。
  bool exceeds_max_kv_limit(
    const std::string &key,
    const ceph::bufferlist &value) const final {
    return (key.length() + value.length()) > (capacity() / 4);
  }

  // 删除不存在的键不创建叶副本。
  rm_key_ret rm_key(
    omap_context_t oc, std::string key) final;

  // 按半开范围删除本叶中的连续槽位，并标记是否需要后继。
  rm_key_range_ret rm_key_range(
    omap_context_t oc,
    key_range_t &key_range) final;

  // 逐项调用回调并把下次定位方式写回调用方。
  iterate_ret iterate(
    omap_context_t oc,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback) final;

  // 根据端点包含规则与条数限制生成当前叶的结果。
  list_ret list(
    omap_context_t oc,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    omap_list_config_t config) final;

  // 叶无下级映射，移除自身由上层负责。
  clear_ret clear(
    omap_context_t oc) final;

  // 叶分裂返回两个同尺寸新区间和右叶的第一个键。
  using split_children_iertr = base_iertr;
  using split_children_ret = split_children_iertr::future
          <std::tuple<OMapLeafNodeRef, OMapLeafNodeRef, std::string>>;
  // 以当前叶的长度分配两个新块并分散旧键值。
  split_children_ret make_split_children(
    omap_context_t oc);

  // 把相邻叶中的全部键值顺序复制到一个替代块。
  full_merge_ret make_full_merge(
    omap_context_t oc,
    OMapNodeRef right) final;

  // 按两叶合并序列中的分界下标生成一对新叶。
  make_balanced_ret make_balanced(
    omap_context_t oc,
    OMapNodeRef _right,
    uint32_t pivot_idx) final;

  // 缓存用独立的叶类型标识选择键值布局。
  static constexpr extent_types_t TYPE = extent_types_t::OMAP_LEAF;
  // 通过通用区间接口报告叶类型。
  extent_types_t get_type() const final {
    return TYPE;
  }

  // 将累积的叶操作交给日志构造方，未变更时返回空列表。
  ceph::bufferlist get_delta() final {
    ceph::bufferlist bl;
    // 编码完成才清空本批操作，避免下次再次提取。
    if (!delta_buffer.empty()) {
      encode(delta_buffer, bl);
      delta_buffer.clear();
    }
    return bl;
  }

  // 把非空的叶增量还原为按原顺序执行的布局操作。
  void apply_delta(const ceph::bufferlist &_bl) final {
    assert(_bl.length());
    // 复制缓冲列表再整理为连续存储，不改变调用方的列表结构。
    ceph::bufferlist bl = _bl;
    bl.rebuild();
    delta_leaf_buffer_t buffer;
    auto bptr = bl.cbegin();
    // 先解出整批操作，再对当前叶重放。
    decode(buffer, bptr);
    buffer.replay(*this);
  }

  // 返回右叶首项在原叶中的槽下标。
  btreenode_pos_t get_node_split_pivot() const {
    return this->get_split_pivot().get_offset();
  }

  std::ostream &print_detail_l(std::ostream &out) const final;

  // 接口声明按键返回一对只读位置，本文件未给出边界规则。
  std::pair<internal_const_iterator_t, internal_const_iterator_t>
  get_leaf_entries(std::string &key);
};
// 叶分裂结果对外使用具体叶类型的引用。
using OMapLeafNodeRef = OMapLeafNode::OMapLeafNodeRef;

// 节点读取统一透传基础事务错误。
using omap_load_extent_iertr = base_iertr;
// 限定为两种树节点，调用方已按深度选型，此处不再用深度分派。
template <typename T>
requires std::is_same_v<OMapInnerNode, T> || std::is_same_v<OMapLeafNode, T>
omap_load_extent_iertr::future<TCachedExtentRef<T>>
omap_load_extent(
  omap_context_t oc,
  laddr_t laddr,
  depth_t depth,
  std::string begin,
  std::string end,
  std::optional<child_pos_t<OMapInnerNode>> chp = std::nullopt)
{
  LOG_PREFIX(omap_load_extent);
  // 子范围不能越过全树的上界哨兵。
  assert(end <= END_KEY);
  // 内部块长度固定，叶块长度取决于当前树类型。
  auto size = std::is_same_v<OMapInnerNode, T>
    ? OMAP_INNER_BLOCK_SIZE : get_leaf_size(oc.type);
  // 按事务和逻辑地址读取，把键域与可选父槽移交给首次访问回调。
  return oc.tm.read_extent<T>(
    oc.t, laddr, size,
    [begin=std::move(begin), end=std::move(end), FNAME,
    oc, chp=std::move(chp)](T &extent) mutable {
      // 首次对用户可见前才初始化范围，避免重复挂接。
      assert(!extent.is_seen_by_users());
      extent.init_range(std::move(begin), std::move(end));
      // 根没有父槽，确定身份后即可结束初始化。
      if (extent.is_btree_root()) {
        return;
      }
      SUBDEBUGT(seastore_omap, "linking {} to {}",
        oc.t, extent, *chp->get_parent());
      // 非根必须带有父槽位置，且尚未建立有效父关系。
      assert(chp);
      assert(!extent.T::base_child_t::is_parent_valid());
      // 将读到的节点挂入对应槽，供后续沿树查找复用。
      chp->link_child(&extent);
    }
  ).handle_error_interruptible(
    // 透传约定的读取错误，其他错误触发断言。
    omap_load_extent_iertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error in omap_load_extent" )
  ).si_then([](auto maybe_indirect_extent) {
    // 树节点要求直接映射，不能把间接映射或克隆当作本树节点。
    assert(!maybe_indirect_extent.is_indirect());
    assert(!maybe_indirect_extent.is_clone);
    // 从读取结果移出强引用交给递归调用者。
    return seastar::make_ready_future<TCachedExtentRef<T>>(
	std::move(maybe_indirect_extent.extent));
  });
}

std::ostream &operator<<(std::ostream &out, const omap_inner_key_t &rhs);
std::ostream &operator<<(std::ostream &out, const omap_leaf_key_t &rhs);
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::omap_manager::OMapInnerNode> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::omap_manager::OMapLeafNode> : fmt::ostream_formatter {};
#endif
