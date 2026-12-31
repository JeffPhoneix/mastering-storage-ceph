// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/root_block.h"

namespace crimson::os::seastore {

// 未命中缓存时保存稳定父节点及槽号，供读回孩子后补链。
template <typename ParentT>
class child_pos_t {
public:
  // 成对保存查找时确定的父版本和位置。
  child_pos_t(TCachedExtentRef<ParentT> stable_parent, btreenode_pos_t pos)
    : stable_parent(stable_parent), pos(pos) {}

  // 返回强引用，确保补链时父对象仍存在。
  TCachedExtentRef<ParentT> get_parent() {
    ceph_assert(stable_parent);
    return stable_parent;
  }
  // 返回该稳定版本中的槽号，不能套用待提交副本的下标。
  btreenode_pos_t get_pos() {
    return pos;
  }
  // 将读回的孩子交给稳定父节点建立双向链接。
  template <typename ChildT>
  void link_child(ChildT *c) {
    get_parent()->link_child(c, pos);
  }
private:
  // 跨越异步读取保活目标父节点。
  TCachedExtentRef<ParentT> stable_parent;
  // 槽号以条目为单位，默认最大值表示尚未定位。
  btreenode_pos_t pos = std::numeric_limits<btreenode_pos_t>::max();
};

// 孩子读取既可被事务中断，也可返回输入输出错误。
using get_child_iertr = trans_iertr<crimson::errorator<
  crimson::ct_error::input_output_error>>;
// 成功时交回带具体类型的缓存引用。
template <typename T>
using get_child_ifut = get_child_iertr::future<TCachedExtentRef<T>>;

// 一次查找要么交回补链位置，要么交回取得事务视图的异步结果。
template <typename ParentT, typename ChildT>
struct get_child_ret_t {
  // 两种结果互斥，空槽本身不算读取失败。
  std::variant<child_pos_t<ParentT>, get_child_ifut<ChildT>> ret;
  // 缓存缺失时把后续读取所需的位置移入结果。
  get_child_ret_t(child_pos_t<ParentT> pos)
    : ret(std::move(pos)) {}
  // 已有孩子时移交等待其可访问的异步结果。
  get_child_ret_t(get_child_ifut<ChildT> child)
    : ret(std::move(child)) {}

  // 命中只说明已有异步结果，仍可能需要等待输入输出。
  bool has_child() const {
    return ret.index() == 1;
  }

  // 仅缺失分支可取出稳定父槽。
  child_pos_t<ParentT> &get_child_pos() {
    ceph_assert(ret.index() == 0);
    return std::get<0>(ret);
  }

  // 仅命中分支可接管孩子的异步结果。
  get_child_ifut<ChildT> &get_child_fut() {
    ceph_assert(ret.index() == 1);
    return std::get<1>(ret);
  }

  // 消费原异步结果，在成功取得区后转换为调用方所需类型。
  template <typename T>
  get_child_ifut<T> get_child_fut_as() {
    // 只有成功才执行转换，中断或读取错误沿原通道返回。
    return std::move(get_child_fut()).si_then([](auto e) {
      return e->template cast<T>();
    });
  }
};

// 同层节点按起始键排序，供事务在多个来源或替代节点中定位。
template <typename T, typename key_t>
struct node_cmp_t {
  // 允许直接用树键查询持有节点引用的集合。
  using is_transparent = key_t;
  // 两节点的范围必须完全相同或互不重叠，才能只比较起点。
  bool operator()(const TCachedExtentRef<T> &l,
		  const TCachedExtentRef<T> &r) const {
    assert(l->get_end() <= r->get_begin()
      || r->get_end() <= l->get_begin()
      || (l->get_begin() == r->get_begin()
	  && l->get_end() == r->get_end()));
    // 同范围的不同引用在有序集合中占同一个键。
    return l->get_begin() < r->get_begin();
  }
  // 用裸键与节点起点比较，支持按键取上界。
  bool operator()(const key_t &l, const TCachedExtentRef<T> &r) const {
    return l < r->get_begin();
  }
  // 反向比较供按键取下界时跳过更早的节点。
  bool operator()(const TCachedExtentRef<T> &l, const key_t &r) const {
    return l->get_begin() < r;
  }
};

// 父节点模板按树的键类型组织子槽与同层复制关系。
template <
  typename ParentT,
  typename node_key_t,
  typename Comparator = node_cmp_t<ParentT, node_key_t>>
class ParentNode;

// link the root of the tree with its parent
// 树根通过根块的专用入口连接，不占普通父节点的子槽。
template <typename ParentT, typename RootT>
class TreeRootLinker {
public:
  // 建立对应树类型的根块入口与树根之间的链接。
  static void link_root(TCachedExtentRef<ParentT> &root_parent, RootT* root_node);
  // 根节点销毁时撤销根块上的入口。
  static void unlink_root(TCachedExtentRef<ParentT> &root_parent);
};

// RootChildNode is (can be) the root of the tree.
// It serves the responsibility to be a child of the RootBlock.
// Logically, it is a secialized version of ChildNode.
// 只为以根块为父的树节点维护专用回链。
template <typename ParentT, typename T>
requires std::is_same_v<RootBlock, ParentT>
class RootChildNode {
public:
protected:
  // 判断是否已持有根块引用。
  bool has_root_parent() const {
    return (bool)parent_of_root;
  }

  // 新根替换前身时，同时修正可能仍指向旧根的事务根块。
  void take_root_parent_from_prior() {
    auto &me = down_cast();
    // 从前身取得此前持有该树入口的根块。
    auto pi = me.get_prior_instance();
    auto &prior = *pi->template cast<T>();
    // 接管要求旧根已经挂接且新版本仍归事务管理。
    ceph_assert(prior.parent_of_root);
    ceph_assert(me.t != nullptr);
    // 保活原根块并将其树入口改指当前节点。
    parent_of_root = prior.parent_of_root;
    TreeRootLinker<ParentT, T>::link_root(parent_of_root, &me);
    // the pending root may have linked our superseded prior, relink to us
    // 查询同一事务是否还持有单独修改过的根块。
    auto pending_root = me.t->peek_root();
    // 仅另一份待修改根块可能还保留旧入口，同一对象无需重复连接。
    if (pending_root &&
        pending_root->is_mutation_pending() &&
        pending_root.get() != parent_of_root.get()) {
      // 把事务自己的根入口也切到新节点。
      TreeRootLinker<ParentT, T>::link_root(pending_root, &me);
      // 后续从新根回溯时应沿事务的根块版本。
      parent_of_root = pending_root;
    }
  }

  // 普通修改只有在替换旧实例时才接管根块。
  void set_root_parent_from_prior_instance() {
    assert(down_cast().is_mutation_pending());
    take_root_parent_from_prior();
  }

  /*
   * A rewrite replaces a tree root with a fresh extent that nothing else
   * relinks: RootBlock::on_replace_prior() links the prior root node for
   * rewrite transactions. Called from prepare_commit(), which runs after it,
   * to overwrite that link.
   */
  // 重写的新区在准备提交时覆盖根块先前恢复的旧链接。
  void set_root_parent_from_rewritten_prior() {
    assert(down_cast().is_rewrite());
    take_root_parent_from_prior();
  }

  // 根节点的普通版本替换沿用前身的父关系。
  void on_replace_prior() {
    set_root_parent_from_prior_instance();
  }

  // 稳定树根销毁前必须撤销根块对它的指向。
  void destroy() {
    assert(down_cast().is_btree_root());
    ceph_assert(parent_of_root);
    // 由树类型决定清空根块上的哪个入口。
    TreeRootLinker<ParentT, T>::unlink_root(parent_of_root);
  }
protected:
  // The parent of the root, e.g. RootBlock to the lba/backref tree
  // 强引用保活根块，区别于普通节点共享的父跟踪器。
  TCachedExtentRef<ParentT> parent_of_root;

  // 初次写入确定为根后，清除普通树层级的父关系。
  void on_initial_write() {
    auto &me = down_cast();
    assert(me.is_btree_root());
    // 成为根的节点不再通过普通父槽回溯。
    me.reset_parent_tracker();
  }
private:
  // 取得具体树节点以访问缓存版本和事务状态。
  T& down_cast() {
    return *static_cast<T*>(this);
  }
  // 只读路径按相同继承关系取得具体节点。
  const T& down_cast() const {
    return *static_cast<const T*>(this);
  }
  template <typename, typename>
  friend class TreeRootLinker;
};

// The sharable linker from the ChildNodes to the same ParentNode
//
// The indirection of child.parent_tracker.parent is necessary
// because otherwise we'll need to update every child's parent
// upon commiting a mutated extent.
// 兄弟节点共享一个父引用，父版本替换时可一次改向整组孩子。
template <typename ParentT>
class parent_tracker_t
  : public boost::intrusive_ref_counter<
     parent_tracker_t<ParentT>, boost::thread_unsafe_counter> {
public:
  // 从现有缓存引用保活父节点。
  parent_tracker_t(TCachedExtentRef<ParentT> parent)
    : parent(parent) {}
  // 从父对象首次创建跟踪器时也取得强引用。
  parent_tracker_t(ParentT* parent)
    : parent(parent) {}
  // 最后一个孩子释放跟踪器时清理父节点的非拥有指针。
  ~parent_tracker_t() {
    // 仅清空仍指向自己的入口，避免覆盖后来接管的跟踪器。
    if (parent->my_tracker == this) {
      parent->my_tracker = nullptr;
    }
  }
  // 取出当前指向的父版本，并延长其生命期。
  TCachedExtentRef<ParentT> get_parent() const {
    ceph_assert(parent);
    return parent;
  }
  // 替换共享父引用，让所有持有者一起转向新版本。
  void reset_parent(TCachedExtentRef<ParentT> p) {
    parent = p;
  }
  // 对象仍被引用时也可能已被事务置为失效。
  bool is_valid() const {
    return parent && parent->is_valid();
  }
private:
  // 跟踪器持有父节点，父节点只反向保存裸指针。
  TCachedExtentRef<ParentT> parent;
};

template <typename T>
std::ostream &operator<<(std::ostream &, const parent_tracker_t<T> &);

// 子节点用侵入式引用共同管理跟踪器的寿命。
template <typename T>
using parent_tracker_ref = boost::intrusive_ptr<parent_tracker_t<T>>;

// 让同一种父槽能查询不同具体孩子的键和缓存状态。
template <typename ParentT, typename key_t>
class BaseChildNode {
public:
  // 检查是否已有回链，尚未接管的修改副本可能没有。
  bool has_parent_tracker() const {
    return (bool)parent_tracker;
  }
  // 指定跟踪器时转接父关系，省略参数则解除回链。
  void reset_parent_tracker(parent_tracker_t<ParentT> *p = nullptr) {
    parent_tracker.reset(p);
  }
  // 同时要求回链存在且指向尚未失效的父版本。
  bool is_parent_valid() const {
    return parent_tracker && parent_tracker->is_valid();
  }
  // this method should only be used for asserts and logs, because
  // the parent node might be stable writing and should "wait_io"
  // before further access
  // 只读取当前引用，不等待父节点写入结束。
  TCachedExtentRef<ParentT> peek_parent_node() const {
    assert(parent_tracker);
    return parent_tracker->get_parent();
  }
  // 提供与父槽键对照的孩子起点。
  virtual key_t node_begin() const = 0;
  // 查询孩子是否仍有待完成的输入输出。
  virtual bool _is_pending_io() const = 0;
  // 判断孩子是否处于可修改状态。
  virtual bool _is_mutable() const = 0;
  // 识别重映射后内容未改的已有区。
  virtual bool _is_exist_clean() const = 0;
  // 识别重映射后又发生修改的已有区。
  virtual bool _is_exist_mutation_pending() const = 0;
  // 允许父节点排除已失效的孩子。
  virtual bool _is_valid() const = 0;
protected:
  // 孩子通过此引用间接保活父节点。
  parent_tracker_ref<ParentT> parent_tracker;
  // 供补链时核对孩子是否为稳定版本。
  virtual bool _is_stable() const = 0;
  template <typename, typename, typename>
  friend class ParentNode;
};

// this is to avoid mistakenly copying pointers from
// copy sources when committing this lba node, because
// we rely on pointers' "nullness" to avoid copying
// pointers for updated values, and some lba mappings'
// aren't supposed to have children. At present, mappings
// that don't have children are reserved regions and
// indirect mapping.
// 用非空哨兵标记明确不挂孩子的槽，阻止提交时继承旧指针。
template <typename T, typename node_key_t>
inline BaseChildNode<T, node_key_t>* get_reserved_ptr() {
  //TODO: using instant integers as invalid pointers may
  //	  not be a good practice.
  // 此数值只供指针相等判断，不能解引用。
  constexpr uint64_t reserved_ptr = std::numeric_limits<size_t>::max() - 15;
  return (BaseChildNode<T, node_key_t>*)reserved_ptr;
}

// 区分明确保留的槽与可回查旧版本的空槽。
template <typename T, typename node_key_t>
bool is_reserved_ptr(BaseChildNode<T, node_key_t>* child) {
  return child == get_reserved_ptr<T, node_key_t>();
}

// 只有排除空值和保留标记后才能访问孩子对象。
template <typename T, typename node_key_t>
bool is_valid_child_ptr(BaseChildNode<T, node_key_t>* child) {
  return child != nullptr && child != get_reserved_ptr<T, node_key_t>();
}

// 树链接只保存缓存对象，具体由缓存层解析事务可见版本及等待条件。
class ExtentTransViewRetriever {
public:
  // 为带类型的树节点复用通用缓存视图查询。
  template <typename T>
  get_child_ifut<T> get_extent_viewable_by_trans(
    Transaction &t,
    TCachedExtentRef<T> ext)
  {
    // 先按缓存基类等待可见版本，成功后恢复调用方的具体类型。
    return get_extent_viewable_by_trans(t, CachedExtentRef(ext.get())
    ).si_then([](auto ext) {
      return ext->template cast<T>();
    });
  }
  // 同步路径要求调用方已能直接访问目标，无异步补读机会。
  virtual CachedExtentRef get_extent_viewable_by_trans_sync(
    Transaction &t,
    CachedExtentRef extent) = 0;
  // 需要时等待父节点可访问，失败或中断时不继续沿树回溯。
  virtual get_child_iertr::future<> maybe_wait_accessible(
    Transaction &, CachedExtent&) = 0;
  // 仅查看当前事务对应的版本，不发起等待。
  virtual CachedExtentRef peek_extent_viewable_by_trans(
    Transaction &t, CachedExtentRef extent) = 0;
  // 允许经视图接口释放具体实现。
  virtual ~ExtentTransViewRetriever() {}
protected:
  // 具体缓存实现负责选择版本并返回可中断的异步结果。
  virtual get_child_iertr::future<CachedExtentRef> get_extent_viewable_by_trans(
    Transaction &t,
    CachedExtentRef extent) = 0;
};

// ParentNodes are nodes in the tree that have children,
// including leaf nodes that has other types of extents
// as the children, e.g. LBALeafNodes have logical extents
// as the children, so they are also ParentNodes.
// 父节点把按槽排列的孩子与按事务、键范围索引的版本关系分开维护。
template <
  typename T,
  typename node_key_t,
  typename Comparator>
class ParentNode {
  /*
   *
   * Nodes of a tree connect to their child nodes by pointers following
   * invariants below:
   *
   * 1. if nodes are stable:
   * 	a. parent points at the node's stable parent
   * 	b. prior_instance is empty
   * 	c. child pointers point at stable children. Child resolution is done
   * 	   directly via this array.
   * 	d. copy_sources is empty
   * 2. if nodes are mutation_pending:
   * 	a. parent is empty and needs to be fixed upon commit
   * 	b. prior_instance points to its stable version
   * 	c. child pointers are null except for initial_pending() children of
   * 	   this transaction. Child resolution is done by first checking this
   * 	   array, and then recursively resolving via the parent. We copy child
   * 	   pointers from parent on commit.
   * 	d. copy_sources is empty
   * 3. if nodes are initial_pending
   * 	a. parent points at its pending parent on this transaction (must exist)
   * 	b. prior_instance is empty or, if it's the result of rewrite, points to
   * 	   its stable predecessor
   * 	c. child pointers are null except for initial_pending() children of
   * 	   this transaction (live due to 3a below). Child resolution is done
   * 	   by first checking this array, and then recursively resolving via
   * 	   the correct copy_sources entry. We copy child pointers from copy_sources
   * 	   on commit.
   * 	d. copy_sources contains the set of stable nodes at the same tree-level(only
   * 	   its "prior_instance" if the node is the result of a rewrite), with which
   * 	   the lba range of this node overlaps.
   * 4. EXIST_CLEAN and EXIST_MUTATION_PENDING belong to 3 above (except that they
   * 	cannot be rewritten) because their parents must be mutated upon remapping.
   */
public:
  // 返回原节点是否可直接使用，以及该键在事务中实际所属的节点。
  std::pair<bool, TCachedExtentRef<T>> resolve_transaction(
    Transaction &t, node_key_t key) {
    auto &me = down_cast();
    // 失效节点不能再作为解析版本的起点。
    ceph_assert(me.is_valid());
    // 同时取得不可见的原因，区分普通修改和节点退役。
    auto [viewable, state] = me.is_viewable_by_trans(t);
    // 已可见就保留当前节点，调用方无需切换版本。
    if (viewable) {
      return {viewable, &me};
    }
    // 旧节点被替代时仍返回可用引用，布尔值只描述原节点。
    return {viewable, find_pending_version(t, key, state)};
  }

  // 已知孩子在缓存且可同步访问时，按事务选取它的版本。
  template <typename ChildT>
  TCachedExtentRef<ChildT> get_child_sync(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    btreenode_pos_t pos,
    node_key_t key)
  {
    auto &me = down_cast();
    assert(children.capacity());
    // 调用方给出的槽号和键必须对应当前父版本中的同一条目。
    assert(key == down_cast().iter_idx(pos).get_key());
    auto child = children[pos];
    // 保留槽没有可供转换的孩子对象。
    ceph_assert(!is_reserved_ptr(child));
    // 本地已挂孩子时仍需选取本事务的版本。
    if (is_valid_child_ptr(child)) {
      // 通过缓存处理稳定孩子可能已有的事务副本。
      auto ret = etvr.get_extent_viewable_by_trans_sync(
        t, static_cast<ChildT*>(child));
      return ret->template cast<ChildT>();
    } else {
      // 同步路径只有待提交父节点才允许本地缺链。
      assert(me.is_pending());
      // 回到覆盖此键的稳定来源，按键重查可能已经移动的槽。
      auto &sparent = me.get_stable_for_key(key);
      auto spos = sparent.lower_bound(key).get_offset();
      child = sparent.children[spos];
      // 来源中的孩子必须已在缓存，才能同步返回其事务视图。
      auto ret = etvr.get_extent_viewable_by_trans_sync(
        t, static_cast<ChildT*>(child));
      return ret->template cast<ChildT>();
    }
  }

  // 下降一层时同时支持缓存命中、继承旧链接和缺失后补读。
  template <typename ChildT>
  get_child_ret_t<T, ChildT> get_child(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    btreenode_pos_t pos,
    node_key_t key)
  {
    auto &me = down_cast();
    assert(children.capacity());
    // 校验当前节点的槽号，不能直接沿用来源节点的偏移。
    assert(key == down_cast().iter_idx(pos).get_key());
    auto child = children[pos];
    // 调用方应在下降前排除不挂孩子的映射。
    ceph_assert(!is_reserved_ptr(child));
    // 有真实指针时由缓存层等待事务可访问的版本。
    if (is_valid_child_ptr(child)) {
      return etvr.get_extent_viewable_by_trans<ChildT>(
        t, static_cast<ChildT*>(child));
    } else if (me.is_pending()) {
      // 待提交节点的空槽可继承旧链接，结构变化后须在稳定来源中按键重查槽号。
      auto &sparent = me.get_stable_for_key(key);
      auto spos = sparent.lower_bound(key).get_offset();
      auto child = sparent.children[spos];
      // 来源已挂孩子时同样经过事务可见性检查。
      if (is_valid_child_ptr(child)) {
        return etvr.get_extent_viewable_by_trans<ChildT>(
          t, static_cast<ChildT*>(child));
      } else {
	// 缺失时把补链位置留在稳定来源，避免把读回结果绑到临时副本。
	return child_pos_t<T>(&sparent, spos);
      }
    } else {
      // 稳定节点自身缺链，直接返回当前槽供读回后填入。
      return child_pos_t<T>(&me, pos);
    }
  }

  // 缓存读回后把稳定孩子接入稳定父节点的指定槽。
  void link_child(BaseChildNode<T, node_key_t>* child, btreenode_pos_t pos) {
    auto &me = down_cast();
    // 槽号必须同时落在有效条目和指针数组范围内。
    assert(pos < me.get_size());
    assert(pos < children.capacity());
    assert(child);
    // 待提交版本不能用这种读回路径建立永久链接。
    ceph_assert(me.is_stable());
    assert(child->_is_stable());
    // 已有指针时只允许覆盖真实孩子，不能覆盖保留标记。
    if (unlikely(children[pos] != nullptr)) {
      assert(is_valid_child_ptr(children[pos]));
    }
    ceph_assert(is_valid_child_ptr(child));
    // 写入父槽并让孩子持有对应的父跟踪器。
    update_child_ptr(pos, child);
  }

  // 插入键时为新孩子腾出同下标的槽，保持后续键与指针对齐。
  void insert_child_ptr(
    btreenode_pos_t offset,
    BaseChildNode<T, node_key_t>* child,
    btreenode_pos_t size = 0)
  {
    assert(child);
    auto &me = down_cast();
    // 未显式传入旧条目数时取当前节点大小。
    if (size == 0) {
      size = me.get_size();
    }
    // 插入前确保额外一个槽可用，再取得可能因扩容改变的数组地址。
    maybe_expand_children(size + 1);
    assert(size < children.capacity());
    auto raw_children = children.data();
    // 尾部区间向右移动一格，源和目的范围可能重叠。
    std::memmove(
      &raw_children[offset + 1],
      &raw_children[offset],
      (size - offset) * sizeof(BaseChildNode<T, node_key_t>*));
    // 新槽可存真实孩子，也可存明确禁止继承的标记。
    children[offset] = child;
    // 只有真实对象才需要建立反向链接。
    if (!is_reserved_ptr(child)) {
      set_child_ptracker(child);
    }
  }

  // 原位替换一个槽，其他键的下标保持不变。
  void update_child_ptr(btreenode_pos_t pos, BaseChildNode<T, node_key_t>* child) {
    children[pos] = child;
    // 标记值只能留在数组中，不能对它调用跟踪器接口。
    if (!is_reserved_ptr(child)) {
      set_child_ptracker(child);
    }
  }

  // copy dests points from a stable node back to its pending nodes
  // having copy sources at the same tree level, it serves as a two-level index:
  // transaction-id then node-key to the pending node.
  //
  // The copy dest pointers must be symmetric to the copy source pointers.
  //
  // copy_dests_t will be automatically unregisterred upon transaction destruction,
  // see Transaction::views
  // 一个事务对应一组替代节点，事务释放视图时一并解除索引关系。
  struct copy_dests_t : trans_spec_view_t {
    // 按起点区分同一旧节点分裂出的多个目标。
    std::set<TCachedExtentRef<T>, Comparator> dests_by_key;
    // 通过基类把该组绑定到事务标识。
    copy_dests_t(Transaction &t) : trans_spec_view_t(t) {}
    ~copy_dests_t() {
      LOG_PREFIX(~copy_dests_t);
      SUBTRACE(seastore_fixedkv_tree, "copy_dests_t destroyed");
    }
  };

  // 从稳定节点查询指定事务的替代集合，未登记则返回空指针。
  const copy_dests_t *get_copy_dests(Transaction &t) {
    // 第一层只按事务标识查找，避免混用其他事务的树结构。
    auto iter = copy_dests_by_trans.find(
      t.get_trans_id(), trans_spec_view_t::cmp_t());
    // 没有视图时不创建空集合。
    if (iter == copy_dests_by_trans.end()) {
      return nullptr;
    } else {
      return static_cast<copy_dests_t*>(&*iter);
    }
  }

  // 把槽置为禁止继承，提交时即使旧键相同也不会复制旧孩子。
  void reset_child_ptr(btreenode_pos_t pos) {
    children[pos] = get_reserved_ptr<T, node_key_t>();
  }

protected:
  // 创建时各槽为空，允许后续读回或从稳定来源继承。
  ParentNode(btreenode_pos_t capacity)
    : children(capacity, nullptr) {}
  // 复制父节点只保留槽容量，避免提前共享旧孩子的裸指针。
  ParentNode(const ParentNode &rhs)
    : children(rhs.children.capacity(), nullptr) {}
  // 按已加载的有效条目数补足槽位。
  void sync_children_capacity() {
    auto &me = down_cast();
    maybe_expand_children(me.get_size());
  }

  // 根据旧节点不可见的原因定位当前事务的替代版本。
  TCachedExtentRef<T> find_pending_version(
    Transaction &t, node_key_t key, CachedExtent::viewable_state_t &hint) {
    auto &me = down_cast();
    // 只从稳定版本向待提交版本查找。
    assert(me.is_stable());
    // 普通修改保持单一前身关系，可直接按事务标识找副本。
    if (hint == CachedExtent::viewable_state_t::stable_become_pending) {
      auto mut_iter = me.mutation_pending_extents.find(
	t.get_trans_id(), trans_spec_view_t::cmp_t());
      assert(mut_iter != me.mutation_pending_extents.end());
      // 同一事务不能同时沿普通修改和结构替换两条路径解析此节点。
      assert(copy_dests_by_trans.find(
        t.get_trans_id(), trans_spec_view_t::cmp_t()) ==
          copy_dests_by_trans.end());
      // 返回已登记的修改副本，无需按键二次定位。
      return static_cast<T*>(&(*mut_iter));
    }
    // 旧节点已退役时，替代范围可能分散到多个新节点。
    ceph_assert(hint == CachedExtent::viewable_state_t::stable_become_retired);
    // 先选当前事务登记的目标组。
    auto iter = copy_dests_by_trans.find(
      t.get_trans_id(), trans_spec_view_t::cmp_t());
    ceph_assert(iter != copy_dests_by_trans.end());
    auto &copy_dests = static_cast<copy_dests_t&>(*iter);
    // 找到起点不小于目标键的第一个节点。
    auto it = copy_dests.dests_by_key.lower_bound(key);
    // 未精确命中起点时，只有前一个范围可能覆盖目标键。
    if (it == copy_dests.dests_by_key.end() || (*it)->get_begin() > key) {
      ceph_assert(it != copy_dests.dests_by_key.begin());
      --it;
    }
    // 回退后必须验证半开区间，防止把间隙误归给前驱。
    ceph_assert((*it)->get_begin() <= key && key < (*it)->get_end());
    return *it;
  }

  // 遍历除当前事务之外的所有目标组，供调用者处理其他视图。
  template <typename Func>
  void for_each_copy_dest_set(Transaction &t, Func &&f) {
    // 每轮取一个稳定节点上登记的事务视图。
    for (auto &dests : copy_dests_by_trans) {
      assert(dests.t != nullptr);
      // 当前事务自己的替代关系由本次更新负责。
      if (dests.t->get_trans_id() == t.get_trans_id()) {
        continue;
      }
      auto &copy_dests = static_cast<copy_dests_t&>(dests);
      // 对其他事务逐组调用传入操作。
      std::invoke(f, copy_dests);
    }
  }

  // 在稳定来源上反向登记一个待提交目标。
  void add_copy_dest(Transaction &t, TCachedExtentRef<T> dest) {
    // 方向固定为稳定源指向待提交节点。
    ceph_assert(down_cast().is_stable());
    ceph_assert(dest->is_pending());
    auto tid = t.get_trans_id();
    // 按事务标识找到可复用的组或新组的插入位置。
    auto iter = copy_dests_by_trans.lower_bound(
      tid, trans_spec_view_t::cmp_t());
    // 存在后继时要求它仍关联有效事务对象。
    if (iter != copy_dests_by_trans.end()) {
      assert(iter->t != nullptr);
    }
    // 到达末尾或遇到更大的标识，都表示该事务首次登记。
    if (iter == copy_dests_by_trans.end() ||
	iter->t->get_trans_id() != tid) {
      // 由事务持有新视图，稳定节点只把它挂入侵入式索引。
      iter = copy_dests_by_trans.insert_before(
	iter, t.add_transactional_view<copy_dests_t>(t));
    }
    auto &copy_dests = static_cast<copy_dests_t&>(*iter);
    // 将目标按范围起点加入该事务的第二层索引。
    [[maybe_unused]] auto [it, inserted] =
      copy_dests.dests_by_key.insert(dest);
    // 同一起点重复登记只允许指向同一对象。
    assert(inserted || it->get() == dest.get());
  }

  // 中间目标再次参与结构变化时，撤下对应的反向登记。
  void del_copy_dest(Transaction &t, TCachedExtentRef<T> dest) {
    auto iter = copy_dests_by_trans.find(
      t.get_trans_id(), trans_spec_view_t::cmp_t());
    // 删除要求该事务已经建立过目标组。
    ceph_assert(iter != copy_dests_by_trans.end());
    auto &copy_dests = static_cast<copy_dests_t&>(*iter);
    auto it = copy_dests.dests_by_key.find(dest);
    // 指定目标必须仍在组中，不能重复撤销。
    ceph_assert(it != copy_dests.dests_by_key.end());
    // 仅移除该目标，保留同一事务的其他替代节点。
    copy_dests.dests_by_key.erase(dest);
  }

  // 为真实孩子建立指向当前父版本的共享回链。
  void set_child_ptracker(BaseChildNode<T, node_key_t> *child) {
    // 首个孩子接入时才分配跟踪器。
    if (!this->my_tracker) {
      auto &me = down_cast();
      this->my_tracker = new parent_tracker_t(&me);
    }
    // 所有兄弟持有同一对象，换父时释放各自原有的引用。
    child->reset_parent_tracker(this->my_tracker);
  }

  // 删除条目时同步左移孩子数组，被删孩子失效时自行解除回链。
  void remove_child_ptr(btreenode_pos_t offset) {
    auto &me = down_cast();
    LOG_PREFIX(ParentNode::remove_child_ptr);
    auto raw_children = children.data();
    // 只有归属事务的节点才能修改槽布局。
    assert(me.t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, total size {}, extent {}",
      me.t->get_trans_id(),
      offset,
      me.get_size(),
      (void*)raw_children[offset]);
    // parent tracker of the child being removed will be
    // reset when the child is invalidated, so no need to
    // reset it here
    // 按删除前的条目数计算尾段长度，最后一个槽无需搬移。
    std::memmove(
      &raw_children[offset],
      &raw_children[offset + 1],
      (me.get_size() - offset - 1) * sizeof(BaseChildNode<T, node_key_t>*));
    // 搬移完再评估缩容，避免提前截掉尾段。
    maybe_shink_children();
  }

  // 重写建立稳定来源关系，同时保留事务已新增的孩子。
  void on_rewrite(Transaction &t, T &foreign_extent) {
    auto &me = down_cast();
    // 稳定节点本身就是重写所需的唯一来源。
    if (foreign_extent.is_stable()) {
      // 先让来源能按事务反查新节点，再让新节点持有来源。
      foreign_extent.add_copy_dest(t, &me);
      copy_sources.emplace(&foreign_extent);
    } else {
      // 已修改过的节点必须追溯到稳定前身作为复制来源。
      ceph_assert(foreign_extent.is_mutation_pending());
      auto copy_source =
	foreign_extent.get_prior_instance()->template cast<T>();
      // 在稳定前身上登记重写目标，绕开即将被替换的修改副本。
      copy_source->add_copy_dest(t, &me);
      copy_sources.emplace(copy_source);
      // 接走修改副本中已经写入的孩子和保留标记。
      children = std::move(foreign_extent.children);
      // 这些孩子的回链也必须从旧副本转到当前节点。
      adjust_ptracker_for_children();
    }
  }

  // 批量搬移指针后逐一修正真实孩子的父引用。
  void adjust_ptracker_for_children() {
    auto &me = down_cast();
    auto begin = children.begin();
    // 只遍历有效键对应的槽，忽略预留容量。
    auto end = begin + me.get_size();
    ceph_assert(end <= children.end());
    for (auto it = begin; it != end; it++) {
      auto child = *it;
      // 空槽与保留标记都没有可改的反向链接。
      if (is_valid_child_ptr(child)) {
	set_child_ptracker(child);
      }
    }
  }

  // 为待提交节点中尚未填入的槽找到覆盖该键的稳定来源。
  T& get_stable_for_key(node_key_t key) const {
    auto &me = down_cast();
    ceph_assert(me.is_pending());
    // 普通修改直接沿唯一前身查找。
    if (me.is_mutation_pending()) {
      return *me.get_prior_instance()->template cast<T>();
    } else {
      // 新节点可能横跨多个旧范围，必须已记录来源。
      ceph_assert(!copy_sources.empty());
      // 取首个大于目标键的起点再回退，得到最靠右的候选来源。
      auto it = copy_sources.upper_bound(key);
      it--;
      auto &copy_source = *it;
      // 只有实际覆盖目标键的来源才能用于补链。
      ceph_assert(copy_source->is_in_range(key));
      return *copy_source;
    }
  }

  // 将结构变化前的来源归并到新目标，并维护反向索引。
  static void push_copy_sources(
    Transaction &t,
    T &dest,
    T &src)
  {
    // 目标必须是事务新建、尚未提交的节点。
    ceph_assert(dest.is_initial_pending());
    // 稳定输入可直接与新目标建立双向关系。
    if (src.is_stable()) {
      src.add_copy_dest(t, &dest);
      dest.copy_sources.emplace(&src);
    } else if (src.is_mutation_pending()) {
      // 修改副本只贡献它的稳定前身。
      auto copy_src =
	src.get_prior_instance()->template cast<T>();
      // 在前身登记新目标，并使目标保活前身。
      copy_src->add_copy_dest(t, &dest);
      dest.copy_sources.emplace(copy_src);
    } else {
      // 连续调整树结构时展开中间节点已收集的来源。
      ceph_assert(src.is_initial_pending());
      // 每个稳定来源都须能反查新的目标。
      for (auto &cs : src.copy_sources) {
	cs->add_copy_dest(t, &dest);
      }
      // 按起点合并来源集合，避免重复持有同一范围。
      dest.copy_sources.insert(
	src.copy_sources.begin(),
	src.copy_sources.end());
    }
  }

  // 把源槽的半开区间复制到目标偏移，同时转接孩子的父关系。
  static void move_child_ptrs(
    T &dest,
    T &src,
    size_t dest_start,
    size_t src_start,
    size_t src_end)
  {
    // 起止参数按槽计数，搬移长度需换算成指针数组的字节数。
    std::memmove(
      dest.children.data() + dest_start,
      src.children.data() + src_start,
      (src_end - src_start) * sizeof(BaseChildNode<T, node_key_t>*));

    // 要求搬移区间非空且不越过源数组末端。
    ceph_assert(src_start < src_end);
    ceph_assert(src.children.size() >= src_end);
    // 逐个检查刚复制的源槽，原数组内容并未被清零。
    for (auto it = src.children.begin() + src_start;
	it != src.children.begin() + src_end;
	it++)
    {
      auto child = *it;
      // 仅真实孩子需要改认目标为父节点。
      if (is_valid_child_ptr(child)) {
	dest.set_child_ptracker(child);
      }
    }
  }

  // 分裂时按键数组的同一分界将事务内子槽分到左右节点。
  void split_child_ptrs(
    Transaction &t,
    T &left,
    T &right)
  {
    auto &me = down_cast();
    // 新节点接收第一批孩子前应没有跟踪器。
    assert(!left.my_tracker);
    assert(!right.my_tracker);
    // 分界下标也是左节点要容纳的条目数。
    btreenode_pos_t pivot = me.get_node_split_pivot();
    // 左右分别按分界前后的条目数扩容。
    left.maybe_expand_children(pivot);
    right.maybe_expand_children(me.get_size() - pivot);
    // 稳定节点仍供其他视图使用，只立即搬移待提交节点的链接。
    if (me.is_pending()) {
      // 分界之前的槽保留原下标。
      move_child_ptrs(left, me, 0, 0, pivot);
      // 分界及之后的槽从右节点的零号位重新排列。
      move_child_ptrs(right, me, 0, pivot, me.get_size());
      // 旧节点不再提供已迁走孩子的共享回链。
      my_tracker = nullptr;
    }
  }

  // 分裂后以两个新目标替换原先的一条目标登记。
  void adjust_copy_src_dest_on_split(
    Transaction &t,
    T &left,
    T &right)
  {
    auto &me = down_cast();
    // 若被分裂者本身是中间目标，先从各稳定来源撤销它。
    if (me.is_initial_pending()) {
      for (auto &cs : copy_sources) {
	cs->del_copy_dest(t, &me);
      }
    }

    // 左节点继承原来源，读时再按键选择。
    push_copy_sources(t, left, me);
    // 右节点同样登记，确保旧节点能反查分裂后的两侧。
    push_copy_sources(t, right, me);
  }

  // 将左右两组槽拼接到一个新父节点。
  void merge_child_ptrs(
    Transaction &t,
    T &left,
    T &right)
  {
    auto &me = down_cast();
    ceph_assert(!my_tracker);

    // 即便一侧仍稳定，也要为它在最终数组中留足位置。
    maybe_expand_children(left.get_size() + right.get_size());
    // 左侧待提交的链接放在数组开头。
    if (left.is_pending()) {
      move_child_ptrs(me, left, 0, 0, left.get_size());
      // 左侧孩子已经转接，旧跟踪器入口不再使用。
      left.my_tracker = nullptr;
    }

    // 右侧待提交的链接从左侧有效条目数之后开始。
    if (right.is_pending()) {
      move_child_ptrs(me, right, left.get_size(), 0, right.get_size());
      // 右侧也放弃旧的跟踪器入口。
      right.my_tracker = nullptr;
    }
  }

  // 合并时撤销两侧中间目标的反向登记，再汇集稳定来源。
  void adjust_copy_src_dest_on_merge(
    Transaction &t,
    T &left,
    T &right)
  {
    auto &me = down_cast();

    // 左侧若已经历结构变化，逐一解除旧目标关系。
    if (left.is_initial_pending()) {
      for (auto &cs : left.copy_sources) {
	cs->del_copy_dest(t, &left);
      }
    }
    // 右侧独立判断，两侧不一定处于相同版本状态。
    if (right.is_initial_pending()) {
      for (auto &cs : right.copy_sources) {
	cs->del_copy_dest(t, &right);
      }
    }
    // 先登记左侧来源并保留其引用。
    push_copy_sources(t, me, left);
    // 再并入右侧来源，重复来源由有序集合去重。
    push_copy_sources(t, me, right);
  }

  // 把左右条目视为连续序列，以新分界重新分配待提交链接。
  static void balance_child_ptrs(
    Transaction &t,
    T &left,
    T &right,
    uint32_t pivot_idx,
    T &replacement_left,
    T &replacement_right)
  {
    size_t l_size = left.get_size();
    size_t r_size = right.get_size();

    // 分界必须移动，否则没有条目需要跨节点调整。
    ceph_assert(pivot_idx != l_size);
    // 新左侧占分界前的槽，右侧占余下的槽。
    replacement_left.maybe_expand_children(pivot_idx);
    replacement_right.maybe_expand_children(r_size + l_size - pivot_idx);

    // 两个替代节点都应从尚无回链的状态开始接收孩子。
    assert(!replacement_left.my_tracker);
    assert(!replacement_right.my_tracker);
    // 分界左移时，旧左侧尾段成为新右侧前缀。
    if (pivot_idx < l_size) {
      // deal with left
      // 只有待提交左节点需要立即拆分指针。
      if (left.is_pending()) {
	// 保留旧左侧前缀作为新左侧全部内容。
	move_child_ptrs(replacement_left, left, 0, 0, pivot_idx);
	// 移出的尾段从新右侧零号槽开始。
	move_child_ptrs(replacement_right, left, 0, pivot_idx, l_size);
	left.my_tracker = nullptr;
      }

      // deal with right
      // 旧右侧若有待提交链接，接在移入的左侧尾段之后。
      if (right.is_pending()) {
	move_child_ptrs(replacement_right, right, l_size - pivot_idx, 0, r_size);
	right.my_tracker= nullptr;
      }
    } else {
      // deal with left
      // 分界右移时，原左侧的待提交链接整体保留在新左侧。
      if (left.is_pending()) {
	move_child_ptrs(replacement_left, left, 0, 0, l_size);
	left.my_tracker = nullptr;
      }

      // deal with right
      // 旧右侧若为待提交版本，按移入左侧的条目数切开。
      if (right.is_pending()) {
	// 右侧前缀填入新左侧尾部。
	move_child_ptrs(replacement_left, right, l_size, 0, pivot_idx - l_size);
	// 剩余右侧链接从新右侧零号槽重新排列。
	move_child_ptrs(replacement_right, right, 0, pivot_idx - l_size, r_size);
	right.my_tracker= nullptr;
      }
    }
  }

  // 依照与槽搬移相同的分界，重建两侧稳定来源和替代目标的关系。
  static void adjust_copy_src_dest_on_balance(
    Transaction &t,
    T &left,
    T &right,
    uint32_t pivot_idx,
    T &replacement_left,
    T &replacement_right)
  {
    size_t l_size = left.get_size();

    // 左侧若为旧的中间目标，先从所有来源注销。
    if (left.is_initial_pending()) {
      for (auto &cs : left.copy_sources) {
	cs->del_copy_dest(t, &left);
      }
    }
    // 右侧若为旧的中间目标也须在登记替代者前注销。
    if (right.is_initial_pending()) {
      for (auto &cs : right.copy_sources) {
	cs->del_copy_dest(t, &right);
      }
    }

    // 分界落在旧左侧内部，两边都需要旧左侧来源。
    if (pivot_idx < l_size) {
      // deal with left
      // 新左侧只继承旧左侧的来源。
      push_copy_sources(t, replacement_left, left);
      // 新右侧先继承跨过分界的左侧来源。
      push_copy_sources(t, replacement_right, left);
      // deal with right
      // 原右侧范围全部落入新右侧。
      push_copy_sources(t, replacement_right, right);
    } else {
      // deal with left
      // 分界右移时旧左侧全部归入新左侧。
      push_copy_sources(t, replacement_left, left);
      // deal with right
      // 新左侧还需能查到从右侧移入的键。
      push_copy_sources(t, replacement_left, right);
      // 新右侧保留对原右侧来源的访问。
      push_copy_sources(t, replacement_right, right);
    }
  }
#ifndef NDEBUG
  bool is_children_empty() const {
    for (auto it = children.begin();
	it != children.begin() + down_cast().get_size();
	it++) {
      if (is_valid_child_ptr(*it) && (*it)->_is_valid()) {
	return false;
      }
    }
    return true;
  }
#endif

  // 接管稳定前身的共享跟踪器，让已有孩子一起转向新父版本。
  void set_children_from_prior_instance() {
    auto &me = down_cast();
    assert(me.get_prior_instance());
    auto &prior = *me.get_prior_instance()->template cast<T>();
    // 没有跟踪器的旧版本不应还挂着有效孩子。
    assert(prior.my_tracker || prior.is_children_empty());

    // 仅在旧版本确有回链时才需接管。
    if (prior.my_tracker) {
      // 改写共享对象中的强引用，旧孩子无需逐一换跟踪器。
      prior.my_tracker->reset_parent(&me);
      // 将新父节点的跟踪器入口切到接管的对象。
      my_tracker = prior.my_tracker;
      // All my initial pending children is pointing to the original
      // tracker which has been dropped by the above line, so need
      // to adjust them to point to the new tracker
      // 本事务新增的孩子此前使用另一跟踪器，须单独重新挂接。
      adjust_ptracker_for_children();
    }
    assert(my_tracker || is_children_empty());
  }

  // 顺序对齐稳定来源和本地键，只给保留下来的空槽补指针。
  template<typename iter_t>
  btreenode_pos_t copy_children_from_stable_source(
    T &source,
    iter_t foreign_start_it,
    iter_t foreign_end_it,
    iter_t local_start_it) {
    auto &me = down_cast();
    // 两个游标独立前进，插入和删除可能使相同键的下标不同。
    auto foreign_it = foreign_start_it, local_it = local_start_it;
    // 到达来源截断位置或本地条目末尾即结束本段。
    while (foreign_it != foreign_end_it
	  && local_it.get_offset() < me.get_size())
    {
      auto &child = children[local_it.get_offset()];
      // 键相等才允许沿用来源的槽内容。
      if (foreign_it.get_key() == local_it.get_key()) {
	// the foreign key is preserved
	// 本地新孩子和非空保留标记都优先于旧指针。
	if (!child) {
	  // 复制的是缓存链接，来源未缓存时本地仍可为空。
	  child = source.children[foreign_it.get_offset()];
	  // child can be either valid if present, nullptr if absent,
	  // or reserved ptr.
	}
	// 同一键已处理，两边一起推进。
	foreign_it++;
	local_it++;
      } else if (foreign_it.get_key() < local_it.get_key()) {
	// 来源键更小时该键已从本地删除，只跳过来源项。
	// the foreign key has been removed, because, if it hasn't,
	// there must have been a local key before the one pointed
	// by the current "local_it" that's equal to this foreign key
	// and has pushed the foreign_it forward.
	foreign_it++;
      } else {
	// the local key must be a newly inserted one.
	// 本地键更小时保留新插入的槽，来源留给下一轮比较。
	local_it++;
      }
    }
    // 返回本地续扫下标，下一段来源无需从头匹配。
    return local_it.get_offset();
  }

  // 沿键序拼接多个稳定来源与当前节点相交的部分。
  void copy_children_from_stable_sources() {
    // 全新节点没有旧来源，已有本地槽即可使用。
    if (!copy_sources.empty()) {
      auto &me = down_cast();
      // 从起点不晚于本节点起点的最后一个来源开始。
      auto it = --copy_sources.upper_bound(me.get_begin());
      auto &cs = *it;
      // 首个来源跳过位于本节点范围之前的键。
      btreenode_pos_t start_pos = cs->lower_bound(me.get_begin()).get_offset();
      // 首段没有可复制条目时，从下一来源的首槽开始。
      if (start_pos == cs->get_size()) {
	it++;
	start_pos = 0;
      }
      // 本地游标跨来源保留，避免重复扫描前面已匹配的键。
      btreenode_pos_t local_next_pos = 0;
      // 逐个来源计算本次允许复制的半开槽范围。
      for (; it != copy_sources.end(); it++) {
	auto& copy_source = *it;
	auto end_pos = copy_source->get_size();
	// 本节点终点落在来源内部时，排除该终点及之后的键。
	if (copy_source->is_in_range(me.get_end())) {
	  end_pos = copy_source->lower_bound(me.get_end()).get_offset();
	}
	// 分别建立本地续扫位置和来源的起止游标。
	auto local_start_iter = me.iter_idx(local_next_pos);
	auto foreign_start_iter = copy_source->iter_idx(start_pos);
	auto foreign_end_iter = copy_source->iter_idx(end_pos);
	// 合并本段并记下下一个尚未处理的本地槽。
	local_next_pos = copy_children_from_stable_source(
	  *copy_source, foreign_start_iter, foreign_end_iter, local_start_iter);
	// 已在来源中途截断时，后续来源不再需要扫描。
	if (end_pos != copy_source->get_size()) {
	  break;
	}
	// 后续完整来源从零号槽开始。
	start_pos = 0;
      }
    }
  }

  // for mutation pending and rewritten extents
  // 普通修改和重写都可从唯一前身接管回链并补齐孩子。
  void take_children_from_prior_instance() {
    auto &me = down_cast();
    // 对重写要求只有一个稳定来源。
    assert(me.is_mutation_pending() ? true : copy_sources.size() == 1);
    auto prior = me.get_prior_instance()->template cast<T>();
    // 重写登记的来源必须正是此节点的前身。
    assert(
      me.is_mutation_pending()
	? true
	: copy_sources.begin()->get() == prior.get());
    // 先统一跟踪器，使继承来的孩子已能回溯到新父版本。
    me.set_children_from_prior_instance();
    // 再按键匹配前身全部条目，保留本地显式更新。
    auto copied = me.copy_children_from_stable_source(
      *prior, prior->begin(), prior->end(), me.begin());
    // 返回值是本地游标位置，不能越过有效条目。
    ceph_assert(copied <= me.get_size());
  }

  // for inital pending extents created by tree node split/merge/balance
  // 结构调整生成的新节点需要从多个来源重新组织孩子。
  void take_children_from_stable_sources() {
    // 先把各来源中保留的键对齐到新槽。
    copy_children_from_stable_sources();
    // 来源可能各有跟踪器，补齐后统一改指新父节点。
    adjust_ptracker_for_children();
  }

  // 在新节点提交准备阶段完成链接接管，普通修改另走替换回调。
  void prepare_commit() {
    auto &me = down_cast();
    // 只处理首次写入的待提交版本。
    if (me.is_initial_pending()) {
      // 重写保留唯一前身，可复用它的共享跟踪器。
      if (me.is_rewrite()) {
	take_children_from_prior_instance();
      } else {
	// 分裂、合并或再平衡产生的新节点按来源范围拼接。
	take_children_from_stable_sources();
      }
      // 调试构建下核对真实孩子起点与槽键一致。
      assert(me.validate_stable_children());
      // 完成补链后释放新节点持有的稳定来源引用。
      me.copy_sources.clear();
    }
  }

#ifndef NDEBUG
  bool validate_stable_children() {
    LOG_PREFIX(FixedKVInternalNode::validate_stable_children);
    auto &me = down_cast();
    if (this->children.empty()) {
      return false;
    }

    for (auto i : me) {
      auto child = this->children[i.get_offset()];
      if (is_valid_child_ptr(child) && child->node_begin() != i.get_key()) {
	SUBERROR(seastore_fixedkv_tree,
	  "stable child not valid: child {}, key {}",
	  *dynamic_cast<CachedExtent*>(child),
	  i.get_key());
	ceph_abort();
	return false;
      }
    }
    return true;
  }
#endif

  // 普通修改替换旧版本时接管孩子，重写已在准备提交时处理。
  void on_replace_prior() {
    auto &me = down_cast();
    ceph_assert(!me.is_rewrite());
    // 继承前身的共享回链并填补未改动的子槽。
    take_children_from_prior_instance();
    assert(me.validate_stable_children());
  }

  // 仅探查缓存中的事务视图，缺失时不发起读盘。
  CachedExtentRef peek_child(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    btreenode_pos_t pos,
    node_key_t key) const
  {
    auto &me = down_cast();
    assert(children.capacity());
    // 探查使用当前父版本中与键对应的槽。
    assert(key == down_cast().iter_idx(pos).get_key());
    auto child = children[pos];
    // 保留槽明确不挂孩子，不能再向旧版本回查。
    if (is_reserved_ptr(child)) {
      return nullptr;
    } else if (is_valid_child_ptr(child)) {
      // 有本地指针时直接查询其事务视图。
      return etvr.peek_extent_viewable_by_trans(
	t, dynamic_cast<CachedExtent*>(child));
    } else if (me.is_pending()) {
      // 待提交节点的空槽允许沿稳定来源再查一次。
      auto &sparent = me.get_stable_for_key(key);
      // 根据键重新定位来源槽，不能假定两版下标相同。
      auto spos = sparent.lower_bound(key).get_offset();
      auto child = sparent.children[spos];
      // 只有真实来源指针才能交给缓存选择视图。
      if (is_valid_child_ptr(child)) {
	return etvr.peek_extent_viewable_by_trans(
	  t, dynamic_cast<CachedExtent*>(child));
      } else {
	// 来源也未挂真实孩子，探查到此结束。
	return nullptr;
      }
    } else {
      // 稳定节点没有更早的来源可回查。
      return nullptr;
    }
  }

  // children are considered stable if any of the following case is true:
  // 1. The child extent is absent in cache
  // 2. The child extent is (data) stable
  //
  // For reserved mappings, the return values are undefined.
  // 调用方排除保留映射后，可选择检查整个区或仅检查数据稳定性。
  bool is_child_stable(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    btreenode_pos_t pos,
    node_key_t key,
    bool data_only = false) const {
    // 先查看本事务能见的孩子，避免用旧版本判断。
    auto extent = peek_child(t, etvr, pos, key);
    // 缓存缺失按稳定处理，不为状态判断加载区。
    if (!extent) {
      return true;
    }
    // 仅看数据时，重映射但内容未变的已有区也算稳定。
    if (data_only) {
      return extent->is_data_stable();
    } else {
      // 完整稳定性则要求区本身已处于稳定状态。
      return extent->is_stable();
    }
  }

  // 判断事务视图中的孩子是否正在等待首次提交。
  bool is_child_initial_pending(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    btreenode_pos_t pos,
    node_key_t key) const {
    auto extent = peek_child(t, etvr, pos, key);
    // 缓存里没有孩子就没有可见的首次写入状态。
    if (!extent) {
      return false;
    }
    // 普通修改副本不属于首次写入。
    return extent->is_initial_pending();
  }

  // 非拥有入口由最后一个持有跟踪器的孩子负责清理。
  parent_tracker_t<T>* my_tracker = nullptr;
  // 每个键对应一个裸指针槽，空值可继承，保留标记禁止继承。
  std::vector<BaseChildNode<T, node_key_t>*> children;

private:
  // 取得具体父类型以访问树布局和缓存版本。
  T& down_cast() {
    return *static_cast<T*>(this);
  }
  // 只读查询沿同一继承关系访问具体节点。
  const T& down_cast() const {
    return *static_cast<const T*>(this);
  }
  // 根据节点类型选择分批扩容或固定容量校验。
  void maybe_expand_children(size_t size) {
    // 非零增长单位表示槽数组可按批扩展。
    if constexpr (T::CHILD_VEC_UNIT) {
      // 需求超过当前容量才向上取整并增加槽位。
      if (size > children.capacity()) {
	children.resize(p2roundup(size, (size_t)T::CHILD_VEC_UNIT));
      }
    } else {
      // children.capacity() is static and assigned upon construction
      // 固定布局的槽数在构造时已确定，越界属于布局错误。
      assert(size <= children.capacity());
    }
  }
  // 删除后只对支持动态槽数的节点考虑缩容。
  void maybe_shink_children() {
    if constexpr (T::CHILD_VEC_UNIT) {
      auto &me = down_cast();
      // 容量超过一批且使用量低于三分之一才触发收缩。
      if (children.capacity() > T::CHILD_VEC_UNIT &&
	  me.get_size() < (children.capacity() / 3 /*should be parameterized*/)) {
	// 保留向上取整到整批的槽数，再请求释放多余容量。
	children.resize(p2roundup(me.get_size(), T::CHILD_VEC_UNIT));
	children.shrink_to_fit();
      }
    }
  }

  // 新节点持有同层稳定来源，按起点定位尚未继承的链接。
  std::set<TCachedExtentRef<T>, Comparator> copy_sources;

  // 复用按事务标识排序的侵入式视图集合。
  using trans_view_set_t = trans_spec_view_t::trans_view_set_t;
  // 稳定节点借此反查每个事务中替代自身的目标组。
  trans_view_set_t copy_dests_by_trans;
  template <typename, typename, typename>
  friend class ChildNode;
  template <typename>
  friend class parent_tracker_t;
  template <typename>
  friend class child_pos_t;
#ifdef UNIT_TESTS_BUILT
  template <typename, typename, typename, typename, typename, size_t>
  friend class FixedKVBtree;
#endif
};

// ChildNodes are non-root nodes in the tree or extents that
// have parents, e.g. LogicalCachedExtents have LBALeafnodes
// as the parents, so they are ChildNodes.
// 普通树节点或逻辑区通过父跟踪器回溯到本事务可见的父版本。
template <typename ParentT, typename T, typename key_t>
class ChildNode : public BaseChildNode<ParentT, key_t> {
public:
  // 向上访问也可能因事务中断或输入输出错误而失败。
  using get_parent_node_iertr = get_child_iertr;
  // 成功时返回保活父节点的具体类型引用。
  using get_parent_node_ret =
    get_parent_node_iertr::future<TCachedExtentRef<ParentT>>;
  // 按孩子起始键选择父版本，兼容父节点已经分裂的情况。
  get_parent_node_ret get_parent_node(
    Transaction &t,
    ExtentTransViewRetriever &etvr)
  {
    auto &me = down_cast();
    // 已有回链就从当前孩子直接向上查询。
    if (this->has_parent_tracker()) {
      return this->_get_parent_node(t, etvr, me.get_begin());
    } else {
      // 尚未接管父链接的普通修改副本必须借用前身。
      assert(me.is_mutation_pending());
      auto prior = me.get_prior_instance()->template cast<T>();
      // 从前身的跟踪器出发，仍按当前事务解析可见父节点。
      return prior->_get_parent_node(t, etvr, prior->get_begin());
    }
  }

protected:
  // 失效时放下共享引用，避免经废弃版本回溯。
  void on_invalidated() {
    this->reset_parent_tracker();
  }
  // 将前身的父关系转给当前孩子并修正父槽。
  void take_parent_from_prior() {
    _take_parent_from_prior();
  }
  // 普通修改在替换前身时才执行父链接交接。
  void on_replace_prior() {
    take_parent_from_prior();
  }
  // destroy() is allowed to be skipped for the pending extents,
  // because they will be destroyed altogether with their parents
  // upon transaction invalidation.
  // 稳定非根孩子析构前清除父槽，避免缓存保留悬空指针。
  void destroy() {
    assert(!down_cast().is_btree_root());
    assert(this->has_parent_tracker());
    // 按当前父布局重新定位，不能缓存结构调整前的下标。
    auto off = get_parent_pos();
    auto parent = this->peek_parent_node();
    // 仅允许删除仍指向自身的链接，不能抹去替代版本。
    assert(parent->children[off] == &down_cast());
    // 留空后后续下降可重新按需加载孩子。
    parent->children[off] = nullptr;
  }
private:
  // 通过具体孩子访问其缓存状态与树键。
  T& down_cast() {
    return *static_cast<T*>(this);
  }
  // 只读状态查询保持孩子的常量限定。
  const T& down_cast() const {
    return *static_cast<const T*>(this);
  }

  // 先等待父节点可访问，再按键解析当前事务中的父版本。
  get_parent_node_ret _get_parent_node(
    Transaction &t,
    ExtentTransViewRetriever &etvr,
    key_t key)
  {
    // 父节点可能仍在写入，等待失败时跳过后续成功回调。
    return etvr.maybe_wait_accessible(
      t, *this->peek_parent_node()
    ).si_then([&t, key, this] {
      // 等待期间共享跟踪器可能改向，恢复后必须重新取父引用。
      auto parent = this->peek_parent_node();
      // 即使原父节点已被替代，也只把解析出的实际节点交回调用方。
      return parent->resolve_transaction(t, key).second;
    });
  }

  // 替换非根孩子时同时更新向上的共享引用和向下的裸指针。
  void _take_parent_from_prior() {
    auto &me = down_cast();
    assert(!me.is_btree_root());
    // 旧实例仍记录着稳定父节点的跟踪器。
    auto &prior = static_cast<T&>(*me.get_prior_instance());
    // 复制引用后新孩子与原兄弟共享父链接。
    this->parent_tracker = prior.BaseChildNode<ParentT, key_t>::parent_tracker;
    assert(this->has_parent_tracker());
    // 用新孩子起点查找当前父槽。
    auto off = get_parent_pos();
    auto parent = this->peek_parent_node();
    // 改写前核对父槽仍属于本次被替换的旧实例。
    assert(me.get_prior_instance().get() ==
	   dynamic_cast<CachedExtent*>(parent->children[off]));
    // 此后从父节点下降将命中新版本。
    parent->children[off] = &me;
  }

  // 由孩子起点恢复父节点中的条目偏移。
  btreenode_pos_t get_parent_pos() const {
    auto &me = down_cast();
    auto parent = this->peek_parent_node();
    assert(parent);
    //TODO: can this search be avoided?
    // 父槽键应与孩子负责的范围起点一致。
    auto key = me.get_begin();
    auto iter = parent->lower_bound(key);
    // 如果定位到更大的键，回退一个条目再核实。
    if (iter.get_key() > key) {
      assert(iter != parent->end());
      iter--;
    }
    // 回退后也必须精确匹配，不能只凭范围相邻认定父槽。
    assert(iter.get_key() == me.get_begin());
    return iter.get_offset();
  }
  // 向父节点暴露具体孩子是否尚未失效。
  bool _is_valid() const final {
    return down_cast().is_valid();
  }
  // 补链时使用完整的稳定状态判断。
  bool _is_stable() const final {
    return down_cast().is_stable();
  }
  // 将具体区的可修改状态交给通用父槽接口。
  bool _is_mutable() const final {
    return down_cast().is_mutable();
  }
  // 识别已有区重映射后尚未修改的状态。
  bool _is_exist_clean() const final {
    return down_cast().is_exist_clean();
  }
  // 识别已有区重映射后又被修改的状态。
  bool _is_exist_mutation_pending() const final {
    return down_cast().is_exist_mutation_pending();
  }
  // 转发孩子是否仍有未完成的输入输出。
  bool _is_pending_io() const final {
    return down_cast().is_pending_io();
  }
  // 取具体孩子的范围起点供父槽校验。
  key_t node_begin() const final {
    return down_cast().get_begin();
  }
};

template <typename T>
std::ostream &operator<<(std::ostream &out, const parent_tracker_t<T> &tracker) {
  return out << "tracker_ptr=" << (void*)&tracker
	     << ", parent_ptr=" << (void*)tracker.get_parent().get();
}

} // namespace crimson::os::seastore
