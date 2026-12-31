// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sys/mman.h>
#include <memory>
#include <string.h>


#include "include/buffer.h"

#include "crimson/common/fixed_kv_node_layout.h"
#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/cached_extent.h"

#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/btree/fixed_kv_btree.h"
#include "crimson/os/seastore/root_block.h"

namespace crimson::os::seastore {

/**
 * FixedKVNode
 *
 * Base class enabling recursive lookup between internal and leaf nodes.
 */
// 内部节点和叶节点共用缓存区间的生命周期，按同一种键递归查找。
template <typename node_key_t>
struct FixedKVNode : CachedExtent {
  // 通过基类引用持有节点，查找时可暂不区分内部层和叶层。
  using FixedKVNodeRef = TCachedExtentRef<FixedKVNode>;
  // 缓存节点负责的左闭右开键区间和树深度，供父子链接定位使用。
  fixed_kv_node_meta_t<node_key_t> range;

  // 根由覆盖整个键域判定，单层树的叶节点也能是根。
  bool is_btree_root() const {
    return range.is_root();
  }

  // 接管已有缓冲区，具体节点再将定长布局绑定到这块内存。
  FixedKVNode(ceph::bufferptr &&ptr)
    : CachedExtent(std::move(ptr)) {}
  // Must be identical with FixedKVNode(ptr) after on_fully_loaded()
  // 只给出区间字节数时，等完整读入后再绑定布局。
  explicit FixedKVNode(extent_len_t length)
    : CachedExtent(length) {}
  // 写副本沿用源节点的路由范围，数据缓冲区由缓存基类复制。
  FixedKVNode(const FixedKVNode &rhs)
    : CachedExtent(rhs),
      range(rhs.range) {}

  // 从当前页布局解码范围和深度，供分裂或重写后刷新范围缓存。
  virtual fixed_kv_node_meta_t<node_key_t> get_node_meta() const = 0;
  // 通过公共节点引用释放时，具体类型仍需清理树链接。
  virtual ~FixedKVNode() = default;
  // 页内容复制完毕后，由派生类按需登记复制来源并接管子指针。
  virtual void do_on_rewrite(Transaction &t, CachedExtent &extent) = 0;

  // 用页内边界判断键归属，上界本身属于右侧区间。
  bool is_in_range(const node_key_t key) const {
    return get_node_meta().is_in_range(key);
  }

  // 缓存已复制源页并记住前一版本，此处恢复树关系并校正页内地址。
  void on_rewrite(Transaction &t, CachedExtent &extent, extent_len_t off) final {
    // 源和目标必须采用相同的节点布局。
    assert(get_type() == extent.get_type());
    // 树节点整页迁移，源页内的起始字节偏移只能为零。
    assert(off == 0);
    // 从刚复制的页头取得新节点的键域，供后续按键登记复制关系。
    range = get_node_meta();
    // 仍需传入实际源版本，以便接收它在本事务内改过的子链接。
    do_on_rewrite(t, extent);
    
    /* This is a bit underhanded.  Any relative addrs here must necessarily
     * be record relative as we are rewriting a dirty extent.  Thus, we
     * are using resolve_relative_addrs with a (likely negative) block
     * relative offset to correct them to block-relative offsets adjusted
     * for our new transaction location.
     *
     * Upon commit, these now block relative addresses will be interpretted
     * against the real final address.
     */
    // 分段路径中，新页在日志记录内的位置已知，最终物理地址尚未确定。
    if (get_paddr().is_record_relative()) {
      // backend_type_t::SEGMENTED
      // 用记录起点相对新页的偏移修正子地址，子地址减去新页偏移后即可随页写出。
      resolve_relative_addrs(
	make_record_relative_paddr(0).block_relative_to(get_paddr()));
    } else {
      // backend_type_t::RANDOM_BLOCK
      // 随机块路径要求新页已取得绝对地址，跳过记录内的基准转换。
      assert(get_paddr().is_absolute());
    }
  }

  // 增量提交回调拿到记录数据区的实际起点，供内存中的相对引用定位。
  void on_delta_write(paddr_t record_block_offset) final {
    // All in-memory relative addrs are necessarily record-relative
    // 缓存要等本回调结束后才释放旧版本和事务关联。
    assert(get_prior_instance());
    assert(t != nullptr);
    // 增量里的偏移以记录为基准，不能加到被修改的旧页地址上。
    resolve_relative_addrs(record_block_offset);
  }

  // 读回完整的干净页时，页内保留的是初写时编码的块内相对地址。
  void on_clean_read() final {
    // From initial write of block, relative addrs are necessarily block-relative
    // 用本页物理起点恢复引用，后续查找即可使用实际子地址。
    resolve_relative_addrs(get_paddr());
  }

  // 父节点用缓存的下界定位本节点对应的槽。
  node_key_t get_begin() const {
    return this->range.begin;
  }
  // 返回不包含在本节点内的右边界。
  node_key_t get_end() const {
    return this->range.end;
  }
  // 由具体布局识别可换算的地址字段，反向映射叶无需换算。
  virtual void resolve_relative_addrs(paddr_t base) = 0;
  // 检查缓存节点能否沿普通父链接或根链接回到上层。
  virtual bool is_linked() const = 0;
  // 返回分裂后右页首项在原页的槽号，单位为条目。
  virtual uint16_t get_node_split_pivot() const = 0;
};

/**
 * FixedKVInternalNode
 *
 * Abstracts operations on and layout of internal nodes for the
 * FixedKVBTree.
 */
// 内部页保存分界键和子页物理地址，内存中另按相同槽号维护子指针。
template <
  size_t CAPACITY,
  typename NODE_KEY,
  typename NODE_KEY_LE,
  size_t node_size,
  typename node_type_t>
struct FixedKVInternalNode
  : FixedKVNode<NODE_KEY>,
    common::FixedKVNodeLayout<
      CAPACITY,
      fixed_kv_node_meta_t<NODE_KEY>,
      fixed_kv_node_meta_le_t<NODE_KEY_LE>,
      NODE_KEY, NODE_KEY_LE,
      paddr_t, paddr_le_t>,
    RootChildNode<RootBlock, node_type_t>,
    ParentNode<node_type_t, NODE_KEY>,
    ChildNode<node_type_t, node_type_t, NODE_KEY> {
  // 持有具体内部节点，分裂和合并后交给上层安装。
  using Ref = TCachedExtentRef<node_type_t>;
  // 公共基类按键类型区分逻辑地址树和反向映射树。
  using base_t = FixedKVNode<NODE_KEY>;
  // 跨层传递节点时用公共引用保活。
  using base_ref = typename FixedKVNode<NODE_KEY>::FixedKVNodeRef;
  // 布局按固定容量编排元数据、键和物理地址，并区分内存与小端表示。
  using node_layout_t =
    common::FixedKVNodeLayout<
      CAPACITY,
      fixed_kv_node_meta_t<NODE_KEY>,
      fixed_kv_node_meta_le_t<NODE_KEY_LE>,
      NODE_KEY,
      NODE_KEY_LE,
      paddr_t,
      paddr_le_t>;
  // 只读迭代器提供修改前的槽位，日志操作据此定位。
  using internal_const_iterator_t = typename node_layout_t::const_iterator;
  // 可写迭代器用于原地修正复制过来的子地址。
  using internal_iterator_t = typename node_layout_t::iterator;
  // 保留本层完整模板参数，便于访问同类型待提交版本。
  using this_type_t = FixedKVInternalNode<
    CAPACITY,
    NODE_KEY,
    NODE_KEY_LE,
    node_size,
    node_type_t>;
  // 作为父节点时管理子指针和跨版本复制关系。
  using parent_node_t = ParentNode<node_type_t, NODE_KEY>;
  // 子槽可统一指向下一层的内部节点或叶节点。
  using base_child_t = BaseChildNode<node_type_t, NODE_KEY>;
  // 非根内部节点通过同类型的上层节点定位父槽。
  using child_node_t = ChildNode<node_type_t, node_type_t, NODE_KEY>;
  // 根节点直接关联根块，不经普通内部页查找。
  using root_node_t = RootChildNode<RootBlock, node_type_t>;

  // 普通父跟踪器即可证明已链接，走根块路径还须同时满足根键域和根引用。
  bool is_linked() const final {
    return this->has_parent_tracker() ||
	   (this->is_btree_root() && this->has_root_parent());
  }

  // 稳定源登记复制关系，待修改源还要移交事务内的子指针并改挂跟踪器。
  void do_on_rewrite(Transaction &t, CachedExtent &extent) final {
    this->parent_node_t::on_rewrite(t, static_cast<node_type_t&>(extent));
  }

  // 已有页缓冲区时按容量初始化子槽管理并立即绑定布局。
  explicit FixedKVInternalNode(ceph::bufferptr &&ptr)
    : FixedKVNode<NODE_KEY>(std::move(ptr)),
      ParentNode<node_type_t, NODE_KEY>(CAPACITY) {
    // 布局直接访问缓存页，避免另存一份键和地址数组。
    this->set_layout_buf(this->get_bptr().c_str());
  }
  // Must be identical with FixedKVInternalNode(ptr) after on_fully_loaded()
  // 先按字节数建立缓存区间，子槽容量仍按条目数配置。
  explicit FixedKVInternalNode(extent_len_t length)
    : FixedKVNode<NODE_KEY>(length),
      ParentNode<node_type_t, NODE_KEY>(CAPACITY) {}
  // 复制节点时分别构造缓存页和父节点状态。
  FixedKVInternalNode(const FixedKVInternalNode &rhs)
    : FixedKVNode<NODE_KEY>(rhs),
      ParentNode<node_type_t, NODE_KEY>(rhs) {
    // 将布局指向副本自己的页，避免写入源版本。
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 按现有条目数取中点，右半页从该槽开始。
  uint16_t get_node_split_pivot() const final{
    return this->get_split_pivot().get_offset();
  }

  // 缓冲区更换后重新取得页首指针，供后续布局访问。
  void sync_layout_buf() {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 在缓存准备日志记录时整理新页链接，此时日志尚未提交。
  void prepare_commit(Transaction &t) final {
    // a rewritten node replaces its prior in the cache, so it takes over the
    // prior's children and root link
    // 普通事务执行父节点准备，重写事务只让实际迁移的节点接管子链接。
    if (!is_rewrite_transaction(t.get_src()) || this->is_rewrite()) {
      // 初写页从旧版本或稳定复制源补齐子指针，随后清除复制源。
      parent_node_t::prepare_commit();
    }
    // 根块在重写事务中可能仍链接旧根，只有迁移根本身才需覆盖该链接。
    if (is_rewrite_transaction(t.get_src()) &&
        this->is_rewrite() && this->is_btree_root()) {
      // 从旧根接过根块引用，让根块指向这份新页。
      this->root_node_t::set_root_parent_from_rewritten_prior();
    }
  }

  // 稳定节点单独离开缓存时，要撤销上层保留的指针。
  virtual ~FixedKVInternalNode() {
    // 待提交节点失效时会与所属事务的父节点一起清理。
    if (this->is_stable()) {
      // 根节点从根块解除链接。
      if (this->is_btree_root()) {
	this->root_node_t::destroy();
      } else {
	// 非根节点将父页中对应的子槽置空。
	this->child_node_t::destroy();
      }
    }
  }

  // 新页完成初写后，缓存已将内联页地址换成最终物理地址。
  void on_initial_write() final {
    // All in-memory relative addrs are necessarily block-relative
    // 以新页自身为基准展开块相对的子页地址。
    resolve_relative_addrs(this->get_paddr());
    // 根页不再需要普通父跟踪器，由根链接管理归属。
    if (this->is_btree_root()) {
      this->root_node_t::on_initial_write();
    }
  }

  // 数据提交回调重新绑定当前缓存缓冲区，避免布局沿用旧地址。
  void on_data_commit() final {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 节点失效时丢弃父跟踪器，避免沿失效版本继续向上查找。
  void on_invalidated(Transaction &t) final {
    this->child_node_t::on_invalidated();
  }

  // 从布局读取内部页当前的键域和深度。
  fixed_kv_node_meta_t<NODE_KEY> get_node_meta() const {
    return this->get_meta();
  }

  // 按布局计算物理校验值，排除存放校验值本身的字段。
  uint32_t calc_crc32c() const final {
    return this->calc_phy_checksum();
  }

  // 将计算结果写入页内校验字段，随页内容一起保存。
  void update_in_extent_chksum_field(uint32_t crc) final {
    this->set_phy_checksum(crc);
  }

  // 取出页内记录的校验值，供缓存与计算结果比较。
  uint32_t get_in_extent_checksum() const {
    return this->get_phy_checksum();
  }

  // 按修改次序保存本页的定长操作，槽号依赖前序操作的结果。
  typename node_layout_t::delta_buffer_t delta_buffer;
  // 只有待增量修改的版本才累积操作，初写页直接保存完整布局。
  typename node_layout_t::delta_buffer_t *maybe_get_delta_buffer() {
    return this->is_mutation_pending() 
	    ? &delta_buffer : nullptr;
  }

  // 为事务复制具体内部节点，后续写入在副本上进行。
  CachedExtentRef duplicate_for_write(Transaction&) override {
    // 源节点不能带入尚未清理的增量，否则会混入另一版本的操作。
    assert(delta_buffer.empty());
    return CachedExtentRef(new node_type_t(*this));
  };

  // 缓存完成增量写入后清空操作序列，保留已改好的页内容。
  void clear_delta() final {
    delta_buffer.clear();
  }

  // 修改副本替换旧版本时，既要接管下层子指针，也要接回上层。
  void on_replace_prior(Transaction &t) final {
    // 先从前一版本补齐子链接，保持子槽与页内分界键对应。
    this->parent_node_t::on_replace_prior();
    // 根从旧版本继承根块链接。
    if (this->is_btree_root()) {
      this->root_node_t::on_replace_prior();
    } else {
      // 普通节点接管旧版本所在的父槽。
      this->child_node_t::on_replace_prior();
    }
  }

  // 子页迁移但下界未变时，只更新对应槽的子指针和物理地址。
  void update(
    internal_const_iterator_t iter,
    paddr_t addr,
    base_child_t* nextent) {
    LOG_PREFIX(FixedKVInternalNode::update);
    // 修改必须落在仍关联事务的节点上。
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      (void*)nextent);
    // 先让内存中的同一槽指向新子页，并维护其父跟踪器。
    this->update_child_ptr(iter.get_offset(), nextent);
    // 更新页内地址，存在增量缓冲区时同时记录更新操作。
    return this->journal_update(
      iter,
      // 初写页将记录相对地址改为块相对地址，增量页保留记录基准。
      this->maybe_generate_relative(addr),
      maybe_get_delta_buffer());
  }

  // 新增分支时在指定槽插入子树的下界和地址。
  void insert(
    internal_const_iterator_t iter,
    NODE_KEY pivot,
    paddr_t addr,
    base_child_t* nextent) {
    LOG_PREFIX(FixedKVInternalNode::insert);
    // 插入依赖当前事务持有可改的节点版本。
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, key {}, {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      pivot,
      (void*)nextent);
    // 按插入前的页大小右移子指针，给新分支腾出同号槽。
    this->insert_child_ptr(iter.get_offset(), nextent);
    // 用相同位置插入键值，按节点状态决定是否追加日志操作。
    return this->journal_insert(
      iter,
      pivot,
      // 写入前按当前页的初写或增量状态选择偏移基准。
      this->maybe_generate_relative(addr),
      maybe_get_delta_buffer());
  }

  // 合并分支后删除多余的父条目，保持两套槽位同步。
  void remove(internal_const_iterator_t iter) {
    LOG_PREFIX(FixedKVInternalNode::remove);
    // 只有事务关联仍有效时才可调整父页。
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, key {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key());
    // 按旧条目数左移后续子指针，被删子页失效时自行清除跟踪器。
    this->remove_child_ptr(iter.get_offset());
    // 再移除布局中的键值，必要时记下可重放的删除操作。
    return this->journal_remove(
      iter,
      maybe_get_delta_buffer());
  }

  // 重新均衡改变了分界键时，在原槽同时替换键、地址和子链接。
  void replace(
    internal_const_iterator_t iter,
    NODE_KEY pivot,
    paddr_t addr,
    base_child_t* nextent) {
    LOG_PREFIX(FixedKVInternalNode::replace);
    // 替换操作也要求节点仍属于修改事务。
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, old key {}, key {}, {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key(),
      pivot,
      (void*)nextent);
    // 更新原槽的内存指针，无需移动相邻分支。
    this->update_child_ptr(iter.get_offset(), nextent);
    // 将新分界键和地址作为一次替换记录，重放时保持槽数不变。
    return this->journal_replace(
      iter,
      pivot,
      // 新子地址需按本页的写入方式编码。
      this->maybe_generate_relative(addr),
      maybe_get_delta_buffer());
  }

  // 满页分裂生成两个新节点，父层负责安装分界键并退役旧页。
  std::tuple<Ref, Ref, NODE_KEY>
  make_split_children(op_context_t c) {
    // 按节点字节数在当前事务分配热数据初始代的左页。
    auto left = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 右页独立分配，分配暂不可用时由上层等待后台回收后重试。
    auto right = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 先按原页中点分配内存子槽，保持它们与随后复制的键对应。
    this->split_child_ptrs(c.trans, *left, *right);
    // 布局复制左右两段并设置各自的页头，分界项保留在右页。
    auto pivot = this->split_into(*left, *right);
    // 从两份新页头同步相邻键域，分界键仅属于右页。
    left->range = left->get_meta();
    right->range = right->get_meta();
    // 按新键域调整稳定源与待提交目标之间的双向登记。
    this->adjust_copy_src_dest_on_split(c.trans, *left, *right);
    // 返回两份引用和右页下界，父层据此更新旧槽并插入新槽。
    return std::make_tuple(
      left,
      right,
      pivot);
  }

  // 相邻节点都缺少可借条目时，将本页和右邻页合成一页。
  Ref make_full_merge(
    op_context_t c,
    Ref &right) {
    // 为合并结果分配独立的定长元数据页，保留两份源页供复制。
    auto replacement = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 按先左后右的顺序拼接内存子指针。
    replacement->merge_child_ptrs(
      c.trans, static_cast<node_type_t&>(*this), *right);
    // 以相同顺序复制键值并合并同深度的页头范围。
    replacement->merge_from(*this, *right->template cast<node_type_t>());
    // 新范围从左页下界延伸到右页上界。
    replacement->range = replacement->get_meta();
    // 将两个来源涉及的复制关系归到新的单页目标。
    replacement->adjust_copy_src_dest_on_merge(
      c.trans, static_cast<node_type_t&>(*this), *right);
    // 调用者用此页替换左槽并移除右槽。
    return replacement;
  }

  // 邻页能借出条目时，按两页合计条目数的中点重新分配。
  std::tuple<Ref, Ref, NODE_KEY>
  make_balanced(
    op_context_t c,
    Ref &_right,
    uint32_t pivot_idx) {
    // 转为具体节点前先确认右邻页与本页同型。
    ceph_assert(_right->get_type() == this->get_type());
    auto &right = *_right->template cast<node_type_t>();
    // 左右结果各占一个新页，分配完成后才开始搬移子槽。
    auto replacement_left = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    auto replacement_right = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});

    // We should do full merge if pivot_idx == right.get_size().
    // 排除与右页条目数相同的切点，完整合并由上层另行选择。
    ceph_assert(pivot_idx != right.get_size());
    // 以两页串联后的槽号切分子指针，前 pivot_idx 项归新左页。
    this->balance_child_ptrs(
      c.trans,
      static_cast<node_type_t&>(*this),
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 用同一切点划分键值并取得新右页首键，避免地址和指针错位。
    auto pivot = this->balance_into_new_nodes(
      *this,
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 按重建后的页头同步两侧范围，旧分界已不再适用。
    replacement_left->range = replacement_left->get_meta();
    replacement_right->range = replacement_right->get_meta();
    // 根据条目跨页方向更新复制来源和目标，供提交时补齐子链接。
    this->adjust_copy_src_dest_on_balance(
      c.trans,
      static_cast<node_type_t&>(*this),
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 将两份替换页和新边界一并交回父层。
    return std::make_tuple(
      replacement_left,
      replacement_right,
      pivot);
  }

  // 延迟加载完成后才有完整连续的页可供布局访问。
  void on_fully_loaded() final {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  /**
   * Internal relative addresses on read or in memory prior to commit
   * are either record or block relative depending on whether this
   * physical node is is_initial_pending() or just is_mutable().
   *
   * User passes appropriate base depending on lifecycle and
   * resolve_relative_addrs fixes up relative internal references
   * based on base.
   */
  // 按调用阶段给定的基准批量修正内部页中的子地址。
  void resolve_relative_addrs(paddr_t base) final {
    LOG_PREFIX(FixedKVInternalNode::resolve_relative_addrs);
    // 遍历有效条目，未使用的容量不参与地址换算。
    for (auto i: *this) {
      // 已有绝对地址的子页无需随本页移动。
      if (i->get_val().is_relative()) {
	// 基准也可为块相对偏移，此时结果仍待初写完成后展开。
	auto updated = base.add_relative(i->get_val());
	SUBTRACE(seastore_fixedkv_tree, "{} -> {}", i->get_val(), updated);
	// 直接回填地址表示，避免把基准换算另记为树修改。
	i->set_val(updated);
      }
    }
  }

  // 跨页复制后，源页在目标槽中消去原来的块相对基准。
  void node_resolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const {
    // 只有待初写的源页可能把地址编码为相对本页的偏移。
    if (this->is_initial_pending()) {
      // 仅修正刚复制的半开槽区间，保留目标页其余内容。
      for (auto i = from; i != to; ++i) {
	// 绝对地址不依赖源页位置，原样保留。
	if (i->get_val().is_relative()) {
	  // 此阶段相对值必须以源块为基准。
	  assert(i->get_val().is_block_relative());
	  // 加回源页位置，得到可交给目标页重新编码的地址。
	  i->set_val(this->get_paddr().add_relative(i->get_val()));
	}
      }
    }
  }
  // 目标页接着把复制段里的记录相对地址改为相对新块的偏移。
  void node_unresolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const {
    // 仅待初写的目标页需要把地址保存为块相对形式。
    if (this->is_initial_pending()) {
      // 遍历与源页刚刚换算过的相同目标区间。
      for (auto i = from; i != to; ++i) {
	// 已经确定物理位置的引用不需要再减去目标页位置。
	if (i->get_val().is_relative()) {
	  // 相对值经过源页换算后应以记录起点为基准。
	  assert(i->get_val().is_record_relative());
	  // 减去目标页在记录中的偏移，使子引用随新页一起写出。
	  i->set_val(i->get_val().block_relative_to(this->get_paddr()));
	}
      }
    }
  }

  std::ostream &print_detail(std::ostream &out) const
  {
    out << ", size=" << this->get_size()
	<< ", meta=" << this->get_meta()
	<< ", my_tracker=" << (void*)this->my_tracker;
    if (this->my_tracker) {
      out << ", my_tracker->parent=" << (void*)this->my_tracker->get_parent().get();
    }
    return out << ", root_block=" << (void*)this->parent_of_root.get();
  }

  // 将内部页的操作序列复制成日志可持有的字节串。
  ceph::bufferlist get_delta() {
    // 长度是操作数乘定长操作的字节数。
    auto buffer_len = delta_buffer.get_bytes();
    // 无操作时直接返回空列表，避免分配零长度缓冲区。
    if (buffer_len == 0) {
      return ceph::bufferlist();
    }
    // 为日志副本分配恰好容纳全部操作的连续空间。
    ceph::buffer::ptr bptr(buffer_len);
    // 保留原操作顺序，导出本身不会清空增量。
    delta_buffer.copy_out(bptr.c_str(), bptr.length());
    ceph::bufferlist bl;
    // 由返回列表持有这块内存，脱离节点内的操作数组。
    bl.push_back(bptr);
    return bl;
  }

  // 日志恢复时先重建提交时的页内容和校验值，再展开地址。
  void apply_delta_and_adjust_crc(
    paddr_t base, const ceph::bufferlist &_bl) {
    // 空增量没有可解码的首段，调用方必须传入有效操作。
    assert(_bl.length());
    // 复制列表后合并分段，使首段覆盖整串定长操作。
    ceph::bufferlist bl = _bl;
    bl.rebuild();
    // 用独立缓冲区解码，避免与本地尚待写出的增量混用。
    typename node_layout_t::delta_buffer_t buffer;
    // 导入长度须为单条操作字节数的整数倍。
    buffer.copy_in(bl.front().c_str(), bl.front().length());
    // 按原顺序应用各槽修改，后续槽位取决于前面的插删。
    buffer.replay(*this);
    // 趁相对地址仍保持提交时的编码计算校验值。
    auto crc = calc_crc32c();
    // 缓存保存该值供重放路径核验，并同步更新页内字段。
    this->set_last_committed_crc(crc);
    this->update_in_extent_chksum_field(crc);
    // 校验值确定后才用日志记录基址恢复内存子地址。
    resolve_relative_addrs(base);
  }

  // 用条目容量减一后整除二，得到内部页的占用下限。
  constexpr static size_t get_min_capacity() {
    return (node_layout_t::get_capacity() - 1) / 2;
  }

  // 插入前检查是否已经没有可用槽。
  bool at_max_capacity() const {
    // 超出布局容量属于页状态错误，不能按普通满页处理。
    assert(this->get_size() <= node_layout_t::get_capacity());
    return this->get_size() == node_layout_t::get_capacity();
  }

  // 选择兄弟页时，处于下限或更低都视为无法借出条目。
  bool at_min_capacity() const {
    // 允许一次删除造成比下限少一项的过渡状态。
    assert(this->get_size() >= (get_min_capacity() - 1));
    return this->get_size() <= get_min_capacity();
  }

  // 删除后严格低于下限才需修复，恰好达到下限仍可保留。
  bool below_min_capacity() const {
    // 再少两项就超出了单次删除的修复前提。
    assert(this->get_size() >= (get_min_capacity() - 1));
    return this->get_size() < get_min_capacity();
  }

  // 在当前布局上重新应用仍保留在内存中的操作序列。
  void reapply_delta() final {
    // 未记录操作时保持页内容不变。
    if (delta_buffer.empty()) {
      return;
    }
    // 这里直接重放本地操作，不导入日志字节或换算地址。
    delta_buffer.replay(*this);
  }

  // 将本页地址变化传播给其他事务从它复制出的待提交版本。
  void merge_content_to_pending_versions(Transaction &t) {
    // 按事务遍历复制目标集合，遍历器排除当前事务。
    this->for_each_copy_dest_set(t, [this, &t](auto &copy_dests) {
      // 每个事务独立按目标键序与本页匹配。
      this->merge_content_to(t, copy_dests.dests_by_key);
    });
  }

  // 按升序归并源页和目标页的键，只同步双方共有的分支地址。
  template <template <typename...> typename Container, typename... T>
  void merge_content_to(Transaction &t, Container<T...> &container) {
    // 源游标跨目标页延续，分裂后的右页无需从源页开头再找。
    auto iter = this->begin();
    // 依次处理同组目标页，每页从自己的首槽开始。
    for (auto &copy_dest : container) {
      auto &pending_version = static_cast<this_type_t&>(*copy_dest);
      auto it = pending_version.begin();
      // 任一侧耗尽后当前页不再有可匹配项。
      while (it != pending_version.end() && iter != this->end()) {
        // 先确认子槽是有效指针，再检查目标事务是否正在修改或写入该子页。
        if (auto child = pending_version.children[it->get_offset()];
            is_valid_child_ptr(child) &&
            (child->_is_mutable() || child->_is_pending_io())) {
          // skip the ones that the pending version is also modifying
          // 保留目标自己的地址，只前移目标游标。
          it++;
          continue;
        }
        // 键相同才可用源页地址覆盖目标值，双方同时前进。
        if (it->get_key() == iter->get_key()) {
          it->set_val(iter->get_val());
          it++;
          iter++;
        } else if (it->get_key() > iter->get_key()) {
          // 源键较小，跳过目标中已没有对应项的源分支。
          iter++;
        } else {
          // 目标键较小，保留该分支并继续找下一项。
          it++;
        }
      }
      // 目标已保存非零提交校验值时，地址同步后需重新计算。
      if (pending_version.get_last_committed_crc()) {
        // if pending_version has already calculated its crc,
        // calculate it again and keep the on-page checksum in sync.
        // 用更新后的目标页内容同时刷新缓存和页内校验字段。
        auto crc = pending_version.calc_crc32c();
        pending_version.set_last_committed_crc(crc);
        pending_version.update_in_extent_chksum_field(crc);
      }
    }
  }

};

// 叶页按树类型保存实际映射值，逻辑地址树还需跟踪映射所指的缓存区间。
template <
  size_t CAPACITY,
  typename NODE_KEY,
  typename NODE_KEY_LE,
  typename VAL,
  typename VAL_LE,
  size_t node_size,
  typename internal_node_type_t,
  typename node_type_t>
struct FixedKVLeafNode
  : FixedKVNode<NODE_KEY>,
    common::FixedKVNodeLayout<
      CAPACITY,
      fixed_kv_node_meta_t<NODE_KEY>,
      fixed_kv_node_meta_le_t<NODE_KEY_LE>,
      NODE_KEY, NODE_KEY_LE,
      VAL, VAL_LE>,
    RootChildNode<RootBlock, node_type_t>,
    ChildNode<internal_node_type_t, node_type_t, NODE_KEY> {
  // 结构调整返回具体叶页引用，便于父层安装新页。
  using Ref = TCachedExtentRef<node_type_t>;
  // 键和值都分内存类型与小端存储类型，布局负责在两者间转换。
  using node_layout_t =
    common::FixedKVNodeLayout<
      CAPACITY,
      fixed_kv_node_meta_t<NODE_KEY>,
      fixed_kv_node_meta_le_t<NODE_KEY_LE>,
      NODE_KEY,
      NODE_KEY_LE,
      VAL,
      VAL_LE>;
  // 以只读槽位指明插删位置，具体写入通过布局的日志接口完成。
  using internal_const_iterator_t = typename node_layout_t::const_iterator;
  // 同时保留父层和叶层的具体类型，供派生实现复用这套叶页操作。
  using this_type_t = FixedKVLeafNode<
    CAPACITY,
    NODE_KEY,
    NODE_KEY_LE,
    VAL,
    VAL_LE,
    node_size,
    internal_node_type_t,
    node_type_t>;
  // 与内部页共享键域判定和重写时的地址处理。
  using base_t = FixedKVNode<NODE_KEY>;
  // 普通叶页的父槽位于内部节点。
  using child_node_t = ChildNode<internal_node_type_t, node_type_t, NODE_KEY>;
  // 树只有一层时，叶页通过根块直接挂接。
  using root_node_t = RootChildNode<RootBlock, node_type_t>;
  // 供以叶页为父的缓存对象统一表示向上的链接。
  using base_child_t = BaseChildNode<node_type_t, NODE_KEY>;
  // 接管现成缓冲区后即可按叶页布局访问映射。
  explicit FixedKVLeafNode(ceph::bufferptr &&ptr)
    : FixedKVNode<NODE_KEY>(std::move(ptr)) {
    this->set_layout_buf(this->get_bptr().c_str());
  }
  // Must be identical with FixedKVLeafNode(ptr) after on_fully_loaded()
  // 只知道页长时延后布局绑定，避免访问尚未读全的映射。
  explicit FixedKVLeafNode(extent_len_t length)
    : FixedKVNode<NODE_KEY>(length) {}
  // 复制叶页时保留当前修改计数，供已有游标判断位置是否过期。
  FixedKVLeafNode(const FixedKVLeafNode &rhs)
    : FixedKVNode<NODE_KEY>(rhs),
      modifications(rhs.modifications) {
    // 副本的键值访问必须落到自己的缓冲区。
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 普通叶检查父跟踪器，作为根时也可由根块引用证明已挂接。
  bool is_linked() const final {
    return this->has_parent_tracker() ||
	   (this->is_btree_root() && this->has_root_parent());
  }

  // for the stable extent, modifications is always 0;
  // it will increase for each transaction-local change, so that
  // modifications can be detected (see BtreeLBAMapping.parent_modifications)
  // 记录事务内显式标记的叶页变化次数，零是稳定版本的比较起点。
  uint64_t modifications = 0;

  // 数据提交回调将叶布局重新指向当前缓存页。
  void on_data_commit() final {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 外部更换缓冲区后，可显式刷新布局所用的页首地址。
  void sync_layout_buf() {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 失效时清除向上链接，旧游标须重新查找有效叶页。
  void on_invalidated(Transaction &t) final {
    this->child_node_t::on_invalidated();
  }

  // 叶页初写完成时已能用自身物理位置解释映射中的块相对地址。
  void on_initial_write() final {
    // All in-memory relative addrs are necessarily block-relative
    // 逻辑地址叶只换算值中的相对物理地址，反向映射叶不做换算。
    this->resolve_relative_addrs(this->get_paddr());
    // 单层树的叶根清除普通父跟踪器，保留根块链接。
    if (this->is_btree_root()) {
      this->root_node_t::on_initial_write();
    }
  }

  // 由具体叶实现标记可能影响游标的修改，逻辑地址叶的用户更新会递增计数。
  void on_modify() {
    modifications++;
  }

  // 游标用先前记下的计数判断是否需要重新定位映射。
  bool modified_since(uint64_t v) const {
    // 快照计数不能晚于当前计数，比较仅适用于同一计数周期。
    ceph_assert(v <= modifications);
    // 计数不同即表明期间发生过已标记的修改。
    return v != modifications;
  }

  // 分裂时以当前条目数的一半作为右页起始槽号。
  uint16_t get_node_split_pivot() const final{
    return this->get_split_pivot().get_offset();
  }

  // 稳定叶释放时应从上层移除指向自己的缓存链接。
  virtual ~FixedKVLeafNode() {
    // 事务私有叶随事务失效清理，跳过稳定树的拆链过程。
    if (this->is_stable()) {
      // 单层根由根块解除引用。
      if (this->is_btree_root()) {
	this->root_node_t::destroy();
      } else {
	// 非根叶清空内部父页中指向自己的槽。
	this->child_node_t::destroy();
      }
    }
  }

  // 完整读入后再把按长度构造的叶页绑定到连续内存。
  void on_fully_loaded() final {
    this->set_layout_buf(this->get_bptr().c_str());
  }

  // 逻辑地址叶在此接管所映射对象的子链接，反向映射叶无需此步骤。
  virtual void do_prepare_commit() = 0;
  // 准备提交叶版本时，区分事务来源和本页是否真的由旧页重写而来。
  void prepare_commit(Transaction &t) final {
    // 重写事务中，仅待初写且持有旧版本的叶执行专有准备。
    if (!is_rewrite_transaction(t.get_src()) || this->is_rewrite()) {
      // 先处理叶页下方的链接，旧版本此时仍可访问。
      do_prepare_commit();
    }
    // 仅重写单层树的根叶时，需要修正根块仍指向旧叶的链接。
    if (is_rewrite_transaction(t.get_src()) &&
        this->is_rewrite() && this->is_btree_root()) {
      // 新叶接过旧根的根块引用并更新反向链接。
      this->root_node_t::set_root_parent_from_rewritten_prior();
    }
    // 无论是否执行叶专有准备，都结束本轮事务内的修改计数。
    modifications = 0;
  }

  // 由具体叶类型接管前一版本的下层关联。
  virtual void do_on_replace_prior() = 0;
  // 增量修改副本替换旧叶时，恢复从上层到新版本的路径。
  void on_replace_prior(Transaction &t) final {
    // 整页重写已在准备阶段处理，不允许再走增量替换路径。
    ceph_assert(!this->is_rewrite());
    // 先让逻辑地址叶接管子指针，反向映射叶在此无需操作。
    do_on_replace_prior();
    // 根叶从旧版本接过根块链接。
    if (this->is_btree_root()) {
      this->root_node_t::on_replace_prior();
    } else {
      // 多层树中的叶改接原内部父页。
      this->child_node_t::on_replace_prior();
    }
    // 替换完成后让新版本从零开始接受游标比较。
    modifications = 0;
  }

  // 从叶页头读取映射键域和深度。
  fixed_kv_node_meta_t<NODE_KEY> get_node_meta() const {
    return this->get_meta();
  }

  // 按叶布局对值、键、元数据和条目数计算校验值。
  uint32_t calc_crc32c() const final {
    return this->calc_phy_checksum();
  }

  // 将本次校验值写回布局中单独保留的字段。
  void update_in_extent_chksum_field(uint32_t crc) final {
    this->set_phy_checksum(crc);
  }

  // 返回页内已有校验值，不重新扫描映射内容。
  uint32_t get_in_extent_checksum() const {
    return this->get_phy_checksum();
  }

  // 保存本叶版本的有序操作，条目格式由具体键值布局决定。
  typename node_layout_t::delta_buffer_t delta_buffer;
  // 默认仅待增量修改的叶需要记录操作，初写叶以整页保存。
  virtual typename node_layout_t::delta_buffer_t *maybe_get_delta_buffer() {
    return this->is_mutation_pending() ? &delta_buffer : nullptr;
  }

  // 按具体叶类型复制，保留派生类管理的映射状态。
  CachedExtentRef duplicate_for_write(Transaction&) override {
    // 复制前要求源叶没有待处理增量，避免跨版本重复记账。
    assert(delta_buffer.empty());
    return CachedExtentRef(new node_type_t(*static_cast<node_type_t*>(this)));
  };

  // 提交收尾时释放已写出的操作记录，页内映射继续保留。
  void clear_delta() final {
    delta_buffer.clear();
  }

  // 更新指定槽的值，修改类别供具体叶区分用户修改和内部调整。
  virtual void update(
    internal_const_iterator_t iter,
    VAL val,
    modification_t mod) = 0;
  // 在给定位置插入映射并返回指向新条目的迭代器。
  virtual internal_const_iterator_t insert(
    internal_const_iterator_t iter,
    NODE_KEY addr,
    VAL val) = 0;
  // 删除已有映射，具体叶负责同步其附属子链接。
  virtual void remove(internal_const_iterator_t iter) = 0;
  // 在复制键值前让具体叶按分裂点分派子指针。
  virtual void on_split(
    Transaction &t,
    node_type_t &left,
    node_type_t &right) = 0;
  // 新键域确定后再把原叶的复制关系分配给左右目标。
  virtual void adjust_copy_src_dest_on_split(
    Transaction &t,
    node_type_t &left,
    node_type_t &right) = 0;

  // 将满叶拆为两页，向上层返回右页下界供路由。
  std::tuple<Ref, Ref, NODE_KEY>
  make_split_children(op_context_t c) {
    // 按页字节数为当前事务申请初始代的热元数据左页。
    auto left = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 右页也需独立分配，两页就绪后才拆分原叶。
    auto right = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 逻辑地址叶先拆分子槽，反向映射叶没有这组指针。
    this->on_split(c.trans, *left, *right);
    // 复制映射并生成左右页头，右页首键同时作为分界键。
    auto pivot = this->split_into(*left, *right);
    // 两页缓存的键域分别取自拆分后的页头。
    left->range = left->get_meta();
    right->range = right->get_meta();
    // 让稳定复制源能按新键域找到对应的事务私有叶。
    this->adjust_copy_src_dest_on_split(c.trans, *left, *right);
    // 父层取得两页及分界键后再调整路由。
    return std::make_tuple(
      left,
      right,
      pivot);
  }

  // 在合并结果页上按左、右顺序接收源叶的附属状态。
  virtual void on_merge(
    Transaction &t,
    node_type_t &left,
    node_type_t &right) = 0;
  // 合并后将两份源叶涉及的复制关系指向同一目标。
  virtual void adjust_copy_src_dest_on_merge(
    Transaction &t,
    node_type_t &left,
    node_type_t &right) = 0;

  // 兄弟页也已到下限时，用一份新叶容纳两个相邻范围。
  Ref make_full_merge(
    op_context_t c,
    Ref &right) {
    // 分配替换页，源叶仍可用于复制键值和追溯来源。
    auto replacement = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 先在新页拼接两侧的子指针，保持与随后复制的映射同序。
    replacement->on_merge(c.trans, static_cast<node_type_t&>(*this), *right);
    // 布局依次追加左右映射，并在跨页复制时换算相对地址。
    replacement->merge_from(*this, *right->template cast<node_type_t>());
    // 缓存合并后的完整键域，供上层按下界定位。
    replacement->range = replacement->get_meta();
    // 目标范围已确定，此时可以合并复制来源和目标登记。
    replacement->adjust_copy_src_dest_on_merge(
      c.trans, static_cast<node_type_t&>(*this), *right);
    // 由调用方安装合并页，移除多余父槽并退役两个旧叶。
    return replacement;
  }

  // 按串联后的切分槽号把两侧子链接分给两个替换叶。
  virtual void on_balance(
    Transaction &t,
    node_type_t &left,
    node_type_t &right,
    uint32_t pivot_idx,
    node_type_t &replacement_left,
    node_type_t &replacement_right) = 0;
  // 重新分配后按照新范围修正跨版本的来源和目标关系。
  virtual void adjust_copy_src_dest_on_balance(
    Transaction &t,
    node_type_t &left,
    node_type_t &right,
    uint32_t pivot_idx,
    node_type_t &replacement_left,
    node_type_t &replacement_right) = 0;

  // 兄弟叶仍有富余条目时，重建两个占用较均衡的叶页。
  std::tuple<Ref, Ref, NODE_KEY>
  make_balanced(
    op_context_t c,
    Ref &_right,
    uint32_t pivot_idx) {
    // 确认邻页采用相同的叶类型，才能按本页键值格式复制。
    ceph_assert(_right->get_type() == this->get_type());
    auto &right = *_right->template cast<node_type_t>();
    // 为切点之前的映射分配新左页。
    auto replacement_left = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});
    // 为从切点开始的映射分配新右页。
    auto replacement_right = c.cache.template alloc_new_non_data_extent<node_type_t>(
      c.trans, node_size, {placement_hint_t::HOT, INIT_GENERATION});

    // 先按新左页应有的条目数划分附属子槽。
    this->on_balance(
      c.trans,
      static_cast<node_type_t&>(*this),
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 在两页连成的有序序列中按同一槽号切分，取得右页新下界。
    auto pivot = this->balance_into_new_nodes(
      *this,
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 用新页头覆盖两侧范围缓存，边界随借出的条目移动。
    replacement_left->range = replacement_left->get_meta();
    replacement_right->range = replacement_right->get_meta();
    // 条目跨页后同步复制关系，让提交阶段能找到正确的稳定来源。
    this->adjust_copy_src_dest_on_balance(
      c.trans,
      static_cast<node_type_t&>(*this),
      right,
      pivot_idx,
      *replacement_left,
      *replacement_right);
    // 父节点据此替换两个地址并修正右侧分界键。
    return std::make_tuple(
      replacement_left,
      replacement_right,
      pivot);
  }

  // 导出本叶按操作顺序排列的日志增量。
  ceph::bufferlist get_delta() {
    // 按序列化所需的总字节数分配连续缓冲区。
    ceph::buffer::ptr bptr(delta_buffer.get_bytes());
    // 复制定长操作，原缓冲区留待提交收尾时清空。
    delta_buffer.copy_out(bptr.c_str(), bptr.length());
    ceph::bufferlist bl;
    // 将副本交给返回列表持有，缓存据此组装日志记录。
    bl.push_back(bptr);
    return bl;
  }

  // 恢复叶增量时保持与提交时相同的校验和地址换算顺序。
  void apply_delta_and_adjust_crc(
    paddr_t base, const ceph::bufferlist &_bl) {
    // 后续直接取首段解码，输入必须含有增量数据。
    assert(_bl.length());
    // 在列表副本上合并分段，避免漏掉跨段的操作。
    ceph::bufferlist bl = _bl;
    bl.rebuild();
    // 另建空操作数组，独立于叶页的事务增量。
    typename node_layout_t::delta_buffer_t buffer;
    // 按叶布局的定长操作格式导入整段字节。
    buffer.copy_in(bl.front().c_str(), bl.front().length());
    // 依序重放插删和更新，恢复提交时的槽位排列。
    buffer.replay(*this);
    // 在相对物理地址尚未展开时计算页校验值。
    auto crc = calc_crc32c();
    // 保存供缓存核验的提交值，同时更新叶页内的校验字段。
    this->set_last_committed_crc(crc);
    this->update_in_extent_chksum_field(crc);
    // 最后交给具体叶按记录起点恢复可用的物理地址。
    this->resolve_relative_addrs(base);
  }

  std::ostream &print_detail(std::ostream &out) const
  {
    return out << ", size=" << this->get_size()
	       << ", meta=" << this->get_meta();
  }

  // 叶的最低占用按条目容量计算，减一后向下取半。
  constexpr static size_t get_min_capacity() {
    return (node_layout_t::get_capacity() - 1) / 2;
  }

  // 插入新映射前判断是否需要先分裂。
  bool at_max_capacity() const {
    // 有效条目数不得越过定长键值数组的容量。
    assert(this->get_size() <= node_layout_t::get_capacity());
    return this->get_size() == node_layout_t::get_capacity();
  }

  // 判断邻叶能否借出条目，等于下限时也不能再借。
  bool at_min_capacity() const {
    // 一次删除最多让叶页暂时比下限少一项。
    assert(this->get_size() >= (get_min_capacity() - 1));
    return this->get_size() <= get_min_capacity();
  }

  // 本叶严格低于下限才触发删除后的合并或重平衡。
  bool below_min_capacity() const {
    // 低于下限超过一项已超出单次删除允许的状态。
    assert(this->get_size() >= (get_min_capacity() - 1));
    return this->get_size() < get_min_capacity();
  }

  // 直接在现有叶布局上再次应用内存中的增量。
  void reapply_delta() final {
    // 没有待重放操作时无需访问页内槽位。
    if (delta_buffer.empty()) {
      return;
    }
    // 仅重放已有序列，校验字段和地址基准不在此接口中调整。
    delta_buffer.replay(*this);
  }
};

} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <>
struct fmt::formatter<
  crimson::os::seastore::FixedKVNode<
    crimson::os::seastore::laddr_t>> : fmt::ostream_formatter {};
template <>
struct fmt::formatter<
  crimson::os::seastore::FixedKVNode<
    crimson::os::seastore::paddr_t>> : fmt::ostream_formatter {};
#endif
