// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sys/mman.h>
#include <memory>
#include <string.h>

#include <fmt/ostream.h>

#include "include/buffer.h"

#include "crimson/common/fixed_kv_node_layout.h"
#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/cached_extent.h"

#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/btree/fixed_kv_btree.h"
#include "crimson/os/seastore/btree/fixed_kv_node.h"

namespace crimson::os::seastore {
class LogicalChildNode;
}

namespace crimson::os::seastore::lba {
struct LBALeafNode;
}

// declared ahead of the struct so the consteval {fmt} check sees it from
// LBALeafNode's own inline logging methods.
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::lba::LBALeafNode> : fmt::ostream_formatter {};
#endif

namespace crimson::os::seastore::lba {

// 内部页和叶页共用逻辑地址作为分隔键。
using LBANode = FixedKVNode<laddr_t>;

class BtreeLBAMapping;
class BtreeLBAManager;

// 每个树节点占用 4096 字节，映射的数据长度另存于叶值。
constexpr size_t LBA_BLOCK_SIZE = 4096;

// 内存中的节点元数据记录管辖的键区间和深度。
using lba_node_meta_t = fixed_kv_node_meta_t<laddr_t>;

// 页内元数据使用小端编码，读写时与内存表示转换。
using lba_node_meta_le_t = fixed_kv_node_meta_le_t<laddr_le_t>;

/**
 * LBAInternalNode
 *
 * Abstracts operations on and layout of internal nodes for the
 * LBA Tree.
 *
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]               4B
 *   size       : ceph_le32[1]               4B
 *   meta       : lba_node_meta_le_t[1]      36B
 *   keys       : laddr_le_t[CAPACITY]       (168*16)B
 *   values     : paddr_le_t[CAPACITY]       (168*8)B
 *                                           = 4076B

 * TODO: make the above capacity calculation part of FixedKVNodeLayout
 * TODO: the above alignment probably isn't portable without further work
 */
// 固定页中最多容纳的分隔键和子页地址对数。
constexpr size_t INTERNAL_NODE_CAPACITY = 168;
// 内部页按逻辑键选择下层树节点，值提供子页物理位置。
struct LBAInternalNode
  : FixedKVInternalNode<
      INTERNAL_NODE_CAPACITY,
      laddr_t, laddr_le_t,
      LBA_BLOCK_SIZE,
      LBAInternalNode> {
  // 由布局模板检查全部数组和页头能否装入一个节点。
  static_assert(
    check_capacity(LBA_BLOCK_SIZE),
    "INTERNAL_NODE_CAPACITY doesn't fit in LBA_BLOCK_SIZE");
  // 缓存引用在遍历期间保持内部页存活。
  using Ref = TCachedExtentRef<LBAInternalNode>;
  // 内部页查找通过只读迭代器取得分隔键。
  using internal_iterator_t = const_iterator;
  // 与树模板约定路由键的内存类型。
  using key_type = laddr_t;
  // 将缓存提供的构造参数转交固定布局的内部页实现。
  template <typename... T>
  LBAInternalNode(T&&... t) :
    FixedKVInternalNode(std::forward<T>(t)...) {}
  // 零表示子指针数组容量固定，不按增长步长扩容。
  static constexpr uint32_t CHILD_VEC_UNIT = 0;

  // 缓存和回收路径用此类型区分内部页与叶页。
  static constexpr extent_types_t TYPE = extent_types_t::LADDR_INTERNAL;

  // 通过缓存基类访问时仍报告逻辑地址树的内部页类型。
  extent_types_t get_type() const final {
    return TYPE;
  }
};
// 让持有路径的调用方保留具体内部页类型。
using LBAInternalNodeRef = LBAInternalNode::Ref;

/**
 * LBALeafNode
 *
 * Abstracts operations on and layout of leaf nodes for the
 * LBA Tree.
 *
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]                4B
 *   size       : ceph_le32[1]                4B
 *   meta       : lba_node_meta_le_t[1]       36B
 *   keys       : laddr_le_t[CAPACITY]        (88*16)B
 *   values     : lba_map_val_le_t[CAPACITY]  (88*30)B
 *                                            = 4092B
 *
 * TODO: update FixedKVNodeLayout to handle the above calculation
 * TODO: the above alignment probably isn't portable without further work
 */
// 每项还要存储映射属性，叶页可容纳的键少于内部页。
constexpr size_t LEAF_NODE_CAPACITY = 88;

// 叶页同时维护持久化的映射和内存中指向逻辑子块的槽位。
struct LBALeafNode
  : FixedKVLeafNode<
      LEAF_NODE_CAPACITY,
      laddr_t, laddr_le_t,
      lba_map_val_t, lba_map_val_le_t,
      LBA_BLOCK_SIZE,
      LBAInternalNode,
      LBALeafNode>,
    ParentNode<LBALeafNode, laddr_t> {
  // 编译期核对小端键值布局未超出页长。
  static_assert(
    check_capacity(LBA_BLOCK_SIZE),
    "LEAF_NODE_CAPACITY doesn't fit in LBA_BLOCK_SIZE");
  // 强引用使游标持有的叶页在异步操作期间仍有归属。
  using Ref = TCachedExtentRef<LBALeafNode>;
  // 固定键值基类负责页内布局、查找和增量记录。
  using parent_type_t = FixedKVLeafNode<
			  LEAF_NODE_CAPACITY,
			  laddr_t, laddr_le_t,
			  lba_map_val_t, lba_map_val_le_t,
			  LBA_BLOCK_SIZE,
			  LBAInternalNode,
			  LBALeafNode>;
  // 用只读位置指定要更新或删除的原槽。
  using internal_const_iterator_t =
    typename parent_type_t::node_layout_t::const_iterator;
  // 可写迭代器用于地址转换等需要回填页内值的操作。
  using internal_iterator_t =
    typename parent_type_t::node_layout_t::iterator;
  // 叶键标识映射覆盖区间的起点。
  using key_type = laddr_t;
  // 父节点基类维护子指针和版本复制关系。
  using parent_node_t = ParentNode<LBALeafNode, laddr_t>;
  // 叶下连接的是逻辑数据或元数据块。
  using child_t = LogicalChildNode;
  // 子指针按叶容量一次分配，槽号与页内键一一对应。
  static constexpr uint32_t CHILD_VEC_UNIT = 0;
  // 接管已有页缓冲，另行初始化不随页落盘的子指针数组。
  LBALeafNode(ceph::bufferptr &&ptr)
    : parent_type_t(std::move(ptr)),
      parent_node_t(LEAF_NODE_CAPACITY) {}
  // 按给定字节数构造页，并为最大项数预留跟踪槽位。
  explicit LBALeafNode(extent_len_t length)
    : parent_type_t(length),
      parent_node_t(LEAF_NODE_CAPACITY) {}
  // 写时复制保留页内容，父节点基类按原容量创建空指针数组。
  LBALeafNode(const LBALeafNode &rhs)
    : parent_type_t(rhs),
      parent_node_t(rhs) {}

  // 用独立类型标识承载映射值的叶页。
  static constexpr extent_types_t TYPE = extent_types_t::LADDR_LEAF;

  // 按修改来源决定是否让旧游标重新定位。
  void update(
    internal_const_iterator_t iter,
    lba_map_val_t val,
    modification_t mod) final;

  // 在指定位置加入映射并返回新项的页内位置。
  internal_const_iterator_t insert(
    internal_const_iterator_t iter,
    laddr_t addr,
    lba_map_val_t val) final;

  // 重划区间时用一个操作同时替换起始键和映射值。
  void replace(
    internal_const_iterator_t iter,
    laddr_t pivot,
    lba_map_val_t val) {
    LOG_PREFIX(FixedKVInternalNode::replace);
    // 替换操作要求当前页已有写事务。
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, old key {}, key {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key(),
      pivot);
    // 键可能变化，须推进修改计数并按需记录替换增量。
    this->on_modify();
    return this->journal_replace(
      iter,
      pivot,
      std::move(val),
      maybe_get_delta_buffer());
  }

  // 删除映射时同步收缩内存中的子指针序列。
  void remove(internal_const_iterator_t iter) final {
    LOG_PREFIX(LBALeafNode::remove);
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, key {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key());
    // 页尾没有可删除的映射。
    assert(iter != this->end());
    // 先标记旧定位过期，再按尚未移位的下标移除子指针。
    this->on_modify();
    this->remove_child_ptr(iter.get_offset());
    // 删除页内键值，已有页的改动还需记入增量。
    return this->journal_remove(
      iter,
      this->maybe_get_delta_buffer());
  }

  // See LBAInternalNode, same concept
  // 读入或重放后按给定基址消解相对物理地址。
  void resolve_relative_addrs(paddr_t base) final;
  // 从新叶移出一段值时先解除对来源页基址的依赖。
  void node_resolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const final
  {
    // 只有初次待写的页使用块相对编码。
    if (this->is_initial_pending()) {
      // 仅转换半开区间内的槽位，保留其余键值。
      for (auto i = from; i != to; ++i) {
	auto val = i->get_val();
	// 克隆标识和绝对地址均不依赖来源页位置。
	if (val.pladdr.is_paddr()
	    && val.pladdr.get_paddr().is_relative()) {
	  // 源页自身在记录内的偏移加上块内相对量，得到记录相对量。
	  assert(val.pladdr.get_paddr().is_block_relative());
	  val.pladdr = this->get_paddr().add_relative(val.pladdr.get_paddr());
	  i->set_val(val);
	}
      }
    }
  }
  // 将迁入新叶的记录相对地址换算为目标块相对地址。
  void node_unresolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const final
  {
    // 已有页的增量保留记录相对编码。
    if (this->is_initial_pending()) {
      // 按迁入范围逐项换算，外部引用的绝对地址保持不变。
      for (auto i = from; i != to; ++i) {
	auto val = i->get_val();
	// 只有相对物理地址才需要重新选取基址。
	if (val.pladdr.is_paddr()
	    && val.pladdr.get_paddr().is_relative()) {
	  // 此时输入应以记录为基准，减去目标页在记录中的位置。
	  assert(val.pladdr.get_paddr().is_record_relative());
	  val.pladdr = val.pladdr.get_paddr().block_relative_to(this->get_paddr());
	  i->set_val(val);
	}
      }
    }
  }

  // 通过缓存接口分派到叶页的存活检查和重写逻辑。
  extent_types_t get_type() const final {
    return TYPE;
  }

  // 重写时登记稳定来源，若原页已有待提交修改还要接管其子指针。
  void do_on_rewrite(Transaction &t, CachedExtent &extent) final {
    this->parent_node_t::on_rewrite(t, static_cast<LBALeafNode&>(extent));
  }

  // 新版本取代旧版本时同步父子链接。
  void do_on_replace_prior() final {
    this->parent_node_t::on_replace_prior();
  }

  // 首次写入前从旧版本或稳定来源接收子指针，再清空复制来源集合。
  void do_prepare_commit() final {
    this->parent_node_t::prepare_commit();
  }

  // 按事务视图检查子块是否稳定，未找到缓存子块时按稳定处理。
  bool is_child_stable(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_stable(c.trans, c.cache, pos, key);
  }
  // 只检查子块数据是否稳定，允许与整个缓存对象的状态不同。
  bool is_child_data_stable(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_stable(c.trans, c.cache, pos, key, true);
  }
  // 仅当能找到该子块且仍处于首次待写状态时返回真。
  bool is_child_initial_pending(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_initial_pending(
      c.trans, c.cache, pos, key);
  }

  // 叶分裂时让子指针随对应键值分到左右两页。
  void on_split(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->split_child_ptrs(t, left, right);
  }
  // 调整复制来源和目标，使原叶的版本关系覆盖两个新区间。
  void adjust_copy_src_dest_on_split(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->parent_node_t::adjust_copy_src_dest_on_split(t, left, right);
  }

  // 合并时按左右键序拼接两页的子指针。
  void on_merge(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->merge_child_ptrs(t, left, right);
  }
  // 合并后将原来分属两页的复制关系关联到合并页。
  void adjust_copy_src_dest_on_merge(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->parent_node_t::adjust_copy_src_dest_on_merge(t, left, right);
  }

  // 重平衡保留两个输出页，子指针须按与键值相同的分界重排。
  void on_balance(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right,
    uint32_t pivot_idx,
    LBALeafNode &replacement_left,
    LBALeafNode &replacement_right) final {
    // We should do full merge if pivot_idx == right.get_size().
    // 排除应当直接合并的边界情形。
    ceph_assert(pivot_idx != right.get_size());
    // 将重排结果写入替代页，避免继续沿用旧槽号。
    this->balance_child_ptrs(
      t, left, right, pivot_idx, replacement_left, replacement_right);
  }
  // 分界改变后同步调整两个替代页对应的复制来源。
  void adjust_copy_src_dest_on_balance(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right,
    uint32_t pivot_idx,
    LBALeafNode &replacement_left,
    LBALeafNode &replacement_right) final {
    this->parent_node_t::adjust_copy_src_dest_on_balance(
      t, left, right, pivot_idx, replacement_left, replacement_right);
  }

  // 为写事务生成独立叶副本，原页仍可供其他视图引用。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    return CachedExtentRef(new LBALeafNode(*this));
  }

  std::ostream &print_detail(std::ostream &out) const final;

  // 按逻辑区间把稳定页的地址变化合入待提交页，返回实际修改的键值。
  std::map<laddr_t, lba_map_val_t> merge_content_to(
    Transaction &t,
    LBALeafNode &pending_version,
    iterator &iter)
  {
    LOG_PREFIX(LBALeafNode::merge_content_to);
    SUBTRACET(seastore_lba, "merging with {}", t, pending_version);
    // 按目标键收集改动，供调用方区分已同步项与跳过项。
    std::map<laddr_t, lba_map_val_t> modified;
    // 目标从页首开始，来源沿用调用方上次停留的位置。
    auto it = pending_version.begin();
    // 两边按键递增推进，任一侧耗尽即结束本页比较。
    while (it != pending_version.end() && iter != this->end()) {
      const auto &v1 = iter->get_val();
      // 来源的间接项和零映射没有可传递的实体地址。
      if (v1.pladdr.is_laddr() ||
          v1.pladdr.get_paddr().is_zero()) {
        iter++;
        continue;
      }
      const auto &v2 = it->get_val();
      // 目标也只接收直接数据映射的地址更新。
      if (v2.pladdr.is_laddr() || v2.pladdr.get_paddr().is_zero()) {
        it++;
        continue;
      }
      // 取目标槽关联的子块，判断该事务是否自行改写位置。
      auto child = pending_version.children[it->get_offset()];
      // 实体映射遇到占位指针表示槽位与映射类型矛盾，直接终止。
      if (unlikely(is_reserved_ptr(child))) {
        SUBERRORT(seastore_lba, "unexpected reserved ptr for {}, {}",
          t, it->get_key(), pending_version);
        ceph_abort();
      }
      // 有子块时先保护目标事务自己的地址选择。
      if (is_valid_child_ptr(child)) {
        // 可变、正在写入或由降级事务管理的子块都跳过本次覆盖。
        if (// skip the ones that the pending version is also modifying
           (child->_is_mutable() || child->_is_pending_io()) ||
           // EXIST_CLEAN extents created by DEMOTE transactions also
           // updates their paddrs, so they should also be skpped.
           (pending_version.t->get_src() == transaction_type_t::DEMOTE)) {
          SUBTRACET(seastore_lba, "skipping {}~{}", t, it->get_key(), it->get_val());
          it++;
          continue;
        } else {
          // 其余子块应来自已有区间，或已失效但映射尚待清除。
          assert(child->_is_exist_clean() ||
                 child->_is_exist_mutation_pending() ||
                 // a pending child might have been invalidated and
                 // its corresponding mapping has not been removed
                 !child->_is_valid());
        }
      }
      SUBTRACET(seastore_lba, "examing v2: {}~{}, v1: {}~{}",
        t, it->get_key(), it->get_val(), iter->get_key(), iter->get_val());
      // 用两边的起点与来源右端判断目标是否是来源的一段。
      auto pending_key = it->get_key();
      auto stable_key = iter->get_key();
      auto stable_end = stable_key + v1.len;
      // 目标起点落在来源的半开区间内时，整段也必须被它覆盖。
      if (pending_key < stable_end && pending_key >= stable_key) {
        auto pending_end = pending_key + v2.len;
        assert(pending_end <= stable_end);
        // 从来源中部开始的片段应有独立的已有干净子块。
        if (pending_key != stable_key) {
          assert(v2.pladdr != v1.pladdr);
          assert(is_valid_child_ptr(child));
          assert(child->_is_exist_clean());
        }
        // 仅在主地址编码不同时改值，单独的影子地址差异不会触发此分支。
        if (v2.pladdr != v1.pladdr) {
          // 先保留目标片段自己的长度和引用计数。
          auto m_v2 = v2;
          // 按逻辑起点的字节距离平移来源物理地址。
          auto off = pending_key.get_byte_distance<extent_len_t>(stable_key);
          auto paddr = v1.pladdr.get_paddr();
          paddr = paddr + off;
          SUBTRACET(seastore_lba, "merging to {}, paddr: {} -> {}",
            t, pending_version, m_v2.pladdr, paddr);
          m_v2.pladdr = paddr;
          // 来源没有影子副本时清空旧值，否则对影子地址应用相同偏移。
          if (v1.shadow_paddr == P_ADDR_NULL) {
            m_v2.shadow_paddr = P_ADDR_NULL;
          } else {
            m_v2.shadow_paddr = (v1.shadow_paddr + off);
          }
          SUBTRACET(seastore_lba, "merging to {}, paddr: {} -> {}",
            t, pending_version, m_v2.pladdr, paddr);
          // 未关联有效子块时才沿用来源校验值，避免覆盖独立片段的校验值。
          if (!is_valid_child_ptr(child)) {
            // exclude the mappings whose children are EXIST_CLEAN ones
            SUBTRACET(seastore_lba, "merging to {}, checksum: {} -> {}",
              t, pending_version, m_v2.checksum, v1.checksum);
            m_v2.checksum = v1.checksum;
          }
          // 回填目标页并按键登记，每个目标键最多修改一次。
          it->set_val(m_v2);
          auto [_it, inserted] = modified.emplace(it->get_key(), m_v2);
          ceph_assert(inserted);
        }
        // 先消费当前片段，只有用尽来源区间才同步推进来源。
        it++;
        if (pending_end == stable_end) {
          iter++;
        }
      // 目标已在来源右侧，继续寻找能覆盖它的来源项。
      } else if (pending_key > stable_key) {
        iter++;
      } else {
        // 目标在来源左侧，后续来源也不可能覆盖它。
        it++;
      }
    }
    // 新页若已经算过校验值，合入地址后必须同步更新缓存值和页头。
    if (pending_version.is_initial_pending() &&
        pending_version.get_last_committed_crc()) {
      // if pending_version has already calculated its crc,
      // calculate it again and keep the on-page checksum in sync.
      // 对修改后的完整页重新计算一次校验值。
      auto crc = pending_version.calc_crc32c();
      pending_version.set_last_committed_crc(crc);
      pending_version.update_in_extent_chksum_field(crc);
    }
    // 交回本页发生地址替换的映射集合。
    return modified;
  }

  // 按目标页键序连续合入，同一个来源区间可以跨多个目标页。
  template <template <typename...> typename Container, typename... T>
  void merge_content_to(Transaction &t, Container<T...> &container) {
    // 来源迭代器在整个目标集合中共享，避免每页都从头匹配。
    auto iter = this->begin();
    for (auto &copy_dest : container) {
      auto &pending_version = static_cast<LBALeafNode&>(*copy_dest);
      // 此路径只需要回填效果，不保留逐项修改清单。
      std::ignore = this->merge_content_to(t, pending_version, iter);
    }
  }

  // 对复制目标集合逐组同步，每组独立遍历来源页。
  void merge_content_to_pending_versions(Transaction &t) {
    this->for_each_copy_dest_set(t, [this, &t](auto &copy_dests) {
#ifndef NDEBUG
      for (auto &copy_dest : copy_dests.dests_by_key) {
        auto &pending_version = static_cast<LBALeafNode&>(*copy_dest);
        assert(pending_version.is_pending());
      }
#endif
      // 使用按键排序的目标集合，满足单向推进来源迭代器的要求。
      this->merge_content_to(t, copy_dests.dests_by_key);
    });
  }

  // 将调用方的修正函数作用于已有页尚未提交的每条增量。
  template <typename Func>
  void adjust_delta(Func &&f) {
    // 首次写入的整页没有这里要修正的修改增量。
    ceph_assert(this->is_mutation_pending());
    this->delta_buffer.for_each(std::forward<Func>(f));
  }
};
// 保留带类型的叶页引用，便于直接访问页内槽位。
using LBALeafNodeRef = TCachedExtentRef<LBALeafNode>;

// 游标保存逻辑键和事务中的叶位置，页替换后可据键重新定位。
struct LBACursor : BtreeCursor<laddr_t, lba::lba_map_val_t, LBALeafNode> {
  // 复用通用游标对父页、事务上下文和修改计数的管理。
  using Base = BtreeCursor<laddr_t, lba::lba_map_val_t, LBALeafNode>;
  // 从树迭代器建立游标时沿用基类构造约定。
  using Base::BtreeCursor;
  // 只有可见且非末尾的逻辑地址值才表示间接引用。
  bool is_indirect() const {
    assert(is_viewable());
    return !is_end() && iter.get_val().pladdr.is_laddr();
  }
  // 零映射也采用物理地址编码，调用方还需检查是否为零。
  bool is_direct() const {
    assert(is_viewable());
    return !is_end() && iter.get_val().pladdr.is_paddr();
  }
  // 保存的逻辑键在父页失效后仍能用作重查依据。
  laddr_t get_laddr() const {
    return key;
  }
  // 从有效直接项取得物理位置，必要时按父页地址解释相对量。
  paddr_t get_paddr() const {
    assert(is_viewable());
    assert(!is_indirect());
    assert(!is_end());
    // 先从页内解码，避免对克隆标识执行物理地址运算。
    auto ret = iter.get_val().pladdr.get_paddr();
    return ret.maybe_relative_to(parent->get_paddr());
  }
  // 用当前键提供上下文，将局部克隆标识还原为中间逻辑地址。
  laddr_t get_intermediate_key() const {
    assert(is_viewable());
    assert(is_indirect());
    assert(!is_end());
    // 普通池直接沿用当前键的池信息。
    if (likely(!hobject_t::is_temp_pool(get_key().get_pool()))) {
      return iter.get_val().pladdr.build_laddr(key);
    } else {
      // 临时池先换回对应池号，避免在临时命名空间中查找直接项。
      auto k = key;
      k.set_pool(hobject_t::POOL_TEMP_START - key.get_pool());
      return iter.get_val().pladdr.build_laddr(k);
    }
  }
  // 读取当前映射保存的校验值，间接项的数据校验由直接项承担。
  checksum_t get_checksum() const {
    assert(is_viewable());
    assert(!is_end());
    return iter.get_val().checksum;
  }
  // 以左闭右开的字节范围判定，恰好落在右端时不属于本项。
  bool contains(laddr_t laddr) const {
    assert(is_viewable());
    return get_laddr() <= laddr && get_laddr() + get_length() > laddr;
  }
  // 返回叶值中的映射引用数，独立于游标对象本身的引用计数。
  extent_ref_count_t get_refcount() const {
    assert(is_viewable());
    assert(!is_end());
    return iter.get_val().refcount;
  }

  // 读取映射记录的区块类型，未指定类型不能用于按类型装载。
  extent_types_t get_extent_type() const {
    assert(iter.get_val().type != extent_types_t::NONE);
    assert(is_viewable());
    assert(!is_end());
    assert(iter.get_val().type != extent_types_t::NONE);
    return iter.get_val().type;
  }

  // 只有非空影子地址才表示此项还记录另一份物理位置。
  bool has_shadow_paddr() const {
    return iter.get_val().shadow_paddr != P_ADDR_NULL;
  }

  // 调用方应先确认影子地址存在。
  paddr_t get_shadow_paddr() const {
    assert(has_shadow_paddr());
    return iter.get_val().shadow_paddr;
  }

  // 等待父叶和槽位重新符合当前事务视图后才能继续解引用。
  base_iertr::future<> refresh();
private:

  // 供管理器读取原始地址编码，保留逻辑和物理两种取值。
  pladdr_t get_pladdr() const {
    return std::move(iter.get_val().pladdr);
  }
  friend class BtreeLBAManager;
};
// 用侵入式引用在异步查找和修改之间传递同一个游标。
using LBACursorRef = boost::intrusive_ptr<LBACursor>;

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::lba::lba_node_meta_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::lba::LBAInternalNode> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::lba::LBACursor> : fmt::ostream_formatter {};
#endif
