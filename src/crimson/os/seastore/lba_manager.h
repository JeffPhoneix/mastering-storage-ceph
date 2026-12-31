// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/lba_mapping.h"
#include "crimson/os/seastore/logical_child_node.h"

namespace crimson::os::seastore {

// 游标定位事务视图中的叶项，树结构变化后可能需要刷新。
using LBACursor = lba::LBACursor;
// 用引用跨异步步骤保留游标对象，能否继续读取仍取决于视图。
using LBACursorRef = lba::LBACursorRef;

/**
 * Abstract interface for managing the logical to physical mapping
 */
// 事务管理器通过此接口修改逻辑区间、追踪共享引用并核实回收候选。
class LBAManager {
public:
  // 建树沿用事务可中断的基础错误集合。
  using mkfs_iertr = base_iertr;
  // 完成信号只覆盖当前事务内的建树操作。
  using mkfs_ret = mkfs_iertr::future<>;
  // 格式化时在传入事务中建立空映射树。
  virtual mkfs_ret mkfs(
    Transaction &t
  ) = 0;

  // 范围查询允许空结果，无须用缺项错误表示空洞。
  using get_cursors_iertr = base_iertr;
  // 列表按逻辑地址顺序保留命中的叶项。
  using get_cursors_ret = get_cursors_iertr::future<std::list<LBACursorRef>>;
  // 从可能跨过起点的映射开始，收集与指定字节范围相交的项。
  virtual get_cursors_ret get_cursors(
    Transaction &t,
    laddr_t offset, extent_len_t length) = 0;

  // 单项查找额外用 enoent 表示没有符合条件的映射。
  using get_cursor_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  // 成功时交回定位该项的游标引用。
  using get_cursor_ret = get_cursor_iertr::future<LBACursorRef>;
  // 默认精确匹配起始键，开启包含查找后也接受落在区间内部的地址。
  virtual get_cursor_ret get_cursor(
    Transaction &t,
    laddr_t offset,
    bool search_containing = false) = 0;
  // 已有逻辑子节点时可沿父节点跟踪信息定位叶项。
  virtual get_cursor_ret get_cursor(
    Transaction &t,
    LogicalChildNode &extent) = 0;

  // 下界查找允许返回树尾游标，便于在末尾插入。
  using lower_bound_ret = base_iertr::future<LBACursorRef>;
  // 返回起始键大于等于给定地址的第一项或树尾。
  virtual lower_bound_ret lower_bound(
    Transaction &t,
    laddr_t laddr) = 0;

  // 按右端点查找时，越过最后一项会得到缺项错误。
  using upper_bound_right_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  // 返回的候选可能从查询地址右侧才开始。
  using upper_bound_right_ret = upper_bound_right_iertr::future<LBACursorRef>;
  // 找右端点严格超过给定地址的首项，调用方还需自行判断是否覆盖该点。
  virtual upper_bound_right_ret upper_bound_right(
    Transaction &t,
    laddr_t laddr) = 0;

#ifdef UNIT_TESTS_BUILT
  using get_end_mapping_iertr = base_iertr;
  using get_end_mapping_ret = get_end_mapping_iertr::future<LBACursorRef>;
  virtual get_end_mapping_ret get_end_mapping(Transaction &t) = 0;
#endif

  /**
   * Allocates a new mapping referenced by LBARef
   *
   * Offset will be relative to the block offset of the record
   * This mapping will block from transaction submission until set_paddr
   * is called on the LBAMapping.
   */
  // 分配修改事务中的树，错误随事务向上层传递。
  using alloc_extent_iertr = base_iertr;
  // 单项分配返回新叶项的位置，物理地址仍可能待定。
  using alloc_extent_ret = alloc_extent_iertr::future<LBACursorRef>;
  // 按提示寻找容纳子节点的逻辑空隙，用给定引用数建立映射。
  virtual alloc_extent_ret alloc_extent(
    Transaction &t,
    laddr_hint_t hint,
    LogicalChildNode &nextent,
    extent_ref_count_t refcount) = 0;

  // 批量结果按输入区间顺序保存各项游标。
  using alloc_extents_ret = alloc_extent_iertr::future<
    std::vector<LBACursorRef>>;
  // 按整批所需空间选址，再用统一的初始引用数关联各子节点。
  virtual alloc_extents_ret alloc_extents(
    Transaction &t,
    laddr_hint_t hint,
    std::vector<LogicalChildNodeRef> extents,
    extent_ref_count_t refcount) = 0;
  /*
   * Allocate extents at "pos"
   *
   * Returns the inserted lba mappings
   */
  // 已有插入位置时利用游标定位，按子节点已有的逻辑地址插入。
  virtual alloc_extents_ret alloc_extents(
    Transaction &t,
    LBACursorRef cursor,
    std::vector<LogicalChildNodeRef> ext) = 0;

  // 克隆同时交回新旧位置，避免调用方沿用树修改前的游标。
  struct clone_mapping_ret_t {
    // 新键上的间接映射指向共享数据。
    LBACursorRef cloned_mapping;
    // 源映射可能因增加引用或插入而需要刷新。
    LBACursorRef orig_mapping;
  };
  // 克隆插入沿用映射分配的错误约定。
  using clone_mapping_iertr = alloc_extent_iertr;
  // 两个游标在同一事务视图中返回。
  using clone_mapping_ret = clone_mapping_iertr::future<clone_mapping_ret_t>;
  /*
   * Clones (part of) "mapping" at the position "pos" with the new lba key "laddr".
   */
  // 以中间键和字节长度选择共享片段，仅在要求时增加直接映射的引用数。
  virtual clone_mapping_ret clone_mapping(
    Transaction &t,
    LBACursorRef pos,		// the destined position
    LBACursorRef mapping,	// the mapping to be cloned
    laddr_t laddr,		// the new lba key of the cloned mapping
    laddr_t inter_key,	        // offset within mapping of the target of the
                                // clone
    extent_len_t len,		// the length of the part to be cloned
    bool updateref		// whether to update the refcount of the
				// direct mapping
  ) = 0;

  // 移动结果的含义取决于源位置是否保留克隆。
  struct move_mapping_ret_t {
    // 普通移动返回删除后的后继，保留克隆时指向原位的间接项。
    LBACursorRef src;
    // 普通移动返回新项之后的位置，保留克隆时指向移入的直接项。
    LBACursorRef dest;
  };
  /*
   * move_and_clone_direct_mapping
   *
   * move the direct mapping "src" to "dest" and clone it at the
   * position of "src".
   *
   * Return: the new indirect mapping and the moved direct mapping
   */
  // 移动涉及向目标位置插入，复用分配错误集合。
  using move_mapping_iertr = alloc_extent_iertr;
  // 一次异步操作同时更新两端的遍历位置。
  using move_mapping_ret = move_mapping_iertr::future<move_mapping_ret_t>;
  // 将数据子节点关联到目标直接项，再把源项改为指向目标的间接项。
  virtual move_mapping_ret move_and_clone_direct_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode &extent) = 0;

  /*
   * move_indirect_mapping
   *
   * move the indirect mapping "src" to dest, and remove "src".
   *
   * Return: the mapping next to "src" and the original "dest"
   */
  // 复制间接项后移除源键，无须转移数据子节点。
  virtual move_mapping_ret move_indirect_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest) = 0;

  /*
   * move_direct_mapping
   *
   * move the indirect mapping "src" to dest, and remove "src".
   *
   * Return: the mapping next to "src" and the original "dest"
   */
  // 此重载要求直接项，复制时在目标叶项重新关联传入的子节点。
  virtual move_mapping_ret move_direct_mapping(
    Transaction &t,
    LBACursorRef src,
    laddr_t dest_laddr,
    LBACursorRef dest,
    LogicalChildNode &extent) = 0;

  // 升层沿用树更新的事务错误。
  using promote_extent_iertr = base_iertr;
  // 升层可能拆成多项，接口只通知全部更新完成。
  using promote_extent_ret = promote_extent_iertr::future<>;
  // 将新副本设为直接映射的主地址，按片段偏移保留原地址作为影子地址。
  virtual promote_extent_ret promote_extent(
    Transaction &t,
    LBACursor &cursor,
    std::vector<LogicalChildNodeRef> extents) = 0;

  // 降层要求游标仍可见且已有影子地址。
  using demote_extent_iertr = base_iertr;
  // 调用方用更新后的游标继续访问恢复的直接项。
  using demote_extent_ret = demote_extent_iertr::future<LBACursorRef>;
  // 用影子地址恢复主地址并清空影子字段，传入节点须对应原副本。
  virtual demote_extent_ret demote_extent(
    Transaction &t,
    LBACursor &cursor,
    LogicalChildNode &extent) = 0;

  // 按提示寻找指定字节长度的空隙，用零地址占位并保留区间类型。
  virtual alloc_extent_ret reserve_region(
    Transaction &t,
    laddr_hint_t hint,
    extent_len_t len,
    extent_types_t type) = 0;

  /*
   * Inserts a zero mapping at the position "pos" with
   * the key "laddr" and length "len"
   */
  // 已知插入点时直接在给定逻辑键建立零映射。
  virtual alloc_extent_ret reserve_region(
    Transaction &t,
    LBACursorRef cursor,
    laddr_t hint,
    extent_len_t len,
    extent_types_t type) = 0;

  // 按地址更新引用时，精确查找可能先报缺项。
  using ref_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;

  /**
   * Update ref count on mapping
   */
  // 有符号增量不能使计数为负，归零时删除该项并返回后继。
  virtual base_iertr::future<LBACursorRef> update_mapping_refcount(
    Transaction &t,
    LBACursorRef cursor,
    int delta) = 0;
  // 只需要更新结果时可传地址，由接口完成查找和修改。
  ref_iertr::future<> update_mapping_refcount(
    Transaction &t,
    laddr_t addr,
    int delta) {
    // 先在同一事务中精确找键，缺项时不会修改邻近区间。
    auto cursor = co_await get_cursor(t, addr);
    // 等待树更新完成，按地址调用者无需接收新游标。
    co_await update_mapping_refcount(t, cursor, delta);
  }

  // 每项描述原区间中要保留的一个片段。
  struct remap_entry_t {
    // 从原映射起点计算字节偏移，各项共用同一基准。
    extent_len_t offset;
    // 片段的字节长度与偏移之和不能超过原长度。
    extent_len_t len;
    // 直接项借用对应子节点，间接项必须留空。
    LogicalChildNode* extent = nullptr;
    // 保存片段边界和可选节点引用，节点生命周期由调用方维护。
    remap_entry_t(
      extent_len_t _offset,
      extent_len_t _len,
      LogicalChildNode *extent = nullptr)
      : offset(_offset), len(_len), extent(extent)
    {}
  };
  // 重映射接口允许传播缺项错误。
  using remap_iertr = ref_iertr;
  // 返回向量只包含重映射所得的游标。
  using remap_ret = remap_iertr::future<std::vector<LBACursorRef>>;

  /**
   * remap_mappings
   *
   * Remap an original mapping into new ones
   * Return the old mapping's info and new mappings
   */
  // 对默认引用数的源项按片段重建映射，直接项还要求绝对物理地址。
  virtual remap_ret remap_mappings(
    Transaction &t,
    LBACursorRef orig_mapping,
    std::vector<remap_entry_t> remaps
    ) = 0;

  /**
   * Should be called after replay on each cached extent.
   * Implementation must initialize the LBAMapping on any
   * LogicalChildNode's and may also read in any dependent
   * structures, etc.
   *
   * @return returns whether the extent is alive
   */
  // 重放后的核对可能需要异步读取树节点。
  using init_cached_extent_iertr = base_iertr;
  // 布尔值表示缓存对象是否仍由当前树引用。
  using init_cached_extent_ret = init_cached_extent_iertr::future<bool>;
  // 为仍存活的逻辑子节点恢复父子关联，让缓存能够剔除旧副本。
  virtual init_cached_extent_ret init_cached_extent(
    Transaction &t,
    CachedExtentRef e) = 0;

#ifdef UNIT_TESTS_BUILT
  using check_child_trackers_ret = base_iertr::future<>;
  virtual check_child_trackers_ret check_child_trackers(Transaction &t) = 0;
#endif

  /**
   * Calls f for each mapping in [begin, end)
   */
  // 遍历期间的树读取错误会终止扫描。
  using scan_mappings_iertr = base_iertr;
  // 完成信号覆盖范围内的同步回调。
  using scan_mappings_ret = scan_mappings_iertr::future<>;
  // 回调依次接收逻辑键、主物理地址、影子地址和字节长度。
  using scan_mappings_func_t = std::function<
    void(laddr_t, paddr_t, paddr_t, extent_len_t)>;
  // 仅对相交的直接项调用回调，间接引用不重复报告。
  virtual scan_mappings_ret scan_mappings(
    Transaction &t,
    laddr_t begin,
    laddr_t end,
    scan_mappings_func_t &&f) = 0;

  /**
   * rewrite_extent
   *
   * rewrite extent into passed transaction
   */
  // 回收时重写树节点沿用事务错误。
  using rewrite_extent_iertr = base_iertr;
  // 完成表示重写已纳入事务，持久化仍由提交路径负责。
  using rewrite_extent_ret = rewrite_extent_iertr::future<>;
  // 让树复制自身的叶节点或内部节点并修正父级引用。
  virtual rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent) = 0;

  /**
   * update_mapping
   *
   * update lba mapping for rewrite
   */
  // 单项重写用旧地址和旧长度核对要替换的映射。
  using update_mapping_iertr = base_iertr;
  // 返回保留下来的引用数，供重写方判断共享状态。
  using update_mapping_ret = base_iertr::future<extent_ref_count_t>;
  // 旧地址匹配主副本时更新地址、长度和校验值，否则须匹配影子副本且只替换影子地址。
  virtual update_mapping_ret update_mapping(
    Transaction& t,
    LBACursorRef cursor,
    extent_len_t prev_len,
    paddr_t prev_addr,
    LogicalChildNode& nextent) = 0;

  /**
   * update_mappings
   *
   * update lba mappings for delayed allocated extents
   */
  // 批量回填沿用单项更新的错误约定。
  using update_mappings_iertr = update_mapping_iertr;
  // 调用方须等待所有待更新项完成后再准备日志记录。
  using update_mappings_ret = update_mappings_iertr::future<>;
  // 沿子节点定位父叶项，核对原地址并回填校验值，脏数据裁剪改写主地址时清除影子地址。
  virtual update_mappings_ret update_mappings(
    Transaction& t,
    const std::list<LogicalChildNodeRef>& extents) = 0;

  /**
   * get_physical_extent_if_live
   *
   * Returns extent at addr/laddr if still live (if laddr
   * still points at addr).  Extent must be an internal, physical
   * extent.
   *
   * Returns a null CachedExtentRef if extent is not live.
   */
  // 回收查活把读树错误与正常的旧地址失效分开。
  using get_physical_extent_if_live_iertr = base_iertr;
  // 成功结果允许为空，表示该物理节点已不再存活。
  using get_physical_extent_if_live_ret =
    get_physical_extent_if_live_iertr::future<CachedExtentRef>;
  // 结合节点类型、逻辑键和候选物理地址核实当前树是否仍指向该节点。
  virtual get_physical_extent_if_live_ret get_physical_extent_if_live(
    Transaction &t,
    extent_types_t type,
    paddr_t addr,
    laddr_t laddr,
    extent_len_t len) = 0;

  /*
   * scan all extents in the tree, including logical extents
   * and lba extents, visit them with scan_mapped_space_func_t.
   * 
   * Note that it's only when both the main and secondary devices
   * are RBMs that this method can be used to scan the disk space
   */
  // 全树空间核算沿用事务读取错误。
  using scan_mapped_space_iertr = base_iertr;
  // 遍历数据区间和树节点两部分后才完成。
  using scan_mapped_space_ret = scan_mapped_space_iertr::future<>;
  // 按物理地址、字节数、区间类型和逻辑键报告占用。
  using scan_mapped_space_func_t = std::function<
    void(paddr_t, extent_len_t, extent_types_t, laddr_t)>;
  // 先跳过间接项和零映射统计数据，再遍历树自身占用的物理块。
  virtual scan_mapped_space_ret scan_mapped_space(
    Transaction &t,
    scan_mapped_space_func_t &&f) = 0;

  // 允许经抽象接口销毁具体的树管理器。
  virtual ~LBAManager() {}
};
// 事务管理器独占映射管理器，后者借用缓存。
using LBAManagerRef = std::unique_ptr<LBAManager>;

inline std::ostream &operator<<(
  std::ostream &lhs,
  const LBAManager::remap_entry_t &rhs)
{
  return lhs << "remap_entry_t("
	     << "offset=0x" << std::hex << rhs.offset
	     << ", len=0x" << rhs.len << std::dec
	     << ", extent=" << rhs.extent
	     << ")";
}

class Cache;
namespace lba {
// 以当前存储实例的缓存和索引创建映射管理器。
LBAManagerRef create_lba_manager(Cache &cache, store_index_t store_index);
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::LBAManager::remap_entry_t> : fmt::ostream_formatter {};
#endif
