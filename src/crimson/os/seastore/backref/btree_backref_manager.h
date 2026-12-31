// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"
#include "crimson/os/seastore/btree/fixed_kv_btree.h"

namespace crimson::os::seastore::backref {

// 节点块大小以字节计，映射的区间长度可跨多个块。
constexpr size_t BACKREF_BLOCK_SIZE = 4096;

// 把物理地址索引、叶值布局和游标组合成反向映射树。
using BackrefBtree = FixedKVBtree<
  paddr_t, backref_map_val_t, BackrefInternalNode,
  BackrefLeafNode, BackrefCursor, BACKREF_BLOCK_SIZE>;

// 管理树中的物理区间映射，并为日志裁剪和空间回收提供缓存查询。
class BtreeBackrefManager : public BackrefManager {
public:

  // 借用事务管理器创建的缓存，使树操作与日志增量共享同一份状态。
  BtreeBackrefManager(Cache &cache)
    : cache(cache)
  {}

  // 在格式化事务内建立空树并设置根描述，提交由调用方负责。
  mkfs_ret mkfs(
    Transaction &t) final;

  // 只按物理起点精确查找，未命中返回不存在错误。
  get_mapping_ret  get_mapping(
    Transaction &t,
    paddr_t offset) final;

  // 返回与非空区间 [offset, end) 相交的树内映射，首项可能从左界之前开始。
  get_mappings_ret get_mappings(
    Transaction &t,
    paddr_t offset,
    paddr_t end) final;

  // 在指定物理起点插入长度为 len 字节的映射，调用方须保证区间无重叠。
  new_mapping_ret new_mapping(
    Transaction &t,
    paddr_t key,
    extent_len_t len,
    laddr_t val,
    extent_types_t type) final;

  // 整组归并序号不超过 limit 的变更，每组开始前按 max 字节检查新增节点预算。
  merge_cached_backrefs_ret merge_cached_backrefs(
    Transaction &t,
    const journal_seq_t &limit,
    const uint64_t max) final;

  // 按起点删除并核对类型，命中时返回原地址和长度，未命中走默认结果分支。
  remove_mapping_ret remove_mapping(
    Transaction &t,
    paddr_t offset,
    extent_types_t type) final;

  // 依次上报树中映射、缓存分配变更和反向树节点，供挂载时重建空间占用。
  scan_mapped_space_ret scan_mapped_space(
    Transaction &t,
    scan_mapped_space_func_t &&f) final;

  // 从给定地址扫描同一设备的树项，逐项等待回调决定是否提前停止。
  scan_device_ret scan_device(
    Transaction &t,
    paddr_t paddr,
    scan_device_func_t &f) final;

  // 重放后核实缓存中的反向树节点是否仍能从当前根到达。
  init_cached_extent_ret init_cached_extent(
    Transaction &t,
    CachedExtentRef e) final;

  // 在事务中迁移树节点并修正上层引用，旧节点随事务退役。
  rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent) final;

  // 按物理起点复制 [start, end) 内的缓存增量，同址的多次变更都要保留。
  Cache::backref_entry_query_mset_t
  get_cached_backref_entries_in_range(
    paddr_t start,
    paddr_t end) final;

  // 按节点自身地址选取 [start, end] 内的候选项，再从树中取回对应节点。
  retrieve_backref_extents_in_range_ret
  retrieve_backref_extents_in_range(
    Transaction &t,
    paddr_t start,
    paddr_t end) final;

  // 记录节点存放地址、子树起始键及类型，供回收时从物理位置反查树路径。
  void cache_new_backref_extent(
    paddr_t paddr,
    paddr_t key,
    extent_types_t type) final;

private:
  // 缓存持有根块、按日志序号分组的增量和独立的反向树节点索引。
  Cache &cache;

  // 每次操作都绑定传入事务，避免把上一次查找的可见版本带入新事务。
  op_context_t get_context(Transaction &t) {
    return op_context_t{cache, t};
  }
};

} // namespace crimson::os::seastore::backref
