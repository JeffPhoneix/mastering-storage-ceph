// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/backref_mapping.h"

namespace crimson::os::seastore {

/**
 * Abstract interface for managing back references that map paddr_t to laddr_t
 */
// 回收器从物理位置反查逻辑归属，树中记录与尚未合并的缓存变更可能不同。
class BackrefManager {
public:
  // 初始化沿用可中断的事务错误通道。
  using mkfs_iertr = base_iertr;
  using mkfs_ret = mkfs_iertr::future<>;
  // 在格式化事务中建立空树，根随外层事务一起提交。
  virtual mkfs_ret mkfs(
    Transaction &t) = 0;

  /**
   * Fetches mappings for paddr_t in range [offset, offset + len)
   *
   * Future will not resolve until all pins have resolved
   */
  // 段清理器在读事务中查树，冲突时重试，随后在写事务中刷新游标并叠加缓存增删。
  using get_mappings_iertr = base_iertr;
  using get_mappings_ret = get_mappings_iertr::future<backref_mapping_list_t>;
  // 查找与左闭右开物理区间相交的记录，末参是终点地址，首条可能跨过左界。
  // 段清理器只负责起点在本轮范围内的记录，会剔除跨左界的首条。
  virtual get_mappings_ret get_mappings(
    Transaction &t,
    paddr_t offset,
    paddr_t end) = 0;

  /**
   * Fetches the mapping for paddr_t
   *
   * Future will not resolve until the pin has resolved
   */
  // 单点查找另以不存在错误区分精确键缺失。
  using get_mapping_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  using get_mapping_ret = get_mapping_iertr::future<BackrefMapping>;
  // 只接受物理起点完全相等的记录，落在记录内部也算未命中。
  virtual get_mapping_ret  get_mapping(
    Transaction &t,
    paddr_t offset) = 0;

  /**
   * rewrite_extent
   *
   * rewrite extent into passed transaction
   */
  // 重写沿用树访问错误，成功时无需交回新地址。
  using rewrite_extent_iertr = base_iertr;
  using rewrite_extent_ret = rewrite_extent_iertr::future<>;
  // 把反向树节点迁移纳入当前事务，旧空间能否复用由提交路径决定。
  virtual rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent) = 0;

  /**
   * Insert new paddr_t -> laddr_t mapping
   */
  // 插入完成后返回指向新记录的映射。
  using new_mapping_iertr = base_iertr;
  using new_mapping_ret = new_mapping_iertr::future<BackrefMapping>;
  // 以物理起点为键保存字节长度、逻辑地址和类型，新区间不得与已有记录重叠。
  virtual new_mapping_ret new_mapping(
    Transaction &t,
    paddr_t key,
    extent_len_t len,
    laddr_t val,
    extent_types_t type) = 0;

  /**
   * Check if a CachedExtent is alive, should be called
   * after replay on each cached extent.
   *
   * @return returns whether the extent is alive
   */
  // 重放后还要沿当前树验证缓存节点，失效和读取失败分别返回布尔值与错误。
  using init_cached_extent_iertr = base_iertr;
  using init_cached_extent_ret = init_cached_extent_iertr::future<bool>;
  // 返回真表示该节点仍能从当前根找到。
  virtual init_cached_extent_ret init_cached_extent(
    Transaction &t,
    CachedExtentRef e) = 0;

  // 按物理起点筛选左闭右开范围内的缓存变更，空逻辑地址表示删除。
  virtual Cache::backref_entry_query_mset_t
  get_cached_backref_entries_in_range(
    paddr_t start,
    paddr_t end) = 0;

  // 反向树自身的节点另行收集，结果保留缓存引用供后续重写。
  using retrieve_backref_extents_in_range_iertr = base_iertr;
  using retrieve_backref_extents_in_range_ret =
    retrieve_backref_extents_in_range_iertr::future<std::vector<CachedExtentRef>>;
  // 按物理范围找候选节点，再按树键核对内部节点或叶节点是否仍有效。
  virtual retrieve_backref_extents_in_range_ret
  retrieve_backref_extents_in_range(
    Transaction &t,
    paddr_t start,
    paddr_t end) = 0;

  // 同时登记节点所在物理地址和它索引的起始键，两者用途不同。
  virtual void cache_new_backref_extent(
    paddr_t paddr,
    paddr_t key,
    extent_types_t type) = 0;

  /**
   * merge in-cache paddr_t -> laddr_t mappings to the on-disk backref tree
   */
  // 合并结果是本次纳入事务的最后一个日志序号，无进展时返回空序号。
  using merge_cached_backrefs_iertr = base_iertr;
  using merge_cached_backrefs_ret = merge_cached_backrefs_iertr::future<journal_seq_t>;
  // 按序号整组应用增删，裁剪器仅在进度非空时提交，写事务遇到 EAGAIN 会触发断言。
  virtual merge_cached_backrefs_ret merge_cached_backrefs(
    Transaction &t,
    // 序号可等于上限，新增节点字节数只在组前检查，最后一组可能突破预算。
    const journal_seq_t &limit,
    const uint64_t max) = 0;

  // 树实现用默认构造的结果表示没有找到待删键。
  struct remove_mapping_result_t {
    // 有命中时保留原物理起点。
    paddr_t offset = P_ADDR_NULL;
    // 保存被移除的字节数，默认零表示没有移除区间。
    extent_len_t len = 0;
    // 保留删除前的逻辑归属，便于对照正向映射。
    laddr_t laddr = L_ADDR_NULL;
  };

  /**
   * delete the mapping for paddr_t offset
   */
  // 接口允许不存在错误，当前树实现对缺键返回空结果。
  using remove_mapping_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  using remove_mapping_ret = remove_mapping_iertr::future<remove_mapping_result_t>;
  // 按精确物理起点删除，命中时还须确认记录类型相符。
  virtual remove_mapping_ret remove_mapping(
    Transaction &t,
    paddr_t offset,
    extent_types_t type) = 0;

  /**
   * scan all extents in both tree and cache,
   * including backref extents, logical extents and lba extents,
   * visit them with scan_mapped_space_func_t
   */
  // 纯随机块后端且未强制保留反向索引时，挂载改扫正向映射，跳过此接口。
  using scan_mapped_space_iertr = base_iertr;
  using scan_mapped_space_ret = scan_mapped_space_iertr::future<>;
  // 前两项为物理地址和反向树节点键，普通映射的第二项为空。
  using scan_mapped_space_func_t = std::function<
    void(paddr_t, paddr_t, extent_len_t, extent_types_t, laddr_t)>;
  // 扫描接管回调，依次报告树记录、缓存增删和树节点，节点的空逻辑地址仍表示占用。
  virtual scan_mapped_space_ret scan_mapped_space(
    Transaction &t,
    scan_mapped_space_func_t &&f) = 0;

  // 设备扫描借用回调并逐条等待其结果，调用方须保持回调存活到扫描结束。
  using scan_device_ret = base_iertr::future<>;
  // 回调收到物理起点、字节长度、类型和逻辑归属，可请求提前结束。
  using scan_device_func_t = std::function<
    base_iertr::future<seastar::stop_iteration>(
      paddr_t, extent_len_t, extent_types_t, laddr_t)>;
  // 从给定键向后扫描同一设备的树记录，缓存只用于排除已删除或改指的项，不补入新键。
  virtual scan_device_ret scan_device(
    Transaction &t,
    paddr_t start,
    scan_device_func_t &f) = 0;

  // 通过接口释放具体树实现。
  virtual ~BackrefManager() {}
};

// 事务管理器独占反向索引，后台清理组件借用它。
using BackrefManagerRef =
  std::unique_ptr<BackrefManager>;

// 由事务管理器装配时传入缓存，供树访问和增量查询共用。
BackrefManagerRef create_backref_manager(
  Cache &cache);

} // namespace crimson::os::seastore::backref
