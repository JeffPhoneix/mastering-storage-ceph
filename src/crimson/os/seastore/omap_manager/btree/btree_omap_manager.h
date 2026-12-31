// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"

namespace crimson::os::seastore::omap_manager {
/**
 * BtreeOMapManager
 *
 * Uses a btree to track :
 * string -> string mapping for each onode omap
 */

// 管理单棵树的入口和高度变化，事务的提交由外层 SeaStore 负责。
class BtreeOMapManager : public OMapManager {
  // 借用分片的事务管理器，节点分配和旧映射减引用都经由它。
  TransactionManager &tm;

  // 每次下树前从当前根描述取地址和分配提示，换根后重新构造。
  omap_context_t get_omap_context(
    Transaction &t, const omap_root_t &omap_root) {
    // 未指定树类型时无法选择叶块尺寸。
    ceph_assert(omap_root.type < omap_type_t::NONE);
    // 事务按引用贯穿递归，根地址按值提供本次寻址的前缀。
    return omap_context_t{tm, t, omap_root.hint, omap_root.type, omap_root.addr};
  }

  /* get_omap_root
   *
   * load omap tree root node
   */
  // 找根沿用基础错误集合，成功时引用保持节点存活。
  using get_root_iertr = base_iertr;
  using get_root_ret = get_root_iertr::future<OMapNodeRef>;
  // 调用方须先处理空根，已有根优先取事务可见的版本。
  static get_root_ret get_omap_root(
    omap_context_t c,
    const omap_root_t &omap_root);

  /* find_txn_root
   *
   * root from the transaction's root table, or null
   */
  // 同步查事务根表，空引用表示仍需按逻辑地址查找。
  static OMapNodeRef find_txn_root(
    omap_context_t c,
    const omap_root_t &omap_root);

  /* load_omap_root
   *
   * read the root by laddr, with an LBA walk
   */
  // 绕过事务根表，按树高选择读取的节点布局。
  static get_root_ret load_omap_root(
    omap_context_t c,
    const omap_root_t &omap_root);

  /* handle_root_split
   *
   * root has been split and needs to update omap_root_t
   */
  // 新根分配完成后才可把分裂结果接到更高一层。
  using handle_root_split_iertr = base_iertr;
  using handle_root_split_ret = handle_root_split_iertr::future<>;
  // 消费左右节点和分隔键，原地更新调用方持有的根描述。
  handle_root_split_ret handle_root_split(
    omap_context_t c,
    omap_root_t &omap_root,
    const OMapNode::mutation_result_t& mresult);

  /* handle_root_merge
   *
   * root node has only one item and it is not leaf node, need remove a layer
   */
  // 降层操作要等待旧根映射减引用，错误通过返回的异步结果传递。
  using handle_root_merge_iertr = base_iertr;
  using handle_root_merge_ret = handle_root_merge_iertr::future<>;
  // 只接受仅剩一个子项的内部根，叶根不能再降层。
  handle_root_merge_ret handle_root_merge(
    omap_context_t oc,
    omap_root_t &omap_root, 
    OMapNode:: mutation_result_t mresult);

public:
  // 管理器本身不持有各对象的根，调用时由上层传入。
  explicit BtreeOMapManager(TransactionManager &tm);

  // 为尚无映射的对象创建空叶根，返回需写回的根描述。
  initialize_omap_ret initialize_omap(
    Transaction &t,
    laddr_hint_t hint,
    omap_type_t type) final;

  // 查不到键时返回空可选值，保留长度为零的有效值。
  omap_get_value_ret omap_get_value(
    const omap_root_t &omap_root,
    Transaction &t,
    std::string key) final;

  // 同名键覆盖旧值，单项超限可返回尺寸错误。
  omap_set_key_ret omap_set_key(
    omap_root_t &omap_root,
    Transaction &t,
    std::string key, ceph::bufferlist value) final;

  // 按键序逐项写入，后续项可见前一项造成的换根。
  omap_set_keys_ret omap_set_keys(
    omap_root_t &omap_root,
    Transaction &t,
    std::map<std::string, ceph::bufferlist> keys) final;

  // 缺键不向外报错，删除后可能调整根的高度。
  omap_rm_key_ret omap_rm_key(
    omap_root_t &omap_root,
    Transaction &t,
    std::string key) final;

  // 从包含的起点删到排除的终点，终点必须非空。
  omap_rm_key_range_ret omap_rm_key_range(
    omap_root_t &omap_root,
    Transaction &t,
    const std::string &first,
    const std::string &last) final;

  // 逐项同步调用回调，异步遍历期间持续更新调用方的定位信息。
  omap_iterate_ret omap_iterate(
    const omap_root_t &omap_root,
    Transaction &t,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback) final;

  // 按可选端点和条数限制返回有序映射及完成标记。
  omap_list_ret omap_list(
    const omap_root_t &omap_root,
    Transaction &t,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    omap_list_config_t config = omap_list_config_t()) final;

  // 移除整棵树并把根描述置空，保留树类型供重新创建。
  omap_clear_ret omap_clear(
    omap_root_t &omap_root,
    Transaction &t) final;

  // 在同一事务中依次删除去重后的键。
  omap_rm_keys_ret omap_rm_keys(
    omap_root_t &omap_root,
    Transaction &t,
    std::set<std::string> keys) final;
};
// 用独占指针管理具体管理器的生命周期。
using BtreeOMapManagerRef = std::unique_ptr<BtreeOMapManager>;

}
