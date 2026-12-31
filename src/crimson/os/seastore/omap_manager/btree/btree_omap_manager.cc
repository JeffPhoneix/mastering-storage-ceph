// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string.h>

#include "crimson/common/log.h"

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"

SET_SUBSYS(seastore_omap);

namespace crimson::os::seastore::omap_manager {

// 复用调用方所属分片的事务管理器，所有操作都接收外部事务。
BtreeOMapManager::BtreeOMapManager(
  TransactionManager &tm)
  : tm(tm) {}

// 首次写入空树时，用一个叶区间同时承担根和数据存储。
BtreeOMapManager::initialize_omap_ret
BtreeOMapManager::initialize_omap(
  Transaction &t,
  laddr_hint_t hint,
  omap_type_t type)
{
  LOG_PREFIX(BtreeOMapManager::initialize_omap);
  DEBUGT("hint: {}", t, hint);
  // 按树类型选择叶块字节数，沿对象元数据提示分配逻辑区间。
  auto root_extent = co_await tm.alloc_non_data_extent<OMapLeafNode>(
    t, hint, get_leaf_size(type)
  ).handle_error_interruptible(
    // 此处将空间不足视作异常前提，其他声明的分配错误继续上抛。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  // 新叶还没有键值项，整段键域都由它负责。
  root_extent->set_size(0);
  root_extent->init_range(BEGIN_KEY, END_KEY);
  // 深度从叶向上计数，单叶树的深度为一。
  omap_node_meta_t meta{1};
  root_extent->set_meta(meta);
  omap_root_t omap_root;
  // 后续分配使用实际分到的地址前缀，保留设备块大小。
  laddr_t root_laddr = root_extent->get_laddr();
  auto new_hint = laddr_hint_t::create_object_md_hint(
    root_laddr.get_clone_prefix(), hint.block_size);
  // 标记根描述已改变，供上层在写键完成后更新对象元数据。
  omap_root.update(root_laddr, 1, new_hint, type);
  // 把新根直接登记到本事务，随后的写键可复用尚未提交的节点。
  t.set_omap_root(root_laddr, root_extent);
  // 记录当前高度和本事务净增的一个区间。
  t.get_omap_tree_stats().depth = 1u;
  t.get_omap_tree_stats().extents_num_delta++;
  // 返回的是事务内根描述，日志提交仍由外层发起。
  co_return omap_root;
}

// 按根逻辑地址查找当前事务能使用的版本。
OMapNodeRef
BtreeOMapManager::find_txn_root(omap_context_t oc, const omap_root_t &omap_root)
{
  // 根表会解析写时复制后的私有版本，并淘汰已失效的引用。
  auto view = oc.t.get_omap_root_view(omap_root.get_location());
  // 未登记或版本失效都走慢路径，不能据此断定树为空。
  if (!view) {
    return OMapNodeRef();
  }
  // 只在命中有效视图时核对节点深度并统计命中。
  auto node = view->cast<OMapNode>();
  ceph_assert(node->get_node_meta().depth == omap_root.get_depth());
  oc.tm.get_cache()->account_omap_root_txn_hit(oc.t, view->get_type());
  return node;
}

// 在事务根表与逻辑地址查找之间选择读根路径。
BtreeOMapManager::get_root_ret
BtreeOMapManager::get_omap_root(omap_context_t oc, const omap_root_t &omap_root)
{
  // 空地址需要先由调用方建树或直接处理缺失。
  assert(omap_root.get_location() != L_ADDR_NULL);
  laddr_t laddr = omap_root.get_location();
  // 命中时可直接使用事务视图，调试构建还会核对地址查找结果。
  if (auto node = find_txn_root(oc, omap_root)) {
#ifndef NDEBUG
    // the LBA walk must reach the same extent
    auto walked = co_await load_omap_root(oc, omap_root);
    assert(walked == node);
#endif
    co_return node;
  }
  // 未命中则等待地址解析和节点读取，失败时不会写入根表。
  auto node = co_await load_omap_root(oc, omap_root);
  // 缓存成功读到的根，供同一事务下一次下树使用。
  oc.t.set_omap_root(laddr, node);
  co_return node;
}

// 用根描述决定区间的具体类型，根没有可供挂接的父槽。
BtreeOMapManager::get_root_ret
BtreeOMapManager::load_omap_root(omap_context_t oc, const omap_root_t &omap_root)
{
  laddr_t laddr = omap_root.get_location();
  // 深度大于一才有子树，内部根覆盖完整键域。
  if (omap_root.get_depth() > 1) {
    auto extent = co_await omap_load_extent<OMapInnerNode>(
      oc, laddr, omap_root.get_depth(), BEGIN_KEY, END_KEY);
    co_return extent->cast<OMapNode>();
  }
  // 单层树的值直接存于根叶，读取长度由树类型决定。
  auto extent = co_await omap_load_extent<OMapLeafNode>(
    oc, laddr, omap_root.get_depth(), BEGIN_KEY, END_KEY);
  co_return extent->cast<OMapNode>();
}

// 分裂已产生两个替代节点，这里补上指向它们的新根。
BtreeOMapManager::handle_root_split_ret
BtreeOMapManager::handle_root_split(
  omap_context_t oc,
  omap_root_t &omap_root,
  const OMapNode::mutation_result_t& mresult)
{
  LOG_PREFIX(BtreeOMapManager::handle_root_split);
  DEBUGT("{}", oc.t, omap_root);
  // 撤销旧根的快速查找入口，旧映射减引用已由分裂路径处理。
  oc.t.drop_omap_root(omap_root.get_location());
  // 新增的一层只存路由项，按内部节点的固定大小分配。
  auto nroot = co_await oc.tm.alloc_non_data_extent<OMapInnerNode>(
    oc.t, omap_root.hint, OMAP_INNER_BLOCK_SIZE
  ).handle_error_interruptible(
    // 分配失败不会发布新根，空间不足在此被视作断言失败。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  // 分隔键是右节点的下界，左节点继承原根的起点。
  auto [left, right, pivot] = *(mresult.split_tuple);
  // 两个孩子保持原深度，新根比它们高一层。
  omap_node_meta_t meta{omap_root.depth + 1};
  // 完整键域让新节点在进入缓存索引前取得根身份。
  nroot->init_range(BEGIN_KEY, END_KEY);
  nroot->set_meta(meta);
  // 先在第零槽登记左孩子的内存指针。
  nroot->insert_child_ptr(
    nroot->iter_begin().get_offset(),
    dynamic_cast<BaseChildNode<OMapInnerNode, std::string>*>(left.get()));
  // 路由项保存地址的块偏移，最左项以全树起点为下界。
  nroot->journal_inner_insert(nroot->iter_begin(), left->get_laddr().get_offset_blocks(),
                              BEGIN_KEY, nroot->maybe_get_delta_buffer());
  // 第二槽与右孩子对应，指针和布局中的下标必须一致。
  nroot->insert_child_ptr(
    (nroot->iter_begin() + 1).get_offset(),
    dynamic_cast<BaseChildNode<OMapInnerNode, std::string>*>(right.get()));
  // 从分隔键开始的查找应转向右孩子。
  nroot->journal_inner_insert(nroot->iter_begin() + 1, right->get_laddr().get_offset_blocks(),
                              pivot, nroot->maybe_get_delta_buffer());
  // 两项齐备后再改根地址和高度，沿用原树类型与分配提示。
  omap_root.update(nroot->get_laddr(), omap_root.get_depth() + 1, omap_root.hint,
    omap_root.get_type());
  // 让同事务的后续操作直接命中新根。
  oc.t.set_omap_root(nroot->get_laddr(), nroot);
  // 此处只计新增的父节点，子层分裂已自行记账。
  oc.t.get_omap_tree_stats().depth = omap_root.depth;
  ++(oc.t.get_omap_tree_stats().extents_num_delta);
  DEBUGT("l {}, r {}", oc.t, *left, *right);
}

// 仅剩一个孩子的内部根可由该孩子直接接替。
BtreeOMapManager::handle_root_merge_ret
BtreeOMapManager::handle_root_merge(
  omap_context_t oc,
  omap_root_t &omap_root, 
  OMapNode::mutation_result_t mresult)
{
  LOG_PREFIX(BtreeOMapManager::handle_root_merge);
  DEBUGT("{}", oc.t, omap_root);
  // 合并结果持有待撤下的根，移出根表后仍可读取唯一的路由项。
  auto old_root = *(mresult.need_merge);
  oc.t.drop_omap_root(omap_root.get_location());
  // 取首项保存的块偏移，替换根地址中的偏移字段。
  auto iter = old_root->cast<OMapInnerNode>()->iter_begin();
  // 保留地址前缀并降一层，更新标记将触发上层回写。
  omap_root.update(
    omap_root.addr.with_offset_by_blocks(iter->get_val()),
    omap_root.depth -= 1,
    omap_root.hint,
    omap_root.get_type());
  // 高度和区间净变化都反映少掉的这一层。
  oc.t.get_omap_tree_stats().depth = omap_root.depth;
  oc.t.get_omap_tree_stats().extents_num_delta--;
  // 等待旧根逻辑映射减引用，物理空间的释放记账属于提交路径。
  co_await oc.tm.remove(oc.t, old_root->get_laddr()
  ).handle_error_interruptible(
    // 只透传接口允许的错误，其余错误触发断言。
    handle_root_merge_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in handle_root_merge"
    )
  );
}

// 先取得本事务的根，再由具体节点返回可选的值。
BtreeOMapManager::omap_get_value_ret
BtreeOMapManager::omap_get_value(
  const omap_root_t &omap_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(BtreeOMapManager::omap_get_value);
  DEBUGT("key={}", t, key);
  // 保持根引用直到递归读取结束。
  auto extent = co_await get_omap_root(get_omap_context(t, omap_root), omap_root); 
  // 叶层的未命中和读取错误通过不同的返回通道传出。
  co_return co_await extent->get_value(get_omap_context(t, omap_root), key);
}

// 批量写复用一个可修改的根描述。
BtreeOMapManager::omap_set_keys_ret
BtreeOMapManager::omap_set_keys(
  omap_root_t &omap_root,
  Transaction &t,
  std::map<std::string, ceph::bufferlist> keys)
{
  LOG_PREFIX(BtreeOMapManager::omap_set_keys);
  // 每轮等待当前键写完再处理下一键，出错即停止本批。
  for (auto &p: keys) {
    DEBUGT("set key={}", t, p.first);
    // 单键操作可能抬高树根，下一轮须使用更新后的地址。
    co_await omap_set_key(omap_root, t, p.first, p.second);
  }
}

// 写入从根向叶定位，分裂结果沿原路径向上返回。
BtreeOMapManager::omap_set_key_ret
BtreeOMapManager::omap_set_key(
  omap_root_t &omap_root,
  Transaction &t,
  std::string key,
  ceph::bufferlist value)
{
  LOG_PREFIX(BtreeOMapManager::omap_set_key);
  DEBUGT("{} -> 0x{:x} value", t, key, value.length());
  // #FIXME: heap buffer overflow during logging if value is long (e.g. 1020B) 
  // https://tracker.ceph.com/issues/71524
  // DEBUGT("{} -> {}", t, key, value);
  // 读取当前根视图以包含同事务先前写入的修改。
  auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  // 等待子树处理覆盖或插入，超限错误在这里向调用方传播。
  auto mresult = co_await root->insert(get_omap_context(t, omap_root), key, value);
  // 分裂传到树顶才需要额外分配一层。
  if (mresult.status == mutation_status_t::WAS_SPLIT) {
    co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
  }
}

// 单键删除只在结构变化传到根时改写根描述。
BtreeOMapManager::omap_rm_key_ret
BtreeOMapManager::omap_rm_key(
  omap_root_t &omap_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_key);
  DEBUGT("{}", t, key);
  // 以当前事务视图定位要删除的键。
  auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  // 缺键返回节点状态，下面没有针对缺键的错误分支。
  auto mresult = co_await root->rm_key(get_omap_context(t, omap_root), key);
  
  // 重平衡可能换入较长的分隔键，删除也可能导致根分裂。
  if (mresult.status == mutation_status_t::WAS_SPLIT) {
    co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
  } else if (mresult.status == mutation_status_t::NEED_MERGE) {
    // 从欠满结果取得修改后的节点，原根引用可能仍指向旧版本。
    auto root = *(mresult.need_merge);
    // 只有单孩子的内部根可降层，空叶根仍可继续使用。
    if (root->get_node_size() == 1 && omap_root.depth != 1) {
      co_await handle_root_merge(get_omap_context(t, omap_root), omap_root, mresult);
    }
  }
}

// 按集合迭代顺序逐键删除，每项都等待结构修复完成。
BtreeOMapManager::omap_rm_keys_ret
BtreeOMapManager::omap_rm_keys(
  omap_root_t &omap_root,
  Transaction &t,
  std::set<std::string> keys)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_keys);
  auto type = omap_root.get_type();
  // 前一轮可能换根，不能把循环开始时的节点用于所有键。
  for (auto &p: keys) {
    DEBUGT("{} remove key={} ...", t, type, p);
    co_await omap_rm_key(omap_root, t, p);
  }
}

// 从当前根反复定位剩余区间，每轮交给一个叶节点删除。
BtreeOMapManager::omap_rm_key_range_ret
BtreeOMapManager::omap_rm_key_range(
  omap_root_t &omap_root,
  Transaction &t,
  const std::string &first,
  const std::string &last)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_key_range);
  DEBUGT("{} ~ {}", t, first, last);
  // 删除范围允许两端相等，但不接受空字符串作为上界。
  assert(first <= last);
  assert(last != "");
  // 首次下树尚无根深度，也未请求查找后继或标记结束。
  key_range_t key_range(first, last, 0, false, false);
  // 终止由共享游标决定，单轮结构调整成功不代表删完整段。
  while (key_range.total_complete == false) {
    // 上一轮可能抬高或降低根，重新读取根及其当前深度。
    auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
    key_range.root_depth = omap_root.depth;
    // 叶层更新完成状态，祖先负责找出下一棵子树的起点。
    auto mresult = co_await root->rm_key_range(get_omap_context(t, omap_root), key_range);
    // 无结构变化时直接复查游标，避免重复使用旧路径。
    if (mresult.status == mutation_status_t::SUCCESS) {
      continue;
    // 先接好分裂后的两个节点，再从新根继续定位。
    } else if (mresult.status == mutation_status_t::WAS_SPLIT) {
      co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
    } else if (mresult.status == mutation_status_t::NEED_MERGE) {
      // 欠满本身不足以降层，还要核对根的类型和剩余项数。
      auto root = *(mresult.need_merge);
      if (root->get_node_size() == 1 && omap_root.depth != 1) {
        // 旧根减引用完成后才可进入下一轮。
        co_await handle_root_merge(get_omap_context(t, omap_root), omap_root, mresult);
      }
    }
  }
}

// 在根读取成功后启动回调遍历，把停止决定传回调用者。
BtreeOMapManager::omap_iterate_ret
BtreeOMapManager::omap_iterate(
  const omap_root_t &omap_root,
  Transaction &t,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(BtreeOMapManager::omap_iterate);
  DEBUGT("{}, {}", t, omap_root, start_from);
  // 后续回调按值保存，事务、根描述和定位信息由调用方保持有效。
  return get_omap_root(
    get_omap_context(t, omap_root),
    omap_root
  ).si_then([this, &t, &start_from, callback, &omap_root](auto extent) {
    // 传入同一个定位对象，让跨叶遍历接续上一次停留的位置。
    return extent->iterate(
      get_omap_context(t, omap_root),
      start_from,
      callback);
  });
}

// 列举操作将可选边界和条数限制传给根节点。
BtreeOMapManager::omap_list_ret
BtreeOMapManager::omap_list(
  const omap_root_t &omap_root,
  Transaction &t,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  omap_list_config_t config)
{
  LOG_PREFIX(BtreeOMapManager::omap_list);
  // 仅在两端都指定时检查键序，单侧缺省表示该侧不设限。
  if (first && last) {
    DEBUGT("{}, first: {}, last: {}", t, omap_root, *first, *last);
    assert(last >= first);
  } else if (first) {
    DEBUGT("{}, first: {}", t, omap_root, *first);
  } else if (last) {
    DEBUGT("{}, last: {}", t, omap_root, *last);
  } else {
    DEBUGT("{}", t, omap_root);
  }

  // 按值保存分页配置，端点引用要持续到异步列举结束。
  return get_omap_root(
    get_omap_context(t, omap_root),
    omap_root
  ).si_then([this, config, &t, &first, &last, &omap_root](auto extent) {
    // 直接返回子树汇总的完成标记与键值集合。
    return extent->list(
      get_omap_context(t, omap_root),
      first,
      last,
      config);
  });
}

// 清空先解除后代映射，最后再移除根自身。
BtreeOMapManager::omap_clear_ret
BtreeOMapManager::omap_clear(
  omap_root_t &omap_root,
  Transaction &t)
{
  LOG_PREFIX(BtreeOMapManager::omap_clear);
  DEBUGT("{}", t, omap_root);
  // 取得根的事务视图，确保能遍历到尚未提交的子项。
  auto extent = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  // 等全部后代处理成功后才撤下根表入口。
  co_await extent->clear(get_omap_context(t, omap_root));
  t.drop_omap_root(omap_root.get_location());
  // 在同一事务中减去根映射引用，失败时跳过后面的置空。
  co_await tm.remove(t, omap_root.get_location()
  ).handle_error_interruptible(
    // 约定之外的删除错误按内部不变量破坏处理。
    omap_clear_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in BtreeOMapManager::omap_clear"
    )
  );
  // 空地址和零深度表示无树，保留类型并标记对象元数据待更新。
  omap_root.update(
    L_ADDR_NULL,
    0, LADDR_HINT_NULL, omap_root.get_type());
}

}
