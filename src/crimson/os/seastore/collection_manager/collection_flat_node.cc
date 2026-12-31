// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/buffer.h"
#include "osd/osd_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore);
  }
}

namespace crimson::os::seastore::collection_manager {

// 将一条已解码的日志操作应用到集合表，调用方负责提供对应的基线版本。
void delta_t::replay(coll_map_t &l) const
{
  // 操作码决定是否使用记录中的集合值。
  switch (op) {
  case op_t::INSERT: {
    // 与正常插入共用 emplace，遇到已有键会保留原值，这里不检查插入结果。
    l.insert(coll, value);
    break;
  }
  case op_t::UPDATE: {
    // 用记录中的分裂位数和 onode 树根一起覆盖旧值。
    l.update(coll, value);
    break;
  }
  case op_t::REMOVE: {
    // 删除只依赖集合标识，键已不存在时表保持不变。
    l.erase(coll);
    break;
  }
  case op_t::INVALID: {
    // 默认构造的无效操作不能作为有效增量回放。
    assert(0 == "impossible");
    break;
  }
  __builtin_unreachable();
  }
}


std::ostream &FlatCollectionNode::print_detail_l(std::ostream &out) const
{
  return out;
}

// 从当前节点的解码表生成独立的集合列表。
FlatCollectionNode::list_ret
FlatCollectionNode::list()
{
  logger().debug("FlatCollectionNode:{}, {}", __func__, *this);
  // 结果按值保存，调用方无需继续持有节点引用。
  CollectionManager::list_ret_bare list_result;
  // 按映射的键序逐项遍历，每个集合只返回一条记录。
  for (auto &[coll, value] : decoded) {
    // 将内部字段转换为上层使用的分裂位数和 onode 根逻辑地址。
    list_result.emplace_back(coll, coll_info_t(value.bits, value.onode_root));
  }
  // 遍历结束即可移交结果，读块等待已在管理器中完成。
  return list_ret(
    interruptible::ready_future_marker{},
    std::move(list_result));
}

// 在事务可写的集合表中试插，容量不足时让管理器换块。
FlatCollectionNode::create_ret
FlatCollectionNode::create(coll_context_t cc, coll_t coll, coll_value_t value)
{
  logger().debug("FlatCollectionNode:{}", __func__);
  // 从只读版本进入时，不能把试插结果暴露给共享该版本的读者。
  if (!is_mutable()) {
    // 由事务管理器取得本事务可写的节点副本。
    auto mut = cc.tm.get_mutable_extent(cc.t, this)->cast<FlatCollectionNode>();
    // 在副本上重新走容量检查，并透传其插入结果。
    return mut->create(cc, coll, value);
  }
  logger().debug("FlatCollectionNode::create {} {} {}", coll, value.bits, *this);
  // 先插入才能按整个映射的编码长度判断本次新增能否放下。
  auto [iter, inserted] = decoded.insert(coll, value);
  // 创建要求键原先不存在，重复键不能进入溢出回滚路径。
  assert(inserted);
  // 比较编码字节数和块容量，恰好填满仍可成功。
  if (encoded_sizeof((base_coll_map_t&)decoded) > get_bptr().length()) {
    // 只撤销本次试插，保留事务中此前已完成的修改。
    decoded.erase(iter);
    // 此时尚未追加增量或覆盖块内容，返回扩容信号供上层重试。
    return create_ret(
      interruptible::ready_future_marker{},
      create_result_t::OVERFLOW);
  } else {
    // 只有旧块的待修改副本需要记录插入，新块随完整内容写出。
    if (auto buffer = maybe_get_delta_buffer(); buffer) {
      // 容量检查通过后才记录，避免回放出已撤销的键。
      buffer->insert(coll, value);
    }
    // 让节点字节与可供后续查询的映射一致。
    copy_to_node();
    // 成功只表示本事务的节点已更新，日志提交由外层发起。
    return create_ret(
      interruptible::ready_future_marker{},
      create_result_t::SUCCESS);
  }
}

// 在事务视图内整体替换集合信息，调用方须传入要保留的字段。
FlatCollectionNode::update_ret
FlatCollectionNode::update(coll_context_t cc, coll_t coll, coll_value_t value)
{
  logger().debug("trans.{} FlatCollectionNode:{} {} {}",
    cc.t.get_trans_id(), __func__, coll, value.bits);
  // 只读节点须先切换到本事务的写副本。
  if (!is_mutable()) {
    // 通过缓存的写时复制路径取得可修改的集合块。
    auto mut = cc.tm.get_mutable_extent(cc.t, this)->cast<FlatCollectionNode>();
    // 由可写节点记录操作，避免在原节点上重复写入。
    return mut->update(cc, coll, value);
  }
  // 按节点状态决定是否为日志保留更新记录。
  if (auto buffer = maybe_get_delta_buffer(); buffer) {
    // 记录完整新值，使回放无需查询 onode 树。
    buffer->update(coll, value);
  }
  // 正常调用更新已有键，底层下标赋值本身不拒绝缺失键。
  decoded.update(coll, value);
  // 同步编码后的块内容，容量约束由复制函数断言。
  copy_to_node();
  // 此处无需等待设备写入。
  return seastar::now();
}

// 供 onode 树切换根地址时同步回填已取得写权限的集合节点。
void FlatCollectionNode::update_value(coll_context_t cc, coll_t coll, coll_value_t value)
{
  logger().debug("trans.{} FlatCollectionNode:{} {} {}",
    cc.t.get_trans_id(), __func__, coll, value.bits);
  // 调用方已选择事务可见版本并取得写副本，此处不再切换节点。
  ceph_assert(is_mutable());
  // 与异步更新入口遵守相同的增量记录条件。
  if (auto buffer = maybe_get_delta_buffer(); buffer) {
    // 连同调用方保留的分裂位数一起记录新根地址。
    buffer->update(coll, value);
  }
  // 后续通过该节点查询时应读到新根。
  decoded.update(coll, value);
  // 返回给树管理器前同步更新块内编码。
  copy_to_node();
}

// 从事务的集合表删除指定键，树本身的生命周期由上层管理。
FlatCollectionNode::remove_ret
FlatCollectionNode::remove(coll_context_t cc, coll_t coll)
{
  logger().debug("trans.{} FlatCollectionNode:{} {}",
    cc.t.get_trans_id(),__func__, coll);
  // 仍在共享版本上时先隔离删除操作。
  if (!is_mutable()) {
    // 取得本事务的写副本，保留原版本的集合项。
    auto mut = cc.tm.get_mutable_extent(cc.t, this)->cast<FlatCollectionNode>();
    // 将删除及其完成通知交给可写节点。
    return mut->remove(cc, coll);
  }
  // 旧块的待修改副本需要记录删除，即使当前表中已无此键。
  if (auto buffer = maybe_get_delta_buffer(); buffer) {
    // 回放只需知道被删除的集合标识。
    buffer->remove(coll);
  }
  // TODO: once retire_root() (see FLTreeOnodeManager::remove_tree()) is
  // implemented, assert decoded.get(coll).onode_root == L_ADDR_NULL here.
  // The onode tree root must be retired before its coll_info_t entry is
  // dropped. remove_tree() currently only erases in-memory tracking, so the
  // root extent leaks instead.
  // 擦除条目会丢掉其中的树根地址，当前路径没有据此退役树根块。
  decoded.remove(coll);
  // 重新编码缩短后的表并清零剩余空间。
  copy_to_node();
  // 集合表修改到此完成，上层随后清理内存中的树跟踪。
  return seastar::now();
}

}
