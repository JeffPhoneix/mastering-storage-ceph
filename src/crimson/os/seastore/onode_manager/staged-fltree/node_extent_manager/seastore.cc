// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "seastore.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_accessor.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/stages/node_stage_layout.h"

namespace {
LOG_PREFIX(OTree::Seastore);
}

SET_SUBSYS(seastore_onode);

namespace crimson::os::seastore::onode {

// 按节点头的两种类型选择重放器，使日志中的位置按原节点布局解释。
static DeltaRecorderURef create_replay_recorder(
    node_type_t node_type, field_type_t field_type)
{
  // 叶节点的末级保存值，插入时需按叶节点规则解码。
  if (node_type == node_type_t::LEAF) {
    // N0 从分片、池和哈希组成的键开始定位。
    if (field_type == field_type_t::N0) {
      return DeltaRecorderT<node_fields_0_t, node_type_t::LEAF>::create_for_replay();
    } else if (field_type == field_type_t::N1) {
      // N1 的首级槽只存哈希，不能沿用 N0 的槽宽。
      return DeltaRecorderT<node_fields_1_t, node_type_t::LEAF>::create_for_replay();
    } else if (field_type == field_type_t::N2) {
      // N2 从变长的命名空间和对象名开始解析。
      return DeltaRecorderT<node_fields_2_t, node_type_t::LEAF>::create_for_replay();
    } else if (field_type == field_type_t::N3) {
      // N3 叶槽用快照和代际键及偏移定位对应的值。
      return DeltaRecorderT<leaf_fields_3_t, node_type_t::LEAF>::create_for_replay();
    } else {
      // 未知叶布局无法确定值的位置，禁止猜测布局继续写入。
      ceph_abort_msg("impossible path");
    }
  } else if (node_type == node_type_t::INTERNAL) {
    // 内部节点的末级保存子节点地址，N0 从完整的首级键开始。
    if (field_type == field_type_t::N0) {
      return DeltaRecorderT<node_fields_0_t, node_type_t::INTERNAL>::create_for_replay();
    } else if (field_type == field_type_t::N1) {
      // N1 从哈希槽进入下一级，末级仍按子节点地址处理。
      return DeltaRecorderT<node_fields_1_t, node_type_t::INTERNAL>::create_for_replay();
    } else if (field_type == field_type_t::N2) {
      // N2 通过命名空间和对象名定位下层的子节点索引。
      return DeltaRecorderT<node_fields_2_t, node_type_t::INTERNAL>::create_for_replay();
    } else if (field_type == field_type_t::N3) {
      // N3 内部节点分开存放键与逻辑地址，不能使用叶槽的值偏移。
      return DeltaRecorderT<internal_fields_3_t, node_type_t::INTERNAL>::create_for_replay();
    } else {
      // 未知内部布局无法安全定位子节点地址。
      ceph_abort_msg("impossible path");
    }
  } else {
    // 只有叶节点和内部节点定义了重放规则。
    ceph_abort_msg("impossible path");
  }
}

// 访问器首次修改稳定节点时，把新建的增量编码器绑定到事务可写版本。
NodeExtentRef SeastoreNodeExtent::mutate(
    context_t c, DeltaRecorderURef&& _recorder)
{
  DEBUGT("mutate {} ...", c.t, *this);
  // 此转换依赖上下文与节点来自同一后端，管理器须继承事务管理器句柄。
  auto p_handle = static_cast<TransactionManagerHandle*>(&c.nm);
  // 由缓存为当前事务取得可写版本，稳定节点的原版本仍可供读者使用。
  auto extent = p_handle->tm.get_mutable_extent(c.t, this);
  // 恢复具体节点类型，记录器由这个可写版本持有。
  auto ret = extent->cast<SeastoreNodeExtent>();
  // A replayed extent may already have an empty recorder, we discard it for
  // simplicity.
  // 覆盖前确认没有待提交的操作，否则会丢失先前编码的修改。
  assert(!ret->recorder || ret->recorder->is_empty());
  // 移交所有权后，访问器仍借用同一个编码器记录后续操作。
  ret->recorder = std::move(_recorder);
  // 访问器用返回的节点重新绑定布局视图和写缓冲区。
  return ret;
}

// 缓存恢复节点时，按编码顺序将一批日志操作重放到当前节点内容上。
void SeastoreNodeExtent::apply_delta(const ceph::bufferlist& bl)
{
  DEBUG("replay {} ...", *this);
  // 首次重放从已有节点头识别布局，后续批次可沿用记录器。
  if (!recorder) {
    // 从节点缓冲区读取头部，日志流从操作码开始。
    auto header = get_header();
    // 字段标记超出已定义范围时返回空值。
    auto field_type = header.get_field_type();
    // 布局未知时无法解释增量中的位置，直接终止恢复。
    if (!field_type.has_value()) {
      ERROR("replay got invalid node -- {}", *this);
      ceph_abort_msg("fatal error");
    }
    // 同一字段类型在叶节点和内部节点中的末级内容不同。
    auto node_type = header.get_node_type();
    // 重放只需解码，不需要正常写入时的值编码器。
    recorder = create_replay_recorder(node_type, *field_type);
  } else {
    // 复用要求节点种类与字段布局均未变化，调试构建逐项核对。
#ifndef NDEBUG
    auto header = get_header();
    assert(recorder->node_type() == header.get_node_type());
    assert(recorder->field_type() == *header.get_field_type());
#endif
  }
  // 恢复直接取得整块节点的可写视图，避免再次生成事务增量。
  auto mut = do_get_mutable();
  // 整批操作共用读游标，由各操作的解码逻辑消耗对应字节。
  auto p = bl.cbegin();
  // 空批次跳过循环，后续操作总是在前一操作修改后的布局上执行。
  while (p != bl.end()) {
    // 每轮解码并应用一条操作，未知操作码或缓冲区解码错误会终止重放。
    recorder->apply_delta(p, mut, *this);
  }
  DEBUG("relay done!");
}

}
