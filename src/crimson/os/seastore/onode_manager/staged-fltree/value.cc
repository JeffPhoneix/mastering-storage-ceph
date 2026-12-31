// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "value.h"

#include "node.h"
#include "node_delta_recorder.h"
#include "node_layout.h"

// value implementations
#include "test/crimson/seastore/onode_tree/test_value.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.h"

namespace crimson::os::seastore::onode {

// 给一次值更新写入节点级前缀，具体字段的编码由派生记录器接着写。
ceph::bufferlist&
ValueDeltaRecorder::get_encoded(NodeExtentMutable& payload_mut)
{
  // 重放器先据此区分值内更新与节点插入、删除等结构操作。
  ceph::encode(node_delta_op_t::SUBOP_UPDATE_VALUE, encoded);
  // 可写视图起于载荷，偏移按字节从整个叶节点的起点计算。
  node_offset_t offset = payload_mut.get_node_offset();
  // 回退一个紧凑值头后仍应位于节点起点之后。
  assert(offset > sizeof(value_header_t));
  // 重放要先从值头取类型和长度，不能直接把载荷地址当成值头。
  offset -= sizeof(value_header_t);
  ceph::encode(offset, encoded);
  // 返回同一缓冲区，让字段操作码和字段内容紧跟在偏移之后。
  return encoded;
}

// 借用树的节点管理器和构造器，共享游标以跟踪键值在叶节点内的位置。
Value::Value(NodeExtentManager& nm,
             const ValueBuilder& vb,
             Ref<tree_cursor_t>& p_cursor)
  : nm{nm}, vb{vb}, p_cursor{p_cursor} {}

// 销毁视图时由引用成员释放游标，树中的键值仍由树管理。
Value::~Value() {}

// 仅在视图仍持有游标时查询对应键值是否已被树移除。
bool Value::is_tracked() const
{
  // 尾后游标没有对应的值，不能用来构造这个视图。
  assert(!p_cursor->is_end());
  // 键被删除后游标可继续存在，但已解除与叶节点的关联。
  return p_cursor->is_tracked();
}

// 主动放弃本视图的游标引用，此后连 is_tracked 也不能再调用。
void Value::invalidate()
{
  p_cursor.reset();
}

// 扩容接口预留了异步返回路径，当前 LeafNode::extend_value 会直接中止。
eagain_ifuture<> Value::extend(Transaction& t, value_size_t extend_size)
{
  // 只有仍定位到叶节点条目的游标才能转交变长请求。
  assert(is_tracked());
  // 在转交前保存预期字节数，供调试版成功回调重新读取值头核对。
  [[maybe_unused]] auto target_size = get_payload_size() + extend_size;
  // 传给游标的是增量，调试回调捕获的视图须存活至回调结束。
  return p_cursor->extend_value(get_context(t), extend_size)
#ifndef NDEBUG
  .si_then([this, target_size] {
    assert(target_size == get_payload_size());
  })
#endif
  ;
}

// 缩短叶内载荷的接口尚未实现，LeafNode::trim_value 会中止，无法释放物理区间。
eagain_ifuture<> Value::trim(Transaction& t, value_size_t trim_size)
{
  // 缩短操作依赖当前游标仍能取到原值头。
  assert(is_tracked());
  // 严格大于要求保留至少一个载荷字节，不能借此删除整个值。
  assert(get_payload_size() > trim_size);
  // 调试版只在成功续接时核对剩余长度，计算时排除值头。
  [[maybe_unused]] auto target_size = get_payload_size() - trim_size;
  // 将要减去的字节数随事务上下文交给游标，原样返回异步结果。
  return p_cursor->trim_value(get_context(t), trim_size)
#ifndef NDEBUG
  .si_then([this, target_size] {
    assert(target_size == get_payload_size());
  })
#endif
  ;
}

// 通过游标重新取得当前值头，避免沿用节点搬移前的地址。
const value_header_t* Value::read_value_header() const
{
  // 游标刷新缓存时用树配置的类型标记核对值头。
  auto ret = p_cursor->read_value_header(vb.get_header_magic());
  // 载荷长度须落在该树计算叶节点容量时采用的上限内。
  assert(ret->payload_size <= vb.get_max_value_payload_size());
  return ret;
}

// 让游标缓存管理可写视图，节点复制后由缓存重新定位载荷。
std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
Value::do_prepare_mutate_payload(Transaction& t)
{
   // 仅处于变更待提交状态的节点提供记录器，新建节点可直接写入。
   return p_cursor->prepare_mutate_value_payload(get_context(t));
}

// 对象既无克隆前缀也无兄弟对象编号时，从树键提取分片、池和哈希来生成提示。
laddr_hint_t Value::init_hint(
  extent_len_t block_size,
  bool is_metadata) const
{
  // 元数据沿用新对象地址的生成规则，再置元数据位。
  if (is_metadata) {
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_fresh_object_md_hint(block_size);
  } else {
    // 数据提示由下层随机选择本地对象编号，块大小以字节传入。
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_fresh_object_data_hint(block_size);
  }
}

// 临时对象沿用兄弟对象的本地编号，初始提示不主动随机挑选克隆编号。
laddr_hint_t Value::generate_temp_hint(
  local_object_id_t object_id,
  extent_len_t block_size,
  bool is_metadata) const
{
  // 临时对象的元数据提示保留同一克隆前缀，只切换元数据位。
  if (is_metadata) {
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_temp_object_md_hint(object_id, block_size);
  } else {
    // 数据提示把指定编号与当前键的分片、池和哈希组合起来。
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_temp_object_data_hint(object_id, block_size);
  }
}

// 克隆提示固定本地对象编号，由下层随机选择克隆编号的起点。
laddr_hint_t Value::generate_clone_hint(
  local_object_id_t object_id,
  extent_len_t block_size,
  bool is_metadata) const
{
  // 元数据分支在生成克隆数据提示后设置元数据位。
  if (is_metadata) {
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_clone_object_md_hint(object_id, block_size);
  } else {
    // 返回数据地址候选，实际分配及冲突处理留给后续分配路径。
    return p_cursor->get_key_view(vb.get_header_magic())
        .create_clone_object_data_hint(object_id, block_size);
  }
}

// 节点重放时没有树构造器，改由盘上值头的类型标记选择解码实现。
std::unique_ptr<ValueDeltaRecorder>
build_value_recorder_by_type(ceph::bufferlist& encoded,
                             const value_magic_t& magic)
{
  std::unique_ptr<ValueDeltaRecorder> ret;
  switch (magic) {
  case value_magic_t::ONODE:
    // 节点层已消费更新前缀，余下的字段操作由 Onode 记录器解释。
    ret = std::make_unique<FLTreeOnode::Recorder>(encoded);
    break;
  case value_magic_t::TEST_UNBOUND:
    ret = std::make_unique<UnboundedValue::Recorder>(encoded);
    break;
  case value_magic_t::TEST_BOUNDED:
    ret = std::make_unique<BoundedValue::Recorder>(encoded);
    break;
  case value_magic_t::TEST_EXTENDED:
    ret = std::make_unique<ExtendedValue::Recorder>(encoded);
    break;
  default:
    // 未知类型交回空指针，调用方 get_value_replayer 会中止重放。
    ret = nullptr;
    break;
  }
  // 成功构造时核对派生类型，防止按错误布局解释后续字节。
  assert(!ret || ret->get_header_magic() == magic);
  return ret;
}

// 构造树时先检查布局能否编码，再按配置验证最坏情况下的分裂空间。
void validate_tree_config(const tree_conf_t& conf)
{
  // 命名空间和对象名各自编码长度，配置均须严格低于字符串格式的有效上界。
  ceph_assert(conf.max_ns_size <
              string_key_view_t::VALID_UPPER_BOUND);
  ceph_assert(conf.max_oid_size <
              string_key_view_t::VALID_UPPER_BOUND);
  // 两种节点的字节数均须为正、按 4 KiB 对齐且不超过 64 KiB。
  ceph_assert(is_valid_node_size(conf.internal_node_size));
  ceph_assert(is_valid_node_size(conf.leaf_node_size));

  // 关闭此项只跳过容量估算，前面的编码和块大小限制仍然生效。
  if (conf.do_split_check) {
    // In hope to comply with 3 * (oid + ns) + 2 * value < node
    //
    // see node_layout.h for NODE_BLOCK_SIZE considerations
    //
    // The below calculations also consider the internal indexing overhead in
    // order to be accurate, so the equation has become:
    //   node-header-size + 2 * max-full-insert-size +
    //   max-ns/oid-split-overhead <= node-size

    // 先用空字符串键让各阶段算出固定开销，再单独加上两段字符串的最大字节数。
    auto obj = ghobject_t{shard_id_t{0}, 0, 0, "", "", 0, 0};
    key_hobj_t key(obj);
    auto max_str_size = conf.max_ns_size + conf.max_oid_size;
#define _STAGE_T(NodeType) node_to_stage_t<typename NodeType::node_stage_t>
#define NXT_T(StageType)  staged<typename StageType::next_param_t>

    // 内部节点存子节点逻辑地址，取一个占用相同字节数的占位地址即可。
    laddr_t i_value = L_ADDR_MIN;
    // 从第 2 阶段插入需要完整键及各级索引。
    auto insert_size_2 =
      _STAGE_T(InternalNode0)::insert_size(key, i_value);
    // 从第 0 阶段插入可复用前缀，两种开销之差用于估算分裂时重复的部分。
    auto insert_size_0 =
      NXT_T(NXT_T(_STAGE_T(InternalNode0)))::insert_size(key, i_value);
    // 节点头之外计入两条完整记录，再为分裂多留一份含最长字符串的前缀。
    unsigned internal_size_bound = sizeof(node_header_t) +
                                   (insert_size_2 + max_str_size) * 2 +
                                   (insert_size_2 - insert_size_0 + max_str_size);
    // 恰好装满也满足容量约束。
    ceph_assert(internal_size_bound <= conf.internal_node_size);

    // 叶节点改存值头和载荷，按允许的最大载荷估算单条记录。
    value_config_t l_value;
    l_value.payload_size = conf.max_value_payload_size;
    // 叶节点索引布局不同，需要重新计算完整插入与共享前缀插入的开销。
    insert_size_2 =
      _STAGE_T(LeafNode0)::insert_size(key, l_value);
    insert_size_0 =
      NXT_T(NXT_T(_STAGE_T(LeafNode0)))::insert_size(key, l_value);
    // 额外前缀用差值计算，避免把载荷也算成三份。
    unsigned leaf_size_bound = sizeof(node_header_t) +
                               (insert_size_2 + max_str_size) * 2 +
                               (insert_size_2 - insert_size_0 + max_str_size);
    // 用独立的叶节点容量核验，不能套用内部节点大小。
    ceph_assert(leaf_size_bound <= conf.leaf_node_size);
  }
}

}
