// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "node_impl.h"
#include "node_layout.h"

namespace crimson::os::seastore::onode {

#ifdef UNIT_TESTS_BUILT
last_split_info_t last_split = {};
#endif

// XXX: branchless allocation
// 按首段字段选择内部节点模板，并把树层号和层尾身份交给新块初始化。
eagain_ifuture<InternalNodeImpl::fresh_impl_t>
InternalNodeImpl::allocate(
    context_t c, laddr_hint_t hint, field_type_t type, bool is_level_tail, level_t level)
{
  // 完整前缀从分片、池和哈希开始。
  if (type == field_type_t::N0) {
    return InternalNode0::allocate(c, hint, is_level_tail, level);
  } else if (type == field_type_t::N1) {
    // 省去分片和池后从哈希开始。
    return InternalNode1::allocate(c, hint, is_level_tail, level);
  } else if (type == field_type_t::N2) {
    // 从变长命名空间和对象名开始组织子树索引。
    return InternalNode2::allocate(c, hint, is_level_tail, level);
  } else if (type == field_type_t::N3) {
    // 仅余快照和代次时使用内部节点专有的地址布局。
    return InternalNode3::allocate(c, hint, is_level_tail, level);
  } else {
    // 未知布局不能推断头部和槽格式。
    ceph_abort_msg("impossible path");
  }
}

// 叶节点分配统一使用零层，布局由调用方指定。
eagain_ifuture<LeafNodeImpl::fresh_impl_t>
LeafNodeImpl::allocate(
    context_t c, laddr_hint_t hint, field_type_t type, bool is_level_tail)
{
  // 完整对象键从最外层固定字段开始。
  if (type == field_type_t::N0) {
    return LeafNode0::allocate(c, hint, is_level_tail, 0);
  } else if (type == field_type_t::N1) {
    // 共享分片和池的叶块从哈希段开始。
    return LeafNode1::allocate(c, hint, is_level_tail, 0);
  } else if (type == field_type_t::N2) {
    // 共享哈希前缀时首段保存对象名和命名空间。
    return LeafNode2::allocate(c, hint, is_level_tail, 0);
  } else if (type == field_type_t::N3) {
    // 最短键布局使用能容纳叶值的专用字段。
    return LeafNode3::allocate(c, hint, is_level_tail, 0);
  } else {
    // 不能为未知字段类型创建叶块。
    ceph_abort_msg("impossible path");
  }
}

// 已读出的内部区间直接按头部布局包装，保留原有内容和层号。
InternalNodeImplURef InternalNodeImpl::load(
    NodeExtentRef extent, field_type_t type)
{
  // 完整前缀按内部节点的第零种布局解读。
  if (type == field_type_t::N0) {
    return InternalNode0::load(extent);
  } else if (type == field_type_t::N1) {
    // 哈希首段使用对应的固定长度槽。
    return InternalNode1::load(extent);
  } else if (type == field_type_t::N2) {
    // 名称首段需要变长字段的偏移布局。
    return InternalNode2::load(extent);
  } else if (type == field_type_t::N3) {
    // 最内段直接关联子地址，不能套用同编号的叶布局。
    return InternalNode3::load(extent);
  } else {
    // 不认识的布局无法安全定位子节点。
    ceph_abort_msg("impossible path");
  }
}

// 对已读叶块选择值头布局，不再次执行新块初始化。
LeafNodeImplURef LeafNodeImpl::load(
    NodeExtentRef extent, field_type_t type)
{
  // 以完整外层字段定位叶值。
  if (type == field_type_t::N0) {
    return LeafNode0::load(extent);
  } else if (type == field_type_t::N1) {
    // 从哈希段继续解析剩余键段。
    return LeafNode1::load(extent);
  } else if (type == field_type_t::N2) {
    // 从变长名称段继续查找快照和代次。
    return LeafNode2::load(extent);
  } else if (type == field_type_t::N3) {
    // 最内段按叶值布局定位载荷，区别于内部节点地址槽。
    return LeafNode3::load(extent);
  } else {
    // 未知叶布局不能退回其他格式尝试解析。
    ceph_abort_msg("impossible path");
  }
}

}
