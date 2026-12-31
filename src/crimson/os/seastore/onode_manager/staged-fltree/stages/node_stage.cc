// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "node_stage.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_mutable.h"
#include "node_stage_layout.h"

namespace crimson::os::seastore::onode {

#define NODE_T node_extent_t<FieldType, NODE_TYPE>
#define NODE_INST(FT, NT) node_extent_t<FT, NT>

// 找出增删时需要一起搬移的右侧数据最低地址。
template <typename FieldType, node_type_t NODE_TYPE>
const char* NODE_T::p_left_bound() const
{
  // 内部 N3 只有分开的定长数组，无逆向增长区。
  if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
    // N3 internal node doesn't have the right part
    return nullptr;
  } else {
    // 用尾后下标求出最后一项的起点，空表则得到节点末端。
    auto ret = p_start() +
               fields().get_item_end_offset(keys(), node_size);
    // 叶节点无需把额外的子地址纳入搬移范围。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      // 层尾内部节点的无键地址紧挨右部低端，必须一起移动。
      if (is_level_tail()) {
        ret -= sizeof(laddr_t);
      }
    }
    return ret;
  }
}

// 统计指定项在进入下一级之前已经占用的字节数。
template <typename FieldType, node_type_t NODE_TYPE>
node_offset_t NODE_T::size_to_nxt_at(index_t index) const
{
  // 尾后位置没有可供计量的键。
  assert(index < keys());
  // N0 和 N1 的本层键和偏移都在左槽内。
  if constexpr (FIELD_TYPE == field_type_t::N0 ||
                FIELD_TYPE == field_type_t::N1) {
    return FieldType::estimate_insert_one();
  // N2 还要从右端解析字符串，才能算出本层变长部分。
  } else if constexpr (FIELD_TYPE == field_type_t::N2) {
    auto p_end = p_start() +
                 p_fields->get_item_end_offset(index, node_size);
    // 左表偏移与右侧字符串只计一次，下级内容另算。
    return FieldType::estimate_insert_one() + ns_oid_view_t(p_end).size();
  } else {
    // N3 已到终层，没有通往下一层的前缀。
    ceph_abort_msg("N3 node is not nested");
  }
}

// 按槽界限切出下级可读范围，并保留整节点大小。
template <typename FieldType, node_type_t NODE_TYPE>
container_range_t NODE_T::get_nxt_container(index_t index) const
{
  // 内部 N3 从地址数组直接取值，不支持右部切片。
  if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
    ceph_abort_msg("N3 internal node doesn't have the right part");
  } else {
    // 当前偏移给出低端，前一项起点或节点末端给出高端。
    auto item_start_offset = p_fields->get_item_start_offset(
        index, node_size);
    auto item_end_offset = p_fields->get_item_end_offset(
        index, node_size);
    // 空区间无法承载下级容器或叶值。
    assert(item_start_offset < item_end_offset);
    // 将两个相对字节偏移还原为节点内指针。
    auto item_p_start = p_start() + item_start_offset;
    auto item_p_end = p_start() + item_end_offset;
    // N2 已在本层消费字符串，传给下级前要剥去这段后缀。
    if constexpr (FIELD_TYPE == field_type_t::N2) {
      // range for sub_items_t<NODE_TYPE>
      item_p_end = ns_oid_view_t(item_p_end).p_start();
      // 剥去字符串后仍须容纳版本阶段。
      assert(item_p_start < item_p_end);
    } else {
      // range for item_iterator_t<NODE_TYPE>
    }
    // N0 和 N1 传出整个字符串组，N3 叶节点则借此取得值区间。
    return {{item_p_start, item_p_end}, node_size};
  }
}

// 在可写节点上建立空的顶层索引。
template <typename FieldType, node_type_t NODE_TYPE>
void NODE_T::bootstrap_extent(
    NodeExtentMutable& mut,
    field_type_t field_type, node_type_t node_type,
    bool is_level_tail, level_t level)
{
  // 先写入公共布局信息及层尾身份。
  node_header_t::bootstrap_extent(
      mut, field_type, node_type, is_level_tail, level);
  // 紧接公共头按布局指定宽度清零键数。
  mut.copy_in_relative(
      sizeof(node_header_t), typename FieldType::num_keys_t(0u));
}

// 修改节点的层尾标志，供分裂等操作调整尾地址归属。
template <typename FieldType, node_type_t NODE_TYPE>
void NODE_T::update_is_level_tail(
    NodeExtentMutable& mut, const node_extent_t& extent, bool value)
{
  // 长度和基址必须同时匹配，避免通过旧视图修改另一份节点。
  assert(mut.get_length() == extent.node_size);
  assert(mut.get_read() == extent.p_start());
  // 只切换头部标志，后续裁剪独立执行。
  node_header_t::update_is_level_tail(mut, extent.p_fields->header, value);
}

// 为新顶层前缀同时安排左槽和右部下级空间。
template <typename FieldType, node_type_t NODE_TYPE>
template <IsFullKey Key>
memory_range_t NODE_T::insert_prefix_at(
    NodeExtentMutable& mut, const node_extent_t& node, const Key& key,
    index_t index, node_offset_t size, const char* p_left_bound)
{
  // 现有偏移和实际写入必须基于同一个完整节点。
  assert(mut.get_length() == node.node_size);
  assert(mut.get_read() == node.p_start());
  // 这里实现的是 N0 和 N1 的定长前缀插入。
  if constexpr (FIELD_TYPE == field_type_t::N0 ||
                FIELD_TYPE == field_type_t::N1) {
    // 允许在当前末项之后新增，但搬移范围必须从本节点右部左界开始。
    assert(index <= node.keys());
    assert(p_left_bound == node.p_left_bound());
    // 总预算扣掉固定槽后必须仍能放下下级。
    assert(size > FieldType::estimate_insert_one());
    auto size_right = size - FieldType::estimate_insert_one();
    // 预先保存插入右界，插槽后旧表位置会变化。
    const char* p_insert = node.p_start() +
                           node.fields().get_item_end_offset(index, mut.get_length());
    // 右部只按下级所需字节数向低地址扩展。
    const char* p_insert_front = p_insert - size_right;
    // 先插左槽并调整旧偏移，此时右部内容尚未移动。
    FieldType::insert_at(mut, key, node.fields(), index, size_right);
    // 将低地址侧的已有内容整体左移，留出新项的连续范围。
    mut.shift_absolute(p_left_bound,
                       p_insert - p_left_bound,
                       -(int)size_right);
    // 下级在这段空洞中构造完整容器。
    return {p_insert_front, p_insert};
  } else if constexpr (FIELD_TYPE == field_type_t::N2) {
    // N2 不能沿用固定键插入，当前分支直接终止。
    ceph_abort_msg("not implemented");
  } else {
    // N3 不应请求插入通往下级的前缀。
    ceph_abort_msg("impossible");
  }
}
#define IPA_TEMPLATE(FT, NT, Key)                                         \
  template memory_range_t NODE_INST(FT, NT)::insert_prefix_at<Key>(       \
      NodeExtentMutable&, const node_extent_t&, const Key&, \
      index_t, node_offset_t, const char*)
IPA_TEMPLATE(node_fields_0_t, node_type_t::INTERNAL, key_view_t);
IPA_TEMPLATE(node_fields_1_t, node_type_t::INTERNAL, key_view_t);
IPA_TEMPLATE(node_fields_2_t, node_type_t::INTERNAL, key_view_t);
IPA_TEMPLATE(node_fields_0_t, node_type_t::LEAF, key_view_t);
IPA_TEMPLATE(node_fields_1_t, node_type_t::LEAF, key_view_t);
IPA_TEMPLATE(node_fields_2_t, node_type_t::LEAF, key_view_t);
IPA_TEMPLATE(node_fields_0_t, node_type_t::INTERNAL, key_hobj_t);
IPA_TEMPLATE(node_fields_1_t, node_type_t::INTERNAL, key_hobj_t);
IPA_TEMPLATE(node_fields_2_t, node_type_t::INTERNAL, key_hobj_t);
IPA_TEMPLATE(node_fields_0_t, node_type_t::LEAF, key_hobj_t);
IPA_TEMPLATE(node_fields_1_t, node_type_t::LEAF, key_hobj_t);
IPA_TEMPLATE(node_fields_2_t, node_type_t::LEAF, key_hobj_t);

// 下级原地增删后，把字节差传给当前布局修正索引。
template <typename FieldType, node_type_t NODE_TYPE>
void NODE_T::update_size_at(
    NodeExtentMutable& mut, const node_extent_t& node, index_t index, int change)
{
  // 校验视图指向本次修改的节点且目标槽真实存在。
  assert(mut.get_length() == node.node_size);
  assert(mut.get_read() == node.p_start());
  assert(index < node.keys());
  // 这里不再搬数据，避免重复应用下级已经执行的位移。
  FieldType::update_size_at(mut, node.fields(), index, change);
}

// 保留指定下标之前的全部键，删除从该下标开始的后缀。
template <typename FieldType, node_type_t NODE_TYPE>
node_offset_t NODE_T::trim_until(
    NodeExtentMutable& mut, const node_extent_t& node, index_t index)
{
  // 只允许对已经解除层尾身份的同一可写节点裁剪。
  assert(mut.get_length() == node.node_size);
  assert(mut.get_read() == node.p_start());
  assert(!node.is_level_tail());
  auto keys = node.keys();
  assert(index <= keys);
  // 边界在尾后意味着全部保留，无需改写键数。
  if (index == keys) {
    return 0;
  }
  // 内部 N3 只有上述空操作可直接返回。
  if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
    ceph_abort_msg("not implemented");
  } else {
    // 缩短有效槽表即可使后缀不可达，无需清零旧内容。
    mut.copy_in_absolute(
        (void*)&node.p_fields->num_keys, num_keys_t(index));
  }
  // no need to calculate trim size for node
  // 顶层没有父容器要调偏移，返回零与裁掉的实际字节数无关。
  return 0;
}

// 保留分裂点所在的键，按下级裁剪结果缩短其内容。
template <typename FieldType, node_type_t NODE_TYPE>
node_offset_t NODE_T::trim_at(
    NodeExtentMutable& mut, const node_extent_t& node,
    index_t index, node_offset_t trimmed)
{
  // 确认读写视图一致，且分裂前已清除原节点的层尾位。
  assert(mut.get_length() == node.node_size);
  assert(mut.get_read() == node.p_start());
  assert(!node.is_level_tail());
  // 部分保留必须指向真实项，不能选择尾后位置。
  assert(index < node.keys());
  // 内部 N3 没有可回写的右部起点。
  if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
    ceph_abort_msg("not implemented");
  } else {
    extent_len_t node_size = mut.get_length();
    // 先读出保留项原来的最低地址偏移。
    node_offset_t offset = node.p_fields->get_item_start_offset(
        index, node_size);
    // 下级从低地址一侧裁掉数据，剩余起点相应升高。
    size_t new_offset = offset + trimmed;
    // 新起点不能碰到本项右端，否则应移除整个键。
    assert(new_offset < node.p_fields->get_item_end_offset(index, node_size));
    // 将缩短后的边界写回当前槽。
    mut.copy_in_absolute(const_cast<void*>(node.p_fields->p_offset(index)),
                         node_offset_t(new_offset));
    // 当前项仍有效，因此键数为其下标加一。
    mut.copy_in_absolute(
        (void*)&node.p_fields->num_keys, num_keys_t(index + 1));
  }
  // no need to calculate trim size for node
  // 裁剪到顶层即结束，无须再传播长度差。
  return 0;
}

// 从顶层删除整组前缀及其所有下级内容。
template <typename FieldType, node_type_t NODE_TYPE>
node_offset_t NODE_T::erase_at(
    NodeExtentMutable& mut, const node_extent_t& node,
    index_t index, const char* p_left_bound)
{
  // 视图和写入区必须指向同一节点。
  assert(mut.get_length() == node.node_size);
  assert(mut.get_read() == node.p_start());
  // 只有 N0 和 N1 在这里提供完整的双向收拢操作。
  if constexpr (FIELD_TYPE == field_type_t::N0 ||
                FIELD_TYPE == field_type_t::N1) {
    // 检查待删项存在且调用方传入的左界仍然有效。
    assert(node.keys() > 0);
    assert(index < node.keys());
    assert(p_left_bound == node.p_left_bound());
    // 布局层同步移动槽和右部数据，返回右部减少量。
    return FieldType::erase_at(mut, node.fields(), index, p_left_bound);
  } else {
    // 其余布局的顶层删除尚未实现，调用将终止。
    ceph_abort_msg("not implemented");
  }
}

#define NODE_TEMPLATE(FT, NT) template class NODE_INST(FT, NT)
NODE_TEMPLATE(node_fields_0_t, node_type_t::INTERNAL);
NODE_TEMPLATE(node_fields_1_t, node_type_t::INTERNAL);
NODE_TEMPLATE(node_fields_2_t, node_type_t::INTERNAL);
NODE_TEMPLATE(internal_fields_3_t, node_type_t::INTERNAL);
NODE_TEMPLATE(node_fields_0_t, node_type_t::LEAF);
NODE_TEMPLATE(node_fields_1_t, node_type_t::LEAF);
NODE_TEMPLATE(node_fields_2_t, node_type_t::LEAF);
NODE_TEMPLATE(leaf_fields_3_t, node_type_t::LEAF);

#define APPEND_T node_extent_t<FieldType, NODE_TYPE>::Appender<KT>

// 从已有非空节点恢复两端的写游标。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
APPEND_T::Appender(NodeExtentMutable* p_mut, const node_extent_t& node, bool open)
    : p_mut{p_mut}, p_start{p_mut->get_write()}
{
  // 已有键和偏移必须来自当前目标缓冲区。
  assert(p_start == node.p_start());
  assert(node.keys());
  assert(node.node_size == p_mut->get_length());
  extent_len_t node_size = node.node_size;
  // 重开末键时要模拟已经写完键但还未填偏移的状态。
  if (open) {
    // seek as open_nxt()
    // 定长前缀可由末槽位置直接找到待填字段。
    if constexpr (FIELD_TYPE == field_type_t::N0 ||
                  FIELD_TYPE == field_type_t::N1) {
      p_append_left = p_start + node.fields().get_key_start_offset(
          node.keys() - 1, node_size);
      // 越过已有键，保留原位置供关闭时重写偏移。
      p_append_left += sizeof(typename FieldType::key_t);
      // 从末项原右界交给下级恢复自己的写入位置。
      p_append_right = p_start +
                       node.fields().get_item_end_offset(node.keys() - 1,
                                                         node_size);
    } else if constexpr (FIELD_TYPE == field_type_t::N2) {
      // N2 的变长前缀暂不支持重开。
      ceph_abort_msg("not implemented");
    } else {
      // 终层没有下级可以重开。
      ceph_abort_msg("impossible path");
    }
    // 暂不把打开的末项计入已封闭键数。
    num_keys = node.keys() - 1;
  } else {
    // 另起新项时，内部 N3 的分离数组尚不支持此游标模式。
    if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
      std::ignore = node_size;
      ceph_abort_msg("not implemented");
    } else {
      // 左游标定位到现有表末端，右游标定位到已有内容低端。
      p_append_left = p_start + node.fields().get_key_start_offset(
          node.keys(), node_size);
      p_append_right = p_start +
                       node.fields().get_item_end_offset(node.keys(),
                                                         node_size);
    }
    // 已有项全部封闭，新键将在它们之后计数。
    num_keys = node.keys();
  }
}

// 从同一源节点复制连续项，并按目标位置重算右部偏移。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
void APPEND_T::append(const node_extent_t& src, index_t from, index_t items)
{
  // 只有空范围可以从尾后起步。
  assert(from <= src.keys());
  // 首次调用即记住源节点，收尾时还要从它读取尾地址。
  if (p_src == nullptr) {
    p_src = &src;
  } else {
    // 后续批次必须引用同一来源，避免混用层尾信息。
    assert(p_src == &src);
  }
  // 两个节点的布局容量按相同字节长度解释。
  assert(p_src->node_size == p_mut->get_length());
  extent_len_t node_size = src.node_size;
  // 即使本批没有键，也已为收尾保留源节点。
  if (items == 0) {
    return;
  }
  // 非空范围不得越过源表的有效末端。
  assert(from < src.keys());
  assert(from + items <= src.keys());
  // 在复制之前就累计本批完整键数。
  num_keys += items;
  // 内部 N3 的键和地址不能套用下述双向复制。
  if constexpr (std::is_same_v<FieldType, internal_fields_3_t>) {
    std::ignore = node_size;
    ceph_abort_msg("not implemented");
  } else {
    // append left part forwards
    // 用起止下标定位左侧待复制的半开槽区间。
    node_offset_t offset_left_start = src.fields().get_key_start_offset(
        from, node_size);
    node_offset_t offset_left_end = src.fields().get_key_start_offset(
        from + items, node_size);
    node_offset_t left_size = offset_left_end - offset_left_start;
    // 非空批次此前已累加键数，不能把此条件理解成首次追加。
    if (num_keys == 0) {
      // no need to adjust offset
      assert(from == 0);
      assert(p_start + offset_left_start == p_append_left);
      p_mut->copy_in_absolute(p_append_left,
          src.p_start() + offset_left_start, left_size);
    } else {
      // 按目标槽步幅逐个写入重定位后的偏移。
      node_offset_t step_size = FieldType::estimate_insert_one();
      // 以源批次首项的右端作为偏移换算基准。
      extent_len_t offset_base = src.fields().get_item_end_offset(
          from, node_size);
      // 目标右端与源右端的相对位置差适用于整批数据。
      int offset_change = p_append_right - p_start - offset_base;
      auto p_offset_dst = p_append_left;
      // N2 左侧没有固定键，其他布局先整段复制再覆盖偏移。
      if constexpr (FIELD_TYPE != field_type_t::N2) {
        // copy keys
        p_mut->copy_in_absolute(p_append_left,
            src.p_start() + offset_left_start, left_size);
        // point to offset for update
        // 跳过首键，后续每次按整个槽宽推进。
        p_offset_dst += sizeof(typename FieldType::key_t);
      }
      // 依源下标逐个换算右部起点，批内相对距离不变。
      for (auto i = from; i < from + items; ++i) {
        int new_offset = src.fields().get_item_start_offset(i, node_size) +
                         offset_change;
        // 新起点必须仍在目标节点内才能写为紧凑偏移。
        assert(new_offset > 0);
        assert(new_offset < (int)node_size);
        // 只替换定位字段，不改变已经复制的键。
        p_mut->copy_in_absolute(p_offset_dst, node_offset_t(new_offset));
        p_offset_dst += step_size;
      }
      // 验证逐槽步进后停在下一槽相同的字段位置。
      assert(p_append_left + left_size + sizeof(typename FieldType::key_t) ==
             p_offset_dst);
    }
    // 将左游标推进本批表项的总宽度。
    p_append_left += left_size;

    // append right part backwards
    // 右部逆序排列，尾后下标给出这批数据的最低地址。
    auto offset_right_start = src.fields().get_item_end_offset(
        from + items, node_size);
    // 首项右界是整段数据的排他上界。
    auto offset_right_end = src.fields().get_item_end_offset(
        from, node_size);
    int right_size = offset_right_end - offset_right_start;
    // 非空批次应占用小于整个节点的正字节数。
    assert(right_size > 0);
    assert(right_size < (int)node_size);
    // 将右游标退到新起点，再一次性复制整批下级内容。
    p_append_right -= right_size;
    p_mut->copy_in_absolute(p_append_right,
        src.p_start() + offset_right_start, node_offset_t(right_size));
  }
}

// 直接追加键值只适用于终层接口，当前顶层实现没有可执行分支。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
void APPEND_T::append(
    const full_key_t<KT>& key, const value_input_t& value, const value_t*& p_value)
{
  // N3 的直接追加尚未实现，其他层应先打开下级。
  if constexpr (FIELD_TYPE == field_type_t::N3) {
    ceph_abort_msg("not implemented");
  } else {
    ceph_abort_msg("should not happen");
  }
}

// 复制已有键片段，返回下级开始写入的右边界。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
std::tuple<NodeExtentMutable*, char*>
APPEND_T::open_nxt(const key_get_type& partial_key)
{
  // 定长键写入左侧，右侧全部留给下级。
  if constexpr (FIELD_TYPE == field_type_t::N0 ||
                FIELD_TYPE == field_type_t::N1) {
    FieldType::append_key(*p_mut, partial_key, p_append_left);
  // N2 在右侧先写字符串，下级从字符串左端开始。
  } else if constexpr (FIELD_TYPE == field_type_t::N2) {
    FieldType::append_key(*p_mut, partial_key, p_append_right);
  } else {
    // 终层不能打开下一阶段。
    ceph_abort_msg("impossible path");
  }
  // 下级沿用同一可写节点，完成后须交回实际起点。
  return {p_mut, p_append_right};
}

// 从完整对象键开始新项，具体布局负责选取本层字段。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
std::tuple<NodeExtentMutable*, char*>
APPEND_T::open_nxt(const full_key_t<KT>& key)
{
  // N0 和 N1 在左槽写前缀，偏移等待下级封闭后补齐。
  if constexpr (FIELD_TYPE == field_type_t::N0 ||
                FIELD_TYPE == field_type_t::N1) {
    FieldType::append_key(*p_mut, key, p_append_left);
  // N2 从右端逆向写入命名空间和对象名。
  } else if constexpr (FIELD_TYPE == field_type_t::N2) {
    FieldType::append_key(*p_mut, key, p_append_right);
  } else {
    // N3 无法继续下降，误用会终止。
    ceph_abort_msg("impossible path");
  }
  // 返回写键后的右游标，防止下级覆盖变长键。
  return {p_mut, p_append_right};
}

// 结束节点构造，补齐可能存在的无键地址并登记键数。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
char* APPEND_T::wrap()
{
  // 两侧不能重叠，且必须已有可用于判断层尾的源节点。
  assert(p_append_left <= p_append_right);
  assert(p_src);
  // 只有内部节点需要继承最后一个子地址。
  if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
    // 源节点为层尾时，多出的地址未包含在按键复制的范围中。
    if (p_src->is_level_tail()) {
      // 在移动目标游标之前读出源节点尾地址。
      laddr_t tail_value = p_src->get_end_p_laddr()->value;
      // 向低地址再预留一个逻辑地址，并检查左槽仍未越界。
      p_append_right -= sizeof(laddr_t);
      assert(p_append_left <= p_append_right);
      // 将额外地址紧贴已写右部的低端保存。
      p_mut->copy_in_absolute(p_append_right, tail_value);
    }
  }
  // 最后写入已封闭的键数，无键尾地址不参与计数。
  p_mut->copy_in_absolute(p_start + offsetof(FieldType, num_keys), num_keys);
  // 返回左表的排他末端。
  return p_append_left;
}

#define APPEND_TEMPLATE(FT, NT, KT) template class node_extent_t<FT, NT>::Appender<KT>
APPEND_TEMPLATE(node_fields_0_t, node_type_t::INTERNAL, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_1_t, node_type_t::INTERNAL, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_2_t, node_type_t::INTERNAL, KeyT::VIEW);
APPEND_TEMPLATE(internal_fields_3_t, node_type_t::INTERNAL, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_0_t, node_type_t::LEAF, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_1_t, node_type_t::LEAF, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_2_t, node_type_t::LEAF, KeyT::VIEW);
APPEND_TEMPLATE(leaf_fields_3_t, node_type_t::LEAF, KeyT::VIEW);
APPEND_TEMPLATE(node_fields_0_t, node_type_t::INTERNAL, KeyT::HOBJ);
APPEND_TEMPLATE(node_fields_1_t, node_type_t::INTERNAL, KeyT::HOBJ);
APPEND_TEMPLATE(node_fields_2_t, node_type_t::INTERNAL, KeyT::HOBJ);
APPEND_TEMPLATE(internal_fields_3_t, node_type_t::INTERNAL, KeyT::HOBJ);
APPEND_TEMPLATE(node_fields_0_t, node_type_t::LEAF, KeyT::HOBJ);
APPEND_TEMPLATE(node_fields_1_t, node_type_t::LEAF, KeyT::HOBJ);
APPEND_TEMPLATE(node_fields_2_t, node_type_t::LEAF, KeyT::HOBJ);
APPEND_TEMPLATE(leaf_fields_3_t, node_type_t::LEAF, KeyT::HOBJ);

}
