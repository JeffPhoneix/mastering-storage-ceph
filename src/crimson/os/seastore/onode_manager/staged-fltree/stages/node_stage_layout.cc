// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "node_stage_layout.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_mutable.h"

namespace crimson::os::seastore::onode {

// 新节点先在本地拼好紧凑头部，再写入可写范围的起点。
void node_header_t::bootstrap_extent(
    NodeExtentMutable& mut,
    field_type_t field_type, node_type_t node_type,
    bool is_level_tail, level_t level)
{
  node_header_t header;
  // 布局编号决定随后如何解读槽和右部数据。
  header.set_field_type(field_type);
  // 内部节点与叶节点对同一键使用不同的值表示。
  header.set_node_type(node_type);
  // 层尾标志决定内部节点是否还有无对应键的末地址。
  header.set_is_level_tail(is_level_tail);
  // 层号独立保存，叶层为零。
  header.level = level;
  // 相对偏移零只写公共头，键数由外层另行初始化。
  mut.copy_in_relative(0, header);
}

// 原地切换层尾身份，保留同一字节中的类型位。
void node_header_t::update_is_level_tail(
    NodeExtentMutable& mut, const node_header_t& header, bool value)
{
  // 头部引用必须来自当前可写节点，去除只读限定不会创建副本。
  auto& _header = const_cast<node_header_t&>(header);
  // 仅改标志位，调用方另行安排尾地址和裁剪。
  _header.set_is_level_tail(value);
  // 修改后断言整个头部位于可写范围内。
  mut.validate_inplace_update(_header);
}

#define F013_T _node_fields_013_t<SlotType>
#define F013_INST(ST) _node_fields_013_t<ST>

// 子容器大小变化时，批量修正该槽及后续槽的节点内起点。
template <typename SlotType>
void F013_T::update_size_at(
    NodeExtentMutable& mut, const me_t& node, index_t index, int change)
{
  // 允许从尾后开始，此时无需改任何旧槽。
  assert(index <= node.num_keys);
  [[maybe_unused]] extent_len_t node_size = mut.get_length();
#ifndef NDEBUG
  // check underflow
  if (change < 0 && index != node.num_keys) {
    assert(node.get_item_start_offset(index, node_size) <
           node.get_item_end_offset(index, node_size));
  }
#endif
  // 右侧数据按下标逆向排列，较小下标指向的内容保持原位。
  for (const auto* p_slot = &node.slots[index];
       p_slot < &node.slots[node.num_keys];
       ++p_slot) {
    // 每个槽保存相对节点基址的字节偏移。
    node_offset_t offset = p_slot->right_offset;
    // 扩容向低地址移动，缩容则以负增量把偏移调大。
    int new_offset = offset - change;
    // 缩窄回节点偏移类型之前排除越界值。
    assert(new_offset > 0);
    assert(new_offset < (int)node_size);
    // 只回写槽中的偏移，实际数据由执行增删的层搬移。
    mut.copy_in_absolute(
        (void*)&(p_slot->right_offset),
        node_offset_t(new_offset));
  }
#ifndef NDEBUG
  // check overflow
  if (change > 0 && index != node.num_keys) {
    assert(node.num_keys > 0);
    assert(node.get_key_start_offset(node.num_keys, node_size) <=
           node.slots[node.num_keys - 1].right_offset);
  }
#endif
}

// 顺序构造左部槽时先写固定宽度的键。
template <typename SlotType>
void F013_T::append_key(
    NodeExtentMutable& mut, const key_t& key, char*& p_append)
{
  // 以目标游标为绝对地址复制紧凑键。
  mut.copy_in_absolute(p_append, key);
  // 前进到同一个槽的右部偏移字段。
  p_append += sizeof(key_t);
}

// 用右部数据的节点内起点补齐当前槽。
template <typename SlotType>
void F013_T::append_offset(
    NodeExtentMutable& mut, node_offset_t offset_to_right, char*& p_append)
{
  // 存入字节偏移，使读者可从节点基址重建地址。
  mut.copy_in_absolute(p_append, offset_to_right);
  // 写满偏移字段后游标正好到下一槽。
  p_append += sizeof(node_offset_t);
}

// 为新前缀插入左部槽，右部搬移由节点层负责。
template <typename SlotType>
template <IsFullKey Key>
void F013_T::insert_at(
    NodeExtentMutable& mut, const Key& key,
    const me_t& node, index_t index, node_offset_t size_right)
{
  // 尾后插入合法，此时待移的旧槽数为零。
  assert(index <= node.num_keys);
  extent_len_t node_size = mut.get_length();
  // 先按原槽序修正旧偏移，随后连键一起搬走。
  update_size_at(mut, node, index, size_right);
  // 插入点取目标下标的槽首地址。
  auto p_insert = const_cast<char*>(fields_start(node)) +
                  node.get_key_start_offset(index, node_size);
  // 旧槽表右端以修改前的键数计算。
  auto p_shift_end = fields_start(node) +
                     node.get_key_start_offset(node.num_keys, node_size);
  // 将后缀向高地址移动一个槽宽，空出新槽。
  mut.shift_absolute(p_insert, p_shift_end - p_insert, estimate_insert_one());
  // 更新有效槽数，使新表包含刚移到末尾的槽。
  mut.copy_in_absolute((void*)&node.num_keys, num_keys_t(node.num_keys + 1));
  // 从完整键提取该布局的固定部分，写完后游标指向偏移字段。
  append_key(mut, key_t::from_key(key), p_insert);
  // 新项右端由前一项起点或节点末端确定，再减去右部所需字节。
  int new_offset = node.get_item_end_offset(index, node_size) - size_right;
  assert(new_offset > 0);
  assert(new_offset < (int)node_size);
  // 把计算出的起点写入新槽，供下一层定位。
  append_offset(mut, new_offset, p_insert);
}
#define IA_TEMPLATE(ST, KT) template void F013_INST(ST)::      \
    insert_at<KT>(NodeExtentMutable&, const KT&, \
                  const F013_INST(ST)&, index_t, node_offset_t)
IA_TEMPLATE(slot_0_t, key_view_t);
IA_TEMPLATE(slot_1_t, key_view_t);
IA_TEMPLATE(slot_3_t, key_view_t);
IA_TEMPLATE(slot_0_t, key_hobj_t);
IA_TEMPLATE(slot_1_t, key_hobj_t);
IA_TEMPLATE(slot_3_t, key_hobj_t);

// 删除一个槽和它指向的完整右部区间，分别合拢两侧数据。
template <typename SlotType>
node_offset_t F013_T::erase_at(
    NodeExtentMutable& mut, const me_t& node, index_t index, const char* p_left_bound)
{
  extent_len_t node_size = mut.get_length();
  // 搬动槽表前先保留待删项两端，之后相邻关系会改变。
  auto offset_item_start = node.get_item_start_offset(index, node_size);
  auto offset_item_end = node.get_item_end_offset(index, node_size);
  assert(offset_item_start < offset_item_end);
  // 右侧空洞大小不含左侧定长槽。
  auto erase_size = offset_item_end - offset_item_start;
  // fix and shift the left part
  // 后续项将右移，传入负增量使它们的起点同步增大。
  update_size_at(mut, node, index + 1, -erase_size);
  // 只搬待删槽之后的有效槽，删除末槽时长度为零。
  const char* p_shift_start = fields_start(node) +
                              node.get_key_start_offset(index + 1, node_size);
  extent_len_t shift_len = sizeof(SlotType) * (node.num_keys - index - 1);
  int shift_off = -(int)sizeof(SlotType);
  // 向低地址平移一槽覆盖被删键。
  mut.shift_absolute(p_shift_start, shift_len, shift_off);
  // shift the right part
  // 从右部最低有效地址开始，层尾附加地址也随之移动。
  p_shift_start = p_left_bound;
  // 只搬到被删项左端，保留高地址侧的前序项。
  shift_len = fields_start(node) + offset_item_start - p_left_bound;
  shift_off = erase_size;
  // 将右部后缀向高地址移入空洞。
  mut.shift_absolute(p_shift_start, shift_len, shift_off);
  // fix num_keys
  // 两侧都已合拢，缩短有效槽表以排除原来的末槽。
  mut.copy_in_absolute((void*)&node.num_keys, num_keys_t(node.num_keys - 1));
  // 上报的是右部缩减量，左部少掉的槽由键数体现。
  return erase_size;
}

#define F013_TEMPLATE(ST) template struct F013_INST(ST)
F013_TEMPLATE(slot_0_t);
F013_TEMPLATE(slot_1_t);
F013_TEMPLATE(slot_3_t);

// N2 的左表只有偏移，字符串本身已写在右部。
void node_fields_2_t::append_offset(
    NodeExtentMutable& mut, node_offset_t offset_to_right, char*& p_append)
{
  // 记录下级内容的起点，再移到下一偏移位置。
  mut.copy_in_absolute(p_append, offset_to_right);
  p_append += sizeof(node_offset_t);
}

}
