// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "item_iterator_stage.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_mutable.h"

namespace crimson::os::seastore::onode {

#define ITER_T item_iterator_t<NODE_TYPE>
#define ITER_INST(NT) item_iterator_t<NT>

// 为新字符串键及其下级容器一次腾出空间，返回尚待下级填写的区间。
template <node_type_t NODE_TYPE>
template <IsFullKey Key>
memory_range_t ITER_T::insert_prefix(
    NodeExtentMutable& mut, const ITER_T& iter, const Key& key,
    bool is_end, node_offset_t size, const char* p_left_bound)
{
  // 1. insert range
  char* p_insert;
  // 逻辑顺序从高地址走向低地址，尾插时游标仍指向末项。
  if (is_end) {
    assert(!iter.has_next());
    // 末项起点就是新增尾项的右边界。
    p_insert = const_cast<char*>(iter.p_start());
  } else {
    // 插到当前项之前时，连当前项一起向低地址搬移。
    p_insert = const_cast<char*>(iter.p_end());
  }
  // 总字节数已包含字符串、回退量和下级数据。
  char* p_insert_front = p_insert - size;

  // 2. shift memory
  // 从整个节点右部的左界开始，连同其他受影响的容器一起移动。
  const char* p_shift_start = p_left_bound;
  const char* p_shift_end = p_insert;
  // 向低地址移动，在插入点左侧留出空洞，重叠区由底层 memmove 搬移。
  mut.shift_absolute(p_shift_start,
                     p_shift_end - p_shift_start,
                     -(int)size);

  // 3. append header
  // 从空洞右端扣出记录回退距离的字段。
  p_insert -= sizeof(node_offset_t);
  // 距离从字段自身的起点算起，排除字段宽度。
  node_offset_t back_offset = (p_insert - p_insert_front);
  // 先写跨度，遍历时无需解析变长字符串就能跳到下一项。
  mut.copy_in_absolute(p_insert, back_offset);
  // 逆向写入命名空间和对象名，游标退到字符串之前。
  ns_oid_view_t::append(mut, key, p_insert);

  // 剩余低地址区交给下级写快照、代次及对应值。
  return {p_insert_front, p_insert};
}
#define IP_TEMPLATE(NT, Key)                                  \
  template memory_range_t ITER_INST(NT)::insert_prefix<Key>(  \
      NodeExtentMutable&, const ITER_INST(NT)&, const Key&,   \
      bool, node_offset_t, const char*)
IP_TEMPLATE(node_type_t::LEAF, key_view_t);
IP_TEMPLATE(node_type_t::INTERNAL, key_view_t);
IP_TEMPLATE(node_type_t::LEAF, key_hobj_t);
IP_TEMPLATE(node_type_t::INTERNAL, key_hobj_t);

// 下级已搬完数据，沿递归返回路径修正本项跨度。
template <node_type_t NODE_TYPE>
void ITER_T::update_size(
    NodeExtentMutable& mut, const ITER_T& iter, int change)
{
  // 从游标缓存取修改前的字节数，字段所在的高地址未变。
  node_offset_t offset = iter.get_back_offset();
  // 插入传正数，删除传负数，先按有符号数计算再缩窄。
  int new_size = change + offset;
  // 整项删空应由上层移除该项，不能留下零跨度。
  assert(new_size > 0 && new_size < (int)mut.get_length());
  // 只回写节点内的回退量，旧游标缓存仍描述修改前的范围。
  mut.copy_in_absolute(
      (void*)iter.get_item_range().p_end, node_offset_t(new_size));
}

// 截去当前项及其后的所有项，交给外层收缩容器边界。
template <node_type_t NODE_TYPE>
node_offset_t ITER_T::trim_until(NodeExtentMutable& mut, const ITER_T& iter)
{
  // 若连首项也不保留，递归裁剪会把整组交给上层处理。
  assert(iter.index() != 0);
  // 从容器低端量到当前项右端，包含当前项的回退字段。
  size_t ret = iter.p_end() - iter.p_items_start;
  assert(ret < mut.get_length());
  return ret;
}

// 保留当前项的一部分，同时丢弃逻辑顺序中更靠后的整项。
template <node_type_t NODE_TYPE>
node_offset_t ITER_T::trim_at(
    NodeExtentMutable& mut, const ITER_T& iter, node_offset_t trimmed)
{
  // 外层要扣除所有后续项及下级本次裁掉的字节。
  size_t trim_size = iter.p_start() - iter.p_items_start + trimmed;
  assert(trim_size < mut.get_length());
  // 当前项仍要容纳键和下级数据，回退距离必须为正。
  assert(iter.get_back_offset() > trimmed);
  // 当前项的跨度只减去自身下级的缩减量。
  node_offset_t new_offset = iter.get_back_offset() - trimmed;
  // 回退字段留在原处，后续整项由外层缩短范围来排除。
  mut.copy_in_absolute((void*)iter.item_range.p_end, new_offset);
  return trim_size;
}

// 删除一个完整字符串项，将空隙并回节点中部。
template <node_type_t NODE_TYPE>
node_offset_t ITER_T::erase(
    NodeExtentMutable& mut, const ITER_T& iter, const char* p_left_bound)
{
  // 两端之差包括下级、字符串以及末尾的回退字段。
  node_offset_t erase_size = iter.p_end() - iter.p_start();
  const char* p_shift_start = p_left_bound;
  // 左界可早于本容器，其他被挤到低地址的项也要一起移回。
  assert(p_left_bound <= iter.p_start());
  // 搬移区间止于待删项起点，排除被删内容。
  extent_len_t shift_len = iter.p_start() - p_left_bound;
  int shift_off = erase_size;
  // 正位移填平空洞，位于更高地址的前序项保持不动。
  mut.shift_absolute(p_shift_start, shift_len, shift_off);
  // 返回减少的字节数供上级修正偏移。
  return erase_size;
}

#define ITER_TEMPLATE(NT) template class ITER_INST(NT)
ITER_TEMPLATE(node_type_t::LEAF);
ITER_TEMPLATE(node_type_t::INTERNAL);

#define APPEND_T ITER_T::Appender<KT>

// 从已有容器续写时，可重开末项或从末项之后另起一项。
template <node_type_t NODE_TYPE>
template <KeyT KT>
APPEND_T::Appender(NodeExtentMutable* p_mut,
                   const item_iterator_t& iter,
                   bool open) : p_mut{p_mut}
{
  // 只有末项的低地址一侧能直接接续写入。
  assert(!iter.has_next());
  if (open) {
    // 重开时保留原字符串，将写入边界退到下级容器右端。
    p_append = const_cast<char*>(iter.get_key().p_start());
    // 记录原回退字段的位置，关闭时覆盖旧跨度。
    p_offset_while_open = const_cast<char*>(iter.item_range.p_end);
  } else {
    // XXX: this doesn't need to advance the iter to last
    // 新项从容器低端向左增长，原末项保持完整。
    p_append = const_cast<char*>(iter.p_items_start);
  }
}

// 批量复制连续整项，返回值告知外层是否应把源游标标为结束。
template <node_type_t NODE_TYPE>
template <KeyT KT>
bool APPEND_T::append(const ITER_T& src, index_t& items)
{
  // 保存起始项右端，随后源游标会向低地址推进。
  auto p_end = src.p_end();
  bool append_till_end = false;
  // 普通计数表示要复制的项数，零项时两端重合。
  if (is_valid_index(items)) {
    // 每越过一项就把游标移至下一项，直至遇到物理末项。
    for (auto i = 1u; i <= items; ++i) {
      if (!src.has_next()) {
        // 没有尾后实体可供解引用，只有最后一次才允许停在末项。
        assert(i == items);
        append_till_end = true;
        break;
      }
      // 游标前进后指向首个尚未复制的项。
      ++src;
    }
  } else {
    // END 包含末项，LAST 则把末项留给后续操作。
    if (items == INDEX_END) {
      append_till_end = true;
    } else {
      assert(items == INDEX_LAST);
    }
    // 将特殊下标换算为实际复制数量并写回引用参数。
    items = 0;
    // 每次跨过一项只统计已经离开的项。
    while (src.has_next()) {
      ++src;
      ++items;
    }
    // 仅复制到尾后时补计游标仍指向的末项。
    if (append_till_end) {
      ++items;
    }
  }

  const char* p_start;
  // 包含末项时取其起点，否则以未复制项的右端为界。
  if (append_till_end) {
    p_start = src.p_start();
  } else {
    p_start = src.p_end();
  }
  assert(p_end >= p_start);
  // 整段内部的回退量是相对距离，换到目标节点无需逐项修补。
  size_t append_size = p_end - p_start;
  // 先将目标低端退足，再按原字节顺序复制。
  p_append -= append_size;
  p_mut->copy_in_absolute(p_append, p_start, append_size);
  return append_till_end;
}

// 以已有字符串视图打开新项，等待下级写完才确定跨度。
template <node_type_t NODE_TYPE>
template <KeyT KT>
std::tuple<NodeExtentMutable*, char*>
APPEND_T::open_nxt(const key_get_type& partial_key)
{
  // 先预留回退字段，保存其地址以便关闭时回填。
  p_append -= sizeof(node_offset_t);
  p_offset_while_open = p_append;
  // 复制键后把可写节点和下级右边界一并传下去。
  ns_oid_view_t::append(*p_mut, partial_key, p_append);
  return {p_mut, p_append};
}

// 从完整键提取字符串部分，按同样的逆向布局开始新项。
template <node_type_t NODE_TYPE>
template <KeyT KT>
std::tuple<NodeExtentMutable*, char*>
APPEND_T::open_nxt(const full_key_t<KT>& key)
{
  // 未知下级长度时只预留字段宽度。
  p_append -= sizeof(node_offset_t);
  p_offset_while_open = p_append;
  // 写键会更新游标，下级从更新后的地址向左写。
  ns_oid_view_t::append(*p_mut, key, p_append);
  return {p_mut, p_append};
}

// 用下级交回的左端封闭当前项。
template <node_type_t NODE_TYPE>
template <KeyT KT>
void APPEND_T::wrap_nxt(char* _p_append)
{
  // 下级至少写入一个字节，不能返回原来的右界。
  assert(_p_append < p_append);
  // 从预留字段到新左端的距离同时覆盖字符串和下级。
  p_mut->copy_in_absolute(
      p_offset_while_open, node_offset_t(p_offset_while_open - _p_append));
  // 下一批数据从刚封闭的项之前继续写。
  p_append = _p_append;
}

#define APPEND_TEMPLATE(NT, KT) template class ITER_INST(NT)::Appender<KT>
APPEND_TEMPLATE(node_type_t::LEAF, KeyT::VIEW);
APPEND_TEMPLATE(node_type_t::INTERNAL, KeyT::VIEW);
APPEND_TEMPLATE(node_type_t::LEAF, KeyT::HOBJ);
APPEND_TEMPLATE(node_type_t::INTERNAL, KeyT::HOBJ);

}
