// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/onode_manager/staged-fltree/node_types.h"
#include "key_layout.h"
#include "stage_types.h"

namespace crimson::os::seastore::onode {

class NodeExtentMutable;

/**
 * node_extent_t
 *
 * The top indexing stage implementation for node N0/N1/N2/N3, implements
 * staged contract as an indexable container, and provides access to node
 * header.
 *
 * The specific field layout are defined by FieldType which are
 * node_fields_0_t, node_fields_1_t, node_fields_2_t, internal_fields_3_t and
 * leaf_fields_3_t. Diagrams see node_stage_layout.h.
 */
// 用布局类型解释完整节点，在分阶段索引中提供按下标访问的顶层。
template <typename FieldType, node_type_t _NODE_TYPE>
class node_extent_t {
 public:
  // 写入输入和读取结果由节点角色决定，分别适配子地址或叶值。
  using value_input_t = value_input_type_t<_NODE_TYPE>;
  using value_t = value_type_t<_NODE_TYPE>;
  // 计数宽度必须与节点头后的实际字段一致。
  using num_keys_t = typename FieldType::num_keys_t;
  // 由模板固定角色，供下一层选择值类型。
  static constexpr node_type_t NODE_TYPE = _NODE_TYPE;
  // 由布局固定入口阶段，决定本层使用哪段键。
  static constexpr field_type_t FIELD_TYPE = FieldType::FIELD_TYPE;

  // TODO: remove
  // 默认构造没有绑定节点，访问字段前须先取得有效视图。
  node_extent_t() = default;

  // 借用整块节点的只读内容，不复制槽和右侧数据。
  node_extent_t(const FieldType* p_fields, extent_len_t node_size)
      : p_fields{p_fields}, node_size{node_size} {
    // 核对节点尺寸以及头部与模板布局的对应关系。
    assert(is_valid_node_size(node_size));
    validate(*p_fields);
  }

  // 所有槽内偏移都相对于这个基址。
  const char* p_start() const { return fields_start(*p_fields); }

  // 层尾内部节点需要额外容纳一个子地址。
  bool is_level_tail() const { return p_fields->is_level_tail(); }
  // 返回节点所处树层，零表示叶层。
  level_t level() const { return p_fields->header.level; }
  // 用全部有效键作为边界，得到当前剩余字节数。
  node_offset_t free_size() const {
    return p_fields->template free_size_before<NODE_TYPE>(
        keys(), node_size);
  }
  // 由布局扣除不可利用的预留位置后给出计量容量。
  extent_len_t total_size() const {
    return p_fields->total_size(node_size);
  }
  // 指向右部可搬移区低端，内部 N3 无此区域。
  const char* p_left_bound() const;
  // 仅内部层尾节点提供不带显式键的末子地址。
  template <node_type_t T = NODE_TYPE>
  std::enable_if_t<T == node_type_t::INTERNAL, const laddr_packed_t*>
  get_end_p_laddr() const {
    // 非层尾没有额外地址可读。
    assert(is_level_tail());
    // 内部 N3 在独立地址数组中紧接最后一个配对地址取值。
    if constexpr (FIELD_TYPE == field_type_t::N3) {
      return p_fields->get_p_child_addr(keys(), node_size);
    } else {
      // 其余布局在逆序内容最低地址之前另放一个紧凑地址。
      auto offset_start = p_fields->get_item_end_offset(
          keys(), node_size);
      assert(offset_start <= node_size);
      // 从内容边界扣去地址宽度才得到该地址的起点。
      offset_start -= sizeof(laddr_packed_t);
      auto p_addr = p_start() + offset_start;
      return reinterpret_cast<const laddr_packed_t*>(p_addr);
    }
  }

  // container type system
  // 固定键可借用引用，变长键由布局返回视图。
  using key_get_type = typename FieldType::key_get_type;
  // 允许通用查找层直接按下标访问槽。
  static constexpr auto CONTAINER_TYPE = ContainerType::INDEXABLE;
  // 只计显式键，层尾附加地址不占键号。
  index_t keys() const { return p_fields->num_keys; }
  // 按布局读取指定下标的键片段。
  key_get_type operator[] (index_t index) const {
    return p_fields->get_key(index, node_size);
  }
  // 以总容量减去指定边界的剩余量，供分裂估算已占字节。
  extent_len_t size_before(index_t index) const {
    auto free_size = p_fields->template free_size_before<NODE_TYPE>(
        index, node_size);
    // 剩余量不能超过布局容量，避免无符号减法下溢。
    assert(total_size() >= free_size);
    return total_size() - free_size;
  }
  // 计算本项在进入下级前占用的空间。
  node_offset_t size_to_nxt_at(index_t index) const;
  // 只返回布局定义的逐项固定管理开销。
  node_offset_t size_overhead_at(index_t index) const {
    return FieldType::ITEM_OVERHEAD; }
  // 提取下级范围，N3 叶节点也用它定位值。
  container_range_t get_nxt_container(index_t index) const;

  // 仅当顶层已是版本阶段时才能直接取值。
  template <typename T = FieldType>
  std::enable_if_t<T::FIELD_TYPE == field_type_t::N3, const value_t*>
  get_p_value(index_t index) const {
    // 尾后子地址必须经专用接口读取。
    assert(index < keys());
    // 内部节点按键下标返回配对子地址。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      return p_fields->get_p_child_addr(index, node_size);
    } else {
      // 叶节点按右部区间起点解释值头。
      auto range = get_nxt_container(index).range;
      auto ret = reinterpret_cast<const value_header_t*>(range.p_start);
      // 值头声明的分配长度必须恰好填满槽对应的区间。
      assert(range.p_start + ret->allocation_size() == range.p_end);
      return ret;
    }
  }

  // 顶层范围等于整个节点，编码时只需核对基址。
  void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
    assert(p_node_start == p_start());
    // nothing to encode as the container range is the entire extent
  }

  // 重放时直接用节点基址和长度重建顶层，不消耗增量字节。
  static node_extent_t decode(const char* p_node_start,
                              extent_len_t node_size,
                              ceph::bufferlist::const_iterator& delta) {
    // nothing to decode
    return node_extent_t(
        reinterpret_cast<const FieldType*>(p_node_start),
        node_size);
  }

  // 调试时检查节点角色、字段布局及叶层为零的约定。
  static void validate(const FieldType& fields) {
#ifndef NDEBUG
    assert(fields.header.get_node_type() == NODE_TYPE);
    assert(fields.header.get_field_type() == FieldType::FIELD_TYPE);
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      assert(fields.header.level > 0u);
    } else {
      assert(fields.header.level == 0u);
    }
#endif
  }

  // 初始化公共头和空槽表，随后才可写入键。
  static void bootstrap_extent(
      NodeExtentMutable&, field_type_t, node_type_t, bool, level_t);

  // 分裂前可清除原节点的层尾标志。
  static void update_is_level_tail(NodeExtentMutable&, const node_extent_t&, bool);

  // 返回首项之前的固定头长度，单位为字节。
  static node_offset_t header_size() { return FieldType::HEADER_SIZE; }

  // 估算新增一个本层项的成本，嵌套阶段由递归调用另计。
  template <IsFullKey Key>
  static node_offset_t estimate_insert(
      const Key& key, const value_input_t& value) {
    // 先计入每项固定占用。
    auto size = FieldType::estimate_insert_one();
    // N2 的变长字符串和长度字段也归本层。
    if constexpr (FIELD_TYPE == field_type_t::N2) {
      size += ns_oid_view_t::estimate_size(key);
    // N3 叶节点直接容纳值，需加上值头声明的整段分配大小。
    } else if constexpr (FIELD_TYPE == field_type_t::N3 &&
                         NODE_TYPE == node_type_t::LEAF) {
      size += value.allocation_size();
    }
    return size;
  }

  // 终层直接插值接口目前没有实现成功路径。
  template <IsFullKey Key>
  static const value_t* insert_at(
      NodeExtentMutable& mut, const node_extent_t&,
      const Key& key, const value_input_t& value,
      index_t index, node_offset_t size, const char* p_left_bound) {
    // N3 会触发未实现错误，其他布局应走前缀插入。
    if constexpr (FIELD_TYPE == field_type_t::N3) {
      ceph_abort_msg("not implemented");
    } else {
      ceph_abort_msg("impossible");
    }
  }

  // 为新前缀保留下级可写空间并返回其边界。
  template <IsFullKey Key>
  static memory_range_t insert_prefix_at(
      NodeExtentMutable&, const node_extent_t&,
      const Key& key,
      index_t index, node_offset_t size, const char* p_left_bound);

  // 按下级报告的有符号长度差修正左侧索引。
  static void update_size_at(
      NodeExtentMutable&, const node_extent_t&, index_t index, int change);

  // 只保留下标严格小于分裂位置的槽。
  static node_offset_t trim_until(
      NodeExtentMutable&, const node_extent_t&, index_t index);
  // 保留当前槽，并扣除其下级裁掉的字节。
  static node_offset_t trim_at(NodeExtentMutable&, const node_extent_t&,
                        index_t index, node_offset_t trimmed);

  // 删除指定槽及右部内容，传入节点级搬移左界。
  static node_offset_t erase_at(NodeExtentMutable&, const node_extent_t&,
                                index_t index, const char* p_left_bound);

  // 追加器按键来源选择复制已有视图或写入新对象键。
  template <KeyT KT>
  class Appender;

 private:
  // 以原布局读取紧凑字段，避免复制变长数组。
  const FieldType& fields() const { return *p_fields; }
  // 借用节点起始处的只读字段，生命周期由节点持有者保证。
  const FieldType* p_fields;
  // 完整节点的字节长度，供边界计算和视图校验使用。
  extent_len_t node_size;
};

// 从左端构造索引，从右端构造内容，封口时连接两侧。
template <typename FieldType, node_type_t NODE_TYPE>
template <KeyT KT>
class node_extent_t<FieldType, NODE_TYPE>::Appender {
 public:
  // 新节点已写好头部且尚无有效键，两个游标从两端开始。
  Appender(NodeExtentMutable* p_mut, char* p_append)
    : p_mut{p_mut}, p_start{p_append} {
#ifndef NDEBUG
    auto p_fields = reinterpret_cast<const FieldType*>(p_append);
    assert(*(p_fields->header.get_field_type()) == FIELD_TYPE);
    assert(p_fields->header.get_node_type() == NODE_TYPE);
    assert(p_fields->num_keys == 0);
#endif
    // 左游标跳过头部，右游标从节点排他末端向前写。
    p_append_left = p_start + FieldType::HEADER_SIZE;
    p_append_right = p_start + p_mut->get_length();
  }
  // 续写时可选择重新打开最后一个已有键。
  Appender(NodeExtentMutable*, const node_extent_t&, bool open = false);
  // 从源节点的指定下标起复制给定数量的整项。
  void append(const node_extent_t& src, index_t from, index_t items);
  // 声明终层直接追加接口，当前实现会终止。
  void append(const full_key_t<KT>&, const value_input_t&, const value_t*&);
  // 完成层尾地址和键数写入，返回左表末端。
  char* wrap();
  // 从已有键片段打开下级以复制部分内容。
  std::tuple<NodeExtentMutable*, char*> open_nxt(const key_get_type&);
  // 为完整对象键创建新的下级容器。
  std::tuple<NodeExtentMutable*, char*> open_nxt(const full_key_t<KT>&);
  // 接收下级的新低端，把实际起点登记到左表。
  void wrap_nxt(char* p_append) {
    // 只有含嵌套阶段的布局才需要补写偏移。
    if constexpr (FIELD_TYPE != field_type_t::N3) {
      // 下级必须写入非空内容，且仍与左侧游标隔开。
      assert(p_append < p_append_right);
      assert(p_append_left < p_append);
      // 更新右界，再换算成相对节点起点的字节数。
      p_append_right = p_append;
      auto new_offset = p_append - p_start;
      // 确保新起点位于当前节点内部。
      assert(new_offset > 0);
      assert(new_offset < p_mut->get_length());
      // 写完偏移才把当前项计入已封闭键数。
      FieldType::append_offset(*p_mut, new_offset, p_append_left);
      ++num_keys;
    } else {
      // N3 没有下级可供封口。
      ceph_abort_msg("not implemented");
    }
  }

 private:
  // 首次批量追加绑定源视图，收尾前必须保持有效。
  const node_extent_t* p_src = nullptr;
  // 借用目标节点的可写范围。
  NodeExtentMutable* p_mut;
  // 目标基址用于将下级指针转换为槽内偏移。
  char* p_start;
  // 左表下一次写入键或偏移的位置。
  char* p_append_left;
  // 右部最靠低地址的已写边界。
  char* p_append_right;
  // 已完成的显式键数，最终由收尾步骤写回节点。
  num_keys_t num_keys = 0;
};

}
