// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/onode_manager/staged-fltree/node_types.h"
#include "key_layout.h"
#include "stage_types.h"

namespace crimson::os::seastore::onode {

class NodeExtentMutable;

/**
 * item_iterator_t
 *
 * The STAGE_STRING implementation for node N0/N1, implements staged contract
 * as an iterative container to resolve crush hash conflicts.
 *
 * The layout of the contaner to index ns, oid strings storing n items:
 *
 * # <--------- container range ---------> #
 * #<~># items [i+1, n)                    #
 * #   #                  items [0, i) #<~>#
 * #   # <------ item i -------------> #   #
 * #   # <--- item_range ---> |        #   #
 * #   #                      |        #   #
 * #   # next-stage | ns-oid  | back_  #   #
 * #   #  contaner  | strings | offset #   #
 * #...#   range    |         |        #...#
 * ^   ^                           |       ^
 * |   |                           |       |
 * |   +---------------------------+       |
 * + p_items_start             p_items_end +
 */
// 同一哈希下按命名空间和对象名迭代，逻辑下标递增时地址递减。
template <node_type_t NODE_TYPE>
class item_iterator_t {
  // 节点种类决定下级接收的值参数及最终返回的值类型。
  using value_input_t = value_input_type_t<NODE_TYPE>;
  using value_t = value_type_t<NODE_TYPE>;
 public:
  // 借用上层划出的非空范围，构造后立即定位第零项。
  item_iterator_t(const container_range_t& range)
      : node_size{range.node_size},
        p_items_start(range.range.p_start),
        p_items_end(range.range.p_end) {
    // 节点总长约束各项大小，容器本身不能用空区间表示。
    assert(is_valid_node_size(node_size));
    assert(p_items_start < p_items_end);
    // 从最高地址的回退字段反推首项起点。
    next_item_range(p_items_end);
  }

  // 整项从下级数据开始。
  const char* p_start() const { return item_range.p_start; }
  // 对外的右开边界越过回退字段，便于整段搬移。
  const char* p_end() const { return item_range.p_end + sizeof(node_offset_t); }
  // 内部范围只包含下级和字符串，右端正对回退字段。
  const memory_range_t& get_item_range() const { return item_range; }
  // 取本次定位时读出的跨度，单位为字节。
  node_offset_t get_back_offset() const { return back_offset; }

  // container type system
  // 返回游标暂存的键引用，推进后旧引用失效。
  using key_get_type = const ns_oid_view_t&;
  // 指示通用阶段代码逐项前进，变长项没有随机访问表。
  static constexpr auto CONTAINER_TYPE = ContainerType::ITERATIVE;
  // 下标相对于这个哈希组，从零开始。
  index_t index() const { return _index; }
  // 仅在比较或访问下级时才解析字符串。
  key_get_type get_key() const {
    // 重复读取同一项可复用已解析的两个视图。
    if (!key.has_value()) {
      // 以回退字段地址为字符串右端，向低地址解析。
      key = ns_oid_view_t(item_range.p_end);
      // 键之前必须留有非空的下级容器。
      assert(item_range.p_start < (*key).p_start());
    }
    return *key;
  }
  // 计算整项在节点内的字节数，含末尾回退量。
  node_offset_t size() const {
    size_t ret = item_range.p_end - item_range.p_start + sizeof(node_offset_t);
    assert(ret < node_size);
    return ret;
  };
  // 计算进入下级前应计入的本层字节，避免重复统计下级。
  node_offset_t size_to_nxt() const {
    size_t ret = get_key().size() + sizeof(node_offset_t);
    assert(ret < node_size);
    return ret;
  }
  // 只计回退字段与字符串长度字段的管理开销。
  node_offset_t size_overhead() const {
    return sizeof(node_offset_t) + get_key().size_overhead();
  }
  // 在字符串起点截断本项，将剩余范围及节点总长交给下级。
  container_range_t get_nxt_container() const {
    return {{item_range.p_start, get_key().p_start()}, node_size};
  }
  // 当前项还未抵达容器低端时才有后继。
  bool has_next() const {
    assert(p_items_start <= item_range.p_start);
    return p_items_start < item_range.p_start;
  }
  // 常量接口仍会改变游标位置，调用方共享同一迭代进度。
  const item_iterator_t<NODE_TYPE>& operator++() const {
    assert(has_next());
    // 相邻项无间隙，当前左端即下一项右端。
    next_item_range(item_range.p_start);
    // 丢弃上一项的键缓存，再同步逻辑下标。
    key.reset();
    ++_index;
    return *this;
  }
  // 为增量重放保存相对位置，避免记录进程内指针。
  void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
    // 起点相对整个节点，长度覆盖整个字符串组。
    int start_offset = p_items_start - p_node_start;
    int stage_size = p_items_end - p_items_start;
    // 两个量都必须为正，且组合后的右端不得越过节点。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert(start_offset + stage_size <= (int)node_size);
    // 依次编码起点、范围字节数和组内下标。
    ceph::encode(static_cast<node_offset_t>(start_offset), encoded);
    ceph::encode(static_cast<node_offset_t>(stage_size), encoded);
    ceph::encode(_index, encoded);
  }

  // 在重放节点的新基址上还原同一组及组内位置。
  static item_iterator_t decode(const char* p_node_start,
                                extent_len_t node_size,
                                ceph::bufferlist::const_iterator& delta) {
    // 按编码顺序读取两个以字节计的范围参数。
    node_offset_t start_offset;
    ceph::decode(start_offset, delta);
    node_offset_t stage_size;
    ceph::decode(stage_size, delta);
    // 构造游标之前先校验范围完全落在节点内。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert((unsigned)start_offset + stage_size <= node_size);
    // 组内位置用逻辑项数表示，不能直接当作字节偏移。
    index_t index;
    ceph::decode(index, delta);

    // 重建半开区间，构造函数会自动读入首项。
    item_iterator_t ret({{p_node_start + start_offset,
                          p_node_start + start_offset + stage_size},
                         node_size});
    // 每轮按当前回退量跨一项，直到定位到记录的下标。
    while (index > 0) {
      ++ret;
      --index;
    }
    return ret;
  }

  // 容器边界由上层提供，没有独立的组头。
  static node_offset_t header_size() { return 0u; }

  // 新增本层键只收取字符串编码和回退量，下级另计。
  template <IsFullKey Key>
  static node_offset_t estimate_insert(
      const Key& key, const value_input_t&) {
    return ns_oid_view_t::estimate_size(key) + sizeof(node_offset_t);
  }

  // 总预留量包含下级，返回值仅覆盖下级可写区。
  template <IsFullKey Key>
  static memory_range_t insert_prefix(
      NodeExtentMutable& mut, const item_iterator_t<NODE_TYPE>& iter,
      const Key& key, bool is_end,
      node_offset_t size, const char* p_left_bound);

  // 下级空间变化后按有符号字节差修正当前项。
  static void update_size(
      NodeExtentMutable& mut, const item_iterator_t<NODE_TYPE>& iter, int change);

  // 计算从当前项起整段移除时应上报的字节数。
  static node_offset_t trim_until(NodeExtentMutable&, const item_iterator_t<NODE_TYPE>&);
  // 保留当前键并按下级已裁字节数回写跨度。
  static node_offset_t trim_at(
      NodeExtentMutable&, const item_iterator_t<NODE_TYPE>&, node_offset_t trimmed);

  // 删除整项并搬移节点左界至该项之间的内容。
  static node_offset_t erase(
      NodeExtentMutable&, const item_iterator_t<NODE_TYPE>&, const char*);

  // 按源键表示选择构造新容器所用的追加器。
  template <KeyT KT>
  class Appender;

 private:
  // 已知整项右端时，仅靠末尾字段即可定位其内容。
  void next_item_range(const char* p_end) const {
    // 回退字段之前必须至少还有一个内容字节。
    auto p_item_end = p_end - sizeof(node_offset_t);
    assert(p_items_start < p_item_end);
    // 变长内容可能导致地址未对齐，按紧凑布局取跨度。
    back_offset = reinterpret_cast<const node_offset_packed_t*>(p_item_end)->value;
    assert(back_offset);
    // 从字段起点向左回退，不能越过本组低端。
    const char* p_item_start = p_item_end - back_offset;
    assert(p_items_start <= p_item_start);
    // 缓存不含回退字段的半开范围。
    item_range = {p_item_start, p_item_end};
  }

  // 整个节点的字节上限，随范围传给下一层。
  extent_len_t node_size;
  // 容器最低地址，指向逻辑末项起点。
  const char* p_items_start;
  // 容器右开边界，紧随逻辑首项之后。
  const char* p_items_end;
  // 当前下级数据与字符串共用的范围。
  mutable memory_range_t item_range;
  // 从回退字段到当前项起点的距离。
  mutable node_offset_t back_offset;
  // 首次取键时建立视图，推进后清空。
  mutable std::optional<ns_oid_view_t> key;
  // 当前组内已跨过的项数。
  mutable index_t _index = 0u;
};

// 从高地址向低地址组装变长项，逐项封闭下级范围。
template <node_type_t NODE_TYPE>
template <KeyT KT>
class item_iterator_t<NODE_TYPE>::Appender {
 public:
  // 空容器从调用方给定的右端开始写。
  Appender(NodeExtentMutable* p_mut, char* p_append)
    : p_mut{p_mut}, p_append{p_append} {}
  // 打开已有容器时由布尔值决定是否续写末项内部。
  Appender(NodeExtentMutable*, const item_iterator_t&, bool open);
  // 复制整项并推进源游标，特殊计数会被替换为实际项数。
  bool append(const item_iterator_t<NODE_TYPE>& src, index_t& items);
  // 返回已构造容器的最低地址供上层封口。
  char* wrap() { return p_append; }
  // 用源项的字符串视图开始一个新分组。
  std::tuple<NodeExtentMutable*, char*> open_nxt(const key_get_type&);
  // 从完整对象键提取同一层的字符串。
  std::tuple<NodeExtentMutable*, char*> open_nxt(const full_key_t<KT>&);
  // 下级返回实际写入起点后才可填回退量。
  void wrap_nxt(char* _p_append);

 private:
  // 借用目标节点的写权限，不接管其生命周期。
  NodeExtentMutable* p_mut;
  // 已写区域的左边界，也是下一次逆向写入的终点。
  char* p_append;
  // 仅在打开项至封口之间有效，指向待填的回退字段。
  char* p_offset_while_open;
};

}
