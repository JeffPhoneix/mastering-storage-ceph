// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <variant>

#include "crimson/os/seastore/onode_manager/staged-fltree/node_types.h"
#include "key_layout.h"
#include "stage_types.h"

namespace crimson::os::seastore::onode {

// 各阶段通过这个可写视图修改节点内的字节。
class NodeExtentMutable;

// 内部节点把同一前缀下的键尾和子节点地址紧排成定长记录。
struct internal_sub_item_t {
  // 查找直接引用节点中的快照号和代次。
  const snap_gen_t& get_key() const { return key; }
  // 向上层返回地址字段的位置，便于定位子节点指针。
  const laddr_packed_t* get_p_value() const { return &value; }

  // 前面各阶段已区分对象，这里只保存剩余的排序字段。
  snap_gen_t key;
  // 按节点布局保存子节点的逻辑地址。
  laddr_packed_t value;
} __attribute__((packed));

/**
 * internal_sub_items_t
 *
 * The STAGE_RIGHT implementation for internal node N0/N1/N2, implements staged
 * contract as an indexable container to index snap-gen to child node
 * addresses.
 *
 * The layout of the contaner storing n sub-items:
 *
 * # <--------- container range -----------> #
 * #<~># sub-items [2, n)                    #
 * #   # <- sub-item 1 -> # <- sub-item 0 -> #
 * #...# snap-gen | laddr # snap-gen | laddr #
 *                        ^
 *                        |
 *           p_first_item +
 */
// 该视图借用上层给出的连续区间，逻辑下标越大，记录地址越低。
class internal_sub_items_t {
 public:
  // 记录数由区间长度推导，使用阶段迭代器的下标类型。
  using num_keys_t = index_t;

  // 从非空区间恢复定长数组，不另读计数字段。
  internal_sub_items_t(const container_range_t& _range)
      : node_size{_range.node_size} {
    // 用整个节点的长度约束后续字节偏移。
    assert(is_valid_node_size(node_size));
    auto& range = _range.range;
    // 区间必须恰好容纳整数条记录，不能把残余字节算作一项。
    assert(range.p_start < range.p_end);
    assert((range.p_end - range.p_start) % sizeof(internal_sub_item_t) == 0);
    // 按记录宽度换算逻辑键数。
    num_items = (range.p_end - range.p_start) / sizeof(internal_sub_item_t);
    assert(num_items > 0);
    // 从右侧开区间端点退一项才是下标零的起点。
    auto _p_first_item = range.p_end - sizeof(internal_sub_item_t);
    p_first_item = reinterpret_cast<const internal_sub_item_t*>(_p_first_item);
  }

  // container type system
  // 键引用的有效期受所在节点布局约束。
  using key_get_type = const snap_gen_t&;
  // 允许阶段迭代器按下标直接访问任意键。
  static constexpr auto CONTAINER_TYPE = ContainerType::INDEXABLE;
  // 返回构造视图时算出的项数。
  num_keys_t keys() const { return num_items; }
  // 从高地址向低地址按定长步幅查找键尾。
  key_get_type operator[](index_t index) const {
    // 尾后位置可用于插入，不能解引用。
    assert(index < num_items);
    return (p_first_item - index)->get_key();
  }
  // 计算逻辑前缀中所有记录占用的字节数。
  node_offset_t size_before(index_t index) const {
    size_t ret = index * sizeof(internal_sub_item_t);
    // 缩窄为节点偏移类型前检查结果仍在节点内。
    assert(ret < node_size);
    return ret;
  }
  // 按取键时相同的反向下标定位配对子地址。
  const laddr_packed_t* get_p_value(index_t index) const {
    assert(index < num_items);
    return (p_first_item - index)->get_p_value();
  }
  // 定长记录无需逐项存储偏移。
  node_offset_t size_overhead_at(index_t index) const { return 0u; }
  // 编码阶段在节点内的位置，供增量回放时重建视图。
  void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
    // 从第零项右端反推整个数组的低地址边界。
    auto p_end = reinterpret_cast<const char*>(p_first_item) +
                 sizeof(internal_sub_item_t);
    auto p_start = p_end - num_items * sizeof(internal_sub_item_t);
    // 用相对节点首址的字节数代替进程内指针。
    int start_offset = p_start - p_node_start;
    int stage_size = p_end - p_start;
    // 起点和长度均须为正，区间右端也必须留在节点内部。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert(start_offset + stage_size < (int)node_size);
    // 依次写入起点与长度，记录内容仍由节点提供。
    ceph::encode(static_cast<node_offset_t>(start_offset), encoded);
    ceph::encode(static_cast<node_offset_t>(stage_size), encoded);
  }

  // 按编码顺序读取范围，并绑定到回放时的节点基址。
  static internal_sub_items_t decode(
      const char* p_node_start,
      extent_len_t node_size,
      ceph::bufferlist::const_iterator& delta) {
    // 两个节点偏移量分别表示起点和字节长度。
    node_offset_t start_offset;
    ceph::decode(start_offset, delta);
    node_offset_t stage_size;
    ceph::decode(stage_size, delta);
    // 构造指针前核对非空范围与当前节点大小。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert((unsigned)start_offset + stage_size < node_size);
    // 交给构造函数进一步核对记录宽度和项数。
    return internal_sub_items_t({{p_node_start + start_offset,
                                  p_node_start + start_offset + stage_size},
                                 node_size});
  }

  // 上层已界定区间，创建此阶段无需额外头部。
  static node_offset_t header_size() { return 0u; }

  // 每次插入只增加一个键尾和一个压紧的逻辑地址。
  template <IsFullKey Key>
  static node_offset_t estimate_insert(
      const Key&, const laddr_t&) {
    return sizeof(internal_sub_item_t);
  }

  // 在指定逻辑下标腾出一项，返回写入后的地址字段指针。
  template <IsFullKey Key>
  static const laddr_packed_t* insert_at(
      NodeExtentMutable&, const internal_sub_items_t&,
      const Key&, const laddr_t&,
      index_t index, node_offset_t size, const char* p_left_bound);

  // 保留前若干项，返回上层应从区间长度中扣除的字节数。
  static node_offset_t trim_until(NodeExtentMutable&, internal_sub_items_t&, index_t);

  // 删除一项并压紧其低地址侧的数据，返回缩减量。
  static node_offset_t erase_at(
      NodeExtentMutable&, const internal_sub_items_t&, index_t, const char*);

  // 按输入键的表示形式选择追加器。
  template <KeyT KT>
  class Appender;

 private:
  // 所属节点的总字节数，用于检查范围。
  extent_len_t node_size;
  // 视图建立时的记录数，区间改变后需重新推导。
  index_t num_items;
  // 指向最高地址处的第零项，作为反向寻址基准。
  const internal_sub_item_t* p_first_item;
};

// 定长项可逐次写入目标区间，无需预先统计总项数。
template <KeyT KT>
class internal_sub_items_t::Appender {
 public:
  // 新建时从调用方给定的右端向低地址写。
  Appender(NodeExtentMutable* p_mut, char* p_append)
    : p_mut{p_mut}, p_append{p_append} {}
  // 续写时跳过已有全部记录，从原区间左端继续。
  Appender(NodeExtentMutable* p_mut, const internal_sub_items_t& sub_items)
    : p_mut{p_mut},
      p_append{(char*)(sub_items.p_first_item + 1 - sub_items.keys())} {
    // 续写要求原数组已有可定位的第零项。
    assert(sub_items.keys());
  }
  // 按逻辑顺序追加从指定下标开始的一段记录。
  void append(const internal_sub_items_t& src, index_t from, index_t items);
  // 追加一个新键并把目标节点内的地址字段位置交给调用方。
  void append(const full_key_t<KT>&, const laddr_t&, const laddr_packed_t*&);
  // 写入已同步完成，返回新左界供上层封装区间。
  char* wrap() { return p_append; }
 private:
  // 借用目标节点的可写视图。
  NodeExtentMutable* p_mut;
  // 已写区域的低地址边界，也是下一次追加的右端。
  char* p_append;
};

/**
 * leaf_sub_items_t
 *
 * The STAGE_RIGHT implementation for leaf node N0/N1/N2, implements staged
 * contract as an indexable container to index snap-gen to value_header_t.
 *
 * The layout of the contaner storing n sub-items:
 *
 * # <------------------------ container range -------------------------------> #
 * # <---------- sub-items ----------------> # <--- offsets ---------#          #
 * #<~># sub-items [2, n)                    #<~>| offsets [2, n)    #          #
 * #   # <- sub-item 1 -> # <- sub-item 0 -> #   |                   #          #
 * #...# snap-gen | value # snap-gen | value #...| offset1 | offset0 # num_keys #
 *                                           ^             ^         ^
 *                                           |             |         |
 *                               p_items_end +   p_offsets +         |
 *                                                        p_num_keys +
 */
// 叶节点用累计偏移定位变长项，每项低地址处是值，高地址处是键尾。
class leaf_sub_items_t {
 public:
  // should be enough to index all keys under 64 KiB node
  // 尾部计数以两个字节保存，表示本组键数。
  using num_keys_t = uint16_t;

  // TODO: remove if num_keys_t is aligned
  // 计数紧接其他变长内容，读取时不能假设自然对齐。
  struct num_keys_packed_t {
    // 原地插入和删除会改写这个计数。
    num_keys_t value;
  } __attribute__((packed));

  // 从范围右端依次定位计数、偏移表和变长数据区。
  leaf_sub_items_t(const container_range_t& _range)
      : node_size{_range.node_size} {
    // 节点大小限定这里可表示的字节范围。
    assert(is_valid_node_size(node_size));
    auto& range = _range.range;
    assert(range.p_start < range.p_end);
    // 右端回退一个计数字段后仍须有空间存放表和数据。
    auto _p_num_keys = range.p_end - sizeof(num_keys_t);
    assert(range.p_start < _p_num_keys);
    p_num_keys = reinterpret_cast<const num_keys_packed_t*>(_p_num_keys);
    // 只有非空组才能用末项下标定位表的左界。
    assert(keys());
    // 紧邻计数左侧的是第零项的累计偏移。
    auto _p_offsets = _p_num_keys - sizeof(node_offset_t);
    assert(range.p_start < _p_offsets);
    p_offsets = reinterpret_cast<const node_offset_packed_t*>(_p_offsets);
    // 最大下标的偏移槽起点同时是数据区的右端。
    p_items_end = reinterpret_cast<const char*>(&get_offset(keys() - 1));
    assert(range.p_start < p_items_end);
    // 最后一个累计偏移应恰好覆盖上层给出的全部数据。
    assert(range.p_start == p_start());
  }

  // 追加多个片段时按布局指针判断来源是否相同，不逐键比较。
  bool operator==(const leaf_sub_items_t& x) {
    return (p_num_keys == x.p_num_keys &&
            p_offsets == x.p_offsets &&
            p_items_end == x.p_items_end);
  }

  // 尾后下标对应全部数据的低地址边界。
  const char* p_start() const { return get_item_end(keys()); }

  // 从第零槽向低地址取出指定项的累计字节数。
  const node_offset_packed_t& get_offset(index_t index) const {
    // 偏移表没有尾后槽。
    assert(index < keys());
    return *(p_offsets - index);
  }

  // 计算指定项右端到数据区右端的距离，允许传入尾后下标。
  const node_offset_t get_offset_to_end(index_t index) const {
    assert(index <= keys());
    // 首项右端距离为零，其余项与前一项的左端相接。
    return index == 0 ? 0 : get_offset(index - 1).value;
  }

  // 本项累计长度包含本项自身，减去它得到值头起点。
  const char* get_item_start(index_t index) const {
    return p_items_end - get_offset(index).value;
  }

  // 只扣除逻辑前缀的数据长度，得到本项右侧开区间端点。
  const char* get_item_end(index_t index) const {
    return p_items_end - get_offset_to_end(index);
  }

  // container type system
  // 直接返回节点内的键尾引用。
  using key_get_type = const snap_gen_t&;
  // 偏移表让变长数据也支持按下标访问。
  static constexpr auto CONTAINER_TYPE = ContainerType::INDEXABLE;
  // 每次从节点尾部读取当前组的项数。
  num_keys_t keys() const { return p_num_keys->value; }
  // 从本项右端倒退一个键尾宽度取得排序键。
  key_get_type operator[](index_t index) const {
    assert(index < keys());
    // 先界定这一项，避免跨到相邻记录。
    auto pointer = get_item_end(index);
    assert(get_item_start(index) < pointer);
    pointer -= sizeof(snap_gen_t);
    // 键尾左侧必须还有存放值的空间。
    assert(get_item_start(index) < pointer);
    return *reinterpret_cast<const snap_gen_t*>(pointer);
  }
  // 估算保留前若干项时整个阶段的字节数。
  node_offset_t size_before(index_t index) const {
    assert(index <= keys());
    size_t ret;
    // 即使前缀为空，计算仍计入共享的计数字段。
    if (index == 0) {
      ret = sizeof(num_keys_t);
    } else {
      // 转为最后一个保留项的下标，合计计数、偏移表与数据。
      --index;
      ret = sizeof(num_keys_t) +
            (index + 1) * sizeof(node_offset_t) +
            get_offset(index).value;
    }
    // 返回节点内偏移前验证长度没有越界。
    assert(ret < node_size);
    return ret;
  }
  // 每个键值对额外占用一个偏移槽。
  node_offset_t size_overhead_at(index_t index) const { return sizeof(node_offset_t); }
  // 取出项首的值头，并核对其声明的分配长度。
  const value_header_t* get_p_value(index_t index) const {
    assert(index < keys());
    auto pointer = get_item_start(index);
    auto value = reinterpret_cast<const value_header_t*>(pointer);
    // 值头、载荷和键尾相加必须正好到达下一条边界。
    assert(pointer + value->allocation_size() + sizeof(snap_gen_t) ==
           get_item_end(index));
    return value;
  }
  // 将包含数据、偏移表和计数的完整范围写入增量定位信息。
  void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
    // 计数字段之后才是本阶段的右端。
    auto p_end = reinterpret_cast<const char*>(p_num_keys) +
                  sizeof(num_keys_t);
    // 以节点首址为基准记录起点，长度包含共享计数。
    int start_offset = p_start() - p_node_start;
    int stage_size = p_end - p_start();
    // 检查两个量均为正且范围没有触及节点末端。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert(start_offset + stage_size < (int)node_size);
    // 回放端依此顺序读取两个字节量。
    ceph::encode(static_cast<node_offset_t>(start_offset), encoded);
    ceph::encode(static_cast<node_offset_t>(stage_size), encoded);
  }

  // 从增量恢复叶子阶段的范围，实际键值取自当前节点。
  static leaf_sub_items_t decode(
      const char* p_node_start,
      extent_len_t node_size,
      ceph::bufferlist::const_iterator& delta) {
    // 先读相对起点，再读包含偏移表的总长度。
    node_offset_t start_offset;
    ceph::decode(start_offset, delta);
    node_offset_t stage_size;
    ceph::decode(stage_size, delta);
    // 重建范围前检查非空条件与节点边界。
    assert(start_offset > 0);
    assert(stage_size > 0);
    assert((unsigned)start_offset + stage_size < node_size);
    // 用当前基址恢复两端，构造时再核对累计偏移。
    return leaf_sub_items_t({{p_node_start + start_offset,
                              p_node_start + start_offset + stage_size},
                             node_size});
  }

  // 新建组只需额外计入一次键数。
  static node_offset_t header_size() { return sizeof(num_keys_t); }

  // 已有组每新增一项都要容纳值头及载荷、键尾和偏移槽。
  template <IsFullKey Key>
  static node_offset_t estimate_insert(
      const Key&, const value_config_t& value) {
    return value.allocation_size() + sizeof(snap_gen_t) + sizeof(node_offset_t);
  }

  // 插入并初始化新值，返回目标节点内的值头。
  template <IsFullKey Key>
  static const value_header_t* insert_at(
      NodeExtentMutable&, const leaf_sub_items_t&,
      const Key&, const value_config_t&,
      index_t index, node_offset_t size, const char* p_left_bound);

  // 保留非空逻辑前缀，返回数据和偏移表合计缩减的字节数。
  static node_offset_t trim_until(NodeExtentMutable&, leaf_sub_items_t&, index_t index);

  // 删除指定项并修正剩余偏移，返回上层需扣除的长度。
  static node_offset_t erase_at(
      NodeExtentMutable&, const leaf_sub_items_t&, index_t, const char*);

  // 按键的表示形式构造变长项追加器。
  template <KeyT KT>
  class Appender;

 private:
  // 整个节点的字节长度，用于范围检查。
  extent_len_t node_size;
  // 借用组尾的压紧计数，写入后可从原位置读到新值。
  const num_keys_packed_t* p_num_keys;
  // 偏移表的第零槽，后续槽沿低地址排列。
  const node_offset_packed_t* p_offsets;
  // 所有累计偏移的共同基址，表长改变后需重新定位。
  const char* p_items_end;
};

// 新建组时最多暂存三段操作，可容纳旧前缀、新项和旧后缀。
constexpr index_t APPENDER_LIMIT = 3u;

// 新建时先收集操作再统一排布，续写时直接合入整个来源组。
template <KeyT KT>
class leaf_sub_items_t::Appender {
  // 描述从同一个来源组借用的连续片段。
  struct range_items_t {
    // 片段首项在来源组中的逻辑下标。
    index_t from;
    // 连续项数，空片段不会入队。
    index_t items;
  };
  // 保存待初始化的新项，写入位置要等偏移表长度确定。
  struct kv_item_t {
    // 借用完整键直到收尾时提取键尾。
    const full_key_t<KT>* p_key;
    // 按值保留初始化值头和载荷所需的配置。
    value_config_t value_config;
  };
  // 同一操作序列可交替记录旧片段和单个新项。
  using var_t = std::variant<range_items_t, kv_item_t>;

 public:
  // 给出目标右端表示从空组开始排布。
  Appender(NodeExtentMutable* p_mut, char* p_append)
    : p_mut{p_mut}, p_append{p_append} {
  }
  // 给出非空目标视图表示在原有数据左侧续写。
  Appender(NodeExtentMutable* p_mut, const leaf_sub_items_t& sub_items)
    : p_mut{p_mut} , op_dst(sub_items) {
    assert(sub_items.keys());
  }

  // 新建时登记来源片段，续写时要求一次合入全部来源项。
  void append(const leaf_sub_items_t& src, index_t from, index_t items);
  // 暂存新键并借用调用方的输出指针变量，直到收尾才回填。
  void append(const full_key_t<KT>& key,
              const value_config_t& value, const value_header_t*& p_value) {
    // append from empty
    // 只有新建模式支持夹入新键。
    assert(p_append);
    // 只有一个输出位置，因此一批最多登记一个新值。
    assert(pp_value == nullptr);
    assert(cnt <= APPENDER_LIMIT);
    // 写入前调用方须保证仍有空槽，计数等于容量时已无可用下标。
    appends[cnt] = kv_item_t{&key, value};
    ++cnt;
    // 保存输出变量的地址，实际值头尚未写入。
    pp_value = &p_value;
  }
  // 完成布局并返回整个组的低地址边界。
  char* wrap();

 private:
  // 借用目标节点以执行移位、复制和值初始化。
  NodeExtentMutable* p_mut;
  // append from empty
  // 所有旧片段共用的来源视图，只有新键时可为空。
  std::optional<leaf_sub_items_t> op_src;
  // 指向调用方的值头指针变量，未登记新键时为空。
  const value_header_t** pp_value = nullptr;
  // 新建组的右端，续写模式保持为空。
  char* p_append = nullptr;
  // 按最终逻辑顺序保存操作，每个片段只占一个槽。
  var_t appends[APPENDER_LIMIT];
  // 已登记的操作数，区别于最终键数。
  index_t cnt = 0;
  // append from existing
  // 续写前的目标布局，存在时走整组追加路径。
  std::optional<leaf_sub_items_t> op_dst;
  // 整组复制完成后记录的新左界，兼作已追加标志。
  char* p_appended = nullptr;
};

// 用节点类型在编译期选择末级容器。
template <node_type_t> struct _sub_items_t;
// 内部节点的键尾映射到子节点逻辑地址。
template<> struct _sub_items_t<node_type_t::INTERNAL> { using type = internal_sub_items_t; };
// 叶节点的键尾映射到变长值。
template<> struct _sub_items_t<node_type_t::LEAF> { using type = leaf_sub_items_t; };
// 供阶段参数统一引用所选容器。
template <node_type_t NODE_TYPE>
using sub_items_t = typename _sub_items_t<NODE_TYPE>::type;

}
