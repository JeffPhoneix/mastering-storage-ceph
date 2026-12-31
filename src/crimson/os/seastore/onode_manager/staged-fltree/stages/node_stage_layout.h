// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "key_layout.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_types.h"

namespace crimson::os::seastore::onode {

class NodeExtentMutable;

// 所有布局共用节点开头的类型位和层号。
struct node_header_t {
  // 首字节中六位用于字段类型，枚举范围必须可表示。
  static constexpr unsigned FIELD_TYPE_BITS = 6u;
  static_assert(static_cast<uint8_t>(field_type_t::_MAX) <= 1u << FIELD_TYPE_BITS);
  // 一位区分叶节点和内部节点。
  static constexpr unsigned NODE_TYPE_BITS = 1u;
  // 另一位标记是否位于本层末尾。
  static constexpr unsigned B_LEVEL_TAIL_BITS = 1u;
  // 三个位域共享一个无符号字节。
  using bits_t = uint8_t;

  // 空构造不会填充头部，创建新节点须显式初始化。
  node_header_t() {}
  // 读取布局前先排除保留编码及超出枚举范围的值。
  std::optional<field_type_t> get_field_type() const {
    if (field_type >= FIELD_TYPE_MAGIC &&
        field_type < static_cast<uint8_t>(field_type_t::_MAX)) {
      // 合法编号才可用于选择节点字段类型。
      return static_cast<field_type_t>(field_type);
    } else {
      // 无法识别时返回空值，交由读取方判断。
      return std::nullopt;
    }
  }
  // 从单独的类型位恢复节点角色。
  node_type_t get_node_type() const {
    return static_cast<node_type_t>(node_type);
  }
  // 从标志位读取层尾身份，不能根据键数推断。
  bool get_is_level_tail() const {
    return is_level_tail;
  }

  // 将布局、节点角色、层尾标志和层号一并写入新节点。
  static void bootstrap_extent(
      NodeExtentMutable&, field_type_t, node_type_t, bool, level_t);

  // 更新既有头部中的层尾位，不负责搬移子地址。
  static void update_is_level_tail(NodeExtentMutable&, const node_header_t&, bool);

  // 用布局编号选择 N0 至 N3 的键组织方式。
  bits_t field_type : FIELD_TYPE_BITS;
  // 解释值时据此选择子节点地址或叶值。
  bits_t node_type : NODE_TYPE_BITS;
  // 内部节点置位时多保存一个无键的子地址。
  bits_t is_level_tail : B_LEVEL_TAIL_BITS;
  // 编译期核对三段位宽恰好填满一个字节。
  static_assert(sizeof(bits_t) * 8 ==
                FIELD_TYPE_BITS + NODE_TYPE_BITS + B_LEVEL_TAIL_BITS);
  // 从叶层零开始向上递增的树层号。
  level_t level;

 private:
  // 写入前将强类型布局编号转换成位域底层类型。
  void set_field_type(field_type_t type) {
    field_type = static_cast<uint8_t>(type);
  }
  // 以节点种类枚举值填充角色位。
  void set_node_type(node_type_t type) {
    node_type = static_cast<uint8_t>(type);
  }
  // 把布尔值压成零或一，避免覆盖相邻位域。
  void set_is_level_tail(bool value) {
    is_level_tail = static_cast<uint8_t>(value);
  }
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const node_header_t& header) {
  auto field_type = header.get_field_type();
  if (field_type.has_value()) {
    os << "header" << header.get_node_type() << *field_type
       << "(is_level_tail=" << header.get_is_level_tail()
       << ", level=" << (unsigned)header.level << ")";
  } else {
    os << "header(INVALID)";
  }
  return os;
}

// 一个定长槽把本层键与右侧变长区的起点配对。
template <typename FixedKeyType, field_type_t _FIELD_TYPE>
struct _slot_t {
  // 固定键的类型决定槽内首段的宽度。
  using key_t = FixedKeyType;
  // 将槽所属的布局编号传递给节点模板。
  static constexpr field_type_t FIELD_TYPE = _FIELD_TYPE;
  // 扣除键本体后剩下的是定位右部所用的开销。
  static constexpr node_offset_t OVERHEAD = sizeof(_slot_t) - sizeof(key_t);

  // 查找时直接比较槽内紧凑键。
  key_t key;
  // 从节点起点到对应右部内容起点的字节距离。
  node_offset_t right_offset;
} __attribute__((packed));
// N0 从分片、池和反位序哈希开始区分对象。
using slot_0_t = _slot_t<shard_pool_crush_t, field_type_t::N0>;
// N1 的固定槽只保留哈希。
using slot_1_t = _slot_t<crush_t, field_type_t::N1>;
// N3 叶槽以快照和代次定位叶值。
using slot_3_t = _slot_t<snap_gen_t, field_type_t::N3>;

// 用节点内偏移描述左闭右开的字节区间。
struct node_range_t {
  // 低地址端包含在区间内。
  extent_len_t start;
  // 排他上界可等于整个节点的长度。
  extent_len_t end;
};

// 将紧凑字段对象的首地址作为所有节点内偏移的基址。
template <typename FieldType>
const char* fields_start(const FieldType& node) {
  return reinterpret_cast<const char*>(&node);
}

// 计算仅计入前面若干项时两侧之间的剩余范围。
template <node_type_t NODE_TYPE, typename FieldType>
node_range_t fields_free_range_before(
    const FieldType& node, index_t index, extent_len_t node_size) {
  // 取全部键时才得到当前实际空闲区。
  assert(index <= node.num_keys);
  // 左端越过已计入的槽表部分，具体算法由布局提供。
  extent_len_t offset_start = node.get_key_start_offset(index, node_size);
  // 右端取逆序内容区在该下标处的边界。
  extent_len_t offset_end = node.get_item_end_offset(index, node_size);
  // 叶节点没有额外子地址。
  if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
    // 层尾内部节点计完全部键后还要扣掉最右子地址。
    if (node.is_level_tail() && index == node.num_keys) {
      offset_end -= sizeof(laddr_t);
    }
  }
  // 两侧可以恰好相接，但不能交叉。
  assert(offset_start <= offset_end);
  assert(offset_end - offset_start < node_size);
  return {offset_start, offset_end};
}

/**
 * _node_fields_013_t (node_fields_0_t, node_fields_1_t, leaf_fields_3_t
 *
 * The STAGE_LEFT layout implementation for node N0/N1, or the STAGE_RIGHT
 * layout implementation for leaf node N3.
 *
 * The node layout storing n slots:
 *
 * # <----------------------------- node range --------------------------------------> #
 * #                                                 #<~># free space                  #
 * # <----- left part -----------------------------> # <~# <----- right slots -------> #
 * #               # <---- left slots -------------> #~> #                             #
 * #               #                slots [2, n) |<~>#   #<~>| right slots [2, n)      #
 * #               # <- slot 0 -> | <- slot 1 -> |   #   #   | <-- s1 --> | <-- s0 --> #
 * #               #              |              |   #   #   |            |            #
 * #        | num_ #     | right  |     | right  |   #   #   | next-stage | next-stage #
 * # header | keys # key | offset | key | offset |   #   #   | container  | container  #
 * #        |      # 0   | 0      | 1   | 1      |...#...#...| or onode 1 | or onode 0 #
 *                           |              |                ^            ^
 *                           |              |                |            |
 *                           |              +----------------+            |
 *                           +--------------------------------------------+
 */
// N0、N1 和 N3 叶节点共用左侧定长槽与右侧逆序数据的布局。
template <typename SlotType>
struct _node_fields_013_t {
  // should be enough to index all keys under 64 KiB node
  // 键数以项为单位，宽度独立于节点字节长度。
  using num_keys_t = uint16_t;
  // 由槽定义实际保存的固定键片段。
  using key_t = typename SlotType::key_t;
  // 读取时借用槽内键，槽表移位后需重新定位。
  using key_get_type = const key_t&;
  // 写接口以当前特化类型接收同布局节点。
  using me_t = _node_fields_013_t<SlotType>;
  // 槽类型决定本层按哪段键检索。
  static constexpr field_type_t FIELD_TYPE = SlotType::FIELD_TYPE;
  // 首槽之前依次为公共头和有效键数。
  static constexpr node_offset_t HEADER_SIZE =
    sizeof(node_header_t) + sizeof(num_keys_t);
  // 每项额外成本取自槽中的非键部分。
  static constexpr node_offset_t ITEM_OVERHEAD = SlotType::OVERHEAD;

  // 从公共头判断是否需要为末子地址留位。
  bool is_level_tail() const { return header.get_is_level_tail(); }
  // 两侧共享中间空隙，容量按整个节点字节数计算。
  extent_len_t total_size(extent_len_t node_size) const {
    return node_size;
  }
  // 只有真实槽允许解引用，尾后下标仅用于求边界。
  key_get_type get_key(
      index_t index, extent_len_t node_size) const {
    assert(index < num_keys);
    return slots[index].key;
  }
  // 以头长加定长槽步幅定位，允许取已用槽表的右端。
  node_offset_t get_key_start_offset(
      index_t index, extent_len_t node_size) const {
    assert(index <= num_keys);
    auto offset = HEADER_SIZE + sizeof(SlotType) * index;
    assert(offset < node_size);
    return offset;
  }
  // 右部起点随内容长度变化，必须读取当前槽的偏移。
  node_offset_t get_item_start_offset(
      index_t index, extent_len_t node_size) const {
    assert(index < num_keys);
    auto offset = slots[index].right_offset;
    assert(offset < node_size);
    return offset;
  }
  // 返回偏移字段本身的位置，供裁剪时原地改写。
  const void* p_offset(index_t index) const {
    assert(index < num_keys);
    return &slots[index].right_offset;
  }
  // 第零项止于节点末端，其余项止于前一项起点。
  extent_len_t get_item_end_offset(
      index_t index, extent_len_t node_size) const {
    return index == 0 ? node_size
                      : get_item_start_offset(index - 1, node_size);
  }
  // 用左右边界之差计算保留指定前缀时的剩余字节数。
  template <node_type_t NODE_TYPE>
  node_offset_t free_size_before(
      index_t index, extent_len_t node_size) const {
    auto range = fields_free_range_before<NODE_TYPE>(*this, index, node_size);
    return range.end - range.start;
  }

  // 每个新键固定增加一个左槽，右部另行估算。
  static node_offset_t estimate_insert_one() { return sizeof(SlotType); }
  // 插入新槽并预调受影响的右部偏移。
  template <IsFullKey Key>
  static void insert_at(
      NodeExtentMutable&, const Key& key,
      const me_t& node, index_t index, node_offset_t size_right);
  // 同时收拢左右两侧，返回右部减少的字节数。
  static node_offset_t erase_at(NodeExtentMutable&, const me_t&, index_t, const char*);
  // 下级大小变化时修正从指定下标开始的全部偏移。
  static void update_size_at(
      NodeExtentMutable&, const me_t& node, index_t index, int change);
  // 写入固定键后让游标停在同槽的偏移位置。
  static void append_key(
      NodeExtentMutable&, const key_t& key, char*& p_append);
  // 完整键先裁出当前布局需要的片段，再复用定长写法。
  template <IsFullKey Key>
  static void append_key(
      NodeExtentMutable& mut, const Key& key, char*& p_append) {
    append_key(mut, key_t::from_key(key), p_append);
  }
  // 追加节点内偏移并结束当前槽。
  static void append_offset(
      NodeExtentMutable& mut, node_offset_t offset_to_right, char*& p_append);

  // 公共头必须位于节点基址。
  node_header_t header;
  // 仅前面这些槽有效，空节点从零开始。
  num_keys_t num_keys = 0u;
  // 定长槽组成的表向高地址扩展，不能越过逆向增长的数据区。
  SlotType slots[];
} __attribute__((packed));
// 用复合前缀槽实例化 N0 的双向布局。
using node_fields_0_t = _node_fields_013_t<slot_0_t>;
// 用单个哈希槽实例化 N1 的双向布局。
using node_fields_1_t = _node_fields_013_t<slot_1_t>;

/**
 * node_fields_2_t
 *
 * The STAGE_STRING layout implementation for node N2.
 *
 * The node layout storing n slots:
 *
 * # <--------------------------------- node range ----------------------------------------> #
 * #                                     #<~># free space                                    #
 * # <------- left part ---------------> # <~# <--------- right slots ---------------------> #
 * #               # <---- offsets ----> #~> #<~>| slots [2, n)                              #
 * #               #  offsets [2, n) |<~>#   #   | <----- slot 1 ----> | <----- slot 0 ----> #
 * #               #                 |   #   #   |                     |                     #
 * #        | num_ # offset | offset |   #   #   | next-stage | ns-oid | next-stage | ns-oid #
 * # header | keys # 0      | 1      |...#...#...| container1 | 1      | container0 | 0      #
 *                     |        |                ^                     ^
 *                     |        |                |                     |
 *                     |        +----------------+                     |
 *                     +-----------------------------------------------+
 */
// N2 把字符串放入右部，左侧通过偏移表直接索引。
struct node_fields_2_t {
  // should be enough to index all keys under 64 KiB node
  // 记录有效偏移的个数。
  using num_keys_t = uint16_t;
  // 键由右部连续编码的两个字符串组成。
  using key_t = ns_oid_view_t;
  // 现场解析出的视图按值返回，底层字节仍由节点持有。
  using key_get_type = key_t;
  // N2 从字符串阶段开始索引。
  static constexpr field_type_t FIELD_TYPE = field_type_t::N2;
  // 固定头不包含后续偏移表。
  static constexpr node_offset_t HEADER_SIZE =
    sizeof(node_header_t) + sizeof(num_keys_t);
  // 每项左侧仅占一个偏移字段。
  static constexpr node_offset_t ITEM_OVERHEAD = sizeof(node_offset_t);

  // 层尾判断仍由公共头提供。
  bool is_level_tail() const { return header.get_is_level_tail(); }
  // 整个节点都参与左右两端的空间核算。
  extent_len_t total_size(extent_len_t node_size) const {
    return node_size;
  }
  // 读取指定项右端的字符串对，无需先遍历其他字符串。
  key_get_type get_key(
      index_t index, extent_len_t node_size) const {
    assert(index < num_keys);
    // 先由前一项起点确定本项结束偏移。
    auto item_end_offset = get_item_end_offset(index, node_size);
    const char* p_start = fields_start(*this);
    // 用节点基址恢复绝对地址并逆向解析。
    return key_t(p_start + item_end_offset);
  }
  // 此实现返回整个偏移表的末端，传入下标只参与范围检查。
  node_offset_t get_key_start_offset(
      index_t index, extent_len_t node_size) const {
    assert(index <= num_keys);
    // 这里乘的是有效键总数，不能据此区分两个不同的合法下标。
    auto offset = HEADER_SIZE + sizeof(node_offset_t) * num_keys;
    assert(offset < node_size);
    return offset;
  }
  // 从偏移数组取出该项下级容器的低地址端。
  node_offset_t get_item_start_offset(
      index_t index, extent_len_t node_size) const {
    assert(index < num_keys);
    auto offset = offsets[index];
    assert(offset < node_size);
    return offset;
  }
  // 直接定位表内字段以供裁剪回写。
  const void* p_offset(index_t index) const {
    assert(index < num_keys);
    return &offsets[index];
  }
  // 右部依下标反向紧排，首项以节点末端为界。
  extent_len_t get_item_end_offset(
      index_t index, extent_len_t node_size) const {
    return index == 0 ? node_size
                      : get_item_start_offset(index - 1, node_size);
  }
  // 复用双向区间计算，左界取本实现给出的偏移表末端。
  template <node_type_t NODE_TYPE>
  node_offset_t free_size_before(
      index_t index, extent_len_t node_size) const {
    auto range = fields_free_range_before<NODE_TYPE>(*this, index, node_size);
    return range.end - range.start;
  }

  // 固定开销之外还需由节点层加上变长字符串。
  static node_offset_t estimate_insert_one() { return sizeof(node_offset_t); }
  // 当前未实现 N2 原地插入，调用会终止。
  template <IsFullKey Key>
  static void insert_at(
      NodeExtentMutable& mut, const Key& key,
      const node_fields_2_t& node, index_t index, node_offset_t size_right) {
    ceph_abort_msg("not implemented");
  }
  // N2 尚无随下级大小变化批量更新偏移的实现。
  static void update_size_at(
      NodeExtentMutable& mut, const node_fields_2_t& node, index_t index, int change) {
    ceph_abort_msg("not implemented");
  }
  // 将已有字符串对从右向左写入目标节点。
  static void append_key(
      NodeExtentMutable& mut, const key_t& key, char*& p_append) {
    ns_oid_view_t::append(mut, key, p_append);
  }
  // 新对象从完整键中取出命名空间和对象名。
  template <IsFullKey Key>
  static void append_key(
      NodeExtentMutable& mut, const Key& key, char*& p_append) {
    ns_oid_view_t::append(mut, key, p_append);
  }
  // 左表追加的偏移指向右部下级数据起点。
  static void append_offset(
      NodeExtentMutable& mut, node_offset_t offset_to_right, char*& p_append);

  // 节点头指明字符串索引布局。
  node_header_t header;
  // 当前可寻址的字符串组数。
  num_keys_t num_keys = 0u;
  // 每项一个节点相对偏移，按逻辑下标正向排列。
  node_offset_t offsets[];
} __attribute__((packed));

/**
 * internal_fields_3_t
 *
 * The STAGE_RIGHT layout implementation for N2.
 *
 * The node layout storing 3 children:
 *
 * # <---------------- node range ---------------------------> #
 * #               # <-- keys ---> # <---- laddrs -----------> #
 * #  free space:  #           |<~>#                       |<~>#
 * #               #           |   #                       |   #
 * #        | num_ # key | key |   # laddr | laddr | laddr |   #
 * # header | keys # 0   | 1   |...# 0     | 1     | 2     |...#
 */
// 内部 N3 将定长版本键和子地址分为两个正向数组。
struct internal_fields_3_t {
  // 直接借用节点中的快照和代次组合。
  using key_get_type = const snap_gen_t&;
  // should be enough to index all keys under 64 KiB node
  // 只统计显式键，层尾附加子地址没有对应键。
  using num_keys_t = uint16_t;
  // N3 在版本阶段结束查找。
  static constexpr field_type_t FIELD_TYPE = field_type_t::N3;
  // 键数组紧跟公共头及计数。
  static constexpr node_offset_t HEADER_SIZE =
    sizeof(node_header_t) + sizeof(num_keys_t);
  // 一对版本键和子地址共同占用的字节数。
  static constexpr node_offset_t ITEM_SIZE =
    sizeof(snap_gen_t) + sizeof(laddr_t);
  // 定长数组按下标访问，无逐项偏移开销。
  static constexpr node_offset_t ITEM_OVERHEAD = 0u;

  // 层尾标志决定地址数是否比键数多一。
  bool is_level_tail() const { return header.get_is_level_tail(); }
  // 计算可用容量时先剔除层尾无法配对的键位。
  extent_len_t total_size(extent_len_t node_size) const {
    // 末地址占用一对中的地址位置，相应的键位置不能再用。
    if (is_level_tail()) {
      return node_size - sizeof(snap_gen_t);
    } else {
      return node_size;
    }
  }
  // 只能读取有显式版本键的下标。
  key_get_type get_key(
      index_t index, extent_len_t node_size) const {
    assert(index < num_keys);
    return keys[index];
  }
  // 内部节点按已计入的键地址对数折算剩余容量。
  template <node_type_t NODE_TYPE>
  std::enable_if_t<NODE_TYPE == node_type_t::INTERNAL, node_offset_t>
  free_size_before(index_t index, extent_len_t node_size) const {
    assert(index <= num_keys);
    // 键数不能超过扣除尾部预留后的配对上限。
    assert(num_keys <= get_max_num_keys(node_size));
    // 从可用总量扣掉节点头及前面完整的键地址对。
    extent_len_t free = total_size(node_size) - HEADER_SIZE -
                        index * ITEM_SIZE;
    // 统计到层尾最后一个键之后还需单扣无键地址。
    if (is_level_tail() && index == num_keys) {
      free -= sizeof(laddr_t);
    }
    return free;
  }

  // 返回指定子节点地址，只有层尾允许下标等于键数。
  const laddr_packed_t* get_p_child_addr(
      index_t index, extent_len_t node_size) const {
#ifndef NDEBUG
    if (is_level_tail()) {
      assert(index <= num_keys);
    } else {
      assert(index < num_keys);
    }
#endif
    // 地址数组起点由最大键容量决定，增减有效键数不会移动它。
    auto p_addrs = reinterpret_cast<const laddr_packed_t*>(
        &keys[get_num_keys_limit(node_size)]);
    // 紧凑地址指针按元素步进，调用方传入的是下标。
    auto ret = p_addrs + index;
    assert((const char*)ret < fields_start(*this) + node_size);
    return ret;
  }

  // 每增加一个显式键还要为配对地址留出空间。
  static node_offset_t estimate_insert_one() { return ITEM_SIZE; }

  // 内部 N3 未实现按指定位置插入键地址对。
  template <IsFullKey Key>
  static void insert_at(
      NodeExtentMutable& mut, const Key& key,
      const internal_fields_3_t& node,
      index_t index, node_offset_t size_right) {
    ceph_abort_msg("not implemented");
  }
  // 该定长布局未提供调整下级变长区的入口实现。
  static void update_size_at(
      NodeExtentMutable& mut, const internal_fields_3_t& node,
      index_t index, int change) {
    ceph_abort_msg("not implemented");
  }

  // 公共头保存层尾状态及内部节点层号。
  node_header_t header;
  // 有效键数从零开始，不能用于推算地址数组基址。
  num_keys_t num_keys = 0u;
  // 键区按最大容量预留，之后才是子节点地址区。
  snap_gen_t keys[];

 private:
  // 层尾保留一个地址后，可存的显式键相应少一个。
  num_keys_t get_max_num_keys(extent_len_t node_size) const {
    auto num_limit = get_num_keys_limit(node_size);
    return (is_level_tail() ? num_limit - 1 : num_limit);
  }
  // 去掉头部后按完整键地址对向下取整，余数不足以再放一对。
  static num_keys_t get_num_keys_limit(extent_len_t node_size) {
    return (node_size - HEADER_SIZE) / ITEM_SIZE;
  }
} __attribute__((packed));

// N3 叶值长度可变，仍使用带右部偏移的槽。
using leaf_fields_3_t = _node_fields_013_t<slot_3_t>;

}
