// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <ostream>

#include "fwd.h"

namespace crimson::os::seastore::onode {

// 节点头的字段布局编号从此值起算，与从零开始的数组下标不同。
constexpr uint8_t FIELD_TYPE_MAGIC = 0x25;
// 布局决定节点实际存放的首段键，加载和重放必须一致。
enum class field_type_t : uint8_t {
  // 首段同时保存分片、池和哈希。
  N0 = FIELD_TYPE_MAGIC,
  // 从哈希段开始，省去共同的分片和池。
  N1,
  // 首段改为变长的命名空间和对象名。
  N2,
  // 只保留快照和代次这一段键。
  N3,
  // 排他上界，不能用来创建节点。
  _MAX
};
// 将有效布局编码转换成从零起算的编号。
inline uint8_t to_unsigned(field_type_t type) {
  auto value = static_cast<uint8_t>(type);
  // 先排除魔数以下和越过最后一种布局的编码。
  assert(value >= FIELD_TYPE_MAGIC);
  assert(value < static_cast<uint8_t>(field_type_t::_MAX));
  return value - FIELD_TYPE_MAGIC;
}
inline std::ostream& operator<<(std::ostream &os, field_type_t type) {
  const char* const names[] = {"0", "1", "2", "3"};
  auto index = to_unsigned(type);
  os << names[index];
  return os;
}

// 节点角色决定槽内的值按载荷头还是子地址解释。
enum class node_type_t : uint8_t {
  // 叶节点位于第零层，保存对象值。
  LEAF = 0,
  // 内部节点通过逻辑地址指向下一层。
  INTERNAL
};
inline std::ostream& operator<<(std::ostream &os, const node_type_t& type) {
  const char* const names[] = {"L", "I"};
  auto index = static_cast<uint8_t>(type);
  assert(index <= 1u);
  os << names[index];
  return os;
}

// 紧凑地址槽直接嵌入节点字节布局。
struct laddr_packed_t {
  // 按小端格式保存子节点逻辑地址。
  laddr_le_t value;
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const laddr_packed_t& laddr) {
  return os << "laddr_packed(" << laddr_t(laddr.value) << ")";
}

// 负数区分末尾与相等，非负数指出首次小于候选键的字段组。
using match_stat_t = int8_t;
constexpr match_stat_t MSTAT_END = -2; // index is search_position_t::end()
constexpr match_stat_t MSTAT_EQ  = -1; // key == index
constexpr match_stat_t MSTAT_LT0 =  0; // key == index [pool/shard crush ns/oid]; key < index [snap/gen]
constexpr match_stat_t MSTAT_LT1 =  1; // key == index [pool/shard crush]; key < index [ns/oid]
constexpr match_stat_t MSTAT_LT2 =  2; // key < index [pool/shard crush ns/oid] ||
                                       // key == index [pool/shard]; key < index [crush]
constexpr match_stat_t MSTAT_LT3 =  3; // key < index [pool/shard]
// 匹配状态下界包含越过最大键的结果。
constexpr match_stat_t MSTAT_MIN = MSTAT_END;
// 上界对应最外层分片或池已经不同。
constexpr match_stat_t MSTAT_MAX = MSTAT_LT3;

// 每条节点增量先写一个操作码，重放据此确定随后字段的格式。
enum class node_delta_op_t : uint8_t {
  // 在已有布局按记录的位置插入键值。
  INSERT,
  // 只截短原节点，右半部由新节点承接。
  SPLIT,
  // 截短后还要在保留的左半部插入新键。
  SPLIT_INSERT,
  // 按节点内偏移改写子节点地址槽。
  UPDATE_CHILD_ADDR,
  // 按分阶段位置删除，也可指定内部节点的尾指针。
  ERASE,
  // 将当前节点改为该层最右节点。
  MAKE_TAIL,
  // 保留独立操作码，将后续载荷增量交给值类型解释。
  SUBOP_UPDATE_VALUE = 0xff,
};

/** nextent_state_t
 *
 * The possible states of tree node extent(NodeExtentAccessorT).
 *
 * State transition implies the following capabilities is changed:
 * - mutability is changed;
 * - whether to record;
 * - memory has been copied;
 *
 * load()----+
 *           |
 * alloc()   v
 *  |        +--> [READ_ONLY] ---------+
 *  |        |         |               |
 *  |        |   prepare_mutate()      |
 *  |        |         |               |
 *  |        v         v               v
 *  |        +--> [MUTATION_PENDING]---+
 *  |        |                         |
 *  |        |                     rebuild()
 *  |        |                         |
 *  |        v                         v
 *  +------->+--> [FRESH] <------------+
 *
 * Note that NodeExtentAccessorT might still be MUTATION_PENDING/FRESH while
 * the internal extent has become DIRTY after the transaction submission is
 * started while nodes destruction and validation has not been completed yet.
 */
// 访问器保存取得写权限时的状态，提交期间不能按缓存状态反推记录方式。
enum class nextent_state_t : uint8_t {
  // 既有稳定版本在首次写入前需要取得事务副本。
  READ_ONLY = 0,       // requires mutate for recording
                       //   CLEAN/DIRTY
  // 修改副本时必须保留可按顺序重放的操作。
  MUTATION_PENDING,    // can mutate, needs recording
                       //   MUTATION_PENDING
  // 新分配或重建的节点以完整内容交付，无需逐项编码。
  FRESH,               // can mutate, no recording
                       //   INITIAL_WRITE_PENDING
};

}

template <> struct fmt::formatter<crimson::os::seastore::onode::node_delta_op_t>
  : fmt::formatter<std::string_view> {
  using node_delta_op_t =  crimson::os::seastore::onode::node_delta_op_t;
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(node_delta_op_t op, FormatContext& ctx) const {
    std::string_view name = "unknown";
    switch (op) {
    case node_delta_op_t::INSERT:
      name = "insert";
      break;
    case node_delta_op_t::SPLIT:
      name = "split";
      break;
    case node_delta_op_t::SPLIT_INSERT:
      name = "split_insert";
      break;
    case node_delta_op_t::UPDATE_CHILD_ADDR:
      name = "update_child_addr";
      break;
    case node_delta_op_t::ERASE:
      name = "erase";
      break;
    case node_delta_op_t::MAKE_TAIL:
      name = "make_tail";
      break;
    case node_delta_op_t::SUBOP_UPDATE_VALUE:
      name = "subop_update_value";
      break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};
