// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <ostream>
#include <string>

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"

namespace crimson::os::seastore::onode {

// 沿用事务冲突可中断的错误通道，树操作本身不在此重试。
using eagain_iertr = base_iertr;
// 默认只通知完成，需要结果时由模板参数指定返回值类型。
template <class ValueT=void>
using eagain_ifuture = eagain_iertr::future<ValueT>;

// 树操作借用调用方事务，以同一视图访问各层节点。
using crimson::os::seastore::Transaction;
// 需要持有事务时使用事务层定义的引用类型。
using crimson::os::seastore::TransactionRef;
// 树根和子节点用逻辑地址定位，物理位置由下层映射。
using crimson::os::seastore::laddr_t;
// 逻辑地址范围的下界，与表示缺失的空地址分开。
using crimson::os::seastore::L_ADDR_MIN;
// 表示尚未指向有效区间的地址，例如空树根。
using crimson::os::seastore::L_ADDR_NULL;
// 以字节表示整个区间的长度，能容纳完整的最大节点。
using crimson::os::seastore::extent_len_t;

// 节点增量记录器按操作顺序保存结构修改和值修改。
class DeltaRecorder;
// 节点区间承载树节点的缓存字节和事务状态。
class NodeExtent;
// 节点管理器衔接树操作与区间读取、分配和退役。
class NodeExtentManager;
// 按后端读隔离方式跟踪可复用的根节点实例。
class RootNodeTracker;
// 由具体值类型提供布局配置和增量记录器构造方式。
struct ValueBuilder;
// 节点增量记录器由持有方独占，转交时移动所有权。
using DeltaRecorderURef = std::unique_ptr<DeltaRecorder>;
// 通过缓存区间引用保持节点存活，允许多个访问者引用同一区间。
using NodeExtentRef = crimson::os::seastore::TCachedExtentRef<NodeExtent>;
// 每棵树独占为其创建的节点管理器。
using NodeExtentManagerURef = std::unique_ptr<NodeExtentManager>;
// 根跟踪器随所属树销毁。
using RootNodeTrackerURef = std::unique_ptr<RootNodeTracker>;
// 将一次树操作需要的三个借用引用一起向下传递，复制上下文不延长其生命周期。
struct context_t {
  // 通过该管理器访问当前树的根和节点区间。
  NodeExtentManager& nm;
  // 只读借用树的值构造策略，确保叶值类型与树配置一致。
  const ValueBuilder& vb;
  // 各层读写共享同一事务，不能在递归过程中切换视图。
  Transaction& t;
};

// 叶节点实现按键定位对象值。
class LeafNodeImpl;
// 内部节点实现按分隔键选择子节点。
class InternalNodeImpl;
// 公共节点接口屏蔽不同字段布局的具体实现。
class NodeImpl;
// 叶节点独占其具体布局实现。
using LeafNodeImplURef = std::unique_ptr<LeafNodeImpl>;
// 内部节点独占维护子节点地址的布局实现。
using InternalNodeImplURef = std::unique_ptr<InternalNodeImpl>;
// 尚未区分节点种类时以公共接口持有实现。
using NodeImplURef = std::unique_ptr<NodeImpl>;

// 叶节点层号为零，每向根方向上一层加一。
using level_t = uint8_t;
// 根分裂增高前须检查此上限，防止层号回绕。
constexpr auto MAX_LEVEL = std::numeric_limits<level_t>::max();

// a type only to index within a node, 32 bits should be enough
// 索引标识节点内某一阶段的项次，不能用作字节偏移。
using index_t = uint32_t;
// 最大编码表示结束位置，不指向可读项。
constexpr auto INDEX_END = std::numeric_limits<index_t>::max();
// 用保留编码表示末项，需结合当前阶段的项数解析。
constexpr auto INDEX_LAST = INDEX_END - 0x4;
// 以保留区下界构造范围上界，避免与实际项次混用。
constexpr auto INDEX_UPPER_BOUND = INDEX_END - 0x8;
// 只排除保留编码，是否小于当前项数仍须另行判断。
inline bool is_valid_index(index_t index) { return index < INDEX_UPPER_BOUND; }

// we support up to 64 KiB tree nodes
// 节点内字节偏移从零开始，十六位可定位最后一个字节。
using node_offset_t = uint16_t;
// 节点大小按 4 KiB 对齐。
constexpr node_offset_t DISK_BLOCK_SIZE = 1u << 12;
// 先扩宽再加一，最大长度比最后一个可表示的偏移大一字节。
constexpr auto MAX_NODE_SIZE =
    (extent_len_t)std::numeric_limits<node_offset_t>::max() + 1;
// 校验节点字节数非零、不超过 64 KiB 且为整块大小。
inline bool is_valid_node_size(extent_len_t node_size) {
  return (node_size > 0 &&
          node_size <= MAX_NODE_SIZE &&
          node_size % DISK_BLOCK_SIZE == 0);
}

// 变长字符串以十六位记录字节数，高端编码还用于表示键的上下界。
using string_size_t = uint16_t;

// 二分定位只区分精确命中和未命中，未命中仍可返回插入位置。
enum class MatchKindBS : int8_t { NE = -1, EQ = 0 };

// 分阶段比较保留大小方向，以便决定是否继续比较下一段键。
enum class MatchKindCMP : int8_t { LT = -1, EQ = 0, GT };
// 将任意整数比较结果按符号归一化，不能假定只会返回正负一。
inline MatchKindCMP toMatchKindCMP(int value) {
  // 正数表示左侧键排在右侧之后。
  if (value > 0) {
    return MatchKindCMP::GT;
  // 负数表示左侧键排在右侧之前。
  } else if (value < 0) {
    return MatchKindCMP::LT;
  // 零表示本次比较相等。
  } else {
    return MatchKindCMP::EQ;
  }
}
// 对有序字段直接做三向比较，避免用无符号差值判断方向。
template <typename Type>
MatchKindCMP toMatchKindCMP(const Type& l, const Type& r) {
  // 左值较大时保留大于方向。
  if (l > r) {
    return MatchKindCMP::GT;
  // 左值较小时保留小于方向。
  } else if (l < r) {
    return MatchKindCMP::LT;
  // 两个方向的严格比较均不成立时按相等处理。
  } else {
    return MatchKindCMP::EQ;
  }
}

// 字符串视图按内容和长度比较，再将结果转换为统一方向。
inline MatchKindCMP toMatchKindCMP(
    std::string_view l, std::string_view r) {
  return toMatchKindCMP(l.compare(r));
}

// 交换比较两侧时复用原结果，省去重新读取键字段。
inline MatchKindCMP reverse(MatchKindCMP cmp) {
  // 原左侧较小，换序后较大。
  if (cmp == MatchKindCMP::LT) {
    return MatchKindCMP::GT;
  // 原左侧较大，换序后较小。
  } else if (cmp == MatchKindCMP::GT) {
    return MatchKindCMP::LT;
  // 相等关系不随顺序改变。
  } else {
    return cmp;
  }
}

struct tree_stats_t {
  size_t size_persistent_leaf = 0;
  size_t size_persistent_internal = 0;
  size_t size_filled_leaf = 0;
  size_t size_filled_internal = 0;
  size_t size_logical_leaf = 0;
  size_t size_logical_internal = 0;
  size_t size_overhead_leaf = 0;
  size_t size_overhead_internal = 0;
  size_t size_value_leaf = 0;
  size_t size_value_internal = 0;
  unsigned num_kvs_leaf = 0;
  unsigned num_kvs_internal = 0;
  unsigned num_nodes_leaf = 0;
  unsigned num_nodes_internal = 0;
  unsigned height = 0;

  size_t size_persistent() const {
    return size_persistent_leaf + size_persistent_internal; }
  size_t size_filled() const {
    return size_filled_leaf + size_filled_internal; }
  size_t size_logical() const {
    return size_logical_leaf + size_logical_internal; }
  size_t size_overhead() const {
    return size_overhead_leaf + size_overhead_internal; }
  size_t size_value() const {
    return size_value_leaf + size_value_internal; }
  unsigned num_kvs() const {
    return num_kvs_leaf + num_kvs_internal; }
  unsigned num_nodes() const {
    return num_nodes_leaf + num_nodes_internal; }

  double ratio_fullness() const {
    return (double)size_filled() / size_persistent(); }
  double ratio_key_compression() const {
    return (double)(size_filled() - size_value()) / (size_logical() - size_value()); }
  double ratio_overhead() const {
    return (double)size_overhead() / size_filled(); }
  double ratio_keys_leaf() const {
    return (double)num_kvs_leaf / num_kvs(); }
  double ratio_nodes_leaf() const {
    return (double)num_nodes_leaf / num_nodes(); }
  double ratio_filled_leaf() const {
    return (double)size_filled_leaf / size_filled(); }
};
inline std::ostream& operator<<(std::ostream& os, const tree_stats_t& stats) {
  os << "Tree stats:"
     << "\n  height = " << stats.height
     << "\n  num values = " << stats.num_kvs_leaf
     << "\n  num nodes  = " << stats.num_nodes()
     << " (leaf=" << stats.num_nodes_leaf
     << ", internal=" << stats.num_nodes_internal << ")"
     << "\n  size persistent = " << stats.size_persistent() << "B"
     << "\n  size filled     = " << stats.size_filled() << "B"
     << " (value=" << stats.size_value_leaf << "B"
     << ", rest=" << stats.size_filled() - stats.size_value_leaf << "B)"
     << "\n  size logical    = " << stats.size_logical() << "B"
     << "\n  size overhead   = " << stats.size_overhead() << "B"
     << "\n  ratio fullness  = " << stats.ratio_fullness()
     << "\n  ratio keys leaf = " << stats.ratio_keys_leaf()
     << "\n  ratio nodes leaf  = " << stats.ratio_nodes_leaf()
     << "\n  ratio filled leaf = " << stats.ratio_filled_leaf()
     << "\n  ratio key compression = " << stats.ratio_key_compression();
  assert(stats.num_kvs_internal + 1 == stats.num_nodes());
  return os;
}

// 节点副本布局未变时，按原字节偏移把缓存指针迁到新缓冲区。
template <typename PtrType>
void reset_ptr(PtrType& ptr, const char* origin_base,
               const char* new_base, extent_len_t node_size) {
  // 调用者传入的字段必须在旧节点起点之后，不能指向基址本身。
  assert((const char*)ptr > origin_base);
  // 排除尾后位置和越界地址，节点长度按字节计。
  assert((const char*)ptr - origin_base < (int)node_size);
  // 先在旧缓冲区内求差，再加到新基址上恢复字段指针。
  ptr = reinterpret_cast<PtrType>(
      (const char*)ptr - origin_base + new_base);
}

}

#if FMT_VERSION >= 90000
template<>
struct fmt::formatter<crimson::os::seastore::onode::tree_stats_t> : fmt::ostream_formatter {};
#endif
