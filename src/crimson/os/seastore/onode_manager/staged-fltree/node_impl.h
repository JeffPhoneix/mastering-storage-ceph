// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>

#include "node_extent_mutable.h"
#include "node_types.h"
#include "stages/stage_types.h"

namespace crimson::os::seastore::onode {

#ifdef UNIT_TESTS_BUILT
enum class InsertType { BEGIN, LAST, MID };
struct split_expectation_t {
  match_stage_t split_stage;
  match_stage_t insert_stage;
  bool is_insert_left;
  InsertType insert_type;
};
struct last_split_info_t {
  search_position_t split_pos;
  match_stage_t insert_stage;
  bool is_insert_left;
  InsertType insert_type;
  bool match(const split_expectation_t& e) const {
    match_stage_t split_stage;
    if (split_pos.nxt.nxt.index == 0) {
      if (split_pos.nxt.index == 0) {
        split_stage = 2;
      } else {
        split_stage = 1;
      }
    } else {
      split_stage = 0;
    }
    return split_stage == e.split_stage &&
           insert_stage == e.insert_stage &&
           is_insert_left == e.is_insert_left &&
           insert_type == e.insert_type;
  }
  bool match_split_pos(const search_position_t& pos) const {
    return split_pos == pos;
  }
};
extern last_split_info_t last_split;
#endif

struct key_hobj_t;
struct key_view_t;
class NodeExtentMutable;

/**
 * NodeImpl
 *
 * Hides type specific node layout implementations for Node.
 */
// 树结构层通过统一接口操作不同首段布局，槽指针只在当前版本有效。
class NodeImpl {
 public:
  virtual ~NodeImpl() = default;

  // 区分保存子地址的内部节点与保存值的叶节点。
  virtual node_type_t node_type() const = 0;
  // 选择读取、分裂和重放所用的首段字段布局。
  virtual field_type_t field_type() const = 0;
  // 父槽或根入口保存这里返回的逻辑地址。
  virtual laddr_t laddr() const = 0;
  // 借用当前节点首地址，准备写入或重建后需重新获取。
  virtual const char* read() const = 0;
  // 返回承载节点的区间字节长度。
  virtual extent_len_t get_node_size() const = 0;
  // 查询访问器采用整块写还是增量写，以及是否仍只读。
  virtual nextent_state_t get_extent_state() const = 0;
  // 先取得事务可写版本再定位要改的槽。
  virtual void prepare_mutate(context_t) = 0;
  // 层尾内部节点额外保存一个没有分隔键的子地址。
  virtual bool is_level_tail() const = 0;

  /* Invariants for num_keys and num_values:
   * - for leaf node and non-tail internal node, num_keys == num_values;
   * - for tail internal node, num_keys + 1 == num_values;
   * - all node must have at least 1 value, except the root leaf node;
   * - the root internal node must have more than 1 values;
   */
  // 按值数验证非空，允许层尾内部节点只有尾地址。
  virtual void validate_non_empty() const = 0;
  // 只检查显式键，不能单凭此结果判定子树为空。
  virtual bool is_keys_empty() const = 0;
  // under the assumption that node is not empty
  // 供删除和降层判断使用，计数包含无键尾子节点。
  virtual bool has_single_value() const = 0;

  // 叶层为零，父层比子层高一层。
  virtual level_t level() const = 0;
  // 剩余可插入的字节数决定是否需要分裂。
  virtual node_offset_t free_size() const = 0;
  // 合并估算按节点总容量比较，包含头部字节。
  virtual extent_len_t total_size() const = 0;
  // 引用已移交退役路径后不能再读取布局。
  virtual bool is_extent_retired() const = 0;
  // 非层尾节点以最大键作为父索引，层尾无此上界。
  virtual std::optional<key_view_t> get_pivot_index() const = 0;
  // 仅判断是否达到考虑合并的占用阈值。
  virtual bool is_size_underflow() const = 0;

  // 返回删除影响的键段和后继位置，删除尾地址时返回原最大槽位置。
  virtual std::tuple<match_stage_t, search_position_t> erase(const search_position_t&) = 0;
  // 估算与右邻合并的衔接阶段和去重后的总字节数。
  virtual std::tuple<match_stage_t, std::size_t> evaluate_merge(NodeImpl&) = 0;
  // 把右邻内容追加到左块，返回追加前的左侧末槽位置。
  virtual search_position_t merge(NodeExtentMutable&, NodeImpl&, match_stage_t, extent_len_t) = 0;
  // 合并前取得可整块写入的视图，完成时逻辑地址可能已改变。
  virtual eagain_ifuture<NodeExtentMutable> rebuild_extent(context_t) = 0;
  // 将区间交给当前事务移除，调用者负责维护树上的引用。
  virtual eagain_ifuture<> retire_extent(context_t) = 0;
  // 转为层尾时，内部节点返回被提升子地址的原位置，叶节点返回末尾哨兵。
  virtual search_position_t make_tail() = 0;

  virtual node_stats_t get_stats() const = 0;
  virtual std::ostream& dump(std::ostream&) const = 0;
  virtual std::ostream& dump_brief(std::ostream&) const = 0;
  virtual const std::string& get_name() const = 0;
  virtual void validate_layout() const = 0;

  virtual void test_copy_to(NodeExtentMutable&) const = 0;
  virtual void test_set_tail(NodeExtentMutable&) = 0;

 protected:
  NodeImpl() = default;
};

/**
 * InternalNodeImpl
 *
 * Hides type specific node layout implementations for InternalNode.
 */
// 内部节点以分隔键选择子地址，各槽接口由实际布局覆盖。
class InternalNodeImpl : public NodeImpl {
 public:
  // 以标记参数区分同名但返回类型不同的查找接口。
  struct internal_marker_t {};
  virtual ~InternalNodeImpl() = default;

  // 按非末尾位置取分隔键或紧凑子地址，至少请求一项。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_slot(const search_position_t&,                 // IN
                        key_view_t* = nullptr,                    // OUT
                        const laddr_packed_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 从已有槽退到前一槽，当前布局只支持输出子地址。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_prev_slot(search_position_t&,                       // IN&OUT
                             key_view_t* = nullptr,                    // OUT
                             const laddr_packed_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 前进一槽并回填位置，越过最大显式键时写入末尾标记。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_next_slot(search_position_t&,                       // IN&OUT
                             key_view_t* = nullptr,                    // OUT
                             const laddr_packed_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 取最大带键槽，尾子地址须另行读取。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_largest_slot(search_position_t* = nullptr,             // OUT
                                key_view_t* = nullptr,                    // OUT
                                const laddr_packed_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 查找覆盖目标键的子树并沿途积累前缀匹配结果。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual lookup_result_t<node_type_t::INTERNAL> lower_bound(
      const key_hobj_t&, MatchHistory&,
      key_view_t* = nullptr, internal_marker_t = {}) const {
    ceph_abort_msg("impossible path");
  }

  // 用子节点的键视图和逻辑地址插入路由槽。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual const laddr_packed_t* insert(
      const key_view_t&, const laddr_t&, search_position_t&, match_stage_t&, node_offset_t&) {
    ceph_abort_msg("impossible path");
  }

  // 分裂时给出边界、新槽是否在左块以及新地址槽指针。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual std::tuple<search_position_t, bool, const laddr_packed_t*> split_insert(
      NodeExtentMutable&, NodeImpl&, const key_view_t&, const laddr_t&,
      search_position_t&, match_stage_t&, node_offset_t&) {
    ceph_abort_msg("impossible path");
  }

  // 只允许层尾内部节点读取独立尾地址。
  virtual const laddr_packed_t* get_tail_value() const = 0;

  // 确认原地址为源地址后才将对应槽改为目标地址。
  virtual void replace_child_addr(const search_position_t&, laddr_t dst, laddr_t src) = 0;

  // 结合相邻分隔键估算新增阶段和所需字节，可能修正位置。
  virtual std::tuple<match_stage_t, node_offset_t> evaluate_insert(
      const key_view_t&, const laddr_t&, search_position_t&) const = 0;

  // 将新内部节点的所有权与初始化用写视图一同返回。
  struct fresh_impl_t {
    // 独占布局实现并间接保持区间存活。
    InternalNodeImplURef impl;
    // 借用同一块内存供上层填入首批子地址。
    NodeExtentMutable mut;
    // 将实现所有权上移到公共接口，同时保留写视图。
    std::pair<NodeImplURef, NodeExtentMutable> make_pair() {
      return {std::move(impl), mut};
    }
  };
  // 按指定层号、布局和层尾标记异步创建内部节点。
  static eagain_ifuture<fresh_impl_t> allocate(context_t, laddr_hint_t, field_type_t, bool, level_t);

  // 读取已有节点头后按字段类型包装原区间。
  static InternalNodeImplURef load(NodeExtentRef, field_type_t);

 protected:
  InternalNodeImpl() = default;
};

/**
 * LeafNodeImpl
 *
 * Hides type specific node layout implementations for LeafNode.
 */
// 叶节点按完整对象键定位值头，接口与内部节点的地址槽分开。
class LeafNodeImpl : public NodeImpl {
 public:
  // 区分叶查找重载，使结果按值头解释。
  struct leaf_marker_t {};
  virtual ~LeafNodeImpl() = default;

  // 在显式键位置读取对象键视图或值头。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_slot(const search_position_t&,                 // IN
                        key_view_t* = nullptr,                    // OUT
                        const value_header_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 回退到前一值，调用者必须确保当前位置存在前驱。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_prev_slot(search_position_t&,                       // IN&OUT
                             key_view_t* = nullptr,                    // OUT
                             const value_header_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 前进到下一值，同时更新分段下标或标记到达末尾。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_next_slot(search_position_t&,                       // IN&OUT
                             key_view_t* = nullptr,                    // OUT
                             const value_header_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 从最大对象槽按需返回位置、键和值头。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual void get_largest_slot(search_position_t* = nullptr,             // OUT
                                key_view_t* = nullptr,                    // OUT
                                const value_header_t** = nullptr) const { // OUT
    ceph_abort_msg("impossible path");
  }

  // 从匹配历史继续查找首个不小于目标的对象。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual lookup_result_t<node_type_t::LEAF> lower_bound(
      const key_hobj_t&, MatchHistory&,
      key_view_t* = nullptr, leaf_marker_t = {}) const {
    ceph_abort_msg("impossible path");
  }

  // 将对象键和值配置写入已估算的槽并返回值头。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual const value_header_t* insert(
      const key_hobj_t&, const value_config_t&, search_position_t&, match_stage_t&, node_offset_t&) {
    ceph_abort_msg("impossible path");
  }

  // 在左右叶块之间分配键，返回分裂位置、新键所在侧和值头。
  #pragma GCC diagnostic ignored "-Woverloaded-virtual"
  virtual std::tuple<search_position_t, bool, const value_header_t*> split_insert(
      NodeExtentMutable&, NodeImpl&, const key_hobj_t&, const value_config_t&,
      search_position_t&, match_stage_t&, node_offset_t&) {
    ceph_abort_msg("impossible path");
  }

  // 利用查找历史和首个差异段计算新增键值的字节开销。
  virtual std::tuple<match_stage_t, node_offset_t> evaluate_insert(
      const key_hobj_t&, const value_config_t&,
      const MatchHistory&, match_stat_t, search_position_t&) const = 0;

  // 取得事务写视图，新分配的叶块无需值增量记录器。
  virtual std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  prepare_mutate_value_payload(context_t) = 0;

  // 新叶块和写视图作为一组交给建树或分裂路径。
  struct fresh_impl_t {
    // 由叶节点独占具体布局，维持底层区间引用。
    LeafNodeImplURef impl;
    // 允许直接构造新块内容，寿命受区间约束。
    NodeExtentMutable mut;
    // 移交给通用节点路径时保留原块上的写视图。
    std::pair<NodeImplURef, NodeExtentMutable> make_pair() {
      return {std::move(impl), mut};
    }
  };
  // 叶层固定为零，调用方只需指定地址提示、布局和层尾身份。
  static eagain_ifuture<fresh_impl_t> allocate(context_t, laddr_hint_t, field_type_t, bool);

  // 将已有区间包装为与头部匹配的叶布局。
  static LeafNodeImplURef load(NodeExtentRef, field_type_t);

 protected:
  LeafNodeImpl() = default;
};

}
