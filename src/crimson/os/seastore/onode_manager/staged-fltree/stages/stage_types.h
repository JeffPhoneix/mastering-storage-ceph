// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <optional>
#include <ostream>

#include "common/fmt_common.h"
#include <fmt/ranges.h>
#include "crimson/os/seastore/onode_manager/staged-fltree/fwd.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_types.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/value.h"

namespace crimson::os::seastore::onode {

// 阶段号沿键的比较顺序递减，使用有符号类型以便逐层减一。
using match_stage_t = int8_t;
// 最外层比较分片、池和哈希，部分布局只存哈希。
constexpr match_stage_t STAGE_LEFT = 2;   // shard/pool/crush
// 同一外层前缀下再按命名空间和对象名分组。
constexpr match_stage_t STAGE_STRING = 1; // nspace/oid
// 最内层用快照和代次区分同名对象的不同版本。
constexpr match_stage_t STAGE_RIGHT = 0;  // snap/gen
// 完整搜索位置从左段开始，压缩布局可跳过前面的段。
constexpr auto STAGE_TOP = STAGE_LEFT;
// 递归到右段就能直接访问值。
constexpr auto STAGE_BOTTOM = STAGE_RIGHT;
// 只有闭区间内的编号才能用来选择键段。
constexpr bool is_valid_stage(match_stage_t stage) {
  return std::clamp(stage, STAGE_BOTTOM, STAGE_TOP) == stage;
}
// TODO: replace by
// using match_history_t = int8_t;
//     left_m, str_m, right_m
//  3: GT,
//  2: EQ,     GT,
//  1: EQ,     EQ,    GT
//  0: EQ,     EQ,    EQ
// -1: EQ,     EQ,    LT
// -2: EQ,     LT,
// -3: LT,

// 记录搜索键相对各段边界的比较结果，未访问的段保持空值。
struct MatchHistory {
  // 已知模板层级时直接引用对应记录，供递归查找复用。
  template <match_stage_t STAGE>
  const std::optional<MatchKindCMP>& get() const {
    static_assert(is_valid_stage(STAGE));
    // 按键段分派，最内层只看版本字段。
    if constexpr (STAGE == STAGE_RIGHT) {
      return right_match;
    } else if (STAGE == STAGE_STRING) {
      return string_match;
    } else {
      return left_match;
    }
  }

  // 插入评估逐段寻找首个差异，运行时才知道要读哪一段。
  const std::optional<MatchKindCMP>&
  get_by_stage(match_stage_t stage) const {
    // 先排除越界编号，避免把非法层级当成左段。
    assert(is_valid_stage(stage));
    if (stage == STAGE_RIGHT) {
      return right_match;
    } else if (stage == STAGE_STRING) {
      return string_match;
    } else {
      return left_match;
    }
  }

  // 判断从指定段开始是否已有证据表明搜索键更大。
  template <match_stage_t STAGE = STAGE_TOP>
  const bool is_GT() const;

  // 写入本段的比较结论，等值前缀一旦确定就保留到后续查找。
  template <match_stage_t STAGE>
  void set(MatchKindCMP match) {
    static_assert(is_valid_stage(STAGE));
    // 只有上一段相等时，下一段的比较才影响整个键的顺序。
    if constexpr (STAGE < STAGE_TOP) {
      assert(*get<STAGE + 1>() == MatchKindCMP::EQ);
    }
    // 允许更细的查找改写大小关系，禁止覆盖已确认相等的段。
    assert(!get<STAGE>().has_value() || *get<STAGE>() != MatchKindCMP::EQ);
    const_cast<std::optional<MatchKindCMP>&>(get<STAGE>()) = match;
  }

  std::ostream& dump(std::ostream& os) const {
    os << "history(";
    dump_each(os, left_match) << ", ";
    dump_each(os, string_match) << ", ";
    dump_each(os, right_match) << ")";
    return os;
  }

  std::ostream& dump_each(
      std::ostream& os, const std::optional<MatchKindCMP>& match) const {
    if (!match.has_value()) {
      return os << "--";
    } else if (*match == MatchKindCMP::LT) {
      return os << "LT";
    } else if (*match == MatchKindCMP::EQ) {
      return os << "EQ";
    } else if (*match == MatchKindCMP::GT) {
      return os << "GT";
    } else {
      ceph_abort_msg("impossble path");
    }
  }

  // 保存左段比较结果，入口布局决定实际参与的字段。
  std::optional<MatchKindCMP> left_match;
  // 记录同一左段下对象名与命名空间的比较结果。
  std::optional<MatchKindCMP> string_match;
  // 记录同一对象的版本比较结果，等值意味着完整键命中。
  std::optional<MatchKindCMP> right_match;
};
inline std::ostream& operator<<(std::ostream& os, const MatchHistory& pos) {
  return pos.dump(os);
}

// 按字典序检查大小，首个不等的段决定结果。
template <match_stage_t STAGE>
struct _check_GT_t {
  static bool eval(const MatchHistory* history) {
    // 空记录和小于都不能推出更大，仅在相等时继续向内检查。
    return history->get<STAGE>() &&
           (*history->get<STAGE>() == MatchKindCMP::GT ||
            (*history->get<STAGE>() == MatchKindCMP::EQ &&
             _check_GT_t<STAGE - 1>::eval(history)));
  }
};
// 版本段没有后继，必须明确记录大于才成立。
template <>
struct _check_GT_t<STAGE_RIGHT> {
  static bool eval(const MatchHistory* history) {
    return history->get<STAGE_RIGHT>() &&
           *history->get<STAGE_RIGHT>() == MatchKindCMP::GT;
  }
};
// 从中间段开始判断时，调用者须已确认外层前缀相同。
template <match_stage_t STAGE>
const bool MatchHistory::is_GT() const {
  static_assert(is_valid_stage(STAGE));
  if constexpr (STAGE < STAGE_TOP) {
    assert(get<STAGE + 1>() == MatchKindCMP::EQ);
  }
  // 从选定层级短路求值，避免读取无关的内层记录。
  return _check_GT_t<STAGE>::eval(this);
}

// 每段用本地槽号定位，整条路径共同标识节点中的一个键。
template <match_stage_t STAGE>
struct staged_position_t {
  static_assert(is_valid_stage(STAGE));
  // 本层位置类型用于同层比较和坐标换算。
  using me_t = staged_position_t<STAGE>;
  // 子位置从下一段开始，只在当前前缀内有意义。
  using nxt_t = staged_position_t<STAGE - 1>;
  // 只检查本层尾后标记，待解析的末项标记不能当普通槽号。
  bool is_end() const {
    if (index == INDEX_END) {
      return true;
    } else {
      assert(is_valid_index(index));
      return false;
    }
  }
  // 返回指定段的可写槽号，供调用者原地调整路径。
  index_t& index_by_stage(match_stage_t stage) {
    assert(stage <= STAGE);
    // 当前段命中就停止，否则在后缀中继续查找。
    if (STAGE == stage) {
      return index;
    } else {
      return nxt.index_by_stage(stage);
    }
  }

  // 按成员顺序先比较外层槽号，再比较同一前缀下的后缀。
  auto operator<=>(const me_t& o) const = default;

  // 检查相邻路径的形状，跨到下一组时后缀应回到起点。
  void assert_next_to(const me_t& prv) const {
#ifndef NDEBUG
    if (is_end()) {
      assert(!prv.is_end());
    } else if (index == prv.index) {
      assert(!nxt.is_end());
      nxt.assert_next_to(prv.nxt);
    } else if (index == prv.index + 1) {
      assert(!prv.nxt.is_end());
      assert(nxt == nxt_t::begin());
    } else {
      assert(false);
    }
#endif
  }

  // 将原节点位置换算为从切分点起算的相对位置。
  me_t& operator-=(const me_t& o) {
    assert(is_valid_index(o.index));
    assert(index >= o.index);
    // 尾后哨兵独立于实际键数，无需平移。
    if (index != INDEX_END) {
      assert(is_valid_index(index));
      index -= o.index;
      // 仅与切分点共享外层槽的后缀需要扣除组内偏移。
      if (index == 0) {
        nxt -= o.nxt;
      }
    }
    return *this;
  }

  // 按段累加调用方给出的偏移，各组内部的槽号独立计算。
  me_t& operator+=(const me_t& o) {
    assert(is_valid_index(index));
    assert(is_valid_index(o.index));
    index += o.index;
    nxt += o.nxt;
    return *this;
  }

  // 从外到内写入槽号，让增量记录能定位同一条路径。
  void encode(ceph::bufferlist& encoded) const {
    ceph::encode(index, encoded);
    nxt.encode(encoded);
  }

  // 按编码顺序消费本段槽号和剩余路径。
  static me_t decode(ceph::bufferlist::const_iterator& delta) {
    me_t ret;
    ceph::decode(ret.index, delta);
    ret.nxt = nxt_t::decode(delta);
    return ret;
  }

  // 每层都取零号槽才是整组的起点。
  static me_t begin() { return {0u, nxt_t::begin()}; }
  // 将尾后状态传到各段，便于压缩布局截取后缀。
  static me_t end() {
    return {INDEX_END, nxt_t::end()};
  }

  // 本段的相对槽号，插入计划还可用末项或尾后哨兵。
  index_t index;
  // 同一槽对应的内层容器中的位置。
  nxt_t nxt;

  std::string fmt_print() const {
    if (index == INDEX_END) {
      return fmt::format("END, {}", nxt.fmt_print());
    }
    if (index == INDEX_LAST) {
      return fmt::format("LAST, {}", nxt.fmt_print());
    }
    assert(is_valid_index(index));
    return fmt::format("{}, {}", index, nxt.fmt_print());
  }
};

// 版本段终止位置递归，只保存一个槽号。
template <>
struct staged_position_t<STAGE_BOTTOM> {
  // 最内层的坐标运算无需构造更短的后缀。
  using me_t = staged_position_t<STAGE_BOTTOM>;
  // 区分实际版本槽和尾后位置。
  bool is_end() const {
    if (index == INDEX_END) {
      return true;
    } else {
      assert(is_valid_index(index));
      return false;
    }
  }
  // 已到最内层，继续索取其他段表示路径不合法。
  index_t& index_by_stage(match_stage_t stage) {
    assert(stage == STAGE_BOTTOM);
    return index;
  }

  // 同一对象内直接按版本槽号排序。
  auto operator<=>(const me_t&) const = default;

  // 扣除组内起始槽号，尾后位置原样保留。
  me_t& operator-=(const me_t& o) {
    assert(is_valid_index(o.index));
    assert(index >= o.index);
    if (index != INDEX_END) {
      assert(is_valid_index(index));
      index -= o.index;
    }
    return *this;
  }

  // 两个真实槽号才能参与组内平移。
  me_t& operator+=(const me_t& o) {
    assert(is_valid_index(index));
    assert(is_valid_index(o.index));
    index += o.index;
    return *this;
  }

  // 检查相邻版本槽，尾后只允许接在有效槽之后。
  void assert_next_to(const me_t& prv) const {
#ifndef NDEBUG
    if (is_end()) {
      assert(!prv.is_end());
    } else {
      assert(index == prv.index + 1);
    }
#endif
  }

  // 只写最后一个槽号，结束路径编码。
  void encode(ceph::bufferlist& encoded) const {
    ceph::encode(index, encoded);
  }

  // 读取版本槽后把增量游标留给后续字段。
  static me_t decode(ceph::bufferlist::const_iterator& delta) {
    me_t ret;
    ceph::decode(ret.index, delta);
    return ret;
  }

  // 零号槽对应组内最小版本。
  static me_t begin() { return {0u}; }
  // 尾后标记无需预先知道版本数量。
  static me_t end() { return {INDEX_END}; }

  // 版本在所属对象内的槽号。
  index_t index;
  std::string fmt_print() const {
    if (index == INDEX_END) {
      return "END";
    }
    if (index == INDEX_LAST) {
      return "LAST";
    }
    assert(is_valid_index(index));
    return std::to_string(index);
  }
};

// 对外始终使用三段位置，屏蔽节点省略前缀的差异。
using search_position_t = staged_position_t<STAGE_TOP>;

// 借用完整位置中与实际布局对应的后缀，省略段应为零或与尾后一致。
template <match_stage_t STAGE>
const staged_position_t<STAGE>& cast_down(const search_position_t& pos) {
  // 左段仍在节点中时整条路径都参与寻址。
  if constexpr (STAGE == STAGE_LEFT) {
    return pos;
  } else if constexpr (STAGE == STAGE_STRING) {
#ifndef NDEBUG
    if (pos.is_end()) {
      assert(pos.nxt.is_end());
    } else {
      assert(pos.index == 0u);
    }
#endif
    // 从字符串段开始定位，跳过隐含的左段。
    return pos.nxt;
  } else if constexpr (STAGE == STAGE_RIGHT) {
#ifndef NDEBUG
    if (pos.is_end()) {
      assert(pos.nxt.nxt.is_end());
    } else {
      assert(pos.index == 0u);
      assert(pos.nxt.index == 0u);
    }
#endif
    // 只存版本的布局直接使用最内层槽号。
    return pos.nxt.nxt;
  } else {
    ceph_abort_msg("impossible path");
  }
}

// 复用只读路径的约束检查，再返回原可写位置中的引用。
template <match_stage_t STAGE>
staged_position_t<STAGE>& cast_down(search_position_t& pos) {
  const search_position_t& _pos = pos;
  return const_cast<staged_position_t<STAGE>&>(cast_down<STAGE>(_pos));
}

// 给输出位置补齐隐含前缀，让调用方直接填写其余槽号。
template <match_stage_t STAGE>
staged_position_t<STAGE>& cast_down_fill_0(search_position_t& pos) {
  if constexpr (STAGE == STAGE_LEFT) {
    return pos;
  } if constexpr (STAGE == STAGE_STRING) {
    // 字符串作为首段时只需补一个零。
    pos.index = 0;
    return pos.nxt;
  } else if constexpr (STAGE == STAGE_RIGHT) {
    // 版本作为首段时两个外层槽号均固定为零。
    pos.index = 0;
    pos.nxt.index = 0;
    return pos.nxt.nxt;
  } else {
    ceph_abort_msg("impossible path");
  }
}

// 已具备三段的右值可以直接转交上层。
inline search_position_t&& normalize(search_position_t&& pos) { return std::move(pos); }

// 将压缩布局的局部位置扩展成统一的三段坐标。
template <match_stage_t STAGE, typename = std::enable_if_t<STAGE != STAGE_TOP>>
search_position_t normalize(staged_position_t<STAGE>&& pos) {
  // 局部尾后必须提升为整条路径尾后，否则外层会误认成首槽。
  if (pos.is_end()) {
    return search_position_t::end();
  }
  // 有效位置才用零填充布局中省略的段。
  if constexpr (STAGE == STAGE_STRING) {
    return {0u, std::move(pos)};
  } else if (STAGE == STAGE_RIGHT) {
    return {0u, {0u, std::move(pos)}};
  } else {
    ceph_abort_msg("impossible path");
  }
}

// 描述节点内借用的连续字节区间，内存仍归节点所有。
struct memory_range_t {
  // 指向区间内首字节。
  const char* p_start;
  // 指向末字节之后，反向构造子容器时从这里开始。
  const char* p_end;
};

// 子容器视图同时保留局部范围与所属节点的大小。
struct container_range_t {
  // 限定当前前缀下可访问的字节范围。
  memory_range_t range;
  // 整个节点的字节数，区别于当前子区间长度。
  extent_len_t node_size;
};

// 容器访问能力决定采用顺序扫描还是按下标二分。
enum class ContainerType { ITERATIVE, INDEXABLE };

// the input type to construct the value during insert.
// 插入参数由节点类型决定，和节点内已编码的值分开表示。
template <node_type_t> struct value_input_type;
// 内部节点用子节点逻辑地址建立索引。
template<> struct value_input_type<node_type_t::INTERNAL> { using type = laddr_t; };
// 叶节点按值配置预留空间并构造值头。
template<> struct value_input_type<node_type_t::LEAF> { using type = value_config_t; };
// 递归插入各层共享同一种输入类型。
template <node_type_t NODE_TYPE>
using value_input_type_t = typename value_input_type<NODE_TYPE>::type;

// 读取时按节点类型解释槽内的实际字节。
template <node_type_t> struct value_type;
// 内部槽直接指向紧凑存储的逻辑地址。
template<> struct value_type<node_type_t::INTERNAL> { using type = laddr_packed_t; };
// 叶槽通过值头访问分配给值的空间。
template<> struct value_type<node_type_t::LEAF> { using type = value_header_t; };
// 统一槽位访问接口返回的指针目标类型。
template <node_type_t NODE_TYPE>
using value_type_t = typename value_type<NODE_TYPE>::type;

// 下界结果同时携带定位路径、借用的值地址和首个差异段。
template <node_type_t NODE_TYPE, match_stage_t STAGE>
struct staged_result_t {
  // 工厂返回从本层开始的结果。
  using me_t = staged_result_t<NODE_TYPE, STAGE>;
  // 以位置判断是否耗尽，避免把大于搜索键的候选误判为未找到下界。
  bool is_end() const { return position.is_end(); }

  // 本组没有下界时同步设置尾后位置、空指针和结束状态。
  static me_t end() {
    return {staged_position_t<STAGE>::end(), nullptr, MSTAT_END};
  }
  // 外层补上共享前缀的槽号，沿用内层确定的值和比较状态。
  template <typename T = me_t>
  static std::enable_if_t<STAGE != STAGE_BOTTOM, T> from_nxt(
      index_t index, const staged_result_t<NODE_TYPE, STAGE - 1>& nxt_stage_result) {
    return {{index, nxt_stage_result.position},
            nxt_stage_result.p_value,
            nxt_stage_result.mstat};
  }

  // 指向首个不小于搜索键的槽，可能为尾后。
  staged_position_t<STAGE> position;
  // 借用节点存储中的地址或值头，尾后没有可读值。
  const value_type_t<NODE_TYPE>* p_value;
  // 表示相等、首次小于的层级或搜索结束。
  match_stat_t mstat;
};

// 布局层向调用者返回统一深度的查找结果。
template <node_type_t NODE_TYPE>
using lookup_result_t = staged_result_t<NODE_TYPE, STAGE_TOP>;

// 三段齐全时直接传递整个结果。
template <node_type_t NODE_TYPE>
lookup_result_t<NODE_TYPE>&& normalize(
    lookup_result_t<NODE_TYPE>&& result) { return std::move(result); }

// 只扩展位置，保留原来的值指针和比较结论。
template <node_type_t NODE_TYPE, match_stage_t STAGE,
          typename = std::enable_if_t<STAGE != STAGE_TOP>>
lookup_result_t<NODE_TYPE> normalize(
    staged_result_t<NODE_TYPE, STAGE>&& result) {
  // FIXME: assert result.mstat correct
  return {normalize(std::move(result.position)), result.p_value, result.mstat};
}

struct node_stats_t {
  size_t size_persistent = 0;
  size_t size_filled = 0;
  // filled by staged::get_stats()
  size_t size_logical = 0;
  size_t size_overhead = 0;
  size_t size_value = 0;
  unsigned num_kvs = 0;
};

} // namespace crimson::os::seastore::onode

namespace std {
template <crimson::os::seastore::onode::match_stage_t STAGE>
std::ostream& operator<<(
    std::ostream& os,
    const crimson::os::seastore::onode::staged_position_t<STAGE>& pos) {
  return os << pos.fmt_print();
}
} // namespace std


namespace fmt {
// staged_position_t has static begin()/end() factory methods unrelated to
// iteration; fmt's range auto-detection picks them up and tries to
// dereference the (non-dereferenceable) result, so opt out explicitly.
template <crimson::os::seastore::onode::match_stage_t S>
struct is_range<crimson::os::seastore::onode::staged_position_t<S>, char>
  : std::false_type {};

template <crimson::os::seastore::onode::match_stage_t S>
struct formatter<crimson::os::seastore::onode::staged_position_t<S>> {
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const crimson::os::seastore::onode::staged_position_t<S>& k,
              FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "{}", k.fmt_print());
  }
};

#if FMT_VERSION >= 90000
template <> struct formatter<crimson::os::seastore::onode::MatchHistory> : ostream_formatter {};
#endif
}  // namespace fmt
