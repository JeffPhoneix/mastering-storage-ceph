// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>
#include <sstream>

#include "common/likely.h"
#include "crimson/os/seastore/logging.h"

#include "node_extent_accessor.h"
#include "node_impl.h"
#include "stages/node_stage_layout.h"

namespace crimson::os::seastore::onode {

// 根据节点角色选择插入时键的来源。
template <node_type_t NODE_TYPE> struct insert_key_type;
// 父节点从子节点借用分隔键视图。
template <> struct insert_key_type<node_type_t::INTERNAL> {
  static constexpr auto type = KeyT::VIEW; };
// 叶节点接受由对象标识构造的完整键。
template <> struct insert_key_type<node_type_t::LEAF> {
  static constexpr auto type = KeyT::HOBJ; };

// 让分配结果只暴露实际节点角色对应的接口。
template <node_type_t NODE_TYPE> struct node_impl_type;
// 内部布局交付能访问子地址的实现。
template <> struct node_impl_type<node_type_t::INTERNAL> {
  using type = InternalNodeImpl; };
// 叶布局交付能访问值头的实现。
template <> struct node_impl_type<node_type_t::LEAF> {
  using type = LeafNodeImpl; };

// 为两种下界查找选择不同的重载参数类型。
template <node_type_t NODE_TYPE> struct node_marker_type;
// 内部查找返回指向下一层的地址槽。
template <> struct node_marker_type<node_type_t::INTERNAL> {
  using type = InternalNodeImpl::internal_marker_t; };
// 叶查找返回对象值头。
template <> struct node_marker_type<node_type_t::LEAF> {
  using type = LeafNodeImpl::leaf_marker_t; };

/**
 * NodeLayoutT
 *
 * Contains templated and concrete implementations for both InternalNodeImpl
 * and LeafNodeImpl under a specific node layout.
 */
// 用首段字段和节点角色确定整套读写算法，对上层隐藏模板差异。
template <typename FieldType, node_type_t NODE_TYPE>
class NodeLayoutT final : public InternalNodeImpl, public LeafNodeImpl {
 public:
  // 新建或加载后由上层节点独占布局对象。
  using URef = std::unique_ptr<NodeLayoutT>;
  // 访问器负责切换事务副本和选择增量记录方式。
  using extent_t = NodeExtentAccessorT<FieldType, NODE_TYPE>;
  // 分配结果按实际角色转换为相应的基类指针。
  using parent_t = typename node_impl_type<NODE_TYPE>::type;
  // 标记类型使同名查找覆盖正确的虚接口。
  using marker_t = typename node_marker_type<NODE_TYPE>::type;
  // 首段视图直接引用当前区间的字节。
  using node_stage_t = typename extent_t::node_stage_t;
  // 根据首段衔接后续键段的递归操作。
  using stage_t = node_to_stage_t<node_stage_t>;
  // 局部位置只含当前布局实际使用的下标。
  using position_t = typename extent_t::position_t;
  // 写入前的值由逻辑地址或载荷配置描述。
  using value_input_t = typename extent_t::value_input_t;
  // 读出时指向块内紧凑地址或值头。
  using value_t = typename extent_t::value_t;
  // 新建节点时将具体布局编号写入头部。
  static constexpr auto FIELD_TYPE = extent_t::FIELD_TYPE;
  // 插入和向新块追加时采用相同的键表示。
  static constexpr auto KEY_TYPE = insert_key_type<NODE_TYPE>::type;
  // 最外层阶段决定如何裁去统一位置中未存储的前缀。
  static constexpr auto STAGE = stage_t::STAGE;

  // 访问器内含指向区间的视图，布局对象本身保持原址。
  NodeLayoutT(const NodeLayoutT&) = delete;
  NodeLayoutT(NodeLayoutT&&) = delete;
  NodeLayoutT& operator=(const NodeLayoutT&) = delete;
  NodeLayoutT& operator=(NodeLayoutT&&) = delete;
  ~NodeLayoutT() override = default;

  // 用已有区间构造访问器，沿用节点头和事务状态。
  static URef load(NodeExtentRef extent) {
    std::unique_ptr<NodeLayoutT> ret(new NodeLayoutT(extent));
    return ret;
  }

  // 分配成功后先初始化节点头，再同时交付布局和写视图。
  static eagain_ifuture<typename parent_t::fresh_impl_t> allocate(
      context_t c, laddr_hint_t hint, bool is_level_tail, level_t level) {
    LOG_PREFIX(OTree::Layout::allocate);
    extent_len_t extent_size;
    // 叶块按值构造器配置的叶节点字节数申请。
    if constexpr (NODE_TYPE == node_type_t::LEAF) {
      extent_size = c.vb.get_leaf_node_size();
    } else {
      // 内部节点只存子地址，使用独立的尺寸配置。
      extent_size = c.vb.get_internal_node_size();
    }
    // 向本事务申请区间，地址提示仅用于引导分配。
    return c.nm.alloc_extent(c.t, hint, extent_size
    ).handle_error_interruptible(
      // 首个处理器已转发基础错误集中的 I/O 错误，失败时跳过节点头初始化。
      eagain_iertr::pass_further{},
      crimson::ct_error::input_output_error::assert_failure(
        "{} extent_size={}, is_level_tail={}, level={}",
        FNAME, extent_size, is_level_tail, level)
    ).si_then([is_level_tail, level](auto extent) {
      // 只有首次写入的新块才允许直接初始化头部。
      assert(extent);
      assert(extent->is_initial_pending());
      // 从新块取得全范围写视图。
      auto mut = extent->get_mutable();
      // 一次写入布局、角色、层尾标志和层号，供后续访问器解析。
      node_stage_t::bootstrap_extent(
          mut, FIELD_TYPE, NODE_TYPE, is_level_tail, level);
      // 包装后的节点持有区间，随附写视图借用同一份内存。
      return typename parent_t::fresh_impl_t{
        std::unique_ptr<parent_t>(new NodeLayoutT(extent)), mut};
    });
  }

 protected:
  /*
   * NodeImpl
   */
  // 由模板角色确定节点承载的是路由还是对象值。
  node_type_t node_type() const override { return NODE_TYPE; }
  // 返回与构造该布局时一致的字段编号。
  field_type_t field_type() const override { return FIELD_TYPE; }
  // 读取当前区间地址，重建后可能与原地址不同。
  laddr_t laddr() const override { return extent.get_laddr(); }
  // 借用当前版本的首字节作为槽偏移基准。
  const char* read() const override { return extent.read().p_start(); }
  // 返回实际分配的字节长度，可能大于布局可用容量。
  extent_len_t get_node_size() const override { return extent.get_length(); }
  // 查询访问器保留的写入模式。
  nextent_state_t get_extent_state() const override { return extent.get_state(); }
  // 在定位写入目标之前切换到事务可写版本。
  void prepare_mutate(context_t c) override { return extent.prepare_mutate(c); }
  // 层尾身份来自可变的节点头，分裂和合并都可能改变它。
  bool is_level_tail() const override { return extent.read().is_level_tail(); }

  // 检查节点至少有一个值，层尾内部节点有特殊计数规则。
  void validate_non_empty() const override {
    // 只有内部布局可能额外保存无键子地址。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      // 即使显式键数为零，尾地址本身也算一个值。
      if (is_level_tail()) {
        return;
      }
    }
    // 其他节点至少要有一个显式键才能通过非空检查。
    assert(!is_keys_empty());
  }

  // 只看首段键数，尾子地址不参与计数。
  bool is_keys_empty() const override { return extent.read().keys() == 0; }

  // 在节点非空的前提下判断是否仅剩一个值。
  bool has_single_value() const override {
    validate_non_empty();
    // 内部节点若有尾地址就不能再有显式键，否则须恰有一个完整键。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      return ((is_level_tail() && is_keys_empty()) ||
              (!is_level_tail() && stage_t::is_keys_one(extent.read())));
    } else {
      // 叶值与完整键一一对应，需递归检查各段。
      return stage_t::is_keys_one(extent.read());
    }
  }

  // 层号从节点头读取，叶节点为零。
  level_t level() const override { return extent.read().level(); }
  // 实际可插入的空闲字节已考虑尾槽占用。
  node_offset_t free_size() const override { return extent.read().free_size(); }
  // 按布局计算容量，最内段的层尾内部节点需扣去一个键的空间。
  extent_len_t total_size() const override { return extent.read().total_size(); }
  // 退役后访问器不再持有区间。
  bool is_extent_retired() const override { return extent.is_retired(); }

  // 取可供父节点保存的子树上界。
  std::optional<key_view_t> get_pivot_index() const override {
    // 最右子树通过无键尾槽寻址，不提供分隔键。
    if (is_level_tail()) {
      return std::nullopt;
    }
    // 其余节点必须有可用于界定范围的最大键。
    assert(!is_keys_empty());
    key_view_t pivot_index;
    // 只拼出最大键的视图，无需取回位置或值。
    stage_t::template get_largest_slot<false, true, false>(
        extent.read(), nullptr, &pivot_index, nullptr);
    return {pivot_index};
  }

  // 按键值区的字节占用判断是否值得尝试合并。
  bool is_size_underflow() const override {
    /**
     * There might be 2 node-merge strategies:
     *
     * The first is to rebalance and merge nodes and perfer tree fillness as
     * much as possible in order to save space and improve key density for
     * lookup, in exchange to the efforts of frequent merge, split and
     * rebalance. These operations cannot benefit from seastore deltas because
     * they are allocating fresh extents which need to be write into the
     * journal as a whole, making write amplification much larger.
     *
     * The second is to delay rebalance and merge. When submit the transaction,
     * simple insert and erase only need to append delta including just enough
     * information about the inserted/erase item. The downside is tree fillness
     * is not as good as the first strategy.
     *
     * Currently the decision is the second way by delaying merge until the
     * node is 1/4 full, so that:
     * - After a split operation (making the node at least 1/2 full):
     *   - The next merge need to erase items taking at least 1/4 space;
     *   - The next split need to insert items taking at most 1/2 space;
     * - After a merge operation (making the node at least 1/2 full):
     *   - The next merge need to erase items taking at least 1/4 space;
     *   - The next split need to insert items taking at most 1/2 space;
     * - TODO: before node rebalance is implemented, the node size can be below
     *   the underflow limit if it cannot be merged with peers;
     */
    auto& node_stage = extent.read();
    // 用首槽之前的开销作为基数，从用量和容量中同时扣除。
    size_t empty_size = node_stage.size_before(0);
    // 计算已使用的键值字节数，不能用键数代替变长字段大小。
    size_t filled_kv_size = filled_size() - empty_size;
    // 以布局容量为分母基准，排除空节点也要占用的空间。
    size_t full_kv_size = node_stage.total_size() - empty_size;
    // 等于四分之一也算下溢，能否合并仍取决于左右块合计大小。
    return filled_kv_size <= full_kv_size / 4;
  }

  // 删除前将通用位置裁成当前布局的分段位置。
  std::tuple<match_stage_t, search_position_t>
  erase(const search_position_t& pos) override {
    LOG_PREFIX(OTree::Layout::erase);
    SUBDEBUG(seastore_onode, "begin at erase_pos({}) ...", pos);
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::trace))) {
      std::ostringstream sos;
      dump(sos);
      SUBTRACE(seastore_onode, "-- dump\n{}", sos.str());
    }
    // 访问器先按需记录删除，再返回受影响阶段和调整跟踪所需的位置。
    auto [stage, next_or_last_pos] = extent.erase_replayable(cast_down<STAGE>(pos));
    SUBDEBUG(seastore_onode, "done  at erase_stage={}, n/l_pos({})", stage, next_or_last_pos);
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::trace))) {
      std::ostringstream sos;
      dump(sos);
      SUBTRACE(seastore_onode, "-- dump\n{}", sos.str());
    }
#ifndef NDEBUG
    if (!is_keys_empty()) {
      validate_layout();
    }
#endif
    // 将局部下标补回通用位置，保留末尾哨兵语义。
    return {stage, normalize(std::move(next_or_last_pos))};
  }

  // 在分配替代左块之前估算左右节点合并后的实际用量。
  std::tuple<match_stage_t, std::size_t> evaluate_merge(
      NodeImpl& _right_node) override {
    auto& left_node_stage = extent.read();
    // 以相同模板解释右块，才能比较边界处可合并的键段。
    auto& right_node = dynamic_cast<NodeLayoutT&>(_right_node);
    auto& right_node_stage = right_node.extent.read();

    // 两块必须同角色同布局，且左块有显式最大键和右邻。
    assert(NODE_TYPE == _right_node.node_type());
    assert(FIELD_TYPE == _right_node.field_type());
    assert(!is_level_tail());
    assert(!is_keys_empty());

    // 衔接阶段决定从哪一层开始追加右侧内容。
    match_stage_t merge_stage;
    // 记录合并后省掉的重复字节数。
    node_offset_t size_comp;
    // 无显式键的右块只能贡献独立的尾子地址。
    if (right_node.is_keys_empty()) {
      if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
        // 确认右块是内部层尾，按最外段衔接。
        assert(right_node.is_level_tail());
        merge_stage = STAGE;
        // 右节点头无需复制，仍要计入尾地址本身。
        size_comp = right_node_stage.header_size();
      } else {
        // 空叶块不适用此合并路径。
        ceph_abort_msg("impossible path");
      }
    } else {
      key_view_t left_pivot_index;
      // 提取左侧最大键，与右侧起始键比较共享前缀。
      stage_t::template get_largest_slot<false, true, false>(
          left_node_stage, nullptr, &left_pivot_index, nullptr);
      // 递归计算衔接阶段和可省去的头部及前缀开销。
      std::tie(merge_stage, size_comp) = stage_t::evaluate_merge(
          left_pivot_index, right_node_stage);
    }
    // 左右都按已用字节计量，不能把各自的空闲区相加。
    auto size_left = filled_size();
    auto size_right = right_node.filled_size();
    assert(size_right > size_comp);
    // 扣除重复内容后交由上层与左块容量比较。
    std::size_t merge_size = size_left + size_right - size_comp;
    return {merge_stage, merge_size};
  }

  // 上层已取得可整块写入的左块，这里直接追加右块内容。
  search_position_t merge(
      NodeExtentMutable& mut,
      NodeImpl& _right_node,
      match_stage_t merge_stage,
      extent_len_t merge_size) override {
    LOG_PREFIX(OTree::Layout::merge);

    // 使用重建后的左视图和仍存活的右视图完成复制。
    auto& left_node_stage = extent.read();
    auto& right_node = dynamic_cast<NodeLayoutT&>(_right_node);
    auto& right_node_stage = right_node.extent.read();
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::debug))) {
      {
        std::ostringstream sos;
        dump(sos);
        SUBDEBUG(seastore_onode, "-- left node dump\n{}", sos.str());
      }
      {
        std::ostringstream sos;
        right_node.dump(sos);
        SUBDEBUG(seastore_onode, "-- right node dump\n{}", sos.str());
      }
    }

    // 直接拼接要求布局一致，左块尚未成为层尾。
    assert(NODE_TYPE == _right_node.node_type());
    assert(FIELD_TYPE == _right_node.field_type());
    assert(!is_level_tail());
    assert(!is_keys_empty());

    // 若右邻原为最右节点，合并后左块接替其身份。
    if (right_node.is_level_tail()) {
      // 先改头部，使尾地址按层尾布局定位。
      node_stage_t::update_is_level_tail(mut, left_node_stage, true);
      build_name();
    }
    position_t left_last_pos;
    // 保存追加前的末键位置，供上层迁移右块的跟踪关系。
    stage_t::template get_largest_slot<true, false, false>(
        left_node_stage, &left_last_pos, nullptr, nullptr);

    // 右块没有显式键时无需遍历任何键段。
    if (right_node.is_keys_empty()) {
      // 这种情况只允许内部节点保留一个无键尾地址。
      if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
        assert(right_node.is_level_tail());
        // 取出右侧唯一的子地址。
        laddr_t tail_value = right_node_stage.get_end_p_laddr()->value;
        // 按左块新布局确定尾槽并写入该地址。
        auto p_write = left_node_stage.get_end_p_laddr();
        mut.copy_in_absolute((void*)p_write, tail_value);
      } else {
        // 叶节点没有独立的尾子地址可复制。
        ceph_abort_msg("impossible path");
      }
    } else {
      // 以键视图从右块搬入现有条目。
      typename stage_t::template StagedAppender<KeyT::VIEW> left_appender;
      // 在估算出的共享阶段打开左侧末尾，避免重复写入前缀。
      left_appender.init_tail(&mut, left_node_stage, merge_stage);

      // 从右块首项开始遍历，直到全部内容都被追加。
      typename stage_t::StagedIterator right_append_at;
      right_append_at.set(right_node_stage);

      // 使用独立的结束位置，因为追加会改写目标下标。
      auto pos_end = position_t::end();
      // 按分段边界把剩余内容接到左块。
      stage_t::template append_until<KeyT::VIEW>(
          right_append_at, left_appender, pos_end, STAGE);
      // 确认右侧已耗尽，再收束嵌套容器并回填布局。
      assert(right_append_at.is_end());
      left_appender.wrap();
    }

    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::debug))) {
      std::ostringstream sos;
      dump(sos);
      SUBDEBUG(seastore_onode, "-- merged node dump\n{}", sos.str());
    }
    // 用最终占用检查合并前的空间估算。
    assert(merge_size == filled_size());
    // 返回左块原末槽位置，便于上层换算迁入条目的位置。
    return normalize(std::move(left_last_pos));
  }

  // 合并需要另一块的字节，先取得无需记录跨块增量的新块。
  eagain_ifuture<NodeExtentMutable>
  rebuild_extent(context_t c) override {
    // 用于重建的节点必须有首键以生成分配提示。
    assert(!is_keys_empty());
    key_view_t first_index;
    // 只读取首键，不需要对应值。
    stage_t::template get_slot<true, false>(
        extent.read(), position_t::begin(), &first_index, nullptr);
    // 从首键生成逻辑地址分配提示。
    auto hint = first_index.create_onode_hint();
    // 等待访问器完成必要的换块和旧区间退役。
    return extent.rebuild(c, hint).si_then([this] (auto mut) {
      // addr may change
      build_name();
      // 交还可直接追加的写视图。
      return mut;
    });
  }

  // 将节点移交给后端的事务退役路径。
  eagain_ifuture<> retire_extent(context_t c) override {
    return extent.retire(c);
  }

  // 转成层尾时由访问器决定是否记录操作码。
  search_position_t make_tail() override {
    // 内部节点还需迁移末槽子地址，保留其旧位置。
    auto&& ret = extent.make_tail_replayable();
    // is_level_tail is changed
    build_name();
    // 将局部结果转换成跟踪层使用的完整位置。
    return normalize(std::move(ret));
  }

  node_stats_t get_stats() const override {
    node_stats_t stats;
    auto& node_stage = extent.read();
    key_view_t index_key;
    if (!is_keys_empty()) {
      stage_t::get_stats(node_stage, stats, index_key);
    }
    stats.size_persistent = extent.get_length();
    stats.size_filled = filled_size();
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      if (is_level_tail()) {
        stats.size_logical += sizeof(value_t);
        stats.size_value += sizeof(value_t);
        stats.num_kvs += 1;
      }
    }
    return stats;
  }

  std::ostream& dump(std::ostream& os) const override {
    auto& node_stage = extent.read();
    auto p_start = node_stage.p_start();
    dump_brief(os);
    auto stats = get_stats();
    os << " num_kvs=" << stats.num_kvs
       << ", logical=" << stats.size_logical
       << "B, overhead=" << stats.size_overhead
       << "B, value=" << stats.size_value << "B";
    os << ":\n  header: " << node_stage_t::header_size() << "B";
    size_t size = 0u;
    if (!is_keys_empty()) {
      stage_t::dump(node_stage, os, "  ", size, p_start);
    } else {
      size += node_stage_t::header_size();
      if (NODE_TYPE == node_type_t::LEAF || !node_stage.is_level_tail()) {
        os << " empty!";
      }
    }
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      if (node_stage.is_level_tail()) {
        size += sizeof(laddr_t);
        auto value_ptr = node_stage.get_end_p_laddr();
        int offset = reinterpret_cast<const char*>(value_ptr) - p_start;
        os << "\n  tail value: "
           << laddr_t(value_ptr->value)
           << " " << size << "B"
           << "  @" << offset << "B";
      }
    }
    assert(size == filled_size());
    return os;
  }

  std::ostream& dump_brief(std::ostream& os) const override {
    os << name
       << "(filled=" << filled_size() << "B"
       << ", free=" << extent.read().free_size() << "B)";
    return os;
  }

  const std::string& get_name() const override { return name; }

  void validate_layout() const override {
#ifndef NDEBUG
    stage_t::validate(extent.read());
#endif
  }

  void test_copy_to(NodeExtentMutable& to) const override {
    extent.test_copy_to(to);
  }

  void test_set_tail(NodeExtentMutable& mut) override {
    node_stage_t::update_is_level_tail(mut, extent.read(), true);
    build_name();
  }

  /*
   * Common
   */
  // 按需读取显式槽，避免在只要值时拼装完整键。
  void get_slot(const search_position_t& pos,
                key_view_t* p_index_key = nullptr,
                const value_t** pp_value = nullptr) const override {
    // 空块和无键尾槽都不能按普通槽解引用。
    assert(!is_keys_empty());
    assert(!pos.is_end());
    // 同时请求键值时在一次分段遍历中取齐。
    if (p_index_key && pp_value) {
      stage_t::template get_slot<true, true>(
          extent.read(), cast_down<STAGE>(pos), p_index_key, pp_value);
    } else if (!p_index_key && pp_value) {
      // 只取子地址或值头时跳过键视图构造。
      stage_t::template get_slot<false, true>(
          extent.read(), cast_down<STAGE>(pos), nullptr, pp_value);
    } else if (p_index_key && !pp_value) {
      // 只读索引键时无需输出值指针。
      stage_t::template get_slot<true, false>(
          extent.read(), cast_down<STAGE>(pos), p_index_key, nullptr);
    } else {
      // 两个输出都为空时没有可执行的取槽操作。
      ceph_abort_msg("impossible path");
    }
#ifndef NDEBUG
    if (pp_value) {
      assert((const char*)(*pp_value) - extent.read().p_start() <
             extent.get_length());
    }
#endif
  }

  // 回退到前驱并原地改写位置，调用者须保证当前槽不是首槽。
  void get_prev_slot(search_position_t& pos,
                     key_view_t* p_index_key = nullptr,
                     const value_t** pp_value = nullptr) const override {
    assert(!is_keys_empty());
    assert(!pos.is_end());
    // 借用有效下标部分，让递归退位直接反映到调用方位置。
    auto& _pos = cast_down<STAGE>(pos);
#ifndef NDEBUG
    auto nxt_pos = _pos;
#endif
    // 当前只支持取前驱值，跨前缀时会落到上一组的末槽。
    if (!p_index_key && pp_value) {
      stage_t::template get_prev_slot<false, true>(
          extent.read(), _pos, nullptr, pp_value);
    } else {
      // 其他输出组合尚未实现，不能按成功返回。
      ceph_abort_msg("not implemented");
    }
#ifndef NDEBUG
    auto _nxt_pos = _pos;
    stage_t::template get_next_slot<false, false>(
        extent.read(), _nxt_pos, nullptr, nullptr);
    assert(nxt_pos == _nxt_pos);
#endif
  }

  // 在本节点内向后推进，跨节点查找由上层接续。
  void get_next_slot(search_position_t& pos,
                     key_view_t* p_index_key = nullptr,
                     const value_t** pp_value = nullptr) const override {
    // 输入必须指向已有显式槽。
    assert(!is_keys_empty());
    assert(!pos.is_end());
    bool find_next;
    // 请求完整键值时递归回填各段键视图。
    if (p_index_key && pp_value) {
      find_next = stage_t::template get_next_slot<true, true>(
          extent.read(), cast_down<STAGE>(pos), p_index_key, pp_value);
    } else if (!p_index_key && pp_value) {
      // 只取值时同样推进下标，省去键的拼装。
      find_next = stage_t::template get_next_slot<false, true>(
          extent.read(), cast_down<STAGE>(pos), nullptr, pp_value);
    } else {
      // 当前不支持不取值的后继查询。
      ceph_abort_msg("not implemented");
    }
    // 递归返回真表示所有段均已耗尽，应交给上层寻找后继。
    if (find_next) {
      pos = search_position_t::end();
    }
  }

  // 定位最大显式键，输出位置时把布局省去的前缀下标补零。
  void get_largest_slot(search_position_t* p_pos = nullptr,
                        key_view_t* p_index_key = nullptr,
                        const value_t** pp_value = nullptr) const override {
    // 必须有带键槽，不能用独立尾地址替代。
    assert(!is_keys_empty());
    // 遍历末槽时同时回填位置、键和值。
    if (p_pos && p_index_key && pp_value) {
      stage_t::template get_largest_slot<true, true, true>(
          extent.read(), &cast_down_fill_0<STAGE>(*p_pos), p_index_key, pp_value);
    } else if (!p_pos && p_index_key && !pp_value) {
      // 只为父索引提取最大键时略过位置和值。
      stage_t::template get_largest_slot<false, true, false>(
          extent.read(), nullptr, p_index_key, nullptr);
    } else if (p_pos && !p_index_key && pp_value) {
      // 迁移尾地址只需要原位置和值。
      stage_t::template get_largest_slot<true, false, true>(
          extent.read(), &cast_down_fill_0<STAGE>(*p_pos), nullptr, pp_value);
    } else if (p_pos && !p_index_key && !pp_value) {
      // 确定合并边界时只记录左侧末槽位置。
      stage_t::template get_largest_slot<true, false, false>(
          extent.read(), &cast_down_fill_0<STAGE>(*p_pos), nullptr, nullptr);
    } else {
      // 未列出的输出组合不能走此接口。
      ceph_abort_msg("not implemented");
    }
  }


  // 在本节点分段查找下界，为下层搜索或叶插入保留匹配历史。
  lookup_result_t<NODE_TYPE> lower_bound(
      const key_hobj_t& key, MatchHistory& history,
      key_view_t* index_key=nullptr, marker_t={}) const override {
    auto& node_stage = extent.read();
    // 空叶根可以直接给出末尾，不应访问首槽。
    if constexpr (NODE_TYPE == node_type_t::LEAF) {
      if (unlikely(is_keys_empty())) {
        // 把最外层比较历史设为小于，标记空叶上的首次查找。
        history.set<STAGE_LEFT>(MatchKindCMP::LT);
        return lookup_result_t<NODE_TYPE>::end();
      }
    }
    // 其余查找要求至少有一个显式键。
    assert(!is_keys_empty());

    typename stage_t::result_t result_raw;
    // 上层需要候选分隔键时，在查找过程中同步拼装键视图。
    if (index_key) {
      result_raw = stage_t::template lower_bound<true>(
          node_stage, key, history, index_key);
#ifndef NDEBUG
      if (!result_raw.is_end()) {
        key_view_t index;
        stage_t::template get_slot<true, false>(
            node_stage, result_raw.position, &index, nullptr);
        assert(index == *index_key);
      }
#endif
    } else {
      // 只需位置和值时省去键视图输出。
      result_raw = stage_t::lower_bound(node_stage, key, history);
    }
#ifndef NDEBUG
    if (result_raw.is_end()) {
      assert(result_raw.mstat == MSTAT_END);
    } else {
      key_view_t index;
      stage_t::template get_slot<true, false>(
          node_stage, result_raw.position, &index, nullptr);
      assert_mstat(key, index, result_raw.mstat);
    }
#endif

    // calculate MSTAT_LT3
    // 第零种布局把分片、池和哈希合在同一个固定字段里。
    if constexpr (FIELD_TYPE == field_type_t::N0) {
      // currently only internal node checks mstat
      // 内部路由需要进一步区分是哪一部分首先出现差异。
      if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
        // 只有差异落在这个组合字段时才需细分。
        if (result_raw.mstat == MSTAT_LT2) {
          // 单独比较分片和池，不让哈希差异影响外层判断。
          auto cmp =
              key <=> node_stage[result_raw.position.index].shard_pool;
          assert(cmp != std::strong_ordering::greater);
          // 分片或池已较小时把匹配状态提升到最外层。
          if (cmp != 0) {
            result_raw.mstat = MSTAT_LT3;
          }
        }
      }
    }

    // 统一不同布局的位置层数，供节点层复用同一查找结果。
    auto result = normalize(std::move(result_raw));
    // 超过最大显式键时，正常路由应已到达层尾。
    if (result.is_end()) {
      assert(node_stage.is_level_tail());
      assert(result.p_value == nullptr);
      // 内部节点仍需沿尾地址下降，叶节点则保留空值指针。
      if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
        result.p_value = node_stage.get_end_p_laddr();
      }
    } else {
      // 命中普通候选槽必须带回对应值。
      assert(result.p_value != nullptr);
    }
    return result;
  }

  // 对已确认空间充足的节点执行插入并回填实际位置。
  const value_t* insert(
      const full_key_t<KEY_TYPE>& key, const value_input_t& value,
      search_position_t& insert_pos, match_stage_t& insert_stage,
      node_offset_t& insert_size) override {
    LOG_PREFIX(OTree::Layout::insert);
    SUBDEBUG(seastore_onode,
        "begin at insert_pos({}), insert_stage={}, insert_size={}B ...",
        insert_pos, insert_stage, insert_size);
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::trace))) {
      std::ostringstream sos;
      dump(sos);
      SUBTRACE(seastore_onode, "-- dump\n{}", sos.str());
    }
    // 将位置引用裁到本布局的起始段，访问器负责先记录再修改。
    auto ret = extent.template insert_replayable<KEY_TYPE>(
        key, value, cast_down<STAGE>(insert_pos), insert_stage, insert_size);
    SUBDEBUG(seastore_onode,
        "done  at insert_pos({}), insert_stage={}, insert_size={}B",
        insert_pos, insert_stage, insert_size);
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::trace))) {
      std::ostringstream sos;
      dump(sos);
      SUBTRACE(seastore_onode, "-- dump\n{}", sos.str());
    }
    validate_layout();
#ifndef NDEBUG
    key_view_t index;
    get_slot(insert_pos, &index, nullptr);
    assert(index == key);
#endif
    // 返回当前块内的新值指针，供跟踪层登记。
    return ret;
  }

  // 将原块分成左右两块，同时把新键写入选定一侧。
  std::tuple<search_position_t, bool, const value_t*> split_insert(
      NodeExtentMutable& right_mut, NodeImpl& _right_impl,
      const full_key_t<KEY_TYPE>& key, const value_input_t& value,
      search_position_t& _insert_pos, match_stage_t& insert_stage,
      node_offset_t& insert_size) override {
    LOG_PREFIX(OTree::Layout::split_insert);
    // 右块必须与原块同角色同布局，才能直接复制分段内容。
    assert(_right_impl.node_type() == NODE_TYPE);
    assert(_right_impl.field_type() == FIELD_TYPE);
    auto& right_impl = dynamic_cast<NodeLayoutT&>(_right_impl);
    SUBDEBUG(seastore_onode,
        "begin at insert_pos({}), insert_stage={}, insert_size={}B ...",
        _insert_pos, insert_stage, insert_size);
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::debug))) {
      std::ostringstream sos;
      dump(sos);
      SUBDEBUG(seastore_onode, "-- dump\n{}", sos.str());
    }
#ifdef UNIT_TESTS_BUILT
    auto insert_stage_pre = insert_stage;
#endif

    // 借用位置的有效部分，分裂定位和追加会修改这些下标。
    auto& insert_pos = cast_down<STAGE>(_insert_pos);
    auto& node_stage = extent.read();
    // 保留原块的截断边界，稍后还需用于增量编码。
    typename stage_t::StagedIterator split_at;
    // 标记新键属于左块还是新建的右块。
    bool is_insert_left;
    // 记录推算出的左块实际字节数，最后与写入结果核对。
    size_t split_size;
    // 目标字节数用于找分裂点，键段边界可能使实际大小偏离目标。
    size_t target_split_size;
    {
      // 将固定开销和可分配到两侧的键值用量分开。
      size_t empty_size = node_stage.size_before(0);
      size_t filled_kv_size = filled_size() - empty_size;
      /** NODE_BLOCK_SIZE considerations
       *
       * Generally,
       * target_split_size = (filled_size + insert_size) / 2
       * We can have two locate_split() strategies:
       * A. the simpler one is to locate the largest split position where
       *    the estimated left_node_size <= target_split_size;
       * B. the fair one takes a further step to calculate the next slot of
       *    P KiB, and if left_node_size + P/2 < target_split_size, compensate
       *    the split position to include the next slot;
       *
       * Say that the node_block_size = N KiB, the largest allowed
       * insert_size = 1/I * N KiB (I > 1). We want to identify the minimal 'I'
       * that won't lead to "double split" effect, meaning after a split,
       * the right node size is still larger than N KiB and need to split
       * again. I think "double split" makes split much more complicated and
       * we can no longer identify whether the node is safe under concurrent
       * operations.
       *
       * We need to evaluate the worst case in order to identify 'I'. This means:
       * - filled_size ~= N KiB
       * - insert_size == N/I KiB
       * - target_split_size ~= (I+1)/2I * N KiB
       * To simplify the below calculations, node_block_size is normalized to 1.
       *
       * With strategy A, the worst case is when left_node_size cannot include
       * the next slot that will just overflow the target_split_size:
       * - left_node_size + 1/I ~= (I+1)/2I
       * - left_node_size ~= (I-1)/2I
       * - right_node_size ~= 1 + 1/I - left_node_size ~= (I+3)/2I
       * The right_node_size cannot larger than the node_block_size in the
       * worst case, which means (I+3)/2I < 1, so I > 3, meaning the largest
       * possible insert_size must be smaller than 1/3 of the node_block_size.
       *
       * With strategy B, the worst case is when left_node_size cannot include
       * the next slot that will just overflow the threshold
       * target_split_size - 1/2I, thus:
       * - left_node_size ~= (I+1)/2I - 1/2I ~= 1/2
       * - right_node_size ~= 1 + 1/I - 1/2 ~= (I+2)/2I < node_block_size(1)
       * - I > 2
       * This means the largest possible insert_size must be smaller than 1/2 of
       * the node_block_size, which is better than strategy A.
       *
       * In order to avoid "double split", there is another side-effect we need
       * to take into consideration: if split happens with snap-gen indexes, the
       * according ns-oid string needs to be copied to the right node. That is
       * to say: right_node_size + string_size < node_block_size.
       *
       * Say that the largest allowed string size is 1/S of the largest allowed
       * insert_size N/I KiB. If we go with stragety B, and when split happens
       * with snap-gen indexes and split just overflow the target_split_size:
       * - left_node_size  ~= target_split_size - 1/2 * (1/I - 1/IS)
       *                   ~= 1/2 + 1/2IS
       * - right_node_size ~= 1 + 1/I - left_node_size + 1/IS
       *                   ~= 1/2 + 1/I + 1/2IS < 1
       * - I > 2 + 1/S (S > 1)
       *
       * Now back to NODE_BLOCK_SIZE calculation, if we have limits of at most
       * X KiB ns-oid string and Y KiB of value to store in this BTree, then:
       * - largest_insert_size ~= X+Y KiB
       * - 1/S == X/(X+Y)
       * - I > (3X+2Y)/(X+Y)
       * - node_block_size(N) == I * insert_size > 3X+2Y KiB
       *
       * In conclusion,
       * (TODO) the current node block size (4 KiB) is too small to
       * store entire 2 KiB ns-oid string. We need to consider a larger
       * node_block_size.
       *
       * We are setting X = Y = 640 B in order not to break the current
       * implementations with 4KiB node.
       *
       * (TODO) Implement smarter logics to check when "double split" happens.
       */
      // 把新键的空间需求计入二等分，再补回左块自身的固定开销。
      target_split_size = empty_size + (filled_kv_size + insert_size) / 2;
      // 单次新增必须小于键值容量的一半，限制分裂后再次溢出的风险。
      assert(insert_size < (node_stage.total_size() - empty_size) / 2);

      // 新键归属先保持未定，由递归定位在确定边界时填写。
      std::optional<bool> _is_insert_left;
      // 从原块起点初始化分裂迭代器并从零累计左侧用量。
      split_at.set(node_stage);
      split_size = 0;
      // 连同待插入键一起定位边界，按字节而非键数平衡两侧。
      bool locate_nxt = stage_t::recursively_locate_split_inserted(
          split_size, 0, target_split_size, insert_pos,
          insert_stage, insert_size, _is_insert_left, split_at);
      // 定位完成后必须已判定新键属于哪一侧。
      is_insert_left = *_is_insert_left;
      SUBDEBUG(seastore_onode,
          "-- located split_at({}), insert_pos({}), is_insert_left={}, "
          "split_size={}B(target={}B, current={}B)",
          split_at, insert_pos, is_insert_left,
          split_size, target_split_size, filled_size());
      // split_size can be larger than target_split_size in strategy B
      // assert(split_size <= target_split_size);
      // 最外层仍要求前进时，分裂边界位于现有末槽之后。
      if (locate_nxt) {
        assert(insert_stage == STAGE);
        assert(split_at.get().is_last());
        // 将迭代器转成末尾，使新增位置与该边界一致。
        split_at.set_end();
        assert(insert_pos.index == split_at.index());
      }
    }

    // 用副本推进复制进度，原分裂点保留给左块截断。
    auto append_at = split_at;
    // TODO(cross-node string dedup)
    // 在新分配的空右块上构造追加器。
    typename stage_t::template StagedAppender<KEY_TYPE> right_appender;
    right_appender.init_empty(&right_mut, right_mut.get_write());
    // 返回值最终指向实际容纳新键的那一块。
    const value_t* p_value = nullptr;
    // 新键归右时，先复制分裂点到插入点之前的原条目。
    if (!is_insert_left) {
      // right node: append [start(append_at), insert_pos)
      // 追加同时将插入位置换算为右块内的下标。
      stage_t::template append_until<KEY_TYPE>(
          append_at, right_appender, insert_pos, insert_stage);
      SUBDEBUG(seastore_onode,
          "-- right appended until "
          "insert_pos({}), insert_stage={}, insert/append the rest ...",
          insert_pos, insert_stage);
      // right node: append [insert_pos(key, value)]
      // 判断新键是否成为右块首项，决定怎样衔接前缀。
      bool is_front_insert = (insert_pos == position_t::begin());
      // 把新键写入右块并取得新槽指针，继续保留源迭代器进度。
      [[maybe_unused]] bool is_end = stage_t::template append_insert<KEY_TYPE>(
          key, value, append_at, right_appender,
          is_front_insert, insert_stage, p_value);
      // 核对插入过程是否已走到源块末尾。
      assert(append_at.is_end() == is_end);
    } else {
      SUBDEBUG(seastore_onode, "-- right appending ...");
    }

    // right node: append (insert_pos, end)
    // 新键归左时从分裂点开始，归右时从刚才停止的位置继续。
    auto pos_end = position_t::end();
    // 将尚未搬走的原条目全部追加到右块。
    stage_t::template append_until<KEY_TYPE>(
        append_at, right_appender, pos_end, STAGE);
    // 必须先完成右块复制和收尾，才能破坏左块中的源内容。
    assert(append_at.is_end());
    right_appender.wrap();
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::debug))) {
      std::ostringstream sos;
      right_impl.dump(sos);
      SUBDEBUG(seastore_onode, "-- right node dump\n{}", sos.str());
    }
    right_impl.validate_layout();

    // mutate left node
    // 根据新键归属选择原块需要重放的操作。
    if (is_insert_left) {
      SUBDEBUG(seastore_onode,
          "-- left trim/insert at insert_pos({}), insert_stage={} ...",
          insert_pos, insert_stage);
      // 新键归左，先截断再插入，只有修改副本才把两步编码为一条增量。
      p_value = extent.template split_insert_replayable<KEY_TYPE>(
          split_at, key, value, insert_pos, insert_stage, insert_size);
#ifndef NDEBUG
      key_view_t index;
      get_slot(_insert_pos, &index, nullptr);
      assert(index == key);
#endif
    } else {
      SUBDEBUG(seastore_onode, "-- left trim ...");
#ifndef NDEBUG
      key_view_t index;
      right_impl.get_slot(_insert_pos, &index, nullptr);
      assert(index == key);
#endif
      // 新键已在右块，原块只需截断，不能再插一次。
      extent.split_replayable(split_at);
    }
    // 右块继承层尾身份时左块已不再是层尾。
    if (right_impl.is_level_tail()) {
      // is_level_tail of left is changed by split/split_insert
      build_name();
    }
    if (unlikely(LOGGER(seastore_onode).is_enabled(seastar::log_level::debug))) {
      std::ostringstream sos;
      dump(sos);
      SUBDEBUG(seastore_onode, "-- left node dump\n{}", sos.str());
    }
    validate_layout();
    // 两个分支都必须产出可供上层跟踪的新值。
    assert(p_value);

    // 把原分裂边界转换成节点层使用的完整位置。
    auto split_pos = normalize(split_at.get_pos());
    SUBDEBUG(seastore_onode,
        "done  at insert_pos({}), insert_stage={}, insert_size={}B, "
        "split_at({}), is_insert_left={}, split_size={}B(target={}B)",
        _insert_pos, insert_stage, insert_size, split_pos,
        is_insert_left, split_size, target_split_size);
    // 核实左块最终使用量与递归定位的预估相同。
    assert(split_size == filled_size());

#ifdef UNIT_TESTS_BUILT
    InsertType insert_type;
    search_position_t last_pos;
    if (is_insert_left) {
      stage_t::template get_largest_slot<true, false, false>(
          extent.read(), &cast_down_fill_0<STAGE>(last_pos), nullptr, nullptr);
    } else {
      node_stage_t right_stage{reinterpret_cast<FieldType*>(right_mut.get_write()),
                               right_mut.get_length()};
      stage_t::template get_largest_slot<true, false, false>(
          right_stage, &cast_down_fill_0<STAGE>(last_pos), nullptr, nullptr);
    }
    if (_insert_pos == search_position_t::begin()) {
      insert_type = InsertType::BEGIN;
    } else if (_insert_pos == last_pos) {
      insert_type = InsertType::LAST;
    } else {
      insert_type = InsertType::MID;
    }
    last_split = {split_pos, insert_stage_pre, is_insert_left, insert_type};
#endif
    // 上层先按分裂点迁移旧跟踪项，再按归属登记新槽。
    return {split_pos, is_insert_left, p_value};
  }

  /*
   * InternalNodeImpl
   */
  // 读取层尾内部节点中覆盖所有更大键的子地址。
  const laddr_packed_t* get_tail_value() const override {
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      // 非层尾没有独立的尾地址槽。
      assert(is_level_tail());
      return extent.read().get_end_p_laddr();
    } else {
      // 叶节点不能用内部路由接口读取值。
      ceph_abort_msg("impossible path");
    }
  }

  // 子节点分裂或合并后，按原位置修正父槽的逻辑地址。
  void replace_child_addr(
      const search_position_t& pos, laddr_t dst, laddr_t src) override {
    // 只有内部节点才有可替换的子地址。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      LOG_PREFIX(OTree::Layout::replace_child_addr);
      SUBDEBUG(seastore_onode, "update from {} to {} at pos({}) ...", src, dst, pos);
      const laddr_packed_t* p_value;
      // 末尾位置对应无键尾槽，不能按显式键下标查找。
      if (pos.is_end()) {
        assert(is_level_tail());
        p_value = get_tail_value();
      } else {
        // 普通位置只取地址指针，不拼装索引键。
        get_slot(pos, nullptr, &p_value);
      }
      // 先核对预期旧地址，防止把其他子树的路由改掉。
      assert(p_value->value == src);
      // 修改副本先记新地址和槽偏移，新分配的父块直接改槽。
      extent.update_child_addr_replayable(dst, const_cast<laddr_packed_t*>(p_value));
    } else {
      // 叶值不能作为子地址覆盖。
      ceph_abort_msg("impossible path");
    }
  }

  // 为内部节点新增路由项估算插入阶段和字节开销。
  std::tuple<match_stage_t, node_offset_t> evaluate_insert(
      const key_view_t& key, const laddr_t& value,
      search_position_t& insert_pos) const override {
    // 该重载只接受子树分隔键和逻辑地址。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      auto& node_stage = extent.read();
      match_stage_t insert_stage;
      node_offset_t insert_size;
      // 无显式键时首项不能复用前缀，必须从最外段开始。
      if (unlikely(is_keys_empty())) {
        assert(insert_pos.is_end());
        insert_stage = STAGE;
        // 计算完整键及子地址所需的空间。
        insert_size = stage_t::insert_size(key, value);
      } else {
        // 从候选位置比较相邻键，按可共享的前缀修正位置与开销。
        std::tie(insert_stage, insert_size) = stage_t::evaluate_insert(
            node_stage, key, value, cast_down<STAGE>(insert_pos), false);
      }
      return {insert_stage, insert_size};
    } else {
      // 叶节点应按值配置和查询历史估算空间。
      ceph_abort_msg("impossible path");
    }
  }

  /*
   * LeafNodeImpl
   */
  // 为叶值插入复用此前查找的匹配历史。
  std::tuple<match_stage_t, node_offset_t> evaluate_insert(
      const key_hobj_t& key, const value_config_t& value,
      const MatchHistory& history, match_stat_t mstat,
      search_position_t& insert_pos) const override {
    if constexpr (NODE_TYPE == node_type_t::LEAF) {
      // 空叶根只有末尾位置，首项必须写入所有键段。
      if (unlikely(is_keys_empty())) {
        assert(insert_pos.is_end());
        assert(is_level_tail());
        // 计算完整键、值头和载荷所需字节。
        return {STAGE, stage_t::insert_size(key, value)};
      } else {
        // 非空时按历史和差异段确定要新建的前缀与插入位置。
        return stage_t::evaluate_insert(
            key, value, history, mstat, cast_down<STAGE>(insert_pos));
      }
    } else {
      // 内部节点不接受叶值配置。
      ceph_abort_msg("impossible path");
    }
  }

  // 将叶值修改接到当前事务的写视图和可选增量记录器。
  std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  prepare_mutate_value_payload(context_t c) {
    return extent.prepare_mutate_value_payload(c);
  }

 private:
  // 包装已有区间时由访问器根据缓存状态建立读写视图。
  NodeLayoutT(NodeExtentRef extent) : extent{extent} {
#ifndef NDEBUG
    build_name();
#endif
  }

  // 计算包含头部和可能的尾地址在内的实际占用字节。
  extent_len_t filled_size() const {
    auto& node_stage = extent.read();
    // 取全部显式键之后的累计用量，与容量减空闲量交叉核对。
    auto ret = node_stage.size_before(node_stage.keys());
    assert(ret == node_stage.total_size() - node_stage.free_size());
    return ret;
  }

  // rebuild the name whenever addr, type, level, tail is changed
  void build_name() {
    // XXX: maybe also include the extent state
    std::ostringstream sos;
    sos << "Node" << NODE_TYPE << FIELD_TYPE
        << "@" << extent.get_laddr()
        << "+0x" << std::hex << extent.get_length() << std::dec
        << "Lv" << (unsigned)level()
        << (is_level_tail() ? "$" : "");
    name = sos.str();
  }

  // 持有当前区间及其布局视图，负责记录可重放的单块修改。
  extent_t extent;
  std::string name = "Node-N/A";
};

// 内部节点从分片、池和哈希组合字段开始。
using InternalNode0 = NodeLayoutT<node_fields_0_t, node_type_t::INTERNAL>;
// 哈希为首段时省略分片和池。
using InternalNode1 = NodeLayoutT<node_fields_1_t, node_type_t::INTERNAL>;
// 以变长名称为首段定位内部索引。
using InternalNode2 = NodeLayoutT<node_fields_2_t, node_type_t::INTERNAL>;
// 只剩快照和代次时采用专用的子地址数组。
using InternalNode3 = NodeLayoutT<internal_fields_3_t, node_type_t::INTERNAL>;
// 完整前缀叶布局用于初始空根。
using LeafNode0 = NodeLayoutT<node_fields_0_t, node_type_t::LEAF>;
// 哈希起始的叶布局仍以值头结束。
using LeafNode1 = NodeLayoutT<node_fields_1_t, node_type_t::LEAF>;
// 名称起始的叶布局省去外层固定字段。
using LeafNode2 = NodeLayoutT<node_fields_2_t, node_type_t::LEAF>;
// 最内段叶布局保存值头和载荷，区别于同编号的内部布局。
using LeafNode3 = NodeLayoutT<leaf_fields_3_t, node_type_t::LEAF>;

}
