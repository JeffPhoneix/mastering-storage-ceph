// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/logging.h"

#include "node_extent_manager.h"
#include "node_delta_recorder.h"
#include "node_layout_replayable.h"
#include "value.h"

#ifndef NDEBUG
#include "node_extent_manager/test_replay.h"
#endif

namespace crimson::os::seastore::onode {

/**
 * DeltaRecorderT
 *
 * Responsible to encode and decode delta, and apply delta for a specific node
 * layout.
 */
// 字段布局和节点角色决定增量格式，恢复时按节点头选择相同的模板特化。
template <typename FieldType, node_type_t NODE_TYPE>
class DeltaRecorderT final: public DeltaRecorder {
 public:
  // 正常修改和重放共用同一套节点字节操作。
  using layout_t = NodeLayoutReplayableT<FieldType, NODE_TYPE>;
  // 按字段类型解释当前节点缓冲区。
  using node_stage_t = typename layout_t::node_stage_t;
  // 位置只编码该布局实际存放的各段下标。
  using position_t = typename layout_t::position_t;
  // 分裂迭代器还携带截断嵌套容器所需的状态。
  using StagedIterator = typename layout_t::StagedIterator;
  // 内部节点输入子地址，叶节点输入值配置。
  using value_input_t = typename layout_t::value_input_t;
  // 供已有记录器与当前节点核对布局。
  static constexpr auto FIELD_TYPE = layout_t::FIELD_TYPE;

  ~DeltaRecorderT() override = default;

  // 在插入可能改写位置和大小之前保存原始参数。
  template <KeyT KT>
  void encode_insert(
      const full_key_t<KT>& key,
      const value_input_t& value,
      const position_t& insert_pos,
      const match_stage_t& insert_stage,
      const node_offset_t& insert_size) {
    // 先写操作码，后续字段严格按重放读取顺序追加。
    ceph::encode(node_delta_op_t::INSERT, encoded);
    // 键视图也要编码成可独立恢复的键，不能依赖原缓冲区。
    encode_key(key, encoded);
    // 按节点角色选择地址或值配置的编码。
    encode_value(value, encoded);
    // 保留各段下标，重放时无需重做整树查找。
    insert_pos.encode(encoded);
    // 记录从哪段开始新增键以及本次占用的字节数。
    ceph::encode(insert_stage, encoded);
    ceph::encode(insert_size, encoded);
  }

  // 新键落在右侧时，原节点只需要重放左侧截断。
  void encode_split(
      const StagedIterator& split_at,
      const char* p_node_start) {
    ceph::encode(node_delta_op_t::SPLIT, encoded);
    // 以原节点起点为基准保存分裂位置，允许恢复时缓冲区换址。
    split_at.encode(p_node_start, encoded);
  }

  // 新键留在左侧时，将截断和插入作为同一条操作记录。
  template <KeyT KT>
  void encode_split_insert(
      const StagedIterator& split_at,
      const full_key_t<KT>& key,
      const value_input_t& value,
      const position_t& insert_pos,
      const match_stage_t& insert_stage,
      const node_offset_t& insert_size,
      const char* p_node_start) {
    ceph::encode(node_delta_op_t::SPLIT_INSERT, encoded);
    // 先保存尚未截断时的迭代器，后续插入依赖这个边界。
    split_at.encode(p_node_start, encoded);
    // 编码新键及其对应的子地址或叶值配置。
    encode_key(key, encoded);
    encode_value(value, encoded);
    // 保留插入前的位置、阶段和字节数，供截断后重新调整。
    insert_pos.encode(encoded);
    ceph::encode(insert_stage, encoded);
    ceph::encode(insert_size, encoded);
  }

  // 更新父节点路由时只记录新地址和待改写的槽位置。
  void encode_update_child_addr(
      const laddr_t new_addr,
      const laddr_packed_t* p_addr,
      const char* p_node_start,
      extent_len_t node_size) {
    ceph::encode(node_delta_op_t::UPDATE_CHILD_ADDR, encoded);
    // 新地址是子节点的逻辑地址。
    ceph::encode(new_addr, encoded);
    // 槽的位置则是相对父节点首字节的距离，不能持久化进程指针。
    int node_offset = reinterpret_cast<const char*>(p_addr) - p_node_start;
    // 检查槽起点落在节点内部，完整写入范围由写视图检查。
    assert(node_offset > 0 && node_offset < (int)node_size);
    // 按十六位无符号字节偏移写入，与解码端的节点偏移类型一致。
    ceph::encode(static_cast<node_offset_t>(node_offset), encoded);
  }

  // 删除只需定位原槽，末尾位置也可表示无键尾子地址。
  void encode_erase(
      const position_t& erase_pos) {
    ceph::encode(node_delta_op_t::ERASE, encoded);
    // 记录移动其他键之前的分段位置。
    erase_pos.encode(encoded);
  }

  // 转为层尾所需的最后一个槽可由节点自身确定。
  void encode_make_tail() {
    ceph::encode(node_delta_op_t::MAKE_TAIL, encoded);
  }

  // 在线编码时由树的值构造器创建共享同一缓冲区的值记录器。
  static DeltaRecorderURef create_for_encode(const ValueBuilder& v_builder) {
    return std::unique_ptr<DeltaRecorder>(new DeltaRecorderT(v_builder));
  }

  // 恢复时树对象可能尚未建立，值重放器延迟到读出类型后创建。
  static DeltaRecorderURef create_for_replay() {
    return std::unique_ptr<DeltaRecorder>(new DeltaRecorderT());
  }

 protected:
  // 无参构造仅准备解码所需的基础状态。
  DeltaRecorderT() : DeltaRecorder() {}
  // 向基类传入构造器，使值修改可与结构修改交错记录。
  DeltaRecorderT(const ValueBuilder& vb) : DeltaRecorder(vb) {}
  // 校验记录器是否按正确的节点角色解释值。
  node_type_t node_type() const override { return NODE_TYPE; }
  // 字段布局还决定位置的层数和分裂迭代器格式。
  field_type_t field_type() const override { return FIELD_TYPE; }
  // 每次消费一条操作并推进共享迭代器，外层循环负责读完整个增量。
  void apply_delta(ceph::bufferlist::const_iterator& delta,
                   NodeExtentMutable& mut,
                   const NodeExtent& node) override {
    LOG_PREFIX(OTree::Extent::Replay);
    // 重放不能夹带待提交的在线修改。
    assert(is_empty());
    // 以前一条操作完成后的节点内容构造本次访问视图。
    node_stage_t stage(reinterpret_cast<const FieldType*>(mut.get_read()),
                       mut.get_length());
    node_delta_op_t op;
    try {
      // 操作码决定本轮要消费多少字段。
      ceph::decode(op, delta);
      switch (op) {
      // 普通插入直接使用编码时确定的搜索结果。
      case node_delta_op_t::INSERT: {
        SUBDEBUG(seastore_onode, "decoding INSERT ...");
        // 将两种来源的键统一还原为独立对象键。
        auto key = key_hobj_t::decode(delta);
        // 按模板确定的输入类型解码值。
        auto value = decode_value(delta);
        // 先恢复各段位置，再读插入阶段和所需字节数。
        auto insert_pos = position_t::decode(delta);
        match_stage_t insert_stage;
        ceph::decode(insert_stage, delta);
        node_offset_t insert_size;
        ceph::decode(insert_size, delta);
        SUBDEBUG(seastore_onode,
            "apply {}, {}, insert_pos({}), insert_stage={}, "
            "insert_size={}B ...",
            key, value, insert_pos, insert_stage, insert_size);
        // 与在线路径共用插入实现，使位置调整规则一致。
        layout_t::template insert<KeyT::HOBJ>(
          mut, stage, key, value, insert_pos, insert_stage, insert_size);
        break;
      }
      // 单独的分裂操作只改变当前块。
      case node_delta_op_t::SPLIT: {
        SUBDEBUG(seastore_onode, "decoding SPLIT ...");
        // 用恢复时的基址和长度重新定位分裂边界。
        auto split_at = StagedIterator::decode(
            mut.get_read(), mut.get_length(), delta);
        SUBDEBUG(seastore_onode, "apply split_at={} ...", split_at);
        // 截短左块，右块内容不从这条增量生成。
        layout_t::split(mut, stage, split_at);
        break;
      }
      // 组合操作必须先按原布局解出分裂点。
      case node_delta_op_t::SPLIT_INSERT: {
        SUBDEBUG(seastore_onode, "decoding SPLIT_INSERT ...");
        auto split_at = StagedIterator::decode(
            mut.get_read(), mut.get_length(), delta);
        // 接着恢复新键和值，字段顺序与组合编码一一对应。
        auto key = key_hobj_t::decode(delta);
        auto value = decode_value(delta);
        // 读出分裂前计算的位置和空间需求。
        auto insert_pos = position_t::decode(delta);
        match_stage_t insert_stage;
        ceph::decode(insert_stage, delta);
        node_offset_t insert_size;
        ceph::decode(insert_size, delta);
        SUBDEBUG(seastore_onode,
            "apply split_at={}, {}, {}, insert_pos({}), insert_stage={}, "
            "insert_size={}B ...",
            split_at, key, value, insert_pos, insert_stage, insert_size);
        // 先截短再插入，使落在左侧的新键参与最终布局。
        layout_t::template split_insert<KeyT::HOBJ>(
          mut, stage, split_at, key, value, insert_pos, insert_stage, insert_size);
        break;
      }
      // 仅更新父节点中的一个子地址，不改变键顺序。
      case node_delta_op_t::UPDATE_CHILD_ADDR: {
        SUBDEBUG(seastore_onode, "decoding UPDATE_CHILD_ADDR ...");
        laddr_t new_addr;
        // 先取子节点的新逻辑地址，再取父节点内的字节偏移。
        ceph::decode(new_addr, delta);
        node_offset_t update_offset;
        ceph::decode(update_offset, delta);
        // 从当前写缓冲区重新构造地址槽指针。
        auto p_addr = reinterpret_cast<laddr_packed_t*>(
            mut.get_write() + update_offset);
        SUBDEBUG(seastore_onode,
            "apply {} to offset {:#x} ...",
            new_addr, update_offset);
        // 经布局层核实内部节点角色并写回地址。
        layout_t::update_child_addr(mut, new_addr, p_addr);
        break;
      }
      // 删除位置以此前所有增量已应用为前提。
      case node_delta_op_t::ERASE: {
        SUBDEBUG(seastore_onode, "decoding ERASE ...");
        auto erase_pos = position_t::decode(delta);
        SUBDEBUG(seastore_onode, "apply erase_pos({}) ...", erase_pos);
        // 恢复只需修改节点字节，无需更新在线游标。
        layout_t::erase(mut, stage, erase_pos);
        break;
      }
      // 从当前布局推导尾槽，无需再读取参数。
      case node_delta_op_t::MAKE_TAIL: {
        SUBDEBUG(seastore_onode, "decoded MAKE_TAIL, apply ...");
        layout_t::make_tail(mut, stage);
        break;
      }
      // 值子操作在结构操作之间按原顺序执行。
      case node_delta_op_t::SUBOP_UPDATE_VALUE: {
        SUBDEBUG(seastore_onode, "decoding SUBOP_UPDATE_VALUE ...");
        node_offset_t value_header_offset;
        // 增量指向值头，载荷起点还要越过头部。
        ceph::decode(value_header_offset, delta);
        auto p_header = mut.get_read() + value_header_offset;
        // 读取已有值头中的类型和长度以限定写入范围。
        auto p_header_ = reinterpret_cast<const value_header_t*>(p_header);
        SUBDEBUG(seastore_onode, "update {} at {:#x} ...", *p_header_, value_header_offset);
        // 只把载荷子视图交给值重放器。
        auto payload_mut = p_header_->get_payload_mutable(mut);
        // 将载荷在整块内的字节偏移加到节点逻辑地址上，得到值地址。
        auto value_addr = node.get_laddr() + payload_mut.get_node_offset();
        // 值类型负责消费自己的增量，返回后继续解码节点操作。
        get_value_replayer(p_header_->magic)->apply_value_delta(
            delta, payload_mut, value_addr);
        break;
      }
      // 未知操作的字段长度不可推断，不能跳过后继续重放。
      default:
        SUBERROR(seastore_onode,
            "got unknown op {} when replay {}",
            op, node);
        ceph_abort_msg("fatal error");
      }
    // 解码失败时节点可能已应用前序操作，直接终止恢复。
    } catch (buffer::error& e) {
      SUBERROR(seastore_onode,
          "got decode error {} when replay {}",
          e.what(), node);
      ceph_abort_msg("fatal error");
    }
  }

 private:
  // 根据值头的魔数延迟选择重放器，后续同类操作复用它。
  ValueDeltaRecorder* get_value_replayer(value_magic_t magic) {
    // Replay procedure is independent of Btree and happens at lower level in
    // seastore. There is no ValueBuilder so the recoder needs to build the
    // ValueDeltaRecorder by itself.
    // 已选定的重放器只能继续解释同一类型。
    if (value_replayer) {
      // 魔数变化会导致按错误格式消费后续字节，必须终止。
      if (value_replayer->get_header_magic() != magic) {
        ceph_abort_msgf("OTree::Extent::Replay: value magic mismatch %x != %x",
                        value_replayer->get_header_magic(), magic);
      }
    } else {
      // 无需持有树实例，按磁盘值类型创建对应实现。
      value_replayer = build_value_recorder_by_type(encoded, magic);
      // 未知值类型没有可用的恢复路径。
      if (!value_replayer) {
        ceph_abort_msgf("OTree::Extent::Replay: got unexpected value magic = %x",
                        magic);
      }
    }
    return value_replayer.get();
  }

  // 按输入类型选定插入记录中的值字段格式。
  void encode_value(const value_input_t& value, ceph::bufferlist& encoded) const {
    // 内部槽直接记录子树逻辑地址。
    if constexpr (std::is_same_v<value_input_t, laddr_t>) {
      // NODE_TYPE == node_type_t::INTERNAL
      ceph::encode(value, encoded);
    } else if constexpr (std::is_same_v<value_input_t, value_config_t>) {
      // 叶槽记录创建值所需的配置，载荷改动另走值子操作。
      // NODE_TYPE == node_type_t::LEAF
      value.encode(encoded);
    } else {
      // 其他输入类型没有定义编码格式。
      ceph_abort_msg("impossible path");
    }
  }

  // 按节点角色还原插入参数，记录本身不再附加角色标签。
  value_input_t decode_value(ceph::bufferlist::const_iterator& delta) const {
    // 地址字段解码为布局插入接口接受的逻辑地址。
    if constexpr (std::is_same_v<value_input_t, laddr_t>) {
      // NODE_TYPE == node_type_t::INTERNAL
      laddr_t value;
      ceph::decode(value, delta);
      return value;
    } else if constexpr (std::is_same_v<value_input_t, value_config_t>) {
      // 叶值配置用于重建值头及载荷空间。
      // NODE_TYPE == node_type_t::LEAF
      return value_config_t::decode(delta);
    } else {
      // 不支持的值表示不能继续解析。
      ceph_abort_msg("impossible path");
    }
  }

  // 由当前节点记录器独占，首次遇到值子操作前为空。
  std::unique_ptr<ValueDeltaRecorder> value_replayer;
};

/**
 * NodeExtentAccessorT
 *
 * This component is responsible to reference and mutate the underlying
 * NodeExtent, record mutation parameters when needed, and apply the recorded
 * modifications for a specific node layout.
 *
 * For possible internal states, see node_types.h.
 */
// 把节点引用、布局视图和记录方式绑定到同一个事务版本。
template <typename FieldType, node_type_t NODE_TYPE>
class NodeExtentAccessorT {
 public:
  // 选择与增量恢复一致的布局操作。
  using layout_t = NodeLayoutReplayableT<FieldType, NODE_TYPE>;
  // 读取时按节点首段字段定位嵌套容器。
  using node_stage_t = typename layout_t::node_stage_t;
  // 用本布局的分段位置接收上层折算后的下标。
  using position_t = typename layout_t::position_t;
  // 记录器必须与访问器的节点角色和字段类型同时匹配。
  using recorder_t = DeltaRecorderT<FieldType, NODE_TYPE>;
  // 分裂前保存指向原节点的迭代状态。
  using StagedIterator = typename layout_t::StagedIterator;
  // 插入参数在写入前仍是地址或配置。
  using value_input_t = typename layout_t::value_input_t;
  // 插入返回的指针则指向已经写入的槽。
  using value_t = typename layout_t::value_t;
  // 用于重新接管已有事务副本时核对记录器。
  static constexpr auto FIELD_TYPE = layout_t::FIELD_TYPE;

  // 加载时可能重新遇到本事务已修改的区间，必须按实际状态接续。
  NodeExtentAccessorT(NodeExtentRef extent)
      : extent{extent},
        node_stage{reinterpret_cast<const FieldType*>(extent->get_read()),
                   extent->get_length()} {
    // 先确认缓冲区长度可用作节点尺寸。
    assert(is_valid_node_size(extent->get_length()));
    // 首次写入的节点已有完整可写缓冲区。
    if (extent->is_initial_pending()) {
      state = nextent_state_t::FRESH;
      // 直接取得整块视图，后续修改无需追加增量。
      mut.emplace(extent->get_mutable());
      assert(extent->get_recorder() == nullptr);
      recorder = nullptr;
    } else if (extent->is_mutation_pending()) {
      // 再次访问待修改副本时沿用原记录器，保留先前已编码的操作。
      state = nextent_state_t::MUTATION_PENDING;
      mut.emplace(extent->get_mutable());
      // 取得区间持有的记录器，向下转换前核对两个模板维度。
      auto p_recorder = extent->get_recorder();
      assert(p_recorder != nullptr);
      assert(p_recorder->node_type() == NODE_TYPE);
      assert(p_recorder->field_type() == FIELD_TYPE);
      recorder = static_cast<recorder_t*>(p_recorder);
    } else if (extent->is_stable()) {
      // 稳定节点必须已可读，首次修改前不暴露写指针。
      assert(extent->is_stable_ready());
      state = nextent_state_t::READ_ONLY;
      // mut is empty
      // 恢复留下的空记录器允许存在，访问器不借用它来编码。
      assert(extent->get_recorder() == nullptr ||
             extent->get_recorder()->is_empty());
      recorder = nullptr;
    } else {
      // extent is invalid or retired
      // 失效或已退役的版本不能重新包装成可读节点。
      ceph_abort_msg("impossible path");
    }
#ifndef NDEBUG
    auto ref_recorder = recorder_t::create_for_replay();
    test_recorder = static_cast<recorder_t*>(ref_recorder.get());
    test_extent = TestReplayExtent::create(
        get_length(), std::move(ref_recorder));
#endif
  }
  ~NodeExtentAccessorT() = default;
  // 禁止复制或移动访问器，避免多份状态各自切换底层版本。
  NodeExtentAccessorT(const NodeExtentAccessorT&) = delete;
  NodeExtentAccessorT(NodeExtentAccessorT&&) = delete;
  NodeExtentAccessorT& operator=(const NodeExtentAccessorT&) = delete;
  NodeExtentAccessorT& operator=(NodeExtentAccessorT&&) = delete;

  // 返回当前布局视图，切换版本后应重新定位槽。
  const node_stage_t& read() const { return node_stage; }
  // 重建可能换址，父节点应取当前区间的逻辑地址。
  laddr_t get_laddr() const { return extent->get_laddr(); }
  // 取整块字节数并核对节点尺寸约束。
  extent_len_t get_length() const {
    auto len = extent->get_length();
    assert(is_valid_node_size(len));
    return len;
  }
  // 使用访问器保存的状态决定是否编码，退役后禁止再查。
  nextent_state_t get_state() const {
    assert(!is_retired());
    // we cannot rely on the underlying extent state because
    // FRESH/MUTATION_PENDING can become DIRTY after transaction submission.
    return state;
  }

  // 以是否还持有区间引用判断本访问器能否继续使用。
  bool is_retired() const {
    // 仍持有区间时返回假，引用移交后即使事务未提交也返回真。
    if (extent) {
      return false;
    } else {
      return true;
    }
  }

  // must be called before any mutate attempes.
  // for the safety of mixed read and mutate, call before read.
  // 在取得任何待写槽指针之前完成版本切换。
  void prepare_mutate(context_t c) {
    assert(!is_retired());
    // 只有稳定只读版本需要首次取得副本，其余状态沿用现有写视图。
    if (state == nextent_state_t::READ_ONLY) {
      assert(extent->is_stable());
      assert(extent->is_stable_ready());
      // 创建与当前值类型配套的记录器，并暂存其非拥有指针。
      auto ref_recorder = recorder_t::create_for_encode(c.vb);
      recorder = static_cast<recorder_t*>(ref_recorder.get());
      // SeaStore 将记录器移入可写副本，替换重放可能留下的空记录器。
      extent = extent->mutate(c, std::move(ref_recorder));
      // 后续修改都要追加到该副本的增量。
      state = nextent_state_t::MUTATION_PENDING;
      assert(extent->is_mutation_pending());
      // 副本基址可能不同，按新缓冲区重建读取视图。
      node_stage = node_stage_t(reinterpret_cast<const FieldType*>(extent->get_read()),
                                get_length());
      // 确认区间保存的正是后续编码使用的记录器。
      assert(recorder == static_cast<recorder_t*>(extent->get_recorder()));
      // 将写视图也切换到同一版本。
      mut.emplace(extent->get_mutable());
    }
    assert(extent->is_mutable());
  }

  // 记录并执行一次无需分裂的插入，返回新槽内的值指针。
  template <KeyT KT>
  const value_t* insert_replayable(
      const full_key_t<KT>& key,
      const value_input_t& value,
      position_t& insert_pos,
      match_stage_t& insert_stage,
      node_offset_t& insert_size) {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 仅已有节点的修改副本需要在改写引用参数前编码。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->template encode_insert<KT>(
          key, value, insert_pos, insert_stage, insert_size);
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->template encode_insert<KT>(
        key, value, insert_pos, insert_stage, insert_size);
#endif
    // 两种可写状态都要立即更新事务内的节点内容。
    auto ret = layout_t::template insert<KT>(
        *mut, read(), key, value,
        insert_pos, insert_stage, insert_size);
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
    return ret;
  }

  // 右半部已另行构造，原节点只需保留分裂点之前的内容。
  void split_replayable(StagedIterator& split_at) {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 截断会改变分段边界，必须先在原布局上编码迭代器。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->encode_split(split_at, read().p_start());
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->encode_split(split_at, read().p_start());
#endif
    // 用同一分裂点缩短当前节点并清除层尾标记。
    layout_t::split(*mut, read(), split_at);
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
  }

  // 对留在左块的新键按一次组合操作处理。
  template <KeyT KT>
  const value_t* split_insert_replayable(
      StagedIterator& split_at,
      const full_key_t<KT>& key,
      const value_input_t& value,
      position_t& insert_pos,
      match_stage_t& insert_stage,
      node_offset_t& insert_size) {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 仅对待修改副本保留截断前的分裂点和插入参数。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->template encode_split_insert<KT>(
          split_at, key, value, insert_pos, insert_stage, insert_size,
          read().p_start());
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->template encode_split_insert<KT>(
        split_at, key, value, insert_pos, insert_stage, insert_size,
        read().p_start());
#endif
    // 在当前版本执行组合修改，允许布局层修正插入位置。
    auto ret = layout_t::template split_insert<KT>(
        *mut, read(), split_at, key, value,
        insert_pos, insert_stage, insert_size);
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
    return ret;
  }

  // 将已定位的内部槽改指向新子节点。
  void update_child_addr_replayable(
      const laddr_t new_addr, laddr_packed_t* p_addr) {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 记录时以当前版本为基址换算偏移，避免跨版本复用指针。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->encode_update_child_addr(
          new_addr, p_addr, read().p_start(), get_length());
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->encode_update_child_addr(
        new_addr, p_addr, read().p_start(), get_length());
#endif
    // 写回已定位的槽，不需要重新搜索分隔键。
    layout_t::update_child_addr(*mut, new_addr, p_addr);
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
  }

  // 删除后返回受影响的阶段和供上层修正跟踪关系的位置。
  std::tuple<match_stage_t, position_t> erase_replayable(const position_t& pos) {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 旧节点先记下删除位置，移动槽位后原下标可能已有新含义。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->encode_erase(pos);
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->encode_erase(pos);
#endif
    // 执行删除并保留普通后继位置或原末槽位置。
    auto ret = layout_t::erase(*mut, read(), pos);
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
    return ret;
  }

  // 把当前节点改成层尾，返回跟踪尾子节点所需的位置。
  position_t make_tail_replayable() {
    assert(extent->is_mutable());
    assert(state != nextent_state_t::READ_ONLY);
    // 旧块只需记录操作码，具体尾地址取自重放时的末槽。
    if (state == nextent_state_t::MUTATION_PENDING) {
      recorder->encode_make_tail();
    }
#ifndef NDEBUG
    test_extent->prepare_replay(extent);
    test_recorder->encode_make_tail();
#endif
    // 在线修改与恢复使用相同的尾槽转换规则。
    auto ret = layout_t::make_tail(*mut, read());
#ifndef NDEBUG
    test_extent->replay_and_verify(extent);
#endif
    return ret;
  }

  // 为值更新同时提供节点写视图和可空的载荷记录器。
  std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  prepare_mutate_value_payload(context_t c) {
    // 先取得事务版本，后续值头定位必须基于该版本。
    prepare_mutate(c);
    ValueDeltaRecorder* p_value_recorder = nullptr;
    // 只有增量写入才需要把值子操作追加到节点记录流。
    if (state == nextent_state_t::MUTATION_PENDING) {
      p_value_recorder = recorder->get_value_recorder();
    }
    // 新块返回空记录器，值修改直接体现在整块内容中。
    return {*mut, p_value_recorder};
  }

  void test_copy_to(NodeExtentMutable& to) const {
    assert(extent->get_length() == to.get_length());
    std::memcpy(to.get_write(), extent->get_read(), get_length());
  }

  // 合并需要读取另一节点的内容，先让目标节点能够按整块写入。
  eagain_ifuture<NodeExtentMutable> rebuild(context_t c, laddr_hint_t hint) {
    LOG_PREFIX(OTree::Extent::rebuild);
    assert(!is_retired());
    // 已经是新块时可原地合并，无需再次分配和退役。
    if (state == nextent_state_t::FRESH) {
      assert(extent->is_initial_pending());
      // already fresh and no need to record
      return eagain_iertr::make_ready_future<NodeExtentMutable>(*mut);
    }
    assert(!extent->is_initial_pending());
    // 保持原字节长度，使已有槽和相对偏移可以直接复制。
    auto alloc_size = get_length();
    // 分配期间仍持有原区间，外层合并回调持有左节点以保证 this 有效。
    return c.nm.alloc_extent(c.t, hint, alloc_size
    ).handle_error_interruptible(
      // 首个处理器已匹配并转发 I/O 错误，分配失败时不会进入换块回调。
      eagain_iertr::pass_further{},
      crimson::ct_error::input_output_error::assert_failure(
        "{} during allocate -- node_size={}, to_discard={}",
        FNAME, alloc_size, extent->get_laddr())
    ).si_then([this, c, FNAME] (auto fresh_extent) {
      SUBDEBUGT(seastore_onode,
          "update addr from {} to {} ...",
          c.t, extent->get_laddr(), fresh_extent->get_laddr());
      // 只有等长且无需记录增量的新块才能接收整份布局。
      assert(fresh_extent);
      assert(fresh_extent->is_initial_pending());
      assert(fresh_extent->get_recorder() == nullptr);
      assert(get_length() == fresh_extent->get_length());
      // 复制当前事务所见的内容，包括此前对副本的修改。
      auto fresh_mut = fresh_extent->get_mutable();
      std::memcpy(fresh_mut.get_write(), extent->get_read(), get_length());
      // 单独留下旧区间引用，以便切换完成后交给后端退役。
      NodeExtentRef to_discard = extent;

      // 先切换持有的区间及读取基址。
      extent = fresh_extent;
      node_stage = node_stage_t(reinterpret_cast<const FieldType*>(extent->get_read()),
                                get_length());
      // 新块承载完整结果，写视图随之切换并解除旧记录器借用。
      state = nextent_state_t::FRESH;
      mut.emplace(fresh_mut);
      recorder = nullptr;

      // 等待旧映射的退役操作，外层仍需更新父节点并提交事务。
      return c.nm.retire_extent(c.t, to_discard
      ).handle_error_interruptible(
        // 此时已换址，I/O 错误向上传递，映射缺失触发断言，这里不回切旧块。
        eagain_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "{} during retire -- to_disgard={}, fresh={}",
          FNAME, to_discard->get_laddr(), fresh_extent->get_laddr())
      );
    }).si_then([this] {
      // 旧块退役步骤成功后才允许调用方继续向新块追加。
      return *mut;
    });
  }

  // 将节点引用移交后端，调用方等待本事务内的删除操作结束。
  eagain_ifuture<> retire(context_t c) {
    LOG_PREFIX(OTree::Extent::retire);
    assert(!is_retired());
    // 移交之前保留地址，供异步失败时定位原区间。
    auto addr = extent->get_laddr();
    // 移出引用即令访问器失效，Node::retire 的回调仍持有节点直到退役结束。
    return c.nm.retire_extent(c.t, std::move(extent)
    ).handle_error_interruptible(
      // I/O 错误交给调用方，缺失映射触发断言，均不在此重试。
      eagain_iertr::pass_further{},
      crimson::ct_error::assert_all("{} addr={}", FNAME, addr)
    );
  }

 private:
  // 持有当前版本，退役移交后为空。
  NodeExtentRef extent;
  // 借用当前版本字节，换块后必须重新绑定。
  node_stage_t node_stage;
  // 访问器本地的写入模式，独立于提交时缓存的状态跃迁。
  nextent_state_t state;
  // 只读期间为空，具备写权限后包装当前缓冲区。
  std::optional<NodeExtentMutable> mut;
  // owned by extent
  // 仅待修改副本借用区间拥有的编码器。
  recorder_t* recorder;

#ifndef NDEBUG
  // verify record replay using a different memory block
  TestReplayExtent::Ref test_extent;
  recorder_t* test_recorder;
#endif
};

}
