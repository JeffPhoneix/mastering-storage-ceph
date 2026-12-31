// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "node_extent_mutable.h"
#include "stages/node_stage.h"
#include "stages/stage.h"

namespace crimson::os::seastore::onode {

/**
 * NodeLayoutReplayableT
 *
 * Contains templated logics to modify the layout of a NodeExtend which are
 * also replayable. Used by NodeExtentAccessorT at runtime and by
 * DeltaRecorderT during replay.
 */
// 在线修改和重放共用单块操作，重放每一步都依赖此前操作留下的布局。
template <typename FieldType, node_type_t NODE_TYPE>
struct NodeLayoutReplayableT {
  // 节点首段视图确定头部和槽的实际解释方式。
  using node_stage_t = node_extent_t<FieldType, NODE_TYPE>;
  // 从首段派生递归处理剩余键段的算法。
  using stage_t = node_to_stage_t<node_stage_t>;
  // 位置包含当前布局需要的各段下标。
  using position_t = typename stage_t::position_t;
  // 分裂迭代器定位截断发生的具体容器。
  using StagedIterator = typename stage_t::StagedIterator;
  // 插入前传入子逻辑地址或叶值配置。
  using value_input_t = value_input_type_t<NODE_TYPE>;
  // 写入后返回紧凑地址槽或叶值头。
  using value_t = value_type_t<NODE_TYPE>;
  // 公开布局编号供访问器校验记录器。
  static constexpr auto FIELD_TYPE = FieldType::FIELD_TYPE;

  // 普通插入沿用查找得到的位置和空间估算。
  template <KeyT KT>
  static const value_t* insert(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage,
      const full_key_t<KT>& key,
      const value_input_t& value,
      position_t& insert_pos,
      match_stage_t& insert_stage,
      node_offset_t& insert_size) {
    // 关闭分裂模式，允许递归插入回填最终位置。
    auto p_value = stage_t::template proceed_insert<KT, false>(
        mut, node_stage, key, value, insert_pos, insert_stage, insert_size);
    // 返回节点缓冲区内新值的地址。
    return p_value;
  }

  // 右块已接走后缀，这里只处理原块。
  static void split(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage,
      StagedIterator& split_at) {
    // 左块右侧已有兄弟，不能再保留层尾身份。
    node_stage_t::update_is_level_tail(mut, node_stage, false);
    // 沿分段迭代器截去已经复制到右块的内容。
    stage_t::trim(mut, split_at);
  }

  // 新键归左块时，必须在截断后的空间里插入。
  template <KeyT KT>
  static const value_t* split_insert(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage,
      StagedIterator& split_at,
      const full_key_t<KT>& key,
      const value_input_t& value,
      position_t& insert_pos,
      match_stage_t& insert_stage,
      node_offset_t& insert_size) {
    // 先解除层尾身份，再根据原先定位的边界裁剪。
    node_stage_t::update_is_level_tail(mut, node_stage, false);
    stage_t::trim(mut, split_at);
    // 开启分裂模式，截断改变共享前缀时可修正插入阶段和大小。
    auto p_value = stage_t::template proceed_insert<KT, true>(
        mut, node_stage, key, value, insert_pos, insert_stage, insert_size);
    return p_value;
  }

  // 只覆盖内部节点的目标地址槽，保持对应键不变。
  static void update_child_addr(
      NodeExtentMutable& mut, const laddr_t new_addr, laddr_packed_t* p_addr) {
    // 叶节点的值头不能当成子地址写入。
    assert(NODE_TYPE == node_type_t::INTERNAL);
    // 通过带范围检查的视图复制地址字节。
    mut.copy_in_absolute(p_addr, new_addr);
  }

  // 普通删除返回后继位置，删除无键尾子节点则返回被提升的末槽原位置。
  static std::tuple<match_stage_t, position_t> erase(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage,
      const position_t& _erase_pos) {
    // 末尾哨兵在这里指内部节点额外保存的最右子地址。
    if (_erase_pos.is_end()) {
      // must be internal node
      assert(node_stage.is_level_tail());
      // return erase_stage, last_pos
      // 将原最大键对应的子地址补到空出的尾槽。
      return update_last_to_tail(mut, node_stage);
    }

    // 删除普通槽要求至少存在一个显式键。
    assert(node_stage.keys() != 0);
    // 复制输入位置，递归删除会将副本推进到后继。
    position_t erase_pos = _erase_pos;
    // 删除可能连带移除空的前缀容器，返回实际受影响的阶段。
    auto erase_stage = stage_t::erase(mut, node_stage, erase_pos);
    // return erase_stage, next_pos
    return {erase_stage, erase_pos};
  }

  // 将原来有右邻的节点转成该层最右节点。
  static position_t make_tail(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage) {
    // 禁止重复转换，否则内部节点会再次丢掉最大键。
    assert(!node_stage.is_level_tail());
    // 内部节点必须把最大键的子地址转成无键尾地址。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      auto [r_stage, r_last_pos] = update_last_to_tail(mut, node_stage);
      std::ignore = r_stage;
      // 返回原位置供上层迁移子节点的跟踪关系。
      return r_last_pos;
    } else {
      // 叶节点不保存尾子地址，只改头部标志。
      node_stage_t::update_is_level_tail(mut, node_stage, true);
      // no need to calculate the last pos
      // 没有需要迁移的子节点，用末尾哨兵表示。
      return position_t::end();
    }
  }

 private:
  // 删除末键并保留其子地址，供换尾和删除尾子节点共用。
  static std::tuple<match_stage_t, position_t> update_last_to_tail(
      NodeExtentMutable& mut,
      const node_stage_t& node_stage) {
    // 只有内部布局具有独立的尾地址槽。
    if constexpr (NODE_TYPE == node_type_t::INTERNAL) {
      // 至少要有一个带键的子地址可供提升。
      assert(node_stage.keys() != 0);
      position_t last_pos;
      laddr_t last_value;
      {
        const laddr_packed_t* p_last_value;
        // 只取最大槽的位置和地址，无需拼出完整键。
        stage_t::template get_largest_slot<true, false, true>(
            node_stage, &last_pos, nullptr, &p_last_value);
        // 删除会移动底层字节，必须先复制地址值。
        last_value = p_last_value->value;
      }

      // 保留原位置，另用副本接收删除后的后继位置。
      auto erase_pos = last_pos;
      auto erase_stage = stage_t::erase(mut, node_stage, erase_pos);
      // 最大键之后不应再有显式键。
      assert(erase_pos.is_end());

      // 按层尾布局解释删除后的缓冲区，再重新定位尾地址。
      node_stage_t::update_is_level_tail(mut, node_stage, true);
      auto p_last_value = const_cast<laddr_packed_t*>(
          node_stage.get_end_p_laddr());
      // 写回保存的子地址，使最右子树仍可达。
      mut.copy_in_absolute(p_last_value, last_value);
      // return erase_stage, last_pos
      // 同时返回删除阶段和被提升槽的旧位置。
      return {erase_stage, last_pos};
    } else {
      // 叶节点进入此路径说明调用方误用了末尾位置。
      ceph_abort_msg("impossible path");
    }
  }
};

}
