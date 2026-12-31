// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <ostream>
#include "include/ceph_assert.h"
#include "StateTransition.h"

namespace rbd {
namespace mirror {
namespace image_map {

std::ostream &operator<<(std::ostream &os,
                         const StateTransition::State &state) {
  switch(state) {
  case StateTransition::STATE_INITIALIZING:
    os << "INITIALIZING";
    break;
  case StateTransition::STATE_ASSOCIATING:
    os << "ASSOCIATING";
    break;
  case StateTransition::STATE_ASSOCIATED:
    os << "ASSOCIATED";
    break;
  case StateTransition::STATE_SHUFFLING:
    os << "SHUFFLING";
    break;
  case StateTransition::STATE_DISSOCIATING:
    os << "DISSOCIATING";
    break;
  case StateTransition::STATE_UNASSOCIATED:
    os << "UNASSOCIATED";
    break;
  }
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const StateTransition::PolicyAction &policy_action) {
  switch(policy_action) {
  case StateTransition::POLICY_ACTION_MAP:
    os << "MAP";
    break;
  case StateTransition::POLICY_ACTION_UNMAP:
    os << "UNMAP";
    break;
  case StateTransition::POLICY_ACTION_REMOVE:
    os << "REMOVE";
    break;
  }
  return os;
}

// 每组以空动作开始，外部动作完成后用该动作继续查同一组。
const StateTransition::TransitionTable StateTransition::s_transition_table {
  // state             current_action           Transition
  // ---------------------------------------------------------------------------
  // 已有持久化归属，恢复时直接请求原实例接管。
  {{STATE_INITIALIZING, ACTION_TYPE_NONE},       {ACTION_TYPE_ACQUIRE, {}, {},
                                                  {}}},
  // 接管步骤结束后进入已关联状态，无需重写原记录。
  {{STATE_INITIALIZING, ACTION_TYPE_ACQUIRE},    {ACTION_TYPE_NONE, {}, {},
                                                  {STATE_ASSOCIATED}}},

  // 新关联先在内存中选择实例，供外部更新持久化映射。
  {{STATE_ASSOCIATING,  ACTION_TYPE_NONE},       {ACTION_TYPE_MAP_UPDATE,
                                                  {POLICY_ACTION_MAP}, {}, {}}},
  // 映射更新成功后才通知所选实例接管。
  {{STATE_ASSOCIATING,  ACTION_TYPE_MAP_UPDATE}, {ACTION_TYPE_ACQUIRE, {}, {},
                                                  {}}},
  // 接管步骤结束才允许启动挂起的下一段流程。
  {{STATE_ASSOCIATING,  ACTION_TYPE_ACQUIRE},    {ACTION_TYPE_NONE, {}, {},
                                                  {STATE_ASSOCIATED}}},

  // 释放通知还需要旧实例 ID，因此在释放步骤结束后才解除内存归属。
  {{STATE_DISSOCIATING, ACTION_TYPE_NONE},       {ACTION_TYPE_RELEASE, {},
                                                 {POLICY_ACTION_UNMAP}, {}}},
  // 按全局 ID 删除持久化映射，完成后再判断能否回收镜像状态。
  {{STATE_DISSOCIATING, ACTION_TYPE_RELEASE},    {ACTION_TYPE_MAP_REMOVE, {},
                                                  {POLICY_ACTION_REMOVE}, {}}},
  // 回到未关联状态，若已有后继请求则可立即接续。
  {{STATE_DISSOCIATING, ACTION_TYPE_MAP_REMOVE}, {ACTION_TYPE_NONE, {},
                                                  {}, {STATE_UNASSOCIATED}}},

  // 迁移也先释放原实例，收尾时从其负载集合移除镜像。
  {{STATE_SHUFFLING,    ACTION_TYPE_NONE},       {ACTION_TYPE_RELEASE, {},
                                                  {POLICY_ACTION_UNMAP}, {}}},
  // 重新选址后直接更新原键，中间没有独立的持久化删除步骤。
  {{STATE_SHUFFLING,    ACTION_TYPE_RELEASE},    {ACTION_TYPE_MAP_UPDATE,
                                                  {POLICY_ACTION_MAP}, {}, {}}},
  // 更新成功后按新归属发出接管通知。
  {{STATE_SHUFFLING,    ACTION_TYPE_MAP_UPDATE}, {ACTION_TYPE_ACQUIRE, {}, {},
                                                  {}}},
  // 迁移流程结束，镜像重新具备接受调度的条件。
  {{STATE_SHUFFLING,    ACTION_TYPE_ACQUIRE},    {ACTION_TYPE_NONE, {}, {},
                                                  {STATE_ASSOCIATED}}}
};

// 依据当前流程和刚结束的动作计算下一步，首次查表时动作为空。
void StateTransition::transit(State state, Transition* transition) {
  auto it = s_transition_table.find({state, transition->action_type});
  // 没有匹配项说明流程和动作组合非法，不能按正常完成处理。
  ceph_assert(it != s_transition_table.end());

  // 旧描述被整体覆盖，调用方须事先保存仍需执行的收尾操作。
  *transition = it->second;
}

} // namespace image_map
} // namespace mirror
} // namespace rbd
