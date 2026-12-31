// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_STATE_TRANSITION_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_STATE_TRANSITION_H

#include "tools/rbd_mirror/image_map/Types.h"
#include <boost/optional.hpp>
#include <map>

namespace rbd {
namespace mirror {
namespace image_map {

// 用固定表描述单个镜像的归属变更顺序，由策略负责实际推进。
class StateTransition {
public:
  // 状态表示整段流程，同一状态内可依次完成多个外部动作。
  enum State {
    // 初始或已解除归属，可以立即接受新流程。
    STATE_UNASSOCIATED,
    // 从已有映射恢复，只需向记录中的实例重发接管通知。
    STATE_INITIALIZING,
    // 新建归属，需先写映射再通知实例。
    STATE_ASSOCIATING,
    // 已结束接管流程，可接受迁移或解除请求。
    STATE_ASSOCIATED,
    // 重新分配时先释放旧实例，再写入所选实例并通知接管。
    STATE_SHUFFLING,
    // 解除归属时先释放，再删除持久化记录。
    STATE_DISSOCIATING
  };

  // 策略在锁内执行的内存操作，和交给 ImageMap 的外部动作分开。
  enum PolicyAction {
    // 选定实例并登记双向归属。
    POLICY_ACTION_MAP,
    // 清空归属但保留镜像状态，以便继续写入或删除。
    POLICY_ACTION_UNMAP,
    // 在解除流程结束且无后继流程时回收状态条目。
    POLICY_ACTION_REMOVE
  };

  // 一条表项描述下一外部动作及其前后需要执行的策略操作。
  struct Transition {
    // image map action
    // 空动作既是新流程的查表起点，也用于标记外部动作已耗尽。
    ActionType action_type = ACTION_TYPE_NONE;

    // policy internal action
    // 首次发出动作之前执行，重试时不再重复。
    boost::optional<PolicyAction> start_policy_action;
    // 当前动作获准推进后执行，可能删除镜像状态。
    boost::optional<PolicyAction> finish_policy_action;

    // state machine complete
    // 仅末项指定流程结束时应进入的空闲状态。
    boost::optional<State> finish_state;

    // 空记录可作为下一轮流程的起点。
    Transition() {
    }
    // 按外部动作、前置操作、收尾操作和终态的顺序构造表项。
    Transition(ActionType action_type,
               const boost::optional<PolicyAction>& start_policy_action,
               const boost::optional<PolicyAction>& finish_policy_action,
               const boost::optional<State>& finish_state)
      : action_type(action_type), start_policy_action(start_policy_action),
        finish_policy_action(finish_policy_action), finish_state(finish_state) {
    }
  };

  // 只有未关联和已关联允许立即启动另一段流程。
  static bool is_idle(State state) {
    return (state == STATE_UNASSOCIATED || state == STATE_ASSOCIATED);
  }

  // 按流程和当前动作查表，原地替换为下一步描述。
  static void transit(State state, Transition* transition);

private:
  // 同一个释放动作在迁移和解除流程中有不同的后继。
  typedef std::pair<State, ActionType> TransitionKey;
  // 每个合法组合只对应一个后继，失败重试由调用方决定。
  typedef std::map<TransitionKey, Transition> TransitionTable;

  // image transition table
  // 所有镜像共享只读规则，每个镜像独立保存当前步骤。
  static const TransitionTable s_transition_table;
};

std::ostream &operator<<(std::ostream &os, const StateTransition::State &state);
std::ostream &operator<<(std::ostream &os,
                         const StateTransition::PolicyAction &policy_action);

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_STATE_TRANSITION_H
