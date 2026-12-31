import logging
from enum import Enum, unique
from typing import Dict

log = logging.getLogger(__name__)

# 目录状态描述整段流程，单次异步操作由动作类型另行表示。
@unique
class State(Enum):
    # 尚未关联实例，可启动分配或收尾删除。
    UNASSOCIATED   = 0
    # 启动时已有持久化归属，等待重新通知原实例。
    INITIALIZING   = 1
    # 首次分配需要选实例、写映射并通知接管。
    ASSOCIATING    = 2
    # 接管流程已结束，可接受新的迁移或删除请求。
    ASSOCIATED     = 3
    # 迁移需依次释放旧归属、写入新归属并请求接管。
    SHUFFLING      = 4
    # 删除流程在释放后移除共享对象中的目录键。
    DISASSOCIATING = 5

# 调度器根据动作类型选择对象写入或实例通知。
@unique
class ActionType(Enum):
    # 没有待发操作，也用作进入新流程时的查表起点。
    NONE       = 0
    # 写入目录当前归属、时间和可能存在的删除标志。
    MAP_UPDATE = 1
    # 从共享对象删除目录映射键。
    MAP_REMOVE = 2
    # 向目标实例发送接管目录的通知。
    ACQUIRE    = 3
    # 通知当前实例释放目录，删除时可附带清理标志。
    RELEASE    = 4

# 策略动作只改本地索引，由外部操作的开始或结束阶段触发。
@unique
class PolicyAction(Enum):
    # 提交映射写入前为目录确定实例。
    MAP    = 0
    # 释放动作结束后解除旧实例与目录的关联。
    UNMAP  = 1
    # 删除映射结束且目录仍未关联时清除本地状态。
    REMOVE = 2

# 同一外部动作在不同流程中的后继不同，查表时必须同时比较状态和动作。
class TransitionKey:
    # 组合当前流程和已完成的动作，刚进入流程时动作取空值。
    def __init__(self, state, action_type):
        # 键参与散列后应保持两个分量不变。
        self.transition_key = [state, action_type]

    # 用有序二元组计算字典查找所需的散列值。
    def __hash__(self):
        return hash(tuple(self.transition_key))

    # 按两个分量判等，使临时构造的键能命中表中已有的键。
    def __eq__(self, other):
        return self.transition_key == other.transition_key

    # 此辅助方法显式取反相等结果，名称并非 Python 的不等运算钩子。
    def __neq__(self, other):
        return not(self == other)

# 一条转移记录给出下一步外部动作、前后本地操作或流程终点。
class Transition:
    # 未指定的前后操作和终态均留空，供多个目录共享同一表项。
    def __init__(self, action_type, start_policy_action=None,
                 finish_policy_action=None, final_state=None):
        # 调度器本轮要发出的动作，终点处取空动作。
        self.action_type = action_type
        # 发出动作前执行，选不到实例时可暂停本轮。
        self.start_policy_action = start_policy_action
        # 动作完成后保留下来的本地操作，待状态推进后才执行。
        self.finish_policy_action = finish_policy_action
        # 非空时结束当前流程并检查是否还有排队的状态。
        self.final_state = final_state

    def __str__(self):
        return "[action_type={0}, start_policy_action={1}, finish_policy_action={2}, final_state={3}".format(
            self.action_type, self.start_policy_action, self.finish_policy_action, self.final_state)

# 集中定义合法的目录流程和允许立即切换流程的状态。
class StateTransition:
    # 所有策略实例共用下方填充的转移表。
    transition_table = {} # type: Dict[TransitionKey, Transition]

    # 根据当前流程和刚完成的动作取得后继记录。
    @staticmethod
    def transit(state, action_type):
        try:
            # 同一流程首次查表以空动作定位起始步骤。
            return StateTransition.transition_table[TransitionKey(state, action_type)]
        # 没有对应转移说明状态与动作不匹配，直接抛错。
        except KeyError:
            raise Exception()

    # 只有两个稳定状态允许立即开始新流程，其余状态需暂存请求。
    @staticmethod
    def is_idle(state):
        return state in (State.UNASSOCIATED, State.ASSOCIATED)

# 左侧动作表示已走完的步骤，右侧动作才是接下来要调度的步骤。
StateTransition.transition_table = {
    # 已有持久化映射，恢复时直接请求接管。
    TransitionKey(State.INITIALIZING, ActionType.NONE) : Transition(ActionType.ACQUIRE),
    # 接管流程结束后回到已关联状态。
    TransitionKey(State.INITIALIZING, ActionType.ACQUIRE) : Transition(ActionType.NONE,
                                                                       final_state=State.ASSOCIATED),

    # 首次写映射前先在内存中选定目标实例。
    TransitionKey(State.ASSOCIATING, ActionType.NONE) : Transition(ActionType.MAP_UPDATE,
                                                                   start_policy_action=PolicyAction.MAP),
    # 映射更新完成后才向选定实例发送接管通知。
    TransitionKey(State.ASSOCIATING, ActionType.MAP_UPDATE) : Transition(ActionType.ACQUIRE),
    # 接管动作结束才将目录置为已关联。
    TransitionKey(State.ASSOCIATING, ActionType.ACQUIRE) : Transition(ActionType.NONE,
                                                                      final_state=State.ASSOCIATED),

    # 删除先通知旧实例释放，完成后再清除内存归属。
    TransitionKey(State.DISASSOCIATING, ActionType.NONE) : Transition(ActionType.RELEASE,
                                                                      finish_policy_action=PolicyAction.UNMAP),
    # 释放之后删除持久化键，完成时再检查能否移除本地目录状态。
    TransitionKey(State.DISASSOCIATING, ActionType.RELEASE) : Transition(ActionType.MAP_REMOVE,
                                                                         finish_policy_action=PolicyAction.REMOVE),
    # 删除键完成后先进入未关联状态，供清理动作判断。
    TransitionKey(State.DISASSOCIATING, ActionType.MAP_REMOVE) : Transition(ActionType.NONE,
                                                                            final_state=State.UNASSOCIATED),

    # 迁移同样先释放旧实例，完成后从旧实例的负载中扣除目录。
    TransitionKey(State.SHUFFLING, ActionType.NONE) : Transition(ActionType.RELEASE,
                                                                 finish_policy_action=PolicyAction.UNMAP),
    # 重新选址后覆盖目录键，迁移中间没有单独的删键步骤。
    TransitionKey(State.SHUFFLING, ActionType.RELEASE) : Transition(ActionType.MAP_UPDATE,
                                                                    start_policy_action=PolicyAction.MAP),
    # 写入新归属后再通知新实例接管。
    TransitionKey(State.SHUFFLING, ActionType.MAP_UPDATE) : Transition(ActionType.ACQUIRE),
    # 接管流程结束后允许消费排队的下一次状态变更。
    TransitionKey(State.SHUFFLING, ActionType.ACQUIRE) : Transition(ActionType.NONE,
                                                                    final_state=State.ASSOCIATED),
    }
