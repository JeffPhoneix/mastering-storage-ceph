import errno

from typing import Dict

from ...exception import OpSmException
from .subvolume_attrs import SubvolumeTypes, SubvolumeStates, SubvolumeActions

# 用子卷类型、当前状态和动作共同定位一条转换规则。
class TransitionKey(object):
    # 注册规则和运行时查表必须按相同顺序组装三个枚举。
    def __init__(self, subvol_type, state, action_type):
        # 列表参与哈希计算，作为字典键期间不能更改其内容。
        self.transition_key = [subvol_type, state, action_type]

    # 转成元组后按三项内容计算散列值。
    def __hash__(self):
        return hash(tuple(self.transition_key))

    # 新构造的查询键按内容与表中的键匹配。
    def __eq__(self, other):
        return self.transition_key == other.transition_key

    # 显式调用时取相等判断的反值，Python 的不等运算钩子名为 __ne__。
    def __neq__(self, other):
        return not(self == other)

# 状态机只计算下一状态，调用者负责写回配置和调度任务。
class SubvolumeOpSm(object):
    # 各子卷共享规则表，具体条目在类定义后填入。
    transition_table: Dict = {}

    # 仅完成态表示数据已经准备就绪。
    @staticmethod
    def is_complete_state(state):
        # 拒绝未经转换的配置字符串，避免误判为未完成。
        if not isinstance(state, SubvolumeStates):
            raise OpSmException(-errno.EINVAL, "unknown state '{0}'".format(state))
        return state == SubvolumeStates.STATE_COMPLETE

    # 将失败和取消归为未成功结束的两种状态。
    @staticmethod
    def is_failed_state(state):
        # 未知状态不能按仍在执行处理。
        if not isinstance(state, SubvolumeStates):
            raise OpSmException(-errno.EINVAL, "unknown state '{0}'".format(state))
        # 两种结果都需要克隆收尾路径解除跟踪。
        return state == SubvolumeStates.STATE_FAILED or state == SubvolumeStates.STATE_CANCELED

    # 判断当前状态是否为该类型创建时实际保存的状态。
    @staticmethod
    def is_init_state(stm_type, state):
        # 先验证待比较状态，再按类型查表。
        if not isinstance(state, SubvolumeStates):
            raise OpSmException(-errno.EINVAL, "unknown state '{0}'".format(state))
        # 普通子卷的初态为完成，克隆的初态为等待。
        return state == SubvolumeOpSm.get_init_state(stm_type)

    # 通过虚拟起点和空动作取得创建时要写入的状态。
    @staticmethod
    def get_init_state(stm_type):
        # 未知类型无法选择对应的起始规则。
        if not isinstance(stm_type, SubvolumeTypes):
            raise OpSmException(-errno.EINVAL, "unknown state machine '{0}'".format(stm_type))
        # 起点只用于查表，返回值才交给创建路径。
        init_state =  SubvolumeOpSm.transition_table[TransitionKey(stm_type,
                                                     SubvolumeStates.STATE_INIT,
                                                     SubvolumeActions.ACTION_NONE)]
        # 此分支检查已有条目的空值，缺键会在字典索引时抛出 KeyError。
        if not init_state:
            raise OpSmException(-errno.ENOENT, "initial state for state machine '{0}' not found".format(stm_type))
        return init_state

    # 根据本轮执行结果推导下一状态，不在这里执行复制。
    @staticmethod
    def transition(stm_type, current_state, action):
        # 类型决定使用普通子卷还是克隆规则。
        if not isinstance(stm_type, SubvolumeTypes):
            raise OpSmException(-errno.EINVAL, "unknown state machine '{0}'".format(stm_type))
        # 当前状态必须先从配置文本还原为枚举。
        if not isinstance(current_state, SubvolumeStates):
            raise OpSmException(-errno.EINVAL, "unknown state '{0}'".format(current_state))
        # 动作来自执行阶段，不能直接传入底层错误号。
        if not isinstance(action, SubvolumeActions):
            raise OpSmException(-errno.EINVAL, "unknown action '{0}'".format(action))

        # 三项均合法也可能没有对应组合，直接索引不会自动回退。
        transition = SubvolumeOpSm.transition_table[TransitionKey(stm_type, current_state, action)]
        # 只有查到的目标为空才会走此参数错误分支。
        if not transition:
            raise OpSmException(-errno.EINVAL, "invalid action '{0}' on current state {1} for state machine '{2}'".format(action, current_state, stm_type))

        # 后台执行者取得结果后另行更新目标子卷状态。
        return transition

# 同一成功动作在不同阶段有不同含义。
SubvolumeOpSm.transition_table = {
    # state transitions for state machine type TYPE_NORMAL
    # 普通创建没有后台复制阶段。
    TransitionKey(SubvolumeTypes.TYPE_NORMAL,
                  SubvolumeStates.STATE_INIT,
                  SubvolumeActions.ACTION_NONE) : SubvolumeStates.STATE_COMPLETE,

    # 完成态的普通子卷可以只保留快照。
    TransitionKey(SubvolumeTypes.TYPE_NORMAL,
                  SubvolumeStates.STATE_COMPLETE,
                  SubvolumeActions.ACTION_RETAINED) : SubvolumeStates.STATE_RETAINED,

    # state transitions for state machine type TYPE_CLONE
    # 克隆创建只登记等待状态，尚未复制数据。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_INIT,
                  SubvolumeActions.ACTION_NONE) : SubvolumeStates.STATE_PENDING,

    # 等待阶段成功仅允许开始复制。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_PENDING,
                  SubvolumeActions.ACTION_SUCCESS) : SubvolumeStates.STATE_INPROGRESS,

    # 任务尚未开始复制时也可取消。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_PENDING,
                  SubvolumeActions.ACTION_CANCELLED) : SubvolumeStates.STATE_CANCELED,

    # 复制阶段成功才进入完成态。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_INPROGRESS,
                  SubvolumeActions.ACTION_SUCCESS) : SubvolumeStates.STATE_COMPLETE,

    # 正在复制时响应取消，保留与执行失败不同的结果。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_INPROGRESS,
                  SubvolumeActions.ACTION_CANCELLED) : SubvolumeStates.STATE_CANCELED,

    # 复制出错转入失败态，详细原因另存配置。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_INPROGRESS,
                  SubvolumeActions.ACTION_FAILED) : SubvolumeStates.STATE_FAILED,

    # 已完成克隆可以保留快照并移除当前数据。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_COMPLETE,
                  SubvolumeActions.ACTION_RETAINED) : SubvolumeStates.STATE_RETAINED,

    # 取消后的目标也有保留快照的转换规则。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_CANCELED,
                  SubvolumeActions.ACTION_RETAINED) : SubvolumeStates.STATE_RETAINED,

    # 失败后的目标同样可转入仅保留快照的状态。
    TransitionKey(SubvolumeTypes.TYPE_CLONE,
                  SubvolumeStates.STATE_FAILED,
                  SubvolumeActions.ACTION_RETAINED) : SubvolumeStates.STATE_RETAINED,
}
