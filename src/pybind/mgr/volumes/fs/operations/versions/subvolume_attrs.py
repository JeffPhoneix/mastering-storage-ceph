import errno
from enum import Enum, unique

from ...exception import VolumeException


# 配置中的类型文本决定创建初态和打开时允许的操作。
@unique
class SubvolumeTypes(Enum):
    # 普通子卷创建后直接可用。
    TYPE_NORMAL = "subvolume"
    # 克隆目标还需后台从源快照复制。
    TYPE_CLONE = "clone"

    # 将全局节的类型字段还原为状态表使用的枚举。
    @staticmethod
    def from_value(value):
        # 普通类型不提供克隆目标的状态查询和取消。
        if value == "subvolume":
            return SubvolumeTypes.TYPE_NORMAL
        # 即使复制已经完成，类型仍可为克隆。
        if value == "clone":
            return SubvolumeTypes.TYPE_CLONE

        # 未知类型不能套用普通子卷的操作集合。
        raise VolumeException(-errno.EINVAL, "invalid subvolume type '{0}'".format(value))


# 这些文本同时用于配置持久化和状态查询。
@unique
class SubvolumeStates(Enum):
    # 状态表查找创建初态的虚拟起点。
    STATE_INIT = 'init'
    # 目标已登记，等待克隆工作线程推进。
    STATE_PENDING = 'pending'
    # 克隆进入复制阶段，用户操作仍受限制。
    STATE_INPROGRESS = 'in-progress'
    # 复制异常终止，可另查失败详情。
    STATE_FAILED = 'failed'
    # 数据可用，具体操作仍需满足类型限制。
    STATE_COMPLETE = 'complete'
    # 取消请求已反映到目标状态。
    STATE_CANCELED = 'canceled'
    # 第二版保留快照时当前数据路径为空。
    STATE_RETAINED = 'snapshot-retained'

    # 严格按保存的状态文本恢复枚举。
    @staticmethod
    def from_value(value):
        # 起点与创建后实际保存的初态分开表示。
        if value == "init":
            return SubvolumeStates.STATE_INIT
        # 等待态允许在开始复制前取消。
        if value == "pending":
            return SubvolumeStates.STATE_PENDING
        # 配置使用带连字符的进行中文本。
        if value == "in-progress":
            return SubvolumeStates.STATE_INPROGRESS
        # 失败态与主动取消分别还原。
        if value == "failed":
            return SubvolumeStates.STATE_FAILED
        # 普通创建和成功克隆都可读到完成态。
        if value == "complete":
            return SubvolumeStates.STATE_COMPLETE
        # 配置中使用 canceled，动作枚举名则使用 CANCELLED。
        if value == "canceled":
            return SubvolumeStates.STATE_CANCELED
        # 保留态允许查询历史快照而无需当前数据目录。
        if value == "snapshot-retained":
            return SubvolumeStates.STATE_RETAINED

        # 不认识的状态不能默认放行数据操作。
        raise VolumeException(-errno.EINVAL, "invalid state '{0}'".format(value))


# 动作表示本轮事件，状态机结合当前阶段解释其结果。
@unique
class SubvolumeActions(Enum):
    # 无外部事件时从虚拟起点取初态。
    ACTION_NONE = 0
    # 成功可能表示开始复制，也可能表示复制完成。
    ACTION_SUCCESS = 1
    # 执行错误使进行中的任务进入失败态。
    ACTION_FAILED = 2
    # 等待和复制阶段都可收到取消动作。
    ACTION_CANCELLED = 3
    # 描述移除当前数据并保留快照的转换。
    ACTION_RETAINED = 4


# 版本实现通过这些稳定字符串向信息查询报告能力。
@unique
class SubvolumeFeatures(Enum):
    # 支持以快照为源创建克隆。
    FEATURE_SNAPSHOT_CLONE = "snapshot-clone"
    # 支持删除当前数据后继续访问历史快照。
    FEATURE_SNAPSHOT_RETENTION = "snapshot-retention"
    # 通过跟踪克隆引用阻止过早删除源快照。
    FEATURE_SNAPSHOT_AUTOPROTECT = "snapshot-autoprotect"
