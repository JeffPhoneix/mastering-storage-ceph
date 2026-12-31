import errno

from enum import Enum, unique

from ..exception import VolumeException

# 普通组和内部目录共用接口，未覆盖的方法统一报告不支持。
class GroupTemplate(object):
    # 仅有子卷语义的组才应实现目录枚举，内部目录不能默认返回空列表。
    def list_subvolumes(self):
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 由具体组决定是否支持在组根创建快照。
    def create_snapshot(self, snapname):
        """
        create a subvolume group snapshot.

        :param: group snapshot name
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 删除组快照需要具体组提供路径和缺失处理策略。
    def remove_snapshot(self, snapname):
        """
        remove a subvolume group snapshot.

        :param: group snapshot name
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 未实现快照枚举时以错误区别于确实没有快照。
    def list_snapshots(self):
        """
        list all subvolume group snapshots.

        :param: None
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

# 操作标识必须互异，版本实现据此按子卷类型和状态筛选允许的请求。
@unique
class SubvolumeOpType(Enum):
    # 重复创建时用此意图检查同名子卷是否可打开。
    CREATE                = 'create'
    # 普通删除仍需满足当前状态的删除条件。
    REMOVE                = 'rm'
    # 强制删除允许版本实现容忍数据路径已经消失。
    REMOVE_FORCE          = 'rm-force'
    # 标识子卷目录的文件名字符映射操作。
    CHARMAP               = 'charmap'
    # 标识对子卷目录的 MDS 分配策略调整。
    PIN                   = 'pin'
    # 枚举子卷时可与要求数据目录可用的操作分开判断。
    LIST                  = 'ls'
    # 请求实际数据路径，不能仅凭子卷基础目录推断。
    GETPATH               = 'getpath'
    # 请求子卷信息，保留快照状态也可能提供部分字段。
    INFO                  = 'info'
    # 调整子卷字节配额前检查是否允许修改。
    RESIZE                = 'resize'
    # 在当前子卷上建立新快照。
    SNAP_CREATE           = 'snap-create'
    # 正常删除指定快照，保留快照的子卷仍可使用。
    SNAP_REMOVE           = 'snap-rm'
    # 强制删除快照时可单独放宽数据路径检查。
    SNAP_REMOVE_FORCE     = 'snap-rm-force'
    # 枚举现存快照，允许版本实现支持仅保留快照的状态。
    SNAP_LIST             = 'snap-ls'
    # 定位指定快照的数据路径，与当前子卷路径分开检查。
    SNAP_GETPATH          = 'snap-getpath'
    # 查询单个快照的属性及克隆关联。
    SNAP_INFO             = 'snap-info'
    # 已弃用的保护命令仍以此意图检查能否打开子卷。
    SNAP_PROTECT          = 'snap-protect'
    # 解除保护命令也保留独立的兼容性检查入口。
    SNAP_UNPROTECT        = 'snap-unprotect'
    # 源端访问允许从仍保留快照的子卷读取。
    CLONE_SOURCE          = 'clone-source'
    # 创建目标前探测同名子卷，避免覆盖已有克隆。
    CLONE_CREATE          = 'clone-create'
    # 读取克隆状态时目标可能尚未完成。
    CLONE_STATUS          = 'clone-status'
    # 申请取消克隆，能否取消还需由队列结合状态判断。
    CLONE_CANCEL          = 'clone-cancel'
    # 克隆失败后为解除关联而打开源端，可容忍数据路径缺失。
    CLONE_FAILED          = 'clone-failed'
    # 后台状态机需要在目标尚未就绪时访问其内部元数据。
    CLONE_INTERNAL        = 'clone_internal'
    # 按子卷路径和数据布局授予客户端访问权限。
    ALLOW_ACCESS          = 'allow-access'
    # 撤销指定客户端在此子卷上的权限。
    DENY_ACCESS           = 'deny-access'
    # 枚举子卷授权记录，不代表客户端仍在线。
    AUTH_LIST             = 'auth-list'
    # 针对现有客户端会话发起驱逐，与撤销授权分开。
    EVICT                 = 'evict'
    # 写入子卷级用户元数据中的一个键。
    USER_METADATA_SET     = 'user-metadata-set'
    # 查询指定子卷元数据键的值。
    USER_METADATA_GET     = 'user-metadata-get'
    # 列出当前子卷的用户元数据集合。
    USER_METADATA_LIST    = 'user-metadata-ls'
    # 移除子卷级键，不涉及快照元数据。
    USER_METADATA_REMOVE  = 'user-metadata-rm'
    # 将用户元数据写入指定快照的范围。
    SNAP_METADATA_SET     = 'snap-metadata-set'
    # 按快照名及键读取对应的用户值。
    SNAP_METADATA_GET     = 'snap-metadata-get'
    # 枚举单个快照下的用户元数据。
    SNAP_METADATA_LIST    = 'snap-metadata-ls'
    # 仅删除指定快照上的元数据键。
    SNAP_METADATA_REMOVE  = 'snap-metadata-rm'
    # 查询子卷与上层服务的关联标记。
    EARMARK_GET           = 'earmark-get'
    # 设置子卷用途标记，供上层服务识别。
    EARMARK_SET           = 'earmark-set'
    # 清除用途标记，保留子卷本身。
    EARMARK_CLEAR          = 'earmark-clear'
    # 读写快照可见性共用这一操作类别。
    SNAPSHOT_VISIBILITY   = 'snapshot-visibility'
    # 查询子卷记录的加密标签。
    ENCTAG_GET            = 'enctag-get'
    # 更新加密标签这一元数据字段。
    ENCTAG_SET            = 'enctag-set'
    # 清除已记录的加密标签。
    ENCTAG_CLEAR          = 'enctag-clear'
    # 标识启用子卷隔离的请求。
    QUARANTINE_ENABLE     = 'quarantine-enable'
    # 解除隔离使用独立标识，便于与启用操作区分。
    QUARANTINE_DISABLE    = 'quarantine-disable'

# 定义版本化子卷的公共接口，具体行为由加载器选出的实现提供。
class SubvolumeTemplate(object):
    # 模板没有可用于加载的版本号。
    VERSION = None # type: int

    # 默认实现直接返回模板占位值，具体版本须自行提供版本号。
    @staticmethod
    def version():
        return SubvolumeTemplate.VERSION

    # 具体实现需在交出对象前根据操作意图校验状态。
    def open(self, op_type):
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 克隆状态查询由支持克隆元数据的版本实现。
    def status(self):
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 创建接口约定允许重试，布局、配额和权限由版本实现设置。
    def create(self, size, isolate_nspace, pool, mode, uid, gid):
        """
        set up metadata, pools and auth for a subvolume.

        This function is idempotent.  It is safe to call this again
        for an already-created subvolume, even if it is in use.

        :param size: In bytes, or None for no size limit
        :param isolate_nspace: If true, use separate RADOS namespace for this subvolume
        :param pool: the RADOS pool where the data objects of the subvolumes will be stored
        :param mode: the user permissions
        :param uid: the user identifier
        :param gid: the group identifier
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 准备目标并记录源快照，实际数据复制在异步阶段执行。
    def create_clone(self, pool, source_volname, source_subvolume, snapname):
        """
        prepare a subvolume to be cloned.

        :param pool: the RADOS pool where the data objects of the cloned subvolume will be stored
        :param source_volname: source volume of snapshot
        :param source_subvolume: source subvolume of snapshot
        :param snapname: snapshot name to be cloned from
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 删除接口负责撤销访问，数据清理可在后续回收阶段完成。
    def remove(self):
        """
        make a subvolume inaccessible to guests.

        This function is idempotent.  It is safe to call this again

        :param: None
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 调整配额时由具体版本检查缩容限制并返回上限和用量。
    def resize(self, newsize, nshrink):
        """
        resize a subvolume

        :param newsize: new size In bytes (or inf/infinite)
        :return: new quota size and used bytes as a tuple
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 具体版本选择写入子树分配策略的目录。
    def pin(self, pin_type, pin_setting):
        """
        pin a subvolume

        :param pin_type: type of pin
        :param pin_setting: setting for pin
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 从具体子卷的数据布局确定快照创建位置。
    def create_snapshot(self, snapname):
        """
        snapshot a subvolume.

        :param: subvolume snapshot name
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 删除前由版本实现检查快照是否仍有关联克隆。
    def remove_snapshot(self, snapname):
        """
        remove a subvolume snapshot.

        :param: subvolume snapshot name
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 快照枚举规则取决于版本所使用的快照目录。
    def list_snapshots(self):
        """
        list all subvolume snapshots.

        :param: None
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 将源快照与待复制目标关联，使后台能找到该克隆。
    def attach_snapshot(self, snapname, tgt_subvolume):
        """
        attach a snapshot to a target cloned subvolume. the target subvolume
        should be an empty subvolume (type "clone") in "pending" state.

        :param: snapname: snapshot to attach to a clone
        :param: tgt_subvolume: target clone subvolume
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")

    # 解除源快照对克隆的跟踪，具体实现可按跟踪标识定位记录。
    def detach_snapshot(self, snapname, tgt_subvolume):
        """
        detach a snapshot from a target cloned subvolume. the target subvolume
        should either be in "failed" or "completed" state.

        :param: snapname: snapshot to detach from a clone
        :param: tgt_subvolume: target clone subvolume
        :return: None
        """
        raise VolumeException(-errno.ENOTSUP, "operation not supported.")
