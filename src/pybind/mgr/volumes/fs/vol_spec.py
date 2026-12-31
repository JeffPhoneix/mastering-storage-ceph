from .operations.index import Index
from .operations.group import Group
from .operations.trash import Trash
from .operations.versions.subvolume_base import SubvolumeBase


# 集中约定前台卷操作与后台任务共同解析的目录和命名空间。
class VolSpec(object):
    """
    specification of a "volume" -- base directory and various prefixes.
    """

    # where shall we (by default) create subvolumes
    # 默认在此根目录下按组组织子卷。
    DEFAULT_SUBVOL_PREFIX = "/volumes"
    # and the default namespace
    # 隔离数据池命名空间时使用的名称前缀。
    DEFAULT_NS_PREFIX = "fsvolumens_"
    # default mode for subvol prefix and group
    # 创建根目录和组时使用的八进制权限位。
    DEFAULT_MODE = 0o755
    # internal directories
    # 枚举用户组时需要识别默认组、索引、回收站和旧配置目录。
    INTERNAL_DIRS = [Group.NO_GROUP_NAME, Index.GROUP_NAME, Trash.GROUP_NAME, SubvolumeBase.LEGACY_CONF_DIR]

    # 快照目录由客户端配置提供，另外两个前缀允许覆盖。
    def __init__(self, snapshot_prefix, subvolume_prefix=None, pool_ns_prefix=None):
        # 快照枚举和路径构造必须使用同一个目录名。
        self.snapshot_prefix = snapshot_prefix
        # 未指定或传入空值时使用标准子卷根目录。
        self.subvolume_prefix = subvolume_prefix if subvolume_prefix else VolSpec.DEFAULT_SUBVOL_PREFIX
        # 空前缀回退到默认命名空间约定。
        self.pool_ns_prefix = pool_ns_prefix if pool_ns_prefix else VolSpec.DEFAULT_NS_PREFIX

    # 返回拼接快照路径时使用的目录分量。
    @property
    def snapshot_dir_prefix(self):
        """
        Return the snapshot directory prefix
        """
        return self.snapshot_prefix

    # 返回组、索引和回收站共同所在的顶层目录。
    @property
    def base_dir(self):
        """
        Return the top level directory under which subvolumes/groups are created
        """
        return self.subvolume_prefix

    # 这里只返回前缀，具体子卷标识由调用方拼接。
    @property
    def fs_namespace(self):
        """
        return a filesystem namespace by stashing pool namespace prefix and subvolume-id
        """
        return self.pool_ns_prefix
