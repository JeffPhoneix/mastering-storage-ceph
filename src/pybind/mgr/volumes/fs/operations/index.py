import errno
import os

from ..exception import VolumeException
from .template import GroupTemplate

# 为卷内各类追踪记录提供共同目录和登记接口。
class Index(GroupTemplate):
    # 内部目录名用于隔离索引和普通子卷组。
    GROUP_NAME = "_index"

    # 绑定外层打开的文件系统和该卷的路径约定。
    def __init__(self, fs, vol_spec):
        # 登记与移除都通过同一个借用的句柄访问 CephFS。
        self.fs = fs
        # 卷规格提供存放内部目录的基础路径。
        self.vol_spec = vol_spec
        # 固定使用保留组名，具体索引在其下再分目录。
        self.groupname = Index.GROUP_NAME

    # 以字节路径提供索引根，便于与目录项名称拼接。
    @property
    def path(self):
        return os.path.join(self.vol_spec.base_dir.encode('utf-8'), self.groupname.encode('utf-8'))

    # 基类没有定义记录格式，直接登记会返回参数错误。
    def track(self, *args):
        raise VolumeException(-errno.EINVAL, "operation not supported.")

    # 具体索引必须自行解释跟踪标识并实现解除登记。
    def untrack(self, tracking_id):
        raise VolumeException(-errno.EINVAL, "operation not supported.")
