import os
import errno

import cephfs

from ..exception import VolumeException


# 通过在快照目录下创建同名目录请求 CephFS 创建快照。
def mksnap(fs, snappath):
    """
    Create a snapshot, or do nothing if it already exists.
    """
    try:
        # snap create does not accept mode -- use default
        # 使用调用方拼好的快照路径，权限参数只满足目录接口要求。
        fs.mkdir(snappath, 0o755)
    # 同名快照已存在时允许重复创建，不替换原快照。
    except cephfs.ObjectExists:
        return
    # 其他错误转换为卷异常，避免误报创建成功。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])

        
# 先确认快照路径可访问，再通过删除目录移除快照。
def rmsnap(fs, snappath):
    """
    Remove a snapshot
    """
    try:
        # 查询和删除是两次调用，期间快照仍可能被其他请求移除。
        fs.stat(snappath)
        # 交由 CephFS 执行快照删除，无需遍历快照内容。
        fs.rmdir(snappath)
    # 任一步发现路径缺失都向上层报告带快照名的 ENOENT。
    except cephfs.ObjectNotFound:
        raise VolumeException(-errno.ENOENT, "snapshot '{0}' does not exist".format(os.path.basename(snappath)))
    # 其他删除失败保留文件系统的错误原因。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])
