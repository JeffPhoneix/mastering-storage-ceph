import errno

import cephfs

from ..exception import VolumeException
from ceph.utils import strtobool

# 按策略将目标秩、分布式开关和随机分配概率转换为数值。
_pin_value = {
    "export": lambda x: int(x),
    "distributed": lambda x: int(strtobool(x)),
    "random": lambda x: float(x),
}
# 将命令中的策略名映射到 CephFS 识别的目录扩展属性。
_pin_xattr = {
    "export": "ceph.dir.pin",
    "distributed": "ceph.dir.pin.distributed",
    "random": "ceph.dir.pin.random",
}

# 在指定目录写入 MDS 子树分配策略。
def pin(fs, path, pin_type, pin_setting):
    """
    Set a pin on a directory.
    """
    # 调用方须提供已知策略，未知名称会触发断言。
    assert pin_type in _pin_xattr

    try:
        # 分布式开关写成整数，随机概率保留小数。
        pin_setting = _pin_value[pin_type](pin_setting)
    # 类型转换失败直接返回参数错误，这里未检查数值范围。
    except ValueError:
        raise VolumeException(-errno.EINVAL, f"pin value wrong type: {pin_setting}")

    try:
        # 写入策略属性后即返回，不等待子树迁移完成。
        fs.setxattr(path, _pin_xattr[pin_type], str(pin_setting).encode('utf-8'), 0)
    # 文件系统拒绝设置时向卷命令传递负错误码。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])
