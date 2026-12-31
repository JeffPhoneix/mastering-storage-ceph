import errno

import cephfs

from ..exception import VolumeException
from ceph.utils import strtobool

# 写入只接受三个单项，大小写开关转为整数，其余两项保留文本。
_charmap_type = {
    "casesensitive": lambda x: int(strtobool(x)),
    "normalization": lambda x: str(x),
    "encoding": lambda x: str(x),
}

# 更新目录的一项文件名匹配设置并回读完整字符映射。
def charmap_set(fs, path, setting, value):
    """
    Set and get a charmap on a directory.
    """

    # 在拼接扩展属性名之前拒绝未知设置和整表写入。
    if setting not in _charmap_type:
        raise VolumeException(-errno.EINVAL, "charmap setting invalid")

    try:
        # 按设置类型转换，布尔值最终写成文本 0 或 1。
        value = _charmap_type[setting](value)
    # 转换失败在访问文件系统前就返回参数错误。
    except ValueError:
        raise VolumeException(-errno.EINVAL, f"charmap value wrong type: {setting}")

    try:
        # 用 UTF-8 写入单项，标志为零允许新建或覆盖。
        fs.setxattr(path, f"ceph.dir.{setting}", str(value).encode('utf-8'), 0)
    # 将文件系统错误码转为卷接口使用的负值。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])

    try:
        # 以文件系统返回的组合值为准，包含本次未修改的设置。
        return fs.getxattr(path, "ceph.dir.charmap").decode('utf-8')
    # 回读失败会报错，但此前的写入不会回滚。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])

# 删除整个目录字符映射，调用方无需逐项清除。
def charmap_rm(fs, path):
    """
    Remove a charmap on a directory.
    """

    try:
        # 直接移除组合属性，缺失等错误也交给上层判断。
        fs.removexattr(path, "ceph.dir.charmap", 0)
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])

# 按名称读取单项设置或完整字符映射。
def charmap_get(fs, path, setting):
    """
    Get a charmap on a directory.
    """

    # 读取额外允许组合属性 charmap。
    if setting not in _charmap_type and setting != 'charmap':
        raise VolumeException(-errno.EINVAL, "charmap setting invalid")

    try:
        # 返回解码后的文本，大小写开关也不在这里转为布尔值。
        return fs.getxattr(path, f"ceph.dir.{setting}").decode('utf-8')
    # 属性缺失时保留错误语义，不套用组信息查询的默认值。
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])
