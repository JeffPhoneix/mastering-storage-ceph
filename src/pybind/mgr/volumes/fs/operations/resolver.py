import os

from .group import Group


# 按层拆分以单个根斜杠起始的绝对路径，保留根作为首项。
def splitall(path):
    # 递归只在根路径终止，调用方需先将字节路径解码。
    if path == "/":
        return ["/"]
    # 每轮分离最后一级，再从根到叶拼回各分量。
    s = os.path.split(path)
    return splitall(s[0]) + [s[1]]


# 从克隆索引指向的基础目录恢复组名和子卷名。
def resolve_group_and_subvolume_name(vol_spec, sv_path):
    # 期望根、卷前缀目录、组和子卷四项。
    parts = splitall(sv_path)
    # 拒绝其他前缀及多出数据目录层级的路径。
    if len(parts) != 4 or os.path.join(parts[0], parts[1]) != vol_spec.subvolume_prefix:
        return None
    # 将磁盘上的默认组保留名还原为打开组所需的空参数。
    groupname = None if parts[2] == Group.NO_GROUP_NAME else parts[2]
    # 最后一项指向子卷本身，供后台按名重新打开。
    subvolname = parts[3]
    return (groupname, subvolname)


# 从组内回收条目的目标路径找回需要复查的子卷。
def resolve_trash(vol_spec, path):
    # 末两级应为子卷内的回收目录和待清理条目。
    parts = splitall(path)
    # 同时核对深度、卷前缀和回收目录位置，不检查末项格式。
    if len(parts) != 6 or os.path.join(parts[0], parts[1]) != vol_spec.subvolume_prefix or \
       parts[4] != '.trash':
        return None
    # 默认组通过空参数打开，避免显式访问内部组名。
    groupname = None if parts[2] == Group.NO_GROUP_NAME else parts[2]
    # 忽略回收条目名，返回其所属子卷供清理方复查。
    subvolname = parts[3]
    return (groupname, subvolname)
