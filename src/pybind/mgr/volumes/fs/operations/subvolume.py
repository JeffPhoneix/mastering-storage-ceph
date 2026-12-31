from contextlib import contextmanager

from .volume import open_volume, open_volume_lockless
from .group import open_group
from .template import SubvolumeOpType
from .versions import loaded_subvolumes

# 为新子卷选择加载器登记的最高版本实现。
def create_subvol(mgr, fs, vol_spec, group, subvolname, size, isolate_nspace, pool, mode, uid, gid, earmark, normalization, casesensitive, enctag):
    """
    create a subvolume (create a subvolume with the max known version).

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param group: group object for the subvolume
    :param size: In bytes, or None for no size limit
    :param isolate_nspace: If true, use separate RADOS namespace for this subvolume
    :param pool: the RADOS pool where the data objects of the subvolumes will be stored
    :param mode: the user permissions
    :param uid: the user identifier
    :param gid: the group identifier
    :param earmark: metadata string to identify if subvolume is associated with nfs/smb
    :param normalization: the unicode normalization form to use (nfd, nfc, nfkd or nfkc)
    :param casesensitive: whether to make the subvolume case insensitive or not
    :param enctag: metadata string to associate subvolume with an encryption tag
    :return: None
    """
    # 用目标组和子卷名构造对象，此时还没有创建数据目录。
    subvolume = loaded_subvolumes.get_subvolume_object_max(mgr, fs, vol_spec, group, subvolname)
    # 将字节配额、命名空间隔离、属主和标签等交给版本实现写入。
    subvolume.create(size, isolate_nspace, pool, mode, uid, gid, earmark, normalization, casesensitive, enctag)


# 准备克隆目标及其来源信息，后台复制由外层另行调度。
def create_clone(mgr, fs, vol_spec, group, subvolname, pool, source_volume, source_subvolume, snapname):
    """
    create a cloned subvolume.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param group: group object for the clone
    :param subvolname: clone subvolume nam
    :param pool: the RADOS pool where the data objects of the cloned subvolume will be stored
    :param source_volume: source subvolumes volume name
    :param source_subvolume: source (parent) subvolume object
    :param snapname: source subvolume snapshot
    :return None
    """
    # 目标按新建子卷选版本，不要求与源子卷的版本一致。
    subvolume = loaded_subvolumes.get_subvolume_object_max(mgr, fs, vol_spec, group, subvolname)
    # 传入源对象和快照名，之后由调用方关联快照并排队。
    subvolume.create_clone(pool, source_volume, source_subvolume, snapname)


# 将强制打开和删除时是否保留快照作为两个独立选择。
def remove_subvol(mgr, fs, vol_spec, group, subvolname, force=False, retainsnaps=False):
    """
    remove a subvolume.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param group: group object for the subvolume
    :param subvolname: subvolume name
    :param force: force remove subvolumes
    :return: None
    """
    # 强制模式改变打开阶段对路径缺失的处理，仍需经过版本检查。
    op_type = SubvolumeOpType.REMOVE if not force else SubvolumeOpType.REMOVE_FORCE
    # 以删除意图打开现有子卷，状态不允许时不会进入删除操作。
    with open_subvol(mgr, fs, vol_spec, group, subvolname, op_type) as subvolume:
        # 由版本实现决定移走整个目录还是保留快照及元数据。
        subvolume.remove(retainsnaps)


# 按已有元数据选择实现，并在交出对象前校验操作是否合法。
@contextmanager
def open_subvol(mgr, fs, vol_spec, group, subvolname, op_type):
    """
    open a subvolume. This API is to be used as a context manager.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param group: group object for the subvolume
    :param subvolname: subvolume name
    :param op_type: operation type for which subvolume is being opened
    :return: yields a subvolume object (subclass of SubvolumeTemplate)
    """
    # 加载器可能升级旧格式或补建旧式子卷元数据，再按版本实例化。
    subvolume = loaded_subvolumes.get_subvolume_object(mgr, fs, vol_spec, group, subvolname)
    # 版本实现按子卷类型与状态检查本次操作并刷新必要属性。
    subvolume.open(op_type)
    # 调用方只在校验通过后拿到对象，文件系统句柄仍由外层持有。
    yield subvolume


# 从卷名开始逐层打开，向调用方同时提供卷句柄、组和子卷。
@contextmanager
def open_subvol_in_vol(vc, vol_spec, vol_name, group_name, subvol_name,
                       op_type, lockless=False):
    # 默认串行访问，显式选择无锁时不获取模块全局锁。
    open_vol = open_volume_lockless if lockless else open_volume

    # 卷上下文覆盖后续全部访问，退出时归还连接池句柄。
    with open_vol(vc, vol_name) as vol_handle:
        # 先解析默认组或检查指定组是否存在。
        with open_group(vol_handle, vol_spec, group_name) as group:
            # 传入实际操作类型，避免绕过版本实现的状态限制。
            with open_subvol(vc.mgr, vol_handle, vol_spec, group, subvol_name,
                             op_type) as subvol:
                # 在同一卷上下文内交出三者，便于继续操作关联对象。
                yield vol_handle, group, subvol


# 已有卷句柄时复用外层的锁范围，形参 lockless 在这里不参与选择。
@contextmanager
def open_subvol_in_group(mgr, vol_handle, vol_spec, group_name, subvol_name,
                         op_type, lockless=False):
    # 仅打开指定组，避免重复进入不可重入的卷锁。
    with open_group(vol_handle, vol_spec, group_name) as group:
        # 沿用调用方指定的操作类型加载并检查子卷。
        with open_subvol(mgr, vol_handle, vol_spec, group, subvol_name,
                         op_type) as subvol:
            # 只交出子卷，外层仍负责归还卷句柄。
            yield subvol


# 供克隆收尾按目标元数据找回源子卷及快照。
@contextmanager
def open_clone_subvol_pair_in_vol(vc, vol_spec, vol_name, group_name,
                                  subvol_name, lockless=False, failed=False):

    # 以克隆内部操作打开目标，锁的范围覆盖后续源端访问。
    with open_subvol_in_vol(vc, vol_spec, vol_name, group_name, subvol_name,
                            SubvolumeOpType.CLONE_INTERNAL, lockless) \
                            as (vol_handle, _, dst_subvol):
        # 从目标取回来源信息，后续仍使用当前卷句柄。
        src_volname, src_group_name, src_subvol_name, src_snap_name = \
            dst_subvol.get_clone_source()

        # 同组同名时复用目标对象，避免两个元数据副本相互覆盖。
        if group_name == src_group_name and subvol_name == src_subvol_name:
            # use the same subvolume to avoid metadata overwrites
            yield (dst_subvol, dst_subvol, src_snap_name)
        else:
            # 失败收尾使用专门的操作类型，允许版本实现容忍源数据路径缺失。
            if failed:
                op_type = SubvolumeOpType.CLONE_FAILED
            else:
                # 正常收尾按克隆源的访问条件打开。
                op_type = SubvolumeOpType.CLONE_SOURCE

            # 在原句柄内打开另一子卷，不再次获取卷锁。
            with open_subvol_in_group(vc.mgr, vol_handle, vol_spec,
                                      src_group_name, src_subvol_name,
                                      op_type) \
                                      as src_subvol:
                # 按目标、源、快照名的顺序交给解除关联逻辑。
                yield (dst_subvol, src_subvol, src_snap_name)


# 在调用方已打开的卷上配对源和目标，供实际数据复制使用。
@contextmanager
def open_clone_subvol_pair_in_group(mgr, vol_handle, vol_spec, volname,
                                    group_name, subvol_name, lockless=False):
    # 沿用现有句柄的锁状态，内部打开不会自行补锁。
    with open_subvol_in_group(mgr, vol_handle, vol_spec, group_name,
                              subvol_name, SubvolumeOpType.CLONE_INTERNAL,
                              lockless) as dst_subvol:
        # 从目标元数据读取快照来源，不根据记录的卷名另开连接。
        src_volname, src_group_name, src_subvol_name, src_snap_name = \
            dst_subvol.get_clone_source()

        # 同名同组的源和目标共享一个元数据对象。
        if group_name == src_group_name and subvol_name == src_subvol_name:
            # use the same subvolume to avoid metadata overwrites
            yield (dst_subvol, dst_subvol, src_snap_name)
        else:
            # 其他情况按源子卷的状态约束另行打开。
            with open_subvol_in_group(mgr, vol_handle, vol_spec,
                                      src_group_name, src_subvol_name,
                                      SubvolumeOpType.CLONE_SOURCE) \
                                      as src_subvol:
                # 复制方据此从源快照路径读取并写入目标数据目录。
                yield (dst_subvol, src_subvol, src_snap_name)
