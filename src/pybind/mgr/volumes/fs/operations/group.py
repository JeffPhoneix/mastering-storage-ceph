import os
import errno
import logging
from contextlib import contextmanager

import cephfs

from .snapshot_util import mksnap, rmsnap
from .charmap_util import charmap_get, charmap_set, charmap_rm
from .pin_util import pin
from .template import GroupTemplate
from ..fs_util import listdir, listsnaps, get_ancestor_xattr, create_base_dir, has_subdir
from ..exception import VolumeException

log = logging.getLogger(__name__)


# 将子卷组映射到卷内目录，集中管理其属性、子卷和快照。
class Group(GroupTemplate):
    # Reserved subvolume group name which we use in paths for subvolumes
    # that are not assigned to a group (i.e. created with group=None)
    # 未指定组的子卷也有实际父目录，磁盘上使用此保留名。
    NO_GROUP_NAME = "_nogroup"

    # 先检查显式组名，再将未指定组的请求映射到默认目录。
    def __init__(self, fs, vol_spec, groupname, allow_nogroup_op=False):
        # 显式传入保留名与省略组名走不同的权限检查。
        if groupname == Group.NO_GROUP_NAME:
            # 只有调用方明确放行才能直接操作默认组名。
            if not allow_nogroup_op:
                raise VolumeException(-errno.EPERM, "Operation not permitted for group '{0}' as it is an internal group.".format(groupname))
        # 其他内部目录不能作为用户组，即使允许默认组操作也一样。
        elif groupname in vol_spec.INTERNAL_DIRS:
            raise VolumeException(-errno.EINVAL, "'{0}' is an internal directory and not a valid group name.".format(groupname))
        # 借用卷上下文的文件系统句柄执行目录操作。
        self.fs = fs
        # 打开目录后缓存属主，供未指定用户的子卷继承。
        self.user_id = None
        # 属组与属主一同读取，默认目录尚未建立时两者都为空。
        self.group_id = None
        # 保存基础目录和快照目录的命名约定。
        self.vol_spec = vol_spec
        # 省略组名或传入空名时使用实际的默认目录名。
        self.groupname = groupname if groupname else Group.NO_GROUP_NAME

    # 用编码后的卷基础目录和组名生成 CephFS 路径。
    @property
    def path(self):
        return os.path.join(self.vol_spec.base_dir.encode('utf-8'), self.groupname.encode('utf-8'))

    # 返回实际组名，默认组也返回保留名。
    @property
    def group_name(self):
        return self.groupname

    # 供子卷设置属主时读取组目录的用户编号。
    @property
    def uid(self):
        return self.user_id

    # 缓存打开时取得的用户编号，不在此处修改目录属主。
    @uid.setter
    def uid(self, val):
        self.user_id = val

    # 供子卷在缺少显式属组时读取组编号。
    @property
    def gid(self):
        return self.group_id

    # 保存目录查询得到的属组编号，写入磁盘由属性设置函数负责。
    @gid.setter
    def gid(self, val):
        self.group_id = val

    # 按解析后的目录名判断能否容忍默认目录尚未创建。
    def is_default_group(self):
        return self.groupname == Group.NO_GROUP_NAME

    # 列出组下的子目录名，不返回普通文件。
    def list_subvolumes(self):
        try:
            # 使用默认的目录过滤规则排除点目录和非目录项。
            return listdir(self.fs, self.path)
        except VolumeException as ve:
            # listing a default group when it's not yet created
            # 仅默认组缺失时视为空列表，其他错误继续上抛。
            if ve.errno == -errno.ENOENT and self.is_default_group():
                return []
            raise

    # 只检查是否存在子目录，避免收集完整名称列表。
    def has_subvolumes(self):
        try:
            # 找到首个子目录即可结束扫描。
            return has_subdir(self.fs, self.path)
        except VolumeException as ve:
            # listing a default group when it's not yet created
            # 默认目录尚不存在也表示没有子卷。
            if ve.errno == -errno.ENOENT and self.is_default_group():
                return False
            raise

    # 将子树分配策略写到组目录这一层。
    def pin(self, pin_type, pin_setting):
        return pin(self.fs, self.path, pin_type, pin_setting)

    # 修改组目录的一项字符映射并返回组合设置。
    def charmap_set(self, setting, value):
        return charmap_set(self.fs, self.path, setting, value)

    # 移除组目录的整套字符映射。
    def charmap_rm(self):
        return charmap_rm(self.fs, self.path)

    # 查询组目录的指定字符映射属性。
    def charmap_get(self, setting):
        return charmap_get(self.fs, self.path, setting)

    # 在组根创建覆盖该目录树的快照。
    def create_snapshot(self, snapname):
        # 使用卷指定的快照目录前缀，避免把快照建在单个子卷下。
        snappath = os.path.join(self.path,
                                self.vol_spec.snapshot_dir_prefix.encode('utf-8'),
                                snapname.encode('utf-8'))
        # 同名快照已存在时由公共创建接口按成功处理。
        mksnap(self.fs, snappath)

    # 按组级快照路径删除指定快照。
    def remove_snapshot(self, snapname):
        # 在当前组的快照目录下定位名称。
        snappath = os.path.join(self.path,
                                self.vol_spec.snapshot_dir_prefix.encode('utf-8'),
                                snapname.encode('utf-8'))
        # 将快照缺失错误交给上层决定是否忽略。
        rmsnap(self.fs, snappath)

    # 仅列出本组直接创建的快照。
    def list_snapshots(self):
        try:
            # 先定位卷规格指定的快照目录。
            dirpath = os.path.join(self.path,
                                   self.vol_spec.snapshot_dir_prefix.encode('utf-8'))
            # 过滤从上级目录继承的快照，避免当成本组可管理的条目。
            return listsnaps(self.fs, self.vol_spec, dirpath, filter_inherited_snaps=True)
        except VolumeException as ve:
            # 快照目录缺失时返回空列表，其他读取失败继续传播。
            if ve.errno == -errno.ENOENT:
                return []
            raise

    # 汇总组目录的属主、时间、布局、字符映射及字节配额。
    def info(self):
        # 一次读取所需的目录属性，末级为符号链接时不跟随。
        st = self.fs.statx(self.path, cephfs.CEPH_STATX_BTIME | cephfs.CEPH_STATX_SIZE
                           | cephfs.CEPH_STATX_UID | cephfs.CEPH_STATX_GID | cephfs.CEPH_STATX_MODE
                           | cephfs.CEPH_STATX_ATIME | cephfs.CEPH_STATX_MTIME | cephfs.CEPH_STATX_CTIME,
                           cephfs.AT_SYMLINK_NOFOLLOW)
        # 用目录报告的字节数计算配额使用率。
        usedbytes = st["size"]
        try:
            # 配额属性按十进制字节数解析。
            nsize = int(self.fs.getxattr(self.path, 'ceph.quota.max_bytes').decode('utf-8'))
        # 未设置上限时以零表示无限制。
        except cephfs.NoData:
            nsize = 0

        try:
            # 数据池名称直接读取组目录的布局属性。
            data_pool = self.fs.getxattr(self.path, 'ceph.dir.layout.pool').decode('utf-8')
        # 无法取得池名时终止查询，不以空池名代替错误。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        try:
            # 查询文件名采用的 Unicode 规范化形式。
            normalization = self.fs.getxattr(self.path, 'ceph.dir.normalization').decode('utf-8')
        # 未配置规范化时对外显示为 none。
        except cephfs.NoData:
            normalization = "none"

        try:
            # 大小写属性以文本形式存储，只有 1 转为真。
            casesensitive = self.fs.getxattr(self.path, 'ceph.dir.casesensitive').decode('utf-8')
            casesensitive = casesensitive == "1"
        # 没有该属性时按区分大小写返回。
        except cephfs.NoData:
            casesensitive = True

        try:
            # 读取布局命名空间以反映组级数据隔离设置。
            pool_namespace = self.fs.getxattr(
                self.path, 'ceph.dir.layout.pool_namespace').decode('utf-8')
        # 无命名空间属性时返回空名称。
        except cephfs.NoData:
            pool_namespace = ""

        # 将时间转为字符串，属主和字节用量保留为整数。
        return {'uid': int(st["uid"]),
                'gid': int(st["gid"]),
                'atime': str(st["atime"]),
                'mtime': str(st["mtime"]),
                'ctime': str(st["ctime"]),
                'mode': int(st["mode"]),
                'data_pool': data_pool,
                'pool_namespace': pool_namespace,
                'created_at': str(st["btime"]),
                # 零上限显示为无限，避免将其解释为不能再写入。
                'bytes_quota': "infinite" if nsize == 0 else nsize,
                'bytes_used': int(usedbytes),
                # 无上限时不计算比例，有限配额按百分数保留两位小数。
                'bytes_pcent': "undefined" if nsize == 0 else '{0:.2f}'.format((float(usedbytes) / nsize) * 100.0),
                'normalization': normalization,
                'casesensitive': casesensitive,
        }

    # 调整组的字节上限，可选择拒绝低于当前用量的请求。
    def resize(self, newsize, noshrink):
        try:
            # 先把数值参数按字节解析为整数。
            newsize = int(newsize)
            # 数字零和负值都无效，解除限制需用专用文本参数。
            if newsize <= 0:
                raise VolumeException(-errno.EINVAL, "Invalid subvolume group size")
        # 只有整数解析失败才尝试识别无限配额。
        except ValueError:
            newsize = newsize.lower()
            # 忽略大小写后仅接受两种无限制写法。
            if not (newsize == "inf" or newsize == "infinite"):
                raise (VolumeException(-errno.EINVAL, "invalid size option '{0}'".format(newsize)))
            # 写入零表示解除限制，此时无需防止缩容。
            newsize = 0
            noshrink = False

        try:
            # 读取原上限以避免重复写入同一配额。
            maxbytes = int(self.fs.getxattr(self.path, 'ceph.quota.max_bytes').decode('utf-8'))
        # 属性缺失和显式无限制使用同一比较值。
        except cephfs.NoData:
            maxbytes = 0
        # 其他错误无法判断现有上限，直接报告失败。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        # 保存调整前看到的用量供检查和返回，写入后不再重新统计。
        group_stat = self.fs.stat(self.path)
        # 仅有限上限低于已用字节数时才需要考虑拒绝。
        if newsize > 0 and newsize < group_stat.st_size:
            # 开启保护也允许降低原配额，只要新值仍覆盖实际用量。
            if noshrink:
                raise VolumeException(-errno.EINVAL, "Can't resize the subvolume group. The new size"
                                      " '{0}' would be lesser than the current used size '{1}'"
                                      .format(newsize, group_stat.st_size))

        # 上限未变化时跳过写入，仍返回本轮读取的用量。
        if not newsize == maxbytes:
            try:
                # 将字节上限编码为十进制文本交给 CephFS。
                self.fs.setxattr(self.path, 'ceph.quota.max_bytes', str(newsize).encode('utf-8'), 0)
            # 写入被拒绝时保留错误码并补充组配额上下文。
            except cephfs.Error as e:
                raise (VolumeException(-e.args[0],
                                       "Cannot set new size for the subvolume group. '{0}'".format(e.args[1])))
        # 返回目标上限和写前用量，不表示已回收任何数据。
        return newsize, group_stat.st_size

# 新建组和重复创建已有组共用逐项写入流程，后续出错不会逐项撤销。
def set_group_attrs(fs, path, attrs):
    # set subvolume group attrs
    # set size
    # 配额缺省时不覆盖已有上限。
    quota = attrs.get("quota")
    # 显式零仍需写入，以便清除已有配额。
    if quota is not None:
        try:
            # 先设置目录字节上限，再处理布局和属主。
            fs.setxattr(path, 'ceph.quota.max_bytes', str(quota).encode('utf-8'), 0)
        # 对非法配额返回具体请求值，便于区分其他属性错误。
        except cephfs.InvalidValue:
            raise VolumeException(-errno.EINVAL, "invalid size specified: '{0}'".format(quota))
        # 其余配额写入错误沿用文件系统错误原因。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # set pool layout
    # 优先使用请求指定的数据池。
    pool = attrs.get("data_pool")
    # 未指定池时先检查本目录，缺失再逐层向父目录查找。
    if not pool:
        pool = get_ancestor_xattr(fs, path, "ceph.dir.layout.pool")
    try:
        # 将选定的池显式固定在组目录布局上。
        fs.setxattr(path, 'ceph.dir.layout.pool', pool.encode('utf-8'), 0)
    # 非法池名在此转换为卷接口的参数错误。
    except cephfs.InvalidValue:
        raise VolumeException(-errno.EINVAL,
                              "Invalid pool layout '{0}'. It must be a valid data pool".format(pool))

    # set uid/gid
    # 属主缺省时仍会设置为零，已有组也适用。
    uid = attrs.get("uid")
    if uid is None:
        uid = 0
    else:
        try:
            # 显式编号必须能转成非负整数。
            uid = int(uid)
            # 负值与转换失败统一按非法用户编号报告。
            if uid < 0:
                raise ValueError
        except ValueError:
            raise VolumeException(-errno.EINVAL, "invalid UID")

    # 属组独立取值，缺省也使用零。
    gid = attrs.get("gid")
    if gid is None:
        gid = 0
    else:
        try:
            # 将显式属组转为文件系统接口需要的整数。
            gid = int(gid)
            # 拒绝负编号，避免被解释为保留原属组。
            if gid < 0:
                raise ValueError
        except ValueError:
            raise VolumeException(-errno.EINVAL, "invalid GID")
    # 两个编号均通过校验后一次修改目录属主与属组。
    fs.chown(path, uid, gid)

    # set mode
    # 新建路径已通过 mkdir 设置模式，已有组可另传模式更新。
    mode = attrs.get("mode", None)
    # 传入模式时才修改权限，数值零也是有效请求。
    if mode is not None:
        # 对路径本身设置权限，不跟随末级链接。
        fs.lchmod(path, mode)

    # 规范化形式缺省时保留目录当前设置。
    normalization = attrs.get("normalization")
    if normalization is not None:
        try:
            # 写入单项字符属性，失败时此前的布局和属主可能已生效。
            fs.setxattr(path, "ceph.dir.normalization", normalization.encode('utf-8'), 0)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 只在明确要求忽略大小写时写入关闭值。
    casesensitive = attrs.get("casesensitive")
    # 传入真值不会把已有的不区分大小写设置改回去。
    if casesensitive is False:
        try:
            # 使用文件系统约定的文本零关闭大小写区分。
            fs.setxattr(path, "ceph.dir.casesensitive", "0".encode('utf-8'), 0)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # set pool namespace (for namespace isolation)
    # 未请求隔离时调用方可以省略命名空间字段。
    pool_namespace = attrs.get("pool_namespace")
    # 空字符串也会写入，只有空值对象才跳过。
    if pool_namespace is not None:
        try:
            # 将命名空间写入组布局，供下级目录使用。
            fs.setxattr(path, 'ceph.dir.layout.pool_namespace',
                        pool_namespace.encode('utf-8'), 0)
        # 最后一步失败也要报告，不能把部分设置视为成功。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

# 创建新组目录并配置属性，失败时尽力移除本次新建的目录。
def create_group(fs, vol_spec, groupname, size, pool, mode, uid, gid, normalization, casesensitive, namespace_isolated=False, pool_namespace=None):
    """
    create a subvolume group.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param groupname: subvolume group name
    :param size: In bytes, or None for no size limit
    :param pool: the RADOS pool where the data objects of the subvolumes will be stored
    :param mode: the user permissions
    :param uid: the user identifier
    :param gid: the group identifier
    :param normalization: the unicode normalization form to use (nfd, nfc, nfkd or nfkc)
    :param casesensitive: whether to make the subvolume case insensitive or not
    :param namespace_isolated: whether to enable RADOS namespace isolation for the group
    :param pool_namespace: an explicit RADOS namespace to use; if None, auto-generated from group name
    :return: None
    """
    # 创建前先通过组构造函数拒绝内部保留名。
    group = Group(fs, vol_spec, groupname)
    # 固定本次创建与失败清理使用的同一路径。
    path = group.path
    # 将卷的公共父目录转换为文件系统字节路径。
    vol_spec_base_dir = group.vol_spec.base_dir.encode('utf-8')

    # create vol_spec base directory with default mode(0o755) if it doesn't exist
    # 缺少公共父目录时按卷默认模式补建。
    create_base_dir(fs, vol_spec_base_dir, vol_spec.DEFAULT_MODE)
    # 组目录使用请求模式，创建失败不会进入后面的删除补偿。
    fs.mkdir(path, mode)
    try:
        # 汇集其余属性，避免在新建后重复修改权限模式。
        attrs = {
            'uid': uid,
            'gid': gid,
            'data_pool': pool,
            'quota': size,
            'normalization': normalization,
            'casesensitive': casesensitive,
        }
        # 只有启用隔离才把命名空间加入待写属性。
        if namespace_isolated:
            # 优先采用非空显式名称，否则由卷命名空间前缀和组名生成。
            attrs['pool_namespace'] = pool_namespace or f'{vol_spec.fs_namespace}_{groupname}'
        # 目录已存在后才能写入配额、布局和字符映射。
        set_group_attrs(fs, path, attrs)
    # 捕获底层和卷层错误，尝试撤销已建目录。
    except (cephfs.Error, VolumeException) as e:
        try:
            # cleanup group path on best effort basis
            log.debug("cleaning up subvolume group path: {0}".format(path))
            # 只尝试删除组目录，保留可能被其他组使用的公共父目录。
            fs.rmdir(path)
        # 清理失败只记日志，调用方仍会收到最初的属性错误。
        except cephfs.Error as ce:
            log.debug("failed to clean up subvolume group {0} with path: {1} ({2})".format(groupname, path, ce))
        # 仅底层异常需要转换错误码，已有卷异常直接抛回。
        if isinstance(e, cephfs.Error):
            e = VolumeException(-e.args[0], e.args[1])
        raise e


# 仅删除空组，由文件系统在删除时判断是否仍有内容。
def remove_group(fs, vol_spec, groupname):
    """
    remove a subvolume group.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param groupname: subvolume group name
    :return: None
    """
    # 删除前沿用组名限制，避免把内部目录当成普通组。
    group = Group(fs, vol_spec, groupname)
    try:
        # 直接请求移除目录，不递归清除其下的子卷。
        fs.rmdir(group.path)
    except cephfs.Error as e:
        # 缺失时返回带组名的错误，供上层处理重复删除。
        if e.args[0] == errno.ENOENT:
            raise VolumeException(-errno.ENOENT, "subvolume group '{0}' does not exist".format(groupname))
        # 即使没有可见子卷，保留的快照也可能使组目录非空。
        elif e.args[0] == errno.ENOTEMPTY:
            raise VolumeException(-errno.ENOTEMPTY, f"subvolume group {groupname} contains subvolume(s) "
                                  "or retained snapshots of deleted subvolume(s)")
        # 其余错误按卷接口约定转成负值。
        raise VolumeException(-e.args[0], e.args[1])


# 打开组并缓存属主信息，默认组可在实际目录创建前使用。
@contextmanager
def open_group(fs, vol_spec, groupname, allow_nogroup_op=False):
    """
    open a subvolume group. This API is to be used as a context manager.

    :param fs: ceph filesystem handle
    :param vol_spec: volume specification
    :param groupname: subvolume group name
    :param allow_nogroup_op: check to allow operation on _nogroup
    :return: yields a group object (subclass of GroupTemplate)
    """
    # 将显式访问默认组的许可传给组名校验逻辑。
    group = Group(fs, vol_spec, groupname, allow_nogroup_op)
    try:
        # 查询目录以验证存在性并取得子卷可继承的属性。
        st = fs.stat(group.path)
        # 保存本次查询得到的用户和组编号。
        group.uid = int(st.st_uid)
        group.gid = int(st.st_gid)
    except cephfs.Error as e:
        # 仅路径不存在可以走默认组的延迟创建分支。
        if e.args[0] == errno.ENOENT:
            # 普通组缺失必须报错，避免子卷操作隐式创建拼错的组。
            if not group.is_default_group():
                raise VolumeException(-errno.ENOENT, "subvolume group '{0}' does not exist".format(groupname))
        else:
            # 权限等其他错误对默认组也不能忽略。
            raise VolumeException(-e.args[0], e.args[1])
    # 默认组缺失时仍交出对象，此时属主和属组尚未填充。
    yield group


# 克隆时按调用方传入的原始组名判断是否可复用已打开的源组。
@contextmanager
def open_group_unique(fs, vol_spec, groupname, c_group, c_groupname):
    # 两边都省略组名时也会命中复用分支。
    if groupname == c_groupname:
        yield c_group
    else:
        # 跨组克隆须在同一卷上单独检查并打开目标组。
        with open_group(fs, vol_spec, groupname) as group:
            yield group
