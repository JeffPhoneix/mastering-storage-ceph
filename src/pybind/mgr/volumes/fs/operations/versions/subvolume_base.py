import os
import stat

import errno
import logging
import hashlib
from typing import Dict, Union
from pathlib import Path

import cephfs

from ..charmap_util import charmap_get, charmap_set, charmap_rm
from ..pin_util import pin
from .subvolume_attrs import SubvolumeTypes
from .metadata_manager import MetadataManager
from ..trash import create_trashcan, open_trashcan
from ...fs_util import get_ancestor_xattr
from ...exception import MetadataMgrException, VolumeException
from .auth_metadata import AuthMetadataManager
from .subvolume_attrs import SubvolumeStates

from ceph.fs.earmarking import CephFSVolumeEarmarking, EarmarkException
from ceph.fs.enctag import CephFSVolumeEncryptionTag, EncryptionTagException

log = logging.getLogger(__name__)


# 汇集不同布局共用的目录定位、配置发现和属性操作。
class SubvolumeBase(object):
    # 没有独立配置目录的旧子卷在卷根下集中保存配置。
    LEGACY_CONF_DIR = "_legacy"

    # 限定子卷名只能贡献组目录下的单个路径分量。
    @staticmethod
    def validate_subvolume_name(subvolname):
        """
        Reject names that would resolve to the group directory or outside it:
        empty names, '.', '..', and names containing '/'. Bytes names are decoded
        as UTF-8; returns the name as str.
        """
        try:
            # 先统一为文本，后续校验和拼接使用同一名称。
            name = (subvolname.decode('utf-8')
                    if isinstance(subvolname, bytes) else subvolname)
        # 无法按 UTF-8 还原的名称作为参数错误返回。
        except UnicodeDecodeError:
            raise VolumeException(-errno.EINVAL,
                                  f"invalid subvolume name {subvolname!r}")
        # 空名和点分量会指向已有目录，斜杠则会改变目录层次。
        if not name or name in ('.', '..') or '/' in name:
            raise VolumeException(-errno.EINVAL,
                                  f"invalid subvolume name {name!r}")
        return name

    # 将管理器、已打开的文件系统和所属组组装为一次子卷访问的上下文。
    def __init__(self, mgr, fs, vol_spec, group, subvolname, legacy=False):
        # 构造路径前先验证名称，后续版本类复用这一结果。
        self.subvolname = self.validate_subvolume_name(subvolname)

        # 权限更新和客户端驱逐通过管理器访问集群。
        self.mgr = mgr
        # 目录、属性和配置操作沿用卷句柄。
        self.fs = fs
        # 授权记录独立于子卷版本配置。
        self.auth_mdata_mgr = AuthMetadataManager(fs)
        # 打开数据目录前尚无可复用的权限位。
        self.cmode = None
        # 数据目录属主由版本实现打开时填入。
        self.user_id = None
        # 数据目录属组与子卷所属的逻辑组分开保存。
        self.group_id = None
        # 卷规格提供根路径、快照目录名和命名空间前缀。
        self.vol_spec = vol_spec
        # 组对象同时提供父目录和缺省属主信息。
        self.group = group
        # 接受发现阶段传来的旧式布局标志。
        self.legacy_mode = legacy
        # 根据布局绑定配置路径，尚未解析文件内容。
        self.load_config()

    # 写入子卷标记前按路径分量检查目标范围。
    def _validate_path_within_group(self, path):
        """
        Ensure 'path' is a strict descendant of this subvolume's group
        directory. Used as a last line of defense before marking a
        directory as a subvolume (ceph.dir.subvolume xattr).
        """
        # 先规范化双方路径，此处没有解析符号链接。
        group_path = os.path.normpath(self.group.path)
        path = os.path.normpath(path)
        try:
            # 按公共目录判断，避免名称前缀相同的相邻组被误判为子目录。
            contained = os.path.commonpath([group_path, path]) == group_path
        except ValueError:
            # 路径形式不可比较时拒绝标记。
            contained = False
        # 组目录本身也不能作为子卷根。
        if not contained or path == group_path:
            raise VolumeException(
                -errno.EINVAL,
                f"invalid subvolume path resolution for '{self.subvolname}'")

    # 重复创建可取回已有目录的属主编号。
    @property
    def uid(self):
        return self.user_id

    # 缓存打开时读到的属主，赋值本身不改目录。
    @uid.setter
    def uid(self, val):
        self.user_id = val

    # 向属性更新路径提供已有属组编号。
    @property
    def gid(self):
        return self.group_id

    # 缓存文件系统返回的属组编号。
    @gid.setter
    def gid(self, val):
        self.group_id = val

    # 返回剔除文件类型后的目录权限位。
    @property
    def mode(self):
        return self.cmode

    # 只更新对象中的权限缓存。
    @mode.setter
    def mode(self, val):
        self.cmode = val

    # 组路径加子卷名构成基础目录，重建数据目录时仍可沿用。
    @property
    def base_path(self):
        return os.path.join(self.group.path, self.subvolname.encode('utf-8'))

    # 常规配置与 UUID 数据目录同处基础目录下。
    @property
    def config_path(self):
        return os.path.join(self.base_path, b".meta")

    # 外置配置目录独立于旧子卷的数据路径。
    @property
    def legacy_dir(self):
        return (os.path.join(self.vol_spec.base_dir.encode('utf-8'),
                SubvolumeBase.LEGACY_CONF_DIR.encode('utf-8')))

    # 用完整基础路径的摘要区分不同组的同名旧子卷。
    @property
    def legacy_config_path(self):
        try:
            # 摘要仅用于复现已有配置文件名。
            m = hashlib.md5(self.base_path)
        # 默认算法调用受限时尝试显式声明非安全用途。
        except ValueError:
            try:
                m = hashlib.md5(self.base_path, usedforsecurity=False) # type: ignore
            # 运行库不支持该参数时无法定位兼容文件名。
            except TypeError:
                raise VolumeException(-errno.EINVAL,
                                      "require python's hashlib library to support usedforsecurity flag in FIPS enabled systems")

        # 十六进制摘要后附固定扩展名。
        meta_config = "{0}.meta".format(m.hexdigest())
        return os.path.join(self.legacy_dir, meta_config.encode('utf-8'))

    # 按卷规格、组名和子卷名构造隔离用的池命名空间。
    @property
    def namespace(self):
        return f'{self.vol_spec.fs_namespace}_{self.group.groupname}_{self.subvolname}'

    # 对外暴露组对象提供的逻辑组名。
    @property
    def group_name(self):
        return self.group.group_name

    # 克隆来源记录使用已验证的子卷名。
    @property
    def subvol_name(self):
        return self.subvolname

    # 版本加载器据此判断是否允许升级到第二版。
    @property
    def legacy_mode(self):
        return self.legacy

    # 切换标志后须重新加载配置管理器才能改变读写路径。
    @legacy_mode.setter
    def legacy_mode(self, mode):
        self.legacy = mode

    # 数据目录由具体版本根据配置解析。
    @property
    def path(self):
        """ Path to subvolume data directory """
        raise NotImplementedError

    # 信息查询依赖具体版本声明可用能力。
    @property
    def features(self):
        """
        List of features supported by the subvolume,
        containing items from SubvolumeFeatures
        """
        raise NotImplementedError

    # 将全局状态文本转成操作准入所需的枚举。
    @property
    def state(self):
        """ Subvolume state, one of SubvolumeStates """
        return SubvolumeStates.from_value(self.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_STATE))

    # 从配置识别普通子卷或克隆目标。
    @property
    def subvol_type(self):
        return (SubvolumeTypes.from_value(self.metadata_mgr.get_global_option
                (MetadataManager.GLOBAL_META_KEY_TYPE)))

    # 后台清理依赖具体布局判断基础目录能否删除。
    @property
    def purgeable(self):
        """ Boolean declaring if subvolume can be purged """
        raise NotImplementedError

    # 由了解快照位置的实现核对配置中失效的快照节。
    def clean_stale_snapshot_metadata(self):
        """ Clean up stale snapshot metadata """
        raise NotImplementedError

    # 优先识别已存在的外置配置，再为当前布局选择管理器。
    def load_config(self):
        try:
            # 用基础路径导出的文件名探测旧式配置。
            self.fs.stat(self.legacy_config_path)
            # 找到外置配置时覆盖构造时的默认布局。
            self.legacy_mode = True
        # 探测出现文件系统异常时沿用已有标志。
        except cephfs.Error:
            pass

        log.debug("loading config "
                  "'{0}' [mode: {1}]".format(self.subvolname, "legacy"
                                             if self.legacy_mode else "new"))
        # 旧式布局把配置放在数据目录外，创建权限为 0o640。
        if self.legacy_mode:
            self.metadata_mgr = MetadataManager(self.fs,
                                                self.legacy_config_path,
                                                0o640)
        else:
            # 常规布局绑定基础目录中的 .meta 文件。
            self.metadata_mgr = MetadataManager(self.fs,
                                                self.config_path, 0o640)

    # 从指定目录采集克隆目标可继承的属性。
    def get_attrs(self, pathname):
        # get subvolume attributes
        attrs: Dict[str, Union[int, str, None]] = {}
        # 不跟随末级符号链接，一次取得属主、属组和模式。
        stx = self.fs.statx(pathname,
                            cephfs.CEPH_STATX_UID | cephfs.CEPH_STATX_GID
                            | cephfs.CEPH_STATX_MODE,
                            cephfs.AT_SYMLINK_NOFOLLOW)

        # 以整数传给后续属主设置接口。
        attrs["uid"] = int(stx["uid"])
        attrs["gid"] = int(stx["gid"])
        # 去除文件类型位，只把权限部分用于创建目标目录。
        attrs["mode"] = int(int(stx["mode"]) & ~stat.S_IFMT(stx["mode"]))

        try:
            # 读取快照目录的数据池布局供目标继承。
            attrs["data_pool"] = self.fs.getxattr(pathname,
                                                  'ceph.dir.layout.pool'
                                                  ).decode('utf-8')
        # 没有显式布局时允许目标另行选择池。
        except cephfs.NoData:
            attrs["data_pool"] = None

        try:
            # 池命名空间与池名分开复制。
            attrs["pool_namespace"] = self.fs.getxattr(pathname,
                                                       'ceph.dir.layout'
                                                       '.pool_namespace'
                                                       ).decode('utf-8')
        # 缺失时不请求写入命名空间。
        except cephfs.NoData:
            attrs["pool_namespace"] = None

        try:
            # 字节配额由文本扩展属性还原为整数。
            attrs["quota"] = int(self.fs.getxattr(pathname,
                                                  'ceph.quota.max_bytes'
                                                  ).decode('utf-8'))
        # 未设置时用空值表示无需显式写入。
        except cephfs.NoData:
            attrs["quota"] = None

        try:
            # 将用途标记读取器绑定到来源路径。
            fs_earmark = CephFSVolumeEarmarking(self.fs, pathname)
            # 取得目录关联的服务用途。
            attrs["earmark"] = fs_earmark.get_earmark()
        # 未设置用途时用空串表示。
        except cephfs.NoData:
            attrs["earmark"] = ''
        # 用途接口自身报错也退回空串。
        except EarmarkException:
            attrs["earmark"] = ''

        try:
            # 读取文件名规范化形式以复现源目录命名规则。
            attrs["normalization"] = self.fs.getxattr(pathname,
                                                      'ceph.dir.normalization'
                                                      ).decode('utf-8')
        # 缺失时让目标使用默认规范化设置。
        except cephfs.NoData:
            attrs["normalization"] = None

        try:
            # 读取大小写敏感标记并将字符串一解释为真。
            casesensitive = self.fs.getxattr(pathname, 'ceph.dir.casesensitive').decode('utf-8')
            attrs["casesensitive"] = casesensitive == "1"
        # 无此属性时按区分大小写处理。
        except cephfs.NoData:
            attrs["casesensitive"] = True

        try:
            # 从同一路径读取加密标签标识。
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, pathname)
            attrs["enctag"] = fs_enctag.get_tag()
        # 标签不存在时保留空字符串。
        except cephfs.NoData:
            attrs["enctag"] = ''
        # 标签接口报错也不阻断其余属性采集。
        except EncryptionTagException:
            attrs["enctag"] = ''

        try:
            # 保留文件系统加密认证属性的原始字节。
            attrs["fscrypt_auth"] = self.fs.getxattr(pathname,
                                                       'ceph.fscrypt.auth')
        # 目标会跳过缺失的认证属性。
        except cephfs.NoData:
            attrs["fscrypt_auth"] = None

        try:
            # 文件加密属性同样按二进制传递。
            attrs["fscrypt_file"] = self.fs.getxattr(pathname,
                                                       'ceph.fscrypt.file')
        # 缺少文件加密属性时不合成默认内容。
        except cephfs.NoData:
            attrs["fscrypt_file"] = None

        return attrs

    # 依次修改目录属性，后续失败不会在这里撤销此前写入。
    def set_attrs(self, path, attrs):
        # set subvolume attributes
        # set size
        quota = attrs.get("quota")
        # 空值跳过配额设置，显式零仍会写入以取消限制。
        if quota is not None:
            try:
                # 将字节数编码为十进制文本写入目录配额。
                self.fs.setxattr(path, 'ceph.quota.max_bytes',
                                 str(quota).encode('utf-8'), 0)
            # 将无效配额区分为大小参数错误。
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid size specified: '{0}'".format(quota))
            # 其余写入错误沿用文件系统错误号。
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set pool layout
        data_pool = attrs.get("data_pool")
        # 只有指定数据池才覆盖现有池布局。
        if data_pool is not None:
            try:
                # 把目标池名写入目录布局属性。
                self.fs.setxattr(path, 'ceph.dir.layout.pool',
                                 data_pool.encode('utf-8'), 0)
            # 池名不可用时提示调用者提供有效数据池。
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid pool layout '{0}'"
                                      "--need a valid data pool"
                                      .format(data_pool))
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # isolate namespace
        # 先确定需补写的布局键和值，避免覆盖已有设置。
        xattr_key = xattr_val = None
        pool_namespace = attrs.get("pool_namespace")
        # 显式命名空间优先于下方的祖先布局回退。
        if pool_namespace is not None:
            # enforce security isolation, use separate namespace
            # for this subvolume
            xattr_key = 'ceph.dir.layout.pool_namespace'
            xattr_val = pool_namespace
        # 两项布局都未指定时尝试固定当前继承的池。
        elif not data_pool:
            # If subvolume's namespace layout is not set,
            # then the subvolume's pool
            # layout remains unset and will undesirably change with ancestor's
            # pool layout changes.
            xattr_key = 'ceph.dir.layout.pool'
            xattr_val = None
            try:
                # 探测本目录已有的池属性，成功时无需另写。
                self.fs.getxattr(path, 'ceph.dir.layout.pool').decode('utf-8')
            except cephfs.NoData:
                # 从父目录向上查找最近的数据池设置。
                xattr_val = get_ancestor_xattr(self.fs, os.path.split(path)[0],
                                               "ceph.dir.layout.pool")
        # 键和值都非空才写入，空字符串不会清除原命名空间。
        if xattr_key and xattr_val:
            try:
                # 将选定的命名空间或祖先池名落实到当前目录。
                self.fs.setxattr(path, xattr_key, xattr_val.encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set uid/gid
        uid = attrs.get("uid")
        # 未提供属主时使用逻辑组目录的属主。
        if uid is None:
            uid = self.group.uid
        else:
            try:
                # 显式编号允许零，拒绝负数。
                if uid < 0:
                    raise ValueError
            except ValueError:
                raise VolumeException(-errno.EINVAL, "invalid UID")

        gid = attrs.get("gid")
        # 属组缺省值独立从组对象取得。
        if gid is None:
            gid = self.group.gid
        else:
            try:
                # 对显式属组同样拒绝负编号。
                if gid < 0:
                    raise ValueError
            except ValueError:
                raise VolumeException(-errno.EINVAL, "invalid GID")

        # 两个编号都确定后才一次修改目录所有权。
        if uid is not None and gid is not None:
            self.fs.chown(path, uid, gid)

        # set mode
        mode = attrs.get("mode", None)
        # 省略模式时沿用已有权限。
        if mode is not None:
            # 直接修改路径本身的权限位。
            self.fs.lchmod(path, mode)

        # set earmark
        earmark = attrs.get("earmark")
        # 空字符串也会交给用途接口，只有空值跳过。
        if earmark is not None:
            fs_earmark = CephFSVolumeEarmarking(self.fs, path)
            # 由用途管理器校验并写入服务标记。
            fs_earmark.set_earmark(earmark)

        normalization = attrs.get("normalization")
        # 仅在指定规范化规则时改变目录的名称处理方式。
        if normalization is not None:
            try:
                # 将规则名称编码后写入目录属性。
                self.fs.setxattr(path, "ceph.dir.normalization", normalization.encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        casesensitive = attrs.get("casesensitive")
        # 只有显式布尔假才发起关闭大小写敏感的请求。
        if casesensitive is False:
            try:
                # 用字符串零表示不区分大小写。
                self.fs.setxattr(path, "ceph.dir.casesensitive", "0".encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set encryption tag string identifier
        enctag = attrs.get("enctag", None)
        # 标签缺省时保持目录现状。
        if enctag is not None:
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, path)
            try:
                # 由标签接口检查并设置加密标识。
                fs_enctag.set_tag(enctag)
            # 将标签接口异常映射为携带长度信息的参数错误。
            except EncryptionTagException:
                raise VolumeException(-errno.EINVAL,
                                      "invalid enctag specified: length '{0} > {1}'".format(len(enctag), fs_enctag.ENCTAG_MAX))


        fscrypt_auth = attrs.get("fscrypt_auth")
        # 有源认证数据时才复制二进制属性。
        if fscrypt_auth is not None:
            try:
                # 原样写回字节，避免文本转码改变内容。
                self.fs.setxattr(path, 'ceph.fscrypt.auth',
                                 fscrypt_auth, 0)
            # 无效认证属性单独指出字段。
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid fscrypt_auth specified: '{0}'".format(fscrypt_auth))

        fscrypt_file = attrs.get("fscrypt_file")
        # 文件加密属性可以独立于认证属性存在。
        if fscrypt_file is not None:
            try:
                # 使用来源返回的原始缓冲区。
                self.fs.setxattr(path, 'ceph.fscrypt.file',
                                 fscrypt_file, 0)
            # 将无效文件加密属性映射为参数错误。
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid fscrypt_file specified: '{0}'".format(fscrypt_file))

    # 将带单位的容量换算为字节，未匹配时留给调用者解析。
    def convert_to_bytes(self, subvol_size):
        import re
        # 各级容量后缀均按一千零二十四进位。
        unit_map = {"B": 1,
                    "K": pow(1024, 1),
                    "M": pow(1024, 2),
                    "G": pow(1024, 3),
                    "T": pow(1024, 4),
                    "P": pow(1024, 5),
                    "E": pow(1024, 6)}
        # 数值后必须带单位，较大单位可带小写 i 或大写 B。
        pattern = r'^(\d+\.\d+|\d+)([KMGTPE]i?B?|B)$'
        match = re.match(pattern, subvol_size)
        # 匹配成功后分开处理数值与单位。
        if match:
            value = match.group(1)
            unit = match.group(2)
            # 字节单位不接受带小数点的输入。
            if unit[0] == "B" and "." in value:
                raise VolumeException(-errno.EINVAL,
                                      f"Invalid byte value: {value}")
            # 只用首字母选倍率，因此 G 与 GiB 使用同一倍率。
            multiplier = unit_map.get(unit[0])
            # 未找到倍率时报告单位错误。
            if multiplier is None:
                raise VolumeException(-errno.EINVAL,
                                      f"Invalid subvolume unit: {unit}")
            else:
                # 先按浮点数换算，调整配额时再取整数。
                return float(value) * multiplier
        else:
            # 裸数字和无限制关键字均交回上层。
            return None

    # 修改目录字节上限并返回新上限和修改前的用量。
    def _resize(self, path, newsize, noshrink):
        # 先尝试解析带单位的输入。
        num = self.convert_to_bytes(newsize)
        # 成功换算后用字节值替代原参数。
        if num is not None:
            newsize = num

        try:
            # 裸整数可直接解析，换算结果在此截去小数部分。
            newsize = int(newsize)
            # 数字输入必须为正，不能用数字零解除配额。
            if newsize <= 0:
                raise VolumeException(-errno.EINVAL,
                                      "Invalid subvolume size")
        except ValueError:
            # 数值解析失败后再按不区分大小写的关键字处理。
            newsize = newsize.lower()
            # 只接受两种无限制拼法。
            if not (newsize == "inf" or newsize == "infinite"):
                raise (VolumeException(-errno.EINVAL,
                                       "invalid size option '{0}'"
                                       .format(newsize)))
            # 文件系统以零表示无限制，此时无需检查缩容。
            newsize = 0
            noshrink = False

        try:
            # 读取已有上限，避免为相同配额重复写属性。
            maxbytes = int(self.fs.getxattr(path,
                                            'ceph.quota.max_bytes'
                                            ).decode('utf-8'))
        # 未设配额等同于当前无限制。
        except cephfs.NoData:
            maxbytes = 0
        # 其他读取错误不能按无限制处理。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        # 用目标目录当前统计的字节数判断新配额是否低于用量。
        subvolstat = self.fs.stat(path)
        # 零代表无限制，不参与容量不足判断。
        if 0 < newsize < subvolstat.st_size:
            # 禁止缩容只阻止低于已用量的请求，仍可降低过大的旧上限。
            if noshrink:
                raise VolumeException(-errno.EINVAL,
                                      "Can't resize the subvolume. "
                                      "The new size '{0}' would be "
                                      "lesser than the current "
                                      "used size '{1}'"
                                      .format(newsize,
                                              subvolstat.st_size))

        # 仅在上限发生变化时发起写入。
        if not newsize == maxbytes:
            try:
                # 将整数上限转回扩展属性所需的文本字节。
                self.fs.setxattr(path, 'ceph.quota.max_bytes',
                                 str(newsize).encode('utf-8'), 0)
            # 设置失败时保留底层错误号并补充调整配额的上下文。
            except cephfs.Error as e:
                raise (VolumeException(-e.args[0],
                                       "Cannot set new size"
                                       "for the subvolume. '{0}'"
                                       .format(e.args[1])))
        # 返回先前读取的用量，没有再次统计目录。
        return newsize, subvolstat.st_size

    # 将元数据分布策略设在稳定的基础目录上。
    def pin(self, pin_type, pin_setting):
        return pin(self.fs, self.base_path, pin_type, pin_setting)

    # 名称映射设置作用于当前数据目录。
    def charmap_set(self, setting, value):
        return charmap_set(self.fs, self.path, setting, value)

    # 移除当前数据目录的名称映射设置。
    def charmap_rm(self):
        return charmap_rm(self.fs, self.path)

    # 从当前数据目录查询指定名称映射项。
    def charmap_get(self, setting):
        return charmap_get(self.fs, self.path, setting)

    # 创建时将枚举值转换成配置文本并立即发布。
    def init_config(self, version, subvolume_type,
                    subvolume_path, subvolume_state):
        # 初始化版本、类型、路径与状态四个全局字段。
        self.metadata_mgr.init(version, subvolume_type.value,
                               subvolume_path, subvolume_state.value)
        # 普通创建无需追加克隆来源，可直接写回。
        self.metadata_mgr.flush()

    # 区分基础目录缺失、常规配置不可用和外置配置缺失。
    def discover(self):
        log.debug("discovering subvolume "
                  "'{0}' [mode: {1}]".format(self.subvolname, "legacy"
                                             if self.legacy_mode else "new"))
        try:
            # 先验证子卷目录存在，避免给不存在的目录补建配置。
            self.fs.stat(self.base_path)
            # 读取当前布局选定的文件。
            self.metadata_mgr.refresh()
            log.debug("loaded subvolume '{0}'".format(self.subvolname))
            # 即使处于快照保留态也要求路径键存在。
            subvolpath = self.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_PATH)
            # subvolume with retained snapshots has empty path, don't mistake it for
            # fabricated metadata.
            # 常规活动子卷的数据目录必须直接位于基础目录下。
            if (not self.legacy_mode and self.state != SubvolumeStates.STATE_RETAINED and
                self.base_path.decode('utf-8') != str(Path(subvolpath).parent)):
                # 父路径不符时按缺失处理，触发下方旧式探测。
                raise MetadataMgrException(-errno.ENOENT, 'fabricated .meta')
        except MetadataMgrException as me:
            # 常规配置缺失或无效时仅切换一次布局。
            if me.errno in (-errno.ENOENT, -errno.EINVAL) and not self.legacy_mode:
                log.warn("subvolume '{0}', {1}, "
                          "assuming legacy_mode".format(self.subvolname, me.error_str))
                # 先改变布局标志，确保递归调用不会反复回退。
                self.legacy_mode = True
                # 重建管理器，使后续读取指向外置文件。
                self.load_config()
                # 重新走目录和配置检查，外置文件缺失交给加载器补建。
                self.discover()
            else:
                # 已在旧式布局或遇到其他错误时向上传播。
                raise
        except cephfs.Error as e:
            # 基础目录缺失直接返回卷级错误，创建入口据此走新建路径。
            if e.args[0] == errno.ENOENT:
                raise (VolumeException(-errno.ENOENT,
                                       "subvolume '{0}' "
                                       "does not exist"
                                       .format(self.subvolname)))
            # 其余目录访问错误保持具体错误号。
            raise VolumeException(-e.args[0],
                                  "error accessing subvolume '{0}'"
                                  .format(self.subvolname))

    # 将整个目录移入卷级回收站，实际递归删除由后台执行。
    def _trash_dir(self, path):
        # 首次使用时准备卷级回收站目录。
        create_trashcan(self.fs, self.vol_spec)
        with open_trashcan(self.fs, self.vol_spec) as trashcan:
            # 通过改名让原路径退出可见目录树。
            trashcan.dump(path)
            log.info("subvolume path '{0}' moved to trashcan".format(path))

    # 将子卷内部回收站的待删目录登记到卷级回收站。
    def _link_dir(self, path, bname):
        # 确保链接的父目录存在。
        create_trashcan(self.fs, self.vol_spec)
        with open_trashcan(self.fs, self.vol_spec) as trashcan:
            # 用原目录的 UUID 命名链接，指向内部回收站中的待删路径。
            trashcan.link(path, bname)
            log.info("subvolume path '{0}' "
                     "linked in trashcan bname {1}".format(path, bname))

    # 整体移除时同时处理不在基础目录内的旧式配置。
    def trash_base_dir(self):
        # 仅旧式布局需要单独解除外置文件的目录项。
        if self.legacy_mode:
            self.fs.unlink(self.legacy_config_path)
        # 常规配置随基础目录一起移走。
        self._trash_dir(self.base_path)

    # 按传入权限递归创建子卷的基础路径。
    def create_base_dir(self, mode):
        try:
            self.fs.mkdirs(self.base_path, mode)
        # 建目录失败转换成卷接口使用的负错误号。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 重组克隆来源，兼容未保存来源的旧配置。
    def _get_clone_source(self):
        try:
            # 卷、子卷和快照三项共同定位来源。
            clone_source = {
                'volume'   : self.metadata_mgr.get_option("source", "volume"),
                'subvolume': self.metadata_mgr.get_option("source", "subvolume"),
                'snapshot' : self.metadata_mgr.get_option("source", "snapshot"),
            }

            try:
                # 默认组可省略，单独尝试读取组名。
                clone_source["group"] = self.metadata_mgr.get_option("source", "group")
            except MetadataMgrException as me:
                # 组名缺失保留其他来源字段。
                if me.errno == -errno.ENOENT:
                    pass
                else:
                    # 非缺失错误交由外层统一转换。
                    raise
        except MetadataMgrException as e:
                # 必填来源字段缺失时返回空字典，不暴露残缺来源。
                if e.errno == -errno.ENOENT:
                    clone_source = {}
                else:
                    # 其他元数据错误使来源查询失败。
                    raise VolumeException(-errno.EINVAL,
                                          "error fetching subvolume metadata")
        return clone_source

    # 向克隆工作线程提供按固定顺序解包的来源信息。
    def get_clone_source(self):
        # 调用方需要已有完整来源，空字典无法提供必填键。
        src = self._get_clone_source()
        # 缺少组名时用空值选择默认组。
        return (src['volume'], src.get('group', None), src['subvolume'],
                src['snapshot'])

    # 合并配置、实时目录统计和可选属性生成活动子卷信息。
    def info(self):
        # 使用已登记的数据目录，第二版保留态在子类提前返回。
        subvolpath = (self.metadata_mgr.get_global_option(
                      MetadataManager.GLOBAL_META_KEY_PATH))
        # 类型由配置提供，不能从目录名推断。
        etype = self.subvol_type
        # 一次读取时间、用量和权限，避免跟随末级符号链接。
        st = self.fs.statx(subvolpath, cephfs.CEPH_STATX_BTIME
                           | cephfs.CEPH_STATX_SIZE
                           | cephfs.CEPH_STATX_UID | cephfs.CEPH_STATX_GID
                           | cephfs.CEPH_STATX_MODE | cephfs.CEPH_STATX_ATIME
                           | cephfs.CEPH_STATX_MTIME
                           | cephfs.CEPH_STATX_CTIME,
                           cephfs.AT_SYMLINK_NOFOLLOW)
        # 目录统计大小作为已用字节数。
        usedbytes = st["size"]
        try:
            # 读取配额作为使用率分母。
            nsize = int(self.fs.getxattr(subvolpath,
                                         'ceph.quota.max_bytes'
                                         ).decode('utf-8'))
        # 配额缺失按无限制展示。
        except cephfs.NoData:
            nsize = 0

        try:
            # 同时查询数据池和池内命名空间。
            data_pool = self.fs.getxattr(subvolpath,
                                         'ceph.dir.layout.pool'
                                         ).decode('utf-8')
            pool_namespace = self.fs.getxattr(subvolpath,
                                              'ceph.dir.layout.pool_namespace'
                                              ).decode('utf-8')
        # 布局查询失败时不返回不完整的池信息。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        try:
            # 读取当前服务用途标记。
            fs_earmark = CephFSVolumeEarmarking(self.fs, subvolpath)
            earmark = fs_earmark.get_earmark()
        # 未设置用途或读取器报用途异常时展示空字符串。
        except cephfs.NoData:
            earmark = ''
        except EarmarkException:
            earmark = ''

        try:
            # 从目录取得文件名规范化规则。
            normalization = self.fs.getxattr(subvolpath,
                                             'ceph.dir.normalization'
                                             ).decode('utf-8')
        # 未配置时对外显示无规范化。
        except cephfs.NoData:
            normalization = "none"

        try:
            # 将大小写属性转换为布尔结果。
            casesensitive = self.fs.getxattr(subvolpath,
                                                'ceph.dir.casesensitive'
                                                ).decode('utf-8')
            casesensitive = casesensitive == "1"
        # 缺项沿用区分大小写的默认语义。
        except cephfs.NoData:
            casesensitive = True

        try:
            # 读取加密标签供信息接口展示。
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, subvolpath)
            enctag = fs_enctag.get_tag()
        # 标签缺失或标签接口异常时使用空串。
        except cephfs.NoData:
            enctag = ''
        except EncryptionTagException:
            enctag = ''

        # 将文件系统统计与版本实现声明的能力组合为返回字典。
        subvol_info = {
                'path': subvolpath,
                'type': etype.value,
                'uid': int(st["uid"]),
                'gid': int(st["gid"]),
                'atime': str(st["atime"]),
                'mtime': str(st["mtime"]),
                'ctime': str(st["ctime"]),
                'mode': int(st["mode"]),
                'data_pool': data_pool,
                'created_at': str(st["btime"]),
                # 零上限显示为无限制，实际用量仍以字节返回。
                'bytes_quota': "infinite" if nsize == 0 else nsize,
                'bytes_used': int(usedbytes),
                # 无限配额没有使用率，有限配额按百分比保留两位小数。
                'bytes_pcent': "undefined"
                if nsize == 0
                else '{0:.2f}'.format((float(usedbytes) / nsize) * 100.0),
                'pool_namespace': pool_namespace,
                # 特性取自具体版本，状态取自当前配置。
                'features': self.features,
                'state': self.state.value,
                'earmark': earmark,
                'normalization': normalization,
                'casesensitive': casesensitive,
                'enctag': enctag,
        }

        # 尝试补充克隆来源，普通子卷通常没有此节。
        subvol_src_info = self._get_clone_source()
        # 只对完整来源补齐展示字段。
        if subvol_src_info:
            # 省略的默认组在查询结果中展开为内部组名。
            if subvol_src_info.get('group', None) == None:
                # group name won't be saved in .meta file in case it's
                # default group
                subvol_src_info['group'] = '_nogroup'
            subvol_info['source'] = subvol_src_info
        else:
            # it could be that the clone was created in previous release of Ceph
            # where its source info used to be deleted after cloning finishes.
            # print "N/A" for such cases.
            # 旧克隆缺少来源时明确标记不可用，普通子卷省略该字段。
            if self.subvol_type == SubvolumeTypes.TYPE_CLONE:
                subvol_info['source'] = 'N/A'
            else:
                # only clones can have a source subvol, therefore don't even
                # print "N/A" for source info if subvolume is not a clone.
                pass

        return subvol_info

    # 在子卷用户节中新增或覆盖一个键并发布。
    def set_user_metadata(self, keyname, value):
        try:
            # 首次写入按需创建用户节。
            self.metadata_mgr.add_section(MetadataManager.USER_METADATA_SECTION)
            # 只更新目标键，保留同节其他用户数据。
            self.metadata_mgr.update_section(MetadataManager.USER_METADATA_SECTION, keyname, str(value))
            # 文件替换成功后后续打开才可读到修改。
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            log.error(f"Failed to set user metadata key={keyname} value={value} on subvolume={self.subvol_name} "
                      f"group={self.group_name} reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            # 此处对元数据异常的首个参数再次取负。
            raise VolumeException(-me.args[0], me.args[1])

    # 从用户节读取指定键的文本值。
    def get_user_metadata(self, keyname):
        try:
            # 查询限定在子卷级，避免与快照同名键混淆。
            value = self.metadata_mgr.get_option(MetadataManager.USER_METADATA_SECTION, keyname)
        except MetadataMgrException as me:
            # 用户节和键缺失统一报告键不存在。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            raise VolumeException(-me.args[0], me.args[1])
        return value

    # 返回全部子卷用户键值，未建节时为空字典。
    def list_user_metadata(self):
        return self.metadata_mgr.list_all_options_from_section(MetadataManager.USER_METADATA_SECTION)

    # 删除单个用户键并区分缺键与缺节。
    def remove_user_metadata(self, keyname):
        try:
            # 解析器返回是否实际移除了该键。
            ret = self.metadata_mgr.remove_option(MetadataManager.USER_METADATA_SECTION, keyname)
            # 节存在但没有目标键时无需改写文件。
            if not ret:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            # 发布删除结果，同时清除已空的节。
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            # 缺少整个用户节时单独报告元数据不存在。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "subvolume metadata does not exist")
            log.error(f"Failed to remove user metadata key={keyname} on subvolume={self.subvol_name} "
                      f"group={self.group_name} reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    # 为每个快照构造独立配置节，前缀也供过期清理识别。
    def get_snap_section_name(self, snapname):
        section = "SNAP_METADATA" + "_" + snapname;
        return section;

    # 将快照用户键值写入子卷配置文件。
    def set_snapshot_metadata(self, snapname, keyname, value):
        try:
            # 按快照名隔离同名用户键。
            section = self.get_snap_section_name(snapname)
            # 首次设置时建立该快照专属节。
            self.metadata_mgr.add_section(section)
            # 更新文本值并保留其他快照的节。
            self.metadata_mgr.update_section(section, keyname, str(value))
            # 将本次修改随整份子卷配置一起发布。
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            log.error(f"Failed to set snapshot metadata key={keyname} value={value} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            # 写入异常转换为卷接口异常。
            raise VolumeException(-me.args[0], me.args[1])

    # 按快照名和键名定位单条元数据。
    def get_snapshot_metadata(self, snapname, keyname):
        try:
            # 从子卷配置的快照节读取，未访问快照内的数据文件。
            value = self.metadata_mgr.get_option(self.get_snap_section_name(snapname), keyname)
        except MetadataMgrException as me:
            # 缺节与缺键都按目标键不存在返回。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            log.error(f"Failed to get snapshot metadata key={keyname} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])
        return value

    # 只枚举所选快照的键值，缺节返回空字典。
    def list_snapshot_metadata(self, snapname):
        return self.metadata_mgr.list_all_options_from_section(self.get_snap_section_name(snapname))

    # 删除指定快照的单个元数据键。
    def remove_snapshot_metadata(self, snapname, keyname):
        try:
            # 在对应快照节中尝试删除并检查返回值。
            ret = self.metadata_mgr.remove_option(self.get_snap_section_name(snapname), keyname)
            # 节内无此键时保留现有文件。
            if not ret:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            # 写回时会一并剔除空快照节。
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            # 未建立快照节与已有节缺键分别报错。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "snapshot metadata not does not exist")
            log.error(f"Failed to remove snapshot metadata key={keyname} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    # 设置快照目录的可见性，并兼顾带配额的数据目录。
    def snapshot_visibility_set(self, value):
        # 接口只接受小写的真假文本。
        if value not in ("true", "false"):
            raise VolumeException(-errno.EINVAL, "snapshot visibility value invalid")

        # 用数据目录的父路径定位第二版子卷根。
        subvol_root_path = os.path.dirname(self.path)
        # 保留当前 UUID 路径供独立快照域使用。
        subvol_v2_path = self.path
        # 两级目录使用同一个虚拟扩展属性。
        snaps_visibility_vxattr = "ceph.dir.subvolume.snaps.visible"
        # 缺少配额属性时按零处理。
        subvolume_size = 0
        try:
            # 先更新父目录，后续子目录失败不会回滚此写入。
            self.fs.setxattr(subvol_root_path, snaps_visibility_vxattr,
                             str(value).encode('utf-8'), 0)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        # in case of a sized subvolume, a new srnode will be assigned to the
        # volumes/<group-name>/<subvolume-name>/<uuid>/ path when applying
        # ceph.quota.max_bytes which would assign it with the default value
        # of is_snapdir_visible flag and right now the child snaprealm
        # changes are not being compiled and sent to the client by MDS, so until
        # that gets addressed, as a quick fix apply the vxattr on subvol root
        # and the uuid path. Once the child snaprealm fix is in place, apply
        # the vxattr only to subvolume root.
        try:
            # 查询数据目录上的字节配额以判断是否需要第二次写入。
            subvolume_size = self.fs.getxattr(
                subvol_v2_path, "ceph.quota.max_bytes").decode('utf-8')
        # 未设上限时沿用初始零值。
        except cephfs.NoData:
            # should be non-sized subvol v2 path
            pass
        # 只有正配额才额外更新数据目录的快照域。
        if int(subvolume_size) > 0:
            try:
                # 把相同可见性写入 UUID 目录。
                self.fs.setxattr(subvol_v2_path, snaps_visibility_vxattr,
                                 str(value).encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

            try:
                 # 回读数据目录上的属性值。
                 subvol_v2_path_snapshot_visibility = self.fs.getxattr(subvol_v2_path,
                                        snaps_visibility_vxattr).decode('utf-8')
                 # 此比较只检查字符串是否为空，非空的真假文本都会转成真。
                 if bool(subvol_v2_path_snapshot_visibility) != bool(value):
                     raise VolumeException(-errno.EINVAL, "could not set "
                                           f"{snaps_visibility_vxattr} to {value} "
                                           f"on subvolume v2 path {subvol_v2_path}")
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        try:
            # 最终返回父目录回读的文本，供调用者确认根目录设置。
            return self.fs.getxattr(subvol_root_path,
                                    snaps_visibility_vxattr).decode('utf-8')
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 从数据目录的父目录查询快照可见性。
    def snapshot_visibility_get(self):
        subvol_parent_path = os.path.dirname(self.path)
        try:
            # 返回解码后的属性文本，读取失败保留文件系统错误号。
            return self.fs.getxattr(subvol_parent_path,
                                    "ceph.dir.subvolume.snaps.visible").decode('utf-8')
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])
