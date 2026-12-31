import errno
import logging
import importlib

import cephfs

from .subvolume_base import SubvolumeBase
from .subvolume_attrs import SubvolumeTypes
from .subvolume_v1 import SubvolumeV1
from .subvolume_v2 import SubvolumeV2
from .metadata_manager import MetadataManager
from .op_sm import SubvolumeOpSm
from ..template import SubvolumeOpType
from ...exception import MetadataMgrException, OpSmException, VolumeException

log = logging.getLogger(__name__)

# 加载器把子卷配置中的版本号映射到实现类，供创建和打开路径共用。
class SubvolumeLoader(object):
    # 尚未注册任何实现时用负值标识不可创建。
    INVALID_VERSION = -1

    # 当前按版本递增排列，顺序决定新建子卷使用哪个实现。
    SUPPORTED_MODULES = ['subvolume_v1.SubvolumeV1', 'subvolume_v2.SubvolumeV2']

    # 每个加载器独立维护默认版本和查找表。
    def __init__(self):
        # 首次注册前保留空表标记。
        self.max_version = SubvolumeLoader.INVALID_VERSION
        # 以整数版本为键保存类，实例留到拿到卷和组时再建。
        self.versions = {}

    # 从包内的模块名和类名解析一个实现。
    def _load_module(self, mod_cls):
        mod_name, cls_name = mod_cls.split('.')
        # 相对导入限定在子卷操作包的 versions 目录。
        mod = importlib.import_module('.versions.{0}'.format(mod_name), package='volumes.fs.operations')
        # 返回类本身，注册时可直接调用静态版本接口。
        return getattr(mod, cls_name)

    # 导入包时依次注册可识别的磁盘格式。
    def _load_supported_versions(self):
        # 每轮只加载清单中的一个实现。
        for mod_cls in SubvolumeLoader.SUPPORTED_MODULES:
            cls = self._load_module(mod_cls)
            log.info("loaded v{0} subvolume".format(cls.version()))
            # 初值为负一且后续均为整数，左侧始终成立，最后注册的版本成为默认值。
            if self.max_version is not None or cls.version() > self.max_version:
                self.max_version = cls.version()
                # 保留先前版本的入口，旧配置仍可按原格式打开。
                self.versions[cls.version()] = cls
        # 清单为空时提前报错，避免创建时才发现没有实现。
        if self.max_version == SubvolumeLoader.INVALID_VERSION:
            raise VolumeException(-errno.EINVAL, "no subvolume version available")
        log.info("max subvolume version is v{0}".format(self.max_version))

    # 严格按配置版本选择类，未知格式不能交给默认实现解释。
    def _get_subvolume_version(self, version):
        try:
            return self.versions[version]
        # 查表失败转为卷接口的参数错误。
        except KeyError:
            raise VolumeException(-errno.EINVAL, "subvolume class v{0} does not exist".format(version))

    # 普通创建和克隆创建都从当前默认版本实例化目标。
    def get_subvolume_object_max(self, mgr, fs, vol_spec, group, subvolname):
        return self._get_subvolume_version(self.max_version)(mgr, fs, vol_spec, group, subvolname)

    # 从当前子卷的全局配置判断是否允许尝试升级。
    def allow_subvolume_upgrade(self, subvolume):
        asu = True
        try:
            # 开关只影响本次读取的子卷。
            opt = subvolume.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_ALLOW_SUBVOLUME_UPGRADE)
            # 仅字符串零关闭升级，其他值沿用允许策略。
            asu = False if opt == "0" else True
        # 读取开关抛出元数据异常时保留默认值。
        except MetadataMgrException:
            # this key is injected for QA testing and will not be available in
            # production
            pass

        return asu

    # 只有旧快照路径不再被使用时才切换到第二版布局。
    def upgrade_to_v2_subvolume(self, subvolume):
        # legacy mode subvolumes cannot be upgraded to v2
        # 旧式子卷直接使用组下的目录，没有单独的 UUID 数据目录。
        if subvolume.legacy_mode:
            return

        # 配置按文本保存版本，先转整数再比较。
        version = int(subvolume.metadata_mgr.get_global_option('version'))
        # 已达目标版本或更高时不改写配置。
        if version >= SubvolumeV2.version():
            return

        # 显式禁用时连快照探测也跳过。
        if not self.allow_subvolume_upgrade(subvolume):
            return

        # 用原版本解释数据路径，才能枚举原位置的快照。
        v1_subvolume = self._get_subvolume_version(version)(subvolume.mgr, subvolume.fs, subvolume.vol_spec, subvolume.group, subvolume.subvolname)
        try:
            # 按列快照操作检查当前状态，并刷新旧版实例的配置。
            v1_subvolume.open(SubvolumeOpType.SNAP_LIST)
        except VolumeException as ve:
            # if volume is not ready for snapshot listing, do not upgrade at present
            # 暂时不可列举时保留原版，待后续打开再判断。
            if ve.errno == -errno.EAGAIN:
                return
            # 其他打开错误不能当作快照为空。
            raise

        # v1 subvolumes with snapshots cannot be upgraded to v2
        # 第一版快照位于数据目录下，直接换根会使这些快照不可见。
        if v1_subvolume.list_snapshots():
            return

        # 没有旧快照时只改版本字段，沿用原数据路径。
        subvolume.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_VERSION, SubvolumeV2.version())
        # 发布配置后再由调用方按新版本构造对象。
        subvolume.metadata_mgr.flush()

    # 给已有数据目录补建外置的第一版配置。
    def upgrade_legacy_subvolume(self, fs, subvolume):
        # 只有发现阶段已切换到旧式布局才可走此路径。
        assert subvolume.legacy_mode
        try:
            # 外置配置集中放在仅属主可访问的目录。
            fs.mkdirs(subvolume.legacy_dir, 0o700)
        except cephfs.Error as e:
            # 保留文件系统错误号，中止补建。
            raise VolumeException(-e.args[0], "error accessing subvolume")
        # 缺少克隆来源时按普通子卷登记。
        subvolume_type = SubvolumeTypes.TYPE_NORMAL
        try:
            # 普通子卷从状态表取到可用的完成态。
            initial_state = SubvolumeOpSm.get_init_state(subvolume_type)
        except OpSmException:
            # 无法确定初态时不写入残缺配置。
            raise VolumeException(-errno.EINVAL, "subvolume creation failed: internal error")
        # 直接记录现有目录，不另建 UUID 子目录。
        qpath = subvolume.base_path.decode('utf-8')
        # legacy is only upgradable to v1
        # 第一版配置写到发现阶段选中的旧式路径。
        subvolume.init_config(SubvolumeV1.version(), subvolume_type, qpath, initial_state)

    # 先发现布局再选实现，返回后仍由 open_subvol 校验具体操作。
    def get_subvolume_object(self, mgr, fs, vol_spec, group, subvolname, upgrade=True):
        # 版本未知时先用基类定位配置。
        subvolume = SubvolumeBase(mgr, fs, vol_spec, group, subvolname)
        try:
            # 校验基础目录并尝试读取常规或外置配置。
            subvolume.discover()
            # 每次打开都检查第二版升级条件，参数 upgrade 只控制下方补建重试。
            self.upgrade_to_v2_subvolume(subvolume)
            # 重新读取可能刚刚更新的版本号。
            version = int(subvolume.metadata_mgr.get_global_option('version'))
            # 将已识别的旧式布局传给具体版本，避免改用目录内配置。
            subvolume_version_object = self._get_subvolume_version(version)(mgr, fs, vol_spec, group, subvolname, legacy=subvolume.legacy_mode)
            # 新实例有独立解析器，需要读入刚选定的配置。
            subvolume_version_object.metadata_mgr.refresh()
            # 按该版本的快照根清除已经失去快照的元数据节。
            subvolume_version_object.clean_stale_snapshot_metadata()
            return subvolume_version_object
        except MetadataMgrException as me:
            # 仅首次遇到元数据缺失时尝试补建旧式配置。
            if me.errno == -errno.ENOENT and upgrade:
                self.upgrade_legacy_subvolume(fs, subvolume)
                # 重新发现并禁用再次补建，防止缺失错误无限递归。
                return self.get_subvolume_object(mgr, fs, vol_spec, group, subvolname, upgrade=False)
            else:
                # log the actual error and generalize error string returned to user
                log.error("error accessing subvolume metadata for '{0}' ({1})".format(subvolname, me))
                # 其余元数据异常统一向卷接口报告配置访问失败。
                raise VolumeException(-errno.EINVAL, "error accessing subvolume metadata")

# 包导入时建立共享注册表，后续请求复用其中的类。
loaded_subvolumes = SubvolumeLoader()
loaded_subvolumes._load_supported_versions()
