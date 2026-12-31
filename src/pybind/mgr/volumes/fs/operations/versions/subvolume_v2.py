import os
import stat
import uuid
import errno
import logging

import cephfs

from .metadata_manager import MetadataManager
from .subvolume_attrs import SubvolumeTypes, SubvolumeStates, SubvolumeFeatures
from .op_sm import SubvolumeOpSm
from .subvolume_v1 import SubvolumeV1
from ...exception import OpSmException, VolumeException, MetadataMgrException
from ...fs_util import listdir, create_base_dir
from ..template import SubvolumeOpType

log = logging.getLogger(__name__)

# 第二版把快照根移到基础目录，使旧快照可跨越当前数据目录的删除和重建。
class SubvolumeV2(SubvolumeV1):
    """
    Version 2 subvolumes creates a subvolume with path as follows,
        volumes/<group-name>/<subvolume-name>/<uuid>/

    The distinguishing feature of V2 subvolume as compared to V1 subvolumes is its ability to retain snapshots
    of a subvolume on removal. This is done by creating snapshots under the <subvolume-name> directory,
    rather than under the <uuid> directory, as is the case of V1 subvolumes.

    - The directory under which user data resides is <uuid>
    - Snapshots of the subvolume are taken within the <subvolume-name> directory
    - A meta file is maintained under the <subvolume-name> directory as a metadata store, storing information similar
    to V1 subvolumes
    - On a request to remove subvolume but retain its snapshots, only the <uuid> directory is moved to trash, retaining
    the rest of the subvolume and its meta file.
        - The <uuid> directory, when present, is the current incarnation of the subvolume, which may have snapshots of
        older incarnations of the same subvolume.
    - V1 subvolumes that currently do not have any snapshots are upgraded to V2 subvolumes automatically, to support the
    snapshot retention feature
    """
    # 配置版本二决定快照定位与删除策略。
    VERSION = 2

    # 加载器注册和升级判断共用这一版本号。
    @staticmethod
    def version():
        return SubvolumeV2.VERSION

    # 信息接口在克隆和自动保护之外声明快照保留能力。
    @property
    def features(self):
        return [SubvolumeFeatures.FEATURE_SNAPSHOT_CLONE.value,
                SubvolumeFeatures.FEATURE_SNAPSHOT_AUTOPROTECT.value,
                SubvolumeFeatures.FEATURE_SNAPSHOT_RETENTION.value]

    # 新建前检查同名基础目录是否仍承载历史快照。
    @property
    def retained(self):
        try:
            # 重新读配置，避免只根据目录存在就判断为保留态。
            self.metadata_mgr.refresh()
            # 配置明确处于保留态时才沿用原有快照节。
            if self.state == SubvolumeStates.STATE_RETAINED:
                return True
            return False
        except MetadataMgrException as me:
            # 配置缺失可按新建处理，其他读取错误不能默认为空。
            if me.errno != -errno.ENOENT:
                raise VolumeException(me.errno, "internal error while processing subvolume '{0}'".format(self.subvolname))
        return False

    # 供后台清理和删除最后一个快照时判断能否移除基础目录。
    @property
    def purgeable(self):
        # 必须仍处于保留态、本地快照为空且内部回收站已清空。
        if not self.retained or self.list_snapshots() or self.has_pending_purges:
            return False
        return True

    # 检查子卷内部回收站是否还留有数据目录。
    @property
    def has_pending_purges(self):
        try:
            # 只要目录非空就不能复用或整体清除基础目录。
            return not listdir(self.fs, self.trash_dir) == []
        except VolumeException as ve:
            # 尚未建立回收站等价于没有待清理项。
            if ve.errno == -errno.ENOENT:
                return False
            # 其他枚举错误不能作为目录为空的证据。
            raise

    # 每个基础目录单独存放待回收的 UUID 目录。
    @property
    def trash_dir(self):
        return os.path.join(self.base_path, b".trash")

    # 首次保留快照删除时按需准备内部回收站。
    def create_trashcan(self):
        """per subvolume trash directory"""
        try:
            # 已存在时复用目录，不改原有权限。
            self.fs.stat(self.trash_dir)
        except cephfs.Error as e:
            # 仅明确不存在时才尝试建立目录。
            if e.args[0] == errno.ENOENT:
                try:
                    # 使用仅属主可访问的权限隔离待删除数据。
                    self.fs.mkdir(self.trash_dir, 0o700)
                except cephfs.Error as ce:
                    # 创建失败保留文件系统错误号。
                    raise VolumeException(-ce.args[0], ce.args[1])
            else:
                # 其他探测错误直接中断移入流程。
                raise VolumeException(-e.args[0], e.args[1])

    # 第二版将稳定的基础目录标记为子卷根。
    def mark_subvolume(self):
        # never mark the group/volume directory or anything outside the group
        # 排除组目录和组外路径再写标记。
        self._validate_path_within_group(self.base_path)

        # set subvolume attr, on subvolume root, marking it as a CephFS subvolume
        # subvolume root is where snapshots would be taken, and hence is the base_path for v2 subvolumes
        try:
            # MDS treats this as a noop for already marked subvolume
            # 标记位置与快照根一致，当前 UUID 消失后仍然存在。
            self.fs.setxattr(self.base_path, 'ceph.dir.subvolume', b'1', 0)
        # 对标记值无效的情况单独返回参数错误。
        except cephfs.InvalidValue:
            raise VolumeException(-errno.EINVAL, "invalid value specified for ceph.dir.subvolume")
        # 其他标记错误由卷接口继续上报。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 按 UUID 解析规则筛选快照内可能的数据目录名。
    @staticmethod
    def is_valid_uuid(uuid_str):
        try:
            # 接受 UUID 解析器支持的文本形式。
            uuid.UUID(uuid_str)
            return True
        # 普通目录名解析失败时跳过该候选项。
        except ValueError:
            return False

    # 快照根直接位于基础目录下，与当前数据路径无关。
    def snapshot_base_path(self):
        return os.path.join(self.base_path, self.vol_spec.snapshot_dir_prefix.encode('utf-8'))

    # 在指定快照内部查找拍摄时存在的 UUID 数据目录。
    def snapshot_data_path(self, snapname):
        # 先用继承的路径拼接逻辑定位快照本身。
        snap_base_path = self.snapshot_path(snapname)
        # 未找到候选目录前保持空值。
        uuid_str = None
        try:
            # 通过目录上下文保证枚举结束或异常时释放句柄。
            with self.fs.opendir(snap_base_path) as dir_handle:
                # 先读首项，空目录直接进入下方缺失检查。
                d = self.fs.readdir(dir_handle)
                # 扫描全部目录项，不能用当前配置中的 UUID 代替历史目录。
                while d:
                    # 排除当前目录和父目录两个特殊项。
                    if d.d_name not in (b".", b".."):
                        d_full_path = os.path.join(snap_base_path, d.d_name)
                        # 只查询模式且不跟随符号链接，避免把链接当成实际数据目录。
                        stx = self.fs.statx(d_full_path, cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
                        # 排除配置文件等非目录项。
                        if stat.S_ISDIR(stx.get('mode')):
                            # 过滤内部回收站等不符合 UUID 格式的目录。
                            if self.is_valid_uuid(d.d_name.decode('utf-8')):
                                # 保存原始字节名，若有多个匹配项则后者覆盖前者。
                                uuid_str = d.d_name
                    # 无论本项是否匹配都继续读取下一项。
                    d = self.fs.readdir(dir_handle)
        except cephfs.Error as e:
            # 枚举过程中路径消失按指定快照不存在处理。
            if e.errno == errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "snapshot '{0}' does not exist".format(snapname))
            # 其余目录访问错误保留原始原因。
            raise VolumeException(-e.args[0], e.args[1])

        # 快照存在但找不到 UUID 数据目录时也按快照缺失返回。
        if not uuid_str:
            raise VolumeException(-errno.ENOENT, "snapshot '{0}' does not exist".format(snapname))

        # 将拍摄时的数据路径交给克隆和快照信息查询。
        return os.path.join(snap_base_path, uuid_str)

    # 依据创建前是否已有保留快照确定失败清理范围。
    def _remove_on_failure(self, subvol_path, retained):
        # 重建失败时不得整体移动承载历史快照的基础目录。
        if retained:
            log.info("cleaning up subvolume incarnation with path: {0}".format(subvol_path))
            try:
                # 尝试删除新建的空数据目录，不恢复此前已发布的配置。
                self.fs.rmdir(subvol_path)
            except cephfs.Error as e:
                # 目录无法移除时把清理错误交给创建路径记录。
                raise VolumeException(-e.args[0], e.args[1])
        else:
            log.info("cleaning up subvolume with path: {0}".format(self.subvolname))
            # 全新创建失败允许走内部清理，跳过未完成克隆的状态限制。
            self.remove(internal_cleanup=True)

    # 复用保留态配置时只改全局节中的类型、路径和状态。
    def _set_incarnation_metadata(self, subvolume_type, qpath, initial_state):
        # 重建后的子卷类型可以与删除前不同。
        self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_TYPE, subvolume_type.value)
        # 用新 UUID 路径替换保留态的空路径。
        self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_PATH, qpath)
        # 按新类型重置初态，其他配置节留给调用者一起发布。
        self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_STATE, initial_state.value)

    # 创建普通第二版子卷，已有保留快照时在原基础目录下新建数据目录。
    def create(self, size, isolate_nspace, pool, mode, uid, gid, earmark, normalization, casesensitive, enctag):
        subvolume_type = SubvolumeTypes.TYPE_NORMAL
        try:
            # 普通类型初态为完成，目录配置成功后即可访问。
            initial_state = SubvolumeOpSm.get_init_state(subvolume_type)
        # 无法确定初态时不开始文件系统修改。
        except OpSmException:
            raise VolumeException(-errno.EINVAL, "subvolume creation failed: internal error")

        # 保存创建前状态，失败清理也依赖这个值。
        retained = self.retained
        # 旧目录尚未清完时返回可重试错误，避免过早重用同名子卷。
        if retained and self.has_pending_purges:
            raise VolumeException(-errno.EAGAIN, "asynchronous purge of subvolume in progress")
        # 新 UUID 将当前数据和历史快照里的旧数据区分开。
        subvol_path = os.path.join(self.base_path, str(uuid.uuid4()).encode('utf-8'))
        try:
            # create group directory with default mode(0o755) if it doesn't exist.
            # 组目录使用卷的默认权限，与子卷请求的模式分开。
            create_base_dir(self.fs, self.group.path, self.vol_spec.DEFAULT_MODE)
            # 按请求权限递归建立当前数据目录。
            self.fs.mkdirs(subvol_path, mode)
            # 标记基础目录，无需先在配置中写入数据路径。
            self.mark_subvolume()
            # 将所有权、池、配额和可选目录属性交给共用设置流程。
            attrs = {
                'uid': uid,
                'gid': gid,
                'data_pool': pool,
                # 仅请求隔离时显式选用按组和子卷生成的命名空间。
                'pool_namespace': self.namespace if isolate_nspace else None,
                'quota': size,
                'earmark': earmark,
                'normalization': normalization,
                'casesensitive': casesensitive,
                'enctag': enctag,
            }
            # 属性写入目标是新数据目录，快照根保持在上一层。
            self.set_attrs(subvol_path, attrs)

            # persist subvolume metadata
            # 将实际创建的字节路径转为配置文本。
            qpath = subvol_path.decode('utf-8')
            # 复用旧配置以保留历史快照节。
            if retained:
                # 登记重建后的类型、路径和初态。
                self._set_incarnation_metadata(subvolume_type, qpath, initial_state)
                # 同步更新后的配置，结束仅保留快照的状态。
                self.metadata_mgr.flush()
            else:
                # 全新基础目录直接初始化并发布第二版配置。
                self.init_config(SubvolumeV2.VERSION, subvolume_type, qpath, initial_state)

            # Create the subvolume metadata file which manages auth-ids if it doesn't exist
            # 配置发布后再创建子卷侧授权文件，这一步仍可能失败。
            self.auth_mdata_mgr.create_subvolume_metadata_file(self.group.groupname, self.subvolname)
        except (VolumeException, MetadataMgrException, cephfs.Error) as e:
            try:
                # 依据原先的保留状态选择只删新目录或清理整个子卷。
                self._remove_on_failure(subvol_path, retained)
            # 清理遇到卷异常时继续报告原始创建错误。
            except VolumeException as ve:
                log.info("failed to cleanup subvolume '{0}' ({1})".format(self.subvolname, ve))

            # 配置错误统一映射为参数无效。
            if isinstance(e, MetadataMgrException):
                log.error("metadata manager exception: {0}".format(e))
                e = VolumeException(-errno.EINVAL, f"exception in subvolume metadata: {os.strerror(-e.args[0])}")
            # 文件系统错误转换为负错误号，已有卷异常直接透传。
            elif isinstance(e, cephfs.Error):
                e = VolumeException(-e.args[0], e.args[1])
            raise e

    # 准备等待复制的第二版克隆目标，返回后由卷客户端挂接源快照。
    def create_clone(self, pool, source_volname, source_subvolume, snapname):
        subvolume_type = SubvolumeTypes.TYPE_CLONE
        try:
            # 克隆初态为等待，后续由工作线程推进。
            initial_state = SubvolumeOpSm.get_init_state(subvolume_type)
        # 取不到初态时不创建目标。
        except OpSmException:
            raise VolumeException(-errno.EINVAL, "clone failed: internal error")

        # 目标名称可能对应只保留快照的旧子卷。
        retained = self.retained
        # 旧数据回收未完成时要求调用者稍后重试。
        if retained and self.has_pending_purges:
            raise VolumeException(-errno.EAGAIN, "asynchronous purge of subvolume in progress")
        # 为这次克隆分配新的 UUID 目录。
        subvol_path = os.path.join(self.base_path, str(uuid.uuid4()).encode('utf-8'))
        try:
            # source snapshot attrs are used to create clone subvolume
            # attributes of subvolume's content though, are synced during the cloning process.
            # 用来源自身的版本规则找到快照数据并读取目录属性。
            attrs = source_subvolume.get_attrs(source_subvolume.snapshot_data_path(snapname))

            # The source of the clone may have exceeded its quota limit as
            # CephFS quotas are imprecise. Cloning such a source may fail if
            # the quota on the destination is set before starting the clone
            # copy. So always set the quota on destination after cloning is
            # successful.
            # 暂不应用源配额，以免实际数据超过上限时复制中断。
            attrs["quota"] = None

            # override snapshot pool setting, if one is provided for the clone
            # 用户指定的目标池覆盖来源快照的池。
            if pool is not None:
                attrs["data_pool"] = pool
                # 换池时不沿用原池内的命名空间。
                attrs["pool_namespace"] = None

            # create directory and set attributes
            # 按源目录权限建立目标数据目录。
            self.fs.mkdirs(subvol_path, attrs.get("mode"))
            # 将重建前后共用的基础目录标记为快照根。
            self.mark_subvolume()
            # 应用已调整池和配额的属性集合。
            self.set_attrs(subvol_path, attrs)

            # persist subvolume metadata and clone source
            # 目标路径持久化为文本，后台会按它重新打开数据目录。
            qpath = subvol_path.decode('utf-8')
            # 保留态目标沿用原快照配置。
            if retained:
                # 将当前类型改为克隆并写入等待状态。
                self._set_incarnation_metadata(subvolume_type, qpath, initial_state)
            else:
                # 新目标只在内存中初始化全局节，等来源齐全后再提交。
                self.metadata_mgr.init(SubvolumeV2.VERSION, subvolume_type.value, qpath, initial_state.value)
            # 登记来源卷、组、子卷和快照，供后台重开。
            self.add_clone_source(source_volname, source_subvolume, snapname)
            # 一次发布等待状态和来源，此时还未挂接索引或复制数据。
            self.metadata_mgr.flush()
        except (VolumeException, MetadataMgrException, cephfs.Error) as e:
            try:
                # 创建阶段失败按原布局清理，保护历史快照。
                self._remove_on_failure(subvol_path, retained)
            # 清理异常仅记录，保留原始克隆失败原因。
            except VolumeException as ve:
                log.info("failed to cleanup subvolume '{0}' ({1})".format(self.subvolname, ve))

            # 来源或目标配置异常转为卷参数错误。
            if isinstance(e, MetadataMgrException):
                log.error("metadata manager exception: {0}".format(e))
                e = VolumeException(-errno.EINVAL, f"exception in subvolume metadata: {os.strerror(-e.args[0])}")
            # 底层文件系统失败沿用具体错误号。
            elif isinstance(e, cephfs.Error):
                e = VolumeException(-e.args[0], e.args[1])
            raise e

    # 先根据持久化类型筛选可请求的操作。
    def allowed_ops_by_type(self, vol_type):
        # 克隆类型自身不限制操作，仍须通过下方状态检查。
        if vol_type == SubvolumeTypes.TYPE_CLONE:
            return {op_type for op_type in SubvolumeOpType}

        # 普通子卷排除只适用于克隆目标的管理操作。
        if vol_type == SubvolumeTypes.TYPE_NORMAL:
            return {op_type for op_type in SubvolumeOpType} - {SubvolumeOpType.CLONE_STATUS,
                                                               SubvolumeOpType.CLONE_CANCEL,
                                                               SubvolumeOpType.CLONE_INTERNAL}

        # 未知类型没有可用操作。
        return {}

    # 根据当前数据目录是否存在及复制是否完成进一步筛选操作。
    def allowed_ops_by_state(self, vol_state):
        # 完成态不增加类型以外的限制。
        if vol_state == SubvolumeStates.STATE_COMPLETE:
            return {op_type for op_type in SubvolumeOpType}

        # 保留态只开放查询、删除和访问既有快照所需的操作。
        if vol_state == SubvolumeStates.STATE_RETAINED:
            return {
                SubvolumeOpType.REMOVE,
                SubvolumeOpType.REMOVE_FORCE,
                SubvolumeOpType.LIST,
                SubvolumeOpType.INFO,
                # 删除或读取历史快照不依赖活动数据路径。
                SubvolumeOpType.SNAP_REMOVE,
                SubvolumeOpType.SNAP_REMOVE_FORCE,
                SubvolumeOpType.SNAP_LIST,
                SubvolumeOpType.SNAP_GETPATH,
                SubvolumeOpType.SNAP_INFO,
                SubvolumeOpType.SNAP_PROTECT,
                SubvolumeOpType.SNAP_UNPROTECT,
                # 允许后台把保留的快照当作来源并完成失败收尾。
                SubvolumeOpType.CLONE_SOURCE,
                SubvolumeOpType.CLONE_FAILED
            }

        # 其余状态只允许强制移除及特定克隆操作。
        return {SubvolumeOpType.REMOVE_FORCE,
                SubvolumeOpType.CLONE_CREATE,
                SubvolumeOpType.CLONE_STATUS,
                SubvolumeOpType.CLONE_CANCEL,
                SubvolumeOpType.CLONE_INTERNAL,
                SubvolumeOpType.CLONE_SOURCE,
                SubvolumeOpType.CLONE_FAILED}

    # 按请求用途打开子卷，保留态可在没有活动目录时提供快照操作。
    def open(self, op_type):
        # 入口要求约定的操作枚举。
        if not isinstance(op_type, SubvolumeOpType):
            raise VolumeException(-errno.ENOTSUP, "operation {0} not supported on subvolume '{1}'".format(
                                  op_type.value, self.subvolname))
        try:
            # 刷新当前配置，读取最近发布的类型与状态。
            self.metadata_mgr.refresh()
            # unconditionally mark as subvolume, to handle pre-existing subvolumes without the mark
            # 在准入判断前补写基础目录标记，覆盖早期未标记布局。
            self.mark_subvolume()

            # 先取类型，区分不支持的操作与暂不可执行的操作。
            etype = self.subvol_type
            # 类型不匹配返回不支持，不能靠等待改变判断。
            if op_type not in self.allowed_ops_by_type(etype):
                raise VolumeException(-errno.ENOTSUP, "operation '{0}' is not allowed on subvolume '{1}' of type {2}".format(
                                      op_type.value, self.subvolname, etype.value))

            # 再按状态判断当前能否执行该操作。
            estate = self.state
            if op_type not in self.allowed_ops_by_state(estate):
                # 保留态没有活动子卷，对受限操作返回不存在，创建入口可据此重建。
                if estate == SubvolumeStates.STATE_RETAINED:
                    raise VolumeException(
                        -errno.ENOENT,
                        f'subvolume "{self.subvolname}" is removed and has '
                        'only snapshots retained')
                else:
                    # 其他未就绪状态提示调用者稍后重试。
                    raise VolumeException(
                        -errno.EAGAIN,
                        f'subvolume "{self.subvolname}" is not ready for '
                        f'operation "{op_type.value}"')

            # 保留态路径为空，跳过数据目录检查和权限缓存。
            if estate != SubvolumeStates.STATE_RETAINED:
                # 活动子卷从配置解析当前 UUID 路径。
                subvol_path = self.path
                log.debug("refreshed metadata, checking subvolume path '{0}'".format(subvol_path))
                # 确认挂载目录存在并取得实际属性。
                st = self.fs.stat(subvol_path)

                # 保存已有属主和属组供幂等创建使用。
                self.uid = int(st.st_uid)
                self.gid = int(st.st_gid)
                # 去掉文件类型位再保存权限模式。
                self.mode = int(st.st_mode & ~stat.S_IFMT(st.st_mode))
        except MetadataMgrException as me:
            # 缺少配置字段按子卷不存在报告。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "subvolume '{0}' does not exist".format(self.subvolname))
            # 其他元数据错误保留自身错误号。
            raise VolumeException(me.args[0], me.args[1])
        except cephfs.ObjectNotFound:
            # 强制删除子卷或快照可容忍数据路径已消失。
            if op_type in (SubvolumeOpType.REMOVE_FORCE, SubvolumeOpType.SNAP_REMOVE_FORCE):
                log.debug("since --force is passed, ignoring missing subvolume '"
                          f"path '{subvol_path}' for subvolume "
                          f"{self.subvolname}'")
                return
            # 允许失败克隆继续执行收尾，避免缺失路径阻断失败记录。
            elif op_type == SubvolumeOpType.CLONE_FAILED:
                log.debug('since clone failed, letting that register in .meta '
                          'file and ignoring missing subvolume path '
                          f'{subvol_path} for subvolume {self.subvolname}')
                return
            log.debug("missing subvolume path '{0}' for subvolume '{1}'".format(subvol_path, self.subvolname))
            # 普通访问仍按挂载目录缺失返回。
            raise VolumeException(-errno.ENOENT, "mount path missing for subvolume '{0}'".format(self.subvolname))
        except cephfs.Error as e:
            # 其余目录访问失败转为卷错误。
            raise VolumeException(-e.args[0], e.args[1])

    # 保留快照时只移动当前 UUID 目录，再向卷级回收站登记链接。
    def trash_incarnation_dir(self, subvol_path):
        """rename subvolume (uuid component) to trash"""
        # 移动前确保内部回收站已经存在。
        self.create_trashcan()
        try:
            # 用原 UUID 作为内部目录和外部链接的共同名称。
            bname = os.path.basename(subvol_path)
            tpath = os.path.join(self.trash_dir, bname)
            log.debug(f"trash: {subvol_path} -> {tpath}")
            # 先在基础目录内改名，保持历史快照根不动。
            self.fs.rename(subvol_path, tpath)
            # 再建立卷级链接供后台发现，建链失败不会撤销前面的改名。
            self._link_dir(tpath, bname)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 根据状态判断无快照时是否可以安全移除克隆。
    @staticmethod
    def safe_to_remove_subvolume_clone(subvol_state):
        # Both the STATE_FAILED and STATE_CANCELED are handled by 'handle_clone_failed' in the state
        # machine which removes the entry from the index. Hence, it's safe to removed clone with
        # force option for both.
        # 允许完成、已取消、失败以及仅保留快照的目标。
        acceptable_rm_clone_states = [SubvolumeStates.STATE_COMPLETE, SubvolumeStates.STATE_CANCELED,
                                      SubvolumeStates.STATE_FAILED, SubvolumeStates.STATE_RETAINED]
        # 等待或复制中的目标仍可能被工作线程使用。
        if subvol_state not in acceptable_rm_clone_states:
            return False
        return True

    # 在整体移除和仅回收当前数据目录之间选择。
    def remove(self, retainsnaps=False, internal_cleanup=False):
        # 先列本地快照，决定是否必须保留基础目录。
        if self.list_snapshots():
            # 存在快照却未请求保留时拒绝删除。
            if not retainsnaps:
                raise VolumeException(-errno.ENOTEMPTY, "subvolume '{0}' has snapshots".format(self.subvolname))
        else:
            # 仅无快照分支检查克隆状态，内部创建失败清理可绕过此检查。
            if not internal_cleanup and not self.safe_to_remove_subvolume_clone(self.state):
                raise VolumeException(-errno.EAGAIN,
                                      "{0} clone in-progress -- please cancel the clone and retry".format(self.subvolname))
            # 连内部回收站也已清空时才可整体移走基础目录。
            if not self.has_pending_purges:
                # 先把整个子卷投入卷级回收站。
                self.trash_base_dir()
                # Delete the volume meta file, if it's not already deleted
                # 再删除独立的反向授权记录，完成前台移除。
                self.auth_mdata_mgr.delete_subvolume_metadata_file(self.group.groupname, self.subvolname)
                return
        # 有快照或仍有待清理项时，已保留的子卷无需再次移动数据。
        if self.state != SubvolumeStates.STATE_RETAINED:
            try:
                # save subvol path for later use(renaming subvolume to trash) before deleting path section from .meta
                # 清空配置前暂存路径，后续改名仍需定位旧目录。
                subvol_path = self.path
                # 取消活动路径，使新打开的请求不能继续定位旧数据。
                self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_PATH, "")
                # 记录仅保留快照状态，后续打开据此跳过空路径检查。
                self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_STATE, SubvolumeStates.STATE_RETAINED.value)
                # 删除当前子卷用户节，保留每个快照独立的元数据节。
                self.metadata_mgr.remove_section(MetadataManager.USER_METADATA_SECTION)
                # 配置先于目录移动发布，后续失败时不会自动恢复旧路径。
                self.metadata_mgr.flush()
                # 把旧数据移入内部回收站并建立后台清理链接。
                self.trash_incarnation_dir(subvol_path)
                # Delete the volume meta file, if it's not already deleted
                # 移动完成后清除该子卷原有的反向授权文件。
                self.auth_mdata_mgr.delete_subvolume_metadata_file(self.group.groupname, self.subvolname)
            # 配置阶段失败时中止后续移动并报告原错误。
            except MetadataMgrException as e:
                log.error(f"failed to write config: {e}")
                raise VolumeException(e.args[0], e.args[1])


    # 根据是否仍有活动目录决定能返回哪些信息。
    def info(self):
        # 常规状态复用基类的目录统计和布局查询。
        if self.state != SubvolumeStates.STATE_RETAINED:
            return super(SubvolumeV2, self).info()

        # 保留态只能从配置和版本取得类型、能力和状态。
        return {'type': self.subvol_type.value, 'features': self.features, 'state': SubvolumeStates.STATE_RETAINED.value}

    # 移除快照后重新判断是否还需要保存基础目录。
    def remove_snapshot(self, snapname, force=False):
        # 先复用第一版的克隆引用检查和快照删除逻辑。
        super(SubvolumeV2, self).remove_snapshot(snapname, force)
        # 最后一个快照消失且旧数据已清完时才可整体回收。
        if self.purgeable:
            # 先把基础目录移入卷回收站，再通知上层排队。
            self.trash_base_dir()
            # tickle the volume purge job to purge this entry, using ESTALE
            # 卷客户端捕获此错误并唤醒清理队列，命令无需等待后台删除。
            raise VolumeException(-errno.ESTALE, "subvolume '{0}' has been removed as the last retained snapshot is removed".format(self.subvolname))
        # if not purgeable, subvol is not retained, or has snapshots, or already has purge jobs that will garbage collect this subvol
