import os
import sys
import stat
import uuid
import errno
import logging
import json
from datetime import datetime
from typing import Any, List, Dict
from pathlib import Path

import cephfs

from .metadata_manager import MetadataManager
from .subvolume_attrs import SubvolumeTypes, SubvolumeStates, SubvolumeFeatures
from .op_sm import SubvolumeOpSm
from .subvolume_base import SubvolumeBase
from ..template import SubvolumeTemplate
from ..snapshot_util import mksnap, rmsnap
from ..access import allow_access, deny_access
from ...exception import IndexException, OpSmException, VolumeException, MetadataMgrException, EvictionError
from ...fs_util import listsnaps, is_inherited_snap, create_base_dir
from ..template import SubvolumeOpType
from ..group import Group
from ..rankevicter import RankEvicter
from ..volume import get_mds_map

from ..clone_index import open_clone_index, create_clone_index

log = logging.getLogger(__name__)

# 第一版在数据目录上创建快照，授权和克隆跟踪逻辑也供第二版继承。
class SubvolumeV1(SubvolumeBase, SubvolumeTemplate):
    """
    Version 1 subvolumes creates a subvolume with path as follows,
        volumes/<group-name>/<subvolume-name>/<uuid>/

    - The directory under which user data resides is <uuid>
    - Snapshots of the subvolume are taken within the <uuid> directory
    - A meta file is maintained under the <subvolume-name> directory as a metadata store, typically storing,
        - global information about the subvolume (version, path, type, state)
        - snapshots attached to an ongoing clone operation
        - clone snapshot source if subvolume is a clone of a snapshot
    - It retains backward compatability with legacy subvolumes by creating the meta file for legacy subvolumes under
    /volumes/_legacy/ (see legacy_config_path), thus allowing cloning of older legacy volumes that lack the <uuid>
    component in the path.
    """
    # 磁盘配置用整数一标识此布局。
    VERSION = 1

    # 加载器注册类时无需构造子卷实例。
    @staticmethod
    def version():
        return SubvolumeV1.VERSION

    # 从已加载配置取得当前数据目录的字节路径。
    @property
    def path(self):
        try:
            # no need to stat the path -- open() does that
            # 旧式布局也从此字段读取，路径可直接指向基础目录。
            return self.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_PATH).encode('utf-8')
        # 配置缺少路径时无法继续定位数据。
        except MetadataMgrException:
            raise VolumeException(-errno.EINVAL, "error fetching subvolume metadata")

    # 第一版支持快照克隆和自动保护，移除时不能保留快照。
    @property
    def features(self):
        return [SubvolumeFeatures.FEATURE_SNAPSHOT_CLONE.value, SubvolumeFeatures.FEATURE_SNAPSHOT_AUTOPROTECT.value]

    # 将第一版的实际数据目录标记为 CephFS 子卷根。
    def mark_subvolume(self):
        # set subvolume attr, on subvolume root, marking it as a CephFS subvolume
        # subvolume root is where snapshots would be taken, and hence is the <uuid> dir for v1 subvolumes
        # 依赖全局路径字段已初始化。
        subvol_path = self.path
        # never mark the group/volume directory or anything outside the group
        # 写扩展属性前排除组目录及组外路径。
        self._validate_path_within_group(subvol_path)
        try:
            # MDS treats this as a noop for already marked subvolume
            # 对已标记目录重复设置，兼容早期未标记的子卷。
            self.fs.setxattr(subvol_path, 'ceph.dir.subvolume', b'1', 0)
        # 无效标记值单独转为参数错误。
        except cephfs.InvalidValue:
            raise VolumeException(-errno.EINVAL, "invalid value specified for ceph.dir.subvolume")
        # 其他标记失败沿用文件系统错误号。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 第一版从当前数据目录进入快照目录。
    def snapshot_base_path(self):
        """ Base path for all snapshots """
        return os.path.join(self.path, self.vol_spec.snapshot_dir_prefix.encode('utf-8'))

    # 用版本实现选择的快照根定位指定快照。
    def snapshot_path(self, snapname):
        """ Path to a specific snapshot named 'snapname' """
        return os.path.join(self.snapshot_base_path(), snapname.encode('utf-8'))

    # 第一版快照根内直接存放用户数据，无需再寻找 UUID。
    def snapshot_data_path(self, snapname):
        """ Path to user data directory within a subvolume snapshot named 'snapname' """
        return self.snapshot_path(snapname)

    # 在独立数据目录上创建普通第一版子卷。
    def create(self, size, isolate_nspace, pool, mode, uid, gid, earmark, normalization, casesensitive, enctag):
        subvolume_type = SubvolumeTypes.TYPE_NORMAL
        try:
            # 普通子卷的初始状态直接为完成。
            initial_state = SubvolumeOpSm.get_init_state(subvolume_type)
        # 初态无法确定时在创建目录前返回。
        except OpSmException:
            raise VolumeException(-errno.EINVAL, "subvolume creation failed: internal error")

        # 每次新建使用独立 UUID，基础目录仍按子卷名定位。
        subvol_path = os.path.join(self.base_path, str(uuid.uuid4()).encode('utf-8'))
        try:
            # create group directory with default mode(0o755) if it doesn't exist.
            # 先按卷默认模式准备组，避免套用子卷的私有权限。
            create_base_dir(self.fs, self.group.path, self.vol_spec.DEFAULT_MODE)
            # create directory and set attributes
            # 用请求的权限创建数据目录及所缺父目录。
            self.fs.mkdirs(subvol_path, mode)
            # 汇集所有权、布局、配额、用途和文件名规则。
            attrs = {
                'uid': uid,
                'gid': gid,
                'data_pool': pool,
                # 只有请求隔离才生成专属池命名空间。
                'pool_namespace': self.namespace if isolate_nspace else None,
                'quota': size,
                'earmark': earmark,
                'normalization': normalization,
                'casesensitive': casesensitive,
                'enctag': enctag,
            }
            # 在配置发布前把属性应用到实际数据路径。
            self.set_attrs(subvol_path, attrs)

            # persist subvolume metadata
            # 配置以文本记录路径，文件系统接口则使用字节。
            qpath = subvol_path.decode('utf-8')
            # 先写入路径和初态，供下方标记操作读取。
            self.init_config(SubvolumeV1.VERSION, subvolume_type, qpath, initial_state)
            # 第一版标记依赖刚写入的路径。
            self.mark_subvolume()
        # 属性、配置或标记失败时尝试清理已建目录。
        except (VolumeException, MetadataMgrException, cephfs.Error) as e:
            try:
                log.info("cleaning up subvolume with path: {0}".format(self.subvolname))
                # 复用删除入口，仍受快照检查约束。
                self.remove()
            # 清理遇到卷异常时保留最初的创建错误。
            except VolumeException as ve:
                log.info("failed to cleanup subvolume '{0}' ({1})".format(self.subvolname, ve))

            # 元数据异常按配置无效返回。
            if isinstance(e, MetadataMgrException):
                log.error("metadata manager exception: {0}".format(e))
                e = VolumeException(-errno.EINVAL, f"exception in subvolume metadata: {os.strerror(-e.args[0])}")
            # 底层异常转换为卷错误，其余卷异常原样抛出。
            elif isinstance(e, cephfs.Error):
                e = VolumeException(-e.args[0], e.args[1])
            raise e

    # 保存后台复制重新打开源快照所需的定位信息。
    def add_clone_source(self, volname, subvolume, snapname, flush=False):
        # 来源与目标自身的全局字段分节保存。
        self.metadata_mgr.add_section("source")
        # 保存来源所在文件系统的卷名。
        self.metadata_mgr.update_section("source", "volume", volname)
        # 默认组不写组名，读取时用缺省值恢复。
        if not subvolume.group.is_default_group():
            self.metadata_mgr.update_section("source", "group", subvolume.group_name)
        # 记录来源子卷名，不能用目标名称替代。
        self.metadata_mgr.update_section("source", "subvolume", subvolume.subvol_name)
        # 保存具体快照名以固定复制时点。
        self.metadata_mgr.update_section("source", "snapshot", snapname)
        # 默认由创建路径把来源和初态一起发布，可要求立即写回。
        if flush:
            self.metadata_mgr.flush()

    # 单独保存克隆错误详情，供失败或取消后的查询使用。
    def add_clone_failure(self, errno, error_msg):
        try:
            # 首次失败时建立详情节。
            self.metadata_mgr.add_section(MetadataManager.CLONE_FAILURE_SECTION)
            # 将调用者提供的错误号写成配置值。
            self.metadata_mgr.update_section(MetadataManager.CLONE_FAILURE_SECTION,
                                             MetadataManager.CLONE_FAILURE_META_KEY_ERRNO, errno)
            # 同时保留出错时的具体描述。
            self.metadata_mgr.update_section(MetadataManager.CLONE_FAILURE_SECTION,
                                             MetadataManager.CLONE_FAILURE_META_KEY_ERROR_MSG, error_msg)
            # 先同步详情，状态推进由后台状态机另行执行。
            self.metadata_mgr.flush()
        # 详情写入失败只记录日志，不再抛出元数据异常。
        except MetadataMgrException as me:
            log.error(f"Failed to add clone failure status clone={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")

    # 准备第一版克隆目标和来源配置，数据复制由后台另行执行。
    def create_clone(self, pool, source_volname, source_subvolume, snapname):
        subvolume_type = SubvolumeTypes.TYPE_CLONE
        try:
            # 克隆初态为等待，不能直接作为完成的子卷打开。
            initial_state = SubvolumeOpSm.get_init_state(subvolume_type)
        # 无法取得克隆初态时中止创建。
        except OpSmException:
            raise VolumeException(-errno.EINVAL, "clone failed: internal error")

        # 为目标生成独立于源快照的可写路径。
        subvol_path = os.path.join(self.base_path, str(uuid.uuid4()).encode('utf-8'))
        try:
            # source snapshot attrs are used to create clone subvolume.
            # attributes of subvolume's content though, are synced during the cloning process.
            # 由源对象按自身布局找到快照内的数据目录并采集属性。
            attrs = source_subvolume.get_attrs(source_subvolume.snapshot_data_path(snapname))

            # The source of the clone may have exceeded its quota limit as
            # CephFS quotas are imprecise. Cloning such a source may fail if
            # the quota on the destination is set before starting the clone
            # copy. So always set the quota on destination after cloning is
            # successful.
            # 延迟设置目标配额，避免源端超额数据在复制中途被拒绝。
            attrs["quota"] = None

            # override snapshot pool setting, if one is provided for the clone
            # 指定新池时覆盖快照的池布局。
            if pool is not None:
                attrs["data_pool"] = pool
                # 同时放弃源池命名空间，避免把旧布局带入新池。
                attrs["pool_namespace"] = None

            # create directory and set attributes
            # 用快照中的目录权限建立目标。
            self.fs.mkdirs(subvol_path, attrs.get("mode"))
            # 此调用要从配置取路径，而本分支的目标配置在下方才初始化。
            self.mark_subvolume()
            # 对新目录应用筛选后的快照属性。
            self.set_attrs(subvol_path, attrs)

            # persist subvolume metadata and clone source
            qpath = subvol_path.decode('utf-8')
            # 先在内存中登记目标布局及等待状态。
            self.metadata_mgr.init(SubvolumeV1.VERSION, subvolume_type.value, qpath, initial_state.value)
            # 追加来源，避免单独发布缺少来源的克隆配置。
            self.add_clone_source(source_volname, source_subvolume, snapname)
            # 一次发布目标和来源字段。
            self.metadata_mgr.flush()
        except (VolumeException, MetadataMgrException, cephfs.Error) as e:
            try:
                log.info("cleaning up subvolume with path: {0}".format(self.subvolname))
                # 尝试将未能完成初始化的目标移入回收站。
                self.remove()
            # 清理失败只作记录，随后重新报告创建错误。
            except VolumeException as ve:
                log.info("failed to cleanup subvolume '{0}' ({1})".format(self.subvolname, ve))

            # 将配置异常统一转换为克隆参数错误。
            if isinstance(e, MetadataMgrException):
                log.error("metadata manager exception: {0}".format(e))
                e = VolumeException(-errno.EINVAL, f"exception in subvolume metadata: {os.strerror(-e.args[0])}")
            # 文件系统错误保留具体原因并转为负错误号。
            elif isinstance(e, cephfs.Error):
                e = VolumeException(-e.args[0], e.args[1])
            raise e

    # 类型限制与状态限制分别计算，打开时两项都要通过。
    def allowed_ops_by_type(self, vol_type):
        # 克隆类型允许所有操作进入下一轮状态检查。
        if vol_type == SubvolumeTypes.TYPE_CLONE:
            return {op_type for op_type in SubvolumeOpType}

        # 普通子卷不能作为目标接受克隆状态、取消或内部操作。
        if vol_type == SubvolumeTypes.TYPE_NORMAL:
            return {op_type for op_type in SubvolumeOpType} - {SubvolumeOpType.CLONE_STATUS,
                                                               SubvolumeOpType.CLONE_CANCEL,
                                                               SubvolumeOpType.CLONE_INTERNAL}

        # 未知类型不开放任何操作。
        return {}

    # 第一版按数据是否就绪限制可用操作。
    def allowed_ops_by_state(self, vol_state):
        # 完成态不再施加额外状态限制。
        if vol_state == SubvolumeStates.STATE_COMPLETE:
            return {op_type for op_type in SubvolumeOpType}

        # 未完成时只允许强制删除和限定的克隆管理操作。
        return {SubvolumeOpType.REMOVE_FORCE,
                SubvolumeOpType.CLONE_CREATE,
                SubvolumeOpType.CLONE_STATUS,
                SubvolumeOpType.CLONE_CANCEL,
                SubvolumeOpType.CLONE_INTERNAL}

    # 按请求用途检查配置和目录，再缓存实际权限。
    def open(self, op_type):
        # 操作入口要求传入约定的操作枚举。
        if not isinstance(op_type, SubvolumeOpType):
            raise VolumeException(-errno.ENOTSUP, "operation {0} not supported on subvolume '{1}'".format(
                                  op_type.value, self.subvolname))
        try:
            # 重新读取配置以取得后台写入的最新状态。
            self.metadata_mgr.refresh()

            # 先判断该类型是否支持此操作。
            etype = self.subvol_type
            # 类型不支持时返回不支持错误，等待状态变化也无济于事。
            if op_type not in self.allowed_ops_by_type(etype):
                raise VolumeException(-errno.ENOTSUP, "operation '{0}' is not allowed on subvolume '{1}' of type {2}".format(
                                      op_type.value, self.subvolname, etype.value))

            # 再检查当前阶段是否允许执行。
            estate = self.state
            # 暂不可执行时返回可重试错误，升级探测也据此延后。
            if op_type not in self.allowed_ops_by_state(estate):
                raise VolumeException(-errno.EAGAIN, "subvolume '{0}' is not ready for operation {1}".format(
                                      self.subvolname, op_type.value))

            # 从已刷新的配置中取实际挂载路径。
            subvol_path = self.path
            log.debug("refreshed metadata, checking subvolume path '{0}'".format(subvol_path))
            # 确认路径仍存在，同时取得当前属主和权限。
            st = self.fs.stat(subvol_path)
            # unconditionally mark as subvolume, to handle pre-existing subvolumes without the mark
            # 给早期未设置标记的目录补写子卷属性。
            self.mark_subvolume()

            # 缓存属主和属组供重复创建时复用。
            self.uid = int(st.st_uid)
            self.gid = int(st.st_gid)
            # 剔除目录类型位，只保留权限部分。
            self.mode = int(st.st_mode & ~stat.S_IFMT(st.st_mode))
        except MetadataMgrException as me:
            # 元数据缺项按找不到子卷上报。
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "subvolume '{0}' does not exist".format(self.subvolname))
            # 其他配置异常保留自身的错误号和描述。
            raise VolumeException(me.args[0], me.args[1])
        # 配置存在但挂载路径缺失时单独报告。
        except cephfs.ObjectNotFound:
            log.debug("missing subvolume path '{0}' for subvolume '{1}'".format(subvol_path, self.subvolname))
            raise VolumeException(-errno.ENOENT, "mount path missing for subvolume '{0}'".format(self.subvolname))
        # 目录访问的其他失败以卷错误传回。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    # 在身份锁内按子卷逐项核对中断的授权更新。
    def _recover_auth_meta(self, auth_id, auth_meta):
        """
        Call me after locking the auth meta file.
        """
        # 暂存待删除的键，避免遍历时改变字典大小。
        remove_subvolumes = []

        # 一个身份可关联多个组和子卷，每轮只恢复一项。
        for subvol, subvol_data in auth_meta['subvolumes'].items():
            # 已经提交的条目无需再查询反向记录。
            if not subvol_data['dirty']:
                continue

            # 从身份侧复合键拆出目标组和子卷。
            (group_name, subvol_name) = subvol.split('/')
            # 默认组在身份键中写成空值的字符串表示。
            group_name = group_name if group_name != 'None' else Group.NO_GROUP_NAME
            # 以身份记录保存的访问级别作为期望结果。
            access_level = subvol_data['access_level']

            # 保持先身份后子卷的取锁顺序，防止并发改动反向记录。
            with self.auth_mdata_mgr.subvol_metadata_lock(group_name, subvol_name):
                # 读取当前遍历项对应的子卷授权文件。
                subvol_meta = self.auth_mdata_mgr.subvol_metadata_get(group_name, subvol_name)

                # No SVMeta update indicates that there was no auth update
                # in Ceph either. So it's safe to remove corresponding
                # partial update in AMeta.
                # 反向记录缺失时安排撤掉身份侧残项，本轮不查询监视器。
                if not subvol_meta or auth_id not in subvol_meta['auths']:
                    remove_subvolumes.append(subvol)
                    continue

                # 比较权限级别和提交标志，二者都吻合才可跳过重放。
                want_auth = {
                    'access_level': access_level,
                    'dirty': False,
                }
                # SVMeta update looks clean. Ceph auth update must have been
                # clean. Update the dirty flag and continue
                # 子卷侧已完成时只补写身份侧状态。
                if subvol_meta['auths'][auth_id] == want_auth:
                    auth_meta['subvolumes'][subvol]['dirty'] = False
                    # 每恢复一项即保存进度，后续重试可跳过它。
                    self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)
                    continue

                # 两侧不一致时按客户端实体名查询监视器。
                client_entity = "client.{0}".format(auth_id)
                # 读取当前集群权限，作为重放操作的基础。
                ret, out, err = self.mgr.mon_command(
                    {
                        'prefix': 'auth get',
                        'entity': client_entity,
                        'format': 'json'
                    })
                # 成功时解析已有权限，避免覆盖无关授权。
                if ret == 0:
                    existing_caps = json.loads(out)
                # 身份不存在时交给后续创建路径。
                elif ret == -errno.ENOENT:
                    existing_caps = None
                else:
                    log.error(err)
                    # 其他查询失败中断恢复，保留尚未清除的标记。
                    raise VolumeException(ret, err)

                # 重放使用当前对象的组和子卷，循环中的名称未传入此调用。
                self._authorize_subvolume(auth_id, access_level, existing_caps)

            # Recovered from partial auth updates for the auth ID's access
            # to a subvolume.
            # 重放返回后再清除该项的未完成标志。
            auth_meta['subvolumes'][subvol]['dirty'] = False
            # 身份锁仍在，保存刚恢复的条目。
            self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

        # 遍历结束后统一删除缺少反向记录的项。
        for subvol in remove_subvolumes:
            del auth_meta['subvolumes'][subvol]

        # 不再关联任何子卷时移除整个身份文件。
        if not auth_meta['subvolumes']:
            # Clean up auth meta file
            # 这里只删除文件，不发出集群身份删除命令。
            self.fs.unlink(self.auth_mdata_mgr._auth_metadata_path(auth_id))
            return

        # Recovered from all partial auth updates for the auth ID.
        # 所有条目核对完毕才清除身份级标志并同步。
        auth_meta['dirty'] = False
        self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

    # 在身份锁内校验租户，分阶段更新身份记录、子卷记录和集群权限。
    def authorize(self, auth_id, access_level, tenant_id=None, allow_existing_id=False):
        """
        Get-or-create a Ceph auth identity for `auth_id` and grant them access
        to
        :param auth_id:
        :param access_level:
        :param tenant_id: Optionally provide a stringizable object to
                          restrict any created cephx IDs to other callers
                          passing the same tenant ID.
        :allow_existing_id: Optionally authorize existing auth-ids not
                          created by ceph_volume_client.
        :return:
        """

        # 按身份串行化跨子卷的权限变动，直到最终记录写回。
        with self.auth_mdata_mgr.auth_lock(auth_id):
            # 由外部身份名构造监视器识别的客户端实体。
            client_entity = "client.{0}".format(auth_id)
            # 先查集群中是否已有该身份及其权限。
            ret, out, err = self.mgr.mon_command(
                {
                    'prefix': 'auth get',
                    'entity': client_entity,
                    'format': 'json'
                })

            # 已存在时保留完整返回对象供权限合并。
            if ret == 0:
                existing_caps = json.loads(out)
            # 只有明确不存在才按新身份处理。
            elif ret == -errno.ENOENT:
                existing_caps = None
            else:
                log.error(err)
                # 查询异常不能当作允许新建身份。
                raise VolumeException(ret, err)

            # Existing meta, or None, to be updated
            # 读取本模块维护的租户归属和历史授权。
            auth_meta = self.auth_mdata_mgr.auth_metadata_get(auth_id)

            # subvolume data to be inserted
            # 默认组在身份记录中用空值参与复合键格式化。
            group_name = self.group.groupname if self.group.groupname != Group.NO_GROUP_NAME else None
            group_subvol_id = "{0}/{1}".format(group_name, self.subvolname)
            # 本次授权先记录期望级别和未完成状态。
            subvolume = {
                group_subvol_id : {
                    # The access level at which the auth_id is authorized to
                    # access the volume.
                    'access_level': access_level,
                    # 该标志使部分更新能在后续操作中被识别。
                    'dirty': True,
                }
            }

            # 本地没有身份记录时检查是否允许接管集群已有身份。
            if auth_meta is None:
                # 调用者未明确允许时拒绝修改外部创建的身份。
                if not allow_existing_id and existing_caps is not None:
                    msg = "auth ID: {0} exists and not created by mgr plugin. Not allowed to modify".format(auth_id)
                    log.error(msg)
                    raise VolumeException(-errno.EPERM, msg)

                # non-existent auth IDs
                sys.stderr.write("Creating meta for ID {0} with tenant {1}\n".format(
                    auth_id, tenant_id
                ))
                log.debug("Authorize: no existing meta")
                # 初次登记同时保存身份级标志、租户及首个子卷授权。
                auth_meta = {
                    'dirty': True,
                    # 租户参数按布尔条件成立时转成文本，否则保存空值。
                    'tenant_id': str(tenant_id) if tenant_id else None,
                    'subvolumes': subvolume
                }
            else:
                # Update 'volumes' key (old style auth metadata file) to 'subvolumes' key
                # 将旧记录中的卷集合迁移到当前字段名。
                if 'volumes' in auth_meta:
                    auth_meta['subvolumes'] = auth_meta.pop('volumes')

                # Disallow tenants to share auth IDs
                # 以字符串比较租户归属，拒绝跨租户复用身份。
                if str(auth_meta['tenant_id']) != str(tenant_id):
                    msg = "auth ID: {0} is already in use".format(auth_id)
                    log.error(msg)
                    raise VolumeException(-errno.EPERM, msg)

                # 有未完成更新时先核对反向记录再合并新请求。
                if auth_meta['dirty']:
                    self._recover_auth_meta(auth_id, auth_meta)

                log.debug("Authorize: existing tenant {tenant}".format(
                    tenant=auth_meta['tenant_id']
                ))
                # 标记整个身份处于修改中。
                auth_meta['dirty'] = True
                # 只覆盖当前组和子卷对应的授权项。
                auth_meta['subvolumes'].update(subvolume)

            # 先同步身份侧意图，后续失败可由该标志触发恢复。
            self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

            # 在身份锁内再锁住共享子卷记录，避免不同身份覆盖彼此的条目。
            with self.auth_mdata_mgr.subvol_metadata_lock(self.group.groupname, self.subvolname):
                # 更新反向记录和集群权限，取得底层返回的密钥。
                key = self._authorize_subvolume(auth_id, access_level, existing_caps)

            # 子卷阶段返回后清除身份和本次授权的两级标志。
            auth_meta['dirty'] = False
            auth_meta['subvolumes'][group_subvol_id]['dirty'] = False
            # 身份记录同步完成后才决定返回内容。
            self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

            # 租户标识为空或为零时不向调用者返回密钥。
            if tenant_id:
                return key
            else:
                # Caller wasn't multi-tenant aware: be safe and don't give
                # them a key
                # 无租户标识时仍已执行授权，只返回空字符串。
                return ""

    # 在调用方持有子卷锁时更新该身份的反向记录。
    def _authorize_subvolume(self, auth_id, access_level, existing_caps):
        # 从当前对象绑定的组和子卷读取共享授权集合。
        subvol_meta = self.auth_mdata_mgr.subvol_metadata_get(self.group.groupname, self.subvolname)

        # 将请求级别与未完成标记组合为单个身份项。
        auth = {
            auth_id: {
                'access_level': access_level,
                'dirty': True,
            }
        }

        # 首次授权只在内存中组装反向表，尚未写入脏记录。
        if subvol_meta is None:
            subvol_meta = {
                'auths': auth
            }
        else:
            # 已有表时保留其他身份并覆盖本次条目。
            subvol_meta['auths'].update(auth)
            # 只有已有表的分支会在修改集群权限前同步脏记录。
            self.auth_mdata_mgr.subvol_metadata_set(self.group.groupname, self.subvolname, subvol_meta)

        # 调用权限接口后才将反向条目标记为完成。
        key = self._authorize(auth_id, access_level, existing_caps)

        # 清除当前身份标志，不改变其他身份的状态。
        subvol_meta['auths'][auth_id]['dirty'] = False
        # 同步反向记录，随后外层才能完成身份侧写回。
        self.auth_mdata_mgr.subvol_metadata_set(self.group.groupname, self.subvolname, subvol_meta)

        return key

    # 依据实际数据路径和池布局构造客户端需要的权限。
    def _authorize(self, auth_id, access_level, existing_caps):
        # 路径权限指向当前数据目录，避免覆盖同组其他子卷。
        subvol_path = self.path
        log.debug("Authorizing Ceph id '{0}' for path '{1}'".format(auth_id, subvol_path))

        # First I need to work out what the data pool is for this share:
        # read the layout
        try:
            # 从目录读取实际数据池，不能只依赖创建时的输入。
            pool = self.fs.getxattr(subvol_path, 'ceph.dir.layout.pool').decode('utf-8')
        # 无法确定池时中止授权。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        try:
            # 查询是否还需把对象访问限制在池内命名空间。
            namespace = self.fs.getxattr(subvol_path, 'ceph.dir.layout.pool_namespace').decode('utf-8')
        # 无此属性时省略命名空间条件。
        except cephfs.NoData:
            namespace = None

        # Now construct auth capabilities that give the guest just enough
        # permissions to access the share
        # 拼出监视器使用的客户端名。
        client_entity = "client.{0}".format(auth_id)
        # 元数据权限按数据路径限定。
        want_mds_cap = "allow {0} path={1}".format(access_level, subvol_path.decode('utf-8'))
        # 对象权限按池和可选命名空间限定。
        want_osd_cap = "allow {0} pool={1}{2}".format(
                access_level, pool, " namespace={0}".format(namespace) if namespace else "")

        # Construct auth caps that if present might conflict with the desired
        # auth caps.
        # 在只读与读写间切换时同时标识需要撤换的旧级别。
        unwanted_access_level = 'r' if access_level == 'rw' else 'rw'
        # 对同一路径和池构造旧级别的权限对。
        unwanted_mds_cap = 'allow {0} path={1}'.format(unwanted_access_level, subvol_path.decode('utf-8'))
        unwanted_osd_cap = "allow {0} pool={1}{2}".format(
                unwanted_access_level, pool, " namespace={0}".format(namespace) if namespace else "")

        # 交给访问接口合并已有权限并向监视器请求更新。
        return allow_access(self.mgr, client_entity, want_mds_cap, want_osd_cap,
                            unwanted_mds_cap, unwanted_osd_cap, existing_caps)

    # 撤销指定子卷的授权，同时保留该身份对其他子卷的记录。
    def deauthorize(self, auth_id):
        # 与授权及恢复共用身份锁，防止并发覆盖身份文件。
        with self.auth_mdata_mgr.auth_lock(auth_id):
            # Existing meta, or None, to be updated
            # 查询当前身份的全部子卷关联。
            auth_meta = self.auth_mdata_mgr.auth_metadata_get(auth_id)

            # 空身份文件按身份不存在报错。
            if auth_meta is None:
                msg = "auth ID: {0} doesn't exist".format(auth_id)
                log.error(msg)
                raise VolumeException(-errno.ENOENT, msg)

            # Update 'volumes' key (old style auth metadata file) to 'subvolumes' key
            # 撤权也兼容旧版集合字段名。
            if 'volumes' in auth_meta:
                auth_meta['subvolumes'] = auth_meta.pop('volumes')

            # 按授权时相同的默认组编码构造查询键。
            group_name = self.group.groupname if self.group.groupname != Group.NO_GROUP_NAME else None
            group_subvol_id = "{0}/{1}".format(group_name, self.subvolname)
            # 身份已无子卷关联时只清理空记录。
            if (auth_meta is None) or (not auth_meta['subvolumes']):
                log.warning("deauthorized called for already-removed auth"
                         "ID '{auth_id}' for subvolume '{subvolume}'".format(
                    auth_id=auth_id, subvolume=self.subvolname
                ))
                # Clean up the auth meta file of an auth ID
                # 删除空身份文件后直接返回。
                self.fs.unlink(self.auth_mdata_mgr._auth_metadata_path(auth_id))
                return

            # 当前子卷已不在关联表时重复撤权无需修改其他条目。
            if group_subvol_id not in auth_meta['subvolumes']:
                log.warning("deauthorized called for already-removed auth"
                         "ID '{auth_id}' for subvolume '{subvolume}'".format(
                    auth_id=auth_id, subvolume=self.subvolname
                ))
                return

            # 存在未完成变更时先按双向记录恢复。
            if auth_meta['dirty']:
                self._recover_auth_meta(auth_id, auth_meta)

            # 在身份和当前条目两层标记撤权尚未完成。
            auth_meta['dirty'] = True
            auth_meta['subvolumes'][group_subvol_id]['dirty'] = True
            # 身份侧先落下更新意图，再进入子卷阶段。
            self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

            # 由内层取得子卷锁并移除相应权限。
            self._deauthorize_subvolume(auth_id)

            # Filter out the volume we're deauthorizing
            # 子卷阶段返回后才删除身份侧关联。
            del auth_meta['subvolumes'][group_subvol_id]

            # Clean up auth meta file
            # 最后一项移除后直接清理身份文件。
            if not auth_meta['subvolumes']:
                self.fs.unlink(self.auth_mdata_mgr._auth_metadata_path(auth_id))
                return

            # 还有其他子卷时清除整体标记并保存剩余关联。
            auth_meta['dirty'] = False
            self.auth_mdata_mgr.auth_metadata_set(auth_id, auth_meta)

    # 在子卷锁内按先标记、再撤权、后删除的顺序收尾。
    def _deauthorize_subvolume(self, auth_id):
        # 外层已持身份锁，此锁保护不同身份共用的子卷授权表。
        with self.auth_mdata_mgr.subvol_metadata_lock(self.group.groupname, self.subvolname):
            # 获锁后再读取，避免使用等待前的旧表。
            subvol_meta = self.auth_mdata_mgr.subvol_metadata_get(self.group.groupname, self.subvolname)

            # 缺少反向条目时直接返回，不再请求集群撤权。
            if (subvol_meta is None) or (auth_id not in subvol_meta['auths']):
                log.warning("deauthorized called for already-removed auth"
                         "ID '{auth_id}' for subvolume '{subvolume}'".format(
                    auth_id=auth_id, subvolume=self.subvolname
                ))
                return

            # 先把此身份标成未完成，授权列表会跳过它。
            subvol_meta['auths'][auth_id]['dirty'] = True
            # 同步标志使中断后仍可识别本次变更。
            self.auth_mdata_mgr.subvol_metadata_set(self.group.groupname, self.subvolname, subvol_meta)

            # 按现有数据路径和池布局请求撤销权限。
            self._deauthorize(auth_id)

            # Remove the auth_id from the metadata *after* removing it
            # from ceph, so that if we crashed here, we would actually
            # recreate the auth ID during recovery (i.e. end up with
            # a consistent state).

            # Filter out the auth we're removing
            # 权限调用返回后从反向表移除此身份。
            del subvol_meta['auths'][auth_id]
            # 保存其他身份的记录，即使集合已空也写回文件。
            self.auth_mdata_mgr.subvol_metadata_set(self.group.groupname, self.subvolname, subvol_meta)

    # 利用仍存在的目录布局识别应撤销的权限对。
    def _deauthorize(self, auth_id):
        """
        The volume must still exist.
        """
        # 沿用授权时的客户端实体格式。
        client_entity = "client.{0}".format(auth_id)
        # 必须在当前数据路径失效前读取布局。
        subvol_path = self.path
        try:
            # 取得对象权限中的池名。
            pool_name = self.fs.getxattr(subvol_path, 'ceph.dir.layout.pool').decode('utf-8')
        # 池查询失败时不猜测要删除的权限。
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        try:
            # 读取池内隔离范围，与授权时的条件一致。
            namespace = self.fs.getxattr(subvol_path, 'ceph.dir.layout.pool_namespace').decode('utf-8')
        # 无命名空间时按池级权限匹配。
        except cephfs.NoData:
            namespace = None

        # The auth_id might have read-only or read-write mount access for the
        # subvolume path.
        # 同时准备只读和读写两种候选级别。
        access_levels = ('r', 'rw')
        # 按当前路径构造两种元数据权限。
        want_mds_caps = ['allow {0} path={1}'.format(access_level, subvol_path.decode('utf-8'))
                         for access_level in access_levels]
        # 按相同顺序构造配对的对象权限。
        want_osd_caps = ['allow {0} pool={1}{2}'.format(
                          access_level, pool_name, " namespace={0}".format(namespace) if namespace else "")
                         for access_level in access_levels]
        # 交给访问接口根据剩余权限更新或移除集群身份。
        deny_access(self.mgr, client_entity, want_mds_caps, want_osd_caps)

    # 返回子卷侧已完成的授权项。
    def authorized_list(self):
        """
        Expose a list of auth IDs that have access to a subvolume.

        return: a list of (auth_id, access_level) tuples, where
                the access_level can be 'r' , or 'rw'.
                None if no auth ID is given access to the subvolume.
        """
        # 只需子卷锁即可稳定读取同一份反向记录。
        with self.auth_mdata_mgr.subvol_metadata_lock(self.group.groupname, self.subvolname):
            # 在锁内读取授权集合，避免与写入交错。
            meta = self.auth_mdata_mgr.subvol_metadata_get(self.group.groupname, self.subvolname)
            auths: List[Dict[str,str]] = []
            # 文件为空或没有身份时返回空列表。
            if not meta or not meta['auths']:
                return auths

            # 每项生成一个身份到访问级别的映射。
            for auth, auth_data in meta['auths'].items():
                # Skip partial auth updates.
                # 排除仍在授权或撤权中的身份。
                if not auth_data['dirty']:
                    auths.append({auth: auth_data['access_level']})

            return auths

    # 按身份和挂载根筛选会话，并行请求各在线元数据服务驱逐。
    def evict(self, volname, auth_id, timeout=30):
        """
        Evict all clients based on the authorization ID and the subvolume path mounted.
        Assumes that the authorization key has been revoked prior to calling this function.

        This operation can throw an exception if the mon cluster is unresponsive, or
        any individual MDS daemon is unresponsive for longer than the timeout passed in.
        """

        # 以认证名限定客户端范围。
        client_spec = ["auth_name={0}".format(auth_id), ]
        # 再加实际挂载根条件，区分同一身份挂载的不同子卷。
        client_spec.append("client_metadata.root={0}".
                           format(self.path.decode('utf-8')))

        log.info("evict clients with {0}".format(', '.join(client_spec)))

        # 从管理器的文件系统映射取得指定卷的元数据服务分布。
        mds_map = get_mds_map(self.mgr, volname)
        # 找不到对应卷的映射就无法确定驱逐目标。
        if not mds_map:
            raise VolumeException(-errno.ENOENT, "mdsmap for volume {0} not found".format(volname))

        # 用 MDS rank 关联本次观察到的守护进程全局编号。
        up = {}
        # 只为映射中已分配给守护进程的 rank 创建任务。
        for name, gid in mds_map['up'].items():
            # Quirk of the MDSMap JSON dump: keys in the up dict are like "mds_0"
            # 核对映射键前缀后截取数字形式的 rank。
            assert name.startswith("mds_")
            up[int(name[4:])] = gid

        # For all MDS ranks held by a daemon
        # Do the parallelism in python instead of using "tell mds.*", because
        # the latter doesn't give us per-mds output
        # 保存全部线程，以便等待后逐一检查结果。
        threads = []
        # 每个 MDS rank 独立等待就绪并发送驱逐命令。
        for rank, gid in up.items():
            # 超时参数以秒计，用于等待就绪，线程会复查 rank 是否已换到其他守护进程。
            thread = RankEvicter(self.mgr, self.fs, client_spec, volname, rank, gid, mds_map, timeout)
            # 先启动全部驱逐任务，让各线程并行等待。
            thread.start()
            threads.append(thread)

        # 逐一等待线程退出，此处没有另设整体超时。
        for t in threads:
            t.join()

        log.info("evict: joined all")

        # 所有线程结束后再检查是否有失败。
        for t in threads:
            # 首个失败会携带对应的 rank、守护进程编号和异常上报。
            if not t.success:
                msg = ("Failed to evict client with {0} from mds {1}/{2}: {3}".
                       format(', '.join(client_spec), t.rank, t.gid, t.exception)
                      )
                log.error(msg)
                # 已成功的驱逐不会因其他线程失败而撤销。
                raise EvictionError(msg)

    # 从失败详情节读取后台保存的错误号和描述。
    def _get_clone_failure(self):
        # 两个字段都读到后才返回完整详情。
        clone_failure = {
            'errno'     : self.metadata_mgr.get_option(MetadataManager.CLONE_FAILURE_SECTION, MetadataManager.CLONE_FAILURE_META_KEY_ERRNO),
            'error_msg' : self.metadata_mgr.get_option(MetadataManager.CLONE_FAILURE_SECTION, MetadataManager.CLONE_FAILURE_META_KEY_ERROR_MSG),
        }
        return clone_failure

    # 按类型和阶段组合克隆状态查询结果。
    @property
    def status(self):
        # 先还原状态枚举供状态机判断。
        state = SubvolumeStates.from_value(self.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_STATE))
        # 类型决定是否需要附带克隆专有字段。
        subvolume_type = self.subvol_type
        # 所有结果至少包含当前状态的持久化文本。
        subvolume_status = {'state' : state.value}

        # 只有克隆目标才追加来源与失败信息。
        if subvolume_type == SubvolumeTypes.TYPE_CLONE:
            # 尚未成功完成时返回来源，便于定位关联快照。
            if not SubvolumeOpSm.is_complete_state(state):
                subvolume_status["source"] = self._get_clone_source()
            # 失败和取消都尝试读取详细原因。
            if SubvolumeOpSm.is_failed_state(state):
                try:
                    # 将已保存的错误号和消息一起附加。
                    subvolume_status["failure"] = self._get_clone_failure()
                # 旧配置缺少详情时仍可返回状态和来源。
                except MetadataMgrException:
                    pass

        return subvolume_status

    # 读状态沿用基类的全局字段解析方式。
    @property
    def state(self):
        return super(SubvolumeV1, self).state

    # 接收下一状态和是否立即写回的二元组。
    @state.setter
    def state(self, val):
        # 第一项取枚举的文本值用于持久化。
        state = val[0].value
        # 第二项决定此次更新是否立即对后续打开可见。
        flush = val[1]
        # 先更新本实例的配置缓存。
        self.metadata_mgr.update_global_section(MetadataManager.GLOBAL_META_KEY_STATE, state)
        # 后台克隆线程要求立即写回，随后才进入下一阶段。
        if flush:
            self.metadata_mgr.flush()

    # 第一版只能在没有本地快照时整体移除。
    def remove(self, retainsnaps=False):
        # 即使当前没有快照也不接受保留选项。
        if retainsnaps:
            raise VolumeException(-errno.EINVAL, "subvolume '{0}' does not support snapshot retention on delete".format(self.subvolname))
        # 仍有本地快照时拒绝移动承载快照的数据目录。
        if self.list_snapshots():
            raise VolumeException(-errno.ENOTEMPTY, "subvolume '{0}' has snapshots".format(self.subvolname))
        # 将基础目录移入卷回收站，实际清理由后台完成。
        self.trash_base_dir()

    # 仅调整实际数据目录上的字节配额。
    def resize(self, newsize, noshrink):
        subvol_path = self.path
        # 将禁止低于已用量的选项传入共用调整流程。
        return self._resize(subvol_path, newsize, noshrink)

    # 创建前排除与同组快照重名的情况。
    def create_snapshot(self, snapname):
        try:
            # 从组目录拼接同名快照路径，独立于子卷版本。
            group_snapshot_path = os.path.join(self.group.path,
                                               self.vol_spec.snapshot_dir_prefix.encode('utf-8'),
                                               snapname.encode('utf-8'))
            # 探测该组是否已使用这个快照名。
            self.fs.stat(group_snapshot_path)
        except cephfs.Error as e:
            # 仅明确不存在时才继续创建子卷快照。
            if e.args[0] == errno.ENOENT:
                # 由具体版本决定快照目录所在层级。
                snappath = self.snapshot_path(snapname)
                # 调用快照接口创建目标目录项。
                mksnap(self.fs, snappath)
            else:
                # 其他探测失败不能推断名称可用。
                raise VolumeException(-e.args[0], e.args[1])
        else:
            # 组快照已存在时拒绝重名请求。
            raise VolumeException(-errno.EINVAL, "subvolumegroup and subvolume snapshot name can't be same")

    # 检查源快照是否仍被任意克隆跟踪项引用。
    def has_pending_clones(self, snapname):
        try:
            # 以快照名匹配跟踪表的值，一个快照可被多个编号引用。
            return self.metadata_mgr.section_has_item('clone snaps', snapname)
        except MetadataMgrException as me:
            # 从未建立跟踪节时视为无引用。
            if me.errno == -errno.ENOENT:
                return False
            # 其他元数据错误继续上抛，不能放行删除。
            raise

    # 查询待处理克隆时尝试清除目标已消失的索引链接。
    def remove_non_existent_pending_clones(self, path, link_path, track_id):
        try:
            # 检查链接指向的目标路径本身。
            self.fs.lstat(link_path)
        except cephfs.Error as e:
            # 只有明确缺失才尝试清理，其他探测错误在此不触发删除。
            if e.args[0] == errno.ENOENT:
                try:
                    log.info(f"Cleaning up dangling symlink for the clone: {path}")
                    # 先移除卷级索引中的悬空链接。
                    self.fs.unlink(path)
                    # 再删除源配置中对应的快照引用。
                    self._remove_snap_clone(track_id)
                # 两步清理失败仅作记录，不中断其余克隆的查询。
                except (cephfs.Error, MetadataMgrException) as e:
                    log.warning(f'Removing of dangling symlink for the clone {path}'
                                f' failed with the exception:"{e}"')
                    pass
    
    # 从源配置和卷级克隆索引汇总等待中的目标。
    def get_pending_clones(self, snapname):
        # 默认没有待处理目标，最后按成功解析的列表修正。
        pending_clones_info: Dict[str, Any] = {"has_pending_clones": "no"}
        # 保存同一快照对应的所有跟踪编号。
        pending_track_id_list = []
        # 已解析目标单独收集，缺失链接另行计数。
        pending_clone_list = []
        # 卷级索引目录由下方打开索引后填入。
        index_path = ""
        # 统计读取链接时已找不到的条目。
        orphan_clones_count = 0

        try:
            # 先按快照名判断是否有必要访问卷级索引。
            if self.has_pending_clones(snapname):
                # 枚举所有匹配的跟踪键，避免遗漏并发克隆目标。
                pending_track_id_list = self.metadata_mgr.filter_keys('clone snaps', snapname)
            else:
                # 无引用时直接返回缺省结果。
                return pending_clones_info
        except MetadataMgrException as me:
            # 除缺失外的元数据错误会中止查询。
            if me.errno != -errno.ENOENT:
                raise VolumeException(-me.args[0], me.args[1])

        try:
            # 只需打开一次索引取得共享目录路径。
            with open_clone_index(self.fs, self.vol_spec) as index:
                index_path = index.path.decode('utf-8')
        except IndexException as e:
            log.warning("failed to open clone index '{0}' for snapshot '{1}'".format(e, snapname))
            # 无法打开索引时返回错误，避免把查询失败当作无任务。
            raise VolumeException(-errno.EINVAL, "failed to open clone index")

        # 每个跟踪编号对应一个指向目标基础目录的符号链接。
        for track_id in pending_track_id_list:
            try:
                # 由索引目录和跟踪编号组成链接路径。
                t_path = os.path.join(index_path, track_id)
                # 最多读取 4096 字节的目标路径。
                link_path = self.fs.readlink(t_path, 4096)
                # 清理函数没有返回过滤标志，后面仍会解析已读到的路径。
                self.remove_non_existent_pending_clones(t_path, link_path, track_id)
            except cephfs.Error as e:
                # 除链接缺失外的读取错误立即上报。
                if e.errno != errno.ENOENT:
                    raise VolumeException(-e.args[0], e.args[1])
                else:
                    try:
                        # If clone is completed between 'filter_keys' and readlink(track_id_path) call
                        # then readlink will fail with error ENOENT (2). Hence we double check whether
                        # track_id exists in .meta file or not.
                        # Edge case scenario.
                        # If track_id for clone exist but path /volumes/_index/clone/{track_id} not found
                        # then clone is orphan.
                        # 此处分支直接累计缺失项，未再次读取配置排除刚完成的任务。
                        orphan_clones_count += 1
                        # 跳过缺失链接，继续检查剩余目标。
                        continue
                    except MetadataMgrException as me:
                        if me.errno != -errno.ENOENT:
                            raise VolumeException(-me.args[0], me.args[1])

            # 从链接目标末两级目录还原组名和子卷名。
            path = Path(link_path.decode('utf-8'))
            clone_name = os.path.basename(link_path).decode('utf-8')
            group_name = os.path.basename(path.parent.absolute())
            # 每个目标至少包含子卷名。
            details = {"name": clone_name}
            # 默认组省略可选的目标组字段。
            if group_name != Group.NO_GROUP_NAME:
                details["target_group"] = group_name
            # 追加当前链接解析出的目标信息。
            pending_clone_list.append(details)

        # 仅有可列举目标时才设置肯定标志并附带列表。
        if len(pending_clone_list) != 0:
            pending_clones_info["has_pending_clones"] = "yes"
            pending_clones_info["pending_clones"] = pending_clone_list
        else:
            pending_clones_info["has_pending_clones"] = "no"

        # 缺失链接单列计数，可能与空目标列表同时出现。
        if orphan_clones_count > 0:
            pending_clones_info["orphan_clones_count"] = orphan_clones_count

        return pending_clones_info

    # 删除源快照前先检查克隆引用，再处理快照配置节。
    def remove_snapshot(self, snapname, force=False):
        # 强制请求也不能越过未完成克隆的引用检查。
        if self.has_pending_clones(snapname):
            raise VolumeException(-errno.EAGAIN, "snapshot '{0}' has pending clones".format(snapname))
        # 根据当前版本的快照根定位待删快照。
        snappath = self.snapshot_path(snapname)
        try:
            # 先移除快照专属用户元数据节。
            self.metadata_mgr.remove_section(self.get_snap_section_name(snapname))
            # 配置先于快照删除发布，后续删除失败不会恢复该节。
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            # 强制模式允许在配置清理失败后继续移除快照。
            if force:
                log.info(f"Allowing snapshot removal on failure of it's metadata removal with force on "
                         f"snap={snapname} subvol={self.subvol_name} group={self.group_name} reason={me.args[1]}, "
                         f"errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
                pass
            else:
                log.error(f"Failed to remove snapshot metadata on snap={snapname} subvol={self.subvol_name} "
                          f"group={self.group_name} reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
                # 普通模式保留快照并提示稍后重试。
                raise VolumeException(-errno.EAGAIN,
                                      f"failed to remove snapshot metadata on snap={snapname} reason={me.args[0]} {me.args[1]}")
        # 最后才请求文件系统移除快照本身。
        rmsnap(self.fs, snappath)

    # 查询快照创建时间、布局、配额及克隆引用。
    def snapshot_info(self, snapname):
        # 排除从上层继承的快照名。
        if is_inherited_snap(snapname):
            raise VolumeException(-errno.EINVAL,
                                  "snapshot name '{0}' is invalid".format(snapname))
        # 按版本定位拍摄时的数据目录，第二版可能指向重建前的 UUID。
        snappath = self.snapshot_data_path(snapname)
        snap_info = {}
        # 未读取到配额时沿用无限制的零值。
        nsize = 0
        try:
            # 将返回字段映射到快照时间和目录池属性。
            snap_attrs = {'created_at':'ceph.snap.btime',
                          'data_pool':'ceph.dir.layout.pool'}
            # 每个属性从快照内的数据路径读取。
            for key, val in snap_attrs.items():
                snap_info[key] = self.fs.getxattr(snappath, val)
            # 另查当前克隆索引，补充仍依赖该快照的目标。
            pending_clones_info = self.get_pending_clones(snapname)
            # 将秒级时间戳转换成日期时间文本。
            info_dict = {'created_at': str(datetime.fromtimestamp(float(snap_info['created_at']))),
                    'data_pool': snap_info['data_pool'].decode('utf-8')}

            try:
                # 读取快照时的字节上限。
                nsize = int(self.fs.getxattr(snappath,
                                                'ceph.quota.max_bytes'
                                                ).decode('utf-8'))
            # 没有配额属性时保持初始零值。
            except cephfs.NoData:
                pass
            # 零配额展示为无限制。
            info_dict.update({'bytes_quota': "infinite" if nsize == 0 else nsize})
            # 合并克隆列表和可能存在的缺失链接计数。
            info_dict.update(pending_clones_info)
            return info_dict
        except cephfs.Error as e:
            # 快照路径消失时以请求的快照名报告缺失。
            if e.errno == errno.ENOENT:
                raise VolumeException(-errno.ENOENT,
                                      "snapshot '{0}' does not exist".format(snapname))
            raise VolumeException(-e.args[0], e.args[1])

    # 枚举该子卷自身创建的快照。
    def list_snapshots(self):
        try:
            # 通过版本重载选择数据目录或基础目录下的快照根。
            dirpath = self.snapshot_base_path()
            # 过滤继承快照，避免把组快照算入本地删除限制。
            return listsnaps(self.fs, self.vol_spec, dirpath, filter_inherited_snaps=True)
        except VolumeException as ve:
            # 快照目录缺失按空列表返回，其他异常保留。
            if ve.errno == -errno.ENOENT:
                return []
            raise

    # 打开已有子卷时清除文件系统中已消失快照的用户配置。
    def clean_stale_snapshot_metadata(self):
        """ Clean up stale snapshot metadata """
        # 没有快照元数据节时跳过目录访问。
        if self.metadata_mgr.has_snap_metadata_section():
            # 一次列出当前布局可见的本地快照。
            snap_list = self.list_snapshots()
            # 另取配置中保存过用户数据的快照名。
            snaps_with_metadata_list = self.metadata_mgr.list_snaps_with_metadata()
            # 逐个核对配置中的名称，保留仍存在的快照节。
            for snap_with_metadata in snaps_with_metadata_list:
                # 文件系统列表使用字节名，比较前先编码。
                if snap_with_metadata.encode('utf-8') not in snap_list:
                    try:
                        # 只删除失效快照对应的配置节。
                        self.metadata_mgr.remove_section(self.get_snap_section_name(snap_with_metadata))
                        # 每清一节即写回，先前成功的清理不依赖后续结果。
                        self.metadata_mgr.flush()
                    # 记录清理失败并继续，不阻止本次打开。
                    except MetadataMgrException as me:
                        log.error(f"Failed to remove stale snap metadata on snap={snap_with_metadata} "
                                  f"subvol={self.subvol_name} group={self.group_name} reason={me.args[1]}, "
                                  f"errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
                        pass

    # 在源子卷配置中登记跟踪编号到快照名的映射。
    def _add_snap_clone(self, track_id, snapname):
        # 首次挂接克隆时创建引用节。
        self.metadata_mgr.add_section("clone snaps")
        # 以编号为键允许同一源快照挂接多个目标。
        self.metadata_mgr.update_section("clone snaps", track_id, snapname)
        # 发布后删除路径可以查到该引用。
        self.metadata_mgr.flush()

    # 按跟踪编号解除单个克隆对源快照的引用。
    def _remove_snap_clone(self, track_id):
        # 保留指向同一快照的其他跟踪项。
        self.metadata_mgr.remove_option("clone snaps", track_id)
        # 写回时最后一个键被移除的空节也会清掉。
        self.metadata_mgr.flush()

    # 在调用者排队前建立目标索引和源快照引用。
    def attach_snapshot(self, snapname, tgt_subvolume):
        # 挂接前再确认快照仍可列举。
        if not snapname.encode('utf-8') in self.list_snapshots():
            raise VolumeException(-errno.ENOENT, "snapshot '{0}' does not exist".format(snapname))
        try:
            # 按需准备卷级克隆索引。
            create_clone_index(self.fs, self.vol_spec)
            # 打开索引以便登记工作线程可发现的目标。
            with open_clone_index(self.fs, self.vol_spec) as index:
                # 建立指向目标基础目录的链接，取得唯一跟踪编号。
                track_idx = index.track(tgt_subvolume.base_path)
                # 用同一编号记录来源，成功后调用方才通知克隆队列。
                self._add_snap_clone(track_idx, snapname)
        # 两处记录分步写入，后一步失败时此处没有撤销已建链接。
        except (IndexException, MetadataMgrException) as e:
            log.warning("error creating clone index: {0}".format(e))
            raise VolumeException(-errno.EINVAL, "error cloning subvolume")

    # 克隆成功、失败或取消后按编号解除两处跟踪。
    def detach_snapshot(self, snapname, track_id):
        try:
            # 重新打开目标所在卷的克隆索引。
            with open_clone_index(self.fs, self.vol_spec) as index:
                # 先移除供后台取任务的索引链接。
                index.untrack(track_id)
                # 再释放源快照引用，最后一个引用消失后才允许删除。
                self._remove_snap_clone(track_id)
        # 任一步失败均报告解除关联失败，已移除的链接不会在这里重建。
        except (IndexException, MetadataMgrException) as e:
            log.warning("error delining snapshot from clone: {0}".format(e))
            raise VolumeException(-errno.EINVAL, "error delinking snapshot from clone")
