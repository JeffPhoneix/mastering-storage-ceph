import errno
import hashlib
import json
import logging
import re
import threading
from contextlib import contextmanager
from typing import (
    List,
    Any,
    Dict,
    Iterator,
    Optional,
    TYPE_CHECKING,
    TypeVar,
    Callable,
    Set,
    Tuple,
    cast)
from os.path import normpath
from ceph.fs.earmarking import EarmarkTopScope
from ceph.fs.enctag import CephFSVolumeEncryptionTag, EncryptionTagException
import cephfs

from mgr_util import CephFSEarmarkResolver, open_filesystem
from rados import ObjectNotFound

from object_format import ErrorResponse
from mgr_module import NFS_POOL_NAME as POOL_NAME, NFS_GANESHA_SUPPORTED_FSALS

from .ganesha_conf import (
    CephFSFSAL,
    CephUsers,
    CephUser,
    Export,
    GaneshaConfParser,
    RGWFSAL,
    format_block)
from .qos_conf import QOS, QOSBandwidthControl, QOSOpsControl, QOSParams
from .export_utils import (
    export_qos_bw_checks,
    export_dict_qos_bw_ops_checks,
    export_qos_ops_checks,
    get_cluster_qos_config)
from .exception import NFSException, NFSInvalidOperation, FSNotFound, NFSObjectNotFound
from .utils import (
    EXPORT_PREFIX,
    NonFatalError,
    export_obj_name,
    conf_obj_name,
    ceph_users_obj_name,
    available_clusters,
    check_fs,
    get_nfs_spec_for_cluster,
    restart_nfs_service,
    cephfs_client_for_mgr,
    cephfs_path_is_dir,
    normalize_auth_entity)
from .rados_utils import NFSRados

if TYPE_CHECKING:
    from nfs.module import Module

FuncT = TypeVar('FuncT', bound=Callable)

log = logging.getLogger(__name__)


# 将可用集群标识去重，供导出缓存初始化和存在性检查使用。
def known_cluster_ids(mgr: 'Module') -> Set[str]:
    """Return the set of known cluster IDs."""
    return set(available_clusters(mgr))


# 识别已加载配置中的根挂载，兼容旧配置省略挂载路径的情况。
def is_root_cmount(cmount_path: Optional[str]) -> bool:
    """An unset cmount_path means the default of /, which is what pools use."""
    return not cmount_path or cmount_path == "/"


# 统一导出路径及伪路径的表示，减少同一路径的不同拼写。
def normalize_path(path: str) -> str:
    # 空串保持原值，避免被路径规范化转换为当前目录。
    if path:
        path = normpath(path.strip())
        # 将规范化后仍保留的双前导斜杠折叠为单个根分隔符。
        if path[:2] == "//":
            path = path[1:]
    return path


# 在创建导出前确认 CephFS 目标为目录，并转换底层错误码。
def validate_cephfs_path(mgr: 'Module', fs_name: str, path: str) -> None:
    try:
        # 通过不跟随末级符号链接的属性查询检查目录类型。
        cephfs_path_is_dir(mgr, fs_name, path)
    # 路径存在但类型错误时返回目录类型错误。
    except NotADirectoryError:
        raise NFSException(f"path {path} is not a dir", -errno.ENOTDIR)
    # 缺失路径与非目录分别报告，便于调用方判断失败原因。
    except cephfs.ObjectNotFound:
        raise NFSObjectNotFound(f"path {path} does not exist")
    except cephfs.Error as e:
        # 保留底层消息并把正的文件系统错误号转为负值。
        raise NFSException(e.args[1], -e.args[0])


# 读取导出目录的加密标签，供后续比对外部密钥标识。
def get_enctag_from_path(mgr: 'Module', fs_name: str, path: str) -> Optional[str]:
    """
    Retrieve the encryption tag (enctag) from a CephFS path.
    """
    try:
        # 复用当前 mgr 的文件系统客户端，在上下文内取得目标文件系统句柄。
        cephfs_client = cephfs_client_for_mgr(mgr)
        with open_filesystem(cephfs_client, fs_name) as fs_handle:
            # 标签查询针对实际目录，不能用客户端看到的伪路径替代。
            fs_enctag = CephFSVolumeEncryptionTag(fs_handle, path)
            enctag = fs_enctag.get_tag()
            # 将未设置标签统一表示为空串。
            return enctag if enctag else ""
    except EncryptionTagException as e:
        log.warning("Failed to get enctag for path %s: %s", path, e)
        # 属性不存在与读取失败分开处理，前者交给密钥校验决定是否允许。
        if e.errno == -errno.ENODATA:
            return ""
        # 其他标签异常保留原错误码，避免被误认作未加密。
        raise NFSException(f"Failed to get enctag for path {path}: {e.error_str}", e.errno)
    except Exception as e:
        log.exception("Unexpected error getting enctag for path %s: %s", path, e)
        # 无法分类的访问异常统一向上报告输入输出错误。
        raise NFSException(f"Failed to get enctag for path {path}: {e}", -errno.EIO)


# 把挂载路径编码成元数据服务器可解析的权限路径。
def _mds_cap_path(path: str) -> str:
    """Write a path the way an MDS cap can carry it.

    MDSAuthCaps only accepts [a-zA-Z0-9_./-] in an unquoted path, and any
    directory can now end up in a cap as an export's own cmount_path, so a
    name with a space or the like has to be quoted. Paths that parse unquoted
    are left as they are, so existing users keep the caps they hold.

    A quoted path ends at the first quote and there is no escape for one, so
    a path holding a quote cannot be written at all: quoting it anyway would
    end the cap early and let the rest of the name be read as further grants.
    """
    # 允许直接表示的路径保留原写法，便于复用已有授权。
    if re.fullmatch(r'[a-zA-Z0-9_./-]+', path):
        return path
    # 双引号不能在该语法内转义，必须在提交权限前拒绝。
    if '"' in path:
        raise NFSInvalidOperation(
            f"Invalid path: '{path}'. A path a CephFS client is mounted on "
            "cannot contain a double quote, as its MDS caps cannot express one."
        )
    # 其余路径整体加引号，使含空格的目录仍作为一个参数。
    return '"{}"'.format(path)


# 按完整目录层级判断现有客户端能否访问新导出路径。
def _cmount_path_covers(cmount_path: str, path: str) -> bool:
    """Whether a client mounted at cmount_path can serve path.

    The export has to be the mount itself or sit below it, at a directory
    boundary: a client mounted at /team cannot serve the sibling /team2.
    """
    # 根挂载去掉尾斜杠再补分隔符后仍能覆盖绝对路径。
    return path == cmount_path or path.startswith(cmount_path.rstrip('/') + '/')


# 拒绝位于挂载根之外的路径，避免生成无法访问目标的客户端配置。
def _validate_cmount_path(cmount_path: str, path: str) -> None:
    if not _cmount_path_covers(cmount_path, path):
        raise ValueError(
            f"Invalid cmount_path: '{cmount_path}'. The path '{path}' is not within the mount path. "
            f"Please ensure that the cmount_path includes the specified path '{path}'. "
            "It is allowed to be any complete path hierarchy between / and the EXPORT {path}."
        )


# 将逐项应用结果转换为 mgr 响应所需的明细、状态和返回码。
class AppliedExportResults:
    """Gathers the results of multiple changed exports.
    Returned by apply_export.
    """

    # 每次批量应用独立累计成功、警告和失败。
    def __init__(self) -> None:
        # 按输入处理顺序保留可序列化的变更明细。
        self.changes: List[Dict[str, str]] = []
        # 只有错误项会使整批命令返回失败。
        self.has_error = False
        # 异常对象另存，便于单项失败时提取具体错误码。
        self.exceptions: List[Exception] = []
        # 失败位置保存为以逗号分隔的文本，索引从一开始。
        self.faulty_export_block_indices = ""
        # 错误条数与索引文本的字符数分别维护。
        self.num_errors = 0
        # 没有失败时状态消息保持为空。
        self.status = ""

    # 分离错误项中的内部异常和索引，再将对外字段追加到明细。
    def append(self, value: Dict[str, Any]) -> None:
        # 需要手动重启的警告不会增加错误计数。
        if value.get("state", "") == "error":
            self.num_errors += 1
            # If there is an error then there must be an exception in the dict.
            # 取走不能直接序列化的异常，保留原有消息。
            self.exceptions.append(value.pop("exception"))
            # Index is for indicating at which export block in the conf/json
            # file did the export creation/update failed.
            # 首个位置直接写入，后续位置带分隔符追加。
            if len(self.faulty_export_block_indices) == 0:
                self.faulty_export_block_indices = str(value.pop("index"))
            else:
                self.faulty_export_block_indices += f", {value.pop('index')}"
            self.has_error = True
        # 成功、警告和错误都保留对应的逐项结果。
        self.changes.append(value)

    # 为响应格式化器提供剔除异常对象后的结果列表。
    def to_simplified(self) -> List[Dict[str, str]]:
        return self.changes

    # 根据失败个数和异常类型选取整批命令的返回码。
    def mgr_return_value(self) -> int:
        if self.has_error:
            # 只有单个失败时才有唯一的业务错误码可沿用。
            if len(self.exceptions) == 1:
                ex = self.exceptions[0]
                # NFS 业务异常直接携带命令所需的负错误号。
                if isinstance(ex, NFSException):
                    return ex.errno
                # Some non-nfs exception occurred, this can be anything
                # therefore return EAGAIN as a generalised errno.
                return -errno.EAGAIN
            # There are multiple failures so returning EIO as a generalised
            # errno.
            # 多项失败统一报输入输出错误，具体原因留在明细中。
            return -errno.EIO
        # 全部成功或只有警告时返回零。
        return 0

    # 生成命令状态文本，补充失败块在输入中的位置。
    def mgr_status_value(self) -> str:
        if self.has_error:
            # 此处判断索引文本长度，单个两位数索引也会进入汇总分支。
            if len(self.faulty_export_block_indices) == 1:
                self.status = f"{str(self.exceptions[0])} for export block" \
                              f" at index {self.faulty_export_block_indices}"
            # 汇总消息中的失败数量取独立计数器。
            elif len(self.faulty_export_block_indices) > 1:
                self.status = f"{self.num_errors} export blocks (at index" \
                              f" {self.faulty_export_block_indices}) failed" \
                              " to be created/updated"
        return self.status


# 管理每个集群的导出缓存、配置对象和后端访问身份。
class ExportMgr:
    # 接受可选的初始导出表，缺省时延迟读取配置池。
    def __init__(
            self,
            mgr: 'Module',
            export_ls: Optional[Dict[str, List[Export]]] = None
    ) -> None:
        # 保存模块实例以调用监视器、编排器及文件系统接口。
        self.mgr = mgr
        # 所有集群共用配置池，通过命名空间区分。
        self.rados_pool = POOL_NAME
        # 空值表示尚未加载，空字典则表示已有缓存。
        self._exports: Optional[Dict[str, List[Export]]] = export_ls
        # 命令入口在管理器实例上设置通知开关，该值不控制服务重启。
        self.skip_notify_nfs_server = False
        # One lock per cluster, created on demand, see _ceph_users_locked().
        # 每个集群标识对应一把进程内可重入锁，供用户表修改路径共用。
        self._ceph_users_locks: Dict[str, Any] = {}
        # 注册表锁只保护集群锁的查找与创建，不跨越存储操作。
        self._ceph_users_locks_guard = threading.Lock()

    # 根据目标服务的协议开关生成未显式指定协议时的默认列表。
    def _get_cluster_protocols(self, cluster_id: str) -> List[int]:
        """Get the list of supported NFS protocols for a cluster.
        """
        try:
            import orchestrator
            from ceph.deployment.service_spec import NFSServiceSpec

            # 按完整服务名查询规格，先检查编排错误再遍历结果。
            completion = self.mgr.describe_service(service_type='nfs', service_name=f'nfs.{cluster_id}')
            services = orchestrator.raise_if_exception(completion)
            for service in services:
                # 采用第一个有规格的服务，只有明确开启时才加入第三版协议。
                if service.spec:
                    spec = cast(NFSServiceSpec, service.spec)
                    if getattr(spec, 'enable_nfsv3', False):
                        return [3, 4]
                    return [4]
        except Exception as e:
            log.debug(f"Failed to get cluster protocols for {cluster_id}: {e}, defaulting to v4 only")
        # 查询异常或没有可用规格时只选第四版。
        return [4]

    # 首次访问或缓存失效后，从各集群命名空间重建导出表。
    @property
    def exports(self) -> Dict[str, List[Export]]:
        # 已初始化的字典直接复用，不会自动逐次检查 RADOS 变更。
        if self._exports is None:
            self._exports = {}
            log.info("Begin export parsing")
            # 每个已知集群独立扫描一次，键为服务标识。
            for cluster_id in known_cluster_ids(self.mgr):
                self._exports[cluster_id] = self._read_raw_config(cluster_id)
                log.info("Exports parsed successfully %s", self._exports.items())
        return self._exports

    # 在指定集群缓存内按客户端看到的伪路径精确查找。
    def _fetch_export(
            self,
            cluster_id: str,
            pseudo_path: str
    ) -> Optional[Export]:
        try:
            # 同一路径只返回第一个匹配的导出对象。
            for ex in self.exports[cluster_id]:
                if ex.pseudo == pseudo_path:
                    return ex
            return None
        # 集群没有缓存项与遍历无匹配都返回空值。
        except KeyError:
            log.info('no exports for cluster %s', cluster_id)
            return None

    # 在单个集群范围内按数字标识查找缓存对象。
    def _fetch_export_id(
            self,
            cluster_id: str,
            export_id: int
    ) -> Optional[Export]:
        try:
            # 导出编号只在所属集群内比较。
            for ex in self.exports[cluster_id]:
                if ex.export_id == export_id:
                    return ex
            return None
        # 未缓存该集群时不额外发起按编号的对象读取。
        except KeyError:
            log.info(f'no exports for cluster {cluster_id}')
            return None

    # 根据后端类型决定是否可以撤销导出身份。
    def _delete_export_user(self, export: Export) -> None:
        # CephFS 调用方需先确认同一挂载没有其他导出使用。
        if isinstance(export.fsal, CephFSFSAL):
            assert export.fsal.user_id
            # 通过监视器删除完整客户端实体，命令失败即向上传播。
            self.mgr.check_mon_command({
                'prefix': 'auth rm',
                'entity': 'client.{}'.format(export.fsal.user_id),
            })
            log.info("Deleted export user %s", export.fsal.user_id)
        # RGW 使用现有账号，删除导出不删除桶所有者。
        elif isinstance(export.fsal, RGWFSAL):
            # do nothing; we're using the bucket owner creds.
            pass

    # 为 RGW 导出取得已有用户的访问凭据。
    def _create_rgw_export_user(self, export: Export) -> None:
        rgwfsal = cast(RGWFSAL, export.fsal)
        # 未明确指定用户时先按桶名查询所有者。
        if not rgwfsal.user_id:
            assert export.path
            ret, out, err = self.mgr.tool_exec(
                ['radosgw-admin', 'bucket', 'stats', '--bucket', export.path]
            )
            # 桶查询失败时不能继续用空用户查找凭据。
            if ret:
                raise NFSException(f'Failed to fetch owner for bucket {export.path}')
            j = json.loads(out)
            # 从桶统计结果提取所有者并写回后端配置。
            owner = j.get('owner', '')
            rgwfsal.user_id = owner
        assert rgwfsal.user_id
        # 直接指定和从桶推导的用户都按用户标识读取信息。
        ret, out, err = self.mgr.tool_exec([
            'radosgw-admin', 'user', 'info', '--uid', rgwfsal.user_id
        ])
        # 查询失败时中止导出保存。
        if ret:
            raise NFSException(
                f'Failed to fetch key for bucket {export.path} owner {rgwfsal.user_id}'
            )
        j = json.loads(out)

        # FIXME: make this more tolerate of unexpected output?
        # 使用返回的首对访问密钥填充同一个 RGW 后端。
        rgwfsal.access_key_id = j['keys'][0]['access_key']
        rgwfsal.secret_access_key = j['keys'][0]['secret_key']
        log.debug("Successfully fetched user %s for RGW path %s", rgwfsal.user_id, export.path)

    # 根据集群、文件系统和实际挂载点获取可复用的 CephFS 身份。
    def _ensure_cephfs_export_user(self, export: Export) -> None:
        fsal = cast(CephFSFSAL, export.fsal)
        assert fsal.fs_name
        assert fsal.cmount_path

        # 伪路径不参与身份命名，因此同一挂载点的导出可以共享用户。
        fsal.user_id = f"nfs.{get_user_id(export.cluster_id, fsal.fs_name, fsal.cmount_path)}"
        # 读取或建立受挂载路径限制的授权，将返回密钥放入后端块。
        fsal.cephx_key = self._create_user_key(
            export.cluster_id, fsal.user_id, fsal.cmount_path, fsal.fs_name
        )
        log.debug(f"Established user {fsal.user_id} for cephfs {fsal.fs_name}")

    # 从已取得的服务规格读取每个文件系统的目标客户端数。
    @staticmethod
    def _clients_per_pool_of_spec(spec: Optional[Any]) -> Optional[int]:
        """Client pool size an already fetched cluster spec asks for, if any."""
        # 无规格时不能据此启用池模式。
        if spec is None:
            return None
        n = getattr(spec, 'clients_per_pool', None)
        # 至少两个客户端才按池模式管理。
        if n is None or n < 2:
            return None
        return int(n)

    # 未持有规格的路径通过编排器查询目标池大小。
    def _get_cephfs_clients_per_pool(self, cluster_id: str) -> Optional[int]:
        """Same, for callers that have no spec at hand. Costs an orch call."""
        return self._clients_per_pool_of_spec(
            get_nfs_spec_for_cluster(self.mgr, cluster_id))

    # 只有根挂载且当前规格启用客户端池时才按池模式展示。
    def _uses_cephfs_client_pool(self, cluster_id: str, cmount_path: Optional[str]) -> bool:
        # 子目录挂载使用自己的路径授权，无需查询池大小。
        if not is_root_cmount(cmount_path):
            return False
        return self._get_cephfs_clients_per_pool(cluster_id) is not None

    # 按现存用户表判断回收时需要处理哪个文件系统的池。
    def _pool_fs_of_export(self, cluster_id: str, fsal: CephFSFSAL) -> Optional[str]:
        """The filesystem whose client pool this export use"""
        # 非根挂载或缺少文件系统名时无法关联共享池。
        if not fsal.fs_name or not is_root_cmount(fsal.cmount_path):
            return None
        # 即使当前规格不再启用池，也要检查已保存的池用户。
        ceph_users = self._read_ceph_users(cluster_id)
        # 只有该文件系统确有用户记录才进入池清理路径。
        if not ceph_users or not ceph_users.users_for_fs(fsal.fs_name):
            return None
        return fsal.fs_name

    # 为导出选择共享池的首个身份或按挂载点分配的身份。
    def _setup_cephfs_export_credentials(
            self,
            export: Export,
            clients_per_pool: Optional[int],
    ) -> None:
        """Give the export its CephX identity.

        ``clients_per_pool`` is the size the cluster spec asks for, already
        resolved by the caller, so creating an export does not fetch the spec
        again here.
        """
        fsal = cast(CephFSFSAL, export.fsal)
        # 规格启用客户端池且挂载在根目录时才准备共享用户。
        if clients_per_pool and is_root_cmount(fsal.cmount_path):
            assert fsal.fs_name
            # 先确保用户表符合目标大小，再取出供当前导出使用的身份。
            pool_users = self._ensure_pool_users_for_fs(
                export.cluster_id, fsal.fs_name, clients_per_pool)
            if pool_users:
                # The FSAL block carries the first identity of the pool, so the
                # export stays usable on its own, Ganesha picks a handle out of
                # the CEPH_USERS block for the actual client pool.
                # 首槽的用户名和密钥必须成对复制到导出块。
                primary = pool_users[0]
                fsal.user_id = primary.user_id
                fsal.cephx_key = primary.secret_access_key
                log.debug("Pool mode: export for cephfs %s uses pool user %s",
                          fsal.fs_name, fsal.user_id)
                return
        # 未使用池或未获得池用户时按实际挂载点建立身份。
        self._ensure_cephfs_export_user(export)

    # 串行化同一管理器内针对同一集群的用户表读改写。
    @contextmanager
    def _ceph_users_locked(self, cluster_id: str) -> Iterator[None]:
        # 先用短时注册表锁取得稳定的锁对象，避免首次并发访问各自建锁。
        with self._ceph_users_locks_guard:
            lock = self._ceph_users_locks.setdefault(cluster_id, threading.RLock())
        # 等待集群锁前已释放注册表锁，其他集群可独立推进。
        with lock:
            # 调用方在锁内重读和改写用户表，正常返回或抛异常都会退出锁上下文。
            yield

    # 读取集群共享的客户端身份表，区分对象缺失与已有空表。
    def _read_ceph_users(self, cluster_id: str) -> Optional[CephUsers]:
        raw = self._rados(cluster_id).read_obj(ceph_users_obj_name(cluster_id))
        # 缺失时返回空值，首次写入还需链接公共配置。
        if raw is None:
            return None
        # 已有对象按用户块解析，解析错误不会当作新建处理。
        return CephUsers.from_raw(raw)

    # 写回整个用户表，调用方决定是否新增引用及何时通知。
    def _write_ceph_users(
            self,
            cluster_id: str,
            ceph_users: CephUsers,
            link: bool = False,
            should_notify: bool = False
    ) -> None:
        rados_obj = self._rados(cluster_id)
        # 将所有文件系统的用户合并到同一配置块。
        block = format_block(ceph_users.to_block())
        # 用户对象保存内容，公共对象保存指向它的引用。
        obj = ceph_users_obj_name(cluster_id)
        conf = conf_obj_name(cluster_id)
        # 只有首次挂接时才向公共配置追加 URL。
        if link:
            rados_obj.write_obj(block, obj, conf, should_notify=should_notify)
        else:
            # 已挂接时只覆盖内容，默认留待后续导出更新或重新部署触发生效。
            rados_obj.update_obj(block, obj, conf, should_notify=should_notify)

    # 按从零开始的槽位顺序计算期望身份列表。
    @staticmethod
    def _pool_slot_ids(cluster_id: str, fs_name: str, clients_per_pool: int) -> List[str]:
        """The CephX ids a pool of this filesystem is made of, in slot order.

        Derived from the naming scheme alone, so it says what the pool should
        hold rather than what CEPH_USERS happens to record.
        """
        # 用相同的命名规则生成每个槽位，便于按身份比对缺项。
        return [get_pool_user_id(cluster_id, fs_name, i)
                for i in range(clients_per_pool)]

    # 依次撤销已从池中退出的 CephX 用户。
    def _remove_pool_users(self, users: List[CephUser]) -> None:
        for user in users:
            # 逐项检查监视器结果，失败会中断后续撤销。
            self.mgr.check_mon_command({
                'prefix': 'auth rm',
                'entity': f'client.{user.user_id}',
            })
            log.info("Deleted pool user %s", user.user_id)

    # 对比期望槽位与已记录的用户，找出需要补建的身份。
    def _missing_pool_slots(
            self,
            cluster_id: str,
            fs_name: str,
            existing: List[CephUser],
            clients_per_pool: int,
    ) -> List[str]:
        # 按用户名判定缺失，即使总数相同也能发现槽位不符。
        have = {u.user_id for u in existing}
        return [
            user_id
            # 按目标槽位顺序保留当前表中没有的用户。
            for user_id in self._pool_slot_ids(cluster_id, fs_name, clients_per_pool)
            if user_id not in have
        ]

    # 为一组槽位逐个取得根挂载权限和密钥。
    def _create_pool_users(
            self,
            cluster_id: str,
            fs_name: str,
            user_ids: List[str],
    ) -> List[CephUser]:
        # 每个用户同时记录所属文件系统，供后续分组清理和刷新。
        return [
            CephUser(
                user_id=user_id,
                # 身份创建可能先于共享用户表写入完成。
                secret_access_key=self._create_user_key(cluster_id, user_id, "/", fs_name),
                filesystem=fs_name,
            )
            for user_id in user_ids
        ]

    # 供 cephadm 调整已有根挂载导出的客户端池大小。
    def reconcile_client_pool(self, cluster_id: str, clients_per_pool: int) -> List[str]:
        """Size the client pool of every CephFS the cluster serves to match.

        Pool users are otherwise provisioned by the first ``cmount_path=/``
        export of a filesystem. A cluster that enables or grows
        ``clients_per_pool`` once such exports already exist has no such
        trigger, so the pools are topped up from here instead.
        """
        # 请求小于两个客户端时直接返回，不在此撤销旧池。
        if clients_per_pool < 2:
            return []
        # 在同一集群锁内重新扫描导出并完成用户表修改。
        with self._ceph_users_locked(cluster_id):
            fs_names: List[str] = []
            # 绕过导出缓存，按当前持久化配置寻找需要池的文件系统。
            for export in self._read_raw_config(cluster_id):
                fsal = export.fsal
                # 排除 RGW 和无法识别文件系统的导出。
                if not isinstance(fsal, CephFSFSAL) or not fsal.fs_name:
                    continue
                # 只纳入显式根挂载或未记录挂载点的旧导出。
                if fsal.cmount_path and fsal.cmount_path != "/":
                    continue
                # 同一文件系统的多个导出只触发一轮调整。
                if fsal.fs_name not in fs_names:
                    fs_names.append(fsal.fs_name)
            # 没有适用导出时不创建用户表。
            if not fs_names:
                return []

            # 锁内重读共享对象，保留本次未涉及的文件系统记录。
            current = self._read_ceph_users(cluster_id)
            ceph_users = current or CephUsers()

            # 新增与退出分别记账，返回值只包含新增身份。
            created: List[str] = []
            retired: List[str] = []
            # 暂存待撤销的完整记录，等新配置写成功再删身份。
            to_revoke: List[CephUser] = []
            # 对每个文件系统单独按目标大小计算合法槽位集合。
            for fs_name in fs_names:
                wanted = set(get_pool_user_id(cluster_id, fs_name, i)
                             for i in range(clients_per_pool))
                # 已记录但不在新集合中的身份属于多余槽位。
                extra = [u for u in ceph_users.users_for_fs(fs_name)
                         if u.user_id not in wanted]
                if extra:
                    log.warning(
                        "Pool of fs %s on cluster %s holds %d users the "
                        "cluster no longer asks for, retiring them",
                        fs_name, cluster_id, len(extra))
                    # 先从内存表中移除多余项，并登记稍后要撤销的身份。
                    ceph_users.remove_users(fs_name, {u.user_id for u in extra})
                    retired.extend(u.user_id for u in extra)
                    to_revoke.extend(extra)
                # 在裁剪后的表上查缺，保留已有槽位的密钥。
                missing = self._missing_pool_slots(
                    cluster_id, fs_name,
                    ceph_users.users_for_fs(fs_name), clients_per_pool)
                # 当前文件系统无需补建时仍保留前面记录的裁剪结果。
                if not missing:
                    continue
                # Past here cephx has been written to, so the pool is only
                # consistent again once the block below lands.
                # 只向监视器请求缺失槽位，再累加到共享表。
                new_users = self._create_pool_users(cluster_id, fs_name, missing)
                ceph_users.users.extend(new_users)
                created.extend(u.user_id for u in new_users)

            # 所有文件系统都无增减时跳过整表重写。
            if not created and not retired:
                log.debug("Client pool of cluster %s is already %s users wide",
                          cluster_id, clients_per_pool)
                return []
            # A cluster only now turning client-pool mode on has no CEPH_USERS
            # object yet, so this is also where it gets linked from the common
            # config.
            # The write is quiet. Redeploy due to dependency will notify nfs
            # 各文件系统合并写一次，首次创建时才链接公共对象。
            self._write_ceph_users(cluster_id, ceph_users, link=current is None)
            # 先让配置不再引用旧用户，再逐个撤销其授权。
            if to_revoke:
                self._remove_pool_users(to_revoke)
            log.info("Sized client pool of cluster %s to %s users per "
                     "filesystem, added %s, retired %s",
                     cluster_id, clients_per_pool, created, retired)
            # 只缩小池也可能返回空列表，不能据此断定没有变更。
            return created

    # 创建导出时核对单个文件系统的完整槽位及顺序。
    def _ensure_pool_users_for_fs(
            self,
            cluster_id: str,
            fs_name: str,
            clients_per_pool: int,
    ) -> List[CephUser]:
        # 未达到池模式门槛时让调用方改用普通挂载身份。
        if clients_per_pool < 2:
            return []
        # 与编排器调整和轮换路径互斥，拿锁后读取最新用户表。
        with self._ceph_users_locked(cluster_id):
            current = self._read_ceph_users(cluster_id)
            ceph_users = current or CephUsers()
            # 分别取得期望的有序标识和当前文件系统的记录。
            wanted = self._pool_slot_ids(cluster_id, fs_name, clients_per_pool)
            existing = ceph_users.users_for_fs(fs_name)
            # 逐项同序才直接复用，首项将写入导出后端配置。
            if [u.user_id for u in existing] == wanted:
                log.debug("Pool users already exist for fs %s on cluster %s", fs_name, cluster_id)
                return existing
            to_revoke: List[CephUser] = []
            # 发现旧记录时先区分需保留的身份与多余身份。
            if existing:
                # The pool on disk is not the size the cluster now asks for.
                # A cluster removed with `orch rm` and recreated with another
                # clients_per_pool leaves its CEPH_USERS object behind, and
                # ganesha refuses a USERS block that does not hold exactly
                # clients_per_pool identities, so the pool is resized to match
                # rather than handed back as it is.
                log.warning(
                    "Pool of fs %s on cluster %s holds %d users but "
                    "clients_per_pool is %d, resizing it",
                    fs_name, cluster_id, len(existing), clients_per_pool
                )
                # 仅撤销新布局不再使用的用户名。
                to_revoke = [u for u in existing if u.user_id not in set(wanted)]
                # 清掉此文件系统的内存记录，其他文件系统保持不变。
                ceph_users.remove_fs(fs_name)
            # Every slot is re-read from cephx here rather than topped up like
            # reconcile_client_pool does, this is the path that meets a stale
            # CEPH_USERS object, whose recorded keys may belong to users the
            # removed cluster took with it. get-or-create returns the key a
            # slot that survived the resize already had, so only the slots
            # that are really new change.
            # 重新向监视器取得全部目标槽位的密钥，按顺序重建记录。
            new_users = self._create_pool_users(cluster_id, fs_name, wanted)
            ceph_users.users.extend(new_users)
            # 新表写入成功后才允许撤销淘汰的身份。
            self._write_ceph_users(cluster_id, ceph_users, link=current is None)
            if to_revoke:
                self._remove_pool_users(to_revoke)
            log.info("Created %s pool users for fs %s on cluster %s",
                     clients_per_pool, fs_name, cluster_id)
            # 交回有序用户列表，供导出选取首槽。
            return new_users

    # 最后一个根挂载导出离开后清理所属文件系统的用户池。
    def _cleanup_pool_users_for_fs(self, cluster_id: str, fs_name: str) -> None:
        # 在集群锁内重读共享表，避免覆盖其他文件系统刚写入的记录。
        with self._ceph_users_locked(cluster_id):
            ceph_users = self._read_ceph_users(cluster_id)
            # 对象缺失时没有可核对的身份清单，停止回收。
            if ceph_users is None:
                log.warning(
                    "No CEPH_USERS object for cluster %s, leaving the pool "
                    "users of fs %s alone", cluster_id, fs_name)
                return
            # 先保留待删用户，再从内存表移除该文件系统。
            users_to_rm = ceph_users.users_for_fs(fs_name)
            ceph_users.remove_fs(fs_name)
            # 仍有其他文件系统时保留公共引用并覆盖用户表。
            if ceph_users.users:
                self._write_ceph_users(cluster_id, ceph_users)
            else:
                # The last pool of the cluster is gone, so is the object.
                # 最后一个池消失时同时移除引用和对象，通知留给外层。
                self._rados(cluster_id).remove_obj(
                    ceph_users_obj_name(cluster_id),
                    conf_obj_name(cluster_id),
                    should_notify=False,
                )
            # 配置不再引用这些用户后才请求监视器撤销身份。
            self._remove_pool_users(users_to_rm)

    # 从当前集群的缓存中寻找从一开始的首个空闲导出编号。
    def _gen_export_id(self, cluster_id: str) -> int:
        # 先按编号升序排列，才能在遇到首个缺口时停止。
        exports = sorted([ex.export_id for ex in self.exports[cluster_id]])
        nid = 1
        for e_id in exports:
            # 当前候选已占用就前进一位，否则保留该编号。
            if e_id == nid:
                nid += 1
            else:
                break
        return nid

    # 直接扫描一个 RADOS 命名空间，供缓存加载和客户端池调整使用。
    def _read_raw_config(self, rados_namespace: str) -> List[Export]:
        """Parse the exports of one cluster straight out of RADOS.
        """
        exports: List[Export] = []
        # 在上下文内打开共享配置池，退出时释放本次访问句柄。
        with self.mgr.rados.open_ioctx(self.rados_pool) as ioctx:
            # 枚举前限定集群命名空间，排除其他集群的同名导出。
            ioctx.set_namespace(rados_namespace)
            for obj in ioctx.list_objects():
                # 只读取导出前缀的对象，跳过公共配置和用户表。
                if obj.key.startswith(EXPORT_PREFIX):
                    # 按对象实际字节数读取完整配置，再解码为文本。
                    size, _ = obj.stat()
                    raw_config = obj.read(size)
                    raw_config = raw_config.decode("utf-8")
                    log.debug("read export configuration from rados "
                              "object %s/%s/%s", self.rados_pool,
                              rados_namespace, obj.key)
                    # 每个对象取首个导出块，集群标识来自所在命名空间。
                    exports.append(Export.from_export_block(
                        GaneshaConfParser(raw_config).parse()[0], rados_namespace))
        return exports

    # 将新导出加入缓存并挂接到公共配置。
    def _save_export(self, cluster_id: str, export: Export) -> None:
        # 缓存追加先于对象写入，后续失败时这里没有恢复原列表。
        self.exports[cluster_id].append(export)
        # 写入导出块后追加公共引用，通知开关只影响最后一步。
        self._rados(cluster_id).write_obj(
            format_block(export.to_export_block()),
            export_obj_name(export.export_id),
            conf_obj_name(export.cluster_id),
            (not self.skip_notify_nfs_server)
        )

    # 单项删除与整集群清理共用身份回收和缓存移除逻辑。
    def _delete_export(
            self,
            cluster_id: str,
            pseudo_path: Optional[str],
            export_obj: Optional[Export] = None
    ) -> None:
        try:
            # 批量清理可直接传入快照中的导出，无需再次按路径查找。
            if export_obj:
                export: Optional[Export] = export_obj
            else:
                assert pseudo_path
                # 单项删除按集群和伪路径定位缓存对象。
                export = self._fetch_export(cluster_id, pseudo_path)

            if export:
                # 先判断 CephFS 身份是否还被同一挂载的其他导出引用。
                if export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]:
                    fsal = cast(CephFSFSAL, export.fsal)
                    # 根据持久化用户表识别共享池，避免只删除首槽。
                    pool_fs = self._pool_fs_of_export(cluster_id, fsal)
                    if pool_fs:
                        # 当前导出尚在缓存，计数为一才表示它是最后一个根挂载。
                        if self.get_export_count_with_same_fsal(
                                "/", cluster_id, pool_fs) == 1:
                            # 回收这个文件系统的全部池用户及其共享配置记录。
                            self._cleanup_pool_users_for_fs(cluster_id, pool_fs)
                    else:
                        # 非池模式按文件系统和挂载根统计共享同一身份的导出。
                        exports_count = self.get_export_count_with_same_fsal(
                            fsal.cmount_path, cluster_id, fsal.fs_name)  # type: ignore
                        # 只有最后一个使用者才撤销普通 CephFS 身份。
                        if exports_count == 1:
                            self._delete_export_user(export)
                # 整集群删除传入空路径，保留对象供后续统一清空命名空间。
                if pseudo_path:
                    # 单项删除先解除公共引用再删对象，按开关决定是否通知。
                    self._rados(cluster_id).remove_obj(
                        export_obj_name(export.export_id), conf_obj_name(cluster_id),
                        (not self.skip_notify_nfs_server))

                # 移除缓存项后，下一次共享计数就不再包含此导出。
                self.exports[cluster_id].remove(export)
                # RGW 分支保留桶账号，用户清理函数不会撤销其凭据。
                if export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[1]:
                    self._delete_export_user(export)
                # 最后一项删除后释放该集群的缓存列表。
                if not self.exports[cluster_id]:
                    del self.exports[cluster_id]
                    log.debug("Deleted all exports for cluster %s", cluster_id)
                return None
            # 未找到目标时用非致命提示结束。
            raise NonFatalError("Export does not exist")
        except Exception as e:
            log.exception(f"Failed to delete {pseudo_path} export for {cluster_id}")
            # 前面已发生的身份或配置变更不会随异常自动回滚。
            raise ErrorResponse.wrap(e)

    # 伪路径未命中时直接按导出编号读取原对象，以识别改名。
    def _fetch_export_obj(self, cluster_id: str, ex_id: int) -> Optional[Export]:
        try:
            with self.mgr.rados.open_ioctx(self.rados_pool) as ioctx:
                # 对象编号在集群命名空间内解析。
                ioctx.set_namespace(cluster_id)
                # 从对象首块还原原伪路径，调用方再据此定位缓存实例。
                export = Export.from_export_block(
                    GaneshaConfParser(
                        ioctx.read(export_obj_name(ex_id)).decode("utf-8")
                    ).parse()[0],
                    cluster_id
                )
                return export
        # 对象不存在时允许按新导出继续，其他读取或解析错误向上传播。
        except ObjectNotFound:
            log.exception("Export ID: %s not found", ex_id)
        return None

    # 覆盖已有导出，并按变更类型选择通知、重启或延后加载。
    def _update_export(self, cluster_id: str, export: Export,
                       need_nfs_service_restart: bool,
                       defer_reload: bool = False) -> None:
        # 调用方已移除旧项，这里先将替代对象放回缓存。
        self.exports[cluster_id].append(export)
        # 覆盖同一编号的对象，不重复添加公共引用。
        self._rados(cluster_id).update_obj(
            format_block(export.to_export_block()),
            export_obj_name(export.export_id), conf_obj_name(export.cluster_id),
            # 仅在无需重启、无需延后且未禁止通知时立即发送变更通知。
            should_notify=(not defer_reload and not need_nfs_service_restart
                           and not self.skip_notify_nfs_server))
        # 延后加载时重启也交给外层，跳过通知本身不会阻止重启。
        if need_nfs_service_restart and not defer_reload:
            restart_nfs_service(self.mgr, export.cluster_id)

    # 多个配置变更完成后统一触发一次服务加载。
    def _reload_nfs_service(self, cluster_id: str, need_nfs_service_restart: bool) -> None:
        """Make ganesha pick up configuration that is already persisted."""
        # 需要重启时优先提交服务操作，不再额外发送通知。
        if need_nfs_service_restart:
            restart_nfs_service(self.mgr, cluster_id)
        # 可热加载且未禁止通知时只通知公共配置的监听者。
        elif not self.skip_notify_nfs_server:
            self._rados(cluster_id).notify_conf(conf_obj_name(cluster_id))

    # 在依赖已有集群的接口中区分集群缺失和导出缺失。
    def _validate_cluster_id(self, cluster_id: str) -> None:
        """Raise an exception if cluster_id is not valid."""
        # 以当前可发现的服务为准，不能仅根据缓存中是否有导出判断。
        clusters = known_cluster_ids(self.mgr)
        log.debug("checking for %r in known nfs clusters: %r",
                  cluster_id, clusters)
        # 未找到集群时向命令层返回负的 ENOENT。
        if cluster_id not in clusters:
            raise ErrorResponse(f"Cluster {cluster_id!r} does not exist",
                                return_value=-errno.ENOENT)

    # 将创建命令的访问选项转为导出级或按客户端限定的规则。
    def create_export(self, addr: Optional[List[str]] = None, **kwargs: Any) -> Dict[str, Any]:
        # 先确认集群存在，再为它初始化导出缓存。
        self._validate_cluster_id(kwargs['cluster_id'])
        # if addr(s) are provided, construct client list and adjust outer block
        clients = []
        # 指定地址时把读写模式和身份映射规则放到客户端块。
        if addr:
            clients = [{
                'addresses': addr,
                'access_type': 'ro' if kwargs['read_only'] else 'rw',
                'squash': kwargs['squash'],
            }]
            # 外层不再重复应用该组客户端的身份映射。
            kwargs['squash'] = 'none'
        kwargs['clients'] = clients

        # 存在客户端限制时默认拒绝未匹配的地址。
        if clients:
            kwargs['access_type'] = "none"
        # 未限制地址时由导出本身决定只读或读写。
        elif kwargs['read_only']:
            kwargs['access_type'] = "RO"
        else:
            kwargs['access_type'] = "RW"

        # 已创建但尚未缓存导出的集群需要空列表供编号分配。
        if kwargs['cluster_id'] not in self.exports:
            self.exports[kwargs['cluster_id']] = []

        try:
            # 消费分派参数，其余选项原样传给对应的后端创建路径。
            fsal_type = kwargs.pop('fsal_type')
            # CephFS 需要校验目录并取得受挂载路径限制的身份。
            if fsal_type == 'cephfs':
                return self.create_cephfs_export(**kwargs)
            # RGW 通过桶或指定用户查找访问凭据。
            if fsal_type == 'rgw':
                return self.create_rgw_export(**kwargs)
            raise NotImplementedError()
        except Exception as e:
            log.exception(
                f"Failed to create {kwargs['pseudo_path']} export for {kwargs['cluster_id']}")
            # 将后端错误转换为命令响应，保留非致命的重复创建提示。
            raise ErrorResponse.wrap(e)

    # 删除指定集群内单个伪路径的导出。
    def delete_export(self,
                      cluster_id: str,
                      pseudo_path: str) -> None:
        # 先校验集群，再让单项路径负责解除公共配置引用。
        self._validate_cluster_id(cluster_id)
        return self._delete_export(cluster_id, pseudo_path)

    # 集群移除前逐个清理导出身份，将配置对象留给命名空间清理。
    def delete_all_exports(self, cluster_id: str) -> None:
        try:
            # 对缓存列表取快照，避免删除当前项时跳过下一项。
            export_list = list(self.exports[cluster_id])
        # 无缓存项时不妨碍上层继续删除服务。
        except KeyError:
            log.info("No exports to delete")
            return
        # 依次处理快照，引用计数仍从逐步缩短的实时缓存读取。
        for export in export_list:
            try:
                # 不传伪路径，避免逐个改写即将删除的公共对象。
                self._delete_export(cluster_id=cluster_id, pseudo_path=None,
                                    export_obj=export)
            except Exception as e:
                # 首个失败中止清理，携带导出编号供定位。
                raise NFSException(f"Failed to delete export {export.export_id}: {e}")
        log.info("All exports successfully deleted for cluster id: %s", cluster_id)

    # 汇合各集群缓存中的导出详情，供未指定集群的接口使用。
    def list_all_exports(self) -> List[Dict[str, Any]]:
        r = []
        # 每个导出转换为独立字典后追加到同一列表。
        for cluster_id, ls in self.exports.items():
            r.extend([e.to_dict() for e in ls])
        return r

    # 列出一个集群下的伪路径或完整导出字典。
    def list_exports(self,
                     cluster_id: str,
                     detailed: bool = False) -> List[Any]:
        # 集群不存在时先报错，不能与合法的空列表混淆。
        self._validate_cluster_id(cluster_id)
        try:
            # 详细模式提供后端字段，供共享身份计数等调用方使用。
            if detailed:
                result_d = [export.to_dict() for export in self.exports[cluster_id]]
                return result_d
            else:
                # 简略模式仅返回客户端可见的伪路径。
                result_ps = [export.pseudo for export in self.exports[cluster_id]]
                return result_ps

        # 有效集群没有导出缓存项时返回空列表。
        except KeyError:
            log.warning("No exports to list for %s", cluster_id)
            return []
        except Exception as e:
            log.exception(f"Failed to list exports for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 从共享用户表补充单个导出块无法表达的池成员信息。
    def _client_pool_info(self, cluster_id: str, export: Export) -> Optional[Dict[str, Any]]:
        """The client pool an export draws its CephFS handles from, if any.

        The FSAL block of such an export only names slot 0, so the rest of the
        pool is invisible in the export itself. Report the ids the way
        CEPH_USERS holds them, in slot order. The keys stay out of it, like
        the FSAL cephx_key does.
        """
        fsal = export.fsal
        # 排除非 CephFS 后端和没有文件系统归属的记录。
        if not isinstance(fsal, CephFSFSAL) or not fsal.fs_name:
            return None
        # 只为当前规格启用池的根挂载查询池成员。
        if not self._uses_cephfs_client_pool(cluster_id, fsal.cmount_path):
            return None
        # 按集群读取用户表，对象缺失则省略该段信息。
        ceph_users = self._read_ceph_users(cluster_id)
        if not ceph_users:
            return None
        # 仅保留本文件系统的用户，不返回其他文件系统的身份。
        users = ceph_users.users_for_fs(fsal.fs_name)
        if not users:
            return None
        # 只公开标识和所属文件系统，不带密钥。
        return {
            'fs_name': fsal.fs_name,
            'users': [u.user_id for u in users],
        }

    # 在按伪路径返回的导出详情中按需附加客户端池信息。
    def _get_export_dict(self, cluster_id: str, pseudo_path: str) -> Optional[Dict[str, Any]]:
        # 缓存未命中时不查询编排器或共享用户表。
        export = self._fetch_export(cluster_id, pseudo_path)
        if export:
            export_dict = export.to_dict()
            # 额外的池成员信息只附加到返回字典。
            client_pool = self._client_pool_info(cluster_id, export)
            if client_pool:
                export_dict['client_pool'] = client_pool
            return export_dict
        log.warning(f"No {pseudo_path} export to show for {cluster_id}")
        return None

    # 为命令入口区分无效集群与未找到导出的返回方式。
    def get_export(
            self,
            cluster_id: str,
            pseudo_path: str,
    ) -> Dict[str, Any]:
        # 先检查集群存在性，再查询指定伪路径。
        self._validate_cluster_id(cluster_id)
        try:
            export_dict = self._get_export_dict(cluster_id, pseudo_path)
            log.info(f"Fetched {export_dict!r} for {cluster_id!r}, {pseudo_path!r}")
            # 合法集群内没有该导出时返回空字典。
            return export_dict if export_dict else {}
        except Exception as e:
            log.exception(f"Failed to get {pseudo_path} export for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 按数字编号向调用方返回普通导出字典，未命中返回空值。
    def get_export_by_id(
            self,
            cluster_id: str,
            export_id: int
    ) -> Optional[Dict[str, Any]]:
        # 只查缓存，不走改名路径的 RADOS 回查。
        export = self._fetch_export_id(cluster_id, export_id)
        return export.to_dict() if export else None

    # 按伪路径获取普通导出字典，不额外拼入池成员。
    def get_export_by_pseudo(
            self,
            cluster_id: str,
            pseudo_path: str
    ) -> Optional[Dict[str, Any]]:
        # 未命中保留空值，便于调用方区分缺失。
        export = self._fetch_export(cluster_id, pseudo_path)
        return export.to_dict() if export else None

    # 使所有集群的导出缓存失效，实际重读发生在下次访问。
    def reload_exports(self) -> None:
        """Drop the cached exports so that they are re-read from RADOS."""
        self._exports = None

    # 汇集密钥轮换时应走导出刷新路径的全部 CephFS 身份。
    def get_cephfs_export_user_ids(self, cluster_id: str) -> Set[str]:
        """Return CephFS export user_ids for the cluster."""
        # 从现有导出提取非空用户标识，集合会合并共享挂载的重复用户。
        user_ids = {
            export.fsal.user_id
            for export in self.exports.get(cluster_id, [])
            if isinstance(export.fsal, CephFSFSAL)
            and export.fsal.user_id
        }
        # 还需读取用户表，导出后端通常只记录池的第一个身份。
        ceph_users = self._read_ceph_users(cluster_id)
        if ceph_users:
            # 合并其余槽位，避免将它们归类为守护进程。
            user_ids.update(u.user_id for u in ceph_users.users if u.user_id)
        return user_ids

    # 将监视器已轮换的密钥同步到共享用户表，分别报告成功和失败项。
    def _refresh_pool_user_keys(
            self,
            cluster_id: str,
            entity_set: Set[str]
    ) -> Tuple[List[str], List[str]]:
        """
        Re-fetch rotated CephX keys into CEPH_USERS.

        Returns the pool user ids that were rewritten and the ones that could
        not be. The write is quiet: the caller knows whether an export write
        follows that will make ganesha reread anyway.
        """
        # 在集群锁内完成读取、逐项刷新和整体写回，防止与扩缩池互相覆盖。
        with self._ceph_users_locked(cluster_id):
            ceph_users = self._read_ceph_users(cluster_id)
            # 没有池成员时两个结果列表均为空。
            if not ceph_users or not ceph_users.users:
                return [], []

            # 暂记取回密钥的用户，整表写入成功后才能确认更新。
            updated: List[str] = []
            stale: List[str] = []

            # 逐个还原完整实体名，只处理本次成功轮换的成员。
            for user in ceph_users.users:
                entity = f'client.{user.user_id}'
                if entity not in entity_set:
                    continue
                # 保留旧值用于比较，读取失败时该项继续保留原密钥。
                old_key = user.secret_access_key
                try:
                    # 按用户所属文件系统和根挂载授权取回当前密钥。
                    key = self._create_user_key(
                        cluster_id, user.user_id, "/", user.filesystem)
                    # 相同值只记警告，仍把该成员纳入本次写回。
                    if key == old_key:
                        log.warning(
                            "Pool user %s key did not change after rotate",
                            user.user_id
                        )
                    user.secret_access_key = key
                    updated.append(user.user_id)
                except Exception:
                    # 单项失败不阻止后续用户刷新。
                    stale.append(user.user_id)
                    log.exception(
                        "Failed to update pool user %s after key rotation",
                        user.user_id
                    )

            # 至少取回一项时才重写共享对象。
            if updated:
                try:
                    # 静默写入，外层决定是否需要单独通知。
                    self._write_ceph_users(cluster_id, ceph_users)
                except Exception:
                    log.exception(
                        "Failed to write CEPH_USERS for cluster %s after key rotation",
                        cluster_id
                    )
                    # Nothing was persisted, so none of them made it.
                    # 整表写入失败时此前取回的新值也不能计为已刷新。
                    return [], stale + updated
                log.info(
                    "Updated CEPH_USERS for cluster %s after rotating pool users %s",
                    cluster_id, updated
                )
            return updated, stale

    # 将轮换结果传播到共享用户表和所有引用这些身份的导出。
    def refresh_export_keys(
            self,
            cluster_id: str,
            entities: List[str]
    ) -> Tuple[List[str], List[str]]:
        """
        Re-fetch CephX keys for the given export entities and update matching
        CephFS exports so Ganesha receives the new keyrings.

        Returns the pseudo paths that were updated and the ones that could not
        be. One failure must not stop the others: their keys are already
        rotated, so an export left behind is one Ganesha cannot authenticate.
        """
        # 统一实体前缀并去重，后续按完整名称匹配。
        entity_set = {normalize_auth_entity(e) for e in entities}
        # 先收集匹配对象，避免改写缓存列表时影响遍历。
        matching = [
            export for export in self.exports.get(cluster_id, [])
            if isinstance(export.fsal, CephFSFSAL) and export.fsal.user_id
            and f'client.{export.fsal.user_id}' in entity_set
        ]
        # The CEPH_USERS write is quiet, every export write that follows
        # notifies ganesha on its own, as it does outside key rotation.
        # 先更新池用户，让后续导出通知也能覆盖用户表变更。
        pool_updated, stale = self._refresh_pool_user_keys(cluster_id, entity_set)

        updated_pseudos: List[str] = []
        stale_pseudos: List[str] = []

        # 同一身份可对应多个导出，每个导出对象都要单独更新。
        for export in matching:
            fsal = cast(CephFSFSAL, export.fsal)
            old_key = fsal.cephx_key
            try:
                # 按原挂载重新取得身份和密钥，即使密钥相同也继续写回。
                self._ensure_cephfs_export_user(export)
                if fsal.cephx_key == old_key:
                    log.warning(
                        "Export %s key for user %s did not change after rotate",
                        export.pseudo, fsal.user_id
                    )
                # 先移除缓存旧项，再用普通覆盖路径写入并按开关通知。
                self.exports[cluster_id].remove(export)
                self._update_export(cluster_id, export, need_nfs_service_restart=False)
            except Exception:
                # 单项失败记录伪路径，继续尝试其他已轮换身份的导出。
                stale_pseudos.append(export.pseudo)
                log.exception("Failed to update export %s after key rotation", export.pseudo)
                continue

            # 只有覆盖路径正常返回才计入成功项。
            updated_pseudos.append(export.pseudo)
            log.info(
                "Updated export %s with rotated key for user %s",
                export.pseudo, fsal.user_id
            )

        # 仅池用户写入成功且没有导出成功代发通知时需要补发。
        if pool_updated and not updated_pseudos and not self.skip_notify_nfs_server:
            # No export write happened, or every one of them failed, but the
            # pool's new keys are persisted: notify here so ganesha does not
            # keep using a credential that no longer exists.
            log.info(
                "Notifying ganesha for cluster %s: pool users %s were rotated "
                "but no export write succeeded to announce it",
                cluster_id, pool_updated
            )
            try:
                # 对公共配置发送一次通知，底层超时仅记录日志。
                self._rados(cluster_id).notify_conf(conf_obj_name(cluster_id))
            except Exception as e:
                log.exception(
                    "Failed to notify ganesha for cluster %s after rotating "
                    "pool users %s", cluster_id, pool_updated
                )
                # 其他通知错误向上传递，已保存的密钥不会恢复旧值。
                raise ErrorResponse.wrap(e)
        # 成功列表只含导出伪路径，失败列表同时含池用户标识和伪路径。
        return updated_pseudos, stale + stale_pseudos

    # This method is used by the dashboard module (../dashboard/controllers/nfs.py)
    # Do not change interface without updating the Dashboard code
    # 将命令或模块接口传入的整份配置拆为逐项创建或更新请求。
    def apply_export(self, cluster_id: str, export_config: str,
                     earmark_resolver: Optional[CephFSEarmarkResolver] = None) -> AppliedExportResults:
        try:
            # 先解析完整输入，解析阶段失败时尚未进入逐项写入。
            exports = self._read_export_config(cluster_id, export_config)
        except Exception as e:
            log.exception(f'Failed to update export: {e}')
            raise ErrorResponse.wrap(e)

        # 每批独立收集结果，不会因返回错误项就回滚前面的成功项。
        aeresults = AppliedExportResults()
        for export in exports:
            # 将可选的目录用途解析器传给每个导出。
            changed_export = self._change_export(cluster_id, export, earmark_resolver)
            # This will help figure out which export blocks in conf/json file
            # are problematic.
            if changed_export.get("state", "") == "error":
                # 按列表中首个相等项计算从一开始的位置，重复字典可能共用索引。
                changed_export.update({"index": exports.index(export) + 1})
            # 追加时提取异常和失败位置，保留其余逐项明细。
            aeresults.append(changed_export)
        return aeresults

    # 接受 JSON 或 Ganesha 配置，将单项和批量请求统一为列表。
    def _read_export_config(self, cluster_id: str, export_config: str) -> List[Dict]:
        # 空输入直接作为无效操作返回。
        if not export_config:
            raise NFSInvalidOperation("Empty Config!!")
        try:
            # 优先解析 JSON，只有解析失败才尝试另一种语法。
            j = json.loads(export_config)
        except ValueError:
            # okay, not JSON.  is it an EXPORT block?
            try:
                # 解析顶层块后按目标集群逐个还原导出。
                blocks = GaneshaConfParser(export_config).parse()
                exports = [
                    Export.from_export_block(block, cluster_id)
                    for block in blocks
                ]
                # 将配置块转换为与 JSON 路径共用的字典结构。
                j = [export.to_dict() for export in exports]
            except Exception as ex:
                # 两种语法都不匹配时带回配置解析原因。
                raise NFSInvalidOperation(f"Input must be JSON or a ganesha EXPORT block: {ex}")
        # check export type - always return a list
        # 列表保持原顺序，其他值包装成单项交给后续校验。
        if isinstance(j, list):
            return j  # j is already a list object
        return [j]  # return a single object list, with j as the only item

    # 将单项应用的异常转换为批量响应可收集的警告或错误。
    def _change_export(self, cluster_id: str, export: Dict,
                       earmark_resolver: Optional[CephFSEarmarkResolver] = None) -> Dict[str, Any]:
        try:
            # 创建与更新共用同一套原导出识别逻辑。
            return self._apply_export(cluster_id, export, earmark_resolver)
        # 此处捕获整个应用过程的未实现异常，统一提示人工重启。
        except NotImplementedError:
            # in theory, the NotImplementedError here may be raised by a hook back to
            # an orchestration module. If the orchestration module supports it the NFS
            # servers may be restarted. If not supported the expectation is that an
            # (unfortunately generic) NotImplementedError will be raised. We then
            # indicate to the user that manual intervention may be needed now that the
            # configuration changes have been applied.
            return {
                "pseudo": export['pseudo'],
                "state": "warning",
                "msg": "changes applied (Manual restart of NFS Pods required)",
            }
        except Exception as ex:
            msg = f'Failed to apply export: {ex}'
            log.exception(msg)
            # 错误明细仍直接读取伪路径，缺少该键时构造结果也可能失败。
            return {"state": "error", "msg": msg, "exception": ex,
                    "pseudo": export['pseudo']}

    # 按给定路径更新现有客户端权限，此方法本身不读取密钥。
    def _update_user_id(
            self,
            cluster_id: str,
            path: str,
            fs_name: str,
            user_id: str
    ) -> None:
        # 对象权限同时限定 NFS 配置命名空间和目标文件系统数据。
        osd_cap = 'allow rw pool={} namespace={}, allow rw tag cephfs data={}'.format(
            self.rados_pool, cluster_id, fs_name)
        # NFS-Ganesha can dynamically enforce an export's access type changes, but Ceph server
        # daemons can't dynamically enforce changes in Ceph user caps of the Ceph clients. To
        # allow dynamic updates of CephFS NFS exports, always set FSAL Ceph user's MDS caps with
        # path restricted read-write access. Rely on the ganesha servers to enforce the export
        # access type requested for the NFS clients.
        # 向监视器提交完整权限集合，读写模式由 Ganesha 对客户端执行。
        self.mgr.check_mon_command({
            'prefix': 'auth caps',
            'entity': f'client.{user_id}',
            'caps': ['mon', 'allow r', 'osd', osd_cap, 'mds', 'allow rw path={}'.format(path)],
        })

        log.info("Export user updated %s", user_id)

    # 为指定挂载取得 CephX 密钥，已有权限不匹配时先修正再读取。
    def _create_user_key(self, cluster_id: str, entity: str, path: str, fs_name: str) -> str:
        # 授予集群配置命名空间和目标 CephFS 数据的读写权限。
        osd_cap = f'allow rw pool={self.rados_pool} namespace={cluster_id}, allow rw tag cephfs data={fs_name}'
        nfs_caps = [
            'mon', 'allow r',
            'osd', osd_cap,
            # 将挂载根转换为元数据权限语法，限制客户端可访问的路径。
            'mds', f'allow rw path={_mds_cap_path(path)}'
        ]

        # 使用保留返回码的监视器接口，以便识别可修正的权限差异。
        ret, out, err = self.mgr.mon_command({
            'prefix': 'auth get-or-create',
            'entity': f'client.{entity}',
            'caps': nfs_caps,
            'format': 'json',
        })
        # 只有参数错误且消息表明权限不匹配时才走已有用户修正路径。
        if ret == -errno.EINVAL and 'does not match' in err:
            # 先替换该实体的权限，失败时保留监视器返回码。
            ret, out, err = self.mgr.mon_command({
                'prefix': 'auth caps',
                'entity': f'client.{entity}',
                'caps': nfs_caps,
                'format': 'json',
            })
            if ret:
                raise NFSException(f'Failed to update caps for {entity}: {err}', ret)
            # 权限更新成功后重新读取用户，取得实际密钥。
            ret, out, err = self.mgr.mon_command({
                'prefix': 'auth get',
                'entity': f'client.{entity}',
                'format': 'json',
            })
            # 读取失败不会撤销已经写入的权限。
            if ret:
                raise NFSException(f'Failed to fetch caps for {entity}: {err}', ret)
        # 其他创建错误直接报告，不尝试改写已有权限。
        elif ret:
            raise NFSException(f'Failed to create user {entity}: {err}', ret)

        json_res = json.loads(out)
        log.info(f"Export user created is {json_res[0]['entity']}")
        # 从监视器返回的首条身份记录提取密钥。
        return json_res[0]['key']

    # 检查 CephFS 目录的用途标记，防止与其他服务占用的路径冲突。
    def _check_earmark(self, earmark_resolver: CephFSEarmarkResolver, path: str,
                       fs_name: str) -> None:
        # 在实际文件系统路径上读取用途，伪路径不参与判断。
        earmark = earmark_resolver.get_earmark(
            path,
            fs_name,
        )
        # 尚无标记时先登记 NFS 用途，这一步早于导出配置写入。
        if not earmark:
            earmark_resolver.set_earmark(
                path,
                fs_name,
                EarmarkTopScope.NFS.value,
            )
        else:
            # 已有标记只需符合 NFS 顶层作用域，不能覆盖其他服务的标记。
            if not earmark_resolver.check_earmark(
                earmark, EarmarkTopScope.NFS
            ):
                # 冲突时带回占用方并返回负的 EAGAIN。
                raise NFSException(
                    'earmark has already been set by ' + earmark.split('.')[0],
                    -errno.EAGAIN
                )
        return None

    # 校验请求提供的 KMIP 密钥标识与目录上的加密标签一致。
    def _validate_kmip_key_id_with_enctag(
        self,
        kmip_key_id: str,
        fs_name: Optional[str],
        path: Optional[str]
    ) -> None:
        """
        Validate that kmip_key_id matches the subvolume's enctag for CephFS exports.
        """
        # 缺少文件系统或路径时无法定位标签，此辅助函数直接跳过。
        if not fs_name or not path:
            log.debug(f"Skipping enctag validation for kmip_key_id '{kmip_key_id}': "
                      f"fs_name={fs_name}, path={path} (likely not a CephFS export)")
            return

        # 从 CephFS 读取标签，不能单凭请求的密钥标识判断。
        enctag = get_enctag_from_path(self.mgr, fs_name, path)
        # 显式指定密钥却没有目录标签时拒绝继续。
        if not enctag:
            raise NFSInvalidOperation(
                f"Cannot create export with kmip_key_id '{kmip_key_id}': "
                f"subvolume at path '{path}' does not have an enctag set. "
                "Please set the enctag on the subvolume using "
                "'ceph fs subvolume enctag set' command."
            )
        # 已设置标签也必须与本次标识完全相同。
        if enctag != kmip_key_id:
            raise NFSInvalidOperation(
                f"Cannot create export: kmip_key_id '{kmip_key_id}' does not match "
                f"subvolume enctag '{enctag}' at path '{path}'. "
                "The kmip_key_id must match the enctag set on the subvolume."
            )
        log.info(f"Validated kmip_key_id '{kmip_key_id}' matches subvolume enctag at path '{path}'")

    # 将输入字典转换为经校验的导出对象，并为 CephFS 准备访问身份。
    def create_export_from_dict(self,
                                cluster_id: str,
                                ex_id: int,
                                ex_dict: Dict[str, Any],
                                earmark_resolver: Optional[CephFSEarmarkResolver] = None
                                ) -> Export:
        pseudo_path = ex_dict.get("pseudo")
        # 客户端可见的伪路径必须非空。
        if not pseudo_path:
            raise NFSInvalidOperation("export must specify pseudo path")

        path = ex_dict.get("path")
        # 后端路径字段不能缺失，先规范化再应用各后端的限制。
        if path is None:
            raise NFSInvalidOperation("export must specify path")
        path = normalize_path(path)

        # 根据文件系统抽象层名称分流目录和对象桶两种语义。
        fsal = ex_dict.get("fsal", {})
        fsal_type = fsal.get("name")

        if fsal_type == NFS_GANESHA_SUPPORTED_FSALS[1]:
            # RGW 允许根路径或桶名，不能把桶内子路径当桶名。
            if '/' in path and path != '/':
                raise NFSInvalidOperation('"/" is not allowed in path with bucket name')

            # BYOK encryption is only supported by the CEPH FSAL
            # 对象桶后端不接受 CephFS 的外部密钥标识。
            if ex_dict.get("kmip_key_id"):
                raise NFSInvalidOperation(
                    "kmip_key_id is only supported for CephFS exports, "
                    f"not for {NFS_GANESHA_SUPPORTED_FSALS[1]} exports")

        elif fsal_type == NFS_GANESHA_SUPPORTED_FSALS[0]:
            fs_name = fsal.get("fs_name")
            # CephFS 必须明确给出实际文件系统名。
            if not fs_name:
                raise NFSInvalidOperation("export FSAL must specify fs_name")
            # 对照 mgr 的文件系统映射确认名称存在。
            if not check_fs(self.mgr, fs_name):
                raise FSNotFound(fs_name)

            # 再访问目标文件系统核实路径存在且是目录。
            validate_cephfs_path(self.mgr, fs_name, path)

            # Validate kmip_key_id against subvolume enctag for CephFS
            kmip_key_id = ex_dict.get("kmip_key_id")
            # 仅在指定密钥时要求目录标签与其一致。
            if kmip_key_id:
                self._validate_kmip_key_id_with_enctag(kmip_key_id, fs_name, path)

            # Check if earmark is set for the path, given path is of subvolume
            # 提供用途解析器时才会检查或写入目录用途标记。
            if earmark_resolver:
                self._check_earmark(earmark_resolver, path, fs_name)

            # cmount_path gives the export its own CephFS client,
            # mounted and cephx restricted at the export's own path.
            # 新导出省略挂载点时默认收窄到实际导出目录。
            cmount_path = fsal.get("cmount_path") or path
            # 指定非根挂载时必须覆盖实际目录。
            if cmount_path != "/":
                _validate_cmount_path(cmount_path, path)
            # 将确定后的挂载点写回字典，供后续对象转换和授权使用。
            fsal["cmount_path"] = cmount_path

            # In client-pool mode the FSAL still carries slot 0 of the pool,
            # which is this very id, so the rule is the same either way.
            # 由目标集群、文件系统和挂载根计算允许的身份名。
            user_id = f"nfs.{get_user_id(cluster_id, fs_name, cmount_path)}"
            # 显式身份必须与计算结果一致，不能任意指定其他用户。
            if "user_id" in fsal and fsal["user_id"] != user_id:
                raise NFSInvalidOperation(f"export FSAL user_id must be '{user_id}'")
        else:
            # 未识别的后端在构造导出对象前拒绝。
            raise NFSInvalidOperation(f"NFS Ganesha supported FSALs are {NFS_GANESHA_SUPPORTED_FSALS}."
                                      "Export must specify any one of it.")

        ex_dict["fsal"] = fsal
        # 以本次调用选定的集群为准，覆盖输入字典中的归属。
        ex_dict["cluster_id"] = cluster_id
        # When RDMA is enabled at cluster level, default export transports to tcp, RDMA
        # 同一份服务规格用于确定传输方式和客户端池大小。
        nfs_spec = get_nfs_spec_for_cluster(self.mgr, cluster_id)
        rdma_status = getattr(nfs_spec, "enable_rdma", False)
        # 只有缺省传输列表时才自动加入集群支持的 RDMA。
        if "transports" not in ex_dict and rdma_status:
            ex_dict["transports"] = ["TCP", "RDMA"]
        # 集群未启用或未取得规格时，显式请求 RDMA 会失败。
        elif "RDMA" in ex_dict.get("transports", []) and not rdma_status:
            raise NFSInvalidOperation("Can't set Transport as RDMA as RDMA not enabled at NFS cluster level")

        # 用选定编号构造导出，再校验各项 Ganesha 配置约束。
        export = Export.from_dict(ex_id, ex_dict)
        export.validate(self.mgr)

        # 通过校验后才准备 CephFS 凭据，RGW 凭据另由调用方获取。
        if export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]:
            self._setup_cephfs_export_credentials(
                export, self._clients_per_pool_of_spec(nfs_spec))
        log.debug("Successfully created %s export-%s from dict for cluster %s",
                  fsal_type, ex_id, cluster_id)
        # 此时返回内存对象，导出块尚待调用方保存。
        return export

    # 将 CephFS 创建命令转换为带目录、客户端及传输约束的导出。
    def create_cephfs_export(self,
                             fs_name: str,
                             cluster_id: str,
                             pseudo_path: str,
                             read_only: bool,
                             path: str,
                             squash: str,
                             access_type: str,
                             clients: list = [],
                             sectype: Optional[List[str]] = None,
                             xprtsec: Optional[str] = None,
                             cmount_path: Optional[str] = None,
                             transports: Optional[List[str]] = None,
                             earmark_resolver: Optional[CephFSEarmarkResolver] = None,
                             kmip_key_id: Optional[str] = None
                             ) -> Dict[str, Any]:

        # 先核实真实目录，再检查显式挂载点的覆盖范围。
        validate_cephfs_path(self.mgr, fs_name, path)
        if cmount_path and cmount_path != "/":
            _validate_cmount_path(cmount_path, path)

        # 规范化客户端访问路径，用作集群内查重依据。
        pseudo_path = normalize_path(pseudo_path)
        # Get the protocols based on cluster's enable_nfsv3 setting
        # 根据服务规格决定是否同时允许第三版协议。
        protocols = self._get_cluster_protocols(cluster_id)

        # 将后端挂载参数与导出层的访问限制、传输安全选项分开。
        export_dict = {
            "pseudo": pseudo_path,
            "path": path,
            "access_type": access_type,
            "squash": squash,
            "fsal": {
                "name": NFS_GANESHA_SUPPORTED_FSALS[0],
                "cmount_path": cmount_path,
                "fs_name": fs_name,
            },
            "clients": clients,
            "sectype": sectype,
            "XprtSec": xprtsec,
            "protocols": protocols,
            "kmip_key_id": kmip_key_id
        }
        # 保留未传与显式列表的区别，让公共路径按规格补默认值。
        if transports is not None:
            export_dict["transports"] = transports
        # 只有未占用的伪路径才分配新编号并准备凭据。
        if not self._fetch_export(cluster_id, pseudo_path):
            export = self.create_export_from_dict(
                cluster_id,
                # 从本集群缓存选择首个可用正整数。
                self._gen_export_id(cluster_id),
                export_dict,
                earmark_resolver
            )
            log.debug("creating cephfs export %s", export)
            # 保存对象并挂接公共配置后才返回实际采用的路径和访问模式。
            self._save_export(cluster_id, export)
            result = {
                "bind": export.pseudo,
                "fs": fs_name,
                "path": export.path,
                "cluster": cluster_id,
                "mode": export.access_type,
            }
            return result
        # 重复创建只提示已存在，不走更新分支。
        raise NonFatalError("Export already exists")

    # 将 RGW 桶或用户根目录作为后端创建导出。
    def create_rgw_export(self,
                          cluster_id: str,
                          pseudo_path: str,
                          access_type: str,
                          read_only: bool,
                          squash: str,
                          bucket: Optional[str] = None,
                          user_id: Optional[str] = None,
                          clients: list = [],
                          sectype: Optional[List[str]] = None,
                          xprtsec: Optional[str] = None,
                          transports: Optional[List[str]] = None) -> Dict[str, Any]:
        # 统一伪路径后再与已有导出比较。
        pseudo_path = normalize_path(pseudo_path)

        # 至少提供桶名或用户标识，否则无法确定访问身份。
        if not bucket and not user_id:
            raise ErrorResponse("Must specify either bucket or user_id")

        # Get the protocols based on cluster's enable_nfsv3 setting
        # 沿用目标集群的协议版本选择。
        protocols = self._get_cluster_protocols(cluster_id)

        export_dict = {
            "pseudo": pseudo_path,
            # 仅提供用户时用根路径表示其可访问的桶集合。
            "path": bucket or '/',
            "access_type": access_type,
            "squash": squash,
            "fsal": {
                "name": NFS_GANESHA_SUPPORTED_FSALS[1],
                "user_id": user_id,
            },
            "clients": clients,
            "sectype": sectype,
            "XprtSec": xprtsec,
            "protocols": protocols
        }
        # 未指定传输方式时交给公共构造流程补全。
        if transports is not None:
            export_dict["transports"] = transports
        # 已有伪路径时跳过编号分配和凭据查询。
        if not self._fetch_export(cluster_id, pseudo_path):
            # 用新编号和桶配置构造并校验 RGW 导出。
            export = self.create_export_from_dict(
                cluster_id,
                self._gen_export_id(cluster_id),
                export_dict
            )
            log.debug("creating rgw export %s", export)
            # 先填入桶所有者或指定用户的访问凭据。
            self._create_rgw_export_user(export)
            # 保存带凭据的导出，返回值只包含绑定及访问选项。
            self._save_export(cluster_id, export)
            result = {
                "bind": export.pseudo,
                "path": export.path,
                "cluster": cluster_id,
                "mode": export.access_type,
                "squash": export.squash,
            }
            return result
        # 同名导出已存在时以非致命提示结束。
        raise NonFatalError("Export already exists")

    # 识别新增、原位更新和伪路径改名，按身份变化安排配置切换与旧池回收。
    def _apply_export(
            self,
            cluster_id: str,
            new_export_dict: Dict,
            earmark_resolver: Optional[CephFSEarmarkResolver] = None
    ) -> Dict[str, str]:
        # 先要求真实路径和伪路径两个键都存在。
        for k in ['path', 'pseudo']:
            if k not in new_export_dict:
                raise NFSInvalidOperation(f'Export missing required field {k}')
        # 为首次出现的集群缓存建立空列表，供后续查找和编号。
        if cluster_id not in self.exports:
            self.exports[cluster_id] = []

        # 两种路径都在匹配旧对象前规范化。
        new_export_dict['path'] = normalize_path(new_export_dict['path'])
        new_export_dict['pseudo'] = normalize_path(new_export_dict['pseudo'])

        # 优先按伪路径匹配当前缓存中的导出。
        old_export = self._fetch_export(cluster_id, new_export_dict['pseudo'])
        if old_export:
            # Check if export id matches
            # 同一路径显式给出非零编号时必须与原编号相同。
            if new_export_dict.get('export_id'):
                if old_export.export_id != new_export_dict.get('export_id'):
                    raise NFSInvalidOperation('Export ID changed, Cannot update export')
            else:
                # 未指定有效编号时继承旧编号，确保覆盖原配置对象。
                new_export_dict['export_id'] = old_export.export_id
        # 新伪路径未命中但提供了编号时，还可能是已有导出改名。
        elif new_export_dict.get('export_id'):
            # 直接读取该编号的持久化对象以取得旧伪路径。
            old_export = self._fetch_export_obj(cluster_id, new_export_dict['export_id'])
            if old_export:
                # re-fetch via old pseudo
                # 后续要从缓存删除旧项，因此按旧伪路径取回缓存实例。
                old_export = self._fetch_export(cluster_id, old_export.pseudo)
                assert old_export
                log.debug("export %s pseudo %s -> %s",
                          old_export.export_id, old_export.pseudo, new_export_dict['pseudo'])

        fsal_dict = new_export_dict.get('fsal')
        # 只有 CephFS 后端需要推导挂载根。
        if fsal_dict and fsal_dict['name'] == NFS_GANESHA_SUPPORTED_FSALS[0]:
            # Ensure cmount_path is present in CephFS FSAL block. Updating an
            # export keeps the client it already mounts on, so re-applying an
            # export that predates per-export clients does not move it to a
            # different CephX user. An export moving to a path that client
            # cannot serve has no client to keep, and neither has a new
            # export: both get one of their own at their path.
            # 显式指定挂载根时保留输入，交给公共构造路径检查。
            if not fsal_dict.get('cmount_path'):
                old_cmount_path = old_export.fsal.cmount_path if old_export else None
                # 旧挂载能覆盖新目录时沿用它，以复用原客户端授权。
                if old_cmount_path and _cmount_path_covers(old_cmount_path,
                                                           new_export_dict['path']):
                    new_export_dict['fsal']['cmount_path'] = old_cmount_path
                else:
                    # 新建或移出原挂载范围时改用目标目录作为挂载根。
                    new_export_dict['fsal']['cmount_path'] = new_export_dict['path']

        # Set protocols based on cluster's enable_nfsv3 setting if not explicitly specified
        # 缺少协议列表时重新查当前集群设置，不直接照搬旧导出。
        if 'protocols' not in new_export_dict:
            new_export_dict['protocols'] = self._get_cluster_protocols(cluster_id)

        if old_export:
            # 不允许借同一编号在 CephFS 与 RGW 之间切换。
            if fsal_dict and fsal_dict.get('name') != old_export.fsal.name:
                raise NFSInvalidOperation('FSAL change not allowed')
            # 仅在更新已有导出且提交非空 QoS 块时执行新旧字段对比。
            if new_export_dict.get('qos_block'):
                old_qos = {}
                if old_export.qos_block:
                    # 将缓存中的旧策略转换为字典，供识别原样保留的限额。
                    old_qos = old_export.qos_block.to_dict()
                # 根据当前集群策略校验有变化的控制组。
                export_dict_qos_bw_ops_checks(
                    cluster_id, self.mgr,
                    dict(new_export_dict.get('qos_block', {})), old_qos)

        # 先构造替代对象并准备访问身份，随后才区分保存和覆盖。
        new_export = self.create_export_from_dict(
            cluster_id,
            # 有编号时采用提交或继承的值，缺少该键时使用缓存中的空闲编号。
            new_export_dict.get('export_id', self._gen_export_id(cluster_id)),
            new_export_dict,
            earmark_resolver
        )

        # 未匹配旧对象时走首次挂接流程。
        if not old_export:
            if new_export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[1]:  # only for RGW
                # RGW 需要在写入之前单独取得桶访问凭据。
                self._create_rgw_export_user(new_export)
            # 追加新对象引用并按通知开关发布变更。
            self._save_export(cluster_id, new_export)
            return {"pseudo": new_export.pseudo, "state": "added"}

        # 更新默认需要重启，只有下方 CephFS 条件能取消这一要求。
        need_nfs_service_restart = True
        if old_export.pseudo != new_export.pseudo:
            log.debug('export %s pseudo %s -> %s',
                      new_export.export_id, old_export.pseudo, new_export.pseudo)

        if old_export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]:
            old_fsal = cast(CephFSFSAL, old_export.fsal)
            new_fsal = cast(CephFSFSAL, new_export.fsal)
            # 用户、文件系统、实际路径和伪路径全未变时可仅发通知。
            need_nfs_service_restart = not (old_fsal.user_id == new_fsal.user_id
                                            and old_fsal.fs_name == new_fsal.fs_name
                                            and old_export.path == new_export.path
                                            and old_export.pseudo == new_export.pseudo)

        # RGW 更新保留默认重启要求，并检查身份与密钥的一致性。
        if old_export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[1]:
            old_rgw_fsal = cast(RGWFSAL, old_export.fsal)
            new_rgw_fsal = cast(RGWFSAL, new_export.fsal)
            # 更换用户时保留原 RGW 账号，为新用户重新取得凭据。
            if old_rgw_fsal.user_id != new_rgw_fsal.user_id:
                self._delete_export_user(old_export)
                self._create_rgw_export_user(new_export)
            # 用户不变时禁止直接替换访问标识或密钥。
            elif old_rgw_fsal.access_key_id != new_rgw_fsal.access_key_id:
                raise NFSInvalidOperation('access_key_id change is not allowed')
            elif old_rgw_fsal.secret_access_key != new_rgw_fsal.secret_access_key:
                raise NFSInvalidOperation('secret_access_key change is not allowed')

        # 先从缓存扣除旧导出，后续计数只包含其余使用者。
        self.exports[cluster_id].remove(old_export)

        # 暂记可能失去最后一个使用者的旧池，暂不撤销身份。
        orphaned_pool_fs: Optional[str] = None
        if (old_export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]
                and new_export.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]):
            old_fsal = cast(CephFSFSAL, old_export.fsal)
            new_fsal = cast(CephFSFSAL, new_export.fsal)
            # 依据现存池记录判断原挂载是否关联客户端池。
            old_pool_fs = self._pool_fs_of_export(cluster_id, old_fsal)
            # The replacement keeps the old pool if it still names that
            # filesystem at the default cmount_path: it then carries slot 0 of
            # the pool whether or not the cluster still asks for one.
            # 新导出仍根挂载同一文件系统时继续使用原池。
            new_keeps_pool = (new_fsal.fs_name == old_pool_fs
                              and is_root_cmount(new_fsal.cmount_path))
            # 只有替代项离开旧池且没有其余根挂载时才需要回收。
            if (old_pool_fs
                    and not new_keeps_pool
                    and self.get_export_count_with_same_fsal(
                        "/", cluster_id, old_pool_fs) == 0):
                orphaned_pool_fs = old_pool_fs

        # 不涉及旧池回收时可随覆盖操作立即通知或请求重启。
        if orphaned_pool_fs is None:
            self._update_export(cluster_id, new_export, need_nfs_service_restart)
            return {"pseudo": new_export.pseudo, "state": "updated"}

        # Write the replacement export before revoking the pool it is moving
        # away from. The export object on disk still carries the old pool's
        # credentials until that write lands, so tearing the pool down first
        # would leave a working export unable to authenticate if the write
        # failed. Ganesha is told once, after both changes are persisted, so it
        # never reloads a configuration that is half way through the move.
        # 先持久化替代导出并推迟加载，写入失败时不会进入旧池清理。
        self._update_export(cluster_id, new_export, need_nfs_service_restart,
                            defer_reload=True)
        try:
            # 替代配置写入成功后再移除旧池记录并撤销用户。
            self._cleanup_pool_users_for_fs(cluster_id, orphaned_pool_fs)
        finally:
            # 清理失败也会尝试加载已写入的导出，不能据此认定清理成功。
            self._reload_nfs_service(cluster_id, need_nfs_service_restart)

        # 覆盖、清理及加载调用均正常返回后才报告已更新。
        return {"pseudo": new_export.pseudo, "state": "updated"}

    # 为每次导出操作取得绑定目标集群命名空间的配置访问器。
    def _rados(self, cluster_id: str) -> NFSRados:
        """Return a new NFSRados object for the given cluster id."""
        return NFSRados(self.mgr.rados, cluster_id)

    # 统计同一文件系统和挂载根的 CephFS 导出，供身份回收判断。
    def get_export_count_with_same_fsal(self, cmount_path: str, cluster_id: str, fs_name: str) -> int:
        # 读取包含后端字段的详细列表，计数取决于当前缓存中是否还保留旧项。
        exports = self.list_exports(cluster_id, detailed=True)
        exports_count = 0
        # 逐个匹配后端类型、挂载点和文件系统，缺少挂载字段时按根目录计算。
        for export in exports:
            if (export['fsal']['name'] == 'CEPH'
                    and export['fsal'].get('cmount_path', '/') == cmount_path
                    and export['fsal']['fs_name'] == fs_name):
                exports_count += 1
        return exports_count

    # 在已有导出内新增或局部更新 QoS 块，并通过配置通知生效。
    def update_export_qos(self,
                          cluster_id: str,
                          pseudo_path: str,
                          export_obj: Export,
                          enable_qos: bool,
                          bw_obj: Optional[QOSBandwidthControl] = None,
                          ops_obj: Optional[QOSOpsControl] = None) -> None:
        """Update Export QoS block"""
        # if qos_block does not exists in export create one else update existing block
        # 首次设置时按导出级模式创建，不写入集群级消息间隔。
        if not export_obj.qos_block:
            log.debug(f"Creating new QoS block for export {pseudo_path} of cluster {cluster_id}")
            export_obj.qos_block = QOS(enable_qos=enable_qos, bw_obj=bw_obj, ops_obj=ops_obj)
        else:
            log.debug(f"Updating existing QoS block of export {pseudo_path} of cluster {cluster_id}")
            # 更新总开关后只替换本次提供的控制组。
            export_obj.qos_block.enable_qos = enable_qos
            # 传入关闭状态的对象也会覆盖原带宽组。
            if bw_obj:
                export_obj.qos_block.bw_obj = bw_obj
            # 未传入次数组时保留旧的次数限制。
            if ops_obj:
                export_obj.qos_block.ops_obj = ops_obj

        # 覆盖路径会重新追加缓存项，先移除已原地修改的实例。
        self.exports[cluster_id].remove(export_obj)
        # 仅修改限额不要求服务重启，通知仍受实例开关控制。
        self._update_export(cluster_id, export_obj, False)
        log.debug(f"Successfully updated QoS control config for export {pseudo_path} of cluster {cluster_id}")

    # 为需要修改具体导出的命令返回缓存对象，缺失时抛出业务错误。
    def get_export_obj(self, cluster_id: str, pseudo_path: str) -> Export:
        # 先区分集群不存在和合法集群中未找到伪路径。
        self._validate_cluster_id(cluster_id)
        export = self._fetch_export(cluster_id, pseudo_path)
        # 未命中时返回包含集群和伪路径的资源缺失错误。
        if not export:
            raise NFSObjectNotFound(f"Export {pseudo_path} not found in NFS cluster {cluster_id}")
        return export

    # 启用单个导出的带宽控制，要求集群允许该范围的限额。
    def enable_export_qos_bw(self,
                             cluster_id: str,
                             pseudo_path: str,
                             bw_obj: QOSBandwidthControl
                             ) -> None:
        """
        There are 2 cases to consider, based on QOS type set on cluster level
        1. If combined bandwith control is disabled
            a. If qos_type is pershare, then export_writebw and export_readbw parameters are compulsory
            b. If qos_type is perclient, then can't enable export level qos
            c. If qos_type is pershare_perclient then export_writebw, export_readbw, client_writebw and
               client_readbw are compulsory parameters
        2. If combined bandwidth control is enabled
            a. If qos_type is pershare, then export_rw_bw parameter is compulsory
            b. If qos_type is perclient, then can't enable export level qos
            c. If qos_type is pershare_perclient, then export_rw_bw and client_rw_bw parameters are compulsory
        """
        try:
            # 取得将要原地更新的导出实例。
            export_obj = self.get_export_obj(cluster_id, pseudo_path)
            # 先检查集群开关、控制类型及读写带宽组合。
            export_qos_bw_checks(cluster_id, self.mgr, bw_obj=bw_obj)
            # 打开导出总开关并只替换带宽组。
            self.update_export_qos(cluster_id, pseudo_path, export_obj, True, bw_obj=bw_obj)
            log.debug(f"Successfully enabled QoS bandwidth control for export {pseudo_path} of cluster {cluster_id}")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control failed for {pseudo_path} of {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 查询导出限额时附带集群控制开关，以便区分配置与生效条件。
    def get_export_qos(self, cluster_id: str, pseudo_path: str, ret_bw_in_bytes: bool = False) -> Dict[str, int]:
        try:
            # 从集群配置对象取得全局状态，独立于导出缓存。
            clust_qos_obj = get_cluster_qos_config(cluster_id, self.mgr)
            clust_qos_conf = {}
            if clust_qos_obj:
                # 全局字段加前缀，避免覆盖导出自己的同名开关。
                clust_qos_conf[f'global_{QOSParams.enable_qos.value}'] = clust_qos_obj.enable_qos
                # 只有存在相应子对象时才附带该组的集群开关。
                if clust_qos_obj.bw_obj:
                    clust_qos_conf[f'global_{QOSParams.enable_bw_ctrl.value}'] = clust_qos_obj.bw_obj.enable_bw_ctrl
                if clust_qos_obj.ops_obj:
                    clust_qos_conf[f'global_{QOSParams.enable_iops_ctrl.value}'] = clust_qos_obj.ops_obj.enable_iops_ctrl

            # 再按伪路径定位导出，缺少目标时按资源缺失报告。
            export_obj = self.get_export_obj(cluster_id, pseudo_path)
            if export_obj.qos_block:
                # 按请求转换带宽表示，再合并全局开关。
                qos_block = export_obj.qos_block.to_dict(ret_bw_in_bytes)
                qos_block.update(clust_qos_conf)
                return qos_block
            # 没有导出级配置块时返回空字典，即使集群已配置限额。
            return {}
        except Exception as e:
            log.exception(f"Failed to get QoS configuration for {pseudo_path} of {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 关闭导出带宽组，若次数控制仍在使用则保留总开关。
    def disable_export_qos_bw(self, cluster_id: str, pseudo_path: str) -> None:
        try:
            export_obj = self.get_export_obj(cluster_id, pseudo_path)
            # 只有存在原配置块时才会给后续使用的总开关状态赋值。
            if export_obj.qos_block:
                status = export_obj.qos_block.get_enable_qos_val(disable_bw=True)
            # 用默认关闭的带宽对象替换原限额，缺少状态时异常交给外层包装。
            self.update_export_qos(cluster_id, pseudo_path, export_obj, status, bw_obj=QOSBandwidthControl())
            log.debug(f"Successfully disabled QoS bandwidth control for export {pseudo_path} of cluster {cluster_id}")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control failed for {pseudo_path} of {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 为目标导出启用每秒操作次数限制。
    def enable_export_qos_ops(self, cluster_id: str, pseudo_path: str, ops_obj: QOSOpsControl) -> None:
        try:
            # 先定位现有导出，避免为不存在的路径创建控制组。
            export_obj = self.get_export_obj(cluster_id, pseudo_path)
            # 按集群类型校验导出和客户端两级次数上限。
            export_qos_ops_checks(cluster_id, self.mgr, ops_obj=ops_obj)
            # 开启导出 QoS 并写回次数组，不替换原带宽组。
            self.update_export_qos(cluster_id, pseudo_path, export_obj, True, ops_obj=ops_obj)
            log.debug(f"Successfully enabled QoS IOPS control for export {pseudo_path} of cluster {cluster_id}")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS IOPS control failed for {pseudo_path} of {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 关闭导出的次数控制并按带宽状态决定是否保留总开关。
    def disable_export_qos_ops(self, cluster_id: str, pseudo_path: str) -> None:
        try:
            export_obj = self.get_export_obj(cluster_id, pseudo_path)
            # 查找方法本身已对缺失导出抛错，此处分支再次检查返回值。
            if not export_obj:
                raise NFSObjectNotFound(f"Export {pseudo_path} not found in NFS cluster {cluster_id}")
            # 只有已有配置块才会依据带宽开关计算新状态。
            if export_obj.qos_block:
                status = export_obj.qos_block.get_enable_qos_val(disable_ops=True)
            # 传入关闭的次数对象，若没有原配置块则读取未赋值的状态会失败。
            self.update_export_qos(cluster_id, pseudo_path, export_obj, status, ops_obj=QOSOpsControl())
            log.debug(f"Successfully updated QoS IOPS control for export {pseudo_path} of cluster {cluster_id}")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS IOPS control failed for {pseudo_path} of {cluster_id}")
            raise ErrorResponse.wrap(e)


# 根据集群、文件系统和挂载根生成可重复使用的客户端名称主体。
def get_user_id(cluster_id: str, fs_name: str, cmount_path: str) -> str:
    """
    Generates a unique ID based on the input parameters using SHA-1.

    :param cluster_id: String representing the cluster ID.
    :param fs_name: String representing the file system name.
    :param cmount_path: String representing the complicated mount path.
    :return: A unique ID in the format 'cluster_id.fs_name.<hash>'.
    """
    # 使用实际挂载路径参与命名，导出伪路径改名不改变该输入。
    input_string = f"{cluster_id}:{fs_name}:{cmount_path}"
    hash_hex = hashlib.sha1(input_string.encode('utf-8')).hexdigest()
    # 保留摘要前八个十六进制字符作为短后缀，调用方另加身份前缀。
    unique_id = f"{cluster_id}.{fs_name}.{hash_hex[:8]}"  # Use the first 8 characters of the hash

    return unique_id


# 为同一文件系统的根挂载客户端池生成从零开始的槽位名称。
def get_pool_user_id(cluster_id: str, fs_name: str, index: int) -> str:
    # 所有槽位共享普通根挂载用户的名称主体。
    base = get_user_id(cluster_id, fs_name, '/')
    # 首槽复用原根挂载身份，便于已有导出切换到池模式。
    if index == 0:
        return f"nfs.{base}"
    # 后续槽位追加序号，以便独立管理和轮换各自的凭据。
    return f"nfs.{base}.pool.{index}"
