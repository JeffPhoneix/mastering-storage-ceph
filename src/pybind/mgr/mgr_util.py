import os

from ceph.fs.earmarking import (
    CephFSVolumeEarmarking,
    EarmarkParseError,
    EarmarkTopScope,
    EarmarkException
)

if 'UNITTEST' in os.environ:
    import tests  # noqa

import cephfs
import contextlib
import datetime
import errno
import socket
import time
import logging
import re
import sys
from ipaddress import ip_address
from threading import Lock, Condition
from typing import no_type_check, NewType
from traceback import format_exc as tb_format_exc
import urllib
from functools import wraps
if sys.version_info >= (3, 3):
    from threading import Timer
else:
    from threading import _Timer as Timer

from typing import Tuple, Any, Callable, Optional, Dict, TYPE_CHECKING, TypeVar, List, Iterable, Generator, Generic, Iterator

from ceph.deployment.utils import wrap_ipv6
from ceph.cryptotools.select import get_crypto_caller

T = TypeVar('T')

if TYPE_CHECKING:
    from mgr_module import MgrModule

ConfEntity = NewType('ConfEntity', str)

# 让卷和快照调度客户端保留各自的 mgr 模块类型。
Module_T = TypeVar('Module_T', bound="MgrModule")

(
    BLACK,
    RED,
    GREEN,
    YELLOW,
    BLUE,
    MAGENTA,
    CYAN,
    GRAY
) = range(8)

RESET_SEQ = "\033[0m"
COLOR_SEQ = "\033[1;%dm"
COLOR_DARK_SEQ = "\033[0;%dm"
BOLD_SEQ = "\033[1m"
UNDERLINE_SEQ = "\033[4m"

logger = logging.getLogger(__name__)

# NAME and TAG are taken verbatim from the OCI distribution spec:
#   https://github.com/opencontainers/distribution-spec/blob/main/spec.md
# DIGEST is based on the OCI image-spec descriptor grammar:
#   https://github.com/opencontainers/image-spec/blob/main/descriptor.md
# REGISTRY is a practical heuristic, not defined by either spec.
#
# Catches malformed input.
# Not a full OCI image reference parser.

# distribution-spec, verbatim:
NAME = r"[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*(\/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)*"

# distribution-spec, verbatim:
TAG = r"[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}"

# image-spec descriptor grammar translated literally:
GENERIC_DIGEST_RE = re.compile(
    r"^[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$",
    re.ASCII,
)

# Practical heuristic for hostname[:port].
REGISTRY = r"(?:[a-zA-Z0-9.-]+(?::[0-9]+)?)"

STRICT_KNOWN_DIGESTS = {
    "sha256": re.compile(r"^[a-f0-9]{64}$", re.ASCII),
    "sha512": re.compile(r"^[a-f0-9]{128}$", re.ASCII),
    "blake3": re.compile(r"^[a-f0-9]{64}$", re.ASCII),
}

IMAGE_RE = re.compile(
    rf"""
        ^
        (?:{REGISTRY}/)?
        {NAME}
        (?::{TAG})?
        (?:@(?P<digest>[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-zA-Z0-9=_-]+))?
        $
    """,
    re.VERBOSE | re.ASCII,
)


def is_valid_digest(digest: str) -> bool:
    if not GENERIC_DIGEST_RE.fullmatch(digest):
        return False
    algorithm, encoded = digest.split(":", 1)
    checker = STRICT_KNOWN_DIGESTS.get(algorithm)
    if checker is None:
        return True
    return checker.fullmatch(encoded) is not None


def is_valid_container_image_ref(ref: str) -> bool:
    """Basic sanity check for OCI/Docker-style container image references."""
    m = IMAGE_RE.fullmatch(ref)
    if m is None:
        return False
    digest = m.group("digest")
    return digest is None or is_valid_digest(digest)


class PortAlreadyInUse(Exception):
    pass


# helper function for showing a warning text in
# the terminal
class CLIWarning(str):
    def __new__(cls, content: str) -> "CLIWarning":
        return super().__new__(cls, f"WARNING: {content}")


# 把查图和挂载失败统一成卷操作可转交的错误。
class CephfsConnectionException(Exception):
    # 调用点已按 mgr 命令约定转换错误码，这里保留原符号。
    def __init__(self, error_code: int, error_message: str):
        # 卷操作用负 errno 构造 VolumeException。
        self.errno = error_code
        # 保留文件系统名或底层库给出的失败原因。
        self.error_str = error_message

    # 命令失败时留空标准输出，把原因放在第三项。
    def to_tuple(self) -> Tuple[int, str, str]:
        return self.errno, "", self.error_str

    # 异常转成文本时同时显示返回码和原因。
    def __str__(self) -> str:
        return "{0} ({1})".format(self.errno, self.error_str)


# 在同一计时线程上串行执行清理连接等周期任务。
class RTimer(Timer):
    """
    recurring timer variant of Timer
    """
    # 每次回调返回后才开始下一轮计时，耗时会推迟下次执行。
    @no_type_check
    def run(self):
        try:
            # 只在轮首检查取消事件，已进入等待的这一轮仍会调用回调。
            while not self.finished.is_set():
                # 按秒等待，取消也会提前唤醒，这里没有检查等待的返回值。
                self.finished.wait(self.interval)
                # 沿用 Timer 保存的参数，回调未结束时不会并发启动下一轮。
                self.function(*self.args, **self.kwargs)
        # 异常在循环外重新抛出，当前计时线程不会再重试。
        except Exception:
            logger.error(f'exception encountered in RTimer instance "{self}":'
                         f'\n{tb_format_exc()}')
            raise


# 卷后台线程借此等待作业队列锁，单次超时后仍继续竞争。
@contextlib.contextmanager
def lock_timeout_log(lock: Lock, timeout: int = 5) -> Iterator[None]:
    # 从首次尝试起累计墙钟秒数，重试不重置起点。
    start = time.time()
    # 累计超过三十秒才提示可能死锁，每次进入上下文最多提示一次。
    WARN_AFTER = 30
    warned = False
    while True:
        logger.debug("locking {} with {} timeout".format(lock, timeout))
        # timeout 只限制本轮取锁的秒数，失败时不能进入临界区。
        if lock.acquire(timeout=timeout):
            logger.debug("locked {}".format(lock))
            # 持锁交给调用方选取作业或更新延期状态。
            yield
            # 释放不在 finally 中，临界区向外抛异常时会跳过此处。
            lock.release()
            break
        now = time.time()
        # 仅在一次取锁失败后检查阈值，告警本身不会终止等待。
        if not warned and now - start > WARN_AFTER:
            logger.info("possible deadlock acquiring {}".format(lock))
            warned = True


# 按文件系统名缓存挂载，同一卷的并发操作可以共享一个句柄。
class CephfsConnectionPool(object):
    # 每条连接把一次挂载、创建时的文件系统身份和借用计数放在一起。
    class Connection(object):
        # 构造时先解析卷名，真正挂载由 connect 完成。
        def __init__(self, mgr: Module_T, fs_name: str):
            # 挂载前尚无客户端，断开成功后也清除此引用。
            self.fs: Optional["cephfs.LibCephFS"] = None
            # 从所属模块读取集群视图并复用它的 RADOS 连接。
            self.mgr = mgr
            # 池按名称分组，挂载时也用这个名称选择文件系统。
            self.fs_name = fs_name
            # 池锁下统计尚未归还的借用次数，同一挂载可有多个借用者。
            self.ops_in_progress = 0
            # 初值为创建时的墙钟秒数，之后按最近一次借出时间计算空闲。
            self.last_used = time.time()
            # 保存当时的 ID，以便识别删除后又同名创建的卷。
            self.fs_id = self.get_fs_id()

        # 从 mgr 当前持有的 FSMap 查身份，查不到时阻止按旧名称建连。
        def get_fs_id(self) -> int:
            # 读取的是 mgr 收到并保存的映射，本次查询不向监视器请求刷新。
            fs_map = self.mgr.get('fs_map')
            # 名称位于各卷的 MDSMap 中，身份取外层文件系统条目的 ID。
            for fs in fs_map['filesystems']:
                if fs['mdsmap']['fs_name'] == self.fs_name:
                    return fs['id']
            # 遍历完仍无匹配项时，调用方可按卷不存在返回。
            raise CephfsConnectionException(
                -errno.ENOENT, "FS '{0}' not found".format(self.fs_name))

        # 在释放池锁前登记借用，避免清理线程把刚选中的挂载当作空闲。
        def get_fs_handle(self) -> "cephfs.LibCephFS":
            # 归还时不更新时间，长操作结束后可能立即满足回收时限。
            self.last_used = time.time()
            self.ops_in_progress += 1
            return self.fs

        # 每次归还只抵消一次借用，最后一位借用者负责唤醒等待方。
        def put_fs_handle(self, notify: Callable) -> None:
            # 计数已为零时再归还会破坏空闲判断。
            assert self.ops_in_progress > 0
            self.ops_in_progress -= 1
            # 仍有人使用时不能拆除挂载，无需通知等待计数归零的线程。
            if self.ops_in_progress == 0:
                notify()

        # 可选地等待借用结束，再根据此时的文件系统身份选择断开方式。
        def del_fs_handle(self, waiter: Optional[Callable]) -> None:
            # 未传等待函数时要求调用方已确认计数为零。
            if waiter:
                # 条件变量由全池共用，醒来后须重新核对本连接的计数。
                while self.ops_in_progress != 0:
                    # 等待期间释放池锁，返回时已重新持锁。
                    waiter()
            # 等待期间卷可能已被删除或重建，拆除前重新查图。
            if self.is_connection_valid():
                self.disconnect()
            else:
                # 旧身份已无法确认时直接中止原挂载的 MDS 连接。
                self.abort()

        # 只比较创建时和当前查到的 ID，不探测 MDS 会话健康状态。
        def is_connection_valid(self) -> bool:
            # 查询抛出任何异常都会留下空值，使旧连接无法通过校验。
            fs_id = None
            try:
                fs_id = self.get_fs_id()
            except:  # noqa
                # the filesystem does not exist now -- connection is not valid.
                pass
            logger.debug("self.fs_id={0}, fs_id={1}".format(self.fs_id, fs_id))
            return self.fs_id == fs_id

        # 既要无人借用，也要距最近借出至少 timeout 秒。
        def is_connection_idle(self, timeout: float) -> bool:
            return (self.ops_in_progress == 0 and ((time.time() - self.last_used) >= timeout))

        # 在池锁内完成初始化、挂载和地址登记，成功后外层才把连接加入池。
        def connect(self) -> None:
            # 不允许替换仍有调用方使用的客户端。
            assert self.ops_in_progress == 0
            logger.debug("Connecting to cephfs '{0}'".format(self.fs_name))
            # 复用模块的 RADOS 实例，为本次挂载单独创建文件系统客户端。
            self.fs = cephfs.LibCephFS(rados_inst=self.mgr.rados)
            logger.debug("Setting user ID and group ID of CephFS mount as root...")
            # 在初始化前把挂载使用的用户和组都设为根身份。
            self.fs.conf_set("client_mount_uid", "0")
            self.fs.conf_set("client_mount_gid", "0")
            # 关闭客户端的池权限预检查和配额检查，服务端授权仍独立生效。
            self.fs.conf_set("client_check_pool_perm", "false")
            self.fs.conf_set("client_quota", "false")
            # 管理操作需要访问对子卷普通客户端隐藏的快照。
            self.fs.conf_set("client_respect_subvolume_snapshot_visibility",
                             "false")
            # Read and write ciphertext. Do not mint a new fscrypt nonce or
            # alternate_name; cptree copies those from the source inode.
            # 复制加密目录树时按密文读写，同时让复制方能取得备用文件名。
            self.fs.conf_set("client_fscrypt_as", "false")
            self.fs.conf_set("client_alternate_name_visible", "true")
            logger.debug("CephFS initializing...")
            # 配置齐备后初始化客户端，随后才能按名称挂载。
            self.fs.init()
            logger.debug("CephFS mounting...")
            # 显式传入 UTF-8 卷名，避免挂载到默认文件系统。
            self.fs.mount(filesystem_name=self.fs_name.encode('utf-8'))
            logger.debug("Connection to cephfs '{0}' complete".format(self.fs_name))
            # None 沿用当前模块名，False 让注册表保留该模块其他挂载的地址。
            self.mgr._ceph_register_client(None, self.fs.get_addrs(), False)

        # 正常卸载后按模块名和原客户端地址撤销登记。
        def disconnect(self) -> None:
            try:
                # 仅拆除仍持有客户端且已无人使用的挂载。
                assert self.fs
                assert self.ops_in_progress == 0
                logger.info("disconnecting from cephfs '{0}'".format(self.fs_name))
                # shutdown 会销毁挂载句柄，必须预先取出用于注销的地址。
                addrs = self.fs.get_addrs()
                self.fs.shutdown()
                # 只移除匹配的地址条目，其他并发挂载继续保留。
                self.mgr._ceph_unregister_client(None, addrs)
                self.fs = None
            # 任一步失败都向删除方传播，已经完成的卸载不会回滚。
            except Exception as e:
                logger.debug("disconnect: ({0})".format(e))
                raise

        # 卷身份失效时中止 MDS 连接，此路径没有显式注销模块客户端地址。
        def abort(self) -> None:
            # 即便卷已消失，也要求借用者全部退出。
            assert self.fs
            assert self.ops_in_progress == 0
            logger.info("aborting connection from cephfs '{0}'".format(self.fs_name))
            # 成功后绑定层回到已初始化状态，失败则抛错并跳过下方清空引用。
            self.fs.abort_conn()
            logger.info("abort done from cephfs '{0}'".format(self.fs_name))
            self.fs = None

    # TODO: make this configurable
    # 清理线程首次扫描前和每轮扫描后的等待间隔设为三十秒。
    TIMER_TASK_RUN_INTERVAL = 30.0   # seconds
    # 距上次借出满六十秒后，无人使用的连接才可在扫描时回收。
    CONNECTION_IDLE_INTERVAL = 60.0  # seconds
    # 每卷最多保留五条连接，达到上限后仍可继续借用。
    MAX_CONCURRENT_CONNECTIONS = 5   # max number of concurrent connections per volume

    # 每个客户端拥有独立的连接表、同步对象和清理线程。
    def __init__(self, mgr: Module_T):
        # 新连接从此模块取得集群映射和 RADOS 实例。
        self.mgr = mgr
        # 键为卷名，值为该卷已入池的连接列表，移除最后一项后仍保留键。
        self.connections: Dict[str, List[CephfsConnectionPool.Connection]] = {}
        # 全池共用一把锁，借还与清理互斥，某卷挂载期间其他卷也要等待。
        self.lock = Lock()
        # 让归还方更新计数和删除方检查计数使用同一把池锁。
        self.cond = Condition(self.lock)
        # 定时器保存绑定方法，启动后由计时线程调用扫描入口。
        self.timer_task = RTimer(CephfsConnectionPool.TIMER_TASK_RUN_INTERVAL,
                                 self.cleanup_connections)
        self.timer_task.start()

    # 分两步找出并删除空闲连接，避免遍历中修改原列表而漏项。
    def cleanup_connections(self) -> None:
        # 从筛选到拆除始终持锁，期间借用方不能重新选中候选连接。
        with self.lock:
            logger.debug("scanning for idle connections...")
            # 同时保存卷名和对象，便于从正确的卷列表摘除。
            idle_conns = []
            for fs_name, connections in self.connections.items():
                logger.debug(f'fs_name ({fs_name}) connections ({connections})')
                # 同卷各次挂载独立计时，只回收已过期且借用数为零的条目。
                for connection in connections:
                    if connection.is_connection_idle(CephfsConnectionPool.CONNECTION_IDLE_INTERVAL):
                        idle_conns.append((fs_name, connection))
            # Log only if there are idle connections to clean up
            if len(idle_conns) > 0:
                logger.debug(f'cleaning up connections: {idle_conns}')
                # 已在锁内确认无人使用，逐条拆除时无需等待归还。
                for idle_conn in idle_conns:
                    self._del_connection(idle_conn[0], idle_conn[1])
            else:
                logger.debug("No idle connections to clean up.")

    # 优先复用空闲挂载，其次新建，满额才共享借用次数最少的连接。
    def get_fs_handle(self, fs_name: str) -> "cephfs.LibCephFS":
        # 选取、扩容和登记借用在同一临界区内，防止并发请求同时占用最后一个名额。
        with self.lock:
            try:
                # 空列表没有共享候选，有连接时再以首项的借用数为比较基准。
                min_shared = 0
                shared_connection = None
                # 首次访问即创建卷名键，即使后续挂载失败也会留下空列表。
                connections = self.connections.setdefault(fs_name, [])
                logger.debug(f'[get] volume: ({fs_name}) connection: ({connections})')
                if connections:
                    min_shared = connections[0].ops_in_progress
                    shared_connection = connections[0]
                # 遍历副本，遇到失效挂载时可直接从原列表删除。
                for connection in list(connections):
                    logger.debug(f'[get] connection: {connection} usage: {connection.ops_in_progress}')
                    # 只有无人借用时才检查身份并视情况拆除旧连接。
                    if connection.ops_in_progress == 0:
                        # 同名卷仍对应原 ID 时，无需重新挂载。
                        if connection.is_connection_valid():
                            logger.debug(f'[get] connection ({connection}) can be reused')
                            # 先更新借出时间和计数，再将句柄交给调用方。
                            return connection.get_fs_handle()
                        else:
                            # filesystem id changed beneath us (or the filesystem does not exist).
                            # this is possible if the filesystem got removed (and recreated with
                            # same name) via "ceph fs rm/new" mon command.
                            logger.warning(f'[get] filesystem id changed for volume ({fs_name}), disconnecting ({connection})')
                            # note -- this will mutate @connections too
                            # 释放旧连接的名额后继续寻找可用挂载。
                            self._del_connection(fs_name, connection)
                    else:
                        # 借用数相同时保留先遇到的候选，忙连接在此不复查卷 ID。
                        if connection.ops_in_progress < min_shared:
                            min_shared = connection.ops_in_progress
                            shared_connection = connection
                # when we end up here, there are no "free" connections. so either spin up a new
                # one or share it.
                # 按删除失效项后的实际数量判断能否扩容。
                if len(connections) < CephfsConnectionPool.MAX_CONCURRENT_CONNECTIONS:
                    logger.debug('[get] spawning new connection since no connection is unused and we still have room for more')
                    # 先查当前卷 ID，卷不存在时在创建底层客户端前退出。
                    connection = CephfsConnectionPool.Connection(self.mgr, fs_name)
                    # 挂载或登记失败时不会执行后续入池操作。
                    connection.connect()
                    # 入池后立即记下首次借用，归还方才能按句柄找到它。
                    self.connections[fs_name].append(connection)
                    return connection.get_fs_handle()
                else:
                    # 满额且没有空闲项时必有忙连接，直接共享而不排队等待。
                    assert shared_connection is not None
                    logger.debug(f'[get] using shared connection ({shared_connection})')
                    return shared_connection.get_fs_handle()
            # 只转换绑定层的错误，查图时构造的连接异常直接向上传播。
            except cephfs.Error as e:
                # try to provide a better error string if possible
                # 底层报告目标不存在时补上本次请求的卷名。
                if e.args[0] == errno.ENOENT:
                    raise CephfsConnectionException(
                        -errno.ENOENT, "FS '{0}' not found".format(fs_name))
                # 其余错误把正 errno 转成命令返回的负值，并沿用底层说明。
                raise CephfsConnectionException(-e.args[0], e.args[1])

    # 归还时仅搜索指定卷仍在池内的挂载，找不到匹配项就直接结束。
    def put_fs_handle(self, fs_name: str, fs_handle: cephfs.LibCephFS) -> None:
        # 持池锁匹配句柄并减计数，防止清理线程在两步之间移除连接。
        with self.lock:
            connections = self.connections.get(fs_name, [])
            for connection in connections:
                # 同卷可有多次挂载，只抵消实际借出的那条连接的计数。
                if connection.fs == fs_handle:
                    logger.debug(f'[put] connection: {connection} usage: {connection.ops_in_progress}')
                    # 计数归零才通知所有等待者，各自重新检查目标连接。
                    connection.put_fs_handle(notify=lambda: self.cond.notifyAll())

    # 调用方持有池锁，先从可借列表摘除连接，再尝试拆除挂载。
    def _del_connection(self, fs_name: str, connection: Connection, wait: bool = False) -> None:
        # 摘除后归还路径也找不到该连接，若仍有借用，计数可能一直无法归零。
        self.connections[fs_name].remove(connection)
        # 仅等待模式会通过条件变量暂时释放池锁，拆除失败也不会自动重新入池。
        connection.del_fs_handle(waiter=None if not wait else lambda: self.cond.wait())

    # 逐个删除快照中的连接，等待期间新加入的挂载不在本轮范围内。
    def _del_connections(self, fs_name: str, wait: bool = False) -> None:
        for connection in list(self.connections.get(fs_name, [])):
            self._del_connection(fs_name, connection, wait)

    # 删除卷前由卷客户端传入 wait=True，默认模式要求连接已无人使用。
    def del_connections(self, fs_name: str, wait: bool = False) -> None:
        with self.lock:
            self._del_connections(fs_name, wait)

    # 关闭客户端时按卷请求等待所有借用结束，调用方需先阻止新请求。
    def del_all_connections(self) -> None:
        with self.lock:
            # 只处理进入关闭流程时已知的卷名，等待期间池锁可能暂时释放。
            for fs_name in list(self.connections.keys()):
                logger.info("waiting for pending ops for '{}'".format(fs_name))
                self._del_connections(fs_name, wait=True)
                logger.info("pending ops completed for '{}'".format(fs_name))
            # no new connections should have been initialized since its
            # guarded on shutdown.
            # 这里断言卷名键也已清空，但上面的删除只移除列表元素，空列表仍占一个键。
            assert len(self.connections) == 0


# 为卷管理和快照调度提供挂载池及直接读取 FSMap 的查询接口。
class CephfsClient(Generic[Module_T]):
    # 绑定所属模块，并在构造连接池时启动定期清理。
    def __init__(self, mgr: Module_T):
        # 查询卷信息时从该模块获取当前映射。
        self.mgr = mgr
        # 同一客户端的多次 open_filesystem 共用这张连接表。
        self.connection_pool = CephfsConnectionPool(self.mgr)

    # 此处仅请求拆除连接，没有取消池的定时器或设置拒绝借用的标志。
    def shutdown(self) -> None:
        logger.info("shutting down")
        # second, delete all libcephfs handles from connection pool
        self.connection_pool.del_all_connections()

    # 按名称返回 FSMap 中的文件系统条目，查询本身不会借出挂载句柄。
    def get_fs(self, fs_name: str) -> Optional["cephfs.LibCephFS"]:
        fs_map = self.mgr.get('fs_map')
        # 逐卷匹配 MDSMap 中的名称，未命中时让查询方自行处理缺失。
        for fs in fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == fs_name:
                return fs
        return None

    # 列出该卷 MDSMap 的全部 info 名称，不额外按守护进程状态筛选。
    def get_mds_names(self, fs_name: str) -> List[str]:
        fs = self.get_fs(fs_name)
        # 卷不存在和卷内没有 MDS 条目都返回空列表。
        if fs is None:
            return []
        return [mds['name'] for mds in fs['mdsmap']['info'].values()]

    # 快照调度按返回的元数据池 ID 打开 RADOS 上下文。
    def get_metadata_pool(self, fs_name: str) -> Optional[str]:
        fs = self.get_fs(fs_name)
        # 仅在找到卷时读取池标识，卷缺失用 None 表示。
        if fs:
            return fs['mdsmap']['metadata_pool']
        return None

    # 快照调度用一次映射读取枚举需要恢复调度的卷名。
    def get_all_filesystems(self) -> List[str]:
        fs_list: List[str] = []
        fs_map = self.mgr.get('fs_map')
        # 没有文件系统时保留空列表，否则按映射原顺序收集名称。
        if fs_map['filesystems']:
            for fs in fs_map['filesystems']:
                fs_list.append(fs['mdsmap']['fs_name'])
        return fs_list


# 让 NFS 和 SMB 按路径读写 CephFS 用途标记，并检查标记所属的服务。
class CephFSEarmarkResolver:
    # 调用方可传入已有客户端以共享连接池。
    def __init__(self, mgr: Module_T, *, client: Optional[CephfsClient] = None) -> None:
        # 保留所属模块引用，未提供客户端时用该模块建立挂载池。
        self._mgr = mgr
        self._cephfs_client = client or CephfsClient(mgr)

    # 约定首段为 volumes，后续两个位置分别对应子卷组和子卷。
    def _extract_path_component(self, path: str, index: int) -> Optional[str]:
        """
        Extracts a specific component from the path based on the given index.

        :param path: The path in the format '/volumes/{subvolumegroup}/{subvolume}/..'
        :param index: The index of the component to extract (1 for subvolumegroup, 2 for subvolume)
        :return: The component at the specified index
        """
        # 仅去掉两端斜杠，内部的连续斜杠仍会留下空段。
        parts = path.strip('/').split('/')
        # 长度检查仅覆盖下方使用的下标 1 和 2，其他布局返回空值。
        if len(parts) >= 3 and parts[0] == "volumes":
            return parts[index]
        return None

    # 取 volumes 后的组名，保留路径中的原始拼写。
    def _fetch_subvolumegroup_from_path(self, path: str) -> Optional[str]:
        """
        Extracts and returns the subvolume group name from the given path.

        :param path: The path in the format '/volumes/{subvolumegroup}/{subvolume}/..'
        :return: The subvolume group name
        """
        return self._extract_path_component(path, 1)

    # 取组名后的子卷名，忽略更深的目录层次。
    def _fetch_subvolume_from_path(self, path: str) -> Optional[str]:
        """
        Extracts and returns the subvolume name from the given path.

        :param path: The path in the format '/volumes/{subvolumegroup}/{subvolume}/..'
        :return: The subvolume name
        """
        return self._extract_path_component(path, 2)

    # 在一次借用内访问指定路径的用途扩展属性，直接使用传入路径。
    def _manage_earmark(self, path: str, volume: str, operation: str, earmark: Optional[str] = None) -> Optional[str]:
        """
        Manages (get or set) the earmark for a subvolume based on the provided parameters.

        :param path: The path of the subvolume
        :param volume: The volume name
        :param earmark: The earmark to set (None if only getting the earmark)
        :return: The earmark if getting, otherwise None
        """
        # 借用失败发生在下方异常捕获范围之外，连接错误会交给调用方。
        with open_filesystem(self._cephfs_client, volume) as fs:
            # 将挂载和路径绑定到同一属性操作对象。
            earmark_manager = CephFSVolumeEarmarking(fs, path)
            try:
                # None 表示未提供写入值，空字符串则允许清除原标记。
                if operation == 'set' and earmark is not None:
                    # 由下层校验用途格式并写入 user.ceph.subvolume.earmark。
                    earmark_manager.set_earmark(earmark)
                    return None
                # 读取保留完整标记，属性不存在时下层返回空字符串。
                elif operation == 'get':
                    return earmark_manager.get_earmark()
            # 标记操作失败只记日志并返回 None，写入方无法据此区分成功和失败。
            except EarmarkException as e:
                logger.error(f"Failed to manage earmark: {e}")
                return None
        # 未识别的操作或缺少写入值时不访问属性。
        return None

    # NFS 检查导出路径时用返回值判断是否已有用途标记。
    def get_earmark(self, path: str, volume: str) -> Optional[str]:
        """
        Get earmark for a subvolume.
        """
        return self._manage_earmark(path, volume, 'get')

    # 写入独立于先前读取，两次调用之间没有持锁比较旧值。
    def set_earmark(self, path: str, volume: str, earmark: str) -> None:
        """
        Set earmark for a subvolume.
        """
        self._manage_earmark(path, volume, 'set', earmark)

    # 只判断顶层用途是否相同，不比较 SMB 集群等下级字段。
    def check_earmark(self, earmark: str, top_level_scope: EarmarkTopScope) -> bool:
        """
        Check if the earmark belongs to the mentioned top level scope.

        :param earmark: The earmark string to check.
        :param top_level_scope: The expected top level scope.
        :return: True if the earmark matches the top level scope, False otherwise.
        """
        try:
            # 按点分段解析，空标记没有可匹配的顶层用途。
            parsed = CephFSVolumeEarmarking.parse_earmark(earmark)
            if parsed is None:
                return False
            return parsed.top == top_level_scope
        # 未知用途或空分段均视为不匹配，导出方可据此拒绝用途冲突的路径。
        except EarmarkParseError:
            return False


# 协调默认元数据池的准备工作，实际池操作由 nvmeof 模块执行。
class NvmeofMetadataPoolHelper:
    # 保留发起请求的模块，用于查阅 MgrMap 和跨模块调用。
    def __init__(self, mgr: "MgrModule") -> None:
        self.mgr = mgr

    # 按 mgr 所见的启用配置判断，不能据此确认模块已经加载完成。
    def is_module_enabled(self, module: str) -> bool:
        mgr_map = self.mgr.get('mgr_map')
        # 显式启用或当前发行版规定常驻均可，缺失的列表按空集合处理。
        return (
            module in mgr_map.get('modules', [])
            or module in mgr_map.get('always_on_modules', {}).get(self.mgr.release_name, [])
        )

    # 启用条件不满足时在发出建池请求前向编排调用方报错。
    def create_pool_if_needed(self) -> None:
        from orchestrator import OrchestratorError

        if not self.is_module_enabled('nvmeof'):
            raise OrchestratorError(
                'NVMe-oF support requires the nvmeof manager module to be enabled before proceeding. '
                'Enable it with: ceph mgr module enable nvmeof'
            )
        # 目标模块仅在池不存在时创建并启用应用标记，跨模块调用失败向上传播。
        self.mgr.remote('nvmeof', 'create_pool_if_not_exists')


# 将一次借用限定在调用方的上下文内，业务操作期间不持有池锁。
@contextlib.contextmanager
def open_filesystem(fsc: CephfsClient, fs_name: str) -> Generator["cephfs.LibCephFS", None, None]:
    """
    Open a volume with shared access.
    This API is to be used as a context manager.

    :param fsc: cephfs client instance
    :param fs_name: fs name
    :return: yields a fs handle (ceph filesystem handle)
    """
    # 成功借出后才进入清理范围，获取失败时没有对应的归还操作。
    fs_handle = fsc.connection_pool.get_fs_handle(fs_name)
    try:
        # 交给调用方的挂载可能同时被其他操作使用，独占访问由上层另行加锁。
        yield fs_handle
    finally:
        # 正常返回和异常退出都按原卷名和句柄归还，实际卸载由连接池决定。
        fsc.connection_pool.put_fs_handle(fs_name, fs_handle)


def colorize(msg: str, color: int, dark: bool = False) -> str:
    """
    Decorate `msg` with escape sequences to give the requested color
    """
    return (COLOR_DARK_SEQ if dark else COLOR_SEQ) % (30 + color) \
        + msg + RESET_SEQ


def bold(msg: str) -> str:
    """
    Decorate `msg` with escape sequences to make it appear bold
    """
    return BOLD_SEQ + msg + RESET_SEQ


def format_units(n: int, width: int, colored: bool, decimal: bool) -> str:
    """
    Format a number without units, so as to fit into `width` characters, substituting
    an appropriate unit suffix.

    Use decimal for dimensionless things, use base 2 (decimal=False) for byte sizes/rates.
    """

    factor = 1000 if decimal else 1024
    units = [' ', 'k', 'M', 'G', 'T', 'P', 'E']
    unit = 0
    while len("%s" % (int(n) // (factor**unit))) > width - 1:
        unit += 1

    if unit > 0:
        truncated_float = ("%f" % (n / (float(factor) ** unit)))[0:width - 1]
        if truncated_float[-1] == '.':
            truncated_float = " " + truncated_float[0:-1]
    else:
        truncated_float = "%{wid}d".format(wid=width - 1) % n
    formatted = "%s%s" % (truncated_float, units[unit])

    if colored:
        if n == 0:
            color = BLACK, False
        else:
            color = YELLOW, False
        return bold(colorize(formatted[0:-1], color[0], color[1])) \
            + bold(colorize(formatted[-1], YELLOW, False))
    else:
        return formatted


def format_dimless(n: int, width: int, colored: bool = False) -> str:
    return format_units(n, width, colored, decimal=True)


def format_bytes(n: int, width: int, colored: bool = False) -> str:
    return format_units(n, width, colored, decimal=False)


def test_port_allocation(addr: str, port: int) -> None:
    """Checks if the port is available
    :raises PortAlreadyInUse: in case port is already in use
    :raises Exception: any generic error other than port already in use
    If no exception is raised, the port can be assumed available
    """
    try:
        ip_version = ip_address(addr).version
        addr_family = socket.AF_INET if ip_version == 4 else socket.AF_INET6
        sock = socket.socket(addr_family, socket.SOCK_STREAM)
        sock.bind((addr, port))
        sock.close()
    except socket.error as e:
        if e.errno == errno.EADDRINUSE:
            raise PortAlreadyInUse
        else:
            raise e


def merge_dicts(*args: Dict[T, Any]) -> Dict[T, Any]:
    """
    >>> merge_dicts({1:2}, {3:4})
    {1: 2, 3: 4}

    You can also overwrite keys:
    >>> merge_dicts({1:2}, {1:4})
    {1: 4}

    :rtype: dict[str, Any]
    """
    ret = {}
    for arg in args:
        ret.update(arg)
    return ret


def get_default_addr():
    # type: () -> str
    def is_ipv6_enabled() -> bool:
        try:
            sock = socket.socket(socket.AF_INET6)
            with contextlib.closing(sock):
                sock.bind(("::1", 0))
                return True
        except (AttributeError, socket.error):
            return False

    try:
        return get_default_addr.result  # type: ignore
    except AttributeError:
        result = '::' if is_ipv6_enabled() else '0.0.0.0'
        get_default_addr.result = result  # type: ignore
        return result


def build_url(host: str, scheme: Optional[str] = None, port: Optional[int] = None, path: str = '') -> str:
    """
    Build a valid URL. IPv6 addresses specified in host will be enclosed in brackets
    automatically.

    >>> build_url('example.com', 'https', 443)
    'https://example.com:443'

    >>> build_url(host='example.com', port=443)
    '//example.com:443'

    >>> build_url('fce:9af7:a667:7286:4917:b8d3:34df:8373', port=80, scheme='http')
    'http://[fce:9af7:a667:7286:4917:b8d3:34df:8373]:80'

    >>> build_url('example.com', 'https', 443, path='/metrics')
    'https://example.com:443/metrics'


    :param scheme: The scheme, e.g. http, https or ftp.
    :type scheme: str
    :param host: Consisting of either a registered name (including but not limited to
                 a hostname) or an IP address.
    :type host: str
    :type port: int
    :rtype: str
    """
    netloc = wrap_ipv6(host)
    if port:
        netloc += ':{}'.format(port)
    pr = urllib.parse.ParseResult(
        scheme=scheme if scheme else '',
        netloc=netloc,
        path=path,
        params='',
        query='',
        fragment='')
    return pr.geturl()


class ServerConfigException(Exception):
    pass


def create_self_signed_cert(organisation: str = 'Ceph',
                            common_name: str = 'mgr',
                            dname: Optional[Dict[str, str]] = None) -> Tuple[str, str]:
    """Returns self-signed PEM certificates valid for 10 years.

    The optional dname parameter provides complete control of the cert/key
    creation by supporting all valid RDNs via a dictionary. However, if dname
    is not provided the default O and CN settings will be applied.

    :param organisation: String representing the Organisation(O) RDN (default='Ceph')
    :param common_name: String representing the Common Name(CN) RDN (default='mgr')
    :param dname: Optional dictionary containing RDNs to use for crt/key generation

    :return: ssl crt and key in utf-8 format

    :raises ValueError: if the dname parameter received contains invalid RDNs

    """

    # RDN = Relative Distinguished Name
    valid_RDN_list = ['C', 'ST', 'L', 'O', 'OU', 'CN', 'emailAddress']

    if dname:
        # dname received, so check it contains valid RDNs
        if not all(field in valid_RDN_list for field in dname):
            raise ValueError("Invalid DNAME received. Valid DNAME fields are {}".format(', '.join(valid_RDN_list)))
    else:
        dname = {"O": organisation, "CN": common_name}

    cc = get_crypto_caller()
    pkey = cc.create_private_key()
    cert = cc.create_self_signed_cert(dname, pkey)
    return cert, pkey


def certificate_days_to_expire(crt: str) -> int:
    try:
        cc = get_crypto_caller()
        return cc.certificate_days_to_expire(crt)
    except ValueError as err:
        raise ServerConfigException(f'Invalid certificate: {err}')


def verify_cacrt(cert_fname):
    # type: (str) -> None
    """Basic validation of a ca cert"""

    if not cert_fname:
        raise ServerConfigException("CA cert not configured")
    if not os.path.isfile(cert_fname):
        raise ServerConfigException("Certificate {} does not exist".format(cert_fname))

    try:
        with open(cert_fname) as f:
            certificate_days_to_expire(f.read())
    except ValueError as e:
        raise ServerConfigException(
            'Invalid certificate {}: {}'.format(cert_fname, str(e)))


def get_cert_issuer_info(crt: str) -> Tuple[Optional[str], Optional[str]]:
    """Basic validation of a ca cert"""
    cc = get_crypto_caller()
    try:
        return cc.get_cert_issuer_info(crt)
    except ValueError as err:
        raise ServerConfigException(f'Invalid certificate key: {err}')


def verify_tls(crt, key):
    # type: (str, str) -> int
    cc = get_crypto_caller()
    try:
        days_to_expiration = cc.certificate_days_to_expire(crt)
        cc.verify_tls(crt, key)
    except ValueError as err:
        raise ServerConfigException(str(err))
    return days_to_expiration


def verify_tls_files(cert_fname, pkey_fname):
    # type: (str, str) -> None
    """Basic checks for TLS certificate and key files

    Do some validations to the private key and certificate:
    - Check the type and format
    - Check the certificate expiration date
    - Check the consistency of the private key
    - Check that the private key and certificate match up

    :param cert_fname: Name of the certificate file
    :param pkey_fname: name of the certificate public key file

    :raises ServerConfigException: An error with a message

    """

    if not cert_fname or not pkey_fname:
        raise ServerConfigException('no certificate configured')

    verify_cacrt(cert_fname)

    if not os.path.isfile(pkey_fname):
        raise ServerConfigException('private key %s does not exist' % pkey_fname)

    if not os.path.isfile(cert_fname):
        raise ServerConfigException('certificate %s does not exist' % cert_fname)

    try:
        with open(pkey_fname) as key_file, open(cert_fname) as cert_file:
            verify_tls(cert_file.read(), key_file.read())
    except (ServerConfigException) as e:
        raise ServerConfigException({e})


def get_most_recent_rate(rates: Optional[List[Tuple[float, float]]]) -> float:
    """ Get most recent rate from rates

    :param rates: The derivative between all time series data points [time in seconds, value]
    :type rates: list[tuple[int, float]]

    :return: The last derivative or 0.0 if none exists
    :rtype: float

    >>> get_most_recent_rate(None)
    0.0
    >>> get_most_recent_rate([])
    0.0
    >>> get_most_recent_rate([(1, -2.0)])
    -2.0
    >>> get_most_recent_rate([(1, 2.0), (2, 1.5), (3, 5.0)])
    5.0
    """
    if not rates:
        return 0.0
    return rates[-1][1]


def get_time_series_rates(data: List[Tuple[float, float]]) -> List[Tuple[float, float]]:
    """ Rates from time series data

    :param data: Time series data [time in seconds, value]
    :type data: list[tuple[int, float]]

    :return: The derivative between all time series data points [time in seconds, value]
    :rtype: list[tuple[int, float]]

    >>> logger.debug = lambda s,x,y: print(s % (x,y))
    >>> get_time_series_rates([])
    []
    >>> get_time_series_rates([[0, 1], [1, 3]])
    [(1, 2.0)]
    >>> get_time_series_rates([[0, 2], [0, 3], [0, 1], [1, 2], [1, 3]])
    Duplicate timestamp in time series data: [0, 2], [0, 3]
    Duplicate timestamp in time series data: [0, 3], [0, 1]
    Duplicate timestamp in time series data: [1, 2], [1, 3]
    [(1, 2.0)]
    >>> get_time_series_rates([[1, 1], [2, 3], [4, 11], [5, 16], [6, 22]])
    [(2, 2.0), (4, 4.0), (5, 5.0), (6, 6.0)]
    >>> del logger.debug
    """
    data = _filter_time_series(data)
    if not data:
        return []
    return [(data2[0], _derivative(data1, data2) if data1 is not None else 0.0) for data1, data2 in
            _pairwise(data)]


def name_to_config_section(name: str) -> ConfEntity:
    """
    Map from daemon names to ceph entity names (as seen in config)
    """
    daemon_type = name.split('.', 1)[0]
    if daemon_type in ['rgw', 'rbd-mirror', 'nfs', 'crash', 'iscsi']:
        return ConfEntity('client.' + name)
    elif daemon_type in ['mon', 'osd', 'mds', 'mgr', 'client']:
        return ConfEntity(name)
    else:
        return ConfEntity('mon')


def _filter_time_series(data: List[Tuple[float, float]]) -> List[Tuple[float, float]]:
    """ Filters time series data

    Filters out samples with the same timestamp in given time series data.
    It also enforces the list to contain at least two samples.

    All filtered values will be shown in the debug log. If values were filtered it's a bug in the
    time series data collector, please report it.

    :param data: Time series data [time in seconds, value]
    :type data: list[tuple[int, float]]

    :return: Filtered time series data [time in seconds, value]
    :rtype: list[tuple[int, float]]

    >>> logger.debug = lambda s,x,y: print(s % (x,y))
    >>> _filter_time_series([])
    []
    >>> _filter_time_series([[1, 42]])
    []
    >>> _filter_time_series([[10, 2], [10, 3]])
    Duplicate timestamp in time series data: [10, 2], [10, 3]
    []
    >>> _filter_time_series([[0, 1], [1, 2]])
    [[0, 1], [1, 2]]
    >>> _filter_time_series([[0, 2], [0, 3], [0, 1], [1, 2], [1, 3]])
    Duplicate timestamp in time series data: [0, 2], [0, 3]
    Duplicate timestamp in time series data: [0, 3], [0, 1]
    Duplicate timestamp in time series data: [1, 2], [1, 3]
    [[0, 1], [1, 3]]
    >>> _filter_time_series([[1, 1], [2, 3], [4, 11], [5, 16], [6, 22]])
    [[1, 1], [2, 3], [4, 11], [5, 16], [6, 22]]
    >>> del logger.debug
    """
    filtered = []
    for i in range(len(data) - 1):
        if data[i][0] == data[i + 1][0]:  # Same timestamp
            logger.debug("Duplicate timestamp in time series data: %s, %s", data[i], data[i + 1])
            continue
        filtered.append(data[i])
    if not filtered:
        return []
    filtered.append(data[-1])
    return filtered


def _derivative(p1: Tuple[float, float], p2: Tuple[float, float]) -> float:
    """ Derivative between two time series data points

    :param p1: Time series data [time in seconds, value]
    :type p1: tuple[int, float]
    :param p2: Time series data [time in seconds, value]
    :type p2: tuple[int, float]

    :return: Derivative between both points
    :rtype: float

    >>> _derivative([0, 0], [2, 1])
    0.5
    >>> _derivative([0, 1], [2, 0])
    -0.5
    >>> _derivative([0, 0], [3, 1])
    0.3333333333333333
    """
    return (p2[1] - p1[1]) / float(p2[0] - p1[0])


def _pairwise(iterable: Iterable[T]) -> Generator[Tuple[Optional[T], T], None, None]:
    it = iter(iterable)
    a = next(it, None)

    for b in it:
        yield (a, b)
        a = b


def to_pretty_timedelta(n: datetime.timedelta) -> str:
    if n < datetime.timedelta(seconds=120):
        return str(int(n.total_seconds())) + 's'
    if n < datetime.timedelta(minutes=120):
        return str(int(n.total_seconds()) // 60) + 'm'
    if n < datetime.timedelta(hours=48):
        return str(int(n.total_seconds()) // 3600) + 'h'
    if n < datetime.timedelta(days=14):
        return str(int(n.total_seconds()) // (3600 * 24)) + 'd'
    if n < datetime.timedelta(days=7 * 12):
        return str(int(n.total_seconds()) // (3600 * 24 * 7)) + 'w'
    if n < datetime.timedelta(days=365 * 2):
        return str(int(n.total_seconds()) // (3600 * 24 * 30)) + 'M'
    return str(int(n.total_seconds()) // (3600 * 24 * 365)) + 'y'


def profile_method(skip_attribute: bool = False) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """
    Decorator for methods of the Module class. Logs the name of the given
    function f with the time it takes to execute it.
    """
    def outer(f: Callable[..., T]) -> Callable[..., T]:
        @wraps(f)
        def wrapper(*args: Any, **kwargs: Any) -> T:
            self = args[0]
            t = time.time()
            self.log.debug('Starting method {}.'.format(f.__name__))
            result = f(*args, **kwargs)
            duration = time.time() - t
            if not skip_attribute:
                wrapper._execution_duration = duration  # type: ignore
            self.log.debug('Method {} ran {:.3f} seconds.'.format(f.__name__, duration))
            return result
        return wrapper
    return outer


def password_hash(password: Optional[str], salt_password: Optional[str] = None) -> Optional[str]:
    if not password:
        return None

    if not salt_password:
        salt_password = ''

    cc = get_crypto_caller()
    return cc.password_hash(password, salt_password)
