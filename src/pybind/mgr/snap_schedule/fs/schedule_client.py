"""
Copyright (C) 2020 SUSE

LGPL2.1.  See file COPYING.
"""
import cephfs
import rados
from contextlib import contextmanager
from mgr_util import CephfsClient, open_filesystem
from collections import OrderedDict
from datetime import datetime, timezone
import logging
from threading import Timer, Lock
from typing import cast, Any, Callable, Dict, Iterator, List, Set, Optional, \
    Tuple, TypeVar, Union, Type
from types import TracebackType
import sqlite3
from .schedule import Schedule
import traceback


# 旧版 SQL 转储对象保存在文件系统元数据池的专用命名空间。
SNAP_SCHEDULE_NAMESPACE = 'cephfs-snap-schedule'
# 旧转储与新数据库共用对象名前缀。
SNAP_DB_PREFIX = 'snap_db'
# increment this every time the db schema changes and provide upgrade code
# 对象名版本与库内表结构版本分开维护。
SNAP_DB_VERSION = '0'
# 迁移时按此名查旧对象，新库的文件名另加 .db 后缀。
SNAP_DB_OBJECT_NAME = f'{SNAP_DB_PREFIX}_v{SNAP_DB_VERSION}'
# scheduled snapshots are tz suffixed
# 创建时以 UTC 时刻命名，精度到秒并带时区名。
SNAPSHOT_TS_FORMAT_TZ = '%Y-%m-%d-%H_%M_%S_%Z'
# for backward compat snapshot name parsing
# 清理时只解析新旧名称共有的年月日和时分秒。
SNAPSHOT_TS_FORMAT = '%Y-%m-%d-%H_%M_%S'
# length of timestamp format (without tz suffix)
# e.g.: scheduled-2022-04-19-05_39_00_UTC (len = "2022-04-19-05_39_00")
SNAPSHOT_TS_FORMAT_LEN = 19
# 创建和清理共用此前缀，扫描时据此筛选候选项。
SNAPSHOT_PREFIX = 'scheduled'

log = logging.getLogger(__name__)


# 打开旧对象需要由 CephFS 客户端取得管理模块的 RADOS 连接。
CephfsClientT = TypeVar('CephfsClientT', bound=CephfsClient)


# 在旧转储所在命名空间借出池上下文，退出或抛错时由内层上下文关闭。
@contextmanager
def open_ioctx(self: CephfsClientT,
               pool: Union[int, str]) -> Iterator[rados.Ioctx]:
    try:
        # 整数池编号走按编号打开的接口。
        if type(pool) is int:
            with self.mgr.rados.open_ioctx2(pool) as ioctx:
                # 在调用方读取转储前切换命名空间。
                ioctx.set_namespace(SNAP_SCHEDULE_NAMESPACE)
                yield ioctx
        else:
            # 字符串按池名打开，后续访问仍限定在相同命名空间。
            with self.mgr.rados.open_ioctx(pool) as ioctx:
                ioctx.set_namespace(SNAP_SCHEDULE_NAMESPACE)
                yield ioctx
    # 未在借用方处理的对象缺失异常继续向外传播。
    except rados.ObjectNotFound:
        log.error("Failed to locate pool {}".format(pool))
        raise


# 装饰器复用写操作的调用签名，额外安排定时器刷新。
FuncT = TypeVar('FuncT', bound=Callable[..., None])


# 将正常返回的数据库变更接到对应路径的重新排程。
def updates_schedule_db(func: FuncT) -> FuncT:
    # 各写入口的前两个业务参数分别指明文件系统和目标路径或规则。
    def f(self: 'SnapSchedClient', fs: str, schedule_or_path: str, *args: Any) -> None:
        # 先让写操作退出连接锁，写入抛错时不会执行下面的刷新。
        ret = func(self, fs, schedule_or_path, *args)
        path = schedule_or_path
        # 传入规则实例时取出路径，以便与定时器表的键一致。
        if isinstance(schedule_or_path, Schedule):
            path = schedule_or_path.path
        # 重新读库选出最近一轮，命令返回时无需等待快照创建。
        self.refresh_snap_timers(fs, path)
        return ret
    return cast(FuncT, f)


# 按各粒度配额选出要保留的快照，再返回其余待删项。
def get_prune_set(candidates: Set[Tuple[cephfs.DirEntry, datetime]],
                  retention: Dict[str, int],
                  max_snaps_to_retain: int) -> Set:
    # 先处理最近份数，再从细到粗选择代表，截断时沿用这个顺序。
    PRUNING_PATTERNS = OrderedDict([
        # n is for keep last n snapshots, uses the snapshot name timestamp
        # format for lowest granularity
        # NOTE: prune set has tz suffix stripped out.
        ("n", SNAPSHOT_TS_FORMAT),
        # TODO remove M for release
        ("m", '%Y-%m-%d-%H_%M'),
        ("h", '%Y-%m-%d-%H'),
        ("d", '%Y-%m-%d'),
        # 按 ISO 周年和周号共同分组，跨公历年的同一周仍在一组。
        ("w", '%G-%V'),
        ("M", '%Y-%m'),
        ("y", '%Y'),
    ])
    # 多条规则共用有序列表，已选快照不会重复占用后续规则的份数。
    keep = []
    # 未配置策略时按传入上限保留最近的快照。
    if not retention:
        log.info(f'no retention set, assuming n: {max_snaps_to_retain}')
        retention = {'n': max_snaps_to_retain}
    # 每轮只为一种粒度选取此前尚未保留的代表。
    for period, date_pattern in PRUNING_PATTERNS.items():
        log.debug(f'compiling keep set for period {period}')
        period_count = retention.get(period, 0)
        # 未指定或份数为零的粒度不参与选择。
        if not period_count:
            continue
        # 切换粒度后重新记录上个时间分组和本轮新增份数。
        last = None
        kept_for_this_period = 0
        # 同前缀的标准名称按时间字段降序排列，每组最先遇到的是最新项。
        for snap in sorted(candidates, key=lambda x: x[0].d_name,
                           reverse=True):
            # 将候选时间截到当前粒度，同一组只考察第一项。
            snap_ts = snap[1].strftime(date_pattern)
            if snap_ts != last:
                # 先标记已访问该组，即使代表已被保留也不会改选同组第二项。
                last = snap_ts
                if snap not in keep:
                    log.debug((f'keeping {snap[0].d_name} due to '
                               f'{period_count}{period}'))
                    # 只有新加入列表的代表才消耗本粒度的配额。
                    keep.append(snap)
                    kept_for_this_period += 1
                    # 本轮配额用完就切换粒度，下一轮仍从最新候选开始。
                    if kept_for_this_period == period_count:
                        log.debug(('found enough snapshots for '
                                   f'{period_count}{period}'))
                        break
    # 合并结果超限时优先保留先选中的项，不再按全局时间重排。
    if len(keep) > max_snaps_to_retain:
        log.info(f'Pruning keep set; would retain first {max_snaps_to_retain}'
                 f' out of {len(keep)} snaps')
        keep = keep[:max_snaps_to_retain]
    # 候选集合减去最终保留集合，调用方只删除差集中的目录。
    return candidates - set(keep)

# 取名称中的固定长度时间段，兼容没有时区后缀的旧快照。
def snap_name_to_timestamp(scheduled_snap_name: str) -> str:
    """ extract timestamp from a schedule snapshot with tz suffix stripped out """
    # lstrip 按字符集合剥离开头，标准名称中的首个年份数字会终止剥离。
    ts = scheduled_snap_name.lstrip(f'{SNAPSHOT_PREFIX}-')
    return ts[0:SNAPSHOT_TS_FORMAT_LEN]

# 每个文件系统缓存一条连接和所有使用者共用的锁。
class DBInfo():
    # 将文件系统名、连接及其互斥锁绑定到同一缓存项。
    def __init__(self, fs: str, db: sqlite3.Connection):
        # 文件系统名用于标识当前锁对应的连接。
        self.fs: str = fs
        # 同一文件系统的不同路径也必须串行使用这条连接。
        self.lock: Lock = Lock()
        # 连接由缓存持有，单次借用结束后仍供后续命令和回调复用。
        self.db: sqlite3.Connection = db


# context manager for serializing db connection usage
# 管理一次连接借用的互斥范围，事务边界由具体数据库操作决定。
class DBConnectionManager():
    # 每次借用都引用缓存项，避免为同一连接各自创建锁。
    def __init__(self, info: DBInfo):
        self.dbinfo: DBInfo = info

    # using string as return type hint since __future__.annotations is not
    # available with Python 3.6; its avaialbe starting from Pytohn 3.7
    # 进入上下文时才等待该文件系统的连接空闲。
    def __enter__(self) -> 'DBConnectionManager':
        log.debug(f'locking db connection for {self.dbinfo.fs}')
        # 从此处到退出期间，其他通过同一缓存项借用连接的线程必须等待。
        self.dbinfo.lock.acquire()
        log.debug(f'locked db connection for {self.dbinfo.fs}')
        return self

    # 正常返回和异常退出都释放借用锁，异常继续传给外层。
    def __exit__(self,
                 exception_type: Optional[Type[BaseException]],
                 exception_value: Optional[BaseException],
                 traceback: Optional[TracebackType]) -> None:
        log.debug(f'unlocking db connection for {self.dbinfo.fs}')
        # 只交还使用权，连接本身留在缓存中。
        self.dbinfo.lock.release()
        log.debug(f'unlocked db connection for {self.dbinfo.fs}')


# 管理模块用此客户端把持久化规则转换成逐路径触发的 CephFS 快照操作。
class SnapSchedClient(CephfsClient):

    # 模块实例启动时从当前文件系统列表恢复下一轮定时器。
    def __init__(self, mgr: Any) -> None:
        # 基类保存管理模块并提供共享的 CephFS 连接池。
        super(SnapSchedClient, self).__init__(mgr)
        # Each db connection is now guarded by a Lock; this is required to
        # avoid concurrent DB transactions when more than one paths in a
        # file-system are scheduled at the same interval eg. 1h; without the
        # lock, there are races to use the same connection, causing  nested
        # transactions to be aborted
        # 以文件系统名分隔数据库，同名路径可以出现在不同库中。
        self.sqlite_connections: Dict[str, DBInfo] = {}
        # 文件系统名和路径共同标识一组定时器，无可用规则时也可保留空列表。
        self.active_timers: Dict[Tuple[str, str], List[Timer]] = {}
        # 缓存锁串行化建库、查找和移除，具体事务另用缓存项中的锁。
        self.conn_lock: Lock = Lock()  # lock to protect add/lookup db connections
        # 刷新和文件系统移除通知共用此锁替换或撤销定时器。
        self.timers_lock: Lock = Lock()

        # restart old schedules
        # 从管理模块当前的文件系统映射枚举名称。
        for fs_name in self.get_all_filesystems():
            # 每次只借用一个文件系统的数据库，首次打开时也会完成迁移。
            with self.get_schedule_db(fs_name) as conn_mgr:
                db = conn_mgr.dbinfo.db
                # 全表读取含停用规则，具体能否排程由逐路径查询决定。
                sched_list = Schedule.list_all_schedules(db, fs_name)
                # 同路径多条记录会重复刷新，每轮替换上轮登记的定时器。
                for sched in sched_list:
                    # 传入已加锁的连接，避免在刷新中再次获取同一把非重入锁。
                    self.refresh_snap_timers(fs_name, sched.path, db)

    # 写入和重排时都读取模块选项，已存分钟规则也受当前开关限制。
    @property
    def allow_minute_snaps(self) -> None:
        return self.mgr.get_module_option('allow_m_granularity')

    @property
    def dump_on_update(self) -> None:
        return self.mgr.get_module_option('dump_on_update')

    # 初始化库内版本记录，已有版本由 INSERT OR IGNORE 保留。
    def _create_snap_schedule_kv_db(self, db: sqlite3.Connection) -> None:
        SQL = """
        CREATE TABLE IF NOT EXISTS SnapScheduleModuleKV (
          key TEXT PRIMARY KEY,
          value NOT NULL
        ) WITHOUT ROWID;
        INSERT OR IGNORE INTO SnapScheduleModuleKV (key, value) VALUES ('__snap_schedule_db_version', 1);
        """
        # 新库和没有版本记录的旧库均从版本一开始检查升级。
        db.executescript(SQL)

    # 从专用键读取表结构版本，决定是否需要补列。
    def _get_snap_schedule_db_version(self, db: sqlite3.Connection) -> int:
        SQL = """
        SELECT value
        FROM SnapScheduleModuleKV
        WHERE key = '__snap_schedule_db_version';
        """
        cur = db.execute(SQL)
        row = cur.fetchone()
        # 依赖初始化脚本已插入版本行，缺失时中止打开流程。
        assert row is not None
        return int(row[0])

    # add all upgrades here
    # 在缓存连接前将路径表升级到查询所需的结构。
    def _upgrade_snap_schedule_db_schema(self, db: sqlite3.Connection) -> None:
        # add a column to hold the subvolume group name
        # 版本二起已有子卷组名，重复打开时跳过加列。
        if self._get_snap_schedule_db_version(db) < 2:
            SQL = """
            ALTER TABLE schedules
            ADD COLUMN group_name TEXT;
            """
            # 先修改路径表，旧记录的组名允许为空。
            db.executescript(SQL)

            # bump up the snap-schedule db version to 2
            SQL = "UPDATE OR ROLLBACK SnapScheduleModuleKV SET value = ? WHERE key = '__snap_schedule_db_version';"
            # 加列脚本成功后再写版本键，此处没有单独提交该更新。
            db.execute(SQL, (2,))

    # 查找或初始化文件系统数据库，返回尚未取得使用锁的借用对象。
    def get_schedule_db(self, fs: str) -> DBConnectionManager:
        dbinfo = None
        # 缓存锁覆盖首次打开全过程，初始化异常若向外传播会绕过末尾解锁。
        self.conn_lock.acquire()
        # 命中缓存时复用原连接及其锁，不再执行迁移。
        if fs not in self.sqlite_connections:
            # 从文件系统映射获取元数据池，决定数据库所在位置。
            poolid = self.get_metadata_pool(fs)
            # 池标识为假值时在构造数据库地址之前中止。
            assert poolid, f'fs "{fs}" not found'
            # 通过 Ceph 的 SQLite 虚拟文件系统访问元数据池中的数据库。
            uri = f"file:///*{poolid}:/{SNAP_DB_OBJECT_NAME}.db?vfs=ceph"
            log.debug(f"using uri {uri}")
            # 允许命令线程和定时线程使用同一连接，互斥由外层借用锁承担。
            db = sqlite3.connect(uri, check_same_thread=False, uri=True)
            # 显式启用外键，让按路径删除能够级联清除周期。
            db.execute('PRAGMA FOREIGN_KEYS = 1')
            # 持久日志模式在事务结束后保留可复用的回滚日志文件。
            db.execute('PRAGMA JOURNAL_MODE = PERSIST')
            # 请求每页 65536 字节，缓存大小用正数指定为 256 页。
            db.execute('PRAGMA PAGE_SIZE = 65536')
            db.execute('PRAGMA CACHE_SIZE = 256')
            # 请求把临时表和临时索引放在内存中。
            db.execute('PRAGMA TEMP_STORE = memory')
            # 返回行同时支持按列名和位置取值，行对象与普通元组类型不同。
            db.row_factory = sqlite3.Row
            # check for legacy dump store
            pool_param = cast(Union[int, str], poolid)
            # 另开旧命名空间的对象上下文，检查是否需要导入 SQL 转储。
            with open_ioctx(self, pool_param) as ioctx:
                try:
                    # 按对象实际字节数读取完整转储，再按 UTF-8 解码。
                    size, _mtime = ioctx.stat(SNAP_DB_OBJECT_NAME)
                    dump = ioctx.read(SNAP_DB_OBJECT_NAME, size).decode('utf-8')
                    # 先在新连接上重放旧库内容，脚本抛错时不会执行删除。
                    db.executescript(dump)
                    # 删除旧对象发生在后续建表和升级之前，二者不属于同一事务。
                    ioctx.remove_object(SNAP_DB_OBJECT_NAME)
                # 此段对象操作遇到不存在错误时继续初始化数据库。
                except rados.ObjectNotFound:
                    log.debug(f'No legacy schedule DB found in {fs}')
            # 为新库补齐路径表和周期表，保留导入的已有表。
            db.executescript(Schedule.CREATE_TABLES)
            # 先保证版本键存在，再让升级代码按版本判断。
            self._create_snap_schedule_kv_db(db)
            # 补齐联表查询和新增路径需要的组名列。
            self._upgrade_snap_schedule_db_schema(db)
            # 初始化完成才把连接及其专用锁发布到缓存。
            self.sqlite_connections[fs] = DBInfo(fs, db)
        dbinfo = self.sqlite_connections[fs]
        # 先放开缓存锁，调用方进入上下文时再等待单库使用锁。
        self.conn_lock.release()
        return DBConnectionManager(dbinfo)

    # 依据存储的原始单位决定一条规则当前能否进入定时队列。
    def _is_allowed_repeat(self, exec_row: Dict[str, str], path: str) -> bool:
        # 只有小写 m 受分钟开关约束，等秒数的小时规则不受影响。
        if Schedule.parse_schedule(exec_row['schedule'])[1] == 'm':
            # 开关打开时允许已有分钟规则参与本轮选择。
            if self.allow_minute_snaps:
                log.debug(('Minute repeats allowed, '
                           f'scheduling snapshot on path {path}'))
                return True
            else:
                log.info(('Minute repeats disabled, '
                          f'skipping snapshot on path {path}'))
                # 跳过本轮排程，不改库中的启用标志。
                return False
        else:
            return True

    # 在已借用的连接上选择该路径最早可执行的一条规则。
    def fetch_schedules(self, db: sqlite3.Connection, path: str) -> List[sqlite3.Row]:
        with db:
            if self.dump_on_update:
                dump = [line for line in db.iterdump()]
                dump = "\n".join(dump)
                log.debug(f"db dump:\n{dump}")
            # 查询排除未到起点和停用的周期，按距离下一次触发的秒数排序。
            cur = db.execute(Schedule.EXEC_QUERY, (path,))
            all_rows = cur.fetchall()
            # 先过滤受配置限制的规则再截取首行，全部被过滤时返回空列表。
            rows = [r for r in all_rows
                    if self._is_allowed_repeat(r, path)][0:1]
            return rows

    # 文件系统映射更新后撤销已消失文件系统的定时器并清理对应连接。
    def delete_references_to_unavailable_fs(self, available_fs_names: Set[str]) -> None:
        # 从定时器键收集待关库的名称，同一文件系统只处理一次。
        fs_to_remove: Set[str] = set()
        # 在定时器锁内遍历键的副本，允许逐项删除原表记录。
        self.timers_lock.acquire()
        for fs, path in list(self.active_timers.keys()):  # each key is a tuple
            # 仍在最新映射中的文件系统保持现有排程。
            if fs not in available_fs_names:
                fs_to_remove.add(fs)
                log.debug(f'Cancelled timers for "{fs}:{path}"')
                # 取消尚在等待的任务，已经开始运行的回调不会因此退出。
                for t in self.active_timers[(fs, path)]:
                    t.cancel()
                log.debug(f'Removed timer instance for "{fs}"')
                # 移除该路径的登记，空列表对应的键也会清掉。
                del self.active_timers[(fs, path)]
        # 先释放定时器锁，再进入连接缓存清理阶段。
        self.timers_lock.release()

        # 这里只锁连接表，没有取得各库使用锁，也没有等待在途回调结束。
        self.conn_lock.acquire()
        for fs in fs_to_remove:
            log.debug(f'Closed DB connection to "{fs}"')
            # 先关闭连接再删除缓存项，关闭抛错会跳过后续删除和解锁。
            self.sqlite_connections[fs].db.close()
            log.debug(f'Removed DB connection to "{fs}"')
            del self.sqlite_connections[fs]
        self.conn_lock.release()

    # 重新计算一条路径的下一次执行时间并替换本地定时器。
    def refresh_snap_timers(self, fs: str, path: str, olddb: Optional[sqlite3.Connection] = None) -> None:
        try:
            log.debug((f'SnapDB on {fs} changed for {path}, '
                       'updating next Timer'))
            rows = []
            # olddb is passed in the case where we land here without a timer
            # the lock on the db connection has already been taken
            # 启动恢复和回调收尾已持有连接锁，可直接用传入的连接查询。
            if olddb:
                rows = self.fetch_schedules(olddb, path)
            else:
                # 命令写入后的刷新需要重新借用连接，退出此块后才替换定时器。
                with self.get_schedule_db(fs) as conn_mgr:
                    db = conn_mgr.dbinfo.db
                    rows = self.fetch_schedules(db, path)
            # 此锁只串行化定时器表的修改，先前的选行查询不在其保护范围内。
            self.timers_lock.acquire()
            timers = self.active_timers.get((fs, path), [])
            # 先取消该路径原有的等待任务，避免旧周期继续按原时间触发。
            for timer in timers:
                timer.cancel()
            # 查询无结果时用空列表覆盖旧登记，当前不会另设唤醒任务。
            timers = []
            # 查询最多返回一行，同路径多个周期只为最近的一轮启动线程。
            for row in rows:
                log.debug(f'Creating new snapshot timer for {path}')
                # 第二列是延迟秒数，回调另收保留策略、起点及间隔秒数。
                t = Timer(row[1],
                          self.create_scheduled_snapshot,
                          args=[fs, path, row[0], row[2], row[3]])
                # 启动一次性定时器，下一轮由创建回调在收尾时重新计算。
                t.start()
                timers.append(t)
                log.debug(f'Will snapshot {path} in fs {fs} in {row[1]}s')
            # 替换登记后才释放锁，文件系统移除通知随后可找到新任务。
            self.active_timers[(fs, path)] = timers
            self.timers_lock.release()
        # 刷新失败只记日志，若异常发生在持锁期间，下面没有补充解锁。
        except Exception:
            self._log_exception('refresh_snap_timers')

    def _log_exception(self, fct: str) -> None:
        log.error(f'{fct} raised an exception:')
        log.error(traceback.format_exc())

    # 定时线程重新读取目标规则，创建快照后尝试重新排程和清理。
    def create_scheduled_snapshot(self,
                                  fs_name: str,
                                  path: str,
                                  retention: str,
                                  start: str,
                                  repeat: str) -> None:
        log.debug(f'Scheduled snapshot of {path} triggered')
        # 只有捕获到 CephFS 的对象缺失异常才请求停用本条规则。
        set_schedule_to_inactive = False
        try:
            # 连接锁覆盖查规则、访问文件系统和记账，同库的其他路径也会等待。
            with self.get_schedule_db(fs_name) as conn_mgr:
                db = conn_mgr.dbinfo.db
                try:
                    # 按起点和秒数重读策略，不使用定时器传来的旧保留值，也未复查启用标志。
                    sched = Schedule.get_db_schedules(path,
                                                      db,
                                                      fs_name,
                                                      repeat=repeat,
                                                      start=start)[0]
                    # 以回调实际执行的 UTC 时刻命名并记账，不补建已错过的周期。
                    time = datetime.now(timezone.utc)
                    # 从连接池借用文件系统句柄，退出上下文时归还。
                    with open_filesystem(self, fs_name) as fs_handle:
                        snap_ts = time.strftime(SNAPSHOT_TS_FORMAT_TZ)
                        # 从客户端配置读取快照目录名，避免写死默认目录。
                        snap_dir = self.mgr.rados.conf_get('client_snapdir')
                        snap_name = f'{path}/{snap_dir}/{SNAPSHOT_PREFIX}-{snap_ts}'
                        # 在快照目录下创建子目录即请求 CephFS 创建快照。
                        fs_handle.mkdir(snap_name, 0o755)
                    log.info(f'created scheduled snapshot of {path}')
                    log.debug(f'created scheduled snapshot {snap_name}')
                    # 创建和归还句柄成功后才记账，数据库写入失败不会撤销已有快照。
                    sched.update_last(time, db)
                # 找不到对象时将对应周期标为待停用，避免反复访问缺失路径。
                except cephfs.ObjectNotFound:
                    # maybe path is missing or wrong
                    self._log_exception('create_scheduled_snapshot')
                    log.debug(f'path {path} is probably missing or wrong; '
                              'remember to strip off the mount point path '
                              'prefix to provide the correct path')
                    set_schedule_to_inactive = True
                # 其他 CephFS 错误只记录失败，仍按原规则计算下一轮。
                except cephfs.Error:
                    self._log_exception('create_scheduled_snapshot')
                # 目标行已删除时取首行也会落入此分支，此时 sched 尚未赋值。
                except Exception:
                    # catch all exceptions cause otherwise we'll never know since this
                    # is running in a thread
                    self._log_exception('create_scheduled_snapshot')
                finally:
                    # 在归还连接前写回停用状态，使下一轮查询排除这条规则。
                    if set_schedule_to_inactive:
                        sched.set_inactive(db)
        finally:
            # 不论创建是否成功，退出原借用后都尝试重新取得连接。
            with self.get_schedule_db(fs_name) as conn_mgr:
                db = conn_mgr.dbinfo.db
                # 先安排路径的下一轮，再放开连接锁执行可能较慢的目录扫描。
                self.refresh_snap_timers(fs_name, path, db)
            # 创建失败也会尝试清理，若先前未取得规则，这里引用未赋值变量会报错。
            self.prune_snapshots(sched)

    # 扫描该路径的定时快照，按共享策略删除超额项并为触发周期记账。
    def prune_snapshots(self, sched: Schedule) -> None:
        try:
            log.debug('Pruning snapshots')
            # 使用本轮回调重读的策略，扫描期间不再查询配置行。
            ret = sched.retention
            path = sched.path
            prune_candidates = set()
            # 清理记录使用扫描开始时的 UTC 时间。
            time = datetime.now(timezone.utc)
            # 从 MDS 配置取得每目录快照数量上限。
            mds_max_snaps_per_dir = self.mgr.get_foreign_ceph_option('mds', 'mds_max_snaps_per_dir')
            # 清理重新借用文件系统句柄，不沿用创建阶段的借用。
            with open_filesystem(self, sched.fs) as fs_handle:
                snap_dir = self.mgr.rados.conf_get('client_snapdir')
                # 在客户端指定的快照目录内枚举，退出上下文时关闭目录句柄。
                with fs_handle.opendir(f'{path}/{snap_dir}') as d_handle:
                    dir_ = fs_handle.readdir(d_handle)
                    # 逐项扫描到目录末尾，未匹配前缀的条目也要推进游标。
                    while dir_:
                        # 仅凭名称前缀选候选项，其他名称既不删除也不计入此集合。
                        if dir_.d_name.decode('utf-8').startswith(f'{SNAPSHOT_PREFIX}-'):
                            log.debug(f'add {dir_.d_name} to pruning')
                            # 同前缀但时间不合法会抛错，中断本轮扫描。
                            ts = datetime.strptime(
                                snap_name_to_timestamp(dir_.d_name.decode('utf-8')), SNAPSHOT_TS_FORMAT)
                            # 保留目录项供删除时取原名，另存解析时间用于分组。
                            prune_candidates.add((dir_, ts))
                        else:
                            log.debug(f'skipping dir entry {dir_.d_name}')
                        dir_ = fs_handle.readdir(d_handle)
                # Limit ourselves to one snapshot less than allowed by config to allow for
                # snapshot creation before pruning
                # 从上限扣除一份给下次先创建后清理的流程预留空间。
                to_prune = get_prune_set(prune_candidates, ret, mds_max_snaps_per_dir - 1)
                # 逐个执行删除，任一项失败都会中断后续删除和本批记账。
                for k in to_prune:
                    dirname = k[0].d_name.decode('utf-8')
                    log.debug(f'rmdir on {dirname}')
                    # 使用原始名称删除快照，保留名称中可能存在的时区后缀。
                    fs_handle.rmdir(f'{path}/{snap_dir}/{dirname}')
                # 只有非空批次全部删除成功才重新借库更新统计。
                if to_prune:
                    with self.get_schedule_db(sched.fs) as conn_mgr:
                        db = conn_mgr.dbinfo.db
                        # 按实际完成的整批数量累加，归到本次触发清理的周期。
                        sched.update_pruned(time, db, len(to_prune))
        # 记录异常后结束本轮，已删除项不会恢复，也不撤销先前的排程。
        except Exception:
            self._log_exception('prune_snapshots')

    # 状态命令读取指定路径的全部规则，包括已停用的周期。
    def get_snap_schedules(self, fs: str, path: str) -> List[Schedule]:
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 在归还连接前将查询行转换成独立的规则对象。
            return Schedule.get_db_schedules(path, db, fs)

    # 将列举命令的递归选项传给路径查询。
    def list_snap_schedules(self,
                            fs: str,
                            path: str,
                            recursive: bool) -> List[Schedule]:
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 由数据库层按前缀或精确路径筛选，返回结果不持有游标。
            return Schedule.list_schedules(path, db, fs, recursive)

    # 新增命令用独立路径参数刷新定时器，构造参数中另含实际入库路径。
    @updates_schedule_db
    # TODO improve interface
    def store_snap_schedule(self,
                            fs: str, path_: str,
                            args: Tuple[str, str, str, str,
                                        Optional[str], Optional[str],
                                        Optional[str]]) -> None:
        # 在取得连接前校验周期和起点，非法输入不会写库。
        sched = Schedule(*args)
        log.debug(f'repeat is {sched.repeat}')
        # 分钟开关关闭时拒绝新增，避免保存当前无法排程的分钟规则。
        if sched.parse_schedule(sched.schedule)[1] == 'm' and not self.allow_minute_snaps:
            log.error('not allowed')
            raise ValueError('invalid schedule specified - multiplier should '
                             'be one of h,d,w,M,y')
        log.debug(f'attempting to add schedule {sched}')
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 写入路径和周期，重复周期的完整性错误由命令层转换为已存在错误。
            sched.store_schedule(db)

    # 删除指定周期或整条路径，成功后重新选择剩余规则。
    @updates_schedule_db
    def rm_snap_schedule(self,
                         fs: str, path: str,
                         schedule: Optional[str],
                         start: Optional[str]) -> None:
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 原样传递规格和起点，二者都为空时由数据库层删除路径。
            Schedule.rm_schedule(db, path, schedule, start)

    # 向路径共享策略追加保留项，成功后刷新该路径的任务。
    @updates_schedule_db
    def add_retention_spec(self,
                           fs: str,
                           path: str,
                           retention_spec_or_period: str,
                           retention_count: Optional[str]) -> None:
        # 支持直接传入完整规格，也支持将份数和单位分开传入。
        retention_spec = retention_spec_or_period
        if retention_count:
            # 分开传入时把份数放到单位之前，组成解析器接受的形式。
            retention_spec = retention_count + retention_spec
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 在同一连接锁内完成读取、冲突检查和整份策略回写。
            Schedule.add_retention(db, path, retention_spec)

    # 从路径策略移除指定保留项，保留其他粒度的配置。
    @updates_schedule_db
    def rm_retention_spec(self,
                          fs: str,
                          path: str,
                          retention_spec_or_period: str,
                          retention_count: Optional[str]) -> None:
        retention_spec = retention_spec_or_period
        # 单独给出份数时还原出要精确匹配的数量和单位。
        if retention_count:
            retention_spec = retention_count + retention_spec
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 数据库层检查全部待删项，失败时装饰器不会刷新任务。
            Schedule.rm_retention(db, path, retention_spec)

    # 启用符合可选规格和起点条件的全部周期，再统一刷新路径。
    @updates_schedule_db
    def activate_snap_schedule(self,
                               fs: str,
                               path: str,
                               schedule: Optional[str],
                               start: Optional[str]) -> None:
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 未提供筛选条件时取出该路径所有周期，含已启用项。
            schedules = Schedule.get_db_schedules(path, db, fs,
                                                  schedule=schedule,
                                                  start=start)
            # 逐条写回，每条独立结束事务，空结果也会正常返回并刷新。
            for s in schedules:
                s.set_active(db)

    # 停用匹配的周期并重排同一路径上仍可运行的任务。
    @updates_schedule_db
    def deactivate_snap_schedule(self,
                                 fs: str, path: str,
                                 schedule: Optional[str],
                                 start: Optional[str]) -> None:
        with self.get_schedule_db(fs) as conn_mgr:
            db = conn_mgr.dbinfo.db
            # 按原始规格和起点文本缩小范围，不要求当前处于启用状态。
            schedules = Schedule.get_db_schedules(path, db, fs,
                                                  schedule=schedule,
                                                  start=start)
            # 逐条停用而保留历史统计，后续某条失败不会回滚先前已提交的更新。
            for s in schedules:
                s.set_inactive(db)
