"""
Copyright (C) 2020 SUSE

LGPL2.1.  See file COPYING.
"""
from datetime import datetime, timezone
import json
import logging
import re
import sqlite3
from typing import cast, Any, Dict, List, Tuple, Optional, Union

log = logging.getLogger(__name__)

# Work around missing datetime.fromisoformat for < python3.7
# 库内时间统一写到秒，格式中不保留时区偏移或微秒。
SNAP_DB_TS_FORMAT = '%Y-%m-%dT%H:%M:%S'
try:
    from backports.datetime_fromisoformat import MonkeyPatch
    # 在旧版运行环境里先尝试补上 ISO 时间解析接口。
    MonkeyPatch.patch_fromisoformat()
except ImportError:
    log.debug('backports.datetime_fromisoformat not found')

try:
    # have mypy ignore this line. We use the attribute error to detect if we
    # have fromisoformat or not
    # 命令传入的起点和数据库读出的时间共用这个解析入口。
    ts_parser = datetime.fromisoformat  # type: ignore
    log.debug('found datetime.fromisoformat')
except AttributeError:
    log.info(('Couldn\'t find datetime.fromisoformat, falling back to '
              f'static timestamp parsing ({SNAP_DB_TS_FORMAT}'))

    # 缺少 ISO 接口时只接受与库内格式一致的时间串。
    def ts_parser(data_string: str) -> datetime:  # type: ignore
        try:
            # 固定格式没有时区字段，解析结果也不附加时区。
            date = datetime.strptime(data_string, SNAP_DB_TS_FORMAT)
            return date
        except ValueError:
            # 将格式要求随异常交回调用方，避免把无效起点当成默认起点。
            msg = f'''The date string {data_string} does not match the required format
            {SNAP_DB_TS_FORMAT}. For more flexible date parsing upgrade to
            python3.7 or install
            https://github.com/movermeyer/backports.datetime_fromisoformat'''
            log.error(msg)
            raise ValueError(msg)


# 将带偏移的输入换算到 UTC，供后续按统一格式存储。
def parse_timestamp(ts: str) -> datetime:
    date = ts_parser(ts)
    # normalize any non utc timezone to utc. If no tzinfo is supplied, assume
    # its already utc
    # import pdb; pdb.set_trace()
    # 无时区输入保留原钟面值，避免按管理节点本地时区换算。
    if date.tzinfo is not timezone.utc and date.tzinfo is not None:
        date = date.astimezone(timezone.utc)
    return date


# 从组合保留规则中提取每种粒度要留的份数。
def parse_retention(retention: str) -> Dict[str, int]:
    ret = {}
    log.debug(f'parse_retention({retention})')
    # 仅收集匹配片段，夹杂其他字符仍可能得到非空规则。
    matches = re.findall(r'\d+[nmhdwMy]', retention)
    for m in matches:
        # 同一单位出现多次时，后面的数字覆盖前值。
        ret[m[-1]] = int(m[0:-1])
    log.debug(f'parse_retention({retention}) -> {ret}')
    return ret


# 输出按固定顺序区分最近份数、分钟到年，其中大写 M 表示月。
RETENTION_MULTIPLIERS = ['n', 'm', 'h', 'd', 'w', 'M', 'y']

# 联表结果按列名取值，文件系统名由打开该库的调用者另传。
TableRowT = Dict[str, Union[int, str]]


# 将路径共享的规则还原为命令使用的紧凑表示。
def dump_retention(retention: Dict[str, str]) -> str:
    ret = ''
    for mult in RETENTION_MULTIPLIERS:
        # 只输出实际存在的单位，显式设为零的项也会保留。
        if mult in retention:
            ret += str(retention[mult]) + mult
    return ret


# 一个实例合并路径共享信息和一条周期记录，同一路径可以对应多个实例。
class Schedule(object):
    '''
    Wrapper to work with schedules stored in sqlite
    '''
    # 新增和从库中恢复都经过这里，统一校验周期并还原时间字段。
    def __init__(self,
                 path: str,
                 schedule: str,
                 fs_name: str,
                 rel_path: str,
                 start: Optional[str] = None,
                 subvol: Optional[str] = None,
                 group: Optional[str] = None,
                 retention_policy: str = '{}',
                 created: Optional[str] = None,
                 first: Optional[str] = None,
                 last: Optional[str] = None,
                 last_pruned: Optional[str] = None,
                 created_count: int = 0,
                 pruned_count: int = 0,
                 active: bool = True,
                 ) -> None:
        # 文件系统名决定后续操作使用哪个数据库和 CephFS 句柄。
        self.fs = fs_name
        # 子卷名和组名随路径保存，普通目录可不指定两者。
        self.subvol = subvol
        self.group = group
        # 命令已解析出实际快照路径，联表查询和定时器都用它定位。
        self.path = path
        # 单独保存调用方给出的路径字段，新增命令当前也传入解析后的路径。
        self.rel_path = rel_path
        # 保留原始规格，按文本筛选时可区分 1h 和 60m。
        self.schedule = schedule
        # test to see if period and spec are valid
        # this test will throw a ValueError exception if
        # period is negative or zero
        # spec is empty or other than n,m,h,d,w,M,y
        # 立即求值以提前拒绝非法规格，写库时再按属性计算秒数。
        rep = self.repeat
        # 同一路径下各周期读取同一份 JSON 保留策略。
        self.retention = json.loads(retention_policy)
        # 未给起点时从当天 UTC 零点推算周期，不从命令执行时分起算。
        if start is None:
            now = datetime.now(timezone.utc)
            self.start = datetime(now.year,
                                  now.month,
                                  now.day,
                                  tzinfo=now.tzinfo)
        else:
            # 指定起点会参与周期取余和数据库唯一性判断。
            self.start = parse_timestamp(start)
        # 新规则记录当前创建时刻，恢复旧规则则沿用入库时间。
        if created is None:
            self.created: Optional[datetime] = datetime.now(timezone.utc)
        else:
            self.created = parse_timestamp(created)
        # 尚未成功记账的规则没有首次快照时间。
        if first:
            self.first: Optional[datetime] = parse_timestamp(first)
        else:
            self.first = None
        # 最近一次创建时间仅用于记录结果，下一次触发由起点推算。
        if last:
            self.last: Optional[datetime] = parse_timestamp(last)
        else:
            self.last = None
        # 只有实际删除并记账后才有最近清理时间。
        if last_pruned:
            self.last_pruned: Optional[datetime] = parse_timestamp(last_pruned)
        else:
            self.last_pruned = None
        # 两个累计值分别按创建和删除的快照份数计，归属于该周期。
        self.created_count = created_count
        self.pruned_count = pruned_count
        # 将数据库整数标志还原为启用状态，停用的规则仍可查询。
        self.active = bool(active)

    # 将一条联表记录还原为独立对象，空时间字段由构造函数处理。
    @classmethod
    def _from_db_row(cls, table_row: TableRowT, fs: str) -> 'Schedule':
        return cls(cast(str, table_row['path']),
                   cast(str, table_row['schedule']),
                   fs,
                   cast(str, table_row['rel_path']),
                   cast(str, table_row['start']),
                   cast(str, table_row['subvol']),
                   # 组名列由客户端升级表结构后提供。
                   cast(str, table_row['group_name']),
                   cast(str, table_row['retention']),
                   cast(str, table_row['created']),
                   cast(str, table_row['first']),
                   cast(str, table_row['last']),
                   cast(str, table_row['last_pruned']),
                   cast(int, table_row['created_count']),
                   cast(int, table_row['pruned_count']),
                   cast(bool, table_row['active']),
                   )

    def __str__(self) -> str:
        return f'{self.path} {self.schedule} {dump_retention(self.retention)}'

    def json_list(self) -> str:
        return json.dumps({'path': self.path, 'schedule': self.schedule,
                           'retention': dump_retention(self.retention)})

    # 路径表以路径去重，周期表按路径编号、起点和间隔秒数去重，外键支持级联删除。
    CREATE_TABLES = '''CREATE TABLE IF NOT EXISTS schedules(
        id INTEGER PRIMARY KEY ASC,
        path TEXT NOT NULL UNIQUE,
        subvol TEXT,
        retention TEXT DEFAULT '{}',
        rel_path TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS schedules_meta(
        id INTEGER PRIMARY KEY ASC,
        schedule_id INT,
        start TEXT NOT NULL,
        first TEXT,
        last TEXT,
        last_pruned TEXT,
        created TEXT NOT NULL,
        repeat INT NOT NULL,
        schedule TEXT NOT NULL,
        created_count INT DEFAULT 0,
        pruned_count INT DEFAULT 0,
        active INT NOT NULL,
        FOREIGN KEY(schedule_id) REFERENCES schedules(id) ON DELETE CASCADE,
        UNIQUE (schedule_id, start, repeat)
    );'''

    # 仅选起点已过且启用的规则，按剩余秒数排序，恰逢周期边界时等待完整一轮。
    EXEC_QUERY = '''SELECT
        s.retention,
        sm.repeat - (strftime("%s", "now") - strftime("%s", sm.start)) %
        sm.repeat "until",
        sm.start, sm.repeat, sm.schedule
        FROM schedules s
            INNER JOIN schedules_meta sm ON sm.schedule_id = s.id
        WHERE
            s.path = ? AND
            strftime("%s", "now") - strftime("%s", sm.start) > 0 AND
            sm.active = 1
        ORDER BY until;'''

    # 查询状态和恢复定时器共用这些列，内连接会排除没有周期的路径行。
    PROTO_GET_SCHEDULES = '''SELECT
          s.path, s.subvol, s.group_name, s.rel_path, sm.active,
          sm.schedule, s.retention, sm.start, sm.first, sm.last,
          sm.last_pruned, sm.created, sm.created_count, sm.pruned_count
          FROM schedules s
              INNER JOIN schedules_meta sm ON sm.schedule_id = s.id
          WHERE'''

    # 精确路径查询也是回调重新定位原规则的基础。
    GET_SCHEDULES = PROTO_GET_SCHEDULES + ' s.path = ?'

    # 按路径及可选条件的交集查找规则，包含已停用的记录。
    @classmethod
    def get_db_schedules(cls,
                         path: str,
                         db: sqlite3.Connection,
                         fs: str,
                         schedule: Optional[str] = None,
                         start: Optional[str] = None,
                         repeat: Optional[str] = None) -> List['Schedule']:
        query = cls.GET_SCHEDULES
        data: Tuple[Any, ...] = (path,)
        # 定时回调带回的是执行查询得到的间隔秒数。
        if repeat:
            query += ' AND sm.repeat = ?'
            data += (repeat,)
        # 启停命令按原始周期字符串过滤，不折算等价单位。
        if schedule:
            query += ' AND sm.schedule = ?'
            data += (schedule,)
        # 起点直接与库内文本比较，此处不再转换时区。
        if start:
            query += ' AND sm.start = ?'
            data += (start,)
        with db:
            # 按条件追加的顺序绑定参数，未命中时返回空列表。
            c = db.execute(query, data)
            return [cls._from_db_row(row, fs) for row in c.fetchall()]

    # 列出指定路径或按前缀匹配到的所有周期。
    @classmethod
    def list_schedules(cls,
                       path: str,
                       db: sqlite3.Connection,
                       fs: str, recursive: bool) -> List['Schedule']:
        with db:
            if recursive:
                # 直接拼接通配符，不检查目录分隔符，因而 /a 也可匹配 /ab。
                c = db.execute(cls.PROTO_GET_SCHEDULES + ' path LIKE ?',
                               (f'{path}%',))
            else:
                # 非递归查询只取路径完全相等的记录。
                c = db.execute(cls.PROTO_GET_SCHEDULES + ' path = ?',
                               (f'{path}',))
            return [cls._from_db_row(row, fs) for row in c.fetchall()]

    # 客户端启动时遍历当前文件系统的全部规则，是否排程留给执行查询判断。
    @classmethod
    def list_all_schedules(cls,
                           db: sqlite3.Connection,
                           fs: str) -> List['Schedule']:
        with db:
            # 每个周期产生一行，同一路径可能被多次刷新。
            c = db.execute(cls.PROTO_GET_SCHEDULES + " path LIKE '%'")
            return [cls._from_db_row(row, fs) for row in c.fetchall()]

    # 首次登记路径时写入子卷信息和整份保留策略。
    INSERT_SCHEDULE = '''INSERT INTO
        schedules(path, subvol, group_name, retention, rel_path)
        Values(?, ?, ?, ?, ?);'''
    # 以路径编号关联周期，同时保留秒数和用户输入的规格。
    INSERT_SCHEDULE_META = '''INSERT INTO
        schedules_meta(schedule_id, start, created, repeat, schedule,
        active)
        SELECT ?, ?, ?, ?, ?, ?'''

    # 在同一个连接事务中登记路径及其新增周期。
    def store_schedule(self, db: sqlite3.Connection) -> None:
        sched_id = None
        with db:
            try:
                log.debug(f'schedule with retention {self.retention}')
                # 先尝试新建路径，已有路径的共享策略无需随新周期重写。
                c = db.execute(self.INSERT_SCHEDULE,
                               (self.path,
                                self.subvol,
                                self.group,
                                json.dumps(self.retention),
                                self.rel_path,))
                # 新路径直接使用刚插入的主键关联周期。
                sched_id = c.lastrowid
            # 这里按路径冲突处理完整性错误，后续取值依赖同名行确实存在。
            except sqlite3.IntegrityError:
                # might be adding another schedule, retrieve sched id
                log.debug((f'found schedule entry for {self.path}, '
                           'trying to add meta'))
                # 复用已有编号，让不同起点或间隔的规则共用该路径。
                c = db.execute('SELECT id FROM schedules where path = ?',
                               (self.path,))
                sched_id = c.fetchone()[0]
                pass
            # 创建时间必须存在才能按库内格式写入。
            assert self.created, "self.created should be set"
            # 新周期固定启用，唯一键冲突会向外抛出，由新增命令报告已存在。
            db.execute(self.INSERT_SCHEDULE_META,
                       (sched_id,
                        self.start.strftime(SNAP_DB_TS_FORMAT),
                        self.created.strftime(SNAP_DB_TS_FORMAT),
                        self.repeat,
                        self.schedule,
                        1))

    # 支持按原始规格或起点删除部分周期，也可整条移除路径。
    @classmethod
    def rm_schedule(cls,
                    db: sqlite3.Connection,
                    path: str,
                    repeat: Optional[str],
                    start: Optional[str]) -> None:
        with db:
            # 先取得路径主键，限定后续删除和剩余周期计数的范围。
            cur = db.execute('SELECT id FROM schedules WHERE path = ?',
                             (path,))
            row = cur.fetchone()

            # 路径不存在时直接报错，和存在路径但筛选落空分开处理。
            if row is None:
                log.info(f'no schedule for {path} found')
                raise ValueError('SnapSchedule for {} not found'.format(path))

            id_ = tuple(row)

            # 有任一过滤条件就先删周期，保留其他规则使用的路径行。
            if repeat or start:
                meta_delete = ('DELETE FROM schedules_meta '
                               'WHERE schedule_id = ?')
                delete_param = id_
                # 这里名为 repeat 的入参匹配规格文本，而非间隔秒数。
                if repeat:
                    meta_delete += ' AND schedule = ?'
                    delete_param += (repeat,)
                # 同时给出起点时只删除两个条件都匹配的行。
                if start:
                    meta_delete += ' AND start = ?'
                    delete_param += (start,)
                # maybe only delete meta entry
                log.debug(f'executing {meta_delete}, {delete_param}')
                res = db.execute(meta_delete + ';', delete_param).rowcount
                # 删除行数为零时向命令端报告未命中。
                if res < 1:
                    raise ValueError(f'No schedule found for {repeat} {start}')
                # 周期删除先行提交，后续清理路径失败也无法回滚这次删除。
                db.execute('COMMIT;')
                # now check if we have schedules in meta left, if not delete
                # the schedule as well
                # 重新统计该路径的全部周期，停用的记录也算在内。
                meta_count = db.execute(
                    'SELECT COUNT() FROM schedules_meta WHERE schedule_id = ?',
                    id_)
                # 客户端使用 sqlite3.Row，这里直接与元组比较，即使计数为零也可能跳过清理。
                if meta_count.fetchone() == (0,):
                    log.debug(
                        'no more schedules left, cleaning up schedules table')
                    db.execute('DELETE FROM schedules WHERE id = ?;', id_)
            else:
                # just delete the schedule CASCADE DELETE takes care of the
                # rest
                # 客户端已开启外键约束，删除父行时一并移除其所有周期。
                db.execute('DELETE FROM schedules WHERE id = ?;', id_)

    # 保留策略只按路径读取，独立于周期的启停状态。
    GET_RETENTION = '''SELECT retention FROM schedules
    WHERE path = ?'''
    # 写回整份 JSON，读改写期间由客户端持有该文件系统的连接锁。
    UPDATE_RETENTION = '''UPDATE schedules
    SET retention = ?
    WHERE path = ?'''

    # 向已有路径追加策略，拒绝覆盖已经设置的单位。
    @classmethod
    def add_retention(cls,
                      db: sqlite3.Connection,
                      path: str,
                      retention_spec: str) -> None:
        with db:
            # 先查共享行，不能通过保留规则隐式创建新路径。
            row = db.execute(cls.GET_RETENTION, (path,)).fetchone()
            if row is None:
                raise ValueError(f'No schedule found for {path}')
            # 解析组合规格，完全没有匹配项才按无效规格拒绝。
            retention = parse_retention(retention_spec)
            if not retention:
                raise ValueError(f'Retention spec {retention_spec} is invalid')
            log.debug(f'db result is {tuple(row)}')
            current = row['retention']
            # 还原原策略以便逐个检查本次新增的单位。
            current_retention = json.loads(current)
            for r, v in retention.items():
                # 即使份数相同也视为冲突，整批新增都不会写入。
                if r in current_retention:
                    msg = (f'Retention for {r} is already present with value '
                           f'{current_retention[r]}. Please remove it first.')
                    raise FileExistsError(msg)
            # 全部通过后一次合并，保留未涉及的单位。
            current_retention.update(retention)
            db.execute(cls.UPDATE_RETENTION,
                       (json.dumps(current_retention), path))

    # 按单位和份数精确移除规则，避免误删已变更的配置。
    @classmethod
    def rm_retention(cls,
                     db: sqlite3.Connection,
                     path: str,
                     retention_spec: str) -> None:
        with db:
            # 必须先找到保存策略的路径行。
            row = db.execute(cls.GET_RETENTION, (path,)).fetchone()
            if row is None:
                raise ValueError(f'No schedule found for {path}')
            # 空匹配无法指明要移除的单位，直接拒绝。
            retention = parse_retention(retention_spec)
            if not retention:
                raise ValueError(f'Retention spec {retention_spec} is invalid')
            current = row['retention']
            current_retention = json.loads(current)
            # 逐项修改内存副本，后续任一项不匹配都不会写回前面的改动。
            for r, v in retention.items():
                # 仅单位相同还不够，调用方给出的份数也必须与当前值一致。
                if r not in current_retention or current_retention[r] != v:
                    msg = (f'Retention for {r}: {v} was not set for {path} '
                           'can\'t remove')
                    raise ValueError(msg)
                current_retention.pop(r)
            # 最后一项移除后写入空对象，清理时将采用默认份数限制。
            db.execute(cls.UPDATE_RETENTION,
                       (json.dumps(current_retention), path))

    def report(self) -> str:
        return self.report_json()

    def report_json(self) -> str:
        return json.dumps(dict(self.__dict__),
                          default=lambda o: o.strftime(SNAP_DB_TS_FORMAT))

    # 将规格末字符作为单位，其余部分必须能转换为整数。
    @classmethod
    def parse_schedule(cls, schedule: str) -> Tuple[int, str]:
        return int(schedule[0:-1]), schedule[-1]

    # 计算用于唯一键和定时取余的固定间隔秒数。
    @property
    def repeat(self) -> int:
        period = -1
        mult = ""
        try:
            period, mult = self.parse_schedule(self.schedule)
        # 数字部分解析失败时转换为命令可见的规格错误。
        except ValueError:
            raise ValueError('invalid schedule specified - period should be '
                             'non-zero positive value and multiplier should '
                             'be one of h,d,w,M,y e.g. 1h or 4d etc.')
        # 零或负间隔无法表示这里要求的正向重复周期。
        if period <= 0:
            raise ValueError('invalid schedule specified - period must be a '
                             'non-zero positive value e.g. 1h or 4d etc.')
        # 'm' is only for developer testing of minute level snapshots
        # 分钟能折算为秒，是否允许排程另由客户端配置决定。
        if mult == 'm':
            return period * 60
        elif mult == 'h':
            return period * 60 * 60
        # 一天按固定的二十四小时计算，不随本地时区变化。
        elif mult == 'd':
            return period * 60 * 60 * 24
        # 每周固定为七天。
        elif mult == 'w':
            return period * 60 * 60 * 24 * 7
        # 月周期固定为三十天，清理时的自然月分组另行计算。
        elif mult == 'M':
            return period * 60 * 60 * 24 * 30
        # 年周期固定为三百六十五天，不按闰年调整。
        elif mult == 'y':
            return period * 60 * 60 * 24 * 365
        else:
            # 保留规则中的 n 代表份数，不能充当创建周期。
            raise ValueError('invalid schedule specified - multiplier should '
                             'be one of h,d,w,M,y')

    # 同一条更新累加创建数并推进最近时间，仅在首次为空时补写首次时间。
    UPDATE_LAST = '''UPDATE schedules_meta
    SET
      last = ?,
      created_count = created_count + 1,
      first = CASE WHEN first IS NULL THEN ? ELSE first END
    WHERE EXISTS(
      SELECT id
      FROM schedules s
      WHERE s.id = schedules_meta.schedule_id
      AND s.path = ?
      AND schedules_meta.start = ?
      AND schedules_meta.repeat = ?);'''

    # 快照目录创建成功后按路径、起点和间隔登记本轮结果。
    def update_last(self, time: datetime, db: sqlite3.Connection) -> None:
        with db:
            # 两个时间占位符共用本轮创建时刻，避免首次和最近时间产生偏差。
            db.execute(self.UPDATE_LAST,
                       (time.strftime(SNAP_DB_TS_FORMAT),
                        time.strftime(SNAP_DB_TS_FORMAT),
                        self.path,
                        self.start.strftime(SNAP_DB_TS_FORMAT),
                        self.repeat))
        # 退出数据库事务后再同步当前实例，此处未检查实际命中行数。
        self.created_count += 1
        self.last = time
        # 已有首次记录时保留原值。
        if not self.first:
            self.first = time

    # 只停用匹配的周期，不删除历史统计或同路径的其他规则。
    UPDATE_INACTIVE = '''UPDATE schedules_meta
    SET
      active = 0
    WHERE EXISTS(
      SELECT id
      FROM schedules s
      WHERE s.id = schedules_meta.schedule_id
      AND s.path = ?
      AND schedules_meta.start = ?
      AND schedules_meta.repeat = ?);'''

    # 显式停用和创建时找不到目录都通过此处撤下规则。
    def set_inactive(self, db: sqlite3.Connection) -> None:
        with db:
            log.debug((f'Deactivating schedule ({self.repeat}, '
                       f'{self.start}) on path {self.path}'))
            # 用库内格式的起点和秒数定位路径下的目标周期。
            db.execute(self.UPDATE_INACTIVE,
                       (self.path,
                        self.start.strftime(SNAP_DB_TS_FORMAT),
                        self.repeat))
        # 对象标志随写库结果更新，已安排的定时器由客户端另行刷新。
        self.active = False

    # 重新启用原记录，沿用原起点计算下次触发时间。
    UPDATE_ACTIVE = '''UPDATE schedules_meta
    SET
      active = 1
    WHERE EXISTS(
      SELECT id
      FROM schedules s
      WHERE s.id = schedules_meta.schedule_id
      AND s.path = ?
      AND schedules_meta.start = ?
      AND schedules_meta.repeat = ?);'''

    # 将选中周期恢复为可调度状态。
    def set_active(self, db: sqlite3.Connection) -> None:
        with db:
            log.debug(f'Activating schedule ({self.repeat}, {self.start}) '
                      f'on path {self.path}')
            # 通过关联路径编号约束更新，避免改动其他目录的同规格规则。
            db.execute(self.UPDATE_ACTIVE,
                       (self.path,
                        self.start.strftime(SNAP_DB_TS_FORMAT),
                        self.repeat))
        # 事务正常退出后更新调用者持有的实例。
        self.active = True

    # 清理计数按删除份数累加，时间记在触发清理的周期上。
    UPDATE_PRUNED = '''UPDATE schedules_meta
    SET
      last_pruned = ?,
      pruned_count = pruned_count + ?
    WHERE EXISTS(
      SELECT id
      FROM schedules s
      WHERE s.id = schedules_meta.schedule_id
      AND s.path = ?
      AND schedules_meta.start = ?
      AND schedules_meta.repeat = ?);'''

    # 将一次非空清理的时间和删除数量写入对应周期。
    def update_pruned(self,
                      time: datetime,
                      db: sqlite3.Connection,
                      pruned: int) -> None:
        with db:
            # 调用方在整批目录删除完成后才传入本批数量。
            db.execute(self.UPDATE_PRUNED,
                       (time.strftime(SNAP_DB_TS_FORMAT), pruned,
                        self.path,
                        self.start.strftime(SNAP_DB_TS_FORMAT),
                        self.repeat))
        # 写库后同步实例的累计值和最近清理时间。
        self.pruned_count += pruned
        self.last_pruned = time
