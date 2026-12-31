import errno
import json
import rados
import rbd
import re
import traceback
import uuid

from contextlib import contextmanager
from datetime import datetime, timedelta
from functools import partial, wraps
from threading import Condition, Lock, Thread
from typing import cast, Any, Callable, Dict, Iterator, List, Optional, Tuple, TypeVar

from .common import (authorize_request, extract_pool_key, get_rbd_pools,
                     is_authorized, GLOBAL_POOL_KEY)


# 每个池的各命名空间在此对象的 OMAP 中保存待执行任务。
RBD_TASK_OID = "rbd_task"

# 序号决定工作线程遍历顺序，也是持久化键的来源。
TASK_SEQUENCE = "sequence"
# 对外使用独立的任务标识查询、取消和关联进度。
TASK_ID = "id"
# 目标引用同时用于查重和恢复动作参数。
TASK_REFS = "refs"
# 任务说明随记录保存，供进度模块使用。
TASK_MESSAGE = "message"
# 记录本进程内经过执行收尾的次数。
TASK_RETRY_ATTEMPTS = "retry_attempts"
# 下次允许尝试的本地时间。
TASK_RETRY_TIME = "retry_time"
# 最近一次需要重试的错误描述。
TASK_RETRY_MESSAGE = "retry_message"
# 仅执行期间输出运行标记。
TASK_IN_PROGRESS = "in_progress"
# 当前完成比例随运行标记一起返回。
TASK_PROGRESS = "progress"
# 取消标记供进度回调和列表识别。
TASK_CANCELED = "canceled"

# 按池名重新打开任务所属池。
TASK_REF_POOL_NAME = "pool_name"
# 命名空间同时限定任务对象位置和授权范围。
TASK_REF_POOL_NAMESPACE = "pool_namespace"
# 普通镜像与迁移动作执行时按名称定位。
TASK_REF_IMAGE_NAME = "image_name"
# 镜像标识参与查重，回收站删除还直接依赖此标识。
TASK_REF_IMAGE_ID = "image_id"
# 动作字段决定恢复时的合法性以及执行函数。
TASK_REF_ACTION = "action"

# 解除克隆对父镜像的依赖。
TASK_REF_ACTION_FLATTEN = "flatten"
# 删除活动目录中的镜像。
TASK_REF_ACTION_REMOVE = "remove"
# 删除已经进入回收站的镜像。
TASK_REF_ACTION_TRASH_REMOVE = "trash remove"
# 推进已准备或执行中的迁移。
TASK_REF_ACTION_MIGRATION_EXECUTE = "migrate execute"
# 确认数据执行阶段已完成的迁移。
TASK_REF_ACTION_MIGRATION_COMMIT = "migrate commit"
# 请求放弃当前迁移。
TASK_REF_ACTION_MIGRATION_ABORT = "migrate abort"

# 只恢复工作线程能够分派的动作。
VALID_TASK_ACTIONS = [TASK_REF_ACTION_FLATTEN,
                      TASK_REF_ACTION_REMOVE,
                      TASK_REF_ACTION_TRASH_REMOVE,
                      TASK_REF_ACTION_MIGRATION_EXECUTE,
                      TASK_REF_ACTION_MIGRATION_COMMIT,
                      TASK_REF_ACTION_MIGRATION_ABORT]

# 每多一次尝试就增加三十秒等待。
TASK_RETRY_INTERVAL = timedelta(seconds=30)
# 单次退避最多三百秒。
TASK_MAX_RETRY_INTERVAL = timedelta(seconds=300)
# 成功完成的近期记录最多保留五十项用于识别重放。
MAX_COMPLETED_TASKS = 50


T = TypeVar('T')
# 让限频包装器保留原进度更新函数的调用类型。
FuncT = TypeVar('FuncT', bound=Callable[..., Any])


# 限制连续进度上报的频率，跳过的更新不会另行排队。
class Throttle:
    # 为被装饰的函数保存跨调用的计时状态。
    def __init__(self: Any, throttle_period: timedelta) -> None:
        # 两次实际调用之间至少间隔指定时长。
        self.throttle_period = throttle_period
        # 远早于当前时间的初值允许第一次调用立即通过。
        self.time_of_last_call = datetime.min

    # 为进度更新函数安装按墙钟计时的包装器。
    def __call__(self: 'Throttle', fn: FuncT) -> FuncT:
        @wraps(fn)
        # 同一装饰器实例的调用共享最近放行时间。
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            now = datetime.now()
            # 未满间隔直接略过，不阻塞底层进度回调。
            if self.time_of_last_call + self.throttle_period <= now:
                # 在调用前更新时间，后续判断从本次放行开始计时。
                self.time_of_last_call = now
                return fn(*args, **kwargs)
        return cast(FuncT, wrapper)


# 用字符串字段记录动作、目标和可用的镜像标识。
TaskRefsT = Dict[str, str]


# 将可持久化的任务身份与本轮执行的临时状态放在一起。
class Task:
    # 新建和恢复都从未执行状态开始。
    def __init__(self, sequence: int, task_id: str, message: str, refs: TaskRefsT):
        # 由处理器分配的顺序号用于排序和定位 OMAP 条目。
        self.sequence = sequence
        # UUID 连接客户端请求和进度事件。
        self.task_id = task_id
        # 操作说明在重载后仍可用于发布进度。
        self.message = message
        # 保存再次打开池和分派动作所需的引用。
        self.refs = refs
        # 首次尝试前没有重试原因。
        self.retry_message: Optional[str] = None
        # 执行收尾时递增，用来计算线性退避。
        self.retry_attempts = 0
        # 空值允许下一轮立即选中该任务。
        self.retry_time: Optional[datetime] = None
        # 释放任务锁执行操作前置位。
        self.in_progress = False
        # 进度按已完成量占总量的比例保存。
        self.progress = 0.0
        # 取消请求置位后由进度回调检查。
        self.canceled = False
        # 终态失败会阻止任务进入成功重放缓存。
        self.failed = False
        # 记录是否已尝试创建进度事件，避免重复走首次发布路径。
        self.progress_posted = False

    # 字符串表示沿用任务的序列化内容。
    def __str__(self) -> str:
        return self.to_json()

    # 将序号编码为补零的十六进制字节键，供写入与删除共用。
    @property
    def sequence_key(self) -> bytes:
        return "{0:016X}".format(self.sequence).encode()

    # 将取消同时标记为终态失败，供回调和进度收尾识别。
    def cancel(self) -> None:
        self.canceled = True
        # 通过统一失败路径记录取消原因。
        self.fail("Operation canceled")

    # 保存终态错误，区别于仍需重试的库异常。
    def fail(self, message: str) -> None:
        self.failed = True
        # 失败说明只在标记失败后供进度模块读取。
        self.failure_message = message

    # 输出固定身份字段并按当前状态附加运行信息。
    def to_dict(self) -> Dict[str, Any]:
        d = {TASK_SEQUENCE: self.sequence,
             TASK_ID: self.task_id,
             TASK_MESSAGE: self.message,
             TASK_REFS: self.refs
             }
        # 仅发生可重试错误后才有重试说明。
        if self.retry_message:
            d[TASK_RETRY_MESSAGE] = self.retry_message
        # 跳过初始值为零的尝试次数。
        if self.retry_attempts:
            d[TASK_RETRY_ATTEMPTS] = self.retry_attempts
        # 将下次尝试时间转成可序列化的本地时间文本。
        if self.retry_time:
            d[TASK_RETRY_TIME] = self.retry_time.isoformat()
        # 只对执行中的任务附带完成比例。
        if self.in_progress:
            d[TASK_IN_PROGRESS] = True
            d[TASK_PROGRESS] = self.progress
        # 已标记取消的运行任务可能仍在内存索引中。
        if self.canceled:
            d[TASK_CANCELED] = True
        return d

    # 入队时持久化的文本也作为命令应答。
    def to_json(self) -> str:
        return str(json.dumps(self.to_dict()))

    # 从持久化记录恢复任务身份，运行标记和退避时间重新初始化。
    @classmethod
    def from_json(cls, val: str) -> 'Task':
        try:
            # 解析单个序号键对应的任务记录。
            d = json.loads(val)
            action = d.get(TASK_REFS, {}).get(TASK_REF_ACTION)
            # 未知或缺失的动作不能进入待执行索引。
            if action not in VALID_TASK_ACTIONS:
                raise ValueError("Invalid task action: {}".format(action))

            # 恢复只取四个基础字段，忽略可选运行状态。
            return Task(d[TASK_SEQUENCE], d[TASK_ID], d[TASK_MESSAGE], d[TASK_REFS])
        # 无效 JSON 交给加载循环逐项跳过。
        except json.JSONDecodeError as e:
            raise ValueError("Invalid JSON ({})".format(str(e)))
        # 基础字段缺失时指出具体缺少的键。
        except KeyError as e:
            raise ValueError("Invalid task format (missing key {})".format(str(e)))


# pool_name, namespace, image_name
# 第三段通常是镜像名，回收站删除将其解释为镜像标识。
ImageSpecT = Tuple[str, str, str]
# pool_name, namespace
# 池名和命名空间共同定位任务对象。
PoolSpecT = Tuple[str, str]
# 迁移状态提供阶段和源、目标镜像信息。
MigrationStatusT = Dict[str, str]


# 在命令线程和单个执行线程之间管理持久任务及其进度。
class TaskHandler:
    # 类级锁串行保护队列索引、当前任务和取消标记。
    lock = Lock()
    # 入队通知与工作线程的定时等待使用同一把锁。
    condition = Condition(lock)

    # 执行期间通过实例属性指向当前任务，供取消和回调检查。
    in_progress_task = None
    # 按序号调度的字典定义在类上，重建处理器不会自动清空它。
    tasks_by_sequence: Dict[int, Task] = dict()
    # 命令按 UUID 查询同一批任务，此字典也由实例共享。
    tasks_by_id: Dict[str, Task] = dict()

    # 近期成功任务用于重放查找，截取尾部时会重新绑定实例属性。
    completed_tasks: List[Task] = []

    # 首次分配从零递增，恢复时按已知最大序号校准。
    sequence = 0

    # 每个处理器实例持有自己的工作线程和退出标记。
    def __init__(self, module: Any) -> None:
        # 通过所属模块访问集群及远端进度服务。
        self.module = module
        # 执行和恢复错误写入模块日志。
        self.log = module.log

        # 停止标记在每批任务开始前读取。
        self.stop_thread = False
        # 线程创建后等任务恢复完成才启动。
        self.thread = Thread(target=self.run)

    # 在任务锁内装载索引，随后启动执行循环。
    def setup(self) -> None:
        with self.lock:
            # 扫描各池的默认和具名命名空间。
            self.init_task_queue()
        self.thread.start()

    # 从 Ceph 选项读取省略池名时的目标池。
    @property
    def default_pool_name(self) -> str:
        return self.module.get_ceph_option("rbd_default_pool")

    # 将可选池路径补全为可直接打开的范围。
    def extract_pool_spec(self, pool_spec: str) -> PoolSpecT:
        # 复用公共解析器区分未指定范围和显式池名。
        pool_spec = extract_pool_key(pool_spec)
        # 任务缺省范围落到默认池的默认命名空间。
        if pool_spec == GLOBAL_POOL_KEY:
            pool_spec = (self.default_pool_name, '')
        return cast(PoolSpecT, pool_spec)

    # 将镜像路径拆成池名、命名空间和目标段。
    def extract_image_spec(self, image_spec: str) -> ImageSpecT:
        # 允许省略池和命名空间，目标段不接受快照后缀。
        match = re.match(r'^(?:([^/]+)/(?:([^/]+)/)?)?([^/@]+)$',
                         image_spec or '')
        # 无法解析时在打开池前报告输入错误。
        if not match:
            raise ValueError("Invalid image spec: {}".format(image_spec))
        # 缺省池取配置值，省略的命名空间用空串表示。
        return (match.group(1) or self.default_pool_name, match.group(2) or '',
                match.group(3))

    # 请求工作线程在循环边界退出并等待它结束。
    def shutdown(self) -> None:
        self.log.info("TaskHandler: shutting down")
        # 置位本身不会取消正在执行的底层操作。
        self.stop_thread = True
        # 只有线程已启动且仍在运行时才等待。
        if self.thread.is_alive():
            self.log.debug("TaskHandler: joining thread")
            self.thread.join()
        self.log.info("TaskHandler: shut down")

    # 按序处理本轮已满足重试时间的任务。
    def run(self) -> None:
        try:
            self.log.info("TaskHandler: starting")
            while not self.stop_thread:
                # 持锁选取序号，单项执行期间会暂时释放此锁。
                with self.lock:
                    now = datetime.now()
                    # 先固定本轮可运行序号，跳过仍在退避的任务。
                    for sequence in sorted([sequence for sequence, task
                                            in self.tasks_by_sequence.items()
                                            if not task.retry_time or task.retry_time <= now]):
                        # 逐个按序号重新取任务，依赖该项仍留在索引中。
                        self.execute_task(sequence)

                    # 释放锁等待入队通知，最多五秒后复查重试期限。
                    self.condition.wait(5)
                    self.log.debug("TaskHandler: tick")

        # 将连接失效通知模块恢复线程，本轮停止分派。
        except (rados.ConnectionShutdown, rbd.ConnectionShutdown):
            self.log.exception("TaskHandler: client blocklisted")
            self.module.client_blocklisted.set()
        # 其他未捕获异常会终止任务线程。
        except Exception as ex:
            self.log.fatal("Fatal runtime error: {}\n{}".format(
                ex, traceback.format_exc()))

    # 在任务指定的池和命名空间内借出临时上下文。
    @contextmanager
    def open_ioctx(self, spec: PoolSpecT) -> Iterator[rados.Ioctx]:
        try:
            # 退出作用域时自动关闭本次打开的池上下文。
            with self.module.rados.open_ioctx(spec[0]) as ioctx:
                # 先设置目标空间，确保任务记录和镜像访问处于同一范围。
                ioctx.set_namespace(spec[1])
                yield ioctx
        # 记录目标缺失后继续传播，由调用方判断如何收尾。
        except rados.ObjectNotFound:
            self.log.error("Failed to locate pool {}".format(spec[0]))
            raise

    # 组合任务说明和错误消息中引用的镜像路径。
    @classmethod
    def format_image_spec(cls, image_spec: ImageSpecT) -> str:
        image = image_spec[2]
        # 默认命名空间省略中间段。
        if image_spec[1]:
            image = "{}/{}".format(image_spec[1], image)
        # 有池名时为目标补上池前缀。
        if image_spec[0]:
            image = "{}/{}".format(image_spec[0], image)
        return image

    # 从 RBD 池恢复任务并确定后续序号的起点。
    def init_task_queue(self) -> None:
        # 遍历 mgr 标记为 RBD 应用的各池。
        for pool_id, pool_name in get_rbd_pools(self.module).items():
            try:
                # 按池号打开一次上下文并在各空间间复用。
                with self.module.rados.open_ioctx2(int(pool_id)) as ioctx:
                    # 切换之前先读取默认命名空间的任务。
                    self.load_task_queue(ioctx, pool_name)

                    try:
                        # 枚举额外需要恢复的具名空间。
                        namespaces = rbd.RBD().namespace_list(ioctx)
                    # 不支持命名空间时保留默认空间结果并转到下一池。
                    except rbd.OperationNotSupported:
                        self.log.debug("Namespaces not supported")
                        continue

                    # 每轮先切换空间，再读取同名任务对象。
                    for namespace in namespaces:
                        ioctx.set_namespace(namespace)
                        self.load_task_queue(ioctx, pool_name)

            # 扫描期间已经消失的池直接跳过。
            except rados.ObjectNotFound:
                # pool DNE
                pass

        # 有已知任务时从最大序号继续分配，避免覆盖现存键。
        if self.tasks_by_sequence:
            self.sequence = list(sorted(self.tasks_by_sequence.keys()))[-1]

        self.log.debug("sequence={}, tasks_by_sequence={}, tasks_by_id={}".format(
            self.sequence, str(self.tasks_by_sequence), str(self.tasks_by_id)))

    # 分页恢复当前命名空间内的待执行记录。
    def load_task_queue(self, ioctx: rados.Ioctx, pool_name: str) -> None:
        pool_spec = pool_name
        if ioctx.nspace:
            pool_spec += "/{}".format(ioctx.nspace)

        # 首次从空游标之后读取。
        start_after = ''
        try:
            # 每轮用独立读操作请求下一页任务。
            while True:
                with rados.ReadOpCtx() as read_op:
                    self.log.info("load_task_task: {}, start_after={}".format(
                        pool_spec, start_after))
                    # 从上一页末键之后最多取一百二十八个键值对。
                    it, ret = ioctx.get_omap_vals(read_op, start_after, "", 128)
                    # 执行读操作后再枚举本页结果。
                    ioctx.operate_read_op(read_op, RBD_TASK_OID)

                    # 物化本页以区分空页和非空页。
                    it = list(it)
                    for k, v in it:
                        # 先移动游标，任务内容解析失败也能继续翻页。
                        start_after = k
                        v = v.decode()
                        self.log.info("load_task_task: task={}".format(v))

                        try:
                            # 校验动作并恢复任务的基础字段。
                            task = Task.from_json(v)
                            # 已有持久化记录只补内存索引，不重复写入。
                            self.append_task(task)
                        # 单条任务解析失败时保留原记录并继续读取。
                        except ValueError:
                            self.log.error("Failed to decode task: pool_spec={}, task={}".format(pool_spec, v))

                    # 空页表示本轮扫描已经结束。
                    if not it:
                        break

        # 迭代结束无需额外清理任务。
        except StopIteration:
            pass
        # 没有任务对象的空间按空队列处理。
        except rados.ObjectNotFound:
            # rbd_task DNE
            pass

    # 将同一任务同时发布到执行索引和命令索引。
    def append_task(self, task: Task) -> None:
        # 执行线程按顺序号取任务。
        self.tasks_by_sequence[task.sequence] = task
        # 查询和取消命令以 UUID 定位任务。
        self.tasks_by_id[task.task_id] = task

    # 在重放请求无法再取得镜像标识时允许按其他引用查重。
    def task_refs_match(self, task_refs: TaskRefsT, refs: TaskRefsT) -> bool:
        # 仅新请求缺失标识时放宽比较，双方都有标识时必须一致。
        if TASK_REF_IMAGE_ID not in refs and TASK_REF_IMAGE_ID in task_refs:
            # 修改副本，避免破坏原任务执行所需的引用。
            task_refs = task_refs.copy()
            del task_refs[TASK_REF_IMAGE_ID]

        self.log.debug("task_refs_match: ref1={}, ref2={}".format(task_refs, refs))
        # 动作、池、命名空间等剩余字段必须完全匹配。
        return task_refs == refs

    # 优先复用活动任务，其次识别近期成功任务的命令重放。
    def find_task(self, refs: TaskRefsT) -> Optional[Task]:
        self.log.debug("find_task: refs={}".format(refs))

        # search for dups and return the original
        # 倒序遍历的是任务标识，不能据此推断提交时间。
        for task_id in reversed(sorted(self.tasks_by_id.keys())):
            task = self.tasks_by_id[task_id]
            # 命中后返回原任务，避免重复登记同一动作。
            if self.task_refs_match(task.refs, refs):
                return task

        # search for a completed task (message replay)
        # 成功缓存按完成顺序从近到远检查。
        for task in reversed(self.completed_tasks):
            if self.task_refs_match(task.refs, refs):
                return task
        # 两类索引都未命中时才允许调用方继续检查新任务。
        else:
            return None

    # 在调用者持锁期间分配任务身份，先写入池再发布到内存。
    def add_task(self,
                 ioctx: rados.Ioctx,
                 message: str,
                 refs: TaskRefsT) -> str:
        self.log.debug("add_task: message={}, refs={}".format(message, refs))

        # ensure unique uuid across all pools
        # 持续生成 UUID，直到与活动任务索引中的键不冲突。
        while True:
            task_id = str(uuid.uuid4())
            if task_id not in self.tasks_by_id:
                break

        # 先递增再构造任务，后续写入失败也不会回退序号。
        self.sequence += 1
        task = Task(self.sequence, task_id, message, refs)

        # add the task to the rbd_task omap
        # 以任务初始状态生成持久化值和返回文本。
        task_json = task.to_json()
        # 以序号定位记录，值为编码后的任务描述。
        omap_keys = (task.sequence_key, )
        omap_vals = (str.encode(task_json), )
        self.log.info("adding task: %s %s",
                      omap_keys[0].decode(),
                      omap_vals[0].decode())

        # 在目标命名空间内构造一次 OMAP 写操作。
        with rados.WriteOpCtx() as write_op:
            # 此处只是把键值对加入写操作。
            ioctx.set_omap(write_op, omap_keys, omap_vals)
            # 写操作返回后才允许执行线程发现新任务。
            ioctx.operate_write_op(write_op, RBD_TASK_OID)
        # 同步更新按序号和标识建立的两份索引。
        self.append_task(task)

        # 通知等待者，执行线程重新取得任务锁后才能开始。
        self.condition.notify()
        # 返回的是入队时的任务描述，底层镜像操作尚待执行。
        return task_json

    # 按上下文可用性删除持久化记录，并按需延迟清理内存。
    def remove_task(self,
                    ioctx: Optional[rados.Ioctx],
                    task: Task,
                    remove_in_memory: bool = True) -> None:
        self.log.info("remove_task: task={}".format(str(task)))
        # 池已无法打开时只能清理内存。
        if ioctx:
            try:
                with rados.WriteOpCtx() as write_op:
                    # 使用与入队时相同的序号键定位待删记录。
                    omap_keys = (task.sequence_key, )
                    ioctx.remove_omap_keys(write_op, omap_keys)
                    # 删除写入返回后才继续处理内存索引。
                    ioctx.operate_write_op(write_op, RBD_TASK_OID)
            # 任务对象已经不存在时仍可继续收尾。
            except rados.ObjectNotFound:
                pass

        # 正在执行的取消请求可暂时保留内存引用。
        if remove_in_memory:
            try:
                # 依次撤销按标识和按序号的可见性。
                del self.tasks_by_id[task.task_id]
                del self.tasks_by_sequence[task.sequence]

                # keep a record of the last N tasks to help avoid command replay
                # races
                # 只有成功且未取消的任务才用于后续重放判断。
                if not task.failed and not task.canceled:
                    self.log.debug("remove_task: moving to completed tasks")
                    self.completed_tasks.append(task)
                    # 仅保留最近五十个成功记录。
                    self.completed_tasks = self.completed_tasks[-MAX_COMPLETED_TASKS:]

            # 忽略删除时的缺键，不再向外传播。
            except KeyError:
                pass

    # 在任务锁内领取任务，锁外执行耗时操作，再持锁完成或安排重试。
    def execute_task(self, sequence: int) -> None:
        # 按本批序号直接索引，未在这里重查并发取消后是否仍存在。
        task = self.tasks_by_sequence[sequence]
        self.log.info("execute_task: task={}".format(str(task)))

        # 区分打开池失败和已进入池上下文后的对象缺失。
        pool_valid = False
        try:
            # 按持久化的池名和命名空间恢复执行环境。
            with self.open_ioctx((task.refs[TASK_REF_POOL_NAME],
                                  task.refs[TASK_REF_POOL_NAMESPACE])) as ioctx:
                # 此后对象缺失走可重试分支。
                pool_valid = True

                action = task.refs[TASK_REF_ACTION]
                # 由已保存的动作选择具体 librbd 调用。
                execute_fn = {TASK_REF_ACTION_FLATTEN: self.execute_flatten,
                              TASK_REF_ACTION_REMOVE: self.execute_remove,
                              TASK_REF_ACTION_TRASH_REMOVE: self.execute_trash_remove,
                              TASK_REF_ACTION_MIGRATION_EXECUTE: self.execute_migration_execute,
                              TASK_REF_ACTION_MIGRATION_COMMIT: self.execute_migration_commit,
                              TASK_REF_ACTION_MIGRATION_ABORT: self.execute_migration_abort
                              }.get(action)
                # 未识别动作只记错，不执行正常删除路径。
                if not execute_fn:
                    self.log.error("Invalid task action: {}".format(action))
                else:
                    # 释放锁前发布运行标记及当前任务，便于并发查询和取消。
                    task.in_progress = True
                    self.in_progress_task = task

                    # 底层操作可能耗时或发起进度回调，先让其他线程取得任务锁。
                    self.lock.release()
                    try:
                        # 执行函数可能直接标记终态失败，也可能抛出可重试异常。
                        execute_fn(ioctx, task)

                    # 底层响应取消时继续执行后续进度和队列收尾。
                    except rbd.OperationCanceled:
                        self.log.info("Operation canceled: task={}".format(
                            str(task)))

                    finally:
                        # 无论操作怎样退出都先恢复外层要求的持锁状态。
                        self.lock.acquire()

                        # 清除运行标记和当前任务引用，阻止后续回调沿用。
                        task.in_progress = False
                        self.in_progress_task = None

                    # 按任务失败标记通知进度模块。
                    self.complete_progress(task)
                    # 进度收尾后删除持久记录及内存索引。
                    self.remove_task(ioctx, task)

        # 对象缺失时根据打开上下文是否成功决定去留。
        except rados.ObjectNotFound as e:
            self.log.error("execute_task: {}".format(e))
            # 已进入池时保留任务，记录原因并尝试重置进度事件。
            if pool_valid:
                task.retry_message = "{}".format(e)
                self.update_progress(task, 0)
            else:
                # pool DNE -- remove in-memory task
                # 池不可用时结束进度，跳过无法执行的持久化删除。
                self.complete_progress(task)
                self.remove_task(None, task)

        # 连接失效继续抛给工作循环，触发模块级恢复。
        except (rados.ConnectionShutdown, rbd.ConnectionShutdown):
            raise

        # 其余未被执行函数吸收的库错误保留任务供后续重试。
        except (rados.Error, rbd.Error) as e:
            self.log.error("execute_task: {}".format(e))
            task.retry_message = "{}".format(e)
            # 只更新已有进度事件，不强制创建新事件。
            self.update_progress(task, 0)

        # 所有退出路径均更新尝试信息，只有仍在索引中的任务会再次被调度。
        finally:
            task.in_progress = False
            # 尝试次数在本轮结束时递增，首次退避即为三十秒。
            task.retry_attempts += 1
            # 从当前时间起线性延后，最长等待五分钟。
            task.retry_time = datetime.now() + min(
                TASK_RETRY_INTERVAL * task.retry_attempts,
                TASK_MAX_RETRY_INTERVAL)

    # 从 librbd 进度回调更新比例，并把取消意图传回执行方。
    def progress_callback(self, task: Task, current: int, total: int) -> int:
        # 用当前量除以总量，依赖调用方提供非零总量。
        progress = float(current) / float(total)
        self.log.debug("progress_callback: task={}, progress={}".format(
            str(task), progress))

        # avoid deadlocking when a new command comes in during a progress callback
        # 非阻塞取锁失败时跳过本次进度及取消检查，让操作继续。
        if not self.lock.acquire(False):
            return 0

        try:
            # 当前任务已清除或被取消时向 librbd 返回取消错误。
            if not self.in_progress_task or self.in_progress_task.canceled:
                return -rbd.ECANCELED
            # 在锁内更新供任务列表读取的比例。
            self.in_progress_task.progress = progress
        finally:
            # 即使提前返回取消也释放任务锁。
            self.lock.release()

        # 首个有效回调在锁外创建进度事件。
        if not task.progress_posted:
            # delayed creation of progress event until first callback
            self.post_progress(task, progress)
        # 后续回调通过限频路径减少跨模块更新。
        else:
            self.throttled_update_progress(task, progress)

        # 返回零允许底层操作继续。
        return 0

    # 按名称打开克隆并解除父镜像依赖。
    def execute_flatten(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_flatten: task={}".format(str(task)))

        try:
            # 执行时按名称重新打开镜像，此处没有用入队时保存的标识再做比对。
            with rbd.Image(ioctx, task.refs[TASK_REF_IMAGE_NAME]) as image:
                # 将任务绑定到进度回调，退出作用域后关闭镜像。
                image.flatten(on_progress=partial(self.progress_callback, task))
        # 没有父镜像按终态失败处理，避免不断重试。
        except rbd.InvalidArgument:
            task.fail("Image does not have parent")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))
        # 目标消失时标记失败并由外层移除任务。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 在所属命名空间按名称删除镜像并转发进度。
    def execute_remove(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_remove: task={}".format(str(task)))

        try:
            # 删除期间允许回调检查取消请求。
            rbd.RBD().remove(ioctx, task.refs[TASK_REF_IMAGE_NAME],
                             on_progress=partial(self.progress_callback, task))
        # 目标已经消失时结束任务并报告失败。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 从回收站按镜像标识删除目标。
    def execute_trash_remove(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_trash_remove: task={}".format(str(task)))

        try:
            # 使用回收站标识定位条目，沿用任务进度回调。
            rbd.RBD().trash_remove(ioctx, task.refs[TASK_REF_IMAGE_ID],
                                   on_progress=partial(self.progress_callback, task))
        # 条目已不在回收站时不再等待重试。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 执行迁移的数据搬移阶段。
    def execute_migration_execute(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_migration_execute: task={}".format(str(task)))

        try:
            # 在任务所属上下文按名称执行迁移并报告进度。
            rbd.RBD().migration_execute(ioctx, task.refs[TASK_REF_IMAGE_NAME],
                                        on_progress=partial(self.progress_callback, task))
        # 镜像消失时标记迁移执行失败。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))
        # 已不处于迁移状态时结束该执行请求。
        except rbd.InvalidArgument:
            task.fail("Image is not migrating")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 对已完成执行阶段的迁移进行提交。
    def execute_migration_commit(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_migration_commit: task={}".format(str(task)))

        try:
            # 提交期间通过同一任务回调检查取消和上报进度。
            rbd.RBD().migration_commit(ioctx, task.refs[TASK_REF_IMAGE_NAME],
                                       on_progress=partial(self.progress_callback, task))
        # 找不到提交目标时按终态失败收尾。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))
        # 执行阶段未完成或迁移已失效时停止提交。
        except rbd.InvalidArgument:
            task.fail("Image is not migrating or migration not executed")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 请求 librbd 中止指定镜像的迁移。
    def execute_migration_abort(self, ioctx: rados.Ioctx, task: Task) -> None:
        self.log.info("execute_migration_abort: task={}".format(str(task)))

        try:
            # 中止迁移本身也会产生可取消的任务进度。
            rbd.RBD().migration_abort(ioctx, task.refs[TASK_REF_IMAGE_NAME],
                                      on_progress=partial(self.progress_callback, task))
        # 目标缺失使中止任务失败。
        except rbd.ImageNotFound:
            task.fail("Image does not exist")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))
        # 已无迁移可中止时标记失败，避免进入退避循环。
        except rbd.InvalidArgument:
            task.fail("Image is not migrating")
            self.log.info("{}: task={}".format(task.failure_message, str(task)))

    # 将成功、失败或取消状态同步给进度模块。
    def complete_progress(self, task: Task) -> None:
        # 未收到过回调的任务也需要先建立进度事件。
        if not task.progress_posted:
            # ensure progress event exists before we complete/fail it
            # 以零进度补发事件后再发送终态。
            self.post_progress(task, 0)

        self.log.debug("complete_progress: task={}".format(str(task)))
        try:
            # 取消也会设置失败标记，使用保存的失败说明。
            if task.failed:
                # 按任务 UUID 结束对应的失败事件。
                self.module.remote("progress", "fail", task.task_id,
                                   task.failure_message)
            else:
                # 未标记失败时通知进度模块完成。
                self.module.remote("progress", "complete", task.task_id)
        # 进度模块不可用不阻止队列清理。
        except ImportError:
            # progress module is disabled
            pass

    # 将任务来源、目标引用及完成比例送到进度模块。
    def _update_progress(self, task: Task, progress: float) -> None:
        self.log.debug("update_progress: task={}, progress={}".format(str(task), progress))
        try:
            # 单独构造事件引用，避免修改用于查重的任务引用。
            refs = {"origin": "rbd_support"}
            refs.update(task.refs)

            # 同一任务始终使用同一个事件标识。
            self.module.remote("progress", "update", task.task_id,
                               task.message, progress, refs)
        # 未启用进度模块时允许任务继续。
        except ImportError:
            # progress module is disabled
            pass

    # 首次上报后标记已经尝试创建事件。
    def post_progress(self, task: Task, progress: float) -> None:
        self._update_progress(task, progress)
        # 即使可选模块未启用，此标记也会置位。
        task.progress_posted = True

    # 仅刷新已尝试发布的事件。
    def update_progress(self, task: Task, progress: float) -> None:
        # 首次回调前发生重试时不额外创建事件。
        if task.progress_posted:
            self._update_progress(task, progress)

    # 后续进度上报共用一秒的最小调用间隔。
    @Throttle(timedelta(seconds=1))
    def throttled_update_progress(self, task: Task, progress: float) -> None:
        # 通过限频检查后仍需确认事件已发布。
        self.update_progress(task, progress)

    # 在入队前核实克隆及其父镜像，并优先识别重放。
    def queue_flatten(self, image_spec: str) -> Tuple[int, str, str]:
        # 解析并补全池名、命名空间和克隆名称。
        image_spec = self.extract_image_spec(image_spec)

        # 在打开镜像前校验当前命令的目标权限。
        authorize_request(self.module, image_spec[0], image_spec[1])
        self.log.info("queue_flatten: {}".format(image_spec))

        # 动作和路径构成基础引用，打开成功后再补镜像标识。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_FLATTEN,
                TASK_REF_POOL_NAME: image_spec[0],
                TASK_REF_POOL_NAMESPACE: image_spec[1],
                TASK_REF_IMAGE_NAME: image_spec[2]}

        # 在目标所在空间内完成查询和任务写入。
        with self.open_ioctx(image_spec[:2]) as ioctx:
            try:
                # 临时打开克隆，取得当前镜像标识以区分同名重建。
                with rbd.Image(ioctx, image_spec[2]) as image:
                    refs[TASK_REF_IMAGE_ID] = image.id()

                    try:
                        # 查询父标识，确认仍有需要解除的依赖。
                        parent_image_id = image.parent_id()
                    # 父项缺失先记为空，给重放检查保留机会。
                    except rbd.ImageNotFound:
                        parent_image_id = None

            # 镜像缺失也先尝试按原名称查重。
            except rbd.ImageNotFound:
                pass

            # 在拒绝无父镜像之前检查是否已有同一操作。
            task = self.find_task(refs)
            # 命中活动记录或成功缓存时直接返回原任务。
            if task:
                return 0, task.to_json(), ''

            # 查重未命中且没有镜像标识时报告目标缺失。
            if TASK_REF_IMAGE_ID not in refs:
                raise rbd.ImageNotFound("Image {} does not exist".format(
                    self.format_image_spec(image_spec)), errno=errno.ENOENT)
            # 当前镜像没有父项时无法提交新的扁平化任务。
            if not parent_image_id:
                raise rbd.ImageNotFound("Image {} does not have a parent".format(
                    self.format_image_spec(image_spec)), errno=errno.ENOENT)

            # 写入待执行记录后返回其描述。
            return 0, self.add_task(ioctx,
                                    "Flattening image {}".format(
                                        self.format_image_spec(image_spec)),
                                    refs), ""

    # 核对镜像和快照状态后登记后台删除请求。
    def queue_remove(self, image_spec: str) -> Tuple[int, str, str]:
        # 将路径补全为可用于授权和查重的三元组。
        image_spec = self.extract_image_spec(image_spec)

        # 先验证目标池和空间的访问权限。
        authorize_request(self.module, image_spec[0], image_spec[1])
        self.log.info("queue_remove: {}".format(image_spec))

        # 删除动作与其他同名镜像操作分开查重。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_REMOVE,
                TASK_REF_POOL_NAME: image_spec[0],
                TASK_REF_POOL_NAMESPACE: image_spec[1],
                TASK_REF_IMAGE_NAME: image_spec[2]}

        # 在同一空间内检查目标并写入任务。
        with self.open_ioctx(image_spec[:2]) as ioctx:
            try:
                # 临时打开镜像取得本次查重使用的标识。
                with rbd.Image(ioctx, image_spec[2]) as image:
                    refs[TASK_REF_IMAGE_ID] = image.id()
                    # 在关闭句柄前取出快照列表供后续判断。
                    snaps = list(image.list_snaps())

            # 镜像可能已被之前的请求删除，先保留名称用于查重。
            except rbd.ImageNotFound:
                pass

            # 删除重放可命中近期成功记录。
            task = self.find_task(refs)
            # 已有匹配任务时无需重新检查快照状态。
            if task:
                return 0, task.to_json(), ''

            # 没有匹配记录且未能取得标识时返回不存在。
            if TASK_REF_IMAGE_ID not in refs:
                raise rbd.ImageNotFound("Image {} does not exist".format(
                    self.format_image_spec(image_spec)), errno=errno.ENOENT)
            # 仍有快照时以忙错误拒绝新删除任务。
            if snaps:
                raise rbd.ImageBusy("Image {} has snapshots".format(
                    self.format_image_spec(image_spec)), errno=errno.EBUSY)

            # 将删除动作写入目标空间的任务对象。
            return 0, self.add_task(ioctx,
                                    "Removing image {}".format(
                                        self.format_image_spec(image_spec)),
                                    refs), ''

    # 为回收站条目创建按标识执行的删除任务。
    def queue_trash_remove(self, image_id_spec: str) -> Tuple[int, str, str]:
        # 复用镜像路径语法，末段解释为回收站标识。
        image_id_spec = self.extract_image_spec(image_id_spec)

        # 在查询条目之前核对所属范围的权限。
        authorize_request(self.module, image_id_spec[0], image_id_spec[1])
        self.log.info("queue_trash_remove: {}".format(image_id_spec))

        # 查重引用直接携带标识，不需要恢复原镜像名称。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_TRASH_REMOVE,
                TASK_REF_POOL_NAME: image_id_spec[0],
                TASK_REF_POOL_NAMESPACE: image_id_spec[1],
                TASK_REF_IMAGE_ID: image_id_spec[2]}
        # 先查活动任务和成功缓存，允许条目删除后的重放。
        task = self.find_task(refs)
        # 命中时复用原任务应答。
        if task:
            return 0, task.to_json(), ''

        # verify that image exists in trash
        # 新请求才打开目标空间查验回收站条目。
        with self.open_ioctx(image_id_spec[:2]) as ioctx:
            # 查询失败即停止，避免为不存在的条目写任务。
            rbd.RBD().trash_get(ioctx, image_id_spec[2])

            # 验证通过后保存按标识执行的删除动作。
            return 0, self.add_task(ioctx,
                                    "Removing image {} from trash".format(
                                        self.format_image_spec(image_id_spec)),
                                    refs), ''

    # 读取迁移状态，并为已结束迁移的请求保留查重机会。
    def get_migration_status(self,
                             ioctx: rados.Ioctx,
                             image_spec: ImageSpecT) -> Optional[MigrationStatusT]:
        try:
            # 在传入的命名空间按镜像名称查找迁移。
            return rbd.RBD().migration_status(ioctx, image_spec[2])
        # 非迁移状态和镜像缺失都先返回空值。
        except (rbd.InvalidArgument, rbd.ImageNotFound):
            return None

    # 仅在查重未命中时要求当前迁移确实存在。
    def validate_image_migrating(self,
                                 image_spec: ImageSpecT,
                                 migration_status: Optional[MigrationStatusT]) -> None:
        # 缺少状态时统一以无效参数拒绝新动作。
        if not migration_status:
            raise rbd.InvalidArgument("Image {} is not migrating".format(
                self.format_image_spec(image_spec)), errno=errno.EINVAL)

    # 为迁移任务说明反查当前池名。
    def resolve_pool_name(self, pool_id: str) -> str:
        # 遍历 mgr 的池清单，按迁移状态中的池号匹配。
        for pool in self.module.get('osd_map_pools'):
            if pool['pool'] == pool_id:
                return pool['pool_name']
        # 反查失败时保留占位名，不阻断入队。
        return '<unknown>'

    # 登记首次或继续执行的数据迁移请求。
    def queue_migration_execute(self, image_spec: str) -> Tuple[int, str, str]:
        # 补全当前迁移镜像的路径范围。
        image_spec = self.extract_image_spec(image_spec)

        # 在读取状态之前检查命令对该范围的权限。
        authorize_request(self.module, image_spec[0], image_spec[1])
        self.log.info("queue_migration_execute: {}".format(image_spec))

        # 用执行动作区分同一迁移的提交或中止请求。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_MIGRATION_EXECUTE,
                TASK_REF_POOL_NAME: image_spec[0],
                TASK_REF_POOL_NAMESPACE: image_spec[1],
                TASK_REF_IMAGE_NAME: image_spec[2]}

        # 在目标上下文读取迁移状态并保存任务。
        with self.open_ioctx(image_spec[:2]) as ioctx:
            # 即使状态缺失也先让重放逻辑判断。
            status = self.get_migration_status(ioctx, image_spec)
            # 有状态时将目标镜像标识加入查重引用。
            if status:
                refs[TASK_REF_IMAGE_ID] = status['dest_image_id']

            # 查找同一路径和迁移目标的已有执行任务。
            task = self.find_task(refs)
            # 重放直接返回原任务，不再推进一次迁移。
            if task:
                return 0, task.to_json(), ''

            # 新任务必须仍有可用的迁移状态。
            self.validate_image_migrating(image_spec, status)
            assert status
            # 只接受已准备或执行中的迁移。
            if status['state'] not in [rbd.RBD_IMAGE_MIGRATION_STATE_PREPARED,
                                       rbd.RBD_IMAGE_MIGRATION_STATE_EXECUTING]:
                raise rbd.InvalidArgument("Image {} is not in ready state".format(
                    self.format_image_spec(image_spec)), errno=errno.EINVAL)

            # 源池和目标池名称用于构造可读的迁移说明。
            source_pool = self.resolve_pool_name(status['source_pool_id'])
            dest_pool = self.resolve_pool_name(status['dest_pool_id'])
            # 保存执行动作，源和目标路径分别来自迁移状态。
            return 0, self.add_task(ioctx,
                                    "Migrating image {} to {}".format(
                                        self.format_image_spec((source_pool,
                                                                status['source_pool_namespace'],
                                                                status['source_image_name'])),
                                        self.format_image_spec((dest_pool,
                                                                status['dest_pool_namespace'],
                                                                status['dest_image_name']))),
                                    refs), ''

    # 为已经执行完毕的迁移登记确认任务。
    def queue_migration_commit(self, image_spec: str) -> Tuple[int, str, str]:
        # 将提交目标解析为完整路径。
        image_spec = self.extract_image_spec(image_spec)

        # 校验提交命令所指池和空间的权限。
        authorize_request(self.module, image_spec[0], image_spec[1])
        self.log.info("queue_migration_commit: {}".format(image_spec))

        # 提交动作与数据执行动作有独立的查重键。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_MIGRATION_COMMIT,
                TASK_REF_POOL_NAME: image_spec[0],
                TASK_REF_POOL_NAMESPACE: image_spec[1],
                TASK_REF_IMAGE_NAME: image_spec[2]}

        # 在指定空间内检查提交前提并登记任务。
        with self.open_ioctx(image_spec[:2]) as ioctx:
            # 查询当前阶段，供查重和后续状态判断共用。
            status = self.get_migration_status(ioctx, image_spec)
            # 可取得状态时沿用迁移目标标识区分不同迁移。
            if status:
                refs[TASK_REF_IMAGE_ID] = status['dest_image_id']

            # 先判断是否为已有提交的重放。
            task = self.find_task(refs)
            # 原任务存在时允许迁移状态已经改变。
            if task:
                return 0, task.to_json(), ''

            # 仅新的提交请求要求迁移仍存在。
            self.validate_image_migrating(image_spec, status)
            assert status
            # 只有执行阶段完成后才能新建提交任务。
            if status['state'] != rbd.RBD_IMAGE_MIGRATION_STATE_EXECUTED:
                raise rbd.InvalidArgument("Image {} has not completed migration".format(
                    self.format_image_spec(image_spec)), errno=errno.EINVAL)

            # 将提交动作写入持久队列，由工作线程执行。
            return 0, self.add_task(ioctx,
                                    "Committing image migration for {}".format(
                                        self.format_image_spec(image_spec)),
                                    refs), ''

    # 登记中止迁移的请求，和取消后台任务分开处理。
    def queue_migration_abort(self, image_spec: str) -> Tuple[int, str, str]:
        # 解析需要中止迁移的镜像范围。
        image_spec = self.extract_image_spec(image_spec)

        # 校验中止动作的目标权限。
        authorize_request(self.module, image_spec[0], image_spec[1])
        self.log.info("queue_migration_abort: {}".format(image_spec))

        # 用独立的中止动作查重，避免误用执行任务。
        refs = {TASK_REF_ACTION: TASK_REF_ACTION_MIGRATION_ABORT,
                TASK_REF_POOL_NAME: image_spec[0],
                TASK_REF_POOL_NAMESPACE: image_spec[1],
                TASK_REF_IMAGE_NAME: image_spec[2]}

        # 在该镜像所属范围查询并保存中止任务。
        with self.open_ioctx(image_spec[:2]) as ioctx:
            # 读取状态以便在可用时补入目标标识。
            status = self.get_migration_status(ioctx, image_spec)
            # 状态缺失时仍允许按基础引用匹配重放。
            if status:
                refs[TASK_REF_IMAGE_ID] = status['dest_image_id']

            # 先搜索已有的中止请求。
            task = self.find_task(refs)
            # 已有任务则原样返回，无需再次中止。
            if task:
                return 0, task.to_json(), ''

            # 新请求只在这里检查迁移存在，未限定为已执行完成。
            self.validate_image_migrating(image_spec, status)
            # 写入中止动作，实际能否执行还要看 librbd 的返回。
            return 0, self.add_task(ioctx,
                                    "Aborting image migration for {}".format(
                                        self.format_image_spec(image_spec)),
                                    refs), ''

    # 在命令持锁期间标记取消，并区分运行中和待执行任务的清理责任。
    def task_cancel(self, task_id: str) -> Tuple[int, str, str]:
        self.log.info("task_cancel: {}".format(task_id))

        # 按 UUID 查找仍在活动索引中的任务。
        task = self.tasks_by_id.get(task_id)
        # 对无权限和不存在的目标统一返回找不到任务。
        if not task or not is_authorized(self.module,
                                         task.refs[TASK_REF_POOL_NAME],
                                         task.refs[TASK_REF_POOL_NAMESPACE]):
            return -errno.ENOENT, '', "No such task {}".format(task_id)

        # 先设置取消和失败标记，后续回调才能看到取消意图。
        task.cancel()

        # 默认同时撤销内存和持久化记录。
        remove_in_memory = True
        # 当前执行中的任务仍由工作线程持有。
        if self.in_progress_task and self.in_progress_task.task_id == task_id:
            self.log.info("Attempting to cancel in-progress task: {}".format(str(self.in_progress_task)))
            # 运行任务留给执行路径移除内存索引。
            remove_in_memory = False

        # complete any associated event in the progress module
        # 先向进度模块报告取消，底层操作此时可能尚未退出。
        self.complete_progress(task)

        # remove from rbd_task omap
        # 在任务所属命名空间删除持久化记录。
        with self.open_ioctx((task.refs[TASK_REF_POOL_NAME],
                              task.refs[TASK_REF_POOL_NAMESPACE])) as ioctx:
            # 即使延迟内存删除也会尝试清除 OMAP 键。
            self.remove_task(ioctx, task, remove_in_memory)

        # 应答成功不保证执行中的操作已经响应取消。
        return 0, "", ""

    # 查询单项或按序列出当前会话获准查看的活动任务。
    def task_list(self, task_id: Optional[str]) -> Tuple[int, str, str]:
        self.log.info("task_list: {}".format(task_id))

        # 指定 UUID 时只查活动索引。
        if task_id:
            task = self.tasks_by_id.get(task_id)
            # 权限不足与任务不存在向调用者返回相同错误。
            if not task or not is_authorized(self.module,
                                             task.refs[TASK_REF_POOL_NAME],
                                             task.refs[TASK_REF_POOL_NAMESPACE]):
                return -errno.ENOENT, '', "No such task {}".format(task_id)

            # 单项结果包括当前可用的进度或重试信息。
            return 0, json.dumps(task.to_dict(), indent=4, sort_keys=True), ""
        else:
            tasks = []
            # 全量查询按任务序号排列，跳过已完成缓存。
            for sequence in sorted(self.tasks_by_sequence.keys()):
                task = self.tasks_by_sequence[sequence]
                # 逐项检查池和命名空间权限，只加入可见任务。
                if is_authorized(self.module,
                                 task.refs[TASK_REF_POOL_NAME],
                                 task.refs[TASK_REF_POOL_NAMESPACE]):
                    tasks.append(task.to_dict())

            return 0, json.dumps(tasks, indent=4, sort_keys=True), ""
