import errno
import json
import rados
import random
import rbd
import traceback

from datetime import datetime, timezone
from threading import Condition, Lock, Thread
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple, Union

from .common import get_rbd_pools
from .schedule import LevelSpec, Schedules


# 校验具名命名空间是否允许逐镜像配置镜像复制。
def namespace_validator(ioctx: rados.Ioctx) -> None:
    # 从已切换命名空间的池上下文读取复制模式。
    mode = rbd.RBD().mirror_mode_get(ioctx)
    # 非逐镜像模式在解析命令范围时即被拒绝。
    if mode != rbd.RBD_MIRROR_MODE_IMAGE:
        raise ValueError("namespace {} is not in mirror image mode".format(
            ioctx.get_namespace()))


# 限制单镜像计划只作用于快照复制模式。
def image_validator(image: rbd.Image) -> None:
    # 在只读打开的目标上查询实际复制方式。
    mode = image.mirror_image_get_mode()
    # 模式不符交给层级解析器转换为带目标信息的错误。
    if mode != rbd.RBD_MIRROR_IMAGE_MODE_SNAPSHOT:
        raise rbd.InvalidArgument("Invalid mirror image mode")


# 用不可变三元组贯穿计划队列、请求去重和异步回调。
class ImageSpec(NamedTuple):
    # 池号按计划键的字符串形式保存，打开上下文时转为整数。
    pool_id: str
    # 空串代表该池的默认命名空间。
    namespace: str
    # 按镜像标识打开，名称变化不改变请求身份。
    image_id: str


# 管理从到期提交到关闭镜像的请求，排队期间也占用去重记录。
class CreateSnapshotRequests:

    # 为当前处理器绑定客户端并初始化请求跟踪表。
    def __init__(self, handler: Any) -> None:
        # 回调和调度线程用这把锁串行更新待完成集合、候补队列和上下文引用。
        self.lock = Lock()
        # 停机线程用同一把锁检查剩余请求并等待完成通知。
        self.condition = Condition(self.lock)
        # 每次接收请求都通过所属处理器读取并发配置。
        self.handler = handler
        # 保存本轮客户端，恢复时随处理器一同替换。
        self.rados = handler.module.rados
        # 异步回调沿用调度器的日志通道。
        self.log = handler.log
        # 集合同时包含正在执行和等待名额的镜像。
        self.pending: Set[ImageSpec] = set()
        # 超限请求按加入顺序等待先前请求释放名额。
        self.queue: List[ImageSpec] = []
        # 每个池和命名空间共用一个上下文，集合记录仍在使用它的镜像。
        self.ioctxs: Dict[Tuple[str, str], Tuple[rados.Ioctx, Set[ImageSpec]]] = {}

    # 分派线程退出后等待包括候补项在内的请求全部收尾。
    def wait_for_pending(self) -> None:
        # 在请求锁内检查集合，避免检查与睡眠之间错过通知。
        with self.lock:
            # 单次完成只移除一个镜像，醒来后仍需复查。
            while self.pending:
                self.log.debug(
                    "CreateSnapshotRequests.wait_for_pending: "
                    "{} images".format(len(self.pending)))
                # 等待期间释放锁，让关闭回调可以注销请求。
                self.condition.wait()
        self.log.debug("CreateSnapshotRequests.wait_for_pending: done")

    # 接收到期镜像，按当前并发上限决定立即打开还是排队。
    def add(self, pool_id: str, namespace: str, image_id: str) -> None:
        # 组合完整作用域，避免不同池或命名空间的镜像相互去重。
        image_spec = ImageSpec(pool_id, namespace, image_id)

        self.log.info("CreateSnapshotRequests.add: {}/{}/{}".format(
            pool_id, namespace, image_id))

        # 按请求读取本实例的上限，已在执行的请求不会因此被撤销。
        max_concurrent = self.handler.module.get_localized_module_option(
            self.handler.MODULE_OPTION_NAME_MAX_CONCURRENT_SNAP_CREATE)

        # 将查重、登记和候补判断放在同一临界区。
        with self.lock:
            # 上一轮仍在执行或排队时跳过本次触发。
            if image_spec in self.pending:
                self.log.info(
                    "CreateSnapshotRequests.add: {}/{}/{}: {}".format(
                        pool_id, namespace, image_id,
                        "previous request is still in progress"))
                return
            # 先登记再比较上限，使本次请求也计入总数。
            self.pending.add(image_spec)

            # 刚好达到上限仍可打开，超出的请求由完成路径接力。
            if len(self.pending) > max_concurrent:
                # 保留待完成标记，防止下个周期重复排队。
                self.queue.append(image_spec)
                return

        # 离开请求锁再打开镜像，获取上下文时还要取同一把锁。
        self.open_image(image_spec)

    # 按标识异步打开目标，将后续校验交给完成回调。
    def open_image(self, image_spec: ImageSpec) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug("CreateSnapshotRequests.open_image: {}/{}/{}".format(
            pool_id, namespace, image_id))

        try:
            # 取得所属命名空间的上下文并登记本镜像的使用权。
            ioctx = self.get_ioctx(image_spec)

            # 闭包保留原请求键，将打开结果和句柄一起交给下一步。
            def cb(comp: rados.Completion, image: rbd.Image) -> None:
                self.handle_open_image(image_spec, comp, image)

            # 提交只启动打开操作，结果由回调中的返回值判定。
            rbd.RBD().aio_open_image(cb, ioctx, image_id=image_id)
        # 同步异常没有正常的打开回调可负责清理。
        except Exception as e:
            self.log.error(
                "exception when opening {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, e))
            # 此收尾依赖上下文已登记，获取上下文本身失败时该前提可能不成立。
            self.finish(image_spec)

    # 打开完成后区分无句柄的失败和需要最终关闭的成功路径。
    def handle_open_image(self,
                          image_spec: ImageSpec,
                          comp: rados.Completion,
                          image: rbd.Image) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.handle_open_image {}/{}/{}: r={}".format(
                pool_id, namespace, image_id, comp.get_return_value()))

        # 负返回值表示无法继续使用镜像句柄。
        if comp.get_return_value() < 0:
            # 扫描后目标可能消失，仅对其他错误记录异常。
            if comp.get_return_value() != -errno.ENOENT:
                self.log.error(
                    "error when opening {}/{}/{}: {}".format(
                        pool_id, namespace, image_id, comp.get_return_value()))
            # 未成功打开时直接归还请求名额。
            self.finish(image_spec)
            return

        # 打开成功后重新读取复制状态，避免仅凭上次扫描结果创建快照。
        self.get_mirror_info(image_spec, image)

    # 在已打开的镜像上异步确认复制状态和主从角色。
    def get_mirror_info(self, image_spec: ImageSpec, image: rbd.Image) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug("CreateSnapshotRequests.get_mirror_info: {}/{}/{}".format(
            pool_id, namespace, image_id))

        # 保留镜像句柄，供信息回调继续查询或关闭。
        def cb(comp: rados.Completion, info: Optional[Dict[str, Union[str, int]]]) -> None:
            self.handle_get_mirror_info(image_spec, image, comp, info)

        try:
            # 查询结果通过回调传回，提交后仍持有该镜像。
            image.aio_mirror_image_get_info(cb)
        # 查询提交失败也必须关闭先前打开的镜像。
        except Exception as e:
            self.log.error(
                "exception when getting mirror info for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, e))
            self.close_image(image_spec, image)

    # 只有已启用复制的主镜像才继续校验复制方式。
    def handle_get_mirror_info(self,
                               image_spec: ImageSpec,
                               image: rbd.Image,
                               comp: rados.Completion,
                               info: Optional[Dict[str, Union[str, int]]]) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.handle_get_mirror_info {}/{}/{}: r={} info={}".format(
                pool_id, namespace, image_id, comp.get_return_value(), info))

        # 缺少结果时无法确认角色，记录错误并走关闭路径。
        if info is None:
            self.log.error(
                "error when getting mirror info for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, comp.get_return_value()))
            self.close_image(image_spec, image)
            return

        # 扫描后复制可能已被禁用，跳过本轮创建。
        if info['state'] != rbd.RBD_MIRROR_IMAGE_ENABLED:
            self.log.debug(
                "CreateSnapshotRequests.handle_get_mirror_info: {}/{}/{}: {}".format(
                    pool_id, namespace, image_id,
                    "mirroring is not enabled"))
            self.close_image(image_spec, image)
            return

        # 角色已切换为非主时关闭镜像，不在此处请求提升。
        if not info['primary']:
            self.log.debug(
                "CreateSnapshotRequests.handle_get_mirror_info: {}/{}/{}: {}".format(
                    pool_id, namespace, image_id,
                    "is not primary"))
            self.close_image(image_spec, image)
            return

        # 状态和角色通过后还要排除日志复制模式。
        self.get_mirror_mode(image_spec, image)

    # 以当前句柄再次异步读取镜像复制模式。
    def get_mirror_mode(self, image_spec: ImageSpec, image: rbd.Image) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug("CreateSnapshotRequests.get_mirror_mode: {}/{}/{}".format(
            pool_id, namespace, image_id))

        # 将模式结果与原目标和打开的句柄配对。
        def cb(comp: rados.Completion, mode: Optional[int]) -> None:
            self.handle_get_mirror_mode(image_spec, image, comp, mode)

        try:
            # 模式查询提交后由完成回调决定能否创建。
            image.aio_mirror_image_get_mode(cb)
        # 提交抛错时转入关闭流程，避免占住请求名额。
        except Exception as e:
            self.log.error(
                "exception when getting mirror mode for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, e))
            self.close_image(image_spec, image)

    # 按查询结果决定关闭镜像还是提交快照创建。
    def handle_get_mirror_mode(self,
                               image_spec: ImageSpec,
                               image: rbd.Image,
                               comp: rados.Completion,
                               mode: Optional[int]) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.handle_get_mirror_mode {}/{}/{}: r={} mode={}".format(
                pool_id, namespace, image_id, comp.get_return_value(), mode))

        # 无模式结果时按查询失败收尾。
        if mode is None:
            self.log.error(
                "error when getting mirror mode for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, comp.get_return_value()))
            self.close_image(image_spec, image)
            return

        # 即使仍是主镜像，已切换复制方式也要跳过。
        if mode != rbd.RBD_MIRROR_IMAGE_MODE_SNAPSHOT:
            self.log.debug(
                "CreateSnapshotRequests.handle_get_mirror_mode: {}/{}/{}: {}".format(
                    pool_id, namespace, image_id,
                    "not enabled for snapshot mirroring"))
            self.close_image(image_spec, image)
            return

        # 通过最后一次模式检查后才发出创建请求。
        self.create_snapshot(image_spec, image)

    # 发起镜像复制快照创建并保留句柄直到回调。
    def create_snapshot(self, image_spec: ImageSpec, image: rbd.Image) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.create_snapshot for {}/{}/{}".format(
                pool_id, namespace, image_id))

        # 把可空的快照编号传给完成处理函数。
        def cb(comp: rados.Completion, snap_id: Optional[int]) -> None:
            self.handle_create_snapshot(image_spec, image, comp, snap_id)

        try:
            # 标志位为零，创建结果由异步完成回调报告。
            image.aio_mirror_image_create_snapshot(0, cb)
        # 同步提交失败时无需等待创建回调，直接请求关闭。
        except Exception as e:
            self.log.error(
                "exception when creating snapshot for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, e))
            self.close_image(image_spec, image)

    # 检查创建结果并汇入统一的镜像关闭路径。
    def handle_create_snapshot(self,
                               image_spec: ImageSpec,
                               image: rbd.Image,
                               comp: rados.Completion,
                               snap_id: Optional[int]) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.handle_create_snapshot for {}/{}/{}: r={}, snap_id={}".format(
                pool_id, namespace, image_id, comp.get_return_value(), snap_id))

        # 未返回快照编号且目标并非已消失时记录错误。
        if snap_id is None and comp.get_return_value() != -errno.ENOENT:
            self.log.error(
                "error when creating snapshot for {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, comp.get_return_value()))

        # 无论创建结果如何，名额都要留到关闭阶段收尾。
        self.close_image(image_spec, image)

    # 异步关闭句柄，将请求注销延后到关闭回调。
    def close_image(self, image_spec: ImageSpec, image: rbd.Image) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.close_image {}/{}/{}".format(
                pool_id, namespace, image_id))

        # 关闭阶段只需请求键和完成状态。
        def cb(comp: rados.Completion) -> None:
            self.handle_close_image(image_spec, comp)

        try:
            # 关闭提交成功后由回调调用 finish。
            image.aio_close(cb)
        # 若提交即抛错，本路径直接执行请求收尾。
        except Exception as e:
            self.log.error(
                "exception when closing {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, e))
            self.finish(image_spec)

    # 即使异步关闭报错也让排队请求继续推进。
    def handle_close_image(self,
                           image_spec: ImageSpec,
                           comp: rados.Completion) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.debug(
            "CreateSnapshotRequests.handle_close_image {}/{}/{}: r={}".format(
                pool_id, namespace, image_id, comp.get_return_value()))

        # 关闭失败仅记错，本轮不重试关闭。
        if comp.get_return_value() < 0:
            self.log.error(
                "error when closing {}/{}/{}: {}".format(
                    pool_id, namespace, image_id, comp.get_return_value()))

        # 从关闭回调归还上下文使用权和请求名额。
        self.finish(image_spec)

    # 注销本次请求，并从候补队列接续一个已登记的镜像。
    def finish(self, image_spec: ImageSpec) -> None:
        pool_id, namespace, image_id = image_spec

        self.log.info("CreateSnapshotRequests.finish: {}/{}/{}".format(
            pool_id, namespace, image_id))

        # 先释放上下文引用再允许同一镜像重新登记。
        self.put_ioctx(image_spec)

        # 请求注销和领取候补项串行进行，避免并发回调领取同一项。
        with self.lock:
            # 解除去重占用，下一轮到期可重新提交。
            self.pending.remove(image_spec)
            # 通知停机等待者复查集合，候补项仍在集合内。
            self.condition.notify()
            # 没有候补项时本条回调链到此结束。
            if not self.queue:
                return
            # 取最早排队的请求，不再经过 add 的查重和限额判断。
            image_spec = self.queue.pop(0)

        # 锁外接续打开，避免递归获取非重入请求锁。
        self.open_image(image_spec)

    # 在同一池和命名空间内复用上下文并记录使用者。
    def get_ioctx(self, image_spec: ImageSpec) -> rados.Ioctx:
        pool_id, namespace, image_id = image_spec
        # 命名空间属于上下文状态，不能只按池号共享。
        nspec = (pool_id, namespace)

        # 在同一把锁下完成查找、首次创建和引用登记。
        with self.lock:
            ioctx, images = self.ioctxs.get(nspec, (None, None))
            # 首次使用该范围时才打开池并设置命名空间。
            if not ioctx:
                ioctx = self.rados.open_ioctx2(int(pool_id))
                ioctx.set_namespace(namespace)
                images = set()
                # 将上下文和使用者集合一起发布给后续请求。
                self.ioctxs[nspec] = (ioctx, images)
            assert images is not None
            # 使用者按镜像去重，依赖 add 排除同镜像并发请求。
            images.add(image_spec)

        return ioctx

    # 在请求结束时撤销对共享上下文的占用。
    def put_ioctx(self, image_spec: ImageSpec) -> None:
        pool_id, namespace, image_id = image_spec
        nspec = (pool_id, namespace)

        # 与获取路径互斥，避免删除刚被新请求复用的条目。
        with self.lock:
            # 直接索引要求 get_ioctx 已完成登记。
            ioctx, images = self.ioctxs[nspec]
            # 仅移除当前镜像，保留同作用域内的其他使用者。
            images.remove(image_spec)
            # 最后一个使用者退出后移除缓存引用。
            if not images:
                del self.ioctxs[nspec]


# 定期发现可复制的主镜像，并将到期条目移交异步请求管理器。
class MirrorSnapshotScheduleHandler:
    # 模块选项保存跨池生效的全局规则。
    MODULE_OPTION_NAME = "mirror_snapshot_schedule"
    # 每次提交按此键查询快照并发上限。
    MODULE_OPTION_NAME_MAX_CONCURRENT_SNAP_CREATE = "max_concurrent_snap_create"
    # 各池在此对象的 OMAP 中保存非全局规则。
    SCHEDULE_OID = "rbd_mirror_snapshot_schedule"
    # 两次镜像清单刷新至少相隔六十秒。
    REFRESH_DELAY_SECONDS = 60.0

    # 准备调度线程及独立的异步请求管理器。
    def __init__(self, module: Any) -> None:
        # 计划变更、队列出入和镜像清单发布共用调度锁。
        self.lock = Lock()
        # 规则重排可提前唤醒正在等待下一到期时间的线程。
        self.condition = Condition(self.lock)
        # 通过模块访问池映射、客户端和恢复事件。
        self.module = module
        # 扫描和请求处理沿用模块日志。
        self.log = module.log
        # 初值远早于当前时间，使首次调用立即扫描。
        self.last_refresh_images = datetime(1970, 1, 1, tzinfo=timezone.utc)
        # 异步请求另有自己的锁，生命周期可能超过调度线程。
        self.create_snapshot_requests = CreateSnapshotRequests(self)

        # 退出标记在每轮调度开始前检查。
        self.stop_thread = False
        # 线程对象先创建，清单初始化后才启动。
        self.thread = Thread(target=self.run)

    # 同步建立首批计划，再允许线程取出到期项。
    def setup(self) -> None:
        self.init_schedule_queue()
        self.thread.start()

    # 先停止产生新请求，再等待已登记的请求全部结束。
    def shutdown(self) -> None:
        self.log.info("MirrorSnapshotScheduleHandler: shutting down")
        # 这里只设置标记，条件等待可能持续到超时或被唤醒。
        self.stop_thread = True
        # 初始化未启动线程时跳过等待线程退出的步骤。
        if self.thread.is_alive():
            self.log.debug("MirrorSnapshotScheduleHandler: joining thread")
            self.thread.join()
        # 等待候补和在途请求，之后模块才能关闭客户端。
        self.create_snapshot_requests.wait_for_pending()
        self.log.info("MirrorSnapshotScheduleHandler: shut down")

    # 在清单刷新和最近到期时间之间选择下一次唤醒点。
    def run(self) -> None:
        try:
            self.log.info("MirrorSnapshotScheduleHandler: starting")
            # 每轮最多移交一个到期镜像，随后再检查停止标记。
            while not self.stop_thread:
                # 刷新函数返回距下一次扫描的秒数。
                refresh_delay = self.refresh_images()
                # 在锁内选择并移除条目，防止命令同时重建队列。
                with self.lock:
                    (image_spec, wait_time) = self.dequeue()
                    # 暂无到期项时同时考虑刷新期限和队首期限。
                    if not image_spec:
                        # 等待会释放调度锁，醒来后重新检查清单和队列。
                        self.condition.wait(min(wait_time, refresh_delay))
                        continue
                pool_id, namespace, image_id = image_spec
                # 锁外提交，可能立即打开、排队或因已有请求而跳过。
                self.create_snapshot_requests.add(pool_id, namespace, image_id)
                # 重新取锁后按此时生效的规则安排下一次，不等待创建回调。
                with self.lock:
                    self.enqueue(datetime.now(timezone.utc), pool_id, namespace, image_id)

        # 调度循环捕获连接关闭异常后通知模块恢复线程。
        except (rados.ConnectionShutdown, rbd.ConnectionShutdown):
            self.log.exception("MirrorSnapshotScheduleHandler: client blocklisted")
            self.module.client_blocklisted.set()
        # 普通未捕获异常结束本线程，不设置连接失效事件。
        except Exception as ex:
            self.log.fatal("Fatal runtime error: {}\n{}".format(
                ex, traceback.format_exc()))

    # 在工作线程启动前建立时间索引和镜像名称索引。
    def init_schedule_queue(self) -> None:
        # schedule_time => image_spec
        # 每个 UTC 时间点可同时包含多个镜像。
        self.queue: Dict[datetime, List[ImageSpec]] = {}
        # pool_id => {namespace => image_id}
        # 以池号、命名空间、镜像标识三级索引完整名称。
        self.images: Dict[str, Dict[str, Dict[str, str]]] = {}
        # 传入当前处理器以选择镜像计划对应的配置键和对象。
        self.schedules = Schedules(self)
        # 首轮刷新从空清单计算全部新增项。
        self.refresh_images()
        self.log.debug("MirrorSnapshotScheduleHandler: queue is initialized")

    # 重载持久化规则时传入镜像复制专用的校验参数。
    def load_schedules(self) -> None:
        self.log.debug("MirrorSnapshotScheduleHandler: load_schedules")
        self.schedules.load(namespace_validator, image_validator)

    # 按刷新间隔发现目标，并用新旧清单差异修正队列。
    def refresh_images(self) -> float:
        # 用 UTC 墙钟计算距上次完成刷新的秒数。
        elapsed = (datetime.now(timezone.utc) - self.last_refresh_images).total_seconds()
        # 未到刷新期限时仅返回剩余等待秒数。
        if elapsed < self.REFRESH_DELAY_SECONDS:
            return self.REFRESH_DELAY_SECONDS - elapsed

        self.log.debug("MirrorSnapshotScheduleHandler: refresh_images")

        # 重载规则时排除并发的命令修改。
        with self.lock:
            self.load_schedules()
            # 没有规则时清空调度状态，已经移交的异步请求仍独立运行。
            if not self.schedules:
                self.log.debug("MirrorSnapshotScheduleHandler: no schedules")
                self.images = {}
                self.queue = {}
                # 空配置也记下刷新时间，避免循环反复读池。
                self.last_refresh_images = datetime.now(timezone.utc)
                return self.REFRESH_DELAY_SECONDS

        # 锁外构造下一份清单，扫描期间允许命令修改计划。
        images: Dict[str, Dict[str, Dict[str, str]]] = {}

        # 逐池检查是否可能命中任一层级的规则。
        for pool_id, pool_name in get_rbd_pools(self.module).items():
            # 与规则没有交集的池无需打开扫描。
            if not self.schedules.intersects(
                    LevelSpec.from_pool_spec(pool_id, pool_name)):
                continue
            # 按池号临时打开上下文，扫描结束后自动关闭。
            with self.module.rados.open_ioctx2(int(pool_id)) as ioctx:
                self.load_pool_images(ioctx, images)

        # 在锁内先用旧清单计算差异，再发布新清单。
        with self.lock:
            self.refresh_queue(images)
            self.images = images

        # 以扫描结束时间为下次刷新计时起点。
        self.last_refresh_images = datetime.now(timezone.utc)
        return self.REFRESH_DELAY_SECONDS

    # 收集指定池内有名称且处于主角色的快照复制镜像。
    def load_pool_images(self,
                         ioctx: rados.Ioctx,
                         images: Dict[str, Dict[str, Dict[str, str]]]) -> None:
        # 将池号转成与规则键一致的字符串。
        pool_id = str(ioctx.get_pool_id())
        pool_name = ioctx.get_pool_name()
        # 每轮从空的命名空间映射开始填充该池。
        images[pool_id] = {}

        self.log.debug("load_pool_images: pool={}".format(pool_name))

        try:
            # 显式补上默认命名空间，再遍历具名空间。
            namespaces = [''] + rbd.RBD().namespace_list(ioctx)
            for namespace in namespaces:
                # 无相交计划时跳过该命名空间内的镜像查询。
                if not self.schedules.intersects(
                        LevelSpec.from_pool_spec(int(pool_id), pool_name, namespace)):
                    continue
                self.log.debug("load_pool_images: pool={}, namespace={}".format(
                    pool_name, namespace))
                # 先建立空索引，即使没有候选镜像也保留该空间。
                images[pool_id][namespace] = {}
                # 同一上下文逐次切换到当前扫描范围。
                ioctx.set_namespace(namespace)
                # 只列出采用快照复制方式的镜像及其状态。
                mirror_images = dict(rbd.RBD().mirror_image_info_list(
                    ioctx, rbd.RBD_MIRROR_IMAGE_MODE_SNAPSHOT))
                # 没有候选项时省去镜像名称枚举。
                if not mirror_images:
                    continue
                # 将目录中的名称按标识与复制清单关联。
                image_names = dict(
                    [(x['id'], x['name']) for x in filter(
                        lambda x: x['id'] in mirror_images,
                        rbd.RBD().list2(ioctx))])
                # 逐个检查角色以及目录中是否仍有该镜像。
                for image_id, info in mirror_images.items():
                    # 非主镜像不进入本地创建队列。
                    if not info['primary']:
                        continue
                    image_name = image_names.get(image_id)
                    # 两次枚举之间已失去名称的镜像暂时跳过。
                    if not image_name:
                        continue
                    # 具名空间写入完整路径，默认空间省略中间段。
                    if namespace:
                        name = "{}/{}/{}".format(pool_name, namespace,
                                                 image_name)
                    else:
                        name = "{}/{}".format(pool_name, image_name)
                    self.log.debug(
                        "load_pool_images: adding image {}".format(name))
                    # 队列使用标识，状态查询从此处取得当前路径。
                    images[pool_id][namespace][image_id] = name
        # 复制查询遇到连接关闭时让外层发起恢复。
        except rbd.ConnectionShutdown:
            raise
        # 其他错误结束本池扫描，已收集的部分仍留在新清单。
        except Exception as e:
            self.log.error(
                "load_pool_images: exception when scanning pool {}: {}".format(
                    pool_name, e))

    # 规则变更时保留已到期项，仅重算尚未到期的时间。
    def rebuild_queue(self) -> None:
        # don't remove from queue "due" images
        now = datetime.now(timezone.utc)
        # 遍历时间键的副本，允许原地删除未来条目。
        for schedule_time in list(self.queue):
            if schedule_time > now:
                del self.queue[schedule_time]

        # 已无规则时不再补排，先前保留的到期项仍可能存在。
        if not self.schedules:
            return

        # 对已发现的每个镜像重新选择最具体的计划。
        for pool_id in self.images:
            for namespace in self.images[pool_id]:
                for image_id in self.images[pool_id][namespace]:
                    self.enqueue(now, pool_id, namespace, image_id)

        # 通知调度线程按重建后的最早时间重新等待。
        self.condition.notify()

    # 周期扫描只增删发生变化的镜像，不重排清单中持续存在的镜像。
    def refresh_queue(self,
                      current_images: Dict[str, Dict[str, Dict[str, str]]]) -> None:
        now = datetime.now(timezone.utc)

        # 从旧清单逐层查找已消失的池、命名空间或镜像。
        for pool_id in self.images:
            for namespace in self.images[pool_id]:
                for image_id in self.images[pool_id][namespace]:
                    if pool_id not in current_images or \
                       namespace not in current_images[pool_id] or \
                       image_id not in current_images[pool_id][namespace]:
                        # 删除该目标所有时间点的条目，不取消已提交请求。
                        self.remove_from_queue(pool_id, namespace, image_id)

        # 反向遍历新清单，为首次出现的目标安排执行时间。
        for pool_id in current_images:
            for namespace in current_images[pool_id]:
                for image_id in current_images[pool_id][namespace]:
                    if pool_id not in self.images or \
                       namespace not in self.images[pool_id] or \
                       image_id not in self.images[pool_id][namespace]:
                        # 本轮新增镜像共用同一个计算基准时间。
                        self.enqueue(now, pool_id, namespace, image_id)

        # 清单增删可能改变队首，通知等待方重查。
        self.condition.notify()

    # 按镜像、命名空间、池和全局的优先级选择规则。
    def enqueue(self, now: datetime, pool_id: str, namespace: str, image_id: str) -> None:
        # 查找首个匹配层级，不合并多个层级的周期。
        schedule = self.schedules.find(pool_id, namespace, image_id)
        # 目标不再受规则覆盖时停止续排。
        if not schedule:
            self.log.debug(
                "MirrorSnapshotScheduleHandler: no schedule for {}/{}/{}".format(
                    pool_id, namespace, image_id))
            return

        # 用完整镜像键计算未指定起点时的固定分钟偏移。
        schedule_time = schedule.next_run(
            now, "{}/{}/{}".format(pool_id, namespace, image_id))
        # 相同触发时刻的镜像共享列表。
        if schedule_time not in self.queue:
            self.queue[schedule_time] = []
        self.log.debug(
            "MirrorSnapshotScheduleHandler: scheduling {}/{}/{} at {}".format(
                pool_id, namespace, image_id, schedule_time))
        image_spec = ImageSpec(pool_id, namespace, image_id)
        # 只在同一时间点去重，异步跨周期去重由请求管理器负责。
        if image_spec not in self.queue[schedule_time]:
            self.queue[schedule_time].append(image_spec)

    # 返回一个已到期的镜像，或距下次尝试的等待秒数。
    def dequeue(self) -> Tuple[Optional[ImageSpec], float]:
        # 空队列给出较长等待值，调用方仍会按刷新期限醒来。
        if not self.queue:
            return None, 1000.0

        now = datetime.now(timezone.utc)
        # 以最早的 UTC 时间判断是否已经到期。
        schedule_time = min(self.queue)

        # 尚未到期时保留整组镜像。
        if now < schedule_time:
            return None, (schedule_time - now).total_seconds()

        images = self.queue[schedule_time]
        # 用触发时间戳初始化随机数生成器，从同批镜像中取一个。
        rng = random.Random(schedule_time.timestamp())
        image = images.pop(rng.randrange(len(images)))
        # 取走最后一个镜像时一并删除时间键。
        if not images:
            del self.queue[schedule_time]
        return image, 0.0

    # 移除已不在扫描清单中的镜像在各时间点的排程。
    def remove_from_queue(self, pool_id: str, namespace: str, image_id: str) -> None:
        self.log.debug(
            "MirrorSnapshotScheduleHandler: descheduling {}/{}/{}".format(
                pool_id, namespace, image_id))

        empty_slots = []
        image_spec = ImageSpec(pool_id, namespace, image_id)
        # 检查全部时间点，以覆盖保留的到期项和未来项。
        for schedule_time, images in self.queue.items():
            if image_spec in images:
                images.remove(image_spec)
                # 暂存清空的时间键，避免遍历字典时改变其大小。
                if not images:
                    empty_slots.append(schedule_time)
        # 遍历完成后再清除空时间组。
        for schedule_time in empty_slots:
            del self.queue[schedule_time]

    # 保存新增镜像规则并同步重排已发现的目标。
    def add_schedule(self,
                     level_spec: LevelSpec,
                     interval: str,
                     start_time: Optional[str]) -> Tuple[int, str, str]:
        self.log.debug(
            "MirrorSnapshotScheduleHandler: add_schedule: level_spec={}, interval={}, start_time={}".format(
                level_spec.name, interval, start_time))

        # TODO: optimize to rebuild only affected part of the queue
        # 调度锁覆盖规则写入和队列更新，取队线程看不到中间状态。
        with self.lock:
            # 保存失败会跳过重排并把异常传回命令层。
            self.schedules.add(level_spec, interval, start_time)
            # 重排使用现有清单，新范围的发现仍依赖刷新。
            self.rebuild_queue()
        return 0, "", ""

    # 删除镜像规则后按其余规则重算未来时间。
    def remove_schedule(self,
                        level_spec: LevelSpec,
                        interval: Optional[str],
                        start_time: Optional[str]) -> Tuple[int, str, str]:
        self.log.debug(
            "MirrorSnapshotScheduleHandler: remove_schedule: level_spec={}, interval={}, start_time={}".format(
                level_spec.name, interval, start_time))

        # TODO: optimize to rebuild only affected part of the queue
        # 与后台刷新串行修改层级索引及队列。
        with self.lock:
            # 按可选周期和起点删除规则或整个层级。
            self.schedules.remove(level_spec, interval, start_time)
            # 被删除的具体规则可能让上级计划重新生效。
            self.rebuild_queue()
        return 0, "", ""

    # 读取指定范围的规则内容及适用的父层级。
    def list(self, level_spec: LevelSpec) -> Tuple[int, str, str]:
        self.log.debug(
            "MirrorSnapshotScheduleHandler: list: level_spec={}".format(
                level_spec.name))

        # 锁内提取规则副本，释放后再编码。
        with self.lock:
            result = self.schedules.to_list(level_spec)

        return 0, json.dumps(result, indent=4, sort_keys=True), ""

    # 从调度队列读取排程，无法据此判定快照已经创建。
    def status(self, level_spec: LevelSpec) -> Tuple[int, str, str]:
        self.log.debug(
            "MirrorSnapshotScheduleHandler: status: level_spec={}".format(
                level_spec.name))

        scheduled_images = []
        # 同时保护时间队列和名称索引，避免查到不同轮次的清单。
        with self.lock:
            # 按时间从早到晚遍历排队镜像。
            for schedule_time in sorted(self.queue):
                for pool_id, namespace, image_id in self.queue[schedule_time]:
                    # 仅保留匹配请求范围的目标。
                    if not level_spec.matches(pool_id, namespace, image_id):
                        continue
                    # 以队列中的标识查回扫描时记录的完整名称。
                    image_name = self.images[pool_id][namespace][image_id]
                    scheduled_images.append({
                        'schedule_time': schedule_time.strftime("%Y-%m-%d %H:%M:00"),
                        'image': image_name
                    })
        return 0, json.dumps({'scheduled_images': scheduled_images},
                             indent=4, sort_keys=True), ""
