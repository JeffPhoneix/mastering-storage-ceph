import errno
import json
import rados
import rbd
import time
import traceback

from datetime import datetime, timedelta
from threading import Condition, Lock, Thread
from typing import cast, Any, Callable, Dict, List, Optional, Set, Tuple, Union

from .common import (GLOBAL_POOL_KEY, authorize_request, extract_pool_key,
                     get_rbd_pools, PoolKeyT)

# 查询记录保存解析出的池号，全局查询初始为空值。
QUERY_POOL_ID = "pool_id"
# 池号映射既用于筛选数据池，也用于解析元数据池名称。
QUERY_POOL_ID_MAP = "pool_id_map"
# 同一用户范围关联多种排序方式的底层查询标识。
QUERY_IDS = "query_ids"
# 保存该查询存续期间按镜像累加的各项计数。
QUERY_SUM_POOL_COUNTERS = "pool_counters"
# 保留各镜像最近两轮原始样本以计算速率。
QUERY_RAW_POOL_COUNTERS = "raw_pool_counters"
# 最近一次用户访问时间决定查询是否过期。
QUERY_LAST_REQUEST = "last_request"

# 捕获整个字段，使未限定范围的查询仍能取回实际键值。
OSD_PERF_QUERY_REGEX_MATCH_ALL = '^(.*)$'
# 计数器列表顺序决定 OSD 返回向量各列的含义。
OSD_PERF_QUERY_COUNTERS = ['write_ops',
                           'read_ops',
                           'write_bytes',
                           'read_bytes',
                           'write_latency',
                           'read_latency']
# 将字段名映射为向量下标，供延迟指标查找对应操作数。
OSD_PERF_QUERY_COUNTERS_INDICES = {
    OSD_PERF_QUERY_COUNTERS[i]: i for i in range(len(OSD_PERF_QUERY_COUNTERS))}

# 写延迟和读延迟在计数器向量中的下标分别为 4 和 5。
OSD_PERF_QUERY_LATENCY_COUNTER_INDICES = [4, 5]
# 每种排序的底层查询最多请求二百五十六项。
OSD_PERF_QUERY_MAX_RESULTS = 256

# 镜像名称缓存按五分钟间隔检查是否需要清空。
POOL_REFRESH_INTERVAL = timedelta(minutes=5)
# 超过一分钟未访问的范围可被注销。
QUERY_EXPIRE_INTERVAL = timedelta(minutes=1)
# 两次样本相隔超过一分钟时不计算速率。
STATS_RATE_INTERVAL = timedelta(minutes=1)

# 最终候选数另有限制，独立于单个底层查询的上限。
REPORT_MAX_RESULTS = 64


# {(pool_id, namespace)...}
# 按元数据池号和命名空间去重需要重新解析名称的范围。
ResolveImageNamesT = Set[Tuple[int, str]]

# (time, [value,...])
# 一个原始样本由秒级时间戳和按描述符排列的数值组成。
PerfCounterT = Tuple[int, List[int]]
# current, previous
# 新镜像尚无上轮样本，第二项允许为空。
RawImageCounterT = Tuple[PerfCounterT, Optional[PerfCounterT]]
# image_id => perf_counter
# 同一空间内按镜像标识查找样本对。
RawImagesCounterT = Dict[str, RawImageCounterT]
# namespace_counters => raw_images
# 每个命名空间分别维护镜像样本，避免混合不同作用域。
RawNamespacesCountersT = Dict[str, RawImagesCounterT]
# pool_id => namespaces_counters
# 最外层以元数据池号索引原始数据。
RawPoolCountersT = Dict[int, RawNamespacesCountersT]

# 每个镜像的累计向量与查询描述符逐列对应。
SumImageCounterT = List[int]
# image_id => sum_image
# 一个空间内各镜像单独累计。
SumImagesCounterT = Dict[str, SumImageCounterT]
# namespace => sum_images
# 按命名空间分组同一池中的累计向量。
SumNamespacesCountersT = Dict[str, SumImagesCounterT]
# pool_id, sum_namespaces
# 以数值池号连接累计数据和原始样本。
SumPoolCountersT = Dict[int, SumNamespacesCountersT]

# 取值函数接收列号、可选样本对和累计向量。
ExtractDataFuncT = Callable[[int, Optional[RawImageCounterT], SumImageCounterT], float]


# 在命令请求与后台采样之间共享按范围注册的 OSD 查询。
class PerfHandler:

    # 用首尾锚点和捕获组构造完整字段的匹配表达式。
    @classmethod
    def prepare_regex(cls, value: Any) -> str:
        # 输入直接嵌入正则表达式，未单独转义元字符。
        return '^({})$'.format(value)

    # 为一种排序指标构造 OSD 端的分组、筛选和数量限制。
    @classmethod
    def prepare_osd_perf_query(cls,
                               pool_id: Optional[int],
                               namespace: Optional[str],
                               counter_type: str) -> Dict[str, Any]:
        # 初始允许所有池和命名空间，随后按指定范围收窄。
        pool_id_regex = OSD_PERF_QUERY_REGEX_MATCH_ALL
        namespace_regex = OSD_PERF_QUERY_REGEX_MATCH_ALL
        # 只有给出非零池号时才构造池过滤条件。
        if pool_id:
            pool_id_regex = cls.prepare_regex(pool_id)
            # 空串暂不限制底层命名空间，合并时再精确筛选。
            if namespace:
                namespace_regex = cls.prepare_regex(namespace)

        return {
            # 三组捕获结果依次提供数据池号、命名空间和对象标识。
            'key_descriptor': [
                {'type': 'pool_id', 'regex': pool_id_regex},
                {'type': 'namespace', 'regex': namespace_regex},
                # 从数据或日志对象名提取可选元数据池号及镜像标识。
                {'type': 'object_name',
                 'regex': '^(?:rbd|journal)_data\\.(?:([0-9]+)\\.)?([^.]+)\\.'},
            ],
            # 每种排序都请求全部指标，同一镜像只需保留一份样本。
            'performance_counter_descriptors': OSD_PERF_QUERY_COUNTERS,
            # 按指定指标选出该子查询的有限候选集。
            'limit': {'order_by': counter_type,
                      'max_count': OSD_PERF_QUERY_MAX_RESULTS},
        }

    # 从完整键逐次截短到空前缀，返回所有候选前缀。
    @classmethod
    def pool_spec_search_keys(cls, pool_key: str) -> List[str]:
        return [pool_key[0:len(pool_key) - x]
                for x in range(0, len(pool_key) + 1)]

    # 判断搜索键指定的两个分量是否都能匹配池范围。
    @classmethod
    def submatch_pool_key(cls, pool_key: PoolKeyT, search_key: str) -> bool:
        # 搜索键中为空的分量不参与限制。
        return ((pool_key[1] == search_key[1] or not search_key[1])
                and (pool_key[0] == search_key[0] or not search_key[0]))

    # 初始化用户查询、名称缓存及采样线程的同步状态。
    def __init__(self, module: Any) -> None:
        # 相同池名和命名空间的请求共用查询标识和计数。
        self.user_queries: Dict[PoolKeyT, Dict[str, Any]] = {}
        # 此字符串映射与下方按池和空间分组的名称缓存分开。
        self.image_cache: Dict[str, str] = {}

        # 命令和采样线程在同一把锁下读写查询、样本与名称索引。
        self.lock = Lock()
        # 新查询通过此条件提前唤醒采样线程。
        self.query_condition = Condition(self.lock)
        # 采样结束后通过此条件通知等待首轮结果的命令。
        self.refresh_condition = Condition(self.lock)

        # 名称索引先按池号和空间定位，再按镜像标识查名。
        self.image_name_cache: Dict[Tuple[int, str], Dict[str, str]] = {}
        # 首次刷新前使用纪元时间作为缓存计时初值。
        self.image_name_refresh_time = datetime.fromtimestamp(0)

        # 由模块提供查询注册接口和池访问客户端。
        self.module = module
        # 采样异常通过模块日志记录。
        self.log = module.log

        # 工作循环在每轮开始前检查退出请求。
        self.stop_thread = False
        # 采样线程等处理器进入启动阶段才运行。
        self.thread = Thread(target=self.run)

    # 启动周期采样，实际查询由首次用户请求注册。
    def setup(self) -> None:
        self.thread.start()

    # 请求停止采样并等待工作线程结束。
    def shutdown(self) -> None:
        self.log.info("PerfHandler: shutting down")
        # 此处没有唤醒条件变量，退出可能等到采样等待结束。
        self.stop_thread = True
        # 处理器未启动或线程已退出时跳过等待。
        if self.thread.is_alive():
            self.log.debug("PerfHandler: joining thread")
            self.thread.join()
        self.log.info("PerfHandler: shut down")

    # 定期清理过期查询并合并仍有效的 OSD 样本。
    def run(self) -> None:
        try:
            self.log.info("PerfHandler: starting")
            # 每轮在检查退出标记后尝试采集全部活动查询。
            while not self.stop_thread:
                # 用同一临界区隔离查询注销、样本更新和命令读取。
                with self.lock:
                    # 先释放超过空闲期限的查询，避免继续拉取。
                    self.scrub_expired_queries()
                    # 处理本轮所有范围后再通知前台。
                    self.process_raw_osd_perf_counters()
                    # 唤醒一个等待首次采样的调用者，通知不携带查询标识。
                    self.refresh_condition.notify()

                    # 每轮重新读取以秒计的 mgr 统计周期。
                    stats_period = self.module.get_ceph_option("mgr_stats_period")
                    # 释放锁等待下一周期，新查询可以提前唤醒线程。
                    self.query_condition.wait(stats_period)

                self.log.debug("PerfHandler: tick")

        # 连接关闭时通知模块重建客户端和处理器。
        except (rados.ConnectionShutdown, rbd.ConnectionShutdown):
            self.log.exception("PerfHandler: client blocklisted")
            self.module.client_blocklisted.set()
        # 其他未捕获异常结束采样循环。
        except Exception as ex:
            self.log.fatal("Fatal runtime error: {}\n{}".format(
                ex, traceback.format_exc()))

    # 将同一范围各排序结果合并为每镜像的最近两个样本。
    def merge_raw_osd_perf_counters(self,
                                    pool_key: PoolKeyT,
                                    query: Dict[str, Any],
                                    now_ts: int,
                                    resolve_image_names: ResolveImageNamesT) -> RawPoolCountersT:
        # 取出可变池号映射，遇到独立数据池时还会补入元数据池。
        pool_id_map = query[QUERY_POOL_ID_MAP]

        # collect and combine the raw counters from all sort orders
        # 复用上轮原始样本，便于轮换当前和前一个时间点。
        raw_pool_counters: Dict[int, Dict[str, Dict[str, Any]]] = query.setdefault(QUERY_RAW_POOL_COUNTERS, {})
        # 逐个读取不同排序下可能重叠的候选集。
        for query_id in query[QUERY_IDS]:
            # 通过 mgr 按底层查询标识拉取本轮计数。
            res = self.module.get_osd_perf_counters(query_id)
            # 每项的键按查询描述符顺序包含三组捕获结果。
            for counter in res['counters']:
                k = counter['k']
                # 第一组对应实际发生读写的数据池。
                data_pool_id = int(k[0][0])
                # 第二组保留对象所属命名空间。
                namespace = k[1][0]
                # 对象名的第二个捕获分量是镜像标识。
                image_id = k[2][1]
                # The metadata pool id is encoded in the object name
                # for images with a separate data pool (e.g. EC).
                # 无独立池号前缀时数据池也负责保存镜像元数据。
                pool_id = int(k[2][0]) if k[2][0] else data_pool_id

                # Filter by data pool (where I/O takes place)
                # 先按实际数据池筛选，再以元数据池归集镜像。
                if data_pool_id not in pool_id_map:
                    continue

                # Ensure metadata pool is in pool_id_map for display
                # and image name resolution
                # 缺少元数据池映射时按池号补查名称。
                if pool_id not in pool_id_map:
                    pool_id_map[pool_id] = self.module.rados.pool_reverse_lookup(
                        pool_id)
                # 只有空值表示不限空间，空串在此精确匹配默认空间。
                if pool_key[1] is not None and pool_key[1] != namespace:
                    continue

                # flag the pool (and namespace) for refresh if we cannot find
                # image name in the cache
                # 用元数据池和命名空间定位名称缓存。
                resolve_image_key = (pool_id, namespace)
                # 未知标识只登记所在范围，稍后批量枚举名称。
                if image_id not in self.image_name_cache.get(resolve_image_key, {}):
                    resolve_image_names.add(resolve_image_key)

                # copy the 'sum' counter values for each image (ignore count)
                # if we haven't already processed it for this round
                # 依次定位池、空间和镜像的原始样本槽位。
                raw_namespaces = raw_pool_counters.setdefault(pool_id, {})
                raw_images = raw_namespaces.setdefault(namespace, {})
                raw_image = raw_images.get(image_id)
                # save the last two perf counters for each image
                # 取每列的求和值，配上本轮共用的秒级时间戳。
                new_current = (now_ts, [int(x[0]) for x in counter['c']])
                # 已有记录时以上次当前样本作为轮换候选。
                if raw_image:
                    old_current, _ = raw_image
                    # 同秒的重复命中不会再次推进样本窗口。
                    if old_current[0] < now_ts:
                        raw_images[image_id] = (new_current, old_current)
                else:
                    # 新镜像只有当前样本，暂时无法算出速率。
                    raw_images[image_id] = (new_current, None)

        self.log.debug("merge_raw_osd_perf_counters: {}".format(raw_pool_counters))
        return raw_pool_counters

    # 将当前轮的有效数值加入累计向量，缺报镜像补零样本。
    def sum_osd_perf_counters(self,
                              query: Dict[str, dict],
                              raw_pool_counters: RawPoolCountersT,
                              now_ts: int) -> SumPoolCountersT:
        # update the cumulative counters for each image
        # 累计数据保存在用户查询内，注销查询后不再复用。
        sum_pool_counters = query.setdefault(QUERY_SUM_POOL_COUNTERS, {})
        # 按原始数据的池和命名空间建立对应累计索引。
        for pool_id, raw_namespaces in raw_pool_counters.items():
            sum_namespaces = sum_pool_counters.setdefault(pool_id, {})
            for namespace, raw_images in raw_namespaces.items():
                sum_namespace = sum_namespaces.setdefault(namespace, {})
                # 逐镜像判断本轮是否出现新样本。
                for image_id, raw_image in raw_images.items():
                    # zero-out non-updated raw counters
                    # 没有当前样本时无法累加。
                    if not raw_image[0]:
                        continue
                    old_current, _ = raw_image
                    # 时间仍停在上一轮说明本轮没有更新。
                    if old_current[0] < now_ts:
                        # 补一个等宽零向量保留时间窗口，跳过旧值的重复累加。
                        new_current = (now_ts, [0] * len(old_current[1]))
                        raw_images[image_id] = (new_current, old_current)
                        continue

                    # 使用当前窗口的数值更新累计量。
                    counters = old_current[1]

                    # copy raw counters if this is a newly discovered image or
                    # increment existing counters
                    # 查询该镜像此前是否已有独立的累计向量。
                    sum_image = sum_namespace.setdefault(image_id, None)
                    # 已存在时按列原位累加。
                    if sum_image:
                        for i in range(len(counters)):
                            sum_image[i] += counters[i]
                    else:
                        # 首次建立副本，避免后续累加改写原始样本。
                        sum_namespace[image_id] = [x for x in counters]

        self.log.debug("sum_osd_perf_counters: {}".format(sum_pool_counters))
        return sum_pool_counters

    # 按缺失名称所在的范围批量补全镜像标识到名称的映射。
    def refresh_image_names(self, resolve_image_names: ResolveImageNamesT) -> None:
        # 每个池和命名空间组合在本轮只枚举一次。
        for pool_id, namespace in resolve_image_names:
            image_key = (pool_id, namespace)
            # 保留该范围已有条目，枚举结果逐项覆盖。
            images = self.image_name_cache.setdefault(image_key, {})
            # 通过元数据池号打开临时上下文。
            with self.module.rados.open_ioctx2(int(pool_id)) as ioctx:
                # 在正确的命名空间内读取镜像目录。
                ioctx.set_namespace(namespace)
                # 从目录条目同时取得标识和当前名称。
                for image_meta in rbd.RBD().list2(ioctx):
                    images[image_meta['id']] = image_meta['name']
            self.log.debug("resolve_image_names: {}={}".format(image_key, images))

    # 清除名称缓存无法解析的镜像计数。
    def scrub_missing_images(self) -> None:
        # 每个用户查询都可能持有同一失效镜像的样本。
        for pool_key, query in self.user_queries.items():
            # 同时取出原始与累计索引，缺失时按空集合处理。
            raw_pool_counters = query.get(QUERY_RAW_POOL_COUNTERS, {})
            sum_pool_counters = query.get(QUERY_SUM_POOL_COUNTERS, {})
            # 以累计数据中的池和空间为遍历范围。
            for pool_id, sum_namespaces in sum_pool_counters.items():
                raw_namespaces = raw_pool_counters.get(pool_id, {})
                for namespace, sum_images in sum_namespaces.items():
                    # 原始样本可能缺少对应空间，清理时允许为空。
                    raw_images = raw_namespaces.get(namespace, {})

                    image_key = (pool_id, namespace)
                    # 用同一元数据池和命名空间查找当前名称映射。
                    image_names = self.image_name_cache.get(image_key, {})
                    # 复制标识列表后再删除条目，避免修改正在迭代的键集。
                    for image_id in list(sum_images.keys()):
                        # scrub image counters if we failed to resolve image name
                        # 未解析出名称的镜像无法继续参与按名称取值。
                        if image_id not in image_names:
                            self.log.debug("scrub_missing_images: dropping {}/{}".format(
                                image_key, image_id))
                            # 先移除累计值，再按存在情况删除原始样本。
                            del sum_images[image_id]
                            if image_id in raw_images:
                                del raw_images[image_id]

    # 用同一轮时间基准更新全部查询并统一维护名称缓存。
    def process_raw_osd_perf_counters(self) -> None:
        now = datetime.now()
        # 取整数秒作为本轮样本时间，供轮换和速率计算。
        now_ts = int(now.strftime("%s"))

        # clear the image name cache if we need to refresh all active pools
        # 缓存非空且距上次名称刷新超过五分钟时整体失效。
        if self.image_name_cache and \
                self.image_name_refresh_time + POOL_REFRESH_INTERVAL < now:
            self.log.debug("process_raw_osd_perf_counters: expiring image name cache")
            self.image_name_cache = {}

        # 跨查询收集缺少名称的范围，避免重复枚举同一目录。
        resolve_image_names: Set[Tuple[int, str]] = set()
        # 每个用户范围单独合并和累计。
        for pool_key, query in self.user_queries.items():
            # 跳过已没有底层查询标识的范围。
            if not query[QUERY_IDS]:
                continue

            # 先合并不同排序结果并登记待解析的名称。
            raw_pool_counters = self.merge_raw_osd_perf_counters(
                pool_key, query, now_ts, resolve_image_names)
            # 再按镜像累计这一轮的数据。
            self.sum_osd_perf_counters(query, raw_pool_counters, now_ts)

        # 有未知名称时统一更新缓存时间并补查目录。
        if resolve_image_names:
            self.image_name_refresh_time = now
            # 批量解析后才能判断哪些标识仍没有名称。
            self.refresh_image_names(resolve_image_names)
            # 清理仍不能映射的样本和累计项。
            self.scrub_missing_images()
        # 缓存为空且没有补查目标时也要清理遗留计数。
        elif not self.image_name_cache:
            self.scrub_missing_images()

    # 将命令中的池名解析为底层查询所需的数值池号。
    def resolve_pool_id(self, pool_name: str) -> int:
        # 使用本模块当前客户端的池映射。
        pool_id = self.module.rados.pool_lookup(pool_name)
        # 未得到有效池号时向命令层报告目标不存在。
        if not pool_id:
            raise rados.ObjectNotFound("Pool '{}' not found".format(pool_name),
                                       errno.ENOENT)
        return pool_id

    # 释放超过空闲期限的用户查询及其底层注册。
    def scrub_expired_queries(self) -> None:
        # perf counters need to be periodically refreshed to continue
        # to be registered
        # 以当前时间减去一分钟得到过期界线。
        expire_time = datetime.now() - QUERY_EXPIRE_INTERVAL
        # 复制键集合后逐项检查，允许循环内删除查询。
        for pool_key in list(self.user_queries.keys()):
            user_query = self.user_queries[pool_key]
            # 最近访问严格早于界线时才回收。
            if user_query[QUERY_LAST_REQUEST] < expire_time:
                # 先注销全部底层标识，再删除用户范围的内存记录。
                self.unregister_osd_perf_queries(pool_key, user_query[QUERY_IDS])
                del self.user_queries[pool_key]

    # 为全部排序指标成组注册查询，失败时清理已注册部分。
    def register_osd_perf_queries(self,
                                  pool_id: Optional[int],
                                  namespace: Optional[str]) -> List[int]:
        # 暂存成功返回的标识，供后续采样或失败清理。
        query_ids = []
        try:
            # 每个指标各发一条查询，以覆盖不同维度的高负载镜像。
            for counter in OSD_PERF_QUERY_COUNTERS:
                # 各条查询共用池与空间范围，只改变排序指标。
                query = self.prepare_osd_perf_query(pool_id, namespace, counter)
                self.log.debug("register_osd_perf_queries: {}".format(query))

                # 由 mgr 向性能查询服务登记并取得标识。
                query_id = self.module.add_osd_perf_query(query)
                # 没有返回标识时不能继续建立这一组查询。
                if query_id is None:
                    raise RuntimeError('Failed to add OSD perf query: {}'.format(query))
                # 立即记录成功项，后续失败时可以逐个撤销。
                query_ids.append(query_id)

        # 注册途中发生异常时先尝试移除之前成功的查询。
        except Exception:
            for query_id in query_ids:
                # 按标识撤销注册，再向调用者传播异常。
                self.module.remove_osd_perf_query(query_id)
            raise

        return query_ids

    # 注销指定范围的全部排序查询。
    def unregister_osd_perf_queries(self, pool_key: PoolKeyT, query_ids: List[int]) -> None:
        self.log.info("unregister_osd_perf_queries: pool_key={}, query_ids={}".format(
            pool_key, query_ids))
        # 对每个仍持有的标识调用 mgr 的移除接口。
        for query_id in query_ids:
            self.module.remove_osd_perf_query(query_id)
        # 原位清空列表，让持有同一列表的查询也看到注销结果。
        query_ids[:] = []

    # 在命令持锁期间建立或续用范围查询，新建时短暂等待采样。
    def register_query(self, pool_key: PoolKeyT) -> Dict[str, Any]:
        # 首次访问该范围才分配新的底层查询组。
        if pool_key not in self.user_queries:
            pool_name, namespace = pool_key
            pool_id = None
            # 指定池时先查池号，全局范围保持空值。
            if pool_name:
                pool_id = self.resolve_pool_id(cast(str, pool_name))

            # 同时记录池映射、查询标识和空闲计时起点。
            user_query = {
                QUERY_POOL_ID: pool_id,
                # 新建全局查询此时只有空键值对，复用分支才填充实际池清单。
                QUERY_POOL_ID_MAP: {pool_id: pool_name},
                # 注册全部排序成功后才发布这条用户查询。
                QUERY_IDS: self.register_osd_perf_queries(pool_id, namespace),
                QUERY_LAST_REQUEST: datetime.now()
            }

            # 先写入共享表，使采样线程醒来时能够发现该范围。
            self.user_queries[pool_key] = user_query

            # force an immediate stat pull if this is a new query
            # 通知采样线程提前结束周期等待。
            self.query_condition.notify()
            # 释放性能锁最多等待五秒，超时后仍返回查询，样本可能为空。
            self.refresh_condition.wait(5)

        else:
            # 已有范围复用原查询及其累计数据。
            user_query = self.user_queries[pool_key]

            # ensure query doesn't expire
            # 刷新用户访问时间，延长当前查询的存活期。
            user_query[QUERY_LAST_REQUEST] = datetime.now()

            # 复用全局范围时重新发现带 RBD 应用标记的池。
            if pool_key == GLOBAL_POOL_KEY:
                # refresh the global pool id -> name map upon each
                # processing period
                # 替换旧映射，使后续采样按当前池清单过滤。
                user_query[QUERY_POOL_ID_MAP] = {
                    pool_id: pool_name for pool_id, pool_name
                    in get_rbd_pools(self.module).items()}

        self.log.debug("register_query: pool_key={}, query_ids={}".format(
            pool_key, user_query[QUERY_IDS]))

        return user_query

    # 从当前样本的区间计数和前后时间戳计算速率或延迟。
    def extract_stat(self,
                     index: int,
                     raw_image: Optional[RawImageCounterT],
                     sum_image: Any) -> float:
        # require two raw counters between a fixed time window
        # 缺少任一样本时没有有效时间跨度，按零返回。
        if not raw_image or not raw_image[0] or not raw_image[1]:
            return 0

        current_counter, previous_counter = cast(Tuple[PerfCounterT, PerfCounterT], raw_image)
        # 两个样本以整数秒记录采样时间。
        current_time = current_counter[0]
        previous_time = previous_counter[0]
        # 时间未前进或跨度超过一分钟时舍弃这次速率。
        if current_time <= previous_time or \
                current_time - previous_time > STATS_RATE_INTERVAL.total_seconds():
            return 0

        # 当前值已经是区间量，只用前一个样本提供时间基准。
        current_value = current_counter[1][index]
        # 按实际间隔秒数折算每秒速率。
        instant_rate = float(current_value) / (current_time - previous_time)

        # convert latencies from sum to average per op
        ops_index = None
        # 写延迟对应写操作数列。
        if OSD_PERF_QUERY_COUNTERS[index] == 'write_latency':
            ops_index = OSD_PERF_QUERY_COUNTERS_INDICES['write_ops']
        # 读延迟使用读操作速率作为分母。
        elif OSD_PERF_QUERY_COUNTERS[index] == 'read_latency':
            ops_index = OSD_PERF_QUERY_COUNTERS_INDICES['read_ops']

        # 只有延迟列才递归读取对应操作速率。
        if ops_index is not None:
            # 分母至少为一，操作速率低于每秒一次时也会被抬到一。
            ops = max(1, self.extract_stat(ops_index, raw_image, sum_image))
            # 用延迟总量的每秒速率除以修正后的操作速率。
            instant_rate /= ops

        return instant_rate

    # 按列读取查询存续期间的累计量，无需两个时间点。
    def extract_counter(self,
                        index: int,
                        raw_image: Optional[RawImageCounterT],
                        sum_image: List[int]) -> int:
        # 累计向量为空时返回零。
        if sum_image:
            return sum_image[index]
        return 0

    def generate_report(self,
                        query: Dict[str, Union[Dict[str, str],
                                               Dict[int, Dict[str, dict]]]],
                        sort_by: str,
                        extract_data: ExtractDataFuncT) -> Tuple[Dict[int, str],
                                                                 List[Dict[str, List[float]]]]:
        pool_id_map = cast(Dict[int, str], query[QUERY_POOL_ID_MAP])
        sum_pool_counters = cast(SumPoolCountersT,
                                 query.setdefault(QUERY_SUM_POOL_COUNTERS,
                                                  cast(SumPoolCountersT, {})))
        # pool_id => {namespace => {image_id => [counter..] }
        raw_pool_counters = cast(RawPoolCountersT,
                                 query.setdefault(QUERY_RAW_POOL_COUNTERS,
                                                  cast(RawPoolCountersT, {})))

        sort_by_index = OSD_PERF_QUERY_COUNTERS.index(sort_by)

        # pre-sort and limit the response
        results = []
        for pool_id, sum_namespaces in sum_pool_counters.items():
            if pool_id not in pool_id_map:
                continue
            raw_namespaces: RawNamespacesCountersT = raw_pool_counters.get(pool_id, {})
            for namespace, sum_images in sum_namespaces.items():
                raw_images = raw_namespaces.get(namespace, {})
                for image_id, sum_image in sum_images.items():
                    raw_image = raw_images.get(image_id)

                    # always sort by recent IO activity
                    results.append(((pool_id, namespace, image_id),
                                    self.extract_stat(sort_by_index, raw_image,
                                                      sum_image)))
        results = sorted(results, key=lambda x: x[1], reverse=True)[:REPORT_MAX_RESULTS]

        # build the report in sorted order
        pool_descriptors: Dict[str, int] = {}
        counters = []
        for key, _ in results:
            pool_id = key[0]
            pool_name = pool_id_map[pool_id]

            namespace = key[1]
            image_id = key[2]
            image_names = self.image_name_cache.get((pool_id, namespace), {})
            image_name = image_names[image_id]

            raw_namespaces = raw_pool_counters.get(pool_id, {})
            raw_images = raw_namespaces.get(namespace, {})
            raw_image = raw_images.get(image_id)

            sum_namespaces = sum_pool_counters[pool_id]
            sum_images = sum_namespaces[namespace]
            sum_image = sum_images.get(image_id, [])

            pool_descriptor = pool_name
            if namespace:
                pool_descriptor += "/{}".format(namespace)
            pool_index = pool_descriptors.setdefault(pool_descriptor,
                                                     len(pool_descriptors))
            image_descriptor = "{}/{}".format(pool_index, image_name)
            data = [extract_data(i, raw_image, sum_image)
                    for i in range(len(OSD_PERF_QUERY_COUNTERS))]

            # skip if no data to report
            if data == [0 for i in range(len(OSD_PERF_QUERY_COUNTERS))]:
                continue

            counters.append({image_descriptor: data})

        return {idx: descriptor for descriptor, idx
                in pool_descriptors.items()}, \
            counters

    # 在命令持有性能锁时完成范围授权和采样查询复用。
    def get_perf_data(self,
                      report: str,
                      pool_spec: Optional[str],
                      sort_by: str,
                      extract_data: ExtractDataFuncT) -> Tuple[int, str, str]:
        self.log.debug("get_perf_{}s: pool_spec={}, sort_by={}".format(
            report, pool_spec, sort_by))
        # 命令到达时也先淘汰过期记录，避免续用过期样本。
        self.scrub_expired_queries()

        # 将可选池路径解析为共享查询键。
        pool_key = extract_pool_key(pool_spec)
        # 即使查询已经存在，每次请求仍需检查会话权限。
        authorize_request(self.module, pool_key[0], pool_key[1])
        # 授权通过后才会注册查询或刷新最近访问时间。
        user_query = self.register_query(pool_key)

        now = datetime.now()
        pool_descriptors, counters = self.generate_report(
            user_query, sort_by, extract_data)

        report = {
            'timestamp': time.mktime(now.timetuple()),
            '{}_descriptors'.format(report): OSD_PERF_QUERY_COUNTERS,
            'pool_descriptors': pool_descriptors,
            '{}s'.format(report): counters
        }

        return 0, json.dumps(report), ""

    # 选择以采样间隔计算速率的取值路径。
    def get_perf_stats(self,
                       pool_spec: Optional[str],
                       sort_by: str) -> Tuple[int, str, str]:
        return self.get_perf_data(
            "stat", pool_spec, sort_by, self.extract_stat)

    # 选择按镜像读取累计计数的取值路径。
    def get_perf_counters(self,
                          pool_spec: Optional[str],
                          sort_by: str) -> Tuple[int, str, str]:
        return self.get_perf_data(
            "counter", pool_spec, sort_by, self.extract_counter)
