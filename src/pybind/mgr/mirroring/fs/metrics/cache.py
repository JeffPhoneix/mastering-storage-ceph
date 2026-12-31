from collections import OrderedDict, namedtuple
from functools import wraps
from typing import Any, Callable, Dict

import time

from ..utils import norm_path
from .format import format_and_order_sync_stat_for_display, format_peer_status_metrics

# Two caches are used instead of one unified cache:
#
# - Complete cache holds a full omap snapshot (all dirs, all peers) per
#   filesystem. A hit guarantees the entry is complete, so full-scan queries
#   ('status <fs>', 'status <fs> <peer>') can be served without doubt.
#
# - Partial cache holds per-directory omap loads. Single-dir queries
#   ('status <fs> <dir>') peek the complete cache first; on miss they use
#   partial cache to avoid a full omap scan.
#
# A single cache keyed at directory granularity cannot cleanly answer "do I
# have every directory?" — partial entries may be present while others are
# missing, so serving a full scan from cache would require extra bookkeeping
# to prove completeness. Splitting complete vs partial makes that contract
# explicit: complete = all dirs; partial = one dir.

# LRU max entries for complete-cache lookups (one entry per filesystem per TTL
# window; each entry holds all dirs and all peers for that filesystem).
# Cache key: (time_token, filesystem).
# 全量缓存最多保留八份结果，同一文件系统的不同时间桶各占一份。
COMPLETE_CACHE_MAX = 8
# LRU max entries for partial-cache lookups (per-directory omap batch load).
# Cache key: (time_token, filesystem, dir_path, peer_ids).
# 目录缓存按对端集合区分查询，同一路径可占多个条目。
PARTIAL_CACHE_MAX = 32

# 调用方比较查询前后的命中次数，当前大小包含尚未淘汰的旧时间桶。
CacheInfo = namedtuple('CacheInfo', ['hits', 'misses', 'maxsize', 'currsize'])


# functools.lru_cache is not sufficient here for two reasons:
#
# 1. TTL: entries must expire after snapshot_mirror_metrics_cache_ttl. lru_cache
#    has no TTL, so we bucket keys with a time_token derived from monotonic time.
#
# 2. cache_peek: single-directory status queries must read the complete cache
#    without loading on miss (otherwise a cold complete cache would trigger a
#    full omap scan). lru_cache has no peek API; calling the wrapper always
#    invokes the loader on miss. Inspecting lru_cache.cache for a hit-only
#    lookup is also not viable: that attribute is not part of the public API and
#    is unavailable on Python 3.14+ (_lru_cache_wrapper has no .cache).
#
# _TimedLRUCache therefore implements TTL-bucketed LRU storage plus peek().
# 每个加载方法独享一份有序表，状态查询在外层持有镜像管理对象的锁。
class _TimedLRUCache:
    # 装饰方法时建表，首次允许加载的查询才会访问元数据池。
    def __init__(self, func, maxsize):
        # 保存未绑定的方法，调用时由位置参数补入所属实例。
        self.func = func
        # 容量按缓存键计数，一份全量结果包含的目录数不受此值限制。
        self.maxsize = maxsize
        # 表头保留最久未访问的键，命中后移到表尾。
        self.store = OrderedDict()
        # 普通读取和只探查缓存的读取都能贡献命中。
        self.hits = 0
        # 只统计触发加载的未命中，包括加载抛异常的次数。
        self.misses = 0

    # 实例也在位置参数中，避免不同管理对象复用同名文件系统的结果。
    def _key(self, time_token, args):
        # time_token buckets entries by snapshot_mirror_metrics_cache_ttl; args are
        # the decorated method's positional arguments (e.g. filesystem, or
        # filesystem+dir+peers).
        return (time_token,) + args

    # 统一普通读取和探查的命中行为，仅在允许加载时填充缺项。
    def get(self, time_token, args, load=True):
        # 时间桶变化后，即使旧条目仍在表中也会查找另一个键。
        key = self._key(time_token, args)
        # 按键是否存在判断命中，空指标字典也能复用。
        if key in self.store:
            self.hits += 1
            # 移到表尾可推迟容量淘汰，但不会延长有效期。
            self.store.move_to_end(key)
            # 返回缓存中的原对象，筛选结果时需另建字典。
            return self.store[key]
        # 单目录探查失败交给目录缓存，避免触发全量扫描。
        if not load:
            return None
        # 先计数再同步加载，异常直接上抛，下一次查询仍可重试。
        self.misses += 1
        val = self.func(*args)
        # 加载正常返回后才发布结果，旧时间桶也参与容量淘汰。
        self.store[key] = val
        while len(self.store) > self.maxsize:
            # 从表头逐项移除最久未使用的结果。
            self.store.popitem(last=False)
        return val

    # 禁止未命中时读池，命中仍会更新访问顺序。
    def peek(self, time_token, args):
        return self.get(time_token, args, load=False)

    # 清空这个方法下所有实例的条目并重置统计起点。
    def clear(self):
        self.store.clear()
        self.hits = 0
        self.misses = 0

    # 取出独立的计数快照，供调用方与加载后的统计比较。
    def info(self):
        return CacheInfo(self.hits, self.misses, self.maxsize, len(self.store))


# 兼容依赖管理实例读取配置和不接收参数的两种取值方式。
def _resolve_ttl(ttl_getter, args, kwargs):
    try:
        # 镜像模块通过第一个参数访问 mgr 的运行时选项。
        return ttl_getter(*args, **kwargs)
    except TypeError:
        # 取值函数内部抛出的类型错误也会触发这次无参重试。
        return ttl_getter()


# 用单调时钟按秒划分复用窗口，窗口末尾写入的结果可能很快失效。
def lru_cache_timeout(ttl_getter: Callable[..., int], maxsize: int = 128):
    # 每次装饰单独分配缓存，使全量扫描与按键读取分别淘汰。
    def decorator(func):
        cache = _TimedLRUCache(func, maxsize)

        # BoundCached is returned from CachedMethod.__get__ so cache_peek,
        # cache_info, and cache_clear are bound to the instance. Attaching
        # those helpers to a plain wrapper function would drop self (e.g.
        # self.sync_stat_complete_cache.cache_peek(fs) would pass only fs),
        # breaking ttl_getter lambdas that use self.mgr.
        # 将查询和辅助方法绑定到同一个管理对象。
        class BoundCached:
            # 保存描述符访问时传入的实例，供后续调用恢复方法参数。
            def __init__(self, instance):
                self._instance = instance

            # 查询和探查都把实例置于键的同一位置。
            def _full_args(self, *args):
                return (self._instance,) + args

            # 通过实例调用加载方法时，每次重新读取当前有效期。
            def __call__(self, *args, **kwargs):
                full = self._full_args(*args)
                ttl = _resolve_ttl(ttl_getter, full, kwargs)
                # 有效期为零时直接执行原方法，已有条目和计数保持不变。
                if not ttl:
                    return func(*full, **kwargs)
                # 以调用开始时的桶为准，加载耗时不会推迟桶边界。
                time_token = int(time.monotonic() / ttl)
                # 缓存路径仅转交位置参数，生产调用把所有查询条件按位置传入。
                return cache.get(time_token, full)

            # 单目录查询用相同的实例和文件系统键探查全量缓存。
            def cache_peek(self, *args, **kwargs):
                full = self._full_args(*args)
                ttl = _resolve_ttl(ttl_getter, full, kwargs)
                # 有效期为零时直接报告未命中，避免在探查时执行全量加载。
                if not ttl:
                    return None
                # 与普通读取使用同一时间尺度，跨桶后不再复用旧结果。
                time_token = int(time.monotonic() / ttl)
                return cache.peek(time_token, full)

            # 绑定实例只提供调用入口，清理范围覆盖整个方法。
            def cache_clear(self):
                cache.clear()

            # 返回该方法共享的累计统计。
            def cache_info(self):
                return cache.info()

        # Descriptor: self.method(...) and self.method.cache_peek(...) share
        # the same BoundCached instance and cache keys.
        # 描述符区分从类访问和从实例访问两种调用方式。
        class CachedMethod:
            # 每次实例访问都创建绑定对象，实际缓存由外层闭包共享。
            def __get__(self, obj, owner=None):
                # 从类访问时没有可绑定的实例，保留显式传参入口。
                if obj is None:
                    return self
                return BoundCached(obj)

            # 从类直接调用时，调用方已在位置参数中提供实例。
            def __call__(self, *args, **kwargs):
                ttl = _resolve_ttl(ttl_getter, args, kwargs)
                # 与绑定入口一样，零有效期绕过缓存。
                if not ttl:
                    return func(*args, **kwargs)
                # 不再追加实例，使两种调用方式能查到同一条目。
                time_token = int(time.monotonic() / ttl)
                return cache.get(time_token, args)

        # 将原方法的名称、文档和被包装函数引用保留在描述符上。
        cached = CachedMethod()
        wraps(func)(cached)
        return cached
    return decorator


# 目录或对端映射缺失时按空集合检查覆盖范围。
def _peer_stats_for_dir(metrics, dir_path):
    return metrics.get(dir_path, {}).get('peer', {})


# 当前请求可能包含缓存加载后才加入的对端，须逐个检查键是否存在。
def _requested_peers_have_stats(metrics, peers, dir_path):
    peer_stats = _peer_stats_for_dir(metrics, dir_path)
    return all(peer in peer_stats for peer in peers)


# 从一个目录提取请求中的对端，保持与全量查询相同的嵌套结构。
def metrics_for_dir_and_peers(metrics, dir_path, peers):
    result: Dict[str, Any] = {}
    peer_stats = _peer_stats_for_dir(metrics, dir_path)
    # 按请求顺序取已有记录，缺项的默认值由加载阶段补齐。
    for peer in peers:
        if peer in peer_stats:
            # 将已判定过实例状态的指标写入新结果，避免修改缓存。
            format_peer_status_metrics(
                result, dir_path, peer,
                format_and_order_sync_stat_for_display(peer_stats[peer]))
    return result


# 未指定目录时，从全量结果中选出同一对端的各目录记录。
def metrics_for_peer(metrics, peer_uuid):
    result: Dict[str, Any] = {}
    # 只在找到目标对端时创建目录项，避免返回空的对端映射。
    for dir_path, dir_entry in metrics.items():
        peer_stats = dir_entry.get('peer', {})
        if peer_uuid in peer_stats:
            # 重新组织输出字段，不在筛选阶段重新查询目录归属。
            format_peer_status_metrics(
                result, dir_path, peer_uuid,
                format_and_order_sync_stat_for_display(peer_stats[peer_uuid]))
    return result


# 空字典表示没有匹配结果，None 则通知调用方改查目录缓存。
def try_get_from_complete(metrics, mirrored_dir_path, peer_uuid, peers):
    """Filter complete cache (all dirs, all peers) for the CLI request.

    The complete cache always holds every peer and directory. peer_uuid and
    peers select the subset to return; they do not affect what is loaded.
    """
    # 指定目录时，调用方已按可选的对端标识缩小请求集合。
    if mirrored_dir_path:
        # 用与加载阶段一致的规范绝对路径查表。
        dir_path = norm_path(mirrored_dir_path)
        # 所有请求对端都有条目才可直接答复，默认空闲记录也算覆盖。
        if _requested_peers_have_stats(metrics, peers, dir_path):
            return metrics_for_dir_and_peers(metrics, dir_path, peers)
        # 即使只缺一个对端，也让调用方按整个请求集合查目录缓存。
        return None

    # 无筛选时只复制最外层，内部目录与对端数据仍由缓存共享。
    if peer_uuid is None:
        return dict(metrics)
    # 跨目录筛选即使无匹配也完成查询，无需按目录回退。
    return metrics_for_peer(metrics, peer_uuid)
