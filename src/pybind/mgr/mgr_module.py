import os
import sys

if 'UNITTEST' in os.environ:
    import tests  # noqa

import ceph_module  # noqa

from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    no_type_check,
    Optional,
    overload,
    Sequence,
    Set,
    TYPE_CHECKING,
    Tuple,
    Union,
    cast,
)
if TYPE_CHECKING:
    if sys.version_info >= (3, 8):
        from typing import Literal
    else:
        from typing_extensions import Literal

import cephfs
import inspect
import logging
import errno
import functools
import json
import subprocess
import threading
from collections import defaultdict
from contextlib import contextmanager
from enum import IntEnum, Enum
import rados
import re
import socket
import sqlite3
import time
from ceph_argparse import CephArgtype
from mgr_util import profile_method

# 新版解释器直接提供泛型参数和原始类型的查询接口。
if sys.version_info >= (3, 8):
    from typing import get_args, get_origin
else:
    # 旧版兼容路径为没有类型参数的对象提供空元组。
    def get_args(tp: Any) -> Any:
        # 泛型基类自身单独保留，不按普通参数化类型拆分。
        if tp is Generic:
            return tp
        else:
            return getattr(tp, '__args__', ())

    # 找不到泛型来源时返回空值。
    def get_origin(tp: Any) -> Any:
        return getattr(tp, '__origin__', None)


# 区分文件存在但内容为空与调用时未传文件。
ERROR_MSG_EMPTY_INPUT_FILE = 'Empty input file'
ERROR_MSG_NO_INPUT_FILE = 'Input file not specified'
# Full list of strings in "osd_types.cc:pg_state_string()"
# 供模块识别由多个状态词组合成的归置组状态。
PG_STATES = [
    "active",
    "clean",
    "down",
    "recovery_unfound",
    "backfill_unfound",
    "scrubbing",
    "degraded",
    "inconsistent",
    "peering",
    "repair",
    "recovering",
    "forced_recovery",
    "backfill_wait",
    "incomplete",
    "stale",
    "remapped",
    "deep",
    "backfilling",
    "forced_backfill",
    "backfill_toofull",
    "recovery_wait",
    "recovery_toofull",
    "undersized",
    "activating",
    "peered",
    "snaptrim",
    "snaptrim_wait",
    "snaptrim_error",
    "creating",
    "unknown",
    "premerge",
    "failed_repair",
    "laggy",
    "wait",
    "migration_wait",
    "migrating",
    "migration_toofull",
    "migration_unfound",
    "migration_error",
]

# 限定文件服务可识别的两种存储后端。
NFS_GANESHA_SUPPORTED_FSALS = ['CEPH', 'RGW']
# 文件服务模块共用的池名。
NFS_POOL_NAME = '.nfs'


# 以主版本号查发行代号，枚举值与版本数字对应。
class CephReleases(IntEnum):
    argonaut = 1
    bobtail = 2
    cuttlefish = 3
    dumpling = 4
    emperor = 5
    firefly = 6
    giant = 7
    hammer = 8
    infernalis = 9
    jewel = 10
    kraken = 11
    luminous = 12
    mimic = 13
    nautilus = 14
    octopus = 15
    pacific = 16
    quincy = 17
    reef = 18
    squid = 19
    maximum = 20


# 声明模块可按字符串订阅的通知类别，实际分发由活跃管理器负责。
class NotifyType(str, Enum):
    # 监视器映射更新后可重新读取成员信息。
    mon_map = 'mon_map'
    # 汇总数据更新时提示模块重读归置组摘要。
    pg_summary = 'pg_summary'
    # 集群摘要带来新的健康信息。
    health = 'health'
    # 集群日志条目通过专门的通知路径传递。
    clog = 'clog'
    # 放置映射更新后旧快照仍需由使用方主动替换。
    osd_map = 'osd_map'
    # 文件系统映射变化可触发元数据服务状态刷新。
    fs_map = 'fs_map'
    # 命令完成通知携带提交时的标签。
    command = 'command'

    # these are disabled because there are no users.
    #  see Mgr.cc:
    # service_map = 'service_map'
    # mon_status = 'mon_status'
    #  see DaemonServer.cc:
    # perf_schema_update = 'perf_schema_update'


# 每次异步命令使用独立结果对象，连接底层回调与等待线程。
class CommandResult(object):
    """
    Use with MgrModule.send_command
    """

    # 初始化尚未完成的结果槽，标签只用于关联通知。
    def __init__(self, tag: Optional[str] = None):
        # 事件初始未置位，即使返回码初值为零也不能据此判断完成。
        self.ev = threading.Event()
        # 状态说明和命令输出分开保存。
        self.outs = ""
        self.outb = ""
        self.r = 0

        # This is just a convenience for notifications from
        # C++ land, to avoid passing addresses around in messages.
        # 通知使用 send_command 单独传入的标签，等待者靠本对象的事件区分同标签命令。
        self.tag = tag if tag else ""

    # 底层完成回调先写入返回码、输出和说明，再发布结果。
    def complete(self, r: int, outb: str, outs: str) -> None:
        self.r = r
        self.outb = outb
        self.outs = outs
        # 三项都就绪后置位，回调先于等待发生也能被观察到。
        self.ev.set()

    # 同步包装器在这里取得同一条命令的完整应答。
    def wait(self) -> Tuple[int, str, str]:
        # 本层没有超时或取消路径，依赖完成方设置事件。
        self.ev.wait()
        return self.r, self.outb, self.outs


# 模块命令按返回码、标准输出和错误说明的顺序交回分派层。
class HandleCommandResult(NamedTuple):
    """
    Tuple containing the result of `handle_command()`

    Only write to stderr if there is an error, or in extraordinary circumstances

    Avoid having `ceph foo bar` commands say "did foo bar" on success unless there
    is critical information to include there.

    Everything programmatically consumable should be put on stdout
    """
    # 非零状态与可供程序消费的正文分别传递。
    retval: int = 0             # return code. E.g. 0 or -errno.EINVAL
    stdout: str = ""            # data of this result.
    stderr: str = ""            # Typically used for error messages.


# 需要异常语义的监视器命令包装器用此类型报告失败。
class MonCommandFailed(RuntimeError):
    pass


# 模块尚不能取得数据库连接时由访问入口抛出。
class MgrDBNotReady(RuntimeError):
    pass


# 配置禁止使用管理器池时允许调用方单独识别原因。
class MgrDBNotAllowed(MgrDBNotReady):
    """A more specific subclass of MgrDBNotReady raised when mgr_pool option
    disabled.
    """
    pass


# 持有一版放置映射，供调节模块计算候选变化。
class OSDMap(ceph_module.BasePyOSDMap):
    # 读取当前快照的代次，便于识别计算所依据的映射。
    def get_epoch(self) -> int:
        return self._get_epoch()

    # 单独查询放置规则和拓扑的版本。
    def get_crush_version(self) -> int:
        return self._get_crush_version()

    # 将底层映射转换为可按字段访问的结构。
    def dump(self) -> Dict[str, Any]:
        return self._dump()

    # 建立以数值池编号为键的查询表。
    def get_pools(self) -> Dict[int, Dict[str, Any]]:
        # FIXME: efficient implementation
        # 一次展开完整映射，再从池列表提取各项。
        d = self._dump()
        return dict([(p['pool'], p) for p in d['pools']])

    # 为按名称指定池的调用者建立索引。
    def get_pools_by_name(self) -> Dict[str, Dict[str, Any]]:
        # FIXME: efficient implementation
        d = self._dump()
        # 索引保留池的完整描述，便于继续查询编号和规则。
        return dict([(p['pool_name'], p) for p in d['pools']])

    # 沿用快照的集群标识和 CRUSH 图，把候选增量的代次设为当前值加一。
    def new_incremental(self) -> 'OSDMapIncremental':
        return self._new_incremental()

    # 将增量应用到本地副本以评估结果，此处没有向监视器提交命令。
    def apply_incremental(self, inc: 'OSDMapIncremental') -> 'OSDMap':
        return self._apply_incremental(inc)

    # 取得与该版映射配套的放置拓扑。
    def get_crush(self) -> 'CRUSHMap':
        return self._get_crush()

    # 按规则选取的起点查关联池，缺少池列表时按空集处理。
    def get_pools_by_take(self, take: int) -> List[int]:
        return self._get_pools_by_take(take).get('pools', [])

    # 计算归置组重映射建议，将变更写入传入的增量对象。
    def calc_pg_upmaps(self, inc: 'OSDMapIncremental',
                       max_deviation: int,
                       max_iterations: int = 10,
                       pools: Optional[List[str]] = None) -> int:
        # 未指定池时使用底层接口接受的空列表。
        if pools is None:
            pools = []
        # 将允许偏差、迭代上限和池范围一起交给底层算法。
        return self._calc_pg_upmaps(
            inc,
            max_deviation, max_iterations, pools)

    # 针对单个池计算主副本调整，候选结果保存在增量中。
    def balance_primaries(self, pool_id: int,
                          inc: 'OSDMapIncremental') -> int:
        return self._balance_primaries(pool_id, inc)

    # 底层以 PG 标识字符串为键，逐组返回目标 OSD 列表。
    def map_pool_pgs_up(self, poolid: int) -> List[int]:
        return self._map_pool_pgs_up(poolid)

    # 用池编号和组内编号同时查询目标集合与实际服务集合。
    def pg_to_up_acting_osds(self, pool_id: int, ps: int) -> Dict[str, Any]:
        return self._pg_to_up_acting_osds(pool_id, ps)

    # 获取该池逻辑用量换算为原始空间用量的倍率。
    def pool_raw_used_rate(self, pool_id: int) -> float:
        return self._pool_raw_used_rate(pool_id)

    # 按起始代次、集群标识和设备数构造简化映射。
    @classmethod
    def build_simple(cls, epoch: int = 1, uuid: Optional[str] = None, num_osd: int = -1) -> 'ceph_module.BasePyOSDMap':
        return cls._build_simple(epoch, uuid, num_osd)

    # 按名称查纠删码配置，缺少该配置时返回空值。
    def get_ec_profile(self, name: str) -> Optional[List[Dict[str, str]]]:
        # FIXME: efficient implementation
        d = self._dump()
        return d['erasure_code_profiles'].get(name, None)

    # 读取映射要求的最低存储守护进程发行版本。
    def get_require_osd_release(self) -> str:
        d = self._dump()
        return d['require_osd_release']


# 增量单独保存待评估的修改，便于在副本上试算。
class OSDMapIncremental(ceph_module.BasePyOSDMapIncremental):
    # 查询增量对应的目标代次。
    def get_epoch(self) -> int:
        return self._get_epoch()

    # 展开变更项供调用模块生成调整计划。
    def dump(self) -> Dict[str, Any]:
        return self._dump()

    # 按设备编号设置相对权重，数值一表示全权重。
    def set_osd_reweights(self, weightmap: Dict[int, float]) -> None:
        """
        weightmap is a dict, int to float.  e.g. { 0: .9, 1: 1.0, 3: .997 }
        """
        return self._set_osd_reweights(weightmap)

    # 设置兼容权重集中的设备权重，和相对权重使用不同入口。
    def set_crush_compat_weight_set_weights(self, weightmap: Dict[str, float]) -> None:
        """
        weightmap is a dict, int to float.  devices only.  e.g.,
        { 0: 3.4, 1: 3.3, 2: 3.334 }
        """
        return self._set_crush_compat_weight_set_weights(weightmap)


# 封装放置规则、层级桶及设备权重的查询。
class CRUSHMap(ceph_module.BasePyCRUSH):
    # 映射结果用此哨兵表示未选出设备。
    ITEM_NONE = 0x7fffffff
    # 默认权重集在展开后的字典中使用字符串键。
    DEFAULT_CHOOSE_ARGS = '-1'

    # 取出可遍历的规则、桶和设备描述。
    def dump(self) -> Dict[str, Any]:
        return self._dump()

    # 按条目编号查询权重，调用方需处理条目缺失。
    def get_item_weight(self, item: int) -> Optional[int]:
        return self._get_item_weight(item)

    # 将规则或拓扑里的编号还原为名称。
    def get_item_name(self, item: int) -> Optional[str]:
        return self._get_item_name(item)

    # 收集规则实际使用的选取起点，缺少列表时返回空表。
    def find_takes(self) -> List[int]:
        return self._find_takes().get('takes', [])

    # 查询拓扑根节点，供调用者逐棵遍历。
    def find_roots(self) -> List[int]:
        return self._find_roots().get('roots', [])

    # 从指定起点获取下属设备的权重分布。
    def get_take_weight_osd_map(self, root: int) -> Dict[int, float]:
        uglymap = self._get_take_weight_osd_map(root)
        # 将序列化产生的字符串键恢复为设备编号。
        return {int(k): v for k, v in uglymap.get('weights', {}).items()}

    # 通过默认键是否存在判断兼容权重集是否已配置。
    @staticmethod
    def have_default_choose_args(dump: Dict[str, Any]) -> bool:
        return CRUSHMap.DEFAULT_CHOOSE_ARGS in dump.get('choose_args', {})

    # 读取默认选择参数，要求外层参数表已存在。
    @staticmethod
    def get_default_choose_args(dump: Dict[str, Any]) -> List[Dict[str, Any]]:
        choose_args = dump.get('choose_args')
        # 外层结构错误与表内缺少默认键分开处理。
        assert isinstance(choose_args, dict)
        # 仅缺默认项时允许调用方遍历空列表。
        return choose_args.get(CRUSHMap.DEFAULT_CHOOSE_ARGS, [])

    # 按规则名寻找第一条匹配记录。
    def get_rule(self, rule_name: str) -> Optional[Dict[str, Any]]:
        # TODO efficient implementation
        # 逐条检查展开的规则，遍历结束仍未命中则返回空值。
        for rule in self.dump()['rules']:
            if rule_name == rule['rule_name']:
                return rule

        return None

    # 用池记录中的数值规则编号反查规则。
    def get_rule_by_id(self, rule_id: int) -> Optional[Dict[str, Any]]:
        for rule in self.dump()['rules']:
            # 编号命中后直接返回，避免把编号误作列表下标。
            if rule['rule_id'] == rule_id:
                return rule

        return None

    # 提取规则第一个选取步骤的起点，多起点规则也只返回一个。
    def get_rule_root(self, rule_name: str) -> Optional[int]:
        rule = self.get_rule(rule_name)
        # 未找到规则时无需再查步骤。
        if rule is None:
            return None

        try:
            # 按执行顺序跳过其他操作，找到首个选取动作即停止。
            first_take = next(s for s in rule['steps'] if s.get('op') == 'take')
        # 规则存在但没有选取动作时记录原因并返回空值。
        except StopIteration:
            logging.warning("CRUSH rule '{0}' has no 'take' step".format(
                rule_name))
            return None
        else:
            # 返回起点条目的编号供后续拓扑查询。
            return first_take['item']

    # 从指定桶递归收集所有可达设备，保留遍历顺序和重复项。
    def get_osds_under(self, root_id: int) -> List[int]:
        # TODO don't abuse dump like this
        d = self.dump()
        # 先按桶编号建表，递归时直接查找子桶。
        buckets = dict([(b['id'], b) for b in d['buckets']])

        osd_list = []

        # 每层都把叶节点追加到同一份结果列表。
        def accumulate(b: Dict[str, Any]) -> None:
            # 逐个检查当前桶的直接成员。
            for item in b['items']:
                # 非负编号是设备，负编号需要继续向下展开。
                if item['id'] >= 0:
                    osd_list.append(item['id'])
                else:
                    try:
                        # 用子桶编号查表后深度优先遍历。
                        accumulate(buckets[item['id']])
                    # 跳过查找失败的子分支，继续检查同级成员。
                    except KeyError:
                        pass

        # 根桶查找在异常处理之外，无效根编号会向上传播。
        accumulate(buckets[root_id])

        return osd_list

    # 按设备类别汇总拓扑中的设备数量。
    def device_class_counts(self) -> Dict[str, int]:
        result = defaultdict(int)  # type: Dict[str, int]
        # TODO don't abuse dump like this
        d = self.dump()
        # 遍历设备表而非规则路径，避免同一设备因多条路径重复计数。
        for device in d['devices']:
            # 未声明类别的设备归入空值对应的组。
            cls = device.get('class', None)
            result[cls] += 1

        return dict(result)


# 命令处理器以三元组交回状态、正文和错误说明。
HandlerFuncType = Callable[..., Tuple[int, str, str]]


# 沿装饰器链找出原函数签名，并合并包装层声明的附加参数。
def _extract_target_func(
    f: HandlerFuncType
) -> Tuple[HandlerFuncType, Dict[str, Any]]:
    """In order to interoperate with other decorated functions,
    we need to find the original function which will provide
    the main set of arguments. While we descend through the
    stack of wrapped functions, gather additional arguments
    the decorators may want to provide.
    """
    # use getattr to keep mypy happy
    wrapped = getattr(f, "__wrapped__", None)
    # 未包装的函数可直接用于提取签名。
    if not wrapped:
        return f, {}
    extra_args: Dict[str, Any] = {}
    # 从外向内遍历，内层同名附加参数覆盖外层定义。
    while wrapped is not None:
        extra_args.update(getattr(f, "extra_args", {}))
        # 移到下一层并重新查找被包装函数。
        f = wrapped
        wrapped = getattr(f, "__wrapped__", None)
    return f, extra_args


# 将命令声明、注册和按签名调用绑定到同一对象。
class CLICommandBase(object):
    # 以命令前缀索引处理器，模块可创建拥有独立字典的子类。
    COMMANDS: Dict[str, 'CLICommandBase'] = {}

    # 装饰器先保存命令属性，取得函数后再补全参数描述。
    def __init__(self,
                 prefix: str,
                 perm: str = 'rw',
                 poll: bool = False):
        # 前缀同时用于导出命令和运行时查表。
        self.prefix = prefix
        # 权限串随命令描述提供给管理器。
        self.perm = perm
        # 记录命令是否带轮询标志。
        self.poll = poll
        # 完成注册前没有可调用的处理器。
        self.func = None  # type: Optional[Callable]
        # 参数类型表供接收命令时转换输入。
        self.arg_spec = {}    # type: Dict[str, Any]
        # 负值表示还未从签名推算默认参数的起点。
        self.first_default = -1

    # 框架参数和返回注解不作为普通命令参数发布。
    KNOWN_ARGS = '_', 'self', 'mgr', 'inbuf', 'return'

    # 从处理器签名生成命令描述和运行时转换所需的类型表。
    @classmethod
    def _load_func_metadata(cls: Any, f: HandlerFuncType) -> Tuple[str, Dict[str, Any], int, str]:
        # 解开包装仅为读取签名，实际执行仍调用注册的包装函数。
        f, extra_args = _extract_target_func(f)
        desc = (inspect.getdoc(f) or '').replace('\n', ' ')
        # 读取位置参数、默认值和注解以推算可省略的参数。
        full_argspec = inspect.getfullargspec(f)
        arg_spec = full_argspec.annotations
        # 从注解条目数扣除有默认值的位置参数数目。
        first_default = len(arg_spec)
        if full_argspec.defaults:
            first_default -= len(full_argspec.defaults)
        args = []
        # 命令参数起初允许按位置传入。
        positional = True
        # 按原始签名顺序遍历，保留索引用于判断默认值。
        for index, arg in enumerate(full_argspec.args):
            # 框架注入的参数不占命令行位置。
            if arg in cls.KNOWN_ARGS:
                # record that this function takes an inbuf if it is present
                # in the full_argspec and not already in the arg_spec
                # 未标注类型的输入缓冲区也要登记，分派时据此判断能否接收文件。
                if arg == 'inbuf' and 'inbuf' not in arg_spec:
                    arg_spec['inbuf'] = 'str'
                continue
            # 显式分界标记只改变后续参数的传递方式。
            if arg == '_end_positional_':
                positional = False
                continue
            # 格式选项或布尔开关也使当前及后续参数改为具名传递。
            if (
                arg == 'format'
                or arg_spec[arg] is Optional[bool]
                or arg_spec[arg] is bool
            ):
                # implicit switch to non-positional on any
                # Optional[bool] or the --format option
                positional = False
            # 普通参数需要类型注解才能生成命令语法。
            assert arg in arg_spec, \
                f"'{arg}' is not annotated for {f}: {full_argspec}"
            # 用原位置和默认值边界决定参数是否可省略。
            has_default = index >= first_default
            # 将类型、名称、可选性和位置限制编码成管理器命令描述。
            args.append(CephArgtype.to_argdesc(arg_spec[arg],
                                               dict(name=arg),
                                               has_default,
                                               positional))
        # 逐项追加包装器额外接收的具名参数。
        for argname, argtype in extra_args.items():
            # avoid shadowing args from the function
            # 原函数已有的同名声明优先。
            if argname in arg_spec:
                continue
            # 同时登记转换类型和可选的非位置参数描述。
            arg_spec[argname] = argtype
            args.append(CephArgtype.to_argdesc(
                argtype, dict(name=argname), has_default=True, positional=False
            ))
        return desc, arg_spec, first_default, ' '.join(args)

    # 缓存注册时解析的元数据，分派时复用同一签名。
    def store_func_metadata(self, f: HandlerFuncType) -> None:
        self.desc, self.arg_spec, self.first_default, self.args = \
            self._load_func_metadata(f)

    # 装饰阶段把处理器与前缀关联，并返回原传入函数。
    def _register_handler(self, func: HandlerFuncType) -> HandlerFuncType:
        # 先解析签名，失败时不将未完成的命令加入注册表。
        self.store_func_metadata(func)
        # 同一注册表中再次注册该前缀会替换原条目。
        self.COMMANDS[self.prefix] = self  # type: ignore[attr-defined]
        # 保存完整包装链，使调用时仍执行输入检查等装饰器。
        self.func = func
        return self.func

    # 以装饰器形式使用时立即登记函数。
    def __call__(self, func: HandlerFuncType) -> HandlerFuncType:
        return self._register_handler(func)

    # 识别从位置值切换到键值对的边界，并把状态传给下一轮。
    def _get_arg_value(self, kwargs_switch: bool, key: str, val: Any) -> Tuple[bool, str, Any]:
        # 只有等号左侧是已知参数名才启动具名模式。
        def start_kwargs() -> bool:
            if isinstance(val, str) and '=' in val:
                # 只在首个等号处分隔，保留值中其余等号。
                k, v = val.split('=', 1)
                if k in self.arg_spec:
                    return True
            return False

        # 尚未切换时才探测当前值，进入具名模式后不再回退。
        if not kwargs_switch:
            kwargs_switch = start_kwargs()

        # 切换后要求后续值也能拆成键值对。
        if kwargs_switch:
            k, v = val.split('=', 1)
        else:
            # 普通值继续沿用签名给出的参数名。
            k, v = key, val
        # 将命令行连字符替换成可用于函数调用的下划线。
        return kwargs_switch, k.replace('-', '_'), v

    # 从命令字典构造关键字实参，同时记录框架需要单独处理的参数。
    def _collect_args_by_argspec(self, cmd_dict: Dict[str, Any]) -> Tuple[Dict[str, Any], Set[str]]:
        kwargs = {}
        special_args = set()
        kwargs_switch = False
        # 按登记顺序转换参数，跨轮保留具名模式。
        for index, (name, tp) in enumerate(self.arg_spec.items()):
            # 特殊参数只登记名称，不从普通命令字段取值。
            if name in self.KNOWN_ARGS:
                special_args.add(name)
                continue
            # 默认值边界必须已在注册时初始化。
            assert self.first_default >= 0
            raw_v = cmd_dict.get(name)
            # 只有到达可选区间才允许缺值时省略实参。
            if index >= self.first_default:
                # 让函数自身的默认值生效，显式的零和假仍会传入。
                if raw_v is None:
                    continue
            # 根据当前模式确定实际键名和待转换的值。
            kwargs_switch, k, v = self._get_arg_value(kwargs_switch,
                                                      name, raw_v)
            # 按当前声明类型转换后写入实参表。
            kwargs[k] = CephArgtype.cast_to(tp, v)
        return kwargs, special_args

    # 将命令参数与独立传入的文件内容交给模块处理器。
    def call(self,
             mgr: Any,
             cmd_dict: Dict[str, Any],
             inbuf: Optional[str] = None) -> HandleCommandResult:
        # 先转换普通参数，再判断签名是否接收输入缓冲区。
        kwargs, specials = self._collect_args_by_argspec(cmd_dict)
        # 空缓冲区不会被注入实参表。
        if inbuf:
            # 有文件内容但处理器不接收时返回无效参数，不执行命令。
            if 'inbuf' not in specials:
                return HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    'Invalid command: Input file data (-i) not supported',
                )
            # 单独注入文件数据，避免按命令行类型再次转换。
            kwargs['inbuf'] = inbuf
        # 已注册的函数以管理器实例作为首个实参。
        assert self.func
        return self.func(mgr, **kwargs)

    # 导出管理器读取的命令语法、帮助、权限和轮询属性。
    def dump_cmd(self) -> Dict[str, Union[str, bool]]:
        return {
            'cmd': '{} {}'.format(self.prefix, self.args),
            'desc': self.desc,
            'perm': self.perm,
            'poll': self.poll,
        }

    # 构造只要求读取权限的命令声明。
    @classmethod
    def Read(cls, prefix: str, poll: bool = False) -> 'CLICommandBase':
        return cls(prefix, "r", poll)

    # 构造要求写入权限的命令声明。
    @classmethod
    def Write(cls, prefix: str, poll: bool = False) -> 'CLICommandBase':
        return cls(prefix, "w", poll)

    # 将当前注册表中的每条命令转换为可发布的描述。
    @classmethod
    def dump_cmd_list(cls) -> List[Dict[str, Union[str, bool]]]:
        return [cmd.dump_cmd() for cmd in cls.COMMANDS.values()]  # type: ignore[attr-defined]

    # 为模块创建独立注册表，避免不同模块的同名前缀互相覆盖。
    @classmethod
    @no_type_check
    def make_registry_subtype(cls, name) -> 'CLICommandBase':
        return type(name, (cls,), {
            'COMMANDS': {},
        })


# 兼容在构造时直接传入处理器的模块。
class Command(CLICommandBase):
    """Backward-compatible shim for modules that use Command(prefix, handler=func)"""
    # 先建立命令属性，再决定是否立即注册。
    def __init__(self, prefix: str, perm: str = 'rw', poll: bool = False,
                 handler: Optional[Callable] = None, **kwargs: Any):
        super().__init__(prefix, perm, poll)
        # 提供处理器时复用装饰器的注册流程。
        if handler is not None:
            self._register_handler(handler)


# Backward-compatible alias: the mgr daemon binary imports CLICommand by name
CLICommand = CLICommandBase
# Backward-compatible aliases for built-in modules that import these names
CLIReadCommand = CLICommandBase.Read
CLIWriteCommand = CLICommandBase.Write


# 为要求非空文件的命令创建带用途说明的校验器。
def CLICheckNonemptyFileInput(desc: str) -> Callable[[HandlerFuncType], HandlerFuncType]:
    # 包装时保留原处理器信息，便于注册阶段提取签名。
    def CheckFileInput(func: HandlerFuncType) -> HandlerFuncType:
        @functools.wraps(func)
        def check(*args: Any, **kwargs: Any) -> Tuple[int, str, str]:
            # 未注入文件参数时提示调用者指定输入文件。
            if 'inbuf' not in kwargs:
                return -errno.EINVAL, '', f'{ERROR_MSG_NO_INPUT_FILE}: Please specify the file '\
                                          f'containing {desc} with "-i" option'
            # 仅对文本去掉末尾换行，保留内容中的空格。
            if isinstance(kwargs['inbuf'], str):
                # Delete new line separator at EOF (it may have been added by a text editor).
                kwargs['inbuf'] = kwargs['inbuf'].rstrip('\r\n').rstrip('\n')
            # 空值和全空白内容都按无效参数返回。
            if not kwargs['inbuf'] or not kwargs['inbuf'].strip():
                return (
                    -errno.EINVAL,
                    '',
                    f'{ERROR_MSG_EMPTY_INPUT_FILE}: Please add {desc} to '
                    'the file'
                )
            # 校验通过才将整理过的内容交给业务处理器。
            return func(*args, **kwargs)
        # 显式保留签名，防止外层只看到可变参数。
        check.__signature__ = inspect.signature(func)  # type: ignore[attr-defined]
        return check
    return CheckFileInput


# If the mgr loses its lock on the database because e.g. the pgs were
# transiently down, then close it and allow it to be reopened.
# 首次调用之外最多再尝试三轮数据库恢复。
MAX_DBCLEANUP_RETRIES = 3


# 数据库操作报错时尝试重建连接并重新执行整个被包装函数。
def MgrModuleRecoverDB(func: Callable) -> Callable:
    @functools.wraps(func)
    def check(self: 'MgrModule', *args: Any, **kwargs: Any) -> Any:
        # 每次调用独立计算失败次数。
        retries = 0
        while True:
            try:
                # 成功即返回，重试会从函数入口重新执行。
                return func(self, *args, **kwargs)
            # 只捕获数据库异常，其他业务错误直接交给调用者。
            except sqlite3.DatabaseError as e:
                self.log.error(f"Caught fatal database error: {e}")
                retries = retries + 1
                # 第四次操作失败时原样抛出，不再关闭和重开。
                if retries > MAX_DBCLEANUP_RETRIES:
                    raise
                self.log.debug("attempting reopen of database")
                try:
                    # close_db 退出时已释放实例锁，其他线程可在下一次尝试前重新填入缓存。
                    self.close_db()
                    # 此处丢弃重开结果，重试时若缓存仍空，db 属性还会再开一次。
                    self.open_db()
                # 重开本身的数据库错误只记录，下一轮仍会尝试执行函数。
                except sqlite3.DatabaseError as e2:
                    self.log.warning(
                        f"reopen attempt {retries}/{MAX_DBCLEANUP_RETRIES} failed: {e2}"
                    )
                # allow retry of func(...)
    check.__signature__ = inspect.signature(func)  # type: ignore[attr-defined]
    return check


# 为依赖管理器数据库的命令提供可重试的未就绪返回码。
def CLIRequiresDB(func: HandlerFuncType) -> HandlerFuncType:
    @functools.wraps(func)
    def check(self: MgrModule, *args: Any, **kwargs: Any) -> Tuple[int, str, str]:
        # 就绪检查会尝试打开连接，返回假时不进入业务函数。
        if not self.db_ready():
            return -errno.EAGAIN, "", "mgr db not yet available"
        # 数据库可用后保留处理器原有返回值。
        return func(self, *args, **kwargs)
    check.__signature__ = inspect.signature(func)  # type: ignore[attr-defined]
    return check


# 用管理器实例标识给本地化配置和存储键加前缀。
def _get_localized_key(prefix: str, key: str) -> str:
    return '{}/{}'.format(prefix, key)


"""
MODULE_OPTIONS types and Option Class
"""
if TYPE_CHECKING:
    OptionTypeLabel = Literal[
        'uint', 'int', 'str', 'float', 'bool', 'addr', 'addrvec', 'uuid', 'size', 'secs']


# common/options.h: value_t
# 配置值保留标量类型，空值可表示未设置。
OptionValue = Optional[Union[bool, int, float, str]]


# 选项级别随声明导出，区分基础、高级、开发和未知级别。
class OptionLevel(IntEnum):
    BASIC = 0
    ADVANCED = 1
    DEV = 2
    UNKNOWN = 3


# 用字典保存模块选项声明，供底层读取类型、约束和默认值。
class Option(Dict):
    """
    Helper class to declare options for MODULE_OPTIONS list.
    TODO: Replace with typing.TypedDict when in python_version >= 3.8
    """

    # 默认声明高级字符串选项，运行时修改能力由声明者指定。
    def __init__(
            self,
            name: str,
            level: OptionLevel = OptionLevel.ADVANCED,
            default: OptionValue = None,
            type: 'OptionTypeLabel' = 'str',
            desc: Optional[str] = None,
            long_desc: Optional[str] = None,
            min: OptionValue = None,
            max: OptionValue = None,
            enum_allowed: Optional[List[str]] = None,
            tags: Optional[List[str]] = None,
            see_also: Optional[List[str]] = None,
            runtime: bool = False,
    ):
        # 省去未提供的字段，显式的假、零和空串仍保留。
        super(Option, self).__init__(
            (k, v) for k, v in vars().items()
            if k != 'self' and v is not None)


class CPlusPlusHandler(logging.Handler):
    def __init__(self, module_inst: Any):
        super(CPlusPlusHandler, self).__init__()
        self._module = module_inst
        self.setFormatter(logging.Formatter("[{} %(levelname)-4s %(name)s] %(message)s"
                          .format(module_inst.module_name)))

    def emit(self, record: logging.LogRecord) -> None:
        if record.levelno >= self.level:
            self._module._ceph_log(self.format(record))


class MgrRootHandler(logging.Handler):
    # fallback for third-party libraries logging to the root logger; emits
    # via the module-independent ceph_module.mgr_log, so it holds no module
    # reference to go stale.  installed once; its level follows debug_mgr.
    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(logging.Formatter(
            "[mgr %(levelname)-4s %(name)s] %(message)s"
        ))

    @staticmethod
    def _ceph_log_level(levelno: int) -> int:
        # inverse of _ceph_log_level_to_python.  INFO -> 2 keeps it in the
        # log file at the default debug_mgr=2/5; DEBUG -> 20 keeps floods
        # out unless raised, e.g. 2/20 for in-memory capture only.
        if levelno >= logging.ERROR:
            return 0
        if levelno >= logging.WARNING:
            return 1
        if levelno >= logging.INFO:
            return 2
        return 20

    def emit(self, record: logging.LogRecord) -> None:
        if record.levelno >= self.level:
            ceph_module.mgr_log(self._ceph_log_level(record.levelno),
                                self.format(record))


class ClusterLogHandler(logging.Handler):
    def __init__(self, module_inst: Any):
        super().__init__()
        self._module = module_inst
        self.setFormatter(logging.Formatter("%(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        levelmap = {
            logging.DEBUG: MgrModule.ClusterLogPrio.DEBUG,
            logging.INFO: MgrModule.ClusterLogPrio.INFO,
            logging.WARNING: MgrModule.ClusterLogPrio.WARN,
            logging.ERROR: MgrModule.ClusterLogPrio.ERROR,
            logging.CRITICAL: MgrModule.ClusterLogPrio.ERROR,
        }
        level = levelmap[record.levelno]
        if record.levelno >= self.level:
            self._module.cluster_log(self._module.module_name,
                                     level,
                                     self.format(record))


class FileHandler(logging.FileHandler):
    def __init__(self, module_inst: Any):
        path = module_inst.get_ceph_option("log_file")
        idx = path.rfind(".log")
        if idx != -1:
            self.path = "{}.{}.log".format(path[:idx], module_inst.module_name)
        else:
            self.path = "{}.{}".format(path, module_inst.module_name)
        super(FileHandler, self).__init__(self.path, delay=True)
        self.setFormatter(logging.Formatter("%(asctime)s [%(threadName)s] [%(levelname)-4s] [%(name)s] %(message)s"))


class MgrModuleLoggingMixin(object):
    module_name: str

    def _configure_logging(self,
                           mgr_level: str,
                           module_level: str,
                           cluster_level: str,
                           log_to_file: bool,
                           log_to_cluster: bool) -> None:
        self._mgr_level: Optional[str] = None
        self._module_level: Optional[str] = None
        self._module_logger = logging.getLogger(self.module_name)

        self._unconfigure_logging()

        # the ceph log handler is initialized only once
        self._mgr_log_handler = CPlusPlusHandler(self)
        self._cluster_log_handler = ClusterLogHandler(self)
        self._file_log_handler = FileHandler(self)

        self.log_to_file = log_to_file
        self.log_to_cluster = log_to_cluster

        root = logging.getLogger()
        if self._mgr_root_handler() is None:
            # keep root permissive; the fallback handler gates on its own
            # level, set from debug_mgr in _set_log_level()
            root.addHandler(MgrRootHandler())
            root.setLevel(logging.NOTSET)

        self._module_logger.addHandler(self._mgr_log_handler)
        if log_to_file:
            self._module_logger.addHandler(self._file_log_handler)
        if log_to_cluster:
            self._module_logger.addHandler(self._cluster_log_handler)

        self._module_logger.propagate = False
        self._set_log_level(mgr_level, module_level, cluster_level)

    def _unconfigure_logging(self) -> None:
        # remove existing handlers:
        rm_handlers = [
            h for h in self._module_logger.handlers
            if (isinstance(h, CPlusPlusHandler)
                or isinstance(h, FileHandler)
                or isinstance(h, ClusterLogHandler))]
        for h in rm_handlers:
            self._module_logger.removeHandler(h)
        self.log_to_file = False
        self.log_to_cluster = False

    @staticmethod
    def _mgr_root_handler() -> Optional['MgrRootHandler']:
        root = logging.getLogger()
        return next((h for h in root.handlers
                     if isinstance(h, MgrRootHandler)), None)

    @staticmethod
    def _debug_mgr_gather_to_python(log_level: str) -> str:
        # records are emitted at their own mapped levels, so forward
        # everything the C++ side could gather: gate on the higher of the
        # two debug_mgr levels, not just the file level
        gather = 0
        if log_level:
            try:
                gather = max(int(level) for level in log_level.split("/", 1))
            except ValueError:
                pass
        if gather >= 20:
            return "DEBUG"
        if gather >= 2:
            return "INFO"
        if gather >= 1:
            return "WARNING"
        return "ERROR"

    def _set_log_level(self,
                       mgr_level: str,
                       module_level: str,
                       cluster_level: str) -> None:
        self._cluster_log_handler.setLevel(cluster_level.upper())
        # set before the early returns below so a debug_mgr change applies
        # even when the module level is unchanged
        root_handler = self._mgr_root_handler()
        if root_handler is not None:
            root_handler.setLevel(self._debug_mgr_gather_to_python(mgr_level))

        module_level = module_level.upper() if module_level else ''
        if not self._module_level:
            # using debug_mgr level
            if not module_level and self._mgr_level == mgr_level:
                # no change in module level neither in debug_mgr
                return
        else:
            if self._module_level == module_level:
                # no change in module level
                return

        if not self._module_level and not module_level:
            level = self._ceph_log_level_to_python(mgr_level)
            self.getLogger().debug("setting log level based on debug_mgr: %s (%s)",
                                   level, mgr_level)
        elif self._module_level and not module_level:
            level = self._ceph_log_level_to_python(mgr_level)
            self.getLogger().warning("unsetting module log level, falling back to "
                                     "debug_mgr level: %s (%s)", level, mgr_level)
        elif module_level:
            level = module_level
            self.getLogger().debug("setting log level: %s", level)

        self._module_level = module_level
        self._mgr_level = mgr_level

        self._mgr_log_handler.setLevel(level)
        self._file_log_handler.setLevel(level)

    def _enable_file_log(self) -> None:
        # enable file log
        self.getLogger().warning("enabling logging to file")
        self.log_to_file = True
        self._module_logger.addHandler(self._file_log_handler)

    def _disable_file_log(self) -> None:
        # disable file log
        self.getLogger().warning("disabling logging to file")
        self.log_to_file = False
        self._module_logger.removeHandler(self._file_log_handler)

    def _enable_cluster_log(self) -> None:
        # enable cluster log
        self.getLogger().warning("enabling logging to cluster")
        self.log_to_cluster = True
        self._module_logger.addHandler(self._cluster_log_handler)

    def _disable_cluster_log(self) -> None:
        # disable cluster log
        self.getLogger().warning("disabling logging to cluster")
        self.log_to_cluster = False
        self._module_logger.removeHandler(self._cluster_log_handler)

    def _ceph_log_level_to_python(self, log_level: str) -> str:
        if log_level:
            try:
                ceph_log_level = int(log_level.split("/", 1)[0])
            except ValueError:
                ceph_log_level = 0
        else:
            ceph_log_level = 0

        log_level = "DEBUG"
        if ceph_log_level <= 0:
            log_level = "CRITICAL"
        elif ceph_log_level <= 1:
            log_level = "WARNING"
        elif ceph_log_level <= 4:
            log_level = "INFO"
        return log_level

    def getLogger(self, name: Optional[str] = None) -> logging.Logger:
        logger = getattr(self, '_module_logger', None) \
            or logging.getLogger(self.module_name)
        if name is None:
            return logger
        return logger.getChild(name)


# 备用模块只读取有限状态，切换为活跃角色时由注册表关闭备用实例再启动活跃模块。
class MgrStandbyModule(ceph_module.BaseMgrStandbyModule, MgrModuleLoggingMixin):
    """
    Standby modules only implement a serve and shutdown method, they
    are not permitted to implement commands and they do not receive
    any notifications.

    They only have access to the mgrmap (for accessing service URI info
    from their active peer), and to configuration settings (read only).
    """

    # 从底层传来的句柄建立备用实例，角色判定由管理器完成。
    def __init__(self, module_name: str, capsule: Any):
        # 先绑定底层对象，后续配置读取依赖该对象。
        super(MgrStandbyModule, self).__init__(capsule)
        # 保存模块名以区分同一备用进程内的不同模块。
        self.module_name = module_name

        # mock does not return a str
        mgr_level = cast(str, self.get_ceph_option("debug_mgr"))
        log_level = cast(str, self.get_module_option("log_level"))
        cluster_level = cast(str, self.get_module_option('log_to_cluster_level'))
        self._configure_logging(mgr_level, log_level, cluster_level,
                                False, False)

        # for backwards compatibility
        self._logger = self.getLogger()

    # 在模块加载阶段补充通用选项并整理备用实例的默认值。
    @classmethod
    @no_type_check
    def _register_options(cls, module_name: str) -> None:
        # 未自行声明选项的子类也需要容纳通用选项。
        if not hasattr(cls, 'MODULE_OPTIONS'):
            cls.MODULE_OPTIONS = []

        # 默认值按名称索引，供底层查询未命中时使用。
        if not hasattr(cls, 'MODULE_OPTION_DEFAULTS'):
            cls.MODULE_OPTION_DEFAULTS = {}

        cls.MODULE_OPTIONS.append(
            Option(name='log_level', type='str', default="", runtime=True,
                   enum_allowed=['info', 'debug', 'critical', 'error',
                                 'warning', '']))
        cls.MODULE_OPTIONS.append(
            Option(name='log_to_file', type='bool', default=False, runtime=True))
        cls.MODULE_OPTIONS.append(
            Option(name='sqlite3_killpoint', level=OptionLevel.DEV, type='int', default=0, runtime=True))
        if not [x for x in cls.MODULE_OPTIONS if x['name'] == 'log_to_cluster']:
            cls.MODULE_OPTIONS.append(
                Option(name='log_to_cluster', type='bool', default=False,
                       runtime=True))
        cls.MODULE_OPTIONS.append(
            Option(name='log_to_cluster_level', type='str', default='info',
                   runtime=True,
                   enum_allowed=['info', 'debug', 'critical', 'error',
                                 'warning', '']))

        # 逐个合并业务选项和框架补充的选项。
        for o in cls.MODULE_OPTIONS:
            # 没有声明默认值时保留调用者的回退机会。
            if 'default' in o:
                # 显式声明类型时保留原值，旧式声明统一转成文本。
                if 'type' in o:
                    cls.MODULE_OPTION_DEFAULTS[o['name']] = o['default']
                else:
                    cls.MODULE_OPTION_DEFAULTS[o['name']] = str(o['default'])

    @property
    def log(self) -> logging.Logger:
        return self._logger

    # 备用服务由子类提供，基类无法代替它启动服务循环。
    def serve(self) -> None:
        """
        The serve method is mandatory for standby modules.
        :return:
        """
        raise NotImplementedError()

    # 返回本备用守护进程标识，用于选择实例专属配置。
    def get_mgr_id(self) -> str:
        return self._ceph_get_mgr_id()

    # 读取备用模块配置，声明中的默认值优先于调用者提供的值。
    def get_module_option(self, key: str, default: OptionValue = None) -> OptionValue:
        """
        Retrieve the value of a persistent configuration setting

        :param default: the default value of the config if it is not found
        """
        # 先向底层查询实际配置。
        r = self._ceph_get_module_option(key)
        # 只有缺失才回退，保留显式设置的假和零。
        if r is None:
            return self.MODULE_OPTION_DEFAULTS.get(key, default)  # type: ignore[attr-defined]
        else:
            return r

    # 从进程配置读取通用选项。
    def get_ceph_option(self, key: str) -> OptionValue:
        return self._ceph_get_option(key)

    # 备用端直接向监视器同步取值，键缺失和其他读取错误都会表现为无值。
    def get_store(self, key: str) -> Optional[str]:
        """
        Retrieve the value of a persistent KV store entry

        :param key: String
        :return: Byte string or None
        """
        return self._ceph_get_store(key)

    # 优先读取本备用实例的键，再查模块共享键。
    def get_localized_store(self, key: str, default: Optional[str] = None) -> Optional[str]:
        # 用本机管理器标识拼出实例专属路径。
        r = self._ceph_get_store(_get_localized_key(self.get_mgr_id(), key))
        # 备用端把读取错误也映射为 None，因此实例键读取失败同样会回退到共享键。
        if r is None:
            r = self._ceph_get_store(key)
            # 两次都没有取得值时才使用调用者给出的默认值。
            if r is None:
                r = default
        return r

    # 按模块名查管理器映射中的活跃服务地址，未发布时得到空串。
    def get_active_uri(self) -> str:
        return self._ceph_get_active_uri()

    # 将数据名交给备用端受限的查询接口。
    def get(self, data_name: str) -> Dict[str, Any]:
        return self._ceph_get(data_name)

    # 选择首个管理器地址，地址列表为空时使用主机名。
    def get_mgr_ip(self) -> str:
        ips = self.get("mgr_ips").get('ips', [])
        # 缺少地址字段和空列表都不能取首项。
        if not ips:
            return socket.gethostname()
        return ips[0]

    # 直接读取本机名称，不依赖活跃对端的信息。
    def get_hostname(self) -> str:
        return socket.gethostname()

    # 将本实例标识作为配置查询前缀。
    def get_localized_module_option(self, key: str, default: OptionValue = None) -> OptionValue:
        r = self._ceph_get_module_option(key, self.get_mgr_id())
        # 底层未返回配置时先查声明默认值，再用调用者给定的值。
        if r is None:
            return self.MODULE_OPTION_DEFAULTS.get(key, default)  # type: ignore[attr-defined]
        else:
            return r


# 健康检查以检查名为键，内容可包含计数、摘要和详情列表。
HealthChecksT = Mapping[str, Mapping[str, Union[int, str, Sequence[str]]]]
# {"type": service_type, "id": service_id}
# 服务类型和实例标识共同定位守护进程。
ServiceInfoT = Dict[str, str]
# {"hostname": hostname,
#  "ceph_version": version,
#  "services": [service_info, ..]}
# 主机记录将版本信息与该机服务列表放在一起。
ServerInfoT = Dict[str, Union[str, List[ServiceInfoT]]]
PerfCounterT = Dict[str, Any]


# 为可调用方法附加暴露标记和权限元数据。
class API:
    # 为每种属性生成独立的写入装饰器及读取入口。
    def DecoratorFactory(attr: str, default: Any):  # type: ignore
        # 装饰器实例持有本次声明的属性值。
        class DecoratorClass:
            # 不同属性使用各自的函数属性名，避免互相覆盖。
            _ATTR_TOKEN = f'__ATTR_{attr.upper()}__'

            # 未传参数时沿用工厂指定的默认值。
            def __init__(self, value: Any = default) -> None:
                self.value = value

            # 直接标注原函数，保留其签名和调用行为。
            def __call__(self, func: Callable) -> Any:
                setattr(func, self._ATTR_TOKEN, self.value)
                return func

            # 未显式标注的方法按该属性的默认值解释。
            @classmethod
            def get(cls, func: Callable) -> Any:
                return getattr(func, cls._ATTR_TOKEN, default)

        return DecoratorClass

    # 权限默认只读，写操作需要显式标注。
    perm = DecoratorFactory('perm', default='r')
    # 未标注时默认不暴露，使用该装饰器才置为可见。
    expose = DecoratorFactory('expose', default=False)(True)


# 活跃管理器模块通过底层绑定读取集群状态、接收通知并提交调节命令。
class MgrModule(ceph_module.BaseMgrModule, MgrModuleLoggingMixin):
    # 各模块的数据库共用此池，数据库路径再按模块名区分。
    MGR_POOL_NAME = ".mgr"

    # Priority definitions for perf counters
    PRIO_CRITICAL = 10
    PRIO_INTERESTING = 8
    PRIO_USEFUL = 5
    PRIO_UNINTERESTING = 2
    PRIO_DEBUGONLY = 0

    # counter value types
    PERFCOUNTER_TIME = 1
    PERFCOUNTER_U64 = 2

    # counter types
    PERFCOUNTER_LONGRUNAVG = 4
    PERFCOUNTER_COUNTER = 8
    PERFCOUNTER_HISTOGRAM = 0x10
    PERFCOUNTER_TYPE_MASK = ~3

    # units supported
    BYTES = 0
    NONE = 1

    # Cluster log priorities
    class ClusterLogPrio(IntEnum):
        DEBUG = 0
        INFO = 1
        SEC = 2
        WARN = 3
        ERROR = 4

    # 绑定活跃模块集合和当前实例，供底层区分调用来源。
    def __init__(self, module_name: str, py_modules_ptr: object, this_ptr: object):
        # 模块名决定配置查询范围和数据库路径。
        self.module_name = module_name
        # 初始化底层绑定后才可读取管理器配置。
        super(MgrModule, self).__init__(py_modules_ptr, this_ptr)

        mgr_level = cast(str, self.get_ceph_option("debug_mgr"))
        log_level = cast(str, self.get_module_option("log_level"))
        cluster_level = cast(str, self.get_module_option('log_to_cluster_level'))
        log_to_file = self.get_module_option("log_to_file")
        assert isinstance(log_to_file, bool)
        log_to_cluster = self.get_module_option("log_to_cluster")
        assert isinstance(log_to_cluster, bool)
        self._configure_logging(mgr_level, log_level, cluster_level,
                                log_to_file, log_to_cluster)

        # for backwards compatibility
        self._logger = self.getLogger()

        # 连接按需打开，关闭后恢复为空以允许下次重建。
        self._db = None  # type: Optional[sqlite3.Connection]

        # 在实例创建时保存当前管理器版本。
        self._version = self._ceph_get_version()

        self._perf_schema_cache = None

        # Keep a librados instance for those that need it.
        # 延迟创建模块共享的集群客户端，由关闭路径注销地址。
        self._rados: Optional[rados.Rados] = None

        # 文件系统命令复用基于共享集群连接初始化的客户端。
        self._cephfs: Optional[cephfs.LibCephFS] = None

        # this does not change over the lifetime of an active mgr
        # 只缓存成功取得的首个管理器地址。
        self._mgr_ips: Optional[str] = None

        # 实例内的非重入锁串行化共享连接的获取、使用与关闭，不替代存储端的锁。
        self._db_lock = threading.Lock()

    # 底层加载模块类时调用此入口补全配置声明。
    @classmethod
    @no_type_check
    def _register_options(cls, module_name: str) -> None:
        # 保留子类已有的选项列表，仅在缺失时新建。
        if not hasattr(cls, 'MODULE_OPTIONS'):
            cls.MODULE_OPTIONS = []

        # 为后续按键回退准备默认值表。
        if not hasattr(cls, 'MODULE_OPTION_DEFAULTS'):
            cls.MODULE_OPTION_DEFAULTS = {}

        cls.MODULE_OPTIONS.append(
            Option(name='log_level', type='str', default="", runtime=True,
                   enum_allowed=['info', 'debug', 'critical', 'error',
                                 'warning', '']))
        cls.MODULE_OPTIONS.append(
            Option(name='log_to_file', type='bool', default=False, runtime=True))
        cls.MODULE_OPTIONS.append(
            Option(name='sqlite3_killpoint', level=OptionLevel.DEV, type='int', default=0, runtime=True))
        if not [x for x in cls.MODULE_OPTIONS if x['name'] == 'log_to_cluster']:
            cls.MODULE_OPTIONS.append(
                Option(name='log_to_cluster', type='bool', default=False,
                       runtime=True))
        cls.MODULE_OPTIONS.append(
            Option(name='log_to_cluster_level', type='str', default='info',
                   runtime=True,
                   enum_allowed=['info', 'debug', 'critical', 'error',
                                 'warning', '']))

        # 扫描补全后的全部声明，建立读取配置时使用的索引。
        for o in cls.MODULE_OPTIONS:
            # 未声明默认值的选项不占用回退表。
            if 'default' in o:
                # 有类型的选项保留原值，无类型的旧声明按字符串读取。
                if 'type' in o:
                    # we'll assume the declared type matches the
                    # supplied default value's type.
                    cls.MODULE_OPTION_DEFAULTS[o['name']] = o['default']
                else:
                    # module not declaring it's type, so normalize the
                    # default value to be a string for consistent behavior
                    # with default and user-supplied option values.
                    cls.MODULE_OPTION_DEFAULTS[o['name']] = str(o['default'])

    # 加载模块类时先汇总命令描述，活跃实例仍须另行启动才能接收命令。
    @classmethod
    @no_type_check
    def _register_commands(cls, module_name: str) -> None:
        # 兼容只通过装饰器声明命令的子类。
        if not hasattr(cls, 'COMMANDS'):
            cls.COMMANDS = []

        # 追加当前模块注册表的描述，保留手工声明的命令。
        cls.COMMANDS.extend(cls.CLICommand.dump_cmd_list())

    @property
    def log(self) -> logging.Logger:
        return self._logger

    def cluster_log(self, channel: str, priority: ClusterLogPrio, message: str) -> None:
        """
        :param channel: The log channel. This can be 'cluster', 'audit', ...
        :param priority: The log message priority.
        :param message: The message to log.
        """
        self._ceph_cluster_log(channel, priority.value, message)

    # 返回初始化时缓存的管理器版本。
    @property
    def version(self) -> str:
        return self._version

    # 从当前放置映射判断指定名称的池是否已可见。
    @API.expose
    def pool_exists(self, name: str) -> bool:
        # 提取映射中的所有池名供精确匹配。
        pools = [p['pool_name'] for p in self.get('osd_map')['pools']]
        return name in pools

    # 建池前检查可参与放置的设备数量是否达到默认副本总数。
    @API.expose
    def have_enough_osds(self) -> bool:
        # wait until we have enough OSDs to allow the pool to be healthy
        ready = 0
        self.log.debug("checking for enough OSDs")
        self.log.debug(f'osds returned from osd_map: {self.get("osd_map")["osds"]}')
        self.log.debug(f'osd_map: {self.get("osd_map")}')
        # 遍历这次读取的设备列表，逐台累计符合条件的设备。
        for osd in self.get("osd_map")["osds"]:
            # 只统计同时在线且仍参与放置的设备。
            if osd["up"] and osd["in"]:
                ready += 1

        # 数量达到门槛即可继续，这一步没有校验故障域分布。
        return ready >= self.default_pool_size()

    # 按每个区域的副本数和区域数计算新池的默认总副本数。
    def default_pool_size(self) -> int:
        """
        The size of a new replicated pool: osd_pool_default_num_zones times
        osd_pool_default_size, which counts the copies in each zone.
        """
        # 读取每个区域内需要保存的副本数。
        replica = cast(int, self.get_ceph_option("osd_pool_default_size"))
        # 读取区域数量，两个配置项共同决定设备数门槛。
        num_zones = cast(int, self.get_ceph_option("osd_pool_default_num_zones"))
        return num_zones * replica

    # 请求监视器将已有池改名，保留池内原有内容。
    @API.perm('w')
    @API.expose
    def rename_pool(self, srcpool: str, destpool: str) -> None:
        c = {
            'prefix': 'osd pool rename',
            'format': 'json',
            'srcpool': srcpool,
            'destpool': destpool,
            'yes_i_really_mean_it': True
        }
        # 改名失败时抛出异常，阻止后续以新名称设置应用。
        self.check_mon_command(c)

    # 创建初始只有一个归置组的池。
    @API.perm('w')
    @API.expose
    def create_pool(self, pool: str) -> None:
        c = {
            'prefix': 'osd pool create',
            'format': 'json',
            'pool': pool,
            # 初始值和下限均为一个归置组，上限为三十二个。
            'pg_num': 1,
            'pg_num_min': 1,
            'pg_num_max': 32,
            'yes_i_really_mean_it': True
        }
        # 等待监视器应答并检查状态后才返回。
        self.check_mon_command(c)

    # 将池与指定应用关联，供集群识别其用途。
    @API.perm('w')
    @API.expose
    def appify_pool(self, pool: str, app: str) -> None:
        c = {
            'prefix': 'osd pool application enable',
            'format': 'json',
            'pool': pool,
            'app': app,
            'yes_i_really_mean_it': True
        }
        # 应用标记单独提交，失败不会在此撤销此前的建池或改名。
        self.check_mon_command(c)

    # 准备管理器池时优先复用设备健康模块的历史数据池。
    @API.perm('w')
    @API.expose
    def create_mgr_pool(self) -> None:
        self.log.info("creating mgr pool")

        # 跨模块读取旧池名，缺少配置时按历史默认名查找。
        ov = self.get_module_option_ex('devicehealth', 'pool_name', 'device_health_metrics')
        devhealth = cast(str, ov)
        # 只有拿到名称且映射中存在该池时才走迁移路径。
        if devhealth is not None and self.pool_exists(devhealth):
            self.log.debug("reusing devicehealth pool")
            # 改名成功后才能用统一池名启用管理器应用。
            self.rename_pool(devhealth, self.MGR_POOL_NAME)
            self.appify_pool(self.MGR_POOL_NAME, 'mgr')
        else:
            self.log.debug("creating new mgr pool")
            # 找不到历史池时新建，再单独提交应用标记。
            self.create_pool(self.MGR_POOL_NAME)
            self.appify_pool(self.MGR_POOL_NAME, 'mgr')

    # 为模块数据库建立公共键值表和初始版本记录。
    def create_skeleton_schema(self, db: sqlite3.Connection) -> None:
        SQL = [
            """
            CREATE TABLE IF NOT EXISTS MgrModuleKV (
              key TEXT PRIMARY KEY,
              value NOT NULL
            ) WITHOUT ROWID;
            """,
            """
            INSERT OR IGNORE INTO MgrModuleKV (key, value) VALUES ('__version', 0);
            """,
        ]

        # 先保证表存在，再补入版本零，已有版本不会被覆盖。
        for sql in SQL:
            db.execute(sql)

    # 在调用方的数据库事务内更新保留的结构版本键。
    def update_schema_version(self, db: sqlite3.Connection, version: int) -> None:
        SQL = "UPDATE OR ROLLBACK MgrModuleKV SET value = ? WHERE key = '__version';"

        # 参数绑定只替换版本值，语句冲突按回滚策略处理。
        db.execute(SQL, (version,))

    # 写入模块数据库中的业务键，数据库异常由外层装饰器恢复。
    @MgrModuleRecoverDB
    def set_kv(self, key: str, value: Any) -> None:
        SQL = "INSERT OR REPLACE INTO MgrModuleKV (key, value) VALUES (?, ?);"

        # 双下划线前缀留给结构版本等内部记录。
        assert key[:2] != "__"

        self.log.debug(f"set_kv('{key}', '{value}')")

        # 先锁住实例再取得共享连接，离开连接上下文后才释放锁。
        with self._db_lock, self.db:
            # 同名主键已有记录时用新值替换。
            self.db.execute(SQL, (key, value))

    # 查询模块数据库中的单个业务键。
    @API.expose
    @MgrModuleRecoverDB
    def get_kv(self, key: str) -> Any:
        SQL = "SELECT value FROM MgrModuleKV WHERE key = ?;"

        # 禁止通过业务读取接口访问内部版本键。
        assert key[:2] != "__"

        self.log.debug(f"get_kv('{key}')")

        # 在同一把锁内执行查询并消费结果，防止中途被关闭连接。
        with self._db_lock, self.db:
            cur = self.db.execute(SQL, (key,))
            # 主键最多对应一行，无匹配时返回空值。
            row = cur.fetchone()
            if row is None:
                return None
            else:
                # 只交回值列，避免把游标或行对象带到锁外。
                v = row['value']
                self.log.debug(f" = {v}")
                return v

    # 根据已保存的结构版本选择首次建表或逐版升级。
    def maybe_upgrade(self, db: sqlite3.Connection, version: int) -> None:
        # 非正版本走初始结构创建路径。
        if version <= 0:
            assert hasattr(self, 'SCHEMA')
            self.log.info(f"creating main.db for {self.module_name}")
            assert self.SCHEMA is not None
            # 按声明顺序执行建表语句，全部成功才登记版本一。
            for sql in self.SCHEMA:
                db.execute(sql)
            self.update_schema_version(db, 1)
        else:
            # 正版本要求模块提供按版本排列的升级语句。
            assert hasattr(self, 'SCHEMA_VERSIONED')
            assert self.SCHEMA_VERSIONED is not None
            # 以版本列表长度作为本模块能够处理的最新版本。
            latest = len(self.SCHEMA_VERSIONED)
            # 拒绝用旧模块打开更新的结构，避免倒退版本号。
            if latest < version:
                raise RuntimeError(f"main.db version is newer ({version}) than module ({latest})")
            # 从当前版本对应的下标开始，依次补齐尚未执行的变更。
            for i in range(version, latest):
                self.log.info(f"upgrading main.db for {self.module_name} from {i - 1}:{i}")
                # 每一版内部也按声明顺序执行。
                for sql in self.SCHEMA_VERSIONED[i]:
                    db.execute(sql)
            # 确有升级时才在所有语句成功后更新版本键。
            if version < latest:
                self.update_schema_version(db, latest)

    # 在显式事务内初始化公共表并迁移模块结构。
    def load_schema(self, db: sqlite3.Connection) -> None:
        SQL = """
        SELECT value FROM MgrModuleKV WHERE key = '__version';
        """

        kv = self.get_module_option('sqlite3_killpoint')
        # 连接上下文负责在正常退出时提交仍打开的事务，异常时回滚。
        with db:
            # 显式开启事务，使结构变化和版本更新一起生效。
            db.execute('BEGIN;')
            # 先建立版本键，首次打开也能沿用同一查询。
            self.create_skeleton_schema(db)
            if kv == 1:
                return self._ceph_exit(120, hard=True)
            # 从保留键读取当前版本，决定需要执行哪些迁移。
            cur = db.execute(SQL)
            row = cur.fetchone()
            # 将数据库中的值转换为整数后交给升级逻辑。
            self.maybe_upgrade(db, int(row['value']))
            # 确认没有第二行，再释放版本查询游标。
            assert cur.fetchone() is None
            cur.close()
            if kv == 2:
                return self._ceph_exit(120, hard=True)
        if kv == 3:
            return self._ceph_exit(120, hard=True)

    # 配置共享连接的约束、日志和缓存策略，再加载模块表。
    def configure_db(self, db: sqlite3.Connection) -> None:
        # 启用外键检查，使引用约束在此连接上生效。
        db.execute('PRAGMA FOREIGN_KEYS = 1')
        # 请求持久保留回滚日志文件。
        db.execute('PRAGMA JOURNAL_MODE = PERSIST')
        # 请求每页六万五千五百三十六字节，缓存大小按六十四页设置。
        db.execute('PRAGMA PAGE_SIZE = 65536')
        db.execute('PRAGMA CACHE_SIZE = 64')
        # 临时表等临时对象优先放入内存。
        db.execute('PRAGMA TEMP_STORE = memory')
        # 让查询结果支持按列名读取版本和值。
        db.row_factory = sqlite3.Row
        # 表结构准备完成后连接才可交给业务代码。
        self.load_schema(db)

    # 在实例锁保护下关闭共享连接，允许重复调用。
    def close_db(self) -> None:
        # 等待使用同一把锁的查询或写入退出后再关闭。
        with self._db_lock:
            # 尚未打开或已经关闭时无需处理。
            if self._db is not None:
                self._db.close()
                # 关闭成功后清空缓存，下次访问重新建连。
                self._db = None

    # 准备数据库所在的池并打开连接，由调用者决定是否缓存返回值。
    def open_db(self) -> Optional[sqlite3.Connection]:
        # 只有管理器池尚不存在时才检查建池条件。
        if not self.pool_exists(self.MGR_POOL_NAME):
            # 设备不足时保留未就绪状态，后续访问可再次尝试。
            if not self.have_enough_osds():
                self.log.warning('not enough osds to create mgr pool')
                return None
            # 满足数量门槛后复用历史池或创建新池。
            self.create_mgr_pool()
        # 通过分布式文件接口在共享池中按模块名隔离数据库。
        uri = f"file:///{self.MGR_POOL_NAME}:{self.module_name}/main.db?vfs=ceph"
        self.log.debug(f"using uri {uri}")
        # 默认等待数据库忙状态解除的上限为六十秒。
        busy_timeout = 60.0
        lock_renewal_timeout = self.get_ceph_option('cephsqlite_lock_renewal_timeout')
        # 配置了续锁超时时才重新计算等待上限。
        if lock_renewal_timeout is not None:
            # 将续锁超时从毫秒换算成秒后取两倍，等待上限最低设为十秒。
            busy_timeout = max(10.0, 2 * (float(lock_renewal_timeout) / 1000.0))
        # 允许跨线程使用连接，关闭隐式事务，调用方需自行协调访问。
        db = sqlite3.connect(uri, check_same_thread=False, uri=True, isolation_level=None, timeout=busy_timeout)  # type: ignore[call-arg]
        # if libcephsqlite reconnects, update the addrv for blocklist
        # 从刚建立的连接读取实际客户端地址，重连后地址可能变化。
        with db:
            cur = db.execute('SELECT json_extract(ceph_status(), "$.addr");')
            (addrv,) = cur.fetchone()
            # 没有地址就无法向管理器登记该客户端。
            assert addrv is not None
            self.log.debug(f"new libcephsqlite addrv = {addrv}")
            # 用固定客户端名称更新登记，供后续加入阻止列表时定位。
            self._ceph_register_client("libcephsqlite", addrv, True)
        # 完成连接参数和表结构初始化后才返回新连接。
        self.configure_db(db)
        return db

    # 检查数据库是否可用，首次探测也可能触发建池和打开连接。
    @API.expose
    def db_ready(self) -> bool:
        # 持锁访问延迟初始化属性，避免两个线程同时建立缓存连接。
        with self._db_lock:
            try:
                return self.db is not None
            # 未满足建池条件或配置禁用时都报告尚不可用。
            except MgrDBNotReady:
                return False
            # 将数据库访问异常转成未就绪，允许调用方稍后再试。
            except sqlite3.DatabaseError as e:
                self.log.warning(f"db not ready: {e}")
                return False

    # 在实例锁内复用连接或按需打开数据库。
    @property
    def db(self) -> sqlite3.Connection:
        # 检查锁处于占用状态，调用者负责在访问期间持续持锁。
        assert self._db_lock.locked()
        # 命中缓存直接返回，此路径不会再次读取建池开关。
        if self._db is not None:
            return self._db
        # 首次打开前读取是否允许使用管理器池。
        db_allowed = self.get_ceph_option("mgr_pool")
        # 禁用时抛出可与暂时未就绪区分的异常。
        if not db_allowed:
            raise MgrDBNotAllowed()
        # 只有此处将打开结果写入实例缓存，恢复装饰器单独重开时未保存返回值。
        self._db = self.open_db()
        # 建池条件不足会留下空缓存，下一次访问可重新尝试。
        if self._db is None:
            raise MgrDBNotReady()
        return self._db

    # 在调用者使用连接的整个区间持有实例锁。
    @contextmanager
    def exclusive_db_access(self) -> Iterator[sqlite3.Connection]:
        """Context manager that grants exclusive access to the manager module sqlite3
        db connection, while establishing a new db transaction.
        """
        # 连接上下文负责收尾已有事务，本身不会发出开始事务的语句。
        with self._db_lock, self.db:
            # 调用者退出代码块后依次退出连接上下文并释放锁。
            yield self.db

    # 将独占访问范围扩展到调用者使用游标的整个代码块。
    @contextmanager
    def exclusive_db_cursor(self) -> Iterator[sqlite3.Cursor]:
        """Context manager that yields a db cursor after getting exclusive
        access to the manager module sqlite3 connection and a new db
        transaction.
        """
        # 复用连接级上下文，避免重复获取非重入锁。
        with self.exclusive_db_access() as db:
            # 在锁内创建游标交给调用者，此处没有显式关闭游标。
            yield db.cursor()

    # 查询当前运行版本对应的发行代号。
    @property
    def release_name(self) -> str:
        """
        Get the release name of the Ceph version, e.g. 'nautilus' or 'octopus'.
        :return: Returns the release name of the Ceph version in lower case.
        :rtype: str
        """
        return self._ceph_get_release_name()

    # 通过底层版本表将给定主版本号换成发行代号。
    @API.expose
    def lookup_release_name(self, major: int) -> str:
        return self._ceph_lookup_release_name(major)

    # 取得底层集群上下文句柄，供共享客户端沿用管理器配置。
    def get_context(self) -> object:
        """
        :return: a Python capsule containing a C++ CephContext pointer
        """
        return self._ceph_get_context()

    # 底层先使对应缓存失效，再把订阅模块的回调排队，模块可据通知重新取数。
    def notify(self, notify_type: NotifyType, notify_id: str) -> None:
        """
        Called by the ceph-mgr service to notify the Python plugin
        that new state is available.  This method is *only* called for
        notify_types that are listed in the NOTIFY_TYPES string list
        member of the module class.

        :param notify_type: string indicating what kind of notification,
                            such as osd_map, mon_map, fs_map, mon_status,
                            health, pg_summary, command, service_map
        :param notify_id:  string (may be empty) that optionally specifies
                            which entity is being notified about.  With
                            "command" notifications this is set to the tag
                            ``from send_command``.
        """
        # 基类不主动调节集群，具体响应由订阅模块实现。
        pass

    # 监视器配置通知经模块队列到达这里，先刷新框架设置。
    def _config_notify(self) -> None:
        # check logging options for changes
        mgr_level = cast(str, self.get_ceph_option("debug_mgr"))
        module_level = cast(str, self.get_module_option("log_level"))
        cluster_level = cast(str, self.get_module_option("log_to_cluster_level"))
        assert isinstance(cluster_level, str)
        log_to_file = self.get_module_option("log_to_file", False)
        assert isinstance(log_to_file, bool)
        log_to_cluster = self.get_module_option("log_to_cluster", False)
        assert isinstance(log_to_cluster, bool)
        self._set_log_level(mgr_level, module_level, cluster_level)

        if log_to_file != self.log_to_file:
            if log_to_file:
                self._enable_file_log()
            else:
                self._disable_file_log()
        if log_to_cluster != self.log_to_cluster:
            if log_to_cluster:
                self._enable_cluster_log()
            else:
                self._disable_cluster_log()

        # call module subclass implementations
        # 通用设置更新完毕才通知子类重新读取业务配置。
        self.config_notify()

    # 子类在此更新自行缓存的选项，回调不携带逐项差异。
    def config_notify(self) -> None:
        """
        Called by the ceph-mgr service to notify the Python plugin
        that the configuration may have changed.  Modules will want to
        refresh any configuration values stored in config variables.
        """
        pass

    # 提供后台服务的模块需在此等待退出信号并与关闭入口配合。
    def serve(self) -> None:
        """
        Called by the ceph-mgr service to start any server that
        is provided by this Python plugin.  The implementation
        of this function should block until ``shutdown`` is called.

        You *must* implement ``shutdown`` if you implement ``serve``
        """
        pass

    # 基类负责清理共享集群客户端，子类另需唤醒自身的服务循环。
    def shutdown(self) -> None:
        """
        Called by the ceph-mgr service to request that this
        module drop out of its serve() function.  You do not
        need to implement this if you do not implement serve()

        :return: None
        """
        # 从未建立客户端时无需注销。
        if self._rados:
            # 关闭前保存地址，连接释放后仍可据此注销。
            addrs = self._rados.get_addrs()
            self._rados.shutdown()
            # 从管理器登记表移除该地址后清空本地引用。
            self._ceph_unregister_client(None, addrs)
            self._rados = None

    # 按名称读取管理器维护的集群状态，更新通知本身不携带完整对象。
    @API.expose
    def get(self, data_name: str, mutable: bool = False) -> Any:
        """
        Called by the plugin to fetch named cluster-wide objects from ceph-mgr.

        :param str data_name: Valid things to fetch are osdmap_crush_map_text,
                osd_map, osd_map_tree, osd_map_crush, osd_map_pools, config,
                mon_map, fs_map,
                osd_metadata, pg_summary, io_rate, pg_dump, df, osd_stats,
                health, mon_status, devices, device <devid>, pg_stats,
                pool_stats, pg_ready, osd_ping_times, mgr_map, mgr_ips,
                modified_config_options, service_map, mds_metadata,
                have_local_config_map, osd_pool_stats, pg_status.
        :param bool mutable: If True, returns a mutable copy of the data that can
                be modified safely. If False (default), returns read-only cached
                data (in case cached enabled) for better performance and cache protection.

        Note:
            All these structures have their own JSON representations: experiment
            or look at the C++ ``dump()`` methods to learn about them.
        """
        # 均衡器查询的 pg_status 来自已合并的 PGMap 摘要，尚在待处理增量中的上报不会出现在这里。
        # 需要修改返回内容时请求可写副本，避免影响共享缓存。
        return self._ceph_get(data_name, mutable)

    # 仅移除指定名称的查询缓存，不删除集群中的实际对象。
    @API.expose
    def erase(self, data_name: str) -> None:
        """
        Called by the plugin to erase cache entries for named
        cluster-wide objects from ceph-mgr.
        :param str data_name: Valid things to erase are osd_map, mon_map,
                fs_map, pg_summary, io_rate, pg_dump, df, osd_stats,
                health, mon_status, devices, pg_stats, pool_stats,
                pg_ready, osd_ping_times, mgr_map, mgr_ips,
                modified_config_options, service_map, mds_metadata,
                have_local_config_map, osd_pool_stats, pg_status.
        """
        return self._ceph_erase(data_name)

    def _stattype_to_str(self, stattype: int) -> str:

        typeonly = stattype & self.PERFCOUNTER_TYPE_MASK
        if typeonly == 0:
            return 'gauge'
        if typeonly == self.PERFCOUNTER_LONGRUNAVG:
            # this lie matches the DaemonState decoding: only val, no counts
            return 'counter'
        if typeonly == self.PERFCOUNTER_COUNTER:
            return 'counter'
        if typeonly == self.PERFCOUNTER_HISTOGRAM:
            return 'histogram'

        return ''

    def _perfpath_to_path_labels(self, daemon: str,
                                 path: str) -> Tuple[str, Tuple[str, ...], Tuple[str, ...]]:
        if daemon.startswith('rgw.'):
            label_name = 'instance_id'
            daemon = daemon[len('rgw.'):]
        else:
            label_name = 'ceph_daemon'

        label_names = (label_name,)  # type: Tuple[str, ...]
        labels = (daemon,)  # type: Tuple[str, ...]

        if daemon.startswith('rbd-mirror.'):
            match = re.match(
                r'^rbd_mirror_image_([^/]+)/(?:(?:([^/]+)/)?)(.*)\.(replay(?:_bytes|_latency)?)$',
                path
            )
            if match:
                path = 'rbd_mirror_image_' + match.group(4)
                pool = match.group(1)
                namespace = match.group(2) or ''
                image = match.group(3)
                label_names += ('pool', 'namespace', 'image')
                labels += (pool, namespace, image)

        return path, label_names, labels,

    def _perfvalue_to_value(self, stattype: int, value: Union[int, float]) -> Union[float, int]:
        if stattype & self.PERFCOUNTER_TIME:
            # Convert from ns to seconds
            return value / 1000000000.0
        else:
            return value

    def _unit_to_str(self, unit: int) -> str:
        if unit == self.NONE:
            return "/s"
        elif unit == self.BYTES:
            return "B/s"
        else:
            raise ValueError(f'bad unit "{unit}"')

    @staticmethod
    def to_pretty_iec(n: int) -> str:
        for bits, suffix in [(60, 'Ei'), (50, 'Pi'), (40, 'Ti'), (30, 'Gi'),
                             (20, 'Mi'), (10, 'Ki')]:
            if n > 10 << bits:
                return str(n >> bits) + ' ' + suffix
        return str(n) + ' '

    @staticmethod
    def get_pretty_row(elems: Sequence[str], width: int) -> str:
        """
        Takes an array of elements and returns a string with those elements
        formatted as a table row. Useful for polling modules.

        :param elems: the elements to be printed
        :param width: the width of the terminal
        """
        n = len(elems)
        column_width = int(width / n)

        ret = '|'
        for elem in elems:
            ret += '{0:>{w}} |'.format(elem, w=column_width - 2)

        return ret

    def get_pretty_header(self, elems: Sequence[str], width: int) -> str:
        """
        Like ``get_pretty_row`` but adds dashes, to be used as a table title.

        :param elems: the elements to be printed
        :param width: the width of the terminal
        """
        n = len(elems)
        column_width = int(width / n)

        # dash line
        ret = '+'
        for i in range(0, n):
            ret += '-' * (column_width - 1) + '+'
        ret += '\n'

        # title
        ret += self.get_pretty_row(elems, width)
        ret += '\n'

        # dash line
        ret += '+'
        for i in range(0, n):
            ret += '-' * (column_width - 1) + '+'
        ret += '\n'

        return ret

    # 按主机名查询守护进程上报的服务信息。
    @API.expose
    def get_server(self, hostname: str) -> ServerInfoT:
        """
        Called by the plugin to fetch metadata about a particular hostname from
        ceph-mgr.

        This is information that ceph-mgr has gleaned from the daemon metadata
        reported by daemons running on a particular server.

        :param hostname: a hostname
        """
        return cast(ServerInfoT, self._ceph_get_server(hostname))

    @API.expose
    def get_unlabeled_perf_schema(
        self, svc_type: str, svc_name: str
    ) -> Dict[str, Dict[str, Dict[str, Union[str, int]]]]:
        """
        Called by the plugin to fetch unlabeled perf counter schema info.
        svc_name can be nullptr, as can svc_type, in which case
        they are wildcards

        :param str svc_type:
        :param str svc_name:
        :return: list of dicts describing the counters requested
        """
        return self._ceph_get_unlabeled_perf_schema(svc_type, svc_name)

    @API.expose
    def get_perf_schema(self,
                        svc_type: str,
                        svc_name: str) -> Dict[str,
                                               Dict[str, Dict[str, Union[str, int]]]]:
        """
        Called by the plugin to fetch perf counter schema info.
        svc_name can be nullptr, as can svc_type, in which case
        they are wildcards

        :param str svc_type:
        :param str svc_name:
        :return: list of dicts describing the counters requested
        """
        return self._ceph_get_perf_schema(svc_type, svc_name)

    def get_rocksdb_version(self) -> str:
        """
        Called by the plugin to fetch the latest RocksDB version number.

        :return: str representing the major, minor, and patch RocksDB version numbers
        """
        return self._ceph_get_rocksdb_version()

    @API.expose
    def get_unlabeled_counter(
        self, svc_type: str, svc_name: str, path: str
    ) -> Dict[str, List[Tuple[float, int]]]:
        """
        Called by the plugin to fetch the latest performance counter data for a
        particular counter on a particular service.

        :param str svc_type:
        :param str svc_name:
        :param str path: a period-separated concatenation of the subsystem and the
            counter name, for example "mds.inodes".
        :return: A dict of counter names to their values. each value is a list of
            of two-tuples of (timestamp, value).  This may be empty if no data is
            available.
        """
        return self._ceph_get_unlabeled_counter(svc_type, svc_name, path)

    @API.expose
    def get_latest_unlabeled_counter(
        self, svc_type: str, svc_name: str, path: str
    ) -> Dict[str, Union[Tuple[float, int], Tuple[float, int, int]]]:
        """
        Called by the plugin to fetch only the newest performance unlabeled counter
        data point for a particular counter on a particular service.

        :param str svc_type:
        :param str svc_name:
        :param str path: a period-separated concatenation of the subsystem and the
            counter name, for example "mds.inodes".
        :return: A list of two-tuples of (timestamp, value) or three-tuple of
            (timestamp, value, count) is returned.  This may be empty if no
            data is available.
        """
        return self._ceph_get_latest_unlabeled_counter(svc_type, svc_name, path)

    @API.expose
    def get_latest_counter(self,
                           svc_type: str,
                           svc_name: str,
                           counter_name: str,
                           sub_counter_name: str,
                           labels: List[Tuple[str, str]]) -> Dict[str, Union[Tuple[float, int],
                                                                             Tuple[float, int, int]]]:
        """
        Called by the plugin to fetch only the newest performance counter data
        point for a particular counter on a particular service.

        :param str svc_type:
        :param str svc_name:
        :param str counter_name: the key_name of the counter, for example
            "osd_scrub_sh_repl"
        :param str sub_counter_name: the counters present under the key_name,
            for example "successful_scrubs_elapsed"
        :param list[(str, str)] labels: the labels associated with the counter,
            for example "[("level", "deep"), ("pooltype", "ec")]"
        :return: A list of two-tuples of (timestamp, value) or three-tuple of
            (timestamp, value, count) is returned.  This may be empty if no
            data is available.
        """
        return self._ceph_get_latest_counter(svc_type, svc_name, counter_name, sub_counter_name, labels)

    # 枚举已从守护进程元数据获知的主机。
    @API.expose
    def list_servers(self) -> List[ServerInfoT]:
        """
        Like ``get_server``, but gives information about all servers (i.e. all
        unique hostnames that have been mentioned in daemon metadata)

        :return: a list of information about all servers
        :rtype: list
        """
        # 不指定主机名时底层返回所有主机记录。
        return cast(List[ServerInfoT], self._ceph_get_server(None))

    # 省略回退值时，元数据尚未到达可返回空值。
    @overload
    def get_metadata(self,
                     svc_type: str,
                     svc_id: str) -> Optional[Dict[str, str]]:
        ...

    # 显式传空与省略默认值具有相同的缺失语义。
    @overload
    def get_metadata(self,
                     svc_type: str,
                     svc_id: str,
                     default: None) -> Optional[Dict[str, str]]:
        ...

    # 提供字典作为回退值时调用方总能按字典读取。
    @overload
    def get_metadata(self,
                     svc_type: str,
                     svc_id: str,
                     default: Dict[str, str]) -> Dict[str, str]:
        ...

    # 按服务类型和字符串标识读取异步收集的元数据。
    def get_metadata(self,
                     svc_type: str,
                     svc_id: str,
                     default: Optional[Dict[str, str]] = None) -> Optional[Dict[str, str]]:
        """
        Fetch the daemon metadata for a particular service.

        ceph-mgr fetches metadata asynchronously, so are windows of time during
        addition/removal of services where the metadata is not available to
        modules.  ``None`` is returned if no metadata is available, unless
        ``default`` is provided, in which case ``default`` is returned.

        :param str svc_type: service type (e.g., 'mds', 'osd', 'mon')
        :param str svc_id: service id. convert OSD integer IDs to strings when
            calling this
        :param default: value to return when no metadata is available
        :rtype: dict, or None if no metadata found and no default given
        """
        # 只查管理器当前掌握的记录，不等待新守护进程上报。
        metadata = self._ceph_get_metadata(svc_type, svc_id)
        # 空字典和未查到记录都会使用调用者提供的默认值。
        if not metadata:
            return default
        return metadata

    # 查询守护进程最近一次状态，上报前可能尚无结果。
    @API.expose
    def get_daemon_status(self, svc_type: str, svc_id: str) -> Dict[str, str]:
        """
        Fetch the latest status for a particular service daemon.

        This method may return ``None`` if no status information is
        available, for example because the daemon hasn't fully started yet.

        :param svc_type: string (e.g., 'rgw')
        :param svc_id: string
        :return: dict, or None if the service is not found
        """
        return self._ceph_get_daemon_status(svc_type, svc_id)

    # 将同步监视器命令的非零返回码转成异常。
    def check_mon_command(self, cmd_dict: dict, inbuf: Optional[str] = None) -> HandleCommandResult:
        """
        Wrapper around :func:`~mgr_module.MgrModule.mon_command`, but raises,
        if ``retval != 0``.
        """

        # 保留完整的命令应答，方便按字段区分状态和输出。
        r = HandleCommandResult(*self.mon_command(cmd_dict, inbuf))
        # 任意非零状态都中断当前操作，异常携带命令前缀和错误说明。
        if r.retval:
            raise MonCommandFailed(f'{cmd_dict["prefix"]} failed: {r.stderr} retval: {r.retval}')
        return r

    # 用独立结果对象把异步监视器请求包装成同步调用。
    def mon_command(self, cmd_dict: dict, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """
        Helper for modules that do simple, synchronous mon command
        execution.

        See send_command for general case.

        :return: status int, out std, err str
        """

        t1 = time.time()
        # 每次请求单独分配事件，避免与其他在途命令共享完成状态。
        result = CommandResult()
        # 目标标识留空，命令字典编码为文本，附加输入独立传递。
        self.send_command(result, "mon", "", json.dumps(cmd_dict), "", inbuf)
        # MON 应答后还要等 Objecter 的最新 OSDMap 回调，该回调的错误码不会替换 MON 返回码。
        r = result.wait()
        t2 = time.time()

        self.log.debug("mon_command: '{0}' -> {1} in {2:.3f}s".format(
            cmd_dict['prefix'], r[0], t2 - t1
        ))

        # 原样返回三元组，调用方自行判断非零状态。
        return r

    # 将命令发给指定存储守护进程并同步取回应答。
    def osd_command(self, cmd_dict: dict, inbuf: Optional[str] = None) -> Tuple[int, str, str]:
        """
        Helper for osd command execution.

        See send_command for general case. Also, see osd/OSD.cc for available commands.

        :param dict cmd_dict: expects a prefix and an osd id, i.e.:
            cmd_dict = {
                'prefix': 'perf histogram dump',
                'id': '0'
            }
        :return: status int, out std, err str
        """
        t1 = time.time()
        # 用本次结果对象关联提交和底层回调。
        result = CommandResult()
        # 从命令取出目标编号，底层无法解析编号时会直接抛出异常。
        self.send_command(result, "osd", cmd_dict['id'], json.dumps(cmd_dict), "", inbuf)
        # 当前 OSD 绑定只转交两段输出，入队时未传回调错误码，等待得到的零值不能证明执行成功。
        r = result.wait()
        t2 = time.time()

        self.log.debug("osd_command: '{0}' -> {1} in {2:.3f}s".format(
            cmd_dict['prefix'], r[0], t2 - t1
        ))

        return r

    # 按守护进程类型和实例标识发送定向命令。
    def tell_command(self, daemon_type: str, daemon_id: str, cmd_dict: dict, inbuf: Optional[str] = None, one_shot: bool = False) -> Tuple[int, str, str]:
        """
        Helper for `ceph tell` command execution.

        See send_command for general case.

        :param dict cmd_dict: expects a prefix i.e.:
            cmd_dict = {
                'prefix': 'heap',
                'heapcmd': 'stats',
            }
        :return: status int, out std, err str
        """
        t1 = time.time()
        # 为此次定向请求保留独立的应答槽。
        result = CommandResult()
        # 只有 MDS 路径把 one_shot 交给客户端，管理器绑定虽解析该参数却未用于发送。
        self.send_command(result, daemon_type, daemon_id, json.dumps(cmd_dict), "", inbuf, one_shot=one_shot)
        # 等待本轮完成，重定向由上层根据返回码决定。
        r = result.wait()
        t2 = time.time()

        self.log.debug("tell_command on {0}.{1}: '{2}' -> {3} in {4:.5f}s".format(
            daemon_type, daemon_id, cmd_dict['prefix'], r[0], t2 - t1
        ))

        return r

    # 在文件系统映射中查询静默操作的协调者全局编号。
    def get_quiesce_leader_gid(self, fscid: str) -> Optional[int]:
        leader_gid: Optional[int] = None
        # 逐个匹配文件系统编号，未命中时保留空结果。
        for fs in self.get("fs_map")['filesystems']:
            # 直接比较编号，调用方传入的类型也会影响匹配。
            if fscid != fs["id"]:
                continue

            # quiesce leader is the lowest rank
            # with the highest state
            # 使用匹配文件系统公布的元数据映射，无需在本地重算选举结果。
            mdsmap = fs["mdsmap"]
            # 即便未公布协调者也结束搜索，避免取到其他文件系统的编号。
            leader_gid = mdsmap.get("qdb_leader", None)
            break

        return leader_gid

    # 向静默操作协调者发命令，按应答中的新编号有限次重定向。
    def tell_quiesce_leader(self, leader: int, cmd_dict: dict) -> Tuple[int, str, str]:
        # 五次上限包含首次发送。
        max_retries = 5
        # 每轮使用上轮应答更新后的目标，命令内容保持不变。
        for _ in range(max_retries):
            # We use "one_shot" here to cover for cases when the mds crashes
            # without this parameter the client may get stuck awaiting response from a dead MDS
            # (which is particularly bad for the volumes plugin finisher thread)
            # 每次只向当前目标尝试一次，避免等待失联的元数据服务重连。
            rc, stdout, stderr = self.tell_command('mds', str(leader), cmd_dict, one_shot=True)
            # 仅 ENOTTY 触发重定向，连接中断返回 EPIPE 时也会结束本次调用。
            if rc == -errno.ENOTTY:
                try:
                    # 将应答正文解析为结构化数据，再把目标编号转成整数。
                    resp = json.loads(stdout)
                    leader = int(resp['leader'])
                    self.log.info("Retrying a quiesce db command with leader %d" % leader)
                # 无法取得有效编号时停止重试，保留本轮原始应答。
                except Exception as e:
                    self.log.error("Couldn't parse ENOTTY response from an mds with error: %s\n%s" % (str(e), stdout))
                    break
            else:
                # 成功或其他错误都直接结束循环。
                break

        # 即使重定向次数耗尽，也交回最后一次请求的状态和输出。
        return (rc, stdout, stderr)

    # 适配文件系统客户端的字节回调，补齐管理器的命令完成通知。
    class _CommandResultWrapper:
        # 在异步请求期间保存通知发起者、关联标签和原始结果对象。
        def __init__(self, module: 'MgrModule', tag: Optional[str], result: CommandResult):
            # 缺省标签转为空串以匹配底层通知参数。
            if tag is None:
                tag = ""
            # 保留发起模块供回调调用通知接口。
            self.module = module
            # 使用提交命令时的标签关联订阅者。
            self.tag = tag
            # 持有同步调用者正在等待的同一结果对象。
            self.result = result

        # 文件系统客户端完成时先交付结果，再派发通知。
        def complete(self, r: int, outb: bytes, outs: bytes) -> None:
            # 解码失败会在置位前抛错，CephFS 回调捕获异常并释放引用，等待者可能一直阻塞。
            self.result.complete(r, outb.decode('utf-8'), outs.decode('utf-8'))
            # 等待者可能已经返回，订阅回调仍需另行排队。
            self.module._ceph_notify_all("command", self.tag)

    # 提交异步命令，执行状态由结果对象的完成回调交付。
    def send_command(
            self,
            result: CommandResult,
            svc_type: str,
            svc_id: str,
            command: str,
            tag: str,
            inbuf: Optional[str] = None,
            *,  # kw-only args go below
            one_shot: bool = False) -> None:
        """
        Called by the plugin to send a command to the mon
        cluster.

        :param CommandResult result: an instance of the ``CommandResult``
            class, defined in the same module as MgrModule.  This acts as a
            completion and stores the output of the command.  Use
            ``CommandResult.wait()`` if you want to block on completion.
        :param str svc_type:
        :param str svc_id:
        :param str command: a JSON-serialized command.  This uses the same
            format as the ceph command line, which is a dictionary of command
            arguments, with the extra ``prefix`` key containing the command
            name itself.  Consult MonCommands.h for available commands and
            their expected arguments.
        :param str tag: used for nonblocking operation: when a command
            completes, the ``notify()`` callback on the MgrModule instance is
            triggered, with notify_type set to "command", and notify_id set to
            the tag of the command.
        :param str inbuf: input buffer for sending additional data.
        :param bool one_shot: a keyword-only param to make the command abort
            with EPIPE when the target resets or refuses to reconnect
        """

        # 元数据服务通过文件系统客户端发命令，其他目标走管理器绑定。
        if svc_type == "mds":
            # 包装结果对象以适配文件系统接口要求的字节输出。
            wrapped_result = self._CommandResultWrapper(self, tag, result)
            self.log.info(f"do mds_command: mds.{svc_id} {command}")
            # 绑定保留包装器直到回调，提交失败则释放引用并直接抛出异常。
            self.cephfs.mds_command2(wrapped_result, svc_id, command, inbuf, one_shot=one_shot)
        else:
            # PG 分支提交后仍返回空指针，调用端见到异常时请求可能已经在途。
            # 底层为结果对象增持引用，即使调用者提前返回，完成回调仍可写入结果并按标签通知。
            self._ceph_send_command(result, svc_type, svc_id, command, tag, inbuf, one_shot=one_shot)

    # 使用当前管理器身份调用外部工具，按返回码和两路输出交回结果。
    def tool_exec(
        self,
        args: List[str],
        timeout: int = 10,
        stdin: Optional[bytes] = None
    ) -> Tuple[int, str, str]:
        try:
            # 取出程序名会修改调用方传入的列表。
            tool = args.pop(0)
            # 在业务参数前附上管理器密钥环路径和实体名。
            cmd = [
                tool,
                '-k', str(self.get_ceph_option('keyring')),
                '-n', f'mgr.{self.get_mgr_id()}',
            ] + args
            self.log.debug('exec: ' + ' '.join(cmd))
            # 同步传入可选字节数据并分别收集正文和错误，超时按秒计。
            p = subprocess.run(
                cmd,
                input=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
            )
        # 超时映射为负的超时错误码，普通非零退出保留原状态。
        except subprocess.TimeoutExpired as ex:
            self.log.error(ex)
            return -errno.ETIMEDOUT, '', str(ex)
        # 工具失败时仍将两路输出解码后交回调用者。
        if p.returncode:
            self.log.error(f'Non-zero return from {cmd}: {p.stderr.decode()}')
        return p.returncode, p.stdout.decode(), p.stderr.decode()

    # 提交本模块当前的完整健康检查集合。
    def set_health_checks(self, checks: HealthChecksT) -> None:
        """
        Set the module's current map of health checks.  Argument is a
        dict of check names to info, in this form:

        ::

           {
             'CHECK_FOO': {
               'severity': 'warning',           # or 'error'
               'summary': 'summary string',
               'count': 4,                      # quantify badness
               'detail': [ 'list', 'of', 'detail', 'strings' ],
              },
             'CHECK_BAR': {
               'severity': 'error',
               'summary': 'bars are bad',
               'detail': [ 'too hard' ],
             },
           }

        :param list: dict of health check dicts
        """
        # 将检查表交给管理器汇总，清除本模块检查时传空表。
        self._ceph_set_health_checks(checks)

    # DaemonServer 已将请求排入目标模块的工作队列，此处按命令前缀选择具体入口。
    def _handle_command(self,
                        inbuf: str,
                        cmd: Dict[str, Any]) -> Union[HandleCommandResult,
                                                      Tuple[int, str, str]]:
        # 装饰器注册表中找不到前缀时转给传统的手工分派方法。
        if cmd['prefix'] not in self.CLICommand.COMMANDS:  # type: ignore[attr-defined]
            return self.handle_command(inbuf, cmd)

        # 已注册命令由描述对象转换参数并注入当前模块与输入缓冲区。
        return self.CLICommand.COMMANDS[cmd['prefix']].call(self, cmd, inbuf)  # type: ignore[attr-defined]

    # 手工声明命令的模块需自行解析命令字典并交回三元组。
    def handle_command(self,
                       inbuf: str,
                       cmd: Dict[str, Any]) -> Union[HandleCommandResult,
                                                     Tuple[int, str, str]]:
        """
        Called by ceph-mgr to request the plugin to handle one
        of the commands that it declared in self.COMMANDS

        Return a status code, an output buffer, and an
        output string.  The output buffer is for data results,
        the output string is for informative text.

        :param inbuf: content of any "-i <file>" supplied to ceph cli
        :type inbuf: str
        :param cmd: from Ceph's cmdmap_t
        :type cmd: dict

        :return: HandleCommandResult or a 3-tuple of (int, str, str)
        """

        # Should never get called if they didn't declare
        # any ``COMMANDS``
        # 未覆盖此入口时没有可用的手工处理逻辑。
        raise NotImplementedError()

    # 取得当前活跃实例的名称，供本地化键和客户端身份使用。
    def get_mgr_id(self) -> str:
        """
        Retrieve the name of the manager daemon where this plugin
        is currently being executed (i.e. the active manager).

        :return: str
        """
        return self._ceph_get_mgr_id()

    # 查询管理器所用的配置文件路径。
    @API.expose
    def get_ceph_conf_path(self) -> str:
        return self._ceph_get_ceph_conf_path()

    # 在活跃实例生命周期内缓存首次查到的管理器地址。
    @API.expose
    def get_mgr_ip(self) -> str:
        # 缓存为空时才重新向底层查询地址列表。
        if not self._mgr_ips:
            ips = self.get("mgr_ips").get('ips', [])
            # 暂无地址时返回主机名且不写缓存，下次仍会查询。
            if not ips:
                return socket.gethostname()
            # 多个地址只选首项，后续调用直接复用。
            self._mgr_ips = ips[0]
        assert self._mgr_ips is not None
        return self._mgr_ips

    # 返回运行模块的本地主机名称。
    @API.expose
    def get_hostname(self) -> str:
        return socket.gethostname()

    # 读取当前管理器进程的通用配置值。
    @API.expose
    def get_ceph_option(self, key: str) -> OptionValue:
        return self._ceph_get_option(key)

    # 按其他实体的身份查询其配置值。
    @API.expose
    def get_foreign_ceph_option(self, entity: str, key: str) -> OptionValue:
        return self._ceph_get_foreign_option(entity, key)

    # 读写本模块选项前检查名称是否已在声明中登记。
    def _validate_module_option(self, key: str) -> None:
        """
        Helper: don't allow get/set config callers to
        access config options that they didn't declare
        in their schema.
        """
        # 未知名称立即报错，防止把拼写错误当成配置缺失。
        if key not in [o['name'] for o in self.MODULE_OPTIONS]:  # type: ignore[attr-defined]
            raise RuntimeError("Config option '{0}' is not in {1}.MODULE_OPTIONS".
                               format(key, self.__class__.__name__))

    # 按模块名、键和可选的实例前缀读取带类型的配置。
    def _get_module_option(self,
                           key: str,
                           default: OptionValue,
                           localized_prefix: str = "") -> OptionValue:
        # 底层先查指定实例的值，未命中再查同模块的共享值。
        r = self._ceph_get_module_option(self.module_name, key,
                                         localized_prefix)
        # 配置缺失时声明默认值优先，最后才使用本次调用的默认值。
        if r is None:
            return self.MODULE_OPTION_DEFAULTS.get(key, default)  # type: ignore[attr-defined]
        else:
            return r

    # 读取本模块的共享选项，保留显式设置的零和假。
    def get_module_option(self, key: str, default: OptionValue = None) -> OptionValue:
        """
        Retrieve the value of a persistent configuration setting
        """
        # 先检查声明，再按无实例前缀的路径取值。
        self._validate_module_option(key)
        return self._get_module_option(key, default)

    # 允许按指定模块名读取配置，缺失时使用调用参数。
    def get_module_option_ex(self, module: str,
                             key: str,
                             default: OptionValue = None) -> OptionValue:
        """
        Retrieve the value of a persistent configuration setting
        for the specified module.

        :param module: The name of the module, e.g. 'dashboard'
            or 'telemetry'.
        :param key: The configuration key, e.g. 'server_addr'.
        :param default: The default value to use when the
            returned value is ``None``. Defaults to ``None``.
        """
        # 只有目标是自身时才能用当前类的选项表校验。
        if module == self.module_name:
            self._validate_module_option(key)
        # 直接查询目标模块，不套用当前模块的默认值表。
        r = self._ceph_get_module_option(module, key)
        # 仅在底层返回空值时采用显式回退值。
        return default if r is None else r

    # 按模块内键前缀批量读取存储条目。
    @API.expose
    def get_store_prefix(self, key_prefix: str) -> Dict[str, str]:
        """
        Retrieve a dict of KV store keys to values, where the keys
        have the given prefix

        :param str key_prefix:
        :return: str
        """
        # 底层先锁模块集合再锁配置，按前缀遍历缓存并从返回键中去掉模块路径。
        return self._ceph_get_store_prefix(key_prefix)

    # 为实例专属的配置和存储写入共用同一种键格式。
    def _set_localized(self,
                       key: str,
                       val: Optional[str],
                       setter: Callable[[str, Optional[str]], None]) -> None:
        # 在原键前加当前管理器标识，再由传入的写入接口决定存储位置。
        return setter(_get_localized_key(self.get_mgr_id(), key), val)

    # 优先使用当前管理器实例的模块配置。
    def get_localized_module_option(self, key: str, default: OptionValue = None) -> OptionValue:
        """
        Retrieve localized configuration for this ceph-mgr instance
        """
        # 用原始键名校验声明，实例前缀只在读取时传给底层。
        self._validate_module_option(key)
        return self._get_module_option(key, default, self.get_mgr_id())

    # 写入本模块配置时保留删除标志，其他值转换为文本。
    def _set_module_option(self, key: str, val: Any) -> None:
        return self._ceph_set_module_option(self.module_name, key,
                                            None if val is None else str(val))

    # 更新已声明的模块选项，底层负责解析和范围检查。
    def set_module_option(self, key: str, val: Any) -> None:
        """
        Set the value of a persistent configuration setting

        :param str key:
        :type val: str | None
        :raises ValueError: if `val` cannot be parsed or it is out of the specified range
        """
        # 在值转换和下发前拒绝未声明的键。
        self._validate_module_option(key)
        return self._set_module_option(key, val)

    # 为指定模块写入配置，调用者须注意此接口总会进行字符串转换。
    def set_module_option_ex(self, module: str, key: str, val: OptionValue) -> None:
        """
        Set the value of a persistent configuration setting
        for the specified module.

        :param str module:
        :param str key:
        :param str val:
        """
        # 目标是本模块时仍须通过选项声明校验。
        if module == self.module_name:
            self._validate_module_option(key)
        # 即使传入空值也会得到字符串，不能沿用本模块写接口的删除语义。
        return self._ceph_set_module_option(module, key, str(val))

    # 将配置写入当前管理器实例的专属路径。
    @API.perm('w')
    @API.expose
    def set_localized_module_option(self, key: str, val: Optional[str]) -> None:
        """
        Set localized configuration for this ceph-mgr instance.

        :param str key:
        :param str val:
        :return: str
        """
        # 先校验不带实例前缀的选项名，再把拼接后的键交给底层。
        self._validate_module_option(key)
        return self._set_localized(key, val, self._set_module_option)

    # 写入模块独立的监视器键值空间，传空值表示删除。
    @API.perm('w')
    @API.expose
    def set_store(self, key: str, val: Optional[str]) -> None:
        """
        Set a value in this module's persistent key value store.
        If val is None, remove key from store
        """
        # 底层持锁先改缓存再发命令，解锁等待期间其他读者就能看到改动。
        # MON 返回非零时只记日志，此处不会回滚缓存或向调用者抛出写入异常。
        self._ceph_set_store(key, val)

    # 活跃端只读本地缓存，支持 KV 订阅时由 MON 推送更新，否则在初始化时批量加载。
    @API.expose
    def get_store(self, key: str, default: Optional[str] = None) -> Optional[str]:
        """
        Get a value from this module's persistent key value store
        """
        # 底层与订阅更新共用一把锁复制单个值，锁不会延续到调用者的下一次写入。
        r = self._ceph_get_store(key)
        # 键不存在才采用默认值，已存的空串仍是有效内容。
        if r is None:
            return default
        else:
            return r

    # 依次尝试实例专属键、模块共享键和调用者默认值。
    @API.expose
    def get_localized_store(self, key: str, default: Optional[str] = None) -> Optional[str]:
        # 先以当前管理器标识限定查找范围。
        r = self._ceph_get_store(_get_localized_key(self.get_mgr_id(), key))
        # 实例没有覆盖值时才读取共享键。
        if r is None:
            r = self._ceph_get_store(key)
            # 共享键也不存在时才返回默认值。
            if r is None:
                r = default
        return r

    # 只修改实例专属条目，删除后读取可再次回退到共享键。
    @API.perm('w')
    @API.expose
    def set_localized_store(self, key: str, val: Optional[str]) -> None:
        return self._set_localized(key, val, self.set_store)

    def self_test(self) -> Optional[str]:
        """
        Run a self-test on the module. Override this function and implement
        a best as possible self-test for (automated) testing of the module

        Indicate any failures by raising an exception.  This does not have
        to be pretty, it's mainly for picking up regressions during
        development, rather than use in the field.

        :return: None, or an advisory string for developer interest, such
                 as a json dump of some state.
        """
        pass

    # 获取供放置计算使用的映射快照，后续变化需重新取图。
    def get_osdmap(self) -> OSDMap:
        """
        Get a handle to an OSDMap.  If epoch==0, get a handle for the latest
        OSDMap.
        :return: OSDMap
        """
        return cast(OSDMap, self._ceph_get_osdmap())

    @API.expose
    def get_unlabeled_counter_latest(self, daemon_type: str, daemon_name: str, counter: str) -> int:
        data = self.get_latest_unlabeled_counter(
            daemon_type, daemon_name, counter)[counter]
        if data:
            return data[1]
        else:
            return 0

    @API.expose
    def get_counter_latest(self, daemon_type: str, daemon_name: str, counter_name: str,
                           sub_counter_name: str, labels: List[Tuple[str, str]]) -> int:
        data = self.get_latest_counter(
            daemon_type, daemon_name, counter_name, sub_counter_name, labels)[counter_name]
        if data:
            return data[1]
        else:
            return 0

    @API.expose
    def get_unlabeled_counter_latest_avg(self, daemon_type: str, daemon_name: str, counter: str) -> Tuple[int, int]:
        data = self.get_latest_unlabeled_counter(
            daemon_type, daemon_name, counter)[counter]
        if data:
            # https://github.com/python/mypy/issues/1178
            _, value, count = cast(Tuple[float, int, int], data)
            return value, count
        else:
            return 0, 0

    @API.expose
    def get_counter_latest_avg(self, daemon_type: str, daemon_name: str, counter_name: str,
                               sub_counter_name: str, labels: List[Tuple[str, str]]) -> Tuple[int, int]:
        data = self.get_latest_counter(
            daemon_type, daemon_name, counter_name, sub_counter_name, labels)[counter_name]
        if data:
            # https://github.com/python/mypy/issues/1178
            _, value, count = cast(Tuple[float, int, int], data)
            return value, count
        else:
            return 0, 0

    @API.expose
    @profile_method()
    def get_unlabeled_perf_counters(
        self,
        prio_limit: int = PRIO_USEFUL,
        services: Sequence[str] = (
            "mds",
            "mon",
            "osd",
            "rbd-mirror",
            "cephfs-mirror",
            "rgw",
            "tcmu-runner",
        ),
    ) -> Dict[str, dict]:
        """
        Return the perf counters currently known to this ceph-mgr
        instance, filtered by priority equal to or greater than `prio_limit`.

        The result is a map of string to dict, associating services
        (like "osd.123") with their counters.  The counter
        dict for each service maps counter paths to a counter
        info structure, which is the information from
        the schema, plus an additional "value" member with the latest
        value.
        """

        result = defaultdict(dict)  # type: Dict[str, dict]

        for server in self.list_servers():
            for service in cast(List[ServiceInfoT], server['services']):
                if service['type'] not in services:
                    continue

                schemas = self.get_unlabeled_perf_schema(service['type'], service['id'])
                if not schemas:
                    self.log.warning("No perf counter schema for {0}.{1}".format(
                        service['type'], service['id']
                    ))
                    continue

                # Value is returned in a potentially-multi-service format,
                # get just the service we're asking about
                svc_full_name = "{0}.{1}".format(
                    service['type'], service['id'])
                schema = schemas[svc_full_name]

                # Populate latest values
                for counter_path, counter_schema in schema.items():
                    # self.log.debug("{0}: {1}".format(
                    #     counter_path, json.dumps(counter_schema)
                    # ))
                    priority = counter_schema['priority']
                    assert isinstance(priority, int)
                    if priority < prio_limit:
                        continue

                    tp = counter_schema['type']
                    assert isinstance(tp, int)
                    counter_info = dict(counter_schema)
                    # Also populate count for the long running avgs
                    if tp & self.PERFCOUNTER_LONGRUNAVG:
                        v, c = self.get_unlabeled_counter_latest_avg(
                            service['type'],
                            service['id'],
                            counter_path
                        )
                        counter_info['value'], counter_info['count'] = v, c
                        result[svc_full_name][counter_path] = counter_info
                    else:
                        counter_info['value'] = self.get_unlabeled_counter_latest(
                            service['type'],
                            service['id'],
                            counter_path
                        )

                    result[svc_full_name][counter_path] = counter_info

        self.log.debug("returning {0} counter".format(len(result)))

        return result

    @API.expose
    @profile_method()
    def get_perf_counters(
        self,
        prio_limit: int = PRIO_USEFUL,
        services: Sequence[str] = (
            "mds",
            "mon",
            "osd",
            "rbd-mirror",
            "cephfs-mirror",
            "rgw",
            "tcmu-runner",
        ),
    ) -> Dict[str, dict]:
        """
        Return the perf counters currently known to this ceph-mgr
        instance, filtered by priority equal to or greater than `prio_limit`.
        The result is a map of string to dict, associating services
        (like "osd.123") with their counters.  The counter
        dict for each service maps counter paths to a counter
        info structure, which is the information from
        the schema, plus an additional "value" member with the latest
        value.

        The returned dictionary looks like:
        ```
        {
            "mon.a": {
                "AsyncMessenger::Worker": [
                    {
                        "labels": {
                            "id": "1"
                        },
                        "counters": {
                            "msgr_connection_ready_timeouts": {
                                "type": 10,
                                "priority": 5,
                                "units": 1,
                                "value": 0
                            },
                            "msgr_connection_idle_timeouts": {
                                "type": 10,
                                "priority": 5,
                                "units": 1,
                                "value": 0
                            }
                        }
                    }
                ]
            }
        }
        ```

        """

        result = defaultdict(dict)   # type: Dict[str, dict]

        for server in self.list_servers():
            for service in cast(List[ServiceInfoT], server['services']):
                if service['type'] not in services:
                    continue

                schemas = self.get_perf_schema(service['type'], service['id'])

                if not schemas:
                    self.log.warning("No perf counter schema for {0}.{1}".format(
                        service['type'], service['id']
                    ))
                    continue

                # Value is returned in a potentially-multi-service format,
                # get just the service we're asking about
                svc_full_name = "{0}.{1}".format(
                    service['type'], service['id'])
                labeled_schema = schemas[svc_full_name]

                for counter_name, sub_counters_list in labeled_schema.items():
                    result[svc_full_name][counter_name] = []
                    for sub_counter in sub_counters_list:
                        sub_counter_labels = []
                        sub_counter_info = dict(sub_counter)

                        for label_key, label_value in sub_counter["labels"].items():
                            sub_counter_labels.append((label_key, label_value))

                        for sub_counter_name, sub_counter_schema in sub_counter["counters"].items():
                            priority = sub_counter_schema['priority']
                            assert isinstance(priority, int)
                            if priority < prio_limit:
                                continue

                            tp = sub_counter_schema['type']
                            assert isinstance(tp, int)

                            # Also populate count for the long running avgs
                            if tp & self.PERFCOUNTER_LONGRUNAVG:
                                v, c = self.get_counter_latest_avg(
                                    service['type'],
                                    service['id'],
                                    counter_name,
                                    sub_counter_name,
                                    sub_counter_labels,
                                )
                                sub_counter_info['counters'][sub_counter_name]['value'] = v
                                sub_counter_info['counters'][sub_counter_name]['count'] = c

                            else:
                                sub_counter_info['counters'][sub_counter_name]['value'] = self.get_counter_latest(
                                    service['type'],
                                    service['id'],
                                    counter_name,
                                    sub_counter_name,
                                    sub_counter_labels
                                )

                        result[svc_full_name][counter_name].append(sub_counter_info)
        self.log.debug("returning {0} counter".format(len(result)))

        return result

    # 服务可用后登记地址，供管理器在信标中发布。
    @API.expose
    def set_uri(self, uri: str) -> None:
        """
        If the module exposes a service, then call this to publish the
        address once it is available.

        :return: a string
        """
        # 底层更新当前模块的地址，备用端需等管理器映射传递该信息。
        return self._ceph_set_uri(uri)

    # 按设备标识更新磨损程度，底层先改管理器状态再向监视器写设备元数据。
    @API.perm('w')
    @API.expose
    def set_device_wear_level(self, devid: str, wear_level: float) -> None:
        return self._ceph_set_device_wear_level(devid, wear_level)

    # 查询当前监视器连接状态，断连期间缓存的集群信息可能已经过时。
    @API.expose
    def have_mon_connection(self) -> bool:
        """
        Check whether this ceph-mgr daemon has an open connection
        to a monitor.  If it doesn't, then it's likely that the
        information we have about the cluster is out of date,
        and/or the monitor cluster is down.
        """

        return self._ceph_have_mon_connection()

    @API.perm('w')
    @API.expose
    def update_progress_event(self,
                              evid: str,
                              desc: str,
                              progress: float,
                              add_to_ceph_s: bool = False) -> None:
        return self._ceph_update_progress_event(evid, desc, progress, add_to_ceph_s)

    @API.perm('w')
    @API.expose
    def complete_progress_event(self, evid: str) -> None:
        return self._ceph_complete_progress_event(evid)

    @API.perm('w')
    @API.expose
    def clear_all_progress_events(self) -> None:
        return self._ceph_clear_all_progress_events()

    # 延迟建立模块共享的集群连接，关闭路径按客户端地址注销。
    @property
    def rados(self) -> rados.Rados:
        """
        A librados instance to be shared by any classes within
        this mgr module that want one.
        """
        # 已有对象时直接复用，此分支不重新检查连接状态。
        if self._rados:
            return self._rados

        # 沿用管理器的底层上下文创建客户端。
        ctx_capsule = self.get_context()
        self._rados = rados.Rados(context=ctx_capsule)
        # 连接成功后才能取得实际地址用于登记。
        self._rados.connect()
        # 追加客户端地址，供管理器跟踪活跃实例持有的连接。
        self._ceph_register_client(None, self._rados.get_addrs(), False)
        return self._rados

    # 为元数据服务命令提供已初始化但未挂载的文件系统客户端。
    @property
    def cephfs(self) -> cephfs.LibCephFS:
        """
        An (unmounted) cephfs instance to be shared by any classes within this
        mgr module that want one.
        """
        # 后续命令复用同一客户端。
        if self._cephfs:
            return self._cephfs

        # 基于模块共享的集群连接创建文件系统句柄。
        self._cephfs = cephfs.LibCephFS(rados_inst=self.rados)
        # 初始化命令所需的客户端状态，此处没有挂载文件系统。
        self._cephfs.init()
        return self._cephfs

    # 在加载阶段同步判断依赖是否满足，子类可返回不可运行的原因。
    @staticmethod
    def can_run() -> Tuple[bool, str]:
        """
        Implement this function to report whether the module's dependencies
        are met.  For example, if the module needs to import a particular
        dependency to work, then use a try/except around the import at
        file scope, and then report here if the import failed.

        This will be called in a blocking way from the C++ code, so do not
        do any I/O that could block in this function.

        :return a 2-tuple consisting of a boolean and explanatory string
        """

        # 基类默认没有额外依赖限制。
        return True, ""

    # 在同一活跃管理器内同步调用其他模块，参数与返回值都要能跨解释器序列化。
    @API.expose
    def remote(self, module_name: str, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """
        Invoke a method on another module.  All arguments, and the return
        value from the other module must be serializable.

        Limitation: Do not import any modules within the called method.
        Otherwise you will get an error in Python 2::

            RuntimeError('cannot unmarshal code objects in restricted execution mode',)



        :param module_name: Name of other module.  If module isn't loaded,
                            an ImportError exception is raised.
        :param method_name: Method name.  If it does not exist, a NameError
                            exception is raised.
        :param args: Argument tuple
        :param kwargs: Keyword argument dict
        :raises RuntimeError: **Any** error raised within the method is converted to a RuntimeError
        :raises ImportError: No such module
        """
        # 底层检查模块并序列化两组实参，释放调用端解释器锁后查找并执行目标方法。
        return self._ceph_dispatch_remote(module_name, method_name,
                                          args, kwargs)

    def add_osd_perf_query(self, query: Dict[str, Any]) -> Optional[int]:
        """
        Register an OSD perf query.  Argument is a
        dict of the query parameters, in this form:

        ::

           {
             'key_descriptor': [
               {'type': subkey_type, 'regex': regex_pattern},
               ...
             ],
             'performance_counter_descriptors': [
               list, of, descriptor, types
             ],
             'limit': {'order_by': performance_counter_type, 'max_count': n},
           }

        Valid subkey types:
           'client_id', 'client_address', 'pool_id', 'namespace', 'osd_id',
           'pg_id', 'object_name', 'snap_id'
        Valid performance counter types:
           'ops', 'write_ops', 'read_ops', 'bytes', 'write_bytes', 'read_bytes',
           'latency', 'write_latency', 'read_latency'

        :param object query: query
        :rtype: int (query id)
        """
        return self._ceph_add_osd_perf_query(query)

    @API.perm('w')
    @API.expose
    def remove_osd_perf_query(self, query_id: int) -> None:
        """
        Unregister an OSD perf query.

        :param int query_id: query ID
        """
        return self._ceph_remove_osd_perf_query(query_id)

    @API.expose
    def get_osd_perf_counters(self, query_id: int) -> Optional[Dict[str, List[PerfCounterT]]]:
        """
        Get stats collected for an OSD perf query.

        :param int query_id: query ID
        """
        return self._ceph_get_osd_perf_counters(query_id)

    def add_mds_perf_query(self, query: Dict[str, Any]) -> Optional[int]:
        """
        Register an MDS perf query.  Argument is a
        dict of the query parameters, in this form:

        ::

           {
             'key_descriptor': [
               {'type': subkey_type, 'regex': regex_pattern},
               ...
             ],
             'performance_counter_descriptors': [
               list, of, descriptor, types
             ],
           }

        NOTE: 'limit' and 'order_by' are not supported (yet).

        Valid subkey types:
           'mds_rank', 'client_id'
        Valid performance counter types:
           'cap_hit_metric'

        :param object query: query
        :rtype: int (query id)
        """
        return self._ceph_add_mds_perf_query(query)

    @API.perm('w')
    @API.expose
    def remove_mds_perf_query(self, query_id: int) -> None:
        """
        Unregister an MDS perf query.

        :param int query_id: query ID
        """
        return self._ceph_remove_mds_perf_query(query_id)

    @API.expose
    def reregister_mds_perf_queries(self) -> None:
        """
        Re-register MDS perf queries.
        """
        return self._ceph_reregister_mds_perf_queries()

    def get_mds_perf_counters(self, query_id: int) -> Optional[Dict[str, List[PerfCounterT]]]:
        """
        Get stats collected for an MDS perf query.

        :param int query_id: query ID
        """
        return self._ceph_get_mds_perf_counters(query_id)

    def get_daemon_health_metrics(self) -> Dict[str, List[Dict[str, Any]]]:
        """
        Get the list of health metrics per daemon. This includes SLOW_OPS health metrics
        in MON and OSD daemons, and PENDING_CREATING_PGS health metrics for OSDs.
        """
        return self._ceph_get_daemon_health_metrics()

    # 按当前会话权限和具体参数检查操作是否获准。
    def is_authorized(self, arguments: Dict[str, str]) -> bool:
        """
        Verifies that the current session caps permit executing the py service
        or current module with the provided arguments. This provides a generic
        way to allow modules to restrict by more fine-grained controls (e.g.
        pools).

        :param arguments: dict of key/value arguments to test
        """
        # 把池名等约束交给底层权限检查，调用方据布尔结果决定是否继续。
        return self._ceph_is_authorized(arguments)

    # 以当前管理器身份执行网关管理命令，可选择解析结构化输出。
    @API.expose
    def send_rgwadmin_command(self, args: List[str],
                              stdout_as_json: bool = True) -> Tuple[int, Union[str, dict], str]:
        try:
            # 使用当前配置文件、密钥环路径及管理器实体名构造参数。
            cmd = [
                'radosgw-admin',
                '-c', str(self.get_ceph_conf_path()),
                '-k', str(self.get_ceph_option('keyring')),
                '-n', f'mgr.{self.get_mgr_id()}',
            ] + args
            self.log.debug('Executing %s', str(cmd))
            # 分开收集两路输出，等待时间上限为十秒。
            result = subprocess.run(  # pylint: disable=subprocess-run-check
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=10,
            )
            # 先把正文与错误字节串解码成文本。
            stdout = result.stdout.decode('utf-8')
            stderr = result.stderr.decode('utf-8')
            # 非空正文默认按结构化数据解析，解析异常会在检查退出码前传播。
            if stdout and stdout_as_json:
                stdout = json.loads(stdout)
            # 普通非零退出仍以返回码和输出交给调用方。
            if result.returncode:
                self.log.debug('Error %s executing %s: %s', result.returncode, str(cmd), stderr)
            return result.returncode, stdout, stderr
        # 若子进程接口抛出执行错误，记录后保持异常向上传播。
        except subprocess.CalledProcessError as ex:
            self.log.exception('Error executing radosgw-admin %s: %s', str(ex.cmd), str(ex.output))
            raise
        # 超时直接重新抛出，调用方不会收到普通结果三元组。
        except subprocess.TimeoutExpired as ex:
            self.log.error('Timeout (10s) executing radosgw-admin %s', str(ex.cmd))
            raise
