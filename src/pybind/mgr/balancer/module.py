"""
Balance PG distribution across OSDs.
"""

import copy
import enum
import errno
import json
import math
import random
import time
from mgr_module import CommandResult, MgrModule, Option, OSDMap, CephReleases
from threading import Event
from typing import cast, Any, Dict, List, Optional, Sequence, Tuple, Union
from mgr_module import CRUSHMap
import datetime

from .cli import BalancerCLICommand

TIME_FORMAT = '%Y-%m-%d_%H:%M:%S'


# 把一份放置图与分别读取的 PG、池统计组合起来，供初始状态和模拟状态共用。
class MappingState:
    # 从图计算目标 up 集合，统计只提供负载及可参与评估的池。
    def __init__(self, osdmap, raw_pg_stats, raw_pool_stats, desc=''):
        # 描述标明当前集群、指定池或计划的哪个阶段。
        self.desc = desc
        # 保留原图对象供映射和试算，导出字典供按字段遍历。
        self.osdmap = osdmap
        self.osdmap_dump = self.osdmap.dump()
        # 从同一份图取得 CRUSH 拓扑，另存桶和兼容权重的展开数据。
        self.crush = osdmap.get_crush()
        self.crush_dump = self.crush.dump()
        # 保存两份原始统计，试算后沿用同一批负载以隔离映射变化的影响。
        self.raw_pg_stats = raw_pg_stats
        self.raw_pool_stats = raw_pool_stats
        # 按 PG 标识索引对象数和字节数，后续对每个放置位置重复取用。
        self.pg_stat = {
            i['pgid']: i['stat_sum'] for i in raw_pg_stats.get('pg_stats', [])
        }
        # OSDMap 的池清单与 PGMap 的统计可能在不同时间更新。
        osd_poolids = [p['pool'] for p in self.osdmap_dump.get('pools', [])]
        pg_poolids = [p['poolid'] for p in raw_pool_stats.get('pool_stats', [])]
        # 只为两边都有记录的池算映射，池存在仍不保证每个 PG 都已有统计。
        self.poolids = set(osd_poolids) & set(pg_poolids)
        # 全局索引用于比较两份图中相同 PG 的有序列表。
        self.pg_up = {}
        # 分池索引让评估按所选池累计各 OSD 的负载。
        self.pg_up_by_poolid = {}
        for poolid in self.poolids:
            # 按图推导期望放置位置，恢复期间实际提供服务的 acting 集合可能不同。
            self.pg_up_by_poolid[poolid] = osdmap.map_pool_pgs_up(poolid)
            # 保留每个 PG 对应的完整列表，包括位置顺序。
            for a, b in self.pg_up_by_poolid[poolid].items():
                self.pg_up[a] = b

    # 用基线中 up 列表有变化的 PG 比例估算本次试算的迁移范围。
    def calc_misplaced_from(self, other_ms):
        # 分母固定为旧图可评估的 PG 数，新图独有的 PG 不参与。
        num = len(other_ms.pg_up)
        misplaced = 0
        # 每个旧 PG 至多计一次，副本变化数量和数据大小都不加权。
        for pgid, before in other_ms.pg_up.items():
            # 顺序变化也算差异，缺失的新映射按空列表比较。
            if before != self.pg_up.get(pgid, []):
                misplaced += 1
        # 基线为空时没有可比较的放置，返回零避免除零。
        if num > 0:
            return float(misplaced) / float(num)
        return 0.0


# 命令参数按枚举解析，持久化和优化分派使用对应字符串。
class Mode(enum.Enum):
    # 未选择算法时优化返回 ENOEXEC。
    none = 'none'
    # 调整兼容权重集，按模拟后的分布评分筛选方案。
    crush_compat = 'crush-compat'
    # 用逐 PG 的位置替换改善各 OSD 的 PG 数分布。
    upmap = 'upmap'
    # 在池内重选主 OSD 以调节读负载。
    read = 'read'
    # 两种逐 PG 调整共用一个增量。
    upmap_read = 'upmap-read'


# 计划把计算候选变更与向 MON 下发命令分开。
class Plan(object):
    # 固定本轮的模式、图和池范围，供稍后手工执行或自动执行。
    def __init__(self, name, mode, osdmap, pools, osdmap_dump=None, use_cached_dump=False):
        # 手工计划以名称为键保存在当前模块内存中。
        self.name = name
        # 模式随计划保存，后续更改模块配置不会改写已有计划。
        self.mode = mode
        # 原图既是算法输入，也是创建增量的基准。
        self.osdmap = osdmap
        # 仅调用者确认缓存版本一致时复用，否则从基准图导出。
        self.osdmap_dump = osdmap_dump if use_cached_dump else osdmap.dump()
        # 池名列表为空表示不限制池范围。
        self.pools = pools
        # 按 OSD 编号保存要下发的 reweight 比例。
        self.osd_weights = {}
        # 兼容权重集使用 CRUSH 权重，执行时与 reweight 分开提交。
        self.compat_ws = {}
        # 创建本地图增量，算法往里写候选变更，此时尚未提交。
        self.inc = osdmap.new_incremental()
        # 优化入口再填入 PG 状态摘要，各算法沿用该次检查的结果。
        self.pg_status = {}

    def dump(self) -> str:
        return json.dumps(self.inc.dump(), indent=4, sort_keys=True)

    def show(self) -> str:
        return 'upmap plan'


# 需要重算映射的模式额外保留起始负载和放置状态。
class MsPlan(Plan):
    """
    Plan with a preloaded MappingState member.
    """

    # 用完整状态中的图建立计划，保证试算从这张图起步。
    def __init__(self, name: str, mode: str, ms: MappingState, pools: List[str]) -> None:
        super(MsPlan, self).__init__(name, mode, ms.osdmap, pools)
        # 多轮试算都与这一基线比较，避免把上轮模拟当成实际部署。
        self.initial = ms

    # 在图的副本上应用当前增量，得到可重新评分的模拟状态。
    def final_state(self) -> MappingState:
        # 将两类权重写回计划自己的增量，已有的逐 PG 调整也随图一起生效。
        self.inc.set_osd_reweights(self.osd_weights)
        self.inc.set_crush_compat_weight_set_weights(self.compat_ws)
        # 仅重新计算放置，沿用初始统计，未等待任何实际数据迁移。
        return MappingState(self.initial.osdmap.apply_incremental(self.inc),
                            self.initial.raw_pg_stats,
                            self.initial.raw_pool_stats,
                            'plan %s final' % self.name)

    def show(self) -> str:
        ls = []
        ls.append('# starting osdmap epoch %d' % self.initial.osdmap.get_epoch())
        ls.append('# starting crush version %d' %
                  self.initial.osdmap.get_crush_version())
        ls.append('# mode %s' % self.mode)
        if len(self.compat_ws) and \
           not CRUSHMap.have_default_choose_args(self.initial.crush_dump):
            ls.append('ceph osd crush weight-set create-compat')
        for osd, weight in self.compat_ws.items():
            ls.append('ceph osd crush weight-set reweight-compat %s %f' %
                      (osd, weight))
        for osd, weight in self.osd_weights.items():
            ls.append('ceph osd reweight osd.%d %f' % (osd, weight))
        incdump = self.inc.dump()
        for pgid in incdump.get('old_pg_upmap_items', []):
            ls.append('ceph osd rm-pg-upmap-items %s' % pgid)
        for item in incdump.get('new_pg_upmap_items', []):
            osdlist = []
            for m in item['mappings']:
                osdlist += [m['from'], m['to']]
            ls.append('ceph osd pg-upmap-items %s %s' %
                      (item['pgid'], ' '.join([str(a) for a in osdlist])))
        for item in incdump.get('new_pg_upmap_primaries', []):
            ls.append('ceph osd pg-upmap-primary %s %s' % (item['pgid'], item['primary_osd']))
        for item in incdump.get('old_pg_upmap_primaries', []):
            ls.append('ceph osd rm-pg-upmap-primary %s' % item['pgid'])
        return '\n'.join(ls)


# 汇集按池和 CRUSH 根统计的目标份额、负载及偏离程度。
class Eval:
    # 先建立空结果，若没有可评估的池就直接返回这份零分结果。
    def __init__(self, ms: MappingState):
        # 保留评分所对应的映射，便于区分原图和模拟图。
        self.ms = ms
        # 根名称对应规则中 take 指定的条目编号。
        self.root_ids: Dict[str, int] = {}        # root name -> id
        # 池编号用于索引映射，池名用于筛选范围和归集结果。
        self.pool_name: Dict[str, str] = {}       # pool id -> pool name
        self.pool_id: Dict[str, int] = {}         # pool name -> id
        # 一个池的规则可涉及多个根，同一根也能被多个池使用。
        self.pool_roots: Dict[str, List[str]] = {}      # pool name -> root name
        self.root_pools: Dict[str, List[str]] = {}      # root name -> pools
        # 每个根内按有效权重归一化，值为各 OSD 应承担的份额。
        self.target_by_root: Dict[str, Dict[int, float]] = {}  # root name -> target weight map
        # 按池保留每个 OSD 的 PG 位置数、对象数和字节数。
        self.count_by_pool: Dict[str, dict] = {}
        # 按根合并关联池的计数，包含没有分到 PG 的目标 OSD。
        self.count_by_root: Dict[str, dict] = {}
        # 各池分别以本池匹配到根的总量为分母。
        self.actual_by_pool: Dict[str, dict] = {}  # pool -> by_* -> actual weight map
        # 这里的外层键是根名，优化器按指标读取根内实际份额。
        self.actual_by_root: Dict[str, dict] = {}  # pool -> by_* -> actual weight map
        # 两组总量分别供池内、根内各项指标归一化。
        self.total_by_pool: Dict[str, dict] = {}   # pool -> by_* -> total
        self.total_by_root: Dict[str, dict] = {}   # root -> by_* -> total
        # 当前计算路径只填根级统计，池级统计表保留为空。
        self.stats_by_pool: Dict[str, dict] = {}   # pool -> by_* -> stddev or avg -> value
        self.stats_by_root: Dict[str, dict] = {}   # root -> by_* -> stddev or avg -> value

        # 分项评分来自根级统计，池级分数表在此路径不填充。
        self.score_by_pool: Dict[str, float] = {}
        self.score_by_root: Dict[str, Dict[str, float]] = {}

        # 总分越小表示所选指标下分布越均衡。
        self.score = 0.0

        # 池的读均衡指标来自图中的独立评分，不计入兼容权重总分。
        self.read_balance_score_by_pool: Dict[str, Dict[str, float]] = {}
        # 单列当前 acting 主副本的读均衡分数。
        self.read_balance_score_acting_by_pool: Dict[str, float] = {}

    def show(self, verbose: bool = False) -> str:
        if verbose:
            r = self.ms.desc + '\n'
            r += 'target_by_root %s\n' % self.target_by_root
            r += 'actual_by_pool %s\n' % self.actual_by_pool
            r += 'actual_by_root %s\n' % self.actual_by_root
            r += 'count_by_pool %s\n' % self.count_by_pool
            r += 'count_by_root %s\n' % self.count_by_root
            r += 'total_by_pool %s\n' % self.total_by_pool
            r += 'total_by_root %s\n' % self.total_by_root
            r += 'stats_by_root %s\n' % self.stats_by_root
            r += 'score_by_pool %s\n' % self.score_by_pool
            r += 'score_by_root %s\n' % self.score_by_root
            r += 'score %f (lower is better)\n' % self.score
            r += 'read_balance_score_by_pool %s\n' % self.read_balance_score_by_pool
        else:
            r = self.ms.desc + ' '
            r += 'score %f (lower is better)\n' % self.score
            r += 'read_balance_scores (lower is better) %s\n' % self.read_balance_score_acting_by_pool
        return r

    # 按目标份额折算各设备负载，使不同容量的设备可与同一均值比较。
    def calc_stats(self, count, target, total):
        # 目标设备数至少按一计算，避免空目标导致除零。
        num = max(len(target), 1)
        r: Dict[str, Dict[str, Union[int, float]]] = {}
        # 三个指标分开计算，不能直接相加不同单位的负载。
        for t in ('pgs', 'objects', 'bytes'):
            # 没有该项负载时各统计量归零，跳过相对偏差运算。
            if total[t] == 0:
                r[t] = {
                    'max': 0,
                    'min': 0,
                    'avg': 0,
                    'stddev': 0,
                    'sum_weight': 0,
                    'score': 0,
                }
                continue

            # 平均值以目标设备数为分母，空闲目标也占一个位置。
            avg = float(total[t]) / float(num)
            dev = 0.0

            # score is a measure of how uneven the data distribution is.
            # score lies between [0, 1), 0 means perfect distribution.
            score = 0.0
            sum_weight = 0.0

            # 逐设备将实际计数折算成等权设备上的等效负载。
            for k, v in count[t].items():
                # adjust/normalize by weight
                # 实际份额等于目标份额时，折算值恰好等于均值。
                if target[k]:
                    adjusted = float(v) / target[k] / float(num)
                else:
                    # 零目标不参与按比例放大。
                    adjusted = 0.0

                # Overweighted devices and their weights are factors to calculate reweight_urgency.
                # One 10% underfilled device with 5 2% overfilled devices, is arguably a better
                # situation than one 10% overfilled with 5 2% underfilled devices
                # 仅超额设备贡献惩罚，低于均值的设备仍参与方差计算。
                if adjusted > avg:
                    '''
                    F(x) = 2*phi(x) - 1, where phi(x) = cdf of standard normal distribution
                    x = (adjusted - avg)/avg.
                    Since, we're considering only over-weighted devices, x >= 0, and so phi(x) lies in [0.5, 1).
                    To bring range of F(x) in range [0, 1), we need to make the above modification.

                    In general, we need to use a function F(x), where x = (adjusted - avg)/avg
                    1. which is bounded between 0 and 1, so that ultimately reweight_urgency will also be bounded.
                    2. A larger value of x, should imply more urgency to reweight.
                    3. Also, the difference between F(x) when x is large, should be minimal.
                    4. The value of F(x) should get close to 1 (highest urgency to reweight) with steeply.

                    Could have used F(x) = (1 - e^(-x)). But that had slower convergence to 1, compared to the one currently in use.

                    cdf of standard normal distribution: https://stackoverflow.com/a/29273201
                    '''
                    # 用误差函数限制极大偏差的影响，再按目标份额加权。
                    score += target[k] * (math.erf(((adjusted - avg) / avg) / math.sqrt(2.0)))
                    sum_weight += target[k]
                # 累加的是折算值与均值之差的平方。
                dev += (avg - adjusted) * (avg - adjusted)
            # 单设备时把样本标准差的分母保底为一。
            stddev = math.sqrt(dev / float(max(num - 1, 1)))
            # 超额设备权重和不足一时保留加权和，不放大少数设备的影响。
            score = score / max(sum_weight, 1)
            # 极值取原始计数，标准差则来自按权重折算的负载。
            r[t] = {
                'max': max(count[t].values()),
                'min': min(count[t].values()),
                'avg': avg,
                'stddev': stddev,
                'sum_weight': sum_weight,
                'score': score,
            }
        return r


# 活动 mgr 在后台调用 serve，并通过同一模块实例分派手工命令。
class Module(MgrModule):
    # 绑定装饰器登记的命令表，供框架按前缀找到处理方法。
    CLICommand = BalancerCLICommand
    # 声明运行期选项，后台循环和各算法在使用时读取配置。
    MODULE_OPTIONS = [
        # 自动开关独立于模式，关闭后可手工创建和执行计划。
        Option(name='active',
               type='bool',
               default=True,
               desc='automatically balance PGs across cluster',
               runtime=True),
        # 每日窗口按 mgr 本地时间的四位时分比较。
        Option(name='begin_time',
               type='str',
               default='0000',
               desc='beginning time of day to automatically balance',
               long_desc='This is a time of day in the format HHMM.',
               runtime=True),
        # 结束时刻本身不在普通窗口内，起止相同则全天允许。
        Option(name='end_time',
               type='str',
               default='2359',
               desc='ending time of day to automatically balance',
               long_desc='This is a time of day in the format HHMM.',
               runtime=True),
        # 周日编号为零，起始日包含在窗口中。
        Option(name='begin_weekday',
               type='uint',
               default=0,
               min=0,
               max=6,
               desc='Restrict automatic balancing to this day of the week or later',
               long_desc='0 = Sunday, 1 = Monday, etc.',
               runtime=True),
        # 结束日是否包含取决于窗口是否跨周。
        Option(name='end_weekday',
               type='uint',
               default=0,
               min=0,
               max=6,
               desc='Restrict automatic balancing to days of the week earlier than this',
               long_desc='0 = Sunday, 1 = Monday, etc.',
               runtime=True),
        # 限制兼容权重试算次数，缩小步长后重试也消耗次数。
        Option(name='crush_compat_max_iterations',
               type='uint',
               default=25,
               min=1,
               max=250,
               desc='maximum number of iterations to attempt optimization',
               runtime=True),
        # 首项指导调权，所有选中的指标参与总分。
        Option(name='crush_compat_metrics',
               type='str',
               default='pgs,objects,bytes',
               desc='metrics with which to calculate OSD utilization',
               long_desc='Value is a list of one or more of "pgs", "objects", or "bytes", and indicates which metrics to use to balance utilization.',
               runtime=True),
        # 每步吸收目标权重差额的比例，过大可能引起过多 PG 变化。
        Option(name='crush_compat_step',
               type='float',
               default=.5,
               min=.001,
               max=.999,
               desc='aggressiveness of optimization',
               long_desc='.99 is very aggressive, .01 is less aggressive',
               runtime=True),
        # 当前分数不高于此值时跳过兼容权重优化。
        Option(name='min_score',
               type='float',
               default=0,
               desc='minimum score, below which no optimization is attempted',
               runtime=True),
        # 创建计划时读取算法名，默认使用逐 PG 的 upmap。
        Option(name='mode',
               desc='Balancer mode',
               default='upmap',
               enum_allowed=['none', 'crush-compat', 'upmap', 'read', 'upmap-read'],
               runtime=True),
        # 每轮结束后的等待秒数，开关命令或关闭通知可提前唤醒。
        Option(name='sleep_interval',
               type='secs',
               default=60,
               desc='how frequently to wake up and attempt optimization',
               runtime=True),
        # 同一轮的所有候选池共享调整次数上限。
        Option(name='upmap_max_optimizations',
               type='uint',
               default=10,
               desc='maximum upmap optimizations to make per attempt',
               runtime=True),
        # 偏差以 PG 数量计，不是相对百分比。
        Option(name='upmap_max_deviation',
               type='int',
               default=5,
               min=1,
               desc='deviation below which no optimization is attempted',
               long_desc='If the number of PGs are within this count then no optimization is attempted',
               runtime=True),
        # 以逗号分隔的池编号限制自动调节，空串放开限制。
        Option(name='pool_ids',
               type='str',
               default='',
               desc='pools which the automatic balancing will be limited to',
               runtime=True),
        Option(name='update_pg_upmap_activity',
               type='bool',
               default=False,
               desc='Updates pg_upmap activity stats to be used in `balancer status detail`',
               runtime=True)
    ]

    # 保存本实例最近读取或由开关命令更新的自动状态。
    active = False
    # 关闭模块时置假，循环在下一次检查时退出。
    run = True
    # 手工计划仅驻留内存，切换到另一 mgr 时不会从配置恢复。
    plans: Dict[str, Plan] = {}
    # 创建计划另读 mode 配置，不能用这个初始字段判断实际算法。
    mode = ''
    # 标记自动轮次仍在计算或执行，供关闭自动功能后的手工入口检查。
    optimizing = False
    # 记录本地开始时间和优化耗时，耗时不含下发阶段。
    last_optimize_started = ''
    last_optimize_duration = ''
    # 这里记录生成计划的结果，自动执行的返回值不会写入。
    optimize_result = ''
    # 未找到逐 PG 调整时置真，后续成功路径没有对应的复位操作。
    no_optimization_needed = False
    success_string = 'Optimization plan created successfully'
    in_progress_string = 'in progress'
    pg_upmap_items_added: List[Dict[str, Any]] = []
    pg_upmap_items_removed: List[Dict[str, Any]] = []
    pg_upmap_primaries_added: List[Dict[str, Any]] = []
    pg_upmap_primaries_removed: List[Dict[str, Any]] = []

    # 先接入 mgr 框架，再为本实例创建后台唤醒事件。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super(Module, self).__init__(*args, **kwargs)
        # 开关命令与关闭回调均可打断等待，事件本身不保护计划表。
        self.event = Event()

    @BalancerCLICommand.Read('balancer status')
    def show_status(self) -> Tuple[int, str, str]:
        """
        Show balancer status
        """
        s = {
            'plans': list(self.plans.keys()),
            'active': self.active,
            'last_optimize_started': self.last_optimize_started,
            'last_optimize_duration': self.last_optimize_duration,
            'optimize_result': self.optimize_result,
            'no_optimization_needed': self.no_optimization_needed,
            'mode': self.get_module_option('mode'),
        }
        return (0, json.dumps(s, indent=4, sort_keys=True), '')

    @BalancerCLICommand.Read('balancer status detail')
    def show_status_detail(self) -> Tuple[int, str, str]:
        """
        Show balancer status (detailed)
        """
        pg_upmap_activity = cast(bool, self.get_module_option('update_pg_upmap_activity'))
        if not pg_upmap_activity:
            msg = 'This command is disabled.\n' \
                  'To enable, run `ceph config set mgr mgr/balancer/update_pg_upmap_activity True`.\n'
            return 0, msg, ''
        s = {
            'plans': list(self.plans.keys()),
            'active': self.active,
            'last_optimize_started': self.last_optimize_started,
            'last_optimize_duration': self.last_optimize_duration,
            'optimize_result': self.optimize_result,
            'no_optimization_needed': self.no_optimization_needed,
            'mode': self.get_module_option('mode'),
            'pg_upmap_items_added': self.pg_upmap_items_added,
            'pg_upmap_items_removed': self.pg_upmap_items_removed,
            'pg_upmap_primaries_added': self.pg_upmap_primaries_added,
            'pg_upmap_primaries_removed': self.pg_upmap_primaries_removed
        }
        return (0, json.dumps(s, indent=4, sort_keys=True), '')

    # 切换算法前按所需映射特性核对最低兼容客户端版本。
    @BalancerCLICommand('balancer mode')
    def set_mode(self, mode: Mode) -> Tuple[int, str, str]:
        """
        Set balancer mode
        """
        # 以当前 OSDMap 声明的兼容下限为准。
        min_compat_client = self.get_osdmap().dump().get('require_min_compat_client', '')
        # 逐 PG 替换要求客户端能解释 Luminous 引入的映射。
        if mode == Mode.upmap:
            try:
                release = CephReleases[min_compat_client]
                # 版本过低时拒绝写配置，保留原模式。
                if release.value < CephReleases.luminous.value:
                    warn = ('min_compat_client "%s" '
                            '< "luminous", which is required for pg-upmap. '
                            'Try "ceph osd set-require-min-compat-client luminous" '
                            'before enabling this mode' % min_compat_client)
                    return (-errno.EPERM, '', warn)
            # 无法识别版本时同样返回 EPERM，避免假定支持该特性。
            except KeyError:
                self.log.error('Unable to apply mode {} due to unknown min_compat_client {}'.format(mode, min_compat_client))
                warn = ('Unable to apply mode {} due to unknown min_compat_client {}.'.format(mode, min_compat_client))
                return (-errno.EPERM, '', warn)
        # 兼容模式先用当前图和统计尝试初始化默认权重集。
        elif mode == Mode.crush_compat:
            ms = MappingState(self.get_osdmap(),
                              self.get("pg_stats"),
                              self.get("pool_stats"),
                              'initialize compat weight-set')
            # 初始化可能向 MON 发创建命令，返回空值不会阻止本次模式切换。
            self.get_compat_weight_set_weights(ms)  # ignore error
        # 两种读均衡模式都会使用主 OSD 覆盖，要求至少支持 Reef。
        elif (mode == Mode.read) or (mode == Mode.upmap_read):
            try:
                release = CephReleases[min_compat_client]
                if release.value < CephReleases.reef.value:
                    warn = ('min_compat_client "%s" '
                            '< "reef", which is required for pg-upmap-primary. '
                            'Try "ceph osd set-require-min-compat-client reef" '
                            'before enabling this mode' % min_compat_client)
                    return (-errno.EPERM, '', warn)
            # 未知版本无法证明客户端能解释主副本覆盖。
            except KeyError:
                self.log.error('Unable to apply mode {} due to unknown min_compat_client {}'.format(mode, min_compat_client))
                warn = ('Unable to apply mode {} due to unknown min_compat_client {}.'.format(mode, min_compat_client))
                return (-errno.EPERM, '', warn)
        # 通过检查后写入模式字符串，已有计划仍携带创建时的模式。
        self.set_module_option('mode', mode.value)
        return (0, '', '')

    # 开启自动调节并唤醒后台循环重新判断时间窗口。
    @BalancerCLICommand('balancer on')
    def on(self) -> Tuple[int, str, str]:
        """
        Enable automatic balancing
        """
        # 仅在本地状态关闭时写配置并同步本地标志。
        if not self.active:
            self.set_module_option('active', 'true')
            self.active = True
        # 重复开启也会唤醒等待中的循环。
        self.event.set()
        return (0, '', '')

    # 关闭后续自动轮次，已开始的优化和命令仍可继续。
    @BalancerCLICommand('balancer off')
    def off(self) -> Tuple[int, str, str]:
        """
        Disable automatic balancing
        """
        # 先写回配置，再让手工入口看到关闭状态。
        if self.active:
            self.set_module_option('active', 'false')
            self.active = False
        # 让等待中的后台线程提前重读开关。
        self.event.set()
        return (0, '', '')

    # 将自动调节范围解析成池名，同时清理已删除池的编号。
    @BalancerCLICommand.Read('balancer pool ls')
    def pool_ls(self) -> Tuple[int, str, str]:
        """
        List automatic balancing pools

        Note that empty list means all existing pools will be automatic balancing targets,
        which is the default behaviour of balancer.
        """
        pool_ids = cast(str, self.get_module_option('pool_ids'))
        # 空配置代表不限制范围，无须枚举所有池。
        if pool_ids == '':
            return (0, '', '')
        # 按当前图将持久化的编号转换成可能已更名的池名。
        pool_ids = [int(p) for p in pool_ids.split(',')]
        pool_name_by_id = dict((p['pool'], p['pool_name'])
                               for p in self.get_osdmap().dump().get('pools', []))
        should_prune = False
        final_ids: List[int] = []
        final_names = []
        # 同步收集仍有效的编号和名称，避免把旧名称套到新池上。
        for p in pool_ids:
            if p in pool_name_by_id:
                final_ids.append(p)
                final_names.append(pool_name_by_id[p])
            else:
                # 发现无效编号时记下需要回写，等整批筛选结束再更新。
                should_prune = True
        # 若所有编号都失效，回写空串会恢复默认的全池范围。
        if should_prune:  # some pools were gone, prune
            self.set_module_option('pool_ids', ','.join(str(p) for p in final_ids))
        return (0, json.dumps(sorted(final_names), indent=4, sort_keys=True), '')

    # 把指定池加入自动调节范围，首次添加会收窄默认范围。
    @BalancerCLICommand('balancer pool add')
    def pool_add(self, pools: Sequence[str]) -> Tuple[int, str, str]:
        """
        Enable automatic balancing for specific pools
        """
        raw_names = pools
        # 使用一次取到的图建立池名到编号的映射。
        pool_id_by_name = dict((p['pool_name'], p['pool'])
                               for p in self.get_osdmap().dump().get('pools', []))
        # 整批校验，任一名称缺失都不写入部分结果。
        invalid_names = [p for p in raw_names if p not in pool_id_by_name]
        if invalid_names:
            return (-errno.EINVAL, '', 'pool(s) %s not found' % invalid_names)
        # 用编号字符串去重，使池改名后仍能匹配。
        to_add = set(str(pool_id_by_name[p]) for p in raw_names if p in pool_id_by_name)
        pool_ids = cast(str, self.get_module_option('pool_ids'))
        # 空配置在集合并运算中从空集开始。
        existing = set(pool_ids.split(',') if pool_ids else [])
        final = to_add | existing
        # 写回新旧编号的并集，重复添加不会增加条目。
        self.set_module_option('pool_ids', ','.join(final))
        return (0, '', '')

    # 从显式范围中移除指定池，同时丢弃图中已经消失的池。
    @BalancerCLICommand('balancer pool rm')
    def pool_rm(self, pools: Sequence[str]) -> Tuple[int, str, str]:
        """
        Disable automatic balancing for specific pools
        """
        raw_names = pools
        existing = cast(str, self.get_module_option('pool_ids'))
        # 没有显式范围时直接成功，这条命令不能建立排除名单。
        if existing == '':  # for idempotence
            return (0, '', '')
        existing = existing.split(',')
        # 用同一张图核对存量编号并解析待删除的名称。
        osdmap = self.get_osdmap()
        pool_ids = [str(p['pool']) for p in osdmap.dump().get('pools', [])]
        pool_id_by_name = dict((p['pool_name'], p['pool']) for p in osdmap.dump().get('pools', []))
        # 先剔除失效编号，再忽略无法解析的删除请求。
        final = [p for p in existing if p in pool_ids]
        to_delete = [str(pool_id_by_name[p]) for p in raw_names if p in pool_id_by_name]
        # 删除最后一个编号会重新允许自动调节所有池。
        final = set(final) - set(to_delete)
        self.set_module_option('pool_ids', ','.join(final))
        return (0, '', '')

    # 根据可选名称选择评估输入，计划名优先于同名池。
    def _state_from_option(self, option: Optional[str] = None) -> Tuple[MappingState, List[str]]:
        pools = []
        # 无参数时读取当前图和两组统计，空池列表表示评估所有可用池。
        if option is None:
            ms = MappingState(self.get_osdmap(),
                              self.get("pg_stats"),
                              self.get("pool_stats"),
                              'current cluster')
        # 命中内存计划时沿用其创建时的池范围。
        elif option in self.plans:
            plan = self.plans.get(option)
            assert plan
            pools = plan.pools
            # 轻量计划没有保存原始 PG 统计，需要重新获取负载。
            if plan.mode == 'upmap':
                # Note that for upmap, to improve the efficiency,
                # we use a basic version of Plan without keeping the obvious
                # *redundant* MS member.
                # Hence ms might not be accurate here since we are basically
                # using an old snapshotted osdmap vs a fresh copy of pg_stats.
                # It should not be a big deal though..
                # 此分支直接用计划的基准图构造状态，没有在这里应用计划增量。
                ms = MappingState(plan.osdmap,
                                  self.get("pg_stats"),
                                  self.get("pool_stats"),
                                  f'plan "{plan.name}"')
            else:
                # 完整计划可以在原有负载下模拟应用候选变更。
                ms = cast(MsPlan, plan).final_state()
        else:
            # not a plan, does it look like a pool?
            # 未命中计划时再查当前池清单，避免把拼写错误当作全池评估。
            osdmap = self.get_osdmap()
            valid_pool_names = [p['pool_name'] for p in osdmap.dump().get('pools', [])]
            # 未知名称交由评估命令转换为 EINVAL。
            if option not in valid_pool_names:
                raise ValueError(f'option "{option}" not a plan or a pool')
            # 只收窄评分范围，映射状态仍从整张图构造。
            pools.append(option)
            ms = MappingState(osdmap,
                              self.get("pg_stats"),
                              self.get("pool_stats"),
                              f'pool "{option}"')
        return ms, pools

    @BalancerCLICommand.Read('balancer eval-verbose')
    def plan_eval_verbose(self, option: Optional[str] = None):
        """
        Evaluate data distribution for the current cluster or specific pool or specific
        plan (verbosely)
        """
        try:
            ms, pools = self._state_from_option(option)
            return (0, self.evaluate(ms, pools, verbose=True), '')
        except ValueError as e:
            return (-errno.EINVAL, '', str(e))

    @BalancerCLICommand.Read('balancer eval')
    def plan_eval_brief(self, option: Optional[str] = None):
        """
        Evaluate data distribution for the current cluster or specific pool or specific plan
        """
        try:
            ms, pools = self._state_from_option(option)
            return (0, self.evaluate(ms, pools, verbose=False), '')
        except ValueError as e:
            return (-errno.EINVAL, '', str(e))

    # 手工生成命名计划，成功后留待单独执行。
    @BalancerCLICommand.Read('balancer optimize')
    def plan_optimize(self, plan: str, pools: List[str] = []) -> Tuple[int, str, str]:
        """
        Run optimizer to create a new plan
        """
        # The GIL can be release by the active balancer, so disallow when active
        # 后台算法进入原生计算时可释放全局解释器锁，自动开启期间拒绝手工优化。
        if self.active:
            return (-errno.EINVAL, '', 'Balancer enabled, disable to optimize manually')
        # 关闭开关不代表当前轮次已退出，仍在收尾时要求稍后重试。
        if self.optimizing:
            return (-errno.EINVAL, '', 'Balancer finishing up....try again')
        # 校验池名和创建计划共用同一份图，避免两次查图得到不同池集合。
        osdmap = self.get_osdmap()
        valid_pool_names = [p['pool_name'] for p in osdmap.dump().get('pools', [])]
        invalid_pool_names = []
        # 收集所有无效名称，一次报告整批输入问题。
        for p in pools:
            if p not in valid_pool_names:
                invalid_pool_names.append(p)
        # 校验失败时尚未替换任何同名计划。
        if len(invalid_pool_names):
            return (-errno.EINVAL, '', 'pools %s not found' % invalid_pool_names)
        # 按当前模式准备计划和本轮需要的统计。
        plan_ = self.plan_create(plan, osdmap, pools)
        # 记录开始状态，单独测量优化阶段的耗时。
        self.last_optimize_started = time.asctime(time.localtime())
        self.optimize_result = self.in_progress_string
        start = time.time()
        # 这里只生成候选调整，执行入口另行下发。
        r, detail = self.optimize(plan_)
        end = time.time()
        self.last_optimize_duration = str(datetime.timedelta(seconds=(end - start)))
        # 只有成功才覆盖同名计划，失败保留旧计划供后续操作。
        if r == 0:
            # Add plan if an optimization was created
            self.optimize_result = self.success_string
            self.plans[plan] = plan_
        else:
            # 将失败原因同时留给状态查询和本次命令调用者。
            self.optimize_result = detail
        return (r, '', detail)

    @BalancerCLICommand.Read('balancer show')
    def plan_show(self, plan: str) -> Tuple[int, str, str]:
        """
        Show details of an optimization plan
        """
        plan_ = self.plans.get(plan)
        if not plan_:
            return (-errno.ENOENT, '', f'plan {plan} not found')
        return (0, plan_.show(), '')

    # 幂等丢弃命名计划，不撤销已发往 MON 的变更。
    @BalancerCLICommand('balancer rm')
    def plan_rm(self, plan: str) -> Tuple[int, str, str]:
        """
        Discard an optimization plan
        """
        # 名称不存在也视为已删除。
        if plan in self.plans:
            del self.plans[plan]
        return (0, '', '')

    # 清空本实例的手工计划表，自动轮次持有的局部计划不受影响。
    @BalancerCLICommand('balancer reset')
    def plan_reset(self) -> Tuple[int, str, str]:
        """
        Discard all optimization plans
        """
        self.plans = {}
        return (0, '', '')

    @BalancerCLICommand.Read('balancer dump')
    def plan_dump(self, plan: str) -> Tuple[int, str, str]:
        """
        Show an optimization plan
        """
        plan_ = self.plans.get(plan)
        if not plan_:
            return -errno.ENOENT, '', f'plan {plan} not found'
        else:
            return (0, plan_.dump(), '')

    @BalancerCLICommand.Read('balancer ls')
    def plan_ls(self) -> Tuple[int, str, str]:
        """
        List all plans
        """
        return (0, json.dumps([p for p in self.plans], indent=4, sort_keys=True), '')

    # 从内存取出手工计划并下发，正常返回后即消费该名称。
    @BalancerCLICommand.Read('balancer execute')
    def plan_execute(self, plan: str) -> Tuple[int, str, str]:
        """
        Execute an optimization plan
        """
        # The GIL can be release by the active balancer, so disallow when active
        # 自动开关和在途标志分别挡住新轮次与尚未收尾的旧轮次。
        if self.active:
            return (-errno.EINVAL, '', 'Balancer enabled, disable to execute a plan')
        if self.optimizing:
            return (-errno.EINVAL, '', 'Balancer finishing up....try again')
        # 只执行已保存的计划，不重新优化或核对创建时的图版本。
        plan_ = self.plans.get(plan)
        # 名称不存在时没有可下发的增量。
        if not plan_:
            return (-errno.ENOENT, '', f'plan {plan} not found')
        # 等待执行路径返回状态码和 MON 的错误说明。
        r, detail = self.execute(plan_)
        pg_upmap_activity = cast(bool, self.get_module_option('update_pg_upmap_activity'))
        if pg_upmap_activity:
            self.update_pg_upmap_activity(plan_)  # update pg activity in `balancer status detail`
        # 即使执行返回错误也删除计划，重试前需按当前状态重新生成。
        self.plan_rm(plan)
        return (r, '', detail)

    # 请求后台线程在当前轮次结束后退出。
    def shutdown(self) -> None:
        self.log.info('Stopping')
        # 先改变循环条件再唤醒，避免为关闭等待整个休眠周期。
        self.run = False
        self.event.set()

    # 自动调节须同时满足本地时分窗口和星期窗口。
    def time_permit(self) -> bool:
        # 从同一时刻提取两项，避免跨午夜时日期与时分不匹配。
        local_time = time.localtime()
        time_of_day = time.strftime('%H%M', local_time)
        # 把周一为零的编号转换为周日为零。
        weekday = (local_time.tm_wday + 1) % 7  # be compatible with C
        permit = False

        # 校验仅记日志，后续仍按原字符串比较。
        def check_time(time: str, option: str):
            # 长度异常时仍尝试解析小时和分钟。
            if len(time) != 4:
                self.log.error('invalid time for %s - expected HHMM format', option)
            try:
                # 借助时间构造器检查数值范围和数字格式。
                datetime.time(int(time[:2]), int(time[2:]))
            except ValueError as err:
                self.log.error('invalid time for %s - %s', option, err)

        # 每次检查都重新读取窗口两端，允许运行期调整。
        begin_time = cast(str, self.get_module_option('begin_time'))
        check_time(begin_time, 'begin_time')
        end_time = cast(str, self.get_module_option('end_time'))
        check_time(end_time, 'end_time')
        # 当日起止正常排序时包含起点、排除终点。
        if begin_time < end_time:
            permit = begin_time <= time_of_day < end_time
        # 相同起止值表示全天开放。
        elif begin_time == end_time:
            permit = True
        else:
            # 跨午夜时允许起点之后或终点之前的任一段。
            permit = time_of_day >= begin_time or time_of_day < end_time
        # 未到时段直接跳过本轮，无须再判断星期。
        if not permit:
            self.log.debug("should run between %s - %s, now %s, skipping",
                           begin_time, end_time, time_of_day)
            return False

        # 星期窗口独立于每天的时分窗口。
        begin_weekday = cast(int, self.get_module_option('begin_weekday'))
        end_weekday = cast(int, self.get_module_option('end_weekday'))
        # 不跨周时两端都包含，结束日也能调节。
        if begin_weekday < end_weekday:
            permit = begin_weekday <= weekday <= end_weekday
        # 起止日相同表示整周允许。
        elif begin_weekday == end_weekday:
            permit = True
        else:
            # 跨周时结束日被排除，与不跨周的比较不同。
            permit = weekday >= begin_weekday or weekday < end_weekday
        # 时分已满足但星期不符时仍须等待下轮。
        if not permit:
            self.log.debug("should run between weekday %d - %d, now %d, skipping",
                           begin_weekday, end_weekday, weekday)
            return False

        return True

    # 活动模块的常驻循环每轮重新取图，自动计划在本轮直接消费。
    def serve(self) -> None:
        self.log.info('Starting')
        # 关闭请求在循环边界生效，不会取消正在等待的 MON 命令。
        while self.run:
            # 每轮重读自动开关和本轮结束后的等待秒数。
            self.active = cast(bool, self.get_module_option('active'))
            sleep_interval = cast(float, self.get_module_option('sleep_interval'))
            self.log.debug('Waking up [%s, now %s]',
                           "active" if self.active else "inactive",
                           time.strftime(TIME_FORMAT, time.localtime()))
            # 关闭或窗口不符时跳过取图和优化，仍进入等待。
            if self.active and self.time_permit():
                self.log.debug('Running')
                # 计划名使用协调世界时，时间窗口判断则使用本地时间。
                name = 'auto_%s' % time.strftime(TIME_FORMAT, time.gmtime())
                # mgr 从 Objecter 当前持有的 OSDMap 复制本轮基准图。
                osdmap = self.get_osdmap()
                pool_ids = cast(str, self.get_module_option('pool_ids'))
                # 非空配置按整数编号匹配，空配置保留全池语义。
                if pool_ids:
                    allow = [int(p) for p in pool_ids.split(',')]
                else:
                    allow = []
                final: List[str] = []
                # 只有显式指定范围时才需要查图过滤编号。
                if allow:
                    pools = osdmap.dump().get('pools', [])
                    valid = [p['pool'] for p in pools]
                    # 取交集剔除已删除的池，发现变化才回写配置。
                    ids = set(allow) & set(valid)
                    if set(allow) - set(valid):  # some pools were gone, prune
                        self.set_module_option('pool_ids', ','.join(str(p) for p in ids))
                    # 以本轮图中的当前名称传给算法，交集为空时也会按全池处理。
                    pool_name_by_id = dict((p['pool'], p['pool_name']) for p in pools)
                    final = [pool_name_by_id[p] for p in ids if p in pool_name_by_id]
                # 自动计划只由当前轮次持有，不加入手工计划表。
                plan = self.plan_create(name, osdmap, final)
                # 建好计划后标记在途，直到执行和可选记录结束才清除。
                self.optimizing = True
                self.last_optimize_started = time.asctime(time.localtime())
                self.optimize_result = self.in_progress_string
                start = time.time()
                # 优化前再取 PG 状态做准入判断，耗时统计到优化返回为止。
                r, detail = self.optimize(plan)
                end = time.time()
                self.last_optimize_duration = str(datetime.timedelta(seconds=(end - start)))
                # 计划生成成功才进入下发阶段。
                if r == 0:
                    self.optimize_result = self.success_string
                    # 此处没有接收执行返回码，生成成功不能说明每条命令都成功。
                    self.execute(plan)
                else:
                    # 本轮未生成计划时保留原因，下轮重新读取状态再判断。
                    self.optimize_result = detail
                pg_upmap_activity = cast(bool, self.get_module_option('update_pg_upmap_activity'))
                if pg_upmap_activity:
                    self.update_pg_upmap_activity(plan)  # update pg activity in `balancer status detail`
                # 正常收尾后允许已关闭自动开关的手工入口继续。
                self.optimizing = False
            self.log.debug('Sleeping for %d', sleep_interval)
            # 等待超时或事件置位，期间无需持续轮询配置。
            self.event.wait(sleep_interval)
            # 清除本次唤醒信号，下一轮重新检查运行条件。
            self.event.clear()

    # 按模式选择轻量图计划或携带统计的完整计划。
    def plan_create(self, name: str, osdmap: OSDMap, pools: List[str]) -> Plan:
        # 固定本轮模式，避免优化阶段重新选择算法。
        mode = cast(str, self.get_module_option('mode'))
        if mode == 'upmap':
            # drop unnecessary MS member for upmap mode.
            # this way we could effectively eliminate the usage of a
            # complete pg_stats, which can become horribly inefficient
            # as pg_num grows..
            # the cache may already hold a newer osdmap
            # 纯 upmap 无须读均衡分数，可以用省略这些分数的图摘要。
            dump = self.get('osd_map')
            # 摘要与原生图分别取得，必须核对版本才能共用。
            use_cached_dump = dump.get('epoch') == osdmap.get_epoch()
            # 版本不符由计划构造器重新导出基准图。
            plan = Plan(name, mode, osdmap, pools, dump, use_cached_dump=use_cached_dump)
        else:
            # 其余模式同时获取 PG 和池统计，以便在同一批负载下试算。
            plan = MsPlan(name,
                          mode,
                          MappingState(osdmap,
                                       self.get("pg_stats"),
                                       self.get("pool_stats"),
                                       'plan %s initial' % name),
                          pools)
        return plan

    # 从规则覆盖的设备权重推导目标分布，再用各 PG 的 up 位置核算实际分布。
    def calc_eval(self, ms: MappingState, pools: List[str]) -> Eval:
        # 所有中间结果都归到这一次映射对应的评估对象。
        pe = Eval(ms)
        pool_rule = {}
        pool_info = {}
        # 先筛选池，后面只为入选池涉及的根分配计数表。
        for p in ms.osdmap_dump.get('pools', []):
            # 只有明确指定池名时才限制评估范围。
            if len(pools) and p['pool_name'] not in pools:
                continue
            # skip dead or not-yet-ready pools too
            # 图中存在但尚无池统计的条目无法从映射索引取数。
            if p['pool'] not in ms.poolids:
                continue
            # 建立双向索引，衔接按编号返回的规则查询和按名称组织的评分。
            pe.pool_name[p['pool']] = p['pool_name']
            pe.pool_id[p['pool_name']] = p['pool']
            # 记录规则编号，并为稍后反查出的根预留列表。
            pool_rule[p['pool_name']] = p['crush_rule']
            pe.pool_roots[p['pool_name']] = []
            # 保留池详情供读取放置参数和读均衡分数。
            pool_info[p['pool_name']] = p
        # 没有合格池时直接返回初始结果，零分也可能来自空样本。
        if len(pool_info) == 0:
            return pe
        self.log.debug('pool_name %s' % pe.pool_name)
        self.log.debug('pool_id %s' % pe.pool_id)
        self.log.debug('pools %s' % pools)
        self.log.debug('pool_rule %s' % pool_rule)

        # 只让 reweight 为正的 OSD 参与目标分布。
        osd_weight = {a['osd']: a['weight']
                      for a in ms.osdmap_dump.get('osds', []) if a['weight'] > 0}

        # get expected distributions by root
        # 临时表先累计绝对量，归一化后的份额另存到评估对象。
        actual_by_root: Dict[str, Dict[str, dict]] = {}
        # 从规则的 take 步骤提取根，可能包含按设备类别划分的子树。
        rootids = ms.crush.find_takes()
        roots = []
        for rootid in rootids:
            # 反查哪些池使用这个起点，再与评估范围求交。
            ls = ms.osdmap.get_pools_by_take(rootid)
            want = []
            # find out roots associating with pools we are passed in
            # 仅保留先前通过池名和统计检查的编号。
            for candidate in ls:
                if candidate in pe.pool_name:
                    want.append(candidate)
            # 没有入选池使用该根时不把它计入总分分母。
            if len(want) == 0:
                continue
            # 以可读根名组织结果，调权时仍需用原编号取根权重。
            root = ms.crush.get_item_name(rootid)
            pe.root_pools[root] = []
            # 双向登记池与根的关系，便于按池归属计数和按根调权。
            for poolid in want:
                pe.pool_roots[pe.pool_name[poolid]].append(root)
                pe.root_pools[root].append(pe.pool_name[poolid])
            pe.root_ids[root] = rootid
            roots.append(root)
            # 取得该子树内各叶设备的 CRUSH 权重。
            weight_map = ms.crush.get_take_weight_osd_map(rootid)
            # 乘上 OSDMap 中的 reweight，剔除任一权重非正的设备。
            adjusted_map = {
                osd: cw * osd_weight[osd]
                for osd, cw in weight_map.items() if osd in osd_weight and cw > 0
            }
            # 在每个根内单独求和，避免不同子树的容量相互影响。
            sum_w = sum(adjusted_map.values())
            # 非空目标必须有正总权重，空表不会进入后面的除法。
            assert len(adjusted_map) == 0 or sum_w > 0
            # 设备有效权重占根内总权重的比例就是目标份额。
            pe.target_by_root[root] = {osd: w / sum_w
                                       for osd, w in adjusted_map.items()}
            # 为三种负载单位分别建表。
            actual_by_root[root] = {
                'pgs': {},
                'objects': {},
                'bytes': {},
            }
            # 即使目标设备没有获得任何放置，也要以零负载参与偏差计算。
            for osd in pe.target_by_root[root]:
                actual_by_root[root]['pgs'][osd] = 0
                actual_by_root[root]['objects'][osd] = 0
                actual_by_root[root]['bytes'][osd] = 0
            # 根总量跨池累加，作为各指标实际份额的分母。
            pe.total_by_root[root] = {
                'pgs': 0,
                'objects': 0,
                'bytes': 0,
            }
        self.log.debug('pool_roots %s' % pe.pool_roots)
        self.log.debug('root_pools %s' % pe.root_pools)
        self.log.debug('target_by_root %s' % pe.target_by_root)

        # pool and root actual
        # 逐池遍历推导出的 up 列表，按放置位置累计负载。
        for pool, pi in pool_info.items():
            poolid = pi['pool']
            # 按池编号取得每个 PG 的目标 OSD 列表。
            pm = ms.pg_up_by_poolid[poolid]
            # 池总量只在找到归属根后增加。
            pgs = 0
            objects = 0
            bytes = 0
            # 池内分设备计数在匹配根之前更新。
            pgs_by_osd = {}
            objects_by_osd = {}
            bytes_by_osd = {}
            # 同一个 PG 在多个 OSD 上各贡献一次统计。
            for pgid, up in pm.items():
                for osd in [int(osd) for osd in up]:
                    # 跳过未能映射到真实设备的位置占位符。
                    if osd == CRUSHMap.ITEM_NONE:
                        continue
                    # 首次遇到设备时同时初始化三项计数。
                    if osd not in pgs_by_osd:
                        pgs_by_osd[osd] = 0
                        objects_by_osd[osd] = 0
                        bytes_by_osd[osd] = 0
                    # 每个位置计一个 PG 实例，并累加该 PG 的完整对象数和逻辑字节数。
                    pgs_by_osd[osd] += 1
                    objects_by_osd[osd] += ms.pg_stat[pgid]['num_objects']
                    bytes_by_osd[osd] += ms.pg_stat[pgid]['num_bytes']
                    # pick a root to associate this pg instance with.
                    # note that this is imprecise if the roots have
                    # overlapping children.
                    # FIXME: divide bytes by k for EC pools.
                    # 只在本池规则涉及的根中查找当前设备。
                    for root in pe.pool_roots[pool]:
                        # 不属于任何目标表的设备不会进入根统计或池总量。
                        if osd in pe.target_by_root[root]:
                            actual_by_root[root]['pgs'][osd] += 1
                            actual_by_root[root]['objects'][osd] += ms.pg_stat[pgid]['num_objects']
                            actual_by_root[root]['bytes'][osd] += ms.pg_stat[pgid]['num_bytes']
                            # 池总量和根总量使用同一批匹配成功的放置位置。
                            pgs += 1
                            objects += ms.pg_stat[pgid]['num_objects']
                            bytes += ms.pg_stat[pgid]['num_bytes']
                            # 根总量还会累计其他使用该根的池。
                            pe.total_by_root[root]['pgs'] += 1
                            pe.total_by_root[root]['objects'] += ms.pg_stat[pgid]['num_objects']
                            pe.total_by_root[root]['bytes'] += ms.pg_stat[pgid]['num_bytes']
                            # 命中首个根就停止，重叠子树不会重复记账。
                            break
            # 存下每个设备的原始计数，保留未匹配根的设备条目。
            pe.count_by_pool[pool] = {
                'pgs': {
                    k: v
                    for k, v in pgs_by_osd.items()
                },
                'objects': {
                    k: v
                    for k, v in objects_by_osd.items()
                },
                'bytes': {
                    k: v
                    for k, v in bytes_by_osd.items()
                },
            }
            # 按各自池总量折算设备份额，分母至少为一。
            pe.actual_by_pool[pool] = {
                'pgs': {
                    k: float(v) / float(max(pgs, 1))
                    for k, v in pgs_by_osd.items()
                },
                'objects': {
                    k: float(v) / float(max(objects, 1))
                    for k, v in objects_by_osd.items()
                },
                'bytes': {
                    k: float(v) / float(max(bytes, 1))
                    for k, v in bytes_by_osd.items()
                },
            }
            # 保存匹配到根的池级总量，区别于逻辑 PG 数或池容量。
            pe.total_by_pool[pool] = {
                'pgs': pgs,
                'objects': objects,
                'bytes': bytes,
            }
            try:
                # 从池详情单独读取主副本分布评分。
                read_balance_scores = pi['read_balance']
                pe.read_balance_score_acting_by_pool[pool] = read_balance_scores['score_acting']
                score_keys = ['score_type', 'score_acting', 'score_stable',
                              'optimal_score', 'raw_score_acting', 'raw_score_stable',
                              'primary_affinity_weighted', 'average_primary_affinity',
                              'average_primary_affinity_weighted', 'average_osd_load',
                              'most_loaded_osd', 'most_loaded_acting_osd']
                pe.read_balance_score_by_pool[pool] = {}
                # 只复制当前图实际提供的指标，允许不同评分类型的字段不同。
                for key in score_keys:
                    if key in read_balance_scores:
                        pe.read_balance_score_by_pool[pool][key] = read_balance_scores[key]
            # 缺少读均衡信息时保留前面已算出的数据分布。
            except KeyError:
                self.log.debug("Skipping pool '{}' since it does not have a read_balance_score, "
                               "likely because it is not replicated.".format(pool))

        # 按根汇总跨池计数，设备集合与根的目标表一致。
        for root in pe.total_by_root:
            # 保留绝对量供计算加权偏差。
            pe.count_by_root[root] = {
                'pgs': {
                    k: float(v)
                    for k, v in actual_by_root[root]['pgs'].items()
                },
                'objects': {
                    k: float(v)
                    for k, v in actual_by_root[root]['objects'].items()
                },
                'bytes': {
                    k: float(v)
                    for k, v in actual_by_root[root]['bytes'].items()
                },
            }
            # 各根独立归一化，零总量的指标对应全零份额。
            pe.actual_by_root[root] = {
                'pgs': {
                    k: float(v) / float(max(pe.total_by_root[root]['pgs'], 1))
                    for k, v in actual_by_root[root]['pgs'].items()
                },
                'objects': {
                    k: float(v) / float(max(pe.total_by_root[root]['objects'], 1))
                    for k, v in actual_by_root[root]['objects'].items()
                },
                'bytes': {
                    k: float(v) / float(max(pe.total_by_root[root]['bytes'], 1))
                    for k, v in actual_by_root[root]['bytes'].items()
                },
            }
        self.log.debug('actual_by_pool %s' % pe.actual_by_pool)
        self.log.debug('actual_by_root %s' % pe.actual_by_root)

        # average and stddev and score
        # 用每个根的计数、目标份额和总量计算各指标惩罚。
        pe.stats_by_root = {
            a: pe.calc_stats(
                b,
                pe.target_by_root[a],
                pe.total_by_root[a]
            ) for a, b in pe.count_by_root.items()
        }
        self.log.debug('stats_by_root %s' % pe.stats_by_root)

        # the scores are already normalized
        # 从统计中取出超额负载分数，供后续按配置合并。
        pe.score_by_root = {
            r: {
                'pgs': pe.stats_by_root[r]['pgs']['score'],
                'objects': pe.stats_by_root[r]['objects']['score'],
                'bytes': pe.stats_by_root[r]['bytes']['score'],
            } for r in pe.total_by_root.keys()
        }
        self.log.debug('score_by_root %s' % pe.score_by_root)

        # get the list of score metrics, comma separated
        # 逗号拆分得到参与评分的指标名，调权方向另取首项。
        metrics = cast(str, self.get_module_option('crush_compat_metrics')).split(',')

        # total score is just average of normalized stddevs
        pe.score = 0.0
        # 每个根等权累加命中配置的分项分数。
        for r, vs in pe.score_by_root.items():
            for k, v in vs.items():
                if k in metrics:
                    pe.score += v
        # 分母使用配置项数与根数的乘积，重复或未知项也占分母。
        pe.score /= len(metrics) * len(roots)
        return pe

    def evaluate(self, ms: MappingState, pools: List[str], verbose: bool = False) -> str:
        pe = self.calc_eval(ms, pools)
        return pe.show(verbose=verbose)

    # 从集群状态组合中识别至少一个因目的端过满而不能回填的 PG。
    def has_backfill_toofull(self, pg_status: Dict[str, Any]) -> bool:
        """Return True if any PGs are currently in the backfill_toofull state."""
        # 遍历按状态组合聚合的计数，缺少汇总时不触发例外。
        for s in pg_status.get('pgs_by_state', []):
            # 状态名可含多个标志，只有正计数的匹配项才算阻塞。
            if s.get('count', 0) > 0 and 'backfill_toofull' in s.get('state_name', ''):
                return True
        return False

    # 在生成调整前检查集群恢复状态，再按计划固定的模式选择算法。
    def optimize(self, plan: Plan) -> Tuple[int, str]:
        # 读取集群允许的错位比例，后面与对象错位比例比较。
        max_misplaced = cast(float, self.get_ceph_option('target_max_misplaced_ratio'))
        self.log.info('Optimize plan %s, mode %s, max misplaced %f' %
                      (plan.name, plan.mode, max_misplaced))

        # 从 mgr 的 PGMap 摘要取得本轮状态，独立于计划创建时的图。
        info = self.get('pg_status')
        # 未知和非活跃按 PG 统计，降级和错位按对象统计，缺项按零处理。
        unknown = info.get('unknown_pgs_ratio', 0.0)
        degraded = info.get('degraded_ratio', 0.0)
        inactive = info.get('inactive_pgs_ratio', 0.0)
        misplaced = info.get('misplaced_ratio', 0.0)
        # 保存同一次摘要供逐池筛选，避免各算法再次读取不同轮次的数据。
        plan.pg_status = info
        self.log.debug('unknown %f degraded %f inactive %f misplaced %g',
                       unknown, degraded, inactive, misplaced)

        # When a large number of OSDs fail (e.g. a shared block.db), OSDs in
        # the same CRUSH bucket can get an oversubscription of PGs and end up
        # stuck backfill_toofull, which leaves objects degraded/misplaced
        # indefinitely because backfill cannot make progress. The upmap
        # balancer optimizes the UP set (not the ACTING set), so it can move
        # PGs off the too-full OSDs and let recovery proceed. In that specific
        # situation, allow balancing to proceed even though PGs are degraded or
        # misplaced beyond the usual thresholds. Only the upmap modes can help
        # here, so leave the guards in place for the other modes.
        # 检查全局回填阻塞，未按计划指定的池限定范围。
        backfill_toofull = self.has_backfill_toofull(info)
        # 只有能改变 up 位置的两种模式可以放宽降级和错位检查。
        override_toofull = backfill_toofull and plan.mode in ('upmap', 'upmap-read')

        # 仍有未知 PG 时所有模式都须等待状态补全。
        if unknown > 0.0:
            detail = 'Some PGs (%f) are unknown; try again later' % unknown
            self.log.info(detail)
            return -errno.EAGAIN, detail
        # 通常先等待降级对象恢复，过满例外才允许继续。
        elif degraded > 0.0 and not override_toofull:
            detail = 'Some objects (%f) are degraded; try again later' % degraded
            self.log.info(detail)
            return -errno.EAGAIN, detail
        # 即使回填过满也不能越过非活跃 PG 检查。
        elif inactive > 0.0:
            detail = 'Some PGs (%f) are inactive; try again later' % inactive
            self.log.info(detail)
            return -errno.EAGAIN, detail
        # 达到上限即暂停，未触发例外时无需等到严格超限。
        elif misplaced >= max_misplaced and not override_toofull:
            detail = 'Too many objects (%f > %f) are misplaced; ' \
                     'try again later' % (misplaced, max_misplaced)
            self.log.info(detail)
            return -errno.EAGAIN, detail
        else:
            if override_toofull and (degraded > 0.0 or misplaced >= max_misplaced):
                self.log.info('Some PGs are backfill_toofull; balancing upmaps '
                              'despite degraded (%f) / misplaced (%f) objects '
                              'to help recovery make progress',
                              degraded, misplaced)
            # 单独的 upmap 只计算数据位置调整。
            if plan.mode == 'upmap':
                return self.do_upmap(plan)
            # 兼容权重试算依赖完整计划保存的起始映射。
            elif plan.mode == 'crush-compat':
                return self.do_crush_compat(cast(MsPlan, plan))
            # 纯读模式另有严格的逐池状态检查。
            elif plan.mode == 'read':
                return self.do_read_balancing(plan)
            # 组合模式先算位置再算主副本，第一步失败也尝试第二步。
            elif plan.mode == 'upmap-read':
                r_upmap, detail_upmap = self.do_upmap(plan)
                r_read, detail_read = self.do_read_balancing(plan)
                # 两步都失败才返回第一步的错误，任一步成功即接受计划。
                if (r_upmap < 0) and (r_read < 0):
                    return r_upmap, detail_upmap
                return 0, ''
            # 明确未选模式时提示先配置算法。
            elif plan.mode == 'none':
                detail = 'Please do "ceph balancer mode" to choose a valid mode first'
                self.log.info('Idle')
                return -errno.ENOEXEC, detail
            # 未识别的配置值与主动选择空模式使用不同的错误码。
            else:
                detail = 'Unrecognized mode %s' % plan.mode
                self.log.info(detail)
                return -errno.EINVAL, detail

    # 为可评估的池挑选主 OSD 调整，并将结果累计到计划增量。
    def do_read_balancing(self, plan: Plan) -> Tuple[int, str]:
        self.log.debug('do_read_balancing')
        # 读均衡依赖完整图导出中的池级读负载信息。
        osdmap_dump = plan.osdmap_dump
        msg = 'Unable to find further optimization, ' \
              'or distribution is already perfect'

        # 显式池列表仅限定候选池，下面的状态检查仍扫描整张图。
        if len(plan.pools):
            pools = plan.pools
        else:  # all
            # 无范围限制时展开当前图中的全部池名。
            pools = [str(i['pool_name']) for i in osdmap_dump.get('pools', [])]
        # 展开后仍为空表示没有可处理的池。
        if len(pools) == 0:
            detail = 'No pools available'
            self.log.info(detail)
            return -errno.ENOENT, detail
        self.log.debug('pools %s' % pools)

        # 先收集各类排除原因，再按请求范围生成候选列表。
        adjusted_pools = []
        # 组合模式与位置优化共用同一个增量对象。
        inc = plan.inc
        # 逐池累加原生算法的返回值，最后按总和判断是否生成调整。
        total_num_changes = 0
        pools_with_pg_merge = []
        crush_rule_by_pool_name = {}
        no_read_balance_info = []
        optimally_balanced_rep_pools = []
        rb_error_message = {}
        # 扫描图中所有池，按池编号关联之前保存的 PG 状态摘要。
        for p in osdmap_dump.get('pools', []):
            for pool_pg_status in plan.pg_status.get('pgs_by_pool_state', []):
                # 忽略其他池的状态，缺少匹配记录时不会在此拒绝。
                if pool_pg_status['pool_id'] != p['pool']:
                    continue
                for state in pool_pg_status['pg_state_counts']:
                    # 任一匹配状态不是严格的 active+clean 就结束整个读均衡步骤。
                    if state['state_name'] != 'active+clean':
                        msg = "Not all PGs are active+clean; try again later."
                        return -errno.EALREADY, msg
            # 当前 PG 数大于目标数表示仍有合并待完成。
            if p['pg_num'] > p['pg_num_target']:
                pools_with_pg_merge.append(p['pool_name'])
            # 用规则表的键判断请求的池是否仍存在。
            crush_rule_by_pool_name[p['pool_name']] = p['crush_rule']
            # 缺少读均衡信息的池不能参与主副本优化。
            if 'read_balance' not in p:
                no_read_balance_info.append(p['pool_name'])
            if 'read_balance' in p:
                # 优先保存评分错误，稍后仅跳过对应池。
                if 'error_message' in p['read_balance']:
                    rb_error_message[p['pool_name']] = p['read_balance']['error_message']
                # 只有提供最优参考值时才用归一化分数判定已达标。
                elif 'optimal_score' in p['read_balance']:
                    # the score is normalized against the best achievable one,
                    # so an optimally balanced pool scores 1
                    if p['read_balance']['score_acting'] <= 1.0:
                        optimally_balanced_rep_pools.append(p['pool_name'])
        # 只对请求范围内且通过各项检查的池调用原生算法。
        for pool in pools:
            # 跳过在基准图中找不到的池名。
            if pool not in crush_rule_by_pool_name:
                self.log.debug('pool %s does not exist' % pool)
                continue
            # 暂缓调整即将合并的 PG 的主副本。
            if pool in pools_with_pg_merge:
                self.log.debug('pool %s has pending PG(s) for merging, skipping for now' % pool)
                continue
            # 没有读负载信息时无法比较主副本分布。
            if pool in no_read_balance_info:
                self.log.debug('pool %s has no read_balance information, skipping' % pool)
                continue
            # 已达到最优参考值的池不再计算。
            if pool in optimally_balanced_rep_pools:
                self.log.debug('pool %s is already balanced, skipping' % pool)
                continue
            # 单池评分有误时记录原因，继续筛选其他池。
            if pool in rb_error_message:
                self.log.error(rb_error_message[pool])
                continue
            adjusted_pools.append(pool)
        pool_dump = osdmap_dump.get('pools', [])
        for pool in adjusted_pools:
            # 从同一份图按名称找回原生接口要求的数字编号。
            for p in pool_dump:
                if p['pool_name'] == pool:
                    pool_id = p['pool']
                    break
            # 原生层在临时图上计算主副本选择，把变更写入增量。
            num_changes = plan.osdmap.balance_primaries(pool_id, inc)
            # 返回值直接相加，原生层的负错误码也会影响总和。
            total_num_changes += num_changes
        # 只有总和为正才报告已准备读均衡调整。
        if total_num_changes > 0:
            self.log.info('prepared {} read changes'.format(total_num_changes))
        else:
            self.log.debug('prepared {} read changes'.format(total_num_changes))
            # 没有候选池也会走到这里，因此该标志不能证明所有池都已最优。
            self.no_optimization_needed = True
            return -errno.EALREADY, msg
        return 0, ''

    # 在共享次数限制内逐池计算 PG 位置替换。
    def do_upmap(self, plan: Plan) -> Tuple[int, str]:
        self.log.debug('do_upmap')
        # 本轮总次数与单个 OSD 的 PG 数偏差阈值是两个独立限制。
        max_optimizations = cast(float, self.get_module_option('upmap_max_optimizations'))
        max_deviation = cast(int, self.get_module_option('upmap_max_deviation'))
        osdmap_dump = plan.osdmap_dump

        # 指定范围时直接引用计划列表，后面的洗牌会改变其顺序。
        if len(plan.pools):
            pools = plan.pools
        else:  # all
            # 空范围展开为基准图上的所有池。
            pools = [str(i['pool_name']) for i in osdmap_dump.get('pools', [])]
        # 没有池可供计算时返回 ENOENT。
        if len(pools) == 0:
            detail = 'No pools available'
            self.log.info(detail)
            return -errno.ENOENT, detail
        # shuffle pool list so they all get equal (in)attention
        random.shuffle(pools)
        self.log.debug('pools %s' % pools)

        adjusted_pools = []
        # 各池变更写入同一增量，累计次数从零开始。
        inc = plan.inc
        total_did = 0
        # 剩余次数按实际返回的调整量扣减。
        left = max_optimizations
        # 记录正在缩减 PG 数的池，避免针对待合并的布局计算。
        pools_with_pg_merge = [p['pool_name'] for p in osdmap_dump.get('pools', [])
                               if p['pg_num'] > p['pg_num_target']]
        # 以池名索引本轮图中的规则，用于判断池是否存在。
        crush_rule_by_pool_name = dict((p['pool_name'], p['crush_rule'])
                                       for p in osdmap_dump.get('pools', []))
        for pool in pools:
            # 无法从基准图解析的池不进入候选列表。
            if pool not in crush_rule_by_pool_name:
                self.log.info('pool %s does not exist' % pool)
                continue
            # 有待合并 PG 的池留给以后轮次。
            if pool in pools_with_pg_merge:
                self.log.info('pool %s has pending PG(s) for merging, skipping for now' % pool)
                continue
            adjusted_pools.append(pool)
        # shuffle so all pools get equal (in)attention
        # 再次打乱合格池，避免固定由前几个池用尽调整次数。
        random.shuffle(adjusted_pools)
        pool_dump = osdmap_dump.get('pools', [])
        for pool in adjusted_pools:
            # 找出当前池编号，以便匹配按编号汇总的状态。
            for p in pool_dump:
                if p['pool_name'] == pool:
                    pool_id = p['pool']
                    break

            # note that here we deliberately exclude any scrubbing pgs too
            # since scrubbing activities have significant impacts on performance
            num_pg_active_clean = 0
            # 遍历本轮摘要，只取当前池严格处于干净活跃状态的数量。
            for p in plan.pg_status.get('pgs_by_pool_state', []):
                pgs_pool_id = p['pool_id']
                if pgs_pool_id != pool_id:
                    continue
                for s in p['pg_state_counts']:
                    # 额外带有清理等标志的状态不计入可用次数。
                    if s['state_name'] == 'active+clean':
                        num_pg_active_clean += s['count']
                        break
            # 状态计数只限制次数，传给原生算法的范围是池名而非具体 PG 清单。
            available = min(left, num_pg_active_clean)
            # 原生计算期间释放解释器锁，返回时增量已包含本池候选变更。
            did = plan.osdmap.calc_pg_upmaps(inc, max_deviation, available, [pool])
            # 按实际调整数累计并扣减，未用完的次数留给后续池。
            total_did += did
            left -= did
            # 用尽全局次数后停止遍历。
            if left <= 0:
                break
        # 至少有一次调整才算生成了可执行的位置计划。
        if total_did > 0:
            self.log.info('prepared %d/%d upmap changes' % (total_did, max_optimizations))
        else:
            self.log.debug('prepared %d/%d upmap changes' % (total_did, max_optimizations))
            # 全被过滤或次数为零也返回 EALREADY，不能据此断定分布完美。
            self.no_optimization_needed = True
            return -errno.EALREADY, 'Unable to find further optimization, ' \
                                    'or pool(s) pg_num is decreasing, ' \
                                    'or distribution is already perfect'
        return 0, ''

    # 在初始图上反复试算兼容权重，同时限制分布分数和变动范围。
    def do_crush_compat(self, plan: MsPlan) -> Tuple[int, str]:
        self.log.debug('do_crush_compat')
        # 迭代上限至少为一次，否则没有机会生成候选。
        max_iterations = cast(int, self.get_module_option('crush_compat_max_iterations'))
        if max_iterations < 1:
            return -errno.EINVAL, '"crush_compat_max_iterations" must be >= 1'
        # 步长是向计算权重靠近的比例，两个端点都不接受。
        step = cast(float, self.get_module_option('crush_compat_step'))
        if step <= 0 or step >= 1.0:
            return -errno.EINVAL, '"crush_compat_step" must be in (0, 1)'
        # 此处用同一配置限制模拟中 up 列表发生变化的 PG 比例。
        max_misplaced = cast(float, self.get_ceph_option('target_max_misplaced_ratio'))
        # 每个目标设备按二计算最低样本门槛。
        min_pg_per_osd = 2

        # 固定初始图和拓扑，之后每个候选都与这份基线比较。
        ms = plan.initial
        osdmap = ms.osdmap
        crush = osdmap.get_crush()
        # 先计算指定池的起始分数和各根目标份额。
        pe = self.calc_eval(ms, plan.pools)
        min_score_to_optimize = cast(float, self.get_module_option('min_score'))
        # 分数已低于或等于门槛就不再尝试调权。
        if pe.score <= min_score_to_optimize:
            # 零分与非零但达到配置门槛分别给出原因。
            if pe.score == 0:
                detail = 'Distribution is already perfect'
            else:
                detail = 'score %f <= min_score %f, will not optimize' \
                         % (pe.score, min_score_to_optimize)
            self.log.info(detail)
            return -errno.EALREADY, detail

        # get current osd reweights
        # 保存原始 reweight，后续用来识别退出设备和最终需要下发的差值。
        orig_osd_weight = {a['osd']: a['weight']
                           for a in ms.osdmap_dump.get('osds', [])}

        # get current compat weight-set weights
        # 读取兼容权重，缺失时该调用可能先向 MON 请求创建。
        orig_ws = self.get_compat_weight_set_weights(ms)
        # 没有可用权重时要求稍后重试，不能从空表开始试算。
        if not orig_ws:
            return -errno.EAGAIN, 'compat weight-set not available'
        # 排除编号为负的桶，只调整叶设备的权重。
        orig_ws = {a: b for a, b in orig_ws.items() if a >= 0}

        # Make sure roots don't overlap their devices.  If so, we
        # can't proceed.
        # 以参与本次评分的根为边界检查设备重叠。
        roots = list(pe.target_by_root.keys())
        self.log.debug('roots %s', roots)
        # 用已访问表记住设备归属，重复命中时再构造冲突清单。
        visited: Dict[int, str] = {}
        overlap: Dict[int, List[str]] = {}
        for root, wm in pe.target_by_root.items():
            # 同一设备若属于多个根，分别归一化将改写同一份权重。
            for osd in wm:
                if osd in visited:
                    # 首次冲突时补上原来的根，随后追加其余冲突根。
                    if osd not in overlap:
                        overlap[osd] = [visited[osd]]
                    overlap[osd].append(root)
                visited[osd] = root
        # 发现重叠就整轮拒绝，避免不同根互相覆盖调整。
        if len(overlap) > 0:
            detail = 'Some osds belong to multiple subtrees: %s' % \
                     overlap
            self.log.error(detail)
            return -errno.EOPNOTSUPP, detail

        # rebalance by pgs, objects, or bytes
        # 总分可综合多项，调整每台设备时只按首项确定偏差。
        metrics = cast(str, self.get_module_option('crush_compat_metrics')).split(',')
        key = metrics[0]  # balancing using the first score metric
        # 未知首项按 PG 数调权，这里不会改写评分配置。
        if key not in ['pgs', 'bytes', 'objects']:
            self.log.warning("Invalid crush_compat balancing key %s. Using 'pgs'." % key)
            key = 'pgs'

        # go
        # 分开保存已接受的两类权重和评分，便于拒绝候选后恢复。
        best_ws = copy.deepcopy(orig_ws)
        best_ow = copy.deepcopy(orig_osd_weight)
        best_pe = pe
        # 剩余次数限制整个搜索，坏步计数决定何时收缩步长。
        left = max_iterations
        bad_steps = 0
        # 候选表独立复制，试算时不能覆盖已接受的权重。
        next_ws = copy.deepcopy(best_ws)
        next_ow = copy.deepcopy(best_ow)
        # 每轮先遍历所有根，再统一重算放置和评分。
        while left > 0:
            # adjust
            self.log.debug('best_ws %s' % best_ws)
            # 随机排列本轮根的访问顺序。
            random.shuffle(roots)
            for root in roots:
                pools = best_pe.root_pools[root]
                # 按该根目标表中的设备数确定最低总量。
                osds = len(best_pe.target_by_root[root])
                min_pgs = osds * min_pg_per_osd
                # 比较的是首选指标的总量，选择对象或字节时也沿用同一数值门槛。
                if best_pe.total_by_root[root][key] < min_pgs:
                    self.log.debug('Skipping root %s (pools %s), total pgs %d '
                                   '< minimum %d (%d per osd)',
                                   root, pools,
                                   best_pe.total_by_root[root][key],
                                   min_pgs, min_pg_per_osd)
                    continue
                if left == max_iterations:
                    self.log.info('Balancing root %s (pools %s) by %s' %
                                  (root, pools, key))
                else:
                    self.log.debug('Balancing root %s (pools %s) by %s' %
                                   (root, pools, key))
                # 读取上次接受的目标份额和首选指标实际份额。
                target = best_pe.target_by_root[root]
                actual = best_pe.actual_by_root[root][key]
                # 按偏离目标的绝对值从大到小处理设备。
                queue = sorted(actual.keys(),
                               key=lambda osd: -abs(target[osd] - actual[osd]))
                for osd in queue:
                    # 原始 reweight 为零的设备不参与恢复权重。
                    if orig_osd_weight[osd] == 0:
                        self.log.debug('skipping out osd.%d', osd)
                    else:
                        # 正偏差表示负载不足，负偏差表示负载过量。
                        deviation = target[osd] - actual[osd]
                        # 已按绝对值排序，遇到零说明剩余设备也无偏差。
                        if deviation == 0:
                            break
                        self.log.debug('osd.%d deviation %f', osd, deviation)
                        # 兼容权重取上次接受值，reweight 始终取初始值。
                        weight = best_ws[osd]
                        ow = orig_osd_weight[osd]
                        # 有实际负载时按目标与实际份额之比反向修正权重。
                        if actual[osd] > 0:
                            calc_weight = target[osd] / actual[osd] * weight * ow
                        else:
                            # for newly created osds, reset calc_weight at target value
                            # this way weight-set will end up absorbing *step* of its
                            # target (final) value at the very beginning and slowly catch up later.
                            # note that if this turns out causing too many misplaced
                            # pgs, then we'll reduce step and retry
                            # 尚未分到负载时直接使用目标份额，避免除零。
                            calc_weight = target[osd]
                        # 只走向计算值的一部分，减小一次映射变化的幅度。
                        new_weight = weight * (1.0 - step) + calc_weight * step
                        self.log.debug('Reweight osd.%d %f -> %f', osd, weight,
                                       new_weight)
                        # 候选兼容权重还要等同根设备算完后统一归一化。
                        next_ws[osd] = new_weight
                        # 对尚有折扣的设备尝试把 reweight 恢复到一。
                        if ow < 1.0:
                            # 在按步长恢复和增加千分之五之间取较大值，最终不超过一。
                            new_ow = min(1.0, max(step + (1.0 - step) * ow,
                                                  ow + .005))
                            self.log.debug('Reweight osd.%d reweight %f -> %f',
                                           osd, ow, new_ow)
                            next_ow[osd] = new_ow

                # normalize weights under this root
                # 从初始拓扑读取根的权重，作为归一化后的目标总量。
                root_weight = crush.get_item_weight(pe.root_ids[root])
                # 只合计当前根目标表中的候选设备权重。
                root_sum = sum(b for a, b in next_ws.items()
                               if a in target.keys())
                # 两个总量均为正时才能安全计算缩放比例。
                if root_sum > 0 and root_weight > 0:
                    factor = root_sum / root_weight
                    self.log.debug('normalizing root %s %d, weight %f, '
                                   'ws sum %f, factor %f',
                                   root, pe.root_ids[root], root_weight,
                                   root_sum, factor)
                    # 同根设备等比例缩放，保持候选之间的相对大小。
                    for osd in actual.keys():
                        next_ws[osd] = next_ws[osd] / factor

            # recalc
            # 本轮只把候选兼容权重交给试算，候选 reweight 尚未写入计划。
            plan.compat_ws = copy.deepcopy(next_ws)
            # 对初始图应用计划增量，重新映射所有具备统计的池。
            next_ms = plan.final_state()
            # 评分仍限于指定池，变动比例则比较整份映射。
            next_pe = self.calc_eval(next_ms, plan.pools)
            # 始终与初始状态比较，防止只看到相邻两轮的差异。
            next_misplaced = next_ms.calc_misplaced_from(ms)
            self.log.debug('Step result score %f -> %f, misplacing %f',
                           best_pe.score, next_pe.score, next_misplaced)

            # 超出变动上限时拒绝本轮，恰好等于上限仍可进入评分判断。
            if next_misplaced > max_misplaced:
                # 已有较初始分数更低的方案就停止搜索，保留已有结果。
                if best_pe.score < pe.score:
                    self.log.debug('Step misplaced %f > max %f, stopping',
                                   next_misplaced, max_misplaced)
                    break
                # 尚无改善时将步长减半，从已接受的两份权重重新尝试。
                step /= 2.0
                next_ws = copy.deepcopy(best_ws)
                next_ow = copy.deepcopy(best_ow)
                self.log.debug('Step misplaced %f > max %f, reducing step to %f',
                               next_misplaced, max_misplaced, step)
            else:
                # 相对上次接受值恶化超过万分之一才记为坏步。
                if next_pe.score > best_pe.score * 1.0001:
                    bad_steps += 1
                    # 前四次坏步可随机保留候选继续尝试，但不更新已接受结果。
                    if bad_steps < 5 and random.randint(0, 100) < 70:
                        self.log.debug('Score got worse, taking another step')
                    else:
                        # 未命中继续条件时减半步长并恢复两份候选表。
                        step /= 2.0
                        next_ws = copy.deepcopy(best_ws)
                        next_ow = copy.deepcopy(best_ow)
                        self.log.debug('Score got worse, trying smaller step %f',
                                       step)
                else:
                    # 容差内的结果也会成为下轮基准，同时清零坏步计数。
                    bad_steps = 0
                    best_pe = next_pe
                    best_ws = copy.deepcopy(next_ws)
                    best_ow = copy.deepcopy(next_ow)
                    # 零分已无进一步改进空间，提前结束。
                    if best_pe.score == 0:
                        break
            # 未提前退出的每轮都消耗一次机会，包括被拒绝的候选。
            left -= 1

        # allow a small regression if we are phasing out osd weights
        fudge = 0.0
        # 只有同时调整 reweight 时才放宽最终分数要求。
        if best_ow != orig_osd_weight:
            fudge = .001

        # 默认要求严格改善，放宽时允许的绝对回退量小于千分之一。
        if best_pe.score < pe.score + fudge:
            self.log.info('Success, score %f -> %f', pe.score, best_pe.score)
            # 用已接受方案覆盖最后一次试算值，后者可能已被拒绝。
            plan.compat_ws = best_ws
            for osd, w in best_ow.items():
                # 仅把相对初始值有变化的 reweight 加入下发清单。
                if w != orig_osd_weight[osd]:
                    self.log.debug('osd.%d reweight %f', osd, w)
                    plan.osd_weights[osd] = w
            return 0, ''
        else:
            self.log.info('Failed to find further optimization, score %f',
                          pe.score)
            # 未达到接受条件时清空兼容权重并返回 EDOM，调用者不执行此计划。
            plan.compat_ws = {}
            return -errno.EDOM, 'Unable to find further optimization, ' \
                                'change balancer mode and retry might help'

    # 取得默认兼容权重集，必要时先请求创建并从 MON 重新读取。
    def get_compat_weight_set_weights(self, ms: MappingState):
        # 从起始 CRUSH 图检查默认选择参数是否存在。
        have_choose_args = CRUSHMap.have_default_choose_args(ms.crush_dump)
        if have_choose_args:
            # get number of buckets in choose_args
            # 用条目数与桶数比较，判断是否需要尝试补建。
            choose_args_len = len(CRUSHMap.get_default_choose_args(ms.crush_dump))
        # 缺少默认参数时短路，不访问尚未赋值的长度。
        if not have_choose_args or choose_args_len != len(ms.crush_dump['buckets']):
            # enable compat weight-set first
            self.log.debug('no choose_args or all buckets do not have weight-sets')
            self.log.debug('ceph osd crush weight-set create-compat')
            # 为创建请求单独准备完成事件，避免与后续读图应答混淆。
            result = CommandResult('')
            # 通过 mgr 的 MON 客户端异步发出兼容权重集创建命令。
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd crush weight-set create-compat',
                'format': 'json',
            }), '')
            # 等待回调写入返回码，成功后才读取更新后的图。
            r, outb, outs = result.wait()
            # 创建失败返回空值，由调用方决定是否中止本轮。
            if r != 0:
                self.log.error('Error creating compat weight-set')
                return

            # 原快照不会随命令应答更新，另发请求读取 CRUSH 图。
            result = CommandResult('')
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd crush dump',
                'format': 'json',
            }), '')
            # 等待第二条命令自己的结果，不能复用创建命令的输出。
            r, outb, outs = result.wait()
            # 读图失败也返回空值，不回滚已经创建的权重集。
            if r != 0:
                self.log.error('Error dumping crush map')
                return
            # 从命令输出解析新图，格式损坏时向上抛出运行时异常。
            try:
                crushmap = json.loads(outb)
            except json.JSONDecodeError:
                raise RuntimeError('unable to parse crush map')
        else:
            # 初始图已有数量匹配的选择参数时无需访问 MON。
            crushmap = ms.crush_dump

        # 只展开默认兼容参数，按子项编号汇总权重。
        raw = CRUSHMap.get_default_choose_args(crushmap)
        weight_set = {}
        # 每条选择参数先按桶编号找到对应的子项顺序。
        for b in raw:
            bucket = None
            for t in crushmap['buckets']:
                # 桶编号是关联键，不能直接用选择参数在数组中的位置。
                if t['id'] == b['bucket_id']:
                    bucket = t
                    break
            # 找不到桶就无法确定权重属于哪个子项。
            if not bucket:
                raise RuntimeError('could not find bucket %s' % b['bucket_id'])
            self.log.debug('bucket items %s' % bucket['items'])
            self.log.debug('weight set %s' % b['weight_set'][0])
            # 校验第一组位置权重与桶子项一一对应，避免错配。
            if len(bucket['items']) != len(b['weight_set'][0]):
                raise RuntimeError('weight-set size does not match bucket items')
            # 用同一下标把子项编号和权重配对，结果也可能包含子桶。
            for pos in range(len(bucket['items'])):
                weight_set[bucket['items'][pos]['id']] = b['weight_set'][0][pos]

        self.log.debug('weight_set weights %s' % weight_set)
        return weight_set

    def do_crush(self) -> None:
        self.log.info('do_crush (not yet implemented)')

    def do_osd_weight(self) -> None:
        self.log.info('do_osd_weight (not yet implemented)')

    # 将本地计划拆成独立 MON 命令，按发送顺序检查各自的应答。
    def execute(self, plan: Plan) -> Tuple[int, str]:
        self.log.info('Executing plan %s' % plan.name)

        # 保存每个异步请求的完成对象，允许多条命令同时在途。
        commands = []

        # compat weight-set
        # 只有调整兼容权重时才需要检查默认权重集。
        if len(plan.compat_ws):
            ms_plan = cast(MsPlan, plan)
            # 检查的是计划初始快照，准备阶段创建过权重集也可能再次请求创建。
            if not CRUSHMap.have_default_choose_args(ms_plan.initial.crush_dump):
                self.log.debug('ceph osd crush weight-set create-compat')
                result = CommandResult('')
                # 先单独提交创建命令，后续调权依赖它成功。
                self.send_command(result, 'mon', '', json.dumps({
                    'prefix': 'osd crush weight-set create-compat',
                    'format': 'json',
                }), '')
                # 同步等待这项前置条件，失败时尚未发出后续调权命令。
                r, outb, outs = result.wait()
                if r != 0:
                    self.log.error('Error creating compat weight-set')
                    # 将 MON 的错误码和说明交还调用方。
                    return r, outs

        # 逐设备提交兼容权重，每台设备独立接收应答。
        for osd, weight in plan.compat_ws.items():
            self.log.info('ceph osd crush weight-set reweight-compat osd.%d %f',
                          osd, weight)
            result = CommandResult('')
            # 以设备名和单元素权重数组指定要更新的兼容权重。
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd crush weight-set reweight-compat',
                'format': 'json',
                'item': 'osd.%d' % osd,
                'weight': [weight],
            }), '')
            # 先记录完成对象，等其他变更也发出后再检查。
            commands.append(result)

        # new_weight
        # 普通 reweight 支持按设备编号批量提交。
        reweightn = {}
        for osd, weight in plan.osd_weights.items():
            # 将比例乘以 65536 后截断为整数，以字符串编码定点权重。
            reweightn[str(osd)] = str(int(weight * float(0x10000)))
        # 没有变化的设备时省去整条批量命令。
        if len(reweightn):
            self.log.info('ceph osd reweightn %s', reweightn)
            result = CommandResult('')
            # 将编号到定点值的映射序列化为命令的权重参数。
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd reweightn',
                'format': 'json',
                'weights': json.dumps(reweightn),
            }), '')
            commands.append(result)

        # upmap
        # 从增量导出逐 PG 变更，下面按操作类别分开发送。
        incdump = plan.inc.dump()
        # 完整覆盖为每个 PG 提交一份有序目标设备列表。
        for item in incdump.get('new_pg_upmap', []):
            self.log.info('ceph osd pg-upmap %s mappings %s', item['pgid'],
                          item['osds'])
            # 即使标签相同，每条命令仍有独立的完成事件。
            result = CommandResult('foo')
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd pg-upmap',
                'format': 'json',
                'pgid': item['pgid'],
                'id': item['osds'],
            }), 'foo')
            commands.append(result)

        # 删除整组覆盖只需指定 PG，后续映射不再使用该完整列表。
        for pgid in incdump.get('old_pg_upmap', []):
            self.log.info('ceph osd rm-pg-upmap %s', pgid)
            result = CommandResult('foo')
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd rm-pg-upmap',
                'format': 'json',
                'pgid': pgid,
            }), 'foo')
            commands.append(result)

        # 局部替换按 PG 提交，单条命令可含多对源和目的设备。
        for item in incdump.get('new_pg_upmap_items', []):
            self.log.info('ceph osd pg-upmap-items %s mappings %s', item['pgid'],
                          item['mappings'])
            osdlist = []
            # 按源、目的的次序展平成 MON 要求的连续编号对。
            for m in item['mappings']:
                osdlist += [m['from'], m['to']]
            result = CommandResult('foo')
            # 将一组替换作为该 PG 的映射条目提交。
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd pg-upmap-items',
                'format': 'json',
                'pgid': item['pgid'],
                'id': osdlist,
            }), 'foo')
            commands.append(result)

        # 删除指定 PG 的局部替换规则，与删除完整覆盖属于不同命令。
        for pgid in incdump.get('old_pg_upmap_items', []):
            self.log.info('ceph osd rm-pg-upmap-items %s', pgid)
            result = CommandResult('foo')
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd rm-pg-upmap-items',
                'format': 'json',
                'pgid': pgid,
            }), 'foo')
            commands.append(result)

        # read
        # 此路径只遍历新增的主 OSD 覆盖，没有发送删除主覆盖的命令。
        for item in incdump.get('new_pg_upmap_primaries', []):
            self.log.info('ceph osd pg-upmap-primary %s primary_osd %s', item['pgid'],
                          item['primary_osd'])
            result = CommandResult('foo')
            # 读均衡为该 PG 指定单个主 OSD 编号。
            self.send_command(result, 'mon', '', json.dumps({
                'prefix': 'osd pg-upmap-primary',
                'format': 'json',
                'pgid': item['pgid'],
                'id': item['primary_osd'],
            }), 'foo')
            commands.append(result)

        # wait for commands
        self.log.debug('commands %s' % commands)
        # 各命令可能乱序完成，这里按入列顺序读取结果。
        for result in commands:
            # MON 应答后，原生层还会经过 Objecter 等待最新图的回调，再通知 Python。
            # 回调先写入返回码和输出再唤醒等待者，这里没有设置超时。
            r, outb, outs = result.wait()
            # 遇到首个非零结果便返回，不撤销已成功的请求，也不取消其余在途命令。
            if r != 0:
                # 其余完成对象仍由原生回调持有，返回后仍可收到应答。
                self.log.error('execute error: r = %d, detail = %s' % (r, outs))
                return r, outs
        self.log.debug('done')
        # 全部应答成功或命令列表为空即返回，未等待 PG 数据迁移完成。
        return 0, ''

    def gather_telemetry(self) -> Dict[str, Any]:
        return {
            'active': self.active,
            'mode': self.mode,
        }

    def update_pg_upmap_activity(self, plan: Plan) -> None:
        incdump = plan.inc.dump()

        # update pg_upmap_items
        self.pg_upmap_items_added = incdump.get('new_pg_upmap_items', [])
        self.pg_upmap_items_removed = incdump.get('old_pg_upmap_items', [])

        # update pg_upmap_primaries
        self.pg_upmap_primaries_added = incdump.get('new_pg_upmap_primaries', [])
        self.pg_upmap_primaries_removed = incdump.get('old_pg_upmap_primaries', [])

    def self_test(self) -> None:
        # turn balancer on
        self.on()

        # Get min-compat-client
        min_compat_client = self.get_osdmap().dump().get('require_min_compat_client', '')
        release = CephReleases[min_compat_client]

        # Check upmap mode warning
        r, _, warn = self.set_mode(Mode.upmap)
        if release.value < CephReleases.luminous.value:
            if r >= 0:
                raise RuntimeError('upmap mode did not properly warn about min_compat_client')
            if warn == '':
                raise RuntimeError('upmap mode warning is empty when it should not be.')

        # Check read mode warning
        r, _, warn = self.set_mode(Mode.read)
        if release.value < CephReleases.reef.value:
            if r >= 0:
                raise RuntimeError('read mode did not properly warn about min_compat_client')
            if warn == '':
                raise RuntimeError('read mode warning is empty when it should not be.')
        r, _, warn = self.set_mode(Mode.upmap_read)

        # Check upmap-read mode warning
        if release.value < CephReleases.reef.value:
            if r >= 0:
                raise RuntimeError('upmap-read mode did not properly warn about min_compat_client')
            if warn == '':
                raise RuntimeError('upmap-read mode warning is empty when it should not be.')

        # Check status
        r, status, _ = self.show_status()
        if r < 0:
            raise RuntimeError('Balancer status was unsuccessful')
        if status == '':
            raise RuntimeError('Balancer status was empty')

        # Turn off
        self.off()
