"""
Automatically scale pg_num based on how much data is stored in each pool.
"""

from collections import defaultdict
import json
import mgr_util
import threading
from typing import Any, Dict, NamedTuple, List, Optional, Set, Tuple, TYPE_CHECKING, Union
import uuid
from prettytable import PrettyTable
from mgr_module import HealthChecksT, CRUSHMap, MgrModule, Option, OSDMap

from .cli import PGAutoscalerCLICommand

"""
Some terminology is made up for the purposes of this module:

 - "raw pgs": pg count after applying replication, i.e. the real resource
              consumption of a pool.
 - "grow/shrink" - increase/decrease the pg_num in a pool
"""

# 实际轮询周期由 sleep_interval 控制，serve 没有读取这个常量。
INTERVAL = 5

if TYPE_CHECKING:
    import sys
    if sys.version_info >= (3, 8):
        from typing import Literal
    else:
        from typing_extensions import Literal

    PassT = Literal['first', 'second', 'third', 'fourth']

# 判断候选 PG 数是否只含一个置位，零也会通过这里的位运算。
def is_power_of_two(v: int) -> bool:
    return v >= 0 and (v & (v - 1)) == 0

# 为池选择二次幂档位，向下取档时允许从恰好命中的档位再降一级。
def nearest_power_of_two(n: float, direction: str = "nearest") -> int:
    """
    Direction is up, down, or nearest.
    If n is a power of two and down is specified, round to the power of two below n,
    else return n
    """
    # 先截去小数再检查是否命中档位，因此 8.5 向上取档也会返回 8。
    v = int(n)
    if is_power_of_two(v):
        # 命中时只有向下取档会减半，输入 1 时下档为 0。
        if direction == "down":
            return v >> 1 if v >= 1 else 0
        return v

    # 从减一后的最高置位向低位扩散，填满低位后加一得到上档。
    v -= 1
    v |= v >> 1
    v |= v >> 2
    v |= v >> 4
    v |= v >> 8
    v |= v >> 16

    # High bound power of two
    v += 1

    # Low bound power of tow
    # 下档是上档的一半，供整组比较两种分配的代价。
    x = v >> 1

    # 显式指定方向时无需比较距离。
    if direction == "up":
        return v
    elif direction == "down":
        return x
    # 最近档按原始浮点值比较，距上下档相等时取上档。
    return x if (v - n) > (n - x) else v


# 将池配置的相对权重换算为它在整棵子树中可占的容量比例。
def effective_target_ratio(target_ratio: float,
                           total_target_ratio: float,
                           total_target_bytes: int,
                           capacity: int) -> float:
    """
    Returns the target ratio after normalizing for ratios across pools and
    adjusting for capacity reserved by pools that have target_size_bytes set.
    """
    target_ratio = float(target_ratio)
    # 只在同根权重之和非零时归一化，未配置比例的池仍为零。
    if total_target_ratio:
        target_ratio = target_ratio / total_target_ratio

    # 预留量和容量都按原始字节计，任一为零时跳过折算。
    if total_target_bytes and capacity:
        # 预留量达到子树容量后，按比例分配的池不再分到预留外的空间。
        fraction_available = 1.0 - min(1.0, float(total_target_bytes) / capacity)
        target_ratio *= fraction_available

    return target_ratio


# 为一个池跟踪一段 PG 数变化，改目标时保留同一个远程事件编号。
class PgAdjustmentProgress(object):
    """
    Keeps the initial and target pg_num values
    """

    # 以本轮快照中的实际数量为起点，以新建议值为终点。
    def __init__(self, pool_id: int, pg_num: int, pg_num_target: int) -> None:
        # 用独立编号区分同一池先后创建的事件。
        self.ev_id = str(uuid.uuid4())
        # 用池编号关联后续快照，改名后仍可找到该池。
        self.pool_id = pool_id
        # 首次建档和中途改目标共用同一套进度基准。
        self.reset(pg_num, pg_num_target)

    # 重设两个端点，下一次上报从新起点计量。
    def reset(self, pg_num: int, pg_num_target: int) -> None:
        # 起点保持不变，供后续轮次计算已经走过的差值。
        self.pg_num = pg_num
        # 终点取本模块提交的目标，可能与随后读到的映射目标不同。
        self.pg_num_target = pg_num_target

    # 把本地计算的进度和调整方向交给 progress 模块。
    def update(self, module: MgrModule, progress: float) -> None:
        # 方向按事件端点确定，不随中间一次采样的波动改变。
        desc = 'increasing' if self.pg_num < self.pg_num_target else 'decreasing'
        # progress 启用时按编号创建或更新事件，并用池编号建立关联。
        module.remote('progress', 'update', self.ev_id,
                      ev_msg="PG autoscaler %s pool %d PGs from %d to %d" %
                      (desc, self.pool_id, self.pg_num, self.pg_num_target),
                      ev_progress=progress,
                      refs=[("pool", self.pool_id)])


# 同一 CRUSH 根下的池共享一份容量统计和四轮分配预算。
class CrushRootResourceStatus:
    # 每次计算状态都重新建账，跨轮保留的是本次计算内的剩余额度。
    def __init__(self) -> None:
        # 首次遇到该根时填入规则首个 take 指向的节点编号。
        self.root_id: int
        # 对根下的 OSD 去重，避免多个池重复计算同一设备。
        self.osds: Set[int] = set()
        # 展开所有规则后才确定设备数。
        self.osd_count: Optional[int] = None  # Number of OSDs
        # 累加各设备分给此根的原始 PG 份额，已计入副本或分片。
        self.pg_target = 0 # Ideal full-capacity PG count?
        # 按各池已有目标乘以 size 汇总，可能与实际 PG 数不同。
        self.pg_current = 0  # How many PGs already?
        # 从根预算开始逐轮扣除已分配的原始 PG 数。
        self.pg_left = 0
        # 按根内设备的物理容量汇总字节数，不按临时权重缩放。
        self.capacity: Optional[int] = None  # Total capacity of OSDs in subtree
        # 收集映射中的池编号，供统计根下池数。
        self.pool_ids: List[int] = []
        # 保留同根池名，以便在容量超额时指出受影响的池。
        self.pool_names: List[str] = []
        # 分母取映射中归属该根的全部池，先于后续缺统计的过滤。
        self.pool_count: Optional[int] = None
        # 已分配的池数用于计算后两轮还有多少池参与均分。
        self.pool_used = 0
        # 同根比例权重之和用于归一化各池的目标比例。
        self.total_target_ratio = 0.0
        # 仅累计未指定非零比例的池按冗余开销折算后的目标字节。
        self.total_target_bytes = 0  # including replication / EC overhead


# 保存一层分配决策，沿前驱可以还原每组是否升档。
class BacktrackNode(NamedTuple):
    # 相对全部向下取整方案累计多用的原始 PG 数。
    current_pg_sum: int # cummulative pgs added at current node
    # 当前方案的总绝对偏差，包含尚未处理组的下档偏差。
    total_cost: int #cummulative cost at current node
    # 当前累计增量减去此前驱值，就是本组升档消耗。
    prev_pg_sum: int #cummulative PGs added at previous node

# 只有同一根下这五项都相同的池才共用取整决策。
class GroupKey(NamedTuple):
    # 分组前算出的单池原始 PG 目标，尚未乘偏置。
    pg_target: int
    # 每个逻辑 PG 对应的副本数或纠删码分片数。
    size: int
    # 调整单池目标的倍率，实际取自池选项，可为小数。
    bias: int
    # 大容量池标志决定是否留到后两轮分配。
    bulk: bool
    # 只有 off 为假，warn 也参与候选值计算。
    autoscale: bool

# 将同类池合为一个决策单位，避免只让部分成员得到上档。
class PoolGroup:
    # Treat similar pools as a group to prefer fairness over greedy. All pools
    # with the same GroupKey get the same PGs, even if a subset of them
    # could be rounded up to have more
    # 先建立空组的候选值，加入成员时再按池数扩展。
    def __init__(self, pg_target: int, size: int, bias: float, autoscale: bool) -> None:
        # 按池名保留原映射记录，展开结果时还要读取各池上下限。
        self.pools: Dict[str, Dict[str, Any]] = {} #Group together pools with the same
        # (pg_target, replication size, bias, bulk, autoscale) so they can be rounded the same direction
        # 全组乘偏置后的原始 PG 目标总数。
        self.pg_target_total = 0
        # 全组都取下档时占用的基础预算。
        self.rd_down_total = 0
        # 全组都取上档时的占用，与下档之差就是升档增量。
        self.rd_up_total = 0
        # 所有成员取下档的绝对偏差之和。
        self.deviation_cost_down_total = 0
        # 升档时用此值替换全组原有的下档偏差。
        self.deviation_cost_up_total = 0
        # 先算单池档位，空组的总量此时仍为零。
        self.update(pg_target, size, bias, autoscale)

    # 目标改变时按原始 PG 数重算这一组的两个候选方案。
    def update(self, pg_target: int, size: int, bias: float, autoscale: bool) -> None:
        # 先应用偏置并截为整数，关闭自动调节的池也经过这一步。
        self.pg_target = int(pg_target * bias)
        # 除以副本或分片数，在逻辑 PG 数上选择二次幂。
        pg_target_per_replica = self.pg_target / size
        # 两档都乘回 size，才能与根预算使用相同单位。
        self.rd_down_val = nearest_power_of_two(pg_target_per_replica, "down") * size
        self.rd_up_val = nearest_power_of_two(pg_target_per_replica, "up") * size
        # 偏差按原始 PG 数的绝对差计，两个方向都不抵消其他池的误差。
        self.cost_down_val = abs(self.rd_down_val - self.pg_target)
        self.cost_up_val = abs(self.rd_up_val - self.pg_target)
        # 关闭自动调节时两个候选都固定为乘过偏置的目标，升档既不增量也不计罚。
        if not autoscale: # If autoscaler is not enabled then use current value without rounding
            self.rd_down_val = self.pg_target
            self.rd_up_val = self.pg_target
            self.cost_down_val = 0
            self.cost_up_val = 0

        # 末轮均分会改变已有组的目标，必须同步重算整组的占用与偏差。
        self.refresh_totals()

    # 每个成员采用同一方案，因此单池值乘成员数就是组总量。
    def refresh_totals(self) -> None:
        self.pg_target_total = self.pg_target * self.size()
        self.rd_down_total = self.rd_down_val * self.size()
        self.rd_up_total = self.rd_up_val * self.size()
        self.deviation_cost_down_total = self.cost_down_val * self.size()
        self.deviation_cost_up_total = self.cost_up_val * self.size()

    # 保存成员后立即更新总量，让后续分配按完整组计费。
    def add(self, pool_name: str, p: Dict[str, Any]) -> None:
        self.pools[pool_name] = p
        self.refresh_totals()

    # 这里返回组内池数，与池记录中表示冗余宽度的 size 含义不同。
    def size(self) -> int:
        return len(self.pools)

# 活动 Mgr 通过模块线程周期性计算目标，命令入口可独立变更调节策略。
class PgAutoscaler(MgrModule):
    # MgrModule 注册命令时从这里取得本模块装饰器收集的处理函数。
    CLICommand = PGAutoscalerCLICommand
    """
    PG autoscaler.
    """
    # 配置通知从 Ceph 原生选项读取这些值。
    NATIVE_OPTIONS = [
        # 每个 OSD 提供的原始 PG 预算，多个根共享时再平分。
        'mon_target_pg_per_osd',
        # 此上限随配置刷新，本模块计算根预算时使用的是目标值。
        'mon_max_pg_per_osd',
        # 未配置池级下限时，以默认建池 PG 数作为下限。
        'osd_pool_default_pg_num'
    ]

    # 模块配置由 Mgr 按选项名读取，首次循环前也会加载。
    MODULE_OPTIONS = [
        # 每轮工作结束后等待的秒数，关闭事件可以提前唤醒等待。
        Option(
            name='sleep_interval',
            type='secs',
            default=60),

        # 默认倍率同时用于缩容和未匹配特殊档位的扩容。
        Option(
            name='threshold',
            type='float',
            desc='scaling threshold',
            long_desc=('The factor by which the `NEW PG_NUM` must vary from the current'
                       '`PG_NUM` before being accepted. Cannot be less than 1.0'),
            default=3.0,
            min=1.0),
    ]

    # 初始化当前活动实例的退出信号和进度记录。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 先由基类接入 Mgr 提供的配置、命令和集群状态接口。
        super(PgAutoscaler, self).__init__(*args, **kwargs)
        # 关闭回调置位后，服务线程退出等待并在循环头停止。
        self._shutdown = threading.Event()
        # 以池编号保存本实例的事件，主备切换后新实例从空表开始。
        self._event: Dict[int, PgAdjustmentProgress] = {}

        # So much of what we do peeks at the osdmap that it's easiest
        # to just keep a copy of the pythonized version.
        # 本轮映射由 serve 用局部变量传递，后续计算没有从此字段取快照。
        self._osd_map = None
        # 这些赋值仅供类型检查，运行时属性来自配置通知。
        if TYPE_CHECKING:
            self.sleep_interval = 60
            self.mon_target_pg_per_osd = 0
            self.threshold = 3.0
            self.osd_pool_default_pg_num = 32

    # 启动和配置变更时逐项刷新属性，新的等待间隔在下次调用等待时取用。
    def config_notify(self) -> None:
        # 原生选项直接按 Ceph 配置名查值。
        for opt in self.NATIVE_OPTIONS:
            setattr(self,
                    opt,
                    self.get_ceph_option(opt))
            self.log.debug(' native option %s = %s', opt, getattr(self, opt))
        # 模块选项从本模块的配置空间按声明名读取。
        for opt in self.MODULE_OPTIONS:
            setattr(self,
                    opt['name'],
                    self.get_module_option(opt['name']))
            self.log.debug(' mgr option %s = %s',
                           opt['name'], getattr(self, opt['name']))

    @PGAutoscalerCLICommand.Read('osd pool autoscale-status')
    def _command_autoscale_status(self, format: str = 'plain') -> Tuple[int, str, str]:
        """
        report on pool pg_num sizing recommendation and intent
        """
        osdmap = self.get_osdmap()
        pools = self.get_osdmap_pools_by_name(osdmap)
        ps, root_map = self._get_pool_status(osdmap, pools)

        if format in ('json', 'json-pretty'):
            return 0, json.dumps(ps, indent=4, sort_keys=True), ''
        else:
            table = PrettyTable(['POOL', 'SIZE', 'TARGET SIZE',
                                 'RATE', 'RAW CAPACITY',
                                 'RATIO', 'FINAL RATIO', 'TARGET RATIO',
                                 'EFFECTIVE RATIO',
                                 'BIAS',
                                 'PG_NUM',
#                                 'IDEAL',
                                 'NEW PG_NUM', 'AUTOSCALE',
                                 'BULK'],
                                border=False)
            table.left_padding_width = 0
            table.right_padding_width = 2
            table.align['POOL'] = 'l'
            table.align['SIZE'] = 'r'
            table.align['TARGET SIZE'] = 'r'
            table.align['RATE'] = 'r'
            table.align['RAW CAPACITY'] = 'r'
            table.align['RATIO'] = 'r'
            table.align['FINAL RATIO'] = 'r'
            table.align['TARGET RATIO'] = 'r'
            table.align['EFFECTIVE RATIO'] = 'r'
            table.align['BIAS'] = 'r'
            table.align['PG_NUM'] = 'r'
#            table.align['IDEAL'] = 'r'
            table.align['NEW PG_NUM'] = 'r'
            table.align['AUTOSCALE'] = 'l'
            table.align['BULK'] = 'l'
            for p in ps:
                if p['would_adjust']:
                    final = str(p['pg_num_final'])
                else:
                    final = ''
                if p['target_bytes'] > 0:
                    ts = mgr_util.format_bytes(p['target_bytes'], 6)
                else:
                    ts = ''
                if p['target_ratio'] > 0.0:
                    tr = '%.4f' % p['target_ratio']
                else:
                    tr = ''
                if p['effective_target_ratio'] > 0.0:
                    etr = '%.4f' % p['effective_target_ratio']
                else:
                    etr = ''
                table.add_row([
                    p['pool_name'],
                    mgr_util.format_bytes(p['logical_used'], 6),
                    ts,
                    p['raw_used_rate'],
                    mgr_util.format_bytes(p['subtree_capacity'], 6),
                    '%.4f' % p['capacity_ratio'],
                    '%.4f' % p['final_ratio'],
                    tr,
                    etr,
                    p['bias'],
                    p['pg_num_target'],
#                    p['pg_num_ideal'],
                    final,
                    str(p['pg_autoscale_mode']),
                    str(p['bulk'])
                ])
            return 0, table.get_string(), ''

    # 兼容旧命令入口，将合法倍率写入模块配置。
    @PGAutoscalerCLICommand.Write("osd pool set threshold")
    def set_scaling_threshold(self, num: float) -> Tuple[int, str, str]:
        """
        set the autoscaler threshold
        A.K.A. the factor by which the new pg_num must vary
        from the existing pg_num before action is taken
        """
        # 小于一会让扩缩判据交叠，直接返回正数 22 且不写配置。
        if num < 1.0:
            return 22, "", "threshold cannot be set less than 1.0"
        # 此处写配置，服务循环使用的 threshold 属性由配置通知刷新。
        self.set_module_option("threshold", num)
        
        self.log.warning(f"'ceph osd pool set threshold {num}' is deprecated, "
                         f"use 'ceph config set mgr mgr/pg_autoscaler/threshold {num}' instead")
        return 0, "threshold updated", (
                  f"Deprecation warning: 'ceph osd pool set threshold {num}' is deprecated "
                  "and will be removed in a future release. "
                  f"Use 'ceph config set mgr mgr/pg_autoscaler/threshold {num}' instead."
        ) 
    # 从配置接口读取倍率，回显值不依赖当前轮次已经取出的阈值。
    @PGAutoscalerCLICommand.Read("osd pool get threshold")
    def get_scaling_threshold(self) -> Tuple[int, str, str]:
        """
        return the autoscaler threshold value
        A.K.A. the factor by which the new pg_num must vary
        from the existing pg_num before action is taken
        """
        return 0, str(self.get_module_option('threshold')), ''

    # 全局停用时结束本地跟踪的全部事件，不撤销已提交的 PG 目标。
    def complete_all_progress_events(self) -> None:
        # 复制键以便遍历时删除，键列表本身不能阻止服务线程同时修改事件表。
        for pool_id in list(self._event):
            ev = self._event[pool_id]
            # 先请求 progress 收尾，远程调用抛错时不会执行紧随其后的删除。
            self.remote('progress', 'complete', ev.ev_id)
            del self._event[pool_id]

    # 从 Mgr 获取字典形式的映射，可能与先前取得的 OSDMap 句柄版本不同。
    def get_osdmap_dump(self) -> Dict[str, Any]:
        return self.get('osd_map')

    # 从映射读取全局标志串，缺字段时按空串检查。
    def get_osdmap_flags(self) -> str:
        return self.get_osdmap_dump().get('flags', '')

    # 为指定版本建立池名索引，使池规则和随后查询的 CRUSH 图一致。
    def get_osdmap_pools_by_name(self, osdmap: OSDMap) -> Dict[str, Dict[str, Any]]:
        # the cache may already hold a newer osdmap
        dump = self.get_osdmap_dump()
        # 缓存版本不符时从传入的句柄重新导出，避免跨版本拼接池信息。
        if dump.get('epoch') != osdmap.get_epoch():
            dump = osdmap.dump()
        # 后续按名称发 MON 命令，事件跟踪仍使用记录内的数字编号。
        return {p['pool_name']: p for p in dump.get('pools', [])}

    # 读取映射要求的 OSD 发行版，缺失时空串会被版本检查挡住。
    def get_osdmap_require_osd_release(self) -> str:
        return self.get_osdmap_dump().get('require_osd_release', '')

    # 全局禁用标志优先于单池模式，独立读取可观察到轮内的变化。
    def has_noautoscale_flag(self) -> bool:
        if 'noautoscale' in self.get_osdmap_flags():
            return True
        else:
            return False

    # 禁止恢复期间，服务循环同时跳过目标调整和进度轮询。
    def has_norecover_flag(self) -> bool:
        if 'norecover' in self.get_osdmap_flags():
            return True
        else:
            return False

    # 这里只查询全局标志，不逐池核对模式或检查新池默认配置。
    @PGAutoscalerCLICommand.Write("osd pool get noautoscale")
    def get_noautoscale(self) -> Tuple[int, str, str]:
        """
        Get the noautoscale flag to see if all pools
        are setting the autoscaler on or off as well
        as newly created pools in the future.
        """
        if self.has_noautoscale_flag():
            return 0, "", "noautoscale is on"
        else:
            return 0, "", "noautoscale is off"

    # 解除全局暂停，使已有池重新按各自保存的模式参与调节。
    @PGAutoscalerCLICommand.Write("osd pool unset noautoscale")
    def unset_noautoscale(self) -> Tuple[int, str, str]:
        """
        Unset the noautoscale flag so all pools will
        go back to its previous mode. Newly created
        pools in the future will autoscaler on by default.
        """
        # 标志已清除时直接返回，也不会重写新池默认模式。
        if not self.has_noautoscale_flag():
            return 0, "", "noautoscale is already unset!"
        else:
            # 先请求 MON 把新池的全局默认模式设为 on。
            self.mon_command({
                'prefix': 'config set',
                'who': 'global',
                'name': 'osd_pool_default_pg_autoscale_mode',
                'value': 'on'
            })
            # 再单独清除映射标志，两条命令的返回码均未检查，可能只生效一项。
            self.mon_command({
                'prefix': 'osd unset',
                'key': 'noautoscale'
            })
            return 0, "", "noautoscale is unset, all pools now back to its previous mode"

    # 暂停全局调节，同时改变新池默认模式并结束本实例的跟踪事件。
    @PGAutoscalerCLICommand.Write("osd pool set noautoscale")
    def set_noautoscale(self) -> Tuple[int, str, str]:
        """
        set the noautoscale for all pools (including
        newly created pools in the future)
        and complete all on-going progress events
        regarding PG-autoscaling.
        """
        # 已有标志时提前返回，不会再次清理事件或补写默认配置。
        if self.has_noautoscale_flag():
            return 0, "", "noautoscale is already set!"
        else:
            # 新池默认值单独写入全局配置，已有池的模式保持原值。
            self.mon_command({
                'prefix': 'config set',
                'who': 'global',
                'name': 'osd_pool_default_pg_autoscale_mode',
                'value': 'off'
            })
            # 请求 MON 设置全局标志，服务循环要等读到该标志才会跳过工作。
            self.mon_command({
                'prefix': 'osd set',
                'key': 'noautoscale'
            })
            # 两次命令即使返回非零也会走到事件收尾，成功文本未核实实际状态。
            self.complete_all_progress_events()
            return 0, "", "noautoscale is set, all pools now have autoscale off"

    # 活动模块线程定期读取集群快照，按轮次提出目标并检查已有事件。
    def serve(self) -> None:
        # 首轮先取配置，保证预算、阈值和休眠时间都有运行时值。
        self.config_notify()
        # 未捕获的异常会传给 PyModuleRunner 并标记模块失败，循环本身不重试异常。
        # 关闭请求在轮次边界生效，不会中断执行中的 MON 命令。
        while not self._shutdown.is_set():
            # 任一暂停标志存在时都直接进入等待，此轮不刷新健康检查。
            if not self.has_noautoscale_flag() and not self.has_norecover_flag():
                # 取得当前映射的副本，随后的 MON 命令不会原地更新这个句柄。
                osdmap = self.get_osdmap()
                # 按句柄版本取池记录，供提出目标和检查进度两步共用。
                pools = self.get_osdmap_pools_by_name(osdmap)
                # 先计算建议并按模式提交，提交过程中可能新建或重设进度事件。
                self._maybe_adjust(osdmap, pools)
                # 这里仍使用提交前的池记录，旧实际值等于旧目标时新事件也可能立即结束。
                self._update_progress_events(osdmap, pools)
            # 从本轮结束起等待配置的秒数，退出信号已置位时立即返回。
            self._shutdown.wait(timeout=self.sleep_interval)

    # 唤醒服务线程退出循环，此处不逐个结束进度事件。
    def shutdown(self) -> None:
        self.log.info('Stopping pg_autoscaler')
        self._shutdown.set()

    # 按规则归集池与设备，并建立设备到所有相关根的反向索引。
    def identify_subtrees(self,
                          osdmap: OSDMap,
                          pools: Dict[str, Dict[str, Any]],
                          crush: CRUSHMap,
                          result: Dict[int, CrushRootResourceStatus],
                          roots: List[CrushRootResourceStatus],
                          osd_uses_by_root: Dict[int, Set[int]]) -> \
        Tuple[List[CrushRootResourceStatus],
              Dict[int, Set[int]]]:

        # We identify subtrees from osdmap

        # 每个池都参与根级统计，此时尚未按用量统计或调节模式过滤。
        for pool_name, pool in pools.items():
            # 用池的规则编号找到规则名，缺规则时下面的断言会中止计算。
            crush_rule = crush.get_rule_by_id(pool['crush_rule'])
            assert crush_rule is not None
            cr_name = crush_rule['rule_name']
            # get_rule_root 只返回首个 take 的节点，缺少该节点时无法归属预算。
            root_id = crush.get_rule_root(cr_name)
            assert root_id is not None
            # 展开根下的叶设备并去重，同根多个池不会重复占用设备份额。
            osds = set(crush.get_osds_under(root_id))
            # 反向记录不同根，稍后按每台设备涉及的根数分摊 PG 预算。
            for osd in osds:
                osd_uses_by_root[osd].add(root_id)
            s = None
            # 每个根仅创建一份状态，顺序列表和编号索引引用同一对象。
            if root_id not in result:
                s = CrushRootResourceStatus()
                roots.append(s)
                result[root_id] = s
                s.root_id = root_id
            s = result[root_id]
            # 合并设备集合，同时保留所有池的编号和名字。
            s.osds |= osds
            s.pool_ids.append(pool['pool'])
            s.pool_names.append(pool_name)
            # 已承诺的原始 PG 数按目标计，调整中的实际数量可能仍在追赶。
            s.pg_current += pool['pg_num_target'] * pool['size']
            target_ratio = pool['options'].get('target_size_ratio', 0.0)
            # 非零比例优先，避免同一池再按字节占用预留容量。
            if target_ratio:
                s.total_target_ratio += target_ratio
            else:
                target_bytes = pool['options'].get('target_size_bytes', 0)
                # 有字节目标时用池的冗余倍率换算成原始存储需求。
                if target_bytes:
                    s.total_target_bytes += target_bytes * osdmap.pool_raw_used_rate(pool['pool'])
        # 根编号索引已就地填充，返回的反向索引用于分摊共享设备。
        return roots, osd_uses_by_root

    # 从规则覆盖范围和设备统计分别计算每个根的 PG 预算与物理容量。
    def get_subtree_resource_status(self,
                                    osdmap: OSDMap,
                                    pools: Dict[str, Dict[str, Any]],
                                    crush: CRUSHMap) -> Dict[int, CrushRootResourceStatus]:
        """
        For each CRUSH subtree of interest (i.e. the roots under which
        we have pools), calculate the current resource usages and targets,
        such as how many PGs there are, vs. how many PGs we would
        like there to be.
        """
        # 以根编号查状态，另保留遍历列表和按设备去重的根集合。
        result: Dict[int, CrushRootResourceStatus] = {}
        roots: List[CrushRootResourceStatus] = []
        osd_uses_by_root: Dict[int, Set[int]] = defaultdict(set[int])
        # identify subtrees and roots
        # 先收齐所有池的归属，才能知道一台设备应给多少个根分配预算。
        roots, osd_uses_by_root = self.identify_subtrees(
            osdmap, pools, crush, result, roots, osd_uses_by_root
        )
        # finish subtrees
        # 从 PGMap 的设备统计取物理容量，与规则快照分开读取。
        all_stats = self.get('osd_stats')
        # 每个设备只分配一次目标额度，各根整除分摊后余数不再分配。
        for osd, root_ids in osd_uses_by_root.items():
            for root_id in root_ids:
                result[root_id].pg_target += self.mon_target_pg_per_osd // len(root_ids)
        # 按根初始化四轮共享的剩余预算和参与均分的池数。
        for s in roots:
            assert s.osds is not None
            s.osd_count = len(s.osds)
            # 从完整预算开始，已有目标由分配阶段逐池扣除，不能先减 pg_current。
            s.pg_left = s.pg_target
            s.pool_count = len(s.pool_ids)
            capacity = 0
            # 仅累加统计中属于本根的设备，共享设备在每个根中都计完整容量。
            for osd_stats in all_stats['osd_stats']:
                if osd_stats['osd'] in s.osds:
                    # Intentionally do not apply the OSD's reweight to
                    # this, because we want to calculate PG counts based
                    # on the physical storage available, not how it is
                    # reweighted right now.
                    # 将设备上报的 KiB 转换成字节，以便同池用量和目标比较。
                    capacity += osd_stats['kb'] * 1024

            # 未命中任何有效容量时保留零，后续跳过该根的池指标计算。
            s.capacity = capacity
            self.log.debug('root_id %s pools %s with %d osds, pg_target %d',
                           s.root_id,
                           s.pool_ids,
                           s.osd_count,
                           s.pg_target)
        return result

    # 把回溯得到的组级方案拆成单池结果，再施加池自己的上下限。
    def _append_result (
            self,
            pool_groups: List[PoolGroup],
            backtrack: List[BacktrackNode],
            final_ratios: List[float],
            pool_pg_targets: List[int],
            final_pool_pg_targets: List[int],
            pools: List[Dict[str, Any]],
            pg_total: Optional[int],
    ) -> None:
        """
        Calculate the final_pool_pg_target based on the backtracked optimal allocation
        """
        # 按求解时的组顺序读取回溯节点，组内各池先共用同一档位。
        for i, group in enumerate(pool_groups):
            for pool_name, p in group.pools.items():
                # 未配置下限时沿用默认建池 PG 数，上限缺失或为零则不封顶。
                min_pg = p.get('options', {}).get('pg_num_min', self.osd_pool_default_pg_num)
                max_pg = p.get('options', {}).get('pg_num_max')
                # 保留取整前每池的原始目标，供调用方与最终逻辑 PG 数区分。
                pool_pg_target = int(group.pg_target_total / group.size())
                # 相邻累计增量之差加回全组下档基数，还原这一组实际选中的原始 PG 数。
                final_pool_pg_target_total = backtrack[i].current_pg_sum - backtrack[i].prev_pg_sum + group.rd_down_total
                # 先均分给成员，再除以冗余宽度得到可写入池的逻辑 PG 数。
                final_pool_pg_target = final_pool_pg_target_total / group.size()
                final_pool_pg_target_per_replica = int(final_pool_pg_target / p['size'])
                # 下限抬高候选时同步回算原始占用，这一步可能令求解后的预算超支。
                if min_pg > final_pool_pg_target_per_replica:
                    final_pool_pg_target_per_replica = min_pg
                    final_pool_pg_target = min_pg * p['size']
                # 上限最后生效，单池限制可能使同组成员最终取值不同。
                if max_pg and max_pg < final_pool_pg_target_per_replica:
                    final_pool_pg_target_per_replica = max_pg
                    final_pool_pg_target = max_pg * p['size']
                self.log.info("{} final_pool_pg_target_per_replica {}".format(p['pool_name'], final_pool_pg_target_per_replica))

                # 占比以根的完整预算为分母，预算为零时用零避免除零。
                assert pg_total is not None
                final_ratio = final_pool_pg_target / pg_total if pg_total else 0.0
                # 四个列表按相同顺序追加，调用方用 zip 逐池扣减预算。
                final_ratios.append(final_ratio)
                pool_pg_targets.append(pool_pg_target)
                final_pool_pg_targets.append(final_pool_pg_target_per_replica)
                pools.append(p)
                self.log.info("Pool '{0}' using {1} of space, pg target {2} quantized to {3}".format(
                    pool_name,
                    final_ratio,
                    pool_pg_target,
                    final_pool_pg_target,
                ))
                if group.size() > 0:
                    self.log.info("{} pools share the same target_ratio and pg_target. Rounding them in the same direction".format(group.size()))
                # 只有 on 模式会断言限幅后的结果仍通过二次幂检查。
                if p['pg_autoscale_mode'] == 'on':
                    assert is_power_of_two(final_pool_pg_target_per_replica)

    # 在单个根的本轮预算内，选择使全组总偏差最小的升档组合。
    def _find_optimal_pg_distribution (
            self,
            root_map: Dict[int, CrushRootResourceStatus],
            root_id: int,
            base: int,
            cost: int,
            pool_groups: List[PoolGroup],
            backtrack: List[BacktrackNode]
    ) -> None:
        """
        Determine which pools to round up per root_id using knapsack problem dynamic programming.
        The cost associated with a rounding decision is the absolute difference
        between the target PG value and the rounded PG value: cost = abs(pg_target - rounded_pg).
        If multiple solutions have the same total cost, the solution with the higher cumulative PG count is selected.
        The time complexity of this problem is O(nlog2(budget)) where n = number of pools and budget = target_pg_num
        of the cluster.
        """
        # 先为所有组预留下档占用，剩余部分才可用于升档。
        pg_left = root_map[root_id].pg_left
        # 若下档已超支，保留全下档方案，外层扣账时再抑制本轮调整。
        budget =  pg_left - base
        assert pg_left is not None

        # 保存每组升级要追加的原始 PG 数，这与偏差代价是两种量。
        rd_up_cost_dict: List[Tuple[int, int]] = [] # list of (rd_up_cost, pool_index)
        # 组内成员一同升档，所以差值按组总量计算。
        for i in range(len(pool_groups)):
            rd_up_cost = pool_groups[i].rd_up_total - pool_groups[i].rd_down_total
            rd_up_cost_dict.append((rd_up_cost, i))
        # parent lets us reconstruct which pools were upgraded:
        # parent[new pg total] = (cummulative cost, current pg total)
        # 每层按累计增量索引，值记录最小总偏差和上一层的累计增量。
        parent: List[Dict[int, Tuple[int, int]]] = [defaultdict(lambda: (0, 0)) for _ in range(len(pool_groups)+1)]
        # 初态还没有组升档，代价已经含全部组的下档偏差。
        parent[0][0] = (cost, 0)
        # 逐组扩展上一层可达方案，同一组只能决定一次。
        for (rd_up_cost, pool_index) in rd_up_cost_dict:
            # 先复制不升档的路径，前驱增量与当前键相同。
            parent[pool_index+1] = {k: (v[0], k) for k, v in parent[pool_index].items()}
            # 只读上一层，避免把本层刚生成的方案重复用于同一组。
            for current_pg_sum, (cost, prev_pg_sum) in parent[pool_index].items():
                # 试探全组升档后累计要多占多少原始 PG。
                next_rd_up_cost = current_pg_sum + rd_up_cost
                # 从旧偏差中扣掉本组下档代价，再加上上档代价。
                next_rd_up_weight = cost - pool_groups[pool_index].deviation_cost_down_total + pool_groups[pool_index].deviation_cost_up_total
                # 增量恰好用尽预算也允许，超出的路径不进入下一层。
                if next_rd_up_cost <= budget:
                    # 相同增量只在偏差严格更小时改写前驱，平局沿用先存的路径。
                    if next_rd_up_cost not in parent[pool_index+1] or next_rd_up_weight < parent[pool_index+1][next_rd_up_cost][0]:
                        parent[pool_index+1][next_rd_up_cost] = (next_rd_up_weight, current_pg_sum)
        # Select solution with the smallest cost. With tiebreaker, choose solution that allocates the most total pgs
        opt = None
        # 在最后一层比较所有可达增量，先选偏差小的，再选用量大的。
        for current_pg_sum, (cost, prev_pg_sum) in parent[-1].items():
            if opt is None or cost < opt[1] or (cost == opt[1] and current_pg_sum > opt[0]):
                opt = BacktrackNode(current_pg_sum, cost, prev_pg_sum)
        # 即使没有可升档的组，初始零增量路径也能提供终点。
        assert opt is not None
        # 先保存最后一组的选择，再按前驱键逐层向前追溯。
        backtrack.append(opt)
        # 跳过只含初始状态的第零层，它不对应任何池组。
        for i in range(len(parent)-2, 0, -1):
            (current_pg_sum, cost, prev_pg_sum) = backtrack[-1]
            # 用后一层记录的前驱增量定位本层的偏差和更早的前驱。
            backtrack.append(BacktrackNode(prev_pg_sum, parent[i][prev_pg_sum][0], parent[i][prev_pg_sum][1]))
        # 反转后下标与输入组顺序一致，供展开函数按组求差。
        backtrack.reverse()

    # 在指定根上执行一轮分配，已选组从后续轮次的候选表移除。
    def _calculate_final_pool_pg_target(
            self,
            root_map: Dict[int, CrushRootResourceStatus],
            root_id: int,
            func_pass: 'PassT',
            pool_group: Dict[GroupKey, PoolGroup],
    ) -> Tuple[List[float], List[int], List[int], List[Dict[str, Any]]]:
        """
        Finds the optimal distribution of PGs among all pools for the current root_id.
        First pass (Non-autoscale pools): Subtract num_pg_target from the budget without rounding to a power of two
        for non-autoscale pools.
        Second pass (Non-bulk pools): Calculate the target PG for non-bulk pools based off
        capacity_ratio = max(acutal data, or target size).
        Third pass (Bulk pools): Calculate the target PG for pools with capacity_ratio > even_ratio where
        even_ratio = pg_left / # bulk pools
        Fourth pass (Remaining bulk pools): Distribute remaining PGs to even pools where final_ratio = 1 / (# pools remaining)
        """
        # 每轮独立求解，跨轮只共享根状态和仍待分配的组。
        backtrack: List[BacktrackNode] = []
        # (cummulative pgs added at pool i, cummulative cost at pool i,  cummulative pgs added at pool i-1)

        # 返回列依次保存根预算占比、原始目标、最终逻辑 PG 数和池记录。
        final_ratios: List[float]  = []
        pool_pg_targets: List[int]  = []
        final_pool_pg_targets: List[int]  = []
        pools: List[Dict[str, Any]] = []

        # 基数和偏差都从本轮所有入选组取下档的方案累加。
        base = 0
        cost = 0
        # 前几轮扣除后的余额决定本轮升档空间和大容量池的均分基准。
        pg_left = root_map[root_id].pg_left
        # 暂存待删除的键，避免在遍历字典期间改变其大小。
        victims = [] # GroupKey to remove

        self.log.debug("root {} starting {} pass. {} PG budget remaining".format(root_id, func_pass, pg_left))
        # 本根已无剩余组时返回四个空列表，避免后续用零个池均分。
        if not pool_group:
            return final_ratios, pool_pg_targets, final_pool_pg_targets, pools
        # 第一轮先为关闭调节的池记账，留下参与计算的 on 和 warn 池。
        if func_pass == 'first':
            non_autoscale_groups = []
            # first pass to deal with pools without autoscale enabled
            # subtracting the current pg_num_target regardless of
            # if it is a power of two
            # 按组检查模式，关闭调节的组无需区分是否带 bulk 标志。
            for group_key, group in pool_group.items():
                (pg_target, size, bias, bulk, autoscale) = group_key
                if not autoscale:
                    # 同组成员共享原始目标和宽度，每次更新都会重算整组候选值。
                    for pool_name, p in group.pools.items():
                        # 用已有目标乘宽度作为输入，update 内仍会应用该组偏置。
                        group.update(p['pg_num_target'] * size, size, bias, autoscale)
                    self.log.debug("updating group with target {} size {} bias {} bulk {} autoscale {}".format(p['pg_num_target'] * size, size, bias, bulk, autoscale))
                    # 固定组两档相同，基础占用已确定，偏差为零。
                    base += group.rd_down_total
                    cost += group.deviation_cost_down_total
                    # 已处理数量按成员数累计，不能只按组数递增。
                    root_map[root_id].pool_used += group.size()
                    non_autoscale_groups.append(group)
                    # 记录本轮已处理的组，防止下一轮再次占用预算。
                    victims.append(group_key)
            # 固定组也走统一求解路径，回溯时每组的升档增量为零。
            self._find_optimal_pg_distribution(root_map, root_id, base, cost, non_autoscale_groups, backtrack)
            # 展开时仍应用池级上下限，外层按展开后的数量扣账。
            self._append_result(non_autoscale_groups, backtrack, final_ratios, pool_pg_targets, final_pool_pg_targets, pools, root_map[root_id].pg_target)
        # 第二轮先满足未标记 bulk 的剩余池。
        elif func_pass == 'second':
            # second pass to deal with small pools (no bulk flag)
            # calculating final_pool_pg_target based on capacity ratio
            # we also keep track of bulk_pools to be used in second pass
            non_bulk_groups = []
            # 此时关闭调节的组已被移除，按 bulk 标志筛选即可。
            for group_key, group in pool_group.items():
                (pg_target, size, bias, bulk, autoscale) = group_key
                if not bulk:
                    # 累加下档占用和偏差，作为本轮可选升档的起点。
                    base += group.rd_down_total
                    cost += group.deviation_cost_down_total
                    # 已选成员从随后均分的池数中扣除。
                    root_map[root_id].pool_used += group.size()
                    non_bulk_groups.append(group)
                    victims.append(group_key)
            # 在第一轮剩下的预算内联合选择非 bulk 组的档位。
            self._find_optimal_pg_distribution(root_map, root_id, base, cost, non_bulk_groups, backtrack)
            # 转为逐池结果，让调用方在第三轮前扣除本轮用量。
            self._append_result(non_bulk_groups, backtrack, final_ratios, pool_pg_targets, final_pool_pg_targets, pools, root_map[root_id].pg_target)
        # 第三轮优先处理单池目标超过剩余均份的 bulk 组。
        elif func_pass == 'third':
            # third pass we calculate the final_pool_pg_target
            # for pools that have used_ratio > even_ratio
            # and we keep track of even pools to be used in third pass
            # 余额为零时不能计算需求占比，保留这些组给末轮处理。
            if pg_left == 0:
                return final_ratios, pool_pg_targets, final_pool_pg_targets, pools
            # 根下总池数减去已处理成员数，得到本轮均分的分母。
            pool_count = root_map[root_id].pool_count
            assert pool_count is not None
            # 存在待分配组时至少还应有一个未处理的池。
            assert pool_count > root_map[root_id].pool_used
            # 本轮所有组都与同一均份比较，遍历期间不随入选数量变化。
            even_ratio = 1 / (pool_count - root_map[root_id].pool_used)
            non_even_groups = []
            assert pg_left is not None
            # 按每池目标比较，避免成员多的组仅因合计量大而优先。
            for group_key, group in pool_group.items():
                (pg_target, size, bias, bulk, autoscale) = group_key
                # 这里以剩余 PG 数为分母，分子已乘偏置且尚未选档。
                used_ratio = group.pg_target_total / group.size() / pg_left
                # 严格超过均份才入选，恰好相等的组留到最后一轮。
                if used_ratio > even_ratio and bulk:
                    # 为超过均份的组累计下档基数和偏差。
                    base += group.rd_down_total
                    cost +=group.deviation_cost_down_total
                    # 将整组成员计入已处理数，末轮不再为其预留均份。
                    root_map[root_id].pool_used += group.size()
                    non_even_groups.append(group)
                    victims.append(group_key)
            # 对本轮入选的高需求组共同求解，未入选组暂不扣账。
            self._find_optimal_pg_distribution(root_map, root_id, base, cost, non_even_groups, backtrack)
            # 记录限幅后的各池目标，供计算末轮可用余额。
            self._append_result(non_even_groups, backtrack, final_ratios, pool_pg_targets, final_pool_pg_targets, pools, root_map[root_id].pg_target)
        else:
            # fourth pass all pools are even and are assigned the same final_pool_pg_target
            # 第四轮为剩余池均分余额，分母沿用根的池数减去前三轮已处理数。
            pool_count = root_map[root_id].pool_count
            assert pool_count is not None
            assert pool_count > root_map[root_id].pool_used
            # 先固定均分比例，随后更新已处理数量不会改变该比例。
            final_ratio = 1 / (pool_count - root_map[root_id].pool_used)
            # 所有剩余组从同一个单池份额起算。
            for (pg_target, size, bias, bulk, autoscale), group in pool_group.items():
                # 将剩余原始 PG 数按份额截为整数，覆盖原先按容量推算的目标。
                pg_target = int(final_ratio * root_map[root_id].pg_left)
                self.log.debug("updating group with target {} size {} bias {} bulk {} autoscale {}".format(pg_target, size, bias, bulk, autoscale))
                # 再按组应用偏置和冗余宽度，因此均分起点相同也可能得到不同档位。
                group.update(pg_target, size, bias, autoscale)
                # 用重算后的两档建立末轮基数和偏差。
                base += group.rd_down_total
                cost += group.deviation_cost_down_total
                root_map[root_id].pool_used += group.size()
            # 固定组顺序，使求解节点与随后展开的成员对应。
            remainder_groups = list(pool_group.values())
            # 在末轮余额内决定哪些组可以整体升档。
            self._find_optimal_pg_distribution(root_map, root_id, base, cost, remainder_groups, backtrack)
            # 同样执行逐池限幅，超支检查由外层统一处理。
            self._append_result(remainder_groups, backtrack, final_ratios, pool_pg_targets, final_pool_pg_targets, pools, root_map[root_id].pg_target)

        # 前三轮在求解结束后移除已选组，末轮无需为下一轮清表。
        for key in victims:
            del pool_group[key]
        return final_ratios, pool_pg_targets, final_pool_pg_targets, pools

    # 仅扩容时按建议的目标档位替换默认倍率。
    def get_dynamic_threshold(
            self,
            final_pg_num: int,
            default_threshold: float,
    ) -> float:
        # 建议为 512 或 1024 时，只要高于已有目标就通过倍率检查。
        if final_pg_num in (512, 1024):
            return 1.0
        # 建议为 2048 时必须严格超过已有目标的两倍。
        elif final_pg_num == 2048:
            return 2.0
        # 其他目标保留调用方本次计算取出的配置值。
        return default_threshold

    # 把实测用量和池配置换到同一原始容量口径，留给分组与健康检查复用。
    def _calculate_pool_metrics(
            self,
            osdmap: OSDMap,
            root_map: Dict[int, CrushRootResourceStatus],
            root_id: int,
            pool_id: int,
            pool_stats: Dict[int, Dict[str, int]],
            capacity: int,
            bulk: bool,
            p: Dict[str, Any],
            pool_metrics: Dict[str, Dict[str, Any]],
    ) -> None:
        # 按池类型取得从逻辑字节到含副本或纠删码开销的原始字节倍率。
        raw_used_rate = osdmap.pool_raw_used_rate(pool_id)
        target_bytes = 0
        # ratio takes precedence if both are set
        # 只有比例为零才采纳字节目标，原始配置仍留给冲突检查。
        if p['options'].get('target_size_ratio', 0.0) == 0.0:
            target_bytes = p['options'].get('target_size_bytes', 0)

        # What proportion of space are we using?
        # 从 df 取实际占用的原始字节，调用方已排除容量为零的根。
        actual_raw_used = pool_stats[pool_id]['bytes_used']
        # 单独保留实测比例，避免将尚未使用的预留空间算作实际用量。
        actual_capacity_ratio = float(actual_raw_used) / capacity
        # 按实测与预留中的较大者估算需求，防止字节目标低估现有数据。
        pool_raw_used = max(actual_raw_used, target_bytes * raw_used_rate)
        # 需求除以整棵子树的物理容量，得到按字节推算的份额。
        capacity_ratio = float(pool_raw_used) / capacity

        self.log.info("effective_target_ratio {0} {1} {2} {3}".format(
            p['options'].get('target_size_ratio', 0.0),
            root_map[root_id].total_target_ratio,
            root_map[root_id].total_target_bytes,
            capacity))

        # 同根比例先归一化，再扣除其他池按字节预留的容量份额。
        target_ratio = effective_target_ratio(p['options'].get('target_size_ratio', 0.0),
                                            root_map[root_id].total_target_ratio,
                                            root_map[root_id].total_target_bytes,
                                            int(capacity))
        # 指标按映射中的数字池编号保存，后续各轮无需重复读取统计。
        pool_id = p['pool']
        pool_metrics[pool_id] = {
            'target_bytes': target_bytes,
            'raw_used_rate': raw_used_rate,
            'actual_raw_used': actual_raw_used,
            'actual_capacity_ratio': actual_capacity_ratio,
            'pool_raw_used': pool_raw_used,
            'capacity_ratio': capacity_ratio,
            # 这里保存已折算比例，原始配置比例仍从池选项读取。
            'target_ratio': target_ratio,
            'bulk': bulk,
        }

    # 逐根扣减本轮分配结果，比较变更倍率并把建议追加到跨轮列表。
    def _get_pool_pg_targets(
            self,
            root_map: Dict[int, CrushRootResourceStatus],
            ret: List[Dict[str, Any]],
            threshold: float,
            func_pass: 'PassT',
            pool_groups_by_root: Dict[int, Dict[GroupKey, PoolGroup]],
            pool_metrics: Dict[str, Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """
        Calculate final_pool_pg_target for each CRUSH root and return
        the autoscaler output along with pool metrics.

        For each root, this method:
        - calculates final PG targets for pools in that root,
        - determines whether each pool would be adjusted in the current pass,
        - records the derived metrics used by the autoscaler output.

        Pools grouped together for rounding are handled by _calculate_final_pool_pg_target().

        If a root runs out of PG budget during a pass, scaling decisions for pools in
        that pass may be suppressed.

        All final scaling decisions get checked against dynamic_threshold
        """

        # 各根独立核算，某个根超支不会撤回其他根的建议。
        for root_id in pool_groups_by_root:
            # 暂存这个根本轮的建议，等最后一个池扣账后再决定是否放行。
            ret_copy = []
            # 求解会更新已处理池数并移除已选组，余额在下方按实际限幅结果扣除。
            final_ratios, pool_pg_targets, final_pool_pg_targets, pools = self._calculate_final_pool_pg_target(
            root_map, root_id, func_pass, pool_groups_by_root[root_id])

            # 超支标记每根每轮重新初始化，不追溯之前已追加的轮次。
            fail_all = False
            # 四列来自同一次展开，同一下标对应同一池。
            for final_ratio, pool_pg_target, final_pool_pg_target, p in zip(final_ratios, pool_pg_targets, final_pool_pg_targets, pools):
                # 缺少最终占比时整条跳过，数值零仍参与扣账。
                if final_ratio is None:
                    continue
                # 按最终逻辑数乘宽度扣除原始 PG，即使没有越过调整阈值也占用预算。
                pgs_used = final_pool_pg_target * p['size']
                root_map[root_id].pg_left -= pgs_used
                adjust = False

                # 只要一次扣减后为负，就禁止本根本轮所有建议执行，余额不会回滚。
                if root_map[root_id].pg_left < 0:
                    fail_all = True
                # Dynamic threshold only applies to scaling UP, otherwise use the default threshold.
                # 扩缩方向以映射中已有目标为基准，避免用追赶中的实际值重复决策。
                if final_pool_pg_target is not None and \
                   final_pool_pg_target > p['pg_num_target']:
                    # 只在扩容路径按建议值选倍率。
                    dynamic_threshold = self.get_dynamic_threshold(final_pool_pg_target, threshold)
                    # 恰好达到乘积仍不扩容，必须严格超过。
                    adjust = final_pool_pg_target > p['pg_num_target'] * dynamic_threshold
                else:
                    # 缩容始终使用配置倍率，等于下界时维持原目标。
                    adjust = final_pool_pg_target < p['pg_num_target'] / threshold

                # 此分支只重复置真，条件不满足时下方没有把已算出的 adjust 清零。
                if adjust and \
                   final_ratio >= 0.0 and \
                   final_ratio <= 1.0 and \
                   p['pg_autoscale_mode'] == 'on':
                    adjust = True
                else:
                    # 有差异时这里只记日志，是否真正写入还要由提交处检查池模式。
                    if final_pool_pg_target != p['pg_num_target']:
                        self.log.warning("pool %s won't scale because recommended PG_NUM target"
                                         " value %d varies from current PG_NUM value %d by"
                                         " more than '%f' scaling threshold",
                                         p['pool_name'], p['pg_num_target'], final_pool_pg_target,
                                         dynamic_threshold if final_pool_pg_target > p['pg_num_target'] else threshold)
                # 按池编号合并之前计算的容量指标，按根编号取物理容量。
                pool_id = p['pool']
                capacity = root_map[root_id].capacity
                metrics = pool_metrics[pool_id]
                assert pool_pg_target is not None
                # 将本轮建议与已有目标并列保存，供调节和告警路径共用。
                ret_copy.append({
                    'pool_id': pool_id,
                    'pool_name': p['pool_name'],
                    'crush_root_id': root_id,
                    'pg_autoscale_mode': p['pg_autoscale_mode'],
                    'pg_num_target': p['pg_num_target'],
                    # 以实测原始占用除以冗余倍率估算逻辑用量。
                    'logical_used': float(metrics['actual_raw_used'])/metrics['raw_used_rate'],
                    'target_bytes': metrics['target_bytes'],
                    'raw_used_rate': metrics['raw_used_rate'],
                    'subtree_capacity': capacity,
                    'actual_raw_used': metrics['actual_raw_used'],
                    # 这里的需求可能包含尚未写入的字节目标。
                    'raw_used': metrics['pool_raw_used'],
                    'actual_capacity_ratio': metrics['actual_capacity_ratio'],
                    'capacity_ratio': metrics['capacity_ratio'],
                    # 最终占比按原始 PG 预算计算，与按存储字节推算的比例口径不同。
                    'final_ratio': final_ratio,
                    # 同时保留用户配置的权重和扣除字节预留后的有效份额。
                    'target_ratio': p['options'].get('target_size_ratio', 0.0),
                    'effective_target_ratio': metrics['target_ratio'],
                    # 'pg_num_ideal': int(pool_pg_target),
                    # 最终数量已换回逻辑 PG，后续可直接作为 MON 命令的值。
                    'pg_num_final': final_pool_pg_target,
                    # 此标记仍可能在本根本轮结束时被统一清除。
                    'would_adjust': adjust,
                    'bias': p.get('options', {}).get('pg_autoscale_bias', 1.0),
                    'bulk': metrics['bulk'],
                })

            # 所有池扣账后再发布结果，较晚发现超支也能拦住本轮较早的池。
            for copy in ret_copy:
                # 超支只清除执行标记，建议值仍保留供 warn 模式比较。
                if fail_all:
                    copy['would_adjust'] = False
                # 追加到前几轮共用的结果列表，后续轮次不再修改这里的预算判断。
                ret.append(copy)
        return ret

    # 先按根计算单池需求，再把取整条件一致的池归成一组。
    def _compute_pool_group_metrics(
        self,
        osdmap: OSDMap,
        pools: Dict[str, Dict[str, Any]],
        crush_map: CRUSHMap,
        root_map: Dict[int, CrushRootResourceStatus],
        pool_stats: Dict[int, Dict[str, int]],
        pool_groups_by_root: Dict[int, Dict[GroupKey, PoolGroup]],
        pool_metrics: Dict[str, Dict[str, Any]],
    ) -> None:
        """
        Add pools to PoolGroups where all pools with the same GroupKey are
        allocated the same number of PGs
        """
        # 逐池关联映射和独立取得的 df 统计。
        for pool_name, p in pools.items():
            pool_id = p['pool']
            # 缺统计时跳过该池，先前归集的根池数并未同步减一。
            if pool_id not in pool_stats:
                # race with pool deletion; skip
                continue
            # FIXME: we assume there is only one take per pool, but that
            # may not be true.
            # 按与根统计相同的规则编号取规则，要求存在可用的首个 take。
            crush_rule = crush_map.get_rule_by_id(p['crush_rule'])
            assert crush_rule is not None
            cr_name = crush_rule['rule_name']
            # 只按首个 take 归入一个根，多段放置规则不会拆分到多个预算中。
            root_id = crush_map.get_rule_root(cr_name)
            assert root_id is not None
            # 先确认已完成根容量汇总，再区分零容量与尚未赋值。
            capacity = root_map[root_id].capacity
            assert capacity is not None
            # 空根无法计算用量比例，不建立候选组。
            if capacity == 0:
                self.log.debug("skipping empty subtree {0}".format(cr_name))
                continue

            # 没有配置偏置时按原始需求分组，倍率为一。
            bias = p['options'].get('pg_autoscale_bias', 1.0)
            # determine if the pool is a bulk
            bulk = False
            # 按逗号拆成完整标志名，避免子串误判为 bulk。
            flags = p['flags_names'].split(",")
            # 标记为 bulk 的受管池留给第三、四轮。
            if "bulk" in flags:
                bulk = True
            # 一次计算实测、字节目标与比例目标，后续分组直接复用。
            self._calculate_pool_metrics(osdmap, root_map, root_id, pool_id, pool_stats, capacity, bulk, p, pool_metrics)
            metrics = pool_metrics[pool_id]
            # 分组发生在第一轮扣账前，此时余额仍等于根的初始预算。
            pg_left = root_map[root_id].pg_left
            self.log.debug("{} metrics: {}".format(p['pool_name'], metrics))

            # 取按字节估算的需求与有效比例中的较大者，避免重复相加。
            capacity_ratio = max(metrics['capacity_ratio'], metrics['target_ratio'])
            # 受管池按根预算折算原始 PG 数，此时还未应用偏置。
            pg_target_managed = int(capacity_ratio * pg_left)
            # 关闭调节的池从映射中的既有目标出发。
            pg_target_unmanaged = p['pg_num_target'] * p['size']
            # warn 和 on 都参与建议计算，实际提交另有模式判断。
            autoscale = p['pg_autoscale_mode'] != 'off'
            self.log.debug("pool {} capacity ratio: {} target ratio {} pg_num_target {}".format(pool_name, metrics['capacity_ratio'], metrics['target_ratio'], p['pg_num_target']))

            #group similar pools so they are all rounded the same direction
            # 根据是否参与自动计算选取分组目标。
            pg_target = pg_target_managed if autoscale else pg_target_unmanaged
            # 同一根内五项条件都相同才共享取整方向，池级上下限稍后分别应用。
            group_key = GroupKey(pg_target, p['size'], bias, bulk, autoscale)
            # 首次遇到此键才建立候选组，避免覆盖已加入的同类池。
            if group_key not in pool_groups_by_root[root_id]:
                pool_groups_by_root[root_id][group_key] = PoolGroup(pg_target, p['size'], bias, autoscale)
            # 每加入一个成员都刷新整组两档的预算和代价。
            pool_groups_by_root[root_id][group_key].add(pool_name, p)

            self.log.debug("adding pool {} with target {} size {} bias {} bulk {} autoscale {}".format(pool_name, pg_target, p['size'], bias, bulk, autoscale))

    # 以指定映射计算一次池建议，同时返回供健康检查使用的根级状态。
    def  _get_pool_status(
            self,
            osdmap: OSDMap,
            pools: Dict[str, Dict[str, Any]],
    ) -> Tuple[List[Dict[str, Any]],
               Dict[int, CrushRootResourceStatus]]:
        # 在四轮开始前取一次倍率，后续缩容比较要求它至少为一。
        threshold = self.threshold
        assert threshold >= 1.0

        # 从传入的映射提取 CRUSH，保证规则和池记录来自同一版本。
        crush_map = osdmap.get_crush()
        # 先算各根物理容量、目标权重和初始 PG 预算。
        root_map = self.get_subtree_resource_status(osdmap, pools, crush_map)
        # df 单独读取 Mgr 汇总的用量，不能假定它与传入映射同时更新。
        df = self.get('df')
        # 按池编号建索引，允许下面识别映射中仍有记录却已缺统计的池。
        pool_stats = dict([(p['id'], p['stats']) for p in df['pools']])

        ret: List[Dict[str, Any]] = []

        # Iterate over all pools to determine how they should be sized.
        # First call _get_pool_pg_targets() is to remove the PG num of non-autsocale pools from the budget
        # Second call of get_pool_pg_targets() is to adjust non-bulk pools.
        # Third call of get_pool_pg_targets() is to find/adjust bulk pools that use more capacity than
        # the even_ratio of other pools and we adjust those first.
        # Fourth call, make use of the even_pools and iterate over those and give them 1/pool_count of the
        # total pgs.

        # 外层按根隔离预算，内层保存该根还没分配的池组。
        pool_groups_by_root: Dict[int, Dict[GroupKey, PoolGroup]] = defaultdict(dict)
        # { root_id: { GroupKey(pg_target, replication size, bias, bulk): PoolGroup }}

        # 各轮共用单池指标，避免前后两轮取到不同的用量样本。
        pool_metrics: Dict[str, Dict[str, Any]] = defaultdict(dict)
        # {
        #     'target_bytes': int
        #     'raw_used_rate': float
        #     'actual_raw_used': int
        #     'actual_capacity_ratio': float
        #     'pool_raw_used': float
        #     'capacity_ratio': float
        #     'target_ratio': float
        #     'bulk': bool
        # }
        # 在扣减任何预算前建立所有组，保留按完整根容量算出的需求。
        self._compute_pool_group_metrics(osdmap, pools, crush_map, root_map, pool_stats, pool_groups_by_root, pool_metrics)

        # 先扣除 off 池对应的份额。
        ret = self._get_pool_pg_targets(root_map, ret, threshold, 'first', pool_groups_by_root, pool_metrics)
        # 再为非 bulk 池按容量需求选择档位。
        ret = self._get_pool_pg_targets(root_map, ret, threshold, 'second', pool_groups_by_root, pool_metrics)
        # 优先满足需求高于剩余均份的 bulk 池。
        ret = self._get_pool_pg_targets(root_map, ret, threshold, 'third', pool_groups_by_root, pool_metrics)
        # 最后用剩余额度重算其他 bulk 池的目标。
        ret = self._get_pool_pg_targets(root_map, ret, threshold, 'fourth', pool_groups_by_root, pool_metrics)


        # If noautoscale flag is set, we set pg_autoscale_mode to off
        # 再读一次全局标志，若已暂停则仅把结果中的模式改为 off。
        if self.has_noautoscale_flag():
            for p in ret:
                # 这里不改映射中的持久模式，也不重算已经生成的建议值。
                p['pg_autoscale_mode'] = 'off'

        return (ret, root_map)

    # 在以池名为键的快照里按事件保存的池编号查找记录。
    def _get_pool_by_id(self,
                     pools: Dict[str, Dict[str, Any]],
                     pool_id: int) -> Optional[Dict[str, Any]]:
        # Helper for getting pool data by pool_id
        # 逐条比较编号，避免同名重建的池接手旧事件。
        for pool_name, p in pools.items():
            if p['pool'] == pool_id:
                return p
        self.log.debug('pool not found')
        # 本轮找不到原编号时由进度路径按池消失收尾。
        return None

    # 根据本轮映射里的实际 PG 数更新或结束已登记的进度事件。
    def _update_progress_events(self,
                                osdmap: OSDMap,
                                pools: Dict[str, Dict[str, Any]]) -> None:
        # Update progress events if necessary
        # 再检查全局暂停标志，避免继续上报已由停用命令收尾的事件。
        if self.has_noautoscale_flag():
            self.log.debug("noautoscale_flag is set.")
            return
        # 复制键允许循环中删除已完成项，停用命令与这里没有共用的表锁。
        for pool_id in list(self._event):
            ev = self._event[pool_id]
            # 在调用方传来的快照中查池，此处没有为新提交的目标重取映射。
            pool_data = self._get_pool_by_id(pools, pool_id)
            # 池消失、快照内实际数等于映射目标或事件两端相等时都直接收尾。
            if (
                pool_data is None
                or pool_data["pg_num"] == pool_data["pg_num_target"]
                or ev.pg_num == ev.pg_num_target
            ):
                # pool is gone or we've reached our target
                # 通知 progress 完成只结束事件，不能据此断言映射已采纳本次建议。
                self.remote('progress', 'complete', ev.ev_id)
                # 远程调用返回后才移除本地记录，并跳过下面的除法。
                del self._event[pool_id]
                continue
            # 用已变化量除以计划变化量，扩容时两者同为负数，结果未限制在零到一。
            ev.update(self, (ev.pg_num - pool_data['pg_num']) / (ev.pg_num - ev.pg_num_target))

    # 按本轮建议提交允许自动调整的池，并汇总容量与 PG 数告警。
    def _maybe_adjust(self,
                      osdmap: OSDMap,
                      pools: Dict[str, Dict[str, Any]]) -> None:
        # Figure out which pool needs pg adjustments
        self.log.info('_maybe_adjust')
        # 进入调节阶段时复查全局禁用标志，提前返回会保留上次发布的健康状态。
        if self.has_noautoscale_flag():
            self.log.debug("noautoscale_flag is set.")
            return
        # 按发行版名称字符串比较，低于 nautilus 或缺字段时不提交目标。
        if self.get_osdmap_require_osd_release() < 'nautilus':
            return

        self.log.debug("pool: {0}".format(json.dumps(pools, indent=4,
                                sort_keys=True)))

        # 取四轮建议及根容量，后面逐池提交时不再重算其余池的预算。
        ps, root_map = self._get_pool_status(osdmap, pools)

        # Anyone in 'warn', set the health message for them and then
        # drop them from consideration.
        # 分开记录 warn 池需要增加和减少 PG 的情况。
        too_few = []
        too_many = []
        # 另行收集同时配置比例与字节数的池，即使计算时已优先采用比例。
        bytes_and_ratio = []
        # 每轮从空集合重建本模块的健康检查，末尾统一发布。
        health_checks: Dict[str, Dict[str, Union[int, str, List[str]]]] = {}

        # 按根累计各池实际占用与有效字节预留中的较大值。
        total_bytes = dict([(r, 0) for r in iter(root_map)])
        # 单独统计由字节目标贡献的原始容量，便于解释超额原因。
        total_target_bytes = dict([(r, 0.0) for r in iter(root_map)])
        # 按根保存实际采用字节目标的池名，供告警指出来源。
        target_bytes_pools: Dict[int, List[int]] = dict([(r, []) for r in iter(root_map)])

        # 遍历已产出建议的池，先统计容量再判断该池能否调节。
        for p in ps:
            pool_id = p['pool_id']
            # 回查原选项，建议中的字节目标在比例优先时已被置零。
            pool_opts = pools[p['pool_name']]['options']
            # 两项都为正时记录冲突，不阻断其余池的处理。
            if pool_opts.get('target_size_ratio', 0) > 0 and pool_opts.get('target_size_bytes', 0) > 0:
                bytes_and_ratio.append(
                    'Pool %s has target_size_bytes and target_size_ratio set' % p['pool_name'])
            # 已写入数据和预留容量取较大值，不能把已占用部分再加一遍。
            total_bytes[p['crush_root_id']] += max(
                p['actual_raw_used'],
                p['target_bytes'] * p['raw_used_rate'])
            # 只有生效的字节目标才按冗余倍率计入预留总数并记录池名。
            if p['target_bytes'] > 0:
                total_target_bytes[p['crush_root_id']] += p['target_bytes'] * p['raw_used_rate']
                target_bytes_pools[p['crush_root_id']].append(p['pool_name'])
            pool = pools[p['pool_name']]
            # 迁移两端的 PG 数由 MON 管理，仍计容量但跳过 PG 告警和写命令。
            if 'migration_src' in pool or 'migration_target' in pool:
                # the monitor keeps a migrating pool's PG count
                continue
            # warn 模式在检查执行标记前比较建议值，因此未跨过倍率也能产生告警。
            if p['pg_autoscale_mode'] == 'warn':
                msg = 'Pool %s has %d placement groups, should have %d' % (
                    p['pool_name'],
                    p['pg_num_target'],
                    p['pg_num_final'])
                # 建议大于映射目标时记为不足，反向记为过多，相等则不报。
                if p['pg_num_final'] > p['pg_num_target']:
                    too_few.append(msg)
                elif p['pg_num_final'] < p['pg_num_target']:
                    too_many.append(msg)
            # 未过倍率或本轮预算超支时跳过写命令，已收集的告警仍保留。
            if not p['would_adjust']:
                continue
            # 只有 on 模式真正向 MON 写入，不能只凭 would_adjust 判断。
            if p['pg_autoscale_mode'] == 'on':
                # Note that setting pg_num actually sets pg_num_target (see
                # OSDMonitor.cc)
                # 同步等待 MON 命令应答，实际 PG 数由 DaemonServer 后续按映射目标推进。
                r = self.mon_command({
                    'prefix': 'osd pool set',
                    'pool': p['pool_name'],
                    'var': 'pg_num',
                    'val': str(p['pg_num_final'])
                })

                # create new event or update existing one to reflect
                # progress from current state to the new pg_num_target
                # 用命令前快照的实际 PG 数作为起点，终点直接取本次建议。
                pool_data = pools[p['pool_name']]
                pg_num = pool_data['pg_num']
                new_target = p['pg_num_final']
                # 同一池已有事件时复用编号，从当前观测值重新计算进度。
                if pool_id in self._event:
                    self._event[pool_id].reset(pg_num, new_target)
                else:
                    # 首次跟踪该池时才分配新的事件编号。
                    self._event[pool_id] = PgAdjustmentProgress(pool_id, pg_num, new_target)
                # 在检查命令返回码前就上报零进度，因此失败的请求也可能创建事件。
                self._event[pool_id].update(self, 0.0)

                # 非零返回码只记错误，不回滚事件或立即重试，下轮按新快照重新判断。
                if r[0] != 0:
                    # FIXME: this is a serious and unexpected thing,
                    # we should expose it as a cluster log error once
                    # the hook for doing that from ceph-mgr modules is
                    # in.
                    self.log.error("pg_num adjustment on {0} to {1} failed: {2}"
                                   .format(p['pool_name'],
                                           p['pg_num_final'], r))

        # 将需要增加 PG 的 warn 池合并为一项健康告警，每池一条明细。
        if too_few:
            summary = "{0} pools have too few placement groups".format(
                len(too_few))
            health_checks['POOL_TOO_FEW_PGS'] = {
                'severity': 'warning',
                'summary': summary,
                'count': len(too_few),
                'detail': too_few
            }
        # 需要减少 PG 的池单独计数，两个方向可同时出现在健康状态中。
        if too_many:
            summary = "{0} pools have too many placement groups".format(
                len(too_many))
            health_checks['POOL_TOO_MANY_PGS'] = {
                'severity': 'warning',
                'summary': summary,
                'count': len(too_many),
                'detail': too_many
            }

        # 容量超额按子树计数，同根多个池共用一条明细。
        too_much_target_bytes = []
        # 逐根比较含预留的总需求与设备物理容量。
        for root_id, total in total_bytes.items():
            # 把折算后的目标总字节截为整数，再与根容量比较。
            total_target = int(total_target_bytes[root_id])
            capacity = root_map[root_id].capacity
            assert capacity is not None
            # 有有效预留且总需求超出非零容量时，列出该根和设置字节目标的池。
            if total_target > 0 and total > capacity and capacity:
                too_much_target_bytes.append(
                    'Pools %s overcommit available storage by %.03fx due to '
                    'target_size_bytes %s on pools %s' % (
                        root_map[root_id].pool_names,
                        total / capacity,
                        mgr_util.format_bytes(total_target, 5, colored=False),
                        target_bytes_pools[root_id]
                    )
                )
            # 后备判断仅比较预留总数，容量为零时同样不计算超额倍数。
            elif total_target > capacity and capacity:
                too_much_target_bytes.append(
                    'Pools %s overcommit available storage by %.03fx due to '
                    'collective target_size_bytes of %s' % (
                        root_map[root_id].pool_names,
                        total / capacity,
                        mgr_util.format_bytes(total_target, 5, colored=False),
                    )
                )
        # 汇总所有超额根，告警数量对应子树数而非池数。
        if too_much_target_bytes:
            health_checks['POOL_TARGET_SIZE_BYTES_OVERCOMMITTED'] = {
                'severity': 'warning',
                'summary': "%d subtrees have overcommitted pool target_size_bytes" % len(too_much_target_bytes),
                'count': len(too_much_target_bytes),
                'detail': too_much_target_bytes,
            }

        # 对两种目标同时配置的池单独告警，便于识别被比例覆盖的字节选项。
        if bytes_and_ratio:
            health_checks['POOL_HAS_TARGET_SIZE_BYTES_AND_RATIO'] = {
                'severity': 'warning',
                'summary': "%d pools have both target_size_bytes and target_size_ratio set" % len(bytes_and_ratio),
                'count': len(bytes_and_ratio),
                'detail': bytes_and_ratio,
            }

        # 用本轮集合替换本模块的健康检查，空集合也要发布以清除旧告警。
        # 检查结果有变化时，Mgr 释放模块表锁后再调度 DaemonServer 异步向 MON 报告。
        self.set_health_checks(health_checks)

