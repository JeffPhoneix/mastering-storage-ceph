# 活动管理器通过基类提供集群视图和命令通道，每条异步命令用 CommandResult 接收结果。
from mgr_module import MgrModule, CommandResult, Option, NotifyType
import json
import threading
from typing import cast, Any

# 引入本模块专用的命令注册表类型，供加载阶段收集命令。
from .cli import LocalpoolCLICommand


# 模块在活动管理器上按 CRUSH 子树补建复制池，已有同名池不再调整。
class Module(MgrModule):
    # 基类从这里枚举本模块对外提供的命令，当前没有注册命令处理函数。
    CLICommand = LocalpoolCLICommand

    # 每轮检查重新读取这些运行时选项，修改配置本身不会在这里触发扫描。
    MODULE_OPTIONS = [
        # 每个匹配此类型的节点各对应一个池，默认按机架划分。
        Option(
            name='subtree',
            type='str',
            default='rack',
            desc='CRUSH level for which to create a local pool',
            long_desc='which CRUSH subtree type the module should create a pool for.',
            runtime=True),
        # 规则在选定子树内按此层级分散副本，默认分到不同主机。
        Option(
            name='failure_domain',
            type='str',
            default='host',
            desc='failure domain for any created local pool',
            long_desc='what failure domain we should separate data replicas across.',
            runtime=True),
        # 指定允许 I/O 所需的最少副本数，未配置时省略单独设置该值的命令。
        Option(
            name='min_size',
            type='int',
            desc='default min_size for any created local pool',
            long_desc='value to set min_size to (unchanged from Ceph\'s default if this option is not set)',
            runtime=True),
        # 建池后再把目标副本总数写入池的 size，默认共三份。
        Option(
            name='num_rep',
            type='int',
            default=3,
            desc='default replica count for any created local pool',
            runtime=True),
        # 创建每个池时请求的初始归置组数量，默认每池 128 个。
        Option(
            name='pg_num',
            type='int',
            default=128,
            desc='default pg_num for any created local pool',
            runtime=True),
        # 池和规则共用此前缀，空串表示按子树类型生成前缀。
        Option(
            name='prefix',
            type='str',
            default='',
            desc='name prefix for any created local pool',
            runtime=True),
    ]
    # 管理器据此筛选要排队的通知，命令完成由各自的结果对象接收。
    NOTIFY_TYPES = [NotifyType.osd_map]

    # 为本次活动模块实例准备管理器接口和退出信号。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 基类绑定模块名和管理器传入的原生对象，后续据此读取配置和地图。
        super(Module, self).__init__(*args, **kwargs)
        # 事件初始未置位，只用于唤醒服务线程退出，不互斥两条扫描路径。
        self.serve_event = threading.Event()

    # 模块的通知队列与 serve 线程分开执行，首次检查可能与通知检查重叠。
    def notify(self, notify_type: NotifyType, notify_id: str) -> None:
        # Mgr 分发 OSDMap 消息时传入空标识，无法从 notify_id 取出变更节点。
        if notify_type == NotifyType.osd_map:
            # 在通知回调中直接重扫，等待命令期间本模块后续排队的通知也要等待。
            self.handle_osd_map()

    # 用本轮读到的池名和树节点找出缺失的池，逐个提交创建及配置命令。
    def handle_osd_map(self) -> None:
        """
        Check pools on each OSDMap change
        """
        # 子树类型同时决定筛选哪些节点以及默认池名的组成。
        subtree_type = cast(str, self.get_module_option('subtree'))
        # 故障域只用于规则内的副本选择，规则根由遍历到的节点指定。
        failure_domain = self.get_module_option('failure_domain')
        # 本轮所有新池使用相同的初始归置组数。
        pg_num = self.get_module_option('pg_num')
        # 目标副本数和允许 I/O 的下限分别由两条设置命令控制。
        num_rep = self.get_module_option('num_rep')
        min_size = self.get_module_option('min_size')
        # 自定义前缀直接拼接节点名，只有回退到默认前缀时才自动附加连字符。
        prefix = cast(str, self.get_module_option('prefix')) or 'by-' + subtree_type + '-'

        # 取出管理器所见的池列表，本轮后续命令完成时不会刷新这份列表。
        osdmap = self.get("osd_map")
        # 先按前缀缩小查重范围，不凭前缀判断池是否由本模块创建。
        lpools = []
        for pool in osdmap['pools']:
            # 前缀必须从首字符开始匹配，保留完整池名供后面精确比较。
            if pool['pool_name'].find(prefix) == 0:
                lpools.append(pool['pool_name'])

        self.log.debug('localized pools = %s', lpools)
        # 本轮只收集匹配的子树名，遍历结束后没有用它们清理旧池。
        subtrees = []
        # 树和池列表分两次读取，两者没有共同的版本检查。
        tree = self.get('osd_map_tree')
        # 遍历树中所有节点，只为类型恰好匹配的节点选取规则根。
        for node in tree['nodes']:
            if node['type'] == subtree_type:
                subtrees.append(node['name'])
                # 同一个名字既标识目标池，也供建池命令引用对应的 CRUSH 规则。
                pool_name = prefix + node['name']
                # 同名即跳过整组命令，即使上次建池成功后设置副本数失败也不会补设。
                if pool_name not in lpools:
                    self.log.info('Creating localized pool %s', pool_name)
                    #
                    # 每条命令各用一个完成事件，避免前一次回调已置位的事件让下一次等待提前返回。
                    result = CommandResult("")
                    # 先经 MonClient 向 MON 请求复制规则，空服务标识不指定某个 MON。
                    self.send_command(result, "mon", "", json.dumps({
                        "prefix": "osd crush rule create-replicated",
                        "format": "json",
                        "name": pool_name,
                        # 将放置范围限制在当前节点下，再按配置的故障域选择副本位置。
                        "root": node['name'],
                        "type": failure_domain,
                    }), "")
                    # 原生层收到 MON 回复后先等待最新 OSDMap 的回调，再用命令返回码唤醒等待者。
                    # 此处没有超时或返回码判断，规则命令报错后仍会尝试建池。
                    r, outb, outs = result.wait()

                    # 单独接收建池结果，前一步已创建的规则不会因建池失败而回滚。
                    result = CommandResult("")
                    # 请求按同名规则创建复制池，初始归置组数随建池命令一起提交。
                    self.send_command(result, "mon", "", json.dumps({
                        "prefix": "osd pool create",
                        "format": "json",
                        "pool": pool_name,
                        'rule': pool_name,
                        "pool_type": 'replicated',
                        'pg_num': pg_num,
                    }), "")
                    # 即使建池返回错误也继续按名称设置属性，后续扫描仍缺池时才会再次尝试创建。
                    r, outb, outs = result.wait()

                    # 为副本数变更另建等待对象，建池回调不能代表属性已生效。
                    result = CommandResult("")
                    # 将目标副本总数转为池属性命令要求的字符串值。
                    self.send_command(result, "mon", "", json.dumps({
                        "prefix": "osd pool set",
                        "format": "json",
                        "pool": pool_name,
                        'var': 'size',
                        "val": str(num_rep),
                    }), "")
                    # 等待 size 命令结束，是否继续设置下限只取决于配置值。
                    r, outb, outs = result.wait()

                    # 未配置和显式为零都会跳过此步，保留前面操作后池上的实际下限。
                    if min_size:
                        # 最后一条命令也有独立的完成事件。
                        result = CommandResult("")
                        # 在目标副本数设置之后再请求修改允许 I/O 的最少副本数。
                        self.send_command(result, "mon", "", json.dumps({
                            "prefix": "osd pool set",
                            "format": "json",
                            "pool": pool_name,
                            'var': 'min_size',
                            "val": str(min_size),
                        }), "")
                        # 收到结果才继续遍历节点，错误码不会触发重试或撤销此前的变更。
                        r, outb, outs = result.wait()

        # TODO remove pools for hosts that don't exist?

    # 活动实例启动时主动检查一次，随后由通知回调承担更新检查。
    def serve(self) -> None:
        # 接管时已有的子树无需等待下一条 OSDMap 消息便能参与检查。
        self.handle_osd_map()
        # 只等退出信号，首次检查期间若已收到信号则立即返回。
        self.serve_event.wait()
        # 消费退出信号后结束服务线程，此处没有周期轮询。
        self.serve_event.clear()

    # 管理器停用实例时解除服务等待，已经发出的命令仍由各自的回调完成。
    def shutdown(self) -> None:
        # 置位不会唤醒阻塞在 CommandResult.wait 上的扫描。
        self.serve_event.set()
