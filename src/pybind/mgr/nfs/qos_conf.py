from typing import Dict, Any, Optional
from enum import Enum

from ceph.utils import bytes_to_human, with_units_to_int
from .ganesha_raw_conf import RawBlock


# 集中映射内部属性与 Ganesha 参数名，组合校验也用成员名反查配置键。
class QOSParams(Enum):
    # 集群默认值单独存放，导出覆盖值嵌在 EXPORT 下。
    clust_block = "QOS_DEFAULT_CONFIG"
    export_block = "QOS_BLOCK"
    # 总开关与带宽、操作数两个分项开关分开保存。
    enable_qos = "enable_qos"
    # 集群同步间隔以毫秒为单位，仅集群块写出。
    clust_qos_msg_interval = "cqos_msg_interval"
    # 限流粒度决定需要导出上限、客户端上限还是两者都要。
    qos_type = "qos_type"
    # bandwidth control
    # 带宽开关决定是否开启流量控制。
    enable_bw_ctrl = "enable_bw_control"
    # 合并开关决定读写共用额度还是分别设置上限。
    combined_bw_ctrl = "combined_rw_bw_control"
    # 整个导出的写、读上限分别按每秒字节数计。
    export_writebw = "max_export_write_bw"
    export_readbw = "max_export_read_bw"
    # 单个客户端有独立的写、读带宽字段。
    client_writebw = "max_client_write_bw"
    client_readbw = "max_client_read_bw"
    # 合并模式用导出和客户端各自的读写总额替代分向额度。
    export_rw_bw = "max_export_combined_bw"
    client_rw_bw = "max_client_combined_bw"
    # ops control
    # 每秒操作数有独立开关，不受读写带宽合并方式影响。
    enable_iops_ctrl = "enable_iops_control"
    # 分别限定整个导出和单个客户端每秒的操作数。
    max_export_iops = "max_export_iops"
    max_client_iops = "max_client_iops"


# 命令行接受的粒度字符串对应内部枚举的成员名。
class UserQoSType(Enum):
    # 只要求每个导出提供上限。
    per_share = "PerShare"
    # 只要求每个客户端提供上限。
    per_client = "PerClient"
    # 两种范围都需提供上限。
    per_share_per_client = "PerShare_PerClient"


# 用同一枚举在接口名称与 Ganesha 配置值之间转换。
class QOSType(Enum):
    # 接口所称的共享在配置中对应导出。
    PerShare = "Per_Export"
    # 客户端模式按配置的下划线拼写写出。
    PerClient = "Per_Client"
    # 双重限制使用一个组合值表达。
    PerShare_PerClient = "Per_Export_Per_Client"


# 将带单位的带宽转换为每秒字节数，并检查非零值的范围。
def _validate_qos_bw(bandwidth: str) -> int:
    min_bw = 128 * 1024  # 128KiB
    max_bw = 100 * 1024 * 1024 * 1024  # 100GiB
    # 单位解析区分十进制和二进制，例如 MB 与 MiB 的倍率不同。
    bw_bytes = with_units_to_int(bandwidth)
    # 零表示未提供额度，非零值必须落在含两端的区间内。
    if bw_bytes != 0 and (bw_bytes < min_bw or bw_bytes > max_bw):
        raise Exception(
            f"Provided bandwidth value is not in range, Please enter a value between {min_bw} (128KiB) and {max_bw} (100GiB) bytes per second."
        )
    return bw_bytes


# 检查每秒操作数，允许零作为尚未指定的占位值。
def _validate_qos_ops(count: int) -> int:
    min_cnt = 10
    max_cnt = 1638400
    # 非零上限允许每秒 10 到 1,638,400 次操作，包含两端。
    if count != 0 and (count < min_cnt or count > max_cnt):
        raise Exception(
            f"Provided IOS count value is not in range, Please enter a value between {min_cnt} and {max_cnt} count per second."
        )
    return count


# 检查集群主机间同步限流信息的时间间隔，单位为毫秒。
def validate_clust_qos_msg_interval(msg_interval: int = 0) -> int:
    min_interval = 100  # ms
    max_interval = 300  # ms

    # 字典缺键得到的空值也归一为零，写出时省略该参数。
    if not msg_interval:
        # msg_interval of 0 is treated as unset
        return 0
    # 显式非零间隔允许一百到三百毫秒，包含两个端点。
    if msg_interval < min_interval or msg_interval > max_interval:
        raise Exception(
            f'Provided message interval {msg_interval} is not in range, Please '
            f'enter a value between {min_interval}ms and {max_interval}ms.'
        )
    return msg_interval


# 按读写是否合并和限流粒度列出必须非零的带宽项，其余项必须为零。
QOS_REQ_BW_PARAMS = {
    # 分向控制要求每个选定范围同时给出写、读两项。
    "combined_bw_disabled": {
        "PerShare": ["max_export_write_bw", "max_export_read_bw"],
        "PerClient": ["max_client_write_bw", "max_client_read_bw"],
        "PerShare_PerClient": [
            "max_export_write_bw",
            "max_export_read_bw",
            "max_client_write_bw",
            "max_client_read_bw",
        ],
    },
    # 合并控制只接受相应范围的读写总额。
    "combined_bw_enabled": {
        "PerShare": ["max_export_combined_bw"],
        "PerClient": ["max_client_combined_bw"],
        "PerShare_PerClient": ["max_export_combined_bw", "max_client_combined_bw"],
    },
}

# 操作数只区分限流粒度，每个选定范围对应一个必填项。
QOS_REQ_OPS_PARAMS = {
    "PerShare": ["max_export_iops"],
    "PerClient": ["max_client_iops"],
    "PerShare_PerClient": ["max_export_iops", "max_client_iops"],
}


# 保存带宽开关、计量方式及六种可选的每秒字节上限。
class QOSBandwidthControl(object):
    # 构造阶段逐项检查量值，粒度确定后再检查组合。
    def __init__(
        self,
        enable_bw_ctrl: bool = False,
        combined_bw_ctrl: bool = False,
        export_writebw: str = "0",
        export_readbw: str = "0",
        client_writebw: str = "0",
        client_readbw: str = "0",
        export_rw_bw: str = "0",
        client_rw_bw: str = "0",
    ) -> None:
        # 即使关闭控制也保留开关，便于覆盖已有状态。
        self.enable_bw_ctrl = enable_bw_ctrl
        # 真表示读写合计，假表示读写分开限速。
        self.combined_bw_ctrl = combined_bw_ctrl
        try:
            # 先转换整个导出的写、读上限。
            self.export_writebw: int = _validate_qos_bw(export_writebw)
            self.export_readbw: int = _validate_qos_bw(export_readbw)
            # 再独立转换单个客户端的写、读上限。
            self.client_writebw: int = _validate_qos_bw(client_writebw)
            self.client_readbw: int = _validate_qos_bw(client_readbw)
            # 两个合并额度分别属于导出和客户端，不从分向值求和。
            self.export_rw_bw: int = _validate_qos_bw(export_rw_bw)
            self.client_rw_bw: int = _validate_qos_bw(client_rw_bw)
        # 任一项转换或越界失败都中止构造并保留原错误说明。
        except Exception as e:
            raise Exception(f"Invalid bandwidth value. {e}")

    # 从接口字典取出带单位的上限，未指定的开关默认关闭。
    @classmethod
    def from_dict(cls, qos_dict: Dict[str, Any]) -> "QOSBandwidthControl":
        # qos dict has bandwidths in human readable format(str)
        bw_kwargs = {
            "enable_bw_ctrl": qos_dict.get(QOSParams.enable_bw_ctrl.value, False),
            "combined_bw_ctrl": qos_dict.get(QOSParams.combined_bw_ctrl.value, False),
            # 缺失额度使用字符串零，统一交给单位解析器。
            "export_writebw": qos_dict.get(QOSParams.export_writebw.value, "0"),
            "export_readbw": qos_dict.get(QOSParams.export_readbw.value, "0"),
            "client_writebw": qos_dict.get(QOSParams.client_writebw.value, "0"),
            "client_readbw": qos_dict.get(QOSParams.client_readbw.value, "0"),
            "export_rw_bw": qos_dict.get(QOSParams.export_rw_bw.value, "0"),
            "client_rw_bw": qos_dict.get(QOSParams.client_rw_bw.value, "0"),
        }
        # 复用构造器执行全部六项的范围校验。
        return cls(**bw_kwargs)

    # 从原始配置读取已经按字节计的整数带宽。
    @classmethod
    def from_qos_block(cls, qos_block: RawBlock) -> "QOSBandwidthControl":
        # qos block has bandwidths in bytes(int)
        bw_kwargs = {
            # 恢复独立的启用开关与读写合并方式。
            "enable_bw_ctrl": qos_block.values.get(
                QOSParams.enable_bw_ctrl.value, False
            ),
            "combined_bw_ctrl": qos_block.values.get(
                QOSParams.combined_bw_ctrl.value, False
            ),
            # 把数值转回无单位字符串，复用接口的解析路径而不改变倍率。
            "export_writebw": str(
                qos_block.values.get(QOSParams.export_writebw.value, 0)
            ),
            "export_readbw": str(
                qos_block.values.get(QOSParams.export_readbw.value, 0)
            ),
            "client_writebw": str(
                qos_block.values.get(QOSParams.client_writebw.value, 0)
            ),
            "client_readbw": str(
                qos_block.values.get(QOSParams.client_readbw.value, 0)
            ),
            # 合并额度也要转换，缺失的字段按零处理。
            "export_rw_bw": str(qos_block.values.get(QOSParams.export_rw_bw.value, 0)),
            "client_rw_bw": str(qos_block.values.get(QOSParams.client_rw_bw.value, 0)),
        }
        # 从持久化配置恢复时同样拒绝越界值。
        return cls(**bw_kwargs)

    # 构造临时带宽块，外层只合并其参数表。
    def to_qos_block(self) -> RawBlock:
        result = RawBlock("qos_bandwidths_control")
        # 两个开关始终写出，包括显式关闭。
        result.values[QOSParams.enable_bw_ctrl.value] = self.enable_bw_ctrl
        result.values[QOSParams.combined_bw_ctrl.value] = self.combined_bw_ctrl
        # 导出写限额为零时省略，保留非零值的整数单位。
        if self.export_writebw:
            result.values[QOSParams.export_writebw.value] = self.export_writebw
        # 读限额单独判断，不根据写限额推导。
        if self.export_readbw:
            result.values[QOSParams.export_readbw.value] = self.export_readbw
        # 客户端写限额与导出总限额分别写回。
        if self.client_writebw:
            result.values[QOSParams.client_writebw.value] = self.client_writebw
        # 客户端读限额也只在非零时出现。
        if self.client_readbw:
            result.values[QOSParams.client_readbw.value] = self.client_readbw
        # 合并字段是否输出取决于数值，模式冲突由组合检查拒绝。
        if self.export_rw_bw:
            result.values[QOSParams.export_rw_bw.value] = self.export_rw_bw
        # 客户端合并额度与导出合并额度各自可选。
        if self.client_rw_bw:
            result.values[QOSParams.client_rw_bw.value] = self.client_rw_bw
        return result

    # 返回值始终是字符串，调用方可要求原始字节数字串以避免单位换算。
    @staticmethod
    def bw_for_to_dict(bandwidth: int, ret_bw_in_bytes: bool = False) -> str:
        return bytes_to_human(bandwidth, mode='binary') if not ret_bw_in_bytes else str(bandwidth)

    # 为查询或再次编辑生成接口字典，所有带宽使用相同单位选项。
    def to_dict(self, ret_bw_in_bytes: bool = False) -> Dict[str, Any]:
        r: dict[str, Any] = {}
        # 开关保留布尔类型，即使没有额度也能表达关闭状态。
        r[QOSParams.enable_bw_ctrl.value] = self.enable_bw_ctrl
        r[QOSParams.combined_bw_ctrl.value] = self.combined_bw_ctrl
        # 逐项转换非零的导出写额度，零值不占字典键。
        if self.export_writebw:
            r[QOSParams.export_writebw.value] = self.bw_for_to_dict(
                self.export_writebw, ret_bw_in_bytes
            )
        # 按同一输出选项转换导出读额度。
        if self.export_readbw:
            r[QOSParams.export_readbw.value] = self.bw_for_to_dict(
                self.export_readbw, ret_bw_in_bytes
            )
        # 客户端写额度使用自己的参数名，避免覆盖导出上限。
        if self.client_writebw:
            r[QOSParams.client_writebw.value] = self.bw_for_to_dict(
                self.client_writebw, ret_bw_in_bytes
            )
        # 单独返回非零的客户端读额度。
        if self.client_readbw:
            r[QOSParams.client_readbw.value] = self.bw_for_to_dict(
                self.client_readbw, ret_bw_in_bytes
            )
        # 读写共用时返回导出合计上限。
        if self.export_rw_bw:
            r[QOSParams.export_rw_bw.value] = self.bw_for_to_dict(
                self.export_rw_bw, ret_bw_in_bytes
            )
        # 保留客户端合计上限，供双重限制模式使用。
        if self.client_rw_bw:
            r[QOSParams.client_rw_bw.value] = self.bw_for_to_dict(
                self.client_rw_bw, ret_bw_in_bytes
            )
        return r

    # 启用前按粒度检查必填项与不允许混入的带宽项。
    def qos_bandwidth_checks(self, qos_type: QOSType) -> None:
        """Checks for enabling qos bandwidth control"""
        params = {}
        # 从实例字段提取候选值，两个开关都不以 bw 结尾。
        d = vars(self)
        for key in d:
            # 只选六个额度字段，并将内部名称换成用户可识别的配置键。
            if key.endswith("bw"):
                params[QOSParams[key].value] = d[key]
        # 读写分开时按粒度查找成对的必填键。
        if not self.combined_bw_ctrl:
            req_params = QOS_REQ_BW_PARAMS["combined_bw_disabled"][qos_type.name]
        else:
            # 合并模式改查每个范围的总带宽键。
            req_params = QOS_REQ_BW_PARAMS["combined_bw_enabled"][qos_type.name]
        # 这两个列表分别收集缺失项和多余项，便于一次反馈全部冲突。
        allowed_params = []
        not_allowed_params = []
        # 遍历所有额度，不能只检查必填项而漏掉互斥项。
        for key in params:
            # 必填项为零视为缺失，即使零已通过数值范围检查。
            if key in req_params and params[key] == 0:
                allowed_params.append(key)
            # 当前模式以外的非零项会造成歧义，必须拒绝。
            elif key not in req_params and params[key] != 0:
                not_allowed_params.append(key)
        # 任一组非空都中止启用，同时报告合并方式和粒度。
        if allowed_params or not_allowed_params:
            raise Exception(
                f"When combined_rw_bw is {'enabled' if self.combined_bw_ctrl else 'disabled'} "
                f"and qos_type is {qos_type.name}, "
                f"{'attribute ' + ', '.join(allowed_params) + ' required' if allowed_params else ''} "
                f"{'attribute ' + ', '.join(not_allowed_params) + ' are not allowed' if not_allowed_params else ''}."
            )


# 以每秒操作次数表达限流，读写共用计数上限。
class QOSOpsControl(object):
    # 构造时仅检查每个上限的数值范围。
    def __init__(
        self,
        enable_iops_ctrl: bool = False,
        max_export_iops: int = 0,
        max_client_iops: int = 0,
    ) -> None:
        # 操作数控制可以独立于带宽控制启停。
        self.enable_iops_ctrl = enable_iops_ctrl
        # 整个导出的操作数上限与单个客户端的上限分别校验。
        self.max_export_iops = _validate_qos_ops(max_export_iops)
        self.max_client_iops = _validate_qos_ops(max_client_iops)

    # 从接口参数恢复操作数控制，缺失开关默认关闭。
    @classmethod
    def from_dict(cls, qos_dict: Dict[str, Any]) -> "QOSOpsControl":
        kwargs: dict[str, Any] = {}
        kwargs["enable_iops_ctrl"] = qos_dict.get(
            QOSParams.enable_iops_ctrl.value, False
        )
        # 未提供的两个范围均以零占位，后续按粒度判断是否必填。
        kwargs["max_export_iops"] = qos_dict.get(QOSParams.max_export_iops.value, 0)
        kwargs["max_client_iops"] = qos_dict.get(QOSParams.max_client_iops.value, 0)
        # 通过构造器校验接口传入的每秒操作数。
        return cls(**kwargs)

    # 直接读取块内整数，操作次数无需带宽单位转换。
    @classmethod
    def from_qos_block(cls, qos_block: RawBlock) -> "QOSOpsControl":
        kwargs: dict[str, Any] = {}
        # 未声明启用时按关闭恢复，两个范围仍可分别读取。
        kwargs["enable_iops_ctrl"] = qos_block.values.get(
            QOSParams.enable_iops_ctrl.value, False
        )
        kwargs["max_export_iops"] = qos_block.values.get(
            QOSParams.max_export_iops.value, 0
        )
        kwargs["max_client_iops"] = qos_block.values.get(
            QOSParams.max_client_iops.value, 0
        )
        # 已存配置也要通过相同的操作数范围检查。
        return cls(**kwargs)

    # 组装临时操作数参数表，交给外层限流块合并。
    def to_qos_block(self) -> RawBlock:
        result = RawBlock("qos_ops_control")
        # 显式写出分项开关，零上限则省略。
        result.values[QOSParams.enable_iops_ctrl.value] = self.enable_iops_ctrl
        # 导出总上限非零才写入。
        if self.max_export_iops:
            result.values[QOSParams.max_export_iops.value] = self.max_export_iops
        # 客户端上限独立判断，允许两种粒度同时存在。
        if self.max_client_iops:
            result.values[QOSParams.max_client_iops.value] = self.max_client_iops
        return result

    # 接口返回整数次数，未设置的上限不占键。
    def to_dict(self) -> Dict[str, Any]:
        r: dict[str, Any] = {}
        r[QOSParams.enable_iops_ctrl.value] = self.enable_iops_ctrl
        # 保留非零导出总额，避免把未设置误作禁止操作。
        if self.max_export_iops:
            r[QOSParams.max_export_iops.value] = self.max_export_iops
        # 有客户端额度时再补充对应键。
        if self.max_client_iops:
            r[QOSParams.max_client_iops.value] = self.max_client_iops
        return r

    # 校验每秒操作数的设置范围与集群粒度是否一致。
    def qos_ops_checks(self, qos_type: QOSType) -> None:
        """Checks for enabling qos IOPS control"""
        params = {}
        d = vars(self)
        # 只提取以 iops 结尾的数值字段，排除启用开关。
        for key in d:
            if key.endswith("iops"):
                # 将属性名映射为配置键，供必填表和错误消息共用。
                params[QOSParams[key].value] = d[key]
        # 由枚举成员名选择导出、客户端或两者的必填集合。
        req_params = QOS_REQ_OPS_PARAMS[qos_type.name]
        allowed_params = []
        not_allowed_params = []
        # 逐项累积缺失和冲突，避免只报第一个问题。
        for key in params:
            # 所选范围必须提供非零次数。
            if key in req_params and params[key] == 0:
                allowed_params.append(key)
            # 其他范围不能额外指定非零次数。
            elif key not in req_params and params[key] != 0:
                not_allowed_params.append(key)
        # 任一不符都拒绝该组合，错误包含当前粒度。
        if allowed_params or not_allowed_params:
            raise Exception(
                f"When qos_type is {qos_type.name}, "
                f"{'attribute ' + ', '.join(allowed_params) + ' required' if allowed_params else ''} "
                f"{'attribute ' + ', '.join(not_allowed_params) + ' are not allowed' if not_allowed_params else ''}."
            )


# 统一表示集群默认限流和导出局部限流，按作用范围选择写出字段。
class QOS(object):
    # 装配总开关、同步参数和两个可独立更新的控制对象。
    def __init__(
        self,
        cluster_op: bool = False,
        enable_qos: bool = False,
        clust_qos_msg_interval: int = 0,
        qos_type: Optional[QOSType] = None,
        bw_obj: Optional[QOSBandwidthControl] = None,
        ops_obj: Optional[QOSOpsControl] = None,
    ) -> None:
        # 真表示集群默认块，假表示导出子块。
        self.cluster_op = cluster_op
        # 总开关决定关闭其中一项时是否还需维持限流。
        self.enable_qos = enable_qos
        # 同步间隔入内存前按毫秒校验，未设置归零。
        self.clust_qos_msg_interval: int = validate_clust_qos_msg_interval(clust_qos_msg_interval)
        # 粒度属于集群配置，导出块不单独声明。
        self.qos_type = qos_type
        # 带宽和操作数对象可以分别缺省。
        self.bw_obj = bw_obj
        self.ops_obj = ops_obj

    # 从接口字典读取控制参数，集群级字段仅在显式指定范围时生效。
    @classmethod
    def from_dict(cls, qos_dict: Dict[str, Any], cluster_op: bool = False) -> "QOS":
        kwargs: dict[str, Any] = {}
        # qos dict will have qos type as enum name
        # 导出配置忽略粒度和主机同步间隔。
        if cluster_op:
            qos_type = qos_dict.get(QOSParams.qos_type.value)
            # 接口传成员名，例如 PerShare，未知名称会使查表失败。
            if qos_type:
                kwargs["qos_type"] = QOSType[qos_type]
            # 间隔缺失时由构造器将空值归零。
            kwargs['clust_qos_msg_interval'] = qos_dict.get(QOSParams.clust_qos_msg_interval.value)
        # 总开关直接取输入值，不从两个分项反推。
        kwargs["enable_qos"] = qos_dict.get(QOSParams.enable_qos.value)
        # 两个控制对象从同一张表中分别提取自己的字段。
        kwargs["bw_obj"] = QOSBandwidthControl.from_dict(qos_dict)
        kwargs["ops_obj"] = QOSOpsControl.from_dict(qos_dict)
        # 汇合分项后统一检查同步间隔。
        return cls(cluster_op, **kwargs)

    # 从 Ganesha 原始节点恢复限流，作用范围由调用方传入。
    @classmethod
    def from_qos_block(cls, qos_block: RawBlock, cluster_op: bool = False) -> "QOS":
        kwargs: dict[str, Any] = {}
        # qos block will have qos type as enum value
        # 只有集群块才读取粒度和同步参数。
        if cluster_op:
            qos_type = qos_block.values.get(QOSParams.qos_type.value)
            # 持久化文本使用枚举值，例如 Per_Export，按值构造枚举。
            if qos_type:
                kwargs["qos_type"] = QOSType(qos_type)
            kwargs['clust_qos_msg_interval'] = qos_block.values.get(QOSParams.clust_qos_msg_interval.value)
        # 直接读取总开关，缺键时不会自动采用构造器的默认值。
        kwargs["enable_qos"] = qos_block.values.get(QOSParams.enable_qos.value)
        # 同一节点内平铺了两种控制字段，分别恢复数值类型。
        kwargs["bw_obj"] = QOSBandwidthControl.from_qos_block(qos_block)
        kwargs["ops_obj"] = QOSOpsControl.from_qos_block(qos_block)
        # 保留传入的作用范围，供后续写回选择块名。
        return cls(cluster_op, **kwargs)

    # 按作用范围生成单层配置块，控制对象不会变成子块。
    def to_qos_block(self) -> RawBlock:
        # 集群默认配置独立成块，导出配置使用 EXPORT 内的块名。
        if self.cluster_op:
            result = RawBlock(QOSParams.clust_block.value)
        else:
            result = RawBlock(QOSParams.export_block.value)
        # 两种作用范围都保存总开关。
        result.values[QOSParams.enable_qos.value] = self.enable_qos
        # 只有集群默认块可以写出限流粒度和同步间隔。
        if self.cluster_op:
            # 持久化需要枚举值，不能直接写接口成员名。
            if self.qos_type:
                result.values[QOSParams.qos_type.value] = self.qos_type.value
            # 零表示未设置，省略后交由服务端决定间隔。
            if self.clust_qos_msg_interval:
                result.values[QOSParams.clust_qos_msg_interval.value] = self.clust_qos_msg_interval
        # 有带宽对象时展开其开关和整数额度。
        if self.bw_obj and (res := self.bw_obj.to_qos_block()):
            result.values.update(res.values)
        # 将操作数参数并入同一个块，保留先前的带宽字段。
        if self.ops_obj and (res := self.ops_obj.to_qos_block()):
            result.values.update(res.values)
        return result

    # 构造接口字典，粒度切换为成员名，带宽可选择原始字节数字串。
    def to_dict(self, ret_bw_in_bytes: bool = False) -> Dict[str, Any]:
        r: Dict[str, Any] = {}
        r[QOSParams.enable_qos.value] = self.enable_qos
        # 导出查询不从此对象附带集群专属参数。
        if self.cluster_op:
            # 使用成员名让字典可由 from_dict 再次读取。
            if self.qos_type:
                r[QOSParams.qos_type.value] = self.qos_type.name
            # 只返回显式设置的非零毫秒值。
            if self.clust_qos_msg_interval:
                r[QOSParams.clust_qos_msg_interval.value] = self.clust_qos_msg_interval
        # 将调用方的单位偏好透传给带宽转换。
        if self.bw_obj and (res := self.bw_obj.to_dict(ret_bw_in_bytes)):
            r.update(res)
        # 操作次数无需单位切换，直接合并非空结果。
        if self.ops_obj and (res := self.ops_obj.to_dict()):
            r.update(res)
        return r

    # 单独禁用一个控制项前，根据另一项的当前状态计算新的总开关。
    def get_enable_qos_val(
        self, disable_bw: bool = False, disable_ops: bool = False
    ) -> bool:
        # 原总开关已关或没有指定禁用项时返回关闭。
        if not (self.enable_qos) or not (disable_bw or disable_ops):
            return False
        # check if ops control is enabled
        # 只关闭带宽时，仍启用的操作数控制需要保留总开关。
        if disable_bw and self.ops_obj and self.ops_obj.enable_iops_ctrl:
            return True
        # check if bandwidth control is enabled
        # 只关闭操作数时，同理检查现有带宽开关。
        if disable_ops and self.bw_obj and self.bw_obj.enable_bw_ctrl:
            return True
        # 没有其他启用项需要维持，总开关一起关闭。
        return False
