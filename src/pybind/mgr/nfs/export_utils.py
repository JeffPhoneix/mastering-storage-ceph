from typing import Any, Optional

from .cluster import NFSCluster
from .qos_conf import QOSType, QOSParams, QOSBandwidthControl, QOSOpsControl, QOS


# 校验批量应用导出时带宽开关、读写模式与限额的组合。
def export_dict_bw_checks(
    cluster_id: str, mgr_obj: Any, qos_enable: bool, qos_dict: dict
) -> None:
    # 保留开关缺失与显式关闭的区别。
    enable_bw_ctrl = qos_dict.get("enable_bw_control")
    # 合并模式把同一范围的读写带宽计入一个限额。
    combined_bw_ctrl = qos_dict.get("combined_rw_bw_control")
    # 按键名判断是否传参，即使值为零也算已提供。
    bandwith_param_exists = any(key.endswith("bw") for key in qos_dict)
    # 未给开关时仅拦截同时要求合并读写并提供带宽的情况。
    if enable_bw_ctrl is None:
        if combined_bw_ctrl and bandwith_param_exists:
            raise Exception(
                "Bandwidth control is not enabled but associated parameters exists"
            )
        # 其余缺省情况直接跳过后续数值检查。
        return
    # 未指定合并方式时按读写分开校验。
    if combined_bw_ctrl is None:
        combined_bw_ctrl = False
    # 导出自己的 QoS 总开关关闭时不能单独开启带宽控制。
    if not qos_enable and enable_bw_ctrl:
        raise Exception(
            "To enable bandwidth control, qos_enable and enable_bw_control should be true."
        )
    # 两个开关都要求布尔值，避免把非空字符串当成启用。
    if not (isinstance(enable_bw_ctrl, bool) and isinstance(combined_bw_ctrl, bool)):
        raise Exception(
            "Invalid values for the enable_bw_ctrl and combined_bw_ctrl parameters."
        )
    # if qos bandwidth control is disabled, then bandwidths should not be set and no need to bandwidth checks
    if not enable_bw_ctrl:
        # 显式关闭时连值为零的限额字段也不能携带。
        if bandwith_param_exists:
            raise Exception(
                "Bandwidths should not be passed when enable_bw_control is false."
            )
        return
    # 开启后至少要有带宽字段，具体必填项取决于集群策略。
    if enable_bw_ctrl and not bandwith_param_exists:
        raise Exception("Bandwidths should be set when enable_bw_control is true.")
    # 按导出和客户端分别构造限额，缺失方向用字符串零占位。
    bw_obj = QOSBandwidthControl(
        enable_bw_ctrl,
        combined_bw_ctrl,
        export_writebw=qos_dict.get(QOSParams.export_writebw.value, "0"),
        export_readbw=qos_dict.get(QOSParams.export_readbw.value, "0"),
        client_writebw=qos_dict.get(QOSParams.client_writebw.value, "0"),
        client_readbw=qos_dict.get(QOSParams.client_readbw.value, "0"),
        export_rw_bw=qos_dict.get(QOSParams.export_rw_bw.value, "0"),
        client_rw_bw=qos_dict.get(QOSParams.client_rw_bw.value, "0"),
    )
    # 用集群控制类型检查合并或分开的每秒字节数。
    export_qos_bw_checks(cluster_id, mgr_obj, bw_obj)


# 校验导出字典中每秒操作次数的开关与限额。
def export_dict_ops_checks(
    cluster_id: str, mgr_obj: Any, qos_enable: bool, qos_dict: dict
) -> None:
    # 此处只读取 IOPS 开关，未单独判断传入的 QoS 总开关。
    enable_iops_ctrl = qos_dict.get(QOSParams.enable_iops_ctrl.value)
    # 未声明开关时跳过该组，后面也不会查集群的 IOPS 策略。
    if enable_iops_ctrl is None:
        return
    # 拒绝用整数或字符串代替布尔开关。
    if not isinstance(enable_iops_ctrl, bool):
        raise Exception(
            f"Invalid values for the {QOSParams.enable_iops_ctrl.value} parameter"
        )
    # 后缀匹配只确认字段出现，数值范围由控制对象检查。
    ops_param_exists = any(key.endswith("iops") for key in qos_dict)
    # 显式禁用和提供次数上限互斥。
    if not enable_iops_ctrl:
        if ops_param_exists:
            raise Exception(
                f"IOPS count parameters should not be passed when {QOSParams.enable_iops_ctrl.value} is false."
            )
        return
    # 开启时要求至少出现一个次数参数。
    if enable_iops_ctrl and not ops_param_exists:
        raise Exception(
            f"IOPS count parameters should be set when {QOSParams.enable_iops_ctrl.value} is true."
        )
    # 分别取整个导出和单个客户端的每秒操作上限，缺省为零。
    ops_obj = QOSOpsControl(
        enable_iops_ctrl,
        max_export_iops=qos_dict.get(QOSParams.max_export_iops.value, 0),
        max_client_iops=qos_dict.get(QOSParams.max_client_iops.value, 0),
    )
    # 根据集群类型进一步检查两种上限的适用范围。
    export_qos_ops_checks(cluster_id, mgr_obj, ops_obj)


# 对比新旧导出配置，让未改动的历史限额能随其他字段一起提交。
def export_dict_qos_bw_ops_checks(
    cluster_id: str, mgr_obj: Any, qos_dict: dict, old_qos_block: dict = {}
) -> None:
    """Validate the qos block of dict passed to apply_export method"""
    # 即使准备沿用旧限额，提交的块也必须声明总开关。
    qos_enable = qos_dict.get("enable_qos")
    if qos_enable is None:
        raise Exception("The QoS block requires at least the enable_qos parameter")
    # 拒绝以字符串等非布尔值表示启停。
    if not isinstance(qos_enable, bool):
        raise Exception("Invalid value for the enable_qos parameter")
    # if cluster level bandwidth or ops control is disabled or qos type changed to PerClient
    # but old qos block still has those values we should accept it in apply command
    # 两组检查独立决定是否跳过，允许只修改其中一组。
    validate_bw = True
    validate_ops = True
    # 从目标集群读取当前策略，避免依据旧导出的类型推断。
    clust_qos_obj = get_cluster_qos_config(cluster_id, mgr_obj)
    if clust_qos_obj:
        # 集群已关闭控制或仅按客户端控制时，导出不能照常新增限额。
        if not clust_qos_obj.enable_qos or clust_qos_obj.qos_type == QOSType.PerClient:
            # 只有整个块原样提交才直接放行。
            if old_qos_block == qos_dict:
                return
        # 集群仍启用 QoS 但带宽子项明确关闭时，比较该组全部字段。
        if (
            clust_qos_obj.enable_qos
            and clust_qos_obj.bw_obj
            and not clust_qos_obj.bw_obj.enable_bw_ctrl
        ):
            keys = [
                QOSParams.export_writebw.value,
                QOSParams.export_readbw.value,
                QOSParams.client_writebw.value,
                QOSParams.client_readbw.value,
                QOSParams.export_rw_bw.value,
                QOSParams.client_rw_bw.value,
                QOSParams.enable_bw_ctrl.value,
                QOSParams.combined_bw_ctrl.value,
            ]
            # 开关、合并方式和所有限额均未变才跳过带宽检查。
            if all(old_qos_block.get(key) == qos_dict.get(key) for key in keys):
                validate_bw = False
        # 对已关闭的 IOPS 子项独立比较，带宽变化不影响此判断。
        if (
            clust_qos_obj.enable_qos
            and clust_qos_obj.ops_obj
            and not clust_qos_obj.ops_obj.enable_iops_ctrl
        ):
            keys = [
                QOSParams.max_export_iops.value,
                QOSParams.max_client_iops.value,
                QOSParams.enable_iops_ctrl.value,
            ]
            # 两级次数上限及开关未变时允许保留历史值。
            if all(old_qos_block.get(key) == qos_dict.get(key) for key in keys):
                validate_ops = False
    # 未获豁免的带宽字段仍须符合现有集群配置。
    if validate_bw:
        export_dict_bw_checks(cluster_id, mgr_obj, qos_enable, qos_dict)
    # 独立检查次数限制，避免带宽豁免连带跳过 IOPS。
    if validate_ops:
        export_dict_ops_checks(cluster_id, mgr_obj, qos_enable, qos_dict)


# 让直接启用和字典应用共用集群带宽约束。
def export_qos_bw_checks(
    cluster_id: str,
    mgr_obj: Any,
    bw_obj: QOSBandwidthControl,
    nfs_clust_obj: Any = None,
) -> None:
    """check cluster level qos bandwidth control is enabled to enable export level qos
    bandwidth control and validate bandwidths"""
    # 命令可传入已有集群管理器，字典路径按需构造。
    if not nfs_clust_obj:
        nfs_clust_obj = NFSCluster(mgr_obj)
    # 以 RADOS 中的集群级配置作为启用前提。
    clust_qos_obj = nfs_clust_obj.get_cluster_qos_config(cluster_id)
    # 缺少配置、总开关关闭或未开启带宽控制都会拒绝导出限额。
    if not clust_qos_obj or (
        clust_qos_obj
        and not (
            clust_qos_obj.enable_qos
            and clust_qos_obj.bw_obj
            and clust_qos_obj.bw_obj.enable_bw_ctrl
        )
    ):
        raise Exception(
            f"To configure bandwidth control for export, you must first enable bandwidth control at the cluster level for {cluster_id}."
        )
    # 仅在集群给出控制类型时检查该类型对应的数值组合。
    if clust_qos_obj.qos_type:
        # 纯客户端模式不支持额外的导出级带宽配置。
        if clust_qos_obj.qos_type == QOSType.PerClient:
            raise Exception(
                f"Export-level QoS bandwidth control cannot be enabled if the QoS type at the cluster {cluster_id} level is set to PerClient."
            )
        # 按共享范围和读写合并方式检查必需带宽。
        bw_obj.qos_bandwidth_checks(clust_qos_obj.qos_type)


# 确认集群允许设置导出级的每秒操作次数。
def export_qos_ops_checks(
    cluster_id: str, mgr_obj: Any, ops_obj: QOSOpsControl, nfs_clust_obj: Any = None
) -> None:
    """check cluster level qos IOPS is enabled to enable export level qos IOPS and validate IOPS count"""
    # 未传入集群管理器时复用当前 mgr 的 RADOS 连接。
    if not nfs_clust_obj:
        nfs_clust_obj = NFSCluster(mgr_obj)
    # 读取目标集群的 IOPS 子项和总开关。
    clust_qos_obj = nfs_clust_obj.get_cluster_qos_config(cluster_id)
    # 两级开关必须同时开启才可继续。
    if not clust_qos_obj or (
        clust_qos_obj
        and not (
            clust_qos_obj.enable_qos
            and clust_qos_obj.ops_obj
            and clust_qos_obj.ops_obj.enable_iops_ctrl
        )
    ):
        raise Exception(
            f"To configure IOPS control for export, you must first enable IOPS control at the cluster level {cluster_id}."
        )
    # 缺少类型时不会进入按作用范围校验的分支。
    if clust_qos_obj.qos_type:
        # 纯客户端模式无法为单个导出另设次数上限。
        if clust_qos_obj.qos_type == QOSType.PerClient:
            raise Exception(
                f"Export-level QoS IOPS control cannot be enabled if the QoS type at the cluster {cluster_id} level is set to PerClient."
            )
        # 由集群类型决定需要导出上限、客户端上限还是两者。
        ops_obj.qos_ops_checks(clust_qos_obj.qos_type)


# 为字典校验读取指定命名空间的 QoS，未配置时返回空值。
def get_cluster_qos_config(cluster_id: str, mgr_obj: Any) -> Optional[QOS]:
    nfs_clust_obj = NFSCluster(mgr_obj)
    # 委托集群管理器解析 Ganesha 配置块。
    return nfs_clust_obj.get_cluster_qos_config(cluster_id)
