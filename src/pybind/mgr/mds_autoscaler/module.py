"""
Automatically scale MDSs based on status of the file-system using the FSMap
"""

import logging
from typing import Any, Optional
from mgr_module import MgrModule, NotifyType
from orchestrator._interface import MDSSpec, ServiceSpec
import orchestrator
import copy

from .cli import MDSAutoscalerCLICommand

log = logging.getLogger(__name__)


# 活跃 mgr 收到文件系统映射更新后，通过编排器调整各 MDS 服务的目标实例数。
class MDSAutoscaler(orchestrator.OrchestratorClientMixin, MgrModule):
    # mgr 从这里收集模块命令，自动调节由下方订阅的通知触发。
    CLICommand = MDSAutoscalerCLICommand
    """
    MDS autoscaler.
    """
    # mgr 加载模块时读取此列表，只为本模块排队投递 FSMap 通知。
    NOTIFY_TYPES = [NotifyType.fs_map]

    # 让模块和编排器客户端共用当前 mgr 实例。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 先初始化读取集群状态和调用其他模块所需的 mgr 接口。
        MgrModule.__init__(self, *args, **kwargs)
        # 客户端经此实例选择编排后端并转发查询和更新。
        self.set_mgr(self)

    # 查询文件系统对应的 MDS 服务，区分未找到服务和查询失败。
    def get_service(self, fs_name: str) -> Optional[orchestrator.ServiceDescription]:
        # 编排器用服务类型和文件系统名组成完整服务名。
        service = f"mds.{fs_name}"
        # 按类型和全名筛选并请求刷新，cephadm 会唤醒后台循环，查询本身不等待刷新完成。
        completion = self.describe_service(service_type='mds',
                                           service_name=service,
                                           refresh=True)
        # 先重新抛出结果中封装的后端异常，避免把错误当成空列表。
        orchestrator.raise_if_exception(completion)
        # 完整服务名已限定目标，有匹配时只取第一份描述。
        if completion.result:
            return completion.result[0]
        # 空结果交给调用方跳过，本模块不据此新建服务。
        return None

    # 为同一服务构造新规格，服务身份沿用原规格，不从 fs_name 重新推导。
    def update_daemon_count(self, spec: ServiceSpec, fs_name: str, abscount: int) -> MDSSpec:
        # 深拷贝放置规则以保留主机等约束，同时隔离对原服务描述的修改。
        ps = copy.deepcopy(spec.placement)
        # 写入调节后的实例总数，扩容和缩容都使用绝对值。
        ps.count = abscount
        # 只传入类型、标识和放置规则，原规格的 config、unmanaged 等字段回到构造默认值。
        newspec = MDSSpec(service_type=spec.service_type,
                          service_id=spec.service_id,
                          placement=ps)
        # 此处仅返回候选规格，由调用方提交给编排器。
        return newspec

    # 从本轮映射读取目标文件系统希望保留的备用 MDS 数。
    def get_required_standby_count(self, fs_map: dict, fs_name: str) -> int:
        # 调用方须传入枚举文件系统时使用的映射。
        assert fs_map is not None
        # 每个文件系统有独立的 MDSMap，按名称查找对应的备用需求。
        for fs in fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == fs_name:
                # MDSMap 导出时已将负值归零，这里直接取目标值，不统计现有备用实例。
                return fs['mdsmap']['standby_count_wanted']
        # 名称取自同一份映射，查无此名说明调用前提被破坏。
        assert False

    # 从同一份映射读取文件系统配置的活跃 MDS 秩上限。
    def get_required_max_mds(self, fs_map: dict, fs_name: str) -> int:
        # 缺少映射时无法推算活跃实例的容量需求。
        assert fs_map is not None
        # 逐项匹配文件系统名，避免套用其他文件系统的上限。
        for fs in fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == fs_name:
                # 即使部分秩尚未激活，也按配置上限预留实例。
                return fs['mdsmap']['max_mds']
        # 找不到本轮枚举出的名称时触发断言，不能用零代替上限。
        assert False

    # 核对单个文件系统的容量需求，仅在已有服务的目标数量不符时提交变更。
    def verify_and_manage_mds_instance(self, fs_map: dict, fs_name: str) -> None:
        # 在访问编排器前检查本轮计算依赖的映射。
        assert fs_map is not None

        try:
            # 先取得编排器保存的服务规格，确定是否有可调整的数量。
            svc = self.get_service(fs_name)
            # FSMap 中存在文件系统并不保证编排器中已有对应服务。
            if not svc:
                self.log.info(f"fs {fs_name}: no service defined; skipping")
                return
            # 未指定总数或总数为零时都跳过，避免给仅靠主机规则放置的服务强加数量。
            if not svc.spec.placement.count:
                self.log.info(f"fs {fs_name}: service does not specify a count; skipping")
                return

            # 备用需求按文件系统配置取值，不扣减已经运行的备用实例。
            standbys_required = self.get_required_standby_count(fs_map, fs_name)
            # 用同一快照中的活跃秩上限，避免混用两次更新的配置。
            max_mds = self.get_required_max_mds(fs_map, fs_name)
            # 同一 MDS 服务同时为活跃秩和备用角色提供实例。
            want = max_mds + standbys_required

            self.log.info(f"fs {fs_name}: "
                          f"max_mds={max_mds} "
                          f"standbys_required={standbys_required}, "
                          f"count={svc.spec.placement.count}")

            # 比较的是规格目标，即使运行数尚未追上，相同目标也无需重复提交。
            if want == svc.spec.placement.count:
                return

            self.log.info(f"fs {fs_name}: adjusting daemon count from {svc.spec.placement.count} to {want}")
            # 以查询到的放置规则为基础替换目标总数。
            newspec = self.update_daemon_count(svc.spec, fs_name, want)
            # cephadm 接受更新时保存规格并唤醒后台循环，实例增减由该循环执行。
            completion = self.apply_mds(newspec)
            # 检查本次提交是否报错，成功返回时尚不能断定实例已全部就绪。
            orchestrator.raise_if_exception(completion)
        # 仅捕获编排器这类错误，记录后继续检查下一个文件系统，后续通知可再次核对。
        except orchestrator.OrchestratorError as e:
            self.log.exception(f"fs {fs_name}: exception while updating service: {e}")
            pass

    # mgr 在模块的通知队列中执行此回调，FSMap 通知的 notify_id 为空。
    def notify(self, notify_type: NotifyType, notify_id: str) -> None:
        # 其他类型的事件不触发服务查询。
        if notify_type != NotifyType.fs_map:
            return
        # 回调出队时重新读取 mgr 的映射快照，此时可能已有更新的版本。
        fs_map = self.get('fs_map')
        # 没有可用映射时结束本轮，不据此缩减服务。
        if not fs_map:
            return

        # we don't know for which fs config has been changed
        # 通知未指明变更范围，逐个检查快照中仍存在的文件系统。
        for fs in fs_map['filesystems']:
            # 同一个名称既用于拼接服务名，也用于查找该文件系统的两项配置。
            fs_name = fs['mdsmap']['fs_name']
            # 本轮复用这份快照，逐个向编排器查询并按需提交。
            self.verify_and_manage_mds_instance(fs_map, fs_name)
