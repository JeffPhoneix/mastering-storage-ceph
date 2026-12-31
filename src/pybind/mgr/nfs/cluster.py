import ipaddress
import json
import logging
import re
import socket
from typing import cast, Dict, List, Any, Optional, Tuple, TYPE_CHECKING, Union

from mgr_module import NFS_POOL_NAME as POOL_NAME
from ceph.deployment.service_spec import (
    IngressSpec,
    NFSServiceSpec,
    PlacementSpec,
    ServiceSpec,
)
from object_format import ErrorResponse

import orchestrator
from orchestrator.module import IngressType

from .exception import NFSInvalidOperation, ClusterNotFound, NFSObjectNotFound
from .utils import (
    ManualRestartRequired,
    NonFatalError,
    available_clusters,
    conf_obj_name,
    get_nfs_spec_for_cluster,
    restart_nfs_service,
    redeploy_nfs_service,
    user_conf_obj_name,
    USER_CONF_PREFIX,
    qos_conf_obj_name,
    normalize_auth_entity,
    entity_belongs_to_nfs_cluster)
from .rados_utils import NFSRados
from .ganesha_conf import format_block, GaneshaConfParser
from .qos_conf import (
    QOS,
    QOSType,
    QOSBandwidthControl,
    QOSOpsControl,
    QOSParams,
    validate_clust_qos_msg_interval)

if TYPE_CHECKING:
    from nfs.module import Module
    from mgr_module import MgrModule


log = logging.getLogger(__name__)

# 未指定轮换范围时提示调用方显式选择，避免默认改动整个集群。
ROTATE_KEY_SELECTION_REQUIRED = (
    "no keys selected for rotation. Rotating cephx keys must be requested "
    "explicitly, so pass exactly one of:\n"
    "  --all-daemon-and-export-keys: rotate every auth entity belonging to NFS "
    "cluster {cluster_id}, that is the daemon keyrings and the CephFS "
    "export keyrings\n"
    "  --auth-entities <entity> [<entity>...]: rotate only the listed entities. "
    "The names must match the entity names reported by `ceph auth ls` and must "
    "belong to NFS cluster {cluster_id}\n"
    "Note that rotating a subset leaves the cluster with a mix of old and new "
    "keys"
)


# 将守护进程上报的有序端口映射到单个后端的连接信息。
def _backend_ports_from_daemon(ports: Optional[List[int]]) -> Dict[str, Optional[int]]:
    """Map NFS daemon ports to named fields.

    NFSServiceSpec.get_port_start() orders ports as:
    data/nfs, monitoring, cluster_qos, and optionally rdma. Colocated
    daemons can use different values than the base service-spec ports, so
    callers should prefer these per-daemon values over the cluster spec.
    """
    # 未上报端口时仍保留数据端口字段，值为空。
    port_list = list(ports or [])
    result: Dict[str, Optional[int]] = {
        'port': port_list[0] if port_list else None,
    }
    # 第二项属于 Ganesha 监控端口，短列表不补造此字段。
    if len(port_list) > 1:
        result['monitoring_port'] = port_list[1]
    # 跳过下标二的集群 QoS 端口，第四项才是可选的 RDMA 端口。
    if len(port_list) > 3:
        result['rdma_port'] = port_list[3]
    return result


# 判断用户配置能否仅靠公共对象的变更通知重新加载。
def _is_log_only_config(nfs_config: str) -> bool:
    """Return True if nfs_config contains only LOG block(s).

    NFS-Ganesha picks up LOG changes via RADOS watch/notify without
    requiring a daemon restart.  If the config is empty, unparseable,
    or contains any non-LOG top-level block, return False so the caller
    falls back to the safe restart path.
    """
    try:
        # 按 Ganesha 语法提取顶层块，避免把嵌套的 LOG 当作完整配置。
        blocks = GaneshaConfParser(nfs_config).parse()
    # 解析失败只影响是否重启的选择，调用方已执行对象变更。
    except Exception:
        log.warning("Failed to parse user config, assuming restart is needed")
        return False
    # 排除空列表，防止后面的全称判断对空配置返回真。
    if not blocks:
        return False
    block_names = [b.block_name for b in blocks]
    log.debug("Parsed user config blocks: %s", block_names)
    # 混入任一其他顶层块都需要走重启路径。
    return all(name == 'LOG' for name in block_names)


# 将编排器提供的主机地址解析为后端可用的单个 IP。
def resolve_ip(hostname: str) -> str:
    # Tolerate the legacy mgr/rook get_hosts() format ("<ip>/<hostname>"),
    # which older Rook backends may still produce; take just the address.
    hostname = hostname.split("/")[0]
    try:
        # 只查流式套接字地址，无需解析服务端口。
        r = socket.getaddrinfo(hostname, None, flags=socket.AI_CANONNAME,
                               type=socket.SOCK_STREAM)
        # pick first v4 IP, if present
        for a in r:
            # 地址元组的第五项包含套接字地址，首元素为 IP。
            if a[0] == socket.AF_INET:
                return a[4][0]
        # 未找到 IPv4 时沿用解析器返回的首个地址。
        return r[0][4][0]
    except socket.gaierror as e:
        # 将名称解析失败转成 NFS 业务错误，外层按集群记录失败。
        raise NFSInvalidOperation(f"Cannot resolve IP for host {hostname}: {e}")


# 根据 mgr 当前可见的 OSDMap 决定是否初始化共享配置池。
def create_ganesha_pool(mgr: 'MgrModule') -> None:
    pool_list = [p['pool_name'] for p in mgr.get_osdmap().dump().get('pools', [])]
    # 已有池直接复用，此处不会为已有池补设应用标签。
    if POOL_NAME not in pool_list:
        # 先等待建池命令成功，失败时不继续标记应用。
        mgr.check_mon_command({'prefix': 'osd pool create',
                               'pool': POOL_NAME,
                               'yes_i_really_mean_it': True})
        # 单独向监视器登记 nfs 应用，两条命令之间没有回滚。
        mgr.check_mon_command({'prefix': 'osd pool application enable',
                               'pool': POOL_NAME,
                               'app': 'nfs'})
        log.debug("Successfully created nfs-ganesha pool %s", POOL_NAME)


# 将服务规格中的集群 QoS 字典转换为 Ganesha 配置对象。
def config_cluster_qos_from_dict(
    mgr: 'MgrModule',
    cluster_id: str,
    qos_dict: Dict[str, Union[str, bool, int]],
    update_existing_obj: bool = False,
) -> None:
    qos_type = qos_dict.get(QOSParams.qos_type.value)
    # 未声明控制范围就无法判断哪些限额应当生效。
    if not qos_type:
        raise NFSInvalidOperation('qos_type is not specified in qos dict')
    # 按枚举成员名选择共享级、客户端级或两者组合。
    qos_type = QOSType[str(qos_type)]
    # 消息间隔以毫秒计，零表示未指定。
    clust_qos_msg_interval = int(qos_dict.get(QOSParams.clust_qos_msg_interval.value, 0))
    # 带宽开关决定是否构造限额，合并开关决定是否区分读写。
    enable_bw_ctrl = qos_dict.get(QOSParams.enable_bw_ctrl.value)
    combined_bw_ctrl = qos_dict.get(QOSParams.combined_bw_ctrl.value)
    # IOPS 控制可独立于带宽控制启用。
    enable_iops_ctrl = qos_dict.get(QOSParams.enable_iops_ctrl.value)
    bw_obj = ops_obj = None
    # 只为启用的带宽组解析每个范围的读写值和合计值。
    if enable_bw_ctrl:
        bw_obj = QOSBandwidthControl(
            bool(enable_bw_ctrl),
            bool(combined_bw_ctrl),
            export_writebw=str(qos_dict.get(QOSParams.export_writebw.value, "0")),
            export_readbw=str(qos_dict.get(QOSParams.export_readbw.value, "0")),
            client_writebw=str(qos_dict.get(QOSParams.client_writebw.value, "0")),
            client_readbw=str(qos_dict.get(QOSParams.client_readbw.value, "0")),
            export_rw_bw=str(qos_dict.get(QOSParams.export_rw_bw.value, "0")),
            client_rw_bw=str(qos_dict.get(QOSParams.client_rw_bw.value, "0")),
        )
        # 按控制范围检查带宽组合后再允许写入。
        bw_obj.qos_bandwidth_checks(qos_type)
    # 将每秒操作数转为整数，缺少的范围用零占位。
    if enable_iops_ctrl:
        ops_obj = QOSOpsControl(
            bool(enable_iops_ctrl),
            max_export_iops=int(qos_dict.get(QOSParams.max_export_iops.value, 0)),
            max_client_iops=int(qos_dict.get(QOSParams.max_client_iops.value, 0)),
        )
        # 检查当前控制类型所要求的次数上限。
        ops_obj.qos_ops_checks(qos_type)

    # 从规格重建完整块，是否已有公共引用由调用方显式传入。
    write_cluster_qos_obj(
        mgr=mgr,
        cluster_id=cluster_id,
        qos_obj=None,
        enable_qos=True,
        clust_qos_msg_interval=clust_qos_msg_interval,
        qos_type=qos_type,
        bw_obj=bw_obj,
        ops_obj=ops_obj,
        update_existing_obj=update_existing_obj
    )


# 把集群 QoS 写入独立对象，并在首次创建时接入公共配置。
def write_cluster_qos_obj(
    mgr: 'MgrModule',
    cluster_id: str,
    qos_obj: Optional[QOS],
    enable_qos: bool,
    clust_qos_msg_interval: int = 0,
    qos_type: Optional[QOSType] = None,
    bw_obj: Optional[QOSBandwidthControl] = None,
    ops_obj: Optional[QOSOpsControl] = None,
    update_existing_obj: bool = False
) -> None:
    # 区分传入旧对象和仅由调用方声明覆盖已有对象两种情形。
    qos_obj_exists = False
    if not qos_obj:
        log.debug(f"Creating new QoS block for cluster {cluster_id}")
        # 首个真值标明集群级配置，使控制类型和消息间隔参与序列化。
        qos_obj = QOS(True, enable_qos, clust_qos_msg_interval, qos_type, bw_obj, ops_obj)
    else:
        log.debug(f"Updating existing QoS block for cluster {cluster_id}")
        # 在已有对象上修改公共字段，保留未提供的控制组。
        qos_obj_exists = True
        qos_obj.enable_qos = enable_qos
        # 间隔为零表示未设置，非零值必须在 100 到 300 毫秒之间。
        qos_obj.clust_qos_msg_interval = validate_clust_qos_msg_interval(clust_qos_msg_interval)
        qos_obj.qos_type = qos_type
        # 提供关闭状态的带宽对象也会替换旧组，省略才保留。
        if bw_obj:
            qos_obj.bw_obj = bw_obj
        # 次数控制单独替换，避免修改带宽时丢失次数上限。
        if ops_obj:
            qos_obj.ops_obj = ops_obj

    # 先生成 Ganesha 文本，再按集群名选定 RADOS 命名空间。
    qos_config = format_block(qos_obj.to_qos_block())
    rados_obj = NFSRados(mgr.rados, cluster_id)
    # 新对象需追加公共配置中的 URL 并通知监听者。
    if not qos_obj_exists and not update_existing_obj:
        rados_obj.write_obj(qos_config, qos_conf_obj_name(cluster_id),
                            conf_obj_name(cluster_id))
    else:
        # 覆盖时沿用原引用且不发通知，命令路径在写入后另行请求重启。
        rados_obj.update_obj(qos_config, qos_conf_obj_name(cluster_id),
                             conf_obj_name(cluster_id), should_notify=False)
    log.debug(f"Successfully saved {cluster_id}s QOS bandwidth control config: \n {qos_config}")


# 将模块收到的集群请求分别交给编排器、监视器和配置池。
class NFSCluster:
    # 绑定提供编排接口及导出管理器的 NFS 模块实例。
    def __init__(self, mgr: 'Module') -> None:
        # 同一模块实例还提供访问配置池的 RADOS 连接。
        self.mgr = mgr

    # 根据客户端入口模式生成后端及可选的入口服务规格。
    def _call_orch_apply_nfs(
            self,
            cluster_id: str,
            placement: Optional[str] = None,
            virtual_ip: Optional[str] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            cluster_qos_config: Optional[Dict[str, Union[str, bool, int]]] = None,
            enable_nfsv3: bool = False,
            enable_nfs_metrics: bool = False,
            kmip_cert: Optional[str] = None,
            kmip_key: Optional[str] = None,
            kmip_ca_cert: Optional[str] = None,
            kmip_host_list: Optional[List[Union[str, Dict[str, Union[str, int]]]]] = None,
            ssl: bool = False,
            ssl_cert: Optional[str] = None,
            ssl_key: Optional[str] = None,
            ssl_ca_cert: Optional[str] = None,
            tls_ktls: bool = False,
            tls_debug: bool = False,
            tls_min_version: Optional[str] = None,
            tls_ciphers: Optional[str] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: bool = False,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
            clients_per_pool: Optional[int] = None,
    ) -> None:
        # 未给出有效的非零端口时沿用 NFS 默认端口。
        if not port:
            port = 2049   # default nfs port
        # 创建入口前已校验虚拟地址与入口开关成对出现。
        if virtual_ip:
            # nfs + ingress
            # run NFS on non-standard port
            if not ingress_mode:
                ingress_mode = IngressType.default
            # 将默认模式归一化后再决定代理协议和端口分配。
            ingress_mode = ingress_mode.canonicalize()
            # 后端和入口可以使用不同的主机集合。
            pspec = PlacementSpec.from_string(placement)
            ingress_pspec = PlacementSpec.from_string(ingress_placement) if ingress_placement else None
            # 仅漂移虚拟地址时限制后端及显式指定的入口各为一个实例。
            if ingress_mode == IngressType.keepalive_only:
                # enforce count=1 for nfs over keepalive only
                pspec.count = 1
                if ingress_pspec:
                    ingress_pspec.count = 1

            # 代理占用客户端端口，后端先按固定偏移另选监听端口。
            ganesha_port = 10000 + port  # semi-arbitrary, fix me someday
            frontend_port: Optional[int] = port
            # 默认由入口持有虚拟地址，后端无需直接绑定。
            virtual_ip_for_ganesha: Optional[str] = None
            keepalive_only: bool = False
            enable_haproxy_protocol: bool = False
            # 使用代理协议时前后端必须同时开启该选项。
            if ingress_mode == IngressType.haproxy_protocol:
                enable_haproxy_protocol = True
            # 仅使用地址漂移时由 Ganesha 直接监听去掉前缀长度的地址。
            elif ingress_mode == IngressType.keepalive_only:
                keepalive_only = True
                virtual_ip_for_ganesha = virtual_ip.split('/')[0]
                ganesha_port = port
                # 没有代理监听器，入口规格不再占用前端端口。
                frontend_port = None

            # 后端规格携带集群标识、协议、密钥管理和网络绑定参数。
            spec = NFSServiceSpec(service_type='nfs', service_id=cluster_id,
                                  placement=pspec,
                                  # use non-default port so we don't conflict with ingress
                                  port=ganesha_port,
                                  virtual_ip=virtual_ip_for_ganesha,
                                  enable_haproxy_protocol=enable_haproxy_protocol,
                                  cluster_qos_config=cluster_qos_config,
                                  enable_nfsv3=enable_nfsv3,
                                  enable_nfs_metrics=enable_nfs_metrics,
                                  kmip_cert=kmip_cert,
                                  kmip_key=kmip_key,
                                  kmip_ca_cert=kmip_ca_cert,
                                  kmip_host_list=kmip_host_list,
                                  ssl=ssl,
                                  ssl_cert=ssl_cert,
                                  ssl_key=ssl_key,
                                  ssl_ca_cert=ssl_ca_cert,
                                  tls_ktls=tls_ktls,
                                  tls_debug=tls_debug,
                                  tls_min_version=tls_min_version,
                                  tls_ciphers=tls_ciphers,
                                  ip_addrs=ip_addrs,
                                  monitoring_ip_addrs=monitoring_ip_addrs,
                                  monitoring_port=monitoring_port,
                                  enable_rdma=enable_rdma,
                                  rdma_port=rdma_port,
                                  networks=networks,
                                  # 将每个文件系统的客户端池目标大小传给服务规格。
                                  clients_per_pool=clients_per_pool)
            # 先提交后端规格，返回结果只用于检查编排请求是否报错。
            completion = self.mgr.apply_nfs(spec)
            # 后端失败即停止，避免继续创建依赖它的入口。
            orchestrator.raise_if_exception(completion)
            # 入口通过完整服务名关联后端，未单独指定布局时沿用后端布局。
            ispec = IngressSpec(service_type='ingress',
                                service_id='nfs.' + cluster_id,
                                backend_service='nfs.' + cluster_id,
                                placement=ingress_pspec or pspec,
                                frontend_port=frontend_port,
                                # 入口监控端口按客户端端口偏移，与后端监控端口分开。
                                monitor_port=7000 + port,   # semi-arbitrary, fix me someday
                                virtual_ip=virtual_ip,
                                keepalive_only=keepalive_only,
                                enable_haproxy_protocol=enable_haproxy_protocol)
            # 单独提交入口，失败时此处不会撤销已提交的后端。
            completion = self.mgr.apply_ingress(ispec)
            orchestrator.raise_if_exception(completion)
        else:
            # standalone nfs
            # 无虚拟地址时后端直接使用客户端端口，无需再创建入口。
            spec = NFSServiceSpec(service_type='nfs', service_id=cluster_id,
                                  placement=PlacementSpec.from_string(placement),
                                  port=port,
                                  cluster_qos_config=cluster_qos_config,
                                  enable_nfsv3=enable_nfsv3,
                                  enable_nfs_metrics=enable_nfs_metrics,
                                  kmip_cert=kmip_cert,
                                  kmip_key=kmip_key,
                                  kmip_ca_cert=kmip_ca_cert,
                                  kmip_host_list=kmip_host_list,
                                  ssl=ssl,
                                  ssl_cert=ssl_cert,
                                  ssl_key=ssl_key,
                                  ssl_ca_cert=ssl_ca_cert,
                                  tls_ktls=tls_ktls,
                                  tls_debug=tls_debug,
                                  tls_min_version=tls_min_version,
                                  tls_ciphers=tls_ciphers,
                                  ip_addrs=ip_addrs,
                                  monitoring_ip_addrs=monitoring_ip_addrs,
                                  monitoring_port=monitoring_port,
                                  enable_rdma=enable_rdma,
                                  rdma_port=rdma_port,
                                  networks=networks,
                                  clients_per_pool=clients_per_pool)
            # 只提交 NFS 服务，编排错误向创建流程传播。
            completion = self.mgr.apply_nfs(spec)
            orchestrator.raise_if_exception(completion)
        log.debug("Successfully deployed nfs daemons with cluster id %s and placement %s",
                  cluster_id, placement)

    # 从现有规格准备一次局部修改，返回前先校验，期间不提交服务变更。
    def prepare_cluster_update(
            self,
            existing_nfs: NFSServiceSpec,
            existing_ingress: Optional[IngressSpec],
            cluster_id: str,
            placement: Optional[str] = None,
            virtual_ip: Optional[str] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            enable_nfsv3: Optional[bool] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: Optional[bool] = None,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
    ) -> Tuple[NFSServiceSpec, Optional[IngressSpec]]:
        """Build an updated NFS spec from the deployed spec.

        Fields the editor does not send, such as TLS, KMIP, metrics, and
        monitoring address bindings, stay as they are. Only the requested
        placement, protocol, and ingress settings are replaced.
        """
        # 通过规格序列化往返获得副本，原对象可供失败恢复使用。
        spec = cast(NFSServiceSpec, ServiceSpec.from_json(existing_nfs.to_json()))
        # Prefer an explicit port. If omitted, reuse the deployed ingress
        # frontend when HA is present; otherwise keep the NFS service port.
        # Do not infer by subtracting 10000 (standalone listeners above 10000
        # are valid).
        stored_port = getattr(spec, 'port', None)
        if port:
            client_port = port
        # 代理模式优先复用入口端口，避免在后端端口上再次叠加偏移。
        elif existing_ingress is not None and not existing_ingress.keepalive_only:
            client_port = existing_ingress.frontend_port or 2049
        else:
            # 直连时使用原服务端口，缺失才回退到 2049。
            client_port = stored_port or 2049
        # 仅替换显式传入的布局，其他字段同样区分省略和清空。
        if placement is not None:
            spec.placement = PlacementSpec.from_string(placement)
        # 空列表可清除原网络限制。
        if networks is not None:
            spec.networks = networks
        # 空映射可移除原有按主机指定的绑定。
        if ip_addrs is not None:
            spec.ip_addrs = ip_addrs
        # 将监控端口转为整数，保持与规格字段类型一致。
        if monitoring_port is not None:
            spec.monitoring_port = int(monitoring_port)
        # 显式传入假值可以关闭 RDMA，端口可另行修改。
        if enable_rdma is not None:
            spec.enable_rdma = enable_rdma
        if rdma_port is not None:
            spec.rdma_port = int(rdma_port)
        # 允许单独切换 NFSv3 支持而不覆盖其他协议设置。
        if enable_nfsv3 is not None:
            spec.enable_nfsv3 = enable_nfsv3

        # 未生成入口规格时由上层决定是否需要移除旧入口。
        updated_ingress: Optional[IngressSpec] = None
        # 此处收到的是上层合并现有配置后得到的有效虚拟地址。
        if virtual_ip:
            if not ingress_mode:
                # Partial updates reuse the deployed VIP without sending mode.
                # Keep the existing ingress type; default only when adding HA.
                # 从旧规格的两个标志还原模式，地址漂移优先于代理协议。
                if existing_ingress is not None:
                    if existing_ingress.keepalive_only:
                        ingress_mode = IngressType.keepalive_only
                    elif existing_ingress.enable_haproxy_protocol:
                        ingress_mode = IngressType.haproxy_protocol
                    else:
                        ingress_mode = IngressType.haproxy_standard
                else:
                    # 新增入口且未指定模式时才选用默认值。
                    ingress_mode = IngressType.default
            # 统一模式后重算前后端必须一致的选项。
            ingress_mode = ingress_mode.canonicalize()
            # 未指定入口布局时暂留空值，以便保留已有专用主机。
            ingress_pspec = (PlacementSpec.from_string(ingress_placement)
                             if ingress_placement else None)
            keepalive_only = ingress_mode == IngressType.keepalive_only
            enable_haproxy_protocol = ingress_mode == IngressType.haproxy_protocol
            # 切到仅漂移地址时收紧实例数，并让后端直接接收客户端连接。
            if keepalive_only:
                spec.placement.count = 1
                if ingress_pspec:
                    ingress_pspec.count = 1
                spec.port = client_port
                # 后端只绑定地址，入口仍保留完整的网络前缀。
                spec.virtual_ip = virtual_ip.split('/')[0]
                spec.enable_haproxy_protocol = False
                # 清除与虚拟地址直接绑定冲突的网络及逐主机地址。
                spec.networks = []
                spec.ip_addrs = None
                frontend_port = None
            else:
                # 代理模式下虚拟地址归入口所有，后端改用偏移端口。
                spec.port = 10000 + client_port
                spec.virtual_ip = None
                spec.enable_haproxy_protocol = enable_haproxy_protocol
                frontend_port = client_port

            # Only replace ingress placement when the caller sent one. Omission
            # must keep dedicated ingress hosts; "same as NFS" is an explicit send.
            # 复制已有入口以保留本次未传入的其他服务属性。
            if existing_ingress is not None:
                updated_ingress = cast(
                    IngressSpec, ServiceSpec.from_json(existing_ingress.to_json()))
                updated_ingress.virtual_ip = virtual_ip
                # 只有显式布局才替换原主机集合。
                if ingress_pspec is not None:
                    updated_ingress.placement = ingress_pspec
                # 复用旧布局时也要落实仅漂移模式的单实例限制。
                elif keepalive_only and updated_ingress.placement is not None:
                    updated_ingress.placement.count = 1
                # 重新关联目标后端，并同步代理协议和漂移模式。
                updated_ingress.backend_service = 'nfs.' + cluster_id
                updated_ingress.keepalive_only = keepalive_only
                updated_ingress.enable_haproxy_protocol = enable_haproxy_protocol
                # Always apply the derived frontend port so an edit that changes
                # only the service port is not skipped by an equality check.
                # Keep a configured monitor port; the editor cannot set it.
                updated_ingress.frontend_port = frontend_port
                # 仅在原入口缺少监控端口时按偏移生成。
                if updated_ingress.monitor_port is None:
                    updated_ingress.monitor_port = 7000 + client_port
            else:
                # 首次增加入口时默认跟随后端布局。
                updated_ingress = IngressSpec(
                    service_type='ingress',
                    service_id='nfs.' + cluster_id,
                    backend_service='nfs.' + cluster_id,
                    placement=ingress_pspec or spec.placement,
                    frontend_port=frontend_port,
                    monitor_port=7000 + client_port,
                    virtual_ip=virtual_ip,
                    keepalive_only=keepalive_only,
                    enable_haproxy_protocol=enable_haproxy_protocol)
        else:
            # 无入口且未传端口时保留副本中的端口，即使原来使用代理。
            if port:
                spec.port = port
            # 清除原入口模式遗留的虚拟地址和代理协议标记。
            spec.virtual_ip = None
            spec.enable_haproxy_protocol = False

        # 在调用方移除或提交任何服务前检查两份规格。
        spec.validate()
        if updated_ingress is not None:
            updated_ingress.validate()
        return spec, updated_ingress

    # 按后端在先的顺序提交准备好的服务变更。
    def apply_prepared_cluster_update(
            self,
            nfs_spec: NFSServiceSpec,
            ingress_spec: Optional[IngressSpec],
    ) -> None:
        # 编排器接受规格与所有守护进程完成切换是两个阶段。
        completion = self.mgr.apply_nfs(nfs_spec)
        # 先抛出后端错误，让显式关闭入口的调用方有机会恢复原入口。
        orchestrator.raise_if_exception(completion)
        # 仅在需要新建或更新入口时继续，空值不会触发删除。
        if ingress_spec is not None:
            completion = self.mgr.apply_ingress(ingress_spec)
            # 入口提交失败向上传播，已提交的后端不会自动回滚。
            orchestrator.raise_if_exception(completion)

    # 初始化该命名空间下供 Ganesha 引用的公共配置对象。
    def create_empty_rados_obj(self, cluster_id: str) -> None:
        common_conf = conf_obj_name(cluster_id)
        # 全量写入空内容，已有同名对象的引用也会被清空。
        self._rados(cluster_id).write_obj('', conf_obj_name(cluster_id))
        log.info("Created empty object:%s", common_conf)

    # 清除集群命名空间中的全部对象，包括导出和用户配置。
    def delete_config_obj(self, cluster_id: str) -> None:
        self._rados(cluster_id).remove_all_obj()
        log.info("Deleted %s object and all objects in %s",
                 conf_obj_name(cluster_id), cluster_id)

    # 校验创建参数，准备配置池和公共对象后才向编排器提交规格。
    def create_nfs_cluster(
            self,
            cluster_id: str,
            placement: Optional[str],
            virtual_ip: Optional[str],
            ingress: Optional[bool] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            cluster_qos_config: Optional[Dict[str, Union[str, bool, int]]] = None,
            enable_nfsv3: bool = False,
            enable_nfs_metrics: bool = False,
            kmip_cert: Optional[str] = None,
            kmip_key: Optional[str] = None,
            kmip_ca_cert: Optional[str] = None,
            kmip_host_list: Optional[List[Union[str, Dict[str, Union[str, int]]]]] = None,
            ssl: bool = False,
            ssl_cert: Optional[str] = None,
            ssl_key: Optional[str] = None,
            ssl_ca_cert: Optional[str] = None,
            tls_ktls: bool = False,
            tls_debug: bool = False,
            tls_min_version: Optional[str] = None,
            tls_ciphers: Optional[str] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: bool = False,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
            clients_per_pool: Optional[int] = None,
    ) -> None:
        try:
            if virtual_ip:
                # validate virtual_ip value: ip_address throws a ValueError
                # exception in case it's not a valid ipv4 or ipv6 address
                # 这里只校验斜杠前的地址部分，原串仍交给入口规格。
                ip = virtual_ip.split('/')[0]
                ipaddress.ip_address(ip)
            # 禁止仅给虚拟地址却未启用入口。
            if virtual_ip and not ingress:
                raise NFSInvalidOperation('virtual_ip can only be provided with ingress enabled')
            # 启用入口必须有可供客户端访问的虚拟地址。
            if not virtual_ip and ingress:
                raise NFSInvalidOperation('ingress currently requires a virtual_ip')
            # 禁用入口时指定代理模式没有对应的服务。
            if ingress_mode and not ingress:
                raise NFSInvalidOperation('--ingress-mode must be passed along with --ingress')
            # 仅地址漂移时由后端绑定虚拟地址，不能再指定网络或主机绑定。
            if ingress_mode == IngressType.keepalive_only \
                    and (networks or ip_addrs):
                raise NFSInvalidOperation(
                    'networks and bind addresses cannot be used with keepalive-only '
                    'ingress mode; they conflict with virtual_ip'
                )
            # 集群名同时用于服务名和命名空间，报告首个不允许的字符。
            invalid_str = re.search('[^A-Za-z0-9-_.]', cluster_id)
            if invalid_str:
                raise NFSInvalidOperation(f"cluster id {cluster_id} is invalid. "
                                          f"{invalid_str.group()} is char not permitted")

            # 共享池只需按当前池列表初始化一次。
            create_ganesha_pool(self.mgr)

            # 此处先写空对象再查重，重复创建也可能改写原公共配置。
            self.create_empty_rados_obj(cluster_id)

            # 仅在可用集群列表中没有该标识时提交新规格。
            if cluster_id not in available_clusters(self.mgr):
                try:
                    # 透传独立的入口布局、协议、认证和客户端池参数。
                    self._call_orch_apply_nfs(
                        cluster_id,
                        placement,
                        virtual_ip,
                        ingress_mode,
                        port,
                        cluster_qos_config=cluster_qos_config,
                        enable_nfsv3=enable_nfsv3,
                        enable_nfs_metrics=enable_nfs_metrics,
                        kmip_cert=kmip_cert,
                        kmip_key=kmip_key,
                        kmip_ca_cert=kmip_ca_cert,
                        kmip_host_list=kmip_host_list,
                        ssl=ssl,
                        ssl_cert=ssl_cert,
                        ssl_key=ssl_key,
                        ssl_ca_cert=ssl_ca_cert,
                        tls_ktls=tls_ktls,
                        tls_debug=tls_debug,
                        tls_min_version=tls_min_version,
                        tls_ciphers=tls_ciphers,
                        ip_addrs=ip_addrs,
                        monitoring_ip_addrs=monitoring_ip_addrs,
                        monitoring_port=monitoring_port,
                        enable_rdma=enable_rdma,
                        rdma_port=rdma_port,
                        ingress_placement=ingress_placement,
                        networks=networks,
                        clients_per_pool=clients_per_pool
                    )
                # 仅捕获提交阶段的异常，前面的初始化或查重失败不走此清理。
                except Exception:
                    try:
                        # 清理范围是整个命名空间，此处没有撤销服务的操作。
                        self.delete_config_obj(cluster_id)
                    except Exception:
                        log.exception(
                            "Failed to clean up rados objects after NFS cluster "
                            "create failure for %s", cluster_id)
                    # 清理自身失败只记日志，仍把原始创建错误传给调用方。
                    raise
                return
            # 重复创建通过非致命响应提示调用方。
            raise NonFatalError(f"{cluster_id} cluster already exists")
        except Exception as e:
            log.exception(f"NFS Cluster {cluster_id} could not be created")
            # 统一转换成命令响应，保留已有响应异常的语义。
            raise ErrorResponse.wrap(e)

    # 按调用方提供的入口存在信息决定是否请求移除。
    def remove_ingress_service(self,
                               cluster_id: str,
                               existing_ingress: Optional[Any] = None) -> None:
        """Remove ingress.nfs.<cluster_id> when an ingress service is present.

        existing_ingress=None means there is nothing to remove. Pass a non-None
        value (the described IngressSpec, or True when presence is assumed) to
        attempt removal; failure is propagated so callers are not left half-changed.
        """
        # 局部更新未找到旧入口时无需发删除请求。
        if existing_ingress is None:
            return
        # 用入口服务完整名称移除，先检查结果再允许后续更新。
        completion = self.mgr.remove_service(f'ingress.nfs.{cluster_id}')
        orchestrator.raise_if_exception(completion)

    # 按导出、入口、后端、残留用户和配置的顺序撤销集群。
    def delete_nfs_cluster(self, cluster_id: str) -> None:
        try:
            # 用当前可用列表决定能否走正常的导出删除流程。
            cluster_list = available_clusters(self.mgr)
            if cluster_id in cluster_list:
                # 服务仍在时逐个删除导出及其关联凭据。
                self.mgr.export_mgr.delete_all_exports(cluster_id)
                # Cluster delete always attempts ingress removal (assumed present).
                # 整体删除传入真值，强制尝试移除入口。
                self.remove_ingress_service(cluster_id, existing_ingress=True)
                # 入口移除请求通过后再移除其引用的 NFS 服务。
                completion = self.mgr.remove_service('nfs.' + cluster_id)
                orchestrator.raise_if_exception(completion)
            # The NFS service may have already been removed via 'ceph orch rm'.
            # Check if orphaned RADOS config objects remain and clean them up.
            # 服务已不在列表时仍允许回收失去服务的配置对象。
            elif self._rados(cluster_id).has_objects():
                log.warning(
                    f"NFS cluster '{cluster_id}' not found in orchestrator but RADOS objects "
                    f"still exist. Cleaning up orphaned objects."
                )
            else:
                # 服务和对象均未找到时以非致命结果结束。
                raise NonFatalError("Cluster does not exist")
            export_mgr = self.mgr.export_mgr
            # 与本进程客户端池补齐路径共用集群锁，防止清理期间重写用户表。
            with export_mgr._ceph_users_locked(cluster_id):
                # A cluster taken down through its exports has already retired
                # its pool users. One whose service went away under 'ceph orch
                # rm' never ran that path, so its CephX users are still around
                # and the CEPH_USERS object naming them is about to go with
                # the rest of the namespace. Retire them while it can still be
                # read, or nothing records them again.
                # 在删除命名空间前读取仍有记录的池用户。
                ceph_users = export_mgr._read_ceph_users(cluster_id)
                if ceph_users and ceph_users.users:
                    # 逐个尝试删除残留身份，再移除保存这些身份的对象。
                    export_mgr._remove_pool_users(ceph_users.users)
                # 锁覆盖命名空间清理，退出上下文时即使发生异常也会释放。
                self.delete_config_obj(cluster_id)
            # 仅清除已加载的缓存，避免为了删除而触发全量读取。
            if export_mgr._exports is not None:
                export_mgr.exports.pop(cluster_id, None)
            # The lock _ceph_users_locked() made for this cluster stays in
            # its registry. Dropping it would race: a caller that resolved
            # the lock but has not taken it yet would hold one the registry
            # no longer has, and the next caller would make a second one and
            # run beside it. Keeping it costs an RLock per cluster id the mgr
            # has served, and that goes with the mgr.
        except Exception as e:
            log.exception(f"Failed to delete NFS Cluster {cluster_id}")
            # 中途失败会保留先前已完成的删除，错误返回上层。
            raise ErrorResponse.wrap(e)

    # 在修改任何密钥前检查显式名单的归属并按输入次序去重。
    def _resolve_entities(
            self,
            cluster_id: str,
            auth_entities: List[str]
    ) -> List[str]:
        entities: List[str] = []
        # 逐个去除首尾空白并补齐客户端实体前缀。
        for raw in auth_entities:
            normalized = normalize_auth_entity(raw)
            # 只接受集群自身实体或以其名称加点号开头的实体。
            if not entity_belongs_to_nfs_cluster(normalized, cluster_id):
                raise NFSInvalidOperation(
                    f"{normalized} does not belong to NFS cluster {cluster_id}"
                )
            entities.append(normalized)
        # remove duplicates if any
        # 保留首次出现的顺序，同一实体只轮换一次。
        return list(dict.fromkeys(entities))

    # 从监视器返回的身份清单筛出本集群的轮换候选。
    def _list_cluster_auth_entities(self, cluster_id: str) -> List[str]:
        """Return all auth entities belonging to this NFS cluster."""
        # 全选必须覆盖守护进程和导出，不能只读导出缓存。
        result = self.mgr.check_mon_command({
            'prefix': 'auth ls',
            'format': 'json',
        })
        try:
            auth_data = json.loads(result.stdout)
        # 无法解析完整清单时中止，避免误报没有候选。
        except ValueError as e:
            raise NFSInvalidOperation(f"Failed to parse auth ls output: {e}")

        # 兼容带 auth_dump 的字典和直接返回的列表。
        auth_dump = auth_data.get('auth_dump', []) if isinstance(auth_data, dict) else auth_data
        # 跳过非字典或缺少实体名的条目，再按集群名过滤。
        return [
            entry['entity']
            for entry in auth_dump
            if isinstance(entry, dict)
            and entry.get('entity')
            and entity_belongs_to_nfs_cluster(entry['entity'], cluster_id)
        ]

    # 向监视器提交单个实体的密钥轮换请求。
    def _auth_rotate(self, entity: str, cluster_id: str, key_type: Optional[str]) -> None:
        log.info(
            "Rotating NFS key %s for cluster %s%s",
            entity, cluster_id,
            f" with key_type {key_type}" if key_type else ""
        )
        rotate_cmd: Dict[str, str] = {
            'prefix': 'auth rotate',
            'entity': entity,
        }
        # 未显式选择密钥类型时保留监视器默认行为。
        if key_type:
            rotate_cmd['key_type'] = key_type
        # 只有命令成功返回，外层才将该实体计入已轮换列表。
        self.mgr.check_mon_command(rotate_cmd)

    # 先变更 CephX 身份，再按已成功的实体分别刷新配置和请求重新部署。
    def rotate_keys(
            self,
            cluster_id: str,
            all_daemon_and_export_keys: bool = False,
            auth_entities: Optional[List[str]] = None,
            key_type: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Rotate NFS auth keys for a cluster.

        Exactly one of `all_daemon_and_export_keys` (rotate every auth entity
        of the cluster) or `auth_entities` (rotate only the listed entities)
        must be given. Export configs are refreshed after export-key rotation.
        The NFS service is redeployed when any daemon key is rotated.
        """
        try:
            # 全选与非空名单互斥，避免意外扩大轮换范围。
            if all_daemon_and_export_keys and auth_entities:
                raise NFSInvalidOperation(
                    "--all-daemon-and-export-keys and --auth-entities are mutually "
                    "exclusive. Pass --all-daemon-and-export-keys to rotate every key "
                    "of the cluster, or --auth-entities to rotate only specific ones."
                )
            # 两者都未提供时不执行任何轮换。
            if not all_daemon_and_export_keys and not auth_entities:
                raise NFSInvalidOperation(ROTATE_KEY_SELECTION_REQUIRED.format(
                    cluster_id=cluster_id))

            # 先确认目标服务可用，再解析要修改的身份。
            if cluster_id not in available_clusters(self.mgr):
                raise ClusterNotFound()

            # 全选以监视器清单为准，点名轮换只做名称和归属检查。
            if all_daemon_and_export_keys:
                all_entities = self._list_cluster_auth_entities(cluster_id)
            else:
                all_entities = self._resolve_entities(cluster_id, auth_entities or [])
            # 无匹配实体时按资源缺失返回。
            if not all_entities:
                raise NFSObjectNotFound(
                    f"No auth entities found for NFS cluster {cluster_id}"
                )

            # A stale cache would make an export look like a daemon key, so it
            # would be rotated but never refreshed.
            # 主动丢弃旧的导出视图，下一次读取从配置池重建。
            self.mgr.export_mgr.reload_exports()
            # 收集 CephFS 导出和池用户使用的不带客户端前缀的标识。
            export_user_ids = self.mgr.export_mgr.get_cephfs_export_user_ids(cluster_id)

            # 分开保存各阶段错误和已由监视器确认成功的实体。
            problems: List[str] = []
            rotated: List[str] = []
            # 按顺序逐项轮换，首个失败后停止扩大变更范围。
            for ent in all_entities:
                try:
                    self._auth_rotate(ent, cluster_id, key_type)
                except Exception as e:
                    log.exception("Failed to rotate NFS key %s for cluster %s", ent, cluster_id)
                    problems.append(f"failed to rotate {ent}: {e}")
                    # 退出循环后仍要为此前成功的实体更新使用方。
                    break
                rotated.append(ent)

            # 只从成功集合中选出需要回写配置的用户。
            export_entities = [
                ent for ent in rotated if ent[len('client.'):] in export_user_ids
            ]
            # 其余成功实体按守护进程密钥处理。
            daemon_entities = [
                ent for ent in rotated if ent[len('client.'):] not in export_user_ids
            ]

            updated_exports: List[str] = []
            # 至少一个导出用户已变更时才刷新配置。
            if export_entities:
                try:
                    # 回写导出和共享用户表，分别接收成功项与仍可能持有旧密钥的项。
                    updated_exports, stale = self.mgr.export_mgr.refresh_export_keys(
                        cluster_id, export_entities
                    )
                    # 部分刷新失败也要计入最终错误。
                    if stale:
                        problems.append(
                            "exports or client-pool users left with a "
                            f"pre-rotation keyring: {', '.join(stale)}")
                # 刷新异常先记下，后续仍可为守护进程请求重新部署。
                except Exception as e:
                    log.exception("Failed to refresh exports of cluster %s", cluster_id)
                    problems.append(f"failed to refresh export keyrings: {e}")

            service_redeployed = False
            # 仅变更导出密钥时不触发此处的服务重新部署。
            if daemon_entities:
                log.info(
                    "Redeploying NFS service nfs.%s after rotating daemon keys: %s",
                    cluster_id, daemon_entities
                )
                try:
                    # 让编排器重新下发守护进程使用的密钥环。
                    redeploy_nfs_service(self.mgr, cluster_id)
                    # 标志记录编排调用正常返回，此处没有逐个等待进程就绪。
                    service_redeployed = True
                # 调度失败时提示人工重新部署，监视器中的变更仍然保留。
                except Exception as e:
                    log.exception("Failed to redeploy NFS service nfs.%s", cluster_id)
                    problems.append(
                        f"failed to redeploy nfs.{cluster_id} ({e}); its daemons still "
                        "run with pre-rotation keyrings and must be redeployed manually"
                    )

            # 分别汇总监视器变更、配置刷新和服务操作结果。
            result: Dict[str, Any] = {
                "cluster_id": cluster_id,
                "rotated": rotated,
                "export_keys": export_entities,
                "daemon_keys": daemon_entities,
                "updated_exports": updated_exports,
                "service_redeployed": service_redeployed,
            }
            if key_type:
                result["key_type"] = key_type

            # 任一阶段留有问题就返回汇总错误，不撤销已成功的轮换。
            if problems:
                raise ErrorResponse(
                    f"NFS key rotation for cluster {cluster_id} did not complete: "
                    f"{'; '.join(problems)}."
                )
            # 只有各阶段均未报告错误才返回完整结果。
            return result
        except Exception as e:
            log.exception("Failed to rotate NFS keys for cluster %s", cluster_id)
            raise ErrorResponse.wrap(e)

    # 查询可用集群，未配置编排器时由辅助函数从配置池发现。
    def list_nfs_cluster(self) -> List[str]:
        try:
            return available_clusters(self.mgr)
        except Exception as e:
            log.exception("Failed to list NFS Cluster")
            raise ErrorResponse.wrap(e)

    # 合并编排器中的服务规格、进程状态和主机地址，生成单集群视图。
    def _show_nfs_cluster_info(self, cluster_id: str) -> Dict[str, Any]:
        """
        Retrieve and format NFS cluster information including daemon status,
        placement, and ingress configuration.
        """
        # Get all NFS daemons
        cluster_daemons = []
        try:
            # 按进程类型查询后再按服务标识过滤，隔离其他集群的后端。
            completion = self.mgr.list_daemons(daemon_type='nfs')
            all_nfs_daemons = orchestrator.raise_if_exception(completion) or []
            cluster_daemons = [d for d in all_nfs_daemons if d.service_id() == cluster_id]
        # 查询失败时继续读取服务规格，此时空列表不能证明没有进程。
        except orchestrator.OrchestratorError:
            log.debug("Failed to list NFS daemons for cluster %s", cluster_id)

        # Cache hosts data to avoid O(n) orchestrator calls
        hosts_map = {}
        try:
            # 一次取得主机清单，供未报告监听地址的进程查找。
            hosts_completion = self.mgr.get_hosts()
            hosts = orchestrator.raise_if_exception(hosts_completion)
            hosts_map = {h.hostname: h for h in hosts}
        # 缺少清单时仍可直接解析进程报告的主机名。
        except orchestrator.OrchestratorError:
            log.debug("Failed to get hosts for IP resolution")

        # Determine ingress configuration
        # 入口的虚拟地址、代理端口和监控端口独立于后端配置。
        ingress_mode: Optional[IngressType] = None
        virtual_ip: Optional[str] = None
        ingress_port: Optional[int] = None
        monitor_port: Optional[int] = None
        ingress_placement = None

        # 只有识别出入口模式后才重新判断高可用类型。
        deployment_type = "standalone"
        placement = None
        enable_nfsv3 = False
        enable_rdma = False
        enable_nfs_metrics = False
        # 未配置客户端池时不推断池大小。
        clients_per_pool = None
        nfs_networks: List[str] = []
        nfs_ip_addrs: Dict[str, str] = {}

        nfs_port = None
        monitoring_port = None
        rdma_port = None
        # 从服务规格取得目标布局和协议选项，允许暂时查不到规格。
        nfs_spec = get_nfs_spec_for_cluster(self.mgr, cluster_id)
        if nfs_spec:
            placement = nfs_spec.placement
            enable_nfsv3 = bool(getattr(nfs_spec, 'enable_nfsv3', False))
            enable_rdma = bool(getattr(nfs_spec, 'enable_rdma', False))
            enable_nfs_metrics = bool(getattr(nfs_spec, 'enable_nfs_metrics', False))
            # 池大小按文件系统配置，不能从当前后端数推导。
            clients_per_pool = getattr(nfs_spec, 'clients_per_pool', None)
            nfs_networks = list(getattr(nfs_spec, 'networks', []) or [])
            nfs_ip_addrs = dict(getattr(nfs_spec, 'ip_addrs', {}) or {})
            # Service-spec ports are the configured values (updated immediately on
            # edit). Per-daemon runtime ports remain on backend[] for colocation.
            nfs_port = getattr(nfs_spec, 'port', None)
            monitoring_port = getattr(nfs_spec, 'monitoring_port', None)
            rdma_port = getattr(nfs_spec, 'rdma_port', None)

        # 用完整名称单独查询此集群的入口服务。
        sc = self.mgr.describe_service(
            service_type='ingress',
            service_name=f'ingress.nfs.{cluster_id}'
        )
        try:
            ingress_services = orchestrator.raise_if_exception(sc)
            # 找到入口时用其规格还原虚拟地址和独立布局。
            if ingress_services:
                svc = ingress_services[0]
                spec = cast(IngressSpec, svc.spec)
                if spec.placement:
                    ingress_placement = spec.placement
                # Keep the configured CIDR so edit UIs can preserve/resubmit it.
                virtual_ip = spec.virtual_ip or svc.virtual_ip or None
                # 先区分纯地址漂移，再用后端协议标志识别代理类型。
                if spec.keepalive_only:
                    ingress_mode = IngressType.keepalive_only
                elif nfs_spec and nfs_spec.enable_haproxy_protocol:
                    ingress_mode = IngressType.haproxy_protocol
                else:
                    ingress_mode = IngressType.haproxy_standard
                # 按服务描述给出的顺序提取入口端口和可选监控端口。
                if svc.ports:
                    ingress_port = svc.ports[0]
                    if len(svc.ports) > 1:
                        monitor_port = svc.ports[1]
        # 入口查询结果携带编排错误时保留缺省入口信息。
        except orchestrator.OrchestratorError:
            log.debug(f"No ingress service found for NFS cluster {cluster_id}")

        # Build backend list with daemon information
        backends: List[Dict[str, Any]] = []
        # 每个有主机名的进程单独生成一项，同机实例可以有不同端口。
        for daemon in cluster_daemons:
            if not daemon.hostname:
                continue

            try:
                # 优先用进程自身地址，其次解析主机清单地址，最后解析主机名。
                if daemon.ip:
                    ip = daemon.ip
                elif daemon.hostname in hosts_map:
                    ip = resolve_ip(hosts_map[daemon.hostname].addr)
                else:
                    ip = resolve_ip(daemon.hostname)

                status = orchestrator.DaemonDescriptionStatus.to_str(daemon.status)

                backend: Dict[str, Any] = {
                    "hostname": daemon.hostname,
                    "ip": ip,
                    "status": status,
                }
                # 后端保留进程上报的端口，不用服务规格覆盖。
                backend.update(_backend_ports_from_daemon(daemon.ports))
                backends.append(backend)
            # 此处只跳过编排错误，名称解析异常会交给外层按集群处理。
            except orchestrator.OrchestratorError:
                log.warning(
                    "Failed to get info for NFS daemon"
                    f" on {daemon.hostname} in cluster {cluster_id}")
                continue

        backends.sort(key=lambda x: x["hostname"])

        # 有入口时先看期望实例数，再看已收集的后端数。
        if ingress_mode:
            if placement and placement.count and placement.count > 1:
                deployment_type = "active-active"
            # 后端列表未按运行状态过滤，多项也会归为双活。
            elif len(backends) > 1:
                deployment_type = "active-active"
            else:
                deployment_type = "active-passive"

        # 过滤缺少主机名或地址的绑定记录。
        bind_addrs = [{'hostname': h, 'ip': ip} for h, ip in nfs_ip_addrs.items() if h and ip]

        r: Dict[str, Any] = {
            'deployment_type': deployment_type,
            'virtual_ip': virtual_ip,
            'backend': backends,
            'placement': placement.to_json() if placement else {},
            'enable_nfsv3': enable_nfsv3,
            'enable_rdma': enable_rdma,
            'enable_nfs_metrics': enable_nfs_metrics,
        }

        if nfs_networks:
            r['networks'] = nfs_networks
        if bind_addrs:
            r['bind_addrs'] = bind_addrs

        # 入口模式与独立布局分别按是否可用写入结果。
        if ingress_mode:
            r['ingress_mode'] = ingress_mode.value
        if ingress_placement is not None:
            r['ingress_placement'] = ingress_placement.to_json()
        # Client-facing port for editors: HAProxy frontend, else NFS service-spec
        # port (standalone / keepalive-only). Avoid daemon-only fallback when the
        # spec is set but no daemon has started yet.
        # 有代理且取得前端端口时优先返回客户端实际应连接的端口。
        if (ingress_mode is not None
                and ingress_mode != IngressType.keepalive_only
                and ingress_port is not None):
            r['port'] = ingress_port
        elif nfs_port is not None:
            r['port'] = nfs_port
        # 入口监控与 Ganesha 监控使用两个不同字段。
        if monitor_port is not None:
            r['monitor_port'] = monitor_port
        if monitoring_port is not None:
            r['monitoring_port'] = monitoring_port
        if rdma_port is not None:
            r['rdma_port'] = rdma_port
        # 仅在规格明确提供时返回每池客户端数。
        if clients_per_pool is not None:
            r['clients_per_pool'] = clients_per_pool

        log.debug("Successfully fetched %s info: %s", cluster_id, r)
        return r

    # 支持单集群和全集群查询，详情获取失败按集群保留错误。
    def show_nfs_cluster_info(self, cluster_id: Optional[str] = None) -> Dict[str, Any]:
        try:
            # 显式请求不存在的集群时直接失败，不进入逐项容错。
            if cluster_id and cluster_id not in available_clusters(self.mgr):
                raise ClusterNotFound()
            info_res = {}
            if cluster_id:
                cluster_ls = [cluster_id]
            else:
                # 未指定标识时遍历当前发现的所有集群。
                cluster_ls = available_clusters(self.mgr)

            for cid in cluster_ls:
                try:
                    # 独立构造每个集群的视图，允许其他集群继续返回。
                    res = self._show_nfs_cluster_info(cid)
                    if res:
                        info_res[cid] = res
                except Exception as e:
                    log.exception("Failed to show info for NFS cluster %s", cid)
                    # Still surface the cluster in listings even if details fail
                    # 带错误的缺省字段只作占位，不能据此判定实际部署方式。
                    info_res[cid] = {
                        'deployment_type': 'standalone',
                        'virtual_ip': None,
                        'backend': [],
                        'placement': {},
                        'error': str(e),
                    }
            return info_res
        except Exception as e:
            log.exception("Failed to show info for cluster")
            raise ErrorResponse.wrap(e)

    # 读取指定集群的用户配置文本，缺少配置对象时返回空串。
    def get_nfs_cluster_config(self, cluster_id: str) -> str:
        try:
            # 先区分集群不存在和已有集群未设置用户配置。
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                # 读取用户对象本身，公共对象只保存它的引用。
                conf = rados_obj.read_obj(user_conf_obj_name(cluster_id))
                return conf or ""
            raise ClusterNotFound()
        except Exception as e:
            log.exception(f"Fetching NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 添加用户配置，并根据顶层块类型决定是否额外请求重启。
    def set_nfs_cluster_config(self, cluster_id: str, nfs_config: str) -> None:
        try:
            # 只允许向已发现的集群写入配置。
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                # 按对象名前缀查重，已有用户配置需先移除再设置。
                if rados_obj.check_config(USER_CONF_PREFIX):
                    raise NonFatalError("NFS-Ganesha User Config already exists")
                # 先写用户对象、追加公共引用并发送通知，再判断是否重启。
                rados_obj.write_obj(nfs_config, user_conf_obj_name(cluster_id),
                                    conf_obj_name(cluster_id))
                log.debug("Successfully saved %s's user config: \n %s", cluster_id, nfs_config)
                # 纯日志变更依赖监听通知，通知超时在底层只记日志。
                if _is_log_only_config(nfs_config):
                    log.debug("LOG-only config detected for %s, "
                              "skipping restart (RADOS notify will reload)",
                              cluster_id)
                else:
                    log.debug("Non-LOG config detected for %s, "
                              "restarting NFS service", cluster_id)
                    # 混合块、空配置或解析失败时请求重启，失败不会撤销对象写入。
                    restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        # 编排接口未实现时通过非致命响应提示手动重启。
        except NotImplementedError:
            raise ManualRestartRequired("NFS-Ganesha Config Added Successfully")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 移除用户配置及其公共引用，根据删除前的内容决定重启策略。
    def reset_nfs_cluster_config(self, cluster_id: str) -> None:
        try:
            # 未发现集群时不清理孤立对象。
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                # 配置已不存在时直接提示，无需再次通知或重启。
                if not rados_obj.check_config(USER_CONF_PREFIX):
                    raise NonFatalError("NFS-Ganesha User Config does not exist")
                # 删除之前先保存原文，否则无法判断被移除的块类型。
                existing_conf = rados_obj.read_obj(user_conf_obj_name(cluster_id))
                # 先改公共引用再删除对象，随后通知监听者。
                rados_obj.remove_obj(user_conf_obj_name(cluster_id),
                                     conf_obj_name(cluster_id))
                # 仅能确认旧配置全为日志块时才跳过重启。
                if existing_conf and _is_log_only_config(existing_conf):
                    log.debug("LOG-only config removed for %s, "
                              "skipping restart (RADOS notify will reload)",
                              cluster_id)
                else:
                    log.debug("Non-LOG config removed for %s, "
                              "restarting NFS service", cluster_id)
                    # 无法确定原内容时也按需要重启处理。
                    restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        # 已执行的配置删除不因缺少重启接口而重做。
        except NotImplementedError:
            raise ManualRestartRequired("NFS-Ganesha Config Removed Successfully")
        except Exception as e:
            log.exception(f"Resetting NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 使用集群标识隔离共享池中不同服务的配置对象。
    def _rados(self, cluster_id: str) -> NFSRados:
        """Return a new NFSRados object for the given cluster id."""
        return NFSRados(self.mgr.rados, cluster_id)

    # 从单独的集群 QoS 对象解析控制策略。
    def get_cluster_qos_config(self, cluster_id: str) -> Optional[QOS]:
        """Return QOS object for the given cluster id."""
        rados_obj = self._rados(cluster_id)
        # 每次读取当前文本，不从导出缓存推导集群级开关。
        conf = rados_obj.read_obj(qos_conf_obj_name(cluster_id))
        if conf:
            # 有内容时取首个配置块，按集群模式解析类型和消息间隔。
            qos_block = GaneshaConfParser(conf).parse()
            qos_obj = QOS.from_qos_block(qos_block[0], True)
            return qos_obj
        # 缺失或空对象都表示没有可读取的策略。
        return None

    # 将可选旧策略和变动的控制组转交给公共写入函数。
    def update_cluster_qos_obj(self,
                               cluster_id: str,
                               qos_obj: Optional[QOS],
                               enable_qos: bool,
                               clust_qos_msg_interval: int = 0,
                               qos_type: Optional[QOSType] = None,
                               bw_obj: Optional[QOSBandwidthControl] = None,
                               ops_obj: Optional[QOSOpsControl] = None) -> None:
        """Update cluster QOS config"""
        # 此层只负责配置写入，服务重启由上层安排。
        write_cluster_qos_obj(
            mgr=self.mgr,
            cluster_id=cluster_id,
            qos_obj=qos_obj,
            enable_qos=enable_qos,
            clust_qos_msg_interval=clust_qos_msg_interval,
            qos_type=qos_type,
            bw_obj=bw_obj,
            ops_obj=ops_obj
        )

    # 在服务存在时写入 QoS，再请求 Ganesha 重新读取配置。
    def update_cluster_qos(self,
                           cluster_id: str,
                           qos_obj: Optional[QOS],
                           enable_qos: bool,
                           clust_qos_msg_interval: int = 0,
                           qos_type: Optional[QOSType] = None,
                           bw_obj: Optional[QOSBandwidthControl] = None,
                           ops_obj: Optional[QOSOpsControl] = None) -> None:
        try:
            # 集群检查失败时不写入命名空间。
            if cluster_id in available_clusters(self.mgr):
                # 先完成对象更新，写入失败就不发重启请求。
                self.update_cluster_qos_obj(cluster_id, qos_obj, enable_qos,
                                            clust_qos_msg_interval, qos_type, bw_obj, ops_obj)
                # 重启请求失败时已写入的配置仍然存在。
                restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        # 不支持自动重启时返回需要人工干预的提示。
        except NotImplementedError:
            raise ManualRestartRequired(f"NFS-Ganesha QoS config added successfully for {cluster_id}")

    # 带宽与 IOPS 共用一个作用范围，修改一组时检查另一组是否仍依赖旧类型。
    def validate_qos_type(self,
                          qos_obj: QOS,
                          qos_type: QOSType,
                          bw_obj: Optional[QOSBandwidthControl] = None,
                          ops_obj: Optional[QOSOpsControl] = None) -> None:
        # 没有旧策略或没有指定控制组时无需比较。
        if not qos_obj or not (bw_obj or ops_obj):
            return
        # if qos is not enabled then we can set new directly
        # 原总开关关闭或缺少类型时允许直接设置。
        if not (qos_obj.enable_qos and qos_obj.qos_type):
            return

        other_qos_obj: Any = None
        # 修改带宽时检查旧 IOPS 是否仍开启，并记录原带宽状态。
        if bw_obj:
            other_qos_obj = qos_obj.ops_obj
            is_other_enable = qos_obj.ops_obj.enable_iops_ctrl if qos_obj.ops_obj else False
            is_this_enable = qos_obj.bw_obj.enable_bw_ctrl if qos_obj.bw_obj else False
            ctrl_type = "IOPS"
        else:
            # 修改次数上限时反向检查带宽组。
            other_qos_obj = qos_obj.bw_obj
            is_other_enable = qos_obj.bw_obj.enable_bw_ctrl if qos_obj.bw_obj else False
            is_this_enable = qos_obj.ops_obj.enable_iops_ctrl if qos_obj.ops_obj else False
            ctrl_type = "Bandwidth"

        # 另一组未启用时本次修改可以独立选择类型。
        if other_qos_obj and is_other_enable:
            # if earlier only other qos control is enabled
            # 新增第二组控制时必须沿用第一组的类型。
            if not is_this_enable and qos_obj.qos_type != qos_type:
                raise Exception(f"{ctrl_type} control is using {qos_obj.qos_type.name} QoS type, please update that QoS type for {ctrl_type} first.")
            # if both qos control are enabled, the user will need to disable one first to change qos type
            # 两组均在使用时先解除另一组的依赖才能改变类型。
            elif is_this_enable and qos_obj.qos_type != qos_type:
                raise Exception(f"{ctrl_type} control is using {qos_obj.qos_type.name} QoS type, please disable {ctrl_type} control to update QoS type and then enable {ctrl_type} control again with new QoS type")

    # 在集群级启用带宽限制并保留未提交的次数控制组。
    def enable_cluster_qos_bw(self,
                              cluster_id: str,
                              qos_type: QOSType,
                              bw_obj: QOSBandwidthControl
                              ) -> None:
        """
        There are 2 cases to consider:
        1. If combined bandwith control is disabled
            a. If qos_type is pershare, then export_writebw and export_readbw parameters are compulsory
            b. If qos_type is perclient, then client_writebw and client_readbw parameters are compulsory
            c. If qos_type is pershare_perclient then export_writebw, export_readbw, client_writebw and
               client_readbw are compulsory parameters
        2. If combined bandwidth control is enabled
            a. If qos_type is pershare, then export_rw_bw parameter is compulsory
            b. If qos_type is perclient, then client_rw_bw parameter is compulsory
            c. If qos_type is pershare_perclient, then export_rw_bw and client_rw_bw parameters are compulsory
        """
        try:
            # 读取原控制组，检查启用带宽是否会改变现有 IOPS 的作用范围。
            qos_obj = self.get_cluster_qos_config(cluster_id)
            if qos_obj:
                self.validate_qos_type(qos_obj, qos_type, bw_obj=bw_obj)
            # 按合并方式和类型校验每秒字节上限。
            bw_obj.qos_bandwidth_checks(qos_type)
            # 开启总开关并写入带宽组，未传消息间隔时使用零。
            self.update_cluster_qos(
                cluster_id,
                qos_obj,
                True,
                qos_type=qos_type,
                bw_obj=bw_obj
            )
            log.info(f"QoS bandwidth control has been successfully enabled for cluster {cluster_id}. "
                     "If the qos_type is changed during this process, ensure that the bandwidth "
                     "values for all exports are updated accordingly.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 读取集群限额，按请求选择带宽的字节表示。
    def get_cluster_qos(self, cluster_id: str, ret_bw_in_bytes: bool = False) -> Dict[str, Any]:
        try:
            # 集群存在但未配置策略时返回空字典。
            if cluster_id in available_clusters(self.mgr):
                qos_obj = self.get_cluster_qos_config(cluster_id)
                return qos_obj.to_dict(ret_bw_in_bytes) if qos_obj else {}
            raise ClusterNotFound()
        except Exception as e:
            log.exception(f"Fetching NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 关闭集群带宽控制，根据 IOPS 状态重新确定总开关。
    def disable_cluster_qos_bw(self, cluster_id: str) -> None:
        try:
            # 先读取原策略，缺省按两组均关闭处理。
            qos_obj = self.get_cluster_qos_config(cluster_id)
            status = False
            qos_type = None
            clust_qos_msg_interval = 0
            if qos_obj:
                # 只有原总开关和次数控制仍开启才保留总开关。
                status = qos_obj.get_enable_qos_val(disable_bw=True)
                if status:
                    # 仍有控制生效时沿用其类型和非零消息间隔。
                    qos_type = qos_obj.qos_type
                    if qos_obj.clust_qos_msg_interval:
                        clust_qos_msg_interval = qos_obj.clust_qos_msg_interval
            # 用默认关闭的带宽对象替换旧值，导出中的配置仍保留。
            self.update_cluster_qos(cluster_id, qos_obj, status,
                                    clust_qos_msg_interval, qos_type=qos_type, bw_obj=QOSBandwidthControl())
            log.info("Cluster-level QoS bandwidth control has been successfully disabled for "
                     f"cluster {cluster_id}. As a result, export-level bandwidth control will "
                     "no longer have any effect, even if enabled.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 在集群级启用每秒操作次数控制。
    def enable_cluster_qos_ops(self, cluster_id: str, qos_type: QOSType, ops_obj: QOSOpsControl) -> None:
        try:
            # 读取当前策略以核对与带宽组共用的控制类型。
            qos_obj = self.get_cluster_qos_config(cluster_id)
            if qos_obj:
                self.validate_qos_type(qos_obj, qos_type, ops_obj=ops_obj)
            # 检查所选范围对应的每秒操作上限。
            ops_obj.qos_ops_checks(qos_type)
            # 写入次数组并开启总开关，保留已有带宽组。
            self.update_cluster_qos(
                cluster_id,
                qos_obj,
                True,
                qos_type=qos_type,
                ops_obj=ops_obj
            )
            log.info(f"QOS IOPS control has been successfully enabled for cluster {cluster_id}. "
                     "If the qos_type is changed during this process, ensure that ops count "
                     "values for all exports are updated accordingly.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QOS IOPS control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 关闭次数控制，保留仍在使用的带宽策略。
    def disable_cluster_qos_ops(self, cluster_id: str) -> None:
        try:
            # 没有原配置时从总开关关闭、无类型和零间隔开始。
            qos_obj = self.get_cluster_qos_config(cluster_id)
            status = False
            qos_type = None
            clust_qos_msg_interval = 0
            if qos_obj:
                # 根据原总开关与带宽组决定是否继续启用 QoS。
                status = qos_obj.get_enable_qos_val(disable_ops=True)
                if status:
                    # 带宽仍生效时保留原控制范围和消息间隔。
                    qos_type = qos_obj.qos_type
                    if qos_obj.clust_qos_msg_interval:
                        clust_qos_msg_interval = qos_obj.clust_qos_msg_interval
            # 用关闭状态的次数对象覆盖旧组并请求重启。
            self.update_cluster_qos(cluster_id, qos_obj, status,
                                    clust_qos_msg_interval, qos_type=qos_type, ops_obj=QOSOpsControl())
            log.info("Cluster-level QoS IOPS control has been successfully disabled for "
                     f"cluster {cluster_id}. As a result, export-level ops control will "
                     "no longer have any effect, even if enabled.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS IOPS control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    # 只调整已有集群策略的消息间隔，单位为毫秒。
    def cluster_qos_set_config(
        self,
        cluster_id: str,
        msg_interval: int = 0
    ) -> None:
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            # 没有现成策略时拒绝用一个间隔值隐式开启控制。
            if not qos_obj:
                err_msg = f'No existing QoS configuration found for cluster {cluster_id}.'
                log.error(err_msg)
                raise Exception(err_msg)

            # 沿用原开关和类型，由写入路径校验间隔并保留两组限额。
            self.update_cluster_qos(
                cluster_id=cluster_id,
                qos_obj=qos_obj,
                enable_qos=qos_obj.enable_qos,
                clust_qos_msg_interval=msg_interval,
                qos_type=qos_obj.qos_type
            )
            log.info("Cluster-level QoS config updated successfully for cluster %s", cluster_id)
        except Exception as e:
            log.exception("Failed to update cluster-level QoS config for cluster %s", cluster_id)
            raise ErrorResponse.wrap(e)
