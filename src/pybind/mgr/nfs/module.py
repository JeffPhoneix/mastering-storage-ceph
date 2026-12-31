import logging
import threading
from typing import Tuple, Optional, List, Dict, Any, Union, cast
import yaml

from .cli import NFSCLICommand

from ceph.deployment.service_spec import IngressSpec, PlacementSpec, SpecValidationError
from mgr_module import MgrModule, Option, CLICheckNonemptyFileInput
import object_format
import orchestrator
from orchestrator.module import IngressType
from mgr_util import CephFSEarmarkResolver

from .export import ExportMgr, AppliedExportResults
from .cluster import NFSCluster
from .exception import ClusterNotFound, NFSInvalidOperation
from .utils import available_clusters, cephfs_client_for_mgr, get_nfs_spec_for_cluster
from .qos_conf import QOSType, QOSBandwidthControl, UserQoSType, QOSOpsControl

log = logging.getLogger(__name__)


# 把命令行绑定串拆成以主机名为键的地址表。
def _parse_host_ip_pairs(addr_pairs: Optional[str]) -> Optional[Dict[str, str]]:
    """Parse CLI 'host:ip,host:ip' strings into a host->ip mapping."""
    # 未提供地址时返回空值，让调用方决定是否保留原绑定。
    if not addr_pairs:
        return None
    ip_addrs: Dict[str, str] = {}
    # 逐个检查逗号分隔的条目，没有冒号的条目会被跳过。
    for pair in addr_pairs.split(','):
        if ':' in pair:
            # 只切第一个冒号，保留 IPv6 地址内部的冒号。
            host, ip = pair.split(':', 1)
            # 去除两端空白，同一主机重复出现时后值覆盖前值。
            ip_addrs[host.strip()] = ip.strip()
    return ip_addrs


# 将服务放置参数统一为下游可解析的字符串。
def _normalize_placement(placement: Optional[Union[str, Dict]]) -> Optional[str]:
    """Normalise a placement that may arrive as a dict (JSON, from the dashboard)
    or as a placement string (from the CLI).  Dicts are parsed and validated by
    PlacementSpec.from_json() and returned in the string form accepted by
    PlacementSpec.from_string()."""
    # 保留未指定状态，字符串的语义检查留给下游解析器。
    if placement is None or isinstance(placement, str):
        return placement
    # 拒绝既非字符串也非字典的输入，避免误转为放置表达式。
    if not isinstance(placement, dict):
        raise NFSInvalidOperation(f"Invalid placement: {placement!r}")
    try:
        # from_json keeps regex host_pattern objects; pretty_str() is what
        # PlacementSpec.from_string() understands (e.g. "regex:nfs-.*").
        # 先校验结构化规格，格式化结果为空时回退到一个实例。
        return PlacementSpec.from_json(placement).pretty_str() or '1'
    # 将放置规格错误转换为 NFS 接口的参数错误。
    except SpecValidationError as e:
        raise NFSInvalidOperation(f"Invalid placement: {e}")


# 将结构化绑定列表转换为主机地址对，供创建与更新共用。
def _normalize_bind_addrs(
        bind_addrs: Optional[Union[str, List[Dict[str, str]]]]
) -> Optional[str]:
    """Normalise bind addresses to the CLI 'host:ip,host:ip' string that
    _parse_host_ip_pairs() and create_nfs_cluster() expect.

    Accepts either:
    * a pre-formatted string (CLI path) — returned as-is
    * a list of dicts with 'hostname'/'host' and 'ip'/'address' keys (dashboard path)
    """
    # 空输入统一返回空值，更新入口会提前识别显式清除请求。
    if not bind_addrs:
        return None
    # 已经是绑定串时留给地址对解析器处理。
    if isinstance(bind_addrs, str):
        return bind_addrs
    pairs = []
    # 遍历各主机的绑定项，兼容两组主机名和地址键。
    for entry in bind_addrs:
        hostname = (entry.get('hostname') or entry.get('host') or '').strip()
        ip = (entry.get('ip') or entry.get('address') or '').strip()
        # 只保留主机和地址都非空的条目。
        if hostname and ip:
            pairs.append(f'{hostname}:{ip}')
    # 全部条目被过滤时与无输入一样返回空值。
    return ','.join(pairs) if pairs else None


# 将服务网络整理成列表，保留省略与清空的区别。
def _normalize_networks(
        networks: Optional[Union[str, List[str]]]
) -> Optional[List[str]]:
    """Strip whitespace from CIDR entries.  Accepts a bare string or a list."""
    # 更新时缺省参数必须保留原网络设置。
    if networks is None:
        return None
    # 单个字符串按一条网络处理，避免逐字符迭代。
    if isinstance(networks, str):
        networks = [networks]
    # 逐项去掉首尾空白并过滤空项，网络合法性留给规格校验。
    cleaned = [n.strip() for n in networks if n and str(n).strip()]
    # Preserve [] so edit can clear networks; None still means "omit/unchanged".
    return cleaned


# 统一入口服务模式，允许使用枚举实例、枚举值或成员名。
def _normalize_ingress_mode(
        mode: Optional[Union[str, 'IngressType']]
) -> Optional['IngressType']:
    """Accept an IngressType or its string representation."""
    # 未指定模式时交给下游结合已有规格选择。
    if mode is None:
        return None
    # 已转换的枚举无需再次解析。
    if isinstance(mode, IngressType):
        return mode
    try:
        # 先按枚举值匹配带连字符的命令行写法。
        return IngressType(mode)
    except ValueError:
        pass
    try:
        # 值匹配失败后再尝试带下划线的枚举成员名。
        return IngressType[mode.replace('-', '_')]
    # 两种形式都不能识别时终止请求。
    except KeyError:
        raise NFSInvalidOperation(f"Invalid ingress_mode: {mode}")


# 活动 mgr 通过此模块分派 NFS 命令，并借助编排器客户端操作服务。
class Module(orchestrator.OrchestratorClientMixin, MgrModule):
    # 基类注册命令和按前缀调用处理函数时都使用这张专属命令表。
    CLICommand = NFSCLICommand
    # 本模块没有声明额外的 mgr 配置选项。
    MODULE_OPTIONS: List[Option] = []

    # 为当前模块实例建立导出管理器和集群管理器。
    def __init__(self, *args: str, **kwargs: Any) -> None:
        # 两个管理器都构造完成后才置为已初始化。
        self.inited = False
        # 这把实例锁只在下面的构造区间持有，命令处理函数没有据此串行化。
        self.lock = threading.Lock()
        # 先初始化 mgr 基类，再把模块引用交给业务对象。
        super(Module, self).__init__(*args, **kwargs)
        # 任一构造器抛错都会退出临界区，完成标志仍为假。
        with self.lock:
            # 导出缓存、通知开关和按集群划分的客户端池锁由此实例持有。
            self.export_mgr = ExportMgr(self)
            # 集群管理器通过同一模块访问编排器和导出管理器。
            self.nfs = NFSCluster(self)
            # 标志只表示本地对象已建好，不能据此判断 NFS 服务已就绪。
            self.inited = True

    # 注册 CephFS 创建命令，由响应包装器将返回字典转换为命令结果。
    @NFSCLICommand('nfs export create cephfs', perm='rw')
    @object_format.Responder()
    def _cmd_nfs_export_create_cephfs(
            self,
            cluster_id: str,
            pseudo_path: str,
            fsname: str,
            path: Optional[str] = '/',
            readonly: Optional[bool] = False,
            client_addr: Optional[List[str]] = None,
            squash: str = 'none',
            sectype: Optional[List[str]] = None,
            xprtsec: Optional[str] = None,
            cmount_path: Optional[str] = None,
            transports: Optional[List[str]] = None,
            skip_notify_nfs_server: bool = False,
            kmip_key_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Create a CephFS export"""
        # 通知开关写在共享管理器上，跳过通知仍会写入导出配置。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 复用模块的 CephFS 客户端，供下游读取或设置目录用途标记。
        earmark_resolver = CephFSEarmarkResolver(
            self, client=cephfs_client_for_mgr(self))
        # 按 CephFS 后端分派，实际目录、客户端伪路径和挂载根分别传递。
        return self.export_mgr.create_export(
            fsal_type='cephfs',
            fs_name=fsname,
            cluster_id=cluster_id,
            pseudo_path=pseudo_path,
            read_only=readonly,
            path=path,
            squash=squash,
            # 有地址限制时下游将权限放入客户端规则，外层改为禁止访问。
            addr=client_addr,
            sectype=sectype,
            xprtsec=xprtsec,
            cmount_path=cmount_path,
            transports=transports,
            earmark_resolver=earmark_resolver,
            kmip_key_id=kmip_key_id
        )

    # 注册对象网关导出入口，复用通用访问策略和通知选项。
    @NFSCLICommand('nfs export create rgw', perm='rw')
    @object_format.Responder()
    def _cmd_nfs_export_create_rgw(
            self,
            cluster_id: str,
            pseudo_path: str,
            bucket: Optional[str] = None,
            user_id: Optional[str] = None,
            readonly: Optional[bool] = False,
            client_addr: Optional[List[str]] = None,
            squash: str = 'none',
            sectype: Optional[List[str]] = None,
            xprtsec: Optional[str] = None,
            transports: Optional[List[str]] = None,
            skip_notify_nfs_server: bool = False,
    ) -> Dict[str, Any]:
        """Create an RGW export"""
        # 在创建前设置本次写入公共配置后是否跳过通知。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 由网关分支结合桶名和用户标识准备访问凭据。
        return self.export_mgr.create_export(
            fsal_type='rgw',
            bucket=bucket,
            user_id=user_id,
            cluster_id=cluster_id,
            pseudo_path=pseudo_path,
            read_only=readonly,
            squash=squash,
            addr=client_addr,
            sectype=sectype,
            xprtsec=xprtsec,
            transports=transports
        )

    # 删除命令按集群和伪路径定位导出，成功时不返回正文。
    @NFSCLICommand('nfs export rm', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_nfs_export_rm(self,
                           cluster_id: str,
                           pseudo_path: str,
                           skip_notify_nfs_server: bool = False) -> None:
        """Remove a cephfs export"""
        # 该选项只影响通知，删除引用和正文仍由管理器执行。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 下游先验证集群，再按伪路径执行删除。
        return self.export_mgr.delete_export(cluster_id=cluster_id, pseudo_path=pseudo_path)

    # 兼容旧删除命令，保留显式返回三元组的接口。
    @NFSCLICommand('nfs export delete', perm='rw')
    @object_format.ErrorResponseHandler()
    def _cmd_nfs_export_delete(self,
                               cluster_id: str,
                               pseudo_path: str,
                               skip_notify_nfs_server: bool = False) -> Tuple[int, str, str]:
        """Delete a cephfs export (DEPRECATED)"""
        # 旧入口也先更新管理器的通知策略。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 删除正常返回后才给出迁移到新命令的提示。
        self.export_mgr.delete_export(cluster_id=cluster_id, pseudo_path=pseudo_path)
        return 0, "", ("`nfs export delete` is deprecated and will be removed "
                       "in a future release, please `nfs export rm` instead.")

    # 查询指定集群的导出，默认只列伪路径，详细模式返回字典。
    @NFSCLICommand('nfs export ls', perm='r')
    @object_format.Responder()
    def _cmd_nfs_export_ls(self, cluster_id: str, detailed: bool = False) -> List[Any]:
        """List exports of a NFS cluster"""
        # 将详细程度交给导出管理器，避免接口层重复转换。
        return self.export_mgr.list_exports(cluster_id=cluster_id, detailed=detailed)

    # 按集群及客户端看到的挂载路径查询单个导出。
    @NFSCLICommand('nfs export info', perm='r')
    @object_format.Responder()
    def _cmd_nfs_export_info(self, cluster_id: str, pseudo_path: str) -> Dict[str, Any]:
        """Fetch a export of a NFS cluster given the pseudo path/binding"""
        return self.export_mgr.get_export(cluster_id=cluster_id, pseudo_path=pseudo_path)

    # 旧查询名称与 info 共用相同的伪路径查找流程。
    @NFSCLICommand('nfs export get', perm='r')
    @object_format.Responder()
    def _cmd_nfs_export_get(self, cluster_id: str, pseudo_path: str) -> Dict[str, Any]:
        """Fetch a export of a NFS cluster given the pseudo path/binding (DEPRECATED)"""
        return self.export_mgr.get_export(cluster_id=cluster_id, pseudo_path=pseudo_path)

    # 批量应用前由装饰器拒绝空文件，正文可用 JSON 或 Ganesha 语法。
    @NFSCLICommand('nfs export apply', perm='rw')
    @CLICheckNonemptyFileInput(desc='Export JSON or Ganesha EXPORT specification')
    @object_format.Responder()
    def _cmd_nfs_export_apply(self,
                              cluster_id: str,
                              inbuf: str,
                              skip_notify_nfs_server: bool = False) -> AppliedExportResults:
        """Create or update an export by `-i <json_or_ganesha_export_file>`"""
        # 为批中可能出现的 CephFS 导出提供目录用途检查。
        earmark_resolver = CephFSEarmarkResolver(
            self, client=cephfs_client_for_mgr(self))
        # 整批共用管理器上的通知选项，需重启的更新另走重启路径。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 下游先解析整份输入，再逐项应用并收集结果，批内可能部分成功。
        return self.export_mgr.apply_export(cluster_id, export_config=inbuf,
                                            earmark_resolver=earmark_resolver)

    # 密钥轮换支持整个集群或指定身份两种互斥范围。
    @NFSCLICommand('nfs cluster rotate-key', perm='rw')
    @object_format.Responder()
    def _cmd_nfs_cluster_rotate_key(self,
                                    cluster_id: str,
                                    all_daemon_and_export_keys: bool = False,
                                    auth_entities: Optional[List[str]] = None,
                                    key_type: Optional[str] = None) -> Dict[str, Any]:
        """Rotate NFS cluster/daemon and export auth keys; redeploy service if daemon keys change"""
        # 由集群管理器校验范围，刷新已轮换的导出凭据并按需请求重新部署。
        return self.nfs.rotate_keys(
            cluster_id=cluster_id,
            all_daemon_and_export_keys=all_daemon_and_export_keys,
            auth_entities=auth_entities,
            key_type=key_type
        )

    # 创建集群时从命令参数和可选文件组装同一次服务请求。
    @NFSCLICommand('nfs cluster create', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_nfs_cluster_create(self,
                                cluster_id: str,
                                placement: Optional[str] = None,
                                ingress: Optional[bool] = None,
                                virtual_ip: Optional[str] = None,
                                ingress_mode: Optional[IngressType] = None,
                                port: Optional[int] = None,
                                bind_addrs: Optional[str] = None,
                                monitoring_addrs: Optional[str] = None,
                                monitoring_port: Optional[int] = None,
                                enable_rdma: bool = False,
                                rdma_port: Optional[int] = None,
                                enable_nfsv3: bool = False,
                                enable_nfs_metrics: bool = False,
                                ingress_placement: Optional[str] = None,
                                networks: Optional[List[str]] = None,
                                clients_per_pool: Optional[int] = None,
                                inbuf: Optional[str] = None,
                                ) -> None:
        """Create an NFS Cluster"""
        # 无输入文件时不附加默认限流块或密钥服务配置。
        cluster_qos_config = None
        kmip_cert = kmip_key = kmip_ca_cert = kmip_host_list = None
        # 证书和协议参数缺省为空，几个显式开关先按关闭初始化。
        ssl_cert = ssl_key = ssl_ca_cert = tls_min_version = tls_ciphers = None
        ssl = tls_ktls = tls_debug = False
        # 只有提供正文才解析 YAML，后续按映射读取配置项。
        if inbuf:
            config = yaml.safe_load(inbuf)
            # 单独提取集群默认限流配置，后续由集群层校验。
            cluster_qos_config = config.get('cluster_qos_config')
            # 密钥服务的客户端证书、私钥、信任链与主机列表成组传入。
            kmip_cert = config.get('kmip_cert')
            kmip_key = config.get('kmip_key')
            kmip_ca_cert = config.get('kmip_ca_cert')
            kmip_host_list = config.get('kmip_host_list')
            # 从文件读取传输保护配置，缺键时 get 返回空值。
            ssl = config.get('ssl')
            ssl_cert = config.get('ssl_cert')
            ssl_key = config.get('ssl_key')
            ssl_ca_cert = config.get('ssl_ca_cert')
            tls_min_version = config.get('tls_min_version')
            tls_ktls = config.get('tls_ktls')
            tls_debug = config.get('tls_debug')
            tls_ciphers = config.get('tls_ciphers')

        # 向集群管理器移交放置、入口和协议选项，由它准备公共配置及服务规格。
        return self.nfs.create_nfs_cluster(cluster_id=cluster_id, placement=placement,
                                           virtual_ip=virtual_ip, ingress=ingress,
                                           ingress_mode=ingress_mode, port=port,
                                           cluster_qos_config=cluster_qos_config,
                                           enable_nfsv3=enable_nfsv3,
                                           enable_nfs_metrics=enable_nfs_metrics,
                                           # 业务与监控监听地址按主机分别解析，二者不共用地址表。
                                           ip_addrs=_parse_host_ip_pairs(bind_addrs),
                                           monitoring_ip_addrs=_parse_host_ip_pairs(monitoring_addrs),
                                           monitoring_port=monitoring_port,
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
                                           enable_rdma=enable_rdma,
                                           rdma_port=rdma_port,
                                           ingress_placement=ingress_placement,
                                           networks=networks,
                                           # 客户端池规模随服务规格传递，已有导出的池调整另有回调。
                                           clients_per_pool=clients_per_pool)

    # 移除集群时由集群管理器协调导出、服务和配置清理。
    @NFSCLICommand('nfs cluster rm', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_nfs_cluster_rm(self, cluster_id: str) -> None:
        """Removes an NFS Cluster"""
        return self.nfs.delete_nfs_cluster(cluster_id=cluster_id)

    # 保留旧集群删除入口的弃用提示和返回格式。
    @NFSCLICommand('nfs cluster delete', perm='rw')
    @object_format.ErrorResponseHandler()
    def _cmd_nfs_cluster_delete(self, cluster_id: str) -> Tuple[int, str, str]:
        """Removes an NFS Cluster (DEPRECATED)"""
        # 复用集群删除流程，异常时不会走到下面的成功提示。
        self.nfs.delete_nfs_cluster(cluster_id=cluster_id)
        return 0, "", ("`nfs cluster delete` is deprecated and will be removed "
                       "in a future release, please `nfs cluster rm` instead.")

    # 通过集群管理器发现集群，由其将查询异常包装为命令错误。
    @NFSCLICommand('nfs cluster ls', perm='r')
    @object_format.Responder()
    def _cmd_nfs_cluster_ls(self) -> List[str]:
        """List NFS Clusters"""
        return self.nfs.list_nfs_cluster()

    # 查询单个或全部集群，范围由可选的集群标识决定。
    @NFSCLICommand('nfs cluster info', perm='r')
    @object_format.Responder()
    def _cmd_nfs_cluster_info(self, cluster_id: Optional[str] = None) -> Dict[str, Any]:
        """Displays NFS Cluster info"""
        return self.nfs.show_nfs_cluster_info(cluster_id=cluster_id)

    # 读取用户自定义的配置正文，保留 Ganesha 文本格式。
    @NFSCLICommand('nfs cluster config get', perm='r')
    @object_format.ErrorResponseHandler()
    def _cmd_nfs_cluster_config_get(self, cluster_id: str) -> Tuple[int, str, str]:
        """Fetch NFS-Ganesha config"""
        # 集群存在但未配置用户对象时下游返回空串。
        conf = self.nfs.get_nfs_cluster_config(cluster_id=cluster_id)
        # 把原始配置放在标准输出位置，避免再编码成结构化数据。
        return 0, conf, ""

    # 设置用户配置前先拒绝空正文，已有配置由下游阻止重复添加。
    @NFSCLICommand('nfs cluster config set', perm='rw')
    @CLICheckNonemptyFileInput(desc='NFS-Ganesha Configuration')
    @object_format.EmptyResponder()
    def _cmd_nfs_cluster_config_set(self, cluster_id: str, inbuf: str) -> None:
        """Set NFS-Ganesha config by `-i <config_file>`"""
        # 下游写入对象并追加引用，只有纯日志块配置可跳过额外重启。
        return self.nfs.set_nfs_cluster_config(cluster_id=cluster_id, nfs_config=inbuf)

    # 重置时删除用户配置及其公共引用，保留其他配置对象。
    @NFSCLICommand('nfs cluster config reset', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_nfs_cluster_config_reset(self, cluster_id: str) -> None:
        """Reset NFS-Ganesha Config to default"""
        # 下游先读取旧内容，据此决定删除后是否还需重启。
        return self.nfs.reset_nfs_cluster_config(cluster_id=cluster_id)

    # 提供直接返回逐项应用结果的模块间调用入口。
    def export_apply(self, cluster_id: str, export_config: str) -> AppliedExportResults:
        """Create or update an export by `export_config` which can be json string or ganesha export specification"""
        # 与命令入口共用客户端和目录用途检查能力。
        earmark_resolver = CephFSEarmarkResolver(
            self, client=cephfs_client_for_mgr(self))
        # 此路径没有重新设置共享管理器的通知开关。
        return self.export_mgr.apply_export(cluster_id, export_config=export_config,
                                            earmark_resolver=earmark_resolver)

    # 为模块调用方提供跨集群或按集群列举的两条路径。
    def export_ls(self, cluster_id: Optional[str] = None, detailed: bool = False) -> List[Dict[Any, Any]]:
        # 省略集群时汇总所有导出字典，此分支不看详细开关。
        if not (cluster_id):
            return self.export_mgr.list_all_exports()
        # 指定集群时才允许只取伪路径。
        return self.export_mgr.list_exports(cluster_id, detailed)

    # 按集群内编号读取导出，未找到时返回空值。
    def export_get(self, cluster_id: str, export_id: int) -> Optional[Dict[str, Any]]:
        return self.export_mgr.get_export_by_id(cluster_id, export_id)

    # 模块间删除使用伪路径，直接交给共享管理器。
    def export_rm(self, cluster_id: str, pseudo: str) -> None:
        self.export_mgr.delete_export(cluster_id=cluster_id, pseudo_path=pseudo)

    # 直接取得集群标识列表，未配置编排器时可回退到配置池。
    def cluster_ls(self) -> List[str]:
        return available_clusters(self)

    # 复用集群信息查询逻辑，未指定标识时由下游汇总。
    def cluster_info(self, cluster_id: Optional[str] = None) -> Dict[str, Any]:
        return self.nfs.show_nfs_cluster_info(cluster_id=cluster_id)

    # 将模块调用方的结构化参数转换成集群创建流程所需的类型。
    def cluster_create(self,
                       cluster_id: str,
                       placement: Optional[Union[str, Dict]] = None,
                       ingress: Optional[bool] = None,
                       virtual_ip: Optional[str] = None,
                       ingress_mode: Optional[Union[str, IngressType]] = None,
                       port: Optional[int] = None,
                       bind_addrs: Optional[Union[str, List[Dict[str, str]]]] = None,
                       monitoring_addrs: Optional[Union[str, List[Dict[str, str]]]] = None,
                       monitoring_port: Optional[int] = None,
                       enable_rdma: bool = False,
                       rdma_port: Optional[int] = None,
                       enable_nfsv3: bool = False,
                       ingress_placement: Optional[Union[str, Dict]] = None,
                       networks: Optional[Union[str, List[str]]] = None,
                       clients_per_pool: Optional[int] = None) -> None:
        """Python API for creating an NFS cluster (no CLI EmptyResponder wrapper).

        All placement/address/network parameters accept either their native JSON
        forms (dicts and lists, as sent by the dashboard) or the pre-formatted
        strings used by the CLI path.  Normalisation is done here so that every
        caller shares one code path.
        """
        # 统一调用集群管理器，沿用与命令行相同的创建逻辑。
        return self.nfs.create_nfs_cluster(
            cluster_id=cluster_id,
            # 主服务和入口服务各自解析放置要求。
            placement=_normalize_placement(placement),
            virtual_ip=virtual_ip,
            ingress=ingress,
            # 将字符串或枚举统一为下游识别的入口模式。
            ingress_mode=_normalize_ingress_mode(ingress_mode),
            port=port,
            enable_nfsv3=enable_nfsv3,
            # 两套监听地址分别整理成绑定串，再转换成主机到地址的映射。
            ip_addrs=_parse_host_ip_pairs(_normalize_bind_addrs(bind_addrs)),
            monitoring_ip_addrs=_parse_host_ip_pairs(_normalize_bind_addrs(monitoring_addrs)),
            monitoring_port=monitoring_port,
            enable_rdma=enable_rdma,
            rdma_port=rdma_port,
            # 入口放置和服务网络可分别省略，客户端池规模原样传递。
            ingress_placement=_normalize_placement(ingress_placement),
            networks=_normalize_networks(networks),
            clients_per_pool=clients_per_pool,
        )

    # 通过重新应用服务规格完成局部更新，未提供的字段尽量沿用现值。
    def cluster_update(self,
                       cluster_id: str,
                       placement: Optional[Union[str, Dict]] = None,
                       ingress: Optional[bool] = None,
                       virtual_ip: Optional[str] = None,
                       ingress_mode: Optional[Union[str, IngressType]] = None,
                       port: Optional[int] = None,
                       bind_addrs: Optional[Union[str, List[Dict[str, str]]]] = None,
                       monitoring_port: Optional[int] = None,
                       enable_rdma: Optional[bool] = None,
                       rdma_port: Optional[int] = None,
                       enable_nfsv3: Optional[bool] = None,
                       ingress_placement: Optional[Union[str, Dict]] = None,
                       networks: Optional[Union[str, List[str]]] = None) -> None:
        """Python API for updating an existing NFS cluster by re-applying the spec.

        Parameter forms match ``cluster_create``: the dashboard may send JSON
        dicts/lists, while the CLI path uses pre-formatted strings. Normalisation
        is shared so callers do not reimplement it.
        """
        # 先统一主服务放置、入口模式及入口放置，输入无效时尚未改动服务。
        placement = _normalize_placement(placement)
        ingress_mode = _normalize_ingress_mode(ingress_mode)
        ingress_placement = _normalize_placement(ingress_placement)
        # 网络列表为空表示清除，空值表示保留。
        networks = _normalize_networks(networks)

        # None leaves the deployed bind addresses in place. An explicit empty
        # string or empty list clears them. Non-empty values are normalised the
        # same way as create.
        # 先保留未指定状态，避免局部编辑误清除监听绑定。
        ip_addrs = None
        # 只有调用方显式传入绑定参数才准备替换地址表。
        if bind_addrs is not None:
            # 空串和空列表都转换成明确的空映射。
            if bind_addrs == '' or bind_addrs == []:
                ip_addrs = {}
            else:
                # 非空输入若没有解析出有效地址对，也会落到清除绑定的分支。
                ip_addrs = _parse_host_ip_pairs(
                    _normalize_bind_addrs(bind_addrs)) or {}

        # Re-apply the deployed specs. Settings the editor cannot represent
        # (TLS, KMIP, metrics, monitoring bindings) are copied from the
        # current services and only the requested fields change.
        # 以编排器返回的现有规格为更新基准，不能只靠配置对象重建。
        existing_nfs = get_nfs_spec_for_cluster(self, cluster_id)
        # 查询失败和确实不存在都可能返回空值，此处统一报集群未找到。
        if existing_nfs is None:
            raise ClusterNotFound()
        # 初始假定没有独立的入口服务，随后按完整服务名查询。
        existing_ingress: Optional[IngressSpec] = None
        completion = self.describe_service(
            service_type='ingress',
            service_name=f'ingress.nfs.{cluster_id}')
        # 先检查编排错误，不能把失败的查询当成未配置入口。
        ingress_services = orchestrator.raise_if_exception(completion)
        # 有匹配服务时保存首个规格，供合并和失败恢复使用。
        if ingress_services:
            existing_ingress = cast(IngressSpec, ingress_services[0].spec)
        # Only tear down HA when the caller explicitly disables ingress.
        # Omitting ingress/VIP must preserve an existing ingress service on
        # partial updates. ingress=True without a VIP keeps the deployed VIP;
        # it is not treated as removal.
        # 只有明确传入假值才拆除入口，省略参数不触发删除。
        disabling_ingress = ingress is False
        # 禁用时忽略同时传入的虚拟地址，避免下游重新生成入口。
        effective_vip = None if disabling_ingress else virtual_ip
        # 未禁用且请求未给出地址时，尝试沿用已部署的地址。
        if not disabling_ingress and not effective_vip:
            # 有独立入口规格时从该规格取值。
            if existing_ingress is not None:
                effective_vip = getattr(existing_ingress, 'virtual_ip', None)
            else:
                # keepalive-only stores the VIP on the NFS service spec
                # 没有独立入口时再从 NFS 规格查找虚拟地址。
                effective_vip = getattr(existing_nfs, 'virtual_ip', None)
        # 显式开启而又无法确定地址时，在移除或应用服务前拒绝请求。
        if ingress is True and not effective_vip:
            raise NFSInvalidOperation('ingress currently requires a virtual_ip')

        # 基于旧规格构造并校验候选配置，校验通过后才开始改变服务。
        nfs_spec, ingress_spec = self.nfs.prepare_cluster_update(
            existing_nfs,
            # 禁用时不把旧入口交给合并流程，但仍在本层保留恢复所需的引用。
            None if disabling_ingress else existing_ingress,
            cluster_id=cluster_id,
            placement=placement,
            virtual_ip=effective_vip,
            ingress_mode=ingress_mode,
            port=port,
            enable_nfsv3=enable_nfsv3,
            ip_addrs=ip_addrs,
            monitoring_port=monitoring_port,
            enable_rdma=enable_rdma,
            rdma_port=rdma_port,
            ingress_placement=ingress_placement,
            networks=networks,
        )
        # 关闭入口要先移除旧服务，再单独应用 NFS 规格。
        if disabling_ingress:
            # 移除失败会直接上抛，尚未进入下方的恢复区间。
            self.nfs.remove_ingress_service(cluster_id, existing_ingress)
            try:
                # 入口已移除，此次只向编排器提交 NFS 规格。
                return self.nfs.apply_prepared_cluster_update(nfs_spec, None)
            # 仅在这一步应用失败时尝试重新提交先前的入口规格。
            except Exception:
                self._restore_ingress_service(cluster_id, existing_ingress)
                # 即使恢复请求成功，也要让调用方看到原始更新失败。
                raise
        # 常规路径先应用 NFS 再按需应用入口，后者失败不会自动撤销前者。
        return self.nfs.apply_prepared_cluster_update(nfs_spec, ingress_spec)

    # 尽力恢复禁用入口前保存的规格，不替换原始更新错误。
    def _restore_ingress_service(self, cluster_id: str, existing_ingress: Optional[Any]) -> None:
        # 原先没有独立入口就没有需要重新提交的服务。
        if existing_ingress is None:
            return
        try:
            # 检查恢复请求的编排结果，此处不等待入口实际就绪。
            orchestrator.raise_if_exception(self.apply_ingress(existing_ingress))
        # 恢复失败只记日志，外层仍重新抛出 NFS 更新异常。
        except Exception:
            log.exception(
                "Failed to restore ingress service ingress.nfs.%s after the NFS update failed",
                cluster_id)

    # 模块调用方直接复用集群删除流程，无需解包命令回复。
    def cluster_rm(self, cluster_id: str) -> None:
        """Python API for removing an NFS cluster (no CLI EmptyResponder wrapper)."""
        return self.nfs.delete_nfs_cluster(cluster_id=cluster_id)

    # This method is called by the cephadm module (../cephadm/services/nfs.py)
    # when an NFS service spec enables or raises clients_per_pool, just before
    # the daemons are reconfigured for it. Do not change the interface without
    # updating the cephadm code.
    # 接收 cephadm 按服务规格发起的池规模调整，返回新增的身份列表。
    def reconcile_client_pool(self, cluster_id: str, clients_per_pool: int) -> List[str]:
        """Top up the CephFS client pool of a cluster to clients_per_pool users.

        Lets ``clients_per_pool`` be enabled or raised on an NFS cluster that
        already has exports, without recreating them.
        """
        # 下游按集群加锁，扫描根挂载导出并按文件系统补缺或移除多余成员。
        return self.export_mgr.reconcile_client_pool(cluster_id, clients_per_pool)

    # 返回本模块保存的集群管理器实例，调用方共享其状态。
    def fetch_nfs_cluster_obj(self) -> NFSCluster:
        return self.nfs

    # 为单个导出启用带宽控制，适用的限流粒度从集群配置取得。
    @CLICommand('nfs export qos enable bandwidth_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_export_qos_bw_enable(self,
                                  cluster_id: str,
                                  pseudo_path: str,
                                  combined_rw_bw_ctrl: bool = False,
                                  max_export_write_bw: str = '0',
                                  max_export_read_bw: str = '0',
                                  max_client_write_bw: str = '0',
                                  max_client_read_bw: str = '0',
                                  max_export_combined_bw: str = '0',
                                  max_client_combined_bw: str = '0',
                                  skip_notify_nfs_server: bool = False
                                  ) -> None:
        """enable QOS bandwidth control for NFS export and set different bandwidth"""
        try:
            # 跳过通知时仍写回导出，本入口不会自动补发通知。
            self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
            # 先按每秒字节数校验分向和合并额度，组合约束留给导出层。
            bw_obj = QOSBandwidthControl(enable_bw_ctrl=True,
                                         combined_bw_ctrl=combined_rw_bw_ctrl,
                                         export_writebw=max_export_write_bw,
                                         export_readbw=max_export_read_bw,
                                         client_writebw=max_client_write_bw,
                                         client_readbw=max_client_read_bw,
                                         export_rw_bw=max_export_combined_bw,
                                         client_rw_bw=max_client_combined_bw)
        # 构造失败转成命令错误，此时尚未提交导出变更。
        except Exception as e:
            raise object_format.ErrorResponse.wrap(e)
        # 下游按伪路径找到导出，对照集群限流设置检查后更新导出对象。
        return self.export_mgr.enable_export_qos_bw(cluster_id=cluster_id,
                                                    pseudo_path=pseudo_path,
                                                    bw_obj=bw_obj)

    # 查询导出限流块，存在时下游还会附带可用的集群开关。
    @CLICommand('nfs export qos get', perm='r')
    @object_format.Responder()
    def _cmd_export_qos_get(self, cluster_id: str, pseudo_path: str) -> Dict[str, int]:
        """Get NFS export QOS config"""
        return self.export_mgr.get_export_qos(cluster_id, pseudo_path)

    # 只停用导出带宽控制，已有操作数控制可继续生效。
    @CLICommand('nfs export qos disable bandwidth_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_export_qos_bw_disable(self,
                                   cluster_id: str,
                                   pseudo_path: str,
                                   skip_notify_nfs_server: bool = False) -> None:
        """Disable NFS export QOS bandwidth control"""
        # 保留本次更新是否跳过公共对象通知的选择。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 下游重算总开关并写回该导出的限流块。
        return self.export_mgr.disable_export_qos_bw(cluster_id, pseudo_path)

    # 为集群设置默认带宽额度，命令同时指定限流粒度。
    @CLICommand('nfs cluster qos enable bandwidth_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_cluster_qos_bw_enable(self,
                                   cluster_id: str,
                                   qos_type: UserQoSType,
                                   combined_rw_bw_ctrl: bool = False,
                                   max_export_write_bw: str = '0',
                                   max_export_read_bw: str = '0',
                                   max_client_write_bw: str = '0',
                                   max_client_read_bw: str = '0',
                                   max_export_combined_bw: str = '0',
                                   max_client_combined_bw: str = '0') -> None:
        """Enable QOS bandwidth control for NFS cluster and set default export and client max bandwidth"""
        try:
            # 构造启用状态的控制对象，读写合并开关决定后续必填项。
            bw_obj = QOSBandwidthControl(enable_bw_ctrl=True,
                                         combined_bw_ctrl=combined_rw_bw_ctrl,
                                         export_writebw=max_export_write_bw,
                                         export_readbw=max_export_read_bw,
                                         client_writebw=max_client_write_bw,
                                         client_readbw=max_client_read_bw,
                                         export_rw_bw=max_export_combined_bw,
                                         client_rw_bw=max_client_combined_bw)
        # 单项数值错误在提交集群配置前转换成命令响应异常。
        except Exception as e:
            raise object_format.ErrorResponse.wrap(e)
        # 交由集群层核实粒度是否兼容现有配置并检查必填额度。
        return self.nfs.enable_cluster_qos_bw(cluster_id=cluster_id,
                                              # 按命令枚举的值查内部成员，写出时再使用 Ganesha 的拼写。
                                              qos_type=QOSType[qos_type.value],
                                              bw_obj=bw_obj)

    # 禁用集群带宽控制时，下游依据操作数开关决定是否保留总开关。
    @CLICommand('nfs cluster qos disable bandwidth_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_cluster_qos_bw_disable(self, cluster_id: str) -> None:
        """Disable QOS bandwidth control for NFS cluster"""
        return self.nfs.disable_cluster_qos_bw(cluster_id)

    # 修改已有集群限流配置的主机同步间隔，单位为毫秒。
    @CLICommand('nfs cluster qos set', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_nfs_cluster_global_qos(self,
                                    cluster_id: str,
                                    msg_interval: int) -> None:
        """Set the message interval for cluster QoS synchronization among hosts."""
        # 保留原粒度和总开关，找不到已有配置时由下游拒绝。
        return self.nfs.cluster_qos_set_config(cluster_id, msg_interval)

    # 查询集群默认限流参数，已有集群未配置限流时返回空字典。
    @CLICommand('nfs cluster qos get', perm='r')
    @object_format.Responder()
    def _cmd_cluster_qos_get(self, cluster_id: str) -> Dict[str, Any]:
        """Get QOS configuration of NFS cluster"""
        return self.nfs.get_cluster_qos(cluster_id)

    # 对指定导出设置每秒操作数上限，粒度沿用集群设置。
    @CLICommand('nfs export qos enable ops_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_export_qos_ops_enable(self,
                                   cluster_id: str,
                                   pseudo_path: str,
                                   max_export_iops: int = 0,
                                   max_client_iops: int = 0,
                                   skip_notify_nfs_server: bool = False
                                   ) -> None:
        """enable QOS IOPS control for NFS export"""
        try:
            # 通知策略作用于后续导出对象写回。
            self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
            # 分别校验整个导出和单个客户端的每秒操作数。
            ops_obj = QOSOpsControl(enable_iops_ctrl=True,
                                    max_export_iops=max_export_iops,
                                    max_client_iops=max_client_iops)
        # 越界时返回命令错误，不进入导出更新流程。
        except Exception as e:
            raise object_format.ErrorResponse.wrap(e)
        # 由导出管理器检查集群限制，再更新对应伪路径的配置。
        return self.export_mgr.enable_export_qos_ops(cluster_id=cluster_id,
                                                     pseudo_path=pseudo_path,
                                                     ops_obj=ops_obj)

    # 停用导出操作数控制时仍允许带宽项维持总开关。
    @CLICommand('nfs export qos disable ops_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_export_qos_ops_disable(self,
                                    cluster_id: str,
                                    pseudo_path: str,
                                    skip_notify_nfs_server: bool = False) -> None:
        """Disable NFS export QOS IOPS control"""
        # 此处只决定是否跳过写入后的通知。
        self.export_mgr.skip_notify_nfs_server = skip_notify_nfs_server
        # 重算总开关并替换该导出的操作数控制项。
        return self.export_mgr.disable_export_qos_ops(cluster_id, pseudo_path)

    # 按选定粒度配置集群默认的每秒操作数上限。
    @CLICommand('nfs cluster qos enable ops_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_cluster_qos_ops_enable(self,
                                    cluster_id: str,
                                    qos_type: UserQoSType,
                                    max_export_iops: int = 0,
                                    max_client_iops: int = 0,
                                    ) -> None:
        """enable QOS IOPS control for NFS cluster"""
        try:
            # 先校验两种范围的数值，零值是否允许由后续粒度检查决定。
            ops_obj = QOSOpsControl(enable_iops_ctrl=True,
                                    max_export_iops=max_export_iops,
                                    max_client_iops=max_client_iops)
        # 数值无效时交给命令响应层报告错误。
        except Exception as e:
            raise object_format.ErrorResponse.wrap(e)
        # 将命令粒度映射为内部枚举，交由集群层检查并写回默认块。
        return self.nfs.enable_cluster_qos_ops(cluster_id=cluster_id,
                                               qos_type=QOSType[qos_type.value],
                                               ops_obj=ops_obj)

    # 关闭集群操作数控制，带宽仍启用时下游保留总开关。
    @CLICommand('nfs cluster qos disable ops_control', perm='rw')
    @object_format.EmptyResponder()
    def _cmd_cluster_qos_ops_disable(self, cluster_id: str) -> None:
        """Disable NFS cluster QOS IOPS control"""
        return self.nfs.disable_cluster_qos_ops(cluster_id)
