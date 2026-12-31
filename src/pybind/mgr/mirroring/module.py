from typing import List, Optional

from .cli import MirroringCLICommand

from mgr_module import MgrModule, Option, NotifyType

from .fs.snapshot_mirror import FSSnapshotMirror

# 活跃 Mgr 在取得首份 FSMap 后启动此模块，由同一个镜像管理对象接收命令和后续通知。
class Module(MgrModule):
    # 基类从这张表导出命令描述，收到命令时也按前缀在同一张表中查找处理函数。
    CLICommand = MirroringCLICommand
    # 向 Mgr 注册可在运行时调整的镜像指标缓存选项。
    MODULE_OPTIONS: List[Option] = [
        # 默认允许复用从 OMAP 读取的同步指标，关闭后查询直接读取 OMAP。
        Option(
            'snapshot_mirror_metrics_cache_enabled',
            type='bool',
            default=True,
            desc='Cache fs snapshot mirror status omap metrics',
            runtime=True,
        ),
        # 完整查询和局部查询共用以秒计的缓存有效期，默认均为 15 秒。
        Option(
            'snapshot_mirror_metrics_cache_ttl',
            type='secs',
            default=15,
            desc='TTL for cached fs snapshot mirror status omap metrics',
            runtime=True,
        ),
    ]
    # 订阅文件系统映射变更，以便跟踪哪些文件系统已启用或停用镜像。
    NOTIFY_TYPES = [NotifyType.fs_map]

    # 每次创建活跃模块实例时，从集群当前状态重建本地镜像策略。
    def __init__(self, *args, **kwargs):
        # 先初始化基类，供镜像管理对象访问 Mgr 的集群视图和 RADOS 连接。
        super().__init__(*args, **kwargs)
        # 按 FSMap 中的镜像配置找到元数据池，从池中恢复目录映射和镜像实例。
        self.fs_snapshot_mirror = FSSnapshotMirror(self)

    # Mgr 更新集群视图后异步投递通知，fs_map 的通知标识为空。
    def notify(self, notify_type: NotifyType, notify_id):
        # 下层与命令共用一把锁，重新读取当前 FSMap 并按镜像集合增建或关闭策略。
        self.fs_snapshot_mirror.notify(notify_type)

    # 为指定文件系统启用快照镜像，目录策略由后续 FSMap 通知建立。
    @MirroringCLICommand.Write('fs snapshot mirror enable')
    def snapshot_mirror_enable(self,
                               fs_name: str):
        """Enable snapshot mirroring for a filesystem"""
        # 下层先在元数据池创建镜像对象，再请求 MON 启用镜像，原样返回结果码、输出和错误信息。
        return self.fs_snapshot_mirror.enable_mirror(fs_name)

    # 请求 MON 停用整个文件系统的镜像。
    @MirroringCLICommand.Write('fs snapshot mirror disable')
    def snapshot_mirror_disable(self,
                                fs_name: str):
        """Disable snapshot mirroring for a filesystem"""
        # 命令应答不等待本地策略关闭，刷新时才会移除已退出镜像集合的文件系统。
        return self.fs_snapshot_mirror.disable_mirror(fs_name)

    # 保留直接指定远端客户端和集群的旧入口，命令前缀由装饰器确定。
    @MirroringCLICommand.Write('fs snapshot mirror peer_add')
    def snapshot_mirorr_peer_add(self,
                                 fs_name: str,
                                 remote_cluster_spec: str,
                                 remote_fs_name: Optional[str] = None,
                                 remote_mon_host: Optional[str] = None,
                                 cephx_key: Optional[str] = None):
        """Add a remote filesystem peer"""
        # 默认不覆盖远端连接配置，单独提供地址或密钥时也传空字典。
        conf = {}
        # 只有两项都非空时才提供可供下层保存的整组连接参数。
        if remote_mon_host and cephx_key:
            # 转成远端 RADOS 连接使用的监视器地址和认证密钥配置名。
            conf['mon_host'] = remote_mon_host
            conf['key'] = cephx_key
        # 远端文件系统名缺省时沿用本地名称，已登记的相同目标直接返回成功，不更新密钥。
        # 新目标先在远端标记来源，再向 MON 登记，登记失败时仅尝试清理连接配置。
        r, out, err = self.fs_snapshot_mirror.peer_add(fs_name, remote_cluster_spec,
                                                       remote_fs_name, remote_conf=conf)
        # 即便下层返回失败也在普通输出中追加弃用提示。
        out = (f"{out}\n"
               "Warning: The 'peer_add' command is deprecated and will be removed in a "
               "future release. Use 'peer_bootstrap' instead.\n")
        # 保留下层结果码和错误信息，调用方仍可据此判断登记是否成功。
        return r, out, err

    # 按对端 UUID 列出当前 FSMap 中登记的远端文件系统。
    @MirroringCLICommand.Read('fs snapshot mirror peer_list')
    def snapshot_mirror_peer_list(self,
                                  fs_name: str,
                                  format: str = 'json'):
        """List configured peers for a file system"""
        # 下层要求本地镜像策略已建立，只有 json-pretty 会为结果增加缩进。
        return self.fs_snapshot_mirror.peer_list(fs_name, format)

    # 用文件系统名和对端 UUID 定位要解除的镜像关系。
    @MirroringCLICommand.Write('fs snapshot mirror peer_remove')
    def snapshot_mirror_peer_remove(self,
                                    fs_name: str,
                                    peer_uuid: str):
        """Remove a filesystem peer"""
        # 下层先尝试清除远端来源标记，再请求 MON 移除对端，成功后才删除连接配置。
        return self.fs_snapshot_mirror.peer_remove(fs_name, peer_uuid)

    # 在目标集群生成供源集群导入的对端令牌。
    @MirroringCLICommand.Write('fs snapshot mirror peer_bootstrap create')
    def snapshot_mirror_peer_bootstrap_create(self,
                                              fs_name: str,
                                              client_name: str,
                                              site_name: str):
        """Bootstrap a filesystem peer"""
        # 下层为指定客户端授权并取回密钥，连同站点名、文件系统名和集群连接信息编码到令牌中。
        return self.fs_snapshot_mirror.peer_bootstrap_create(fs_name, client_name, site_name)

    # 将令牌描述的远端文件系统登记为本地文件系统的镜像对端。
    @MirroringCLICommand.Write('fs snapshot mirror peer_bootstrap import')
    def snapshot_mirror_peer_bootstrap_import(self,
                                              fs_name: str,
                                              token: str):
        """Import a bootstrap token"""
        # 下层解码令牌后复用对端添加流程，Base64 或 JSON 解析失败时返回 EINVAL。
        return self.fs_snapshot_mirror.peer_bootstrap_import(fs_name, token)

    # 把目录交给指定文件系统的镜像策略跟踪。
    @MirroringCLICommand.Write('fs snapshot mirror add')
    def snapshot_mirror_add_dir(self,
                                fs_name: str,
                                path: str):
        """Add a directory for snapshot mirroring"""
        # 下层规范化路径并检查冲突，原目录还在移除时返回 EAGAIN，调用方可稍后重试。
        # 需要调度时先等初始映射更新回调，再排队分配实例，命令不等待快照同步。
        return self.fs_snapshot_mirror.add_dir(fs_name, path)

    # 请求停止跟踪指定目录，保留文件系统内其他目录的镜像配置。
    @MirroringCLICommand.Write('fs snapshot mirror remove')
    def snapshot_mirror_remove_dir(self,
                                   fs_name: str,
                                   path: str):
        """Remove a snapshot mirrored directory"""
        # 下层等移除标记的写请求回调后再推进解绑，返回成功时目录仍可能处于清理中。
        return self.fs_snapshot_mirror.remove_dir(fs_name, path)

    # 查询镜像策略当前跟踪的目录集合。
    @MirroringCLICommand.Read('fs snapshot mirror ls')
    def snapshot_mirror_ls(self,
                           fs_name: str):
        """List the snapshot mirrored directories"""
        # 直接列出目录状态表中的路径，尚未分配实例的目录也可能在列。
        return self.fs_snapshot_mirror.list_dirs(fs_name)

    # 查询单个目录与镜像实例的关联进度。
    @MirroringCLICommand.Read('fs snapshot mirror dirmap')
    def snapshot_mirror_dirmap(self,
                               fs_name: str,
                               path: str):
        """Get current mirror instance map for a directory"""
        # 策略按规范化路径查找目录状态，未跟踪时返回 ENOENT。
        return self.fs_snapshot_mirror.status(fs_name, path)

    # 从实例一侧查看同一文件系统内的目录分配情况。
    @MirroringCLICommand.Read('fs snapshot mirror show distribution')
    def snapshot_mirror_distribution(self,
                                     fs_name: str):
        """Get current instance to directory map for a filesystem"""
        # 策略按实例统计映射中的目录数，结果不包含各目录的路径。
        return self.fs_snapshot_mirror.show_distribution(fs_name)

    @MirroringCLICommand.Read('fs snapshot mirror daemon status')
    def snapshot_mirror_daemon_status(self,
                                      format: str = 'json'):
        """Get mirror daemon status"""
        return self.fs_snapshot_mirror.daemon_status(format)

    @MirroringCLICommand.Read('fs snapshot mirror status')
    def snapshot_mirror_status(self,
                               fs_name: str,
                               mirrored_dir_path: Optional[str] = None,
                               _end_positional_: int = 0,
                               peer_uuid: Optional[str] = None):
        """Get snapshot mirror metrics for a filesystem (optional mirrored directory and peer)"""
        return self.fs_snapshot_mirror.metrics_status(fs_name, mirrored_dir_path,
                                                      peer_uuid)

    # 为已跟踪目录中的指定快照设置检查点。
    @MirroringCLICommand.Write('fs snapshot mirror checkpoint add')
    def snapshot_mirror_checkpoint_add(self,
                                       fs_name: str,
                                       path: str,
                                       snap_name: str):
        """Add a checkpoint for a snapshot"""
        # 下层在锁内排除移除中的目录，解锁后写本地快照元数据，再尝试异步通知关联实例。
        return self.fs_snapshot_mirror.checkpoint_add(fs_name, path, snap_name)

    # 取消指定快照的检查点标记，保留快照本身。
    @MirroringCLICommand.Write('fs snapshot mirror checkpoint remove')
    def snapshot_mirror_checkpoint_remove(self,
                                          fs_name: str,
                                          path: str,
                                          snap_name: str):
        """Remove a checkpoint from a snapshot"""
        # 下层读取本地快照元数据，找不到检查点时返回 ENOENT。
        return self.fs_snapshot_mirror.checkpoint_remove(fs_name, path, snap_name)

    # 根据本地快照元数据列出目录下的检查点。
    @MirroringCLICommand.Read('fs snapshot mirror checkpoint ls')
    def snapshot_mirror_checkpoint_ls(self,
                                       fs_name: str,
                                       path: str,
                                       format: str = 'json'):
        """List all checkpoints for a directory"""
        # 读取单个快照信息遇到 MirrorException 时跳过该项，其余检查点按快照编号排序后输出。
        return self.fs_snapshot_mirror.checkpoint_ls(fs_name, path, format)

    # 选取目录中编号最大的已有快照设置检查点。
    @MirroringCLICommand.Write('fs snapshot mirror checkpoint now')
    def snapshot_mirror_checkpoint_now(self,
                                       fs_name: str,
                                       path: str):
        """Create a checkpoint on the latest snapshot"""
        # 没有快照时返回 ENOENT，写好标记后即使尚无关联实例可通知也能返回成功。
        return self.fs_snapshot_mirror.checkpoint_now(fs_name, path)
