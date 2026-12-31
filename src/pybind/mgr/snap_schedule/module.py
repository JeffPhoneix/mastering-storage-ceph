"""
Copyright (C) 2019 SUSE

LGPL2.1.  See file COPYING.
"""
import errno
import json
import sqlite3
from typing import Any, Dict, Optional, Tuple, Union
from .fs.schedule_client import SnapSchedClient
from mgr_module import MgrModule, Option, NotifyType
from mgr_util import CephfsConnectionException
from threading import Event

from .cli import SnapScheduleCLICommand


# 活动 mgr 在这里接收快照计划命令，数据库访问和定时执行交给同一个客户端。
class Module(MgrModule):
    # 基类从这张表导出命令描述，收到请求后再用同一前缀查找处理函数。
    CLICommand = SnapScheduleCLICommand
    # 只订阅文件系统映射更新，mgr 主备切换由外层按 MgrMap 处理。
    NOTIFY_TYPES = [NotifyType.fs_map]

    # 客户端在添加计划和挑选下次执行项时读取运行期配置。
    MODULE_OPTIONS = [
        # 默认拒绝新增分钟级计划，刷新定时器时也跳过已有的分钟级记录。
        Option(
            'allow_m_granularity',
            type='bool',
            default=False,
            desc='allow minute scheduled snapshots',
            runtime=True,
        ),
        Option(
            'dump_on_update',
            type='bool',
            default=False,
            desc='dump database to debug log on update',
            runtime=True,
        ),

    ]

    # 创建活动实例时就恢复已有计划，无需等待第一条命令或映射通知。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 客户端构造时要通过模块读取集群状态，先初始化 mgr 提供的接口。
        super(Module, self).__init__(*args, **kwargs)
        # 初始未置位，只有未知命令的兜底路径会等待 serve 发出信号。
        self._initialized = Event()
        # 客户端逐个文件系统读取计划库，按路径重新计算下一次触发时间。
        self.client = SnapSchedClient(self)

    # mgr 更新缓存后异步投递通知，空的通知标识无法指出哪个文件系统消失了。
    def notify(self, notify_type: NotifyType, notify_id: str) -> None:
        # 其他类型的更新不能作为清理文件系统引用的依据。
        if notify_type != NotifyType.fs_map:
            return
        # 回调执行时再取当前映射，期间可能已经有更新的版本到达。
        fs_map = self.get('fs_map')
        # 没取到映射就保留引用，有映射但文件系统列表为空时仍要继续清理。
        if not fs_map:
            return

        # we don't know for which fs config has been changed
        # 客户端以文件系统名和路径索引定时器，先收齐仍在映射中的名称。
        fs_names = set()
        for fs in fs_map['filesystems']:
            # 与命令校验使用同一个名称字段，文件系统编号不参与此次比对。
            fs_name = fs['mdsmap']['fs_name']
            fs_names.add(fs_name)

        # 客户端先在定时器锁下取消缺失项，再换连接锁关闭这些名称对应的计划库。
        self.client.delete_references_to_unavailable_fs(fs_names)

    # 只在指定文件系统和组的子卷列表中查找同名项。
    def _subvolume_exist(self, fs: str, subvol: Union[str, None], group: Union[str, None]) -> bool:
        # 由 volumes 解释组名，未指定组时沿用它的默认组规则。
        rc, subvolumes, err = self.remote('volumes', 'subvolume_ls', fs, group)
        # 列举成功才解析输出，非零返回码与遍历未命中都落到 False。
        if rc == 0:
            # 逐项比较完整名称，首个匹配即可结束查找。
            for svj in json.loads(subvolumes):
                if subvol == svj['name']:
                    return True

        return False

    # 读取子卷布局版本，供调用方决定快照应建在哪一层目录。
    def _subvolume_flavor(self, fs: str, subvol: Union[str, None], group: Union[str, None]) -> str:
        # 路径查询不提供布局版本，需要另向 volumes 请求同一子卷的详情。
        rc, subvol_info, err = self.remote('volumes', 'subvolume_info', fs, subvol, group)
        # 此处未检查返回码，无法解析的输出会抛到命令层。
        svi_json = json.loads(subvol_info)
        # 正常版本来自子卷的整数 VERSION，缺字段时让调用方走未知版本分支。
        return svi_json.get('flavor', 'bad_flavor')  # 1 or 2 etc.

    # 返回状态码、计划使用的路径和提示，成功时提示也可能说明用户路径被忽略。
    def _resolve_subvolume_path(self, fs: str, path: str, subvol: Union[str, None], group: Union[str, None]) -> Tuple[int, str, str]:
        # 两个定位参数都省略才原样使用路径，此处不检查目录是否存在。
        if subvol is None and group is None:
            return 0, path, ''

        rc = -1
        subvol_path = ''
        # 只给组名也会进入查找，不能把整个组当成一个子卷。
        if self._subvolume_exist(fs, subvol, group):
            # 使用 volumes 返回的实际目录，避免根据子卷名自行拼接内部路径。
            rc, subvol_path, err = self.remote('volumes', 'subvolume_getpath', fs, subvol, group)
            # 列举与取路径是两次调用，后者失败时保留其错误码并清空目标路径。
            if rc != 0:
                return rc, '', f'Could not resolve subvol:{subvol} path in fs:{fs}'
            else:
                # 取到目录后仍需区分数据目录与快照所在目录。
                subvol_flavor = self._subvolume_flavor(fs, subvol, group)
                # 第一版直接在返回的目录上安排快照。
                if subvol_flavor == 1:  # v1
                    return 0, subvol_path, f'Ignoring user specified path:{path} for subvol'
                # 第二版在数据目录的父目录上安排快照，保留 /.. 作为计划路径的一部分。
                if subvol_flavor == 2:  # v2
                    err = '';
                    # 用户已经指定同一父目录写法时省略忽略路径的提示。
                    if path != "/..":
                        err = f'Ignoring user specified path:{path} for subvol'
                    return 0, subvol_path + "/..", err

                # 未识别的布局无法确定快照目录，拒绝退回用户路径。
                return -errno.EINVAL, '', f'Unhandled subvol flavor:{subvol_flavor}'
        else:
            # 列举返回错误码也会在这里被归为无此子卷。
            return -errno.EINVAL, '', f'No such subvol: {group}::{subvol}'

    # 仅当当前映射能唯一确定目标时才允许省略文件系统名。
    @property
    def _default_fs(self) -> Tuple[int, str, str]:
        # 每次请求都重新读取映射，避免沿用模块启动时的文件系统数量。
        fs_map = self.get('fs_map')
        # 多个文件系统可能有相同路径，要求调用者明确选择。
        if len(fs_map['filesystems']) > 1:
            return -errno.EINVAL, '', "filesystem argument is required when there is more than one file system"
        # 唯一条目的名称将作为后续计划库的索引。
        elif len(fs_map['filesystems']) == 1:
            return 0, fs_map['filesystems'][0]['mdsmap']['fs_name'], "Success"
        else:
            # 空列表表示当前没有可选目标，与多目标歧义使用不同错误码。
            self.log.error('No filesystem instance could be found.')
            return -errno.ENOENT, "", "no filesystem found"

    # 所有命令在解析子卷和访问计划库之前先确定文件系统。
    def _validate_fs(self, fs: Optional[str]) -> Tuple[int, str, str]:
        # 空字符串与省略参数一样触发默认选择。
        if not fs:
            rc, fs, err = self._default_fs
            # 保留默认选择给出的歧义或缺失原因。
            if rc < 0:
                return rc, fs, err
        # 显式名称和刚选出的默认名称都要对照客户端重新读取的映射。
        if not self._has_fs(fs):
            return -errno.EINVAL, '', f"no such file system: {fs}"
        return 0, fs, 'Success'

    # 按当前映射中的名称判断存在性，连接缓存中有无记录不影响结果。
    def _has_fs(self, fs_name: str) -> bool:
        return fs_name in self.client.get_all_filesystems()

    # 服务入口只负责放行等待者，定时任务由客户端的定时器线程执行。
    def serve(self) -> None:
        self._initialized.set()

    # 基类仅在命令前缀未注册时调用此方法，已注册命令直接进入装饰器绑定的函数。
    def handle_command(self, inbuf: str, cmd: Dict[str, str]) -> Tuple[int, str, str]:
        # 等服务入口置位后统一拒绝未知命令，事件保持置位供后续请求通过。
        self._initialized.wait()
        return -errno.EINVAL, "", "Unknown command"

    # status 按单一路径读取完整计划状态，省略路径时查询根目录。
    @SnapScheduleCLICommand.Read('fs snap-schedule status')
    def snap_schedule_get(self,
                          path: str = '/',
                          fs: Optional[str] = None,
                          subvol: Optional[str] = None,
                          group: Optional[str] = None,
                          format: Optional[str] = 'plain') -> Tuple[int, str, str]:
        '''
        List current snapshot schedules
        '''
        # 先限定查询所属的文件系统，无法选择时直接返回校验结果。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        errstr = 'Success'
        try:
            # 子卷布局决定数据库中的路径，解析失败时不能用原路径代查。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 精确匹配该路径下的所有周期，停用的记录也出现在状态中。
            ret_scheds = self.client.get_snap_schedules(fs, abs_path)
        # 连接异常自带错误码和说明，直接按 mgr 的三元组契约返回。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 路径解析或读库抛出的其余异常统一报告为输入输出错误。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 空结果也算查询成功，分别得到空数组或空文本。
        if format == 'json':
            json_report = ','.join([ret_sched.report_json() for ret_sched in ret_scheds])
            return 0, f'[{json_report}]', ''
        self.log.info(errstr)
        return 0, '\n===\n'.join([ret_sched.report() for ret_sched in ret_scheds]), ''

    # list 查询路径上的周期和保留规则，可选择把匹配范围扩展到路径前缀。
    @SnapScheduleCLICommand.Read('fs snap-schedule list')
    def snap_schedule_list(self, path: str,
                           recursive: bool = False,
                           fs: Optional[str] = None,
                           subvol: Optional[str] = None,
                           group: Optional[str] = None,
                           format: Optional[str] = 'plain') -> Tuple[int, str, str]:
        '''
        Get current snapshot schedule for <path>
        '''
        # 递归选项只扩大库内的匹配范围，仍须先确定唯一的文件系统。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 先确定查询起点，遇到无法解析的子卷就返回原错误。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 递归时库内用路径后拼百分号做 LIKE 匹配，未额外限定目录分隔符。
            scheds = self.client.list_snap_schedules(fs, abs_path, recursive)
            self.log.debug(f'recursive is {recursive}')
        # 连接失败保留底层错误码，避免与查询成功但没有记录混淆。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 其他查询异常在判断空结果之前就以 EIO 结束。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 同样是未命中，调用者选择的输出格式还会改变返回码。
        if not scheds:
            # JSON 调用者收到成功和空对象。
            if format == 'json':
                output: Dict[str, str] = {}
                return 0, json.dumps(output), ''
            # 文本调用者收到 ENOENT，提示中保留用户输入的路径。
            return -errno.ENOENT, '', f'SnapSchedule for {path} not found'
        # 两个数组按同一批记录的顺序对应，顶层路径只表示查询起点。
        if format == 'json':
            # json_list = ','.join([sched.json_list() for sched in scheds])
            schedule_list = [sched.schedule for sched in scheds]
            retention_list = [sched.retention for sched in scheds]
            out = {'path': abs_path, 'schedule': schedule_list, 'retention': retention_list}
            return 0, json.dumps(out), ''
        return 0, '\n'.join([str(sched) for sched in scheds]), ''

    # add 登记计划并触发定时器刷新，真正创建快照的是后续回调。
    @SnapScheduleCLICommand.Write('fs snap-schedule add')
    def snap_schedule_add(self,
                          path: str,
                          snap_schedule: str,
                          start: Optional[str] = None,
                          fs: Optional[str] = None,
                          subvol: Optional[str] = None,
                          group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Set a snapshot schedule for <path>
        '''
        # 文件系统决定计划库所在的元数据池，选择失败时不进入写入流程。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 写入和后续定时器都要使用同一路径，解析失败即终止。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 外层路径供写后刷新使用，客户端在每个文件系统的连接锁内保存计划。
            self.client.store_snap_schedule(fs,
                                            abs_path,
                                            # 构造计划时路径和相对路径都传解析结果，未给起点则取当天 UTC 零点。
                                            (abs_path, snap_schedule,
                                             fs, abs_path, start, subvol, group))
            # 刷新函数会自行记录异常，写入成功不能证明定时器已启动。
            suc_msg = f'Schedule set for path {abs_path}'
        # 同一路径可复用已有主记录，起点和周期秒数也相同时明细唯一约束会冲突。
        except sqlite3.IntegrityError:
            # 重查该路径的全部计划供调用者核对，保留已有记录。
            existing_scheds = self.client.get_snap_schedules(fs, abs_path)
            report = [s.report() for s in existing_scheds]
            error_msg = f'Found existing schedule {report}'
            self.log.error(error_msg)
            # 用 EEXIST 区分重复添加与一般写入失败。
            return -errno.EEXIST, '', error_msg
        # 周期无效或分钟级计划未开启也会走 ValueError，接口统一返回 ENOENT。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # CephFS 连接失败沿用客户端提供的错误码。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 其他异常带回原始说明，避免误报计划已登记。
        except Exception as e:
            return -errno.EIO, '', str(e)
        return 0, suc_msg, ''

    # remove 删除计划记录，已创建的快照不在此次删除范围内。
    @SnapScheduleCLICommand.Write('fs snap-schedule remove')
    def snap_schedule_rm(self,
                         path: str,
                         repeat: Optional[str] = None,
                         start: Optional[str] = None,
                         fs: Optional[str] = None,
                         subvol: Optional[str] = None,
                         group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Remove a snapshot schedule for <path>
        '''
        # 先限定删除所在的计划库，避免在多个文件系统之间猜测目标。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 删除沿用添加时的子卷路径规则，解析失败时不触碰计划库。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 按周期字符串和起点筛选明细，两者都省略时删除整条路径并级联删除明细。
            self.client.rm_snap_schedule(fs, abs_path, repeat, start)
        # 路径不存在或指定条件未删到明细都会触发未找到错误。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # 连接错误保留具体原因，便于与计划不存在区分。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 其他异常转为 EIO，按条件删除的明细可能已在清理主记录前提交。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 客户端已尝试按剩余计划重排定时器，返回实际操作的路径。
        return 0, 'Schedule removed for path {}'.format(abs_path), ''

    # 保留策略随路径保存，同一路径上的多个快照周期共用这份策略。
    @SnapScheduleCLICommand.Write('fs snap-schedule retention add')
    def snap_schedule_retention_add(self,
                                    path: str,
                                    retention_spec_or_period: str,
                                    retention_count: Optional[str] = None,
                                    fs: Optional[str] = None,
                                    subvol: Optional[str] = None,
                                    group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Set a retention specification for <path>
        '''
        # 仅向选定文件系统的已有计划添加规则。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 子卷必须先解析到计划所在目录，不能将规则挂到被忽略的输入路径。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 单独给出数量时客户端把它拼在单位前，否则按完整规则解析并合并。
            self.client.add_retention_spec(fs, abs_path,
                                           retention_spec_or_period,
                                           retention_count)
        # 没有对应路径或未解析出有效规则时均返回 ENOENT。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # 连接异常直接转交底层错误码和说明。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 已有同一单位的规则会抛 FileExistsError，也在这里转为 EIO。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 本次只更新策略，快照清理由定时回调另行执行。
        return 0, 'Retention added to path {}'.format(abs_path), ''

    # 删除指定保留规则，保留路径上的快照计划和其他规则。
    @SnapScheduleCLICommand.Write('fs snap-schedule retention remove')
    def snap_schedule_retention_rm(self,
                                   path: str,
                                   retention_spec_or_period: str,
                                   retention_count: Optional[str] = None,
                                   fs: Optional[str] = None,
                                   subvol: Optional[str] = None,
                                   group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Remove a retention specification for <path>
        '''
        # 先确认规则所属的文件系统，失败时原样返回选择错误。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 按添加规则时的路径定位共享策略，解析失败就停止删除。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 客户端将分开的数量和单位还原成规则，逐项核对单位和值后才写回。
            self.client.rm_retention_spec(fs, abs_path,
                                          retention_spec_or_period,
                                          retention_count)
        # 路径缺失、规则无效或数量与已存值不符都会返回 ENOENT。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # 连接失败时将原错误返回给发起删除的调用者。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 其他解析和写库异常用 EIO 报告。
        except Exception as e:
            return -errno.EIO, '', str(e)
        return 0, 'Retention removed from path {}'.format(abs_path), ''

    # 激活匹配的计划，让它们重新参与下一次触发时间的计算。
    @SnapScheduleCLICommand.Write('fs snap-schedule activate')
    def snap_schedule_activate(self,
                               path: str,
                               repeat: Optional[str] = None,
                               start: Optional[str] = None,
                               fs: Optional[str] = None,
                               subvol: Optional[str] = None,
                               group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Activate a snapshot schedule for <path>
        '''
        # 文件系统校验失败时不尝试更新任何计划状态。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 先解析出存储计划时使用的路径，再按明细条件筛选。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # repeat 匹配周期字符串，start 匹配起点，两者都省略时逐条激活该路径的计划。
            self.client.activate_snap_schedule(fs, abs_path, repeat, start)
        # 参数或记录解析抛出 ValueError 时才走此分支，空查询不会抛错。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # 保留连接异常携带的具体失败原因。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 各条计划分别提交，后续异常转为 EIO 时先前的激活可能已生效。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 客户端不返回命中数，即使没有匹配记录也会刷新路径并返回成功。
        return 0, 'Schedule activated for path {}'.format(abs_path), ''

    # 停用只修改计划的活动标志，保留明细以便以后重新激活。
    @SnapScheduleCLICommand.Write('fs snap-schedule deactivate')
    def snap_schedule_deactivate(self,
                                 path: str,
                                 repeat: Optional[str] = None,
                                 start: Optional[str] = None,
                                 fs: Optional[str] = None,
                                 subvol: Optional[str] = None,
                                 group: Optional[str] = None) -> Tuple[int, str, str]:
        '''
        Deactivate a snapshot schedule for <path>
        '''
        # 校验文件系统名，防止停用其他计划库中的同名路径。
        rc, fs, err = self._validate_fs(fs)
        if rc < 0:
            return rc, fs, err
        abs_path = ""
        try:
            # 子卷路径无法确定时直接返回，避免按用户路径停用无关计划。
            rc, abs_path, errstr = self._resolve_subvolume_path(fs, path, subvol, group)
            if rc != 0:
                return rc, '', errstr
            # 按给出的周期字符串和起点逐条停用，刷新时仍可选中该路径的其他活动计划。
            self.client.deactivate_snap_schedule(fs, abs_path, repeat, start)
        # 值解析错误映射为 ENOENT，未匹配到计划则直接跳过更新循环。
        except ValueError as e:
            return -errno.ENOENT, '', str(e)
        # CephFS 连接异常按原错误码结束请求。
        except CephfsConnectionException as e:
            return e.to_tuple()
        # 其余异常按 EIO 返回，不能据此断定所有记录都仍处于活动状态。
        except Exception as e:
            return -errno.EIO, '', str(e)
        # 成功应答不包含命中数，取消定时器也不会等待已开始的快照回调退出。
        return 0, 'Schedule deactivated for path {}'.format(abs_path), ''
