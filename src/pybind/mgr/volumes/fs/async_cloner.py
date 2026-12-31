import os
import stat
import time
import errno
import logging
from contextlib import contextmanager
from typing import Optional

import cephfs
from mgr_util import lock_timeout_log

from .async_job import AsyncJobs
from .exception import IndexException, MetadataMgrException, OpSmException, VolumeException, \
    JobDeferred, is_quarantined_error
from .fs_util import copy_file
from .operations.versions.op_sm import SubvolumeOpSm
from .operations.versions.subvolume_attrs import SubvolumeTypes, SubvolumeStates, SubvolumeActions
from .operations.resolver import resolve_group_and_subvolume_name
from .operations.volume import open_volume, open_volume_lockless
from .operations.group import open_group
from .operations.subvolume import (open_subvol, open_subvol_in_group,
                                   open_clone_subvol_pair_in_vol,
                                   open_clone_subvol_pair_in_group)
from .operations.clone_index import open_clone_index
from .operations.template import SubvolumeOpType

log = logging.getLogger(__name__)

# helper for fetching a clone entry for a given volume
# 调度器持锁选取当前卷内尚未执行且未退避的最老克隆。
def get_next_clone_entry(fs_client, volspec, volname, running_jobs):
    log.debug("fetching clone entry for volume '{0}'".format(volname))

    try:
        # 查索引时不再取卷操作全局锁，避免与持卷锁的取消路径互等。
        with open_volume_lockless(fs_client, volname) as fs_handle:
            try:
                # 从卷内克隆索引读取指向目标基目录的符号链接。
                with open_clone_index(fs_handle, volspec) as clone_index:
                    # 按跟踪编号排除已占用项，剩余链接按最早的状态变更时间选择。
                    job = clone_index.get_oldest_clone_entry(running_jobs)
                    # 任务由链接名和目标路径组成，没有候选时任务为空。
                    return 0, job
            except IndexException as ve:
                # 索引不存在按无任务返回，允许调度器移除空卷。
                if ve.errno == -errno.ENOENT:
                    return 0, None
                # 其他索引错误继续抛出，不能据此判定卷已空。
                raise ve
    except VolumeException as ve:
        log.error("error fetching clone entry for volume '{0}' ({1})".format(volname, ve))
        # 卷访问失败保留负错误码，调度器不会把它当成成功空扫。
        return ve.errno, None

# 在模块全局锁保护下逐层打开卷、组和指定用途的子卷。
@contextmanager
def open_at_volume(fs_client, volspec, volname, groupname, subvolname, op_type):
    with open_volume(fs_client, volname) as fs_handle:
        # 组名决定从哪个目录解析子卷，缺省组也由此处理。
        with open_group(fs_handle, volspec, groupname) as group:
            # 按操作类型检查子卷状态，调用者退出上下文才释放卷锁。
            with open_subvol(fs_client.mgr, fs_handle, volspec, group, subvolname, op_type) as subvolume:
                yield subvolume

# 在已有卷句柄上取得源子卷，同名恢复时共用元数据对象。
@contextmanager
def open_at_group_unique(mgr, fs_handle, volspec, s_groupname, s_subvolname, c_subvolume, c_groupname, c_subvolname, op_type):
    # if a snapshot of a retained subvolume is being cloned to recreate the same subvolume, return
    # the clone subvolume as the source subvolume
    # 组名和子卷名必须同时相同，避免把跨组同名目标当成源。
    if s_groupname == c_groupname and s_subvolname == c_subvolname:
        # 复用目标可避免两个实例分别刷新元数据而覆盖彼此的修改。
        yield c_subvolume
    else:
        # 不同源按快照来源的访问条件重新打开。
        with open_subvol_in_group(mgr, fs_handle, volspec, s_groupname,
                                  s_subvolname, op_type) as s_subvolume:
            yield s_subvolume

# 从目标子卷元数据读取可供后台继续执行的状态。
def get_clone_state(fs_client, volspec, volname, groupname, subvolname):
    # 内部操作允许读取尚未复制完成的克隆。
    with open_at_volume(fs_client, volspec, volname, groupname, subvolname, SubvolumeOpType.CLONE_INTERNAL) as subvolume:
        return subvolume.state

# 在独占卷操作期间更新目标状态。
def set_clone_state(fs_client, volspec, volname, groupname, subvolname, state):
    with open_at_volume(fs_client, volspec, volname, groupname, subvolname, SubvolumeOpType.CLONE_INTERNAL) as subvolume:
        # 第二项要求元数据管理器立即刷新，返回后才推进内存状态。
        subvolume.state = (state, True)

# 将复制阶段的负错误码映射为克隆状态机动作。
def get_next_state_on_error(errnum):
    # 复制回调中断统一转成取消终态。
    if errnum == -errno.EINTR:
        next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                              SubvolumeStates.STATE_INPROGRESS,
                                              SubvolumeActions.ACTION_CANCELLED)
    else:
        # jump to failed state, on all other errors
        # 其余错误从执行中转为失败，随后仍需解除快照关联。
        next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                              SubvolumeStates.STATE_INPROGRESS,
                                              SubvolumeActions.ACTION_FAILED)
    return next_state

# 待处理阶段只决定是否进入复制，终态收尾另走一轮。
def handle_clone_pending(fs_client, volspec, volname, index, groupname, subvolname, should_cancel):
    try:
        # 启动延迟内也可能收到取消，复制前先检查。
        if should_cancel():
            next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                                  SubvolumeStates.STATE_PENDING,
                                                  SubvolumeActions.ACTION_CANCELLED)
            # 记录用户中断原因，使取消后仍能查询失败详情。
            update_clone_failure_status(fs_client, volspec, volname, groupname, subvolname,
                                        VolumeException(-errno.EINTR, "user interrupted clone operation"))
        else:
            # 此处成功仅表示转入执行中，数据尚未开始复制。
            next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                                  SubvolumeStates.STATE_PENDING,
                                                  SubvolumeActions.ACTION_SUCCESS)
    # 转换规则拒绝该动作时以卷错误向驱动层报告。
    except OpSmException as oe:
        raise VolumeException(oe.errno, oe.error_str)
    # 第二项为假要求继续调度新状态对应的处理函数。
    return (next_state, False)

# 对路径自身同步属主、访问时间、修改时间和权限。
def sync_attrs(fs_handle, target_path, source_statx):
    try:
        # 先改属主，最后再恢复可能受属主变更影响的权限位。
        fs_handle.lchown(target_path, source_statx["uid"], source_statx["gid"])
        # 将源时间转成秒，作用于链接本身而不追随目标。
        fs_handle.lutimes(target_path, (time.mktime(source_statx["atime"].timetuple()),
                                        time.mktime(source_statx["mtime"].timetuple())))
        fs_handle.lchmod(target_path, source_statx["mode"])
    # 属性同步失败保留原始文件系统异常。
    except cephfs.Error as e:
        log.warning("error synchronizing attrs for {0} ({1})".format(target_path, e))
        raise e

# 将快照目录内容复制到已创建的目标数据目录。
def bulk_copy(fs_handle, source_path, dst_path, should_cancel):
    """
    bulk copy data from source to destination -- only directories, symlinks
    and regular files are synced.
    """
    log.info("copying data from {0} to {1}".format(source_path, dst_path))
    # TODO: add code set utime on each file
    try:
        # src subvol's UUID must not be copied, only its contents should be.
        # therefore cp_src_dir is set to False.
        # 保留目标自身目录层级，把取消检查交给递归复制且要求上报错误。
        fs_handle.cptree(source_path, dst_path, should_sync_attrs=True,
                         cp_src_dir=False, should_cancel=should_cancel,
                         suppress_errors=False)

        # 子项创建会改变目录时间，因此完成复制后再读取源根目录时间。
        stx_root = fs_handle.statx(source_path, cephfs.CEPH_STATX_ATIME |
                                                cephfs.CEPH_STATX_MTIME,
                                                cephfs.AT_SYMLINK_NOFOLLOW)
        # 单独校正目标根目录的访问和修改时间。
        fs_handle.lutimes(dst_path, (time.mktime(stx_root["atime"].timetuple()),
                                     time.mktime(stx_root["mtime"].timetuple())))

        log.info(f'successfully finished copying data from {source_path} to {dst_path}')
    # 将底层取消转换为状态机识别的中断码。
    except cephfs.OpCanceled:
        raise VolumeException(-errno.EINTR, "user interrupted clone operation")
    except cephfs.Error as e:
        # 此处放过路径不存在的错误，后续仍会尝试读取配额。
        if e.args[0] != errno.ENOENT:
            raise VolumeException(-e.args[0], e.args[1])

# 独立继承快照的字节和文件数上限，缺失的属性保持目标原值。
def set_quota_on_clone(fs_handle, clone_volumes_pair):
    # 三元组依次为目标、源子卷和源快照名。
    src_path = clone_volumes_pair[1].snapshot_data_path(clone_volumes_pair[2])
    # 写配额使用目标数据目录，不能写到源快照上。
    dst_path = clone_volumes_pair[0].path
    quota: Optional[int] = None
    try:
        # 将扩展属性中的十进制字节数转成整数。
        quota = int(fs_handle.getxattr(src_path, 'ceph.quota.max_bytes').decode('utf-8'))
    # 属性未设置时跳过字节限制，仍继续查询文件数。
    except cephfs.NoData:
        pass
    # 路径消失与属性缺失不同，原异常交给上层。
    except cephfs.ObjectNotFound:
        log.info('set_quota_on_clone(): getxattr failed because source path '
                 f'"{src_path}" has gone missing')
        raise

    # 显式零值也要写入，只有未读取到属性才跳过。
    if quota is not None:
        try:
            # 标志为零允许创建或覆盖目标字节配额。
            fs_handle.setxattr(dst_path, 'ceph.quota.max_bytes', str(quota).encode('utf-8'), 0)
        # 将无效配额转换成带具体数值的参数错误。
        except cephfs.InvalidValue:
            raise VolumeException(-errno.EINVAL, "invalid size specified: '{0}'".format(quota))
        # 目标已消失时保留原始异常类型。
        except cephfs.ObjectNotFound:
            log.info('set_quota_on_clone(): getxattr failed because destination path '
                     f'"{dst_path}" has gone missing')
            raise
        # 其余写入错误改用卷层的负错误码。
        except cephfs.Error as e:
             raise VolumeException(-e.args[0], e.args[1])

    quota_files: Optional[int] = None
    try:
        # 文件数上限来自同一快照，单位为个。
        quota_files = int(fs_handle.getxattr(src_path, 'ceph.quota.max_files').decode('utf-8'))
    # 未配置文件数时不改目标的对应属性。
    except cephfs.NoData:
        pass
    # 第二次查询时源也可能已消失，此时字节配额可能已经写入。
    except cephfs.ObjectNotFound:
        log.info('set_quota_on_clone(): getxattr failed because source path '
                 f'"{src_path}" has gone missing')
        raise

    # 文件数为零同样需要传给文件系统。
    if quota_files is not None:
        try:
            # 两项配额分开写入，第二次失败不会在此回滚第一次。
            fs_handle.setxattr(dst_path, 'ceph.quota.max_files', str(quota_files).encode('utf-8'), 0)
        # 非法文件数在错误消息中保留原配额。
        except cephfs.InvalidValue:
            raise VolumeException(-errno.EINVAL, "invalid file count specified: '{0}'".format(quota_files))
        # 目标消失时原样向调用者传播。
        except cephfs.ObjectNotFound:
            log.info('set_quota_on_clone(): getxattr failed because destination path '
                     f'"{dst_path}" has gone missing')
            raise
        # 普通文件系统错误由复制阶段按卷错误处理。
        except cephfs.Error as e:
             raise VolumeException(-e.args[0], e.args[1])

# 在同一文件系统句柄上解析源快照和目标并执行复制。
def do_clone(fs_client, volspec, volname, groupname, subvolname, should_cancel):
    # 长时间复制不占模块的卷操作全局锁。
    with open_volume_lockless(fs_client, volname) as fs_handle:
        # 从目标记录反查源，返回顺序为目标、源和快照名。
        with open_clone_subvol_pair_in_group(fs_client.mgr, fs_handle, volspec,
                volname, groupname, subvolname, lockless=False) as \
                (subvol0, subvol1, subvol2):
            # 复制固定快照的数据路径，避免读取源子卷当前内容。
            src_path = subvol1.snapshot_data_path(subvol2)
            dst_path = subvol0.path
            # XXX: this is where cloning (of subvolume's snapshots) actually
            # happens.
            # 递归复制期间由工作线程的事件提供取消信号。
            bulk_copy(fs_handle, src_path, dst_path, should_cancel)
            # 复制返回后再继承配额，两步均返回才走成功转换。
            # 源用量可能已超过配额，过早设置目标上限可能阻止复制完成。
            set_quota_on_clone(fs_handle, (subvol0, subvol1, subvol2))

# 在目标上保存供克隆状态查询读取的错误详情。
def update_clone_failure_status(fs_client, volspec, volname, groupname, subvolname, ve):
    # 重新独占打开目标，若目标也被隔离则写入会向外报错。
    with open_at_volume(fs_client, volspec, volname, groupname, subvolname,
                        SubvolumeOpType.CLONE_INTERNAL) as clone:
        # 失败记录使用正错误号，中断统一显示用户取消。
        if ve.errno == -errno.EINTR:
            clone.add_clone_failure(-ve.errno, "user interrupted clone operation")
        # 目标仍可访问时将隔离错误归到源子卷。
        elif is_quarantined_error(ve):
            # the clone (target) is accessible (we are updating it), so it's
            # the source subvolume that got quarantined.
            clone.add_clone_failure(-ve.errno, "source subvolume is quarantined")
        else:
            # 其他失败沿用原始错误文本。
            clone.add_clone_failure(-ve.errno, ve.error_str)

def log_clone_failure(volname, groupname, subvolname, ve):
    if ve.errno == -errno.EINTR:
        log.info("Clone cancelled: ({0}, {1}, {2})".format(volname, groupname, subvolname))
    elif ve.errno == -errno.EDQUOT:
        log.error("Clone failed: ({0}, {1}, {2}, reason -> Disk quota exceeded)".format(volname, groupname, subvolname))
    else:
        log.error("Clone failed: ({0}, {1}, {2}, reason -> {3})".format(volname, groupname, subvolname, ve))

# 驱动执行中状态，将复制结果转换为下一轮的终态。
def handle_clone_in_progress(fs_client, volspec, volname, index, groupname, subvolname, should_cancel):
    try:
        # 从执行中恢复也会重新调用复制入口。
        do_clone(fs_client, volspec, volname, groupname, subvolname, should_cancel)
        # 复制和配额设置正常返回后才选择完成状态。
        next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                              SubvolumeStates.STATE_INPROGRESS,
                                              SubvolumeActions.ACTION_SUCCESS)
    # 仅捕获卷异常来记录业务失败，其他异常可能继续外抛。
    except VolumeException as ve:
        # 先尝试保存原因，重新打开目标失败会阻断转换，记录函数内部可自行消化元数据错误。
        update_clone_failure_status(fs_client, volspec, volname, groupname, subvolname, ve)
        log_clone_failure(volname, groupname, subvolname, ve)
        # 用原始负错误码区分取消和失败。
        next_state = get_next_state_on_error(ve.errno)
    # 状态机拒绝成功动作时保留其错误码。
    except OpSmException as oe:
        raise VolumeException(oe.errno, oe.error_str)
    # 仍需驱动层写回状态并执行终态收尾。
    return (next_state, False)

# 失败与取消共用解关联流程，保留目标供查询。
def handle_clone_failed(fs_client, volspec, volname, index, groupname, subvolname, should_cancel):
    try:
        # detach source but leave the clone section intact for later inspection
        # 失败模式下以允许失败收尾的操作类型打开不同名的源。
        with open_clone_subvol_pair_in_vol(fs_client, volspec, volname, groupname,
                subvolname, failed=True) as (subvol0, subvol1, subvol2):
            # 按跟踪编号先移除索引链接，再移除源端快照引用。
            subvol1.detach_snapshot(subvol2, index)
    except (MetadataMgrException, VolumeException) as e:
        # 隔离阻止解关联时向调度器申请退避。
        if is_quarantined_error(e):
            # retried (and detached) once quarantine is lifted
            raise JobDeferred("cannot detach clone from snapshot: {0}".format(e)) from e
        log.error("failed to detach clone from snapshot: {0}".format(e))
    # 其余已捕获错误仅记录，结束本次驱动且不再改状态。
    return (None, True)

# 完成状态已经写入，此轮负责释放快照关联。
def handle_clone_complete(fs_client, volspec, volname, index, groupname, subvolname, should_cancel):
    try:
        # 重新在全局锁下取得目标、源及快照名。
        with open_clone_subvol_pair_in_vol(fs_client, volspec, volname,
                groupname, subvolname) as (subvol0, subvol1, subvol2):
            # 删除跟踪链接和源端引用后该项不再由索引选出。
            subvol1.detach_snapshot(subvol2, index)
    except (MetadataMgrException, VolumeException) as e:
        # 隔离导致的收尾失败可推迟到恢复访问后再做。
        if is_quarantined_error(e):
            # retried (and detached) once quarantine is lifted
            raise JobDeferred("cannot detach clone from snapshot: {0}".format(e)) from e
        log.error("failed to detach clone from snapshot: {0}".format(e))
    # 返回结束标志，普通解关联错误不会在本轮循环内重试。
    return (None, True)

# 从持久状态开始分派，每轮先刷新下一状态再继续。
def start_clone_sm(fs_client, volspec, volname, index, groupname, subvolname, state_table, should_cancel, snapshot_clone_delay):
    finished = False
    # 读取失败时可能连当前状态都未知。
    current_state = None
    try:
        # 以目标元数据为准，重新发现的任务可能已经进入终态。
        current_state = get_clone_state(fs_client, volspec, volname, groupname, subvolname)
        log.debug("cloning ({0}, {1}, {2}) -- starting state \"{3}\"".format(volname, groupname, subvolname, current_state))
        # 仅待处理任务按配置秒数延迟，期间仍占用工作线程。
        if current_state == SubvolumeStates.STATE_PENDING:
            time.sleep(snapshot_clone_delay)
            log.info("Delayed cloning ({0}, {1}, {2}) -- by {3} seconds".format(volname, groupname, subvolname, snapshot_clone_delay))
        # 终态处理函数发出结束信号前持续推进。
        while not finished:
            # XXX: this is where request operation is mapped to relevant
            # function.
            # 按当前状态取处理函数，未知状态不能直接开始复制。
            handler = state_table.get(current_state, None)
            # 缺少映射时报告非法状态并退出本轮驱动。
            if not handler:
                raise VolumeException(-errno.EINVAL, "invalid clone state: \"{0}\"".format(current_state))
            # XXX: this is where the requested operation for subvolume's
            # snapshot clone is performed. the function for the request
            # operation is run through "handler".
            # 下一状态决定是否写入，结束标志独立决定是否再循环。
            (next_state, finished) = handler(fs_client, volspec, volname, index, groupname, subvolname, should_cancel)
            # 收尾返回空状态时保留已经持久化的终态。
            if next_state:
                log.debug("({0}, {1}, {2}) transition state [\"{3}\" => \"{4}\"]".format(volname, groupname, subvolname,\
                                                                                         current_state, next_state))
                # 刷新失败会跳出循环，避免按未写入的状态继续。
                set_clone_state(fs_client, volspec, volname, groupname, subvolname, next_state)
                current_state = next_state
    except (MetadataMgrException, VolumeException) as e:
        # 目标不可读写时将任务交回调度器，稍后重新读取持久状态。
        if is_quarantined_error(e):
            # the clone (target) is quarantined -- its state cannot be read or
            # updated. the clone resumes from its current state once quarantine
            # is lifted.
            raise JobDeferred(f"clone ({volname}, {groupname}, {subvolname}) is quarantined "
                              f"(current_state: {current_state})") from e
        log.error(f"clone failed for ({volname}, {groupname}, {subvolname}) "
                  f"(current_state: {current_state}, reason: {e} {os.strerror(-e.args[0])})")
        # 其他卷和元数据错误交给外层克隆入口记录。
        raise

# 从索引链接的目标路径还原组名和子卷名。
def clone(fs_client, volspec, volname, index, clone_path, state_table, should_cancel, snapshot_clone_delay):
    log.info("cloning to subvolume path: {0}".format(clone_path))
    # 解析的是目标基目录，源信息由目标元数据提供。
    resolved = resolve_group_and_subvolume_name(volspec, clone_path)

    groupname  = resolved[0]
    subvolname = resolved[1]
    log.debug("resolved to [group: {0}, subvolume: {1}]".format(groupname, subvolname))

    try:
        log.info("starting clone: ({0}, {1}, {2})".format(volname, groupname, subvolname))
        # 保留跟踪编号供终态解除源快照引用。
        start_clone_sm(fs_client, volspec, volname, index, groupname, subvolname, state_table, should_cancel, snapshot_clone_delay)
        log.info("finished clone: ({0}, {1}, {2})".format(volname, groupname, subvolname))
    # 这里消化两类业务异常，独立的推迟异常仍会到达工作线程。
    except (MetadataMgrException, VolumeException) as e:
        log.error(f"clone failed for ({volname}, {groupname}, {subvolname}), reason: {e} {os.strerror(-e.args[0])}")

# 将通用调度器接到克隆索引和子卷状态机。
class Cloner(AsyncJobs):
    """
    Asynchronous cloner: pool of threads to copy data from a snapshot to a subvolume.
    this relies on a simple state machine (which mimics states from SubvolumeOpSm class) as
    the driver. file types supported are directories, symbolic links and regular files.
    """
    # 按模块初始选项建立克隆池并绑定各阶段处理函数。
    def __init__(self, volume_client, tp_size, snapshot_clone_delay, clone_no_wait):
        # 基类启动管理和工作线程，卷名由客户端随后提交。
        super(Cloner, self).__init__(volume_client, "cloner", tp_size)

        # 共享卷客户端的路径规则，实际访问使用后台连接池。
        self.vc = volume_client
        # 保存待处理任务开始前的延迟秒数。
        self.snapshot_clone_delay = snapshot_clone_delay
        # 此处保存选项副本，前台准入判断直接读取模块配置。
        self.snapshot_clone_no_wait = clone_no_wait
        # 失败和取消保留不同终态，但共用同一个解关联函数。
        self.state_table = {
            SubvolumeStates.STATE_PENDING      : handle_clone_pending,
            SubvolumeStates.STATE_INPROGRESS   : handle_clone_in_progress,
            SubvolumeStates.STATE_COMPLETE     : handle_clone_complete,
            SubvolumeStates.STATE_FAILED       : handle_clone_failed,
            SubvolumeStates.STATE_CANCELED     : handle_clone_failed,
        }

    # 由模块配置通知更新后台池的目标线程数。
    def reconfigure_max_concurrent_clones(self, tp_size):
        return super(Cloner, self).reconfigure_max_async_threads(tp_size)

    # 修改后续执行时读取的延迟，已进入休眠的任务沿用旧值。
    def reconfigure_snapshot_clone_delay(self, timeout):
        self.snapshot_clone_delay = timeout

    # 同步模块的拒绝排队选项，命令入口仍以模块字段为准。
    def reconfigure_reject_clones(self, clone_no_wait):
        self.snapshot_clone_no_wait = clone_no_wait

    # 完成、失败和已取消状态均拒绝再次取消。
    def is_clone_cancelable(self, clone_state):
        return not (SubvolumeOpSm.is_complete_state(clone_state) or SubvolumeOpSm.is_failed_state(clone_state))

    # 用目标基目录反查索引链接名以匹配调度器的任务标识。
    def get_clone_tracking_index(self, fs_handle, clone_subvolume):
        with open_clone_index(fs_handle, self.vc.volspec) as index:
            return index.find_clone_entry_index(clone_subvolume.base_path)

    # 对尚未被领取的克隆直接写取消结果并释放源引用。
    def _cancel_pending_clone(self, fs_handle, clone_subvolume, clone_subvolname, clone_groupname, status, track_idx):
        # 将状态查询返回的字符串还原为状态机枚举。
        clone_state = SubvolumeStates.from_value(status['state'])
        assert self.is_clone_cancelable(clone_state)

        # 源组字段缺失表示默认组，快照名取自目标的来源记录。
        s_groupname = status['source'].get('group', None)
        s_subvolname = status['source']['subvolume']
        s_snapname = status['source']['snapshot']

        # 同名恢复复用目标实例，避免解除引用时覆盖取消状态。
        with open_at_group_unique(self.fs_client, fs_handle, self.vc.volspec, s_groupname, s_subvolname, clone_subvolume,
                                  clone_groupname, clone_subvolname, SubvolumeOpType.CLONE_SOURCE) as s_subvolume:
            # 根据当前状态选择取消动作对应的终态。
            next_state = SubvolumeOpSm.transition(SubvolumeTypes.TYPE_CLONE,
                                                  clone_state,
                                                  SubvolumeActions.ACTION_CANCELLED)
            # 先刷新取消状态，再记录中断详情并解除源快照关联。
            clone_subvolume.state = (next_state, True)
            clone_subvolume.add_clone_failure(errno.EINTR, "user interrupted clone operation")
            # 索引名从字节串解码后用于清除源端引用。
            s_subvolume.detach_snapshot(s_snapname, track_idx.decode('utf-8'))

    # 将命令传来的克隆名和组名转换为调度器识别的任务。
    def cancel_job(self, volname, job):
        """
        override base class `cancel_job`. interpret @job as (clone, group) tuple.
        """
        clonename = job[0]
        groupname = job[1]
        track_idx = None

        try:
            # 第一阶段独占卷操作，检查终态并查找跟踪编号。
            with open_volume(self.fs_client, volname) as fs_handle:
                # 在指定组中定位目标，避免跨组同名克隆混淆。
                with open_group(fs_handle, self.vc.volspec, groupname) as group:
                    # 用取消操作的访问规则读取目标元数据。
                    with open_subvol(self.fs_client.mgr, fs_handle, self.vc.volspec, group, clonename, SubvolumeOpType.CLONE_CANCEL) as clone_subvolume:
                        status = clone_subvolume.status
                        clone_state = SubvolumeStates.from_value(status['state'])
                        # 终态已定时拒绝覆盖原结果。
                        if not self.is_clone_cancelable(clone_state):
                            raise VolumeException(-errno.EINVAL, "cannot cancel -- clone finished (check clone status)")
                        # 从持久索引恢复工作线程领取时使用的编号。
                        track_idx = self.get_clone_tracking_index(fs_handle, clone_subvolume)
                        # 缺少编号就无法安全匹配执行者。
                        if not track_idx:
                            log.warning("cannot lookup clone tracking index for {0}".format(clone_subvolume.base_path))
                            raise VolumeException(-errno.EINVAL, "error canceling clone")
                        # 编号和基目录共同组成后台任务键。
                        clone_job = (track_idx, clone_subvolume.base_path)
                        # 此处在取得调度锁前取在途快照，后续判断使用这份快照。
                        jobs = [j[0] for j in self.jobs[volname]]
                        # 直接取消期间持调度锁，阻止新的领取和登记。
                        with lock_timeout_log(self.lock):
                            # 初始状态且快照中无人执行时，由命令线程自行收尾。
                            if SubvolumeOpSm.is_init_state(SubvolumeTypes.TYPE_CLONE, clone_state) and not clone_job in jobs:
                                log.debug("Cancelling pending job {0}".format(clone_job))
                                # clone has not started yet -- cancel right away.
                                # 同步写入并解绑后即可返回，无需等待工作线程。
                                self._cancel_pending_clone(fs_handle, clone_subvolume, clonename, groupname, status, track_idx)
                                return
            # cancelling an on-going clone would persist "canceled" state in subvolume metadata.
            # to persist the new state, async cloner accesses the volume in exclusive mode.
            # accessing the volume in exclusive mode here would lead to deadlock.
            # 到这里已释放卷操作锁，执行者可以取得它来写回终态。
            assert track_idx is not None
            # 第二阶段持调度锁查找执行者，等待注销时条件变量会释放锁。
            with lock_timeout_log(self.lock):
                # 再次访问目标时避开卷操作锁，防止阻塞被取消线程。
                with open_volume_lockless(self.fs_client, volname) as fs_handle:
                    with open_group(fs_handle, self.vc.volspec, groupname) as group:
                        with open_subvol(self.fs_client.mgr, fs_handle, self.vc.volspec, group, clonename, SubvolumeOpType.CLONE_CANCEL) as clone_subvolume:
                            # 没找到匹配的在途项时按克隆已经结束报告。
                            if not self._cancel_job(volname, (track_idx, clone_subvolume.base_path)):
                                raise VolumeException(-errno.EINVAL, "cannot cancel -- clone finished (check clone status)")
        # 索引或元数据查询异常统一向命令端返回参数错误。
        except (IndexException, MetadataMgrException) as e:
            log.error("error cancelling clone {0}: ({1})".format(job, e))
            raise VolumeException(-errno.EINVAL, "error canceling clone")

    # 将在途和退避列表交给卷内索引筛选。
    def get_next_job(self, volname, running_jobs):
        return get_next_clone_entry(self.fs_client, self.vc.volspec, volname, running_jobs)

    # 将索引中的字节串解码，连同本轮延迟和取消回调交给驱动层。
    def execute_job(self, volname, job, should_cancel):
        clone(self.fs_client, self.vc.volspec, volname, job[0].decode('utf-8'), job[1].decode('utf-8'), self.state_table, should_cancel, self.snapshot_clone_delay)
