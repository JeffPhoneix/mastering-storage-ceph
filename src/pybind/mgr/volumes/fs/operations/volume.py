import errno
import logging
import os

from typing import List, Tuple

from contextlib import contextmanager

import orchestrator

from .lock import GlobalLock
from ..exception import VolumeException, IndexException
from ..fs_util import create_pool, remove_pool, rename_pool, create_filesystem, \
    remove_filesystem, rename_filesystem, create_mds, volume_exists, listdir
from .trash import Trash
from mgr_util import open_filesystem, CephfsConnectionException
from .clone_index import open_clone_index

log = logging.getLogger(__name__)

# 为自动建池和卷改名生成同一套默认池名。
def gen_pool_names(volname):
    """
    return metadata and data pool name (from a filesystem/volume name) as a tuple
    """
    # 返回顺序是元数据池在前，与建池辅助函数的成功结果顺序不同。
    return "cephfs.{}.meta".format(volname), "cephfs.{}.data".format(volname)

# 从管理器当前的文件系统映射提取指定卷的 MDS 映射。
def get_mds_map(mgr, volname):
    """
    return mdsmap for a volname
    """
    # 未找到卷时使用空值，调用方需区分卷缺失和没有活跃秩。
    mds_map = None
    # 每次调用重新读取管理器视图，供驱逐线程轮询实例变化。
    fs_map = mgr.get("fs_map")
    # 逐个检查文件系统各自的 MDS 映射。
    for f in fs_map['filesystems']:
        # 按文件系统名匹配卷，返回其中的秩归属和实例信息等字段。
        if volname == f['mdsmap']['fs_name']:
            return f['mdsmap']
    return mds_map

# 为删除或改名解析卷实际绑定的池名，不能从卷名推断已有布局。
def get_pool_names(mgr, volname):
    """
    return metadata and data pools (list) names of volume as a tuple
    """
    # 文件系统映射记录的是池编号，名称要再查 OSD 映射。
    fs_map = mgr.get("fs_map")
    # 用空值区分未命中卷与合法的零号池。
    metadata_pool_id = None
    # 保留卷关联的全部数据池，不能只处理默认池。
    data_pool_ids: List[int] = []
    # 逐卷查找，命中后不再扫描其他文件系统。
    for f in fs_map['filesystems']:
        # 在同一份 MDS 映射中读取元数据池和数据池编号。
        if volname == f['mdsmap']['fs_name']:
            metadata_pool_id = f['mdsmap']['metadata_pool']
            data_pool_ids = f['mdsmap']['data_pools']
            break
    # 找不到卷时成对返回空值，不继续解析池名。
    if metadata_pool_id is None:
        return None, None

    # 两张映射分开获取，这里没有等待它们达到同一更新点。
    osdmap = mgr.get("osd_map")
    # 先按编号建立名称表，供多个数据池复用。
    pools = dict([(p['pool'], p['pool_name']) for p in osdmap['pools']])
    # 直接索引要求前面读到的池编号在当前 OSD 映射中仍存在。
    metadata_pool = pools[metadata_pool_id]
    # 按文件系统记录的次序返回各数据池名称。
    data_pools = [pools[id] for id in data_pool_ids]
    return metadata_pool, data_pools

# 为卷容量查询提供可与池统计表连接的编号。
def get_pool_ids(mgr, volname):
    """
    return metadata and data pools (list) id of volume as a tuple
    """
    # 只需文件系统映射，无需再次解析池名。
    fs_map = mgr.get("fs_map")
    # 空值表示尚未定位到目标卷。
    metadata_pool_id = None
    # 数据池按列表返回以保留多池布局。
    data_pool_ids: List[int] = []
    # 在各卷的 MDS 映射中查找目标文件系统名。
    for f in fs_map['filesystems']:
        # 命中后一次提取两类编号，停止遍历。
        if volname == f['mdsmap']['fs_name']:
            metadata_pool_id = f['mdsmap']['metadata_pool']
            data_pool_ids = f['mdsmap']['data_pools']
            break
    # 未命中时两个位置均为空，不能当成没有数据池的有效卷。
    if metadata_pool_id is None:
        return None, None
    # 调用方按元数据池和数据池分别汇总用量。
    return metadata_pool_id, data_pool_ids

# 仅为未指定任何现有池的请求自动准备一对池。
def create_fs_pools(mgr, volname, data_pool, metadata_pool):
    '''
    Generate names of metadata pool and data pool and create these pools.

    This methods returns a list where the first member represents whether or
    not this method ran successfullly.
    '''
    # 调用方必须已排除只指定一个池的情形。
    assert not data_pool and not metadata_pool

    # 先按默认命名规则得到元数据池和数据池名称。
    metadata_pool, data_pool = gen_pool_names(volname)

    # 通过 MON 先建元数据池，成功后才创建数据池。
    r, outb, outs = create_pool(mgr, metadata_pool)
    # 失败结果在原命令三元组前增加标志，供上层解包。
    if r != 0:
        return [False, r, outb, outs]

    # default to a bulk pool for data. In case autoscaling has been disabled
    # for the cluster with `ceph osd pool set noautoscale`, this will have
    # no effect.
    # 数据池额外声明大容量用途，供自动调整归置组数量时参考。
    r, outb, outs = create_pool(mgr, data_pool, bulk=True)
    # cleanup
    # 第二步失败时已成功请求创建元数据池。
    if r != 0:
        # 尝试删除元数据池，不检查清理结果，仍返回建数据池的错误。
        remove_pool(mgr, metadata_pool)
        return [False, r, outb, outs]

    # 成功标志后按调用方需要先放数据池名，再放元数据池名。
    return [True, data_pool, metadata_pool]

# 协调池、文件系统和 MDS 服务三个阶段，按失败阶段决定是否清理。
def create_volume(mgr, volname, placement, data_pool, metadata_pool):
    """
    Create volume, create pools if pool names are not passed and create MDS
    based on placement passed.
    """
    # although writing this case is technically redundant (because pool names
    # are passed by user they must exist already), leave it here so that some
    # future readers know that this case is already considered and not missed
    # by chance.
    # 两个标志记录是否走自动建池分支，不核实同名池此前是否存在。
    data_pool_was_created = False
    metadata_pool_was_created = False
    # 两个池名都给出时直接交给建文件系统命令使用。
    if data_pool and metadata_pool:
        pass
    # 只提供元数据池时拒绝请求，避免混用显式池与自动命名池。
    elif not data_pool and metadata_pool:
        errmsg = 'data pool name isn\'t passed'
        return -errno.EINVAL, '', errmsg
    # 只提供数据池同样在产生集群修改前返回参数错误。
    elif data_pool and not metadata_pool:
        errmsg = 'metadata pool name isn\'t passed'
        return -errno.EINVAL, '', errmsg
    # 两个池名都缺省才由本函数负责自动建池。
    elif not data_pool and not metadata_pool:
        # 获取带成功标志的池名列表或命令错误。
        retval = create_fs_pools(mgr, volname, data_pool, metadata_pool)
        # 去掉首项后，剩余内容按成功与失败分别解释。
        success = retval.pop(0)
        # 两个建池请求都成功后才标记可在后续失败时清理。
        if success:
            data_pool_was_created = True
            metadata_pool_was_created = True
            # 按数据池在前的顺序接收结果。
            data_pool, metadata_pool = retval
        else:
            # 建池阶段已处理自身补偿，直接返回其命令结果。
            return retval

    # create filesystem
    # 向 MON 提交 fs new，参数顺序切换为元数据池在前。
    r, outb, outs = create_filesystem(mgr, volname, metadata_pool, data_pool)
    # 文件系统未建成时才进入自动建池的补偿路径。
    if r != 0:
        log.error("Filesystem creation error: {0} {1} {2}".format(r, outb, outs))
        #cleanup
        # 自动建池时先尝试移除数据池，显式传入的池不参与。
        if data_pool_was_created:
            remove_pool(mgr, data_pool)
        # 继续尝试移除元数据池，不用删除结果覆盖建文件系统的错误。
        if metadata_pool_was_created:
            remove_pool(mgr, metadata_pool)
        return r, outb, outs
    # 文件系统已创建，编排器不可用时可返回成功并提示未建 MDS，此处不回滚池。
    return create_mds(mgr, volname, placement)


# 上层确认删除并等待连接释放后，依次撤销服务、文件系统和关联池。
def delete_volume(mgr, volname, metadata_pool, data_pools):
    """
    delete the given module (tear down mds, remove filesystem, remove pools)
    """
    # Tear down MDS daemons
    try:
        # 请求编排器移除以卷名命名的 MDS 服务。
        completion = mgr.remove_service('mds.' + volname)
        # 检查编排结果中的异常，不能仅凭取得结果对象判断成功。
        orchestrator.raise_if_exception(completion)
    # 编排接口不可用或返回编排错误时仍尝试通过 MON 移除文件系统。
    except (ImportError, orchestrator.OrchestratorError):
        log.warning("OrchestratorError, not tearing down MDS daemons")
    # 其他异常转为参数错误并终止，尚未请求删除文件系统。
    except Exception as e:
        # Don't let detailed orchestrator exceptions (python backtraces)
        # bubble out to the user
        log.exception("Failed to tear down MDS daemons")
        return -errno.EINVAL, "", str(e)

    # In case orchestrator didn't tear down MDS daemons cleanly, or
    # there was no orchestrator, we force the daemons down.
    # 再从管理器当前映射检查卷是否存在，避免直接沿用此前的池名删除。
    if volume_exists(mgr, volname):
        # 先请求 fs fail，再请求 fs rm，前一步失败会中止。
        r, outb, outs = remove_filesystem(mgr, volname)
        # 文件系统移除失败时保留池，已执行的服务操作不回滚。
        if r != 0:
            return r, outb, outs
    else:
        # 已找不到卷时返回缺失错误，不继续清理调用方提供的池。
        err = "Filesystem not found for volume '{0}'".format(volname)
        log.warning(err)
        return -errno.ENOENT, "", err
    # 文件系统移除成功后先请求删除元数据池。
    r, outb, outs = remove_pool(mgr, metadata_pool)
    # 元数据池删除失败时停止，文件系统不会自动恢复。
    if r != 0:
        return r, outb, outs

    # 按上层预先解析的列表逐个移除数据池。
    for data_pool in data_pools:
        # 每个池单独提交一次删除命令。
        r, outb, outs = remove_pool(mgr, data_pool)
        # 遇到首个失败即返回，前面已删除的池不会恢复。
        if r != 0:
            return r, outb, outs
    # 全部池请求成功后汇报结果，并提示残留快照调度可能短暂报错。
    result_str = f"metadata pool: {metadata_pool} data pool: {str(data_pools)} removed.\n"
    result_str += "If there are active snapshot schedules associated with this "
    result_str += "volume, you might see EIO errors in the mgr logs or at the "
    result_str += "snap-schedule command-line due to the missing volume. "
    result_str += "However, these errors are transient and will get auto-resolved."
    return r, result_str, ""

# 分阶段迁移服务和池名，重复请求时按已观察到的名称跳过部分步骤。
def rename_volume(mgr, volname: str, newvolname: str) -> Tuple[int, str, str]:
    """
    rename volume (orch MDS service, file system, pools)
    """
    # To allow volume rename to be idempotent, check whether orch managed MDS
    # service is already renamed. If so, skip renaming MDS service.
    # 初始没有服务查询结果，默认需要检查旧服务能否迁移。
    completion = None
    rename_mds_service = True
    try:
        # 请求刷新新卷名对应的 MDS 服务，识别先前已完成的步骤。
        completion = mgr.describe_service(
            service_type='mds', service_name=f"mds.{newvolname}", refresh=True)
        # 显式检查编排结果中携带的失败。
        orchestrator.raise_if_exception(completion)
    # 编排查询不可用时记录警告，仍可继续文件系统改名。
    except (ImportError, orchestrator.OrchestratorError):
        log.warning("Failed to fetch orch service mds.%s", newvolname)
    # 未预期异常直接返回，避免继续修改集群状态。
    except Exception as e:
        # Don't let detailed orchestrator exceptions (python backtraces)
        # bubble out to the user
        log.exception("Failed to fetch orch service mds.%s", newvolname)
        return -errno.EINVAL, "", str(e)
    # 新服务已可见时跳过旧服务查询，也不会在末尾删除旧服务。
    if completion and completion.result:
        rename_mds_service = False

    # Launch new MDS service matching newvolname
    # 清除上次查询结果，避免把新服务的配置用作迁移来源。
    completion = None
    # 只有本次尝试按旧配置创建新服务才安排移除旧服务。
    remove_mds_service = False
    # 新名称下没有确认到服务时才查询原服务。
    if rename_mds_service:
        try:
            # 读取旧服务的最新规格以复用放置策略。
            completion = mgr.describe_service(
                service_type='mds', service_name=f"mds.{volname}", refresh=True)
            # 从旧服务查询结果提取编排异常。
            orchestrator.raise_if_exception(completion)
        # 无法取得旧服务时允许跳过服务迁移。
        except (ImportError, orchestrator.OrchestratorError):
            log.warning("Failed to fetch orch service mds.%s", volname)
        # 其他查询错误会终止改名流程。
        except Exception as e:
            # Don't let detailed orchestrator exceptions (python backtraces)
            # bubble out to the user
            log.exception("Failed to fetch orch service mds.%s", volname)
            return -errno.EINVAL, "", str(e)
        # 只有查询结果包含旧服务才有可复用的部署规格。
        if completion and completion.result:
            # 使用首个匹配服务的放置规则构造新服务请求。
            svc = completion.result[0]
            placement = svc.spec.placement.pretty_str()
            # 未检查创建请求的返回码，后续移除标志不能证明新服务可用。
            create_mds(mgr, newvolname, placement)
            # 记录稍后需要尝试清理的旧服务。
            remove_mds_service = True

    # rename_filesytem is idempotent
    # 向 MON 提交文件系统改名，先前创建的服务不随失败回滚。
    r, outb, outs = rename_filesystem(mgr, volname, newvolname)
    # 此步失败时不改池名，也不继续撤销旧服务。
    if r != 0:
        errmsg = f"Failed to rename file system '{volname}' to '{newvolname}'"
        log.error("Failed to rename file system '%s' to '%s'", volname, newvolname)
        outs = f'{errmsg}; {outs}'
        return r, outb, outs

    # Rename file system's metadata and data pools
    # 按新卷名重新解析实际池名，依赖管理器映射已反映改名。
    metadata_pool, data_pools = get_pool_names(mgr, newvolname)

    # 由新卷名生成目标池名，供逐项判断是否需要修改。
    new_metadata_pool, new_data_pool = gen_pool_names(newvolname)
    # 元数据池已是目标名称时允许重试跳过这一步。
    if metadata_pool != new_metadata_pool:
        # 先改元数据池名，数据池仍可保留原名。
        r, outb, outs =  rename_pool(mgr, metadata_pool, new_metadata_pool)
        # 出错即返回，已生效的文件系统改名不会撤销。
        if r != 0:
            errmsg = f"Failed to rename metadata pool '{metadata_pool}' to '{new_metadata_pool}'"
            log.error("Failed to rename metadata pool '%s' to '%s'", metadata_pool, new_metadata_pool)
            outs = f'{errmsg}; {outs}'
            return r, outb, outs

    # 该标志用于在成功消息中说明多数据池被跳过。
    data_pool_rename_failed = False
    # If file system has more than one data pool, then skip renaming
    # the data pools, and proceed to remove the old MDS service.
    # 多个数据池没有唯一的默认目标名，全部保留原名。
    if len(data_pools) > 1:
        data_pool_rename_failed = True
    else:
        # 单池分支假定至少有一个数据池。
        data_pool = data_pools[0]
        # 已使用目标名称时无需重复提交改名。
        if data_pool != new_data_pool:
            # 将唯一数据池改成新卷的默认数据池名。
            r, outb, outs = rename_pool(mgr, data_pool, new_data_pool)
            # 失败时保留之前完成的改动，尚未进入旧服务清理。
            if r != 0:
                errmsg = f"Failed to rename data pool '{data_pool}' to '{new_data_pool}'"
                log.error("Failed to rename data pool '%s' to '%s'", data_pool, new_data_pool)
                outs = f'{errmsg}; {outs}'
                return r, outb, outs

    # Tear down old MDS service
    # 仅本轮尝试过创建替代服务时才移除旧服务。
    if remove_mds_service:
        try:
            # 在文件系统和池名处理完成后向编排器请求删除旧服务。
            completion = mgr.remove_service('mds.' + volname)
            # 检查删除结果中封装的异常。
            orchestrator.raise_if_exception(completion)
        # 编排错误只告警，改名仍可报告成功。
        except (ImportError, orchestrator.OrchestratorError):
            log.warning("Failed to tear down orch service mds.%s", volname)
        # 其他异常会返回失败，此时文件系统名可能早已改变。
        except Exception as e:
            # Don't let detailed orchestrator exceptions (python backtraces)
            # bubble out to the user
            log.exception("Failed to tear down orch service mds.%s", volname)
            return -errno.EINVAL, "", str(e)

    outb = f"FS volume '{volname}' renamed to '{newvolname}'"
    # 跳过多个数据池只追加文字提示，沿用前面成功的返回码。
    if data_pool_rename_failed:
        outb += ". But failed to rename data pools as more than one data pool was found."

    return r, outb, ""

# 从管理器视图枚举卷名，无需逐卷建立文件系统连接。
def list_volumes(mgr):
    """
    Get name of all volumes/file systems.

    :param: mgr
    :return: list of volume/file system names
    """
    # 保留映射中的遍历顺序供上层筛选。
    result = []
    # 每个文件系统的 MDS 映射提供一个卷名。
    for fs in mgr.get("fs_map")['filesystems']:
        result.append(fs['mdsmap']['fs_name'])
    return result


# 统计回收目录的顶层条目，供卷信息显示待清理数量。
def get_pending_subvol_deletions_count(fs, path):
    """
    Get the number of pending subvolumes deletions.
    """
    # 使用内部回收组名定位该卷的清理队列。
    trashdir = os.path.join(path, Trash.GROUP_NAME)
    try:
        # 保留链接和目录两类条目，不递归计算其中的文件数。
        num_pending_subvol_del = len(listdir(fs, trashdir, filter_entries=None, filter_files=False))
    except VolumeException as ve:
        # 目录缺失按零处理，其他卷异常在此没有为计数赋值。
        if ve.errno == -errno.ENOENT:
            num_pending_subvol_del = 0

    # 返回卷信息所需的具名计数，不能据此判断已释放的字节数。
    return {'pending_subvolume_deletions': num_pending_subvol_del}


# 为不等待模式统计所有卷的克隆索引条目，包括尚未解除跟踪的运行中任务。
def get_all_pending_clones_count(self, mgr, vol_spec):
    # 从零开始跨卷累加，不在某个卷缺少索引时清空。
    pending_clones_cnt = 0
    index_path = ""
    # 先取得待扫描卷列表，逐卷计数不构成全局原子快照。
    fs_map = mgr.get('fs_map')
    # 每轮只处理一个文件系统的索引。
    for fs in fs_map['filesystems']:
        # 取出卷名以便向连接池借用对应句柄。
        volname = fs['mdsmap']['fs_name']
        try:
            # 每卷单独持锁，离开本轮后其他请求可以插入。
            with open_volume(self, volname) as fs_handle:
                # 打开已有索引，不为没有克隆记录的卷新建目录。
                with open_clone_index(fs_handle, vol_spec) as index:
                    # 将索引路径解码为目录枚举接口可用的文本。
                    index_path = index.path.decode('utf-8')
                    # 关闭文件过滤，确保符号链接也计入准入判断。
                    pending_clones_cnt = pending_clones_cnt \
                                            + len(listdir(fs_handle, index_path,
                                                          filter_entries=None, filter_files=False))
        except IndexException as e:
            # 尚无索引的卷贡献零项，继续统计其他卷。
            if e.errno == -errno.ENOENT:
                continue
            # 此处对索引异常的首个参数再次取负，原值若为负则会变成正值。
            raise VolumeException(-e.args[0], e.args[1])
        # 打开卷或列目录失败时中止，避免把部分总数当作完整计数。
        except VolumeException as ve:
            log.error("error fetching clone entry for volume '{0}' ({1})".format(volname, ve))
            raise ve

    # 上层将总数与并发上限比较，这里没有预留任务名额。
    return pending_clones_cnt


# 为需要串行修改元数据的请求提供持锁的卷访问范围。
@contextmanager
def open_volume(vc, volname):
    """
    open a volume for exclusive access. This API is to be used as a contextr
    manager.

    :param vc: volume client instance
    :param volname: volume name
    :return: yields a volume handle (ceph filesystem handle)
    """
    # 所有卷共用同一把进程内锁，构造包装对象也会短暂取锁。
    g_lock = GlobalLock()
    # 先取全局锁再借句柄，避免其他同样持锁的操作穿插读改写。
    with g_lock.lock_op():
        try:
            # 连接池上下文在退出时先归还句柄，随后外层才释放全局锁。
            with open_filesystem(vc, volname) as fs_handle:
                # 调用方操作期间持续持锁，嵌套访问应复用句柄以免重复取锁。
                yield fs_handle
        # 连接异常转换为卷异常，异常退出也会释放外层锁。
        except CephfsConnectionException as ce:
            raise VolumeException(ce.errno, ce.error_str)


# 供长时间复制或清理借用卷连接，不阻塞其他操作取得模块全局锁。
@contextmanager
def open_volume_lockless(vc, volname):
    """
    open a volume with shared access. This API is to be used as a context
    manager.

    :param vc: volume client instance
    :param volname: volume name
    :return: yields a volume handle (ceph filesystem handle)
    """
    try:
        # 仍经连接池借还句柄，无锁路径可与持锁访问并行。
        with open_filesystem(vc, volname) as fs_handle:
            # 调用方退出或抛异常时由连接上下文归还句柄。
            yield fs_handle
    # 保留连接层提供的错误码与说明，统一交给卷接口处理。
    except CephfsConnectionException as ce:
        raise VolumeException(ce.errno, ce.error_str)
