import errno
import json
import logging
from typing import Any, Dict

import rados

from ..dir_map.load import MAX_RETURN
from ..exception import MirrorException
from ..utils import (
    MIRROR_OBJECT_NAME,
    SYNC_STAT_KEY_PREFIX,
    decode_sync_stat_val,
    get_metadata_pool,
    norm_path,
    parse_sync_stat_omap_key,
    sync_stat_omap_key,
)
from .format import (
    default_sync_stat_metrics,
    format_and_order_sync_stat_for_display,
    format_peer_status_metrics,
)

log = logging.getLogger(__name__)

# 镜像对象整体缺失时向命令调用方提示启用镜像的入口。
MIRROR_OBJECT_NOT_FOUND_MSG = (
    'cephfs_mirror object not found; enable snapshot mirroring with '
    '"ceph fs snapshot mirror enable <fs_name>"')


# 将按键读取与前缀扫描的异常统一转成状态命令使用的负错误码。
def _raise_on_sync_stat_read_error(err):
    # 对象不存在会使整次读取失败，不能当作单条指标缺失来补默认值。
    if isinstance(err, rados.Error) and err.errno == errno.ENOENT:
        raise MirrorException(-errno.ENOENT, MIRROR_OBJECT_NOT_FOUND_MSG)
    # 其他存储错误保留底层错误号，未提供错误号时使用无效参数错误。
    if isinstance(err, rados.Error):
        log.error(f'failed to read sync stat omap: {err}')
        err_no = err.errno if err.errno is not None else errno.EINVAL
        raise MirrorException(-err_no, 'failed to read sync stat omap')
    # 非存储异常保留原类型交给上层处理。
    raise err


# 一次读取指定目录对应的多个对端键，按原始键返回已解码的记录。
def load_sync_stat_by_keys(ioctx, keys):
    stats: Dict[str, Any] = {}
    # 没有目标键时无需创建读操作或检查对象是否存在。
    if not keys:
        return stats
    try:
        # 读操作由上下文管理，正常退出和异常展开都会释放它。
        with rados.ReadOpCtx() as read_op:
            # 这里只登记按键读取并取得迭代器，尚未向镜像对象发起读取。
            it, ret = ioctx.get_omap_vals_by_keys(read_op, keys)
            # 当前绑定固定返回零，保留对非零返回值的兼容检查。
            if ret != 0:
                log.error('failed to read sync stat omap keys')
                raise MirrorException(-errno.EINVAL,
                                      'failed to read sync stat omap keys')
            # 同步执行读操作成功后才能消费迭代器。
            ioctx.operate_read_op(read_op, MIRROR_OBJECT_NAME)
            # 只收集实际返回的键，缺少的键由目录查询统一补齐。
            for key, val in it:
                try:
                    # 写入端使用 UTF-8 编码的 JSON 保存每个对端的指标。
                    stats[key] = decode_sync_stat_val(val)
                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    # 单条损坏只跳过该键，继续读取同批其他对端。
                    log.warning(f'failed to decode sync stat for key {key}: {e}')
    except rados.Error as e:
        # 整批读取失败时向上抛错，避免把部分结果放入目录缓存。
        _raise_on_sync_stat_read_error(e)
    return stats


# 根据管理模块持有的文件系统映射打开镜像对象所在的元数据池。
def open_metadata_ioctx(rados_inst, fs_map, filesystem):
    # 按文件系统名称从对应的 MDS 映射取池编号。
    metadata_pool_id = get_metadata_pool(filesystem, fs_map)
    # 此处按真值检查，编号为零也会进入错误分支。
    if not metadata_pool_id:
        raise MirrorException(-errno.EINVAL,
                              f'cannot find metadata pool for filesystem {filesystem}')
    try:
        # 按编号打开池并将读写上下文交给调用方使用。
        return rados_inst.open_ioctx2(metadata_pool_id)
    except rados.Error as e:
        # 打开池失败时尚未读取对象，错误信息指明目标文件系统。
        log.error(f'failed to open metadata pool for {filesystem}: {e}')
        raise MirrorException(-e.errno,
                              f'failed to open metadata pool for {filesystem}')


# 在扫描结果上补齐策略目录与指定对端的组合，保留已有指标。
def _fill_missing_sync_stat_defaults(metrics, dir_paths, peers, policy,
                                     live_instance_ids, peer_uuid=None):
    # 共用一份空闲模板，格式化时为每个缺项生成独立字典。
    default_stat = default_sync_stat_metrics()
    # 即使某个目录尚无任何持久化记录，也要检查其所有目标对端。
    for dir_path in dir_paths:
        for peer in peers:
            # 限定单个对端的扫描不能补出其他对端的空闲记录。
            if peer_uuid is not None and peer != peer_uuid:
                continue
            # 只有缺键或值为 None 才补齐，空字典也算已有记录。
            if metrics.get(dir_path, {}).get('peer', {}).get(peer) is not None:
                continue
            # 默认值仅写入本次查询结果，不回写元数据池。
            format_peer_status_metrics(
                metrics, dir_path, peer,
                format_and_order_sync_stat_for_display(
                    default_stat, policy, dir_path, live_instance_ids))


# 分页扫描文件系统的同步指标，按需限定对端并补齐尚无记录的目录。
def load_sync_stat_metrics(ioctx, filesystem, peer_uuid=None, policy=None,
                           live_instance_ids=None, peers=None):
    metrics: Dict[str, Any] = {}
    # 末尾的分隔符避免匹配名称仅以前缀相同的其他文件系统。
    prefix = f'{SYNC_STAT_KEY_PREFIX}/{filesystem}/'
    # 全量缓存传入空值以涵盖全部对端，指定标识才收窄扫描前缀。
    if peer_uuid:
        prefix += f'{peer_uuid}/'
    try:
        with rados.ReadOpCtx() as read_op:
            # 首轮从头开始，后续从上一页末键之后继续。
            start = ""
            while True:
                # 每页最多请求 256 项，分别执行的各页读取可能看到不同时间的更新。
                it, ret = ioctx.get_omap_vals(read_op, start, prefix, MAX_RETURN)
                # 与按键读取一样，这里检查绑定的兼容返回值。
                if ret != 0:
                    log.error('failed to read sync stat omap')
                    raise MirrorException(-errno.EINVAL,
                                          'failed to read sync stat omap')
                # 在镜像对象上执行本页读取，再按迭代顺序保存键值。
                ioctx.operate_read_op(read_op, MIRROR_OBJECT_NAME)
                omap_vals = dict(it)
                # 只有空页才终止，短页也会继续请求下一页。
                if not omap_vals:
                    break
                # 每条键都需拆出对端标识并恢复目录的规范绝对路径。
                for key, val in omap_vals.items():
                    parsed = parse_sync_stat_omap_key(key, filesystem)
                    # 前缀不符或缺少对端和路径之间的分隔符时跳过该键。
                    if not parsed:
                        continue
                    peer, dir_path = parsed
                    # 限定对端时再次核对解析出的完整标识。
                    if peer_uuid and peer != peer_uuid:
                        continue
                    try:
                        # 单独解码每个值，避免一条坏记录中断其余目录的扫描。
                        stat = decode_sync_stat_val(val)
                    except (json.JSONDecodeError, UnicodeDecodeError) as e:
                        log.warning(f'failed to decode sync stat for key {key}: {e}')
                        continue
                    # 用本次取得的存活集合和策略映射判定状态，再按目录和对端归并。
                    format_peer_status_metrics(
                        metrics, dir_path, peer,
                        format_and_order_sync_stat_for_display(
                            stat, policy, dir_path, live_instance_ids))
                # 从原始页取最后插入的键，即使整页都被跳过也能推进游标。
                start = omap_vals.popitem()[0]
    except rados.Error as e:
        # 任一页读取失败都中止加载，前面累积的结果不会作为全量缓存返回。
        _raise_on_sync_stat_read_error(e)
    # 同时知道策略目录和目标对端时，才能确定哪些组合需要默认值。
    if policy is not None and peers:
        # 与目录增删共用策略锁，只在锁内复制键，避免遍历时映射大小改变。
        with policy.lock:
            dir_paths = list(policy.dir_states.keys())
        # 解锁后按这份目录列表补齐，后续映射变化不会修改列表。
        _fill_missing_sync_stat_defaults(
            metrics, dir_paths, peers, policy, live_instance_ids, peer_uuid)
    return metrics


# 按路径选择批量取键或前缀扫描，并返回扫描范围标志和规范目录。
def fetch_sync_stat_metrics(ioctx, filesystem, peers, mirrored_dir_path,
                            peer_uuid, policy=None, live_instance_ids=None):
    # 单目录分支以调用方已筛选的对端集合为准。
    if mirrored_dir_path:
        # 校验绝对路径并消除冗余路径分量，使结果索引与查询路径一致。
        dir_path = norm_path(mirrored_dir_path)
        # 持久化键使用去掉前导斜杠的目录名，每个请求对端对应一个键。
        keys = [sync_stat_omap_key(filesystem, peer, dir_path) for peer in peers]
        # 一次读回所需键，避免为单个目录扫描整个文件系统。
        omap_stats = load_sync_stat_by_keys(ioctx, keys)
        metrics: Dict[str, Any] = {}
        # 未写入或解码失败的键共用空闲模板。
        default_stat = default_sync_stat_metrics()
        # 按请求集合遍历，确保未返回键的对端也出现在结果中。
        for peer in peers:
            omap_key = sync_stat_omap_key(filesystem, peer, dir_path)
            # 仅缺键时使用模板，已解码的 JSON 空值会原样传给格式化函数。
            stat = omap_stats.get(omap_key, default_stat)
            # 判定记录是否过期并将其归入规范路径下的对端映射。
            format_peer_status_metrics(
                metrics, dir_path, peer,
                format_and_order_sync_stat_for_display(
                    stat, policy, dir_path, live_instance_ids))
        # 标记本次只读取了一个目录，不能据此回答跨目录查询。
        return metrics, False, dir_path

    # 无路径时按前缀扫描，此调用未传对端集合，因而不会补齐缺项。
    metrics = load_sync_stat_metrics(
        ioctx, filesystem, peer_uuid, policy, live_instance_ids)
    # 扫描覆盖指定前缀下的各目录，没有单一目录可返回。
    return metrics, True, None
