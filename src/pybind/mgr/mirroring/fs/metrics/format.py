from ..checkpoint import format_epoch_timestamp


# 缺少目录与对端的同步记录时，用空闲状态和零计数补齐查询结果。
def default_sync_stat_metrics():
    return {
        # 默认记录没有写入实例标识，后续不会据此判断实例失效。
        'state': 'idle',
        # 三项分别统计同步、删除和重命名的快照数。
        'snaps_synced': 0,
        'snaps_deleted': 0,
        'snaps_renamed': 0,
    }


# Matches the format_time function used in peer_status
# 先将耗时舍入到整秒，再拆分单位，使进位能跨越分钟或日期边界。
def _format_time(total_seconds_d):
    total_seconds = int(round(total_seconds_d))
    # 每次只把不足上一级单位的余数交给下一级。
    days = total_seconds // 86400
    total_seconds %= 86400
    hours = total_seconds // 3600
    total_seconds %= 3600
    minutes = total_seconds // 60
    seconds = total_seconds % 60
    # 从最大的非零单位开始显示，其后的单位即使为零也保留两位。
    if days > 0:
        return (f'{days}d {hours:02d}h {minutes:02d}m {seconds:02d}s')
    if hours > 0:
        return f'{hours}h {minutes:02d}m {seconds:02d}s'
    if minutes > 0:
        return f'{minutes}m {seconds:02d}s'
    # 不足一分钟时只保留秒数。
    return f'{seconds}s'


# Matches the format_bytes function used in peer_status
# 将上一次同步的字节数按二进制单位换算，保留两位小数。
def _format_bytes(bytes_val):
    kib = 1024.0
    mib = kib * 1024.0
    gib = mib * 1024.0
    tib = gib * 1024.0
    pib = tib * 1024.0
    # 从大到小比较，恰好达到阈值时就使用该单位，最高到 PiB。
    if bytes_val >= pib:
        return f'{bytes_val / pib:.2f} PiB'
    if bytes_val >= tib:
        return f'{bytes_val / tib:.2f} TiB'
    if bytes_val >= gib:
        return f'{bytes_val / gib:.2f} GiB'
    if bytes_val >= mib:
        return f'{bytes_val / mib:.2f} MiB'
    if bytes_val >= kib:
        return f'{bytes_val / kib:.2f} KiB'
    # 不足一个 KiB 时仍以字节显示。
    return f'{bytes_val:.2f} B'


# 按指定顺序排列已知字段，同时保留写入端新增的字段。
def _order_dict(d, keys):
    ordered = {}
    # 可选字段缺失时不插入占位值。
    for key in keys:
        if key in d:
            ordered[key] = d[key]
    # 其余字段沿用输入顺序，避免覆盖前面已排好的项。
    for key, val in d.items():
        if key not in ordered:
            ordered[key] = val
    return ordered


# 当前快照只调整各层字段顺序，保留写入端给出的进度和耗时值。
def _order_current_syncing_snap(snap):
    # 非字典值无法按字段重排，原样交还。
    if not isinstance(snap, dict):
        return snap
    # 在副本中替换子字典，避免改写缓存中的当前快照。
    snap = dict(snap)
    # 遍历目录阶段先列状态，再列持续时间。
    crawl = snap.get('crawl')
    if isinstance(crawl, dict):
        snap['crawl'] = _order_dict(crawl, ('state', 'duration'))
    # 排队等待与遍历是独立阶段，只有结构化记录才需重排。
    dq_wait = snap.get('datasync_queue_wait')
    if isinstance(dq_wait, dict):
        snap['datasync_queue_wait'] = _order_dict(dq_wait, ('state', 'duration'))
    # 字节进度按已同步量、总量和百分比排列。
    bytes_obj = snap.get('bytes')
    if isinstance(bytes_obj, dict):
        snap['bytes'] = _order_dict(
            bytes_obj, ('sync_bytes', 'total_bytes', 'sync_percent'))
    # 文件进度使用自己的计数和百分比，不能由字节进度推算。
    files_obj = snap.get('files')
    if isinstance(files_obj, dict):
        snap['files'] = _order_dict(
            files_obj, ('sync_files', 'total_files', 'sync_percent'))
    # 将快照身份和同步模式放在吞吐量、分阶段进度与预计剩余时间之前。
    return _order_dict(
        snap, ('id', 'name', 'sync-mode', 'avg_read_throughput_bytes',
               'avg_write_throughput_bytes', 'crawl', 'datasync_queue_wait',
               'bytes', 'files', 'eta'))


# 按目录和对端合并记录，只替换同一目录下相同对端的指标。
def format_peer_status_metrics(metrics, dir_path, peer_uuid, stat):
    metrics.setdefault(dir_path, {}).setdefault('peer', {})[peer_uuid] = stat


# 在副本上标记过期，保留最近完成的快照和历史计数。
def _mark_sync_stat_stale(stat):
    out = dict(stat)
    # 旧实例的在途快照不能代表当前进度，缺少该字段也可安全移除。
    out.pop('current_syncing_snap', None)
    out['state'] = 'stale'
    return out


# 用写入实例的存活情况和目录当前归属判断持久化进度是否仍有效。
def _apply_stale_sync_metrics(stat, policy=None, dir_path=None,
                              live_instance_ids=None):
    # 缓存筛选时未传入策略和路径，沿用加载时的判定。
    if not isinstance(stat, dict) or policy is None or dir_path is None:
        return stat

    # 默认记录或缺少来源标识的记录无法与当前实例比对。
    persisted_instance_id = stat.get('_instance_id')
    if persisted_instance_id is None:
        return stat

    # 观察器按字符串提供实例标识，先统一类型再判断成员关系。
    persisted_id = str(persisted_instance_id)
    # 未取得存活集合时跳过此项，已知集合为空时连空闲记录也会过期。
    if (live_instance_ids is not None and
            persisted_id not in live_instance_ids):
        return _mark_sync_stat_stale(stat)

    # 策略在自己的锁内查目录映射，目录消失或尚未分配时可返回空值。
    tracked_id = policy.get_tracked_instance_id(dir_path)
    # 保留未分配的空值，仅转换实际取得的标识。
    if tracked_id is not None:
        tracked_id = str(tracked_id)
    # 仅归属不符时允许保留空闲记录，其他状态即使原实例仍存活也会过期。
    if (tracked_id != persisted_id and
            stat.get('state') != 'idle'):
        return _mark_sync_stat_stale(stat)
    return stat


# to match the output of peer_status
# 将单个对端的持久化记录转换成状态命令返回的字段和单位。
def format_and_order_sync_stat_for_display(stat, policy=None, dir_path=None,
                                           live_instance_ids=None):
    # 非字典值不参与状态判断和字段转换。
    if not isinstance(stat, dict):
        return stat

    # 先用内部实例标识判定过期，再复制结果以免污染共享的默认记录。
    out = dict(_apply_stale_sync_metrics(
        stat, policy, dir_path, live_instance_ids))
    # 最近完成的快照可独立于当前同步进度存在。
    last_synced_snap = out.get('last_synced_snap')
    if isinstance(last_synced_snap, dict):
        # 外层浅拷贝仍共享快照，转换单位前再复制这一层。
        snap = dict(last_synced_snap)
        # 遍历、排队和同步耗时均以秒计，重复筛选时跳过已转换的字符串。
        for key in ('crawl_duration', 'datasync_queue_wait_duration',
                    'sync_duration'):
            val = snap.get(key)
            if isinstance(val, (int, float)):
                snap[key] = _format_time(val)
        # 只换算数值型字节数，文件数保留原计数。
        sync_bytes = snap.get('sync_bytes')
        if isinstance(sync_bytes, (int, float)):
            snap['sync_bytes'] = _format_bytes(sync_bytes)
        # 完成时刻按纪元秒转为带本地时区的时间，已格式化的字符串转换失败时原样保留。
        sync_time_stamp = snap.get('sync_time_stamp')
        if isinstance(sync_time_stamp, (int, float, str)):
            snap['sync_time_stamp'] = format_epoch_timestamp(sync_time_stamp)
        # 按快照标识、阶段耗时、完成时刻和同步量组织历史记录。
        out['last_synced_snap'] = _order_dict(
            snap, ('id', 'name', 'crawl_duration',
                   'datasync_queue_wait_duration', 'sync_duration',
                   'sync_time_stamp', 'sync_bytes', 'sync_files'))

    # 过期判定已移除失效进度，只重排仍保留的当前快照。
    current_syncing_snap = out.get('current_syncing_snap')
    if isinstance(current_syncing_snap, dict):
        out['current_syncing_snap'] = _order_current_syncing_snap(
            current_syncing_snap)

    # 指标写入时间与快照完成时间分别转换，两者可能相隔多次更新。
    metrics_updated_at = out.get('metrics_updated_at')
    if isinstance(metrics_updated_at, (int, float, str)):
        out['metrics_updated_at'] = format_epoch_timestamp(metrics_updated_at)

    # 写入实例只用于内部校验，不随状态命令对外返回。
    out.pop('_instance_id', None)

    # 优先返回状态和失败原因，再列进度、历史记录和累计计数。
    return _order_dict(
        out, ('state', 'failure_reason', 'current_syncing_snap',
              'last_synced_snap', 'snaps_synced', 'snaps_deleted',
              'snaps_renamed', 'metrics_updated_at'))
