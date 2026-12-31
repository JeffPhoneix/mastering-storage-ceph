import errno
import os
import time
from datetime import datetime

import cephfs

from .exception import MirrorException

# Snapshot metadata keys for mirroring checkpoints (must match Checkpoint.h).
# 状态键是否存在决定快照是否带检查点，即便其值为零。
CHECKPOINT_STATUS_KEY = 'cephfs.mirror.checkpoint.status'
# 创建时间记录首次标记快照时的 Unix 秒数。
CHECKPOINT_CREATED_AT_KEY = 'cephfs.mirror.checkpoint.created_at'
# 更新时间初始与创建时间相同，后续可随状态变化。
CHECKPOINT_UPDATED_AT_KEY = 'cephfs.mirror.checkpoint.updated_at'
# 失败详情属于可选元数据，普通创建流程不写此键。
CHECKPOINT_ERROR_MSG_KEY = 'cephfs.mirror.checkpoint.error_msg'
# 删除时只遍历这四个键，保留快照上的其他元数据。
CHECKPOINT_METADATA_KEYS = (
    CHECKPOINT_STATUS_KEY,
    CHECKPOINT_CREATED_AT_KEY,
    CHECKPOINT_UPDATED_AT_KEY,
    CHECKPOINT_ERROR_MSG_KEY,
)
# 初始状态表示已写入检查点标记，复制仍可在后台进行。
CHECKPOINT_STATUS_CREATED = 0
# 镜像端以此值标记检查点已完成。
CHECKPOINT_STATUS_COMPLETE = 1
# 失败状态与具体错误消息分别存放。
CHECKPOINT_STATUS_FAILED = 2
# 将快照中以字符串保存的数值映射到命令输出名称。
CHECKPOINT_STATUS_NAMES = {
    CHECKPOINT_STATUS_CREATED: 'created',
    CHECKPOINT_STATUS_COMPLETE: 'complete',
    CHECKPOINT_STATUS_FAILED: 'failed',
}


# 按镜像端约定把当前秒数写成固定九位小数的字符串。
def get_checkpoint_epoch():
    """Get current time as UNIX epoch timestamp (9 decimal places, matches C++ %.9f)."""
    return f'{time.time():.9f}'


# 将快照时间转为管理器所在时区的时间字符串。
def format_epoch_timestamp(epoch_str):
    """Format UNIX epoch timestamp for display in ISO format with timezone."""
    try:
        # 先按秒解析，输出时只保留到微秒并附上时区偏移。
        epoch = float(epoch_str)
        dt = datetime.fromtimestamp(epoch).astimezone()
        return dt.strftime('%Y-%m-%dT%H:%M:%S.%f%z')
    # 解析或系统时间转换遇到这两类错误时保留原值。
    except (ValueError, OSError):
        return epoch_str


# 按客户端配置的快照目录名定位已有快照。
def snap_path(dir_path, snap_dir, snap_name):
    return os.path.join(dir_path, snap_dir, snap_name)


# 兼容元数据中的数字字符串和调用方给出的整数默认值。
def checkpoint_status_to_string(status_val):
    try:
        return CHECKPOINT_STATUS_NAMES[int(status_val)]
    # 非数字字符串或未定义的状态码统一标为未知。
    except (ValueError, KeyError):
        return 'unknown'


# 合并快照身份和检查点属性，供按快照编号排序的列表使用。
def checkpoint_from_snap(snap_id, snap_name, metadata):
    # 各时间键可能独立缺失，缺失时留空以免误报为纪元起点。
    created_at = metadata.get(CHECKPOINT_CREATED_AT_KEY, '')
    updated_at = metadata.get(CHECKPOINT_UPDATED_AT_KEY, '')

    # 编号和名称来自快照本身，检查点没有单独分配编号。
    cp = {
        'snap_id': snap_id,
        'snap_name': snap_name,
        # 直接调用时缺键默认取初始状态，列表入口已先过滤无状态键的快照。
        'status': checkpoint_status_to_string(
            metadata.get(CHECKPOINT_STATUS_KEY, CHECKPOINT_STATUS_CREATED)),
        'created_at': format_epoch_timestamp(created_at) if created_at else '',
        'updated_at': format_epoch_timestamp(updated_at) if updated_at else '',
    }
    # 仅在快照确有错误键时附带详情，不根据状态推断消息。
    if CHECKPOINT_ERROR_MSG_KEY in metadata:
        cp['error_msg'] = metadata[CHECKPOINT_ERROR_MSG_KEY]
    return cp


# 状态键是唯一判据，残留的时间键不足以认定检查点存在。
def is_checkpointed(metadata):
    return CHECKPOINT_STATUS_KEY in metadata


# 在调用方借用的本地文件系统句柄上管理快照元数据。
class Checkpoint:
    # 接收查询快照目录名的函数，避免写死客户端目录配置。
    def __init__(self, get_snapdir):
        # 每次构造快照路径时再向管理器取值。
        self.get_snapdir = get_snapdir

    # 枚举当前目录可选的快照，列表和即时创建共用这套筛选条件。
    def list_directory_snapshots(self, fsh, dir_path):
        # 从客户端选项取得此轮枚举使用的目录名。
        snap_dir = self.get_snapdir()
        # 只收集名称，快照编号和元数据由后续查询取得。
        snap_names = []
        try:
            # 用上下文管理目录句柄，遍历出错也会退出该上下文。
            with fsh.opendir(os.path.join(dir_path, snap_dir)) as d_handle:
                # 先取首项，空目录直接结束循环。
                ent = fsh.readdir(d_handle)
                # 每轮消费一个目录项，直到读取返回空值。
                while ent:
                    # 将绑定层返回的字节名解码为后续路径拼接使用的文本。
                    name = ent.d_name.decode('utf-8')
                    # 排除当前目录、父目录和以下划线开头的快照名。
                    if name not in ('.', '..') and not name.startswith('_'):
                        snap_names.append(name)
                    # 即使本项被过滤也要推进目录游标。
                    ent = fsh.readdir(d_handle)
        except cephfs.Error as e:
            # 找不到目录时按空列表处理，即时创建会另报没有快照。
            if e.errno == errno.ENOENT:
                return []
            # 其他读取错误保留负错误码，避免把读取失败误认作空目录。
            raise MirrorException(-e.errno, f'failed to list snapshots: {e}')
        return snap_names

    # 按快照名读取编号及当前元数据，供选取、写入和删除共用。
    def snap_info(self, fsh, dir_path, snap_name):
        # 使用与枚举相同的路径规则访问快照。
        path = snap_path(dir_path, self.get_snapdir(), snap_name)
        try:
            return fsh.snap_info(path)
        # 所有 CephFS 查询错误都带上快照定位信息，具体原因仍由错误码区分。
        except cephfs.Error as e:
            raise MirrorException(-e.errno,
                                  f"snapshot '{snap_name}' not found under {dir_path}")

    # 扫描可见快照并选取编号最大的一项，不依赖目录返回顺序。
    def get_latest_snap(self, fsh, dir_path):
        # 以零为下界，只有严格更大的编号才能成为候选。
        latest_id = 0
        # 空名称标记尚未选中快照，信息随名称一起替换。
        latest_name = None
        latest_info = None

        # 对每个通过名称过滤的快照单独查询编号。
        for snap_name in self.list_directory_snapshots(fsh, dir_path):
            # 查询失败直接中断选取，避免跳过可能最新的快照。
            info = self.snap_info(fsh, dir_path, snap_name)
            # 保留当前最大编号及对应名称和元数据，编号相同时沿用先遇到的项。
            if info['id'] > latest_id:
                latest_id = info['id']
                latest_name = snap_name
                latest_info = info

        # 没有合格候选时返回不存在，调用方不会另建快照。
        if latest_name is None:
            raise MirrorException(-errno.ENOENT, f'no snapshots found under {dir_path}')
        # 将同一次查询的结果交给写入方检查是否已有标记。
        return latest_name, latest_info

    # 在已有快照上逐键建立检查点，检查依据是调用方此前读到的元数据。
    def write_metadata(self, fsh, dir_path, snap_name, snap_info):
        # 已有状态键时拒绝重复创建，包括已完成或失败的检查点。
        if is_checkpointed(snap_info.get('metadata', {})):
            raise MirrorException(-errno.EEXIST, 'checkpoint already exists for snapshot')

        # 写操作按名称寻址，前面的快照编号没有作为写入条件。
        path = snap_path(dir_path, self.get_snapdir(), snap_name)
        # 共用一次取时，使创建和首次更新时间完全一致。
        now = get_checkpoint_epoch()
        # 先写初始状态，再依次写两个时间键。
        to_write = {
            CHECKPOINT_STATUS_KEY: str(CHECKPOINT_STATUS_CREATED),
            CHECKPOINT_CREATED_AT_KEY: now,
            CHECKPOINT_UPDATED_AT_KEY: now,
        }

        # 每个键都要求独占创建，防止覆盖查询之后出现的同名键。
        op = cephfs.CEPH_SNAP_MD_OP_CREATE | cephfs.CEPH_SNAP_MD_OP_EXCL
        # 多次写入没有整体回滚，若状态已写而时间写入失败，重试会遇到已有检查点。
        for key, val in to_write.items():
            # 单键失败由命令层接收原始 CephFS 异常。
            fsh.do_snap_md_op(path, key, val, op)

    # 只移除快照的检查点属性，保留快照本身。
    def remove_metadata(self, fsh, dir_path, snap_name, snap_info):
        # 以先前读取的键集合决定本次需要删除哪些属性。
        metadata = snap_info.get('metadata', {})
        # 缺少状态键时直接报不存在，不清理单独残留的时间键。
        if not is_checkpointed(metadata):
            raise MirrorException(-errno.ENOENT, 'checkpoint not found for snapshot')

        # 重新按客户端快照目录名定位删除目标。
        path = snap_path(dir_path, self.get_snapdir(), snap_name)
        # 按元组顺序先删状态，后续删除失败时可能留下不再被列表识别的属性。
        for key in CHECKPOINT_METADATA_KEYS:
            # 跳过读取时不存在的可选键，避免为缺失的错误详情发起删除。
            if key in metadata:
                # 删除由操作标志指定，空字符串仅占用值参数。
                fsh.do_snap_md_op(path, key, '', cephfs.CEPH_SNAP_MD_OP_REMOVE)
