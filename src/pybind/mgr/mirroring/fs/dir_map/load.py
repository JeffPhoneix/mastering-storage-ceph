import errno
import pickle
import logging
from typing import Dict

import rados

from ..exception import MirrorException
from ..utils import MIRROR_OBJECT_NAME, DIRECTORY_MAP_PREFIX, \
    INSTANCE_ID_PREFIX

log = logging.getLogger(__name__)

# 每页最多请求的键值对数，目录和实例分两次扫描。
MAX_RETURN = 256

# 把一页目录记录并入本次策略初始化使用的路径表。
def handle_dir_load(dir_mapping, dir_map):
    # 按读取顺序处理带前缀的完整键和二进制值。
    for directory_str, encoded_map in dir_map.items():
        # 去掉目录键前缀，留下策略和实例通知使用的路径。
        dir_path = directory_str[len(DIRECTORY_MAP_PREFIX):]
        # 按写入时的序列化格式恢复实例编号、分配时间及可选删除标志。
        decoded_map = pickle.loads(encoded_map)
        log.debug(f'{dir_path} -> {decoded_map}')
        # 保存解码结果后，分页逻辑可以丢弃本页原始键值。
        dir_mapping[dir_path] = decoded_map

# 在启动文件系统策略前同步读完共享对象中的目录映射。
def load_dir_map(ioctx):
    # 各页共用这张表，空对象对应空目录集。
    dir_mapping = {} # type: Dict[str, Dict]
    log.info('loading dir map...')
    try:
        # 在读取上下文内提交操作并消费结果迭代器，异常退出也释放上下文。
        with rados.ReadOpCtx() as read_op:
            # 空起点从首个匹配目录前缀的键开始。
            start = ""
            # 每轮读取上一页末键之后的数据，短页也继续探测。
            while True:
                # 先登记带前缀和条数限制的查询，此时尚未提交对象读。
                iter, ret = ioctx.get_omap_vals(read_op, start, DIRECTORY_MAP_PREFIX, MAX_RETURN)
                # 这里检查构造查询时返回的状态，非零统一报参数错误。
                if not ret == 0:
                    log.error(f'failed to fetch dir mapping omap')
                    raise Exception(-errno.EINVAL)
                # 同步执行对象读后才能从迭代器取得本页内容。
                ioctx.operate_read_op(read_op, MIRROR_OBJECT_NAME)
                # 按迭代顺序保存整页，供解码和确定下一页游标使用。
                dir_map = dict(iter)
                # 空页表明没有更多匹配的目录键。
                if not dir_map:
                    break
                # 先解码整页，避免取走游标时漏掉最后一条映射。
                handle_dir_load(dir_mapping, dir_map)
                # 取最后插入的完整键作为排他起点，不能用去掉前缀的路径。
                start = dir_map.popitem()[0]
        log.info("loaded {0} directory mapping(s) from disk".format(len(dir_mapping)))
        # 交给策略恢复目录状态，实例清单由调用方另行读取。
        return dir_mapping
    # 读取失败时向上抛出负错误码，避免用部分目录初始化策略。
    except rados.Error as e:
        log.error(f'exception when loading directory mapping: {e}')
        raise Exception(-e.errno)

# 将一页实例记录还原为观察器可按实例编号查询的字典。
def handle_instance_load(instance_mapping, instance_map):
    # 每个实例键对应一个序列化的记录。
    for instance, e_data in instance_map.items():
        # 去掉实例前缀后，编号可与目录映射中的实例编号直接比较。
        instance_id = instance[len(INSTANCE_ID_PREFIX):]
        # 解码写入时保存的版本和地址，存活时间由观察器另行维护。
        d_data = pickle.loads(e_data)
        log.debug(f'{instance_id} -> {d_data}')
        # 跨页累积实例信息，保留尚未分到目录的实例。
        instance_mapping[instance_id] = d_data

# 读取已登记实例，为启动时核对目录归属和后续探测提供初值。
def load_instances(ioctx):
    # 单独收集实例记录，避免混入同一对象中的目录键。
    instance_mapping = {} # type: Dict[str, Dict]
    log.info('loading instances...')
    try:
        # 本次扫描结束或抛错时释放读操作上下文。
        with rados.ReadOpCtx() as read_op:
            # 实例扫描从头开始，不沿用目录扫描的末键。
            start = ""
            # 按实例前缀逐页向后读取，直到取得空页。
            while True:
                # 在读操作上登记实例键范围，返回的迭代器待提交后消费。
                iter, ret = ioctx.get_omap_vals(read_op, start, INSTANCE_ID_PREFIX, MAX_RETURN)
                # 登记阶段返回非零时直接报参数错误，不再提交本页。
                if not ret == 0:
                    log.error(f'failed to fetch instance omap')
                    raise Exception(-errno.EINVAL)
                # 对共享对象执行读取，单个实例的通知对象不参与此扫描。
                ioctx.operate_read_op(read_op, MIRROR_OBJECT_NAME)
                # 保留返回顺序，以便用本页末键续读。
                instance_map = dict(iter)
                # 没有更多实例时结束扫描，首轮为空也允许返回。
                if not instance_map:
                    break
                # 先将所有实例并入结果，再从本页取走末键。
                handle_instance_load(instance_mapping, instance_map)
                # 下一页跳过这个带实例前缀的键，避免重复读取。
                start = instance_map.popitem()[0]
        log.info("loaded {0} instance(s) from disk".format(len(instance_mapping)))
        # 调用方用编号核对旧映射，再把整张表传给实例观察器。
        return instance_mapping
    # 把 RADOS 异常转换为负错误码异常，放弃本次不完整的实例表。
    except rados.Error as e:
        log.error(f'exception when loading instances: {e}')
        raise Exception(-e.errno)
