import errno
import logging

import rados

from ..exception import MirrorException
from ..utils import MIRROR_OBJECT_NAME

log = logging.getLogger(__name__)

# 启用镜像前先在文件系统元数据池创建共享对象，供目录映射和实例记录共用。
def create_mirror_object(rados_inst, pool_id):
    log.info(f'creating mirror object: {MIRROR_OBJECT_NAME}')
    try:
        # 按池编号打开临时上下文，退出时连同内部写操作一起释放。
        with rados_inst.open_ioctx2(pool_id) as ioctx:
            # 把创建动作装入一次同步写操作。
            with rados.WriteOpCtx() as write_op:
                # 排他创建使已有对象返回存在错误，保留原来的映射。
                write_op.new(rados.LIBRADOS_CREATE_EXCLUSIVE)
                # 在发送启用镜像的监视器命令前等待对象操作返回。
                ioctx.operate_write_op(write_op, MIRROR_OBJECT_NAME)
    # 只在这里转换访问池或创建对象时抛出的 RADOS 错误。
    except rados.Error as e:
        # 启用方忽略这个负返回值，因此重复启用仍能继续发送命令。
        if e.errno == errno.EEXIST:
            # be graceful
            return -e.errno
        log.error(f'failed to create mirror object: {e}')
        # 其余错误以异常中断启用流程，由外层命令处理函数返回错误。
        raise Exception(-e.args[0])
