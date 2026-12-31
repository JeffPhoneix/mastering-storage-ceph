# cython: language_level=3
# cython: legacy_implicit_noexcept=True
# cython: embedsignature=True

# legacy_implicit_noexcept is needed for building with Cython 0.x and
# Cython 3 from the same file, preserving the same behavior.
# When Cython 0.x builds go away, replace this compiler directive with
# noexcept on rbd_callback_t and librbd_progress_fn_t (or consider doing
# something similar to except? -9000 on rbd_diff_iterate2() callback for
# progress callbacks to propagate exceptions).

"""
This module is a thin wrapper around librbd.

It currently provides all the synchronous methods of librbd that do
not use callbacks.

Error codes from librbd are turned into exceptions that subclass
:class:`Error`. Almost all methods may raise :class:`Error`
(the base class of all rbd exceptions), :class:`PermissionError`
and :class:`IOError`, in addition to those documented for the
method.
"""
# Copyright 2011 Josh Durgin
# Copyright 2015 Hector Martin <marcan@marcan.st>

import cython
import json
import sys

from cpython cimport PyObject, ref, exc
from libc cimport errno
from libc.stdint cimport *
from libc.stdlib cimport malloc, realloc, free
from libc.string cimport strdup, memset
cimport libcpp

try:
    from collections.abc import Iterable
except ImportError:
    from collections import Iterable
from datetime import datetime, timezone
import errno
from itertools import chain
import time

{{if BUILD_DOC}}
include "mock_rbd.pxi"
{{else}}
from c_rbd cimport *
cimport rados
{{endif}}


# 直接持有新建字节串的引用，便于读完后在交给 Python 前调整长度。
cdef extern from "Python.h":
    # These are in cpython/string.pxd, but use "object" types instead of
    # PyObject*, which invokes assumptions in cpython that we need to
    # legitimately break to implement zero-copy string buffers in Image.read().
    # This is valid use of the Python API and documented as a special case.
    # 传入空源指针只分配空间，内容由镜像读请求填充。
    PyObject *PyBytes_FromStringAndSize(char *v, Py_ssize_t len) except NULL
    # 返回地址依附于字节串，调整大小后不能再沿用旧地址。
    char* PyBytes_AsString(PyObject *string) except NULL
    # 缩容可能替换对象，失败时通过二级指针清空原引用。
    int _PyBytes_Resize(PyObject **string, Py_ssize_t newsize) except -1

# 从系统头文件取得取消错误码，供异常表匹配。
cdef extern from "<errno.h>" nogil:
    enum:
        _ECANCELED "ECANCELED"


ECANCELED = _ECANCELED

# 这些位描述镜像能力，创建时可组合，打开后可查询实际值。
RBD_FEATURE_LAYERING = _RBD_FEATURE_LAYERING
# 非默认条带布局需要镜像支持第二版条带化。
RBD_FEATURE_STRIPINGV2 = _RBD_FEATURE_STRIPINGV2
# 独占锁特性允许客户端协调写入所有权，启用该位不代表当前已持锁。
RBD_FEATURE_EXCLUSIVE_LOCK = _RBD_FEATURE_EXCLUSIVE_LOCK
# 对象映射记录对象存在状态，快速差异计算可借此跳过无关对象。
RBD_FEATURE_OBJECT_MAP = _RBD_FEATURE_OBJECT_MAP
RBD_FEATURE_FAST_DIFF = _RBD_FEATURE_FAST_DIFF
RBD_FEATURE_DEEP_FLATTEN = _RBD_FEATURE_DEEP_FLATTEN
# 日志特性允许写路径记录操作，区别于客户端缓存策略。
RBD_FEATURE_JOURNALING = _RBD_FEATURE_JOURNALING
# 单独的数据池允许对象数据与镜像元数据分开存放。
RBD_FEATURE_DATA_POOL = _RBD_FEATURE_DATA_POOL
RBD_FEATURE_OPERATIONS = _RBD_FEATURE_OPERATIONS
RBD_FEATURE_MIGRATING = _RBD_FEATURE_MIGRATING
RBD_FEATURE_NON_PRIMARY = _RBD_FEATURE_NON_PRIMARY

# 兼容性掩码区分无法打开和仅无法读写打开的特性。
RBD_FEATURES_INCOMPATIBLE = _RBD_FEATURES_INCOMPATIBLE
RBD_FEATURES_RW_INCOMPATIBLE = _RBD_FEATURES_RW_INCOMPATIBLE
RBD_FEATURES_MUTABLE = _RBD_FEATURES_MUTABLE
RBD_FEATURES_SINGLE_CLIENT = _RBD_FEATURES_SINGLE_CLIENT
RBD_FEATURES_ALL = _RBD_FEATURES_ALL

# 操作特性反映当前参与的克隆、组和快照回收关系。
RBD_OPERATION_FEATURE_CLONE_PARENT = _RBD_OPERATION_FEATURE_CLONE_PARENT
RBD_OPERATION_FEATURE_CLONE_CHILD = _RBD_OPERATION_FEATURE_CLONE_CHILD
RBD_OPERATION_FEATURE_GROUP = _RBD_OPERATION_FEATURE_GROUP
RBD_OPERATION_FEATURE_SNAP_TRASH = _RBD_OPERATION_FEATURE_SNAP_TRASH

# 查询到失效标记时，不能仅凭特性已开启就信任对应索引。
RBD_FLAG_OBJECT_MAP_INVALID = _RBD_FLAG_OBJECT_MAP_INVALID
RBD_FLAG_FAST_DIFF_INVALID = _RBD_FLAG_FAST_DIFF_INVALID

# 池级镜像复制模式决定复制的启用范围。
RBD_MIRROR_MODE_DISABLED = _RBD_MIRROR_MODE_DISABLED
RBD_MIRROR_MODE_IMAGE = _RBD_MIRROR_MODE_IMAGE
RBD_MIRROR_MODE_POOL = _RBD_MIRROR_MODE_POOL
RBD_MIRROR_MODE_INIT_ONLY = _RBD_MIRROR_MODE_INIT_ONLY

# 对端方向按本地接收、发送或双向区分。
RBD_MIRROR_PEER_DIRECTION_RX = _RBD_MIRROR_PEER_DIRECTION_RX
RBD_MIRROR_PEER_DIRECTION_TX = _RBD_MIRROR_PEER_DIRECTION_TX
RBD_MIRROR_PEER_DIRECTION_RX_TX = _RBD_MIRROR_PEER_DIRECTION_RX_TX

# 逐镜像选择日志复制或快照复制。
RBD_MIRROR_IMAGE_MODE_JOURNAL = _RBD_MIRROR_IMAGE_MODE_JOURNAL
RBD_MIRROR_IMAGE_MODE_SNAPSHOT = _RBD_MIRROR_IMAGE_MODE_SNAPSHOT

# 启停中的中间状态与最终是否启用分开表示。
RBD_MIRROR_IMAGE_DISABLING = _RBD_MIRROR_IMAGE_DISABLING
RBD_MIRROR_IMAGE_ENABLED = _RBD_MIRROR_IMAGE_ENABLED
RBD_MIRROR_IMAGE_DISABLED = _RBD_MIRROR_IMAGE_DISABLED
RBD_MIRROR_IMAGE_CREATING = _RBD_MIRROR_IMAGE_CREATING

# 复制进度中的回放状态与镜像启用状态分别返回。
MIRROR_IMAGE_STATUS_STATE_UNKNOWN = _MIRROR_IMAGE_STATUS_STATE_UNKNOWN
MIRROR_IMAGE_STATUS_STATE_ERROR = _MIRROR_IMAGE_STATUS_STATE_ERROR
MIRROR_IMAGE_STATUS_STATE_SYNCING = _MIRROR_IMAGE_STATUS_STATE_SYNCING
MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY = _MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY
MIRROR_IMAGE_STATUS_STATE_REPLAYING = _MIRROR_IMAGE_STATUS_STATE_REPLAYING
MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY = _MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY
MIRROR_IMAGE_STATUS_STATE_STOPPED = _MIRROR_IMAGE_STATUS_STATE_STOPPED

# 请求锁时传入锁模式，查询持有者时也按该枚举解释结果。
RBD_LOCK_MODE_EXCLUSIVE = _RBD_LOCK_MODE_EXCLUSIVE
RBD_LOCK_MODE_SHARED = _RBD_LOCK_MODE_SHARED
RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT = _RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT

# 这些键交给选项容器，未写入的键保留底层默认行为。
RBD_IMAGE_OPTION_FORMAT = _RBD_IMAGE_OPTION_FORMAT
RBD_IMAGE_OPTION_FEATURES = _RBD_IMAGE_OPTION_FEATURES
# 对象阶数为 n 时，每个对象的大小为 2 的 n 次方字节。
RBD_IMAGE_OPTION_ORDER = _RBD_IMAGE_OPTION_ORDER
# 条带单元给出连续分给一个对象的字节数。
RBD_IMAGE_OPTION_STRIPE_UNIT = _RBD_IMAGE_OPTION_STRIPE_UNIT
# 条带数给出一轮条带跨越的对象数。
RBD_IMAGE_OPTION_STRIPE_COUNT = _RBD_IMAGE_OPTION_STRIPE_COUNT
RBD_IMAGE_OPTION_DATA_POOL = _RBD_IMAGE_OPTION_DATA_POOL
RBD_IMAGE_OPTION_FLATTEN = _RBD_IMAGE_OPTION_FLATTEN
RBD_IMAGE_OPTION_CLONE_FORMAT = _RBD_IMAGE_OPTION_CLONE_FORMAT

# 快照命名空间决定后续可读取哪一种附加信息。
RBD_SNAP_NAMESPACE_TYPE_USER = _RBD_SNAP_NAMESPACE_TYPE_USER
RBD_SNAP_NAMESPACE_TYPE_GROUP = _RBD_SNAP_NAMESPACE_TYPE_GROUP
RBD_SNAP_NAMESPACE_TYPE_TRASH = _RBD_SNAP_NAMESPACE_TYPE_TRASH
RBD_SNAP_NAMESPACE_TYPE_MIRROR = _RBD_SNAP_NAMESPACE_TYPE_MIRROR

# 复制快照分别记录主从角色和是否已降级。
RBD_SNAP_MIRROR_STATE_PRIMARY = _RBD_SNAP_MIRROR_STATE_PRIMARY
RBD_SNAP_MIRROR_STATE_PRIMARY_DEMOTED = _RBD_SNAP_MIRROR_STATE_PRIMARY_DEMOTED
RBD_SNAP_MIRROR_STATE_NON_PRIMARY = _RBD_SNAP_MIRROR_STATE_NON_PRIMARY
RBD_SNAP_MIRROR_STATE_NON_PRIMARY_DEMOTED = _RBD_SNAP_MIRROR_STATE_NON_PRIMARY_DEMOTED

# 组成员关联未完成时仍可在列表中出现。
RBD_GROUP_IMAGE_STATE_ATTACHED = _RBD_GROUP_IMAGE_STATE_ATTACHED
RBD_GROUP_IMAGE_STATE_INCOMPLETE = _RBD_GROUP_IMAGE_STATE_INCOMPLETE

# 组快照状态描述整组进度，成员快照另有各自的编号。
RBD_GROUP_SNAP_STATE_INCOMPLETE = _RBD_GROUP_SNAP_STATE_INCOMPLETE
RBD_GROUP_SNAP_STATE_COMPLETE = _RBD_GROUP_SNAP_STATE_COMPLETE

RBD_GROUP_SNAP_NAMESPACE_TYPE_USER = _RBD_GROUP_SNAP_NAMESPACE_TYPE_USER

# 迁移状态区分准备、执行及中止过程，执行完仍可另行提交。
RBD_IMAGE_MIGRATION_STATE_UNKNOWN = _RBD_IMAGE_MIGRATION_STATE_UNKNOWN
RBD_IMAGE_MIGRATION_STATE_ERROR = _RBD_IMAGE_MIGRATION_STATE_ERROR
RBD_IMAGE_MIGRATION_STATE_PREPARING = _RBD_IMAGE_MIGRATION_STATE_PREPARING
RBD_IMAGE_MIGRATION_STATE_PREPARED = _RBD_IMAGE_MIGRATION_STATE_PREPARED
RBD_IMAGE_MIGRATION_STATE_EXECUTING = _RBD_IMAGE_MIGRATION_STATE_EXECUTING
RBD_IMAGE_MIGRATION_STATE_EXECUTED = _RBD_IMAGE_MIGRATION_STATE_EXECUTED
RBD_IMAGE_MIGRATION_STATE_ABORTING = _RBD_IMAGE_MIGRATION_STATE_ABORTING

# 配置列表用来源区分基础值、池覆盖和单镜像覆盖。
RBD_CONFIG_SOURCE_CONFIG = _RBD_CONFIG_SOURCE_CONFIG
RBD_CONFIG_SOURCE_POOL = _RBD_CONFIG_SOURCE_POOL
RBD_CONFIG_SOURCE_IMAGE = _RBD_CONFIG_SOURCE_IMAGE

RBD_POOL_STAT_OPTION_IMAGES = _RBD_POOL_STAT_OPTION_IMAGES
RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES = _RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES
RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES = _RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES
RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS = _RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS
RBD_POOL_STAT_OPTION_TRASH_IMAGES = _RBD_POOL_STAT_OPTION_TRASH_IMAGES
RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES = _RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES
RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES = _RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES
RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS = _RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS

# 跳过静默请求与发出请求后忽略错误是两个独立选择。
RBD_SNAP_CREATE_SKIP_QUIESCE = _RBD_SNAP_CREATE_SKIP_QUIESCE
RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR = _RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR

# 删除快照时可授权解除保护或展平依赖的克隆。
RBD_SNAP_REMOVE_UNPROTECT = _RBD_SNAP_REMOVE_UNPROTECT
RBD_SNAP_REMOVE_FLATTEN = _RBD_SNAP_REMOVE_FLATTEN
RBD_SNAP_REMOVE_FORCE = _RBD_SNAP_REMOVE_FORCE

# 加密格式选择参数结构，算法选项在格式化时指定。
RBD_ENCRYPTION_FORMAT_LUKS1 = _RBD_ENCRYPTION_FORMAT_LUKS1
RBD_ENCRYPTION_FORMAT_LUKS2 = _RBD_ENCRYPTION_FORMAT_LUKS2
RBD_ENCRYPTION_FORMAT_LUKS = _RBD_ENCRYPTION_FORMAT_LUKS
RBD_ENCRYPTION_ALGORITHM_AES128 = _RBD_ENCRYPTION_ALGORITHM_AES128
RBD_ENCRYPTION_ALGORITHM_AES256 = _RBD_ENCRYPTION_ALGORITHM_AES256

# 指定厚置备时要求实际写零，默认路径可通过丢弃区间实现。
RBD_WRITE_ZEROES_FLAG_THICK_PROVISION = _RBD_WRITE_ZEROES_FLAG_THICK_PROVISION

# 所有绑定层异常的共同基类，便于上层统一捕获。
class Error(Exception):
    pass


# 保存底层错误号，也容纳没有对应 errno 的本地检查失败。
class OSError(Error):
    """ `OSError` class, derived from `Error` """
    # 用异常消息初始化基类，另将错误号保留为可检查的属性。
    def __init__(self, message, errno=None):
        super(OSError, self).__init__(message)
        # 原生负错误码在构造异常前已由 make_ex 转为正值。
        self.errno = errno

    # 仅当携带错误号时才把编号加入异常文本。
    def __str__(self):
        msg = super(OSError, self).__str__()
        # 本地构造的异常可能只有消息，省略缺失的错误号。
        if self.errno is None:
            return msg
        return '[errno {0}] {1}'.format(self.errno, msg)

    # 序列化时提供重建异常所用的类和参数。
    def __reduce__(self):
        return (self.__class__, (self.message, self.errno))

# 对应权限检查拒绝的操作。
class PermissionError(OSError):
    def __init__(self, message, errno=None):
        super(PermissionError, self).__init__(
                "RBD permission error (%s)" % message, errno)


# 镜像接口把找不到目标的错误归入此类。
class ImageNotFound(OSError):
    def __init__(self, message, errno=None):
        super(ImageNotFound, self).__init__(
                "RBD image not found (%s)" % message, errno)


# 组接口用通用对象异常表示目标缺失。
class ObjectNotFound(OSError):
    def __init__(self, message, errno=None):
        super(ObjectNotFound, self).__init__(
                "RBD object not found (%s)" % message, errno)


# 创建或改名遇到同名镜像时可单独捕获。
class ImageExists(OSError):
    def __init__(self, message, errno=None):
        super(ImageExists, self).__init__(
                "RBD image already exists (%s)" % message, errno)


# 组操作发生名称冲突时使用此类型。
class ObjectExists(OSError):
    def __init__(self, message, errno=None):
        super(ObjectExists, self).__init__(
                "RBD object already exists (%s)" % message, errno)


# 保留底层输入输出失败与参数错误的区别。
class IOError(OSError):
    def __init__(self, message, errno=None):
        super(IOError, self).__init__(
                "RBD I/O error (%s)" % message, errno)


# 表示可用空间不足，配额耗尽另有错误码。
class NoSpace(OSError):
    def __init__(self, message, errno=None):
        super(NoSpace, self).__init__(
                "RBD insufficient space available (%s)" % message, errno)


# 同步写返回非负但不足请求长度时由绑定层主动抛出。
class IncompleteWriteError(OSError):
    def __init__(self, message, errno=None):
        super(IncompleteWriteError, self).__init__(
               "RBD incomplete write (%s)" % message, errno)


# 参数在本地校验或底层检查中均可能被拒绝。
class InvalidArgument(OSError):
    def __init__(self, message, errno=None):
        super(InvalidArgument, self).__init__(
                "RBD invalid argument (%s)" % message, errno)


# 写入返回的字节数超过输入长度时报告接口约定异常。
class LogicError(OSError):
    def __init__(self, message, errno=None):
        super(LogicError, self).__init__(
                "RBD logic error (%s)" % message, errno)


# 写入只读句柄或已选中的快照时可收到此错误。
class ReadOnlyImage(OSError):
    def __init__(self, message, errno=None):
        super(ReadOnlyImage, self).__init__(
                "RBD read-only image (%s)" % message, errno)


# 目标正在使用时保留忙状态，便于调用方决定后续动作。
class ImageBusy(OSError):
    def __init__(self, message, errno=None):
        super(ImageBusy, self).__init__(
                "RBD image is busy (%s)" % message, errno)


# 镜像仍有快照时删除可能被拒绝。
class ImageHasSnapshots(OSError):
    def __init__(self, message, errno=None):
        super(ImageHasSnapshots, self).__init__(
                "RBD image has snapshots (%s)" % message, errno)


# 组成员关系可阻止直接移除镜像。
class ImageMemberOfGroup(OSError):
    def __init__(self, message, errno=None):
        super(ImageMemberOfGroup, self).__init__(
                "RBD image is member of group (%s)" % message, errno)


# 底层未实现所请求的函数时对应 ENOSYS。
class FunctionNotSupported(OSError):
    def __init__(self, message, errno=None):
        super(FunctionNotSupported, self).__init__(
                "RBD function not supported (%s)" % message, errno)


# 参数超出操作允许的取值域时对应 EDOM。
class ArgumentOutOfRange(OSError):
    def __init__(self, message, errno=None):
        super(ArgumentOutOfRange, self).__init__(
                "RBD arguments out of range (%s)" % message, errno)


# 区分连接已关闭与单次请求超时。
class ConnectionShutdown(OSError):
    def __init__(self, message, errno=None):
        super(ConnectionShutdown, self).__init__(
                "RBD connection was shutdown (%s)" % message, errno)


# 等待超时本身不能推断写入是否已生效。
class Timeout(OSError):
    def __init__(self, message, errno=None):
        super(Timeout, self).__init__(
                "RBD operation timeout (%s)" % message, errno)


# 对应配额限制，不能据此认定整个池已满。
class DiskQuotaExceeded(OSError):
    def __init__(self, message, errno=None):
        super(DiskQuotaExceeded, self).__init__(
                "RBD disk quota exceeded (%s)" % message, errno)

# 当前对象或配置不支持该操作时对应 EOPNOTSUPP。
class OperationNotSupported(OSError):
    def __init__(self, message, errno=None):
        super(OperationNotSupported, self).__init__(
                "RBD operation not supported (%s)" % message, errno)

# 将原生取消结果传给调用方，不在绑定内自动重试。
class OperationCanceled(OSError):
    def __init__(self, message, errno=None):
        super(OperationCanceled, self).__init__(
                "RBD operation canceled (%s)" % message, errno)

# 默认按镜像语义解释正的系统错误号。
cdef errno_to_exception = {
    errno.EPERM      : PermissionError,
    errno.ENOENT     : ImageNotFound,
    errno.EIO        : IOError,
    errno.ENOSPC     : NoSpace,
    errno.EEXIST     : ImageExists,
    errno.EINVAL     : InvalidArgument,
    errno.EROFS      : ReadOnlyImage,
    errno.EBUSY      : ImageBusy,
    errno.ENOTEMPTY  : ImageHasSnapshots,
    errno.EMLINK     : ImageMemberOfGroup,
    errno.ENOSYS     : FunctionNotSupported,
    errno.EDOM       : ArgumentOutOfRange,
    errno.ESHUTDOWN  : ConnectionShutdown,
    errno.ETIMEDOUT  : Timeout,
    errno.EDQUOT     : DiskQuotaExceeded,
    errno.EOPNOTSUPP : OperationNotSupported,
    ECANCELED        : OperationCanceled,
}

# 组接口改用对象级的缺失和冲突异常，其余错误沿用同类语义。
cdef group_errno_to_exception = {
    errno.EPERM      : PermissionError,
    errno.ENOENT     : ObjectNotFound,
    errno.EIO        : IOError,
    errno.ENOSPC     : NoSpace,
    errno.EEXIST     : ObjectExists,
    errno.EINVAL     : InvalidArgument,
    errno.EROFS      : ReadOnlyImage,
    errno.EBUSY      : ImageBusy,
    errno.ENOTEMPTY  : ImageHasSnapshots,
    errno.EMLINK     : ImageMemberOfGroup,
    errno.ENOSYS     : FunctionNotSupported,
    errno.EDOM       : ArgumentOutOfRange,
    errno.ESHUTDOWN  : ConnectionShutdown,
    errno.ETIMEDOUT  : Timeout,
    errno.EDQUOT     : DiskQuotaExceeded,
    errno.EOPNOTSUPP : OperationNotSupported,
    ECANCELED        : OperationCanceled,
}

# 把调用位置提供的上下文与原生错误号组合成可抛出的异常。
cdef make_ex(ret, msg, exception_map=errno_to_exception):
    """
    Translate a librbd return code into an exception.

    :param ret: the return code
    :type ret: int
    :param msg: the error message to use
    :type msg: str
    :returns: a subclass of :class:`Error`
    """
    # 负返回值和正错误号统一使用同一组查表键。
    ret = abs(ret)
    # 已知错误保留具体类型，调用方可按失败原因捕获。
    if ret in exception_map:
        return exception_map[ret](msg, errno=ret)
    else:
        # 未列出的错误仍带原始编号，避免丢失底层原因。
        return OSError(msg, errno=ret)


# 生产分支借用 Rados 和 Ioctx 持有的原生句柄，转换本身不创建新连接。
{{if BUILD_DOC}}
cdef rados_t convert_rados(rados) nogil:
    return <rados_t>0

cdef rados_ioctx_t convert_ioctx(ioctx) nogil:
    return <rados_ioctx_t>0
{{else}}
cdef rados_t convert_rados(rados.Rados rados) except? NULL:
    return <rados_t>rados.cluster

cdef rados_ioctx_t convert_ioctx(rados.Ioctx ioctx) except? NULL:
    return <rados_ioctx_t>ioctx.io
{{endif}}

# 原生进度通知先取得解释器锁，再把当前位置和总量交给 Python。
cdef int progress_callback(uint64_t offset, uint64_t total, void* ptr) with gil:
    # 将回调返回码传回调用方，负值可用于请求中止。
    return (<object>ptr)(offset, total)

# 未提供进度函数时始终允许底层继续。
cdef int no_op_progress_callback(uint64_t offset, uint64_t total, void* ptr):
    return 0

# 在释放解释器锁之前把名称等文本转换为可传给 C 的字节串。
def cstr(val, name, encoding="utf-8", opt=False):
    """
    Create a byte string from a Python string

    :param basestring val: Python string
    :param str name: Name of the string parameter, for exceptions
    :param str encoding: Encoding to use
    :param bool opt: If True, None is allowed
    :rtype: bytes
    :raises: :class:`InvalidArgument`
    """
    # 只有可选参数才允许用 None 表示未指定。
    if opt and val is None:
        return None
    # 已编码的字节直接沿用，避免二次编码改变名称。
    if isinstance(val, bytes):
        return val
    # 文本按指定编码转换，其他类型无法作为字符串参数。
    elif isinstance(val, str):
        return val.encode(encoding)
    else:
        raise InvalidArgument('%s must be a string' % name)

# 从原生字符串还原 Python 文本，同时保留缺省值。
def decode_cstr(val, encoding="utf-8"):
    """
    Decode a byte string into a Python string.

    :param bytes val: byte string
    :rtype: str or None
    """
    if val is None:
        return None

    return val.decode(encoding)


# 可选字符串用空指针表示缺省，空字节串仍有有效地址。
cdef char* opt_str(s) except? NULL:
    if s is None:
        return NULL
    return s

# 扩容失败时抛出内存异常，调用方仍能在清理块释放原指针。
cdef void* realloc_chk(void* ptr, size_t size) except NULL:
    cdef void *ret = realloc(ptr, size)
    if ret == NULL:
        raise MemoryError("realloc failed")
    return ret

RBD_MIRROR_PEER_ATTRIBUTE_NAME_MON_HOST = decode_cstr(_RBD_MIRROR_PEER_ATTRIBUTE_NAME_MON_HOST)
RBD_MIRROR_PEER_ATTRIBUTE_NAME_KEY = decode_cstr(_RBD_MIRROR_PEER_ATTRIBUTE_NAME_KEY)

# 提前声明完成对象，让原生回调能恢复其具体类型。
cdef class Completion

# librbd 回调线程取得解释器锁后才能访问 Python 对象和引用计数。
cdef void __aio_complete_cb(rbd_completion_t completion, void *args) with gil:
    """
    Callback to oncomplete() for asynchronous operations
    """
    # args 是创建原生完成句柄时登记的 Python 对象地址。
    cdef Completion cb = <Completion>args
    # 通过局部引用保活对象，允许完成函数撤销提交时的额外引用。
    cb._complete()


# 将一次异步操作的原生完成状态、Python 回调及可选读缓冲绑定在一起。
cdef class Completion(object):
    """completion object"""

    cdef:
        # 保持发起操作的镜像对象存活，显式关闭仍由调用者控制。
        object image
        # 保存用户回调或负责加工返回数据的内部闭包。
        object oncomplete
        # 原生句柄供查询、等待和释放使用，创建成功后才写入。
        rbd_completion_t rbd_comp
        # 持有异步读或复制查询分配的字节串对象，读数据地址另由 PyBytes_AsString 取得。
        PyObject* buf
        # 记录是否为在途回调额外持有一次自身引用。
        bint persisted
        # 缓存回调抛出的异常及回溯，供等待线程重新抛出。
        object exc_info

    # 初始化时尚未向 librbd 提交，暂不增加在途引用。
    def __cinit__(self, image, object oncomplete):
        self.oncomplete = oncomplete
        self.image = image
        self.persisted = False

    # 只查询原生完成标志，不等待，也不检查回调异常。
    def is_complete(self):
        """
        Has an asynchronous operation completed?

        This does not imply that the callback has finished.

        :returns: True if the operation is completed
        """
        with nogil:
            # 本版 librbd 在桥接回调返回后才置位，回调内已有结果时这里仍可为假。
            ret = rbd_aio_is_complete(self.rbd_comp)
        # 返回布尔完成状态，操作是否成功还需另查结果。
        return ret == 1

    # 等待原生完成通知，并在当前线程恢复回调异常。
    def wait_for_complete_and_cb(self):
        """
        Wait for an asynchronous operation to complete

        This method waits for the callback to execute, if one was provided.
        It will also re-raise any exceptions raised by the callback. You
        should call this to "reap" asynchronous completions and ensure that
        any exceptions in the callbacks are handled, as an exception internal
        to this module may have occurred.
        """
        # 等待时释放解释器锁，否则回调线程可能无法进入 Python。
        with nogil:
            # 原生通知要等桥接回调退出，在回调内等待同一笔请求会卡住。
            rbd_aio_wait_for_complete(self.rbd_comp)

        # 这里只重抛回调异常，原生读写失败仍需通过 get_return_value 查看负值。
        if self.exc_info:
            raise self.exc_info[0], self.exc_info[1], self.exc_info[2]

    # 读取完成值本身不会等待，通常在回调内或等待结束后调用。
    def get_return_value(self):
        """
        Get the return value of an asynchronous operation

        The return value is set when the operation is complete.

        :returns: int - return value of the operation
        """
        # 对象完成时累加正字节数，除 EEXIST 外首个记录的负值在汇总时覆盖总数。
        with nogil:
            # 读成功返回字节数，异步写成功通常为零，负数保留错误码。
            ret = rbd_aio_get_return_value(self.rbd_comp)
        return ret

    # 回收 Python 包装对象持有的缓冲区和原生完成句柄。
    def __dealloc__(self):
        """
        Release a completion

        This is automatically called when the completion object is freed.
        """
        # 空指针也允许清理，涵盖未分配读缓冲及缩容失败。
        ref.Py_XDECREF(self.buf)
        self.buf = NULL
        # 创建句柄前失败的对象没有可释放的原生资源。
        if self.rbd_comp != NULL:
            with nogil:
                # 释放本包装对象持有的原生引用，不能用它代替等待。
                rbd_aio_release(self.rbd_comp)
                self.rbd_comp = NULL

    # 在原生回调栈内调用 Python，并把异常留给等待方。
    cdef void _complete(self):
        try:
            # 此时回调入口已有局部引用，可以解除提交时的保活。
            self.__unpersist()
            # 只在登记的回调为真值时把当前完成对象交给它。
            if self.oncomplete:
                # 进入回调前原生结果已可查询，回调本身返回后才会唤醒等待方。
                self.oncomplete(self)
        # In the event that something raises an exception during the next 2
        # lines of code, we will not be able to catch it, and this may result
        # in the app not noticing a failed callback. However, this should only
        # happen in extreme circumstances (OOM, etc.). KeyboardInterrupt
        # should not be a problem because the callback thread from librbd
        # ought to have SIGINT blocked.
        except:
            # 保留类型、异常实例和原始回溯，避免异常越过 C 回调边界。
            self.exc_info = sys.exc_info()

    # 在释放解释器锁提交前，为携带回调的对象补一份引用。
    cdef __persist(self):
        # 以登记的函数是否为 None 判断是否保活，异步读登记的是内部闭包。
        if self.oncomplete is not None and not self.persisted:
            # Increment our own reference count to make sure the completion
            # is not freed until the callback is called. The completion is
            # allowed to be freed if there is no callback.
            ref.Py_INCREF(self)
            self.persisted = True

    # 回调到达和提交抛错都从这里归还额外引用。
    cdef __unpersist(self):
        # 仅对实际增加过的引用执行递减，防止重复归还。
        if self.persisted:
            ref.Py_DECREF(self)
            self.persisted = False


# 从集群或池上下文执行无需预先打开镜像的操作。
class RBD(object):
    """
    This class wraps librbd CRUD functions.
    """
    # 读取当前链接的客户端库版本，三个输出分别组成版本元组。
    def version(self):
        """
        Get the version number of the ``librbd`` C library.

        :returns: a tuple of ``(major, minor, extra)`` components of the
                  librbd version
        """
        cdef int major = 0
        cdef int minor = 0
        cdef int extra = 0
        rbd_version(&major, &minor, &extra)
        return (major, minor, extra)

    # 把镜像容量和布局参数交给所选格式的创建接口。
    def create(self, ioctx, name, size, order=None, old_format=False,
               features=None, stripe_unit=None, stripe_count=None,
               data_pool=None):
        """
        Create an rbd image.

        :param ioctx: the context in which to create the image
        :type ioctx: :class:`rados.Ioctx`
        :param name: what the image is called
        :type name: str
        :param size: how big the image is in bytes
        :type size: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param old_format: whether to create an old-style image that
                           is accessible by old clients, but can't
                           use more advanced features like layering.
        :type old_format: bool
        :param features: bitmask of features to enable
        :type features: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :raises: :class:`ImageExists`
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        # 名称字节串保留到原生调用返回，数据池名可省略。
        name = cstr(name, 'name')
        data_pool = cstr(data_pool, 'data_pool', opt=True)
        cdef:
            # 借用池上下文，镜像容量按字节传递。
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_name = name
            uint64_t _size = size
            # 旧格式用零请求默认对象阶数，底层可回填实际值。
            int _order = 0
            rbd_image_options_t opts
        if order is not None:
            _order = order
        # 旧格式没有选项容器，先拦截其无法表达的组合。
        if old_format:
            # 非零特性、非默认条带或独立数据池都要求新格式。
            if (features or
                ((stripe_unit is not None) and stripe_unit != 0) or
                ((stripe_count is not None) and stripe_count != 0) or
                data_pool):
                raise InvalidArgument('format 1 images do not support feature '
                                      'masks, non-default striping, nor data '
                                      'pool')
            with nogil:
                # 按旧接口传入可回填的对象阶数地址。
                ret = rbd_create(_ioctx, _name, _size, &_order)
        else:
            # 新格式为本次创建单独分配选项，离开调用后销毁。
            rbd_image_options_create(&opts)
            try:
                # 此分支已经排除旧格式，显式指定格式二。
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FORMAT,
                                             1 if old_format else 2)
                # 显式零掩码也要下传，以区别于使用默认特性。
                if features is not None:
                    rbd_image_options_set_uint64(opts,
                                                 RBD_IMAGE_OPTION_FEATURES,
                                                 features)
                # 仅在指定时设置对象大小的二进制指数。
                if order is not None:
                    rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                                 _order)
                # 条带单元以字节计，决定连续数据何时换到下一对象。
                if stripe_unit is not None:
                    rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                                 stripe_unit)
                # 条带数控制一轮参与分布的对象数量。
                if stripe_count is not None:
                    rbd_image_options_set_uint64(opts,
                                                 RBD_IMAGE_OPTION_STRIPE_COUNT,
                                                 stripe_count)
                # 指定独立数据池时，元数据仍由传入的池上下文定位。
                if data_pool is not None:
                    rbd_image_options_set_string(opts,
                                                 RBD_IMAGE_OPTION_DATA_POOL,
                                                 data_pool)
                with nogil:
                    # 等待创建结果，布局合法性由 librbd 进一步校验。
                    ret = rbd_create4(_ioctx, _name, _size, opts)
            finally:
                # 设置选项或创建中途抛错也要释放容器。
                rbd_image_options_destroy(opts)
        # 创建失败只转换异常，不在此重试同名创建。
        if ret < 0:
            raise make_ex(ret, 'error creating image')

    # 以父快照为数据来源创建子镜像，父子可位于不同池。
    def clone(self, p_ioctx, p_name, p_snapshot, c_ioctx, c_name,
              features=None, order=None, stripe_unit=None, stripe_count=None,
              data_pool=None, clone_format=None):
        """
        Clone a parent rbd snapshot into a COW sparse child.

        :param p_ioctx: the parent context that represents the parent snap
        :type ioctx: :class:`rados.Ioctx`
        :param p_name: the parent image name
        :type name: str
        :param p_snapshot: the parent image snapshot name or id
        :type name: str or int
        :param c_ioctx: the child context that represents the new clone
        :type ioctx: :class:`rados.Ioctx`
        :param c_name: the clone (child) name
        :type name: str
        :param features: bitmask of features to enable; if set, must include layering
        :type features: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :param clone_format: 1 (requires a protected snapshot), 2 (requires mimic+ clients)
        :type clone_format: int
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`ImageExists`
        :raises: :class:`FunctionNotSupported`
        :raises: :class:`ArgumentOutOfRange`
        """
        p_name = cstr(p_name, 'p_name')
        c_name = cstr(c_name, 'c_name')
        data_pool = cstr(data_pool, 'data_pool', opt=True)
        cdef:
            # 两个池上下文分别定位父镜像和新建的子镜像。
            rados_ioctx_t _p_ioctx = convert_ioctx(p_ioctx)
            rados_ioctx_t _c_ioctx = convert_ioctx(c_ioctx)
            char *_p_name = p_name
            char *_p_snap_name
            uint64_t _p_snap_id
            char *_c_name = c_name
            rbd_image_options_t opts
        # 字符串按快照名查找，保留编码后的对象供指针引用。
        if isinstance(p_snapshot, str):
            p_snap_name = cstr(p_snapshot, 'p_snapshot')
            _p_snap_name = p_snap_name
        # 整数直接作为快照编号，并用空名称选择按编号克隆的入口。
        elif isinstance(p_snapshot, int):
            p_snap_name = None
            _p_snap_id = p_snapshot
        else:
            # 其他类型无法确定原生接口需要的快照标识。
            raise TypeError("p_snapshot must be a string or an integer")

        # 选项只描述新建子镜像，父快照保持原布局。
        rbd_image_options_create(&opts)
        try:
            # 允许显式选择子镜像特性掩码。
            if features is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FEATURES,
                                             features)
            # 子对象大小可与父对象大小分开指定。
            if order is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                             order)
            # 设置子镜像每次跨对象分布前的连续字节数。
            if stripe_unit is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                             stripe_unit)
            # 指定子镜像同一轮条带覆盖的对象数。
            if stripe_count is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_COUNT,
                                             stripe_count)
            # 可为子镜像新写入的数据选择独立池。
            if data_pool is not None:
                rbd_image_options_set_string(opts, RBD_IMAGE_OPTION_DATA_POOL,
                                             data_pool)
            # 克隆格式控制父子关联方式，独立于对象布局。
            if clone_format is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_CLONE_FORMAT,
                                             clone_format)
            # 根据先前确认的标识类型只读取已初始化的快照参数。
            if p_snap_name is not None:
                with nogil:
                    # 用父镜像名和快照名定位克隆起点。
                    ret = rbd_clone3(_p_ioctx, _p_name, _p_snap_name,
                                     _c_ioctx, _c_name, opts)
            else:
                with nogil:
                    # 按快照编号克隆，无需重新解析快照名。
                    ret = rbd_clone4(_p_ioctx, _p_name, _p_snap_id,
                                     _c_ioctx, _c_name, opts)
        finally:
            # 无论哪条克隆路径返回，都释放临时选项。
            rbd_image_options_destroy(opts)
        # 子镜像创建失败时保留底层错误原因。
        if ret < 0:
            raise make_ex(ret, 'error creating clone')

    # 一次取回池中镜像名称，结果不包含镜像编号。
    def list(self, ioctx):
        """
        List image names.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: list -- a list of image names
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            # 首次尝试分配 512 字节，后续使用底层回填的所需容量。
            size_t size = 512
            char *c_names = NULL
        try:
            # 列表在重试期间也可能增长，直到缓冲足够才结束。
            while True:
                c_names = <char *>realloc_chk(c_names, size)
                with nogil:
                    # 调用同时传入可用字节数并接收更新后的容量。
                    ret = rbd_list(_ioctx, c_names, &size)
                # 非负返回值标出结果的有效字节范围。
                if ret >= 0:
                    break
                # 只有空间不足能靠扩容恢复，其他错误直接交给调用方。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing images')
            # 按空字符拆分有效内容，跳过末尾分隔符产生的空项。
            return [decode_cstr(name) for name in c_names[:ret].split(b'\0')
                    if name]
        finally:
            # 即使名称解码失败也释放最后一次分配的缓冲。
            free(c_names)

    # 需要同时取得名称和编号时改用结构化迭代器。
    def list2(self, ioctx):
        """
        Iterate over the images in the pool.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`ImageIterator`
        """
        return ImageIterator(ioctx)

    # 直接按池和名称删除镜像，可接收底层进度通知。
    def remove(self, ioctx, name, on_progress=None):
        """
        Delete an RBD image. This may take a long time, since it does
        not return until every object that comprises the image has
        been deleted. Note that all snapshots must be deleted before
        the image can be removed. If there are snapshots left,
        :class:`ImageHasSnapshots` is raised. If the image is still
        open, or the watch from a crashed client has not expired,
        :class:`ImageBusy` is raised.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image to remove
        :type name: str
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        :raises: :class:`ImageNotFound`, :class:`ImageBusy`,
                 :class:`ImageHasSnapshots`
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_name = name
            # 默认回调只返回继续执行，参数指针无需指向 Python 对象。
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 用户提供回调时成对替换函数和上下文指针。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 同步等待删除结束，期间进度桥接函数可重新取得解释器锁。
            ret = rbd_remove_with_progress(_ioctx, _name, _prog_cb, _prog_arg)
        # 非零结果包括删除受阻等情况，绑定层不会代为移除依赖。
        if ret != 0:
            raise make_ex(ret, 'error removing image')

    # 在同一池上下文中把源名称改为目标名称。
    def rename(self, ioctx, src, dest):
        """
        Rename an RBD image.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param src: the current name of the image
        :type src: str
        :param dest: the new name of the image
        :type dest: str
        :raises: :class:`ImageNotFound`, :class:`ImageExists`
        """
        src = cstr(src, 'src')
        dest = cstr(dest, 'dest')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_src = src
            char *_dest = dest
        with nogil:
            # 目标名称冲突等失败由原生重命名操作返回。
            ret = rbd_rename(_ioctx, _src, _dest)
        if ret != 0:
            raise make_ex(ret, 'error renaming image')

    # 将镜像移入回收站并设置延迟删除时间。
    def trash_move(self, ioctx, name, delay=0):
        """
        Move an RBD image to the trash.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image to remove
        :type name: str
        :param delay: time delay in seconds before the image can be deleted
                      from trash
        :type delay: int
        :raises: :class:`ImageNotFound`
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_name = name
            # 延迟是相对秒数，区别于清理接口使用的绝对截止时间。
            uint64_t _delay = delay
        with nogil:
            # 按当前镜像名移入，后续恢复和删除按编号定位。
            ret = rbd_trash_move(_ioctx, _name, _delay)
        if ret != 0:
            raise make_ex(ret, 'error moving image to trash')

    # 由截止时间和池使用阈值限定批量清理范围。
    def trash_purge(self, ioctx, expire_ts=None, threshold=-1):
        """
        Delete RBD images from trash in bulk.

        By default it removes images with deferment end time less than now.

        The timestamp is configurable, e.g. delete images that have expired a
        week ago.

        If the threshold is used it deletes images until X% pool usage is met.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param expire_ts: timestamp for images to be considered as expired (UTC)
        :type expire_ts: datetime
        :param threshold: percentage of pool usage to be met (0 to 1)
        :type threshold: float
        """
        # 提供日期时按本地时间元组换算为纪元秒。
        if expire_ts:
            expire_epoch_ts = time.mktime(expire_ts.timetuple())
        else:
            # 缺省传零，由底层解释清理截止时间。
            expire_epoch_ts = 0

        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            time_t _expire_ts = expire_epoch_ts
            float _threshold = threshold
        with nogil:
            # 将时间和浮点阈值一并交给池级清理操作。
            ret = rbd_trash_purge(_ioctx, _expire_ts, _threshold)
        if ret != 0:
            raise make_ex(ret, 'error purging images from trash')

    # 按镜像编号从回收站彻底删除，允许显式越过延迟限制。
    def trash_remove(self, ioctx, image_id, force=False, on_progress=None):
        """
        Delete an RBD image from trash. If image deferment time has not
        expired :class:`PermissionError` is raised.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_id: the id of the image to remove
        :type image_id: str
        :param force: force remove even if deferment time has not expired
        :type force: bool
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        :raises: :class:`ImageNotFound`, :class:`PermissionError`
        """
        image_id = cstr(image_id, 'image_id')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_id = image_id
            # 强制标志与进度通知互不依赖。
            int _force = force
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 提供进度函数才把 Python 对象地址作为通知参数。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 删除结果由同步调用返回，进度通知不替代最终状态。
            ret = rbd_trash_remove_with_progress(_ioctx, _image_id, _force,
                                                 _prog_cb, _prog_arg)
        if ret != 0:
            raise make_ex(ret, 'error deleting image from trash')

    # 取得单个回收站条目的来源和延迟删除期限。
    def trash_get(self, ioctx, image_id):
        """
        Retrieve RBD image info from trash.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_id: the id of the image to restore
        :type image_id: str
        :returns: dict - contains the following keys:

            * ``id`` (str) - image id

            * ``name`` (str) - image name

            * ``source`` (str) - source of deletion

            * ``deletion_time`` (datetime) - time of deletion

            * ``deferment_end_time`` (datetime) - time that an image is allowed
              to be removed from trash

        :raises: :class:`ImageNotFound`
        """
        image_id = cstr(image_id, 'image_id')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_id = image_id
            rbd_trash_image_info_t c_info
        with nogil:
            # 成功后才能使用输出结构中的原生字符串指针。
            ret = rbd_trash_get(_ioctx, _image_id, &c_info)
        if ret != 0:
            raise make_ex(ret, 'error retrieving image from trash')

        # 列表下标对应底层来源枚举，涵盖用户、复制和迁移等来源。
        __source_string = ['USER', 'MIRRORING', 'MIGRATION', 'REMOVING',
                           'USER_PARENT']
        info = {
            'id'          : decode_cstr(c_info.id),
            'name'        : decode_cstr(c_info.name),
            'source'      : __source_string[c_info.source],
            # 删除时间与可清理时间都转换为带 UTC 时区的日期。
            'deletion_time' : datetime.fromtimestamp(c_info.deletion_time,
                                                     tz=timezone.utc),
            'deferment_end_time' : datetime.fromtimestamp(c_info.deferment_end_time,
                                                          tz=timezone.utc)
            }
        # 字符串复制进 Python 字典后释放底层条目。
        rbd_trash_get_cleanup(&c_info)
        return info

    # 批量读取回收站条目，原生数组由迭代器持有。
    def trash_list(self, ioctx):
        """
        List all entries from trash.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`TrashIterator`
        """
        return TrashIterator(ioctx)

    # 根据回收站编号恢复镜像，并指定恢复后使用的名称。
    def trash_restore(self, ioctx, image_id, name):
        """
        Restore an RBD image from trash.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_id: the id of the image to restore
        :type image_id: str
        :param name: the new name of the restored image
        :type name: str
        :raises: :class:`ImageNotFound`
        """
        image_id = cstr(image_id, 'image_id')
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_id = image_id
            char *_name = name
        with nogil:
            # 名称能否重新占用由底层恢复操作决定。
            ret = rbd_trash_restore(_ioctx, _image_id, _name)
        if ret != 0:
            raise make_ex(ret, 'error restoring image from trash')

    # 准备本地镜像迁移，源和目标分别由池上下文与名称定位。
    def migration_prepare(self, ioctx, image_name, dest_ioctx, dest_image_name,
                          features=None, order=None, stripe_unit=None, stripe_count=None,
                          data_pool=None, clone_format=None, flatten=False):
        """
        Prepare an RBD image migration.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_name: the current name of the image
        :type src: str
        :param dest_ioctx: determines which pool to migration into
        :type dest_ioctx: :class:`rados.Ioctx`
        :param dest_image_name: the name of the destination image (may be the same image)
        :type dest_image_name: str
        :param features: bitmask of features to enable; if set, must include layering
        :type features: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :param clone_format: if the source image is a clone, which clone format
                             to use for the destination image
        :type clone_format: int
        :param flatten: if the source image is a clone, whether to flatten the
                        destination image or make it a clone of the same parent
        :type flatten: bool
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`ImageExists`
        :raises: :class:`FunctionNotSupported`
        :raises: :class:`ArgumentOutOfRange`
        """
        image_name = cstr(image_name, 'image_name')
        dest_image_name = cstr(dest_image_name, 'dest_image_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_name = image_name
            rados_ioctx_t _dest_ioctx = convert_ioctx(dest_ioctx)
            char *_dest_image_name = dest_image_name
            rbd_image_options_t opts

        # 为目标镜像单独构造选项，后续执行和提交无需再传这些参数。
        rbd_image_options_create(&opts)
        try:
            # 仅显式指定时覆盖目标特性，零值也有效。
            if features is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FEATURES,
                                             features)
            # 可借迁移调整目标对象大小。
            if order is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                             order)
            # 指定目标每个条带单元的字节数。
            if stripe_unit is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                             stripe_unit)
            # 指定每轮条带分布到多少个对象。
            if stripe_count is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_COUNT,
                                             stripe_count)
            # 目标数据对象可以另选存储池。
            if data_pool is not None:
                rbd_image_options_set_string(opts, RBD_IMAGE_OPTION_DATA_POOL,
                                             data_pool)
            # 保留克隆关系时可指定目标克隆格式。
            if clone_format is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_CLONE_FORMAT,
                                             clone_format)
            # 即使为假也显式传入是否展平父子关系。
            rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FLATTEN, flatten)
            with nogil:
                # 这里只建立迁移关系，数据搬迁另由执行接口发起。
                ret = rbd_migration_prepare(_ioctx, _image_name, _dest_ioctx,
                                            _dest_image_name, opts)
        finally:
            # 准备失败也释放调用方创建的选项。
            rbd_image_options_destroy(opts)
        if ret < 0:
            raise make_ex(ret, 'error migrating image %s' % (image_name))

    # 以外部源描述准备导入，源端无需本地池句柄。
    def migration_prepare_import(self, source_spec, dest_ioctx, dest_image_name,
                          features=None, order=None, stripe_unit=None,
                          stripe_count=None, data_pool=None):
        """
        Prepare an RBD image migration.

        :param source_spec: JSON-encoded source-spec
        :type source_spec: str
        :param dest_ioctx: determines which pool to migration into
        :type dest_ioctx: :class:`rados.Ioctx`
        :param dest_image_name: the name of the destination image (may be the same image)
        :type dest_image_name: str
        :param features: bitmask of features to enable; if set, must include layering
        :type features: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`ImageExists`
        :raises: :class:`FunctionNotSupported`
        :raises: :class:`ArgumentOutOfRange`
        """
        # 将源描述整体编码，具体内容交给底层解析。
        source_spec = cstr(source_spec, 'source_spec')
        dest_image_name = cstr(dest_image_name, 'dest_image_name')
        cdef:
            char *_source_spec = source_spec
            rados_ioctx_t _dest_ioctx = convert_ioctx(dest_ioctx)
            char *_dest_image_name = dest_image_name
            rbd_image_options_t opts

        # 导入选项限定新建的本地目标。
        rbd_image_options_create(&opts)
        try:
            # 保留未指定特性与显式关闭特性的区别。
            if features is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FEATURES,
                                             features)
            # 设置导入后对象大小的二进制指数。
            if order is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                             order)
            # 指定导入目标的条带单元大小。
            if stripe_unit is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                             stripe_unit)
            # 指定导入目标的条带宽度所涉及的对象数。
            if stripe_count is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_COUNT,
                                             stripe_count)
            # 数据池名与目标元数据池上下文分别传递。
            if data_pool is not None:
                rbd_image_options_set_string(opts, RBD_IMAGE_OPTION_DATA_POOL,
                                             data_pool)
            with nogil:
                # 根据源描述建立导入关系，尚需执行迁移。
                ret = rbd_migration_prepare_import(_source_spec, _dest_ioctx,
                                                   _dest_image_name, opts)
        finally:
            # 退出准备阶段时释放临时选项，不影响已建立的迁移状态。
            rbd_image_options_destroy(opts)
        if ret < 0:
            raise make_ex(ret, 'error migrating image %s' % (source_spec))

    # 启动已准备好的迁移并等待执行阶段结束。
    def migration_execute(self, ioctx, image_name, on_progress=None):
        """
        Execute a prepared RBD image migration.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_name: the name of the image
        :type image_name: str
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        :raises: :class:`ImageNotFound`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_name = image_name
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 注册进度桥接函数后才会把原生进度交给 Python。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 释放解释器锁等待数据搬迁，完成后仍需单独提交。
            ret = rbd_migration_execute_with_progress(_ioctx, _image_name,
                                                      _prog_cb, _prog_arg)
        # 此处检查执行阶段的返回码，失败时没有自动调用中止接口。
        if ret != 0:
            raise make_ex(ret, 'error aborting migration')

    # 提交迁移，使已执行的迁移进入最终清理阶段。
    def migration_commit(self, ioctx, image_name, on_progress=None):
        """
        Commit an executed RBD image migration.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_name: the name of the image
        :type image_name: str
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        :raises: :class:`ImageNotFound`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_name = image_name
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 提交过程也可独立登记进度回调。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 依据池和镜像名查找待提交的迁移。
            ret = rbd_migration_commit_with_progress(_ioctx, _image_name,
                                                     _prog_cb, _prog_arg)
        # 这里的非零值来自提交操作，异常文本中提到的中止并未执行。
        if ret != 0:
            raise make_ex(ret, 'error aborting migration')

    # 显式请求撤销迁移，等待底层完成恢复和清理。
    def migration_abort(self, ioctx, image_name, on_progress=None):
        """
        Cancel a previously started but interrupted migration.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_name: the name of the image
        :type image_name: str
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        :raises: :class:`ImageNotFound`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_name = image_name
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 撤销进度使用本次调用持有的 Python 函数。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 把恢复工作交给原生中止接口，失败直接向上传递。
            ret = rbd_migration_abort_with_progress(_ioctx, _image_name,
                                                    _prog_cb, _prog_arg)
        if ret != 0:
            raise make_ex(ret, 'error aborting migration')

    # 从迁移记录取得两端标识和当前阶段。
    def migration_status(self, ioctx, image_name):
        """
        Return RBD image migration status.

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param image_name: the name of the image
        :type image_name: str
        :returns: dict - contains the following keys:

            * ``source_pool_id`` (int) - source image pool id

            * ``source_pool_namespace`` (str) - source image pool namespace

            * ``source_image_name`` (str) - source image name

            * ``source_image_id`` (str) - source image id

            * ``dest_pool_id`` (int) - destination image pool id

            * ``dest_pool_namespace`` (str) - destination image pool namespace

            * ``dest_image_name`` (str) - destination image name

            * ``dest_image_id`` (str) - destination image id

            * ``state`` (int) - current migration state

            * ``state_description`` (str) - migration state description

        :raises: :class:`ImageNotFound`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_image_name = image_name
            rbd_image_migration_status_t c_status
        with nogil:
            # 同时传入状态结构大小，成功后才解析各字段。
            ret = rbd_migration_status(_ioctx, _image_name, &c_status,
                                       sizeof(c_status))
        if ret != 0:
            raise make_ex(ret, 'error getting migration status')

        # 在清理原生状态前将两端字符串复制为 Python 文本。
        status = {
            'source_pool_id'        : c_status.source_pool_id,
            'source_pool_namespace' : decode_cstr(c_status.source_pool_namespace),
            'source_image_name'     : decode_cstr(c_status.source_image_name),
            'source_image_id'       : decode_cstr(c_status.source_image_id),
            # 此处目标池字段实际取自源池编号，跨池时不能据此区分两端。
            'dest_pool_id'          : c_status.source_pool_id,
            'dest_pool_namespace'   : decode_cstr(c_status.dest_pool_namespace),
            'dest_image_name'       : decode_cstr(c_status.dest_image_name),
            'dest_image_id'         : decode_cstr(c_status.dest_image_id),
            'state'                 : c_status.state,
            'state_description'     : decode_cstr(c_status.state_description)
         }

        # 字典已持有转换结果，可以释放迁移状态附带的字符串。
        rbd_migration_status_cleanup(&c_status)

        return status

    # 查询集群级复制站点名，使用集群连接而非单镜像句柄。
    def mirror_site_name_get(self, rados):
        """
        Get the local cluster's friendly site name

        :param rados: cluster connection
        :type rados: :class: rados.Rados
        :returns: str - local site name
        """
        cdef:
            rados_t _rados = convert_rados(rados)
            char *_site_name = NULL
            size_t _max_size = 512
        try:
            # 从初始容量开始，按接口回填的字节数重新分配站点名缓冲。
            while True:
                _site_name = <char *>realloc_chk(_site_name, _max_size)
                with nogil:
                    # 传入容量地址以接收实际需要的长度。
                    ret = rbd_mirror_site_name_get(_rados, _site_name,
                                                   &_max_size)
                if ret >= 0:
                    break
                # 除容量不足外的错误无法靠重读解决。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error getting site name')
            return decode_cstr(_site_name)
        finally:
            # 名称已转换为 Python 文本，释放原生存储。
            free(_site_name)

    # 修改集群对外使用的复制站点名称。
    def mirror_site_name_set(self, rados, site_name):
        """
        Set the local cluster's friendly site name

        :param rados: cluster connection
        :type rados: :class: rados.Rados
        :param site_name: friendly site name
        :type str:
        """
        site_name = cstr(site_name, 'site_name')
        cdef:
            rados_t _rados = convert_rados(rados)
            char *_site_name = site_name
        with nogil:
            # 名称编码完成后在无解释器锁的区间写入。
            ret = rbd_mirror_site_name_set(_rados, _site_name)
        if ret != 0:
            raise make_ex(ret, 'error setting mirror site name')

    # 查询当前池上下文的复制模式。
    def mirror_mode_get(self, ioctx):
        """
        Get pool mirror mode.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: int - pool mirror mode
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            rbd_mirror_mode_t mirror_mode
        with nogil:
            # 状态码与模式枚举分别返回，零模式也有明确含义。
            ret = rbd_mirror_mode_get(_ioctx, &mirror_mode)
        if ret != 0:
            raise make_ex(ret, 'error getting mirror mode')
        return mirror_mode

    # 请求更改池的复制启用范围。
    def mirror_mode_set(self, ioctx, mirror_mode):
        """
        Set pool mirror mode.

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param mirror_mode: mirror mode to set
        :type mirror_mode: int
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            rbd_mirror_mode_t _mirror_mode = mirror_mode
        with nogil:
            # 由底层校验模式转换条件，失败后抛出对应异常。
            ret = rbd_mirror_mode_set(_ioctx, _mirror_mode)
        if ret != 0:
            raise make_ex(ret, 'error setting mirror mode')

    # 查询本地池上下文映射到的远端命名空间。
    def mirror_remote_namespace_get(self, ioctx):
        """
        Get mirror remote namespace

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: str - mirror remote namespace
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_remote_namespace = NULL
            size_t _max_size = 512
        try:
            # 名称长度可变，每轮使用最近一次返回的容量。
            while True:
                _remote_namespace = <char *>realloc_chk(_remote_namespace,
                                                        _max_size)
                with nogil:
                    # 底层回填远端名称和所需缓冲大小。
                    ret = rbd_mirror_remote_namespace_get(_ioctx,
                                                          _remote_namespace,
                                                          &_max_size)
                if ret >= 0:
                    break
                # 只有 ERANGE 才继续扩容，其他错误保留原始原因。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error retrieving remote namespace')
            return decode_cstr(_remote_namespace)
        finally:
            # 清理最后一次分配的远端名称缓冲。
            free(_remote_namespace)

    # 设置当前命名空间的远端复制目标。
    def mirror_remote_namespace_set(self, ioctx, remote_namespace):
        """
        Set mirror remote namespace

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param remote_namespace: the remote cluster namespace to mirror to
        :type str:
        """
        remote_namespace = cstr(remote_namespace, 'remote_namespace')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_remote_namespace = remote_namespace
        with nogil:
            # 本地范围由池上下文确定，另传远端空间名称。
            ret = rbd_mirror_remote_namespace_set(_ioctx, _remote_namespace)
        if ret != 0:
            raise make_ex(ret, 'error setting remote namespace')

    # 获取池复制标识，用于区分不同复制端。
    def mirror_uuid_get(self, ioctx):
        """
        Get pool mirror uuid

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: ste - pool mirror uuid
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = NULL
            size_t _max_size = 512
        try:
            # 按底层要求调整标识字符串的字节容量。
            while True:
                _uuid = <char *>realloc_chk(_uuid, _max_size)
                with nogil:
                    # 读取的是本地复制标识，区别于增加对端时返回的编号。
                    ret = rbd_mirror_uuid_get(_ioctx, _uuid, &_max_size)
                if ret >= 0:
                    break
                # 空间不足才重读，其他失败交给调用方。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error retrieving mirror uuid')
            return decode_cstr(_uuid)
        finally:
            # 即使转换文本失败也要归还标识缓冲。
            free(_uuid)

    # 为当前池创建可供对端导入的引导令牌。
    def mirror_peer_bootstrap_create(self, ioctx):
        """
        Creates a new RBD mirroring bootstrap token for an
        external cluster.

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :returns: str - bootstrap token
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_token = NULL
            size_t _max_size = 512
        try:
            # 令牌长度由底层决定，按返回的大小扩容。
            while True:
                _token = <char *>realloc_chk(_token, _max_size)
                with nogil:
                    # 通过长度指针同时传入可写容量和接收所需长度。
                    ret = rbd_mirror_peer_bootstrap_create(_ioctx, _token,
                                                           &_max_size)
                if ret >= 0:
                    break
                # 创建失败时只有缓冲不足会触发再次调用。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error creating bootstrap token')
            return decode_cstr(_token)
        finally:
            # 释放原生令牌缓冲，返回值已是独立的 Python 字符串。
            free(_token)

    # 导入对端提供的令牌并指定本地复制方向。
    def mirror_peer_bootstrap_import(self, ioctx, direction, token):
        """
        Import a bootstrap token from an external cluster to
        auto-configure the mirror peer.

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param direction: mirror peer direction
        :type direction: int
        :param token: bootstrap token
        :type token: str
        """
        token = cstr(token, 'token')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            rbd_mirror_peer_direction_t _direction = direction
            char *_token = token
        with nogil:
            # 把方向和完整令牌交由底层建立对端关系。
            ret = rbd_mirror_peer_bootstrap_import(_ioctx, _direction, _token)
        if ret != 0:
            raise make_ex(ret, 'error importing bootstrap token')

    # 按站点名和客户端名登记对端，缺省允许双向复制。
    def mirror_peer_add(self, ioctx, site_name, client_name,
                        direction=RBD_MIRROR_PEER_DIRECTION_RX_TX):
        """
        Add mirror peer.

        :param ioctx: determines which RADOS pool is used
        :type ioctx: :class:`rados.Ioctx`
        :param site_name: mirror peer site name
        :type site_name: str
        :param client_name: mirror peer client name
        :type client_name: str
        :param direction: the direction of the mirroring
        :type direction: int
        :returns: str - peer uuid
        """
        site_name = cstr(site_name, 'site_name')
        client_name = cstr(client_name, 'client_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = NULL
            size_t _uuid_max_length = 512
            rbd_mirror_peer_direction_t _direction = direction
            char *_site_name = site_name
            char *_client_name = client_name
        try:
            # 此入口为返回的对端标识一次分配固定容量。
            _uuid = <char *>realloc_chk(_uuid, _uuid_max_length)
            with nogil:
                # 新增成功才会把生成的标识返回给调用者。
                ret = rbd_mirror_peer_site_add(_ioctx, _uuid, _uuid_max_length,
                                               _direction, _site_name,
                                               _client_name)
            # 非零结果直接报错，不循环执行新增操作。
            if ret != 0:
                raise make_ex(ret, 'error adding mirror peer')
            return decode_cstr(_uuid)
        finally:
            # 返回标识不再依赖原生缓冲。
            free(_uuid)

    # 按登记时取得的对端标识删除复制关系。
    def mirror_peer_remove(self, ioctx, uuid):
        """
        Remove mirror peer.

        :param ioctx: determines which RADOS pool is used
        :type ioctx: :class:`rados.Ioctx`
        :param uuid: peer uuid
        :type uuid: str
        """
        uuid = cstr(uuid, 'uuid')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = uuid
        with nogil:
            # 标识在当前池上下文内解析，避免依赖可变的站点名。
            ret = rbd_mirror_peer_site_remove(_ioctx, _uuid)
        if ret != 0:
            raise make_ex(ret, 'error removing mirror peer')

    # 返回拥有原生对端条目数组的迭代器。
    def mirror_peer_list(self, ioctx):
        """
        Iterate over the peers of a pool.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`MirrorPeerIterator`
        """
        return MirrorPeerIterator(ioctx)

    # 更换指定复制对端使用的客户端名称。
    def mirror_peer_set_client(self, ioctx, uuid, client_name):
        """
        Set mirror peer client name

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param uuid: uuid of the mirror peer
        :type uuid: str
        :param client_name: client name of the mirror peer to set
        :type client_name: str
        """
        uuid = cstr(uuid, 'uuid')
        client_name = cstr(client_name, 'client_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = uuid
            char *_client_name = client_name
        with nogil:
            # 保持对端标识不变，只更新客户端字段。
            ret = rbd_mirror_peer_site_set_client_name(_ioctx, _uuid,
                                                       _client_name)
        if ret != 0:
            raise make_ex(ret, 'error setting mirror peer client name')

    # 修改已有对端所记录的站点名。
    def mirror_peer_set_name(self, ioctx, uuid, site_name):
        """
        Set mirror peer site name

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param uuid: uuid of the mirror peer
        :type uuid: str
        :param site_name: site name of the mirror peer to set
        :type site_name: str
        """
        uuid = cstr(uuid, 'uuid')
        site_name = cstr(site_name, 'site_name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = uuid
            char *_site_name = site_name
        with nogil:
            # 通过标识找到记录，名称本身可以改变。
            ret = rbd_mirror_peer_site_set_name(_ioctx, _uuid, _site_name)
        if ret != 0:
            raise make_ex(ret, 'error setting mirror peer site name')

    # 旧的集群名接口复用站点名更新语义。
    def mirror_peer_set_cluster(self, ioctx, uuid, cluster_name):
        self.mirror_peer_set_name(ioctx, uuid, cluster_name)

    # 将对端属性的两组原生字符串配对为字典。
    def mirror_peer_get_attributes(self, ioctx, uuid):
        """
        Get optional mirror peer attributes

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param uuid: uuid of the mirror peer
        :type uuid: str

        :returns: dict - contains the following keys:

            * ``mon_host`` (str) - monitor addresses

            * ``key`` (str) - CephX key
        """
        uuid = cstr(uuid, 'uuid')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = uuid
            char *_keys = NULL
            char *_vals = NULL
            # 键和值各有字节容量，属性对数单独回填。
            size_t _keys_size = 512
            size_t _vals_size = 512
            size_t _count = 0
        try:
            # 任一缓冲不足都按回填大小重新准备两块空间。
            while True:
                _keys = <char *>realloc_chk(_keys, _keys_size)
                _vals = <char *>realloc_chk(_vals, _vals_size)
                with nogil:
                    # 同一次读取取得位置对应的键和值。
                    ret = rbd_mirror_peer_site_get_attributes(
                        _ioctx, _uuid, _keys, &_keys_size, _vals, &_vals_size,
                        &_count)
                if ret >= 0:
                    break
                # 除容量错误外不使用可能只填了一部分的结果。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error getting mirror peer attributes')
            # 两组数据都去掉末尾分隔产生的空项，保留中间的空值。
            keys = [decode_cstr(x) for x in _keys[:_keys_size].split(b'\0')[:-1]]
            vals = [decode_cstr(x) for x in _vals[:_vals_size].split(b'\0')[:-1]]
            # 相同下标配成一个属性，按键构造字典。
            return dict(zip(keys, vals))
        finally:
            # 第二次分配失败时也能释放第一块空间。
            free(_keys)
            free(_vals)

    # 把属性映射编码成原生接口要求的两列字符串。
    def mirror_peer_set_attributes(self, ioctx, uuid, attributes):
        """
        Set optional mirror peer attributes

        :param ioctx: determines which RADOS pool is written
        :type ioctx: :class:`rados.Ioctx`
        :param uuid: uuid of the mirror peer
        :type uuid: str
        :param attributes: 'mon_host' and 'key' attributes
        :type attributes: dict
        """
        uuid = cstr(uuid, 'uuid')
        # 两次遍历依赖相同的条目顺序，列内用空字符分隔。
        keys_str = b'\0'.join([cstr(x[0], 'key') for x in attributes.items()])
        vals_str = b'\0'.join([cstr(x[1], 'val') for x in attributes.items()])
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_uuid = uuid
            char *_keys = keys_str
            char *_vals = vals_str
            # 接口需要属性对数量，不能传入编码后的字节长度。
            size_t _count = len(attributes)

        with nogil:
            # 将两列及共同的条目数一起交给指定对端。
            ret = rbd_mirror_peer_site_set_attributes(_ioctx, _uuid, _keys,
                                                      _vals, _count)
        if ret != 0:
            raise make_ex(ret, 'error setting mirror peer attributes')

    # 分页列出各镜像的复制状态，由迭代器维护游标。
    def mirror_image_status_list(self, ioctx):
        """
        Iterate over the mirror image statuses of a pool.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`MirrorImageStatusIterator`
        """
        return MirrorImageStatusIterator(ioctx)

    # 按复制状态汇总镜像数，省去逐镜像读取。
    def mirror_image_status_summary(self, ioctx):
        """
        Get mirror image status summary of a pool.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: list - a list of (state, count) tuples
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            rbd_mirror_image_status_state_t *states = NULL
            int *counts = NULL
            # 初始容量是状态种类数，两个数组使用相同下标。
            size_t maxlen = 32
        try:
            # 分别按枚举和整数的元素大小分配原生数组。
            states = <rbd_mirror_image_status_state_t *>realloc_chk(states,
                sizeof(rbd_mirror_image_status_state_t) * maxlen)
            counts = <int *>realloc_chk(counts, sizeof(int) * maxlen)
            with nogil:
                # 底层用实际返回的状态数覆盖容量。
                ret = rbd_mirror_image_status_summary(_ioctx, states, counts,
                                                      &maxlen)
            # 查询失败时不消费未填满的数组。
            if ret < 0:
                raise make_ex(ret, 'error getting mirror image status summary')
            # 仅配对有效区间内的状态和数量。
            return [(states[i], counts[i]) for i in range(maxlen)]
        finally:
            # 两块数组独立释放，覆盖部分分配成功的情况。
            free(states)
            free(counts)

    # 按页读取镜像与复制实例标识的对应关系。
    def mirror_image_instance_id_list(self, ioctx):
        """
        Iterate over the mirror image instance ids of a pool.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`MirrorImageInstanceIdIterator`
        """
        return MirrorImageInstanceIdIterator(ioctx)

    # 将可选模式筛选条件交给复制信息迭代器。
    def mirror_image_info_list(self, ioctx, mode_filter=None):
        """
        Iterate over the mirror image instance ids of a pool.

        :param ioctx: determines which RADOS pool is read
        :param mode_filter: list images in this image mirror mode
        :type ioctx: :class:`rados.Ioctx`
        :returns: :class:`MirrorImageInfoIterator`
        """
        return MirrorImageInfoIterator(ioctx, mode_filter)

    # 按键读取池级元数据，键缺失遵循 Python 映射约定。
    def pool_metadata_get(self, ioctx, key):
        """
        Get pool metadata for the given key.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: metadata key
        :type key: str
        :returns: str - metadata value
        """
        key = cstr(key, 'key')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = key
            size_t size = 4096
            char *value = NULL
            int ret
        try:
            # 从四千零九十六字节开始，容量不足时按需重读。
            while True:
                value = <char *>realloc_chk(value, size)
                with nogil:
                    # 返回码表示读取状态，值写入调用方提供的缓冲。
                    ret = rbd_pool_metadata_get(_ioctx, _key, value, &size)
                if ret != -errno.ERANGE:
                    break
            # 将键不存在与其他池访问错误区分开。
            if ret == -errno.ENOENT:
                raise KeyError('no metadata %s' % (key))
            if ret != 0:
                raise make_ex(ret, 'error getting metadata %s' % (key))
            return decode_cstr(value)
        finally:
            # 读取失败或解码失败均释放临时值缓冲。
            free(value)

    # 把文本键值写到当前池的元数据中。
    def pool_metadata_set(self, ioctx, key, value):
        """
        Set pool metadata for the given key.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: metadata key
        :type key: str
        :param value: metadata value
        :type value: str
        """
        key = cstr(key, 'key')
        value = cstr(value, 'value')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = key
            char *_value = value
        with nogil:
            # 键与值均已编码，原生调用结束前保留两者。
            ret = rbd_pool_metadata_set(_ioctx, _key, _value)

        if ret != 0:
            raise make_ex(ret, 'error setting metadata %s' % (key))

    # 删除池级元数据中的指定键。
    def pool_metadata_remove(self, ioctx, key):
        """
        Remove pool metadata for the given key.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: metadata key
        :type key: str
        :returns: str - metadata value
        """
        key = cstr(key, 'key')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = key
        with nogil:
            # 删除范围由池上下文和完整键名确定。
            ret = rbd_pool_metadata_remove(_ioctx, _key)

        # 不存在的键按 KeyError 报告，不静默视作删除成功。
        if ret == -errno.ENOENT:
            raise KeyError('no metadata %s' % (key))
        if ret != 0:
            raise make_ex(ret, 'error removing metadata %s' % (key))

    # 按键分页读取池元数据，避免一次分配整个集合。
    def pool_metadata_list(self, ioctx):
        """
        List pool metadata.

        :returns: :class:`PoolMetadataIterator`
        """
        return PoolMetadataIterator(ioctx)

    # 获取带来源信息的池配置列表。
    def config_list(self, ioctx):
        """
        List pool-level config overrides.

        :returns: :class:`ConfigPoolIterator`
        """
        return ConfigPoolIterator(ioctx)

    # 仅读取池中显式保存的配置覆盖项。
    def config_get(self, ioctx, key):
        """
        Get a pool-level configuration override.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: key
        :type key: str
        :returns: str - value
        """
        # 给配置键加约定前缀，使其进入池元数据的配置键空间。
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = conf_key
            size_t size = 4096
            char *value = NULL
            int ret
        try:
            # 每次按底层返回的容量重建值缓冲。
            while True:
                value = <char *>realloc_chk(value, size)
                with nogil:
                    # 通过池元数据接口取出带前缀的配置值。
                    ret = rbd_pool_metadata_get(_ioctx, _key, value, &size)
                if ret != -errno.ERANGE:
                    break
            # 没有池级覆盖时抛出键异常，此处不回退到基础配置。
            if ret == -errno.ENOENT:
                raise KeyError('no config %s for pool %s' % (key, ioctx.get_pool_name()))
            if ret != 0:
                raise make_ex(ret, 'error getting config %s for pool %s' %
                             (key, ioctx.get_pool_name()))
            return decode_cstr(value)
        finally:
            # 离开查询时释放可变长的配置值缓冲。
            free(value)

    # 设置当前池的配置覆盖值。
    def config_set(self, ioctx, key, value):
        """
        Get a pool-level configuration override.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: key
        :type key: str
        :param value: value
        :type value: str
        """
        # 写入时使用与查询相同的前缀，调用者只传配置名。
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        value = cstr(value, 'value')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = conf_key
            char *_value = value
        with nogil:
            # 以元数据键值形式保存池级设置。
            ret = rbd_pool_metadata_set(_ioctx, _key, _value)

        if ret != 0:
            raise make_ex(ret, 'error setting config %s for pool %s' %
                          (key, ioctx.get_pool_name()))

    # 撤销指定池级覆盖，保留其他层级的配置。
    def config_remove(self, ioctx, key):
        """
        Remove a pool-level configuration override.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :param key: key
        :type key: str
        :returns: str - value
        """
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_key = conf_key
        with nogil:
            # 只删除带配置前缀的元数据键。
            ret = rbd_pool_metadata_remove(_ioctx, _key)

        # 没有对应覆盖项时向调用者报告键缺失。
        if ret == -errno.ENOENT:
            raise KeyError('no config %s for pool %s' %
                           (key, ioctx.get_pool_name()))
        if ret != 0:
            raise make_ex(ret, 'error removing config %s for pool %s' %
                          (key, ioctx.get_pool_name()))

    # 在当前池创建命名镜像组。
    def group_create(self, ioctx, name):
        """
        Create a group.

        :param ioctx: determines which RADOS pool is used
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the group
        :type name: str
        :raises: :class:`ObjectExists`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        name = cstr(name, 'name')
        cdef:
            char *_name = name
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
        with nogil:
            # 组名冲突按组接口的异常映射报告。
            ret = rbd_group_create(_ioctx, _name)
        if ret != 0:
            raise make_ex(ret, 'error creating group %s' % name, group_errno_to_exception)

    # 请求移除组记录，区别于删除成员镜像。
    def group_remove(self, ioctx, name):
        """
        Delete an RBD group. This may take a long time, since it does
        not return until every image in the group has been removed
        from the group.

        :param ioctx: determines which RADOS pool the group is in
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the group to remove
        :type name: str
        :raises: :class:`ObjectNotFound`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_name = name
        with nogil:
            # 将组存在性及移除条件交给原生接口检查。
            ret = rbd_group_remove(_ioctx, _name)
        if ret != 0:
            raise make_ex(ret, 'error removing group', group_errno_to_exception)

    # 将池中的组名列表转换为 Python 文本序列。
    def group_list(self, ioctx):
        """
        List groups.

        :param ioctx: determines which RADOS pool is read
        :type ioctx: :class:`rados.Ioctx`
        :returns: list -- a list of groups names
        :raises: :class:`FunctionNotSupported`
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            size_t size = 512
            char *c_names = NULL
        try:
            # 每轮按最新容量为整批组名分配空间。
            while True:
                c_names = <char *>realloc_chk(c_names, size)
                with nogil:
                    # 组名共享一块缓冲，底层回填所需字节数。
                    ret = rbd_group_list(_ioctx, c_names, &size)
                if ret >= 0:
                    break
                # 非容量错误立即停止，避免反复查询相同失败。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing groups', group_errno_to_exception)
            # 只拆分实际返回的字节，忽略空分隔项。
            return [decode_cstr(name) for name in c_names[:ret].split(b'\0')
                    if name]
        finally:
            # 释放整批名称共用的存储。
            free(c_names)

    # 在池内修改组名，源和目标共享同一上下文。
    def group_rename(self, ioctx, src, dest):
        """
        Rename an RBD group.

        :param ioctx: determines which RADOS pool the group is in
        :type ioctx: :class:`rados.Ioctx`
        :param src: the current name of the group
        :type src: str
        :param dest: the new name of the group
        :type dest: str
        :raises: :class:`ObjectExists`
        :raises: :class:`ObjectNotFound`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        src = cstr(src, 'src')
        dest = cstr(dest, 'dest')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_src = src
            char *_dest = dest
        with nogil:
            # 交由原生组接口检查源组和目标名称冲突。
            ret = rbd_group_rename(_ioctx, _src, _dest)
        if ret != 0:
            raise make_ex(ret, 'error renaming group')

    # 在指定池内创建独立的镜像命名空间。
    def namespace_create(self, ioctx, name):
        """
        Create an RBD namespace within a pool

        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :param name: namespace name
        :type name: str
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            const char *_name = name
        with nogil:
            # 使用池上下文定位创建范围，名称作为独立参数传入。
            ret = rbd_namespace_create(_ioctx, _name)
        if ret != 0:
            raise make_ex(ret, 'error creating namespace')

    # 请求删除池中的指定命名空间。
    def namespace_remove(self, ioctx, name):
        """
        Remove an RBD namespace from a pool

        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :param name: namespace name
        :type name: str
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            const char *_name = name
        with nogil:
            # 原生删除被拒绝时保留错误码供调用者判断。
            ret = rbd_namespace_remove(_ioctx, _name)
        if ret != 0:
            raise make_ex(ret, 'error removing namespace')

    # 区分命名空间不存在与查询本身失败。
    def namespace_exists(self, ioctx, name):
        """
        Verifies if a namespace exists within a pool

        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :param name: namespace name
        :type name: str
        :returns: bool - true if namespace exists
        """
        name = cstr(name, 'name')
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            const char *_name = name
            libcpp.bool _exists = False
        with nogil:
            # 布尔输出表示是否存在，返回码只表示查询状态。
            ret = rbd_namespace_exists(_ioctx, _name, &_exists)
        # 失败时不能把初始假值当成不存在。
        if ret != 0:
            raise make_ex(ret, 'error verifying namespace')
        return _exists

    # 取回池内命名空间列表并拆成单独名称。
    def namespace_list(self, ioctx):
        """
        List all namespaces within a pool

        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :returns: list - collection of namespace names
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            char *_names = NULL
            size_t _size = 512
        try:
            # 列表增长时依据最新回填长度重新分配。
            while True:
                _names = <char *>realloc_chk(_names, _size)
                with nogil:
                    # 以字节容量约束整组名称的写入。
                    ret = rbd_namespace_list(_ioctx, _names, &_size)
                if ret >= 0:
                    break
                # 非空间错误不再重试。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing namespaces')
            # 使用回填长度截取结果，过滤分隔符产生的空字符串。
            return [decode_cstr(name) for name in _names[:_size].split(b'\0')
                    if name]
        finally:
            # 转换结束或中途失败均释放名称数组。
            free(_names)

    # 为池初始化 RBD 所需状态。
    def pool_init(self, ioctx, force):
        """
        Initialize an RBD pool
        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :param force: force init
        :type force: bool
        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            bint _force = force
        with nogil:
            # 是否强制初始化由调用方显式指定。
            ret = rbd_pool_init(_ioctx, _force)
        if ret != 0:
            raise make_ex(ret, 'error initializing pool')

    def pool_stats_get(self, ioctx):
        """
        Return RBD pool stats

        :param ioctx: determines which RADOS pool
        :type ioctx: :class:`rados.Ioctx`
        :returns: dict - contains the following keys:

            * ``image_count`` (int) - image count

            * ``image_provisioned_bytes`` (int) - image total HEAD provisioned bytes

            * ``image_max_provisioned_bytes`` (int) - image total max provisioned bytes

            * ``image_snap_count`` (int) - image snap count

            * ``trash_count`` (int) - trash image count

            * ``trash_provisioned_bytes`` (int) - trash total HEAD provisioned bytes

            * ``trash_max_provisioned_bytes`` (int) - trash total max provisioned bytes

            * ``trash_snap_count`` (int) - trash snap count

        """
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            uint64_t _image_count = 0
            uint64_t _image_provisioned_bytes = 0
            uint64_t _image_max_provisioned_bytes = 0
            uint64_t _image_snap_count = 0
            uint64_t _trash_count = 0
            uint64_t _trash_provisioned_bytes = 0
            uint64_t _trash_max_provisioned_bytes = 0
            uint64_t _trash_snap_count = 0
            rbd_pool_stats_t _stats

        rbd_pool_stats_create(&_stats)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_IMAGES,
                                         &_image_count)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES,
                                         &_image_provisioned_bytes)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES,
                                         &_image_max_provisioned_bytes)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS,
                                         &_image_snap_count)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_TRASH_IMAGES,
                                         &_trash_count)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES,
                                         &_trash_provisioned_bytes)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES,
                                         &_trash_max_provisioned_bytes)
        rbd_pool_stats_option_add_uint64(_stats, RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS,
                                         &_trash_snap_count)
        try:
            with nogil:
                ret = rbd_pool_stats_get(_ioctx, _stats)
            if ret != 0:
                raise make_ex(ret, 'error retrieving pool stats')
        else:
            return {'image_count': _image_count,
                    'image_provisioned_bytes': _image_provisioned_bytes,
                    'image_max_provisioned_bytes': _image_max_provisioned_bytes,
                    'image_snap_count': _image_snap_count,
                    'trash_count': _trash_count,
                    'trash_provisioned_bytes': _trash_provisioned_bytes,
                    'trash_max_provisioned_bytes': _trash_max_provisioned_bytes,
                    'trash_snap_count': _trash_snap_count}
        finally:
            rbd_pool_stats_destroy(_stats)

    # 将特性位掩码转换为 librbd 认可的名称串。
    def features_to_string(self, features):
        """
        Convert features bitmask to str.

        :param features: feature bitmask
        :type features: int
        :returns: str - the features str of the image
        :raises: :class:`InvalidArgument`
        """
        cdef:
            # 初值让首次调用与后续容量不足时走同一个分配入口。
            int ret = -errno.ERANGE
            uint64_t _features = features
            size_t size = 1024
            char *str_features = NULL
        try:
            # 仅在底层要求更长的字符串缓冲时继续尝试。
            while ret == -errno.ERANGE:
                str_features =  <char *>realloc_chk(str_features, size)
                with nogil:
                    # 原生库负责解释位组合并回填需要的字节数。
                    ret = rbd_features_to_string(_features, str_features, &size)

            # 未能转换时不解码缓冲里的部分名称。
            if ret != 0:
                raise make_ex(ret, 'error converting features bitmask to str')
            return decode_cstr(str_features)
        finally:
            # Python 文本不再依赖这块临时存储。
            free(str_features)

    # 将特性名称串解析为可供创建和修改接口使用的位掩码。
    def features_from_string(self, str_features):
        """
        Get features bitmask from str, if str_features is empty, it will return
        RBD_FEATURES_DEFAULT.

        :param str_features: feature str
        :type str_features: str
        :returns: int - the features bitmask of the image
        :raises: :class:`InvalidArgument`
        """
        str_features = cstr(str_features, 'str_features')
        cdef:
            const char *_str_features = str_features
            uint64_t features
        with nogil:
            # 掩码通过输出参数返回，未知名称等解析失败另查返回码。
            ret = rbd_features_from_string(_str_features, &features)
        if ret != 0:
            raise make_ex(ret, 'error getting features bitmask from str')
        return features

    # 异步打开镜像，调用者通过完成对象和回调取得结果。
    def aio_open_image(self, oncomplete, ioctx, name=None, snapshot=None,
                       read_only=False, image_id=None):
        """
        Asynchronously open the image at the given snapshot.
        Specify either name or id, otherwise :class:`InvalidArgument` is raised.

        oncomplete will be called with the created Image object as
        well as the completion:

        oncomplete(completion, image)

        If a snapshot is specified, the image will be read-only, unless
        :func:`Image.set_snap` is called later.

        If read-only mode is used, metadata for the :class:`Image`
        object (such as which snapshots exist) may become obsolete. See
        the C api for more details.

        To clean up from opening the image, :func:`Image.close` or
        :func:`Image.aio_close` should be called.

        :param oncomplete: what to do when open is complete
        :type oncomplete: completion
        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image
        :type name: str
        :param snapshot: which snapshot to read from
        :type snapshot: str
        :param read_only: whether to open the image in read-only mode
        :type read_only: bool
        :param image_id: the id of the image
        :type image_id: str
        :returns: :class:`Completion` - the completion object
        """

        # 构造函数按回调真值分流，传入 None 会同步打开且没有暂存的完成对象。
        image = Image(ioctx, name, snapshot, read_only, image_id, oncomplete)
        # 取走暂存的完成对象并解除镜像对它的反向引用。
        comp, image._open_completion = image._open_completion, None
        return comp

# 一次取得池的复制对端列表，迭代期间保留原生记录。
cdef class MirrorPeerIterator(object):
    """
    Iterator over mirror peer info for a pool.

    Yields a dictionary containing information about a peer.

    Keys are:

    * ``uuid`` (str) - uuid of the peer

    * ``direction`` (int) - direction enum

    * ``site_name`` (str) - cluster name of the peer

    * ``mirror_uuid`` (str) - mirror uuid of the peer

    * ``client_name`` (str) - client name of the peer
    """

    cdef:
        # 数组由绑定分配，各记录内的字符串由 librbd 填充。
        rbd_mirror_peer_site_t *peers
        # 调用前表示可容纳的对端数，成功后表示有效记录数。
        int num_peers

    # 先为十个对端预留空间，按实际需要扩大。
    def __init__(self, ioctx):
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
        self.peers = NULL
        self.num_peers = 10
        # 容量不足时使用上次调用回填的条目数再次申请。
        while True:
            self.peers = <rbd_mirror_peer_site_t *>realloc_chk(
                self.peers, self.num_peers * sizeof(rbd_mirror_peer_site_t))
            with nogil:
                # 同一计数指针供底层读取容量和回填实际数量。
                ret = rbd_mirror_peer_site_list(_ioctx, self.peers,
                                                &self.num_peers)
            if ret < 0:
                # 列表过大时保留新容量，其他失败则清零有效条目数。
                if ret == -errno.ERANGE:
                    continue
                self.num_peers = 0
                raise make_ex(ret, 'error listing peers')
            break

    # 逐条复制对端标识、方向和连接信息。
    def __iter__(self):
        for i in range(self.num_peers):
            yield {
                'uuid'         : decode_cstr(self.peers[i].uuid),
                'direction'    : int(self.peers[i].direction),
                'site_name'    : decode_cstr(self.peers[i].site_name),
                # 兼容旧接口，集群名字段沿用站点名称。
                'cluster_name' : decode_cstr(self.peers[i].site_name),
                'mirror_uuid'  : decode_cstr(self.peers[i].mirror_uuid),
                'client_name'  : decode_cstr(self.peers[i].client_name),
                }

    # 先清理记录内的字符串，再释放数组本身。
    def __dealloc__(self):
        if self.peers:
            rbd_mirror_peer_site_list_cleanup(self.peers, self.num_peers)
            free(self.peers)

# 按镜像编号分页读取各复制站点的状态。
cdef class MirrorImageStatusIterator(object):
    """
    Iterator over mirror image status for a pool.

    Yields a dictionary containing mirror status of an image.

    Keys are:

        * ``name`` (str) - mirror image name

        * ``id`` (str) - mirror image id

        * ``info`` (dict) - mirror image info

        * ``state`` (int) - status mirror state

        * ``description`` (str) - status description

        * ``last_update`` (datetime) - last status update time

        * ``up`` (bool) - is mirroring agent up

        * ``remote_statuses`` (array) -

        *   ``mirror uuid`` (str) - remote mirror uuid

        *   ``state`` (int) - status mirror state

        *   ``description`` (str) - status description

        *   ``last_update`` (datetime) - last status update time

        *   ``up`` (bool) - is mirroring agent up
    """

    cdef:
        # 跨页复用借来的池句柄。
        rados_ioctx_t ioctx
        # 单页上限按镜像数计算。
        size_t max_read
        # 独立保存上一页末尾编号，换页释放记录后仍可使用。
        char *last_read
        # 镜像编号与全局状态数组按下标对应。
        char **image_ids
        # 结构中预留站点指针，实际遍历使用当前记录内的站点数组。
        rbd_mirror_image_site_status_t *s_status
        # 每条全局状态还拥有本地和远端的站点状态。
        rbd_mirror_image_global_status_t *images
        # 当前页有效镜像数也限定清理范围。
        size_t size

    # 从空游标开始，为编号和全局状态各分配一页。
    def __init__(self, ioctx):
        self.ioctx = convert_ioctx(ioctx)
        self.max_read = 1024
        self.last_read = strdup("")
        self.image_ids = <char **>realloc_chk(NULL,
            sizeof(char *) * self.max_read)
        self.images = <rbd_mirror_image_global_status_t *>realloc_chk(NULL,
            sizeof(rbd_mirror_image_global_status_t) * self.max_read)
        self.size = 0
        # 构造时即读取首批，使首次查询失败直接可见。
        self.get_next_chunk()


    # 把每个镜像的本地状态和远端状态整理为一条记录。
    def __iter__(self):
        # 空页结束遍历，非空页只访问实际返回的下标。
        while self.size > 0:
            for i in range(self.size):
                # 每处理一个新镜像都要清空上一镜像的站点集合。
                local_status = None
                site_statuses = []

                # 站点数量取自当前镜像，独立于本页镜像数。
                for x in range(self.images[i].site_statuses_count):
                    s_status = &self.images[i].site_statuses[x]
                    site_status = {
                        'state'       : s_status.state,
                        'description' : decode_cstr(s_status.description),
                        'last_update' : datetime.fromtimestamp(s_status.last_update,
                                                               tz=timezone.utc),
                        'up'          : s_status.up,
                        }
                    mirror_uuid = decode_cstr(s_status.mirror_uuid)
                    # 空复制标识代表本地站点，其余站点保留标识供区分。
                    if mirror_uuid == '':
                        local_status = site_status
                    else:
                        site_status['mirror_uuid'] = mirror_uuid
                        site_statuses.append(site_status)

                status = {
                    'name'        : decode_cstr(self.images[i].name),
                    'id'          : decode_cstr(self.image_ids[i]),
                    'info'        : {
                        'global_id' : decode_cstr(self.images[i].info.global_id),
                        'state'     : self.images[i].info.state,
                        # primary isn't added here because it is unknown (always
                        # false, see XXX in Mirror::image_global_status_list())
                        },
                    'remote_statuses': site_statuses,
                    }
                # 本地状态缺失时仅保留镜像信息和远端列表。
                if local_status:
                    status.update(local_status)
                yield status
            # 短页即末页，满页才继续用末尾编号查询。
            if self.size < self.max_read:
                break
            self.get_next_chunk()

    # 即使调用者提前停止迭代，也要释放当前页内嵌数据。
    def __dealloc__(self):
        rbd_mirror_image_global_status_list_cleanup(self.image_ids, self.images,
                                                    self.size)
        # 游标和两块外层数组均由迭代器独立分配。
        if self.last_read:
            free(self.last_read)
        if self.image_ids:
            free(self.image_ids)
        if self.images:
            free(self.images)

    # 回收旧页内容后在原数组上读取下一批状态。
    def get_next_chunk(self):
        # 只有已有记录时才清理，随后重置有效数量。
        if self.size > 0:
            rbd_mirror_image_global_status_list_cleanup(self.image_ids,
                                                        self.images,
                                                        self.size)
            self.size = 0
        with nogil:
            # 查询起点取自独立游标，两个数组由同一条目数限定。
            ret = rbd_mirror_image_global_status_list(self.ioctx,
                                                      self.last_read,
                                                      self.max_read,
                                                      self.image_ids,
                                                      self.images, &self.size)
        # 失败时不能用未完成的结果推进游标。
        if ret < 0:
            raise make_ex(ret, 'error listing mirror images status')
        # 复制末条编号，避免下一页清理时游标指向已释放的记录。
        if self.size > 0:
            last_read = cstr(self.image_ids[self.size - 1], 'last_read')
            free(self.last_read)
            self.last_read = strdup(last_read)
        else:
            # 空页没有末条记录，把游标恢复为空串。
            free(self.last_read)
            self.last_read = strdup("")

# 将镜像编号与负责复制的实例编号按页配对。
cdef class MirrorImageInstanceIdIterator(object):
    """
    Iterator over mirror image instance id for a pool.

    Yields ``(image_id, instance_id)`` tuple.
    """

    cdef:
        # 保存后续翻页所需的原生池上下文。
        rados_ioctx_t ioctx
        # 两列数组共用同一个页容量。
        size_t max_read
        # 续查依据镜像编号，实例编号不参与排序定位。
        char *last_read
        # 每个位置存放镜像标识字符串。
        char **image_ids
        # 同一位置存放该镜像对应的实例标识。
        char **instance_ids
        # 用实际条目数限定迭代和清理。
        size_t size

    # 为两列分别预留一千零二十四个指针并读取首页。
    def __init__(self, ioctx):
        self.ioctx = convert_ioctx(ioctx)
        self.max_read = 1024
        self.last_read = strdup("")
        self.image_ids = <char **>realloc_chk(NULL,
            sizeof(char *) * self.max_read)
        self.instance_ids = <char **>realloc_chk(NULL,
            sizeof(char *) * self.max_read)
        self.size = 0
        # 初始化时使用空起点，允许直接得到空列表。
        self.get_next_chunk()

    # 每轮从同一位置解码两个编号。
    def __iter__(self):
        while self.size > 0:
            for i in range(self.size):
                yield (decode_cstr(self.image_ids[i]),
                       decode_cstr(self.instance_ids[i]))
            # 返回数未达到上限时不再发起额外查询。
            if self.size < self.max_read:
                break
            self.get_next_chunk()

    # 对应清理接口释放两列的字符串，外层指针数组另行释放。
    def __dealloc__(self):
        rbd_mirror_image_instance_id_list_cleanup(self.image_ids,
                                                  self.instance_ids, self.size)
        if self.last_read:
            free(self.last_read)
        if self.image_ids:
            free(self.image_ids)
        if self.instance_ids:
            free(self.instance_ids)

    # 复用页容量向后查找实例映射。
    def get_next_chunk(self):
        # 释放上批字符串并清零，防止失败后再次按旧数量清理。
        if self.size > 0:
            rbd_mirror_image_instance_id_list_cleanup(self.image_ids,
                                                      self.instance_ids,
                                                      self.size)
            self.size = 0
        with nogil:
            # 传入上一页最后的镜像编号，返回两列和共同长度。
            ret = rbd_mirror_image_instance_id_list(self.ioctx, self.last_read,
                                                    self.max_read,
                                                    self.image_ids,
                                                    self.instance_ids,
                                                    &self.size)
        # 原生查询失败时不产出残缺的映射。
        if ret < 0:
            raise make_ex(ret, 'error listing mirror images instance ids')
        # 非空页复制最后一个镜像编号作为后续起点。
        if self.size > 0:
            last_read = cstr(self.image_ids[self.size - 1], 'last_read')
            free(self.last_read)
            self.last_read = strdup(last_read)
        else:
            # 空结果重置游标，无需访问末元素。
            free(self.last_read)
            self.last_read = strdup("")

# 分页返回镜像复制模式、全局标识、状态及主从角色。
cdef class MirrorImageInfoIterator(object):
    """
    Iterator over mirror image info for a pool.

    Yields ``(image_id, info)`` tuple.
    """

    cdef:
        # 所有页使用同一池上下文进行查询。
        rados_ioctx_t ioctx
        # 保存筛选枚举本身，使地址在整个迭代期间稳定。
        rbd_mirror_image_mode_t mode_filter
        # 空指针代表不筛选，零值枚举仍可作为有效条件。
        rbd_mirror_image_mode_t *mode_filter_ptr
        # 页容量以镜像为单位，三列使用相同上限。
        size_t max_read
        # 末条镜像编号跨页独立保存。
        char *last_read
        # 本地编号是每一项的外层键。
        char **image_ids
        # 复制信息数组中的全局编号与本地编号用途不同。
        rbd_mirror_image_info_t *info_entries
        # 每个镜像的实际模式单独回填。
        rbd_mirror_image_mode_t *mode_entries
        # 记录本轮返回的有效行数。
        size_t size

    # 先固定筛选条件，再分配三列并读取首批。
    def __init__(self, ioctx, mode_filter):
        self.ioctx = convert_ioctx(ioctx)
        # 显式传入模式时让查询指针指向成员，避免借用局部变量。
        if mode_filter is not None:
            self.mode_filter = mode_filter
            self.mode_filter_ptr = &self.mode_filter
        else:
            # 未指定模式时允许底层返回所有模式。
            self.mode_filter_ptr = NULL
        self.max_read = 1024
        self.last_read = strdup("")
        self.image_ids = <char **>realloc_chk(NULL,
            sizeof(char *) * self.max_read)
        self.info_entries = <rbd_mirror_image_info_t *>realloc_chk(NULL,
            sizeof(rbd_mirror_image_info_t) * self.max_read)
        self.mode_entries = <rbd_mirror_image_mode_t *>realloc_chk(NULL,
            sizeof(rbd_mirror_image_mode_t) * self.max_read)
        self.size = 0
        # 首次读取和翻页共享同一套查询及错误检查。
        self.get_next_chunk()

    # 按共同下标合并本地编号、模式和复制信息。
    def __iter__(self):
        while self.size > 0:
            for i in range(self.size):
                yield (decode_cstr(self.image_ids[i]),
                       {
                           'mode'      : int(self.mode_entries[i]),
                           'global_id' : decode_cstr(self.info_entries[i].global_id),
                           'state'     : int(self.info_entries[i].state),
                           'primary'   : self.info_entries[i].primary,
                       })
            # 仅在装满整页时继续读取后续镜像。
            if self.size < self.max_read:
                break
            self.get_next_chunk()

    # 清理编号及信息中的动态字段，再分别释放各列和游标。
    def __dealloc__(self):
        rbd_mirror_image_info_list_cleanup(self.image_ids, self.info_entries,
                                           self.size)
        if self.last_read:
            free(self.last_read)
        if self.image_ids:
            free(self.image_ids)
        if self.info_entries:
            free(self.info_entries)
        # 模式列只含枚举，直接释放数组即可。
        if self.mode_entries:
            free(self.mode_entries)

    # 保留固定的模式筛选条件，用镜像编号推进分页。
    def get_next_chunk(self):
        # 复用外层数组前先释放上一页的动态内容。
        if self.size > 0:
            rbd_mirror_image_info_list_cleanup(self.image_ids,
                                               self.info_entries, self.size)
            self.size = 0
        with nogil:
            # 将筛选指针和起始编号一起传入，三列对应同一批镜像。
            ret = rbd_mirror_image_info_list(self.ioctx, self.mode_filter_ptr,
                                             self.last_read, self.max_read,
                                             self.image_ids, self.mode_entries,
                                             self.info_entries, &self.size)
        # 查询出错直接结束，不能把错误解释为筛选结果为空。
        if ret < 0:
            raise make_ex(ret, 'error listing mirror image info')
        # 保存末项的独立副本，以便下一次先清理再查询。
        if self.size > 0:
            last_read = cstr(self.image_ids[self.size - 1], 'last_read')
            free(self.last_read)
            self.last_read = strdup(last_read)
        else:
            # 没有返回记录时释放旧游标并复位。
            free(self.last_read)
            self.last_read = strdup("")

# 以元数据键为游标分页列举池级键值对。
cdef class PoolMetadataIterator(object):
    """
    Iterator over pool metadata list.

    Yields ``(key, value)`` tuple.

    * ``key`` (str) - metadata key
    * ``value`` (str) - metadata value
    """

    cdef:
        # 记录跨页调用需要的池句柄，未在此复制池连接。
        rados_ioctx_t ioctx
        # 保存最后一个键的独立副本。
        char *last_read
        # 每页限制的是键值对数，缓冲容量另按字节管理。
        uint64_t max_read
        # 缓存已解码的一页，允许在返回前释放原生缓冲。
        object next_chunk

    # 从空键开始，每次最多请求三十二项。
    def __init__(self, ioctx):
        self.ioctx = convert_ioctx(ioctx)
        self.last_read = strdup("")
        self.max_read = 32
        self.get_next_chunk()

    # 逐项交付当前页，消费完满页才取下一页。
    def __iter__(self):
        while len(self.next_chunk) > 0:
            for pair in self.next_chunk:
                yield pair
            # 配对后的条目数不足上限时结束迭代。
            if len(self.next_chunk) < self.max_read:
                break
            self.get_next_chunk()

    # 页数据由 Python 持有，只需手工释放游标。
    def __dealloc__(self):
        if self.last_read:
            free(self.last_read)

    # 在同一个起点反复扩容，取齐一页后才移动游标。
    def get_next_chunk(self):
        cdef:
            # 键和值的总字节数可能不同，分别维护指针和容量。
            char *c_keys = NULL
            size_t keys_size = 4096
            char *c_vals = NULL
            size_t vals_size = 4096
        try:
            # 若任一列过长，下一轮使用回填的两列大小。
            while True:
                c_keys = <char *>realloc_chk(c_keys, keys_size)
                c_vals = <char *>realloc_chk(c_vals, vals_size)
                with nogil:
                    # 同时传入起始键、条数上限和两块缓冲的容量地址。
                    ret = rbd_pool_metadata_list(self.ioctx, self.last_read,
                                                 self.max_read, c_keys,
                                                 &keys_size, c_vals, &vals_size)
                if ret >= 0:
                    break
                # 非容量错误不能通过重新分配解决。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing metadata')
            # 两列各自过滤空串，空值也会被滤掉并可能影响后续配对。
            keys = [decode_cstr(key) for key in
                        c_keys[:keys_size].split(b'\0') if key]
            vals = [decode_cstr(val) for val in
                        c_vals[:vals_size].split(b'\0') if val]
            # 有键时才以最后一个键更新下一页起点。
            if len(keys) > 0:
                last_read = cstr(keys[-1], 'last_read')
                free(self.last_read)
                self.last_read = strdup(last_read)
            # 按位置组合两列，较短列决定实际生成的条目数。
            self.next_chunk = list(zip(keys, vals))
        finally:
            # 完成解码或任一步失败后都释放两列原始字节。
            free(c_keys)
            free(c_vals)

# 一次获取池可见的配置值及各自来源。
cdef class ConfigPoolIterator(object):
    """
    Iterator over pool-level overrides for a pool.

    Yields a dictionary containing information about an override.

    Keys are:

    * ``name`` (str) - override name

    * ``value`` (str) - override value

    * ``source`` (str) - override source
    """

    cdef:
        # 保存底层填充的配置记录，供后续按需解码。
        rbd_config_option_t *options
        # 调用前是数组容量，成功后为可访问的选项数。
        int num_options

    # 从三十二项开始尝试取回完整配置。
    def __init__(self, ioctx):
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
        self.options = NULL
        self.num_options = 32
        # 重新分配时按选项结构大小把条数换算为字节。
        while True:
            self.options = <rbd_config_option_t *>realloc_chk(
                self.options, self.num_options * sizeof(rbd_config_option_t))
            with nogil:
                # 池配置查询同时返回实际所需的选项个数。
                ret = rbd_config_pool_list(_ioctx, self.options, &self.num_options)
            if ret < 0:
                # 仅容量不足可重试，其他错误先清零以免清理无效条目。
                if ret == -errno.ERANGE:
                    continue
                self.num_options = 0
                raise make_ex(ret, 'error listing config options')
            break

    # 逐项输出配置名、文本值和来源枚举。
    def __iter__(self):
        for i in range(self.num_options):
            yield {
                'name'   : decode_cstr(self.options[i].name),
                'value'  : decode_cstr(self.options[i].value),
                'source' : self.options[i].source,
                }

    # 由池配置专用接口释放各项内容，再释放外层存储。
    def __dealloc__(self):
        if self.options:
            rbd_config_pool_list_cleanup(self.options, self.num_options)
            free(self.options)

# 差异遍历回到 Python 时取得解释器锁，用特殊负值传递异常。
cdef int diff_iterate_cb(uint64_t offset, size_t length, int write, void *cb) \
    except? -9000 with gil:
    # Make sure that if we wound up with an exception from a previous callback,
    # we stop calling back (just in case librbd ever fails to bail out on the
    # first negative return, as older versions did)
    # 已有异常待传播时停止回调，避免后续通知覆盖最初错误。
    if exc.PyErr_Occurred():
        return -9000
    # 偏移和长度按字节传递，布尔值区分有数据与已丢弃区间。
    ret = (<object>cb)(offset, length, bool(write))
    # 用户未返回值时按继续遍历处理，否则透传返回码。
    if ret is None:
        return 0
    return ret

# 用池上下文和组名定位组，成员镜像可另有自己的池上下文。
cdef class Group(object):
    """
    This class represents an RBD group. It is used to interact with
    snapshots and images members.
    """

    # 持有编码后的组名，使借用的字符指针保持有效。
    cdef object name
    # 原生组接口直接读取该名称地址。
    cdef char *_name
    # 此字段可保存 Python 池对象，下方构造函数只赋值给原生句柄。
    cdef object ioctx

    # 借用传入的池句柄，后续组操作依赖其仍然有效。
    cdef rados_ioctx_t _ioctx

    # 构造时只保存标识，组是否存在要到调用底层时才检查。
    def __init__(self, ioctx, name):
        name = cstr(name, 'name')
        self.name = name

        self._ioctx = convert_ioctx(ioctx)
        self._name = name

    # 进入上下文直接复用当前组对象。
    def __enter__(self):
        return self

    # 组没有单独打开的镜像句柄，退出时让异常继续传播。
    def __exit__(self, type_, value, traceback):
        return False
    
    # 按名称查询组编号，允许底层要求更大的文本缓冲。
    def id(self):
        """
        Get group's id.

        :returns: str - group id
        """
        cdef:
            size_t size = 32
            char *id = NULL
        try:
            # 首次预留三十二字节，容量不足时沿用回填大小。
            while True:
                id = <char *>realloc_chk(id, size)
                with nogil:
                    # 同时传入池和组名，返回编号及所需长度。
                    ret = rbd_group_get_id(self._ioctx, self._name, id, &size)
                if ret >= 0:
                    break
                # 其他失败按组级异常类型报告。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error getting id for group %s' % self._name,
                                  group_errno_to_exception)
            return decode_cstr(id)
        finally:
            # 编号解码完成后释放原始空间。
            free(id)

    # 将另一池上下文指定的镜像加入当前组。
    def add_image(self, image_ioctx, image_name):
        """
        Add an image to a group.

        :param image_ioctx: determines which RADOS pool the image belongs to.
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image to add
        :type name: str

        :raises: :class:`ObjectNotFound`
        :raises: :class:`ObjectExists`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _image_ioctx = convert_ioctx(image_ioctx)
            char *_image_name = image_name
        with nogil:
            # 分别传递组与镜像的池和名称，建立成员关系。
            ret = rbd_group_image_add(self._ioctx, self._name, _image_ioctx, _image_name)
        if ret != 0:
            raise make_ex(ret, 'error adding image to group', group_errno_to_exception)

    # 从组中解除成员关系，保留镜像数据。
    def remove_image(self, image_ioctx, image_name):
        """
        Remove an image from a group.

        :param image_ioctx: determines which RADOS pool the image belongs to.
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image to remove
        :type name: str

        :raises: :class:`ObjectNotFound`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        image_name = cstr(image_name, 'image_name')
        cdef:
            rados_ioctx_t _image_ioctx = convert_ioctx(image_ioctx)
            char *_image_name = image_name
        with nogil:
            # 使用原组及成员的完整标识定位待解除的关联。
            ret = rbd_group_image_remove(self._ioctx, self._name, _image_ioctx, _image_name)
        if ret != 0:
            raise make_ex(ret, 'error removing image from group', group_errno_to_exception)


    # 列出成员及其关联状态，迭代器负责结果清理。
    def list_images(self):
        """
        Iterate over the images of a group.

        :returns: :class:`GroupImageIterator`
        """
        return GroupImageIterator(self)

    # 以组为单位创建快照并传递静默控制标志。
    def create_snap(self, snap_name, flags=0):
        """
        Create a snapshot for the group.

        :param snap_name: the name of the snapshot to create
        :param flags: create snapshot flags
        :type name: str

        :raises: :class:`ObjectNotFound`
        :raises: :class:`ObjectExists`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        snap_name = cstr(snap_name, 'snap_name')
        cdef:
            char *_snap_name = snap_name
            uint32_t _flags = flags
        with nogil:
            # 组快照名称和创建标志统一交给底层协调。
            ret = rbd_group_snap_create2(self._ioctx, self._name, _snap_name,
                                         _flags)
        if ret != 0:
            raise make_ex(ret, 'error creating group snapshot', group_errno_to_exception)

    # 删除组中指定名称的快照。
    def remove_snap(self, snap_name):
        """
        Remove a snapshot from the group.

        :param snap_name: the name of the snapshot to remove
        :type name: str

        :raises: :class:`ObjectNotFound`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """
        snap_name = cstr(snap_name, 'snap_name')
        cdef:
            char *_snap_name = snap_name
        with nogil:
            # 组和快照分别按名称定位，缺失时按组错误映射报告。
            ret = rbd_group_snap_remove(self._ioctx, self._name, _snap_name)
        if ret != 0:
            raise make_ex(ret, 'error removing group snapshot', group_errno_to_exception)

    # 读取组快照状态及其对应的各成员快照。
    def get_snap_info(self, snap_name):
        """
        Get information about a group snapshot.

        :param snap_name: the name of the snapshot to get
        :type name: str

        :raises: :class:`ObjectNotFound`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`

        :returns: dict - contains the following keys:

            * ``id`` (str) - ID of the group snapshot

            * ``name`` (str) - name of the group snapshot

            * ``state`` (int) - state of the group snapshot

            * ``namespace_type`` (int) - group snapshot namespace type

            * ``image_snap_name`` (str) - name of the image snapshots

            * ``image_snaps`` (list) - image snapshots that constitute the group snapshot.

              Each image snapshot is itself a dictionary with keys:

              * ``pool_id`` (int) - ID of the image's pool

              * ``snap_id`` (int) - ID of the image snapshot

              * ``image_name`` (str) - name of the image

        """
        snap_name = cstr(snap_name, 'snap_name')
        cdef:
            char *_snap_name = snap_name
            rbd_group_snap_info2_t group_snap

        with nogil:
            # 成功后输出结构才包含可遍历的成员数组。
            ret = rbd_group_snap_get_info(self._ioctx, self._name,
                                          _snap_name, &group_snap)
        if ret != 0:
            raise make_ex(ret, 'error showing a group snapshot',
                          group_errno_to_exception)
        image_snaps = []
        # 每个成员保留所属池、镜像名和自己的快照编号。
        for i in range(group_snap.image_snaps_count):
            image_snap = &group_snap.image_snaps[i]
            image_snaps.append(
                {
                    'pool_id': image_snap.pool_id,
                    'snap_id': image_snap.snap_id,
                    'image_name': decode_cstr(image_snap.image_name),
                }
            )
        # 把成员列表与组快照自身的编号、名称和状态组合。
        snap_info = {
            'id': decode_cstr(group_snap.id),
            'name': decode_cstr(group_snap.name),
            'state': group_snap.state,
            'namespace_type': group_snap.namespace_type,
            'image_snap_name': decode_cstr(group_snap.image_snap_name),
            'image_snaps': image_snaps
        }

        # 成员字符串均已复制，再释放嵌套的原生结果。
        rbd_group_snap_get_info_cleanup(&group_snap)

        return snap_info

    # 在同一组内更改快照名称。
    def rename_snap(self, old_snap_name, new_snap_name):
        """
        Rename group's snapshot.

        :raises: :class:`ObjectNotFound`
        :raises: :class:`ObjectExists`
        :raises: :class:`InvalidArgument`
        :raises: :class:`FunctionNotSupported`
        """

        old_snap_name = cstr(old_snap_name, 'old_snap_name')
        new_snap_name = cstr(new_snap_name, 'new_snap_name')
        cdef:
            char *_old_snap_name = old_snap_name
            char *_new_snap_name = new_snap_name
        with nogil:
            # 同时提交旧名与新名，避免客户端拆为删除和重建。
            ret = rbd_group_snap_rename(self._ioctx, self._name, _old_snap_name,
                                        _new_snap_name)
        if ret != 0:
            raise make_ex(ret, 'error renaming group snapshot',
                          group_errno_to_exception)

    # 获取组快照列表以及每个快照的成员映射。
    def list_snaps(self):
        """
        Iterate over the snapshots of a group.

        :returns: :class:`GroupSnapIterator`
        """
        return GroupSnapIterator(self)

    # 请求把组内镜像回滚到指定组快照。
    def rollback_to_snap(self, name):
        """
        Rollback group to snapshot.

        :param name: the group snapshot to rollback to
        :type name: str
        :raises: :class:`ObjectNotFound`
        :raises: :class:`IOError`
        """
        name = cstr(name, 'name')
        cdef char *_name = name
        with nogil:
            # 同步等待组回滚返回，绑定层不单独重试某个成员。
            ret = rbd_group_snap_rollback(self._ioctx, self._name, _name)
        if ret != 0:
            raise make_ex(ret, 'error rolling back group to snapshot', group_errno_to_exception)

# 为需要有效镜像句柄的方法统一增加入口检查。
def requires_not_closed(f):
    # 每次实际调用都重新查看关闭标志，避免复用已关闭对象。
    def wrapper(self, *args, **kwargs):
        # 检查只反映此刻的状态，随后释放解释器锁并不排斥并发关闭。
        self.require_not_closed()
        return f(self, *args, **kwargs)

    return wrapper

# 封装一个已打开或正在异步打开的镜像及其读写视图。
cdef class Image(object):
    """
    This class represents an RBD image. It is used to perform I/O on
    the image and interact with snapshots.

    **Note**: Any method of this class may raise :class:`ImageNotFound`
    if the image has been deleted.
    """
    # 原生打开接口回填的句柄，后续读写和关闭都使用它。
    cdef rbd_image_t image
    # 打开成功前和发起关闭后均为真，用于拒绝新的受保护调用。
    cdef bint closed
    # 保存名称供错误上下文使用，按编号打开时先暂存编号。
    cdef object name
    # 持有池对象，避免只留下借用的原生地址。
    cdef object ioctx
    # 预留的原生池句柄字段，构造过程实际使用同名局部变量。
    cdef rados_ioctx_t _ioctx
    # 异步打开时暂存完成对象，由 aio_open_image 取走。
    cdef Completion _open_completion

    # 校验镜像标识并按只读选项、标识类型及回调选择打开入口。
    def __init__(self, ioctx, name=None, snapshot=None,
                 read_only=False, image_id=None, _oncomplete=None):
        """
        Open the image at the given snapshot.
        Specify either name or id, otherwise :class:`InvalidArgument` is raised.

        If a snapshot is specified, the image will be read-only, unless
        :func:`Image.set_snap` is called later.

        If read-only mode is used, metadata for the :class:`Image`
        object (such as which snapshots exist) may become obsolete. See
        the C api for more details.

        To clean up from opening the image, :func:`Image.close` should
        be called.  For ease of use, this is done automatically when
        an :class:`Image` is used as a context manager (see :pep:`343`).

        :param ioctx: determines which RADOS pool the image is in
        :type ioctx: :class:`rados.Ioctx`
        :param name: the name of the image
        :type name: str
        :param snapshot: which snapshot to read from
        :type snapshot: str
        :param read_only: whether to open the image in read-only mode
        :type read_only: bool
        :param image_id: the id of the image
        :type image_id: str
        """
        # 进入无解释器锁区间前把可选标识和快照名编码为字节串。
        name = cstr(name, 'name', opt=True)
        image_id = cstr(image_id, 'image_id', opt=True)
        snapshot = cstr(snapshot, 'snapshot', opt=True)
        # 先标记不可用，后续校验或原生打开失败时析构无需关闭句柄。
        self.closed = True
        # 名称和编号同时给出会使查找入口不唯一。
        if name is not None and image_id is not None:
            raise InvalidArgument("only need to specify image name or image id")
        # 两者都缺失时无法定位镜像。
        elif name is None and image_id is None:
            raise InvalidArgument("image name or image id was not specified")
        # 按名称打开时可直接保存名称，按编号打开后再查询名称。
        elif name is not None:
            self.name = name
        else:
            self.name = image_id
        # Keep around a reference to the ioctx, so it won't get deleted
        # 让 Python 池对象至少与镜像包装对象同寿命。
        self.ioctx = ioctx
        cdef:
            rados_ioctx_t _ioctx = convert_ioctx(ioctx)
            # 未指定的参数转成空指针，空快照指针选择当前镜像视图。
            char *_name = opt_str(name)
            char *_image_id = opt_str(image_id)
            char *_snapshot = opt_str(snapshot)
            cdef Completion completion

        # 同步和异步打开都由 librbd 初始化缓存，关闭缓存、作为父层打开或数据池无效时跳过。
        # 直写与回写使用 ObjectCacher，writearound 使用独立的对象分发层并关闭镜像预读。
        # 传入真值回调时由完成通知发布打开结果。
        if _oncomplete:
            # 在交给用户之前先把原生打开结果同步到包装对象。
            def oncomplete(completion_v):
                cdef Completion _completion_v = completion_v
                # 此处读取最终状态，提交函数返回零还不足以使用镜像。
                return_value = _completion_v.get_return_value()
                # 仅打开成功才能解除关闭检查，否则回调拿到的对象仍不可用。
                if return_value == 0:
                    self.closed = False
                    # 按编号打开后利用已生效的句柄补查名称。
                    if name is None:
                        self.name = self.get_name()
                # 正常进入用户回调时可查打开结果，失败的镜像对象仍不能发起读写。
                return _oncomplete(_completion_v, self)

            # 登记内部闭包，使用户回调看见更新后的状态。
            completion = self.__get_completion(oncomplete)
            try:
                # 在可能触发回调之前保留完成对象。
                completion.__persist()
                # 只读约束在打开时传入，后续切回当前视图也不会撤销它。
                if read_only:
                    with nogil:
                        # 只读打开按调用者提供的名称或编号分流。
                        if name is not None:
                            ret = rbd_aio_open_read_only(
                                _ioctx, _name, &self.image, _snapshot,
                                completion.rbd_comp)
                        else:
                            # 使用编号绕过名称查找，快照选择仍然有效。
                            ret = rbd_aio_open_by_id_read_only(
                                _ioctx, _image_id, &self.image, _snapshot,
                                completion.rbd_comp)
                else:
                    with nogil:
                        # 普通打开可选择快照，选中快照期间仍不能写入。
                        if name is not None:
                            ret = rbd_aio_open(
                                _ioctx, _name, &self.image, _snapshot,
                                completion.rbd_comp)
                        else:
                            # 原生接口把按编号找到的镜像句柄写回成员地址。
                            ret = rbd_aio_open_by_id(
                                _ioctx, _image_id, &self.image, _snapshot,
                                completion.rbd_comp)
                # 这里检查打开是否提交成功，异步执行错误另由闭包读取。
                if ret != 0:
                    raise make_ex(ret, 'error opening image %s at snapshot %s' %
                                  (self.name, snapshot))
            except:
                # 提交阶段抛错时撤销在途引用并保留原异常。
                completion.__unpersist()
                raise

            # 把完成对象交给外层工厂，直接返回以免再次同步打开。
            self._open_completion = completion
            return

        # 无回调时同步等待打开，期间允许其他 Python 线程运行。
        if read_only:
            with nogil:
                # 按名称只读打开，或在未提供名称时按编号只读打开。
                if name is not None:
                    ret = rbd_open_read_only(_ioctx, _name, &self.image, _snapshot)
                else:
                    ret = rbd_open_by_id_read_only(_ioctx, _image_id, &self.image, _snapshot)
        else:
            with nogil:
                # 普通同步入口同样区分两种标识，快照指针可为空。
                if name is not None:
                    ret = rbd_open(_ioctx, _name, &self.image, _snapshot)
                else:
                    ret = rbd_open_by_id(_ioctx, _image_id, &self.image, _snapshot)
        # 同步返回值已是打开结果，失败时保持关闭标志。
        if ret != 0:
            raise make_ex(ret, 'error opening image %s at snapshot %s' % (self.name, snapshot))
        # 先解除关闭状态，按编号打开时才能调用受保护的名称查询。
        self.closed = False
        if name is None:
            self.name = self.get_name()

    # 上下文中的操作共用同一个镜像句柄和所选快照。
    def __enter__(self):
        return self

    # 离开上下文时同步关闭镜像，正常关闭后让上下文中的异常继续传播。
    def __exit__(self, type_, value, traceback):
        """
        Closes the image. See :func:`close`
        """
        self.close()
        return False

    # 为一次异步请求配对 Python 完成对象和 librbd 完成句柄。
    def __get_completion(self, oncomplete):
        """
        Constructs a completion to use with asynchronous operations

        :param oncomplete: callback for the completion

        :raises: :class:`Error`
        :returns: completion object
        """

        # Python 对象先持有镜像和回调，再将自身地址交给原生库。
        completion_obj = Completion(self, oncomplete)

        cdef:
            rbd_completion_t completion
            # 传递裸地址不会自动延长寿命，提交方另行调用保活方法。
            PyObject* p_completion_obj= <PyObject*>completion_obj

        with nogil:
            # 即使 oncomplete 为 None 也登记桥接入口，此时没有额外保活引用，调用方需持有完成对象至回调结束。
            ret = rbd_aio_create_completion(p_completion_obj, __aio_complete_cb,
                                            &completion)
        # 创建失败尚未提交请求，不能使用未初始化的句柄。
        if ret < 0:
            raise make_ex(ret, "error getting a completion")

        # 配对成功后才能通过包装对象查询原生状态。
        completion_obj.rbd_comp = completion
        return completion_obj

    # 拒绝使用尚未打开成功或已开始关闭的镜像。
    def require_not_closed(self):
        """
        Checks if the Image is not closed

        :raises: :class:`InvalidArgument`
        """
        # 此处只检查 Python 状态，快照可写性另由原生分发层检查。
        if self.closed:
            raise InvalidArgument("image is closed")

    # 同步关闭只对仍处于打开状态的对象生效。
    def close(self):
        """
        Release the resources used by this image object.

        After this is called, this object should not be used.
        """
        # 允许显式关闭后再退出上下文或进入析构。
        if not self.closed:
            # 释放解释器锁之前先阻止后续调用重复关闭。
            self.closed = True
            with nogil:
                # 等待原生关闭完成，该句柄随后不再用于新请求。
                ret = rbd_close(self.image)
            # 关闭报错也不恢复可用状态，避免再次使用已交出的句柄。
            if ret < 0:
                raise make_ex(ret, 'error while closing image %s' % (
                              self.name,))

    # 异步关闭立即停止接受新操作，最终状态通过完成对象返回。
    @requires_not_closed
    def aio_close(self, oncomplete):
        """
        Asynchronously close the image.

        After this is called, this object should not be used.

        :param oncomplete: what to do when close is complete
        :type oncomplete: completion
        :returns: :class:`Completion` - the completion object
        """
        # 先创建通知句柄，创建失败时镜像仍保持原状态。
        cdef Completion completion = self.__get_completion(oncomplete)
        # 在提交前标记已关闭，后续异常路径也不重置。
        self.closed = True
        try:
            # 提供非 None 回调时，额外引用使完成对象跨过提交函数的返回点存活。
            completion.__persist()
            with nogil:
                # 原生关闭完成后由登记的桥接入口通知调用者。
                ret = rbd_aio_close(self.image, completion.rbd_comp)
            # 负值表示提交阶段失败，不能据此重新使用镜像。
            if ret < 0:
                raise make_ex(ret, 'error while closing image %s' %
                              self.name)
        except:
            # 撤销额外引用后把提交异常传回当前线程。
            completion.__unpersist()
            raise
        return completion

    # 析构时沿用可重复调用的同步关闭路径。
    def __dealloc__(self):
        self.close()

    def __repr__(self):
        return "rbd.Image(ioctx, %r)" % self.name

    # 按字节调整逻辑容量，可明确禁止缩小镜像。
    @requires_not_closed
    def resize(self, size, allow_shrink=True):
        """
        Change the size of the image, allow shrink.

        :param size: the new size of the image
        :type size: int
        :param allow_shrink: permit shrinking
        :type allow_shrink: bool
        """
        # 先取当前视图大小，避免对未变化的容量发起操作。
        old_size = self.size()
        if old_size == size:
            return
        # 禁止缩小时提前拒绝会截掉尾部数据的请求。
        if not allow_shrink and old_size > size:
            raise InvalidArgument("error allow_shrink is False but old_size > new_size")
        cdef:
            uint64_t _size = size
            bint _allow_shrink = allow_shrink
            # 此接口不暴露进度回调，以始终继续的函数满足原生签名。
            librbd_progress_fn_t prog_cb = &no_op_progress_callback
        with nogil:
            # 再将缩小许可传给底层，本地检查与实际调整之间容量可能改变。
            ret = rbd_resize2(self.image, _size, _allow_shrink, prog_cb, NULL)
        if ret < 0:
            raise make_ex(ret, 'error resizing image %s' % self.name)

    # 一次读取镜像容量、对象布局和数据对象名称前缀。
    @requires_not_closed
    def stat(self):
        """
        Get information about the image. Currently parent pool and
        parent name are always -1 and ''.

        :returns: dict - contains the following keys:

            * ``size`` (int) - the size of the image in bytes

            * ``obj_size`` (int) - the size of each object that comprises the
              image

            * ``num_objs`` (int) - the number of objects in the image

            * ``order`` (int) - log_2(object_size)

            * ``block_name_prefix`` (str) - the prefix of the RADOS objects used
              to store the image

            * ``parent_pool`` (int) - deprecated

            * ``parent_name``  (str) - deprecated

            See also :meth:`format` and :meth:`features`.

        """
        cdef rbd_image_info_t info
        with nogil:
            # 按当前结构大小请求信息，失败时不能使用输出字段。
            ret = rbd_stat(self.image, &info, sizeof(info))
        if ret != 0:
            raise make_ex(ret, 'error getting info for image %s' % self.name)
        # 同时返回逻辑字节数、单对象字节数和对象数量。
        return {
            'size'              : info.size,
            'obj_size'          : info.obj_size,
            'num_objs'          : info.num_objs,
            'order'             : info.order,
            'block_name_prefix' : decode_cstr(info.block_name_prefix),
            'parent_pool'       : info.parent_pool,
            'parent_name'       : info.parent_name
            }

    # 从已打开句柄解析镜像名称，供按编号打开的路径补全名称。
    @requires_not_closed
    def get_name(self):
        """
        Get the RBD image name

        :returns: str - image name
        """
        cdef:
            int ret = -errno.ERANGE
            size_t size = 64
            char *image_name = NULL
        try:
            # 初次按六十四字节分配，后续采用底层回填的大小。
            while ret == -errno.ERANGE:
                image_name =  <char *>realloc_chk(image_name, size)
                with nogil:
                    # 名称通过缓冲返回，容量指针允许报告所需长度。
                    ret = rbd_get_name(self.image, image_name, &size)

            if ret != 0:
                raise make_ex(ret, 'error getting name for image %s' % self.name)
            return decode_cstr(image_name)
        finally:
            # 即使名称解码抛错也归还缓冲。
            free(image_name)

    # 获取可独立于名称使用的镜像编号。
    @requires_not_closed
    def id(self):
        """
        Get the RBD v2 internal image id

        :returns: str - image id
        """
        cdef:
            int ret = -errno.ERANGE
            size_t size = 32
            char *image_id = NULL
        try:
            # 接口只接收容量值，调用方自行倍增且最多尝试四千零九十六字节。
            while ret == -errno.ERANGE and size <= 4096:
                image_id =  <char *>realloc_chk(image_id, size)
                with nogil:
                    # 以当前容量读取编号，超出重试上限后保留最后的错误。
                    ret = rbd_get_id(self.image, image_id, size)
                # 仅在缓冲区不足时翻倍。
                if ret == -errno.ERANGE:
                    size *= 2

            if ret != 0:
                raise make_ex(ret, 'error getting id for image %s' % self.name)
            return decode_cstr(image_id)
        finally:
            # 归还为镜像编号分配的最后一块空间。
            free(image_id)

    # 查询构造底层数据对象名所需的前缀。
    @requires_not_closed
    def block_name_prefix(self):
        """
        Get the RBD block name prefix

        :returns: str - block name prefix
        """
        cdef:
            int ret = -errno.ERANGE
            size_t size = 32
            char *prefix = NULL
        try:
            # 以三十二字节起步，限制前缀缓冲的最大尝试容量。
            while ret == -errno.ERANGE and size <= 4096:
                prefix =  <char *>realloc_chk(prefix, size)
                with nogil:
                    # 通过打开的句柄获取前缀，不能仅由镜像名称推导。
                    ret = rbd_get_block_name_prefix(self.image, prefix, size)
                # 底层未回填长度，遇到容量错误时自行加倍。
                if ret == -errno.ERANGE:
                    size *= 2

            if ret != 0:
                raise make_ex(ret, 'error getting block name prefix for image %s' % self.name)
            return decode_cstr(prefix)
        finally:
            # 前缀复制为文本后释放原始缓冲。
            free(prefix)

    # 获取当前镜像数据对象所在的池编号。
    @requires_not_closed
    def data_pool_id(self):
        """
        Get the pool id of the pool where the data of this RBD image is stored.

        :returns: int - the pool id
        """
        with nogil:
            # 编号直接作为返回值，只有负数表示失败。
            ret = rbd_get_data_pool_id(self.image)
        if ret < 0:
            raise make_ex(ret, 'error getting data pool id for image %s' % self.name)
        return ret

    # 同时查询克隆的父镜像位置及其依赖的快照。
    @requires_not_closed
    def get_parent_image_spec(self):
        """
        Get spec of the cloned image's parent

        :returns: dict - contains the following keys:

            * ``pool_id`` (int) - parent pool id

            * ``pool_name`` (str) - parent pool name

            * ``pool_namespace`` (str) - parent pool namespace

            * ``image_id`` (str) - parent image id

            * ``image_name`` (str) - parent image name

            * ``trash`` (bool) - True if parent image is in trash bin

            * ``snap_id`` (int) - parent snapshot id

            * ``snap_namespace_type`` (int) - parent snapshot namespace type

            * ``snap_name`` (str) - parent snapshot name

        :raises: :class:`ImageNotFound` if the image doesn't have a parent
        """
        cdef:
            rbd_linked_image_spec_t parent_spec
            rbd_snap_spec_t snap_spec
        with nogil:
            # 父镜像和快照分别填入两种结构，查询失败时停止解析。
            ret = rbd_get_parent(self.image, &parent_spec, &snap_spec)
        if ret != 0:
            raise make_ex(ret, 'error getting parent info for image %s' % self.name)

        # 保留池命名空间、回收站状态及快照编号，避免仅凭名称识别父层。
        result = {'pool_id': parent_spec.pool_id,
                  'pool_name': decode_cstr(parent_spec.pool_name),
                  'pool_namespace': decode_cstr(parent_spec.pool_namespace),
                  'image_id': decode_cstr(parent_spec.image_id),
                  'image_name': decode_cstr(parent_spec.image_name),
                  'trash': parent_spec.trash,
                  'snap_id': snap_spec.id,
                  'snap_namespace_type': snap_spec.namespace_type,
                  'snap_name': decode_cstr(snap_spec.name)}

        # 两个输出结构分别拥有动态字段，均需使用对应清理函数。
        rbd_linked_image_spec_cleanup(&parent_spec)
        rbd_snap_spec_cleanup(&snap_spec)
        return result

    # 兼容只需要父池名、镜像名和快照名的调用方。
    @requires_not_closed
    def parent_info(self):
        """
        Deprecated. Use `get_parent_image_spec` instead.

        Get information about a cloned image's parent (if any)

        :returns: tuple - ``(pool name, image name, snapshot name)`` components
                  of the parent image
        :raises: :class:`ImageNotFound` if the image doesn't have a parent
        """
        # 复用完整父层查询，再选取旧接口承诺的三个名称。
        parent = self.get_parent_image_spec()
        return (parent['pool_name'], parent['image_name'], parent['snap_name'])

    # 单独返回父镜像编号，不依赖其当前名称。
    @requires_not_closed
    def parent_id(self):
        """
        Get image id of a cloned image's parent (if any)

        :returns: str - the parent id
        :raises: :class:`ImageNotFound` if the image doesn't have a parent
        """
        cdef:
            rbd_linked_image_spec_t parent_spec
            rbd_snap_spec_t snap_spec
        with nogil:
            # 原生父层查询始终同时产出镜像和快照信息。
            ret = rbd_get_parent(self.image, &parent_spec, &snap_spec)
        if ret != 0:
            raise make_ex(ret, 'error getting parent info for image %s' % self.name)

        # 在清理之前先复制父镜像编号。
        result = decode_cstr(parent_spec.image_id)

        # 即使未返回快照字段，也要释放查询产生的快照结构。
        rbd_linked_image_spec_cleanup(&parent_spec)
        rbd_snap_spec_cleanup(&snap_spec)
        return result

    # 读取迁移源描述并还原为 Python 数据结构。
    @requires_not_closed
    def migration_source_spec(self):
        """
        Get migration source spec (if any)

        :returns: dict
        :raises: :class:`ImageNotFound` if the image is not migration destination
        """
        cdef:
            size_t size = 512
            char *spec = NULL
        try:
            # 源描述长度不固定，容量不够时按需重取。
            while True:
                spec = <char *>realloc_chk(spec, size)
                with nogil:
                    # 使用镜像句柄定位迁移源，长度参数同时用于回填。
                    ret = rbd_get_migration_source_spec(self.image, spec, &size)
                if ret >= 0:
                    break
                # 其他错误不会因扩大缓冲而恢复。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error retrieving migration source')
            # 先解码字节再解析 JSON，解析异常也会经过清理块。
            return json.loads(decode_cstr(spec))
        finally:
            # 释放原始描述，解析后的对象不引用此缓冲。
            free(spec)

    # 判断当前镜像是否采用旧格式。
    @requires_not_closed
    def old_format(self):
        """
        Find out whether the image uses the old RBD format.

        :returns: bool - whether the image uses the old RBD format
        """
        cdef uint8_t old
        with nogil:
            # 成功标志与格式输出分离，旧格式由非零输出表示。
            ret = rbd_get_old_format(self.image, &old)
        if ret != 0:
            raise make_ex(ret, 'error getting old_format for image %s' % (self.name))
        return old != 0

    # 查询当前镜像视图可寻址的逻辑字节数。
    @requires_not_closed
    def size(self):
        """
        Get the size of the image. If open to a snapshot, returns the
        size of that snapshot.

        :returns: int - the size of the image in bytes
        """
        cdef uint64_t image_size
        with nogil:
            # 容量由无符号输出参数返回，调用状态单独检查。
            ret = rbd_get_size(self.image, &image_size)
        if ret != 0:
            raise make_ex(ret, 'error getting size for image %s' % (self.name))
        return image_size

    # 读取已启用的镜像特性位，供调用方按掩码判断。
    @requires_not_closed
    def features(self):
        """
        Get the features bitmask of the image.

        :returns: int - the features bitmask of the image
        """
        cdef uint64_t features
        with nogil:
            # 底层返回当前特性组合，零值也可能是合法结果。
            ret = rbd_get_features(self.image, &features)
        if ret != 0:
            raise make_ex(ret, 'error getting features for image %s' % (self.name))
        return features

    # 启用或禁用掩码指定的一组镜像特性。
    @requires_not_closed
    def update_features(self, features, enabled):
        """
        Update the features bitmask of the image by enabling/disabling
        a single feature.  The feature must support the ability to be
        dynamically enabled/disabled.

        :param features: feature bitmask to enable/disable
        :type features: int
        :param enabled: whether to enable/disable the feature
        :type enabled: bool
        :raises: :class:`InvalidArgument`
        """
        cdef:
            uint64_t _features = features
            # 真值表示开启所选位，假值表示关闭。
            uint8_t _enabled = bool(enabled)
        with nogil:
            # 可变性及特性依赖由底层验证，绑定不自行改写其他位。
            ret = rbd_update_features(self.image, _features, _enabled)
        if ret != 0:
            raise make_ex(ret, 'error updating features for image %s' %
                               (self.name))

    # 查询克隆、组等操作产生的特性标记。
    @requires_not_closed
    def op_features(self):
        """
        Get the op features bitmask of the image.

        :returns: int - the op features bitmask of the image
        """
        cdef uint64_t op_features
        with nogil:
            # 操作特性使用独立掩码，不能与创建选项混用。
            ret = rbd_get_op_features(self.image, &op_features)
        if ret != 0:
            raise make_ex(ret, 'error getting op features for image %s' % (self.name))
        return op_features

    # 获取子镜像起始部分仍与父层重叠的字节数。
    @requires_not_closed
    def overlap(self):
        """
        Get the number of overlapping bytes between the image and its parent
        image. If open to a snapshot, returns the overlap between the snapshot
        and the parent image.

        :returns: int - the overlap in bytes
        :raises: :class:`ImageNotFound` if the image doesn't have a parent
        """
        cdef uint64_t overlap
        with nogil:
            # 重叠范围内可能需要从父快照读取未覆盖的数据。
            ret = rbd_get_overlap(self.image, &overlap)
        if ret != 0:
            raise make_ex(ret, 'error getting overlap for image %s' % (self.name))
        return overlap

    # 查询对象映射、快速差异等索引当前是否有失效标记。
    @requires_not_closed
    def flags(self):
        """
        Get the flags bitmask of the image.

        :returns: int - the flags bitmask of the image
        """
        cdef uint64_t flags
        with nogil:
            # 状态位与功能启用位含义不同，需要分别查询。
            ret = rbd_get_flags(self.image, &flags)
        if ret != 0:
            raise make_ex(ret, 'error getting flags for image %s' % (self.name))
        return flags

    # 取得镜像所属组的池编号和名称。
    @requires_not_closed
    def group(self):
        """
        Get information about the image's group.

        :returns: dict - contains the following keys:

            * ``pool`` (int) - id of the group pool

            * ``name`` (str) - name of the group

        """
        cdef rbd_group_info_t info
        with nogil:
            # 由镜像句柄反查组信息，结构大小与清理时保持一致。
            ret = rbd_get_group(self.image, &info, sizeof(info))
        if ret != 0:
            raise make_ex(ret, 'error getting group for image %s' % self.name)
        result = {
            'pool' : info.pool,
            'name' : decode_cstr(info.name)
            }
        # 组名已复制到字典，释放原生结构内的动态内容。
        rbd_group_info_cleanup(&info, sizeof(info))
        return result

    # 查询当前客户端此刻是否持有镜像独占锁。
    @requires_not_closed
    def is_exclusive_lock_owner(self):
        """
        Get the status of the image exclusive lock.

        :returns: bool - true if the image is exclusively locked
        """
        cdef int owner
        with nogil:
            # 查询本身不申请锁，随后所有权仍可能变化。
            ret = rbd_is_exclusive_lock_owner(self.image, &owner)
        if ret != 0:
            raise make_ex(ret, 'error getting lock status for image %s' % (self.name))
        # 只有输出值为一才表示当前持有。
        return owner == 1

    # 将当前镜像视图复制到目标池，可重新指定对象布局。
    @requires_not_closed
    def copy(self, dest_ioctx, dest_name, features=None, order=None,
             stripe_unit=None, stripe_count=None, data_pool=None):
        """
        Copy the image to another location.

        :param dest_ioctx: determines which pool to copy into
        :type dest_ioctx: :class:`rados.Ioctx`
        :param dest_name: the name of the copy
        :type dest_name: str
        :param features: bitmask of features to enable; if set, must include layering
        :type features: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`ImageExists`
        :raises: :class:`FunctionNotSupported`
        :raises: :class:`ArgumentOutOfRange`
        """
        dest_name = cstr(dest_name, 'dest_name')
        data_pool = cstr(data_pool, 'data_pool', opt=True)
        cdef:
            rados_ioctx_t _dest_ioctx = convert_ioctx(dest_ioctx)
            char *_dest_name = dest_name
            rbd_image_options_t opts

        # 目标选项只为此次复制创建。
        rbd_image_options_create(&opts)
        try:
            # 指定掩码时覆盖目标特性选择，包括显式零值。
            if features is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FEATURES,
                                             features)
            # 对象阶数决定目标对象大小。
            if order is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                             order)
            # 按字节指定目标条带单元。
            if stripe_unit is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                             stripe_unit)
            # 为目标条带指定每轮参与的对象数。
            if stripe_count is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_COUNT,
                                             stripe_count)
            # 数据对象可使用独立于目标元数据池的存储池。
            if data_pool is not None:
                rbd_image_options_set_string(opts, RBD_IMAGE_OPTION_DATA_POOL,
                                             data_pool)
            with nogil:
                # 同步等待当前视图复制到目标名称。
                ret = rbd_copy3(self.image, _dest_ioctx, _dest_name, opts)
        finally:
            # 复制失败也销毁目标选项，错误随后转为异常。
            rbd_image_options_destroy(opts)
        if ret < 0:
            raise make_ex(ret, 'error copying image %s to %s' % (self.name, dest_name))

    # 深复制同时处理快照历史，并允许指定父子关系的处理方式。
    @requires_not_closed
    def deep_copy(self, dest_ioctx, dest_name, features=None, order=None,
                  stripe_unit=None, stripe_count=None, data_pool=None,
                  clone_format=None, flatten=False):
        """
        Deep copy the image to another location.

        :param dest_ioctx: determines which pool to copy into
        :type dest_ioctx: :class:`rados.Ioctx`
        :param dest_name: the name of the copy
        :type dest_name: str
        :param features: bitmask of features to enable; if set, must include layering
        :type features: int
        :param order: the image is split into (2**order) byte objects
        :type order: int
        :param stripe_unit: stripe unit in bytes (default None to let librbd decide)
        :type stripe_unit: int
        :param stripe_count: objects to stripe over before looping
        :type stripe_count: int
        :param data_pool: optional separate pool for data blocks
        :type data_pool: str
        :param clone_format: if the source image is a clone, which clone format
                             to use for the destination image
        :type clone_format: int
        :param flatten: if the source image is a clone, whether to flatten the
                        destination image or make it a clone of the same parent
        :type flatten: bool
        :raises: :class:`TypeError`
        :raises: :class:`InvalidArgument`
        :raises: :class:`ImageExists`
        :raises: :class:`FunctionNotSupported`
        :raises: :class:`ArgumentOutOfRange`
        """
        dest_name = cstr(dest_name, 'dest_name')
        data_pool = cstr(data_pool, 'data_pool', opt=True)
        cdef:
            rados_ioctx_t _dest_ioctx = convert_ioctx(dest_ioctx)
            char *_dest_name = dest_name
            rbd_image_options_t opts

        # 单次深复制的选项不与源镜像共享。
        rbd_image_options_create(&opts)
        try:
            # 允许目标使用显式指定的特性组合。
            if features is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FEATURES,
                                             features)
            # 指定目标对象大小所对应的阶数。
            if order is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_ORDER,
                                             order)
            # 重设目标条带单元的字节长度。
            if stripe_unit is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_UNIT,
                                             stripe_unit)
            # 设置深复制目标一轮条带中的对象数。
            if stripe_count is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_STRIPE_COUNT,
                                             stripe_count)
            # 允许快照数据和当前数据写入指定数据池。
            if data_pool is not None:
                rbd_image_options_set_string(opts, RBD_IMAGE_OPTION_DATA_POOL,
                                             data_pool)
            # 保留父子关系时可选择克隆格式。
            if clone_format is not None:
                rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_CLONE_FORMAT,
                                             clone_format)
            # 明确传递是否将父层数据展平到目标。
            rbd_image_options_set_uint64(opts, RBD_IMAGE_OPTION_FLATTEN, flatten)
            with nogil:
                # 将快照历史和目标参数交给底层深复制入口。
                ret = rbd_deep_copy(self.image, _dest_ioctx, _dest_name, opts)
        finally:
            # 无论深复制结果如何都归还原生选项容器。
            rbd_image_options_destroy(opts)
        if ret < 0:
            raise make_ex(ret, 'error deep copying image %s to %s' % (self.name, dest_name))

    # 获取快照迭代器，供逐项访问编号、名称和容量。
    @requires_not_closed
    def list_snaps(self):
        """
        Iterate over the snapshots of an image.

        :returns: :class:`SnapIterator`
        """
        return SnapIterator(self)

    # 在当前镜像上创建命名快照。
    @requires_not_closed
    def create_snap(self, name, flags=0):
        """
        Create a snapshot of the image.

        :param name: the name of the snapshot
        :type name: str
        :raises: :class:`ImageExists`, :class:`InvalidArgument`
        """
        name = cstr(name, 'name')
        cdef:
            char *_name = name
            uint32_t _flags = flags
            # 使用空进度函数，创建标志仍可控制静默行为。
            librbd_progress_fn_t prog_cb = &no_op_progress_callback
        with nogil:
            # 原生接口负责快照创建与协调，返回后检查最终状态。
            ret = rbd_snap_create2(self.image, _name, _flags, prog_cb, NULL)
        if ret != 0:
            raise make_ex(ret, 'error creating snapshot %s from %s' % (name, self.name))

    # 更改快照名称，调用时同时给出旧名和新名。
    @requires_not_closed
    def rename_snap(self, srcname, dstname):
        """
        rename a snapshot of the image.

        :param srcname: the src name of the snapshot
        :type srcname: str
        :param dstname: the dst name of the snapshot
        :type dstname: str
        :raises: :class:`ImageExists`
        """
        srcname = cstr(srcname, 'srcname')
        dstname = cstr(dstname, 'dstname')
        cdef:
            char *_srcname = srcname
            char *_dstname = dstname
        with nogil:
            # 重名或源快照缺失由同一次操作报告。
            ret = rbd_snap_rename(self.image, _srcname, _dstname)
        if ret != 0:
            raise make_ex(ret, 'error renaming snapshot of %s from %s to %s' % (self.name, srcname, dstname))

    # 按名称执行常规快照删除。
    @requires_not_closed
    def remove_snap(self, name):
        """
        Delete a snapshot of the image.

        :param name: the name of the snapshot
        :type name: str
        :raises: :class:`IOError`, :class:`ImageBusy`, :class:`ImageNotFound`
        """
        name = cstr(name, 'name')
        cdef char *_name = name
        with nogil:
            # 不附加解除保护或展平等额外删除选项。
            ret = rbd_snap_remove(self.image, _name)
        if ret != 0:
            raise make_ex(ret, 'error removing snapshot %s from %s' % (name, self.name))

    # 通过标志指定删除快照时允许的附加操作。
    @requires_not_closed
    def remove_snap2(self, name, flags):
        """
        Delete a snapshot of the image.

        :param name: the name of the snapshot
        :param flags: the flags for removal
        :type name: str
        :raises: :class:`IOError`, :class:`ImageBusy`
        """
        # 方法体再次检查关闭状态，随后才准备原生参数。
        self.require_not_closed()

        name = cstr(name, 'name')
        cdef:
            char *_name = name
            uint32_t _flags = flags
            librbd_progress_fn_t prog_cb = &no_op_progress_callback
        with nogil:
            # 向底层传入删除标志和不干预执行的进度函数。
            ret = rbd_snap_remove2(self.image, _name, _flags, prog_cb, NULL)
        if ret != 0:
            raise make_ex(ret, 'error removing snapshot %s from %s with flags %lx' % (name, self.name, flags))

    # 使用数值编号删除指定快照。
    @requires_not_closed
    def remove_snap_by_id(self, snap_id):
        """
        Delete a snapshot of the image by its id.

        :param id: the id of the snapshot
        :type name: int
        :raises: :class:`IOError`, :class:`ImageBusy`
        """
        cdef:
            uint64_t _snap_id = snap_id
        with nogil:
            # 编号直接定位快照，无需先解析可变名称。
            ret = rbd_snap_remove_by_id(self.image, _snap_id)
        if ret != 0:
            raise make_ex(ret, 'error removing snapshot %s from %s' % (snap_id, self.name))

    # 将镜像内容回滚到命名快照保存的状态。
    @requires_not_closed
    def rollback_to_snap(self, name):
        """
        Revert the image to its contents at a snapshot. This is a
        potentially expensive operation, since it rolls back each
        object individually.

        :param name: the snapshot to rollback to
        :type name: str
        :raises: :class:`IOError`
        """
        name = cstr(name, 'name')
        cdef char *_name = name
        with nogil:
            # 此操作修改当前镜像内容，区别于切换只读视图。
            ret = rbd_snap_rollback(self.image, _name)
        if ret != 0:
            raise make_ex(ret, 'error rolling back image %s to snapshot %s' % (self.name, name))

    # 给指定快照设置保护，限制直接删除。
    @requires_not_closed
    def protect_snap(self, name):
        """
        Mark a snapshot as protected. This means it can't be deleted
        until it is unprotected.

        :param name: the snapshot to protect
        :type name: str
        :raises: :class:`IOError`, :class:`ImageNotFound`
        """
        name = cstr(name, 'name')
        cdef char *_name = name
        with nogil:
            # 按当前镜像及快照名修改保护状态。
            ret = rbd_snap_protect(self.image, _name)
        if ret != 0:
            raise make_ex(ret, 'error protecting snapshot %s@%s' % (self.name, name))

    # 请求解除快照保护，以便后续删除。
    @requires_not_closed
    def unprotect_snap(self, name):
        """
        Mark a snapshot unprotected. This allows it to be deleted if
        it was protected.

        :param name: the snapshot to unprotect
        :type name: str
        :raises: :class:`IOError`, :class:`ImageNotFound`
        """
        name = cstr(name, 'name')
        cdef char *_name = name
        with nogil:
            # 依赖关系可能阻止解除保护，失败交由上层处理。
            ret = rbd_snap_unprotect(self.image, _name)
        if ret != 0:
            raise make_ex(ret, 'error unprotecting snapshot %s@%s' % (self.name, name))

    # 查询保护状态，不对快照作修改。
    @requires_not_closed
    def is_protected_snap(self, name):
        """
        Find out whether a snapshot is protected from deletion.

        :param name: the snapshot to check
        :type name: str
        :returns: bool - whether the snapshot is protected
        :raises: :class:`IOError`, :class:`ImageNotFound`
        """
        name = cstr(name, 'name')
        cdef:
            char *_name = name
            int is_protected
        with nogil:
            # 只有状态码成功后才解读保护标志。
            ret = rbd_snap_is_protected(self.image, _name, &is_protected)
        if ret != 0:
            raise make_ex(ret, 'error checking if snapshot %s@%s is protected' % (self.name, name))
        return is_protected == 1

    # 判断当前镜像是否存在指定名称的快照。
    @requires_not_closed
    def snap_exists(self, name):
        """
        Find out whether a snapshot is exists.

        :param name: the snapshot to check
        :type name: str
        :returns: bool - whether the snapshot is exists
        """
        name = cstr(name, 'name')
        cdef:
            char *_name = name
            libcpp.bool _exists = False
        with nogil:
            # 查询失败单独抛错，返回假值才表示未找到。
            ret = rbd_snap_exists(self.image, _name, &_exists)
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot exists for %s' % self.name)
        return _exists

    # 读取允许保留的快照数量上限。
    @requires_not_closed
    def get_snap_limit(self):
        """
        Get the snapshot limit for an image.

        :returns: int - the snapshot limit for an image
        """
        cdef:
            uint64_t limit
        with nogil:
            # 上限按快照个数计，与快照容量无关。
            ret = rbd_snap_get_limit(self.image, &limit)
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot limit for %s' % self.name)
        return limit

    # 修改当前镜像快照数量限制。
    @requires_not_closed
    def set_snap_limit(self, limit):
        """
        Set the snapshot limit for an image.

        :param limit: the new limit to set
        """
        cdef:
            uint64_t _limit = limit
        with nogil:
            # 原生调用返回设置状态，实际限制需通过查询接口读取。
            ret = rbd_snap_set_limit(self.image, _limit)
        if ret != 0:
            raise make_ex(ret, 'error setting snapshot limit for %s' % self.name)
        return ret

    # 按快照编号读取创建时间。
    @requires_not_closed
    def get_snap_timestamp(self, snap_id):
        """
        Get the snapshot timestamp for an image.
        :param snap_id: the snapshot id of a snap shot
        :returns: datetime - the snapshot timestamp for an image
        """
        cdef:
            timespec timestamp
            uint64_t _snap_id = snap_id
        with nogil:
            # 获取带秒和纳秒分量的原生时间戳。
            ret = rbd_snap_get_timestamp(self.image, _snap_id, &timestamp)
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot timestamp for image: %s, snap_id: %d' % (self.name, snap_id))
        # 只取整秒构造 UTC 时间，纳秒部分没有返回。
        return datetime.fromtimestamp(timestamp.tv_sec, tz=timezone.utc)

    # 撤销当前镜像的快照数上限。
    @requires_not_closed
    def remove_snap_limit(self):
        """
        Remove the snapshot limit for an image, essentially setting
        the limit to the maximum size allowed by the implementation.
        """
        with nogil:
            # 用无符号六十四位最大值表达无限制，零会有不同含义。
            ret = rbd_snap_set_limit(self.image, UINT64_MAX)
        if ret != 0:
            raise make_ex(ret, 'error removing snapshot limit for %s' % self.name)
        return ret

    # 按名称切换后续读取使用的快照视图。
    @requires_not_closed
    def set_snap(self, name):
        """
        Set the snapshot to read from. Writes will raise ReadOnlyImage
        while a snapshot is set. Pass None to unset the snapshot
        (reads come from the current image) , and allow writing again.

        :param name: the snapshot to read from, or None to unset the snapshot
        :type name: str or None
        """
        # 缺省名称转为空指针，表示回到当前镜像。
        name = cstr(name, 'name', opt=True)
        cdef char *_name = opt_str(name)
        with nogil:
            # 选中快照后原生写分发会拒绝写入，切回后仍受打开模式限制。
            ret = rbd_snap_set(self.image, _name)
        if ret != 0:
            raise make_ex(ret, 'error setting image %s to snapshot %s' % (self.name, name))

    # 通过编号切换视图，避免依赖快照名称。
    @requires_not_closed
    def set_snap_by_id(self, snap_id):
        """
        Set the snapshot to read from. Writes will raise ReadOnlyImage
        while a snapshot is set. Pass None to unset the snapshot
        (reads come from the current image) , and allow writing again.

        :param snap_id: the snapshot to read from, or None to unset the snapshot
        :type snap_id: int
        """
        # 所有假值包括零都会转换为当前镜像的特殊编号。
        if not snap_id:
            snap_id = _LIBRADOS_SNAP_HEAD
        cdef int64_t _snap_id = snap_id
        with nogil:
            # 成功后同一句柄的读取使用新视图。
            ret = rbd_snap_set_by_id(self.image, _snap_id)
        if ret != 0:
            raise make_ex(ret, 'error setting image %s to snapshot %d' % (self.name, snap_id))

    # 将快照编号解析为名称。
    @requires_not_closed
    def snap_get_name(self, snap_id):
        """
        Get snapshot name by id.

        :param snap_id: the snapshot id
        :type snap_id: int
        :returns: str - snapshot name
        :raises: :class:`ImageNotFound`
        """
        cdef:
            int ret = -errno.ERANGE
            int64_t _snap_id = snap_id
            size_t size = 512
            char *image_name = NULL
        try:
            # 同一编号可在容量不足时按回填长度再次查询。
            while ret == -errno.ERANGE:
                image_name =  <char *>realloc_chk(image_name, size)
                with nogil:
                    # 输出缓冲虽名为 image_name，此处承载的是快照名。
                    ret = rbd_snap_get_name(self.image, _snap_id, image_name, &size)

            if ret != 0:
                raise make_ex(ret, 'error snap_get_name.')
            return decode_cstr(image_name)
        finally:
            # 释放快照名的临时存储。
            free(image_name)

    # 在当前镜像中按快照名查找数值编号。
    @requires_not_closed
    def snap_get_id(self, snap_name):
        """
        Get snapshot id by name.

        :param snap_name: the snapshot name
        :type snap_name: str
        :returns: int - snapshot id
        :raises: :class:`ImageNotFound`
        """
        snap_name = cstr(snap_name, 'snap_name')
        cdef:
            const char *_snap_name = snap_name
            uint64_t snap_id
        with nogil:
            # 查询成功才返回输出编号，缺失快照通过异常报告。
            ret = rbd_snap_get_id(self.image, _snap_name, &snap_id)
        if ret != 0:
            raise make_ex(ret, 'error snap_get_id.')
        return snap_id

    # 同步读取镜像字节区间，由 librbd 拆分对象请求并组装结果。
    @requires_not_closed
    def read(self, offset, length, fadvise_flags=0):
        """
        Read data from the image. Raises :class:`InvalidArgument` if
        part of the range specified is outside the image.

        :param offset: the offset to start reading at
        :type offset: int
        :param length: how many bytes to read
        :type length: int
        :param fadvise_flags: fadvise flags for this read
        :type fadvise_flags: int
        :returns: str - the data read
        :raises: :class:`InvalidArgument`, :class:`IOError`
        """

        # This usage of the Python API allows us to construct a string
        # that librbd directly reads into, avoiding an extra copy. Although
        # strings are normally immutable, this usage is explicitly supported
        # for freshly created string objects.
        cdef:
            # 此指针只在原生读取期间使用，缩容后地址可能改变。
            char *ret_buf
            # 偏移相对镜像数据区起点，长度以字节计，无需在 Python 中换算对象号。
            uint64_t _offset = offset
            size_t _length = length
            # 访问提示随读请求下传，随机访问标记会抑制镜像层预读。
            int _fadvise_flags = fadvise_flags
            # 用裸引用持有尚未公开的字节串，允许完成前调整其大小。
            PyObject* ret_s = NULL
        # 按请求上限一次分配可供底层直接填充的连续空间。
        ret_s = PyBytes_FromStringAndSize(NULL, length)
        try:
            # 在仍持有解释器锁时取得地址，等待期间由 ret_s 维持存储寿命。
            ret_buf = PyBytes_AsString(ret_s)
            # 同步接口内部提交异步读并等待汇总，等待时让出解释器锁。
            with nogil:
                # 非零读从镜像末尾或更远处开始会报 EINVAL，只有起点在范围内才可能裁短。
                # 单个镜像区间也能跨对象，条带映射给每个片段记下它在 ret_buf 中的目标偏移。
                ret = rbd_read2(self.image, _offset, _length, ret_buf,
                                _fadvise_flags)
            # 对象读最终缺失可按稀疏区间补零，传到这里的负值才作为整次读失败。
            if ret < 0:
                # 同步入口只暴露汇总错误，调用方不会拿到部分成功的对象片段。
                raise make_ex(ret, 'error reading %s %ld~%ld' % (self.name, offset, length))

            # 从镜像内起读但跨过末尾时可能只得到有效前缀。
            if ret != <ssize_t>length:
                # 按实读字节数截短，避免把未填充的尾部交给调用方。
                _PyBytes_Resize(&ret_s, ret)

            # 返回前转换为 Python 对象，使结果持有自己的引用。
            return <object>ret_s
        finally:
            # We DECREF unconditionally: the cast to object above will have
            # INCREFed if necessary. This also takes care of exceptions,
            # including if _PyString_Resize fails (that will free the string
            # itself and set ret_s to NULL, hence XDECREF).
            # 无论读失败、缩容失败或正常返回，都归还本地持有的引用。
            ref.Py_XDECREF(ret_s)

    # 遍历指定起点与当前视图之间的变化区间，逐段回调而不读取整份数据。
    @requires_not_closed
    def diff_iterate(self, offset, length, from_snapshot, iterate_cb,
                     include_parent = True, whole_object = False):
        """
        Iterate over the changed extents of an image.

        This will call iterate_cb with three arguments:

        (offset, length, exists)

        where the changed extent starts at offset bytes, continues for
        length bytes, and is full of data (if exists is True) or zeroes
        (if exists is False).

        If from_snapshot is None, it is interpreted as the beginning
        of time and this generates all allocated extents.

        The end version is whatever is currently selected (via set_snap)
        for the image.

        iterate_cb may raise an exception, which will abort the diff and will be
        propagated to the caller.

        Raises :class:`InvalidArgument` if from_snapshot is after
        the currently set snapshot.

        Raises :class:`ImageNotFound` if from_snapshot is not the name or id
        of a snapshot of the image.

        :param offset: start offset in bytes
        :type offset: int
        :param length: size of region to report on, in bytes
        :type length: int
        :param from_snapshot: starting snapshot name or id, or None to
                              get all allocated extents
        :type from_snapshot: str or int
        :param iterate_cb: function to call for each extent
        :type iterate_cb: function acception arguments for offset,
                           length, and exists
        :param include_parent: True if full history diff should include parent
        :type include_parent: bool
        :param whole_object: True if diff extents should cover whole object
        :type whole_object: bool
        :raises: :class:`InvalidArgument`, :class:`IOError`,
                 :class:`ImageNotFound`
        """
        cdef:
            # 名称指针与编号分开保存，未指定起始快照时沿用零编号。
            char *_from_snap_name = NULL
            uint64_t _from_snap_id = 0
            # 只遍历给定镜像字节范围，回调报告的偏移仍相对镜像起点。
            uint64_t _offset = offset, _length = length
            # 父层参与和按整对象报告是两个独立选项。
            uint8_t _include_parent = include_parent
            uint8_t _whole_object = whole_object
            uint32_t _flags = 0

        # 明确给出起点时先区分名称和数值编号。
        if from_snapshot is not None:
            if isinstance(from_snapshot, str):
                # 保留编码后的名称，保证原生遍历期间指针有效。
                from_snap_name = cstr(from_snapshot, 'from_snapshot')
                _from_snap_name = from_snap_name
            elif isinstance(from_snapshot, int):
                # 清空名称以选择按编号遍历的接口。
                from_snap_name = None
                _from_snap_id = from_snapshot
            else:
                # 其他类型无法确定起始快照，尚未向底层提交遍历。
                raise TypeError("from_snapshot must be a string or an integer")
        else:
            # 未给快照时沿用初始化的零编号，从初始状态比较。
            from_snap_name = None

        # 名称版接口用两个独立参数表达差异选项。
        if from_snap_name is not None:
            with nogil:
                # 同步等待遍历结束，各段由桥接回调重新取得解释器锁后交付。
                ret = rbd_diff_iterate2(self.image, _from_snap_name, _offset,
                                        _length, _include_parent, _whole_object,
                                        &diff_iterate_cb, <void *>iterate_cb)
        else:
            # 编号版接口把是否包含父层编码到标志掩码。
            if include_parent:
                _flags |= _RBD_DIFF_ITERATE_FLAG_INCLUDE_PARENT
            # 整对象模式允许报告比实际变化更大的区间。
            if whole_object:
                _flags |= _RBD_DIFF_ITERATE_FLAG_WHOLE_OBJECT
            with nogil:
                # 将编号、标志和同一个 Python 回调传给新版接口。
                ret = rbd_diff_iterate3(self.image, _from_snap_id, _offset,
                                        _length, _flags, &diff_iterate_cb,
                                        <void *>iterate_cb)
        # 负返回值按实际使用的起点类型构造错误上下文。
        if ret < 0:
            if from_snap_name is not None:
                msg = 'error generating diff from snapshot %s' % from_snapshot
            else:
                msg = 'error generating diff from snapshot id %d' % _from_snap_id
            raise make_ex(ret, msg)

    # 同步写要求完整写入输入字节串，短写作为单独异常报告。
    @requires_not_closed
    def write(self, data, offset, fadvise_flags=0):
        """
        Write data to the image. Raises :class:`InvalidArgument` if
        part of the write would fall outside the image.

        :param data: the data to be written
        :type data: bytes
        :param offset: where to start writing data
        :type offset: int
        :param fadvise_flags: fadvise flags for this write
        :type fadvise_flags: int
        :returns: int - the number of bytes written
        :raises: :class:`IncompleteWriteError`, :class:`LogicError`,
                 :class:`InvalidArgument`, :class:`IOError`
        """
        # 仅接受字节串，避免把字符数误当作数据字节数。
        if not isinstance(data, bytes):
            raise TypeError('data must be a byte string')
        cdef:
            # 镜像偏移按字节传入，长度取完整输入，内嵌零字节不截断数据。
            uint64_t _offset = offset, length = len(data)
            # 借用输入存储，原生同步写入口会把内容复制到自己的缓冲。
            char *_data = data
            # 将访问模式提示交给底层，实际缓存策略由打开的镜像决定。
            int _fadvise_flags = fadvise_flags
        # 等待期间释放解释器锁，镜像大小由底层在镜像共享锁下检查。
        with nogil:
            # 底层先裁剪区间，再按对象拆分写入，回写模式下成功返回时仍可能有脏数据。
            ret = rbd_write2(self.image, _offset, length, _data, _fadvise_flags)

        # 同步入口成功时返回初次裁剪后的长度，绑定只把完整长度当作成功。
        if ret == <ssize_t>length:
            return ret
        # 底层失败沿错误码抛出，绑定不会自动回滚已完成的对象写。
        elif ret < 0:
            # 分发层在镜像共享锁下检查快照和只读标志，拒写时这里可收到只读异常。
            raise make_ex(ret, "error writing to %s" % self.name)
        # 例如距末尾两字节写入四字节，有效前缀可能已经写入，不能假定毫无改动。
        elif ret < <ssize_t>length:
            raise IncompleteWriteError("Wrote only %ld out of %ld bytes" % (ret, length))
        else:
            # 超过输入长度违反写接口约定，单独报告逻辑错误。
            raise LogicError("logic error: rbd_write(%s) \
returned %d, but %d was the maximum number of bytes it could have \
written." % (self.name, ret, length))

    # 丢弃镜像中的一段字节范围，无需构造等长的零缓冲。
    @requires_not_closed
    def discard(self, offset, length):
        """
        Trim the range from the image. It will be logically filled
        with zeroes.
        """
        # 起点和长度都按镜像字节计，底层再按对象边界拆分。
        cdef uint64_t _offset = offset, _length = length
        with nogil:
            # 同步丢弃入口还会拒绝超过有符号整数上限的长度。
            ret = rbd_discard(self.image, _offset, _length)
        # 只检查负错误码，非负结果不会作为字节数返回给 Python。
        if ret < 0:
            msg = 'error discarding region %d~%d' % (offset, length)
            raise make_ex(ret, msg)

    # 让指定区间读回零，是否实际写入零数据由标志决定。
    @requires_not_closed
    def write_zeroes(self, offset, length, zero_flags = 0):
        """
        Zero the range from the image. By default it will attempt to
        discard/unmap as much space as possible but any unaligned
        extent segments will still be zeroed.
        """
        cdef:
            uint64_t _offset = offset, _length = length
            # 默认走丢弃路径，厚置备改用写入，去掉厚置备位后仍有其他标志则报 EINVAL。
            int _zero_flags = zero_flags
        with nogil:
            # 最后一项是普通操作标志，此处传零，独立于写零标志。
            ret = rbd_write_zeroes(self.image, _offset, _length,
                                   _zero_flags, 0)
        # 未支持的写零标志等错误在同步等待后转为异常。
        if ret < 0:
            msg = 'error zeroing region %d~%d' % (offset, length)
            raise make_ex(ret, msg)

    # 发起用户刷新并等待先前在途操作与对象层刷新完成。
    @requires_not_closed
    def flush(self):
        """
        Block until all writes are fully flushed if caching is enabled.
        """
        # 等待期间让出解释器锁，允许其他线程完成回调。
        with nogil:
            # 首次用户刷新可解除临时直写限制，writethrough 策略的脏数据上限始终为零。
            ret = rbd_flush(self.image)
        # 刷新失败不能据此前写入的成功返回值推断数据已持久化。
        if ret < 0:
            # 此处不重发刷新，调用者需保留本次错误以判断后续操作。
            raise make_ex(ret, 'error flushing image')

    # 要求当前镜像各分发层使缓存失效，供后续读取重新取数。
    @requires_not_closed
    def invalidate_cache(self):
        """
        Drop any cached data for the image.
        """
        with nogil:
            # 镜像状态刷新失败会提前返回，进入 ObjectCacher 时才在缓存锁内先释放条目再发起刷新。
            ret = rbd_invalidate_cache(self.image)
        # ObjectCacher 再次释放后若无残留便清零状态，有残留则保留刷新错误或在刷新成功时改报 EBUSY。
        if ret < 0:
            raise make_ex(ret, 'error invalidating cache')

    # 返回同一条带中连续映射到一个对象的字节数。
    @requires_not_closed
    def stripe_unit(self):
        """
        Return the stripe unit used for the image.
        """
        cdef uint64_t stripe_unit
        with nogil:
            # 从已打开镜像读取实际布局，创建时省略该项也能查询。
            ret = rbd_get_stripe_unit(self.image, &stripe_unit)
        # 查询失败时不能使用输出参数推导对象边界。
        if ret != 0:
            raise make_ex(ret, 'error getting stripe unit for image %s' % (self.name))
        return stripe_unit

    # 查询每轮条带分布涉及的对象数。
    @requires_not_closed
    def stripe_count(self):
        """
        Return the stripe count used for the image.
        """
        cdef uint64_t stripe_count
        with nogil:
            # 与条带单元相乘可得到一轮覆盖的逻辑字节数。
            ret = rbd_get_stripe_count(self.image, &stripe_count)
        # 返回码单独判错，实际对象数通过输出参数取得。
        if ret != 0:
            raise make_ex(ret, 'error getting stripe count for image %s' % (self.name))
        return stripe_count

    # 获取镜像创建时刻，返回带 UTC 时区的日期对象。
    @requires_not_closed
    def create_timestamp(self):
        """
        Return the create timestamp for the image.
        """
        cdef:
            timespec timestamp
        with nogil:
            # 从原生时间戳取创建时间，转换时只保留整秒。
            ret = rbd_get_create_timestamp(self.image, &timestamp)
        if ret != 0:
            raise make_ex(ret, 'error getting create timestamp for image: %s' % (self.name))
        return datetime.fromtimestamp(timestamp.tv_sec, tz=timezone.utc)

    # 读取镜像记录的访问时间。
    @requires_not_closed
    def access_timestamp(self):
        """
        Return the access timestamp for the image.
        """
        cdef:
            timespec timestamp
        with nogil:
            # 由底层提供访问时间戳，此处不按查询发生时间推算。
            ret = rbd_get_access_timestamp(self.image, &timestamp)
        if ret != 0:
            raise make_ex(ret, 'error getting access timestamp for image: %s' % (self.name))
        return datetime.fromtimestamp(timestamp.tv_sec, tz=timezone.utc)

    # 获取镜像记录的修改时刻。
    @requires_not_closed
    def modify_timestamp(self):
        """
        Return the modify timestamp for the image.
        """
        cdef:
            timespec timestamp
        with nogil:
            # 取修改时间的整秒分量，以 UTC 表示。
            ret = rbd_get_modify_timestamp(self.image, &timestamp)
        if ret != 0:
            raise make_ex(ret, 'error getting modify timestamp for image: %s' % (self.name))
        return datetime.fromtimestamp(timestamp.tv_sec, tz=timezone.utc)

    # 将仍依赖父快照的数据展平到当前镜像。
    @requires_not_closed
    def flatten(self, on_progress=None):
        """
        Flatten clone image (copy all blocks from parent to child)
        :param on_progress: optional progress callback function
        :type on_progress: callback function
        """
        cdef:
            librbd_progress_fn_t _prog_cb = &no_op_progress_callback
            void *_prog_arg = NULL
        # 有进度接收者时将函数和对应对象地址一起交给原生调用。
        if on_progress:
            _prog_cb = &progress_callback
            _prog_arg = <void *>on_progress
        with nogil:
            # 展平由底层执行，等待期间回调可取得解释器锁报告进度。
            ret = rbd_flatten_with_progress(self.image, _prog_cb, _prog_arg)
        if ret < 0:
            raise make_ex(ret, "error flattening %s" % self.name)

    # 请求按指定粒度回收全零区间的空间。
    @requires_not_closed
    def sparsify(self, sparse_size):
        """
        Reclaim space for zeroed image extents
        """
        cdef:
            # 稀疏检测粒度按字节传给原生接口。
            size_t _sparse_size = sparse_size
        with nogil:
            # 交由底层判断哪些范围允许稀疏化，失败时抛出异常。
            ret = rbd_sparsify(self.image, _sparse_size)
        if ret < 0:
            raise make_ex(ret, "error sparsifying %s" % self.name)

    # 请求重建用于跟踪对象存在状态的映射。
    @requires_not_closed
    def rebuild_object_map(self):
        """
        Rebuild the object map for the image HEAD or currently set snapshot
        """
        cdef librbd_progress_fn_t prog_cb = &no_op_progress_callback
        with nogil:
            # 同步等待重建结束，空进度回调不会主动取消。
            ret = rbd_rebuild_object_map(self.image, prog_cb, NULL)
        if ret < 0:
            raise make_ex(ret, "error rebuilding object map %s" % self.name)

    # 旧版子镜像列表只返回未进入回收站的池名和镜像名。
    @requires_not_closed
    def list_children(self):
        """
        List children of the currently set snapshot (set via set_snap()).

        :returns: list - a list of (pool name, image name) tuples
        """
        cdef:
            rbd_linked_image_spec_t *children = NULL
            # 初始容量按十条关联记录计算，成功后改为实际条数。
            size_t num_children = 10

        try:
            # 数量超出预留时按底层告知的条数重新分配。
            while True:
                children = <rbd_linked_image_spec_t*>realloc_chk(
                    children, num_children * sizeof(rbd_linked_image_spec_t))
                with nogil:
                    # 取直接子镜像，返回结构还包含是否在回收站中的标志。
                    ret = rbd_list_children3(self.image, children,
                                             &num_children)
                if ret >= 0:
                    break
                # 除记录空间不足之外的错误立即抛出。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing children.')

            # 过滤回收站记录后才生成旧接口所需的二元组。
            return [(decode_cstr(x.pool_name), decode_cstr(x.image_name)) for x
                    in children[:num_children] if not x.trash]
        finally:
            if children:
                # 清理范围仍覆盖完整原生列表，包括未返回的回收站条目。
                rbd_linked_image_spec_list_cleanup(children, num_children)
                free(children)

    # 返回携带命名空间、编号及回收站状态的直接子镜像迭代器。
    @requires_not_closed
    def list_children2(self):
        """
        Iterate over the children of the image or its snapshot.

        :returns: :class:`ChildIterator`
        """
        return ChildIterator(self)

    # 选择递归查询，让迭代器包含更深层的后代。
    @requires_not_closed
    def list_descendants(self):
        """
        Iterate over the descendants of the image.

        :returns: :class:`ChildIterator`
        """
        return ChildIterator(self, True)

    # 列出显式加锁接口的持有者及共享标签。
    @requires_not_closed
    def list_lockers(self):
        """
        List clients that have locked the image and information
        about the lock.

        :returns: dict - contains the following keys:

                  * ``tag`` - the tag associated with the lock (every
                    additional locker must use the same tag)
                  * ``exclusive`` - boolean indicating whether the
                     lock is exclusive or shared
                  * ``lockers`` - a list of (client, cookie, address)
                    tuples
        """
        cdef:
            # 各列字符串长度独立变化，容量分别按字节维护。
            size_t clients_size = 512, cookies_size = 512
            size_t addrs_size = 512, tag_size = 512
            # 独占标志描述整把锁，客户端、凭据和地址按持有者对应。
            int exclusive = 0
            char *c_clients = NULL
            char *c_cookies = NULL
            char *c_addrs = NULL
            char *c_tag = NULL

        try:
            # 任一列空间不足都重新准备缓冲，重新读取整组持有者。
            while True:
                c_clients = <char *>realloc_chk(c_clients, clients_size)
                c_cookies = <char *>realloc_chk(c_cookies, cookies_size)
                c_addrs = <char *>realloc_chk(c_addrs, addrs_size)
                c_tag = <char *>realloc_chk(c_tag, tag_size)
                with nogil:
                    # 一次获取锁类型、标签和三列记录，避免跨次查询错配。
                    ret = rbd_list_lockers(self.image, &exclusive,
                                           c_tag, &tag_size,
                                           c_clients, &clients_size,
                                           c_cookies, &cookies_size,
                                           c_addrs, &addrs_size)
                if ret >= 0:
                    break
                # 只有底层要求更多空间时才重新读取列表。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing images')
            # 没有持有者时仍返回标签和独占标志，避免拆出虚假的空记录。
            if ret == 0:
                return {
                    'tag': decode_cstr(c_tag),
                    'exclusive': exclusive == 1,
                    'lockers': [],
                }
            # 去掉每列最后的终止符，再按内部空字符拆分各持有者。
            clients = map(decode_cstr, c_clients[:clients_size - 1].split(b'\0'))
            cookies = map(decode_cstr, c_cookies[:cookies_size - 1].split(b'\0'))
            addrs = map(decode_cstr, c_addrs[:addrs_size - 1].split(b'\0'))
            return {
                'tag'       : decode_cstr(c_tag),
                'exclusive' : exclusive == 1,
                # 同一位置的客户端、锁凭据和地址构成一条持锁记录。
                'lockers'   : list(zip(clients, cookies, addrs)),
                }
        finally:
            # 各缓冲独立释放，覆盖部分分配成功后发生异常的情况。
            free(c_clients)
            free(c_cookies)
            free(c_addrs)
            free(c_tag)

    # 通过托管锁接口为当前镜像请求指定模式的所有权。
    @requires_not_closed
    def lock_acquire(self, lock_mode):
        """
        Acquire a managed lock on the image.

        :param lock_mode: lock mode to set
        :type lock_mode: int
        :raises: :class:`ImageBusy` if the lock could not be acquired
        """
        cdef:
            rbd_lock_mode_t _lock_mode = lock_mode
        with nogil:
            # 由 librbd 协调所有权，锁被占用等失败会转换成异常。
            ret = rbd_lock_acquire(self.image, _lock_mode)
        if ret < 0:
            raise make_ex(ret, 'error acquiring lock on image')

    # 主动释放当前客户端持有的托管锁。
    @requires_not_closed
    def lock_release(self):
        """
        Release a managed lock on the image that was previously acquired.
        """
        with nogil:
            # 等待释放操作返回，失败时不能自行假定锁已移交。
            ret = rbd_lock_release(self.image)
        if ret < 0:
            raise make_ex(ret, 'error releasing lock on image')

    # 查询托管锁模式和持有者，当前无人持有时迭代结果为空。
    @requires_not_closed
    def lock_get_owners(self):
        """
        Iterate over the lock owners of an image.

        :returns: :class:`LockOwnerIterator`
        """
        return LockOwnerIterator(self)

    # 按锁模式和持有者标识请求打破托管锁。
    @requires_not_closed
    def lock_break(self, lock_mode, lock_owner):
        """
        Break the image lock held by a another client.

        :param lock_owner: the owner of the lock to break
        :type lock_owner: str
        """
        lock_owner = cstr(lock_owner, 'lock_owner')
        cdef:
            rbd_lock_mode_t _lock_mode = lock_mode
            char *_lock_owner = lock_owner
        with nogil:
            # 目标取自持有者查询，提交时底层仍需核对锁状态。
            ret = rbd_lock_break(self.image, _lock_mode, _lock_owner)
        if ret < 0:
            raise make_ex(ret, 'error breaking lock on image')

    # 按调用者提供的凭据请求显式独占锁。
    @requires_not_closed
    def lock_exclusive(self, cookie):
        """
        Take an exclusive lock on the image.

        :raises: :class:`ImageBusy` if a different client or cookie locked it
                 :class:`ImageExists` if the same client and cookie locked it
        """
        cookie = cstr(cookie, 'cookie')
        cdef char *_cookie = cookie
        with nogil:
            # 此处的凭据还用于后续解锁，区别于托管锁的持有者标识。
            ret = rbd_lock_exclusive(self.image, _cookie)
        if ret < 0:
            raise make_ex(ret, 'error acquiring exclusive lock on image')

    # 使用凭据和共享标签请求显式共享锁。
    @requires_not_closed
    def lock_shared(self, cookie, tag):
        """
        Take a shared lock on the image. The tag must match
        that of the existing lockers, if any.

        :raises: :class:`ImageBusy` if a different client or cookie locked it
                 :class:`ImageExists` if the same client and cookie locked it
        """
        cookie = cstr(cookie, 'cookie')
        tag = cstr(tag, 'tag')
        cdef:
            char *_cookie = cookie
            char *_tag = tag
        with nogil:
            # 标签用于匹配共享锁组，凭据用于区分具体持锁记录。
            ret = rbd_lock_shared(self.image, _cookie, _tag)
        if ret < 0:
            raise make_ex(ret, 'error acquiring shared lock on image')

    # 用加锁时的凭据释放当前客户端的显式锁。
    @requires_not_closed
    def unlock(self, cookie):
        """
        Release a lock on the image that was locked by this rados client.
        """
        cookie = cstr(cookie, 'cookie')
        cdef char *_cookie = cookie
        with nogil:
            # 只有原生解锁成功才能按正常路径返回。
            ret = rbd_unlock(self.image, _cookie)
        if ret < 0:
            raise make_ex(ret, 'error unlocking image')

    # 根据目标客户端和凭据解除指定的显式锁记录。
    @requires_not_closed
    def break_lock(self, client, cookie):
        """
        Release a lock held by another rados client.
        """
        client = cstr(client, 'client')
        cookie = cstr(cookie, 'cookie')
        cdef:
            char *_client = client
            char *_cookie = cookie
        with nogil:
            # 两个标识共同定位持有者，仅传共享标签不足以指定目标。
            ret = rbd_break_lock(self.image, _client, _cookie)
        if ret < 0:
            raise make_ex(ret, 'error unlocking image')

    # 为当前镜像启用复制，缺省采用日志模式。
    @requires_not_closed
    def mirror_image_enable(self, mode=RBD_MIRROR_IMAGE_MODE_JOURNAL):
        """
        Enable mirroring for the image.
        """
        cdef rbd_mirror_image_mode_t c_mode = mode
        with nogil:
            # 模式由单镜像入口设置，不能仅凭池复制范围判断。
            ret = rbd_mirror_image_enable2(self.image, c_mode)
        if ret < 0:
            raise make_ex(ret, 'error enabling mirroring for image %s' % self.name)

    # 请求关闭当前镜像的复制功能。
    @requires_not_closed
    def mirror_image_disable(self, force):
        """
        Disable mirroring for the image.

        :param force: force disabling
        :type force: bool
        """
        cdef bint c_force = force
        with nogil:
            # 是否强制关闭由调用者传入，失败时不会自动提升为强制操作。
            ret = rbd_mirror_image_disable(self.image, c_force)
        if ret < 0:
            raise make_ex(ret, 'error disabling mirroring for image %s' % self.name)

    # 请求将本地副本提升到主角色。
    @requires_not_closed
    def mirror_image_promote(self, force):
        """
        Promote the image to primary for mirroring.

        :param force: force promoting
        :type force: bool
        """
        cdef bint c_force = force
        with nogil:
            # 仅显式传入强制标志时才请求强制提升。
            ret = rbd_mirror_image_promote(self.image, c_force)
        if ret < 0:
            raise make_ex(ret, 'error promoting image %s to primary' % self.name)

    # 请求当前主镜像降级，交由复制机制协调角色变更。
    @requires_not_closed
    def mirror_image_demote(self):
        """
        Demote the image to secondary for mirroring.
        """
        with nogil:
            # 依据同步返回值报告降级结果。
            ret = rbd_mirror_image_demote(self.image)
        if ret < 0:
            raise make_ex(ret, 'error demoting image %s to secondary' % self.name)

    # 要求复制端重新同步当前镜像。
    @requires_not_closed
    def mirror_image_resync(self):
        """
        Flag the image to resync.
        """
        with nogil:
            # 请求成功后仍需通过复制状态了解实际同步进度。
            ret = rbd_mirror_image_resync(self.image)
        if ret < 0:
            raise make_ex(ret, 'error to resync image %s' % self.name)

    # 创建用于复制的快照并取得底层分配的编号。
    @requires_not_closed
    def mirror_image_create_snapshot(self, flags=0):
        """
        Create mirror snapshot.

        :param flags: create snapshot flags
        :type flags: int
        :returns: int - the snapshot Id
        """
        cdef:
            uint32_t _flags = flags
            uint64_t snap_id
        with nogil:
            # 通过单独的输出参数接收编号，返回码表示创建状态。
            ret = rbd_mirror_image_create_snapshot2(self.image, _flags,
                                                    &snap_id)
        if ret < 0:
            raise make_ex(ret, 'error creating mirror snapshot for image %s' %
                          self.name)
        # 仅在创建成功后向上层交付快照编号。
        return snap_id

    # 异步创建复制快照，回调同时接收完成对象和可选编号。
    @requires_not_closed
    def aio_mirror_image_create_snapshot(self, flags, oncomplete):
        """
        Asynchronously create mirror snapshot.

        Raises :class:`InvalidArgument` if the image is not in mirror
        snapshot mode.

        oncomplete will be called with the created snap ID as
        well as the completion:

        oncomplete(completion, snap_id)

        :param flags: create snapshot flags
        :type flags: int
        :param oncomplete: what to do when the read is complete
        :type oncomplete: completion
        :returns: :class:`Completion` - the completion object
        :raises: :class:`InvalidArgument`
        """
        cdef:
            uint32_t _flags = flags
            Completion completion

        # 回调到达后才从提交时提供的输出地址读取编号。
        def oncomplete_(completion_v):
            cdef Completion _completion_v = completion_v
            return_value = _completion_v.get_return_value()
            # 负完成值对应空编号，避免读取失败时未填写的值。
            snap_id = <object>(<uint64_t *>_completion_v.buf)[0] \
                if return_value >= 0 else None
            return oncomplete(_completion_v, snap_id)

        # 让内部闭包先解释编号，再调用用户函数。
        completion = self.__get_completion(oncomplete_)
        # 分配一个可容纳六十四位结果的字节串，buf 字段保存对象指针。
        completion.buf = PyBytes_FromStringAndSize(NULL, sizeof(uint64_t))
        try:
            # 提交前为携带结果的完成对象增加在途引用。
            completion.__persist()
            with nogil:
                # 这里直接转换对象指针作为输出地址，与异步读取字节串内容地址的做法不同。
                ret = rbd_aio_mirror_image_create_snapshot(self.image, _flags,
                                                           <uint64_t *>completion.buf,
                                                           completion.rbd_comp)
            # 立即失败时由当前线程报告，执行结果另由回调解释。
            if ret < 0:
                raise make_ex(ret, 'error creating mirror snapshot for image %s' %
                              self.name)
        except:
            # 提交抛错需撤销保活引用，不能继续等待正常通知。
            completion.__unpersist()
            raise

        return completion

    # 读取当前镜像的全局复制标识、启用状态和主角色标记。
    @requires_not_closed
    def mirror_image_get_info(self):
        """
        Get mirror info for the image.

        :returns: dict - contains the following keys:

            * ``global_id`` (str) - image global id

            * ``state`` (int) - mirror state

            * ``primary`` (bool) - is image primary
        """
        cdef rbd_mirror_image_info_t c_info
        with nogil:
            # 传入结构大小，成功后才解码全局标识。
            ret = rbd_mirror_image_get_info(self.image, &c_info, sizeof(c_info))
        if ret != 0:
            raise make_ex(ret, 'error getting mirror info for image %s' % self.name)
        info = {
            'global_id' : decode_cstr(c_info.global_id),
            'state'     : int(c_info.state),
            'primary'   : c_info.primary,
            }
        # 复制信息已转为字典，释放底层附带的动态内容。
        rbd_mirror_image_get_info_cleanup(&c_info)
        return info

    # 异步查询复制信息，成功时向用户回调传入字典。
    @requires_not_closed
    def aio_mirror_image_get_info(self,  oncomplete):
        """
         Asynchronously get mirror info for the image.

        oncomplete will be called with the returned info as
        well as the completion:

        oncomplete(completion, info)

        :param oncomplete: what to do when get info is complete
        :type oncomplete: completion
        :returns: :class:`Completion` - the completion object
        """
        cdef:
            Completion completion

        # 在回调线程把输出结构转换成独立的 Python 数据。
        def oncomplete_(completion_v):
            cdef:
                Completion _completion_v = completion_v
                rbd_mirror_image_info_t *c_info
            return_value = _completion_v.get_return_value()
            # 仅零状态允许读取原生结构，查询失败交付空值。
            if return_value == 0:
                # 按提交时相同的指针转换方式解释结果。
                c_info = <rbd_mirror_image_info_t *>_completion_v.buf
                info = {
                    'global_id' : decode_cstr(c_info[0].global_id),
                    'state'     : int(c_info[0].state),
                    'primary'   : c_info[0].primary,
                }
                # 字符串已复制，先清理原生信息再交给用户回调。
                rbd_mirror_image_get_info_cleanup(c_info)
            else:
                info = None
            return oncomplete(_completion_v, info)

        # 完成对象保留用于解码复制信息的内部函数。
        completion = self.__get_completion(oncomplete_)
        # 按原生信息结构大小申请字节串，跨越异步调用保存。
        completion.buf = PyBytes_FromStringAndSize(
            NULL, sizeof(rbd_mirror_image_info_t))
        try:
            # 在原生接口可触发通知之前增加回调引用。
            completion.__persist()
            with nogil:
                # 输出参数直接取自 buf 对象指针，此处没有调用 PyBytes_AsString。
                ret = rbd_aio_mirror_image_get_info(
                    self.image, <rbd_mirror_image_info_t *>completion.buf,
                    sizeof(rbd_mirror_image_info_t), completion.rbd_comp)
            # 当前错误检查仅覆盖异步查询的提交阶段。
            if ret != 0:
                raise make_ex(
                    ret, 'error getting mirror info for image %s' % self.name)
        except:
            # 查询未正常交接时归还额外持有的引用。
            completion.__unpersist()
            raise

        return completion

    # 查询当前镜像实际使用的复制模式。
    @requires_not_closed
    def mirror_image_get_mode(self):
        """
        Get mirror mode for the image.

        :returns: int - mirror mode
        """
        cdef rbd_mirror_image_mode_t c_mode
        with nogil:
            # 输出枚举在状态检查通过后转成 Python 整数。
            ret = rbd_mirror_image_get_mode(self.image, &c_mode)
        if ret != 0:
            raise make_ex(ret, 'error getting mirror mode for image %s' % self.name)
        return int(c_mode)

    # 通过完成通知异步返回单镜像复制模式。
    @requires_not_closed
    def aio_mirror_image_get_mode(self,  oncomplete):
        """
         Asynchronously get mirror mode for the image.

        oncomplete will be called with the returned mode as
        well as the completion:

        oncomplete(completion, mode)

        :param oncomplete: what to do when get info is complete
        :type oncomplete: completion
        :returns: :class:`Completion` - the completion object
        """
        cdef:
            Completion completion

        # 从最终状态判断能否读取模式枚举。
        def oncomplete_(completion_v):
            cdef Completion _completion_v = completion_v
            return_value = _completion_v.get_return_value()
            # 非负结果才读取输出地址，失败时以空值代替模式。
            mode = int((<rbd_mirror_image_mode_t *>_completion_v.buf)[0]) \
                if return_value >= 0 else None
            return oncomplete(_completion_v, mode)

        # 先登记负责转换枚举的回调，再准备输出空间。
        completion = self.__get_completion(oncomplete_)
        # 按枚举大小申请字节串并将对象指针存入完成对象。
        completion.buf = PyBytes_FromStringAndSize(
            NULL, sizeof(rbd_mirror_image_mode_t))
        try:
            # 保证提交返回后内部回调仍可访问结果。
            completion.__persist()
            with nogil:
                # 原生模式输出同样直接使用转换后的对象指针。
                ret = rbd_aio_mirror_image_get_mode(
                    self.image, <rbd_mirror_image_mode_t *>completion.buf,
                    completion.rbd_comp)
            # 提交出错立即抛异常，执行出错由完成对象报告。
            if ret != 0:
                raise make_ex(
                    ret, 'error getting mirror mode for image %s' % self.name)
        except:
            # 异常离开前撤销模式查询的在途引用。
            completion.__unpersist()
            raise

        return completion

    # 查询单镜像在本地及远端各站点的复制状态。
    @requires_not_closed
    def mirror_image_get_status(self):
        """
        Get mirror status for the image.

        :returns: dict - contains the following keys:

            * ``name`` (str) - mirror image name

            * ``id`` (str) - mirror image id

            * ``info`` (dict) - mirror image info

            * ``state`` (int) - status mirror state

            * ``description`` (str) - status description

            * ``last_update`` (datetime) - last status update time

            * ``up`` (bool) - is mirroring agent up

            * ``remote_statuses`` (array) -

            *   ``mirror_uuid`` (str) - remote mirror uuid

            *   ``state`` (int) - status mirror state

            *   ``description`` (str) - status description

            *   ``last_update`` (datetime) - last status update time

            *   ``up`` (bool) - is mirroring agent up
        """
        cdef:
            rbd_mirror_image_site_status_t *s_status
            rbd_mirror_image_global_status_t c_status
        try:
            with nogil:
                # 一次获取全局信息和各站点状态数组。
                ret = rbd_mirror_image_get_global_status(self.image, &c_status,
                                                         sizeof(c_status))
            if ret != 0:
                raise make_ex(ret, 'error getting mirror status for image %s' % self.name)

            # 预留本地状态，允许返回结果中只有远端站点。
            local_status = None
            site_statuses = []
            # 逐站点复制状态、描述、UTC 更新时间和在线标志。
            for i in range(c_status.site_statuses_count):
                s_status = &c_status.site_statuses[i]
                site_status = {
                    'state'       : s_status.state,
                    'description' : decode_cstr(s_status.description),
                    'last_update' : datetime.fromtimestamp(s_status.last_update,
                                                           tz=timezone.utc),
                    'up'          : s_status.up,
                    }
                mirror_uuid = decode_cstr(s_status.mirror_uuid)
                # 用空复制标识识别本地站点，其余状态附带远端标识。
                if mirror_uuid == '':
                    local_status = site_status
                else:
                    site_status['mirror_uuid'] = mirror_uuid
                    site_statuses.append(site_status)
            # 将复制角色和启用信息与远端状态列表放入同一结果。
            status = {
                'name': decode_cstr(c_status.name),
                'id'  : self.id(),
                'info': {
                    'global_id' : decode_cstr(c_status.info.global_id),
                    'state'     : int(c_status.info.state),
                    'primary'   : c_status.info.primary,
                    },
                'remote_statuses': site_statuses,
                }
            # 仅在存在本地记录时才合并本地状态字段。
            if local_status:
                status.update(local_status)
        finally:
            # 离开查询块时使用专用接口清理全局状态及其嵌套内容。
            rbd_mirror_image_global_status_cleanup(&c_status)
        return status

    # 查询当前镜像关联的复制实例编号。
    @requires_not_closed
    def mirror_image_get_instance_id(self):
        """
        Get mirror instance id for the image.

        :returns: str - instance id
        """
        cdef:
            int ret = -errno.ERANGE
            size_t size = 32
            char *instance_id = NULL
        try:
            # 从三十二字节开始按回填容量扩展，超过四千零九十六字节停止尝试。
            while ret == -errno.ERANGE and size <= 4096:
                instance_id =  <char *>realloc_chk(instance_id, size)
                with nogil:
                    # 由底层同时回填实例编号及所需长度。
                    ret = rbd_mirror_image_get_instance_id(self.image,
                                                           instance_id, &size)
            # 仍未容纳结果时也按最后一次错误返回。
            if ret != 0:
                raise make_ex(ret,
                              'error getting mirror instance id for image %s' %
                              self.name)
            return decode_cstr(instance_id)
        finally:
            # 释放实例编号缓冲，Python 文本可独立存活。
            free(instance_id)

    # 异步读把结果缓冲保存在完成对象中，回调接收状态和可用数据。
    @requires_not_closed
    def aio_read(self, offset, length, oncomplete, fadvise_flags=0):
        """
        Asynchronously read data from the image

        Raises :class:`InvalidArgument` if part of the range specified is
        outside the image.

        oncomplete will be called with the returned read value as
        well as the completion:

        oncomplete(completion, data_read)

        :param offset: the offset to start reading at
        :type offset: int
        :param length: how many bytes to read
        :type length: int
        :param oncomplete: what to do when the read is complete
        :type oncomplete: completion
        :param fadvise_flags: fadvise flags for this read
        :type fadvise_flags: int
        :returns: :class:`Completion` - the completion object
        :raises: :class:`InvalidArgument`, :class:`IOError`
        """
        cdef:
            # 只把原生地址交给 librbd，拥有该存储的字节串另由完成对象管理。
            char *ret_buf
            # 起点和请求长度按镜像字节计，底层负责裁剪和对象映射。
            uint64_t _offset = offset
            size_t _length = length
            # 读提示与同步入口使用同一套操作标志。
            int _fadvise_flags = fadvise_flags
            Completion completion

        # 在汇总结果可读后，先调整字节串再进入用户回调。
        def oncomplete_(completion_v):
            # 桥接入口已取回提交时的完成对象，其 buf 仍持有供原生读填充的字节串。
            cdef Completion _completion_v = completion_v
            # 成功段和缺失段在完成对象锁内归并，解锁后才扣减计数，其他错误也须等所有段返回。
            return_value = _completion_v.get_return_value()
            # 仅正数短读触发缩容，返回零时仍沿用原先分配的字节串。
            if return_value > 0 and return_value != length:
                # 缩容可能改变对象地址，必须直接更新完成对象持有的指针。
                _PyBytes_Resize(&_completion_v.buf, return_value)
            # 负值对应失败，传入空值而不暴露可能只填充了一部分的缓冲。
            return oncomplete(_completion_v, <object>_completion_v.buf if return_value >= 0 else None)

        # 登记内部回调，使完成时能同时交付状态与数据。
        completion = self.__get_completion(oncomplete_)
        # 分配请求长度的字节串，直到完成对象释放时才归还这一引用。
        completion.buf = PyBytes_FromStringAndSize(NULL, length)
        # 固定本次读取使用的地址，完成前不对字节串做缩容。
        ret_buf = PyBytes_AsString(completion.buf)
        try:
            # 提交前增加在途引用，即使调用者不保存返回值，完成对象也能存活到回调。
            completion.__persist()
            # ImageDispatcher 裁剪后，ImageReadRequest 先登记映射出的对象段数，再逐段交给 ObjectDispatcher。
            # ObjectCacher 在缓存锁内查找并异步转交通知，writearound 则让重叠读等在途写结束后再下发。
            with nogil:
                # 通过校验的零长度读没有对象段，底层仍会排队完成并进入同一回调。
                ret = rbd_aio_read2(self.image, _offset, _length, ret_buf,
                                    completion.rbd_comp, _fadvise_flags)
            # 本版 rbd_aio_read2 返回零，数据池无效时由完成对象报告 -ENODEV，用户回调收到 None。
            if ret < 0:
                raise make_ex(ret, 'error reading %s %ld~%ld' %
                              (self.name, offset, length))
        except:
            # 提交抛错时撤销保活，读缓冲由完成对象析构清理。
            completion.__unpersist()
            raise

        # 返回用于等待和查询的对象，数据通过回调交付。
        return completion

    # 向镜像提交异步写，调用者通过完成值判断最终状态。
    @requires_not_closed
    def aio_write(self, data, offset, oncomplete, fadvise_flags=0):
        """
        Asynchronously write data to the image

        Raises :class:`InvalidArgument` if part of the write would fall outside
        the image.

        oncomplete will be called with the completion:

        oncomplete(completion)

        :param data: the data to be written
        :type data: bytes
        :param offset: the offset to start writing at
        :type offset: int
        :param oncomplete: what to do when the write is complete
        :type oncomplete: completion
        :param fadvise_flags: fadvise flags for this write
        :type fadvise_flags: int
        :returns: :class:`Completion` - the completion object
        :raises: :class:`InvalidArgument`, :class:`IOError`
        """
        cdef:
            # 位置相对镜像起点，数据长度按输入字节数传递。
            uint64_t _offset = offset
            # 此处只借用地址，完成对象未保存 data，允许零拷贝时调用方需保留输入至完成。
            char *_data = data
            size_t _length = len(data)
            # 允许积累脏数据的缓存层会在初始化时禁用零拷贝，访问提示仍随写请求下传。
            int _fadvise_flags = fadvise_flags
            Completion completion

        # 写回调只接收完成对象，不分配异步读使用的输出缓冲。
        completion = self.__get_completion(oncomplete)
        try:
            # 非 None 回调使完成对象保活，这份引用不负责持有输入字节串。
            completion.__persist()
            # 零拷贝时 UserBufferDeleter 额外占一份待完成计数，最后一次释放借用缓冲才归还。
            with nogil:
                # 底层按布局映射对象区间，等到下发对象写时才取得最新的写快照上下文。
                ret = rbd_aio_write2(self.image, _offset, _length, _data,
                                     completion.rbd_comp, _fadvise_flags)
            # 提交入口返回零时，针对快照的写请求仍可能以只读错误完成。
            if ret < 0:
                raise make_ex(ret, 'error writing %s %ld~%ld' %
                              (self.name, offset, _length))
        except:
            # 提交异常没有正常的回调交接，撤销本次附加引用。
            completion.__unpersist()
            raise

        # 异步写成功通常只报告零，跨镜像末尾被裁短时也不会触发同步写的 IncompleteWriteError。
        return completion

    # 提交异步丢弃，镜像区间由底层划分到相应对象。
    @requires_not_closed
    def aio_discard(self, offset, length, oncomplete):
        """
        Asynchronously trim the range from the image. It will be logically
        filled with zeroes.
        """
        cdef:
            # 无需数据指针，只传镜像偏移及字节长度。
            uint64_t _offset = offset
            size_t _length = length
            Completion completion

        # 完成对象关联本次丢弃及其用户通知。
        completion = self.__get_completion(oncomplete)
        try:
            # 先保活再释放解释器锁，允许完成通知与提交返回交错。
            completion.__persist()
            with nogil:
                # 丢弃按对象分发，最终状态由同一完成对象汇总。
                ret = rbd_aio_discard(self.image, _offset, _length,
                                     completion.rbd_comp)
            # 立即失败时附上原镜像区间，便于区分不同在途请求。
            if ret < 0:
                raise make_ex(ret, 'error discarding %s %ld~%ld' %
                              (self.name, offset, _length))
        except:
            # 归还丢弃提交前增加的引用，再向当前线程抛错。
            completion.__unpersist()
            raise

        # 后续通过返回对象等待丢弃结束。
        return completion

    # 异步清零沿用同步清零的厚置备选择。
    @requires_not_closed
    def aio_write_zeroes(self, offset, length, oncomplete, zero_flags = 0):
        """
        Asynchronously Zero the range from the image. By default it will attempt
        to discard/unmap as much space as possible but any unaligned extent
        segments will still be zeroed.
        """
        cdef:
            # 区间以字节表达，调用方不必提供对齐的零数据。
            uint64_t _offset = offset
            size_t _length = length
            # 原生层单独校验写零标志，未知位可使完成值为负。
            int _zero_flags = zero_flags
            Completion completion

        # 即使底层将区间拆成多个写请求，调用方也只接收一个完成对象。
        completion = self.__get_completion(oncomplete)
        try:
            # 保留回调对象直到清零完成或提交失败。
            completion.__persist()
            with nogil:
                # 厚置备按 512 字节对齐，中段至多一块时整段普通写，否则重复写中段并单独写未对齐的两端。
                ret = rbd_aio_write_zeroes(self.image, _offset, _length,
                                           completion.rbd_comp, _zero_flags, 0)
            # 未知清零标志由完成对象报告 -EINVAL，提交入口仍返回零。
            if ret < 0:
                raise make_ex(ret, 'error zeroing %s %ld~%ld' %
                              (self.name, offset, length))
        except:
            # 失败收尾解除在途引用，不重复发起清零。
            completion.__unpersist()
            raise

        # 返回的完成值覆盖整个清零操作。
        return completion

    # 异步发起用户刷新，调用返回时刷新可能仍在进行。
    @requires_not_closed
    def aio_flush(self, oncomplete):
        """
        Asynchronously wait until all writes are fully flushed if caching is
        enabled.
        """
        # 单独建立刷新完成对象，以便与先前各笔写的结果区分。
        cdef Completion completion = self.__get_completion(oncomplete)
        try:
            # 提交前持有回调对象，完成通知负责正常归还。
            completion.__persist()
            with nogil:
                # 底层等待相关在途操作后向对象分发层发送刷新请求。
                ret = rbd_aio_flush(self.image, completion.rbd_comp)
            # writearound 可提前应答写入，之后发现的写错误会留给刷新完成值报告。
            if ret < 0:
                raise make_ex(ret, 'error flushing')
        except:
            # 提交异常立即归还额外引用，保留原始异常。
            completion.__unpersist()
            raise

        # 返回等待入口，调用者需在完成后确认刷新结果。
        return completion

    # 从打开的镜像按键查询元数据。
    @requires_not_closed
    def metadata_get(self, key):
        """
        Get image metadata for the given key.

        :param key: metadata key
        :type key: str
        :returns: str - metadata value
        """
        key = cstr(key, 'key')
        cdef:
            char *_key = key
            size_t size = 4096
            char *value = NULL
            int ret
        try:
            # 值超过预留字节数时按原生接口回填的容量重试。
            while True:
                value = <char *>realloc_chk(value, size)
                with nogil:
                    # 读取范围限定在当前镜像，键不自动附加配置前缀。
                    ret = rbd_metadata_get(self.image, _key, value, &size)
                if ret != -errno.ERANGE:
                    break
            # 缺键转换成 KeyError，其他读失败保留底层错误类型。
            if ret == -errno.ENOENT:
                raise KeyError('no metadata %s for image %s' % (key, self.name))
            if ret != 0:
                raise make_ex(ret, 'error getting metadata %s for image %s' %
                              (key, self.name))
            return decode_cstr(value)
        finally:
            # 无论成功还是异常都归还元数据缓冲。
            free(value)

    # 在当前镜像中设置指定元数据键值。
    @requires_not_closed
    def metadata_set(self, key, value):
        """
        Set image metadata for the given key.

        :param key: metadata key
        :type key: str
        :param value: metadata value
        :type value: str
        """
        key = cstr(key, 'key')
        value = cstr(value, 'value')
        cdef:
            char *_key = key
            char *_value = value
        with nogil:
            # 将编码后的键和值一次交给镜像元数据接口。
            ret = rbd_metadata_set(self.image, _key, _value)

        if ret != 0:
            raise make_ex(ret, 'error setting metadata %s for image %s' %
                          (key, self.name))

    # 按完整键名删除镜像元数据。
    @requires_not_closed
    def metadata_remove(self, key):
        """
        Remove image metadata for the given key.

        :param key: metadata key
        :type key: str
        """
        key = cstr(key, 'key')
        cdef:
            char *_key = key
        with nogil:
            # 只删除当前镜像中的记录，不影响同名池元数据。
            ret = rbd_metadata_remove(self.image, _key)

        # 对不存在的键抛出映射异常。
        if ret == -errno.ENOENT:
            raise KeyError('no metadata %s for image %s' % (key, self.name))
        if ret != 0:
            raise make_ex(ret, 'error removing metadata %s for image %s' %
                          (key, self.name))

    # 分页枚举镜像元数据，后续取页仍需保持镜像打开。
    @requires_not_closed
    def metadata_list(self):
        """
        List image metadata.

        :returns: :class:`MetadataIterator`
        """
        return MetadataIterator(self)

    # 返回当前登记的镜像观察者及其通知标识。
    @requires_not_closed
    def watchers_list(self):
        """
        List image watchers.

        :returns: :class:`WatcherIterator`
        """
        return WatcherIterator(self)

    # 列出镜像可见的配置及各值所属层级。
    @requires_not_closed
    def config_list(self):
        """
        List image-level config overrides.

        :returns: :class:`ConfigImageIterator`
        """
        return ConfigImageIterator(self)

    # 以特定前缀写入单镜像配置覆盖项。
    @requires_not_closed
    def config_set(self, key, value):
        """
        Set an image-level configuration override.

        :param key: key
        :type key: str
        :param value: value
        :type value: str
        """
        # 调用者传入原始配置名，绑定负责生成元数据键。
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        value = cstr(value, 'value')
        cdef:
            char *_key = conf_key
            char *_value = value
        with nogil:
            # 通过镜像元数据接口保存，不直接操作缓存分发对象。
            ret = rbd_metadata_set(self.image, _key, _value)

        if ret != 0:
            raise make_ex(ret, 'error setting config %s for image %s' %
                          (key, self.name))

    # 读取当前镜像显式保存的配置值。
    @requires_not_closed
    def config_get(self, key):
        """
        Get an image-level configuration override.

        :param key: key
        :type key: str
        :returns: str - value
        """
        # 按写入时的前缀规则构造查询键。
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        cdef:
            char *_key = conf_key
            size_t size = 4096
            char *value = NULL
            int ret
        try:
            # 从预留容量开始，仅在值过长时调整空间并重读。
            while True:
                value = <char *>realloc_chk(value, size)
                with nogil:
                    # 返回底层元数据的文本值，未进行配置类型转换。
                    ret = rbd_metadata_get(self.image, _key, value, &size)
                if ret != -errno.ERANGE:
                    break
            # 没有单镜像记录时报告缺键，无法据此断定没有池级配置。
            if ret == -errno.ENOENT:
                raise KeyError('no config %s for image %s' % (key, self.name))
            if ret != 0:
                raise make_ex(ret, 'error getting config %s for image %s' %
                              (key, self.name))
            return decode_cstr(value)
        finally:
            # 解码和异常路径共用临时值缓冲的清理。
            free(value)

    # 取消当前镜像上指定配置的覆盖值。
    @requires_not_closed
    def config_remove(self, key):
        """
        Remove an image-level configuration override.

        :param key: key
        :type key: str
        """
        # 限定删除带配置前缀的键，保留同名普通元数据。
        conf_key = 'conf_' + key
        conf_key = cstr(conf_key, 'key')
        cdef:
            char *_key = conf_key
        with nogil:
            # 删除当前镜像记录，不修改池级配置。
            ret = rbd_metadata_remove(self.image, _key)

        # 缺少该覆盖项时通知调用者键不存在。
        if ret == -errno.ENOENT:
            raise KeyError('no config %s for image %s' % (key, self.name))
        if ret != 0:
            raise make_ex(ret, 'error removing config %s for image %s' %
                          (key, self.name))

    # 根据快照编号判断附加信息所属的命名空间。
    @requires_not_closed
    def snap_get_namespace_type(self, snap_id):
        """
        Get the snapshot namespace type.
        :param snap_id: the snapshot id of a snap shot
        :type key: int
        """
        cdef:
            rbd_snap_namespace_type_t namespace_type
            uint64_t _snap_id = snap_id
        with nogil:
            # 类型枚举用于选择组、回收站或复制专用查询。
            ret = rbd_snap_get_namespace_type(self.image, _snap_id, &namespace_type)
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot namespace type for image: %s, snap_id: %d' % (self.name, snap_id))

        return namespace_type

    # 读取成员快照对应的组和组快照名称。
    @requires_not_closed
    def snap_get_group_namespace(self, snap_id):
        """
        get the group namespace details.
        :param snap_id: the snapshot id of the group snapshot
        :type key: int
        :returns: dict - contains the following keys:

            * ``pool`` (int) - pool id

            * ``name`` (str) - group name

            * ``snap_name`` (str) - group snap name
        """
        cdef:
            rbd_snap_group_namespace_t group_namespace
            uint64_t _snap_id = snap_id
        with nogil:
            # 按成员快照编号获取关联组所在池及命名信息。
            ret = rbd_snap_get_group_namespace(self.image, _snap_id,
                                               &group_namespace,
                                               sizeof(rbd_snap_group_namespace_t))
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot group namespace for image: %s, snap_id: %d' % (self.name, snap_id))

        # 先把组名称和组快照名复制到 Python 字典。
        info = {
                'pool' : group_namespace.group_pool,
                'name' : decode_cstr(group_namespace.group_name),
                'snap_name' : decode_cstr(group_namespace.group_snap_name)
            }
        # 以查询时相同的结构大小释放原生组命名空间数据。
        rbd_snap_group_namespace_cleanup(&group_namespace,
                                         sizeof(rbd_snap_group_namespace_t))
        return info

    # 查询进入回收站前的快照名称和命名空间。
    @requires_not_closed
    def snap_get_trash_namespace(self, snap_id):
        """
        get the trash namespace details.
        :param snap_id: the snapshot id of the trash snapshot
        :type key: int
        :returns: dict - contains the following keys:

            * ``original_namespace_type`` (int) - original snap namespace type

            * ``original_name`` (str) - original snap name
        """
        cdef:
            rbd_snap_trash_namespace_t trash_snap
            uint64_t _snap_id = snap_id
        with nogil:
            # 通过当前编号定位回收站快照，原始标识从输出结构读取。
            ret = rbd_snap_get_trash_namespace2(self.image, _snap_id,
                                                &trash_snap, sizeof(trash_snap))
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot trash '
                               'namespace for image: %s, snap_id: %d' %
                               (self.name, snap_id))
        # 同时保留原命名空间类型，避免只凭原名称推断快照用途。
        result = {
            'original_namespace_type' : trash_snap.original_namespace_type,
            'original_name' : decode_cstr(trash_snap.original_name)
            }
        # 释放回收站结构持有的名称字符串。
        rbd_snap_trash_namespace_cleanup(&trash_snap, sizeof(trash_snap))
        return result

    # 读取复制快照状态、关联对端及复制进度。
    @requires_not_closed
    def snap_get_mirror_namespace(self, snap_id):
        """
        get the mirror namespace details.
        :param snap_id: the snapshot id of the mirror snapshot
        :type key: int
        :returns: dict - contains the following keys:

            * ``state`` (int) - the snapshot state

            * ``mirror_peer_uuids`` (list) - mirror peer uuids

            * ``complete`` (bool) - True if snapshot is complete

            * ``primary_mirror_uuid`` (str) - primary mirror uuid

            * ``primary_snap_id`` (int) - primary snapshot Id

            *  ``last_copied_object_number`` (int) - last copied object number
        """
        cdef:
            rbd_snap_mirror_namespace_t sn
            uint64_t _snap_id = snap_id
        with nogil:
            # 原生查询回填对端串、主端快照位置与完成标志。
            ret = rbd_snap_get_mirror_namespace(
                self.image, _snap_id, &sn,
                sizeof(rbd_snap_mirror_namespace_t))
        if ret != 0:
            raise make_ex(ret, 'error getting snapshot mirror '
                               'namespace for image: %s, snap_id: %d' %
                               (self.name, snap_id))
        uuids = []
        # 对端标识按空字符分隔，指针从首条记录开始。
        cdef char *p = sn.mirror_peer_uuids
        # 以回填的对端数限定遍历，避免越过最后一个标识。
        for i in range(sn.mirror_peer_uuids_count):
            uuid = decode_cstr(p)
            uuids.append(uuid)
            # 标识是 ASCII 字符串，越过正文和一个终止字节定位下一条。
            p += len(uuid) + 1
        # 末次复制对象编号与是否已完成分别保留，不能只凭编号判断完成。
        info = {
                'state' : sn.state,
                'mirror_peer_uuids' : uuids,
                'complete' : sn.complete,
                'primary_mirror_uuid' : decode_cstr(sn.primary_mirror_uuid),
                'primary_snap_id' : sn.primary_snap_id,
                'last_copied_object_number' : sn.last_copied_object_number,
            }
        # 对端列表和主端标识已复制，释放原生命名空间资源。
        rbd_snap_mirror_namespace_cleanup(
            &sn, sizeof(rbd_snap_mirror_namespace_t))
        return info

    # 为镜像创建指定版本的加密格式，算法缺省选择 AES256。
    @requires_not_closed
    def encryption_format(self, format, passphrase,
                          cipher_alg=RBD_ENCRYPTION_ALGORITHM_AES256):
        passphrase = cstr(passphrase, "passphrase")
        cdef rbd_encryption_format_t _format = format
        cdef rbd_encryption_luks1_format_options_t _luks1_opts
        cdef rbd_encryption_luks2_format_options_t _luks2_opts
        # 同步调用期间借用口令地址，另传长度以保留内嵌零字节。
        cdef char* _passphrase = passphrase

        # 格式化必须选定具体版本，第一版使用自己的选项结构。
        if (format == RBD_ENCRYPTION_FORMAT_LUKS1):
            _luks1_opts.alg = cipher_alg
            _luks1_opts.passphrase = _passphrase
            _luks1_opts.passphrase_size = len(passphrase)
            with nogil:
                # 将算法、口令及第一版结构大小交给格式化入口。
                ret = rbd_encryption_format(self.image, _format, &_luks1_opts,
                                            sizeof(_luks1_opts))
            if ret != 0:
                raise make_ex(
                    ret,
                    'error formatting image %s with format luks1' % self.name)
        # 第二版使用匹配的参数类型，不能混用另一版本的结构大小。
        elif (format == RBD_ENCRYPTION_FORMAT_LUKS2):
            _luks2_opts.alg = cipher_alg
            _luks2_opts.passphrase = _passphrase
            _luks2_opts.passphrase_size = len(passphrase)
            with nogil:
                # 同步等待第二版格式化结果，失败按原生错误码报告。
                ret = rbd_encryption_format(self.image, _format, &_luks2_opts,
                                            sizeof(_luks2_opts))
            if ret != 0:
                raise make_ex(
                    ret,
                    'error formatting image %s with format luks2' % self.name)
        # 泛型识别只用于加载，其他格式在本地拒绝。
        else:
            raise make_ex(-errno.ENOTSUP, 'Unsupported encryption format')

    # 加载镜像已有的加密格式，供后续读写使用。
    @requires_not_closed
    def encryption_load(self, format, passphrase):
        passphrase = cstr(passphrase, "passphrase")
        cdef rbd_encryption_format_t _format = format
        cdef rbd_encryption_luks1_format_options_t _luks1_opts
        cdef rbd_encryption_luks2_format_options_t _luks2_opts
        cdef rbd_encryption_luks_format_options_t _luks_opts
        cdef char* _passphrase = passphrase

        # 显式指定第一版时准备相应的口令参数。
        if (format == RBD_ENCRYPTION_FORMAT_LUKS1):
            _luks1_opts.passphrase = _passphrase
            _luks1_opts.passphrase_size = len(passphrase)
            with nogil:
                # 按第一版结构传入地址和字节大小，格式不匹配时由底层报错。
                ret = rbd_encryption_load(self.image, _format, &_luks1_opts,
                                          sizeof(_luks1_opts))
            if ret != 0:
                raise make_ex(
                    ret,
                    ('error loading encryption on image %s '
                     'with format luks1') % self.name)
        # 指定第二版时保留同样的口令长度约定。
        elif (format == RBD_ENCRYPTION_FORMAT_LUKS2):
            _luks2_opts.passphrase = _passphrase
            _luks2_opts.passphrase_size = len(passphrase)
            with nogil:
                # 加载已有第二版元数据，不重新选择格式化算法。
                ret = rbd_encryption_load(self.image, _format, &_luks2_opts,
                                          sizeof(_luks2_opts))
            if ret != 0:
                raise make_ex(
                    ret,
                    ('error loading encryption on image %s '
                     'with format luks2') % self.name)
        # 泛型格式允许底层识别已有的 LUKS 版本。
        elif (format == RBD_ENCRYPTION_FORMAT_LUKS):
            _luks_opts.passphrase = _passphrase
            _luks_opts.passphrase_size = len(passphrase)
            with nogil:
                # 使用泛型选项尺寸，交由底层完成格式识别和加载。
                ret = rbd_encryption_load(self.image, _format, &_luks_opts,
                                          sizeof(_luks_opts))
            if ret != 0:
                raise make_ex(
                    ret,
                    ('error loading encryption on image %s '
                     'with format luks') % self.name)
        # 未识别的格式不向原生加载函数传递未知布局。
        else:
            raise make_ex(-errno.ENOTSUP, 'Unsupported encryption format')

    # 一次加载多组加密说明，按调用方顺序构造原生数组。
    @requires_not_closed
    def encryption_load2(self, specs):
        cdef rbd_encryption_spec_t *_specs
        cdef rbd_encryption_luks1_format_options_t* _luks1_opts
        cdef rbd_encryption_luks2_format_options_t* _luks2_opts
        cdef rbd_encryption_luks_format_options_t* _luks_opts
        # 数量按说明条目计，区别于每项选项的字节长度。
        cdef size_t spec_count = len(specs)

        # 为整组说明分配连续数组，具体版本的选项另行分配。
        _specs = <rbd_encryption_spec_t *>malloc(len(specs) *
                                                 sizeof(rbd_encryption_spec_t))
        # 外层分配失败时尚无任何单项需要回收。
        if _specs == NULL:
            raise MemoryError("malloc failed")

        # 保留所有编码后的口令，避免循环换项时原生指针失效。
        passphrases = []
        # 预先清空所有选项指针，允许中途失败时统一遍历清理。
        memset(<void *>_specs, 0, len(specs) * sizeof(rbd_encryption_spec_t))
        try:
            # 逐项取出格式和口令，原数组下标决定提交顺序。
            for i in range(len(specs)):
                format, passphrase = specs[i]
                # 先转换为字节串，使下方长度对应实际传入的字节数。
                passphrase = cstr(passphrase, "specs[%d][1]" % i)
                # if the passphrase is specified as a string, cstr() converts
                # it to a bytes object which needs to stay alive for the entire
                # duration of the call, not just the current loop iteration
                passphrases.append(passphrase)
                _specs[i].format = format
                # 第一版单独分配参数，成功后登记到当前说明。
                if (format == RBD_ENCRYPTION_FORMAT_LUKS1):
                    _luks1_opts = <rbd_encryption_luks1_format_options_t *>malloc(
                        sizeof(rbd_encryption_luks1_format_options_t))
                    # 本项分配失败会进入统一清理，先前登记的选项仍可找到。
                    if _luks1_opts == NULL:
                        raise MemoryError("malloc failed")
                    _luks1_opts.passphrase = passphrase
                    _luks1_opts.passphrase_size = len(passphrase)
                    # 将选项地址和对应结构大小成对记录。
                    _specs[i].opts = <rbd_encryption_options_t> _luks1_opts
                    _specs[i].opts_size = sizeof(
                    rbd_encryption_luks1_format_options_t)
                # 第二版需要自己的参数空间，不能复用上一项的地址。
                elif (format == RBD_ENCRYPTION_FORMAT_LUKS2):
                    _luks2_opts = <rbd_encryption_luks2_format_options_t *>malloc(
                        sizeof(rbd_encryption_luks2_format_options_t))
                    # 分配结果为空时停止处理后续说明。
                    if _luks2_opts == NULL:
                        raise MemoryError("malloc failed")
                    _luks2_opts.passphrase = passphrase
                    _luks2_opts.passphrase_size = len(passphrase)
                    # 当前项记录第二版参数指针和实际大小。
                    _specs[i].opts = <rbd_encryption_options_t> _luks2_opts
                    _specs[i].opts_size = sizeof(
                    rbd_encryption_luks2_format_options_t)
                # 泛型说明按自动识别版本所需的参数布局分配。
                elif (format == RBD_ENCRYPTION_FORMAT_LUKS):
                    _luks_opts = <rbd_encryption_luks_format_options_t *>malloc(
                        sizeof(rbd_encryption_luks_format_options_t))
                    # 找不到可用内存时由外层清理已登记的各项。
                    if _luks_opts == NULL:
                        raise MemoryError("malloc failed")
                    _luks_opts.passphrase = passphrase
                    _luks_opts.passphrase_size = len(passphrase)
                    # 保存泛型选项及其尺寸，供原生接口按格式解读。
                    _specs[i].opts = <rbd_encryption_options_t> _luks_opts
                    _specs[i].opts_size = sizeof(
                    rbd_encryption_luks_format_options_t)
                # 任一格式不受支持时整组都不会提交。
                else:
                    raise make_ex(
                        -errno.ENOTSUP,
                        'specs[%d][0]: Unsupported encryption format' % i)
            with nogil:
                # 所有指针准备完成后一次提交，等待返回才可释放参数数组。
                ret = rbd_encryption_load2(self.image, _specs, spec_count)
            if ret != 0:
                raise make_ex(
                    ret,
                    'error loading encryption on image %s' % self.name)
        finally:
            # 遍历整个已清零的说明数组，兼容只构造了前几项的异常路径。
            for i in range(len(specs)):
                # 只释放已登记的选项空间，口令字节串仍由 Python 管理。
                if _specs[i].opts != NULL:
                    free(_specs[i].opts)
            # 先回收内层结构，再释放承载这些指针的外层数组。
            free(_specs)


# 为结构化镜像列表保存一次查询得到的编号与名称。
cdef class ImageIterator(object):
    """
    Iterator over RBD images in a pool

    Yields a dictionary containing information about the images

    Keys are:

    * ``id`` (str) - image id

    * ``name`` (str) - image name
    """
    # 借用调用方提供的池句柄完成列表查询。
    cdef rados_ioctx_t ioctx
    # 外层镜像记录数组由迭代器分配，内层字符串由原生接口提供。
    cdef rbd_image_spec_t *images
    # 传入数组容量，成功时改为实际镜像数。
    cdef size_t num_images

    # 构造阶段尝试一次取齐镜像，迭代阶段不再发起查询。
    def __init__(self, ioctx):
        self.ioctx = convert_ioctx(ioctx)
        self.images = NULL
        self.num_images = 1024
        # 初次预留一千零二十四项，空间不足按回填条数扩大。
        while True:
            self.images = <rbd_image_spec_t*>realloc_chk(
                self.images, self.num_images * sizeof(rbd_image_spec_t))
            with nogil:
                # 每个镜像同时返回名称和编号，避免逐个打开查询。
                ret = rbd_list2(self.ioctx, self.images, &self.num_images)
            if ret >= 0:
                break
            # 非容量错误先清零有效数再抛错，析构不会遍历未填充的条目。
            elif ret != -errno.ERANGE:
                self.num_images = 0
                raise make_ex(ret, 'error listing images.')

    # 只转换本次成功返回的镜像记录。
    def __iter__(self):
        for i in range(self.num_images):
            yield {
                'id'   : decode_cstr(self.images[i].id),
                'name' : decode_cstr(self.images[i].name)
                }

    # 归还各条记录内的字符串，再释放镜像数组。
    def __dealloc__(self):
        if self.images:
            rbd_image_spec_list_cleanup(self.images, self.num_images)
            free(self.images)


# 保存托管锁查询到的锁模式及对应持有者。
cdef class LockOwnerIterator(object):
    """
    Iterator over managed lock owners for an image

    Yields a dictionary containing information about the image's lock

    Keys are:

    * ``mode`` (int) - active lock mode

    * ``owner`` (str) - lock owner name
    """

    cdef:
        # 锁模式由本批持有者共同使用。
        rbd_lock_mode_t lock_mode
        # 原生字符串数组按持有者逐项索引。
        char **lock_owners
        # 容量和实际持有者数共用一个参数。
        size_t num_lock_owners
        # 持有镜像包装对象，避免查询过程中对象被回收。
        object image

    # 只有打开的镜像才能用来查询托管锁。
    def __init__(self, Image image):
        image.require_not_closed()

        self.image = image
        self.lock_owners = NULL
        self.num_lock_owners = 8
        # 从八个指针开始申请空间，必要时按底层要求扩展。
        while True:
            self.lock_owners = <char**>realloc_chk(self.lock_owners,
                                                   self.num_lock_owners *
                                                   sizeof(char*))
            with nogil:
                # 锁模式和所有者列表来自同一次查询，结果不会随持锁变化自动更新。
                ret = rbd_lock_get_owners(image.image, &self.lock_mode,
                                          self.lock_owners,
                                          &self.num_lock_owners)
            if ret >= 0:
                break
            # 在此接口中未找到持有者等价于空列表，允许正常结束。
            elif ret == -errno.ENOENT:
                self.num_lock_owners = 0
                break
            # 容量不足保留回填数量重试，其他错误不留下有效记录。
            elif ret != -errno.ERANGE:
                self.num_lock_owners = 0
                raise make_ex(ret, 'error listing lock owners for image %s' % image.name)

    # 将每个持有者标识与本次查询的锁模式一起交付。
    def __iter__(self):
        for i in range(self.num_lock_owners):
            yield {
                'mode'  : int(self.lock_mode),
                'owner' : decode_cstr(self.lock_owners[i]),
                }

    # 先按有效数清理各持有者字符串，再释放指针表。
    def __dealloc__(self):
        if self.lock_owners:
            rbd_lock_get_owners_cleanup(self.lock_owners, self.num_lock_owners)
            free(self.lock_owners)

# 在打开的镜像上按键分页读取元数据。
cdef class MetadataIterator(object):
    """
    Iterator over metadata list for an image.

    Yields ``(key, value)`` tuple.

    * ``key`` (str) - metadata key
    * ``value`` (str) - metadata value
    """

    cdef:
        # 保持包装对象存活，并在翻页前检查是否被显式关闭。
        cdef object image
        # 原生镜像句柄沿用首次查询时的值。
        rbd_image_t c_image
        # 游标是独立分配的末键副本，跨页保留。
        char *last_read
        # 单页上限以键值对数计。
        uint64_t max_read
        # 保存当前页的 Python 键值对，释放原始缓冲后仍可迭代。
        object next_chunk

    # 构造时检查句柄有效性，从空键开始读取首页。
    def __init__(self, Image image):
        image.require_not_closed()

        self.image = image
        self.c_image = image.image
        self.last_read = strdup("")
        self.max_read = 32
        # 预先读取最多三十二项，空页使首次遍历直接结束。
        self.get_next_chunk()

    # 消费完一页再决定是否继续原生查询。
    def __iter__(self):
        while len(self.next_chunk) > 0:
            for pair in self.next_chunk:
                yield pair
            # 配对后的数量不足上限时视为最后一页。
            if len(self.next_chunk) < self.max_read:
                break
            self.get_next_chunk()

    # 迭代终止后只需手动回收独立的键游标。
    def __dealloc__(self):
        if self.last_read:
            free(self.last_read)

    # 沿上次记录的末键查询下一批镜像元数据。
    def get_next_chunk(self):
        # 两页之间调用者可能已关闭镜像，重新取页前必须复查。
        self.image.require_not_closed()

        cdef:
            # 键和值分别从四千零九十六字节起步，按各自所需空间增长。
            char *c_keys = NULL
            size_t keys_size = 4096
            char *c_vals = NULL
            size_t vals_size = 4096
        try:
            # 容量不足时保留同一游标，直到完整读入这一批。
            while True:
                c_keys = <char *>realloc_chk(c_keys, keys_size)
                c_vals = <char *>realloc_chk(c_vals, vals_size)
                with nogil:
                    # 请求上限控制记录数，两个长度地址各自报告所需字节数。
                    ret = rbd_metadata_list(self.c_image, self.last_read,
                                            self.max_read, c_keys, &keys_size,
                                            c_vals, &vals_size)
                if ret >= 0:
                    break
                # 其他错误立即带镜像名抛出，避免将失败当成末页。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, 'error listing metadata for image %s' %
                                  self.image.name)
            # 键和值分别按空字符拆分并过滤空项，空值可能使位置对应关系改变。
            keys = [decode_cstr(key) for key in
                        c_keys[:keys_size].split(b'\0') if key]
            vals = [decode_cstr(val) for val in
                        c_vals[:vals_size].split(b'\0') if val]
            # 非空键列表才允许提取末键，另行复制以跨过缓冲释放。
            if len(keys) > 0:
                last_read = cstr(keys[-1], 'last_read')
                free(self.last_read)
                self.last_read = strdup(last_read)
            # 按较短一列的长度配对，结果数量也参与末页判断。
            self.next_chunk = list(zip(keys, vals))
        finally:
            # 两列数据均已转换，异常退出时也释放原生空间。
            free(c_keys)
            free(c_vals)

# 获取快照基本记录，按需补查各命名空间专有的内容。
cdef class SnapIterator(object):
    """
    Iterator over snapshot info for an image.

    Yields a dictionary containing information about a snapshot.

    Keys are:

    * ``id`` (int) - numeric identifier of the snapshot

    * ``size`` (int) - size of the image at the time of snapshot (in bytes)

    * ``name`` (str) - name of the snapshot

    * ``namespace`` (int) - enum for snap namespace

    * ``group`` (dict) - optional for group namespace snapshots

    * ``trash`` (dict) - optional for trash namespace snapshots

    * ``mirror`` (dict) - optional for mirror namespace snapshots
    """

    # 底层填入快照编号、容量及动态分配的名称。
    cdef rbd_snap_info_t *snaps
    # 列表调用前是容量，成功后改用返回值作为有效条数。
    cdef int num_snaps
    # 保留镜像供迭代时继续按编号查询附加信息。
    cdef object image

    # 检查镜像尚未关闭，再准备快照列表。
    def __init__(self, Image image):
        image.require_not_closed()

        self.image = image
        self.snaps = NULL
        self.num_snaps = 10
        # 以十项开始尝试，容量不够时采用底层要求的条目数。
        while True:
            self.snaps = <rbd_snap_info_t*>realloc_chk(self.snaps,
                                                       self.num_snaps *
                                                       sizeof(rbd_snap_info_t))
            with nogil:
                # 原生快照列表同时接收缓冲区和容量地址。
                ret = rbd_snap_list(image.image, self.snaps, &self.num_snaps)
            if ret >= 0:
                # 返回值才是要交付的快照数，避免把结束标记作为快照。
                self.num_snaps = ret
                break
            # 非容量错误直接终止构造，不继续访问快照数组。
            elif ret != -errno.ERANGE:
                raise make_ex(ret, 'error listing snapshots for image %s' % image.name)

    # 逐个快照生成基本字段，再按命名空间选择补查操作。
    def __iter__(self):
        for i in range(self.num_snaps):
            s = {
                'id'   : self.snaps[i].id,
                'size' : self.snaps[i].size,
                'name' : decode_cstr(self.snaps[i].name),
                # 类型查询在后面的异常捕获范围外，失败会中断迭代。
                'namespace' : self.image.snap_get_namespace_type(self.snaps[i].id)
                }
            # 组快照额外查询所属组和组快照名称。
            if s['namespace'] == RBD_SNAP_NAMESPACE_TYPE_GROUP:
                try:
                    group = self.image.snap_get_group_namespace(self.snaps[i].id)
                # 补查失败时保留快照基本信息，将组详情置空。
                except:
                    group = None
                s['group'] = group
            # 回收站快照尝试取回删除前的名称和命名空间。
            elif s['namespace'] == RBD_SNAP_NAMESPACE_TYPE_TRASH:
                try:
                    trash = self.image.snap_get_trash_namespace(self.snaps[i].id)
                # 无法恢复原始信息时仍交付当前回收站记录。
                except:
                    trash = None
                s['trash'] = trash
            # 复制快照另查主端、关联对端和复制进度。
            elif s['namespace'] == RBD_SNAP_NAMESPACE_TYPE_MIRROR:
                try:
                    mirror = self.image.snap_get_mirror_namespace(
                        self.snaps[i].id)
                # 复制详情不可用时返回空字段，不丢弃整个快照。
                except:
                    mirror = None
                s['mirror'] = mirror
            yield s

    # 由快照列表专用结束函数释放名称，再释放记录数组。
    def __dealloc__(self):
        if self.snaps:
            rbd_snap_list_end(self.snaps)
            free(self.snaps)

# 一次取得回收站条目，迭代时转成带来源和期限的记录。
cdef class TrashIterator(object):
    """
    Iterator over trash entries.

    Yields a dictionary containing trash info of an image.

    Keys are:

        * `id` (str) - image id

        * `name` (str) - image name

        * `source` (str) - source of deletion

        * `deletion_time` (datetime) - time of deletion

        * `deferment_end_time` (datetime) - time that an image is allowed to be
                                            removed from trash
    """

    cdef:
        # 原生池上下文决定查询哪个回收站。
        rados_ioctx_t ioctx
        # 初始存放条目容量，查询成功后限定有效下标。
        size_t num_entries
        # 保存条目数组，内含名称、编号和两个时间点。
        rbd_trash_image_info_t *entries

    # 初始为一千零二十四个条目预留空间。
    def __init__(self, ioctx):
        self.ioctx = convert_ioctx(ioctx)
        self.num_entries = 1024
        self.entries = NULL
        # 当回收站条目更多时按最新所需数量重新分配。
        while True:
            self.entries = <rbd_trash_image_info_t*>realloc_chk(self.entries,
                                                                self.num_entries *
                                                                sizeof(rbd_trash_image_info_t))
            with nogil:
                # 同一次调用读取记录并更新条目数。
                ret = rbd_trash_list(self.ioctx, self.entries, &self.num_entries)
            if ret >= 0:
                break
            # 非容量错误清零条目数，避免析构解读未填充记录。
            elif ret != -errno.ERANGE:
                self.num_entries = 0
                raise make_ex(ret, 'error listing trash entries')

    # 用原生来源枚举作下标，保持与单条回收站查询一致。
    __source_string = ['USER', 'MIRRORING', 'MIGRATION', 'REMOVING',
                       'USER_PARENT']

    # 每条记录保留原镜像编号，便于恢复或彻底删除。
    def __iter__(self):
        for i in range(self.num_entries):
            yield {
                'id'          : decode_cstr(self.entries[i].id),
                'name'        : decode_cstr(self.entries[i].name),
                'source'      : TrashIterator.__source_string[self.entries[i].source],
                # 移入时刻和延迟删除截止时刻分别转换成 UTC 时间。
                'deletion_time' : datetime.fromtimestamp(self.entries[i].deletion_time,
                                                         tz=timezone.utc),
                'deferment_end_time' : datetime.fromtimestamp(self.entries[i].deferment_end_time,
                                                              tz=timezone.utc)
                }

    # 使用有效条目数清理回收站记录内的动态字段及外层数组。
    def __dealloc__(self):
        if self.entries:
            rbd_trash_list_cleanup(self.entries, self.num_entries)
            free(self.entries)

# 共用一种记录格式表示直接子镜像或全部后代。
cdef class ChildIterator(object):
    """
    Iterator over child info for the image or its snapshot.

    Yields a dictionary containing information about a child.

    Keys are:

    * ``pool`` (str) - name of the pool

    * ``pool_namespace`` (str) - namespace of the pool

    * ``image`` (str) - name of the child

    * ``id`` (str) - id of the child

    * ``trash`` (bool) - True if child is in trash bin
    """

    # 关联记录保留池、命名空间、名称、编号及回收站标志。
    cdef rbd_linked_image_spec_t *children
    # 容量以关联记录数计，查询后用于限定遍历长度。
    cdef size_t num_children
    # 保存查询关系时使用的父镜像对象。
    cdef object image

    # 先检查父镜像可用，再按调用方要求确定查询深度。
    def __init__(self, Image image, descendants=False):
        image.require_not_closed()

        self.image = image
        self.children = NULL
        self.num_children = 10
        # 两种查询都从十项容量开始，空间不足沿用返回的数量。
        while True:
            self.children = <rbd_linked_image_spec_t*>realloc_chk(
                self.children, self.num_children * sizeof(rbd_linked_image_spec_t))
            # 需要所有后代时由原生递归接口遍历多层关系。
            if descendants:
                with nogil:
                    ret = rbd_list_descendants(image.image, self.children,
                                               &self.num_children)
            else:
                with nogil:
                    # 默认只读取直接子镜像，避免把更深层的克隆计入。
                    ret = rbd_list_children3(image.image, self.children,
                                             &self.num_children)
            if ret >= 0:
                break
            # 两条路径都只在容量不足时重试，失败清空有效数。
            elif ret != -errno.ERANGE:
                self.num_children = 0
                raise make_ex(ret, 'error listing children.')

    # 输出完整关联标识，进入回收站的记录仍保留并标注。
    def __iter__(self):
        for i in range(self.num_children):
            yield {
                'pool'           : decode_cstr(self.children[i].pool_name),
                'pool_namespace' : decode_cstr(self.children[i].pool_namespace),
                'image'          : decode_cstr(self.children[i].image_name),
                'id'             : decode_cstr(self.children[i].image_id),
                'trash'          : self.children[i].trash
                }

    # 直接子项与后代查询共用关联记录清理接口。
    def __dealloc__(self):
        if self.children:
            rbd_linked_image_spec_list_cleanup(self.children, self.num_children)
            free(self.children)

# 保存已登记的镜像观察者，区分不同客户端的通知注册。
cdef class WatcherIterator(object):
    """
    Iterator over watchers of an image.

    Yields a dictionary containing information about a watcher.

    Keys are:

    * ``addr`` (str) - address of the watcher

    * ``id`` (int) - id of the watcher

    * ``cookie`` (int) - the watcher's cookie
    """

    # 原生数组记录每个观察者的地址、编号和注册凭据。
    cdef rbd_image_watcher_t *watchers
    # 从预留容量更新为实际注册记录数。
    cdef size_t num_watchers
    # 持有用于读取观察者列表的镜像。
    cdef object image

    # 确认镜像打开后申请观察者数组。
    def __init__(self, Image image):
        image.require_not_closed()

        self.image = image
        self.watchers = NULL
        self.num_watchers = 10
        # 注册数量超过初始十项时按回填需求扩容。
        while True:
            self.watchers = <rbd_image_watcher_t*>realloc_chk(self.watchers,
                                                              self.num_watchers *
                                                              sizeof(rbd_image_watcher_t))
            with nogil:
                # 获取一次查询时的观察者，列表本身不订阅后续变化。
                ret = rbd_watchers_list(image.image, self.watchers, &self.num_watchers)
            if ret >= 0:
                break
            # 其他失败清零记录数并抛错，避免消费未填充的数据。
            elif ret != -errno.ERANGE:
                self.num_watchers = 0
                raise make_ex(ret, 'error listing watchers.')

    # 按注册记录返回地址与标识，同一地址可有不同凭据。
    def __iter__(self):
        for i in range(self.num_watchers):
            yield {
                'addr'   : decode_cstr(self.watchers[i].addr),
                'id'     : self.watchers[i].id,
                'cookie' : self.watchers[i].cookie
                }

    # 由专用接口清理观察者记录，随后释放外层数组。
    def __dealloc__(self):
        if self.watchers:
            rbd_watchers_list_cleanup(self.watchers, self.num_watchers)
            free(self.watchers)

# 遍历当前镜像可见的配置选项，保留每个值的来源。
cdef class ConfigImageIterator(object):
    """
    Iterator over image-level overrides for an image.

    Yields a dictionary containing information about an override.

    Keys are:

    * ``name`` (str) - override name

    * ``value`` (str) - override value

    * ``source`` (str) - override source
    """

    cdef:
        # 记录数组持有配置名、文本值和来源枚举。
        rbd_config_option_t *options
        # 以选项数表示容量和查询后的有效长度。
        int num_options

    # 仅在构造时需要有效镜像，结果由迭代器独立保管。
    def __init__(self, Image image):
        image.require_not_closed()

        self.options = NULL
        self.num_options = 32
        # 初次预留三十二项，后续按配置查询要求重新分配。
        while True:
            self.options = <rbd_config_option_t *>realloc_chk(
                self.options, self.num_options * sizeof(rbd_config_option_t))
            with nogil:
                # 读取镜像级配置列表，同时取得每个值所属的配置层级。
                ret = rbd_config_image_list(image.image, self.options,
                                            &self.num_options)
            if ret < 0:
                # 空间不足继续扩大数组，其他错误清零计数后终止。
                if ret == -errno.ERANGE:
                    continue
                self.num_options = 0
                raise make_ex(ret, 'error listing config options')
            break

    # 解码名称和值，调用者可按来源区分继承值和镜像覆盖。
    def __iter__(self):
        for i in range(self.num_options):
            yield {
                'name'   : decode_cstr(self.options[i].name),
                'value'  : decode_cstr(self.options[i].value),
                'source' : self.options[i].source,
                }

    # 用镜像配置专用清理函数归还记录内容，再释放数组。
    def __dealloc__(self):
        if self.options:
            rbd_config_image_list_cleanup(self.options, self.num_options)
            free(self.options)

# 保存组内各镜像标识和当前关联状态。
cdef class GroupImageIterator(object):
    """
    Iterator over image info for a group.

    Yields a dictionary containing information about an image.

    Keys are:

    * ``name`` (str) - name of the image

    * ``pool`` (int) - id of the pool this image belongs to

    * ``state`` (int) - state of the image
    """

    # 每个条目都记录成员所属池，不能假设与组同池。
    cdef rbd_group_image_info_t *images
    # 成员数量也用于限制析构时需清理的条目范围。
    cdef size_t num_images
    # 持有组对象以保留编码后的组名。
    cdef object group

    # 根据组的池句柄和名称一次查询成员列表。
    def __init__(self, Group group):
        self.group = group
        self.images = NULL
        self.num_images = 10
        # 从十项开始按成员结构大小分配，必要时扩大。
        while True:
            self.images = <rbd_group_image_info_t*>realloc_chk(self.images,
                                                               self.num_images *
                                                               sizeof(rbd_group_image_info_t))
            with nogil:
                # 同时传递单个结构的字节大小和数组容量，二者单位不同。
                ret = rbd_group_image_list(group._ioctx, group._name,
                                           self.images,
                                           sizeof(rbd_group_image_info_t),
                                           &self.num_images)

            if ret >= 0:
                break
            # 除空间不足外按组语义报告错误，并撤销有效记录计数。
            elif ret != -errno.ERANGE:
                self.num_images = 0
                raise make_ex(ret, 'error listing images for group %s' % group.name, group_errno_to_exception)

    # 逐个输出成员名称、池编号和关联状态，保留未完成状态。
    def __iter__(self):
        for i in range(self.num_images):
            yield {
                'name'  : decode_cstr(self.images[i].name),
                'pool'  : self.images[i].pool,
                'state' : self.images[i].state,
                }

    # 按查询时的结构大小和实际条目数释放成员名称与数组。
    def __dealloc__(self):
        if self.images:
            rbd_group_image_list_cleanup(self.images,
                                         sizeof(rbd_group_image_info_t),
                                         self.num_images)
            free(self.images)

# 按组快照逐层展开其对应的各镜像快照。
cdef class GroupSnapIterator(object):
    """
    Iterator over snaps specs for a group.

    Yields a dictionary containing information about a group snapshot.

    Keys are:

    * ``id`` (str) - ID of the group snapshot

    * ``name`` (str) - name of the group snapshot

    * ``state`` (int) - state of the group snapshot

    * ``namespace_type`` (int) - group snapshot namespace type

    * ``image_snap_name`` (str) - name of the image snapshots

    * ``image_snaps`` (list) - image snapshots that constitute the group snapshot.

      Each image snapshot is itself a dictionary with keys:

      * ``pool_id`` (int) - ID of the image's pool

      * ``snap_id`` (int) - ID of the image snapshot

      * ``image_name`` (str) - name of the image
    """

    # 外层记录内含每个组快照各自的成员数组。
    cdef rbd_group_snap_info2_t *group_snaps
    # 记录组快照数，不能用它限定内层成员下标。
    cdef size_t num_group_snaps
    # 保留查询使用的组对象及其组名存储。
    cdef object group

    # 从当前组读取带成员明细的快照记录。
    def __init__(self, Group group):
        self.group = group
        self.group_snaps = NULL
        self.num_group_snaps = 10
        # 按组快照条数申请外层数组，大小不足时重新读取。
        while True:
            self.group_snaps = <rbd_group_snap_info2_t*>realloc_chk(
                self.group_snaps, self.num_group_snaps * sizeof(rbd_group_snap_info2_t))
            with nogil:
                # 第二版列表接口同时填入组快照和每项关联的成员信息。
                ret = rbd_group_snap_list2(group._ioctx, group._name, self.group_snaps,
                                           &self.num_group_snaps)
            if ret >= 0:
                break
            # 非容量错误清零外层记录数并转换成组级异常。
            elif ret != -errno.ERANGE:
                self.num_group_snaps = 0
                raise make_ex(ret, 'error listing snapshots for group %s' % group.name, group_errno_to_exception)

    # 每个组快照产出一个字典，其成员列表相互独立。
    def __iter__(self):
        for i in range(self.num_group_snaps):
            group_snap = &self.group_snaps[i]
            # 为当前组快照重建成员列表，避免混入上一项内容。
            image_snaps = []
            # 内层遍历以当前记录的成员数为准，保留各自的池和快照编号。
            for j in range(group_snap.image_snaps_count):
                image_snap = &group_snap.image_snaps[j]
                image_snaps.append(
                    {
                        'pool_id': image_snap.pool_id,
                        'snap_id': image_snap.snap_id,
                        'image_name': decode_cstr(image_snap.image_name),
                    }
                )

            # 同时交付组级状态、共享的成员快照名称和逐镜像编号。
            yield {
                'id': decode_cstr(group_snap.id),
                'name': decode_cstr(group_snap.name),
                'state': group_snap.state,
                'namespace_type': group_snap.namespace_type,
                'image_snap_name': decode_cstr(group_snap.image_snap_name),
                'image_snaps': image_snaps,
            }

    # 先由第二版清理接口释放嵌套成员及字符串，再释放外层存储。
    def __dealloc__(self):
        if self.group_snaps:
            rbd_group_snap_list2_cleanup(self.group_snaps,
                                         self.num_group_snaps)
            free(self.group_snaps)
