# cython: language_level=3
# cython: embedsignature=True, binding=True
"""
This module is a thin wrapper around librados.

Error codes from librados are turned into exceptions that subclass
:class:`Error`. Almost all methods may raise :class:`Error(the base class of all rados exceptions), :class:`PermissionError`
(the base class of all rados exceptions), :class:`PermissionError`
and :class:`IOError`, in addition to those documented for the
method.
"""
# Copyright 2011 Josh Durgin
# Copyright 2011, Hannu Valtonen <hannu.valtonen@ormod.com>
# Copyright 2015 Hector Martin <marcan@marcan.st>
# Copyright 2016 Mehdi Abaakouk <sileht@redhat.com>

from cpython cimport PyObject, ref
from cpython.pycapsule cimport *
from libc cimport errno
from libc.stdint cimport *
from libc.stdlib cimport malloc, realloc, free

# Platform-specific errno handling using C preprocessor
cdef extern from *:
    """
    #include <errno.h>
    #if defined(__FreeBSD__) || defined(__APPLE__)
    // FreeBSD/Darwin use ENOATTR for "no data"
    #define CEPH_ENODATA ENOATTR
    #else
    // Linux uses ENODATA
    #define CEPH_ENODATA ENODATA
    #endif
    """
    # 各平台用统一常量识别扩展属性缺失。
    int CEPH_ENODATA

{{if BUILD_DOC}}
include "mock_rados.pxi"
{{else}}
from c_rados cimport *
{{endif}}

import threading
import time

from datetime import datetime, timedelta
from functools import partial, wraps
from itertools import chain
from typing import Callable, Dict, List, Optional, Sequence, Tuple, Union

cdef extern from "Python.h":
    # These are in cpython/string.pxd, but use "object" types instead of
    # PyObject*, which invokes assumptions in cpython that we need to
    # legitimately break to implement zero-copy string buffers in Ioctx.read().
    # This is valid use of the Python API and documented as a special case.
    # 分配尚未填充的字节对象，调用者负责管理返回的新引用。
    PyObject *PyBytes_FromStringAndSize(char *v, Py_ssize_t len) except NULL
    # 借用字节对象的存储供原生读接口直接填充。
    char* PyBytes_AsString(PyObject *string) except NULL
    # 缩容可能替换对象地址，调用者传入保存引用的指针槽。
    int _PyBytes_Resize(PyObject **string, Py_ssize_t newsize) except -1

# 这些标志作用于复合操作中的子操作，包含排他创建和允许失败等选项。
LIBRADOS_OP_FLAG_EXCL = _LIBRADOS_OP_FLAG_EXCL
LIBRADOS_OP_FLAG_FAILOK = _LIBRADOS_OP_FLAG_FAILOK
LIBRADOS_OP_FLAG_FADVISE_RANDOM = _LIBRADOS_OP_FLAG_FADVISE_RANDOM
LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL = _LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL
LIBRADOS_OP_FLAG_FADVISE_WILLNEED = _LIBRADOS_OP_FLAG_FADVISE_WILLNEED
LIBRADOS_OP_FLAG_FADVISE_DONTNEED = _LIBRADOS_OP_FLAG_FADVISE_DONTNEED
LIBRADOS_OP_FLAG_FADVISE_NOCACHE = _LIBRADOS_OP_FLAG_FADVISE_NOCACHE

# OMAP 比较沿用扩展属性的比较运算编码。
LIBRADOS_CMPXATTR_OP_EQ = _LIBRADOS_CMPXATTR_OP_EQ
LIBRADOS_CMPXATTR_OP_NE = _LIBRADOS_CMPXATTR_OP_NE
LIBRADOS_CMPXATTR_OP_GT = _LIBRADOS_CMPXATTR_OP_GT
LIBRADOS_CMPXATTR_OP_GTE = _LIBRADOS_CMPXATTR_OP_GTE
LIBRADOS_CMPXATTR_OP_LT = _LIBRADOS_CMPXATTR_OP_LT
LIBRADOS_CMPXATTR_OP_LTE = _LIBRADOS_CMPXATTR_OP_LTE

# 选择对象最新视图时用此特殊快照编号。
LIBRADOS_SNAP_HEAD = _LIBRADOS_SNAP_HEAD

# 整笔请求的路由和执行选项由 operate 接口接收。
LIBRADOS_OPERATION_NOFLAG = _LIBRADOS_OPERATION_NOFLAG
LIBRADOS_OPERATION_BALANCE_READS = _LIBRADOS_OPERATION_BALANCE_READS
LIBRADOS_OPERATION_LOCALIZE_READS = _LIBRADOS_OPERATION_LOCALIZE_READS
LIBRADOS_OPERATION_ORDER_READS_WRITES = _LIBRADOS_OPERATION_ORDER_READS_WRITES
LIBRADOS_OPERATION_IGNORE_CACHE = _LIBRADOS_OPERATION_IGNORE_CACHE
LIBRADOS_OPERATION_SKIPRWLOCKS = _LIBRADOS_OPERATION_SKIPRWLOCKS
LIBRADOS_OPERATION_IGNORE_OVERLAY = _LIBRADOS_OPERATION_IGNORE_OVERLAY

# 全空间枚举使用文本哨兵，与默认空间的空字符串区分。
LIBRADOS_ALL_NSPACES = _LIBRADOS_ALL_NSPACES.decode('utf-8')

# 创建时区分对象已存在就失败和允许重复创建。
LIBRADOS_CREATE_EXCLUSIVE = _LIBRADOS_CREATE_EXCLUSIVE
LIBRADOS_CREATE_IDEMPOTENT = _LIBRADOS_CREATE_IDEMPOTENT

# 范围比较用此上界把首个不匹配位置编码进负返回值。
MAX_ERRNO = _MAX_ERRNO

ANONYMOUS_AUID = 0xffffffffffffffff
ADMIN_AUID = 0

# OMAP 键允许文本或原始字节，编码方式影响传入的长度。
OMAP_KEY_TYPE = Union[str,bytes]

# 绑定层异常保留操作描述和可选的错误编号。
class Error(Exception):
    """ `Error` class, derived from `Exception` """
    def __init__(self, message, errno=None):
        super(Exception, self).__init__(message)
        # 状态检查等本地错误可以没有原生错误码。
        self.errno = errno

    def __str__(self):
        msg = super(Exception, self).__str__()
        # 未给编号时直接显示调用点提供的描述。
        if self.errno is None:
            return msg
        return '[errno {0}] {1}'.format(self.errno, msg)

    # 为序列化提供异常类型及重建参数。
    def __reduce__(self):
        return (self.__class__, (self.message, self.errno))

# 参数校验失败时附带具体操作上下文。
class InvalidArgumentError(Error):
    def __init__(self, message, errno=None):
        super(InvalidArgumentError, self).__init__(
            "RADOS invalid argument (%s)" % message, errno)

# 范围比较失败需要额外向调用者报告差异位置。
class ExtendMismatch(Error):
    def __init__(self, message, errno, offset):
        super().__init__(
             "object content does not match (%s)" % message, errno)
        # 此处保存从返回码解出的相对字节位置。
        self.offset = offset

# 为底层系统错误提供统一捕获入口。
class OSError(Error):
    """ `OSError` class, derived from `Error` """
    pass

# 中断码进入此分支，超时码另有映射。
class InterruptedOrTimeoutError(OSError):
    """ `InterruptedOrTimeoutError` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(InterruptedOrTimeoutError, self).__init__(
            "RADOS interrupted or timeout (%s)" % message, errno)


# 对应操作不被允许的 EPERM。
class PermissionError(OSError):
    """ `PermissionError` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(PermissionError, self).__init__(
            "RADOS permission error (%s)" % message, errno)


# 访问检查返回 EACCES 时保留独立异常类型。
class PermissionDeniedError(OSError):
    """ deal with EACCES related. """
    def __init__(self, message, errno=None):
        super(PermissionDeniedError, self).__init__(
                "RADOS permission denied (%s)" % message, errno)


# 名称查找失败可由上层按资源缺失处理。
class ObjectNotFound(OSError):
    """ `ObjectNotFound` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(ObjectNotFound, self).__init__(
                "RADOS object not found (%s)" % message, errno)


# 区分属性没有数据与对象查找失败。
class NoData(OSError):
    """ `NoData` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(NoData, self).__init__(
                "RADOS no data (%s)" % message, errno)


# 排他创建遇到已有对象时可单独捕获。
class ObjectExists(OSError):
    """ `ObjectExists` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(ObjectExists, self).__init__(
                "RADOS object exists (%s)" % message, errno)


# 资源正忙时把冲突交给调用者处理。
class ObjectBusy(OSError):
    """ `ObjectBusy` class, derived from `IOError` """
    def __init__(self, message, errno=None):
        super(ObjectBusy, self).__init__(
                "RADOS object busy (%s)" % message, errno)


# 原生 I/O 失败保留发生错误的操作描述。
class IOError(OSError):
    """ `ObjectBusy` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(IOError, self).__init__(
                "RADOS I/O error (%s)" % message, errno)


# 空间耗尽与一般写入错误分开报告。
class NoSpace(OSError):
    """ `NoSpace` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(NoSpace, self).__init__(
                "RADOS no space (%s)" % message, errno)

# 表示原生接口报告连接尚未建立。
class NotConnected(OSError):
    """ `NotConnected` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(NotConnected, self).__init__(
                "RADOS not connected (%s)" % message, errno)

# 集群包装器在调用原生接口前发现状态不符。
class RadosStateError(Error):
    """ `RadosStateError` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(RadosStateError, self).__init__(
                "RADOS rados state (%s)" % message, errno)


# 已关闭的池上下文无法通过本地开放状态检查。
class IoctxStateError(Error):
    """ `IoctxStateError` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(IoctxStateError, self).__init__(
                "RADOS Ioctx state error (%s)" % message, errno)


# 对象包装器记录删除后拒绝继续访问。
class ObjectStateError(Error):
    """ `ObjectStateError` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(ObjectStateError, self).__init__(
                "RADOS object state error (%s)" % message, errno)


# 用于报告超出接口约定的返回值等本地逻辑错误。
class LogicError(Error):
    """ `` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(LogicError, self).__init__(
            "RADOS logic error (%s)" % message, errno)


# 到达超时时限的结果单独映射为 ETIMEDOUT 对应异常。
class TimedOut(OSError):
    """ `TimedOut` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(TimedOut, self).__init__(
                "RADOS timed out (%s)" % message, errno)


# 原生操作仍在进行时保留 EINPROGRESS 语义。
class InProgress(Error):
    """ `InProgress` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(InProgress, self).__init__(
                "RADOS in progress error (%s)" % message, errno)


# 重复连接由原生层返回 EISCONN 时使用。
class IsConnected(Error):
    """ `IsConnected` class, derived from `Error` """
    def __init__(self, message, errno=None):
        super(IsConnected, self).__init__(
                "RADOS is connected error (%s)" % message, errno)


# 连接关闭导致的失败与从未连接分开报告。
class ConnectionShutdown(OSError):
    """ `ConnectionShutdown` class, derived from `OSError` """
    def __init__(self, message, errno=None):
        super(ConnectionShutdown, self).__init__(
                "RADOS connection was shutdown (%s)" % message, errno)

# Build errno mapping
# Use CEPH_ENODATA which resolves to ENOATTR on FreeBSD or ENODATA on Linux
# 以正错误号为键，统一同步调用和异步提交阶段的异常类型。
cdef errno_to_exception = {
    errno.EPERM     : PermissionError,
    errno.ENOENT    : ObjectNotFound,
    errno.EIO       : IOError,
    errno.ENOSPC    : NoSpace,
    errno.EEXIST    : ObjectExists,
    errno.EBUSY     : ObjectBusy,
    CEPH_ENODATA    : NoData,
    errno.EINTR     : InterruptedOrTimeoutError,
    errno.ETIMEDOUT : TimedOut,
    errno.EACCES    : PermissionDeniedError,
    errno.EINPROGRESS : InProgress,
    errno.EISCONN   : IsConnected,
    errno.EINVAL    : InvalidArgumentError,
    errno.ENOTCONN  : NotConnected,
    errno.ESHUTDOWN : ConnectionShutdown,
}


# 将原生错误翻译为异常实例，由调用点决定何时抛出。
cdef make_ex(ret: int, msg: str):
    """
    Translate a librados return code into an exception.

    :param ret: the return code
    :type ret: int
    :param msg: the error message to use
    :type msg: str
    :returns: a subclass of :class:`Error`
    """
    # 先消去返回码的符号，再按系统错误号匹配。
    ret = abs(ret)
    if ret in errno_to_exception:
        return errno_to_exception[ret](msg, errno=ret)
    # 超过普通错误范围时按字节比较的差异位置解码。
    elif ret > MAX_ERRNO:
         offset = ret - MAX_ERRNO
         return ExtendMismatch(msg, ret, offset)
    else:
        # 未列出的普通系统错误仍携带原编号。
        return OSError(msg, errno=ret)


# 在持有解释器锁时准备原生接口借用的字节串。
def cstr(val, name, encoding="utf-8", opt=False) -> Optional[bytes]:
    """
    Create a byte string from a Python string

    :param basestring val: Python string
    :param str name: Name of the string parameter, for exceptions
    :param str encoding: Encoding to use
    :param bool opt: If True, None is allowed
    :raises: :class:`InvalidArgument`
    """
    # 只有可选参数允许把缺省值继续传给空指针转换逻辑。
    if opt and val is None:
        return None
    # 已编码的数据原样保留，避免破坏二进制键。
    if isinstance(val, bytes):
        return val
    # 文本按指定编码转换，其他类型在进入原生层前拒绝。
    elif isinstance(val, str):
        return val.encode(encoding)
    else:
        raise TypeError('%s must be a string' % name)


# 逐项调用默认编码路径，返回列表同时持有各项的字节存储。
def cstr_list(list_str, name, encoding="utf-8"):
    return [cstr(s, name) for s in list_str]


# 将原生文本转回 Python 字符串，保留缺失值。
def decode_cstr(val, encoding="utf-8") -> Optional[str]:
    """
    Decode a byte string into a Python string.

    :param bytes val: byte string
    """
    if val is None:
        return None

    return val.decode(encoding)


# 服务元数据按键、值交替排列，每项以零字节分隔。
def flatten_dict(d, name):
    items = chain.from_iterable(d.items())
    return cstr(''.join(i + '\0' for i in items), name)


# 将缺省字符串映射为真正的空指针，空串仍有地址。
cdef char* opt_str(s) except? NULL:
    if s is None:
        return NULL
    return s


# 扩容失败时抛出内存异常，让外层清理原有分配。
cdef void* realloc_chk(void* ptr, size_t size) except NULL:
    cdef void *ret = realloc(ptr, size)
    # 返回空指针时原分配仍由调用者持有，不能先覆盖旧地址。
    if ret == NULL:
        raise MemoryError("realloc failed")
    return ret


# 为并行传入的键值准备按原顺序排列的字节长度表。
cdef size_t * to_csize_t_array(list_int):
    cdef size_t *ret = <size_t *>malloc(len(list_int) * sizeof(size_t))
    # 长度表分配失败时停止转换，避免向空地址写入。
    if ret == NULL:
        raise MemoryError("malloc failed")
    # 每个下标必须与对应指针数组中的元素一致。
    for i in range(len(list_int)):
        ret[i] = <size_t>list_int[i]
    return ret


# 只为指针表分配内存，表中内容仍归 Python 字节对象所有。
cdef char ** to_bytes_array(list_bytes):
    cdef char **ret = <char **>malloc(len(list_bytes) * sizeof(char *))
    # 分配失败时不再逐项借用字节串地址。
    if ret == NULL:
        raise MemoryError("malloc failed")
    # 按输入顺序借用各元素地址，调用结束前要保留原列表。
    for i in range(len(list_bytes)):
        ret[i] = <char *>list_bytes[i]
    return ret

cdef int __monitor_callback(void *arg, const char *line, const char *who,
                             uint64_t sec, uint64_t nsec, uint64_t seq,
                             const char *level, const char *msg) with gil:
    cdef object cb_info = <object>arg
    cb_info[0](cb_info[1], line, who, sec, nsec, seq, level, msg)
    return 0

cdef int __monitor_callback2(void *arg, const char *line, const char *channel,
                             const char *who,
                             const char *name,
                             uint64_t sec, uint64_t nsec, uint64_t seq,
                             const char *level, const char *msg) with gil:
    cdef object cb_info = <object>arg
    cb_info[0](cb_info[1], line, channel, name, who, sec, nsec, seq, level, msg)
    return 0


class Version(object):
    """ Version information """
    def __init__(self, major, minor, extra):
        self.major = major
        self.minor = minor
        self.extra = extra

    def __str__(self):
        return "%d.%d.%d" % (self.major, self.minor, self.extra)


# 先创建可配置的客户端，再显式连接以打开池上下文。
cdef class Rados(object):
    """This class wraps librados functions"""
    # NOTE(sileht): attributes declared in .pyd

    # 构造入口把不同来源的配置交给同一初始化流程。
    def __init__(self, *args, **kwargs):
        self.__setup(*args, **kwargs)

    NO_CONF_FILE = -1
    "special value that indicates no conffile should be read when creating a mount handle"
    DEFAULT_CONF_FILES = -2
    "special value that indicates the default conffiles should be read when creating a mount handle"

    # 按默认值、配置文件、显式配置的顺序设置客户端。
    def __setup(self,
                rados_id: Optional[str] = None,
                name: Optional[str] = None,
                clustername: Optional[str] = None,
                conf_defaults: Optional[Dict[str, str]] = None,
                conffile: Union[str, int, None] = NO_CONF_FILE,
                conf: Optional[Dict[str, str]] = None,
                flags: int = 0,
                context: object = None):
        # 先清空回调引用和参数记录，配置阶段尚未订阅日志。
        self.monitor_callback = None
        self.monitor_callback2 = None
        self.parsed_args = []
        self.conf_defaults = conf_defaults
        self.conffile = conffile
        self.rados_id = rados_id

        # 短标识与完整实体名互斥，避免产生两个身份来源。
        if rados_id and name:
            raise Error("Rados(): can't supply both rados_id and name")
        # 只有短标识时补齐客户端实体前缀。
        elif rados_id:
            name = 'client.' + rados_id
        # 未指定身份时使用默认管理实体。
        elif name is None:
            name = 'client.admin'
        # 未指定集群名时向创建接口传入空串。
        if clustername is None:
            clustername = ''

        # 保留编码后的两个对象，使释放解释器锁期间指针有效。
        name_raw = cstr(name, 'name')
        clustername_raw = cstr(clustername, 'clustername')
        cdef:
            char *_name = name_raw
            char *_clustername = clustername_raw
            int _flags = flags
            int ret

        # 外部上下文路径复用胶囊中的配置。
        if context:
            # Unpack void* (aka rados_config_t) from capsule
            rados_config = <rados_config_t> PyCapsule_GetPointer(context, NULL)
            with nogil:
                # 由已有配置上下文创建独立的客户端句柄。
                ret = rados_create_with_context(&self.cluster, rados_config)
        else:
            with nogil:
                # 常规路径把集群名、实体名和标志一起交给 librados。
                ret = rados_create2(&self.cluster, _clustername, _name, _flags)
        # 创建失败时尚不能进入可配置状态。
        if ret != 0:
            raise Error("rados_initialize failed with error code: %d" % ret)

        # 此时只能依赖本地句柄，连接仍需由 connect 建立。
        self.state = "configuring"
        # order is important: conf_defaults, then conffile, then conf
        # 先逐项应用默认值，允许后续文件覆盖。
        if conf_defaults:
            for key, value in conf_defaults.items():
                self.conf_set(key, value)
        # 显式跳过配置文件时保留已有设置。
        if conffile in (self.NO_CONF_FILE, None):
            pass
        # 默认搜索由底层根据空路径选择文件。
        elif conffile in (self.DEFAULT_CONF_FILES, ''):
            self.conf_read_file(None)
        else:
            # 其他值直接作为文件路径处理。
            self.conf_read_file(conffile)
        # 最后逐项应用调用方覆盖值。
        if conf:
            for key, value in conf.items():
                self.conf_set(key, value)

    def get_addrs(self):
        """
        Get associated client addresses with this RADOS session.
        """
        self.require_state("configuring", "connected")

        cdef:
            char* addrs = NULL

        try:

            with nogil:
                ret = rados_getaddrs(self.cluster, &addrs)
            if ret:
                raise make_ex(ret, "error calling getaddrs")

            return decode_cstr(addrs)
        finally:
            free(addrs)

    # 每个入口给出允许的状态集合，检查只反映当前 Python 状态。
    def require_state(self, *args):
        """
        Checks if the Rados object is in a special state

        :raises: :class:`RadosStateError`
        """
        # 操作允许当前状态时直接通过，不触碰原生句柄。
        if self.state in args:
            return
        # 在原生调用前报告不允许的状态转换。
        raise RadosStateError("You cannot perform that operation on a \
Rados object in state %s." % self.state)

    # 结束客户端使用期，顺序重复调用时跳过已关闭句柄。
    def shutdown(self):
        """
        Disconnects from the cluster.  Call this explicitly when a
        Rados.connect()ed object is no longer used.
        """
        if self.state != "shutdown":
            with nogil:
                # 释放解释器锁，允许其他 Python 线程在关闭期间运行。
                rados_shutdown(self.cluster)
            # 原生关闭返回后才更新包装器状态。
            self.state = "shutdown"

    # 进入上下文管理块时才启动连接。
    def __enter__(self):
        self.connect()
        return self

    # 即使块内抛错也关闭客户端并继续传播异常。
    def __exit__(self, type_, value, traceback):
        self.shutdown()
        return False

    def version(self) -> Version:
        """
        Get the version number of the ``librados`` C library.

        :returns: a tuple of ``(major, minor, extra)`` components of the
                  librados version
        """
        cdef int major = 0
        cdef int minor = 0
        cdef int extra = 0
        with nogil:
            rados_version(&major, &minor, &extra)
        return Version(major, minor, extra)

    # 允许在配置期或连接后让原生客户端读取配置。
    def conf_read_file(self, path: Optional[str] = None):
        """
        Configure the cluster handle using a Ceph config file.

        :param path: path to the config file
        """
        self.require_state("configuring", "connected")
        path_raw = cstr(path, 'path', opt=True)
        cdef:
            # 缺省路径转换为 NULL，交给底层搜索默认位置。
            char *_path = opt_str(path_raw)
        with nogil:
            # 在配置文件读取期间让出解释器锁。
            ret = rados_conf_read_file(self.cluster, _path)
        # 读取失败时保留底层错误号。
        if ret != 0:
            raise make_ex(ret, "error calling conf_read_file")

    # 解析 Ceph 选项，并把未消费的参数交还上层。
    def conf_parse_argv(self, args: Sequence[str]):
        """
        Parse known arguments from args, and remove; returned
        args contain only those unknown to ceph
        """
        self.require_state("configuring", "connected")
        # 空序列直接返回，不分配指针数组。
        if not args:
            return

        # 保留每项的编码结果，供参数指针表引用。
        cargs = cstr_list(args, 'args')
        cdef:
            int _argc = len(args)
            char **_argv = to_bytes_array(cargs)
            char **_remargv = NULL

        try:
            # 预留最多与输入等长的剩余参数表。
            _remargv = <char **>malloc(_argc * sizeof(char *))
            with nogil:
                # 由原生解析器消费可识别的选项并填入剩余项。
                ret = rados_conf_parse_argv_remainder(self.cluster, _argc,
                                                      <const char**>_argv,
                                                      <const char**>_remargv)
            # 解析失败时不更新已记录的输入。
            if ret:
                raise make_ex(ret, "error calling conf_parse_argv_remainder")

            # _remargv was allocated with fixed argc; collapse return
            # list to eliminate any missing args
            # 跳过未使用的空槽，在释放指针表前复制剩余文本。
            retargs = [decode_cstr(a) for a in _remargv[:_argc]
                       if a != NULL]
            self.parsed_args = args
            return retargs
        finally:
            # 两张表由本层分配，元素指向的字节串由 Python 管理。
            free(_argv)
            free(_remargv)

    # 让底层把指定环境变量中的参数并入配置。
    def conf_parse_env(self, var: Optional[str] = 'CEPH_ARGS'):
        """
        Parse known arguments from an environment variable, normally
        CEPH_ARGS.
        """
        self.require_state("configuring", "connected")
        # 空变量名表示本次不解析环境。
        if not var:
            return

        var_raw = cstr(var, 'var')
        cdef:
            char *_var = var_raw
        with nogil:
            # 传入变量名，由原生配置层读取其内容。
            ret = rados_conf_parse_env(self.cluster, _var)
        if ret != 0:
            raise make_ex(ret, "error calling conf_parse_env")

    # 读取可变长度的配置值，缺失选项返回空值。
    def conf_get(self, option: str) -> Optional[str]:
        """
        Get the value of a configuration option

        :param option: which option to read

        :returns: value of the option or None
        :raises: :class:`TypeError`
        """
        self.require_state("configuring", "connected")
        option_raw = cstr(option, 'option')
        cdef:
            char *_option = option_raw
            size_t length = 20
            char *ret_buf = NULL

        try:
            # 每轮按当前字节容量重新申请并读取同一配置项。
            while True:
                ret_buf = <char *>realloc_chk(ret_buf, length)
                with nogil:
                    # 将当前容量和指针同时传入，避免底层写出已分配范围。
                    ret = rados_conf_get(self.cluster, _option, ret_buf, length)
                # 成功时先复制文本，再由 finally 释放存储。
                if ret == 0:
                    return decode_cstr(ret_buf)
                # 只有名称过长错误触发翻倍重读。
                elif ret == -errno.ENAMETOOLONG:
                    length = length * 2
                # 未找到配置项与值为空串有不同返回值。
                elif ret == -errno.ENOENT:
                    return None
                else:
                    # 其他失败保留原始错误号，避免无条件重试。
                    raise make_ex(ret, "error calling conf_get")
        finally:
            free(ret_buf)

    # 通过当前集群句柄修改单项配置。
    def conf_set(self, option: str, val: str):
        """
        Set the value of a configuration option

        :param option: which option to set
        :param option: value of the option

        :raises: :class:`TypeError`, :class:`ObjectNotFound`
        """
        self.require_state("configuring", "connected")
        # 将名称和值分别编码，在原生调用返回前保留引用。
        option_raw = cstr(option, 'option')
        val_raw = cstr(val, 'val')
        cdef:
            char *_option = option_raw
            char *_val = val_raw

        with nogil:
            # 将配置写入本客户端，生效条件由原生配置层判断。
            ret = rados_conf_set(self.cluster, _option, _val)
        # 底层拒绝选项或值时把错误交给调用者。
        if ret != 0:
            raise make_ex(ret, "error calling conf_set")

    def ping_monitor(self, mon_id: str):
        """
        Ping a monitor to assess liveness

        May be used as a simply way to assess liveness, or to obtain
        information about the monitor in a simple way even in the
        absence of quorum.

        :param mon_id: the ID portion of the monitor's name (i.e., mon.<ID>)
        :returns: the string reply from the monitor
        """

        self.require_state("configuring", "connected")

        mon_id_raw = cstr(mon_id, 'mon_id')
        cdef:
            char *_mon_id = mon_id_raw
            size_t outstrlen = 0
            char *outstr

        with nogil:
            ret = rados_ping_monitor(self.cluster, _mon_id, &outstr, &outstrlen)

        if ret != 0:
            raise make_ex(ret, "error calling ping_monitor")

        if outstrlen:
            my_outstr = outstr[:outstrlen]
            rados_buffer_free(outstr)
            return decode_cstr(my_outstr)

    # 从配置阶段进入连接阶段，形参 timeout 未传给底层。
    def connect(self, timeout: int = 0):
        """
        Connect to the cluster.  Use shutdown() to release resources.

        :param timeout: Any supplied timeout value is currently ignored.
        """
        # 只允许尚未连接的客户端发起连接。
        self.require_state("configuring")
        # NOTE(sileht): timeout was supported by old python API,
        # but this is not something available in C API, so ignore
        # for now and remove it later
        with nogil:
            # 连接期间让出解释器锁，等待 librados 返回建立结果。
            ret = rados_connect(self.cluster)
        # 失败抛出异常，包装器仍保持原配置状态。
        if ret != 0:
            raise make_ex(ret, "error connecting to the cluster")
        # 只有原生连接成功才允许依赖连接的入口继续。
        self.state = "connected"

    # 查询当前客户端会话的实例编号。
    def get_instance_id(self) -> int:
        """
        Get a global id for current instance
        """
        self.require_state("connected")
        with nogil:
            ret = rados_get_instance_id(self.cluster)
        return ret;

    def get_cluster_stats(self) -> Dict[str, int]:
        """
        Read usage info about the cluster

        This tells you total space, space used, space available, and number
        of objects. These are not updated immediately when data is written,
        they are eventually consistent.
        :returns: contains the following keys:

            - ``kb`` (int) - total space

            - ``kb_used`` (int) - space used

            - ``kb_avail`` (int) - free space available

            - ``num_objects`` (int) - number of objects

        """
        cdef:
            rados_cluster_stat_t stats

        with nogil:
            ret = rados_cluster_stat(self.cluster, &stats)

        if ret < 0:
            raise make_ex(
                ret, "Rados.get_cluster_stats(%s): get_stats failed" % self.rados_id)
        return {'kb': stats.kb,
                'kb_used': stats.kb_used,
                'kb_avail': stats.kb_avail,
                'num_objects': stats.num_objects}

    # 将池编号查询压缩成存在性判断。
    def pool_exists(self, pool_name: str) -> bool:
        """
        Checks if a given pool exists.

        :param pool_name: name of the pool to check

        :raises: :class:`TypeError`, :class:`Error`
        :returns: whether the pool exists, false otherwise.
        """
        self.require_state("connected")

        pool_name_raw = cstr(pool_name, 'pool_name')
        cdef:
            char *_pool_name = pool_name_raw

        with nogil:
            # 使用已连接客户端的池名查询结果判断存在性。
            ret = rados_pool_lookup(self.cluster, _pool_name)
        # 编号零同样表示找到了池。
        if ret >= 0:
            return True
        # 只有池缺失可解释为假，其他查询错误继续抛出。
        elif ret == -errno.ENOENT:
            return False
        else:
            raise make_ex(ret, "error looking up pool '%s'" % pool_name)

    # 按名称查找数值池编号，供后续按编号打开。
    def pool_lookup(self, pool_name: str) -> int:
        """
        Returns a pool's ID based on its name.

        :param pool_name: name of the pool to look up

        :raises: :class:`TypeError`, :class:`Error`
        :returns: pool ID, or None if it doesn't exist
        """
        self.require_state("connected")
        pool_name_raw = cstr(pool_name, 'pool_name')
        cdef:
            char *_pool_name = pool_name_raw

        with nogil:
            # 直接使用底层返回的编号，调用方无需再解析池名。
            ret = rados_pool_lookup(self.cluster, _pool_name)
        # 非负值本身就是池编号。
        if ret >= 0:
            return int(ret)
        # 未找到时返回 None，保留编号零的有效性。
        elif ret == -errno.ENOENT:
            return None
        else:
            raise make_ex(ret, "error looking up pool '%s'" % pool_name)

    # 用池编号反查名称并管理可变长输出缓冲区。
    def pool_reverse_lookup(self, pool_id: int) -> Optional[str]:
        """
        Returns a pool's name based on its ID.

        :param pool_id: ID of the pool to look up

        :raises: :class:`TypeError`, :class:`Error`
        :returns: pool name, or None if it doesn't exist
        """
        self.require_state("connected")
        cdef:
            int64_t _pool_id = pool_id
            size_t size = 512
            char *name = NULL

        try:
            # 从初始容量开始反复查询同一编号。
            while True:
                name = <char *>realloc_chk(name, size)
                with nogil:
                    # 用固定池编号重复反查，输出地址会随扩容变化。
                    ret = rados_pool_reverse_lookup(self.cluster, _pool_id, name, size)
                # 非负结果表示可以解码缓冲区。
                if ret >= 0:
                    break
                # 此处按非 ERANGE 且容量不超过 4096 字节扩容，ENOENT 也会先重试。
                elif ret != -errno.ERANGE and size <= 4096:
                    size *= 2
                # 到达前一分支的容量限制后才把缺失映射为空值。
                elif ret == -errno.ENOENT:
                    return None
                elif ret < 0:
                    raise make_ex(ret, "error reverse looking up pool '%s'" % pool_id)

            return decode_cstr(name)

        finally:
            # 无论查询或解码是否成功都回收名称缓冲区。
            free(name)

    # 根据是否指定放置规则和所有者选择建池接口。
    def create_pool(self, pool_name: str,
                    crush_rule: Optional[int] = None,
                    auid: Optional[int] = None):
        """
        Create a pool:
        - with default settings: if crush_rule=None and auid=None
        - with a specific CRUSH rule: crush_rule given
        - with a specific auid: auid given
        - with a specific CRUSH rule and auid: crush_rule and auid given       
 
        :param pool_name: name of the pool to create
        :param crush_rule: rule to use for placement in the new pool
        :param auid: id of the owner of the new pool

        :raises: :class:`TypeError`, :class:`Error`
        """
        self.require_state("connected")

        pool_name_raw = cstr(pool_name, 'pool_name')
        cdef:
            char *_pool_name = pool_name_raw
            uint8_t _crush_rule
            uint64_t _auid

        # 两项都缺省时沿用集群默认设置。
        if crush_rule is None and auid is None:
            with nogil:
                ret = rados_pool_create(self.cluster, _pool_name)
        # 仅指定规则时按八位规则编号传入。
        elif crush_rule is not None and auid is None:
            _crush_rule = crush_rule
            with nogil:
                ret = rados_pool_create_with_crush_rule(self.cluster, _pool_name, _crush_rule)
        # 仅指定所有者时使用带 AUID 的接口。
        elif crush_rule is None and auid is not None:
            _auid = auid
            with nogil:
                ret = rados_pool_create_with_auid(self.cluster, _pool_name, _auid)
        else:
            # 同时给出两项时按各自的无符号位宽转换。
            _crush_rule = crush_rule
            _auid = auid
            with nogil:
                ret = rados_pool_create_with_all(self.cluster, _pool_name, _auid, _crush_rule)
        # 各建池入口统一把负返回值转为异常。
        if ret < 0:
            raise make_ex(ret, "error creating pool '%s'" % pool_name)

    # 通过输出参数获取指定池所属的基础层编号。
    def get_pool_base_tier(self, pool_id: int) -> int:
        """
        Get base pool

        :returns: base pool, or pool_id if tiering is not configured for the pool
        """
        self.require_state("connected")
        cdef:
            int64_t base_tier = 0
            int64_t _pool_id = pool_id

        with nogil:
            # 请求成功时底层把对应的基础层编号写入输出参数。
            ret = rados_pool_get_base_tier(self.cluster, _pool_id, &base_tier)
        # 先检查查询状态，再读取基础层编号。
        if ret < 0:
            raise make_ex(ret, "get_pool_base_tier(%d)" % pool_id)
        return int(base_tier)

    # 按名称提交删除池请求并传播底层失败。
    def delete_pool(self, pool_name: str):
        """
        Delete a pool and all data inside it.

        The pool is removed from the cluster immediately,
        but the actual data is deleted in the background.

        :param pool_name: name of the pool to delete

        :raises: :class:`TypeError`, :class:`Error`
        """
        self.require_state("connected")

        pool_name_raw = cstr(pool_name, 'pool_name')
        cdef:
            char *_pool_name = pool_name_raw

        with nogil:
            # 释放解释器锁等待删除结果，传入的是池名。
            ret = rados_pool_delete(self.cluster, _pool_name)
        if ret < 0:
            raise make_ex(ret, "error deleting pool '%s'" % pool_name)

    def get_inconsistent_pgs(self, pool_id: int) -> List[str]:
        """
        List inconsistent placement groups in the given pool

        :param pool_id: ID of the pool in which PGs are listed
        :returns: inconsistent placement groups
        """
        self.require_state("connected")
        cdef:
            int64_t pool = pool_id
            size_t size = 512
            char *pgs = NULL

        try:
            while True:
                pgs = <char *>realloc_chk(pgs, size);
                with nogil:
                    ret = rados_inconsistent_pg_list(self.cluster, pool,
                                                     pgs, size)
                if ret > <int>size:
                    size *= 2
                elif ret >= 0:
                    break
                else:
                    raise make_ex(ret, "error calling inconsistent_pg_list")
            return [pg for pg in decode_cstr(pgs[:ret]).split('\0') if pg]
        finally:
            free(pgs)

    # 读取零字节分隔的池名序列。
    def list_pools(self) -> List[str]:
        """
        Gets a list of pool names.

        :returns: list of pool names.
        """
        self.require_state("connected")
        cdef:
            size_t size = 512
            char *c_names = NULL

        try:
            # 每次按当前字节容量请求完整列表。
            while True:
                c_names = <char *>realloc_chk(c_names, size)
                with nogil:
                    # 原生接口返回列表所需字节数，可能超过当前缓冲区。
                    ret = rados_pool_list(self.cluster, c_names, size)
                # 所需字节数超过容量时扩大缓冲区并重新查询。
                if ret > <int>size:
                    size *= 2
                elif ret >= 0:
                    break
            # 只解码返回长度内的内容，过滤尾部空项。
            return [name for name in decode_cstr(c_names[:ret]).split('\0')
                    if name]
        finally:
            # 返回前释放本层分配的列表存储。
            free(c_names)

    # 从已连接的集群获取文件系统标识字符串。
    def get_fsid(self) -> str:
        """
        Get the fsid of the cluster as a hexadecimal string.

        :raises: :class:`Error`
        :returns: cluster fsid
        """
        self.require_state("connected")
        cdef:
            char *ret_buf = NULL
            size_t buf_len = 64

        try:
            # 循环读取直至容量足够或出现不可恢复错误。
            while True:
                ret_buf = <char *>realloc_chk(ret_buf, buf_len)
                with nogil:
                    # 将当前容量传给底层，只有成功后才把输出当作字符串。
                    ret = rados_cluster_fsid(self.cluster, ret_buf, buf_len)
                # ERANGE 表示输出放不下，翻倍后重试。
                if ret == -errno.ERANGE:
                    buf_len = buf_len * 2
                # 其他错误立即退出，清理路径仍会执行。
                elif ret < 0:
                    raise make_ex(ret, "error getting cluster fsid")
                else:
                    break
            return decode_cstr(ret_buf)
        finally:
            free(ret_buf)

    # 按池名创建后续对象请求共用的原生上下文。
    def open_ioctx(self, ioctx_name: str) -> Ioctx:
        """
        Create an io context

        The io context allows you to perform operations within a particular
        pool.

        :param ioctx_name: name of the pool

        :raises: :class:`TypeError`, :class:`Error`
        :returns: Rados Ioctx object
        """
        # 先确认连接可用，再借用客户端句柄。
        self.require_state("connected")
        ioctx_name_raw = cstr(ioctx_name, 'ioctx_name')
        cdef:
            rados_ioctx_t ioctx
            char *_ioctx_name = ioctx_name_raw
        with nogil:
            # 在释放解释器锁期间由 librados 解析池名并填入句柄。
            ret = rados_ioctx_create(self.cluster, _ioctx_name, &ioctx)
        # 创建失败时不发布尚未初始化的上下文。
        if ret < 0:
            raise make_ex(ret, "error opening pool '%s'" % ioctx_name)
        # 包装器保存父客户端和名称，再接管原生句柄。
        io = Ioctx(self, ioctx_name)
        io.io = ioctx
        return io

    # 按数值池编号打开上下文，复制上下文时也走此路径。
    def open_ioctx2(self, pool_id: int) -> Ioctx:
        """
        Create an io context

        The io context allows you to perform operations within a particular
        pool.

        :param pool_id: ID of the pool

        :raises: :class:`TypeError`, :class:`Error`
        :returns: Rados Ioctx object
        """
        # 按编号打开与按名称打开要求相同的连接状态。
        self.require_state("connected")
        cdef:
            rados_ioctx_t ioctx
            int64_t _pool_id = pool_id
        with nogil:
            # 直接传入有符号池编号，避免先反查名称。
            ret = rados_ioctx_create2(self.cluster, _pool_id, &ioctx)
        # 失败时携带请求的池编号，便于区分目标。
        if ret < 0:
            raise make_ex(ret, "error opening pool id '%s'" % pool_id)
        # 包装器以编号的文本形式记录名称。
        io = Ioctx(self, str(pool_id))
        io.io = ioctx
        return io

    # 将命令发往指定监视器或由客户端选择目标。
    def mon_command(self,
                    cmd: str,
                    inbuf: bytes,
                    timeout: int = 0,
                    target: Optional[Union[str, int]] = None) -> Tuple[int, bytes, str]:
        """
        Send a command to the mon.

        mon_command[_target](cmd, inbuf, outbuf, outbuflen, outs, outslen)

        :param cmd: JSON formatted string.
        :param inbuf: optional string.
        :param timeout: This parameter is ignored.
        :param target: name or rank of a specific mon. Optional
        :return: (int ret, string outbuf, string outs)

        Example:

        >>> import json
        >>> c = Rados(conffile='/etc/ceph/ceph.conf')
        >>> c.connect()
        >>> cmd = json.dumps({"prefix": "osd safe-to-destroy", "ids": ["2"], "format": "json"})
        >>> c.mon_command(cmd, b'')
        """
        # NOTE(sileht): timeout is ignored because C API doesn't provide
        # timeout argument, but we keep it for backward compat with old python binding
        self.require_state("connected")
        cmds = [cstr(cmd, 'cmd')]

        # 数字目标先转换为底层接受的文本标识。
        if isinstance(target, int):
        # NOTE(sileht): looks weird but test_monmap_dump pass int
            target = str(target)

        target_raw = cstr(target, 'target', opt=True)

        cdef:
            char *_target = opt_str(target_raw)
            # 命令按字符串数组传递，长度是元素数。
            char **_cmd = to_bytes_array(cmds)
            size_t _cmdlen = len(cmds)

            char *_inbuf = inbuf
            # 输入载荷单独按字节计长，可包含零字节。
            size_t _inbuf_len = len(inbuf)

            char *_outbuf
            size_t _outbuf_len
            char *_outs
            size_t _outs_len

        try:
            # 只有非空目标才走定向发送接口。
            if target_raw:
                with nogil:
                    ret = rados_mon_command_target(self.cluster, _target,
                                                <const char **>_cmd, _cmdlen,
                                                <const char*>_inbuf, _inbuf_len,
                                                &_outbuf, &_outbuf_len,
                                                &_outs, &_outs_len)
            else:
                with nogil:
                    # 未给有效目标时交给客户端选择监视器。
                    ret = rados_mon_command(self.cluster,
                                            <const char **>_cmd, _cmdlen,
                                            <const char*>_inbuf, _inbuf_len,
                                            &_outbuf, &_outbuf_len,
                                            &_outs, &_outs_len)

            # 在释放底层存储前分别复制状态文本和二进制输出。
            my_outs = decode_cstr(_outs[:_outs_len])
            my_outbuf = _outbuf[:_outbuf_len]
            # 两个非空输出分别交回 librados 释放。
            if _outs_len:
                rados_buffer_free(_outs)
            if _outbuf_len:
                rados_buffer_free(_outbuf)
            # 命令失败也返回状态码和输出，供上层解释。
            return (ret, my_outbuf, my_outs)
        finally:
            # 本层只拥有命令指针表，元素仍由 cmds 持有。
            free(_cmd)

    # 按 OSD 编号直接提交命令。
    def osd_command(self,
                    osdid: int,
                    cmd: str,
                    inbuf: bytes,
                    timeout: int = 0) -> Tuple[int, bytes, str]:
        """
        osd_command(osdid, cmd, inbuf, outbuf, outbuflen, outs, outslen)

        :return: (int ret, string outbuf, string outs)
        """
        # NOTE(sileht): timeout is ignored because C API doesn't provide
        # timeout argument, but we keep it for backward compat with old python binding
        self.require_state("connected")

        cmds = [cstr(cmd, 'cmd')]

        cdef:
            int _osdid = osdid
            char **_cmd = to_bytes_array(cmds)
            size_t _cmdlen = len(cmds)

            char *_inbuf = inbuf
            size_t _inbuf_len = len(inbuf)

            char *_outbuf
            size_t _outbuf_len
            char *_outs
            size_t _outs_len

        try:
            with nogil:
                # 将命令项数和输入字节数分别传给目标 OSD。
                ret = rados_osd_command(self.cluster, _osdid,
                                        <const char **>_cmd, _cmdlen,
                                        <const char*>_inbuf, _inbuf_len,
                                        &_outbuf, &_outbuf_len,
                                        &_outs, &_outs_len)

            # 状态按文本解码，载荷按返回字节数保留。
            my_outs = decode_cstr(_outs[:_outs_len])
            my_outbuf = _outbuf[:_outbuf_len]
            # 逐个归还有内容的原生输出缓冲区。
            if _outs_len:
                rados_buffer_free(_outs)
            if _outbuf_len:
                rados_buffer_free(_outbuf)
            return (ret, my_outbuf, my_outs)
        finally:
            # 即使结果转换失败也释放命令指针表。
            free(_cmd)

    # 向管理器发送命令，支持显式指定目标实例。
    def mgr_command(self,
                    cmd: str,
                    inbuf: bytes,
                    timeout: int = 0,
                    target: Optional[str] = None) -> Tuple[int, str, bytes]:
        """
        :return: (int ret, string outbuf, string outs)
        """
        # NOTE(sileht): timeout is ignored because C API doesn't provide
        # timeout argument, but we keep it for backward compat with old python binding
        self.require_state("connected")

        cmds = [cstr(cmd, 'cmd')]
        target_raw = cstr(target, 'target', opt=True)

        cdef:
            char *_target = opt_str(target_raw)

            char **_cmd = to_bytes_array(cmds)
            size_t _cmdlen = len(cmds)

            char *_inbuf = inbuf
            size_t _inbuf_len = len(inbuf)

            char *_outbuf
            size_t _outbuf_len
            char *_outs
            size_t _outs_len

        try:
            # 这里以 None 判断是否指定目标，空串也走定向接口。
            if target_raw is not None:
                with nogil:
                    ret = rados_mgr_command_target(self.cluster,
		                            <const char*>_target,
                                            <const char **>_cmd, _cmdlen,
                                            <const char*>_inbuf, _inbuf_len,
                                            &_outbuf, &_outbuf_len,
                                            &_outs, &_outs_len)
            else:
                with nogil:
                    # 缺省目标由客户端选择管理器。
                    ret = rados_mgr_command(self.cluster,
                                            <const char **>_cmd, _cmdlen,
                                            <const char*>_inbuf, _inbuf_len,
                                            &_outbuf, &_outbuf_len,
                                            &_outs, &_outs_len)

            # 将状态文本和原始载荷复制到 Python 对象。
            my_outs = decode_cstr(_outs[:_outs_len])
            my_outbuf = _outbuf[:_outbuf_len]
            # 按各自的返回长度判断是否释放原生输出。
            if _outs_len:
                rados_buffer_free(_outs)
            if _outbuf_len:
                rados_buffer_free(_outbuf)
            # 实际返回次序是状态码、二进制载荷、文本。
            return (ret, my_outbuf, my_outs)
        finally:
            # 释放封装单条命令所用的指针数组。
            free(_cmd)

    # 通过放置组标识提交命令，由底层负责路由。
    def pg_command(self,
                   pgid: str,
                   cmd: str,
                   inbuf: bytes,
                   timeout: int = 0) -> Tuple[int, bytes, str]:
        """
        pg_command(pgid, cmd, inbuf, outbuf, outbuflen, outs, outslen)

        :return: (int ret, string outbuf, string outs)
        """
        # NOTE(sileht): timeout is ignored because C API doesn't provide
        # timeout argument, but we keep it for backward compat with old python binding
        self.require_state("connected")

        pgid_raw = cstr(pgid, 'pgid')
        cmds = [cstr(cmd, 'cmd')]

        cdef:
            char *_pgid = pgid_raw
            char **_cmd = to_bytes_array(cmds)
            size_t _cmdlen = len(cmds)

            char *_inbuf = inbuf
            size_t _inbuf_len = len(inbuf)

            char *_outbuf
            size_t _outbuf_len
            char *_outs
            size_t _outs_len

        try:
            with nogil:
                # 目标 PG 与命令数组分开传递，输入按字节计长。
                ret = rados_pg_command(self.cluster, _pgid,
                                       <const char **>_cmd, _cmdlen,
                                       <const char *>_inbuf, _inbuf_len,
                                       &_outbuf, &_outbuf_len,
                                       &_outs, &_outs_len)

            # 先复制两路输出，避免释放后继续借用原生地址。
            my_outs = decode_cstr(_outs[:_outs_len])
            my_outbuf = _outbuf[:_outbuf_len]
            # 非空状态和载荷分别由 librados 回收。
            if _outs_len:
                rados_buffer_free(_outs)
            if _outbuf_len:
                rados_buffer_free(_outbuf)
            return (ret, my_outbuf, my_outs)
        finally:
            # 清理命令表不改变返回给调用方的状态码。
            free(_cmd)

    # 等待客户端取得最新 OSDMap，直接返回等待状态。
    def wait_for_latest_osdmap(self) -> int:
        self.require_state("connected")
        with nogil:
            ret = rados_wait_for_latest_osdmap(self.cluster)
        return ret

    # 将指定客户端地址加入阻止列表。
    def blocklist_add(self, client_address: str, expire_seconds: int = 0):
        """
        Blocklist a client from the OSDs

        :param client_address: client address
        :param expire_seconds: number of seconds to blocklist

        :raises: :class:`Error`
        """
        self.require_state("connected")
        client_address_raw = cstr(client_address, 'client_address')
        cdef:
            # 有效期以秒为单位，零值原样交给原生接口。
            uint32_t _expire_seconds = expire_seconds
            char *_client_address = client_address_raw

        with nogil:
            ret = rados_blocklist_add(self.cluster, _client_address, _expire_seconds)
        # 添加失败时携带目标地址抛出异常。
        if ret < 0:
            raise make_ex(ret, "error blocklisting client '%s'" % client_address)

    def monitor_log(self, level: str,
                    callback: Optional[Callable[[object, str, str, str, int, int, int, str, str], None]] = None,
                    arg: Optional[object] = None):
        if level not in MONITOR_LEVELS:
            raise LogicError("invalid monitor level " + level)
        if callback is not None and not callable(callback):
            raise LogicError("callback must be a callable function or None")

        level_raw = cstr(level, 'level')
        cdef char *_level = level_raw

        if callback is None:
            with nogil:
                r = rados_monitor_log(self.cluster, <const char*>_level, NULL, NULL)
            self.monitor_callback = None
            self.monitor_callback2 = None
            return

        cb = (callback, arg)
        cdef PyObject* _arg = <PyObject*>cb
        with nogil:
            r = rados_monitor_log(self.cluster, <const char*>_level,
                                  <rados_log_callback_t>&__monitor_callback, _arg)

        if r:
            raise make_ex(r, 'error calling rados_monitor_log')
        # NOTE(sileht): Prevents the callback method from being garbage collected
        self.monitor_callback = cb
        self.monitor_callback2 = None

    def monitor_log2(self, level: str,
                     callback: Optional[Callable[[object, str, str, str, str, int, int, int, str, str], None]] = None,
                     arg: Optional[object] = None):
        if level not in MONITOR_LEVELS:
            raise LogicError("invalid monitor level " + level)
        if callback is not None and not callable(callback):
            raise LogicError("callback must be a callable function or None")

        level_raw = cstr(level, 'level')
        cdef char *_level = level_raw

        if callback is None:
            with nogil:
                r = rados_monitor_log2(self.cluster, <const char*>_level, NULL, NULL)
            self.monitor_callback = None
            self.monitor_callback2 = None
            return

        cb = (callback, arg)
        cdef PyObject* _arg = <PyObject*>cb
        with nogil:
            r = rados_monitor_log2(self.cluster, <const char*>_level,
                                  <rados_log_callback2_t>&__monitor_callback2, _arg)

        if r:
            raise make_ex(r, 'error calling rados_monitor_log')
        # NOTE(sileht): Prevents the callback method from being garbage collected
        self.monitor_callback = None
        self.monitor_callback2 = cb

    # 以服务名和守护进程名登记实例元数据。
    def service_daemon_register(self, service: str, daemon: str, metadata: Dict[str, str]):
        """
        :param str service: service name (e.g. "rgw")
        :param str daemon: daemon name (e.g. "gwfoo")
        :param dict metadata: static metadata about the register daemon
               (e.g., the version of Ceph, the kernel version.)
        """
        service_raw = cstr(service, 'service')
        daemon_raw = cstr(daemon, 'daemon')
        # 转成原生接口要求的连续键值字符串。
        metadata_dict = flatten_dict(metadata, 'metadata')
        cdef:
            char *_service = service_raw
            char *_daemon = daemon_raw
            char *_metadata = metadata_dict

        with nogil:
            ret = rados_service_register(self.cluster, _service, _daemon, _metadata)
        # 登记失败时通过异常返回原生状态。
        if ret != 0:
            raise make_ex(ret, "error calling service_register()")

    # 更新当前服务实例上报的状态键值。
    def service_daemon_update(self, status: Dict[str, str]):
        status_dict = flatten_dict(status, 'status')
        cdef:
            char *_status = status_dict

        with nogil:
            # 在状态字符串仍有效时交给客户端更新。
            ret = rados_service_update_status(self.cluster, _status)
        if ret != 0:
            raise make_ex(ret, "error calling service_daemon_update()")


# 保存复合读操作的 OMAP 结果游标，读取前须等操作完成。
cdef class OmapIterator(object):
    """Omap iterator"""

    # 引用发起读取的池上下文。
    cdef public Ioctx ioctx
    # 由调用者选择把键转换成文本还是字节。
    cdef public object omap_key_type
    # 组装读操作时传出游标，结果由原生层填充。
    cdef rados_omap_iter_t ctx

    # 初始化时只绑定上下文和键转换函数。
    def __cinit__(self, Ioctx ioctx, omap_key_type):
        self.ioctx = ioctx
        self.omap_key_type = omap_key_type

    # 迭代复用当前位置，不重开读操作。
    def __iter__(self):
        return self

    # 每次取一个键及其可选二进制值。
    def __next__(self):
        """
        Get the next key-value pair in the object
        :returns: next rados.OmapItem
        """
        cdef:
            char *key_ = NULL
            char *val_ = NULL
            size_t len_

        with nogil:
            # 向原生游标借用当前项地址和长度。
            ret = rados_omap_get_next(self.ctx, &key_, &val_, &len_)

        # 迭代失败与正常耗尽分开处理。
        if ret != 0:
            raise make_ex(ret, "error iterating over the omap")
        # 空键指针标识结束，值指针为空仍可返回键。
        if key_ == NULL:
            raise StopIteration()
        key = self.omap_key_type(key_)
        val = None
        # 有值时按字节长度复制，保留内嵌零字节。
        if val_ != NULL:
            val = val_[:len_]
        return (key, val)

    # 提前停止枚举也要结束原生 OMAP 游标。
    def __dealloc__(self):
        with nogil:
            rados_omap_get_end(self.ctx)


# 将池内对象枚举结果包装成带定位信息的对象。
cdef class ObjectIterator(object):
    """rados.Ioctx Object iterator"""

    # 原生游标记录跨次调用的枚举进度。
    cdef rados_list_ctx_t ctx

    # 产出的对象继续使用该池上下文。
    cdef public object ioctx

    # 构造时打开枚举，失败则无法开始取项。
    def __cinit__(self, Ioctx ioctx):
        self.ioctx = ioctx

        with nogil:
            ret = rados_nobjects_list_open(ioctx.io, &self.ctx)
        # 原生列表建立失败时还没有可用的对象游标。
        if ret < 0:
            raise make_ex(ret, "error iterating over the objects in ioctx '%s'"
                          % self.ioctx.name)

    # 重复获取迭代器沿用同一枚举位置。
    def __iter__(self):
        return self

    # 一次取回对象名、定位键及命名空间。
    def __next__(self):
        """
        Get the next object name and locator in the pool

        :raises: StopIteration
        :returns: next rados.Ioctx Object
        """
        cdef:
            const char *key_ = NULL
            const char *locator_ = NULL
            const char *nspace_ = NULL
            size_t key_size_ = 0
            size_t locator_size_ = 0
            size_t nspace_size_ = 0

        with nogil:
            # 同时接收三段数据各自的字节数。
            ret = rados_nobjects_list_next2(self.ctx, &key_, &locator_, &nspace_,
                                            &key_size_, &locator_size_, &nspace_size_)

        # 这里把所有负值都作为结束信号，不再区分底层错误。
        if ret < 0:
            raise StopIteration()

        # 按返回长度复制各字段，缺失的可选指针保留为空值。
        key = decode_cstr(key_[:key_size_])
        locator = decode_cstr(locator_[:locator_size_]) if locator_ != NULL else None
        nspace = decode_cstr(nspace_[:nspace_size_]) if nspace_ != NULL else None
        # 携带枚举时的定位信息，供后续对象访问时切换。
        return Object(self.ioctx, key, locator, nspace)

    # 对象枚举结束后关闭本次列表句柄。
    def __dealloc__(self):
        with nogil:
            rados_nobjects_list_close(self.ctx)


# 按名称和二进制值遍历单个对象的扩展属性。
cdef class XattrIterator(object):
    """Extended attribute iterator"""

    # 原生属性集合由结束接口回收。
    cdef rados_xattrs_iter_t it
    # 借用下方编码对象的字符地址。
    cdef char* _oid

    # 持有执行查询的池包装器。
    cdef public Ioctx ioctx
    # 保存编码结果以维持对象名指针的有效期。
    cdef public object oid

    # 构造时一次取得属性迭代句柄。
    def __cinit__(self, Ioctx ioctx, oid):
        self.ioctx = ioctx
        self.oid = cstr(oid, 'oid')
        self._oid = self.oid

        with nogil:
            ret = rados_getxattrs(ioctx.io,  self._oid, &self.it)
        # 获取失败时按对象名报告错误。
        if ret != 0:
            raise make_ex(ret, "Failed to get rados xattrs for object %r" % oid)

    # 返回原游标以继续上次的属性枚举。
    def __iter__(self):
        return self

    # 取下一项时区分读取错误和空名称指针。
    def __next__(self):
        """
        Get the next xattr on the object

        :raises: StopIteration
        :returns: pair - of name and value of the next Xattr
        """
        cdef:
            const char *name_ = NULL
            const char *val_ = NULL
            size_t len_ = 0

        with nogil:
            # 属性值长度由接口单独返回。
            ret = rados_getxattrs_next(self.it, &name_, &val_, &len_)
        # 取项失败先传播错误，不能把失败解释成属性耗尽。
        if ret != 0:
            raise make_ex(ret, "error iterating over the extended attributes \
in '%s'" % self.oid)
        # 名称为空指针才表示属性已取完。
        if name_ == NULL:
            raise StopIteration()
        name = decode_cstr(name_)
        # 值按长度复制，避免二进制内容被截断。
        val = val_[:len_]
        return (name, val)

    # 析构时结束属性枚举并归还原生结果。
    def __dealloc__(self):
        with nogil:
            rados_getxattrs_end(self.it)


# 先收集池快照编号，迭代时再逐个查询名称。
cdef class SnapIterator(object):
    """Snapshot iterator"""

    # 名称反查需要原池的上下文。
    cdef public Ioctx ioctx

    # 连续存放原生快照编号，容量按元素个数申请。
    cdef rados_snap_t *snaps
    # 有效编号数决定迭代上界。
    cdef int max_snap
    # 下一次读取的数组下标，从零开始。
    cdef int cur_snap

    # 构造阶段取得本次枚举的编号集合。
    def __cinit__(self, Ioctx ioctx):
        self.ioctx = ioctx
        # We don't know how big a buffer we need until we've called the
        # function. So use the exponential doubling strategy.
        cdef int num_snaps = 10
        # 容量不足时重取整个编号列表。
        while True:
            # 分配器接收字节数，需乘以单个编号的大小。
            self.snaps = <rados_snap_t*>realloc_chk(self.snaps,
                                                    num_snaps *
                                                    sizeof(rados_snap_t))

            with nogil:
                # 列表接口接收元素容量，成功返回实际个数。
                ret = rados_ioctx_snap_list(ioctx.io, self.snaps, num_snaps)
            # 保存本次实际取得的编号数，避免把容量当成条目数。
            if ret >= 0:
                self.max_snap = ret
                break
            # 仅在 ERANGE 时扩大数组，其他错误直接中止。
            elif ret != -errno.ERANGE:
                raise make_ex(ret, "error calling rados_snap_list for \
ioctx '%s'" % self.ioctx.name)
            num_snaps = num_snaps * 2
        self.cur_snap = 0

    # 继续当前编号数组的遍历。
    def __iter__(self) -> 'SnapIterator':
        return self

    # 将当前编号解析为具名快照。
    def __next__(self) -> 'Snap':
        """
        Get the next Snapshot

        :raises: :class:`Error`, StopIteration
        :returns: next snapshot
        """
        # 到达实际条目数即停止，余下分配空间无效。
        if self.cur_snap >= self.max_snap:
            raise StopIteration

        cdef:
            rados_snap_t snap_id = self.snaps[self.cur_snap]
            int name_len = 10
            char *name = NULL

        try:
            # 名称长度未知，按字节容量循环查询。
            while True:
                name = <char *>realloc_chk(name, name_len)
                with nogil:
                    # 用当前编号反查名称，原生接口按字节容量检查输出空间。
                    ret = rados_ioctx_snap_get_name(self.ioctx.io, snap_id, name, name_len)
                if ret == 0:
                    break
                # 只有缓冲区不足才翻倍重试名称查询。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, "rados_snap_get_name error")
                else:
                    name_len = name_len * 2

            # 先构造结果再推进下标，查询出错不会跳过该项。
            snap = Snap(self.ioctx, decode_cstr(name[:name_len]).rstrip('\0'), snap_id)
            self.cur_snap = self.cur_snap + 1
            return snap
        finally:
            # 临时名称缓冲区在每次取项结束时释放。
            free(name)


# 以池和编号标识快照，保留便于访问的名称。
cdef class Snap(object):
    """Snapshot object"""
    # 查询时间戳时复用原池句柄。
    cdef public Ioctx ioctx
    # 保存枚举或查找时得到的名称。
    cdef public object name

    # NOTE(sileht): old API was storing the ctypes object
    # instead of the value ....
    # 原生编号用于后续精确查询。
    cdef public rados_snap_t snap_id

    # 将同一次查找的池、名称和编号绑定在一起。
    def __cinit__(self, Ioctx ioctx, object name, rados_snap_t snap_id):
        self.ioctx = ioctx
        self.name = name
        self.snap_id = snap_id

    def __str__(self):
        return "rados.Snap(ioctx=%s,name=%s,snap_id=%d)" \
            % (str(self.ioctx), self.name, self.snap_id)

    # 获取快照时间并按本地时区转换。
    def get_timestamp(self) -> float:
        """
        Find when a snapshot in the current pool occurred

        :raises: :class:`Error`
        :returns: the data and time the snapshot was created
        """
        cdef time_t snap_time

        with nogil:
            # 传入编号而非名称，时间由输出参数返回。
            ret = rados_ioctx_snap_get_stamp(self.ioctx.io, self.snap_id, &snap_time)
        # 原生查询失败时不能使用输出时间。
        if ret != 0:
            raise make_ex(ret, "rados_ioctx_snap_get_stamp error")
        # 秒级时间戳实际转换为 datetime 对象。
        return datetime.fromtimestamp(snap_time)

# https://github.com/cython/cython/issues/1370
unicode = str

# 每笔异步请求用一个包装器关联原生结果、回调和输出存储。
cdef class Completion(object):
    """completion object"""

    cdef public:
         # 完成清理需要回到登记引用的同一个池上下文。
         Ioctx ioctx
         # 原生完成入口首先调用这个 Python 函数。
         object oncomplete
         # 兼容回调由同一次分发顺序调用，没有独立的持久化事件。
         object onsafe

    cdef:
         # 此成员预留完成函数指针，实际注册使用局部变量。
         rados_callback_t complete_cb
         # 当前创建接口不注册单独的安全回调。
         rados_callback_t safe_cb
         # 持有创建接口交出的原生引用，等待和查询均依赖它。
         rados_completion_t rados_comp
         # 读和类方法调用可在此保存由本层持有的新字节对象引用。
         PyObject* buf

    # 先保存 Python 依赖，原生句柄由创建成功后的调用者补入。
    def __cinit__(self, Ioctx ioctx, object oncomplete, object onsafe):
        self.oncomplete = oncomplete
        self.onsafe = onsafe
        self.ioctx = ioctx

    # 兼容查询直接复用完成标志。
    def is_safe(self) -> bool:
        """
        Is an asynchronous operation safe?

        This does not imply that the safe callback has finished.

        :returns: True if the operation is safe
        """
        # 这里不会额外查询副本或等待第二轮确认。
        return self.is_complete()

    # 查询原生操作是否结束，错误结果同样会置位。
    def is_complete(self) -> bool:
        """
        Has an asynchronous operation completed?

        This does not imply that the safe callback has finished.

        :returns: True if the operation is completed
        """
        with nogil:
            # 原生层在完成对象锁下读取标志，不等待用户回调返回。
            ret = rados_aio_is_complete(self.rados_comp)
        return ret == 1

    # 安全等待沿用普通完成等待的条件。
    def wait_for_safe(self):
        """
        Wait for an asynchronous operation to be marked safe

        wait_for_safe() is an alias of wait_for_complete()  since Luminous
        """
        self.wait_for_complete()

    # 等到原生结果可读，调用者仍需检查操作返回值。
    def wait_for_complete(self):
        """
        Wait for an asynchronous operation to complete

        This does not imply that the complete callback has finished.
        """
        # 等待时释放解释器锁，让回调线程也能进入 Python。
        with nogil:
            # 原生条件变量在完成对象锁下复查标志，唤醒后仍需重新取得该锁。
            rados_aio_wait_for_complete(self.rados_comp)

    # 兼容入口同样等待完成回调退出。
    def wait_for_safe_and_cb(self):
        """
        Wait for an asynchronous operation to be marked safe and for
        the safe callback to have returned
        """
        return self.wait_for_complete_and_cb()

    # 除完成标志外，还等原生层清空注册的回调指针。
    def wait_for_complete_and_cb(self):
        """
        Wait for an asynchronous operation to complete and for the
        complete callback to have returned

        :returns:  whether the operation is completed
        """
        # 让出解释器锁，否则正在分发的 Python 回调可能无法返回。
        with nogil:
            # 原生分发器在回调返回后清空指针并通知等待者，未注册回调时只等完成标志。
            ret = rados_aio_wait_for_complete_and_cb(self.rados_comp)
        # 此处返回等待接口状态，操作结果另取。
        return ret

    # 在完成后读取本次操作的原始返回值。
    def get_return_value(self) -> int:
        """
        Get the return value of an asychronous operation

        The return value is set when the operation is complete or safe,
        whichever comes first.

        :returns: return value of the operation
        """
        with nogil:
            # 读取本身不等待完成，初始零值不能作为写成功的依据。
            ret = rados_aio_get_return_value(self.rados_comp)
        return ret

    # 分别释放本层持有的输出字节对象和原生完成引用。
    def __dealloc__(self):
        """
        Release a completion

        Call this when you no longer need the completion. It may not be
        freed immediately if the operation is not acked and committed.
        """
        # 未分配输出时允许空指针，已分配时减少一次引用。
        ref.Py_XDECREF(self.buf)
        self.buf = NULL
        # 创建中途失败可能尚未取得原生句柄。
        if self.rados_comp != NULL:
            with nogil:
                # 归还调用方引用，在途操作持有的引用独立释放。
                rados_aio_release(self.rados_comp)
                self.rados_comp = NULL

    # 原生回调进入后先运行用户代码，期间不持有列表锁。
    def _complete(self):
        # 用户可在此读取最终返回码，不能在同一回调内等待自身退出。
        self.oncomplete(self)
        # 只有前一个回调正常返回才会继续调用兼容回调。
        if self.onsafe:
            self.onsafe(self)
        # 清理位于普通返回路径，回调抛出异常会跳过这里。
        self._cleanup()

    # 提交失败和回调正常退出共用引用撤销路径。
    def _cleanup(self):
        # 与登记方共用池级锁，避免两个线程同时修改跟踪列表。
        with self.ioctx.lock:
            # 这里重新判断公开的回调属性，用户若在回调中清空它，原登记项就会留下。
            if self.oncomplete:
                self.ioctx.complete_completions.remove(self)
            # 兼容回调对应的引用也要单独撤销。
            if self.onsafe:
                self.ioctx.safe_completions.remove(self)


# 由上下文管理器配对复合操作句柄的创建和释放。
class OpCtx(object):
    # 进入时返回已分配原生句柄的操作对象。
    def __enter__(self):
        return self.create()

    # 退出时即使出现异常也释放，提交须由调用者显式执行。
    def __exit__(self, type, msg, traceback):
        self.release()


# 按调用顺序构造单对象复合写，直到 operate 才选择目标提交。
cdef class WriteOp(object):
    # 原生句柄保存尚待执行的子操作。
    cdef rados_write_op_t write_op

    # 创建空操作并返回当前包装器以便继续组装。
    def create(self):
        with nogil:
            self.write_op = rados_create_write_op()
        return self

    # 释放操作构造器，不能靠释放触发提交。
    def release(self):
        with nogil:
            rados_release_write_op(self.write_op)

    # 加入创建子操作，排他模式决定已有对象是否造成冲突。
    def new(self, exclusive: Optional[int] = None):
        """
        Create the object.
        """

        cdef:
            int _exclusive = exclusive

        with nogil:
            # 最后一个空指针表示不提供对象类别。
            rados_write_op_create(self.write_op, _exclusive, NULL)


    # 在当前序列中加入删除对象动作。
    def remove(self):
        """
        Remove object.
        """
        with nogil:
            rados_write_op_remove(self.write_op)

    # 为最近加入的子操作设置标志。
    def set_flags(self, flags: int = LIBRADOS_OPERATION_NOFLAG):
        """
        Set flags for the last operation added to this write_op.

        :param flags: flags to apply to the last operation
        """

        cdef:
            int _flags = flags

        with nogil:
            rados_write_op_set_flags(self.write_op, _flags)

    # 加入设置扩展属性的动作。
    def set_xattr(self, xattr_name: str, xattr_value: bytes):
        """
        Set an extended attribute on an object.

        :param xattr_name: name of the xattr
        :param xattr_value: buffer to set xattr to
        """
        xattr_name_raw = cstr(xattr_name, 'xattr_name')
        cdef:
            char *_xattr_name = xattr_name_raw
            char *_xattr_value = xattr_value
            # 属性值按实际字节数传递，名称按字符串传递。
            size_t _xattr_value_len = len(xattr_value)
        with nogil:
            rados_write_op_setxattr(self.write_op, _xattr_name, _xattr_value, _xattr_value_len)

    # 把指定名称的属性删除加入写序列。
    def rm_xattr(self, xattr_name: str):
        """  
        Removes an extended attribute on from an object.
        :param xattr_name: name of the xattr to remove
        """
        xattr_name_raw = cstr(xattr_name, 'xattr_name')
        cdef:
            char *_xattr_name = xattr_name_raw
        with nogil:
            rados_write_op_rmxattr(self.write_op, _xattr_name)

    # 加入尾部追加，由执行时的对象长度决定起点。
    def append(self, to_write: bytes):
        """
        Append data to an object synchronously

        :param to_write: data to write
        """

        cdef:
            char *_to_write = to_write
            size_t length = len(to_write)

        with nogil:
            rados_write_op_append(self.write_op, _to_write, length)

    # 加入整对象替换，旧数据的尾部不会保留。
    def write_full(self, to_write: bytes):
        """
        Write whole object, atomically replacing it.

        :param to_write: data to write
        """

        cdef:
            char *_to_write = to_write
            size_t length = len(to_write)

        with nogil:
            rados_write_op_write_full(self.write_op, _to_write, length)

    # 加入从给定字节偏移开始的局部写。
    def write(self, to_write: bytes, offset: int = 0):
        """
        Write to offset.

        :param to_write: data to write
        :param offset: byte offset in the object to begin writing at
        """

        cdef:
            char *_to_write = to_write
            size_t length = len(to_write)
            uint64_t _offset = offset

        with nogil:
            # 长度取输入字节数，偏移单独传递。
            rados_write_op_write(self.write_op, _to_write, length, _offset)

    # 把版本检查放进同一操作，避免先查再写之间出现并发修改。
    def assert_version(self, version: int):
        """
        Check if object's version is the expected one.

        :param version: expected version of the object
        :param type: int
        """
        cdef:
            uint64_t _version = version

        with nogil:
            rados_write_op_assert_version(self.write_op, _version)

    # 指定从偏移开始需要置零的字节数。
    def zero(self, offset: int, length: int):
        """
        Zero part of an object.

        :param offset: byte offset in the object to begin writing at
        :param offset: number of zero to write
        """

        cdef:
            size_t _length = length
            uint64_t _offset = offset

        with nogil:
            rados_write_op_zero(self.write_op, _offset, _length)

    # 将目标长度设为给定的字节位置。
    def truncate(self, offset: int):
        """
        Truncate an object.

        :param offset: byte offset in the object to begin truncating at
        """

        cdef:
            uint64_t _offset = offset

        with nogil:
            rados_write_op_truncate(self.write_op,  _offset)

    # 加入对象类方法调用，随复合写一起执行。
    def execute(self, cls: str, method: str, data: bytes):
        """
        Execute an OSD class method on an object
        
        :param cls: name of the object class
        :param method: name of the method
        :param data: input data
        """

        cls_raw = cstr(cls, 'cls')
        method_raw = cstr(method, 'method')
        cdef:
            char *_cls = cls_raw
            char *_method = method_raw
            char *_data = data
            size_t _data_len = len(data)

        with nogil:
            # 输入按长度传入，未提供单独保存方法返回码的位置。
            rados_write_op_exec(self.write_op, _cls, _method, _data, _data_len, NULL)

    # 用一段模式数据描述更长的重复写入。
    def writesame(self, to_write: bytes, write_len: int, offset: int = 0):
        """
        Write the same buffer multiple times

        :param to_write: data to write
        :param write_len: total number of bytes to write
        :param offset: byte offset in the object to begin writing at
        """
        cdef:
            char *_to_write = to_write
            size_t _data_len = len(to_write)
            size_t _write_len = write_len
            uint64_t _offset = offset
        with nogil:
             # 模式长度和目标覆盖长度分别传入，二者均以字节计。
             rados_write_op_writesame(self.write_op, _to_write, _data_len, _write_len, _offset)

    # 加入范围比较，可作为同一复合写中后续修改的前置检查。
    def cmpext(self, cmp_buf: bytes, offset: int = 0):
        """
        Ensure that given object range (extent) satisfies comparison

        :param cmp_buf: buffer containing bytes to be compared with object contents
        :param offset: object byte offset at which to start the comparison
        """
        cdef:
            char *_cmp_buf = cmp_buf
            size_t _cmp_buf_len = len(cmp_buf)
            uint64_t _offset = offset
        with nogil:
            # 末尾空指针表示不单独接收比较结果。
            rados_write_op_cmpext(self.write_op, _cmp_buf, _cmp_buf_len, _offset, NULL)

    # 按指定比较关系检查 OMAP 值，默认要求相等。
    def omap_cmp(self, key: OMAP_KEY_TYPE, val: OMAP_KEY_TYPE, cmp_op: int = LIBRADOS_CMPXATTR_OP_EQ):
        """
        Ensure that an omap key value satisfies comparison

        :param key: omap key whose associated value is evaluated for comparison
        :param val: value to compare with
        :param cmp_op: comparison operator, one of LIBRADOS_CMPXATTR_OP_EQ (1),
            LIBRADOS_CMPXATTR_OP_GT (3), or LIBRADOS_CMPXATTR_OP_LT (5).
        """
        key_raw = cstr(key, 'key')
        val_raw = cstr(val, 'val')
        cdef:
            char *_key = key_raw
            char *_val = val_raw
            # 此处取原值长度，非 ASCII 文本的字符数可能小于编码字节数。
            size_t _val_len = len(val)
            uint8_t _comparison_operator = cmp_op
        with nogil:
            rados_write_op_omap_cmp(self.write_op, _key, _comparison_operator, _val, _val_len, NULL)

# 复合写通过上下文管理器自动配对创建与释放。
class WriteOpCtx(WriteOp, OpCtx):
    """write operation context manager"""


# 复合读可同时携带比较条件和多个 OMAP 查询。
cdef class ReadOp(object):
    # 保存原生读操作，结果由各子操作的输出参数接收。
    cdef rados_read_op_t read_op

    # 分配空读操作供调用方继续追加子操作。
    def create(self):
        with nogil:
            self.read_op = rados_create_read_op()
        return self

    # 结束构造器使用期，结果游标有各自的释放入口。
    def release(self):
        with nogil:
            rados_release_read_op(self.read_op)

    # 在指定字节范围加入只读比较。
    def cmpext(self, cmp_buf: bytes, offset: int = 0):
        """
        Ensure that given object range (extent) satisfies comparison

        :param cmp_buf: buffer containing bytes to be compared with object contents
        :param offset: object byte offset at which to start the comparison
        """
        cdef:
            char *_cmp_buf = cmp_buf
            size_t _cmp_buf_len = len(cmp_buf)
            uint64_t _offset = offset
        with nogil:
            # 比较不单独接收返回码，调用方需检查整笔操作结果。
            rados_read_op_cmpext(self.read_op, _cmp_buf, _cmp_buf_len, _offset, NULL)

    # 修改最近一个读子操作的标志。
    def set_flags(self, flags: int = LIBRADOS_OPERATION_NOFLAG):
        """
        Set flags for the last operation added to this read_op.

        :param flags: flags to apply to the last operation
        """

        cdef:
            int _flags = flags

        with nogil:
            rados_read_op_set_flags(self.read_op, _flags)


# 让复合读在退出管理块时释放原生操作句柄。
class ReadOpCtx(ReadOp, OpCtx):
    """read operation context manager"""


# 原生通知线程取得解释器锁后把借用的参数还原为 Watch。
cdef void __watch_callback(void *_arg, int64_t _notify_id, uint64_t _cookie,
                           uint64_t _notifier_id, void *_data,
                           size_t _data_len) with gil:
    """
    Watch callback
    """
    # 注册时传入的是观察包装器地址，局部引用覆盖本次分发。
    cdef object watch = <object>_arg
    data = None
    # 有载荷时按显式字节数复制，空指针则保持 None。
    if _data != NULL:
        data = (<char *>_data)[:_data_len]
    # 将原生 cookie 放到 Python 回调约定的观察标识位置。
    watch._callback(_notify_id, _notifier_id, _cookie, data)

# 观察失效时通过独立入口转交错误码。
cdef void __watch_error_callback(void *_arg, uint64_t _cookie,
                                 int _error) with gil:
    """
    Watch error callback
    """
    cdef object watch = <object>_arg
    # 错误通知沿用观察标识，无需发送正常应答。
    watch._error_callback(_cookie, _error)


# 维护对象观察注册，收到通知后用对应标识应答。
cdef class Watch(object):
    """watch object"""

    cdef:
        # 注册成功后保存 cookie，零表示无需注销。
        object id
        # 独立打开的池上下文供应答和注销使用。
        Ioctx ioctx
        # 保存编码后的对象名，通知应答仍需指定它。
        object oid
        # 正常回调的返回值作为应答内容。
        object callback
        # 可选错误处理函数接收观察标识和原生错误。
        object error_callback

    # 先准备回调依赖，再向底层登记观察。
    def __cinit__(self, Ioctx ioctx, object oid, object callback,
                  object error_callback, object timeout):
        self.id = 0
        # 复制池和命名空间，使关闭观察时可单独关闭上下文。
        self.ioctx = ioctx.dup()
        self.oid = cstr(oid, 'oid')
        self.callback = callback
        self.error_callback = error_callback

        # 未给观察超时时间时传零，采用底层默认值。
        if timeout is None:
            timeout = 0

        cdef:
            char *_oid = self.oid
            uint64_t _cookie;
            uint32_t _timeout = timeout;
            # 原生层借用包装器地址作为两个回调的共同参数。
            void *_args = <PyObject*>self

        with nogil:
            # 一并注册通知与错误入口，超时按秒传入。
            ret = rados_watch3(self.ioctx.io, _oid, &_cookie,
                               <rados_watchcb2_t>&__watch_callback,
                               <rados_watcherrcb_t>&__watch_error_callback,
                               _timeout, _args)
        # 注册失败时标识仍为零，析构不会发起注销。
        if ret < 0:
            raise make_ex(ret, "watch error")

        # 只有成功才发布由底层分配的观察标识。
        self.id = int(_cookie);

    # 进入管理块时观察已在构造阶段注册。
    def __enter__(self):
        return self

    # 退出时注销观察，块内异常继续传播。
    def __exit__(self, type_, value, traceback):
        self.close()
        return False

    # 析构仅尝试关闭仍有注册标识的观察。
    def __dealloc__(self):
        # 未完成注册或已注销的观察没有待释放的标识。
        if self.id == 0:
            return
        # 注销前要求父客户端仍处于连接状态。
        self.ioctx.rados.require_state("connected")
        self.close()

    # 由用户回调生成本次通知的应答。
    def _callback(self, notify_id, notifier_id, watch_id, data):
        # 先交付通知编号、发送者、观察标识和可选载荷。
        replay = self.callback(notify_id, notifier_id, watch_id, data)

        cdef:
            rados_ioctx_t _io = <rados_ioctx_t>self.ioctx.io
            char *_obj = self.oid
            int64_t _notify_id = notify_id
            uint64_t _cookie = watch_id
            char *_replay = NULL
            int _replay_len = 0

        # 有返回内容时编码为字节串并计算应答长度。
        if replay is not None:
            replay = cstr(replay, 'replay')
            _replay = replay
            _replaylen = len(replay)

        with nogil:
            # 用通知编号和观察标识匹配应答，传入的 _replaylen 仅在有返回内容时赋值。
            rados_notify_ack(_io, _obj, _notify_id, _cookie, _replay,
                             _replaylen)

    # 只向显式提供的错误回调转交观察故障。
    def _error_callback(self, watch_id, error):
        # 没有错误处理函数时直接结束此次通知。
        if self.error_callback is None:
            return
        self.error_callback(watch_id, error)

    # 向调用者公开当前注册标识。
    def get_id(self) -> int:
        return self.id

    # 查询距最近一次确认观察有效经过的时间。
    def check(self):
        """
        Check on watch validity.

        :raises: :class:`Error`
        :returns: timedelta since last confirmed valid
        """
        self.ioctx.require_ioctx_open()

        cdef:
            uint64_t _cookie = self.id

        with nogil:
            # 以注册标识查询观察状态，无需重新注册。
            ret = rados_watch_check(self.ioctx.io, _cookie)
        # 负值表示观察检查失败，不能当作时间间隔。
        if ret < 0:
            raise make_ex(ret, "check error")

        # 原生非负结果以毫秒计。
        return timedelta(milliseconds=ret)

    # 先注销注册，再等待已派发的观察回调退出。
    def close(self):
        """
        Unregister an interest in an object.

        :raises: :class:`Error`
        """
        # 标识已清空时避免再次注销。
        if self.id == 0:
            return

        self.ioctx.require_ioctx_open()

        cdef:
            uint64_t _cookie = self.id

        with nogil:
            # 使用注册时取得的 cookie 撤销观察。
            ret = rados_unwatch2(self.ioctx.io, _cookie)
        # 已不存在可继续收尾，其他错误保留标识并抛出。
        if ret < 0 and ret != -errno.ENOENT:
            raise make_ex(ret, "unwatch error")
        # 在等待回调前清零，后续关闭不会重复注销。
        self.id = 0

        with nogil:
            # 从独立上下文取回所属集群，在集群范围等待观察回调。
            cluster = rados_ioctx_get_cluster(self.ioctx.io)
            # 等待期间让出解释器锁，允许尚未返回的通知线程运行。
            ret = rados_watch_flush(cluster);
        # 等待失败时标识已经清零，下面的显式关闭不会执行。
        if ret < 0:
            raise make_ex(ret, "watch_flush error")

        # 排空成功后才关闭观察专用上下文。
        self.ioctx.close()


# 原生完成线程取得解释器锁后进入唯一的 Python 完成入口。
cdef int __aio_complete_cb(rados_completion_t completion, void *args) with gil:
    """
    Callback to oncomplete() for asynchronous operations
    """
    # 从创建时借出的地址恢复局部强引用，使清理列表时对象仍有效。
    cdef object cb = <object>args
    # 同一次调用依次分发完成回调和可选的兼容回调。
    cb._complete()
    # 退出桥接函数后，原生分发器才会清空回调指针并唤醒等待者。
    return 0

# 把池级原生句柄、对象定位设置和异步回调引用放在同一包装器内。
cdef class Ioctx(object):
    """rados.Ioctx object"""
    # NOTE(sileht): attributes declared in .pyd

    # 初始化本地状态，原生句柄由打开池的入口赋值。
    def __init__(self, rados, name):
        self.rados = rados
        self.name = name
        self.state = "open"

        # 定位键和命名空间都从空串开始。
        self.locator_key = ""
        self.nspace = ""
        # 这把锁只协调跟踪列表，不能串行化原生请求或定位设置。
        self.lock = threading.Lock()
        self.safe_completions = []
        self.complete_completions = []

    # 管理块复用已经打开的池上下文。
    def __enter__(self):
        return self

    # 离开时释放本层句柄引用，并保留块内异常。
    def __exit__(self, type_, value, traceback):
        self.close()
        return False

    # 未显式关闭时复用同一关闭路径。
    def __dealloc__(self):
        self.close()

    # 在允许原生线程回调之前，按回调类型保留 Python 强引用。
    def __track_completion(self, completion_obj):
        # 提供完成函数时才需要通过完成列表保活。
        if completion_obj.oncomplete:
            # 与 _cleanup 使用相同的锁，追加完成后即释放。
            with self.lock:
                self.complete_completions.append(completion_obj)
        # 两种引用独立登记，单独提供 onsafe 也会进入此表。
        if completion_obj.onsafe:
            # 第二次加锁只保护兼容列表的这次追加。
            with self.lock:
                self.safe_completions.append(completion_obj)

    # 为一次请求创建原生完成句柄，此时尚未提交对象操作。
    def __get_completion(self,
                         oncomplete: Callable[[Completion], None],
                         onsafe: Callable[[Completion], None]):
        """
        Constructs a completion to use with asynchronous operations

        :param oncomplete: what to do when the write is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the write is safe and complete on storage
            on all replicas

        :raises: :class:`Error`
        :returns: completion object
        """

        # 包装器持有用户函数，原生层只接收包装器地址。
        completion_obj = Completion(self, oncomplete, onsafe)

        cdef:
            # 默认不安装回调，调用者仍可通过句柄等待和查询。
            rados_callback_t complete_cb = NULL
            rados_completion_t completion
            # 这里的指针转换不增加引用，保活由随后登记的列表承担。
            PyObject* p_completion_obj= <PyObject*>completion_obj

        # 仅传 onsafe 时不会安装原生入口，正常完成也不会经此入口清理引用。
        if oncomplete:
            # 用户函数不直接跨越 C 接口，统一由桥接函数恢复包装器。
            complete_cb = <rados_callback_t>&__aio_complete_cb

        with nogil:
            # 只有函数指针非空时，原生层才保存它和借用的 Python 参数地址。
            ret = rados_aio_create_completion2(p_completion_obj, complete_cb,
                                              &completion)
        # 失败发生在列表登记之前，无需撤销跟踪。
        if ret < 0:
            raise make_ex(ret, "error getting a completion")

        # 将原生引用交给包装器，析构时由它释放。
        completion_obj.rados_comp = completion
        return completion_obj

    # 重新打开同一个池并复制命名空间，不复制定位键和读快照。
    def dup(self):
        """
        Duplicate IoCtx
        """

        # 按编号重新打开以取得独立的原生上下文。
        ioctx = self.rados.open_ioctx2(self.get_pool_id())
        # 读出当前空间再设到新上下文，使观察仍指向原空间。
        ioctx.set_namespace(self.get_namespace())
        return ioctx

    # 异步查询对象大小和修改时间，用闭包保存输出位置。
    def aio_stat(self,
                 object_name: str,
                 oncomplete: Callable[[Completion, Optional[int], Optional[time.struct_time]], None]) -> Completion:
        """
        Asynchronously get object stats (size/mtime)

        oncomplete will be called with the returned size and mtime
        as well as the completion:

        oncomplete(completion, size, mtime)

        :param object_name: the name of the object to get stats from
        :param oncomplete: what to do when the stat is complete

        :raises: :class:`Error`
        :returns: completion object
        """

        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char *_object_name = object_name_raw
            uint64_t psize
            time_t pmtime

        # 回调读取最终状态后再决定能否使用输出参数。
        def oncomplete_(completion_v):
            cdef Completion _completion_v = completion_v
            return_value = _completion_v.get_return_value()
            # 成功时按字节返回大小，并把秒级时间转换为本地时间。
            if return_value >= 0:
                return oncomplete(_completion_v, psize, time.localtime(pmtime))
            else:
                # 失败时两个输出均不可用，错误码仍保存在完成对象中。
                return oncomplete(_completion_v, None, None)

        # 注册内部包装函数，使输出变量在提交返回后仍有归属。
        completion = self.__get_completion(oncomplete_, None)
        # 原生回调可在提交返回前到达，登记必须先完成。
        self.__track_completion(completion)
        with nogil:
            # 将两个输出地址交给原生异步查询。
            ret = rados_aio_stat(self.io, _object_name, completion.rados_comp,
                                 &psize, &pmtime)

        # 即时失败不会再经回调收尾，先撤销引用再抛错。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error stating %s" % object_name)
        # 句柄用于查询状态，大小和时间通过回调参数交付。
        return completion

    # 从给定字节偏移提交局部写，返回可单独等待的完成对象。
    def aio_write(self, object_name: str, to_write: bytes, offset: int = 0,
                  oncomplete: Optional[Callable[[Completion], None]] = None,
                  onsafe: Optional[Callable[[Completion], None]] = None) -> Completion:
        """
        Write data to an object asynchronously

        Queues the write and returns.

        :param object_name: name of the object
        :param to_write: data to write
        :param offset: byte offset in the object to begin writing at
        :param oncomplete: what to do when the write is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the write is safe and complete on storage
            on all replicas

        :raises: :class:`Error`
        :returns: completion object
        """

        # 保留编码后的对象名供释放解释器锁时借用。
        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            # 输入地址只在调用期间借用，原生入口按下方长度复制数据。
            char* _to_write = to_write
            # 写入字节数来自载荷长度，起点另按无符号字节偏移传入。
            size_t size = len(to_write)
            # 起点按无符号 64 位字节偏移传递，与对象包装器的顺序游标无关。
            uint64_t _offset = offset

        # 此处直接使用池句柄，调用方须保持 Ioctx 打开，方法内没有状态检查。
        # 注册 oncomplete 后，onsafe 才能随同一次完成通知执行。
        completion = self.__get_completion(oncomplete, onsafe)
        # 先保活回调参数，防止快速完成时清理路径找不到登记项。
        self.__track_completion(completion)
        # 提交期间让出解释器锁，回调线程可能在本方法返回前运行。
        with nogil:
            # C 入口复制载荷，IoCtxImpl 持有完成引用并为写分配序号，再交给 Objecter。
            # 应答为 -EAGAIN 且未设置 FAIL_ON_EAGAIN 时，Objecter 重提原操作，沿用这笔写的登记。
            ret = rados_aio_write(self.io, _object_name, completion.rados_comp,
                                _to_write, size, _offset)
        # 超长写或写入快照视图可在排队前直接返回负值。
        if ret < 0:
            # 未受理的写没有后续完成通知，由提交方撤销列表引用。
            completion._cleanup()
            # 即时错误转成异常，提交方不会拿到可等待的句柄。
            raise make_ex(ret, "error writing object %s" % object_name)
        # 即使 Objecter 在选池时就以 -EIO 结束请求，提交仍返回零，错误从完成对象读取。
        return completion

    # 提交整对象替换，写入范围由完整载荷决定。
    def aio_write_full(self, object_name: str, to_write: bytes,
                  oncomplete: Optional[Callable] = None,
                  onsafe: Optional[Callable] = None) -> Completion:
        """
        Asynchronously write an entire object

        The object is filled with the provided data. If the object exists,
        it is atomically truncated and then written.
        Queues the write and returns.

        :param object_name: name of the object
        :param to_write: data to write
        :param oncomplete: what to do when the write is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the write is safe and complete on storage
            on all replicas

        :raises: :class:`Error`
        :returns: completion object
        """

        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _to_write = to_write
            size_t size = len(to_write)

        # 新建完成对象并在原生提交前登记回调引用。
        completion = self.__get_completion(oncomplete, onsafe)
        self.__track_completion(completion)
        with nogil:
            # 整写没有偏移参数，旧内容是否已替换要看最终状态。
            ret = rados_aio_write_full(self.io, _object_name,
                                    completion.rados_comp,
                                    _to_write, size)
        # 原生入口拒绝整写时同步解除跟踪并报告错误。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error writing object %s" % object_name)
        # 整写提交返回后仍需从完成对象区分成功和异步错误。
        return completion

    # 用模式字节串提交一次重复写。
    def aio_writesame(self, object_name: str, to_write: bytes,
                      write_len: int, offset: int = 0,
                      oncomplete: Optional[Callable] = None) -> Completion:
        """    
        Asynchronously write the same buffer multiple times

        :param object_name: name of the object
        :param to_write: data to write
        :param write_len: total number of bytes to write
        :param offset: byte offset in the object to begin writing at
        :param oncomplete: what to do when the writesame is safe and 
            complete in memory on all replicas
        :raises: :class:`Error`
        :returns: completion object
        """

        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _to_write = to_write
            # 分开记录模式字节数、目标总字节数和起始偏移。
            size_t _data_len = len(to_write)
            size_t _write_len = write_len
            uint64_t _offset = offset

        # 重复写只接收完成函数，提交前保留其包装器。
        completion = self.__get_completion(oncomplete, None)
        self.__track_completion(completion)
        with nogil:
            # 两种长度通过上限检查后，空模式或覆盖长度不能被模式长度整除都会在入队前返回 -EINVAL。
            ret = rados_aio_writesame(self.io, _object_name, completion.rados_comp, 
                                       _to_write, _data_len, _write_len, _offset)

        # 即时失败时没有回调负责释放登记项。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error writing object %s" % object_name)
        # 返回的句柄对应整个覆盖范围，模式重复次数不产生额外回调。
        return completion

    # 将数据追加到对象末尾，调用方无需预先查询大小。
    def aio_append(self, object_name: str, to_append: bytes,
                  oncomplete: Optional[Callable] = None,
                  onsafe: Optional[Callable] = None) -> Completion:
        """
        Asynchronously append data to an object

        Queues the write and returns.

        :param object_name: name of the object
        :param to_append: data to append
        :param offset: byte offset in the object to begin writing at
        :param oncomplete: what to do when the write is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the write is safe and complete on storage
            on all replicas

        :raises: :class:`Error`
        :returns: completion object
        """
        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _to_append = to_append
            size_t size = len(to_append)

        # 在提交前把兼容回调和完成回调绑定到同一结果。
        completion = self.__get_completion(oncomplete, onsafe)
        self.__track_completion(completion)
        with nogil:
            # 只传追加数据及字节数，实际追加位置由执行端决定。
            ret = rados_aio_append(self.io, _object_name,
                                completion.rados_comp,
                                _to_append, size)
        # 追加未被受理时撤销本次引用并向上抛错。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error appending object %s" % object_name)
        # 追加是否成功须读最终状态，不能因提交返回就再次追加。
        return completion

    # 同步等待此上下文中截至取样序号的在途写退出队列。
    def aio_flush(self):
        """
        Block until all pending writes in an io context are safe

        :raises: :class:`Error`
        """
        # 等待时让出解释器锁，已排入完成队列的 Python 回调仍可运行。
        with nogil:
            # 原生层在写队列锁下记住当前序号，队列为空或队首超过该序号即可返回，回调可能尚未开始。
            ret = rados_aio_flush(self.io)
        # 这里检查刷新接口本身，逐笔写入结果仍需从各自句柄读取。
        if ret < 0:
            raise make_ex(ret, "error flushing")

    # 异步比较指定字节范围，实际匹配结果保存在完成对象中。
    def aio_cmpext(self, object_name: str, cmp_buf: bytes, offset: int = 0,
                  oncomplete: Optional[Callable] = None) -> Completion:
        """
        Asynchronously compare an on-disk object range with a buffer

        :param object_name: the name of the object
        :param cmp_buf: buffer containing bytes to be compared with object contents
        :param offset: object byte offset at which to start the comparison
        :param oncomplete: what to do when the write is safe and complete in memory
            on all replicas

        :raises: :class:`TypeError`
        :returns: 0 - on success, negative error code on failure,
            (-MAX_ERRNO - mismatch_off) on mismatch
        """
        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _cmp_buf = cmp_buf
            size_t _cmp_buf_len = len(cmp_buf)
            uint64_t _offset = offset

        # 仅登记本次比较的完成回调。
        completion = self.__get_completion(oncomplete, None)
        self.__track_completion(completion)

        with nogil:
            # C 接口把比较组装为读操作，按当前快照比较，不进入 aio_flush 等待的写队列。
            ret = rados_aio_cmpext(self.io, _object_name, completion.rados_comp,
                                   _cmp_buf, _cmp_buf_len, _offset)

        # 这里处理提交错误，执行时的内容差异需另查最终返回值。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "failed to compare %s" % object_name)
        # 通过句柄取得比较原码，本入口不会自动解码差异位置。
        return completion

    # 异步删除对象的单个扩展属性。
    def aio_rmxattr(self, object_name: str, xattr_name: str,
                    oncomplete: Optional[Callable] = None) -> Completion:
        """
        Asynchronously delete an extended attribute from an object

        :param object_name: the name of the object to remove xattr from
        :param xattr_name: which extended attribute to remove
        :param oncomplete: what to do when the rmxattr completes

        :raises: :class:`Error`
        :returns: completion object
        """
        object_name_raw = cstr(object_name, 'object_name')
        xattr_name_raw = cstr(xattr_name , 'xattr_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _xattr_name = xattr_name_raw

        # 先保留回调引用，再把属性名交给删除接口。
        completion = self.__get_completion(oncomplete, None)
        self.__track_completion(completion)
        with nogil:
            # IoCtxImpl 把删除属性组装成复合写，经 aio_operate 登记到本上下文的写队列。
            ret = rados_aio_rmxattr(self.io, _object_name,
                                    completion.rados_comp, _xattr_name)

        # 未能提交时由当前线程解除本次跟踪。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "Failed to remove xattr %r" % xattr_name)
        # 删除属性的实际结果仍由完成对象给出。
        return completion

    # 原生层可直接填充完成对象持有的缓冲区，也可在完成时把连续结果复制回来。
    def aio_read(self, object_name: str, length: int, offset: int,
                  oncomplete: Optional[Callable] = None) -> Completion:
        """
        Asynchronously read data from an object

        oncomplete will be called with the returned read value as
        well as the completion:

        oncomplete(completion, data_read)

        :param object_name: name of the object to read from
        :param length: the number of bytes to read
        :param offset: byte offset in the object to begin reading from
        :param oncomplete: what to do when the read is complete

        :raises: :class:`Error`
        :returns: completion object
        """

        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            uint64_t _offset = offset

            char *ref_buf
            size_t _length = length

        # 内部回调在原生读结束后把结果转换为用户可见的载荷。
        def oncomplete_(completion_v):
            cdef Completion _completion_v = completion_v
            # 返回值兼作实际读取字节数或负错误码。
            return_value = _completion_v.get_return_value()
            # 仅正数短读会缩容，读到零字节时下方仍传出原长缓冲区，有效长度以返回值为准。
            if return_value > 0 and return_value != length:
                _PyBytes_Resize(&_completion_v.buf, return_value)
            # 失败传 None，非负结果传当前缓冲区，这里直接调用用户函数。
            return oncomplete(_completion_v, <object>_completion_v.buf if return_value >= 0 else None)

        # 即使省略 oncomplete 也会注册内部回调，届时调用 None 会抛错并跳过 _cleanup。
        completion = self.__get_completion(oncomplete_, None)
        # 按请求上限预分配字节对象，完成对象负责最终减引用。
        completion.buf = PyBytes_FromStringAndSize(NULL, length)
        # 借用其内部地址供原生层填充，完成前不能缩容。
        ret_buf = PyBytes_AsString(completion.buf)
        # 登记内部回调同时保活输出存储。
        self.__track_completion(completion)
        with nogil:
            # 原生读接收缓冲区容量和起始字节偏移。
            ret = rados_aio_read(self.io, _object_name, completion.rados_comp,
                                ret_buf, _length, _offset)
        # 提交失败时先撤销跟踪，输出引用随包装器析构释放。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error reading %s" % object_name)
        # 返回值是完成对象，读到的字节由内部回调交给用户。
        return completion

    # 异步执行对象类方法，输入与输出使用独立存储。
    def aio_execute(self, object_name: str, cls: str, method: str,
                    data: bytes, length: int = 8192,
                    oncomplete: Optional[Callable[[Completion, bytes], None]] = None,
                    onsafe: Optional[Callable[[Completion, bytes], None]] = None) -> Completion:
        """
        Asynchronously execute an OSD class method on an object.

        oncomplete and onsafe will be called with the data returned from
        the plugin as well as the completion:

        oncomplete(completion, data)
        onsafe(completion, data)

        :param object_name: name of the object
        :param cls: name of the object class
        :param method: name of the method
        :param data: input data
        :param length: size of output buffer in bytes (default=8192)
        :param oncomplete: what to do when the execution is complete
        :param onsafe:  what to do when the execution is safe and complete

        :raises: :class:`Error`
        :returns: completion object
        """

        object_name_raw = cstr(object_name, 'object_name')
        cls_raw = cstr(cls, 'cls')
        method_raw = cstr(method, 'method')
        cdef:
            Completion completion
            char *_object_name = object_name_raw
            char *_cls = cls_raw
            char *_method = method_raw
            char *_data = data
            # 输入长度来自实际载荷，输出容量由调用方另给。
            size_t _data_len = len(data)

            char *ref_buf
            size_t _length = length

        # 完成函数根据原生返回值调整用户可见的输出。
        def oncomplete_(completion_v):
            cdef Completion _completion_v = completion_v
            return_value = _completion_v.get_return_value()
            # 仅正数且不同于预分配长度时重设字节对象大小。
            if return_value > 0 and return_value != length:
                _PyBytes_Resize(&_completion_v.buf, return_value)
            # 原生失败以空值代替输出，错误保留在完成对象中。
            return oncomplete(_completion_v, <object>_completion_v.buf if return_value >= 0 else None)

        # 兼容回调复用前一个回调处理过的输出。
        def onsafe_(completion_v):
            cdef Completion _completion_v = completion_v
            # 兼容函数读取同一操作结果，不会再次发起类方法调用。
            return_value = _completion_v.get_return_value()
            return onsafe(_completion_v, <object>_completion_v.buf if return_value >= 0 else None)

        # 按用户函数是否存在选择包装函数，原生入口仍取决于 oncomplete。
        completion = self.__get_completion(oncomplete_ if oncomplete else None, onsafe_ if onsafe else None)
        # 输出缓冲区挂在完成对象上以跨越原生提交调用。
        completion.buf = PyBytes_FromStringAndSize(NULL, length)
        ret_buf = PyBytes_AsString(completion.buf)
        # 两个回调都未提供时列表不保留包装器，调用方须持有返回的 Completion 直到原生层用完输出地址。
        self.__track_completion(completion)
        with nogil:
            # C 入口复制输入，IoCtxImpl 借用输出地址并按读路径提交，aio_flush 不等待它。
            ret = rados_aio_exec(self.io, _object_name, completion.rados_comp,
                                 _cls, _method, _data, _data_len, ret_buf, _length)
        # 即时错误撤销跟踪，异常中保留方法和目标对象。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error executing %s::%s on %s" % (cls, method, object_name))
        # 交回持有输出存储的完成对象，原生操作仍可能在途。
        return completion

    # 异步设置二进制扩展属性。
    def aio_setxattr(self, object_name: str, xattr_name: str, xattr_value: bytes,
                     oncomplete: Optional[Callable] = None) -> Completion:
        """
        Asynchronously set an extended attribute on an object

        :param object_name: the name of the object to set xattr to
        :param xattr_name: which extended attribute to set
        :param xattr_value: the value of the  extended attribute
        :param oncomplete: what to do when the setxttr completes

        :raises: :class:`Error`
        :returns: completion object
        """
        object_name_raw = cstr(object_name, 'object_name')
        xattr_name_raw = cstr(xattr_name , 'xattr_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw
            char* _xattr_name = xattr_name_raw
            char* _xattr_value = xattr_value
            # 值按字节计长，允许包含零字节。
            size_t xattr_value_len = len(xattr_value)

        # 提交前建立属性更新的完成引用。
        completion = self.__get_completion(oncomplete, None)
        self.__track_completion(completion)
        with nogil:
            # C 入口按长度复制属性值，随后经 aio_operate 提交，受读快照的只读限制。
            ret = rados_aio_setxattr(self.io, _object_name,
                               completion.rados_comp,
                               _xattr_name, _xattr_value, xattr_value_len)

        # 提交失败时清理跟踪，属性是否写成由已受理请求的最终状态决定。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "Failed to set xattr %r" % xattr_name)
        # 用户可在回调或等待完成后检查属性更新结果。
        return completion

    # 异步删除整个对象，完成状态通过返回句柄获取。
    def aio_remove(self, object_name: str,
                  oncomplete: Optional[Callable] = None,
                  onsafe: Optional[Callable] = None) -> Completion:
        """
        Asynchronously remove an object

        :param object_name: name of the object to remove
        :param oncomplete: what to do when the remove is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the remove is safe and complete on storage
            on all replicas

        :raises: :class:`Error`
        :returns: completion object
        """
        object_name_raw = cstr(object_name, 'object_name')

        cdef:
            Completion completion
            char* _object_name = object_name_raw

        # 为删除请求登记用户回调，兼容函数沿用同一次分发。
        completion = self.__get_completion(oncomplete, onsafe)
        self.__track_completion(completion)
        with nogil:
            # 原生接口只接收目标名和本次完成句柄。
            ret = rados_aio_remove(self.io, _object_name,
                                completion.rados_comp)
        # 删除未受理时立即撤销引用并报告目标名称。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "error removing %s" % object_name)
        # 取得句柄时尚不能断定对象已经删除。
        return completion

    # 供显式调用此检查的入口拒绝已关闭的池上下文。
    def require_ioctx_open(self):
        """
        Checks if the rados.Ioctx object state is 'open'

        :raises: IoctxStateError
        """
        # 这里只读取本地状态，不探测集群连接。
        if self.state != "open":
            raise IoctxStateError("The pool is %s" % self.state)

    # 改变后续对象请求选择放置位置时使用的定位键。
    def set_locator_key(self, loc_key: str):
        """
        Set the key for mapping objects to pgs within an io context.

        The key is used instead of the object name to determine which
        placement groups an object is put in. This affects all subsequent
        operations of the io context - until a different locator key is
        set, all objects in this io context will be placed in the same pg.

        :param loc_key: the key to use as the object locator, or NULL to discard
            any previously set key

        :raises: :class:`TypeError`
        """
        self.require_ioctx_open()
        cloc_key = cstr(loc_key, 'loc_key')
        cdef char *_loc_key = cloc_key
        with nogil:
            # 先修改原生上下文，后续使用同一句柄的请求都会看到该设置。
            rados_ioctx_locator_set_key(self.io, _loc_key)
        # 缓存调用者给出的键，供对象包装器保存和恢复。
        self.locator_key = loc_key

    # 返回本地记录的定位键，无需发起对象查询。
    def get_locator_key(self) -> str:
        """
        Get the locator_key of context

        :returns: locator_key
        """
        return self.locator_key

    # 为后续读取选择快照视图。
    def set_read(self, snap_id: int):
        """
        Set the snapshot for reading objects.

        To stop to read from snapshot, use set_read(LIBRADOS_SNAP_HEAD)

        :param snap_id: the snapshot Id

        :raises: :class:`TypeError`
        """
        self.require_ioctx_open()
        cdef rados_snap_t _snap_id = snap_id
        with nogil:
            # 该设置也影响写入检查，选择历史快照后普通异步写会被拒绝。
            rados_ioctx_snap_set_read(self.io, _snap_id)

    # 切换后续对象访问和枚举使用的命名空间。
    def set_namespace(self, nspace: str):
        """
        Set the namespace for objects within an io context.

        The namespace in addition to the object name fully identifies
        an object. This affects all subsequent operations of the io context
        - until a different namespace is set, all objects in this io context
        will be placed in the same namespace.

        :param nspace: the namespace to use, or None/"" for the default namespace

        :raises: :class:`TypeError`
        """
        self.require_ioctx_open()
        # 空值归一为默认空间的空串。
        if nspace is None:
            nspace = ""
        cnspace = cstr(nspace, 'nspace')
        cdef char *_nspace = cnspace
        with nogil:
            # 更新原生请求使用的空间，再保存 Python 侧副本。
            rados_ioctx_set_namespace(self.io, _nspace)
        self.nspace = nspace

    # 返回包装器缓存的空间，供临时切换时保存。
    def get_namespace(self) -> str:
        """
        Get the namespace of context

        :returns: namespace
        """
        return self.nspace

    # 放弃包装器持有的池句柄引用。
    def close(self):
        """
        Close a rados.Ioctx object.

        This just tells librados that you no longer need to use the io context.
        It may not be freed immediately if there are pending asynchronous
        requests on it, but you should not use an io context again after
        calling this function on it.
        """
        # 顺序重复关闭时跳过已关闭状态。
        if self.state == "open":
            self.require_ioctx_open()
            # 释放解释器锁前的状态检查没有覆盖整个关闭过程。
            with nogil:
                # 销毁接口释放本层引用，此处没有等待 Python 完成回调。
                rados_ioctx_destroy(self.io)
            # 原生调用返回后才将状态标为已关闭。
            self.state = "closed"


    # 同步写入对象的一段字节，直接检查原生操作结果。
    def write(self, key: str, data: bytes, offset: int = 0):
        """
        Write data to an object synchronously

        :param key: name of the object
        :param data: data to write
        :param offset: byte offset in the object to begin writing at

        :raises: :class:`TypeError`
        :raises: :class:`LogicError`
        :returns: int - 0 on success
        """
        # 在借用句柄前拒绝已关闭的上下文。
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            char *_data = data
            # 写入长度由数据决定，偏移是对象内的字节位置。
            size_t length = len(data)
            uint64_t _offset = offset

        with nogil:
            # 等待同步写返回时释放解释器锁。
            ret = rados_write(self.io, _key, _data, length, _offset)
        # 写成功返回零，调用方不能用它推进字节偏移。
        if ret == 0:
            return ret
        # 负值转换成带池名和对象名的异常。
        elif ret < 0:
            raise make_ex(ret, "Ioctx.write(%s): failed to write %s"
                          % (self.name, key))
        else:
            # 正返回值超出同步写的约定，按逻辑错误报告。
            raise LogicError("Ioctx.write(%s): rados_write \
returned %d, but should return zero on success." % (self.name, ret))

    # 同步替换对象全部内容。
    def write_full(self, key: str, data: bytes):
        """
        Write an entire object synchronously.

        The object is filled with the provided data. If the object exists,
        it is atomically truncated and then written.

        :param key: name of the object
        :param data: data to write

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: int - 0 on success
        """
        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            char *_data = data
            size_t length = len(data)

        with nogil:
            # 整写以输入长度确定对象的新内容，不传局部偏移。
            ret = rados_write_full(self.io, _key, _data, length)
        # 成功返回状态零，空载荷也按相同约定处理。
        if ret == 0:
            return ret
        # 负值保留底层失败原因。
        elif ret < 0:
            raise make_ex(ret, "Ioctx.write_full(%s): failed to write %s"
                          % (self.name, key))
        else:
            # 正值不能解释为已写入长度。
            raise LogicError("Ioctx.write_full(%s): rados_write_full \
returned %d, but should return zero on success." % (self.name, ret))

    # 同步重复模式数据直至覆盖指定范围。
    def writesame(self, key: str, data: bytes, write_len: int, offset: int = 0):
        """
        Write the same buffer multiple times

        :param key: name of the object
        :param data: data to write
        :param write_len: total number of bytes to write
        :param offset: byte offset in the object to begin writing at

        :raises: :class:`TypeError`
        :raises: :class:`LogicError`
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            char *_data = data
            # 模式字节数和总写入字节数分别传递。
            size_t _data_len = len(data)
            size_t _write_len = write_len
            uint64_t _offset = offset

        with nogil:
            # 从指定偏移开始执行重复写并等待结果。
            ret = rados_writesame(self.io, _key, _data, _data_len, _write_len, _offset)
        # 底层拒绝或执行失败时抛出写入异常。
        if ret < 0:
            raise make_ex(ret, "Ioctx.writesame(%s): failed to write %s"
                           % (self.name, key))
        # 正常完成要求返回零，方法本身没有返回字节数。
        assert(ret == 0)

    # 同步追加数据，由执行端确定尾部位置。
    def append(self, key: str, data: bytes):
        """
        Append data to an object synchronously

        :param key: name of the object
        :param data: data to write

        :raises: :class:`TypeError`
        :raises: :class:`LogicError`
        :returns: int - 0 on success
        """
        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            char *_data = data
            size_t length = len(data)

        with nogil:
            # 传入完整字节数，无需先读取对象大小。
            ret = rados_append(self.io, _key, _data, length)
        # 零表示追加成功，数据长度由调用者掌握。
        if ret == 0:
            return ret
        # 负状态转为异常，交由调用方决定如何处理。
        elif ret < 0:
            raise make_ex(ret, "Ioctx.append(%s): failed to append %s"
                          % (self.name, key))
        else:
            # 追加接口也不接受正数作为成功状态。
            raise LogicError("Ioctx.append(%s): rados_append \
returned %d, but should return zero on success." % (self.name, ret))

    # 按上限申请存储，返回实际读到的字节。
    def read(self, key: str, length: int = 8192, offset: int = 0) -> bytes:
        """
        Read data from an object synchronously

        :param key: name of the object
        :param length: the number of bytes to read (default=8192)
        :param offset: byte offset in the object to begin reading at

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: data read from object
        """
        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            char *ret_buf
            uint64_t _offset = offset
            size_t _length = length
            PyObject* ret_s = NULL

        # 新引用由本函数负责释放，原生读直接填充其内部存储。
        ret_s = PyBytes_FromStringAndSize(NULL, length)
        try:
            # 取得写入地址后保持字节对象存活直至原生读返回。
            ret_buf = PyBytes_AsString(ret_s)
            with nogil:
                # 在当前读视图下从指定字节偏移读取。
                ret = rados_read(self.io, _key, ret_buf, _length, _offset)
            # 负值是错误码，不能用来调整缓冲区大小。
            if ret < 0:
                raise make_ex(ret, "Ioctx.read(%s): failed to read %s" % (self.name, key))

            # 短读包括零字节，均缩至实际返回长度。
            if ret != length:
                _PyBytes_Resize(&ret_s, ret)

            # 转成 Python 返回对象后再释放本地持有的引用。
            return <object>ret_s
        finally:
            # We DECREF unconditionally: the cast to object above will have
            # INCREFed if necessary. This also takes care of exceptions,
            # including if _PyString_Resize fails (that will free the string
            # itself and set ret_s to NULL, hence XDECREF).
            # 缩容失败可能清空指针，允许对空指针执行清理。
            ref.Py_XDECREF(ret_s)

    # 同步调用对象类方法，同时返回结果长度和输出内容。
    def execute(self, key: str, cls: str, method: str, data: bytes, length: int = 8192) -> Tuple[int, object]:
        """
        Execute an OSD class method on an object.

        :param key: name of the object
        :param cls: name of the object class
        :param method: name of the method
        :param data: input data
        :param length: size of output buffer in bytes (default=8192)

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: (ret, method output)
        """
        self.require_ioctx_open()

        # 对象名、类名和方法名分别编码，输入数据保持二进制形式。
        key_raw = cstr(key, 'key')
        cls_raw = cstr(cls, 'cls')
        method_raw = cstr(method, 'method')
        cdef:
            char *_key = key_raw
            char *_cls = cls_raw
            char *_method = method_raw
            char *_data = data
            size_t _data_len = len(data)

            char *ref_buf
            size_t _length = length
            PyObject* ret_s = NULL

        # 按输出容量分配独立字节对象，避免与输入混用。
        ret_s = PyBytes_FromStringAndSize(NULL, length)
        try:
            ret_buf = PyBytes_AsString(ret_s)
            with nogil:
                # 输入长度和输出容量分开传递给类方法。
                ret = rados_exec(self.io, _key, _cls, _method, _data,
                                 _data_len, ret_buf, _length)
            # 原生错误使输出不可用，直接进入异常清理。
            if ret < 0:
                raise make_ex(ret, "Ioctx.read(%s): failed to read %s" % (self.name, key))

            # 只把实际返回的字节暴露给调用方。
            if ret != length:
                _PyBytes_Resize(&ret_s, ret)

            return ret, <object>ret_s
        finally:
            # We DECREF unconditionally: the cast to object above will have
            # INCREFed if necessary. This also takes care of exceptions,
            # including if _PyString_Resize fails (that will free the string
            # itself and set ret_s to NULL, hence XDECREF).
            # 成功返回或异常退出都归还临时新引用。
            ref.Py_XDECREF(ret_s)

    def get_stats(self) -> Dict[str, int]:
        """
        Get pool usage statistics

        :returns: dict contains the following keys:

            - ``num_bytes`` (int) - size of pool in bytes

            - ``num_kb`` (int) - size of pool in kbytes

            - ``num_objects`` (int) - number of objects in the pool

            - ``num_object_clones`` (int) - number of object clones

            - ``num_object_copies`` (int) - number of object copies

            - ``num_objects_missing_on_primary`` (int) - number of objects
                missing on primary

            - ``num_objects_unfound`` (int) - number of unfound objects

            - ``num_objects_degraded`` (int) - number of degraded objects

            - ``num_rd`` (int) - bytes read

            - ``num_rd_kb`` (int) - kbytes read

            - ``num_wr`` (int) - bytes written

            - ``num_wr_kb`` (int) - kbytes written
        """
        self.require_ioctx_open()
        cdef rados_pool_stat_t stats
        with nogil:
            ret = rados_ioctx_pool_stat(self.io, &stats)
        if ret < 0:
            raise make_ex(ret, "Ioctx.get_stats(%s): get_stats failed" % self.name)
        return {'num_bytes': stats.num_bytes,
                'num_kb': stats.num_kb,
                'num_objects': stats.num_objects,
                'num_object_clones': stats.num_object_clones,
                'num_object_copies': stats.num_object_copies,
                "num_objects_missing_on_primary": stats.num_objects_missing_on_primary,
                "num_objects_unfound": stats.num_objects_unfound,
                "num_objects_degraded": stats.num_objects_degraded,
                "num_rd": stats.num_rd,
                "num_rd_kb": stats.num_rd_kb,
                "num_wr": stats.num_wr,
                "num_wr_kb": stats.num_wr_kb}

    # 同步删除指定对象，成功后向包装层返回真值。
    def remove_object(self, key: str) -> bool:
        """
        Delete an object

        This does not delete any snapshots of the object.

        :param key: the name of the object to delete

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: True on success
        """
        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw

        with nogil:
            # 按当前命名空间及定位设置执行删除。
            ret = rados_remove(self.io, _key)
        # 删除失败会抛出异常，调用对象不应提前标记为已删除。
        if ret < 0:
            raise make_ex(ret, "Failed to remove '%s'" % key)
        return True

    # 修改对象的总字节长度。
    def trunc(self, key: str, size: int) -> int:
        """
        Resize an object

        If this enlarges the object, the new area is logically filled with
        zeroes. If this shrinks the object, the excess data is removed.

        :param key: the name of the object to resize
        :param size: the new size of the object in bytes

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: 0 on success, otherwise raises error
        """

        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            uint64_t _size = size

        with nogil:
            # 传入目标大小，底层决定扩展或截短。
            ret = rados_trunc(self.io, _key, _size)
        # 失败时保留原生状态，成功时原样返回状态码。
        if ret < 0:
            raise make_ex(ret, "Ioctx.trunc(%s): failed to truncate %s" % (self.name, key))
        return ret
   
    # 同步比较从指定偏移开始的一段对象内容。
    def cmpext(self, key: str, cmp_buf: bytes, offset: int = 0) -> int:
        '''
        Compare an on-disk object range with a buffer
        :param key: the name of the object
        :param cmp_buf: buffer containing bytes to be compared with object contents
        :param offset: object byte offset at which to start the comparison
        
        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: 0 - on success, negative error code on failure,
                 (-MAX_ERRNO - mismatch_off) on mismatch
        '''
        self.require_ioctx_open()
        key_raw = cstr(key, 'key')
        cdef:
             char *_key = key_raw
             char *_cmp_buf = cmp_buf
             size_t _cmp_buf_len = len(cmp_buf)
             uint64_t _offset = offset
        with nogil:
            # 比较范围由输入缓冲区的字节数决定。
            ret = rados_cmpext(self.io, _key, _cmp_buf, _cmp_buf_len, _offset)
        # 此断言只接受匹配或低于错误码边界的差异编码，普通错误不走 make_ex。
        assert ret < -MAX_ERRNO or ret == 0, "Ioctx.cmpext(%s): failed to compare %s" % (self.name, key)        
        return ret

    # 一次查询对象字节数和最后修改时间。
    def stat(self, key: str) -> Tuple[int, time.struct_time]:
        """
        Get object stats (size/mtime)

        :param key: the name of the object to get stats from

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: (size,timestamp)
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        cdef:
            char *_key = key_raw
            uint64_t psize
            time_t pmtime

        with nogil:
            # 使用两个输出位置，用返回码单独表示查询状态。
            ret = rados_stat(self.io, _key, &psize, &pmtime)
        # 失败时不能读取尚未有效的输出参数。
        if ret < 0:
            raise make_ex(ret, "Failed to stat %r" % key)
        # 把秒级修改时间转换为本地时间结构。
        return psize, time.localtime(pmtime)

    # 用逐步扩大的缓冲区读取单个二进制属性。
    def get_xattr(self, key: str, xattr_name: str) -> bytes:
        """
        Get the value of an extended attribute on an object.

        :param key: the name of the object to get xattr from
        :param xattr_name: which extended attribute to read

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: value of the xattr
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        xattr_name_raw = cstr(xattr_name, 'xattr_name')
        cdef:
            char *_key = key_raw
            char *_xattr_name = xattr_name_raw
            size_t ret_length = 4096
            char *ret_buf = NULL

        try:
            # 从 4096 字节开始尝试，容量达到 4 GiB 即停止循环。
            while ret_length < 4096 * 1024 * 1024:
                # 扩容时保留原地址直至申请成功，异常由外层统一清理。
                ret_buf = <char *>realloc_chk(ret_buf, ret_length)
                with nogil:
                    # 传入当前容量，非负结果给出实际属性长度。
                    ret = rados_getxattr(self.io, _key, _xattr_name, ret_buf, ret_length)
                # 只有空间不足时翻倍，其他负值直接抛出。
                if ret == -errno.ERANGE:
                    ret_length *= 2
                elif ret < 0:
                    raise make_ex(ret, "Failed to get xattr %r" % xattr_name)
                else:
                    break
            # 成功路径按实际字节数复制，避免按字符串截断。
            return ret_buf[:ret]
        finally:
            # 返回副本或抛出异常后都释放临时存储。
            free(ret_buf)

    # 打开当前对象的属性集合并交由迭代器管理。
    def get_xattrs(self, oid: str) -> XattrIterator:
        """
        Start iterating over xattrs on an object.

        :param oid: the name of the object to get xattrs from

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: XattrIterator
        """
        self.require_ioctx_open()
        return XattrIterator(self, oid)

    # 按名称同步写入一项二进制属性。
    def set_xattr(self, key: str, xattr_name: str, xattr_value: bytes) -> bool:
        """
        Set an extended attribute on an object.

        :param key: the name of the object to set xattr to
        :param xattr_name: which extended attribute to set
        :param xattr_value: the value of the  extended attribute

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: True on success, otherwise raise an error
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        xattr_name_raw = cstr(xattr_name, 'xattr_name')
        cdef:
            char *_key = key_raw
            char *_xattr_name = xattr_name_raw
            char *_xattr_value = xattr_value
            size_t _xattr_value_len = len(xattr_value)

        with nogil:
            # 值和字节长度一同传入，内嵌零字节不会结束数据。
            ret = rados_setxattr(self.io, _key, _xattr_name,
                                 _xattr_value, _xattr_value_len)
        # 失败抛出属性异常，正常返回真值。
        if ret < 0:
            raise make_ex(ret, "Failed to set xattr %r" % xattr_name)
        return True

    # 删除一个具名属性，保留对象及其他属性。
    def rm_xattr(self, key: str, xattr_name: str) -> bool:
        """
        Removes an extended attribute on from an object.

        :param key: the name of the object to remove xattr from
        :param xattr_name: which extended attribute to remove

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: True on success, otherwise raise an error
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        xattr_name_raw = cstr(xattr_name, 'xattr_name')
        cdef:
            char *_key = key_raw
            char *_xattr_name = xattr_name_raw

        with nogil:
            # 用对象名和属性名共同确定删除目标。
            ret = rados_rmxattr(self.io, _key, _xattr_name)
        # 失败信息同时保留两个名称。
        if ret < 0:
            raise make_ex(ret, "Failed to delete key %r xattr %r" %
                          (key, xattr_name))
        return True

    # 同步发送对象通知，调用者只取通知状态。
    def notify(self, obj: str, msg: str = '', timeout_ms: int = 5000) -> bool:
        """
        Send a rados notification to an object.

        :param obj: the name of the object to notify
        :param msg: optional message to send in the notification
        :param timeout_ms: notify timeout (in ms)

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: True on success, otherwise raise an error
        """
        self.require_ioctx_open()

        # 长度取自编码前的输入，多字节文本的字符数可能小于字节数。
        msglen = len(msg)
        obj_raw = cstr(obj, 'obj')
        msg_raw = cstr(msg, 'msg')
        cdef:
            char *_obj = obj_raw
            char *_msg = msg_raw
            int _msglen = msglen
            uint64_t _timeout_ms = timeout_ms

        with nogil:
            # 等待上限以毫秒传入，两个空指针表示不取应答内容。
            ret = rados_notify2(self.io, _obj, _msg, _msglen, _timeout_ms,
                                NULL, NULL)
        # 通知失败直接抛出，成功返回真值。
        if ret < 0:
            raise make_ex(ret, "Failed to notify %r" % (obj))
        return True

    # 异步发送通知，由内部完成函数解析应答和超时列表。
    def aio_notify(self, obj: str,
                   oncomplete: Callable[[Completion, int, Optional[List], Optional[List]], None],
                   msg: str = '', timeout_ms: int = 5000) -> Completion:
        """
        Asynchronously send a rados notification to an object
        """
        self.require_ioctx_open()

        # 此处同样先取原消息长度再编码。
        msglen = len(msg)
        obj_raw = cstr(obj, 'obj')
        msg_raw = cstr(msg, 'msg')

        cdef:
            Completion completion
            char *_obj = obj_raw
            char *_msg = msg_raw
            int _msglen = msglen
            uint64_t _timeout_ms = timeout_ms
            # 应答地址和实际字节数由闭包保留到原生操作完成。
            char *reply
            size_t replylen = 0

        # 在通知完成后把原生响应转换为 Python 列表。
        def oncomplete_(completion_v):
            cdef:
                Completion _completion_v = completion_v
                notify_ack_t *acks = NULL
                notify_timeout_t *timeouts = NULL
                size_t nr_acks
                size_t nr_timeouts
            # 先检查通知结果，再决定是否可以解码应答。
            return_value = _completion_v.get_return_value()
            # 仅通知成功时解码响应，通知失败仍会在下方调用用户函数。
            if return_value == 0:
                # 解码另有返回码，同时产出已确认和超时两组记录。
                return_value = rados_decode_notify_response(reply, replylen, &acks, &nr_acks, &timeouts, &nr_timeouts)
                # 解码返回后释放原始响应，两组结果有独立的释放接口。
                rados_buffer_free(reply)
            # 解码成功才按实际记录数访问两个数组。
            if return_value == 0:
                # 每条确认保留发送者标识、观察标识及按长度复制的载荷。
                ack_list = [(ack.notifier_id, ack.cookie, '' if not ack.payload_len \
                                                             else ack.payload[:ack.payload_len]) for ack in acks[:nr_acks]]
                # 超时记录只包含标识对，没有应答载荷。
                timeout_list = [(timeout.notifier_id, timeout.cookie) for timeout in timeouts[:nr_timeouts]]
                # 列表复制完成后一次释放解码结果。
                rados_free_notify_response(acks, nr_acks, timeouts)
                # 用户接收已复制的列表，不依赖已释放的原生数组。
                return oncomplete(_completion_v, 0, ack_list, timeout_list)
            else:
                # 通知或解码失败都传出对应错误码，两个列表位置均为 None。
                return oncomplete(_completion_v, return_value, None, None)

        # 提交前保活持有响应输出位置的闭包。
        completion = self.__get_completion(oncomplete_, None)
        self.__track_completion(completion)
        with nogil:
            # IoCtxImpl 对非零毫秒数整除 1000 得到秒数，传零则沿用通知的默认超时。
            ret = rados_aio_notify(self.io, _obj, completion.rados_comp,
                                   _msg, _msglen, _timeout_ms, &reply, &replylen)
        # 提交失败不会进入内部回调，由调用方撤销登记。
        if ret < 0:
            completion._cleanup()
            raise make_ex(ret, "aio_notify error: %s" % obj)
        # 应答内容稍后通过回调交付，此处只返回等待句柄。
        return completion

    # 在独立的池上下文上建立观察，返回对象控制注销时机。
    def watch(self, obj: str,
              callback: Callable[[int, str, int, bytes], None],
              error_callback: Optional[Callable[[int], None]] = None,
              timeout: Optional[int] = None) -> Watch:
        """
        Register an interest in an object.

        :param obj: the name of the object to notify
        :param callback: what to do when a notify is received on this object
        :param error_callback: what to do when the watch session encounters an error
        :param timeout: how many seconds the connection will keep after disconnection

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: watch_id - internal id assigned to this watch
        """
        self.require_ioctx_open()

        # 构造 Watch 时立即注册正常通知和错误入口。
        return Watch(self, obj, callback, error_callback, timeout)

    # 按当前池上下文的定位范围打开对象枚举。
    def list_objects(self) -> ObjectIterator:
        """
        Get ObjectIterator on rados.Ioctx object.

        :returns: ObjectIterator
        """
        self.require_ioctx_open()
        return ObjectIterator(self)

    # 取得池快照编号列表并按需解析名称。
    def list_snaps(self) -> SnapIterator:
        """
        Get SnapIterator on rados.Ioctx object.

        :returns: SnapIterator
        """
        self.require_ioctx_open()
        return SnapIterator(self)

    # 从原生上下文获取池编号，复制上下文时以此为准。
    def get_pool_id(self) -> int:
        """
        Get pool id

        :returns: int - pool id
        """
        with nogil:
            ret = rados_ioctx_get_id(self.io)
        return ret;

    # 反查真实池名，避免依赖打开时记录的编号字符串。
    def get_pool_name(self) -> str:
        """
        Get pool name

        :returns: pool name
        """
        cdef:
            int name_len = 10
            char *name = NULL

        try:
            # 从较小的名称缓冲区开始尝试。
            while True:
                name = <char *>realloc_chk(name, name_len)
                with nogil:
                    ret = rados_ioctx_get_pool_name(self.io, name, name_len)
                # 正数表示已取到名称，可以结束循环。
                if ret > 0:
                    break
                # 只有 ERANGE 需要翻倍重试，其他状态转为异常。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret, "get pool name error")
                else:
                    name_len = name_len * 2

            return decode_cstr(name)
        finally:
            # 解码完成或中途出错都回收名称缓冲区。
            free(name)


    # 在当前池内建立具名快照。
    def create_snap(self, snap_name: str):
        """
        Create a pool-wide snapshot

        :param snap_name: the name of the snapshot

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        snap_name_raw = cstr(snap_name, 'snap_name')
        cdef char *_snap_name = snap_name_raw

        with nogil:
            ret = rados_ioctx_snap_create(self.io, _snap_name)
        # 非零状态表示创建未成功，向调用者报告快照名。
        if ret != 0:
            raise make_ex(ret, "Failed to create snap %s" % snap_name)

    # 按名称删除池快照。
    def remove_snap(self, snap_name: str):
        """
        Removes a pool-wide snapshot

        :param snap_name: the name of the snapshot

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        snap_name_raw = cstr(snap_name, 'snap_name')
        cdef char *_snap_name = snap_name_raw

        with nogil:
            ret = rados_ioctx_snap_remove(self.io, _snap_name)
        # 删除失败保留底层错误，未把缺失视为成功。
        if ret != 0:
            raise make_ex(ret, "Failed to remove snap %s" % snap_name)

    # 将池快照名解析为可供后续调用使用的编号。
    def lookup_snap(self, snap_name: str) -> Snap:
        """
        Get the id of a pool snapshot

        :param snap_name: the name of the snapshot to lookop

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        :returns: Snap - on success
        """
        self.require_ioctx_open()
        csnap_name = cstr(snap_name, 'snap_name')
        cdef:
            char *_snap_name = csnap_name
            rados_snap_t snap_id

        with nogil:
            # 由底层通过输出参数返回编号。
            ret = rados_ioctx_snap_lookup(self.io, _snap_name, &snap_id)
        # 查找失败时不构造持有无效编号的快照对象。
        if ret != 0:
            raise make_ex(ret, "Failed to lookup snap %s" % snap_name)
        return Snap(self, snap_name, int(snap_id))

    # 将单个对象回滚到具名快照中的内容。
    def snap_rollback(self, oid: str, snap_name: str):
        """
        Rollback an object to a snapshot

        :param oid: the name of the object
        :param snap_name: the name of the snapshot

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        oid_raw = cstr(oid, 'oid')
        snap_name_raw = cstr(snap_name, 'snap_name')
        cdef:
            char *_oid = oid_raw
            char *_snap_name = snap_name_raw

        with nogil:
            # 同时指定对象和快照名，作用范围限于该对象。
            ret = rados_ioctx_snap_rollback(self.io, _oid, _snap_name)
        # 回滚失败时将错误与目标对象关联。
        if ret != 0:
            raise make_ex(ret, "Failed to rollback %s" % oid)

    # 为调用方管理的快照申请编号。
    def create_self_managed_snap(self):
        """
        Creates a self-managed snapshot

        :returns: snap id on success

        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        cdef:
            rados_snap_t _snap_id
        with nogil:
            ret = rados_ioctx_selfmanaged_snap_create(self.io, &_snap_id)
        # 仅成功后才读取原生层分配的快照编号。
        if ret != 0:
            raise make_ex(ret, "Failed to create self-managed snapshot")
        return int(_snap_id)

    # 按编号移除由调用者管理的快照。
    def remove_self_managed_snap(self, snap_id: int):
        """
        Removes a self-managed snapshot

        :param snap_id: the name of the snapshot

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        cdef:
            rados_snap_t _snap_id = snap_id
        with nogil:
            ret = rados_ioctx_selfmanaged_snap_remove(self.io, _snap_id)
        # 非零返回值通过异常传回，写上下文由调用者另行设置。
        if ret != 0:
            raise make_ex(ret, "Failed to remove self-managed snapshot")

    # 更新后续写入使用的快照序列和需要保留的快照集合。
    def set_self_managed_snap_write(self, snaps: Sequence[Union[int, str]]):
        """
        Updates the write context to the specified self-managed
        snapshot ids.

        :param snaps: all associated self-managed snapshot ids

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        sorted_snaps = []
        # 空集合使用序列零和零个编号。
        snap_seq = 0
        if snaps:
            # 先转整数再降序排列，避免字符串按字典序比较。
            sorted_snaps = sorted([int(x) for x in snaps], reverse=True)
            # 以最大的快照编号作为写上下文序列。
            snap_seq = sorted_snaps[0]

        cdef:
            rados_snap_t _snap_seq = snap_seq
            rados_snap_t *_snaps = NULL
            int _num_snaps = len(sorted_snaps)
        try:
            # 临时数组按编号个数乘以原生元素大小分配。
            _snaps = <rados_snap_t *>malloc(_num_snaps * sizeof(rados_snap_t))
            # 逐项复制，保持从新到旧的顺序。
            for i in range(len(sorted_snaps)):
                _snaps[i] = sorted_snaps[i]
            with nogil:
                # 一并传入序列号、编号数组和元素个数。
                ret = rados_ioctx_selfmanaged_snap_set_write_ctx(self.io,
                                                                 _snap_seq,
                                                                 _snaps,
                                                                 _num_snaps)
            # 原生层拒绝写上下文时向调用方报告失败。
            if ret != 0:
                raise make_ex(ret, "Failed to update snapshot write context")
        finally:
            # 设置调用结束后释放临时数组。
            free(_snaps)

    # 按自管理快照编号回滚指定对象。
    def rollback_self_managed_snap(self, oid: str, snap_id: int):
        """
        Rolls an specific object back to a self-managed snapshot revision

        :param oid: the name of the object
        :param snap_id: the name of the snapshot

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()
        oid_raw = cstr(oid, 'oid')
        cdef:
            char *_oid = oid_raw
            rados_snap_t _snap_id = snap_id
        with nogil:
            # 传入对象名和数值编号，无需查找快照名。
            ret = rados_ioctx_selfmanaged_snap_rollback(self.io, _oid, _snap_id)
        # 原生回滚失败时抛出含对象名的异常。
        if ret != 0:
            raise make_ex(ret, "Failed to rollback %s" % oid)

    # 读取池上下文记录的最近版本，共用上下文时不能据此识别某笔异步写。
    def get_last_version(self) -> int:
        """
        Return the version of the last object read or written to.

        This exposes the internal version number of the last object read or
        written via this io context

        :returns: version of the last object used
        """
        self.require_ioctx_open()
        with nogil:
            ret = rados_get_last_version(self.io)
        return int(ret)

    # 返回已分配句柄的空复合写，调用者负责释放。
    def create_write_op(self) -> WriteOp:
        """
        create write operation object.
        need call release_write_op after use
        """
        return WriteOp().create()

    # 初始化可继续添加子操作的复合读。
    def create_read_op(self) -> ReadOp:
        """
        create read operation object.
        need call release_read_op after use
        """
        return ReadOp().create()

    # 显式释放复合写构造器，不等待异步结果。
    def release_write_op(self, write_op):
        """
        release memory alloc by create_write_op
        """
        write_op.release()

    # 释放读操作句柄，返回的 OMAP 游标另行管理。
    def release_read_op(self, read_op: ReadOp):
        """
        release memory alloc by create_read_op

        :param read_op: read_op object
        """
        read_op.release()

    # 将成对的键值加入复合写，目标对象在提交时指定。
    def set_omap(self, write_op: WriteOp, keys: Sequence[OMAP_KEY_TYPE], values: Sequence[bytes]):
        """
        set keys values to write_op

        :param write_op: write_operation object
        :param keys: a tuple of keys
        :param values: a tuple of values
        """

        # 数量不同就无法按相同下标关联键和值。
        if len(keys) != len(values):
            raise Error("Rados(): keys and values must have the same number of items")

        # 先编码两组输入并保留字节对象，指针表只借用其地址。
        keys = cstr_list(keys, 'keys')
        values = cstr_list(values, 'values')
        # 长度表按编码后的每个值计算，保留二进制数据。
        lens = [len(v) for v in values]
        cdef:
            WriteOp _write_op = write_op
            size_t key_num = len(keys)
            char **_keys = to_bytes_array(keys)
            char **_values = to_bytes_array(values)
            size_t *_lens = to_csize_t_array(lens)

        try:
            with nogil:
                # 将三张并行数组及条目数交给原生操作构造器。
                rados_write_op_omap_set(_write_op.write_op,
                                        <const char**>_keys,
                                        <const char**>_values,
                                        <const size_t*>_lens, key_num)
        finally:
            # 子操作组装完毕即可释放临时指针表和长度表。
            free(_keys)
            free(_values)
            free(_lens)

    # 将已组装的写子操作同步应用到同一对象。
    def operate_write_op(self,
                         write_op: WriteOp,
                         oid: str,
                         mtime: int = 0,
                         flags: int = LIBRADOS_OPERATION_NOFLAG):
        """
        execute the real write operation

        :param write_op: write operation object
        :param oid: object name
        :param mtime: the time to set the mtime to, 0 for the current time
        :param flags: flags to apply to the entire operation
        """

        oid_raw = cstr(oid, 'oid')
        cdef:
            WriteOp _write_op = write_op
            char *_oid = oid_raw
            # 修改时间按秒传递，零值也会以非空地址传入。
            time_t _mtime = mtime
            int _flags = flags

        with nogil:
            # 操作级标志与整个复合写一起提交。
            ret = rados_write_op_operate(_write_op.write_op, self.io, _oid, &_mtime, _flags)
        # 非零结果按整笔操作失败处理，比较差异由 make_ex 解码。
        if ret != 0:
            raise make_ex(ret, "Failed to operate write op for oid %s" % oid)

    # 为同一对象上的整组修改创建一次异步完成通知。
    def operate_aio_write_op(self, write_op: WriteOp, oid: str,
                             oncomplete: Optional[Callable[[Completion], None]] = None,
                             onsafe: Optional[Callable[[Completion], None]] = None,
                             mtime: int = 0,
                             flags: int = LIBRADOS_OPERATION_NOFLAG) -> Completion:
        """
        execute the real write operation asynchronously

        :param write_op: write operation object
        :param oid: object name
        :param oncomplete: what to do when the remove is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the remove is safe and complete on storage
            on all replicas
        :param mtime: the time to set the mtime to, 0 for the current time
        :param flags: flags to apply to the entire operation

        :raises: :class:`Error`
        :returns: completion object
        """

        oid_raw = cstr(oid, 'oid')
        cdef:
            WriteOp _write_op = write_op
            char *_oid = oid_raw
            Completion completion
            # 修改时间使用秒级原生类型，和请求标志一起传入。
            time_t _mtime = mtime
            int _flags = flags

        # 复合写共用一个完成对象，用户按整批结果决定是否继续。
        completion = self.__get_completion(oncomplete, onsafe)
        # 即使调用方不保存返回句柄，登记列表也会持有带回调的对象。
        self.__track_completion(completion)

        with nogil:
            # 此处经 aio_operate 登记在途写并提交复合操作，普通局部写另走 aio_write。
            ret = rados_aio_write_op_operate(_write_op.write_op, self.io, completion.rados_comp, _oid,
                                             &_mtime, _flags)
        # 非零提交状态由当前线程撤销引用并立即抛错。
        if ret != 0:
            # 原生层未接管通知时，撤销与此批修改关联的列表引用。
            completion._cleanup()
            raise make_ex(ret, "Failed to operate aio write op for oid %s" % oid)
        # 调用者可释放构造器，后续通过完成对象读取执行结果。
        return completion

    # 同步执行已组装的对象读和比较条件。
    def operate_read_op(self, read_op: ReadOp, oid: str, flag: int = LIBRADOS_OPERATION_NOFLAG):
        """
        execute the real read operation

        :param read_op: read operation object
        :param oid: object name
        :param flag: flags to apply to the entire operation
        """
        oid_raw = cstr(oid, 'oid')
        cdef:
            ReadOp _read_op = read_op
            char *_oid = oid_raw
            int _flag = flag

        with nogil:
            # 调用返回后才能按执行结果消费各子操作的输出。
            ret = rados_read_op_operate(_read_op.read_op, self.io, _oid, _flag)
        # 操作失败时把对象名连同原生错误交给调用方。
        if ret != 0:
            raise make_ex(ret, "Failed to operate read op for oid %s" % oid)

    # 异步提交复合读，各结果游标应保留到请求结束。
    def operate_aio_read_op(self, read_op: ReadOp, oid: str,
                            oncomplete: Optional[Callable[[Completion], None]] = None,
                            onsafe: Optional[Callable[[Completion], None]] = None,
                            flag: int = LIBRADOS_OPERATION_NOFLAG) -> Completion:
        """
        execute the real read operation

        :param read_op: read operation object
        :param oid: object name
        :param oncomplete: what to do when the remove is safe and complete in memory
            on all replicas
        :param onsafe:  what to do when the remove is safe and complete on storage
            on all replicas
        :param flag: flags to apply to the entire operation
        """
        oid_raw = cstr(oid, 'oid')
        cdef:
            ReadOp _read_op = read_op
            char *_oid = oid_raw
            Completion completion
            int _flag = flag

        # 先准备整笔读操作的回调和结果句柄。
        completion = self.__get_completion(oncomplete, onsafe)
        # 在让出解释器锁前登记引用，供读完成路径移除。
        self.__track_completion(completion)

        with nogil:
            # 将子操作序列、对象名和整笔读标志交给原生层。
            ret = rados_aio_read_op_operate(_read_op.read_op, self.io, completion.rados_comp, _oid, _flag)
        # 提交异常由当前路径解除跟踪，不等待回调。
        if ret != 0:
            completion._cleanup()
            raise make_ex(ret, "Failed to operate aio read op for oid %s" % oid)
        # 结果是否已可访问取决于完成状态。
        return completion

    # 加入按起点和前缀筛选的 OMAP 键值查询。
    def get_omap_vals(self,
                      read_op: ReadOp,
                      start_after: OMAP_KEY_TYPE,
                      filter_prefix: OMAP_KEY_TYPE,
                      max_return: int,
                      omap_key_type = bytes.decode) -> Tuple[OmapIterator, int]:
        """
        get the omap values

        :param read_op: read operation object
        :param start_after: list keys starting after start_after
        :param filter_prefix: list only keys beginning with filter_prefix
        :param max_return: list no more than max_return key/value pairs
        :returns: an iterator over the requested omap values, return value from this action
        """

        # 空起点和空前缀均转换为空指针。
        start_after_raw = cstr(start_after, 'start_after') if start_after else None
        filter_prefix_raw = cstr(filter_prefix, 'filter_prefix') if filter_prefix else None
        cdef:
            char *_start_after = opt_str(start_after_raw)
            char *_filter_prefix = opt_str(filter_prefix_raw)
            ReadOp _read_op = read_op
            rados_omap_iter_t iter_addr = NULL
            int _max_return = max_return

        with nogil:
            # 从指定键之后开始，条数上限按键值对计，未接收是否还有更多项的标志。
            rados_read_op_omap_get_vals2(_read_op.read_op, _start_after, _filter_prefix,
                                         _max_return, &iter_addr, NULL, NULL)
        # 先包装结果游标，仍需执行复合读才能消费数据。
        it = OmapIterator(self, omap_key_type)
        it.ctx = iter_addr
        return it, 0   # 0 is meaningless; there for backward-compat

    # 只请求指定起点之后的键名。
    def get_omap_keys(self,
                      read_op: ReadOp,
                      start_after: OMAP_KEY_TYPE,
                      max_return: int,
                      omap_key_type = bytes.decode) -> Tuple[OmapIterator, int]:
        """
        get the omap keys

        :param read_op: read operation object
        :param start_after: list keys starting after start_after
        :param max_return: list no more than max_return key/value pairs
        :returns: an iterator over the requested omap values, return value from this action
        """
        # 无起点时从开头枚举。
        start_after_raw = cstr(start_after, 'start_after') if start_after else None
        cdef:
            char *_start_after = opt_str(start_after_raw)
            ReadOp _read_op = read_op
            rados_omap_iter_t iter_addr = NULL
            int _max_return = max_return

        with nogil:
            # 按键数限制返回规模，未传单独的子操作状态地址。
            rados_read_op_omap_get_keys2(_read_op.read_op, _start_after,
                                         _max_return, &iter_addr, NULL, NULL)
        # 保存用于转换键的函数和原生结果游标。
        it = OmapIterator(self, omap_key_type)
        it.ctx = iter_addr
        return it, 0   # 0 is meaningless; there for backward-compat

    # 以显式键集合构造 OMAP 查询。
    def get_omap_vals_by_keys(self,
                              read_op: ReadOp,
                              keys: Sequence[OMAP_KEY_TYPE],
                              omap_key_type = bytes.decode) -> Tuple[OmapIterator, int]:
        """
        get the omap values by keys

        :param read_op: read operation object
        :param keys: input key tuple
        :returns: an iterator over the requested omap values, return value from this action
        """
        keys = cstr_list(keys, 'keys')
        cdef:
            ReadOp _read_op = read_op
            rados_omap_iter_t iter_addr
            # 指针表按编码后的键顺序组织，数量另传。
            char **_keys = to_bytes_array(keys)
            size_t key_num = len(keys)

        try:
            with nogil:
                # 原生层登记指定键查询并交回接收结果的游标。
                rados_read_op_omap_get_vals_by_keys(_read_op.read_op,
                                                    <const char**>_keys,
                                                    key_num, &iter_addr, NULL)
            # 迭代器持有输出句柄，兼容返回值零不代表读已成功。
            it = OmapIterator(self, omap_key_type)
            it.ctx = iter_addr
            return it, 0   # 0 is meaningless; there for backward-compat
        finally:
            # 查询构造完成后释放输入表，输出游标仍保留。
            free(_keys)

    # 将一组离散键的删除动作加入复合写。
    def remove_omap_keys(self, write_op: WriteOp, keys: Sequence[OMAP_KEY_TYPE]):
        """
        remove omap keys specifiled

        :param write_op: write operation object
        :param keys: input key tuple
        """

        keys = cstr_list(keys, 'keys')
        cdef:
            WriteOp _write_op = write_op
            size_t key_num = len(keys)
            char **_keys = to_bytes_array(keys)

        try:
            with nogil:
                # 按元素数读取借用的键地址，此处尚未修改对象。
                rados_write_op_omap_rm_keys(_write_op.write_op, <const char**>_keys, key_num)
        finally:
            # 组装后回收键指针数组。
            free(_keys)

    # 加入清空整个对象 OMAP 的子操作。
    def clear_omap(self, write_op: WriteOp):
        """
        Remove all key/value pairs from an object

        :param write_op: write operation object
        """

        cdef:
            WriteOp _write_op = write_op

        with nogil:
            rados_write_op_omap_clear(_write_op.write_op)

    # 以起止键描述待删除的 OMAP 范围。
    def remove_omap_range2(self, write_op: WriteOp, key_begin: OMAP_KEY_TYPE, key_end: OMAP_KEY_TYPE):
        """
        Remove key/value pairs from an object whose keys are in the range
        [key_begin, key_end)
        :param write_op: write operation object
        :param key_begin: the lower bound of the key range to remove
        :param key_end: the upper bound of the key range to remove
        """
        key_begin_raw = cstr(key_begin, 'key_begin')
        key_end_raw = cstr(key_end, 'key_end')
        cdef:
            WriteOp _write_op = write_op
            char* _key_begin = key_begin_raw
            # 边界长度取自原输入，文本含多字节字符时可能与编码后的长度不同。
            size_t key_begin_len = len(key_begin)
            char* _key_end = key_end_raw
            size_t key_end_len = len(key_end)
        with nogil:
            # 两端分别传入地址和长度，实际删除随复合写执行。
            rados_write_op_omap_rm_range2(_write_op.write_op, _key_begin, key_begin_len,
                                           _key_end, key_end_len)

    # 申请对象上的具名排他锁，客户端和 cookie 共同标识持有者。
    def lock_exclusive(self, key: str, name: str, cookie: str, desc: str = "",
                       duration: Optional[int] = None,
                       flags: int = 0):

        """
        Take an exclusive lock on an object

        :param key: name of the object
        :param name: name of the lock
        :param cookie: cookie of the lock
        :param desc: description of the lock
        :param duration: duration of the lock in seconds
        :param flags: flags

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()

        # 对象和锁名共同定位锁，描述仅随申请传给底层。
        key_raw = cstr(key, 'key')
        name_raw = cstr(name, 'name')
        cookie_raw = cstr(cookie, 'cookie')
        desc_raw = cstr(desc, 'desc')

        cdef:
            char* _key = key_raw
            char* _name = name_raw
            char* _cookie = cookie_raw
            char* _desc = desc_raw
            uint8_t _flags = flags
            timeval _duration

        # 未指定期限时传空指针，不设置有限租期。
        if duration is None:
            with nogil:
                ret = rados_lock_exclusive(self.io, _key, _name, _cookie, _desc,
                                           NULL, _flags)
        else:
            # 给定期限时按秒填入时间结构。
            _duration.tv_sec = duration
            with nogil:
                # 原生调用允许其他 Python 线程运行，互斥由对象锁协议提供。
                ret = rados_lock_exclusive(self.io, _key, _name, _cookie, _desc,
                                           &_duration, _flags)

        # 冲突等负状态直接抛出，本层不循环抢锁。
        if ret < 0:
            raise make_ex(ret, "Ioctx.rados_lock_exclusive(%s): failed to set lock %s on %s" % (self.name, name, key))

    # 申请具名共享锁，同组共享持有者使用一致的标签。
    def lock_shared(self, key: str, name: str, cookie: str, tag: str, desc: str = "",
                    duration: Optional[int] = None,
                    flags: int = 0):

        """
        Take a shared lock on an object

        :param key: name of the object
        :param name: name of the lock
        :param cookie: cookie of the lock
        :param tag: tag of the lock
        :param desc: description of the lock
        :param duration: duration of the lock in seconds
        :param flags: flags

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        # 标签用于共享兼容性检查，cookie 用于区分持有记录。
        tag_raw = cstr(tag, 'tag')
        name_raw = cstr(name, 'name')
        cookie_raw = cstr(cookie, 'cookie')
        desc_raw = cstr(desc, 'desc')

        cdef:
            char* _key = key_raw
            char* _tag = tag_raw
            char* _name = name_raw
            char* _cookie = cookie_raw
            char* _desc = desc_raw
            uint8_t _flags = flags
            timeval _duration

        # 无期限分支仍传入共享标签和请求标志。
        if duration is None:
            with nogil:
                ret = rados_lock_shared(self.io, _key, _name, _cookie, _tag, _desc,
                                        NULL, _flags)
        else:
            # 有限租期以秒填入，再交给共享锁接口。
            _duration.tv_sec = duration
            with nogil:
                ret = rados_lock_shared(self.io, _key, _name, _cookie, _tag, _desc,
                                        &_duration, _flags)
        # 加锁失败保留底层错误号，调用方决定是否重试。
        if ret < 0:
            raise make_ex(ret, "Ioctx.rados_lock_exclusive(%s): failed to set lock %s on %s" % (self.name, name, key))

    # 释放当前客户端在指定对象和锁名下的持有记录。
    def unlock(self, key: str, name: str, cookie: str):

        """
        Release a shared or exclusive lock on an object

        :param key: name of the object
        :param name: name of the lock
        :param cookie: cookie of the lock

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        name_raw = cstr(name, 'name')
        cookie_raw = cstr(cookie, 'cookie')

        cdef:
            char* _key = key_raw
            char* _name = name_raw
            char* _cookie = cookie_raw

        with nogil:
            # 传入加锁时使用的 cookie，避免释放另一笔持有记录。
            ret = rados_unlock(self.io, _key, _name, _cookie)
        # 原生解锁失败时不会自动尝试强制解锁。
        if ret < 0:
            raise make_ex(ret, "Ioctx.rados_lock_exclusive(%s): failed to set lock %s on %s" % (self.name, name, key))

    # 指定持有者身份，强制解除对应的对象锁记录。
    def break_lock(self, key: str, name: str, client: str, cookie: str):

        """
        Release a shared or exclusive lock on an object, which was taken by the
        specified client.

        :param key: name of the object
        :param name: name of the lock
        :param client: the client currently holding the lock
        :param cookie: cookie of the lock

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        name_raw = cstr(name, 'name')
        # 客户端标识和 cookie 共同区分目标持有者。
        client_raw = cstr(client, 'client')
        cookie_raw = cstr(cookie, 'cookie')

        cdef:
            char* _key = key_raw
            char* _name = name_raw
            char* _client = client_raw
            char* _cookie = cookie_raw

        with nogil:
            # 使用显式客户端身份调用破锁接口。
            ret = rados_break_lock(self.io, _key, _name, _client, _cookie)
        # 失败信息保留对象、锁名和持有者信息。
        if ret < 0:
            raise make_ex(ret,
                          "Ioctx.rados_break_lock(%s): failed to break lock %s "
                          "on %s for client %s "
                          "cookie %s" % (self.name, name, key, client, cookie))

    # 查询指定对象锁的模式、标签及各持有者。
    def list_lockers(self, key: str, name: str):

        """
        List clients that have locked the named object lock and
        information about the lock.

        :param key: name of the object
        :param name: name of the lock
        :returns: dict - contains the following keys:

            * ``tag`` - the tag associated with the lock (every
              additional locker must use the same tag)
            * ``exclusive`` - boolean indicating whether the
              lock is exclusive or shared
            * ``lockers`` - a list of (client, cookie, address)
              tuples

        :raises: :class:`TypeError`
        :raises: :class:`Error`
        """
        self.require_ioctx_open()

        key_raw = cstr(key, 'key')
        name_raw = cstr(name, 'name')

        cdef:
            char* _key = key_raw
            char* _name = name_raw
            # 原生层分别返回排他标记和四段可变长字符串。
            int exclusive = 0
            char* c_tag = NULL
            size_t tag_size = 512
            char* c_clients = NULL
            size_t clients_size = 512
            char* c_cookies = NULL
            size_t cookies_size = 512
            char* c_addrs = NULL
            size_t addrs_size = 512

        try:
            # 每轮按上一次返回的各自容量准备四个缓冲区。
            while True:
                c_tag = <char *>realloc_chk(c_tag, tag_size)
                c_cookies = <char *>realloc_chk(c_cookies, cookies_size)
                c_clients = <char *>realloc_chk(c_clients, clients_size)
                c_addrs = <char *>realloc_chk(c_addrs, addrs_size)
                with nogil:
                    # 长度指针兼作输入容量和输出所需字节数。
                    ret = rados_list_lockers(self.io, _key, _name, &exclusive,
                                             c_tag, &tag_size, c_clients, &clients_size,
                                             c_cookies, &cookies_size, c_addrs, &addrs_size)
                # 非负值为持有者数量，零同样表示查询成功。
                if ret >= 0:
                    break
                # 空间不足时依据回填长度重试，其他错误立即退出。
                elif ret != -errno.ERANGE:
                    raise make_ex(ret,
                                  "Ioctx.rados_list_lockers(%s): failed to "
                                  "list lockers of lock %s on %s" % (self.name, name, key))
            clients = []
            cookies = []
            addrs = []

            # 有持有者时去掉末尾分隔符再拆分各列。
            if ret > 0:
                clients = map(decode_cstr, c_clients[:clients_size - 1].split(b'\0'))
                cookies = map(decode_cstr, c_cookies[:cookies_size - 1].split(b'\0'))
                addrs = map(decode_cstr, c_addrs[:addrs_size - 1].split(b'\0'))

            return {
                'tag'       : decode_cstr(c_tag),
                'exclusive' : exclusive == 1,
                # 同一位置的客户端、cookie 和地址属于同一条持有记录。
                'lockers'   : list(zip(clients, cookies, addrs)),
                }
        finally:
            # 部分扩容或解码失败也依次回收四段存储。
            free(c_tag)
            free(c_cookies)
            free(c_clients)
            free(c_addrs)

    # 为当前上下文后续请求加上满池时仍尝试操作的标志。
    def set_osdmap_full_try(self):
        """
        Set global osdmap_full_try label to true
        """
        with nogil:
            rados_set_pool_full_try(self.io)

    # 清除当前上下文额外请求标志中的 FULL_TRY 位。
    def unset_osdmap_full_try(self):
        """
        Unset
        """
        with nogil:
            rados_unset_pool_full_try(self.io)

    # 在当前池启用指定应用。
    def application_enable(self, app_name: str, force: bool = False):
        """
        Enable an application on an OSD pool

        :param app_name: application name
        :type app_name: str
        :param force: False if only a single app should exist per pool
        :type expire_seconds: boool

        :raises: :class:`Error`
        """
        app_name_raw = cstr(app_name, 'app_name')
        cdef:
            char *_app_name = app_name_raw
            # 将强制选项明确映射为原生整数开关。
            int _force = (1 if force else 0)

        with nogil:
            ret = rados_application_enable(self.io, _app_name, _force)
        # 启用被拒绝时返回对应的原生错误。
        if ret < 0:
            raise make_ex(ret, "error enabling application")

    # 读取池中已启用应用的名称列表。
    def application_list(self) -> List[str]:
        """
        Returns a list of enabled applications

        :returns: list of app name string
        """
        cdef:
            size_t length = 128
            char *apps = NULL

        try:
            # 按底层回填的字节容量循环申请列表空间。
            while True:
                apps = <char *>realloc_chk(apps, length)
                with nogil:
                    ret = rados_application_list(self.io, apps, &length)
                # 成功后按零字节分割并跳过空项。
                if ret == 0:
                    return [decode_cstr(app) for app in
                                apps[:length].split(b'\0') if app]
                # 缺失时返回 None，区别于成功读取空列表。
                elif ret == -errno.ENOENT:
                    return None
                # 空间不足时沿用更新后的长度进入下一轮。
                elif ret == -errno.ERANGE:
                    pass
                else:
                    # 其他错误不再重试，交给异常转换路径。
                    raise make_ex(ret, "error listing applications")
        finally:
            # 临时应用名列表由本层释放。
            free(apps)

    # 获取指定应用的一项池级元数据。
    def application_metadata_get(self, app_name: str, key: str) -> str:
        """
        Gets application metadata on an OSD pool for the given key

        :param app_name: application name
        :type app_name: str
        :param key: metadata key
        :type key: str
        :returns: str - metadata value

        :raises: :class:`Error`
        """

        app_name_raw = cstr(app_name, 'app_name')
        key_raw = cstr(key, 'key')
        cdef:
            char *_app_name = app_name_raw
            char *_key = key_raw
            size_t size = 129
            char *value = NULL
            int ret
        try:
            # 按返回的所需容量重新读取同一个键。
            while True:
                value = <char *>realloc_chk(value, size)
                with nogil:
                    ret = rados_application_metadata_get(self.io, _app_name,
                                                         _key, value, &size)
                # 仅 ERANGE 继续扩容，其余结果留给循环外处理。
                if ret != -errno.ERANGE:
                    break
            # 缺少元数据按 Python 键查找失败报告。
            if ret == -errno.ENOENT:
                raise KeyError('no metadata %s for application %s' % (key, _app_name))
            # 其他非零结果保留原生错误类别。
            elif ret != 0:
                raise make_ex(ret, 'error getting metadata %s for application %s' %
                              (key, _app_name))
            return decode_cstr(value)
        finally:
            # 先把值解码为独立字符串，再回收输出缓冲区。
            free(value)

    # 为当前池中的指定应用写入文本键值。
    def application_metadata_set(self, app_name: str, key: str, value: str):
        """
        Sets application metadata on an OSD pool

        :param app_name: application name
        :type app_name: str
        :param key: metadata key
        :type key: str
        :param value: metadata value
        :type value: str

        :raises: :class:`Error`
        """
        # 分别保存应用名、键和值的编码，供原生调用借用。
        app_name_raw = cstr(app_name, 'app_name')
        key_raw = cstr(key, 'key')
        value_raw = cstr(value, 'value')
        cdef:
            char *_app_name = app_name_raw
            char *_key = key_raw
            char *_value = value_raw

        with nogil:
            ret = rados_application_metadata_set(self.io, _app_name, _key,
                                                 _value)
        # 写入被拒绝时保留底层错误码。
        if ret < 0:
            raise make_ex(ret, "error setting application metadata")

    # 删除应用的一项元数据，保留应用注册。
    def application_metadata_remove(self, app_name: str, key: str):
        """
        Remove application metadata from an OSD pool

        :param app_name: application name
        :type app_name: str
        :param key: metadata key
        :type key: str

        :raises: :class:`Error`
        """
        app_name_raw = cstr(app_name, 'app_name')
        key_raw = cstr(key, 'key')
        cdef:
            char *_app_name = app_name_raw
            char *_key = key_raw

        with nogil:
            # 应用名和键共同确定删除范围。
            ret = rados_application_metadata_remove(self.io, _app_name, _key)
        # 删除失败时将负状态转换成异常。
        if ret < 0:
            raise make_ex(ret, "error removing application metadata")

    # 分别读取应用元数据的键串和值串，再按位置配对。
    def application_metadata_list(self, app_name: str) -> List[Tuple[str, str]]:
        """
        Returns a list of enabled applications

        :param app_name: application name
        :type app_name: str
        :returns: list of key/value tuples
        """
        app_name_raw = cstr(app_name, 'app_name')
        cdef:
            char *_app_name = app_name_raw
            size_t key_length = 128
            size_t val_length = 128
            char *c_keys = NULL
            char *c_vals = NULL

        try:
            # 两组输出大小独立变化，每轮按各自需要的字节数申请。
            while True:
                c_keys = <char *>realloc_chk(c_keys, key_length)
                c_vals = <char *>realloc_chk(c_vals, val_length)
                with nogil:
                    # 一次查询同时填入两段内容和各自的长度。
                    ret = rados_application_metadata_list(self.io, _app_name,
                                                          c_keys, &key_length,
                                                          c_vals, &val_length)
                # 成功才将两组零字节分隔的数据分别解码。
                if ret == 0:
                    keys = [decode_cstr(key) for key in
                                c_keys[:key_length].split(b'\0')]
                    vals = [decode_cstr(val) for val in
                                c_vals[:val_length].split(b'\0')]
                    # 按相同下标配对，并去掉尾部分隔符产生的空对。
                    return list(zip(keys, vals))[:-1]
                # 任一缓冲区不足时使用回填容量重取两组数据。
                elif ret == -errno.ERANGE:
                    pass
                else:
                    # 除容量不足外的失败不再重试。
                    raise make_ex(ret, "error listing application metadata")
        finally:
            # 无论哪一步退出，都归还键和值的存储。
            free(c_keys)
            free(c_vals)

    # 先判断池是否要求对齐，再按需查询对齐字节数。
    def alignment(self) -> int:
        """
        Returns pool alignment

        :returns:
            Number of alignment bytes required by the current pool, or None if
            alignment is not required.
        """
        cdef:
            int requires = 0
            uint64_t _alignment

        with nogil:
            ret = rados_ioctx_pool_requires_alignment2(self.io, &requires)
        # 不能把查询失败解释为没有对齐要求。
        if ret != 0:
            raise make_ex(ret, "error checking alignment")

        # 无对齐要求时保留 None。
        alignment = None
        # 仅对有要求的池执行第二次原生查询。
        if requires:
            with nogil:
                ret = rados_ioctx_pool_required_alignment2(self.io, &_alignment)
            # 查询成功后才能采用输出的字节数。
            if ret != 0:
                raise make_ex(ret, "error querying alignment")
            alignment = _alignment
        return alignment


# 在对象方法调用期间临时切换共享池上下文的定位键。
def set_object_locator(func):
    def retfunc(self, *args, **kwargs):
        # 只有对象显式携带定位键时才覆盖当前键。
        if self.locator_key is not None:
            # 先保存旧键，调用期间其他共用该上下文的线程也可能看到新键。
            old_locator = self.ioctx.get_locator_key()
            self.ioctx.set_locator_key(self.locator_key)
            retval = func(self, *args, **kwargs)
            # 恢复只在正常返回后执行，异常会跳过此语句。
            self.ioctx.set_locator_key(old_locator)
            return retval
        else:
            # 未指定定位键时沿用上下文当前值。
            return func(self, *args, **kwargs)
    return retfunc


# 在对象访问期间使用该对象记录的命名空间。
def set_object_namespace(func):
    def retfunc(self, *args, **kwargs):
        # 拒绝没有完成空间初始化的对象。
        if self.nspace is None:
            raise LogicError("Namespace not set properly in context")
        # 先保存旧空间，再切换供内层池操作使用。
        old_nspace = self.ioctx.get_namespace()
        self.ioctx.set_namespace(self.nspace)
        retval = func(self, *args, **kwargs)
        # 此处没有异常保护，内层抛错时不会自动恢复空间。
        self.ioctx.set_namespace(old_nspace)
        return retval
    return retfunc


# 以对象名和定位信息封装池操作，并维护独立读写位置。
class Object(object):
    """Rados object wrapper, makes the object look like a file"""
    # 构造只记录访问参数，不发起对象存在性查询。
    def __init__(self, ioctx, key, locator_key=None, nspace=None):
        # 对象名与下面的命名空间共同标识访问目标。
        self.key = key
        # 复用传入的池上下文，也共享其可变定位设置。
        self.ioctx = ioctx
        # 下一次顺序读写的字节位置从零开始。
        self.offset = 0
        # 本地状态用于阻止删除后继续使用同一包装器。
        self.state = "exists"
        # 缺省定位键表示沿用上下文的选择。
        self.locator_key = locator_key
        # 未指定空间时明确使用默认空间。
        self.nspace = "" if nspace is None else nspace

    def __str__(self):
        return "rados.Object(ioctx=%s,key=%s,nspace=%s,locator=%s)" % \
            (str(self.ioctx), self.key, "--default--"
             if self.nspace is "" else self.nspace, self.locator_key)

    # 检查本地删除标记，无法感知其他客户端删除对象。
    def require_object_exists(self):
        if self.state != "exists":
            raise ObjectStateError("The object is %s" % self.state)

    # 在对象定位设置下从当前游标读取。
    @set_object_locator
    @set_object_namespace
    def read(self, length=1024 * 1024):
        self.require_object_exists()
        ret = self.ioctx.read(self.key, length, self.offset)
        # 按实际读到的字节数推进，短读不会越过未读取的范围。
        self.offset += len(ret)
        return ret

    # 在当前字节位置执行同步局部写。
    @set_object_locator
    @set_object_namespace
    def write(self, string_to_write):
        self.require_object_exists()
        ret = self.ioctx.write(self.key, string_to_write, self.offset)
        # 写入返回零才按输入长度前移，抛错时位置保持不变。
        if ret == 0:
            self.offset += len(string_to_write)
        return ret

    # 在对象所在空间发起删除。
    @set_object_locator
    @set_object_namespace
    def remove(self):
        self.require_object_exists()
        self.ioctx.remove_object(self.key)
        # 原生删除成功后才阻止该包装器后续访问。
        self.state = "removed"

    # 查询当前对象大小和修改时间，不改变读写游标。
    @set_object_locator
    @set_object_namespace
    def stat(self) -> Tuple[int, time.struct_time]:
        self.require_object_exists()
        return self.ioctx.stat(self.key)

    # 只调整本地字节位置，不对对象发起截断或读取。
    def seek(self, position: int):
        self.require_object_exists()
        self.offset = position

    # 在对象定位范围内取指定属性的二进制值。
    @set_object_locator
    @set_object_namespace
    def get_xattr(self, xattr_name: str) -> bytes:
        self.require_object_exists()
        return self.ioctx.get_xattr(self.key, xattr_name)

    # 使用对象当前定位信息打开属性枚举。
    @set_object_locator
    @set_object_namespace
    def get_xattrs(self) -> XattrIterator:
        self.require_object_exists()
        return self.ioctx.get_xattrs(self.key)

    # 将属性名和原始字节值交给对象所在的池。
    @set_object_locator
    @set_object_namespace
    def set_xattr(self, xattr_name: str, xattr_value: bytes) -> bool:
        self.require_object_exists()
        return self.ioctx.set_xattr(self.key, xattr_name, xattr_value)

    # 从当前对象删除指定属性，不改变对象本地状态。
    @set_object_locator
    @set_object_namespace
    def rm_xattr(self, xattr_name: str) -> bool:
        self.require_object_exists()
        return self.ioctx.rm_xattr(self.key, xattr_name)

MONITOR_LEVELS = [
    "debug",
    "info",
    "warn", "warning",
    "err", "error",
    "sec",
    ]


class MonitorLog(object):
    # NOTE(sileht): Keep this class for backward compat
    # method moved to Rados.monitor_log()
    """
    For watching cluster log messages.  Instantiate an object and keep
    it around while callback is periodically called.  Construct with
    'level' to monitor 'level' messages (one of MONITOR_LEVELS).
    arg will be passed to the callback.

    callback will be called with:
        arg (given to __init__)
        line (the full line, including timestamp, who, level, msg)
        who (which entity issued the log message)
        timestamp_sec (sec of a struct timespec)
        timestamp_nsec (sec of a struct timespec)
        seq (sequence number)
        level (string representing the level of the log message)
        msg (the message itself)
    callback's return value is ignored
    """
    def __init__(self, cluster, level, callback, arg):
        self.level = level
        self.callback = callback
        self.arg = arg
        self.cluster = cluster
        self.cluster.monitor_log(level, callback, arg)

