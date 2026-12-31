# cython: language_level=3
# cython: legacy_implicit_noexcept=True

"""
This module is a thin wrapper around libcephfs.
"""

from cpython cimport PyObject, ref, exc
from libc.stdint cimport *
from libc.stdlib cimport malloc, realloc, free

from types cimport *
{{if BUILD_DOC}}
include "mock_cephfs.pxi"
cdef class Rados:
    cdef:
        rados_t cluster
{{else}}
from c_cephfs cimport *
from rados cimport Rados
{{endif}}

from collections import namedtuple, deque
from datetime import datetime
import os
import time
import stat
from typing import Any, Dict, Optional
from logging import getLogger


log = getLogger(__name__)


# 路径操作可保留末级符号链接本身，复制链接属性时需要这个标志。
AT_SYMLINK_NOFOLLOW = 0x0100
# unlinkat 删除目录时须显式指定目录语义。
AT_REMOVEDIR = 0x200
# 相对路径以客户端工作目录为基准时使用这个特殊描述符。
AT_FDCWD = -100
# 从调用标志中取出属性同步策略，默认、强制同步和尽量使用缓存互斥。
AT_STATX_SYNC_TYPE  = 0x6000
AT_STATX_SYNC_AS_STAT = 0x0000
AT_STATX_FORCE_SYNC = 0x2000
AT_STATX_DONT_SYNC = 0x4000
AT_FDCWD = -100
# 将 Python 常量保存为可在释放 GIL 后使用的 C 整数。
cdef int AT_SYMLINK_NOFOLLOW_CDEF = AT_SYMLINK_NOFOLLOW
# 基本属性掩码覆盖到块数，创建时间和版本要另行请求。
CEPH_STATX_BASIC_STATS = 0x7ff
cdef int CEPH_STATX_BASIC_STATS_CDEF = CEPH_STATX_BASIC_STATS
# statx 按位选择模式、链接数、属主、设备号和各时间字段。
CEPH_STATX_MODE = 0x1
CEPH_STATX_NLINK = 0x2
CEPH_STATX_UID = 0x4
CEPH_STATX_GID = 0x8
CEPH_STATX_RDEV = 0x10
CEPH_STATX_ATIME = 0x20
CEPH_STATX_MTIME = 0x40
CEPH_STATX_CTIME = 0x80
# inode 号标识文件，大小按字节计，块数描述占用量。
CEPH_STATX_INO = 0x100
CEPH_STATX_SIZE = 0x200
CEPH_STATX_BLOCKS = 0x400
CEPH_STATX_BTIME = 0x800
CEPH_STATX_VERSION = 0x1000

# 保持逻辑长度和打洞由不同位控制，组合是否合法由客户端判断。
FALLOC_FL_KEEP_SIZE = 0x01
FALLOC_FL_PUNCH_HOLE = 0x02
FALLOC_FL_NO_HIDE_STALE = 0x04

# setattrx 使用独立的写入掩码，只有选中的字段才应参与更新。
CEPH_SETATTR_MODE = 0x1
CEPH_SETATTR_UID = 0x2
CEPH_SETATTR_GID = 0x4
CEPH_SETATTR_MTIME = 0x8
CEPH_SETATTR_ATIME = 0x10
CEPH_SETATTR_SIZE  = 0x20
CEPH_SETATTR_CTIME = 0x40
CEPH_SETATTR_BTIME = 0x200

# 第二版快照比较用这些位指定参与差异判断的属性。
CEPH_SNAPDIFF_MODE = 0x1
CEPH_SNAPDIFF_UID = 0x2
CEPH_SNAPDIFF_GID = 0x4
CEPH_SNAPDIFF_SIZE = 0x8
CEPH_SNAPDIFF_NLINK = 0x10
CEPH_SNAPDIFF_MTIME = 0x20
CEPH_SNAPDIFF_ATIME = 0x40
CEPH_SNAPDIFF_CTIME = 0x80
CEPH_SNAPDIFF_BTIME = 0x100

# 普通目录项没有差异来源快照，使用这个哨兵填充统一结果。
CEPH_NOSNAP = -2


# XXX: DON'T FORGET to update values in src/include/cephfs/snap_types.h, if you
# make any changes below.
#
# NOTE: Regretfully re-defined here to avoid all the compiler/path black magic
# required to pass the "docs" CI job. Compiling via 'cdef extern' works locally
# but fails in the isolated ReadTheDocs build environment due to missing directory
# hierarchies.
# 快照键值操作可区分创建、排他约束、删除和更新。
cpdef enum:
    CEPH_SNAP_MD_OP_CREATE = (1 << 0)
    CEPH_SNAP_MD_OP_EXCL   = (1 << 1)
    CEPH_SNAP_MD_OP_REMOVE = (1 << 2)
    CEPH_SNAP_MD_OP_UPDATE = (1 << 3)


# XXX: errno definitions, hard-coded numbers here are errnos defined by Linux
# that are used for the Ceph on-the-wire status codes.
# 先把 Ceph 错误号转换为本机编号，再与库返回的负值或异常表匹配。
EBLOCKLISTED = ceph_to_hostos_errno(108)
EPERM = ceph_to_hostos_errno(1)
ESTALE = ceph_to_hostos_errno(116)
ENOSPC = ceph_to_hostos_errno(28)
ETIMEDOUT = ceph_to_hostos_errno(110)
EIO = ceph_to_hostos_errno(5)
ENOTCONN = ceph_to_hostos_errno(107)
EEXIST = ceph_to_hostos_errno(17)
EINTR = ceph_to_hostos_errno(4)
EINVAL = ceph_to_hostos_errno(22)
EBADF = ceph_to_hostos_errno(9)
EROFS = ceph_to_hostos_errno(30)
EAGAIN = ceph_to_hostos_errno(11)
# 非阻塞操作暂时无法完成时沿用重试错误号。
EWOULDBLOCK = EAGAIN
EACCES = ceph_to_hostos_errno(13)
ELOOP = ceph_to_hostos_errno(40)
EISDIR = ceph_to_hostos_errno(21)
ENOENT = ceph_to_hostos_errno(2)
ENOTDIR = ceph_to_hostos_errno(20)
ENAMETOOLONG = ceph_to_hostos_errno(36)
EBUSY = ceph_to_hostos_errno(16)
EDQUOT = ceph_to_hostos_errno(122)
EFBIG = ceph_to_hostos_errno(27)
ERANGE = ceph_to_hostos_errno(34)
ENXIO = ceph_to_hostos_errno(6)
ECANCELED = ceph_to_hostos_errno(125)
ENODATA = ceph_to_hostos_errno(61)
EOPNOTSUPP = ceph_to_hostos_errno(95)
EXDEV = ceph_to_hostos_errno(18)
ENOMEM = ceph_to_hostos_errno(12)
ENOTRECOVERABLE = ceph_to_hostos_errno(131)
ENOSYS = ceph_to_hostos_errno(38)
ENOTEMPTY = ceph_to_hostos_errno(39)
EDEADLK = ceph_to_hostos_errno(35)
EDEADLOCK = EDEADLK
EDOM = ceph_to_hostos_errno(33)
EMLINK = ceph_to_hostos_errno(31)
ETIME = ceph_to_hostos_errno(62)
EOLDSNAPC = ceph_to_hostos_errno(85)

# 读取时直接填充尚未交给 Python 调用者的字节对象，短读后还需调整长度。
cdef extern from "Python.h":
    # These are in cpython/string.pxd, but use "object" types instead of
    # PyObject*, which invokes assumptions in cpython that we need to
    # legitimately break to implement zero-copy string buffers in Image.read().
    # This is valid use of the Python API and documented as a special case.
    # 空源地址只预留指定长度的字节空间，交付调用者前必须填好有效部分。
    PyObject *PyBytes_FromStringAndSize(char *v, Py_ssize_t len) except NULL
    # 取得字节对象内部地址，借用期间须保留对象引用。
    char* PyBytes_AsString(PyObject *string) except NULL
    # 缩容可能替换对象地址，失败时原引用也可能已被释放。
    int _PyBytes_Resize(PyObject **string, Py_ssize_t newsize) except -1

# 异步命令完成时由原生线程带回状态、两段输出和提交时保留的结果对象。
cdef void completion_callback(int rc, const void* out, size_t outlen, const void* outs, size_t outslen, void* ud) nogil:
    # This GIL awkwardness is due to incompatible types with function pointers defined with mds_command2:
    # 操作 Python 对象前重新取得 GIL，原生线程不能直接调用 complete。
    with gil:
        try:
            # 两段缓冲区都只在回调期间借用，按各自长度复制以保留内嵌零字节。
            pyout = (<unsigned char*>out)[:outlen]
            pyouts = (<unsigned char*>outs)[:outslen]
            # 将汇总状态和输出交给等待者，连接重置等本地错误也会经此回调报告。
            (<object>ud).complete(rc, pyout, pyouts)
        # 回调线程无法把异常抛回已返回的提交栈。
        except:
            pass # we can't handle this in any useful way: e.g. which thread should get the exception?
        finally:
            # 即使 complete 抛错也要归还提交时增加的引用。
            ref.Py_DECREF(<object>ud)

# 未携带系统错误号的绑定异常使用通用失败码。
class Error(Exception):
    # 通用异常返回固定失败码，带 errno 的子类会覆盖这个方法。
    def get_error_code(self):
        return 1


# 挂载阶段不允许当前操作时，在调用原生接口前报错。
class LibCephFSStateError(Error):
    pass


# 保留正错误号和调用现场，让上层既能分类处理又能显示系统原因。
class OSError(Error):
    # 将编号放在异常参数首位，卷管理调用方据此还原负错误码。
    def __init__(self, errno, strerror):
        super(OSError, self).__init__(errno, strerror)
        self.errno = errno
        self.strerror = "%s: %s" % (strerror, os.strerror(errno))

    # 文本表示同时展示系统说明和数值编号。
    def __str__(self):
        return '{} [Errno {}]'.format(self.strerror, self.errno)

    # 调用方可直接取出本机错误号，无须解析消息。
    def get_error_code(self):
        return self.errno


# EPERM 表示操作本身不获准，与访问检查失败分开捕获。
class PermissionError(OSError):
    pass


# 路径查找缺少目标时供上层区分可忽略的并发删除。
class ObjectNotFound(OSError):
    pass


# 目标存在但没有所查扩展属性时可单独处理。
class NoData(OSError):
    pass


# 排他创建遇到现有名称时保留冲突语义。
class ObjectExists(OSError):
    pass


# 将底层读写故障与参数校验失败分开。
class IOError(OSError):
    pass


# 存储空间耗尽与用户配额超限有不同的恢复条件。
class NoSpace(OSError):
    pass


# 原生接口拒绝参数值或标志组合时使用此类型。
class InvalidValue(OSError):
    pass


# 调用者可据此识别底层未支持的操作。
class OperationNotSupported(OSError):
    pass


# 非阻塞请求需等资源可用后再尝试。
class WouldBlock(OSError):
    pass


# 属性值或名称列表超出缓冲区时可据此扩大容量。
class OutOfRange(OSError):
    pass


# 目录仍有子项时删除不能完成。
class ObjectNotEmpty(OSError):
    pass

# 路径解析要求目录却遇到其他类型时使用此异常。
class NotDirectory(OSError):
    pass

# 配额限制可能在存储池仍有余量时阻止写入。
class DiskQuotaExceeded(OSError):
    pass
# EACCES 单独表示访问权限检查未通过。
class PermissionDenied(OSError):
    pass

# 树遍历主动取消时附上操作名，区别于底层文件系统失败。
class OpCanceled(OSError):
    # 将取消的操作名写进消息，便于区分复制和删除中断。
    def __init__(self, op_name):
        '''
        op_name should be the name of (FS) operation that has been cancelled.
        '''
        # 此路径直接使用数值 125 构造异常，不经过错误映射表。
        self.errno = 125 # ECANCELED
        self.strerror = f'CephFS op {op_name} was cancelled by the user'

        super(OpCanceled, self).__init__(self.errno, self.strerror)


# 仅为可单独捕获的错误登记子类，未列出的编号仍保留在通用异常中。
cdef errno_to_exception =  {
    EPERM      : PermissionError,
    ENOENT     : ObjectNotFound,
    EIO        : IOError,
    ENOSPC     : NoSpace,
    EEXIST     : ObjectExists,
    ENODATA    : NoData,
    EINVAL     : InvalidValue,
    EOPNOTSUPP : OperationNotSupported,
    ERANGE     : OutOfRange,
    EWOULDBLOCK: WouldBlock,
    ENOTEMPTY  : ObjectNotEmpty,
    ENOTDIR    : NotDirectory,
    EDQUOT     : DiskQuotaExceeded,
    EACCES     : PermissionDenied,
}


# 把库的返回码和当前操作说明组合成供调用点抛出的异常。
cdef make_ex(ret, msg):
    """
    Translate a libcephfs return code into an exception.

    :param ret: the return code
    :type ret: int
    :param msg: the error message to use
    :type msg: str
    :returns: a subclass of :class:`Error`
    """
    # 同时接受负返回值和绑定层主动传入的正错误号。
    ret = abs(ret)
    # 命中映射时保留具体子类，便于上层按错误恢复。
    if ret in errno_to_exception:
        return errno_to_exception[ret](ret, msg)
    else:
        # 未登记的错误也保留原编号。
        return OSError(ret, msg)


# 目录项保存 inode、目录位置、记录长度、类型、字节名称和来源快照号。
class DirEntry(namedtuple('DirEntry',
               ['d_ino', 'd_off', 'd_reclen', 'd_type', 'd_name', 'd_snapid'])):
    DT_DIR = 0x4
    DT_REG = 0x8
    DT_LNK = 0xA
    # 树遍历只对目录类型继续下钻。
    def is_dir(self):
        return self.d_type == self.DT_DIR

    # 复制符号链接时要读取链接文本，不能沿目标遍历。
    def is_symbol_file(self):
        return self.d_type == self.DT_LNK

    # 仅识别普通文件，树复制循环本身没有用这个判断过滤特殊文件。
    def is_file(self):
        return self.d_type == self.DT_REG

# 路径和描述符查询按同一字段顺序返回传统 stat 结果。
StatResult = namedtuple('StatResult',
                        ["st_dev", "st_ino", "st_mode", "st_nlink", "st_uid",
                         "st_gid", "st_rdev", "st_size", "st_blksize",
                         "st_blocks", "st_atime", "st_mtime", "st_ctime"])

# 目录流把客户端引用和可移动的原生游标绑定在一起。
cdef class DirResult(object):
    # 持有创建目录流的实例，显式卸载仍会使后续操作失去前提。
    cdef LibCephFS lib
    # 空指针表示尚未打开或已成功关闭。
    cdef ceph_dir_result* handle

# Bug in older Cython instances prevents this from being a static method.
#    @staticmethod
#    cdef create(LibCephFS lib, ceph_dir_result* handle):
#        d = DirResult()
#        d.lib = lib
#        d.handle = handle
#        return d

    # 对未显式关闭的目录流尝试收尾。
    def __dealloc__(self):
        self.close()

    # 进入上下文时从目录开头开始读取。
    def __enter__(self):
        # 已关闭的流不能交给原生回卷接口。
        if not self.handle:
            raise make_ex(EBADF, "dir is not open")
        # 目录流存在也必须确认所属客户端仍挂载。
        self.lib.require_state("mounted")
        with nogil:
            # 重置的是原游标，之前读取的位置不会保留。
            ceph_rewinddir(self.lib.cluster, self.handle)
        return self

    # 离开上下文时关闭目录并让调用方异常继续传播。
    def __exit__(self, type_, value, traceback):
        self.close()
        return False

    # 从当前游标读取一项并复制成独立的 Python 结果。
    def readdir(self):
        cdef dirent *dirent

        # 此处只检查挂载阶段，调用方还需保持目录流打开。
        self.lib.require_state("mounted")

        with nogil:
            # 等待目录数据时释放 GIL，同一游标的使用顺序仍由调用方协调。
            dirent = ceph_readdir(self.lib.cluster, self.handle)
        # 空指针统一返回 None，这条路径没有另查 errno。
        if not dirent:
            return None

        # 在下一次读取复用目录项存储前取出各字段。
        return DirEntry(d_ino=dirent.d_ino,
                        d_off=DIRENT_D_OFF(dirent),
                        d_reclen=dirent.d_reclen,
                        d_type=dirent.d_type,
                        d_name=dirent.d_name,
                        d_snapid=CEPH_NOSNAP)

    # 仅对仍持有的目录句柄执行关闭。
    def close(self):
        if self.handle:
            # 关闭仍依赖原挂载，因此遍历应在卸载前结束。
            self.lib.require_state("mounted")
            with nogil:
                ret = ceph_closedir(self.lib.cluster, self.handle)
            # 失败直接抛出，只有成功路径才清空指针。
            if ret < 0:
                raise make_ex(ret, "closedir failed")
            self.handle = NULL

    # 将已打开的目录流重置到起点。
    def rewinddir(self):
        if not self.handle:
            raise make_ex(EBADF, "dir is not open")
        self.lib.require_state("mounted")
        with nogil:
            ceph_rewinddir(self.lib.cluster, self.handle)

    # 取得可交还给 seekdir 的目录位置标记。
    def telldir(self):
        if not self.handle:
            raise make_ex(EBADF, "dir is not open")
        self.lib.require_state("mounted")
        with nogil:
            ret = ceph_telldir(self.lib.cluster, self.handle)
        # 负值表示取位置失败，不能作为下次定位参数。
        if ret < 0:
            raise make_ex(ret, "telldir failed")
        return ret

    # 按此前保存的目录位置恢复读取，位置不代表文件字节数。
    def seekdir(self, offset):
        if not self.handle:
            raise make_ex(EBADF, "dir is not open")
        # 位置先校验为整数再转入有符号 64 位参数。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        self.lib.require_state("mounted")
        cdef int64_t _offset = offset
        with nogil:
            ceph_seekdir(self.lib.cluster, self.handle, _offset)

# 第一版差异流把原生上下文直接嵌在 Python 对象里。
cdef class SnapDiffHandle(object):
    # 保存所属实例以检查读取和关闭时的挂载状态。
    cdef LibCephFS lib
    # 打开、读取和关闭都传这个结构体的地址。
    cdef ceph_snapdiff_info handle
    # 只有打开成功后才承担关闭责任。
    cdef int opened

    # 先标记未打开，构造中途失败时析构可跳过关闭。
    def __cinit__(self, _lib):
        self.opened = 0
        self.lib = _lib

    # 回收仍打开的快照比较上下文。
    def __dealloc__(self):
        self.close()

    # 读取下一条带来源快照号的差异记录。
    def readdir(self):
        self.lib.require_state("mounted")

        cdef:
            ceph_snapdiff_entry_t difent
        with nogil:
            # 让库推进比较游标并填充本轮的输出结构。
            ret = ceph_readdir_snapdiff(&self.handle, &difent)
        # 负值表示比较失败，不能把未填充的记录交给调用者。
        if ret < 0:
            raise make_ex(ret, "ceph_readdir_snapdiff failed, ret {}"
                .format(ret))
        # 零表示差异已读完。
        if ret == 0:
            return None

        # 正返回值才携带有效目录项，快照号取自本轮比较结果。
        return DirEntry(d_ino=difent.dir_entry.d_ino,
                        d_off=DIRENT_D_OFF(&difent.dir_entry),
                        d_reclen=difent.dir_entry.d_reclen,
                        d_type=difent.dir_entry.d_type,
                        d_name=difent.dir_entry.d_name,
                        d_snapid=difent.snapid)

    # 按打开标记避免重复关闭内嵌上下文。
    def close(self):
        if (not self.opened):
            return
        self.lib.require_state("mounted")
        with nogil:
            ret = ceph_close_snapdiff(&self.handle)
        # 先撤销关闭责任再报告错误，析构不会重试。
        self.opened = 0
        if ret < 0:
            raise make_ex(ret, "closesnapdiff failed")

# 第二版差异流保存由库创建的上下文指针。
cdef class SnapDiffHandle2(object):
    # 通过原实例核对差异流的挂载前提。
    cdef LibCephFS lib
    # 原生指针由第二版关闭接口回收。
    cdef ceph_snapdiff_info2 *handle
    # 打开标记决定析构时是否应交还指针。
    cdef int opened

    # 初始化为空，打开失败时不触碰未取得的资源。
    def __cinit__(self, _lib):
        self.opened = 0
        self.lib = _lib
        self.handle = NULL

    # 回收尚未关闭的第二版差异流。
    def __dealloc__(self):
        self.close()

    # 读取按打开时属性掩码筛选的下一项。
    def readdir(self):
        self.lib.require_state("mounted")

        cdef:
            ceph_snapdiff_entry_t difent
        with nogil:
            # 直接传入库分配的指针，输出仍写入本地记录。
            ret = ceph_readdir_snapdiff2(self.handle, &difent)
        # 先区分原生错误，再检查是否到达末尾。
        if ret < 0:
            raise make_ex(ret, "ceph_readdir_snapdiff2 failed, ret {}"
                .format(ret))
        # 无更多差异时以 None 结束遍历。
        if ret == 0:
            return None

        # 将差异来源与名称一起带回，调用方可据此选择快照。
        return DirEntry(d_ino=difent.dir_entry.d_ino,
                        d_off=DIRENT_D_OFF(&difent.dir_entry),
                        d_reclen=difent.dir_entry.d_reclen,
                        d_type=difent.dir_entry.d_type,
                        d_name=difent.dir_entry.d_name,
                        d_snapid=difent.snapid)

    # 只归还成功打开过的比较上下文。
    def close(self):
        if (not self.opened):
            return
        self.lib.require_state("mounted")
        with nogil:
            ret = ceph_close_snapdiff2(self.handle)
        # 即使关闭报错也撤销标记并丢弃指针，避免重复交还。
        self.opened = 0
        self.handle = NULL
        if ret < 0:
            raise make_ex(ret, "closesnapdiff2 failed")



# 在进入 C 接口前统一文本和字节输入，错误消息保留参数名。
def cstr(val, name, encoding="utf-8", opt=False) -> bytes:
    """
    Create a byte string from a Python string

    :param basestring val: Python string
    :param str name: Name of the string parameter, for exceptions
    :param str encoding: Encoding to use
    :param bool opt: If True, None is allowed
    :raises: :class:`InvalidArgument`
    """
    # 只有显式允许省略的参数才把 None 留给空指针转换。
    if opt and val is None:
        return None
    # 已编码的路径逐字节透传，避免重新解释非文本名称。
    if isinstance(val, bytes):
        return val
    else:
        try:
            # 其余对象须能按指定编码产生字节串。
            v = val.encode(encoding)
        except:
            raise TypeError('%s must be encodeable as a bytearray' % name)
        assert isinstance(v, bytes)
        return v

# 逐个保留参数边界，实际调用 cstr 时使用其默认编码。
def cstr_list(list_str, name, encoding="utf-8"):
    return [cstr(s, name) for s in list_str]


# 将库返回的可空文本转换为 Python 字符串。
def decode_cstr(val, encoding="utf-8") -> Optional[str]:
    """
    Decode a byte string into a Python string.

    :param bytes val: byte string
    """
    # 空指针对应的缺失值与空字符串有别。
    if val is None:
        return None

    return val.decode(encoding)

# 将秒数拆为整数秒和剩余微秒，供 utimes 系列使用。
cdef timeval to_timeval(t):
    """
    return timeval equivalent from time
    """
    tt = int(t)
    cdef timeval buf = timeval(tt, (t - tt) * 1000000)
    return buf

# 纳秒接口把小数秒按十亿倍换算到第二个字段。
cdef timespec to_timespec(t):
    """
    return timespec equivalent from time
    """
    tt = int(t)
    cdef timespec buf = timespec(tt, (t - tt) * 1000000000)
    return buf

# 允许可选字符串返回合法空指针，其余指针借用输入对象的存储。
cdef char* opt_str(s) except? NULL:
    if s is None:
        return NULL
    return s


# 只分配指针表，调用方须同时保留原字节串列表。
cdef char ** to_bytes_array(list_bytes):
    cdef char **ret = <char **>malloc(len(list_bytes) * sizeof(char *))
    # 分配失败时不能继续填表。
    if ret == NULL:
        raise MemoryError("malloc failed")
    # 按输入顺序借用每段地址，参数数量另传给库。
    for i in range(len(list_bytes)):
        ret[i] = <char *>list_bytes[i]
    return ret


# 扩容失败时抛出内存异常，让外层仍能释放原缓冲区。
cdef void* realloc_chk(void* ptr, size_t size) except NULL:
    cdef void *ret = realloc(ptr, size)
    if ret == NULL:
        raise MemoryError("realloc failed")
    return ret


# 把分散缓冲区描述为一组地址和字节长度，不复制内容。
cdef iovec * to_iovec(buffers) except NULL:
    cdef iovec *iov = <iovec *>malloc(len(buffers) * sizeof(iovec))
    cdef char *s = NULL
    # 描述符数组分配失败时终止向量请求。
    if iov == NULL:
        raise MemoryError("malloc failed")
    # 每段长度独立记录，调用期间原列表元素必须保持有效。
    for i in xrange(len(buffers)):
        s = <char*>buffers[i]
        iov[i] = [<void*>s, len(buffers[i])]
    return iov


# 一个实例管理一个 libcephfs 挂载上下文及其 Python 可见阶段。
cdef class LibCephFS(object):
    """libcephfs python wrapper"""

    # 仅记录绑定层已完成的阶段，释放 GIL 后不能靠它排斥并发卸载。
    cdef public object state
    # 创建接口回填该指针，后续配置、挂载和文件操作共享它。
    cdef ceph_mount_info *cluster

    # 按各入口给出的允许阶段拒绝过早或过晚的调用。
    def require_state(self, *args):
        if self.state in args:
            return
        raise LibCephFSStateError("You cannot perform that operation on a "
                                  "CephFS object in state %s." % (self.state))

    # 构造时选择复用 RADOS 配置或独立创建客户端上下文。
    def __cinit__(self, conf=None, conffile=None, auth_id=None, rados_inst=None):
        """Create a libcephfs wrapper

        :param conf dict opt: settings overriding the default ones and conffile
        :param conffile str opt: the path to ceph.conf to override the default settings
        :auth_id str opt: the id used to authenticate the client entity
        :rados_inst Rados opt: a rados.Rados instance
        """
        # 先设未初始化，避免构造失败时误入已挂载的清理路径。
        self.state = "uninitialized"
        if rados_inst is not None:
            # 复用已有上下文时不能同时指定另一套身份和配置。
            if auth_id is not None or conffile is not None or conf is not None:
                raise make_ex(EINVAL,
                              "May not pass RADOS instance as well as other configuration")

            # 通过传入实例取得原生集群句柄。
            self.create_with_rados(rados_inst)
        else:
            # 独立创建时按文件和显式配置依次设置选项。
            self.create(conf, conffile, auth_id)

    # 由已有 RADOS 句柄建立独立的 CephFS 挂载句柄。
    def create_with_rados(self, Rados rados_inst):
        cdef int ret
        with nogil:
            # 库从集群取得配置上下文，尚未选择文件系统。
            ret = ceph_create_from_rados(&self.cluster, rados_inst.cluster)
        # 创建失败不会进入可配置阶段。
        if ret != 0:
            raise Error(f"libcephfs_initialize failed with error code: {ret}")
        self.state = "configuring"

    # 这两个整数哨兵在 create 内还有前置字符串校验。
    NO_CONF_FILE = -1
    "special value that indicates no conffile should be read when creating a mount handle"
    DEFAULT_CONF_FILES = -2
    "special value that indicates the default conffiles should be read when creating a mount handle"

    # 为可选认证身份创建挂载上下文并应用配置。
    def create(self, conf=None, conffile=NO_CONF_FILE, auth_id=None):
        """
        Create a mount handle for interacting with Ceph.  All libcephfs
        functions operate on a mount info handle.
        
        :param conf dict opt: settings overriding the default ones and conffile
        :param conffile Union[int,str], optional: the path to ceph.conf to override the default settings
        :auth_id str opt: the id used to authenticate the client entity
        """
        # 显式覆盖项需要键值映射。
        if conf is not None and not isinstance(conf, dict):
            raise TypeError("conf must be dict or None")
        # 这里先尝试编码，整数哨兵可能在后面的分支之前就触发类型错误。
        cstr(conffile, 'configfile', opt=True)
        auth_id = cstr(auth_id, 'auth_id', opt=True)

        cdef:
            # 省略身份时用空指针交由库选择默认值。
            char* _auth_id = opt_str(auth_id)
            int ret

        with nogil:
            # 在读取配置前先取得配置所属的挂载句柄。
            ret = ceph_create(&self.cluster, <const char*>_auth_id)
        if ret != 0:
            raise Error(f"libcephfs_initialize failed with error code: {ret}")

        # 后续读取配置即使失败，创建阶段也已完成。
        self.state = "configuring"
        # 省略配置文件时跳过读取。
        if conffile in (self.NO_CONF_FILE, None):
            pass
        # 空字符串请求库按默认位置查找配置。
        elif conffile in (self.DEFAULT_CONF_FILES, ''):
            self.conf_read_file(None)
        else:
            # 指定路径时只把该参数交给配置读取入口。
            self.conf_read_file(conffile)
        if conf is not None:
            # 最后逐项覆盖文件值，中途失败不会撤销前面已设置的项。
            for key, value in conf.items():
                self.conf_set(key, value)

    # 返回当前挂载文件系统的编号，区别于客户端实例编号。
    def get_fscid(self):
        """
        Return the file system id for this fs client.
        """
        self.require_state("mounted")
        with nogil:
            ret = ceph_get_fs_cid(self.cluster)
        # 负值不能作为文件系统编号返回。
        if ret < 0:
            raise make_ex(ret, "error fetching fscid")
        return ret

    # 查询当前客户端地址并把库分配的文本转为 Python 字符串。
    def get_addrs(self):
        """
        Get associated client addresses with this RADOS session.
        """
        self.require_state("mounted")

        cdef:
            char* addrs = NULL

        try:

            with nogil:
                # 由库回填地址缓冲区，非零状态先转成异常。
                ret = ceph_getaddrs(self.cluster, &addrs)
            if ret:
                raise make_ex(ret, "error calling getaddrs")

            return decode_cstr(addrs)
        finally:
            # 解码失败也要用库配套的释放函数归还缓冲区。
            ceph_buffer_free(addrs)


    # 读取配置文件，空指针让库选择默认搜索路径。
    def conf_read_file(self, conffile=None):
        """
        Load the ceph configuration from the specified config file.
         
        :param conffile str opt: the path to ceph.conf to override the default settings
        """
        conffile = cstr(conffile, 'conffile', opt=True)
        cdef:
            char *_conffile = opt_str(conffile)
        with nogil:
            # 路径字节串在整个原生调用期间保持存活。
            ret = ceph_conf_read_file(self.cluster, <const char*>_conffile)
        if ret != 0:
            raise make_ex(ret, "error calling conf_read_file")

    # 在初始化之前把命令行选项合并到客户端配置。
    def conf_parse_argv(self, argv):
        """
        Parse the command line arguments and load the configuration parameters.
        
        :param argv: the argument list
        """
        self.require_state("configuring")
        # 保留编码后的列表，为原生参数表提供稳定的字符串地址。
        cargv = cstr_list(argv, 'argv')
        cdef:
            int _argc = len(argv)
            char **_argv = to_bytes_array(cargv)

        try:
            with nogil:
                # 显式传入参数个数，指针数组没有额外的结束项。
                ret = ceph_conf_parse_argv(self.cluster, _argc,
                                           <const char **>_argv)
            if ret != 0:
                raise make_ex(ret, "error calling conf_parse_argv")
        finally:
            # 无论解析是否成功都只释放指针表。
            free(_argv)

    # 终止已初始化或已挂载的客户端，重复调用会跳过。
    def shutdown(self):
        """
        Unmount and destroy the ceph mount handle.
        """
        # 仅处于 configuring 的实例不会进入这个清理分支。
        if self.state in ["initialized", "mounted"]:
            with nogil:
                # 原生句柄销毁后才将绑定状态切到终态。
                ceph_shutdown(self.cluster)
            self.state = "shutdown"

    # 挂载成功后才将实例交给上下文主体。
    def __enter__(self):
        self.mount()
        return self

    # 即便主体抛错也关闭客户端，并保留原异常传播。
    def __exit__(self, type_, value, traceback):
        self.shutdown()
        return False

    # 析构沿用显式关闭的阶段判断。
    def __dealloc__(self):
        self.shutdown()

    # 查询链接库版本，无须挂载文件系统。
    def version(self):
        """
        Get the version number of the ``libcephfs`` C library.

        :returns: a tuple of ``(major, minor, extra)`` components of the
                  libcephfs version
        """
        cdef:
            int major = 0
            int minor = 0
            int extra = 0
        with nogil:
            ceph_version(&major, &minor, &extra)
        return (major, minor, extra)

    # 按名称读取配置，区分未知选项和输出容量不足。
    def conf_get(self, option):
        """
        Gets the configuration value as a string.
        
        :param option: the config option to get
        """
        self.require_state("configuring", "initialized", "mounted")

        option = cstr(option, 'option')
        cdef:
            char *_option = option
            # 先尝试二十字节，后续按库的长度错误扩容。
            size_t length = 20
            char *ret_buf = NULL

        try:
            # 每轮重新分配后重查同一选项，直到取到完整值或遇到其他错误。
            while True:
                ret_buf = <char *>realloc_chk(ret_buf, length)
                with nogil:
                    ret = ceph_conf_get(self.cluster, _option, ret_buf, length)
                # 成功时先解码，再由 finally 回收原始内存。
                if ret == 0:
                    return decode_cstr(ret_buf)
                # 只有容量不足才将字节数翻倍重试。
                elif ret == -ENAMETOOLONG:
                    length = length * 2
                # 未知选项以 None 表示，其他错误继续抛出。
                elif ret == -ENOENT:
                    return None
                else:
                    raise make_ex(ret, "error calling conf_get")
        finally:
            # 所有返回和异常分支都经过这次释放。
            free(ret_buf)

    # 在有效上下文中提交一对文本配置，是否可变由库判断。
    def conf_set(self, option, val):
        """
        Sets a configuration value from a string.
        
        :param option: the configuration option to set
        :param value: the value of the configuration option to set
        """
        self.require_state("configuring", "initialized", "mounted")

        option = cstr(option, 'option')
        val = cstr(val, 'val')
        cdef:
            char *_option = option
            char *_val = val

        with nogil:
            # 交给配置层校验名称和值，非零返回码保留在异常中。
            ret = ceph_conf_set(self.cluster, _option, _val)
        if ret != 0:
            raise make_ex(ret, "error calling conf_set")

    # 在挂载前按秒设置超时。
    def set_mount_timeout(self, timeout):
        """
        Set mount timeout

        :param timeout: mount timeout
        """
        self.require_state("configuring", "initialized")
        if not isinstance(timeout, int):
            raise TypeError('timeout must be an integer')
        # 转换为无符号秒数前先拒绝负值。
        if timeout < 0:
            raise make_ex(EINVAL, 'timeout must be greater than or equal to 0')
        cdef:
            uint32_t _timeout = timeout
        with nogil:
            # 原生调用失败时不改变绑定阶段。
            ret = ceph_set_mount_timeout(self.cluster, _timeout)
        if ret != 0:
            raise make_ex(ret, "error setting mount timeout")

    # 初始化客户端资源，成功后才允许选择文件系统。
    def init(self):
        """
        Initialize the filesystem client (but do not mount the filesystem yet)
        """
        self.require_state("configuring")
        with nogil:
            # 初始化期间释放 GIL，调用返回后检查原生状态码。
            ret = ceph_init(self.cluster)
        if ret != 0:
            raise make_ex(ret, "error calling ceph_init")
        # 此时还不能进行依赖挂载的文件操作。
        self.state = "initialized"

    # 按需初始化，再选择文件系统和本次挂载的根目录。
    def mount(self, mount_root=None, filesystem_name=None):
        """
        Perform a mount using the path for the root of the mount.
        """
        # 直接从配置阶段挂载时补做初始化。
        if self.state == "configuring":
            self.init()
        # 已挂载或已关闭的实例不能再次进入本次挂载。
        self.require_state("initialized")

        # Configure which filesystem to mount if one was specified
        # 未指定名称时用空字节串跳过显式选择。
        if filesystem_name is None:
            filesystem_name = b""
        else:
            filesystem_name = cstr(filesystem_name, 'filesystem_name')
        cdef:
            char *_filesystem_name = filesystem_name
        # 仅非空名称触发选择，失败时不继续解析挂载根。
        if filesystem_name:
            with nogil:
                # 将名称存到挂载上下文，真正连接所选文件系统要等后面的挂载调用。
                ret = ceph_select_filesystem(self.cluster,
                        _filesystem_name)
            if ret != 0:
                raise make_ex(ret, "error calling ceph_select_filesystem")

        # Prepare mount_root argument, default to "/"
        # 默认从根目录挂载，显式根路径直接用于构造 C 指针。
        root = b"/" if mount_root is None else mount_root
        cdef:
            char *_mount_root = root

        with nogil:
            # 挂载调用完成前不开放依赖 mounted 的 Python 接口。
            ret = ceph_mount(self.cluster, _mount_root)
        # Client 挂载失败时原生上下文会清理客户端，绑定状态仍停留在 initialized。
        if ret != 0:
            raise make_ex(ret, "error calling ceph_mount")
        # 只有库确认挂载成功，目录和文件入口的阶段检查才会通过。
        self.state = "mounted"

    # 正常卸载后保留再次进入挂载流程的绑定状态。
    def unmount(self):
        """
        Unmount a mount handle.
        """
        self.require_state("mounted")
        with nogil:
            # 正常卸载会清理原生客户端，后续挂载可在库内重新初始化。
            ret = ceph_unmount(self.cluster)
        if ret != 0:
            raise make_ex(ret, "error calling ceph_unmount")
        self.state = "initialized"

    # 主动中止连接，使用与正常卸载不同的原生入口。
    def abort_conn(self):
        """
        Abort mds connections.
        """
        self.require_state("mounted")
        with nogil:
            # 只有中止成功才让绑定回到 initialized。
            ret = ceph_abort_conn(self.cluster)
        if ret != 0:
            raise make_ex(ret, "error calling ceph_abort_conn")
        self.state = "initialized"

    # 读取当前客户端实例编号，供调用方标识本次连接。
    def get_instance_id(self):
        """
        Get a global id for current instance
        """
        # 客户端完成初始化即可查询，不要求已解析挂载根。
        self.require_state("initialized", "mounted")
        with nogil:
            # 库在原生客户端未初始化时返回零，绑定直接透传。
            ret = ceph_get_instance_id(self.cluster)
        return ret;

    # 按挂载内路径查询文件系统容量和文件计数。
    def statfs(self, path):
        """
        Perform a statfs on the ceph file system.  This call fills in file system wide statistics
        into the passed in buffer.
        
        :param path: any path within the mounted filesystem
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        cdef:
            char* _path = path
            statvfs statbuf

        with nogil:
            # 库成功填充 statvfs 后才可读取统计字段。
            ret = ceph_statfs(self.cluster, _path, &statbuf)
        if ret < 0:
            raise make_ex(ret, "statfs failed: %s" % path)
        # 块数和块大小分别返回，空闲量与调用者可用量也分开保留。
        return {'f_bsize': statbuf.f_bsize,
                'f_frsize': statbuf.f_frsize,
                'f_blocks': statbuf.f_blocks,
                'f_bfree': statbuf.f_bfree,
                'f_bavail': statbuf.f_bavail,
                'f_files': statbuf.f_files,
                'f_ffree': statbuf.f_ffree,
                'f_favail': statbuf.f_favail,
                'f_fsid': statbuf.f_fsid,
                'f_flag': statbuf.f_flag,
                'f_namemax': statbuf.f_namemax}

    # 发起整个客户端的文件系统同步。
    def sync_fs(self):
        """
        Synchronize all filesystem data to persistent media
        """
        self.require_state("mounted")
        with nogil:
            # 等待库返回同步状态，负值向调用者报告失败。
            ret = ceph_sync_fs(self.cluster)
        if ret < 0:
            raise make_ex(ret, "sync_fs failed")

    # 对打开文件建立同步点，零还要求同步相关元数据。
    def fsync(self, int fd, int syncdataonly):
        """
        Synchronize an open file to persistent media.
        
        :param fd: the file descriptor of the file to sync.
        :param syncdataonly: a boolean whether to synchronize metadata and data (0)
                             or just data (1).
        """
        self.require_state("mounted")
        # 释放 GIL 让其他 Python 线程运行，描述符查找由 Client 在内部锁下完成。
        with nogil:
            # ObjecterWriteback 把缓存写交给 Objecter，Finisher 取回 client_lock 后执行提交回调。
            # 启用对象缓存时 Client 放锁等待回写通知，否则等文件的缓冲写引用归还。
            # syncdataonly 为零时还要等未确认安全的元数据请求，数据同步成功后再等本轮能力刷新确认。
            ret = ceph_fsync(self.cluster, fd, syncdataonly)
        # 本次回写成功后仍可能取出文件句柄记录的后台错误。
        if ret < 0:
            # 若 _fsync 失败，Client 返回该错误并清掉句柄上已记录的异步错误。
            raise make_ex(ret, "fsync failed")

    # 按描述符切换延迟一致性模式，由应用安排传播和重新同步。
    def lazyio(self, fd, enable):
        """
        Enable/disable lazyio for the file.

        :param fd: the file descriptor of the file for which to enable lazio.
        :param enable: a boolean to enable lazyio or disable lazyio.
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 开关以整数传给原生接口，绑定未限定为零或一。
        if not isinstance(enable, int):
            raise TypeError('enable must be an int')

        cdef:
            int _fd = fd
            int _enable = enable

        with nogil:
            # 由客户端查找文件句柄并切换模式，负值表示切换失败。
            ret = ceph_lazyio(self.cluster, _fd, _enable)
        if ret < 0:
            raise make_ex(ret, "lazyio failed")

    # 将延迟写入传播出去，调用方仍需协调其他读者何时刷新。
    def lazyio_propagate(self, fd, offset, count):
        """
        Flushes the write buffer for the file thereby propogating the buffered write to the file.

        :param fd: the file descriptor of the file to sync.
        :param offset: the byte range starting.
        :param count: the number of bytes starting from offset.
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 起点使用有符号字节偏移，长度转为无符号字节数。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        if not isinstance(count, int):
            raise TypeError('count must be an int')

        cdef:
            int _fd = fd
            int64_t _offset = offset
            size_t _count = count

        with nogil:
            # 当前 Client 对整个文件调用数据同步，没有按传入区间裁剪。
            ret = ceph_lazyio_propagate(self.cluster, _fd, _offset, _count)
        # 这里只能报告库返回的错误，当前传播实现没有转交内部 _fsync 的返回码。
        if ret < 0:
            raise make_ex(ret, "lazyio_propagate failed")

    # 传播本地写入后尝试释放缓存，让后续读取能重新取数。
    def lazyio_synchronize(self, fd, offset, count):
        """
        Flushes the write buffer for the file and invalidate the read cache. This allows a
        subsequent read operation to read and cache data directly from the file and hence
        everyone's propagated writes would be visible.

        :param fd: the file descriptor of the file to sync.
        :param offset: the byte range starting.
        :param count: the number of bytes starting from offset.
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 两个范围参数均需整数，实际同步粒度取决于客户端实现。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        if not isinstance(count, int):
            raise TypeError('count must be an int')

        cdef:
            int _fd = fd
            int64_t _offset = offset
            size_t _count = count

        with nogil:
            # 当前 Client 同步整个文件的数据，释放缓存成功时再查询文件大小。
            ret = ceph_lazyio_synchronize(self.cluster, _fd, _offset, _count)
        # 句柄或属性查询错误可传回此处，内部 _fsync 的结果未单独检查。
        if ret < 0:
            raise make_ex(ret, "lazyio_synchronize failed")

    # 对文件字节区间请求空间操作，模式决定是否打洞和保留长度。
    def fallocate(self, fd, offset, length, mode=0):
        """
        Preallocate or release disk space for the file for the byte range.

        :param fd: the file descriptor of the file to fallocate.
        :param mode: the flags determines the operation to be performed on the given
                     range. default operation (0) is to return -EOPNOTSUPP since
                     cephfs does not allocate disk blocks to provide write guarantees.
                     if the FALLOC_FL_KEEP_SIZE flag is specified in the mode,
                     the file size will not be changed.  if the FALLOC_FL_PUNCH_HOLE
                     flag is specified in the mode, the operation is deallocate
                     space and zero the byte range.
        :param offset: the byte range starting.
        :param length: the length of the range.
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 模式是位组合，整数校验并不保证底层支持该组合。
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        # 起点和长度都按有符号 64 位字节数传递。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        if not isinstance(length, int):
            raise TypeError('length must be an int')

        cdef:
            int _fd = fd
            int _mode = mode
            int64_t _offset = offset
            int64_t _length = length

        with nogil:
            # 原生接口要求模式在范围之前，绑定在这里调整参数顺序。
            ret = ceph_fallocate(self.cluster, _fd, _mode, _offset, _length)
        # 不支持的分配请求直接报错，不模拟写零。
        if ret < 0:
            raise make_ex(ret, "fallocate failed")

    # 取回此挂载上下文的工作目录字节串。
    def getcwd(self) -> bytes:
        """
        Get the current working directory.
        
        :returns: the path to the current working directory
        """
        self.require_state("mounted")
        with nogil:
            ret = ceph_getcwd(self.cluster)
        return ret

    # 修改客户端解析后续相对路径的起点。
    def chdir(self, path):
        """
        Change the current working directory.
        
        :param path: the path to the working directory to change into.
        """
        self.require_state("mounted")

        path = cstr(path, 'path')
        cdef char* _path = path
        with nogil:
            # 由库解析目录并检查访问条件，失败向上传递。
            ret = ceph_chdir(self.cluster, _path)
        if ret < 0:
            raise make_ex(ret, "chdir failed")

    # 按路径建立可跨多次读取使用的目录游标。
    def opendir(self, path) -> DirResult:
        """
        Open the given directory.
        
        :param path: the path name of the directory to open.  Must be either an absolute path
                     or a path relative to the current working directory.
        :returns: the open directory stream handle
        """
        self.require_state("mounted")

        path = cstr(path, 'path')
        cdef:
            char* _path = path
            ceph_dir_result* handle
        with nogil:
            # 原生接口通过输出参数交回目录流。
            ret = ceph_opendir(self.cluster, _path, &handle);
        # 打开失败不能使用输出指针。
        if ret < 0:
            raise make_ex(ret, "opendir failed at {}".format(path.decode('utf-8')))
        # 将流和创建它的客户端一起移交给 DirResult。
        d = DirResult()
        d.lib = self
        d.handle = handle
        return d

    # 从已有目录描述符取得目录流，成功后由关闭目录流的路径一并关闭描述符。
    def fdopendir(self, dirfd):
        self.require_state("mounted")

        cdef:
            int dirfd_ = dirfd
            ceph_dir_result* handle

        with nogil:
            # Client 先查找对应 inode，并按权限检查设置验证读访问。
            ret = ceph_fdopendir(self.cluster, dirfd_, &handle)
        # 失败时没有可交给 DirResult 的有效流。
        if ret < 0:
            raise make_ex(ret, f'error in fdopendir when it was called for fd "{dirfd_}"')

        # 让包装对象负责后续游标操作和关闭。
        d = DirResult()
        d.lib = self
        d.handle = handle
        return d

    # 通过目录流所属客户端推进游标，末尾返回 None。
    def readdir(self, DirResult handle) -> Optional[DirEntry]:
        """
        Get the next entry in an open directory.
        
        :param handle: the open directory stream handle
        :returns: the next directory entry or None if at the end of the
                       directory (or the directory is empty.  This pointer
                       should not be freed by the caller, and is only safe to
                       access between return and the next call to readdir or
                       closedir.
        """
        self.require_state("mounted")

        return handle.readdir()

    # 委托目录流关闭并清除其原生句柄。
    def closedir(self, DirResult handle):
        """
        Close the open directory.
        
        :param handle: the open directory stream handle
        """
        self.require_state("mounted")

        return handle.close()

    # 在同一快照根下比较两个版本的指定子目录。
    def opensnapdiff(self, root_path, rel_path, snap1name, snap2name) -> SnapDiffHandle:
        """
        Open the given directory.

        :param path: the path name of the directory to open.  Must be either an absolute path
                     or a path relative to the current working directory.
        :returns: the open directory stream handle
        """
        self.require_state("mounted")

        # 包装对象先保持未打开，参数转换失败时无需关闭。
        h = SnapDiffHandle(self)
        # 分开保存根、相对子路径和两个快照名，确保调用期间指针有效。
        root = cstr(root_path, 'root')
        relp = cstr(rel_path, 'relp')
        snap1 = cstr(snap1name, 'snap1')
        snap2 = cstr(snap2name, 'snap2')
        cdef:
            char* _root = root
            char* _relp = relp
            char* _snap1 = snap1
            char* _snap2 = snap2
        with nogil:
            # 原生接口就地初始化第一版比较结构。
            ret = ceph_open_snapdiff(self.cluster, _root, _relp, _snap1, _snap2, &h.handle);
        # 打开错误附带两端快照名，跳过打开标记。
        if ret < 0:
            raise make_ex(ret, "open_snapdiff failed for {} vs. {}"
                .format(snap1.decode('utf-8'), snap2.decode('utf-8')))
        # 从此由句柄负责关闭已初始化的差异流。
        h.opened = 1
        return h

    # 第二版比较把属性选择掩码一并交给库。
    def opensnapdiff2(self, root_path, rel_path, snap1name, snap2name, diff_mask) -> SnapDiffHandle2:
        """
        Open the given directory and initialize a v2 snapdiff stream.

        :param root_path: root path for snapshots-in-question
        :param rel_path: subpath under the root to build delta for
        :param snap1name: the first snapshot name
        :param snap2name: the second snapshot name
        :param diff_mask: integer mask to modify snapdiff behavior
        :returns: the open directory stream handle (SnapDiffHandle2)
        """
        self.require_state("mounted")

        # 先创建空指针包装对象，再准备两端快照和共同路径。
        h = SnapDiffHandle2(self)
        root = cstr(root_path, 'root')
        relp = cstr(rel_path, 'relp')
        snap1 = cstr(snap1name, 'snap1')
        snap2 = cstr(snap2name, 'snap2')

        # 掩码按无符号整数传递，位含义由快照比较接口定义。
        if not isinstance(diff_mask, int):
            raise TypeError('diff_mask must be an int')

        cdef:
            char* _root = root
            char* _relp = relp
            char* _snap1 = snap1
            char* _snap2 = snap2
            unsigned _diff_mask = diff_mask

        with nogil:
            # 通过二级指针取得库创建的比较上下文。
            ret = ceph_open_snapdiff2(self.cluster, _root, _relp, _snap1, _snap2, _diff_mask, &h.handle)

        # 失败时保留未打开状态，避免析构误关。
        if ret < 0:
            raise make_ex(ret, "open_snapdiff2 failed for {} vs. {}"
                .format(snap1.decode('utf-8'), snap2.decode('utf-8')))
        # 成功才把第二版上下文移交给调用者。
        h.opened = 1
        return h

    # 通过原目录流重新开始遍历。
    def rewinddir(self, DirResult handle):
        """
        Rewind the directory stream to the beginning of the directory.

        :param handle: the open directory stream handle
        """
        return handle.rewinddir()

    # 保存目录游标的当前位置，返回值没有大小次序。
    def telldir(self, DirResult handle):
        """
        Get the current position of a directory stream.

        :param handle: the open directory stream handle
        :return value: The position of the directory stream. Note that the offsets
                       returned by ceph_telldir do not have a particular order (cannot
                       be compared with inequality).
        """
        return handle.telldir()

    # 把位置标记原样交回目录流恢复遍历。
    def seekdir(self, DirResult handle, offset):
        """
        Move the directory stream to a position specified by the given offset.

        :param handle: the open directory stream handle
        :param offset: the position to move the directory stream to. This offset should be
                       a value returned by telldir. Note that this value does not refer to
                       the nth entry in a directory, and can not be manipulated with plus
                       or minus.
        """
        return handle.seekdir(offset)

    # 创建单层目录，父路径必须已能解析。
    def mkdir(self, path, mode):
        """
        Create a directory.
 
        :param path: the path of the directory to create.  This must be either an
                     absolute path or a relative path off of the current working directory.
        :param mode: the permissions the directory should have once created.
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        # 新目录权限按整数模式传入。
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        cdef:
            char* _path = path
            int _mode = mode
        with nogil:
            # 将路径和请求模式交给客户端执行创建和权限检查。
            ret = ceph_mkdir(self.cluster, _path, _mode)
        if ret < 0:
            raise make_ex(ret, "error in mkdir {}".format(path.decode('utf-8')))

    # 以目录描述符为起点创建子目录。
    def mkdirat(self, dirfd, relpath, mode):
        self.require_state("mounted")
        # 分别检查创建模式和定位父目录的描述符。
        if not isinstance(mode, int):
            raise TypeError('"mode" must be an int')
        if not isinstance(dirfd, int):
            raise TypeError('"_dirfd" must be an int')

        relpath = cstr(relpath, 'relpath')
        cdef:
            char* _relpath = relpath
            int _mode = mode
            int _dirfd = dirfd

        with nogil:
            # 使用父目录句柄定位，复制树时无须切换工作目录。
            ret = ceph_mkdirat(self.cluster, _dirfd, _relpath, _mode)

        if ret < 0:
            raise make_ex(ret, f"error in mkdirat: {relpath.decode('utf-8')}")

    # 为目录创建命名快照，同时提交可选的键值元数据。
    def mksnap(self, path, name, mode, metadata={}) -> int:
        """
        Create a snapshot.

        :param path: path of the directory to snapshot.
        :param name: snapshot name
        :param mode: permission of the snapshot
        :param metadata: metadata key/value to store with the snapshot

        :raises: :class: `TypeError`
        :raises: :class: `Error`
        :returns: 0 on success
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        name = cstr(name, 'name')
        # 模式按整数提交，元数据须提供可逐项编码的字典。
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        if not isinstance(metadata, dict):
            raise TypeError('metadata must be an dictionary')
        md = {}
        # 逐对校验文本键值，编码后的字典还负责保活原生指针指向的字节串。
        for key, value in metadata.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise TypeError('metadata key and values should be strings')
            md[key.encode('utf-8')] = value.encode('utf-8')
        cdef:
            char* _path = path
            char* _name = name
            int _mode = mode
            # 数组长度按键值对数计算，不能用编码后的总字节数代替。
            size_t nr = len(md)
            snap_metadata *_snap_meta = <snap_metadata *>malloc(nr * sizeof(snap_metadata))
        # 空字典允许零长度分配返回空指针。
        if nr and _snap_meta == NULL:
            raise MemoryError("malloc failed")
        i = 0
        # 每项只借用键和值的地址，索引随已填入的记录数推进。
        for key, value in md.items():
            _snap_meta[i] = snap_metadata(<char*>key, <char*>value)
            i += 1
        with nogil:
            # 一次提交目录、快照名、权限和全部元数据。
            ret = ceph_mksnap(self.cluster, _path, _name, _mode, _snap_meta, nr)
        # 先归还临时结构数组，再按调用结果决定是否抛错。
        free(_snap_meta)
        if ret < 0:
            raise make_ex(ret, "mksnap error")
        return 0

    # 在给定目录下按名称删除快照。
    def rmsnap(self, path, name) -> int:
        """
        Remove a snapshot.

        :param path: path of the directory for removing snapshot
        :param name: snapshot name

        :raises: :class: `Error`
        :returns: 0 on success
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        name = cstr(name, 'name')
        cdef:
            char* _path = path
            char* _name = name
        with nogil:
            # 目录和快照名分别传入，失败时保留库的错误号。
            ret = ceph_rmsnap(self.cluster, _path, _name)
        if ret < 0:
            raise make_ex(ret, "rmsnap error")
        return 0

    # 从快照路径取回快照编号和元数据字典。
    def snap_info(self, path) -> Dict[str, Any]:
        """
        Fetch sapshot info

        :param path: snapshot path

        :raises: :class: `Error`
        :returns: snapshot metadata
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        cdef:
            char* _path = path
            snap_info info
        with nogil:
            # 只有原生查询成功才访问输出结构。
            ret = ceph_get_snap_info(self.cluster, _path, &info)
        if ret < 0:
            raise make_ex(ret, "snap_info error")
        md = {}
        # 没有元数据时保留空字典，非空时按返回条目数解码。
        if info.nr_snap_metadata:
            md = {snap_meta.key.decode('utf-8'): snap_meta.value.decode('utf-8') for snap_meta in
                  info.snap_metadata[:info.nr_snap_metadata]}
            # 成功复制全部键值后归还库分配的元数据缓冲区。
            ceph_free_snap_info_buffer(&info)
        return {'id': info.id, 'metadata': md}

    # 按标志创建、更新或删除快照中的单个元数据键。
    def do_snap_md_op(self, snap_path, md_key, md_val, op_flag):
        '''
        Create, update or remove a key-value pair from snapshot metadata.

        :param snap_path: snapshot path
        :param md_key: key for the key-value pair
        :param md_val: value for the key-value pair
        :param op_flag: flag indicating the op to be performed. it can be
                        create, update or remove.

        :raises: :class: `TypeError`
        :raises: :class: `Error`

        :returns: 0 on success
        '''
        self.require_state('mounted')

        # 即使请求删除，绑定也会先转换传入的值。
        snap_path = cstr(snap_path, 'snap_path')
        md_key = cstr(md_key, 'md_key')
        md_val = cstr(md_val, 'md_val')

        # 只校验标志类型，操作组合由库判断。
        if not isinstance(op_flag, int):
            raise TypeError('"op_flag" must be an int')

        cdef:
            char* _snap_path = snap_path
            char* _md_key = md_key
            char* _md_val = md_val
            int _op_flag = op_flag

        with nogil:
            # 将键值操作交给指定快照，负值抛错，成功时隐式返回 None。
            ret = ceph_do_snap_md_op(self.cluster, _snap_path, _md_key, _md_val, _op_flag)
        if ret < 0:
            raise make_ex(ret, 'snap_md_op')

    # 通过路径修改目标的权限位。
    def chmod(self, path, mode) -> None:
        """
        Change directory mode.

        :param path: the path of the directory to create.  This must be either an
                     absolute path or a relative path off of the current working directory.
        :param mode: the permissions the directory should have once created.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        cdef:
            char* _path = path
            int _mode = mode
        with nogil:
            # 将整数模式交给默认跟随链接的 chmod 入口。
            ret = ceph_chmod(self.cluster, _path, _mode)
        if ret < 0:
            raise make_ex(ret, "error in chmod {}".format(path.decode('utf-8')))

    # 在目录描述符下按调用标志解析待改权限的名称。
    def chmodat(self, dirfd, relpath, mode, flags) -> None:
        self.require_state("mounted")

        # 分别校验定位目录、目标模式和路径解析标志。
        if not isinstance(dirfd, int):
            raise TypeError('"dirfd "must be an int')
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        if not isinstance(flags, int):
            raise TypeError('flags must be an int')

        relpath = cstr(relpath, 'relpath')
        cdef:
            int _dirfd = dirfd
            char* _relpath = relpath
            int _mode = mode
            int _flags = flags

        with nogil:
            # 原样传递 flags，复制链接属性时可指定不跟随末级链接。
            ret = ceph_chmodat(self.cluster, _dirfd, _relpath, _mode, _flags)

        if ret < 0:
            raise make_ex(ret, f"error in chmod {relpath.decode('utf-8')}")

    # 修改路径末端对象本身的模式。
    def lchmod(self, path, mode) -> None:
        """
        Change file mode. If the path is a symbolic link, it won't be dereferenced.

        :param path: the path of the file. This must be either an absolute path or
                     a relative path off of the current working directory.
        :param mode: the permissions to be set .
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        cdef:
            char* _path = path
            int _mode = mode
        with nogil:
            # 使用不解引用末级符号链接的接口，失败由库报告。
            ret = ceph_lchmod(self.cluster, _path, _mode)
        if ret < 0:
            raise make_ex(ret, "error in chmod {}".format(path.decode('utf-8')))

    # 对已经打开的文件修改权限，避免再次查找名称。
    def fchmod(self, fd, mode) :
        """
        Change file mode based on fd.

        :param fd: the file descriptor of the file to change file mode
        :param mode: the permissions to be set.
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        cdef:
            int _fd = fd
            int _mode = mode
        with nogil:
            # 由客户端核对描述符并应用请求的模式位。
            ret = ceph_fchmod(self.cluster, _fd, _mode)
        if ret < 0:
            raise make_ex(ret, "error in fchmod")

    # 按路径更改属主和属组，可分别保留原值。
    def chown(self, path, uid, gid, follow_symlink=True):
        """
        Change directory ownership

        :param path: the path of the directory to change.
        :param uid: the uid to set
        :param gid: the gid to set
        :param follow_symlink: perform the operation on the target file if @path
                               is a symbolic link (default)
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        # 两个身份编号均须为整数，负值随后统一转为保留标记。
        if not isinstance(uid, int):
            raise TypeError('uid must be an int')
        elif not isinstance(gid, int):
            raise TypeError('gid must be an int')

        cdef:
            char* _path = path
            # Avoid "OverflowError: can't convert negative value to uid_t."
            uid_t _uid = uid if uid >= 0 else -1
            # Avoid "OverflowError: can't convert negative value to gid_t."
            gid_t _gid = gid if gid >= 0 else -1
        # 默认让链接目标接受属主变更。
        if follow_symlink:
            with nogil:
                ret = ceph_chown(self.cluster, _path, _uid, _gid)
        else:
            with nogil:
                # 不跟随时只向末级目录项指向的链接本身提交变更。
                ret = ceph_lchown(self.cluster, _path, _uid, _gid)
        # 两种路径共用错误转换，失败不会再换另一种方式尝试。
        if ret < 0:
            raise make_ex(ret, "error in chown {}".format(path.decode('utf-8')))

    # 固定关闭链接跟随并复用身份编号转换。
    def lchown(self, path, uid, gid):
        """
        Change ownership of a symbolic link

        :param path: the path of the symbolic link to change.
        :param uid: the uid to set
        :param gid: the gid to set
        """
        self.chown(path, uid, gid, follow_symlink=False)

    # 对打开的句柄设置属主和属组。
    def fchown(self, fd, uid, gid):
        """
        Change file ownership

        :param fd: the file descriptor of the file to change ownership
        :param uid: the uid to set
        :param gid: the gid to set
        """
        self.require_state("mounted")
        # 先验证描述符及身份编号，身份负值各自表示保持原值。
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        if not isinstance(uid, int):
            raise TypeError('uid must be an int')
        elif not isinstance(gid, int):
            raise TypeError('gid must be an int')

        cdef:
            int _fd = fd
            # Avoid "OverflowError: can't convert negative value to uid_t."
            uid_t _uid = uid if uid >= 0 else -1
            # Avoid "OverflowError: can't convert negative value to gid_t."
            gid_t _gid = gid if gid >= 0 else -1
        with nogil:
            # 直接提交给文件句柄对应的 inode。
            ret = ceph_fchown(self.cluster, _fd, _uid, _gid)
        if ret < 0:
            raise make_ex(ret, "error in fchown")

    # 在指定目录下按路径标志更改属主和属组。
    def chownat(self, fd, relpath, uid, gid, flags):
        """
        Change directory ownership

        :param fd: the file descriptor
        :param relpath: the path of the directory to change, relative to fd
        :param uid: the uid to set
        :param gid: the gid to set
        :param flags: int value that can be used to set AT_* modifier flags
                     (AT_SYMLINK_NOFOLLOW and AT_EMPTY_PATH)
        """
        self.require_state("mounted")

        # 身份字段与解析标志分别校验，避免把路径策略混入编号。
        if not isinstance(uid, int):
            raise TypeError('"uid" must be an int')
        if not isinstance(gid, int):
            raise TypeError('"gid" must be an int')
        if not isinstance(flags, int):
            raise TypeError('"flags" must be an int')

        relpath = cstr(relpath, 'relpath')
        cdef:
            int _fd = fd
            char* _relpath = relpath
            # Avoid "OverflowError: can't convert negative value to uid_t."
            uid_t _uid = uid if uid >= 0 else -1
            # Avoid "OverflowError: can't convert negative value to gid_t."
            gid_t _gid = gid if gid >= 0 else -1
            int _flags = flags

        with nogil:
            # 相对目录、名称和标志共同确定变更对象。
            ret = ceph_chownat(self.cluster, _fd, _relpath, _uid, _gid, _flags)
        if ret < 0:
            raise make_ex(ret, f"error in chownat {relpath.decode('utf-8')}")

    # 让客户端逐级补齐路径中缺失的目录。
    def mkdirs(self, path, mode):
        """
        Create multiple directories at once.

        :param path: the full path of directories and sub-directories that should
                     be created.
        :param mode: the permissions the directory should have once created
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        cdef:
            char* _path = path
            int _mode = mode

        with nogil:
            # 绑定只接收整次调用的结果，失败时没有回滚已建目录的步骤。
            ret = ceph_mkdirs(self.cluster, _path, _mode)
        if ret < 0:
            raise make_ex(ret, "error in mkdirs {}".format(path.decode('utf-8')))

    # 仅请求移除指定目录，递归清理由 rmtree 另行组织。
    def rmdir(self, path):
        """
        Remove a directory.
         
        :param path: the path of the directory to remove.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        cdef char* _path = path
        with nogil:
            # 非空目录等失败通过错误映射交给调用者。
            ret = ceph_rmdir(self.cluster, _path)
        if ret < 0:
            raise make_ex(ret, "error in rmdir {}".format(path.decode('utf-8')))

    # 把 Python 打开模式转换为客户端标志，成功返回本挂载内的描述符。
    def open(self, path, flags, mode=0):
        """
        Create and/or open a file.
         
        :param path: the path of the file to open.  If the flags parameter includes O_CREAT,
                     the file will first be created before opening.
        :param flags: set of option masks that control how the file is created/opened.
        :param mode: the permissions to place on the file if the file does not exist and O_CREAT
                     is specified in the flags.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')

        # mode 指定新建权限，读写方式另由 flags 决定。
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        # 字符串模式逐字符解析，整数模式直接保留系统标志。
        if isinstance(flags, str):
            cephfs_flags = 0
            # 空字符串按只读打开已有目标。
            if flags == '':
                cephfs_flags = os.O_RDONLY
            else:
                access_flags = 0;
                # 每轮更新访问方式，前面累积的创建和截断位不会被清除。
                for c in flags:
                    # 读标记先选择只读，后面的加号可再扩为读写。
                    if c == 'r':
                        access_flags = 1;
                    # 写标记同时请求缺失时创建、已有时截断。
                    elif c == 'w':
                        access_flags = 2;
                        cephfs_flags |= os.O_TRUNC | os.O_CREAT
                    # 加号必须跟在已识别的访问方式之后。
                    elif access_flags > 0 and c == '+':
                        access_flags = 3;
                    else:
                        # 未识别字符在发出打开请求前即被拒绝。
                        raise make_ex(EOPNOTSUPP,
                                      "open flags doesn't support %s" % c)

                # 将最后的访问方式并入已经累积的行为标志。
                if access_flags == 1:
                    cephfs_flags |= os.O_RDONLY;
                elif access_flags == 2:
                    cephfs_flags |= os.O_WRONLY;
                else:
                    cephfs_flags |= os.O_RDWR;

        # 数值标志允许调用方直接指定排他创建等组合。
        elif isinstance(flags, int):
            cephfs_flags = flags
        else:
            raise TypeError("flags must be a string or an integer")

        cdef:
            char* _path = path
            # 创建和截断位与访问模式一并交给客户端，创建新文件时可能发出 CREATE 元数据请求。
            int _flags = cephfs_flags
            int _mode = mode

        # 释放 GIL 后由库使用挂载的默认身份，Client 按配置区分父目录创建权限与已有文件访问权限。
        with nogil:
            # _open 在不截断、能力足够且能构造绝对路径时就地检查授权，拒绝即返回错误。
            # 不满足本地检查条件时才向 MDS 发送 OPEN 请求。
            ret = ceph_open(self.cluster, _path, _flags, _mode)
        # 仅负返回值表示失败，成功时返回客户端分配的描述符。
        if ret < 0:
            raise make_ex(ret, "error in open {}".format(path.decode('utf-8')))
        return ret

    # 以目录描述符解析相对名称，直接接收整数打开标志。
    def openat(self, dirfd, relpath, flags, mode):
        self.require_state("mounted")

        relpath = cstr(relpath, 'relpath')
        cdef:
            int dirfd_ = dirfd
            int flags_ = flags
            char* relpath_ = relpath
            int mode_ = mode

        with nogil:
            # 目录树复制用它逐层打开子项，创建权限只在需要新建时使用。
            ret = ceph_openat(self.cluster, dirfd_, relpath_, flags_, mode_)
        if ret < 0:
            raise make_ex(ret, f'error in openat {relpath}')
        return ret


    # 归还当前挂载中打开文件的描述符。
    def close(self, fd):
        """
        Close the open file.
        
        :param fd: the file descriptor referring to the open file.
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        cdef int _fd = fd
        with nogil:
            # 等待客户端关闭结果，调用方需要的显式同步应在关闭前完成。
            ret = ceph_close(self.cluster, _fd)
        # 若错误来自 _release_fh 取出的后台错误，Client 已回收描述符，不能按原编号重试关闭。
        if ret < 0:
            raise make_ex(ret, "error in close")

    # 从文件偏移读取至多 l 字节，返回值只包含实际读到的数据。
    def read(self, fd, offset, l):
        """
        Read data from the file.
 
        :param fd: the file descriptor of the open file to read from.
        :param offset: the offset in the file to read from.  If this value is negative, the
                       function reads from the current offset of the file descriptor.
        :param l: the flag to indicate what type of seeking to perform
        """     
        self.require_state("mounted")
        # 负偏移请求使用句柄当前位置，长度参数决定输出容量。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        if not isinstance(l, int):
            raise TypeError('l must be an int')
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        cdef:
            int _fd = fd
            # 负偏移读由 Client 锁定该句柄的当前位置，显式偏移不依赖这一游标。
            int64_t _offset = offset
            int64_t _length = l

            char *ret_buf
            PyObject* ret_s = NULL

        # 先建立尚未对外可见的字节对象，供库直接写入。
        ret_s = PyBytes_FromStringAndSize(NULL, _length)
        try:
            # 借用字节对象的存储，Client 在 _read 成功后释放 client_lock，再从 bufferlist 复制到这里。
            ret_buf = PyBytes_AsString(ret_s)
            with nogil:
                # Client 先检查读模式，零长度直接返回，非空读取得读能力后优先取内联数据。
                # 非内联读在未强制同步、启用对象缓存且有 CACHE 或 LAZYIO 能力时走缓存，O_DIRECT 屏蔽这两项能力。
                # 这里没有传异步回调，_read_async 仅在缓存返回零表示尚未完成时放锁等待，醒来再加锁。
                # 绕过缓存时由 _read_sync 等待 Filer，短读先在已知文件范围内补零，仍有余量才复查长度。
                ret = ceph_read(self.cluster, _fd, ret_buf, _length, _offset)
            # 复查后若仍在文件内，Client 会从已读前缀之后续读，绑定只检查整次调用的结果。
            if ret < 0:
                raise make_ex(ret, "error in read")

            # 按实际字节数裁掉未填充的尾部，单次读取上限也可能造成短读。
            if ret != _length:
                _PyBytes_Resize(&ret_s, ret)

            # 转为 Python 返回值后仍须平衡分配时持有的引用。
            return <object>ret_s
        finally:
            # We DECREF unconditionally: the cast to object above will have
            # INCREFed if necessary. This also takes care of exceptions,
            # including if _PyString_Resize fails (that will free the string
            # itself and set ret_s to NULL, hence XDECREF).
            # 缩容失败可能已清空指针，因此清理允许空值。
            ref.Py_XDECREF(ret_s)

    # 按顺序向多段可写缓冲区读入数据，返回总字节数。
    def preadv(self, fd, buffers, offset):
        """
        Write data to a file.

        :param fd: the file descriptor of the open file to read from
        :param buffers: the list of byte object to read from the file
        :param offset: the offset of the file read from.  If this value is negative, the
                       function reads from the current offset of the file descriptor.
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 需要列表提供稳定的段数和按下标访问的缓冲区。
        if not isinstance(buffers, list):
            raise TypeError('buffers must be a list')
        # 逐段要求可写的 bytearray，读入期间调用者不得改变其存储。
        for buf in buffers:
            if not isinstance(buf, bytearray):
                raise TypeError('buffers must be a list of bytes')
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')

        cdef:
            int _fd = fd
            int _iovcnt = len(buffers)
            int64_t _offset = offset
            # 描述符数组只借用各段地址，段数与总容量分开传递。
            iovec *_iov = to_iovec(buffers)
        try:
            with nogil:
                # 从同一文件起点连续读取，结果可能只覆盖前几段。
                ret = ceph_preadv(self.cluster, _fd, _iov, _iovcnt, _offset)
            # 负值抛错，非负值说明有多少字节可供消费。
            if ret < 0:
                raise make_ex(ret, "error in preadv")
            return ret
        finally:
            # 只释放向量描述符，读到的数据仍归原列表持有。
            free(_iov)

    # 从指定文件位置写入一段二进制数据，返回实际写入量。
    def write(self, fd, buf, offset):
        """
        Write data to a file.
       
        :param fd: the file descriptor of the open file to write to
        :param buf: the bytes to write to the file
        :param offset: the offset of the file write into.  If this value is negative, the
                       function writes to the current offset of the file descriptor.
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 限定不可变字节串，使原生调用期间借用的数据地址保持有效。
        if not isinstance(buf, bytes):
            raise TypeError('buf must be a bytes')
        # 偏移以字节计，负值让客户端使用句柄位置。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')

        cdef:
            int _fd = fd
            char *_data = buf
            # 负偏移写在句柄位置锁下取起点，追加时先找文件末尾，等待写能力前已释放位置锁。
            int64_t _offset = offset

            # 按字节串长度提交，Client 仍可能按单次写入上限缩短请求。
            size_t length = len(buf)

        # 启用对象缓存且持有缓冲或延迟写能力才可走缓存，O_DIRECT 会排除这两种能力。
        with nogil:
            # Client 先把输入复制到 bufferlist，后续缓存回写不再借用 Python 字节串。
            # 非内联数据由 ObjectCacher 或 Filer 调用 Striper 拆分，缓冲写带 O_SYNC 或 O_DSYNC 时还会刷新写入区间。
            ret = ceph_write(self.cluster, _fd, _data, length, _offset)
        # 非缓冲写在 Client 内释放 client_lock 等待 Filer 完成，重新加锁后才检查结果。
        if ret < 0:
            # 句柄不可写、存储池已满或扩展文件超过配额都可能在提交对象前失败。
            raise make_ex(ret, "error in write")
        # 缓冲写返回时数据可能仍在客户端，调用方按返回量推进并按需执行 fsync。
        return ret

    # 按列表顺序把多段字节串写入同一文件区间。
    def pwritev(self, fd, buffers, offset):
        """
        Write data to a file.

        :param fd: the file descriptor of the open file to write to
        :param buffers: the list of byte object to write to the file
        :param offset: the offset of the file write into.  If this value is negative, the
                       function writes to the current offset of the file descriptor.
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        if not isinstance(buffers, list):
            raise TypeError('buffers must be a list')
        # 逐段确认输入为 bytes，向量只借用这些对象的存储。
        for buf in buffers:
            if not isinstance(buf, bytes):
                raise TypeError('buffers must be a list of bytes')
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')

        cdef:
            int _fd = fd
            int _iovcnt = len(buffers)
            int64_t _offset = offset
            # 将段数与各段字节长度分别交给原生向量接口。
            iovec *_iov = to_iovec(buffers)
        try:
            with nogil:
                # 一次提交全部片段，文件偏移只指定第一段的起点。
                ret = ceph_pwritev(self.cluster, _fd, _iov, _iovcnt, _offset)
            if ret < 0:
                raise make_ex(ret, "error in pwritev")
            # 调用者按累计写入字节数判断是否还需补写。
            return ret
        finally:
            # 即使写入失败也要回收本次分配的向量表。
            free(_iov)

    # 使用调用方提供的所有者标识申请或释放文件建议锁。
    def flock(self, fd, operation, owner):
        """
        Apply or remove an advisory lock.
        
        :param fd: the open file descriptor to change advisory lock.
        :param operation: the advisory lock operation to be performed on the file
        :param owner: the user-supplied owner identifier (an arbitrary integer)
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 操作位指定锁模式和是否阻塞，绑定只检查整数类型。
        if not isinstance(operation, int):
            raise TypeError('operation must be an int')

        cdef:
            int _fd = fd
            int _op = operation
            # 所有者以无符号 64 位数传递，后续解锁需要匹配该身份。
            uint64_t _owner = owner

        with nogil:
            # 等待锁时让出 GIL，文件锁的冲突由 CephFS 协调。
            ret = ceph_flock(self.cluster, _fd, _op, _owner)
        # 错误消息虽写作 write，错误号实际来自锁操作。
        if ret < 0:
            raise make_ex(ret, "error in write")
        return ret

    # 通过属性更新改变路径对象的逻辑字节长度。
    def truncate(self, path, size):
        """
        Truncate the file to the given size.  If this operation causes the
        file to expand, the empty bytes will be filled in with zeros.

        :param path: the path to the file to truncate.
        :param size: the new size of the file.
        """

        if not isinstance(size, int):
            raise TypeError('size must be a int')

        statx_dict = dict()
        statx_dict["size"] = size
        # 只提交大小字段，并明确禁止跟随末级符号链接。
        self.setattrx(path, statx_dict, CEPH_SETATTR_SIZE, AT_SYMLINK_NOFOLLOW)

    # 通过已打开的描述符截断或扩展文件。
    def ftruncate(self, fd, size):
        """
        Truncate the file to the given size.  If this operation causes the
        file to expand, the empty bytes will be filled in with zeros.

        :param path: the path to the file to truncate.
        :param size: the new size of the file.
        """

        if not isinstance(size, int):
            raise TypeError('size must be a int')

        statx_dict = dict()
        statx_dict["size"] = size
        # 使用大小掩码防止同时修改其他属性。
        self.fsetattrx(fd, statx_dict, CEPH_SETATTR_SIZE)

    # 将节点类型和权限组合在模式中创建设备或其他特殊节点。
    def mknod(self, path, mode, rdev=0):
        """
        Make a block or character special file.

        :param path: the path to the special file.
        :param mode: the permissions to use and the type of special file. The type can be
                     one of stat.S_IFREG, stat.S_IFCHR, stat.S_IFBLK, stat.S_IFIFO. Both
                     should be combined using bitwise OR.
        :param rdev: If the file type is stat.S_IFCHR or stat.S_IFBLK then this parameter
                     specifies the major and minor numbers of the newly created device
                     special file. Otherwise, it is ignored.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')

        # 类型与权限由 mode 携带，设备编号单独校验。
        if not isinstance(mode, int):
            raise TypeError('mode must be an int')
        if not isinstance(rdev, int):
            raise TypeError('rdev must be an int')

        cdef:
            char* _path = path
            mode_t _mode = mode
            dev_t _rdev = rdev

        with nogil:
            # 将设备号按原生类型提交，具体解释取决于节点类型。
            ret = ceph_mknod(self.cluster, _path, _mode, _rdev)
        if ret < 0:
            raise make_ex(ret, "error in mknod {}".format(path.decode('utf-8')))

    # 按路径读取单个扩展属性，返回未经文本解码的值。
    def getxattr(self, path, name, size=255, follow_symlink=True):
        """
         Get an extended attribute.
         
         :param path: the path to the file
         :param name: the name of the extended attribute to get
         :param size: the size of the pre-allocated buffer
        """ 
        self.require_state("mounted")

        path = cstr(path, 'path')
        name = cstr(name, 'name')

        cdef:
            char* _path = path
            char* _name = name

            # size 指定本次可容纳的字节数，默认只预留 255 字节。
            size_t ret_length = size
            char *ret_buf = NULL

        try:
            # 只分配一次，容量不足时由调用者决定是否扩大后重试。
            ret_buf = <char *>realloc_chk(ret_buf, ret_length)
            # 默认查询符号链接最终指向的对象。
            if follow_symlink:
                with nogil:
                    ret = ceph_getxattr(self.cluster, _path, _name, ret_buf,
                                        ret_length)
            else:
                with nogil:
                    # 关闭跟随后改读链接自身保存的属性。
                    ret = ceph_lgetxattr(self.cluster, _path, _name, ret_buf,
                                         ret_length)

            # 属性缺失和缓冲区过小会映射到不同的异常。
            if ret < 0:
                raise make_ex(ret, "error in getxattr")

            # 依实际长度复制二进制值，不能以首个零字节为界。
            return ret_buf[:ret]
        finally:
            # 返回或抛错都要回收本次分配的内存。
            free(ret_buf)

    # 在已打开的文件上按名称读取扩展属性。
    def fgetxattr(self, fd, name, size=255):
        """
         Get an extended attribute given the fd of a file.

         :param fd: the open file descriptor referring to the file
         :param name: the name of the extended attribute to get
         :param size: the size of the pre-allocated buffer
        """
        self.require_state("mounted")

        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        name = cstr(name, 'name')

        cdef:
            int _fd = fd
            char* _name = name

            size_t ret_length = size
            char *ret_buf = NULL

        try:
            # 按调用方给出的字节容量准备单次读取。
            ret_buf = <char *>realloc_chk(ret_buf, ret_length)
            with nogil:
                # 文件句柄固定读取对象，名称仍以 C 字符串传递。
                ret = ceph_fgetxattr(self.cluster, _fd, _name, ret_buf,
                                    ret_length)

            # 复制加密属性的调用方只忽略 NoData，其他错误继续传播。
            if ret < 0:
                raise make_ex(ret, "error in fgetxattr")

            # 按有效字节数复制后即可释放临时存储。
            return ret_buf[:ret]
        finally:
            free(ret_buf)

    # 保持末级链接不被解析并沿用路径属性的容量限制。
    def lgetxattr(self, path, name, size=255):
        """
         Get an extended attribute without following symbolic links. This
         function is identical to ceph_getxattr, but if the path refers to
         a symbolic link, we get the extended attributes of the symlink
         rather than the attributes of the file it points to.

         :param path: the path to the file
         :param name: the name of the extended attribute to get
         :param size: the size of the pre-allocated buffer
        """

        return self.getxattr(path, name, size=size, follow_symlink=False)

    # 为路径指定的对象写入带显式长度的扩展属性。
    def setxattr(self, path, name, value, flags, follow_symlink=True):
        """
        Set an extended attribute on a file.

       :param path: the path to the file.
       :param name: the name of the extended attribute to set.
       :param value: the bytes of the extended attribute value
       """
        self.require_state("mounted")

        name = cstr(name, 'name')
        path = cstr(path, 'path')
        # 标志选择创建或替换等约束，由库检查目标现状。
        if not isinstance(flags, int):
            raise TypeError('flags must be a int')
        # 值必须已编码成字节串，绑定不会替调用方转换内容。
        if not isinstance(value, bytes):
            raise TypeError('value must be a bytes')

        cdef:
            char *_path = path
            char *_name = name
            char *_value = value
            # 单独记录字节长度可保存包含零字节的值。
            size_t _value_len = len(value)
            int _flags = flags

        # 跟随链接时写入目标对象的属性。
        if follow_symlink:
            with nogil:
                ret = ceph_setxattr(self.cluster, _path, _name,
                                    _value, _value_len, _flags)
        else:
            with nogil:
                # 关闭跟随时把同样的值和标志作用于链接本身。
                ret = ceph_lsetxattr(self.cluster, _path, _name,
                                    _value, _value_len, _flags)

        # 创建冲突或替换缺失等错误沿同一出口抛出。
        if ret < 0:
            raise make_ex(ret, "error in setxattr")

    # 通过打开的描述符设置扩展属性。
    def fsetxattr(self, fd, name, value, flags):
        """
        Set an extended attribute on a file.

        :param fd: the open file descriptor referring to the file.
        :param name: the name of the extended attribute to set.
        :param value: the bytes of the extended attribute value
        """
        self.require_state("mounted")

        name = cstr(name, 'name')
        # 描述符与写入标志按整数处理，属性值必须为二进制数据。
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        if not isinstance(flags, int):
            raise TypeError('flags must be a int')
        if not isinstance(value, bytes):
            raise TypeError('value must be a bytes')

        cdef:
            int _fd = fd
            char *_name = name
            char *_value = value
            # 写入长度取自原始字节串，允许值中包含零。
            size_t _value_len = len(value)
            int _flags = flags

        with nogil:
            # 原样传入标志，复制属性时零表示不强制只创建或只替换。
            ret = ceph_fsetxattr(self.cluster, _fd, _name,
                                 _value, _value_len, _flags)
        if ret < 0:
            raise make_ex(ret, "error in fsetxattr")

    # 固定对符号链接本身设置扩展属性。
    def lsetxattr(self, path, name, value, flags):
        """
        Set an extended attribute on a file but do not follow symbolic link.

        :param path: the path to the file.
        :param name: the name of the extended attribute to set.
        :param value: the bytes of the extended attribute value
        """

        self.setxattr(path, name, value, flags, follow_symlink=False)

    # 只删除指定名称的属性，保留对象和其他属性。
    def removexattr(self, path, name, follow_symlink=True):
        """
        Remove an extended attribute of a file.

        :param path: path of the file.
        :param name: name of the extended attribute to remove.
        """
        self.require_state("mounted")

        name = cstr(name, 'name')
        path = cstr(path, 'path')

        cdef:
            char *_path = path
            char *_name = name

        # 跟随策略决定从目标文件还是从末级链接删除。
        if follow_symlink:
            with nogil:
                ret = ceph_removexattr(self.cluster, _path, _name)
        else:
            with nogil:
                # 不跟随分支使用独立的链接属性接口。
                ret = ceph_lremovexattr(self.cluster, _path, _name)

        # 缺少属性时也向上报错，绑定不把删除当作幂等成功。
        if ret < 0:
            raise make_ex(ret, "error in removexattr")

    # 在已打开的对象上删除指定扩展属性。
    def fremovexattr(self, fd, name):
        """
        Remove an extended attribute of a file.

        :param fd: the open file descriptor referring to the file.
        :param name: name of the extended attribute to remove.
        """
        self.require_state("mounted")

        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        name = cstr(name, 'name')

        cdef:
            int _fd = fd
            char *_name = name

        with nogil:
            # 客户端按描述符定位对象，名称用于选择待删的键。
            ret = ceph_fremovexattr(self.cluster, _fd, _name)
        if ret < 0:
            raise make_ex(ret, "error in fremovexattr")

    # 复用路径删除入口并禁止解析末级链接。
    def lremovexattr(self, path, name):
        """
        Remove an extended attribute of a file but do not follow symbolic link.

        :param path: path of the file.
        :param name: name of the extended attribute to remove.
        """
        self.removexattr(path, name, follow_symlink=False)

    # 列出扩展属性名称，返回字节数及原始名称序列。
    def listxattr(self, path, size=65536, follow_symlink=True):
        """
        List the extended attribute keys set on a file.

        :param path: path of the file.
        :param size: the size of list buffer to be filled with extended attribute keys.
        """
        self.require_state("mounted")

        path = cstr(path, 'path')

        cdef:
            char *_path = path
            char *ret_buf = NULL
            size_t ret_length = size

        try:
            # 预留的是所有名称和分隔符的总容量。
            ret_buf = <char *>realloc_chk(ret_buf, ret_length)
            # 默认列出链接目标的属性名。
            if follow_symlink:
                with nogil:
                    ret = ceph_listxattr(self.cluster, _path, ret_buf, ret_length)
            else:
                with nogil:
                    # 指定不跟随时只列出链接本身的属性。
                    ret = ceph_llistxattr(self.cluster, _path, ret_buf, ret_length)

            # 空间不足直接抛错，当前入口不自动扩容。
            if ret < 0:
                raise make_ex(ret, "error in listxattr")

            # 返回长度按字节计，调用方可按零字节分隔名称。
            return ret, ret_buf[:ret]
        finally:
            # 切片已复制有效内容，临时缓冲区在此回收。
            free(ret_buf)

    # 通过描述符读取一组以零字节分隔的属性名。
    def flistxattr(self, fd, size=65536):
        """
        List the extended attribute keys set on a file.

        :param fd: the open file descriptor referring to the file.
        :param size: the size of list buffer to be filled with extended attribute keys.
        """
        self.require_state("mounted")

        if not isinstance(fd, int):
            raise TypeError('fd must be an int')

        cdef:
            int _fd = fd
            char *ret_buf = NULL
            size_t ret_length = size

        try:
            # 为本次查询一次性分配名称列表空间。
            ret_buf = <char *>realloc_chk(ret_buf, ret_length)
            with nogil:
                # 由库填入名称序列并返回占用字节数。
                ret = ceph_flistxattr(self.cluster, _fd, ret_buf, ret_length)

            # 负值不能作为名称序列的切片终点。
            if ret < 0:
                raise make_ex(ret, "error in flistxattr")

            # 保留原有分隔符，由调用方解释各个名称。
            return ret, ret_buf[:ret]
        finally:
            # 查询异常也要归还名称缓冲区。
            free(ret_buf)

    # 查询链接自身的名称列表，大小限制沿用路径接口。
    def llistxattr(self, path, size=65536):
        """
        List the extended attribute keys set on a file but do not follow symbolic link.

        :param path: path of the file.
        :param size: the size of list buffer to be filled with extended attribute keys.
        """

        return self.listxattr(path, size=size, follow_symlink=False)

    # 将源和目标路径直接交给库的文件复制接口。
    def fcopyfile(self, spath, dpath, mode=0):
        """
        Copy a file to another file.

       :param spath: the path to the source file.
       :param dpath: the path to the destination file.
       :param mode: the permissions the file should have once created.
       """
        self.require_state("mounted")

        # 分别保留两条路径的字节串，供释放 GIL 后借用。
        spath = cstr(spath, 'spath')
        dpath = cstr(dpath, 'dpath')

        cdef:
            char *_spath = spath
            char *_dpath = dpath
            mode_t _mode = mode

        with nogil:
            # 一次提交复制请求，这条入口不进入下方的 Python 分块复制循环。
            ret = ceph_fcopyfile(self.cluster, _spath, _dpath, _mode)

        if ret < 0:
            raise make_ex(ret, "error in fcopyfile")

    # 请求基本属性并按传统 stat 的固定字段返回。
    def stat(self, path, follow_symlink=True):
        """
        Get a file's extended statistics and attributes.
        
        :param path: the file or directory to get the statistics of.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')

        cdef:
            char* _path = path
            statx stx

        # 两条分支请求相同字段，仅改变末级链接的解析方式。
        if follow_symlink:
            with nogil:
                # 默认使用目标文件的属性。
                ret = ceph_statx(self.cluster, _path, &stx,
                                 CEPH_STATX_BASIC_STATS_CDEF, 0)
        else:
            with nogil:
                # 显式置位后查询链接本身的大小和类型。
                ret = ceph_statx(self.cluster, _path, &stx,
                                 CEPH_STATX_BASIC_STATS_CDEF, AT_SYMLINK_NOFOLLOW_CDEF)

        # 查询失败时不能读取本地输出结构。
        if ret < 0:
            raise make_ex(ret, "error in stat: {}".format(path.decode('utf-8')))
        # 三个时间只取整秒转成本地 datetime，纳秒部分未进入结果。
        return StatResult(st_dev=stx.stx_dev, st_ino=stx.stx_ino,
                          st_mode=stx.stx_mode, st_nlink=stx.stx_nlink,
                          st_uid=stx.stx_uid, st_gid=stx.stx_gid,
                          st_rdev=stx.stx_rdev, st_size=stx.stx_size,
                          st_blksize=stx.stx_blksize,
                          st_blocks=stx.stx_blocks,
                          st_atime=datetime.fromtimestamp(stx.stx_atime.tv_sec),
                          st_mtime=datetime.fromtimestamp(stx.stx_mtime.tv_sec),
                          st_ctime=datetime.fromtimestamp(stx.stx_ctime.tv_sec))

    # 通过布尔参数关闭跟随，复用基本属性转换。
    def lstat(self, path):
        """
        Get a file's extended statistics and attributes. If the file is a
        symbolic link, return the information of the link itself rather than
        the information of the file it points to.

        :param path: the file or directory to get the statistics of.
        """
        return self.stat(path, follow_symlink=False)

    # 从打开的文件句柄取得与 stat 同形的结果。
    def fstat(self, fd):
        """
        Get an open file's extended statistics and attributes.

        :param fd: the file descriptor of the file to get statistics of.
         """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')

        cdef:
            int _fd = fd
            statx stx

        with nogil:
            # 固定请求基本属性，不额外请求创建时间或版本。
            ret = ceph_fstatx(self.cluster, _fd, &stx,
                              CEPH_STATX_BASIC_STATS_CDEF, 0)
        if ret < 0:
            raise make_ex(ret, "error in fsat")
        # 按传统字段返回，时间同样只保留整秒。
        return StatResult(st_dev=stx.stx_dev, st_ino=stx.stx_ino,
                          st_mode=stx.stx_mode, st_nlink=stx.stx_nlink,
                          st_uid=stx.stx_uid, st_gid=stx.stx_gid,
                          st_rdev=stx.stx_rdev, st_size=stx.stx_size,
                          st_blksize=stx.stx_blksize,
                          st_blocks=stx.stx_blocks,
                          st_atime=datetime.fromtimestamp(stx.stx_atime.tv_sec),
                          st_mtime=datetime.fromtimestamp(stx.stx_mtime.tv_sec),
                          st_ctime=datetime.fromtimestamp(stx.stx_ctime.tv_sec))
    
    # 按请求掩码返回属性字典，另用标志控制路径解析与同步策略。
    def statx(self, path, mask, flag):
        """
        Get a file's extended statistics and attributes.

        :param path: the file or directory to get the statistics of.
        :param mask: want bitfield of CEPH_STATX_* flags showing designed attributes.
        :param flag: bitfield that can be used to set AT_* modifier flags (AT_STATX_SYNC_AS_STAT, AT_STATX_FORCE_SYNC, AT_STATX_DONT_SYNC and AT_SYMLINK_NOFOLLOW)
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        # 字段选择与查询行为分别校验，二者使用不同的位定义。
        if not isinstance(mask, int):
            raise TypeError('flag must be a int')
        if not isinstance(flag, int):
            raise TypeError('flag must be a int')

        cdef:
            char* _path = path
            statx stx
            int _mask = mask
            int _flag = flag
            dict_result = dict()

        with nogil:
            # 客户端按请求字段取得属性，失败时不组装部分字典。
            ret = ceph_statx(self.cluster, _path, &stx, _mask, _flag)
        if ret < 0:
            raise make_ex(ret, "error in stat: %s" % path)

        # 这里依据输入掩码选键，模式同时包含文件类型和权限位。
        if (_mask & CEPH_STATX_MODE):
            dict_result["mode"] = stx.stx_mode
        # 硬链接数独立于 inode 编号，仅按需返回。
        if (_mask & CEPH_STATX_NLINK):
            dict_result["nlink"] = stx.stx_nlink
        # 属主和属组可独立请求，未选择的字段不会补默认值。
        if (_mask & CEPH_STATX_UID):
            dict_result["uid"] = stx.stx_uid
        if (_mask & CEPH_STATX_GID):
            dict_result["gid"] = stx.stx_gid
        # 特殊设备号与文件所在设备的编号含义不同。
        if (_mask & CEPH_STATX_RDEV):
            dict_result["rdev"] = stx.stx_rdev
        # 访问、内容修改和状态变更时间分别选取整秒转换。
        if (_mask & CEPH_STATX_ATIME):
            dict_result["atime"] = datetime.fromtimestamp(stx.stx_atime.tv_sec)
        if (_mask & CEPH_STATX_MTIME):
            dict_result["mtime"] = datetime.fromtimestamp(stx.stx_mtime.tv_sec)
        if (_mask & CEPH_STATX_CTIME):
            dict_result["ctime"] = datetime.fromtimestamp(stx.stx_ctime.tv_sec)
        # inode 编号用于识别对象，大小字段是逻辑字节数。
        if (_mask & CEPH_STATX_INO):
            dict_result["ino"] = stx.stx_ino
        if (_mask & CEPH_STATX_SIZE):
            dict_result["size"] = stx.stx_size
        # 已占块数与逻辑大小分开返回，稀疏文件两者可能不成比例。
        if (_mask & CEPH_STATX_BLOCKS):
            dict_result["blocks"] = stx.stx_blocks
        # 创建时间需在基本属性之外显式请求。
        if (_mask & CEPH_STATX_BTIME):
            dict_result["btime"] = datetime.fromtimestamp(stx.stx_btime.tv_sec)
        # 版本号直接取自返回结构，不能用修改时间代替。
        if (_mask & CEPH_STATX_VERSION):
            dict_result["version"] = stx.stx_version

        return dict_result

    # 在指定目录描述符下按掩码查询相对名称。
    def statxat(self, fd, relpath, mask, flag):
        self.require_state("mounted")

        # 描述符提供查找起点，掩码选字段，标志控制末级链接等行为。
        if not isinstance(fd, int):
            raise TypeError('fd must be a int')
        if not isinstance(mask, int):
            raise TypeError('mask must be a int')
        if not isinstance(flag, int):
            raise TypeError('flag must be a int')

        relpath = cstr(relpath, 'relpath')

        cdef:
            int _fd = fd
            char* _relpath = relpath
            statx stx
            int _mask = mask
            int _flag = flag

        with nogil:
            # 复制树时可在父目录下查询子项本身而无须改变工作目录。
            ret = ceph_statxat(self.cluster, _fd, _relpath, &stx, _mask, _flag)

        # 查找失败时连同相对名称报告，跳过字段提取。
        if ret < 0:
            raise make_ex(ret, f"error in statxat {relpath.decode('utf-8')}")

        dict_result = dict()
        # 模式和链接数由两个独立请求位决定。
        if (_mask & CEPH_STATX_MODE):
            dict_result["mode"] = stx.stx_mode
        if (_mask & CEPH_STATX_NLINK):
            dict_result["nlink"] = stx.stx_nlink
        # 同步属主时需要分别请求用户和组编号。
        if (_mask & CEPH_STATX_UID):
            dict_result["uid"] = stx.stx_uid
        if (_mask & CEPH_STATX_GID):
            dict_result["gid"] = stx.stx_gid
        # 设备节点的设备号仅在请求该字段时加入。
        if (_mask & CEPH_STATX_RDEV):
            dict_result["rdev"] = stx.stx_rdev
        # 各时间键独立选取，转换为本地时间时只使用秒字段。
        if (_mask & CEPH_STATX_ATIME):
            dict_result["atime"] = datetime.fromtimestamp(stx.stx_atime.tv_sec)
        if (_mask & CEPH_STATX_MTIME):
            dict_result["mtime"] = datetime.fromtimestamp(stx.stx_mtime.tv_sec)
        if (_mask & CEPH_STATX_CTIME):
            dict_result["ctime"] = datetime.fromtimestamp(stx.stx_ctime.tv_sec)
        # inode 号供身份比较，链接复制还会用大小确定读取容量。
        if (_mask & CEPH_STATX_INO):
            dict_result["ino"] = stx.stx_ino
        if (_mask & CEPH_STATX_SIZE):
            dict_result["size"] = stx.stx_size
        # 占用块数不参与链接文本长度计算。
        if (_mask & CEPH_STATX_BLOCKS):
            dict_result["blocks"] = stx.stx_blocks
        # 创建时间与版本号各有独立的扩展请求位。
        if (_mask & CEPH_STATX_BTIME):
            dict_result["btime"] = datetime.fromtimestamp(stx.stx_btime.tv_sec)
        if (_mask & CEPH_STATX_VERSION):
            dict_result["version"] = stx.stx_version

        return dict_result

    # 按写入掩码从字典取值，一次提交路径属性变更。
    def setattrx(self, path, dict_stx, mask, flags):
        """
        Set a file's attributes.

        :param path: the path to the file/directory to set the attributes of.
        :param mask: a mask of all the CEPH_SETATTR_* values that have been set in the statx struct.
        :param stx: a dict of statx structure that must include attribute values to set on the file.
        :param flags: mask of AT_* flags (only AT_ATTR_NOFOLLOW is respected for now)
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        # 先核对属性映射、更新掩码和路径标志的类型。
        if not isinstance(dict_stx, dict):
            raise TypeError('dict_stx must be a dict')
        if not isinstance(mask, int):
            raise TypeError('mask must be a int')
        if not isinstance(flags, int):
            raise TypeError('flags must be a int')

        cdef statx stx

        # 选中的字段必须有对应键，缺键会在提交前抛错。
        if (mask & CEPH_SETATTR_MODE):
            stx.stx_mode = dict_stx["mode"]
        # 用户和组分别受掩码控制，可单独改变其中一个。
        if (mask & CEPH_SETATTR_UID):
            stx.stx_uid = dict_stx["uid"]
        if (mask & CEPH_SETATTR_GID):
            stx.stx_gid = dict_stx["gid"]
        # 三种时间均先取时间戳，再拆成秒和纳秒。
        if (mask & CEPH_SETATTR_MTIME):
            stx.stx_mtime = to_timespec(dict_stx["mtime"].timestamp())
        if (mask & CEPH_SETATTR_ATIME):
            stx.stx_atime = to_timespec(dict_stx["atime"].timestamp())
        if (mask & CEPH_SETATTR_CTIME):
            stx.stx_ctime = to_timespec(dict_stx["ctime"].timestamp())
        # 截断入口只选择这一位，以字节数设置新的逻辑长度。
        if (mask & CEPH_SETATTR_SIZE):
            stx.stx_size = dict_stx["size"]
        # 创建时间由独立标志控制，未选中时无须提供。
        if (mask & CEPH_SETATTR_BTIME):
            stx.stx_btime = to_timespec(dict_stx["btime"].timestamp())

        cdef:
            char* _path = path
            int _mask = mask
            int _flags = flags
            dict_result = dict()

        with nogil:
            # 掩码界定原生结构的有效字段，路径标志另行决定是否跟随链接。
            ret = ceph_setattrx(self.cluster, _path, &stx, _mask, _flags)
        if ret < 0:
            raise make_ex(ret, "error in setattrx: %s" % path)

    # 对描述符对应的对象提交一组属性更新。
    def fsetattrx(self, fd, dict_stx, mask):
        """
        Set a file's attributes.

        :param path: the path to the file/directory to set the attributes of.
        :param mask: a mask of all the CEPH_SETATTR_* values that have been set in the statx struct.
        :param stx: a dict of statx structure that must include attribute values to set on the file.
        """

        self.require_state("mounted")
        # 描述符固定目标，字典提供值，掩码限定实际修改范围。
        if not isinstance(fd, int):
            raise TypeError('fd must be a int')
        if not isinstance(dict_stx, dict):
            raise TypeError('dict_stx must be a dict')
        if not isinstance(mask, int):
            raise TypeError('mask must be a int')

        cdef statx stx

        # 模式位存在时才读取权限和类型字段。
        if (mask & CEPH_SETATTR_MODE):
            stx.stx_mode = dict_stx["mode"]
        # 用户与组按各自标记填充，未指定的键不读取。
        if (mask & CEPH_SETATTR_UID):
            stx.stx_uid = dict_stx["uid"]
        if (mask & CEPH_SETATTR_GID):
            stx.stx_gid = dict_stx["gid"]
        # 依次按更新时间位把 datetime 转为原生时间结构。
        if (mask & CEPH_SETATTR_MTIME):
            stx.stx_mtime = to_timespec(dict_stx["mtime"].timestamp())
        if (mask & CEPH_SETATTR_ATIME):
            stx.stx_atime = to_timespec(dict_stx["atime"].timestamp())
        if (mask & CEPH_SETATTR_CTIME):
            stx.stx_ctime = to_timespec(dict_stx["ctime"].timestamp())
        # ftruncate 只填写逻辑大小，不要求字典含其他属性。
        if (mask & CEPH_SETATTR_SIZE):
            stx.stx_size = dict_stx["size"]
        # 需要更改创建时间时单独转换其时间戳。
        if (mask & CEPH_SETATTR_BTIME):
            stx.stx_btime = to_timespec(dict_stx["btime"].timestamp())

        cdef:
            int _fd = fd
            int _mask = mask
            dict_result = dict()

        with nogil:
            # 描述符已确定对象，因此这里无须路径解析标志。
            ret = ceph_fsetattrx(self.cluster, _fd, &stx, _mask)
        if ret < 0:
            raise make_ex(ret, "error in fsetattrx")

    # 用指定文本创建符号链接，目标文本可为相对路径。
    def symlink(self, existing, newname):
        """
        Creates a symbolic link.
       
        :param existing: the path to the existing file/directory to link to.
        :param newname: the path to the new file/directory to link from.
        """
        self.require_state("mounted")
        existing = cstr(existing, 'existing')
        newname = cstr(newname, 'newname')
        cdef:
            char* _existing = existing
            char* _newname = newname

        with nogil:
            # 第一个参数作为链接内容保存，第二个参数才是新目录项位置。
            ret = ceph_symlink(self.cluster, _existing, _newname)
        if ret < 0:
            raise make_ex(ret, "error in symlink")

    # 在目录描述符指定的位置创建符号链接。
    def symlinkat(self, existing, fd, newname):
        self.require_state("mounted")

        if not isinstance(fd, int):
            raise TypeError('"fd" must be of type int')

        existing = cstr(existing, 'existing')
        newname = cstr(newname, 'newname')
        cdef:
            int _fd = fd
            char* _existing = existing
            char* _newname = newname

        with nogil:
            # 目标文本保持原样，目录描述符只为新名称提供定位起点。
            ret = ceph_symlinkat(self.cluster, _existing, _fd, _newname)

        if ret < 0:
            raise make_ex(ret, "error in symlinkat")

    # 为已有对象增加硬链接，使两个名称指向同一 inode。
    def link(self, existing, newname):
        """
        Create a link.
        
        :param existing: the path to the existing file/directory to link to.
        :param newname: the path to the new file/directory to link from.
        """

        self.require_state("mounted")
        existing = cstr(existing, 'existing')
        newname = cstr(newname, 'newname')
        cdef:
            char* _existing = existing
            char* _newname = newname
        
        with nogil:
            # 将现有路径和新名称一起提交，失败时没有文件内容复制步骤。
            ret = ceph_link(self.cluster, _existing, _newname)
        if ret < 0:
            raise make_ex(ret, "error in link")    
    
    # 按给定容量读取符号链接中保存的原始字节。
    def readlink(self, path, size) -> bytes:
        """
        Read a symbolic link.
      
        :param path: the path to the symlink to read
        :param size: the length of the buffer
        :returns: buffer to hold the path of the file that the symlink points to.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')

        cdef:
            char* _path = path
            int64_t _size = size
            char *buf = NULL

        try:
            # 按字节数分配输出空间，绑定不循环探测实际长度。
            buf = <char *>realloc_chk(buf, _size)
            with nogil:
                # 读取链接内容而不打开目标文件。
                ret = ceph_readlink(self.cluster, _path, buf, _size)
            if ret < 0:
                raise make_ex(ret, "error in readlink")
            # 只按返回长度切片，结果占满缓冲区时此处不会再次读取。
            return buf[:ret]
        finally:
            # 内容复制完成或读取失败后归还内存。
            free(buf)

    # 在父目录描述符下读取链接文本。
    def readlinkat(self, dirfd, relpath, size) -> bytes:
        self.require_state("mounted")

        # 父目录决定相对名称的起点，size 决定本次最多接收多少字节。
        if not isinstance(dirfd, int):
            raise TypeError('"dirfd" must be of type int')
        if not isinstance(size, int):
            raise TypeError('"size" must be of type int')

        relpath = cstr(relpath, 'relpath')
        cdef:
            int _dirfd = dirfd
            char* _relpath = relpath
            int64_t _size = size
            char *buf = NULL

        try:
            # 树复制用先前查到的链接长度申请空间。
            buf = <char *>realloc_chk(buf, _size)
            with nogil:
                # 名称可能在查属性后变化，读取错误直接传给调用方。
                ret = ceph_readlinkat(self.cluster, _dirfd, _relpath, buf, _size)
            if ret < 0:
                raise make_ex(ret, f"error in readlinkat: {relpath.decode('utf-8')}")
            # 按实际返回量复制链接文本，不依赖结尾零字节。
            return buf[:ret]
        finally:
            # 释放本次读取独占的缓冲区。
            free(buf)

    # 移除给定名称，其他硬链接仍可引用同一对象。
    def unlink(self, path):
        """
        Removes a file, link, or symbolic link.  If the file/link has multiple links to it, the
        file will not disappear from the namespace until all references to it are removed.
        
        :param path: the path of the file or link to unlink.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')
        cdef char* _path = path
        with nogil:
            # 直接提交目录项删除，失败时附上原路径。
            ret = ceph_unlink(self.cluster, _path)
        if ret < 0:
            raise make_ex(ret, "error in unlink: {}".format(path.decode('utf-8')))

    # 从父目录描述符出发删除子项。
    def unlinkat(self, dirfd, relpath, flags):
        self.require_state("mounted")

        relpath = cstr(relpath, 'relpath')
        cdef:
            int dirfd_ = dirfd
            char* relpath_ = relpath
            int flags_ = flags

        with nogil:
            # 树删除传零移除普通项，传 AT_REMOVEDIR 请求删除目录。
            ret = ceph_unlinkat(self.cluster, dirfd_, relpath_, flags_)
        # 非空目录错误可由外层遍历单独捕获。
        if ret < 0:
            raise make_ex(ret, f"error in unlinkat: {relpath.decode('utf-8')}")

    # 用一次重命名请求变更目录项位置。
    def rename(self, src, dst):
        """
        Rename a file or directory.
        
        :param src: the path to the existing file or directory.
        :param dst: the new name of the file or directory.
        """
        
        self.require_state("mounted")

        # 同时保留源和目标字节串，避免原生调用期间指针失效。
        src = cstr(src, 'source')
        dst = cstr(dst, 'destination')

        cdef:
            char* _src = src
            char* _dst = dst

        with nogil:
            # 将两端交给客户端统一处理，失败消息保留两个路径。
            ret = ceph_rename(self.cluster, _src, _dst)
        if ret < 0:
            raise make_ex(ret, "error in rename {} to {}".format(src.decode(
                          'utf-8'), dst.decode('utf-8')))

    # 异步提交 MDS 命令，最终状态通过 result.complete 交付。
    def mds_command2(self, result, mds_spec, args, input_data=None, one_shot=False):
        """
        :param: result: a completion object with a complete method accepting an integer rc, bytes output, and bytes error output
        :param: mds_spec: the identity of one or more MDS to send the command to (e.g. "*" or "fsname:0")
        :param: args: the JSON-encoded MDS command
        :param: input_data: optional input data to the command
        :param: one_shot: optional boolean indicating if the command should only be tried/sent once
        :returns: 0 if command is/will be sent or an exception is raised
        """

        # 省略附加输入时传递长度为零的缓冲区。
        if input_data is None:
            input_data = ""

        mds_spec = cstr(mds_spec, 'mds_spec')
        args = cstr(args, 'args')
        input_data = cstr(input_data, 'input_data')

        cdef:
            char *_mds_spec = opt_str(mds_spec)
            # 整段命令作为单元素参数表，命令数与附加输入字节数分开计算。
            char **_cmd = to_bytes_array([args])
            size_t _cmdlen = 1

            char *_inbuf = input_data
            size_t _inbuf_len = len(input_data)

            # 远端会话重置时，Client 以 EPIPE 结束该连接上的一次性命令，重发其余在途命令。
            int _one_shot = one_shot


        try:
            # 提交前额外持有结果对象，防止调用返回后回调只剩悬空指针。
            ref.Py_INCREF(result)
            with nogil:
                # 库复制命令和输入，绑定提交成功返回 None，已选目标的子请求全部结束后由回调归还引用。
                ret = ceph_mds_command2(self.cluster, _mds_spec,
                                        <const char **>_cmd, _cmdlen,
                                        <const char*>_inbuf, _inbuf_len,
                                        _one_shot,
                                        completion_callback,
                                        <void*>result)
            # 如所有目标均被标记为滞后，Client 同步返回 -ENOENT，不会回调，额外引用由提交方归还。
            if ret != 0:
                ref.Py_DECREF(result)
                raise make_ex(ret, "error in mds_command2")
        finally:
            # 指针表仅供提交时读取，异步完成不再依赖它。
            free(_cmd)

    # 同步等待 MDS 命令并返回状态、二进制输出和文本说明。
    def mds_command(self, mds_spec, args, input_data):
        """
        :returns: 3-tuple of output status int, output status string, output data
        """
        mds_spec = cstr(mds_spec, 'mds_spec')
        args = cstr(args, 'args')
        input_data = cstr(input_data, 'input_data')

        cdef:
            char *_mds_spec = opt_str(mds_spec)
            # 把编码后的命令作为一个参数，附加输入按字节长度传递。
            char **_cmd = to_bytes_array([args])
            size_t _cmdlen = 1

            char *_inbuf = input_data
            size_t _inbuf_len = len(input_data)

            # 两个输出分别由库回填地址和长度，初始都为空。
            char *_outbuf = NULL
            size_t _outbuf_len = 0
            char *_outs = NULL
            size_t _outs_len = 0

        try:
            with nogil:
                # 释放 GIL 等待命令完成，返回码随后作为结果的一部分保留。
                ret = ceph_mds_command(self.cluster, _mds_spec,
                                       <const char **>_cmd, _cmdlen,
                                       <const char*>_inbuf, _inbuf_len,
                                       &_outbuf, &_outbuf_len,
                                       &_outs, &_outs_len)
            # 只解码状态文本，数据输出按长度原样复制。
            my_outs = decode_cstr(_outs[:_outs_len])
            my_outbuf = _outbuf[:_outbuf_len]
            # 正常转换后分别归还两段非空输出，解码异常会跳过这里。
            if _outs_len:
                ceph_buffer_free(_outs)
            if _outbuf_len:
                ceph_buffer_free(_outbuf)
            # 即使命令返回失败码也按此顺序交回结果，供调用方解释。
            return (ret, my_outbuf, my_outs)
        finally:
            # 命令参数表由绑定分配，在异常路径同样释放。
            free(_cmd)

    # 设置挂载上下文的创建权限掩码，当前原生实现返回刚传入的值。
    def umask(self, mode) :
        self.require_state("mounted")
        cdef:
            mode_t _mode = mode
        with nogil:
            # 掩码影响后续创建操作，这里没有逐个修改已有文件。
            ret = ceph_umask(self.cluster, _mode)
        if ret < 0:
            raise make_ex(ret, "error in umask")
        return ret

    # 按位置基准调整客户端文件句柄的当前偏移。
    def lseek(self, fd, offset, whence):
        """
        Set the file's current position.
 
        :param fd: the file descriptor of the open file to read from.
        :param offset: the offset in the file to read from.  If this value is negative, the
                       function reads from the current offset of the file descriptor.
        :param whence: the flag to indicate what type of seeking to performs:SEEK_SET, SEEK_CUR, SEEK_END
        """     
        self.require_state("mounted")
        # 描述符、带符号字节偏移和定位基准均按整数接收。
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        if not isinstance(whence, int):
            raise TypeError('whence must be an int')

        cdef:
            int _fd = fd
            int64_t _offset = offset
            int64_t _whence = whence

        with nogil:
            # 由客户端根据基准计算新位置，后续负偏移读写会使用句柄位置。
            ret = ceph_lseek(self.cluster, _fd, _offset, _whence)

        # 负值表示定位失败，零是有效的文件起点。
        if ret < 0:
            raise make_ex(ret, "error in lseek")

        return ret      

    # 按整秒更新路径对象的访问和修改时间。
    def utime(self, path, times=None):
        """
        Set access and modification time for path

        :param path: file path for which timestamps have to be changed
        :param times: if times is not None, it must be a tuple (atime, mtime)
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        # 非空输入须为元组，前两项依次提供整数访问秒数和修改秒数。
        if times:
            if not isinstance(times, tuple):
                raise TypeError('times must be a tuple')
            if not isinstance(times[0], int):
                raise TypeError('atime must be an int')
            if not isinstance(times[1], int):
                raise TypeError('mtime must be an int')
        # 默认用同一次时钟采样填充两个时间。
        actime = modtime = int(time.time())
        # 提供真值元组时覆盖默认值，空元组会保留当前时间。
        if times:
            actime = times[0]
            modtime = times[1]

        cdef:
            char *pth = path
            utimbuf buf = utimbuf(actime, modtime)
        with nogil:
            # 按 utimbuf 的字段顺序向客户端提交两个时间。
            ret = ceph_utime(self.cluster, pth, &buf)
        if ret < 0:
            raise make_ex(ret, "error in utime {}".format(path.decode('utf-8')))

    # 通过打开的描述符更新整秒时间。
    def futime(self, fd, times=None):
        """
        Set access and modification time for a file pointed by descriptor

        :param fd: file descriptor of the open file
        :param times: if times is not None, it must be a tuple (atime, mtime)
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 有显式时间时检查元组及两个整数秒值。
        if times:
            if not isinstance(times, tuple):
                raise TypeError('times must be a tuple')
            if not isinstance(times[0], int):
                raise TypeError('atime must be an int')
            if not isinstance(times[1], int):
                raise TypeError('mtime must be an int')
        # 两个默认时间来自同一秒，显式输入按访问、修改顺序覆盖。
        actime = modtime = int(time.time())
        if times:
            actime = times[0]
            modtime = times[1]

        cdef:
            int _fd = fd
            utimbuf buf = utimbuf(actime, modtime)
        with nogil:
            # 通过文件句柄定位，避免再次解析路径。
            ret = ceph_futime(self.cluster, _fd, &buf)
        if ret < 0:
            raise make_ex(ret, "error in futime")

    # 用微秒结构提交路径时间，并可选择是否跟随符号链接。
    def utimes(self, path, times=None, follow_symlink=True):
        """
        Set access and modification time for path

        :param path: file path for which timestamps have to be changed
        :param times: if times is not None, it must be a tuple (atime, mtime)
        :param follow_symlink: perform the operation on the target file if @path
                               is a symbolic link (default)
        """

        self.require_state("mounted")
        path = cstr(path, 'path')
        # 非空时间元组的两项可为整数或浮点秒数。
        if times:
            if not isinstance(times, tuple):
                raise TypeError('times must be a tuple')
            if not isinstance(times[0], (int, float)):
                raise TypeError('atime must be an int or a float')
            if not isinstance(times[1], (int, float)):
                raise TypeError('mtime must be an int or a float')
        # 默认取同一时刻，显式元组则分别取访问和修改时间。
        actime = modtime = time.time()
        if times:
            actime = float(times[0])
            modtime = float(times[1])

        cdef:
            char *pth = path
            # 把小数秒转换到微秒字段，数组顺序与原生接口一致。
            timeval *buf = [to_timeval(actime), to_timeval(modtime)]
        # 跟随时更新目标对象的两个时间。
        if follow_symlink:
            with nogil:
                ret = ceph_utimes(self.cluster, pth, buf)
        else:
            with nogil:
                # 否则只更改链接本身的时间。
                ret = ceph_lutimes(self.cluster, pth, buf)
        if ret < 0:
            raise make_ex(ret, "error in utimes {}".format(path.decode('utf-8')))

    # 固定不跟随末级链接并复用微秒转换。
    def lutimes(self, path, times=None):
        """
        Set access and modification time for a file. If the file is a symbolic
        link do not follow to the target.

        :param path: file path for which timestamps have to be changed
        :param times: if times is not None, it must be a tuple (atime, mtime)
        """
        self.utimes(path, times=times, follow_symlink=False)

    # 通过文件描述符提交微秒精度的时间结构。
    def futimes(self, fd, times=None):
        """
        Set access and modification time for a file pointer by descriptor

        :param fd: file descriptor of the open file
        :param times: if times is not None, it must be a tuple (atime, mtime)
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 非空元组须给出两个数值时间戳。
        if times:
            if not isinstance(times, tuple):
                raise TypeError('times must be a tuple')
            if not isinstance(times[0], (int, float)):
                raise TypeError('atime must be an int or a float')
            if not isinstance(times[1], (int, float)):
                raise TypeError('mtime must be an int or a float')
        # 默认共享一次时钟采样，显式值先统一为浮点秒。
        actime = modtime = time.time()
        if times:
            actime = float(times[0])
            modtime = float(times[1])

        cdef:
            int _fd = fd
            # 依次构造访问和修改时间的 timeval。
            timeval *buf = [to_timeval(actime), to_timeval(modtime)]
        with nogil:
                # 对打开的文件应用两个时间，负返回值转为异常。
                ret = ceph_futimes(self.cluster, _fd, buf)
        if ret < 0:
            raise make_ex(ret, "error in futimes")

    # 通过描述符更新访问和修改时间，原生结构采用纳秒字段。
    def futimens(self, fd, times=None):
        """
        Set access and modification time for a file pointer by descriptor

        :param fd: file descriptor of the open file
        :param times: if times is not None, it must be a tuple (atime, mtime)
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')
        # 显式元组的两项仍按秒解释，可带小数。
        if times:
            if not isinstance(times, tuple):
                raise TypeError('times must be a tuple')
            if not isinstance(times[0], (int, float)):
                raise TypeError('atime must be an int or a float')
            if not isinstance(times[1], (int, float)):
                raise TypeError('mtime must be an int or a float')
        # 未提供时间时两项采用同一当前时刻。
        actime = modtime = time.time()
        if times:
            actime = float(times[0])
            modtime = float(times[1])

        cdef:
            int _fd = fd
            # 浮点秒换算为纳秒字段，精度仍受输入浮点数限制。
            timespec *buf = [to_timespec(actime), to_timespec(modtime)]
        with nogil:
                # 将两项时间作为一组交给文件句柄接口。
                ret = ceph_futimens(self.cluster, _fd, buf)
        if ret < 0:
            raise make_ex(ret, "error in futimens")

    # 在父目录下按解析标志更新子项的两个时间。
    def utimensat(self, fd, relpath, times, flags):
        """
        Set access and modification time for a file pointer by descriptor

        :param fd: file descriptor of the open file
        :param relpath: path relative to file descriptor
        :param times: if times is not None, it must be a tuple (atime, mtime)
        :param flags: int value that can be used to set AT_* modifier flags
                      (AT_SYMLINK_NOFOLLOW)
        """
        self.require_state("mounted")

        # 先检查目录描述符和决定链接行为的标志。
        if not isinstance(fd, int):
            raise TypeError('"fd" must be an int')
        if not isinstance(flags, int):
            raise TypeError('"flags" must be an int')

        # 此入口要求显式时间元组，没有自动取当前时间的分支。
        if not isinstance(times, tuple):
            raise TypeError('times must be a tuple')
        if not isinstance(times[0], (int, float)):
            raise TypeError('atime must be an int or a float')
        if not isinstance(times[1], (int, float)):
            raise TypeError('mtime must be an int or a float')

        # 输入是以秒为单位的时间戳，先转换为浮点值。
        ac_time = float(times[0])
        mod_time = float(times[1])

        relpath = cstr(relpath, 'relpath')
        cdef:
            int _fd = fd
            char* _relpath = relpath
            # 按访问时间在前、修改时间在后的顺序填入纳秒结构。
            timespec* _times = [to_timespec(ac_time), to_timespec(mod_time)]
            int _flags = flags

        with nogil:
            # 属性复制传入不跟随标志，避免改动符号链接目标。
            ret = ceph_utimensat(self.cluster, _fd, _relpath, _times, _flags)

        if ret < 0:
            raise make_ex(ret, "error in utimensat")

    # 查询打开文件所在数据池的复制参数。
    def get_file_replication(self, fd):
        """
        Get the file replication information from an open file descriptor.

        :param fd: the open file descriptor referring to the file to get
                   the replication information of.
        """
        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')

        cdef:
            int _fd = fd

        with nogil:
            # 由描述符查找文件布局对应的池，负值表示查询错误。
            ret = ceph_get_file_replication(self.cluster, _fd)
        if ret < 0:
            raise make_ex(ret, "error in get_file_replication")

        return ret

    # 通过路径解析文件布局后查询复制参数。
    def get_path_replication(self, path):
        """
        Get the file replication information given the path.

        :param path: the path of the file/directory to get the replication information of.
        """
        self.require_state("mounted")
        path = cstr(path, 'path')

        cdef:
            char* _path = path

        with nogil:
            # 返回值描述池配置，不能用作文件条带数。
            ret = ceph_get_path_replication(self.cluster, _path)
        if ret < 0:
            raise make_ex(ret, "error in get_path_replication")

        return ret

    # 将可读的池名称解析为数字编号。
    def get_pool_id(self, pool_name):
        """
        Get the id of the named pool.

        :param pool_name: the name of the pool.
        """

        self.require_state("mounted")
        pool_name = cstr(pool_name, 'pool_name')

        cdef:
            char* _pool_name = pool_name

        with nogil:
            # 查找失败时抛错，非负编号可用于后续池查询。
            ret = ceph_get_pool_id(self.cluster, _pool_name)
        if ret < 0:
            raise make_ex(ret, "error in get_pool_id")

        return ret

    # 按已知池编号查询复制参数。
    def get_pool_replication(self, pool_id):
        """
        Get the pool replication factor.

        :param pool_id: the pool id to look up
        """

        self.require_state("mounted")
        if not isinstance(pool_id, int):
            raise TypeError('pool_id must be an int')

        cdef:
            int _pool_id = pool_id

        with nogil:
            # 将池编号直接交给库，无须先打开文件。
            ret = ceph_get_pool_replication(self.cluster, _pool_id)
        if ret < 0:
            raise make_ex(ret, "error in get_pool_replication")

        return ret

    def debug_get_fd_caps(self, fd):
        """
        Get the capabilities currently issued to the client given the fd.

        :param fd: the file descriptor to get issued
        """

        self.require_state("mounted")
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')

        cdef:
            int _fd = fd

        with nogil:
            ret = ceph_debug_get_fd_caps(self.cluster, _fd)
        if ret < 0:
            raise make_ex(ret, "error in debug_get_fd_caps")

        return ret

    def debug_get_file_caps(self, path):
        """
        Get the capabilities currently issued to the client given the path.

        :param path: the path of the file/directory to get the capabilities of.
        """

        self.require_state("mounted")
        path = cstr(path, 'path')

        cdef:
            char* _path = path

        with nogil:
            ret = ceph_debug_get_file_caps(self.cluster, _path)
        if ret < 0:
            raise make_ex(ret, "error in debug_get_file_caps")

        return ret

    # 取得归还客户端能力的时限，供上层安排委托回收。
    def get_cap_return_timeout(self):
        """
        Get the amount of time that the client has to return caps

        In the event that a client does not return its caps, the MDS may blocklist
        it after this timeout. Applications should check this value and ensure
        that they set the delegation timeout to a value lower than this.
        """

        self.require_state("mounted")

        with nogil:
            # 原生接口按秒返回 MDS 映射中的会话自动关闭时限，未挂载时返回零。
            ret = ceph_get_cap_return_timeout(self.cluster)
        if ret < 0:
            raise make_ex(ret, "error in get_cap_return_timeout")

        return ret

    # 原生接口直接访问客户端，调用方应在初始化完成后、挂载前设置标识。
    def set_uuid(self, uuid):
        """
        Set ceph client uuid. Must be called before mount.

        :param uuid: the uuid to set
        """

        uuid = cstr(uuid, 'uuid')

        cdef:
            char* _uuid = uuid

        with nogil:
            # 直接交给原生上下文，此处没有阶段检查或返回码转换。
            ceph_set_uuid(self.cluster, _uuid)

    # 在客户端初始化后、挂载前设置会话超时，区别于等待挂载完成的时限。
    def set_session_timeout(self, timeout):
        """
        Set ceph client session timeout. Must be called before mount.

        :param timeout: the timeout to set
        """

        # 这里只验证整数类型，没有自行拒绝负值。
        if not isinstance(timeout, int):
            raise TypeError('timeout must be an int')

        cdef:
            int _timeout = timeout

        with nogil:
            # 原生设置入口没有向这里返回成功状态。
            ceph_set_session_timeout(self.cluster, _timeout)

    # 查询已打开文件的实际布局，随后补充数据池名称。
    def get_layout(self, fd):
        """
        Get the file layout from an open file descriptor.

        :param fd: the open file descriptor referring to the file to get the layout of.
        """

        # 绑定只验证描述符类型，挂载状态和文件有效性由库检查。
        if not isinstance(fd, int):
            raise TypeError('fd must be an int')

        cdef:
            int _fd = fd
            # 条带单元以字节计，stripe_count 为 1 时 Striper 改用对象大小切分，查询值仍取自布局。
            int stripe_unit
            # 条带数表示一轮覆盖的对象数量，与副本数无关。
            int stripe_count
            # 单个对象的布局容量按字节计，决定何时切换到下一组对象。
            int object_size
            # 布局返回数据所在池的编号，名称另行查询。
            int pool_id
            # 池名是第二次查询的输出，缓冲区由绑定分配和释放。
            char *buf = NULL
            # 首次为池名预留 256 字节，空间不足才扩容。
            int buflen = 256
            dict_result = dict()

        with nogil:
            # 库通过 fdescribe_layout 取出布局，这次查询本身不提交对象读写。
            ret = ceph_get_file_layout(self.cluster, _fd, &stripe_unit, &stripe_count, &object_size, &pool_id)
        # 失败时库可能尚未填写输出字段，此处分支却把 stripe_unit 用作错误号。
        if ret < 0:
            raise make_ex(stripe_unit, "error in get_file_layout")
        # 成功后保留四个数值，条带映射由数据路径的 Striper 完成。
        dict_result["stripe_unit"] = stripe_unit
        dict_result["stripe_count"] = stripe_count
        dict_result["object_size"] = object_size
        dict_result["pool_id"] = pool_id

        try:
            # 每轮按当前容量重新申请空间并查询同一描述符的池名。
            while True:
                buf = <char *>realloc_chk(buf, buflen)
                with nogil:
                    # 库会再次查询文件布局并按池编号解析名称。
                    ret = ceph_get_file_pool_name(self.cluster, _fd, buf, buflen)
                # 只有正长度才解码并返回完整字典。
                if ret > 0:
                    dict_result["pool_name"] = decode_cstr(buf)
                    return dict_result
                # 只对容量不足翻倍重试，零和其他错误进入异常分支。
                elif ret == -ERANGE:
                    buflen = buflen * 2
                else:
                    raise make_ex(ret, "error in get_file_pool_name")
        finally:
           # 解码失败或提前返回都要释放池名缓冲区。
           free(buf)


    # 查询文件系统默认数据池，特定文件可能使用不同的布局。
    def get_default_pool(self):
        """
        Get the default pool name and id of cephfs. This returns dict{pool_name, pool_id}.
        """

        cdef:
            char *buf = NULL
            int buflen = 256
            dict_result = dict()

        try:
            # 从 256 字节开始反复查询默认池名。
            while True:
                buf = <char *>realloc_chk(buf, buflen)
                with nogil:
                    # 由库先取默认池编号再解析名称。
                    ret = ceph_get_default_data_pool_name(self.cluster, buf, buflen)
                # 正长度时保留名称，退出循环后继续复用原始字节串。
                if ret > 0:
                    dict_result["pool_name"] = decode_cstr(buf)
                    break
                # 只有 ERANGE 允许扩大缓冲区再查。
                elif ret == -ERANGE:
                    buflen = buflen * 2
                else:
                    raise make_ex(ret, "error in get_default_data_pool_name")

            with nogil:
                # 在释放名称存储前反查池编号，组合成与布局查询一致的池字段。
                ret = ceph_get_pool_id(self.cluster, buf)
            # 编号查询失败时不返回只有名称的部分结果。
            if ret < 0:
                raise make_ex(ret, "error in get_pool_id")
            dict_result["pool_id"] = ret
            return dict_result

        finally:
           # 两次查询共用的缓冲区在最后统一回收。
           free(buf)

    # 按入口类型选择整树遍历或单次删除。
    def rmtree(self, trash_path, should_cancel=lambda: False, suppress_errors=False):
        '''
        Delete entire file hierarchy present under trash_path when trash_path is
        a dir. Do this deletion using depth-first (to prevent excessive memory
        consumption) and non-recursive (to prevent hitting Python's max recursion
        limit error) approach.

        If trash_path is a path to regfile, symlink or something else, delete
        them and return.
        '''
        # st_b = stat buffer
        # stat 的第二个参数是跟随开关，这个非零常量在此会启用链接跟随。
        st_b = self.stat(trash_path, AT_SYMLINK_NOFOLLOW)
        # 查询结果为目录时才创建遍历栈，取消和错误策略由工作对象保存。
        if stat.S_ISDIR(st_b.st_mode):
            unlink_tree_worker = UnlinkTreeWorker(self, trash_path,
                                                  should_cancel,
                                                  suppress_errors)
            # 同步执行遍历，已经删除的条目不会因后续取消而恢复。
            unlink_tree_worker.start()
        else:
            try:
                # 非目录直接删除原路径，此分支没有应用遍历的错误抑制选项。
                self.unlink(trash_path)
                return
            # 单项删除失败时记录后继续抛给调用者。
            except Exception as e:
                log.info('Following exception occurred while unlinking '
                         f'file at path {trash_path}: {e}')
                raise

    # 按源项类型复制目录、普通文件或链接，可选保留源属性。
    def cptree(self, src_path, dst_path, should_sync_attrs=False,
               cp_src_dir=True, should_cancel=False, suppress_errors=False):
        '''
        Copy entire file hierarchy under src using depth-first (to prevent
        excessive memory consumption) and non-recursive (to prevent hitting
        Python's max recursion limit error) approach.

        If src is regfile, symlink or something else, copy it to dst and return.
        '''
        # 将源路径统一为字节串，后续与目录项返回的字节名称拼接。
        if isinstance(src_path, str):
            src_path = src_path.encode('utf-8')
        else:
            assert isinstance(src_path, bytes)

        # 目标路径同样要求文本或字节串。
        if isinstance(dst_path, str):
            dst_path = dst_path.encode('utf-8')
        else:
            assert isinstance(dst_path, bytes)

        # 未指定取消检查时补上始终继续的可调用对象。
        if not should_cancel:
            should_cancel = lambda: False

        # stx_b = statx buffer
        # 此处 statx 直接接收标志位，分类依据是链接本身的类型。
        stx_b = self.statx(src_path, CEPH_STATX_MODE, AT_SYMLINK_NOFOLLOW)
        # 目录交给显式栈遍历，是否创建源目录这一层由 cp_src_dir 决定。
        if stat.S_ISDIR(stx_b['mode']):
            cptree_worker = CptreeWorker(
                self, src_path, dst_path, should_sync_attrs, cp_src_dir,
                should_cancel, suppress_errors)

            # 在当前调用中完成遍历，异常可能留下已复制的子树。
            cptree_worker.start()
        # 普通文件拆出父目录和末级名称，目标参数按目录解释。
        elif stat.S_ISREG(stx_b['mode']):
            src_dir = os.path.dirname(src_path)
            src_file_name = os.path.basename(src_path)

            # 分别打开两侧目录，后续按同一名称相对定位。
            src_fd = self.open(src_dir, os.O_RDONLY | os.O_DIRECTORY, 0o755)
            dst_fd = self.open(dst_path, os.O_RDONLY | os.O_DIRECTORY, 0o755)

            # 辅助函数负责文件描述符，这里没有显式关闭传入的两个父目录描述符。
            copy_reg_file(self, src_fd, dst_fd, src_file_name, should_sync_attrs)
        # 符号链接走独立路径以保留原始链接文本。
        elif stat.S_ISLNK(stx_b['mode']):
            src_dir = os.path.dirname(src_path)
            src_link_name = os.path.basename(src_path)

            # 先定位两侧父目录，后续链接操作都相对这些描述符执行。
            src_fd = self.open(src_dir, os.O_RDONLY | os.O_DIRECTORY, 0o755)
            dst_fd = self.open(dst_path, os.O_RDONLY | os.O_DIRECTORY, 0o755)

            # 只复制链接和指定属性，不递归复制链接指向的内容。
            copy_sym_link(self, src_fd, dst_fd, src_link_name, should_sync_attrs)
        else:
            # 其他类型进入异常路径，消息还会读取实例的 src_path 属性。
            raise RuntimeError('expected a directory, regfile or symlink but '
                               f'found something else. src = {self.src_path}')


# 用显式栈先清理子目录，再尝试删除父目录。
class UnlinkTreeWorker:
    '''
    Contains code to delete entire file tree under a directory with a
    depth-first, non-recursive approach along with some helper code.

    Primary focus of this class is to traverse the file hierarchy by operating
    on the stack while using class RmTreeDir for running opendir(), rmdir() and
    unlink() (in a safe way) and recording failures.
    '''

    # 保存本次删除的挂载、根路径和跨层共享的控制选项。
    def __init__(self, fs, trash_path, should_cancel, suppress_errors=False):
        # 所有目录描述符都来自同一客户端实例。
        self.fs = fs
        self.trash_path = trash_path
        # 根目录统一为字节路径，以便与根标记和目录项名称比较。
        if isinstance(self.trash_path, str):
            self.trash_path = self.trash_path.encode('utf-8')

        # 取消回调在切换目录和处理单项之前检查。
        self.should_cancel = should_cancel
        # 错误抑制仅作用于显式判断该选项的分支。
        self.suppress_errors = suppress_errors

        # Stack needed for traversing the file heirarchy under trash_path in
        # depth-first, non-recursive fashion. Each stack member is an instance
        # of class RmtreeDir.
        # 栈中保留从根到当前层的目录游标，返回父层时可继续读取。
        self.stack = deque([])

        # Current directory, dir entries of which are being currently removed.
        # It should always be the directory at the top of stack, it should
        # always be an instance of class RmtreeDir.
        # 尚未进入主循环时没有当前目录。
        self.curr_dir = None

    # 尝试在当前目录下打开子目录，成功才暂停父层扫描。
    def add_dir_to_stack(self, de_name):
        '''
        Add new dir to stack and start traversing it. If it fails, add this
        new dir to current dir's ignorelist since most likely we don't have
        permissions for it.
        '''
        # ensure we are dealing with the dir at the top of the stack.
        # 只有栈顶才能提供新子目录的父描述符。
        assert self.curr_dir is self.stack[-1]

        try:
            # 先构造目录和读取流，构造抛错时栈深不变。
            self.stack.append(RmtreeDir(self.fs, de_name, self.curr_dir.fd))
            return True
        except Error as e:
            # 允许跳过失败时记录无法进入的名称，否则异常结束遍历。
            if self.suppress_errors:
                # add to ignore list, traversal should continue for current dir.
                log.info(f'dir "{de_name}" couldn\'t be opened and therefore '
                          'it can\'t be remvoved. perhaps permissions for it '
                          'are not granted.')
                # 把失败项留在父目录的忽略列表中，回卷后也不再下钻。
                self.curr_dir.add_to_de_ignore_list(de_name)

                # 返回假让调用者继续读取同层其他项。
                return False
            else:
                raise

    # 把未能清空的子目录记到上一层，避免重复尝试。
    def notify_parent_dir(self):
        '''
        Add current dir's name to parent dir's "de_ignore_list". This is
        necessary since parent dir can't be deleted when current dir can't be
        deleted.
        '''
        # ensure we are dealing with the dir at the top of the stack.
        assert self.curr_dir is self.stack[-1]

        # 根层没有需要接收失败通知的父对象。
        if len(self.stack) < 2:
            return
        # 当前层还未出栈，倒数第二项就是父目录。
        parent_dir = self.stack[-2]
        parent_dir.add_to_de_ignore_list(self.curr_dir.name)

    # 深度优先处理目录项，完成一层才把它弹出。
    def start(self):
        '''
        This is where depth-first, non-recursive traversal is done.
        '''
        try:
            # 从客户端工作目录解析起始路径并建立首层游标。
            self.stack.append(RmtreeDir(self.fs, self.trash_path, AT_FDCWD))
        except Exception as e:
            log.error('opening root dir of the file tree failed with exception '
                      f'"{e}", exiting.')
            # 根目录无法打开时没有其他层可继续，抑制错误就直接结束。
            if self.suppress_errors:
                return
            else:
                raise

        # 每轮恢复栈顶目录，栈耗尽表示没有待处理层。
        while self.stack:
            # 取消通过专门异常退出，已删除的内容不会恢复。
            if self.should_cancel():
                raise OpCanceled('rmtree')

            self.curr_dir = self.stack[-1]
            # 暂按本轮可以收尾处理，只有成功下钻才撤销这个判断。
            finished_traversing_curr_dir = True

            # de = directory entry
            # 从保留的游标读取下一项，跳过点目录和已记录的失败项。
            de = self.curr_dir.read_dir()
            # 同层循环持续到没有可处理项或切换到子层。
            while de:
                # 大目录内也逐项检查取消，无须等到下一层。
                if self.should_cancel():
                    raise OpCanceled('rmtree')

                # 目录必须先处理其内容，其他类型可直接移除名称。
                if de.is_dir():
                    # 只有成功入栈才中断当前循环，打开失败且已抑制时继续扫描。
                    if self.add_dir_to_stack(de.d_name):
                        # since adding new dir to stack was successful, stop
                        # traversing the current dir and start traversing
                        # the new dir that has been freshly added to the
                        # stack.
                        finished_traversing_curr_dir = False
                        break
                else:
                    # 用当前目录描述符移除非目录项，并记录是否需要回卷。
                    self.curr_dir.try_unlink(de.d_name, self.suppress_errors)

                # 再读一项，决定继续本层还是进入收尾判断。
                de = self.curr_dir.read_dir()

            # 仍有待处理子层时保留父层游标和栈位置。
            if finished_traversing_curr_dir:
                # 读流失败或存在忽略项时先向上一层记录未完成。
                if self.curr_dir.has_any_fs_op_failed():
                    self.notify_parent_dir()

                # 只有最近一次读取标记为空才尝试删除，最终仍由文件系统核实。
                if self.curr_dir.is_empty:
                    try:
                        # 使用父目录描述符移除当前目录项。
                        self.curr_dir.try_rmdir(self.suppress_errors)
                    # 即使遍历未见内容，快照或并发新增项也可能令目录非空。
                    except ObjectNotEmpty:
                        log.info(f'removing "{self.curr_dir.name}" failed with '
                                  'with ObjectNotEmpty even though dir empty '
                                  'implying it contains a snapshot in its snap'
                                  'dir')
                        # 通知父层保留这个子项，避免重复进入。
                        self.notify_parent_dir()

                # 本层处理结束，下轮继续上一级或结束整棵树。
                self.stack.pop()


# 保存删除遍历中单层目录的定位信息、游标和失败记录。
class RmtreeDir:
    '''
    Holds the path, name and handle of the directory being traversed for
    rmtree() along with some helper code.

    Primary focus of this class is to run rmtree() and unlink() in a safe way
    and record failures to prevent hitting them again in future. It serves as
    helper for class NonRecursiveRmtree.
    '''

    # 相对父目录打开本层并建立逐项读取状态。
    def __init__(self, fs, name, parent_dir_fd=AT_FDCWD):
        # 保存创建描述符的客户端，以便后续相对删除。
        self.fs = fs

        # 根层保存入口路径，子层保存父目录中的名称。
        self.name = name

        # 删除本层自身时仍须从父目录定位。
        self.parent_dir_fd = parent_dir_fd
        # XXX: exception (if) raised in following two lines should be handled by
        # caller based on the context.
        # 只允许打开目录，避免把普通文件当作可下钻层。
        self.fd = self.fs.openat(self.parent_dir_fd, self.name,
                                 os.O_RDONLY | os.O_DIRECTORY, 0o755)
        # 目录流接管描述符的关闭责任，流存活时仍用它定位子项。
        self.handle = self.fs.fdopendir(self.fd)

        # Is this directory empty? It will be set by self.read_dir().
        # 首次读目录前尚无空目录判断。
        self.is_empty = None

        # List of dir entries to be ignored instead of calling rmdir()
        # or unlink() for them.
        # 记录本层无法处理的名称，供后续扫描跳过。
        self.de_ignore_list = []

        # Indicates whether an error occured during call to readdir().
        # 读流失败独立于具体子项失败，也要向父层报告。
        self.has_readdir_failed = False

        # If a dir entry has been removed and readdir() returns None,
        # rewinddir() should be called since POSIX doesn't guarantee
        # anything regarding behaviour of readdir() when readdir() and
        # unlink()/rmdir() calls are interleaved. Whenever calls to
        # unlink()/rmdir() are made, reading dir might've to be
        # restarted.
        # 标记本层发生过删除，供读取循环决定是否回卷。
        self.de_has_been_removed = False

    # 直接返回所保存的名称，字节名称在这里没有解码。
    def __str__(self):
        return self.name

    # 记录后续读取需要略过的失败名称。
    def add_to_de_ignore_list(self, de_name):
        self.de_ignore_list.append(de_name)

    # 使读错误在本层遍历结束时仍可被发现。
    def set_readdir_error(self):
        self.has_readdir_failed = True

    # 按原始名称判断是否曾记录该项失败。
    def should_skip_d_name(self, de_name):
        return de_name in self.de_ignore_list

    # 读目录失败和子项失败都会影响父层清理。
    def has_any_fs_op_failed(self):
        return self.has_readdir_failed or len(self.de_ignore_list) > 0

    # 从当前游标返回一个可处理项，同时更新本轮空目录判断。
    def read_dir(self):
        '''
        Read this dir, return a dentry besides . and .. and ignorelist-ed
        dentries.

        If a dentry was removed and return value of readdir() is None, rewind
        the dir and staring read the dir again.
        '''
        # Assuming True for now, if it's not empty it will be set to
        # False by the following loop.
        # 每次调用都重新假设为空，遇到非点目录项再修正。
        self.is_empty = True

        try:
            # 先取当前游标的下一项，若立即结束则不进入回卷判断。
            de = self.fs.readdir(self.handle)
            # 每轮跳过一个特殊项或返回一个可处理项。
            while de:
                # 跳过自身与父目录，防止沿它们重复遍历。
                if de.d_name in (b'.', b'..'):
                    pass
                # 忽略项仍然占有名称，因此目录不能视为空。
                elif de.d_name in self.de_ignore_list:
                    self.is_empty = False
                else:
                    # 找到可处理项就交给上层，游标留待下次继续。
                    self.is_empty = False
                    return de

                # 只有跳过条目后才会执行这次读取和后面的删除标记检查。
                de = self.fs.readdir(self.handle)
                # 此处检查删除标记，并没有要求刚才的读取已到末尾。
                if self.de_has_been_removed:
                    log.debug('rewinding and restarting reading current dir '
                              f'"{self.name}", since a dentry has been '
                              'removed.')
                    # 回卷后丢弃先前预读的项，从头确认目录内容。
                    self.handle.rewinddir()
                    # reset de_has_been_removed flag
                    # 消耗本轮删除标记，避免无新删除时反复回卷。
                    self.de_has_been_removed = False

                    # 从重置后的起点取出新的循环输入。
                    de = self.fs.readdir(self.handle)
        # 捕获绑定错误后只记录失败，隐式返回 None。
        except Error as e:
            log.error(f'Exception occured: "{e}"')
            self.set_readdir_error()

    # 从父目录移除当前目录，非空错误单独交给遍历层。
    def try_rmdir(self, suppress_errors=False):
        '''
        Remove given directory. If that fails because its not empty, raise the
        exception, the caller should handle it.

        In case of a failure for some other reason, add it to the ignorelist
        and tell caller whether to continue or break loop based through the
        return value.
        '''
        # 遍历入口为字面根路径时保留根目录本身。
        if self.name == b'/':
            return

        try:
            # 用目录删除标志区分普通名称移除。
            self.fs.unlinkat(self.parent_dir_fd, self.name, AT_REMOVEDIR)

            # 成功标记写在当前层对象上，没有直接修改父层的回卷状态。
            self.de_has_been_removed = True
        # 非空情况总是向上抛出，由外层通知父目录。
        except ObjectNotEmpty:
            # XXX: push this dir to stack, done in the caller method
            raise
        except Error as e:
            log.error('Following exception occured while calling rmdir() for '
                      f'dir "{self.name}": "{e}"')
            # 其他错误把当前名称记入本层忽略列表。
            self.add_to_de_ignore_list(self.name)

            # 未要求抑制时保留原异常。
            if not suppress_errors:
                raise

    # 相对本层目录移除一个非目录项。
    def try_unlink(self, de_name, suppress_errors=False):
        '''
        Unlink given file and add it to the ignore list if that fails.
        '''
        try:
            # 零标志让 unlinkat 移除名称而不按目录处理。
            self.fs.unlinkat(self.fd, de_name, 0)
            # 成功后为下一次读取留下目录已变化的标记。
            self.de_has_been_removed = True
        except Error as e:
            log.error('Following exception occured while calling unlink() for '
                      f'file "{de_name}": "{e}"')
            # 失败名称加入忽略列表，后续回卷可绕开它。
            self.add_to_de_ignore_list(de_name)

            # 只有允许忽略时才继续扫描其余项。
            if not suppress_errors:
                raise


# following code includes cptree() and related helper methods.

# 通过成对的源和目标目录维护非递归复制进度。
class CptreeWorker:
    '''
    Contains code to non-recursively copy a file hierarchy present under a
    given path with a depth-first approach. And while doing so, handle
    case where a dir can't be copied due to permission issue.
    '''

    # 在创建目标项前记录路径并检查可能的自复制。
    def __init__(self, fs, src_path, dst_path, should_sync_attrs=False,
                 cp_src_dir=False, should_cancel=lambda: False,
                 suppress_errors=False):
        # 两侧目录都使用这一个挂载上下文。
        self.fs = fs

        # source and destination path passed by the user.
        # 源路径提供遍历起点，目标路径提供放置副本的目录。
        self.src_path = src_path
        self.dst_path = dst_path
        # 检查失败时尚未创建首层目录。
        self._do_sanity_check_for_paths()

        # in case of subvolume snap clone, src's UUID dir is not copied, only
        # its contents are copied to dst's UUID dir. This param is meant for
        # indicating this.
        # 决定是否在目标下再建立源根目录这一层。
        self.cp_src_dir = cp_src_dir

        # set attrs on dst files to same as src files.
        # 控制常规属主、模式和时间的同步，加密属性另行复制。
        self.should_sync_attrs = should_sync_attrs

        # 取消回调在目录遍历中检查，单个文件的复制循环不检查它。
        self.should_cancel = should_cancel
        # 允许跳过部分目录打开错误，文件复制异常仍可直接传播。
        self.suppress_errors = suppress_errors

        # Stack needed for traversing/copying file hierarchy in non-recursive,
        # depth-first fashion.
        # 每个栈项维护同一层的源游标和目标目录描述符。
        self.stack = deque([])

        # Current dir that is being copied. It should always be topmost entry of
        # stack.
        # 首层入栈后才选出当前处理对象。
        self.curr_dir = None

    # 依据路径字节串排除部分自复制情况，不解析实际 inode 关系。
    def _do_sanity_check_for_paths(self):
        # 直接拒绝以根目录作为复制源。
        if self.src_path == b'/':
            raise PermissionError(1, 'can\'t copy dir into itself')

        # check if self.src_path is ancestor of self.dst_path.
        # 添加斜杠以区分源目录名与仅有相同前缀的名字。
        src_path_comp = self.src_path + b'/'
        # 实际采用子串匹配，没有规范化路径或解析符号链接。
        if src_path_comp in self.dst_path:
            raise PermissionError(1, 'can\'t copy dir into itself')

    # 尝试把本层失败记录传给父层。
    def notify_parent_dir(self):
        '''
        Add current dir's name to parent dir's "de_ignore_list". This is
        necessary since parent dir can't be copied when current dir can't be
        copied.
        '''
        # ensure we are dealing with the dir at the top of the stack.
        assert self.curr_dir is self.stack[-1]

        # 复制根没有栈内父层，直接结束通知。
        if len(self.stack) < 2:
            return

        # 出栈之前从倒数第二项取得父目录对象。
        parent_dir = self.stack[-2]
        # 此处读取 name，但下方 CptreeDir 构造函数只保存了两侧相对路径。
        parent_dir.add_to_de_ignore_list(self.curr_dir.name)

    # 为同名子项创建下一层源和目标目录对。
    def add_dir_to_stack(self, de_name):
        '''
        Add new dir to stack and start traversing it. If it fails, add this
        new dir to current dir's ignorelist since most likely we don't have
        permissions for it.
        '''
        # ensure we are dealing with the dir at the top of the stack.
        assert self.curr_dir is self.stack[-1]

        try:
            # 子层沿用父层两侧描述符和属性策略，构造成功才入栈。
            self.stack.append(CptreeDir(self.fs, de_name, de_name,
                                        self.curr_dir,
                                        should_sync_attrs=self.should_sync_attrs))
            return True
        except Error as e:
            # 抑制目录错误时跳过当前子树，不撤销可能已经创建的目标项。
            if self.suppress_errors:
                # add to ignore list, traversal should continue for current dir.
                log.info(f'dir "{de_name}" couldn\'t be opened and therefore '
                          'it can\'t be removed. perhaps permissions for it '
                          'are not granted.')
                # 把失败名称记在当前父层，后续遍历可识别未完成项。
                self.curr_dir.add_to_de_ignore_list(de_name)

                # 返回假让父层继续取下一个目录项。
                return False
            else:
                raise

    # 先确定目标根位置，再逐层复制并在离开目录前恢复属性。
    def start(self):
        # initiate stack with first entry
        try:
            # 复制源根时在目标路径后追加源目录末级名称。
            if self.cp_src_dir:
                src_dir_name = os.path.basename(self.src_path)
                dst_path = os.path.join(self.dst_path, src_dir_name)
            else:
                # 只复制内容时直接使用已有目标目录。
                dst_path = self.dst_path
            # 首层没有父对象，由入口选项决定是否建目录。
            self.stack.append(CptreeDir(self.fs, self.src_path, dst_path,
                                        parent_dir=None,
                                        should_sync_attrs=self.should_sync_attrs,
                                        cp_src_dir=self.cp_src_dir))
        # 首层初始化失败时可能已在目标端创建目录。
        except Exception as e:
            log.error('opening root dir of the file tree failed with exception '
                      f'"{e}", exiting.')
            # 允许抑制时结束整次复制，否则把初始化异常交给调用方。
            if self.suppress_errors:
                return
            else:
                raise

        # 每轮处理当前最深的一对目录，直到全部出栈。
        while self.stack:
            # 取消只终止后续遍历，不移除已经生成的副本。
            if self.should_cancel():
                raise OpCanceled('cptree')

            self.curr_dir = self.stack[-1]
            # 默认本层可收尾，成功进入子层后再暂停。
            finished_copying_curr_dir = True

            # de = directory entry
            # 只扫描源目录，目标侧按源名称逐项创建。
            de = self.curr_dir.read_src_dir()
            # 每次处理一个源项，成功下钻时保留父层游标。
            while de:
                # 在两项之间响应取消，正在进行的分块复制不会在这里被打断。
                if self.should_cancel():
                    raise OpCanceled('cptree')

                if de.is_dir():
                    # 只有子层初始化成功才暂停当前目录。
                    if self.add_dir_to_stack(de.d_name):
                        # since adding new dir to stack was successful, stop
                        # traversing current dir and start traversing the new
                        # dir that has been freshly added to the stack.
                        finished_copying_curr_dir = False
                        break
                # 符号链接按链接文本重建，避免跟随到其他子树。
                elif de.is_symbol_file():
                    self.curr_dir.copy_sym_link(de.d_name)
                else:
                    # 其余类型均交给普通文件复制函数，这里没有再判断 DT_REG。
                    self.curr_dir.copy_reg_file(de.d_name)

                # 从同一源游标继续，直到结束或下钻。
                de = self.curr_dir.read_src_dir()

            # 本层未被子层暂停时才同步目录属性并出栈。
            if finished_copying_curr_dir:
                # XXX if attrs are sync-ed during creation of dir on destination
                # side, it's mtime would change as files are copied underneath
                # it. to avoid this, first copy all files and then sync attrs.
                self.curr_dir.sync_attrs()

                # 子项失败或读流出错时尝试向上一层登记。
                if self.curr_dir.has_any_fs_op_failed():
                    self.notify_parent_dir()
                # 恢复父层，已完成子项不会重新复制。
                self.stack.pop()


# 将源目录的遍历状态与目标目录的创建位置保存在同一层对象中。
class CptreeDir:
    '''
    Contains code for reading and copying dir entries and for handling cases
    when it can't be done due to lack of permission.

    Although named CptreeDir, this class's objects operates over a pair of dir
    -- src dir as well as dst dir.
    '''

    # 先准备目标目录，再打开两侧并复制加密属性。
    def __init__(self, fs, src_rel_path, dst_rel_path, parent_dir=None,
                 should_sync_attrs=False, cp_src_dir=True):
        # 保留两侧描述符所属的挂载。
        self.fs = fs

        # 根层两端路径可以不同，子层通常使用同一个末级名称。
        self.src_rel_path = src_rel_path
        self.dst_rel_path = dst_rel_path

        # 常规属性开关传给各子项，创建开关只决定本层是否建目录。
        self.should_sync_attrs = should_sync_attrs
        self.cp_src_dir = cp_src_dir

        # needed to open src dir fd and dst dir fd.
        # 有父层时分别从其源和目标描述符出发，根层使用工作目录基准。
        self.parent_dir_src_fd = parent_dir.src_fd if parent_dir else AT_FDCWD
        self.parent_dir_dst_fd = parent_dir.dst_fd if parent_dir else AT_FDCWD

        # 需要建目录时先完成创建，后面才能按目录方式打开目标。
        self.copy_dir()

        # 源描述符既用于枚举，也用于相对打开子项。
        self.src_fd = self.fs.openat(self.parent_dir_src_fd, self.src_rel_path,
                                     os.O_RDONLY | os.O_DIRECTORY, 0o755)

        # 目标描述符供子项创建使用，这里没有把它交给目录流管理。
        self.dst_fd = self.fs.openat(self.parent_dir_dst_fd, self.dst_rel_path,
                                     os.O_RDONLY | os.O_DIRECTORY, 0o755)

        # Filename ciphertext was produced with this directory's nonce.
        # 在复制子项前先把源目录的加密属性带到目标。
        copy_fscrypt_xattrs(self.fs, self.src_fd, self.dst_fd)

        # 仅源描述符转为目录流，关闭该流会连同源描述符一起关闭。
        self.src_handle = self.fs.fdopendir(self.src_fd)

        # List of dir entries to be ignored instead of copying them.
        # 按源名称记录不能继续复制的子目录。
        self.de_ignore_list = []

        # Indicates whether an error occured during call to readdir().
        # 单独记录枚举失败，以免把读取中断视为完整复制。
        self.has_readdir_failed = False

    # 同时展示两侧路径，便于识别当前目录对。
    def __str__(self):
        return f'{self.src_rel_path}, {self.dst_rel_path}'

    # 保留打开子层失败的名称。
    def add_to_de_ignore_list(self, de_name):
        self.de_ignore_list.append(de_name)

    # 记录源游标读取中断。
    def set_readdir_error(self):
        self.has_readdir_failed = True

    # 以原始目录项名称查找已登记失败。
    def should_skip_d_name(self, de_name):
        return de_name in self.de_ignore_list

    # 汇总源读取错误和被略过的子目录。
    def has_any_fs_op_failed(self):
        return self.has_readdir_failed or len(self.de_ignore_list) > 0

    # 顺序扫描源目录，返回下一个应复制的条目。
    def read_src_dir(self):
        '''
        Get sub-directory of current directory.
        '''
        # Assuming True for now, if it's not empty it will be set to
        # False by the following loop.
        # 本次扫描暂按空目录处理，遇到实际名称时修正。
        self.is_empty = True

        try:
            # de = directory entry
            # 继续使用原游标，子层返回后从上次位置接着读。
            de = self.fs.readdir(self.src_handle)
            while de:
                # 自身和父目录不作为复制目标。
                if de.d_name in (b'.', b'..'):
                    pass
                # 已忽略的名称仍表明源目录非空。
                elif de.d_name in self.de_ignore_list:
                    self.is_empty = False
                    log.debug(
                        'readdir() has previously '
                        f'failed for dir entry "{de.d_name}", avoiding '
                        'running readdir() on it again.')
                else:
                    # 正常项交给工作对象分类复制。
                    self.is_empty = False
                    return de

                # 跳过特殊名称后继续获取下一项。
                de = self.fs.readdir(self.src_handle)
        # 读取异常记入本层，随后由遍历循环检查失败标记。
        except Error as e:
            # This is the tricky one: it's an error on this
            # directory, not on a entry in this directory
            log.error(f'Exception occured: "{e}"')
            self.set_readdir_error()

    # 按本层创建策略准备目标目录。
    def copy_dir(self):
        # XXX: cp_src_dir=False implies don't copy dir, copy only its contents
        # instead. This is used for subvolume cloning.
        # 只复制源目录内容时依赖调用者提供现有目标目录。
        if not self.cp_src_dir:
            return

        # create dir on dst side.
        # 先请求通用目录模式，源属性按选项在子项复制结束后恢复。
        self.fs.mkdirat(self.parent_dir_dst_fd, self.dst_rel_path, 0o755)

    # XXX: Dir's mtime gets updated when a file is copied underneath it.
    # Therefore, call this method only after all files have been copied
    # underneath the dir on dst side so that mtime on it and mtime on src
    # dir is the same.
    # 目录内容完成后再尝试同步本层属性。
    def sync_attrs(self):
        '''
        Copy value of attributes from source side to the directory on
        destination side.
        '''
        # 关闭常规属性同步时保留目标侧创建结果。
        if self.should_sync_attrs:
            # 这里对两侧父目录都使用目标相对路径，根层路径不同时需留意源查找位置。
            sync_attrs(self.fs, self.parent_dir_src_fd, self.parent_dir_dst_fd,
                       self.dst_rel_path)

    # 用当前目录对定位同名文件，并传递常规属性策略。
    def copy_reg_file(self, de_name):
        copy_reg_file(self.fs, self.src_fd, self.dst_fd, de_name,
                      self.should_sync_attrs)

    # 委托链接复制函数重建链接及其属性。
    def copy_sym_link(self, de_name):
        copy_sym_link(self.fs, self.src_fd, self.dst_fd, de_name,
                      self.should_sync_attrs)


# 将源项的属主、权限和两个时间依次应用到目标同名项。
def sync_attrs(fs, src_fd, dst_fd, de_name, src_stx_b=None):
    # 链接复制可复用先前的属性，其余情况现场查询。
    if not src_stx_b:
        # 只请求本次同步会消费的字段。
        flags = (CEPH_STATX_UID | CEPH_STATX_GID | CEPH_STATX_MODE |
                 CEPH_STATX_ATIME | CEPH_STATX_MTIME)
        # src_stx_b = statx buffer for source path
        # 取末级对象自身的属性，避免把链接目标属性写给链接。
        src_stx_b = fs.statxat(src_fd, de_name, flags, AT_SYMLINK_NOFOLLOW)

    # 两个身份编号与模式分别用于后续两次变更。
    src_uid = src_stx_b["uid"]
    src_gid = src_stx_b["gid"]
    src_mode = src_stx_b["mode"]
    # 从本地时间元组还原秒数，先前查询已舍弃亚秒信息。
    src_timestamps = (time.mktime(src_stx_b["atime"].timetuple()),
                      time.mktime(src_stx_b["mtime"].timetuple()))

    try:
        # 先设置身份，后续再恢复可能受属主变化影响的模式位。
        fs.chownat(dst_fd, de_name, src_uid, src_gid, AT_SYMLINK_NOFOLLOW)
        # 对同一名称应用源模式，保持不跟随链接。
        fs.chmodat(dst_fd, de_name, src_mode, AT_SYMLINK_NOFOLLOW)
        # 最后恢复访问和修改时间，避免前序操作改变最终结果。
        fs.utimensat(dst_fd, de_name, src_timestamps, AT_SYMLINK_NOFOLLOW)
    # 某步失败会抛出，之前已经完成的属性变更不会自动回滚。
    except Exception as e:
        log.error('Exception occurred while synchronizing attrs for '
                  f'"{de_name}". Exception: ({e})')
        raise e


# 分块复制同名文件，补齐短写并在关闭前同步目标。
def copy_reg_file(fs, src_fd, dst_fd, file_name, should_sync_attrs=False):
    # 用 None 标明尚未取得句柄，避免在部分打开失败时关闭未赋值的描述符。
    src_file_fd = dst_file_fd = None
    try:
        # 先打开源文件，失败时尚未截断目标。
        src_file_fd = fs.openat(src_fd, file_name, os.O_RDONLY, 0o755)
        # 目标存在时立即截断，后续失败可能留下部分副本。
        dst_file_fd = fs.openat(dst_fd, file_name, os.O_CREAT | os.O_TRUNC |
                                os.O_WRONLY, 0o755)

        # 每轮读一块并写完该块，短读本身不终止复制。
        while True:
            # 负偏移沿用源句柄位置，每次最多读取 1 MiB。
            data = fs.read(src_file_fd, -1, 1 * 1024 * 1024)
            # 空结果表示已到文件末尾，转入属性和同步阶段。
            if not len(data):
                break

            # 每块单独累计目标端已经接收的字节数。
            written = 0
            # 只要本块仍有剩余就继续写，循环依赖非空写入能取得正进展。
            while written < len(data):
                # 只提交未写入的后缀，目标位置由负偏移写自动推进。
                written += fs.write(dst_file_fd, data[written:], -1)

        # The bytes just written are the source ciphertext. Keep the nonce
        # that decrypts them, then the logical size.
        # 数据复制后按既定顺序复制加密相关属性。
        copy_fscrypt_xattrs(fs, src_file_fd, dst_file_fd)

        # 可选的身份、权限和时间同步在目标写入结束后进行。
        if should_sync_attrs:
            sync_attrs(fs, src_fd, dst_fd, file_name)

        # 零要求同时同步数据与相关元数据，回写错误可在此暴露。
        fs.fsync(dst_file_fd, 0)
    finally:
        # 即使目标打开失败也会尝试关闭已经取得的源描述符。
        if src_file_fd is not None:
            fs.close(src_file_fd)
        # 源关闭正常返回后，再关闭本次成功打开的目标。
        if dst_file_fd is not None:
            fs.close(dst_file_fd)


# 按链接本身的长度读取目标文本并在另一目录重建链接。
def copy_sym_link(fs, src_fd, dst_fd, de_name, should_sync_attrs=False):
    # 一次请求链接长度和后续可能恢复的身份、权限、时间。
    flags = (CEPH_STATX_UID | CEPH_STATX_GID | CEPH_STATX_MODE |
             CEPH_STATX_ATIME | CEPH_STATX_MTIME | CEPH_STATX_SIZE)
    # src_stx_b = statx buffer for source path
    # 禁止跟随链接，避免把目标文件大小当作文本长度。
    src_stx_b = fs.statxat(src_fd, de_name, flags, AT_SYMLINK_NOFOLLOW)
    size = src_stx_b['size']

    # 再次取得属性供后续同步，读取容量仍取自第一次查询。
    src_stx_b = fs.statxat(src_fd, de_name, flags, AT_SYMLINK_NOFOLLOW)
    try:
        # 从源父目录读取链接原文，相对目标保持相对形式。
        target = fs.readlinkat(src_fd, de_name, size)
    # 读取失败时尚未创建目标链接，异常继续传播。
    except Exception as e:
        log.info('Following exception occurred while reading '
                 f'symlink: {e}')
        raise

    try:
        # 在目标父目录下使用相同名称保存原链接文本。
        fs.symlinkat(target, dst_fd, de_name)
    # 创建冲突等错误直接抛出，不覆盖已有名称。
    except Exception as e:
        log.info('Following exception occurred while creating '
                 f'symlink: {e}')
        raise

    # 分别记录两侧打开进度，便于中途失败时关闭已取得的句柄。
    src_sl_fd = dst_sl_fd = None
    try:
        # 路径句柄配合禁止跟随标志，定位两侧链接本身。
        src_sl_fd = fs.openat(src_fd, de_name, os.O_PATH | os.O_NOFOLLOW, 0)
        dst_sl_fd = fs.openat(dst_fd, de_name, os.O_PATH | os.O_NOFOLLOW, 0)
        # 用链接句柄传递加密属性，此时新链接已经存在。
        copy_fscrypt_xattrs(fs, src_sl_fd, dst_sl_fd)
    finally:
        # 复制属性失败也会进入关闭流程。
        if src_sl_fd is not None:
            fs.close(src_sl_fd)
        # 只有目标打开成功才有第二个句柄要关闭。
        if dst_sl_fd is not None:
            fs.close(dst_sl_fd)

    # 可选恢复常规属性时复用第二次查询的源结果。
    if should_sync_attrs:
        sync_attrs(fs, src_fd, dst_fd, de_name, src_stx_b)


# Ciphertext copied by cptree decrypts only with the source nonce. auth is
# applied before file so the logical-size update does not discard the blocks.
# 复制顺序先保留加密认证信息，再处理文件信息与备用名称。
_FSCRYPT_CLONE_XATTRS = (
    'ceph.fscrypt.auth',
    'ceph.fscrypt.file',
    'ceph.alternate_name',
)


# 逐个复制约定的加密扩展属性，允许源对象缺少其中某项。
def copy_fscrypt_xattrs(fs, src_fd, dst_fd):
    # 只遍历列出的名称，不枚举或复制所有扩展属性。
    for name in _FSCRYPT_CLONE_XATTRS:
        try:
            # Getter uses a 256-byte buffer. alternate_name is at most 255.
            # 每个值使用固定的 256 字节读取容量。
            value = fs.fgetxattr(src_fd, name, 256)
        # 仅缺少属性时继续，权限或容量错误仍会终止复制。
        except NoData:
            continue
        # 空值也跳过，目标已有属性不会因此被清除。
        if value:
            # 以零标志写入非空值，不强制键必须存在或不存在。
            fs.fsetxattr(dst_fd, name, value, 0)
