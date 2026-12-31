# cython: language_level=3
"""
This module is a thin wrapper around rgw_file.
"""


from cpython cimport PyObject, ref, exc, array
from libc.stdint cimport *
from libc.stdlib cimport malloc, realloc, free
from cstat cimport stat
cimport libcpp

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
    # 将平台对属性缺失的不同错误号统一到同一异常映射入口。
    int CEPH_ENODATA

{{if BUILD_DOC}}
include "mock_rgw.pxi"
{{else}}
from c_rgw cimport *
cimport rados
{{endif}}

from collections import namedtuple
from datetime import datetime
import errno


# 直接管理读取结果的原始引用，填充和缩短期间不把缓冲区交给 Python 调用者。
cdef extern from "Python.h":
    # These are in cpython/string.pxd, but use "object" types instead of
    # PyObject*, which invokes assumptions in cpython that we need to
    # legitimately break to implement zero-copy string buffers in Image.read().
    # This is valid use of the Python API and documented as a special case.
    # 传入空数据指针时只分配指定长度的字节串，内容留待读取操作填充。
    PyObject *PyBytes_FromStringAndSize(char *v, Py_ssize_t len) except NULL
    # 取得字节串内部地址，调用期间必须保留原对象引用。
    char* PyBytes_AsString(PyObject *string) except NULL
    # 缩短结果可能更换对象地址，因此传入指针的地址接收新值。
    int _PyBytes_Resize(PyObject **string, Py_ssize_t newsize) except -1


# 调用者可通过此基类捕获绑定定义的异常。
class Error(Exception):
    pass


# 只有继承这一层的异常才在此设置独立的错误号和描述属性。
class OSError(Error):
    """ `OSError` class, derived from `Error` """
    # 接收映射后的正错误号和调用点提供的操作说明。
    def __init__(self, errno, strerror):
        # 保存数值供调用者按错误号分支。
        self.errno = errno
        # 保留具体操作及调用点提供的名称信息。
        self.strerror = strerror

    # 把数值与操作说明合成可读的异常文本。
    def __str__(self):
        return '[Errno {0}] {1}'.format(self.errno, self.strerror)


# 映射操作不允许的错误，重复打开同一文件也可能触发它。
class PermissionError(OSError):
    pass


# 按名称查找未命中时可据此区分目标缺失。
class ObjectNotFound(OSError):
    pass


# 属性无数据与对象不存在分别报告。
class NoData(Error):
    pass


# 创建时发现同名条目会映射到此异常。
class ObjectExists(Error):
    pass


# 原生写事务失败等输入输出错误由此上报。
class IOError(OSError):
    pass


# 存储空间不足对应此异常。
class NoSpace(Error):
    pass


# 参数无效和挂载授权失败都可能映射到这里。
class InvalidValue(Error):
    pass


# 供调用者识别底层不支持的操作。
class OperationNotSupported(Error):
    pass


# 预留给未写足的情况，当前写接口没有比较实际写入量。
class IncompleteWriteError(Error):
    pass


# 此处的类名稍后会被同名定义重新绑定。
class LibCephFSStateError(Error):
    pass

# 非阻塞操作暂时无法继续时对应此异常。
class WouldBlock(Error):
    pass

# 数值超出底层允许范围时使用此映射。
class OutOfRange(Error):
    pass


# Build errno mapping
# Use CEPH_ENODATA which resolves to ENOATTR on FreeBSD or ENODATA on Linux
# 键为正错误号，未列入的错误由 make_ex 保留数值并返回基类异常。
cdef errno_to_exception =  {
    errno.EPERM      : PermissionError,
    errno.ENOENT     : ObjectNotFound,
    errno.EIO        : IOError,
    errno.ENOSPC     : NoSpace,
    errno.EEXIST     : ObjectExists,
    CEPH_ENODATA     : NoData,
    errno.EINVAL     : InvalidValue,
    errno.EOPNOTSUPP : OperationNotSupported,
    errno.ERANGE     : OutOfRange,
    errno.EWOULDBLOCK: WouldBlock,
}


# 只包装原生句柄，不记录它属于哪个挂载，也没有自动关闭逻辑。
cdef class FileHandle(object):
    # 关闭后这里仍保留原地址，归还引用后不能凭包装对象判断其有效性。
    cdef rgw_file_handle *handler


# 按字段名保存一次属性快照，三个时间值由 fstat 转为本地日期时间。
StatResult = namedtuple('StatResult',
                        ["st_dev", "st_ino", "st_mode", "st_nlink", "st_uid",
                         "st_gid", "st_rdev", "st_size", "st_blksize",
                         "st_blocks", "st_atime", "st_mtime", "st_ctime"])


# 将名称和凭据转换成原生接口可以借用的字节串。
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
    # 仅显式允许缺省值时才让空值通过。
    if opt and val is None:
        return None
    # 已编码的字节串原样传递，避免二次编码改变对象名。
    if isinstance(val, bytes):
        return val
    # 文本按指定编码转换，挂载和路径调用均使用默认的 UTF-8。
    elif isinstance(val, str):
        return val.encode(encoding)
    else:
        # 其他类型在进入原生接口前报错，并指出出错参数。
        raise TypeError('%s must be a string' % name)


# 将库的返回码转换为异常对象，由调用点决定何时抛出。
cdef make_ex(ret, msg):
    """
    Translate a librados return code into an exception.

    :param ret: the return code
    :type ret: int
    :param msg: the error message to use
    :type msg: str
    :returns: a subclass of :class:`Error`
    """
    # 取绝对值后才能用负返回码查询正错误号表。
    ret = abs(ret)
    # 已知错误保留专用异常类型，便于调用者分别捕获。
    if ret in errno_to_exception:
        return errno_to_exception[ret](ret, msg)
    else:
        # 未知错误把数值写进消息，避免丢失原生失败原因。
        return Error(msg + (": error code %d" % ret))


# 原生枚举同步回调时重新取得解释器锁，再访问 Python 对象。
cdef int readdir_cb(const char *name, void *arg, uint64_t offset, stat *st, uint32_t st_mask, uint32_t flags) \
except? -9000 with gil:
    # 已有待处理异常时返回零请求停止，避免继续调用用户代码。
    if exc.PyErr_Occurred():
        return 0
    # 只向迭代函数转交字节名称、续读位置和类型标志，省略属性及其掩码。
    (<object>arg)(name, offset, flags)
    # 正常调用一律返回一，迭代函数自身的返回值不会控制遍历。
    return 1


# 后定义的同名类是 require_state 实际抛出的状态异常。
class LibCephFSStateError(Error):
    pass


# 将一组挂载凭据和相应文件操作绑定到同一库上下文。
cdef class LibRGWFS(object):
    """librgwfs python wrapper"""

    # 状态只约束方法入口，释放解释器锁后无法阻止另一线程同时卸载。
    cdef public object state
    # 保存挂载用户字符串，原生端另按访问密钥标识查找用户。
    cdef public object uid
    # 保存访问密钥标识，用于定位密钥记录。
    cdef public object key
    # 保存供原生端和记录比对的密钥内容。
    cdef public object secret
    # 库初始化取得的上下文可在卸载后用于再次挂载。
    cdef librgw_t cluster
    # 挂载成功后才能通过此指针取得根目录和原生私有状态。
    cdef rgw_fs *fs

    # 在进入原生操作前检查当前状态是否在调用方列出的允许集合内。
    def require_state(self, *args):
        # 命中任一允许状态即可继续，未命中时不触碰原生句柄。
        if self.state in args:
            return
        raise LibCephFSStateError("You cannot perform that operation on a "
                                  "RGWFS object in state %s." % (self.state))

    # 构造时初始化库并保留凭据，身份校验留到挂载阶段。
    def __cinit__(self, uid, key, secret):
        # 初始状态允许挂载，尚不能进行文件操作。
        self.state = "umounted"
        # 此处未传参数向量，而当前 librgw_create 会访问 argv[0]，存在空指针风险。
        ret = librgw_create(&self.cluster, 0, NULL)
        # 非零状态使构造失败，不继续准备挂载参数。
        if ret != 0:
            raise make_ex(ret, "error calling librgw_create")
        # 将三个字节串保存在实例上，供后续挂载借用其数据地址。
        self.uid = cstr(uid, "uid")
        self.key = cstr(key, "key")
        self.secret = cstr(secret, "secret")

    # 仅在已挂载时关闭文件系统，此方法没有调用 librgw_shutdown。
    def shutdown(self):
        """
        Unmount and destroy the ceph mount handle.
        """
        # 未挂载或已经关闭时直接结束，原状态保持不变。
        if self.state in ["mounted"]:
            with nogil:
                # 等待原生挂载关闭期间允许其他 Python 线程运行。
                ret = rgw_umount(self.fs, 0);
            # 卸载失败时抛出异常，保留原来的已挂载状态。
            if ret != 0:
                raise make_ex(ret, "error calling rgw_unmount")
            # 成功后进入不能再次通过 mount 状态检查的终态。
            self.state = "shutdown"

    # 进入上下文时自动挂载，交给调用者的是文件系统实例。
    def __enter__(self):
        # 此处丢弃 mount 返回的根句柄包装。
        self.mount()
        return self

    # 离开上下文时也执行关闭，正常返回时不抑制上下文内的异常。
    def __exit__(self, type_, value, traceback):
        self.shutdown()

    # 析构时沿用同一状态判断，避免已关闭的实例再次卸载。
    def __dealloc__(self):
        self.shutdown()

    # 查询文件接口版本无需访问挂载状态。
    def version(self):
        """
        Get the version number of the ``librgwfile`` C library.

        :returns: a tuple of ``(major, minor, extra)`` components of the
                  libcephfs version
        """
        cdef:
            int major = 0
            int minor = 0
            int extra = 0
        with nogil:
            # 三个输出地址分别接收主版本、次版本和补充版本。
            rgwfile_version(&major, &minor, &extra)
        return (major, minor, extra)

    # 通过进程内文件接口挂载根目录并返回根句柄。
    def mount(self):
        # 拒绝重复挂载和从关闭终态重新挂载。
        self.require_state("umounted")
        cdef:
            # 在持有解释器锁时取出实例所存凭据的字节地址。
            char *_uid = self.uid
            char *_key = self.key
            char *_secret = self.secret
        with nogil:
            # 原生端按访问密钥标识查用户，命中后核对密钥并检查用户是否停用。
            ret = rgw_mount(self.cluster, <const char*>_uid, <const char*>_key,
                            <const char*>_secret, &self.fs, 0)
        # 授权失败时原生端销毁候选挂载并统一返回负 EINVAL，此处仍可再次挂载。
        if ret != 0:
            raise make_ex(ret, "error calling rgw_mount")
        # 此时原生端已登记挂载并写回文件系统指针，才允许后续文件操作。
        self.state = "mounted"
        dir_handler = FileHandle()
        # 直接借用挂载提供的根句柄，无需再按路径查找根目录。
        dir_handler.handler = <rgw_file_handle*>self.fs.root_fh
        return dir_handler

    # 卸载成功后允许在同一实例上重新挂载。
    def unmount(self):
        # 只有已挂载实例才能把文件系统指针交给原生关闭逻辑。
        self.require_state("mounted")
        with nogil:
            # 关闭当前挂载，旧句柄不能随下次挂载自动恢复。
            ret = rgw_umount(self.fs, 0)
        # 出错时先抛异常，避免把失败记成可重挂状态。
        if ret != 0:
            raise make_ex(ret, "error calling rgw_umount")
        # 恢复初始状态，下一次挂载会重新校验凭据。
        self.state = "umounted"

    # 以挂载用户身份查询整个集群的容量和对象统计。
    def statfs(self):
        # 查询需要从有效挂载中取得用户和上下文。
        self.require_state("mounted")
        cdef:
            # 原生统计写入栈上结构，只有调用期间这块存储有效。
            rgw_statvfs statbuf

        with nogil:
            # 传入根句柄，底层通过库前端同步执行集群统计请求。
            ret = rgw_statfs(self.fs, <rgw_file_handle*>self.fs.root_fh, &statbuf, 0)
        # 请求失败时不能把未填充的结构当成有效统计返回。
        if ret < 0:
            raise make_ex(ret, "statfs failed")
        # 该视图引用栈内数组，返回字典后没有独立副本维持其存储期。
        cdef uint64_t[:] fsid = statbuf.f_fsid
        # 容量字段按整块报告，块大小和分片大小均为 1 MiB。
        return {'f_bsize': statbuf.f_bsize,
                'f_frsize': statbuf.f_frsize,
                'f_blocks': statbuf.f_blocks,
                'f_bfree': statbuf.f_bfree,
                'f_bavail': statbuf.f_bavail,
                'f_files': statbuf.f_files,
                'f_ffree': statbuf.f_ffree,
                # 原生统计没有写入此字段，不能据此估算还能创建多少文件。
                'f_favail': statbuf.f_favail,
                'f_fsid': fsid,
                'f_flag': statbuf.f_flag,
                'f_namemax': statbuf.f_namemax}


    # 在桶内创建空对象并打开，两步都成功才交出文件句柄。
    def create(self, FileHandle dir_handler, filename, flags = 0):
        # 挂载必须有效，父目录是否为根或普通文件由原生端检查。
        self.require_state("mounted")

        # 标志要供创建和打开两次调用使用，先拒绝非整数值。
        if not isinstance(flags, int):
            raise TypeError("flags must be an integer")

        # 保留编码后的文件名，直到原生创建调用结束。
        filename = cstr(filename, 'filename')

        cdef:
            # 父目录决定桶和对象前缀，新文件指针由创建接口另行写回。
            rgw_file_handle *_dir_handler = <rgw_file_handle*>dir_handler.handler
            rgw_file_handle *_file_handler
            int _flags = flags
            char* _filename = filename
            stat statbuf

        with nogil:
            # 属性掩码与 POSIX 标志均为零，调用者的标志传入最后一个参数。
            ret = rgw_create(self.fs, _dir_handler, _filename, &statbuf, 0,
                             &_file_handler, 0, _flags)
        # 创建失败时没有可供打开的有效输出句柄。
        if ret < 0:
            raise make_ex(ret, "error in create '%s'" % filename)
        with nogil:
            # 空对象已经创建，此步才在句柄锁内检查并设置打开状态。
            ret = rgw_open(self.fs, _file_handler, 0, _flags)
        # 打开失败只抛异常，这里没有删除已建对象或归还句柄引用。
        if ret < 0:
            raise make_ex(ret, "error in open '%s'" % filename)

        file_handler = FileHandle()
        # 将成功打开的原生句柄交给后续读写和关闭操作。
        file_handler.handler = _file_handler
        return file_handler

    # 由父目录所在层级决定创建桶还是目录对象。
    def mkdir(self, FileHandle dir_handler, dirname, flags = 0):
        # 挂载提供建桶或写目录对象时使用的身份。
        self.require_state("mounted")
        # 名称编码后再由底层按桶名或对象名规则校验。
        dirname = cstr(dirname, 'dirname')
        # 先分配包装对象，原生调用成功前不填入句柄。
        new_dir_handler = FileHandle()
        cdef:
            rgw_file_handle *_dir_handler = <rgw_file_handle*>dir_handler.handler
            rgw_file_handle *_new_dir_handler
            char* _dirname = dirname
            int _flags = flags
            stat statbuf
        with nogil:
            # 掩码为零，不从栈上的属性结构指定初始权限和所有者。
            ret = rgw_mkdir(self.fs, _dir_handler, _dirname, &statbuf,
                            0, &_new_dir_handler, _flags)
        # 同名冲突等错误在此抛出，不返回未绑定的包装对象。
        if ret < 0:
            raise make_ex(ret, "error in mkdir '%s'" % dirname)
        # 成功取得目录句柄后即可相对它创建子项。
        new_dir_handler.handler = _new_dir_handler
        return new_dir_handler

    # 用两组父目录和名称指定要移动的对象及目标位置。
    def rename(self, FileHandle src_handler, src_name, FileHandle dst_handler, dst_name, flags = 0):
        # 源和目标共用本次挂载的用户上下文。
        self.require_state("mounted")

        # 分别保留两个编码结果，确保原生调用期间两处名称地址都有效。
        src_name = cstr(src_name, 'src_name')
        dst_name = cstr(dst_name, 'dst_name')

        cdef:
            # 两个句柄分别提供源和目标前缀，名称只指各自目录下的条目。
            rgw_file_handle *_src_dir_handler = <rgw_file_handle*>src_handler.handler
            rgw_file_handle *_dst_dir_handler = <rgw_file_handle*>dst_handler.handler
            char* _src_name = src_name
            char* _dst_name = dst_name
            int _flags = flags

        with nogil:
            # 底层拒绝目录和已打开的文件，对允许的目标先复制再删除源。
            ret = rgw_rename(self.fs, _src_dir_handler, _src_name,
                             _dst_dir_handler, _dst_name, _flags)
        # 删除源失败时目标副本可能已存在，重试前需核对两端。
        if ret < 0:
            raise make_ex(ret, "error in rename '%s' to '%s'" % (src_name,
                                                                 dst_name))
        # 直接返回原生状态，调用方不会从这里得到目标句柄。
        return ret

    # 按父目录和名称删除条目，无需传入被删对象的打开句柄。
    def unlink(self, FileHandle handler, name, flags = 0):
        # 删除请求使用当前挂载的身份和命名空间。
        self.require_state("mounted")
        # 让底层按编码后的名称在父目录中查找目标。
        name = cstr(name, 'name')
        cdef:
            rgw_file_handle *_handler = <rgw_file_handle*>handler.handler
            int _flags = flags
            char* _name = name
        with nogil:
            # 此处传入父目录，桶和桶内条目的删除由原生层区分。
            ret = rgw_unlink(self.fs, _handler, _name, _flags)
        # 负状态转换成异常，绑定不自动重试删除。
        if ret < 0:
            raise make_ex(ret, "error in unlink")
        return ret

    # 同步枚举一批条目，通过回调交付名称并返回续读位置和结束标志。
    def readdir(self, FileHandle dir_handler, iterate_cb, offset, flags = 0):
        # 枚举需要有效挂载来确定可列出的桶或对象。
        self.require_state("mounted")

        cdef:
            rgw_file_handle *_dir_handler = <rgw_file_handle*>dir_handler.handler
            # 零表示从头开始，普通条目的续读值来自名称散列，不能按字节递增。
            uint64_t _offset = offset
            # 由原生列举请求单独报告是否到末尾。
            libcpp.bool _eof
            uint32_t _flags = flags
        with nogil:
            # 根目录列桶，其他目录按前缀列对象，回调期间临时重新取得解释器锁。
            ret = rgw_readdir(self.fs, _dir_handler, &_offset, &readdir_cb,
                              <void *>iterate_cb, &_eof, _flags)
        # 原生枚举失败时不读取结束标志，之前的回调可能已经交付部分条目。
        if ret < 0:
            raise make_ex(ret, "error in readdir")

        # 将本轮回写的位置传给下一次枚举，是否继续由结束标志判断。
        return (_offset, _eof)

    # 从句柄状态生成文件属性快照，无需重新按名称查找。
    def fstat(self, FileHandle file_handler):
        # 属性查询只允许在挂载存续期间执行。
        self.require_state("mounted")

        cdef:
            rgw_file_handle *_file_handler = <rgw_file_handle*>file_handler.handler
            stat statbuf

        with nogil:
            # 原生端检查普通文件是否已删除，再把句柄状态写入属性结构。
            ret = rgw_getattr(self.fs, _file_handler, &statbuf, 0)
        # 已删除文件可返回负 ESTALE，失败时不读取属性。
        if ret < 0:
            raise make_ex(ret, "error in getattr")
        # 按字段名复制数值，避免依赖原生结构与结果元组的排列顺序。
        return StatResult(st_dev=statbuf.st_dev, st_ino=statbuf.st_ino,
                          st_mode=statbuf.st_mode, st_nlink=statbuf.st_nlink,
                          st_uid=statbuf.st_uid, st_gid=statbuf.st_gid,
                          st_rdev=statbuf.st_rdev, st_size=statbuf.st_size,
                          st_blksize=statbuf.st_blksize,
                          st_blocks=statbuf.st_blocks,
                          # 三个时间均按本地时区从整秒转换，不保留纳秒精度。
                          st_atime=datetime.fromtimestamp(statbuf.st_atime),
                          st_mtime=datetime.fromtimestamp(statbuf.st_mtime),
                          st_ctime=datetime.fromtimestamp(statbuf.st_ctime))

    # 按名称取得句柄供目录操作使用，此处没有额外验证目标类型。
    def opendir(self, FileHandle dir_handler, dirname, flags = 0):
        # 查找依赖挂载提供的根目录或桶内父目录。
        self.require_state("mounted")

        # 查找标志按位解释，进入原生调用前先检查类型。
        if not isinstance(flags, int):
            raise TypeError("flags must be an integer")

        # 目录名只编码一次，后续错误消息也使用这份字节串。
        dirname = cstr(dirname, 'dirname')

        cdef:
            rgw_file_handle *_dir_handler = <rgw_file_handle*>dir_handler.handler
            rgw_file_handle *_file_handler
            int _flags = flags
            char* _dirname = dirname
            stat st
            # 不指定输入属性，查找成功后只使用输出句柄。
            uint32_t st_mask = 0

        with nogil:
            # 根下普通名称走查桶路径，桶内名称走子项查找路径。
            ret = rgw_lookup(self.fs, _dir_handler, _dirname,
                             &_file_handler, &st, st_mask, _flags)
        # 未命中等错误沿用打开操作的异常消息。
        if ret < 0:
            raise make_ex(ret, "error in open '%s'" % dirname)

        file_handler = FileHandle()
        # 直接交回查找结果，目录无需调用只接受文件的 rgw_open。
        file_handler.handler = _file_handler
        return file_handler

    # 先解析名称，再在找到的文件句柄上建立打开状态。
    def open(self, FileHandle dir_handler, filename, flags = 0):
        # 只有挂载有效时才能发起这两次原生调用。
        self.require_state("mounted")

        # 同一个整数将分别按查找标志和打开标志解释。
        if not isinstance(flags, int):
            raise TypeError("flags must be an integer")

        # 保持编码后的名称有效，供查找和失败消息共同使用。
        filename = cstr(filename, 'filename')

        cdef:
            rgw_file_handle *_dir_handler = <rgw_file_handle*>dir_handler.handler
            rgw_file_handle *_file_handler
            int _flags = flags
            char* _filename = filename
            stat st
            # 查找阶段不指定初始属性。
            uint32_t st_mask = 0

        with nogil:
            # 桶内带创建位时未命中也可能取得句柄，此处没有调用空对象创建接口。
            ret = rgw_lookup(self.fs, _dir_handler, _filename,
                             &_file_handler, &st, st_mask, _flags)
        # 查找失败时不继续使用输出指针。
        if ret < 0:
            raise make_ex(ret, "error in open '%s'" % filename)
        with nogil:
            # 原生端先拒绝目录，再持句柄锁检查打开状态，重复打开返回负 EPERM。
            ret = rgw_open(self.fs, _file_handler, 0, _flags)
        # 两阶段错误使用相同消息，打开失败时此处没有归还查找引用。
        if ret < 0:
            raise make_ex(ret, "error in open '%s'" % filename)

        file_handler = FileHandle()
        # 只有成功建立打开状态的句柄才交给调用者。
        file_handler.handler = _file_handler
        return file_handler

    # 在关闭时结束尚未完成的写请求，并按标志决定是否归还引用。
    def close(self, FileHandle file_handler, flags = 0):
        # 文件系统卸载后不能再通过此方法关闭旧句柄。
        self.require_state("mounted")
        cdef:
            rgw_file_handle *_file_handler = <rgw_file_handle*>file_handler.handler
            int _flags = flags
        with nogil:
            # 原生端持句柄锁调用写收尾，与同一句柄的续写及定时关闭互斥。
            ret = rgw_close(self.fs, _file_handler, _flags)
        # 即使收尾失败，原生端也已清掉打开标志，再次关闭不会重放原写请求。
        if ret < 0:
            raise make_ex(ret, "error in close")

    # 将读取数据直接写入待返回的字节串，按实际长度交付结果。
    def read(self, FileHandle file_handler, offset, l, flags = 0):
        # 挂载提供读请求所需的用户身份和请求上下文。
        self.require_state("mounted")
        # 偏移按字节解释，类型检查本身没有排除负值。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')
        # 长度必须是整数，随后转换为无符号的缓冲区容量。
        if not isinstance(l, int):
            raise TypeError('l must be an int')
        cdef:
            rgw_file_handle *_file_handler = <rgw_file_handle*>file_handler.handler
            # 本地偏移有符号，传给原生接口时会转为无符号的 64 位值。
            int64_t _offset = offset
            size_t _length = l
            # 实际填充量由原生端在请求成功后写回。
            size_t _got
            int _flags = flags

            char *ret_buf
            # 用原始引用持有尚未填充的结果，避免提前暴露给调用者。
            PyObject* ret_s = NULL

        # 按请求上限分配字节串，分配失败直接传播 Python 异常。
        ret_s = PyBytes_FromStringAndSize(NULL, _length)
        try:
            # 取得内部数据区地址，原生读请求会把响应分段复制到这里。
            ret_buf = PyBytes_AsString(ret_s)
            # 释放解释器锁期间仍同步等待库前端完成请求，缓冲区引用一直保留。
            with nogil:
                # 底层复制挂载用户构造读取请求，库前端为本次 GET 建立独立的 req_state。
                # 库处理器设置完整权限掩码后，仍要读取权限并检查操作掩码和对象访问权限。
                ret = rgw_read(self.fs, _file_handler, _offset, _length,
                               &_got, ret_buf, _flags)
            # 库前端用返回码报告失败，不发送 HTTP 错误正文，部分填充的缓冲区交给 finally 清理。
            if ret < 0:
                raise make_ex(ret, "error in read")

            # 短读时去掉未填充尾部，实际读取零字节时也走此分支。
            if _got < _length:
                # 缩短可能替换原指针，失败时会释放原对象并把指针置空。
                _PyBytes_Resize(&ret_s, _got)

            # 转成 Python 返回值后由结果持有引用，随后可归还初始引用。
            return <object>ret_s
        finally:
            # We DECREF unconditionally: the cast to object above will have
            # INCREFed if necessary. This also takes care of exceptions,
            # including if _PyString_Resize fails (that will free the string
            # itself and set ret_s to NULL, hence XDECREF).
            # 正常返回和异常退出都清理本地引用，空指针也可安全传入。
            ref.Py_XDECREF(ret_s)


    # 向句柄关联的写请求提交一段数据，返回本次操作状态。
    def write(self, FileHandle file_handler, offset, buf, flags = 0):
        # 写请求从当前挂载取得用户，句柄的打开状态由原生端另查。
        self.require_state("mounted")
        # 只接受字节串，避免把文本字符数当作提交的字节数。
        if not isinstance(buf, bytes):
            raise TypeError('buf must be a bytes')
        # 文件偏移以字节计，首段必须从零开始。
        if not isinstance(offset, int):
            raise TypeError('offset must be an int')

        cdef:
            rgw_file_handle *_file_handler = <rgw_file_handle*>file_handler.handler
            # 借用参数的内部地址，底层在调用期间将有效数据复制到写请求中。
            char *_data = buf
            int64_t _offset = offset

            # 显式传递完整字节长度，数据中的零字节不会截断输入。
            size_t length = len(buf)
            int _flags = flags
            # 原生端另行回写接受的字节数，绑定不按此值判断短写。
            size_t _written

        # 等待本段处理期间释放解释器锁，同一句柄的写事务由原生互斥锁保护。
        with nogil:
            # 首段启动写请求，后续分段继续执行，无状态打开还会安排定时关闭。
            ret = rgw_write(self.fs, _file_handler, _offset, length, &_written,
                            _data, _flags)
        # 续写失败时底层会丢弃在途写请求，不能假定可从出错位置接着写。
        if ret < 0:
            raise make_ex(ret, "error in write")
        # 成功返回零而非字节数，写事务仍可能要等关闭或定时器收尾。
        return ret


    # 暴露文件同步接口，当前原生实现不会主动完成写请求。
    def fsync(self, FileHandle handler, flags = 0):
        # 即使原生实现直接成功，绑定仍先检查挂载状态。
        self.require_state("mounted")

        cdef:
            rgw_file_handle *_file_handler = <rgw_file_handle*>handler.handler
            int _flags = flags
        with nogil:
            # 此调用没有转入写请求的完成路径，不能据返回值判断数据已持久化。
            ret = rgw_fsync(self.fs, _file_handler, _flags)

        # 仅在原生接口返回负状态时抛出异常，成功时隐式返回空值。
        if ret < 0:
            raise make_ex(ret, "fsync failed")
