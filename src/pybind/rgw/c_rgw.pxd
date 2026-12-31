# cython: embedsignature=True

from libc.stdint cimport *
from libcpp cimport bool
from cstat cimport stat


# 声明可在释放 Python 全局解释器锁后调用的库入口，调用方仍需自行选择释放时机。
cdef extern from "rados/librgw.h" nogil:
    # 挂载时传回库初始化取得的上下文，文件句柄另由挂载实例管理。
    ctypedef void* librgw_t

    # 通过输出参数交回上下文，当前实现还会读取 argv[0] 来选择协议。
    int librgw_create(librgw_t *rgw, int argc, char **argv)
    # 停止库并归还上下文引用，单次卸载只关闭对应的文件系统。
    void librgw_shutdown(librgw_t rgw)


# 文件操作使用进程内的库前端，失败通常以负错误码交回调用方。
cdef extern from "rados/rgw_file.h" nogil:
    # 各组标志分别解释相同的位值，传参时要按目标接口区分。
    enum:
        # 普通文件可进入打开和写入路径。
        RGW_FS_TYPE_FILE
        # 目录句柄可作为查找子项的起点。
        RGW_FS_TYPE_DIRECTORY

        # 桶内查找未命中时允许分配句柄，实际创建空对象另走 rgw_create。
        RGW_LOOKUP_FLAG_CREATE

        # 从输入属性中选取模式和权限位。
        RGW_SETATTR_MODE
        # 选取文件属主的数字用户号。
        RGW_SETATTR_UID
        # 选取文件所属组号。
        RGW_SETATTR_GID
        # 选取内容修改时间。
        RGW_SETATTR_MTIME
        # 选取最近访问时间。
        RGW_SETATTR_ATIME
        # 选取以字节计的文件长度。
        RGW_SETATTR_SIZE
        # 选取状态变更时间。
        RGW_SETATTR_CTIME

        # 默认只枚举后端目录项。
        RGW_READDIR_FLAG_NONE
        # 起始偏移为零时先回调点目录和双点目录。
        RGW_READDIR_FLAG_DOTDOT

        # 头文件保留创建位，当前打开逻辑只检查无状态位。
        RGW_OPEN_FLAG_CREATE
        # 按第三版网络文件系统语义打开，写请求可由定时器收尾。
        RGW_OPEN_FLAG_V3         # ops have v3 semantics
        # 与上一项共用同一位，同时传入不会增加另一种模式。
        RGW_OPEN_FLAG_STATELESS  # alias it

        # 关闭后额外归还句柄引用，即使关闭返回错误也会执行。
        RGW_CLOSE_FLAG_RELE


    # 此处只声明句柄键的占位类型，原生键包含桶和对象两个散列值。
    ctypedef void *rgw_fh_hk
    # 绑定只传递句柄地址，由库解释私有状态和对象类型。
    cdef struct rgw_file_handle:
        pass

    # 挂载成功后通过这个结构把库上下文、挂载状态和根目录关联起来。
    cdef struct rgw_fs:
        # 指回创建挂载时传入的库上下文。
        librgw_t rgw
        # 原生操作从这里取回持有用户信息的 RGWLibFS 实例。
        void *fs_private
        # 挂载返回的根句柄供首次查桶或建桶使用。
        void *root_fh

    # mount info hypothetical--emulate Unix, support at least UUID-length fsid
    # 这些字段由集群统计换算而来，不能直接当作某个桶的配额。
    cdef struct rgw_statvfs:
        # 当前实现把文件系统块大小设为一兆字节（1 MiB）。
        uint64_t  f_bsize    # file system block size
        # 容量计数也以一兆字节为单位。
        uint64_t  f_frsize   # fragment size
        # 总容量从 KiB 换算，舍去不足一块的余数。
        uint64_t  f_blocks   # size of fs in f_frsize units
        # 空闲块数来自集群可用容量。
        uint64_t  f_bfree    # free blocks
        # 当前与空闲块数取同一个值，未按用户再扣减。
        uint64_t  f_bavail   # free blocks for unprivileged users
        # 此处填集群对象数，不代表可分配的索引节点总数。
        uint64_t  f_files    # inodes
        # 原生端写入负一，在无符号字段中表现为最大值。
        uint64_t  f_ffree    # free inodes
        # 当前 rgw_statfs 未填此字段，不能据此判断剩余文件数。
        uint64_t  f_favail   # free inodes for unprivileged users
        # 两个槽位都填入同一挂载标识。
        uint64_t  f_fsid[2]  # /* file system ID
        # 当前实现固定返回零。
        uint64_t  f_flag     # mount flags
        # 当前报告的名称长度上限为 4096。
        uint64_t  f_namemax  # maximum filename length

    # 三个输出参数分别接收文件接口的主版本、次版本和补充版本。
    void rgwfile_version(int *major, int *minor, int *extra)

    # 相对父目录查找，根下普通名称按桶解析，桶内再按对象或目录解析。
    int rgw_lookup(rgw_fs *fs,
                   rgw_file_handle *parent_fh, const char *path,
                   rgw_file_handle **fh, stat* st, uint32_t st_mask,
		   uint32_t flags)

    # 按原生句柄键找回缓存中的句柄，当前 Python 层没有封装此入口。
    int rgw_lookup_handle(rgw_fs *fs, rgw_fh_hk *fh_hk,
                          rgw_file_handle **fh, uint32_t flags)

    # 归还句柄引用，和结束打开状态是两项操作。
    int rgw_fh_rele(rgw_fs *fs, rgw_file_handle *fh,
                    uint32_t flags)

    # 用访问密钥标识和密钥校验挂载身份，授权通过后才写出文件系统指针。
    int rgw_mount(librgw_t rgw, const char *uid, const char *key,
                  const char *secret, rgw_fs **fs, uint32_t flags)

    # 关闭该挂载实例，之后不能继续使用从它取得的根句柄。
    int rgw_umount(rgw_fs *fs, uint32_t flags)

    # 通过挂载用户发起集群统计请求，成功后读取容量字段。
    int rgw_statfs(rgw_fs *fs, rgw_file_handle *parent_fh,
                   rgw_statvfs *vfs_st, uint32_t flags)

    # 在桶内创建空文件并输出句柄，属性掩码决定采用哪些输入字段。
    int rgw_create(rgw_fs *fs, rgw_file_handle *parent_fh,
                   const char *name, stat *st, uint32_t mask,
                   rgw_file_handle **fh, uint32_t posix_flags,
                   uint32_t flags)

    # 在根下创建桶，在桶内创建目录，成功时写出新目录句柄。
    int rgw_mkdir(rgw_fs *fs,
                  rgw_file_handle *parent_fh,
                  const char *name, stat *st, uint32_t mask,
                  rgw_file_handle **fh, uint32_t flags)

    # 源和目标各由父目录与名称定位，底层先复制再删除源对象。
    int rgw_rename(rgw_fs *fs,
                   rgw_file_handle *olddir, const char* old_name,
                   rgw_file_handle *newdir, const char* new_name,
                   uint32_t flags)

    # 按父目录和名称删除对应条目，调用者无需先打开目标。
    int rgw_unlink(rgw_fs *fs,
                   rgw_file_handle *parent_fh, const char* path,
                   uint32_t flags)

    # 按续读位置逐项回调，回调与外层调用都约定返回负九千时检查 Python 异常。
    int rgw_readdir(rgw_fs *fs,
                    rgw_file_handle *parent_fh, uint64_t *offset,
                    int (*cb)(const char *name, void *arg, uint64_t offset, stat *st, uint32_t st_mask, uint32_t flags) nogil except? -9000,
                    void *cb_arg, bool *eof, uint32_t flags) except? -9000

    # 从句柄取得文件属性，成功后调用方才可读取输出结构。
    int rgw_getattr(rgw_fs *fs,
                    rgw_file_handle *fh, stat *st,
                    uint32_t flags)

    # 只提交掩码选中的属性，操作标志另传。
    int rgw_setattr(rgw_fs *fs, rgw_file_handle *fh, stat *st,
                    uint32_t mask, uint32_t flags)

    # 长度参数以字节计，当前原生实现直接返回成功，未执行截断。
    int rgw_truncate(rgw_fs *fs, rgw_file_handle *fh, uint64_t size, uint32_t flags)

    # 实际传入待打开的文件句柄，目录会被原生层拒绝。
    int rgw_open(rgw_fs *fs, rgw_file_handle *parent_fh,
                 uint32_t posix_flags, uint32_t flags)

    # 结束该句柄的写事务，是否归还引用由关闭标志决定。
    int rgw_close(rgw_fs *fs, rgw_file_handle *fh,
                  uint32_t flags)

    # 从字节偏移处最多读入指定长度，实际填充量由输出参数返回。
    int rgw_read(rgw_fs *fs,
                 rgw_file_handle *fh, uint64_t offset,
                 size_t length, size_t *bytes_read, void *buffer,
                 uint32_t flags)

    # 按字节偏移续写，返回状态与已写字节数分开传递。
    int rgw_write(rgw_fs *fs,
                  rgw_file_handle *fh, uint64_t offset,
                  size_t length, size_t *bytes_written, void *buffer,
                  uint32_t flags)

    # 当前实现直接返回零，不能用这个结果证明写事务已经结束。
    int rgw_fsync(rgw_fs *fs, rgw_file_handle *fh,
                  uint32_t flags)

    # 接口接收字节范围，当前提交逻辑仍把写收尾留给关闭或定时器。
    int rgw_commit(rgw_fs *fs, rgw_file_handle *fh,
                   uint64_t offset, uint64_t length, uint32_t flags)
