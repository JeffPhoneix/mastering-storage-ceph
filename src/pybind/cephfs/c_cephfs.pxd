# cython: language_level=3
# cython: legacy_implicit_noexcept=True

# 读写 C 接口时沿用固定宽度整数，保留大文件偏移和快照编号的位宽。
from libc.stdint cimport *
# 从本地类型声明引入时间、文件模式和向量读写缓冲区等系统类型。
from types cimport *

# dirent struct with common fields and platform-specific d_off handling
cdef extern from *:
    """
    #include <dirent.h>
    #if defined(__FreeBSD__) || defined(__APPLE__)
    #define DIRENT_D_OFF(d) 0UL
    #else
    #define DIRENT_D_OFF(d) ((d)->d_off)
    #endif
    """
    # Declare struct with common fields
    # 普通目录遍历和快照差异遍历共用这些字段构造 Python 的 DirEntry。
    cdef struct dirent:
        # 目录项所指的 inode 编号，同一文件的多个硬链接可共享此值。
        long int d_ino
        # 客户端按目录项结构的对齐要求计算记录字节数，包含名称和填充。
        unsigned short int d_reclen
        # 由文件类型位转换而来，供调用方区分目录、普通文件和符号链接。
        unsigned char d_type
        # 以空字符结尾的单个分量，复制到 Python 后才可复用目录项缓冲区。
        char d_name[256]
        # Note: d_off only on Linux - use DIRENT_D_OFF macro to access

    # Macro to get d_off portably
    # 返回下一项的位置标记，FreeBSD 和 macOS 上固定返回零，保存游标应使用 telldir。
    unsigned long DIRENT_D_OFF(dirent *d)

cdef extern from "../include/platform_errno.h":
    # 将 Ceph 错误号常量映射为宿主系统的编号，供绑定按错误类别构造异常。
    int32_t ceph_to_hostos_errno(int32_t e)

cdef extern from "cephfs/ceph_ll_client.h":
    # 查询和更新共用 ceph_statx 结构，读取结果和选择待改字段使用不同的掩码。
    cdef struct statx "ceph_statx":
        # Client 标记实际填入的属性组，一次请求可能顺带返回同组的其他字段。
        uint32_t    stx_mask
        # 建议的 I/O 块大小取条带单元与 4096 字节中的较大值。
        uint32_t    stx_blksize
        # 已解除链接的目录计零，正常目录计自身、父目录中的入口和子目录的回链。
        uint32_t    stx_nlink
        # 所有者的用户编号，更新时须在写入掩码中选中 UID。
        uint32_t    stx_uid
        # 所属组的编号，可独立于所有者更新。
        uint32_t    stx_gid
        # 文件类型位始终填入，读取完整权限位还要看 CEPH_STATX_MODE。
        uint16_t    stx_mode
        # 启用 inode 编号映射时返回映射值，不能直接拿它拼接后端对象名。
        uint64_t    stx_ino
        # 普通文件取有效字节长度，目录可按配置返回递归字节数或目录统计值。
        uint64_t    stx_size
        # 普通文件按逻辑长度向上折算为 512 字节块，目录固定为一块。
        uint64_t    stx_blocks
        # Client 用快照编号填充设备字段，以区分不同快照中的同一 inode。
        uint64_t    stx_dev
        # 特殊文件所代表的设备号，与标识快照视图的 stx_dev 分开。
        uint64_t    stx_rdev
        # 最近访问时间，以下 timespec 均以秒和秒内纳秒表示。
        timespec    stx_atime
        # 返回 inode 状态变更时间与数据修改时间中较晚的一个。
        timespec    stx_ctime
        # 最近修改文件内容的时间，可与访问时间分别指定。
        timespec    stx_mtime
        # 创建时间随所有者和权限属性一起填入。
        timespec    stx_btime
        # 取 inode 的 change_attr，和状态变更时间一样需要完整的共享能力集合。
        uint64_t    stx_version

# 绑定可在释放 GIL 后调用这些接口，挂载状态和文件句柄仍由客户端管理。
cdef extern from "cephfs/libcephfs.h" nogil:
    # 挂载句柄保存配置、默认访问身份和 Client，文件描述符只在所属客户端内有效。
    cdef struct ceph_mount_info:
        pass

    # 目录流持有遍历位置和可复用的目录项，使用完毕须交给 closedir。
    cdef struct ceph_dir_result:
        pass

    # 创建快照时由调用方提供键值对，查询时由库分配返回副本。
    cdef struct snap_metadata:
        # 查询结果的键指向整块键值内存的起点，释放时以它为准。
        const char *key
        # 查询结果的值紧跟在键的终止符之后，不能单独释放。
        const char *value

    # 查询快照后先复制编号和元数据，再释放库分配的内容。
    cdef struct snap_info:
        # 快照自身的编号，可与差异目录项携带的快照编号对照。
        uint64_t id
        # 数组元素个数，为零时库可能没有写入数组指针。
        size_t nr_snap_metadata
        # 只在计数非零时遍历，绑定将每对字符串按 UTF-8 解码为字典项。
        snap_metadata *snap_metadata

    # 第一版由绑定内嵌保存比较状态，打开和关闭时传入同一结构的地址。
    cdef struct ceph_snapdiff_info:
        pass

    # 第二版由库分配比较状态并保存筛选掩码，绑定只保留指针。
    cdef struct ceph_snapdiff_info2:
        pass

    # 一次成功的差异读取同时给出目录项及其所属的快照。
    cdef struct ceph_snapdiff_entry_t:
        # 按值写入调用方的结果结构，沿用普通目录项的名称和类型解释。
        dirent dir_entry
        # 绑定把此值传给 d_snapid，以区分差异项来自哪个快照视图。
        uint64_t snapid

    # 借用已有的 RADOS 客户端指针，以取得它持有的 CephContext。
    ctypedef void* rados_t

    # 获取本地库的版本字符串，绑定取三个整数输出组成版本元组。
    const char *ceph_version(int *major, int *minor, int *patch)

    # 按可选的客户端身份创建可配置的挂载句柄，成功后仍须初始化和挂载。
    int ceph_create(ceph_mount_info **cmount, const char * const id)
    # 复用已有集群的上下文创建独立挂载句柄，挂载前可另选文件系统。
    int ceph_create_from_rados(ceph_mount_info **cmount, rados_t cluster)
    # 初始化客户端，绑定仅在返回零后从配置阶段进入已初始化状态。
    int ceph_init(ceph_mount_info *cmount)
    # 如有挂载先卸载，再销毁句柄，调用方不得继续使用原指针。
    void ceph_shutdown(ceph_mount_info *cmount)

    # 初始化后可取客户端地址字符串，复制后由调用方用 ceph_buffer_free 释放。
    int ceph_getaddrs(ceph_mount_info* cmount, char** addrs)
    # 返回当前挂载的文件系统编号，未挂载时返回负的 ENOTCONN。
    int64_t ceph_get_fs_cid(ceph_mount_info *cmount)
    # 解析配置文件列表并应用变更，解析失败时把错误交回调用方。
    int ceph_conf_read_file(ceph_mount_info *cmount, const char *path_list)
    # 按参数个数解析字符串数组，成功后应用其中的 Ceph 配置选项。
    int ceph_conf_parse_argv(ceph_mount_info *cmount, int argc, const char **argv)
    # 按字节容量读取选项，绑定遇 ENAMETOOLONG 翻倍重试，遇 ENOENT 返回 None。
    int ceph_conf_get(ceph_mount_info *cmount, const char *option, char *buf, size_t len)
    # 用字符串设置单个选项，只有配置层接受该值后才应用变更。
    int ceph_conf_set(ceph_mount_info *cmount, const char *option, const char *value)
    # 挂载前以秒设置 client_mount_timeout，已挂载时返回负的 EINVAL。
    int ceph_set_mount_timeout(ceph_mount_info *cmount, uint32_t timeout)

    # 以默认访问身份挂载指定子树，Client 挂载失败时清理内部资源并保留错误码。
    int ceph_mount(ceph_mount_info *cmount, const char *root)
    # 在挂载前记录目标文件系统名，已挂载时拒绝切换并返回负的 EISCONN。
    int ceph_select_filesystem(ceph_mount_info *cmount, const char *fs_name)
    # 正常卸载并关闭内部客户端，外层句柄仍可用于再次挂载。
    int ceph_unmount(ceph_mount_info *cmount)
    # 中止已挂载客户端的连接并清除挂载标志，不能据此判断脏数据已写回。
    int ceph_abort_conn(ceph_mount_info *cmount)
    # 返回客户端实例的全局编号，未初始化时返回零。
    uint64_t ceph_get_instance_id(ceph_mount_info *cmount)
    # 对已打开的文件查询 want 选中的属性，省去重新解析路径。
    int ceph_fstatx(ceph_mount_info *cmount, int fd, statx *stx, unsigned want, unsigned flags)
    # 按路径查询属性，flags 可控制是否跟随末尾链接以及是否向服务端同步。
    int ceph_statx(ceph_mount_info *cmount, const char *path, statx *stx, unsigned want, unsigned flags)
    # 从目录描述符定位相对路径，当前平台不接受的标志会在进入 Client 前被拒绝。
    int ceph_statxat(ceph_mount_info *cmount, int dirfd, const char *relpath,
                     statx *stx, unsigned want, unsigned flags)
    # 按路径查询文件系统容量，解释块数时应同时读取返回的块大小。
    int ceph_statfs(ceph_mount_info *cmount, const char *path, statvfs *stbuf)

    # 只提交 mask 选中的 CEPH_SETATTR 字段，绑定按这些位从字典填充结构。
    int ceph_setattrx(ceph_mount_info *cmount, const char *relpath, statx *stx, int mask, int flags)
    # 通过描述符修改已打开的 inode，未选中的字段无需初始化。
    int ceph_fsetattrx(ceph_mount_info *cmount, int fd, statx *stx, int mask)

    # 绑定的回调重新取得 GIL，分别按长度复制数据和状态文本，通知结果对象后释放其引用。
    ctypedef void (*libcephfs_c_completion_t)(int rc, const void* out, size_t outlen, const void* outs, size_t outslen, void* ud) nogil
    # one_shot 限制重发，返回零表示已受理，立即失败则由提交方撤销为回调增加的引用。
    int ceph_mds_command2(ceph_mount_info* cmount, const char* mds_spec, const char** cmd, size_t cmdlen, const char* inbuf, size_t inbuflen, int one_shot, libcephfs_c_completion_t c, void* ud)

    # 同步等待 MDS 命令结束，调用方按长度复制数据和状态文本后分别释放两个输出。
    int ceph_mds_command(ceph_mount_info *cmount, const char *mds_spec, const char **cmd, size_t cmdlen,
                         const char *inbuf, size_t inbuflen, char **outbuf, size_t *outbuflen,
                         char **outs, size_t *outslen)
    # 在同一挂载内把源目录项移到目标路径，已打开的句柄仍指向原 inode。
    int ceph_rename(ceph_mount_info *cmount, const char *from_, const char *to)
    # 为已有文件增加目录项，新旧名称共享文件内容和属性。
    int ceph_link(ceph_mount_info *cmount, const char *existing, const char *newname)
    # 移除路径末尾的目录项，删除符号链接时保留其目标。
    int ceph_unlink(ceph_mount_info *cmount, const char *path)
    # 以 dirfd 为相对路径起点，指定 AT_REMOVEDIR 时按目录删除。
    int ceph_unlinkat(ceph_mount_info *cmount, int dirfd, const char *relpath, int flags)
    # 把 existing 作为目标文本写入 newname，创建时无需目标已存在。
    int ceph_symlink(ceph_mount_info *cmount, const char *existing, const char *newname)
    # 目录描述符用于定位新链接，写入的相对目标文本仍由以后访问链接时解析。
    int ceph_symlinkat(ceph_mount_info *cmount, const char *existing, int fd, const char *newname)
    # 读取链接本身的目标文本，按返回字节数取值，不能依赖末尾有空字符。
    int ceph_readlink(ceph_mount_info *cmount, const char *path, char *buf, int64_t size)
    # 相对指定目录读取链接，末尾分量不是符号链接时返回负的 EINVAL。
    int ceph_readlinkat(ceph_mount_info *cmount, const int dirfd, char *path, char *buf, int64_t size)
    # 跟随末尾链接写入二进制属性，size 给出值的字节数，flags 可限制只创建或只替换。
    int ceph_setxattr(ceph_mount_info *cmount, const char *path, const char *name,
                      const void *value, size_t size, int flags)
    # 为已打开的 inode 设置属性，值中含空字节时仍按传入长度写入。
    int ceph_fsetxattr(ceph_mount_info *cmount, int fd, const char *name,
                       const void *value, size_t size, int flags)
    # 不跟随末尾符号链接，绑定在 follow_symlink 为假时选择此入口。
    int ceph_lsetxattr(ceph_mount_info *cmount, const char *path, const char *name,
                       const void *value, size_t size, int flags)
    # 读取目标属性并返回值的字节数，缓冲区过小时应按 ERANGE 处理。
    int ceph_getxattr(ceph_mount_info *cmount, const char *path, const char *name,
                      void *value, size_t size)
    # 通过描述符读取属性，绑定只将返回长度以内的内容复制为 bytes。
    int ceph_fgetxattr(ceph_mount_info *cmount, int fd, const char *name,
                       void *value, size_t size)
    # 读取链接自身的属性，目标文件上同名的属性不会替代它。
    int ceph_lgetxattr(ceph_mount_info *cmount, const char *path, const char *name,
                       void *value, size_t size)
    # 跟随末尾链接删除指定属性，删除整个键与设置空值含义不同。
    int ceph_removexattr(ceph_mount_info *cmount, const char *path, const char *name)
    # 从已打开的 inode 删除指定键，路径改名不影响描述符指向。
    int ceph_fremovexattr(ceph_mount_info *cmount, int fd, const char *name)
    # 删除链接自身的属性，保留目标文件上的同名键。
    int ceph_lremovexattr(ceph_mount_info *cmount, const char *path, const char *name)
    # 按空字符分隔返回属性名，Client 跳过 ceph. 前缀的键，容量为零时只计算总字节数。
    int ceph_listxattr(ceph_mount_info *cmount, const char *path, char *list, size_t size)
    # 枚举描述符对应的属性名，缓冲区无法容纳完整列表时返回负的 ERANGE。
    int ceph_flistxattr(ceph_mount_info *cmount, int fd, char *list, size_t size)
    # 列出链接本身的属性名，返回字节数包括各名称末尾的空字符。
    int ceph_llistxattr(ceph_mount_info *cmount, const char *path, char *list, size_t size)
    # 按源类型复制普通文件内容、重建符号链接或仅创建目标目录，不递归复制子项。
    int ceph_fcopyfile(ceph_mount_info *cmount, const char *spath, const char *dpath, mode_t mode)
    # 客户端取得写能力后，只有启用对象缓存且持有缓冲写或惰性 I/O 能力时才可缓存写入。
    # O_DIRECT 排除缓冲写，普通缓存写由 ObjectCacher 按文件布局拆成对象区间，写回时交给 Objecter。
    # 负偏移使用句柄位置，成功返回实际写入字节数，缓存写的后台错误仍可能在 fsync 时报告。
    int ceph_write(ceph_mount_info *cmount, int fd, const char *buf, int64_t size, int64_t offset)
    # 从指定字节偏移顺序写入 iovcnt 段数据，返回累计字节数，调用方需检查短写。
    int ceph_pwritev(ceph_mount_info *cmount, int fd, iovec *iov, int iovcnt, int64_t offset)
    # 从文件字节偏移读取至多 size 字节，负偏移使用当前文件位置，到达末尾可返回零。
    int ceph_read(ceph_mount_info *cmount, int fd, char *buf, int64_t size, int64_t offset)
    # 按向量顺序填充可写缓冲区，短读时只有返回总字节数覆盖的部分有效。
    int ceph_preadv(ceph_mount_info *cmount, int fd, iovec *iov, int iovcnt, int64_t offset)
    # 以 owner 标识整文件锁的持有者，共享或排他请求带 LOCK_NB 时不等待冲突解除。
    int ceph_flock(ceph_mount_info *cmount, int fd, int operation, uint64_t owner)
    # 用 mode 指定节点类型和权限，创建设备节点时由 rdev 提供设备号。
    int ceph_mknod(ceph_mount_info *cmount, const char *path, mode_t mode, dev_t rdev)

    # 有效描述符在释放句柄后即从映射中移除，即使释放报错也不能用原编号重试关闭。
    int ceph_close(ceph_mount_info *cmount, int fd)
    # 已有文件无需截断且能力足够时可在本地核验路径授权，否则可能向 MDS 提交打开请求。
    # 用挂载的默认身份打开文件，已有文件按配置检查访问权限，成功返回客户端分配的描述符。
    int ceph_open(ceph_mount_info *cmount, const char *path, int flags, mode_t mode)
    # 从 dirfd 解析相对路径，flags 决定打开方式，mode 用于需要创建文件的情形。
    int ceph_openat(ceph_mount_info *cmount, int dirfd, const char *relpath, int flags, mode_t mode)

    # 在已有父目录下创建一级目录，mode 指定请求的权限。
    int ceph_mkdir(ceph_mount_info *cmount, const char *path, mode_t mode)
    # 相对目录描述符创建子目录，无需切换客户端的当前工作目录。
    int ceph_mkdirat(ceph_mount_info *cmount, int dirfd, const char *relpath, mode_t mode)

    # 在指定目录创建命名快照，库按元素个数复制键值对，重复键保留首个值。
    int ceph_mksnap(ceph_mount_info *cmount, const char *path, const char *name, mode_t mode, snap_metadata *snap_metadata, size_t nr_snap_metadata)
    # 以目录路径和快照名定位待删除的快照，保留原目录。
    int ceph_rmsnap(ceph_mount_info *cmount, const char *path, const char *name)
    # 按快照路径查询编号和元数据，复制键值中途分配失败时库会回收已分配部分。
    int ceph_get_snap_info(ceph_mount_info *cmount, const char *path, snap_info *snap_info)
    # 对非空查询结果逐项释放键值共用的内存，再释放数组，外层结构仍归调用方。
    void ceph_free_snap_info_buffer(snap_info *snap_info)
    # 按 op_flag 对快照路径下的单个元数据键执行创建、更新或删除。
    int ceph_do_snap_md_op(ceph_mount_info *cmount, const char *path,
                           const char *md_key, const char *md_val,
                           const unsigned int op_flag)

    # 沿路径逐级补建缺失目录，后续分量失败时先前创建的目录仍可能存在。
    int ceph_mkdirs(ceph_mount_info *cmount, const char *path, mode_t mode)
    # 释放目录流，若由 fdopendir 创建还会关闭关联的文件描述符。
    int ceph_closedir(ceph_mount_info *cmount, ceph_dir_result *dirp)
    # 打开目录并通过二级指针交回遍历句柄，成功后配对调用 closedir。
    int ceph_opendir(ceph_mount_info *cmount, const char *name, ceph_dir_result **dirpp)
    # 将已打开的目录描述符交给目录流管理，成功后应通过目录流关闭它。
    int ceph_fdopendir(ceph_mount_info *cmount, int dirfd, ceph_dir_result** dirpp)
    # 把目录流重置到起点，下一次读取从头开始。
    void ceph_rewinddir(ceph_mount_info *cmount, ceph_dir_result *dirp)
    # 保存当前遍历位置供 seekdir 恢复，不能按目录项字节长度推算下一位置。
    int64_t ceph_telldir(ceph_mount_info *cmount, ceph_dir_result *dirp)
    # 用同一目录流保存的位置恢复遍历，回退时客户端可能丢弃已缓存的目录项。
    void ceph_seekdir(ceph_mount_info *cmount, ceph_dir_result *dirp, int64_t offset)
    # 改变此客户端解析相对路径的起点，宿主进程的工作目录不受影响。
    int ceph_chdir(ceph_mount_info *cmount, const char *path)
    # 返回目录流内可复用的条目，空指针既可能表示结束也可能表示出错，绑定均转为 None。
    dirent * ceph_readdir(ceph_mount_info *cmount, ceph_dir_result *dirp)
    # 比较两个快照下的相对目录，一侧目录缺失时可借该侧快照根目录取得编号。
    int ceph_open_snapdiff(ceph_mount_info *cmount,
                           const char *root_path,
                           const char *rel_path,
                           const char *snap1,
                           const char *snap2,
                           ceph_snapdiff_info *out)
    # 保存差异筛选掩码并分配句柄，打开目录失败时关闭已开目录并销毁该句柄。
    int ceph_open_snapdiff2(ceph_mount_info *cmount,
                            const char *root_path,
                            const char *rel_path,
                            const char *snap1,
                            const char *snap2,
                            unsigned snapdiff_mask,
                            ceph_snapdiff_info2 **out)
    # 正值表示读到差异项，零表示遍历结束，负值由绑定转为异常。
    int ceph_readdir_snapdiff(ceph_snapdiff_info *snapdiff, ceph_snapdiff_entry_t *out)
    # 使用打开时保存的掩码筛选差异，仅在返回正值时消费输出结构。
    int ceph_readdir_snapdiff2(ceph_snapdiff_info2 *snapdiff, ceph_snapdiff_entry_t *out)
    # 在挂载有效时关闭辅助目录和主目录，并清空调用方结构中的指针。
    int ceph_close_snapdiff(ceph_snapdiff_info *snapdiff)
    # 非空句柄即使内部关闭报错也会被删除，调用方不能再次使用它。
    int ceph_close_snapdiff2(ceph_snapdiff_info2 *snapdiff)
    # 以删除目录的方式解除路径关联，非空目录不能直接删除。
    int ceph_rmdir(ceph_mount_info *cmount, const char *path)
    # 返回挂载句柄持有的路径字符串，调用方应及时复制，不能自行释放。
    const char* ceph_getcwd(ceph_mount_info *cmount)
    # 等待本客户端的脏数据、能力更新和未确认的元数据请求，当前实现未传回缓存刷新等待的错误码。
    int ceph_sync_fs(ceph_mount_info *cmount)
    # 启用对象缓存时，Client 保留 inode 引用并释放 client_lock 等待写回，回调完成后重新取锁。
    # 非零只要求数据同步，零还等待相关元数据提交，刷新成功后仍检查句柄记录的异步错误。
    int ceph_fsync(ceph_mount_info *cmount, int fd, int syncdataonly)
    # 非零启用宽松一致性模式，切换时客户端调整打开引用并重新评估所需能力。
    int ceph_lazyio(ceph_mount_info *cmount, int fd, int enable)
    # 当前实现忽略范围，按整文件同步数据，找到句柄后未向上传递内部同步的返回码。
    int ceph_lazyio_propagate(ceph_mount_info *cmount, int fd, int64_t offset, size_t count)
    # 尝试整文件同步后，只有文件缓存能力的引用数为零才使缓存失效并重新查询大小。
    int ceph_lazyio_synchronize(ceph_mount_info *cmount, int fd, int64_t offset, size_t count)
    # 按字节指定起点和正长度，当前实现拒绝模式零，打洞必须同时指定保留文件大小。
    int ceph_fallocate(ceph_mount_info *cmount, int fd, int mode, int64_t offset, int64_t length)

    # 跟随末尾符号链接修改目标权限，只选中模式字段。
    int ceph_chmod(ceph_mount_info *cmount, const char *path, mode_t mode)
    # 对链接自身设置模式，客户端按 AT_SYMLINK_NOFOLLOW 解析路径。
    int ceph_lchmod(ceph_mount_info *cmount, const char *path, mode_t mode)
    # 按已打开的描述符修改权限，无需再次查找文件名。
    int ceph_fchmod(ceph_mount_info *cmount, int fd, mode_t mode)
    # 从目录描述符解析相对路径，flags 中的 AT_SYMLINK_NOFOLLOW 阻止跟随末尾链接。
    int ceph_chmodat(ceph_mount_info *cmount, int dirfd, const char *relpath,
                     mode_t mode, int flags)

    # 跟随末尾链接修改目标归属，路径版本将用户和组一起交给属性更新逻辑。
    int ceph_chown(ceph_mount_info *cmount, const char *path, int uid, int gid)
    # 修改符号链接自身的所有者或所属组，目标文件归属不变。
    int ceph_lchown(ceph_mount_info *cmount, const char *path, int uid, int gid)
    # 按描述符更新文件归属，用户或组编号为 -1 时跳过对应字段。
    int ceph_fchown(ceph_mount_info *cmount, int fd, int uid, int gid)
    # 相对指定目录变更归属，是否跟随末尾符号链接由 flags 决定。
    int ceph_chownat(ceph_mount_info *cmount, int fd, const char *relpath,
                     int uid, int gid, int flags)

    # 按 whence 选择定位基准，返回新的绝对字节位置，失败返回负错误码。
    int64_t ceph_lseek(ceph_mount_info *cmount, int fd, int64_t offset, int whence)
    # 释放库为地址或同步命令输出分配的缓冲区，借用的目录项和路径不适用。
    void ceph_buffer_free(char *buf)
    # 设置挂载句柄的创建权限掩码，此版本返回刚写入的新掩码。
    mode_t ceph_umask(ceph_mount_info *cmount, mode_t mode)

    # 通过路径以整秒设置访问时间和修改时间。
    int ceph_utime(ceph_mount_info *cmount, const char *path, utimbuf *buf)
    # 通过描述符把 utimbuf 中的两个秒值应用到已打开的文件。
    int ceph_futime(ceph_mount_info *cmount, int fd, utimbuf *buf)
    # 跟随末尾链接，用两个 timeval 依次指定访问和修改时间，秒内部分以微秒计。
    int ceph_utimes(ceph_mount_info *cmount, const char *path, timeval times[2])
    # 以微秒精度更新链接自身的两项时间，保留目标的时间戳。
    int ceph_lutimes(ceph_mount_info *cmount, const char *path, timeval times[2])
    # 将访问时间和修改时间按数组顺序写入描述符对应的 inode，秒内部分为微秒。
    int ceph_futimes(ceph_mount_info *cmount, int fd, timeval times[2])
    # 对已打开的文件使用 timespec 表达访问和修改时间，秒内部分为纳秒。
    int ceph_futimens(ceph_mount_info *cmount, int fd, timespec times[2])
    # 相对目录描述符设置纳秒时间，指定 AT_SYMLINK_NOFOLLOW 时更新链接本身。
    int ceph_utimensat(ceph_mount_info* cmount, int fd, const char* relpath,
                       timespec* times, int flags)

    # 从已打开文件的布局取数据池编号，再查该池配置的 size。
    int ceph_get_file_replication(ceph_mount_info *cmount, int fh)
    # 以默认身份解析路径后查询布局所属池的 size，路径查找失败时直接返回错误。
    int ceph_get_path_replication(ceph_mount_info *cmount, const char *path)
    # 按非空池名查 OSDMap，池编号超过有符号 int 上限时返回负的 ERANGE。
    int ceph_get_pool_id(ceph_mount_info *cmount, const char *pool_name)
    # 从 OSDMap 读取池的 size，池不存在时返回负的 ENOENT，此值不反映当前健康副本数。
    int ceph_get_pool_replication(ceph_mount_info *cmount, int pool_id)
    int ceph_debug_get_fd_caps(ceph_mount_info *cmount, int fd)
    int ceph_debug_get_file_caps(ceph_mount_info *cmount, const char *path)
    # 取 MDSMap 的会话自动关闭秒数作为归还能力的期限，未挂载时返回零。
    uint32_t ceph_get_cap_return_timeout(ceph_mount_info *cmount)
    # 初始化后、挂载前设置非空客户端 UUID，Client 更新会话元数据并关闭原有会话。
    void ceph_set_uuid(ceph_mount_info *cmount, const char *uuid)
    # 在已初始化且尚未挂载时设置会话超时，零表示不设期限。
    void ceph_set_session_timeout(ceph_mount_info *cmount, unsigned timeout)
    # Client 在 client_lock 下从句柄对应的 inode 复制布局，此查询不调用 Striper 拆分文件区间。
    # 成功后输出条带单元字节数、轮转对象数、单对象字节容量和数据池编号，失败时不能读取输出。
    int ceph_get_file_layout(ceph_mount_info *cmount, int fh, int *stripe_unit, int *stripe_count, int *object_size, int *pg_pool)
    # 用文件布局中的池编号查名称，长度为零时只返回所需字节数，作为 C 字符串还需留出终止符空间。
    int ceph_get_file_pool_name(ceph_mount_info *cmount, int fh, char *buf, size_t buflen)
    # 取 MDSMap 中首个数据池的名称，绑定遇 ERANGE 扩容重试，再按名称查询池编号。
    int ceph_get_default_data_pool_name(ceph_mount_info *cmount, char *buf, size_t buflen)
