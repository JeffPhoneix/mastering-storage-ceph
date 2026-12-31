# 这些外部声明供 Cython 访问系统类型，实际布局由对应的 C 头文件确定。
cdef extern from "time.h":
    # 文件时间戳用距 Unix 纪元的整秒数表示，秒以下的部分另存。
    ctypedef long int time_t
    # ceph_statx 用此结构返回各项时间，futimens 也按此格式接收时间。
    cdef struct timespec:
        # to_timespec 先用 int(t) 取出整秒部分。
        time_t      tv_sec
        # 剩余秒数乘以十亿得到纳秒分量。
        long int    tv_nsec

cdef extern from "<utime.h>":
    # utime 和 futime 在一次调用中指定两项时间，精度为秒。
    cdef struct utimbuf:
        # 设置文件的最后访问时间。
        time_t actime
        # 设置文件内容的最后修改时间。
        time_t modtime

cdef extern from "sys/types.h":
    # chmod 用模式位指定权限，mknod 还用其中的文件类型位选择节点类型。
    ctypedef unsigned long mode_t
    # mknod 创建字符或块设备节点时，用 rdev 传入设备号。
    ctypedef unsigned long dev_t
    # chown 系列将负的用户编号转为无符号的 -1，客户端据此保留原属主。
    ctypedef unsigned int uid_t;
    # 组编号独立判断，传入无符号的 -1 时仍可只修改属主。
    ctypedef unsigned int gid_t;

cdef extern from "sys/time.h":
    # utimes 系列按访问时间、修改时间的顺序传入两个 timeval。
    cdef struct timeval:
        # to_timeval 取出时间戳的整秒部分。
        long tv_sec
        # 剩余秒数乘以一百万得到微秒分量，与 timespec 的纳秒单位不同。
        long tv_usec

cdef extern from "sys/statvfs.h":
    # ceph_statfs 成功后，绑定才把客户端填入的统计字段转成 Python 字典。
    cdef struct statvfs:
        # Client 按 4 MiB 报告块大小，不能据此推断文件的条带单元大小。
        unsigned long int f_bsize
        # 下列容量块数乘以此字段可换算为字节，当前每块也是 4 MiB。
        unsigned long int f_frsize
        # 启用 client_quota_df 且有字节配额时按配额上限计块，否则按 RADOS 统计计块。
        unsigned long int f_blocks
        # 配额分支分别折算上限和已用块数，相减时将超额后的空闲块数截为零。
        unsigned long int f_bfree
        # 两个分支都把可用块数设为空闲块数。
        unsigned long int f_bavail
        # 取文件数配额根下递归统计的文件数与子目录数之和。
        unsigned long int f_files
        # Client 用 -1 表示未提供空闲 inode 数，无符号字段读出的是最大值。
        unsigned long int f_ffree
        # 可用 inode 数也填 -1，不能据此计算剩余文件配额。
        unsigned long int f_favail
        # 客户端固定填 -1，不能用它区分 CephFS 实例。
        unsigned long int f_fsid
        # 客户端固定填零，此处无法读出实际挂载选项。
        unsigned long int f_flag
        # NAME_MAX 限制单个文件名的字节数，不含父目录路径。
        unsigned long int f_namemax
        # 绑定不读取这段填充，也不把它放入返回字典。
        unsigned long int f_padding[32]

cdef extern from "<sys/uio.h>":
    # to_iovec 按列表顺序为每个缓冲区建一项，文件偏移由整次调用另传。
    cdef struct iovec:
        # 读时指向可写的 bytearray，写时指向 bytes，调用结束只释放描述符数组。
        void *iov_base
        # 本段长度以字节计，Client 汇总各段后按实际读取的字节数回填。
        size_t iov_len

