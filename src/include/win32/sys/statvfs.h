#ifndef _SYS_STATVFS_H
#define _SYS_STATVFS_H  1

// 文件计数用无符号 64 位数保存，客户端写入的 -1 在这些字段中表现为全位为一。
typedef unsigned __int64 fsfilcnt64_t;
// 容量字段按块计数，使用 64 位宽度容纳大文件系统的块数。
typedef unsigned __int64 fsblkcnt64_t;
// Client::_statfs 用同宽的临时量计算配额块数，先比较再相减以免超额时无符号下溢。
typedef unsigned __int64 fsblkcnt_t;

// ceph_statfs 由调用方提供结果空间，Client::_statfs 等统计请求成功后才清零并填写，失败时不能读取结果。
struct statvfs
{
    // Dokan 将块数乘以此值还原为字节数，CephFS 每块取 4 MiB。
    unsigned long int f_bsize;
    // 容量计数的基本单位以字节表示，CephFS 将它设为与 f_bsize 相同的值。
    unsigned long int f_frsize;
    // 启用 client_quota_df 且存在字节配额时取配额上限的整块数，否则由 RADOS 的 KiB 总量换算。
    fsblkcnt64_t f_blocks;
    // 配额路径分别截取上限和已用量的整块数，已用块数达到或超过上限时剩余块数为零。
    fsblkcnt64_t f_bfree;
    // 客户端将用户可用块数设为与 f_bfree 相同的值，Dokan 的两个空闲字节数输出都直接取 f_bfree。
    fsblkcnt64_t f_bavail;
    // 取文件数配额根下递归统计的文件数与子目录数之和，不能据此推算配额上限。
    fsfilcnt64_t f_files;
    // 客户端用 -1 表示未提供空闲文件节点数。
    fsfilcnt64_t f_ffree;
    // 普通用户可用的文件节点数也填 -1，不能当作实际剩余额度。
    fsfilcnt64_t f_favail;
    // Client::_statfs 固定填 -1，调用方无法借此区分不同文件系统。
    unsigned long int f_fsid;
    // 客户端固定返回零，未在此传递挂载选项。
    unsigned long int f_flag;
    // 单个文件名的字节上限取 NAME_MAX，不包含父目录路径。
    unsigned long int f_namemax;
    // 预留空间随结果结构整体清零，客户端不再写入。
    int __f_spare[6];
};
// Client::_do_filelock 从此结构提取锁请求，查询成功时再将解码后的锁信息写回同一结构。
struct flock {
    // 申请时区分共享、独占和解锁，查询返回 F_UNLCK 表示没有冲突锁。
    short l_type;
    // 客户端直接发送 l_start，不按此字段换算偏移，查询结果统一以 SEEK_SET 为基准。
    short l_whence;
    // 锁定区间从文件起点算起的字节偏移，整文件锁从零开始。
    off_t l_start;
    // 区间长度以字节计，零表示从起点一直锁到文件末尾。
    off_t l_len;
    // 进程号随请求发送，客户端另将 owner 最高位置一，指示 MDS 仅凭 owner 即可识别锁持有者。
    pid_t l_pid;
};

// 读锁请求映射为 MDS 的共享锁，允许同一区间存在其他读锁。
#define F_RDLCK 0
// 写锁请求映射为独占锁，与其他持有者的重叠读锁或写锁冲突。
#define F_WRLCK 1
// 解锁请求映射为 CEPH_LOCK_UNLOCK，客户端会清除等待标志。
#define F_UNLCK 2
// 非阻塞设置锁的命令码，供缺少 F_OFD_SETLK 定义时的兼容宏引用。
#define F_SETLK 6

#endif /* _SYS_STATVFS_H */
