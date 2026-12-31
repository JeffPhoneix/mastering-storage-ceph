# 文件属性中的三个时间字段通过系统时间类型传给绑定。
cdef extern from "time.h":
    # 绑定按整秒取值，原生时间戳的纳秒部分不会进入返回值。
    ctypedef long int time_t


# 使用系统声明的结构与文件接口交换属性。
cdef extern from "sys/stat.h":
    # 创建时由掩码选择输入字段，查询时由原生层填充后再转成 StatResult。
    cdef struct stat:
        # 设备号来自句柄状态中的设备标识。
        unsigned long st_dev
        # 原生层用句柄键的对象散列值充当索引节点号。
        unsigned long st_ino
        # 目录取维护的链接计数，普通文件和符号链接均填一。
        unsigned long st_nlink
        # 模式字同时携带文件类型和权限位。
        unsigned int st_mode
        # 文件属主的数字编号与挂载时传入的用户字符串分开存放。
        unsigned int st_uid
        # 所属组号取自句柄保存的所有权信息。
        unsigned int st_gid
        # 布局填充位不参与 Python 属性返回。
        int __pad0
        # 特殊设备号在原生属性清零后没有另行设置。
        unsigned long st_rdev
        # 普通文件和符号链接取字节长度，目录保留零值。
        long int st_size
        # 文件和符号链接报告的块大小为 4096 字节。
        long int st_blksize
        # 按长度整除 512 得出块数，尾部不足一块的部分不计入。
        long int st_blocks
        # 最近访问时间在成功读取后更新。
        time_t st_atime
        # 内容修改时间在查询目录属性时也可能被推进。
        time_t st_mtime
        # 状态变更时间不能当作文件创建时间。
        time_t st_ctime
