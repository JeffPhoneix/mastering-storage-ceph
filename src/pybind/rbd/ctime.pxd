# cython: embedsignature=True

# 沿用系统时间类型，供回收站、复制状态和镜像时间查询共用。
cdef extern from "time.h":
    # 绑定层用纪元秒表示绝对时间，例如回收站延迟保护的截止时刻。
    ctypedef long int time_t
    # 镜像及快照时间查询通过此结构同时返回整秒和秒内余量。
    cdef struct timespec:
        # Python 绑定用整秒字段构造 UTC 日期时间。
        time_t tv_sec
        # 秒内余量以纳秒计，当前绑定构造日期时间时未合入这一部分。
        long tv_nsec
