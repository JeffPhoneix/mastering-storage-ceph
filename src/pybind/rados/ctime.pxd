# cython: embedsignature=True

cdef extern from "time.h":
    # 对象修改时间和快照创建时间均以自纪元起的整秒数传递。
    ctypedef long int time_t
    # 表示秒以内的微秒分量，转换为纳秒时需乘以一千。
    ctypedef long int suseconds_t


cdef extern from "sys/time.h":
    # 对象锁使用相对持续时间，绑定在未指定时长时直接传空指针。
    cdef struct timeval:
        # 指定时长时，共享锁和独占锁都将传入的秒数写到此处。
        time_t tv_sec
        # 底层转换还会读取微秒分量，整秒时应为零，绑定的两处加锁调用只显式赋了秒数。
        suseconds_t tv_usec
