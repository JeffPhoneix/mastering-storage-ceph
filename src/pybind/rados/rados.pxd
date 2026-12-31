# cython: language_level=3
# cython: embedsignature=True
#
# Shared object for librbdpy
#
# Copyright 2016 Mehdi Abaakouk <sileht@redhat.com>

cdef extern from *:
    """
    #ifdef BUILD_DOC
    typedef void* rados_t;
    typedef void* rados_config_t;
    typedef void* rados_ioctx_t;
    #else
    #include "rados/librados.h"
    #endif
    """
    # 集群句柄由创建接口填入，关闭时交还 librados。
    ctypedef void* rados_t
    # 从外部胶囊取出的配置上下文供创建集群句柄时使用。
    ctypedef void* rados_config_t
    # 池级句柄随对象请求传入，底层据此取得 IoCtxImpl。
    ctypedef void* rados_ioctx_t


# 对外共享集群包装类型，让其他 Cython 绑定能取用同一连接。
cdef class Rados(object):
    cdef:
        # 原生客户端由 connect 启动，shutdown 结束其使用期。
        rados_t cluster
        # 本地状态区分配置中、已连接和已关闭，供 require_state 筛选。
        public object state
        # 保留旧版日志回调和用户参数，供原生回调借用。
        public object monitor_callback
        # 新版订阅另存回调元组，切换版本时清掉另一项。
        public object monitor_callback2
        # 参数解析成功后记下原始序列，剩余参数另行返回。
        public object parsed_args
        # 文件加载之前写入的配置默认值。
        public object conf_defaults
        # 保留文件选择值，区分跳过、默认搜索和指定路径。
        public object conffile
        # 保存调用者给出的短标识，完整实体名另行生成。
        public object rados_id


# 一个池上下文承载后续请求的定位设置和回调引用。
cdef class Ioctx(object):
    cdef:
        # 持有父客户端，复制上下文时通过它重新打开池。
        object rados
        # 打开池成功后接收句柄，close 释放本层引用。
        rados_ioctx_t io
        # 按编号打开时这里保存编号字符串，真实池名需另查。
        public object name
        # 开关状态供显式检查和重复关闭时使用。
        public object state
        # 缓存当前定位键，供对象包装器临时切换后恢复。
        public object locator_key
        # 默认空串表示默认命名空间，枚举时还可指定全部空间。
        public object nspace

        # TODO(sileht): we need to track leaving completion objects
        # I guess we can do that in a lighter ways, but keep code simple
        # as before for now
        # 仅传 onsafe 也会入表，但此时没有原生回调在完成后移除该引用。
        public object safe_completions
        # 在提交前保活带 oncomplete 的对象，正常回调结束或提交失败时移除。
        public object complete_completions
        # 同一把锁协调提交线程追加引用和完成路径删除引用，原生写队列另有锁。
        public object lock
