# cython: embedsignature=True

# 对齐 C 接口的固定宽度整数，避免把对象偏移和快照编号缩成普通整型。
from libc.stdint cimport *
# 对象时间戳按秒传递，对象锁的持续时间另用带微秒分量的结构。
from ctime cimport time_t, timeval
# 复用绑定公开的集群、配置和池上下文句柄，供其他扩展传入同一实例。
from rados cimport rados_t, rados_config_t, rados_ioctx_t

cdef extern from "err.h" nogil:
    # 比较区间不匹配时，返回码的绝对值减去此界值得到首个差异的相对偏移。
    cdef int _MAX_ERRNO "MAX_ERRNO"


cdef extern from "rados/rados_types.h" nogil:
    # 列举对象时用此特殊值跨命名空间遍历，空字符串只选默认命名空间。
    cdef char* _LIBRADOS_ALL_NSPACES "LIBRADOS_ALL_NSPACES"
    # 每条确认记录对应一次订阅，解码后由调用方复制内容再统一释放。
    cdef struct notify_ack_t:
        # 取回执中订阅客户端的实例号，同一客户端可以注册多次。
        unsigned long notifier_id
        # 配合实例号区分该客户端的不同订阅。
        unsigned long cookie
        # 回执数据由解码器另行分配，空回复可为空指针。
        char *payload
        # 按字节截取二进制回复，不能以首个零字节作为结束标记。
        unsigned long payload_len

    # 未按时确认的订阅只返回身份信息，没有回复正文。
    cdef struct notify_timeout_t:
        # 标识未确认通知的客户端实例。
        unsigned long notifier_id
        # 用原订阅句柄定位该实例上超时的监听。
        unsigned long cookie

# 允许绑定释放全局解释器锁后调用这些接口，进入 Python 回调时需重新持锁。
cdef extern from "rados/librados.h" nogil:
    # 这组标志作用于复合操作中最近追加的子操作。
    enum:
        # 创建时要求对象尚不存在，已有同名对象会使创建失败。
        _LIBRADOS_OP_FLAG_EXCL "LIBRADOS_OP_FLAG_EXCL"
        # 允许带此标志的子操作失败后整个事务仍成功。
        _LIBRADOS_OP_FLAG_FAILOK "LIBRADOS_OP_FLAG_FAILOK"
        # 提示存储层本次访问位置随机。
        _LIBRADOS_OP_FLAG_FADVISE_RANDOM "LIBRADOS_OP_FLAG_FADVISE_RANDOM"
        # 提示存储层后续访问可能沿当前区间顺序推进。
        _LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL "LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL"
        # 提示近期还会访问这批数据，便于缓存保留。
        _LIBRADOS_OP_FLAG_FADVISE_WILLNEED "LIBRADOS_OP_FLAG_FADVISE_WILLNEED"
        # 提示近期各客户端都不太可能再次访问这批数据。
        _LIBRADOS_OP_FLAG_FADVISE_DONTNEED "LIBRADOS_OP_FLAG_FADVISE_DONTNEED"
        # 仅表示当前客户端不会重用这批数据，其他客户端仍可能访问。
        _LIBRADOS_OP_FLAG_FADVISE_NOCACHE "LIBRADOS_OP_FLAG_FADVISE_NOCACHE"


    # 绑定用这组运算符为对象映射中的键值设置比较条件。
    enum:
        # 两值相等时通过。
        _LIBRADOS_CMPXATTR_OP_EQ "LIBRADOS_CMPXATTR_OP_EQ"
        # 两值不同时通过。
        _LIBRADOS_CMPXATTR_OP_NE "LIBRADOS_CMPXATTR_OP_NE"
        # 严格大于才通过，排除边界值。
        _LIBRADOS_CMPXATTR_OP_GT "LIBRADOS_CMPXATTR_OP_GT"
        # 大于或等于时通过，包含下界。
        _LIBRADOS_CMPXATTR_OP_GTE "LIBRADOS_CMPXATTR_OP_GTE"
        # 严格小于才通过，排除边界值。
        _LIBRADOS_CMPXATTR_OP_LT "LIBRADOS_CMPXATTR_OP_LT"
        # 小于或等于时通过，包含上界。
        _LIBRADOS_CMPXATTR_OP_LTE "LIBRADOS_CMPXATTR_OP_LTE"

    # 提交复合请求时统一选择读路由、排序和缓存策略。
    enum:
        # 使用默认请求策略，不附加操作标志。
        _LIBRADOS_OPERATION_NOFLAG "LIBRADOS_OPERATION_NOFLAG"
        # 允许从可读副本中选择目标以分散读负载。
        _LIBRADOS_OPERATION_BALANCE_READS "LIBRADOS_OPERATION_BALANCE_READS"
        # 结合客户端位置优先选择较近的可读副本。
        _LIBRADOS_OPERATION_LOCALIZE_READS "LIBRADOS_OPERATION_LOCALIZE_READS"
        # 要求读请求也参与与写请求之间的排序。
        _LIBRADOS_OPERATION_ORDER_READS_WRITES "LIBRADOS_OPERATION_ORDER_READS_WRITES"
        # 要求目标端忽略缓存层的常规处理逻辑。
        _LIBRADOS_OPERATION_IGNORE_CACHE "LIBRADOS_OPERATION_IGNORE_CACHE"
        # 请求跳过目标端对象读写锁，与应用创建的命名锁无关。
        _LIBRADOS_OPERATION_SKIPRWLOCKS "LIBRADOS_OPERATION_SKIPRWLOCKS"
        # 定位请求时忽略池的覆盖层映射。
        _LIBRADOS_OPERATION_IGNORE_OVERLAY "LIBRADOS_OPERATION_IGNORE_OVERLAY"
        # 传给创建子操作，遇到已有对象时报错。
        _LIBRADOS_CREATE_EXCLUSIVE "LIBRADOS_CREATE_EXCLUSIVE"
        # 允许重复创建已有对象而保留其内容。
        _LIBRADOS_CREATE_IDEMPOTENT "LIBRADOS_CREATE_IDEMPOTENT"

    # 用头版本标记将后续读取从指定快照切回当前对象。
    cdef uint64_t _LIBRADOS_SNAP_HEAD "LIBRADOS_SNAP_HEAD"

    # 扩展属性迭代器持有枚举结果，由对应的结束接口回收。
    ctypedef void* rados_xattrs_iter_t
    # 对象映射迭代器在构造读请求时取得，执行后才能消费结果。
    ctypedef void* rados_omap_iter_t
    # 对象枚举上下文跨多次取值保存池内遍历进度。
    ctypedef void* rados_list_ctx_t
    # 以无符号编号标识快照，也能承载头版本的特殊值。
    ctypedef uint64_t rados_snap_t
    # 暂存针对单个对象的写入及前置条件，提交时才指定对象。
    ctypedef void *rados_write_op_t
    # 收集同一对象的读子操作和接收结果的位置。
    ctypedef void *rados_read_op_t
    # 每笔异步请求用独立完成句柄关联返回值、等待者和回调。
    ctypedef void *rados_completion_t
    # 回调收到原完成句柄及注册时的指针，绑定借后者找回 Python 对象。
    ctypedef void (*rados_callback_t)(rados_completion_t cb, void *arg)
    ctypedef void (*rados_log_callback_t)(void *arg, const char *line, const char *who,
                                          uint64_t sec, uint64_t nsec, uint64_t seq, const char *level, const char *msg)
    ctypedef void (*rados_log_callback2_t)(void *arg, const char *line, const char *channel, const char *who, const char *name,
                                          uint64_t sec, uint64_t nsec, uint64_t seq, const char *level, const char *msg)
    # 通知回调携带通知编号、订阅句柄、发送方实例号和按字节计长的正文。
    ctypedef void (*rados_watchcb2_t)(void *arg, int64_t notify_id,
                                      uint64_t handle, uint64_t notifier_id,
                                      void *data, size_t data_len)
    # 订阅失效时按句柄报告错误，让调用方识别需重新注册的监听。
    ctypedef void (*rados_watcherrcb_t)(void *pre, uint64_t cookie, int err)


    # 集群容量和对象总数由同一次统计查询填入。
    cdef struct rados_cluster_stat_t:
        # 集群总容量，单位为 KiB。
        uint64_t kb
        # 集群已用容量，单位为 KiB。
        uint64_t kb_used
        # 集群可用容量，单位为 KiB。
        uint64_t kb_avail
        # 集群汇总的对象数，不按字节计量。
        uint64_t num_objects

    # 池统计将空间占用、对象副本状态和累计读写量分别返回。
    cdef struct rados_pool_stat_t:
        # 池已分配的字节数，不能直接当作用户写入的净数据量。
        uint64_t num_bytes
        # 将已分配字节数向上取整到 KiB。
        uint64_t num_kb
        # 池内对象数，与包含副本的计数分开。
        uint64_t num_objects
        # 因快照保留的对象克隆数。
        uint64_t num_object_clones
        # 计入复制后的对象副本总数。
        uint64_t num_object_copies
        # 主副本所在端缺失的对象数。
        uint64_t num_objects_missing_on_primary
        # 恢复时尚未找到可用来源的对象数。
        uint64_t num_objects_unfound
        # 此接口把降级和位置不符的计数相加，不能只按缺副本理解。
        uint64_t num_objects_degraded
        # 池累计读操作次数。
        uint64_t num_rd
        # 累计读取的数据量，单位为 KiB。
        uint64_t num_rd_kb
        # 池累计写操作次数。
        uint64_t num_wr
        # 累计写入的数据量，单位为 KiB。
        uint64_t num_wr_kb

    # 命令输出或原始通知回复复制完后，用库提供的释放函数归还缓冲区。
    void rados_buffer_free(char *buf)

    # 分别取出运行时库的主版本、次版本和修订号。
    void rados_version(int *major, int *minor, int *extra)
    # 用集群名和客户端实体名创建可配置的句柄，连接需另行发起。
    int rados_create2(rados_t *pcluster, const char *const clustername,
                      const char * const name, uint64_t flags)
    # 从已有配置上下文构造客户端，供传入配置胶囊的绑定复用。
    int rados_create_with_context(rados_t *cluster, rados_config_t cct)
    # 建立集群连接，成功后绑定才将客户端标为已连接。
    int rados_connect(rados_t cluster)
    # 结束客户端会话并交还句柄，后续不能再用它发起请求。
    void rados_shutdown(rados_t cluster)
    # 获取连接分配的客户端实例号，用于区分同名实体的不同会话。
    uint64_t rados_get_instance_id(rados_t cluster)
    # 将配置文件读入客户端，空指针让库按默认路径查找。
    int rados_conf_read_file(rados_t cluster, const char *path)
    # 解析库认识的参数，将未消费的参数留给上层程序。
    int rados_conf_parse_argv_remainder(rados_t cluster, int argc, const char **argv, const char **remargv)
    # 从指定环境变量解析配置，空指针使用默认变量。
    int rados_conf_parse_env(rados_t cluster, const char *var)
    # 将选项值以字符串交给配置层校验，失败由绑定转为异常。
    int rados_conf_set(rados_t cluster, char *option, const char *value)
    # 按缓冲区字节容量读取配置文本，空间不足时绑定扩容后重试。
    int rados_conf_get(rados_t cluster, char *option, char *buf, size_t len)

    # 借用池上下文所属的集群句柄，注销监听后用它等待回调退出。
    rados_t rados_ioctx_get_cluster(rados_ioctx_t io)
    # 根据上下文绑定的池填入统计，成功后才能读取输出字段。
    int rados_ioctx_pool_stat(rados_ioctx_t io, rados_pool_stat_t *stats)
    # 按池名返回有符号编号，负值用于区分池不存在等错误。
    int64_t rados_pool_lookup(rados_t cluster, const char *pool_name)
    # 按编号反查池名，缓冲区过小时可扩容重查。
    int rados_pool_reverse_lookup(rados_t cluster, int64_t id, char *buf, size_t maxlen)
    # 未指定所有者和放置规则时按集群默认设置建池。
    int rados_pool_create(rados_t cluster, const char *pool_name)
    # 指定放置规则编号建池，决定新池采用的放置策略。
    int rados_pool_create_with_crush_rule(rados_t cluster, const char *pool_name, uint8_t crush_rule_num)
    # 兼容旧所有者参数，非默认所有者编号会返回参数错误。
    int rados_pool_create_with_auid(rados_t cluster, const char *pool_name, uint64_t auid)
    # 同时传入规则和所有者时仍只接受默认所有者编号。
    int rados_pool_create_with_all(rados_t cluster, const char *pool_name, uint64_t auid, uint8_t crush_rule_num)
    # 沿分层关系查出基础池编号，通过输出参数交回。
    int rados_pool_get_base_tier(rados_t cluster, int64_t pool, int64_t *base_tier)
    # 返回以零字节分隔的池名列表，所需长度超过容量时重新分配。
    int rados_pool_list(rados_t cluster, char *buf, size_t len)
    # 按名称删除整个池，关闭本地池上下文不会触发此操作。
    int rados_pool_delete(rados_t cluster, const char *pool_name)
    int rados_inconsistent_pg_list(rados_t cluster, int64_t pool, char *buf, size_t len)

    # 填入集群级统计，供绑定一次取出容量和对象计数。
    int rados_cluster_stat(rados_t cluster, rados_cluster_stat_t *result)
    # 将集群唯一标识写入字符缓冲区，容量须包含结尾零字节。
    int rados_cluster_fsid(rados_t cluster, char *buf, size_t len)
    # 将客户端地址加入阻止列表，过期时长按秒传递。
    int rados_blocklist_add(rados_t cluster, char *client_address, uint32_t expire_seconds)
    # 取回会话地址字符串，绑定解码后在清理路径释放分配的内存。
    int rados_getaddrs(rados_t cluster, char** addrs)
    # 给池启用应用标记，已有其他应用时可用强制选项确认共用。
    int rados_application_enable(rados_ioctx_t io, const char *app_name,
                                 int force)
    # 池满时仍尝试提交，让服务端判定能否执行或返回空间错误。
    void rados_set_pool_full_try(rados_ioctx_t io)
    # 撤销此上下文的尝试提交标志，恢复通常的池满处理。
    void rados_unset_pool_full_try(rados_ioctx_t io)
    # 列出池上启用的应用，长度指针同时传入容量并接收所需字节数。
    int rados_application_list(rados_ioctx_t io, char *values,
                             size_t *values_len)
    # 按应用名和键读取元数据，缓冲区不足时按返回长度重试。
    int rados_application_metadata_get(rados_ioctx_t io, const char *app_name,
                                       const char *key, char *value,
                                       size_t *value_len)
    # 在当前池的应用名下写入或更新一个元数据值。
    int rados_application_metadata_set(rados_ioctx_t io, const char *app_name,
                                       const char *key, const char *value)
    # 仅删除指定应用的一个元数据键，保留应用标记。
    int rados_application_metadata_remove(rados_ioctx_t io,
                                          const char *app_name, const char *key)
    # 分别填充键和值的字符串序列，调用方按相同位置配对。
    int rados_application_metadata_list(rados_ioctx_t io,
                                        const char *app_name, char *keys,
                                        size_t *key_len, char *values,
                                        size_t *value_len)
    int rados_ping_monitor(rados_t cluster, const char *mon_id, char **outstr, size_t *outstrlen)
    # 向监视器提交命令字符串数组，二进制结果与状态文本分别按长度取回。
    int rados_mon_command(rados_t cluster, const char **cmd, size_t cmdlen,
                          const char *inbuf, size_t inbuflen,
                          char **outbuf, size_t *outbuflen,
                          char **outs, size_t *outslen)
    # 将管理命令送往活动管理器，绑定复制结果后分别释放两块输出。
    int rados_mgr_command(rados_t cluster, const char **cmd, size_t cmdlen,
                          const char *inbuf, size_t inbuflen,
                          char **outbuf, size_t *outbuflen,
                          char **outs, size_t *outslen)
    # 显式指定管理器实例，命令条数与输入数据字节数分别传递。
    int rados_mgr_command_target(rados_t cluster,
                          const char *name,
			  const char **cmd, size_t cmdlen,
                          const char *inbuf, size_t inbuflen,
                          char **outbuf, size_t *outbuflen,
                          char **outs, size_t *outslen)
    # 将命令定向到指定监视器，沿用普通监视器命令的双输出约定。
    int rados_mon_command_target(rados_t cluster, const char *name, const char **cmd, size_t cmdlen,
                                 const char *inbuf, size_t inbuflen,
                                 char **outbuf, size_t *outbuflen,
                                 char **outs, size_t *outslen)
    # 按守护进程编号选择目标存储节点，负返回值表示命令失败。
    int rados_osd_command(rados_t cluster, int osdid, const char **cmd, size_t cmdlen,
                          const char *inbuf, size_t inbuflen,
                          char **outbuf, size_t *outbuflen,
                          char **outs, size_t *outslen)
    # 按归置组标识路由命令，返回的数据与说明文本各有独立长度。
    int rados_pg_command(rados_t cluster, const char *pgstr, const char **cmd, size_t cmdlen,
                         const char *inbuf, size_t inbuflen,
                         char **outbuf, size_t *outbuflen,
                         char **outs, size_t *outslen)
    int rados_monitor_log(rados_t cluster, const char *level, rados_log_callback_t cb, void *arg)
    int rados_monitor_log2(rados_t cluster, const char *level, rados_log_callback2_t cb, void *arg)

    # 等待客户端取得最新的存储集群映射，供后续请求按更新后的布局定位。
    int rados_wait_for_latest_osdmap(rados_t cluster)

    # 以服务名和守护进程名注册实例，并附上编码后的元数据字典。
    int rados_service_register(rados_t cluster, const char *service, const char *daemon, const char *metadata_dict)
    # 更新已注册服务实例的状态字典，实例身份由集群句柄关联。
    int rados_service_update_status(rados_t cluster, const char *status_dict)

    # 按池名打开对象操作上下文，只有成功时才交给绑定管理。
    int rados_ioctx_create(rados_t cluster, const char *pool_name, rados_ioctx_t *ioctx)
    # 已知池编号时直接按编号创建上下文，避免先反查名称。
    int rados_ioctx_create2(rados_t cluster, int64_t pool_id, rados_ioctx_t *ioctx)
    # 交还调用方的上下文引用，在途写入由库另行持有引用。
    void rados_ioctx_destroy(rados_ioctx_t io)
    # 用定位键参与对象放置，同一对象后续访问需保持定位方式一致。
    void rados_ioctx_locator_set_key(rados_ioctx_t io, const char *key)
    # 改变后续请求使用的命名空间，同名对象在不同空间中彼此独立。
    void rados_ioctx_set_namespace(rados_ioctx_t io, const char * nspace)

    # 读取上下文记录的最近对象版本，并发操作可能更新此值。
    uint64_t rados_get_last_version(rados_ioctx_t io)
    # 成功时同时给出对象字节数和按秒表示的修改时间。
    int rados_stat(rados_ioctx_t io, const char *o, uint64_t *psize, time_t *pmtime)
    # 从指定字节偏移覆盖给定长度，未覆盖的原有区间保持不变。
    int rados_write(rados_ioctx_t io, const char *oid, const char *buf, size_t len, uint64_t off)
    # 以整个缓冲区替换对象内容，原对象较长时旧尾部也被截去。
    int rados_write_full(rados_ioctx_t io, const char *oid, const char *buf, size_t len)
    # 从指定偏移重复写入模式，模式长度和目标区间总长度分别按字节传递。
    int rados_writesame(rados_ioctx_t io, const char *oid, const char *buf, size_t data_len, size_t write_len, uint64_t off)
    # 由服务端在对象末尾追加数据，调用方无需先查询长度。
    int rados_append(rados_ioctx_t io, const char *oid, const char *buf, size_t len)
    # 从字节偏移处最多读取指定长度，返回实际字节数，允许短读。
    int rados_read(rados_ioctx_t io, const char *oid, char *buf, size_t len, uint64_t off)
    # 删除当前命名空间和定位键选中的对象，失败返回负错误码。
    int rados_remove(rados_ioctx_t io, const char *oid)
    # 将对象调整到指定字节大小，缩短时丢弃超出新末尾的内容。
    int rados_trunc(rados_ioctx_t io, const char *oid, uint64_t size)
    # 从指定偏移比较数据，匹配返回零，差异位置编码在负返回值中。
    int rados_cmpext(rados_ioctx_t io, const char *o, const char *cmp_buf, size_t cmp_len, uint64_t off)
    # 按名称读取二进制扩展属性，成功返回值为字节数，空间不足可扩容重试。
    int rados_getxattr(rados_ioctx_t io, const char *o, const char *name, char *buf, size_t len)
    # 以显式字节长度设置属性值，使值中可包含零字节。
    int rados_setxattr(rados_ioctx_t io, const char *o, const char *name, const char *buf, size_t len)
    # 只删除指定名称的扩展属性，保留对象数据。
    int rados_rmxattr(rados_ioctx_t io, const char *o, const char *name)
    # 取回对象的扩展属性集合，成功后由迭代器管理结果。
    int rados_getxattrs(rados_ioctx_t io, const char *oid, rados_xattrs_iter_t *iter)
    # 依次取出属性名、值及值的字节数，名称为空指针表示遍历结束。
    int rados_getxattrs_next(rados_xattrs_iter_t iter, const char **name, const char **val, size_t *len)
    # 释放属性枚举状态，调用方须先复制仍需使用的值。
    void rados_getxattrs_end(rados_xattrs_iter_t iter)

    # 依据当前池和命名空间开始对象枚举，保存后续翻页所需的状态。
    int rados_nobjects_list_open(rados_ioctx_t io, rados_list_ctx_t *ctx)
    # 同步取回对象名、定位键和命名空间及各自字节数，返回负的 ENOENT 表示结束。
    int rados_nobjects_list_next2(rados_list_ctx_t ctx,
                                  const char **entry,
                                  const char **key,
                                  const char **nspace,
                                  size_t *entry_size,
                                  size_t *key_size,
                                  size_t *nspace)
    # 即使提前停止遍历也要关闭枚举上下文。
    void rados_nobjects_list_close(rados_list_ctx_t ctx)

    # 先检查调用是否成功，再从输出整数判断该池是否要求对齐。
    int rados_ioctx_pool_requires_alignment2(rados_ioctx_t io, int * requires)
    # 需要对齐时再查询对齐粒度，返回的数值以字节计。
    int rados_ioctx_pool_required_alignment2(rados_ioctx_t io, uint64_t * alignment)

    # 将单个对象恢复到命名池快照中的状态，其他对象不随之回滚。
    int rados_ioctx_snap_rollback(rados_ioctx_t io, const char * oid, const char * snapname)
    # 为当前池创建命名快照，后续可按名称查其编号。
    int rados_ioctx_snap_create(rados_ioctx_t io, const char * snapname)
    # 按名称移除池快照，区别于删除当前版本的对象。
    int rados_ioctx_snap_remove(rados_ioctx_t io, const char * snapname)
    # 将池内快照名解析为读取历史版本所需的编号。
    int rados_ioctx_snap_lookup(rados_ioctx_t io, const char * name, rados_snap_t * id)
    # 将快照编号转回名称，名称缓冲区不足时绑定扩大容量重试。
    int rados_ioctx_snap_get_name(rados_ioctx_t io, rados_snap_t id, char * name, int maxlen)
    # 设置后续请求的读取版本，选中历史快照时普通异步写会被拒绝。
    void rados_ioctx_snap_set_read(rados_ioctx_t io, rados_snap_t snap)
    # 按数组可容纳的编号个数列举快照，成功返回实际数量。
    int rados_ioctx_snap_list(rados_ioctx_t io, rados_snap_t * snaps, int maxlen)
    # 查询快照创建时的秒级时间戳，由绑定转换为日期时间。
    int rados_ioctx_snap_get_stamp(rados_ioctx_t io, rados_snap_t id, time_t * t)
    # 取得上下文关联的池编号，供按编号访问该池的接口使用。
    int64_t rados_ioctx_get_id(rados_ioctx_t io)
    # 将关联池的名称写回指定容量的缓冲区，容量不足时重新查询。
    int rados_ioctx_get_pool_name(rados_ioctx_t io, char *buf, unsigned maxlen)

    # 为调用方自行维护的快照集合分配编号，写上下文需单独更新。
    int rados_ioctx_selfmanaged_snap_create(rados_ioctx_t io,
                                            rados_snap_t *snapid)
    # 以编号移除自管理快照，应用仍需维护其余有效编号。
    int rados_ioctx_selfmanaged_snap_remove(rados_ioctx_t io,
                                            rados_snap_t snapid)
    # 绑定将有效编号降序排列，以最大编号为序号，空集合传零序号。
    int rados_ioctx_selfmanaged_snap_set_write_ctx(rados_ioctx_t io,
                                                   rados_snap_t snap_seq,
                                                   rados_snap_t *snap,
                                                   int num_snaps)
    # 按自管理快照编号回滚一个对象，区别于按池快照名称回滚。
    int rados_ioctx_selfmanaged_snap_rollback(rados_ioctx_t io, const char *oid,
                                              rados_snap_t snapid)

    # 在对象上申请命名独占锁，以凭据区分持有者，时长指针为空时不设到期时间。
    int rados_lock_exclusive(rados_ioctx_t io, const char * oid, const char * name,
                             const char * cookie, const char * desc,
                             timeval * duration, uint8_t flags)
    # 同名共享锁要求标签相符，各持有者凭自己的凭据解锁。
    int rados_lock_shared(rados_ioctx_t io, const char * o, const char * name,
                          const char * cookie, const char * tag, const char * desc,
                          timeval * duration, uint8_t flags)
    # 用当前客户端身份和加锁时的凭据释放该对象上的命名锁。
    int rados_unlock(rados_ioctx_t io, const char * o, const char * name, const char * cookie)
    # 指定目标客户端及其凭据强制解除对应持有记录。
    int rados_break_lock(rados_ioctx_t io, const char *o, const char *name,
                         const char *client, const char *cookie)
    # 返回持有者数及独占标志，客户端、凭据和地址按位置对应，空间不足时按回填长度重试。
    ssize_t rados_list_lockers(rados_ioctx_t io, const char *o, const char *name,
                               int *exclusive, char *tag, size_t *tag_len,
                               char *clients, size_t *clients_len,
                               char *cookies, size_t *cookies_len,
                               char *addrs, size_t *addrs_len)

    # 创建空写操作，后续追加子操作时尚未指定目标对象。
    rados_write_op_t rados_create_write_op()
    # 释放构造写请求所用的句柄，异步结果另由完成句柄承接。
    void rados_release_write_op(rados_write_op_t write_op)

    # 创建空读操作，允许把多个查询合并到一次对象请求。
    rados_read_op_t rados_create_read_op()
    # 释放读操作构造句柄，映射结果迭代器有独立的释放接口。
    void rados_release_read_op(rados_read_op_t read_op)

    # 绑定仅在提供 oncomplete 时注册回调，正常返回后由同一入口接着调用可选的 onsafe。
    # 登记一个可空的完成回调和原样传回的参数，绑定在提交前另行持有待回调对象。
    int rados_aio_create_completion2(void * cb_arg, rados_callback_t cb_complete, rados_completion_t * pc)
    # 只放弃调用方对完成对象的引用，在途请求或待执行回调仍可持有它。
    void rados_aio_release(rados_completion_t c)
    # 两个输出地址须保留到完成，绑定仅在结果非负时读取大小和修改时间。
    int rados_aio_stat(rados_ioctx_t io, const char *oid, rados_completion_t completion, uint64_t *psize, time_t *pmtime)
    # 长度超过 UINT_MAX 的一半或目标为历史快照时直接报错，绑定撤销回调跟踪并抛出异常。
    # 数据复制后，池上下文在锁内登记写序号再交给 Objecter，返回零只表示提交成功。
    # 最终结果由完成处理在锁内发布，随后调度回调并从在途写列表摘除该请求。
    int rados_aio_write(rados_ioctx_t io, const char * oid, rados_completion_t completion, const char * buf, size_t len, uint64_t off)
    # 异步追加由服务端确定写入位置，提交成功后仍需从完成句柄读取结果。
    int rados_aio_append(rados_ioctx_t io, const char * oid, rados_completion_t completion, const char * buf, size_t len)
    # 异步替换整个对象，缓冲区字节数决定写入成功后的对象大小。
    int rados_aio_write_full(rados_ioctx_t io, const char * oid, rados_completion_t completion, const char * buf, size_t len)
    # 只传一份模式数据，另以总字节数和起始偏移描述要填充的区间。
    int rados_aio_writesame(rados_ioctx_t io, const char *oid, rados_completion_t completion, const char *buf, size_t data_len, size_t write_len, uint64_t off)
    # 提交对象删除，目标不存在等执行结果通过完成句柄返回。
    int rados_aio_remove(rados_ioctx_t io, const char * oid, rados_completion_t completion)
    # 绑定将输出缓冲区挂在完成对象上，完成值非负时才表示实际读到的字节数。
    int rados_aio_read(rados_ioctx_t io, const char * oid, rados_completion_t completion, char * buf, size_t len, uint64_t off)
    # 在写列表锁内记下当前序号，等序号不大于该值的写全部出列，后续写及用户回调不在等待条件内。
    int rados_aio_flush(rados_ioctx_t io)
    # 区间比较提交成功后，仍需从完成值区分匹配、差异偏移和操作错误。
    int rados_aio_cmpext(rados_ioctx_t io, const char *o, rados_completion_t completion,  const char *cmp_buf, size_t cmp_len, uint64_t off)
    # 提交删除指定扩展属性的请求，完成时再判断该属性是否成功移除。
    int rados_aio_rmxattr(rados_ioctx_t io, const char *o, rados_completion_t completion, const char *name)

    # 在完成对象锁内读取操作结果，初值也是零，必须先确认请求已完成。
    int rados_aio_get_return_value(rados_completion_t c)
    # 等到完成标志置位且回调指针已清空，回调自身不能用此接口等待自己退出。
    int rados_aio_wait_for_complete_and_cb(rados_completion_t c)
    # 仅等待完成标志置位，等待返回值不代表请求结果，也不保证回调已返回。
    int rados_aio_wait_for_complete(rados_completion_t c)
    # 在锁内检查完成位，失败的请求同样可以处于已完成状态。
    int rados_aio_is_complete(rados_completion_t c)

    # 同步执行对象类方法，输入长度与输出容量均按字节传递。
    int rados_exec(rados_ioctx_t io, const char * oid, const char * cls, const char * method,
                   const char * in_buf, size_t in_len, char * buf, size_t out_len)
    # 提交对象类方法调用，绑定保留输出缓冲区供完成回调按返回长度取值。
    int rados_aio_exec(rados_ioctx_t io, const char * oid, rados_completion_t completion, const char * cls, const char * method,
                       const char * in_buf, size_t in_len, char * buf, size_t out_len)
    # 按显式长度提交二进制属性值，提交状态和最终设置结果分别检查。
    int rados_aio_setxattr(rados_ioctx_t io, const char *o, rados_completion_t completion, const char *name, const char *buf, size_t len)

    # 将已组装的写子操作作为单对象事务执行，可通过时间指针指定修改时间。
    int rados_write_op_operate(rados_write_op_t write_op, rados_ioctx_t io, const char * oid, time_t * mtime, int flags)
    # 提交整个写事务，操作标志作用于整笔请求，完成句柄接收最终状态。
    int rados_aio_write_op_operate(rados_write_op_t write_op, rados_ioctx_t io, rados_completion_t completion, const char *oid, time_t *mtime, int flags)
    # 追加区间比较作为写入条件，绑定传空指针放弃单独接收比较返回码。
    void rados_write_op_cmpext(rados_write_op_t write_op, const char *cmp_buf, size_t cmp_len, uint64_t off, int *prval)
    # 用指定运算符比较映射键的值，条件不满足时默认阻止事务写入。
    void rados_write_op_omap_cmp(rados_write_op_t write_op, const char *key, uint8_t comparison_operator, const char *val, size_t val_len, int *prval)
    # 按相同下标配对键、值和值的字节长度，批量加入映射更新。
    void rados_write_op_omap_set(rados_write_op_t write_op, const char * const* keys, const char * const* vals, const size_t * lens, size_t num)
    # 按键数组删除指定映射项，长度指键的个数。
    void rados_write_op_omap_rm_keys(rados_write_op_t write_op, const char * const* keys, size_t keys_len)
    # 清空对象的键值映射，保留对象本身。
    void rados_write_op_omap_clear(rados_write_op_t write_op)
    # 删除起始键及其后直到结束键之前的映射项，两端键长分别按字节指定。
    void rados_write_op_omap_rm_range2(rados_write_op_t write_op, const char *key_begin, size_t key_begin_len, const char *key_end, size_t key_end_len)
    # 给最近追加的写子操作设置标志，必须先追加目标子操作。
    void rados_write_op_set_flags(rados_write_op_t write_op, int flags)
    # 将带长度的二进制扩展属性更新并入同一写事务。
    void rados_write_op_setxattr(rados_write_op_t write_op, const char *name, const char *value, size_t value_len)
    # 将属性删除并入写事务，与对象数据的修改一起提交。
    void rados_write_op_rmxattr(rados_write_op_t write_op, const char *name)

    # 追加创建动作，独占参数决定已有对象是否报错，绑定不指定类别。
    void rados_write_op_create(rados_write_op_t write_op, int exclusive, const char *category)
    # 追加一段数据到执行该子操作时的对象末尾。
    void rados_write_op_append(rados_write_op_t write_op, const char *buffer, size_t len)
    # 追加整体替换动作，新长度由本次提供的数据长度决定。
    void rados_write_op_write_full(rados_write_op_t write_op, const char *buffer, size_t len)
    # 要求对象版本与给定值相符，防止基于过时版本继续修改。
    void rados_write_op_assert_version(rados_write_op_t write_op, uint64_t ver)
    # 按字节偏移加入局部覆盖动作，只写入给定长度的数据。
    void rados_write_op_write(rados_write_op_t write_op, const char *buffer, size_t len, uint64_t offset)
    # 把删除对象作为事务中的子操作，构造阶段不会删除对象。
    void rados_write_op_remove(rados_write_op_t write_op)
    # 以给定字节位置为新的对象末尾，区别于指定要删除的长度。
    void rados_write_op_truncate(rados_write_op_t write_op, uint64_t offset)
    # 从偏移处将指定长度的区间置零，后续内容无需向前移动。
    void rados_write_op_zero(rados_write_op_t write_op, uint64_t offset, uint64_t len)
    # 将对象类方法并入写事务，绑定传空指针忽略独立的方法返回码。
    void rados_write_op_exec(rados_write_op_t write_op, const char *cls, const char *method, const char *in_buf, size_t in_len, int *prval)
    # 将重复填充并入事务，区分单次模式长度与整个写入区间长度。
    void rados_write_op_writesame(rados_write_op_t write_op, const char *buffer, size_t data_len, size_t write_len, uint64_t offset)
    # 在复合读中比较指定区间，绑定通过整体执行结果判断比较是否成功。
    void rados_read_op_cmpext(rados_read_op_t read_op, const char *cmp_buf, size_t cmp_len, uint64_t off, int *prval)
    # 从起始键之后按前缀分页取键值，绑定只接收迭代器，未请求续页标志或子操作返回码。
    void rados_read_op_omap_get_vals2(rados_read_op_t read_op, const char * start_after, const char * filter_prefix, uint64_t max_return, rados_omap_iter_t * iter, unsigned char *pmore, int * prval)
    # 从起始键之后最多取指定数量的键，不读取对应的值。
    void rados_read_op_omap_get_keys2(rados_read_op_t read_op, const char * start_after, uint64_t max_return, rados_omap_iter_t * iter, unsigned char *pmore, int * prval)
    # 按给定键集合查询映射，键数决定输入数组的有效范围。
    void rados_read_op_omap_get_vals_by_keys(rados_read_op_t read_op, const char * const* keys, size_t keys_len, rados_omap_iter_t * iter, int * prval)
    # 执行单对象复合读，成功后才可遍历构造阶段取得的结果迭代器。
    int rados_read_op_operate(rados_read_op_t read_op, rados_ioctx_t io, const char * oid, int flags)
    # 异步执行复合读，等待完成并检查结果后再消费各子操作输出。
    int rados_aio_read_op_operate(rados_read_op_t read_op, rados_ioctx_t io, rados_completion_t completion, const char *oid, int flags)
    # 给最近加入的读子操作设置标志，不改变整笔请求的路由策略。
    void rados_read_op_set_flags(rados_read_op_t read_op, int flags)
    # 迭代到空键指针时结束，仅查询键时值指针也可为空，不能据此判定结束。
    int rados_omap_get_next(rados_omap_iter_t iter, const char * const* key, const char * const* val, size_t * len)
    # 释放映射结果及其迭代状态，仍需使用的键值应事先复制。
    void rados_omap_get_end(rados_omap_iter_t iter)
    # 按毫秒指定通知超时，绑定同步调用时传入两个空指针放弃详细回复。
    int rados_notify2(rados_ioctx_t io, const char * o, const char *buf, int buf_len, uint64_t timeout_ms, char **reply_buffer, size_t *reply_buffer_len)
    # 提交通知并保留回复地址和长度的存放位置，完成回调在成功时解码回复。
    int rados_aio_notify(rados_ioctx_t io, const char * oid, rados_completion_t completion, const char * buf, int len, uint64_t timeout_ms, char **reply_buffer, size_t *reply_buffer_len)
    # 将原始回复拆成已确认和超时两组独立记录，各自由元素个数限定遍历范围。
    int rados_decode_notify_response(char *reply_buffer, size_t reply_buffer_len, notify_ack_t **acks, size_t *nr_acks, notify_timeout_t **timeouts, size_t *nr_timeouts)
    # 复制结果后按确认数释放每份载荷及两组记录，原始回复缓冲区须另行释放。
    void rados_free_notify_response(notify_ack_t *acks, size_t nr_acks, notify_timeout_t *timeouts)
    # 用通知编号和订阅句柄匹配一次确认，回复正文按字节长度传递。
    int rados_notify_ack(rados_ioctx_t io, const char *o, uint64_t notify_id, uint64_t cookie, const char *buf, int buf_len)
    # 注册通知与失效回调并取回订阅句柄，断连后的保留时长按秒指定。
    int rados_watch3(rados_ioctx_t io, const char *o, uint64_t *cookie, rados_watchcb2_t watchcb, rados_watcherrcb_t watcherrcb, uint32_t timeout, void *arg)
    # 成功时返回上次确认以来的毫秒数加一，负值表示监听失效，需注销后重新注册。
    int rados_watch_check(rados_ioctx_t io, uint64_t cookie)
    # 按句柄注销订阅，已排队的回调仍可能使用绑定对象。
    int rados_unwatch2(rados_ioctx_t io, uint64_t cookie)
    # 在集群范围等待在途监听回调退出，绑定随后关闭监听使用的池上下文。
    int rados_watch_flush(rados_t cluster)
