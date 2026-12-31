# cython: embedsignature=True

# 固定宽度整数承载镜像偏移、快照编号和特性位，缓冲区长度另用 size_t。
from libc.stdint cimport *
# 回收站记录按秒计时，镜像和快照时间查询则接收 timespec。
from ctime cimport time_t, timespec
# 存在性查询通过 C++ 的 bool 指针写回结果。
cimport libcpp

# 从 librados 引入与快照编号共用取值空间的特殊标记。
cdef extern from "rados/librados.h":
    enum:
        # HEAD 表示当前镜像版本，切回它后仍须满足句柄的写权限要求。
        _LIBRADOS_SNAP_HEAD "LIBRADOS_SNAP_HEAD"

# 长操作通过同一回调类型向绑定层报告进度。
cdef extern from "rbd/librbd.h":
    # 原样回传上下文，Python 回调接收当前进度和总量并返回整数，空操作回调返回零。
    ctypedef int (*librbd_progress_fn_t)(uint64_t offset, uint64_t total, void* ptr)

# 允许在释放 GIL 后调用这些 C 接口，访问 Python 对象的回调须重新取得 GIL。
cdef extern from "rbd/librbd.h" nogil:
    # 下划线名称绑定头文件常量，供 rbd.pyx 导出同值的 Python 接口。
    enum:
        # 允许基于快照克隆，子镜像可从父快照读取尚未复制的数据。
        _RBD_FEATURE_LAYERING "RBD_FEATURE_LAYERING"
        # 支持自定义条带单元和条带数，影响镜像区间到对象的映射。
        _RBD_FEATURE_STRIPINGV2 "RBD_FEATURE_STRIPINGV2"
        # 协调不同客户端对镜像写入权的交接。
        _RBD_FEATURE_EXCLUSIVE_LOCK "RBD_FEATURE_EXCLUSIVE_LOCK"
        # 用对象映射记录哪些数据对象可能存在。
        _RBD_FEATURE_OBJECT_MAP "RBD_FEATURE_OBJECT_MAP"
        # 利用对象变化记录加速快照差异计算。
        _RBD_FEATURE_FAST_DIFF "RBD_FEATURE_FAST_DIFF"
        # 展平时可连同子镜像快照一起解除父依赖。
        _RBD_FEATURE_DEEP_FLATTEN "RBD_FEATURE_DEEP_FLATTEN"
        # 将镜像变更记入日志，日志模式的远端复制依赖此能力。
        _RBD_FEATURE_JOURNALING "RBD_FEATURE_JOURNALING"
        # 允许数据对象与镜像元数据分属不同存储池。
        _RBD_FEATURE_DATA_POOL "RBD_FEATURE_DATA_POOL"
        # 提示客户端还须解释单独的操作特性掩码。
        _RBD_FEATURE_OPERATIONS "RBD_FEATURE_OPERATIONS"
        # 标记迁移中的镜像，访问时需考虑迁移源。
        _RBD_FEATURE_MIGRATING "RBD_FEATURE_MIGRATING"
        # 标记非主端镜像，限制普通客户端写入。
        _RBD_FEATURE_NON_PRIMARY "RBD_FEATURE_NON_PRIMARY"

        # 客户端不认识其中某个已启用位时，连只读打开也不兼容。
        _RBD_FEATURES_INCOMPATIBLE "RBD_FEATURES_INCOMPATIBLE"
        # 读写打开需要识别的特性集合，包含只读打开所需的位。
        _RBD_FEATURES_RW_INCOMPATIBLE "RBD_FEATURES_RW_INCOMPATIBLE"
        # 标出可动态调整的特性，内部管理的位仍受额外限制。
        _RBD_FEATURES_MUTABLE "RBD_FEATURES_MUTABLE"
        # 这些能力依赖同一时刻由单个客户端写入。
        _RBD_FEATURES_SINGLE_CLIENT "RBD_FEATURES_SINGLE_CLIENT"
        # 汇集此版头文件定义的全部特性位，不能据此推断创建时的默认值。
        _RBD_FEATURES_ALL "RBD_FEATURES_ALL"

        # 操作特性表明该镜像承担克隆父端角色。
        _RBD_OPERATION_FEATURE_CLONE_PARENT "RBD_OPERATION_FEATURE_CLONE_PARENT"
        # 标识作为子端参与克隆关系的镜像。
        _RBD_OPERATION_FEATURE_CLONE_CHILD "RBD_OPERATION_FEATURE_CLONE_CHILD"
        # 表示处理镜像操作时需识别组成员关系。
        _RBD_OPERATION_FEATURE_GROUP "RBD_OPERATION_FEATURE_GROUP"
        # 表示需识别移入快照回收站的记录。
        _RBD_OPERATION_FEATURE_SNAP_TRASH "RBD_OPERATION_FEATURE_SNAP_TRASH"

        # 映射失效时不能据其判定数据对象不存在。
        _RBD_FLAG_OBJECT_MAP_INVALID "RBD_FLAG_OBJECT_MAP_INVALID"
        # 差异记录失效时不能仅靠快速差异信息排除变化。
        _RBD_FLAG_FAST_DIFF_INVALID "RBD_FLAG_FAST_DIFF_INVALID"

        # 选择目标镜像的磁盘格式版本。
        _RBD_IMAGE_OPTION_FORMAT "RBD_IMAGE_OPTION_FORMAT"
        # 传入目标镜像启用的特性掩码。
        _RBD_IMAGE_OPTION_FEATURES "RBD_IMAGE_OPTION_FEATURES"
        # 对象大小以二为底的指数，例如 22 对应 4 MiB。
        _RBD_IMAGE_OPTION_ORDER "RBD_IMAGE_OPTION_ORDER"
        # 指定每次切换条带对象前连续映射的字节数。
        _RBD_IMAGE_OPTION_STRIPE_UNIT "RBD_IMAGE_OPTION_STRIPE_UNIT"
        # 指定同一组条带轮转的数据对象数。
        _RBD_IMAGE_OPTION_STRIPE_COUNT "RBD_IMAGE_OPTION_STRIPE_COUNT"
        # 以字符串传入目标数据池名。
        _RBD_IMAGE_OPTION_DATA_POOL "RBD_IMAGE_OPTION_DATA_POOL"
        # 控制深拷贝时是否消除对父镜像的依赖。
        _RBD_IMAGE_OPTION_FLATTEN "RBD_IMAGE_OPTION_FLATTEN"
        # 指定克隆关系的格式版本，独立于镜像格式。
        _RBD_IMAGE_OPTION_CLONE_FORMAT "RBD_IMAGE_OPTION_CLONE_FORMAT"

        # 限定镜像信息结构中对象名前缀的字符数组容量。
        RBD_MAX_BLOCK_NAME_SIZE
        # 限定旧版父镜像名称字段的字符数组容量。
        RBD_MAX_IMAGE_NAME_SIZE

        # 创建快照时跳过请求客户端暂停写入的步骤。
        _RBD_SNAP_CREATE_SKIP_QUIESCE "RBD_SNAP_CREATE_SKIP_QUIESCE"
        # 仍尝试暂停写入，允许在暂停请求出错后继续创建快照。
        _RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR "RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR"

        # 删除前尝试解除快照保护。
        _RBD_SNAP_REMOVE_UNPROTECT "RBD_SNAP_REMOVE_UNPROTECT"
        # 删除前先展平依赖该快照的子镜像。
        _RBD_SNAP_REMOVE_FLATTEN "RBD_SNAP_REMOVE_FLATTEN"
        # 强制删除组合了解除保护与展平两项操作，底层错误仍可返回。
        _RBD_SNAP_REMOVE_FORCE "RBD_SNAP_REMOVE_FORCE"

        # 要求为零数据分配空间，避免把写零优化成稀疏空洞。
        _RBD_WRITE_ZEROES_FLAG_THICK_PROVISION "RBD_WRITE_ZEROES_FLAG_THICK_PROVISION"

        # 从初始状态比较时把继承自父镜像的数据计入差异。
        _RBD_DIFF_ITERATE_FLAG_INCLUDE_PARENT "RBD_DIFF_ITERATE_FLAG_INCLUDE_PARENT"
        # 以对象为粒度报告变化，结果可能覆盖未逐字节改动的区域。
        _RBD_DIFF_ITERATE_FLAG_WHOLE_OBJECT "RBD_DIFF_ITERATE_FLAG_WHOLE_OBJECT"

    # 借用 Python Rados 对象中的集群句柄，用于站点级操作。
    ctypedef void* rados_t
    # 借用 Ioctx 中的池上下文，镜像查找还受当前命名空间约束。
    ctypedef void* rados_ioctx_t
    # 打开成功后持有镜像上下文，读写和快照选择都沿用它，关闭后停止使用。
    ctypedef void* rbd_image_t
    # 封装创建、复制或迁移目标的选项，由调用方配对创建和销毁。
    ctypedef void* rbd_image_options_t
    # 保存所选统计项及接收结果的地址，取值前须保持这些地址有效。
    ctypedef void* rbd_pool_stats_t
    # 关联一次异步操作的回调与最终结果，Python Completion 析构时释放持有的引用。
    ctypedef void *rbd_completion_t

    # 由 rbd_stat 按调用方提供的结构大小填写镜像布局。
    ctypedef struct rbd_image_info_t:
        # 当前视图可寻址的逻辑字节数。
        uint64_t size
        # 单个数据对象的布局大小，以字节计。
        uint64_t obj_size
        # 覆盖该逻辑容量需要的对象数，稀疏镜像实际分配量可能更小。
        uint64_t num_objs
        # 对象字节数等于一左移 order 位。
        int order
        # 构造数据对象名时与对象编号组合使用的前缀。
        char block_name_prefix[RBD_MAX_BLOCK_NAME_SIZE]
        # 旧版父池字段已弃用，父关系应从 rbd_get_parent 取得。
        uint64_t parent_pool
        # 为旧接口保留的父镜像名缓冲区。
        char parent_name[RBD_MAX_IMAGE_NAME_SIZE]

    # 快照列表中的一项，名称由列表清理函数回收。
    ctypedef struct rbd_snap_info_t:
        # 在所属镜像内定位快照，改名后仍可按此编号查询。
        uint64_t id
        # 创建该快照时的镜像逻辑字节数。
        uint64_t size
        # 空名称指针标记列表结束，清理时据此停止遍历。
        char *name

    # 从成员镜像的快照反查所属组快照。
    ctypedef struct rbd_snap_group_namespace_t:
        # 组所在的池编号，可能与成员镜像所在池不同。
        int64_t group_pool
        # 定位组时与组池编号一起使用。
        char *group_name
        # 对应的组快照名，与成员镜像内部的快照名分开保存。
        char *group_snap_name

    # 快照进入回收站后保留原来的命名信息。
    ctypedef struct rbd_snap_trash_namespace_t:
        # 记录移入前属于哪一类快照命名空间。
        rbd_snap_namespace_type_t original_namespace_type;
        # 保存移入前的名称，读取后由专用清理函数释放。
        char *original_name;

    # 复制快照的角色取决于创建端身份及当时是否发生降级。
    ctypedef enum rbd_snap_mirror_state_t:
        # 主端建立的复制同步点。
        _RBD_SNAP_MIRROR_STATE_PRIMARY "RBD_SNAP_MIRROR_STATE_PRIMARY"
        # 主端降级时留下的切换边界。
        _RBD_SNAP_MIRROR_STATE_PRIMARY_DEMOTED "RBD_SNAP_MIRROR_STATE_PRIMARY_DEMOTED"
        # 非主端接收复制数据时建立的同步点。
        _RBD_SNAP_MIRROR_STATE_NON_PRIMARY "RBD_SNAP_MIRROR_STATE_NON_PRIMARY"
        # 非主端记录的降级同步点。
        _RBD_SNAP_MIRROR_STATE_NON_PRIMARY_DEMOTED "RBD_SNAP_MIRROR_STATE_NON_PRIMARY_DEMOTED"

    # 描述复制快照与对端的对应关系及复制进度。
    ctypedef struct rbd_snap_mirror_namespace_t:
        # 决定如何解释主端标识和同步状态。
        rbd_snap_mirror_state_t state
        # 指定下方连续字符串中要读取的 UUID 数量。
        size_t mirror_peer_uuids_count
        # 各对端 UUID 以空字符分隔，迭代时逐串前移。
        char *mirror_peer_uuids
        # 指示该复制快照的数据是否已完整同步。
        bint complete
        # 非主端据此标识来源站点。
        char *primary_mirror_uuid
        # 对应主端上的快照编号，不能当成本地编号使用。
        uint64_t primary_snap_id
        # 记录复制进度所在的对象编号，单位与镜像字节偏移不同。
        uint64_t last_copied_object_number

    # 按镜像查询组归属时返回组名和所在池。
    ctypedef struct rbd_group_info_t:
        # 组名由库分配，转换为 Python 字符串后清理。
        char *name
        # 用池编号区分不同池中的同名组。
        int64_t pool

    # 枚举镜像时同时提供稳定标识和可变名称。
    ctypedef struct rbd_image_spec_t:
        # 可供按编号打开镜像的字符串标识。
        char *id
        # 当前目录中登记的镜像名。
        char *name

    # 描述可能跨池、跨命名空间或已进入回收站的关联镜像。
    ctypedef struct rbd_linked_image_spec_t:
        # 关联镜像所在池的数字标识。
        int64_t pool_id
        # 与池编号对应的可读名称。
        char *pool_name
        # 在目标池内进一步限定镜像的查找范围。
        char *pool_namespace
        # 改名或移入回收站后仍可用于识别关联镜像。
        char *image_id
        # 关联镜像的名称，需结合回收站标记解释。
        char *image_name
        # 为真表示镜像已移入回收站，普通目录查找可能找不到它。
        bint trash

    # 按快照所属类型选择后续详情查询接口。
    ctypedef enum rbd_snap_namespace_type_t:
        # 用户直接命名和管理的快照。
        _RBD_SNAP_NAMESPACE_TYPE_USER "RBD_SNAP_NAMESPACE_TYPE_USER"
        # 创建组快照时生成的成员快照。
        _RBD_SNAP_NAMESPACE_TYPE_GROUP "RBD_SNAP_NAMESPACE_TYPE_GROUP"
        # 已移入回收站且保留原名信息的快照。
        _RBD_SNAP_NAMESPACE_TYPE_TRASH "RBD_SNAP_NAMESPACE_TYPE_TRASH"
        # 用于镜像复制的同步快照。
        _RBD_SNAP_NAMESPACE_TYPE_MIRROR "RBD_SNAP_NAMESPACE_TYPE_MIRROR"

    # 与父镜像信息一起返回，定位子镜像依赖的父快照。
    ctypedef struct rbd_snap_spec_t:
        # 编号在父镜像范围内解释。
        uint64_t id
        # 指明快照名属于哪个命名空间。
        rbd_snap_namespace_type_t namespace_type
        # 指向库返回的快照名，使用后单独清理。
        char *name

    # 池上下文的复制模式决定哪些镜像加入复制。
    ctypedef enum rbd_mirror_mode_t:
        # 禁用当前范围内的镜像复制。
        _RBD_MIRROR_MODE_DISABLED "RBD_MIRROR_MODE_DISABLED"
        # 由调用方逐个选择要复制的镜像。
        _RBD_MIRROR_MODE_IMAGE "RBD_MIRROR_MODE_IMAGE"
        # 按池策略为符合条件的镜像启用复制。
        _RBD_MIRROR_MODE_POOL "RBD_MIRROR_MODE_POOL"
        # 仅初始化复制环境，暂不启用复制。
        _RBD_MIRROR_MODE_INIT_ONLY "RBD_MIRROR_MODE_INIT_ONLY"

    # 复制方向以本地站点为参照。
    ctypedef enum rbd_mirror_peer_direction_t:
        # 本地从对端接收变更。
        _RBD_MIRROR_PEER_DIRECTION_RX "RBD_MIRROR_PEER_DIRECTION_RX"
        # 本地向对端提供变更。
        _RBD_MIRROR_PEER_DIRECTION_TX "RBD_MIRROR_PEER_DIRECTION_TX"
        # 允许两个方向复制，各镜像仍有自己的主端角色。
        _RBD_MIRROR_PEER_DIRECTION_RX_TX "RBD_MIRROR_PEER_DIRECTION_RX_TX"

    # 对端列表将本地登记信息与远端站点身份放在同一条记录中。
    ctypedef struct rbd_mirror_peer_site_t:
        # 本地为对端分配的标识，修改或移除对端时使用。
        char *uuid
        # 指明这条对端关系允许的数据流向。
        rbd_mirror_peer_direction_t direction
        # 站点名也作为旧版 Python 字段 cluster_name 的值。
        char *site_name
        # 标识远端的复制实例，区别于本地登记的对端编号。
        char *mirror_uuid
        # 连接对端时使用的客户端名称。
        char *client_name
        # 预留给最近一次见到对端的纪元秒数，当前对端列表接口未填充此字段。
        time_t last_seen

    # 属性表用此键保存连接对端所需的监视器地址。
    cdef char* _RBD_MIRROR_PEER_ATTRIBUTE_NAME_MON_HOST "RBD_MIRROR_PEER_ATTRIBUTE_NAME_MON_HOST"
    # 此键对应对端客户端的认证密钥。
    cdef char* _RBD_MIRROR_PEER_ATTRIBUTE_NAME_KEY "RBD_MIRROR_PEER_ATTRIBUTE_NAME_KEY"

    # 单个镜像的复制模式决定用什么记录同步进度。
    ctypedef enum rbd_mirror_image_mode_t:
        # 通过回放镜像变更日志推进复制。
        _RBD_MIRROR_IMAGE_MODE_JOURNAL "RBD_MIRROR_IMAGE_MODE_JOURNAL"
        # 在复制快照之间同步数据差异。
        _RBD_MIRROR_IMAGE_MODE_SNAPSHOT "RBD_MIRROR_IMAGE_MODE_SNAPSHOT"

    # 镜像复制配置有独立的过渡状态，不能据此推断回放进度。
    ctypedef enum rbd_mirror_image_state_t:
        # 正在撤销复制配置，清理尚未结束。
        _RBD_MIRROR_IMAGE_DISABLING "RBD_MIRROR_IMAGE_DISABLING"
        # 已启用复制，实际同步情况需再查站点状态。
        _RBD_MIRROR_IMAGE_ENABLED "RBD_MIRROR_IMAGE_ENABLED"
        # 该镜像当前未启用复制。
        _RBD_MIRROR_IMAGE_DISABLED "RBD_MIRROR_IMAGE_DISABLED"
        # 正在建立复制所需的镜像记录。
        _RBD_MIRROR_IMAGE_CREATING "RBD_MIRROR_IMAGE_CREATING"

    # 配置查询同时返回跨站点标识和本地角色。
    ctypedef struct rbd_mirror_image_info_t:
        # 用于在不同站点关联同一镜像的全局标识。
        char *global_id
        # 标明启用或禁用操作所处的阶段。
        rbd_mirror_image_state_t state
        # 为真表示本地镜像是复制主端。
        bint primary

    # 站点上报的同步阶段也是按状态汇总镜像数的键。
    ctypedef enum rbd_mirror_image_status_state_t:
        # 尚无足够信息判断复制进度。
        _MIRROR_IMAGE_STATUS_STATE_UNKNOWN "MIRROR_IMAGE_STATUS_STATE_UNKNOWN"
        # 复制遇到错误，具体原因见站点描述。
        _MIRROR_IMAGE_STATUS_STATE_ERROR "MIRROR_IMAGE_STATUS_STATE_ERROR"
        # 正在同步镜像数据。
        _MIRROR_IMAGE_STATUS_STATE_SYNCING "MIRROR_IMAGE_STATUS_STATE_SYNCING"
        # 已进入启动回放的阶段。
        _MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY "MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY"
        # 正在回放来自主端的变更。
        _MIRROR_IMAGE_STATUS_STATE_REPLAYING "MIRROR_IMAGE_STATUS_STATE_REPLAYING"
        # 已请求停止回放，仍在收尾。
        _MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY "MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY"
        # 回放已停止，复制配置仍可能存在。
        _MIRROR_IMAGE_STATUS_STATE_STOPPED "MIRROR_IMAGE_STATUS_STATE_STOPPED"

    # 每个站点独立报告回放状态和最后更新时间。
    ctypedef struct rbd_mirror_image_site_status_t:
        # 标明报告所属站点，空串用于本地状态。
        char *mirror_uuid
        # 记录该站点最近上报的同步阶段。
        rbd_mirror_image_status_state_t state
        # 补充同步进度或出错原因，清理前需复制文本。
        char *description
        # 最近一次状态更新的纪元秒数。
        time_t last_update
        # 标识上报状态的服务是否在线，不能单凭此值判断同步已完成。
        bint up

    # 全局状态把一个镜像的配置与各站点的回放报告关联起来。
    ctypedef struct rbd_mirror_image_global_status_t:
        # 本地镜像名，批量查询另有并行的镜像编号数组。
        char *name
        # 内嵌该镜像的全局身份、启用状态和主端标记。
        rbd_mirror_image_info_t info
        # 限定站点状态数组中可遍历的元素数。
        uint32_t site_statuses_count
        # 指向库分配的站点记录，随全局状态统一清理。
        rbd_mirror_image_site_status_t *site_statuses

    # 受管锁模式决定申请独占权时安装的策略。
    ctypedef enum rbd_lock_mode_t:
        # 使用标准独占锁策略控制镜像写入权。
        _RBD_LOCK_MODE_EXCLUSIVE "RBD_LOCK_MODE_EXCLUSIVE"
        # 此枚举值可表示共享模式，当前受管锁申请路径会返回不支持。
        _RBD_LOCK_MODE_SHARED "RBD_LOCK_MODE_SHARED"
        # 临时独占策略让请求方等待当前持有者主动释放。
        _RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT "RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT"

    # 回收站按移入原因区分用户删除与内部流程保留的镜像。
    ctypedef enum rbd_trash_image_source_t:
        # 用户移入或删除策略要求保留的镜像。
        _RBD_TRASH_IMAGE_SOURCE_USER "RBD_TRASH_IMAGE_SOURCE_USER",
        # 由镜像复制流程移入，清理时要考虑复制状态。
        _RBD_TRASH_IMAGE_SOURCE_MIRRORING "RBD_TRASH_IMAGE_SOURCE_MIRRORING",
        # 为迁移流程保留的源镜像。
        _RBD_TRASH_IMAGE_SOURCE_MIGRATION "RBD_TRASH_IMAGE_SOURCE_MIGRATION"
        # 删除操作中暂存的记录，后续还要执行实际移除。
        _RBD_TRASH_IMAGE_SOURCE_REMOVING "RBD_TRASH_IMAGE_SOURCE_REMOVING"
        # 父镜像仍有子镜像依赖，保留到最后一个子镜像脱离。
        _RBD_TRASH_IMAGE_SOURCE_USER_PARENT "RBD_TRASH_IMAGE_SOURCE_USER_PARENT"

    # 回收站条目同时记录原名和允许普通删除的时间。
    ctypedef struct rbd_trash_image_info_t:
        # 删除或恢复时按此编号定位，避免与重用原名的新镜像混淆。
        char *id
        # 移入前的名称，恢复时可另指定新名。
        char *name
        # 用于区分可由用户清理的条目与内部流程的记录。
        rbd_trash_image_source_t source
        # 移入回收站的绝对时间，以纪元秒表示。
        time_t deletion_time
        # 延迟保护结束的绝对时间，不能再当作相对秒数累加。
        time_t deferment_end_time

    # 镜像通知订阅者的身份由客户端和注册信息共同描述。
    ctypedef struct rbd_image_watcher_t:
        # 订阅客户端的连接地址。
        char *addr
        # 注册监听的客户端数字标识。
        int64_t id
        # 区分同一客户端的不同监听注册。
        uint64_t cookie

    # 组和镜像两端的成员关系可能尚未更新完毕。
    ctypedef enum rbd_group_image_state_t:
        # 镜像已完成加入组的操作。
        _RBD_GROUP_IMAGE_STATE_ATTACHED "RBD_GROUP_IMAGE_STATE_ATTACHED"
        # 成员关系尚不完整，不能当作已稳定加入。
        _RBD_GROUP_IMAGE_STATE_INCOMPLETE "RBD_GROUP_IMAGE_STATE_INCOMPLETE"

    # 组成员列表按池和名称标识镜像并附上关联状态。
    ctypedef struct rbd_group_image_info_t:
        # 在成员所在池中解析的镜像名。
        char *name
        # 成员所在池编号，不能直接套用组所在池。
        int64_t pool
        # 表示成员关联是否已经完成。
        rbd_group_image_state_t state

    # 组快照有独立于各成员快照编号的完成标记。
    ctypedef enum rbd_group_snap_state_t:
        # 组快照记录尚未达到完整状态。
        _RBD_GROUP_SNAP_STATE_INCOMPLETE "RBD_GROUP_SNAP_STATE_INCOMPLETE"
        # 组快照已完成，可据成员表定位各镜像快照。
        _RBD_GROUP_SNAP_STATE_COMPLETE "RBD_GROUP_SNAP_STATE_COMPLETE"

    # 这里分类的是组快照本身，成员快照另有组命名空间。
    ctypedef enum rbd_group_snap_namespace_type_t:
        # 表示由用户命名的组快照。
        _RBD_GROUP_SNAP_NAMESPACE_TYPE_USER "RBD_GROUP_SNAP_NAMESPACE_TYPE_USER"

    # 组快照中的每个成员都对应一个镜像内的快照。
    ctypedef struct rbd_group_image_snap_info_t:
        # 创建该成员快照的镜像名。
        char *image_name
        # 结合池编号消除跨池同名镜像的歧义。
        int64_t pool_id
        # 在该成员镜像内有效的快照编号。
        uint64_t snap_id

    # 组快照详情把组级名称映射到成员快照集合。
    ctypedef struct rbd_group_snap_info2_t:
        # 用于在组内识别快照的字符串编号。
        char *id
        # 用户操作组快照时指定的名称。
        char *name
        # 组为成员镜像上的快照生成的名称。
        char *image_snap_name
        # 判断这组快照是否已完成创建。
        rbd_group_snap_state_t state
        # 指明组级快照名称的类别。
        rbd_group_snap_namespace_type_t namespace_type
        # 成员快照表的有效条目数。
        size_t image_snaps_count
        # 逐项给出成员位置和快照编号，随组快照详情释放。
        rbd_group_image_snap_info_t *image_snaps

    # 迁移状态区分建立目标、搬运数据和撤销三个阶段。
    ctypedef enum rbd_image_migration_state_t:
        # 目前无法确定所处阶段。
        _RBD_IMAGE_MIGRATION_STATE_UNKNOWN "RBD_IMAGE_MIGRATION_STATE_UNKNOWN"
        # 迁移出错，需结合状态说明定位原因。
        _RBD_IMAGE_MIGRATION_STATE_ERROR "RBD_IMAGE_MIGRATION_STATE_ERROR"
        # 正在建立源与目标之间的迁移关系。
        _RBD_IMAGE_MIGRATION_STATE_PREPARING "RBD_IMAGE_MIGRATION_STATE_PREPARING"
        # 准备已完成，可以发起数据迁移。
        _RBD_IMAGE_MIGRATION_STATE_PREPARED "RBD_IMAGE_MIGRATION_STATE_PREPARED"
        # 数据正在从源端迁往目标。
        _RBD_IMAGE_MIGRATION_STATE_EXECUTING "RBD_IMAGE_MIGRATION_STATE_EXECUTING"
        # 数据搬运完成，仍需提交才能结束迁移。
        _RBD_IMAGE_MIGRATION_STATE_EXECUTED "RBD_IMAGE_MIGRATION_STATE_EXECUTED"
        # 正在撤销迁移并清理目标。
        _RBD_IMAGE_MIGRATION_STATE_ABORTING "RBD_IMAGE_MIGRATION_STATE_ABORTING"

    # 状态查询在同一结构中返回源、目标和迁移进度。
    ctypedef struct rbd_image_migration_status_t:
        # 本地源镜像的池编号，外部导入还需查来源描述。
        int64_t source_pool_id
        # 源池中用于解析镜像名的命名空间。
        char *source_pool_namespace
        # 迁移前使用的源镜像名称。
        char *source_image_name
        # 即使源端目录名发生变化也可用此编号识别源镜像。
        char *source_image_id
        # 接收迁移数据的目标池编号。
        int64_t dest_pool_id
        # 目标镜像所在的池内命名空间。
        char *dest_pool_namespace
        # 提交迁移后供调用方访问的目标名称。
        char *dest_image_name
        # 区分同名迁移源和目标的目标镜像标识。
        char *dest_image_id
        # 决定下一步是执行、提交还是继续等待。
        rbd_image_migration_state_t state
        # 保存当前阶段的进度或错误文本，需在清理前解码。
        char *state_description

    # 配置查询标明最终生效值来自哪一级。
    ctypedef enum rbd_config_source_t:
        # 使用基础配置中的值。
        _RBD_CONFIG_SOURCE_CONFIG "RBD_CONFIG_SOURCE_CONFIG"
        # 存储池级设置覆盖基础配置。
        _RBD_CONFIG_SOURCE_POOL "RBD_CONFIG_SOURCE_POOL"
        # 镜像级设置优先于池级设置。
        _RBD_CONFIG_SOURCE_IMAGE "RBD_CONFIG_SOURCE_IMAGE"

    # 一条配置记录同时说明当前值及其来源。
    ctypedef struct rbd_config_option_t:
        # 用于匹配配置项的名称。
        char *name
        # 以字符串形式返回的有效配置值。
        char *value
        # 指示哪一级设置决定了当前值。
        rbd_config_source_t source

    # 统计句柄按选项登记输出地址，容量指标统计逻辑空间。
    ctypedef enum rbd_pool_stat_option_t:
        # 统计普通镜像目录中的镜像数。
        _RBD_POOL_STAT_OPTION_IMAGES "RBD_POOL_STAT_OPTION_IMAGES"
        # 累加普通镜像当前的逻辑字节数。
        _RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES "RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES"
        # 对每个普通镜像取当前版本与快照中的最大容量再求和。
        _RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES "RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES"
        # 汇总普通镜像的快照数。
        _RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS "RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS"
        # 单独统计回收站中的镜像数。
        _RBD_POOL_STAT_OPTION_TRASH_IMAGES "RBD_POOL_STAT_OPTION_TRASH_IMAGES"
        # 累加回收站镜像当前的逻辑字节数。
        _RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES "RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES"
        # 对回收站镜像逐个计入含快照的最大逻辑字节数。
        _RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES "RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES"
        # 汇总回收站镜像保留的快照数。
        _RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS "RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS"

    # 格式标签决定库如何解释后面的选项指针。
    ctypedef enum rbd_encryption_format_t:
        # 按第一版 LUKS 头格式处理选项。
        _RBD_ENCRYPTION_FORMAT_LUKS1 "RBD_ENCRYPTION_FORMAT_LUKS1"
        # 按第二版 LUKS 头格式处理选项。
        _RBD_ENCRYPTION_FORMAT_LUKS2 "RBD_ENCRYPTION_FORMAT_LUKS2"
        # 加载时从已有头部识别 LUKS 版本。
        _RBD_ENCRYPTION_FORMAT_LUKS "RBD_ENCRYPTION_FORMAT_LUKS"

    # 格式化时选择加密算法，口令长度另行传递。
    ctypedef enum rbd_encryption_algorithm_t:
        # 选择 AES 的 128 位规格。
        _RBD_ENCRYPTION_ALGORITHM_AES128 "RBD_ENCRYPTION_ALGORITHM_AES128"
        # 选择 AES 的 256 位规格。
        _RBD_ENCRYPTION_ALGORITHM_AES256 "RBD_ENCRYPTION_ALGORITHM_AES256"

    # 显式指定 LUKS1 时使用这一布局传递格式化参数。
    ctypedef struct rbd_encryption_luks1_format_options_t:
        # 新建 LUKS1 头时采用的算法。
        rbd_encryption_algorithm_t alg
        # 指向调用方保活的口令字节缓冲区。
        const char* passphrase
        # 按字节指定口令长度，可包含内嵌零字节。
        size_t passphrase_size

    # LUKS2 拥有独立的选项类型，调用时须配套传递结构大小。
    ctypedef struct rbd_encryption_luks2_format_options_t:
        # 格式化 LUKS2 镜像时选择的算法。
        rbd_encryption_algorithm_t alg
        # 调用期间借用的口令数据地址。
        const char* passphrase
        # 口令的实际字节数，不依赖字符串结束符。
        size_t passphrase_size

    # 自动识别已有 LUKS 头时只需提供口令。
    ctypedef struct rbd_encryption_luks_format_options_t:
        # 指向解锁该层所用的口令数据。
        const char* passphrase
        # 明确口令的字节边界，独立于选项结构大小。
        size_t passphrase_size

    # 通用指针由格式标签和结构大小共同约束。
    ctypedef void* rbd_encryption_options_t

    # 多层加载时每层提供一组类型匹配的参数。
    ctypedef struct rbd_encryption_spec_t:
        # 指定本层采用的加密头格式。
        rbd_encryption_format_t format
        # 指向对应格式的具体选项，调用结束前须保持有效。
        rbd_encryption_options_t opts
        # 传入具体选项结构的字节大小，不能填口令长度。
        size_t opts_size

    # 完成回调收到原生完成句柄和注册时的上下文，绑定层取得 GIL 后调用 Python。
    ctypedef void (*rbd_callback_t)(rbd_completion_t cb, void *arg)

    # 通过三个整数输出库版本，绑定层将它们组成版本元组。
    void rbd_version(int *major, int *minor, int *extra)

    # 按有效项数释放镜像编号和名称，外层数组仍由调用方管理。
    void rbd_image_spec_list_cleanup(rbd_image_spec_t *image, size_t num_images)
    # 释放单个关联镜像记录内的池名、命名空间和镜像字符串。
    void rbd_linked_image_spec_cleanup(rbd_linked_image_spec_t *image)
    # 批量清理子镜像或后代列表中的嵌套字符串。
    void rbd_linked_image_spec_list_cleanup(rbd_linked_image_spec_t *images,
                                            size_t num_images)
    # 父快照名称有单独的所有权，清理父镜像记录后还需释放它。
    void rbd_snap_spec_cleanup(rbd_snap_spec_t *snap)

    # 分配空选项集，供调用方按目标布局逐项填入。
    void rbd_image_options_create(rbd_image_options_t* opts)
    # 创建或复制失败也要销毁临时选项集，绑定层在 finally 中执行。
    void rbd_image_options_destroy(rbd_image_options_t opts)
    # 为数据池名等字符串选项赋值，选项类型须与键匹配。
    int rbd_image_options_set_string(rbd_image_options_t opts, int optname,
                                     const char* optval)
    # 传入数值型布局参数、特性掩码或以整数表示的开关。
    int rbd_image_options_set_uint64(rbd_image_options_t opts, int optname,
                                     uint64_t optval)
    # 读取字符串选项时须为结束符留空间，容量不足返回 -E2BIG。
    int rbd_image_options_get_string(rbd_image_options_t opts, int optname,
                                     char* optval, size_t maxlen)
    # 按数值选项键查询，成功后才能读取输出值。
    int rbd_image_options_get_uint64(rbd_image_options_t opts, int optname,
                                     uint64_t* optval)
    # 移除单个显式设置，保留其余选项。
    int rbd_image_options_unset(rbd_image_options_t opts, int optname)
    # 清空已登记的选项，句柄仍可继续使用。
    void rbd_image_options_clear(rbd_image_options_t opts)
    # 返回选项集是否为空，供调用方区分未指定和显式传值。
    int rbd_image_options_is_empty(rbd_image_options_t opts)

    # 按字节回填以空字符分隔的名称，空间不足时按更新后的容量重试。
    int rbd_list(rados_ioctx_t io, char *names, size_t *size)
    # 同时列出编号和名称，-ERANGE 回填所需元素数，成功后按实际数量清理。
    int rbd_list2(rados_ioctx_t io, rbd_image_spec_t *images,
                  size_t *num_images)
    # Python 选择旧格式时按逻辑字节数创建，order 通过指针传递对象大小指数。
    int rbd_create(rados_ioctx_t io, const char *name, uint64_t size,
                   int *order)
    # 新格式创建把特性、条带布局和数据池统一放入选项集。
    int rbd_create4(rados_ioctx_t io, const char *name, uint64_t size,
                    rbd_image_options_t opts)
    # 用父镜像名和快照名定位克隆源，子镜像可使用另一池上下文。
    int rbd_clone3(rados_ioctx_t p_ioctx, const char *p_name,
                   const char *p_snapname, rados_ioctx_t c_ioctx,
                   const char *c_name, rbd_image_options_t c_opts)
    # 父快照以数字编号传入时走此入口，避免按名称重新定位。
    int rbd_clone4(rados_ioctx_t p_ioctx, const char *p_name,
                   uint64_t p_snap_id, rados_ioctx_t c_ioctx,
                   const char *c_name, rbd_image_options_t c_opts)
    # 按名移除镜像并回报进度，删除策略可能让镜像保留在回收站。
    int rbd_remove_with_progress(rados_ioctx_t io, const char *name,
                                 librbd_progress_fn_t cb, void *cbdata)
    # 在同一池上下文中把源名称改为目标名称。
    int rbd_rename(rados_ioctx_t src_io_ctx, const char *srcname,
                   const char *destname)

    # 按镜像名移入回收站，延迟参数是从移入时起算的秒数。
    int rbd_trash_move(rados_ioctx_t io, const char *name, uint64_t delay)
    # 通过回收站编号查询原名、来源和延迟保护期限。
    int rbd_trash_get(rados_ioctx_t io, const char *id,
                      rbd_trash_image_info_t *info)
    # 单条查询结果转成 Python 值后释放库分配的字符串。
    void rbd_trash_get_cleanup(rbd_trash_image_info_t *info)
    # 按条目数提供数组容量，遇到 -ERANGE 按所需数量扩容。
    int rbd_trash_list(rados_ioctx_t io, rbd_trash_image_info_t *trash_entries,
                       size_t *num_entries)
    # 只清理返回的有效条目，数组本身由绑定层释放。
    void rbd_trash_list_cleanup(rbd_trash_image_info_t *trash_entries,
                                size_t num_entries)
    # 到期时间为零时采用当前时间，阈值为负一时关闭按池使用率清理。
    int rbd_trash_purge(rados_ioctx_t io, time_t expire_ts, float threshold)
    # 按编号永久移除并报告进度，强制选项允许越过延迟保护期。
    int rbd_trash_remove_with_progress(rados_ioctx_t io, const char *id,
                                       int force, librbd_progress_fn_t cb,
                                       void *cbdata)
    # 把指定编号的镜像恢复到普通目录，可为其指定新的名称。
    int rbd_trash_restore(rados_ioctx_t io, const char *id, const char *name)

    # 用源、目标两组池和名称建立迁移关系，目标布局来自选项集。
    int rbd_migration_prepare(rados_ioctx_t io_ctx, const char *image_name,
                              rados_ioctx_t dest_io_ctx,
                              const char *dest_image_name,
                              rbd_image_options_t opts)
    # 导入时以来源描述替代本地源镜像句柄，目标仍由池和名称定位。
    int rbd_migration_prepare_import(const char *source_spec,
                                    rados_ioctx_t dest_io_ctx,
                                    const char *dest_image_name,
                                    rbd_image_options_t opts)
    # 推进数据搬运并回报进度，成功后仍需单独提交。
    int rbd_migration_execute_with_progress(rados_ioctx_t io_ctx,
                                            const char *image_name,
                                            librbd_progress_fn_t cb,
                                            void *cbdata)
    # 确认迁移结果并清理迁移关系，普通迁移还要移除原镜像。
    int rbd_migration_commit_with_progress(rados_ioctx_t io_ctx,
                                           const char *image_name,
                                           librbd_progress_fn_t cb,
                                           void *cbdata)
    # 放弃迁移并清理目标，普通迁移还需恢复源镜像。
    int rbd_migration_abort_with_progress(rados_ioctx_t io_ctx,
                                          const char *image_name,
                                          librbd_progress_fn_t cb, void *cbdata)
    # 按镜像位置读取迁移两端和所处阶段，同时传入状态结构的字节数。
    int rbd_migration_status(rados_ioctx_t io_ctx, const char *image_name,
                             rbd_image_migration_status_t *status,
                             size_t status_size)
    # 释放迁移状态中的源、目标和进度字符串。
    void rbd_migration_status_cleanup(rbd_image_migration_status_t *status)

    # 用集群句柄查询本站名称，长度指针供缓冲区不足时扩容。
    int rbd_mirror_site_name_get(rados_t cluster, char *name, size_t *max_len)
    # 在集群范围设置站点名，各池的对端关系另行配置。
    int rbd_mirror_site_name_set(rados_t cluster, const char *name)

    # 从池上下文读取当前复制模式，结果经指针写回。
    int rbd_mirror_mode_get(rados_ioctx_t io, rbd_mirror_mode_t *mirror_mode)
    # 改变当前池上下文的复制策略，逐镜像模式仍需分别启用。
    int rbd_mirror_mode_set(rados_ioctx_t io, rbd_mirror_mode_t mirror_mode)

    # 查询本地命名空间映射到的远端名称，按返回的字节容量重试。
    int rbd_mirror_remote_namespace_get(rados_ioctx_t io_ctx,
                                        char *remote_namespace,
                                        size_t *max_len)
    # 为当前命名空间指定远端复制目标的命名空间。
    int rbd_mirror_remote_namespace_set(rados_ioctx_t io_ctx,
                                        const char *remote_namespace)

    # 读取复制关系使用的本地 UUID，与单个镜像的全局编号分开。
    int rbd_mirror_uuid_get(rados_ioctx_t io_ctx, char *mirror_uuid,
                            size_t *max_len)

    # 生成供另一站点导入的引导令牌，输出缓冲区按字节计。
    int rbd_mirror_peer_bootstrap_create(rados_ioctx_t io_ctx, char *token,
                                         size_t *max_len)
    # 在接收令牌的一端建立对端关系，并指定相对本地的复制方向。
    int rbd_mirror_peer_bootstrap_import(
        rados_ioctx_t io_ctx, rbd_mirror_peer_direction_t direction,
        const char *token)

    # 按站点名和客户端名登记对端，在给定容量内写回新 UUID。
    int rbd_mirror_peer_site_add(
        rados_ioctx_t io, char *uuid, size_t uuid_max_length,
        rbd_mirror_peer_direction_t direction, const char *site_name,
        const char *client_name)
    # 按本地登记的 UUID 移除指定对端关系。
    int rbd_mirror_peer_site_remove(rados_ioctx_t io, const char *uuid)
    # 按对端条数提供容量，数量不足时用回填值重新申请数组。
    int rbd_mirror_peer_site_list(
        rados_ioctx_t io_ctx, rbd_mirror_peer_site_t *peers,int *max_peers)
    # 迭代器析构时按有效对端数释放记录内的字符串。
    void rbd_mirror_peer_site_list_cleanup(
        rbd_mirror_peer_site_t *peers, int max_peers)

    # 用稳定的对端 UUID 定位要更新的站点名称。
    int rbd_mirror_peer_site_set_name(
        rados_ioctx_t io_ctx, const char *uuid, const char *site_name)
    # 修改连接指定对端时使用的客户端身份。
    int rbd_mirror_peer_site_set_client_name(
        rados_ioctx_t io_ctx, const char *uuid, const char *client_name)

    # 分别回填键和值的总字节数及配对数，任一缓冲区不足均返回 -ERANGE。
    int rbd_mirror_peer_site_get_attributes(
        rados_ioctx_t io_ctx, const char *uuid, char *keys, size_t *max_key_len,
        char *values, size_t *max_val_length, size_t *key_value_count)
    # 按条目数配对两组以空字符分隔的键和值，更新指定对端的属性。
    int rbd_mirror_peer_site_set_attributes(
        rados_ioctx_t io_ctx, const char *uuid, const char *keys,
        const char *values, size_t count)

    # 从上次末尾的镜像编号之后取一页，编号和全局状态按下标对应。
    int rbd_mirror_image_global_status_list(
        rados_ioctx_t io, const char *start_id, size_t max, char **image_ids,
        rbd_mirror_image_global_status_t *images, size_t *len)
    # 换页或结束遍历时按本页有效长度释放编号及嵌套站点记录。
    void rbd_mirror_image_global_status_list_cleanup(
        char **image_ids, rbd_mirror_image_global_status_t *images, size_t len)
    # 按复制状态汇总镜像数，状态和计数两个数组共享同一有效长度。
    int rbd_mirror_image_status_summary(rados_ioctx_t io,
                                        rbd_mirror_image_status_state_t *states,
                                        int *counts, size_t *maxlen)
    # 分页查询负责各镜像复制的实例，镜像编号与实例编号一一对应。
    int rbd_mirror_image_instance_id_list(rados_ioctx_t io_ctx,
                                          const char *start_id,
                                          size_t max, char **image_ids,
                                          char **instance_ids,
                                          size_t *len)
    # 按本页实际条数释放两组编号字符串。
    void rbd_mirror_image_instance_id_list_cleanup(char **image_ids,
                                                   char **instance_ids,
                                                   size_t len)
    # 模式过滤指针为空时不筛选，返回编号、模式和配置信息三组对应结果。
    int rbd_mirror_image_info_list(rados_ioctx_t io_ctx,
                                   rbd_mirror_image_mode_t *mode_filter,
                                   const char *start_id, size_t max,
                                   char **image_ids,
                                   rbd_mirror_image_mode_t *mode_entries,
                                   rbd_mirror_image_info_t *info_entries,
                                   size_t *num_entries)
    # 清理本页编号和配置内的字符串，模式数组只有枚举值。
    void rbd_mirror_image_info_list_cleanup(char **image_ids,
                                            rbd_mirror_image_info_t *info_entries,
                                            size_t num_entries)

    # 按池级键读取元数据，容量不足时根据返回的值长度扩容。
    int rbd_pool_metadata_get(rados_ioctx_t io_ctx, const char *key,
                              char *value, size_t *val_len)
    # 在指定池写入或覆盖一项键值。
    int rbd_pool_metadata_set(rados_ioctx_t io_ctx, const char *key,
                              const char *value)
    # 删除指定池的元数据键，镜像自身的同名键另行管理。
    int rbd_pool_metadata_remove(rados_ioctx_t io_ctx, const char *key)
    # 从给定键之后分页读取池元数据，键和值各自按字节提供容量。
    int rbd_pool_metadata_list(rados_ioctx_t io_ctx, const char *start,
                               uint64_t max, char *keys, size_t *key_len,
                               char *values, size_t *vals_len)

    # 列出池级生效配置和来源，容量与结果均以配置项数计。
    int rbd_config_pool_list(rados_ioctx_t io_ctx, rbd_config_option_t *options,
                             int *max_options)
    # 释放池配置列表中每项的名称和值。
    void rbd_config_pool_list_cleanup(rbd_config_option_t *options,
                                      int max_options)

    # 按名打开镜像，快照名为空指针时读取当前版本，成功后才可使用输出句柄。
    int rbd_open(rados_ioctx_t io, const char *name,
                 rbd_image_t *image, const char *snap_name)
    # 按稳定编号打开，绑定层在成功后另查镜像当前名称。
    int rbd_open_by_id(rados_ioctx_t io, const char *image_id,
                       rbd_image_t *image, const char *snap_name)
    # 按名强制只读打开，即使未指定快照也不能写入。
    int rbd_open_read_only(rados_ioctx_t io, const char *name,
                           rbd_image_t *image, const char *snap_name)
    # 按编号只读打开，快照参数进一步限定读取的版本。
    int rbd_open_by_id_read_only(rados_ioctx_t io, const char *image_id,
                                 rbd_image_t *image, const char *snap_name)
    # 按名提交打开请求，Python 仅在完成结果为零时清除关闭标记。
    int rbd_aio_open(rados_ioctx_t io, const char *name, rbd_image_t *image,
                     const char *snap_name, rbd_completion_t c)
    # 按编号异步打开，完成成功后才从新句柄补取名称。
    int rbd_aio_open_by_id(rados_ioctx_t io, const char *id, rbd_image_t *image,
                           const char *snap_name, rbd_completion_t c)
    # 异步取得按名称定位的只读视图，输出句柄存放在保活的 Image 对象中。
    int rbd_aio_open_read_only(rados_ioctx_t io, const char *name,
                               rbd_image_t *image, const char *snap_name,
                               rbd_completion_t c)
    # 同时选择按编号查找和只读模式，打开失败时绑定对象仍保持关闭。
    int rbd_aio_open_by_id_read_only(rados_ioctx_t io, const char *id,
                                     rbd_image_t *image, const char *snap_name,
                                     rbd_completion_t c)
    # 把特性掩码转换成名称串，所需字节数含末尾空字符。
    int rbd_features_to_string(uint64_t features, char *str_features, size_t *size)
    # 将特性名称解析为位掩码，解析失败时返回 -EINVAL。
    int rbd_features_from_string(const char *str_features, uint64_t *features)
    # 绑定层先标记关闭再释放原生句柄，即使关闭报错也不重复使用。
    int rbd_close(rbd_image_t image)
    # 提交异步关闭前停止接受新操作，完成句柄报告关闭结果。
    int rbd_aio_close(rbd_image_t image, rbd_completion_t c)
    # 以字节指定新容量，只有允许缩小时才可截断尾部，进度经回调返回。
    int rbd_resize2(rbd_image_t image, uint64_t size, bint allow_shrink,
                    librbd_progress_fn_t cb, void *cbdata)
    # 按给定结构大小读取容量和对象布局，父关系改由专用接口查询。
    int rbd_stat(rbd_image_t image, rbd_image_info_t *info, size_t infosize)
    # 通过输出标记判断是否采用旧版镜像格式。
    int rbd_get_old_format(rbd_image_t image, uint8_t *old)
    # 取得当前视图的逻辑字节数，用于解释读写区间边界。
    int rbd_get_size(rbd_image_t image, uint64_t *size)
    # 读取已启用的镜像特性掩码，具体记录是否有效还需查状态标志。
    int rbd_get_features(rbd_image_t image, uint64_t *features)
    # 对掩码选中的特性统一启用或禁用，依赖关系由库校验。
    int rbd_update_features(rbd_image_t image, uint64_t features,
                            uint8_t enabled)
    # 查询克隆、组和快照回收站等操作所需的兼容位。
    int rbd_get_op_features(rbd_image_t image, uint64_t *op_features)
    # 获取单个条带单元的字节数，决定对象内连续映射的长度。
    int rbd_get_stripe_unit(rbd_image_t image, uint64_t *stripe_unit)
    # 获取每组条带轮转的对象数，与单元大小共同决定分段。
    int rbd_get_stripe_count(rbd_image_t image, uint64_t *stripe_count)
    # 通过 timespec 返回创建时间，Python 取整秒构造 UTC 时间。
    int rbd_get_create_timestamp(rbd_image_t image, timespec *timestamp)
    # 读取镜像记录的访问时间，不能用它确认某次读请求已经完成。
    int rbd_get_access_timestamp(rbd_image_t image, timespec *timestamp)
    # 读取镜像记录的修改时间，写入是否刷出须看刷新结果。
    int rbd_get_modify_timestamp(rbd_image_t image, timespec *timestamp)
    # 返回与父镜像重叠的逻辑字节范围长度，范围内仍可能已有本地数据。
    int rbd_get_overlap(rbd_image_t image, uint64_t *overlap)
    # 按句柄反查当前名称，长度指针供空间不足时调整缓冲区。
    int rbd_get_name(rbd_image_t image, char *name, size_t *name_len)
    # 把镜像的字符串编号写入固定容量缓冲区，长度按值传入。
    int rbd_get_id(rbd_image_t image, char *id, size_t id_len)
    # 读取构造数据对象名所需的前缀，调用方提供字节容量。
    int rbd_get_block_name_prefix(rbd_image_t image, char *prefix,
                                  size_t prefix_len)
    # 直接返回数据池编号，调用方应按有符号结果检查错误。
    int64_t rbd_get_data_pool_id(rbd_image_t image)
    # 同时取得父镜像位置和父快照，转换后分别清理两个输出结构。
    int rbd_get_parent(rbd_image_t image,
                       rbd_linked_image_spec_t *parent_image,
                       rbd_snap_spec_t *parent_snap)
    # 读取迁移来源描述，缓冲区不足时通过长度指针取得所需容量。
    int rbd_get_migration_source_spec(rbd_image_t image,
                                      char* source_spec, size_t* max_len)
    # 查询对象映射和快速差异等记录的失效标志。
    int rbd_get_flags(rbd_image_t image, uint64_t *flags)
    # 取得镜像所属组的名称和池编号，传入结构大小并在使用后清理。
    int rbd_get_group(rbd_image_t image, rbd_group_info_t *group_info,
                      size_t group_info_size)

    # 从镜像字节偏移读取至可写缓冲区，负值转异常，短读时 Python 按实际字节数缩短结果。
    # 底层按布局拆分对象区间并记录缓冲区位置，op_flags 中的随机读取提示会跳过镜像层预读。
    # 对象分派时才按已注册的策略访问缓存，打开镜像时选择写绕过策略还会关闭预读。
    ssize_t rbd_read2(rbd_image_t image, uint64_t ofs, size_t len,
                      char *buf, int op_flags)
    # 同步写持有 image_lock 的读锁核对快照和容量，裁剪越过末尾的部分后解锁，再提交并等待汇总。
    # 只读视图拒绝写入，非负短写则由 Python 抛出 IncompleteWriteError，已写部分不会自动撤销。
    ssize_t rbd_write2(rbd_image_t image, uint64_t ofs, size_t len,
                       const char *buf, int op_flags)
    # 按字节范围请求回收空间，实际丢弃受配置粒度限制，超出有符号整型上限的长度会被拒绝。
    int rbd_discard(rbd_image_t image, uint64_t ofs, uint64_t len)
    # 默认允许丢弃部分对象来置零，要求实际分配时改发重复写或普通写，操作提示另传。
    int rbd_write_zeroes(rbd_image_t image, uint64_t ofs, uint64_t len,
                         int zero_flags, int op_flags)
    # 把源镜像当前视图复制到指定池中的新镜像，目标布局由选项集决定。
    int rbd_copy3(rbd_image_t src, rados_ioctx_t dest_io_ctx,
                  const char *destname, rbd_image_options_t dest_opts)
    # 深拷贝还处理快照历史，选项可指定展平及克隆格式。
    int rbd_deep_copy(rbd_image_t src, rados_ioctx_t dest_io_ctx,
                      const char *destname, rbd_image_options_t dest_opts)
    # 数组容量须多留一个空名称哨兵，成功返回的快照数不含该哨兵。
    int rbd_snap_list(rbd_image_t image, rbd_snap_info_t *snaps,
                      int *max_snaps)
    # 沿名称指针遍历到空指针并释放各名称，外层数组仍由绑定层释放。
    void rbd_snap_list_end(rbd_snap_info_t *snaps)
    # 按标志决定是否协调客户端暂停写入，Python 在此传入空操作进度回调。
    int rbd_snap_create2(rbd_image_t image, const char *snapname, uint32_t flags,
			 librbd_progress_fn_t cb, void *cbdata)
    # 按名执行普通删除，受保护的快照需先解除保护。
    int rbd_snap_remove(rbd_image_t image, const char *snapname)
    # 需要展平子镜像或解除保护时通过标志组合申请，并传递进度回调。
    int rbd_snap_remove2(rbd_image_t image, const char *snapname, uint32_t flags,
			 librbd_progress_fn_t cb, void *cbdata)
    # 以镜像内编号指定要移除的快照，避免依赖可变名称。
    int rbd_snap_remove_by_id(rbd_image_t image, uint64_t snap_id)
    # 用指定快照的内容回滚当前镜像，改变后续读取到的数据。
    int rbd_snap_rollback(rbd_image_t image, const char *snapname)
    # 只变更快照名称，使用原编号的引用仍可定位它。
    int rbd_snap_rename(rbd_image_t image, const char *snapname,
                        const char* dstsnapsname)
    # 保护快照以防被直接删除，供要求保护的克隆流程使用。
    int rbd_snap_protect(rbd_image_t image, const char *snap_name)
    # 尝试解除保护，尚有依赖的克隆时可能失败。
    int rbd_snap_unprotect(rbd_image_t image, const char *snap_name)
    # 成功后从输出整数判断保护状态，函数返回值用于检查调用错误。
    int rbd_snap_is_protected(rbd_image_t image, const char *snap_name,
                              int *is_protected)
    # 把快照是否存在写入布尔输出，查询失败另由返回码表示。
    int rbd_snap_exists(rbd_image_t image, const char *snapname, libcpp.bool *exists)
    # 查询镜像允许保留的快照数量上限。
    int rbd_snap_get_limit(rbd_image_t image, uint64_t *limit)
    # 设置快照数量上限，绑定层以 UINT64_MAX 表示移除人为限制。
    int rbd_snap_set_limit(rbd_image_t image, uint64_t limit)
    # 按快照编号查询创建时间，绑定层只把整秒部分转换为 UTC 时间。
    int rbd_snap_get_timestamp(rbd_image_t image, uint64_t snap_id, timespec *timestamp)
    # 选择后续读取的快照，空指针切回当前版本，选中快照期间写入会失败。
    int rbd_snap_set(rbd_image_t image, const char *snapname)
    # 按编号切换视图，Python 将空值或零映射到 LIBRADOS_SNAP_HEAD。
    int rbd_snap_set_by_id(rbd_image_t image, uint64_t snap_id)
    # 由快照编号反查名称，缓冲区不足时依据回填长度重试。
    int rbd_snap_get_name(rbd_image_t image, uint64_t snap_id,
                          char *snapname, size_t *name_len)
    # 把用户快照名解析为镜像内的数字编号。
    int rbd_snap_get_id(rbd_image_t image, const char *snapname,
                                uint64_t *snap_id)
    # 列表迭代时先查命名空间类型，再选择对应的详情结构。
    int rbd_snap_get_namespace_type(rbd_image_t image,
                                    uint64_t snap_id,
                                    rbd_snap_namespace_type_t *namespace_type)
    # 用成员快照编号反查所属组、组池和组快照名。
    int rbd_snap_get_group_namespace(rbd_image_t image, uint64_t snap_id,
                                     rbd_snap_group_namespace_t *group_info,
                                     size_t snap_group_namespace_size)
    # 用与查询相同的结构大小清理组快照命名空间中的字符串。
    void rbd_snap_group_namespace_cleanup(rbd_snap_group_namespace_t *group_spec,
                                          size_t snap_group_namespace_size)
    # 从回收站快照读取移入前的名称和命名空间类别。
    int rbd_snap_get_trash_namespace2(rbd_image_t image, uint64_t snap_id,
                                      rbd_snap_trash_namespace_t *trash_snap,
                                      size_t trash_snap_size)
    # 在 Python 保存原名后释放回收站详情中的字符串。
    void rbd_snap_trash_namespace_cleanup(rbd_snap_trash_namespace_t *trash_snap,
                                          size_t trash_snap_size)
    # 查询复制对端、主端快照编号和最近复制的对象位置。
    int rbd_snap_get_mirror_namespace(
        rbd_image_t image, uint64_t snap_id,
        rbd_snap_mirror_namespace_t *mirror_ns,
        size_t snap_mirror_namespace_size)
    # 对端列表和主端标识解码完毕后一起释放。
    void rbd_snap_mirror_namespace_cleanup(
        rbd_snap_mirror_namespace_t *mirror_ns,
        size_t snap_mirror_namespace_size)

    # 把仍依赖父快照的数据复制到子镜像，完成后解除相应父依赖。
    int rbd_flatten_with_progress(rbd_image_t image, librbd_progress_fn_t cb,
                                  void *cbdata)
    # 以指定字节粒度查找全零区域并尝试回收其占用的空间。
    int rbd_sparsify(rbd_image_t image, size_t sparse_size)
    # 按实际对象状况重建映射，进度可经回调交给调用方。
    int rbd_rebuild_object_map(rbd_image_t image, librbd_progress_fn_t cb,
                               void *cbdata)
    # 枚举直接依赖的子镜像，结果包含跨池位置和回收站标记。
    int rbd_list_children3(rbd_image_t image, rbd_linked_image_spec_t *children,
                           size_t *max_children)
    # 递归列出后代，容量按关联镜像记录数计，结果沿用关联镜像列表清理接口。
    int rbd_list_descendants(rbd_image_t image,
                             rbd_linked_image_spec_t *descendants,
                             size_t *max_descendants)

    # 查询显式锁的独占标记和标签，客户端、凭据及地址按相同次序从各自缓冲区解码。
    ssize_t rbd_list_lockers(rbd_image_t image, int *exclusive,
                             char *tag, size_t *tag_len,
                             char *clients, size_t *clients_len,
                             char *cookies, size_t *cookies_len,
                             char *addrs, size_t *addrs_len)
    # 用调用方提供的 cookie 登记显式独占锁，与自动协调写权限的受管锁分开。
    int rbd_lock_exclusive(rbd_image_t image, const char *cookie)
    # 以相同标签加入共享锁，持有者各用自己的 cookie 标识此次加锁。
    int rbd_lock_shared(rbd_image_t image, const char *cookie,
                        const char *tag)
    # 传回本客户端加锁时的 cookie，解除相应的显式锁。
    int rbd_unlock(rbd_image_t image, const char *cookie)
    # 同时指定客户端和 cookie，强制解除该持有者的显式锁。
    int rbd_break_lock(rbd_image_t image, const char *client,
                       const char *cookie)

    # 查询本句柄当前是否拥有受管独占锁，查询结果不能预留未来的写入权。
    int rbd_is_exclusive_lock_owner(rbd_image_t image, int *is_owner)
    # 在所有权锁保护下选择独占策略并发起申请，释放本地锁后才等待取得镜像锁。
    int rbd_lock_acquire(rbd_image_t image, rbd_lock_mode_t lock_mode)
    # 主动交还受管独占权，让其他客户端有机会取得写入权。
    int rbd_lock_release(rbd_image_t image)
    # 读取受管锁模式和持有者地址，-ERANGE 时用所需条目数扩容重试。
    int rbd_lock_get_owners(rbd_image_t image, rbd_lock_mode_t *lock_mode,
                            char **lock_owners, size_t *max_lock_owners)
    # 按实际返回的持有者数释放地址字符串。
    void rbd_lock_get_owners_cleanup(char **lock_owners,
                                     size_t lock_owner_count)
    # 破锁前重新核对独占锁持有者地址，若已换人则返回 -EBUSY。
    int rbd_lock_break(rbd_image_t image, rbd_lock_mode_t lock_mode,
                       char *lock_owner)

    # 按起始快照名比较字节区间，回调接收偏移、长度及数据是否存在，负值可中止遍历。
    # We use -9000 to propagate Python exceptions. We use except? to make sure
    # things still work as intended if -9000 happens to be a valid errno value
    # somewhere.
    int rbd_diff_iterate2(rbd_image_t image, const char *fromsnapname,
                         uint64_t ofs, uint64_t len,
                         uint8_t include_parent, uint8_t whole_object,
                         int (*cb)(uint64_t, size_t, int, void *)
                             nogil except? -9000,
                         void *arg) except? -9000
    # 按编号比较时用位标志选择父数据和整对象粒度，未指定起始快照时绑定层传零。
    # 两个入口遇到 -9000 都要检查 Python 异常状态，避免误判同值的原生错误。
    int rbd_diff_iterate3(rbd_image_t image, uint64_t from_snap_id,
                          uint64_t ofs, uint64_t len, uint32_t flags,
                          int (*cb)(uint64_t, size_t, int, void *)
                              nogil except? -9000,
                          void *arg) except? -9000

    # 同步等待此前写入的刷新结果，写回缓存下不能仅凭写完成判断脏数据已刷出。
    # 对象缓存若配置首次刷新前直写且允许脏数据，首次用户刷新会开启写回。
    int rbd_flush(rbd_image_t image)
    # 请求各分派层使缓存失效，对象缓存会释放可回收项并刷新脏数据，失败由调用方检查。
    int rbd_invalidate_cache(rbd_image_t image)

    # 为当前镜像选择日志或快照模式并开启复制。
    int rbd_mirror_image_enable2(rbd_image_t image,
                                 rbd_mirror_image_mode_t mode)
    # 关闭镜像复制，强制参数用于需要在非主端禁用的情形。
    int rbd_mirror_image_disable(rbd_image_t image, bint force)
    # 将本地镜像提升为主端，强制提升允许在原主端未正常降级时切换。
    int rbd_mirror_image_promote(rbd_image_t image, bint force)
    # 交出本地主端角色，为另一站点接管做准备。
    int rbd_mirror_image_demote(rbd_image_t image)
    # 请求重新同步非主端镜像，返回成功只表示已提出请求。
    int rbd_mirror_image_resync(rbd_image_t image)
    # 按标志创建复制快照，成功后通过输出指针取得快照编号。
    int rbd_mirror_image_create_snapshot2(rbd_image_t image, uint32_t flags,
                                          uint64_t *snap_id)
    # 完成对象保管编号缓冲区，异步创建失败时 Python 回调收到空值。
    int rbd_aio_mirror_image_create_snapshot(rbd_image_t image, uint32_t flags,
                                             uint64_t *snap_id,
                                             rbd_completion_t c)
    # 按结构字节数查询全局编号、复制启用状态和本地主端标记。
    int rbd_mirror_image_get_info(rbd_image_t image,
                                  rbd_mirror_image_info_t *mirror_image_info,
                                  size_t info_size)
    # 同步或异步查询成功并解码后释放配置内的全局编号。
    void rbd_mirror_image_get_info_cleanup(
        rbd_mirror_image_info_t *mirror_image_info)
    # 异步查询把结构写入完成对象持有的缓冲区，只有成功时才解码并清理。
    int rbd_aio_mirror_image_get_info(
        rbd_image_t image, rbd_mirror_image_info_t *mirror_image_info,
        size_t info_size, rbd_completion_t c)
    # 取得单个镜像采用的复制方式，区别于池级启用策略。
    int rbd_mirror_image_get_mode(rbd_image_t image,
                                  rbd_mirror_image_mode_t *mode)
    # 提交模式查询，完成成功后再从输出地址读取枚举值。
    int rbd_aio_mirror_image_get_mode(rbd_image_t image,
                                      rbd_mirror_image_mode_t *mode,
                                      rbd_completion_t c)
    # 获取当前镜像的配置信息和各站点分别上报的状态。
    int rbd_mirror_image_get_global_status(
        rbd_image_t image,
        rbd_mirror_image_global_status_t *mirror_image_global_status,
        size_t status_size)
    # 释放全局状态内的镜像名、复制信息及各站点记录。
    void rbd_mirror_image_global_status_cleanup(
        rbd_mirror_image_global_status_t *mirror_image_global_status)
    # 查询负责此镜像复制的实例标识，长度按输出缓冲区字节数计。
    int rbd_mirror_image_get_instance_id(rbd_image_t image, char *instance_id,
                                         size_t *id_max_length)

    # 按镜像字节偏移提交异步写，返回零后仍须从完成句柄检查写入结果。
    # 零拷贝路径要求源缓冲区在完成前保持有效，禁用零拷贝时库会在提交阶段复制数据。
    int rbd_aio_write2(rbd_image_t image, uint64_t off, size_t len,
                       const char *buf, rbd_completion_t c, int op_flags)
    # 异步读由 Completion 保活目标缓冲区，按对象分段返回后再按原位置组装。
    # 即使提交返回零，数据池上下文无效也会通过完成句柄报告 -ENODEV。
    # 正数短读会缩短 Python 字节串，完成结果为负时回调收到空值，提交异常则撤销保活引用。
    int rbd_aio_read2(rbd_image_t image, uint64_t off, size_t len,
                      char *buf, rbd_completion_t c, int op_flags)
    # 按镜像配置的丢弃粒度异步回收指定字节范围，由完成句柄报告结果。
    int rbd_aio_discard(rbd_image_t image, uint64_t off, uint64_t len,
                        rbd_completion_t c)
    # 异步置零分别传入空间分配策略和操作提示，未知置零标志通过完成结果报告 -EINVAL。
    int rbd_aio_write_zeroes(rbd_image_t image, uint64_t off, uint64_t len,
                             rbd_completion_t c, int zero_flags, int op_flags)

    # 创建一次请求的完成句柄，注册回调和上下文，绑定层在提交前为有回调的对象增持引用。
    int rbd_aio_create_completion(void *cb_arg, rbd_callback_t complete_cb,
                                  rbd_completion_t *c)
    # 非阻塞查询完成标记，返回一表示已完成，操作是否成功须另查结果。
    int rbd_aio_is_complete(rbd_completion_t c)
    # 释放 GIL 后等待完成通知，绑定层随后重新抛出回调中保存的 Python 异常。
    int rbd_aio_wait_for_complete(rbd_completion_t c)
    # 读取汇总结果，读成功返回字节数，分段失败时保留的错误优先于已累计的字节数。
    # 对象请求先登记总数，每次完成递减计数，汇总时只保留首个非 -EEXIST 的负值。
    ssize_t rbd_aio_get_return_value(rbd_completion_t c)
    # 释放调用方对完成句柄的引用，不能用它代替等待或取消请求。
    void rbd_aio_release(rbd_completion_t c)
    # 异步提交刷新，须等完成结果才能判断先前写入的刷新是否成功。
    int rbd_aio_flush(rbd_image_t image, rbd_completion_t c)

    # 按镜像内的键读取元数据值，空间不足时按返回的字节数扩容。
    int rbd_metadata_get(rbd_image_t image, const char *key, char *value,
                         size_t *val_len)
    # 在当前镜像上新增或覆盖键值，不影响同名池级元数据。
    int rbd_metadata_set(rbd_image_t image, const char *key, const char *value)
    # 仅移除当前镜像上的指定键。
    int rbd_metadata_remove(rbd_image_t image, const char *key)
    # 从上次末尾键之后取下一批，分别按键和值的总字节数准备缓冲区。
    int rbd_metadata_list(rbd_image_t image, const char *start, uint64_t max,
                          char *keys, size_t *key_len, char *values,
                          size_t *vals_len)
    # 在指定池上下文内创建空镜像组。
    int rbd_group_create(rados_ioctx_t p, const char *name)
    # 按名称删除组并解除组关系，成员镜像仍独立存在。
    int rbd_group_remove(rados_ioctx_t p, const char *name)
    # 按字节读取连续的组名字符串，每个名称以空字符结尾。
    int rbd_group_list(rados_ioctx_t p, char *names, size_t *size)
    # 将组名解析成组编号，缓冲区不足时使用返回的容量重试。
    int rbd_group_get_id(rados_ioctx_t p, const char *group_name,
                         char *group_id, size_t *size)
    # 在同一池上下文内变更组名，成员仍关联原组。
    int rbd_group_rename(rados_ioctx_t p, const char *src, const char *dest)
    # 释放按镜像查询组归属时分配的组名。
    void rbd_group_info_cleanup(rbd_group_info_t *group_info,
                                size_t group_info_size)
    # 分别指定组和镜像的池上下文，建立跨池也可定位的成员关系。
    int rbd_group_image_add(rados_ioctx_t group_p, const char *group_name,
			    rados_ioctx_t image_p, const char *image_name)
    # 解除指定组和镜像之间的关联，保留镜像本身。
    int rbd_group_image_remove(rados_ioctx_t group_p, const char *group_name,
                               rados_ioctx_t image_p, const char *image_name)

    # 列出成员及关联状态，单条结构字节数与数组元素容量分别传入。
    int rbd_group_image_list(rados_ioctx_t group_p,
                             const char *group_name,
                             rbd_group_image_info_t *images,
                             size_t group_image_info_size,
                             size_t *image_size)
    # 按成员结构大小和实际条目数释放列表中的名称。
    void rbd_group_image_list_cleanup(rbd_group_image_info_t *images,
                                      size_t group_image_info_size, size_t len)

    # 按组创建成员快照，标志决定客户端暂停写入的策略。
    int rbd_group_snap_create2(rados_ioctx_t group_p, const char *group_name,
                               const char *snap_name, uint32_t flags)

    # 删除命名的组快照及其对应的成员快照。
    int rbd_group_snap_remove(rados_ioctx_t group_p, const char *group_name,
                              const char *snap_name)

    # 修改组级快照名称，定位时同时给出组名和旧快照名。
    int rbd_group_snap_rename(rados_ioctx_t group_p, const char *group_name,
                              const char *old_snap_name,
                              const char *new_snap_name)

    # 读取一个组快照的状态和各成员镜像上的快照编号。
    int rbd_group_snap_get_info(rados_ioctx_t group_p, const char *group_name,
                                const char *snap_name,
                                rbd_group_snap_info2_t *group_snap)
    # 释放单个组快照详情以及其中的成员快照数组。
    void rbd_group_snap_get_info_cleanup(rbd_group_snap_info2_t *group_snap)

    # 按组列出含成员详情的快照，数组容量以组快照条数计。
    int rbd_group_snap_list2(rados_ioctx_t group_p,
                             const char *group_name,
                             rbd_group_snap_info2_t *snaps,
                             size_t *snaps_size)
    # 逐项清理组快照列表中的名称和嵌套成员记录。
    void rbd_group_snap_list2_cleanup(rbd_group_snap_info2_t *snaps,
                                      size_t len)

    # 按组快照记录的对应关系把成员镜像回滚到各自的快照。
    int rbd_group_snap_rollback(rados_ioctx_t group_p, const char *group_name,
                                const char *snap_name)

    # 按记录数查询当前镜像的监听客户端，订阅通知并不表示持有独占锁。
    int rbd_watchers_list(rbd_image_t image, rbd_image_watcher_t *watchers,
                          size_t *max_watchers)
    # 释放各监听记录的地址，外层数组由绑定层管理。
    void rbd_watchers_list_cleanup(rbd_image_watcher_t *watchers,
                                   size_t num_watchers)

    # 列出当前镜像生效的配置，并标明各项来自基础、池级还是镜像级设置。
    int rbd_config_image_list(rbd_image_t image, rbd_config_option_t *options,
                              int *max_options)
    # 迭代结束后按有效记录数释放配置名和值。
    void rbd_config_image_list_cleanup(rbd_config_option_t *options,
                                       int max_options)

    # 在池内创建用于隔离镜像名称的命名空间。
    int rbd_namespace_create(rados_ioctx_t io, const char *namespace_name)
    # 请求删除指定命名空间，仍有镜像时可能被拒绝。
    int rbd_namespace_remove(rados_ioctx_t io, const char *namespace_name)
    # 把池内名称写成以空字符分隔的序列，容量参数以字节计。
    int rbd_namespace_list(rados_ioctx_t io, char *namespace_names,
                           size_t *size)
    # 查询指定命名空间是否存在，返回码与布尔结果分别检查。
    int rbd_namespace_exists(rados_ioctx_t io, const char *namespace_name,
                             libcpp.bool *exists)

    # 在传入的池中初始化 RBD，强制标志由绑定层直接传给库。
    int rbd_pool_init(rados_ioctx_t, bint force)

    # 创建统计句柄以集中登记本次查询需要的指标。
    void rbd_pool_stats_create(rbd_pool_stats_t *stats)
    # 读取各输出值后销毁统计句柄，输出变量本身归调用方所有。
    void rbd_pool_stats_destroy(rbd_pool_stats_t stats)
    # 将统计选项与一个可写的整数地址配对，该地址须保留到查询结束。
    int rbd_pool_stats_option_add_uint64(rbd_pool_stats_t stats,
                                         int stat_option, uint64_t* stat_val)
    # 执行池统计并写回已登记的各项结果，容量统计不反映实际对象占用。
    int rbd_pool_stats_get(rados_ioctx_t io, rbd_pool_stats_t stats)

    # 按指定版本写入加密头，选项类型和字节大小必须与格式匹配。
    int rbd_encryption_format(rbd_image_t image,
                              rbd_encryption_format_t format,
                              rbd_encryption_options_t opts, size_t opts_size)
    # 为打开的镜像加载已有加密参数，使后续数据访问使用相应的加解密路径。
    int rbd_encryption_load(rbd_image_t image,
                            rbd_encryption_format_t format,
                            rbd_encryption_options_t opts, size_t opts_size)
    # 按层传递加密规格数组，绑定层保留所有口令字节串直到调用结束，再清理临时选项。
    int rbd_encryption_load2(rbd_image_t image,
                             const rbd_encryption_spec_t *specs,
                             size_t spec_count)
