// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGECTX_H
#define CEPH_LIBRBD_IMAGECTX_H

#include "include/int_types.h"

#include <atomic>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "common/Timer.h"
#include "common/ceph_mutex.h"
#include "common/config_proxy.h"
#include "common/event_socket.h"
#include "common/Readahead.h"
#include "common/snap_types.h"
#include "common/zipkin_trace.h"

#include "include/common_fwd.h"
#include "include/buffer_fwd.h"
#include "include/rbd/librbd.hpp"
#include "include/rbd_types.h"
#include "include/types.h"
#include "include/xlist.h"

#include "cls/rbd/cls_rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsyncRequest.h"
#include "librbd/Types.h"

#include <boost/lockfree/policies.hpp>
#include <boost/lockfree/queue.hpp>

namespace neorados {
class IOContext;
class RADOS;
} // namespace neorados

namespace librbd {

  struct AsioEngine;
  template <typename> class ConfigWatcher;
  template <typename> class ExclusiveLock;
  template <typename> class ImageState;
  template <typename> class ImageWatcher;
  template <typename> class Journal;
  class LibrbdAdminSocketHook;
  template <typename> class ObjectMap;
  template <typename> class Operations;
  template <typename> class PluginRegistry;

  namespace asio { struct ContextWQ; }
  namespace crypto { template <typename> class EncryptionFormat; }
  namespace exclusive_lock { struct Policy; }
  namespace io {
  class AioCompletion;
  class AsyncOperation;
  template <typename> class CopyupRequest;
  enum class ImageArea;
  struct ImageDispatcherInterface;
  struct ObjectDispatcherInterface;
  }
  namespace journal { struct Policy; }

  namespace operation {
  template <typename> class ResizeRequest;
  }

  // 一个已打开镜像的共享上下文，连接版本元数据、父链、异步请求和两级分发器。
  struct ImageCtx {
    // 快照反查键由命名空间和名称组成。
    typedef std::pair<cls::rbd::SnapshotNamespace, std::string> SnapKey;
    // 只按命名空间的类型区分同名快照。
    struct SnapKeyComparator {
      // 为名称索引提供排序，类型内部的附加字段不参与比较。
      inline bool operator()(const SnapKey& lhs, const SnapKey& rhs) const {
        // only compare by namespace type and name
        // 不同命名空间先按变体下标排序。
        if (lhs.first.index() != rhs.first.index()) {
          return lhs.first.index() < rhs.first.index();
        }
        // 同类型只比较名称，名称相同便视作同一键。
        return lhs.second < rhs.second;
      }
    };

    // 区分镜像配置覆盖项与普通用户元数据。
    static const std::string METADATA_CONF_PREFIX;

    // 从传入的池上下文借用进程级服务。
    CephContext *cct;
    // 从全局配置复制并叠加镜像级选项。
    ConfigProxy config;
    // 仅记录成功生效的覆盖键，刷新配置时重新建立。
    std::set<std::string> config_overrides;

    PerfCounters *perfcounter;
    // 旧格式镜像头的本地副本。
    struct rbd_obj_header_ondisk header;
    // 写入时使用的快照序号及快照列表，区别于单个读版本。
    ::SnapContext snapc;
    // 保存旧版客户端接口使用的快照编号序列。
    std::vector<librados::snap_t> snaps; // this mirrors snapc.snaps, but is in
                                        // a format librados can understand
    // 由快照编号取得该版本的大小、父链及标志。
    std::map<librados::snap_t, SnapInfo> snap_info;
    // 按命名空间类型和名称反查快照编号。
    std::map<SnapKey, librados::snap_t, SnapKeyComparator> snap_ids;
    // 按编号打开时暂存目标，尚未切换当前读视图。
    uint64_t open_snap_id = CEPH_NOSNAP;
    // 当前读版本，头版本用 CEPH_NOSNAP 表示。
    uint64_t snap_id;
    // 当前选中快照被删除时置假，保留编号供识别。
    bool snap_exists; // false if our snap_id was deleted
    // whether the image was opened read-only. cannot be changed after opening
    // 记录镜像的只读状态，选择历史快照另有写入限制。
    bool read_only;
    // 按位记录用户指定和非主角色等只读原因。
    uint32_t read_only_flags = 0U;
    // 控制刷新时哪些只读限制生效，初始允许全部位。
    uint32_t read_only_mask = ~0U;

    // 从镜像头锁信息取得的持有者标识及详情。
    std::map<rados::cls::lock::locker_id_t,
	     rados::cls::lock::locker_info_t> lockers;
    // 标明查询到的锁是否为排他模式，不能据此推断本客户端持锁。
    bool exclusive_locked;
    // 与锁持有者信息一起刷新的锁标签。
    std::string lock_tag;

    // 当前镜像名，重命名后同步替换。
    std::string name;
    // 当前快照的命名空间，回到头版本时清空。
    cls::rbd::SnapshotNamespace snap_namespace;
    // 保存按名打开的目标或已选快照名。
    std::string snap_name;

    // 为镜像异步操作和完成通知提供执行环境。
    std::shared_ptr<AsioEngine> asio_engine;

    // New ASIO-style RADOS API
    // 从异步引擎借用新版对象存储接口。
    neorados::RADOS& rados_api;

    // Legacy RADOS API
    // 数据对象所在池的独立上下文，数据池不可用时可能无效。
    librados::IoCtx data_ctx;
    // 镜像头和对象映射等元数据使用的池上下文。
    librados::IoCtx md_ctx;

    // 监听配置变化，关闭流程负责注销并清空。
    ConfigWatcher<ImageCtx> *config_watcher = nullptr;
    // 负责镜像头监听和跨客户端变更通知。
    ImageWatcher<ImageCtx> *image_watcher;
    // 日志功能启用并打开后用于记录镜像操作。
    Journal<ImageCtx> *journal;

    /**
     * Lock ordering:
     *
     * owner_lock, image_lock
     * async_op_lock, timestamp_lock
     */
    // 先稳定独占锁及其策略，再进入镜像元数据临界区。
    ceph::shared_mutex owner_lock; // protects exclusive lock leadership updates
    // 保护当前版本、布局相关元数据和父链，切换快照时需独占。
    mutable ceph::shared_mutex image_lock; // protects snapshot-related member variables,
                       // features (and associated helper classes), and flags
                       // protects access to the mutable image metadata that
                       // isn't guarded by other locks below, and blocks writes
                       // when held exclusively, so snapshots can be consistent.
                       // Fields guarded include:
                       // total_bytes_read
                       // exclusive_locked
                       // lock_tag
                       // lockers
                       // object_map
                       // parent_md, parent and parent_rados
                       // encryption_format

    // 单独保护时间戳，使时间更新无需写锁整个镜像视图。
    ceph::shared_mutex timestamp_lock; // protects (create/access/modify)_timestamp
                                       // and internal diff_iterate_lock_timestamp
    // 将异步请求登记、取消遍历和最后一次移除串行化。
    ceph::mutex async_ops_lock; // protects async_ops and async_requests
    // 保护按对象号合并写时复制请求的索引。
    ceph::mutex copyup_list_lock; // protects copyup_waiting_list

    // 无全局副本读策略时叠加到读操作的额外标志。
    unsigned extra_read_flags;  // librados::OPERATION_*

    // 旧格式决定头对象名称和数据对象编号宽度。
    bool old_format;
    // 单个对象的字节数为二的该次幂。
    uint8_t order;
    // 头版本的原始字节数，进行中缩容的可见边界需另查。
    uint64_t size;
    // 控制对象映射、独占锁等镜像能力的位集。
    uint64_t features;
    // 所有数据对象名称共用的前缀。
    std::string object_prefix;
    // 按镜像格式预生成的对象名模板，由上下文释放。
    char *format_string;
    // 监听及元数据操作定位的镜像头对象名。
    std::string header_oid;
    // 新格式的稳定镜像标识，独立于可变名称。
    std::string id; // only used for new-format images
    // 头版本的父快照标识和共享前缀。
    ParentImageInfo parent_md;
    // 已打开的父镜像，跳过父链时可为空。
    ImageCtx *parent = nullptr;
    // 跨集群导入时保留父端集群连接。
    librados::Rados *parent_rados = nullptr; // set iff image is being imported
                                             // from another cluster
    // 作为父层打开时指回子镜像，打开流程据此跳过本层缓存初始化。
    ImageCtx *child = nullptr;
    // 迁移时保留源描述、版本映射和重叠范围。
    MigrationInfo migration_info;
    // 标识镜像所属的组及其池。
    cls::rbd::GroupSpec group_spec;
    // 条带单元以字节计，条带计数指一轮分布到的对象数。
    uint64_t stripe_unit, stripe_count;
    // 头版本的状态标志，历史版本另存于快照表。
    uint64_t flags;
    // 记录镜像操作需要的附加特性位。
    uint64_t op_features = 0;
    // 刷新发现无法支持的操作特性时限制管理操作。
    bool operations_disabled = false;
    // 镜像创建时刻。
    utime_t create_timestamp;
    // 本地记录的最近访问时刻。
    utime_t access_timestamp;
    // 本地记录的最近修改时刻。
    utime_t modify_timestamp;
    // 差异遍历用此时刻限制重复尝试锁操作的频率。
    utime_t diff_iterate_lock_timestamp;

    // 为镜像区间到对象区间的转换提供对象大小、条带参数和池号。
    file_layout_t layout;

    // 根据读取模式和布局对齐边界计算预读范围。
    Readahead readahead;
    // 预读判断路径累计的请求字节数，原子加法返回本次累加前的值。
    std::atomic<uint64_t> total_bytes_read = {0};

    // 以对象号找到可加入的在途写时复制请求。
    std::map<uint64_t, io::CopyupRequest<ImageCtx>*> copyup_list;

    // 跟踪镜像异步操作，刷新屏障可等待先前操作结束。
    xlist<io::AsyncOperation*> async_ops;
    // 已登记且可请求取消的管理请求。
    xlist<AsyncRequest<>*> async_requests;
    // 最后一个管理请求退出时取走并完成的等待者。
    std::list<Context*> async_requests_waiters;

    // 串行协调打开、刷新、切换快照和关闭。
    ImageState<ImageCtx> *state;
    // 提供快照、调整容量等镜像管理操作。
    Operations<ImageCtx> *operations;

    // 本客户端的独占锁状态机，未启用时可为空。
    ExclusiveLock<ImageCtx> *exclusive_lock;
    // 当前版本的对象状态索引，缺失时读写需走常规路径。
    ObjectMap<ImageCtx> *object_map;

    // 串行排队的容量变更，队首决定缩容边界是否提前可见。
    xlist<operation::ResizeRequest<ImageCtx>*> resize_reqs;

    // 镜像区间先经过这里的刷新、限流等分发层。
    io::ImageDispatcherInterface *io_image_dispatcher = nullptr;
    // 按布局分段后，各对象请求从这里进入缓存和底层访问路径。
    io::ObjectDispatcherInterface *io_object_dispatcher = nullptr;

    // 借用异步引擎的队列，供持锁路径延后完成回调。
    asio::ContextWQ *op_work_queue;

    // 持有当前镜像加载的插件及其注册信息。
    PluginRegistry<ImageCtx>* plugin_registry;

    // 事件通知模式传递异步完成指针所用的无锁队列类型。
    using Completions = boost::lockfree::queue<io::AioCompletion*>;

    // 存放等待调用者取走的完成项。
    Completions event_socket_completions;
    // 供外部事件循环感知可取的完成项。
    EventSocket event_socket;

    // 打开时是否忽略迁移状态。
    bool ignore_migrating = false;
    // 为真时禁止写请求使用零拷贝路径。
    bool disable_zero_copy = false;
    // 允许复制父层数据时仅写入稀疏区间。
    bool enable_sparse_copyup = false;

    /// Cached latency-sensitive configuration settings
    // 控制异步请求是否交给队列继续执行。
    bool non_blocking_aio;
    // 打开阶段选择缓存实现的开关，单独置真不代表已安装缓存。
    bool cache;
    // 单段读取长度达到此字节数时选用稀疏读。
    uint64_t sparse_read_threshold_bytes;
    // 单次预读字节上限，零使镜像读跳过预读判断。
    uint64_t readahead_max_bytes = 0;
    // 累计读取超过该字节数后抑制预读，零表示不设该限制。
    uint64_t readahead_disable_after_bytes = 0;
    // 是否允许读取克隆父层时触发向子层复制。
    bool clone_copy_on_read;
    // 控制对象写入是否附带分配提示。
    bool enable_alloc_hint;
    // 传给存储端的可压缩性等分配提示位。
    uint32_t alloc_hint_flags = 0U;
    // 非零时优先采用该副本读取策略。
    uint32_t read_flags = 0U;  // librados::OPERATION_*
    // 丢弃操作的对齐粒度，以字节计，零关闭该粒度限制。
    uint32_t discard_granularity_bytes = 0;
    bool blkin_trace_all;
    // 镜像复制回放的延迟秒数。
    uint64_t mirroring_replay_delay;
    // 修改时间的更新间隔，单位为秒。
    uint64_t mtime_update_interval;
    // 访问时间的更新间隔，单位为秒。
    uint64_t atime_update_interval;

    LibrbdAdminSocketHook *asok_hook;

    // 在所有权锁保护下读取或更换的独占锁策略。
    exclusive_lock::Policy *exclusive_lock_policy = nullptr;
    // 在镜像锁保护下读取或更换的日志策略。
    journal::Policy *journal_policy = nullptr;

    ZTracer::Endpoint trace_endpoint;

    // 持有已加载的加密格式，决定数据区相对原始镜像的起点。
    std::unique_ptr<crypto::EncryptionFormat<ImageCtx>> encryption_format;

    // unit test mock helpers
    static ImageCtx* create(const std::string &image_name,
                            const std::string &image_id,
                            const char *snap, IoCtx& p, bool read_only) {
      return new ImageCtx(image_name, image_id, snap, p, read_only);
    }
    static ImageCtx* create(const std::string &image_name,
                            const std::string &image_id,
                            librados::snap_t snap_id, IoCtx& p,
                            bool read_only) {
      return new ImageCtx(image_name, image_id, snap_id, p, read_only);
    }

    /**
     * Either image_name or image_id must be set.
     * If id is not known, pass the empty std::string,
     * and init() will look it up.
     */
    // 按可空快照名构造，真正打开由状态机执行。
    ImageCtx(const std::string &image_name, const std::string &image_id,
	     const char *snap, IoCtx& p, bool read_only);
    // 按编号打开时先保留目标编号，待元数据可用再切换。
    ImageCtx(const std::string &image_name, const std::string &image_id,
	     librados::snap_t snap_id, IoCtx& p, bool read_only);
    // 外围异步资源拆除后释放本地分发器和策略。
    ~ImageCtx();
    // 头对象定位完成后创建镜像监听者。
    void init();
    // 释放打开阶段创建的监听者并清空指针。
    void shutdown();
    // 用数据池号补全分段布局、预读对齐和对象名模板。
    void init_layout(int64_t pool_id);
    void perf_start(std::string name);
    void perf_stop();
    // 追加底层读取提示，不清除已有位。
    void set_read_flag(unsigned flag);
    // 按通用策略优先、快照策略补充的顺序选择读取标志。
    int get_read_flags(librados::snap_t snap_id);
    // 持镜像写锁切换到已知快照，缺失时返回不存在。
    int snap_set(uint64_t snap_id);
    // 持镜像写锁恢复头版本并重建读取上下文。
    void snap_unset();
    // 持镜像锁反查版本，未命中返回头版本哨兵。
    librados::snap_t get_snap_id(const cls::rbd::SnapshotNamespace& in_snap_namespace,
                                 const std::string& in_snap_name) const;
    // 借用快照表项指针，调用方须保持镜像锁。
    const SnapInfo* get_snap_info(librados::snap_t in_snap_id) const;
    // 查询成功才复制快照名称到输出参数。
    int get_snap_name(librados::snap_t in_snap_id,
		      std::string *out_snap_name) const;
    // 查询指定快照的完整命名空间。
    int get_snap_namespace(librados::snap_t in_snap_id,
			   cls::rbd::SnapshotNamespace *out_snap_namespace) const;
    // 从历史快照表项取其父镜像标识。
    int get_parent_spec(librados::snap_t in_snap_id,
			cls::rbd::ParentImageSpec *pspec) const;
    // 仅完全受保护时输出真。
    int is_snap_protected(librados::snap_t in_snap_id,
			  bool *is_protected) const;
    // 仅完全解除保护时输出真，过渡状态与受保护均不匹配。
    int is_snap_unprotected(librados::snap_t in_snap_id,
			    bool *is_unprotected) const;

    // 返回头版本记录的原始容量，不检查缩容队列。
    uint64_t get_current_size() const;
    // 返回每个数据对象的字节容量。
    uint64_t get_object_size() const;
    // 由对象号和镜像格式生成存储对象名。
    std::string get_object_name(uint64_t num) const;
    // 取得一段连续条带单元的字节长度。
    uint64_t get_stripe_unit() const;
    // 取得条带轮转覆盖的对象个数。
    uint64_t get_stripe_count() const;
    // 返回一个完整对象集合覆盖的镜像字节数。
    uint64_t get_stripe_period() const;
    // 获取本地创建时间副本。
    utime_t get_create_timestamp() const;
    // 返回缓存中的访问时间。
    utime_t get_access_timestamp() const;
    // 返回缓存中的修改时间。
    utime_t get_modify_timestamp() const;

    // 在时间戳写锁内更新本地访问时间。
    void set_access_timestamp(utime_t at);
    // 持时间戳锁替换本地修改时间。
    void set_modify_timestamp(utime_t at);

    // 在同一写锁下补充编号序列及两个方向的索引。
    void add_snap(cls::rbd::SnapshotNamespace in_snap_namespace,
		  std::string in_snap_name,
		  librados::snap_t id,
		  uint64_t in_size, const ParentImageInfo &parent,
		  uint8_t protection_status, uint64_t flags, utime_t timestamp);
    // 从编号序列、详情表和名称索引移除指定快照。
    void rm_snap(cls::rbd::SnapshotNamespace in_snap_namespace,
		 std::string in_snap_name,
		 librados::snap_t id);
    // 按版本返回可见字节数，头版本考虑正在生效的缩容。
    uint64_t get_image_size(librados::snap_t in_snap_id) const;
    // 返回当前版本的数据区或加密头区字节数。
    uint64_t get_area_size(io::ImageArea area) const;
    // 按布局换算该版本覆盖的数据对象数。
    uint64_t get_object_count(librados::snap_t in_snap_id) const;
    // 自行取得读锁检查所需镜像特性是否齐全。
    bool test_features(uint64_t test_features) const;
    // 已持镜像锁时复用临界区，避免重复加锁。
    bool test_features(uint64_t test_features,
                       const ceph::shared_mutex &in_image_lock) const;
    // 自行加锁检查操作特性集合。
    bool test_op_features(uint64_t op_features) const;
    // 在调用方持锁期间核验全部指定操作特性。
    bool test_op_features(uint64_t op_features,
                          const ceph::shared_mutex &in_image_lock) const;
    // 读取指定版本状态位，快照缺失时返回错误。
    int get_flags(librados::snap_t in_snap_id, uint64_t *flags) const;
    // 加读锁查询指定状态位是否全部置位。
    int test_flags(librados::snap_t in_snap_id,
                   uint64_t test_flags, bool *flags_set) const;
    // 调用方持锁时分别返回查询结果和位匹配结果。
    int test_flags(librados::snap_t in_snap_id,
                   uint64_t test_flags, const ceph::shared_mutex &in_image_lock,
                   bool *flags_set) const;
    // 在写锁下设置或清除指定版本的本地标志。
    int update_flags(librados::snap_t in_snap_id, uint64_t flag, bool enabled);

    // 持锁借用头版本或历史快照的父信息。
    const ParentImageInfo* get_parent_info(librados::snap_t in_snap_id) const;
    // 查不到版本时以负一表示无可用父池。
    int64_t get_parent_pool_id(librados::snap_t in_snap_id) const;
    // 查不到版本时返回空父镜像标识。
    std::string get_parent_image_id(librados::snap_t in_snap_id) const;
    // 查不到版本时返回无快照哨兵。
    uint64_t get_parent_snap_id(librados::snap_t in_snap_id) const;
    // 返回未经区域换算的父层共享字节数。
    int get_parent_overlap(librados::snap_t in_snap_id,
                           uint64_t* raw_overlap) const;
    // 把原始共享边界转为区域内偏移，迁移写保留跨版本上界。
    std::pair<uint64_t, io::ImageArea> reduce_parent_overlap(
        uint64_t raw_overlap, bool migration_write) const;
    // 原地裁剪父读区间并返回保留的字节总数。
    uint64_t prune_parent_extents(
        std::vector<std::pair<uint64_t, uint64_t>>& image_extents,
        io::ImageArea area, uint64_t raw_overlap, bool migration_write) const;

    // 向镜像头注册监听，结果由回调接收。
    void register_watch(Context *on_finish);

    // 同步等待已登记管理请求退出。
    void cancel_async_requests();
    // 请求取消并在管理请求列表清空后通知。
    void cancel_async_requests(Context *on_finish);

    // 以全局配置为基础应用镜像元数据覆盖，并刷新分发参数。
    void apply_metadata(const std::map<std::string, bufferlist> &meta,
                        bool thread_safe);

    // 仅创建独占锁管理对象，取得所有权还需另行申请。
    ExclusiveLock<ImageCtx> *create_exclusive_lock();
    // 按版本分配对象映射，尚未加载表项。
    ObjectMap<ImageCtx> *create_object_map(uint64_t snap_id);
    // 分配日志对象，后续由调用方打开。
    Journal<ImageCtx> *create_journal();

    // 返回数据区相对镜像起点的字节偏移。
    uint64_t get_data_offset() const;
    // 更新本地名称，旧格式还需重算头对象名。
    void set_image_name(const std::string &name);

    // 先登记本地变更，再发出头更新通知。
    void notify_update();
    // 由镜像监听者异步报告头更新通知的结果。
    void notify_update(Context *on_finish);

    // 持所有权锁借用当前锁策略。
    exclusive_lock::Policy *get_exclusive_lock_policy() const;
    // 独占所有权锁时接管新策略并释放旧策略。
    void set_exclusive_lock_policy(exclusive_lock::Policy *policy);

    // 持镜像锁借用日志策略。
    journal::Policy *get_journal_policy() const;
    // 在镜像写锁下替换并接管日志策略。
    void set_journal_policy(journal::Policy *policy);

    // 以当前池和读写快照构造新上下文并原子发布。
    void rebuild_data_io_context();
    // 取得共享引用，使本次请求的版本在切换后仍有效。
    IOContext get_data_io_context() const;
    // 复制一份可单独调整的上下文，不影响其他请求。
    IOContext duplicate_data_io_context() const;

    // 返回同一个计时器实例及操作它所需的配套锁。
    static void get_timer_instance(CephContext *cct, SafeTimer **timer,
                                   ceph::mutex **timer_lock);

  // 私有数据上下文按编译环境选择共享指针实现，两种路径都原子发布。
  private:
#ifdef __cpp_lib_atomic_shared_ptr
    std::atomic<std::shared_ptr<neorados::IOContext>> data_io_context;
#else
    std::shared_ptr<neorados::IOContext> data_io_context;
#endif
  };
}

#endif
