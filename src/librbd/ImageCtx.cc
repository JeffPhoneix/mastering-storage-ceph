// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>
#include <boost/assign/list_of.hpp>
#include <stddef.h>

#include "include/neorados/RADOS.hpp"

#include "common/ceph_context.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Cond.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/Timer.h"

#include "librbd/AsioEngine.h"
#include "librbd/AsyncRequest.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/internal.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Journal.h"
#include "librbd/LibrbdAdminSocketHook.h"
#include "librbd/ObjectMap.h"
#include "librbd/Operations.h"
#include "librbd/PluginRegistry.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/exclusive_lock/AutomaticPolicy.h"
#include "librbd/exclusive_lock/StandardPolicy.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/ImageDispatcher.h"
#include "librbd/io/ObjectDispatcher.h"
#include "librbd/io/QosImageDispatch.h"
#include "librbd/io/IoOperations.h"
#include "librbd/io/Utils.h"
#include "librbd/journal/StandardPolicy.h"
#include "librbd/operation/ResizeRequest.h"

#include "osdc/Striper.h"
#include <boost/algorithm/string/predicate.hpp>

#include <shared_mutex> // for std::shared_lock

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ImageCtx: "

using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using librados::snap_t;
using librados::IoCtx;

namespace librbd {

namespace {

// 在同一进程上下文内共享安全计时器和配套互斥锁。
class SafeTimerSingleton : public CommonSafeTimer<ceph::mutex> {
public:
  // 调用者登记或取消事件时使用与计时器相同的锁。
  ceph::mutex lock = ceph::make_mutex("librbd::SafeTimerSingleton::lock");

  // 创建单例时启动计时器，回调使用传入的锁。
  explicit SafeTimerSingleton(CephContext *cct)
      : SafeTimer(cct, lock, true) {
    init();
  }
  // 析构时持锁停止计时器，避免继续调度事件。
  ~SafeTimerSingleton() {
    std::lock_guard locker{lock};
    shutdown();
  }
};

// 复制独立的池操作上下文，后续改变读快照不影响传入者。
librados::IoCtx duplicate_io_ctx(librados::IoCtx& io_ctx) {
  librados::IoCtx dup_io_ctx;
  dup_io_ctx.dup(io_ctx);
  return dup_io_ctx;
}

} // anonymous namespace

  // 只将带此前缀的镜像元数据作为配置候选。
  const string ImageCtx::METADATA_CONF_PREFIX = "conf_";

  // 建立镜像运行环境，实际版本和布局由打开流程补齐。
  ImageCtx::ImageCtx(const string &image_name, const string &image_id,
		     const char *snap, IoCtx& p, bool ro)
    : cct((CephContext*)p.cct()),
      // 配置从进程全局值起步，稍后再叠加镜像元数据。
      config(cct->_conf),
      perfcounter(NULL),
      // 初始按头版本读取，用户指定的快照名尚待解析。
      snap_id(CEPH_NOSNAP),
      snap_exists(true),
      read_only(ro),
      // 单独记录用户只读原因，角色刷新时仍能识别它。
      read_only_flags(ro ? IMAGE_READ_ONLY_FLAG_USER : 0U),
      exclusive_locked(false),
      name(image_name),
      // 先创建异步引擎，再借用它提供的存储接口和工作队列。
      asio_engine(std::make_shared<AsioEngine>(p)),
      rados_api(asio_engine->get_rados_api()),
      // 分开复制数据和元数据上下文，避免数据快照影响镜像头访问。
      data_ctx(duplicate_io_ctx(p)),
      md_ctx(duplicate_io_ctx(p)),
      image_watcher(NULL),
      journal(NULL),
      // 为所有权、镜像视图和时间戳分别建立读写锁。
      owner_lock(ceph::make_shared_mutex(util::unique_lock_name("librbd::ImageCtx::owner_lock", this))),
      image_lock(ceph::make_shared_mutex(util::unique_lock_name("librbd::ImageCtx::image_lock", this))),
      timestamp_lock(ceph::make_shared_mutex(util::unique_lock_name("librbd::ImageCtx::timestamp_lock", this))),
      // 请求登记与同对象复制合并各用独立互斥锁。
      async_ops_lock(ceph::make_mutex(util::unique_lock_name("librbd::ImageCtx::async_ops_lock", this))),
      copyup_list_lock(ceph::make_mutex(util::unique_lock_name("librbd::ImageCtx::copyup_list_lock", this))),
      extra_read_flags(0),
      old_format(false),
      order(0), size(0), features(0),
      format_string(NULL),
      id(image_id),
      // 零条带参数留给布局初始化按对象大小补全。
      stripe_unit(0), stripe_count(0), flags(0),
      readahead(),
      total_bytes_read(0),
      // 状态机串行化生命周期动作，管理操作由独立入口发起。
      state(new ImageState<>(this)),
      operations(new Operations<>(*this)),
      // 独占锁和对象映射需等镜像特性确定后再建立。
      exclusive_lock(nullptr), object_map(nullptr),
      op_work_queue(asio_engine->get_work_queue()),
      plugin_registry(new PluginRegistry<ImageCtx>(this)),
      // 为事件模式的完成队列预分配节点。
      event_socket_completions(32),
      asok_hook(nullptr),
      trace_endpoint("librbd")
  {
    ldout(cct, 10) << this << " " << __func__ << ": "
                   << "image_name=" << image_name << ", "
                   << "image_id=" << image_id << dendl;

    // 可空名称只记录打开目标，不在构造期切换快照。
    if (snap)
      snap_name = snap;

    // 先为初始数据池发布可共享的对象操作上下文。
    rebuild_data_io_context();

    // FIPS zeroization audit 20191117: this memset is not security related.
    memset(&header, 0, sizeof(header));

    // 镜像分发器接收逻辑区间，镜像请求按布局拆分后再走对象分发器。
    io_image_dispatcher = new io::ImageDispatcher<ImageCtx>(this);
    // 后续打开流程按策略向对象分发器注册缓存层。
    io_object_dispatcher = new io::ObjectDispatcher<ImageCtx>(this);

    // 按配置决定手动请求之前是否采用自动独占锁策略。
    if (cct->_conf.get_val<bool>("rbd_auto_exclusive_lock_until_manual_request")) {
      exclusive_lock_policy = new exclusive_lock::AutomaticPolicy(this);
    } else {
      // 未启用该选项时安装标准锁策略。
      exclusive_lock_policy = new exclusive_lock::StandardPolicy(this);
    }
    // 初始日志行为由标准策略决定，日志实例稍后按特性创建。
    journal_policy = new journal::StandardPolicy(this);
  }

  // 按编号打开时复用公共初始化，避免先按名称查找。
  ImageCtx::ImageCtx(const string &image_name, const string &image_id,
		     uint64_t snap_id, IoCtx& p, bool ro)
    : ImageCtx(image_name, image_id, "", p, ro) {
    // 只记录打开目标，当前读版本仍由后续切换流程发布。
    open_snap_id = snap_id;
  }

  // 关闭或打开失败后，回收已脱离异步子系统的镜像上下文。
  ImageCtx::~ImageCtx() {
    ldout(cct, 10) << this << " " << __func__ << dendl;

    // 父链和跨集群连接须先由关闭路径拆除。
    ceph_assert(parent == nullptr);
    ceph_assert(parent_rados == nullptr);
    // 监听者、独占锁、对象映射和日志都应在此之前退出。
    ceph_assert(config_watcher == nullptr);
    ceph_assert(image_watcher == NULL);
    ceph_assert(exclusive_lock == NULL);
    ceph_assert(object_map == NULL);
    ceph_assert(journal == NULL);
    ceph_assert(asok_hook == NULL);

    if (perfcounter) {
      perf_stop();
    }
    // 释放最后一次初始化布局时分配的名称模板。
    delete[] format_string;

    // 等待旧接口元数据上下文先前提交的异步写完成。
    md_ctx.aio_flush();
    // 数据池可能不可用，只对有效的数据上下文执行等待。
    if (data_ctx.is_valid()) {
      data_ctx.aio_flush();
    }

    // 两级分发器停止工作后先释放对象层，再释放镜像层。
    delete io_object_dispatcher;
    delete io_image_dispatcher;

    // 释放本实例接管的策略及管理入口，最后拆除状态机和插件表。
    delete journal_policy;
    delete exclusive_lock_policy;
    delete operations;
    delete state;

    delete plugin_registry;
  }

  // 镜像头定位完成后初始化依赖镜像身份的资源。
  void ImageCtx::init() {
    // 旧格式允许没有镜像编号，两种格式都必须已有头对象名。
    ceph_assert(!header_oid.empty());
    ceph_assert(old_format || !id.empty());

    asok_hook = new LibrbdAdminSocketHook(this);

    string pname = string("librbd-") + id + string("-") +
      md_ctx.get_pool_name() + string("-") + name;
    if (!snap_name.empty()) {
      pname += "-";
      pname += snap_name;
    }

    trace_endpoint.copy_name(pname);
    perf_start(pname);

    // 每次打开只创建一个镜像监听者，向存储端注册另有步骤。
    ceph_assert(image_watcher == NULL);
    image_watcher = new ImageWatcher<>(*this);
  }

  // 释放已停止监听的本地对象，清空指针供析构检查。
  void ImageCtx::shutdown() {
    delete image_watcher;
    image_watcher = nullptr;

    delete asok_hook;
    asok_hook = nullptr;
  }

  // 将对象阶数和条带参数转换成分段、预读和对象命名共用的布局。
  void ImageCtx::init_layout(int64_t pool_id)
  {
    // 任一条带参数缺失时回退到单对象轮转，每个单元占满一个对象。
    if (stripe_unit == 0 || stripe_count == 0) {
      stripe_unit = 1ull << order;
      stripe_count = 1;
    }

    // 按从大到小的字节边界提供预读对齐候选。
    vector<uint64_t> alignments;
    // 一个对象集合覆盖条带计数乘以单对象容量。
    alignments.push_back(stripe_count << order); // object set (in file striping terminology)
    // 一轮条带只在每个对象上各取一个单元。
    alignments.push_back(stripe_unit * stripe_count); // stripe
    alignments.push_back(stripe_unit); // stripe unit
    // 使预读计算与之后的对象切分共用同一组边界。
    readahead.set_alignments(alignments);

    // 重建布局，避免保留旧池或旧条带配置。
    layout = file_layout_t();
    layout.stripe_unit = stripe_unit;
    layout.stripe_count = stripe_count;
    // 对象大小以字节计，池号取自实际数据布局。
    layout.object_size = 1ull << order;
    layout.pool_id = pool_id;  // FIXME: pool id overflow?

    // 重新初始化时先释放上一次生成的格式串。
    delete[] format_string;
    // 此处为编号格式占位符留空间，实际编号在访问对象时填入。
    size_t len = object_prefix.length() + 16;
    format_string = new char[len];
    // 旧格式对象号至少补足十二位十六进制数字。
    if (old_format) {
      snprintf(format_string, len, "%s.%%012llx", object_prefix.c_str());
    } else {
      // 新格式使用十六位编号，保持与已有数据对象同名。
      snprintf(format_string, len, "%s.%%016llx", object_prefix.c_str());
    }

    ldout(cct, 10) << "init_layout stripe_unit " << stripe_unit
		   << " stripe_count " << stripe_count
		   << " object_size " << layout.object_size
		   << " prefix " << object_prefix
		   << " format " << format_string
		   << dendl;
  }

  void ImageCtx::perf_start(string name) {
    auto perf_prio = PerfCountersBuilder::PRIO_DEBUGONLY;
    if (child == nullptr) {
      // ensure top-level IO stats are exported for librbd daemons
      perf_prio = PerfCountersBuilder::PRIO_USEFUL;
    }

    PerfCountersBuilder plb(cct, name, l_librbd_first, l_librbd_last);

    plb.add_u64_counter(l_librbd_rd, "rd", "Reads", "r", perf_prio);
    plb.add_u64_counter(l_librbd_rd_bytes, "rd_bytes", "Data size in reads",
                        "rb", perf_prio, unit_t(UNIT_BYTES));
    plb.add_time_avg(l_librbd_rd_latency, "rd_latency", "Latency of reads",
                     "rl", perf_prio);
    plb.add_u64_counter(l_librbd_wr, "wr", "Writes", "w", perf_prio);
    plb.add_u64_counter(l_librbd_wr_bytes, "wr_bytes", "Written data",
                        "wb", perf_prio, unit_t(UNIT_BYTES));
    plb.add_time_avg(l_librbd_wr_latency, "wr_latency", "Write latency",
                     "wl", perf_prio);
    plb.add_u64_counter(l_librbd_discard, "discard", "Discards");
    plb.add_u64_counter(l_librbd_discard_bytes, "discard_bytes", "Discarded data", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_time_avg(l_librbd_discard_latency, "discard_latency", "Discard latency");
    plb.add_u64_counter(l_librbd_flush, "flush", "Flushes");
    plb.add_time_avg(l_librbd_flush_latency, "flush_latency", "Latency of flushes");
    plb.add_u64_counter(l_librbd_ws, "ws", "WriteSames");
    plb.add_u64_counter(l_librbd_ws_bytes, "ws_bytes", "WriteSame data", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_time_avg(l_librbd_ws_latency, "ws_latency", "WriteSame latency");
    plb.add_u64_counter(l_librbd_cmp, "cmp", "CompareAndWrites");
    plb.add_u64_counter(l_librbd_cmp_bytes, "cmp_bytes", "Data size in cmps", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_time_avg(l_librbd_cmp_latency, "cmp_latency", "Latency of cmps");
    plb.add_u64_counter(l_librbd_snap_create, "snap_create", "Snap creations");
    plb.add_u64_counter(l_librbd_snap_remove, "snap_remove", "Snap removals");
    plb.add_u64_counter(l_librbd_snap_rollback, "snap_rollback", "Snap rollbacks");
    plb.add_u64_counter(l_librbd_snap_rename, "snap_rename", "Snap rename");
    plb.add_u64_counter(l_librbd_notify, "notify", "Updated header notifications");
    plb.add_u64_counter(l_librbd_resize, "resize", "Resizes");
    plb.add_u64_counter(l_librbd_readahead, "readahead", "Read ahead");
    plb.add_u64_counter(l_librbd_readahead_bytes, "readahead_bytes", "Data size in read ahead", NULL, 0, unit_t(UNIT_BYTES));
    plb.add_u64_counter(l_librbd_invalidate_cache, "invalidate_cache", "Cache invalidates");

    plb.add_time(l_librbd_opened_time, "opened_time", "Opened time",
                 "ots", perf_prio);
    plb.add_time(l_librbd_lock_acquired_time, "lock_acquired_time",
                 "Lock acquired time", "lats", perf_prio);

    perfcounter = plb.create_perf_counters();
    cct->get_perfcounters_collection()->add(perfcounter);

    perfcounter->tset(l_librbd_opened_time, ceph_clock_now());
  }

  void ImageCtx::perf_stop() {
    ceph_assert(perfcounter);
    cct->get_perfcounters_collection()->remove(perfcounter);
    delete perfcounter;
  }

  // 按位累积额外读提示，保留此前调用设置的选项。
  void ImageCtx::set_read_flag(unsigned flag) {
    extra_read_flags |= flag;
  }

  // 为指定读版本选择传给底层的副本读取标志。
  int ImageCtx::get_read_flags(snap_t snap_id) {
    int flags = librados::OPERATION_NOFLAG | read_flags;
    // 已配置通用副本策略时直接返回，额外标志和快照配置不再叠加。
    if (flags != 0)
      return flags;

    // 没有通用策略才使用调用方追加的标志。
    flags = librados::OPERATION_NOFLAG | extra_read_flags;
    // 头版本不应用仅针对历史快照的读策略。
    if (snap_id == LIBRADOS_SNAP_HEAD)
      return flags;

    // 快照均衡读取优先于本地化读取，两者只选一种。
    if (config.get_val<bool>("rbd_balance_snap_reads"))
      flags |= librados::OPERATION_BALANCE_READS;
    else if (config.get_val<bool>("rbd_localize_snap_reads"))
      flags |= librados::OPERATION_LOCALIZE_READS;
    return flags;
  }

  // 在同一写锁下安装快照身份并同步两套数据读取接口。
  int ImageCtx::snap_set(uint64_t in_snap_id) {
    // 防止刷新移除表项或读请求观察到只更新一半的快照身份。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    auto it = snap_info.find(in_snap_id);
    // 仅接受已知的实际快照，回到头版本另走取消选择入口。
    if (in_snap_id != CEPH_NOSNAP && it != snap_info.end()) {
      // 编号、命名空间、名称和存在标记都来自本次选中的版本。
      snap_id = in_snap_id;
      snap_namespace = it->second.snap_namespace;
      snap_name = it->second.name;
      snap_exists = true;
      // 无有效数据池时只切换镜像元数据视图。
      if (data_ctx.is_valid()) {
        // 先更新旧接口的读版本，再为新请求发布新版共享上下文。
        data_ctx.snap_set_read(snap_id);
        rebuild_data_io_context();
      }
      return 0;
    }
    // 目标缺失或传入头版本哨兵时保持原视图。
    return -ENOENT;
  }

  // 清除快照选择，使后续读取回到头版本。
  void ImageCtx::snap_unset()
  {
    // 写锁覆盖身份清理和数据上下文替换。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    snap_id = CEPH_NOSNAP;
    snap_namespace = {};
    snap_name = "";
    // 即使此前选中的快照已删除，头版本也不继承其缺失标记。
    snap_exists = true;
    // 仅当数据池有效时重置两套客户端的读取版本。
    if (data_ctx.is_valid()) {
      data_ctx.snap_set_read(snap_id);
      rebuild_data_io_context();
    }
  }

  // 用快照反查索引解析名称，未命中与头版本共用哨兵值。
  snap_t ImageCtx::get_snap_id(const cls::rbd::SnapshotNamespace& in_snap_namespace,
                               const string& in_snap_name) const
  {
    // 由镜像锁防止名称索引在查找期间被重建。
    ceph_assert(ceph_mutex_is_locked(image_lock));
    auto it = snap_ids.find({in_snap_namespace, in_snap_name});
    // 找到时返回索引中的真实编号。
    if (it != snap_ids.end()) {
      return it->second;
    }
    // 未命中以无快照哨兵表示，调用者需结合查找目的区分头版本。
    return CEPH_NOSNAP;
  }

  // 从编号索引借用版本详情。
  const SnapInfo* ImageCtx::get_snap_info(snap_t in_snap_id) const
  {
    // 指针指向表内存储，调用方不能跨越解锁后可能发生的删除。
    ceph_assert(ceph_mutex_is_locked(image_lock));
    map<snap_t, SnapInfo>::const_iterator it =
      snap_info.find(in_snap_id);
    // 仅命中时返回表项地址，缺失以空指针表示。
    if (it != snap_info.end())
      return &it->second;
    return nullptr;
  }

  // 按快照号复制名称，避免将表内字符串引用交出锁外。
  int ImageCtx::get_snap_name(snap_t in_snap_id,
			      string *out_snap_name) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 在调用者持有镜像锁期间取得表项。
    const SnapInfo *info = get_snap_info(in_snap_id);
    // 只在命中时写出名称。
    if (info) {
      *out_snap_name = info->name;
      return 0;
    }
    // 未找到快照时不改动输出参数。
    return -ENOENT;
  }

  // 查询指定快照所属的完整命名空间。
  int ImageCtx::get_snap_namespace(snap_t in_snap_id,
				   cls::rbd::SnapshotNamespace *out_snap_namespace) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 从编号表读取命名空间，保留类型之外的附加信息。
    const SnapInfo *info = get_snap_info(in_snap_id);
    // 仅已有表项可填入输出，缺失时返回不存在。
    if (info) {
      *out_snap_namespace = info->snap_namespace;
      return 0;
    }
    return -ENOENT;
  }

  // 查询历史快照记录的父镜像定位信息。
  int ImageCtx::get_parent_spec(snap_t in_snap_id,
				cls::rbd::ParentImageSpec *out_pspec) const
  {
    // 经快照表查找，不回退到头版本的父关系。
    const SnapInfo *info = get_snap_info(in_snap_id);
    // 成功只说明找到了快照，是否有父镜像还取决于标识内容。
    if (info) {
      *out_pspec = info->parent.spec;
      return 0;
    }
    // 快照已删除时无法提供对应父信息。
    return -ENOENT;
  }

  // 在镜像锁下返回记录的头版本容量，不套用队首缩容边界。
  uint64_t ImageCtx::get_current_size() const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    return size;
  }

  // 将对象阶数还原为单对象字节容量。
  uint64_t ImageCtx::get_object_size() const
  {
    return 1ull << order;
  }

  // 按已初始化的对象名前缀和格式转换对象号。
  string ImageCtx::get_object_name(uint64_t num) const {
    return util::data_object_name(this, num);
  }

  // 返回切换到下一条带对象之前的连续字节数。
  uint64_t ImageCtx::get_stripe_unit() const
  {
    return stripe_unit;
  }

  // 返回一轮条带分布到的对象数。
  uint64_t ImageCtx::get_stripe_count() const
  {
    return stripe_count;
  }

  // 计算填满整组对象所需的字节数，可能包含多轮条带。
  uint64_t ImageCtx::get_stripe_period() const
  {
    return stripe_count * (1ull << order);
  }

  // 读取镜像元数据中缓存的创建时刻。
  utime_t ImageCtx::get_create_timestamp() const
  {
    return create_timestamp;
  }

  // 取得本地访问时间，读取函数自身不加时间戳锁。
  utime_t ImageCtx::get_access_timestamp() const
  {
    return access_timestamp;
  }

  // 取得本地修改时间，调用者负责与并发更新协调。
  utime_t ImageCtx::get_modify_timestamp() const
  {
    return modify_timestamp;
  }

  // 由持写锁的访问路径更新内存时间戳。
  void ImageCtx::set_access_timestamp(utime_t at)
  {
    ceph_assert(ceph_mutex_is_wlocked(timestamp_lock));
    access_timestamp = at;
  }

  // 更新内存中的修改时刻，持久化由外层请求负责。
  void ImageCtx::set_modify_timestamp(utime_t mt)
  {
    // 此处断言检查时间戳锁已持有。
    ceph_assert(ceph_mutex_is_locked(timestamp_lock));
    modify_timestamp = mt;
  }

  // 判断指定快照是否已进入完全受保护状态。
  int ImageCtx::is_snap_protected(snap_t in_snap_id,
				  bool *is_protected) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 锁内查找表项，避免保护状态在读取时被刷新替换。
    const SnapInfo *info = get_snap_info(in_snap_id);
    if (info) {
      // 解除保护中的过渡状态不会命中这个判断。
      *is_protected =
	(info->protection_status == RBD_PROTECTION_STATUS_PROTECTED);
      return 0;
    }
    // 查不到快照与查到未保护快照是不同结果。
    return -ENOENT;
  }

  // 判断快照是否已完全解除保护。
  int ImageCtx::is_snap_unprotected(snap_t in_snap_id,
				    bool *is_unprotected) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 同样以编号定位该版本的保护状态。
    const SnapInfo *info = get_snap_info(in_snap_id);
    if (info) {
      // 必须精确匹配未保护状态，不能简单取受保护判断的反值。
      *is_unprotected =
	(info->protection_status == RBD_PROTECTION_STATUS_UNPROTECTED);
      return 0;
    }
    // 快照不存在时不写布尔输出。
    return -ENOENT;
  }

  // 同步维护快照编号列表、详情和名称反查索引。
  void ImageCtx::add_snap(cls::rbd::SnapshotNamespace in_snap_namespace,
			  string in_snap_name,
			  snap_t id, uint64_t in_size,
			  const ParentImageInfo &parent,
                          uint8_t protection_status, uint64_t flags,
                          utime_t timestamp)
  {
    // 写锁覆盖三个容器，防止读者看到只有编号而没有详情的版本。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    // 按调用方提供的顺序追加编号。
    snaps.push_back(id);
    // 将该版本的容量、继承范围和保护状态固定在同一表项中。
    SnapInfo info(in_snap_name, in_snap_namespace,
		  in_size, parent, protection_status, flags, timestamp);
    // 建立编号到详情和名称到编号的双向查找路径。
    snap_info.insert({id, info});
    snap_ids.insert({{in_snap_namespace, in_snap_name}, id});
  }

  // 在本地移除一个快照的全部索引。
  void ImageCtx::rm_snap(cls::rbd::SnapshotNamespace in_snap_namespace,
			 string in_snap_name,
			 snap_t id)
  {
    // 持写锁阻止查询继续借用即将删除的表项。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    // 从顺序列表清除该编号的全部出现位置。
    snaps.erase(std::remove(snaps.begin(), snaps.end(), id), snaps.end());
    // 同步清理详情和反查入口，避免名称仍指向已删除编号。
    snap_info.erase(id);
    snap_ids.erase({in_snap_namespace, in_snap_name});
  }

  // 计算指定版本当前对请求可见的原始字节范围。
  uint64_t ImageCtx::get_image_size(snap_t in_snap_id) const
  {
    // 用同一把镜像锁读取变更队列和容量，避免跨阶段取值。
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 只有头版本的可见边界会随正在执行的容量变更调整。
    if (in_snap_id == CEPH_NOSNAP) {
      // 仅队首缩容已对外可见时提前按目标大小裁剪请求。
      if (!resize_reqs.empty() &&
          resize_reqs.front()->shrinking()) {
        return resize_reqs.front()->get_image_size();
      }
      // 尚未进入可见缩容阶段或正在扩容时仍使用记录值。
      return size;
    }

    // 历史快照固定使用创建时记录的容量。
    const SnapInfo *info = get_snap_info(in_snap_id);
    if (info) {
      return info->size;
    }
    // 查不到版本时返回零，调用者无法仅靠长度区分空镜像。
    return 0;
  }

  // 把当前版本原始长度拆分为加密头区和数据区。
  uint64_t ImageCtx::get_area_size(io::ImageArea area) const {
    // image areas are defined only for the "opened at" snap_id
    // (i.e. where encryption may be loaded)
    // 使用当前已打开版本，其他快照未必加载相同加密格式。
    uint64_t raw_size = get_image_size(snap_id);
    // 空镜像或失效版本没有可访问区域。
    if (raw_size == 0) {
      return 0;
    }

    // 把原始末端转换为数据区坐标，结果不能超过原始容量。
    auto size = io::util::raw_to_area_offset(*this, raw_size);
    ceph_assert(size.first <= raw_size && size.second == io::ImageArea::DATA);

    switch (area) {
    case io::ImageArea::DATA:
      // 数据区从自身的零偏移开始，末端偏移即其字节数。
      return size.first;
    case io::ImageArea::CRYPTO_HEADER:
      // CRYPTO_HEADER area ends where DATA area begins
      // 原始容量减去数据长度即为头部占用。
      return raw_size - size.first;
    default:
      // 只接受数据和加密头两种区域。
      ceph_abort();
    }
  }

  // 计算指定版本布局覆盖的对象数，供位图等按对象分配空间。
  uint64_t ImageCtx::get_object_count(snap_t in_snap_id) const {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 使用可见容量，让已生效的缩容参与对象数量计算。
    uint64_t image_size = get_image_size(in_snap_id);
    // 条带化镜像按布局换算，末尾未填满的对象也可能占一个编号。
    return Striper::get_num_objects(layout, image_size);
  }

  // 为未持锁调用者提供镜像特性查询。
  bool ImageCtx::test_features(uint64_t features) const
  {
    // 共享锁使检查期间刷新无法替换特性位集。
    std::shared_lock l{image_lock};
    return test_features(features, image_lock);
  }

  // 在已有镜像锁下检查所需的全部镜像特性。
  bool ImageCtx::test_features(uint64_t in_features,
                               const ceph::shared_mutex &in_image_lock) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 要求掩码中每一位都出现，传入零也会匹配。
    return ((features & in_features) == in_features);
  }

  // 在共享锁下读取独立的操作特性位集。
  bool ImageCtx::test_op_features(uint64_t in_op_features) const
  {
    // 取锁后转给不重复加锁的重载。
    std::shared_lock l{image_lock};
    return test_op_features(in_op_features, image_lock);
  }

  // 校验管理操作所需的全部附加特性。
  bool ImageCtx::test_op_features(uint64_t in_op_features,
                                  const ceph::shared_mutex &in_image_lock) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 按位比较操作特性，不能用镜像基础特性代替。
    return ((op_features & in_op_features) == in_op_features);
  }

  // 持锁取得指定版本独有的状态位。
  int ImageCtx::get_flags(librados::snap_t _snap_id, uint64_t *_flags) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 头版本直接从镜像字段读取。
    if (_snap_id == CEPH_NOSNAP) {
      *_flags = flags;
      return 0;
    }
    // 历史版本使用自身表项，不能借用当前头版本的有效性标志。
    const SnapInfo *info = get_snap_info(_snap_id);
    if (info) {
      *_flags = info->flags;
      return 0;
    }
    // 版本缺失时返回错误，避免把查找失败当成标志全清。
    return -ENOENT;
  }

  // 为外层未加锁的路径提供版本标志查询。
  int ImageCtx::test_flags(librados::snap_t in_snap_id,
                           uint64_t flags, bool *flags_set) const
  {
    // 共享锁覆盖版本定位与掩码判断。
    std::shared_lock l{image_lock};
    return test_flags(in_snap_id, flags, image_lock, flags_set);
  }

  // 在现有镜像锁内区分版本查找失败和标志不匹配。
  int ImageCtx::test_flags(librados::snap_t in_snap_id,
                           uint64_t flags,
                           const ceph::shared_mutex &in_image_lock,
                           bool *flags_set) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    uint64_t snap_flags;
    // 先按版本取得实际标志，失败时不写输出值。
    int r = get_flags(in_snap_id, &snap_flags);
    if (r < 0) {
      return r;
    }
    // 仅所有指定标志同时存在才输出真。
    *flags_set = ((snap_flags & flags) == flags);
    return 0;
  }

  // 在本地设置或清除指定版本的状态位。
  int ImageCtx::update_flags(snap_t in_snap_id, uint64_t flag, bool enabled)
  {
    // 写锁覆盖选取字段和读改写，避免丢失并发设置的其他位。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    uint64_t *_flags;
    // 头版本使用独立字段，快照则定位表内的可写字段。
    if (in_snap_id == CEPH_NOSNAP) {
      _flags = &flags;
    } else {
      map<snap_t, SnapInfo>::iterator it = snap_info.find(in_snap_id);
      // 不为不存在的快照隐式创建空表项。
      if (it == snap_info.end()) {
        return -ENOENT;
      }
      _flags = &it->second.flags;
    }

    // 启用时并入目标位，禁用时只清除这些位。
    if (enabled) {
      (*_flags) |= flag;
    } else {
      (*_flags) &= ~flag;
    }
    return 0;
  }

  // 获取指定版本的父链记录，返回值借用镜像锁下的内部存储。
  const ParentImageInfo* ImageCtx::get_parent_info(snap_t in_snap_id) const
  {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 头版本直接引用当前父关系，允许其重叠长度为零。
    if (in_snap_id == CEPH_NOSNAP)
      return &parent_md;
    // 快照使用自己的父记录，查找失败以空指针表示。
    const SnapInfo *info = get_snap_info(in_snap_id);
    if (info)
      return &info->parent;
    return NULL;
  }

  // 从对应父关系读取池编号，缺少版本记录时返回负一。
  int64_t ImageCtx::get_parent_pool_id(snap_t in_snap_id) const
  {
    const auto info = get_parent_info(in_snap_id);
    if (info)
      return info->spec.pool_id;
    return -1;
  }

  // 返回该版本继承的父镜像标识，缺失时返回空串。
  string ImageCtx::get_parent_image_id(snap_t in_snap_id) const
  {
    const auto info = get_parent_info(in_snap_id);
    if (info)
      return info->spec.image_id;
    return "";
  }

  // 查询父端快照号，缺失记录以无快照哨兵表示。
  uint64_t ImageCtx::get_parent_snap_id(snap_t in_snap_id) const
  {
    const auto info = get_parent_info(in_snap_id);
    if (info)
      return info->spec.snap_id;
    return CEPH_NOSNAP;
  }

  // 读取原始镜像坐标中的父层重叠字节数。
  int ImageCtx::get_parent_overlap(snap_t in_snap_id,
                                   uint64_t* raw_overlap) const {
    const auto info = get_parent_info(in_snap_id);
    // 存在版本记录时零长度也是有效查询结果。
    if (info) {
      *raw_overlap = info->overlap;
      return 0;
    }
    // 没有对应版本记录才返回不存在。
    return -ENOENT;
  }

  // 把原始继承边界换算成区域内的有效末端。
  std::pair<uint64_t, io::ImageArea> ImageCtx::reduce_parent_overlap(
      uint64_t raw_overlap, bool migration_write) const {
    // 调用者稳定子镜像的父指针和当前加密布局。
    ceph_assert(ceph_mutex_is_locked(image_lock));
    // 迁移写使用跨快照构造的最大重叠，仅转换坐标而不按当前父版本缩小。
    if (migration_write) {
      // don't reduce migration write overlap -- it may be larger as
      // it's the largest overlap across snapshots by construction
      return io::util::raw_to_area_offset(*this, raw_overlap);
    }
    // 普通读取无共享字节或没有打开父层时从原始零位置计算边界。
    if (raw_overlap == 0 || parent == nullptr) {
      // image opened with OPEN_FLAG_SKIP_OPEN_PARENT -> no overlap
      return io::util::raw_to_area_offset(*this, 0);
    }
    // DATA area in the parent may be smaller than the part of DATA
    // area in the clone that is still within the overlap (e.g. for
    // LUKS2-encrypted parent + LUKS1-encrypted clone, due to LUKS2
    // header usually being bigger than LUKS1 header)
    // 先按子镜像布局判断共享末端落在哪个区域。
    auto overlap = io::util::raw_to_area_offset(*this, raw_overlap);
    // 持子镜像锁再取父镜像读锁，稳定父版本可用区域大小。
    std::shared_lock parent_image_locker(parent->image_lock);
    // 父子加密头长度可能不同，同一区域的有效终点取较小者。
    overlap.first = std::min(overlap.first,
                             parent->get_area_size(overlap.second));
    return overlap;
  }

  // 就地保留可从父层读取的区间，返回剩余字节总量。
  uint64_t ImageCtx::prune_parent_extents(io::Extents& image_extents,
                                          io::ImageArea area,
                                          uint64_t raw_overlap,
                                          bool migration_write) const {
    // 裁剪过程中必须保持当前镜像视图和父关系稳定。
    ceph_assert(ceph_mutex_is_locked(image_lock));
    ldout(cct, 10) << __func__ << ": image_extents=" << image_extents
                   << " area=" << area << " raw_overlap=" << raw_overlap
                   << " migration_write=" << migration_write << dendl;
    // 原始重叠为零时立即清空所有候选区间。
    if (raw_overlap == 0) {
      image_extents.clear();
      return 0;
    }

    // 将原始共享边界转为带区域标识的偏移后才可比较。
    auto overlap = reduce_parent_overlap(raw_overlap, migration_write);
    // 请求与边界同区时截断跨界段并移除界外段。
    if (area == overlap.second) {
      io::util::prune_extents(image_extents, overlap.first);
    } else if (area == io::ImageArea::DATA &&
               overlap.second == io::ImageArea::CRYPTO_HEADER) {
      // all extents completely beyond the overlap
      // 共享末端尚在加密头内，数据区没有任何可继承字节。
      image_extents.clear();
    } else {
      // all extents completely within the overlap
      // 请求位于头区而共享末端已进入数据区，全部候选段均可保留。
      ceph_assert(area == io::ImageArea::CRYPTO_HEADER &&
                  overlap.second == io::ImageArea::DATA);
    }

    uint64_t overlap_bytes = 0;
    // 累加裁剪后的各段长度，区间之间的空隙不计入返回值。
    for (auto [_, len] : image_extents) {
      overlap_bytes += len;
    }
    ldout(cct, 10) << __func__ << ": overlap=" << overlap.first
                   << "/" << overlap.second
                   << " got overlap_bytes=" << overlap_bytes
                   << " at " << image_extents << dendl;
    return overlap_bytes;
  }

  // 使用初始化阶段建立的监听者异步注册镜像头监听。
  void ImageCtx::register_watch(Context *on_finish) {
    ceph_assert(image_watcher != NULL);
    image_watcher->register_watch(on_finish);
  }

  // 等待取消流程结束，调用线程在请求列表锁外阻塞。
  void ImageCtx::cancel_async_requests() {
    C_SaferCond ctx;
    cancel_async_requests(&ctx);
    ctx.wait();
  }

  // 向已登记的管理请求发出协作式取消，并等待列表排空。
  void ImageCtx::cancel_async_requests(Context *on_finish) {
    {
      // 登记、移除和安装等待者共用同一把锁，避免错过最后一次退出。
      std::lock_guard async_ops_locker{async_ops_lock};
      // 只有列表非空时才需要把完成权交给请求退出路径。
      if (!async_requests.empty()) {
        ldout(cct, 10) << "canceling async requests: count="
                       << async_requests.size() << dendl;
        // 逐项设置取消标记，在途子操作仍可正常回调。
        for (auto req : async_requests) {
          ldout(cct, 10) << "canceling async request: " << req << dendl;
          req->cancel();
        }
        // 最后一个 AsyncRequest 移出列表时取走并唤醒全部等待者。
        async_requests_waiters.push_back(on_finish);
        return;
      }
    }

    // 空列表没有后续移除事件，解锁后立即完成。
    on_finish->complete(0);
  }

  // 重建镜像级配置并把常用选项传到读写路径和限流层。
  void ImageCtx::apply_metadata(const std::map<std::string, bufferlist> &meta,
                                bool thread_safe) {
    ldout(cct, 20) << __func__ << dendl;

    // 此实现始终取镜像写锁重置配置和覆盖键，未按 thread_safe 分支。
    std::unique_lock image_locker(image_lock);

    // reset settings back to global defaults
    // 清除旧覆盖后重新复制全局值，让已删除的镜像配置恢复默认来源。
    config_overrides.clear();
    config.set_config_values(cct->_conf.get_config_values());

    // extract config overrides
    // 遍历镜像元数据，只从配置前缀对应的条目提取选项。
    for (auto meta_pair : meta) {
      // 普通元数据不参与配置解析。
      if (!boost::starts_with(meta_pair.first, METADATA_CONF_PREFIX)) {
        continue;
      }

      // 去掉元数据前缀后还需限制为镜像子系统的选项。
      std::string key = meta_pair.first.substr(METADATA_CONF_PREFIX.size());
      if (!boost::starts_with(key, "rbd_")) {
        // ignore non-RBD configuration keys
        // TODO use option schema to determine applicable subsystem
        ldout(cct, 0) << __func__ << ": ignoring config " << key << dendl;
        continue;
      }

      // 未登记的选项不交给配置解析器。
      if (config.find_option(key) != nullptr) {
        // 按缓冲区的实际字节长度构造值，避免依赖结尾字符。
        std::string val(meta_pair.second.c_str(), meta_pair.second.length());
        // 由配置系统解析并校验选项，单项失败不终止其余更新。
        int r = config.set_val(key, val);
        if (r >= 0) {
          ldout(cct, 20) << __func__ << ": " << key << "=" << val << dendl;
          // 只记录成功应用的键，失败项不进入覆盖集合。
          config_overrides.insert(key);
        } else {
          lderr(cct) << __func__ << ": failed to set config " << key << " "
                     << "with value " << val << ": " << cpp_strerror(r)
                     << dendl;
        }
      }
    }

    // 先释放写锁，后续特性查询会自行取得镜像读锁。
    image_locker.unlock();

#define ASSIGN_OPTION(param, type)              \
    param = config.get_val<type>("rbd_"#param)

    // 先读取丢弃策略，稍后结合脏缓存特性决定实际对齐粒度。
    bool skip_partial_discard = true;
    // 缓存异步派发方式，避免每次请求重新解析配置。
    ASSIGN_OPTION(non_blocking_aio, bool);
    // 这里只记录缓存开关，具体对象缓存由打开流程按策略安装。
    ASSIGN_OPTION(cache, bool);
    // 对象读取按单段长度与此阈值比较以选择稀疏读。
    ASSIGN_OPTION(sparse_read_threshold_bytes, Option::size_t);
    // 决定克隆读回退到父层后能否触发复制。
    ASSIGN_OPTION(clone_copy_on_read, bool);
    // 保存写入时是否发送对象分配提示。
    ASSIGN_OPTION(enable_alloc_hint, bool);
    // 复制回放和时间戳更新分别使用各自的秒级配置。
    ASSIGN_OPTION(mirroring_replay_delay, uint64_t);
    ASSIGN_OPTION(mtime_update_interval, uint64_t);
    ASSIGN_OPTION(atime_update_interval, uint64_t);
    // 丢弃请求是否跳过部分区间与对齐字节数分开配置。
    ASSIGN_OPTION(skip_partial_discard, bool);
    ASSIGN_OPTION(discard_granularity_bytes, uint64_t);
    ASSIGN_OPTION(blkin_trace_all, bool);

    // 预读依赖对象缓存，只有直写和回写策略在这里读取预读参数。
    auto cache_policy = config.get_val<std::string>("rbd_cache_policy");
    if (cache_policy == "writethrough" || cache_policy == "writeback") {
      // 分别限制单次预读长度和累计读取后的停用时机。
      ASSIGN_OPTION(readahead_max_bytes, Option::size_t);
      ASSIGN_OPTION(readahead_disable_after_bytes, Option::size_t);
    }

#undef ASSIGN_OPTION

    // 零阈值改用单个对象容量，避免所有短读都进入稀疏路径。
    if (sparse_read_threshold_bytes == 0) {
      sparse_read_threshold_bytes = get_object_size();
    }

    // 从镜像特性检查脏缓存，与配置中的缓存开关分别判断。
    bool dirty_cache = test_features(RBD_FEATURE_DIRTY_CACHE);
    // 需要保留部分丢弃或存在脏缓存时取消粒度限制。
    if (!skip_partial_discard || dirty_cache) {
      discard_granularity_bytes = 0;
    }

    // 先清除旧提示，避免策略变化后同时保留相反的压缩建议。
    alloc_hint_flags = 0;
    auto compression_hint = config.get_val<std::string>("rbd_compression_hint");
    // 明确指定可压缩时才设置对应分配位。
    if (compression_hint == "compressible") {
      alloc_hint_flags |= librados::ALLOC_HINT_FLAG_COMPRESSIBLE;
    } else if (compression_hint == "incompressible") {
      // 明确不可压缩时设置相反提示，其他值保持无提示。
      alloc_hint_flags |= librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE;
    }

    // 通过元数据池所在集群查询最低兼容的存储端版本。
    librados::Rados rados(md_ctx);
    int8_t require_osd_release;
    int r = rados.get_min_compatible_osd(&require_osd_release);
    // 仅查询成功且版本达到要求时重算副本策略，否则保留原值。
    if (r == 0 && require_osd_release >= CEPH_RELEASE_OCTOPUS) {
      // 清除上次策略，未指定均衡或本地化时允许快照读回退到额外提示。
      read_flags = 0;
      auto read_policy = config.get_val<std::string>("rbd_read_from_replica_policy");
      // 均衡模式允许将读请求分散到副本。
      if (read_policy == "balance") {
        read_flags |= librados::OPERATION_BALANCE_READS;
      } else if (read_policy == "localize") {
        // 本地化模式提示优先选择较近的副本。
        read_flags |= librados::OPERATION_LOCALIZE_READS;
      }
    }

    // 先更新镜像分发层的最小限流调度间隔。
    io_image_dispatcher->apply_qos_schedule_tick_min(
      config.get_val<uint64_t>("rbd_qos_schedule_tick_min"));

    // 读写合计按每秒操作数设置上限、突发额度和突发秒数。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_IOPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_iops_limit"),
      config.get_val<uint64_t>("rbd_qos_iops_burst"),
      config.get_val<uint64_t>("rbd_qos_iops_burst_seconds"));
    // 总带宽另按每秒字节数限制，大请求与小请求消耗不同。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_BPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_bps_limit"),
      config.get_val<uint64_t>("rbd_qos_bps_burst"),
      config.get_val<uint64_t>("rbd_qos_bps_burst_seconds"));
    // 读取操作次数还受单独的读侧额度约束。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_READ_IOPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_read_iops_limit"),
      config.get_val<uint64_t>("rbd_qos_read_iops_burst"),
      config.get_val<uint64_t>("rbd_qos_read_iops_burst_seconds"));
    // 写入操作次数使用独立的写侧上限和突发参数。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_WRITE_IOPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_write_iops_limit"),
      config.get_val<uint64_t>("rbd_qos_write_iops_burst"),
      config.get_val<uint64_t>("rbd_qos_write_iops_burst_seconds"));
    // 为读取流量设置每秒字节预算及突发窗口。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_READ_BPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_read_bps_limit"),
      config.get_val<uint64_t>("rbd_qos_read_bps_burst"),
      config.get_val<uint64_t>("rbd_qos_read_bps_burst_seconds"));
    // 为写入流量设置每秒字节预算及突发窗口。
    io_image_dispatcher->apply_qos_limit(
      io::IMAGE_DISPATCH_FLAG_QOS_WRITE_BPS_THROTTLE,
      config.get_val<uint64_t>("rbd_qos_write_bps_limit"),
      config.get_val<uint64_t>("rbd_qos_write_bps_burst"),
      config.get_val<uint64_t>("rbd_qos_write_bps_burst_seconds"));
    // 将排除列表解析为操作掩码，交给镜像分发器决定哪些操作免限流。
    io_image_dispatcher->apply_qos_exclude_ops(
      librbd::io::rbd_io_operations_from_string(
        config.get_val<std::string>("rbd_qos_exclude_ops"), nullptr));

    // 此处只会关闭零拷贝写，配置改回时不会撤销已有禁用状态。
    if (!disable_zero_copy &&
        config.get_val<bool>("rbd_disable_zero_copy_writes")) {
      ldout(cct, 5) << this << ": disabling zero-copy writes" << dendl;
      disable_zero_copy = true;
    }
  }

  // 分配与本镜像关联的锁管理器，构造本身不表示已经持锁。
  ExclusiveLock<ImageCtx> *ImageCtx::create_exclusive_lock() {
    return new ExclusiveLock<ImageCtx>(*this);
  }

  // 为指定版本创建独立映射实例，内容由后续打开请求加载。
  ObjectMap<ImageCtx> *ImageCtx::create_object_map(uint64_t snap_id) {
    return new ObjectMap<ImageCtx>(*this, snap_id);
  }

  // 创建日志管理器，打开和启动记录由上层协调。
  Journal<ImageCtx> *ImageCtx::create_journal() {
    return new Journal<ImageCtx>(*this);
  }

  // 查询用户数据区相对原始镜像起点的字节偏移。
  uint64_t ImageCtx::get_data_offset() const {
    // 已加载加密格式时由加密实现给出头部占用长度。
    if (encryption_format != nullptr) {
      return encryption_format->get_crypto()->get_data_offset();
    }
    // 没有加密格式时数据从镜像起点开始。
    return 0;
  }

  // 重命名完成后更新后续操作使用的本地身份。
  void ImageCtx::set_image_name(const std::string &image_name) {
    // update the name so rename can be invoked repeatedly
    // 按所有权锁再镜像写锁的顺序同时保护名称和头对象定位。
    std::shared_lock owner_locker{owner_lock};
    std::unique_lock image_locker{image_lock};
    name = image_name;
    // 旧格式头对象依赖名称，新格式仍沿用稳定编号定位。
    if (old_format) {
      header_oid = util::old_header_name(image_name);
    }
  }

  // 先令本地元数据需要复查，再向镜像头发送变更通知。
  void ImageCtx::notify_update() {
    // 推进本地刷新序号，后续分发可据此判断是否等待刷新。
    state->handle_update_notification();
    // 通过元数据池和头对象名通知其他监听者。
    ImageWatcher<>::notify_header_update(md_ctx, header_oid);
  }

  // 带完成回调的变更通知同样先记录本地变化。
  void ImageCtx::notify_update(Context *on_finish) {
    state->handle_update_notification();
    // 将外部完成通知交给镜像监听者，区别于本地序号递增。
    image_watcher->notify_header_update(on_finish);
  }

  // 在所有权锁下借用独占锁策略，禁止与策略替换交错。
  exclusive_lock::Policy *ImageCtx::get_exclusive_lock_policy() const {
    ceph_assert(ceph_mutex_is_locked(owner_lock));
    ceph_assert(exclusive_lock_policy != nullptr);
    return exclusive_lock_policy;
  }

  // 接管调用者提供的非空锁策略。
  void ImageCtx::set_exclusive_lock_policy(exclusive_lock::Policy *policy) {
    // 持写锁排除仍在读取旧策略的持锁线程。
    ceph_assert(ceph_mutex_is_wlocked(owner_lock));
    ceph_assert(policy != nullptr);
    // 删除旧策略后由镜像上下文负责新指针的生命周期。
    delete exclusive_lock_policy;
    exclusive_lock_policy = policy;
  }

  // 在镜像锁下借用当前日志策略。
  journal::Policy *ImageCtx::get_journal_policy() const {
    ceph_assert(ceph_mutex_is_locked(image_lock));
    ceph_assert(journal_policy != nullptr);
    return journal_policy;
  }

  // 替换日志策略并回收原策略对象。
  void ImageCtx::set_journal_policy(journal::Policy *policy) {
    // 镜像写锁阻止其他路径继续取得即将删除的策略。
    ceph_assert(ceph_mutex_is_wlocked(image_lock));
    ceph_assert(policy != nullptr);
    delete journal_policy;
    journal_policy = policy;
  }

  // 先完整构造新版数据上下文，再一次性发布给后续请求。
  void ImageCtx::rebuild_data_io_context() {
    // 从数据池复制池号和命名空间，元数据池可能与它不同。
    auto ctx = std::make_shared<neorados::IOContext>(
      data_ctx.get_id(), data_ctx.get_namespace());
    // 只有历史视图需要显式设置读快照，新对象默认读取头版本。
    if (snap_id != CEPH_NOSNAP) {
      ctx->set_read_snap(snap_id);
    }
    // 有快照时把写序号和完整编号列表一起复制，供写入维护历史版本。
    if (!snapc.snaps.empty()) {
      ctx->set_write_snap_context(
        {{snapc.seq, {snapc.snaps.begin(), snapc.snaps.end()}}});
    }
    // 保留旧客户端在池满时仍尝试操作的设置。
    if (data_ctx.get_pool_full_try()) {
      ctx->set_full_try(true);
    }

    // 原子替换共享指针，已经持有旧引用的请求继续使用原版本。
    // atomically reset the data IOContext to new version
#ifdef __cpp_lib_atomic_shared_ptr
    data_io_context.store(ctx);
#else
    atomic_store(&data_io_context, ctx);
#endif
  }

  // 普通读在接口层取得共享引用，写在分段后派发对象前才取，以使用取得独占锁后的写快照序列。
  IOContext ImageCtx::get_data_io_context() const {
#ifdef __cpp_lib_atomic_shared_ptr
    return data_io_context.load();
#else
    return atomic_load(&data_io_context);
#endif
  }

  // 为需要单独改动读取参数的调用者复制数据上下文。
  IOContext ImageCtx::duplicate_data_io_context() const {
    // 先固定一个已发布版本，再复制其内容，避免改动共享实例。
    auto ctx = get_data_io_context();
    return std::make_shared<neorados::IOContext>(*ctx);
  }

  // 返回进程上下文内共享的计时器及其配套互斥锁。
  void ImageCtx::get_timer_instance(CephContext *cct, SafeTimer **timer,
                                    ceph::mutex **timer_lock) {
    // 按固定名称查找，首次使用时创建并启动计时器。
    auto safe_timer_singleton =
      &cct->lookup_or_create_singleton_object<SafeTimerSingleton>(
	"librbd::journal::safe_timer", false, cct);
    // 成对返回实例和锁，调用方使用同一保护域安排事件。
    *timer = safe_timer_singleton;
    *timer_lock = &safe_timer_singleton->lock;
  }
}
