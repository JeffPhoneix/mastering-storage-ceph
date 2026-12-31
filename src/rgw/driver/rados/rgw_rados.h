// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <iostream>
#include <functional>
#include <type_traits>
#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "include/rados/librados.hpp"
#include "include/Context.h"
#include "include/random.h"
#include "common/RefCountedObj.h"
#include "common/ceph_time.h"
#include "common/Timer.h"
#include "common/async/context_pool.h"
#include "rgw_common.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/version/cls_version_types.h"
#include "cls/log/cls_log_types.h"
#include "cls/timeindex/cls_timeindex_types.h"
#include "cls/otp/cls_otp_types.h"
#include "rgw_quota.h"
#include "rgw_log.h"
#include "rgw_metadata.h"
#include "rgw_meta_sync_status.h"
#include "rgw_period_puller.h"
#include "rgw_obj_manifest.h"
#include "rgw_sync_module.h"
#include "rgw_trim_bilog.h"
#include "rgw_bilog.h"
#include "rgw_service.h"
#include "rgw_sal_store.h"
#include "rgw_aio.h"
#include "rgw_d3n_cacherequest.h"

#include "services/svc_bi_rados.h"
#include "services/svc_zone.h"
#include "common/Throttle.h"
#include "common/ceph_mutex.h"
#include "rgw_cache.h"
#include "rgw_sal_fwd.h"
#include "rgw_pubsub.h"
#include "rgw_tools.h"
#include "rgw_restore.h"

// 数据缓存和云分层恢复分别在读结果交付与恢复对象时接入。
struct D3nDataCache;
struct RGWLCCloudTierCtx;

class RGWWatcher;
class ACLOwner;
// 后端协调旧尾段回收、变更通知和对象到期等后台工作。
class RGWGC;
class RGWMetaNotifier;
class RGWDataNotifier;
class RGWLC;
class RGWObjectExpirer;
// 元数据同步和按来源区域划分的数据同步使用不同的执行线程。
class RGWMetaSyncProcessorThread;
class RGWDataSyncProcessorThread;
class RGWSyncLogTrimThread;
class RGWSyncTraceManager;
struct RGWZoneGroup;
struct RGWZoneParams;
// 索引布局变更的执行者和等待方各自维护状态。
class RGWReshard;
class RGWReshardWait;
namespace rgw { class SiteConfig; }

// 分段读取回调通过该上下文归并乱序完成的数据。
struct get_obj_data;

// 头对象写路径按创建位决定是否重置，原子创建时再根据旧状态决定是否要求独占。
/* flags for put_obj_meta() */
#define PUT_OBJ_CREATE      0x01
#define PUT_OBJ_EXCL        0x02
#define PUT_OBJ_CREATE_EXCL (PUT_OBJ_CREATE | PUT_OBJ_EXCL)

// 无版本号的名字通过逻辑头属性指向当前实例，正文由实例自身的布局定位。
struct RGWOLHInfo {
  // 保存完整目标键，跟随逻辑头时据此重新取得实例状态。
  rgw_obj target;
  // 指向删除标记时普通读取返回不存在，历史版本仍可单独寻址。
  bool removed;

  // 新建记录默认按可读目标解释。
  RGWOLHInfo() : removed(false) {}

  // 按第一版格式把目标和删除语义写入同一属性。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(target, bl);
    encode(removed, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复目标，调用方负责把解码异常转换为读错误。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(target, bl);
     decode(removed, bl);
     DECODE_FINISH(bl);
  }
  static std::list<RGWOLHInfo> generate_test_instances();
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(RGWOLHInfo)

// 每个在途的逻辑头修改用独立操作标签命名待决属性。
struct RGWOLHPendingInfo {
  // 操作标签按秒级时间前缀排序，属性值保存用于判断超时的完整墙钟时间。
  ceph::real_time time;

  // 具体时间由登记待决操作的一方填写。
  RGWOLHPendingInfo() {}

  // 第一版属性值只保存时间，操作标签已在属性名中。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  // 清理前从属性值取回时间，与待决超时配置比较。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(time, bl);
     DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  static std::list<RGWOLHPendingInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWOLHPendingInfo)

// 上层按用户和桶分组，这一层再按用量记录的时间归并。
struct RGWUsageBatch {
  // 用量日志调用方传入按小时取整的时间，同一时间键下累加多次请求。
  std::map<ceph::real_time, rgw_usage_log_entry> m;

  // 向调用方报告批次是否新增一项，供其判断何时刷出。
  void insert(ceph::real_time& t, rgw_usage_log_entry& entry, bool *account) {
    // 下标访问会隐式插入，必须先检查时间键。
    bool exists = m.find(t) != m.end();
    // 已有时间键不再增加批次条目计数。
    *account = !exists;
    // 即使没有新建条目，本次请求的流量仍要计入。
    m[t].aggregate(entry);
  }
};

// 描述从源对象复制到目标对象的一段字节区间。
struct RGWCloneRangeInfo {
  // 源键包含版本信息，目标由发起复制的一方指定。
  rgw_obj src;
  // 从源对象的这个字节位置开始取数。
  off_t src_ofs;
  // 把区间起点映射到目标的这个字节位置。
  off_t dst_ofs;
  // 区间长度以字节计，与两端偏移独立。
  uint64_t len;
};

// 远端拉取拿到源属性后，先让过滤器决定目标归属和尾段放置。
class RGWFetchObjFilter {
public:
  // 允许通过过滤器基类销毁具体策略。
  virtual ~RGWFetchObjFilter() {}

  // 负值中止拉取，成功时调用方会解引用返回的放置规则并选择压缩方式。
  virtual int filter(CephContext *cct,
                     const rgw_obj_key& source_key,
                     const RGWBucketInfo& dest_bucket_info,
                     std::optional<rgw_placement_rule> dest_placement_rule,
                     const std::map<std::string, bufferlist>& obj_attrs,
                     std::optional<rgw_user> *poverride_owner,
                     const rgw_placement_rule **prule) = 0;
};

// 默认策略沿用所有者，只为目标选择放置规则。
class RGWFetchObjFilter_Default : public RGWFetchObjFilter {
protected:
  // 需要继承桶配置时在过滤器中保存合成规则，供返回后取用。
  rgw_placement_rule dest_rule;
public:
  // 构造时还未取得远端对象的存储类别。
  RGWFetchObjFilter_Default() {}

  // 显式规则优先，否则继承桶规则并按源属性覆盖存储类别，返回的指针不会转移所有权。
  int filter(CephContext *cct,
             const rgw_obj_key& source_key,
             const RGWBucketInfo& dest_bucket_info,
             std::optional<rgw_placement_rule> dest_placement_rule,
             const std::map<std::string, bufferlist>& obj_attrs,
             std::optional<rgw_user> *poverride_owner,
             const rgw_placement_rule **prule) override;
};

// 把同一次头对象读取的属性和布局缓存在一起，避免混用不同版本。
struct RGWObjStateManifest {
  // 即使查无对象也可缓存查询结果和原子读写标志。
  RGWObjState state;
  // 未提供清单时不能据此推断对象不存在。
  std::optional<RGWObjManifest> manifest;
};

// 请求内按对象键复用状态，多个操作可借用同一条目。
class RGWObjectCtx {
  // 借用创建上下文的存储驱动。
  rgw::sal::Driver* driver;
  // 查表持共享锁，未命中后换独占锁按键取值，标志更新和失效也持独占锁。
  ceph::shared_mutex lock = ceph::make_shared_mutex("RGWObjectCtx");

  // 返回条目指针时已解锁，调用方不能跨同键擦除继续解引用。
  std::map<rgw_obj, RGWObjStateManifest> objs_state;
public:
  // 先绑定驱动，首次访问对象时才建立条目。
  explicit RGWObjectCtx(rgw::sal::Driver* _driver) : driver(_driver) {}

  // 取回原驱动，不转移其所有权。
  rgw::sal::Driver* get_driver() {
    return driver;
  }

  // 未命中时建立空状态，取到指针并不表示已经查过磁盘。
  RGWObjStateManifest *get_state(const rgw_obj& obj);

  // 标记头数据经过压缩，写入时据此设置提示。
  void set_compressed(const rgw_obj& obj);
  // 按键开启或关闭后续操作的原子条件检查。
  void set_atomic(const rgw_obj& obj, bool atomic);
  // 请求下次取属性时一并预读头数据。
  void set_prefetch_data(const rgw_obj& obj);
  // 擦除旧状态和清单，仅在原子或预读开启时重建条目并恢复这两个标志及压缩标志。
  void invalidate(const rgw_obj& obj);
};

// 禁止复制和移动，避免把锁与已借出的状态地址分离。
// Enforce at compile time that RGWObjectCtx is neither copyable nor movable
static_assert(!std::is_copy_constructible<RGWObjectCtx>::value,
              "RGWObjectCtx must not be copy-constructed");
static_assert(!std::is_copy_assignable<RGWObjectCtx>::value,
              "RGWObjectCtx must not be copy-assigned");
static_assert(!std::is_move_constructible<RGWObjectCtx>::value,
              "RGWObjectCtx must not be move-constructed");
static_assert(!std::is_move_assignable<RGWObjectCtx>::value,
              "RGWObjectCtx must not be move-assigned");

// 原始对象按池和对象标识寻址，无需解析桶内逻辑版本。
struct RGWRawObjState {
  // 标识本次查询针对的底层对象。
  rgw_raw_obj obj;
  // 区分尚未取属性与已查得空属性集。
  bool has_attrs{false};
  // 查询完成后才可据此判断对象是否存在。
  bool exists{false};
  // 记录原始对象字节数。
  uint64_t size{0};
  // 保存对象最后修改的墙钟时间。
  ceph::real_time mtime;
  // 保存底层对象版本序号，不能用作修改时间。
  uint64_t epoch{0};
  // 保存条件操作可比较的对象标签。
  bufferlist obj_tag;
  // 标明是否已有可用数据，空缓冲也可能对应零字节对象。
  bool has_data{false};
  // 持有已读出的字节。
  bufferlist data;
  // 请求预读与预读已经完成分别记录。
  bool prefetch_data{false};
  // 保存归置组版本信息，独立于对象标签。
  uint64_t pg_ver{0};

  /* important! don't forget to update copy constructor */

  // 跟踪读取和写入的对象版本条件。
  RGWObjVersionTracker objv_tracker;

  // 按扩展属性名保存原始编码值。
  std::map<std::string, bufferlist> attrset;
  // 初始状态尚未取得属性或数据。
  RGWRawObjState() {}
  // 此拷贝保留属性加载标志，却没有复制属性表。
  RGWRawObjState(const RGWRawObjState& rhs) : obj (rhs.obj) {
    // 复制查询结果和版本，避免把未查询误作不存在。
    has_attrs = rhs.has_attrs;
    exists = rhs.exists;
    size = rhs.size;
    mtime = rhs.mtime;
    epoch = rhs.epoch;
    // 仅在源标签非空时复制缓冲。
    if (rhs.obj_tag.length()) {
      obj_tag = rhs.obj_tag;
    }
    // 数据有效性独立复制，不能由缓冲长度推断。
    has_data = rhs.has_data;
    // 非空时才把已有内容带到副本。
    if (rhs.data.length()) {
      data = rhs.data;
    }
    // 保留后续预读意图和版本检查上下文。
    prefetch_data = rhs.prefetch_data;
    pg_ver = rhs.pg_ver;
    objv_tracker = rhs.objv_tracker;
  }
};

// 跨页保留池连接和底层对象枚举位置。
struct RGWPoolIterCtx {
  // 迭代器使用这个池的访问上下文。
  librados::IoCtx io_ctx;
  // 下一批从上次停止的位置继续。
  librados::NObjectIterator iter;
};

// 封装原始对象列表的惰性初始化状态。
struct RGWListRawObjsCtx {
  // 区分首次调用与继续遍历。
  bool initialized;
  // 在各页之间持有同一个池迭代器。
  RGWPoolIterCtx iter_ctx;

  // 首次列举时再选择池和起始游标。
  RGWListRawObjsCtx() : initialized(false) {}
};

// 过期队列保存删除提示，实际删除时仍需核对对象上的到期时间。
struct objexp_hint_entry {
  // 租户限定桶名的查找范围。
  std::string tenant;
  // 记录提交提示时的桶名。
  std::string bucket_name;
  // 桶实例标识可区分删桶后重建的同名桶。
  std::string bucket_id;
  // 保存要检查的对象名和版本。
  rgw_obj_key obj_key;
  // 保存预期到期时刻，防止旧提示误删续期对象。
  ceph::real_time exp_time;

  // 第二版沿用第一版字段顺序并在末尾追加租户。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(bucket_name, bl);
    encode(bucket_id, bl);
    encode(obj_key, bl);
    encode(exp_time, bl);
    // 追加字段以保留旧记录的公共前缀。
    encode(tenant, bl);
    ENCODE_FINISH(bl);
  }

  // 先读两版共有的桶、对象和过期信息。
  void decode(bufferlist::const_iterator& bl) {
    // XXX Do we want DECODE_START_LEGACY_COMPAT_LEN(2, 1, 1, bl); ?
    DECODE_START(2, bl);
    decode(bucket_name, bl);
    decode(bucket_id, bl);
    decode(obj_key, bl);
    decode(exp_time, bl);
    // 只有第二版及以后携带租户。
    if (struct_v >= 2) {
      decode(tenant, bl);
    } else {
      // 复用解码目标时也要清掉上次留下的租户。
      tenant.clear();
    }
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  static std::list<objexp_hint_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(objexp_hint_entry)

// 同步管理器由运行中的线程提供，查询时需要考虑线程尚未启动的情况。
class RGWMetaSyncStatusManager;
class RGWDataSyncStatusManager;
class RGWCoroutinesManagerRegistry;

// 异步目录头读取通过回调收集各分片的统计信息。
class RGWGetDirHeader_CB;
class RGWGetUserHeader_CB;
namespace rgw { namespace sal {
  class RadosStore;
  class MPRadosSerializer;
  class LCRadosSerializer;
} }

class RGWAsyncRadosProcessor;

template <class T>
class RGWChainedCacheImpl;

// 把桶实例信息与读取时得到的属性一起缓存。
struct bucket_info_entry {
  // 桶布局决定后续如何选择索引分片。
  RGWBucketInfo info;
  // 保存这份桶元数据的修改时刻。
  real_time mtime;
  // 保存与桶信息同时读取的扩展属性。
  std::map<std::string, bufferlist> attrs;
};

// 缓存桶通知主题配置及对应的元数据版本。
struct pubsub_bucket_topics_entry {
  // 保存桶上配置的主题关联。
  rgw_pubsub_bucket_topics info;
  // 更新主题时可用读到的版本检查并发修改。
  RGWObjVersionTracker objv_tracker;
  // 记录主题配置的修改时刻。
  real_time mtime;
};

struct tombstone_entry;

template <class K, class V>
class lru_map;
// 以对象键缓存删除时留下的状态，供对象已不存在时查询。
using tombstone_cache_t = lru_map<rgw_obj, tombstone_entry>;

// 索引提交返回后，完成管理器仍需持有重试所需的操作信息。
class RGWIndexCompletionManager;

// no-op bilog handler
// used when bilog recording is disabled or handled in-index (InIndex layout).
// 禁用日志或由索引类方法记日志时，统一调用路径无需另写队列。
struct BILogNopHandler {
  // 逻辑头关联操作无需在此另存一份。
  void add_maybe_flush(uint64_t olh_epoch,
                       ceph::real_time mtime,
                       const cls_rgw_bi_log_related_op& op_info) {}
  // 版本链接和删除标记也不进入外部队列。
  void add_maybe_flush(uint64_t olh_epoch,
                       const cls_rgw_obj_key& key,
                       const std::string& op_tag,
                       bool delete_marker,
                       ceph::real_time mtime,
                       const rgw_zone_set& zones_trace) {}
  // 普通索引变更无需在此累积批次。
  void add_maybe_flush(RGWModifyOp op,
                       const rgw_bucket_dir_entry& list_state,
                       rgw_zone_set zones_trace) {}
  // 无待刷数据，协程调用可立即成功。
  int flush(optional_yield) { return 0; }
  // 同步调用同样无需等待。
  int flush() { return 0; }
};

// 按版本分页时把带版本标志的空实例显式写成 null，防止下一页回到该名字的版本开头。
rgw_obj_index_key rgw_list_resume_marker(const rgw_bucket_dir_entry& dirent,
                                         bool list_versions);

// 承接存储抽象层的对象操作，分别访问数据池、桶索引和逻辑头。
class RGWRados
{
  // 后台回收、同步和重分片组件需要访问驱动内部的池或服务。
  friend class RGWGC;
  friend class RGWMetaNotifier;
  friend class RGWDataNotifier;
  friend class RGWObjectExpirer;
  friend class RGWMetaSyncProcessorThread;
  friend class RGWDataSyncProcessorThread;
  friend class RGWReshard;
  friend class RGWBucketReshard;
  friend class RGWBucketReshardLock;
  friend class BucketIndexLockGuard;
  // 分段上传和生命周期串行化器借用底层存储资源。
  friend class rgw::sal::MPRadosSerializer;
  friend class rgw::sal::LCRadosSerializer;
  friend class rgw::sal::RadosStore;

  /** Open the pool used as root for this gateway */
  // 打开网关根元数据池。
  int open_root_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开存放待回收对象链的池。
  int open_gc_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开生命周期任务使用的池。
  int open_lc_pool_ctx(const DoutPrefixProvider *dpp);
  // 为恢复任务建立传统客户端上下文。
  int open_restore_pool_ctx(const DoutPrefixProvider *dpp);
  // 为异步恢复路径建立新客户端上下文。
  int open_restore_pool_neo_ctx(const DoutPrefixProvider *dpp);
  // 打开保存对象到期提示的池。
  int open_objexp_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开重分片任务队列所在池。
  int open_reshard_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开持久通知队列所在池。
  int open_notif_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开桶访问日志使用的池。
  int open_logging_pool_ctx(const DoutPrefixProvider *dpp);
  // 打开向量元数据的池和命名空间。
  int open_vector_pool_ctx(const DoutPrefixProvider *dpp);

  // 打开池时允许创建缺失的池，并区分以键值元数据为主的池和批量数据池。
  int open_pool_ctx(const DoutPrefixProvider *dpp, const rgw_pool& pool, librados::IoCtx&  io_ctx,
		    bool mostly_omap, bool bulk);


  // 后端为定时器预留的进程内互斥量，不能充当跨网关的索引锁。
  ceph::mutex lock{ceph::make_mutex("rados_timer_lock")};
  // 定时器指针初始为空，单凭构造后端不能假定已有定时任务。
  SafeTimer* timer{nullptr};

  // 回指拥有此后端的存储抽象层实例。
  rgw::sal::RadosStore* driver{nullptr};
  // 接收旧清单中需要延后释放的尾对象。
  RGWGC* gc{nullptr};
  // 管理桶生命周期规则的后台执行。
  RGWLC* lc{nullptr};
  // 后端独占恢复服务，外部只借用其指针。
  std::unique_ptr<rgw::restore::Restore> restore{nullptr};
  // 根据时间索引消费过期提示。
  RGWObjectExpirer* obj_expirer{nullptr};
  // 单独决定是否运行回收线程。
  bool use_gc_thread{false};
  // 控制是否在本进程执行生命周期任务。
  bool use_lc_thread{false};
  // 控制恢复任务的后台处理。
  bool use_restore_thread{false};
  // 控制配额统计的后台维护。
  bool quota_threads{false};
  // 控制多站点同步线程的启动。
  bool run_sync_thread{false};
  // 控制重分片队列的后台消费。
  bool run_reshard_thread{false};
  // 控制持久通知的后台投递。
  bool run_notification_thread{false};
  // 控制桶日志的后台处理。
  bool run_bucket_logging_thread{false};

  // 负责传播元数据日志变化通知。
  RGWMetaNotifier* meta_notifier{nullptr};
  // 负责传播数据日志变化通知。
  RGWDataNotifier* data_notifier{nullptr};
  // 元数据同步由单独的处理线程推进。
  RGWMetaSyncProcessorThread* meta_sync_processor_thread{nullptr};
  // 供各同步任务记录其跟踪信息。
  RGWSyncTraceManager* sync_tracer{nullptr};
  // 按来源区域分派数据同步工作。
  std::map<rgw_zone_id, RGWDataSyncProcessorThread *> data_sync_processor_threads;

  // 按需创建桶日志裁剪管理器。
  boost::optional<rgw::BucketTrimManager> bucket_trim;
  // 后台按同步进度推进日志裁剪。
  RGWSyncLogTrimThread* sync_log_trimmer{nullptr};

  // 串行化元数据同步线程的访问和停启，同时需要两把锁时先取此锁。
  ceph::mutex meta_sync_thread_lock{ceph::make_mutex("meta_sync_thread_lock")};
  // 保护按来源区域登记的线程表，避免唤醒时线程被移除。
  ceph::mutex data_sync_thread_lock{ceph::make_mutex("data_sync_thread_lock")};

  // 为旧版通知主题迁移提供异步执行环境。
  ceph::async::io_context_pool v1_topic_migration;

  // 根池句柄供网关元数据操作复用。
  librados::IoCtx root_pool_ctx;      // .rgw

  // 分配桶序号时在此锁内递增，防止本进程并发请求取得相同值。
  ceph::mutex bucket_id_lock{ceph::make_mutex("rados_bucket_id")};

  // write-path FIFO bilog cache
  // shared_ptr<RGWBILogFIFO> is reused across all operations for the same
  // (bucket_id, gen) so that LazyFIFO::lazy_init()/FIFO::create() runs at
  // most once per shard per generation.
  // 共享锁查缓存，未命中后在锁外构造，再持独占锁插入并采用竞争胜出的实例。
  mutable ceph::shared_mutex fifo_bilog_cache_lock_ =
      ceph::make_shared_mutex("RGWRados::fifo_bilog_cache");
  // 以桶实例和日志代次为键，共享引用允许调用方解锁后继续使用队列。
  std::map<std::pair<std::string, uint64_t>,
           std::shared_ptr<RGWBILogFIFO>> fifo_bilog_cache_;

  // 保存后端初始化时选择的桶索引分片上限。
  uint32_t bucket_index_max_shards{0};

  // 读取集群标识以区分不同存储集群。
  std::string get_cluster_fsid(const DoutPrefixProvider *dpp, optional_yield y);

  // 按指定放置规则解析头对象所在池和底层对象名。
  int get_obj_head_ref(const DoutPrefixProvider *dpp, const rgw_placement_rule& target_placement_rule, const rgw_obj& obj, rgw_rados_ref *ref);
  // 从桶配置取得头对象的默认放置规则。
  int get_obj_head_ref(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, rgw_rados_ref *ref);
  // 系统对象已有原始位置，无需通过桶索引查找。
  int get_system_obj_ref(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, rgw_rados_ref *ref);
  // 记录本进程最近分配的桶序号。
  uint64_t max_bucket_id{0};

  // 同时校验标签、版本及待决属性前缀，避免清掉已换代或仍有修改在途的逻辑头。
  int clear_olh(const DoutPrefixProvider *dpp,
                RGWObjectCtx& obj_ctx,
                const rgw_obj& obj,
                RGWBucketInfo& bucket_info,
                rgw_rados_ref& ref,
                const std::string& tag,
                const uint64_t ver,
                optional_yield y);

  // 解析当前版本后返回目标实例的状态和清单。
  int get_olh_target_state(const DoutPrefixProvider *dpp, RGWObjectCtx& rctx,
			   RGWBucketInfo& bucket_info, const rgw_obj& obj,
			   RGWObjState *olh_state, RGWObjStateManifest **psm,
			   optional_yield y);
  // 可选择跟随逻辑头，乐观创建可先假设不存在以省去一次读取。
  int get_obj_state_impl(const DoutPrefixProvider *dpp, RGWObjectCtx *rctx,
                         RGWBucketInfo& bucket_info, const rgw_obj& obj,
                         RGWObjStateManifest** psm, bool follow_olh,
                         optional_yield y, bool assume_noent = false,
                         const rgw_placement_rule *placement_rule = nullptr);
  // 把旧标签比较追加到同一个底层操作，让检查与访问一起执行。
  int append_atomic_test(const DoutPrefixProvider *dpp, RGWObjectCtx* rctx, RGWBucketInfo& bucket_info, const rgw_obj& obj,
                         librados::ObjectOperation& op, RGWObjState **state,
			 RGWObjManifest** pmanifest, optional_yield y);

  // 刷新后端用于定位对象的放置信息。
  int update_placement_map();

  // 请求删除普通头数据时保留逻辑头前缀下的属性。
  void remove_rgw_head_obj(librados::ObjectWriteOperation& op);
  // 追加属性前缀检查，可要求存在或要求不存在。
  void cls_obj_check_prefix_exist(librados::ObjectOperation& op, const std::string& prefix, bool fail_if_exist);
  // 按指定精度和比较方式在存储端校验修改时间。
  void cls_obj_check_mtime(librados::ObjectOperation& op, const real_time& mtime, bool high_precision_time, RGWCheckMTimeType type);
protected:
  // 借用网关的运行配置和公共资源。
  CephContext* cct{nullptr};

  // 持有访问各池所用的集群客户端。
  librados::Rados rados;

  // 桶信息缓存与下层缓存的失效通知关联。
  using RGWChainedCacheImpl_bucket_info_entry = RGWChainedCacheImpl<bucket_info_entry>;
  // 缓存已解析的桶实例信息。
  RGWChainedCacheImpl_bucket_info_entry* binfo_cache{nullptr};

  // 对象删除后仍可短期查到其时间和版本信息。
  tombstone_cache_t* obj_tombstone_cache{nullptr};

  // 主题配置也依赖下层缓存的失效通知。
  using RGWChainedCacheImpl_bucket_topics_entry = RGWChainedCacheImpl<pubsub_bucket_topics_entry>;
  // 保存桶到通知主题的关联缓存。
  RGWChainedCacheImpl_bucket_topics_entry* topic_cache{nullptr};

  // 回收队列通过此句柄访问。
  librados::IoCtx gc_pool_ctx;        // .rgw.gc
  // 生命周期进度保存在对应池中。
  librados::IoCtx lc_pool_ctx;        // .rgw.lc
  // 传统恢复接口使用该句柄。
  librados::IoCtx restore_pool_ctx;        // .rgw.restore
  // 协程恢复接口使用同一池的新客户端上下文。
  neorados::IOContext restore_pool_neo_ctx;        // .rgw.restore 
  // 过期时间索引的读写入口。
  librados::IoCtx objexp_pool_ctx;
  // 重分片队列的读写入口。
  librados::IoCtx reshard_pool_ctx;
  // 持久通知队列的访问入口。
  librados::IoCtx notif_pool_ctx;     // .rgw.notif
  // 桶日志处理复用此池句柄。
  librados::IoCtx logging_pool_ctx;     // .rgw.logging
  // 向量元数据通过专用命名空间访问。
  librados::IoCtx vector_pool_ctx;     // .rgw.meta:vector

  // 记录池上下文是否已完成初始化。
  bool pools_initialized{false};

  // 对象变更后通过此接口调整配额统计。
  RGWQuotaHandler* quota_handler{nullptr};

  // 管理后端所用的协程管理器登记信息。
  RGWCoroutinesManagerRegistry* cr_registry{nullptr};

  // 保存当前站点采用的同步模块实例。
  RGWSyncModuleInstanceRef sync_module;
  // 标识本区域是否允许写入。
  bool writeable_zone{false};

  // 异步索引操作返回后，由管理器跟踪回调和重分片重试。
  RGWIndexCompletionManager *index_completion_manager{nullptr};

  // 控制服务初始化时是否使用缓存。
  bool use_cache{false};
  // 是否启用回收机制与是否启动消费线程分开配置。
  bool use_gc{true};
  // 控制对象数据缓存路径。
  bool use_datacache{false};

  // 只为头对象选取池上下文，尾段可能采用另一放置规则。
  int get_obj_head_ioctx(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, librados::IoCtx *ioctx);

public:
  // 构造只建立初始状态，连接和服务由后续初始化阶段建立。
  RGWRados() = default;

  // 设置服务缓存开关并返回当前后端以便继续配置。
  RGWRados& set_use_cache(bool status) {
    use_cache = status;
    return *this;
  }

  // 选择是否启用垃圾回收服务，消费线程另有开关。
  RGWRados& set_use_gc(bool status) {
    use_gc = status;
    return *this;
  }

  // 设置读取路径是否使用数据缓存。
  RGWRados& set_use_datacache(bool status) {
    use_datacache = status;
    return *this;
  }

  // 读结果交付和收尾共用此开关判断是否访问缓存状态。
  bool get_use_datacache() {
    return use_datacache;
  }

  // 借用生命周期管理器，尚未初始化时可能为空。
  RGWLC *get_lc() {
    return lc;
  }

  // 取回收服务，未启用时旧尾段可能需要就地清理。
  RGWGC *get_gc() {
    return gc;
  }

  // 返回恢复服务的借用指针，所有权留在后端。
  rgw::restore::Restore *get_restore() {
    return restore.get();
  }

  // 记录是否启动回收线程，此处尚未消费队列。
  RGWRados& set_run_gc_thread(bool _use_gc_thread) {
    use_gc_thread = _use_gc_thread;
    return *this;
  }

  // 指定初始化时是否运行生命周期线程。
  RGWRados& set_run_lc_thread(bool _use_lc_thread) {
    use_lc_thread = _use_lc_thread;
    return *this;
  }

  // 指定是否由当前进程处理恢复队列。
  RGWRados& set_run_restore_thread(bool _use_restore_thread) {
    use_restore_thread = _use_restore_thread;
    return *this;
  }

  // 决定配额处理器是否启用后台统计线程。
  RGWRados& set_run_quota_threads(bool _run_quota_threads) {
    quota_threads = _run_quota_threads;
    return *this;
  }

  // 配置跨区域同步的后台执行开关。
  RGWRados& set_run_sync_thread(bool _run_sync_thread) {
    run_sync_thread = _run_sync_thread;
    return *this;
  }

  // 配置是否在后台推进桶重分片。
  RGWRados& set_run_reshard_thread(bool _run_reshard_thread) {
    run_reshard_thread = _run_reshard_thread;
    return *this;
  }
  
  // 指定是否启动通知投递线程。
  RGWRados& set_run_notification_thread(bool _run_notification_thread) {
    run_notification_thread = _run_notification_thread;
    return *this;
  }

  // 指定是否在后台处理桶日志。
  RGWRados& set_run_bucket_logging_thread(bool _run_bucket_logging_thread) {
    run_bucket_logging_thread = _run_bucket_logging_thread;
    return *this;
  }

  // 生命周期操作借用本后端已打开的池。
  librados::IoCtx* get_lc_pool_ctx() {
    return &lc_pool_ctx;
  }

  // 返回传统恢复路径所需的池句柄。
  librados::IoCtx* get_restore_pool_ctx() {
    return &restore_pool_ctx;
  }

  // 返回新客户端恢复路径所需的池上下文。
  neorados::IOContext* get_restore_pool_neo_ctx() {
    return &restore_pool_neo_ctx;
  }
  
  // 通知队列操作直接复用已绑定的池。
  librados::IoCtx& get_notif_pool_ctx() {
    return notif_pool_ctx;
  }

  // 返回桶日志使用的共享访问上下文。
  librados::IoCtx& get_logging_pool_ctx() {
    return logging_pool_ctx;
  }
  
  // 在连接集群前绑定网关运行环境。
  void set_context(CephContext *_cct) {
    cct = _cct;
  }
  // 让底层服务可回到所属的存储抽象层实例。
  void set_store(rgw::sal::RadosStore* _driver) {
    driver = _driver;
  }

  // 聚合区域、索引和日志等底层服务。
  RGWServices svc;
  // 以这些服务为基础提供桶和用户等控制接口。
  RGWCtl ctl;

  // 固定指向内嵌控制器，生命周期跟随后端。
  RGWCtl* const pctl{&ctl};

  /**
   * AmazonS3 errors contain a HostId string, but is an opaque base64 blob; we
   * try to be more transparent. This has a wrapper so we can update it when zonegroup/zone are changed.
   */
  // 保存对外返回的网关身份，区域配置变化时可更新。
  std::string host_id;

  // 负责执行桶索引布局变更。
  RGWReshard* reshard{nullptr};
  // 等待重分片结束的路径共享同一等待对象。
  std::shared_ptr<RGWReshardWait> reshard_wait;

  // 后台线程和底层资源的显式收尾由结束接口负责。
  virtual ~RGWRados() = default;

  // 让读路径查询近期删除留下的对象信息。
  tombstone_cache_t *get_tombstone_cache() {
    return obj_tombstone_cache;
  }
  // 共享当前区域的同步模块引用。
  const RGWSyncModuleInstanceRef& get_sync_module() {
    return sync_module;
  }
  // 返回用于记录同步进度的跟踪管理器。
  RGWSyncTraceManager *get_sync_tracer() {
    return sync_tracer;
  }

  // 查询池要求的写入对齐字节数，零表示无需对齐。
  int get_required_alignment(const DoutPrefixProvider *dpp, const rgw_pool& pool, uint64_t *alignment);
  // 无对齐要求时保持原值，否则向下取整且至少取一个对齐单位。
  void get_max_aligned_size(uint64_t size, uint64_t alignment, uint64_t *max_size);
  // 按池计算单次读写块的字节上限，可一并返回对齐要求。
  int get_max_chunk_size(const rgw_pool& pool, uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment = nullptr);
  // 先从对象和放置规则解析数据池，再求块大小。
  int get_max_chunk_size(const rgw_placement_rule& placement_rule, const rgw_obj& obj, uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment = nullptr);

  // 返回索引服务能支持的分片上界，配置值还要受它限制。
  uint32_t get_max_bucket_shards() {
    return RGWSI_BucketIndex_RADOS::shards_max();
  }


  // 原始对象名为空时把池字符串当作对象名，改在区域根池寻址。
  int get_raw_obj_ref(const DoutPrefixProvider *dpp, rgw_raw_obj obj, rgw_rados_ref *ref);

  // 由池和可选游标初始化原始对象遍历。
  int list_raw_objects_init(const DoutPrefixProvider *dpp, const rgw_pool& pool, const std::string& marker, RGWListRawObjsCtx *ctx);
  // 未初始化时返回参数错误，否则按前缀筛选并返回输出列表中的对象名数量。
  int list_raw_objects_next(const DoutPrefixProvider *dpp, const std::string& prefix_filter, int max,
                            RGWListRawObjsCtx& ctx, std::list<std::string>& oids,
                            bool *is_truncated);
  // 首次调用建立上下文，后续调用沿用其中的枚举位置。
  int list_raw_objects(const DoutPrefixProvider *dpp, const rgw_pool& pool, const std::string& prefix_filter, int max,
                       RGWListRawObjsCtx& ctx, std::list<std::string>& oids,
                       bool *is_truncated);
  // 导出池迭代器位置，供重新建立遍历时使用。
  std::string list_raw_objs_get_cursor(RGWListRawObjsCtx& ctx);

  // 返回绑定的运行环境，供子组件读取配置。
  CephContext *ctx() { return cct; }
  /** do all necessary setup of the storage device */
  // 结合站点配置准备后端及所需服务。
  int init_begin(CephContext *_cct, const DoutPrefixProvider *dpp,
                 bool background_tasks, const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore);
  /** Initialize the RADOS instance and prepare to do other ops */
  // 根据原始访问模式和后台任务选项初始化服务集合。
  int init_svc(bool raw, const DoutPrefixProvider *dpp, bool background_tasks, const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore);
  // 建立底层集群访问能力，允许派生后端定制。
  virtual int init_rados();
  // 完成池、缓存和按配置启用的后台组件初始化。
  int init_complete(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore);
  // 停止后台活动并释放后端持有的服务资源。
  void finalize();

  int register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type, const std::map<std::string, std::string>& meta);
  int update_service_map(const DoutPrefixProvider *dpp, std::map<std::string, std::string>&& status);

  /// list logs
  int log_list_init(const DoutPrefixProvider *dpp, const std::string& prefix, RGWAccessHandle *handle);
  int log_list_next(RGWAccessHandle handle, std::string *name);

  /// remove log
  int log_remove(const DoutPrefixProvider *dpp, const std::string& name);

  /// show log
  int log_show_init(const DoutPrefixProvider *dpp, const std::string& name, RGWAccessHandle *handle);
  int log_show_next(const DoutPrefixProvider *dpp, RGWAccessHandle handle, rgw_log_entry *entry);

  // log bandwidth info
  // 把按用户、桶和时间合并的用量批次分派到日志对象。
  int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y);
  // 按用户、桶和秒级时间范围分页读取用量，迭代位置跨页传回。
  int read_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const std::string& bucket_name, uint64_t start_epoch, uint64_t end_epoch,
                 uint32_t max_entries, bool *is_truncated, RGWUsageIter& read_iter, std::map<rgw_user_bucket,
		 rgw_usage_log_entry>& usage);
  // 在指定用户和桶的时间范围内裁剪用量条目。
  int trim_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const std::string& bucket_name, uint64_t start_epoch, uint64_t end_epoch, optional_yield y);
  // 清除用量日志，作用域不涉及对象数据。
  int clear_usage(const DoutPrefixProvider *dpp, optional_yield y);

  // 按网关池配置创建底层存储池。
  int create_pool(const DoutPrefixProvider *dpp, const rgw_pool& pool);

  // 拼接区域标识、集群客户端实例号和进程内序号，区分同名桶的不同生命周期。
  void create_bucket_id(std::string *bucket_id);

  // 解析数据池失败时返回假，调用方不能使用输出池。
  bool get_obj_data_pool(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_pool *pool);
  // 将逻辑对象转换成含池、对象名和定位键的原始地址。
  bool obj_to_raw(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_raw_obj *raw_obj);

  // 根据放置、版本和分片选项建立桶实例，返回实际生效的桶信息。
  int create_bucket(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    const rgw_bucket& bucket,
                    const rgw_owner& owner,
                    const std::string& zonegroup_id,
                    const rgw_placement_rule& placement_rule,
                    const RGWZonePlacementInfo* zone_placement,
                    const std::map<std::string, bufferlist>& attrs,
                    bool obj_lock_enabled,
                    const std::optional<std::string>& swift_ver_location,
                    const std::optional<RGWQuotaInfo>& quota,
                    std::optional<ceph::real_time> creation_time,
                    std::optional<rgw::BucketIndexType> index_type,
                    std::optional<uint32_t> index_shards,
                    obj_version* pep_objv,
                    RGWBucketInfo& info);

  // 创建向量桶时单独传入向量存储所需的放置配置。
  int create_vector_bucket(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    const rgw_bucket& bucket,
                    const rgw_owner& owner,
                    const std::string& zonegroup_id,
                    const RGWZonePlacementInfo* zone_placement,
                    const rgw_placement_rule& placement_rule,
                    const std::map<std::string, bufferlist>& attrs,
                    const std::optional<RGWQuotaInfo>& quota,
                    std::optional<ceph::real_time> creation_time,
                    std::optional<rgw::BucketIndexType> index_type,
                    std::optional<uint32_t> index_shards,
                    obj_version* pep_objv,
                    RGWBucketInfo& info);

  // 供后台任务登记其协程管理器。
  RGWCoroutinesManagerRegistry *get_cr_registry() { return cr_registry; }

  // 将一个桶实例的索引分片绑定到实际执行类方法的底层对象。
  struct BucketShard {
    // 通过所属后端取得桶实例信息和索引服务。
    RGWRados *store;
    // 记录分片所属的桶实例。
    rgw_bucket bucket;
    // 分片号由布局和对象散列键决定，构造时尚未选择。
    int shard_id;
    // 指向桶目录分片，正文写入使用另外的对象引用。
    rgw_rados_ref bucket_obj;

    // 先绑定存储服务，等拿到布局后再打开分片。
    explicit BucketShard(RGWRados *_store) : store(_store), shard_id(-1) {}
    // 重新读取桶实例信息再定位分片，可通过输出参数带回布局。
    int init(const rgw_bucket& _bucket, const rgw_obj& obj,
             RGWBucketInfo* out, const DoutPrefixProvider *dpp, optional_yield y);
    // 已有桶信息时直接用对象的散列键选分片。
    int init(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, optional_yield y);
    // 指定布局代次和分片号，允许访问非当前代的索引。
    int init(const DoutPrefixProvider *dpp,
	     const RGWBucketInfo& bucket_info,
	     const rgw::bucket_index_layout_generation& index, int sid, optional_yield y);

    friend std::ostream& operator<<(std::ostream& out, const BucketShard& bs) {
      out << "BucketShard:{ bucket=" << bs.bucket <<
	", shard_id=" << bs.shard_id <<
	", bucket_obj=" << bs.bucket_obj << "}";
      return out;
    }
  };

  // 将一次对象操作使用的桶快照、状态和索引定位放在一起。
  class Object {
    // 借用执行底层读写的后端。
    RGWRados *store;
    // 持有本次操作的桶配置副本。
    RGWBucketInfo bucket_info;
    // 借用请求上下文，状态和清单的存储由它提供。
    RGWObjectCtx& ctx;
    // 指定操作的对象名和可选版本实例。
    rgw_obj obj;

    // 按需打开与该对象对应的桶索引分片。
    BucketShard bs;

    // 指向请求缓存中的状态，失效后需要重新查询。
    RGWObjState *state;
    // 清单存在时可据此把逻辑区间映射到尾对象。
    RGWObjManifest *manifest;

    // 允许分段等内部对象单独禁用版本处理。
    bool versioning_disabled;

    // 只有分片初始化成功后才能复用缓存的引用。
    bool bs_initialized;

    // 可借用与桶默认值不同的头对象放置规则。
    const rgw_placement_rule *pmeta_placement_rule;

  protected:
    // 按读取目的决定是否解析当前版本，乐观创建可暂时跳过存在性查询。
    int get_state(const DoutPrefixProvider *dpp, RGWObjState **pstate, RGWObjManifest **pmanifest, bool follow_olh, optional_yield y, bool assume_noent = false);
    // 使请求中的旧对象状态失效，下一次访问重新获取。
    void invalidate_state();

    // 清掉待写实例号并跟随逻辑头，让条件针对名字当前指向的版本。
    int get_current_version_state(const DoutPrefixProvider *dpp, RGWObjState*& current_state, optional_yield y);
    // 校验提供的大小、修改时间和实体标签条件，失败时阻止本次修改。
    int check_preconditions(const DoutPrefixProvider *dpp, std::optional<uint64_t> size_match,
                              ceph::real_time last_mod_time_match, bool high_precision_time,
                              const char *if_match, const char *if_nomatch, RGWObjState& current_state, optional_yield y);
    // 把旧标签校验、按需重置和新标签写入组合到头对象操作中。
    int prepare_atomic_modification(const DoutPrefixProvider *dpp, librados::ObjectWriteOperation& op, bool reset_obj,
                                    const std::string *ptag, bool modify_tail, bool set_attr_id_tag, optional_yield y);
    // 头操作成功后按旧清单回收尾段，要求保留或没有清单时跳过。
    int complete_atomic_modification(const DoutPrefixProvider *dpp, bool keep_tail, optional_yield y);

  public:
    // 复制桶和对象标识，延迟获取状态、清单和索引分片。
    Object(RGWRados *_store, const RGWBucketInfo& _bucket_info, RGWObjectCtx& _ctx, const rgw_obj& _obj) : store(_store), bucket_info(_bucket_info),
                                                                                               ctx(_ctx), obj(_obj), bs(store),
                                                                                               state(NULL), manifest(nullptr), versioning_disabled(false),
                                                                                               bs_initialized(false),
                                                                                               pmeta_placement_rule(nullptr) {}

    // 供嵌套操作访问同一个后端。
    RGWRados *get_store() { return store; }
    // 返回本次操作持有的对象键。
    rgw_obj& get_obj() { return obj; }
    // 读写两端通过此引用共享请求内状态。
    RGWObjectCtx& get_ctx() { return ctx; }
    // 返回操作自己的桶信息副本，供布局刷新使用。
    RGWBucketInfo& get_bucket_info() { return bucket_info; }
    //const std::string& get_instance() { return obj->get_instance(); }
    //rgw::sal::Object* get_target() { return obj; }
    // 跟随当前版本取得清单，调用方需检查返回码和清单指针。
    int get_manifest(const DoutPrefixProvider *dpp, RGWObjManifest **pmanifest, optional_yield y);

    // 首次访问时定位索引，后续返回内嵌分片的地址。
    int get_bucket_shard(BucketShard **pbs, const DoutPrefixProvider *dpp, optional_yield y) {
      // 仅在没有有效分片时查询桶实例。
      if (!bs_initialized) {
        // 此处只需要分片，不要求另行返回桶信息。
        int r =
	  bs.init(bucket_info.bucket, obj, nullptr /* no RGWBucketInfo */, dpp, y);
        // 定位失败保留未初始化状态，允许下次重试。
        if (r < 0) {
          return r;
        }
        // 打开成功后才允许后续访问跳过初始化。
        bs_initialized = true;
      }
      // 返回值借用当前对象的存储。
      *pbs = &bs;
      return 0;
    }

    // 对单次操作覆盖桶级版本开关。
    void set_versioning_disabled(bool status) {
      versioning_disabled = status;
    }

    // 只有桶已开启版本且本操作未主动禁用时才启用。
    bool versioning_enabled() {
      return (!versioning_disabled && bucket_info.versioning_enabled());
    }

    // 保存外部规则指针，调用方须维持规则的有效期。
    void set_meta_placement_rule(const rgw_placement_rule *p) {
        pmeta_placement_rule = p;
    }

    // 未指定覆盖规则时沿用桶的放置策略。
    const rgw_placement_rule& get_meta_placement_rule() {
        return pmeta_placement_rule ? *pmeta_placement_rule : bucket_info.placement_rule;
    }

    // 一次读取先确定版本和条件，再按该布局分段取数。
    struct Read {
      // 借用持有对象键和请求上下文的源对象。
      RGWRados::Object *source;

      // 跨多个读取区间保留已解析的位置和池句柄。
      struct GetObjState {
        // 按池缓存访问上下文，减少跨条带时重复打开池的开销。
        std::map<rgw_pool, librados::IoCtx> io_ctxs;
        // 记录当前选中的数据池。
        rgw_pool cur_pool;
        // 指向当前池的缓存项，首次选择前为空。
        librados::IoCtx *cur_ioctx{nullptr};
        // 保存此次读取实际定位的逻辑对象。
        rgw_obj obj;
        // 保留原始头地址，用于区分头内数据和尾段。
        rgw_raw_obj head_obj;
      } state;

      // 汇集时间和实体标签条件，供读取准备阶段判断。
      struct ConditionParams {
        // 未传排除标签条件时才检查此时间，未更新则返回未修改。
        const ceph::real_time *mod_ptr;
        // 未传匹配标签条件时才检查此时间，更新过则返回前置条件失败。
        const ceph::real_time *unmod_ptr;
        // 控制时间比较是否保留秒以下精度。
        bool high_precision_time;
        // 多站点时间比较可进一步区分来源区域。
        uint32_t mod_zone_id;
        // 修改时间相同时可结合归置组版本比较。
        uint64_t mod_pg_ver;
        // 指定需要匹配的实体标签。
        const char *if_match{nullptr};
        // 指定需要排除的实体标签。
        const char *if_nomatch{nullptr};

        // 默认不设置时间或标签条件，采用秒级比较。
        ConditionParams() :
                 mod_ptr(NULL), unmod_ptr(NULL), high_precision_time(false), mod_zone_id(0), mod_pg_ver(0),
                 if_match(NULL), if_nomatch(NULL) {}
      } conds;

      // 可选输出由调用方提供，分段读取另保存整对象范围信息。
      struct Params {
        // 回填所读对象的最后修改时间。
        ceph::real_time *lastmod;
        // 输出当前读取状态中的对象字节数。
        uint64_t *obj_size;
        // 接收头对象的扩展属性。
        std::map<std::string, bufferlist> *attrs;
        // 返回解析后实际读取的对象标识。
        rgw_obj *target_obj;
	// 输出读取状态中的底层版本序号。
	uint64_t *epoch;
        // 非空时按请求的上传分段号定位读取范围。
        int* part_num = nullptr;
        // 可从清单确定时记录分段总数。
        std::optional<int> parts_count;
        // partNumber read: part plaintext offset + object size, for Content-Range.
        // 记录该段在完整明文中的字节起点。
        std::optional<uint64_t> part_ofs;
        // 记录整对象明文字节数，供构造范围响应。
        std::optional<uint64_t> full_obj_size;
        // 需要版本跟踪时由调用方提供接收位置。
        RGWObjVersionTracker *objv_tracker = nullptr;

        // 各输出默认关闭，调用方按需绑定。
        Params() : lastmod(nullptr), obj_size(nullptr), attrs(nullptr),
		   target_obj(nullptr), epoch(nullptr)
	{}
      } params;

      // 仅绑定源对象，实际查询在准备阶段发生。
      explicit Read(RGWRados::Object *_source) : source(_source) {}

      // 解析版本和可选分段并校验读取条件，成功后再消费输出。
      int prepare(optional_yield y, const DoutPrefixProvider *dpp);
      // 负起点表示后缀范围，末端为包含边界，非空对象起点越界返回范围错误。
      static int range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end);
      // 从指定字节区间读取数据，调用方按实际返回量推进。
      int read(int64_t ofs, int64_t end, bufferlist& bl, optional_yield y, const DoutPrefixProvider *dpp);
      // 把闭区间拆为底层读取，按逻辑偏移向回调交付数据。
      int iterate(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, RGWGetDataCB *cb, optional_yield y);
      // 按属性名读取源对象的编码值。
      int get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& dest, optional_yield y);
    }; // struct RGWRados::Object::Read

    // 原子上传在尾段写入收齐后，通过此接口把首块和清单写入头对象。
    struct Write {
      // 目标提供本次写入的对象键、桶布局和请求状态。
      RGWRados::Object *target;

      // 聚合头写入、目录更新和旧尾段处置所需的输入及结果。
      struct MetaParams {
        // 非空时接收实际采用的修改时间。
        ceph::real_time *mtime;
        // 指定需从头对象移除的旧属性。
        std::map<std::string, bufferlist>* rmattrs;
        // 可选首块与头属性一起写入，其余字节由清单定位。
        const bufferlist *data;
        // 序列化到头属性的新布局用于后续跨条带读取。
        RGWObjManifest *manifest;
        // 可复用请求标签，将头写入与待决索引操作关联。
        const std::string *ptag;
        // 随索引操作一并移除的其他目录键。
        std::list<rgw_obj_index_key> *remove_objs;
        // 指定写入时间，零值由写路径取当前时间。
        ceph::real_time set_mtime;
        // 桶所有者决定配额变更记到谁的名下。
        rgw_owner bucket_owner; // for quota stats update
        // 对象所有者及显示名写入桶目录。
        ACLOwner owner; // owner/owner_display_name for bucket index
        // 对象类别决定索引统计归组。
        RGWObjCategory category;
        // 创建标志影响是否重置已有头对象。
        int flags;
        // 只允许覆盖符合实体标签条件的当前对象。
        const char *if_match{nullptr};
        // 排除匹配版本，通配符可要求对象尚不存在。
        const char *if_nomatch{nullptr};
        // write only over the head whose ID tag this is, if set
        // 先比较原头的内部标识，再设置新标识，避免误写并发替换后的头。
        const bufferlist *id_tag_guard{nullptr};
        // 版本操作仅在此值存在时链接逻辑头，显式传零也能触发链接。
        std::optional<uint64_t> olh_epoch;
        // 非零到期时刻触发删除提示登记，登记失败只记录错误。
        ceph::real_time delete_at;
        // 即使竞争错误被转换成成功，调用方仍须据此决定能否放弃尾段清理。
        bool canceled;
        // 可选自定义数据随目录项保存。
        const std::string *user_data;
        // 传递已经过的区域和桶，供同步日志记录传播路径。
        rgw_zone_set *zones_trace;
        // 尾段改变时请求更新尾部标签。
        bool modify_tail;
        // 复用旧尾段时禁止按旧清单回收。
        bool keep_tail;
        // 完成分段上传时各段已计量，配额更新不再重复增加其字节数。
        bool completeMultipart;
        // 标明该目录项是否支持后续追加。
        bool appendable;
        // give an object written without retention the bucket's default.
        // internal rewrites of an existing object, and replicas of one in the
        // same bucket, clear this
        // 桶启用默认保留规则且对象未带保留属性时才需要补入。
        bool apply_default_retention{true};

        // 默认写普通对象，不传首块或清单，也不声明尾段变化。
        MetaParams() : mtime(NULL), rmattrs(NULL), data(NULL), manifest(NULL), ptag(NULL),
                 remove_objs(NULL), category(RGWObjCategory::Main), flags(0),
                 if_match(NULL), if_nomatch(NULL), canceled(false), user_data(nullptr), zones_trace(nullptr),
                 modify_tail(false), keep_tail(false), completeMultipart(false), appendable(false) {}
      } meta;

      // 绑定目标后由写入器填入本次提交所需的元数据。
      explicit Write(RGWRados::Object *_target) : target(_target) {}

      // 一次尝试先准备目录待决项，再写头并提交异步索引更新，版本路径还可能更新逻辑头。
      // 头写超时保留待决项供列举核对，其他进入取消分支的错误尝试撤销待决项。
      int _do_write_meta(uint64_t size, uint64_t accounted_size,
                     std::map<std::string, bufferlist>& attrs,
                     bool assume_noent, void *index_op,
                     const req_context& rctx, jspan_context& trace,
                     bool log_op = true);
      // 没有实体标签条件且未限定内部标识时先假设对象不存在，创建冲突后复用索引操作重试。
      // 实际字节数与计量字节数分开传递，压缩或加密时两者可能不同。
      int write_meta(uint64_t size, uint64_t accounted_size,
                     std::map<std::string, bufferlist>& attrs,
                     const req_context& rctx, jspan_context& trace, bool log_op = true);
      // 按字节偏移指定数据区间，独占标志用于限制创建方式。
      int write_data(const char *data, uint64_t ofs, uint64_t len, bool exclusive);
      const req_state* get_req_state() {
        return nullptr;  /* XXX dang Only used by LTTng, and it handles null anyway */
      }
    }; // struct RGWRados::Object::Write

    // 删除既可能新增删除标记，也可能解除指定版本的链接或移除普通头对象。
    struct Delete {
      // 目标提供待删版本和旧清单。
      RGWRados::Object *target;

      // 组合版本策略、条件删除和配额收尾所需信息。
      struct DeleteParams {
        // 扣减统计时采用桶的归属。
        rgw_owner bucket_owner; // for quota stats update
        // 版本标志决定如何解释未指定实例的删除。
        int versioning_status; // versioning flags defined in enum RGWBucketFlags
        // 区分显式删除空版本与未传版本号。
        bool null_verid;
        // 创建删除标记时采用的对象所有者。
        ACLOwner obj_owner;    // needed for creation of deletion marker
        // 向逻辑头操作传递版本顺序信息。
        uint64_t olh_epoch;
        // 可显式给出所创建删除标记的实例号。
        std::string marker_version_id;
        // 随桶索引日志传播删除操作标志。
        uint32_t bilog_flags;
        // 需连带清掉的其他索引键。
        std::list<rgw_obj_index_key> *remove_objs;
        // 到期任务用预期时间核对当前对象，避免删除已改期的对象。
        ceph::real_time expiration_time;
        // 仅在给定时刻后未修改才允许删除。
        ceph::real_time unmod_since;
        // 要求最后修改时间匹配指定值。
        ceph::real_time last_mod_time_match;
        // 新建删除标记时采用的时间。
        ceph::real_time mtime; /* for setting delete marker mtime */
        // 可要求当前字节数匹配，显式零表示仅匹配空对象。
        std::optional<uint64_t> size_match;
        // 仅删除满足实体标签条件的对象。
        const char *if_match{nullptr};
        // 指定时间条件是否使用亚秒精度。
        bool high_precision_time;
        // 保留跨区域删除传播的来源信息。
        rgw_zone_set *zones_trace;
	// 中止分段上传时启用相应的配额处理。
	bool abortmp;
	// 保存已计入配额、需在中止时扣除的分段字节数。
	uint64_t parts_accounted_size;
	// 提供额外的对象版本比较条件。
	obj_version *check_objv;

        // 默认不指定版本策略、条件版本或待移除目录项。
        DeleteParams() : versioning_status(0), null_verid(false), olh_epoch(0), bilog_flags(0), remove_objs(NULL), high_precision_time(false), zones_trace(nullptr), abortmp(false), parts_accounted_size(0), check_objv(nullptr) {}
      } params;

      // 向上层报告本次删除涉及的版本和标记类型。
      struct DeleteResult {
        // 标识结果所指的版本是否为删除标记。
        bool delete_marker;
        // 返回本次操作涉及的版本标识。
        std::string version_id;

        // 默认没有删除标记结果。
        DeleteResult() : delete_marker(false) {}
      } result;

      // 先绑定目标，删除参数在发起操作前填写。
      explicit Delete(RGWRados::Object *_target) : target(_target) {}

      // 头缺失时可要求尽力清理，批量解除版本链接时可推迟逻辑头对象更新。
      int delete_obj(optional_yield y,
		     const DoutPrefixProvider* dpp,
		     bool log_op,
		     const bool force, // if head object missing, do a best effort
		     const bool skip_olh_obj_update // true for all deletes (except the last one) initiated by a multi-object delete op
        );
    }; // struct RGWRados::Object::Delete

    // 允许先发出头属性查询，稍后等待并解析清单。
    struct Stat {
      // 借用源对象查找缓存和头所在池。
      RGWRados::Object *source;

      // 异步操作直接填充这些结果，等待完成前须保持其有效。
      struct Result {
        // 标明结果属于哪个查询键。
        rgw_obj obj;
	// 有清单属性时保存解码后的布局。
	std::optional<RGWObjManifest> manifest;
        // 缓存命中取缓存大小，直接查询取底层头对象字节数。
        uint64_t size{0};
	// 用秒和纳秒保存修改时刻。
	struct timespec mtime {};
        // 接收扩展属性并供完成阶段解析清单。
        std::map<std::string, bufferlist> attrs;
      } result;

      // 保存异步查询从提交到等待所需的资源。
      struct State {
        // 绑定头对象所在池和定位键。
        librados::IoCtx io_ctx;
        // 缓存命中无需完成句柄，异步路径由等待方释放它。
        librados::AioCompletion *completion;
        // 保存查询结果码，供无异步请求时直接返回。
        int ret;

        // 初始没有在途操作。
        State() : completion(NULL), ret(0) {}
      } state;

      // 只绑定源，尚未开始查询。
      explicit Stat(RGWRados::Object *_source) : source(_source) {}

      // 缓存命中直接填结果，否则提交属性和大小查询，提交成功仍需等待。
      int stat_async(const DoutPrefixProvider *dpp);
      // 取得完成码并释放句柄，底层成功后才解析属性，不能重复释放。
      int wait(const DoutPrefixProvider *dpp);

    private:
      // 清单属性可缺省，存在但解码失败时返回输入输出错误。
      int finish(const DoutPrefixProvider *dpp);
    }; // struct RGWRados::Object::Stat
  }; // class RGWRados::Object

  // 桶级操作持有一份布局快照，供目录修改和分页列举使用。
  class Bucket {
    // 从所属后端取得索引服务及日志服务。
    RGWRados *store;
    // 重分片后可在本副本中刷新布局。
    RGWBucketInfo bucket_info;
    // 引用上方副本内的桶标识，避免维护两份实例号。
    rgw_bucket& bucket;
    // 列举时可限定只读一个索引分片。
    int shard_id;

  public:
    // 初始未指定单独分片，桶标识绑定到自有副本。
    Bucket(RGWRados *_store, const RGWBucketInfo& _bucket_info) : store(_store), bucket_info(_bucket_info), bucket(bucket_info.bucket),
                                                            shard_id(RGW_NO_SHARD) {}
    // 返回桶操作依赖的后端。
    RGWRados *get_store() { return store; }
    // 提供当前桶实例标识给分片定位流程。
    rgw_bucket& get_bucket() { return bucket; }
    // 允许索引操作更新这份桶信息。
    RGWBucketInfo& get_bucket_info() { return bucket_info; }

    // 切换桶实例标识后重新获取对应实例信息。
    int update_bucket_id(const std::string& new_bucket_id, const DoutPrefixProvider *dpp, optional_yield y);

    // 查询本次列举限定的分片。
    int get_shard_id() { return shard_id; }
    // 将后续操作限定到指定分片号。
    void set_shard_id(int id) {
      shard_id = id;
    }

    // 在一次目录变更中复用操作标签和分片，串起准备、完成或取消。
    class UpdateIndex {
      // 借用目标桶以便在重新定位时刷新布局。
      RGWRados::Bucket *target;
      // 目录待决项按此标签识别同一次修改。
      std::string optag;
      // 保存需要更新的对象键和版本。
      rgw_obj obj;
      // 携带版本操作等桶索引日志标志。
      uint16_t bilog_flags{0};
      // 缓存实际接收目录操作的分片。
      BucketShard bs;
      // 分片失效后必须重新解析布局。
      bool bs_initialized{false};
      // 无索引桶绕过目录准备、完成和取消。
      bool blind;
      // 只记录准备是否成功，不能用来判断名字已可列出。
      bool prepared{false};
      // 可选的区域传播记录供完成阶段写入同步日志。
      rgw_zone_set *zones_trace{nullptr};

      // 从当前桶实例重新计算分片并刷新目标桶的配置副本。
      int init_bs(const DoutPrefixProvider *dpp, optional_yield y) {
        // 传入桶信息输出地址，使后续操作能看到刚读出的布局。
        int r =
	  bs.init(target->get_bucket(), obj, &target->bucket_info, dpp, y);
        // 查询或打开失败时不发布分片引用。
        if (r < 0) {
          return r;
        }
        // 此后才可复用分片句柄。
        bs_initialized = true;
        return 0;
      }

      // 重分片可能改变键的归属，强制下一轮重新定位。
      void invalidate_bs() {
        bs_initialized = false;
      }

      // 分片消失时重新定位，重分片忙时等待后再尝试执行回调。
      int guard_reshard(const DoutPrefixProvider *dpp, const rgw_obj& obj_instance, BucketShard **pbs, std::function<int(BucketShard *)> call, optional_yield y);

    public:

      // 绑定桶和对象，实际访问前再选分片。
      UpdateIndex(RGWRados::Bucket *_target, const rgw_obj& _obj) : target(_target),
								    obj(_obj),
								    bs(target->get_store()) {
	// 无索引布局仍可写对象数据，目录步骤直接返回成功。
	blind = target->get_bucket_info().layout.current_index.layout.type == rgw::BucketIndexType::Indexless;
      }

      // 返回当前目录操作使用的分片，必要时先初始化。
      int get_bucket_shard(BucketShard **pbs, const DoutPrefixProvider *dpp, optional_yield y) {
        // 首次使用或旧布局失效后进入定位路径。
        if (!bs_initialized) {
          // 同时刷新桶信息以免继续使用旧布局。
          int r = init_bs(dpp, y);
          // 失败时不写输出指针，交给上层决定是否重试。
          if (r < 0) {
            return r;
          }
        }
        // 输出借用地址，重新初始化会改变其中的分片信息。
        *pbs = &bs;
        return 0;
      }

      // 为本次目录日志设置操作语义，例如标识版本变更。
      void set_bilog_flags(uint16_t flags) {
        bilog_flags = flags;
      }

      // 读取当前操作将传给索引日志的标志。
      int get_bilog_flags() {
        return bilog_flags;
      }

      // 借用请求的区域传播记录，异步提交时再保存所需内容。
      void set_zones_trace(rgw_zone_set *_zones_trace) {
        zones_trace = _zones_trace;
      }

      // 沿用非空写标签或生成标签，分片确认待决记录后才标为已准备。
      int prepare(const DoutPrefixProvider *dpp, RGWModifyOp, const std::string *write_tag, optional_yield y);
      // 用头对象的池号和版本异步提交目录更新，若还要写数据日志，返回码取自后一次调用。
      int complete(const DoutPrefixProvider *dpp, int64_t poolid, uint64_t epoch, uint64_t size,
                   uint64_t accounted_size, const ceph::real_time& ut,
                   const std::string& etag, const std::string& content_type,
                   const std::string& storage_class,
                   const ACLOwner& owner, RGWObjCategory category,
		   std::list<rgw_obj_index_key> *remove_objs,
		   optional_yield y,
		   const std::string *user_data = nullptr,
		   bool appendable = false,
                   bool log_op = true,
		   uint8_t restore_status = 0,
		   ceph::real_time restore_expiry_date = {});
      // 用已删除对象的修改时间构造目录删除操作，另按配置通知数据日志。
      int complete_del(const DoutPrefixProvider *dpp,
                       int64_t poolid, uint64_t epoch,
                       ceph::real_time& removed_mtime, /* mtime of removed object */
                       std::list<rgw_obj_index_key> *remove_objs,
                       optional_yield y,
                       bool log_op = true);
      // 按原标签取消待决修改，不能撤回已经成功的头对象写入。
      int cancel(const DoutPrefixProvider *dpp,
                 std::list<rgw_obj_index_key> *remove_objs,
                 optional_yield y,
                 bool log_op = true);

      // 返回内部标签地址，供乐观创建重试时识别同一待决项。
      const std::string *get_optag() { return &optag; }

      // 已准备时复用原操作，避免重试重复登记。
      bool is_prepared() { return prepared; }
    }; // class RGWRados::Bucket::UpdateIndex

    // 在桶索引结果上应用命名空间、版本和访问过滤并推进分页。
    class List {
    protected:
      // absolute maximum number of objects that
      // list_objects_(un)ordered can return
      // 每次有序或无序列举都受此条目数上限约束。
      static constexpr int64_t bucket_list_objects_absolute_max = 25000;

      // 借用目标桶以取得布局和可选的分片范围。
      RGWRados::Bucket *target;
      // 保存下一页起点，版本列举还需保留实例信息。
      rgw_obj_key next_marker;

      // 跨分片按键归并，按分隔符聚合公共前缀。
      int list_objects_ordered(const DoutPrefixProvider *dpp,
                               int64_t max,
			       std::vector<rgw_bucket_dir_entry> *result,
			       std::map<std::string, bool> *common_prefixes,
			       bool *is_truncated,
                               optional_yield y);
      // 逐分片推进，省去跨分片的全局排序。
      int list_objects_unordered(const DoutPrefixProvider *dpp,
                                 int64_t max,
				 std::vector<rgw_bucket_dir_entry> *result,
				 std::map<std::string, bool> *common_prefixes,
				 bool *is_truncated,
                                 optional_yield y);

    public:

      // 列表条件和游标在分页过程中共同限定可返回的条目。
      struct Params {
        // 只考虑匹配此前缀的对象名。
        std::string prefix;
        // 分隔符决定哪些后续路径折叠为公共前缀。
        std::string delim;
        // 从该键之后继续，版本列表还要区分实例。
        rgw_obj_key marker;
        // 遇到结束边界时不再向后返回条目。
        rgw_obj_key end_marker;
        // 指定要枚举的对象命名空间。
        std::string ns;
        // 开启时排除其他命名空间的内部对象。
        bool enforce_ns;
	// 按访问过滤规则筛选候选对象。
	rgw::AccessListFilter access_list_filter;
	// 对匹配的名字即使没有待决项也核查底层状态。
	RGWBucketListNameFilter force_check_filter;
        // 开启时允许返回历史版本和删除标记。
        bool list_versions;
	// 明确允许时才能放弃跨分片的全局顺序。
	bool allow_unordered;

        // 默认限定命名空间、只列当前可见对象并按键排序。
        Params() :
	  enforce_ns(true),
	  list_versions(false),
	  allow_unordered(false)
	{}
      } params;

      // 绑定桶后再填写本次列举条件。
      explicit List(RGWRados::Bucket *_target) : target(_target) {}

      // 按调用方的顺序要求选择算法，直接传回该路径的错误和分页结果。
      int list_objects(const DoutPrefixProvider *dpp, int64_t max,
		       std::vector<rgw_bucket_dir_entry> *result,
		       std::map<std::string, bool> *common_prefixes,
		       bool *is_truncated,
                       optional_yield y) {
	// 无序列举须由调用方明确选择。
	if (params.allow_unordered) {
	  // 把本页上限、输出容器和截断标志交给逐分片路径。
	  return list_objects_unordered(dpp, max, result, common_prefixes,
					is_truncated, y);
	} else {
	  // 默认使用有序归并以维持跨分片的名字顺序。
	  return list_objects_ordered(dpp, max, result, common_prefixes,
				      is_truncated, y);
	}
      }
      // 取回列举过程实际推进到的键，供下一页续读。
      rgw_obj_key& get_next_marker() {
        return next_marker;
      }
    }; // class RGWRados::Bucket::List
  }; // class RGWRados::Bucket

  // 从清单定位指定分段，返回段数、偏移及段对象状态，可选择预读。
  static int get_part_obj_state(const DoutPrefixProvider* dpp, optional_yield y,
		       RGWRados* store, RGWBucketInfo& bucket_info,
		       RGWObjectCtx* rctx, RGWObjManifest* manifest,
		       int part_num, int* parts_count,
		       uint64_t* part_offset_out, bool prefetch,
		       RGWObjState** pstate, RGWObjManifest** pmanifest);

  // 按前缀和分隔符列举到末尾，再把最后一项交给调用方。
  int on_last_entry_in_listing(const DoutPrefixProvider *dpp,
                               RGWBucketInfo& bucket_info,
                               const std::string& obj_prefix,
                               const std::string& obj_delim,
                               std::function<int(const rgw_bucket_dir_entry&)> handler, optional_yield y);

  // 判断桶是否配置了可用的旧版本保存位置。
  bool swift_versioning_enabled(const RGWBucketInfo& bucket_info) const;

  // 覆盖前把旧对象复制到配置的版本桶。
  int swift_versioning_copy(RGWObjectCtx& obj_ctx,              /* in/out */
                            const ACLOwner& owner,              /* in */
                            const rgw_user& remote_user,        /* in */
                            RGWBucketInfo& bucket_info,         /* in */
                            const rgw_obj& obj,                 /* in */
                            const DoutPrefixProvider *dpp,      /* in */
                            optional_yield y);                  /* in */
  // 从版本桶恢复先前对象，另用输出标志报告是否实际恢复。
  int swift_versioning_restore(RGWObjectCtx& obj_ctx,           /* in/out */
                               const ACLOwner& owner,           /* in */
                               const rgw_user& remote_user,     /* in */
                               RGWBucketInfo& bucket_info,      /* in */
                               rgw_obj& obj,                    /* in/out */
                               bool& restored,                  /* out */
                               const DoutPrefixProvider *dpp, optional_yield y);  /* in */
  // 通过源读取操作向远端目标传输对象及其属性。
  int copy_obj_to_remote_dest(const DoutPrefixProvider *dpp,
                              RGWObjState *astate,
                              std::map<std::string, bufferlist>& src_attrs,
                              RGWRados::Object::Read& read_op,
                              const rgw_user& user_id,
                              const rgw_obj& dest_obj,
                              ceph::real_time *mtime, optional_yield y);

  // 指定复制时如何组合源属性与请求提供的属性。
  enum AttrsMod {
    // 以源属性为基础，保留请求显式提供的标签集。
    ATTRSMOD_NONE    = 0,
    // 采用请求属性，缺失的实体标签、尾段标签和标签集可从源补回。
    ATTRSMOD_REPLACE = 1,
    // 保留源属性中未冲突的键，同名键采用请求值。
    ATTRSMOD_MERGE   = 2
  };

  // 为启用数据缓存的读取路径提供缓存实例。
  D3nDataCache* d3n_data_cache{nullptr};

  // 重新写入现有对象以更新其存储布局。
  int rewrite_obj(RGWBucketInfo& dest_bucket_info, const rgw_obj& obj, const DoutPrefixProvider *dpp, optional_yield y);
  // 从现有对象信息重新建立对应的目录记录。
  int reindex_obj(rgw::sal::Driver* driver,
		  RGWBucketInfo& dest_bucket_info,
		  const rgw_obj& obj,
		  const DoutPrefixProvider* dpp,
		  optional_yield y);

  // 在读取远端正文前查询源版本、大小、修改时间及条件匹配结果。
  int stat_remote_obj(const DoutPrefixProvider *dpp,
               RGWObjectCtx& obj_ctx,
               const rgw_owner* user_id,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& src_obj,
               const RGWBucketInfo *src_bucket_info,
               real_time *src_mtime,
               uint64_t *psize,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               std::map<std::string, bufferlist> *pattrs,
               std::map<std::string, std::string> *pheaders,
               std::string *version_id,
               std::string *ptag,
               std::string *petag, optional_yield y);

  // 从来源区域拉取数据，分别检查源与目标条件，再让过滤器选择目标放置。
  int fetch_remote_obj(RGWObjectCtx& dest_obj_ctx,
                       const rgw_owner* user_id,
                       const rgw_user* perm_check_uid,
                       req_info *info,
                       const rgw_zone_id& source_zone,
                       const rgw_obj& dest_obj,
                       const rgw_obj& src_obj,
                       RGWBucketInfo& dest_bucket_info,
                       RGWBucketInfo *src_bucket_info,
		       std::optional<rgw_placement_rule> dest_placement,
                       ceph::real_time *src_mtime,
                       ceph::real_time *mtime,
                       const ceph::real_time *mod_ptr,
                       const ceph::real_time *unmod_ptr,
                       bool high_precision_time,
                       const char *if_match,
                       const char *if_nomatch,
                       const char *dest_if_match,
                       const char *dest_if_nomatch,
                       AttrsMod attrs_mod,
                       bool copy_if_newer,
                       rgw::sal::Attrs& attrs,
                       RGWObjCategory category,
                       std::optional<uint64_t> olh_epoch,
		       ceph::real_time delete_at,
                       std::string *ptag,
                       std::string *petag,
                       void (*progress_cb)(off_t, void *),
                       void *progress_data,
                       const req_context& rctx,
                       RGWFetchObjFilter *filter,
                       bool stat_follow_olh,
                       const rgw_obj& stat_dest_obj,
                       std::optional<rgw_zone_set_entry> source_trace_entry,
                       rgw_zone_set *zones_trace = nullptr,
                       std::optional<uint64_t>* bytes_transferred = 0,
                       bool keep_tags = true);
  // 复制时分别保留源和目标上下文，按位置与布局决定远端传输、复用尾段或重写。
  /**
   * Copy an object.
   * dest_obj: the object to copy into
   * src_obj: the object to copy from
   * attrs: usage depends on attrs_mod parameter
   * attrs_mod: the modification mode of the attrs, may have the following values:
   *            ATTRSMOD_NONE - the attributes of the source object will be
   *                            copied without modifications, attrs parameter is ignored;
   *            ATTRSMOD_REPLACE - new object will have the attributes provided by attrs
   *                               parameter, source object attributes are not copied;
   *            ATTRSMOD_MERGE - any conflicting meta keys on the source object's attributes
   *                             are overwritten by values contained in attrs parameter.
   * Returns: 0 on success, -ERR# otherwise.
   */
  int copy_obj(RGWObjectCtx& src_obj_ctx,
               RGWObjectCtx& dest_obj_ctx,
               const ACLOwner& owner, // owner of destination object
               const rgw_user& remote_user, // uid for fetch_remote_obj() auth
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& dest_obj,
               const rgw_obj& src_obj,
               RGWBucketInfo& dest_bucket_info,
               RGWBucketInfo& src_bucket_info,
               const rgw_placement_rule& dest_placement,
               ceph::real_time *src_mtime,
               ceph::real_time *mtime,
               const ceph::real_time *mod_ptr,
               const ceph::real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               AttrsMod attrs_mod,
               bool copy_if_newer,
               std::map<std::string, bufferlist>& attrs,
               RGWObjCategory category,
               uint64_t olh_epoch,
	       ceph::real_time delete_at,
               std::string *version_id,
               std::string *ptag,
               std::string *petag,
               void (*progress_cb)(off_t, void *),
               void *progress_data,
               rgw::sal::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               jspan_context& trace,
               int copy_self_attempt = 0);

  // 需要实际搬运数据时从源读到给定末端，再由目标写入器提交并报告取消状态。
  int copy_obj_data(RGWObjectCtx& obj_ctx,
               const ACLOwner& owner,
               RGWBucketInfo& dest_bucket_info,
               const rgw_placement_rule& dest_placement,
	       RGWRados::Object::Read& read_op, off_t end,
               const rgw_obj& dest_obj,
	       ceph::real_time *mtime,
	       ceph::real_time set_mtime,
               std::map<std::string, bufferlist>& attrs,
               uint64_t olh_epoch,
	       ceph::real_time delete_at,
               std::string *petag,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               rgw::sal::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               uint64_t src_accounted_size = 0,
               bool log_op = true,
               bool *pcanceled = nullptr,
               bool apply_default_retention = true);

  // 生命周期转换按目标放置规则重写对象并保留指定修改时间。
  int transition_obj(RGWObjectCtx& obj_ctx,
                     RGWBucketInfo& bucket_info,
                     rgw_obj obj,
                     const rgw_placement_rule& placement_rule,
                     const real_time& mtime,
                     uint64_t olh_epoch,
                     const DoutPrefixProvider *dpp,
                     optional_yield y,
                     bool log_op = true);
  // 从云分层恢复对象，返回是否仍在进行和恢复大小，可按天指定保留期限。
int restore_obj_from_cloud(RGWLCCloudTierCtx& tier_ctx,
                             RGWObjectCtx& obj_ctx,
                             RGWBucketInfo& dest_bucket_info,
                             const rgw_obj& dest_obj,
                             RGWObjTier& tier_config,
                             std::optional<uint64_t> days,
			     bool& in_progress,
			     uint64_t& size,
                             const DoutPrefixProvider *dpp,
                             optional_yield y);

  // 删除桶前检查是否还有阻止删除的索引条目。
  int check_bucket_empty(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, optional_yield y);

  // 持久化桶删除标记，供后续阶段识别删除中的桶。
  int store_delete_bucket_info_flag(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, optional_yield y, const DoutPrefixProvider *dpp);

  // 默认先核实桶为空，再按元数据版本约束删除。
  /**
   * Delete a bucket.
   * bucket: the name of the bucket to delete
   * Returns 0 on success, -ERR# otherwise.
   */
  int delete_bucket(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp, bool check_empty = true);

  // 向量桶按独立路径删除，使用版本跟踪器约束元数据变更。
  int delete_vector_bucket(RGWBucketInfo& bucket_info, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp);

  // 通知元数据同步线程优先检查发生变化的分片。
  void wakeup_meta_sync_shards(std::set<int>& shard_ids);

  // 按来源区域找到同步线程，再按分片传递变更集合。
  void wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& entries);

  // 查询当前元数据同步管理器，线程未运行时可能为空。
  RGWMetaSyncStatusManager* get_meta_sync_manager();
  // 仅返回指定来源区域对应的数据同步管理器。
  RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone);

  // 修改桶所有者时使用新的访问控制所有者信息。
  int set_bucket_owner(rgw_bucket& bucket, ACLOwner& owner, const DoutPrefixProvider *dpp, optional_yield y);
  // 批量启用或暂停桶，开关为真时恢复启用。
  int set_buckets_enabled(std::vector<rgw_bucket>& buckets, bool enabled, const DoutPrefixProvider *dpp, optional_yield y);
  // 查询操作返回码与桶是否暂停通过不同位置传回。
  int bucket_suspended(const DoutPrefixProvider *dpp, rgw_bucket& bucket, bool *suspended, optional_yield y);

  // 按版本策略组织删除参数，可附带过期条件及跨区域传播记录。
  /** Delete an object.*/
  int delete_obj(const DoutPrefixProvider *dpp,
		 RGWObjectCtx& obj_ctx,
		 const RGWBucketInfo& bucket_info,
		 const rgw_obj& obj,
		 int versioning_status, optional_yield y,  // versioning flags defined in enum RGWBucketFlags
		 bool null_verid,
		 uint16_t bilog_flags = 0,
		 const ceph::real_time& expiration_time = ceph::real_time(),
		 rgw_zone_set *zones_trace = nullptr,
                 bool log_op = true,
                 const bool force = false, // if head object missing, do a best effort
                 const bool skip_olh_obj_update = false); // true for all deletes (except the last one) initiated by a multi-object delete op

  // 按原始地址直接删除底层对象，不经逻辑版本选择。
  int delete_raw_obj(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, optional_yield y);

  // 仅清理目录记录，不能据此判定正文已经删除。
  /** Remove an object from the bucket index */
  int delete_obj_index(const rgw_obj& obj, ceph::real_time mtime,
		       const DoutPrefixProvider *dpp, optional_yield y);

  // 将单个属性封装为批量属性更新请求。
  /**
   * Set an attr on an object.
   * bucket: name of the bucket holding the object
   * obj: name of the object to set the attr on
   * name: the attr to set
   * bl: the contents of the attr
   * Returns: 0 on success, -ERR# otherwise.
   */
  int set_attr(const DoutPrefixProvider *dpp, RGWObjectCtx* ctx, RGWBucketInfo& bucket_info, const rgw_obj& obj, const char *name, bufferlist& bl, optional_yield y);

  // 在一次更新中设置和移除扩展属性，并按需记录目录变更。
  int set_attrs(const DoutPrefixProvider *dpp, RGWObjectCtx* ctx, RGWBucketInfo& bucket_info, const rgw_obj& obj,
                        std::map<std::string, bufferlist>& attrs,
                        std::map<std::string, bufferlist>* rmattrs,
                        optional_yield y,
                        bool log_op);

  // 逻辑头竞争返回需重读时总共最多尝试五次，仍冲突则报告服务不可用。
  int get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *rctx,
                    RGWBucketInfo& bucket_info, const rgw_obj& obj,
                    RGWObjStateManifest** psm, bool follow_olh,
                    optional_yield y, bool assume_noent = false,
                    const rgw_placement_rule *placement_rule = nullptr);

  // 分开返回请求缓存中的状态和可选清单，成功但没有清单时输出空指针。
  int get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *rctx,
                    RGWBucketInfo& bucket_info, const rgw_obj& obj,
                    RGWObjState** pstate, RGWObjManifest** pmanifest,
                    bool follow_olh, optional_yield y,
                    bool assume_noent = false);

  // 回调同时接收逻辑偏移、原始对象内偏移、字节数及是否属于头对象。
  using iterate_obj_cb = int (*)(const DoutPrefixProvider*, const rgw_raw_obj&, off_t, off_t,
                                 off_t, bool, RGWObjState*, void*);

  // 依据清单和单块上限切分读取闭区间，逐段调用回调。
  int iterate_obj(const DoutPrefixProvider *dpp, RGWObjectCtx& ctx, RGWBucketInfo& bucket_info,
                  const rgw_obj& obj, off_t ofs, off_t end,
                  uint64_t max_chunk_size, iterate_obj_cb cb, void *arg,
                  optional_yield y);

  // 根据已读状态把原子比较条件追加到底层操作。
  int append_atomic_test(const DoutPrefixProvider *dpp, const RGWObjState* astate, librados::ObjectOperation& op);

  // 处理一个原始读取区间，头数据可利用预读结果，其余交给异步读取。
  virtual int get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                         const rgw_raw_obj& read_obj, off_t obj_ofs,
                         off_t read_ofs, off_t len, bool is_head_obj,
                         RGWObjState *astate, void *arg);

  // 直接查询底层对象的大小、时间和属性，不建立请求缓存条目。
  /**
   * a simple object read without keeping state
   */

  int raw_obj_stat(const DoutPrefixProvider *dpp,
                   rgw_raw_obj& obj, uint64_t *psize, ceph::real_time *pmtime, uint64_t *epoch,
                   std::map<std::string, bufferlist> *attrs, bufferlist *first_chunk,
                   RGWObjVersionTracker *objv_tracker, optional_yield y);

  // 解析头对象引用后执行调用方组装的写操作。
  int obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, librados::ObjectWriteOperation&& op, optional_yield y);
  // 在同一寻址规则下执行头对象读操作。
  int obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, librados::ObjectReadOperation&& op, optional_yield y);

  // 回调遇到分片缺失或重分片忙时重新定位，其他错误直接交还调用方。
  int guard_reshard(const DoutPrefixProvider *dpp,
                    BucketShard *bs,
		    const rgw_obj& obj_instance,
		    RGWBucketInfo& bucket_info,
		    std::function<int(BucketShard *)> call, optional_yield y);
  /* clear the progress flag when reshard failed */
  // 检查记录增量阶段是否仍在推进，必要时进入重分片恢复流程。
  int check_reshard_logrecord_status(RGWBucketInfo& bucket_info, optional_yield y,
                                     const DoutPrefixProvider *dpp);
  // 尝试取得桶重分片锁，未取得时更新下次判断的时间基准，取得后才恢复中断的布局。
  int recover_reshard_logrecord(RGWBucketInfo& bucket_info,
                                     std::map<std::string, bufferlist>& bucket_attrs,
                                     optional_yield y,
                                     const DoutPrefixProvider *dpp);
  // 等待重分片完成并更新桶信息，仍忙时由外层决定是否重试。
  int block_while_resharding(RGWRados::BucketShard *bs,
                             const rgw_obj& obj_instance,
			     RGWBucketInfo& bucket_info,
                             optional_yield y,
                             const DoutPrefixProvider *dpp);

  // 给操作追加逻辑头标签相等条件，避免覆写已换代的逻辑头。
  void bucket_index_guard_olh_op(const DoutPrefixProvider *dpp, RGWObjState& olh_state, librados::ObjectOperation& op);
  // 链接失败时尝试移除本次标签对应的待决属性。
  void olh_cancel_modification(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, const std::string& op_tag, optional_yield y);
  // 将独占创建冲突转换成并发修改信号，让上层重新读取逻辑头。
  int olh_init_modification(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, std::string *op_tag, optional_yield y);
  // 按当前状态建立或校验逻辑头，并写入带时间的待决属性。
  int olh_init_modification_impl(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, std::string *op_tag, optional_yield y);
  // 在桶索引中链接目标实例或删除标记，后续再向头对象重放变更。
  int bucket_index_link_olh(const DoutPrefixProvider *dpp,
                            RGWBucketInfo& bucket_info, RGWObjState& olh_state,
                            const rgw_obj& obj_instance, bool delete_marker,
                            const std::string& op_tag, struct rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch,
                            ceph::real_time unmod_since, bool high_precision_time,
			    optional_yield y,
                            rgw_zone_set *zones_trace = nullptr,
                            bool log_data_change = false);
  // 在重分片保护下请求索引刷新指定实例。
  int bucket_index_refresh_instance(const DoutPrefixProvider *dpp,
                                    RGWBucketInfo& bucket_info,
                                    const rgw_obj& obj_instance,
                                    optional_yield y);
  // 按操作标签和逻辑头标签解除指定版本的索引链接。
  int bucket_index_unlink_instance(const DoutPrefixProvider *dpp,
                                   RGWBucketInfo& bucket_info,
                                   const rgw_obj& obj_instance,
                                   const std::string& op_tag, const std::string& olh_tag,
                                   uint64_t olh_epoch, optional_yield y,
                                   uint16_t bilog_flags,
                                   rgw_zone_set *zones_trace = nullptr,
                                   bool log_op = true);
  // 从版本游标之后分批读取逻辑头变更日志，按版本归组返回。
  int bucket_index_read_olh_log(const DoutPrefixProvider *dpp,
                                RGWBucketInfo& bucket_info, RGWObjState& state,
                                const rgw_obj& obj_instance, uint64_t ver_marker,
                                std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> > *log, bool *is_truncated, optional_yield y);
  // 清理已应用到指定版本的逻辑头日志。
  int bucket_index_trim_olh_log(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, RGWObjState& obj_state, const rgw_obj& obj_instance, uint64_t ver, optional_yield y);
  // 按标签清除索引侧的逻辑头记录，防止误清并发建立的新记录。
  int bucket_index_clear_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const std::string& olh_tag, const rgw_obj& obj_instance, optional_yield y);
  // 按版本应用一批链接和移除记录，回填最后处理的版本供续读。
  int apply_olh_log(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx, RGWObjState& obj_state,
		    RGWBucketInfo& bucket_info, const rgw_obj& obj,
                    bufferlist& obj_tag, std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> >& log,
                    uint64_t *plast_ver, optional_yield y, bool null_verid,
		    rgw_zone_set *zones_trace = nullptr,
		    bool log_op = true,
		    const bool force = false);
  // 逐页读取并应用索引日志，任一阶段失败就停止推进游标。
  int update_olh(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx, RGWObjState *state,
		 RGWBucketInfo& bucket_info, const rgw_obj& obj, optional_yield y,
		 rgw_zone_set *zones_trace = nullptr, bool null_verid = false,
		 bool log_op = true, const bool force = false);
  // 先取得逻辑头的存储引用，再按标签和版本执行清理。
  int clear_olh(const DoutPrefixProvider *dpp,
                RGWObjectCtx& obj_ctx,
                const rgw_obj& obj,
                RGWBucketInfo& bucket_info,
                const std::string& tag,
                const uint64_t ver,
                optional_yield y);
  // 先登记待决属性再链接索引，标签冲突时尝试修复并重读，默认还会重放到头对象。
  // 链接前竞争超过重试上限返回输入输出错误，链接后重放被并发更新取消则按成功收尾。
  int set_olh(const DoutPrefixProvider *dpp,
	      RGWObjectCtx& obj_ctx,
	      RGWBucketInfo& bucket_info,
	      const rgw_obj& target_obj,
	      bool delete_marker,
	      rgw_bucket_dir_entry_meta *meta,
              uint64_t olh_epoch,
	      ceph::real_time unmod_since,
	      bool high_precision_time,
              optional_yield y,
	      rgw_zone_set *zones_trace = nullptr,
	      bool log_data_change = false,
	      bool skip_olh_obj_update = false); // can skip the OLH object update if, for example, repairing index
  // 以索引侧记录为依据重建不一致的逻辑头属性。
  int repair_olh(const DoutPrefixProvider *dpp, RGWObjState* state, const RGWBucketInfo& bucket_info,
                 const rgw_obj& obj, optional_yield y);
  // 解除版本链接后可推迟头对象重放，便于合并同名对象的批量删除。
  int unlink_obj_instance(const DoutPrefixProvider *dpp,
			  RGWObjectCtx& obj_ctx, RGWBucketInfo& bucket_info,
			  const rgw_obj& target_obj,
                          uint64_t olh_epoch, optional_yield y,
			  uint16_t bilog_flags, bool null_verid,
			  rgw_zone_set *zones_trace = nullptr,
			  bool log_op = true, const bool force = false, const bool skip_olh_obj_update = false);

  // 从待决属性中分离已超时的项，剩余项用于判断是否需要重放。
  void check_pending_olh_entries(const DoutPrefixProvider *dpp, std::map<std::string, bufferlist>& pending_entries, std::map<std::string, bufferlist> *rm_pending_entries);
  // 在逻辑头上删除选中的待决属性，避免下次继续触发恢复。
  int remove_olh_pending_entries(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, std::map<std::string, bufferlist>& pending_attrs, optional_yield y);
  // 读取当前版本前处理待决项，已链接版本遇重放竞争可要求重读，删除标记返回不存在。
  int follow_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, RGWObjectCtx& ctx, RGWObjState *state, const rgw_obj& olh_obj, rgw_obj *target, optional_yield y);
  // 取回逻辑头记录本身，调用方可检查目标和删除标志。
  int get_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw_obj& obj, RGWOLHInfo *olh, optional_yield y);

  // 给目标键填入新生成的版本实例名。
  void gen_rand_obj_instance_name(rgw_obj_key *target_key);
  // 对完整对象只更新其键中的版本部分。
  void gen_rand_obj_instance_name(rgw_obj *target);

  // 提交原始对象追加后立即释放本地完成句柄，返回值只反映提交阶段。
  int append_async(const DoutPrefixProvider *dpp, rgw_raw_obj& obj, size_t size, bufferlist& bl);

public:
  // 调用方须传入本后端的有效对象上下文。
  void set_atomic(void *ctx, const rgw_obj& obj, bool atomic) {
    RGWObjectCtx *rctx = static_cast<RGWObjectCtx *>(ctx);
    // 按对象键设置后续访问是否校验原子条件。
    rctx->set_atomic(obj, atomic);
  }
  // 将抽象上下文还原成请求的对象状态表。
  void set_prefetch_data(void *ctx, const rgw_obj& obj) {
    RGWObjectCtx *rctx = static_cast<RGWObjectCtx *>(ctx);
    // 标记下一次状态查询需要预读头数据。
    rctx->set_prefetch_data(obj);
  }
  // 在本请求内记录待写数据的压缩状态。
  void set_compressed(void *ctx, const rgw_obj& obj) {
    RGWObjectCtx *rctx = static_cast<RGWObjectCtx *>(ctx);
    // 仅更新对应对象的标志，此处不执行压缩。
    rctx->set_compressed(obj);
  }
  // 解码访问策略以提取目录项需要的所有者。
  int decode_policy(const DoutPrefixProvider *dpp, bufferlist& bl, ACLOwner *owner);
  // 从指定布局的分片头汇总分类统计、版本和日志进度。
  int get_bucket_stats(const DoutPrefixProvider *dpp, optional_yield y,
                       RGWBucketInfo& bucket_info, const rgw::bucket_index_layout_generation& idx_layout, int shard_id, std::string *bucket_ver, std::string *master_ver,
      std::map<RGWObjCategory, RGWStorageStats>& stats, std::string *max_marker, bool* syncstopped = NULL);
  // 部分分片已提交而后续提交失败时解除上层回调，调用方应检查立即返回的错误。
  int get_bucket_stats_async(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw::bucket_index_layout_generation& idx_layout, int shard_id, boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb);

  // 写入桶实例元数据，独占模式下已有实例不能被直接覆盖。
  int put_bucket_instance_info(RGWBucketInfo& info, bool exclusive, ceph::real_time mtime, const std::map<std::string, bufferlist> *pattrs, const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl);
  /* xxx dang obj_ctx -> svc */
  // 按元数据键取得桶实例，可同时带回修改时间和属性。
  int get_bucket_instance_info(const std::string& meta_key, RGWBucketInfo& info, ceph::real_time *pmtime, std::map<std::string, bufferlist> *pattrs, optional_yield y, const DoutPrefixProvider *dpp);
  // 用桶实例标识定位元数据，供索引分片重新初始化。
  int get_bucket_instance_info(const rgw_bucket& bucket, RGWBucketInfo& info, ceph::real_time *pmtime, std::map<std::string, bufferlist> *pattrs, optional_yield y, const DoutPrefixProvider *dpp);

  // 将租户和桶名组合成桶入口键。
  static void make_bucket_entry_name(const std::string& tenant_name, const std::string& bucket_name, std::string& bucket_entry);

  // 从租户和桶名解析当前桶实例，按需取回扩展属性。
  int get_bucket_info(RGWServices *svc,
		      const std::string& tenant_name, const std::string& bucket_name,
		      RGWBucketInfo& info,
		      ceph::real_time *pmtime, optional_yield y,
                      const DoutPrefixProvider *dpp, RGWBucketCtl* bucket_ctl, std::map<std::string, bufferlist> *pattrs = NULL);

  // 借用桶通知主题的关联缓存。
  RGWChainedCacheImpl_bucket_topics_entry *get_topic_cache() { return topic_cache; }

  // 刷新时清除旧实例号并携带已读版本，避免被旧实例地址固定住。
  // Returns 0 on successful refresh. Returns error code if there was
  // an error or the version stored on the OSD is the same as that
  // presented in the BucketInfo structure.
  //
  int try_refresh_bucket_info(RGWBucketInfo& info,
			      ceph::real_time *pmtime,
                              const DoutPrefixProvider *dpp, optional_yield y,
			      std::map<std::string, bufferlist> *pattrs, RGWBucketCtl* bucket_ctl);

  // 先保存实例信息，首次创建或显式要求时再建立桶入口。
  int put_linked_bucket_info(RGWBucketInfo& info, bool exclusive, ceph::real_time mtime, obj_version *pep_objv,
			     const std::map<std::string, bufferlist> *pattrs, bool create_entry_point,
                             const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl);

  // 在分片上登记操作标签和变更类型，等待准备结果后才可写头。
  int cls_obj_prepare_op(const DoutPrefixProvider *dpp, BucketShard& bs, RGWModifyOp op, std::string& tag, rgw_obj& obj,
                         optional_yield y);
  // 队列日志刷出失败则不提交目录操作，异步提交后仅重分片忙错误由完成管理器排队重试。
  // 完成回调可能先于提交函数返回，释放本地完成句柄后不能再访问回调参数。
  template <class CLSRGWBucketModifyOpT>
  int cls_obj_complete_op(const DoutPrefixProvider* dpp, const RGWBucketInfo& bucket_info,
                          BucketShard& bs, const rgw_obj& obj, std::string& tag,
                          int64_t pool, uint64_t epoch,
                          rgw_bucket_dir_entry& ent, RGWObjCategory category,
                          std::list<rgw_obj_index_key>* remove_objs,
                          uint16_t bilog_flags, optional_yield y,
                          rgw_zone_set* zones_trace = nullptr, bool log_op = true);
  // 提交新增或覆盖目录项的操作，携带头版本和两种大小。
  int cls_obj_complete_add(const DoutPrefixProvider* dpp, const RGWBucketInfo& bucket_info,
                           BucketShard& bs, const rgw_obj& obj, std::string& tag,
                           int64_t pool, uint64_t epoch, rgw_bucket_dir_entry& ent,
                           RGWObjCategory category, std::list<rgw_obj_index_key>* remove_objs,
                           uint16_t bilog_flags, optional_yield y,
                           rgw_zone_set* zones_trace = nullptr, bool log_op = true);
  // 提交目录删除，保留被删对象的修改时间供日志使用。
  int cls_obj_complete_del(const DoutPrefixProvider* dpp, const RGWBucketInfo& bucket_info,
                           BucketShard& bs, std::string& tag,
                           int64_t pool, uint64_t epoch, rgw_obj& obj,
                           ceph::real_time& removed_mtime,
                           std::list<rgw_obj_index_key>* remove_objs,
                           uint16_t bilog_flags, optional_yield y,
                           rgw_zone_set* zones_trace = nullptr, bool log_op = true);
  // 按标签结束待决操作而不发布新的对象元数据。
  int cls_obj_complete_cancel(const DoutPrefixProvider* dpp, const RGWBucketInfo& bucket_info,
                              BucketShard& bs, std::string& tag, rgw_obj& obj,
                              std::list<rgw_obj_index_key>* remove_objs,
                              uint16_t bilog_flags, optional_yield y,
                              rgw_zone_set* zones_trace = nullptr, bool log_op = true);

  // 按当前日志代次复用队列实例，每次请求另建一批待写日志。
  // create a FIFO bilog batch writer for the active log generation of
  // bucket_info.  The shard OIDs are derived from the current FIFO log
  // layout stored in bucket_info.layout.logs.
  RGWBILogUpdateBatch get_or_create_fifo_bilog_batch(
      const DoutPrefixProvider* dpp,
      const RGWBucketInfo& bucket_info);

  // 统一选择日志写入位置，避免同一操作既写索引内日志又写外部队列。
  // dispatch bilog recording + optional bucket-index op for a single request.
  //
  // CLSRGWBucketModifyOpT == void:
  //   is called as func(bilog_handler)
  //   — used when only a bilog entry needs to be written without a CLS op
  //     (e.g. apply_olh_log replay, check_disk_state reconciliation).
  //
  // CLSRGWBucketModifyOpT != void:
  //   is called as func(op_issuer, bilog_handler)
  //   — used for normal bucket-index write operations; args are forwarded
  //     to the OpIssuer constructor.
  //
  // backend selection:
  //   InIndex log (or no log) + log_data=true  → OpIssuer(log_data=true)  + BILogNopHandler
  //   FIFO log               + log_data=true  → OpIssuer(log_data=false) + RGWBILogUpdateBatch
  //   any                    + log_data=false → OpIssuer(log_data=false) + BILogNopHandler
  template <class CLSRGWBucketModifyOpT, class F, class... Args>
  int with_bilog(const DoutPrefixProvider* dpp,
                 F&& func,
                 const RGWBucketInfo& bucket_info,
                 bool log_op,
                 Args&&... args)
  {
    ldpp_dout(dpp, 20) << __func__
                       << ": log_op=" << log_op
                       << " need_to_log_data=" << svc.zone->need_to_log_data()
                       << dendl;

    // 本次操作和区域策略都允许时才请求记录数据变更。
    const bool log_data = log_op && svc.zone->need_to_log_data();
    // 未配置日志代次或最新代不是队列布局时沿用索引内路径。
    const bool is_inindex =
      bucket_info.layout.logs.empty() ||
      bucket_info.layout.logs.back().layout.type != rgw::BucketLogType::FIFO;
    // suppress fifo bilog entries when sync is disabled.
    // datasync_flag_enabled() reflects the bucket-info flag set by
    // "bucket sync disable".
    // 桶级同步开关额外约束外部队列写入。
    const bool fifo_sync_enabled = bucket_info.datasync_flag_enabled();

    // 仅补记日志的调用没有索引操作可发，回调只接收日志处理器。
    if constexpr (std::is_same_v<CLSRGWBucketModifyOpT, void>) {
      // bilog-only variant: lambda receives only a bilog handler.
      // 只有需要记日志且桶允许同步的队列布局才创建批次。
      if (log_data && !is_inindex && fifo_sync_enabled) {
        // 为当前桶的活动日志代次取得批次。
        auto batch = get_or_create_fifo_bilog_batch(dpp, bucket_info);
        // 由调用者决定添加哪些记录及何时刷出。
        std::forward<F>(func)(batch);
      } else {
        // 其他布局或禁用同步时无需另写队列。
        BILogNopHandler nop;
        // 仍执行回调，让其中的非日志工作按原路径完成。
        std::forward<F>(func)(nop);
      }
      // 此分支固定返回成功，回调的返回值不会透传。
      return 0;
    } else {
      // full variant: lambda receives (op_issuer, bilog_handler).
      // 同时修改索引时按当前布局决定由谁记录日志。
      if (is_inindex) {
        // InIndex or no-log: OpIssuer writes its own bilog. FIFO is NOP.
        // 把记日志开关交给索引类方法。
        CLSRGWBucketModifyOpT op_issuer{log_data, std::forward<Args>(args)...};
        // 外部处理器留空，避免重复记账。
        BILogNopHandler nop;
        // 把实际索引操作的返回码交还上层。
        return std::forward<F>(func)(op_issuer, nop);
      // 队列布局同时满足请求、区域和桶的日志条件时单独写队列。
      } else if (log_data && fifo_sync_enabled) {
        // fifo log, sync enabled. OpIssuer must not write in-index bilog.
        // 关闭存储端的索引内日志，目录修改仍会执行。
        CLSRGWBucketModifyOpT op_issuer{false, std::forward<Args>(args)...};
        // 取得本次操作专用的日志批次。
        auto batch = get_or_create_fifo_bilog_batch(dpp, bucket_info);
        // 回调协调批次刷出和索引提交，错误由此返回。
        return std::forward<F>(func)(op_issuer, batch);
      } else {
        // fifo log with logging disabled, or sync disabled: CLS op proceeds
        // normally but no fifo entry is written.  op_issuer always gets
        // log_op=false for fifo so the OSD never writes omap bilog entries.
        // 队列日志被禁用时仍禁止回退到索引内记日志。
        CLSRGWBucketModifyOpT op_issuer{false, std::forward<Args>(args)...};
        // 空处理器使批次追加和刷出均不产生队列写入。
        BILogNopHandler nop;
        // 保留目录更新并传回其结果。
        return std::forward<F>(func)(op_issuer, nop);
      }
    }
  }

  // 按索引键有序保存跨分片归并后的目录项。
  using ent_map_t =
    boost::container::flat_map<std::string, rgw_bucket_dir_entry>;

  // 有序读取各分片，待决项或强制核查项需对照头对象并积累修正建议。
  int cls_bucket_list_ordered(const DoutPrefixProvider *dpp,
                              RGWBucketInfo& bucket_info,
                              const rgw::bucket_index_layout_generation& idx_layout,
                              const int shard_id,
			      const rgw_obj_index_key& start_after,
			      const std::string& prefix,
			      const std::string& delimiter,
			      const uint32_t num_entries,
			      const bool list_versions,
			      const uint16_t exp_factor, // 0 means ignore
			      ent_map_t& m,
			      bool* is_truncated,
			      bool* cls_filtered,
			      rgw_obj_index_key *last_entry,
                              optional_yield y,
			      RGWBucketListNameFilter force_check_filter = {});
  // 按分片顺序收集目录项，用最后访问的索引键继续下一页。
  int cls_bucket_list_unordered(const DoutPrefixProvider *dpp,
                                RGWBucketInfo& bucket_info,
                                const rgw::bucket_index_layout_generation& idx_layout,
                                int shard_id,
				const rgw_obj_index_key& start_after,
				const std::string& prefix,
				uint32_t num_entries,
				bool list_versions,
				std::vector<rgw_bucket_dir_entry>& ent_list,
				bool *is_truncated,
				rgw_obj_index_key *last_entry,
                                optional_yield y,
				RGWBucketListNameFilter force_check_filter = {});
  // 异步读取目录分片头，回传发出的请求数供汇总回调判断进度。
  int cls_bucket_head_async(const DoutPrefixProvider *dpp,
			    const RGWBucketInfo& bucket_info,
			    const rgw::bucket_index_layout_generation& idx_layout,
			    int shard_id, boost::intrusive_ptr<RGWGetDirHeader_CB> cb, int *num_aio);
  // 按名字和版本读取实例索引记录。
  int bi_get_instance(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, rgw_bucket_dir_entry *dirent, optional_yield y);
  // 读取索引侧逻辑头，供对照头对象上的当前指向。
  int bi_get_olh(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, rgw_bucket_olh_entry *olh, optional_yield y);
  // 根据索引类型选择普通、实例或逻辑头记录。
  int bi_get(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, BIIndexType index_type, rgw_cls_bi_entry *entry, optional_yield y);
  // 向已有写操作加入目录记录，交由调用方提交。
  void bi_put(librados::ObjectWriteOperation& op, BucketShard& bs, rgw_cls_bi_entry& entry, optional_yield y);
  // 向已定位的分片写入一条底层索引记录。
  int bi_put(BucketShard& bs, rgw_cls_bi_entry& entry, optional_yield y);
  // 未完成的分段上传按原对象名计算散列，再向选中的分片写入记录。
  int bi_put(const DoutPrefixProvider *dpp, rgw_bucket& bucket, rgw_obj& obj, rgw_cls_bi_entry& entry, optional_yield y);
  // 在指定分片分页读取底层条目，可选择重分片增量日志。
  int bi_list(const DoutPrefixProvider *dpp,
	      const RGWBucketInfo& bucket_info,
	      int shard_id,
	      const std::string& filter_obj,
	      const std::string& marker,
	      uint32_t max,
	      std::list<rgw_cls_bi_entry> *entries,
	      bool *is_truncated, bool reshardlog, optional_yield y);
  // 已有分片引用时直接从传入游标继续枚举。
  int bi_list(BucketShard& bs, const std::string& filter_obj, const std::string& marker, uint32_t max, std::list<rgw_cls_bi_entry> *entries,
              bool *is_truncated, bool reshardlog, optional_yield y);
  // 按对象名定位分片，再以名字和游标限制返回范围。
  int bi_list(const DoutPrefixProvider *dpp, rgw_bucket& bucket, const std::string& obj_name, const std::string& marker, uint32_t max,
              std::list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog, optional_yield y);
  // 删除整个索引分片对象，分片已经不存在也算成功。
  int bi_remove(const DoutPrefixProvider *dpp, BucketShard& bs);


  // 把一批已归组的用量记录写入指定日志对象。
  int cls_obj_usage_log_add(const DoutPrefixProvider *dpp, const std::string& oid, rgw_usage_log_info& info, optional_yield y);
  // 在一个用量日志对象内按时间和归属分页查询。
  int cls_obj_usage_log_read(const DoutPrefixProvider *dpp, const std::string& oid, const std::string& user, const std::string& bucket, uint64_t start_epoch,
                             uint64_t end_epoch, uint32_t max_entries, std::string& read_iter,
			     std::map<rgw_user_bucket, rgw_usage_log_entry>& usage, bool *is_truncated);
  // 从指定日志对象裁剪符合用户、桶和时间条件的记录。
  int cls_obj_usage_log_trim(const DoutPrefixProvider *dpp, const std::string& oid, const std::string& user, const std::string& bucket, uint64_t start_epoch,
                             uint64_t end_epoch, optional_yield y);
  // 清空指定用量日志对象中的条目。
  int cls_obj_usage_log_clear(const DoutPrefixProvider *dpp, std::string& oid, optional_yield y);

  // 取模布局按键选分片，未分片时输出负一，不支持的散列方式返回错误。
  int get_target_shard_id(const rgw::bucket_index_normal_layout& layout, const std::string& obj_key, int *shard_id);

  // 使用区域和持有者标识申请有期限的对象独占锁。
  int lock_exclusive(const rgw_pool& pool, const std::string& oid, ceph::timespan& duration, rgw_zone_id& zone_id, std::string& owner_id);
  // 按相同的区域及持有者身份释放对象锁。
  int unlock(const rgw_pool& pool, const std::string& oid, rgw_zone_id& zone_id, std::string& owner_id);

  // 遍历旧清单收集需释放引用的尾对象，排除头对象本身。
  void update_gc_chain(const DoutPrefixProvider *dpp, rgw_obj head_obj, RGWObjManifest& manifest, cls_rgw_obj_chain *chain);
  // 将对象链交给回收服务，部分提交失败时还可返回剩余链。
  std::tuple<int, std::optional<cls_rgw_obj_chain>> send_chain_to_gc(cls_rgw_obj_chain& chain, const std::string& tag, optional_yield y);
  // 无法交给后台回收时按标签就地释放对象引用。
  void delete_objs_inline(const DoutPrefixProvider *dpp, cls_rgw_obj_chain& chain,
                          const std::string& tag, optional_yield y);
  // 在回收池执行队列写操作并传回结果。
  int gc_operate(const DoutPrefixProvider *dpp, std::string& oid, librados::ObjectWriteOperation&& op, optional_yield y);
  // 提交异步队列写入，完成状态由传入的句柄承接。
  int gc_aio_operate(const std::string& oid, librados::AioCompletion *c,
                     librados::ObjectWriteOperation *op);
  // 从回收池读取队列内容到指定缓冲。
  int gc_operate(const DoutPrefixProvider *dpp, std::string& oid, librados::ObjectReadOperation&& op, bufferlist *pbl, optional_yield y);

  // 按分片和游标分页列出回收项，可限定只看已到期的链。
  int list_gc_objs(int& index, std::string& marker, uint32_t max, bool expired_only, std::list<cls_rgw_gc_obj_info>& result, bool& truncated, bool& processing_queue, std::optional<int> shard_id = std::nullopt);
  // 消费指定或全部回收分片，可限制只处理到期项。
  int process_gc(bool expired_only, optional_yield y, std::optional<int> shard_id = std::nullopt);
  // 驱动过期提示消费，按对象当前到期信息决定删除。
  bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y);

  // 可限定只对传入的桶执行生命周期处理。
  int process_lc(const std::unique_ptr<rgw::sal::Bucket>& optional_bucket);

  int bucket_check_index(const DoutPrefixProvider *dpp, optional_yield y,
                         const RGWBucketInfo& bucket_info,
                         std::map<RGWObjCategory, RGWStorageStats> *existing_stats,
                         std::map<RGWObjCategory, RGWStorageStats> *calculated_stats);

  // Search the bucket for encrypted multipart uploads, and increase their mtime
  // slightly to generate a bilog entry to trigger a resync to repair any
  // corrupted replicas. See https://tracker.ceph.com/issues/46062
  int bucket_resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        rgw::sal::RadosStore* driver,
                                        RGWBucketInfo& bucket_info,
                                        const std::string& marker,
                                        RGWFormatterFlusher& flusher);

  // 按键批量移除目录项，正文清理由其他路径负责。
  int remove_objs_from_index(const DoutPrefixProvider *dpp,
			     RGWBucketInfo& bucket_info,
			     const std::list<rgw_obj_index_key>& oid_list);
  // 按源和目标各自的池、对象名及定位键搬移底层对象。
  int move_rados_obj(const DoutPrefixProvider *dpp,
                     librados::IoCtx& src_ioctx,
		     const std::string& src_oid, const std::string& src_locator,
	             librados::IoCtx& dst_ioctx,
		     const std::string& dst_oid, const std::string& dst_locator, optional_yield y);
  int fix_head_obj_locator(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, bool copy_obj, bool remove_bad, rgw_obj_key& key, optional_yield y);
  int fix_tail_obj_locator(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info,
                           rgw_obj_key& key, bool fix, bool *need_fix, optional_yield y);

  // 检查桶及所有者配额，可只校验新增字节而忽略对象数量。
  int check_quota(const DoutPrefixProvider *dpp, const rgw_owner& bucket_owner, rgw_bucket& bucket,
                  RGWQuota& quota, uint64_t obj_size,
		  optional_yield y, bool check_size_only = false);

  // 结合版本策略、对象数和布局下限估算是否需要调整分片数。
  void calculate_preferred_shards(const DoutPrefixProvider* dpp,
				  bool is_versioned,
				  const uint64_t num_objs,
				  const uint32_t current_shard_count,
				  const uint32_t min_layout_shards,
				  bool& need_resharding,
				  uint32_t* suggested_num_shard_count = nullptr);

  // 依据桶布局和对象规模判断是否需要安排重分片。
  int check_bucket_shards(const RGWBucketInfo& bucket_info, uint64_t num_objs,
                          const DoutPrefixProvider *dpp, optional_yield y);

  // 将桶和目标分片数加入重分片队列，实际切换由后续处理完成。
  int add_bucket_to_reshard(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, uint32_t new_num_shards, optional_yield y);

  // 读取当前集群客户端的实例编号。
  uint64_t instance_id();

  // 借用后端持有的集群客户端，调用方不接管连接。
  librados::Rados* get_rados_handle();

  // 按标签异步释放尾对象引用，提交失败立即释放句柄，成功则交给调用方收取结果。
  int delete_tail_obj_aio(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                          const std::string& tag, std::list<librados::AioCompletion *>& handles);
  // 可先准备目录删除再异步删头，后续目录操作失败时已交出的完成句柄仍需处理。
  int delete_obj_aio(const DoutPrefixProvider *dpp, const rgw_obj& obj, RGWBucketInfo& info, RGWObjState *astate,
                     std::list<librados::AioCompletion *>& handles, bool keep_index_consistent,
                     optional_yield y);

 private:
  // 列举发现待决项时对照实际头对象，缺失也可生成移除建议，列举方异步提交建议且不等结果。
  /**
   * Check the actual on-disk state of the object specified
   * by list_state, and fill in the time and size of object.
   * Then append any changes to suggested_updates for
   * the rgw class' dir_suggest_changes function.
   *
   * Note that this can maul list_state; don't use it afterwards. Also
   * it expects object to already be filled in from list_state; it only
   * sets the size and mtime.
   *
   * Returns 0 on success, -ENOENT if the object doesn't exist on disk,
   * and -errno on other failures. (-ENOENT is not a failure, and it
   * will encode that info as a suggested update.)
   */
  int check_disk_state(const DoutPrefixProvider *dpp,
                       RGWBucketInfo& bucket_info,
                       const rgw_bucket_entry_ver& index_ver,
                       rgw_bucket_dir_entry& list_state,
                       rgw_bucket_dir_entry& object,
                       bufferlist& suggested_updates,
                       optional_yield y,
                       bool log_op = true);

  // 从池起始位置建立底层对象迭代器。
  /**
   * Init pool iteration
   * pool: pool to use for the ctx initialization
   * ctx: context object to use for the iteration
   * Returns: 0 on success, -ERR# otherwise.
   */
  int pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, RGWPoolIterCtx& ctx);

  // 解析已保存的游标，从对应位置恢复枚举。
  /**
   * Init pool iteration
   * pool: pool to use
   * cursor: position to start iteration
   * ctx: context object to use for the iteration
   * Returns: 0 on success, -ERR# otherwise.
   */
  int pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, const std::string& cursor, RGWPoolIterCtx& ctx);

  // 将当前位置序列化为可供后续恢复的游标。
  /**
   * Get pool iteration position
   * ctx: context object to use for the iteration
   * Returns: std::string representation of position
   */
  std::string pool_iterate_get_cursor(RGWPoolIterCtx& ctx);

  // 扫描上限按过滤前的对象数计算，截断为真表示迭代器尚未到末尾。
  /**
   * Iterate over pool return object names, use optional filter
   * ctx: iteration context, initialized with pool_iterate_begin()
   * num: max number of objects to return
   * objs: a vector that the results will append into
   * is_truncated: if not NULL, will hold true iff iteration is complete
   * filter: if not NULL, will be used to filter returned objects
   * Returns: 0 on success, -ERR# otherwise.
   */
  int pool_iterate(const DoutPrefixProvider *dpp, RGWPoolIterCtx& ctx, uint32_t num,
		   std::vector<rgw_bucket_dir_entry>& objs,
                   bool *is_truncated, const rgw::AccessListFilter& filter);

  // 在桶序号锁内先递增再返回，保证本进程每次取得不同的序号。
  uint64_t next_bucket_id();

  // 有序归并时非零分片数下每片至少请求八项，零分片直接返回零以避免除零。
  /**
   * This is broken out to facilitate unit testing.
   */
  static uint32_t calc_ordered_bucket_list_per_shard(uint32_t num_entries,
						     uint32_t num_shards);
};


// 一个区间读取共享的交付状态，异步结果可乱序到达，客户回调按偏移接收。
struct get_obj_data {
  // 借用后端取得读取实现和缓存配置。
  RGWRados* rgwrados;
  // 连续数据交给上层回调，回调失败会终止交付。
  RGWGetDataCB* client_cb = nullptr;
  // 借用在途读取队列，退出前需等已提交的请求收齐。
  rgw::Aio* aio;
  // 下一次允许交付的逻辑字节偏移，初值可为范围读取的非零起点。
  uint64_t offset; // next offset to write to client
  // 保存已完成但前方可能仍有缺口的结果，按逻辑偏移排序。
  rgw::AioResultList completed; // completed read results, sorted by offset
  // 保存当前读取可用的协程让出环境。
  optional_yield yield;

  // 绑定本次读取的队列和接收方，从请求区间起点开始交付。
  get_obj_data(RGWRados* rgwrados, RGWGetDataCB* cb, rgw::Aio* aio,
               uint64_t offset, optional_yield yield)
               : rgwrados(rgwrados), client_cb(cb), aio(aio), offset(offset), yield(yield) {}
  // 析构时与缓存临界区同步，在途读取另由等待或取消路径收齐。
  ~get_obj_data() {
    // 未启用数据缓存时无需访问缓存锁。
    if (rgwrados->get_use_datacache()) {
      // 与交付阶段写缓存使用同一把锁，等待正在持锁的操作退出。
      const std::lock_guard l(d3n_get_data.d3n_lock);
    }
  }

  // 保存本次读取的缓存访问状态及其锁。
  D3nGetObjData d3n_get_data;
  // 置位后跳过结果回填，仍向客户交付读取内容。
  std::atomic_bool d3n_bypass_cache_write{false};

  // 先检查批次错误，再把新结果排序归并，只交付从当前偏移起连续的部分。
  int flush(rgw::AioResultList&& results);

  // 停止向上交付后仍要等底层操作完成，不能提前复用请求资源。
  void cancel() {
    // wait for all completions to drain and ignore the results
    // 丢弃余下结果，保留触发取消的原始错误。
    aio->drain();
  }

  // 持续接收完成批次，直到异步队列没有更多结果。
  int drain() {
    // 首次等待可能直接返回空批次。
    auto c = aio->wait();
    // 每轮仅移交本次收到的结果，乱序部分由已完成列表跨轮保存。
    while (!c.empty()) {
      // 将当前批次并入有序列表并尝试推进交付偏移。
      int r = flush(std::move(c));
      // 读取或客户回调出错后，不再交付后续数据。
      if (r < 0) {
        // 先收齐尚在执行的读取，再向调用方返回错误。
        cancel();
        return r;
      }
      // 继续等待下一批，前面的缺口可能在本轮补齐。
      c = aio->wait();
    }
    // 末次以空批次再检查已有连续结果，并返回最终交付状态。
    return flush(std::move(c));
  }
};
