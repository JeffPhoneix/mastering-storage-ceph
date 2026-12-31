// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/compat.h"
#include <errno.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sstream>

#include <boost/algorithm/string.hpp>
#include <boost/asio/steady_timer.hpp>
#include <string_view>

#include <boost/container/flat_set.hpp>
#include <boost/format.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>

#include "common/ceph_json.h"

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/Throttle.h"
#include "common/BackTrace.h"
#include "common/ceph_time.h"
#include "common/async/blocked_completion.h"

#include "rgw_asio_thread.h"
#include "rgw_cksum.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_cache.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h" /* for dumping s3policy in debug log */
#include "rgw_aio_throttle.h"
#include "driver/rados/rgw_bucket.h"
#include "rgw_rest_conn.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_crypt.h"
#include "rgw_datalog.h"
#include "rgw_op.h"
#include "rgw_putobj_processor.h"
#include "rgw_lc_tier.h"
#include "rgw_restore.h"

#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_client.h"
#include "osd/osd_types.h"

#include "neorados/cls/version.h"

#include "rgw_tools.h"
#include "rgw_coroutine.h"
#include "rgw_compression.h"
#include "rgw_crypt.h"
#include "rgw_range_projection.h"
#include "rgw_etag_verifier.h"
#include "rgw_worker.h"
#include "rgw_notify.h"
#include "rgw_bl_rados.h"
#include "rgw_http_errors.h"
#include "rgw_multipart_meta_filter.h"

#undef fork // fails to compile RGWPeriod::fork() below

#include "common/Clock.h"

#include <string>
#include <iostream>
#include <vector>
#include <atomic>
#include <list>
#include <map>
#include "include/random.h"

#include "rgw_gc.h"
#include "rgw_lc.h"

#include "rgw_object_expirer_core.h"
#include "rgw_sync.h"
#include "rgw_sync_counters.h"
#include "rgw_sync_trace.h"
#include "rgw_trim_datalog.h"
#include "rgw_trim_mdlog.h"
#include "rgw_data_sync.h"
#include "rgw_realm_watcher.h"
#include "rgw_reshard.h"
#include "rgw_cr_rados.h"
#include "topic_migration.h"

#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"
#include "services/svc_quota.h"
#include "services/svc_sync_modules.h"
#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_cache.h"
#include "services/svc_bucket.h"
#include "services/svc_mdlog.h"
#include "services/svc_bilog_rados.h"

#include "compressor/Compressor.h"

#include "rgw_d3n_datacache.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/rgw_rados.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace librados;

#define ldout_bitx(_bitx, _dpp, _level) if(_bitx) { ldpp_dout(_dpp, 0) << "BITX: "
#define ldout_bitx_c(_bitx, _ctx, _level) if(_bitx) { ldout(_ctx, 0) << "BITX: "
#define dendl_bitx                      dendl ; }

// 影子对象使用独立命名空间，避免与用户名字混淆。
static string shadow_ns = "shadow";
static string default_bucket_index_pool_suffix = "rgw.buckets.index";
static string default_storage_extra_pool_suffix = "rgw.buckets.non-ec";

// 磁盘核对未发现云分层清单时使用普通对象类别。
static RGWObjCategory main_category = RGWObjCategory::Main;
#define RGW_USAGE_OBJ_PREFIX "usage."

// reads attribute as std::string
// 读取文本属性，缺键时保留调用方预填的默认值。
static inline void read_attr(std::map<std::string, bufferlist>& attrs,
			     const std::string& attr_name,
			     std::string& dest,
			     bool* found = nullptr) {
  auto i = attrs.find(attr_name);
  if (i != attrs.end()) {
    dest = rgw_bl_str(i->second);
  }
  // 单独报告是否命中，让空字符串也能表示一次有效覆盖。
  if (found) *found = i != attrs.end();
}

// reads attribute as bufferlist
// 重建索引时保留属性原始编码，缺键不改目标缓冲区。
static inline void read_attr(std::map<std::string, bufferlist>& attrs,
			     const std::string& attr_name,
			     bufferlist& dest,
			     bool* found = nullptr) {
  auto i = attrs.find(attr_name);
  if (i != attrs.cend()) {
    dest = i->second; // copy
  }
  // 单独报告键是否存在，重建索引时据此识别追加写对象，无需解码段号。
  if (found) {
    *found = i != attrs.end();
  }
}

/**
 * Decode restore status and expiry date from an attrs map for the bucket index.
 * Tries primary first; if a key is missing and fallback is non-null, tries fallback.
 */
// 从本次属性和可选旧快照分别提取索引中的恢复状态与到期时间。
static void decode_restore_index_fields(
    const rgw::sal::Attrs& primary,
    const rgw::sal::Attrs* fallback,
    uint8_t& restore_status,
    ceph::real_time& restore_expiry_date)
{
  // 先清空两个输出，避免沿用上一条目录项的恢复信息。
  restore_status = 0;
  restore_expiry_date = {};

  bufferlist rs_bl;
  if (auto it = primary.find(RGW_ATTR_RESTORE_STATUS); it != primary.end()) {
    rs_bl = it->second;
  } else if (fallback) {
    // 只有主集合缺键才查旧值，显式空值不会触发回退。
    if (auto it2 = fallback->find(RGW_ATTR_RESTORE_STATUS); it2 != fallback->end()) {
      rs_bl = it2->second;
    }
  }
  // 状态没有有效载荷时保留零值，解码异常也不阻断索引更新。
  if (rs_bl.length()) {
    try {
      rgw::sal::RGWRestoreStatus rs;
      auto bl_iter = rs_bl.cbegin();
      decode(rs, bl_iter);
      restore_status = static_cast<uint8_t>(rs);
    } catch (buffer::error&) {}
  }

  bufferlist re_bl;
  // 到期时间独立选源，允许一次更新只提供状态。
  if (auto it = primary.find(RGW_ATTR_RESTORE_EXPIRY_DATE); it != primary.end()) {
    re_bl = it->second;
  } else if (fallback) {
    if (auto it2 = fallback->find(RGW_ATTR_RESTORE_EXPIRY_DATE); it2 != fallback->end()) {
      re_bl = it2->second;
    }
  }
  // 按时间类型解码，损坏的到期属性不会让整个写请求失败。
  if (re_bl.length()) {
    try {
      auto bl_iter = re_bl.cbegin();
      decode(restore_expiry_date, bl_iter);
    } catch (buffer::error&) {}
  }
}

// 将逻辑对象按放置规则展开，已指定物理地址的条带直接沿用原地址。
rgw_raw_obj rgw_obj_select::get_raw_obj(RGWRados* store) const
{
  if (!is_raw) {
    rgw_raw_obj r;
    store->obj_to_raw(placement_rule, obj, &r);
    return r;
  }
  return raw_obj;
}

// 把旧版本校验和读取当前版本放入同一次对象读操作。
void RGWObjVersionTracker::prepare_op_for_read(ObjectReadOperation* op)
{
  obj_version* check_objv = version_for_check();

  // 仅在调用方持有预期版本时要求相等。
  if (check_objv) {
    cls_version_check(*op, *check_objv, VER_COND_EQ);
  }

  cls_version_read(*op, &read_version);
}

// 在新读接口中同样先校验再回填版本，构造操作时尚未取得结果。
void RGWObjVersionTracker::prepare_read(neorados::ReadOp& op) {
  namespace version = neorados::cls::version;
  auto check_objv = version_for_check();

  if (check_objv) {
    op.exec(version::check(*check_objv, VER_COND_EQ));
  }

  op.exec(version::read(&read_version));
}

// 将版本条件和版本变更附在同一笔写入上。
void RGWObjVersionTracker::prepare_write(neorados::WriteOp& op) {
  namespace version = neorados::cls::version;
  auto check_objv = version_for_check();
  auto modify_version = version_for_write();

  // 旧版本不匹配时阻止后续变更覆盖并发写入。
  if (check_objv) {
    op.exec(version::check(*check_objv, VER_COND_EQ));
  }

  // 有指定版本就写入该值，否则由对象类递增。
  if (modify_version) {
    op.exec(version::set(*modify_version));
  } else {
    op.exec(version::inc());
  }
}

// 为传统接口组装带版本保护的写操作。
void RGWObjVersionTracker::prepare_op_for_write(ObjectWriteOperation *op)
{
  obj_version* check_objv = version_for_check();
  obj_version* modify_version = version_for_write();

  // 已读版本决定是否需要比较，和是否指定新版本相互独立。
  if (check_objv) {
    cls_version_check(*op, *check_objv, VER_COND_EQ);
  }

  // 未给出目标版本时由存储端基于现值递增。
  if (modify_version) {
    cls_version_set(*op, *modify_version);
  } else {
    cls_version_inc(*op);
  }
}

// 写成功后推进本地版本记录并消费一次性写版本。
void RGWObjVersionTracker::apply_write()
{
  const bool checked = (read_version.ver != 0);
  const bool incremented = (write_version.ver == 0);

  // 只有已知旧值且执行了自增才能推算新值。
  if (checked && incremented) {
    // apply cls_version_inc() so our next operation can recheck it
    ++read_version.ver;
  } else {
    // 未校验的自增没有可推算的基数，此时写版本也为空。
    read_version = write_version;
  }
  write_version = obj_version();
}

// 在请求上下文中按对象查找或创建状态和清单的缓存槽。
RGWObjStateManifest *RGWObjectCtx::get_state(const rgw_obj& obj) {
  RGWObjStateManifest *result;
  typename std::map<rgw_obj, RGWObjStateManifest>::iterator iter;
  // 读锁仅保护查表过程，返回的指针不持有锁。
  lock.lock_shared();
  assert (!obj.empty());
  iter = objs_state.find(obj);
  if (iter != objs_state.end()) {
    result = &iter->second;
    lock.unlock_shared();
  } else {
    // 放开读锁后再取写锁，下标访问可复用间隙内其他线程创建的槽。
    lock.unlock_shared();
    lock.lock();
    result = &objs_state[obj];
    lock.unlock();
  }
  return result;
}

// 在独占锁下标记压缩状态，允许首次标记时创建缓存项。
void RGWObjectCtx::set_compressed(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.compressed = true;
}

// 写锁保护按对象设置的原子比较开关，实际比较由后续对象操作执行。
void RGWObjectCtx::set_atomic(const rgw_obj& obj, bool atomic) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.is_atomic = atomic;
}
// 在首次加载对象状态前登记预读需求，和删除缓存项互斥。
void RGWObjectCtx::set_prefetch_data(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  assert (!obj.empty());
  objs_state[obj].state.prefetch_data = true;
}

// 在同一写锁内丢弃旧快照并恢复请求仍需的访问选项。
void RGWObjectCtx::invalidate(const rgw_obj& obj) {
  std::unique_lock wl{lock};
  auto iter = objs_state.find(obj);
  // 未缓存的对象没有需要清除的状态。
  if (iter == objs_state.end()) {
    return;
  }
  bool is_atomic = iter->second.state.is_atomic;
  bool prefetch_data = iter->second.state.prefetch_data;
  bool compressed = iter->second.state.compressed;

  // 删除整项使下次访问重新读取属性和清单。
  objs_state.erase(iter);

  // 仅原子访问或预读要求重建占位项，单独的压缩标记不会保留。
  if (is_atomic || prefetch_data) {
    auto& sm = objs_state[obj];
    sm.state.is_atomic = is_atomic;
    sm.state.prefetch_data = prefetch_data;
    sm.state.compressed = compressed;
  }
}

// 通过共享的 HTTP 完成管理器向各区域分发元数据日志通知。
class RGWMetaNotifierManager : public RGWCoroutinesManager {
  // 借用驱动取得协程运行环境。
  RGWRados* store;
  // 管理本批通知共用的连接和异步完成事件。
  RGWHTTPManager http_manager;

public:
  // 让 HTTP 请求的完成事件回到本管理器的协程调度器。
  RGWMetaNotifierManager(RGWRados *_driver) : RGWCoroutinesManager(_driver->ctx(), _driver->get_cr_registry()), store(_driver),
                                             http_manager(store->ctx(), completion_mgr) {
    // 先启动 HTTP 管理器再允许协程发起请求。
    http_manager.start();
  }

  // 将同一组变更分片发往每个目标区域。
  int notify_all(const DoutPrefixProvider *dpp, map<rgw_zone_id, RGWRESTConn *>& conn_map, set<int>& shards) {
    rgw_http_param_pair pairs[] = { { "type", "metadata" },
                                    { "notify", NULL },
                                    { NULL, NULL } };

    list<RGWCoroutinesStack *> stacks;
    // 每个连接独立建栈，一个区域等待响应时其他区域仍可推进。
    for (auto iter = conn_map.begin(); iter != conn_map.end(); ++iter) {
      RGWRESTConn *conn = iter->second;
      RGWCoroutinesStack *stack = new RGWCoroutinesStack(store->ctx(), this);
      stack->call(new RGWPostRESTResourceCR<set<int>, int>(store->ctx(), conn, &http_manager, "/admin/log", pairs, shards, NULL));

      stacks.push_back(stack);
    }
    // 统一驱动本轮所有通知协程。
    return run(dpp, stacks);
  }
};

// 按源区域和数据日志分片组织跨区域通知。
class RGWDataNotifierManager : public RGWCoroutinesManager {
  // 从驱动读取本区身份及服务配置。
  RGWRados* store;
  // 数据通知协程共用这一 HTTP 管理器。
  RGWHTTPManager http_manager;

public:
  // 通过驱动的协程注册表建立数据通知的运行环境。
  RGWDataNotifierManager(RGWRados *_driver) : RGWCoroutinesManager(_driver->ctx(), _driver->get_cr_registry()), store(_driver),
                                             http_manager(store->ctx(), completion_mgr) {
    http_manager.start();
  }

  // 按连接发送分片到变更条目的映射。
  int notify_all(const DoutPrefixProvider *dpp, map<rgw_zone_id, RGWRESTConn *>& conn_map,
		bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& shards) {

    list<RGWCoroutinesStack *> stacks;
    // 接收方依据源区域找到对应的数据同步线程。
    const char *source_zone = store->svc.zone->get_zone_params().get_id().c_str();
    for (auto iter = conn_map.begin(); iter != conn_map.end(); ++iter) {
      RGWRESTConn *conn = iter->second;
      RGWCoroutinesStack *stack = new RGWCoroutinesStack(store->ctx(), this);
      // 每个目标单独提交通知，实际数据仍由同步流程拉取。
      stack->call(new RGWDataPostNotifyCR(store, http_manager, shards, source_zone, conn));
      stacks.push_back(stack);
    }

    return run(dpp, stacks);
  }
};

/* class RGWRadosThread */

// 创建专属工作线程并进入周期处理循环。
void RGWRadosThread::start()
{
  worker = new Worker(cct, this);
  worker->create(thread_name.c_str());
}

// 先通知业务退出，再唤醒可能正在等待的线程并回收它。
void RGWRadosThread::stop()
{
  set_down_flag();
  stop_process();
  if (worker) {
    worker->signal();
    // 等待工作入口返回后才能释放线程对象。
    worker->join();
  }
  delete worker;
  worker = NULL;
}

// 每轮依据最新的毫秒间隔扣除本次处理耗时。
void *RGWRadosThread::Worker::entry() {
  uint64_t msec = processor->interval_msec();
  auto interval = std::chrono::milliseconds(msec);

  do {
    auto start = ceph::real_clock::now();

    // 单轮失败只记录错误，是否退出由停机标志决定。
    int r = processor->process(this);
    if (r < 0) {
      ldpp_dout(this, 0) << "ERROR: processor->process() returned error r=" << r << dendl;
    }

    // 处理期间收到停止请求就跳过休眠。
    if (processor->going_down())
      break;

    auto end = ceph::real_clock::now() - start;

    uint64_t cur_msec = processor->interval_msec();
    // 重新读取间隔使运行中的配置变更在本轮生效。
    if (cur_msec != msec) { /* was it reconfigured? */
      msec = cur_msec;
      interval = std::chrono::milliseconds(msec);
    }

    if (cur_msec > 0) {
      // 本轮已经耗尽周期时直接进入下一轮。
      if (interval <= end)
        continue; // next round

      auto wait_time = interval - end;
      wait_interval(wait_time);
    } else {
      // 零间隔表示等待唤醒，避免空转。
      wait();
    }
  } while (!processor->going_down());

  return NULL;
}

// 定期取走本地元数据日志的变更分片。
class RGWMetaNotifier : public RGWRadosThread {
  // 停机时通过该管理器中断通知协程。
  RGWMetaNotifierManager notify_mgr;
  // 借用产生变更集合的元数据日志。
  RGWMetadataLog *const log;

  // 每轮读取元数据通知的毫秒周期，支持运行中调整。
  uint64_t interval_msec() override {
    return cct->_conf->rgw_md_notify_interval_msec;
  }
  // 停机时中止通知调度，避免等待仍在运行的协程。
  void stop_process() override {
    notify_mgr.stop();
  }
public:
  // 将通知线程绑定到创建时选定的元数据日志。
  RGWMetaNotifier(RGWRados *_driver, RGWMetadataLog* log)
    : RGWRadosThread(_driver, "meta-notifier"), notify_mgr(_driver), log(log) {}

  // 一轮调用取走一批已修改的元数据分片。
  int process(const DoutPrefixProvider *dpp) override;
};

// 批量发送本周期内积累的元数据通知。
int RGWMetaNotifier::process(const DoutPrefixProvider *dpp)
{
  set<int> shards;

  // 读出并清空变更集，之后的新变更留给下一轮。
  log->read_clear_modified(shards);

  // 没有分片变化就省去本轮网络请求。
  if (shards.empty()) {
    return 0;
  }

  for (set<int>::iterator iter = shards.begin(); iter != shards.end(); ++iter) {
    ldpp_dout(dpp, 20) << __func__ << "(): notifying mdlog change, shard_id=" << *iter << dendl;
  }

  // 通知返回值不向上传播，此处没有将失败批次放回日志。
  notify_mgr.notify_all(dpp, store->svc.zone->get_zone_conn_map(), shards);

  return 0;
}

// 定期将数据变更提示发往配置的同步目标。
class RGWDataNotifier : public RGWRadosThread {
  // 负责驱动和停止本线程的数据通知协程。
  RGWDataNotifierManager notify_mgr;
  // 成员集合与本轮从日志取出的局部条目相互独立。
  bc::flat_set<rgw_data_notify_entry> entry;

  // 数据通知有独立于元数据通知的毫秒周期。
  uint64_t interval_msec() override {
    return cct->_conf.get_val<int64_t>("rgw_data_notify_interval_msec");
  }
  // 先通知数据发送协程退出，使工作线程可以结束。
  void stop_process() override {
    notify_mgr.stop();
  }
public:
  // 为数据变更提示建立独立的通知管理器。
  RGWDataNotifier(RGWRados *_driver) : RGWRadosThread(_driver, "data-notifier"), notify_mgr(_driver) {}

  // 一轮调用汇总本区需要向外发送的数据变化。
  int process(const DoutPrefixProvider *dpp) override;
};

// 从数据日志服务提取本轮需要唤醒的分片和对象集合。
int RGWDataNotifier::process(const DoutPrefixProvider *dpp)
{
  auto data_log = store->svc.datalog_rados;
  // 未配置数据日志服务时无需发送通知。
  if (!data_log) {
    return 0;
  }

  // 一次取走本轮变更，空集合直接结束。
  auto shards = data_log->read_clear_modified();

  if (shards.empty()) {
    return 0;
  }

  for (const auto& [shard_id, entries] : shards) {
    bc::flat_set<rgw_data_notify_entry>::iterator it;
    for (const auto& entry : entries) {
      ldpp_dout(dpp, 20) << __func__ << "(): notifying datalog change, shard_id="
        << shard_id << ":" << entry.gen << ":" << entry.key << dendl;
    }
  }

  // 按数据通知拓扑选择目标，此处不等待对端完成复制。
  notify_mgr.notify_all(dpp, store->svc.zone->get_zone_data_notify_to_map(), shards);

  return 0;
}

// 同步工作线程分别提供初始化和运行入口。
class RGWSyncProcessorThread : public RGWRadosThread {
public:
  RGWSyncProcessorThread(RGWRados *_driver, const string& thread_name = "radosgw") : RGWRadosThread(_driver, thread_name) {}
  RGWSyncProcessorThread(RGWRados *_driver) : RGWRadosThread(_driver) {}
  ~RGWSyncProcessorThread() override {}
  // 启动方在创建工作线程前调用此入口检查准备结果。
  int init(const DoutPrefixProvider *dpp) override = 0 ;
  // 工作线程通过此入口驱动一次同步或裁剪循环。
  int process(const DoutPrefixProvider *dpp) override = 0;
};

// 由单个元数据同步管理器调度各日志分片。
class RGWMetaSyncProcessorThread : public RGWSyncProcessorThread
{
  // 管理器随线程对象存活，接收运行和唤醒请求。
  RGWMetaSyncStatusManager sync;
  // 借用配置存储供同步循环查询。
  rgw::sal::ConfigStore *cfgstore{nullptr};

  // 元数据同步自身负责等待事件，外围线程无需定时重入。
  uint64_t interval_msec() override {
    return 0; /* no interval associated, it'll run once until stopped */
  }
  // 将停机意图传递给仍在运行的元数据同步管理器。
  void stop_process() override {
    sync.stop();
  }
public:
  // 同步管理器复用驱动的异步处理器，运行时另取配置存储。
  RGWMetaSyncProcessorThread(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                             rgw::sal::ConfigStore *_cfgstore)
    : RGWSyncProcessorThread(_driver->getRados(), "meta-sync"), sync(_driver, async_rados), cfgstore(_cfgstore) {}

  // 将一批元数据通知拆成逐分片唤醒。
  void wakeup_sync_shards(set<int>& shard_ids) {
    for (set<int>::iterator iter = shard_ids.begin(); iter != shard_ids.end(); ++iter) {
      sync.wakeup(*iter);
    }
  }
  // 返回随线程对象存活的元数据管理器地址。
  RGWMetaSyncStatusManager* get_manager() { return &sync; }

  // 初始化失败直接反馈给启动方。
  int init(const DoutPrefixProvider *dpp) override {
    int ret = sync.init(dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: sync.init() returned " << ret << dendl;
      return ret;
    }
    return 0;
  }

  // 在专用线程中运行元数据同步。
  int process(const DoutPrefixProvider *dpp) override {
    sync.run(dpp, null_yield, cfgstore);
    return 0;
  }
};

// 每个源区域各有一个数据同步线程。
class RGWDataSyncProcessorThread : public RGWSyncProcessorThread
{
  // 计数器按来源区区分，生命周期覆盖同步管理器。
  PerfCountersRef counters;
  // 管理该来源区的分片进度和唤醒队列。
  RGWDataSyncStatusManager sync;
  // 首次初始化成功后跳过后续初始化尝试。
  bool initialized;
  // 运行同步时借用的配置接口。
  rgw::sal::ConfigStore *cfgstore{nullptr};

  // 用初始化状态决定是否需要定时再次进入同步入口。
  uint64_t interval_msec() override {
    // 初始化完成后由同步循环控制等待，否则将重试秒数换算为毫秒。
    if (initialized) {
      return 0; /* no interval associated, it'll run once until stopped */
    } else {
#define DATA_SYNC_INIT_WAIT_SEC 20
      return DATA_SYNC_INIT_WAIT_SEC * 1000;
    }
  }
  // 使长期运行的数据同步任务响应线程退出请求。
  void stop_process() override {
    sync.stop();
  }
public:
  // 按来源区创建独立的计数器和同步状态管理器。
  RGWDataSyncProcessorThread(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                             const RGWZone* source_zone, rgw::sal::ConfigStore *_cfgstore)
    : RGWSyncProcessorThread(_driver->getRados(), "data-sync"),
      counters(sync_counters::build(store->ctx(), std::string("data-sync-from-") + source_zone->name)),
      sync(_driver, async_rados, source_zone->id, counters.get()),
      initialized(false), cfgstore(_cfgstore) {}

  // 唤醒分片时一并传递该分片的变更项。
  void wakeup_sync_shards(bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& entries) {
    for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter = entries.begin(); iter != entries.end(); ++iter) {
      sync.wakeup(iter->first, iter->second);
    }
  }

  // 调用方借用当前来源区的同步管理器，不获得所有权。
  RGWDataSyncStatusManager* get_manager() { return &sync; }

  // 启动阶段直接放行，真正的来源区初始化在工作线程中进行。
  int init(const DoutPrefixProvider *dpp) override {
    return 0;
  }

  // 在线程内完成初始化，成功后才启动数据同步。
  int process(const DoutPrefixProvider *dpp) override {
    while (!initialized) {
      // 重试前检查停机请求，防止关闭期间再次启动同步。
      if (going_down()) {
        return 0;
      }
      int ret = sync.init(dpp);
      if (ret >= 0) {
        initialized = true;
        break;
      }
      /* we'll be back! */
      // 本轮初始化失败不退出线程，外围循环会按未初始化周期再试。
      return 0;
    }
    sync.run(dpp, cfgstore);
    return 0;
  }
};

// 将各类同步日志的裁剪协程放在同一线程中运行。
class RGWSyncLogTrimThread : public RGWSyncProcessorThread, DoutPrefixProvider
{
  // 协程管理器统一接收停止请求。
  RGWCoroutinesManager crs;
  // 借用存储接口访问区域及日志服务。
  rgw::sal::RadosStore* store;
  // 桶日志的裁剪策略由外部管理器提供。
  rgw::BucketTrimManager *bucket_trim;
  // 通过异步 HTTP 获取远端同步信息。
  RGWHTTPManager http;
  // 构造时以秒指定裁剪周期。
  const utime_t trim_interval;

  // 周期由各裁剪协程管理，外层线程不另设定时周期。
  uint64_t interval_msec() override { return 0; }
  // 停止整个协程管理器，使各裁剪任务一起退出。
  void stop_process() override { crs.stop(); }
public:
  // 将以秒提供的裁剪间隔和桶裁剪管理器交给同一调度环境。
  RGWSyncLogTrimThread(rgw::sal::RadosStore* store, rgw::BucketTrimManager *bucket_trim,
                       int interval)
    : RGWSyncProcessorThread(store->getRados(), "sync-log-trim"),
      crs(store->ctx(), store->getRados()->get_cr_registry()), store(store),
      bucket_trim(bucket_trim),
      http(store->ctx(), crs.get_completion_mgr()),
      trim_interval(interval, 0)
  {}

  // HTTP 启动失败时无法进行跨区域裁剪。
  int init(const DoutPrefixProvider *dpp) override {
    return http.start();
  }
  // 先建立元数据裁剪任务，再根据数据导出能力扩充任务集。
  int process(const DoutPrefixProvider *dpp) override {
    list<RGWCoroutinesStack*> stacks;
    auto metatrimcr = create_meta_log_trim_cr(this, static_cast<rgw::sal::RadosStore*>(store), &http,
					      cct->_conf->rgw_md_log_max_shards,
					      trim_interval);
    // 无法创建元数据裁剪协程时放弃启动本组任务。
    if (!metatrimcr) {
      ldpp_dout(dpp, -1) << "Bailing out of trim thread!" << dendl;
      return -EINVAL;
    }
    auto meta = new RGWCoroutinesStack(store->ctx(), &crs);
    meta->call(metatrimcr);

    stacks.push_back(meta);

    // 仅导出数据的区域同时运行数据日志和桶日志裁剪。
    if (store->svc()->zone->sync_module_exports_data()) {
      auto data = new RGWCoroutinesStack(store->ctx(), &crs);
      data->call(create_data_log_trim_cr(dpp, static_cast<rgw::sal::RadosStore*>(store), &http,
                                         cct->_conf->rgw_data_log_num_shards,
                                         trim_interval));
      stacks.push_back(data);

      auto bucket = new RGWCoroutinesStack(store->ctx(), &crs);
      bucket->call(bucket_trim->create_bucket_trim_cr(&http));
      stacks.push_back(bucket);
    }

    // 所有栈就绪后统一进入协程调度。
    crs.run(dpp, stacks);
    return 0;
  }

  // implements DoutPrefixProvider
  CephContext *get_cct() const override { return store->ctx(); }
  unsigned get_subsys() const override
  {
    return dout_subsys;
  }

  std::ostream& gen_prefix(std::ostream& out) const override
  {
    return out << "sync log trim: ";
  }

};

// 持元数据线程锁完成存在性检查和唤醒，避免期间线程被移除。
void RGWRados::wakeup_meta_sync_shards(set<int>& shard_ids)
{
  std::lock_guard l{meta_sync_thread_lock};
  if (meta_sync_processor_thread) {
    meta_sync_processor_thread->wakeup_sync_shards(shard_ids);
  }
}

// 将远端数据通知路由到对应来源区的同步线程。
void RGWRados::wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& entries)
{
  ldpp_dout(dpp, 20) << __func__ << ": source_zone=" << source_zone << ", entries=" << entries << dendl;
  for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter = entries.begin(); iter != entries.end(); ++iter) {
    ldpp_dout(dpp, 20) << __func__ << "(): updated shard=" << iter->first << dendl;
    bc::flat_set<rgw_data_notify_entry>& entries = iter->second;
    for (const auto& [key, gen] : entries) {
      ldpp_dout(dpp, 20) << __func__ << ": source_zone=" << source_zone << ", key=" << key
			 << ", gen=" << gen << dendl;
    }
  }

  // 持锁跨越查表和唤醒，关闭流程不能同时摘除该线程。
  std::lock_guard l{data_sync_thread_lock};
  auto iter = data_sync_processor_threads.find(source_zone);
  // 来源区没有对应线程时忽略这批提示。
  if (iter == data_sync_processor_threads.end()) {
    ldpp_dout(dpp, 10) << __func__ << ": couldn't find sync thread for zone " << source_zone << ", skipping async data sync processing" << dendl;
    return;
  }

  RGWDataSyncProcessorThread *thread = iter->second;
  ceph_assert(thread);
  thread->wakeup_sync_shards(entries);
}

// 锁内取得元数据管理器的借用指针，未启动时返回空。
RGWMetaSyncStatusManager* RGWRados::get_meta_sync_manager()
{
  std::lock_guard l{meta_sync_thread_lock};
  if (meta_sync_processor_thread) {
    return meta_sync_processor_thread->get_manager();
  }
  return nullptr;
}

// 按来源区在锁内查找管理器，返回后不延长所属线程寿命。
RGWDataSyncStatusManager* RGWRados::get_data_sync_manager(const rgw_zone_id& source_zone)
{
  std::lock_guard l{data_sync_thread_lock};
  auto thread = data_sync_processor_threads.find(source_zone);
  if (thread == data_sync_processor_threads.end()) {
    return nullptr;
  }
  return thread->second->get_manager();
}

// 从目标池取得写对齐字节数，零表示没有对齐要求。
int RGWRados::get_required_alignment(const DoutPrefixProvider *dpp, const rgw_pool& pool, uint64_t *alignment)
{
  IoCtx ioctx;
  int r = open_pool_ctx(dpp, pool, ioctx, false, true);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_pool_ctx() returned " << r << dendl;
    return r;
  }

  bool req;
  // 先区分无需对齐和查询失败，后者不能当作零处理。
  r = ioctx.pool_requires_alignment2(&req);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: ioctx.pool_requires_alignment2() returned "
      << r << dendl;
    return r;
  }

  if (!req) {
    *alignment = 0;
    return 0;
  }

  uint64_t align;
  // 只有池要求对齐才查询实际粒度。
  r = ioctx.pool_required_alignment2(&align);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: ioctx.pool_required_alignment2() returned "
      << r << dendl;
    return r;
  }
  if (align != 0) {
    ldpp_dout(dpp, 20) << "required alignment=" << align << dendl;
  }
  *alignment = align;
  return 0;
}

// 按池粒度调整块长，非零对齐时至少保留一个对齐单位。
void RGWRados::get_max_aligned_size(uint64_t size, uint64_t alignment, uint64_t *max_size)
{
  if (alignment == 0) {
    *max_size = size;
    return;
  }

  // 配置值过小时结果可能超过原来的字节上限。
  if (size <= alignment) {
    *max_size = alignment;
    return;
  }

  // 较大的块长向下取整，避免下一块从未对齐偏移开始。
  *max_size = size - (size % alignment);
}

// 把网关配置的分块字节数换算为池可接受的块长。
int RGWRados::get_max_chunk_size(const rgw_pool& pool, uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment)
{
  uint64_t alignment;
  int r = get_required_alignment(dpp, pool, &alignment);
  if (r < 0) {
    return r;
  }

  // 调用方还需要安排条带边界时一并返回对齐粒度。
  if (palignment) {
    *palignment = alignment;
  }

  uint64_t config_chunk_size = cct->_conf->rgw_max_chunk_size;

  get_max_aligned_size(config_chunk_size, alignment, max_chunk_size);

  ldpp_dout(dpp, 20) << "max_chunk_size=" << *max_chunk_size << dendl;

  return 0;
}

// 先按对象和放置规则确定数据池，再取该池的分块限制。
int RGWRados::get_max_chunk_size(const rgw_placement_rule& placement_rule, const rgw_obj& obj,
                                 uint64_t *max_chunk_size, const DoutPrefixProvider *dpp, uint64_t *palignment)
{
  rgw_pool pool;
  // 放置解析失败时没有可信的对齐约束可用。
  if (!get_obj_data_pool(placement_rule, obj, &pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get data pool for object " << obj << dendl;
    return -EIO;
  }
  return get_max_chunk_size(pool, max_chunk_size, dpp, palignment);
}

// 把桶索引变更登记到当前日志布局对应的数据日志分片。
[[nodiscard]] int add_datalog_entry(const DoutPrefixProvider* dpp,
				    RGWDataChangesLog* datalog,
				    const RGWBucketInfo& bucket_info,
				    const std::string& hash_key,
				    uint32_t shard_id, optional_yield y)
{
  const auto& logs = bucket_info.layout.logs;
  // 没有日志代次时跳过登记。
  if (logs.empty()) {
    return 0;
  }
  const auto& log = logs.back();
  int effective_shard;
  // FIFO 日志分片数可与桶索引不同，必须用对象哈希键重新定位。
  if (log.layout.type == rgw::BucketLogType::FIFO) {
    effective_shard = RGWSI_BucketIndex_RADOS::bucket_shard_index(
        hash_key, log.layout.fifo.num_shards);
  } else {
    effective_shard = shard_id;
  }
  // 数据日志记录的是需要同步的桶分片，写入失败另行返回。
  int r = datalog->add_entry(dpp, bucket_info, log, effective_shard, y);
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed writing data log" << dendl;
  }
  // DataLog error *is* fatal so that if we fail to write to the
  // semaphore set we return an error.
  return r;
}

// 异步请求保留回到索引完成管理器的入口。
class RGWIndexCompletionManager;

// 保存异步索引操作所需的独立副本，允许请求退出后重新提交。
struct complete_op_data {
  // 串行化停止标志更新与回调对管理器的访问。
  ceph::mutex lock = ceph::make_mutex("complete_op_data");
  // 提交给底层异步写接口的完成句柄。
  AioCompletion *rados_completion{nullptr};
  // 在途集合的本地分组号，与桶索引分片号无关。
  int manager_shard_id{-1};
  // 回调用它注销在途项或转交重试线程。
  RGWIndexCompletionManager *manager{nullptr};
  // 重新定位桶分片时需要原对象及其哈希来源。
  rgw_obj obj;
  // 重试必须保留增加、删除或取消的原始语义。
  RGWModifyOp op;
  // 关联同一次索引准备操作的标识。
  string tag;
  // 对象池及写版本用于判断索引更新的新旧。
  rgw_bucket_entry_ver ver;
  // 目录键保留对象名和实例信息。
  cls_rgw_obj_key key;
  // 重试时重放原目录项的元数据快照。
  rgw_bucket_dir_entry_meta dir_meta;
  // 本次完成操作还需移除的其他目录键。
  list<cls_rgw_obj_key> remove_objs;
  // 保存对象类的日志开关，FIFO 布局下即使已写桶日志也为假。
  bool log_op;
  // 保留桶索引日志的操作标志位。
  uint16_t bilog_op;
  // 记录已经过的区域和桶，供同步链路识别。
  rgw_zone_set zones_trace;

  // 管理器退出后到达的回调只清理自身。
  bool stopped{false};

  // 在请求锁内标记停机，使迟到回调跳过管理器。
  void stop() {
    std::lock_guard l{lock};
    stopped = true;
  }
};

// 跟踪异步索引完成请求，把重分片冲突移交后台重试。
class RGWIndexCompletionManager {
  // 重试线程通过驱动重新加载桶布局。
  RGWRados* const store;
  // 按线程池配置划分本地在途集合。
  const uint32_t num_shards;
  // 每把锁只保护对应编号的在途集合。
  ceph::containers::tiny_vector<ceph::mutex> locks;
  // 保存已注册且尚未由回调摘除的请求。
  std::vector<set<complete_op_data*>> completions;
  // 等待重分片重试的请求已离开在途集合。
  std::vector<complete_op_data*> retry_completions;

  // 入队和停机都会唤醒后台消费者。
  std::condition_variable cond;
  // 保护回调追加队列与后台整批取走队列的交接。
  std::mutex retry_completions_lock;
  // 消费线程据此退出等待和外层循环。
  bool _stop{false};
  // 独立线程承担可能阻塞的布局刷新和重放。
  std::thread retry_thread;

  // used to distribute the completions and the locks they use across
  // their respective vectors; it will get incremented and can wrap
  // around back to 0 without issue
  // 轮转分配本地锁，避免所有提交竞争同一集合。
  std::atomic<uint32_t> cur_shard {0};

  // 后台入口接收已经从在途集合移交的重试请求。
  void process();
  
  // 回调通过此接口把请求副本交给重试队列。
  void add_completion(complete_op_data *completion);
  
  // 先等重试线程退出，再逐组标记仍在途的回调。
  void stop() {
    if (retry_thread.joinable()) {
      _stop = true;
      cond.notify_all();
      retry_thread.join();
    }

    for (uint32_t i = 0; i < num_shards; ++i) {
      // 持分组锁遍历期间不能同时从该组注销请求。
      std::lock_guard l{locks[i]};
      for (auto c : completions[i]) {
        // 这里还会取得请求锁，回调则持请求锁进入注销路径。
        c->stop();
      }
    }
    completions.clear();
  }
  
  // 原子递增后取模，将提交分散到不同的本地跟踪集合。
  uint32_t next_shard() {
    return cur_shard++ % num_shards;
  }

public:
  // 先建立与线程池规模对应的锁和集合，再启动重试线程。
  RGWIndexCompletionManager(RGWRados *_driver) :
    store(_driver),
    num_shards(store->ctx()->_conf->rgw_thread_pool_size),
    locks{ceph::make_lock_container<ceph::mutex>(
      num_shards,
      [](const size_t i) {
        return ceph::make_mutex("RGWIndexCompletionManager::lock::" +
				std::to_string(i));
      })},
    completions(num_shards),
    retry_thread(&RGWIndexCompletionManager::process, this)
    {}

  // 析构前停止队列消费者并标记尚未返回的请求。
  ~RGWIndexCompletionManager() {
    stop();
  }

  // 返回带底层完成句柄的请求副本，调用者随后用它发起异步写。
  void create_completion(const rgw_obj& obj,
                         RGWModifyOp op, string& tag,
                         rgw_bucket_entry_ver& ver,
                         const cls_rgw_obj_key& key,
                         rgw_bucket_dir_entry_meta& dir_meta,
                         list<cls_rgw_obj_key> *remove_objs, bool log_op,
                         uint16_t bilog_op,
                         rgw_zone_set *zones_trace,
                         complete_op_data **result);

  // 返回真表示回调应销毁请求，假表示重试线程接手。
  bool handle_completion(completion_t cb, complete_op_data *arg);

  CephContext* ctx() {
    return store->ctx();
  }
};

// 底层完成回调根据停止状态和重试结果决定释放责任。
static void obj_complete_cb(completion_t cb, void *arg)
{
  complete_op_data *completion = reinterpret_cast<complete_op_data*>(arg);
  completion->lock.lock();
  // 已停止时跳过管理器访问，解锁后直接销毁请求。
  if (completion->stopped) {
    completion->lock.unlock(); /* can drop lock, no one else is referencing us */
    delete completion;
    return;
  }
  // 返回假表示重试队列已接手，回调不得再删除该项。
  bool need_delete = completion->manager->handle_completion(cb, completion);
  completion->lock.unlock();
  if (need_delete) {
    delete completion;
  }
}

// 批量重放因桶重分片被拒绝的索引完成操作。
void RGWIndexCompletionManager::process()
{
  DoutPrefix dpp(store->ctx(), dout_subsys, "rgw index completion thread: ");
  while(!_stop) {
    std::vector<complete_op_data*> comps;

    {
      std::unique_lock l{retry_completions_lock};
      // 等待时释放队列锁，唤醒后重新检查退出和非空条件。
      cond.wait(l, [this](){return _stop || !retry_completions.empty();});
      // 停机优先于取队列，等待线程退出不保证排队项都已重放。
      if (_stop) {
        return;
      }
      // 锁内换出整批请求，后续阻塞操作在锁外执行。
      retry_completions.swap(comps);
    }

    for (auto c : comps) {
      // 每轮接管一项，即使中途跳过也会释放副本。
      std::unique_ptr<complete_op_data> up{c};

      ldpp_dout(&dpp, 20) << __func__ << "(): handling completion for key=" << c->key << dendl;

      RGWRados::BucketShard bs(store);
      RGWBucketInfo bucket_info;

      // 用当前桶信息重新定位分片，定位失败不再排队。
      int r = bs.init(c->obj.bucket, c->obj, &bucket_info, &dpp, null_yield);
      if (r < 0) {
        ldpp_dout(&dpp, 0) << "ERROR: " << __func__ << "(): failed to initialize BucketShard, obj=" << c->obj << " r=" << r << dendl;
        /* not much to do */
        continue;
      }

      // 重放中分片消失可重新定位，重分片忙则等待布局变化后再试。
      r = store->guard_reshard(&dpp, &bs, c->obj, bucket_info,
			     [&](RGWRados::BucketShard *bs) -> int {
			       const bool bitx = ctx()->_conf->rgw_bucket_index_transaction_instrumentation;
			       ldout_bitx(bitx, &dpp, 10) <<
				 "ENTERING " << __func__ << ": bucket-shard=" << bs <<
				 " obj=" << c->obj << " tag=" << c->tag <<
				 " op=" << c->op << ", remove_objs=" << c->remove_objs << dendl_bitx;
			       ldout_bitx(bitx, &dpp, 25) <<
				 "BACKTRACE: " << __func__ << ": " << ClibBackTrace(1) << dendl_bitx;

			       librados::ObjectWriteOperation o;
			       // 要求索引对象已存在，避免在旧布局中意外创建分片。
			       o.assert_exists();
			       // 即使刚重定位过也要在存储端重新检查分片是否仍可写。
			       cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
			       // 在同一对象操作中校验分片状态并重放原事务标识。
			       cls_rgw_bucket_complete_op(o, c->op, c->tag, c->ver, c->key, c->dir_meta, &c->remove_objs,
							  c->log_op, c->bilog_op, &c->zones_trace);
			       int ret = bs->bucket_obj.operate(&dpp, std::move(o), null_yield);
			       ldout_bitx(bitx, &dpp, 10) <<
				 "EXITING " << __func__ << ": ret=" << dendl_bitx;
			       return ret;
                             }, null_yield);
      // 后台重放失败后直接结束该项，原请求已无法接收错误。
      if (r < 0) {
        ldpp_dout(&dpp, 0) << "ERROR: " << __func__ << "(): bucket index completion failed, obj=" << c->obj << " r=" << r << dendl;
        /* ignoring error, can't do anything about it */
        continue;
      }

      // 只有对象类负责记桶日志时才补数据日志，重放不会再次推送 FIFO。
      if (c->log_op) {
        /* this null_yield can stay for now since we're in our own
         * thread */
        std::ignore = add_datalog_entry(&dpp, store->svc.datalog_rados,
                                        bucket_info, c->obj.get_hash_object(),
                                        bs.shard_id, null_yield);
        /* if there is an error we can ignore it, as a) there's
         * nothing we can do and b) it's already logged in
         * add_datalog_entry */
      }
    }
  }
}

// 在提交前复制重放参数并注册回调上下文。
void RGWIndexCompletionManager::create_completion(const rgw_obj& obj,
                                                  RGWModifyOp op, string& tag,
                                                  rgw_bucket_entry_ver& ver,
                                                  const cls_rgw_obj_key& key,
                                                  rgw_bucket_dir_entry_meta& dir_meta,
                                                  list<cls_rgw_obj_key> *remove_objs, bool log_op,
                                                  uint16_t bilog_op,
                                                  rgw_zone_set *zones_trace,
                                                  complete_op_data **result)
{
  complete_op_data *entry = new complete_op_data;

  // 分组号随请求轮转，回调按原号注销。
  int shard_id = next_shard();

  entry->manager_shard_id = shard_id;
  entry->manager = this;
  entry->obj = obj;
  entry->op = op;
  entry->tag = tag;
  entry->ver = ver;
  entry->key = key;
  entry->dir_meta = dir_meta;
  entry->log_op = log_op;
  entry->bilog_op = bilog_op;

  // 逐项复制关联删除键，避免引用请求栈上的列表。
  if (remove_objs) {
    for (auto iter = remove_objs->begin(); iter != remove_objs->end(); ++iter) {
      entry->remove_objs.push_back(*iter);
    }
  }

  // 有同步轨迹则继承，否则从本区和当前桶开始。
  if (zones_trace) {
    entry->zones_trace = *zones_trace;
  } else {
    entry->zones_trace.insert(store->svc.zone->get_zone().id, obj.bucket.get_key());
  }

  *result = entry;

  // 将请求副本作为回调参数交给底层完成句柄。
  entry->rados_completion = librados::Rados::aio_create_completion(entry, obj_complete_cb);

  // 持对应分组锁登记在途项，供回调或停机流程查找。
  std::lock_guard l{locks[shard_id]};
  const auto ok = completions[shard_id].insert(entry).second;
  ceph_assert(ok);
}

// 在队列锁内移交失败请求，解锁后通知消费者。
void RGWIndexCompletionManager::add_completion(complete_op_data *completion) {
  {
    std::lock_guard l{retry_completions_lock};
    retry_completions.push_back(completion);
  }
  // 释放队列锁后再通知，消费者醒来即可竞争取走本批任务。
  cond.notify_all();
}

// 注销已回调的请求并决定是否保留上下文重试。
bool RGWIndexCompletionManager::handle_completion(completion_t cb, complete_op_data *arg)
{
  int shard_id = arg->manager_shard_id;
  {
    std::lock_guard l{locks[shard_id]};

    auto& comps = completions[shard_id];

    auto iter = comps.find(arg);
    // 查不到登记项时不再入队，交回回调释放。
    if (iter == comps.end()) {
      ldout(arg->manager->ctx(), 0) << __func__ << "(): cannot find completion for obj=" << arg->key << dendl;
      return true;
    }

    // 先从在途集合摘除，再在分组锁外决定重试。
    comps.erase(iter);
  }

  // 使用完成句柄取得实际执行结果，区别于提交时的返回值。
  int r = rados_aio_get_return_value(cb);
  // 只有重分片忙才转后台，其他错误与成功一样结束跟踪。
  if (r != -ERR_BUSY_RESHARDING) {
    ldout(arg->manager->ctx(), 20) << __func__ << "(): completion " << 
      (r == 0 ? "ok" : "failed with " + to_string(r)) << 
      " for obj=" << arg->key << dendl;
    return true;
  }
  // 入队后消费者即可取走指针，返回假让回调跳过删除。
  add_completion(arg);
  ldout(arg->manager->ctx(), 20) << __func__ << "(): async completion added for obj=" << arg->key << dendl;
  return false;
}

// 按后台任务的依赖关系停止工作，再释放驱动持有的服务和缓存。
void RGWRados::finalize()
{
  if (run_sync_thread) {
    // 先锁元数据线程再锁数据线程表，向全部同步任务发出停止信号。
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread->set_down_flag();
    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      thread->set_down_flag();
    }
    if (sync_log_trimmer) {
      sync_log_trimmer->set_down_flag();
    }
  }

  /* Before joining any sync threads, drain outstanding requests &
   * mark the async_processor as going_down() */
  // 停止异步处理器后再等待同步线程结束。
  if (svc.async_processor) {
    svc.async_processor->stop();
  }

  if (run_sync_thread) {
    // 按发信号时的锁顺序等待线程退出，期间阻止外部唤醒。
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread->stop();

    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      thread->stop();
    }
    if (sync_log_trimmer) {
      sync_log_trimmer->stop();
    }
  }
  if (run_sync_thread) {
    // https://github.com/ceph/ceph/commit/9106e8ad3121a503bf49a7334367849756bd1291
    // coverity[missing_lock:SUPPRESS]
    delete meta_sync_processor_thread;
    meta_sync_processor_thread = NULL;
    // 在数据线程表锁内释放各来源线程并清空映射。
    std::lock_guard dl{data_sync_thread_lock};
    for (auto iter : data_sync_processor_threads) {
      RGWDataSyncProcessorThread *thread = iter.second;
      delete thread;
    }
    data_sync_processor_threads.clear();
    delete sync_log_trimmer;
    sync_log_trimmer = nullptr;
    bucket_trim = boost::none;
  }
  // 通知线程仍可能使用区域连接，先停止再关闭服务。
  if (meta_notifier) {
    meta_notifier->stop();
    delete meta_notifier;
  }
  if (data_notifier) {
    data_notifier->stop();
    delete data_notifier;
  }
  delete sync_tracer;
  
  // 仅在启动过恢复处理器时主动停止它。
  if (use_restore_thread) {
    restore->stop_processor();
  }
  restore = NULL;

  delete lc;
  lc = NULL; 

  delete gc;
  gc = NULL;

  delete obj_expirer;
  obj_expirer = NULL;

  // 配额处理器通过配套接口释放，协程注册表则归还引用。
  RGWQuotaHandler::free_handler(quota_handler);
  if (cr_registry) {
    cr_registry->put();
  }

  // 服务关闭后再销毁与服务缓存关联的本地缓存。
  svc.shutdown();

  delete binfo_cache;
  delete obj_tombstone_cache;
  delete topic_cache;
  if (d3n_data_cache)
    delete d3n_data_cache;

  // 先唤醒重分片等待者，再放弃驱动所持引用。
  if (reshard_wait.get()) {
    reshard_wait->stop();
    reshard_wait.reset();
  }

  if (run_reshard_thread) {
    reshard->stop_processor();
  }
  delete reshard;

  // 通知服务和旧主题迁移共用此启动开关。
  if (run_notification_thread) {
    rgw::notify::shutdown();
    v1_topic_migration.stop();
  }

  if (run_bucket_logging_thread) {
    rgw::bucketlogging::shutdown();
  }

  // 析构索引完成管理器时等待重试线程退出。
  delete index_completion_manager;
}

/** 
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
// 复用网关上下文建立集群连接并准备协程注册表。
int RGWRados::init_rados()
{
  int ret = 0;

  ret = rados.init_with_context(cct);
  if (ret < 0) {
    return ret;
  }
  // 连接失败时后续服务还没有可用的集群句柄。
  ret = rados.connect();
  if (ret < 0) {
    return ret;
  }

  auto crs = std::unique_ptr<RGWCoroutinesManagerRegistry>{
    new RGWCoroutinesManagerRegistry(cct)};
  ret = crs->hook_to_admin_command("cr dump");
  if (ret < 0) {
    return ret;
  }

  // 初始化成功后由驱动接管注册表引用。
  cr_registry = crs.release();

  // 仅在启用数据缓存时分配本地缓存实例。
  if (use_datacache) {
    d3n_data_cache = new D3nDataCache();
    d3n_data_cache->init(cct);
  }

  return ret;
}

int RGWRados::register_to_service_map(const DoutPrefixProvider *dpp, const string& daemon_type, const map<string, string>& meta)
{
  string name = cct->_conf->name.get_id();
  if (name.compare(0, 4, "rgw.") == 0) {
    name = name.substr(4);
  }
  map<string,string> metadata = meta;
  metadata["num_handles"] = "1"s;
  metadata["zonegroup_id"] = svc.zone->get_zonegroup().get_id();
  metadata["zonegroup_name"] = svc.zone->get_zonegroup().get_name();
  metadata["zone_name"] = svc.zone->zone_name();
  metadata["zone_id"] = svc.zone->zone_id().id;
  metadata["realm_name"] = svc.zone->get_realm().get_name();
  metadata["realm_id"] = svc.zone->get_realm().get_id();
  metadata["id"] = name;
  auto service_unique_id = cct->_conf.get_val<std::string>("service_unique_id");
  if (!service_unique_id.empty()) {
    metadata["service_unique_id"] = std::move(service_unique_id);
  }
  int ret = rados.service_daemon_register(
    daemon_type,
    stringify(rados.get_instance_id()),
    metadata);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: service_daemon_register() returned ret=" << ret << ": " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  return 0;
}

int RGWRados::update_service_map(const DoutPrefixProvider *dpp, std::map<std::string, std::string>&& status)
{
  int ret = rados.service_daemon_update_status(std::move(status));
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: service_daemon_update_status() returned ret=" << ret << ": " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  return 0;
}

/**
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
// 连接和区域服务就绪后，打开各池并按区域能力启动后台任务。
int RGWRados::init_complete(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  int ret;

  /*
   * create sync module instance even if we don't run sync thread, might need it for radosgw-admin
   */
  // 从区域服务取得当前同步模块，后续任务依赖其导出能力。
  sync_module = svc.sync_modules->get_sync_module();

  // 依次建立长期使用的池上下文，任一失败都在发布就绪标志前返回。
  ret = open_root_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_gc_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_lc_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_restore_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  // 恢复任务还使用新接口，需为同一池准备另一种上下文。
  ret = open_restore_pool_neo_ctx(dpp);
  if (ret < 0)
    return ret;
  
  ret = open_objexp_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_reshard_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_notif_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_logging_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  ret = open_vector_pool_ctx(dpp);
  if (ret < 0)
    return ret;

  // 所有池均已打开，此时尚未启动全部后台线程。
  pools_initialized = true;

  // 在对象写入前准备异步索引回调和重试线程。
  index_completion_manager = new RGWIndexCompletionManager(this);

  // 允许使用回收队列和在本进程消费队列由不同开关控制。
  if (use_gc) {
    gc = new RGWGC();
    gc->initialize(cct, this, y);
  } else {
    ldpp_dout(dpp, 5) << "note: GC not initialized" << dendl;
  }

  obj_expirer = new RGWObjectExpirer(this->driver);

  // 对象过期扫描与垃圾回收线程在此一同启动。
  if (use_gc_thread && use_gc) {
    gc->start_processor();
    obj_expirer->start_processor();
  }

  auto& current_period = svc.zone->get_current_period();
  auto& zonegroup = svc.zone->get_zonegroup();
  auto& zone_params = svc.zone->get_zone_params();
  auto& zone = svc.zone->get_zone();

  // 将桶实例缓存挂到服务缓存上，使底层变化可以传递失效通知。
  binfo_cache = new RGWChainedCacheImpl<bucket_info_entry>;
  binfo_cache->init(svc.cache);

  // 桶主题单独缓存，使用同一个失效来源。
  topic_cache = new RGWChainedCacheImpl<pubsub_bucket_topics_entry>;
  topic_cache->init(svc.cache);

  // 生命周期和恢复处理器即使不启动后台线程也先初始化。
  lc = new RGWLC();
  lc->initialize(cct, this->driver);

  restore = make_unique<rgw::restore::Restore>();
  ret = restore->initialize(cct, this->driver);

  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize restore thread" << dendl;
    return ret;
  }

  // 配额处理器供写前检查及写后统计更新共用。
  quota_handler = RGWQuotaHandler::generate_handler(this->driver, quota_threads);

  // 优先采用本地覆盖值，再限制到实现支持的分片上限。
  bucket_index_max_shards = (cct->_conf->rgw_override_bucket_index_max_shards ? cct->_conf->rgw_override_bucket_index_max_shards :
                             zone.bucket_index_max_shards);
  if (bucket_index_max_shards > get_max_bucket_shards()) {
    bucket_index_max_shards = get_max_bucket_shards();
    ldpp_dout(dpp, 1) << __func__ << " bucket index max shards is too large, reset to value: "
      << get_max_bucket_shards() << dendl;
  }
  ldpp_dout(dpp, 20) << __func__ << " bucket index max shards: " << bucket_index_max_shards << dendl;

  // 有数据通知目标时才缓存已删除对象的时间信息。
  bool need_tombstone_cache = !svc.zone->get_zone_data_notify_to_map().empty(); /* have zones syncing from us */

  if (need_tombstone_cache) {
    obj_tombstone_cache = new tombstone_cache_t(cct->_conf->rgw_obj_tombstone_cache_size);
  }

  // 前台请求也要等待重分片，因此等待对象独立于后台线程创建。
  reshard_wait = std::make_shared<RGWReshardWait>();

  reshard = new RGWReshard(this->driver);

  // disable reshard thread based on zone/zonegroup support
  // 启动开关和区域能力必须同时允许重分片。
  run_reshard_thread = run_reshard_thread && svc.zone->can_reshard();

  /* no point of running sync thread if we don't have a master zone configured
    or there is no rest_master_conn */
  // 无同步需求时不创建同步处理线程。
  if (!svc.zone->need_to_sync()) {
    run_sync_thread = false;
  }

  // 元数据主区从当前周期的日志取变更并发送通知。
  if (svc.zone->is_meta_master()) {
    auto md_log = svc.mdlog->get_log(current_period.get_id());
    meta_notifier = new RGWMetaNotifier(this, md_log);
    meta_notifier->start();
  }

  /* init it anyway, might run sync through radosgw-admin explicitly */
  sync_tracer = new RGWSyncTraceManager(cct, cct->_conf->rgw_sync_trace_history_size);
  sync_tracer->init(this);
  ret = sync_tracer->hook_to_admin_command();
  if (ret < 0) {
    return ret;
  }

  if (run_sync_thread) {
    for (const auto &pt: zonegroup.placement_targets) {
      if (zone_params.placement_pools.find(pt.second.name)
          == zone_params.placement_pools.end()){
        ldpp_dout(dpp, 0) << "WARNING: This zone does not contain the placement target "
                      << pt.second.name << " present in zonegroup" << dendl;
      }
    }
    auto async_processor = svc.async_processor;
    // 锁住元数据线程入口直到初始化和启动完成，唤醒方不会看到半初始化对象。
    std::lock_guard l{meta_sync_thread_lock};
    meta_sync_processor_thread = new RGWMetaSyncProcessorThread(this->driver, async_processor, cfgstore);
    ret = meta_sync_processor_thread->init(dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize meta sync thread" << dendl;
      return ret;
    }
    meta_sync_processor_thread->start();

    // configure the bucket trim manager
    rgw::BucketTrimConfig config;
    rgw::configure_bucket_trim(cct, config);

    // 在安装数据日志观察者前完成桶日志裁剪管理器初始化。
    bucket_trim.emplace(this->driver, config);
    ret = bucket_trim->init();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start bucket trim manager" << dendl;
      return ret;
    }
    svc.datalog_rados->set_observer(&*bucket_trim);

    // 按元数据锁再数据锁的顺序，为每个来源区启动并登记线程。
    std::lock_guard dl{data_sync_thread_lock};
    for (auto source_zone : svc.zone->get_data_sync_source_zones()) {
      ldpp_dout(dpp, 5) << "starting data sync thread for zone " << source_zone->name << dendl;
      auto *thread = new RGWDataSyncProcessorThread(this->driver, svc.async_processor, source_zone, cfgstore);
      ret = thread->init(dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to initialize data sync thread" << dendl;
        return ret;
      }
      thread->start();
      data_sync_processor_threads[rgw_zone_id(source_zone->id)] = thread;
    }
    auto interval = cct->_conf->rgw_sync_log_trim_interval;
    // 裁剪间隔为正才启动专属协程线程。
    if (interval > 0) {
      sync_log_trimmer = new RGWSyncLogTrimThread(this->driver, &*bucket_trim, interval);
      ret = sync_log_trimmer->init(dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to initialize sync log trim thread" << dendl;
        return ret;
      }
      sync_log_trimmer->start();
    }
  }
  // 数据变更通知可独立于本区的拉取线程启用。
  if (cct->_conf->rgw_data_notify_interval_msec) {
    data_notifier = new RGWDataNotifier(this);
    data_notifier->start();
  }

  // 分别按启动选项运行生命周期、恢复和重分片处理器。
  if (use_lc_thread)
    lc->start_processor();

  if (use_restore_thread)
    restore->start_processor();

  if (run_reshard_thread)  {
    reshard->start_processor();
  }

  if (run_bucket_logging_thread) {
    if (!rgw::bucketlogging::init(dpp, this->driver, *svc.site)) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize bucket logging manager" << dendl;
    }
      ldpp_dout(dpp, 0) << "INFO: initialized bucket logging manager" << dendl;
  }
  if (run_notification_thread) {
    if (!rgw::notify::init(dpp, driver, *svc.site)) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize notification manager" << dendl;
    }

    using namespace rgw;
    // 只有元数据主站且所有区域组支持新版通知时才迁移旧主题。
    if (svc.site->is_meta_master() &&
        all_zonegroups_support(*svc.site, zone_features::notification_v2)) {
      // 将迁移交给独立执行器，启动流程不在这里等待迁移结束。
      boost::asio::spawn(v1_topic_migration, [this] (boost::asio::yield_context yield) {
            DoutPrefix dpp{cct, dout_subsys, "v1 topic migration: "};
            rgwrados::topic_migration::migrate(&dpp, driver, v1_topic_migration, yield);
          }, [] (std::exception_ptr eptr) {
            if (eptr) std::rethrow_exception(eptr);
          });
      // TODO: we run this on a separate thread so shutdown can cancel it with
      // v1_topic_migration.stop(), but we could run it on the global thread
      // pool and cancel spawn() with a cancellation_signal instead
      v1_topic_migration.start(1);
    }
  }
  return ret;
}

// 按访问模式选择精简服务集或带同步和后台选项的完整服务集。
int RGWRados::init_svc(bool raw, const DoutPrefixProvider *dpp,
           bool background_tasks, // Ignored when `raw`
           const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore)
{
  if (raw) {
    return svc.init_raw(cct, driver, use_cache, null_yield, dpp, site, cfgstore);
  }

  return svc.init(cct, driver, use_cache, run_sync_thread, background_tasks, null_yield, dpp, site, cfgstore);
}

/** 
 * Initialize the RADOS instance and prepare to do other ops
 * Returns 0 on success, -ERR# on failure.
 */
// 按集群连接、区域服务、控制接口的依赖次序初始化驱动。
int RGWRados::init_begin(CephContext* _cct, const DoutPrefixProvider *dpp,
			 bool background_tasks,
       const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore)
{
  set_context(_cct);
  auto ret = init_rados();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize librados (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  // 服务初始化失败时不能继续绑定桶等控制接口。
  ret = init_svc(false, dpp, background_tasks, site, cfgstore);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to init services (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  ret = ctl.init(&svc, driver, *get_rados_handle(), dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to init ctls (ret=" << cpp_strerror(-ret) << ")" << dendl;
    return ret;
  }

  // 区域工具就绪后生成本机请求使用的主机标识。
  host_id = svc.zone_utils->gen_host_id();

  return 0;
}

/**
 * Open the pool used as root for this gateway
 * Returns: 0 on success, -ERR# otherwise.
 */
// 在区域配置的根池上建立域元数据访问上下文。
int RGWRados::open_root_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().domain_root, root_pool_ctx, true, true);
}

// 将回收链操作绑定到本区垃圾回收池。
int RGWRados::open_gc_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().gc_pool, gc_pool_ctx, true, true);
}

// 生命周期任务从本区配置取得工作池。
int RGWRados::open_lc_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().lc_pool, lc_pool_ctx, true, true);
}

// 为传统恢复接口打开恢复任务池。
int RGWRados::open_restore_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().restore_pool, restore_pool_ctx, true, true);
}

// 为新恢复接口同步取得上下文，并把异常转成驱动错误码。
int RGWRados::open_restore_pool_neo_ctx(const DoutPrefixProvider *dpp)
{
  maybe_warn_about_blocking(dpp);
  try {
    restore_pool_neo_ctx = rgw::init_iocontext(dpp, driver->get_neorados(),
		                       svc.zone->get_zone_params().restore_pool,
				       rgw::create, ceph::async::use_blocked);

  } catch (const boost::system::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ": Failed to initialized ioctx: "
	   	       << e.what()
	      	       << ", for restore pool" << dendl;
    return ceph::from_error_code(e.code());
  }
  return 0;
}


// 对象过期提示使用区域日志池中的独立上下文。
int RGWRados::open_objexp_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, objexp_pool_ctx, true, true);
}

// 将重分片队列访问绑定到区域重分片池。
int RGWRados::open_reshard_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().reshard_pool, reshard_pool_ctx, true, true);
}

// 打开通知服务存取持久状态的池。
int RGWRados::open_notif_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().notif_pool, notif_pool_ctx, true, true);
}

// 桶访问日志使用区域指定的专用池。
int RGWRados::open_logging_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().bucket_logging_pool, logging_pool_ctx, true, true);
}

// 通用开池入口允许缺池时创建，并转交键值密集和大容量提示。
int RGWRados::open_pool_ctx(const DoutPrefixProvider *dpp, const rgw_pool& pool, librados::IoCtx& io_ctx,
			    bool mostly_omap, bool bulk)
{
  constexpr bool create = true; // create the pool if it doesn't exist
  return rgw_init_ioctx(dpp, get_rados_handle(), pool, io_ctx, create, mostly_omap, bulk);
}

// 按本区配置建立向量存储上下文。
int RGWRados::open_vector_pool_ctx(const DoutPrefixProvider *dpp)
{
  return rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().vector_pool, vector_pool_ctx, true, true);
}

/**** logs ****/

struct log_list_state {
  string prefix;
  librados::IoCtx io_ctx;
  librados::NObjectIterator obit;
};

int RGWRados::log_list_init(const DoutPrefixProvider *dpp, const string& prefix, RGWAccessHandle *handle)
{
  log_list_state *state = new log_list_state;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, state->io_ctx);
  if (r < 0) {
    delete state;
    return r;
  }
  try {
    state->prefix = prefix;
    state->obit = state->io_ctx.nobjects_begin();
    *handle = (RGWAccessHandle)state;
    return 0;
  } catch (const std::system_error& e) {
    r = -e.code().value();
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

int RGWRados::log_list_next(RGWAccessHandle handle, string *name)
{
  log_list_state *state = static_cast<log_list_state *>(handle);
  while (true) {
    if (state->obit == state->io_ctx.nobjects_end()) {
      delete state;
      return -ENOENT;
    }
    if (state->prefix.length() &&
	state->obit->get_oid().find(state->prefix) != 0) {
      state->obit++;
      continue;
    }
    *name = state->obit->get_oid();
    state->obit++;
    break;
  }
  return 0;
}

int RGWRados::log_remove(const DoutPrefixProvider *dpp, const string& name)
{
  librados::IoCtx io_ctx;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, io_ctx);
  if (r < 0)
    return r;
  return io_ctx.remove(name);
}

struct log_show_state {
  librados::IoCtx io_ctx;
  bufferlist bl;
  bufferlist::const_iterator p;
  string name;
  uint64_t pos;
  bool eof;
  log_show_state() : pos(0), eof(false) {}
};

int RGWRados::log_show_init(const DoutPrefixProvider *dpp, const string& name, RGWAccessHandle *handle)
{
  log_show_state *state = new log_show_state;
  int r = rgw_init_ioctx(dpp, get_rados_handle(), svc.zone->get_zone_params().log_pool, state->io_ctx);
  if (r < 0) {
    delete state;
    return r;
  }
  state->name = name;
  *handle = (RGWAccessHandle)state;
  return 0;
}

int RGWRados::log_show_next(const DoutPrefixProvider *dpp, RGWAccessHandle handle, rgw_log_entry *entry)
{
  log_show_state *state = static_cast<log_show_state *>(handle);
  off_t off = state->p.get_off();

  ldpp_dout(dpp, 10) << "log_show_next pos " << state->pos << " bl " << state->bl.length()
	   << " off " << off
	   << " eof " << (int)state->eof
	   << dendl;
  // read some?
  unsigned chunk = 1024*1024;
  if ((state->bl.length() - off) < chunk/2 && !state->eof) {
    bufferlist more;
    int r = state->io_ctx.read(state->name, more, chunk, state->pos);
    if (r < 0)
      return r;
    state->pos += r;
    bufferlist old;
    try {
      old.substr_of(state->bl, off, state->bl.length() - off);
    } catch (buffer::error& err) {
      return -EINVAL;
    }
    state->bl = std::move(old);
    state->bl.claim_append(more);
    state->p = state->bl.cbegin();
    if ((unsigned)r < chunk)
      state->eof = true;
    ldpp_dout(dpp, 10) << " read " << r << dendl;
  }

  if (state->p.end())
    return 0;  // end of file
  try {
    decode(*entry, state->p);
  }
  catch (const buffer::error &e) {
    return -EINVAL;
  }
  return 1;
}

/**
 * usage_log_hash: get usage log key hash, based on name and index
 *
 * Get the usage object name. Since a user may have more than 1
 * object holding that info (multiple shards), we use index to
 * specify that shard number. Once index exceeds max shards it
 * wraps.
 * If name is not being set, results for all users will be returned
 * and index will wrap only after total shards number.
 *
 * @param cct [in] ceph context
 * @param name [in] user name
 * @param hash [out] hash value
 * @param index [in] shard index number 
 */
// 将用户哈希和轮转下标映射到有限的用量日志对象集合。
static void usage_log_hash(CephContext *cct, const string& name, string& hash, uint32_t index)
{
  uint32_t val = index;

  // 指定用户时先限制该用户可跨越的分片数，空用户名则遍历全局分片。
  if (!name.empty()) {
    int max_user_shards = cct->_conf->rgw_usage_max_user_shards;
    val %= max_user_shards;
    val += ceph_str_hash_linux(name.c_str(), name.size());
  }
  char buf[17];
  int max_shards = cct->_conf->rgw_usage_max_shards;
  snprintf(buf, sizeof(buf), RGW_USAGE_OBJ_PREFIX "%u", (unsigned)(val % max_shards));
  hash = buf;
}

// 先按日志对象归并本批用量，再逐对象写入。
int RGWRados::log_usage(const DoutPrefixProvider *dpp, map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y)
{
  uint32_t index = 0;

  map<string, rgw_usage_log_info> log_objs;

  string hash;
  string last_user;

  /* restructure usage map, zone by object hash */
  map<rgw_user_bucket, RGWUsageBatch>::iterator iter;
  for (iter = usage_info.begin(); iter != usage_info.end(); ++iter) {
    const rgw_user_bucket& ub = iter->first;
    RGWUsageBatch& info = iter->second;

    // 缺少用户标识的批次无法按用户分片，直接跳过。
    if (ub.user.empty()) {
      ldpp_dout(dpp, 0) << "WARNING: RGWRados::log_usage(): user name empty (bucket=" << ub.bucket << "), skipping" << dendl;
      continue;
    }

    // 同一用户相邻的桶复用选定分片，换用户时才推进轮转下标。
    if (ub.user != last_user) {
      /* index *should* be random, but why waste extra cycles
         in most cases max user shards is not going to exceed 1,
         so just incrementing it */
      usage_log_hash(cct, ub.user, hash, index++);
    }
    last_user = ub.user;
    vector<rgw_usage_log_entry>& v = log_objs[hash].entries;

    // 把各时间段的用量记录追加到对应日志对象。
    for (auto miter = info.m.begin(); miter != info.m.end(); ++miter) {
      v.push_back(miter->second);
    }
  }

  map<string, rgw_usage_log_info>::iterator liter;

  // 分片独立写入，出错返回时先前的分片可能已经成功。
  for (liter = log_objs.begin(); liter != log_objs.end(); ++liter) {
    int r = cls_obj_usage_log_add(dpp, liter->first, liter->second, y);
    if (r < 0)
      return r;
  }
  return 0;
}

int RGWRados::read_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const string& bucket_name, uint64_t start_epoch, uint64_t end_epoch,
                         uint32_t max_entries, bool *is_truncated, RGWUsageIter& usage_iter, map<rgw_user_bucket,
			 rgw_usage_log_entry>& usage)
{
  uint32_t num = max_entries;
  string hash, first_hash;
  string user_str = user.to_str();
  usage_log_hash(cct, user_str, first_hash, 0);

  if (usage_iter.index) {
    usage_log_hash(cct, user_str, hash, usage_iter.index);
  } else {
    hash = first_hash;
  }

  usage.clear();

  do {
    map<rgw_user_bucket, rgw_usage_log_entry> ret_usage;
    map<rgw_user_bucket, rgw_usage_log_entry>::iterator iter;

    int ret =  cls_obj_usage_log_read(dpp, hash, user_str, bucket_name, start_epoch, end_epoch, num,
                                    usage_iter.read_iter, ret_usage, is_truncated);
    if (ret == -ENOENT)
      goto next;

    if (ret < 0)
      return ret;

    num -= ret_usage.size();

    for (iter = ret_usage.begin(); iter != ret_usage.end(); ++iter) {
      usage[iter->first].aggregate(iter->second);
    }

next:
    if (!*is_truncated) {
      usage_iter.read_iter.clear();
      usage_log_hash(cct, user_str, hash, ++usage_iter.index);
    }
  } while (num && !*is_truncated && hash != first_hash);
  return 0;
}

int RGWRados::trim_usage(const DoutPrefixProvider *dpp, const rgw_user& user, const string& bucket_name, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  uint32_t index = 0;
  string hash, first_hash;
  string user_str = user.to_str();
  usage_log_hash(cct, user_str, first_hash, index);

  hash = first_hash;
  do {
    int ret =  cls_obj_usage_log_trim(dpp, hash, user_str, bucket_name, start_epoch, end_epoch, y);

    if (ret < 0 && ret != -ENOENT)
      return ret;

    usage_log_hash(cct, user_str, hash, ++index);
  } while (hash != first_hash);

  return 0;
}


int RGWRados::clear_usage(const DoutPrefixProvider *dpp, optional_yield y)
{
  auto max_shards = cct->_conf->rgw_usage_max_shards;
  int ret=0;
  for (unsigned i=0; i < max_shards; i++){
    string oid = RGW_USAGE_OBJ_PREFIX + to_string(i);
    ret = cls_obj_usage_log_clear(dpp, oid, y);
    if (ret < 0){
      ldpp_dout(dpp,0) << "usage clear on oid="<< oid << "failed with ret=" << ret << dendl;
      return ret;
    }
  }
  return ret;
}

// 为索引提取访问策略中的所有者，解码失败按存储错误上报。
int RGWRados::decode_policy(const DoutPrefixProvider *dpp,
			    ceph::buffer::list& bl,
			    ACLOwner *owner)
{
  auto i = bl.cbegin();
  RGWAccessControlPolicy policy;
  try {
    policy.decode_owner(i);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }
  *owner = policy.get_owner();
  return 0;
}

// 更换桶实例后重新加载其布局和版本信息。
int RGWRados::Bucket::update_bucket_id(const string& new_bucket_id, const DoutPrefixProvider *dpp, optional_yield y)
{
  rgw_bucket bucket = bucket_info.bucket;
  bucket.update_bucket_id(new_bucket_id);

  // 旧实例的版本条件不能用于新实例的元数据读取。
  bucket_info.objv_tracker.clear();
  int ret = store->get_bucket_instance_info(bucket, bucket_info, nullptr, nullptr, y, dpp);
  if (ret < 0) {
    return ret;
  }

  return 0;
}


/**
 * Get ordered listing of the objects in a bucket.
 *
 * max_p: maximum number of results to return
 * bucket: bucket to list contents of
 * prefix: only return results that match this prefix
 * delim: do not include results that match this string.
 *     Any skipped results will have the matching portion of their name
 *     inserted in common_prefixes with a "true" mark.
 * marker: if filled in, begin the listing with this object.
 * end_marker: if filled in, end the listing with this object.
 * result: the objects are put in here.
 * common_prefixes: if delim is filled in, any matching prefixes are
 * placed here.
 * is_truncated: if number of objects in the bucket is bigger than
 * max, then truncated.
 */
// 按索引键顺序合并各分片，应用可见性、命名空间和目录过滤后分页。
int RGWRados::Bucket::List::list_objects_ordered(
  const DoutPrefixProvider *dpp,
  int64_t max_p,
  std::vector<rgw_bucket_dir_entry> *result,
  std::map<std::string, bool> *common_prefixes,
  bool *is_truncated,
  optional_yield y)
{
  RGWRados *store = target->get_store();
  CephContext *cct = store->ctx();
  int shard_id = target->get_shard_id();
  const auto& current_index = target->get_bucket_info().layout.current_index;

  int count = 0;
  bool truncated = true;
  bool cls_filtered = false;
  // 限制用户请求的返回条数，底层可多读以弥补过滤损耗。
  const int64_t max = // protect against memory issues and negative vals
    std::min(bucket_list_objects_absolute_max, std::max(int64_t(0), max_p));
  int read_ahead = std::max(cct->_conf->rgw_list_bucket_min_readahead, max);

  result->clear();

  // use a local marker; either the marker will have a previous entry
  // or it will be empty; either way it's OK to copy
  // 将起点的名称和版本转换为索引键，显式命名空间优先。
  rgw_obj_key marker_obj(params.marker.name,
			 params.marker.instance,
			 params.ns.empty() ? params.marker.ns : params.ns);
  rgw_obj_index_key cur_marker;
  marker_obj.get_index_key(&cur_marker);

  // 终点按相同规则编码，空终点表示不设上界。
  rgw_obj_key end_marker_obj(params.end_marker.name,
			     params.end_marker.instance,
			     params.ns.empty() ? params.end_marker.ns : params.ns);
  rgw_obj_index_key cur_end_marker;
  end_marker_obj.get_index_key(&cur_end_marker);
  const bool cur_end_marker_valid = !params.end_marker.empty();

  // 前缀也需转成索引表示，才能与分片返回的键比较。
  rgw_obj_key prefix_obj(params.prefix);
  prefix_obj.set_ns(params.ns);
  std::string cur_prefix = prefix_obj.get_index_key_name();
  std::string after_delim_s; /* needed in !params.delim.empty() AND later */

  // 起点落在已返回的公共前缀内时，跳到整个前缀之后。
  if (!params.delim.empty()) {
    after_delim_s = cls_rgw_after_delim(params.delim);
    /* if marker points at a common prefix, fast forward it into its
     * upper bound string */
    int delim_pos = cur_marker.name.find(params.delim, cur_prefix.size());
    if (delim_pos >= 0) {
      string s = cur_marker.name.substr(0, delim_pos);
      s.append(after_delim_s);
      cur_marker = s;
    }
  }

  // we'll stop after this many attempts as long we return at least
  // one entry; but we will also go beyond this number of attempts
  // until we return at least one entry
  constexpr uint16_t SOFT_MAX_ATTEMPTS = 8;

  rgw_obj_index_key prev_marker;
  // 过滤后可能凑不满一页，按上轮扫描位置继续向各分片取数。
  for (uint16_t attempt = 1; /* empty */; ++attempt) {
    ldpp_dout(dpp, 20) << __func__ <<
      ": starting attempt " << attempt << dendl;

    // 连续两轮游标不动时停止，避免重复扫描同一段。
    if (attempt > 1 && prev_marker == cur_marker) {
      // we've failed to make forward progress
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" marker failed to make forward progress; attempt=" << attempt <<
	", prev_marker=" << prev_marker <<
	", cur_marker=" << cur_marker << dendl;
      break;
    }
    prev_marker = cur_marker;

    ent_map_t ent_map;
    ent_map.reserve(read_ahead);
    // 多取一个候选判断是否截断，同时接收底层实际扫描到的游标。
    int r = store->cls_bucket_list_ordered(dpp,
                                           target->get_bucket_info(),
                                           current_index,
                                           shard_id,
					   cur_marker,
					   cur_prefix,
					   params.delim,
					   read_ahead + 1 - count,
					   params.list_versions,
					   attempt,
					   ent_map,
					   &truncated,
					   &cls_filtered,
					   &cur_marker,
                                           y,
					   params.force_check_filter);
    if (r < 0) {
      return r;
    }

    // 按归并顺序检查候选，只有输出的对象或公共前缀占用额度。
    for (auto eiter = ent_map.begin(); eiter != ent_map.end(); ++eiter) {
      rgw_bucket_dir_entry& entry = eiter->second;
      rgw_obj_index_key index_key = entry.key;
      rgw_obj_key obj(index_key);

      ldpp_dout(dpp, 20) << __func__ <<
	": considering entry " << entry.key << dendl;

      /* note that parse_raw_oid() here will not set the correct
       * object's instance, as rgw_obj_index_key encodes that
       * separately. We don't need to set the instance because it's
       * not needed for the checks here and we end up using the raw
       * entry for the return vector
       */
      // 原始索引名必须能还原为逻辑对象，损坏的名字不交给调用方。
      bool valid = rgw_obj_key::parse_raw_oid(index_key.name, &obj);
      if (!valid) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " could not parse object name: " << obj.name << dendl;
        continue;
      }

      bool matched_ns = (obj.ns == params.ns);
      // 普通列表跳过不可见版本，列版本请求仍需保留这些记录。
      if (!params.list_versions && !entry.is_visible()) {
        ldpp_dout(dpp, 10) << __func__ <<
	  ": skipping not visible entry \"" << entry.key << "\"" << dendl;
        continue;
      }

      // 强制命名空间时利用索引顺序跳过整段不相干的键。
      if (params.enforce_ns && !matched_ns) {
        // 已离开指定的非空命名空间，后面不再有目标项。
        if (!params.ns.empty()) {
          /* we've iterated past the namespace we're searching -- done now */
          truncated = false;
	  ldpp_dout(dpp, 10) << __func__ <<
	    ": finished due to getting past requested namespace \"" <<
	    params.ns << "\"" << dendl;
          goto done;
        } else if (!obj.ns.empty()) {
	  // We're in the namespace range and we're enforcing an empty
	  // namespace, therefore we can skip past a congtiguous chunk
	  // of namespaced entries. Namespaces are demarcated in the
	  // index key by underscores before and after the namespace
	  // name (e.g., "_somenamespace_somekey"). Also, regular
	  // entries might begin with an underscore, in which case
	  // they're escaped with another underscore (e.g., "_foobar"
	  // is encoded as "__foobar"). We also have to account for
	  // the fact that in lexical ordering there are characters
	  // both before underscore (e.g., uppercase letters) and
	  // after (e.g., lowercase letters). So that means there can
	  // be five distinct and meaningful regions in the lexical
	  // ordering of entries, which we'll use examples to help
	  // illustrate:

	  // 1. FOOBAR (regular pre-underscore)
	  // 2. _BAZ_foobar (namespaced, with namespace pre-underscore)
	  // 3. __foobar (regular with escaped underscore)
	  // 4. _baz_foobar (namespaced, with namespace post-underscore)
	  // 5. foobar (regular, post-underscore)

	  // So if we're skipping namespaces and recognize we're in
	  // region 2, we must skip to region 3. And if we recognize
	  // we're in region 4, we skip to region 5.
	  rgw_obj_index_key potential_marker;
	  // 按命名空间首字节选择跳点，保留转义下划线开头的普通对象。
	  if (obj.ns[0] < '_') {
	    // We're in region 2, so need to skip to region 3. The
	    // caret (^) is the ASCII character that preceeds
	    // underscore, so we'll set the marker to the
	    // caret/circumflex followed by 0xFF, so the key after can
	    // be in the double underscore range.
	    potential_marker = rgw_obj_index_key("_^\xFF");
	  } else {
	    // we're passed the escaped underscore region (i.e.,
	    // starting with two underscores), so we can skip past the
	    // underscore region
	    potential_marker = rgw_obj_index_key("_\xFF");
	  }

	  // 只向前推进内部游标，防止跳回刚扫描过的范围。
	  if (cur_marker < potential_marker) {
	    ldpp_dout(dpp, 20) << __func__ <<
	      ": skipping past region of namespaced entries, starting with \"" <<
	      entry.key << "\"" << dendl;
	    cur_marker = potential_marker;
	    break; // leave inner loop (for) and allow another cls call
	  }
	}

        // we're skipping past namespaced objects
	ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping past individual namespaced entry \"" << entry.key <<
	  "\"" << dendl;
        continue;
      }

      // 终点为排他上界，遇到它就无需再读后续有序键。
      if (cur_end_marker_valid && cur_end_marker <= index_key) {
        truncated = false;
	ldpp_dout(dpp, 10) << __func__ <<
	  ": finished due to getting end marker of \"" << cur_end_marker <<
	  "\" with \"" << entry.key << "\"" << dendl;
        goto done;
      }

      // 页内仍有空间才更新外部续列位置，避免越过下一页的首项。
      if (count < max) {
        const auto marker = rgw_list_resume_marker(entry, params.list_versions);
        params.marker = marker;
        next_marker = marker;
      }

      // 调用方的访问过滤器同时接收逻辑名字和索引名字。
      if (params.access_list_filter &&
	  !params.access_list_filter(obj.name, index_key.name)) {
	ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping past filtered out entry \"" << entry.key <<
	  "\"" << dendl;
        continue;
      }

      // 解码后的对象名还要满足请求前缀。
      if (params.prefix.size() &&
	  0 != obj.name.compare(0, params.prefix.size(), params.prefix)) {
	ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping object \"" << entry.key <<
	  "\" that doesn't match prefix \"" << params.prefix << "\"" << dendl;
        continue;
      }

      if (!params.delim.empty()) {
	// 只在用户前缀之后查找分隔符，前缀自身的层级不参与分组。
	const int delim_pos = obj.name.find(params.delim, params.prefix.size());
	if (delim_pos >= 0) {
	  // run either the code where delimiter filtering is done a)
	  // in the OSD/CLS or b) here.
	  // 对象类已折叠目录时直接消费返回的公共前缀。
	  if (cls_filtered) {
	    // NOTE: this condition is for the newer versions of the
	    // OSD that does filtering on the CLS side should only
	    // find one delimiter at the end if it finds any after the
	    // prefix
	    if (delim_pos !=
		int(obj.name.length() - params.delim.length())) {
	      ldpp_dout(dpp, 0) << "WARNING: " << __func__ <<
		" found delimiter in place other than the end of "
		"the prefix; obj.name=" << obj.name <<
		", prefix=" << params.prefix << dendl;
	    }
	    if (common_prefixes) {
	      // 公共前缀和普通对象共用本页条数限制。
	      if (count >= max) {
		truncated = true;
		ldpp_dout(dpp, 10) << __func__ <<
		  ": stopping early with common prefix \"" << entry.key <<
		  "\" because requested number (" << max <<
		  ") reached (cls filtered)" << dendl;
		goto done;
	      }

	      (*common_prefixes)[obj.name] = true;
	      count++;
	    }

	    ldpp_dout(dpp, 20) << __func__ <<
	      ": finished entry with common prefix \"" << entry.key <<
	      "\" so continuing loop (cls filtered)" << dendl;
	    continue;
	  } else {
	    // NOTE: this condition is for older versions of the OSD
	    // that do not filter on the CLS side, so the following code
	    // must do the filtering; once we reach version 16 of ceph,
	    // this code can be removed along with the conditional that
	    // can lead this way

	    /* extract key -with trailing delimiter- for CommonPrefix */
	    // 旧版对象类返回完整名字，网关截取到第一个分隔符。
	    string prefix_key =
	      obj.name.substr(0, delim_pos + params.delim.length());

	    // 同一目录下多个对象只输出一个公共前缀。
	    if (common_prefixes &&
		common_prefixes->find(prefix_key) == common_prefixes->end()) {
	      if (count >= max) {
		truncated = true;
		ldpp_dout(dpp, 10) << __func__ <<
		  ": stopping early with common prefix \"" << entry.key <<
		  "\" because requested number (" << max <<
		  ") reached (not cls filtered)" << dendl;
		goto done;
	      }
	      // 续列从公共前缀继续，避免泄露目录内具体对象名。
	      next_marker = prefix_key;
	      (*common_prefixes)[prefix_key] = true;

	      count++;
	    }

	    ldpp_dout(dpp, 20) << __func__ <<
	      ": finished entry with common prefix \"" << entry.key <<
	      "\" so continuing loop (not cls filtered)" << dendl;
	    continue;
	  } // if we're running an older OSD version
	} // if a delimiter was found after prefix
      } // if a delimiter was passed in

      // 多读到一个合格对象才标记截断，不消费该对象。
      if (count >= max) {
        truncated = true;
	ldpp_dout(dpp, 10) << __func__ <<
	  ": stopping early with entry \"" << entry.key <<
	  "\" because requested number (" << max <<
	  ") reached" << dendl;
        goto done;
      }

      ldpp_dout(dpp, 20) << __func__ <<
	": adding entry " << entry.key << " to result" << dendl;

      // 将目录项移入结果，避免复制其元数据。
      result->emplace_back(std::move(entry));
      count++;
    } // eiter for loop

    // NOTE: the following conditional is needed by older versions of
    // the OSD that don't do delimiter filtering on the CLS side; once
    // we reach version 16 of ceph, the following conditional and the
    // code within can be removed
    // 底层未做目录折叠时，下一轮主动越过刚扫描的整组键。
    if (!cls_filtered && !params.delim.empty()) {
      int marker_delim_pos =
	cur_marker.name.find(params.delim, cur_prefix.size());
      if (marker_delim_pos >= 0) {
	std::string skip_after_delim =
	  cur_marker.name.substr(0, marker_delim_pos);
        skip_after_delim.append(after_delim_s);

        ldpp_dout(dpp, 20) << __func__ <<
	  ": skip_after_delim=" << skip_after_delim << dendl;

        // 仅当跳点更靠后才覆盖底层返回的扫描位置。
        if (skip_after_delim > cur_marker.name) {
          cur_marker = skip_after_delim;
          ldpp_dout(dpp, 20) << __func__ <<
	    ": setting cur_marker=" << cur_marker.name <<
	    "[" << cur_marker.instance << "]" << dendl;
        }
      }
    } // if older osd didn't do delimiter filtering

    ldpp_dout(dpp, 10) << __func__ <<
      ": end of outer loop, truncated=" << truncated <<
      ", count=" << count << ", attempt=" << attempt << dendl;

    // 已读尽或至少填满半页时允许提前返回。
    if (!truncated || count >= (max + 1) / 2) {
      // if we finished listing, or if we're returning at least half the
      // requested entries, that's enough; S3 and swift protocols allow
      // returning fewer than max entries
      ldpp_dout(dpp, 10) << __func__ <<
	": exiting attempt loop because we reached end (" << truncated <<
	") or we're returning half the requested entries (" << count <<
	" of " << max << ")" << dendl;
      break;
    } else if (attempt > SOFT_MAX_ATTEMPTS && count >= 1) {
      // if we've made at least 8 attempts and we have some, but very
      // few, results, return with what we have
      ldpp_dout(dpp, 10) << __func__ <<
	": exiting attempt loop because we made " << attempt <<
	" attempts and we're returning " << count << " entries" << dendl;
      // 超出软重试次数仍需至少一项结果，才能给调用者续列位置。
      break;
    }
  } // for (uint16_t attempt...

done:

  if (is_truncated) {
    *is_truncated = truncated;
  }

  return 0;
} // list_objects_ordered


/**
 * Get listing of the objects in a bucket and allow the results to be out
 * of order.
 *
 * Even though there are key differences with the ordered counterpart,
 * the parameters are the same to maintain some compatability.
 *
 * max: maximum number of results to return
 * bucket: bucket to list contents of
 * prefix: only return results that match this prefix
 * delim: should not be set; if it is we should have indicated an error
 * marker: if filled in, begin the listing with this object.
 * end_marker: if filled in, end the listing with this object.
 * result: the objects are put in here.
 * common_prefixes: this is never filled with an unordered list; the param
 *                  is maintained for compatibility
 * is_truncated: if number of objects in the bucket is bigger than max, then
 *               truncated.
 */
// 无序列举按分片推进，无法利用全局顺序提前结束过滤。
int RGWRados::Bucket::List::list_objects_unordered(const DoutPrefixProvider *dpp,
                                                   int64_t max_p,
						   std::vector<rgw_bucket_dir_entry>* result,
						   std::map<std::string, bool>* common_prefixes,
						   bool* is_truncated,
                                                   optional_yield y)
{
  RGWRados *store = target->get_store();
  int shard_id = target->get_shard_id();
  const auto& current_index = target->get_bucket_info().layout.current_index;

  int count = 0;
  bool truncated = true;

  // 将返回上限约束到合法范围，另为过滤最多预读一百项。
  const int64_t max = // protect against memory issues and negative vals
    std::min(bucket_list_objects_absolute_max, std::max(int64_t(0), max_p));

  // read a few extra in each call to cls_bucket_list_unordered in
  // case some are filtered out due to namespace matching, versioning,
  // filtering, etc.
  const int64_t max_read_ahead = 100;
  const uint32_t read_ahead = uint32_t(max + std::min(max, max_read_ahead));

  result->clear();

  // use a local marker; either the marker will have a previous entry
  // or it will be empty; either way it's OK to copy
  // 起止游标和前缀统一使用带命名空间的索引编码。
  rgw_obj_key marker_obj(params.marker.name,
			 params.marker.instance,
			 params.ns.empty() ? params.marker.ns : params.ns);
  rgw_obj_index_key cur_marker;
  marker_obj.get_index_key(&cur_marker);

  rgw_obj_key end_marker_obj(params.end_marker.name,
			     params.end_marker.instance,
			     params.ns.empty() ? params.end_marker.ns : params.ns);
  rgw_obj_index_key cur_end_marker;
  end_marker_obj.get_index_key(&cur_end_marker);
  const bool cur_end_marker_valid = !params.end_marker.empty();

  rgw_obj_key prefix_obj(params.prefix);
  prefix_obj.set_ns(params.ns);
  std::string cur_prefix = prefix_obj.get_index_key_name();

  // 页满后仍可再检查一个合格项以判断截断。
  while (truncated && count <= max) {
    std::vector<rgw_bucket_dir_entry> ent_list;
    ent_list.reserve(read_ahead);

    // 由底层更新扫描游标，允许本轮候选全部被过滤。
    int r = store->cls_bucket_list_unordered(dpp,
                                             target->get_bucket_info(),
                                             current_index,
                                             shard_id,
					     cur_marker,
					     cur_prefix,
					     read_ahead,
					     params.list_versions,
					     ent_list,
					     &truncated,
					     &cur_marker,
                                             y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" cls_bucket_list_unordered returned " << r << " for " <<
	target->get_bucket_info().bucket << dendl;
      return r;
    }

    // NB: while regions of ent_list will be sorted, we have no
    // guarantee that all items will be sorted since they can cross
    // shard boundaries

    for (auto& entry : ent_list) {
      rgw_obj_index_key index_key = entry.key;
      rgw_obj_key obj(index_key);

      // 在过滤前推进可返回的续列键，页满后保留上一位置。
      if (count < max) {
        const auto marker = rgw_list_resume_marker(entry, params.list_versions);
        params.marker.set(marker);
        next_marker.set(marker);
      }

      /* note that parse_raw_oid() here will not set the correct
       * object's instance, as rgw_obj_index_key encodes that
       * separately. We don't need to set the instance because it's
       * not needed for the checks here and we end up using the raw
       * entry for the return vector
       */
      // 无法还原逻辑名字的候选不进入结果。
      bool valid = rgw_obj_key::parse_raw_oid(index_key.name, &obj);
      if (!valid) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " could not parse object name: " << obj.name << dendl;
        continue;
      }

      // 只有列举所有版本时才允许返回非当前项。
      if (!params.list_versions && !entry.is_visible()) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because not listing versions and entry not visible" << dendl;
        continue;
      }

      // 无序遍历遇到其他命名空间只能跳过当前项。
      if (params.enforce_ns && obj.ns != params.ns) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because namespace does not match" << dendl;
        continue;
      }

      // 超过终点也不能退出，后续分片仍可能有较小的键。
      if (cur_end_marker_valid && cur_end_marker <= index_key) {
	// we're not guaranteed items will come in order, so we have
	// to loop through all
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because after end_marker" << dendl;
	continue;
      }

      // 访问过滤和逻辑前缀检查都通过后才占用配额。
      if (params.access_list_filter &&
	  !params.access_list_filter(obj.name, index_key.name)) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because doesn't match filter" << dendl;
        continue;
      }

      if (params.prefix.size() &&
	  (0 != obj.name.compare(0, params.prefix.size(), params.prefix))) {
        ldpp_dout(dpp, 20) << __func__ <<
	  ": skipping \"" << index_key <<
	  "\" because doesn't match prefix" << dendl;
	continue;
      }

      // 额外候选证实存在下一页，保留它供续列读取。
      if (count >= max) {
        truncated = true;
        goto done;
      }

      result->emplace_back(std::move(entry));
      count++;
    } // for (auto& entry : ent_list)
  } // while (truncated && count <= max)

done:

  if (is_truncated) {
    *is_truncated = truncated;
  }

  return 0;
} // list_objects_unordered


/**
 * create a rados pool, associated meta info
 * returns 0 on success, -ERR# otherwise.
 */
// 通过允许创建的上下文初始化确保目标池存在。
int RGWRados::create_pool(const DoutPrefixProvider *dpp, const rgw_pool& pool)
{
  librados::IoCtx io_ctx;
  constexpr bool create = true;
  return rgw_init_ioctx(dpp, get_rados_handle(), pool, io_ctx, create);
}

// 组合区域标识、连接实例号和本地递增序号生成桶实例标识。
void RGWRados::create_bucket_id(string *bucket_id)
{
  *bucket_id = fmt::format("{}.{}.{}", svc.zone->get_zone_params().get_id(),
			   instance_id(), next_bucket_id());
}

constexpr int MAX_CREATE_RETRIES= 20; /* need to bound retries */

// 先建立桶实例的索引布局，再排他写入关联桶名的元数据。
int RGWRados::create_bucket(const DoutPrefixProvider* dpp,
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
                            RGWBucketInfo& info)
{
  int ret = 0;

  // 同名竞争后若桶又被删除，限制重新创建的尝试次数。
  for (int i = 0; i < MAX_CREATE_RETRIES; i++) {
    RGWObjVersionTracker& objv_tracker = info.objv_tracker;
    // 每轮清除旧读条件并生成独立写版本。
    objv_tracker.read_version.clear();
    objv_tracker.generate_new_write_ver(cct);

    // 未携带物理标记时新建标记并用作实例号，否则沿用输入身份。
    if (bucket.marker.empty()) {
      create_bucket_id(&info.bucket.marker);
      info.bucket.bucket_id = info.bucket.marker;
    } else {
      info.bucket = bucket;
    }

    info.owner = owner;
    info.zonegroup = zonegroup_id;
    info.placement_rule = placement_rule;
    // 是否提供历史桶位置决定是否启用 Swift 版本管理。
    info.swift_versioning = swift_ver_location.has_value();
    if (swift_ver_location) {
      info.swift_ver_location = *swift_ver_location;
    }
    // 对象锁依赖版本控制，建桶时同时设置两项能力。
    if (obj_lock_enabled) {
      info.flags |= BUCKET_VERSIONED | BUCKET_OBJ_LOCK_ENABLED;
    }

    // 有本地放置配置才按显式参数或区域默认值生成布局。
    if (zone_placement) {
      if (!index_type) {
        index_type = zone_placement->index_type;
      }
      init_default_bucket_layout(cct, info.layout, svc.zone->get_zone(),
                                 index_type, index_shards);
    }

    info.requester_pays = false;
    // 重建已有桶可保留原创建时间，否则取本地当前时间。
    if (creation_time) {
      info.creation_time = *creation_time;
    } else {
      info.creation_time = ceph::real_clock::now();
    }
    if (quota) {
      info.quota = *quota;
    }

    if (zone_placement) {
      // 索引初始化失败时不能继续发布桶入口。
      ret = svc.bi->init_index(dpp, y, info, info.layout.current_index);
      if (ret < 0) {
        return ret;
      }
    }

    constexpr bool exclusive = true;
    // 排他写防止并发创建覆盖已经生效的同名桶。
    ret = put_linked_bucket_info(info, exclusive, ceph::real_time(), pep_objv, &attrs, true, dpp, y, ctl.bucket);
    // 将版本条件冲突归并到同名竞争处理。
    if (ret == -ECANCELED) {
      ret = -EEXIST;
    }
    if (ret == -EEXIST) {
       /* we need to reread the info and return it, caller will have a use for it */
      RGWBucketInfo orig_info;
      // 重新按桶名读取胜出实例，避免凭本次候选信息清理。
      int r = get_bucket_info(&svc, bucket.tenant, bucket.name, orig_info, NULL, y, dpp, ctl.bucket);
      if (r < 0) {
        // 冲突对象已消失时重新开始一轮创建。
        if (r == -ENOENT) {
          continue;
        }
        ldpp_dout(dpp, 0) << "get_bucket_info returned " << r << dendl;
        return r;
      }

      /* only remove it if it's a different bucket instance */
      // 比较已存在实例与输入桶的实例号，再决定是否清理本次资源。
      if (orig_info.bucket.bucket_id != bucket.bucket_id) {
        if (zone_placement) {
          // 本地建过索引才尝试清理，失败仍继续处理实例元数据。
          r = svc.bi->clean_index(dpp, y, info, info.layout.current_index);
          if (r < 0) {
            ldpp_dout(dpp, 0) << "WARNING: could not remove bucket index (r=" << r << ")" << dendl;
          }
        }
        r = ctl.bucket->remove_bucket_instance_info(info.bucket, info, y, dpp);
        if (r < 0) {
          ldpp_dout(dpp, 0) << "WARNING: " << __func__ << "(): failed to remove bucket instance info: bucket instance=" << info.bucket.get_key() << ": r=" << r << dendl;
          /* continue anyway */
        }
      }

      // 将实际存在的桶信息交回调用方，同时保留冲突返回码。
      info = std::move(orig_info);
      /* ret == -EEXIST here */
    }
    return ret;
  }

  /* this is highly unlikely */
  ldpp_dout(dpp, 0) << "ERROR: could not create bucket, continuously raced with bucket creation and removal" << dendl;
  return -ENOENT;
}

// 创建向量桶时单独选择索引布局并禁用常规数据同步。
int RGWRados::create_vector_bucket(const DoutPrefixProvider* dpp,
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
                            RGWBucketInfo& info)
{
  ldpp_dout(dpp, 20) << "s3vector --- RGWRados::create_vector_bucket called" << dendl;
  int ret = 0;

  // 每轮使用新的写版本，避免继承冲突实例的读条件。
  for (int i = 0; i < MAX_CREATE_RETRIES; i++) {
    RGWObjVersionTracker& objv_tracker = info.objv_tracker;
    objv_tracker.read_version.clear();
    objv_tracker.generate_new_write_ver(cct);

    // 外部未指定标记时给本次候选分配独立身份。
    if (bucket.marker.empty()) {
      create_bucket_id(&info.bucket.marker);
      info.bucket.bucket_id = info.bucket.marker;
    } else {
      info.bucket = bucket;
    }

    info.owner = owner;
    info.zonegroup = zonegroup_id;
    info.placement_rule = placement_rule;

    // 本区没有放置配置时显式采用无索引布局。
    if (zone_placement) {
      if (!index_type) {
        index_type = zone_placement->index_type;
      }
    } else {
      index_type = rgw::BucketIndexType::Indexless;
    }
    init_default_bucket_layout(cct, info.layout, svc.zone->get_zone(),
                               index_type, index_shards);
    // 向量桶标志和禁用数据同步标志随实例元数据一起发布。
    info.flags |= BUCKET_VECTOR | BUCKET_DATASYNC_DISABLED;

    if (zone_placement) {
      // 先初始化本地索引，失败时不写桶名关联。
      ret = svc.bi->init_index(dpp, y, info, info.layout.current_index);
      if (ret < 0) {
        return ret;
      }
    }

    if (creation_time) {
      info.creation_time = *creation_time;
    } else {
      info.creation_time = ceph::real_clock::now();
    }
    if (quota) {
      info.quota = *quota;
    }

    constexpr bool exclusive = true;
    // 通过排他写竞争同名入口，版本冲突按已存在处理。
    ret = put_linked_bucket_info(info, exclusive, ceph::real_time(), pep_objv, &attrs, true, dpp, y, ctl.vector_bucket);
    if (ret == -ECANCELED) {
      ret = -EEXIST;
    }
    if (ret == -EEXIST) {
       /* we need to reread the info and return it, caller will have a use for it */
      RGWBucketInfo orig_info;
      // 从向量桶控制接口读取胜出实例，刚被删除则重试。
      int r = get_bucket_info(&svc, bucket.tenant, bucket.name, orig_info, NULL, y, dpp, ctl.vector_bucket);
      if (r < 0) {
        if (r == -ENOENT) {
          continue;
        }
        ldpp_dout(dpp, 0) << "get s3vector bucket info returned " << r << dendl;
        return r;
      }

      /* only remove it if it's a different bucket instance */
      // 只在两个实例号不同时删除本次候选元数据。
      if (orig_info.bucket.bucket_id != info.bucket.bucket_id) {
        r = ctl.vector_bucket->remove_bucket_instance_info(info.bucket, info, y, dpp);
        if (r < 0) {
          ldpp_dout(dpp, 0) << "WARNING: " << __func__ << "(): failed to remove s3vector bucket instance info: bucket instance=" << info.bucket.get_key() << ": r=" << r << dendl;
          /* continue anyway */
        }
      }

      // 有本地放置且候选落败时再尽力清理其索引。
      if (orig_info.bucket.bucket_id != info.bucket.bucket_id && zone_placement) {
        std::ignore = svc.bi->clean_index(dpp, y, info, info.layout.current_index);
      }
      info = std::move(orig_info);
      /* ret == -EEXIST here */
    }
    return ret;
  }

  /* this is highly unlikely */
  ldpp_dout(dpp, 0) << "ERROR: could not create s3vector bucket, continuously raced with bucket creation and removal" << dendl;
  return -ENOENT;
}

// 先生成物理对象名和定位键，返回值表明能否解析数据池。
bool RGWRados::obj_to_raw(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_raw_obj *raw_obj)
{
  get_obj_bucket_and_oid_loc(obj, raw_obj->oid, raw_obj->loc);

  return get_obj_data_pool(placement_rule, obj, &raw_obj->pool);
}

// 从已连接的集群读取文件系统标识。
std::string RGWRados::get_cluster_fsid(const DoutPrefixProvider *dpp, optional_yield y)
{
  std::string s;
  rados.cluster_fsid(&s);
  return s;
}

// 打开头对象所在池并设置定位键，使同名访问落到预期位置。
int RGWRados::get_obj_head_ioctx(const DoutPrefixProvider *dpp,
				 const RGWBucketInfo& bucket_info,
				 const rgw_obj& obj,
				 librados::IoCtx *ioctx)
{
  std::string oid, key;
  get_obj_bucket_and_oid_loc(obj, oid, key);

  rgw_pool pool;
  // 找不到放置规则对应的池时停止，避免在默认池误读。
  if (!get_obj_data_pool(bucket_info.placement_rule, obj, &pool)) {
    ldpp_dout(dpp, 0) << "ERROR: cannot get data pool for obj=" << obj <<
      ", probably misconfiguration" << dendl;
    return -EIO;
  }

  int r = open_pool_ctx(dpp, pool, *ioctx, false, true);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: unable to open data-pool=" << pool.to_str() <<
      " for obj=" << obj << " with error-code=" << r << dendl;
    return r;
  }

  // 定位键属于访问上下文，不能只凭对象名寻址。
  ioctx->locator_set_key(key);

  return 0;
}

// 按显式放置规则将头对象解析为可直接操作的物理引用。
int RGWRados::get_obj_head_ref(const DoutPrefixProvider *dpp,
                               const rgw_placement_rule& target_placement_rule,
                               const rgw_obj& obj,
                               rgw_rados_ref *ref)
{
  rgw_raw_obj raw;
  get_obj_bucket_and_oid_loc(obj, raw.oid, raw.loc);
  // 池解析失败时不能用只有名字的引用提交操作。
  if (!get_obj_data_pool(target_placement_rule, obj, &raw.pool)) {
    ldpp_dout(dpp, 0) << "ERROR: cannot get data pool for obj=" << obj
		      << ", probably misconfiguration" << dendl;
    return -EIO;
  }
  // 将池、定位键和物理对象名一起交给底层引用。
  auto r = rgw_get_rados_ref(dpp, get_rados_handle(), raw, ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed opening data pool (pool="
		      << raw.pool << "); r=" << r << dendl;
    return r;
  }
  return 0;
}

// 未指定独立的头放置规则时使用桶的放置规则。
int RGWRados::get_obj_head_ref(const DoutPrefixProvider *dpp,
                               const RGWBucketInfo& bucket_info,
                               const rgw_obj& obj,
                               rgw_rados_ref *ref)
{
  return get_obj_head_ref(dpp, bucket_info.placement_rule, obj, ref);
}

// 打开已经物理寻址的对象，并兼容只给出根池对象名的表示。
int RGWRados::get_raw_obj_ref(const DoutPrefixProvider *dpp, rgw_raw_obj obj, rgw_rados_ref* ref)
{
  // 对象名为空时把原池字符串解释为根池中的对象名。
  if (obj.oid.empty()) {
    obj.oid = obj.pool.to_str();
    obj.pool = svc.zone->get_zone_params().domain_root;
  }
  int r = rgw_get_rados_ref(dpp, get_rados_handle(), std::move(obj), ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed opening pool (pool=" << obj.pool << "); r=" << r << dendl;
    return r;
  }

  return 0;
}

// 系统对象沿用原始对象的寻址和错误返回约定。
int RGWRados::get_system_obj_ref(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, rgw_rados_ref *ref)
{
  return get_raw_obj_ref(dpp, obj, ref);
}

/*
 * fixes an issue where head objects were supposed to have a locator created, but ended
 * up without one
 */
int RGWRados::fix_head_obj_locator(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, bool copy_obj, bool remove_bad, rgw_obj_key& key, optional_yield y)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  string oid;
  string locator;

  rgw_obj obj(bucket, key);

  get_obj_bucket_and_oid_loc(obj, oid, locator);

  if (locator.empty()) {
    ldpp_dout(dpp, 20) << "object does not have a locator, nothing to fix" << dendl;
    return 0;
  }

  librados::IoCtx ioctx;

  int ret = get_obj_head_ioctx(dpp, bucket_info, obj, &ioctx);
  if (ret < 0) {
    cerr << "ERROR: get_obj_head_ioctx() returned ret=" << ret << std::endl;
    return ret;
  }
  ioctx.locator_set_key(string()); /* override locator for this object, use empty locator */

  uint64_t size;
  bufferlist data;

  struct timespec mtime_ts;
  map<string, bufferlist> attrs;
  librados::ObjectReadOperation op;
  op.getxattrs(&attrs, NULL);
  op.stat2(&size, &mtime_ts, NULL);
#define HEAD_SIZE 512 * 1024
  op.read(0, HEAD_SIZE, &data, NULL);

  ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), &data, y);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: rgw_rados_operate(oid=" << oid << ") returned ret=" << ret << dendl;
    return ret;
  }

  if (size > HEAD_SIZE) {
    ldpp_dout(dpp, -1) << "ERROR: returned object size (" << size << ") > HEAD_SIZE (" << HEAD_SIZE << ")" << dendl;
    return -EIO;
  }

  if (size != data.length()) {
    ldpp_dout(dpp, -1) << "ERROR: returned object size (" << size << ") != data.length() (" << data.length() << ")" << dendl;
    return -EIO;
  }

  if (copy_obj) {
    librados::ObjectWriteOperation wop;

    wop.mtime2(&mtime_ts);

    map<string, bufferlist>::iterator iter;
    for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
      wop.setxattr(iter->first.c_str(), iter->second);
    }

    wop.write(0, data);

    ioctx.locator_set_key(locator);
    rgw_rados_operate(dpp, ioctx, oid, std::move(wop), y);
  }

  if (remove_bad) {
    ioctx.locator_set_key(string());

    ret = ioctx.remove(oid);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to remove original bad object" << dendl;
      return ret;
    }
  }

  return 0;
}

int RGWRados::move_rados_obj(const DoutPrefixProvider *dpp,
                             librados::IoCtx& src_ioctx,
			     const string& src_oid, const string& src_locator,
		             librados::IoCtx& dst_ioctx,
			     const string& dst_oid, const string& dst_locator, optional_yield y)
{

#define COPY_BUF_SIZE (4 * 1024 * 1024)
  bool done = false;
  uint64_t chunk_size = COPY_BUF_SIZE;
  uint64_t ofs = 0;
  int ret = 0;
  real_time mtime;
  struct timespec mtime_ts;
  uint64_t size = 0; // set by stat2() on the first loop iteration

  if (src_oid == dst_oid && src_locator == dst_locator) {
    return 0;
  }

  src_ioctx.locator_set_key(src_locator);
  dst_ioctx.locator_set_key(dst_locator);

  do {
    bufferlist data;
    ObjectReadOperation rop;
    ObjectWriteOperation wop;

    if (ofs == 0) {
      rop.stat2(&size, &mtime_ts, NULL);
      mtime = real_clock::from_timespec(mtime_ts);
    }
    rop.read(ofs, chunk_size, &data, NULL);
    ret = rgw_rados_operate(dpp, src_ioctx, src_oid, std::move(rop), &data, y);
    if (ret < 0) {
      goto done_err;
    }

    if (data.length() == 0) {
      break;
    }

    if (ofs == 0) {
      wop.create(true); /* make it exclusive */
      wop.mtime2(&mtime_ts);
      mtime = real_clock::from_timespec(mtime_ts);
    }
    wop.write(ofs, data);
    ret = rgw_rados_operate(dpp, dst_ioctx, dst_oid, std::move(wop), y);
    if (ret < 0) {
      goto done_err;
    }
    ofs += data.length();
    done = data.length() != chunk_size;
  } while (!done);

  if (ofs != size) {
    ldpp_dout(dpp, -1) << "ERROR: " << __func__ << ": copying " << src_oid << " -> " << dst_oid
               << ": expected " << size << " bytes to copy, ended up with " << ofs << dendl;
    ret = -EIO;
    goto done_err;
  }

  src_ioctx.remove(src_oid);

  return 0;

done_err:
  // TODO: clean up dst_oid if we created it
  ldpp_dout(dpp, -1) << "ERROR: failed to copy " << src_oid << " -> " << dst_oid << dendl;
  return ret;
}

/*
 * fixes an issue where head objects were supposed to have a locator created, but ended
 * up without one
 */
int RGWRados::fix_tail_obj_locator(const DoutPrefixProvider *dpp,
                                   RGWBucketInfo& bucket_info, rgw_obj_key& key,
                                   bool fix, bool *need_fix, optional_yield y)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  rgw_obj obj(bucket, key);

  if (need_fix) {
    *need_fix = false;
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  RGWObjState *astate = nullptr;
  RGWObjManifest* manifest = nullptr;
  RGWObjectCtx octx(this->driver);
  r = get_obj_state(dpp, &octx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0)
    return r;

  if (manifest) {
    RGWObjManifest::obj_iterator miter;
    for (miter = manifest->obj_begin(dpp); miter != manifest->obj_end(dpp); ++miter) {
      rgw_raw_obj raw_loc = miter.get_location().get_raw_obj(this);
      rgw_obj loc;
      string oid;
      string locator;

      RGWSI_Tier_RADOS::raw_obj_to_obj(manifest->get_tail_placement().bucket, raw_loc, &loc);

      if (loc.key.ns.empty()) {
	/* continue, we're only interested in tail objects */
	continue;
      }

      auto& ioctx = ref.ioctx;

      get_obj_bucket_and_oid_loc(loc, oid, locator);
      ref.ioctx.locator_set_key(locator);

      ldpp_dout(dpp, 20) << __func__ << ": key=" << key << " oid=" << oid << " locator=" << locator << dendl;

      r = ioctx.stat(oid, NULL, NULL);
      if (r != -ENOENT) {
	continue;
      }

      string bad_loc;
      prepend_bucket_marker(bucket, loc.key.name, bad_loc);

      /* create a new ioctx with the bad locator */
      librados::IoCtx src_ioctx;
      src_ioctx.dup(ioctx);
      src_ioctx.locator_set_key(bad_loc);

      r = src_ioctx.stat(oid, NULL, NULL);
      if (r != 0) {
	/* cannot find a broken part */
	continue;
      }
      ldpp_dout(dpp, 20) << __func__ << ": found bad object part: " << loc << dendl;
      if (need_fix) {
        *need_fix = true;
      }
      if (fix) {
        r = move_rados_obj(dpp, src_ioctx, oid, bad_loc, ioctx, oid, locator, y);
        if (r < 0) {
          ldpp_dout(dpp, -1) << "ERROR: copy_rados_obj() on oid=" << oid << " returned r=" << r << dendl;
        }
      }
    }
  }

  return 0;
}

// 只持有桶身份时先取实例布局，再定位对象对应的索引分片。
int RGWRados::BucketShard::init(const rgw_bucket& _bucket,
				const rgw_obj& obj,
				RGWBucketInfo* bucket_info_out,
                                const DoutPrefixProvider *dpp, optional_yield y)
{
  bucket = _bucket;

  RGWBucketInfo bucket_info;
  // 调用者需要刷新后的桶信息时直接填入其输出槽。
  RGWBucketInfo* bucket_info_p =
    bucket_info_out ? bucket_info_out : &bucket_info;

  int ret = store->get_bucket_instance_info(bucket, *bucket_info_p, NULL, NULL, y, dpp);
  if (ret < 0) {
    return ret;
  }

  string oid;

  // 使用对象的哈希来源选分片，它可能与实际存储名不同。
  ret = store->svc.bi_rados->open_bucket_index_shard(dpp, *bucket_info_p, obj.get_hash_object(), &bucket_obj, &shard_id);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}

// 已有桶信息时直接按当前布局和对象哈希打开分片。
int RGWRados::BucketShard::init(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                const rgw_obj& obj, optional_yield y)
{
  bucket = bucket_info.bucket;

  int ret = store->svc.bi_rados->open_bucket_index_shard(dpp, bucket_info,
							 obj.get_hash_object(),
							 &bucket_obj,
							 &shard_id);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}

// 指定布局代次和分片号时不再按对象名重新散列。
int RGWRados::BucketShard::init(const DoutPrefixProvider *dpp,
				const RGWBucketInfo& bucket_info,
                                const rgw::bucket_index_layout_generation& index,
                                int sid, optional_yield y)
{
  bucket = bucket_info.bucket;
  shard_id = sid;

  int ret = store->svc.bi_rados->open_bucket_index_shard(dpp, bucket_info, index,
                                                         shard_id, &bucket_obj);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: open_bucket_index_shard() returned ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << " bucket index object: " << bucket_obj << dendl;

  return 0;
}


/* Execute @handler on last item in bucket listing for bucket specified
 * in @bucket_info. @obj_prefix and @obj_delim narrow down the listing
 * to objects matching these criterias. */
// 遍历前缀下的所有页，只把最后一个实际条目传给处理函数。
int RGWRados::on_last_entry_in_listing(const DoutPrefixProvider *dpp,
                                       RGWBucketInfo& bucket_info,
                                       const std::string& obj_prefix,
                                       const std::string& obj_delim,
                                       std::function<int(const rgw_bucket_dir_entry&)> handler, optional_yield y)
{
  RGWRados::Bucket target(this, bucket_info);
  RGWRados::Bucket::List list_op(&target);

  list_op.params.prefix = obj_prefix;
  list_op.params.delim = obj_delim;

  ldpp_dout(dpp, 20) << "iterating listing for bucket=" << bucket_info.bucket.name
                 << ", obj_prefix=" << obj_prefix
                 << ", obj_delim=" << obj_delim
                 << dendl;

  bool is_truncated = false;

  boost::optional<rgw_bucket_dir_entry> last_entry;
  /* We need to rewind to the last object in a listing. */
  do {
    /* List bucket entries in chunks. */
    static constexpr int MAX_LIST_OBJS = 100;
    std::vector<rgw_bucket_dir_entry> entries(MAX_LIST_OBJS);

    // 复用列表操作中的续列位置，每次最多取一百项。
    int ret = list_op.list_objects(dpp, MAX_LIST_OBJS, &entries, nullptr,
                                   &is_truncated, y);
    if (ret < 0) {
      return ret;
    } else if (!entries.empty()) {
      // 空尾页不能覆盖前面已经找到的最后一项。
      last_entry = entries.back();
    }
  } while (is_truncated);

  // 整个范围都没有结果时不调用处理函数。
  if (last_entry) {
    return handler(*last_entry);
  }

  /* Empty listing - no items we can run handler on. */
  return 0;
}

// Swift 历史归档需要功能标志和有效的历史桶名。
bool RGWRados::swift_versioning_enabled(const RGWBucketInfo& bucket_info) const
{
  return bucket_info.has_swift_versioning() &&
    bucket_info.swift_ver_location.size();
}

// 覆盖前把当前对象复制到同一所有者的历史桶。
int RGWRados::swift_versioning_copy(RGWObjectCtx& obj_ctx,
                                    const ACLOwner& owner,
                                    const rgw_user& remote_user,
                                    RGWBucketInfo& bucket_info,
                                    const rgw_obj& obj,
                                    const DoutPrefixProvider *dpp,
                                    optional_yield y)
{
  if (! swift_versioning_enabled(bucket_info)) {
    return 0;
  }

  // 读取旧状态前启用原子检查，以便复制时识别源变化。
  obj_ctx.set_atomic(obj, true);

  RGWObjState * state = nullptr;
  RGWObjManifest *manifest = nullptr;
  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &state, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  // 首次创建时没有可归档的旧对象。
  if (!state->exists) {
    return 0;
  }

  const string& src_name = obj.get_oid();
  struct timespec ts = ceph::real_clock::to_timespec(state->mtime);
  // 用名字长度、原名和精确到微秒的修改时间组成可排序的历史名。
  auto buf = fmt::format("{:03x}{}/{}.{:06}", int(src_name.size()),
			src_name, static_cast<long long>(ts.tv_sec),
			ts.tv_nsec / 1000);

  RGWBucketInfo dest_bucket_info;

  // 在原租户内查找配置的归档桶。
  r = get_bucket_info(&svc, bucket_info.bucket.tenant, bucket_info.swift_ver_location, dest_bucket_info, NULL, y, dpp, ctl.bucket, NULL);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to read dest bucket info: r=" << r << dendl;
    // 配置指向不存在的桶时向上报告前置条件失败。
    if (r == -ENOENT) {
      return -ERR_PRECONDITION_FAILED;
    }
    return r;
  }

  // 不允许把对象历史写入其他所有者的桶。
  if (dest_bucket_info.owner != bucket_info.owner) {
    return -ERR_PRECONDITION_FAILED;
  }

  rgw_obj dest_obj(dest_bucket_info.bucket, buf);

  // 历史桶本身开启版本控制时还需分配实例名。
  if (dest_bucket_info.versioning_enabled()){
    gen_rand_obj_instance_name(&dest_obj);
  }

  obj_ctx.set_atomic(dest_obj, true);

  rgw_zone_id no_zone;

  jspan_context no_trace{false, false};

  // 在同一请求上下文内沿用源属性执行复制。
  r = copy_obj(obj_ctx,
               obj_ctx,  /* src and dest share an obj_ctx */
               owner,
               remote_user,
               NULL, /* req_info *info */
               no_zone,
               dest_obj,
               obj,
               dest_bucket_info,
               bucket_info,
               bucket_info.placement_rule,
               NULL, /* time_t *src_mtime */
               NULL, /* time_t *mtime */
               NULL, /* const time_t *mod_ptr */
               NULL, /* const time_t *unmod_ptr */
               false, /* bool high_precision_time */
               NULL, /* const char *if_match */
               NULL, /* const char *if_nomatch */
               NULL, /* const char *dest_if_match */
               NULL, /* const char *dest_if_nomatch */
               RGWRados::ATTRSMOD_NONE,
               true, /* bool copy_if_newer */
               state->attrset,
               RGWObjCategory::Main,
               0, /* uint64_t olh_epoch */
               real_time(), /* time_t delete_at */
               NULL, /* string *version_id */
               NULL, /* string *ptag */
               NULL, /* string *petag */
               NULL, /* void (*progress_cb)(off_t, void *) */
               NULL, /* void *progress_data */
               NULL, /* rgw::sal::DataProcessorFactory *dp_factory */
               dpp,
               y,
               no_trace);
  // 源在归档期间被替换或移除时不再要求本次复制成功。
  if (r == -ECANCELED || r == -ENOENT) {
    /* Has already been overwritten, meaning another rgw process already
     * copied it out */
    return 0;
  }

  return r;
}

// 从同一所有者的历史桶取最后一条归档并恢复到原名。
int RGWRados::swift_versioning_restore(RGWObjectCtx& obj_ctx,
                                       const ACLOwner& owner,
                                       const rgw_user& remote_user,
                                       RGWBucketInfo& bucket_info,
                                       rgw_obj& obj,
                                       bool& restored,
                                       const DoutPrefixProvider *dpp, optional_yield y)
{
  if (! swift_versioning_enabled(bucket_info)) {
    return 0;
  }

  /* Bucket info of the bucket that stores previous versions of our object. */
  RGWBucketInfo archive_binfo;

  int ret = get_bucket_info(&svc, bucket_info.bucket.tenant,
                            bucket_info.swift_ver_location,
			    archive_binfo, nullptr, y, dpp, ctl.bucket, nullptr);
  if (ret < 0) {
    return ret;
  }

  /* Abort the operation if the bucket storing our archive belongs to someone
   * else. This is a limitation in comparison to Swift as we aren't taking ACLs
   * into consideration. For we can live with that.
   *
   * TODO: delegate this check to un upper layer and compare with ACLs. */
  // 恢复前重新核对两个桶的所有者，防止跨所有者取回内容。
  if (bucket_info.owner != archive_binfo.owner) {
    return -EPERM;
  }

  /* This code will be executed on latest version of the object. */
  const auto handler = [&](const rgw_bucket_dir_entry& entry) -> int {
    rgw_zone_id no_zone;

    /* We don't support object versioning of Swift API on those buckets that
     * are already versioned using the S3 mechanism. This affects also bucket
     * storing archived objects. Otherwise the delete operation would create
     * a deletion marker. */
    // 此恢复路径不接受启用过版本控制的归档桶。
    if (archive_binfo.versioned()) {
      restored = false;
      return -ERR_PRECONDITION_FAILED;
    }

    /* We are requesting ATTRSMOD_NONE so the attr attribute is perfectly
     * irrelevant and may be safely skipped. */
    std::map<std::string, ceph::bufferlist> no_attrs;

    rgw_obj archive_obj(archive_binfo.bucket, entry.key);

    // 原桶开启版本控制时把恢复结果写为新实例。
    if (bucket_info.versioning_enabled()){
      gen_rand_obj_instance_name(&obj);
    }

    // 源和目标都登记原子访问，复制时检查并发变化。
    obj_ctx.set_atomic(archive_obj, true);
    obj_ctx.set_atomic(obj, true);

    jspan_context no_trace{false, false};

    // 先把归档内容复制回原桶，再处理历史条目。
    int ret = copy_obj(obj_ctx,
                       obj_ctx,  /* src and dest share an obj_ctx */
                       owner,
                       remote_user,
                       nullptr,       /* req_info *info */
                       no_zone,
                       obj,           /* dest obj */
                       archive_obj,   /* src obj */
                       bucket_info,   /* dest bucket info */
                       archive_binfo, /* src bucket info */
                       bucket_info.placement_rule,  /* placement_rule */
                       nullptr,       /* time_t *src_mtime */
                       nullptr,       /* time_t *mtime */
                       nullptr,       /* const time_t *mod_ptr */
                       nullptr,       /* const time_t *unmod_ptr */
                       false,         /* bool high_precision_time */
                       nullptr,       /* const char *if_match */
                       nullptr,       /* const char *if_nomatch */
                       nullptr,       /* const char *dest_if_match */
                       nullptr,       /* const char *dest_if_nomatch */
                       RGWRados::ATTRSMOD_NONE,
                       true,          /* bool copy_if_newer */
                       no_attrs,
                       RGWObjCategory::Main,
                       0,             /* uint64_t olh_epoch */
                       real_time(),   /* time_t delete_at */
                       nullptr,       /* string *version_id */
                       nullptr,       /* string *ptag */
                       nullptr,       /* string *petag */
                       nullptr,       /* void (*progress_cb)(off_t, void *) */
                       nullptr,       /* void *progress_data */
                       nullptr,       /* rgw::sal::DataProcessorFactory *dp_factory */
                       dpp,
                       y,
                       no_trace);
    // 竞争导致源消失或复制取消时提前返回，不删除归档。
    if (ret == -ECANCELED || ret == -ENOENT) {
      /* Has already been overwritten, meaning another rgw process already
       * copied it out */
      return 0;
    } else if (ret < 0) {
      return ret;
    } else {
      restored = true;
    }

    /* Need to remove the archived copy. */
    // 删除失败会在恢复结果已写入后返回。
    ret = delete_obj(dpp, obj_ctx, archive_binfo, archive_obj,
                     archive_binfo.versioning_status(), y, false);

    return ret;
  };

  const std::string& obj_name = obj.get_oid();
  // 名长前缀与归档时一致，避免把同名前缀的其他对象算进来。
  const auto prefix = boost::str(boost::format("%03x%s") % obj_name.size()
                                                         % obj_name);

  return on_last_entry_in_listing(dpp, archive_binfo, prefix, std::string(),
                                  handler, y);
}

// 将头对象写入夹在索引准备和完成之间，版本对象还要更新逻辑头。
int RGWRados::Object::Write::_do_write_meta(uint64_t size, uint64_t accounted_size,
                                           map<string, bufferlist>& attrs,
                                           bool assume_noent, void *_index_op,
                                           const req_context& rctx,
                                           jspan_context& trace, bool log_op)
{
  // 两次尝试共用同一个索引操作，保留已登记的事务标识。
  RGWRados::Bucket::UpdateIndex *index_op = static_cast<RGWRados::Bucket::UpdateIndex *>(_index_op);
  RGWRados *store = target->get_store();

  ObjectWriteOperation op;
#ifdef WITH_LTTNG
  const req_state* s =  get_req_state();
  string req_id;
  if (!s) {
    // fake req_id
    req_id = store->svc.zone_utils->unique_id(store->driver->get_new_req_id());
  } else {
    req_id = s->req_id;
  }
#endif

  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  // 读取目标实例本身，乐观创建时允许暂按不存在构造状态。
  int r = target->get_state(rctx.dpp, &state, &manifest, false, rctx.y, assume_noent);
  if (r < 0)
    return r;

  rgw_obj& obj = target->get_obj();

  // 空物理名无法定位头对象，索引尚未准备即可返回。
  if (obj.get_oid().empty()) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: " << __func__ << "(): cannot write object with empty name" << dendl;
    return -EIO;
  }

  rgw_rados_ref ref;
  // 按元数据放置规则打开头，尾条带可以位于另一存储池。
  r = store->get_obj_head_ref(rctx.dpp, target->get_meta_placement_rule(), obj, &ref);
  if (r < 0)
    return r;

  bool is_olh = state->is_olh;

  // 创建标志要求重置旧头，纯元数据更新可保留已有内容。
  bool reset_obj = (meta.flags & PUT_OBJ_CREATE) != 0;

  const string *ptag = meta.ptag;
  // 调用方未指定标识时优先复用上轮准备索引所用的标识。
  if (!ptag && !index_op->get_optag()->empty()) {
    ptag = index_op->get_optag();
  }

  // 将旧清单和状态交给原子检查及写成功后的旧尾回收流程。
  target->manifest = manifest;
  target->state = state;
  RGWObjState* current_state = target->state;
  RGWObjState no_current_version;
  // 对版本实例的条件写要比较当前可见版本，不能只看待写的新实例。
  if ((!target->obj.key.instance.empty() || is_olh) &&
      (meta.if_match || meta.if_nomatch)) {
    r = target->get_current_version_state(rctx.dpp, current_state, rctx.y);
    // 当前版本不存在时以空状态继续，让具体条件决定是否接受。
    if (r == -ENOENT) {
      current_state = &no_current_version;
    } else if (r < 0) {
      return r;
    }
  }

  // 在登记索引事务前拒绝已经不满足的条件。
  r = target->check_preconditions(rctx.dpp, std::nullopt, real_clock::zero(), false, meta.if_match, meta.if_nomatch, *current_state, rctx.y);
  if (r < 0) {
    return r;
  }
  // 调用方显式提供的标签约束随头写一起在存储端比较。
  if (meta.id_tag_guard) {
    // the caller read the head before the state above, and may reuse what
    // it read, such as the tail. the head must still be that one. this goes
    // before prepare_atomic_modification() sets the new ID tag
    op.cmpxattr(RGW_ATTR_ID_TAG, LIBRADOS_CMPXATTR_OP_EQ, *meta.id_tag_guard);
  }
  // 从清单推导的模拟标签没有对应的磁盘属性，不能作为比较依据。
  bool guard = ((target->manifest) || (target->state->obj_tag.length() != 0)) && (!target->state->fake_tag);
  // 仅无实例名且不是要求不存在的通配写时使用这项旧标签保护。
  bool set_attr_id_tag = guard && target->obj.key.instance.empty() && (meta.if_nomatch == nullptr || meta.if_nomatch != "*"sv);
  // 将旧标签校验、重置和新标识写入组装成头对象上的单次操作。
  r = target->prepare_atomic_modification(rctx.dpp, op, reset_obj, ptag, meta.modify_tail, set_attr_id_tag, rctx.y);
  if (r < 0)
    return r;

  // 未指定修改时间时在此选定，后续头属性和目录项共用同一时间。
  if (real_clock::is_zero(meta.set_mtime)) {
    meta.set_mtime = real_clock::now();
  }

  // 仅满足桶锁配置且允许默认保留的创建请求才补默认期限。
  if (target->get_bucket_info().obj_lock_enabled() && target->get_bucket_info().obj_lock.has_rule() &&
      meta.flags == PUT_OBJ_CREATE && meta.apply_default_retention) {
    auto iter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
    // 显式保留策略优先，否则从本次修改时间计算截止日期。
    if (iter == attrs.end()) {
      real_time lock_until_date = target->get_bucket_info().obj_lock.get_lock_until_date(meta.set_mtime);
      string mode = target->get_bucket_info().obj_lock.get_mode();
      RGWObjectRetention obj_retention(mode, lock_until_date);
      bufferlist bl;
      obj_retention.encode(bl);
      // 默认保留信息随同一笔头写生效，头写失败不会单独留下属性。
      op.setxattr(RGW_ATTR_OBJECT_RETENTION, bl);
    }
  }

  // 重置承载逻辑头的对象时保留其独立身份标签。
  if (state->is_olh) {
    op.setxattr(RGW_ATTR_OLH_ID_TAG, state->olh_tag);
  }

  struct timespec mtime_ts = real_clock::to_timespec(meta.set_mtime);
  op.mtime2(&mtime_ts);

  // 首块随头写入，清单引用的尾条带不在这次写操作内。
  if (meta.data) {
    /* if we want to overwrite the data, we also want to overwrite the
       xattrs, so just remove the object */
    // 原子写入器允许首块为空，此时正文可以全部位于清单指向的尾部。
    op.write_full(*meta.data);
    // 已压缩的数据向底层提示无需再次尝试压缩。
    if (state->compressed) {
      uint32_t alloc_hint_flags = librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE;
      op.set_alloc_hint2(0, 0, alloc_hint_flags);
    }
  }

  string etag;
  string content_type;
  string storage_class;

  map<string, bufferlist>::iterator iter;
  // 先排入需删除的属性，后面的同名设置可以写入新值。
  if (meta.rmattrs) {
    for (iter = meta.rmattrs->begin(); iter != meta.rmattrs->end(); ++iter) {
      const string& name = iter->first;
      op.rmxattr(name.c_str());
    }
  }

  if (meta.manifest) {
    // 存储类别取自尾部放置规则，不能从头所在池推断。
    storage_class = meta.manifest->get_tail_placement().placement_rule.storage_class;

    /* remove existing manifest attr */
    // 丢弃输入属性中的旧清单，防止覆盖刚生成的新布局。
    iter = attrs.find(RGW_ATTR_MANIFEST);
    if (iter != attrs.end())
      attrs.erase(iter);

    bufferlist bl;
    // 将新清单编码到头属性，读者据此定位后续条带。
    encode(*meta.manifest, bl);
    op.setxattr(RGW_ATTR_MANIFEST, bl);
  }

  // 批量设置非空属性，同时提取列举所需的摘要字段。
  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    // 空缓冲区在此被跳过，删除属性要走前面的显式删除列表。
    if (!bl.length())
      continue;

    op.setxattr(name.c_str(), bl);

    if (name.compare(RGW_ATTR_ETAG) == 0) {
      etag = rgw_bl_str(bl);
    } else if (name.compare(RGW_ATTR_CONTENT_TYPE) == 0) {
      content_type = rgw_bl_str(bl);
    }
  }
  // 未携带来源版本时由对象类在写入时记录本地版本。
  if (attrs.find(RGW_ATTR_PG_VER) == attrs.end()) {
    cls_rgw_obj_store_pg_ver(op, RGW_ATTR_PG_VER);
  }

  // 未指定来源区才补本区短标识，保留跨区复制携带的来源。
  if (attrs.find(RGW_ATTR_SOURCE_ZONE) == attrs.end()) {
    bufferlist bl;
    encode(store->svc.zone->get_zone_short_id(), bl);
    op.setxattr(RGW_ATTR_SOURCE_ZONE, bl);
  }

  // 有尾部存储类别时同时记入头属性。
  if (!storage_class.empty()) {
    bufferlist bl;
    bl.append(storage_class);
    op.setxattr(RGW_ATTR_STORAGE_CLASS, bl);
  }

  /* For temporary restored copies, storage-class returned
   * in GET/list-objects should correspond to original
   * cloudtier storage class. For GET its handled in its REST
   * response by verifying RESTORE_TYPE in attrs. But the same
   * cannot be done for list-objects response and hence this
   * needs to be updated in bi entry itself.
   */
  auto attr_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);
  if (attr_iter != attrs.end()) {
    rgw::sal::RGWRestoreType rt;
    bufferlist bl = attr_iter->second;
    auto iter = bl.cbegin();
    decode(rt, iter);

    // 临时恢复且保留了云端类别时才改写列举值，本地副本的放置不变。
    if (rt == rgw::sal::RGWRestoreType::Temporary) {
      // temporary restore; set storage-class to cloudtier storage class
      auto c_iter = attrs.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);

      if (c_iter != attrs.end()) {
        storage_class = rgw_bl_str(c_iter->second);
      }
    }
  }

  // extract restore fields for bucket index
  uint8_t idx_restore_status = 0;
  ceph::real_time idx_restore_expiry_date;
  // 完整写只从本次属性生成恢复字段，不从旧头补值。
  decode_restore_index_fields(attrs, nullptr,
                              idx_restore_status, idx_restore_expiry_date);

  // 操作为空就不建立待完成的索引项。
  if (!op.size())
    return 0;

  uint64_t epoch;
  int64_t poolid;
  bool orig_exists;
  uint64_t orig_size;
  
  // 不重置头的分段完成路径不按普通覆盖扣减原对象。
  if (!reset_obj) {    //Multipart upload, it has immutable head. 
    orig_exists = false;
    orig_size = 0;
  } else {
    // 覆盖时记下原计费字节数，失效缓存后仍可计算配额差额。
    orig_exists = state->exists;
    orig_size = state->accounted_size;
  }

  // 显式版本代次或实例名也会使本次操作具有版本语义。
  bool versioned_target = (meta.olh_epoch && *meta.olh_epoch > 0) ||
                          !obj.key.instance.empty();

  bool versioned_op = (target->versioning_enabled() || is_olh || versioned_target);

  // 在准备索引之前标记版本操作，供桶日志使用。
  if (versioned_op) {
    index_op->set_bilog_flags(RGW_BILOG_FLAG_VERSIONED_OP);
  }

  // 乐观创建冲突后复用原准备记录，避免留下第二个待定项。
  if (!index_op->is_prepared()) {
    tracepoint(rgw_rados, prepare_enter, req_id.c_str());
    // 先以写标签登记待添加项，此时还不能据此认定新正文已写入。
    r = index_op->prepare(rctx.dpp, CLS_RGW_OP_ADD, &state->write_tag, rctx.y);
    tracepoint(rgw_rados, prepare_exit, req_id.c_str());
    // 准备失败时还没有提交头写，直接把错误交回写入器。
    if (r < 0)
      return r;
  }

  auto& ioctx = ref.ioctx;

  tracepoint(rgw_rados, operate_enter, req_id.c_str());
  // 提交头对象的复合写并取得本次写版本，索引完成在后面单独提交。
  r = rgw_rados_operate(rctx.dpp, ref.ioctx, ref.obj.oid, std::move(op), rctx.y, 0, &trace, &epoch);
  tracepoint(rgw_rados, operate_exit, req_id.c_str());
  if (r < 0) { /* we can expect to get -ECANCELED if object was replaced under,
                or -ENOENT if was removed, or -EEXIST if it did not exist
                before and now it does */
    // 乐观创建遇到已有对象时仅丢弃猜测状态，保留索引准备供外层重试。
    if (r == -EEXIST && assume_noent) {
      target->invalidate_state();
      return r;
    }
    // 其他头写失败交给统一取消路径判断结果是否确定。
    goto done_cancel;
  }

  // 池号和本次写版本共同标识这次头更新。
  poolid = ioctx.get_id();

  // 头写成功后才处理不再引用的旧尾，回收失败只记日志。
  r = target->complete_atomic_modification(rctx.dpp, meta.keep_tail, rctx.y);
  // 回收失败不会阻止后面提交新目录项。
  if (r < 0) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: complete_atomic_modification returned r=" << r << dendl;
  }

  /**
   * For AEAD encryption (GCM), set bucket index sizes:
   *   index_size = encrypted bytes on disk (for size_utilized)
   *   index_accounted_size = plaintext bytes (for quota/listings)
   *
   * This is consistent with compression behavior where:
   *   index_size = compressed bytes, index_accounted_size = uncompressed bytes
   *
   * For non-AEAD (CBC or unencrypted), both remain as passed in.
   */
  uint64_t index_size, index_accounted_size;
  {
    // 索引分别记录存储字节数和用于计费的字节数。
    index_size = size;
    index_accounted_size = accounted_size;
    uint64_t original_size = 0;
    // 能取得认证加密前的原长时，仅替换索引中的计费长度。
    if (rgw_get_aead_original_size(rctx.dpp, attrs, &original_size)) {
      index_accounted_size = original_size;
    }
  }

  tracepoint(rgw_rados, complete_enter, req_id.c_str());
  // 以头写版本和目录摘要提交索引完成操作，成功返回仍可能有回调在途。
  r = index_op->complete(rctx.dpp, poolid, epoch, index_size, index_accounted_size,
                        meta.set_mtime, etag, content_type,
                        storage_class, meta.owner,
			 meta.category, meta.remove_objs, rctx.y,
			 meta.user_data, meta.appendable, log_op,
			 idx_restore_status, idx_restore_expiry_date);
  tracepoint(rgw_rados, complete_exit, req_id.c_str());
  // 头写已成功，索引提交或后续数据日志报错都不能靠取消索引撤销头写。
  if (r < 0)
    goto done_cancel;

  // 此时才向调用者回填本次采用的修改时间。
  if (meta.mtime) {
    *meta.mtime = meta.set_mtime;
  }

  /* note that index_op was using state so we couldn't invalidate it earlier */
  // 清除旧快照，后续逻辑头操作必须重新观察对象。
  target->invalidate_state();
  state = NULL;

  // 版本操作还需提供代次参数才会在此更新逻辑头指向。
  if (versioned_op && meta.olh_epoch) {
    bool add_log = log_op && store->svc.zone->need_to_log_data();
    // 链接的是具体版本，按名读还要经逻辑头解析才能选中目标。
    r = store->set_olh(rctx.dpp, target->get_ctx(), target->get_bucket_info(), obj, false, NULL, *meta.olh_epoch, real_time(), false, rctx.y, meta.zones_trace, add_log);
    // 逻辑头更新失败直接上报，不再走前面的索引取消路径。
    if (r < 0) {
      return r;
    }
  }

  // 仅有非零过期时间才登记按桶实例和对象键定位的删除提示。
  if (!real_clock::is_zero(meta.delete_at)) {
    rgw_obj_index_key obj_key;
    obj.key.get_index_key(&obj_key);

    r = store->obj_expirer->hint_add(rctx.dpp, meta.delete_at, obj.bucket.tenant, obj.bucket.name,
                                     obj.bucket.bucket_id, obj_key);
    // 提示失败可能导致无法按期清理，但不撤销已经写入的对象。
    if (r < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: objexp_hint_add() returned r=" << r << ", object will not get removed" << dendl;
      /* ignoring error, nothing we can do at this point */
    }
  }
  // 清除取消标志，让上层写入器放弃对新尾对象的失败清理。
  meta.canceled = false;

  /* update quota cache */
  // 合并分段时新增计费字节传零，避免再次计入已统计的分段。
  if (meta.completeMultipart){
    store->quota_handler->update_stats(meta.bucket_owner, obj.bucket, (orig_exists ? 0 : 1),
                                     0, orig_size);
  }
  else {
    // 普通写按新旧计费长度更新缓存，只有原来不存在才增加对象数。
    store->quota_handler->update_stats(meta.bucket_owner, obj.bucket, (orig_exists ? 0 : 1),
                                     accounted_size, orig_size);
  }
  return 0;

// 这里可能来自头写或索引提交阶段，不能仅凭错误推断实体不存在。
done_cancel:
  // if r == -ETIMEDOUT, rgw can't determine whether or not the rados op succeeded
  // we shouldn't be calling index_op->cancel() in this case
  // Instead, we should leave that pending entry in the index so than bucket listing can recover with check_disk_state() and cls_rgw_suggest_changes()
  // 超时跳过取消和 canceled 赋值，列举遇到待定项时再核对实体头。
  if (r != -ETIMEDOUT) {
    // 用原事务标识提交取消，不等待索引回调。
    int ret = index_op->cancel(rctx.dpp, meta.remove_objs, rctx.y, log_op);
    // 取消失败也不覆盖原错误，未清掉的待定项可能仍需列举时核对。
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: index_op.cancel() returned ret=" << ret << dendl;
    }

    // 即使取消提交失败也置位，竞争错误转为成功后原子写入器仍保留待清理的尾对象。
    meta.canceled = true;
  }

  /* we lost in a race. There are a few options:
   * - existing object was rewritten (ECANCELED)
   * - nonexistent object was created (EEXIST)
   * - object was removed (ENOENT)
   * should treat it as a success
   */
  // 无条件写允许并发请求胜出，返回零不代表本次内容成为最终版本。
  if (meta.if_match == NULL && meta.if_nomatch == NULL) {
    if (r == -ECANCELED || r == -ENOENT || r == -EEXIST) {
      if (meta.mtime) {
        *meta.mtime = meta.set_mtime;
      }
      // 仅改写返回码，不重试头写。
      r = 0;
    }
  } else {
    if (meta.if_match != NULL) {
      // only overwrite existing object
      // 要求已有对象时，消失违反条件，标签竞争则可视作有其他写入胜出。
      if (strcmp(meta.if_match, "*") == 0) {
        if (r == -ENOENT) {
          r = -ERR_PRECONDITION_FAILED;
        } else if (r == -ECANCELED) {
          // 已存在条件下的标签竞争可折算为成功，目标消失则不能。
          r = 0;
        }
      }
    }

    if (meta.if_nomatch != NULL) {
      // only create a new object
      // 要求对象不存在时，排他创建冲突映射为前置条件失败。
      if (strcmp(meta.if_nomatch, "*") == 0) {
        if (r == -EEXIST) {
          r = -ERR_PRECONDITION_FAILED;
        } else if (r == -ENOENT) {
          // 并发删除使对象消失时，此通配排除分支允许按成功返回。
          r = 0;
        }
      }
    }
  }

  return r;
}

// 为一次元数据写保留索引事务，必要时从乐观创建退回读取旧状态。
int RGWRados::Object::Write::write_meta(uint64_t size, uint64_t accounted_size,
                                        map<string, bufferlist>& attrs, const req_context& rctx,
                                        jspan_context& trace, bool log_op)
{
  RGWBucketInfo& bucket_info = target->get_bucket_info();

  RGWRados::Bucket bop(target->get_store(), bucket_info);
  // 两次尝试共用同一索引操作，第二次可沿用已登记的事务标签。
  RGWRados::Bucket::UpdateIndex index_op(&bop, target->get_obj());
  // 跨区写沿用调用方提供的同步轨迹。
  index_op.set_zones_trace(meta.zones_trace);
  
  // a guarded write expects the head it names; an exclusive create would
  // recreate it if it was deleted meanwhile
  // 条件写或显式标签保护需要真实旧状态，不能猜测对象不存在。
  bool assume_noent = (meta.if_match == NULL && meta.if_nomatch == NULL &&
                       meta.id_tag_guard == nullptr);
  int r = 0;
  if (assume_noent) {
    // 先让排他创建判定是否撞上已有对象，省去新对象的头读取。
    r = _do_write_meta(size, accounted_size, attrs, assume_noent, (void *)&index_op, rctx, trace, log_op);
    // 只有已存在冲突会触发第二次尝试，其他结果直接交回上层。
    if (r == -EEXIST) {
      assume_noent = false;
    }
  }
  // 条件写首次就走这里，乐观写则带着原索引操作重新检查。
  if (!assume_noent) {
    r = _do_write_meta(size, accounted_size, attrs, assume_noent, (void *)&index_op, rctx, trace, log_op);
  }
  return r;
}

// 接收远端对象流，先拆出属性，再把正文依次交给校验、压缩和写入处理器。
class RGWRadosPutObj : public RGWHTTPStreamRWRequest::ReceiveCB
{
  // 借用请求日志上下文定位远端接收错误。
  const DoutPrefixProvider *dpp;
  // 提供校验开关和压缩处理器的运行配置。
  CephContext* cct;
  // 始终指向当前处理链的最外层入口。
  rgw::sal::DataProcessor *filter;
  // 引用调用方的压缩器槽，完成后还需读取压缩信息。
  boost::optional<RGWPutObj_Compress>& compressor;
  // 配置允许校验时仍可能因密文或缺失布局而关闭。
  bool try_etag_verify;
  // 持有流式校验器直到完成后取出计算值。
  rgw::putobj::etag_verifier_ptr etag_verifier;
  // 在压缩器之前合并零散的网络数据块。
  boost::optional<rgw::putobj::ChunkProcessor> buffering;
  // 目标放置规则选出的压缩插件可由属性处理回调设置。
  CompressorRef& plugin;
  // 原始对象写入处理器由外部持有。
  rgw::sal::ObjectProcessor *processor;
  // 可选进度回调接收已累计的正文字节数。
  void (*progress_cb)(off_t, void *);
  // 进度接收者提供的透传参数。
  void *progress_data;
  // 分别保存响应前置元数据和从属性中移出的源清单。
  bufferlist extra_data_bl, manifest_bl;
  // 源压缩布局供校验器还原分段边界。
  std::optional<RGWCompressionInfo> compression_info;
  // 当前仍待从网络流截取的元数据字节数。
  uint64_t extra_data_left{0};
  // 没有前置元数据时也要在首块正文前初始化处理链。
  bool need_to_process_attrs{true};
  // 累计送入正文处理链的字节数，不含元数据。
  uint64_t data_len{0};
  // 保存清理过的源属性，供目标写入阶段读取。
  map<string, bufferlist> src_attrs;
  // 响应偏移同时计入元数据和正文。
  uint64_t ofs{0};
  // 成员初值为零，接收函数实际用局部变量记录块起点。
  uint64_t lofs{0}; /* logical ofs */
  // 由复制路径提供回调，在接收正文前确定目标写入参数。
  std::function<int(map<string, bufferlist>&)> attrs_handler;
  /*
    src_bucket_perms, if provided, serves as a fallback mechanism to validate the
    source bucket's ACL before initiating the fetch operation. It ensures
    backward compatibility with legacy implementations where the `rgwx-perm-check-uid`
    arg might not be honored, and the destination zone does not return the
    `x-rgw-perm-checked` header, which confirms that the source object's
    permissions were validated against the specified `rgwx-perm-check-uid`.

    @todo drop src_bucket_perms and src_obj in T+2 release.
  */
 // 权限回退检查使用源对象的键。
 const rgw_obj& src_obj;
 // 旧对端未确认检查权限时使用调用方提供的桶权限。
 const std::optional<RGWUserPermHandler::Bucket>& src_bucket_perms;

public:
  // 初始入口直接指向写入器，源属性就绪后再按需包上过滤器。
  RGWRadosPutObj(const DoutPrefixProvider *dpp,
                 CephContext* cct,
                 CompressorRef& plugin,
                 boost::optional<RGWPutObj_Compress>& compressor,
                 rgw::sal::ObjectProcessor *p,
                 void (*_progress_cb)(off_t, void *),
                 void *_progress_data,
                 std::function<int(map<string, bufferlist>&)> _attrs_handler,
                 const rgw_obj& src_obj,
                 const std::optional<RGWUserPermHandler::Bucket>& _src_bucket_perms = std::nullopt) :
                       dpp(dpp),
                       cct(cct),
                       filter(p),
                       compressor(compressor),
                       try_etag_verify(cct->_conf->rgw_sync_obj_etag_verify),
                       plugin(plugin),
                       processor(p),
                       progress_cb(_progress_cb),
                       progress_data(_progress_data),
                       attrs_handler(_attrs_handler),
                       src_obj(src_obj),
                       src_bucket_perms(_src_bucket_perms) {}


  // 消费前置属性并按源数据的实际编码方式组装过滤链。
  int process_attrs(void) {
    bool encrypted = false;
    if (extra_data_bl.length()) {
      JSONParser jp;
      // 元数据无法解析时不能安全选择后续处理器。
      if (!jp.parse(extra_data_bl.c_str(), extra_data_bl.length())) {
        ldpp_dout(dpp, 0) << "failed to parse response extra data. len=" << extra_data_bl.length() << " data=" << extra_data_bl.c_str() << dendl;
        return -EIO;
      }

      JSONDecoder::decode_json("attrs", src_attrs, &jp);

      encrypted = src_attrs.count(RGW_ATTR_CRYPT_MODE);
      // 密文无法直接校验明文摘要，关闭本地校验。
      if (encrypted) {
        // we won't have access to the decrypted data for checksumming
        try_etag_verify = false;
      }

      // if the object is both compressed and encrypted, it was transferred
      // in its encrypted+compressed form. we need to preserve the original
      // RGW_ATTR_COMPRESSION instead of falling back to default compression
      // settings
      auto iter = src_attrs.find(RGW_ATTR_COMPRESSION);
      // 非加密传输不照搬源压缩布局，目标端可重新压缩。
      if (iter != src_attrs.end() && !encrypted) {
        const bufferlist bl = std::move(iter->second);
        src_attrs.erase(iter); // don't preserve source compression info

        if (try_etag_verify) {
          // if we're trying to verify etags, we need to convert compressed
          // ranges in the manifest back into logical multipart part offsets
          RGWCompressionInfo info;
          bool compressed = false;
          // 源压缩信息只用于辅助校验，解析失败允许继续传输。
          int r = rgw_compression_info_from_attr(bl, compressed, info);
          if (r < 0) {
            ldpp_dout(dpp, 4) << "failed to decode compression info, "
                "disabling etag verification" << dendl;
            try_etag_verify = false;
          } else if (compressed) {
            compression_info = std::move(info);
          }
        }
      }

      /* We need the manifest to recompute the ETag for verification */
      // 保留源清单供分段解析，避免把源物理地址写进目标属性。
      iter = src_attrs.find(RGW_ATTR_MANIFEST);
      if (iter != src_attrs.end()) {
        manifest_bl = std::move(iter->second);
        src_attrs.erase(iter);

        // if the source object was encrypted, preserve the part lengths from
        // the original object's manifest in RGW_ATTR_CRYPT_PARTS. if the object
        // already replicated and has the RGW_ATTR_CRYPT_PARTS attr, preserve it
        // 旧加密对象缺少分段长度时，趁源清单仍在补出解密所需的边界。
        if (src_attrs.count(RGW_ATTR_CRYPT_MODE) &&
            !src_attrs.count(RGW_ATTR_CRYPT_PARTS)) {
          std::vector<uint64_t> parts_len;
          int r = RGWGetObj_BlockDecrypt::read_manifest_parts(dpp, manifest_bl,
                                                              parts_len);
          if (r < 0) {
            ldpp_dout(dpp, 4) << "failed to read part lengths from the manifest" << dendl;
          } else {
            // store the encoded part lenghts in RGW_ATTR_CRYPT_PARTS
            bufferlist parts_bl;
            encode(parts_len, parts_bl);
            src_attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
          }
        }
      }

      // filter out olh attributes
      // 连续移除逻辑头属性，目标区域单独维护版本指向。
      iter = src_attrs.lower_bound(RGW_ATTR_OLH_PREFIX);
      while (iter != src_attrs.end()) {
        if (!boost::algorithm::starts_with(iter->first, RGW_ATTR_OLH_PREFIX)) {
          break;
        }
        iter = src_attrs.erase(iter);
      }
    }

    // 先让调用者根据属性准备目标，再决定是否插入压缩器。
    int ret = attrs_handler(src_attrs);
    if (ret < 0) {
      return ret;
    }

    // do not compress if object is encrypted
    // 仅对未加密的输入应用目标压缩插件。
    if (plugin && !encrypted) {
      compressor = boost::in_place(cct, plugin, filter);
      // add a filter that buffers data so we don't try to compress tiny blocks.
      // libcurl reads in 16k at a time, and we need at least 64k to get a good
      // compression ratio
      // 以五百一十二 KiB 聚合网络碎片后再压缩。
      constexpr unsigned buffer_size = 512 * 1024;
      buffering = boost::in_place(&*compressor, buffer_size);
      filter = &*buffering;
    }

    if (try_etag_verify) {
      // 校验器位于压缩之前，建立失败时沿用现有处理链。
      ret = rgw::putobj::create_etag_verifier(dpp, cct, filter, manifest_bl,
                                              compression_info,
                                              etag_verifier);
      if (ret < 0) {
        ldpp_dout(dpp, 4) << "failed to initial etag verifier, "
            "disabling etag verification" << dendl;
      } else {
        filter = etag_verifier.get();
      }
    }

    // 只在属性处理完成后关闭首次初始化开关。
    need_to_process_attrs = false;

    return 0;
  }

  // 同一网络块可能横跨前置元数据末尾和正文开头。
  int handle_data(bufferlist& bl, bool *pause) override {
    // 进度回调看到的是本块处理前的正文累计值。
    if (progress_cb) {
      progress_cb(data_len, progress_data);
    }
    if (extra_data_left) {
      uint64_t extra_len = bl.length();
      // 本轮最多截走剩余元数据长度，余下字节仍是正文。
      if (extra_len > extra_data_left)
        extra_len = extra_data_left;

      bufferlist extra;
      bl.splice(0, extra_len, &extra);
      extra_data_bl.append(extra);

      extra_data_left -= extra_len;
      // 跨块元数据收齐后才解析，失败立即中断接收。
      if (extra_data_left == 0) {
        int res = process_attrs();
        if (res < 0)
          return res;
      }
      ofs += extra_len;
      // 当前块全是元数据时不要向处理链发送空块结束信号。
      if (bl.length() == 0) {
        return 0;
      }
    }
    // 未携带前置区时也要运行一次属性回调。
    if (need_to_process_attrs) {
      /* need to call process_attrs() even if we don't get any attrs,
       * need it to call attrs_handler().
       */
      int res = process_attrs();
      if (res < 0) {
        return res;
      }
    }

    ceph_assert(uint64_t(ofs) >= extra_data_len);

    uint64_t size = bl.length();
    ofs += size;

    // 以累加前的正文长度为块起点，跳过响应里的元数据前缀。
    const uint64_t lofs = data_len;
    data_len += size;

    return filter->process(std::move(bl), lofs);
  }

  // 在正文末尾发送空块，促使缓冲和压缩处理器排空。
  int flush() {
    return filter->process({}, data_len);
  }

  // 暴露已拼接的前置区供上层继续解析。
  bufferlist& get_extra_data() { return extra_data_bl; }

  // 返回可修改的属性集合，供复制完成前补充目标属性。
  map<string, bufferlist>& get_attrs() { return src_attrs; }

  // 同步记录本地待截取长度和基类的前置区长度。
  void set_extra_data_len(uint64_t len) override {
    extra_data_left = len;
    RGWHTTPStreamRWRequest::ReceiveCB::set_extra_data_len(len);
  }

  // 返回纯正文长度，供接收结束后核对传输是否完整。
  uint64_t get_data_len() {
    return data_len;
  }

  // 只有实际创建了校验器才生成摘要，空串表示无校验结果。
  std::string get_verifier_etag() {
    if (etag_verifier) {
      etag_verifier->calculate_etag();
      return etag_verifier->get_calculated_etag();
    } else {
      return "";
    }
  }

  // 在消费正文前识别远端繁忙和旧协议权限回退。
  int handle_headers(const map<string, string>& headers, int http_status) override {
    if (http_status == 503) {
      return -EBUSY;
    }

    // 远端已明确拒绝时不再执行本地兼容检查。
    if (src_bucket_perms && http_status != 403 && http_status != 401) {
      auto iter = headers.find("RGWX_PERM_CHECKED");
      // if the header is not present, we need to check the ACL
      // of the source bucket against the fallback UID
      // 缺少已检查标志才按源键重新验证复制权限。
      if (iter == headers.end()) {
        // old ACL should still win s3:ReplicateObject
        if (!src_bucket_perms->verify_bucket_permission(src_obj.key, rgw::IAM::s3ReplicateObject)) {
          ldpp_dout(dpp, 4) << "ERROR: " << __func__ << "(): fallback permission check denied" << dendl;
          return -EACCES;
        }
      }
    }

    return 0;
  }
};

/*
 * prepare attrset depending on attrs_mod.
 */
// 按复制指令决定源属性与请求属性之间的覆盖顺序。
static void set_copy_attrs(map<string, bufferlist>& src_attrs,
                           map<string, bufferlist>& attrs,
                           RGWRados::AttrsMod attrs_mod)
{
  switch (attrs_mod) {
  case RGWRados::ATTRSMOD_NONE:
    {
      // 整体沿用源属性时仍保留请求显式提供的标签。
      auto tags = attrs.extract(RGW_ATTR_TAGS);
      attrs = src_attrs;
      if (!tags.empty()) {
        attrs[RGW_ATTR_TAGS] = std::move(tags.mapped());
      }
    }
    break;
  case RGWRados::ATTRSMOD_REPLACE:
    // 替换属性时补齐未指定的摘要和尾部引用标签。
    if (!attrs[RGW_ATTR_ETAG].length()) {
      attrs[RGW_ATTR_ETAG] = src_attrs[RGW_ATTR_ETAG];
    }
    if (!attrs[RGW_ATTR_TAIL_TAG].length()) {
      auto ttiter = src_attrs.find(RGW_ATTR_TAIL_TAG);
      if (ttiter != src_attrs.end()) {
        attrs[RGW_ATTR_TAIL_TAG] = src_attrs[RGW_ATTR_TAIL_TAG];
      }
    }
    // the tag-set is copied from the source unless the request replaced it
    // 标签键存在即尊重请求值，只有缺键才继承。
    if (attrs.find(RGW_ATTR_TAGS) == attrs.end()) {
      auto titer = src_attrs.find(RGW_ATTR_TAGS);
      if (titer != src_attrs.end()) {
        attrs[RGW_ATTR_TAGS] = titer->second;
      }
    }
    break;
  case RGWRados::ATTRSMOD_MERGE:
    // 合并模式逐键补缺，目标已指定的值优先。
    for (map<string, bufferlist>::iterator it = src_attrs.begin(); it != src_attrs.end(); ++it) {
      if (attrs.find(it->first) == attrs.end()) {
       attrs[it->first] = it->second;
      }
    }
    break;
  }
}

// 复制改变布局前可从源清单提取加密分段长度。
int fixup_manifest_to_parts_len(const DoutPrefixProvider *dpp, rgw::sal::Attrs &src_attrs);

int RGWRados::rewrite_obj(RGWBucketInfo& dest_bucket_info, const rgw_obj& obj, const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWObjectCtx octx(this->driver);
  rgw::sal::Attrs attrset;
  uint64_t obj_size;
  ceph::real_time mtime;
  RGWRados::Object op_target(this, dest_bucket_info, octx, obj);
  RGWRados::Object::Read read_op(&op_target);

  read_op.params.attrs = &attrset;
  read_op.params.obj_size = &obj_size;
  read_op.params.lastmod = &mtime;

  int ret = read_op.prepare(y, dpp);
  if (ret < 0)
    return ret;

  // refuse a cloud-tiered object. a stub's data is in the cloud, so a
  // rewrite would replace it with an empty object. a temporarily restored
  // copy needs the tier config in its manifest to become a stub again
  // when the restore expires, and a rewrite would drop it
  RGWObjManifest *manifest = nullptr;
  ret = op_target.get_manifest(dpp, &manifest, y);
  if (ret < 0)
    return ret;
  if (manifest && manifest->is_tier_type_s3()) {
    ldpp_dout(dpp, 0) << "ERROR: cannot rewrite " << obj
        << ", it was transitioned to cloud-s3" << dendl;
    return -ERR_INVALID_OBJECT_STATE;
  }

  // the copy gets a new manifest, so keep the part lengths of an encrypted
  // multipart object for decryption
  ret = fixup_manifest_to_parts_len(dpp, attrset);
  if (ret < 0)
    return ret;

  attrset.erase(RGW_ATTR_ID_TAG);
  attrset.erase(RGW_ATTR_TAIL_TAG);
  attrset.erase(RGW_ATTR_STORAGE_CLASS);
  attrset.erase(RGW_ATTR_SHARE_MANIFEST);
  attrset.erase(RGW_ATTR_BLAKE3);

  ACLOwner owner;
  if (auto i = attrset.find(RGW_ATTR_ACL); i != attrset.end()) {
    (void) decode_policy(dpp, i->second, &owner);
  }

  return copy_obj_data(octx, owner, dest_bucket_info,
                       dest_bucket_info.placement_rule,
                       read_op, obj_size - 1, obj, NULL, mtime,
                       attrset, 0, real_time(), NULL, NULL, NULL, NULL, dpp, y,
                       0 /* src_accounted_size */, true /* log_op */,
                       nullptr /* pcanceled */, false /* apply_default_retention */);
}


int RGWRados::reindex_obj(rgw::sal::Driver* driver,
			  RGWBucketInfo& bucket_info,
			  const rgw_obj& head_obj,
			  const DoutPrefixProvider* dpp,
			  optional_yield y)
{
  // used for trimming pending entries; max value means all versions trimmed
  const uint64_t max_ver = std::numeric_limits<uint64_t>::max();
  // used for linking an olh
  const std::string empty_op_tag = "";

  int ret;
  RGWObjectCtx obj_ctx(driver);

  // aids in printing out name of bucket/object
  auto p = [](const rgw_obj& o) -> std::string {
    std::stringstream ss;
    ss << o.bucket.name << ':' << o.key;
    return ss.str();
  };

  // since the code for linking a versioned object and adding a delete
  // marker is so similar, we bring the common OLH-handling code into
  // this lambda
  auto link_helper = [&](const bool is_delete_marker,
			 rgw_bucket_dir_entry_meta& meta,
			 const std::string& log_tag) -> int {
    int ret = 0;

    // convert the head object name into the OLH object by removing
    // the instance info
    rgw_obj olh_obj = head_obj;
    olh_obj.key.instance.clear();

    RGWObjState* olh_state { nullptr };
    RGWObjManifest* olh_manifest { nullptr }; // we don't use, but must send in
    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj,
			&olh_state, &olh_manifest,
			false, // don't follow olh
			y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag << " get_obj_state on OLH object " <<
	olh_obj.key << " returned: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // In order to update the data in the OLH object we're calling
    // bucket_index_link_olh followed by bucket_index_trim_olh_log
    // since that churns metadata less than a call to set_olh
    // would. bucket_index_link_olh does leave entries in the OLH
    // object's pending log since normally OLH updates are paired with
    // other ops, but we remove such entries below.
    ret = bucket_index_link_olh(dpp,
				bucket_info,
				*olh_state,
				head_obj,
				is_delete_marker,
				empty_op_tag,
				&meta,
				0, // zero olh_epoch means calculated in CLS
				ceph::real_clock::zero(), // unmod_since
				true, // high_precision_time
				y,
				nullptr, // zones trace
				false); // log data change
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag << " set_index_link_olh returned: " <<
	cpp_strerror(-ret) << dendl;
      return ret;
    }

    // bucket_)index_link_olh leaves a pending_log entry in the OLH;
    // this trims it out
    ret = bucket_index_trim_olh_log(dpp,
				    bucket_info,
				    *olh_state,
				    head_obj,
				    max_ver,
				    y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": during " << log_tag <<
	" bucket_index_trim_olh_log returned: " <<
	cpp_strerror(-ret) << dendl;
      return ret;
    }

    return 0;
  }; // link_helper lambda

  librados::IoCtx head_obj_ctx;
  ret = get_obj_head_ioctx(dpp, bucket_info, head_obj, &head_obj_ctx);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": get_obj_head_ioctx for " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  const int64_t pool_id = head_obj_ctx.get_id();
  const bool is_versioned = bucket_info.versioned();
  const bool has_instance = ! head_obj.key.instance.empty();

  ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": reindexing " <<
    p(head_obj) << dendl;

  RGWObjState *head_state { nullptr };
  RGWObjManifest *head_manifest { nullptr };

  // if head_obj does not exist does not return -ENOENT but instead
  // sets head_state->exists to false
  ret = get_obj_state(dpp, &obj_ctx, bucket_info, head_obj,
		      &head_state, &head_manifest,
		      false, // don't follow olh
		      y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": get_obj_state on " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  if (! head_state->exists && is_versioned && has_instance) {
    // head object does not exist if it's a delete marker; handle here
    // and return
    ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": indexing " <<
      p(head_obj) << " as delete marker" << dendl;

    // empty metadata object is fine for delete marker
    rgw_bucket_dir_entry_meta meta;

    return link_helper(true, meta, "set delete marker");
  } else if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": unable to complete stat of " << p(head_obj) << "; returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  // data we'll pull from head object xattrs
  std::string etag;
  std::string content_type;
  std::string storage_class;
  bool found_acl = false;
  bufferlist acl_bl;
  bool found_olh_info { false };
  bufferlist olh_info_bl;
  bool appendable { false };
  bufferlist part_num_bl;

  rgw::sal::Attrs& attr_set = head_state->attrset;
  read_attr(attr_set, RGW_ATTR_ETAG, etag);
  read_attr(attr_set, RGW_ATTR_CONTENT_TYPE, content_type);
  read_attr(attr_set, RGW_ATTR_STORAGE_CLASS, storage_class);
  read_attr(attr_set, RGW_ATTR_ACL, acl_bl, &found_acl);
  read_attr(attr_set, RGW_ATTR_OLH_INFO, olh_info_bl, &found_olh_info);
  read_attr(attr_set, RGW_ATTR_APPEND_PART_NUM, part_num_bl, &appendable);

  // extract restore fields for bucket index
  uint8_t idx_restore_status = 0;
  ceph::real_time idx_restore_expiry_date;
  decode_restore_index_fields(attr_set, nullptr,
                              idx_restore_status, idx_restore_expiry_date);

  // check for a pure OLH object and if so exit early
  if (found_olh_info) {
    try {
      auto iter = olh_info_bl.cbegin();
      RGWOLHInfo info;
      decode(info, iter);
      if (! info.target.key.instance.empty()) {
	// since there is a listed instance this appears to be a pure
	// OLH (i.e., no data); we won't index as we index actual
	// objects with data and set the OLH then
	ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": " <<
	  p(head_obj) << " appears to be a pure OLH object; ignoring" << dendl;
	return 0;
      }
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": unable to decode OLH info for " << p(head_obj) << dendl;
      return -EIO;
    }
  }

  ACLOwner owner;
  if (found_acl) {
    (void) decode_policy(dpp, acl_bl, &owner);
  }

  rgw_rados_ref bucket_ref;
  ret = svc.bi_rados->open_bucket_index_shard(dpp, 
					      bucket_info, 
					      head_obj.get_hash_object(), 
					      &bucket_ref, 
					      nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to determine bucket index shard"
                      << dendl;
    return ret;
  }

  // validate bucket index shard existence before attempting reindex
  ret = bucket_ref.ioctx.stat(bucket_ref.obj.oid, NULL, NULL);
  if (ret == -ENOENT) {
    ldpp_dout(dpp, 10) << "INFO: bucket index shard " << bucket_ref.obj.oid
                       << " missing, creating..." << dendl;
    int create_ret = svc.bi_rados->init_index(dpp, 
					      y, 
					      bucket_info, 
					      bucket_info.layout.current_index, 
					      false);

    if (create_ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to create bucket index" << dendl;
      return create_ret;
    }
  } else if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to stat bucket index shard: "
                      << cpp_strerror(-ret) << dendl;
    return ret;
  }

  Bucket bkt(this, bucket_info);
  RGWRados::Bucket::UpdateIndex update_idx(&bkt, head_obj);

  // Preserve the object category
  const RGWObjCategory category = (head_manifest && head_manifest->is_tier_type_s3()) ?
				  RGWObjCategory::CloudTiered : RGWObjCategory::Main;

  // note: we can skip calling prepare() since there's no transaction
  // and we don't specify a write tag (i.e., transaction tag)
  ret = update_idx.complete(dpp,
			    pool_id,
			    0, // bucket index epoch
			    head_state->size,
			    head_state->accounted_size,
			    head_state->mtime,
			    etag,
			    content_type,
			    storage_class,
			    owner,
			    category, // RGWObjCategory category,
			    nullptr, // remove_objs list
			    y,
			    nullptr, // user data string
			    appendable,
			    true, // log_op
			    idx_restore_status,
			    idx_restore_expiry_date);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": update index complete for " << p(head_obj) << " returned: " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  if (bucket_info.versioned()) {
    ldpp_dout(dpp, 20) << "INFO: " << __func__ << ": since " <<
      bucket_info.bucket << " appears to be versioned, setting OLH for " <<
      p(head_obj) << dendl;

    // write OLH and instance entries
    rgw_bucket_dir_entry_meta meta;
    meta.category = category;
    meta.mtime = head_state->mtime;
    meta.size = head_state->size;
    meta.accounted_size = head_state->accounted_size;
    meta.etag = etag;
    meta.content_type = content_type;
    meta.appendable = appendable;
    meta.restore_status = idx_restore_status;
    meta.restore_expiry_date = idx_restore_expiry_date;

    ret = link_helper(false, meta, "linking version");
  } // if bucket is versioned

  return ret;
} // RGWRados::reindex_obj


// 为跨区复制和条件读取提供可比较的对象时间及同刻决胜信息。
struct obj_time_weight {
  // 实际参与比较的时间可包含晚于用户修改时间的内部更新。
  real_time mtime;
  // 来源区域短标识为零时缺少同刻排序依据。
  uint32_t zone_short_id;
  // 同区域同时间的更新再比较放置组版本。
  uint64_t pg_ver;
  // 双方都允许高精度时才比较秒以下部分。
  bool high_precision;

  obj_time_weight() : zone_short_id(0), pg_ver(0), high_precision(false) {}

  // 低精度比较先把双方时间截到整秒。
  bool compare_low_precision(const obj_time_weight& rhs) {
    struct timespec l = ceph::real_clock::to_timespec(mtime);
    struct timespec r = ceph::real_clock::to_timespec(rhs.mtime);
    l.tv_nsec = 0;
    r.tv_nsec = 0;
    if (l > r) {
      return false;
    }
    if (l < r) {
      return true;
    }
    // 任一方缺失区域标识时不推断同秒更新的先后。
    if (!zone_short_id || !rhs.zone_short_id) {
      /* don't compare zone ids, if one wasn't provided */
      return false;
    }
    // 不同区域按短标识排序，同一区域才用版本号。
    if (zone_short_id != rhs.zone_short_id) {
      return (zone_short_id < rhs.zone_short_id);
    }
    return (pg_ver < rhs.pg_ver);

  }

  // 比较精度取双方共同支持的精度。
  bool operator<(const obj_time_weight& rhs) {
    if (!high_precision || !rhs.high_precision) {
      return compare_low_precision(rhs);
    }
    if (mtime > rhs.mtime) {
      return false;
    }
    if (mtime < rhs.mtime) {
      return true;
    }
    // 高精度时间完全相同后沿用区域和版本的决胜规则。
    if (!zone_short_id || !rhs.zone_short_id) {
      /* don't compare zone ids, if one wasn't provided */
      return false;
    }
    if (zone_short_id != rhs.zone_short_id) {
      return (zone_short_id < rhs.zone_short_id);
    }
    return (pg_ver < rhs.pg_ver);
  }

  // 用外部给出的时间、区域和版本构造条件边界。
  void init(const real_time& _mtime, uint32_t _short_id, uint64_t _pg_ver) {
    mtime = _mtime;
    zone_short_id = _short_id;
    pg_ver = _pg_ver;
  }

  // 从对象状态提取排序依据，兼顾只改变内部时间的更新。
  void init(RGWObjState *state) {
    mtime = state->mtime;
    zone_short_id = state->zone_short_id;
    pg_ver = state->pg_ver;
    bufferlist bl;
    if (state->get_attr(RGW_ATTR_INTERNAL_MTIME, bl)) {
      try {
        auto iter = bl.cbegin();
        real_time internal_mtime;
        decode(internal_mtime, iter);
        // 内部时间只能将比较时间推后，旧值不会覆盖更晚的修改时间。
        if (internal_mtime > mtime) {
          mtime = internal_mtime;
        }
      } catch (buffer::error& err) {
      }
    }
  }
};

inline ostream& operator<<(ostream& out, const obj_time_weight &o) {
  out << o.mtime;

  if (o.zone_short_id != 0 || o.pg_ver != 0) {
    out << "[zid=" << o.zone_short_id << ", pgv=" << o.pg_ver << "]";
  }

  return out;
}

// 远端状态查询只截取响应前置区，不累计对象正文。
class RGWGetExtraDataCB : public RGWHTTPStreamRWRequest::ReceiveCB {
  // 保存跨多个网络块收到的元数据字节。
  bufferlist extra_data;
public:
  RGWGetExtraDataCB() {}
  // 按剩余长度截取本块开头，仍向接收框架报告完整块长。
  int handle_data(bufferlist& bl, bool *pause) override {
    int bl_len = (int)bl.length();
    if (extra_data.length() < extra_data_len) {
      off_t max = extra_data_len - extra_data.length();
      if (max > bl_len) {
        max = bl_len;
      }
      bl.splice(0, max, &extra_data);
    }
    return bl_len;
  }

  // 请求完成后交给状态查询路径解析。
  bufferlist& get_extra_data() {
    return extra_data;
  }
};

// 通过远端对象请求取得属性、长度和修改时间。
int RGWRados::stat_remote_obj(const DoutPrefixProvider *dpp,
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
               map<string, bufferlist> *pattrs,
               map<string, string> *pheaders,
               string *version_id,
               string *ptag,
               string *petag, optional_yield y)
{
  /* source is in a different zonegroup, copy from there */

  RGWRESTStreamRWRequest *in_stream_req;
  string tag;
  map<string, bufferlist> src_attrs;
  append_rand_alpha(cct, tag, tag, 32);
  obj_time_weight set_mtime_weight;
  set_mtime_weight.high_precision = high_precision_time;

  RGWRESTConn *conn;
  // 未指定源区域时按源桶区域组选择连接，缺少区域组则走主连接。
  if (source_zone.empty()) {
    if (!src_bucket_info || src_bucket_info->zonegroup.empty()) {
      /* source is in the master zonegroup */
      conn = svc.zone->get_master_conn();
    } else {
      auto& zonegroup_conn_map = svc.zone->get_zonegroup_conn_map();
      map<string, RGWRESTConn *>::iterator iter = zonegroup_conn_map.find(src_bucket_info->zonegroup);
      if (iter == zonegroup_conn_map.end()) {
        ldpp_dout(dpp, 0) << "could not find zonegroup connection to zonegroup: " << source_zone << dendl;
        return -ENOENT;
      }
      conn = iter->second;
    }
  } else {
    // 显式来源必须命中区域连接表，不回退到其他区域。
    auto& zone_conn_map = svc.zone->get_zone_conn_map();
    auto iter = zone_conn_map.find(source_zone);
    if (iter == zone_conn_map.end()) {
      ldpp_dout(dpp, 0) << "could not find zone connection to zone: " << source_zone << dendl;
      return -ENOENT;
    }
    conn = iter->second;
  }

  RGWGetExtraDataCB cb;
  map<string, string> req_headers;
  real_time set_mtime;

  const real_time *pmod = mod_ptr;

  obj_time_weight dest_mtime_weight;

  // 要求前置元数据和状态查询语义，保留密文及云分层信息。
  constexpr bool prepend_meta = true;
  constexpr bool get_op = true;
  constexpr bool rgwx_stat = true;
  constexpr bool sync_manifest = true;
  constexpr bool skip_decrypt = true;
  constexpr bool sync_cloudtiered = true;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    // 发起失败直接返回，只有完成阶段的特定错误进入重试。
    int ret = conn->get_obj(dpp, user_id, nullptr, info, src_obj, pmod, unmod_ptr,
                            dest_mtime_weight.zone_short_id, dest_mtime_weight.pg_ver,
                            prepend_meta, get_op, rgwx_stat,
                            sync_manifest, skip_decrypt, nullptr, sync_cloudtiered,
                            true, &cb, &in_stream_req);
    if (ret < 0) {
      return ret;
    }

    // 等待响应并取得服务端返回的时间、大小和头字段。
    ret = conn->complete_request(dpp, in_stream_req, nullptr, &set_mtime, psize,
                                 nullptr, pheaders, y);
    if (ret < 0) {
      // 有剩余尝试次数才重新请求远端内部错误。
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to fetch object from remote. retries=" << tries << dendl;
        continue;
      }
      return ret;
    }
    break;
  }

  bufferlist& extra_data_bl = cb.get_extra_data();
  if (extra_data_bl.length()) {
    JSONParser jp;
    // 前置区非空却无法解析时不返回可能残缺的属性。
    if (!jp.parse(extra_data_bl.c_str(), extra_data_bl.length())) {
      ldpp_dout(dpp, 0) << "failed to parse response extra data. len=" << extra_data_bl.length() << " data=" << extra_data_bl.c_str() << dendl;
      return -EIO;
    }

    JSONDecoder::decode_json("attrs", src_attrs, &jp);

    // 远端物理布局不属于本地查询结果。
    src_attrs.erase(RGW_ATTR_MANIFEST); // not interested in original object layout
  }

  if (src_mtime) {
    *src_mtime = set_mtime;
  }

  if (petag) {
    map<string, bufferlist>::iterator iter = src_attrs.find(RGW_ATTR_ETAG);
    if (iter != src_attrs.end()) {
      bufferlist& etagbl = iter->second;
      *petag = etagbl.to_str();
      // 去掉旧格式摘要尾部的空字符再返回给调用者。
      while (petag->size() > 0 && (*petag)[petag->size() - 1] == '\0') {
        *petag = petag->substr(0, petag->size() - 1);
      }
    }
  }

  // 仅在请求输出属性时转移整个集合。
  if (pattrs) {
    *pattrs = std::move(src_attrs);
  }

  return 0;
}

// 确定远端对象落到本区时尾部数据使用的放置规则。
int RGWFetchObjFilter_Default::filter(CephContext *cct,
                                      const rgw_obj_key& source_key,
                                      const RGWBucketInfo& dest_bucket_info,
                                      std::optional<rgw_placement_rule> dest_placement_rule,
                                      const map<string, bufferlist>& obj_attrs,
				      std::optional<rgw_user> *poverride_owner,
                                      const rgw_placement_rule **prule)
{
  const rgw_placement_rule *ptail_rule = (dest_placement_rule ? &(*dest_placement_rule) : nullptr);
  // 显式目标优先，否则继承源存储类别并用目标桶补齐规则。
  if (!ptail_rule) {
    auto iter = obj_attrs.find(RGW_ATTR_STORAGE_CLASS);
    if (iter != obj_attrs.end()) {
      dest_rule.storage_class = iter->second.to_str();
      dest_rule.inherit_from(dest_bucket_info.placement_rule);
      ptail_rule = &dest_rule;
    } else {
      ptail_rule = &dest_bucket_info.placement_rule;
    }
  }
  *prule = ptail_rule;
  return 0;
}

// when fetching a null version, a destination head that only holds the olh
// has no null version. its mtime belongs to another version
// 请求空版本却只读到无清单的逻辑头时，不能据此认定空版本存在。
static bool is_missing_null_version(const rgw_obj& src_obj, const RGWObjState* state,
                                    const RGWObjManifest* manifest)
{
  return src_obj.key.have_null_instance() && state->is_olh && !manifest;
}

// 拉取远端数据，经流式处理后在目标桶完成一次原子对象写。
int RGWRados::fetch_remote_obj(RGWObjectCtx& dest_obj_ctx,
               const rgw_owner* user_id,
               const rgw_user* perm_check_uid,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& dest_obj,
               const rgw_obj& src_obj,
               RGWBucketInfo& dest_bucket_info,
               RGWBucketInfo *src_bucket_info,
               std::optional<rgw_placement_rule> dest_placement_rule,
               real_time *src_mtime,
               real_time *mtime,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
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
	       real_time delete_at,
               string *ptag,
               string *petag,
               void (*progress_cb)(off_t, void *),
               void *progress_data,
               const req_context& rctx,
               RGWFetchObjFilter *filter,
               bool stat_follow_olh,
               const rgw_obj& stat_dest_obj,
               std::optional<rgw_zone_set_entry> source_trace_entry,
               rgw_zone_set *zones_trace,
               std::optional<uint64_t>* bytes_transferred,
               bool keep_tags)
{
  /* source is in a different zonegroup, copy from there */

  RGWRESTStreamRWRequest *in_stream_req;
  string tag;
  int i;
  append_rand_alpha(cct, tag, tag, 32);
  obj_time_weight set_mtime_weight;
  set_mtime_weight.high_precision = high_precision_time;
  int ret;
  const string fetched_obj = fmt::format(
    "object(src={}:{}, dest={}:{})", src_obj.bucket.bucket_id, src_obj.key.name,
    dest_obj.bucket.bucket_id, dest_obj.key.name
  );

  // use an empty owner until we decode RGW_ATTR_ACL
  ACLOwner owner;
  RGWAccessControlPolicy policy;

  // 以写窗口限制接收过程中同时在途的数据。
  rgw::BlockingAioThrottle aio(cct->_conf->rgw_put_obj_min_window_size);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};
  // a replica in the same bucket only has the source object's retention. a
  // replica in another bucket without one gets that bucket's default
  // 同桶复制同步保留源策略，其他写入允许采用目标默认保留期。
  const bool apply_default_retention = !source_trace_entry ||
                                       src_obj.bucket != dest_obj.bucket;
  AtomicObjectProcessor processor(&aio, this, dest_bucket_info, nullptr,
                                  owner, dest_obj_ctx, dest_obj, olh_epoch,
				  tag, apply_default_retention,
				  rctx.dpp, rctx.y, no_trace);
  RGWRESTConn *conn;
  auto& zone_conn_map = svc.zone->get_zone_conn_map();
  auto& zonegroup_conn_map = svc.zone->get_zonegroup_conn_map();
  // 先按显式来源或源桶区域组选择请求连接。
  if (source_zone.empty()) {
    if (!src_bucket_info || src_bucket_info->zonegroup.empty()) {
      /* source is in the master zonegroup */
      conn = svc.zone->get_master_conn();
    } else {
      map<string, RGWRESTConn *>::iterator iter = zonegroup_conn_map.find(src_bucket_info->zonegroup);
      if (iter == zonegroup_conn_map.end()) {
        ldpp_dout(rctx.dpp, 0) << "could not find zonegroup connection to zonegroup: " << source_zone << dendl;
        return -ENOENT;
      }
      conn = iter->second;
    }
  } else {
    auto iter = zone_conn_map.find(source_zone);
    // 指定区域没有连接时停止，避免从错误的源取回对象。
    if (iter == zone_conn_map.end()) {
      ldpp_dout(rctx.dpp, 0) << "could not find zone connection to zone: " << source_zone << dendl;
      return -ENOENT;
    }
    conn = iter->second;
  }

  boost::optional<RGWPutObj_Compress> compressor;
  CompressorRef plugin;

  RGWFetchObjFilter_Default source_filter;
  // 无自定义过滤器时采用默认尾部放置策略。
  if (!filter) {
    filter = &source_filter;
  }

  std::optional<rgw_user> override_owner;

  // load src bucket perm handler for backward compatibility
  // @todo drop me in t+2 release.
  std::optional<RGWUserPermHandler::Bucket> src_bucket_perms;
  // 需要指定用户权限检查时预先准备旧对端的本地回退信息。
  if (perm_check_uid) {
    std::unique_ptr<rgw::sal::Bucket> src_bucket;
    ret = driver->load_bucket(rctx.dpp, src_obj.bucket, &src_bucket, rctx.y);
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to load src bucket=" << src_obj << " ret=" << ret << dendl;
      return ret;
    }

    // 用户和桶权限初始化任一步失败都不能继续发起复制。
    RGWUserPermHandler user_perms(rctx.dpp, driver, cct, *perm_check_uid);
    ret = user_perms.init();
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to init user perms for: " << src_obj << " ret=" << ret << dendl;
      return ret;
    }

    src_bucket_perms.emplace();
    ret = user_perms.init_bucket(src_bucket->get_info(), src_bucket->get_attrs(), &*src_bucket_perms);
    if (ret < 0) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: failed to init bucket perms for: " << src_obj << " ret=" << ret << dendl;
      return ret;
    }
  }

  // 接收回调先从源属性确定目标放置和所有者，再允许正文进入写入器。
  RGWRadosPutObj cb(rctx.dpp, cct, plugin, compressor, &processor, progress_cb, progress_data,
                    [&](map<string, bufferlist>& obj_attrs) {
                      const rgw_placement_rule *ptail_rule;

                      int ret = filter->filter(cct,
                                               src_obj.key,
                                               dest_bucket_info,
                                               dest_placement_rule,
                                               obj_attrs,
					       &override_owner,
                                               &ptail_rule);
                      if (ret < 0) {
                        ldpp_dout(rctx.dpp, 5) << "Aborting fetch: source " << fetched_obj
                          << " filter returned ret=" << ret << dendl;
                        return ret;
                      }

                      // 在准备写入器前设置尾部放置，使分块约束来自正确的池。
                      processor.set_tail_placement(*ptail_rule);

                      const auto& compression_type = svc.zone->get_zone_params().get_compression_type(*ptail_rule);
                      // 目标要求压缩时尝试加载插件，实际是否压缩还取决于输入编码。
                      if (compression_type != "none") {
                        plugin = Compressor::create(cct, compression_type);
                        if (!plugin) {
                          ldpp_dout(rctx.dpp, 1) << "Cannot load plugin for compression type "
                                        << compression_type << dendl;
                        }
                      }

                      // 目标准备失败通过回调中断传输。
                      ret = processor.prepare(rctx.y);
                      if (ret < 0) {
                        return ret;
                      }
                      return 0;
                    }, src_obj, src_bucket_perms);

  string etag;
  real_time set_mtime;
  uint64_t accounted_size = 0;

  RGWObjState *dest_state = NULL;
  RGWObjManifest *manifest = nullptr;

  const real_time *pmod = mod_ptr;

  obj_time_weight dest_mtime_weight;
  rgw_zone_set_entry dst_zone_trace(svc.zone->get_zone().id, dest_bucket_info.bucket.get_key());

  // 仅复制较新内容时用目标状态构造远端条件读。
  if (copy_if_newer) {
    /* need to get mtime for destination */
    ret = get_obj_state(rctx.dpp, &dest_obj_ctx, dest_bucket_info, stat_dest_obj, &dest_state, &manifest, stat_follow_olh, rctx.y);
    if (ret < 0)
      goto set_err_state;

    // 纯逻辑头的时间不能挡住本地仍然缺失的空版本。
    if (!real_clock::is_zero(dest_state->mtime) &&
        !is_missing_null_version(src_obj, dest_state, manifest)) {
      dest_mtime_weight.init(dest_state);
      pmod = &dest_mtime_weight.mtime;
    }
  }

  static constexpr bool prepend_meta = true;
  static constexpr bool get_op = true;
  static constexpr bool rgwx_stat = false;
  static constexpr bool sync_manifest = true;
  static constexpr bool skip_decrypt = true;
  static constexpr bool sync_cloudtiered = true;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    // 请求携带源元数据并跳过解密，接收回调负责拆分前置区。
    ret = conn->get_obj(rctx.dpp, user_id, perm_check_uid, info, src_obj, pmod, unmod_ptr,
                        dest_mtime_weight.zone_short_id, dest_mtime_weight.pg_ver, prepend_meta, get_op, rgwx_stat,
                        sync_manifest, skip_decrypt, &dst_zone_trace,
                        sync_cloudtiered, true,
                        &cb, &in_stream_req);
    if (ret < 0) {
      goto set_err_state;
    }

    // 等响应完成后核对远端报告的长度和修改时间。
    ret = conn->complete_request(rctx.dpp, in_stream_req, &etag, &set_mtime,
                                 &accounted_size, nullptr, nullptr, rctx.y);
    if (ret < 0) {
      // 仅对远端内部错误进行有界重试。
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(rctx.dpp, 20) << __func__ << "(): failed to fetch " << fetched_obj
                                << " from remote. retries=" << tries << dendl;
        continue;
      }
      goto set_err_state;
    }
    break;
  }
  // 排空过滤链后再检查长度，尚未在这里发布目标头。
  ret = cb.flush();
  if (ret < 0) {
    goto set_err_state;
  }
  // 正文累计字节与对端报告不一致时拒绝提交残缺对象。
  if (cb.get_data_len() != accounted_size) {
    ret = -EIO;
    ldpp_dout(rctx.dpp, 0) << "ERROR: " << fetched_obj
        << " truncated during fetching, expected " << accounted_size
        << " bytes but received " << cb.get_data_len() << dendl;
    goto set_err_state;
  }

  // 本地实际执行压缩后用新块表替换源布局。
  if (compressor && compressor->is_compressed()) {
    bufferlist tmp;
    RGWCompressionInfo cs_info;
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = accounted_size;
    cs_info.compressor_message = compressor->get_compressor_message();
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    cb.get_attrs()[RGW_ATTR_COMPRESSION] = tmp;
  } else if (auto c = cb.get_attrs().find(RGW_ATTR_COMPRESSION);
             c != cb.get_attrs().end()) {
    // if the object was transferred in its compressed+encrypted form, use its
    // original uncompressed size
    try {
      // 沿用已有压缩数据时从源属性恢复未压缩的计费长度。
      RGWCompressionInfo info;
      auto p = c->second.cbegin();
      decode(info, p);
      accounted_size = info.orig_size;
    } catch (const buffer::error&) {
      ldpp_dout(rctx.dpp, 0) << "ERROR: could not decode compression attr for "
          "replicated " << fetched_obj << dendl;
      // decode error isn't fatal, but we might put the wrong size in the index
    }
  }

  // decode the ACLOwner from RGW_ATTR_ACL for the bucket index
  // 访问策略存在时从中取出目标索引所有者。
  if (auto i = cb.get_attrs().find(RGW_ATTR_ACL); i != cb.get_attrs().end()) {
    ret = decode_policy(rctx.dpp, i->second, &owner);
    if (ret < 0) {
      return ret;
    }
  }

  // 过滤器指定新所有者时重新查用户并重建默认访问策略。
  if (override_owner) {
    RGWUserInfo owner_info;
    if (ctl.user->get_info_by_uid(rctx.dpp, *override_owner, &owner_info, rctx.y) < 0) {
      ldpp_dout(rctx.dpp, 10) << "owner info does not exist" << dendl;
      return -EINVAL;
    }

    owner.id = *override_owner;
    owner.display_name = owner_info.display_name;

    policy.create_default(owner_info.user_id, owner_info.display_name);

    bufferlist bl;
    policy.encode(bl);
    cb.get_attrs()[RGW_ATTR_ACL] = std::move(bl);
  }

  // 在完成头写之前把最终所有者交给原子写入器。
  processor.set_owner(owner);

  // 未指定来源区的复制移除源过期属性，跨区拉取则尝试恢复删除时间。
  if (source_zone.empty()) { /* need to preserve expiration if copy in the same zonegroup */
    cb.get_attrs().erase(RGW_ATTR_DELETE_AT);
  } else {
    map<string, bufferlist>::iterator iter = cb.get_attrs().find(RGW_ATTR_DELETE_AT);
    if (iter != cb.get_attrs().end()) {
      try {
        decode(delete_at, iter->second);
      } catch (buffer::error& err) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: failed to decode delete_at field in intra zone copy" << dendl;
      }
    }
  }

  if (src_mtime) {
    *src_mtime = set_mtime;
  }

  if (petag) {
    const auto iter = cb.get_attrs().find(RGW_ATTR_ETAG);
    if (iter != cb.get_attrs().end()) {
      *petag = iter->second.to_str();
    }
  }

  //erase the append attr
  // 原子重写生成新布局，不能沿用源追加序号。
  cb.get_attrs().erase(RGW_ATTR_APPEND_PART_NUM);

  // 仅复制同步写入副本状态、来源轨迹和本地接收时间。
  if (source_trace_entry) { // replication attrs only if we are replicating
    { // add x-amz-replication-status=REPLICA
      auto& bl = cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_STATUS];
      bl.clear(); // overwrite source's status
      bl.append("REPLICA");
    }
    { // update replication trace
      std::vector<rgw_zone_set_entry> trace;
      if (auto i = cb.get_attrs().find(RGW_ATTR_OBJ_REPLICATION_TRACE);
          i != cb.get_attrs().end()) {
        try {
          decode(trace, i->second);
        } catch (const buffer::error&) {}
      }
      // add the source entry to the end
      // 在已有轨迹后追加本次来源，保留经过的区域。
      trace.push_back(*source_trace_entry);

      bufferlist bl;
      encode(trace, bl);
      cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_TRACE] = std::move(bl);
    }
    {
      // add x-amz-replicated-at
      bufferlist bl;
      ceph::real_time timestamp = real_clock::now();
      encode(timestamp, bl);
      cb.get_attrs()[RGW_ATTR_OBJ_REPLICATION_TIMESTAMP] = std::move(bl);
    }
  } else {
    // remove replication attrs
    // 普通复制清掉源对象的复制历史。
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_STATUS);
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_TRACE);
    cb.get_attrs().erase(RGW_ATTR_OBJ_REPLICATION_TIMESTAMP);
  }

  // 普通复制按请求合并属性，跨区同步直接取处理后的源属性。
  if (source_zone.empty()) {
    set_copy_attrs(cb.get_attrs(), attrs, attrs_mod);
  } else {
    attrs = cb.get_attrs();
  }

  // 根据调用方选项保留标签，并丢弃绑定旧条带的引用信息。
  if (!keep_tags) {
    attrs.erase(RGW_ATTR_TAGS);
  }
  attrs.erase(RGW_ATTR_TAIL_TAG);
  attrs.erase(RGW_ATTR_SHARE_MANIFEST);
  attrs.erase(RGW_ATTR_BLAKE3);

  // 为并发覆盖后的新旧判断读取版本，缺失时以零参与比较。
  if (copy_if_newer) {
    uint64_t pg_ver = 0;
    auto i = attrs.find(RGW_ATTR_PG_VER);
    if (i != attrs.end() && i->second.length() > 0) {
      auto iter = i->second.cbegin();
      try {
        decode(pg_ver, iter);
      } catch (buffer::error& err) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: failed to decode pg ver attribute, ignoring" << dendl;
        /* non critical error */
      }
    }
    set_mtime_weight.init(set_mtime, svc.zone->get_zone_short_id(), pg_ver);
  }

  /* Perform ETag verification is we have computed the object's MD5 sum at our end */
  // 只有接收端算出了摘要才比较，比较前去掉响应中的引号。
  if (const auto& verifier_etag = cb.get_verifier_etag();
      !verifier_etag.empty()) {
    string trimmed_etag = etag;

    /* Remove the leading and trailing double quotes from etag */
    trimmed_etag.erase(std::remove(trimmed_etag.begin(), trimmed_etag.end(),'\"'),
      trimmed_etag.end());

    // 摘要不同则在发布目标头前结束请求。
    if (verifier_etag != trimmed_etag) {
      ret = -EIO;
      ldpp_dout(rctx.dpp, 0) << "ERROR: source and destination objects don't match: " << fetched_obj
        << ". Expected etag:" << trimmed_etag << " Computed etag:" << verifier_etag << dendl;
      goto set_err_state;
    }
  }

#define MAX_COMPLETE_RETRY 100
  // 完成阶段可复用已经接收的数据，重试次数独立于网络请求次数。
  for (i = 0; i < MAX_COMPLETE_RETRY; i++) {
    bool canceled = false;
    // 将实际计费长度和源时间交给写入器，同时接收竞争取消标志。
    ret = processor.complete(accounted_size, etag, mtime, set_mtime,
                             attrs, rgw::cksum::no_cksum, delete_at, dest_if_match, dest_if_nomatch,
			     nullptr, zones_trace, &canceled, rctx,
			     rgw::sal::FLAG_LOG_OP);
    if (ret < 0) {
      goto set_err_state;
    }

    // 完成返回零仍可能输掉并发写，仅复制较新内容时需要重新取得目标状态。
    if (copy_if_newer && canceled) {
      ldpp_dout(rctx.dpp, 20) << "raced with another write of obj: " << fetched_obj << dendl;
      // 先让旧快照失效，防止重试一直基于同一份过时信息。
      dest_obj_ctx.invalidate(dest_obj); /* object was overwritten */
      ret = get_obj_state(rctx.dpp, &dest_obj_ctx, dest_bucket_info, stat_dest_obj, &dest_state, &manifest, stat_follow_olh, rctx.y);
      if (ret < 0) {
        ldpp_dout(rctx.dpp, 0) << "ERROR: " << __func__ << ": get_err_state() returned ret=" << ret
                               << " " <<  fetched_obj << dendl;
        goto set_err_state;
      }
      dest_mtime_weight.init(dest_state);
      dest_mtime_weight.high_precision = high_precision_time;
      // 目标消失、空版本缺失或目标仍旧时才再次提交。
      if (!dest_state->exists ||
          is_missing_null_version(src_obj, dest_state, manifest) ||
          dest_mtime_weight < set_mtime_weight) {
        ldpp_dout(rctx.dpp, 20) << "retrying writing " << fetched_obj
                                << " mtime=" << set_mtime << " dest_state->mtime=" << dest_state->mtime
                                << " dest_state->exists=" << dest_state->exists << dendl;
        continue;
      } else {
        ldpp_dout(rctx.dpp, 20) << "not retrying writing " << fetched_obj
                                 << " mtime=" << set_mtime << " dest_state->mtime=" << dest_state->mtime
                                 << " dest_state->exists=" << dest_state->exists << dendl;
      }
    }
    break;
  }

  // 持续竞争耗尽次数后返回输入输出错误。
  if (i == MAX_COMPLETE_RETRY) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: retried " << fetched_obj
      << " completion too many times, something is wrong!" << dendl;
    ret = -EIO;
    goto set_err_state;
  }

  // 传输量按接收的正文统计，不用解压后的计费长度。
  if (bytes_transferred) {
    *bytes_transferred = cb.get_data_len();
  }
  return 0;
set_err_state:
  // 条件拉取没有新正文也可能需要推进逻辑头代次。
  if (copy_if_newer && ret == -ERR_NOT_MODIFIED) {
    // we may have already fetched during sync of OP_ADD, but were waiting
    // for OP_LINK_OLH to call set_olh() with a real olh_epoch
    if (olh_epoch && *olh_epoch > 0) {
      constexpr bool log_data_change = true;
      // 单独更新版本关联，若失败保留该错误。
      ret = set_olh(rctx.dpp, dest_obj_ctx, dest_bucket_info, dest_obj, false, nullptr,
                    *olh_epoch, real_time(), false, rctx.y, zones_trace, log_data_change);
    } else {
      // we already have the latest copy
      ret = 0;
    }
  }
  return ret;
}


// 把本地读操作接到远端上传流，等待远端响应后才报告结果。
int RGWRados::copy_obj_to_remote_dest(const DoutPrefixProvider *dpp,
                                      RGWObjState *astate,
                                      map<string, bufferlist>& src_attrs,
                                      RGWRados::Object::Read& read_op,
                                      const rgw_user& user_id,
                                      const rgw_obj& dest_obj,
                                      real_time *mtime, optional_yield y)
{
  string etag;

  RGWRESTStreamS3PutObj *out_stream_req;

  auto rest_master_conn = svc.zone->get_master_conn();

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    // 每次重试都重新建立上传请求并声明源对象长度。
    int ret = rest_master_conn->put_obj_async_init(dpp, user_id, dest_obj, src_attrs, &out_stream_req);
    if (ret < 0) {
      return ret;
    }

    out_stream_req->set_send_length(astate->size);

    // 发送失败时请求尚由此处持有，需要主动释放。
    ret = RGWHTTP::send(out_stream_req);
    if (ret < 0) {
      delete out_stream_req;
      return ret;
    }

    // 按含尾字节的区间把源内容交给远端输出回调。
    ret = read_op.iterate(dpp, 0, astate->size - 1, out_stream_req->get_out_cb(), y);
    if (ret < 0) {
      delete out_stream_req;
      return ret;
    }

    // 等远端返回摘要和时间，只有内部错误且次数未尽时重新上传。
    ret = rest_master_conn->complete_request(dpp, out_stream_req, etag, mtime, y);
    if (ret < 0) {
      if (ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to put_obj_async_init. retries=" << tries << dendl;
        continue;
      }
      return ret;
    }
    break;
  }

  return 0;
}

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
 * err: stores any errors resulting from the get of the original object
 * Returns: 0 on success, -ERR# otherwise.
 */
// 依据两端区域、物理布局和数据转换需求选择复制路径。
int RGWRados::copy_obj(RGWObjectCtx& src_obj_ctx,
	       RGWObjectCtx& dest_obj_ctx,
               const ACLOwner& owner,
               const rgw_user& remote_user,
               req_info *info,
               const rgw_zone_id& source_zone,
               const rgw_obj& dest_obj,
               const rgw_obj& src_obj,
               RGWBucketInfo& dest_bucket_info,
               RGWBucketInfo& src_bucket_info,
               const rgw_placement_rule& dest_placement,
               real_time *src_mtime,
               real_time *mtime,
               const real_time *mod_ptr,
               const real_time *unmod_ptr,
               bool high_precision_time,
               const char *if_match,
               const char *if_nomatch,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               AttrsMod attrs_mod,
               bool copy_if_newer,
               rgw::sal::Attrs& attrs,
               RGWObjCategory category,
               uint64_t olh_epoch,
	       real_time delete_at,
               string *version_id,
               string *ptag,
               string *petag,
               void (*progress_cb)(off_t, void *),
               void *progress_data,
               rgw::sal::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               jspan_context& trace,
               int copy_self_attempt)
{
  // a copy onto itself that loses its guard runs again with these
  // 保留请求原始属性，自复制发生竞争时不能复用已合并的旧属性。
  const rgw::sal::Attrs request_attrs = attrs;
  int ret;
  uint64_t obj_size;
  rgw_obj shadow_obj = dest_obj;
  string shadow_oid;

  bool remote_src;
  bool remote_dest;

  bool stat_follow_olh = false;
  rgw_obj stat_dest_obj = dest_obj;

  append_rand_alpha(cct, dest_obj.get_oid(), shadow_oid, 32);
  shadow_obj.init_ns(dest_obj.bucket, shadow_oid, shadow_ns);

  auto& zonegroup = svc.zone->get_zonegroup();

  // 两端相对本区域组分别判断，本路径不承担远端之间的直接复制。
  remote_dest = !zonegroup.equals(dest_bucket_info.zonegroup);
  remote_src = !zonegroup.equals(src_bucket_info.zonegroup);

  if (remote_src && remote_dest) {
    ldpp_dout(dpp, 0) << "ERROR: can't copy object when both src and dest buckets are remote" << dendl;
    return -EINVAL;
  }

  // XXX: destination conditionals are not forwarded to a remote zonegroup yet
  // 远端目标无法在这里落实目标写条件，明确返回不支持。
  if (remote_dest && (dest_if_match || dest_if_nomatch)) {
    ldpp_dout(dpp, 10) << "destination If-Match/If-None-Match not supported when the dest bucket is remote" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }

  ldpp_dout(dpp, 5) << "Copy object " << src_obj.bucket << ":" << src_obj.get_oid() << " => " << dest_obj.bucket << ":" << dest_obj.get_oid() << dendl;

  // 源在远端或指定了来源区时交给远端拉取流程。
  if (remote_src || !source_zone.empty()) {
    RGWCopyObj *op = static_cast<RGWCopyObj *>(progress_data);
    auto& progress_tracker = op->get_progress_tracker();

    int ret = 0;
    // 协程执行网络与目标写入，调用线程继续消费进度通知。
    boost::asio::spawn(driver->get_io_context(),
      [&](boost::asio::yield_context yield) {
        const req_context rctx{dpp, yield, nullptr};
        const rgw_owner remote_user_owner(remote_user);
        ret = fetch_remote_obj(dest_obj_ctx, &remote_user_owner, &remote_user, info, source_zone,
                   dest_obj, src_obj, dest_bucket_info, &src_bucket_info,
                   dest_placement, src_mtime, mtime, mod_ptr,
                   unmod_ptr, high_precision_time,
                   if_match, if_nomatch, dest_if_match, dest_if_nomatch,
                   attrs_mod, copy_if_newer, attrs, category,
                   olh_epoch, delete_at, ptag, petag, progress_cb, progress_data, rctx,
                   nullptr /* filter */, stat_follow_olh, stat_dest_obj, std::nullopt);

        // 保存结果后再通知进度等待者结束。
        progress_tracker.done = true;
        progress_tracker.cv.notify_one();
      }, [] (std::exception_ptr eptr) {
        if (eptr) std::rethrow_exception(eptr);
      });

    // 处理进度直至协程发出完成通知，再向上返回复制结果。
    op->progress_cb_handler();

    return ret;
  }

  map<string, bufferlist> src_attrs;
  RGWRados::Object src_op_target(this, src_bucket_info, src_obj_ctx, src_obj);
  RGWRados::Object::Read read_op(&src_op_target);

  // 将源时间和摘要约束放到读操作，目标条件稍后由写操作检查。
  read_op.conds.mod_ptr = mod_ptr;
  read_op.conds.unmod_ptr = unmod_ptr;
  read_op.conds.high_precision_time = high_precision_time;
  read_op.conds.if_match = if_match;
  read_op.conds.if_nomatch = if_nomatch;
  read_op.params.attrs = &src_attrs;
  read_op.params.lastmod = src_mtime;
  read_op.params.obj_size = &obj_size;

  // 先验证源可读并取得长度、属性和时间。
  ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  // 目标采用请求的访问策略，不继承源的删除计划。
  src_attrs[RGW_ATTR_ACL] = attrs[RGW_ATTR_ACL];
  src_attrs.erase(RGW_ATTR_DELETE_AT);

  // 清掉源保留策略和法律保留，只补入请求显式指定的值。
  src_attrs.erase(RGW_ATTR_OBJECT_RETENTION);
  src_attrs.erase(RGW_ATTR_OBJECT_LEGAL_HOLD);
  map<string, bufferlist>::iterator rt = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  if (rt != attrs.end())
    src_attrs[RGW_ATTR_OBJECT_RETENTION] = rt->second;
  map<string, bufferlist>::iterator lh = attrs.find(RGW_ATTR_OBJECT_LEGAL_HOLD);
  if (lh != attrs.end())
    src_attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = lh->second;

  // 未启用目标版本控制时去掉源逻辑头属性。
  if (!dest_bucket_info.versioning_enabled()) {
    src_attrs.erase(RGW_ATTR_OLH_ID_TAG);
    src_attrs.erase(RGW_ATTR_OLH_INFO);
    src_attrs.erase(RGW_ATTR_OLH_VER);
  }

  // 目标放置重新决定存储类别，源分层和临时恢复状态不随之迁移。
  src_attrs.erase(RGW_ATTR_STORAGE_CLASS);

  // the copy was never transitioned or restored
  src_attrs.erase(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
  src_attrs.erase(RGW_ATTR_TRANSITION_TIME);
  src_attrs.erase(RGW_ATTR_RESTORE_STATUS);
  src_attrs.erase(RGW_ATTR_RESTORE_TYPE);
  src_attrs.erase(RGW_ATTR_RESTORE_TIME);
  src_attrs.erase(RGW_ATTR_RESTORE_EXPIRY_DATE);
  src_attrs.erase(RGW_ATTR_RESTORE_VERSIONED_EPOCH);

  // 普通副本不继承源端同步轨迹。
  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_TRACE);
  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_TIMESTAMP);
  src_attrs.erase(RGW_ATTR_OBJ_REPLICATION_STATUS);

  /**
   * Drop encryption key-related attributes — they will be regenerated by
   * copy_obj_data() if encryption is requested.
   *
   * CRYPT_ORIGINAL_SIZE and CRYPT_PARTS are intentionally preserved here.
   * In the zero-copy path (!copy_data), the object's raw bytes are not
   * rewritten, so the encryption state (ciphertext layout, sizes) is
   * unchanged and these size attributes remain valid. In the copy_data
   * path, they are erased separately once the data is rewritten as a
   * single stream.
   *
   * CRYPT_PART_NUMS must be erased because copy writes data as a single
   * stream (part 0), so stale part numbers from a multipart source would
   * cause wrong key derivation.
   */
  // 清除与源加密上下文绑定的属性，防止错误套用到新数据。
  src_attrs.erase(RGW_ATTR_CRYPT_KEYSEL);
  src_attrs.erase(RGW_ATTR_CRYPT_CONTEXT);
  src_attrs.erase(RGW_ATTR_CRYPT_MODE);
  src_attrs.erase(RGW_ATTR_CRYPT_KEYID);
  src_attrs.erase(RGW_ATTR_CRYPT_KEYMD5);
  src_attrs.erase(RGW_ATTR_CRYPT_DATAKEY);
  src_attrs.erase(RGW_ATTR_CRYPT_SALT);
  src_attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);

  // 合并请求属性后移除旧写标识和来源版本信息。
  set_copy_attrs(src_attrs, attrs, attrs_mod);
  attrs.erase(RGW_ATTR_ID_TAG);
  attrs.erase(RGW_ATTR_PG_VER);
  attrs.erase(RGW_ATTR_SOURCE_ZONE);
  map<string, bufferlist>::iterator cmp = src_attrs.find(RGW_ATTR_COMPRESSION);
  // 保留源压缩信息供后面判断数据布局和计费长度。
  if (cmp != src_attrs.end())
    attrs[RGW_ATTR_COMPRESSION] = cmp->second;

  RGWObjManifest manifest;
  RGWObjState *astate = NULL;
  RGWObjManifest *amanifest = nullptr;

  constexpr bool follow_olh = true;
  // 跟随源逻辑头，取得实际版本的清单及尾部引用身份。
  ret = get_obj_state(dpp, &src_obj_ctx, src_bucket_info, src_obj,
                      &astate, &amanifest, follow_olh, y);
  if (ret < 0) {
    return ret;
  }

  vector<rgw_raw_obj> ref_objs;

  // 远端目标通过上传流复制，不能直接引用本区条带。
  if (remote_dest) {
    /* dest is in a different zonegroup, copy it there */
    return copy_obj_to_remote_dest(dpp, astate, attrs, read_op, remote_user, dest_obj, mtime, y);
  }
  uint64_t max_chunk_size;

  // 目标池的块长上限决定首块能否按原布局保留。
  ret = get_max_chunk_size(dest_bucket_info.placement_rule, dest_obj, &max_chunk_size, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get max_chunk_size() for bucket " << dest_obj.bucket << dendl;
    return ret;
  }

  rgw_pool src_pool;
  rgw_pool dest_pool;

  const rgw_placement_rule *src_rule{nullptr};

  // 优先使用源清单的尾部规则，旧清单缺失时回退到桶规则。
  if (amanifest) {
    src_rule = &amanifest->get_tail_placement().placement_rule;
    ldpp_dout(dpp, 20) << __func__ << "(): manifest src_rule=" << src_rule->to_str() << dendl;
  }

  if (!src_rule || src_rule->empty()) {
    src_rule = &src_bucket_info.placement_rule;
  }

  // 分别解析两端数据池，任一解析失败都无法判断能否共享。
  if (!get_obj_data_pool(*src_rule, src_obj, &src_pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to locate data pool for " << src_obj << dendl;
    return -EIO;
  }

  if (!get_obj_data_pool(dest_placement, dest_obj, &dest_pool)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to locate data pool for " << dest_obj << dendl;
    return -EIO;
  }

  ldpp_dout(dpp, 20) << __func__ << "(): src_rule=" << src_rule->to_str() << " src_pool=" << src_pool
                             << " dest_rule=" << dest_placement.to_str() << " dest_pool=" << dest_pool << dendl;

  // 缺清单、云分层或放置不兼容时必须复制正文。
  bool copy_data = (!amanifest) ||
    // a temporarily restored object keeps the cloud tier in its manifest
    amanifest->is_tier_type_s3() ||
    (*src_rule != dest_placement) ||
    (src_pool != dest_pool);

  bool copy_first = false;
  if (amanifest) {
    // 没有独立尾条带就没有可共享的内容。
    if (!amanifest->has_tail()) {
      copy_data = true;
    } else {
      uint64_t head_size = amanifest->get_head_size();

      if (head_size > 0) {
        // 头超过目标块长时整体重新分块，否则只复制首块。
        if (head_size > max_chunk_size) {
          copy_data = true;
        } else {
          copy_first = true;
        }
      }
    }
  }

  // 需要转换数据的过滤链必须实际读取正文。
  if (dp_factory && dp_factory->need_copy_data()) {
    copy_data = true;
  }

  // no tail tag means no owner, and an appendable copy would append under the source's prefix
  // 跨对象共享还要求有效尾标签，追加对象不走此优化。
  if (dest_obj != src_obj && (!astate->tail_tag.length() ||
                              astate->attrset.count(RGW_ATTR_APPEND_PART_NUM))) {
    copy_data = true;
  }

  if (petag) {
    const auto iter = attrs.find(RGW_ATTR_ETAG);
    if (iter != attrs.end()) {
      *petag = iter->second.to_str();
    }
  }

  if (copy_data) { /* refcounting tail wouldn't work here, just copy the data */
    // 重写正文前去掉旧引用、清单共享和分段布局属性。
    attrs.erase(RGW_ATTR_TAIL_TAG);
    attrs.erase(RGW_ATTR_SHARE_MANIFEST);
    attrs.erase(RGW_ATTR_BLAKE3);
    // Data is rewritten as a single stream; drop stale multipart boundaries
    attrs.erase(RGW_ATTR_CRYPT_PARTS);
    attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);
    attrs.erase(RGW_ATTR_CRYPT_PREFETCH_ALIGN);
    // 将最后一个字节下标和源计费长度分别传给数据复制路径。
    return copy_obj_data(dest_obj_ctx, owner, dest_bucket_info, dest_placement, read_op, obj_size - 1, dest_obj,
                         mtime, real_time(), attrs, olh_epoch, delete_at, petag,
                         dest_if_match, dest_if_nomatch, dp_factory, dpp, y,
                         astate->accounted_size);
  }

  /* This has been in for 2 years, so we can safely assume amanifest is not NULL */
  RGWObjManifest::obj_iterator miter = amanifest->obj_begin(dpp);

  // 首块由新头独占，跳过它再为后续条带增加引用。
  if (copy_first) { // we need to copy first chunk, not increase refcount
    ++miter;
  }

  bufferlist first_chunk;

  const bool copy_itself = (dest_obj == src_obj);
  RGWObjManifest *pmanifest; 
  ldpp_dout(dpp, 20) << "dest_obj=" << dest_obj << " src_obj=" << src_obj << " copy_itself=" << (int)copy_itself << dendl;

  RGWRados::Object dest_op_target(this, dest_bucket_info, dest_obj_ctx, dest_obj);
  RGWRados::Object::Write write_op(&dest_op_target);

  string tag;

  if (ptag) {
    tag = *ptag;
  }

  // 没有请求标签时分配本次引用和写入共同使用的随机标签。
  if (tag.empty()) {
    append_rand_alpha(cct, tag, tag, 32);
  }

  const req_context rctx{dpp, y, nullptr};
  std::unique_ptr<rgw::Aio> aio;
  rgw::AioResultList all_results;
  // 自复制沿用原尾，只有不同对象才新增引用。
  if (!copy_itself) {
    aio = rgw::make_throttle(cct->_conf->rgw_max_copy_obj_concurrent_io, y);
    attrs.erase(RGW_ATTR_TAIL_TAG);
    attrs.erase(RGW_ATTR_SHARE_MANIFEST);
    attrs.erase(RGW_ATTR_BLAKE3);
    // 复制清单后补全旧尾所在桶，避免目标按自身桶名寻址。
    manifest = *amanifest;
    const rgw_bucket_placement& tail_placement = manifest.get_tail_placement();
    if (tail_placement.bucket.name.empty()) {
      manifest.set_tail_placement(tail_placement.placement_rule, src_obj.bucket);
    }
    string ref_tag;
    const string src_tag = astate->tail_tag.to_str();
    // 逐条带用同一新标签增加引用，并携带源引用身份。
    for (; miter != amanifest->obj_end(dpp); ++miter) {
      ObjectWriteOperation op;
      ref_tag = tag + '\0';
      cls_refcount_get(op, ref_tag, true, src_tag);

      rgw_rados_ref obj;
      ret = rgw_get_rados_ref(dpp, driver->getRados()->get_rados_handle(),
			      miter.get_location().get_raw_obj(this),
			      &obj);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "failed to open rados context for " << obj << dendl;
        goto done_ret;
      }

      static constexpr uint64_t cost = 1; // 1 throttle unit per request
      static constexpr uint64_t id = 0; // ids unused
      // 每次提交占一个并发额度，返回列表可能包含较早完成的请求。
      rgw::AioResultList completed =
	aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), y),
		 cost, id);
      ret = rgw::check_for_errors(completed);
      // 保存全部完成结果，后续失败时只撤销已成功增加的引用。
      all_results.splice(all_results.end(), completed);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to copy obj=" << obj << ", the error code = " << ret << dendl;
        goto done_ret;
      }
    }

    // 排空余下的在途请求，全部成功后才让新头引用这些条带。
    rgw::AioResultList completed = aio->drain();
    ret = rgw::check_for_errors(completed);
    all_results.splice(all_results.end(), completed);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to drain ios, the error code = " << ret <<dendl;
      goto done_ret;
    }

    pmanifest = &manifest;
  } else {
    pmanifest = amanifest;
  }

  // 有内联数据时读取首块，否则把清单头长设为零。
  if (copy_first) {
    ret = read_op.read(0, max_chunk_size, first_chunk, y, dpp);
    if (ret < 0) {
      goto done_ret;
    }

    pmanifest->set_head(dest_bucket_info.placement_rule, dest_obj, first_chunk.length());
  } else {
    pmanifest->set_head(dest_bucket_info.placement_rule, dest_obj, 0);
  }

  // 新头同时携带首块和指向共享尾部的清单。
  write_op.meta.data = &first_chunk;
  write_op.meta.manifest = pmanifest;
  write_op.meta.ptag = &tag;
  write_op.meta.owner = owner;
  write_op.meta.bucket_owner = dest_bucket_info.owner;
  write_op.meta.mtime = mtime;
  write_op.meta.flags = PUT_OBJ_CREATE;
  write_op.meta.category = category;
  write_op.meta.olh_epoch = olh_epoch;
  write_op.meta.delete_at = delete_at;
  // 目标条件与源读取条件分别生效。
  write_op.meta.if_match = dest_if_match;
  write_op.meta.if_nomatch = dest_if_nomatch;
  // 自复制既不更换尾标签也不回收仍在使用的尾部。
  write_op.meta.modify_tail = !copy_itself;
  write_op.meta.keep_tail = copy_itself;
  // 有真实标签时防止自复制用旧清单覆盖并发写入。
  if (copy_itself && astate->obj_tag.length() > 0 && !astate->fake_tag) {
    // the head keeps the tail read above, so it must be the head read
    // above. an overwrite since then has sent that tail to GC
    write_op.meta.id_tag_guard = &astate->obj_tag;
  }

  // 完成目标头及索引写入，负返回值转入引用清理。
  ret = write_op.write_meta(obj_size, astate->accounted_size, attrs, rctx, trace);
  if (ret < 0) {
    goto done_ret;
  }
  // 自复制取消即使返回零也需要重新读取最新源版本。
  if (copy_itself && write_op.meta.canceled) {
    // the head changed since the copy read it: a write replaced it, or an
    // attribute update (tagging, ACL) gave it a new ID tag. nothing of
    // this copy was written. answered as success, it would drop the
    // copy's metadata, or with the tag set it read, the update's: copy the
    // object again as it is now
    // 最多再试两次，每次丢弃双方快照并恢复最初的请求属性。
    if (copy_self_attempt < 2) {
      ldpp_dout(dpp, 5) << "copy of " << src_obj << " onto itself lost its guard, retrying" << dendl;
      src_obj_ctx.invalidate(src_obj);
      dest_obj_ctx.invalidate(dest_obj);
      attrs = request_attrs;
      return copy_obj(src_obj_ctx, dest_obj_ctx, owner, remote_user, info, source_zone,
                      dest_obj, src_obj, dest_bucket_info, src_bucket_info, dest_placement,
                      src_mtime, mtime, mod_ptr, unmod_ptr, high_precision_time,
                      if_match, if_nomatch, dest_if_match, dest_if_nomatch,
                      attrs_mod, copy_if_newer, attrs, category,
                      olh_epoch, delete_at, version_id, ptag, petag, progress_cb,
                      progress_data, dp_factory, dpp, y, trace, copy_self_attempt + 1);
    }
    return -ERR_INTERNAL_ERROR;
  }

  return 0;

done_ret:
  // 跨对象复制失败时需要撤销此前为新对象增加的引用。
  if (!copy_itself) {

    /* wait all pending op done */
    // 先等全部在途操作返回，避免漏掉错误发生后才完成的加引用操作。
    rgw::AioResultList completed = aio->drain();
    all_results.splice(all_results.end(), completed);

    /* rollback reference */
    string ref_tag = tag + '\0';
    int ret2 = 0;
    for (auto& r : all_results) {
      // 失败项没有成功增加引用，不对其执行对称释放。
      if (r.result < 0) {
        continue; // skip errors
      }
      rgw_rados_ref obj;
      ret2 = rgw_get_rados_ref(dpp, get_rados_handle(), r.obj, &obj);
      if (ret2 < 0) {
        continue;
      }
      // 即使池已满也尝试释放引用。
      obj.ioctx.set_pool_full_try();  // allow deletion at pool quota limit

      ObjectWriteOperation op;
      // 使用加引用时相同的标签，避免减掉其他对象的引用。
      cls_refcount_put(op, ref_tag, true);

      static constexpr uint64_t cost = 1; // 1 throttle unit per request
      static constexpr uint64_t id = 0; // ids unused
      rgw::AioResultList completed =
	aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), y),
		 cost, id);
      ret2 = rgw::check_for_errors(completed);
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: cleanup after error failed to drop reference on obj=" << r.obj << dendl;
      }
    }
    // 等待释放请求结束，清理错误不替换最初的复制错误。
    completed = aio->drain();
    ret2 = rgw::check_for_errors(completed);
    if (ret2 < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to drain rollback ios, the error code = " << ret2 <<dendl;
    }
  }
  return ret;
}


// 通过原子写入器完整重写正文，允许在读写之间插入数据转换。
int RGWRados::copy_obj_data(RGWObjectCtx& obj_ctx,
               const ACLOwner& owner,
               RGWBucketInfo& dest_bucket_info,
               const rgw_placement_rule& dest_placement,
	       RGWRados::Object::Read& read_op, off_t end,
               const rgw_obj& dest_obj,
	       real_time *mtime,
	       real_time set_mtime,
               rgw::sal::Attrs& attrs,
               uint64_t olh_epoch,
	       real_time delete_at,
               string *petag,
               const char *dest_if_match,
               const char *dest_if_nomatch,
               rgw::sal::DataProcessorFactory *dp_factory,
               const DoutPrefixProvider *dpp,
               optional_yield y,
               uint64_t src_accounted_size,
               bool log_op,
               bool *pcanceled,
               bool apply_default_retention)
{
  string tag;
  append_rand_alpha(cct, tag, tag, 32);

  auto aio = rgw::make_throttle(cct->_conf->rgw_put_obj_min_window_size, y);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};
  // 将目标放置、版本代次和保留策略传入新的原子写操作。
  AtomicObjectProcessor aoproc(aio.get(), this, dest_bucket_info,
                               &dest_placement, owner,
                               obj_ctx, dest_obj, olh_epoch, tag,
                               apply_default_retention, dpp, y, no_trace);

  DataProcessorFilter aoproc_filter(&aoproc);
  RGWGetObj_Filter *filter = &aoproc_filter;
  // 有工厂时先接好目标写入器，再取得读端过滤入口。
  if (dp_factory) {
    int ret = dp_factory->set_writer(&aoproc, attrs, dpp, y);
    if (ret < 0) {
      return ret;
    }

    filter = dp_factory->get_filter();
  }

  // 目标准备失败就不开始读取源内容。
  int ret = aoproc.prepare(y);
  if (ret < 0)
    return ret;

  off_t ofs = 0;

  // 将闭区间内的数据依序送入目标过滤链。
  ret = read_op.iterate(dpp, ofs, end, filter, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read object data ret=" << ret << dendl;
    return ret;
  }

  // set ofs to the total bytes read
  // `end` is always the last byte offset, so add 1
  // 末字节下标加一才是从零开始复制的总字节数。
  ofs = end + 1;

  // flush
  // 先排出过滤器中剩余的数据，才能确定最终属性。
  ret = filter->flush();
  if (ret < 0) {
    return ret;
  }

  if (dp_factory) {
    // 将实际数据转换产生的属性写回目标集合。
    dp_factory->finalize_attrs(attrs);
  }

  string etag;
  auto iter = attrs.find(RGW_ATTR_ETAG);
  if (iter != attrs.end()) {
    bufferlist& bl = iter->second;
    etag = bl.to_str();
    if (petag) {
      *petag = etag;
    }
  }

  uint64_t accounted_size;
  {
    bool compressed{false};
    RGWCompressionInfo cs_info;
    // 压缩信息损坏时无法可靠确定计费长度。
    ret = rgw_compression_info_from_attrset(attrs, compressed, cs_info);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to read compression info" << dendl;
      return ret;
    }
    // The bucket index accounted_size must be the object's logical (uncompressed)
    // size. When the destination is compressed we take it from the compression info.
    // Otherwise `ofs` is the number of RAW bytes read from the source: but if the source
    // itself is compressed, the ofs is the *compressed* size, not the logical
    // size. So, prefer the source's known logical size.
    // 压缩对象按原长计费，其余优先用源计费值，缺失才用复制长度。
    accounted_size = compressed ? cs_info.orig_size
                                : (src_accounted_size ? src_accounted_size : ofs);
  }

  // 允许转换器修正最终应计字节数。
  if (dp_factory) {
    accounted_size = dp_factory->get_accounted_size(accounted_size);
  }

  // for testing: hold the copy after reading the source and before writing
  // the head, to reproduce a race with a concurrent overwrite
  if (cct->_conf->rgw_inject_delay_sec > 0 &&
      std::string_view(cct->_conf->rgw_inject_delay_pattern) == "delay_copy_obj_data_complete") {
    ldpp_dout(dpp, 0) << __func__ << ": injecting delay of " << cct->_conf->rgw_inject_delay_sec
                      << "s for " << dest_obj << dendl;
    const auto delay = ceph::make_timespan(cct->_conf->rgw_inject_delay_sec);
    if (y) {
      auto yield = y.get_yield_context();
      boost::asio::steady_timer timer{yield.get_executor(), delay};
      boost::system::error_code ec;
      timer.async_wait(yield[ec]);
    } else {
      std::this_thread::sleep_for(delay);
    }
  }

  const req_context rctx{dpp, y, nullptr};
  // 将完成结果和取消状态交回上层，日志开关单独传递。
  return aoproc.complete(accounted_size, etag, mtime, set_mtime, attrs,
			    rgw::cksum::no_cksum, delete_at,
                            dest_if_match, dest_if_nomatch, nullptr, nullptr, pcanceled, rctx,
                            log_op ? rgw::sal::FLAG_LOG_OP : 0);
}

// 在重写清单之前保存旧加密对象所依赖的分段长度。
int fixup_manifest_to_parts_len(const DoutPrefixProvider *dpp, rgw::sal::Attrs &src_attrs) {
  auto iter = src_attrs.find(RGW_ATTR_MANIFEST);
  // 没有源清单时无需转换。
  if (iter == src_attrs.end()) {
    return 0;
  }

  bufferlist &manifest_bl { iter->second };

  // if the source object was encrypted, preserve the part lengths from
  // the original object's manifest in RGW_ATTR_CRYPT_PARTS. if the object
  // already replicated and has the RGW_ATTR_CRYPT_PARTS attr, preserve it
  // 只有加密且尚未独立记录分段边界的对象需要补齐属性。
  if (src_attrs.count(RGW_ATTR_CRYPT_MODE) &&
      !src_attrs.count(RGW_ATTR_CRYPT_PARTS)) {
    std::vector<uint64_t> parts_len;
    // 无法解析旧边界时返回错误，避免重写后失去解密依据。
    int r = RGWGetObj_BlockDecrypt::read_manifest_parts(dpp, manifest_bl,
							parts_len);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to read part lengths from the manifest r=" << r << dendl;
      return r;
    }
    // store the encoded part lenghts in RGW_ATTR_CRYPT_PARTS
    bufferlist parts_bl;
    encode(parts_len, parts_bl);
    src_attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
  }

  return 0;
}

/*
 * DataProcessorFactory for lifecycle transitions.
 *
 * Thin subclass of RGWRecompressDPF that supplies a pre-fetched
 * decrypt key and zone compression config. The encrypt key is
 * built fresh at set_writer() time so AEAD modes get a new salt
 * (avoids GCM nonce reuse on re-encrypted plaintext).
 */
// 为存储类别转换提供读端解密、目标压缩和重新加密接口。
class RGWTransitionDPF : public RGWRecompressDPF {
  // 借用当前请求上下文登记实际压缩状态。
  RGWObjectCtx& obj_ctx;
  // 被转换的对象也用于确定目标加密上下文。
  rgw_obj& obj;
  // 保存按目标放置和区域能力选出的压缩方式。
  std::string dest_compression;
  // 指示区域组是否允许加密对象同时使用压缩。
  bool compress_encrypted_enabled;

  /* pre-fetched by transition_obj() and passed to constructor */
  // 预先取得的解密器只转交一次。
  std::unique_ptr<BlockCrypt> prefetched_decrypt;

protected:
  // 将已准备的解密器所有权移入读侧过滤链。
  int get_decrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        const rgw::sal::Attrs& src_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    *crypt = std::move(prefetched_decrypt);
    return 0;
  }

  // 依据目标属性重新建立写侧加密器。
  int get_encrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        rgw::sal::Attrs& dest_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    return rgw_prepare_reencrypt_object(dpp, cct, dest_attrs,
                                        obj.bucket.bucket_id,
                                        obj.key.name, y, crypt);
  }

  // 让重压缩流程使用目标存储类别的配置。
  const std::string& get_dest_compression() override { return dest_compression; }

  // 把区域组的兼容性限制传给过滤链。
  bool supports_compress_encrypted() override {
    return compress_encrypted_enabled;
  }

  // 实际压缩后标记对象，使头写可传递分配提示。
  void mark_compressed() override { obj_ctx.set_compressed(obj); }

public:
  RGWTransitionDPF(CephContext* cct_,
                   uint64_t& obj_size,
                   const rgw::sal::Attrs& src_attrs,
                   RGWObjectCtx& obj_ctx_,
                   rgw_obj& obj_,
                   const std::string& dest_compression_,
                   bool compress_encrypted,
                   std::unique_ptr<BlockCrypt> decrypt)
    : RGWRecompressDPF(cct_, obj_size, src_attrs),
      obj_ctx(obj_ctx_), obj(obj_),
      dest_compression(dest_compression_),
      compress_encrypted_enabled(compress_encrypted),
      prefetched_decrypt(std::move(decrypt))
  {}
};

// 在源版本仍符合生命周期判断时按新放置重写对象。
int RGWRados::transition_obj(RGWObjectCtx& obj_ctx,
                             RGWBucketInfo& bucket_info,
                             rgw_obj obj,
                             const rgw_placement_rule& placement_rule,
                             const real_time& mtime,
                             uint64_t olh_epoch,
                             const DoutPrefixProvider *dpp,
                             optional_yield y,
                             bool log_op)
{
  rgw::sal::Attrs attrs;
  real_time read_mtime;
  uint64_t obj_size;

  // 读取前登记原子访问，防止迁移用旧快照覆盖新写入。
  obj_ctx.set_atomic(obj, true);
  RGWRados::Object op_target(this, bucket_info, obj_ctx, obj);
  RGWRados::Object::Read read_op(&op_target);

  read_op.params.attrs = &attrs;
  read_op.params.lastmod = &read_mtime;
  read_op.params.obj_size = &obj_size;

  // 同一次准备取得源属性、长度和用于复核的修改时间。
  int ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  // 布局即将改变，先补出源加密分段信息。
  ret = fixup_manifest_to_parts_len(dpp, attrs);
  if (ret < 0) {
    return ret;
  }

  // 发现扫描之后对象已改变就取消此次迁移。
  if (read_mtime != mtime) {
    /* raced */
    ldpp_dout(dpp, 0) << __func__ << " ERROR: failed to transition obj(" << obj.key << ") read_mtime = " << read_mtime << " doesn't match mtime = " << mtime << dendl;
    return -ECANCELED;
  }

  // bi expects empty instance for the entries created when bucket versioning
  // is not enabled or suspended.
  // 空版本的外部名字在物理寻址时还原为空实例号。
  if (obj.key.instance == "null") {
    obj.key.instance.clear();
  }
  // 新布局不能继承旧标签和共享引用。
  attrs.erase(RGW_ATTR_ID_TAG);
  attrs.erase(RGW_ATTR_TAIL_TAG);
  attrs.erase(RGW_ATTR_SHARE_MANIFEST);
  attrs.erase(RGW_ATTR_BLAKE3);

  ACLOwner owner;
  if (auto i = attrs.find(RGW_ATTR_ACL); i != attrs.end()) {
    (void) decode_policy(dpp, i->second, &owner);
  }

  rgw::sal::DataProcessorFactory* dp_factory = nullptr;
  std::optional<RGWTransitionDPF> transition_dpf;

  // 从目标放置选择压缩算法，再解析源数据的当前编码。
  const auto& compression_type =
      svc.zone->get_zone_params().get_compression_type(placement_rule);

  bool src_compressed = false;
  RGWCompressionInfo cs_info;
  ret = rgw_compression_info_from_attrset(attrs, src_compressed, cs_info);
  if (ret < 0)
    return ret;

  /*
   * Determine the effective destination compression. If the source
   * is encrypted and the zonegroup doesn't support compress_encrypted,
   * force "none" to avoid incompatible layouts.
   */
  std::string dest_compression = compression_type;
  bool is_encrypted = attrs.count(RGW_ATTR_CRYPT_MODE);
  // 区域组不支持压缩加密组合时把目标压缩方式降为无压缩。
  if (is_encrypted &&
      !svc.zone->get_zonegroup().supports(
          rgw::zone_features::compress_encrypted)) {
    dest_compression = "none";
  }

  /*
   * Skip when the source already matches the destination config.
   * "random" never matches because the stored codec is concrete
   * (e.g. "zlib") while the config string stays "random".
   */
  // 随机算法不能按名称断定匹配，其余按实际压缩状态比较。
  bool already_matches =
      dest_compression != "random" &&
      ((!src_compressed && dest_compression == "none") ||
       (src_compressed && cs_info.compression_type == dest_compression));

  bool need_recompress = !already_matches;

  /*
   * Retrieve the decryption key when the source is encrypted
   * and compression needs to change. The re-encryption path will
   * fetch the same key again from the backend (after regenerating
   * the GCM salt for AEAD modes) — a second KMS/SSE-S3 round-trip
   * per transitioned object.
   */
  std::unique_ptr<BlockCrypt> decrypt_crypt;

  // 空正文没有需要转换的字节。
  if (obj_size == 0) {
    ldpp_dout(dpp, 20) << __func__ << " " << obj
        << " is empty, skipping recompression" << dendl;
    need_recompress = false;
  }

  // 加密对象需要改变压缩布局时先确认能否取得解密器。
  if (need_recompress && is_encrypted) {
    ret = rgw_prepare_decrypt_object(
        dpp, cct, attrs,
        bucket_info.bucket.bucket_id, obj.key.name,
        y, &decrypt_crypt);
    // 不支持解密时继续判断能否原样复制，其他错误直接上报。
    if (ret == -ENOTSUP) {
      ldpp_dout(dpp, 10) << __func__ << " cannot decrypt "
          << obj << ", copying as-is" << dendl;
    } else if (ret < 0) {
      return ret;
    }

    if (!decrypt_crypt) {
      // 源已压缩且目标不支持这种组合时不能原样迁移。
      if (src_compressed && !svc.zone->get_zonegroup().supports(
              rgw::zone_features::compress_encrypted)) {
        ldpp_dout(dpp, 0) << "ERROR: " << obj
            << " is encrypted+compressed but cannot decrypt;"
            " refusing to copy incompatible layout when"
            " compress_encrypted is disabled" << dendl;
        return -ENOTSUP;
      }
      ldpp_dout(dpp, 10) << __func__ << " " << obj
          << " encrypted but cannot decrypt, copying as-is" << dendl;
      // 无法解密但允许沿用原编码时放弃重压缩。
      need_recompress = false;
    } else {
      ldpp_dout(dpp, 10) << __func__ << " re-encrypting "
          << obj << " for recompression" << dendl;
    }
  }

  bool compress_encrypted = svc.zone->get_zonegroup().supports(
      rgw::zone_features::compress_encrypted);

  // 仅在确需转换时构造过滤器工厂并移交解密器。
  if (need_recompress) {
    transition_dpf.emplace(cct, obj_size, attrs,
                           obj_ctx, obj,
                           dest_compression,
                           compress_encrypted,
                           std::move(decrypt_crypt));
    dp_factory = &*transition_dpf;
  } else if (!is_encrypted) {
    ldpp_dout(dpp, 20) << __func__
        << " compression already matches dest config ("
        << dest_compression << "), skipping" << dendl;
  } else {
    ldpp_dout(dpp, 20) << __func__
        << " encrypted, compression already matches, copying as-is"
        << dendl;
  }

  bool canceled = false;
  // 沿用原修改时间复制到目标放置，避免重新计算默认保留期限。
  ret = copy_obj_data(obj_ctx,
                      owner,
                      bucket_info,
                      placement_rule,
                      read_op,
                      obj_size - 1,
                      obj,
                      nullptr /* pmtime */,
                      mtime,
                      attrs,
                      olh_epoch,
                      real_time(),
                      nullptr /* petag */,
                      nullptr /* dest_if_match */,
                      nullptr /* dest_if_nomatch */,
                      dp_factory,
                      dpp,
                      y,
                      0, /* src_accounted_size: unknown here, keep ofs-based size */
                      log_op,
                      &canceled,
                      false /* apply_default_retention */);
  if (ret < 0) {
    return ret;
  }
  // 写路径可能把竞争折算为成功，迁移仍要把取消反馈给调用者。
  if (canceled) {
    // the object was overwritten or removed while it was transitioning
    return -ECANCELED;
  }

  return 0;
}

// 将云端正文恢复到本地，并区分临时副本和永久迁回的索引语义。
int RGWRados::restore_obj_from_cloud(RGWLCCloudTierCtx& tier_ctx,
                             RGWObjectCtx& obj_ctx,
                             RGWBucketInfo& dest_bucket_info,
                             const rgw_obj& dest_obj,
                             RGWObjTier& tier_config,
                             std::optional<uint64_t> days,
			     bool& in_progress,
			     uint64_t& size,
                             const DoutPrefixProvider *dpp,
                             optional_yield y) {

  //XXX: read below from attrs .. check transition_obj()
  ACLOwner owner;
  rgw::sal::Attrs attrs;
  real_time mtime;
  const req_context rctx{dpp, y, nullptr};
  int ret = 0;
  bufferlist t, t_tier;
  string tag;
  append_rand_alpha(cct, tag, tag, 32);
  auto aio = rgw::make_throttle(cct->_conf->rgw_put_obj_min_window_size, y);
  using namespace rgw::putobj;
  jspan_context no_trace{false, false};

  // bi expects empty instance for the entries created when
  // bucket versioning is not enabled or suspended.
  // 为桶索引另建规范化键，保留原请求中的空版本信息。
  rgw_obj dest_obj_bi = dest_obj;
  if (dest_obj_bi.key.instance == "null") {
    dest_obj_bi.key.instance.clear();
  }

  uint64_t olh_epoch = 0; // read it from attrs fetched from cloud below
  /*
   * Versioned restores still re-link at their original epoch: complete()
   * re-arms it from RGW_ATTR_RESTORE_VERSIONED_EPOCH. The nullopt covers
   * objects with no recorded epoch (null versions, non-versioned), where
   * an engaged 0 would mean "next epoch" and promote over the real latest.
   */
  // 用原子写入器接收恢复数据，不为原对象重新应用默认保留策略。
  rgw::putobj::AtomicObjectProcessor processor(aio.get(), this, dest_bucket_info, nullptr,
                                  owner, obj_ctx, dest_obj_bi, std::nullopt, tag,
                                  false /* apply_default_retention */, dpp, y, no_trace);
 
  void (*progress_cb)(off_t, void *) = NULL;
  void *progress_data = NULL;
  bool cb_processed = false;
  boost::optional<RGWPutObj_Compress> compressor;
  CompressorRef plugin;
  rgw_placement_rule dest_placement(dest_bucket_info.placement_rule, tier_ctx.restore_storage_class);

  // check if the dest placement is still valid
  // 目标存储类别没有有效放置时在请求云端前终止。
  if (!tier_ctx.driver->valid_placement(dest_placement)) {
    ret = -EINVAL;
    ldpp_dout(dpp, 0) << "ERROR: non existent restore storage class:"
	  	      << tier_ctx.restore_storage_class
		      << ". Restore of object(" << dest_obj << ") , failed, ret="
		      << ret << dendl;
    return ret;
  }

  // 接收回调按照恢复目标准备写入器，完成后才标记已经处理。
  RGWRadosPutObj cb(dpp, cct, plugin, compressor, &processor, progress_cb, progress_data,
                    [&](map<string, bufferlist> obj_attrs) {
                      processor.set_tail_placement(dest_placement);

                      ret = processor.prepare(rctx.y);
                      if (ret < 0) {
                        return ret;
                      }
                      cb_processed = true;
                      return 0;
                    }, dest_obj);

  // fetch mtime of the object and other attrs of the object
  // to check for restore_status
  RGWRados::Object op_target(this, dest_bucket_info, obj_ctx, dest_obj);
  RGWRados::Object::Read read_op(&op_target);
  read_op.params.lastmod = &mtime;
  read_op.params.attrs = &attrs;

  // 先读本地占位对象，恢复后仍需保留它的修改时间和属性。
  ret = read_op.prepare(y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "Restoring object(" << dest_obj << ") , read_op failed ret=" << ret << dendl;
    return ret;
  }

  // For Permanent restore, `log_op` depends on flag set on the bucket->get_info().flags
  bool log_op = (dest_bucket_info.flags & rgw::sal::FLAG_LOG_OP);

  uint64_t accounted_size = 0;
  string etag;
  real_time set_mtime;
  std::map<std::string, std::string> headers;
  ldpp_dout(dpp, 20) << "Fetching from cloud, object:" << dest_obj << dendl;
  // 归档层可能只接受恢复任务，普通云存储则直接下载正文。
  if (tier_config.tier_placement.tier_type == "cloud-s3-glacier") {
    ldpp_dout(dpp, 20) << "Restoring  object:" << dest_obj << " from the cloud" << dendl;
    RGWZoneGroupTierS3Glacier& glacier_params = tier_config.tier_placement.s3_glacier;
    ret = rgw_cloud_tier_restore_object(tier_ctx, headers,
                                &set_mtime, etag, accounted_size,
                                attrs, days, glacier_params, in_progress, &cb);
  } else {
    ldpp_dout(dpp, 20) << "Fetching  object:" << dest_obj << "from the cloud" <<  dendl;
    // 直接下载遇到瞬时错误时通过重试封装重新请求。
    ret = retry_on_transient_error(tier_ctx.y, dpp, cct, __func__, [&]() {
      return rgw_cloud_tier_get_object(tier_ctx, false, headers,
                                       &set_mtime, etag, accounted_size,
                                       attrs, &cb);
    });
    in_progress = false;
  }

  if (ret < 0) { 
    ldpp_dout(dpp, 20) << "Fetching from cloud failed, object:" << dest_obj << dendl;
    return ret; 
  }

  // 远端仍在恢复时只返回进度，不能提交尚未接收的本地对象。
  if (in_progress) {
    ldpp_dout(tier_ctx.dpp, 20) << "Restoring object:" << dest_obj << " still in progress; returning " << dendl;
    return ret;
  }

  // 远端已完成却没有初始化写入器时拒绝继续。
  if (!cb_processed) { 
    ldpp_dout(dpp, 20) << "Callback not processed, object:" << dest_obj << dendl;
    return -EIO; 
  }

  // 排空接收缓冲，把末尾不足一块的数据送到写入器。
  ret = cb.flush();
  if (ret < 0) {
    return ret;
  }
  //set same old mtime as that of transition time
  set_mtime = mtime;
  // 按纯正文字节检查传输完整性。
  if (cb.get_data_len() != accounted_size) {
    ret = -EIO;
    ldpp_dout(dpp, -1) << "ERROR: object truncated during fetching, expected "
        << accounted_size << " bytes but received " << cb.get_data_len() << dendl;
    return ret;
  }

  {
    // 从云端自定义属性还原版本代次，解析后移除传输用字段。
    if (!olh_epoch) {
      const auto aiter = attrs.find("x-amz-meta-rgwx-versioned-epoch");
      if (aiter != std::end(attrs)) {
        std::optional<uint64_t> olh_ep = ceph::parse<uint64_t>(rgw_bl_str(aiter->second));
        if (olh_ep) {
          olh_epoch = *olh_ep;
   	  // update in tier_ctx too
	  tier_ctx.o.versioned_epoch = *olh_ep;
        }
        attrs.erase(aiter);
      }
    }
    // 只有有效代次才编码为本地恢复属性。
    if (olh_epoch) { // needed for only versioned objects
      bufferlist bl;
      encode(olh_epoch, bl);
      attrs[RGW_ATTR_RESTORE_VERSIONED_EPOCH] = std::move(bl);
    }
  }
  // 新的本地条带使用独立尾标签。
  attrs.erase(RGW_ATTR_TAIL_TAG);

  {
    bufferlist bl;
    // 将恢复完成状态写入对象属性，供索引提取。
    encode(rgw::sal::RGWRestoreStatus::CloudRestored, bl);
    attrs[RGW_ATTR_RESTORE_STATUS] = std::move(bl);
  }

  ceph::real_time restore_time = real_clock::now();
  {
    bufferlist bl;
    encode(restore_time, bl);
    // 恢复时间也用作内部变更时间，外部修改时间仍保留原值。
    attrs[RGW_ATTR_RESTORE_TIME] = attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(bl);
  }

  real_time delete_at = real_time();
  // 指定保留天数表示临时恢复，需要登记本地副本的到期时间。
  if (days) { //temp copy; do not change mtime and set expiry date
    ceph::real_time expiration_date ;
    (void)restore->get_expiration_date(dpp, days.value(), expiration_date);

    delete_at = expiration_date;

    ldpp_dout(dpp, 5) << "Setting Restore expiration time to: " << expiration_date << " , restore_time: " << restore_time << ", restore_interval: " << cct->_conf->rgw_restore_debug_interval  << dendl;
    {
      bufferlist bl;
      encode(expiration_date, bl);
      attrs[RGW_ATTR_RESTORE_EXPIRY_DATE] = std::move(bl);
      // 恢复到期字段和自动删除字段使用同一时刻。
      attrs[RGW_ATTR_DELETE_AT] = attrs[RGW_ATTR_RESTORE_EXPIRY_DATE];
    }
    {
      bufferlist bl;
      bl.clear();
      using ceph::encode;
      encode(rgw::sal::RGWRestoreType::Temporary, bl);
      attrs[RGW_ATTR_RESTORE_TYPE] = std::move(bl);
      ldpp_dout(dpp, 20) << "Temporary restore, object:" << dest_obj << dendl;
    }
    {
      // 记录原云端类别，让临时副本在列表中保留原始类别。
      string sc = tier_ctx.storage_class;
      bufferlist bl;
      bl.append(sc.c_str(), sc.size());
      attrs[RGW_ATTR_CLOUDTIER_STORAGE_CLASS] = std::move(bl);
      ldpp_dout(dpp, 20) << "Setting RGW_ATTR_CLOUDTIER_STORAGE_CLASS: " << tier_ctx.storage_class << dendl;
    }
    // set tier-config only for temp restored objects, as
    // permanent copies will be treated as regular objects
    {
      // 保留云端配置，过期后仍能识别远端对象。
      t.append(tier_ctx.tier_type);
      encode(tier_config, t_tier);
      attrs[RGW_ATTR_CLOUD_TIER_TYPE] = t;
      attrs[RGW_ATTR_CLOUD_TIER_CONFIG] = t_tier;
    }

    // The temporary cloud restore object should not sync to other site
    // 临时恢复不向其他区域传播这次本地写。
    log_op = false;

  } else { // permanent restore
    {
      bufferlist bl;
      bl.clear();
      using ceph::encode;
      encode(rgw::sal::RGWRestoreType::Permanent, bl);
      attrs[RGW_ATTR_RESTORE_TYPE] = std::move(bl);
      ldpp_dout(dpp, 20) << "Permanent restore, object:" << dest_obj << dendl;
    }
    // bucket->get_info().flags doesn't seem to be having rgw::sal::FLAG_LOG_OP    // set by default. Hence set it explicity
    // XXX: Do we need to check if sync is disabled for bucket.
    // 永久恢复按普通数据变更记录日志。
    log_op = true;
  }

  {
    // 对象属性记录实际本地存储类别。
    string sc = dest_placement.get_storage_class(); //"STANDARD";
    bufferlist bl;
    bl.append(sc.c_str(), sc.size());
    attrs[RGW_ATTR_STORAGE_CLASS] = std::move(bl);
  }

  for (auto& iter: attrs) {
    ldpp_dout(dpp, 30) << "Restore attrs set: " << iter.first << dendl;
  }
  // XXX: handle COMPLETE_RETRY like in fetch_remote_obj
  bool canceled = false;
  rgw_zone_set zone_set{};
  // 完成头和索引写入，传入恢复类型决定的过期时间与日志开关。
  ret = processor.complete(accounted_size, etag, &mtime, set_mtime,
                           attrs, rgw::cksum::no_cksum, delete_at , nullptr, nullptr, nullptr,
                           (rgw_zone_set *)&zone_set, &canceled, rctx, log_op ? rgw::sal::FLAG_LOG_OP : 0);
  if (ret < 0) {
    return ret;
  }

  // 对空版本额外检查当前指向，不能让恢复的历史版本挤掉较新实例。
  if (dest_obj.key.have_null_instance()) {
    /*
     * Keep a sole null version current: promote only when the OLH does
     * not already resolve to a real version, never demoting the latest.
     */
    rgw_obj head = dest_obj;
    head.key.instance.clear();
    RGWObjState* st = nullptr;
    if (get_obj_state(dpp, &obj_ctx, dest_bucket_info, head, &st, nullptr, true, y) >= 0 &&
        (!st->exists || st->obj.key.instance.empty() || st->obj.key.have_null_instance())) {
      // 此处尝试补写逻辑头，没有把该调用的返回值向上传递。
      set_olh(dpp, obj_ctx, dest_bucket_info, dest_obj_bi, false, nullptr,
              olh_epoch, real_time(), false, y, nullptr, log_op);
    }
  }

  /*
   * complete() doesn't write the separate version list entry; refresh it
   * so the listing reflects the restored size. No-op for non-versioned
   * entries.
   */
  // 单独刷新版本列表的大小等元数据，普通完成操作未覆盖这一条目。
  int r = bucket_index_refresh_instance(dpp, dest_bucket_info, dest_obj_bi, y);
  // 旧存储端不支持刷新时容忍列表暂旧，其他错误仍上报。
  if (r == -EOPNOTSUPP) {
    ldpp_dout(dpp, 4) << "WARNING: bucket_refresh_instance not supported by OSD; "
                      << "listing metadata for " << dest_obj << " may be stale" << dendl;
  } else if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to refresh listing entry for " << dest_obj
                      << ": " << r << dendl;
    return r;
  }

  // set size to be used to send bucket notification
  // 将计费长度交给后续桶通知。
  size = accounted_size;
  return 0;
}

// 分页检查本区域组的桶是否仍有用户命名空间中的对象。
int RGWRados::check_bucket_empty(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, optional_yield y)
{
  const auto& zonegroup = svc.site->get_zonegroup();
  // 非本区域组的桶跳过本地检查。
  if (bucket_info.zonegroup != zonegroup.id) {
    // don't check on this zone, the bucket's data belongs to another zonegroup
    return 0;
  }

  constexpr uint NUM_ENTRIES = 1000u;

  rgw_obj_index_key marker;
  string prefix;
  bool is_truncated;

  do {
    std::vector<rgw_bucket_dir_entry> ent_list;
    ent_list.reserve(NUM_ENTRIES);

    // 只需找到一个反例，使用无序列举并包含各个版本。
    int r = cls_bucket_list_unordered(dpp,
                                      bucket_info,
                                      bucket_info.layout.current_index,
                                      RGW_NO_SHARD,
				      marker,
				      prefix,
				      NUM_ENTRIES,
				      true,
				      ent_list,
				      &is_truncated,
				      &marker,
                                      y);
    if (r < 0) {
      return r;
    }

    string ns;
    for (auto const& dirent : ent_list) {
      rgw_obj_key obj;

      // 内部命名空间不计入这里的非空判断。
      if (rgw_obj_key::oid_to_key_in_ns(dirent.key.name, &obj, ns)) {
        return -ENOTEMPTY;
      }
    }
  } while (is_truncated);

  return 0;
}

// 多站点删除先保留带删除标志的桶实例，再通知旧日志的各个分片。
int RGWRados::store_delete_bucket_info_flag(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, optional_yield y, const DoutPrefixProvider *dpp) {
  const rgw_bucket& bucket = bucket_info.bucket;
  static constexpr auto max_retries = 10;
  rgw::bucket_log_layout_generation index_log;
  int shards_num;
  int retries = 0;
  int r = 0;
  do {
    // 修改实例标志前后的日志布局都需要保留，供同步方识别代次边界。
    bucket_info.flags |= BUCKET_DELETED;
    index_log = bucket_info.layout.logs.back();
    shards_num = rgw::num_shards(index_log);
    const auto& log = bucket_info.layout.logs.back();
    // 追加删除代次，先前的日志仍用于定位需要通知的分片。
    bucket_info.layout.logs.push_back({log.gen+1, {rgw::BucketLogType::Deleted}});
    r = ctl.bucket->store_bucket_instance_info(bucket, bucket_info, y, dpp, RGWBucketCtl::BucketInstance::PutParams()
                                                                    .set_exclusive(false)
                                                                    .set_mtime(real_time())
                                                                    .set_attrs(&attrs)
                                                                    .set_orig_info(&bucket_info));
    // 版本冲突时重新加载实例和属性，基于最新布局有限重试。
    if (r == -ECANCELED) {
      //racing write. re-read bucket info
      int ret = get_bucket_instance_info(bucket, bucket_info, nullptr, &attrs, y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 5) << "ERROR: failed to get bucket instance info for bucket=" << bucket.name << " ret=" << ret << dendl;
        r = ret;
        break;
      }
    }

  } while (r == -ECANCELED && ++retries < max_retries);

  // 只有删除状态写入成功后才逐分片登记数据变化。
  if (r == 0) {
    for (int i = 0; i < shards_num; ++i) {
      ldpp_dout(dpp, 10) << "adding to data_log shard_id: " << i << " of gen:" << index_log.gen << dendl;
      int ret = svc.datalog_rados->add_entry(dpp, bucket_info, index_log, i,
                                                  null_yield);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << "WARNING: failed writing data log for bucket="
        << bucket_info.bucket << ", shard_id=" << i << "of generation="
        << index_log.gen << dendl;
        } // datalog error is not fatal
  }
  }

  return r;
}

// 从桶的同步策略提取可能接收数据的目标区域。
int get_zone_ids(const DoutPrefixProvider *dpp,
				        rgw::sal::RadosStore* const driver,
                const rgw_zone_id source_zone,
                const rgw_bucket& bucket,
                std::vector<rgw_zone_id>& zids,
                optional_yield y)
{
  RGWBucketSyncPolicyHandlerRef source_handler;
  int ret = driver->get_sync_policy_handler(dpp, source_zone, bucket, &source_handler, y);
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "failed to get bucket sync policy handler (r=" << ret << ")" << dendl;
    return ret;
  }

  auto all_dests = source_handler->get_all_dests();
  rgw_zone_id last_zid;
  for (auto& diter : all_dests) {
    const auto& zid = diter.first;
    // 同一区域可能对应多个目标桶，只记录一次相邻区域标识。
    if (zid == last_zid) {
      continue;
    }
    last_zid = zid;
    zids.push_back(zid);
  }
  return 0;
}

// 并发查询指定区域，任一区域有条目就报告桶非空。
int list_remote_buckets(const DoutPrefixProvider *dpp,
				               rgw::sal::RadosStore* const driver,
                       const rgw_zone_id source_zone,
                       std::vector<rgw_zone_id> zids,
                       const rgw_bucket& bucket,
                       optional_yield y)
{
  std::vector<bucket_unordered_list_result> peer_status;
  peer_status.resize(zids.size());

  RGWCoroutinesManager crs(driver->ctx(), driver->getRados()->get_cr_registry());
  RGWHTTPManager http(driver->ctx(), crs.get_completion_mgr());
  // 先启动 HTTP 完成处理，再运行跨区查询协程。
  int ret = http.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }

  ret = crs.run(dpp, new RGWStatRemoteBucketCR(dpp, driver, source_zone, bucket, &http, zids, peer_status));
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed to fetch remote bucket stats " << cpp_strerror(ret) << dendl;
    return ret;
  }

  // 全部查询返回后逐区检查结果。
  for (const auto& list_result: peer_status) {
    if (!list_result.entries.empty()) {
      return -ENOTEMPTY;
    }
  }
  return 0;
}

// 根据同步方向和过滤条件选择需要额外验空的远端区域。
int check_remote_bucket_empty(const DoutPrefixProvider* dpp,
                              rgw::sal::RadosStore* const driver,
                              const rgw_zone_id source_zone,
                              RGWBucketInfo& bucket_info,
                              std::map<rgw_zone_id, RGWZone> zones,
                              const rgw_sync_policy_info* zg_sync_policy,
                              optional_yield y)
{
  std::vector<rgw_zone_id> zids;
  int ret = get_zone_ids(dpp, driver, source_zone, bucket_info.bucket, zids, y);
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "failed to get remote zones (r=" << ret << ")" << dendl;
    return ret;
  }

  /* when sync policy is configured to be unidirectional or some zones
     opted out of sync or due to object filtering with prefix or tags,
     the source and destination buckets can diverge. check for all such
     cases, list the buckets in those zones and return enotempty */

  bool is_zg_policy_directional = false;
  if (zg_sync_policy) {
    is_zg_policy_directional = zg_sync_policy->is_directional();
  }

  bool is_bucket_policy_directional = false;
  bool bucket_has_filter = false;
  auto bucket_sync_policy = bucket_info.sync_policy;
  if (bucket_sync_policy) {
    is_bucket_policy_directional = bucket_sync_policy->is_directional();
    bucket_has_filter = bucket_sync_policy->has_filter();
  }

  // 单向或带过滤的策略可能使各区内容不同，需要检查目标集合。
  if (is_zg_policy_directional || is_bucket_policy_directional ||
      bucket_has_filter) {
    ldpp_dout(dpp, 10) << "sync policy exists. listing remote zones" << dendl;
    return list_remote_buckets(dpp, driver, source_zone, zids, bucket_info.bucket, y);
  }

  std::vector<rgw_zone_id> opt_out_zones; // zones not participating in sync
  // 其余情况下找出未参与同步的区域，排除来源区自身。
  for (const auto& z : zones) {
    if (std::find(zids.begin(), zids.end(), z.first) == zids.end()) {
      if (z.first == source_zone) {
        continue;
      }
      opt_out_zones.push_back(z.first);
    }
  }

  // 有未参与同步的区域时单独查询它们。
  if (!opt_out_zones.empty()) {
    ldpp_dout(dpp, 10) << "sync policy exists. listing remote zones" << dendl;
    return list_remote_buckets(dpp, driver, source_zone, opt_out_zones, bucket_info.bucket, y);
  }
  return 0;
}

/**
 * Delete a bucket.
 * bucket: the name of the bucket to delete
 * Returns 0 on success, -ERR# otherwise.
 */
// 先核对桶是否允许删除，再按同步方式处理桶名入口和实例元数据。
int RGWRados::delete_bucket(RGWBucketInfo& bucket_info, std::map<std::string, bufferlist>& attrs, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp, bool check_empty)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0)
    return r;
  
  // 调用方要求验空时先检查本地用户对象。
  if (check_empty) {
    r = check_bucket_empty(dpp, bucket_info, y);
    if (r < 0) {
      return r;
    }
  }

  // check if asymmetric replication policy exists either at zonegroup or bucket level.
  // if objects still exist in remote zones, don't delete the bucket.
  // 同步桶元数据的区域还需考虑远端独有的对象。
  if (svc.zone->is_syncing_bucket_meta()) {
    const rgw_zone_id source_zone = svc.zone->get_zone_params().get_id();
    int r = check_remote_bucket_empty(dpp, driver, source_zone, bucket_info,
                                      svc.zone->get_zonegroup().zones,
                                      &svc.zone->get_zonegroup().sync_policy, y);
    // 远端明确非空会阻止删除，其他查询失败在这里仅记录。
    if (r == -ENOTEMPTY) {
      ldpp_dout(dpp, 0) << "ERROR: cannot delete bucket. objects exist in the bucket on another zone " << dendl;
      return r;
    } else if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list remote buckets" << dendl;
      // don't return.
    }
  }

  bool remove_ep = true;

  // 没有现成读版本时重新读取桶名入口并核对实例身份。
  if (objv_tracker.read_version.empty()) {
    RGWBucketEntryPoint ep;
    r = ctl.bucket->read_bucket_entrypoint_info(bucket_info.bucket,
                                                &ep,
						null_yield,
                                                dpp,
                                                RGWBucketCtl::Bucket::GetParams()
                                                .set_objv_tracker(&objv_tracker));
    // 无法确认入口仍属于目标实例时跳过入口删除。
    if (r < 0 ||
        (!bucket_info.bucket.bucket_id.empty() &&
         ep.bucket.bucket_id != bucket_info.bucket.bucket_id)) {
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: read_bucket_entrypoint_info() bucket=" << bucket_info.bucket << " returned error: r=" << r << dendl;
        /* we have no idea what caused the error, will not try to remove it */
      }
      /* 
       * either failed to read bucket entrypoint, or it points to a different bucket instance than
       * requested
       */
      remove_ep = false;
    }
  }
 
  if (remove_ep) {
    // 带读版本删除入口，防止误删并发重建的同名桶。
    r = ctl.bucket->remove_bucket_entrypoint_info(bucket_info.bucket, y, dpp,
                                                  RGWBucketCtl::Bucket::RemoveParams()
                                                  .set_objv_tracker(&objv_tracker));
    if (r < 0)
      return r;
  }

  /* if the bucket is not synced we can remove the meta file */
  // 无需跨区同步时直接删除实例，并尽力清理当前索引。
  if (!svc.zone->is_syncing_bucket_meta()) {
    r = ctl.bucket->remove_bucket_instance_info(bucket, bucket_info, y, dpp);
    if (r < 0) {
      return r;
    }

    /* remove bucket index objects asynchronously by best effort */
    std::ignore = svc.bi->clean_index(dpp, y, bucket_info, bucket_info.layout.current_index);
  } else {
    // set 'deleted' flag for multisite replication to handle bucket instance removal
    // 需要同步时保留删除状态和日志代次供其他区域消费。
    r = store_delete_bucket_info_flag(bucket_info, attrs, y, dpp);
    if (r < 0) {
      // no need to treat this as an error
      ldpp_dout(dpp, 0) << "WARNING: failed to store bucket info flag 'deleted' on bucket: " << bucket.name << " r=" << r << dendl;
    } else {
      ldpp_dout(dpp, 20) << "INFO: setting bucket info flag to deleted for bucket: " << bucket.name << dendl;
    }
  }

  return 0;
}

// 向量桶通过独立控制接口删除入口和实例。
int RGWRados::delete_vector_bucket(RGWBucketInfo& bucket_info, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 20) << "s3vector --- RGWRados::delete_vector_bucket called" << dendl;
  const rgw_bucket& bucket = bucket_info.bucket;

  bool remove_ep = true;

  int r;
  // 缺少版本条件时先确认入口还指向待删的向量桶。
  if (objv_tracker.read_version.empty()) {
    RGWBucketEntryPoint ep;
    r = ctl.vector_bucket->read_bucket_entrypoint_info(bucket_info.bucket,
                                                &ep,
						y,
                                                dpp,
                                                RGWBucketCtl::Bucket::GetParams()
                                                .set_objv_tracker(&objv_tracker));
    if (r < 0 ||
        (!bucket_info.bucket.bucket_id.empty() &&
         ep.bucket.bucket_id != bucket_info.bucket.bucket_id)) {
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: read_bucket_entrypoint_info() s3vector bucket=" << bucket_info.bucket << " returned error: r=" << r << dendl;
        /* we have no idea what caused the error, will not try to remove it */
      }
      /*
       * either failed to read bucket entrypoint, or it points to a different bucket instance than
       * requested
       */
      remove_ep = false;
    }
  }

  // 只对已确认的入口执行带版本删除。
  if (remove_ep) {
    r = ctl.vector_bucket->remove_bucket_entrypoint_info(bucket_info.bucket, y, dpp,
                                                  RGWBucketCtl::Bucket::RemoveParams()
                                                  .set_objv_tracker(&objv_tracker));
    if (r < 0)
      return r;
  }

  /*
   * vector buckets are never synced between zones
   * the meta file could always be removed right away
   */
  // 删除实例后仅清理确实配置了索引的布局。
  r = ctl.vector_bucket->remove_bucket_instance_info(bucket, bucket_info, y, dpp);
  if (r < 0) {
    return r;
  }

  if (bucket_info.layout.current_index.layout.type != rgw::BucketIndexType::Indexless) {
    std::ignore = svc.bi->clean_index(dpp, y, bucket_info, bucket_info.layout.current_index);
  }

  return 0;
}

// TODO add vector bucket support
// 更新桶实例所有者，同时带回读取时的其他属性。
int RGWRados::set_bucket_owner(rgw_bucket& bucket, ACLOwner& owner, const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWBucketInfo info;
  map<string, bufferlist> attrs;
  int r;

  // 没有实例号时先由桶名解析现有实例。
  if (bucket.bucket_id.empty()) {
    r = get_bucket_info(&svc, bucket.tenant, bucket.name, info, NULL, y, dpp, ctl.bucket, &attrs);
  } else {
    r = get_bucket_instance_info(bucket, info, nullptr, &attrs, y, dpp);
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "NOTICE: get_bucket_info on bucket=" << bucket.name << " returned err=" << r << dendl;
    return r;
  }

  info.owner = owner.id;

  r = put_bucket_instance_info(info, false, real_time(), &attrs, dpp, y, ctl.bucket);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "NOTICE: put_bucket_info on bucket=" << bucket.name << " returned err=" << r << dendl;
    return r;
  }

  return 0;
}


// TODO add vector bucket support
// 批量更改桶暂停标志，单桶失败不阻止处理剩余桶。
int RGWRados::set_buckets_enabled(vector<rgw_bucket>& buckets, bool enabled, const DoutPrefixProvider *dpp, optional_yield y)
{
  int ret = 0;

  vector<rgw_bucket>::iterator iter;

  for (iter = buckets.begin(); iter != buckets.end(); ++iter) {
    rgw_bucket& bucket = *iter;
    if (enabled) {
      ldpp_dout(dpp, 20) << "enabling bucket name=" << bucket.name << dendl;
    } else {
      ldpp_dout(dpp, 20) << "disabling bucket name=" << bucket.name << dendl;
    }

    RGWBucketInfo info;
    map<string, bufferlist> attrs;
    // 逐桶加载原属性和版本，避免改动其他配置。
    int r = get_bucket_info(&svc, bucket.tenant, bucket.name, info, NULL, y, dpp, ctl.bucket, &attrs);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: get_bucket_info on bucket=" << bucket.name << " returned err=" << r << ", skipping bucket" << dendl;
      ret = r;
      continue;
    }
    // 启用时清暂停位，禁用时置位。
    if (enabled) {
      info.flags &= ~BUCKET_SUSPENDED;
    } else {
      info.flags |= BUCKET_SUSPENDED;
    }

    // 每桶独立持久化，最终返回最后一次遇到的错误。
    r = put_bucket_instance_info(info, false, real_time(), &attrs, dpp, y, ctl.bucket);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: put_bucket_info on bucket=" << bucket.name << " returned err=" << r << ", skipping bucket" << dendl;
      ret = r;
      continue;
    }
  }
  return ret;
}

// TODO add vector bucket support
// 按桶名解析当前实例，读取成功才填充暂停状态。
int RGWRados::bucket_suspended(const DoutPrefixProvider *dpp, rgw_bucket& bucket, bool *suspended, optional_yield y)
{
  RGWBucketInfo bucket_info;
  int ret = get_bucket_info(&svc, bucket.tenant, bucket.name, bucket_info, NULL, y, dpp, ctl.bucket);
  if (ret < 0) {
    return ret;
  }

  *suspended = bucket_info.bucket_suspended();
  return 0;
}

// 头更新后根据旧清单释放尾条带引用。
int RGWRados::Object::complete_atomic_modification(const DoutPrefixProvider *dpp, bool keep_tail, optional_yield y)
{
  int r = get_state(dpp, &state, &manifest, false, y);
  if (r < 0)
    return r;
  // 没有清单或新头仍共享原尾时不回收。
  if ((!manifest) || keep_tail)
    return 0;

  cls_rgw_obj_chain chain;
  // 从旧清单生成排除头对象的回收链。
  store->update_gc_chain(dpp, obj, *manifest, &chain);

  // 只有头数据的对象无需进入回收队列。
  if (chain.empty()) {
    return 0;
  }

  // 优先使用尾部引用标签，兼容只有头标签的旧对象。
  string tag = (state->tail_tag.length() > 0 ? state->tail_tag.to_str() : state->obj_tag.to_str());
  // 未配置回收服务时在当前请求内释放引用。
  if (store->gc == nullptr) {
    ldpp_dout(dpp, 0) << "deleting objects inline since gc isn't initialized" << dendl;
    //Delete objects inline just in case gc hasn't been initialised, prevents crashes
    store->delete_objs_inline(dpp, chain, tag, y);
  } else {
    // 回收链可能分批入队，失败时只就地处理未交出的部分。
    auto [ret, leftover_chain] = store->gc->send_split_chain(chain, tag, y); // do it synchronously
    if (ret < 0 && leftover_chain) {
      //Delete objects inline if send chain to gc fails
      store->delete_objs_inline(dpp, *leftover_chain, tag, y);
    }
  }
  return 0;
}

// 把清单中的物理尾地址转换为回收链条目。
void RGWRados::update_gc_chain(const DoutPrefixProvider *dpp, rgw_obj head_obj, RGWObjManifest& manifest, cls_rgw_obj_chain *chain)
{
  RGWObjManifest::obj_iterator iter;
  rgw_raw_obj raw_head;
  // 先求头的实际地址，逐条带比较时排除仍由写路径管理的头。
  obj_to_raw(manifest.get_head_placement_rule(), head_obj, &raw_head);
  for (iter = manifest.obj_begin(dpp); iter != manifest.obj_end(dpp); ++iter) {
    const rgw_raw_obj& mobj = iter.get_location().get_raw_obj(this);
    if (mobj == raw_head)
      continue;
    cls_rgw_obj_key key(mobj.oid);
    // 保留对象池、对象名和定位键，回收时才能访问同一物理对象。
    chain->push_obj(mobj.pool.to_str(), key, mobj.loc);
  }
}

// 向回收服务提交非空链，同时返回可能尚未入队的剩余部分。
std::tuple<int, std::optional<cls_rgw_obj_chain>> RGWRados::send_chain_to_gc(cls_rgw_obj_chain& chain, const string& tag, optional_yield y)
{
  if (chain.empty()) {
    return {0, std::nullopt};
  }

  return gc->send_split_chain(chain, tag, y);
}

// 不经回收队列时用有限并发逐条带释放指定标签的引用。
void RGWRados::delete_objs_inline(const DoutPrefixProvider *dpp, cls_rgw_obj_chain& chain,
                                  const string& tag, optional_yield y)
{
  if (chain.objs.empty()) {
    return;
  }

  // initialize an IoCtx for the first object's pool. RGWObjManifest uses the
  // same pool for all tail objects
  auto obj = chain.objs.begin();

  librados::IoCtx ioctx;
  // 以链首对象的池打开上下文，无法打开时直接结束本轮清理。
  int ret = rgw_init_ioctx(dpp, get_rados_handle(), obj->pool, ioctx);
  if (ret < 0) {
    return;
  }
  ioctx.set_pool_full_try();  // allow deletion at pool quota limit

  // issue deletions in parallel, up to max_aio at a time
  // 并发额度按请求个数计，非按条带字节计。
  auto aio = rgw::make_throttle(cct->_conf->rgw_multi_obj_del_max_aio, y);
  static constexpr uint64_t cost = 1; // 1 throttle unit per request
  static constexpr uint64_t id = 0; // ids unused

  for (; obj != chain.objs.end(); ++obj) {
    ObjectWriteOperation op;
    // 通过引用计数释放，其他头仍共享的尾对象不能直接删除。
    cls_refcount_put(op, tag, true);

    rgw_raw_obj raw;
    raw.pool = std::move(obj->pool);
    raw.oid = std::move(obj->key.name);
    raw.loc = std::move(obj->loc);

    // 提交时检查已完成批次，清理错误不向调用方传播。
    auto completed = aio->get(std::move(raw), rgw::Aio::librados_op(
            ioctx, std::move(op), y), cost, id);
    std::ignore = rgw::check_for_errors(completed);
  }

  // 等剩余异步释放结束后才销毁本地限流器。
  auto completed = aio->drain();
  std::ignore = rgw::check_for_errors(completed);
}

// 将各分片索引头的统计按对象类别累加。
static void accumulate_raw_stats(const rgw_bucket_dir_header& header,
                                 map<RGWObjCategory, RGWStorageStats>& stats)
{
  for (const auto& pair : header.stats) {
    const RGWObjCategory category = static_cast<RGWObjCategory>(pair.first);
    const rgw_bucket_category_stats& header_stats = pair.second;

    RGWStorageStats& s = stats[category];

    s.category = category;
    // 分别累计原始、取整和实际占用字节，再累计条目数。
    s.size += header_stats.total_size;
    s.size_rounded += header_stats.total_size_rounded;
    s.size_utilized += header_stats.actual_size;
    s.num_objects += header_stats.num_entries;
  }
}

int RGWRados::bucket_check_index(const DoutPrefixProvider *dpp, optional_yield y,
                                 const RGWBucketInfo& bucket_info,
				 map<RGWObjCategory, RGWStorageStats> *existing_stats,
				 map<RGWObjCategory, RGWStorageStats> *calculated_stats)
{
  std::map<int, bufferlist> buffers;
  int ret = svc.bi_rados->check_index(dpp, y, bucket_info, buffers);
  if (ret < 0) {
    return ret;
  }

  try {
    // decode and accumulate the results
    for (const auto& kv : buffers) {
      rgw_cls_check_index_ret result;
      cls_rgw_bucket_check_index_decode(kv.second, result);

      accumulate_raw_stats(result.existing_header, *existing_stats);
      accumulate_raw_stats(result.calculated_header, *calculated_stats);
    }
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return 0;
}

static int resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                      optional_yield y, RGWRados* store,
                                      RGWBucketInfo& bucket_info,
                                      RGWObjectCtx& obj_ctx,
                                      const RGWObjState& state)
{
  // only overwrite if the tag hasn't changed
  obj_ctx.set_atomic(state.obj, true);

  // use set_attrs() to update the mtime in a bucket index transaction so the
  // change is recorded in bilog and datalog entries. this will cause any peer
  // zones to resync the object
  auto add_attrs = std::map<std::string, bufferlist>{
    { RGW_ATTR_PREFIX "resync-encrypted-multipart", bufferlist{} },
  };

  return store->set_attrs(dpp, &obj_ctx, bucket_info, state.obj,
                          add_attrs, nullptr, y, true);
}

static void try_resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                           optional_yield y, RGWRados* store,
                                           RGWBucketInfo& bucket_info,
                                           RGWObjectCtx& obj_ctx,
                                           const rgw_bucket_dir_entry& dirent,
                                           Formatter* f)
{
  const auto obj = rgw_obj{bucket_info.bucket, dirent.key};

  RGWObjState* astate = nullptr;
  RGWObjManifest* manifest = nullptr;
  constexpr bool follow_olh = false; // dirent will have version ids
  int ret = store->get_obj_state(dpp, &obj_ctx, bucket_info, obj,
                                 &astate, &manifest, follow_olh, y);
  if (ret < 0) {
    ldpp_dout(dpp, 4) << obj << " does not exist" << dendl;
    return;
  }

  // check whether the object is encrypted
  if (auto i = astate->attrset.find(RGW_ATTR_CRYPT_MODE);
      i == astate->attrset.end()) {
    ldpp_dout(dpp, 4) << obj << " is not encrypted" << dendl;
    return;
  }

  // check whether the object is multipart
  if (!manifest) {
    ldpp_dout(dpp, 4) << obj << " has no manifest so is not multipart" << dendl;
    return;
  }
  const RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
  if (end.get_cur_part_id() == 0) {
    ldpp_dout(dpp, 4) << obj << " manifest is not multipart" << dendl;
    return;
  }

  ret = resync_encrypted_multipart(dpp, y, store, bucket_info,
                                   obj_ctx, *astate);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update " << obj
        << ": " << cpp_strerror(ret) << dendl;
    return;
  }

  f->open_object_section("object");
  encode_json("name", obj.key.name, f);
  if (!obj.key.instance.empty()) {
    encode_json("version", obj.key.instance, f);
  }
  encode_json("mtime", astate->mtime, f);
  f->close_section(); // "object"
}

int RGWRados::bucket_resync_encrypted_multipart(const DoutPrefixProvider* dpp,
                                                optional_yield y,
                                                rgw::sal::RadosStore* driver,
                                                RGWBucketInfo& bucket_info,
                                                const std::string& marker,
                                                RGWFormatterFlusher& flusher)
{
  RGWRados::Bucket target(this, bucket_info);
  RGWRados::Bucket::List list_op(&target);

  list_op.params.marker.name = marker;
  list_op.params.enforce_ns = true; // only empty ns
  list_op.params.list_versions = true;
  list_op.params.allow_unordered = true;

  /* List bucket entries in chunks. */
  static constexpr int MAX_LIST_OBJS = 100;
  std::vector<rgw_bucket_dir_entry> entries;
  entries.reserve(MAX_LIST_OBJS);

  int processed = 0;
  bool is_truncated = true;

  Formatter* f = flusher.get_formatter();
  f->open_array_section("progress");

  do {
    int ret = list_op.list_objects(dpp, MAX_LIST_OBJS, &entries, nullptr,
                                   &is_truncated, y);
    if (ret < 0) {
      return ret;
    }

    f->open_object_section("batch");
    f->open_array_section("modified");

    for (const auto& dirent : entries) {
      RGWObjectCtx obj_ctx{driver};
      try_resync_encrypted_multipart(dpp, y, this, bucket_info,
                                     obj_ctx, dirent, f);
    }

    f->close_section(); // "modified"

    processed += entries.size();
    encode_json("total processed", processed, f);
    encode_json("marker", list_op.get_next_marker().name, f);
    f->close_section(); // "batch"

    flusher.flush(); // flush after each 'chunk'
  } while (is_truncated);

  f->close_section(); // "progress" array
  return 0;
}

// 删除头数据时保留逻辑头前缀属性，使版本指向仍可维护。
void RGWRados::remove_rgw_head_obj(ObjectWriteOperation& op)
{
  list<string> prefixes;
  prefixes.push_back(RGW_ATTR_OLH_PREFIX);
  // 将保留前缀交给对象类，让删除与逻辑头属性保留在同一操作内。
  cls_rgw_remove_obj(op, prefixes);
}

// 把属性前缀的存在或不存在条件附加到同一次对象操作。
void RGWRados::cls_obj_check_prefix_exist(ObjectOperation& op, const string& prefix, bool fail_if_exist)
{
  cls_rgw_obj_check_attrs_prefix(op, prefix, fail_if_exist);
}

// 将指定精度和关系的修改时间比较交给对象类执行。
void RGWRados::cls_obj_check_mtime(ObjectOperation& op, const real_time& mtime, bool high_precision_time, RGWCheckMTimeType type)
{
  cls_rgw_obj_check_mtime(op, mtime, high_precision_time, type);
}

// 在实体头消失后保留跨区域比较所需的最后状态。
struct tombstone_entry {
  // 删除前对象的修改时间。
  ceph::real_time mtime;
  // 同一时间下参与比较的来源区域。
  uint32_t zone_short_id;
  // 同区同刻更新使用的放置组版本。
  uint64_t pg_ver;

  tombstone_entry() = default;
  // 复制删除前的排序依据，墓碑不持有已失效的对象状态指针。
  explicit tombstone_entry(const RGWObjState& state)
    : mtime(state.mtime), zone_short_id(state.zone_short_id),
      pg_ver(state.pg_ver) {}
};

/**
 * Delete an object.
 * bucket: name of the bucket storing the object
 * obj: name of the object to delete
 * force: if b.i. entry exists but head object does not, still remove entry
 * Returns: 0 on success, -ERR# otherwise.
 */
// 根据版本状态选择创建删除标记、解除指定版本关联或直接删除实体头。
int RGWRados::Object::Delete::delete_obj(optional_yield y,
					 const DoutPrefixProvider* dpp,
					 bool log_op,
					 const bool force,
					 const bool skip_olh_obj_update)
{
  RGWRados *store = target->get_store();
  const rgw_obj& src_obj = target->get_obj();
  const string& instance = src_obj.key.instance;
  rgw_obj obj = target->get_obj();

  // 保存原请求实例用于区分未指定版本与显式空版本，物理键则清空。
  if (instance == "null") {
    obj.key.instance.clear();
  }

  bool explicit_marker_version = (!params.marker_version_id.empty());

  // 显式指定删除标记版本也会进入版本操作路径。
  if (params.versioning_status & BUCKET_VERSIONED || explicit_marker_version) {
    bool add_log = log_op && store->svc.zone->need_to_log_data();

    // 未指定实例的版本删除通过新增删除标记改变当前可见性。
    if (instance.empty() || explicit_marker_version) {
      rgw_obj marker = obj;
      marker.key.instance.clear();

      // 优先沿用指定标记版本，暂停版本控制时不自动生成随机实例。
      if (!params.marker_version_id.empty()) {
        if (params.marker_version_id != "null") {
          marker.key.set_instance(params.marker_version_id);
        }
      } else if ((params.versioning_status & BUCKET_VERSIONS_SUSPENDED) == 0) {
	store->gen_rand_obj_instance_name(&marker);
      }

      result.version_id = marker.key.instance;
      // 内部空实例号对外表示为字符串形式的空版本。
      if (result.version_id.empty()) {
        result.version_id = "null";
      }
      result.delete_marker = true;

      struct rgw_bucket_dir_entry_meta meta;

      meta.owner = to_string(params.obj_owner.id);
      meta.owner_display_name = params.obj_owner.display_name;

      // 删除标记可保留来源时间，否则使用当前时间。
      if (real_clock::is_zero(params.mtime)) {
        meta.mtime = real_clock::now();
      } else {
        meta.mtime = params.mtime;
      }

      int r = target->get_state(dpp, &target->state, &target->manifest, false, y);
      if (r < 0)
        return r;
      RGWObjState* current_state = target->state;
      // 有条件的标记删除需要对当前版本检查大小、时间和摘要。
      if (params.if_match || params.size_match ||
          !real_clock::is_zero(params.last_mod_time_match)) {
        r = target->get_current_version_state(dpp, current_state, y);
      }
      // 当前版本查不到时退回初次读取的目标状态。
      if (r == -ENOENT) {
        current_state = target->state;
      } else if (r < 0) {
        return r;
      }

      r = target->check_preconditions(dpp, params.size_match, params.last_mod_time_match, params.high_precision_time,
                                        params.if_match, nullptr, *current_state, y);
      if (r < 0) {
        return r;
      }

      // 通过逻辑头链接发布删除标记，历史实例仍可单独寻址。
      r = store->set_olh(dpp, target->get_ctx(), target->get_bucket_info(), marker, true,
                             &meta, params.olh_epoch, params.unmod_since, params.high_precision_time,
                             y, params.zones_trace, add_log, skip_olh_obj_update);
      if (r < 0) {
        return r;
      }
    } else {
      rgw_bucket_dir_entry dirent;

      // 删除明确版本时直接读取实例目录项判断条件。
      int r = store->bi_get_instance(dpp, target->get_bucket_info(), obj, &dirent, y);
      if (r < 0) {
        return r;
      }

      using namespace std::string_literals;
      // 非通配摘要去除引号后与该版本的目录摘要比较。
      if (params.if_match && params.if_match != "*"sv) {
        string if_match = rgw_string_unquote(params.if_match);
        ldpp_dout(dpp, 10) << "checking precondtion if_match: " << if_match << ", etag: " << dirent.meta.etag << dendl;
        if(dirent.meta.etag != if_match) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      // 指定大小时即使值为零也要检查。
      if (params.size_match.has_value()) {
        ldpp_dout(dpp, 10) << "checking precondtion size_match: " << params.size_match << ", size: " << dirent.meta.size << dendl;
        if (params.size_match != dirent.meta.size) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      if (!real_clock::is_zero(params.last_mod_time_match)) {
        struct timespec ctime = ceph::real_clock::to_timespec(dirent.meta.mtime);
        struct timespec last_mod_time = ceph::real_clock::to_timespec(params.last_mod_time_match);
        // 低精度请求同时舍弃两边的纳秒部分。
        if (!params.high_precision_time) {
          ctime.tv_nsec = 0;
          last_mod_time.tv_nsec = 0;
        }

        ldpp_dout(dpp, 10) << "checking precondtion If-Match-Last-Modified-Time: " << params.last_mod_time_match
                           << ", Last-Modified: " << ctime << ", with high_precision_time:" << params.high_precision_time << dendl;
        if (ctime != last_mod_time) {
          return -ERR_PRECONDITION_FAILED;
        }
      }

      // 先保存被删项是否为删除标记，再解除该实例的版本关联。
      result.delete_marker = dirent.is_delete_marker();
      r = store->unlink_obj_instance(
	dpp, target->get_ctx(), target->get_bucket_info(), obj,
	params.olh_epoch, y, params.bilog_flags,
	params.null_verid, params.zones_trace, add_log, force, skip_olh_obj_update);
      if (r < 0) {
        return r;
      }
      result.version_id = instance;
    }

    BucketShard *bs = nullptr;
    // 版本变更后按实际对象找到要通知的桶分片。
    int r = target->get_bucket_shard(&bs, dpp, y);
    if (r < 0) {
      ldpp_dout(dpp, 5) << "failed to get BucketShard object: r=" << r << dendl;
      return r;
    }

    // 只有允许记录日志时才向数据同步登记此次变更。
    if (add_log) {
      r = add_datalog_entry(dpp, store->svc.datalog_rados,
			    target->get_bucket_info(),
			    target->get_obj().get_hash_object(),
			    bs->shard_id, y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "failed to write datalog for object: r=" << r << dendl;
        return r;
      }
    }

    return 0;
  } // if versioned bucket

  rgw_rados_ref ref;
  // 非版本删除直接定位要移除的物理头。
  int r = store->get_obj_head_ref(dpp, target->get_bucket_info(), obj, &ref);
  if (r < 0) {
    return r;
  }

  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  r = target->get_state(dpp, &state, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  if (!state->exists) {
    // 普通删除遇到缺失对象就丢弃缓存并返回，强制模式仍可清索引。
    if (!force) {
      target->invalidate_state();
      return -ENOENT;
    } else {
      ldpp_dout(dpp, 5) << "WARNING: head for \"" << src_obj <<
                        "\" does not exist; will continue with deleting bucket "
                        "index entry(ies)" << dendl;
    }
  }

  ObjectWriteOperation op;
  // 先用缓存检查时间上界，再在存储端复核以覆盖并发变化。
  if (!real_clock::is_zero(params.unmod_since)) {
    struct timespec ctime = ceph::real_clock::to_timespec(state->mtime);
    struct timespec unmod = ceph::real_clock::to_timespec(params.unmod_since);
    if (!params.high_precision_time) {
      ctime.tv_nsec = 0;
      unmod.tv_nsec = 0;
    }

    ldpp_dout(dpp, 10) << "If-UnModified-Since: " << params.unmod_since << " Last-Modified: " << ctime << dendl;
    if (ctime > unmod) {
      return -ERR_PRECONDITION_FAILED;
    }

    /* only delete object if mtime is less than or equal to params.unmod_since */
    store->cls_obj_check_mtime(op, params.unmod_since, params.high_precision_time, CLS_RGW_CHECK_TIME_MTIME_LE);
  }
  uint64_t obj_accounted_size = state->accounted_size;

  // 中止分段上传按各分段计费总量扣减，不能只算上传元数据。
  if (params.abortmp) {
    obj_accounted_size = params.parts_accounted_size;
  }

  // 过期任务必须匹配现有删除时间，防止旧提示误删续期对象。
  if (!real_clock::is_zero(params.expiration_time)) {
    bufferlist bl;
    real_time delete_at;

    if (state->get_attr(RGW_ATTR_DELETE_AT, bl)) {
      try {
        auto iter = bl.cbegin();
        decode(delete_at, iter);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode RGW_ATTR_DELETE_AT" << dendl;
	return -EIO;
      }

      // 删除时间改变或属性缺失都使旧过期条件失效。
      if (params.expiration_time != delete_at) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  if (!state->exists) {
    if (!force) {
      target->invalidate_state();
      return -ENOENT;
    } else {
      ldpp_dout(dpp, 5) << "WARNING: head for \"" << src_obj <<
	"\" does not exist; will continue with deleting bucket "
	"index entry(ies)" << dendl;
    }
  }

  // 在登记索引删除前检查对象大小、修改时间和摘要条件。
  r = target->check_preconditions(dpp, params.size_match, params.last_mod_time_match, params.high_precision_time,
                                    params.if_match, nullptr, *state, y);
  // 精确修改时间条件还需随删除操作在对象端再次检查。
  if (!real_clock::is_zero(params.last_mod_time_match)) {
    /* only delete object if mtime is equal to params.last_mod_time_match */
    store->cls_obj_check_mtime(op, params.last_mod_time_match, params.high_precision_time, CLS_RGW_CHECK_TIME_MTIME_EQ);
  }
  if (r < 0) {
    return r;
  }

  RGWBucketInfo& bucket_info = target->get_bucket_info();

  RGWRados::Bucket bop(store, bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

  index_op.set_zones_trace(params.zones_trace);
  index_op.set_bilog_flags(params.bilog_flags);

  // 显式空版本在桶日志中需要额外标志位。
  if (params.null_verid) {
    index_op.set_bilog_flags(params.bilog_flags | RGW_BILOG_NULL_VERSION);
  }

  // 先在索引登记待删除事务，再动实体头。
  r = index_op.prepare(dpp, CLS_RGW_OP_DEL, &state->write_tag, y);
  if (r < 0) {
    return r;
  }

  // 排入保留逻辑头属性的删除操作。
  store->remove_rgw_head_obj(op);

  // 调用方指定版本时删除也受该版本相等条件约束。
  if (params.check_objv != nullptr) {
    cls_version_check(op, *params.check_objv, VER_COND_EQ);
  }

  auto& ioctx = ref.ioctx;
  ioctx.set_pool_full_try(); // allow deletion at pool quota limit
  version_t epoch = 0;
  // 提交实体删除并取得写版本，供目录项完成操作排序。
  r = rgw_rados_operate(dpp, ioctx, ref.obj.oid, std::move(op), y, 0, nullptr, &epoch);

  /* raced with another operation, object state is indeterminate */
  // 在后续调用改变返回值前保存是否需要丢弃冲突快照。
  const bool need_invalidate = (r == -ECANCELED);

  int64_t poolid = ioctx.get_id();
  // 超时留下待定项，避免在结果未知时错误确认或撤销目录删除。
  if (r == -ETIMEDOUT) {
    // rgw can't determine whether or not the delete succeeded, shouldn't be calling either of complete_del() or cancel()
    // leaving that pending entry in the index so that bucket listing can recover with check_disk_state() and cls_rgw_suggest_changes()
    ldpp_dout(dpp, 0) << "ERROR: rgw_rados_operate returned r=" << r << dendl;
  } else if (r >= 0 || r == -ENOENT) {
    // 实体已经不存在也需完成目录删除，使列表与磁盘一致。
    tombstone_cache_t *obj_tombstone_cache = store->get_tombstone_cache();
    if (obj_tombstone_cache) {
      // 在清理旧状态前保存墓碑，供后续跨区比较。
      tombstone_entry entry{*state};
      obj_tombstone_cache->add(obj, entry);
    }
    // 按删除操作的池号和版本提交索引删除。
    r = index_op.complete_del(dpp, poolid, epoch, state->mtime, params.remove_objs, y, log_op);

    // 再按旧清单回收尾部，回收错误不覆盖目录操作结果。
    int ret = target->complete_atomic_modification(dpp, false, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: complete_atomic_modification returned ret=" << ret << dendl;
    }
    /* other than that, no need to propagate error */
  } else {
    // 其他确定失败尝试撤销待定项，保留原始失败码。
    int ret = index_op.cancel(dpp, params.remove_objs, y, log_op);
    // 撤销失败只记日志，仍向调用方返回原删除错误。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: index_op.cancel() returned ret=" << ret << dendl;
    }
  }

  // 并发冲突后不能再信任此前读到的头状态。
  if (need_invalidate) {
    target->invalidate_state();
  }

  if (r < 0) {
    return r;
  }

  /* update quota cache */
  // 只有上述路径未报错时才更新配额缓存。
  store->quota_handler->update_stats(params.bucket_owner, obj.bucket, -1, 0, obj_accounted_size);

  return 0;
}

// 将桶所有者、版本状态及同步参数传入对象删除操作。
int RGWRados::delete_obj(const DoutPrefixProvider *dpp,
                         RGWObjectCtx& obj_ctx,
                         const RGWBucketInfo& bucket_info,
                         const rgw_obj& obj,
                         int versioning_status, optional_yield y,// versioning flags defined in enum RGWBucketFlags
                         bool null_verid,
                         uint16_t bilog_flags,
                         const real_time& expiration_time,
                         rgw_zone_set *zones_trace,
                         bool log_op,
                         const bool force, // force removal even if head object is broken
                         const bool skip_olh_obj_update) // true for all deletes (except the last one) initiated by a multi-object delete op
{
  RGWRados::Object del_target(this, bucket_info, obj_ctx, obj);
  RGWRados::Object::Delete del_op(&del_target);

  del_op.params.bucket_owner = bucket_info.owner;
  del_op.params.versioning_status = versioning_status;
  del_op.params.bilog_flags = bilog_flags;
  del_op.params.expiration_time = expiration_time;
  del_op.params.zones_trace = zones_trace;
  del_op.params.null_verid = null_verid;

  return del_op.delete_obj(y, dpp, log_op, force, skip_olh_obj_update);
}

// 按物理地址直接删除对象，不经过桶目录事务。
int RGWRados::delete_raw_obj(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  ObjectWriteOperation op;

  op.remove();
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0)
    return r;

  return 0;
}

// 仅移除对象索引项，不在此处改动头或尾条带。
int RGWRados::delete_obj_index(const rgw_obj& obj, ceph::real_time mtime,
			       const DoutPrefixProvider *dpp, optional_yield y)
{
  std::string oid, key;
  get_obj_bucket_and_oid_loc(obj, oid, key);

  RGWBucketInfo bucket_info;
  int ret = get_bucket_instance_info(obj.bucket, bucket_info, NULL, NULL, y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "() get_bucket_instance_info(bucket=" << obj.bucket << ") returned ret=" << ret << dendl;
    return ret;
  }

  RGWRados::Bucket bop(this, bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

  // 没有对应实体写版本，使用哨兵池号和零代次完成删除。
  return index_op.complete_del(dpp, -1 /* pool */, 0, mtime, nullptr, y);
}

// 为缺失真实写标签的旧清单生成兼容标识，不能用于磁盘属性比较。
static void generate_fake_tag(const DoutPrefixProvider *dpp, RGWRados* store, map<string, bufferlist>& attrset, RGWObjManifest& manifest, bufferlist& manifest_bl, bufferlist& tag_bl)
{
  string tag;

  RGWObjManifest::obj_iterator mi = manifest.obj_begin(dpp);
  if (mi != manifest.obj_end(dpp)) {
    // 有尾条带时优先选取尾部物理名，避免仅依赖可被覆盖的头名。
    if (manifest.has_tail()) // first object usually points at the head, let's skip to a more unique part
      ++mi;
    tag = mi.get_location().get_raw_obj(store).oid;
    tag.append("_");
  }

  unsigned char md5[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  // 清单编码和可用的对象摘要共同参与生成兼容标识。
  hash.Update((const unsigned char *)manifest_bl.c_str(), manifest_bl.length());

  map<string, bufferlist>::iterator iter = attrset.find(RGW_ATTR_ETAG);
  // 有摘要时也将其纳入兼容标签，以区分相同布局的不同内容。
  if (iter != attrset.end()) {
    bufferlist& bl = iter->second;
    hash.Update((const unsigned char *)bl.c_str(), bl.length());
  }

  hash.Final(md5);
  buf_to_hex(md5, std::back_inserter(tag));

  ldpp_dout(dpp, 10) << "generate_fake_tag new tag=" << tag << dendl;

  // 与持久化标签保持相同的末尾空字符约定。
  tag_bl.append(tag.c_str(), tag.size() + 1);
}

// 逻辑头版本属性的存在表明该对象承载逻辑头状态。
static bool is_olh(map<string, bufferlist>& attrs)
{
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_OLH_VER);
  return (iter != attrs.end());
}

// 独立检查逻辑头身份标签，不能用普通写标签替代。
static bool has_olh_tag(map<string, bufferlist>& attrs)
{
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_OLH_ID_TAG);
  return (iter != attrs.end());
}

// 解析逻辑头后读取具体实例，并把预读需求转给实际目标。
int RGWRados::get_olh_target_state(const DoutPrefixProvider *dpp, RGWObjectCtx&
				   obj_ctx, RGWBucketInfo& bucket_info,
				   const rgw_obj& obj, RGWObjState *olh_state,
				   RGWObjStateManifest **psm, optional_yield y)
{
  ceph_assert(olh_state->is_olh);

  rgw_obj target;
  // 跟随过程中可能遇到并发更新，重试交给外层读取入口。
  int r = RGWRados::follow_olh(dpp, bucket_info, obj_ctx, olh_state,
                               obj, &target, y); /* might return -EAGAIN */
  if (r < 0) {
    return r;
  }

  // if prefetch was requested, apply it to the target too
  // 预读的是目标正文，不能只在逻辑头上保留预读标志。
  if (olh_state->prefetch_data) {
    obj_ctx.set_prefetch_data(target);
  }

  // 已解析出目标实例，下一次查状态不再跟随逻辑头。
  return get_obj_state(dpp, &obj_ctx, bucket_info, target, psm, false, y);
}

// 从请求缓存或物理头恢复对象状态、清单和跨区比较信息。
int RGWRados::get_obj_state_impl(const DoutPrefixProvider *dpp, RGWObjectCtx *octx,
                                 RGWBucketInfo& bucket_info, const rgw_obj& obj,
                                 RGWObjStateManifest** psm, bool follow_olh,
                                 optional_yield y, bool assume_noent,
                                 const rgw_placement_rule *placement_rule)
{
  // 空对象不能作为状态缓存的键。
  if (obj.empty()) {
    return -EINVAL;
  }

  // 调用方允许跟随且没有指定具体实例时才解析当前版本。
  bool need_follow_olh = follow_olh && obj.key.instance.empty();

  RGWObjStateManifest *sm = octx->get_state(obj);
  RGWObjState *s = &(sm->state);
  ldpp_dout(dpp, 20) << "get_obj_state: octx=" << (void *)octx << " obj=" << obj << " state=" << (void *)s << " s->prefetch_data=" << s->prefetch_data << dendl;
  *psm = sm;
  // 命中已加载的缓存后仍要根据本次读取方式判断是否跟随。
  if (s->has_attrs) {
    if (s->is_olh && need_follow_olh) {
      return get_olh_target_state(dpp, *octx, bucket_info, obj, s, psm, y);
    }
    return 0;
  }

  s->obj = obj;

  rgw_raw_obj raw_obj;
  // use the caller's placement rule if given (e.g. a multipart part's tail placement)
  // 分段读取可覆盖默认放置规则，使用真实分段所在池。
  obj_to_raw(placement_rule ? *placement_rule : bucket_info.placement_rule, obj, &raw_obj);

  int r = -ENOENT;

  // 乐观创建跳过物理头查询，沿用预设的不存在结果。
  if (!assume_noent) {
    r = RGWRados::raw_obj_stat(dpp, raw_obj, &s->size, &s->mtime, &s->epoch, &s->attrset, (s->prefetch_data ? &s->data : NULL), &s->objv_tracker, y);
  }

  if (r == -ENOENT) {
    /* check if this non-null versioned instance is a delete marker */
    if ((!obj.key.instance.empty() || !obj.key.have_null_instance())
         && bucket_info.versioned() ) {
      rgw_bucket_dir_entry dirent;
      // 版本桶中实体缺失仍可能对应索引里的删除标记。
      int ret = bi_get_instance(dpp, bucket_info, obj, &dirent, y);
      if (ret == 0 && dirent.is_delete_marker()) {
        // 标记的时间来自目录项，不从缺失的实体头推导。
        s->is_dm = true;
        s->mtime = dirent.meta.mtime;
        ldpp_dout(dpp, 20) << __func__ << "(): detected delete marker for obj=" << obj
            << " mtime=" << s->mtime << dendl;
        return 0;
      }
    }

    // 将普通缺失也缓存起来，调用方应查看存在标志而不能只看返回码。
    s->exists = false;
    s->has_attrs = true;
    tombstone_entry entry;
    // 命中墓碑时保留删除前排序信息，避免旧副本仅凭时间回流。
    if (obj_tombstone_cache && obj_tombstone_cache->find(obj, entry)) {
      s->mtime = entry.mtime;
      s->zone_short_id = entry.zone_short_id;
      s->pg_ver = entry.pg_ver;
      ldpp_dout(dpp, 20) << __func__ << "(): found obj in tombstone cache: obj=" << obj
          << " mtime=" << s->mtime << " pgv=" << s->pg_ver << dendl;
    } else {
      s->mtime = real_time();
    }
    return 0;
  }
  if (r < 0)
    return r;

  s->exists = true;
  s->has_attrs = true;
  // 初始长度只来自头对象，后续清单及压缩属性可能分别修正两种长度。
  s->accounted_size = s->size;

  auto iter = s->attrset.find(RGW_ATTR_ETAG);
  if (iter != s->attrset.end()) {
    /* get rid of extra null character at the end of the etag, as we used to store it like that */
    bufferlist& bletag = iter->second;
    // 去掉旧摘要编码末尾的空字符，供后续按长度比较。
    if (bletag.length() > 0 && bletag[bletag.length() - 1] == '\0') {
      bufferlist newbl;
      bletag.splice(0, bletag.length() - 1, &newbl);
      bletag = std::move(newbl);
    }
  }

  iter = s->attrset.find(RGW_ATTR_COMPRESSION);
  const bool compressed = (iter != s->attrset.end());
  // 压缩对象按压缩前长度计费，属性损坏时拒绝返回猜测长度。
  if (compressed) {
    // use uncompressed size for accounted_size
    try {
      RGWCompressionInfo info;
      auto p = iter->second.cbegin();
      decode(info, p);
      s->accounted_size = info.orig_size; 
    } catch (buffer::error&) {
      ldpp_dout(dpp, 0) << "ERROR: could not decode compression info for object: " << obj << dendl;
      return -EIO;
    }
  }

  // 旧影子对象名复制到本地数组后补上字符串终止符。
  if (iter = s->attrset.find(RGW_ATTR_SHADOW_OBJ); iter != s->attrset.end()) {
    const bufferlist& bl = iter->second;
    auto it = bl.begin();
    it.copy(bl.length(), s->shadow_obj);
    s->shadow_obj[bl.length()] = '\0';
  }
  // 头写标签用于原子检查，尾标签用于共享引用和回收。
  if (iter = s->attrset.find(RGW_ATTR_ID_TAG); iter != s->attrset.end()) {
    s->obj_tag = iter->second;
  }
  if (iter = s->attrset.find(RGW_ATTR_TAIL_TAG); iter != s->attrset.end()) {
    s->tail_tag = iter->second;
  }

  // 有清单时还需解析条带布局，物理头大小不等于对象总长。
  if (iter = s->attrset.find(RGW_ATTR_MANIFEST); iter != s->attrset.end()) {
    bufferlist manifest_bl = iter->second;
    auto miter = manifest_bl.cbegin();
    try {
      sm->manifest.emplace();
      decode(*sm->manifest, miter);
      // 用实际读取的头地址和长度修正清单中的头信息。
      sm->manifest->set_head(bucket_info.placement_rule, obj, s->size); /* patch manifest to reflect the head we just read, some manifests might be
                                             broken due to old bugs */
      s->size = sm->manifest->get_obj_size();
      // 未压缩对象先按清单总长计费，压缩对象保留原始长度。
      if (!compressed)
        s->accounted_size = s->size;
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: couldn't decode manifest" << dendl;
      return -EIO;
    }
    ldpp_dout(dpp, 10) << "manifest: total_size = " << sm->manifest->get_obj_size() << dendl;
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>() && \
	sm->manifest->has_explicit_objs()) {
      RGWObjManifest::obj_iterator mi;
      for (mi = sm->manifest->obj_begin(dpp); mi != sm->manifest->obj_end(dpp); ++mi) {
        ldpp_dout(dpp, 20) << "manifest: ofs=" << mi.get_ofs() << " loc=" << mi.get_location().get_raw_obj(this) << dendl;
      }
    }

    // 旧对象没有真实标签时生成兼容值，并标记它不能用于属性比较。
    if (!s->obj_tag.length()) {
      /*
       * Uh oh, something's wrong, object with manifest should have tag. Let's
       * create one out of the manifest, would be unique
       */
      generate_fake_tag(dpp, this, s->attrset, *sm->manifest, manifest_bl, s->obj_tag);
      s->fake_tag = true;
    }
  }

  /**
   * For AEAD encryption: adjust accounted_size to original plaintext size.
   * This ensures Content-Length headers and range requests use plaintext size.
   * Helpers return false for non-AEAD modes (including CBC), so this is a no-op
   * outside of AEAD.
   * Must be after manifest handling since manifest->get_obj_size() returns
   * encrypted size and re-sets accounted_size.
   */
  // 没有压缩原长可用时再校正认证加密引入的额外字节。
  if (!compressed && s->accounted_size == s->size) {
    uint64_t original_size = 0;
    // 优先采用记录的原长，否则尝试按存储布局推算。
    if (rgw_get_aead_original_size(dpp, s->attrset, &original_size)) {
      s->accounted_size = original_size;
    } else {
      uint64_t decrypted_size = 0;
      if (rgw_get_aead_decrypted_size(dpp, s->attrset, s->size, &decrypted_size)) {
        s->accounted_size = decrypted_size;
      }
    }
  }
  // 提取跨区同刻写入比较所需的放置组版本。
  if (iter = s->attrset.find(RGW_ATTR_PG_VER); iter != s->attrset.end()) {
    const bufferlist& pg_ver_bl = iter->second;
    if (pg_ver_bl.length()) {
      auto pgbl = pg_ver_bl.cbegin();
      try {
        decode(s->pg_ver, pgbl);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode pg ver attr for object " << s->obj << ", non-critical error, ignoring" << dendl;
      }
    }
  }
  // 来源区与版本配套使用，解码异常在这里仅记录。
  if (iter = s->attrset.find(RGW_ATTR_SOURCE_ZONE); iter != s->attrset.end()) {
    const bufferlist& zone_short_id_bl = iter->second;
    if (zone_short_id_bl.length()) {
      auto zbl = zone_short_id_bl.cbegin();
      try {
        decode(s->zone_short_id, zbl);
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: couldn't decode zone short id attr for object " << s->obj << ", non-critical error, ignoring" << dendl;
      }
    }
  }
  if (s->obj_tag.length()) {
    ldpp_dout(dpp, 20) << "get_obj_state: setting s->obj_tag to " << s->obj_tag.c_str() << dendl;
  } else {
    ldpp_dout(dpp, 20) << "get_obj_state: s->obj_tag was set empty" << dendl;
  }

  /* an object might not be olh yet, but could have olh id tag, so we should set it anyway if
   * it exist, and not only if is_olh() returns true
   */
  // 单独保存逻辑头身份，用于后续日志应用前的比较。
  if (iter = s->attrset.find(RGW_ATTR_OLH_ID_TAG); iter != s->attrset.end()) {
    s->olh_tag = iter->second;
  }

  if (is_olh(s->attrset)) {
    s->is_olh = true;

    ldpp_dout(dpp, 20) << __func__ << ": setting s->olh_tag to " << string(s->olh_tag.c_str(), s->olh_tag.length()) << dendl;

    // 未指定版本的普通读转向当前实例。
    if (need_follow_olh) {
      return get_olh_target_state(dpp, *octx, bucket_info, obj, s, psm, y);
    } else if (obj.key.have_null_instance() && !sm->manifest) {
      // read null version, and the head object only have olh info
      // 显式空版本只找到无清单的逻辑头时，不能把它当作零字节正文。
      s->exists = false;
      return -ENOENT;
    }
  }

  return 0;
}

// 对读取逻辑头期间的短暂冲突最多尝试五次。
int RGWRados::get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *octx,
                            RGWBucketInfo& bucket_info, const rgw_obj& obj,
                            RGWObjStateManifest** psm, bool follow_olh,
                            optional_yield y, bool assume_noent,
                            const rgw_placement_rule *placement_rule)
{
  int ret;
  unsigned attempts = 0;

  do {
    ret = get_obj_state_impl(dpp, octx, bucket_info, obj, psm,
                             follow_olh, y, assume_noent, placement_rule);
  } while (ret == -EAGAIN && ++attempts < 5);

  // 持续冲突转换成服务暂不可用，交由更高层决定是否重试。
  return ret == -EAGAIN ? -ERR_SERVICE_UNAVAILABLE : ret;
}

// 将同一缓存槽中的状态和可选清单拆给调用者。
int RGWRados::get_obj_state(const DoutPrefixProvider *dpp, RGWObjectCtx *rctx,
                            RGWBucketInfo& bucket_info, const rgw_obj& obj,
                            RGWObjState** pstate, RGWObjManifest** pmanifest,
                            bool follow_olh, optional_yield y, bool assume_noent)
{
  RGWObjStateManifest* sm = nullptr;
  int r = get_obj_state(dpp, rctx, bucket_info, obj, &sm,
                        follow_olh, y, assume_noent);
  if (pstate) {
    *pstate = &sm->state;
  }
  if (r < 0) {
    return r;
  }
  // 成功也可能没有条带清单，此时显式清空输出指针。
  if (pmanifest) {
    if (sm->manifest) {
      *pmanifest = &(*sm->manifest);
    } else {
      *pmanifest = nullptr;
    }
  }
  return 0;
}

// 获取当前可见实例的清单，允许没有清单的普通头对象。
int RGWRados::Object::get_manifest(const DoutPrefixProvider *dpp, RGWObjManifest **pmanifest, optional_yield y)
{
  RGWObjState *astate;
  int r = get_state(dpp, &astate, pmanifest, true, y);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 从当前可见对象读取单个属性，区分对象缺失和属性缺失。
int RGWRados::Object::Read::get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& dest, optional_yield y)
{
  RGWObjState *state;
  RGWObjManifest *manifest = nullptr;
  int r = source->get_state(dpp, &state, &manifest, true, y);
  if (r < 0)
    return r;
  if (!state->exists)
    return -ENOENT;
  if (!state->get_attr(name, dest))
    return -ENODATA;

  return 0;
}

// 缓存命中直接填充结果，否则发起异步头状态和属性查询。
int RGWRados::Object::Stat::stat_async(const DoutPrefixProvider *dpp)
{
  RGWObjectCtx& ctx = source->get_ctx();
  rgw_obj& obj = source->get_obj();
  RGWRados *store = source->get_store();

  RGWObjStateManifest *sm = ctx.get_state(obj);
  result.obj = obj;
  // 已经有属性快照时不分配异步完成句柄。
  if (sm->state.has_attrs) {
    state.ret = 0;
    result.size = sm->state.size;
    result.mtime = ceph::real_clock::to_timespec(sm->state.mtime);
    result.attrs = sm->state.attrset;
    result.manifest = sm->manifest;
    return 0;
  }

  string oid;
  string loc;
  get_obj_bucket_and_oid_loc(obj, oid, loc);

  int r = store->get_obj_head_ioctx(dpp, source->get_bucket_info(), obj, &state.io_ctx);
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  // 同一读操作取得物理头长度、修改时间和属性集合。
  op.stat2(&result.size, &result.mtime, NULL);
  op.getxattrs(&result.attrs, NULL);
  state.completion = librados::Rados::aio_create_completion(nullptr, nullptr);
  state.io_ctx.locator_set_key(loc);
  // 提交成功只表示请求已交给底层，调用方仍需等待。
  r = state.io_ctx.aio_operate(oid, state.completion, &op, NULL);
  if (r < 0) {
    ldpp_dout(dpp, 5) << __func__
						   << ": ERROR: aio_operate() returned ret=" << r
						   << dendl;
    return r;
  }

  return 0;
}


// 等异步状态读完成后释放句柄，再解析返回的清单。
int RGWRados::Object::Stat::wait(const DoutPrefixProvider *dpp)
{
  // 缓存路径没有待完成请求，直接返回已保存结果。
  if (!state.completion) {
    return state.ret;
  }

  // 完成后先取操作返回值，再归还句柄引用。
  state.completion->wait_for_complete();
  state.ret = state.completion->get_return_value();
  state.completion->release();

  if (state.ret != 0) {
    return state.ret;
  }

  return finish(dpp);
}

// 仅在读操作成功且存在清单属性时解码布局。
int RGWRados::Object::Stat::finish(const DoutPrefixProvider *dpp)
{
  map<string, bufferlist>::iterator iter = result.attrs.find(RGW_ATTR_MANIFEST);
  if (iter != result.attrs.end()) {
    bufferlist& bl = iter->second;
    auto biter = bl.cbegin();
    try {
      result.manifest.emplace();
      decode(*result.manifest, biter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": failed to decode manifest"  << dendl;
      return -EIO;
    }
  }

  return 0;
}

// 需要上下文时读取指定实例的状态，为操作附加并发写保护。
int RGWRados::append_atomic_test(const DoutPrefixProvider *dpp, RGWObjectCtx* octx,
                                 RGWBucketInfo& bucket_info, const rgw_obj& obj,
                                 ObjectOperation& op, RGWObjState **pstate,
				 RGWObjManifest** pmanifest, optional_yield y)
{
  // 没有请求上下文时不建立快照比较。
  if (!octx)
    return 0;

  int r = get_obj_state(dpp, octx, bucket_info, obj, pstate, pmanifest, false, y);
  if (r < 0)
    return r;

  return append_atomic_test(dpp, *pstate, op);
}

// 根据缓存标记决定是否在对象操作中比较头写标签。
int RGWRados::append_atomic_test(const DoutPrefixProvider *dpp,
                                 const RGWObjState* state,
                                 librados::ObjectOperation& op)
{
  // 未启用原子访问时允许操作直接执行。
  if (!state->is_atomic) {
    ldpp_dout(dpp, 20) << "state for obj=" << state->obj << " is not atomic, not appending atomic test" << dendl;
    return 0;
  }

  // 只有实际存在于头属性中的标签才可用作相等条件。
  if (state->obj_tag.length() > 0 && !state->fake_tag) {// check for backward compatibility
    op.cmpxattr(RGW_ATTR_ID_TAG, LIBRADOS_CMPXATTR_OP_EQ, state->obj_tag);
  } else {
    ldpp_dout(dpp, 20) << "state->obj_tag is empty, not appending atomic test" << dendl;
  }
  return 0;
}

// 通过对象绑定的桶和请求上下文读取状态。
int RGWRados::Object::get_state(const DoutPrefixProvider *dpp, RGWObjState **pstate, RGWObjManifest **pmanifest, bool follow_olh, optional_yield y, bool assume_noent)
{
  return store->get_obj_state(dpp, &ctx, bucket_info, obj, pstate, pmanifest, follow_olh, y, assume_noent);
}

// 丢弃当前对象的旧快照，使下一次访问可观察并发写入。
void RGWRados::Object::invalidate_state()
{
  ctx.invalidate(obj);
}

// 去掉待写实例号并跟随逻辑头，取得条件判断针对的当前版本。
int RGWRados::Object::get_current_version_state(const DoutPrefixProvider *dpp, RGWObjState*& current_state, optional_yield y)
{
  // objects in versioning-enabled buckets don't get overwritten.
  // preconditions refer to the current version instead
  current_state = state;
  rgw_obj current_obj = obj;
  current_obj.key.instance.clear();
  constexpr bool follow_olh = true; // look up current version
  int r = store->get_obj_state(dpp, &ctx, bucket_info, current_obj,
                           &current_state, nullptr, follow_olh, y);
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to load current version or no current object version for preconditions on " << current_obj << dendl;
    // 查询失败时清空输出，避免误用待写实例的状态。
    current_state = nullptr;
    return r;
  } else {
    ldpp_dout(dpp, 4) << "loaded current object " << current_state->obj
                      << " for preconditions" << dendl;
  }

  return 0;
}

// 在提交修改前按当前对象状态检查大小、修改时间和摘要条件。
int RGWRados::Object::check_preconditions(const DoutPrefixProvider *dpp, std::optional<uint64_t> size_match,
                                            ceph::real_time last_mod_time_match, bool high_precision_time,
                                            const char *if_match, const char *if_nomatch, RGWObjState& current_state, optional_yield y)
{
  // 可选大小为零也构成约束，只有未提供时才跳过。
  if (size_match.has_value()) {
    ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions size_match: " << size_match.value() << ", size: " << current_state.size << dendl;
      if (current_state.size != size_match) {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  if (!real_clock::is_zero(last_mod_time_match)) {
    struct timespec ctime = ceph::real_clock::to_timespec(current_state.mtime);
    struct timespec last_mod_time = ceph::real_clock::to_timespec(last_mod_time_match);
    // 未启用高精度时用整秒判等。
    if (!high_precision_time) {
      ctime.tv_nsec = 0;
      last_mod_time.tv_nsec = 0;
    }

    ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions If-Match-Last-Modified-Time: " << last_mod_time_match
                       << ", Last-Modified: " << ctime << ", with high_precision_time:" << high_precision_time << dendl;
    if (ctime != last_mod_time) {
      return -ERR_PRECONDITION_FAILED;
    }
  }

  using namespace std::string_literals;
  if (if_match) {
    // 通配匹配要求对象存在，无需比较具体摘要。
    if (if_match == "*"sv) {
      // test the object is existing
      if (!current_state.exists) {
        return -ENOENT;
      }
    } else {
      bufferlist bl;
      // 指定摘要先去掉请求引号，再按已存摘要长度比较。
      if (current_state.get_attr(RGW_ATTR_ETAG, bl)) {
        string if_match_str = rgw_string_unquote(if_match);
        string etag = string(bl.c_str(), bl.length());
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match: " << if_match_str << ", etag: " << etag << dendl;
        if (if_match_str.compare(0, etag.length(), etag.c_str(), etag.length()) != 0) {
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match object has no etag" << dendl;
        // 缺少摘要时区分对象不存在和已存在但不满足条件。
        return (!current_state.exists)? -ENOENT: -ERR_PRECONDITION_FAILED;
      }
    }
  }

  if (if_nomatch) {
    // 通配不匹配要求当前对象不存在。
    if (if_nomatch == "*"sv) {
      // test the object is NOT existing
      if (current_state.exists) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      bufferlist bl;
      // 指定排除值时只有读到匹配摘要才拒绝此次修改。
      if (current_state.get_attr(RGW_ATTR_ETAG, bl)) {
        string if_nomatch_str = rgw_string_unquote(if_nomatch);
        string etag = string(bl.c_str(), bl.length());
        ldpp_dout(dpp, 10) << "RGWRados::Object::check_preconditions if_match: " << if_nomatch_str << ", etag: " << etag << dendl;
        if (if_nomatch_str.compare(0, etag.length(), etag.c_str(), etag.length()) == 0) {
          return -ERR_PRECONDITION_FAILED;
        }
      }
    }
  }

  return 0;
}

// 在同一个头写操作内串起旧状态检查、重置和新写标签。
int RGWRados::Object::prepare_atomic_modification(const DoutPrefixProvider *dpp, ObjectWriteOperation& op, bool reset_obj,
                                                  const string *ptag, bool modify_tail, bool set_attr_id_tag, optional_yield y)
{
  // 非原子路径只按需重置旧头，跳过后面的标签生成。
  if (!state->is_atomic) {
    ldpp_dout(dpp, 20) << "prepare_atomic_modification: state is not atomic. state=" << (void *) state << dendl;

    if (reset_obj) {
      op.create(false);
      store->remove_rgw_head_obj(op); // we're not dropping reference here, actually removing object
    }

    return 0;
  }

  // 调用方要求保护时先比较旧标签，防止检查后对象被替换。
  if (set_attr_id_tag) {
    /* first verify that the object wasn't replaced under */
    op.cmpxattr(RGW_ATTR_ID_TAG, LIBRADOS_CMPXATTR_OP_EQ, state->obj_tag);
    // FIXME: need to add FAIL_NOTEXIST_OK for racing deletion
  }

  if (reset_obj) {
    // 已存在的头按保留逻辑头属性的方式重置。
    if (state->exists) {
      op.create(false);
      store->remove_rgw_head_obj(op);
    } else {
      // 猜测或已知不存在时使用排他创建，让并发创建表现为冲突。
      op.create(true);
    }
  }

  // 优先复用请求标签，否则为此次写入生成新标签。
  if (ptag) {
    state->write_tag = *ptag;
  } else {
    append_rand_alpha(store->ctx(), state->write_tag, state->write_tag, 32);
  }
  bufferlist bl;
  // 编码包含结尾空字符，后续比较必须使用相同字节串。
  bl.append(state->write_tag.c_str(), state->write_tag.size() + 1);

  ldpp_dout(dpp, 10) << "setting object write_tag=" << state->write_tag << dendl;

  op.setxattr(RGW_ATTR_ID_TAG, bl);
  // 只有尾部引用随本次写改变时才同步更新尾标签。
  if (modify_tail) {
    op.setxattr(RGW_ATTR_TAIL_TAG, bl);
  }

  return 0;
}

/**
 * Set an attr on an object.
 * bucket: name of the bucket holding the object
 * obj: name of the object to set the attr on
 * name: the attr to set
 * bl: the contents of the attr
 * Returns: 0 on success, -ERR# otherwise.
 */
// 单属性写复用批量更新路径并请求记录变更。
int RGWRados::set_attr(const DoutPrefixProvider *dpp, RGWObjectCtx* octx, RGWBucketInfo& bucket_info, const rgw_obj& obj, const char *name, bufferlist& bl, optional_yield y)
{
  map<string, bufferlist> attrs;
  attrs[name] = bl;
  return set_attrs(dpp, octx, bucket_info, obj, attrs, NULL, y, true);
}

// 修改头属性后重新提交目录摘要，未改动字段从旧快照补齐。
int RGWRados::set_attrs(const DoutPrefixProvider *dpp, RGWObjectCtx* octx, RGWBucketInfo& bucket_info, const rgw_obj& src_obj,
                        map<string, bufferlist>& attrs,
                        map<string, bufferlist>* rmattrs,
                        optional_yield y,
                        bool log_op)
{
  rgw_obj obj = src_obj;
  // 将显式空版本规范化为物理头的空实例号。
  if (obj.key.instance == "null") {
    obj.key.instance.clear();
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  ObjectWriteOperation op;
  RGWObjState *state = NULL;
  RGWObjManifest *manifest = nullptr;

  // 用当前快照为同一笔属性修改附加标签比较。
  r = append_atomic_test(dpp, octx, bucket_info, obj, op, &state, &manifest, y);
  if (r < 0)
    return r;

  // ensure null version object exist
  // 没有清单时不能把显式空版本的属性写到纯逻辑头上。
  if (src_obj.key.instance == "null" && !manifest) {
    return -ENOENT;
  }

  map<string, bufferlist>::iterator iter;
  // 先排入删除项，再按本次非空属性覆盖。
  if (rmattrs) {
    for (iter = rmattrs->begin(); iter != rmattrs->end(); ++iter) {
      const string& name = iter->first;
      op.rmxattr(name.c_str());
    }
  }

  const rgw_bucket& bucket = obj.bucket;

  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    // 空属性值在设置循环中被跳过，不代表删除操作。
    if (!bl.length())
      continue;

    op.setxattr(name.c_str(), bl);

    // 删除时间还需登记过期提示，实际删除前会复核时间是否仍匹配。
    if (name.compare(RGW_ATTR_DELETE_AT) == 0) {
      real_time ts;
      try {
        decode(ts, bl);

        rgw_obj_index_key obj_key;
        obj.key.get_index_key(&obj_key);

        obj_expirer->hint_add(dpp, ts, bucket.tenant, bucket.name, bucket.bucket_id, obj_key);
      } catch (buffer::error& err) {
	ldpp_dout(dpp, 0) << "ERROR: failed to decode " RGW_ATTR_DELETE_AT << " attr" << dendl;
      }
    }
  }

  // 没有任何待执行操作就无需启动索引事务。
  if (!op.size())
    return 0;

  // remove replication-trace attr to be able to re-replicate an object when metadata changes
  bufferlist bl;
  const string replication_trace = RGW_ATTR_OBJ_REPLICATION_TRACE;
  bool removed_attr{false};
  // 属性查询返回布尔值，转为整数后不会小于零，缺键也会排入删除操作。
  r = state->get_attr(replication_trace, bl);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "ERROR: cannot remove attr " << replication_trace.c_str() << dendl;
  } else {
    op.rmxattr(replication_trace.c_str());
    removed_attr = true;
  }

  bl.clear();

  RGWRados::Bucket bop(this, bucket_info);
  RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

  if (state) {
    string tag;
    // 生成新的头写身份，并以相同标识准备索引更新。
    append_rand_alpha(cct, tag, tag, 32);
    state->write_tag = tag;
    // 属性写同样需要准备目录项，不能等到修改头以后再补登记。
    r = index_op.prepare(dpp, CLS_RGW_OP_ADD, &state->write_tag, y);

    if (r < 0)
      return r;

    bl.append(tag.c_str(), tag.size() + 1);
    // 只改变头标签，不更换未改动的尾部引用标签。
    op.setxattr(RGW_ATTR_ID_TAG,  bl);
  }


  /* As per https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html, 
   * the only way for users to modify object metadata is to make a copy of the object and
   * set the metadata.
   * Hence do not update mtime for any other attr changes */
  real_time mtime = state->mtime;
  bufferlist internal_mtime_bl;
  // 需要记录变更时把修改时间推进一纳秒，区分同一对象的属性更新。
  if (log_op) {
    // make a tiny adjustment to the existing mtime so that fetch_remote_obj()
    // won't return ERR_NOT_MODIFIED when syncing the modified object
    mtime += ceph::timespan{std::chrono::nanoseconds{1}};

    // sync compares the later of mtime and the internal mtime that a cloud
    // restore sets, so move that past the previous value as well
    obj_time_weight weight;
    weight.init(state);
    // 若内部时间仍不早于新时间，还需从更晚的内部时间继续推进。
    if (weight.mtime >= mtime) {
      weight.mtime += ceph::timespan{std::chrono::nanoseconds{1}};
      encode(weight.mtime, internal_mtime_bl);
      op.setxattr(RGW_ATTR_INTERNAL_MTIME, internal_mtime_bl);
    }
  }
  struct timespec mtime_ts = real_clock::to_timespec(mtime);
  op.mtime2(&mtime_ts);
  auto& ioctx = ref.ioctx;
  version_t epoch = 0;
  // 先提交属性变更，取得对应写版本后才能完成目录更新。
  r = rgw_rados_operate(dpp, ioctx, ref.obj.oid, std::move(op), y, 0, nullptr, &epoch);
  if (state) {
    if (r >= 0) {
      ACLOwner owner;
      // 新访问策略优先，未修改时从旧策略还原目录所有者。
      if (iter = attrs.find(RGW_ATTR_ACL); iter != attrs.end()) {
        (void) decode_policy(dpp, iter->second, &owner);
      } else if (iter = state->attrset.find(RGW_ATTR_ACL);
                 iter != state->attrset.end()) {
        (void) decode_policy(dpp, iter->second, &owner);
      }
      std::string etag;
      // 增量更新未携带摘要时保留旧摘要。
      if (iter = attrs.find(RGW_ATTR_ETAG); iter != attrs.end()) {
        etag = rgw_bl_str(iter->second);
      } else if (iter = state->attrset.find(RGW_ATTR_ETAG);
                 iter != state->attrset.end()) {
        etag = rgw_bl_str(iter->second);
      }
      std::string content_type;
      // 内容类型也要从完整状态补齐，否则列表字段可能被清空。
      if (iter = attrs.find(RGW_ATTR_CONTENT_TYPE); iter != attrs.end()) {
        content_type = rgw_bl_str(iter->second);
      } else if (iter = state->attrset.find(RGW_ATTR_CONTENT_TYPE);
                 iter != state->attrset.end()) {
        content_type = rgw_bl_str(iter->second);
      }
      string storage_class;
      // 先确定普通存储类别，临时恢复对象随后会覆盖展示值。
      if (iter = attrs.find(RGW_ATTR_STORAGE_CLASS); iter != attrs.end()) {
        storage_class = rgw_bl_str(iter->second);
      } else if (iter = state->attrset.find(RGW_ATTR_STORAGE_CLASS);
                 iter != state->attrset.end()) {
        storage_class = rgw_bl_str(iter->second);
      }
      int64_t poolid = ioctx.get_id();

      /*
       * Retain Object category as CloudTiered for a cloud-tiered stub, while
       * restore is in progress or failed or if its temporarily restored copy.
       * Check new attrs first, fall back to existing attrs for partial updates.
       */
      // 以清单类别为基础，再按恢复状态校正索引中的对象类别。
      RGWObjCategory category = (manifest && manifest->is_tier_type_s3()) ?
                                RGWObjCategory::CloudTiered : RGWObjCategory::Main;
      bufferlist rs_bl, rt_bl;
      if (auto it = attrs.find(RGW_ATTR_RESTORE_STATUS); it != attrs.end()) {
        rs_bl = it->second;
      } else if (auto it2 = state->attrset.find(RGW_ATTR_RESTORE_STATUS);
                 it2 != state->attrset.end()) {
        rs_bl = it2->second;
      }
      if (rs_bl.length()) {
        try {
          using ceph::decode;
          rgw::sal::RGWRestoreStatus st = rgw::sal::RGWRestoreStatus::None;
          auto bl_iter = rs_bl.cbegin();
          decode(st, bl_iter);

          // 尚未完成恢复的对象继续按云分层对象归类。
          if (st != rgw::sal::RGWRestoreStatus::CloudRestored) {
            category = RGWObjCategory::CloudTiered;
          } else { // check if its temporary copy
            // 已恢复时还需区分临时副本和永久迁回。
            if (auto it = attrs.find(RGW_ATTR_RESTORE_TYPE); it != attrs.end()) {
              rt_bl = it->second;
            } else if (auto it2 = state->attrset.find(RGW_ATTR_RESTORE_TYPE);
                       it2 != state->attrset.end()) {
              rt_bl = it2->second;
            }
            if (rt_bl.length()) {
              rgw::sal::RGWRestoreType rt;
              decode(rt, rt_bl);

              // 临时副本保留云端分类，并优先展示原来的云存储类别。
              if (rt == rgw::sal::RGWRestoreType::Temporary) {
                category = RGWObjCategory::CloudTiered;
                // temporary restore; set storage-class to cloudtier storage class
                bufferlist sc_bl;
                if (auto it = attrs.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
                    it != attrs.end()) {
                  sc_bl = it->second;
                } else if (auto it2 = state->attrset.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
                           it2 != state->attrset.end()) {
                  sc_bl = it2->second;
                }
                if (sc_bl.length()) {
                  storage_class = rgw_bl_str(sc_bl);
                }
              }
            }
          }
        } catch (buffer::error& err) {
        }
      }
      // extract restore fields for index, with partial-update fallback
      uint8_t idx_restore_status = 0;
      ceph::real_time idx_restore_expiry_date;
      // 状态和到期时间逐键回退到旧属性，单字段修改不会丢掉另一字段。
      decode_restore_index_fields(attrs, &state->attrset,
                                  idx_restore_status, idx_restore_expiry_date);

	    ldpp_dout(dpp, 20) << "Setting obj category:" << category << ", storage_class:" << storage_class << dendl;
      // 正文未重写，目录更新沿用原存储长度和计费长度。
      r = index_op.complete(dpp, poolid, epoch, state->size, state->accounted_size,
                            mtime, etag, content_type, storage_class, owner,
                            category, nullptr, y, nullptr, false, log_op,
                            idx_restore_status, idx_restore_expiry_date);
    } else {
      // 此处属性写失败直接尝试取消准备记录，与完整写的超时分支不同。
      int ret = index_op.cancel(dpp, nullptr, y, log_op);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: complete_update_index_cancel() returned ret=" << ret << dendl;
      }
    }
  }
  // 提交阶段失败时不继续把新值并入请求缓存。
  if (r < 0)
    return r;

  if (state) {
    // 先替换快照中的写标签，再删除不再保留的属性。
    state->obj_tag.swap(bl);
    if (rmattrs) {
      for (iter = rmattrs->begin(); iter != rmattrs->end(); ++iter) {
        state->attrset.erase(iter->first);
      }
    }

    // 复制轨迹的隐式删除也要反映到缓存。
    if (removed_attr) {
        state->attrset.erase(replication_trace);
    }

    // 合并请求属性，并同步本次额外生成的内部时间。
    for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
      state->attrset[iter->first] = iter->second;
    }
    if (internal_mtime_bl.length()) {
      state->attrset[RGW_ATTR_INTERNAL_MTIME] = std::move(internal_mtime_bl);
    }

    auto iter = state->attrset.find(RGW_ATTR_ID_TAG);
    // 旧缓存已有标签属性时使其与独立标签字段保持一致。
    if (iter != state->attrset.end()) {
      iter->second = state->obj_tag;
    }

    state->mtime = mtime;
  }

  return 0;
} /* RGWRados::set_attrs() */

// 从整对象清单定位指定分段，必要时按条带重建该段的局部清单。
int RGWRados::get_part_obj_state(const DoutPrefixProvider* dpp, optional_yield y,
				 RGWRados* store, RGWBucketInfo& bucket_info,
				 RGWObjectCtx* rctx, RGWObjManifest* manifest,
				 int part_num, int* parts_count,
				 uint64_t* part_offset_out, bool prefetch,
				 RGWObjState** pstate, RGWObjManifest** pmanifest)
{
  // 没有清单或清单不含分段编号时无法按分段寻址。
  if (!manifest) {
    return -ERR_INVALID_PART;
  }
  // navigate to the requested part in the manifest
  RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
  const int last_part_id = end.get_cur_part_id();
  if (last_part_id == 0) { // not multipart
    ldpp_dout(dpp, 20) << "object does not have a multipart manifest" << dendl;
    return -ERR_INVALID_PART;
  }
  if (parts_count) {
    // when a multipart upload only contains a single part, the last part id
    // is off by one. don't let parts_count go to 0
    // 按结束迭代器的编号推算段数，单段情况至少返回一。
    *parts_count = std::max(1, last_part_id - 1);
  }
  ldpp_dout(dpp, 20) << "seeking to part #" << part_num
      << " in the object manifest" << dendl;
  // 查找目标段起点，不能把任意尾条带当成分段头。
  RGWObjManifest::obj_iterator iter = manifest->obj_find_part(dpp, part_num);
  if (iter == end) { // part number not found
    ldpp_dout(dpp, 20) << "failed to find part #" << part_num
        << " in the object manifest" << dendl;
    return -ERR_INVALID_PART;
  }
  auto head_obj = iter.get_location().get_head_obj();
  if (!head_obj) { // iterator points to a tail object
    ldpp_dout(dpp, 20) << "object manifest for part #" << part_num
        << " points to a tail object" << dendl;
    return -ERR_INVALID_PART;
  }
  // 保存该段在整对象存储布局中的起始字节偏移。
  const auto part_offset = iter.get_ofs();
  if (part_offset_out) {
    *part_offset_out = part_offset;
  }

  // read the part's head object
  // 把预读请求转到本次实际访问的分段头。
  if (prefetch) {
    rctx->set_prefetch_data(*head_obj);
  }
  RGWObjStateManifest* sm = nullptr;
  constexpr bool follow_olh = false; // parts aren't versioned
  // the part head is written with the upload's tail placement
  // 分段属于整对象尾部，优先按尾部放置规则读取。
  const rgw_placement_rule& part_placement = manifest->get_tail_placement().placement_rule;
  int r = store->get_obj_state(dpp, rctx, bucket_info, *head_obj,
                               &sm, follow_olh, y, false, &part_placement);
  if (r < 0) {
    return r;
  }

  // for backward compatibility:
  //   parts written before tracker #49128 (v16.2.8) have their head attrs in a zero-size object
  //   in the bucket's default pool, and their data in the tail placement's pool without attrs
  // 非默认池中找不到有效分段头时丢弃快照，兼容旧桶放置方式。
  if (part_placement != bucket_info.placement_rule &&
      (!sm->state.exists || !sm->state.attrset.count(RGW_ATTR_ETAG))) {
    rctx->invalidate(*head_obj);
    r = store->get_obj_state(dpp, rctx, bucket_info, *head_obj,
                             &sm, follow_olh, y);
    if (r < 0) {
      return r;
    }
  }

  *pstate = &sm->state;

  // if the part has its own manifest, use it directly
  // 分段已有独立清单就直接返回，避免重复生成。
  if (sm->manifest) {
    *pmanifest = &*sm->manifest;
    return 0;
  }

  // create a new manifest for just this part
  sm->manifest.emplace();
  RGWObjManifest& part_manifest = *sm->manifest;
  // 从整对象迭代器继承条带大小及目标段号。
  part_manifest.set_multipart_part_rule(iter.get_stripe_size(), part_num);

  // 分段覆盖前缀优先，缺失才沿用整对象前缀。
  if (auto& prefix = iter.get_cur_override_prefix(); !prefix.empty()) {
    // the part was reuploaded with a different prefix
    part_manifest.set_prefix(prefix);
  } else {
    part_manifest.set_prefix(manifest->get_prefix());
  }

  RGWObjManifest::generator gen;
  // 用原始放置和分段头初始化局部清单生成器。
  gen.create_begin(store->ctx(), &part_manifest,
                   manifest->get_head_placement_rule(),
                   &manifest->get_tail_placement().placement_rule,
                   head_obj->bucket, *head_obj);

  // copy each of the part's stripes into the new manifest. the final call to
  // create_next() uses the starting offset of the next part
  do {
    ++iter;
    // 每次减去段起点转为段内累计长度，遇到下一段就停止。
    gen.create_next(iter.get_ofs() - part_offset);
  } while (iter != end && iter.get_cur_part_id() == part_num);

  // update the object size
  sm->state.size = part_manifest.get_obj_size();
  // 只有未压缩时才用重建后的段长覆盖计费长度。
  if (!sm->state.attrset.count(RGW_ATTR_COMPRESSION)) {
    sm->state.accounted_size = sm->state.size;
  }

  *pmanifest = &part_manifest;
  return 0;
}

// 解析实际读取的版本及分段，准备物理读上下文并检查请求条件。
int RGWRados::Object::Read::prepare(optional_yield y, const DoutPrefixProvider *dpp)
{
  RGWRados *store = source->get_store();
  CephContext *cct = store->ctx();
  RGWObjectCtx& obj_ctx = source->get_ctx();

  bufferlist etag;

  map<string, bufferlist>::iterator iter;

  bool part_prefetch = false;
  if (params.part_num) {
    // prefetch from the part's head object instead of the multipart head
    auto sm = obj_ctx.get_state(source->get_obj());
    // 读指定分段时先取走整对象预读标志，稍后交给分段头。
    part_prefetch = std::exchange(sm->state.prefetch_data, false);
  }

  RGWObjState *astate;
  RGWObjManifest *manifest = nullptr;
  // 先解析当前可见实例及其完整清单。
  int r = source->get_state(dpp, &astate, &manifest, true, y);
  if (r < 0)
    return r;

  if (manifest /* params.parts_count */) {
      RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
      auto cur_part_id = end.get_cur_part_id();
      // 末端编号非零才报告分段数，兼容单段清单。
      if (cur_part_id != 0 ) {
	/* end.get_cur_part_id() returns 0 for non-multipart manifests */
	params.parts_count = (cur_part_id == 1) ? 1 : cur_part_id - 1;
      }
  }

  // 状态查询成功也可能只是命中了不存在的缓存。
  if (!astate->exists) {
    return -ENOENT;
  }

  // 请求跟踪对象版本时复制当前读快照的版本信息。
  if (params.objv_tracker) {
    *params.objv_tracker = astate->objv_tracker;
  }

  RGWBucketInfo& bucket_info = source->get_bucket_info();

  if (params.part_num) {
    // capture whole-object state before the redirect swaps astate to the part head
    const bool compressed = astate->attrset.count(RGW_ATTR_COMPRESSION);
    map<string, bufferlist> src_attrset;
    // 切换到分段状态前保存整对象的加密参数和摘要。
    for (auto& iter : astate->attrset) {
      if (boost::algorithm::starts_with(iter.first, RGW_ATTR_CRYPT_PREFIX)) {
        ldpp_dout(dpp, 4) << "get src crypt attr: " << iter.first << dendl;
        src_attrset[iter.first] = iter.second;
      } else if (iter.first == RGW_ATTR_ETAG) {
        ldpp_dout(dpp, 4) << "copy src etag attr: " << iter.first << dendl;
        src_attrset[iter.first] = iter.second;
      }
    }

    // accounted_size holds the plaintext total (recovered for compressed/AEAD)
    // 先保存整对象明文长度，切换后状态长度只代表一个段。
    uint64_t plaintext_obj_size = astate->accounted_size;
    // the compression block map is only needed to locate a multipart part
    RGWCompressionInfo cs_info;
    if (compressed && params.parts_count) {
      bool ignored = false;
      // 压缩块表无法解析时不根据不完整布局推算响应范围。
      if (rgw_compression_info_from_attrset(astate->attrset, ignored, cs_info) < 0) {
        cs_info.blocks.clear(); // decode failed: leave the header off below
      }
    }
    const bool aead =
        is_aead_mode(get_str_attribute(astate->attrset, RGW_ATTR_CRYPT_MODE));
    // only AEAD expands the data, so only an AEAD part needs the offset walk below;
    // capture its whole-object manifest and size first.
    // 保留原清单用于认证加密分段边界换算。
    RGWObjManifest* const whole_manifest = aead ? manifest : nullptr;
    const uint64_t whole_stored_size = astate->size;
    // AEAD plaintext total: prefer the stored original size; the walk refines it
    const bool have_aead_total = aead && !compressed &&
        rgw_get_aead_original_size(dpp, astate->attrset, &plaintext_obj_size);
    int parts_count = 0;
    uint64_t part_ofs = 0;
    // use the manifest to redirect to the requested part number
    // 按段号切换到分段状态，同时取得它在存储数据中的偏移。
    r = get_part_obj_state(dpp, y, store, bucket_info, &source->get_ctx(),
                           manifest, *params.part_num, &parts_count,
                           &part_ofs, part_prefetch, &astate, &manifest);
    // 普通对象请求第一段时可回退到整对象读取。
    if (r == -ERR_INVALID_PART && *params.part_num == 1) {
      // for non-multipart uploads, treat requests for the first part as a
      // request for the entire range. this behavior is expected by the java
      // sdk's TransferManager.download()
      ldpp_dout(dpp, 4) << "requested part #" << *params.part_num
          << ": " << cpp_strerror(r) << dendl;
      // part 1 of a non-multipart object spans the whole object: report a full range.
      // the !parts_count guard excludes a multipart object merely missing part 1.
      if (plaintext_obj_size && !params.parts_count) {
        params.part_ofs = 0;
        params.full_obj_size = plaintext_obj_size;
      }
    } else if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to read part #" << *params.part_num
          << ": " << cpp_strerror(r) << dendl;
      // 其他定位错误或物理分段缺失均按无效分段处理。
      return -ERR_INVALID_PART;
    } else if (!astate->exists) {
      ldpp_dout(dpp, 4) << "part #" << *params.part_num
          << " does not exist" << dendl;
      return -ERR_INVALID_PART;
    } else {
      params.parts_count = parts_count;
      // recover the part's plaintext start offset: a plain/CBC/compressed part's stored
      // offset locates it, an AEAD part needs the tag expansion undone; else omit.
      std::optional<uint64_t> plaintext_part_ofs;
      // 未使用认证加密时先沿用存储偏移，若有压缩还需后续换算。
      if (!aead) {
        plaintext_part_ofs = part_ofs;
      } else if (whole_manifest) {
        // walk the part boundaries, summing plaintext sizes and recording the requested
        // part's start; stop there unless the total is unknown, then sum to the end.
        const bool need_total = !have_aead_total && !compressed;
        uint64_t decrypted = 0;
        uint64_t previous = 0;
        const auto end = whole_manifest->obj_end(dpp);
        // 只在各段首条带计算边界，分段独立扣除认证开销。
        for (auto mi = whole_manifest->obj_begin(dpp); mi != end; ++mi) {
          if (mi.get_cur_stripe() != 0) {
            continue;
          }
          const uint64_t boundary = mi.get_ofs();
          decrypted += aead_encrypted_to_plaintext_size(boundary - previous, dpp);
          // 到达所求分段时保存累计明文偏移，已知总长即可停止。
          if (boundary == part_ofs) {
            plaintext_part_ofs = decrypted;
            if (!need_total) {
              break;
            }
          }
          previous = boundary;
        }
        // 没有可信原长时再补上最后一段的明文长度。
        if (need_total) {
          decrypted += aead_encrypted_to_plaintext_size(whole_stored_size - previous, dpp);
          plaintext_obj_size = decrypted;
        }
      }
      // 压缩对象还需将解密后的块偏移映射回未压缩位置。
      if (compressed && plaintext_part_ofs) {
        plaintext_part_ofs =
            compress_block_plaintext_offset(*plaintext_part_ofs, cs_info);
      }
      // 只有偏移和总长可用才向调用方提供完整范围信息。
      if (plaintext_part_ofs && plaintext_obj_size) {
        params.part_ofs = *plaintext_part_ofs;
        params.full_obj_size = plaintext_obj_size;
      }
    }

    for (auto& iter : src_attrset) {
      /*
       * Skip object-level crypt attrs (ORIGINAL_SIZE, PARTS) that describe the
       * whole object and would break a single-part read. PART_NUMS passes
       * through; it carries the per-part (num, salt) needed to derive this
       * part's key.
       */
      // 整对象原长及分段表不能当作当前单段的属性。
      if (iter.first == RGW_ATTR_CRYPT_ORIGINAL_SIZE ||
          iter.first == RGW_ATTR_CRYPT_PARTS) {
        ldpp_dout(dpp, 4) << "skip crypt attr for part read: " << iter.first << dendl;
        continue;
      }
      ldpp_dout(dpp, 4) << "copy crypt attr: " << iter.first << dendl;
      // 其余加密属性只在分段本身缺失时继承。
      if (astate->attrset.find(iter.first) == astate->attrset.end()) {
        astate->attrset[iter.first] = std::move(iter.second);
      }
    }
    auto etag_iter = src_attrset.find(RGW_ATTR_ETAG);
    if (etag_iter != src_attrset.end()) {
      ldpp_dout(dpp, 4) << "overwrite etag to " << etag_iter->second << dendl;
      // 对外返回的是整对象摘要，即使本次只读一个段。
      astate->attrset[RGW_ATTR_ETAG] = etag_iter->second;
    }
  }

  // 后续读操作绑定解析后的实际对象，并按池缓存访问上下文。
  state.obj = astate->obj;
  store->obj_to_raw(bucket_info.placement_rule, state.obj, &state.head_obj);

  state.cur_pool = state.head_obj.pool;
  state.cur_ioctx = &state.io_ctxs[state.cur_pool];

  r = store->get_obj_head_ioctx(dpp, bucket_info, state.obj, state.cur_ioctx);
  if (r < 0) {
    return r;
  }
  // 按需返回实际目标对象、属性和修改时间。
  if (params.target_obj) {
    *params.target_obj = state.obj;
  }
  if (params.attrs) {
    *params.attrs = astate->attrset;
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
      for (iter = params.attrs->begin(); iter != params.attrs->end(); ++iter) {
        ldpp_dout(dpp, 20) << "Read xattr rgw_rados: " << iter->first << dendl;
      }
    }
  }

  if (params.lastmod) {
    *params.lastmod = astate->mtime;
  }

  /* Convert all times go GMT to make them compatible */
  // 使用相同精度构造源状态与请求边界的比较权重。
  if (conds.mod_ptr || conds.unmod_ptr) {
    obj_time_weight src_weight;
    src_weight.init(astate);
    src_weight.high_precision = conds.high_precision_time;

    obj_time_weight dest_weight;
    dest_weight.high_precision = conds.high_precision_time;

    // 存在排除摘要条件时优先按摘要判断是否未修改。
    if (conds.mod_ptr && !conds.if_nomatch) {
      dest_weight.init(*conds.mod_ptr, conds.mod_zone_id, conds.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-Modified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      // 源没有严格更新时返回未修改。
      if (!(dest_weight < src_weight)) {
        return -ERR_NOT_MODIFIED;
      }
    }

    // 有匹配摘要条件时跳过修改时间上界判断。
    if (conds.unmod_ptr && !conds.if_match) {
      dest_weight.init(*conds.unmod_ptr, conds.mod_zone_id, conds.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-UnModified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      if (dest_weight < src_weight) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  if (conds.if_match || conds.if_nomatch) {
    // 读取对象摘要供两类条件共用，失败直接上报。
    r = get_attr(dpp, RGW_ATTR_ETAG, etag, y);
    if (r < 0)
      return r;

    if (conds.if_match) {
      string if_match_str = rgw_string_unquote(conds.if_match);
      // 通配匹配只要求存在，指定摘要不符则前置条件失败。
      if (if_match_str.compare("*") != 0) {
        ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-Match: " << if_match_str << dendl;
        if (if_match_str.compare(0, etag.length(), etag.c_str(), etag.length()) != 0) {
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << dendl;
      }
    }

    if (conds.if_nomatch) {
      string if_nomatch_str = rgw_string_unquote(conds.if_nomatch);
      // 排除通配符命中已有对象时按未修改返回。
      if (if_nomatch_str.compare("*") == 0) {
        ldpp_dout(dpp, 10) << "If-NoMatch: " << if_nomatch_str << dendl;
        return -ERR_NOT_MODIFIED;
      }
      ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-NoMatch: " << if_nomatch_str << dendl;
      if (if_nomatch_str.compare(0, etag.length(), etag.c_str(), etag.length()) == 0) {
        return -ERR_NOT_MODIFIED;
      }
    }
  }

  // 条件通过后再回填本次可读长度和版本。
  if (params.obj_size) {
    *params.obj_size = astate->size;
  }
  if (params.epoch) {
    *params.epoch = astate->epoch;
  }

  return 0;
}

// 将后缀范围或开放终点换算为包含最后一个字节的闭区间。
int RGWRados::Object::Read::range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end)
{
  // 负起点按距末尾的字节数计算，超过全长时从零开始。
  if (ofs < 0) {
    ofs += obj_size;
    if (ofs < 0)
      ofs = 0;
    end = obj_size - 1;
  } else if (end < 0) {
    end = obj_size - 1;
  }

  // 非空对象起点越界返回范围错误，终点越界则截到末字节。
  if (obj_size > 0) {
    if (ofs >= (off_t)obj_size) {
      return -ERANGE;
    }
    if (end >= (off_t)obj_size) {
      end = obj_size - 1;
    }
  }
  return 0;
}

// 在索引操作期间处理陈旧分片引用及重分片忙返回值。
int RGWRados::Bucket::UpdateIndex::guard_reshard(const DoutPrefixProvider *dpp, const rgw_obj& obj_instance, BucketShard **pbs, std::function<int(BucketShard *)> call, optional_yield y)
{
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;
  int r = 0;

#define NUM_RESHARD_RETRIES 10
  for (int i = 0; i < NUM_RESHARD_RETRIES; ++i) {
    // 每轮重新取得可用分片，定位错误直接返回。
    int ret = get_bucket_shard(&bs, dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to get BucketShard object. obj=" << 
        obj_instance.key << ". ret=" << ret << dendl;
      return ret;
    }

    r = call(bs);
    // 分片消失时丢弃缓存的分片引用，下一轮按布局重新打开。
    if (r == -ENOENT) {
      ldpp_dout(dpp, 10) << "ENOENT in guard_reshard(), likely bucket resharding, retrying" << dendl;
      invalidate_bs();
      continue;
    }

    // 仅重分片冲突进入等待路径，其他结果结束循环。
    if (r != -ERR_BUSY_RESHARDING) {
      break;
    }

    ldpp_dout(dpp, 10) <<
      "NOTICE: resharding operation on bucket index detected, blocking. obj=" << 
      obj_instance.key << dendl;

    // 等待期间可能刷新桶布局，仍忙时消耗一次重试机会。
    r = store->block_while_resharding(bs, obj_instance, target->bucket_info, y, dpp);
    if (r == -ERR_BUSY_RESHARDING) {
      ldpp_dout(dpp, 10) << __func__ <<
	" NOTICE: block_while_resharding() still busy. obj=" <<
        obj_instance.key << dendl;
      continue;
    } else if (r < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: block_while_resharding() failed. obj=" <<
        obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
      return r;
    }

    ldpp_dout(dpp, 20) << "reshard completion identified. obj=" << obj_instance.key << dendl;
    // 确认重分片结束后重置尝试计数并强制重新定位。
    i = 0; /* resharding is finished, make sure we can retry */
    invalidate_bs();
  } // for loop

  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: bucket shard callback failed. obj=" << 
      obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 仅在成功路径向调用方交回最后使用的分片。
  if (pbs) {
    *pbs = bs;
  }

  // 日志记录阶段仍允许操作通过，同时检查是否需要恢复重分片。
  if (target->bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord) {
    store->check_reshard_logrecord_status(target->bucket_info, y, dpp);
  }

  return 0;
}

// 为目录变更登记待定事务，返回成功后才标记已准备。
int RGWRados::Bucket::UpdateIndex::prepare(const DoutPrefixProvider *dpp, RGWModifyOp op, const string *write_tag,
                                           optional_yield y)
{
  // 无索引布局直接返回成功，既不登记待定项也不设置 prepared。
  if (blind) {
    return 0;
  }
  RGWRados *store = target->get_store();

  // 优先采用头写标签，没有可复用标识时才生成随机值。
  if (write_tag && write_tag->length()) {
    optag = string(write_tag->c_str(), write_tag->length());
  } else {
    if (optag.empty()) {
      append_rand_alpha(store->ctx(), optag, optag, 32);
    }
  }

  // 由重分片保护路径定位分片并实际写入待定项。
  int r = guard_reshard(dpp, obj, nullptr, [&](BucketShard *bs) -> int {
				   return store->cls_obj_prepare_op(dpp, *bs, op, optag, obj, y);
				 }, y);
  // 准备未成功时保持未准备状态，并向对象写入路径返回错误。
  if (r < 0) {
    return r;
  }

  // 记录准备成功，允许头写冲突重试时复用事务。
  prepared = true;
  return 0;
}

// 组装列表所需的目录摘要，并提交与头写版本对应的添加操作。
int RGWRados::Bucket::UpdateIndex::complete(const DoutPrefixProvider *dpp, int64_t poolid, uint64_t epoch,
                                            uint64_t size, uint64_t accounted_size,
                                            const ceph::real_time& ut, const string& etag,
                                            const string& content_type, const string& storage_class,
                                            const ACLOwner& owner,
                                            RGWObjCategory category,
                                            list<rgw_obj_index_key> *remove_objs,
					    optional_yield y,
					    const string *user_data,
                                            bool appendable,
                                            bool log_op,
					    uint8_t restore_status,
					    ceph::real_time restore_expiry_date)
{
  // 无索引桶不会由这条路径产生目录项或数据日志。
  if (blind) {
    return 0;
  }
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;

  // 获取本次提交的分片，异步执行时的重分片冲突由回调接手。
  int ret = get_bucket_shard(&bs, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "failed to get BucketShard object: ret=" << ret << dendl;
    return ret;
  }

  rgw_bucket_dir_entry ent;
  // 索引键同时区分对象名和版本，存储长度与计费长度分别填写。
  obj.key.get_index_key(&ent.key);
  ent.meta.size = size;
  ent.meta.accounted_size = accounted_size;
  ent.meta.mtime = ut;
  ent.meta.etag = etag;
  ent.meta.storage_class = storage_class;
  // 可选用户数据只有在调用方提供时才复制。
  if (user_data)
    ent.meta.user_data = *user_data;

  // 将访问策略中的所有者信息转换成目录列举字段。
  ent.meta.owner = to_string(owner.id);
  ent.meta.owner_display_name = owner.display_name;
  ent.meta.content_type = content_type;
  ent.meta.appendable = appendable;
  // 恢复状态和到期时间随目录项返回，列举无需逐个读取对象头。
  ent.meta.restore_status = restore_status;
  ent.meta.restore_expiry_date = restore_expiry_date;

  // 请求启用日志且本区需要记录数据变化时才登记分片提示。
  const bool add_log = log_op && store->svc.zone->need_to_log_data();

  // 该调用提交异步索引写，返回值不能证明目录项已可列举。
  ret = store->cls_obj_complete_add(dpp, target->bucket_info, *bs, obj, optag,
                                    poolid, epoch, ent, category,
                                    remove_objs, bilog_flags, y, zones_trace,
                                    log_op);
  // 启用数据日志时无论前一步结果如何，后一次赋值都会覆盖提交返回码。
  if (add_log) {
    // FIFO 布局在此按对象哈希重新选日志分片，可能不同于当前索引分片。
    ret = add_datalog_entry(dpp, store->svc.datalog_rados,
			    target->bucket_info, obj.get_hash_object(),
			    bs->shard_id, y);
  }

  return ret;
}

// 按头删除的池号和版本提交目录删除，可附带其他待移除键。
int RGWRados::Bucket::UpdateIndex::complete_del(const DoutPrefixProvider *dpp,
                                                int64_t poolid, uint64_t epoch,
                                                real_time& removed_mtime,
                                                list<rgw_obj_index_key> *remove_objs,
                                                optional_yield y,
                                                bool log_op)
{
  // 无索引布局无需清除目录项。
  if (blind) {
    return 0;
  }
  RGWRados *store = target->get_store();
  BucketShard *bs = nullptr;

  int ret = get_bucket_shard(&bs, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "failed to get BucketShard object: ret=" << ret << dendl;
    return ret;
  }

  const bool add_log = log_op && store->svc.zone->need_to_log_data();

  // 复用准备时的事务标识，异步完成具体目录删除。
  ret = store->cls_obj_complete_del(dpp, target->bucket_info, *bs, optag,
                                    poolid, epoch, obj, removed_mtime,
                                    remove_objs, bilog_flags, y, zones_trace,
                                    log_op);
  // 需要记录数据变化时最终返回的是数据日志调用结果。
  if (add_log) {
    // 数据日志传递的是桶分片发生变化的提示，不承担实体删除。
    ret = add_datalog_entry(dpp, store->svc.datalog_rados,
			    target->bucket_info, obj.get_hash_object(),
			    bs->shard_id, y);
  }

  return ret;
}


// 取消索引中的待定事务，不负责回滚对象池中的数据变更。
int RGWRados::Bucket::UpdateIndex::cancel(const DoutPrefixProvider *dpp,
                                          list<rgw_obj_index_key> *remove_objs,
                                          optional_yield y,
                                          bool log_op)
{
    // 无索引桶没有可撤销的准备记录。
    if (blind) {
    return 0;
  }
  RGWRados *store = target->get_store();
  BucketShard *bs;

  const bool add_log = log_op && store->svc.zone->need_to_log_data();

  // 通过重分片保护入口提交取消并尝试取回实际分片。
  int ret = guard_reshard(dpp, obj, &bs, [&](BucketShard *bs) -> int {
				 return store->cls_obj_complete_cancel(dpp, target->bucket_info,
				                                       *bs, optag, obj, remove_objs,
				                                       bilog_flags, y, zones_trace,
				                                       log_op);
			       }, y);

  // 即使取消也要推动同步方的日志游标，此分支未检查前一步返回值。
  if (add_log) {
    /*
     * need to update data log anyhow, so that whoever follows needs to update its internal markers
     * for following the specific bucket shard log. Otherwise they end up staying behind, and users
     * have no way to tell that they're all caught up
     */
    // 这里用实际分片号登记数据日志并覆盖取消返回码，分片指针仅在保护函数成功时回填。
    ret = add_datalog_entry(dpp, store->svc.datalog_rados,
			    target->bucket_info, obj.get_hash_object(),
			    bs->shard_id, y);
  }

  return ret;
}

/*
 * Read up through index `end` inclusive. Number of bytes read is up
 * to `end - ofs + 1`.
 */
// 按逻辑区间读取一个受条带边界和池分块上限约束的数据块。
int RGWRados::Object::Read::read(int64_t ofs, int64_t end,
				 bufferlist& bl, optional_yield y,
				 const DoutPrefixProvider *dpp)
{
  RGWRados *store = source->get_store();

  rgw_raw_obj read_obj;
  uint64_t read_ofs = ofs;
  uint64_t len, read_len;
  bool reading_from_head = true;
  ObjectReadOperation op;

  bool merge_bl = false;
  bufferlist *pbl = &bl;
  bufferlist read_bl;
  uint64_t max_chunk_size;

  RGWObjState *astate;
  RGWObjManifest *manifest = nullptr;
  // 读取当前实例的清单，决定逻辑偏移落在哪个物理对象。
  int r = source->get_state(dpp, &astate, &manifest, true, y);
  if (r < 0)
    return r;

  if (astate->size == 0) {
    end = 0;
  } else if (end >= (int64_t)astate->size) {
    // 终点超出对象时截到末字节，区间长度包含两端。
    end = astate->size - 1;
  }

  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;

  if (manifest && manifest->has_tail()) {
    /* now get the relevant object part */
    // 定位包含起点的条带，本次读取不跨到下一条带。
    RGWObjManifest::obj_iterator iter = manifest->obj_find(dpp, ofs);

    uint64_t stripe_ofs = iter.get_stripe_ofs();
    read_obj = iter.get_location().get_raw_obj(store);
    len = std::min(len, iter.get_stripe_size() - (ofs - stripe_ofs));
    // 将对象偏移减去条带起点，再加物理位置自身的起始偏移。
    read_ofs = iter.location_ofs() + (ofs - stripe_ofs);
    reading_from_head = (read_obj == state.head_obj);
  } else {
    read_obj = state.head_obj;
  }

  // 不同条带可能在不同池，按本次实际访问的池计算上限。
  r = store->get_max_chunk_size(read_obj.pool, &max_chunk_size, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get max_chunk_size() for pool " << read_obj.pool << dendl;
    return r;
  }

  if (len > max_chunk_size)
    len = max_chunk_size;


  read_len = len;

  // 仅头读取附带写标签比较并尝试复用预读数据。
  if (reading_from_head) {
    /* only when reading from the head object do we need to do the atomic test */
    r = store->append_atomic_test(dpp, &source->get_ctx(), source->get_bucket_info(), state.obj, op, &astate, &manifest, y);
    if (r < 0)
      return r;

    // astate can be modified by append_atomic_test
    // coverity[check_after_deref:SUPPRESS]
    if (astate && astate->prefetch_data) {
      // 从零开始且缓存足够时直接交回整份预读缓冲区。
      if (!ofs && astate->data.length() >= len) {
        bl = astate->data;
        return bl.length();
      }

      if (ofs < astate->data.length()) {
        // 部分命中时先复制已有字节，底层只读缺少的后缀。
        unsigned copy_len = std::min((uint64_t)astate->data.length() - ofs, len);
        astate->data.begin(ofs).copy(copy_len, bl);
        read_len -= copy_len;
        read_ofs += copy_len;
        if (!read_len)
	  return bl.length();

        // 余下数据用临时缓冲区接收，避免覆盖已复制的前缀。
        merge_bl = true;
        pbl = &read_bl;
      }
    }
  }

  ldpp_dout(dpp, 20) << "rados->read obj-ofs=" << ofs << " read_ofs=" << read_ofs << " read_len=" << read_len << dendl;
  op.read(read_ofs, read_len, pbl, NULL);

  // 跨池读取时切到已缓存的上下文，首次访问该池才打开。
  if (state.cur_pool != read_obj.pool) {
    auto iter = state.io_ctxs.find(read_obj.pool);
    if (iter == state.io_ctxs.end()) {
      state.cur_ioctx = &state.io_ctxs[read_obj.pool];
      r = store->open_pool_ctx(dpp, read_obj.pool, *state.cur_ioctx, false, true);
      if (r < 0) {
        ldpp_dout(dpp, 20) << "ERROR: failed to open pool context for pool=" << read_obj.pool << " r=" << r << dendl;
        return r;
      }
    } else {
      state.cur_ioctx = &iter->second;
    }
    state.cur_pool = read_obj.pool;
  }

  // 同池不同条带仍可能使用不同定位键。
  state.cur_ioctx->locator_set_key(read_obj.loc);

  // 读操作失败直接上报，不把缓存前缀当作完整结果。
  r = rgw_rados_operate(dpp, *state.cur_ioctx, read_obj.oid, std::move(op), nullptr, y);
  ldpp_dout(dpp, 20) << "rados->read r=" << r << " bl.length=" << bl.length() << dendl;

  if (r < 0) {
    return r;
  }

  // 将新读到的后缀接在预读数据后，返回实际缓冲长度。
  if (merge_bl) {
    bl.append(read_bl);
  }

  return bl.length();
}

// 把乱序完成的读请求按逻辑偏移合并，只向上层交付连续数据。
int get_obj_data::flush(rgw::AioResultList&& results) {
  // 当前完成批次存在错误时先停止交付。
  int r = rgw::check_for_errors(results);
  if (r < 0) {
    return r;
  }
  std::list<bufferlist> bl_list;

  auto cmp = [](const auto& lhs, const auto& rhs) { return lhs.id < rhs.id; };
  // 新批次排序后并入前几轮未能连续交付的结果。
  results.sort(cmp); // merge() requires results to be sorted first
  completed.merge(results, cmp); // merge results in sorted order

  // 队首偏移若仍有空洞就继续等，不能提前返回后面的块。
  while (!completed.empty() && completed.front().id == offset) {
    auto bl = std::move(completed.front().data);

    bl_list.push_back(bl);
    // 按实际返回字节推进下一个期望位置。
    offset += bl.length();
    // 下游拒绝本块时立即返回，外层负责收回在途请求。
    int r = client_cb->handle_data(bl, 0, bl.length());
    if (r < 0) {
      return r;
    }

    if (rgwrados->get_use_datacache()) {
      // 在本次读取的缓存锁内检查写入条件并交给本地数据缓存。
      const std::lock_guard l(d3n_get_data.d3n_lock);
      auto oid = completed.front().obj.oid;
      // 超过单次请求上限或要求旁路写入的块不进入缓存。
      if (bl.length() <= g_conf()->rgw_get_obj_max_req_size && !d3n_bypass_cache_write) {
        lsubdout(g_ceph_context, rgw_datacache, 10) << "D3nDataCache: " << __func__ << "(): bl.length <= rgw_get_obj_max_req_size (default 4MB) - write to datacache, bl.length=" << bl.length() << dendl;
        rgwrados->d3n_data_cache->put(bl, bl.length(), oid);
      } else {
        lsubdout(g_ceph_context, rgw_datacache, 10) << "D3nDataCache: " << __func__ << "(): not writing to datacache - bl.length > rgw_get_obj_max_req_size (default 4MB), bl.length=" << bl.length() << " or d3n_bypass_cache_write=" << d3n_bypass_cache_write << dendl;
      }
    }
    // 交付和可选缓存写入完成后释放该异步结果节点。
    completed.pop_front_and_dispose(std::default_delete<rgw::AioResultEntry>{});
  }
  return 0;
}

// 将通用条带遍历回调转发给当前请求所属驱动。
static int _get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                               const rgw_raw_obj& read_obj, off_t obj_ofs,
                               off_t read_ofs, off_t len, bool is_head_obj,
                               RGWObjState *astate, void *arg)
{
  struct get_obj_data* d = static_cast<struct get_obj_data*>(arg);
  return d->rgwrados->get_obj_iterate_cb(dpp, read_obj, obj_ofs, read_ofs, len,
                                      is_head_obj, astate, arg);
}

// 把一个条带片段转为预读命中或受窗口限制的异步读。
int RGWRados::get_obj_iterate_cb(const DoutPrefixProvider *dpp,
                                 const rgw_raw_obj& read_obj, off_t obj_ofs,
                                 off_t read_ofs, off_t len, bool is_head_obj,
                                 RGWObjState *astate, void *arg)
{
  ObjectReadOperation op;
  struct get_obj_data* d = static_cast<struct get_obj_data*>(arg);
  string oid, key;

  // 头对象可能被覆盖，提交读取前附加原子快照检查。
  if (is_head_obj) {
    /* only when reading from the head object do we need to do the atomic test */
    int r = append_atomic_test(dpp, astate, op);
    if (r < 0)
      return r;

    // astate can be modified by append_atomic_test
    // coverity[check_after_deref:SUPPRESS]
    // 先直接交付已预读的重叠区间。
    if (astate &&
        obj_ofs < astate->data.length()) {
      unsigned chunk_len = std::min((uint64_t)astate->data.length() - obj_ofs, (uint64_t)len);

      r = d->client_cb->handle_data(astate->data, obj_ofs, chunk_len);
      if (r < 0)
        return r;

      // 同时推进逻辑交付位置和物理读取位置，避免重复发送。
      len -= chunk_len;
      d->offset += chunk_len;
      read_ofs += chunk_len;
      obj_ofs += chunk_len;
      if (!len)
	  return 0;
    }
  }

  rgw_rados_ref obj;
  // 按本段实际物理地址取得引用，定位失败停止继续排队。
  int r = rgw_get_rados_ref(dpp, d->rgwrados->get_rados_handle(), read_obj,
			    &obj);
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to open rados context for " << read_obj << dendl;
    return r;
  }

  ldpp_dout(dpp, 20) << "rados->get_obj_iterate_cb oid=" << read_obj.oid << " obj-ofs=" << obj_ofs << " read_ofs=" << read_ofs << " len=" << len << dendl;
  op.read(read_ofs, len, nullptr, nullptr);

  // 按请求字节数占用窗口，按逻辑起点标记完成结果。
  const uint64_t cost = len;
  const uint64_t id = obj_ofs; // use logical object offset for sorting replies

  // 取回的可能是此前任意批次的完成项，统一交给有序交付逻辑。
  auto completed = d->aio->get(obj.obj, rgw::Aio::librados_op(obj.ioctx, std::move(op), d->yield), cost, id);

  return d->flush(std::move(completed));
}

// 在有限字节窗口内并行读各条带，按对象顺序回调。
int RGWRados::Object::Read::iterate(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, RGWGetDataCB *cb,
                                    optional_yield y)
{
  RGWRados *store = source->get_store();
  CephContext *cct = store->ctx();
  // 单请求上限决定如何切块，窗口大小决定允许同时在途的字节数。
  const uint64_t chunk_size = cct->_conf->rgw_get_obj_max_req_size;
  const uint64_t window_size = cct->_conf->rgw_get_obj_window_size;

  auto aio = rgw::make_throttle(window_size, y);
  get_obj_data data(store, cb, &*aio, ofs, y);

  // 未经准备设置实际目标时使用原对象。
  if (state.obj.empty()) {
    state.obj = source->get_obj();
  }

  // 遍历负责发起读取，返回时仍可能有在途请求。
  int r = store->iterate_obj(dpp, source->get_ctx(), source->get_bucket_info(), state.obj,
                             ofs, end, chunk_size, _get_obj_iterate_cb, &data, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "iterate_obj() failed with " << r << dendl;
    // 失败时排空在途结果但停止向客户端发送数据。
    data.cancel(); // drain completions without writing back to client
    return r;
  }

  // 正常结束还要等待最后一批并交付剩余连续块。
  return data.drain();
}

// 将逻辑闭区间拆成物理对象内的连续读取请求。
int RGWRados::iterate_obj(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx,
                          RGWBucketInfo& bucket_info, const rgw_obj& obj,
                          off_t ofs, off_t end, uint64_t max_chunk_size,
                          iterate_obj_cb cb, void *arg, optional_yield y)
{
  rgw_raw_obj head_obj;
  rgw_raw_obj read_obj;
  uint64_t read_ofs = ofs;
  uint64_t len;
  bool reading_from_head = true;
  RGWObjState *astate = NULL;
  RGWObjManifest *manifest = nullptr;

  obj_to_raw(bucket_info.placement_rule, obj, &head_obj);

  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0) {
    return r;
  }

  // 以负终点表示零长度，普通区间需计入末字节。
  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;

  if (manifest) {
    /* now get the relevant object stripe */
    // 首轮从覆盖请求起点的条带开始，避免扫描整个清单。
    RGWObjManifest::obj_iterator iter = manifest->obj_find(dpp, ofs);

    RGWObjManifest::obj_iterator obj_end = manifest->obj_end(dpp);

    // 外层按条带前进，内层再按单次请求上限拆分。
    for (; iter != obj_end && ofs <= end; ++iter) {
      off_t stripe_ofs = iter.get_stripe_ofs();
      off_t next_stripe_ofs = stripe_ofs + iter.get_stripe_size();

      while (ofs < next_stripe_ofs && ofs <= end) {
        read_obj = iter.get_location().get_raw_obj(this);
        // 本次长度同时受剩余请求和条带余量限制。
        uint64_t read_len = std::min(len, iter.get_stripe_size() - (ofs - stripe_ofs));
        read_ofs = iter.location_ofs() + (ofs - stripe_ofs);

        if (read_len > max_chunk_size) {
          read_len = max_chunk_size;
        }

        reading_from_head = (read_obj == head_obj);
        // 回调同时获得逻辑和物理偏移，前者排序，后者寻址。
        r = cb(dpp, read_obj, ofs, read_ofs, read_len, reading_from_head, astate, arg);
	if (r < 0) {
	  return r;
        }

	// 只有回调接受本块后才推进跨条带的逻辑位置。
	len -= read_len;
        ofs += read_len;
      }
    }
  } else {
    // 无清单时所有数据都在头中，逻辑偏移等于物理偏移。
    while (ofs <= end) {
      read_obj = head_obj;
      uint64_t read_len = std::min(len, max_chunk_size);

      r = cb(dpp, read_obj, ofs, ofs, read_len, reading_from_head, astate, arg);
      if (r < 0) {
	return r;
      }

      len -= read_len;
      ofs += read_len;
    }
  }

  return 0;
}

// 将逻辑对象的复合写提交到解析出的头对象。
int RGWRados::obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, ObjectWriteOperation&& op, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
}

// 复合读沿用头对象寻址规则，由各子操作接收其结果。
int RGWRados::obj_operate(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, ObjectReadOperation&& op, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  bufferlist outbl;

  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), &outbl, y);
}

// 撤销本轮逻辑头的待定标记，并尝试清理不再需要的空头。
void RGWRados::olh_cancel_modification(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                       RGWObjState& state, const rgw_obj& olh_obj,
                                       const std::string& op_tag, optional_yield y)
{
  if (cct->_conf->rgw_debug_inject_olh_cancel_modification_err) {
    // simulate the scenario where we fail to remove the pending xattr
    return;
  }

  // for testing: hold the rollback, to reproduce a race with a concurrent
  // overwrite of the head
  if (cct->_conf->rgw_inject_delay_sec > 0 &&
      std::string_view(cct->_conf->rgw_inject_delay_pattern) == "delay_olh_cancel_modification") {
    ldpp_dout(dpp, 0) << __func__ << ": injecting delay of " << cct->_conf->rgw_inject_delay_sec
                      << "s for " << olh_obj << dendl;
    const auto delay = ceph::make_timespan(cct->_conf->rgw_inject_delay_sec);
    if (y) {
      auto yield = y.get_yield_context();
      boost::asio::steady_timer timer{yield.get_executor(), delay};
      boost::system::error_code ec;
      timer.async_wait(yield[ec]);
    } else {
      std::this_thread::sleep_for(delay);
    }
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, olh_obj, &ref);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " get_obj_head_ref() returned " << r << dendl;
    return;
  }
  // 操作标签只定位本请求的属性，不能移除其他并发请求的标记。
  string attr_name = RGW_ATTR_OLH_PENDING_PREFIX;
  attr_name.append(op_tag);

  // first remove the relevant pending prefix
  // 同时校验逻辑头身份和普通写标签，移除标记时保留原修改时间。
  auto remove_pending = [&] (const real_time& mtime, const bufferlist& obj_tag) {
    ObjectWriteOperation op;
    bucket_index_guard_olh_op(dpp, state, op);
    // pin mtime only if the head object wasn't overwritten (RGW_ATTR_ID_TAG unchanged)
    op.cmpxattr(RGW_ATTR_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, obj_tag);
    struct timespec mtime_ts = real_clock::to_timespec(mtime);
    op.mtime2(&mtime_ts);
    op.rmxattr(attr_name.c_str());
    return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  };

  // try to preserve the head object's original mtime
  // 首次使用原快照，只有并发比较失败才重新读头。
  r = remove_pending(state.mtime, state.obj_tag);
  // if received -ECANCELED, the head may have been overwritten
  // then try to preserve its current mtime instead
  constexpr int max_retries = 3;
  // 最多再试三次，每次都从磁盘取得新的时间和属性。
  for (int i = 0; r == -ECANCELED && i < max_retries; i++) {
    real_time mtime;
    map<string, bufferlist> attrs;
    r = raw_obj_stat(dpp, ref.obj, nullptr, &mtime, nullptr, &attrs, nullptr, nullptr, y);
    if (r < 0) {
      break;
    }
    // 逻辑头身份已变表示原操作失去归属，不能继续清理新头。
    if (!attrs[RGW_ATTR_OLH_ID_TAG].contents_equal(state.olh_tag)) {
      // olh itself removed/re-created, no need to retry anymore
      r = -ECANCELED;
      break;
    }
    // 身份未变时采用最新普通标签和时间再试。
    r = remove_pending(mtime, attrs[RGW_ATTR_ID_TAG]);
  }

  if (r < 0) {
    if (r != -ENOENT && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " removing olh pending xattr returned " << r << dendl;
    }
    return;
  }
    
  // 原快照没有版本指向时才尝试删除空逻辑头。
  if (auto iter = state.attrset.find(RGW_ATTR_OLH_INFO); iter == state.attrset.end()) {
    // attempt to remove the OLH object if there are no pending ops,
    // its olh info attr is empty, and its tag hasn't changed
    ObjectWriteOperation rm_op;
    bucket_index_guard_olh_op(dpp, state, rm_op);
    // 在删除操作内再次确认没有指向且没有其他待定操作。
    rm_op.cmpxattr(RGW_ATTR_OLH_INFO, CEPH_OSD_CMPXATTR_OP_EQ, bufferlist());
    cls_obj_check_prefix_exist(rm_op, RGW_ATTR_OLH_PENDING_PREFIX, true);
    rm_op.remove();
    r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(rm_op), y);
  }
  if (r < 0 && (r != -ENOENT && r != -ECANCELED)) {
    ldpp_dout(dpp, 0) << __func__ << " target_obj=" << olh_obj << " olh rm rgw_rados_operate() returned " << r << dendl;
  }
}

// 在修改桶索引前为逻辑头建立身份并登记本次待定属性。
int RGWRados::olh_init_modification_impl(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, string *op_tag, optional_yield y)
{
  ObjectWriteOperation op;

  ceph_assert(olh_obj.key.instance.empty());

  bool has_tag = (state.exists && has_olh_tag(state.attrset));

  // 不存在时排他创建，已存在时要求仍在并保留修改时间。
  if (!state.exists) {
    op.create(true);
  } else {
    op.assert_exists();
    struct timespec mtime_ts = real_clock::to_timespec(state.mtime);
    op.mtime2(&mtime_ts);
  }

  /*
   * 3 possible cases: olh object doesn't exist, it exists as an olh, it exists as a regular object.
   * If it exists as a regular object we'll need to transform it into an olh. We'll do it in two
   * steps, first change its tag and set the olh pending attrs. Once write is done we'll need to
   * truncate it, remove extra attrs, and send it to the garbage collection. The bucket index olh
   * log will reflect that.
   *
   * Need to generate separate olh and obj tags, as olh can be colocated with object data. obj_tag
   * is used for object data instance, olh_tag for olh instance.
   */
  // 已有逻辑头标签就校验身份，防止跨越删除重建。
  if (has_tag) {
    /* guard against racing writes */
    bucket_index_guard_olh_op(dpp, state, op);
  } else if (state.exists) {
    // This is the case where a null versioned object already exists for this key
    // but it hasn't been initialized as an OLH object yet. We immediately add
    // the RGW_ATTR_OLH_INFO attr so that the OLH points back to itself and
    // therefore effectively makes this an unobservable modification.
    // 普通头首次转为逻辑头时要求仍无标签，并让原空版本先指向自身。
    op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, bufferlist());
    RGWOLHInfo info;
    info.target = olh_obj;
    info.removed = false;
    bufferlist bl;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }

  // 首次建立时分别生成对象写标签和逻辑头身份标签。
  if (!has_tag) {
    /* obj tag */
    string obj_tag = gen_rand_alphanumeric_lower(cct, 32);

    bufferlist bl;
    bl.append(obj_tag.c_str(), obj_tag.size());
    op.setxattr(RGW_ATTR_ID_TAG, bl);

    state.attrset[RGW_ATTR_ID_TAG] = bl;
    state.obj_tag = bl;

    /* olh tag */
    string olh_tag = gen_rand_alphanumeric_lower(cct, 32);

    bufferlist olh_bl;
    olh_bl.append(olh_tag.c_str(), olh_tag.size());
    // 逻辑头标签同时写入磁盘操作和当前请求状态，供后续索引链接使用。
    op.setxattr(RGW_ATTR_OLH_ID_TAG, olh_bl);

    state.attrset[RGW_ATTR_OLH_ID_TAG] = olh_bl;
    state.olh_tag = olh_bl;
    state.is_olh = true;

    bufferlist verbl;
    // 空版本属性标识尚未应用任何逻辑头日志。
    op.setxattr(RGW_ATTR_OLH_VER, verbl);
  }

  bufferlist bl;
  RGWOLHPendingInfo pending_info;
  // 待定记录携带开始时间，读取方据此识别长期未完成的操作。
  pending_info.time = real_clock::now();
  encode(pending_info, bl);

#define OLH_PENDING_TAG_LEN 32
  /* tag will start with current time epoch, this so that entries are sorted by time */
  char buf[32];
  utime_t ut(pending_info.time);
  // 标签前缀使用固定宽度的秒时间，后接随机串区分同秒请求。
  snprintf(buf, sizeof(buf), "%016llx", (unsigned long long)ut.sec());
  *op_tag = buf;

  string s = gen_rand_alphanumeric_lower(cct, OLH_PENDING_TAG_LEN - op_tag->size());

  op_tag->append(s);

  string attr_name = RGW_ATTR_OLH_PENDING_PREFIX;
  attr_name.append(*op_tag);

  ldpp_dout(dpp, 20) << __func__ << " adding olh pending attr: " << attr_name << dendl;
  // 将待定属性与初始化操作一并写入，避免分开创建留下不可识别的头。
  op.setxattr(attr_name.c_str(), bl);

  int ret = obj_operate(dpp, bucket_info, olh_obj, std::move(op), y);
  if (ret < 0) {
    return ret;
  }

  // 提交成功后才把待定项加入本地快照。
  state.exists = true;
  state.attrset[attr_name] = bl;

  return 0;
}

// 将并发排他创建冲突统一转换成外层可重试的取消错误。
int RGWRados::olh_init_modification(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& obj, string *op_tag, optional_yield y)
{
  int ret;

  ret = olh_init_modification_impl(dpp, bucket_info, state, obj, op_tag, y);
  if (ret == -EEXIST) {
    ret = -ECANCELED;
  }

  return ret;
}

// 为直接操作桶分片的调用者提供重新寻址和重分片等待。
int RGWRados::guard_reshard(const DoutPrefixProvider *dpp,
                            BucketShard *bs,
			    const rgw_obj& obj_instance,
			    RGWBucketInfo& bucket_info,
			    std::function<int(BucketShard *)> call, optional_yield y)
{
  rgw_obj obj;
  const rgw_obj *pobj = &obj_instance;
  int r = 0;

  for (int i = 0; i < NUM_RESHARD_RETRIES; ++i) {
    // 每轮重新加载实例布局并按对象定位分片。
    r = bs->init(pobj->bucket, *pobj, nullptr /* no RGWBucketInfo */, dpp, y);
    if (r < 0) {
      ldpp_dout(dpp, 5) << "bs.init() returned ret=" << r << dendl;
      return r;
    }

    r = call(bs);
    // 旧分片已经消失时重新定位，其他非重分片结果直接结束。
    if (r == -ENOENT) {
      ldpp_dout(dpp, 10) << "ENOENT in guard_reshard(), likely bucket resharding, retrying" << dendl;
      continue;
    }
    if (r != -ERR_BUSY_RESHARDING) {
      break;
    }

    ldpp_dout(dpp, 10) <<
      "NOTICE: resharding operation on bucket index detected, blocking. obj=" <<
      obj_instance.key << dendl;

    // 分片仍忙时等待布局变化，等待失败不能继续提交。
    r = block_while_resharding(bs, obj_instance, bucket_info, y, dpp);
    if (r == -ERR_BUSY_RESHARDING) {
      ldpp_dout(dpp, 10) << __func__ <<
	" NOTICE: block_while_resharding() still busy. obj=" <<
        obj_instance.key << dendl;
      continue;
    } else if (r < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: block_while_resharding() failed. obj=" <<
        obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
      return r;
    }

    ldpp_dout(dpp, 20) << "reshard completion identified" << dendl;
    // 重分片结束后重置尝试计数，让操作能在新布局上执行。
    i = 0; /* resharding is finished, make sure we can retry */
  } // for loop

  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: bucket shard callback failed. obj=" << 
      obj_instance.key << ". ret=" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 记录变更日志阶段仍可服务请求，同时检查重分片是否停滞。
  if (bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord) {
    check_reshard_logrecord_status(bucket_info, y, dpp);
  }

  return 0;
}

// 到达带随机扰动的检查间隔后复核日志记录阶段是否停滞。
int RGWRados::check_reshard_logrecord_status(RGWBucketInfo& bucket_info, optional_yield y,
                                             const DoutPrefixProvider *dpp)
{
  real_time now = real_clock::now();
  double r = rand() / (double)RAND_MAX;
  double reshard_progress_judge_interval = cct->_conf.get_val<uint64_t>("rgw_reshard_progress_judge_interval");
  // avoid getting reshard_lock simultaneously by mass differrent operation
  reshard_progress_judge_interval +=
    reshard_progress_judge_interval * cct->_conf.get_val<double>("rgw_reshard_progress_judge_ratio") * r;
  if (now - bucket_info.layout.judge_reshard_lock_time >= make_timespan(reshard_progress_judge_interval)) {

    map<string, bufferlist> bucket_attrs;
    // 先重新读取桶信息，避免只凭陈旧时间戳触发恢复。
    int ret = get_bucket_info(&svc, bucket_info.bucket.tenant, bucket_info.bucket.name,
                              bucket_info, nullptr, y, dpp, ctl.bucket, &bucket_attrs);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
        " ERROR: failed to refresh bucket info : " << cpp_strerror(-ret) << dendl;
      return ret;
    }
    // 最新布局仍在记录日志且检查间隔已过才尝试接管。
    if (bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord &&
        now - bucket_info.layout.judge_reshard_lock_time >= make_timespan(reshard_progress_judge_interval))
      return recover_reshard_logrecord(bucket_info, bucket_attrs, y, dpp);
  }
  return 0;
}

// 借助桶重分片锁判断是否可以清理遗留状态。
int RGWRados::recover_reshard_logrecord(RGWBucketInfo& bucket_info,
                                            map<string, bufferlist>& bucket_attrs,
                                            optional_yield y,
                                            const DoutPrefixProvider *dpp)
{
  RGWBucketReshardLock reshard_lock(this->driver, bucket_info, true);
  int ret = reshard_lock.lock(dpp);
  // 未取得锁时不清理，更新判断时间以推迟下一次探测。
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ <<
      " INFO: failed to take reshard lock for bucket " <<
      bucket_info.bucket.bucket_id << "; expected if resharding underway" << dendl;
    // update the judge time
    bucket_info.layout.judge_reshard_lock_time = real_clock::now();
    ret = put_bucket_instance_info(bucket_info, false, real_time(), &bucket_attrs, dpp, y, ctl.bucket);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "RGWReshard::" << __func__ <<
        " ERROR: error putting bucket instance info: " << cpp_strerror(-ret) << dendl;
    }
  } else {
    ldpp_dout(dpp,20) << __func__ << ": reshard lock success, " <<
      "that means the reshard has failed for bucekt " << bucket_info.bucket.bucket_id << dendl;
    // clear the RESHARD_IN_PROGRESS status after reshard failed, set bucket instance status
    // to CLS_RGW_RESHARD_NONE, also clear the reshard log entries
    // 持锁清除重分片状态和记录，随后释放锁，错误在此仅记录。
    ret = RGWBucketReshard::clear_resharding(this->driver, bucket_info, bucket_attrs, dpp, y);
    reshard_lock.unlock();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
        " ERROR: failed to clear resharding flags for bucket " <<
        bucket_info.bucket.bucket_id << dendl;
    } else {
      ldpp_dout(dpp, 5) << __func__ <<
        " INFO: apparently successfully cleared resharding flags for "
        "bucket " << bucket_info.bucket.bucket_id << dendl;
    } // if clear resharding succeeded
  } // if taking of lock succeeded
  return 0;
}

// 从索引分片读取重分片标志并解码对象类响应。
static int get_reshard_status(const DoutPrefixProvider* dpp, optional_yield y,
                              librados::IoCtx& ioctx, const std::string& oid,
                              cls_rgw_bucket_instance_entry& entry)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  cls_rgw_get_bucket_resharding(op, bl);

  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }
  try {
    // 操作成功但响应无法解码也不能认定分片可写。
    cls_rgw_get_bucket_resharding_decode(bl, entry);
    return 0;
  } catch (const buffer::error&) {
    return -EIO;
  }
}

// 等待重分片完成，必要时尝试清除失去执行者的重分片状态。
int RGWRados::block_while_resharding(RGWRados::BucketShard *bs,
                                     const rgw_obj& obj_instance,
                                     RGWBucketInfo& bucket_info,
                                     optional_yield y,
                                     const DoutPrefixProvider *dpp)
{
  int ret = 0;
  cls_rgw_bucket_instance_entry entry;

  // gets loaded by fetch_new_bucket_info; can be used by
  // clear_resharding
  std::map<std::string, bufferlist> bucket_attrs;

  // since we want to run this recovery code from two distinct places,
  // let's just put it in a lambda so we can easily re-use; if the
  // lambda successfully fetches a new bucket id, it sets
  // new_bucket_id and returns 0, otherwise it returns a negative
  // error code
  // 刷新桶信息后必须重新按对象哈希打开分片，旧编号可能已经无效。
  auto fetch_new_bucket_info =
    [this, bs, &obj_instance, &bucket_info, &bucket_attrs, &y, dpp](const std::string& log_tag) -> int {
    int ret = get_bucket_info(&svc, bs->bucket.tenant, bs->bucket.name,
			      bucket_info, nullptr, y, dpp, ctl.bucket, &bucket_attrs);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to refresh bucket info after reshard at " <<
	log_tag << ": " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    ret = bs->init(dpp, bucket_info, obj_instance, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to refresh bucket shard generation after reshard at " <<
	log_tag << ": " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    const auto gen = bucket_info.layout.logs.empty() ? -1 : bucket_info.layout.logs.back().gen;
    ldpp_dout(dpp, 20) << __func__ <<
      " INFO: refreshed bucket info after reshard at " <<
      log_tag << ". new shard_id=" << bs->shard_id << ". gen=" << gen << dendl;

    return 0;
  }; // lambda fetch_new_bucket_info

  constexpr int num_retries = 10;
  // 每轮读取分片自身状态，限制本次阻塞等待的轮数。
  for (int i = 1; i <= num_retries; i++) { // nb: 1-based for loop
    auto& ref = bs->bucket_obj;
    ret = get_reshard_status(dpp, y, ref.ioctx, ref.obj.oid, entry);
    // 旧分片缺失时先取最新布局，避免一直轮询已删除的对象。
    if (ret == -ENOENT) {
      ret = fetch_new_bucket_info("get_bucket_resharding_failed");
      if (ret < 0) {
	ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	  " failed to refresh bucket info after reshard when get bucket "
	  "resharding failed, error: " << cpp_strerror(-ret) << dendl;
	return ret;
      }
    } else if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: failed to get bucket resharding : " << cpp_strerror(-ret) <<
	dendl;
      return ret;
    }

    // 分片已可用也要刷新桶布局再将控制权交回调用者。
    if (!entry.resharding()) {
      ret = fetch_new_bucket_info("get_bucket_resharding_succeeded");
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
          " failed to refresh bucket info after reshard when get bucket "
          "resharding succeeded, error: " << cpp_strerror(-ret) << dendl;
      }
      return ret;
    }

    ldpp_dout(dpp, 20) << __func__ << " NOTICE: reshard still in progress; " <<
      (i < num_retries ? "retrying" : "too many retries") << dendl;

    // 最后一轮仍忙就退出，由上层决定是否再试。
    if (i == num_retries) {
      break;
    }

    // If bucket is erroneously marked as resharding (e.g., crash or
    // other error) then fix it. If we can take the bucket reshard
    // lock then it means no other resharding should be taking place,
    // and we're free to clear the flags.
    {
      // since we expect to do this rarely, we'll do our work in a
      // block and erase our work after each try

      RGWObjectCtx obj_ctx(this->driver);
      const rgw_bucket& b = bs->bucket;
      std::string bucket_id = b.get_key();
      RGWBucketReshardLock reshard_lock(this->driver, bucket_info, true);
      // 尝试获取桶级重分片锁，不能仅凭等待时间推断原执行者已退出。
      ret = reshard_lock.lock(dpp);
      // 锁对象消失时直接重查，其他取锁失败先刷新当前桶信息。
      if (ret == -ENOENT) {
	continue;
      } else if (ret < 0) {
	ldpp_dout(dpp, 20) << __func__ <<
	  " ERROR: failed to take reshard lock for bucket " <<
	  bucket_id << "; expected if resharding underway" << dendl;

        // the reshard may have finished, so refresh bucket_obj to avoid
        // acquiring reshard lock conflicts
        ret = fetch_new_bucket_info("trying_to_refresh_bucket_info");
        if (ret < 0) {
          ldpp_dout(dpp, 0) << __func__ <<
            " ERROR: failed to refresh bucket_obj for bucket " <<
            bs->bucket.name << dendl;
          return ret;
        }
      } else {
	ldpp_dout(dpp, 10) << __func__ <<
	  " INFO: was able to take reshard lock for bucket " <<
	  bucket_id << dendl;
        // the reshard may have finished, so call clear_resharding()
        // with its current bucket info; ALSO this will load
        // bucket_attrs for call to clear_resharding below
        // 取得锁后再次加载最新布局，避免清理旧快照指向的状态。
        ret = fetch_new_bucket_info("trying_to_clear_resharding");
        if (ret < 0) {
	  // 持锁刷新失败也必须释放锁后才能重新尝试。
	  reshard_lock.unlock();
	  ldpp_dout(dpp, 0) << __func__ <<
	    " ERROR: failed to update bucket info before clear resharding for bucket " <<
	    bucket_id << dendl;
          continue; // try again
        }

	// 清理完立即解锁，再根据结果决定是否重新检查。
	ret = RGWBucketReshard::clear_resharding(this->driver, bucket_info, bucket_attrs, dpp, y);
	reshard_lock.unlock();
	if (ret == -ENOENT) {
	  ldpp_dout(dpp, 5) << __func__ <<
	    " INFO: no need to reset reshard flags; old shards apparently"
	    " removed after successful resharding of bucket " <<
	    bucket_id << dendl;
	  continue; // immediately test again
	} else if (ret < 0) {
	  ldpp_dout(dpp, 0) << __func__ <<
	    " ERROR: failed to clear resharding flags for bucket " <<
	    bucket_id << ", " << cpp_strerror(-ret) << dendl;
	  // wait and then test again
	} else {
	  ldpp_dout(dpp, 5) << __func__ <<
	    " INFO: apparently successfully cleared resharding flags for "
	    "bucket " << bucket_id << dendl;
	  continue; // if we apparently succeed immediately test again
	} // if clear resharding succeeded
      } // if taking of lock succeeded
    } // block to encapsulate recovery from incomplete reshard

    // 等待时不持重分片锁，停机或等待失败向上传播。
    ret = reshard_wait->wait(dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR: bucket is still resharding, please retry" << dendl;
      return ret;
    }
  } // for loop

  ldpp_dout(dpp, 0) << __func__ <<
    " ERROR: bucket is still resharding, please retry" << dendl;
  // 当前等待预算耗尽仍报告忙，不能假设原分片已恢复。
  return -ERR_BUSY_RESHARDING;
}

// 在桶索引链接具体版本或删除标记，并用实际提交代次记录日志。
int RGWRados::bucket_index_link_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info,
                                    RGWObjState& olh_state, const rgw_obj& obj_instance,
                                    bool delete_marker, const string& op_tag,
                                    struct rgw_bucket_dir_entry_meta *meta,
                                    uint64_t olh_epoch,
                                    real_time unmod_since, bool high_precision_time,
				    optional_yield y,
                                    rgw_zone_set *_zones_trace, bool log_data_change)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  rgw_zone_set zones_trace;
  if (_zones_trace) {
    zones_trace = *_zones_trace;
  }
  // 将当前区域与桶加入同步轨迹，避免丢失本次经过的站点。
  zones_trace.insert(svc.zone->get_zone().id, bucket_info.bucket.get_key());

  BucketShard bs(this);
  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(),
                      obj_instance.key.instance);

  auto do_op = [&](auto& op_issuer, auto& bilog) -> int {
    // issue the cls op first. only push to the FIFO on success so that a
    // crash between the cls op and the FIFO push leaves the secondary behind
    // rather than ahead with a diverged OLH pointer
    //
    // CLS returns the epoch it committed in the output bufferlist. use that
    // to record the same epoch in the FIFO bilog entry
    bufferlist epoch_out_bl;
    // 通过重分片保护运行链接操作，允许重试时切换索引分片。
    int ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
	              [&](BucketShard *bs) -> int {
	                auto& ref = bs->bucket_obj;
	                librados::ObjectWriteOperation op;
	                op.assert_exists(); // bucket index shard must exist
	                cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
	                // 重试前清空上一轮返回缓冲，下面请求对象类回传提交代次。
	                epoch_out_bl.clear();
	                op_issuer.link_olh(op, olh_state.olh_tag, delete_marker,
	                                   meta, olh_epoch, unmod_since,
	                                   high_precision_time, &epoch_out_bl);
	                return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid,
	                                        std::move(op), y,
	                                        librados::OPERATION_RETURNVEC);
	              }, y);
    // 索引链接失败时不能按成功操作继续写后置日志。
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "link_olh() returned r=" << ret << dendl;
      return ret;
    }

    // 先以请求代次兜底，再尝试从对象类响应中读取实际代次。
    uint64_t committed_epoch = olh_epoch;
    try {
      auto iter = epoch_out_bl.cbegin();
      decode(committed_epoch, iter);
    } catch (const ceph::buffer::error&) {
      ldpp_dout(dpp, 0) << "WARNING: " << __func__
                        << ": failed to decode committed epoch from link_olh response" << dendl;
    }
    ldpp_dout(dpp, 20) << __func__ << ": committed_epoch=" << committed_epoch
                       << " olh_epoch=" << olh_epoch << " key=" << key << dendl;
    // 链接已生效后再写对应日志，因此日志刷新失败不能解释为链接未发生。
    bilog.add_maybe_flush(committed_epoch, key, op_tag, delete_marker,
                          meta ? meta->mtime : ceph::real_clock::now(), zones_trace);
    int r = bilog.flush(y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__
                        << ": failed to flush bilog entry for " << key
                        << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    return 0;
  };

  // 删除标记与正文版本分别选择对应的索引操作类型。
  if (delete_marker) {
    r = with_bilog<CLSRGWLinkOLH<true>>(dpp, do_op, bucket_info,
                                        log_data_change,
                                        key, op_tag, &zones_trace,
                                        static_cast<uint16_t>(RGW_BILOG_FLAG_VERSIONED_OP));
  } else {
    r = with_bilog<CLSRGWLinkOLH<false>>(dpp, do_op, bucket_info,
                                         log_data_change,
                                         key, op_tag, &zones_trace,
                                         static_cast<uint16_t>(RGW_BILOG_FLAG_VERSIONED_OP));
  }
  if (r < 0) {
    return r;
  }

  // 根据调用方要求登记实际分片的数据变更。
  if (log_data_change) {
    r = add_datalog_entry(dpp, svc.datalog_rados, bucket_info,
                          obj_instance.get_hash_object(), bs.shard_id, y);
  }

  return r;
}

// 刷新版本列表中与指定实例对应的独立条目。
int RGWRados::bucket_index_refresh_instance(const DoutPrefixProvider *dpp,
                                            RGWBucketInfo& bucket_info,
                                            const rgw_obj& obj_instance,
                                            optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);

  return guard_reshard(dpp, &bs, obj_instance, bucket_info,
                       [&](BucketShard *bs) -> int {
                         cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), obj_instance.key.instance);
                         auto& ref = bs->bucket_obj;
                         librados::ObjectWriteOperation op;
                         // 仅在当前索引分片存在且未被重分片阻塞时执行刷新。
                         op.assert_exists(); // bucket index shard must exist
                         cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
                         cls_rgw_bucket_refresh_instance(op, key);
                         return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
                       }, y);
}

// 要求磁盘逻辑头身份与快照一致，阻止旧请求改动重建后的头。
void RGWRados::bucket_index_guard_olh_op(const DoutPrefixProvider *dpp, RGWObjState& olh_state, ObjectOperation& op)
{
  ldpp_dout(dpp, 20) << __func__ << "(): olh_state.olh_tag=" << string(olh_state.olh_tag.c_str(), olh_state.olh_tag.length()) << dendl;
  op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, olh_state.olh_tag);
}

// 从桶索引解除实例关联并记录实际提交的版本代次。
int RGWRados::bucket_index_unlink_instance(const DoutPrefixProvider *dpp,
                                           RGWBucketInfo& bucket_info,
                                           const rgw_obj& obj_instance,
                                           const string& op_tag, const string& olh_tag,
                                           uint64_t olh_epoch, optional_yield y,
                                           uint16_t bilog_flags,
                                           rgw_zone_set *_zones_trace, bool log_op)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  rgw_zone_set zones_trace;
  if (_zones_trace) {
    zones_trace = *_zones_trace;
  }
  // 继承已有同步轨迹后追加本地桶身份。
  zones_trace.insert(svc.zone->get_zone().id, bucket_info.bucket.get_key());

  BucketShard bs(this);

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(),
                        obj_instance.key.instance);
  r = with_bilog<CLSRGWUnlinkInstance>(dpp,
      [&](auto& op_issuer, auto& bilog) -> int {
        // cls op first, FIFO push on success only (same as
        // bucket_index_link_olh to avoid secondary OLH pointer divergence).
        bufferlist epoch_out_bl;
        // 重分片期间重新定位，不能在已失效的分片上解除关联。
        int ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
              [&](BucketShard *bs) -> int {
                auto& ref = bs->bucket_obj;
                librados::ObjectWriteOperation op;
                op.assert_exists(); // bucket index shard must exist
                cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
                // 每轮清空返回区，并让对象类校验逻辑头标签。
                epoch_out_bl.clear();
                op_issuer.unlink_instance(op, olh_tag, olh_epoch, &epoch_out_bl);
                return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid,
                                        std::move(op), y,
                                        librados::OPERATION_RETURNVEC);
              }, y);
        if (ret < 0) {
          ldpp_dout(dpp, 20) << "unlink_instance() returned r=" << ret << dendl;
          return ret;
        }

        // 返回代次无法解码时继续使用调用者给出的代次。
        uint64_t committed_epoch = olh_epoch;
        try {
          auto iter = epoch_out_bl.cbegin();
          decode(committed_epoch, iter);
        } catch (const ceph::buffer::error&) {
          ldpp_dout(dpp, 0) << "WARNING: " << __func__
                            << ": failed to decode committed epoch from unlink_instance response"
                            << dendl;
        }
        ldpp_dout(dpp, 20) << __func__ << ": committed_epoch=" << committed_epoch
                           << " olh_epoch=" << olh_epoch << " key=" << key << dendl;
        // 解除关联后再提交对应日志，刷新错误仍会向上传播。
        bilog.add_maybe_flush(committed_epoch, ceph::real_clock::now(), op_issuer);
        int r = bilog.flush(y);
        if (r < 0) {
          ldpp_dout(dpp, 0) << "ERROR: " << __func__
                            << ": failed to flush bilog entry for " << key
                            << ": " << cpp_strerror(r) << dendl;
          return r;
        }
        return 0;
      },
      bucket_info,
      log_op,
      key, op_tag, &zones_trace, bilog_flags);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "rgw_rados_operate() after unlink_instance() returned r=" << r << dendl;
    return r;
  }

  return 0;
} // bucket_index_unlink_instance

// 从桶索引按版本游标读取指定逻辑头的一页操作日志。
int RGWRados::bucket_index_read_olh_log(const DoutPrefixProvider *dpp,
                                        RGWBucketInfo& bucket_info, RGWObjState& state,
                                        const rgw_obj& obj_instance, uint64_t ver_marker,
                                        std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> > *log,
                                        bool *is_truncated, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);
  int ret =
    bs.init(obj_instance.bucket, obj_instance, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());

  // 逻辑头的索引键不带实例，具体版本由各日志项描述。
  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  auto& shard_ref = bs.bucket_obj;
  ObjectReadOperation op;

  rgw_cls_read_olh_log_ret log_ret;
  int op_ret = 0;
  // 同时传入逻辑头身份和上次读到的代次，避免混用另一代头的日志。
  cls_rgw_get_olh_log(op, key, ver_marker, olh_tag, log_ret, op_ret);
  bufferlist outbl;
  r =  rgw_rados_operate(dpp, shard_ref.ioctx, shard_ref.obj.oid, std::move(op), &outbl, y);
  if (r < 0) {
    return r;
  }
  // 底层读成功后还要检查对象类单独返回的状态。
  if (op_ret < 0) {
    ldpp_dout(dpp, 20) << "cls_rgw_get_olh_log() returned op_ret=" << op_ret << dendl;
    return op_ret;
  }

  // 移交日志和截断标志，由调用方决定是否继续读取。
  *log = std::move(log_ret.log);
  *is_truncated = log_ret.is_truncated;

  return 0;
}

// a multisite sync bug resulted in the OLH head attributes being overwritten by
// the attributes from another zone, causing link_olh() to fail endlessly due to
// olh_tag mismatch. this attempts to detect this case and reconstruct the OLH
// attributes from the bucket index. see http://tracker.ceph.com/issues/37792
// 以索引中的逻辑头身份和当前版本修复实体头的不一致。
int RGWRados::repair_olh(const DoutPrefixProvider *dpp, RGWObjState* state, const RGWBucketInfo& bucket_info,
                         const rgw_obj& obj, optional_yield y)
{
  // fetch the current olh entry from the bucket index
  rgw_bucket_olh_entry olh;
  int r = bi_get_olh(dpp, bucket_info, obj, &olh, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "repair_olh failed to read olh entry for " << obj << dendl;
    return r;
  }
  // 若重读发现标签已经相同就无需再写。
  if (olh.tag == rgw_bl_str(state->olh_tag)) { // mismatch already resolved?
    return 0;
  }

  ldpp_dout(dpp, 4) << "repair_olh setting olh_tag=" << olh.tag
      << " key=" << olh.key << " delete_marker=" << olh.delete_marker << dendl;

  // rewrite OLH_ID_TAG and OLH_INFO from current olh
  ObjectWriteOperation op;
  // assert this is the same olh tag we think we're fixing
  // 比较旧头身份，防止修复动作覆盖更新的头。
  bucket_index_guard_olh_op(dpp, *state, op);
  // preserve existing mtime
  struct timespec mtime_ts = ceph::real_clock::to_timespec(state->mtime);
  op.mtime2(&mtime_ts);
  {
    bufferlist bl;
    bl.append(olh.tag.c_str(), olh.tag.size());
    // 在同一写操作中修正身份、目标实例和删除标记状态。
    op.setxattr(RGW_ATTR_OLH_ID_TAG, bl);
  }
  {
    RGWOLHInfo info;
    info.target = rgw_obj(bucket_info.bucket, olh.key);
    info.removed = olh.delete_marker;
    bufferlist bl;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }
  rgw_rados_ref ref;
  r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }
  // 写入时保留旧修改时间，条件冲突由上层决定是否重试。
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "repair_olh failed to write olh attributes with "
        << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
} // RGWRados::repair_olh

// 用逻辑头身份和已应用的版本上界裁剪索引日志。
int RGWRados::bucket_index_trim_olh_log(const DoutPrefixProvider *dpp,
                                        RGWBucketInfo& bucket_info,
                                        RGWObjState& state,
                                        const rgw_obj& obj_instance, uint64_t ver, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);
  int ret =
    bs.init(obj_instance.bucket, obj_instance, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  // 裁剪时重新检查重分片状态，不能误写旧分片。
  ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
		      [&](BucketShard *pbs) -> int {
			ObjectWriteOperation op;
			op.assert_exists(); // bucket index shard must exist
			cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
			cls_rgw_trim_olh_log(op, key, ver, olh_tag);
                        return pbs->bucket_obj.operate(dpp, std::move(op), y);
                      }, y);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "cls_rgw_trim_olh_log() returned r=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 在实体逻辑头删除后清理桶索引中的逻辑头记录。
int RGWRados::bucket_index_clear_olh(const DoutPrefixProvider *dpp,
                                     RGWBucketInfo& bucket_info,
                                     const std::string& olh_tag,
                                     const rgw_obj& obj_instance, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj_instance, &ref);
  if (r < 0) {
    return r;
  }

  BucketShard bs(this);

  cls_rgw_obj_key key(obj_instance.key.get_index_key_name(), string());

  int ret = guard_reshard(dpp, &bs, obj_instance, bucket_info,
			  [&](BucketShard *pbs) -> int {
			    ObjectWriteOperation op;
			    op.assert_exists(); // bucket index shard must exist
			    auto& ref = bs.bucket_obj;
			    cls_rgw_guard_bucket_resharding(op, -ERR_BUSY_RESHARDING);
			    // 清理携带原身份标签，避免清除同名新头。
			    cls_rgw_clear_olh(op, key, olh_tag);
                            return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
                          }, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "rgw_rados_operate() after cls_rgw_clear_olh() returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 解码当前版本指向和删除标记，损坏属性按读错误处理。
static int decode_olh_info(const DoutPrefixProvider *dpp, CephContext* cct, const bufferlist& bl, RGWOLHInfo *olh)
{
  try {
    auto biter = bl.cbegin();
    decode(*olh, biter);
    return 0;
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode olh info" << dendl;
    return -EIO;
  }
}

// 将一页有序版本日志折叠成逻辑头最终指向和需要删除的实例集合。
int RGWRados::apply_olh_log(const DoutPrefixProvider *dpp,
			    RGWObjectCtx& obj_ctx,
			    RGWObjState& state,
			    RGWBucketInfo& bucket_info,
			    const rgw_obj& obj,
			    bufferlist& olh_tag,
			    std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> >& log,
			    uint64_t *plast_ver,
			    optional_yield y,
			    bool null_verid,
			    rgw_zone_set* zones_trace,
			    bool log_op,
			    const bool force)
{
  // 空页没有可提交的版本，也不推进游标。
  if (log.empty()) {
    return 0;
  }

  librados::ObjectWriteOperation op;

  // 本页最大日志版本同时作为下一页起点和此次应用上界。
  uint64_t last_ver = log.rbegin()->first;
  *plast_ver = last_ver;

  map<uint64_t, vector<rgw_bucket_olh_log_entry> >::iterator iter = log.begin();

  // 同时检查头身份和版本，避免旧日志把更新的头倒退。
  op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, olh_tag);
  op.cmpxattr(RGW_ATTR_OLH_VER, CEPH_OSD_CMPXATTR_OP_GTE, last_ver);

  bufferlist ver_bl;
  string last_ver_s = to_string(last_ver);
  ver_bl.append(last_ver_s.c_str(), last_ver_s.size());
  // 将应用进度与目标信息和待定项删除放入同一笔写操作。
  op.setxattr(RGW_ATTR_OLH_VER, ver_bl);

  struct timespec mtime_ts = real_clock::to_timespec(state.mtime);
  // 应用索引日志时保留对象原修改时间。
  op.mtime2(&mtime_ts);

  bool need_to_link = false;
  uint64_t link_epoch = 0;
  cls_rgw_obj_key key;
  bool delete_marker = false;
  std::string link_op_tag;  // op_tag of the LINK_OLH entry
  // 用集合合并本页中重复出现的实例删除请求。
  set<cls_rgw_obj_key> remove_instances;
  bool need_to_remove = false;

  // decode current epoch and instance
  // 从缓存中的当前代次和目标开始归并，不能假定每页都从空头开始。
  auto olh_ver = state.attrset.find(RGW_ATTR_OLH_VER);
  if (olh_ver != state.attrset.end()) {
    std::string str = olh_ver->second.to_str();
    std::string err;
    link_epoch = strict_strtoll(str.c_str(), 10, &err);
  }
  auto olh_info = state.attrset.find(RGW_ATTR_OLH_INFO);
  if (olh_info != state.attrset.end()) {
    RGWOLHInfo info;
    // 旧指向无法解析时终止，避免在未知版本上继续覆盖。
    int r = decode_olh_info(dpp, cct, olh_info->second, &info);
    if (r < 0) {
      return r;
    }
    info.target.key.get_index_key(&key);
    delete_marker = info.removed;
  }

  // 先按日志代次递增，再按同一代次内的记录顺序处理。
  for (iter = log.begin(); iter != log.end(); ++iter) {
    vector<rgw_bucket_olh_log_entry>::iterator viter = iter->second.begin();
    for (; viter != iter->second.end(); ++viter) {
      rgw_bucket_olh_log_entry& entry = *viter;

      ldpp_dout(dpp, 20) << "olh_log_entry: epoch=" << iter->first << " op=" << (int)entry.op
                     << " key=" << entry.key.name << "[" << entry.key.instance << "] "
                     << (entry.delete_marker ? "(delete)" : "") << dendl;

      if (link_epoch == entry.epoch)
        ldpp_dout(dpp, 1) << "apply_olh_log epoch collision detected for " << entry.key
                          << "; incoming op: " << entry.op << "(" << entry.op_tag << ")" << dendl;

      switch (entry.op) {
      case CLS_RGW_OLH_OP_REMOVE_INSTANCE:
        // 先收集待删除实例，允许后面的重新链接改变决定。
        remove_instances.insert(entry.key);
        break;
      case CLS_RGW_OLH_OP_LINK_OLH:
        // only overwrite a link of the same epoch if its key sorts before
        // or there is a CLS_RGW_OLH_OP_UNLINK_OLH before this op in this batch
        // 除代次推进外，前序解除、空实例或实例号排序也会影响链接选择。
        if (need_to_remove || link_epoch < entry.epoch || key.instance.empty() ||
            key.instance > entry.key.instance) {
          ldpp_dout(dpp, 20) << "apply_olh_log applying key=" << entry.key << " epoch=" << iter->first << " delete_marker=" << entry.delete_marker
              << " over current=" << key << " epoch=" << link_epoch << " delete_marker=" << delete_marker << dendl;

          if (need_to_remove) {
            // cancel the instance removal if it's linked again -- e.g. coming from a multisite remote zone
            // 解除后又链接同一实例时撤销该实例的待删除计划。
            remove_instances.erase(entry.key);
          }
          // 保存最后选中的目标、代次和删除标记属性。
          need_to_link = true;
          need_to_remove = false;
          key = entry.key;
          link_epoch = entry.epoch;
          delete_marker = entry.delete_marker;
          link_op_tag = entry.op_tag;
        } else {
          ldpp_dout(dpp, 20) << "apply_olh skipping key=" << entry.key<< " epoch=" << iter->first << " delete_marker=" << entry.delete_marker
              << " before current=" << key << " epoch=" << link_epoch << " delete_marker=" << delete_marker << dendl;
        }
        break;
      case CLS_RGW_OLH_OP_UNLINK_OLH:
        // 解除指向会覆盖前面选中的链接，后续记录仍可重新建立。
        need_to_remove = true;
        need_to_link = false;
        break;
      // 过时记录不改变指向，仍需清理其待定属性。
      case CLS_RGW_OLH_OP_STALE:
        break;
      default:
        ldpp_dout(dpp, 0) << "ERROR: apply_olh_log: invalid op: " << (int)entry.op << dendl;
        return -EIO;
      }
      // 每条已识别记录都按原操作标签移除对应待定项。
      string attr_name = RGW_ATTR_OLH_PENDING_PREFIX;
      attr_name.append(entry.op_tag);
      op.rmxattr(attr_name.c_str());
    }
  }

  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }

  const rgw_bucket& bucket = obj.bucket;

  bufferlist bl;
  // 仅当本页选出新链接时重新编码目标和删除标记。
  if (need_to_link) {
    rgw_obj target(bucket, key);
    RGWOLHInfo info;
    info.target = target;
    info.removed = delete_marker;
    encode(info, bl);
    op.setxattr(RGW_ATTR_OLH_INFO, bl);
  }

  /* first remove object instances */
  // 在提交逻辑头前依次删除不再需要的实例。
  for (set<cls_rgw_obj_key>::iterator liter = remove_instances.begin();
       liter != remove_instances.end(); ++liter) {
    const cls_rgw_obj_key& key = *liter;
    rgw_obj obj_instance(bucket, key);
    // 以非版本删除处理实体并跳过递归逻辑头更新。
    int ret = delete_obj(dpp, obj_ctx, bucket_info, obj_instance, 0, y,
			 null_verid, RGW_BILOG_FLAG_VERSIONED_OP,
			 ceph::real_time(), zones_trace, log_op, force, true /* skip_olh_obj_update */);
    // 实例已经消失符合预期，其他错误中止本页应用。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: delete_obj() returned " << ret << " obj_instance=" << obj_instance << dendl;
      return ret;
    }
  }

  /* update olh object */
  // 提交带身份和版本条件的头更新，失败时不能提前裁剪日志。
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  if (r < 0) {
    if (r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not apply olh update to oid \"" << ref.obj.oid << "\", r=" << r << dendl;
    }
    return r;
  }

  // apply the same changes to the cached olh state
  // 写成功后再同步本地版本、指向和已消费的待定属性。
  state.attrset[RGW_ATTR_OLH_VER] = ver_bl;
  if (need_to_link) {
    state.attrset[RGW_ATTR_OLH_INFO] = bl;
  }
  for (const auto& [epoch, entries] : log) {
    for (const auto& entry : entries) {
      state.attrset.erase(RGW_ATTR_OLH_PENDING_PREFIX + entry.op_tag);
    }
  }

  // 最终没有指向时按本页最后版本尝试删除逻辑头。
  if (need_to_remove) {
    string olh_tag(state.olh_tag.c_str(), state.olh_tag.length());
    r = clear_olh(dpp, obj_ctx, obj, bucket_info, ref, olh_tag, last_ver, y);
    if (r < 0 && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: could not clear olh, r=" << r << dendl;
      return r;
    }
  } else {
    // 保留逻辑头时仅裁掉已处理的日志，清理阶段的并发取消可以忽略。
    r = bucket_index_trim_olh_log(dpp, bucket_info, state, obj, last_ver, y);
    if (r < 0 && r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: could not trim olh log, r=" << r << dendl;
      return r;
    }
  }

  return 0;
}

// 先解析逻辑头物理引用，再按给定标签和版本执行清理。
int RGWRados::clear_olh(const DoutPrefixProvider *dpp,
                        RGWObjectCtx& obj_ctx,
                        const rgw_obj& obj,
                        RGWBucketInfo& bucket_info,
                        const std::string& tag,
                        const uint64_t ver,
                        optional_yield y) {
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (r < 0) {
    return r;
  }
  return clear_olh(dpp, obj_ctx, obj, bucket_info, ref, tag, ver, y);
}

// 清理过期待定项后，用复合条件保护逻辑头删除。
int RGWRados::clear_olh(const DoutPrefixProvider *dpp,
                        RGWObjectCtx& obj_ctx,
                        const rgw_obj& obj,
                        RGWBucketInfo& bucket_info,
                        rgw_rados_ref& ref,
                        const std::string& tag,
                        const uint64_t ver,
                        optional_yield y) {
  ObjectWriteOperation rm_op;

  RGWObjManifest *manifest = nullptr;
  RGWObjState *s = nullptr;

  // 读取逻辑头本身，不能跟随指向去删除版本对象。
  int r = get_obj_state(dpp, &obj_ctx, bucket_info, obj, &s, &manifest, false, y);
  if (r < 0) {
    return r;
  }
  map<string, bufferlist> pending_entries;
  rgw_filter_attrset(s->attrset, RGW_ATTR_OLH_PENDING_PREFIX, &pending_entries);

  map<string, bufferlist> rm_pending_entries;
  // 将超时记录分离，仍有效的在途操作应阻止删头。
  check_pending_olh_entries(dpp, pending_entries, &rm_pending_entries);

  if (!rm_pending_entries.empty()) {
    // 批量移除已超时标记，失败则停止后续删除。
    r = remove_olh_pending_entries(dpp, bucket_info, *s, obj, rm_pending_entries, y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: rm_pending_entries returned ret=" << r << dendl;
      return r;
    }
  }

  bufferlist tag_bl;
  tag_bl.append(tag.c_str(), tag.length());
  // 同时要求身份、版本未变且没有任何新待定项。
  rm_op.cmpxattr(RGW_ATTR_OLH_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, tag_bl);
  rm_op.cmpxattr(RGW_ATTR_OLH_VER, CEPH_OSD_CMPXATTR_OP_EQ, ver);
  cls_obj_check_prefix_exist(rm_op, RGW_ATTR_OLH_PENDING_PREFIX, true); /* fail if found one of these, pending modification */
  rm_op.remove();

  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(rm_op), y);
  // 此处仅对条件冲突提前返回，其他结果继续进入缓存和索引清理。
  if (r == -ECANCELED) {
    return r; /* someone else made a modification in the meantime */
  }
  // apply the same change to the cached olh state
  s->exists = false;
  s->is_olh = false;
  /* 
   * only clear if was successful, otherwise we might clobber pending operations on this object
   */
  // 使用相同身份标签清理索引侧记录。
  r = bucket_index_clear_olh(dpp, bucket_info, tag, obj, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not clear bucket index olh entries r=" << r << dendl;
    return r;
  }
  return 0;
}

/*
 * read olh log and apply it
 */
// 按页读取并应用逻辑头日志，每次以上一页末版本续读。
int RGWRados::update_olh(const DoutPrefixProvider* dpp,
			 RGWObjectCtx& obj_ctx,
			 RGWObjState* state,
			 RGWBucketInfo& bucket_info,
			 const rgw_obj& obj, optional_yield y,
			 rgw_zone_set* zones_trace,
			 bool null_verid,
			 bool log_op,
			 const bool force)
{
  map<uint64_t, vector<rgw_bucket_olh_log_entry> > log;
  bool is_truncated;
  uint64_t ver_marker = 0;

  do {
    // 读取失败时不处理未取得的日志页。
    int ret = bucket_index_read_olh_log(dpp, bucket_info, *state, obj, ver_marker, &log, &is_truncated, y);
    if (ret < 0) {
      return ret;
    }
    // 应用操作会回填版本游标，失败则保留未完成部分供后续恢复。
    ret = apply_olh_log(dpp, obj_ctx, *state, bucket_info, obj,
			state->olh_tag, log, &ver_marker, y,
			null_verid, zones_trace, log_op, force);
    if (ret < 0) {
      return ret;
    }
  } while (is_truncated);

  return 0;
}

// 先登记待定操作，再链接索引版本，最后把日志应用到逻辑头。
int RGWRados::set_olh(const DoutPrefixProvider *dpp, RGWObjectCtx& obj_ctx,
		      RGWBucketInfo& bucket_info,
		      const rgw_obj& target_obj, bool delete_marker,
		      rgw_bucket_dir_entry_meta *meta,
                      uint64_t olh_epoch, real_time unmod_since, bool high_precision_time,
                      optional_yield y, rgw_zone_set *zones_trace, bool log_data_change,
		      bool skip_olh_obj_update)
{
  string op_tag;

  rgw_obj olh_obj = target_obj;
  // 逻辑头按无实例名寻址，链接目标仍保留具体版本。
  olh_obj.key.instance.clear();

  RGWObjState *state = NULL;
  RGWObjManifest *manifest = nullptr;

  int ret = 0;
  int i;

#define MAX_ECANCELED_RETRY 100
  for (i = 0; i < MAX_ECANCELED_RETRY; i++) {
    // 上轮身份冲突后强制重读头状态，不能沿用旧标签。
    if (ret == -ECANCELED) {
      obj_ctx.invalidate(olh_obj);
    }

    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj, &state, &manifest, false, y); /* don't follow olh */
    if (ret < 0) {
      return ret;
    }

    // 写入本次专属待定项，使其他读者知道可能有日志尚未应用。
    ret = olh_init_modification(dpp, bucket_info, *state, olh_obj, &op_tag, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "olh_init_modification() target_obj=" << target_obj << " delete_marker=" << (int)delete_marker << " returned " << ret << dendl;
      if (ret == -ECANCELED) {
        continue;
      }
      return ret;
    }
    if (cct->_conf->rgw_debug_inject_set_olh_err) {
      // fail here to simulate the scenario of an unlinked object instance
      ret = -cct->_conf->rgw_debug_inject_set_olh_err;
    } else {
      // 将目标实例或删除标记链接到索引，并传递同一操作标签。
      ret = bucket_index_link_olh(dpp, bucket_info, *state, target_obj,
		                              delete_marker, op_tag, meta, olh_epoch, unmod_since,
		                              high_precision_time, y, zones_trace, log_data_change);
    }
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "bucket_index_link_olh() target_obj=" << target_obj << " delete_marker=" << (int)delete_marker << " returned " << ret << dendl;
      // 链接失败先尝试撤销自己的待定项。
      olh_cancel_modification(dpp, bucket_info, *state, olh_obj, op_tag, y);
      if (ret == -ECANCELED) {
        // the bucket index rejected the link_olh() due to olh tag mismatch;
        // attempt to reconstruct olh head attributes based on the bucket index
        // 身份冲突时依据索引修复实体头，再从新快照重试。
        int r2 = repair_olh(dpp, state, bucket_info, olh_obj, y);
        if (r2 < 0 && r2 != -ECANCELED) {
          return r2;
        }
        continue;
      }
      // it's possible that the pending xattr from this op prevented the olh
      // object from being cleaned by another thread that was deleting the last
      // existing version. We invoke a best-effort update_olh here to handle this case.
      // 非冲突错误也可尝试消费遗留日志，最终仍返回原链接错误。
      if (! skip_olh_obj_update) {
        int r = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y, zones_trace, false /* null_verid */, log_data_change);
        if (r < 0 && r != -ECANCELED) {
          ldpp_dout(dpp, 20) << "update_olh() target_obj=" << olh_obj << " returned " << r << dendl;
        }
      }
      return ret;
    }
    break;
  }

  // 连续冲突达到重试上限后报告输入输出错误。
  if (i == MAX_ECANCELED_RETRY) {
    ldpp_dout(dpp, 0) << "ERROR: exceeded max ECANCELED retries, aborting (EIO)" << dendl;
    return -EIO;
  }

  // exit early if we're skipping the olh update and just updating the index
  // 批量操作可延后更新实体头，由后续操作集中应用。
  if (skip_olh_obj_update) {
    ldpp_dout(dpp, 20) << "skip update_olh() target_obj=" << olh_obj << dendl;
    return 0;
  }

  // 索引链接已完成，此时回放冲突无需再重复提交链接。
  ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y, zones_trace, false /* null_verid */, log_data_change);
  if (ret == -ECANCELED) { /* already did what we needed, no need to retry, raced with another user */
    ret = 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "update_olh() target_obj=" << target_obj << " returned " << ret << dendl;
    return ret;
  }

  return 0;
}

// 解除明确实例的索引关联，并按需回放对当前版本的影响。
int RGWRados::unlink_obj_instance(const DoutPrefixProvider* dpp,
				  RGWObjectCtx& obj_ctx,
				  RGWBucketInfo& bucket_info,
				  const rgw_obj& target_obj,
                                  uint64_t olh_epoch,
				  optional_yield y,
				  uint16_t bilog_flags,
				  bool null_verid,
				  rgw_zone_set* zones_trace,
				  bool log_op,
				  const bool force,
				  const bool skip_olh_obj_update)
{
  string op_tag;

  rgw_obj olh_obj = target_obj;
  olh_obj.key.instance.clear();

  RGWObjState *state = NULL;
  RGWObjManifest *manifest = NULL;

  int ret = 0;
  int i;

  for (i = 0; i < MAX_ECANCELED_RETRY; i++) {
    // 并发条件失败时先清掉旧逻辑头快照再重试。
    if (ret == -ECANCELED) {
      obj_ctx.invalidate(olh_obj);
    }

    ret = get_obj_state(dpp, &obj_ctx, bucket_info, olh_obj, &state, &manifest, false, y); /* don't follow olh */
    if (ret < 0)
      return ret;

    // 在解除关联前先给本次操作登记独立待定项。
    ret = olh_init_modification(dpp, bucket_info, *state, olh_obj, &op_tag, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "olh_init_modification() target_obj=" << target_obj << " returned " << ret << dendl;
      if (ret == -ECANCELED) {
        continue;
      }
      return ret;
    }

    string olh_tag(state->olh_tag.c_str(), state->olh_tag.length());
    
    if (cct->_conf->rgw_debug_inject_latency_bi_unlink) {
      // simulates queue latency for unlink ops to validate behavior with
      // concurrent delete requests for the same object version instance
      std::this_thread::sleep_for(cct->_conf->rgw_debug_inject_latency_bi_unlink * std::chrono::seconds{1});
    }

    // 显式空版本需要在版本操作标志之外再记录空版本标志。
    if (null_verid) {
      bilog_flags = bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP | RGW_BILOG_NULL_VERSION;
    } else {
      bilog_flags = bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP;
    }

    // 使用当前头身份和本次待定标签提交实例解除。
    ret = bucket_index_unlink_instance(dpp, bucket_info, target_obj,
				       op_tag, olh_tag, olh_epoch, y,
				       bilog_flags, zones_trace, log_op);
    if (ret < 0) {
      // 解除失败先撤销自己的标记，条件冲突再换新快照重试。
      olh_cancel_modification(dpp, bucket_info, *state, olh_obj, op_tag, y);
      ldpp_dout(dpp, 20) << "bucket_index_unlink_instance() target_obj=" <<
	target_obj << " returned " << ret << dendl;
      if (ret == -ECANCELED) {
        continue;
      }
      // it's possible that the pending xattr from this op prevented the olh
      // object from being cleaned by another thread that was deleting the last
      // existing version. We invoke a best-effort update_olh here to handle this case.
      // 未要求跳过时仍尝试推进遗留日志，但保留解除失败的返回值。
      if (! skip_olh_obj_update) {
        int r = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y,
                           zones_trace, null_verid, log_op, force);
        if (r < 0 && r != -ECANCELED) {
          ldpp_dout(dpp, 20) << "update_olh() target_obj=" << olh_obj << " returned " << r << dendl;
        }
      }
      return ret;
    } // if error in bucket_index_unlink_instance call
    break;
  } // cancel retry loop

  // 重试耗尽时不能宣称该实例已经解除。
  if (i == MAX_ECANCELED_RETRY) {
    ldpp_dout(dpp, 0) << "ERROR: exceeded max ECANCELED retries, aborting (EIO)" << dendl;
    return -EIO;
  }

  // 批量删除可以把逻辑头更新留到最后一次。
  if (skip_olh_obj_update) {
    ldpp_dout(dpp, 20) << "skip update_olh() target_obj=" << olh_obj << dendl;
    return 0;
  }

  // 解除成功后回放索引日志，此阶段的并发取消不再重复解除。
  ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y,
		   zones_trace, null_verid, log_op, force);
  if (ret == -ECANCELED) { /* already did what we needed, no need to retry, raced with another user */
    return 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "update_olh() target_obj=" << target_obj << " returned " << ret << dendl;
    return ret;
  }

  return 0;
}

// 为新版本生成不含下划线的随机实例名。
void RGWRados::gen_rand_obj_instance_name(rgw_obj_key *target_key)
{
#define OBJ_INSTANCE_LEN 32
  char buf[OBJ_INSTANCE_LEN + 1];

  gen_rand_alphanumeric_no_underscore(cct, buf, OBJ_INSTANCE_LEN); /* don't want it to get url escaped,
                                                                      no underscore for instance name due to the way we encode the raw keys */

  target_key->set_instance(buf);
}

// 将对象版本命名委托给键级入口。
void RGWRados::gen_rand_obj_instance_name(rgw_obj *target_obj)
{
  gen_rand_obj_instance_name(&target_obj->key);
}

// 直接读取并解析逻辑头指向，不执行待定日志恢复。
int RGWRados::get_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw_obj& obj, RGWOLHInfo *olh, optional_yield y)
{
  map<string, bufferlist> attrset;

  ObjectReadOperation op;
  op.getxattrs(&attrset, NULL);

  int r = obj_operate(dpp, bucket_info, obj, std::move(op), y);
  if (r < 0) {
    return r;
  }

  auto iter = attrset.find(RGW_ATTR_OLH_INFO);
  // 缺少指向属性时无法把该对象当作可解析的逻辑头。
  if (iter == attrset.end()) { /* not an olh */
    return -EINVAL;
  }

  return decode_olh_info(dpp, cct, iter->second, olh);
}

// 从按标签排列的待定属性中分离超过配置期限的记录。
void RGWRados::check_pending_olh_entries(const DoutPrefixProvider *dpp,
					 map<string, bufferlist>& pending_entries,
                                         map<string, bufferlist> *rm_pending_entries)
{
  map<string, bufferlist>::iterator iter = pending_entries.begin();

  real_time now = real_clock::now();

  while (iter != pending_entries.end()) {
    auto biter = iter->second.cbegin();
    RGWOLHPendingInfo pending_info;
    try {
      decode(pending_info, biter);
    } catch (buffer::error& err) {
      /* skipping bad entry, we could remove it but it might hide a bug */
      ldpp_dout(dpp, 0) << "ERROR: failed to decode pending entry " << iter->first << dendl;
      // 损坏的时间记录无法判断过期，保留并继续检查下一项。
      ++iter;
      continue;
    }

    map<string, bufferlist>::iterator cur_iter = iter;
    ++iter;
    // 过期项从待处理集合移到删除集合。
    if (now - pending_info.time >= make_timespan(cct->_conf->rgw_olh_pending_timeout_sec)) {
      (*rm_pending_entries)[cur_iter->first] = cur_iter->second;
      pending_entries.erase(cur_iter);
    } else {
      /* entries names are sorted by time (rounded to a second) */
      // 标签带时间前缀，遇到未过期记录就结束本轮扫描。
      break;
    }
  }
}

// 按批移除过期逻辑头标记，保留最新读取的头修改时间。
int RGWRados::remove_olh_pending_entries(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, RGWObjState& state, const rgw_obj& olh_obj, map<string, bufferlist>& pending_attrs, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_obj_head_ref(dpp, bucket_info, olh_obj, &ref);
  if (r < 0) {
    return r;
  }

  // trim no more than 1000 entries per osd op
  constexpr int max_entries = 1000;

  // read the head's current mtime and ID_TAG: the caller's state can be stale, e.g. in
  // clear_olh() it's cached from before apply_olh_log() removed the null version's data
  real_time mtime;
  map<string, bufferlist> attrs;
  // 清理前重新取得普通写标签和时间，头已消失时无需再删。
  r = raw_obj_stat(dpp, ref.obj, nullptr, &mtime, nullptr, &attrs, nullptr, nullptr, y);
  if (r == -ENOENT) {
    return 0;
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not stat oid \"" << ref.obj.oid << "\", r=" << r << dendl;
    return r;
  }
  struct timespec mtime_ts = real_clock::to_timespec(mtime);
  // a head without the tag (e.g. its data was removed by apply_olh_log()) compares as empty
  // cmpxattr below also checks that the tag is still absent
  bufferlist obj_tag;
  if (auto it = attrs.find(RGW_ATTR_ID_TAG); it != attrs.end()) {
    obj_tag = it->second;
  }

  auto i = pending_attrs.begin();
  // 每批都重新附加逻辑头和普通写标签条件，防止跨批覆盖并发更新。
  while (i != pending_attrs.end()) {
    ObjectWriteOperation op;
    bucket_index_guard_olh_op(dpp, state, op);
    // preserve the head object's mtime, unless it was overwritten since we read it
    op.cmpxattr(RGW_ATTR_ID_TAG, CEPH_OSD_CMPXATTR_OP_EQ, obj_tag);
    op.mtime2(&mtime_ts);

    // 每笔复合操作最多删除一千个属性。
    for (int n = 0; n < max_entries && i != pending_attrs.end(); ++n, ++i) {
      op.rmxattr(i->first.c_str());
    }

    r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
    // 对象消失或比较冲突时停止清理，不把并发变化当成致命错误。
    if (r == -ENOENT || r == -ECANCELED) {
      /* raced with some other change, shouldn't sweat about it */
      return 0;
    }
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": could not apply olh update to oid \"" << ref.obj.oid << "\", r=" << r << dendl;
      return r;
    }
  }
  return 0;
}

// 读当前版本时先尝试恢复未完成的逻辑头更新，再解析实际目标。
int RGWRados::follow_olh(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, RGWObjectCtx& obj_ctx, RGWObjState *state, const rgw_obj& olh_obj, rgw_obj *target, optional_yield y)
{
  map<string, bufferlist> pending_entries;
  rgw_filter_attrset(state->attrset, RGW_ATTR_OLH_PENDING_PREFIX, &pending_entries);

  map<string, bufferlist> rm_pending_entries;
  // 先区分已过期的操作和仍可能需要回放的操作。
  check_pending_olh_entries(dpp, pending_entries, &rm_pending_entries);

  if (!rm_pending_entries.empty()) {
    // 清除超时标记失败时上报，不能贸然返回旧指向。
    int ret = remove_olh_pending_entries(dpp, bucket_info, *state, olh_obj, rm_pending_entries, y);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "ERROR: rm_pending_entries returned ret=" << ret << dendl;
      return ret;
    }
  }
  // 仍有待定操作时尝试从桶索引回放日志。
  if (!pending_entries.empty()) {
    ldpp_dout(dpp, 20) << __func__ << "(): found pending entries, need to update_olh() on bucket=" << olh_obj.bucket << dendl;

    int ret = update_olh(dpp, obj_ctx, state, bucket_info, olh_obj, y);
    if (ret == -ECANCELED) {
      // ECANCELED can mean the olh tag changed in the bucket index or object,
      // or another replay advanced the olh version. If a version was linked,
      // reread the olh head and replay again instead of treating it as removed.
      // 回放冲突且从未有过目标指向时按缺失返回。
      if (state->attrset.find(RGW_ATTR_OLH_INFO) == state->attrset.end()) {
        return -ENOENT; // no version was ever linked
      }
      // callers hold pointers to this state, so reset it in place rather than invalidate()
      // 保留访问选项，原地重置快照和清单，让外层重新读取。
      RGWObjState fresh;
      fresh.is_atomic = state->is_atomic;
      fresh.prefetch_data = state->prefetch_data;
      fresh.compressed = state->compressed;
      *state = fresh;
      obj_ctx.get_state(olh_obj)->manifest.reset();
      return -EAGAIN;
    }
    if (ret < 0) {
      return ret;
    }
    // later follows in this request resolve the same version
    // 回放成功后从缓存剔除本轮检查的待定标记。
    for (const auto& [name, bl] : pending_entries) {
      state->attrset.erase(name);
    }
  }

  auto iter = state->attrset.find(RGW_ATTR_OLH_VER);
  // 没有逻辑头版本属性说明当前状态不符合跟随要求。
  if (iter == state->attrset.end()) {
    return -EINVAL;
  }
  iter = state->attrset.find(RGW_ATTR_OLH_INFO);
  // 回放可能删除整个头，也可能尚未建立首个版本。
  if (!state->exists || iter == state->attrset.end()) {
    return -ENOENT; // the replay removed the olh head, or no version was linked
  }

  RGWOLHInfo olh;
  int ret = decode_olh_info(dpp, cct, iter->second, &olh);
  if (ret < 0) {
    return ret;
  }

  // 删除标记使普通按名读取返回不存在，保留标记信息供上层区分。
  if (olh.removed) {
    /* the object is a delete marker */
    state->is_dm = true;
    return -ENOENT;
  }

  // 只把有效指向交回调用方，实际版本状态另行加载。
  *target = olh.target;

  return 0;
}

// 在一次物理对象读取中按需组合版本、属性、时间、大小及首块预读。
int RGWRados::raw_obj_stat(const DoutPrefixProvider *dpp,
                           rgw_raw_obj& obj, uint64_t *psize, real_time *pmtime, uint64_t *epoch,
                           map<string, bufferlist> *attrs, bufferlist *first_chunk,
                           RGWObjVersionTracker *objv_tracker, optional_yield y)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  map<string, bufferlist> unfiltered_attrset;
  uint64_t size = 0;
  struct timespec mtime_ts;

  ObjectReadOperation op;
  // 有版本跟踪器时将检查和读取版本加入同一请求。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_read(&op);
  }
  if (attrs) {
    op.getxattrs(&unfiltered_attrset, NULL);
  }
  // 长度和时间共用一次状态查询。
  if (psize || pmtime) {
    op.stat2(&size, &mtime_ts, NULL);
  }
  // 预读从字节零开始，最多读取配置的一个块。
  if (first_chunk) {
    op.read(0, cct->_conf->rgw_max_chunk_size, first_chunk, NULL);
  }

  bufferlist outbl;
  // 复合读返回后才使用各子操作的输出。
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), &outbl, y, 0, nullptr, epoch);
  if (r < 0)
    return r;

  if (psize)
    *psize = size;
  if (pmtime)
    *pmtime = ceph::real_clock::from_timespec(mtime_ts);
  if (attrs) {
    // 只保留网关属性前缀，避免向上层暴露无关的底层属性。
    rgw_filter_attrset(unfiltered_attrset, RGW_ATTR_PREFIX, attrs);
  }

  return 0;
}

// 从指定布局的分片索引头汇总桶统计和版本游标。
int RGWRados::get_bucket_stats(const DoutPrefixProvider *dpp, optional_yield y,
			       RGWBucketInfo& bucket_info,
			       const rgw::bucket_index_layout_generation& idx_layout,
			       int shard_id, string *bucket_ver, string *master_ver,
			       map<RGWObjCategory, RGWStorageStats>& stats,
			       string *max_marker, bool *syncstopped)
{
  vector<rgw_bucket_dir_header> headers;
  map<int, string> bucket_instance_ids;
  // 先取得分片头及编号映射，后续按相同顺序配对。
  int r = svc.bi_rados->cls_bucket_head(dpp, bucket_info, idx_layout, shard_id,
                                        &headers, &bucket_instance_ids, y);
  if (r < 0) {
    return r;
  }

  ceph_assert(headers.size() == bucket_instance_ids.size());

  auto iter = headers.begin();
  map<int, string>::iterator viter = bucket_instance_ids.begin();
  BucketIndexShardsManager ver_mgr;
  BucketIndexShardsManager master_ver_mgr;
  BucketIndexShardsManager marker_mgr;
  char buf[64];
  // 每个分片累加容量和数量，版本信息仍按分片编号保留。
  for(; iter != headers.end(); ++iter, ++viter) {
    accumulate_raw_stats(*iter, stats);
    snprintf(buf, sizeof(buf), "%lu", (unsigned long)iter->ver);
    ver_mgr.add(viter->first, string(buf));
    snprintf(buf, sizeof(buf), "%lu", (unsigned long)iter->master_ver);
    master_ver_mgr.add(viter->first, string(buf));
    // 单分片直接返回标记，跨分片则组合成可分别续读的标记串。
    if (shard_id >= 0) {
      *max_marker = iter->max_marker;
    } else {
      marker_mgr.add(viter->first, iter->max_marker);
    }
    if (syncstopped != NULL)
      *syncstopped = iter->syncstopped;
  }
  ver_mgr.to_string(bucket_ver);
  master_ver_mgr.to_string(master_ver);
  if (shard_id < 0) {
    marker_mgr.to_string(max_marker);
  }
  return 0;
}

// 汇聚多个异步索引头响应，由最后一个预期响应触发上层回调。
class RGWGetBucketStatsContext : public RGWGetDirHeader_CB {
  // 持有上层回调引用直至交付结果或上下文销毁。
  boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb;
  // 尚待接收的分片响应数，由创建者预先指定。
  uint32_t pendings;
  // 跨分片及对象类别累计的字节数和对象数。
  RGWStorageStats stats;
  // 成功响应不会清掉先前失败，后来的失败可替换原错误。
  int ret_code;
  // 部分提交失败后禁止再向调用方交付结果。
  bool should_cb;
  // 同一把锁保护并发归并、剩余计数和禁用回调。
  ceph::mutex lock = ceph::make_mutex("RGWGetBucketStatsContext");

public:
  // 接管上层回调引用并在提交各分片请求前固定预期次数。
  RGWGetBucketStatsContext(boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb, uint32_t _pendings)
    : cb(std::move(cb)), pendings(_pendings), stats(), ret_code(0), should_cb(true)
  {}

  // 每个分片的完成处理在锁内累计或记错，并判断是否需要通知。
  void handle_response(int r, const rgw_bucket_dir_header& header) override {
    std::lock_guard l{lock};
    // 已禁用的迟到回调不再触碰汇总结果。
    if (should_cb) {
      if (r >= 0) {
        // 成功分片按类别累计，失败分片仅记录错误码。
        for (const auto& [c, s] : header.stats) {
          stats.size += s.total_size;
          stats.size_rounded += s.total_size_rounded;
          stats.size_utilized += s.actual_size;
          stats.num_objects += s.num_entries;
        }
      } else {
        ret_code = r;
      }

      // Are we all done?
      // 最后一个预期响应在持锁期间调用上层并归还回调引用。
      if (--pendings == 0) {
        cb->handle_response(ret_code, stats);
        cb.reset();
      }
    }
  }

  // 提交中途失败时与在途完成处理互斥地关闭通知。
  void unset_cb() {
    std::lock_guard l{lock};
    should_cb = false;
  }
};

// 启动异步分片统计，返回值只描述提交阶段。
int RGWRados::get_bucket_stats_async(const DoutPrefixProvider *dpp, RGWBucketInfo& bucket_info, const rgw::bucket_index_layout_generation& idx_layout, int shard_id, boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb)
{
  int num_aio = 0;
  // 预期次数来自当前布局的分片总数，未分片按一次计算。
  boost::intrusive_ptr headercb = new RGWGetBucketStatsContext(std::move(cb), bucket_info.layout.current_index.layout.normal.num_shards ? : 1);
  int r = cls_bucket_head_async(dpp, bucket_info, idx_layout, shard_id, headercb, &num_aio);
  if (r < 0) {
    // 若已有部分请求发出则关闭上层通知，避免错误返回后再交付部分结果。
    if (num_aio) {
      headercb->unset_cb();
    }
  }
  return r;
}

// 先把元数据键解析为桶实例身份，再读取指定实例。
int RGWRados::get_bucket_instance_info(const string& meta_key,
				       RGWBucketInfo& info,
                                       real_time *pmtime,
				       map<string, bufferlist> *pattrs,
				       optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  rgw_bucket bucket;
  rgw_bucket_parse_bucket_key(cct, meta_key, &bucket, nullptr);

  return get_bucket_instance_info(bucket, info, pmtime, pattrs, y, dpp);
}

// 通过桶控制接口按实例读取，可同时取修改时间和属性。
int RGWRados::get_bucket_instance_info(const rgw_bucket& bucket, RGWBucketInfo& info,
                                       real_time *pmtime, map<string, bufferlist> *pattrs, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  return ctl.bucket->read_bucket_instance_info(bucket, &info,
					       y,
                                               dpp,
					       RGWBucketCtl::BucketInstance::GetParams()
					       .set_mtime(pmtime)
					       .set_attrs(pattrs));
}

// 只给出租户和桶名时由控制接口解析当前实例。
int RGWRados::get_bucket_info(RGWServices *svc,
                              const string& tenant, const string& bucket_name,
                              RGWBucketInfo& info,
                              real_time *pmtime,
                              optional_yield y,
                              const DoutPrefixProvider *dpp, RGWBucketCtl* bucket_ctl, map<string, bufferlist> *pattrs)
{
  rgw_bucket bucket;
  bucket.tenant = tenant;
  bucket.name = bucket_name;
  return bucket_ctl->read_bucket_info(bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(pmtime)
				      .set_attrs(pattrs));
}

// 用已知读版本请求刷新，允许桶名已切换到其他实例。
int RGWRados::try_refresh_bucket_info(RGWBucketInfo& info,
                                      ceph::real_time *pmtime,
                                      const DoutPrefixProvider *dpp, optional_yield y,
                                      map<string, bufferlist> *pattrs,
                                      RGWBucketCtl* bucket_ctl)
{
  rgw_bucket bucket = info.bucket;
  // 先移除旧实例号，避免刷新仍被固定在旧实例上。
  bucket.bucket_id.clear();

  auto rv = info.objv_tracker.read_version;

  return bucket_ctl->read_bucket_info(bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(pmtime)
				      .set_attrs(pattrs)
				      .set_refresh_version(rv));
}

// 将排他条件、时间和属性一起交给桶实例存储接口。
int RGWRados::put_bucket_instance_info(RGWBucketInfo& info, bool exclusive,
                              real_time mtime, const map<string, bufferlist> *pattrs,
                              const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl)
{
  return bucket_ctl->store_bucket_instance_info(info.bucket, info, y, dpp,
						RGWBucketCtl::BucketInstance::PutParams()
						.set_exclusive(exclusive)
						.set_mtime(mtime)
						.set_attrs(pattrs));
}

// 先保存实例，再按需写入从桶名到实例的关联。
int RGWRados::put_linked_bucket_info(RGWBucketInfo& info, bool exclusive, real_time mtime, obj_version *pep_objv,
                                     const map<string, bufferlist> *pattrs, bool create_entry_point,
                                     const DoutPrefixProvider *dpp, optional_yield y, RGWBucketCtl* bucket_ctl)
{
  // 尚无独立实例对象或显式要求创建入口时才需要第二步。
  bool create_head = !info.has_instance_obj || create_entry_point;

  int ret = put_bucket_instance_info(info, exclusive, mtime, pattrs, dpp, y, bucket_ctl);
  if (ret < 0) {
    return ret;
  }

  // 只更新已有实例时不改桶名入口的版本。
  if (!create_head)
    return 0; /* done! */

  RGWBucketEntryPoint entry_point;
  // 新入口指向已写入的实例，并携带所有者和创建时间。
  entry_point.bucket = info.bucket;
  entry_point.owner = info.owner;
  entry_point.creation_time = info.creation_time;
  entry_point.linked = true;
  RGWObjVersionTracker ot;
  // 入口使用独立版本，调用方未指定时生成并按需回填。
  if (pep_objv && !pep_objv->tag.empty()) {
    ot.write_version = *pep_objv;
  } else {
    ot.generate_new_write_ver(cct);
    if (pep_objv) {
      *pep_objv = ot.write_version;
    }
  }
  // 入口写失败时实例可能已经存在，调用方需处理同名竞争。
  ret = bucket_ctl->store_bucket_entrypoint_info(info.bucket, entry_point, y, dpp, RGWBucketCtl::Bucket::PutParams()
						                          .set_exclusive(exclusive)
									  .set_objv_tracker(&ot)
									  .set_mtime(mtime));
  if (ret < 0)
    return ret;

  return 0;
}

// 异步追加只返回提交状态，此处不等待追加结果。
int RGWRados::append_async(const DoutPrefixProvider *dpp, rgw_raw_obj& obj, size_t size, bufferlist& bl)
{
  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }
  librados::Rados *rad = get_rados_handle();
  librados::AioCompletion *completion = rad->aio_create_completion(nullptr, nullptr);

  r = ref.ioctx.aio_append(ref.obj.oid, completion, bl, size);
  // 提交后归还本地完成句柄引用，不能据此判断数据已写入。
  completion->release();
  return r;
}

// 从指定池的首个物理对象开始迭代。
int RGWRados::pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, RGWPoolIterCtx& ctx)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  int r = open_pool_ctx(dpp, pool, io_ctx, false, false);
  if (r < 0)
    return r;

  iter = io_ctx.nobjects_begin();

  return 0;
}

// 将外部续列标记解析成底层游标后恢复池遍历。
int RGWRados::pool_iterate_begin(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& cursor, RGWPoolIterCtx& ctx)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  int r = open_pool_ctx(dpp, pool, io_ctx, false, false);
  if (r < 0)
    return r;

  librados::ObjectCursor oc;
  // 非法游标直接拒绝，不能静默从头重新遍历。
  if (!oc.from_str(cursor)) {
    ldpp_dout(dpp, 10) << "failed to parse cursor: " << cursor << dendl;
    return -EINVAL;
  }

  try {
    // 从指定位置建立迭代器，底层异常转换成负错误码。
    iter = io_ctx.nobjects_begin(oc);
    return 0;
  } catch (const std::system_error& e) {
    r = -e.code().value();
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "nobjects_begin threw " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

// 将当前物理扫描位置序列化，供后续请求续读。
string RGWRados::pool_iterate_get_cursor(RGWPoolIterCtx& ctx)
{
  return ctx.iter.get_cursor().to_str();
}

// 按扫描数量限制一轮物理对象遍历，过滤后返回条数可能更少。
static int do_pool_iterate(const DoutPrefixProvider *dpp, CephContext* cct, RGWPoolIterCtx& ctx, uint32_t num,
                           vector<rgw_bucket_dir_entry>& objs,
                           bool *is_truncated, const rgw::AccessListFilter& filter)
{
  librados::IoCtx& io_ctx = ctx.io_ctx;
  librados::NObjectIterator& iter = ctx.iter;

  // 调用前已到末尾时用不存在表示遍历结束。
  if (iter == io_ctx.nobjects_end())
    return -ENOENT;

  uint32_t i;

  // 被过滤掉的对象同样消耗扫描预算并推进迭代器。
  for (i = 0; i < num && iter != io_ctx.nobjects_end(); ++i, ++iter) {
    rgw_bucket_dir_entry e;

    string oid = iter->get_oid();
    ldpp_dout(dpp, 20) << "RGWRados::pool_iterate: got " << oid << dendl;

    // fill it in with initial values; we may correct later
    // 过滤器可以改写对象名，只有通过的名字才加入结果。
    if (filter && !filter(oid, oid))
      continue;

    e.key = oid;
    objs.push_back(e);
  }

  // 是否截断由池中是否还有候选决定，不能从输出数量推断。
  if (is_truncated)
    *is_truncated = (iter != io_ctx.nobjects_end());

  return objs.size();
}

// 对池迭代异常统一转换错误码，保留系统错误的具体原因。
int RGWRados::pool_iterate(const DoutPrefixProvider *dpp, RGWPoolIterCtx& ctx, uint32_t num, vector<rgw_bucket_dir_entry>& objs,
                           bool *is_truncated, const rgw::AccessListFilter& filter)
{
  // catch exceptions from NObjectIterator::operator++()
  try {
    return do_pool_iterate(dpp, cct, ctx, num, objs, is_truncated, filter);
  } catch (const std::system_error& e) {
    int r = -e.code().value();
    ldpp_dout(dpp, 10) << "NObjectIterator threw exception " << e.what()
       << ", returning " << r << dendl;
    return r;
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << "NObjectIterator threw exception " << e.what()
       << ", returning -5" << dendl;
    return -EIO;
  }
}

// 只在首次调用时根据池和游标初始化物理扫描上下文。
int RGWRados::list_raw_objects_init(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& marker, RGWListRawObjsCtx *ctx)
{
  if (!ctx->initialized) {
    int r = pool_iterate_begin(dpp, pool, marker, ctx->iter_ctx);
    if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list objects pool_iterate_begin() returned r=" << r << dendl;
      return r;
    }
    ctx->initialized = true;
  }
  return 0;
}

// 从已初始化的上下文继续按前缀返回物理对象名。
int RGWRados::list_raw_objects_next(const DoutPrefixProvider *dpp, const string& prefix_filter, int max,
                                    RGWListRawObjsCtx& ctx, list<string>& oids,
                                    bool *is_truncated)
{
  if (!ctx.initialized) {
    return -EINVAL;
  }
  // 前缀过滤在池扫描期间执行，空结果页未必意味着已耗尽。
  auto filter = rgw::AccessListFilterPrefix(prefix_filter);
  vector<rgw_bucket_dir_entry> objs;
  int r = pool_iterate(dpp, ctx.iter_ctx, max, objs, is_truncated, filter);
  if (r < 0) {
    if(r != -ENOENT)
      ldpp_dout(dpp, 10) << "failed to list objects pool_iterate returned r=" << r << dendl;
    return r;
  }

  vector<rgw_bucket_dir_entry>::iterator iter;
  // 对外只追加对象名，不传递临时目录项。
  for (iter = objs.begin(); iter != objs.end(); ++iter) {
    oids.push_back(iter->key.name);
  }

  return oids.size();
}

// 首次从空游标开始，后续复用调用方保留的迭代器。
int RGWRados::list_raw_objects(const DoutPrefixProvider *dpp, const rgw_pool& pool, const string& prefix_filter,
			       int max, RGWListRawObjsCtx& ctx, list<string>& oids,
			       bool *is_truncated)
{
  if (!ctx.initialized) {
    int r = list_raw_objects_init(dpp, pool, string(), &ctx);
    if (r < 0) {
      return r;
    }
  }

  return list_raw_objects_next(dpp, prefix_filter, max, ctx, oids, is_truncated);
}

// 导出下一次原始对象扫描可使用的位置。
string RGWRados::list_raw_objs_get_cursor(RGWListRawObjsCtx& ctx)
{
  return pool_iterate_get_cursor(ctx.iter_ctx);
}

// 读取明确版本的索引记录并还原目录项，包括没有正文的删除标记。
int RGWRados::bi_get_instance(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                              rgw_bucket_dir_entry *dirent, optional_yield y)
{
  rgw_cls_bi_entry bi_entry;
  int r = bi_get(dpp, bucket_info, obj, BIIndexType::Instance, &bi_entry, y);
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: bi_get() returned r=" << r << dendl;
  }
  if (r < 0) {
    return r;
  }
  auto iter = bi_entry.data.cbegin();
  try {
    // 实例记录损坏时返回读错误，与键不存在区分。
    decode(*dirent, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode bi_entry()" << dendl;
    return -EIO;
  }

  return 0;
}

// 读取索引中的逻辑头记录，供身份修复使用。
int RGWRados::bi_get_olh(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                         rgw_bucket_olh_entry *olh, optional_yield y)
{
  rgw_cls_bi_entry bi_entry;
  int r = bi_get(dpp, bucket_info, obj, BIIndexType::OLH, &bi_entry, y);
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: bi_get() returned r=" << r << dendl;
  }
  if (r < 0) {
    return r;
  }
  auto iter = bi_entry.data.cbegin();
  try {
    // 按逻辑头格式解析版本指向，不能用普通目录项解码。
    decode(*olh, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode bi_entry()" << dendl;
    return -EIO;
  }

  return 0;
}

// 根据对象哈希找到索引分片，再按记录类型和实例键读取。
int RGWRados::bi_get(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                     BIIndexType index_type, rgw_cls_bi_entry *entry, optional_yield y)
{
  BucketShard bs(this);
  int ret = bs.init(dpp, bucket_info, obj, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  // 名字使用索引编码，实例号保留为独立字段。
  cls_rgw_obj_key key(obj.key.get_index_key_name(), obj.key.instance);

  auto& ref = bs.bucket_obj;

  return cls_rgw_bi_get(ref.ioctx, ref.obj.oid, index_type, key, entry);
}

// 只向调用方的复合写追加索引操作，实际提交由调用方负责。
void RGWRados::bi_put(ObjectWriteOperation& op, BucketShard& bs, rgw_cls_bi_entry& entry, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  cls_rgw_bi_put(op, ref.obj.oid, entry);
}

// 在已定位的分片直接写入原始索引记录。
int RGWRados::bi_put(BucketShard& bs, rgw_cls_bi_entry& entry, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  int ret = cls_rgw_bi_put(ref.ioctx, ref.obj.oid, entry);
  if (ret < 0)
    return ret;

  return 0;
}

// 根据记录所属对象重新定位索引分片后写入。
int RGWRados::bi_put(const DoutPrefixProvider *dpp, rgw_bucket& bucket, rgw_obj& obj, rgw_cls_bi_entry& entry, optional_yield y)
{
  // make sure incomplete multipart uploads are hashed correctly
  // 分段上传元数据按原对象名散列，不能用带上传标识的完整名。
  if (obj.key.ns == RGW_OBJ_NS_MULTIPART) {
    RGWMPObj mp;
    mp.from_meta(obj.key.name);
    obj.index_hash_source = mp.get_key();
  }
  BucketShard bs(this);

  int ret = bs.init(bucket, obj, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  return bi_put(bs, entry, y);
}

// 按过滤对象名定位分片，列出该分片上的原始索引记录。
int RGWRados::bi_list(const DoutPrefixProvider *dpp, rgw_bucket& bucket,
		      const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated,
		      bool reshardlog, optional_yield y)
{
  rgw_obj obj(bucket, obj_name_filter);
  BucketShard bs(this);
  int ret = bs.init(bucket, obj, nullptr /* no RGWBucketInfo */, dpp, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  auto& ref = bs.bucket_obj;
  ret = cls_rgw_bi_list(ref.ioctx, ref.obj.oid, obj_name_filter, marker, max, entries, is_truncated, reshardlog);
  // 找不到分片时清除截断标志，但仍向上传递缺失错误。
  if (ret == -ENOENT) {
    *is_truncated = false;
  }
  if (ret < 0)
    return ret;

  return 0;
}

// 已知分片时直接使用分片游标读取原始记录。
int RGWRados::bi_list(BucketShard& bs, const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog, optional_yield y)
{
  auto& ref = bs.bucket_obj;
  int ret = cls_rgw_bi_list(ref.ioctx, ref.obj.oid, obj_name_filter, marker, max, entries, is_truncated, reshardlog);
  if (ret < 0)
    return ret;

  return 0;
}

// 按指定分片号打开布局后复用分片列举入口。
int RGWRados::bi_list(const DoutPrefixProvider *dpp,
		      const RGWBucketInfo& bucket_info, int shard_id, const string& obj_name_filter, const string& marker, uint32_t max,
		      list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog, optional_yield y)
{
  BucketShard bs(this);
  int ret = bs.init(dpp, bucket_info,
		    bucket_info.layout.current_index,
		    shard_id, y);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.init() returned ret=" << ret << dendl;
    return ret;
  }

  return bi_list(bs, obj_name_filter, marker, max, entries, is_truncated, reshardlog, y);
}

// 删除整个分片对象，已经不存在时按清理完成处理。
int RGWRados::bi_remove(const DoutPrefixProvider *dpp, BucketShard& bs)
{
  auto& ref = bs.bucket_obj;
  int ret = ref.ioctx.remove(ref.obj.oid);
  if (ret == -ENOENT) {
    ret = 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "bs.index_ctx.remove(" << bs.bucket_obj << ") returned ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 在预先打开的回收池上下文中执行队列写操作。
int RGWRados::gc_operate(const DoutPrefixProvider *dpp, string& oid, librados::ObjectWriteOperation&& op, optional_yield y)
{
  return rgw_rados_operate(dpp, gc_pool_ctx, oid, std::move(op), y);
}

// 将回收请求交给异步接口，完成句柄由调用者提供。
int RGWRados::gc_aio_operate(const string& oid, librados::AioCompletion *c,
                             librados::ObjectWriteOperation *op)
{
  return gc_pool_ctx.aio_operate(oid, c, op);
}

// 回收队列读取将结果写入调用者的缓冲区。
int RGWRados::gc_operate(const DoutPrefixProvider *dpp, string& oid, librados::ObjectReadOperation&& op, bufferlist *pbl, optional_yield y)
{
  return rgw_rados_operate(dpp, gc_pool_ctx, oid, std::move(op), pbl, y);
}

// 通过分片号和分片内标记分页取得回收链。
int RGWRados::list_gc_objs(int& index, string& marker, uint32_t max, bool expired_only, std::list<cls_rgw_gc_obj_info>& result, bool& truncated, bool& processing_queue, std::optional<int> shard_id)
{
  return gc->list(index, marker, max, expired_only, result, truncated, processing_queue, shard_id);
}

// 按过期限制和可选分片范围驱动垃圾回收。
int RGWRados::process_gc(bool expired_only, optional_yield y, std::optional<int> shard_id)
{
  return gc->process(expired_only, y, shard_id);
}

// 用独立生命周期工作对象执行一轮可选的指定桶处理。
int RGWRados::process_lc(const std::unique_ptr<rgw::sal::Bucket>& optional_bucket)
{
  RGWLC lc;
  lc.initialize(cct, this->driver);
  RGWLC::LCWorker worker(&lc, cct, &lc, 0);
  auto ret = lc.process(&worker, optional_bucket, true /* once */);
  // 单轮处理结束后设置停止标志，返回本轮结果。
  lc.stop_processor(); // sets down_flag, but returns immediately
  return ret;
}

// 从起始时间到当前时间检查各个过期提示分片。
bool RGWRados::process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y)
{
  return obj_expirer->inspect_all_shards(dpp, utime_t(), ceph_clock_now(), y);
}

// 将索引分片存在性、重分片保护和待定项登记放入同一笔写。
int RGWRados::cls_obj_prepare_op(const DoutPrefixProvider *dpp, BucketShard& bs, RGWModifyOp op, string& tag,
                                 rgw_obj& obj, optional_yield y)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket-shard=" << bs << " obj=" << obj << " tag=" << tag << " op=" << op << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  ObjectWriteOperation o;
  // 不允许准备操作重新创建已经被替换的旧索引分片。
  o.assert_exists(); // bucket index shard must exist

  cls_rgw_obj_key key(obj.key.get_index_key_name(), obj.key.instance);
  // 执行时分片若已被封锁则返回忙，外层可刷新布局重试。
  cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
  // 以索引键、操作类型和标签登记待定项，尚未提交目录最终状态。
  cls_rgw_bucket_prepare_op(o, op, tag, key, obj.key.get_loc());
  // 等待准备操作返回后才能继续写对象头。
  int ret = bs.bucket_obj.operate(dpp, std::move(o), y);
  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << ": ret=" << ret << dendl_bitx;
  return ret;
}

// bilog batch factory
// 按桶实例和日志代次复用 FIFO 访问对象，每次返回独立更新批次。
RGWBILogUpdateBatch RGWRados::get_or_create_fifo_bilog_batch(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info)
{
  ceph_assert(!bucket_info.layout.logs.empty());
  // 选择当前日志代次，避免切换布局后误用旧队列。
  const auto& log_layout = bucket_info.layout.logs.back();
  ceph_assert(log_layout.layout.type == rgw::BucketLogType::FIFO);

  auto neo = svc.bilog_rados->get_rados_neo();
  const auto key = std::make_pair(bucket_info.bucket.bucket_id, log_layout.gen);

  // cached path
  {
    // 读锁内查共享缓存，命中时复制共享引用即可释放锁。
    std::shared_lock rl(fifo_bilog_cache_lock_);
    if (auto it = fifo_bilog_cache_.find(key); it != fifo_bilog_cache_.end()) {
      return RGWBILogUpdateBatch(dpp, neo, it->second);
    }
  }

  librados::IoCtx log_ioctx;
  // 未命中时在锁外打开日志池，避免阻塞其他请求查表。
  int r = rgw_init_ioctx(dpp, get_rados_handle(),
                         svc.zone->get_zone_params().log_pool,
                         log_ioctx, true, false);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__
                      << ": failed to open log pool: " << cpp_strerror(r) << dendl;
    // 开池失败返回没有队列的批次，不能把它当作已成功写日志。
    return RGWBILogUpdateBatch(dpp, neo, nullptr);
  }

  neorados::IOContext neo_loc(log_ioctx.get_id());
  const auto& fifo_layout = log_layout.layout.fifo;
  // 用该代次配置的日志分片数构造待发布的队列实例。
  auto fifo = std::make_shared<RGWBILogFIFO>(
      neo, neo_loc,
      bucket_info.bucket.bucket_id,
      log_layout.gen,
      fifo_layout.num_shards);

  {
    // 取得写锁后再尝试插入，锁外初始化期间可能已有其他线程抢先发布。
    std::unique_lock wl(fifo_bilog_cache_lock_);
    auto [it, inserted] = fifo_bilog_cache_.emplace(key, fifo);
    if (!inserted) { // check for racing insertion
      // 竞争失败时复用缓存中的胜出实例。
      fifo = it->second;
    }
  }

  return RGWBILogUpdateBatch(dpp, neo, std::move(fifo));
}

// 添加、删除和取消共用这一提交流程，索引执行结果稍后由回调接收。
template <class CLSRGWBucketModifyOpT>
int RGWRados::cls_obj_complete_op(const DoutPrefixProvider* dpp,
                                  const RGWBucketInfo& bucket_info,
                                  BucketShard& bs, const rgw_obj& obj, string& tag,
                                  int64_t pool, uint64_t epoch,
                                  rgw_bucket_dir_entry& ent, RGWObjCategory category,
                                  list<rgw_obj_index_key>* remove_objs, uint16_t bilog_flags,
                                  optional_yield y, rgw_zone_set* _zones_trace, bool log_op)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx_c(bitx, cct, 10) << "ENTERING " << __func__ << ": bucket-shard=" << bs <<
    " obj=" << obj << " tag=" << tag <<
    ", remove_objs=" << (remove_objs ? *remove_objs : std::list<rgw_obj_index_key>()) <<
    ", log_op=" << log_op << dendl_bitx;
  ldout_bitx_c(bitx, cct, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  // 复制目录摘要并设置此次操作的类别，不修改调用者的原始摘要。
  rgw_bucket_dir_entry_meta dir_meta;
  dir_meta = ent.meta;
  dir_meta.category = category;

  rgw_zone_set zones_trace;
  // 继承传入的跨区轨迹后补上当前区域和桶。
  if (_zones_trace) {
    zones_trace = *_zones_trace;
  }
  zones_trace.insert(svc.zone->get_zone().id, bs.bucket.get_key());

  // 同池非零写版本不大于目录现值时，对象类会按取消处理，防止乱序回退。
  rgw_bucket_entry_ver ver;
  ver.pool = pool;
  ver.epoch = epoch;
  cls_rgw_obj_key key(ent.key.name, ent.key.instance);

  // 按桶日志布局选择对象类操作和日志处理方式。
  return with_bilog<CLSRGWBucketModifyOpT>(
    dpp,
    [&](auto& op_issuer, auto& bilog_handler) {
      // Record the bilog entry (into FIFO, or NOP for InIndex) before the CLS op.
      // FIFO 仅在请求记日志、本区需同步且桶启用数据同步时先写日志，其余情况此处为空操作。
      rgw_bucket_dir_entry bilog_ent = ent;
      bilog_ent.ver = ver;
      // 日志记录包含操作类型、同一版本的目录项和经过的区域。
      bilog_handler.add_maybe_flush(
        op_issuer.op, bilog_ent, zones_trace);
      // 日志刷新失败时直接返回，此次索引完成操作还没有提交。
      int flush_r = bilog_handler.flush(y);
      if (flush_r < 0) {
        ldout_bitx_c(bitx, cct, 0) << "ERROR: " << __func__
            << ": failed to flush bilog entry: " << cpp_strerror(flush_r) << dendl_bitx;
        return flush_r;
      }

      ObjectWriteOperation o;
      // 要求目标分片仍然存在，并在同一笔操作中检查重分片状态。
      o.assert_exists(); // bucket index shard must exist
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      // op_issuer.log_op is true for InIndex (writes in-index bilog),
      // false for FIFO (suppressed — FIFO batch handles it above).
      // 组装具体的增加、删除或取消操作，包含需要一并移除的键。
      op_issuer.complete_op(o, ver, dir_meta, remove_objs, obj.key.get_loc());

      complete_op_data *arg;
      // 提交前复制重试所需的参数并登记回调，避免请求栈退出后失效。
      index_completion_manager->create_completion(
        obj, op_issuer.op, tag, ver, key, dir_meta, remove_objs,
        op_issuer.log_op, bilog_flags, &zones_trace, &arg);
      // 先单独保存句柄，提交期间回调就可能释放参数对象。
      librados::AioCompletion *completion = arg->rados_completion;
      // 返回零只确认异步提交被接受，不能据此判断目录变更是否已经完成。
      int ret = bs.bucket_obj.aio_operate(arg->rados_completion, &o);
      // 归还提交方引用，不等待回调，也不能再解引用请求副本。
      completion->release(); /* can't reference arg here, as it might have already been released */

      ldout_bitx_c(bitx, cct, 10) << "EXITING " << __func__ << ": ret=" << ret << dendl_bitx;
      // 同步提交失败直接返回，此处没有从在途集合摘除请求。
      return ret;
    },
    bucket_info,
    log_op,
    key, tag, &zones_trace, bilog_flags);
}

// explicit instantiations for the three complete-op types
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_DEL>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool);
template int RGWRados::cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL>>(
    const DoutPrefixProvider*, const RGWBucketInfo&,
    BucketShard&, const rgw_obj&, string&, int64_t, uint64_t,
    rgw_bucket_dir_entry&, RGWObjCategory, list<rgw_obj_index_key>*,
    uint16_t, optional_yield, rgw_zone_set*, bool);

// 添加操作携带完整目录摘要和对象类别。
int RGWRados::cls_obj_complete_add(const DoutPrefixProvider* dpp,
                                   const RGWBucketInfo& bucket_info,
                                   BucketShard& bs, const rgw_obj& obj, string& tag,
                                   int64_t pool, uint64_t epoch,
                                   rgw_bucket_dir_entry& ent, RGWObjCategory category,
                                   list<rgw_obj_index_key>* remove_objs, uint16_t bilog_flags,
                                   optional_yield y, rgw_zone_set* zones_trace, bool log_op)
{
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD>>(
    dpp, bucket_info, bs, obj, tag, pool, epoch,
    ent, category, remove_objs, bilog_flags, y, zones_trace, log_op);
}

// 删除操作保留被删对象的时间和键，供索引与日志使用。
int RGWRados::cls_obj_complete_del(const DoutPrefixProvider* dpp,
                                   const RGWBucketInfo& bucket_info,
                                   BucketShard& bs, string& tag,
                                   int64_t pool, uint64_t epoch,
                                   rgw_obj& obj,
                                   real_time& removed_mtime,
                                   list<rgw_obj_index_key>* remove_objs,
                                   uint16_t bilog_flags, optional_yield y,
                                   rgw_zone_set* zones_trace,
                                   bool log_op)
{
  rgw_bucket_dir_entry ent;
  ent.meta.mtime = removed_mtime;
  obj.key.get_index_key(&ent.key);
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_DEL>>(
    dpp, bucket_info, bs, obj, tag, pool, epoch,
    ent, RGWObjCategory::None, remove_objs, bilog_flags, y, zones_trace, log_op);
}

// 取消通过原准备标签匹配待定项，不附带一次新的实体写版本。
int RGWRados::cls_obj_complete_cancel(const DoutPrefixProvider* dpp,
                                      const RGWBucketInfo& bucket_info,
                                      BucketShard& bs, string& tag, rgw_obj& obj,
                                      list<rgw_obj_index_key>* remove_objs,
                                      uint16_t bilog_flags, optional_yield y,
                                      rgw_zone_set* zones_trace, bool log_op)
{
  rgw_bucket_dir_entry ent;
  obj.key.get_index_key(&ent.key);
  return cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_CANCEL>>(
    dpp, bucket_info, bs, obj, tag,
    -1 /* pool id */, 0, ent,
    RGWObjCategory::None, remove_objs, bilog_flags, y, zones_trace, log_op);
}


// returns 0 if there is an error in calculation
// 估算有序归并时每个分片需要预取的候选数。
uint32_t RGWRados::calc_ordered_bucket_list_per_shard(uint32_t num_entries,
						      uint32_t num_shards)
{
  // 零分片无法计算平均值，返回零让上层报告布局异常。
  if (num_shards == 0) {
    // we'll get a floating point exception since we divide by
    // num_shards
    return 0;
  }

  // We want to minimize the chances that when num_shards >>
  // num_entries that we return much fewer than num_entries to the
  // client. Given all the overhead of making a cls call to the osd,
  // returning a few entries is not much more work than returning one
  // entry. This minimum might be better tuned based on future
  // experiments where num_shards >> num_entries. (Note: ">>" should
  // be interpreted as "much greater than".)
  constexpr uint32_t min_read = 8;

  // The following is based on _"Balls into Bins" -- A Simple and
  // Tight Analysis_ by Raab and Steger. We add 1 as a way to handle
  // cases when num_shards >> num_entries (it almost serves as a
  // ceiling calculation). We also assume alpha is 1.0 and extract it
  // from the calculation. Future work could involve memoizing some of
  // the transcendental functions to minimize repeatedly re-calling
  // them with the same parameters, which we expect to be the case the
  // majority of the time.
  // 在均分数量上留出分布不均的余量，并设置最小预读数。
  uint32_t calc_read =
    1 +
    static_cast<uint32_t>((num_entries / num_shards) +
			  sqrt((2 * num_entries) *
			       log(num_shards) / num_shards));

  return std::max(min_read, calc_read);
}


// 将目录项转换为可继续列举的外部游标。
rgw_obj_index_key rgw_list_resume_marker(const rgw_bucket_dir_entry& dirent,
                                         bool list_versions)
{
  rgw_obj_index_key marker = dirent.key;
  // 列版本时显式标出空版本，避免续列将其误认为未指定实例。
  if (list_versions && marker.instance.empty() &&
      (dirent.flags & rgw_bucket_dir_entry::FLAG_VER)) {
    // name the null version explicitly so CLS resumes after it, not before its versions.
    marker.instance = "null";
  }
  return marker;
}


// 并行获取各分片的有序候选，再按全局键顺序归并并核对待定项。
int RGWRados::cls_bucket_list_ordered(const DoutPrefixProvider *dpp,
                                      RGWBucketInfo& bucket_info,
                                      const rgw::bucket_index_layout_generation& idx_layout,
                                      const int shard_id,
				      const rgw_obj_index_key& start_after,
				      const std::string& prefix,
				      const std::string& delimiter,
				      const uint32_t num_entries,
				      const bool list_versions,
				      const uint16_t expansion_factor,
				      ent_map_t& m,
				      bool* is_truncated,
				      bool* cls_filtered,
				      rgw_obj_index_key* last_entry,
                                      optional_yield y,
				      RGWBucketListNameFilter force_check_filter)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;

  /* expansion_factor allows the number of entries to read to grow
   * exponentially; this is used when earlier reads are producing too
   * few results, perhaps due to filtering or to a series of
   * namespaced entries */

  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": " << bucket_info.bucket <<
    " start_after=\"" << start_after.to_string() <<
    "\", prefix=\"" << prefix <<
    ", delimiter=\"" << delimiter <<
    "\", shard_id=" << shard_id <<
    "\", num_entries=" << num_entries <<
    ", shard_id=" << shard_id <<
    ", list_versions=" << list_versions <<
    ", expansion_factor=" << expansion_factor <<
    ", force_check_filter is " <<
    (force_check_filter ? "set" : "unset") << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  m.clear();

  librados::IoCtx index_pool;
  // key   - oid (for different shards if there is any)
  // value - list result for the corresponding oid (shard), it is filled by
  //         the AIO callback
  std::map<int, std::string> shard_oids;
  // 按指定布局和可选分片号取得本次参与归并的物理索引对象。
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout,
					  &index_pool, &shard_oids,
					  nullptr);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      ": open_bucket_index for " << bucket_info.bucket << " failed" << dendl;
    return r;
  }

  const uint32_t shard_count = shard_oids.size();
  // 没有可读分片时不能把异常布局解释为空桶。
  if (shard_count == 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": the bucket index shard count appears to be 0, "
      "which is an illegal value" << dendl;
    return -ERR_INVALID_BUCKET_STATE;
  }

  uint32_t num_entries_per_shard;
  // 首轮按估算值预取，重试时放大每个分片的读取预算。
  if (expansion_factor == 0) {
    num_entries_per_shard =
      calc_ordered_bucket_list_per_shard(num_entries, shard_count);
  } else if (expansion_factor <= 11) {
    // we'll max out the exponential multiplication factor at 1024 (2<<10)
    // 放大后的单分片读取量仍不超过请求总量。
    num_entries_per_shard =
      std::min(num_entries,
	       (uint32_t(1 << (expansion_factor - 1)) *
		calc_ordered_bucket_list_per_shard(num_entries, shard_count)));
  } else {
    // 多轮后直接按整页读取，避免继续扩大移位量。
    num_entries_per_shard = num_entries;
  }

  if (num_entries_per_shard == 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": unable to calculate the number of entries to read from each "
      "bucket index shard" << dendl;
    return -ERR_INVALID_BUCKET_STATE;
  }

  ldpp_dout(dpp, 10) << __func__ <<
    ": request from each of " << shard_count <<
    " shard(s) for " << num_entries_per_shard << " entries to get " <<
    num_entries << " total entries" << dendl;

  auto& ioctx = index_pool;

  // XXX: check_disk_state() relies on ioctx.get_last_version() but that
  // returns 0 because CLSRGWIssueBucketList doesn't make any synchonous calls
  rgw_bucket_entry_ver index_ver;
  index_ver.pool = ioctx.get_id();

  std::map<int, rgw_cls_list_ret> shard_list_results;
  cls_rgw_obj_key start_after_key(start_after.name, start_after.instance);
  // 各分片使用相同排他起点和过滤条件，返回结果暂时各自有序。
  r = svc.bi_rados->list_objects(dpp, y, ioctx, shard_oids, start_after_key,
                                 prefix, delimiter, num_entries_per_shard,
                                 list_versions, shard_list_results);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      ": CLSRGWIssueBucketList for " << bucket_info.bucket <<
      " failed" << dendl;
    return r;
  }

  // to manage the iterators through each shard's list results
  // 跟踪一个分片在本轮归并中的位置及后续分页状态。
  struct ShardTracker {
    // 实际桶分片号，区别于跟踪器在向量中的位置。
    const size_t shard_idx;
    // 引用本次分片响应，游标的有效期依赖其存活。
    rgw_cls_list_ret& result;
    // 收集修正建议时按该物理对象名归组。
    const std::string& oid_name;
    // 当前尚未被归并消费的最小键位置。
    RGWRados::ent_map_t::iterator cursor;
    // 到达本页末尾仍需查看分片是否截断。
    RGWRados::ent_map_t::iterator end;

    // manages an iterator through a shard and provides other
    // accessors
    // 初始游标覆盖该分片本页的完整有序范围。
    ShardTracker(size_t _shard_idx,
		 rgw_cls_list_ret& _result,
		 const std::string& _oid_name):
      shard_idx(_shard_idx),
      result(_result),
      oid_name(_oid_name),
      cursor(_result.dir.m.begin()),
      end(_result.dir.m.end())
    {}

    // 候选排序使用分片返回的完整索引排序键。
    inline const std::string& entry_name() const {
      return cursor->first;
    }
    // 返回可修改的当前目录项，供磁盘核对和移入结果。
    rgw_bucket_dir_entry& dir_entry() const {
      return cursor->second;
    }
    // 指示存储端在当前分片是否还有未返回的键。
    inline bool is_truncated() const {
      return result.is_truncated;
    }
    // 消费当前候选后移动到本分片下一个键。
    inline ShardTracker& advance() {
      ++cursor;
      // return a self-reference to allow for chaining of calls, such
      // as x.advance().at_end()
      return *this;
    }
    // 只判断本页游标是否耗尽。
    inline bool at_end() const {
      return cursor == end;
    }
  }; // ShardTracker

  // add the next unique candidate, or return false if we reach the end
  // 每个非空分片只把当前最小键加入候选集合。
  auto next_candidate = [] (CephContext *cct, ShardTracker& t,
                            std::multimap<std::string, size_t>& candidates,
                            size_t tracker_idx) {
    if (!t.at_end()) {
      candidates.emplace(t.entry_name(), tracker_idx);
    }
    return;
  };

  // one tracker per shard requested (may not be all shards)
  std::vector<ShardTracker> results_trackers;
  results_trackers.reserve(shard_list_results.size());
  // 为各分片建立游标，并分别归并截断和过滤状态。
  for (auto& r : shard_list_results) {
    results_trackers.emplace_back(r.first, r.second, shard_oids[r.first]);

    // if any *one* shard's result is truncated, the entire result is
    // truncated
    *is_truncated = *is_truncated || r.second.is_truncated;

    // unless *all* are shards are cls_filtered, the entire result is
    // not filtered
    // 所有分片都做过过滤才可省去网关的兼容处理。
    *cls_filtered = *cls_filtered && r.second.cls_filtered;
  }

  // create a map to track the next candidate entry from ShardTracker
  // (key=candidate, value=index into results_trackers); as we consume
  // entries from shards, we replace them with the next entries in the
  // shards until we run out
  // 允许不同分片产生同名公共前缀，稍后成组推进。
  std::multimap<std::string, size_t> candidates;
  size_t tracker_idx = 0;
  std::vector<size_t> vidx;
  vidx.reserve(shard_list_results.size());
  for (auto& t : results_trackers) {
    // it's important that the values in the map refer to the index
    // into the results_trackers vector, which may not be the same
    // as the shard number (i.e., when not all shards are requested)
    // 首轮把每个分片的首项放入全局候选集合。
    next_candidate(cct, t, candidates, tracker_idx);
    ++tracker_idx;
  }

  rgw_bucket_dir_entry*
    last_entry_visited = nullptr; // to set last_entry (marker)
  // 按索引对象收集修正建议，结束后逐分片异步发送。
  std::map<std::string, bufferlist> updates;
  uint32_t count = 0;
  // 每轮选择当前全局最小键，直到页满或无法继续确定顺序。
  while (count < num_entries && !candidates.empty()) {
    r = 0;
    // select the next entry in lexical order (first key in map);
    // again tracker_idx is not necessarily shard number, but is index
    // into results_trackers vector
    tracker_idx = candidates.begin()->second;
    auto& tracker = results_trackers.at(tracker_idx);

    const std::string& name = tracker.entry_name();
    rgw_bucket_dir_entry& dirent = tracker.dir_entry();

    ldpp_dout(dpp, 20) << __func__ << ": currently processing " <<
      dirent.key << " from shard " << tracker.shard_idx << dendl;

    // 允许调用者对特定键要求强制核对，即使当前没有待定事务。
    const bool force_check =
      force_check_filter && force_check_filter(dirent.key.name);

    // 目录标为不存在的普通项仍可能已有实体头，待定项和强制检查项也要核对。
    if ((!dirent.exists &&
	 !dirent.is_delete_marker() &&
	 !dirent.is_common_prefix()) ||
        !dirent.pending_map.empty() ||
        force_check) {
      /* there are uncommitted ops. We need to check the current
       * state, and if the tags are old we need to do clean-up as
       * well. */
      ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
	" calling check_disk_state bucket=" << bucket_info.bucket <<
	" entry=" << dirent.key << dendl_bitx;
      // 同一目录项兼作输入输出，返回缺失表示本次应跳过该项。
      r = check_disk_state(dpp, bucket_info, index_ver, dirent, dirent,
			   updates[tracker.oid_name], y);
      // 其他读错误会中断列举，不能按对象已删除处理。
      if (r < 0 && r != -ENOENT) {
	ldpp_dout(dpp, 0) << __func__ <<
	  ": check_disk_state for \"" << dirent.key <<
	  "\" failed with r=" << r << dendl;
	return r;
      }
    } else {
      r = 0;
    }

    const cls_rgw_obj_key dirent_key = dirent.key;

    // at this point either r >= 0 or r == -ENOENT
    if (r >= 0) { // i.e., if r != -ENOENT
      ldpp_dout(dpp, 10) << __func__ << ": got " <<
	dirent_key << dendl;

      // 以排序键去重，替换已有条目时不增加页内计数。
      auto [it, inserted] = m.insert_or_assign(name, std::move(dirent));
      last_entry_visited = &it->second;
      if (inserted) {
	++count;
      } else {
	ldpp_dout(dpp, 0) << "WARNING: " << __func__ <<
	  " reassigned map value at \"" << name <<
	  "\", which should not happen" << dendl;
      }
    } else {
      ldpp_dout(dpp, 10) << __func__ << ": skipping " <<
	dirent.key.name << "[" << dirent.key.instance << "]" << dendl;
      // 磁盘已缺失的项也要推进内部游标，避免反复检查。
      last_entry_visited = &tracker.dir_entry();
    }

    // refresh the candidates map
    vidx.clear();
    bool need_to_stop = false;
    // 收集所有同名候选后一起移出，再推进它们各自的分片。
    auto range = candidates.equal_range(name);
    for (auto i = range.first; i != range.second; ++i) {
      vidx.push_back(i->second);
    } 
    candidates.erase(range.first, range.second);
    for (auto idx : vidx) {
      auto& tracker_match = results_trackers.at(idx);
      tracker_match.advance();
      next_candidate(cct, tracker_match, candidates, idx);
      // 分片本页耗尽但仍有后续时，尚不知道下一键能否排在其他候选之前。
      if (tracker_match.at_end() && tracker_match.is_truncated()) {
        need_to_stop = true;
        break;
      }
    }
    // 立即停止本轮归并，由上层用新游标继续取得有序结果。
    if (need_to_stop) {
      // once we exhaust one shard that is truncated, we need to stop,
      // as we cannot be certain that one of the next entries needs to
      // come from that shard; S3 and swift protocols allow returning
      // fewer than what was requested
      ldpp_dout(dpp, 10) << __func__ <<
	": stopped accumulating results at count=" << count <<
	", dirent=\"" << dirent_key <<
	"\", because its shard is truncated and exhausted" << dendl;
      break;
    }
  } // while we haven't provided requested # of result entries

  // suggest updates if there are any
  // 每个分片只为非空建议集创建修正请求。
  for (auto& miter : updates) {
    if (miter.second.length()) {
      ObjectWriteOperation o;
      o.assert_exists();
      // 重分片期间拒绝对旧分片应用建议。
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      // 对象类忽略落后于磁盘索引版本的建议，仍有未过期待定项时也不会应用。
      cls_rgw_suggest_changes(o, miter.second);
      // we don't care if we lose suggested updates, send them off blindly
      AioCompletion *c =
	librados::Rados::aio_create_completion(nullptr, nullptr);

      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
	": doing dir_suggest on " << miter.first << dendl_bitx;
      // 提交建议后立即释放句柄，列举不等待修正结果。
      ioctx.aio_operate(miter.first, c, &o);
      // 立即释放的是提交方的句柄引用，底层操作仍可能在途。
      c->release();
    }
  } // updates loop

  // determine truncation by checking if all the returned entries are
  // consumed or not
  // 重新按实际消费进度判断截断，本页剩余或分片还有下一页都算未尽。
  *is_truncated = false;
  for (const auto& t : results_trackers) {
    if (!t.at_end() || t.is_truncated()) {
      *is_truncated = true;
      break;
    }
  }

  ldpp_dout(dpp, 20) << __func__ <<
    ": returning, count=" << count << ", is_truncated=" << *is_truncated <<
    dendl;

  if (*is_truncated && count < num_entries) {
    ldpp_dout(dpp, 10) << __func__ <<
      ": requested " << num_entries << " entries but returning " <<
      count << ", which is truncated" << dendl;
  }

  // 续读位置取最后访问项，可能包含被磁盘核对过滤掉的键。
  if (last_entry_visited != nullptr && last_entry) {
    *last_entry = rgw_list_resume_marker(*last_entry_visited, list_versions);
    ldpp_dout(dpp, 20) << __func__ <<
      ": returning, last_entry=" << *last_entry << dendl;
  } else {
    ldpp_dout(dpp, 20) << __func__ <<
      ": returning, last_entry NOT SET" << dendl;
  }

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::cls_bucket_list_ordered


// A helper function to retrieve the hash source from an incomplete
// multipart entry by removing everything from the second to last
// period on.
// 从分段上传内部名字右侧剥去两段后缀，恢复原索引哈希来源。
static int parse_index_hash_source(const std::string& oid_wo_ns, std::string *index_hash_source) {
  std::size_t found = oid_wo_ns.rfind('.');
  if (found == std::string::npos || found < 1) {
    return -EINVAL;
  }
  // 第二次从右查找保留原对象名中可能存在的句点。
  found = oid_wo_ns.rfind('.', found - 1);
  if (found == std::string::npos || found < 1) {
    return -EINVAL;
  }
  *index_hash_source = oid_wo_ns.substr(0, found);
  return 0;
}


// 无序列举逐分片推进，通过起始键的哈希恢复上次所在分片。
int RGWRados::cls_bucket_list_unordered(const DoutPrefixProvider *dpp,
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
					RGWBucketListNameFilter force_check_filter) {
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;

  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": " << bucket_info.bucket <<
    " start_after=\"" << start_after <<
    "\", prefix=\"" << prefix <<
    "\", shard_id=" << shard_id <<
    "\", num_entries=" << num_entries <<
    ", list_versions=" << list_versions <<
    (force_check_filter ? "set" : "unset") << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  ent_list.clear();

  *is_truncated = false;
  librados::IoCtx index_pool;

  std::map<int, std::string> oids;
  // 先取得指定布局的分片对象表，后续按分片编号访问。
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout, &index_pool, &oids, nullptr);
  if (r < 0) {
    return r;
  }

  auto& ioctx = index_pool;

  const uint32_t num_shards = oids.size();

  rgw_obj_index_key marker = start_after;
  uint32_t current_shard;
  // 指定分片时只读该分片，未提供游标则从首分片开始。
  if (shard_id >= 0) {
    current_shard = shard_id;
  } else if (start_after.empty()) {
    current_shard = 0u;
  } else {
    // at this point we have a marker (start_after) that has something
    // in it, so we need to get to the bucket shard index, so we can
    // start reading from there


    // now convert the key (oid) to an rgw_obj_key since that will
    // separate out the namespace, name, and instance
    rgw_obj_key obj_key;
    // 先将索引名还原为逻辑名字，非法游标不能用于计算分片。
    bool parsed = rgw_obj_key::parse_raw_oid(start_after.name, &obj_key);
    if (!parsed) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	" received an invalid start marker: \"" << start_after << "\"" <<
	dendl;
      return -EINVAL;
    } else if (obj_key.name.empty()) {
      // if the name is empty that means the object name came in with
      // a namespace only, and therefore we need to start our scan at
      // the first bucket index shard
      current_shard = 0u;
    } else {
      // so now we have the key used to compute the bucket index shard
      // and can extract the specific shard from it
      // 分段元数据与原对象共用哈希来源，需要去掉内部后缀。
      if (obj_key.ns == RGW_OBJ_NS_MULTIPART) {
        // Use obj_key.ns == RGW_OBJ_NS_MULTIPART instead of
        // the implementation relying on MultipartMetaFilter
        // because MultipartMetaFilter only checks .meta suffix, which may
        // exclude data multiparts but include some regular objects with .meta suffix
        // by mistake.
        string index_hash_source;
        r = parse_index_hash_source(obj_key.name, &index_hash_source);
        if (r < 0) {
	  ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	    " parse_index_hash_source unable to parse \"" << obj_key.name <<
	    "\", r=" << r << dendl;
          return r;
        }
        current_shard = svc.bi_rados->bucket_shard_index(index_hash_source, num_shards);
      } else {
        // 普通对象直接按逻辑名定位续读分片。
        current_shard = svc.bi_rados->bucket_shard_index(obj_key.name, num_shards);
      }
    }
  }

  rgw_bucket_entry_ver index_ver;
  index_ver.pool = ioctx.get_id();

  uint32_t count = 0u;
  std::map<std::string, bufferlist> updates;
  rgw_obj_index_key last_added_entry;

  // 允许页满后再检查一个候选，以确认是否需要续列。
  while (count <= num_entries &&
	 ((shard_id >= 0 && current_shard == uint32_t(shard_id)) ||
	  current_shard < num_shards)) {
    const std::string& oid = oids[current_shard];
    rgw_cls_list_ret result;

    librados::ObjectReadOperation op;
    const std::string empty_delimiter;

    // Keep the previous marker to detect real progress
    // 保存本轮起点，用来检测对象类要求重试却没有前进的情况。
    const auto prev_marker = marker;

    // 无序扫描不折叠公共前缀，逐页请求当前分片。
    cls_rgw_bucket_list_op(op, marker, prefix, empty_delimiter,
			   num_entries,
                           list_versions, &result);
    r = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y, 0, nullptr, &index_ver.epoch);
    // 本轮没有可见项但底层已扫描了一段，采用返回的新游标再试。
    if (r == RGWBIAdvanceAndRetryError) {
      // CLS could not return any visible entries in this round,
      // but it advanced the marker; retry with the new marker.

      // Copy marker from cls type into rgw index key (avoid type-mismatch assignment)
      marker.name = result.marker.name;
      marker.instance = result.marker.instance;

      // AdvanceAndRetry expected the marker to advance; no progress observed. Return -EIO.
      // 游标不变就返回读错误，防止空页无限循环。
      if (prev_marker == marker) {
        ldpp_dout(dpp, 0)
          << "ERROR: " << __func__
          << ": RGW_UNORDERED_LIST_NO_MARKER_PROGRESS_ON_ADVANCE_AND_RETRY"
          << " oid=" << oid
          << " prev_marker=" << prev_marker
          << " marker=" << marker
          << dendl;
        return -EIO;
      }

      ldpp_dout(dpp, 10)
        << __func__
        << ": RGWBIAdvanceAndRetryError"
        << " on oid=" << oid
        << "; prev_marker=" << prev_marker
        << " -> marker=" << marker
        << "; advancing marker and retrying"
        << dendl;
      continue;
    }
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": error in rgw_rados_operate (bucket list op), r=" << r << dendl;
      return r;
    }

    for (auto& entry : result.dir.m) {
      rgw_bucket_dir_entry& dirent = entry.second;

      bool force_check = force_check_filter &&
	force_check_filter(dirent.key.name);
      // 缺失的普通目录项和待定项仍要核对头对象，删除标记可没有实体。
      if ((!dirent.exists && !dirent.is_delete_marker()) ||
	  !dirent.pending_map.empty() ||
	  force_check) {
	/* there are uncommitted ops. We need to check the current state,
	 * and if the tags are old we need to do cleanup as well. */
	ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
	  ": calling check_disk_state bucket=" << bucket_info.bucket <<
	  " entry=" << dirent.key << dendl_bitx;
	// 按当前分片积累修正建议，实际读取失败则停止遍历。
	r = check_disk_state(dpp, bucket_info, index_ver, dirent, dirent, updates[oid], y);
	if (r < 0 && r != -ENOENT) {
	  ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	    ": error in check_disk_state, r=" << r << dendl;
	  return r;
	}
      } else {
        r = 0;
      }

      // at this point either r >= 0 or r == -ENOENT
      if (r >= 0) { // i.e., if r != -ENOENT
	ldpp_dout(dpp, 10) << __func__ << ": got " <<
	  dirent.key << dendl;

	if (count < num_entries) {
	  // 同时更新内部游标和最后输出位置，移动目录项前保存键。
	  marker = last_added_entry = rgw_list_resume_marker(dirent, list_versions);
	  ent_list.emplace_back(std::move(dirent));
	  ++count;
	} else {
	  // 已满页又遇到合格项时先发送积累的修正建议再返回。
	  *is_truncated = true;
	  ldpp_dout(dpp, 10) << "INFO: " << __func__ <<
	    ": reached max entries (" << num_entries << ") to return at \"" <<
	    dirent.key << "\"" << dendl;
	  goto check_updates;
	}
      } else { // r == -ENOENT
	// in the case of -ENOENT, make sure we're advancing marker
	// for possible next call to CLSRGWIssueBucketList
	// 对已消失项只推进扫描位置，不改变最后输出键。
	marker = rgw_list_resume_marker(dirent, list_versions);
      }
    } // entry for loop

    // 本分片读完才切到下一分片，不能把上一分片的键作为其起点。
    if (!result.is_truncated) {
      // if we reached the end of the shard read next shard
      ++current_shard;
      marker = rgw_obj_index_key();
    }
  } // shard loop

check_updates:

  // suggest updates if there is any
  std::map<std::string, bufferlist>::iterator miter = updates.begin();
  // 逐分片提交修正，重分片保护与有序路径相同。
  for (; miter != updates.end(); ++miter) {
    if (miter->second.length()) {
      ObjectWriteOperation o;
      o.assert_exists();
      cls_rgw_guard_bucket_resharding(o, -ERR_BUSY_RESHARDING);
      cls_rgw_suggest_changes(o, miter->second);
      // we don't care if we lose suggested updates, send them off blindly
      AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);

      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
	" doing dir_suggest on " << miter->first << dendl_bitx;
      // 建议异步发出，当前列表直接使用已经核对的结果。
      ioctx.aio_operate(miter->first, c, &o);
      c->release();
    }
  }

  // 有实际输出时才向外回填最后加入的条目位置。
  if (last_entry && !ent_list.empty()) {
    *last_entry = last_added_entry;
  }

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::cls_bucket_list_unordered


// 把已经按分片归组的用量批次写入区域用量日志池。
int RGWRados::cls_obj_usage_log_add(const DoutPrefixProvider *dpp, const string& oid,
				    rgw_usage_log_info& info, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  ObjectWriteOperation op;
  // 将整批记录交给对象类在同一日志对象上更新。
  cls_rgw_usage_log_add(op, info);

  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  return r;
}

int RGWRados::cls_obj_usage_log_read(const DoutPrefixProvider *dpp, const string& oid, const string& user, const string& bucket,
                                     uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
                                     string& read_iter, map<rgw_user_bucket, rgw_usage_log_entry>& usage,
				     bool *is_truncated)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  *is_truncated = false;

  r = cls_rgw_usage_log_read(ref.ioctx, ref.obj.oid, user, bucket, start_epoch, end_epoch,
			     max_entries, read_iter, usage, is_truncated);

  return r;
}

static int cls_rgw_usage_log_trim_repeat(const DoutPrefixProvider *dpp, rgw_rados_ref ref, const string& user, const string& bucket, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  bool done = false;
  do {
    librados::ObjectWriteOperation op;
    cls_rgw_usage_log_trim(op, user, bucket, start_epoch, end_epoch);
    int r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
    if (r == -ENODATA)
      done = true;
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

int RGWRados::cls_obj_usage_log_trim(const DoutPrefixProvider *dpp, const string& oid, const string& user, const string& bucket,
                                    uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }

  r = cls_rgw_usage_log_trim_repeat(dpp, ref, user, bucket, start_epoch, end_epoch, y);
  return r;
}

int RGWRados::cls_obj_usage_log_clear(const DoutPrefixProvider *dpp, string& oid, optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().usage_log_pool, oid);

  rgw_rados_ref ref;
  int r = get_raw_obj_ref(dpp, obj, &ref);
  if (r < 0) {
    return r;
  }
  librados::ObjectWriteOperation op;
  cls_rgw_usage_log_clear(op);
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
  return r;
}


// note: this removes entries from the rados bucket index objects
// without going through CLS; this is known to be called from
// "radosgw-admin unlink" and "radosgw-admin bucket check --fix"
int RGWRados::remove_objs_from_index(const DoutPrefixProvider *dpp,
				     RGWBucketInfo& bucket_info,
				     const std::list<rgw_obj_index_key>& entry_key_list)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket=" << bucket_info.bucket <<
    " entry_key_list.size()=" << entry_key_list.size() << dendl_bitx;
  ldout_bitx(bitx, dpp, 25) << "BACKTRACE: " << __func__ << ": " << ClibBackTrace(0) << dendl_bitx;

  const auto& current_index = bucket_info.get_current_index();
  if (is_layout_indexless(current_index)) {
    return -EINVAL;
  }
  const uint32_t num_shards = current_index.layout.normal.num_shards;

  librados::IoCtx index_pool;
  std::map<int, std::string> index_oids;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, std::nullopt,
					  bucket_info.layout.current_index,
					  &index_pool, &index_oids, nullptr);
  if (r < 0) {
    ldout_bitx(bitx, dpp, 0) << "ERROR: " << __func__ <<
      " open_bucket_index returned " << r << dendl_bitx;
    return r;
  }

  // split up removals by shard
  std::map<int, std::set<std::string>> sharded_removals;
  for (const auto& entry_key : entry_key_list) {
    const rgw_obj_key obj_key(entry_key);
    const uint32_t shard = [&obj_key, num_shards]() -> uint32_t {
      int32_t temp = RGWSI_BucketIndex_RADOS::bucket_shard_index(obj_key, num_shards);
      return (-1 == temp) ? 0 : (uint32_t) temp;
    }();


    // entry_key already combines namespace and name, so we first have
    // to break that apart before we can then combine with instance
    std::string name;
    std::string ns; // namespace
    rgw_obj_key::parse_index_key(entry_key.name, &name, &ns);
    rgw_obj_key full_key(name, entry_key.instance, ns);
    std::string combined_key = full_key.get_oid();

    sharded_removals[shard].insert(combined_key);

    ldout_bitx(bitx, dpp, 20) << "INFO: " << __func__ <<
      ": removal from bucket index, bucket=" << bucket_info.bucket <<
      " key=" << combined_key << " designated for shard " << shard <<
      dendl_bitx;
  }

  for (const auto& removals : sharded_removals) {
    const int shard = removals.first;
    const std::string& oid = index_oids[shard];

    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
      ": removal from bucket index, bucket=" << bucket_info.bucket <<
      ", shard=" << shard << ", oid=" << oid << ", num_keys=" <<
      removals.second.size() << dendl_bitx;

    r = index_pool.omap_rm_keys(oid, removals.second);
    if (r < 0) {
      ldout_bitx(bitx, dpp, 0) << "ERROR: " << __func__ <<
	": omap_rm_keys returned ret=" << r <<
	dendl_bitx;
      return r;
    }
  }

  ldout_bitx(bitx, dpp, 5) <<
    "EXITING " << __func__ << " and returning " << r << dendl_bitx;

  return r;
}

// 列举发现待定或可疑目录项时，从对象头重建本次结果及索引修正建议。
int RGWRados::check_disk_state(const DoutPrefixProvider *dpp,
                               RGWBucketInfo& bucket_info,
                               const rgw_bucket_entry_ver& index_ver,
                               rgw_bucket_dir_entry& list_state,
                               rgw_bucket_dir_entry& object,
                               bufferlist& suggested_updates,
                               optional_yield y,
                               bool log_op)
{
  const bool bitx = cct->_conf->rgw_bucket_index_transaction_instrumentation;
  ldout_bitx(bitx, dpp, 10) << "ENTERING " << __func__ << ": bucket=" <<
    bucket_info.bucket << " dir_entry=" << list_state.key << dendl_bitx;

  // for InIndex buckets, CLS writes the bilog entry when
  // processing the suggestion (CEPH_RGW_DIR_SUGGEST_LOG_OP flag).
  // for FIFO buckets we suppress that flag and write the entry ourselves.
  // 内嵌日志标志只看本区是否需要记录，FIFO 还受调用方开关和桶同步配置约束。
  const bool is_inindex =
    bucket_info.layout.logs.empty() ||
    bucket_info.layout.logs.back().layout.type != rgw::BucketLogType::FIFO;
  uint8_t suggest_flag = (is_inindex && svc.zone->need_to_log_data() ? CEPH_RGW_DIR_SUGGEST_LOG_OP : 0);

  std::string loc;

  rgw_obj obj(bucket_info.bucket, list_state.key);

  string temp_key;
  // 分段上传元数据需要从额外数据池读取。
  if (MultipartMetaFilter(list_state.key.name, temp_key)) {
    obj.in_extra_data = true;
  }

  string oid;
  get_obj_bucket_and_oid_loc(obj, oid, loc);

  if (loc != list_state.locator) {
    ldpp_dout(dpp, 0) << "WARNING: generated locator (" << loc << ") is different from listed locator (" << list_state.locator << ")" << dendl;
  }

  RGWObjState *astate = NULL;
  RGWObjManifest *manifest = nullptr;
  // 使用新的对象上下文核对实体，避免复用发起写入时的旧快照。
  RGWObjectCtx octx(this->driver);
  // 不跟随逻辑头，核对的是这个索引键代表的实例本身。
  int r = get_obj_state(dpp, &octx, bucket_info, obj, &astate, &manifest, false, y);
  if (r < 0)
    return r;

  // 清空本地建议里的待定表不会清除存储端仍有效的事务。
  list_state.pending_map.clear(); // we don't need this and it inflates size
  // 删除标记允许没有实体，普通项缺头才建议移除。
  if (!list_state.is_delete_marker() && !astate->exists) {
    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": disk state exists" << dendl_bitx;
      /* object doesn't exist right now -- hopefully because it's
       * marked as !exists and got deleted */
    if (list_state.exists) {
      ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": index list state exists" << dendl_bitx;
      /* FIXME: what should happen now? Work out if there are any
       * non-bad ways this could happen (there probably are, but annoying
       * to handle!) */
    }

    // encode a suggested removal of that key
    // 用本次索引观察的版本构造删除建议。
    list_state.ver = index_ver;
    ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << ": encoding remove of " << list_state.key << " on suggested_updates" << dendl_bitx;
    // 先编码删除建议，随后由调用方按索引对象合并提交。
    cls_rgw_encode_suggestion(CEPH_RGW_REMOVE | suggest_flag, list_state, suggested_updates);
    // FIFO: write the DEL bilog entry from the client side (CLS won't do it).
    // FIFO 删除日志单独刷新，失败只记录，不改变本次缺失判断。
    with_bilog<void>(dpp, [&](auto& bilog_handler) {
      bilog_handler.add_maybe_flush(CLS_RGW_OP_DEL, list_state, rgw_zone_set{});
      int r = bilog_handler.flush(y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__
                          << ": failed to flush DEL bilog entry for "
                          << list_state.key << ": " << cpp_strerror(r) << dendl;
        // continue: the index correction is more important than the bilog entry
      }
    }, bucket_info, log_op);
    // 让列举立即跳过这个键，无需等待存储端应用建议。
    return -ENOENT;
  }

  string etag;
  string content_type;
  string storage_class;
  ACLOwner owner;
  bool appendable = false;

  // 先以头状态修正展示长度、计费长度和时间。
  object.meta.size = astate->size;
  object.meta.accounted_size = astate->accounted_size;
  object.meta.mtime = astate->mtime;

  // 从实际属性重建摘要、内容类型和存储类别。
  map<string, bufferlist>::iterator iter = astate->attrset.find(RGW_ATTR_ETAG);
  if (iter != astate->attrset.end()) {
    etag = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_CONTENT_TYPE);
  if (iter != astate->attrset.end()) {
    content_type = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_STORAGE_CLASS);
  if (iter != astate->attrset.end()) {
    storage_class = rgw_bl_str(iter->second);
  }
  iter = astate->attrset.find(RGW_ATTR_ACL);
  if (iter != astate->attrset.end()) {
    // 尝试恢复所有者，策略解析错误不会终止整个核对过程。
    r = decode_policy(dpp, iter->second, &owner);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "WARNING: could not decode policy for object: " << obj << dendl;
    }
  }
  // 追加序号属性的存在用于恢复可追加标志。
  iter = astate->attrset.find(RGW_ATTR_APPEND_PART_NUM);
  if (iter != astate->attrset.end()) {
    appendable = true;
  }

  if (manifest) {
    RGWObjManifest::obj_iterator miter;
    // 遍历清单定位已并入完整对象的分段条带。
    for (miter = manifest->obj_begin(dpp); miter != manifest->obj_end(dpp); ++miter) {
      const rgw_raw_obj& raw_loc = miter.get_location().get_raw_obj(this);
      rgw_obj loc;
      RGWSI_Tier_RADOS::raw_obj_to_obj(manifest->get_obj().bucket, raw_loc, &loc);

      if (loc.key.ns == RGW_OBJ_NS_MULTIPART) {
	ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ << " removing manifest part from index loc=" << loc << dendl_bitx;
	// 只清理分段的遗留索引项，条带数据仍被当前清单引用。
	r = delete_obj_index(loc, astate->mtime, dpp, y);
	if (r < 0) {
	  ldout_bitx(bitx, dpp, 0) <<
	    "WARNING: " << __func__ << ": delete_obj_index returned r=" << r << dendl_bitx;
	}
      }
    }
  }

  // 把从头提取的摘要同时用于当前列举结果和修正建议。
  object.meta.etag = etag;
  object.meta.content_type = content_type;
  object.meta.storage_class = storage_class;
  object.meta.owner = to_string(owner.id);
  object.meta.owner_display_name = owner.display_name;
  object.meta.appendable = appendable;

  // encode suggested updates

  list_state.meta.size = object.meta.size;
  list_state.meta.accounted_size = object.meta.accounted_size;
  list_state.meta.mtime = object.meta.mtime;
  // Preserve the cloud-tiered category when reconciling the index entry from
  // the head object.
  // 根据清单保留云端分层类别，避免核对时降为普通对象。
  list_state.meta.category = (manifest && manifest->is_tier_type_s3()) ?
			     RGWObjCategory::CloudTiered : main_category;
  list_state.meta.etag = etag;
  list_state.meta.appendable = appendable;
  list_state.meta.content_type = content_type;
  list_state.meta.storage_class = storage_class;

  librados::IoCtx head_obj_ctx; // initialize to data pool so we can get pool id
  // 能打开头所在池时才用实体的池号和版本替换目录版本。
  r = get_obj_head_ioctx(dpp, bucket_info, obj, &head_obj_ctx);
  if (r < 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      " WARNING: unable to find head object data pool for \"" <<
      obj << "\", not updating version pool/epoch" << dendl;
  } else {
    list_state.ver.pool = head_obj_ctx.get_id();
    // 利用实际头版本标识磁盘观察结果，避免混用索引池号。
    list_state.ver.epoch = astate->epoch;
  }

  // 当前写标签可用于辨认建议对应的头状态。
  if (astate->obj_tag.length() > 0) {
    list_state.tag = astate->obj_tag.c_str();
  }

  list_state.meta.owner = to_string(owner.id);
  list_state.meta.owner_display_name = owner.display_name;

  // 将本次核对得到的存在状态写入待发送的目录项。
  list_state.exists = true;

  ldout_bitx(bitx, dpp, 10) << "INFO: " << __func__ <<
    ": encoding update of " << list_state.key << " on suggested_updates" << dendl_bitx;
  // 这里只编码更新建议，发送由外层列举按分片合并处理。
  cls_rgw_encode_suggestion(CEPH_RGW_UPDATE | suggest_flag, list_state, suggested_updates);
  // FIFO: write the ADD bilog entry from the client side (CLS won't do it).
  // FIFO 添加日志独立刷新，日志失败不撤销已经生成的建议。
  with_bilog<void>(dpp, [&](auto& bilog_handler) {
    bilog_handler.add_maybe_flush(CLS_RGW_OP_ADD, list_state, rgw_zone_set{});
    int r = bilog_handler.flush(y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__
                        << ": failed to flush ADD bilog entry for "
                        << list_state.key << ": " << cpp_strerror(r) << dendl;
      // continue: the index correction is more important than the bilog entry
    }
  }, bucket_info, log_op);

  ldout_bitx(bitx, dpp, 10) << "EXITING " << __func__ << dendl_bitx;
  return 0;
} // RGWRados::check_disk_state

// 为目标分片逐个提交异步目录头读取，共用一个汇总回调。
int RGWRados::cls_bucket_head_async(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                                    const rgw::bucket_index_layout_generation& idx_layout, int shard_id,
                                    boost::intrusive_ptr<RGWGetDirHeader_CB> cb, int *num_aio)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  int r = svc.bi_rados->open_bucket_index(dpp, bucket_info, shard_id, idx_layout, &index_pool, &bucket_objs, nullptr);
  if (r < 0)
    return r;

  for (auto& pair : bucket_objs) {
    // 任一提交失败立即返回，先前成功提交的回调仍可能到达。
    r = cls_rgw_get_dir_header_async(index_pool, pair.second, cb);
    if (r < 0) {
      return r;
    }
    // 只累计已成功发出的请求，供上层判断是否需要禁用后续通知。
    (*num_aio)++;
  }
  return 0;
}


// uses information that the store has easy access to transition to the shard calculatoin logic
// 根据对象数量、版本开销和布局限制估算目标分片数。
void RGWRados::calculate_preferred_shards(const DoutPrefixProvider* dpp,
					  bool is_versioned,
					  const uint64_t num_objs,
					  const uint32_t num_source_shards,
					  const uint32_t min_layout_shards,
					  bool& need_resharding,
					  uint32_t* suggested_num_shards)
{
  const uint32_t max_dynamic_shards =
    uint32_t(cct->_conf.get_val<uint64_t>("rgw_max_dynamic_shards"));
  uint64_t max_objs_per_shard =
    cct->_conf.get_val<uint64_t>("rgw_max_objs_per_shard");

  // 版本桶每个对象可能占用更多索引项，因此降低单分片对象预算。
  if (is_versioned) {
    // Since each versioned bucket requires 4 entries for the first object
    // and 2 additional entries for each additional object, we want to
    // trigger resharding sooner.
    max_objs_per_shard /= 3;
  }

  // make sure it's at least 1, as in some testing scenarios it's artificially low
  constexpr uint64_t min_max_objs_per_shard = 1;
  // 保证调整后的容量至少为一，避免以零作为计算基数。
  max_objs_per_shard = std::max(min_max_objs_per_shard, max_objs_per_shard);

  const bool is_multisite = svc.zone->need_to_log_data();

  // 将多站点约束、布局下限及动态上限一起交给重分片策略。
  RGWBucketReshard::calculate_preferred_shards(dpp,
					       max_dynamic_shards,
					       min_layout_shards,
					       max_objs_per_shard,
					       is_multisite,
					       num_objs,
					       num_source_shards,
					       need_resharding,
					       suggested_num_shards);
}


// Check whether a bucket is a candidate for dynamic resharding and if
// so, add it to the reshard queue (log).
//
// We implement dynamic reshard reduction (where the number of shards
// can be reduced) in the following manner. In addition to the maximum
// number of desired entries per shard, we now set a minimum
// 判断桶当前规模是否需要排入动态重分片队列。
int RGWRados::check_bucket_shards(const RGWBucketInfo& bucket_info,
				  uint64_t num_objs,
                                  const DoutPrefixProvider* dpp, optional_yield y)
{
  // The reshard queue resolves names through the S3 entrypoint namespace.
  // 向量桶不使用该队列的普通桶名解析路径。
  if (bucket_info.is_vector()) {
    return 0;
  }
  // 动态重分片未开启或布局不支持时直接结束。
  if (! cct->_conf.get_val<bool>("rgw_dynamic_resharding")) {
    return 0;
  }

  if (! is_layout_reshardable(bucket_info.layout)) {
    return 0;
  }

  // TODO: consider per-bucket sync policy here?

  bool need_resharding = false;
  uint32_t suggested_num_shards = 0;
  const bool is_versioned = bucket_info.versioned();
  const uint32_t num_source_shards =
    rgw::current_num_shards(bucket_info.layout);
  const uint32_t min_layout_shards =
    rgw::current_min_layout_shards(bucket_info.layout);

  // 用当前分片数和布局下限约束此次建议。
  calculate_preferred_shards(dpp, is_versioned, num_objs,
			     num_source_shards, min_layout_shards,
			     need_resharding, &suggested_num_shards);
  if (! need_resharding) {
    return 0;
  }

  // final verification, so we don't reduce number of shards
  const bool may_reduce =
    uint32_t(cct->_conf.get_val<bool>("rgw_dynamic_resharding_may_reduce"));
  // 禁止缩减时仅接受严格增加分片数的建议。
  if (! may_reduce && suggested_num_shards <= num_source_shards) {
    return 0;
  }

  ldpp_dout(dpp, 1) << "RGWRados::" << __func__ <<
    " bucket " << bucket_info.bucket.name <<
    " needs resharding; current num shards " << num_source_shards <<
    "; new num shards " << suggested_num_shards << dendl;

  // 这里只登记任务，实际切换由重分片处理器完成。
  return add_bucket_to_reshard(dpp, bucket_info, suggested_num_shards, y);
}

// 在入队前再次检查目标分片数并记录原布局规模。
int RGWRados::add_bucket_to_reshard(const DoutPrefixProvider *dpp,
				    const RGWBucketInfo& bucket_info,
				    uint32_t new_num_shards,
				    optional_yield y)
{
  RGWReshard reshard(this->driver, dpp);

  const uint32_t num_source_shards = rgw::current_num_shards(bucket_info.layout);
  const bool may_reduce =
    uint32_t(cct->_conf.get_val<bool>("rgw_dynamic_resharding_may_reduce"));
  // 先裁到实现支持的最大值，再判断是否仍有变化。
  new_num_shards = std::min(new_num_shards, get_max_bucket_shards());

  if ((! may_reduce && new_num_shards < num_source_shards) ||
      new_num_shards == num_source_shards) {
    ldpp_dout(dpp, 10) << "WARNING: " << __func__ <<
      ": rejecting resharding request for bucket name=" <<
      bucket_info.bucket.name << ", shard count=" << num_source_shards <<
      ", new shard count=" << new_num_shards <<
      ", rgw_dynamic_resharding_may_reduce=" << may_reduce << dendl;
    return 0;
  }

  // 队列项同时保存桶名和实例号，标明此次由动态策略触发。
  cls_rgw_reshard_entry entry;
  entry.time = real_clock::now();
  entry.tenant = bucket_info.bucket.tenant;
  entry.bucket_name = bucket_info.bucket.name;
  entry.bucket_id = bucket_info.bucket.bucket_id;
  entry.old_num_shards = num_source_shards;
  entry.new_num_shards = new_num_shards;
  entry.initiator = cls_rgw_reshard_initiator::Dynamic;

  return reshard.add(dpp, entry, y);
}

// 配额预检区分只增加字节数和额外新增一个对象。
int RGWRados::check_quota(const DoutPrefixProvider *dpp, const rgw_owner& bucket_owner, rgw_bucket& bucket,
                          RGWQuota& quota,
			  uint64_t obj_size, optional_yield y,
			  bool check_size_only)
{
  // if we only check size, then num_objs will set to 0
  // 只检查容量时对象数增量传零，仍检查本次字节数。
  if(check_size_only)
    return quota_handler->check_quota(dpp, bucket_owner, bucket, quota, 0, obj_size, y);

  return quota_handler->check_quota(dpp, bucket_owner, bucket, quota, 1, obj_size, y);
}

// 按索引布局指定的哈希策略计算对象所在分片。
int RGWRados::get_target_shard_id(const rgw::bucket_index_normal_layout& layout, const string& obj_key,
                                  int *shard_id)
{
  int r = 0;
  switch (layout.hash_type) {
    case rgw::BucketHashType::Mod:
      // 分片数为零表示未分片，输出负一作为约定标识。
      if (!layout.num_shards) {
        if (shard_id) {
          *shard_id = -1;
        }
      } else {
        // 普通取模布局交给桶索引服务计算，未知策略返回不支持。
        uint32_t sid = svc.bi_rados->bucket_shard_index(obj_key, layout.num_shards);
        if (shard_id) {
          *shard_id = (int)sid;
        }
      }
      break;
    default:
      r = -ENOTSUP;
  }
  return r;
}

// 取得当前集群连接实例号，作为桶标识的一部分。
uint64_t RGWRados::instance_id()
{
  return get_rados_handle()->get_instance_id();
}

// 在驱动级锁内递增并返回序号，避免并发建桶取到相同值。
uint64_t RGWRados::next_bucket_id()
{
  std::lock_guard l{bucket_id_lock};
  return ++max_bucket_id;
}

// 返回驱动持有的集群句柄，调用者不接管其生命周期。
librados::Rados* RGWRados::get_rados_handle()
{
  return &rados;
}

// 异步释放尾对象引用，成功提交后由调用方收集完成句柄。
int RGWRados::delete_tail_obj_aio(const DoutPrefixProvider *dpp,
                                  const rgw_raw_obj& obj,
                                  const std::string& tag,
                                  list<librados::AioCompletion *>& handles)
{
  rgw_rados_ref ref;
  int ret = get_raw_obj_ref(dpp, obj, &ref);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get obj ref with ret=" << ret << dendl;
    return ret;
  }

  ObjectWriteOperation op;
  // 按标签减少引用，避免直接删除仍被其他头共享的条带。
  cls_refcount_put(op, tag, true);

  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  ret = ref.ioctx.aio_operate(ref.obj.oid, c, &op);
  // 提交失败时自行释放句柄，不将它交给等待方。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: AioOperate failed with ret=" << ret << dendl;
    c->release();
    return ret;
  }

  // 句柄入列只代表有操作待收割，实际结果需要另行等待。
  handles.push_back(c);

  return 0;
}

// 异步删除实体头，可选地同时发起索引维护。
int RGWRados::delete_obj_aio(const DoutPrefixProvider *dpp, const rgw_obj& obj,
                             RGWBucketInfo& bucket_info, RGWObjState *astate,
                             list<librados::AioCompletion *>& handles, bool keep_index_consistent,
                             optional_yield y)
{
  rgw_rados_ref ref;
  int ret = get_obj_head_ref(dpp, bucket_info, obj, &ref);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get obj ref with ret=" << ret << dendl;
    return ret;
  }

  // 需要维护索引时先登记待删除项，准备失败不发实体删除。
  if (keep_index_consistent) {
    RGWRados::Bucket bop(this, bucket_info);
    RGWRados::Bucket::UpdateIndex index_op(&bop, obj);

    ret = index_op.prepare(dpp, CLS_RGW_OP_DEL, &astate->write_tag, y);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to prepare index op with ret=" << ret << dendl;
      return ret;
    }
  }

  ObjectWriteOperation op;
  list<string> prefixes;
  // 此处传入空保留前缀，与保留逻辑头属性的删除路径不同。
  cls_rgw_remove_obj(op, prefixes);

  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  // 提交失败在本地释放句柄返回，这里没有配套的索引取消。
  ret = ref.ioctx.aio_operate(ref.obj.oid, c, &op);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: AioOperate failed with ret=" << ret << dendl;
    c->release();
    return ret;
  }

  // 先把句柄交给调用方，即使随后索引请求失败也可能有实体删除在途。
  handles.push_back(c);

  if (keep_index_consistent) {
    // 提交索引删除前没有等待实体删除完成，两者的执行结果需分别看待。
    ret = delete_obj_index(obj, astate->mtime, dpp, y);
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to delete obj index with ret=" << ret << dendl;
      return ret;
    }
  }
  return ret;
} // delete_obj_aio

list<objexp_hint_entry> objexp_hint_entry::generate_test_instances()
{
  list<objexp_hint_entry> o;
  objexp_hint_entry it;
  it.tenant = "tenant1";
  it.bucket_name = "bucket1";
  it.bucket_id = "1234";
  it.obj_key = rgw_obj_key("obj");
  o.push_back(std::move(it));
  o.emplace_back();
  return o;
}

void objexp_hint_entry::dump(Formatter *f) const
{
  f->open_object_section("objexp_hint_entry");
  encode_json("tenant", tenant, f);
  encode_json("bucket_name", bucket_name, f);
  encode_json("bucket_id", bucket_id, f);
  encode_json("rgw_obj_key", obj_key, f);
  utime_t ut(exp_time);
  encode_json("exp_time", ut, f);
  f->close_section();
}

list<RGWOLHInfo> RGWOLHInfo::generate_test_instances()
{
  list<RGWOLHInfo> o;
  RGWOLHInfo olh;
  olh.removed = false;
  o.push_back(olh);
  o.emplace_back();
  return o;
}

void RGWOLHInfo::dump(Formatter *f) const
{
  encode_json("target", target, f);
  encode_json("removed", removed, f);
}

void RGWOLHPendingInfo::dump(Formatter *f) const
{
  utime_t ut(time);
  encode_json("time", ut, f);
}

list<RGWOLHPendingInfo> RGWOLHPendingInfo::generate_test_instances()
{
  list<RGWOLHPendingInfo> o;
  RGWOLHPendingInfo it;
  it.time = ceph::real_clock::zero();
  o.push_back(std::move(it));
  return o;
}
