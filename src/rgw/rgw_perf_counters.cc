// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_perf_counters.h"
#include "common/perf_counters.h"
#include "common/perf_counters_key.h"
#include "common/ceph_context.h"
#include "rgw_sal.h"

using namespace ceph::perf_counters;
using namespace rgw::op_counters;
using namespace rgw::persistent_topic_counters;

// 进程启动时注册前端组后才发布此指针。
PerfCounters *perfcounter = NULL;

// 为网关共用统计组定义指标类型，实际记账发生在各业务路径。
void add_rgw_frontend_counters(PerfCountersBuilder *pcb) {
  // RGW emits comparatively few metrics, so let's be generous
  // and mark them all USEFUL to get transmission to ceph-mgr by default.
  // 后续指标默认采用可上报给管理器的优先级。
  pcb->set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 入口和提前中止分别累加，同一请求可能同时贡献两项。
  pcb->add_u64_counter(l_rgw_req, "req", "Requests");
  pcb->add_u64_counter(l_rgw_failed_req, "failed_req", "Aborted requests");

  // 等待与活跃数量随工作队列进出而增减。
  pcb->add_u64(l_rgw_qlen, "qlen", "Queue length");
  pcb->add_u64(l_rgw_qactive, "qactive", "Active requests queue");

  // 普通缓存和认证令牌缓存各自衡量命中情况。
  pcb->add_u64_counter(l_rgw_cache_hit, "cache_hit", "Cache hits");
  pcb->add_u64_counter(l_rgw_cache_miss, "cache_miss", "Cache miss");

  // 令牌未命中只说明需要继续查验，不能直接算作拒绝。
  pcb->add_u64_counter(l_rgw_keystone_token_cache_hit, "keystone_token_cache_hit", "Keystone token cache hits");
  pcb->add_u64_counter(l_rgw_keystone_token_cache_miss, "keystone_token_cache_miss", "Keystone token cache miss");

  // 回收线程按退役条目数量累加，一批可包含多项。
  pcb->add_u64_counter(l_rgw_gc_retire, "gc_retire_object", "GC object retires");

  // 生命周期过期按当前版本、历史版本和删除标记拆分。
  pcb->add_u64_counter(l_rgw_lc_expire_current, "lc_expire_current",
		      "Lifecycle current expiration");
  pcb->add_u64_counter(l_rgw_lc_expire_noncurrent, "lc_expire_noncurrent",
		      "Lifecycle non-current expiration");
  pcb->add_u64_counter(l_rgw_lc_expire_dm, "lc_expire_dm",
		      "Lifecycle delete-marker expiration");
  // 转换存储类别的动作按版本状态区分。
  pcb->add_u64_counter(l_rgw_lc_transition_current, "lc_transition_current",
		      "Lifecycle current transition");
  pcb->add_u64_counter(l_rgw_lc_transition_noncurrent,
		      "lc_transition_noncurrent",
		      "Lifecycle non-current transition");
  // 未完成分段上传的清理单列。
  pcb->add_u64_counter(l_rgw_lc_abort_mpu, "lc_abort_mpu",
		      "Lifecycle abort multipart upload");

  // 触发通知与丢失事件分别累计，不等同于端点推送结果。
  pcb->add_u64_counter(l_rgw_pubsub_event_triggered, "pubsub_event_triggered", "Pubsub events with at least one topic");
  pcb->add_u64_counter(l_rgw_pubsub_event_lost, "pubsub_event_lost", "Pubsub events lost");
  // 存储成功和失败是入库阶段的结果。
  pcb->add_u64_counter(l_rgw_pubsub_store_ok, "pubsub_store_ok", "Pubsub events successfully stored");
  pcb->add_u64_counter(l_rgw_pubsub_store_fail, "pubsub_store_fail", "Pubsub events failed to be stored");
  // 存量记录当前积压，不能按入库总次数解释。
  pcb->add_u64(l_rgw_pubsub_events, "pubsub_events", "Pubsub events in store");
  // 推送结果按端点投递统计。
  pcb->add_u64_counter(l_rgw_pubsub_push_ok, "pubsub_push_ok", "Pubsub events pushed to an endpoint");
  pcb->add_u64_counter(l_rgw_pubsub_push_failed, "pubsub_push_failed", "Pubsub events failed to be pushed to an endpoint");
  // 等待应答的推送在完成或失败时退出在途统计。
  pcb->add_u64(l_rgw_pubsub_push_pending, "pubsub_push_pending", "Pubsub events pending reply from endpoint");
  // 缺少配置的事件与已尝试但推送失败的事件分开。
  pcb->add_u64_counter(l_rgw_pubsub_missing_conf, "pubsub_missing_conf", "Pubsub events could not be handled because of missing configuration");
  
  // 脚本结果累计，虚拟机数量随执行进出变化。
  pcb->add_u64_counter(l_rgw_lua_script_ok, "lua_script_ok", "Successful executions of Lua scripts");
  pcb->add_u64_counter(l_rgw_lua_script_fail, "lua_script_fail", "Failed executions of Lua scripts");
  pcb->add_u64(l_rgw_lua_current_vms, "lua_current_vms", "Number of Lua VMs currently being executed");

  // D4N 的数据缓存命中、未命中和逐出独立于普通网关缓存。
  pcb->add_u64_counter(l_rgw_d4n_cache_hits, "d4n_cache_hits", "D4N cache hits");
  pcb->add_u64_counter(l_rgw_d4n_cache_misses, "d4n_cache_misses", "D4N cache misses");
  pcb->add_u64_counter(l_rgw_d4n_cache_evictions, "d4n_cache_evictions", "D4N cache evictions");

  // 只为实际取密钥的路径记录耗时。
  pcb->add_time_avg(l_rgw_kms_fetch_lat, "kms_fetch_lat", "Uncached KMS secret fetch latency");
  // 区分永久失败、暂时失败与秘密存储错误。
  pcb->add_u64_counter(l_rgw_kms_error_permanent, "kms_error_permanent", "Permanent (e.g., key not found) errors returned from KMS");
  pcb->add_u64_counter(l_rgw_kms_error_transient, "kms_error_transient", "Transient (e.g., timeout, overloaded) errors returned from KMS");
  pcb->add_u64_counter(l_rgw_kms_error_secret_store, "kms_error_secret_store", "Secret store errors (e.g., kernel keyring quota)");

  // 并发任务数和这些任务涉及的原分片数可同时增减。
  pcb->add_u64(l_rgw_bucket_reshard_active,
               "bucket_reshard_active",
               "Number of active bucket reshards");
  pcb->add_u64(l_rgw_bucket_reshard_active_shard_count,
               "bucket_reshard_active_shard_count",
               "Number of shards actively being resharded");
  // 每次重分片按最终结果累加到成功或失败一侧。
  pcb->add_u64_counter(l_rgw_bucket_reshard_ok,
                       "bucket_reshard_ok",
                       "Number of successful bucket reshards");
  pcb->add_u64_counter(l_rgw_bucket_reshard_failed,
                       "bucket_reshard_failed",
                       "Number of failed bucket reshards");
  // 最近开始时间以及两种结束时间分别用纪元秒覆盖。
  pcb->add_u64(l_rgw_bucket_reshard_start_time,
               "bucket_reshard_start_time",
               "Time of most recent bucket reshard initiation");
  pcb->add_u64(l_rgw_bucket_reshard_ok_end_time,
               "bucket_reshard_ok_end_time",
               "Time of most recent bucket reshard successful completion");
  pcb->add_u64(l_rgw_bucket_reshard_failed_end_time,
               "bucket_reshard_failed_end_time",
               "Time of most recent bucket reshard failed completion");
  // 失败尝试不进入成功任务的平均耗时。
  pcb->add_time_avg(l_rgw_bucket_reshard_ok_time_avg,
                    "bucket_reshard_ok_time_avg",
                    "Average time span to complete successful reshards");
}

// 三个统计维度共用同一操作定义，保证相同编号接受相同类型的增量。
void add_rgw_op_counters(PerfCountersBuilder *lpcb) {
  // description must match general rgw counters description above
  // 全局组和按标签创建的组采用一致的默认优先级。
  lpcb->set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 写入次数、对象字节数和延迟在操作的不同阶段更新。
  lpcb->add_u64_counter(l_rgw_op_put_obj, "put_obj_ops", "Puts");
  lpcb->add_u64_counter(l_rgw_op_put_obj_b, "put_obj_bytes", "Size of puts");
  lpcb->add_time_avg(l_rgw_op_put_obj_lat, "put_obj_lat", "Put latency");

  // 读取在判断是否需要正文前计次，后续按数据区间上报字节。
  lpcb->add_u64_counter(l_rgw_op_get_obj, "get_obj_ops", "Gets");
  lpcb->add_u64_counter(l_rgw_op_get_obj_b, "get_obj_bytes", "Size of gets");
  lpcb->add_time_avg(l_rgw_op_get_obj_lat, "get_obj_lat", "Get latency");

  // 删除字节指对象大小，与请求体长度无关。
  lpcb->add_u64_counter(l_rgw_op_del_obj, "del_obj_ops", "Delete objects");
  lpcb->add_u64_counter(l_rgw_op_del_obj_b, "del_obj_bytes", "Size of delete objects");
  lpcb->add_time_avg(l_rgw_op_del_obj_lat, "del_obj_lat", "Delete object latency");

  // 删除桶只注册次数和耗时。
  lpcb->add_u64_counter(l_rgw_op_del_bucket, "del_bucket_ops", "Delete Buckets");
  lpcb->add_time_avg(l_rgw_op_del_bucket_lat, "del_bucket_lat", "Delete bucket latency");

  // 复制大小按对象字节累计，不依赖客户端上传量。
  lpcb->add_u64_counter(l_rgw_op_copy_obj, "copy_obj_ops", "Copy objects");
  lpcb->add_u64_counter(l_rgw_op_copy_obj_b, "copy_obj_bytes", "Size of copy objects");
  lpcb->add_time_avg(l_rgw_op_copy_obj_lat, "copy_obj_lat", "Copy object latency");

  // 列对象按请求取样，一页包含多条也只记一次操作。
  lpcb->add_u64_counter(l_rgw_op_list_obj, "list_obj_ops", "List objects");
  lpcb->add_time_avg(l_rgw_op_list_obj_lat, "list_obj_lat", "List objects latency");

  // 枚举桶与枚举桶内对象分开统计。
  lpcb->add_u64_counter(l_rgw_op_list_buckets, "list_buckets_ops", "List buckets");
  lpcb->add_time_avg(l_rgw_op_list_buckets_lat, "list_buckets_lat", "List buckets latency");

  // 不取正文的对象查询额外记录 HEAD 次数和延迟。
  lpcb->add_u64_counter(l_rgw_op_head_obj, "head_obj_ops","Head object operations");
  lpcb->add_time_avg(l_rgw_op_head_obj_lat, "head_obj_lat","Head object latency");
}

// 持久化主题采用队列快照，重复查询不会重复累加积压。
void add_rgw_topic_counters(PerfCountersBuilder *lpcb) {
  // 主题组使用与前端组相同的上报优先级。
  lpcb->set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 条目数和字节数来自同一次队列统计查询。
  lpcb->add_u64(l_rgw_persistent_topic_len, "persistent_topic_len", "Persistent topic queue length");
  lpcb->add_u64(l_rgw_persistent_topic_size, "persistent_topic_size", "Persistent topic queue size");

}

// 建立进程共享的前端组，供请求和后台任务直接更新。
void frontend_counters_init(CephContext *cct) {
  // 使用前端枚举边界创建独立的 rgw 组。
  PerfCountersBuilder pcb(cct, "rgw", l_rgw_first, l_rgw_last);
  // 在创建实例前填齐各编号的类型与名称。
  add_rgw_frontend_counters(&pcb);
  // 创建后由停止路径负责释放。
  PerfCounters *new_counters = pcb.create_perf_counters();
  // 先向上下文的集合注册，再发布给业务代码。
  cct->get_perfcounters_collection()->add(new_counters);
  perfcounter = new_counters;
}

namespace rgw::op_counters {

// 用户标签缓存仅在启用后分配。
ceph::perf_counters::PerfCountersCache *user_counters_cache = NULL;
// 桶维度可独立于用户维度启用。
ceph::perf_counters::PerfCountersCache *bucket_counters_cache = NULL;
// 无标签的操作统计由启动函数单独创建。
PerfCounters *global_op_counters = NULL;
// 全局键不附加用户或桶信息。
const std::string rgw_global_op_counters_key = "rgw_op";
// 用户组以用户标识和可选租户细分。
const std::string rgw_user_op_counters_key = "rgw_op_per_user";
// 桶组以桶名和可选桶租户细分。
const std::string rgw_bucket_op_counters_key = "rgw_op_per_bucket";

// 标签缓存首次遇到一个键时创建并注册一组操作指标。
std::shared_ptr<PerfCounters> create_rgw_op_counters(const std::string& name, CephContext *cct) {
  // 校验组名时先剥离标签，构造时仍需保留完整键。
  std::string_view key = ceph::perf_counters::key_name(name);
  // 其他指标组不能复用这里的操作编号布局。
  ceph_assert(rgw_global_op_counters_key == key ||
              rgw_user_op_counters_key == key || rgw_bucket_op_counters_key == key);
  // 把完整标签键作为实例名称，防止不同用户或桶共用一组。
  PerfCountersBuilder pcb(cct, name, l_rgw_op_first, l_rgw_op_last);
  // 与全局组共享操作指标定义。
  add_rgw_op_counters(&pcb);
  // 使用共享所有权，让请求可在缓存锁释放后继续记账。
  std::shared_ptr<PerfCounters> new_counters(pcb.create_perf_counters());
  // 集合登记裸指针，缓存项负责在退出时注销。
  cct->get_perfcounters_collection()->add(new_counters.get());
  return new_counters;
}

// 无论是否启用标签缓存，都建立全局操作组。
void global_op_counters_init(CephContext *cct) {
  // 固定组名不经过要求标签的缓存查找。
  PerfCountersBuilder pcb(cct, rgw_global_op_counters_key, l_rgw_op_first, l_rgw_op_last);
  // 各维度按同一个编号写入相同的次数、字节或时长。
  add_rgw_op_counters(&pcb);
  PerfCounters *new_counters = pcb.create_perf_counters();
  // 注册后才将指针交给增量更新函数。
  cct->get_perfcounters_collection()->add(new_counters);
  global_op_counters = new_counters;
}

// 从同一份请求状态提取两个独立维度，缺失的维度保持为空。
CountersContainer get(req_state *s) {
  // 每次从空容器开始，避免沿用其他请求的标签。
  CountersContainer counters;
  std::string key;

  // 用户缓存开启且用户标识非空时才创建用户键。
  if (user_counters_cache && !s->user->get_id().id.empty()) {
    // 无租户时省略租户标签。
    if (s->user->get_tenant().empty()) {
      key = ceph::perf_counters::key_create(rgw_user_op_counters_key, {{"user", s->user->get_id().id}});
    } else {
      // 同名用户通过租户标签区分。
      key = ceph::perf_counters::key_create(rgw_user_op_counters_key, {{"user", s->user->get_id().id}, {"tenant", s->user->get_tenant()}});
    }
    // 缓存内部持锁查找，未命中时调用创建函数并返回共享引用。
    counters.user_counters = user_counters_cache->get(key);
  }

  // 即使没有用户统计，只要桶名可用仍可独立取得桶统计。
  if (bucket_counters_cache && !s->bucket_name.empty()) {
    // 无桶租户时只用桶名。
    if (s->bucket_tenant.empty()) {
      key = ceph::perf_counters::key_create(rgw_bucket_op_counters_key, {{"bucket", s->bucket_name}});
    } else {
      // 使用桶所属租户，跨租户访问时不能代入请求用户的租户。
      key = ceph::perf_counters::key_create(rgw_bucket_op_counters_key, {{"bucket", s->bucket_name}, {"tenant", s->bucket_tenant}});
    }
    // 按完整桶键复用或新建指标组。
    counters.bucket_counters = bucket_counters_cache->get(key);
  }

  // 返回的容器不包含全局组，全局更新由增量函数另行完成。
  return counters;
}

// 把一次操作次数或字节增量分发到所有可用维度。
void inc(const CountersContainer &counters, int idx, uint64_t v) {
  // 仅在取得用户引用时更新该用户。
  if (counters.user_counters) {
    PerfCounters *user_counters = counters.user_counters.get();
    user_counters->inc(idx, v);
  }
  // 桶指标独立判断，用户维度缺失不会中断记账。
  if (counters.bucket_counters) {
    PerfCounters *bucket_counters = counters.bucket_counters.get();
    bucket_counters->inc(idx, v);
  }
  // 两个标签组都缺失时仍可累计全局增量。
  if (global_op_counters) {
    global_op_counters->inc(idx, v);
  }
}

// 分发以传统时间类型传入的耗时样本。
void tinc(const CountersContainer &counters, int idx, utime_t amt) {
  // 用户组保留本次操作的耗时。
  if (counters.user_counters) {
    PerfCounters *user_counters = counters.user_counters.get();
    user_counters->tinc(idx, amt);
  }
  // 桶组记录同一份时长，避免在分发时重新取时。
  if (counters.bucket_counters) {
    PerfCounters *bucket_counters = counters.bucket_counters.get();
    bucket_counters->tinc(idx, amt);
  }
  // 全局组直接接收样本，不对各组平均值再求平均。
  if (global_op_counters) {
    global_op_counters->tinc(idx, amt);
  }
}

// 将时钟差值直接交给计时接口，保留不足一秒的部分。
void tinc(const CountersContainer &counters, int idx, ceph::timespan amt) {
  // 用户组存在时加入一次时长样本。
  if (counters.user_counters) {
    PerfCounters *user_counters = counters.user_counters.get();
    user_counters->tinc(idx, amt);
  }
  // 桶组按相同操作编号接收时钟差值。
  if (counters.bucket_counters) {
    PerfCounters *bucket_counters = counters.bucket_counters.get();
    bucket_counters->tinc(idx, amt);
  }
  // 全局耗时统计独立于标签缓存开关。
  if (global_op_counters) {
    global_op_counters->tinc(idx, amt);
  }
}

} // namespace rgw::op_counters

namespace rgw::persistent_topic_counters {

// 主题指标沿用固定组名，用标签区分具体队列。
const std::string rgw_topic_counters_key = "rgw_topic";

// 为当前主题队列建立随管理器生存的统计实例。
CountersManager::CountersManager(const std::string& topic_name, CephContext *cct)
    : cct(cct)
{
  // 将主题名编码到键中，供集合区分同类实例。
  const std::string topic_key = ceph::perf_counters::key_create(rgw_topic_counters_key, {{"topic", topic_name}});
  // 主题只使用队列长度和大小所在的编号范围。
  PerfCountersBuilder pcb(cct, topic_key, l_rgw_topic_first, l_rgw_topic_last);
  // 两个指标都按可覆盖的当前值创建。
  add_rgw_topic_counters(&pcb);
  // 管理器独占对象，注册集合无需承担释放责任。
  topic_counters = std::unique_ptr<PerfCounters>(pcb.create_perf_counters());
  // 注册成员指针，析构时用相同地址移除。
  cct->get_perfcounters_collection()->add(topic_counters.get());
}

// 队列查询成功后以新快照替换指定指标。
void CountersManager::set(int idx, uint64_t v) {
  // 直接赋值允许积压随消费而下降。
  topic_counters->set(idx, v);
}

// 成员仍有效时先撤销注册。
CountersManager::~CountersManager() {
  // 避免集合在成员销毁后继续引用该主题。
  cct->get_perfcounters_collection()->remove(topic_counters.get());
}

} // namespace rgw::persistent_topic_counters

namespace rgw::lc_counters {

// 生命周期缓存可单独关闭，不影响前端组的全局过期统计。
ceph::perf_counters::PerfCountersCache *lc_counters_cache = nullptr;
// 生命周期与普通桶操作使用不同组名。
const std::string rgw_lc_counters_key = "rgw_lc_per_bucket";

// 定义每个桶的生命周期执行窗口、进度和各类动作。
void add_lc_counters(PerfCountersBuilder *pcb) {
  /*
   * mgr can't expose labeled counters via its prometheus module, so
   * register at PRIO_DEBUGONLY to keep them out of MgrReport under the
   * default mgr_stats_threshold.
   */
  // 默认不上报这些带桶标签的高基数指标。
  pcb->set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);

  // 开始和结束分别保存最近一次写入的纪元秒。
  pcb->add_u64(l_rgw_lc_per_bucket_start_time, "start_time",
               "LC processing start timestamp (Unix epoch seconds)");
  pcb->add_u64(l_rgw_lc_per_bucket_end_time, "end_time",
               "LC processing end timestamp (Unix epoch seconds)");
  // 扫描量跨轮累加，待处理量在工作完成后回落。
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_scanned, "objects_scanned",
                       "Objects scanned by LC (cumulative across runs)");
  pcb->add_u64(l_rgw_lc_per_bucket_obj_pending, "objects_pending",
               "Objects currently pending LC processing");
  // 过期按当前版本、历史版本和删除标记分别归集。
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_expired, "objects_expired",
                       "Current-version objects expired by LC");
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_noncur_expired,
                       "objects_noncurrent_expired",
                       "Noncurrent-version objects expired by LC");
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_dm_expired,
                       "objects_dm_expired",
                       "Delete markers expired by LC");
  // 转换与中止上传是另外两种生命周期动作。
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_transitioned,
                       "objects_transitioned",
                       "Objects transitioned by LC");
  pcb->add_u64_counter(l_rgw_lc_per_bucket_obj_mpu_aborted,
                       "objects_mpu_aborted",
                       "Multipart uploads aborted by LC");
}

// 首次访问某桶的生命周期指标时由缓存调用。
std::shared_ptr<PerfCounters> create_lc_counters(const std::string& name, CephContext *cct) {
  // 使用包含桶标签的键和生命周期专用编号。
  PerfCountersBuilder pcb(cct, name, l_rgw_lc_per_bucket_first, l_rgw_lc_per_bucket_last);
  // 先定义进度与结果指标再实例化。
  add_lc_counters(&pcb);
  // 处理任务与缓存共享计数器对象。
  std::shared_ptr<PerfCounters> new_counters(pcb.create_perf_counters());
  // 注册后由缓存项管理注销时机。
  cct->get_perfcounters_collection()->add(new_counters.get());
  return new_counters;
}

// 以桶名及可选租户查询生命周期进度。
std::shared_ptr<PerfCounters> get(const std::string& bucket_name,
                                  const std::string& tenant) {
  // 未启用时交给调用方跳过本桶统计。
  if (!lc_counters_cache) {
    return nullptr;
  }
  // 桶名是基础标签，租户仅在非空时追加。
  std::string key = ceph::perf_counters::key_create(rgw_lc_counters_key,
                                                    {{"bucket", bucket_name}});
  // 区分不同租户下同名桶的扫描进度。
  if (!tenant.empty()) {
    key = ceph::perf_counters::key_insert(key, {{"tenant", tenant}});
  }
  // 在缓存锁内查找或创建，返回可跨处理阶段持有的引用。
  return lc_counters_cache->get(key);
}

} // namespace rgw::lc_counters


namespace rgw::bucket_reshard_counters {

// 可选对象直接持有重分片缓存，停机时通过重置释放。
std::optional<ceph::perf_counters::PerfCountersCache> bucket_reshard_counters_cache;
// 同一桶的重分片与生命周期指标使用不同键名。
const std::string rgw_bucket_reshard_counters_key = "rgw_bucket_reshard_per_bucket";

// 定义单桶重分片的活跃规模、最终结果与时间记录。
void add_bucket_reshard_counters(PerfCountersBuilder* pcb) {
  // 按常规优先级注册桶重分片指标。
  pcb->set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 任务开始时计入原分片数，结束时扣回。
  pcb->add_u64(l_rgw_bucket_reshard_per_bucket_active_shard_count,
               "bucket_reshard_per_bucket_active_shard_count",
               "Number of shards actively being resharded for this bucket");
  // 成功和失败分别累计，保留多次尝试的结果。
  pcb->add_u64_counter(l_rgw_bucket_reshard_per_bucket_ok,
                       "bucket_reshard_per_bucket_ok",
                       "Counter of successful bucket reshards for this bucket");
  pcb->add_u64_counter(l_rgw_bucket_reshard_per_bucket_failed,
                       "bucket_reshard_per_bucket_failed",
                       "Counter of failed bucket reshard attempts for this bucket");
  // 每次启动覆盖开始时间，两类结束时间只更新对应结果。
  pcb->add_u64(l_rgw_bucket_reshard_per_bucket_start_time,
               "bucket_reshard_per_bucket_start_time",
               "Time of most recent reshard initiation for this bucket");
  pcb->add_u64(l_rgw_bucket_reshard_per_bucket_ok_end_time,
               "bucket_reshard_per_bucket_ok_end_time",
               "Time of most recent reshard successful completion for this bucket");
  pcb->add_u64(l_rgw_bucket_reshard_per_bucket_failed_end_time,
               "bucket_reshard_per_bucket_failed_end_time",
               "Time of most recent reshard failed completion for this bucket");
  // 只记录成功任务的耗时样本。
  pcb->add_time_avg(l_rgw_bucket_reshard_per_bucket_ok_time_avg,
                    "bucket_reshard_per_bucket_ok_time_avg",
                    "Average time span to complete successful reshard for this bucket");
} // add_bucket_reshard_counters()

// 按完整桶键创建独立于全局汇总的重分片统计组。
std::shared_ptr<PerfCounters> create_bucket_reshard_counters(const std::string& name,
                                                             CephContext *cct)
{
  // 编号范围限定为单桶重分片指标。
  PerfCountersBuilder pcb(cct, name,
                          l_rgw_bucket_reshard_first, l_rgw_bucket_reshard_last);
  // 实例化前登记分片数、次数与时间类型。
  add_bucket_reshard_counters(&pcb);
  // 共享引用允许任务收尾阶段继续访问同一组指标。
  std::shared_ptr<PerfCounters> new_counters(pcb.create_perf_counters());
  // 将实例加入上下文集合供统一读取。
  cct->get_perfcounters_collection()->add(new_counters.get());
  return new_counters;
}

// 重分片任务启动时按桶获取统计引用。
std::shared_ptr<PerfCounters> get(const std::string& bucket_name,
                                  const std::string& tenant)
{
  // 关闭缓存只跳过单桶维度，全局组仍可更新。
  if (!bucket_reshard_counters_cache) {
    return nullptr;
  }
  // 先以桶名建立标签键。
  std::string key = ceph::perf_counters::key_create(rgw_bucket_reshard_counters_key,
                                                    {{"bucket", bucket_name}});
  // 有租户时补入租户，避免同名桶混计任务。
  if (!tenant.empty()) {
    key = ceph::perf_counters::key_insert(key, {{"tenant", tenant}});
  }
  // 缓存内部串行化同键的首次创建。
  return bucket_reshard_counters_cache->get(key);
}

}; // namespace rgw::bucket_reshard_counters


// 网关启动阶段先创建常驻指标，再按配置准备按需分配的缓存。
int rgw_perf_start(CephContext *cct)
{
  // 请求入口直接使用前端指针，须先完成注册。
  frontend_counters_init(cct);

  // 用户和桶分别配置缓存开关及目标条目数。
  bool user_counters_cache_enabled = cct->_conf.get_val<bool>("rgw_user_counters_cache");
  // 开启后才读取用户缓存容量。
  if (user_counters_cache_enabled) {
    uint64_t target_size = cct->_conf.get_val<uint64_t>("rgw_user_counters_cache_size");
    // 传入工厂函数，用户实际出现时才创建其指标。
    user_counters_cache = new PerfCountersCache(cct, target_size, create_rgw_op_counters);
  }

  // 桶缓存不依赖用户缓存是否启用。
  bool bucket_counters_cache_enabled = cct->_conf.get_val<bool>("rgw_bucket_counters_cache");
  // 启用后按桶维度单独限制缓存规模。
  if (bucket_counters_cache_enabled) {
    uint64_t target_size = cct->_conf.get_val<uint64_t>("rgw_bucket_counters_cache_size");
    // 两种标签缓存复用同一操作组工厂。
    bucket_counters_cache = new PerfCountersCache(cct, target_size, create_rgw_op_counters);
  }

  // 生命周期进度单独配置，避免为未启用的桶维度分配缓存。
  bool lc_counters_cache_enabled = cct->_conf.get_val<bool>("rgw_lc_counters_cache");
  // 开启时使用生命周期自己的容量配置。
  if (lc_counters_cache_enabled) {
    uint64_t target_size = cct->_conf.get_val<uint64_t>("rgw_lc_counters_cache_size");
    // 绑定生命周期工厂，避免误用操作组编号。
    rgw::lc_counters::lc_counters_cache = new PerfCountersCache(cct, target_size, rgw::lc_counters::create_lc_counters);
  }

  // 重分片缓存有独立开关。
  const bool bucket_reshard_counters_cache_enabled =
    cct->_conf.get_val<bool>("rgw_bucket_reshard_counters_cache");
  // 仅启用时读取目标条目数。
  if (bucket_reshard_counters_cache_enabled) {
    const uint64_t target_size =
      cct->_conf.get_val<uint64_t>("rgw_bucket_reshard_counters_cache_size");
    // 原位构造可选缓存并绑定重分片工厂。
    rgw::bucket_reshard_counters::bucket_reshard_counters_cache.emplace(
      cct,
      target_size,
      rgw::bucket_reshard_counters::create_bucket_reshard_counters);
  }

  // 全局操作组不受上述四个缓存开关限制。
  global_op_counters_init(cct);
  // 正常完成初始化时向启动方返回成功。
  return 0;
}

// 停止阶段撤销常驻组并释放四类缓存，裸指针删除后不会置空。
void rgw_perf_stop(CephContext *cct)
{
  // 停止路径要求前端组已成功建立。
  ceph_assert(perfcounter);
  // 先从集合移除，避免继续暴露即将释放的地址。
  cct->get_perfcounters_collection()->remove(perfcounter);
  delete perfcounter;
  // 全局操作组也必须完成过初始化。
  ceph_assert(global_op_counters);
  // 注销与销毁顺序同前端组。
  cct->get_perfcounters_collection()->remove(global_op_counters);
  delete global_op_counters;
  // 可选裸指针缓存关闭时为空，删除空指针无需额外分支。
  delete user_counters_cache;
  delete bucket_counters_cache;
  // 释放生命周期缓存时由各缓存项撤销注册。
  delete rgw::lc_counters::lc_counters_cache;
  // 重置可选对象，未构造过缓存时无需清理。
  rgw::bucket_reshard_counters::bucket_reshard_counters_cache.reset();
}
