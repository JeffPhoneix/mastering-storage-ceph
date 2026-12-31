// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <fmt/chrono.h>
#include <string.h>
#include <iostream>
#include <map>
#include <algorithm>
#include <tuple>
#include <functional>
#include <atomic>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/optional.hpp>

#include "include/scope_guard.h"
#include "include/function2.hpp"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/async/spawn_throttle.h"
#include "common/Formatter.h"
#include "common/containers.h"
#include "common/split.h"
#include <common/errno.h>
#include "include/random.h"
#include "cls/lock/cls_lock_client.h"
#include "rgw_perf_counters.h"
#include "rgw_asio_thread.h"
#include "rgw_common.h"
#include "rgw_bucket.h"
#include "rgw_bucket_layout.h"
#include "rgw_lc.h"
#include "rgw_string.h"
#include "rgw_sal.h"
#include "rgw_multi_del.h"
#include "rgw_multipart_meta_filter.h"
#include "rgw_bucket_logging.h"
#include "rgw_bucket_logging_types.h"

#include "fmt/format.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw_lifecycle


// 跨午夜的工作窗口按二十四小时展开。
constexpr int32_t hours_in_a_day = 24;
// 常规过期判断与响应头推算均按固定秒数折算一天。
constexpr int32_t secs_in_a_day = hours_in_a_day * 60 * 60;

using namespace std;

/*
 * Batching accumulator for LC counter updates.
 *
 * obj_scanned is touched only by the producer thread (the listing loop),
 * so it is non-atomic. All other staged counters are touched from worker
 * coroutines via record_*() and must be atomic.
 */
// 将同一次桶扫描的生产、完成和动作增量分开累计。
struct LCBatchCounters {
  // 借用外层持有的桶计数器，空指针关闭本批统计。
  PerfCounters* perf_counters;
  // 仅列举方累加尚未上报的目录项数。
  uint64_t obj_scanned{0};
  // 协程结束和主动丢弃的版本都计入待扣减数。
  std::atomic<uint64_t> obj_completed{0};
  // 记录当前数据版本过期成功次数。
  std::atomic<uint64_t> obj_expired{0};
  // 单独累计历史版本的过期成功数。
  std::atomic<uint64_t> obj_noncur_expired{0};
  // 两条删除标记清理路径共用此计数。
  std::atomic<uint64_t> obj_dm_expired{0};
  // 当前和历史版本迁移成功都汇入此项。
  std::atomic<uint64_t> obj_transitioned{0};
  // 仅累计已成功中止的上传。
  std::atomic<uint64_t> obj_mpu_aborted{0};
  // 每扫描多少项刷新一次，零只关闭周期刷新。
  uint64_t flush_threshold;

  // 外层持有计数器直至所有工作协程结束。
  LCBatchCounters(PerfCounters* pc, uint64_t threshold)
    : perf_counters(pc), flush_threshold(threshold) {}

  // 列举方每接纳一个目录项便暂存一次扫描。
  void increment_scanned() {
    if (!perf_counters) return;
    ++obj_scanned;
  }

  // 先累计完成量，统一刷新时再扣除待处理数。
  void decrement_pending() {
    if (!perf_counters) return;
    // 这里只传递数量，协程完成由工作池另行等待。
    obj_completed.fetch_add(1, std::memory_order_relaxed);
  }

  // 当前版本过期成功后登记一次动作。
  void record_expired() {
    if (!perf_counters) return;
    obj_expired.fetch_add(1, std::memory_order_relaxed);
  }

  // 历史版本实际删除成功后才记账。
  void record_noncur_expired() {
    if (!perf_counters) return;
    obj_noncur_expired.fetch_add(1, std::memory_order_relaxed);
  }

  // 标记删除单独统计，避免混入当前数据版本。
  void record_dm_expired() {
    if (!perf_counters) return;
    obj_dm_expired.fetch_add(1, std::memory_order_relaxed);
  }

  // 迁移路径走到成功收尾时累加。
  void record_transitioned() {
    if (!perf_counters) return;
    obj_transitioned.fetch_add(1, std::memory_order_relaxed);
  }

  // 中止上传失败或上传已消失都不增加此数。
  void record_mpu_aborted() {
    if (!perf_counters) return;
    obj_mpu_aborted.fetch_add(1, std::memory_order_relaxed);
  }

  // 将新扫描量同时计入累计值和待处理量。
  void flush_scanned() {
    if (!perf_counters) return;
    // 没有新增扫描时不改动两个外部计数。
    if (obj_scanned > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_scanned, obj_scanned);
      perf_counters->inc(l_rgw_lc_per_bucket_obj_pending, obj_scanned);
      // 清零后下一批只上报新的扫描增量。
      obj_scanned = 0;
    }
  }

  // 扣除已结束的任务，不要求每个任务都执行了动作。
  void flush_completed() {
    if (!perf_counters) return;
    // 原子取走该批完成量，交换后的新完成留给下次。
    uint64_t completed = obj_completed.exchange(0, std::memory_order_relaxed);
    if (completed > 0) {
      perf_counters->dec(l_rgw_lc_per_bucket_obj_pending, completed);
    }
  }

  // 分类别取走动作增量，各项之间没有统一快照。
  void flush_actions() {
    if (!perf_counters) return;
    uint64_t v;
    // 只将非零的当前版本过期增量写入桶计数器。
    if ((v = obj_expired.exchange(0, std::memory_order_relaxed)) > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_expired, v);
    }
    // 历史版本增量独立清零，避免重复上报。
    if ((v = obj_noncur_expired.exchange(0, std::memory_order_relaxed)) > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_noncur_expired, v);
    }
    // 清理标记的增量不抵扣待处理数。
    if ((v = obj_dm_expired.exchange(0, std::memory_order_relaxed)) > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_dm_expired, v);
    }
    // 两类迁移共用桶级迁移指标。
    if ((v = obj_transitioned.exchange(0, std::memory_order_relaxed)) > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_transitioned, v);
    }
    // 上传协程也可能在普通对象刷新后才完成。
    if ((v = obj_mpu_aborted.exchange(0, std::memory_order_relaxed)) > 0) {
      perf_counters->inc(l_rgw_lc_per_bucket_obj_mpu_aborted, v);
    }
  }
};

// 字符串次序与持久化桶状态的枚举值对应。
const char* LC_STATUS[] = {
      "UNINITIAL",
      "PROCESSING",
      "FAILED",
      "COMPLETE"
};

using namespace librados;

// 校验单条策略是否包含可识别的动作且时间条件相容。
bool LCRule::valid() const
{
  // 标识长度按字节计算，恰好达到上限仍可接受。
  if (id.length() > MAX_ID_LEN) {
    return false;
  }
  // 仅有过滤条件而没有任何动作的规则无效。
  else if(expiration.empty() && noncur_expiration.empty() &&
	  mp_expiration.empty() && !dm_expiration &&
          transitions.empty() && noncur_transitions.empty()) {
    return false;
  }
  // 三类过期条件分别拒绝非正天数和混用日期。
  else if (!expiration.valid() || !noncur_expiration.valid() ||
	   !mp_expiration.valid()) {
    return false;
  }
  // 当前版本的过期与当前版本迁移必须采用同一种时间表示。
  if (!transitions.empty()) {
    // 先把当前版本过期条件纳入累计检查。
    bool using_days = expiration.has_days();
    bool using_date = expiration.has_date();
    // 按目标类检查每个迁移条件并累积已用的时间形式。
    for (const auto& elem : transitions) {
      // 单项无效时无需继续比较跨动作约束。
      if (!elem.second.valid()) {
        return false;
      }
      using_days = using_days || elem.second.has_days();
      using_date = using_date || elem.second.has_date();
      // 即使日期和天数来自不同目标类也不能混用。
      if (using_days && using_date) {
        return false;
      }
    }
  }
  // 历史版本迁移只逐项校验，不加入上面的混用检查。
  for (const auto& elem : noncur_transitions) {
    if (!elem.second.valid()) {
      return false;
    }
  }

  return true;
}

// 填充并启用简单的按天过期规则，未重置其他已有条件。
void LCRule::init_simple_days_rule(std::string_view _id,
				   std::string_view _prefix, int num_days)
{
  id = _id;
  prefix = _prefix;
  char buf[32];
  // 天数按原始配置的文本格式保存，合法性另行校验。
  snprintf(buf, sizeof(buf), "%d", num_days);
  expiration.set_days(buf);
  set_enabled(true);
}

// 解析阶段先按标识收集原始规则，允许稍后统一查重。
void RGWLifecycleConfiguration::add_rule(const LCRule& rule)
{
  auto& id = rule.get_id(); // note that this will return false for groups, but that's ok, we won't search groups
  rule_map.insert(pair<string, LCRule>(id, rule));
}

// 把原始规则转换成按前缀查找的执行参数。
bool RGWLifecycleConfiguration::_add_rule(const LCRule& rule)
{
  lc_op op(rule.get_id());
  // 禁用规则也保留在索引中，分组执行时再排除。
  op.status = rule.is_enabled();
  // 未提供天数时保留零值供日期路径判断。
  if (rule.get_expiration().has_days()) {
    op.expiration = rule.get_expiration().get_days();
  }
  // 固定日期只在展开时解析一次。
  if (rule.get_expiration().has_date()) {
    op.expiration_date = ceph::from_iso_8601(rule.get_expiration().get_date());
  }
  // 历史版本的保留数随相对期限一起生效。
  if (rule.get_noncur_expiration().has_days()) {
    const auto& exp = rule.get_noncur_expiration();
    op.noncur_expiration = exp.get_days();
    op.newer_noncurrent = exp.get_newer();
  }
  // 未完成上传只展开按天计算的中止条件。
  if (rule.get_mp_expiration().has_days()) {
    op.mp_expiration = rule.get_mp_expiration().get_days();
  }
  // 删除标记开关可独立于当前版本期限生效。
  op.dm_expiration = rule.get_dm_expiration();
  // 同一规则可向多个目标类分阶段迁移。
  for (const auto &elem : rule.get_transitions()) {
    transition_action action;
    // 显式零天仍走相对时间路径。
    if (elem.second.has_days()) {
      action.days = elem.second.get_days();
    } else {
      // 未指定天数时保留负哨兵并尝试解析日期。
      action.date = ceph::from_iso_8601(elem.second.get_date());
    }
    // 比较对象当前类时用规范名称，索引仍使用原始名称。
    action.storage_class
      = rgw_placement_rule::get_canonical_storage_class(elem.first);
    op.transitions.emplace(elem.first, std::move(action));
  }
  // 历史迁移直接取天数，空串也转为零，因此不会沿用按日期判断的负哨兵。
  for (const auto &elem : rule.get_noncur_transitions()) {
    transition_action action;
    action.days = elem.second.get_days();
    action.date = ceph::from_iso_8601(elem.second.get_date());
    action.storage_class
      = rgw_placement_rule::get_canonical_storage_class(elem.first);
    op.noncur_transitions.emplace(elem.first, std::move(action));
  }
  std::string prefix;
  // 过滤器前缀非空时覆盖旧式规则前缀。
  if (rule.get_filter().has_prefix()){
    prefix = rule.get_filter().get_prefix();
  } else {
    prefix = rule.get_prefix();
  }
  const auto& filter = rule.get_filter();
  // 未指定标签则保持可选值为空，允许省去属性读取。
  if (filter.has_tags()){
    op.obj_tags = filter.get_tags();
  }
  // 显式零字节下界仍应排除空对象。
  if (filter.has_size_gt()) {
    op.size_gt = filter.get_size_gt();
  }
  // 上下界可独立存在，不能用零代表缺省。
  if (filter.has_size_lt()) {
    op.size_lt = filter.get_size_lt();
  }
  // 保存归档区选择位供普通对象扫描使用。
  op.rule_flags = filter.get_flags();
  // 多条同前缀规则共存，后续共用一次列举。
  prefix_map.emplace(std::move(prefix), std::move(op));
  return true;
}

// 请求重建配置时先校验，再分别填充两张索引表。
int RGWLifecycleConfiguration::check_and_add_rule(const LCRule& rule)
{
  // 动作或期限组合错误按无效参数返回。
  if (!rule.valid()) {
    return -EINVAL;
  }
  auto& id = rule.get_id();
  // 在原始表查重，允许不同标识共用相同前缀。
  if (rule_map.find(id) != rule_map.end()) {  //id shouldn't be the same 
    return -EINVAL;
  }
  // 标签过滤不能与独立删除标记清理或中止上传组合。
  if (rule.get_filter().has_tags() && (rule.get_dm_expiration() ||
				       !rule.get_mp_expiration().empty())) {
    return -ERR_INVALID_REQUEST;
  }
  // 先保存供持久化的原始配置。
  rule_map.insert(pair<string, LCRule>(id, rule));

  // 当前展开实现总返回真，若改为可失败，这里不会撤销原始表插入。
  if (!_add_rule(rule)) {
    return -ERR_INVALID_REQUEST;
  }
  return 0;
}

/* Formerly, this method checked for duplicate rules using an invalid
 * method (prefix uniqueness). */
// 配置级检查当前直接放行，重复标识在逐条加入时拒绝。
bool RGWLifecycleConfiguration::valid() 
{
  return true;
}

// 工作线程在允许的窗口扫描各分片，结束后等待下一轮。
void *RGWLC::LCWorker::entry() {
  do {
    // 空桶句柄表示不限定单个桶。
    std::unique_ptr<rgw::sal::Bucket> all_buckets; // empty restriction
    utime_t start = ceph_clock_now();
    // 窗口只决定本轮能否启动，桶内另算截止时间。
    if (should_work(start)) {
      // 记录本线程本轮的起点供判断遗留会话。
      lc_start_time = time(nullptr);
      ldpp_dout(dpp, 2) << "life cycle: start worker=" << ix << dendl;
      // 后台模式允许分片内继续领取后续桶。
      int r = lc->process(this, all_buckets, false /* once */);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: do life cycle process() returned error r="
			  << r << " worker=" << ix << dendl;
      }
      ldpp_dout(dpp, 2) << "life cycle: stop worker=" << ix << dendl;
      // 本轮复用的云目标信息不带入下一轮。
      cloud_targets.clear(); // clear cloud targets
    }
    // 收到退出请求后不再安排下一次休眠。
    if (lc->going_down())
      break;

    utime_t end = ceph_clock_now();
    // 以本轮结束时刻计算剩余等待秒数。
    int secs = schedule_next_start_time(start, end);
    utime_t next;
    next.set_from_double(end + secs);

    ldpp_dout(dpp, 5) << "schedule life cycle next start time="
		      << rgw_to_asctime(next) << " worker=" << ix << dendl;

    // 等待时释放线程互斥量，停机通知也使用这把锁。
    std::unique_lock l{lock};
    cond.wait_for(l, std::chrono::seconds(secs));
  // 超时或被唤醒后复查共享退出标志。
  } while (!lc->going_down());

  return NULL;
}

// 从驱动获取调度接口并构造本实例使用的分片名称。
void RGWLC::initialize(CephContext *_cct, rgw::sal::Driver* _driver) {
  cct = _cct;
  driver = _driver;
  // 管理器持有接口以便线程和配置请求访问同一调度存储。
  sal_lc = driver->get_lifecycle();
  max_objs = cct->_conf->rgw_lc_max_objs;
  // 分片数不能超过第一层取模可产生的不同值个数。
  if (max_objs > HASH_PRIME)
    max_objs = HASH_PRIME;

  obj_names = new string[max_objs];

  // 预生成与配置登记时一致的分片对象名。
  for (int i = 0; i < max_objs; i++) {
    obj_names[i] = lc_oid_prefix;
    char buf[32];
    snprintf(buf, 32, ".%d", i);
    obj_names[i].append(buf);
  }

#define COOKIE_LEN 16
  char cookie_buf[COOKIE_LEN + 1];
  // 配置变更与单桶收尾共用此管理器的随机标识。
  gen_rand_alphanumeric(cct, cookie_buf, sizeof(cookie_buf) - 1);
  cookie = cookie_buf;
}

// 工作线程退出后释放按分片号访问的名称数组。
void RGWLC::finalize()
{
  delete[] obj_names;
}

static inline std::ostream& operator<<(std::ostream &os, rgw::sal::LCEntry& ent) {
  os << "<ent: bucket=";
  os << ent.bucket;
  os << "; start_time=";
  os << rgw_to_asctime(utime_t(ent.start_time, 0));
  os << "; status=";
  os << LC_STATUS[ent.status];
  os << ">";
  return os;
}

// 按天判断是否到期，并可返回供多个动作比较的时间点。
static bool obj_has_expired(
  const DoutPrefixProvider *dpp, CephContext *cct, ceph::real_time mtime,
  int days, ceph::real_time *expire_time = nullptr)
{
  double timediff, cmp;
  utime_t base_time;
  // 常规模式按当天起点计算已经过去的时间。
  if (cct->_conf->rgw_lc_debug_interval <= 0) {
    /* Normal case, run properly */
    cmp = double(days) * secs_in_a_day;
    base_time = ceph_clock_now().round_to_day();
  } else {
    /* We're in debug mode; Treat each rgw_lc_debug_interval seconds as a day */
    cmp = double(days)*cct->_conf->rgw_lc_debug_interval;
    base_time = ceph_clock_now();
  }
  // 到期比较把修改时间先转换到整秒。
  auto tt_mtime = ceph::real_clock::to_time_t(mtime);
  timediff = base_time - tt_mtime;

  // 候选动作排序使用原时间加期限，不对结果按天取整。
  if (expire_time) {
    *expire_time = mtime + make_timespan(cmp);
  }

  ldpp_dout(dpp, 20) << __func__
		 << "(): mtime=" << mtime << " days=" << days
		 << " base_time=" << base_time << " timediff=" << timediff
		 << " cmp=" << cmp
		 << " is_expired=" << (timediff >= cmp) 
		 << dendl;

  // 刚好达到要求的秒数就算到期。
  return (timediff >= cmp);
}

// 在可能永久移除本地数据前核对版本保留期与法律保留。
static bool pass_object_lock_check(rgw::sal::Driver* driver, rgw::sal::Object* obj, const DoutPrefixProvider *dpp, optional_yield y)
{
  // 桶未启用对象锁时省去版本属性读取。
  if (!obj->get_bucket()->get_info().obj_lock_enabled()) {
    return true;
  }
  // 准备读取对应版本的锁定属性。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = obj->get_read_op();
  int ret = read_op->prepare(y, dpp);
  if (ret < 0) {
    // 对象不存在时放行检查，其他读取错误阻止动作。
    if (ret == -ENOENT) {
      return true;
    } else {
      return false;
    }
  } else {
    auto iter = obj->get_attrs().find(RGW_ATTR_OBJECT_RETENTION);
    // 有保留配置才需解码截止时间。
    if (iter != obj->get_attrs().end()) {
      RGWObjectRetention retention;
      try {
        decode(retention, iter->second);
      // 无法解析保留期时保守地阻止删除或云迁移。
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: failed to decode RGWObjectRetention"
			       << dendl;
        return false;
      }
      // 截止时间仍在未来就不能释放该版本。
      if (ceph::real_clock::to_time_t(retention.get_retain_until_date()) >
	  ceph_clock_now()) {
        return false;
      }
    }
    // 保留期已过仍需检查独立的法律保留开关。
    iter = obj->get_attrs().find(RGW_ATTR_OBJECT_LEGAL_HOLD);
    if (iter != obj->get_attrs().end()) {
      RGWObjectLegalHold obj_legal_hold;
      try {
        decode(obj_legal_hold, iter->second);
      // 法律保留状态不可读时同样拒绝操作。
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: failed to decode RGWObjectLegalHold"
			       << dendl;
        return false;
      }
      // 已启用的法律保留不依赖时间限制。
      if (obj_legal_hold.is_enabled()) {
        return false;
      }
    }
    return true;
  }
}

/**
 * Determines whether to use unordered listing for lifecycle processing.
 *
 * For buckets with low shard counts, ordered listing is preferred due to better
 * performance
 *
 * For buckets with high shard counts, unordered listing is preferred to avoid
 * excess OSD requests
 */
// 只有普通索引分片数严格超过阈值才允许无序列举。
static bool should_list_unordered(const rgw::bucket_index_layout_generation& current_index, uint64_t threshold) {
  return current_index.layout.type == rgw::BucketIndexType::Normal
    && rgw::num_shards(current_index.layout.normal) > threshold;
}

// 把存储层桶接口适配为生命周期列举数据源。
class BucketLister : public ILCBucketLister {

  // 借用桶扫描作用域内的桶句柄。
  rgw::sal::Bucket *bucket;
  // 用网关配置决定有序列举的分片阈值。
  CephContext *cct;
  // 将调用方上下文传给底层列举请求。
  const DoutPrefixProvider* dpp;

 public:

  // 后端依赖有效的桶和配置，构造时检查这两个前提。
  BucketLister(rgw::sal::Bucket *_bucket,
               CephContext *_cct,
               const DoutPrefixProvider *_dpp)
      : bucket{_bucket},
        cct{_cct},
        dpp{_dpp}
  {
    ceph_assert(bucket);
    ceph_assert(_cct);
  }

  // 返回由桶持有的名称视图。
  std::string_view get_bucket_name() const noexcept override {
    return bucket->get_name();
  }

  // 曾启用版本控制的桶需要列出版本链。
  bool bucket_versioned() const noexcept override {
    return bucket->versioned();
  }

  // 以当前生效的索引布局选择列举方式。
  bool allow_unordered() const noexcept override {
    auto threshold = cct->_conf.get_val<uint64_t>("rgw_lc_ordered_list_threshold");
    const auto& current_index = bucket->get_info().layout.current_index;
    return should_list_unordered(current_index, threshold);
  }

  // 让后端按传入游标填充目录项和截断标志。
  int list(rgw::sal::Bucket::ListParams& params,
           int max_entries,
           rgw::sal::Bucket::ListResults& results,
           optional_yield y) override {
    return bucket->list(dpp, params, max_entries, results, y);
  }
};

// 每条规则复制执行参数并借用桶扫描资源。
struct op_env {

  using LCWorker = RGWLC::LCWorker;

  // 同前缀各规则保留独立的条件副本。
  lc_op op;
  // 驱动提供区域信息、放置校验和通知接口。
  rgw::sal::Driver* driver;
  // 迁移时经工作线程复用已创建的云目标。
  LCWorker* worker;
  // 桶由外层扫描持有，供构造版本对象。
  rgw::sal::Bucket* bucket;
  // 只在前缀循环内借用列举器取快照，派发的规则副本可能比列举器活得更久。
  LCObjsLister& ol;

  // 复制参数但不接管驱动、线程和桶的所有权。
  op_env(lc_op& _op, rgw::sal::Driver* _driver, LCWorker* _worker,
	 rgw::sal::Bucket* _bucket, LCObjsLister& _ol)
    : op(_op), driver(_driver), worker(_worker), bucket(_bucket),
      ol(_ol) {}
}; /* op_env */

class LCRuleOp;

// 一次规则评估或执行使用一份临时对象上下文。
struct lc_op_ctx {
  // 使用当前存储驱动的运行配置。
  CephContext *cct;
  // 保存本次动作所需的规则环境副本。
  op_env env;
  // 目录项按值保存，避免依赖可被换出的结果页。
  rgw_bucket_dir_entry o;
  // 后继键用于判断删除标记是否遮住旧版本。
  boost::optional<std::string> next_key_name;
  // 同名历史版本按从新到旧的顺序编号。
  uint64_t num_noncurrent;
  // 历史版本被相邻新版本替代的时间。
  ceph::real_time effective_mtime;

  // 经驱动创建事件通知并查询区域组。
  rgw::sal::Driver* driver;
  // 通过所属桶解析版本键。
  rgw::sal::Bucket* bucket;
  // 绑定构造参数中的规则，调用期间来源环境须有效。
  lc_op& op; // ok--refers to expanded env.op
  // 引用来源列举器，动作判断使用已保存的版本信息。
  LCObjsLister& ol;

  // 独占本次检查或执行所访问的对象句柄。
  std::unique_ptr<rgw::sal::Object> obj;
  // 记录动作所属的调用上下文。
  const DoutPrefixProvider *dpp;
  // 评估阶段传空，执行阶段才累计动作。
  LCBatchCounters* batch_counters;

  // 查到的放置层由当前执行上下文持有。
  std::unique_ptr<rgw::sal::PlacementTier> tier;
  // 借用所属协程为该版本解码的标签。
  const RGWObjTags* cached_tags{nullptr};
  // 仅批量硬删除的中间项可以请求延后更新逻辑头。
  bool skip_update_olh{false};

  // 按目录项创建版本句柄并修正历史空版本的寻址方式。
  lc_op_ctx(op_env& env, rgw_bucket_dir_entry& o,
	    boost::optional<std::string> next_key_name,
	    uint64_t num_noncurrent,
	    ceph::real_time effective_mtime,
	    const DoutPrefixProvider *dpp,
            LCBatchCounters* batch_counters)
    : cct(env.driver->ctx()), env(env), o(o), next_key_name(next_key_name),
      num_noncurrent(num_noncurrent), effective_mtime(effective_mtime),
      driver(env.driver), bucket(env.bucket), op(env.op), ol(env.ol),
      dpp(dpp), batch_counters(batch_counters)
    {
      obj = bucket->get_object(o.key);
      /* once bucket versioning is enabled, the non-current entries with
       * instance empty should have instance set to "null" to be able
       * to correctly read its olh version entry.
       */
      // 显式指定空版本，避免把历史版本读成当前逻辑头。
      if (o.key.instance.empty() && bucket->versioned() && !o.is_current()) {
        rgw_obj_key& obj_key = obj->get_key();
        obj_key.instance = "null";
      }
    }

  // 只有已知后继键且同名时才判为仍有同名项。
  bool next_has_same_name(const std::string& key_name) {
    return (next_key_name && key_name.compare(
	      boost::get<std::string>(next_key_name)) == 0);
  }

}; /* lc_op_ctx */


// 按对象逻辑字节数检查规则的排他边界。
static bool pass_size_limit_checks(const DoutPrefixProvider *dpp,
                                   optional_yield y, lc_op_ctx& oc) {

  const auto& op = oc.op;
  // 无大小限制时无需解析删除标记的对象状态。
  if (op.size_gt || op.size_lt) {
    // the listing entry describes this exact version, and its accounted_size
    // is the object size that ListObjects reports, not the compressed or
    // encrypted size on disk
    uint64_t size = oc.o.meta.accounted_size;

    // 删除标记沿用按原始键跟随逻辑头的取值方式。
    if (oc.o.is_delete_marker()) {
      // a delete marker has no size of its own. preserve the existing
      // behavior of loading its key with follow_olh=true, which only follows
      // the OLH when the instance is empty:
      //
      // - current versioned delete marker: the instance is set, so there is
      //   no head object and the size is 0
      // - noncurrent versioned delete marker: same; the size is 0
      // - current null delete marker: the OLH points to the delete marker, so
      //   the load fails and the rule doesn't match
      // - noncurrent null delete marker: the OLH resolves to the current
      //   version, so the delete marker is sized using that version
      std::unique_ptr<rgw::sal::Object> obj = oc.bucket->get_object(oc.o.key);
      int ret = obj->load_obj_state(dpp, y, true);
      // 无法取得大小时不能断言满足过滤条件。
      if (ret < 0) {
        return false;
      }
      size = obj->get_size();
    }

    // 任一已设置的边界取等都不匹配。
    return (!op.size_gt || size > *op.size_gt) &&
           (!op.size_lt || size < *op.size_lt);
  } /* require size check */

  return true;
}

// 后台通知使用固定发起者标识。
static std::string lc_id = "rgw lifecycle";
// 生命周期任务没有对应的前台请求号。
static std::string lc_req_id = "0";

// 为已执行的动作预留并提交事件，失败只影响通知。
static void send_notification(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              rgw::sal::Driver* driver,
                              rgw::sal::Object* obj,
                              rgw::sal::Bucket* bucket,
                              const std::string& etag,
                              uint64_t size,
                              const std::string& version_id,
                              const rgw::notify::EventTypeList& event_types) {
  // notification supported only for RADOS driver for now
  // 事件按桶租户、对象和动作类型选择通知目标。
  auto notify = driver->get_notification(
      dpp, obj, nullptr, event_types, bucket, lc_id,
      const_cast<std::string&>(bucket->get_tenant()), lc_req_id, y);

  // 预留失败就结束通知路径，不尝试提交。
  int ret = notify->publish_reserve(dpp, nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: notify publish_reserve failed, with error: "
                      << ret << " for lc object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
    return;
  }
  // 提交时带上动作前保留的对象版本和内容标识。
  ret = notify->publish_commit(dpp, size, ceph::real_clock::now(), etag,
                               version_id);
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: notify publish_commit failed, with error: "
                      << ret << " for lc object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
  }
}

// Op names used in records for LC-driven actions.
// 对象过期与分层后清理都使用此桶日志操作名。
static const std::string lifecycle_delete_object_op = "LIFECYCLE.DELETE.OBJECT";
// 中止未完成上传使用独立的日志操作名。
static const std::string lifecycle_delete_upload_op = "LIFECYCLE.DELETE.UPLOAD";

// LC has no req_state, so the source bucket's owner stands in as the
// identity for the log-bucket write permission check.
// 将生命周期操作交给桶日志接口异步记录。
static void send_log_record(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            rgw::sal::Driver* driver,
                            rgw::sal::Object* obj,
                            rgw::sal::Bucket* bucket,
                            const std::string& etag,
                            uint64_t size,
                            const std::string& version_id,
                            const std::string& op_name,
                            rgw::bucketlogging::LoggingType logging_type) {
  rgw::bucketlogging::record_input input;
  input.bucket = bucket;
  // 后台操作按桶所有者填写日志身份。
  input.user_or_account = to_string(bucket->get_owner());
  input.time = ceph::coarse_real_time::clock::now();
  input.version_id = version_id;

  // 采用调用方选择的日志类型，返回值不代表异步写入已经完成。
  const int ret = rgw::bucketlogging::log_record(
      driver,
      logging_type,
      obj, input, op_name, etag, size, dpp, y,
      /*async_completion=*/true,
      /*log_source_bucket=*/false,
      /*bucket_deleted=*/ false);
  // 日志提交错误不回滚已执行的对象动作。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "WARNING: bucket logging failed for lc object: "
                      << obj->get_name() << " op: " << op_name
                      << " ret: " << ret << dendl;
  }
}

/* do all zones in the zone group process LC? */
// 根据各区的层类型判断能否省去 FLAG_LOG_OP，与单独提交的桶访问日志无关。
static bool zonegroup_lc_check(const DoutPrefixProvider *dpp, rgw::sal::Zone* zone)
{
  auto& zonegroup = zone->get_zonegroup();
  std::list<std::string> ids;
  int ret = zonegroup.list_zones(ids);
  // 区域列表不可读时保留记录操作的路径。
  if (ret < 0) {
    return false;
  }

  // 只要有一个区域不满足条件就不能省略日志。
  return std::all_of(ids.begin(), ids.end(), [&](const auto& id) {
    std::unique_ptr<rgw::sal::Zone> zone;
    ret = zonegroup.get_zone_by_id(id, &zone);
    // 查询任一区域失败也不能推定它会自行执行规则。
    if (ret < 0) {
      return false;
    }
    const auto& tier_type = zone->get_tier_type();
    ldpp_dout(dpp, 20) << "checking zone tier_type=" << tier_type << dendl;
    // 这里按层类型判断能力，未检查远端线程是否正在运行。
    return (tier_type == "rgw" || tier_type == "archive" || tier_type == "");
  });
}

// 按版本键执行过期删除，成功后才发送事件和可选桶日志。
static int remove_expired_obj(const DoutPrefixProvider* dpp,
                              optional_yield y, lc_op_ctx& oc,
                              bool remove_indeed,
                              const rgw::notify::EventTypeList& event_types,
                              boost::optional<const std::string&> log_op_name = boost::none) {
  int ret{0};
  auto& driver = oc.driver;
  auto& bucket_info = oc.bucket->get_info();
  auto& o = oc.o;
  auto obj_key = o.key;
  auto& meta = o.meta;
  // 在重写删除目标前保存原版本号供事件和日志使用。
  auto version_id = obj_key.instance; // deep copy, so not cleared below

  /* per discussion w/Daniel, Casey,and Eric, we *do need*
   * a new sal object handle, based on the following decision
   * to clear obj_key.instance--which happens in the case
   * where a delete marker should be created */
  // 要生成删除标记时清除实例，按逻辑对象名删除。
  if (!remove_indeed) {
    obj_key.instance.clear();
  // 真正删除空实例时显式寻址空版本。
  } else if (obj_key.instance.empty()) {
    obj_key.instance = "null";
  }

  string etag;
  // 用修正后的键另取句柄，保留上下文内原始版本。
  auto obj = oc.bucket->get_object(obj_key);
  ret = obj->load_obj_state(dpp, y, true);
  if (ret < 0) {
    /* for delete markers, we expect load_obj_state() to "fail"
     * with -ENOENT */
    // 仅删除标记允许状态读取返回对象不存在。
    if (! (o.is_delete_marker() &&
	   (ret == -ENOENT))) {
      ldpp_dout(oc.dpp, 0) <<
	fmt::format("ERROR: get_obj_state() failed in {} for object k={} error r={}",
		    __func__, oc.o.key.to_string(), ret) << dendl;
      return ret;
    }
  }

  auto have_notify = !event_types.empty();
  // etag is needed for both notifications and bucket-logging records
  // 没有通知和桶日志需求时无需提取内容标识。
  if (have_notify || log_op_name) {
    auto attrset = obj->get_attrs();
    auto iter = attrset.find(RGW_ATTR_ETAG);
    if (iter != attrset.end()) {
      etag = rgw_bl_str(iter->second);
    }
  }
  auto size = obj->get_size();

  // 删除操作继承桶的版本控制状态。
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op
    = obj->get_delete_op();
  del_op->params.versioning_status
    = obj->get_bucket()->get_info().versioning_status();
  // 对象所有者来自目录项，桶所有者来自桶信息。
  del_op->params.obj_owner.id = rgw_user{meta.owner};
  del_op->params.obj_owner.display_name = meta.owner_display_name;
  del_op->params.bucket_owner = bucket_info.owner;
  // 传入列举时的修改时间作为删除条件，后端按实例解链时未使用该字段。
  del_op->params.unmod_since = meta.mtime;

  // 创建标记总请求记日志，硬删除先查区域组，实际写数据日志还取决于本区配置。
  uint32_t flags = (!remove_indeed || !zonegroup_lc_check(dpp, oc.driver->get_zone()))
                   ? rgw::sal::FLAG_LOG_OP : 0;
  // 仅硬删除可按批次调度指示延后更新逻辑头。
  if (remove_indeed && oc.skip_update_olh) {
    flags |= rgw::sal::FLAG_SKIP_UPDATE_OLH;
  }
  // 存储层可能在版本变更后写数据日志失败，负值不能证明对象未变更。
  ret =  del_op->delete_obj(dpp, y, flags);
  // 删除失败直接保留错误，不进入成功通知路径。
  if (ret < 0) {
    ldpp_dout(dpp, 1) <<
      fmt::format("ERROR: {} failed, with error: {}", __func__, ret) << dendl;
  } else {
    // 云迁移后的本地清理可以传空事件列表。
    if (have_notify) {
      send_notification(dpp, y, driver, obj.get(), oc.bucket, etag, size,
			version_id, event_types);
    }
    // 指定操作名才追加日志，日志结果不改变删除返回值。
    if (log_op_name) {
      send_log_record(dpp, y, driver, obj.get(), oc.bucket, etag, size,
                      version_id, *log_op_name,
                      rgw::bucketlogging::LoggingType::Journal);
    }
  }

  return ret;

} /* remove_expired_obj */

// 规则动作先参与到期时间比较，胜出后再执行。
class LCOpAction {
public:
  virtual ~LCOpAction() {}

  // 返回真时具体动作需提供可比较的生效时间。
  virtual bool check(lc_op_ctx& oc, ceph::real_time *exp_time, const DoutPrefixProvider *dpp, optional_yield y) {
    return false;
  }

  /* called after check(). Check should tell us whether this action
   * is applicable. If there are multiple actions, we'll end up executing
   * the latest applicable action
   * For example:
   *   one action after 10 days, another after 20, third after 40.
   *   After 10 days, the latest applicable action would be the first one,
   *   after 20 days it will be the second one. After 21 days it will still be the
   *   second one. So check() should return true for the second action at that point,
   *   but should_process() if the action has already been applied. In object removal
   *   it doesn't matter, but in object transition it does.
   */
  // 默认允许执行，迁移可在胜出后排除目标类已相同的情况。
  virtual bool should_process() {
    return true;
  }

  // 默认动作没有存储副作用。
  virtual int process(lc_op_ctx& oc, optional_yield y) {
    return 0;
  }

  /*
   * True for actions that always hard-delete (remove_indeed=true).
   * Used to route deletes through rgw::multi_delete::dispatch()
   * so redundant OLH updates can be skipped. CurrentExpiration
   * is excluded because on versioned buckets it creates a delete
   * marker rather than hard-deleting.
   */
  // 只有保证按实例硬删除的实现才覆盖此分类。
  virtual bool is_delete() const {
    return false;
  }

  friend class LCOpRule;
}; /* LCOpAction */

// 过滤器在确定候选动作后决定能否执行。
class LCOpFilter {
public:
virtual ~LCOpFilter() {}
  // 缺省过滤器不放行任何对象。
  virtual bool check(const DoutPrefixProvider *dpp, lc_op_ctx& oc, optional_yield y) {
    return false;
  }
}; /* LCOpFilter */

// 将一条执行规则与当前目录项的版本位置绑定。
class LCOpRule {
  friend class LCOpAction;

  // 保存规则参数和所属桶的借用句柄。
  op_env env;
  // 在列举推进前保存后继名称。
  boost::optional<std::string> next_key_name;
  // 保留当前目录项在历史版本中的序号。
  uint64_t num_noncurrent;
  // 记录前一条目录项的修改时间供历史动作使用。
  ceph::real_time effective_mtime;

  // 规则副本通过共享指针复用过滤器。
  std::vector<shared_ptr<LCOpFilter> > filters; // n.b., sharing ovhd
  // 复制规则时动作实例也会共享，评估结果指针依赖其寿命。
  std::vector<shared_ptr<LCOpAction> > actions;

public:
  // 先保存环境，候选动作另由构建步骤生成。
  LCOpRule(op_env& _env) : env(_env) {}

  // 供同一版本的规则合并标签读取。
  bool needs_tags() const {
    return env.op.obj_tags != boost::none;
  }

  // 返回原条件供协程预筛标签。
  const lc_op& get_op() const {
    return env.op;
  }

  // 取入组时保存的后继信息，不再推进列举器。
  boost::optional<std::string> get_next_key_name() {
    return next_key_name;
  }

  // 返回该规则持有的候选动作集合。
  std::vector<shared_ptr<LCOpAction>>& get_actions() {
    return actions;
  }

  // 按配置组合过滤器与候选动作。
  void build();
  // 在复制规则入组前更新当前位置快照。
  void update();

  // 返回规则持有的胜出动作，空指针表示无需执行。
  LCOpAction* evaluate(rgw_bucket_dir_entry& o,
		       const DoutPrefixProvider *dpp,
		       const RGWObjTags* cached_tags,
		       optional_yield y);
  // 用新上下文执行已选动作并传入逻辑头更新策略。
  int execute(LCOpAction& action,
	      rgw_bucket_dir_entry& o,
	      const DoutPrefixProvider *dpp,
	      LCBatchCounters* batch_counters,
	      const RGWObjTags* cached_tags,
	      bool skip_update_olh,
	      optional_yield y);
  // 直接处理单项时连贯完成选择和执行。
  int process(rgw_bucket_dir_entry& o, const DoutPrefixProvider *dpp,
              LCBatchCounters* batch_counters, optional_yield y,
              const RGWObjTags* cached_tags = nullptr);
}; /* LCOpRule */

// 工作线程借用管理器和配置，序号用来区分同实例线程。
RGWLC::LCWorker::LCWorker(const DoutPrefixProvider* dpp, CephContext *cct,
			  RGWLC *lc, int ix)
  : dpp(dpp), cct(cct), lc(lc), ix(ix)
{
}

// 单次模式忽略时间预算，常规模式超过截止秒才停止。
static inline bool worker_should_stop(time_t stop_at, bool once)
{
  return !once && stop_at < time(nullptr);
}

// 按前缀共享上传元数据列举，再为每次上传调度中止检查。
int RGWLC::handle_multipart_expiration(rgw::sal::Bucket* target,
				       const multimap<string, lc_op>& prefix_map,
				       ceph::async::spawn_throttle& workpool,
				       boost::asio::yield_context yield,
				       LCWorker* worker, LCBatchCounters* batch_counters,
				       time_t stop_at, bool once)
{
  int ret;
  rgw::sal::Bucket::ListParams params_base;
  rgw::sal::Bucket::ListResults results;
  // 上传按元数据项列举，不遍历对象历史版本。
  params_base.list_versions = false;
  /* lifecycle processing does not depend on total order, so can
   * take advantage of unordered listing optimizations--such as
   * operating on one shard at a time */

  uint64_t threshold = cct->_conf.get_val<uint64_t>("rgw_lc_ordered_list_threshold");

  const auto& current_index = target->get_info().layout.current_index;
  // 复用普通对象的分片阈值选择列举顺序。
  params_base.allow_unordered = should_list_unordered(current_index, threshold);

  // 限定分段上传命名空间并过滤掉各数据分段。
  params_base.ns = RGW_OBJ_NS_MULTIPART;
  params_base.access_list_filter = MultipartMetaFilter;

  // 每个上传协程依次对同前缀的规则调用此检查。
  auto pf = [this, target, batch_counters] (optional_yield y, const lc_op& rule,
                            const rgw_bucket_dir_entry& obj) {
    int ret{0};

    // 以上传元数据修改时间为起点，只尝试中止已到期上传。
    if (obj_has_expired(this, cct, obj.meta.mtime, rule.mp_expiration)) {
      rgw_obj_key key(obj.key);
      // 从元数据键解析上传句柄，并另取对象供日志和通知使用。
      auto mpu = target->get_multipart_upload(key.name);
      auto sal_obj = target->get_object(key);

      string etag;
      // 中止前读取对象状态，失败则跳过本条规则。
      ret = sal_obj->load_obj_state(this, y, true);
      if (ret < 0) {
	return ret;
      }
      bufferlist bl;
      // 先保存内容标识和大小，避免中止后再读已删除的元数据。
      if (sal_obj->get_attr(RGW_ATTR_ETAG, bl)) {
        etag = rgw_bl_str(bl);
      }
      auto size = sal_obj->get_size();

      // take the completion's lock, as AbortMultipartUpload does. a
      // completion that holds it may have written a head over these parts
      // 标明上传元对象位于额外数据池，RADOS 用它与完成请求竞争同一把锁。
      auto meta_obj = mpu->get_meta_obj();
      meta_obj->set_in_extra_data(true);
      // 上传锁的租期按秒配置，与生命周期分片锁分开。
      const ceph::timespan dur = std::chrono::seconds(
        cct->_conf.get_val<int64_t>("rgw_mp_lock_max_time"));
      // 完成上传和主动中止也使用这个序列化名称。
      auto serializer = meta_obj->get_serializer(this, y, "RGWCompleteMultipart");
      ret = serializer->try_lock(this, dur, y);
      // 本次未取得上传锁就退出，不在协程内等待重试。
      if (ret < 0) {
        ldpp_dout(this, 5) << "not aborting multipart upload " << obj.key
            << " now, its lock is held or gone, ret=" << ret << dendl;
        return ret;
      }
      // 序列化器返回成功才尝试中止，DBStore 在此只设置本地标志。
      ret = mpu->abort(this, cct, y);
      // 中止返回后先尝试解锁，解锁结果不覆盖中止结果。
      serializer->unlock(this, y);
      // 只有中止成功才发布事件并记录标准桶日志。
      if (ret == 0) {
        const auto event_type = rgw::notify::ObjectExpirationAbortMPU;
        send_notification(this, y, driver, sal_obj.get(), target, etag, size,
                          obj.key.instance, {event_type});
        send_log_record(this, y, driver, sal_obj.get(), target, etag, size,
                        obj.key.instance, lifecycle_delete_upload_op,
                        rgw::bucketlogging::LoggingType::Standard);
        // 全局计数立即更新，桶级计数先进入批次。
        if (perfcounter) {
          perfcounter->inc(l_rgw_lc_abort_mpu, 1);
        }
        if (batch_counters) {
          batch_counters->record_mpu_aborted();
        }
      } else {
        // 上传已不存在与其他中止错误仅在日志级别上区分。
        if (ret == -ERR_NO_SUCH_UPLOAD) {
          ldpp_dout(this, 5) << "ERROR: abort_multipart_upload failed, ret="
              << ret << ", meta:" << obj.key << dendl;
        } else {
          ldpp_dout(this, 0) << "ERROR: abort_multipart_upload failed, ret="
              << ret << ", meta:" << obj.key << dendl;
        }
      } /* abort failed */
    }   /* expired */

    return ret;
  };

  /*
   * mpu_count tracks total objects for the modulo flush pattern;
   * obj_scanned resets on each flush so it can't be used for modulo.
   */
  uint64_t mpu_count = 0;
  // 与普通目录项共用同一个按扫描数刷新的阈值。
  uint64_t batch_threshold = batch_counters->flush_threshold;

  // Flush counters on all exit paths
  // 离开上传列举时先结算已有增量，在途结果由桶级守卫再收集。
  auto flush_guard = make_scope_guard(
    [batch_counters]
      {
        batch_counters->flush_scanned();
        batch_counters->flush_completed();
        batch_counters->flush_actions();
      }
    );

  // 上传分组只看启用状态和中止天数，未调用普通对象路径的区域检查。
  std::map<std::string, std::vector<const lc_op*>> grouped_mp_ops;
  for (auto& prefix_entry : prefix_map) {
    // 禁用规则和缺少正中止天数的规则不参与本次列举。
    if (!prefix_entry.second.status || prefix_entry.second.mp_expiration <= 0) {
      continue;
    }
    grouped_mp_ops[prefix_entry.first].push_back(&prefix_entry.second);
  }

  // 相同前缀只列举一次，不同前缀各自维护游标。
  for (auto prefix_iter = grouped_mp_ops.begin(); prefix_iter != grouped_mp_ops.end();
       ++prefix_iter) {

    // 时间预算用尽按正常结束返回，不再启动下个前缀。
    if (worker_should_stop(stop_at, once)) {
      ldpp_dout(this, 5) << __func__ << " interval budget EXPIRED worker="
		     << worker->ix << " bucket=" << target->get_name()
		     << dendl;
      return 0;
    }

    // 从基础参数复制出独立的前缀请求，避免沿用上组游标。
    rgw::sal::Bucket::ListParams params = params_base;
    params.prefix = prefix_iter->first;
    do {
      auto offset = 0;
      results.objs.clear();
      // 每页最多取一千项，存储层通过请求参数回填续列位置。
      ret = target->list(this, params, 1000, results, yield);
      if (ret < 0) {
          // 对象不存在视为结束，其他列举错误返回桶级调用者。
          if (ret == (-ENOENT))
            return 0;
          ldpp_dout(this, 0) << "ERROR: driver->list_objects():" <<dendl;
          return ret;
      }

      // 协程复制目录项和规则指针数组，指针指向的桶配置保留到外层等待结束。
      for (auto obj_iter = results.objs.begin(); obj_iter != results.objs.end(); ++obj_iter, ++offset) {
        const auto obj = *obj_iter;
        workpool.spawn([pf, ops = prefix_iter->second, obj, batch_counters]
                       (boost::asio::yield_context yield) mutable {
            // 同一上传依次检查各规则，单次中止错误不会终止整桶。
            for (auto* op : ops) {
              pf(yield, *op, obj);
            }
            // 多条规则共用一个待处理名额，只在循环结束后扣一次。
            batch_counters->decrement_pending();
          });

        // 扫描计数按上传项累计，与匹配的规则数无关。
        batch_counters->increment_scanned();
        mpu_count++;

        /*
         * Flush counters every batch_threshold multipart objects.
         * Flush scanned first, then completed; obj_scanned is incremented
         * synchronously above before any worker decrement, so
         * obj_scanned >= obj_completed always holds at flush time.
         */
        // 总扫描数达到阈值倍数才依次刷新扫描、完成和动作量。
        if (batch_threshold > 0 && (mpu_count % batch_threshold) == 0) {
          batch_counters->flush_scanned();
          batch_counters->flush_completed();
          batch_counters->flush_actions();
        }

        // 停机只阻止继续投递，外层仍等待已提交的任务。
        if (going_down()) {
          return 0;
        }
      } /* for objs */

      // 此处在页循环结束后检查本页项数是否为一百的倍数。
      if ((offset % 100) == 0) {
        if (worker_should_stop(stop_at, once)) {
          ldpp_dout(this, 5) << __func__ << " interval budget EXPIRED worker="
                             << worker->ix << " bucket=" << target->get_name()
                             << dendl;
          return 0;
        }
      }
    // 后端仍报告截断时沿用当前前缀的请求继续取页。
    } while(results.is_truncated);
  } /* for grouped_mp_ops */

  return 0;
} /* RGWLC::handle_multipart_expiration */

// 通过对象读操作单独读取标签属性。
static int read_obj_tags(const DoutPrefixProvider *dpp, rgw::sal::Object* obj, bufferlist& tags_bl, optional_yield y)
{
  std::unique_ptr<rgw::sal::Object::ReadOp> rop = obj->get_read_op();

  return rop->get_attr(dpp, RGW_ATTR_TAGS, tags_bl, y);
}

/*
 * Fetch and decode object tags. Returns a pointer into buf on success,
 * or nullptr if the object is a delete marker, has no tags, or on error.
 */
// 为当前版本的多条规则共用一次标签解码结果。
static const RGWObjTags* fetch_obj_tags(
    const DoutPrefixProvider* dpp, rgw::sal::Bucket* bucket,
    const rgw_bucket_dir_entry& obj,
    boost::optional<RGWObjTags>& buf, optional_yield y)
{
  // 删除标记不按普通对象读取标签。
  if (obj.is_delete_marker()) return nullptr;

  rgw_obj_key key = obj.key;
  // 历史空版本必须显式指定实例才能读到自身标签。
  if (key.instance.empty() && bucket->versioned() && !obj.is_current())
    key.instance = "null";

  bufferlist bl;
  auto o = bucket->get_object(key);
  // 读取失败和无标签都返回空指针，调用方跳过依赖标签的规则。
  if (read_obj_tags(dpp, o.get(), bl, y) != 0)
    return nullptr;

  try {
    // 在调用方持有的缓冲区内构造标签集，返回指针随缓冲区失效。
    buf.emplace();
    auto it = bl.cbegin();
    buf->decode(it);
    return &*buf;
  // 解码异常时不暴露部分解析的标签。
  } catch (buffer::error&) {
    return nullptr;
  }
}

// 普通扫描只接纳已启用且具有非上传动作的规则。
static bool is_valid_op(const lc_op& op)
{
      return (op.status &&
              (op.expiration > 0
               || op.expiration_date
               || op.noncur_expiration > 0
               || op.dm_expiration
               || !op.transitions.empty()
               || !op.noncur_transitions.empty()));
}

// 归档区与其他区域使用互斥的规则集合。
static bool zone_check(const lc_op& op, rgw::sal::Zone* zone)
{

  // 归档区只执行显式带归档标志的规则。
  if (zone->get_tier_type() == "archive") {
    return (op.rule_flags & uint32_t(LCFlagType::ArchiveZone));
  } else {
    // 其他区域排除归档专用规则。
    return (! (op.rule_flags & uint32_t(LCFlagType::ArchiveZone)));
  }
}

// 判断规则标签是否为对象标签的子集。
static inline bool has_all_tags(const lc_op& rule_action,
				const RGWObjTags& object_tags)
{
  // 此函数要求规则有标签，无标签条件由调用方绕过。
  if(! rule_action.obj_tags)
    return false;
  // 对象标签总数不足时必然无法满足所有键值。
  if(object_tags.count() < rule_action.obj_tags->count())
    return false;
  size_t tag_count = 0;
  // 遍历对象标签，允许规则未要求的额外键。
  for (const auto& tag : object_tags.get_tags()) {
    const auto& rule_tags = rule_action.obj_tags->get_tags();
    const auto& iter = rule_tags.find(tag.first);
    if(iter == rule_tags.end())
        continue;
    // 键和值都匹配才算满足一个条件。
    if(iter->second == tag.second)
    {
      tag_count++;
    }
  /* all tags in the rule appear in obj tags */
  }
  return tag_count == rule_action.obj_tags->count();
}

// 用输出参数表示跳过，用返回码区分解码失败。
static int check_tags(const DoutPrefixProvider *dpp, lc_op_ctx& oc, bool *skip, optional_yield y)
{
  auto& op = oc.op;

  // 有标签条件时先假定不匹配，完整验证后才放行。
  if (op.obj_tags != boost::none) {
    *skip = true;

    // 已有预取结果时直接复用，避免重复发起属性请求。
    if (oc.cached_tags) {
      // 不匹配属于正常跳过，返回零且保留跳过标志。
      if (! has_all_tags(op, *oc.cached_tags)) {
        ldpp_dout(oc.dpp, 20) << __func__ << "() skipping obj " << oc.obj
			<< " as tags do not match in rule: "
			<< op.id << dendl;
        return 0;
      }

      *skip = false;
      return 0;
    }

    bufferlist tags_bl;
    // 未提供缓存的调用路径按当前版本重新读标签。
    int ret = read_obj_tags(dpp, oc.obj.get(), tags_bl, y);
    // 读失败也保留跳过标志，缺少属性无需输出错误。
    if (ret < 0) {
      if (ret != -ENODATA) {
        ldpp_dout(oc.dpp, 5) << "ERROR: read_obj_tags returned r="
			 << ret << dendl;
      }
      return 0;
    }
    RGWObjTags dest_obj_tags;
    try {
      auto iter = tags_bl.cbegin();
      dest_obj_tags.decode(iter);
    // 标签格式损坏按输入输出错误交给过滤器。
    } catch (buffer::error& err) {
      ldpp_dout(oc.dpp,0) << "ERROR: caught buffer::error, couldn't decode TagSet"
		      << dendl;
      return -EIO;
    }

    // 现读结果也必须满足全部标签条件。
    if (! has_all_tags(op, dest_obj_tags)) {
      ldpp_dout(oc.dpp, 20) << __func__ << "() skipping obj " << oc.obj
			<< " as tags do not match in rule: "
			<< op.id << dendl;
      return 0;
    }
  }
  // 无标签限制或所有条件吻合才清除跳过标志。
  *skip = false;
  return 0;
}

// 将标签检查结果转换为规则过滤器的放行条件。
class LCOpFilter_Tags : public LCOpFilter {
public:
  // 删除标记和普通对象采用不同的标签判断。
  bool check(const DoutPrefixProvider *dpp, lc_op_ctx& oc, optional_yield y) override {
    auto& o = oc.o;

    // 删除标记没有自身标签，直接放行到动作判断结果。
    if (o.is_delete_marker()) {
      return true;
    }

    bool skip;

    // 对普通对象同时检查错误码和跳过标志。
    int ret = check_tags(dpp, oc, &skip, y);
    // 检查出错时拒绝该动作，不把错误传成桶级失败。
    if (ret < 0) {
      if (ret == -ENOENT) {
        return false;
      }
      ldpp_dout(oc.dpp, 0) << "ERROR: check_tags on obj=" << oc.obj
		       << " returned ret=" << ret << dendl;
      return false;
    }

    // 返回真表示对象可以执行已选动作。
    return !skip;
  };
};

// 当前版本过期既可能移除对象，也可能生成或清理删除标记。
class LCOpAction_CurrentExpiration : public LCOpAction {
public:
  LCOpAction_CurrentExpiration(op_env& env) {}

  // 按版本身份、后继键、期限和大小筛选当前项。
  bool check(lc_op_ctx& oc, ceph::real_time *exp_time, const DoutPrefixProvider *dpp, optional_yield y) override {
    auto& o = oc.o;
    // 历史版本交给独立的过期动作。
    if (!o.is_current()) {
      ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			<< ": not current, skipping"
			<< dendl;
      return false;
    }
    // 当前项若为删除标记，先确认清理后不会暴露旧版本。
    if (o.is_delete_marker()) {
      // 截断页尾的保守同名结果也会阻止本次清理。
      if (oc.next_has_same_name(o.key.name)) {
        ldpp_dout(dpp, 7) << __func__ << "(): dm-check SAME: key=" << o.key
                          << " next_key_name: %%" << *oc.next_key_name << "%%"
                          << dendl;
        return false;
      }

      ldpp_dout(dpp, 7) << __func__ << "(): dm-check DELE: key=" << o.key
                        << dendl;

      // go on to compare mtime, size, etc
    }

    auto& mtime = o.meta.mtime;
    bool is_expired;
    auto& op = oc.op;
    // 没有正天数时必须提供可用的固定日期。
    if (op.expiration <= 0) {
      if (!op.expiration_date) {
        ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			  << ": no expiration set in rule, skipping"
			  << dendl;
        return false;
      }
      // 绝对日期既决定是否到期也用于动作排序。
      is_expired = ceph_clock_now() >=
	ceph::real_clock::to_time_t(*op.expiration_date);
      *exp_time = *op.expiration_date;
    } else {
      // 相对期限从当前版本自身修改时间算起。
      is_expired = obj_has_expired(dpp, oc.cct, mtime, op.expiration, exp_time);
    }

    // 到期还需通过排他大小限制。
    auto size_check_p = pass_size_limit_checks(dpp, y, oc);

    ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key << ": is_expired="
		       << (int)is_expired << " size_check_p: "
		       << size_check_p << dendl;

    return is_expired && size_check_p;
  }

  // 按当前项类型选择直接清理标记或执行普通过期。
  int process(lc_op_ctx& oc, optional_yield y) override {
    auto& o = oc.o;
    int r;
    // 已有删除标记按实例移除，不再创建新标记。
    if (o.is_delete_marker()) {
      r = remove_expired_obj(
          oc.dpp, y, oc, true,
          {rgw::notify::ObjectExpirationDeleteMarker,
           rgw::notify::LifecycleExpirationDeleteMarkerCreated});
      // 失败直接返回，不能把本次尝试计为已清理。
      if (r < 0) {
	ldpp_dout(oc.dpp, 0) << "ERROR: current is-dm remove_expired_obj "
			 << oc.bucket << ":" << o.key
			 << " " << cpp_strerror(r) << dendl;
      return r;
      }
      ldpp_dout(oc.dpp, 2) << "DELETED: current is-dm "
		       << oc.bucket << ":" << o.key << dendl;
      // 此分支只增加桶级删除标记计数。
      if (oc.batch_counters) {
        oc.batch_counters->record_dm_expired();
      }
    } else {
      /* ! o.is_delete_marker() */
      // 仅版本控制处于启用状态时清空实例以生成标记。
      r = remove_expired_obj(oc.dpp, y, oc, !oc.bucket->versioning_enabled(),
                             {rgw::notify::ObjectExpirationCurrent,
                              rgw::notify::LifecycleExpirationDelete},
                             lifecycle_delete_object_op);
      // 普通过期失败时跳过全局和桶级成功计数。
      if (r < 0) {
	ldpp_dout(oc.dpp, 0) << "ERROR: remove_expired_obj "
			 << oc.bucket << ":" << o.key
			 << " " << cpp_strerror(r) << dendl;
	return r;
      }
      // 当前数据版本成功过期后分别更新两级指标。
      if (perfcounter) {
        perfcounter->inc(l_rgw_lc_expire_current, 1);
      }
      ldpp_dout(oc.dpp, 2) << "DELETED:" << oc.bucket << ":" << o.key
		       << dendl;
      if (oc.batch_counters) {
        oc.batch_counters->record_expired();
      }
    }
    return 0;
  }
};

// 历史版本只有同时满足时间、保留数、大小和对象锁条件才可清除。
class LCOpAction_NonCurrentExpiration : public LCOpAction {
protected:
public:
  LCOpAction_NonCurrentExpiration(op_env& env)
    {}

  // 历史过期始终按实例删除，可参与合并逻辑头更新。
  bool is_delete() const override { return true; }

  // 检查本版本是否已超出规则要求保留的历史范围。
  bool check(lc_op_ctx& oc, ceph::real_time *exp_time, const DoutPrefixProvider *dpp, optional_yield y) override {
    auto& o = oc.o;
    // 当前项不能消耗历史版本的保留名额。
    if (o.is_current()) {
      ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			<< ": current version, skipping" << dendl;
      return false;
    }

    int expiration = oc.op.noncur_expiration;
    // 从前一个较新版本写入时计时，而非从本版本写入时计时。
    bool is_expired = obj_has_expired(dpp, oc.cct, oc.effective_mtime, expiration,
				      exp_time);
    // 大小限制针对待删除的这个版本。
    auto size_check_p = pass_size_limit_checks(dpp, y, oc);
    // 序号从一开始，等于保留数的版本仍受保护。
    auto newer_noncurrent_p = (oc.num_noncurrent > oc.op.newer_noncurrent);

    ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key << ": is_expired="
		       << is_expired << " " << ": num_noncurrent="
		       << oc.num_noncurrent << " size_check_p: "
		       << size_check_p << " newer_noncurrent_p: "
		       << newer_noncurrent_p << dendl;

    // 先排除时间、序号和大小不符者，最后才读对象锁属性。
    return is_expired &&
      (oc.num_noncurrent > oc.op.newer_noncurrent) && size_check_p &&
      pass_object_lock_check(oc.driver, oc.obj.get(), dpp, y);
  }

  // 永久移除命中的历史版本并按结果记账。
  int process(lc_op_ctx& oc, optional_yield y) override {
    auto& o = oc.o;
    // 按具体实例删除，同时请求过期事件和桶日志。
    int r = remove_expired_obj(oc.dpp, y, oc, true,
                               {rgw::notify::LifecycleExpirationDelete,
				rgw::notify::ObjectExpirationNoncurrent},
                               lifecycle_delete_object_op);
    // 删除失败直接返回，留待后续扫描重新判断。
    if (r < 0) {
      ldpp_dout(oc.dpp, 0) << "ERROR: remove_expired_obj (non-current expiration) " 
			   << oc.bucket << ":" << o.key
			   << " " << cpp_strerror(r) << dendl;
      return r;
    }
    // 只有存储层返回成功才登记历史清理量。
    if (perfcounter) {
      perfcounter->inc(l_rgw_lc_expire_noncurrent, 1);
    }
    ldpp_dout(oc.dpp, 2) << "DELETED:" << oc.bucket << ":" << o.key
		     << " (non-current expiration)" << dendl;
    if (oc.batch_counters) {
      oc.batch_counters->record_noncur_expired();
    }
    return 0;
  }
};

// 独立的删除标记动作无需等待按天过期。
class LCOpAction_DMExpiration : public LCOpAction {
public:
  LCOpAction_DMExpiration(op_env& env) {}

  // 清理标记属于可合并逻辑头更新的硬删除。
  bool is_delete() const override { return true; }

  // 检查标记身份和后继名称，这里没有额外要求当前版本。
  bool check(lc_op_ctx& oc, ceph::real_time *exp_time, const DoutPrefixProvider *dpp, optional_yield y) override {
    auto& o = oc.o;
    // 普通数据版本不能由该开关删除。
    if (!o.is_delete_marker()) {
      ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			<< ": not a delete marker, skipping" << dendl;
      return false;
    }
    /* don't remove the delete marker if that would expose a non-current
     * version as current */
    // 还有同名后继或页尾不确定时保留标记。
    if (oc.next_has_same_name(o.key.name)) {
      ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			<< ": dm expiration would expose a non-current version, skipping "
			<< dendl;
      return false;
    }
    // 用当前时刻与同规则的其他到期动作竞争。
    *exp_time = real_clock::now();

    return true;
  }

  // 直接删除指定标记并单独统计成功次数。
  int process(lc_op_ctx& oc, optional_yield y) override {
    auto& o = oc.o;
    int r = remove_expired_obj(oc.dpp, y, oc, true,
        {rgw::notify::ObjectExpirationDeleteMarker,
         rgw::notify::LifecycleExpirationDeleteMarkerCreated});
    // 存储层拒绝删除时不更新标记清理指标。
    if (r < 0) {
      ldpp_dout(oc.dpp, 0) << "ERROR: remove_expired_obj (delete marker expiration) "
		       << oc.bucket << ":" << o.key
		       << " " << cpp_strerror(r)
		       << dendl;
      return r;
    }
    // 此独立动作同时更新全局和桶级标记计数。
    if (perfcounter) {
      perfcounter->inc(l_rgw_lc_expire_dm, 1);
    }
    ldpp_dout(oc.dpp, 2) << "DELETED:" << oc.bucket << ":" << o.key
		     << " (delete marker expiration)" << dendl;
    if (oc.batch_counters) {
      oc.batch_counters->record_dm_expired();
    }
    return 0;
  }
};

// 当前与历史迁移共用目标判断、云分层和本地迁移流程。
class LCOpAction_Transition : public LCOpAction {
  // 保存已展开的生效条件和规范化目标类。
  transition_action transition;
  // 最近一次候选检查记录的目标类差异由执行前判断读取。
  bool need_to_process{false};

protected:
  // 子类限定允许处理的版本身份。
  virtual bool check_current_state(bool is_current) = 0;
  // 子类提供相对天数的计时起点。
  virtual ceph::real_time get_effective_mtime(lc_op_ctx& oc) = 0;
  // 按当前或历史版本选择全局计数项。
  virtual int perf_counter() const = 0;
public:
  // 复制迁移条件，避免依赖原映射迭代器。
  LCOpAction_Transition(const transition_action& _transition)
    : transition(_transition) {}

  // 判断迁移是否到期，并单独记录是否仍需改变存储类。
  bool check(lc_op_ctx& oc, ceph::real_time *exp_time, const DoutPrefixProvider *dpp, optional_yield y) override {
    auto& o = oc.o;

    // 删除标记没有可迁移的数据。
    if (o.is_delete_marker()) {
      return false;
    }

    // 当前和历史迁移不能跨版本类别使用。
    if (!check_current_state(o.is_current())) {
      return false;
    }

    // 根据版本身份选择自身写入或被替代的时刻。
    auto mtime = get_effective_mtime(oc);
    bool is_expired;
    // 负天数才切换到固定日期，零天仍按相对期限计算。
    if (transition.days < 0) {
      // 日期不可用时没有可用于排序的生效时间。
      if (!transition.date) {
        ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
			  << ": no transition day/date set in rule, skipping"
			  << dendl;
        return false;
      }
      // 到达绝对时间点即允许参与候选比较。
      is_expired = ceph_clock_now() >=
	ceph::real_clock::to_time_t(*transition.date);
      *exp_time = *transition.date;
    } else {
      // 按版本对应的计时起点计算相对迁移期限。
      is_expired = obj_has_expired(dpp, oc.cct, mtime, transition.days, exp_time);
    }

    // 大小范围不符的迁移不能胜出。
    auto size_check_p = pass_size_limit_checks(dpp, y, oc);

    ldpp_dout(oc.dpp, 20) << __func__ << "(): key=" << o.key << ": is_expired="
			  << is_expired << " " << " size_check_p: "
			  << size_check_p << dendl;

    // 即使已经在目标类也先参与排序，避免退回较早的迁移。
    need_to_process =
      (rgw_placement_rule::get_canonical_storage_class(o.meta.storage_class) !=
       transition.storage_class);

    return is_expired && size_check_p;
  }

  // 胜出的目标与现有类相同就不再搬移。
  bool should_process() override {
    return need_to_process;
  }

  // 云端写入后按版本状态清理本地对象，不再发送删除事件。
  int delete_tier_obj(lc_op_ctx& oc, optional_yield y) {
    int ret = 0;

    /* If bucket has versioning enabled, create delete_marker for current version
     */
    // 版本控制未启用时直接移除本地实例。
    if (! oc.bucket->versioning_enabled()) {
      ret =
	remove_expired_obj(oc.dpp, y, oc, true, {/* no delete notify expected */},
                           lifecycle_delete_object_op);
      ldpp_dout(oc.dpp, 20) << "delete_tier_obj Object(key:" << oc.o.key
                            << ") not versioned flags: " << oc.o.flags << dendl;
    } else {
      /* versioned */
      // 版本控制已启用的当前数据版本通过新删除标记隐藏。
      if (oc.o.is_current() && !oc.o.is_delete_marker()) {
        ret = remove_expired_obj(oc.dpp, y, oc, false, {/* no delete notify expected */},
                                 lifecycle_delete_object_op);
        ldpp_dout(oc.dpp, 20) << "delete_tier_obj Object(key:" << oc.o.key
                              << ") current & not delete_marker"
                              << " versioned_epoch:  " << oc.o.versioned_epoch
                              << "flags: " << oc.o.flags << dendl;
      } else {
        // 其余版本指定实例清理，不改变删除目标为逻辑对象名。
        ret = remove_expired_obj(oc.dpp, y, oc, true,
				 {/* no delete notify expected */},
                                 lifecycle_delete_object_op);
        ldpp_dout(oc.dpp, 20)
            << "delete_tier_obj Object(key:" << oc.o.key << ") not current "
            << "versioned_epoch:  " << oc.o.versioned_epoch
            << "flags: " << oc.o.flags << dendl;
      }
    }

    return ret;
  }

  // 先完成云迁移和迁移通知，再按放置策略决定是否清理本地对象。
  int transition_obj_to_cloud(lc_op_ctx& oc, optional_yield y) {
    int ret{0};
    /* Determine whether to delete the local object after cloud transition.
     * retain_head_object must be true for any head retention.
     * retain_current_version additionally controls current versioned objects:
     * when both are true, current versions are kept as cloud-tiered stubs
     * instead of being replaced with delete markers.
     */
    bool delete_object;
    // 禁止保留对象头时所有版本都进入本地清理路径。
    if (!oc.tier->retain_head_object()) {
      delete_object = true;
    // 启用版本控制的当前版本还需显式允许保留当前头。
    } else if (oc.o.is_current() && oc.bucket->versioning_enabled()) {
      delete_object = !oc.tier->retain_current_version();
    } else {
      // 允许保留头的其他版本不再额外删除。
      delete_object = false;
    }

    /* notifications */
    auto& bucket = oc.bucket;
    auto& obj = oc.obj;

    string etag;
    // 在改变本地状态前读取通知所需的内容标识和大小。
    ret = obj->load_obj_state(oc.dpp, y, true);
    // 读取失败时尚未发起云迁移。
    if (ret < 0) {
      return ret;
    }
    bufferlist bl;
    if (obj->get_attr(RGW_ATTR_ETAG, bl)) {
      etag = rgw_bl_str(bl);
    }
    auto size = obj->get_size();

    // 向存储层传入本轮目标桶集合和是否保留本地头的决定。
    ret = oc.obj->transition_to_cloud(oc.bucket, oc.tier.get(), oc.o,
				      oc.env.worker->get_cloud_targets(),
				      oc.cct, !delete_object, oc.dpp, y);
    // 云端步骤失败时不继续删除本地对象。
    if (ret < 0) {
      return ret;
    } else {
      rgw::notify::EventTypeList event_types;
      // 这里仅对版本化桶的当前数据版本组合两类迁移事件。
      if (bucket->versioned() && oc.o.is_current() &&
          !oc.o.is_delete_marker()) {
        event_types.insert(event_types.end(),
                           {rgw::notify::ObjectTransitionCurrent,
                            rgw::notify::LifecycleTransition});
      } else {
        event_types.push_back(rgw::notify::ObjectTransitionNonCurrent);
      }
      // 云端成功即发送此处的通知，此时本地清理仍可能失败。
      send_notification(oc.dpp, y, oc.driver, obj.get(), oc.bucket, etag, size,
                        oc.o.key.instance, event_types);
    }

    // 需要删除时才对本地源执行第二步。
    if (delete_object) {
      ret = delete_tier_obj(oc, y);
      // 返回清理错误不会撤销先前的云端写入和通知。
      if (ret < 0) {
        ldpp_dout(oc.dpp, 0) << "ERROR: Deleting tier object(" << oc.o.key << ") failed ret=" << ret << dendl;
        return ret;
      }
    }

    return 0;
  }

  // 排除已分层对象后，根据目标放置选择云迁移或本地迁移。
  int process(lc_op_ctx& oc, optional_yield y) override {
    auto& o = oc.o;
    int r;

    // 桶索引已标为云分层时直接结束，不重复迁移。
    if (oc.o.meta.category == RGWObjCategory::CloudTiered) {
      /* Skip objects which are already cloud tiered. */
      ldpp_dout(oc.dpp, 30) << "Object(key:" << oc.o.key << ") is already cloud tiered to cloud-s3 tier: " << oc.o.meta.storage_class << dendl;
      return 0;
    }

    /* notifications */
    auto& bucket = oc.bucket;
    auto& obj = oc.obj;

    string etag;
    // 从对象状态提取通知字段并核对索引可能遗漏的云分层信息。
    r = obj->load_obj_state(oc.dpp, y, true);
    // 无法读取源状态时停止迁移并传回错误。
    if (r < 0) {
      ldpp_dout(oc.dpp, 0) <<
	fmt::format("ERROR: get_obj_state() failed on transition of object k={} error r={}",
		    oc.o.key.to_string(), r) << dendl;
      return r;
    }

    auto attrset = obj->get_attrs();
    auto iter = attrset.find(RGW_ATTR_ETAG);
    if (iter != attrset.end()) {
      etag = rgw_bl_str(iter->second);
    }

    // a rule that ran after the listing may have left a cloud stub here
    // 再检查对象清单以识别索引未标出的云端对象。
    iter = attrset.find(RGW_ATTR_MANIFEST);
    // 仅对带清单且为零大小或带删除时间的对象做补查。
    if (iter != attrset.end() &&
        (obj->get_size() == 0 || attrset.count(RGW_ATTR_DELETE_AT))) {
      RGWObjManifest m;
      try {
        decode(m, iter->second);
      // 清单损坏时不能确认源对象状态，按读写错误退出。
      } catch (const buffer::error&) {
        return -EIO;
      }
      // 清单确认已有云端数据就跳过，不计一次新迁移。
      if (m.is_tier_type_s3()) {
        ldpp_dout(oc.dpp, 10) << "Object(key:" << o.key << ") is cloud tiered "
            "but was not listed as such. Skipping transition to "
            << transition.storage_class << dendl;
        return 0;
      }
    }

    rgw::notify::EventTypeList event_types;
    // 通用迁移通知包含生命周期事件和版本类别事件。
    event_types.insert(event_types.end(), {rgw::notify::LifecycleTransition});
    // 非版本化桶在这里使用当前版本事件。
    if ((!bucket->versioned()) ||
	(bucket->versioned() && oc.o.is_current() && !oc.o.is_delete_marker())) {
      event_types.push_back(rgw::notify::ObjectTransitionCurrent);
    } else {
      event_types.push_back(rgw::notify::ObjectTransitionNoncurrent);
    }

    // 在修改放置前按对象及租户构造通知句柄。
    std::unique_ptr<rgw::sal::Notification> notify =
        oc.driver->get_notification(
            oc.dpp, obj.get(), nullptr, event_types, bucket, lc_id,
            const_cast<std::string&>(oc.bucket->get_tenant()), lc_req_id,
            y);
    // 保存原始实例以便迁移后提交事件。
    auto version_id = oc.o.key.instance;

    // 预留失败只告警，后续仍尝试迁移和提交通知。
    r = notify->publish_reserve(oc.dpp, nullptr);
    if (r < 0) {
      ldpp_dout(oc.dpp, 1)
	<< "WARNING: notify reservation failed for transition of object k="
	<< oc.o.key
	<< dendl;
    }

    std::string tier_type = ""; 
    rgw::sal::ZoneGroup& zonegroup = oc.driver->get_zone()->get_zonegroup();

    rgw_placement_rule target_placement;
    // 沿用桶的放置配置，仅用规则目标替换存储类。
    target_placement.inherit_from(oc.bucket->get_placement_rule());
    target_placement.storage_class = transition.storage_class;

    // 查询区域组内该目标是否绑定云分层配置。
    r = zonegroup.get_placement_tier(target_placement, &oc.tier);

    // 只有查询成功且确属云端类型才走远端路径。
    if (!r && oc.tier->is_tier_type_s3()) {
      ldpp_dout(oc.dpp, 30) << "Found cloud s3 tier: " << target_placement.storage_class << dendl;
      /* Skip objects which have an active retention or legal hold, current
       * versions included: with retain_head_object and retain_current_version
       * the head is rewritten as a cloud-tier stub, which would leave the
       * locked data only on the cloud endpoint. */
      // 即使计划保留本地占位头，也不能迁走锁定版本的数据。
      if (!pass_object_lock_check(oc.driver, oc.obj.get(), oc.dpp, y)) {
        ldpp_dout(oc.dpp, 10) << "Object(key:" << oc.o.key << ") is locked. Skipping transition to cloud-s3 tier: " << target_placement.storage_class << dendl;
        return 0;
      }

      // 云路径内部另发通知，并可能执行本地清理。
      r = transition_obj_to_cloud(oc, y);
      // 任一步骤失败都会跳过外层通知提交和成功计数。
      if (r < 0) {
        ldpp_dout(oc.dpp, 0) << "ERROR: failed to transition obj(key:" << oc.o.key << ") to cloud (r=" << r << ")"
                             << dendl;
        return r;
      }
    } else {
      // 未解析成云层的目标须通过本地放置有效性检查。
      if (!oc.driver->valid_placement(target_placement)) {
        ldpp_dout(oc.dpp, 0) << "ERROR: non existent dest placement: "
	  		     << target_placement
                             << " bucket="<< oc.bucket
                             << " rule_id=" << oc.op.id << dendl;
        return -EINVAL;
      }

      // 无法确认各区都执行生命周期时要求记录本次迁移。
      uint32_t flags = !zonegroup_lc_check(oc.dpp, oc.driver->get_zone())
                       ? rgw::sal::FLAG_LOG_OP : 0;
      // 把列举时的修改时间和版本纪元交给后端核对并发变更。
      int r = oc.obj->transition(oc.bucket, target_placement, o.meta.mtime,
                                 o.versioned_epoch, oc.dpp, y, flags);
      // 包括并发修改导致的取消在内，失败均直接返回。
      if (r < 0) {
        ldpp_dout(oc.dpp, 0) << "ERROR: failed to transition obj " 
			     << oc.bucket << ":" << o.key 
			     << " -> " << transition.storage_class 
			     << " " << cpp_strerror(r)
			     << (r == -ECANCELED ? " (object changed concurrently)" : "")
			     << dendl;
        return r;
      }
    }

    // send request to notification manager
    // 两种迁移路径成功后都会尝试提交外层预留的通知。
    int publish_ret =
      notify->publish_commit(oc.dpp, obj->get_size(), ceph::real_clock::now(),
			     etag, version_id);
    // 提交失败只告警，已完成的迁移仍然记账。
    if (publish_ret < 0) {
      ldpp_dout(oc.dpp, 5) <<
	"WARNING: notify publish_commit failed, with error: " << publish_ret << dendl;
    }

    ldpp_dout(oc.dpp, 2) << "TRANSITIONED:" << oc.bucket
			 << ":" << o.key << " -> "
			 << transition.storage_class << dendl;
    // 全局按版本分类计数，桶级合并两类迁移。
    if (perfcounter) {
      perfcounter->inc(perf_counter(), 1);
    }
    if (oc.batch_counters) {
      oc.batch_counters->record_transitioned();
    }
    return 0;
  }
};

// 当前版本迁移以本次写入为计时起点。
class LCOpAction_CurrentTransition : public LCOpAction_Transition {
protected:
  // 只接纳目录中标为当前的版本。
  bool check_current_state(bool is_current) override {
    return is_current;
  }

  // 使用当前版本自身的修改时间。
  ceph::real_time get_effective_mtime(lc_op_ctx& oc) override {
    return oc.o.meta.mtime;
  }

  // 成功后计入当前版本迁移量。
  int perf_counter() const override { return l_rgw_lc_transition_current; }

public:
  // 共用基类保存的目标条件。
  LCOpAction_CurrentTransition(const transition_action& _transition)
    : LCOpAction_Transition(_transition) {}
};

// 历史版本迁移以被更新版本替代为起点。
class LCOpAction_NonCurrentTransition : public LCOpAction_Transition {
protected:
  // 排除仍是当前版本的目录项。
  bool check_current_state(bool is_current) override {
    return !is_current;
  }

  // 取列举阶段保存的较新版本修改时间。
  ceph::real_time get_effective_mtime(lc_op_ctx& oc) override {
    return oc.effective_mtime;
  }

  // 将成功迁移计入历史版本指标。
  int perf_counter() const override { return l_rgw_lc_transition_noncurrent; }

public:
  // 迁移条件由基类复制，版本位置在检查时从上下文获取。
  LCOpAction_NonCurrentTransition(op_env& env,
				  const transition_action& _transition)
    : LCOpAction_Transition(_transition)
    {}
};

// 根据一条已展开规则构造有序的候选动作列表。
void LCOpRule::build()
{
  // 即使没有标签条件也安装过滤器，由它决定直接放行。
  filters.emplace_back(new LCOpFilter_Tags);

  auto& op = env.op;

  // 正天数或可用日期任一存在即可构造当前过期动作。
  if (op.expiration > 0 ||
      op.expiration_date) {
    actions.emplace_back(new LCOpAction_CurrentExpiration(env));
  }

  // 删除标记独立开关不依赖当前版本期限。
  if (op.dm_expiration) {
    actions.emplace_back(new LCOpAction_DMExpiration(env));
  }

  // 历史版本过期要求正天数。
  if (op.noncur_expiration > 0) {
    actions.emplace_back(new LCOpAction_NonCurrentExpiration(env));
  }

  // 每个当前版本目标都参与同一规则的到期比较。
  for (auto& iter : op.transitions) {
    actions.emplace_back(new LCOpAction_CurrentTransition(iter.second));
  }

  // 历史版本目标由另一类动作检查版本身份。
  for (auto& iter : op.noncur_transitions) {
    actions.emplace_back(new LCOpAction_NonCurrentTransition(env, iter.second));
  }
}

// 在生产者推进列举器前保存本项所需的相邻版本信息。
void LCOpRule::update()
{
  // 后继名称供判断删除标记下是否还压着旧版本。
  next_key_name = env.ol.next_key_name();
  // 保留当前版本序号，避免协程读取已推进的位置。
  num_noncurrent = env.ol.get_num_noncurrent();
  // 对历史项而言，前一个同名版本的写入时间就是本项被替代的时间。
  effective_mtime = env.ol.get_prev_obj().meta.mtime;
}

/*
 * evaluate() and execute() each construct a fresh lc_op_ctx. If a
 * check() mutates ctx, those mutations are discarded before execute()
 * runs — check() implementations must not stash state in ctx.
 */
// 在一条规则内部选出已到期且生效时间最晚的动作。
LCOpAction* LCOpRule::evaluate(rgw_bucket_dir_entry& o,
			       const DoutPrefixProvider *dpp,
			       const RGWObjTags* cached_tags,
			       optional_yield y)
{
  // 评估时不传动作计数器，执行阶段另建上下文。
  lc_op_ctx ctx(env, o, next_key_name, num_noncurrent, effective_mtime, dpp, nullptr);
  ctx.cached_tags = cached_tags;

  shared_ptr<LCOpAction> *selected = nullptr; // n.b., req'd by sharing
  real_time exp;

  // 每个候选独立计算适用性和生效时间。
  for (auto& a : actions) {
    real_time action_exp;

    // 不适用的动作不参与时间比较。
    if (a->check(ctx, &action_exp, dpp, y)) {
      // 严格晚于才覆盖，时间相同保留先加入的动作。
      if (action_exp > exp) {
        exp = action_exp;
        selected = &a;
      }
    }
  }

  // 胜出动作已无需执行时直接跳过，不回退到更早的候选。
  if (!selected || !(*selected)->should_process()) {
    return nullptr;
  }

  /*
   * Calling filter checks after action checks because
   * all action checks (as they are implemented now) do
   * not access the objects themselves, but return result
   * from info from bucket index listing. The current tags filter
   * check does access the objects, so we avoid unnecessary rados calls
   * having filters check later in the process.
   */
  bool cont = false;
  // 只要有一个过滤器放行就结束过滤循环。
  for (auto& f : filters) {
    if (f->check(dpp, ctx, y)) {
      cont = true;
      break;
    }
  }

  // 所有过滤器均未放行时不返回动作。
  if (!cont) {
    ldpp_dout(dpp, 20) << __func__ << "(): key=" << o.key
		       << ": no rule match, skipping" << dendl;
    return nullptr;
  }

  // 返回借用指针，实际动作仍由规则的共享指针持有。
  return selected->get();
}

// 用已选动作和当前版本快照重建执行上下文。
int LCOpRule::execute(LCOpAction& action,
		      rgw_bucket_dir_entry& o,
		      const DoutPrefixProvider *dpp,
		      LCBatchCounters* batch_counters,
		      const RGWObjTags* cached_tags,
		      bool skip_update_olh,
		      optional_yield y)
{
  // 执行阶段才绑定桶级计数器。
  lc_op_ctx ctx(env, o, next_key_name, num_noncurrent, effective_mtime, dpp, batch_counters);
  ctx.cached_tags = cached_tags;
  // 从批量调度器接收是否推迟逻辑头更新的决定。
  ctx.skip_update_olh = skip_update_olh;

  // 动作返回负值时记录规则标识并向本项调用者传回错误。
  int r = action.process(ctx, y);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: lifecycle action failed on "
		      << env.bucket << ":" << o.key
		      << " rule_id=" << env.op.id
		      << " " << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "processed:" << env.bucket << ":"
		     << o.key << dendl;
  return 0;
}

// 单项路径立即执行胜出的动作，不参与跨版本合并。
int LCOpRule::process(rgw_bucket_dir_entry& o,
		      const DoutPrefixProvider *dpp,
		      LCBatchCounters* batch_counters,
		      optional_yield y,
		      const RGWObjTags* cached_tags)
{
  // 先用缓存标签和目录项判断有无适用动作。
  auto* action = evaluate(o, dpp, cached_tags, y);
  // 没有候选按正常跳过返回。
  if (!action) {
    return 0;
  }
  // 单项执行保留常规逻辑头更新。
  return execute(*action, o, dpp, batch_counters, cached_tags, false, y);
}

// 一次前缀遍历使用固定的分页上限、版本模式和翻页延迟。
LCObjsLister::LCObjsLister(ILCBucketLister *_backend,
                           CephContext* cct,
                           const DoutPrefixProvider *_dpp) :
  backend(_backend),
  dpp(_dpp),
  list_count{cct->_conf.get_val<uint64_t>("rgw_lc_list_cnt")}
{
  // 版本化桶必须列出历史项才能判断删除标记与保留数。
  list_params.list_versions = _backend->bucket_versioned();
  // 由后端判定是否允许按分片无序读取。
  list_params.allow_unordered = _backend->allow_unordered();

  delay_ms = cct->_conf.get_val<int64_t>("rgw_lc_thread_delay");
}

LCObjsLister::~LCObjsLister() {
  if (skipped_not_current || skipped_multiple_currents) {
    ldpp_dout(dpp, 1) << "WARNING: lifecycle skipped "
      << skipped_not_current + skipped_multiple_currents
      << " objects with inconsistent index entries ("
      << skipped_not_current << " newest version not current, "
      << skipped_multiple_currents << " multiple currents) in bucket="
      << backend->get_bucket_name() << " prefix=" << prefix << dendl;
  }
}

// warn about the first few skipped objects, then log at a debug level
void LCObjsLister::log_skipped(const rgw_obj_key& key, uint64_t& count,
                               const char* reason) {
  ++count;
  const int level =
    skipped_not_current + skipped_multiple_currents <= 10 ? 1 : 5;
  ldpp_dout(dpp, level) << "WARNING: lifecycle skipping object " << key
    << " (" << reason << ") in bucket=" << backend->get_bucket_name()
    << dendl;
}

// 读取首页并排除开头缺失当前版本的异常键。
int LCObjsLister::init(optional_yield y) {
  int res = fetch(y);
  // 首页错误直接交给桶扫描决定是否结束。
  if (res < 0)
    return  res;

  // 即使首批键都异常也可能跨页找到合法首项。
  obj_iter = skip_to_key_with_first_current(obj_iter, y);

  return 0;
}

// 在页边界按毫秒配置节流，阻塞的是当前线程。
void LCObjsLister::delay() {
  if (delay_ms) {
    maybe_warn_about_blocking(dpp);
    std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
  }
}

// 取下一页前用旧页末项重建对象级游标。
int LCObjsLister::fetch(optional_yield y) {
  // 首页没有旧结果，后续需保留末项的版本定位信息。
  if (!list_results.objs.empty()) {
    list_params.marker = rgw::lc::list_resume_marker(list_results.objs.back(),
                                                     list_params.list_versions);
  }
  // 传入本前缀固定的分页上限和版本模式。
  int ret = backend->list(list_params, list_count, list_results, y);
  // 取页失败后清空旧结果并终止续页，防止重复使用旧页。
  if (ret < 0) {
    list_results.objs.clear();
    list_results.is_truncated = false;
    obj_iter = list_results.objs.end();
    return ret;
  }

  // 成功后重建迭代器，页号只在成功时推进。
  obj_iter = list_results.objs.begin();
  ++page_index;
  return 0;
}

// 找到以当前版本开头的键才开始统计历史版本。
LCObjsLister::obj_iter_type LCObjsLister::skip_to_key_with_first_current(obj_iter_type from, optional_yield y) {
  // 空页或已到页尾时没有可验证的首项。
  if (list_results.objs.empty() || from == list_results.objs.end())
    return list_results.objs.end();

  // if the @from is already pointing at the current just return it and set the counters;
  do {
    auto first = *from;
    // 合法新键从序号零重新开始。
    if (first.is_current()) {
      num_noncurrent=0;
      return from;
    }

    // 首项已经是历史版本时整组都缺少可靠的计时起点。
    log_skipped(from->key, skipped_not_current, "newest version is not current");
    // 越过该键所有同名项后再检查下一组首项。
    from = skip_to_the_next_key(from, y);
  }
  while (from != list_results.objs.end());

  return from;
}

// 跨页跳过异常键，直到出现不同名称或无法继续读取。
LCObjsLister::obj_iter_type LCObjsLister::skip_to_the_next_key (obj_iter_type from, optional_yield y) {
  // 保存键的副本以免翻页后引用旧页内存。
  auto cur_obj = *from;

  auto i=from+1;
  do {
    for (; i!=list_results.objs.end(); ++i) {
      // 只比较对象名，实例变化仍属于同一版本组。
      if (i->key.name!=cur_obj.key.name) {
        return i;
      }
    }

    // we reached the end of the current list results batch;
    // need to fetch the next page and start over;
    // 最后一页已耗尽时无需再次请求后端。
    if (!list_results.is_truncated) {
      return list_results.objs.end();
    }
    // 当前页全是同名版本时沿末项游标续列。
    int ret = fetch(y);
    // 这里将翻页错误折成结束迭代器，不另传错误码。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: list_op returned ret=" << ret << dendl;
      return list_results.objs.end();
    }
    // 额外取页同样应用线程节流。
    delay();
    // 空结果终止跳过循环，避免解引用空页。
    if (list_results.objs.empty()) {
      return list_results.objs.end();
    }
    // 新页从首项继续与原键比较。
    i = obj_iter;
  }
  while (true);
}


// 复制可用目录项，保留当前位置供本轮规则取快照。
bool LCObjsLister::get_obj(rgw_bucket_dir_entry *obj) const {
  ceph_assert(obj!=nullptr);

  // 到末尾时不写调用方缓冲区。
  if (obj_iter != list_results.objs.end()) {
    *obj = *obj_iter;
    return  true;
  }

  return false;
}

// 越过当前项并维护跨页前驱、历史序号和异常组信号。
bool LCObjsLister::next(optional_yield y) {
  // 跳过提示只描述本次推进，调用方需及时消费。
  skipped_key_name.clear();
  // 已耗尽时不能再读取前驱。
  if (obj_iter == list_results.objs.end())
    return false;

  // 先复制当前项再换页，保留下一历史版本的计时依据。
  pre_obj = *obj_iter++;
  if (obj_iter == list_results.objs.end()) {
    // 自然结束不设置版本组中断标志。
    if (!list_results.is_truncated) {
      delay();
      return false;
    } else {
      // 后端标为截断时才尝试继续当前版本链。
      int ret = fetch(y);
      // 续页失败使最后一组的完整性未知，要求上层放弃缓存。
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: list_op returned ret=" << ret << dendl;
        stopped_mid_obj = true;
        return false;
      }
    }
    delay();
    // 续页无条目时仅在仍然截断的情况下标为中断。
    if (obj_iter == list_results.objs.end()) {
      // an empty page that isn't truncated ends the listing
      stopped_mid_obj = list_results.is_truncated;
      return false;
    }
  }

  // 换页后仍用同名判断是否延续上一组。
  if (obj_iter->key.name == pre_obj.key.name) {
    // 新遇到的同名历史项使序号加一。
    if (!obj_iter->is_current())
      ++num_noncurrent;
    else {
      // 同一键再次出现当前版本说明已缓存的判断也不可靠。
      log_skipped(obj_iter->key, skipped_multiple_currents, "multiple currents");
      // 先保存异常键名，让外层能够撤销尚未派发的版本组。
      skipped_key_name = obj_iter->key.name;
      // 跳过该键余下版本，再检查下一键的首项。
      obj_iter = skip_to_the_next_key(obj_iter, y);
      obj_iter = skip_to_key_with_first_current(obj_iter, y);
    }
  }
  else
    // 键名变化时重新建立当前版本和计数起点。
    obj_iter = skip_to_key_with_first_current(obj_iter, y);

  if (obj_iter != list_results.objs.end()) {
    ldpp_dout(dpp, 20) << "LCObjsLister::next(): advanced to " << obj_iter->key
      << " at position " << get_entry_pos()
      << " in bucket=" << backend->get_bucket_name() << dendl;
  }

  // 返回值只表示还有可读项，不能区分正常结束和中断。
  return obj_iter != list_results.objs.end();
}

// 不额外发起列举请求，保守判断下一项是否同名。
boost::optional<std::string> LCObjsLister::next_key_name() const {
  // 迭代器已经耗尽时没有后继名称。
  if (obj_iter == list_results.objs.end()) {
    return boost::none;
  }
  auto next = std::next(obj_iter);
  // 页尾必须结合截断标志才能判断是否真的到末尾。
  if (next == list_results.objs.end()) {
    /* At the last object in the current page */
    // 不能证明下一页已换键时按同名处理，避免误删标记。
    if (list_results.is_truncated) {
      /* More pages exist. Cannot determine if next object has same name
       * without fetching next page. Return current object name to indicate
       * uncertainty and prevent incorrect DM deletion at page boundaries. */
      return obj_iter->key.name;
    }
    /* No more pages, definitely no next object */
    return boost::none;
  }

  // 页内直接使用紧邻目录项的对象名。
  return next->key.name;
}

// 对一个已领取的桶实例加载策略、调度普通对象与上传任务并等待收尾。
int RGWLC::bucket_lc_process(string& shard_id, LCWorker* worker,
			     time_t stop_at, bool once,
			     boost::asio::yield_context yield)
{
  // 配置由桶协程持有，上传任务借用其中的规则。
  RGWLifecycleConfiguration  config(cct);
  std::unique_ptr<rgw::sal::Bucket> bucket;
  string no_ns, list_versions;
  vector<rgw_bucket_dir_entry> objs;
  vector<std::string> result;
  // 这里的分片条目键应由租户、桶名和桶实例标记三段组成。
  boost::split(result, shard_id, boost::is_any_of(":"));
  string bucket_tenant = result[0];
  string bucket_name = result[1];
  string bucket_marker = result[2];

  ldpp_dout(this, 5) << "RGWLC::bucket_lc_process ENTER bucket=" << bucket_name << dendl;
  if (unlikely(cct->_conf->rgwlc_skip_bucket_step)) {
    return 0;
  }

  // 先按租户和名称加载现存桶，再核对是否仍为登记时的实例。
  int ret = driver->load_bucket(this, rgw_bucket(bucket_tenant, bucket_name),
                                &bucket, yield);
  // 加载错误传回领取者，其中不存在会触发删除调度项。
  if (ret < 0) {
    ldpp_dout(this, 0) << "LC:get_bucket for " << bucket_name
		       << " failed" << dendl;
    return ret;
  }

  /*
   * Validate the bucket before initializing per-bucket LC counters or
   * spawning a workpool. Stamping start_time/end_time for stale index
   * entries or buckets whose lifecycle configuration has been removed
   * would make those skipped entries appear as completed LC runs in
   * the metrics, and for a recreated same-name bucket would overwrite
   * the visible run timestamps without any LC processing actually
   * happening.
   */
  // 同名重建的桶不能沿用旧实例任务，返回不存在以清理旧键。
  if (bucket->get_marker() != bucket_marker) {
    ldpp_dout(this, 1) << "LC: deleting stale entry found for bucket="
		       << bucket_tenant << ":" << bucket_name
		       << " cur_marker=" << bucket->get_marker()
                       << " orig_marker=" << bucket_marker << dendl;
    return -ENOENT;
  }

  // 从当前桶属性取策略，分片条目本身不保存规则。
  map<string, bufferlist>::iterator aiter
    = bucket->get_attrs().find(RGW_ATTR_LC);
  // 策略已移除时直接返回成功，这条路径不会要求删除分片项。
  if (aiter == bucket->get_attrs().end()) {
    ldpp_dout(this, 0) << "WARNING: bucket_attrs.find(RGW_ATTR_LC) failed for "
		       << bucket_name << " (terminates bucket_lc_process(...))"
		       << dendl;
    return 0;
  }

  bufferlist::const_iterator iter{&aiter->second};
  try {
      // 解码原始规则并建立本轮使用的前缀索引。
      config.decode(iter);
    // 损坏的策略按桶处理失败返回，尚未启动任何对象任务。
    } catch (const buffer::error& e) {
      ldpp_dout(this, 0) << __func__ <<  "() decode life cycle config failed bucket=" << bucket_name
			 << dendl;
      return -1;
    }

  /*
   * Past this point the bucket is valid and we will actually process
   * LC for it: create the workpool, set up per-bucket counters, and
   * install the scope guards.
   */
  // 用桶级并发上限约束普通对象和上传协程的投递。
  size_t limit = cct->_conf.get_val<int64_t>("rgw_lc_max_wp_worker");
  auto workpool = ceph::async::spawn_throttle{yield, limit};

  // 计数器按桶名和租户取得，外层句柄覆盖所有异步计数。
  auto perf_counters = rgw::lc_counters::get(bucket->get_name(), bucket_tenant);
  uint64_t batch_threshold = cct->_conf->rgw_lc_counters_batch_size;
  // 同一桶内的所有前缀共享一份批量增量。
  LCBatchCounters batch_counters(perf_counters.get(), batch_threshold);

  // 开始时间以秒记录，结束时间置零表示本轮仍在进行。
  if (perf_counters) {
    perf_counters->set(l_rgw_lc_per_bucket_start_time, ceph_clock_now().sec());
    perf_counters->set(l_rgw_lc_per_bucket_end_time, 0);
  }

  /*
   * total_objects_scanned tracks total objects for the modulo flush
   * pattern; obj_scanned resets on each flush so it can't be used
   * for modulo.
   */
  // 跨前缀累计扫描数，不受单批增量清零影响。
  uint64_t total_objects_scanned = 0;

  /*
   * Flush counters after workers complete on all exit paths.
   * flush_guard is declared first so it is destroyed last (after
   * stack_guard waits for workers to finish).
   */
  // 先声明刷新守卫，使其在等待守卫之后析构。
  auto flush_guard = make_scope_guard(
    [&batch_counters, &perf_counters]
      {
        // 先增加已扫描和待处理量，再扣已完成并汇总动作。
        batch_counters.flush_scanned();
        batch_counters.flush_completed();
        batch_counters.flush_actions();
        // 结束时间标识本次收尾完成，错误返回也经过这里。
        if (perf_counters) {
          perf_counters->set(l_rgw_lc_per_bucket_end_time,
                             ceph_clock_now().sec());
        }
      }
    );
  // 提前返回也先等已派发的协程结束，此时桶、配置和计数器仍在作用域内。
  auto stack_guard = make_scope_guard(
    [&workpool]
      {
        workpool.wait();
      }
    );

  /* fetch information for zone checks */
  // 只用本地区域筛选普通对象规则，记录操作日志另查整个区域组。
  rgw::sal::Zone* zone = driver->get_zone();

  // 单项动作的负返回值只记日志，不改变桶结果，也不在此重试。
  auto pf = [&bucket_name, &batch_counters](const DoutPrefixProvider* dpp, optional_yield y,
                           LCOpRule& op_rule, rgw_bucket_dir_entry& o,
                           const RGWObjTags* cached_tags) {
    ldpp_dout(dpp, 20)
      << __func__ << "(): key=" << o.key << dendl;
    // 对当前版本依次进行候选评估与实际执行。
    int ret = op_rule.process(o, dpp, &batch_counters, y, cached_tags);
    if (ret < 0) {
      ldpp_dout(dpp, 20)
	<< "ERROR: orule.process() returned ret=" << ret
	<< " bucket=" << bucket_name
	<< dendl;
    }
  };

  // 借用已解码的执行表，避免在列举时再次解析策略。
  multimap<string, lc_op>& prefix_map = config.get_prefix_map();
  ldpp_dout(this, 10) << __func__ <<  "() prefix_map size="
		      << prefix_map.size()
		      << dendl;

  // 仅完全相同的前缀共享一次列举，重叠前缀仍分别扫描。
  std::map<std::string, std::vector<lc_op*>> grouped_ops;
  for (auto& prefix_entry : prefix_map) {
    grouped_ops[prefix_entry.first].push_back(&prefix_entry.second);
  }

  // 这两个局部键未传给列举器，实际续页位置由列举器维护。
  rgw_obj_key pre_marker;
  rgw_obj_key next_marker;
  // 每个前缀独立筛选本区可执行的普通对象规则。
  for (auto prefix_iter = grouped_ops.begin(); prefix_iter != grouped_ops.end();
       ++prefix_iter) {

    // 达到预算时按成功结束，剩余前缀和上传阶段留待以后。
    if (worker_should_stop(stop_at, once)) {
      ldpp_dout(this, 5) << __func__ << " interval budget EXPIRED worker="
		     << worker->ix << " bucket=" << bucket_name
		     << dendl;
      return 0;
    }

    ldpp_dout(this, 20) << __func__ << "(): prefix=" << prefix_iter->first
			<< dendl;
    // 当前前缀以上一前缀开头时回拷局部标记。
    if (prefix_iter != grouped_ops.begin() &&
        (prefix_iter->first.compare(0, prev(prefix_iter)->first.length(),
                                    prev(prefix_iter)->first) == 0)) {
      next_marker = pre_marker;
    } else {
      pre_marker = next_marker;
    }

    CephContext* cct = driver->ctx();
    // 每个前缀创建新的后端适配器与版本列举状态。
    BucketLister bl(bucket.get(), cct, this);
    LCObjsLister ol(&bl, cct, this);
    // 把当前分组前缀写入首页列举请求。
    ol.set_prefix(prefix_iter->first);

    std::vector<lc_op*> active_ops;
    active_ops.reserve(prefix_iter->second.size());

    // 列举前排除本组不适用于普通对象或本区的规则。
    for (auto* op : prefix_iter->second) {
      // 仅含中止上传动作的规则留给后续独立扫描。
      if (!is_valid_op(*op)) {
        continue;
      }
      // 按归档标志与当前区域类型决定是否保留。
      if (!zone_check(*op, zone)) {
        ldpp_dout(this, 7) << "LC rule not executable in " << zone->get_tier_type()
                           << " zone, skipping" << dendl;
        continue;
      }
      active_ops.push_back(op);
    }
    // 没有可执行规则就连首页也不读取。
    if (active_ops.empty()) {
      continue;
    }

    // 加载首页并定位第一个合法版本组。
    ret = ol.init(yield);
    if (ret < 0) {
      // 首页不存在按正常结束返回，其他错误成为桶级失败。
      if (ret == (-ENOENT))
        return 0;
      ldpp_dout(this, 0) << "ERROR: driver->list_objects():" << dendl;
      return ret;
    }

    // 每条活跃规则只构造一次动作集合，逐项更新位置快照。
    std::vector<LCOpRule> rules;
    rules.reserve(active_ops.size());
    for (auto* op : active_ops) {
      // 绑定桶、线程和当前前缀的列举环境。
      op_env oenv(*op, driver, worker, bucket.get(), ol);
      rules.emplace_back(oenv);
      // 按 build 的固定顺序加入动作，生效时间相同则先加入者优先。
      rules.back().build(); // why can't ctor do it?
    }

    /*
     * Buffer versions of the same key so versioned deletes can
     * skip redundant OLH updates via rgw::multi_delete::dispatch().
     */
    // 缓存一个版本及入组时的规则状态以便延迟执行。
    struct lc_obj_entry {
      // 目录项副本不受后续翻页影响。
      rgw_bucket_dir_entry obj;
      // 版本位置随规则复制，候选动作仍由共享指针持有。
      std::vector<LCOpRule> rules;
    };
    // 缓存当前键尚未移交的连续版本，最多一千项。
    std::vector<lc_obj_entry> key_group;

    // 根据是否有多个版本决定独立执行还是先解决硬删除冲突。
    auto flush_key_group = [&] {
      // 空组可能来自异常丢弃，无需创建协程。
      if (key_group.empty()) return;

      // 单项路径逐条执行规则，不做多版本路径的跨规则硬删除优先选择。
      if (!bucket->versioned() || key_group.size() == 1) {
        /*
         * Non-versioned or single version: spawn per-object.
         */
        for (auto& entry : key_group) {
          // Spawn one coroutine per object to process all rules
          // 规则和目录项移入协程，但 pf 按引用捕获，桶函数退出时它先于等待守卫析构。
          workpool.spawn([&pf, &batch_counters, dpp=this,
                          rules_copy=std::move(entry.rules),
                          obj=std::move(entry.obj), bucket=bucket.get()]
                         (boost::asio::yield_context yield) mutable {
            // Fetch tags once per object if any rule needs them
            // 标签缓冲区覆盖该版本所有规则的执行期。
            boost::optional<RGWObjTags> cached_tags;
            const RGWObjTags* cached_tags_ptr = nullptr;
            // 有任一规则要求标签才发起一次预取。
            if (std::any_of(rules_copy.begin(), rules_copy.end(),
                    [](const LCOpRule& r) { return r.needs_tags(); }))
              cached_tags_ptr = fetch_obj_tags(dpp, bucket, obj,
                                               cached_tags, yield);

            // 同一个版本的多条规则在该协程内依次执行。
            for (auto& rule : rules_copy) {
              // 已读到标签但无法满足全部键值时跳过本条规则。
              if (rule.needs_tags() &&
                  !obj.is_delete_marker() &&
                  cached_tags_ptr &&
                  !has_all_tags(rule.get_op(), *cached_tags_ptr)) {
                continue;
              }
              // 普通对象缺少可用标签时也不尝试带标签的动作。
              if (rule.needs_tags() &&
                  !obj.is_delete_marker() &&
                  !cached_tags_ptr) {
                continue;
              }
              // 删除标记绕过标签预筛，最终适用性由动作判断。
              pf(dpp, yield, rule, obj, cached_tags_ptr);
            }
            // 所有规则走完才释放这一项的待处理计数。
            batch_counters.decrement_pending();
          });
        }
      } else {
        /*
         * Versioned with multiple versions: evaluate all entries,
         * then pass hard deletes to rgw::multi_delete::dispatch()
         * to skip redundant OLH updates.
         */
        // 多版本组整体移交给一个协程，先选完动作再修改对象。
        workpool.spawn(
            [dpp=this, group=std::move(key_group), bucket=bucket.get(),
             &batch_counters]
            (boost::asio::yield_context yield) mutable {

              // 动作指针由组内规则持有，两个下标分别定位版本和规则。
              struct action_ref { LCOpAction* a; size_t ei, ri; };
              // 每个版本单独持有标签，避免不同实例共用匹配结果。
              struct tag_entry {
                // 可选缓冲区只在实际读取标签后构造。
                boost::optional<RGWObjTags> buf;
                // 指针为空也可能表示预取失败。
                const RGWObjTags* ptr{nullptr};
              };

              // 一次确定缓冲区数量，保留各版本标签地址直到动作执行结束。
              std::vector<tag_entry> tags(group.size());
              // 硬删除和其他动作分别排队，后者先执行。
              std::vector<action_ref> dels, non_dels;

              // 逐版本解决规则冲突，不把某版本的删除扩展到整个键。
              for (size_t ei = 0; ei < group.size(); ++ei) {
                auto& obj = group[ei].obj;
                // 本版本只要有一个标签规则就共享一次属性读取。
                if (std::any_of(group[ei].rules.begin(),
                        group[ei].rules.end(),
                        [](const LCOpRule& r) { return r.needs_tags(); }))
                  tags[ei].ptr = fetch_obj_tags(dpp, bucket, obj,
                                                tags[ei].buf, yield);
                // 硬删除优先级只在当前版本内有效。
                bool has_del = false;
                // 暂存普通动作，以便后续规则命中硬删除时撤销。
                std::vector<action_ref> entry_non_dels;
                entry_non_dels.reserve(group[ei].rules.size());
                // 逐条评估该版本入组时保存的规则。
                for (size_t ri = 0; ri < group[ei].rules.size(); ++ri) {
                  auto& rule = group[ei].rules[ri];
                  // 标签值不全时排除该规则，删除标记例外。
                  if (rule.needs_tags() &&
                      !obj.is_delete_marker() &&
                      tags[ei].ptr &&
                      !has_all_tags(rule.get_op(), *tags[ei].ptr))
                    continue;
                  // 需要标签却未读到有效集合时保守跳过。
                  if (rule.needs_tags() &&
                      !obj.is_delete_marker() &&
                      !tags[ei].ptr)
                    continue;
                  // 每条规则只返回自身生效时间最晚的适用动作。
                  auto* act = rule.evaluate(
                      group[ei].obj, dpp, tags[ei].ptr, yield);
                  // 本条没有动作时继续考察其他规则。
                  if (!act) continue;
                  // 首个保证按实例删除的动作胜出，停止评估该版本余下规则。
                  if (act->is_delete()) {
                    /*
                     * S3 lifecycle conflict resolution gives hard deletes
                     * precedence over transitions for the same version.
                     * Suppress queued non-delete work once one matches.
                     */
                    dels.push_back({act, ei, ri});
                    has_del = true;
                    // 丢弃此前为同一版本选出的迁移等普通动作。
                    entry_non_dels.clear();
                    break;
                  }
                  entry_non_dels.push_back({act, ei, ri});
                }
                // 没有硬删除时才把暂存动作并入组级队列。
                if (!has_del) {
                  non_dels.insert(non_dels.end(),
                                  entry_non_dels.begin(),
                                  entry_non_dels.end());
                }
              }

              // 先执行迁移和可能创建标记的动作，单项错误不阻止后续删除。
              for (auto& r : non_dels)
                group[r.ei].rules[r.ri].execute(
                    *r.a, group[r.ei].obj, dpp,
                    &batch_counters, tags[r.ei].ptr, false, yield);

              std::vector<rgw::multi_delete::Item> items;
              items.reserve(dels.size());
              // 调度项保留删除数组下标，回调可据此找回原版本及规则。
              for (size_t i = 0; i < dels.size(); ++i)
                items.push_back({group[dels[i].ei].obj.key, i});

              /*
               * max_aio=1: all versions share a bucket index shard,
               * so parallel deletes would contend on that shard.
               */
              // 同键硬删除串行调度，合并中间版本的逻辑头更新。
              rgw::multi_delete::dispatch(
                  items, true, 1, yield,
                  [&](const rgw::multi_delete::Item& item,
                      bool skip_olh, boost::asio::yield_context y) {
                    // 按调度项下标恢复动作，并透传本次是否跳过逻辑头更新。
                    auto& r = dels[item.index];
                    group[r.ei].rules[r.ri].execute(
                        *r.a, group[r.ei].obj, dpp,
                        &batch_counters, tags[r.ei].ptr, skip_olh, y);
                  },
                  [&](const rgw_obj_key& key, boost::asio::yield_context y) {
                    // 同键有多次硬删除时，即使末次删除返回错误也会尝试补更新逻辑头。
                    uint32_t flags = zonegroup_lc_check(dpp, dpp->driver->get_zone())
                                     ? 0 : rgw::sal::FLAG_LOG_OP;
                    // 用不带实例的逻辑键更新，返回码未汇入桶结果。
                    bucket->get_object(key)->update_olh(dpp, y, flags);
                  });

              // 调度器等待删除和补更新后，按版本数结算待处理量。
              for (size_t i = 0; i < group.size(); ++i)
                batch_counters.decrement_pending();
            });
      }
      // 已移交的数据归协程，生产者清空容器以接纳下一组。
      key_group.clear();
    };

    // 放弃未派发版本也需逐项抵消扫描时增加的待处理量。
    auto drop_key_group = [&] {
      for (size_t i = 0; i < key_group.size(); ++i) {
        batch_counters.decrement_pending();
      }
      key_group.clear();
    };

    // drop the queued versions of an object the lister skipped; a group
    // already flushed at the 1000-version cap can't be recalled
    // 仅当异常键与缓存组一致时撤销这批尚未执行的动作。
    auto drop_skipped_key_group = [&] {
      if (!key_group.empty() &&
          ol.skipped_key() == key_group.front().obj.key.name) {
        drop_key_group();
      }
    };

    rgw_bucket_dir_entry e;
    // 每轮先复制可读目录项，循环尾推进并可能跨页。
    for (auto offset = 0; ol.get_obj(&e); ++offset, ol.next(yield)) {
      const auto obj = e;

      // 消费上次推进发现的重复当前版本信号，避免把异常组派发出去。
      drop_skipped_key_group();

      // Update all rules to capture current lister state before spawning
      // 在列举器仍指向本项时更新所有规则的相邻版本信息。
      for (auto& rule : rules) {
        rule.update();
      }

      // flush on key change, or at 1000 versions to bound memory
      // 换键或达到容量上限就提交旧组，同一键可能分成多个批次。
      if (!key_group.empty()
          && (obj.key.name != key_group.front().obj.key.name
              || key_group.size() >= 1000))
        flush_key_group();

      // 复制本项及其版本位置快照，下一轮可继续更新原规则。
      key_group.push_back({obj, rules});

      total_objects_scanned++;

      // 即便之后因索引异常丢弃，该项仍计入扫描量。
      batch_counters.increment_scanned();

      /*
       * Flush counters every batch_threshold objects.
       * Flush scanned first, then completed; obj_scanned is incremented
       * synchronously above before any worker decrement, so
       * obj_scanned >= obj_completed always holds at flush time.
       */
      // 阈值为零时仅依赖退出守卫汇总。
      if (batch_threshold > 0 && (total_objects_scanned % batch_threshold) == 0) {
        batch_counters.flush_scanned();
        batch_counters.flush_completed();
        batch_counters.flush_actions();
      }

      // 从偏移零开始每隔一百项检查时间预算。
      if ((offset % 100) == 0) {
	if (worker_should_stop(stop_at, once)) {
	  ldpp_dout(this, 5) << __func__ << " interval budget EXPIRED worker="
			     << worker->ix << " bucket=" << bucket_name
			     << dendl;
	  // the rest of this object is unchecked; the next run lists it again
	  // 后继同名或截断页尾无法确认完整时放弃当前缓存组。
	  if (ol.next_key_name() == obj.key.name) {
	    drop_key_group();
	  }
	  // 完整组仍可派发，返回后由守卫等待任务收尾。
	  flush_key_group();
	  return 0;
	}
      }
    }
    // 即使推进后已经没有下一项，也要消费最后一次异常提示。
    drop_skipped_key_group();
    // 续页失败或空截断页只丢弃未派发的尾组，错误码不会传回桶调用者。
    if (ol.stopped_mid_object()) {
      drop_key_group();
    }
    // 正常耗尽时提交尚未因换键触发的最后一组。
    flush_key_group();
  }

  // 复用同一工作池处理上传，普通对象任务此时可能仍在运行。
  ret = handle_multipart_expiration(bucket.get(), prefix_map, workpool,
                                    yield, worker, &batch_counters, stop_at, once);

  // 返回上传列举结果前会依逆序执行等待和计数守卫。
  return ret;
}

// 在同步工作线程中驱动一次桶扫描协程并取回整数结果。
int RGWLC::bucket_lc_process(string& shard_id, LCWorker* worker,
			     time_t stop_at, bool once)
{
  int ret = 0;

  // spawn a coroutine for bucket_lc_process() so it can use spawn_throttle
  // for concurrent operations
  // 每次桶处理使用局部事件循环，引用参数在运行期间保持有效。
  boost::asio::io_context context;
  boost::asio::spawn(context,
      [this, &shard_id, worker, stop_at, once] (boost::asio::yield_context yield) {
        // 带挂起上下文的重载负责实际列举和并发调度。
        return bucket_lc_process(shard_id, worker, stop_at, once, yield);
      },
      [&ret] (std::exception_ptr eptr, int result) {
        // 协程异常重新抛出，不转换为普通桶错误码。
        if (eptr) {
          std::rethrow_exception(eptr);
        } else {
          // 正常完成时才将桶结果写回同步调用栈。
          ret = result;
        }
      });

  // warn about any blocking operations called from this coroutine
  auto enable_warnings = warn_about_blocking_in_scope{};

  // 驱动事件循环直到没有剩余工作，再读取完成结果。
  context.run();

  return ret;
}

// 为分片取锁提供有次数上限的线性退避。
class SimpleBackoff
{
  // 每次等待允许尝试的最大次数。
  const int max_retries;
  // 单次等待基数使用毫秒。
  std::chrono::milliseconds sleep_ms;
  // 记录本轮已失败的尝试次数。
  int retries{0};
public:
  // 按调用点给定的次数和时间基数设置退避。
  SimpleBackoff(int max_retries, std::chrono::milliseconds initial_sleep_ms)
    : max_retries(max_retries), sleep_ms(initial_sleep_ms)
    {}
  // 禁止复制正在累计的重试状态。
  SimpleBackoff(const SimpleBackoff&) = delete;
  SimpleBackoff& operator=(const SimpleBackoff&) = delete;

  // 取锁耗尽时提供实际失败次数。
  int get_retries() const {
    return retries;
  }

  // 重新取锁时不沿用上次失败次数。
  void reset() {
    retries = 0;
  }

  // 反复调用取锁判定，成功立即返回，耗尽返回假。
  bool wait_backoff(const fu2::unique_function<bool(void) const>& barrier) {
    // 领取和回写各自拥有完整尝试额度。
    reset();
    while (retries < max_retries) {
      auto r = barrier();
      if (r) {
	return r;
      }
      // 失败后按两倍基数乘旧次数休眠，第一次失败等待零毫秒。
      std::this_thread::sleep_for(sleep_ms * 2 * retries++);
    }
    return false;
  }
};

// 指定桶处理结束后重新竞争分片锁并尽力回写状态。
int RGWLC::bucket_lc_post(int index, int max_lock_sec,
			  rgw::sal::LCEntry& entry, int& result,
			  LCWorker* worker)
{
  // 收尾重新读取配置中的租期秒数，未采用传入的时长参数。
  const ceph::timespan lock_duration =
      std::chrono::seconds(cct->_conf->rgw_lc_lock_max_time);

  // 此次取锁使用管理器标识，与领取时的线程标识不同。
  std::unique_ptr<rgw::sal::LCSerializer> lock =
    sal_lc->get_serializer(lc_index_lock_name, obj_names[index], cookie);

  ldpp_dout(this, 5) << "RGWLC::bucket_lc_post(): POST " << entry
	  << " index: " << index << " worker ix: " << worker->ix
	  << dendl;

  do {
    // 扫描期间未持锁，修改调度项前必须重新获得分片锁。
    int ret = lock->try_lock(this, lock_duration, null_yield);
    // 锁冲突每次等待五秒后重试，此循环没有次数上限。
    if (ret == -EBUSY || ret == -EEXIST) {
      /* already locked by another lc processor */
      ldpp_dout(this, 0) << "RGWLC::bucket_lc_post() failed to acquire lock on "
			 << obj_names[index] << ", sleep 5, try again " << dendl;
      sleep(5);
      continue;
    }

    // 其他取锁错误直接返回零，原处理状态可能仍留在分片中。
    if (ret < 0)
      return 0;
    ldpp_dout(this, 20) << "RGWLC::bucket_lc_post() lock " << obj_names[index]
			<< dendl;

    // 桶处理报告不存在时删除整条调度记录。
    if (result ==  -ENOENT) {
      /* XXXX are we SURE the only way result could == ENOENT is when
       * there is no such bucket?  It is currently the value returned
       * from bucket_lc_process(...) */
      ret = sal_lc->rm_entry(this, null_yield, obj_names[index], entry);
      if (ret < 0) {
        ldpp_dout(this, 0) << "RGWLC::bucket_lc_post() failed to remove entry "
            << obj_names[index] << dendl;
      }
      // 即使移除失败也走统一解锁，不再写入完成状态。
      goto clean;
    // 其余负值标为失败，允许未来遍历重新领取。
    } else if (result < 0) {
      entry.status = lc_failed;
    } else {
      // 正常跳过和实际扫描结束都会标为完成。
      entry.status = lc_complete;
    }

    // 直接回写领取时的条目副本，未重新读取会话身份。
    ret = sal_lc->set_entry(this, null_yield, obj_names[index], entry);
    // 回写失败仅记录错误，调用者仍使用原桶结果。
    if (ret < 0) {
      ldpp_dout(this, 0) << "RGWLC::bucket_lc_post() failed to set entry on "
          << obj_names[index] << dendl;
    }
clean:
    // 删除和状态更新两条路径都在此释放分片锁。
    lock->unlock(this, null_yield);
    ldpp_dout(this, 20) << "RGWLC::bucket_lc_post() unlock "
			<< obj_names[index] << dendl;
    return 0;
  } while (true);
} /* RGWLC::bucket_lc_post */

int RGWLC::list_lc_progress(string& marker, uint32_t max_entries,
			    vector<rgw::sal::LCEntry>& progress_map,
			    int& index)
{
  progress_map.clear();
  for(; index < max_objs; index++, marker="") {
    vector<rgw::sal::LCEntry> entries;
    int ret = sal_lc->list_entries(this, null_yield, obj_names[index],
                                   marker, max_entries, entries);
    if (ret < 0) {
      if (ret == -ENOENT) {
        ldpp_dout(this, 10) << __func__ << "() ignoring unfound lc object="
                             << obj_names[index] << dendl;
        continue;
      } else {
        return ret;
      }
    }
    progress_map.reserve(progress_map.size() + entries.size());
    std::move(begin(entries), end(entries), std::back_inserter(progress_map));
    //progress_map.insert(progress_map.end(), entries.begin(), entries.end());

    /* update index, marker tuple */
    if (progress_map.size() > 0)
      marker = progress_map.back().bucket;

    if (progress_map.size() >= max_entries)
      break;
  }
  return 0;
}

// 为每轮遍历打乱分片访问顺序，减少工作线程同时争抢同一分片。
static inline vector<int> random_sequence(uint32_t n)
{
  vector<int> v(n, 0);
  // 先填入每个合法下标，洗牌后仍各出现一次。
  std::generate(v.begin(), v.end(),
    [ix = 0]() mutable {
      return ix++;
    });
  std::random_device rd;
  std::default_random_engine rng{rd()};
  std::shuffle(v.begin(), v.end(), rng);
  return v;
}

// 按完整桶实例键计算配置登记和指定桶领取共用的分片号。
static inline int get_lc_index(CephContext *cct,
			       const std::string& shard_id)
{
  // 分片数量与管理器初始化时使用相同上限。
  int max_objs =
    (cct->_conf->rgw_lc_max_objs > HASH_PRIME ? HASH_PRIME :
     cct->_conf->rgw_lc_max_objs);
  /* n.b. review hash algo */
  // 两次取模要求配置提供非零分片数。
  int index = ceph_str_hash_linux(shard_id.c_str(),
				  shard_id.size()) % HASH_PRIME % max_objs;
  return index;
}

// 把桶键映射到与后台名称数组一致的调度对象名。
static inline void get_lc_oid(CephContext *cct,
			      const std::string& shard_id, string *oid)
{
  /* n.b. review hash algo */
  // 先确定分片号，再拼接固定前缀和十进制后缀。
  int index = get_lc_index(cct, shard_id);
  *oid = lc_oid_prefix;
  char buf[32];
  snprintf(buf, 32, ".%d", index);
  oid->append(buf);
  return;
}

// 租户、桶名和实例标记共同区分同名重建前后的调度记录。
static std::string get_bucket_lc_key(const rgw_bucket& bucket){
  return string_join_reserve(':', bucket.tenant, bucket.name, bucket.marker);
}

// 根据是否指定桶选择直接领取或遍历所有调度分片。
int RGWLC::process(LCWorker* worker,
		   const std::unique_ptr<rgw::sal::Bucket>& optional_bucket,
		   bool once = false)
{
  int ret = 0;
  // 锁租期按秒计算，范围仅覆盖分片状态操作。
  int max_secs = cct->_conf->rgw_lc_lock_max_time;

  // 指定桶路径不遍历其他条目，也不执行末尾的驱动过期扫描。
  if (optional_bucket) {
    /* if a bucket is provided, this is a single-bucket run, and
     * can be processed without traversing any state entries (we
     * do need the entry {pro,epi}logue which update the state entry
     * for this bucket) */
    // 使用桶实例键直接定位分片和条目。
    auto bucket_lc_key = get_bucket_lc_key(optional_bucket->get_key());
    auto index = get_lc_index(driver->ctx(), bucket_lc_key);
    // 仍需通过领取与收尾步骤维护共享状态。
    ret = process_bucket(index, max_secs, worker, bucket_lc_key, once);
    return ret;
  } else {
    /* generate an index-shard sequence unrelated to any other
     * that might be running in parallel */
    std::string all_buckets{""};
    // 每个工作线程独立生成分片访问顺序。
    vector<int> shard_seq = random_sequence(max_objs);
    // 单次标志传给每个分片，外层仍遍历全部分片。
    for (auto index : shard_seq) {
      ret = process(index, max_secs, worker, once);
      // 分片处理若返回负值则提前结束全局遍历。
      if (ret < 0)
	return ret;
    }
  }

  // RADOS 在此另扫对象过期分片，DBStore 的实现直接返回零。
  ret = driver->process_expired_objects(this, null_yield);
  // 驱动接口返回布尔值，转成整数只能是零或一，无法进入负值分支。
  if (ret < 0) {
    ldpp_dout(this, 5) << "RGWLC::process_expired_objects: failed, "
	          << " worker ix: " << worker->ix << dendl;
  }

  return 0;
}

// 判断处理中条目是否满足自动接管条件。
bool RGWLC::expired_session(time_t started, time_t lc_start_time) {
  // 未开启自动清理时不因时间推移接管。
  if (! cct->_conf->rgwlc_auto_session_clear) {
    return false;
  }
  // lc_start_time is greater than last time when bucket was updated, then
  // session is confirmed expired
  // 常规模式比较桶领取时间和本工作线程的轮次起点。
  if (cct->_conf->rgw_lc_debug_interval <= 0) {
    // 只有严格早于本轮起点的会话才视为过期。
    if (lc_start_time > started) {
      return true;
    }
    return false;
  }
  time_t interval = cct->_conf->rgw_lc_debug_interval;

  auto now = time(nullptr);

  ldpp_dout(this, 16) << "RGWLC::expired_session"
	   << " started: " << started
	   << " interval: " << interval << "(*2==" << 2*interval << ")"
	   << " now: " << now
	   << dendl;

  // 短周期模式要求领取时间距今严格超过两个间隔。
  return (started + 2*interval < now);
}

// 为每次桶处理重新计算绝对截止时间。
time_t RGWLC::thread_stop_at()
{
  // 常规预算为一天，配置短周期时使用对应秒数。
  uint64_t interval = (cct->_conf->rgw_lc_debug_interval > 0)
    ? cct->_conf->rgw_lc_debug_interval : secs_in_a_day;

  return time(nullptr) + interval;
}

// unique_lock expects an unlock() taking no arguments, but
// LCSerializer::unlock() requires two. create an adapter that binds these
// additional args
// 把已取得的存储层分片锁适配为作用域退出时自动释放的锁。
struct LCLockAdapter {
  // 借用外层持有的序列化器，保护期不能超过其寿命。
  rgw::sal::LCSerializer& serializer;
  // 释放锁时沿用调用方上下文。
  const DoutPrefixProvider* dpp = nullptr;
  // 保留解锁时传给存储层的挂起方式。
  optional_yield y;

  // 供显式解锁和持锁早退共用。
  void unlock() {
    serializer.unlock(dpp, y);
  }
};

// 按指定桶键独立领取，避免改动分片的遍历位置。
int RGWLC::process_bucket(int index, int max_lock_secs, LCWorker* worker,
			  const std::string& bucket_entry_marker,
			  bool once = false)
{
  ldpp_dout(this, 5) << "RGWLC::process_bucket(): ENTER: "
	  << "index: " << index << " worker ix: " << worker->ix
	  << dendl;

  int ret = 0;
  // 用工作线程名标识本次分片取锁请求。
  std::unique_ptr<rgw::sal::LCSerializer> serializer =
    sal_lc->get_serializer(lc_index_lock_name, obj_names[index],
			   worker->thr_name());
  // 租期非正时拒绝领取并提示稍后再试。
  if (max_lock_secs <= 0) {
    return -EAGAIN;
  }

  const ceph::timespan time = std::chrono::seconds(max_lock_secs);
  // 取得分片锁后才能把读取状态与标记占用串联起来。
  ret = serializer->try_lock(this, time, null_yield);
  // 指定桶遇到锁冲突直接返回忙，不使用全分片退避循环。
  if (ret == -EBUSY || ret == -EEXIST) {
    /* already locked by another lc processor */
    ldpp_dout(this, 0) << "RGWLC::process_bucket() failed to acquire lock on "
		       << obj_names[index] << dendl;
    return -EBUSY;
  }
  // 其他锁错误在这里按零返回，未执行桶任务。
  if (ret < 0)
    return 0;

  // 把已经取得的锁交给作用域管理，后续早退自动解锁。
  auto lock_adapter = LCLockAdapter{*serializer, this, null_yield};
  std::unique_lock<LCLockAdapter> lock(lock_adapter, std::adopt_lock);

  rgw::sal::LCEntry entry;
  // 直接查找完整桶键，不使用分片头的下一桶游标。
  ret = sal_lc->get_entry(this, null_yield, obj_names[index],
                          bucket_entry_marker, entry);
  if (ret >= 0) {
    // 已有在途状态时必须先判断是否可以接管。
    if (entry.status == lc_processing) {
      // 过期只允许继续领取，未另行写回初始状态。
      if (expired_session(entry.start_time, worker->lc_start_time)) {
        ldpp_dout(this, 5) << "RGWLC::process_bucket(): STALE lc session found for: " << entry
			   << " index: " << index << " worker ix: " << worker->ix
			   << " (clearing)"
			   << dendl;
      } else {
	ldpp_dout(this, 5) << "RGWLC::process_bucket(): ACTIVE entry: "
			   << entry
			   << " index: " << index
			   << " worker ix: " << worker->ix
			   << dendl;
	// 活跃会话保留给原处理者，返回读取结果。
	return ret;
      }
    }
  }

  /* do nothing if no bucket */
  // 读取失败或得到空桶键时没有可执行任务。
  if ((ret < 0) || entry.bucket.empty()) {
    return ret;
  }

  ldpp_dout(this, 5) << "RGWLC::process_bucket(): START entry 1: " << entry
		     << " index: " << index << " worker ix: " << worker->ix
		     << dendl;

  // 指定桶路径只改状态，沿用读到的开始时间。
  entry.status = lc_processing;
  // 持锁写入占用状态，失败时不执行对象操作。
  ret = sal_lc->set_entry(this, null_yield, obj_names[index], entry);
  if (ret < 0) {
    ldpp_dout(this, 0) << "RGWLC::process_bucket() failed to set obj entry "
		       << obj_names[index] << entry.bucket << entry.status
		       << dendl;
    return ret;
  }

  ldpp_dout(this, 5) << "RGWLC::process_bucket(): START entry 2: " << entry
		     << " index: " << index << " worker ix: " << worker->ix
		     << dendl;

  // 释放分片锁后其余处理器可领取同分片的其他桶。
  lock.unlock();
  // 为本桶单独计算截止时间并同步等待扫描收尾。
  ret = bucket_lc_process(entry.bucket, worker, thread_stop_at(), once);
  ldpp_dout(this, 5) << "RGWLC::process_bucket(): END entry 2: " << entry
    << " index: " << index << " worker ix: " << worker->ix << " ret: " << ret << dendl;
  // 重新取锁处理状态，最终返回的仍是桶扫描结果。
  bucket_lc_post(index, max_lock_secs, entry, ret, worker);

  return ret;
} /* RGWLC::process_bucket */

// 判断空游标能否从分片首项重新开始。
static inline bool allow_shard_rollover(CephContext* cct, time_t now, time_t shard_rollover_date)
{
  /* return true iff:
   *    - non-debug scheduling is in effect, and
   *    - the current shard has not rolled over in the last 24 hours
   */
  // 常规轮转须严格超过一天，未登记轮转时间或启用短周期也可重开。
  if (((shard_rollover_date < now) &&
       (now - shard_rollover_date > secs_in_a_day)) ||
      (! shard_rollover_date /* no rollover date stored */) ||
      (cct->_conf->rgw_lc_debug_interval > 0 /* defaults to -1 == disabled */)) {
    return true;
  }
  return false;
} /* allow_shard_rollover */

// 按领取时间所属周期判断已完成任务是否需要跳过。
static inline bool already_run_today(CephContext* cct, time_t start_date)
{
  struct tm bdt;
  time_t begin_of_day;
  utime_t now = ceph_clock_now();
  localtime_r(&start_date, &bdt);

  // 短周期按当前纪元秒对间隔取余，得到本周期起点。
  if (const auto interval = cct->_conf->rgw_lc_debug_interval; interval > 0) {
    // compare start_date against the beginning of the current interval
    const auto remainder = now.sec() % interval;
    const time_t interval_start = now.sec() - remainder;
    return start_date >= interval_start;
  }

  // 常规模式取领取日期的本地零点作为基准。
  bdt.tm_hour = 0;
  bdt.tm_min = 0;
  bdt.tm_sec = 0;
  begin_of_day = mktime(&bdt);
  // 距该零点不足固定一天就视为本轮已经运行。
  if (now - begin_of_day < secs_in_a_day)
    return true;
  else
    return false;
} /* already_run_today */

// 在分片锁内查找当前桶的后继并持久化下一领取位置。
inline int RGWLC::advance_head(const std::string& lc_shard,
			       rgw::sal::LCHead& head,
			       const rgw::sal::LCEntry& entry,
			       time_t start_date)
{
  int ret{0};
  rgw::sal::LCEntry next_entry;

  // RADOS 取当前键之后的首项，DBStore 和 POSIX 共用的查询只回填开始时间非零的条目。
  ret = sal_lc->get_next_entry(this, null_yield, lc_shard,
                               entry.bucket, next_entry);
  // 查找失败时不写入推测的下一位置。
  if (ret < 0) {
    ldpp_dout(this, 0) << "RGWLC::process() failed to get obj entry "
		       << lc_shard << dendl;
    goto exit;
  }

  /* save the next position */
  // 保存的是待领取桶键，不能据此断言当前桶已完成。
  head.marker = next_entry.bucket;
  head.start_date = start_date;

  // 游标写入与此前的条目状态写入是两次独立操作。
  ret = sal_lc->put_head(this, null_yield, lc_shard, head);
  // 写头失败会传回错误，已写入的占用状态不会自动撤销。
  if (ret < 0) {
    ldpp_dout(this, 0) << "RGWLC::process() failed to put head "
		       << lc_shard
		       << dendl;
    goto exit;
  }
exit:
  return ret;
} /* advance head */

// 检查本地分片头是否已经走到尾部。
inline int RGWLC::check_if_shard_done(const std::string& lc_shard,
				rgw::sal::LCHead& head, int worker_ix)
{
  int ret{0};

  // 仅在后继桶键为空时尝试记录本轮结束时间。
  if (head.marker.empty()) {
    /* done with this shard */
    ldpp_dout(this, 5) <<
      "RGWLC::process() next_entry not found. cycle finished lc_shard="
       << lc_shard << " worker=" << worker_ix
       << dendl;
      // 轮转时间用于限制其他工作线程立即从头重扫。
      head.shard_rollover_date = ceph_clock_now();
      // 将结束时间连同空游标一并写回分片。
      ret = sal_lc->put_head(this, null_yield, lc_shard, head);
      if (ret < 0) {
        ldpp_dout(this, 0) << "RGWLC::process() failed to put head "
                           << lc_shard
	  	                     << dendl;
      }
      // 即使写回失败也用一表示本次遍历到尾。
      ret = 1; // to mark that shard is done
  }
  return ret;
}

// 跳过条目时推进游标并区分继续、到尾和推进失败。
inline int RGWLC::update_head(const std::string& lc_shard,
			       rgw::sal::LCHead& head,
			       rgw::sal::LCEntry& entry,
			       time_t start_date, int worker_ix)
{
  int ret{0};

	// 先保存后继位置，失败则不再判断轮转。
	ret = advance_head(lc_shard, head, entry, start_date);
    if (ret != 0) {
      ldpp_dout(this, 0) << "RGWLC::update_head() failed to advance head "
		         << lc_shard
		         << dendl;
	  goto exit;
	}

  // 空后继会在这里登记本轮结束时间。
  ret = check_if_shard_done(lc_shard, head, worker_ix);
  if (ret < 0) {
      ldpp_dout(this, 0) << "RGWLC::update_head() failed to check if shard is done "
		         << lc_shard
		         << dendl;
  }

exit:
  return ret;
}

// 反复在锁内领取一个桶、锁外扫描、重新取锁回写结果。
int RGWLC::process(int index, int max_lock_secs, LCWorker* worker,
		   bool once = false)
{
  int ret{0};
  // 选定本轮共用的调度对象，桶索引本身另有分片。
  const auto& lc_shard = obj_names[index];

  // 分片头保存领取游标，桶条目单独保存会话状态。
  rgw::sal::LCHead head;
  rgw::sal::LCEntry entry; //string = bucket_name:bucket_id, start_time, int = LC_BUCKET_STATUS

  ldpp_dout(this, 5) << "RGWLC::process(): ENTER: "
	  << "index: " << index << " worker ix: " << worker->ix
	  << dendl;

  // RADOS 按分片获取有租期的排他锁，DBStore 和 POSIX 的生命周期锁接口直接返回成功。
  std::unique_ptr<rgw::sal::LCSerializer> lock =
    sal_lc->get_serializer(lc_index_lock_name, lc_shard, worker->thr_name());

  const ceph::timespan lock_for_s = std::chrono::seconds(max_lock_secs);
  // 首次领取和处理后的重新取锁复用同一判定。
  const auto& lock_lambda = [&]() {
    int ret = lock->try_lock(this, lock_for_s, null_yield);
    // 只有返回零才视为已经取得分片锁。
    if (ret == 0) {
      return true;
    }
    // 锁竞争与其他取锁错误都交给外层退避重试。
    if (ret == -EBUSY || ret == -EEXIST) {
      /* already locked by another lc processor */
      return false;
    }
    return false;
  };

  // retrying longer, so that you wait for at least for |max_lock_secs| which
  // has a default value of 90 seconds.
  // 最多尝试五十次，失败等待按一百毫秒的步长递增。
  SimpleBackoff shard_lock(50 /* max retries */, 50ms);
  // 耗尽后放弃本分片并返回零，让外层继续其他分片。
  if (! shard_lock.wait_backoff(lock_lambda)) {
    ldpp_dout(this, 0) << "RGWLC::process(): failed to acquire lock on "
		       << lc_shard << " after " << shard_lock.get_retries()
		       << dendl;
    return 0;
  }

  do {
    utime_t now = ceph_clock_now();

    /* preamble: find an inital bucket/marker */
    // 每次循环重新读共享分片头，锁外扫描期间其他线程可能已推进。
    ret = sal_lc->get_head(this, null_yield, lc_shard, head);
    // 无法确定领取位置时停止本分片并走统一解锁。
    if (ret < 0) {
      ldpp_dout(this, 0) << "RGWLC::process() failed to get obj head "
          << lc_shard << ", ret=" << ret << dendl;
      break;
    }

    /* if there is nothing at head, try to reinitialize head.marker with the
     * first entry in the queue */
    // 空游标且允许轮转时才从首条记录重新开始。
    if (head.marker.empty() &&
	allow_shard_rollover(cct, now, head.shard_rollover_date) /* prevent multiple passes by diff.
								  * rgws,in same cycle */) {

      ldpp_dout(this, 5) << "RGWLC::process() process shard rollover lc_shard=" << lc_shard
			 << " head.marker=" << head.marker
			 << " head.shard_rollover_date=" << head.shard_rollover_date
			 << dendl;

      vector<rgw::sal::LCEntry> entries;
      // 只列一条作为本轮首桶，避免提前占用其余桶。
      int ret = sal_lc->list_entries(this, null_yield, lc_shard,
                                     head.marker, 1, entries);
      // 首条读取失败时不修改分片头。
      if (ret < 0) {
	ldpp_dout(this, 0) << "RGWLC::process() sal_lc->list_entries(lc_shard, head.marker, 1, "
			   << "entries) returned error ret==" << ret << dendl;
        break;
      }
      // 有首项才建立新轮次的本地头状态。
      if (entries.size() > 0) {
	entry = std::move(entries.front());
	head.marker = entry.bucket;
	head.start_date= now;
	// 清除上轮结束时间，后续推进时随头一起持久化。
	head.shard_rollover_date = 0;
      }
    } else {
      ldpp_dout(this, 0) << "RGWLC::process() head.marker !empty() at START for shard=="
			 << lc_shard << " head last stored at "
			 << rgw_to_asctime(utime_t(head.start_date, 0))
			 << dendl;

      /* fetches the entry pointed to by head.bucket */
      // 未获准轮转的空游标也会传给后端查键，下面按查键结果决定是否推进。
      ret = sal_lc->get_entry(this, null_yield, lc_shard,
                              head.marker, entry);
      // 游标指向的桶已被移除时，以旧键为起点寻找后继。
      if (ret == -ENOENT) {
        /* skip to next entry */
        rgw::sal::LCEntry tmp_entry;
        tmp_entry.bucket = head.marker;

        // 推进失败或已到末尾都退出本分片。
        if (update_head(lc_shard, head, tmp_entry, now, worker->ix) != 0) {
          break;
        }
        // 继续循环时重读已经推进的分片头。
        continue;
      }
      // 其他读取错误不能按缺失条目处理。
      if (ret < 0) {
	ldpp_dout(this, 0) << "RGWLC::process() sal_lc->get_entry(lc_shard, head.marker, entry) "
			   << "returned error ret==" << ret << dendl;
        break;
      }
    }

    // 只有非空桶键才能参与会话检查与领取。
    if (!entry.bucket.empty()) {
      // 处理中状态需区分遗留会话和仍在执行的会话。
      if (entry.status == lc_processing) {
        // 允许接管时沿用当前条目，稍后覆盖开始时间。
        if (expired_session(entry.start_time, worker->lc_start_time)) {
          ldpp_dout(this, 5)
              << "RGWLC::process(): STALE lc session found for: " << entry
              << " index: " << index << " worker ix: " << worker->ix
              << " (clearing)" << dendl;
        } else {
          ldpp_dout(this, 5)
              << "RGWLC::process(): ACTIVE entry: " << entry
              << " index: " << index << " worker ix: " << worker->ix << dendl;
	  /* skip to next entry */
	  // 活跃桶只推进游标，不替原处理者写回结果。
	  if (update_head(lc_shard, head, entry, now, worker->ix) != 0) {
            break;
          }
          continue;
        }
      } else {
	// 只跳过本周期已完成的桶，失败条目仍可重新领取。
	if ((entry.status == lc_complete) &&
	    already_run_today(cct, entry.start_time)) {
	  ldpp_dout(this, 5) << "RGWLC::process() worker ix: " << worker->ix
			     << " SKIP processing for already-processed bucket " << entry.bucket
			     << dendl;
	  /* skip to next entry */
	      // 跳过已完成条目也需要持久化下一领取位置。
	      if (update_head(lc_shard, head, entry, now, worker->ix) != 0) {
            break;
          }
          continue;
        }
      }
    } else {
      ldpp_dout(this, 5) << "RGWLC::process() entry.bucket.empty() == true at START 1"
			 << " (this is possible mainly before any lc policy has been stored"
			 << " or after removal of an lc_shard object)"
                         << dendl;
      // 空桶键结束本次遍历，不建立空任务。
      break;
    }

    /* When there are no more entries to process, entry will be
     * equivalent to an empty marker and so the following resets the
     * processing for the shard automatically when processing is
     * finished for the shard */
    ldpp_dout(this, 5) << "RGWLC::process(): START entry 1: " << entry
	    << " index: " << index << " worker ix: " << worker->ix
	    << dendl;

    // 在锁内同时更新桶的处理中状态与领取秒数。
    entry.status = lc_processing;
    entry.start_time = now;

    // 先保存领取状态，再把分片头交给下一位处理者。
    ret = sal_lc->set_entry(this, null_yield, lc_shard, entry);
    // 状态写入失败就停止，不能在未登记占用时扫描。
    if (ret < 0) {
      ldpp_dout(this, 0) << "RGWLC::process() failed to set obj entry "
	      << lc_shard << entry.bucket << entry.status << dendl;
      break;
    }

    /* advance head for next waiter, then process */
    // 推进失败时条目可能已处于处理中，后续能否接管取决于会话判断。
    if (advance_head(lc_shard, head, entry, now) < 0) {
      break;
    }

    ldpp_dout(this, 5) << "RGWLC::process(): START entry 2: " << entry
	    << " index: " << index << " worker ix: " << worker->ix
	    << dendl;

    /* drop lock so other instances can make progress while this
     * bucket is being processed */
    // 释放的只是调度分片锁，桶条目仍保留处理中状态。
    lock->unlock(this, null_yield);
    // 锁外完成本桶扫描和在途协程等待。
    ret = bucket_lc_process(entry.bucket, worker, thread_stop_at(), once);
    ldpp_dout(this, 5) << "RGWLC::process(): END entry 2: " << entry
      << " index: " << index << " worker ix: " << worker->ix << " ret: " << ret << dendl;

    /* postamble */
    //bucket_lc_post(index, max_lock_secs, entry, ret, worker);
    // 回写取锁耗尽后直接返回零，桶可能仍标为处理中，后续接管要通过会话检查。
    if (! shard_lock.wait_backoff(lock_lambda)) {
      ldpp_dout(this, 0) << "RGWLC::process(): failed to acquire lock on "
			 << lc_shard << " after " << shard_lock.get_retries()
			 << dendl;
      return 0;
    }

    // 不存在或实例标记失配时清除旧桶条目。
    if (ret == -ENOENT) {
      /* XXXX are we SURE the only way result could == ENOENT is when
       * there is no such bucket?  It is currently the value returned
       * from bucket_lc_process(...) */
      ret = sal_lc->rm_entry(this, null_yield, lc_shard, entry);
      // 删除条目失败可能来自竞争，这里仍继续判断分片是否结束。
      if (ret < 0) {
        ldpp_dout(this, 0) << "RGWLC::process() failed to remove entry "
			   << lc_shard << " (nonfatal)"
			   << dendl;
	/* not fatal, could result from a race */
      }
    } else {
      // 其他桶级负值写成失败，供下一次遍历重新判断。
      if (ret < 0) {
        entry.status = lc_failed;
      } else {
        // 正常跳过或预算耗尽也可能返回零并记为完成。
        entry.status = lc_complete;
      }
      // 重新加锁后直接写领取时的条目副本，没有重读会话做条件比较。
      ret = sal_lc->set_entry(this, null_yield, lc_shard, entry);
      // 状态写回失败中断本分片，原占用记录可能继续存在。
      if (ret < 0) {
        ldpp_dout(this, 0) << "RGWLC::process() failed to set entry on lc_shard="
                           << lc_shard << " entry=" << entry
                           << dendl;
        /* fatal, locked */
        break;
      }
    }

    // 此处检查解锁前保存的本地头，下一轮领取才会重读共享头。
    if (check_if_shard_done(lc_shard, head, worker->ix) != 0) {
      break;
    }
  // 单次模式每分片只走一轮，即使本轮只跳过一个桶，continue 也会检查这里。
  } while(1 && !once && !going_down());

  // 所有持锁跳出路径在此释放锁，分片函数统一返回零。
  lock->unlock(this, null_yield);
  return 0;
}

// 按配置启动工作线程，每个线程可遍历全部分片。
void RGWLC::start_processor()
{
  auto maxw = cct->_conf->rgw_lc_max_worker;
  workers.reserve(maxw);
  // 线程编号区分同一管理器中的工作实例。
  for (int ix = 0; ix < maxw; ++ix) {
    auto worker  =
      std::make_unique<RGWLC::LCWorker>(this /* dpp */, cct, this, ix);
    // 启动后将线程所有权移入管理器容器。
    worker->create((string{"rgw_lc_"} + to_string(ix)).c_str());
    workers.emplace_back(std::move(worker));
  }
}

// 先发布退出标志，再逐个唤醒并等待工作线程。
void RGWLC::stop_processor()
{
  // 在通知前让各工作循环可以观察到停机请求。
  down_flag = true;
  for (auto& worker : workers) {
    // 唤醒只影响定时等待，不会取消已经派发的桶任务。
    worker->stop();
    // 等待线程真正退出后才能销毁其工作状态。
    worker->join();
  }
  // 所有线程已退出，此时才释放工作实例。
  workers.clear();
}

unsigned RGWLC::get_subsys() const
{
  return dout_subsys;
}

std::ostream& RGWLC::gen_prefix(std::ostream& out) const
{
  return out << "lifecycle: ";
}

// 请求结束本线程的定时等待，实际退出由共享标志决定。
void RGWLC::LCWorker::stop()
{
  // 与定时等待共用互斥量，通知本身不会保存为后续唤醒条件。
  std::lock_guard l{lock};
  cond.notify_all();
}

// 以原子读取观察管理器的退出请求。
bool RGWLC::going_down()
{
  return down_flag;
}

// 根据本地时钟和配置的起止分钟决定是否允许启动。
bool RGWLC::LCWorker::should_work(utime_t& now)
{
  int start_hour = 0;
  int start_minute = 0;
  int end_hour = 23;
  int end_minute = 59;
  // 用全天默认值承接配置中的起止时分。
  string worktime = cct->_conf->rgw_lifecycle_work_time;
  sscanf(worktime.c_str(),"%d:%d-%d:%d",&start_hour, &start_minute,
	 &end_hour, &end_minute);
  struct tm bdt;
  time_t tt = now.sec();
  // 将当前秒数转成工作窗口使用的本地时间。
  localtime_r(&tt, &bdt);

  // next-day adjustment if the configured end_hour is less than start_hour
  // 结束小时较小时把午夜后的时段折算到次日。
  if (end_hour < start_hour) {
    bdt.tm_hour = bdt.tm_hour > end_hour ? bdt.tm_hour : bdt.tm_hour + hours_in_a_day;
    end_hour += hours_in_a_day;
  }

  if (cct->_conf->rgw_lc_debug_interval > 0) {
	  /* We're debugging, so say we can run */
	  return true;
  // 起止分钟均包含在允许启动的范围内。
  } else if ((bdt.tm_hour*60 + bdt.tm_min >= start_hour*60 + start_minute) &&
		     (bdt.tm_hour*60 + bdt.tm_min <= end_hour*60 + end_minute)) {
	  return true;
  } else {
	  return false;
  }

}

// 根据本轮结束时间计算下一次唤醒的等待秒数。
int RGWLC::LCWorker::schedule_next_start_time(utime_t &start, utime_t& now)
{
  int secs;

  // 短周期对齐下一个间隔边界，正好整除时等待完整间隔。
  if (const auto interval = cct->_conf->rgw_lc_debug_interval; interval > 0) {
	// schedule for the next interval
	const auto remainder = now.sec() % interval;
	secs = interval - remainder;
	if (secs < 0)
	  secs = 0;
	return (secs);
  }

  int start_hour = 0;
  int start_minute = 0;
  int end_hour = 23;
  int end_minute = 59;
  // 常规模式只需要下一次窗口的起始时分。
  string worktime = cct->_conf->rgw_lifecycle_work_time;
  sscanf(worktime.c_str(),"%d:%d-%d:%d",&start_hour, &start_minute, &end_hour,
	 &end_minute);
  struct tm bdt;
  time_t tt = now.sec();
  time_t nt;
  // 以当前本地日期重建今天的窗口起点。
  localtime_r(&tt, &bdt);
  bdt.tm_hour = start_hour;
  bdt.tm_min = start_minute;
  bdt.tm_sec = 0;
  nt = mktime(&bdt);
  secs = nt - tt;

  // 今日起点已到或已过时加上固定一天的秒数。
  return secs > 0 ? secs : secs + secs_in_a_day;
}

// 工作线程的停止与等待由管理器在析构前完成。
RGWLC::LCWorker::~LCWorker()
{
} /* ~LCWorker */

list<RGWLifecycleConfiguration> RGWLifecycleConfiguration::generate_test_instances()
{
  list<RGWLifecycleConfiguration> o;
  o.emplace_back();
  return o;
}

// 为登记、移除和修复桶调度项提供同一分片锁范围。
template<typename F>
static int guard_lc_modify(const DoutPrefixProvider *dpp,
                           rgw::sal::Driver* driver,
			   rgw::sal::Lifecycle* sal_lc,
			   const rgw_bucket& bucket, const string& cookie,
			   const F& f) {
  CephContext *cct = driver->ctx();

  // 按桶实例构造与后台扫描相同的条目键。
  auto bucket_lc_key = get_bucket_lc_key(bucket);
  string oid; 
  // 由完整键定位需要串行修改的调度对象。
  get_lc_oid(cct, bucket_lc_key, &oid);

  /* XXX it makes sense to take shard_id for a bucket_id? */
  rgw::sal::LCEntry entry;
  // 回调得到的是新构造的初始条目，不继承原处理进度。
  entry.bucket = bucket_lc_key;
  entry.status = lc_uninitial;
  int max_lock_secs = cct->_conf->rgw_lc_lock_max_time;

  // 使用调用方提供的标识与后台领取竞争同一分片锁。
  std::unique_ptr<rgw::sal::LCSerializer> lock =
    sal_lc->get_serializer(lc_index_lock_name, oid, cookie);
  const ceph::timespan time = std::chrono::seconds(max_lock_secs);

  int ret;
  uint16_t retries{0};

  // due to reports of starvation trying to save lifecycle policy, try hard
  do {
    // 尝试取得以秒为租期的锁，这里使用同步等待方式。
    ret = lock->try_lock(dpp, time, null_yield);
    // 只有锁忙或已存在才进入固定间隔重试。
    if (ret == -EBUSY || ret == -EEXIST) {
      ldpp_dout(dpp, 0) << "RGWLC::RGWPutLC() failed to acquire lock on "
			<< oid << ", retry in 100ms, ret=" << ret << dendl;
      // 每次竞争失败先等待一百毫秒。
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      // the typical S3 client will time out in 60s
      // 初次尝试之外最多再试五百次。
      if(retries++ < 500) {
	continue;
      }
    }
    // 其他错误或竞争次数耗尽时不调用修改回调。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "RGWLC::RGWPutLC() failed to acquire lock on "
          << oid << ", ret=" << ret << dendl;
      break;
    }
    // 取锁成功后只执行一次条目变更，回调错误不会在此重试。
    ret = f(sal_lc, oid, entry);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "RGWLC::RGWPutLC() failed to set entry on "
          << oid << ", ret=" << ret << dendl;
    }
    break;
  } while(true);
  // 共用出口即使在取锁失败后也会调用解锁，返回值仍取原操作结果。
  lock->unlock(dpp, null_yield);
  return ret;
}

// 先按需保存桶策略，再单独登记后台扫描任务。
int RGWLC::set_bucket_config(const DoutPrefixProvider* dpp, optional_yield y,
                             rgw::sal::Bucket* bucket,
                             const rgw::sal::Attrs& bucket_attrs,
                             RGWLifecycleConfiguration *config)
{
  int ret{0};
  // 复制调用方属性，避免直接改动输入集合。
  rgw::sal::Attrs attrs = bucket_attrs;
  // 元数据同步传空配置时沿用已写好的属性，仅更新调度索引。
  if (config) {
    /* if no RGWLifecycleconfiguration provided, it means
     * RGW_ATTR_LC is already valid and present */
    bufferlist lc_bl;
    // 序列化原始规则表，执行用的前缀表在扫描时重建。
    config->encode(lc_bl);
    attrs[RGW_ATTR_LC] = std::move(lc_bl);

    // 桶属性写入失败时不创建新的调度项。
    ret = bucket->merge_and_store_attrs(dpp, attrs, y);
    if (ret < 0) {
      return ret;
    }
  }

  rgw_bucket& b = bucket->get_key();


  // 分片登记与属性写入分开完成，登记失败不会撤销已写策略。
  ret = guard_lc_modify(dpp, driver, sal_lc.get(), b, cookie,
			[&](rgw::sal::Lifecycle* sal_lc, const string& oid,
			    rgw::sal::LCEntry& entry) {
    // 以初始状态写入桶键，使后续扫描重新评估配置。
    return sal_lc->set_entry(dpp, y, oid, entry);
  });

  return ret;
}

// 按调用方要求删除桶属性，并独立移除本地调度记录。
int RGWLC::remove_bucket_config(const DoutPrefixProvider* dpp, optional_yield y,
                                rgw::sal::Bucket* bucket, bool update_attrs)
{
  rgw_bucket& b = bucket->get_key();
  int ret{0};

  // remove the lifecycle attr if present. if not, try to remove from
  // the 'lc list' anyway
  rgw::sal::Attrs& attrs = bucket->get_attrs();
  // 同步路径可跳过属性写入，属性本就不存在时也继续清理调度项。
  if (update_attrs && attrs.erase(RGW_ATTR_LC)) {
    // 仅在实际移除属性后持久化桶信息。
    ret = bucket->put_info(dpp, false, real_time(), y);
    // 桶写入失败立即返回，尚未尝试删除分片项。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "RGWLC::RGWDeleteLC() failed to set attrs on bucket="
			 << b.name << " returned err=" << ret << dendl;
      return ret;
    }
  }

  // 持分片锁删除任务，失败时已移除的桶策略不会自动恢复。
  ret = guard_lc_modify(dpp, driver, sal_lc.get(), b, cookie,
			[&](rgw::sal::Lifecycle* sal_lc, const string& oid,
			    rgw::sal::LCEntry& entry) {
    // 仅按当前实例键移除，避免删除同名桶其他实例的条目。
    return sal_lc->rm_entry(dpp, y, oid, entry);
  });

  return ret;
} /* RGWLC::remove_bucket_config */

// 管理器析构必须先让线程停止访问分片名称。
RGWLC::~RGWLC()
{
  // 等待后台工作完全退出。
  stop_processor();
  // 回收初始化时分配的分片名数组。
  finalize();
} /* ~RGWLC() */

namespace rgw::lc {

// 从页末目录项构造下一页起点，保留版本列举的实例语义。
rgw_obj_key list_resume_marker(const rgw_bucket_dir_entry& entry,
                               bool list_versions)
{
  // 复制目录键，避免改写当前页的版本信息。
  rgw_obj_key marker(entry.key);

  // 仅版本列举中带版本标志的空实例需要显式空版本名。
  if (list_versions && marker.instance.empty() && (entry.flags & rgw_bucket_dir_entry::FLAG_VER)) {
    marker.instance = "null";
  }

  return marker;
}

// 按桶现有属性补建缺失的生命周期调度项。
int fix_lc_shard_entry(const DoutPrefixProvider *dpp,
                       rgw::sal::Driver* driver,
		       rgw::sal::Lifecycle* sal_lc,
		       rgw::sal::Bucket* bucket)
{
  // 桶没有策略就没有待修复的调度任务。
  if (auto aiter = bucket->get_attrs().find(RGW_ATTR_LC);
      aiter == bucket->get_attrs().end()) {
    return 0;    // No entry, nothing to fix
  }

  // 用当前桶实例标记计算预期条目键和所属分片。
  auto bucket_lc_key = get_bucket_lc_key(bucket->get_key());
  std::string lc_oid;
  get_lc_oid(driver->ctx(), bucket_lc_key, &lc_oid);

  rgw::sal::LCEntry entry;
  // There are multiple cases we need to encounter here
  // 1. entry exists and is already set to marker, happens in plain buckets & newly resharded buckets
  // 2. entry doesn't exist, which usually happens when reshard has happened prior to update and next LC process has already dropped the update
  // 3. entry exists matching the current bucket id which was after a reshard (needs to be updated to the marker)
  // We are not dropping the old marker here as that would be caught by the next LC process update
  // 先在锁外查看条目，已有进度无需重置。
  int ret = sal_lc->get_entry(dpp, null_yield, lc_oid, bucket_lc_key, entry);
  if (ret == 0) {
    ldpp_dout(dpp, 5) << "Entry already exists, nothing to do" << dendl;
    return ret; // entry is already existing correctly set to marker
  }
  ldpp_dout(dpp, 5) << "lc_get_entry errored ret code=" << ret << dendl;
  // 只有明确不存在才补建，其他存储错误原样传回。
  if (ret == -ENOENT) {
    ldpp_dout(dpp, 1) << "No entry for bucket=" << bucket
			   << " creating " << dendl;
    // TODO: we have too many ppl making cookies like this!
    char cookie_buf[COOKIE_LEN + 1];
    // 本次修复单独生成分片锁标识。
    gen_rand_alphanumeric(driver->ctx(), cookie_buf, sizeof(cookie_buf) - 1);
    std::string cookie = cookie_buf;

    // 取得锁后直接写初始条目，未再次核对锁外读取的缺失状态。
    ret = guard_lc_modify(dpp,
      driver, sal_lc, bucket->get_key(), cookie,
      [dpp, &lc_oid](rgw::sal::Lifecycle* slc,
			      const string& oid,
			      rgw::sal::LCEntry& entry) {
	// 使用前面查找时算出的分片对象名写回。
	return slc->set_entry(dpp, null_yield, lc_oid, entry);
      });

  }

  return ret;
}

// 从请求所带对象信息推算当前版本的过期响应头。
std::string s3_expiration_header(
    DoutPrefixProvider* dpp, const rgw_obj_key& obj_key,
    const RGWObjTags& obj_tagset, const ceph::real_time& mtime,
    const std::map<std::string, buffer::list>& bucket_attrs)
{
  CephContext* cct = dpp->get_cct();
  RGWLifecycleConfiguration config(cct);
  std::string hdr{""};

  /* The x-amz-expiration header reports the current-version Expiration
   * lifecycle action for the object. It must never be derived from a
   * NoncurrentVersionExpiration rule, and it does not apply to a request that
   * targets a specific version: a non-empty instance here means the caller
   * asked for a particular version by versionId, so no header is returned. */
  // 指定版本的请求直接省略该头，包括显式空版本。
  if (!obj_key.instance.empty())
    return hdr;

  const auto& aiter = bucket_attrs.find(RGW_ATTR_LC);
  // 桶未配置策略时无需推算过期时间。
  if (aiter == bucket_attrs.end())
    return hdr;

  bufferlist::const_iterator iter{&aiter->second};
  try {
    // 读取原始规则以保留最终响应所需的规则标识。
    config.decode(iter);
  // 策略解码失败只省略响应头，不在这里执行过期动作。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << __func__ << "() decode life cycle config failed"
                      << dendl;
    return hdr;
  } /* catch */

  /* dump tags at debug level 16 */
  RGWObjTags::tag_map_t obj_tag_map = obj_tagset.get_tags();
  if (cct->_conf->subsys.should_gather(ceph_subsys_rgw, 16)) {
    for (const auto& elt : obj_tag_map) {
      ldpp_dout(dpp, 16) << __func__ << "() key=" << elt.first
                         << " val=" << elt.second << dendl;
    }
  }

  // 保存目前最早的候选日期和对应标识。
  std::optional<ceph::real_time> expiration_date;
  boost::optional<std::string> rule_id;

  const auto& rule_map = config.get_rule_map();
  // 按标识遍历原始规则，响应头路径没有对象大小参数。
  for (const auto& ri : rule_map) {
    const auto& rule = ri.second;
    auto& id = rule.get_id();
    auto& filter = rule.get_filter();
    // 与扫描路径一致，优先使用过滤器中的非空前缀。
    auto& prefix = filter.has_prefix() ? filter.get_prefix()
                                       : rule.get_prefix();
    // 这里只读取当前版本期限，不使用历史版本过期配置。
    auto& expiration = rule.get_expiration();

    ldpp_dout(dpp, 10) << "rule: " << ri.first << " prefix: " << prefix
                       << " expiration: "
                       << " date: " << expiration.get_date()
                       << " days: " << expiration.get_days() << dendl;

    /* skip if rule !enabled
     * if rule has prefix, skip iff object !match prefix
     * if rule has tags, skip iff object !match tags
     * note if object is current or non-current, compare accordingly
     * if rule has days, construct date expression and save iff older
     * than last saved
     * if rule has date, convert date expression and save iff older
     * than last saved
     * if the date accum has a value, format it into hdr
     */

    // 禁用规则不影响对外报告的期限。
    if (!rule.is_enabled())
      continue;

    // 非空前缀要求从对象名起始位置匹配。
    if (!prefix.empty()) {
      if (!boost::starts_with(obj_key.name, prefix))
        continue;
    }

    // 有标签条件时使用请求提供的对象标签集合。
    if (filter.has_tags()) {
      bool tag_match = false;
      const RGWObjTags& rule_tagset = filter.get_tags();
      // 规则要求的每个键和值都必须存在且相等。
      for (auto& tag : rule_tagset.get_tags()) {
        /* remember, S3 tags are {key,value} tuples */
        tag_match = true;
        auto obj_tag = obj_tag_map.find(tag.first);
        // 首个缺失键或值不一致即可淘汰整条规则。
        if (obj_tag == obj_tag_map.end() || obj_tag->second != tag.second) {
          ldpp_dout(dpp, 10) << "tag does not match obj_key=" << obj_key
                             << " rule_id=" << id << " tag=" << tag << dendl;
          tag_match = false;
          break;
        }
      }
      // 未通过全部标签检查时继续寻找其他候选。
      if (!tag_match)
        continue;
    }

    // compute a uniform expiration date (current-version Expiration only)
    std::optional<ceph::real_time> rule_expiration_date;
    const LCExpiration& rule_expiration = expiration;

    // 固定日期直接按标准时间文本解析。
    if (rule_expiration.has_date()) {
      rule_expiration_date =
          ceph::from_iso_8601(rule.get_expiration().get_date());
    } else {
      // 仅有相对天数时按修改时间推算日界线。
      if (rule_expiration.has_days()) {
        // 扣除当天已过的整秒再多加一天，即使恰在零点也会多加一天。
        rule_expiration_date =
            mtime +
            make_timespan(double(rule_expiration.get_days()) * secs_in_a_day -
                          ceph::real_clock::to_time_t(mtime) % (secs_in_a_day) +
                          secs_in_a_day);
      }
    }

    // update earliest expiration
    // 无当前期限或日期解析失败的规则不参与比较。
    if (rule_expiration_date) {
      // 跨规则取最早日期，日期相同则保留先遇到的标识。
      if ((!expiration_date) || (*expiration_date > *rule_expiration_date)) {
        expiration_date = rule_expiration_date;
        rule_id = boost::optional<std::string>(id);
      }
    }
  }

  // cond format header
  // 只有期限和标识都已确定才构造响应字段。
  if (expiration_date && rule_id) {
    auto exp = ceph::real_clock::to_time_t(*expiration_date);
    // Fri, 21 Dec 2012 00:00:00 GMT
    // 将候选时间转为格林尼治时间并与规则标识一起返回。
    auto exp_str = fmt::format("{:%a, %d %b %Y %T %Z}", fmt::gmtime(exp));
    hdr = fmt::format("expiry-date=\"{0}\", rule-id=\"{1}\"", exp_str, *rule_id);
  }

  return hdr;

} /* rgwlc_s3_expiration_header */

// 从上传时间与桶策略推算最早的中止日期及规则标识。
bool s3_multipart_abort_header(
  DoutPrefixProvider* dpp,
  const rgw_obj_key& obj_key,
  const ceph::real_time& mtime,
  const std::map<std::string, buffer::list>& bucket_attrs,
  ceph::real_time& abort_date,
  std::string& rule_id)
{
  CephContext* cct = dpp->get_cct();
  RGWLifecycleConfiguration config(cct);

  const auto& aiter = bucket_attrs.find(RGW_ATTR_LC);
  // 无策略时返回假，调用方无需输出上传中止响应头。
  if (aiter == bucket_attrs.end())
    return false;

  bufferlist::const_iterator iter{&aiter->second};
  try {
    // 从桶属性解析各条上传过期条件。
    config.decode(iter);
  // 配置损坏时不填写任何输出参数。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << __func__
                      <<  "() decode life cycle config failed"
                      << dendl;
    return false;
  } /* catch */

  // 先在局部保存最早日期，避免未命中时改写调用方结果。
  std::optional<ceph::real_time> abort_date_tmp;
  // 标识视图借用当前配置，返回前复制到输出字符串。
  std::optional<std::string_view> rule_id_tmp;
  const auto& rule_map = config.get_rule_map();
  // 比较所有启用且前缀匹配的上传期限。
  for (const auto& ri : rule_map) {
    const auto& rule = ri.second;
    const auto& id = rule.get_id();
    const auto& filter = rule.get_filter();
    // 过滤器前缀缺省时使用顶层旧式前缀。
    const auto& prefix = filter.has_prefix()?filter.get_prefix():rule.get_prefix();
    const auto& mp_expiration = rule.get_mp_expiration();
    // 禁用规则不贡献中止日期。
    if (!rule.is_enabled()) {
      continue;
    }
    // 非空前缀必须匹配上传对象名。
    if(!prefix.empty() && !boost::starts_with(obj_key.name, prefix)) {
      continue;
    }

    std::optional<ceph::real_time> rule_abort_date;
    // 只有上传中止天数参与计算，普通对象期限不适用。
    if (mp_expiration.has_days()) {
      // 按固定每日秒数推到指定天数后的下一日界线。
      rule_abort_date = std::optional<ceph::real_time>(
              mtime + make_timespan(mp_expiration.get_days() * secs_in_a_day - ceph::real_clock::to_time_t(mtime)%(secs_in_a_day) + secs_in_a_day));
    }

    // update earliest abort date
    // 没有中止期限的规则不改变当前最早日期。
    if (rule_abort_date) {
      // 严格更早才替换日期和规则标识。
      if ((! abort_date_tmp) ||
          (*abort_date_tmp > *rule_abort_date)) {
        abort_date_tmp =
                std::optional<ceph::real_time>(rule_abort_date);
        rule_id_tmp = std::optional<std::string_view>(id);
      }
    }
  }
  // 同时命中日期和标识才写回并允许调用方输出响应头。
  if (abort_date_tmp && rule_id_tmp) {
    abort_date = *abort_date_tmp;
    rule_id = *rule_id_tmp;
    return true;
  } else {
    return false;
  }
}

} /* namespace rgw::lc */

void lc_op::dump(Formatter *f) const
{
  f->dump_bool("status", status);
  f->dump_bool("dm_expiration", dm_expiration);

  f->dump_int("expiration", expiration);
  f->dump_int("noncur_expiration", noncur_expiration);
  f->dump_int("mp_expiration", mp_expiration);
  if (expiration_date) {
    utime_t ut(*expiration_date);
    f->dump_stream("expiration_date") << ut;
  }
  if (obj_tags) {
    f->dump_object("obj_tags", *obj_tags);
  }
  f->open_object_section("transitions");
  for(auto& [storage_class, transition] : transitions) {
    f->dump_object(storage_class, transition);
  }
  f->close_section();

  f->open_object_section("noncur_transitions");
  for (auto& [storage_class, transition] : noncur_transitions) {
    f->dump_object(storage_class, transition);
  }
  f->close_section();
}

void LCFilter::dump(Formatter *f) const
{
  f->dump_string("prefix", prefix);
  if (has_size_gt()) {
    f->dump_string("obj_size_gt", size_gt);
  }
  if (has_size_lt()) {
    f->dump_string("obj_size_lt", size_lt);
  }
  f->dump_object("obj_tags", obj_tags);
  if (have_flag(LCFlagType::ArchiveZone)) {
    f->dump_string("archivezone", "");
  }
}

void LCExpiration::dump(Formatter *f) const
{
  f->dump_string("days", days);
  f->dump_string("date", date);
  if (has_newer()) {
    f->dump_string("newer_noncurrent_versions", newer_noncurrent);
  }
}

void LCRule::dump(Formatter *f) const
{
  f->dump_string("id", id);
  f->dump_string("prefix", prefix);
  f->dump_string("status", status);
  f->dump_object("expiration", expiration);
  f->dump_object("noncur_expiration", noncur_expiration);
  f->dump_object("mp_expiration", mp_expiration);
  f->dump_object("filter", filter);
  f->open_object_section("transitions");
  for (auto& [storage_class, transition] : transitions) {
    f->dump_object(storage_class, transition);
  }
  f->close_section();

  f->open_object_section("noncur_transitions");
  for (auto& [storage_class, transition] : noncur_transitions) {
    f->dump_object(storage_class, transition);
  }
  f->close_section();
  f->dump_bool("dm_expiration", dm_expiration);
}


void RGWLifecycleConfiguration::dump(Formatter *f) const
{
  f->open_object_section("prefix_map");
  for (auto& prefix : prefix_map) {
    f->dump_object(prefix.first.c_str(), prefix.second);
  }
  f->close_section();

  f->open_array_section("rule_map");
  for (auto& rule : rule_map) {
    f->open_object_section("entry");
    f->dump_string("id", rule.first);
    f->open_object_section("rule");
    rule.second.dump(f);
    f->close_section();
    f->close_section();
  }
  f->close_section();
}

