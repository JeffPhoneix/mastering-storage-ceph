// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/common_fwd.h"
#include "rgw_common.h"
#include "common/perf_counters_cache.h"
#include "common/perf_counters_key.h"

// 网关进程共享的前端统计组，由启动和停止函数管理。
extern PerfCounters *perfcounter;
// 初始化前端与全局操作统计，并按配置准备各类标签缓存。
extern int rgw_perf_start(CephContext *cct);
// 依赖启动已完成，调用前应停止使用全局指针。
extern void rgw_perf_stop(CephContext *cct);

// 前端组混合累计事件与当前状态，查询时须区分两种口径。
enum {
  // 首尾编号只界定构造范围。
  l_rgw_first = 15000,
  // 进入请求处理流程就计数，包括随后认证失败的请求。
  l_rgw_req,
  // 提前终止回包路径累计的失败数。
  l_rgw_failed_req,

  // 前端工作队列的等待量，与分类调度队列分别维护。
  l_rgw_qlen,
  // 工作队列正在处理的请求数。
  l_rgw_qactive,

  // 网关缓存可满足查询的次数。
  l_rgw_cache_hit,
  // 缓存未能满足查询的次数。
  l_rgw_cache_miss,

  // Keystone 令牌查询命中缓存的次数。
  l_rgw_keystone_token_cache_hit,
  // 令牌缓存未命中次数，不能据此判断认证失败。
  l_rgw_keystone_token_cache_miss,

  // 垃圾回收按批量中退役的条目数累计。
  l_rgw_gc_retire,

  // 生命周期规则使当前版本过期的次数。
  l_rgw_lc_expire_current,
  // 非当前版本过期另计。
  l_rgw_lc_expire_noncurrent,
  // 过期删除标记单列，避免混入对象版本统计。
  l_rgw_lc_expire_dm,
  // 当前版本转换存储类别的次数。
  l_rgw_lc_transition_current,
  // 历史版本转换存储类别的次数。
  l_rgw_lc_transition_noncurrent,
  // 生命周期中止未完成分段上传的次数。
  l_rgw_lc_abort_mpu,

  // 至少关联一个主题的事件数。
  l_rgw_pubsub_event_triggered,
  // 通知路径记录的丢失事件数。
  l_rgw_pubsub_event_lost,
  // 事件成功写入存储的次数。
  l_rgw_pubsub_store_ok,
  // 事件写入失败次数，与后续投递失败分开。
  l_rgw_pubsub_store_fail,
  // 存储中当前保留的事件数。
  l_rgw_pubsub_events,
  // 端点推送成功次数。
  l_rgw_pubsub_push_ok,
  // 端点推送失败次数。
  l_rgw_pubsub_push_failed,
  // 已发起且仍在等待端点响应的数量。
  l_rgw_pubsub_push_pending,
  // 缺少配置导致无法处理的事件数。
  l_rgw_pubsub_missing_conf,

  // 当前执行中的 Lua 虚拟机数量。
  l_rgw_lua_current_vms,
  // 脚本成功执行的累计次数。
  l_rgw_lua_script_ok,
  // 脚本执行失败次数，独立于请求最终状态。
  l_rgw_lua_script_fail,

  // D4N 数据缓存命中的次数。
  l_rgw_d4n_cache_hits,
  // D4N 缓存无法直接满足读取的次数。
  l_rgw_d4n_cache_misses,
  // D4N 策略逐出缓存项的次数。
  l_rgw_d4n_cache_evictions,

  // 未命中缓存时向密钥服务取密钥的耗时样本。
  l_rgw_kms_fetch_lat,
  // 密钥服务超时等暂时错误。
  l_rgw_kms_error_transient,
  // 找不到密钥等永久错误。
  l_rgw_kms_error_permanent,
  // 本地秘密存储失败单独累计。
  l_rgw_kms_error_secret_store,

  // 当前进行中的桶重分片任务数。
  l_rgw_bucket_reshard_active,
  // 活跃任务涉及的原有分片总数。
  l_rgw_bucket_reshard_active_shard_count,
  // 全局完成重分片的成功次数。
  l_rgw_bucket_reshard_ok,
  // 全局重分片失败次数。
  l_rgw_bucket_reshard_failed,
  // 最近启动时间按纪元秒覆盖。
  l_rgw_bucket_reshard_start_time,
  // 最近一次成功结束的纪元秒。
  l_rgw_bucket_reshard_ok_end_time,
  // 失败结束时间单独保存，保留上次成功记录。
  l_rgw_bucket_reshard_failed_end_time,
  // 仅成功任务贡献平均耗时样本。
  l_rgw_bucket_reshard_ok_time_avg,

  l_rgw_last,
};

// 全局、用户和桶复用相同操作编号，便于一次调用更新三组。
enum {
  // 操作统计使用独立于前端请求数的区间。
  l_rgw_op_first = 16000,

  // 进入对象写操作时累计次数，后续仍可能失败。
  l_rgw_op_put_obj,
  // 按写路径报告的对象大小累计字节。
  l_rgw_op_put_obj_b,
  // 写操作上报的请求耗时样本。
  l_rgw_op_put_obj_lat,

  // 进入对象读取流程就计次，随后走 HEAD 分支还会另计一次。
  l_rgw_op_get_obj,
  // 读取路径按区间上报的字节增量。
  l_rgw_op_get_obj_b,
  // 读取操作上报的延迟样本。
  l_rgw_op_get_obj_lat,

  // 对象删除次数，可由批量删除逐对象更新。
  l_rgw_op_del_obj,
  // 累计被删除对象的大小，单位为字节。
  l_rgw_op_del_obj_b,
  // 对象删除耗时包含逐对象上报的样本。
  l_rgw_op_del_obj_lat,

  // 删除桶按操作计数，不计作删除一个对象。
  l_rgw_op_del_bucket,
  // 删除桶的耗时样本。
  l_rgw_op_del_bucket_lat,

  // 复制对象单独计次。
  l_rgw_op_copy_obj,
  // 复制对象的大小按字节累计。
  l_rgw_op_copy_obj_b,
  // 复制操作耗时，独立于普通上传。
  l_rgw_op_copy_obj_lat,

  // 列出桶内对象的操作次数，与返回条目数无关。
  l_rgw_op_list_obj,
  // 列对象请求耗时样本。
  l_rgw_op_list_obj_lat,

  // 枚举桶的请求数。
  l_rgw_op_list_buckets,
  // 枚举桶的请求耗时样本。
  l_rgw_op_list_buckets_lat,
  
  // 只查询对象元数据的 HEAD 次数。
  l_rgw_op_head_obj,
  // HEAD 单独采样，无对应数据字节指标。
  l_rgw_op_head_obj_lat,
  
  l_rgw_op_last
};

// 每个持久化主题保存最近一次成功查询的队列状态。
enum {
  l_rgw_topic_first = 17000,

  // 队列当前条目数。
  l_rgw_persistent_topic_len,
  // 队列条目占用的字节数。
  l_rgw_persistent_topic_size,

  l_rgw_topic_last
};

// 以桶为单位保留生命周期运行时间和处理进度。
enum {
  l_rgw_lc_per_bucket_first = 18000,

  // 最近一次处理开始的纪元秒。
  l_rgw_lc_per_bucket_start_time,
  // 最近一次处理结束的纪元秒。
  l_rgw_lc_per_bucket_end_time,
  // 跨轮累计扫描对象数。
  l_rgw_lc_per_bucket_obj_scanned,
  // 已扫描但尚未完成处理的数量，完成时会减少。
  l_rgw_lc_per_bucket_obj_pending,
  // 当前版本过期对象数。
  l_rgw_lc_per_bucket_obj_expired,
  // 非当前版本过期对象数。
  l_rgw_lc_per_bucket_obj_noncur_expired,
  // 过期删除标记数。
  l_rgw_lc_per_bucket_obj_dm_expired,
  // 该桶转换存储类别的对象数。
  l_rgw_lc_per_bucket_obj_transitioned,
  // 该桶被中止的分段上传数。
  l_rgw_lc_per_bucket_obj_mpu_aborted,

  l_rgw_lc_per_bucket_last
};

// 重分片按桶单列，以便区分全局并发任务中的各桶进度。
enum {
  l_rgw_bucket_reshard_first = 19000,

  // 该桶正在重分片的原分片数。
  l_rgw_bucket_reshard_per_bucket_active_shard_count,
  // 该桶成功重分片的累计次数。
  l_rgw_bucket_reshard_per_bucket_ok,
  // 该桶失败尝试的累计次数。
  l_rgw_bucket_reshard_per_bucket_failed,
  // 最近一次启动的纪元秒。
  l_rgw_bucket_reshard_per_bucket_start_time,
  // 最近一次成功完成的纪元秒。
  l_rgw_bucket_reshard_per_bucket_ok_end_time,
  // 最近一次失败结束的纪元秒。
  l_rgw_bucket_reshard_per_bucket_failed_end_time,
  // 平均耗时仅纳入本桶成功完成的任务。
  l_rgw_bucket_reshard_per_bucket_ok_time_avg,

  l_rgw_bucket_reshard_last,
};

namespace rgw::op_counters {

// 操作期间保留本次请求查到的两组可选指标。
struct CountersContainer {
  // 用户缓存关闭或用户标识为空时不持有此引用。
  std::shared_ptr<PerfCounters> user_counters;
  // 桶缓存关闭或请求未指定桶时此项为空。
  std::shared_ptr<PerfCounters> bucket_counters;
};

// 从请求状态分别构造用户和桶标签，允许只取得其中一组。
CountersContainer get(req_state *s);

// 将次数或字节增量写入可用的标签组和全局组。
void inc(const CountersContainer &counters, int idx, uint64_t v);

// 将传统时间类型的耗时作为一次样本分发。
void tinc(const CountersContainer &counters, int idx, utime_t);

// 接受时钟差值，调用方无需手工换算为整数秒。
void tinc(const CountersContainer &counters, int idx, ceph::timespan amt);

} // namespace rgw::op_counters

namespace rgw::persistent_topic_counters {

// 每个主题管理自己的注册期，随队列处理对象销毁。
class CountersManager {
  // 独占该主题的指标对象，注册集合只借用其地址。
  std::unique_ptr<PerfCounters> topic_counters;
  // 析构注销时仍需访问同一上下文。
  CephContext *cct;

public:
  // 用主题名生成标签并注册队列指标。
  CountersManager(const std::string& name, CephContext *cct);

  // 用查询结果覆盖当前值，重复采样不会累加。
  void set(int idx, uint64_t v);

  // 先从集合注销，再由成员析构释放对象。
  ~CountersManager();

};

} // namespace rgw::persistent_topic_counters

namespace rgw::lc_counters {

// 查询桶的生命周期统计，未启用相应缓存时返回空指针。
std::shared_ptr<PerfCounters> get(const std::string& bucket_name,
                                  const std::string& tenant);

} // namespace rgw::lc_counters


namespace rgw::bucket_reshard_counters {

// 按桶及可选租户取得重分片统计，允许未启用。
std::shared_ptr<PerfCounters> get(const std::string& bucket_name,
                                  const std::string& tenant);

} // namespace rgw::bucket_reshard_counters
