// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/perf_counters.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "rgw_dmclock.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

namespace queue_counters {

  // 每个操作类别各用一组相同编号的队列指标。
  enum {
        // 构造器用首尾哨兵界定可用编号。
        l_first = 427150,
        // 已入队且尚未出队或取消的请求数。
        l_qlen,
        // 当前仍排队的请求成本总和。
        l_cost,
        // 从保留份额获得服务的累计请求数。
        l_res,
        // 保留阶段累计放行的成本。
        l_res_cost,
        // 优先级阶段累计放行的请求数。
        l_prio,
        // 按优先级出队的累计成本。
        l_prio_cost,
        // 入队时触及上限而被拒绝的次数。
        l_limit,
        // 未获准入队的累计成本。
        l_limit_cost,
        // 已入队后被取消的请求数。
        l_cancel,
        // 从等待队列撤销的累计成本。
        l_cancel_cost,
        // 保留阶段从请求开始到放行的平均时长。
        l_res_latency,
        // 优先级阶段单独采样等待时长。
        l_prio_latency,
        l_last,
  };

  // 按类别名注册队列指标，关闭统计时返回空句柄。
  PerfCountersRef build(CephContext *cct, const std::string& name);

} // namespace queue_counters

namespace throttle_counters {
  // 并发限制跨类别生效，使用独立于队列的编号区间。
  enum {
        l_first = 437219,
        // 异步调度按触及并发上限的轮次记录，简单限流器按拒绝次数记录。
        l_throttle,
        // 调度器维护的当前在途请求数。
        l_outstanding,
        l_last
  };

  // 为指定调度器创建可选的并发统计组。
  PerfCountersRef build(CephContext *cct, const std::string& name);
} // namespace throttle

namespace rgw::dmclock {

// 在四类队列之后为整个调度器多留一个槽位。
// the last client counter would be for global scheduler stats
static constexpr auto counter_size = static_cast<size_t>(client_id::count) + 1;
// 作为异步调度器的查询对象，按枚举下标提供指标。
/// array of per-client counters to serve as GetClientCounters
class ClientCounters {
  // 数组持有注册句柄，调用者仅借用其中的指针。
  std::array<PerfCountersRef, counter_size> clients;
 public:
  // 一次构造所有类别以及共享的并发指标。
  ClientCounters(CephContext *cct);

  // 传入 count 可取全局指标，其他合法值取类别指标。
  PerfCounters* operator()(client_id client) const {
    // 未启用统计时相应槽位返回空指针。
    return clients[static_cast<size_t>(client)].get();
  }
};

// 简单限流器只需一组并发指标，无需传入操作类别。
class ThrottleCounters {
  // 句柄随限流器释放，查询端不接管所有权。
  PerfCountersRef counters;
public:
  // 用调用方给出的名称注册，便于区分不同调度器。
  ThrottleCounters(CephContext* const cct,const std::string& name):
    counters(throttle_counters::build(cct, name)) {}

  // 计数前需检查构造时是否启用了统计。
  PerfCounters* operator()() const {
    return counters.get();
  }
};


// 在一次出队或取消遍历内分别汇总数量和成本。
struct ClientSum {
  // 本批次该类别已处理的请求数。
  uint64_t count{0};
  // 成本独立累加，不能按请求条数反推。
  Cost cost{0};
};

// 汇总范围只包含真实类别，不包含全局并发指标。
constexpr auto client_count = static_cast<size_t>(client_id::count);
// 每种调度阶段可各持有一份按类别索引的数组。
using ClientSums = std::array<ClientSum, client_count>;

// 把一个请求的次数与成本记入本轮汇总。
void inc(ClientSums& sums, client_id client, Cost cost);
// 调用者提供有效计数器，将已移除的请求转入取消统计。
void on_cancel(PerfCounters *c, const ClientSum& sum);
// 分别累计两阶段放行量，再合并扣减等待量。
void on_process(PerfCounters* c, const ClientSum& rsum, const ClientSum& psum);


// 为队列提供按类别查询的参数，并接收调度器转发的配置变更。
class ClientConfig : public md_config_obs_t {
  // 向量按类别编号排列，更新时会销毁旧元素。
  std::vector<ClientInfo> clients;

  // 按当前配置重建全部类别的参数。
  void update(const ConfigProxy &conf);

public:
  // 首次查询前就填好四个槽位。
  ClientConfig(CephContext *cct);

  // 只接受真实类别，返回的元素指针不可跨重建使用。
  ClientInfo* operator()(client_id client);

  // 调度器向配置系统订阅这里列出的键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 收到通知后以完整配置刷新，变更集合不作为局部补丁。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;
};

// 在前端创建调度器之前准备其借用的配置和计数器。
class SchedulerCtx {
public:
  // 构造时选定需要保留的调度资源。
  SchedulerCtx(CephContext* const cct) : sched_t(get_scheduler_t(cct))
  {
    // 其他模式保持两个成员为空。
    if(sched_t == scheduler_t::dmclock) {
      // 参数对象同时用作配置观察者。
      dmc_client_config = std::make_shared<ClientConfig>(cct);
      // we don't have a move only cref std::function yet
      // 即便统计关闭也构造查询对象，由各槽位表达是否可用。
      dmc_client_counters = std::make_optional<ClientCounters>(cct);
    }
  }
  // We need to construct a std::function from a NonCopyable object
  // 仅在已选用 dmclock 时取引用，前端用引用包装器传给回调。
  ClientCounters& get_dmc_client_counters() { return dmc_client_counters.value(); }
  // 观察者指针不延长配置对象的生命周期。
  ClientConfig* const get_dmc_client_config() const { return dmc_client_config.get(); }
private:
  // 保存构造时读取的模式，配置通知不会重建上下文。
  scheduler_t sched_t;
  // 持有被调度器借用的配置对象。
  std::shared_ptr<ClientConfig> dmc_client_config {nullptr};
  // 未选用分类调度时不构造整个计数器数组。
  std::optional<ClientCounters> dmc_client_counters  {std::nullopt};
};

} // namespace rgw::dmclock
