// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_METRIC_COLLECTOR_H
#define CEPH_MGR_METRIC_COLLECTOR_H

#include <map>
#include <set>
#include <tuple>
#include <vector>
#include <utility>
#include <algorithm>

#include "common/ceph_mutex.h"
#include "msg/Message.h"
#include "mgr/Types.h"
#include "mgr/MetricTypes.h"

class MMgrReport;

// 将按内容合并的远端查询映射到可独立读取的本地订阅。
template <typename Query, typename Limit, typename Key, typename Report>
class MetricCollector {
public:
  // 允许通过基类析构派生收集器。
  virtual ~MetricCollector() {
  }

  // 同一查询下相同的限制只需下发一次。
  using Limits = std::set<Limit>;

  // 监听器由外部持有，生命周期须覆盖收集器的通知。
  MetricCollector(MetricListener &listener);

  // 返回本次订阅编号，省略限制时仍会建立独立结果表。
  MetricQueryID add_query(const Query &query, const std::optional<Limit> &limit);

  // 注销指定编号，找不到订阅时返回负的 ENOENT。
  int remove_query(MetricQueryID query_id);

  // 清除所有查询登记，已有结果仍按编号保存。
  void remove_all_queries();

  // 请求重发配置，不分配新编号。
  void reregister_queries();

  // 为配置消息复制查询和限制，省去仅在本地使用的编号。
  std::map<Query, Limits> get_queries() const {
    // 与增删订阅共用锁，避免在遍历限制时其所属查询被移除。
    std::lock_guard locker(lock);

    std::map<Query, Limits> result;
    // 每个查询只在返回表中占一项。
    for (auto& [query, limits] : queries) {
      // 先保留查询本身，无显式限制时值为空集合。
      auto result_it = result.insert({query, {}}).first;
      // 只要有一个订阅带限制就收集显式限制。
      if (is_limited(limits)) {
        // 逐一检查同一查询下各编号的可选条件。
        for (auto& limit : limits) {
          // 无限制的订阅不向集合插入占位值，也不会抵消其他限制。
          if (limit.second) {
            // 按排序列和数量去重后下发。
            result_it->second.insert(*limit.second);
          }
        }
      }
    }

    return result;
  }

  // 调用方按载荷类型选择收集器，派生类决定如何合并。
  virtual void process_reports(const MetricPayload &payload) = 0;
  // 传入与派生类匹配的结果对象，成功时取走该编号的未读数据。
  virtual int get_counters(PerfCollector *collector) = 0;

protected:
  // 未指定限制与显式指定数量为零是两种状态。
  typedef std::optional<Limit> OptionalLimit;
  // 每个编号单独保留注册时的限制。
  typedef std::map<MetricQueryID, OptionalLimit> QueryIDLimit;
  // 外层查询决定哪些编号共享同一份报告。
  typedef std::map<Query, QueryIDLimit> Queries;
  // 每个编号再按分组键存放与请求列对齐的数值对。
  typedef std::map<MetricQueryID, std::map<Key, PerformanceCounters>> Counters;
  // 回调在持锁期间直接修改目标槽位，第二个参数是刚解出的值。
  typedef std::function<void(PerformanceCounter *, const PerformanceCounter &)> UpdateCallback;

  // 同一实例的订阅、编号、结果和派生类报告状态共用此锁。
  mutable ceph::mutex lock = ceph::make_mutex("mgr::metric::collector::lock");

  // 按查询内容反查需要接收本次更新的编号。
  Queries queries;
  // 保存各编号自上次读取以来的分组结果。
  Counters counters;

  // 调用方持锁，按报告描述符解包后同步分发。
  void process_reports_generic(const std::map<Query, Report> &reports, UpdateCallback callback);
  // 调用方持锁，编号存在时即便没有分组也返回成功。
  int get_counters_generic(MetricQueryID query_id, std::map<Key, PerformanceCounters> *counters);

private:
  // 借用服务端监听器，增删路径在解锁后通知它。
  MetricListener &listener;
  // 从零开始在本实例内递增，重发配置不改变此值。
  MetricQueryID next_query_id = 0;

  // 判断是否至少有一项显式限制，空表返回假。
  bool is_limited(const std::map<MetricQueryID, OptionalLimit> &limits) const {
    return std::any_of(begin(limits), end(limits),
                       [](auto &limits) { return limits.second.has_value(); });
  }
};

#endif // CEPH_MGR_METRIC_COLLECTOR_H
