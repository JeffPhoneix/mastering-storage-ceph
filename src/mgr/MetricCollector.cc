// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"
#include "include/container_ios.h"
#include "include/stringify.h"

#include "mgr/MetricCollector.h"
#include "mgr/OSDPerfMetricTypes.h"
#include "mgr/MDSPerfMetricTypes.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr.metric_collector " << __func__ << ": "

// 保存服务端提供的监听器，查询变化时由它安排下发。
template <typename Query, typename Limit, typename Key, typename Report>
MetricCollector<Query, Limit, Key, Report>::MetricCollector(MetricListener &listener)
  : listener(listener)
{
}

// 为一次订阅分配独立的读取编号，相同查询共用一份远端配置。
template <typename Query, typename Limit, typename Key, typename Report>
MetricQueryID MetricCollector<Query, Limit, Key, Report>::add_query(
    const Query &query,
    const std::optional<Limit> &limit) {
  dout(20) << "query=" << query << ", limit=" << limit << dendl;
  uint64_t query_id;
  bool notify = false;

  {
    // 把编号分配、登记和建立结果表放在同一临界区，防止报告只看到半份订阅。
    std::lock_guard locker(lock);

    // 即使查询内容相同，每次注册也从各自的空结果开始。
    query_id = next_query_id++;
    // 按分组规则和计数列查找共享查询，限制条件另存。
    auto it = queries.find(query);
    // 首个订阅需要让守护进程开始采集。
    if (it == queries.end()) {
      it = queries.emplace(query, std::map<MetricQueryID, OptionalLimit>{}).first;
      notify = true;
    // 此处检查插入前的限制，原有订阅全无限制时新增限制也不会触发通知。
    } else if (is_limited(it->second)) {
      notify = true;
    }

    // 将可选限制挂在编号下，删除单个订阅时可一并撤销。
    it->second.emplace(query_id, limit);
    // 预建空表，使尚未收到报告的编号也能成功读取。
    counters.emplace(query_id, std::map<Key, PerformanceCounters>{});
  }

  dout(10) << query << " " << (limit ? stringify(*limit) : "unlimited")
           << " query_id=" << query_id << dendl;

  // 离开收集器锁后再通知，服务端稍后持自己的锁回读查询表。
  if (notify) {
    // 监听器只安排发送任务，任务执行时才取配置。
    listener.handle_query_updated();
  }

  // 编号可用于本地读取或注销，无需等待远端确认。
  return query_id;
}

// 按编号撤销一份订阅，同时丢弃它尚未取走的结果。
template <typename Query, typename Limit, typename Key, typename Report>
int MetricCollector<Query, Limit, Key, Report>::remove_query(MetricQueryID query_id) {
  dout(20) << "query_id=" << query_id << dendl;
  bool found = false;
  bool notify = false;

  {
    // 锁住订阅表和结果表，避免分发线程在删除后又给该编号写入。
    std::lock_guard locker(lock);

    // 外层按查询内容索引，需逐组查找目标编号。
    for (auto it = queries.begin() ; it != queries.end();) {
      auto iter = it->second.find(query_id);
      // 本组没有该订阅，继续检查下一组。
      if (iter == it->second.end()) {
        ++it;
        continue;
      }

      // 保留同一查询的其他读取者。
      it->second.erase(iter);
      // 最后一个订阅消失时，下一次配置应移除整条查询。
      if (it->second.empty()) {
        it = queries.erase(it);
        notify = true;
      // 仅在剩余订阅仍含限制时走此通知分支，删掉唯一限制而留下无限制订阅时不会触发。
      } else if (is_limited(it->second)) {
        ++it;
        notify = true;
      }
      // 编号在本收集器内分配，命中后结束查找。
      found = true;
      break;
    }
    // 即使查询表已被批量清空，也尝试回收遗留的结果。
    counters.erase(query_id);
  }

  // 成功与否取决于是否找到订阅，单独删掉结果表仍返回未找到。
  if (!found) {
    dout(10) << query_id << " not found" << dendl;
    return -ENOENT;
  }

  dout(10) << query_id << dendl;

  // 未命中已提前返回，只有配置需刷新时才安排下发。
  if (notify) {
    // 调用时已释放收集器锁，发送任务可以重新取查询快照。
    listener.handle_query_updated();
  }

  return 0;
}

// 批量撤销查询登记，此处保留按编号存放的结果表。
template <typename Query, typename Limit, typename Key, typename Report>
void MetricCollector<Query, Limit, Key, Report>::remove_all_queries() {
  dout(20) << dendl;
  bool notify;

  {
    // 与注册和报告分发互斥，避免清除过程中插入新订阅。
    std::lock_guard locker(lock);

    // 清空前记住是否有查询，空表无需重复通知。
    notify = !queries.empty();
    queries.clear();
  }

  // 在锁外请求刷新，发送时可能已有新查询加入。
  if (notify) {
    listener.handle_query_updated();
  }
}

// 要求重新发送当前配置，保留原有编号和未读结果。
template <typename Query, typename Limit, typename Key, typename Report>
void MetricCollector<Query, Limit, Key, Report>::reregister_queries() {
  dout(20) << dendl;
  // 即使本地没有增删，切换后的 MDS 也可能需要重收配置。
  listener.handle_query_updated();
}

// 将指定编号的整批分组结果移交调用方，开启下一轮收集。
template <typename Query, typename Limit, typename Key, typename Report>
int MetricCollector<Query, Limit, Key, Report>::get_counters_generic(
    MetricQueryID query_id, std::map<Key, PerformanceCounters> *c) {
  dout(20) << dendl;
  // 派生类须持锁贯穿查找和移交，防止刚写入的报告被清掉。
  ceph_assert(ceph_mutex_is_locked(lock));

  // 查的是结果表，空表与不存在的编号有不同返回值。
  auto it = counters.find(query_id);
  // 未找到时保持调用方的输出不变。
  if (it == counters.end()) {
    dout(10) << "counters for " << query_id << " not found" << dendl;
    return -ENOENT;
  }

  // 移走该编号的所有分组，其他订阅仍能读取各自的副本。
  *c = std::move(it->second);
  // 保留编号并清空源容器，若无新报告，再次读取会成功得到空表。
  it->second.clear();

  return 0;
}

// 每组只解包一次，再按查询列的位置分发给所有订阅者。
template <typename Query, typename Limit, typename Key, typename Report>
void MetricCollector<Query, Limit, Key, Report>::process_reports_generic(
    const std::map<Query, Report> &reports, UpdateCallback callback) {
  // 沿用派生类持有的锁，使整批写入与按编号取走结果互斥。
  ceph_assert(ceph_mutex_is_locked(lock));

  // 空报告跳过分组更新，派生类仍可更新报告级状态。
  if (reports.empty()) {
    return;
  }

  // 按查询取得本次实际携带的列和各组字节流。
  for (auto& [query, report] : reports) {
    dout(10) << "report for " << query << " query: "
             << report.group_packed_performance_counters.size() << " records"
             << dendl;

    // 每个分组有独立的读游标，各列在组内连续存放。
    for (auto& [key, bl] : report.group_packed_performance_counters) {
      auto bl_it = bl.cbegin();

      // 下标访问会为已撤销的查询建空订阅表，此时没有编号接收结果。
      for (auto& p : queries[query]) {
        // 同组数据按订阅编号隔离，读取一份不会消耗另一份。
        auto &key_counters = counters[p.first][key];
        // 首次见到此组时按请求列数补零，已有组保留未更新的列。
        if (key_counters.empty()) {
          key_counters.resize(query.performance_counter_descriptors.size(),
                              {0, 0});
        }
      }

      // 报告列按原查询顺序对齐，只有匹配时才消费对应字节。
      auto desc_it = report.performance_counter_descriptors.begin();
      // 用请求列下标定位输出，允许报告缺少部分请求列。
      for (size_t i = 0; i < query.performance_counter_descriptors.size(); i++) {
        // 报告列已用完，余下槽位维持原值或初始零值。
        if (desc_it == report.performance_counter_descriptors.end()) {
          break;
        }
        // 当前请求列缺失时保留报告游标，继续尝试下一请求列。
        if (*desc_it != query.performance_counter_descriptors[i]) {
          continue;
        }
        PerformanceCounter c;
        // 由匹配的描述符决定本列占用一个还是两个整数。
        desc_it->unpack_counter(bl_it, &c);
        dout(20) << "counter " << key << " " << *desc_it << ": " << c << dendl;

        // 相同查询下所有编号都接收本组，本地不再按各自限制筛选。
        for (auto& p : queries[query]) {
          auto &key_counters = counters[p.first][key];
          // 在锁内同步调用派生类提供的覆盖或累加操作。
          callback(&key_counters[i], c);
        }
        // 各订阅均更新完毕后才推进报告列。
        desc_it++;
      }
    }
  }
}

// 为 OSD 分组报告生成共享收集逻辑。
template class
MetricCollector<OSDPerfMetricQuery, OSDPerfMetricLimit, OSDPerfMetricKey, OSDPerfMetricReport>;
// MDS 实例以单条查询的指标为报告值，滞后秩集合由外层接收。
template class
MetricCollector<MDSPerfMetricQuery, MDSPerfMetricLimit, MDSPerfMetricKey, MDSPerfMetrics>;
