// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MetricAggregator.h"
#include "MDSMap.h"
#include "MDSRank.h"
#include "MetricsHandler.h"
#include "mgr/MgrClient.h"
#include "msg/msg_types.h" // for entity_inst_t

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/perf_counters_key.h"

#include "messages/MMDSMetrics.h"

#include <boost/range/adaptor/map.hpp>
#include <boost/range/algorithm/copy.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds.metric.aggregator" << " " << __func__

// Performance Counters
enum {
  l_mds_client_metrics_start = 10000,
  l_mds_client_metrics_num_clients,
  l_mds_client_metrics_last
};

enum {
  l_mds_per_client_metrics_start = 20000,
  l_mds_per_client_metrics_cap_hits,
  l_mds_per_client_metrics_cap_misses,
  l_mds_per_client_metrics_avg_read_latency,
  l_mds_per_client_metrics_avg_write_latency,
  l_mds_per_client_metrics_avg_metadata_latency,
  l_mds_per_client_metrics_dentry_lease_hits,
  l_mds_per_client_metrics_dentry_lease_misses,
  l_mds_per_client_metrics_opened_files,
  l_mds_per_client_metrics_opened_inodes,
  l_mds_per_client_metrics_pinned_icaps,
  l_mds_per_client_metrics_total_inodes,
  l_mds_per_client_metrics_total_read_ops,
  l_mds_per_client_metrics_total_read_size,
  l_mds_per_client_metrics_total_write_ops,
  l_mds_per_client_metrics_total_write_size,
  l_mds_per_client_metrics_last
};

enum {
  l_subvolume_metrics_first = 30000,
  l_subvolume_metrics_read_iops,
  l_subvolume_metrics_read_tp_Bps,
  l_subvolume_metrics_avg_read_latency,
  l_subvolume_metrics_write_iops,
  l_subvolume_metrics_write_tp_Bps,
  l_subvolume_metrics_avg_write_latency,
  l_subvolume_metrics_quota_bytes,
  l_subvolume_metrics_used_bytes,
  l_subvolume_metrics_last
};

// 零号秩把探测器绑定到本地发送接口，查询配置则来自管理器客户端。
MetricAggregator::MetricAggregator(CephContext *cct, MDSRank *mds, MgrClient *mgrc)
  : Dispatcher(cct),
    m_cct(cct),
    mds(mds),
    mgrc(mgrc),
    mds_pinger(mds) {
}

// 在聚合锁保护下向当前活动集合逐秩发出探测。
void MetricAggregator::ping_all_active_ranks() {
  dout(10) << ": pinging " << active_rank_addrs.size() << " active mds(s)" << dendl;

  // 以映射通知缓存的地址为目标，循环本身不排除零号秩。
  for (const auto &[rank, addr] : active_rank_addrs) {
    dout(20) << ": pinging rank=" << rank << " addr=" << addr << dendl;
    // 探测器为该秩记录序号和发送时刻，供后续回送校验。
    mds_pinger.send_ping(rank, addr);
  }
}

// 建立会话总量计数，启动探测并接入管理器查询。
int MetricAggregator::init() {
  dout(10) << dendl;

  std::string labels = ceph::perf_counters::key_create("mds_client_metrics",
						       {{"fs_name", mds->mdsmap->get_fs_name()},
							{"id", stringify(mds->get_global_id())}});
  PerfCountersBuilder plb(m_cct, labels, l_mds_client_metrics_start, l_mds_client_metrics_last);
  plb.add_u64(l_mds_client_metrics_num_clients,
	      "num_clients", "Number of client sessions", "mcli", PerfCountersBuilder::PRIO_CRITICAL);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);

  // 由独立线程发送探测，避免依赖指标消息到达来启动首轮。
  pinger = std::thread([this]() {
      ceph_pthread_setname("mds-ping");
      // 取聚合锁后检查停止标记，遍历期间不允许活动表被替换。
      std::unique_lock locker(lock);
      while (!stopping) {
        // 首轮立即发送，后续轮次在休眠结束后继续。
        ping_all_active_ranks();
        // 在锁外按配置的秒数等待，让映射通知和回送消息能够进入。
        locker.unlock();
        double timo = g_conf().get_val<std::chrono::seconds>("mds_ping_interval").count();
        sleep(timo);
        // 重新取锁后回到循环头复查停机状态。
        locker.lock();
      }
    });

  // 分别注册查询配置变更和取数回调，共用聚合后的查询表。
  mgrc->set_perf_metric_query_cb(
    [this](const ConfigPayload &config_payload) {
      set_perf_queries(config_payload);
    },
    [this]() {
      return get_perf_reports();
    });

  // 新路径创建滑动窗口时按此秒数确定保留范围。
  subv_window_sec = g_conf().get_val<std::chrono::seconds>("subv_metrics_window_interval").count();
  return 0;
}

// 先阻止新批次进入，再释放计数器并回收探测线程。
void MetricAggregator::shutdown() {
  dout(10) << dendl;

  {
    // 与探测及回送路径互斥，防止计数器释放期间又被更新。
    std::scoped_lock locker(lock);
    ceph_assert(!stopping);
    stopping = true;

    // dealloc per-client perf counter
    // 遍历客户端与秩的组合，从进程集合撤销登记后再释放对象。
    for (auto [crpair, pc] : client_perf_counters) {
      PerfCounters *perf_counters = nullptr;
      std::swap(perf_counters, pc);
      if (perf_counters != nullptr) {
	m_cct->get_perfcounters_collection()->remove(perf_counters);
	delete perf_counters;
      }
    }
    client_perf_counters.clear();

    // 秩级负载计数器独立于客户端条目，需要单独回收。
    for (auto &[rank, perf_counters] : rank_perf_counters) {
      if (perf_counters != nullptr) {
        m_cct->get_perfcounters_collection()->remove(perf_counters);
        delete perf_counters;
      }
    }
    rank_perf_counters.clear();

    PerfCounters *perf_counters = nullptr;
    // 先移走总量计数器指针，避免成员继续指向已释放对象。
    std::swap(perf_counters, m_perf_counters);
    if (perf_counters != nullptr) {
      m_cct->get_perfcounters_collection()->remove(perf_counters);
      delete perf_counters;
    }
  }

  // 等待线程前已释放聚合锁，使其能醒来并读到停止标记。
  if (pinger.joinable()) {
    pinger.join();
  }
}

// 只接管来自元数据服务器的指标批次，其他消息继续分发。
Dispatcher::dispatch_result_t MetricAggregator::ms_dispatch2(const ref_t<Message> &m) {
  dout(25) << " processing " << m << dendl;
  // 消息号和对端身份必须同时匹配。
  if (m->get_type() == MSG_MDS_METRICS &&
      m->get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_MDS) {
    const Message *msg = m.get();
    const MMDSOp *op = dynamic_cast<const MMDSOp*>(msg);
    if (!op)
      dout(0) << typeid(*msg).name() << " is not an MMDSOp type" << dendl;
    // 转换为具体指标类型前确认属于秩间操作。
    ceph_assert(op);
    // 交给聚合逻辑后即视为已消费，即使探测号不匹配也不再转发。
    handle_mds_metrics(ref_cast<MMDSMetrics>(m));
    return true;
  }
  return false;
}

// 将各秩的子卷采样按路径合入滑动窗口，窗口的键不含发送秩。
void MetricAggregator::refresh_subvolume_metrics_for_rank(
        mds_rank_t rank, const std::vector<SubvolumeMetric> &metrics) {
  // 先纳入本批全部样本，再统一刷新包括未上报路径在内的窗口。
  for (const auto &m : metrics) {
    dout(20) << ": subvolume_metric=" << m << dendl;
    // Register labeled PerfCounters if needed
    // 一个路径首次出现时成对创建计数器和窗口。
    if (!subvolume_perf_counters.contains(m.subvolume_path)) {
      std::string labels = ceph::perf_counters::key_create(
              "mds_subvolume_metrics",
              {{"subvolume_path", m.subvolume_path},
               {"fs_name", std::string(mds->mdsmap->get_fs_name())}});
      PerfCountersBuilder plb(m_cct, labels,
                              l_subvolume_metrics_first,
                              l_subvolume_metrics_last);
      plb.add_u64(l_subvolume_metrics_read_iops, "avg_read_iops",
                  "Average read IOPS", "rops", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_read_tp_Bps, "avg_read_tp_Bps",
                  "Average read throughput (Bps)", "rbps", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_avg_read_latency, "avg_read_lat_msec",
                  "Average read latency (ms)", "rlav", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_write_iops, "avg_write_iops",
                  "Average write IOPS", "wops", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_write_tp_Bps, "avg_write_tp_Bps",
                  "Average write throughput (Bps)", "wbps", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_avg_write_latency, "avg_write_lat_msec",
                  "Average write latency (ms)", "wlav", PerfCountersBuilder::PRIO_CRITICAL);
      plb.add_u64(l_subvolume_metrics_quota_bytes, "quota_bytes",
                  "Configured quota (bytes) for the subvolume", nullptr,
                  PerfCountersBuilder::PRIO_USEFUL, UNIT_BYTES);
      plb.add_u64(l_subvolume_metrics_used_bytes, "used_bytes",
                  "Current logical bytes used by the subvolume", nullptr,
                  PerfCountersBuilder::PRIO_USEFUL, UNIT_BYTES);

      auto perf_counter = plb.create_perf_counters();
      subvolume_perf_counters[m.subvolume_path] = perf_counter;
      m_cct->get_perfcounters_collection()->add(perf_counter);

      // 窗口按配置的秒数淘汰样本，后续同路径更新复用该实例。
      subvolume_aggregated_metrics.try_emplace(m.subvolume_path, subv_window_sec);
    }

    // Update sliding window
    auto &tracker = subvolume_aggregated_metrics.at(m.subvolume_path);
    // 未显式传入时间，窗口用聚合端插入时刻计算存留期限。
    tracker.add_value(m);
  }

  // Aggregate, update metrics, and clean stale subvolumes
  // 即使本批子卷列表为空，也要让旧路径有机会过期。
  for (auto it = subvolume_aggregated_metrics.begin(); it != subvolume_aggregated_metrics.end(); ) {
    const std::string &path = it->first;
    auto &tracker = it->second;
    // 先移除早于窗口起点的记录，再判断是否还剩有效样本。
    tracker.update();

    // 最后一项过期后同时清理路径计数器、查询结果和窗口。
    if (tracker.is_empty()) {
      dout(10) << "Removing stale subv_metric for path=" << path  << ", window size:=" << subv_window_sec << dendl;

      // Remove PerfCounters
      auto counter_it = subvolume_perf_counters.find(path);
      // 先从进程集合注销再释放，最后移除路径索引。
      if (counter_it != subvolume_perf_counters.end()) {
        m_cct->get_perfcounters_collection()->remove(counter_it->second);
        delete counter_it->second;
        subvolume_perf_counters.erase(counter_it);
      }

      // Remove PerfQuery entries
      // 用各查询的键描述重新构造过期路径对应的复合键。
      for (auto &[query, perf_key_map] : query_metrics_map) {
        MDSPerfMetricKey key;
        auto sub_key_func_cleanup = [this, &path](const MDSPerfMetricSubKeyDescriptor &desc,
                                                  MDSPerfMetricSubKey *sub_key) {
            if (desc.type == MDSPerfMetricSubKeyType::SUBVOLUME_PATH) {
              std::smatch match;
              // 仅提取路径正则的捕获组，整体匹配本身不作为子键。
              if (std::regex_search(path, match, desc.regex) && match.size() > 1) {
                for (size_t i = 1; i < match.size(); ++i) {
                  sub_key->push_back(match[i].str());
                }
                return true;
              }
            // 秩维度取聚合端自身编号，与更新路径构键规则一致。
            } else if (desc.type == MDSPerfMetricSubKeyType::MDS_RANK) {
              sub_key->push_back(std::to_string(mds->get_nodeid()));
              return true;
            }
            return false;
        };

        // 只有所有子键都能生成时才移除该查询下的结果。
        if (query.get_key(sub_key_func_cleanup, &key)) {
          if (perf_key_map.erase(key)) {
            dout(15) << __func__ << ": Removed PerfQuery entry for subv_metric=" << path << dendl;
          }
        }
      }

      // 删除窗口后迭代器已指向下一项，不能再递增一次。
      it = subvolume_aggregated_metrics.erase(it);
      // removed stale, continue to the next one, no need to increment the iterator since erase returns the next one
      continue;
    } else {
      // 非空窗口在计算前再次按当前时间淘汰旧样本。
      tracker.update();

      AggregatedSubvolumeMetric aggr_metric;
      aggr_metric.subvolume_path = path;
      // 分母取首尾样本实际到达间隔的整秒数，不直接套用配置窗口。
      aggr_metric.time_window_last_dur_sec = tracker.get_current_window_duration_sec();
      aggr_metric.time_window_last_end_sec = tracker.get_time_from_last_sample();
      // 单样本或不足一秒时按一秒计算速率，避免除零。
      if (aggr_metric.time_window_last_dur_sec == 0)
        aggr_metric.time_window_last_dur_sec = 1; // avoid div-by-zero

      uint64_t total_read_ops = 0, total_write_ops = 0;
      uint64_t total_read_bytes = 0, total_write_bytes = 0;
      uint64_t weighted_read_latency_sum = 0, weighted_write_latency_sum = 0;
      uint64_t latest_sample_ts = 0;
      uint64_t latest_quota_bytes = 0;
      uint64_t latest_used_bytes = 0;

      // 逐条合并剩余样本的操作数和字节总量。
      tracker.for_each_value([&](const SubvolumeMetric &m) {
          total_read_ops += m.read_ops;
          total_write_ops += m.write_ops;
          total_read_bytes += m.read_size;
          total_write_bytes += m.write_size;
          // 用读写次数分别还原延迟总量，避免低流量批次权重过大。
          weighted_read_latency_sum += m.avg_read_latency * m.read_ops;
          weighted_write_latency_sum += m.avg_write_latency * m.write_ops;
          // 配额与用量取载荷时间戳最大的一对，相等时后遍历的样本覆盖前者。
          if (m.time_stamp >= latest_sample_ts) {
            latest_sample_ts = m.time_stamp;
            latest_quota_bytes = m.quota_bytes;
            latest_used_bytes = m.used_bytes;
          }
      });

      // 次数与字节数分别除以有效秒数，得到每秒操作数和字节吞吐量。
      aggr_metric.read_iops = total_read_ops / aggr_metric.time_window_last_dur_sec;
      aggr_metric.write_iops = total_write_ops / aggr_metric.time_window_last_dur_sec;
      aggr_metric.read_tpBs = total_read_bytes / aggr_metric.time_window_last_dur_sec;
      aggr_metric.write_tBps = total_write_bytes / aggr_metric.time_window_last_dur_sec;

      // 先按读次数求加权平均微秒数，再整除一千转成毫秒。
      aggr_metric.avg_read_latency = (total_read_ops > 0)
                                     ? (weighted_read_latency_sum / total_read_ops) / 1000
                                     : 0;
      // 写延迟单独归一化，没有写操作时返回零。
      aggr_metric.avg_write_latency = (total_write_ops > 0)
                                      ? (weighted_write_latency_sum / total_write_ops) / 1000
                                      : 0;
      // 配额和用量是快照，不参与窗口求和。
      aggr_metric.quota_bytes = latest_quota_bytes;
      aggr_metric.used_bytes = latest_used_bytes;

      // update PerfCounters
      auto counter = subvolume_perf_counters[path];
      ceph_assert(counter);
      counter->set(l_subvolume_metrics_read_iops, aggr_metric.read_iops);
      counter->set(l_subvolume_metrics_read_tp_Bps, aggr_metric.read_tpBs);
      counter->set(l_subvolume_metrics_avg_read_latency, aggr_metric.avg_read_latency);
      counter->set(l_subvolume_metrics_write_iops, aggr_metric.write_iops);
      counter->set(l_subvolume_metrics_write_tp_Bps, aggr_metric.write_tBps);
      counter->set(l_subvolume_metrics_avg_write_latency, aggr_metric.avg_write_latency);
      counter->set(l_subvolume_metrics_quota_bytes, aggr_metric.quota_bytes);
      counter->set(l_subvolume_metrics_used_bytes, aggr_metric.used_bytes);

      // Update query_metrics_map
      // 根据聚合路径和本秩编号构造查询键，供跨秩汇总后的结果使用。
      auto sub_key_func_subvolume = [this, &path](const MDSPerfMetricSubKeyDescriptor &desc,
                                                  MDSPerfMetricSubKey *sub_key) {
          if (desc.type == MDSPerfMetricSubKeyType::SUBVOLUME_PATH) {
            std::smatch match;
            // 只有正则命中且提供捕获组时才生成路径子键。
            if (std::regex_search(path, match, desc.regex) && match.size() > 1) {
              for (size_t i = 1; i < match.size(); ++i) {
                sub_key->push_back(match[i].str());
              }
              return true;
            }
          // 此处取零号秩自身编号，未按样本来源拆分路径窗口。
          } else if (desc.type == MDSPerfMetricSubKeyType::MDS_RANK) {
            sub_key->push_back(std::to_string(mds->get_nodeid()));
            return true;
          }
          return false;
      };

      // 只更新能从当前路径生成完整键的查询。
      for (auto &[query, perf_key_map] : query_metrics_map) {
        MDSPerfMetricKey key;
        bool matched = query.get_key(sub_key_func_subvolume, &key);
        if (!matched)
          continue;

        auto &perf_counters = perf_key_map[key];
        // 首次命中按描述符数量分配槽位，后续按相同顺序覆盖。
        if (perf_counters.empty()) {
          perf_counters.resize(query.performance_counter_descriptors.size());
        }

        // 将本次窗口结果写入查询指定的子卷字段，其他类别保持原值。
        query.update_counters(
                [&](const MDSPerformanceCounterDescriptor &desc, PerformanceCounter *counter) {
                    switch (desc.type) {
                      case MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC:
                        counter->first = aggr_metric.read_iops;
                        break;
                      case MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC:
                        counter->first = aggr_metric.write_iops;
                        break;
                      case MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC:
                        counter->first = aggr_metric.read_tpBs;
                        break;
                      case MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC:
                        counter->first = aggr_metric.write_tBps;
                        break;
                      case MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC:
                        counter->first = aggr_metric.avg_read_latency;
                        break;
                      case MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC:
                        counter->first = aggr_metric.avg_write_latency;
                        break;
                      case MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC:
                        counter->first = aggr_metric.quota_bytes;
                        break;
                      case MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC:
                        counter->first = aggr_metric.used_bytes;
                        break;
                      default:
                        break;
                    }
                },
                &perf_counters);
      }

      // non stale metric, continue to the next one
      ++it;
    }
  }
}

// 对已通过探测校验的客户端刷新建立所属秩索引，再更新其采样。
void MetricAggregator::refresh_metrics_for_rank(const entity_inst_t &client,
                                                mds_rank_t rank, const Metrics &metrics) {
  dout(20) << ": client=" << client << ", rank=" << rank << ", metrics="
           << metrics << dendl;

  // 活动秩在映射通知时已建立集合，此处不隐式创建缺失的秩。
  auto &p = clients_by_rank.at(rank);
  auto crpair = std::make_pair(client, rank);
  // 同一客户端在同一秩重复刷新时不会重复计数。
  bool ins = p.insert(client).second;
  // 仅新关联增加会话总量并注册独立计数器。
  if (ins) {
    dout(20) << ": rank=" << rank << " has " << p.size() << " connected"
             << " client(s)" << dendl;
    if (m_perf_counters) {
      m_perf_counters->inc(l_mds_client_metrics_num_clients);
    }

    std::string labels = ceph::perf_counters::key_create("mds_client_metrics-" + std::string(mds->mdsmap->get_fs_name()),
							 {{"client", stringify(client.name)},
							  {"rank", stringify(rank)}});
    PerfCountersBuilder plb(m_cct, labels, l_mds_per_client_metrics_start, l_mds_per_client_metrics_last);
    plb.add_u64(l_mds_per_client_metrics_cap_hits,
		"cap_hits", "Capability hits", "hcap", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_cap_misses,
		"cap_miss", "Capability misses", "mcap", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_time(l_mds_per_client_metrics_avg_read_latency,
		 "avg_read_latency", "Average Read Latency", "arlt", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_time(l_mds_per_client_metrics_avg_write_latency,
		 "avg_write_latency", "Average Write Latency", "awlt", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_time(l_mds_per_client_metrics_avg_metadata_latency,
		 "avg_metadata_latency", "Average Metadata Latency", "amlt", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_dentry_lease_hits,
		"dentry_lease_hits", "Dentry Lease Hits", "hden", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_dentry_lease_misses,
		"dentry_lease_miss", "Dentry Lease Misses", "mden", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_opened_files,
		"opened_files", "Open Files", "ofil", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_opened_inodes,
		"opened_inodes", "Open Inodes", "oino", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_pinned_icaps,
		"pinned_icaps", "Pinned Inode Caps", "pino", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_total_inodes,
		"total_inodes", "Total Inodes", "tino", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_total_read_ops,
		"total_read_ops", "Total Read Operations", "rops", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_total_read_size,
		"total_read_size", "Total Read Size", "rsiz", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_total_write_ops,
		"total_write_ops", "Total Write Operations", "wops", PerfCountersBuilder::PRIO_CRITICAL);
    plb.add_u64(l_mds_per_client_metrics_total_write_size,
		"total_write_size", "Total Write Size", "wsiz", PerfCountersBuilder::PRIO_CRITICAL);
    // 按客户端与秩的组合保存新计数器，供后续刷新复用。
    client_perf_counters[crpair] = plb.create_perf_counters();
    m_cct->get_perfcounters_collection()->add(client_perf_counters[crpair]);
  }

  // update perf counters
  PerfCounters *perf_counter_ptr = nullptr;
  if (client_perf_counters.contains(crpair)) {
    perf_counter_ptr = client_perf_counters[crpair];
  }

  // 本地计数器缺失时仍可继续更新下方查询表。
  if (perf_counter_ptr) {
    // client capability hit ratio
    // 能力命中组没有有效位，空刷新也会以零覆盖这两个值。
    perf_counter_ptr->set(l_mds_per_client_metrics_cap_hits, metrics.cap_hit_metric.hits);
    perf_counter_ptr->set(l_mds_per_client_metrics_cap_misses, metrics.cap_hit_metric.misses);

    // some averages
    // 延迟组仅在本轮有新数据时使用客户端均值更新。
    if (metrics.read_latency_metric.updated) {
      utime_t ravg(metrics.read_latency_metric.mean.tv.tv_sec * 100,
		   metrics.read_latency_metric.mean.tv.tv_nsec / 1000000);
      perf_counter_ptr->tset(l_mds_per_client_metrics_avg_read_latency, ravg);
    }
    if (metrics.write_latency_metric.updated) {
      utime_t wavg(metrics.write_latency_metric.mean.tv.tv_sec * 100,
		   metrics.write_latency_metric.mean.tv.tv_nsec / 1000000);
      perf_counter_ptr->set(l_mds_per_client_metrics_avg_write_latency, wavg);
    }
    if (metrics.metadata_latency_metric.updated) {
      utime_t mavg(metrics.metadata_latency_metric.mean.tv.tv_sec * 100,
		   metrics.metadata_latency_metric.mean.tv.tv_nsec / 1000000);
      perf_counter_ptr->set(l_mds_per_client_metrics_avg_metadata_latency, mavg);
    }

    // dentry leases
    // 租约命中对有独立标志，缺报时保留旧值。
    if (metrics.dentry_lease_metric.updated) {
      perf_counter_ptr->set(l_mds_per_client_metrics_dentry_lease_hits, metrics.dentry_lease_metric.hits);
      perf_counter_ptr->set(l_mds_per_client_metrics_dentry_lease_misses, metrics.dentry_lease_metric.misses);
    }

    // file+inode opens, pinned inode caps
    // 多组快照共用节点总量槽位，后写入的有效组会覆盖前值。
    if (metrics.opened_files_metric.updated) {
      perf_counter_ptr->set(l_mds_per_client_metrics_opened_files, metrics.opened_files_metric.opened_files);
      perf_counter_ptr->set(l_mds_per_client_metrics_total_inodes, metrics.opened_files_metric.total_inodes);
    }
    if (metrics.opened_inodes_metric.updated) {
      // 此处打开节点槽也写入总量，下面的查询路径则分别取两个字段。
      perf_counter_ptr->set(l_mds_per_client_metrics_opened_inodes, metrics.opened_inodes_metric.total_inodes);
      perf_counter_ptr->set(l_mds_per_client_metrics_total_inodes, metrics.opened_inodes_metric.total_inodes);
    }
    if (metrics.pinned_icaps_metric.updated) {
      perf_counter_ptr->set(l_mds_per_client_metrics_pinned_icaps, metrics.pinned_icaps_metric.pinned_icaps);
      perf_counter_ptr->set(l_mds_per_client_metrics_total_inodes, metrics.pinned_icaps_metric.total_inodes);
    }

    // read+write io metrics
    // 读写规模分别依赖自己的更新标志，允许只刷新一个方向。
    if (metrics.read_io_sizes_metric.updated) {
      perf_counter_ptr->set(l_mds_per_client_metrics_total_read_ops, metrics.read_io_sizes_metric.total_ops);
      perf_counter_ptr->set(l_mds_per_client_metrics_total_read_size, metrics.read_io_sizes_metric.total_size);
    }
    if (metrics.write_io_sizes_metric.updated) {
      perf_counter_ptr->set(l_mds_per_client_metrics_total_write_ops, metrics.write_io_sizes_metric.total_ops);
      perf_counter_ptr->set(l_mds_per_client_metrics_total_write_size, metrics.write_io_sizes_metric.total_size);
    }
  }

  // 按查询描述符把一组采样映射到两个整数槽位。
  auto update_counter_func = [&metrics](const MDSPerformanceCounterDescriptor &d,
                                        PerformanceCounter *c) {
    ceph_assert(d.is_supported());

    dout(20) << ": performance_counter_descriptor=" << d << dendl;

    switch (d.type) {
    // 能力组始终写入命中数与未命中数。
    case MDSPerformanceCounterType::CAP_HIT_METRIC:
      c->first = metrics.cap_hit_metric.hits;
      c->second = metrics.cap_hit_metric.misses;
      break;
    // 三种原始延迟按秒和纳秒分量传递，缺报的组不改旧槽位。
    case MDSPerformanceCounterType::READ_LATENCY_METRIC:
      if (metrics.read_latency_metric.updated) {
        c->first = metrics.read_latency_metric.lat.tv.tv_sec;
        c->second = metrics.read_latency_metric.lat.tv.tv_nsec;
      }
      break;
    case MDSPerformanceCounterType::WRITE_LATENCY_METRIC:
      if (metrics.write_latency_metric.updated) {
        c->first = metrics.write_latency_metric.lat.tv.tv_sec;
        c->second = metrics.write_latency_metric.lat.tv.tv_nsec;
      }
      break;
    case MDSPerformanceCounterType::METADATA_LATENCY_METRIC:
      if (metrics.metadata_latency_metric.updated) {
        c->first = metrics.metadata_latency_metric.lat.tv.tv_sec;
        c->second = metrics.metadata_latency_metric.lat.tv.tv_nsec;
      }
      break;
    // 租约组只在有效时成对写入命中和未命中次数。
    case MDSPerformanceCounterType::DENTRY_LEASE_METRIC:
      if (metrics.dentry_lease_metric.updated) {
        c->first = metrics.dentry_lease_metric.hits;
        c->second = metrics.dentry_lease_metric.misses;
      }
      break;
    // 文件数、固定能力数和打开节点数分别与同批节点总数配对。
    case MDSPerformanceCounterType::OPENED_FILES_METRIC:
      if (metrics.opened_files_metric.updated) {
        c->first = metrics.opened_files_metric.opened_files;
        c->second = metrics.opened_files_metric.total_inodes;
      }
      break;
    case MDSPerformanceCounterType::PINNED_ICAPS_METRIC:
      if (metrics.pinned_icaps_metric.updated) {
        c->first = metrics.pinned_icaps_metric.pinned_icaps;
        c->second = metrics.pinned_icaps_metric.total_inodes;
      }
      break;
    case MDSPerformanceCounterType::OPENED_INODES_METRIC:
      if (metrics.opened_inodes_metric.updated) {
        c->first = metrics.opened_inodes_metric.opened_inodes;
        c->second = metrics.opened_inodes_metric.total_inodes;
      }
      break;
    // 读取和写入分别用操作数与总字节数组成查询值。
    case MDSPerformanceCounterType::READ_IO_SIZES_METRIC:
      if (metrics.read_io_sizes_metric.updated) {
        c->first = metrics.read_io_sizes_metric.total_ops;
        c->second = metrics.read_io_sizes_metric.total_size;
      }
      break;
    case MDSPerformanceCounterType::WRITE_IO_SIZES_METRIC:
      if (metrics.write_io_sizes_metric.updated) {
        c->first = metrics.write_io_sizes_metric.total_ops;
        c->second = metrics.write_io_sizes_metric.total_size;
      }
      break;
    // 平均延迟使用客户端均值的两个时间分量。
    case MDSPerformanceCounterType::AVG_READ_LATENCY_METRIC:
      if (metrics.read_latency_metric.updated) {
        c->first = metrics.read_latency_metric.mean.tv.tv_sec;
        c->second = metrics.read_latency_metric.mean.tv.tv_nsec;
      }
      break;
    // 标准差查询传递平方和与计数，在这里不计算平方根。
    case MDSPerformanceCounterType::STDEV_READ_LATENCY_METRIC:
      if (metrics.read_latency_metric.updated) {
        c->first = metrics.read_latency_metric.sq_sum;
        c->second = metrics.read_latency_metric.count;
      }
      break;
    case MDSPerformanceCounterType::AVG_WRITE_LATENCY_METRIC:
      if (metrics.write_latency_metric.updated) {
        c->first = metrics.write_latency_metric.mean.tv.tv_sec;
        c->second = metrics.write_latency_metric.mean.tv.tv_nsec;
      }
      break;
    case MDSPerformanceCounterType::STDEV_WRITE_LATENCY_METRIC:
      if (metrics.write_latency_metric.updated) {
        c->first = metrics.write_latency_metric.sq_sum;
        c->second = metrics.write_latency_metric.count;
      }
      break;
    case MDSPerformanceCounterType::AVG_METADATA_LATENCY_METRIC:
      if (metrics.metadata_latency_metric.updated) {
        c->first = metrics.metadata_latency_metric.mean.tv.tv_sec;
        c->second = metrics.metadata_latency_metric.mean.tv.tv_nsec;
      }
      break;
    case MDSPerformanceCounterType::STDEV_METADATA_LATENCY_METRIC:
      if (metrics.metadata_latency_metric.updated) {
        c->first = metrics.metadata_latency_metric.sq_sum;
        c->second = metrics.metadata_latency_metric.count;
      }
      break;
    // subvolume metrics are handled in refresh_subvolume_metrics_for_rank()
    // 子卷数据另按路径汇总，客户端刷新不能覆盖它。
    case MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC:
    case MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC:
    case MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC:
    case MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC:
    case MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC:
    case MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC:
    case MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC:
    case MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC:
      break;
    // 其余未识别的描述符违反已支持类型的约定。
    default:
      ceph_abort_msg("unknown counter type");
    }
  };

  // 由发送秩和客户端实例生成查询所需的子键。
  auto sub_key_func = [client, rank](const MDSPerfMetricSubKeyDescriptor &d,
                                     MDSPerfMetricSubKey *sub_key) {
    ceph_assert(d.is_supported());

    dout(20) << ": sub_key_descriptor=" << d << dendl;

    std::string match_string;
    // 按描述符选取要做正则匹配的标识字符串。
    switch (d.type) {
    case MDSPerfMetricSubKeyType::MDS_RANK:
      match_string = stringify(rank);
      break;
    case MDSPerfMetricSubKeyType::CLIENT_ID:
      match_string = stringify(client);
      break;
    // subvolumes metrics are handled in refresh_subvolume_metrics_for_rank()
    // 客户端采样无法提供路径，要求该子键的查询在此不匹配。
    case MDSPerfMetricSubKeyType::SUBVOLUME_PATH:
      return false;
      break;
    default:
      ceph_abort_msg("unknown counter type");
    }

    dout(20) << ": match_string=" << match_string << dendl;

    std::smatch match;
    // 任一子键匹配失败都会阻止生成整条复合键。
    if (!std::regex_search(match_string, match, d.regex)) {
      return false;
    }
    // 只有整体匹配而没有捕获组时无法生成分组值。
    if (match.size() <= 1) {
      return false;
    }
    // 从第一个捕获组开始依次加入，排除下标零的完整匹配。
    for (size_t i = 1; i < match.size(); ++i) {
      sub_key->push_back(match[i].str());
    }
    return true;
  };

  // 同一客户端刷新可以同时命中多个查询。
  for (auto& [query, perf_key_map] : query_metrics_map) {
    MDSPerfMetricKey key;
    if (query.get_key(sub_key_func, &key)) {
      // 仅命中后才按键取得或创建计数向量并逐槽更新。
      query.update_counters(update_counter_func, &perf_key_map[key]);
    }
  }
}

// 单项删除和整秩退出共用计数扣减与查询清理，只有前者逐项摘除登记。
void MetricAggregator::remove_metrics_for_rank(const entity_inst_t &client,
                                               mds_rank_t rank, bool remove) {
  dout(20) << ": client=" << client << ", rank=" << rank << dendl;

  // 整秩清理传假，跳过集合修改和按客户端释放计数器的分支。
  if (remove) {
    // During max_mds / failover churn, UPDATE_TYPE_REMOVE can arrive for a
    // client that was never tracked or was already culled when the rank was
    // recycled. Treat that as an idempotent no-op.
    auto rank_it = clients_by_rank.find(rank);
    // 秩已退出或客户端已删除时直接返回，避免重复扣减总数。
    if (rank_it == clients_by_rank.end() ||
        rank_it->second.erase(client) == 0) {
      dout(5) << ": client=" << client << " not tracked for rank=" << rank
               << ", ignoring remove" << dendl;
      return;
    }
    auto &p = rank_it->second;
    dout(20) << ": rank=" << rank << " has " << p.size() << " connected"
             << " client(s)" << dendl;
    auto crpair = std::make_pair(client, rank);
    auto perf_it = client_perf_counters.find(crpair);
    // 只有对应计数器仍存在时才注销和释放。
    if (perf_it != client_perf_counters.end()) {
      m_cct->get_perfcounters_collection()->remove(perf_it->second);
      delete perf_it->second;
      client_perf_counters.erase(perf_it);
    } else {
      dout(5) << ": missing perf counters for client=" << client
              << " rank=" << rank << dendl;
    }
  }
  // 成功移除的单项和整秩遍历到的每个客户端各扣减一次。
  if (m_perf_counters) {
    m_perf_counters->dec(l_mds_client_metrics_num_clients);
  }

  // 重新生成与客户端相关的查询键，供后续从各查询中删除。
  auto sub_key_func = [client, rank](const MDSPerfMetricSubKeyDescriptor &d,
                                     MDSPerfMetricSubKey *sub_key) {
    ceph_assert(d.is_supported());
    dout(20) << ": sub_key_descriptor=" << d << dendl;

    std::string match_string;
    // 根据秩或客户端生成匹配文本，路径分支保留空字符串。
    switch (d.type) {
    case MDSPerfMetricSubKeyType::MDS_RANK:
      match_string = stringify(rank);
      break;
    case MDSPerfMetricSubKeyType::CLIENT_ID:
      match_string = stringify(client);
      break;
        // subvolume metrics are handled in refresh_subvolume_metrics_for_rank()
    case MDSPerfMetricSubKeyType::SUBVOLUME_PATH:
        break;
    default:
      ceph_abort_msg("unknown counter type");
    }

    dout(20) << ": match_string=" << match_string << dendl;

    std::smatch match;
    // 未命中正则或缺少捕获组时不删除该查询下的数据。
    if (!std::regex_search(match_string, match, d.regex)) {
      return false;
    }
    if (match.size() <= 1) {
      return false;
    }
    // 按描述符捕获组的原顺序恢复子键。
    for (size_t i = 1; i < match.size(); ++i) {
      sub_key->push_back(match[i].str());
    }
    return true;
  };

  // 对每个现有查询分别尝试清理，缺失的键无需补建。
  for (auto& [query, perf_key_map] : query_metrics_map) {
    MDSPerfMetricKey key;
    if (query.get_key(sub_key_func, &key)) {
      if (perf_key_map.erase(key)) {
        dout(10) << ": removed metric for key=" << key << dendl;
      }
    }
  }
}

// 以整批消息为单位校验探测记录，再按数据所属层次分别更新。
void MetricAggregator::handle_mds_metrics(const cref_t<MMDSMetrics> &m) {
  const metrics_message_t &metrics_message = m->metrics_message;

  auto seq = metrics_message.seq;
  auto rank = metrics_message.rank;
  auto &client_metrics_map = metrics_message.client_metrics_map;
  auto &subvolume_metrics = metrics_message.subvolume_metrics;

  dout(20) << ": applying " << client_metrics_map.size() << "+"
	   << subvolume_metrics.size() << " updates for rank="
           << rank << " with sequence number " << seq << dendl;

  // 在同一临界区完成校验和应用，避免秩在两者之间被移除。
  std::scoped_lock locker(lock);
  // 关闭后拒绝整批数据，防止重建已释放的计数器。
  if (stopping) {
    dout(10) << ": stopping" << dendl;
    return;
  }
  // 未探测过该秩或序号已不在记录中就丢弃整批，当前命中的序号仍可再次匹配。
  if (!mds_pinger.pong_received(rank, seq)) {
    return;
  }

  // 同一消息可以同时包含不同客户端的刷新和退出。
  for (auto& [client, metrics] : client_metrics_map) {
    switch (metrics.update_type) {
    case UpdateType::UPDATE_TYPE_REFRESH:
      // 使用消息携带的发送秩定位该客户端的归属集合。
      refresh_metrics_for_rank(client, rank, metrics);
      break;
    case UpdateType::UPDATE_TYPE_REMOVE:
      // 显式删除要求逐项摘除客户端，重复通知由删除入口过滤。
      remove_metrics_for_rank(client, rank, true);
      break;
    // 未知操作码没有兼容分支，会直接中止进程。
    default:
      ceph_abort();
    }
  }

  // 客户端表为空时仍要推进子卷窗口并更新秩负载。
  refresh_subvolume_metrics_for_rank(rank, subvolume_metrics);
  update_rank_perf_metrics(rank, metrics_message.rank_metrics);
}

// 以发送秩为键登记并覆盖其最近一次负载采样。
void MetricAggregator::update_rank_perf_metrics(mds_rank_t rank, const RankPerfMetrics& metrics) {
  auto &perf_counter = rank_perf_counters[rank];
  // 首次收到该秩的有效批次才建立计数器。
  if (!perf_counter) {
    std::string labels = ceph::perf_counters::key_create(
      "mds_rank_perf",
      {{"rank", stringify(rank)}});
    PerfCountersBuilder plb(m_cct, labels,
                            l_mds_rank_perf_start, l_mds_rank_perf_last);
    plb.add_u64(l_mds_rank_perf_cpu_usage,
                "cpu_usage",
                "Sum of per-core CPU utilisation reported for this MDS (100 == one full core)",
                "cpu%",
                PerfCountersBuilder::PRIO_USEFUL);
    plb.add_u64(l_mds_rank_perf_open_requests,
                "open_requests",
                "Number of metadata requests currently in flight on this MDS",
                "req",
                PerfCountersBuilder::PRIO_USEFUL);
    perf_counter = plb.create_perf_counters();
    m_cct->get_perfcounters_collection()->add(perf_counter);
  }
  // 两项都是当前快照，后续批次直接覆盖。
  perf_counter->set(l_mds_rank_perf_cpu_usage, metrics.cpu_usage_percent);
  perf_counter->set(l_mds_rank_perf_open_requests, metrics.open_requests);
}

// 秩退出活动集合时逐客户端清理查询结果，再整体移除归属关系。
void MetricAggregator::cull_metrics_for_rank(mds_rank_t rank) {
  dout(20) << ": rank=" << rank << dendl;

  auto &p = clients_by_rank.at(rank);
  // 遍历时保持集合不变，避免让当前迭代器失效。
  for (auto &client : p) {
    // 传假也会跳过单个客户端计数器的注销，不能等同于逐项删除。
    remove_metrics_for_rank(client, rank, false);
  }

  dout(10) << ": culled " << p.size() << " clients" << dendl;
  // 离开遍历后再删除整个集合，并撤销该秩独立的负载记录。
  clients_by_rank.erase(rank);
  remove_rank_perf_metrics_for_rank(rank);
}

// 对从未上报过负载的秩允许直接跳过回收。
void MetricAggregator::remove_rank_perf_metrics_for_rank(mds_rank_t rank) {
  auto it = rank_perf_counters.find(rank);
  // 找到登记后依次注销、释放并移除指针。
  if (it != rank_perf_counters.end()) {
    m_cct->get_perfcounters_collection()->remove(it->second);
    delete it->second;
    rank_perf_counters.erase(it);
  }
}

// 按新旧活动秩编号的集合差维护探测目标。
void MetricAggregator::notify_mdsmap(const MDSMap &mdsmap) {
  dout(10) << dendl;

  // 在聚合锁内一起修改地址、客户端索引和探测状态。
  std::scoped_lock locker(lock);
  std::set<mds_rank_t> current_active;
  mdsmap.get_active_mds_set(current_active);

  std::set<mds_rank_t> active_set;
  // 从旧地址表提取上一次的活动秩编号，地址本身不参与差集。
  boost::copy(active_rank_addrs | boost::adaptors::map_keys,
              std::inserter(active_set, active_set.begin()));

  std::set<mds_rank_t> diff;
  // 旧集合减去新集合得到本次退出的秩。
  std::set_difference(active_set.begin(), active_set.end(),
                      current_active.begin(), current_active.end(),
                      std::inserter(diff, diff.end()));

  // 每个退出秩先停止后续探测，再清理其关联数据。
  for (auto &rank : diff) {
    dout(10) << ": mds rank=" << rank << " removed from mdsmap" << dendl;
    active_rank_addrs.erase(rank);
    // 清理仍需访问旧客户端集合，因此由清理函数负责最后摘除集合。
    cull_metrics_for_rank(rank);
    // 废弃旧探测记录，后续回送须能匹配当前保留的序号。
    mds_pinger.reset_ping(rank);
  }

  diff.clear();
  // 新集合减去旧集合只找新增编号，持续活动的同号秩不会在这里刷新地址。
  std::set_difference(current_active.begin(), current_active.end(),
                      active_set.begin(), active_set.end(),
                      std::inserter(diff, diff.end()));

  // 为每个新增秩同时建立探测目标和空的客户端集合。
  for (auto &rank : diff) {
    auto rank_addr = mdsmap.get_addrs(rank);
    dout(10) << ": active rank=" << rank << " (mds." << mdsmap.get_mds_info(rank).name
             << ") has addr=" << rank_addr << dendl;
    active_rank_addrs.emplace(rank, rank_addr);
    // 在首条刷新到来前满足按秩直接查表的前提。
    clients_by_rank.emplace(rank, std::unordered_set<entity_inst_t>{});
  }

  dout(10) << ": active set=["  << active_rank_addrs << "]" << dendl;
}

// 管理器变更订阅时只保留新集合中仍有的查询及其历史数据。
void MetricAggregator::set_perf_queries(const ConfigPayload &config_payload) {
  const MDSConfigPayload &mds_config_payload = std::get<MDSConfigPayload>(config_payload);
  const std::map<MDSPerfMetricQuery, MDSPerfMetricLimits> &queries = mds_config_payload.config;

  dout(10) << ": setting " << queries.size() << " perf_queries" << dendl;

  // 与消息更新共用聚合锁，防止替换查询表时丢失并发刷新。
  std::scoped_lock locker(lock);
  std::map<MDSPerfMetricQuery, std::map<MDSPerfMetricKey, PerformanceCounters>> new_data;
  // 按新配置逐项迁移旧值，新查询通过下标访问获得空表。
  for (auto &p : queries) {
    dout(10) << ": perf_query " << p << dendl;
    std::swap(new_data[p.first], query_metrics_map[p.first]);
  }
  // 一次交换发布新集合，不再订阅的旧数据随局部对象释放。
  std::swap(query_metrics_map, new_data);
}

MetricPayload MetricAggregator::get_perf_reports() {
  MDSMetricPayload payload;
  MDSPerfMetricReport &metric_report = payload.metric_report;
  std::map<MDSPerfMetricQuery, MDSPerfMetrics> &reports = metric_report.reports;

  std::scoped_lock locker(lock);

  for (auto& [query, counters] : query_metrics_map) {
    auto &report = reports[query];

    query.get_performance_counter_descriptors(&report.performance_counter_descriptors);

    auto &descriptors = report.performance_counter_descriptors;

    dout(20) << ": descriptors=" << descriptors << dendl;

    for (auto &p : counters) {
      dout(20) << ": packing perf_metric_key=" << p.first << ", perf_counter="
               << p.second << dendl;
      auto &bl = report.group_packed_performance_counters[p.first];
      query.pack_counters(p.second, &bl);
    }
  }

  // stash a copy of dealyed and failed ranks. mgr culls out metrics
  // for failed ranks and tags metrics for delayed ranks as "stale".
  for (auto &p : active_rank_addrs) {
    auto rank = p.first;
    if (mds_pinger.is_rank_lagging(rank)) {
      metric_report.rank_metrics_delayed.insert(rank);
    }
  }

  return payload;
}
