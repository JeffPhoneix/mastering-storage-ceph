// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_METRIC_AGGREGATOR_H
#define CEPH_MDS_METRIC_AGGREGATOR_H

#include <map>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "msg/Dispatcher.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

#include "mgr/Types.h" // for PerformanceCounters
#include "mgr/MetricTypes.h" // for MetricPayload
#include "mds/MDSPerfMetricTypes.h"

#include "MDSPinger.h"
#include "mdstypes.h" // for struct SubvolumeMetric

struct entity_inst_t;
class MDSMap;
class MDSRank;
class MMDSMetrics;
struct Metrics;
class MgrClient;
struct MDSPerfMetricQuery;
namespace TOPNSPC::common { class PerfCounters; }

// 零号秩集中接收各活动秩的指标，按探测记录筛选回送消息。
class MetricAggregator : public Dispatcher {
public:
  // 绑定本秩的通信接口与管理器客户端，供探测和查询共用。
  MetricAggregator(CephContext *cct, MDSRank *mds, MgrClient *mgrc);

  // 启动周期探测并注册管理器查询回调。
  int init();
  // 停止接收更新并等待探测线程退出。
  void shutdown();

  // 根据活动秩集合的增删维护发送地址和客户端归属。
  void notify_mdsmap(const MDSMap &mdsmap);

  // 仅消费元数据服务器连接发来的秩间指标消息。
  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;

  // 连接成功不等同于进入活动秩集合。
  void ms_handle_connect(Connection *c) override {
  }
  // 连接重置不在此处触发整秩清理。
  bool ms_handle_reset(Connection *c) override {
    return false;
  }
  // 对端重置后仍以映射通知为成员变动依据。
  void ms_handle_remote_reset(Connection *c) override {
  }
  // 此分发器不接管连接拒绝事件。
  bool ms_handle_refused(Connection *c) override {
    return false;
  }

private:
  // drop this lock when calling ->send_message_mds() else mds might
  // deadlock
  // 保护活动地址、按秩登记的客户端和查询结果，使映射变更与回送处理互斥。
  ceph::mutex lock = ceph::make_mutex("MetricAggregator::lock");
  // 借用进程上下文管理计数器集合。
  CephContext *m_cct;
  // 本秩提供文件系统身份和探测发送通道。
  MDSRank *mds;
  // 管理器客户端提供查询配置与结果回调入口。
  MgrClient *mgrc;

  // maintain a map of rank to list of clients so that when a rank
  // goes away we cull metrics of clients connected to that rank.
  // 每个秩独立去重客户端实例，整秩退出时据此枚举待清理项。
  std::map<mds_rank_t, std::unordered_set<entity_inst_t>> clients_by_rank;

  // user query to metrics map
  // 第一层按查询定义隔离，第二层按匹配出的复合键保存有序计数值。
  std::map<MDSPerfMetricQuery, std::map<MDSPerfMetricKey, PerformanceCounters>> query_metrics_map;

  // 逐秩保存探测号及发送时刻，用于判定回送能否应用。
  MDSPinger mds_pinger;
  // 后台线程定期遍历活动地址，不依赖客户端采样到达。
  std::thread pinger;

  // 按活动秩保存发送地址，供探测线程直接使用。
  std::map<mds_rank_t, entity_addrvec_t> active_rank_addrs;

  // 关闭后拒绝新批次，并让探测线程在下次检查时退出。
  bool stopping = false;

  // 全局计数按客户端与秩的关联数增减。
  TOPNSPC::common::PerfCounters *m_perf_counters;
  // 同一客户端连到不同秩时分别保存计数器。
  std::map<std::pair<entity_inst_t, mds_rank_t>, TOPNSPC::common::PerfCounters*> client_perf_counters;
  // 每个新路径建立窗口时使用的持续秒数。
  uint64_t subv_window_sec = 0;
  // 以路径为键合并多个秩送来的子卷样本。
  std::unordered_map<std::string, SlidingWindowTracker<SubvolumeMetric>> subvolume_aggregated_metrics;
  // 路径窗口清空时同步注销对应的计数器。
  std::map<std::string, PerfCounters*> subvolume_perf_counters;
  // 各秩的最新负载快照独立于该秩是否有客户端。
  std::map<mds_rank_t, PerfCounters*> rank_perf_counters;

  // 先校验探测记录，再将整条消息应用到客户端、子卷和秩三个层次。
  void handle_mds_metrics(const cref_t<MMDSMetrics> &m);

  // 首次见到客户端与秩的组合时登记，后续批次刷新原记录。
  void refresh_metrics_for_rank(const entity_inst_t &client, mds_rank_t rank,
                                const Metrics &metrics);
  // 向路径窗口追加本批样本，同时淘汰其他已过期路径。
  void refresh_subvolume_metrics_for_rank(mds_rank_t rank, const std::vector<SubvolumeMetric> &metrics);
  // 单项删除传真，遍历整秩集合时传假以免修改正在遍历的集合。
  void remove_metrics_for_rank(const entity_inst_t &client, mds_rank_t rank, bool remove);
  // 按发送秩覆盖负载值，不累加各轮在途数。
  void update_rank_perf_metrics(mds_rank_t rank, const RankPerfMetrics& metrics);
  // 秩退出活动集合时撤销其负载计数器。
  void remove_rank_perf_metrics_for_rank(mds_rank_t rank);

  // 依据该秩的客户端集合清理查询键，再移除整组登记。
  void cull_metrics_for_rank(mds_rank_t rank);

  // 调用方持有聚合锁，遍历期间地址表不会被映射通知改写。
  void ping_all_active_ranks();

  // 替换查询集合时保留仍被订阅的查询数据。
  void set_perf_queries(const ConfigPayload &config_payload);
  MetricPayload get_perf_reports();
};

#endif // CEPH_MDS_METRIC_AGGREGATOR_H
