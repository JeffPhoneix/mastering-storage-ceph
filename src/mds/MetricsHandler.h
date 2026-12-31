// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_METRICS_HANDLER_H
#define CEPH_MDS_METRICS_HANDLER_H

#include <chrono>
#include <map>
#include <mutex>
#include <unordered_map>
#include <thread>
#include <utility>

#include "msg/Dispatcher.h"
#include "common/ceph_mutex.h"

#include "mds/MDSPerfMetricTypes.h"
#include "include/cephfs/metrics/Types.h"

#include <boost/optional.hpp>
#include <boost/variant/static_visitor.hpp>

struct CapInfoPayload;
struct ReadLatencyPayload;
struct WriteLatencyPayload;
struct MetadataLatencyPayload;
struct DentryLeasePayload;
struct OpenedFilesPayload;
struct PinnedIcapsPayload;
struct OpenedInodesPayload;
struct ReadIoSizesPayload;
struct WriteIoSizesPayload;
struct SubvolumeMetricsPayload;
struct UnknownPayload;
struct AggregatedIOMetrics;
class MClientMetrics;
class MDSMap;
class MDSRank;
class MMDSPing;
class Session;

// 每个秩接收客户端采样，按会话归集后定期发送给零号秩。
class MetricsHandler : public Dispatcher {
public:
  // 借用本秩访问连接会话、缓存和消息发送接口。
  MetricsHandler(CephContext *cct, MDSRank *mds);

  // 只消费客户端连接发来的指标和元数据服务器连接发来的探测消息。
  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;

  // 连接建立本身不登记指标，登记由服务端会话路径触发。
  void ms_handle_connect(Connection *c) override {
  }
  // 连接重置交给其他分发器处理，不在这里删除会话。
  bool ms_handle_reset(Connection *c) override {
    return false;
  }
  // 对端重置不会直接改变待发送的指标表。
  void ms_handle_remote_reset(Connection *c) override {
  }
  // 拒绝连接由其他分发器处理。
  bool ms_handle_refused(Connection *c) override {
    return false;
  }

  // 建立或恢复会话时按客户端实例登记刷新项。
  void add_session(Session *session);
  // 同轮退出可在本地移除，否则为聚合端保留删除通知。
  void remove_session(Session *session);

  // 启动唯一的周期更新线程。
  void init();
  // 通知更新线程停止并等它退出后再释放本地计数器。
  void shutdown();

  // 零号秩退出或地址变更时废弃旧探测序号。
  void notify_mdsmap(const MDSMap &mdsmap);

  // Called from MDCache::broadcast_quota_to_client to update quota for subvolumes
  // quota_bytes: only updated if > 0, unless force_zero is true (quota removed)
  // used_bytes is fetched dynamically from inode rstat in aggregate_subvolume_metrics
  // 配额广播同步更新字节数，显式取消配额才允许零覆盖已有上限。
  void maybe_update_subvolume_quota(inodeno_t subvol_id, uint64_t quota_bytes, uint64_t used_bytes, bool force_zero = false);

private:
  // 普通载荷借助变体访问器按类型写入同一会话的快照。
  struct HandlePayloadVisitor : public boost::static_visitor<void> {
    // 指向拥有客户端表和当前临界区的处理器。
    MetricsHandler *metrics_handler;
    // 借用连接上的会话以取得客户端实例键。
    Session *session;

    // 访问器只在当前载荷分发期间使用这两个指针。
    HandlePayloadVisitor(MetricsHandler *metrics_handler, Session *session)
      : metrics_handler(metrics_handler), session(session) {
    }

    // 将具体载荷交给对应重载，无需在会话表中保存变体对象。
    template <typename ClientMetricPayload>
    inline void operator()(const ClientMetricPayload &payload) const {
      metrics_handler->handle_payload(session, payload);
    }
    
    // Specialization for SubvolumeMetricsPayload - should not be called
    // as it's handled specially in handle_client_metrics
    // just for the compiler to be happy with visitor pattern
    // 子卷查询需要能临时解锁的入口，误经普通访问器会中止。
    inline void operator()(const SubvolumeMetricsPayload &) const {
      ceph_abort_msg("SubvolumeMetricsPayload should be handled specially");
    }
  };

  std::unique_ptr<PerfCounters> create_subv_perf_counter(const std::string& subv_name);

  // 向所属秩查询路径和递归用量时会进入秩锁。
  MDSRank *mds;
  // drop this lock when calling ->send_message_mds() else mds might
  // deadlock
  // 串行化会话增删、传入采样、映射变动与更新线程的批次切换。
  ceph::mutex lock = ceph::make_mutex("MetricsHandler::lock");

  // ISN sent by rank0 pinger is 1
  // 原样回送最近收到的探测号，零表示尚未收到有效起始号。
  version_t next_seq = 0;

  // sequence number incremented on each update sent to rank 0.
  // this is nowhere related to next_seq and is completely used
  // locally to figure out if a session got added and removed
  // within an update to rank 0.
  // 本地批次号仅在探测号非零时递增，不代表聚合端确认。
  version_t last_updated_seq = 0;

  // 周期线程在休眠时释放指标锁。
  std::thread updater;
  // 按客户端实例保存登记批次和下一次要发出的采样或删除标记。
  std::map<entity_inst_t, std::pair<version_t, Metrics>> client_metrics_map;
  // maps subvolume path -> aggregated metrics from all clients reporting to this MDS instance
  // 同一路径的各客户端样本在发送前按操作数加权。
  std::unordered_map<std::string, std::vector<AggregatedIOMetrics>> subvolume_metrics_map;
  // 以秒保存窗口长度，零值关闭本地配额条目过期清理。
  uint64_t subv_window_sec = 0;

  // maps subvolume_id (inode number) -> quota info, updated when quota is broadcast to clients
  // used_bytes is fetched dynamically from inode rstat, not cached here
  // 缓存配额广播的快照，未取得本轮用量条目时可以回退到这里。
  struct SubvolumeQuotaInfo {
    // 上限按字节计，显式移除配额后为零。
    uint64_t quota_bytes = 0;
    // 保留广播时的递归用量，按字节计。
    uint64_t used_bytes = 0;
    // 配额更新和汇总命中均可延后本项过期。
    std::chrono::steady_clock::time_point last_activity;
  };
  // 以子卷索引节点号关联配额广播与路径样本。
  std::unordered_map<inodeno_t, SubvolumeQuotaInfo> subvolume_quota;
  // address of rank 0 mds, so that the message can be sent withoutå
  // acquiring mds_lock. misdirected messages to rank 0 are taken
  // care of by rank 0.
  // 没有活动零号秩时地址为空，更新线程暂不取走待发送数据。
  boost::optional<entity_addrvec_t> addr_rank0;

  // 在指标锁内发布停止请求，由周期线程在循环头检查。
  bool stopping = false;

  // 用客户端能力命中和未命中数覆盖本轮值。
  void handle_payload(Session *session, const CapInfoPayload &payload);
  // 保存本次读延迟及其分布统计。
  void handle_payload(Session *session, const ReadLatencyPayload &payload);
  // 写延迟只更新写入组的有效标志和数值。
  void handle_payload(Session *session, const WriteLatencyPayload &payload);
  // 保存元数据操作的延迟样本和均值。
  void handle_payload(Session *session, const MetadataLatencyPayload &payload);
  // 记录租约命中对，不参与目录项加锁。
  void handle_payload(Session *session, const DentryLeasePayload &payload);
  // 更新打开文件数与随报的节点总数。
  void handle_payload(Session *session, const OpenedFilesPayload &payload);
  // 更新固定能力数及其对应的节点总数。
  void handle_payload(Session *session, const PinnedIcapsPayload &payload);
  // 按打开的索引节点数量记录会话快照。
  void handle_payload(Session *session, const OpenedInodesPayload &payload);
  // 保存读取次数和总字节数。
  void handle_payload(Session *session, const ReadIoSizesPayload &payload);
  // 保存写入次数和总字节数。
  void handle_payload(Session *session, const WriteIoSizesPayload &payload);
  // 子卷载荷需借用调用者的锁守卫，在查路径期间暂时解锁。
  void handle_payload(Session *session, const SubvolumeMetricsPayload &payload, std::unique_lock<ceph::mutex> &lock_guard);
  // 跳过未知类型，允许同条消息中的其他载荷继续分发。
  void handle_payload(Session *session, const UnknownPayload &payload);

  // 在锁内替换下次消息回显的探测号。
  void set_next_seq(version_t seq);
  // 清除探测号并将现存会话重新归入当前本地批次。
  void reset_seq();

  // 非活动秩或缺少会话时丢弃整条客户端消息。
  void handle_client_metrics(const cref_t<MClientMetrics> &m);
  // 收到探测只更新序号，由周期线程随指标回送。
  void handle_mds_ping(const cref_t<MMDSPing> &m);

  // 取走本批采样并在指标锁外发往零号秩。
  void update_rank0(std::unique_lock<ceph::mutex>& locker);

  // RAII helper to temporarily unlock/relock a unique_lock
  // 临时让出调用者的指标锁，以便进入需要秩锁的查询路径。
  struct UnlockGuard {
    // 引用外层守卫，恢复时沿用原来的锁对象。
    std::unique_lock<ceph::mutex>& lk;
    // 构造即解锁，要求传入的守卫当前拥有锁。
    explicit UnlockGuard(std::unique_lock<ceph::mutex>& l) : lk(l) { lk.unlock(); }
    // 离开局部作用域时尝试恢复持锁状态。
    ~UnlockGuard() noexcept {
      // 已重新取得锁则跳过，重取异常不会从析构函数向外传播。
      if (!lk.owns_lock()) {
        try { lk.lock(); } catch (...) {
          // avoid throwing from destructor
        }
      }
    }
  };

  // 合并单个路径的样本，结合节点用量快照与配额缓存填充结果。
  void aggregate_subvolume_metrics(const std::string& subvolume_path,
                                   const std::vector<AggregatedIOMetrics>& metrics_list,
                                   const std::unordered_map<inodeno_t, uint64_t>& subvol_used_bytes,
                                   SubvolumeMetric &res);

  // 用两次进程累计时钟滴答的差值估算多核使用率。
  void sample_cpu_usage();
  // 从操作跟踪器读取当前在途数。
  void sample_open_requests();

  // 非零号秩拥有本地计数器，零号秩由聚合器统一登记。
  PerfCounters *rank_perf_counters = nullptr;
  // 每秒时钟滴答数，零表示无法换算处理器时间。
  long clk_tck = 0;
  // 跨更新轮次保存秩级快照与计算利用率所需的基准。
  struct RankTelemetry {
    // 可直接放入下一批秩间消息的两个数值。
    RankPerfMetrics metrics;
    // 首次成功采样只建立基准，无法计算区间使用率。
    bool cpu_sample_initialized = false;
    // 上次有效基准的进程累计时钟滴答数。
    uint64_t last_cpu_total_ticks = 0;
    // 与累计值同时保存的单调时间，用于求实际间隔。
    std::chrono::steady_clock::time_point last_cpu_sample_time{};
  } rank_telemetry;
};

#endif // CEPH_MDS_METRICS_HANDLER_H
