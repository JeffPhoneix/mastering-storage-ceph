// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MetricsHandler.h"

#include <cmath>
#include <cstdlib>
#include <limits>
#include <string>
#include <variant>
#include <vector>
#include <unistd.h>

#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_key.h"
#include "include/util.h"

#include "include/fs_types.h"
#include "include/stringify.h"
#include "messages/MClientMetrics.h"
#include "messages/MMDSMetrics.h"
#include "messages/MMDSPing.h"

#include "MDSRank.h"
#include "MDCache.h"
#include "CInode.h"
#include "SessionMap.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << __func__ << ": mds.metrics"

// 初始化秩级采样所需的进程时钟换算比例。
MetricsHandler::MetricsHandler(CephContext *cct, MDSRank *mds)
  : Dispatcher(cct),
    mds(mds) {
  // 从系统读取每秒时钟滴答数，供周期线程换算处理器秒数。
  clk_tck = sysconf(_SC_CLK_TCK);
  // 读取失败或频率无效时以零禁用换算，仍可上报其他字段。
  if (clk_tck <= 0) {
    dout(1) << "failed to determine clock ticks per second, cpu usage metric disabled" << dendl;
    clk_tck = 0;
  }
}

// 同时检查消息号和连接对端类型，防止把不同来源的消息交给错误入口。
Dispatcher::dispatch_result_t MetricsHandler::ms_dispatch2(const ref_t<Message> &m) {
  // 只有客户端连接能提交客户端采样。
  if (m->get_type() == CEPH_MSG_CLIENT_METRICS &&
      m->get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_CLIENT) {
    // 接管消息后即使内部因恢复而丢弃，也向分发器返回已消费。
    handle_client_metrics(ref_cast<MClientMetrics>(m));
    return true;
  // 探测消息要求来自元数据服务器连接。
  } else if (m->get_type() == MSG_MDS_PING &&
             m->get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_MDS) {
    const Message *msg = m.get();
    const MMDSOp *op = dynamic_cast<const MMDSOp*>(msg);
    if (!op)
      dout(0) << typeid(*msg).name() << " is not an MMDSOp type" << dendl;
    // 在交给探测处理函数前确认消息属于秩间操作。
    ceph_assert(op);
    handle_mds_ping(ref_cast<MMDSPing>(m));
    return true;
  }
  // 其他消息继续交给后续分发器。
  return false;
}

// 建立本秩的采样资源并启动定时转发。
void MetricsHandler::init() {
  dout(10) << dendl;

  // Create local perf counters for non-rank0 MDS only. Rank0's perf counters
  // are created by MetricAggregator::update_rank_perf_metrics() to avoid
  // duplicate counters (MetricAggregator creates counters for all ranks).
  // 零号秩由聚合器统一建表，避免重复注册同名计数器。
  if (mds->get_nodeid() != 0 && !rank_perf_counters) {
    std::string labels = ceph::perf_counters::key_create(
      "mds_rank_perf",
      {{"rank", stringify(mds->get_nodeid())}});

    PerfCountersBuilder plb(cct, labels,
                            l_mds_rank_perf_start, l_mds_rank_perf_last);
    plb.add_u64(l_mds_rank_perf_cpu_usage,
                "cpu_usage",
                "Sum of per-core CPU utilisation for this MDS (100 == one full core)",
                "cpu%",
                PerfCountersBuilder::PRIO_USEFUL);
    plb.add_u64(l_mds_rank_perf_open_requests,
                "open_requests",
                "Number of metadata requests currently in flight",
                "req",
                PerfCountersBuilder::PRIO_USEFUL);
    rank_perf_counters = plb.create_perf_counters();
    cct->get_perfcounters_collection()->add(rank_perf_counters);
  }

  // 缓存以秒为单位的窗口长度，配额过期阈值取其两倍。
  subv_window_sec = g_conf().get_val<std::chrono::seconds>("subv_metrics_window_interval").count();

  // 后台线程独立推进发送周期，不要求客户端消息触发。
  updater = std::thread([this]() {
      ceph_pthread_setname("mds-metrics");
      // 在同一把锁下检查停机标记和切换待发批次。
      std::unique_lock locker(lock);
      while (!stopping) {
        // 每轮重读秒数配置，休眠期间允许接收新载荷和会话变更。
        double after = g_conf().get_val<std::chrono::seconds>("mds_metrics_update_interval").count();
        locker.unlock();
        sleep(after);
        // 醒来后先重取锁再取走采样，停机标记到下一轮循环头才复查。
        locker.lock();
        update_rank0(locker);
      }
    });
}

// 请求停止周期更新，等待最后一次可能的发送结束。
void MetricsHandler::shutdown() {
  dout(10) << dendl;

  {
    // 与循环头的读取互斥，重复关闭会触发断言。
    std::scoped_lock locker(lock);
    ceph_assert(!stopping);
    stopping = true;
  }

  // 在锁外等待，避免阻塞休眠结束后需要重新取锁的线程。
  if (updater.joinable()) {
    updater.join();
  }

  // 后台采样已结束，才可注销并释放非零号秩的本地计数器。
  if (rank_perf_counters) {
    cct->get_perfcounters_collection()->remove(rank_perf_counters);
    delete rank_perf_counters;
    rank_perf_counters = nullptr;
  }
}


// 服务端建立或恢复会话后，把客户端实例纳入周期刷新。
void MetricsHandler::add_session(Session *session) {
  ceph_assert(session != nullptr);

  auto &client = session->info.inst;
  dout(10) << ": session=" << session << ", client=" << client << dendl;

  // 与定时取走快照的线程互斥，保证登记批次与刷新标志一起生效。
  std::scoped_lock locker(lock);

  // 新实例记下当前本地批次，重复登记保留旧条目及其采样。
  auto p = client_metrics_map.emplace(client, std::pair(last_updated_seq, Metrics())).first;
  auto &metrics = p->second.second;
  // 同一实例再次登记时撤销尚未发出的删除标记。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  dout(20) << ": metrics=" << metrics << dendl;
}

// 会话退出时根据登记后是否跨过发送批次选择本地删除或通知聚合端。
void MetricsHandler::remove_session(Session *session) {
  ceph_assert(session != nullptr);

  auto &client = session->info.inst;
  dout(10) << ": session=" << session << ", client=" << client << dendl;

  // 在锁内同时比较批次并修改记录，避免发送线程先取走半清空的快照。
  std::scoped_lock locker(lock);

  auto it = client_metrics_map.find(client);
  // 未登记或已清理的客户端无需重复通知。
  if (it == client_metrics_map.end()) {
    return;
  }

  // if a session got removed before rank 0 saw at least one refresh
  // update from us or if we will send a remove type update as the
  // the first "real" update (with an incoming sequence number), then
  // cut short the update as rank 0 has not witnessed this client session
  // update this rank.
  auto lus = it->second.first;
  // 本地批次未前进时直接移除，判断依据是本地进度而非远端确认。
  if (lus == last_updated_seq) {
    dout(10) << ": metric lus=" << lus << ", last_updated_seq=" << last_updated_seq
             << dendl;
    client_metrics_map.erase(it);
    return;
  }

  // zero out all metrics
  // 跨批次退出先清空各组旧值，保留客户端键用于发送删除通知。
  auto &metrics = it->second.second;
  metrics.cap_hit_metric = { };
  metrics.read_latency_metric = { };
  metrics.write_latency_metric = { };
  metrics.metadata_latency_metric = { };
  metrics.dentry_lease_metric = { };
  metrics.opened_files_metric = { };
  metrics.pinned_icaps_metric = { };
  metrics.opened_inodes_metric = { };
  metrics.read_io_sizes_metric = { };
  metrics.write_io_sizes_metric = { };
  // 下一轮取走删除标记后才从本地表移除。
  metrics.update_type = UPDATE_TYPE_REMOVE;
}

// 保存最近收到的探测序号，不在发送时自行递增。
void MetricsHandler::set_next_seq(version_t seq) {
  dout(20) << ": current sequence number " << next_seq << ", setting next sequence number "
           << seq << dendl;
  next_seq = seq;
}

// 零号秩变更后重建会话相对于新接收方的登记基准。
void MetricsHandler::reset_seq() {
  dout(10) << ": last_updated_seq=" << last_updated_seq << dendl;

  // 收到新探测前暂停本地批次推进。
  set_next_seq(0);
  // 保留待发采样，只把每个客户端的登记批次改为当前值。
  for (auto &[client, metrics_v] : client_metrics_map) {
    dout(10) << ": reset last updated seq for client addr=" << client << dendl;
    metrics_v.first = last_updated_seq;
  }
}

// 以客户端最新的能力命中对覆盖待发快照。
void MetricsHandler::handle_payload(Session *session, const CapInfoPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
	   << ", session=" << session << ", hits=" << payload.cap_hits << ", misses="
	   << payload.cap_misses << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 会话表没有该实例时丢弃载荷，不凭采样新建会话。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 将条目标为刷新，能力组没有额外的有效标志。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.cap_hit_metric.hits = payload.cap_hits;
  metrics.cap_hit_metric.misses = payload.cap_misses;
}

// 接收一组读延迟统计，保留原始时间与均值的区别。
void MetricsHandler::handle_payload(Session *session, const ReadLatencyPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", latency=" << payload.lat
           << ", avg=" << payload.mean << ", sq_sum=" << payload.sq_sum
           << ", count=" << payload.count << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 登记已消失时不再接收该实例的读样本。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 标为刷新后用同一载荷替换时间、均值、平方和及样本数。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.read_latency_metric.lat = payload.lat;
  metrics.read_latency_metric.mean = payload.mean;
  metrics.read_latency_metric.sq_sum = payload.sq_sum;
  metrics.read_latency_metric.count = payload.count;
  // 允许聚合端用本轮读延迟更新对应查询。
  metrics.read_latency_metric.updated = true;
}

// 独立更新写延迟，保留已经收到的其他组数据。
void MetricsHandler::handle_payload(Session *session, const WriteLatencyPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", latency=" << payload.lat
           << ", avg=" << payload.mean << ", sq_sum=" << payload.sq_sum
           << ", count=" << payload.count << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 仅对仍在客户端表中的实例保存写延迟。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 按刷新操作转发写延迟及同批分布数据。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.write_latency_metric.lat = payload.lat;
  metrics.write_latency_metric.mean = payload.mean;
  metrics.write_latency_metric.sq_sum = payload.sq_sum;
  metrics.write_latency_metric.count = payload.count;
  // 即使均值为零，也要表明本轮收到过写样本。
  metrics.write_latency_metric.updated = true;
}

// 保存元数据请求延迟，避免把它混入文件读写耗时。
void MetricsHandler::handle_payload(Session *session, const MetadataLatencyPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", latency=" << payload.lat
           << ", avg=" << payload.mean << ", sq_sum=" << payload.sq_sum
           << ", count=" << payload.count << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 没有登记项时跳过本组元数据样本。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 以同一份载荷更新四个统计字段，避免跨批拼接。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.metadata_latency_metric.lat = payload.lat;
  metrics.metadata_latency_metric.mean = payload.mean;
  metrics.metadata_latency_metric.sq_sum = payload.sq_sum;
  metrics.metadata_latency_metric.count = payload.count;
  // 仅为元数据延迟组置位。
  metrics.metadata_latency_metric.updated = true;
}

// 把客户端目录项租约命中情况加入待发数据。
void MetricsHandler::handle_payload(Session *session, const DentryLeasePayload &payload) {
  dout(20) << ": type=" << payload.get_type()
	   << ", session=" << session << ", hits=" << payload.dlease_hits << ", misses="
	   << payload.dlease_misses << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 租约采样不能替代会话登记。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 同时替换命中与未命中次数，再标记这对值有效。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.dentry_lease_metric.hits = payload.dlease_hits;
  metrics.dentry_lease_metric.misses = payload.dlease_misses;
  metrics.dentry_lease_metric.updated = true;
}

// 保存客户端打开文件数的当前快照。
void MetricsHandler::handle_payload(Session *session, const OpenedFilesPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", opened_files=" << payload.opened_files
           << ", total_inodes=" << payload.total_inodes << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 对于已经移除的实例，不再保存打开文件数。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 打开文件数与本次报告的节点总数一起刷新。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.opened_files_metric.opened_files = payload.opened_files;
  metrics.opened_files_metric.total_inodes = payload.total_inodes;
  metrics.opened_files_metric.updated = true;
}

// 收集客户端固定的节点能力数，供聚合端按会话展示。
void MetricsHandler::handle_payload(Session *session, const PinnedIcapsPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", pinned_icaps=" << payload.pinned_icaps
           << ", total_inodes=" << payload.total_inodes << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 未找到实例时不新建只含能力数的记录。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 同步保存固定数量和节点总量并标记本组有效。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.pinned_icaps_metric.pinned_icaps = payload.pinned_icaps;
  metrics.pinned_icaps_metric.total_inodes = payload.total_inodes;
  metrics.pinned_icaps_metric.updated = true;
}

// 将打开节点数作为独立于打开文件数的一组更新。
void MetricsHandler::handle_payload(Session *session, const OpenedInodesPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", opened_inodes=" << payload.opened_inodes
           << ", total_inodes=" << payload.total_inodes << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 节点统计只接受已经登记的客户端实例。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 保留打开数量与节点总量的区别，随本次刷新一起传输。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.opened_inodes_metric.opened_inodes = payload.opened_inodes;
  metrics.opened_inodes_metric.total_inodes = payload.total_inodes;
  metrics.opened_inodes_metric.updated = true;
}

// 用最近一次读取规模快照替换本轮缓存。
void MetricsHandler::handle_payload(Session *session, const ReadIoSizesPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", total_ops=" << payload.total_ops
           << ", total_size=" << payload.total_size << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 未登记客户端的读取次数和字节数一起丢弃。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 对同一实例覆盖读次数与总字节数，不在接收端重复相加。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.read_io_sizes_metric.total_ops = payload.total_ops;
  metrics.read_io_sizes_metric.total_size = payload.total_size;
  metrics.read_io_sizes_metric.updated = true;
}

// 保存写操作次数和字节总量，供下轮转发。
void MetricsHandler::handle_payload(Session *session, const WriteIoSizesPayload &payload) {
  dout(20) << ": type=" << payload.get_type()
           << ", session=" << session << ", total_ops=" << payload.total_ops
           << ", total_size=" << payload.total_size << dendl;

  auto it = client_metrics_map.find(session->info.inst);
  // 会话表无匹配项时忽略写入规模。
  if (it == client_metrics_map.end()) {
    return;
  }

  auto &metrics = it->second.second;
  // 将写次数和字节数标为同一批有效数据。
  metrics.update_type = UPDATE_TYPE_REFRESH;
  metrics.write_io_sizes_metric.total_ops = payload.total_ops;
  metrics.write_io_sizes_metric.total_size = payload.total_size;
  metrics.write_io_sizes_metric.updated = true;
}

// 分两步将子卷节点号转成路径，再按路径合并各客户端的样本。
void MetricsHandler::handle_payload(Session* session,  const SubvolumeMetricsPayload& payload, std::unique_lock<ceph::mutex>& lk) {
  dout(20) << ": type=" << payload.get_type() << ", session=" << session
      << " , subv_metrics count=" << payload.subvolume_metrics.size() << dendl;

  // 此入口需要调用者持锁，下面会暂时让出这把锁。
  ceph_assert(lk.owns_lock()); // caller must hold the lock

  std::vector<std::string> resolved_paths;
  resolved_paths.reserve(payload.subvolume_metrics.size());

  {
    // Scoped unlock: resolve paths without holding the metrics lock
    // to avoid contention with mds_lock inside get_path().
    // 查询路径会取得秩锁，先放开指标锁以避开配额广播的反向取锁顺序。
    UnlockGuard unlock_guard{lk};
    // 逐个查找缓存中的节点，未命中时保留空路径占位。
    for (const auto& metric : payload.subvolume_metrics) {
      std::string path = mds->get_path(metric.subvolume_id);
      if (path.empty()) {
        dout(10) << " path not found for " << metric.subvolume_id << dendl;
      }
      // 路径与原始样本下标保持一致，避免错配后续子卷。
      resolved_paths.emplace_back(std::move(path));
    }
  } // lock re-acquired here

  // 重取锁后给整批样本使用同一个本机单调时钟毫秒值。
  const auto now_ms = static_cast<int64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch()).count());

  // 按原下标取回对应载荷，空路径不进入聚合表。
  for (size_t i = 0; i < resolved_paths.size(); ++i) {
    const auto& path = resolved_paths[i];
    if (path.empty()) continue;

    // 相同路径的多条采样都保留到本轮发送时再加权。
    auto& vec = subvolume_metrics_map[path];

    dout(20) << " accumulating subv_metric " << payload.subvolume_metrics[i] << dendl;
    vec.emplace_back(payload.subvolume_metrics[i]);
    // 记录本秩接收时间，聚合端据此选取配额快照，窗口过期另按入窗时间判断。
    vec.back().time_stamp = now_ms;
  }
}

// 未识别的载荷只记录日志，不中断同一批中的其他更新。
void MetricsHandler::handle_payload(Session *session, const UnknownPayload &payload) {
  dout(5) << ": type=Unknown, session=" << session << ", ignoring unknown payload" << dendl;
}

// 按秩状态和连接会话筛选客户端消息，再逐项分发。
void MetricsHandler::handle_client_metrics(const cref_t<MClientMetrics> &m) {
  // 恢复期间直接丢弃本批采样，不安排恢复后重试。
  if (!mds->is_active_lockless()) {
    dout(20) << ": dropping metrics message during recovery" << dendl;
    return;
  }

  // 普通载荷与会话增删共享指标锁，子卷分支可暂时释放它。
  std::unique_lock locker(lock);

  // 从消息连接借用会话，未找到时无法确定客户端实例键。
  Session *session = mds->get_session(m);
  dout(20) << ": session=" << session << dendl;

  if (session == nullptr) {
    dout(10) << ": ignoring session less message" << dendl;
    return;
  }

  // 同一消息允许混合多种指标，各组分别决定是否更新。
  for (auto &metric : m->updates) {
    // Special handling for SubvolumeMetricsPayload to avoid lock contention
    // 子卷解析需要跨锁查询，因此显式传入外层守卫。
    if (auto* subv_payload = std::get_if<SubvolumeMetricsPayload>(&metric.payload)) {
      // this handles the subvolume metrics payload without acquiring the mds lock
      // should not call the visitor pattern here
      handle_payload(session, *subv_payload, locker);
    } else {
      // 普通载荷按变体中的具体类型选取重载。
      std::visit(HandlePayloadVisitor(this, session), metric.payload);
    }
  }
}

// 先记下探测序号，等周期更新时再随数据回送。
void MetricsHandler::handle_mds_ping(const cref_t<MMDSPing> &m) {
  // 与构造消息头的线程串行更新序号。
  std::scoped_lock locker(lock);
  set_next_seq(m->seq);
}

// 根据活动秩集合决定是否继续使用原聚合端的地址和探测状态。
void MetricsHandler::notify_mdsmap(const MDSMap &mdsmap) {
  dout(10) << dendl;

  std::set<mds_rank_t> active_set;

  // 将地址变更和本地批次重置放在同一个临界区。
  std::scoped_lock locker(lock);

  // reset sequence number when rank0 is unavailable or a new
  // rank0 mds is chosen -- new rank0 will assign a starting
  // sequence number when it is ready to process metric updates.
  // this also allows to cut-short metric remove operations to
  // be satisfied locally in many cases.

  // update new rank0 address
  mdsmap.get_active_mds_set(active_set);
  // 零号秩已退出活动集合，清除目的地址并等待下一次映射通知。
  if (!active_set.count((mds_rank_t)0)) {
    dout(10) << ": rank0 is unavailable" << dendl;
    addr_rank0 = boost::none;
    // 旧探测号不能用来判定新聚合端是否见过本机会话。
    reset_seq();
    return;
  }

  dout(10) << ": rank0 is mds." << mdsmap.get_mds_info((mds_rank_t)0).name << dendl;

  auto new_rank0_addr = mdsmap.get_addrs((mds_rank_t)0);
  // 仅当地址变化时重置，其他秩的成员变动不打断本轮探测。
  if (addr_rank0 != new_rank0_addr) {
    dout(10) << ": rank0 addr is now " << new_rank0_addr << dendl;
    addr_rank0 = new_rank0_addr;
    reset_seq();
  }
}

// 在锁内取走客户端快照，分段释放指标锁以查询缓存并发送消息。
void MetricsHandler::update_rank0(std::unique_lock<ceph::mutex>& locker) {
  dout(20) << dendl;

  // 即使尚无聚合端地址也刷新本秩负载。
  sample_cpu_usage();
  sample_open_requests();

  // 无目的地址时保留待发客户端和子卷数据。
  if (!addr_rank0) {
    dout(20) << ": not yet notified with rank0 address, ignoring" << dendl;
    return;
  }

  metrics_message_t metrics_message;
  auto &update_client_metrics_map = metrics_message.client_metrics_map;

  // 将当时的探测号、发送秩和负载复制到消息中。
  metrics_message.seq = next_seq;
  metrics_message.rank = mds->get_nodeid();
  metrics_message.rank_metrics = rank_telemetry.metrics;

  // 逐项复制后原地调整本地表，删除时使用返回的下一个迭代器。
  for (auto p = client_metrics_map.begin(); p != client_metrics_map.end();) {
    // copy metrics and update local metrics map as required
    auto &metrics = p->second.second;
    update_client_metrics_map.emplace(p->first, metrics);
    // 刷新项只清空采样，保留登记批次及客户端键。
    if (metrics.update_type == UPDATE_TYPE_REFRESH) {
      metrics = {};
      ++p;
    } else {
      // 删除项已进入消息，不再保留本地副本等待确认。
      p = client_metrics_map.erase(p);
    }
  }

  // Resolve used_bytes for all subvolumes without holding the metrics lock
  // (same unlock pattern used for path resolution in handle_payload).
  // Step 1 (locked): collect unique subvolume ids
  std::vector<inodeno_t> subvol_ids;
  subvol_ids.reserve(subvolume_metrics_map.size());
  // 每个非空路径取首条样本的节点号，跨解锁区间只传值。
  for (const auto &[path, aggregated_metrics] : subvolume_metrics_map) {
    if (!aggregated_metrics.empty()) {
      subvol_ids.push_back(aggregated_metrics.front().subvolume_id);
    }
  }

  // Step 2 (unlocked): fetch rbytes under mds_lock via helper
  std::unordered_map<inodeno_t, uint64_t> subvol_used_bytes;
  {
    // 释放指标锁再查递归用量，允许持有秩锁的广播路径更新配额表。
    UnlockGuard unlock_guard{locker};
    for (inodeno_t subvol_id : subvol_ids) {
      // 多个路径指向同一节点时，本批只读一次投影用量。
      if (subvol_used_bytes.count(subvol_id) == 0) {
        // 缓存未命中也记为零，后续查表仍会把它视为已有结果。
        uint64_t rbytes = mds->get_inode_rbytes(subvol_id);
        subvol_used_bytes[subvol_id] = rbytes;
        dout(20) << "resolved used_bytes for subvol " << subvol_id << " = " << rbytes << dendl;
      }
    }
  } // lock re-acquired here

  // Step 3 (locked): aggregate and clear subvolume metrics
  metrics_message.subvolume_metrics.reserve(subvolume_metrics_map.size() * 100);
  // 重取锁后按当前路径表汇总，期间新增的路径可能没有用量快照。
  for (auto &[path, aggregated_metrics] : subvolume_metrics_map) {
    metrics_message.subvolume_metrics.emplace_back();
    aggregate_subvolume_metrics(path, aggregated_metrics, subvol_used_bytes,
                                metrics_message.subvolume_metrics.back());
  }
  // 本轮样本已转入消息，发送失败也不会在这里恢复。
  subvolume_metrics_map.clear();

  // Evict stale subvolume quota entries
  // 窗口为零时不按空闲时间淘汰配额信息。
  if (subv_window_sec > 0) {
    auto now = std::chrono::steady_clock::now();
    auto threshold = std::chrono::seconds(subv_window_sec) * 2;
    // 检查每个节点自最近广播或聚合命中以来的空闲秒数。
    for (auto it = subvolume_quota.begin(); it != subvolume_quota.end(); ) {
      auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - it->second.last_activity);
      // 严格超过两倍窗口才删除，恰好达到阈值仍保留。
      if (elapsed > threshold) {
        dout(15) << "evicting stale subvolume quota entry " << it->first
                 << " (inactive for " << elapsed.count() << "s)" << dendl;
        it = subvolume_quota.erase(it);
      } else {
        ++it;
      }
    }
  }

  // only start incrementing when its kicked via set_next_seq()
  // 根据此时的探测号推进本地批次，尚未收到探测也会继续发送消息。
  if (next_seq != 0) {
    ++last_updated_seq;
  }

  dout(20) << ": sending " << metrics_message.subvolume_metrics.size() << " subv_metrics to aggregator"
	   << dendl;

  // Step 4 (unlocked): send message without holding the metrics lock
  // to avoid deadlock with mds_lock (see comment on lock member)
  {
    // 发送前释放指标锁，地址仍从共享成员读取，并未随消息头一起快照。
    UnlockGuard unlock_guard{locker};
    // 将消息交给通信层，此处不检查发送返回值，也不等待聚合端确认。
    mds->send_message_mds(make_message<MMDSMetrics>(std::move(metrics_message)), *addr_rank0);
  } // lock re-acquired here
}

// 按路径合并本轮样本，操作数和字节数求和，延迟按操作数加权。
void MetricsHandler::aggregate_subvolume_metrics(const std::string& subvolume_path,
                                 const std::vector<AggregatedIOMetrics>& metrics_list,
                                 const std::unordered_map<inodeno_t, uint64_t>& subvol_used_bytes,
                                 SubvolumeMetric &res) {
  dout(20) << ": aggregating " << metrics_list.size() << " subv_metrics" << dendl;
  res.subvolume_path = subvolume_path;

  // 读写分别累计微秒总量，不能直接平均各客户端的平均值。
  uint64_t weighted_read_latency_sum = 0;
  uint64_t weighted_write_latency_sum = 0;

  // 清空输出字段，使没有样本或缺少配额时有明确的零值。
  res.read_ops = 0;
  res.write_ops = 0;
  res.read_size = 0;
  res.write_size = 0;
  res.avg_read_latency = 0;
  res.avg_write_latency = 0;
  res.time_stamp = 0;
  res.quota_bytes = 0;
  res.used_bytes = 0;

  // 每条样本贡献自身的操作数和字节数。
  for (const auto& m : metrics_list) {
    res.read_ops += m.read_count;
    res.write_ops += m.write_count;
    res.read_size += m.read_bytes;
    res.write_size += m.write_bytes;
    // we want to have more metrics in the sliding window (on the aggregator),
    // so we set the latest timestamp of all received metrics
    // 以该路径最新的接收时间代表整批样本。
    res.time_stamp = std::max(res.time_stamp, m.time_stamp);

    // 有读操作时才把平均读延迟还原为加权总量。
    if (m.read_count > 0) {
      weighted_read_latency_sum += m.read_latency_us * m.read_count;
    }

    // 写入采用自己的次数权重，避免读写比例影响结果。
    if (m.write_count > 0) {
      weighted_write_latency_sum += m.write_latency_us * m.write_count;
    }
  }

  // Lookup quota and used_bytes after aggregating I/O metrics
  // 只有非空样本组才能从首项取得配额查询键。
  if (!metrics_list.empty()) {
    inodeno_t subvolume_id = metrics_list.front().subvolume_id;

    // Get quota_bytes from cache and update last activity time
    auto it = subvolume_quota.find(subvolume_id);
    // 命中配额缓存时延长其保留时间。
    if (it != subvolume_quota.end()) {
      res.quota_bytes = it->second.quota_bytes;
      it->second.last_activity = std::chrono::steady_clock::now();
    }

    // Always prefer the freshly fetched rbytes for used_bytes.
    // The cache can become stale when quota is disabled (set to 0/unlimited)
    // because broadcast_quota_to_client() stops updating it.
    auto used_it = subvol_used_bytes.find(subvolume_id);
    // 即使刚查到的用量为零，也优先采用本轮结果。
    if (used_it != subvol_used_bytes.end()) {
      res.used_bytes = used_it->second;
    // 本轮没有该节点的查询结果时才回退到广播缓存。
    } else if (it != subvolume_quota.end()) {
      res.used_bytes = it->second.used_bytes;
    }
  }

  // normalize latencies
  // 按各自操作数整除得到平均微秒数，无操作的方向返回零。
  res.avg_read_latency = (res.read_ops > 0)
                         ? (weighted_read_latency_sum / res.read_ops)
                         : 0;
  res.avg_write_latency = (res.write_ops > 0)
                          ? (weighted_write_latency_sum / res.write_ops)
                          : 0;
}

// 将缓存层广播的配额和用量保存为子卷采样的补充信息。
void MetricsHandler::maybe_update_subvolume_quota(inodeno_t subvol_id, uint64_t quota_bytes, uint64_t used_bytes, bool force_zero) {
  // 与周期汇总和空闲淘汰串行修改同一份配额缓存。
  std::lock_guard l(lock);
  
  auto it = subvolume_quota.find(subvol_id);
  // 允许配额广播先于首条子卷样本到达。
  if (it == subvolume_quota.end()) {
    // If the subvolume was not registered yet, insert it now so we don't lose
    // the first quota update (e.g., when broadcast happens before caps/metadata).
    it = subvolume_quota.emplace(subvol_id, SubvolumeQuotaInfo{}).first;
    dout(20) << __func__ << " inserted subvolume_quota for " << subvol_id << dendl;
  }

  // Only update quota_bytes if this inode has quota enabled (avoid overwriting
  // a good value from a quota-enabled child with 0 from the subvolume root).
  // Exception: force_zero=true means quota was explicitly removed (set to unlimited).
  // 普通零值不覆盖已知上限，明确移除配额时才接受零值。
  if (quota_bytes > 0 || force_zero) {
    it->second.quota_bytes = quota_bytes;
  }
  // 无论上限是否改变，都刷新备用用量和最近活动时间。
  it->second.used_bytes = used_bytes;
  it->second.last_activity = std::chrono::steady_clock::now();

  dout(20) << __func__ << " subvol " << subvol_id
           << " quota=" << it->second.quota_bytes
           << " used=" << it->second.used_bytes
           << " (input: quota=" << quota_bytes << ", used=" << used_bytes << ")" << dendl;
}

// 用累计进程时间和单调时钟差计算本轮处理器占用率。
void MetricsHandler::sample_cpu_usage() {
  uint64_t current_ticks = 0;
  std::string err;

  // 时钟频率无效时本地和待发值都按零处理。
  if (clk_tck <= 0) {
    rank_telemetry.metrics.cpu_usage_percent = 0;
    if (rank_perf_counters) {
      rank_perf_counters->set(l_mds_rank_perf_cpu_usage, 0);
    }
    return;
  }

  // 读取失败仅清零本轮结果，不覆盖上一次成功采样的基准。
  if (!ceph::read_process_cpu_ticks(&current_ticks, &err)) {
    rank_telemetry.metrics.cpu_usage_percent = 0;
    if (rank_perf_counters) {
      rank_perf_counters->set(l_mds_rank_perf_cpu_usage, 0);
    }
    dout(5) << err << dendl;
    return;
  }

  auto now = std::chrono::steady_clock::now();
  // 首次成功读取缺少可比较的起点，先保存基准并报告零。
  if (!rank_telemetry.cpu_sample_initialized) {
    rank_telemetry.last_cpu_total_ticks = current_ticks;
    rank_telemetry.last_cpu_sample_time = now;
    rank_telemetry.cpu_sample_initialized = true;
    rank_telemetry.metrics.cpu_usage_percent = 0;
    if (rank_perf_counters) {
      rank_perf_counters->set(l_mds_rank_perf_cpu_usage, 0);
    }
    return;
  }

  // 累计值回退时重建基准，防止无符号差值回绕。
  if (current_ticks < rank_telemetry.last_cpu_total_ticks) {
    rank_telemetry.last_cpu_total_ticks = current_ticks;
    rank_telemetry.last_cpu_sample_time = now;
    rank_telemetry.metrics.cpu_usage_percent = 0;
    if (rank_perf_counters) {
      rank_perf_counters->set(l_mds_rank_perf_cpu_usage, 0);
    }
    return;
  }

  // 按实际经过的秒数计算，避免把配置的休眠间隔当成完整周期。
  double elapsed = std::chrono::duration<double>(now - rank_telemetry.last_cpu_sample_time).count();
  // 时间没有前进时跳过除法，保留上次基准。
  if (elapsed <= 0.0) {
    rank_telemetry.metrics.cpu_usage_percent = 0;
    if (rank_perf_counters) {
      rank_perf_counters->set(l_mds_rank_perf_cpu_usage, 0);
    }
    return;
  }

  // 先计算增量再保存本次采样点，供下轮比较。
  uint64_t delta_ticks = current_ticks - rank_telemetry.last_cpu_total_ticks;
  rank_telemetry.last_cpu_total_ticks = current_ticks;
  rank_telemetry.last_cpu_sample_time = now;

  // 将时钟滴答换成处理器秒数，除以经过时间得到平均使用的核心数。
  double cpu_seconds = static_cast<double>(delta_ticks) / static_cast<double>(clk_tck);
  double cores_used = cpu_seconds / elapsed;
  double usage_percent = cores_used * 100.0;
  // 只限制下界，多核并行时允许超过百分之一百。
  if (usage_percent < 0.0) {
    usage_percent = 0.0;
  }

  // 四舍五入后的整数同时用于本地计数和消息快照。
  uint64_t stored = static_cast<uint64_t>(std::llround(usage_percent));
  if (rank_perf_counters) {
    rank_perf_counters->set(l_mds_rank_perf_cpu_usage, stored);
  }
  rank_telemetry.metrics.cpu_usage_percent = stored;
}

// 将操作跟踪器的瞬时在途数写入本秩采样。
void MetricsHandler::sample_open_requests() {
  uint64_t open = 0;
  // 关闭跟踪时保留零值，不能据此断定本秩没有请求。
  if (mds->op_tracker.is_tracking()) {
    open = mds->op_tracker.get_num_ops_in_flight();
  }
  rank_telemetry.metrics.open_requests = open;
  // 本地计数器存在时同步更新，零号秩由聚合端登记。
  if (rank_perf_counters) {
    rank_perf_counters->set(l_mds_rank_perf_open_requests, open);
  }
}