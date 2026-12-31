// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef DAEMON_SERVER_H_
#define DAEMON_SERVER_H_

#include "PyModuleRegistry.h"

#include <map>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/ceph_mutex.h"
#include "common/LogClient.h"
#include "common/Timer.h"
#include "common/TrackedOp.h" // for class OpTracker
#include "include/utime.h"

#include "ServiceMap.h"
#include "MetricCollector.h"
#include "OSDPerfMetricCollector.h"
#include "MDSPerfMetricCollector.h"

#include <boost/scoped_ptr.hpp>

class DaemonStateIndex;
class Messenger;
class MMgrReport;
class MMgrOpen;
class MMgrUpdate;
class MMgrClose;
class MMonMgrReport;
class MCommand;
class MMgrCommand;
class MgrSession;
struct MonCommand;
class MonClient;
class CommandContext;
struct OSDPerfMetricQuery;
struct MDSPerfMetricQuery;
class StatsAutotuner;


// 保存一批 OSD 同时离线时的 PG 可用性判断及原因。
struct offline_pg_report {
  // 停机检查接收去重集合，升级检查还需保留候选向量的优先顺序。
  using ContainerType = std::variant<std::vector<int>, std::set<int>>;
  // 记录本次实际模拟的编号，便于区分原请求与扩展后的批次。
  ContainerType osds;
  // 分别记录受影响但可用、不可用和状态未知的 PG。
  std::set<pg_t> ok, not_ok, unknown;
  // 可继续服务的 PG 还要区分首次降级与加重已有降级。
  std::set<pg_t> ok_become_degraded, ok_become_more_degraded;             // ok
  // 危险原因可重叠，包括池缺失、已不活跃和剩余成员不足。
  std::set<pg_t> bad_no_pool, bad_already_inactive, bad_become_inactive;  // not ok

  // 不允许存在危险或未知 PG，但允许停机后冗余降低。
  bool ok_to_stop() const {
    return not_ok.empty() && unknown.empty();
  }

  // 将本次候选和判断结果一起返回，非空原因集合再列出具体 PG。
  void dump(Formatter *f) const {
    f->dump_bool("ok_to_stop", ok_to_stop());
    f->open_array_section("osds");
    std::visit([&f](auto&& container) {
      for (const auto& o : container) {
        f->dump_int("osd", o);
      }
    }, osds);
    f->close_section();
    f->dump_unsigned("num_ok_pgs", ok.size());
    f->dump_unsigned("num_not_ok_pgs", not_ok.size());

    // ambiguous
    if (!unknown.empty()) {
      f->open_array_section("unknown_pgs");
      for (auto pg : unknown) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }

    // bad news
    if (!bad_no_pool.empty()) {
      f->open_array_section("bad_no_pool_pgs");
      for (auto pg : bad_no_pool) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!bad_already_inactive.empty()) {
      f->open_array_section("bad_already_inactive");
      for (auto pg : bad_already_inactive) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!bad_become_inactive.empty()) {
      f->open_array_section("bad_become_inactive");
      for (auto pg : bad_become_inactive) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }

    // informative
    if (!ok_become_degraded.empty()) {
      f->open_array_section("ok_become_degraded");
      for (auto pg : ok_become_degraded) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!ok_become_more_degraded.empty()) {
      f->open_array_section("ok_become_more_degraded");
      for (auto pg : ok_become_more_degraded) {
	f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
  }
};

// 升级检查将版本分类与通过停机验证的建议批次分开记录。
struct upgrade_osd_report {
  // 保留整个 CRUSH 范围内按负载排列的原始 OSD 编号。
  std::vector<int> osds;
  // ok_upgrade 初存版本不符的候选，另两组记录已匹配和缺失版本的实例。
  std::vector<int> ok_upgrade, ok_upgraded, bad_no_version;

  // 缺版本时会跳过停机检查，即使候选非空也不能据此建议升级。
  bool ok_to_upgrade() const {
    return !ok_upgrade.empty() && bad_no_version.empty();
  }

  // 全部匹配目标也是成功结果，此时没有需要执行的批次。
  bool all_osds_upgraded() const {
    return ((osds.size() == ok_upgraded.size()) &&
            ok_upgrade.empty() && bad_no_version.empty());
  }

  // 为命令回复输出原始范围和各类版本判断。
  void dump(Formatter *f) const;
};

/**
 * Server used in ceph-mgr to communicate with Ceph daemons like
 * MDSs and OSDs.
 */
// 活跃 Mgr 的服务端负责接收统计、路由命令并按集群图推进调节。
class DaemonServer : public Dispatcher, public md_config_obs_t
{
protected:
  // 普通客户端共享的在途字节限额。
  boost::scoped_ptr<Throttle> client_byte_throttler;
  // 独立限制客户端在途消息数，覆盖小消息积压。
  boost::scoped_ptr<Throttle> client_msg_throttler;
  // OSD 统计流量使用独立的字节预算。
  boost::scoped_ptr<Throttle> osd_byte_throttler;
  // OSD 连接共享的在途消息数上限。
  boost::scoped_ptr<Throttle> osd_msg_throttler;
  // MDS 报告占用的接收字节额度。
  boost::scoped_ptr<Throttle> mds_byte_throttler;
  // MDS 侧按消息条数计算的额度。
  boost::scoped_ptr<Throttle> mds_msg_throttler;
  // MON 对端使用的独立字节限额。
  boost::scoped_ptr<Throttle> mon_byte_throttler;
  // MON 对端的消息条数限额与字节限制同时生效。
  boost::scoped_ptr<Throttle> mon_msg_throttler;

  // 本对象在初始化时创建的监听端点，关闭并等待退出后释放。
  Messenger *msgr;
  // 借用上层客户端进行认证、提交 MON 命令和发送集群报告。
  MonClient *monc;
  // Mgr 的完成队列负责延后广播配置，模块命令另用对应模块的队列。
  Finisher  &finisher;
  // 共享实例和设备索引，取得实例引用后还需按字段要求加实例锁。
  DaemonStateIndex &daemon_state;
  // 保存集群图和待应用的 PG 增量，访问图时遵守其回调锁范围。
  ClusterState &cluster_state;
  // 借用模块注册表查询命令、投递执行并收集健康和进度信息。
  PyModuleRegistry &py_modules;
  // 前者记录集群事件，后者记录命令访问及拒绝原因。
  LogChannelRef clog, audit_clog;

  // Connections for daemons, and clients with service names set
  // (i.e. those MgrClients that are allowed to send MMgrReports)
  // 打开路径实际只登记非客户端且服务名为空的连接，重置时移除。
  std::set<ConnectionRef> daemon_connections;

  /// connections for osds
  // 按 OSD 编号保存所有已接受连接，最后一条移除后可能留下空集合。
  std::unordered_map<int, std::set<ConnectionRef>> osd_cons;

  // 待发送的服务图，版本零表示尚未从 MON 订阅结果建立基线。
  ServiceMap pending_service_map;  // uncommitted

  // 记录最近修改所属的版本，编码后只递增待发版本，不能用此字段判断 MON 是否已确认。
  epoch_t pending_service_map_dirty = 0;

  // 串行保护连接索引、待发图、首报集合和定时事件，实例数据另有锁。
  ceph::mutex lock = ceph::make_mutex("DaemonServer");

  // 将命令参数转换为权限匹配用的字符串，前缀另传。
  static void _generate_command_map(cmdmap_t& cmdmap,
                                    std::map<std::string,std::string> &param_str_map);
  // 返回内置描述表首个匹配项的借用指针，未命中时返回空。
  static const MonCommand *_get_mgrcommand(const std::string &cmd_prefix,
                                           const std::vector<MonCommand> &commands);
  // 用会话身份、来源和命令声明检查服务级或模块级权限。
  bool _allowed_command(
    MgrSession *s, const std::string &service, const std::string &module,
    const std::string &prefix, const cmdmap_t& cmdmap,
    const std::map<std::string,std::string>& param_str_map,
    const MonCommand *this_cmd);

  class DaemonServerHook *asok_hook;

private:
  // 同一离线模拟器接受有序候选向量和去重编号集合。
  using ContainerType = std::variant<std::vector<int>, std::set<int>>;
  // 允许 MON 完成上下文参与原命令的回包流程。
  friend class ReplyOnFinish;
  // 声明通用命令的回包接口，本文件实际发送由命令上下文承担。
  bool _reply(MCommand* m,
	      int ret, const std::string& s, const bufferlist& payload);

  // 在报告编码前剔除超时服务并更新脏版本。
  void _prune_pending_service_map();

  // 按指定两张图模拟同时停机，每次覆盖先前报告。
  void _check_offlines_pgs(
    const ContainerType& osds,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    offline_pg_report *report);
  // 不删减指定成员，尝试沿拓扑扩展至数量上限。
  void _maximize_ok_to_stop_set(
    const std::set<int>& orig_osds,
    unsigned max,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    offline_pg_report *report);
  // 排除已升级实例后尝试缩减和补选，同时返回版本与离线影响。
  void _maximize_ok_to_upgrade_set(
    const std::vector<int>& orig_osds,
    unsigned max,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    std::string_view ceph_version_new,
    upgrade_osd_report *osd_report,
    offline_pg_report *pg_report,
    std::ostream *ss);
  // 按带类型的进程名读取指定元数据字段，无有效值时返回空。
  std::optional<std::string> get_osd_metadata(
    const std::string& name,
    const std::string& osd_id);
  // 将本轮建议批次与完整版本分类写入输出报告。
  void _update_upgraded_osds(
    const std::vector<int>& orig_osds,
    const std::vector<int>& to_upgrade,
    const std::vector<int>& upgraded,
    const std::vector<int>& version_unknown,
    upgrade_osd_report *osd_report);
  // 检查给定 CRUSH 类型是否支持升级范围展开。
  bool _valid_bucket_type_for_upgrade_check(
    std::string_view bucket_type_str);
  // 将桶内编号按 PG 负载追加到输出向量，可选接收错误说明。
  int _populate_crush_bucket_osds(
    const int item_id,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    std::vector<int>& crush_bucket_osds,
    std::ostream *ss);

  // 服务启动时刻，用于计算等待首轮 PG 统计的超时。
  utime_t started_at;
  // 在线 OSD 首报收齐或等待超时就放行报告，置位不保证每个 PG 都有有效统计。
  std::atomic<bool> pgmap_ready;
  // 启动期已收到统计的来源编号集合，在服务端锁下去重。
  std::set<int32_t> reported_osds;
  // 新来源覆盖最后一个在线缺口时立即发起报告。
  void maybe_ready(int32_t osd_id);

  // 回调在服务端锁下运行的定时器。
  SafeTimer timer;
  // 最近安排的事件句柄，用于重新排期时尝试取消旧事件。
  Context *tick_event;
  // 定期上报并推进池调整，在本轮末尾续排。
  void tick();
  // 根据本机分发队列积压调整下发给对端的统计周期，tick 仍按 mgr_tick_period 调度。
  void maybe_adjust_stats_period();
  // 调用者已持锁，以秒为单位替换下一次执行时间。
  void schedule_tick_locked(double delay_sec);
  // 仅首次置位者执行关闭，置位只表示已开始收尾。
  std::atomic<bool> shutting_down = false;

  // 将 OSD 收集器的查询变动转交服务端安排异步广播。
  class OSDPerfMetricCollectorListener : public MetricListener {
  public:
    // 绑定拥有该监听器的服务端。
    OSDPerfMetricCollectorListener(DaemonServer *server)
      : server(server) {
    }
    // 查询策略可能变化时请求刷新 OSD 连接。
    void handle_query_updated() override {
      server->handle_osd_perf_metric_query_updated();
    }
  private:
    // 仅借用外层对象，监听器不负责销毁服务端。
    DaemonServer *server;
  };
  // 在收集器之前构造，供收集器持续引用。
  OSDPerfMetricCollectorListener osd_perf_metric_collector_listener;
  // 按查询编号累积 OSD 指标并维护下发的查询集合。
  OSDPerfMetricCollector osd_perf_metric_collector;
  // 在完成队列中仅向已登记的 OSD 连接重发策略。
  void handle_osd_perf_metric_query_updated();

  // 将 MDS 查询通知与 OSD 的广播范围分开。
  class MDSPerfMetricCollectorListener : public MetricListener {
  public:
    // 保存回调目标，供查询更新时使用。
    MDSPerfMetricCollectorListener(DaemonServer *server)
      : server(server) {
    }
    // 由收集器通知重新发送当前 MDS 查询。
    void handle_query_updated() override {
      server->handle_mds_perf_metric_query_updated();
    }
  private:
    // 指向拥有本监听器的服务端，生命周期由外层管理。
    DaemonServer *server;
  };
  // 先构造监听器以便后续 MDS 收集器引用。
  MDSPerfMetricCollectorListener mds_perf_metric_collector_listener;
  // 管理 MDS 查询计数、报告延迟的 MDS rank 和更新时间。
  MDSPerfMetricCollector mds_perf_metric_collector;
  // 将 MDS 配置重发任务交给完成队列。
  void handle_mds_perf_metric_query_updated();

  // 将通用消息内的 OSD 载荷交给对应收集器。
  void handle_metric_payload(const OSDMetricPayload &payload) {
    osd_perf_metric_collector.process_reports(payload);
  }

  // MDS 载荷只更新 MDS 查询的统计。
  void handle_metric_payload(const MDSMetricPayload &payload) {
    mds_perf_metric_collector.process_reports(payload);
  }

  // 未知载荷会触发进程中止，不能视为可忽略扩展。
  void handle_metric_payload(const UnknownMetricPayload &payload) {
    ceph_abort();
  }

  // 通过载荷的实际类型选择指标处理重载。
  struct HandlePayloadVisitor : public boost::static_visitor<void> {
    // 借用当前报告处理者以访问其收集器。
    DaemonServer *server;

    // 访问器只在本次消息的同步分派中使用。
    HandlePayloadVisitor(DaemonServer *server)
      : server(server) {
    }

    // 保留具体载荷类型，避免重复判断消息标签。
    template <typename MetricPayload>
    inline void operator()(const MetricPayload &payload) const {
      server->handle_metric_payload(payload);
    }
  };

  // 把任务快照的内容变化记入待发布服务图。
  void update_task_status(DaemonKey key,
			  const std::map<std::string,std::string>& task_status);
private:
  // -- op tracking --
  OpTracker op_tracker;
  // 保存统计周期的外部基准、最近自动写入值和检查时刻。
  std::unique_ptr<StatsAutotuner> stats_autotuner;
public:
  // 以 MON 分配的编号监听公网地址，选址或绑定错误返回负值。
  int init(uint64_t gid, entity_addrvec_t client_addrs);

  // 供上层信标使用，须在监听端点建立后读取。
  entity_addrvec_t get_myaddrs() const;

  // 接入上层共享状态并登记配置观察者，网络服务由初始化入口启动。
  DaemonServer(MonClient *monc_,
               Finisher &finisher_,
        DaemonStateIndex &daemon_state_,
        ClusterState &cluster_state_,
        PyModuleRegistry &py_modules_,
        LogChannelRef cl,
        LogChannelRef auditcl);
  // 停止定时事件和收发，解除认证及配置回调。
  void shutdown();
  // 析构复用可重复调用的关闭入口。
  ~DaemonServer() override;

  // 按消息类型分派，各处理器自行选择锁范围。
  Dispatcher::dispatch_result_t ms_dispatch2(const ceph::ref_t<Message>& m) override;
  // 建立连接私有会话，权限载荷损坏或规则非法时拒绝认证。
  bool ms_handle_fast_authentication(Connection *con) override;
  // 认证后按 OSD 实体编号登记命令路由。
  void ms_handle_accept(Connection *con) override;
  // 删除本连接的路由和配置订阅，保留其他并存连接。
  bool ms_handle_reset(Connection *con) override;
  // 远端重置通知在此没有额外清理动作。
  void ms_handle_remote_reset(Connection *con) override {}
  // 拒绝连接事件交由后续处理者决定。
  bool ms_handle_refused(Connection *con) override;

  // 异步补查受支持的原生进程元数据，地址用作 MDS 缺省值。
  void fetch_missing_metadata(const DaemonKey& key, const entity_addr_t& addr);
  // 先发初始策略，未登记且未声明服务身份时断开连接，等待对端重开。
  bool handle_open(const ceph::ref_t<MMgrOpen>& m);
  // 仅用明确携带的更新刷新已有实例的元数据。
  bool handle_update(const ceph::ref_t<MMgrUpdate>& m);
  // 按键移除已有实例并回送原消息，确认不依赖服务图在 MON 生效。
  bool handle_close(const ceph::ref_t<MMgrClose>& m);
  // 接收周期统计和服务心跳，并分发指标载荷。
  bool handle_report(const ceph::ref_t<MMgrReport>& m);
  // 保留通用命令的事务和兼容协议语义。
  bool handle_command(const ceph::ref_t<MCommand>& m);
  // 以专用消息类型进入相同的命令执行路径。
  bool handle_command(const ceph::ref_t<MMgrCommand>& m);
  // 调用方持服务端锁，接手请求后可同步回复或移交完成回调。
  bool _handle_command(std::shared_ptr<CommandContext>& cmdctx);
  // 持服务端锁调用，首报收齐或超时后合并本地统计并交给 MonClient。
  void send_report();
  // 在上层安装订阅的服务图后同步待发版本和实例名单。
  void got_service_map();
  // 上层更新管理器图后补查新成员并剔除离开的实例。
  void got_mgr_map();
  // tick 即使尚未发出首报也会据当前图计算 PG 数和放置数，异步请求 MON 修改。
  void adjust_pgs();

  // 持锁按对端类型组合上报策略与指标查询。
  void _send_configure(ConnectionRef c);

  // 注册带可选限制的 OSD 查询，返回本次订阅编号。
  MetricQueryID add_osd_perf_query(
      const OSDPerfMetricQuery &query,
      const std::optional<OSDPerfMetricLimit> &limit);
  // 按编号取消 OSD 订阅，未知编号返回未找到。
  int remove_osd_perf_query(MetricQueryID query_id);
  // 读出并清空指定 OSD 查询的累积计数。
  int get_osd_perf_counters(OSDPerfCollector *collector);

  // MDS 订阅使用自己的编号空间和限制类型。
  MetricQueryID add_mds_perf_query(const MDSPerfMetricQuery &query,
                                   const std::optional<MDSPerfMetricLimit> &limit);
  // 移除该编号对应的 MDS 查询和缓存计数。
  int remove_mds_perf_query(MetricQueryID query_id);
  // 保留已有订阅编号，重新通知下发查询。
  void reregister_mds_perf_queries();
  // 取走计数并在成功时附带报告延迟的 MDS rank 和更新时间。
  int get_mds_perf_counters(MDSPerfCollector *collector);

  // 声明需要接收变更通知的两个统计配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 识别周期基准变化并异步刷新已登记连接。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;

  // 外部可按秒重新安排下一轮，零表示尽快执行。
  void schedule_tick(double delay_sec);

  // 写入访问审计并填充返回给请求者的拒绝说明。
  void log_access_denied(std::shared_ptr<CommandContext>& cmdctx,
                         MgrSession* session, std::stringstream& ss);
  void dump_pg_ready(ceph::Formatter *f);

  bool asok_command(std::string_view admin_command,
                    const cmdmap_t& cmdmap,
                    Formatter *f,
                    std::ostream& ss);
};

// 根据分发积压调节上报间隔，以外部设定值作为恢复下限。
class StatsAutotuner {
private:
  // 记录启动或外部设定的基准间隔，单位为秒。
  int64_t baseline_period;
  // 最近识别的周期秒数，用于辨别配置通知是否来自自身。
  int64_t changed_stats_period;
  // 记录上次通过时间检查的时刻，控制采样频率。
  utime_t last_period_check;
  
  // 自动延长时的上限为六十秒。
  static constexpr int64_t MAX_PERIOD = 60;
  // 队列少于二十条消息才可能进入恢复分支。
  static constexpr int64_t RECOVERY_THRESHOLD = 20;
  // 此常量实际用作延长周期的最小秒数。
  static constexpr int64_t MIN_QUEUE_DEPTH = 5;
  
public:
  // 初始配置同时作为恢复基准和变更比较值。
  explicit StatsAutotuner(int64_t baseline) 
    : baseline_period(baseline), changed_stats_period(baseline) {}
  
  // 外部设定改变后同步两个值，后续恢复以新基准为准。
  void set_baseline_period(int64_t period) { 
    baseline_period = changed_stats_period = period; 
  }

  // 自动写入只改变比较值，保留原来的恢复下限。
  void record_our_change(int64_t new_period) {
    changed_stats_period = new_period;  // We changed it
  }

  // 依据值是否相同推断来源，不能区分写入同一值的不同调用者。
  bool was_changed_by_user(int64_t current_period) const {
    return changed_stats_period != current_period;
  }
  
  // 以经过的秒数判断采样时机，严格超过五个调度周期才更新时间。
  bool should_check_now(utime_t now, double tick_period) {
    if (now - last_period_check > tick_period * 5) {
      last_period_check = now;
      return true;
    }
    return false;
  }


  // Add enum reasons
  // 区分积压、恢复和无需变更三种决策。
  enum class AdjustmentReason : uint8_t {
    // 队列积压促使降低上报频率。
    high_queue_depth = 0,
    // 积压消退后逐步缩短间隔。
    performance_recovered,
    // 当前采样无需改写配置。
    no_adjustment_needed
  };
  
  // 将建议值和原因一并返回，实际写入由服务端决定。
  struct AdjustmentResult {
    // 建议采用的上报间隔，单位为秒。
    int64_t new_period = 0;
    // 默认无变化，供调用者解释调节方向。
    AdjustmentReason reason_code = AdjustmentReason::no_adjustment_needed;

    // 将决策转换为稳定的日志说明，未识别的枚举另行标记。
    std::string_view reason_str() const {
      switch (reason_code) {
        case AdjustmentReason::high_queue_depth:
          return "high_queue_depth";
        case AdjustmentReason::performance_recovered:
          return "performance_recovered";
        case AdjustmentReason::no_adjustment_needed:
          return "no_adjustment_needed";
        default:
          return "unknown_reason";
      }
    }
  };

  // 用消息条数判断负载，以整数秒计算下一周期。
  AdjustmentResult evaluate_adjustment(
    int64_t queue_depth, 
    int64_t current_period, 
    int64_t queue_threshold) {

    // 队列严格超过配置阈值时优先考虑延长周期。
    if (queue_depth > queue_threshold) {
      // 取当前周期四分之一与五秒中的较大者作为增量。
      int64_t increment = std::max(MIN_QUEUE_DEPTH, current_period / 4);
      // 限制自动延长的上界，当前值已更大时不会因此被压低。
      int64_t new_period = std::min(current_period + increment, MAX_PERIOD);
      
      // 只有确实增加才报告高负载调整。
      if (new_period > current_period) {
        return {new_period, AdjustmentReason::high_queue_depth};
      }
    // 未触发过载且当前值高于基准时，低积压才允许恢复。
    } else if (current_period > baseline_period && queue_depth < RECOVERY_THRESHOLD) {
      // 间隔减半但不低于外部设定的基准。
      int64_t new_period = std::max(current_period / 2, baseline_period);
      
      if (new_period < current_period) {
        return {new_period, AdjustmentReason::performance_recovered};
      }
    }
    
    // 未满足调整条件时原样返回当前秒数。
    return {current_period, AdjustmentReason::no_adjustment_needed};
  }
};
#endif

