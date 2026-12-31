// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/*
 * This is the top level monitor. It runs on each machine in the Monitor
 * Cluster. The election of a leader for the paxos algorithm only happens
 * once per machine via the elector. There is a separate paxos instance (state)
 * kept for each of the system components: Object Store Device (OSD) Monitor,
 * Placement Group (PG) Monitor, Metadata Server (MDS) Monitor, and Client Monitor.
 */

#ifndef CEPH_MONITOR_H
#define CEPH_MONITOR_H

#include <errno.h>
#include <cmath>
#include <string>
#include <array>

#include "include/types.h"
#include "include/health.h"

#include "common/Timer.h"

#include "Elector.h"
#include "Session.h"
#include "MonCommand.h"


#include "common/config_obs.h"
#include "common/LogClient.h"
#include "auth/AuthClient.h"
#include "auth/AuthServer.h"
#include "auth/cephx/CephxKeyServer.h"
#include "auth/AuthMethodList.h"
#include "auth/KeyRing.h"
#include "include/common_fwd.h"
#include "include/CompatSet.h"
#include "mon/MonitorDBStore.h"
#include "mon/mon_types.h" // for Metadata, PAXOS_*, ScrubResult
#include "mon/MonitorBackup.h"
#include "mgr/MgrClient.h"
#include <boost/smart_ptr/atomic_shared_ptr.hpp>
#include <boost/smart_ptr/shared_ptr.hpp>

#include "mon/MonOpRequest.h"
#include "common/WorkQueue.h"

struct health_check_map_t;
class Messenger;
class MonMap;

using namespace TOPNSPC::common;

#define CEPH_MON_PROTOCOL     13 /* cluster internal */


enum {
  l_cluster_first = 555000,
  l_cluster_num_mon,
  l_cluster_num_mon_quorum,
  l_cluster_num_osd,
  l_cluster_num_osd_up,
  l_cluster_num_osd_in,
  l_cluster_osd_epoch,
  l_cluster_osd_bytes,
  l_cluster_osd_bytes_used,
  l_cluster_osd_bytes_avail,
  l_cluster_num_pool,
  l_cluster_num_pg,
  l_cluster_num_pg_active_clean,
  l_cluster_num_pg_active,
  l_cluster_num_pg_peering,
  l_cluster_num_object,
  l_cluster_num_object_degraded,
  l_cluster_num_object_misplaced,
  l_cluster_num_object_unfound,
  l_cluster_num_bytes,
  l_cluster_last,
};

enum {
  l_mon_first = 456000,
  l_mon_num_sessions,
  l_mon_session_add,
  l_mon_session_rm,
  l_mon_session_trim,
  l_mon_num_elections,
  l_mon_election_call,
  l_mon_election_win,
  l_mon_election_lose,
  l_mon_backup_running,
  l_mon_backup_started,
  l_mon_backup_success,
  l_mon_backup_failed,
  l_mon_backup_duration,
  l_mon_backup_last_success,
  l_mon_backup_last_success_id,
  l_mon_backup_last_failed,
  l_mon_backup_last_size,
  l_mon_backup_last_files,
  l_mon_backup_cleanup_started,
  l_mon_backup_cleanup_running,
  l_mon_backup_cleanup_success,
  l_mon_backup_cleanup_failed,
  l_mon_backup_cleanup_size,
  l_mon_backup_cleanup_kept,
  l_mon_backup_cleanup_duration,
  l_mon_backup_cleanup_freed,
  l_mon_backup_cleanup_deleted,
  l_mon_data_disk_total_bytes,
  l_mon_data_disk_avail_bytes,
  l_mon_data_disk_avail_percent,
  l_mon_db_total_bytes,
  l_mon_last,
};

class Paxos;
class PaxosService;

class AdminSocketHook;

#define COMPAT_SET_LOC "feature_set"

// Monitor 在同一把主锁下分派选举和复制消息，各服务共享构造时创建的一个 Paxos 实例。
class Monitor : public Dispatcher,
		public KeyServer,
		public AuthClient,
		public AuthServer,
                public md_config_obs_t {
public:
  // 重新执行进程时沿用启动参数，计数与下方参数数组配套。
  int orig_argc = 0;
  // 保存原参数数组的地址，供 respawn 重建进程。
  const char **orig_argv = nullptr;

  // me
  // 本机名称用于在更新后的 MonMap 中重新查找身份。
  std::string name;
  // 当前映射中的编号，构造时为 -1，成员变动后可能重排。
  int rank;
  // 主通信实例承载客户端请求和 Monitor 间的协议消息。
  Messenger *messenger;
  // 有通信实例时保留回环连接，登记本机支持的连接特性。
  ConnectionRef con_self;
  // 串行化消息分派、定时事件和提交回调对角色及 Paxos 状态的修改。
  ceph::mutex lock = ceph::make_mutex("Monitor::lock");
  // 使用主锁运行到期回调，使选举超时与到达的确认按持锁顺序处理。
  SafeTimer timer;
  // 将配置变更等后续工作移出调用线程，关闭时等待队列排空。
  Finisher finisher;
  // 耗时计算交给独立线程池，线程数取自 mon_cpu_threads。
  ThreadPool cpu_tp;  ///< threadpool for CPU intensive work

  // 认证握手与选举重设 AuthMonitor 成员数和编号时共用此锁。
  ceph::mutex auth_lock = ceph::make_mutex("Monitor::auth_lock");

  /// true if we have ever joined a quorum.  if false, we are either a
  /// new cluster, a newly joining monitor, or a just-upgraded
  /// monitor.
  // 从本地 joined 标记恢复，退出本轮 quorum 不清除此历史记录。
  bool has_ever_joined;

  PerfCounters *logger, *cluster_logger;
  bool cluster_logger_registered;

  void register_cluster_logger();
  void unregister_cluster_logger();

  // 成员地址、编号及选举策略均以当前 MonMap 为准。
  MonMap *monmap;
  // 从已提交的 cluster_fingerprint 恢复，零值会触发活跃主节点补提。
  uuid_d fingerprint;

  // 引导时向这些额外地址探测，收到回复仍须核对成员资格。
  std::set<entity_addrvec_t> extra_probe_peers;

  // 通过 Monitor 通信实例向集群日志服务投递记录。
  LogClient log_client;
  // 记录选举和成员变化等集群事件。
  LogChannelRef clog;
  // 单独记录命令执行身份和结果，供审计使用。
  LogChannelRef audit_clog;
  // 保存本机认证材料，也作为 KeyServer 的后备密钥来源。
  KeyRing keyring;

  // 对集群内部实体按此列表检查认证方法。
  AuthMethodList auth_cluster_required;
  // 对服务访问方使用另一组允许的认证方法。
  AuthMethodList auth_service_required;

  // 本地存储的兼容性集合用于推导加入 quorum 所需的特性。
  CompatSet features;

  // 按本轮主节点公布的命令描述判断请求能否留在本机执行。
  std::vector<MonCommand> leader_mon_commands; // quorum leader's commands
  // 本机完整命令表供支持 Nautilus 特性的成员使用。
  std::vector<MonCommand> local_mon_commands;  // commands i support
  // 预编码完整命令表，便于选举消息直接携带。
  ceph::buffer::list local_mon_commands_bl;       // encoded version of above

  // 为缺少 Nautilus 特性的成员保留兼容命令表。
  std::vector<MonCommand> prenautilus_local_mon_commands;
  // 兼容表单独编码，避免发送与所选命令集不符的描述。
  ceph::buffer::list prenautilus_local_mon_commands_bl;

  // 与管理器通信使用单独的 Messenger。
  Messenger *mgr_messenger;
  // 通过该客户端转交管理器命令并上报守护进程元数据。
  MgrClient mgr_client;
  // 转发前按消息字节数限流，异步完成时扣回占用。
  uint64_t mgr_proxy_bytes = 0;  // in-flight proxied mgr command message bytes
  // 配置非空时用于指定 GSS 客户端密钥表路径。
  std::string gss_ktfile_client{};

private:
  // 认证线程读取算法配置时与 MonMap 更新互斥，避免遍历正在替换的列表。
  mutable ceph::mutex cipher_mutex = ceph::make_mutex("Monitor::cipher_mutex");
  // 缓存允许的算法编号，配置紧急覆盖时优先使用覆盖值。
  std::vector<int> my_allowed_ciphers;
  // 由 MonMap 更新服务算法编号，初始 -1 表示尚未指定。
  int my_service_cipher = -1;
public:
  // 在锁内取出服务算法编号后按值返回。
  int get_service_cipher() const override;
  // 在当前允许列表中查找指定编号，未命中即拒绝。
  bool is_cipher_allowed(int cipher) const override;
  // 返回列表副本，调用方无需在解锁后引用内部容器。
  std::vector<int> get_ciphers_allowed() const override;

private:
  // 安排下一次 tick，周期性重查等待请求和同步进度。
  void new_tick();

  // -- local storage --
public:
  // 本机数据库同时保存选举纪元、Paxos 日志和服务状态。
  MonitorDBStore *store;
  // monitor 前缀存放集群标识、兼容集和加入记录等键。
  static const std::string MONITOR_NAME;
  // monitor_store 前缀下的 last_metadata 随提案复制。
  static const std::string MONITOR_STORE_PREFIX;

  // -- monitor state --
private:
  // 这里记录 Monitor 角色，Paxos 是否已恢复及租约是否有效还需另查。
  enum {
    // 初始化阶段尚未依据当前成员表发起探测。
    STATE_INIT = 1,
    // 向已知地址询问成员表、quorum 和可用的提交版本区间。
    STATE_PROBING,
    // 正从选定来源拉取状态，分派器跳过普通选举和 Paxos 消息。
    STATE_SYNCHRONIZING,
    // 已重置上一轮服务状态，等待选举确定主节点和成员集合。
    STATE_ELECTING,
    // 主节点负责发起提案，多成员时先收集各方已接受的值。
    STATE_LEADER,
    // 跟随者记录主节点并等待恢复和租约消息。
    STATE_PEON,
    // 关闭期间停止接收新会话，延迟回调可据此放弃工作。
    STATE_SHUTDOWN
  };
  // 构造后从初始化态开始，由引导流程决定单机胜选或探测同伴。
  int state = STATE_INIT;

public:
  static const char *get_state_name(int s) {
    switch (s) {
    case STATE_PROBING: return "probing";
    case STATE_SYNCHRONIZING: return "synchronizing";
    case STATE_ELECTING: return "electing";
    case STATE_LEADER: return "leader";
    case STATE_PEON: return "peon";
    case STATE_SHUTDOWN: return "shutdown";
    default: return "???";
    }
  }
  const char *get_state_name() const {
    return get_state_name(state);
  }

  // 判断是否仍处在首次引导前的初始阶段。
  bool is_init() const { return state == STATE_INIT; }
  // 供连接回调和定时任务判断是否应停止访问服务。
  bool is_shutdown() const { return state == STATE_SHUTDOWN; }
  // 只有探测阶段才根据回复的版本差距选择同步方式。
  bool is_probing() const { return state == STATE_PROBING; }
  // 拉取状态期间拒绝再给其他节点签发同步凭据。
  bool is_synchronizing() const { return state == STATE_SYNCHRONIZING; }
  // 胜选入口要求本机仍处于选举阶段。
  bool is_electing() const { return state == STATE_ELECTING; }
  // 仅确认本机角色，服务写入还要通过 Paxos 可写性检查。
  bool is_leader() const { return state == STATE_LEADER; }
  // 跟随者可在满足读取条件时应答，需更新的请求转给主节点。
  bool is_peon() const { return state == STATE_PEON; }

  // 仅主节点可取本次当选的墙上时钟时间，其他状态会触发断言。
  const utime_t &get_leader_since() const;

  // 把新指纹写入调用方的事务，待提交刷新后才更新内存值。
  void prepare_new_fingerprint(MonitorDBStore::TransactionRef t);

  std::vector<DaemonHealthMetric> get_health_metrics();

  // 在已组成 quorum 时计算本届持续的整秒数。
  int quorum_age() const {
    // 以单调时钟作差，避免系统校时改变持续时间。
    auto age = std::chrono::duration_cast<std::chrono::seconds>(
      ceph::mono_clock::now() - quorum_since);
    // 转换为秒后舍去不足一秒的部分。
    return age.count();
  }

  // 仅在已过成员表创建时间且 quorum 人数少于表中人数时报告缺员。
  bool is_mon_down() const;

  // -- elector --
private:
  // 所有服务把变更汇入这个 Paxos 的待提交事务，共用一条提交序列。
  std::unique_ptr<Paxos> paxos;
  // 选举器按 MonMap 策略交换选票，定出本轮复制成员后回调 Monitor。
  Elector elector;
  // 允许选举器直接读取本机成员信息并通知纪元变化。
  friend class Elector;

  /// features we require of peers (based on on-disk compatset)
  // 从本地兼容集推导的连接特性下限，用于筛选对端。
  uint64_t required_features;
  
  // 主节点的 MonMap 编号，只有 quorum 非空时才能据此解析名称。
  int leader;            // current leader (to best of knowledge)
  // 多成员提案须等接受者集合与本轮胜选集合相等才开始提交，即使已获过半确认也要等齐。
  // 跟随者先同步写入待定值和提案号再回复接受，提交版本要等后续提交消息才能推进。
  std::set<int> quorum;       // current active set of monitors (if !starting)
  // 胜选或跟随后记录单调时间，重置时清空。
  ceph::mono_clock::time_point quorum_since;  // when quorum formed
  // 本机当选时记录的实时时间，转为跟随者后归零。
  utime_t leader_since;  // when this monitor became the leader, if it is the leader
  // 离开非空 quorum 时记下时间，选举收尾时归零。
  utime_t exited_quorum; // time detected as not in quorum; 0 if in

  // map of counts of connected clients, by type and features, for
  // each quorum mon
  // 按成员编号保存其客户端特性统计，换届时丢弃旧样本。
  std::map<int,FeatureMap> quorum_feature_map;

  /**
   * Intersection of quorum member's connection feature bits.
   */
  // 本轮所有成员共同支持的连接特性决定可用的消息编码。
  uint64_t quorum_con_features;
  /**
   * Intersection of quorum members mon-specific feature bits
   */
  // 单独协商 Monitor 专用特性，供命令表等协议选择使用。
  mon_feature_t quorum_mon_features;

  // 选举结果携带的成员最低发行版，尚未取得结果时为未知。
  ceph_release_t quorum_min_mon_release{ceph_release_t::unknown};

  // 按名称去重统计未入 quorum 的已知成员，达到门槛且包含自己才发起选举。
  std::set<std::string> outside_quorum;

  // MonMap 与 OSDMap 均启用跨站点模式后才在本机生效。
  bool stretch_mode_engaged{false};
  // 降级后置位，进入恢复阶段仍保留此标志。
  bool degraded_stretch_mode{false};
  // 区分正在恢复和仍处于单站点降级的情况。
  bool recovering_stretch_mode{false};
  // 按此 CRUSH 类型名从成员位置中取出所属故障域。
  std::string stretch_bucket_divider;
  // 以故障域名索引其中缺席的 Monitor 名称，只保留全域无成员入选的项。
  std::map<std::string, std::set<std::string>> dead_mon_buckets; // bucket->mon ranks, locations with no live mons
  // 只要域内有一个成员在 quorum 中，就把该域计为存活。
  std::set<std::string> up_mon_buckets; // locations with a live mon
  // 主节点按新 quorum 重算故障域，失联域集合变化时检查是否需要降级。
  void do_stretch_mode_election_work();

  // 检查直连 OSD 是否与本机同域，违规时断连并移除会话。
  bool session_stretch_allowed(MonSession *s, MonOpRequestRef& op);
  // 启用跨站点模式后重新检查已有会话，遍历时须容许当前项被移除。
  void disconnect_disallowed_stretch_sessions();
  // 合并禁选名单、标记离线成员和仲裁节点，名单变化且允许时重选。
  void set_elector_disallowed_leaders(bool allow_election);

  // 本机期望写入成员表的 CRUSH 类型到位置名称的映射。
  std::map<std::string,std::string> crush_loc;
  // 位置尚待确认时可随加入请求上报，成员表匹配后清除。
  bool need_set_crush_loc{false};
public:
  // 查询本地是否已经应用两张映射共同启用的跨站点配置。
  bool is_stretch_mode() { return stretch_mode_engaged; }
  // 判断是否仍需降级保护，恢复中也返回真。
  bool is_degraded_stretch_mode() { return degraded_stretch_mode; }
  // 判断是否已经开始从降级状态恢复。
  bool is_recovering_stretch_mode() { return recovering_stretch_mode; }

  /**
   * This set of functions maintains the in-memory stretch state
   * and sets up transitions of the map states by calling in to
   * MonmapMonitor and OSDMonitor.
   *
   * The [maybe_]go_* functions are called on the leader to
   * decide if transitions should happen; the trigger_* functions
   * set up the map transitions; and the set_* functions actually
   * change the memory state -- but these are only called
   * via OSDMonitor::update_from_paxos, to guarantee consistent
   * updates across the entire cluster.
   */
  // OSDMap 不可读时登记重试，两张映射均启用后再校验会话。
  void try_engage_stretch_mode();
  // 等两张映射都关闭此模式后再清除本地故障域和降级标志。
  void try_disable_stretch_mode();
  // 主节点排除仲裁域并核对 OSD 故障范围，服务未就绪时等待重试。
  void maybe_go_degraded_stretch_mode();
  // 分别向成员表和 OSDMap 提交失联名称与故障域编号，并设置本地降级状态。
  void trigger_degraded_stretch_mode(const std::set<std::string>& dead_mons,
				     const std::set<int>& dead_buckets);
  // 标记降级并退出恢复阶段，同时通知 OSDMonitor。
  void set_degraded_stretch_mode();
  // 主节点确认没有失联域且 OSD 服务可写后触发恢复。
  void go_recovery_stretch_mode();
  // 同时保留降级和恢复标志，直到恢复健康。
  void set_recovery_stretch_mode();
  // 等两项服务可写后由主节点触发两张映射恢复正常。
  void trigger_healthy_stretch_mode();
  // 清除本地降级及恢复标志并同步 OSDMonitor 的内存状态。
  void set_healthy_stretch_mode();
  // 此处仅声明启用接口，成员表变化实际经 try_engage_stretch_mode 生效。
  void enable_stretch_mode();
  // 解析本机期望的 CRUSH 位置，供加入时与成员表比对。
  void set_mon_crush_location(const std::string& loc);

  
private:

  /**
   * @defgroup Monitor_h_scrub
   * @{
   */

  /**
   * trigger a cross-mon scrub
   *
   * Verify all mons are storing identical content
   */
  int scrub_start();
  int scrub();
  void handle_scrub(MonOpRequestRef op);
  bool _scrub(ScrubResult *r,
              std::pair<std::string,std::string> *start,
              int *num_keys);
  void scrub_check_results();
  void scrub_timeout();
  void scrub_finish();
  void scrub_reset();
  void scrub_update_interval(ceph::timespan interval);

  Context *scrub_event;       ///< periodic event to trigger scrub (leader)
  Context *scrub_timeout_event;  ///< scrub round timeout (leader)
  void scrub_event_start();
  void scrub_event_cancel();
  void scrub_reset_timeout();
  void scrub_cancel_timeout();

  struct ScrubState {
    std::pair<std::string,std::string> last_key; ///< last scrubbed key
    bool finished;
    const utime_t start;

    ScrubState() : finished(false),
                   start(ceph_clock_now()) { }
    virtual ~ScrubState() { }
  };

  struct ScrubContext {
    ScrubState scrub_state;       ///< keeps track of current scrub
    version_t scrub_version;      ///< paxos version we are scrubbing
    std::map<int,ScrubResult> scrub_result;  ///< result so far
    ScrubContext() {
      scrub_version = 0;
      scrub_result.clear();
    }
    ~ScrubContext() {
      scrub_version = 0;
      scrub_result.clear();
     }
  };
  boost::atomic_shared_ptr<ScrubContext> scrub_ctx; ///< keeps track of scrub_context

  /**
   * @defgroup Monitor_h_sync Synchronization
   * @{
   */
  /**
   * @} // provider state
   */
  // 每个向本机拉取数据的同步请求独立保存版本进度和扫描位置。
  struct SyncProvider {
    // 记录申请凭据时请求方的地址集合。
    entity_addrvec_t addrs;
    // 请求后续数据块时用此编号找回本次进度。
    uint64_t cookie;       ///< unique cookie for this sync attempt
    // 到达此绝对时间后，周期清理可回收无人续用的同步状态。
    utime_t timeout;       ///< when we give up and expire this attempt
    // 全量时从提供方当前版本起步，增量时从请求方报告的版本向前推进。
    version_t last_committed; ///< last paxos version on peer
    // 以存储前缀和键名记录全量遍历上次发到的位置。
    std::pair<std::string,std::string> last_key; ///< last key sent to (or on) peer
    // 为真时在补发 Paxos 日志后用剩余容量装入服务数据。
    bool full;             ///< full scan?
    // 只有全量同步才建立跨数据块复用的存储迭代器。
    MonitorDBStore::Synchronizer synchronizer;   ///< iterator

    // 默认尚未分配凭据和版本，也未开启全量扫描。
    SyncProvider() : cookie(0), last_committed(0), full(false) {}

    // 签发凭据和收到取块请求时重新计算提供方的过期时间。
    void reset_timeout(CephContext *cct, int grace) {
      // 从本次活动的墙上时钟时间起算，避免反复累加旧期限。
      timeout = ceph_clock_now();
      // 宽限期以秒计，调用方传入同步超时的两倍。
      timeout += grace;
    }
  };

  // 按凭据索引各请求方的进度，发送末块时移除对应项。
  std::map<std::uint64_t, SyncProvider> sync_providers;  ///< cookie -> SyncProvider for those syncing from us
  // 每次签发前递增，与左移 24 位的选举纪元相加生成凭据。
  uint64_t sync_provider_count;   ///< counter for issued cookies to keep them unique

  /**
   * @} // requester state
   */
  // 本机作为请求方时，只接收选定地址发来的凭据和数据块。
  entity_addrvec_t sync_provider;  ///< who we are syncing from
  // 零表示仍在等待首次凭据，收到后据此排除其他轮次的数据块。
  uint64_t sync_cookie;          ///< 0 if we are starting, non-zero otherwise
  // 全量模式在末块补放日志，增量模式逐块应用新版本。
  bool sync_full;                ///< true if we are a full sync, false for recent catch-up
  // 从凭据回复取得起始版本，界定全量扫描期间需要补放的日志。
  version_t sync_start_version;  ///< last_committed at sync start
  // 等待凭据或下一块的定时事件，收到进展后重新计时。
  Context *sync_timeout_event;   ///< timeout event

  /**
   * floor for sync source
   *
   * When we sync we forget about our old last_committed value which
   * can be dangerous.  For example, if we have a cluster of:
   *
   *   mon.a: lc 100
   *   mon.b: lc 80
   *   mon.c: lc 100 (us)
   *
   * If something forces us to sync (say, corruption, or manual
   * intervention, or bug), we forget last_committed, and might abort.
   * If mon.a happens to be down when we come back, we will see:
   *
   *   mon.b: lc 80
   *   mon.c: lc 0 (us)
   *
   * and sync from mon.b, at which point a+b will both have lc 80 and
   * come online with a majority holding out of date commits.
   *
   * Avoid this by preserving our old last_committed value prior to
   * sync and never going backwards.
   */
  // 全量清库前持久保存旧提交下限，探测时跳过低于下限的同步来源。
  version_t sync_last_committed_floor;

  /**
   * Obtain the synchronization target prefixes in set form.
   *
   * We consider a target prefix all those that are relevant when
   * synchronizing two stores. That is, all those that hold paxos service's
   * versions, as well as paxos versions, or any control keys such as the
   * first or last committed version.
   *
   * Given the current design, this function should return the name of all and
   * any available paxos service, plus the paxos name.
   *
   * @returns a set of strings referring to the prefixes being synchronized
   */
  // 汇总 Paxos 和各服务声明的存储前缀，限定全量清理及复制范围。
  std::set<std::string> get_sync_targets_names();

  /**
   * Reset the monitor's sync-related data structures for syncing *from* a peer
   */
  // 取消取块超时并丢弃来源、凭据和起始版本，保留防回退下限。
  void sync_reset_requester();

  /**
   * Reset sync state related to allowing others to sync from us
   */
  // 清空已发凭据，避免本机同步期间继续向外提供旧扫描结果。
  void sync_reset_provider();

  /**
   * Caled when a sync attempt times out (requester-side)
   */
  // 请求方超时后重新引导，让探测重新选择可用来源。
  void sync_timeout();

  /**
   * Get the latest monmap for backup purposes during sync
   */
  // 在服务记录、上次备份与内存映射中选纪元最高的一份编码。
  void sync_obtain_latest_monmap(ceph::buffer::list &bl);

  /**
   * Start sync process
   *
   * Start pulling committed state from another monitor.
   *
   * @param entity where to pull committed state from
   * @param full whether to do a full sync or just catch up on recent paxos
   */
  // 全量先保存恢复信息再清库，增量直接携带本机已提交版本申请凭据。
  void sync_start(entity_addrvec_t &addrs, bool full);

public:
  /**
   * force a sync on next mon restart
   */
  // 持久化强制同步标志和成员表备份，留待下次启动生效。
  void sync_force(ceph::Formatter *f);

private:
  /**
   * store critical state for safekeeping during sync
   *
   * We store a few things on the side that we don't want to get clobbered by sync.  This
   * includes the latest monmap and a lower bound on last_committed.
   */
  // 此函数只向事务加入成员表备份，版本下限由全量启动路径另写。
  void sync_stash_critical_state(MonitorDBStore::TransactionRef tx);

  /**
   * reset the sync timeout
   *
   * This is used on the client to restart if things aren't progressing
   */
  // 先撤销前一事件，再按 mon_sync_timeout 秒安排无进展时的重新引导。
  void sync_reset_timeout();

  /**
   * trim stale sync provider state
   *
   * If someone is syncing from us and hasn't talked to us recently, expire their state.
   */
  // 周期回收过期凭据，迟到的取块请求将收到无凭据回复。
  void sync_trim_providers();

  /**
   * Complete a sync
   *
   * Finish up a sync after we've gotten all of the chunks.
   *
   * @param last_committed final last_committed value from provider
   */
  // 全量补放至末块版本后清除同步标记，重载 Paxos 和服务再重新探测。
  void sync_finish(version_t last_committed);

  /**
   * request the next chunk from the provider
   */
  // 向既定来源发送带本轮凭据的取块请求。
  void sync_get_next_chunk();

  /**
   * handle sync message
   *
   * @param m Sync message with operation type MMonSync::OP_START_CHUNKS
   */
  // 按操作码区分提供方的签发与取块请求，以及请求方收到的各类回复。
  void handle_sync(MonOpRequestRef op);

  // 原连接回送无效凭据通知，使对方放弃当前进度。
  void _sync_reply_no_cookie(MonOpRequestRef op);

  // 自身同步中拒绝签发，连接特性不足时直接忽略申请。
  void handle_sync_get_cookie(MonOpRequestRef op);
  // 日志已裁过所需起点时撤销凭据，否则按字节和键数预算组块。
  void handle_sync_get_chunk(MonOpRequestRef op);
  // 当前分派由末块结束同步，未见独立的完成消息进入此接口。
  void handle_sync_finish(MonOpRequestRef op);

  // 忽略重复或异源凭据，登记起始版本后立即请求首块。
  void handle_sync_cookie(MonOpRequestRef op);
  // 当前取块直接发给选定来源，分派表未接入独立转发操作。
  void handle_sync_forward(MonOpRequestRef op);
  // 核对凭据和来源后应用块事务，普通块继续拉取，末块交给 sync_finish。
  void handle_sync_chunk(MonOpRequestRef op);
  // 来源无法继续提供数据时重新引导，废弃旧凭据。
  void handle_sync_no_cookie(MonOpRequestRef op);

  /**
   * @} // Synchronization
   */

  // 必须等选举收尾才重试的请求，关闭时以取消码结束。
  std::list<Context*> waitfor_quorum;
  // 暂留仍连接且消息足够新的客户端请求，tick 也会唤醒它们复查。
  std::list<Context*> maybe_wait_for_quorum;

  /**
   * @defgroup Monitor_h_TimeCheck Monitor Clock Drift Early Warning System
   * @{
   *
   * We use time checks to keep track of any clock drifting going on in the
   * cluster. This is accomplished by periodically ping each monitor in the
   * quorum and register its response time on a map, assessing how much its
   * clock has drifted. We also take this opportunity to assess the latency
   * on response.
   *
   * This mechanism works as follows:
   *
   *  - Leader sends out a 'PING' message to each other monitor in the quorum.
   *    The message is timestamped with the leader's current time. The leader's
   *    current time is recorded in a map, associated with each peon's
   *    instance.
   *  - The peon replies to the leader with a timestamped 'PONG' message.
   *  - The leader calculates a delta between the peon's timestamp and its
   *    current time and stashes it.
   *  - The leader also calculates the time it took to receive the 'PONG'
   *    since the 'PING' was sent, and stashes an approximate latency estimate.
   *  - Once all the quorum members have pong'ed, the leader will share the
   *    clock skew and latency maps with all the monitors in the quorum.
   */
  std::map<int, utime_t> timecheck_waiting;
  std::map<int, double> timecheck_skews;
  std::map<int, double> timecheck_latencies;
  // odd value means we are mid-round; even value means the round has
  // finished.
  version_t timecheck_round;
  unsigned int timecheck_acks;
  utime_t timecheck_round_start;
  friend class HealthMonitor;
  /* When we hit a skew we will start a new round based off of
   * 'mon_timecheck_skew_interval'. Each new round will be backed off
   * until we hit 'mon_timecheck_interval' -- which is the typical
   * interval when not in the presence of a skew.
   *
   * This variable tracks the number of rounds with skews since last clean
   * so that we can report to the user and properly adjust the backoff.
   */
  uint64_t timecheck_rounds_since_clean;
  /**
   * Time Check event.
   */
  Context *timecheck_event;

  void timecheck_start();
  void timecheck_finish();
  void timecheck_start_round();
  void timecheck_finish_round(bool success = true);
  void timecheck_cancel_round();
  void timecheck_cleanup();
  void timecheck_reset_event();
  void timecheck_check_skews();
  void timecheck_report();
  void timecheck();
  health_status_t timecheck_status(std::ostringstream &ss,
                                   const double skew_bound,
                                   const double latency);
  void handle_timecheck_leader(MonOpRequestRef op);
  void handle_timecheck_peon(MonOpRequestRef op);
  void handle_timecheck(MonOpRequestRef op);

  /**
   * Returns 'true' if this is considered to be a skew; 'false' otherwise.
   */
  bool timecheck_has_skew(const double skew_bound, double *abs) const {
    double abs_skew = std::fabs(skew_bound);
    if (abs)
      *abs = abs_skew;
    return (abs_skew > g_conf()->mon_clock_drift_allowed);
  }

  /**
   * @}
   */
  /**
   * Handle ping messages from others.
   */
  void handle_ping(MonOpRequestRef op);

  // 保存本轮探测的超时回调，空指针表示没有已登记的事件。
  Context *probe_timeout_event = nullptr;  // for probing

  // 撤销旧事件并按 mon_probe_timeout 秒重新安排，登记失败则清空指针。
  void reset_probe_timeout();
  // 开始同步或重置角色时取消旧探测，避免迟到回调干扰下一阶段。
  void cancel_probe_timeout();
  // 超时回调先清除自身记录，再从 bootstrap 重新发现成员。
  void probe_timeout(int r);

  // 兼容集发生变化时写入本机存储，随后重新计算连接特性下限。
  void _apply_compatset_features(CompatSet &new_features);

public:
  // 返回 Elector 的选举纪元，用于剔除旧轮消息，独立于 Paxos 提交版本。
  epoch_t get_epoch();
  // 返回本轮主节点编号，使用前须确认当前已有 quorum。
  int get_leader() const { return leader; }
  // 尚无 quorum 时返回空名称，避免把初始编号零当作主节点。
  std::string get_leader_name();
  // 借用当前成员集合，换届会清空它，不能据此保存旧轮快照。
  const std::set<int>& get_quorum() const { return quorum; }
  // 按编号顺序通过当前 MonMap 把成员转换为名称。
  std::list<std::string> get_quorum_names();
  // 发送给全体成员的消息只能依赖共同支持的连接特性。
  uint64_t get_quorum_con_features() const {
    return quorum_con_features;
  }
  // 返回本轮协商的 Monitor 专用特性交集。
  mon_feature_t get_quorum_mon_features() const {
    return quorum_mon_features;
  }
  // 返回本地要求对端具备的连接特性掩码。
  uint64_t get_required_features() const {
    return required_features;
  }
  // Monitor 专用的准入条件取自当前 MonMap。
  mon_feature_t get_required_mon_features() const;
  // 根据本轮共同支持的能力补充本地不兼容特性标记。
  void apply_quorum_to_compatset_features();
  // 将成员表要求的特性反映到本地存储兼容集。
  void apply_monmap_to_compatset_features();
  // 从磁盘格式要求重新构造连接特性掩码，供探测和选举检查。
  void calc_quorum_requirements();

  void get_combined_feature_map(FeatureMap *fm);

private:
  // 清空旧成员和定时状态，重启共享 Paxos 后逐个重置服务。
  void _reset();   ///< called from bootstrap, start_, or join_election
  // 仅在 Paxos 正写入时释放主锁等待存储队列排空，让完成回调能取锁，再重新加锁。
  void wait_for_paxos_write();
  // 通知服务换届，主节点跳过已经优先通知过的 MonmapMonitor。
  void _finish_svc_election(); ///< called by {win,lose}_election
  // 成员表中的本机地址改变时重新执行进程，以新地址建立连接。
  void respawn();
public:
  // 排空在途写入并校正本机编号，单成员直接胜选，其余向已知地址探测。
  void bootstrap();
  // 选举器先在本机持久化新纪元和连通性评分，再回调此处重置旧轮状态并进入选举态。
  void join_election();
  // 本机主动参选时先等待写入并重置角色，再调用 Elector 发起选举。
  void start_election();
  // 仅有本机且编号为零时，用单成员集合和本机特性走正常胜选入口。
  void win_standalone_election();
  // end election (called by Elector)
  // 全员确认可提前胜选，计时结束时仍在竞选且获 MonMap 过半确认也可胜选。
  // 安装本轮成员和共同特性后优先通知成员表服务，多成员时 Paxos 还需收集各方状态。
  // 恢复时若发现下一版本已有被接受的待定值，先重新提议该值，再处理新更新。
  void win_election(epoch_t epoch, const std::set<int>& q,
		    uint64_t features,
                    const mon_feature_t& mon_features,
		    ceph_release_t min_mon_release,
		    const std::map<int,Metadata>& metadata);
  // 接受胜选声明后记录主节点和本轮集合，按跟随者身份等待恢复与租约。
  void lose_election(epoch_t epoch, std::set<int>& q, int l,
		     uint64_t features,
                     const mon_feature_t& mon_features,
		     ceph_release_t min_mon_release);
  // end election (called by Elector)
  // 两种角色都在此唤醒等候 quorum 的请求并重发转交中的操作，服务仍须复查可读性。
  void finish_election();

  void update_logger();

  /**
   * Vector holding the Services serviced by this Monitor.
   */
  // 以 PAXOS_* 常量索引各服务的独占指针，访问器只借用构造时装入的具体对象。
  std::array<std::unique_ptr<PaxosService>, PAXOS_NUM> paxos_service;

  // 文件系统映射和元数据服务器状态由这一服务维护。
  class MDSMonitor *mdsmon() {
    return (class MDSMonitor *)paxos_service[PAXOS_MDSMAP].get();
  }

  // 加入请求和成员表变更交给该服务，主节点换届时优先激活它。
  class MonmapMonitor *monmon() {
    return (class MonmapMonitor *)paxos_service[PAXOS_MONMAP].get();
  }

  // OSD 映射更新及跨站点故障域核对都通过该服务。
  class OSDMonitor *osdmon() {
    return (class OSDMonitor *)paxos_service[PAXOS_OSDMAP].get();
  }

  // 认证请求及换届后的成员编号更新交给认证服务。
  class AuthMonitor *authmon() {
    return (class AuthMonitor *)paxos_service[PAXOS_AUTH].get();
  }

  // 集群日志的复制由日志服务纳入共享提案。
  class LogMonitor *logmon() {
    return (class LogMonitor*) paxos_service[PAXOS_LOG].get();
  }

  // 管理器成员状态和命令描述通过该服务取得。
  class MgrMonitor *mgrmon() {
    return (class MgrMonitor*) paxos_service[PAXOS_MGR].get();
  }

  // 将管理器上报的统计数据交给独立的统计服务。
  class MgrStatMonitor *mgrstatmon() {
    return (class MgrStatMonitor*) paxos_service[PAXOS_MGRSTAT].get();
  }

  // 集群健康检查状态由该服务汇集并参与复制。
  class HealthMonitor *healthmon() {
    return (class HealthMonitor*) paxos_service[PAXOS_HEALTH].get();
  }

  // 集群配置变更经配置服务写入共享事务。
  class ConfigMonitor *configmon() {
    return (class ConfigMonitor*) paxos_service[PAXOS_CONFIG].get();
  }

  // 键值命令由该服务维护自己的版本和存储前缀。
  class KVMonitor *kvmon() {
    return (class KVMonitor*) paxos_service[PAXOS_KV].get();
  }

  // 网关状态消息按专属槽位交给 NVMe-oF 服务。
  class NVMeofGwMon *nvmegwmon() {
      return (class NVMeofGwMon*) paxos_service[PAXOS_NVMEGW].get();
  }


  // Paxos 完成回调需要访问主锁和重引导路径，服务也可访问各自依赖的内部状态。
  friend class Paxos;
  friend class OSDMonitor;
  friend class MDSMonitor;
  friend class MonmapMonitor;
  friend class LogMonitor;
  friend class KVMonitor;

  // -- sessions --
  // 跟踪本机登记的会话及订阅，转发产生的临时会话不加入此表。
  MonSessionMap session_map;
  // 连接接入可单独持此锁登记会话，重置路径则先取主锁再取表锁删除。
  ceph::mutex session_map_lock = ceph::make_mutex("Monitor::session_map_lock");
  AdminSocketHook *admin_hook;

  // 在一次持锁期间把会话表借给调用方，回调结束即释放锁。
  void with_session_map(auto&& f) {
    // 防止认证线程在回调遍历会话时插入新条目。
    std::lock_guard l(session_map_lock);
    // 同步调用传入函数，离开作用域后不再保护其保留的引用。
    std::forward<decltype(f)>(f)(session_map);
  }
  // 通过指定连接发送当前成员表，供客户端更新 Monitor 地址。
  void send_latest_monmap(Connection *con);

  // messages
  // 先等 quorum 再等目标服务可读，回复其最早和最新已提交版本。
  void handle_get_version(MonOpRequestRef op);
  // 按会话权限登记订阅，并检查是否已有满足起始版本的更新。
  void handle_subscribe(MonOpRequestRef op);
  // 从请求中取回复连接，直接发送最新成员表。
  void handle_mon_get_map(MonOpRequestRef op);

  // 跳过命令前缀并展开成对的 caps 参数，供权限规则逐项匹配。
  static void _generate_command_map(cmdmap_t& cmdmap,
                                    std::map<std::string,std::string> &param_str_map);
  // 借用表中首个前缀匹配的命令描述，找不到则返回空指针。
  static const MonCommand *_get_moncommand(
    const std::string &cmd_prefix,
    const std::vector<MonCommand>& cmds);
  // 结合命令所需读写执行权限、参数及来源地址校验会话授权。
  bool _allowed_command(MonSession *s, const std::string& module,
			const std::string& prefix,
                        const cmdmap_t& cmdmap,
                        const std::map<std::string,std::string>& param_str_map,
                        const MonCommand *this_cmd);
  void get_mon_status(ceph::Formatter *f);
  void _quorum_status(ceph::Formatter *f, std::ostream& ss);
  // 已成为主节点或跟随者时忽略提示，否则解析并保存额外探测地址。
  bool _add_bootstrap_peer_hint(std::string_view cmd, const cmdmap_t& cmdmap,
				std::ostream& ss);
  // 对定向命令核对集群标识、参数和本地命令权限。
  void handle_tell_command(MonOpRequestRef op);
  // 对照本机与主节点命令表，决定本地执行、交给服务或转发。
  void handle_command(MonOpRequestRef op);
  // 按转发编号找到原连接并清理两处索引，未知或已完成的编号直接忽略。
  void handle_route(MonOpRequestRef op);

  int get_mon_metadata(int mon, ceph::Formatter *f, std::ostream& err);
  int print_nodes(ceph::Formatter *f, std::ostream& err);

  // track metadata reported by win_election()
  // 从已提交的 last_metadata 恢复按成员编号索引的元数据。
  std::map<int, Metadata> mon_metadata;
  // 胜选时暂存选举收集的样本，重新加载时以已提交内容覆盖。
  std::map<int, Metadata> pending_metadata;

  /**
   *
   */
  struct health_cache_t {
    health_status_t overall;
    std::string summary;

    void reset() {
      // health_status_t doesn't really have a NONE value and we're not
      // okay with setting something else (say, HEALTH_ERR).  so just
      // leave it be.
      summary.clear();
    }
  } health_status_cache;

  Context *health_tick_event = nullptr;
  Context *health_interval_event = nullptr;

  void health_tick_start();
  void health_tick_stop();
  ceph::real_clock::time_point health_interval_calc_next_update();
  void health_interval_start();
  void health_interval_stop();
  void health_events_cleanup();

  void health_to_clog_update_conf(const std::set<std::string> &changed);

  void do_health_to_clog_interval();
  void do_health_to_clog(bool force = false);

  void log_health(
    const health_check_map_t& updated,
    const health_check_map_t& previous,
    MonitorDBStore::TransactionRef t);

  // 本机短版本与记录不同时通知管理器刷新守护进程元数据。
  void update_pending_metadata();

protected:

  class HealthCheckLogStatus {
    public:
    health_status_t severity;
    std::string last_message;
    utime_t updated_at = 0;
    HealthCheckLogStatus(health_status_t severity_,
                         const std::string &last_message_,
                         utime_t updated_at_)
      : severity(severity_),
        last_message(last_message_),
        updated_at(updated_at_)
    {}
  };
  std::map<std::string, HealthCheckLogStatus> health_check_log_times;

public:

  void get_cluster_status(std::stringstream &ss, ceph::Formatter *f,
			  MonSession *session);

  // 无附加数据时用空缓冲区复用统一的命令应答路径。
  void reply_command(MonOpRequestRef op, int rc, const std::string &rs, version_t version);
  // 复制原请求编号并附上业务结果和版本，经会话决定直发或回送代理。
  void reply_command(MonOpRequestRef op, int rc, const std::string &rs, ceph::buffer::list& rdata, version_t version);

  // 定向命令沿请求连接返回同一事务编号的 MCommandReply。
  void reply_tell_command(MonOpRequestRef op, int rc, const std::string &rs);



  // 先过滤集群标识不符的探测消息，再区分请求、回复和特性不足通知。
  void handle_probe(MonOpRequestRef op);
  /**
   * Handle a Probe Operation, replying with our name, quorum and known versions.
   *
   * We use the MMonProbe message class for anything and everything related with
   * Monitor probing. One of the operations relates directly with the probing
   * itself, in which we receive a probe request and to which we reply with
   * our name, our quorum and the known versions for each Paxos service. Thus the
   * redundant function name. This reply will obviously be sent to the one
   * probing/requesting these infos.
   *
   * @todo Add @pre and @post
   *
   * @param m A Probe message, with an operation of type Probe.
   */
  // 检查最低发行版及连接特性，通过后报告成员信息和共享 Paxos 的版本区间。
  void handle_probe_probe(MonOpRequestRef op);
  // 采纳更新的成员表后重新引导，仍在探测时才根据版本差距决定同步、参选或申请加入。
  void handle_probe_reply(MonOpRequestRef op);

  // request routing
  // 由接入客户端的 Monitor 保存转发现场，直到收到路由回复、改为本机重试或会话关闭。
  struct RoutedRequest {
    // 本机分配的转发编号，用于关联 MForward 和 MRoute。
    uint64_t tid;
    // 用完整特性编码原请求留作本地重发，换届后可重新解码。
    ceph::buffer::list request_bl;
    // 转发时额外持有原会话引用，供清理反向索引和重发权限使用。
    MonSession *session;
    // 保留客户端原连接，让代理回复仍能送回最初的请求方。
    ConnectionRef con;
    // 保存原连接协商的特性，供主节点构造临时连接。
    uint64_t con_features;
    // 持有原操作，若本机当选即可直接重新分派。
    MonOpRequestRef op;

    // 先以零编号和空会话构造，登记前再填入转发现场。
    RoutedRequest() : tid(0), session(NULL), con_features(0) {}
    // 删除路由记录时配对释放转发期间取得的会话引用。
    ~RoutedRequest() {
      // 仅在已经绑定会话时归还引用。
      if (session)
	session->put();
    }
  };
  // 先递增再分配，零编号由回复处理路径视为无效。
  uint64_t routed_request_tid;
  // 以转发编号查找未结请求，会话同时保存编号集合以便断连清理。
  std::map<uint64_t, RoutedRequest*> routed_requests;

  // 保存请求并登记双向索引后发给主节点，已代理的请求不再套一层转发。
  void forward_request_leader(MonOpRequestRef op);
  // 核验转发方权限，重建客户端身份与权限并标记接收纪元，再从内部入口分派。
  void handle_forward(MonOpRequestRef op);
  // 代理请求用 MRoute 回送，直连请求直接应答，连接已丢失则释放回复。
  void send_reply(MonOpRequestRef op, Message *reply);
  // 无需客户端应答时仍向代理发送空路由回复，使其释放挂起记录。
  void no_reply(MonOpRequestRef op);
  // 换届后若本机当选则清表后重新分派，否则解码保存的请求发给新主节点。
  void resend_routed_requests();
  // 按会话记录的编号逐一删除转发现场，再解除连接引用并从表中移除。
  void remove_session(MonSession *s);
  // 持会话表锁逐个清理，直到关闭路径不再持有登记会话。
  void remove_all_sessions();
  // 仅暂留接收时间在一个租约内且仍连接的请求，超时或断连则关闭连接。
  void waitlist_or_zap_client(MonOpRequestRef op);

  // 发送时用当前成员表将编号转换为地址集合。
  void send_mon_message(Message *m, int rank);
  /** can_change_external_state if we can do things like
   *  call elections as a result of the new map.
   */
  // 按开关通知选举器移除旧编号，更新禁选名单时仅在允许外部变化时触发重选。
  void notify_new_monmap(bool can_change_external_state=false, bool remove_rank_elector=true);

public:
  // 保存命令业务结果，等服务完成回调后再决定回复还是重试。
  struct C_Command : public C_MonOp {
    // 经所属 Monitor 复用原操作的应答和分派路径。
    Monitor &mon;
    // 预先生成的业务返回码，与等待提交的回调状态分开。
    int rc;
    // 随命令确认返回的结果说明。
    std::string rs;
    // 可选的二进制应答数据，由回调保留到发送时。
    ceph::buffer::list rdata;
    // 应答携带的服务版本，由登记回调的业务方指定。
    version_t version;
    // 无数据命令只保留原操作、结果和版本。
    C_Command(Monitor &_mm, MonOpRequestRef _op, int r, std::string s, version_t v) :
      C_MonOp(_op), mon(_mm), rc(r), rs(s), version(v){}
    // 有数据命令同时保留结果缓冲区，跨越异步等待期。
    C_Command(Monitor &_mm, MonOpRequestRef _op, int r, std::string s, ceph::buffer::list rd, version_t v) :
      C_MonOp(_op), mon(_mm), rc(r), rs(s), rdata(rd), version(v){}

    // 非负时发送保存的结果，遇到 -EAGAIN 重新分派，取消时放弃应答，其他负值触发中止。
    void _finish(int r) override;
  };

 private:
  // 在等待 quorum 或服务可读期间持有原操作，唤醒后重新判断当前条件。
  class C_RetryMessage : public C_MonOp {
    // 借用创建等待项的 Monitor，由其关闭流程取消未完成的等待。
    Monitor *mon;
  public:
    // 将操作引用交给基类保存，重试时可直接取回会话和请求。
    C_RetryMessage(Monitor *m, MonOpRequestRef op) :
      C_MonOp(op), mon(m) { }

    // 按等待结果决定是否把操作交回 Monitor。
    void _finish(int r) override {
      // 正常唤醒和换届要求重试都需要重新检查会话及角色。
      if (r == -EAGAIN || r >= 0)
        // 复用已封装的操作，避免再次创建请求跟踪记录。
        mon->dispatch_op(op);
      // 关闭时取消等待，不再向正在停止的服务投递。
      else if (r == -ECANCELED)
        return;
      else
	// 其他错误不在等待接口约定内，立即中止以暴露异常状态。
	ceph_abort_msg("bad C_RetryMessage return value");
    }
  };

  //ms_dispatch handles a lot of logic and we want to reuse it
  //on forwarded messages, so we create a non-locking version for this class
  // 调用者已持主锁，转发请求可从这里复用会话检查而无需重复加锁。
  void _ms_dispatch(Message *m);
  // 消息系统通过此入口把收到的消息交给 Monitor 接管。
  bool ms_dispatch(Message *m) override {
    // 在检查角色和分派消息期间阻止定时器或提交回调并发切换状态。
    std::lock_guard l{lock};
    // 内部入口负责封装操作，关闭时直接释放消息。
    _ms_dispatch(m);
    // 即使内部丢弃或排队也已接管消息，返回真不表示提案完成。
    return true;
  }
  // 选举消息避开探测和同步阶段，Paxos 消息纪元超前则重新引导，落后则丢弃。
  void dispatch_op(MonOpRequestRef op);
  //mon_caps is used for un-connected messages from monitors
  // 为没有常规客户端会话的 Monitor 消息提供内部权限。
  MonCap mon_caps;
  // 按目标服务生成出站认证凭据，成功后由连接认证状态接管。
  bool get_authorizer(int dest_type, AuthAuthorizer **authorizer);
public: // for AuthMonitor msgr1:
  // Monitor 间连接免建常规会话，其他连接在此绑定会话并应用对端权限。
  bool ms_handle_fast_authentication(Connection *con) override;
private:
  // 为尚未登记的已认证会话补齐身份并入表，关闭期间拒绝新登记。
  void ms_handle_accept(Connection *con) override;
  // 忽略 Monitor 连接重置，普通连接先打破循环引用，再持锁移除仍在表内的会话。
  bool ms_handle_reset(Connection *con) override;
  // 远端重置通知本身不触发额外的会话清理。
  void ms_handle_remote_reset(Connection *con) override {}
  // 连接被拒时返回假，交由消息系统继续处理。
  bool ms_handle_refused(Connection *con) override;

  // AuthClient
  // 仅向 Monitor 或管理器发起认证，返回凭据采用的方法、模式和首包。
  int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    ceph::buffer::list *out) override;
  // 用已保留的认证器处理追加挑战，缺少认证器时返回 -EACCES。
  int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
   const ceph::buffer::list& bl,
    ceph::buffer::list *reply) override;
  // 验证对端最终回复后把会话密钥写入连接认证状态，校验失败拒绝连接。
  int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const ceph::buffer::list& bl,
    CryptoKey *session_key,
    std::string *connection_secret) override;
  // 对端拒绝方法时返回 -EACCES，若对端也是 Monitor 则记下当前探测轮次。
  int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override;
  // /AuthClient
  // AuthServer
  // 在认证锁内区分首包和后续交互，按认证模式验证凭据或交由认证服务继续。
  int handle_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    bool more,
    uint32_t auth_method,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) override;
  // /AuthServer

  // 将密钥材料写到本机数据目录，打开或写入失败时返回错误码。
  int write_default_keyring(ceph::buffer::list& bl);
  // 若存在 mon. 条目则另存并从输入密钥环移除，此处未检查另存返回值。
  void extract_save_mon_key(KeyRing& keyring);

  // 收集本机地址、版本和设备信息，随选举确认汇总到主节点。
  void collect_metadata(Metadata *m);
  // 读取 last_metadata 并同时更新已知和待用副本，读取失败直接返回错误。
  int load_metadata();
  void count_metadata(const std::string& field, ceph::Formatter *f);
  void count_metadata(const std::string& field, std::map<std::string,int> *out);
  // get_all_versions() gathers version information from daemons for health check
  void get_all_versions(std::map<std::string, std::list<std::string>> &versions);
  void get_versions(std::map<std::string, std::list<std::string>> &versions);

  // features
  // 新建存储从基础格式和单一 Paxos 两项不兼容标记起步。
  static CompatSet get_initial_supported_features();
  // 汇总当前程序可处理的存储格式，供校验本机数据库的写入兼容性。
  static CompatSet get_supported_features();
  // 缺少兼容记录的旧库按基础格式解释。
  static CompatSet get_legacy_features();
  /// read the ondisk features into the CompatSet pointed to by read_features
  // 读取并解码本地兼容集，缺失时还会写回旧版基线。
  static void read_features_off_disk(MonitorDBStore *store, CompatSet *read_features);
  // 加载本机格式后立即重算对端必须支持的连接特性。
  void read_features();
  // 把兼容集编码进调用方事务，由调用方决定何时提交。
  void write_features(MonitorDBStore::TransactionRef t);

  // 在消息接入时创建操作对象，等待和转发期间沿用同一请求记录。
  OpTracker op_tracker;

  std::unique_ptr<MonitorBackupManager> backup_manager;

 public:
  // 绑定外部存储、通信实例和成员表，再把同一个 Paxos 引用传给各项服务。
  Monitor(CephContext *cct_, std::string nm, MonitorDBStore *s,
	  Messenger *m, Messenger *mgr_m, MonMap *map);
  // 结束请求跟踪并断言会话已清空，调用方须先完成关闭流程。
  ~Monitor() override;

  // 若当前程序不支持写入磁盘所需的格式则返回 -EPERM。
  static int check_features(MonitorDBStore *store);

  // config observer
  // 声明运行中需要接收变更通知的配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 按变更集合更新配置，需要主锁的后续工作可交给 finisher 执行。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string> &changed) override;

  // 让集群日志和审计通道采用更新后的投递配置。
  void update_log_clients();
  // 检查续租间隔短于租期且确认超时长于租期，违反约束返回 -EINVAL。
  int sanitize_options();
  // 持主锁检查配置并恢复本地加入记录、同步标记及认证材料。
  int preinit();
  // 启动定时器和工作线程，注册消息分派器后进入引导流程。
  int init();
  // 先从存储初始化共享 Paxos，再初始化全部服务并读取已提交状态。
  void init_paxos();
  // 先刷新全部服务，再由各服务在提交版本推进时唤醒等待提交的请求。
  // 初始化时可传空指针，正常提交时 Paxos 根据输出标志决定是否重新引导。
  void refresh_from_paxos(bool *need_bootstrap);
  // 等在途写完成后标记关闭，释放主锁排空回调队列，再取消等待并停止定时器。
  void shutdown();
  // 定期清理会话和同步凭据、唤醒暂留请求，并在主节点活跃时补提缺失的指纹。
  void tick();

  // 收到挂起信号重开日志，中断或终止信号进入关闭流程。
  void handle_signal(int sig);

  // 校验集群标识后写入初始成员表和兼容集，提供了 OSDMap 时先验证能否解码。
  int mkfs(ceph::buffer::list& osdmapbl);

  /**
   * check cluster_fsid file
   *
   * @return EEXIST if file exists and doesn't match, 0 on match, or negative error code
   */
  // 缺失返回 -ENOENT，格式错误返回 -EINVAL，与成员表不符返回 -EEXIST。
  int check_fsid();

  /**
   * write cluster_fsid file
   *
   * @return 0 on success, or negative error code
   */
  // 自行创建并提交事务，向调用者返回存储执行结果。
  int write_fsid();
  // 只把成员表的集群标识加入现有事务，返回零时尚未执行提交。
  int write_fsid(MonitorDBStore::TransactionRef t);

  int do_admin_command(std::string_view command, const cmdmap_t& cmdmap,
		       ceph::Formatter *f,
		       std::ostream& err,
		       std::ostream& out);

  // Execute mon database backup
  int perform_backup();
  int cleanup_backup();

private:
  // don't allow copying
  // 禁止复制持有选举器、服务和定时任务的 Monitor 实例。
  Monitor(const Monitor& rhs);
  // 禁止赋值覆盖已与本机回调绑定的状态。
  Monitor& operator=(const Monitor &rhs);

public:
  static void format_command_descriptions(const std::vector<MonCommand> &commands,
					  ceph::Formatter *f,
					  uint64_t features,
					  ceph::buffer::list *rdata);

  // 按协商特性借出本机命令表，供主节点确定本轮命令描述。
  const std::vector<MonCommand> &get_local_commands(mon_feature_t f) {
    // 检查传入的共同特性，不能仅凭本机版本选择命令语法。
    if (f.contains_all(ceph::features::mon::FEATURE_NAUTILUS)) {
      // 具备 Nautilus 特性时直接使用原始命令描述。
      return local_mon_commands;
    } else {
      // 旧成员需要构造阶段转换过的兼容语法。
      return prenautilus_local_mon_commands;
    }
  }
  // 胜选消息使用与本地命令选择相同的预编码表。
  const ceph::buffer::list& get_local_commands_bl(mon_feature_t f) {
    // 按本轮成员交集判断接收方能否解析新版描述。
    if (f.contains_all(ceph::features::mon::FEATURE_NAUTILUS)) {
      // 直接借用完整表的编码，避免为每个跟随者重复编码。
      return local_mon_commands_bl;
    } else {
      // 共同特性不足时发送兼容表的编码。
      return prenautilus_local_mon_commands_bl;
    }
  }
  // 本机胜选或接受胜选通知时更新本轮主节点命令表。
  void set_leader_commands(const std::vector<MonCommand>& cmds) {
    // 复制描述内容，使后续鉴权不依赖选举消息的生命周期。
    leader_mon_commands = cmds;
  }

  // 集群或服务认证列表任一支持 CephX 或 GSS 时需要密钥环。
  bool is_keyring_required();

public:
  // 返回本对象构造时记录的粗粒度单调时间点。
  ceph::coarse_mono_time get_starttime() const {
    return starttime;
  }
  // 计算本机实例存活时长，换届不会重置计时。
  std::chrono::milliseconds get_uptime() const {
    // 使用与起点相同的单调时钟，避免受系统时间调整影响。
    auto now = ceph::coarse_mono_clock::now();
    // 将时间差换算为整毫秒返回。
    return std::chrono::duration_cast<std::chrono::milliseconds>(now-starttime);
  }

private:
  // 默认由 Monitor 的密钥服务验证凭据，显式启用后改用本地密钥环。
  bool use_mon_keyring = false;
public:
  // 指定后续入站凭据校验以本机密钥环为准。
  void use_keyring_as_authoritative() {
    // 仅切换认证材料来源，不在此处读写密钥文件。
    use_mon_keyring = true;
  }

private:
  // 构造时固定存活时间起点，与本轮当选时间分开记录。
  ceph::coarse_mono_time const starttime = coarse_mono_clock::now();
  // 每轮对外探测前递增，独立于选举器持久化的纪元。
  epoch_t probe_epoch = 0;
  // 对端拒绝认证时保存探测轮次，后续按奇偶和可用性选择 Monitor 密钥来源。
  epoch_t cycle_mon_secret = 0;
};

#define CEPH_MON_FEATURE_INCOMPAT_BASE CompatSet::Feature (1, "initial feature set (~v.18)")
#define CEPH_MON_FEATURE_INCOMPAT_GV CompatSet::Feature (2, "global version sequencing (v0.52)")
#define CEPH_MON_FEATURE_INCOMPAT_SINGLE_PAXOS CompatSet::Feature (3, "single paxos with k/v store (v0.\?)")
#define CEPH_MON_FEATURE_INCOMPAT_OSD_ERASURE_CODES CompatSet::Feature(4, "support erasure code pools")
#define CEPH_MON_FEATURE_INCOMPAT_OSDMAP_ENC CompatSet::Feature(5, "new-style osdmap encoding")
#define CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V2 CompatSet::Feature(6, "support isa/lrc erasure code")
#define CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V3 CompatSet::Feature(7, "support shec erasure code")
#define CEPH_MON_FEATURE_INCOMPAT_KRAKEN CompatSet::Feature(8, "support monmap features")
#define CEPH_MON_FEATURE_INCOMPAT_LUMINOUS CompatSet::Feature(9, "luminous ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_MIMIC CompatSet::Feature(10, "mimic ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_NAUTILUS CompatSet::Feature(11, "nautilus ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_OCTOPUS CompatSet::Feature(12, "octopus ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_PACIFIC CompatSet::Feature(13, "pacific ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_QUINCY CompatSet::Feature(14, "quincy ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_REEF CompatSet::Feature(15, "reef ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_SQUID CompatSet::Feature(16, "squid ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_TENTACLE CompatSet::Feature(17, "tentacle ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_UMBRELLA CompatSet::Feature(18, "umbrella ondisk layout")
#define CEPH_MON_FEATURE_INCOMPAT_VAMPIRE CompatSet::Feature(19, "vampire ondisk layout")

// Release-independent features
#define CEPH_MON_FEATURE_INCOMPAT_CEPHX_AUTH_AES256K CompatSet::Feature(31, "cephx auth aes256k")
#define CEPH_MON_FEATURE_INCOMPAT_NVMEOF_BEACON_DIFF CompatSet::Feature(32, "nvmeof beacon diff")
// make sure you add your feature to Monitor::get_supported_features


/* Callers use:
 *
 *      new C_MonContext{...}
 *
 * instead of
 *
 *      new C_MonContext(...)
 *
 * because of gcc bug [1].
 *
 * [1] https://gcc.gnu.org/bugzilla/show_bug.cgi?id=85883
 */
// 为延迟执行的函数附加关闭检查，调用方仍须保证 Monitor 对象存活。
template<typename T>
class C_MonContext : public LambdaContext<T> {
public:
  // 把可调用对象转交基类保存，同时借用 Monitor 指针。
  C_MonContext(const Monitor* m, T&& f) :
      LambdaContext<T>(std::forward<T>(f)),
      mon(m)
  {}
  // 回调触发时才检查关闭状态，覆盖排队后发生关闭的情况。
  void finish(int r) override {
    // 若已进入关闭态，跳过可能再次访问服务的函数体。
    if (mon->is_shutdown())
      return;
    // 将完成码原样交给基类执行所保存的函数。
    LambdaContext<T>::finish(r);
  }
private:
  // 只借用状态查询指针，包装器不会延长 Monitor 的生命周期。
  const Monitor* mon;
};

#endif
