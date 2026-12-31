// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/timer.hh>

#include "common/debug_level_guard.h"
#include "crimson/common/logclient.h"
#include "crimson/common/type_helpers.h"
#include "crimson/common/auth_handler.h"
#include "crimson/common/gated.h"
#include "crimson/admin/admin_socket.h"
#include "crimson/common/simple_lru.h"
#include "crimson/mgr/client.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/pg_shard_manager.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/state.h"

#include "messages/MOSDOp.h"
#include "osd/PeeringState.h"
#include "osd/osd_types.h"
#include "osd/osd_perf_counters.h"
#include "osd/PGPeeringEvent.h"

class MCommand;
class MMonGetPurgedSnapsReply;
class MOSDMap;
class MOSDPGPCT;
class MOSDRepOpReply;
class MOSDRepOp;
class MOSDScrub2;
class OSDMeta;
class Heartbeat;

namespace ceph::os {
  class Transaction;
}

namespace crimson::mon {
  class Client;
}

namespace crimson::net {
  class Messenger;
}

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
class PG;

// 主核维护进程级上线状态，消息可在连接所在核进入分片调度。
class OSD final : public crimson::net::Dispatcher,
		  private crimson::common::AuthHandler,
		  private crimson::mgr::WithStats,
		  public md_config_obs_t {
  // 本机逻辑编号，用于查询地图中的身份和放置关系。
  const int whoami;
  // 本次通信实例号，各核集群通道沿用同一值。
  const uint32_t nonce;
  // 未探明设备类型时留空，初始化调度器前回退为非旋转设备。
  std::optional<bool> is_rotational;
  // 借用主循环退出源，地图要求关闭时发出退出请求。
  seastar::abort_source& abort_source;
  // 激活后按配置秒数向监视器发送信标。
  seastar::timer<seastar::lowres_clock> beacon_timer;
  // talk with osd
  // 集群网主入口，分片另有各自的通信通道。
  crimson::net::MessengerRef cluster_msgr;
  // talk with client/mon/mgr
  // 公网入口同时服务客户端、监视器和管理器连接。
  crimson::net::MessengerRef public_msgr;

  // HB Messengers
  // 前端心跳跟随公网地址。
  crimson::net::MessengerRef hb_front_msgr;
  // 后端心跳跟随集群网地址。
  crimson::net::MessengerRef hb_back_msgr;

  // 负责认证、地图订阅、上线和状态报告。
  std::unique_ptr<crimson::mon::Client> monc;
  // 接收动态查询配置并发起统计采集。
  std::unique_ptr<crimson::mgr::Client> mgrc;

  // TODO: use a wrapper for ObjectStore
  // 外部提供的存储服务，执行核与后端分片通过映射关联。
  crimson::os::FuturizedStore& store;

  /// _first_ epoch we were marked up (after this process started)
  // 零表示本进程尚无匹配地址的上线记录，重新上线时保留首次值。
  epoch_t boot_epoch = 0;
  //< epoch we last did a bind to new ip:ports
  // 激活所用的上线版本必须严格晚于此基准。
  epoch_t bind_epoch = 0;
  //< since when there is no more pending pg creates from mon
  // 作为创建通知订阅的起点，初值从零开始。
  epoch_t last_pg_create_epoch = 0;

  // 主核写锁串行化地图和清理进度事务，读锁让核查取得一致的区间视图。
  seastar::shared_mutex handle_osd_map_lock;

  // 主核持有的可变副本，更新分片视图与完成存储事务是两个步骤。
  OSDSuperblock superblock;

  // Dispatcher methods
  // 有返回值表示认领消息，实际处理由任务门在后台等待。
  std::optional<seastar::future<>> ms_dispatch(crimson::net::ConnectionRef, MessageRef) final;
  // 连接重置后让已登记的观察者在所属核断连。
  void ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace) final;
  // 远端重置单独接收，此入口只记录通知。
  void ms_handle_remote_reset(crimson::net::ConnectionRef conn) final;

  // 根据类型决定转交主核、启动 PG 操作或让后续分发器接手。
  std::optional<seastar::future<>> do_ms_dispatch(crimson::net::ConnectionRef, MessageRef);

  // mgr::WithStats methods
  // pg statistics including osd ones
  // 最近一轮统计中各 PG 有效清洁版本的最小值，供信标携带。
  epoch_t min_last_epoch_clean = 0;
  // which pgs were scanned for min_lec
  // 保存参与取最小值的全部 PG，包含未取到最小值的项。
  std::vector<pg_t> min_last_epoch_clean_pgs;
  // 异步采样存储容量并据此刷新本机满载状态。
  void update_stats();

  // Fullness state, as classic's OSDService::s_names. It is computed on
  // every tick from the store's statfs and from its shards' local full
  // limits, and reported to the monitor (MOSDFull). The monitor then marks
  // this OSD nearfull/backfillfull/full, and marks the pools it serves full.
  // 枚举按严重程度递增，转换为上报标志时依赖这一顺序。
  enum class full_state_t {
    // 无容量限制，需要时向监视器清除旧标志。
    none,
    // 已越过接近满载的预警线。
    nearfull,
    // 已超过回填容量线。
    backfillfull,
    // 已超过地图满载线。
    full,
    // 整体越过保护线或至少一个后端分片已满。
    failsafe,
  };
  /// the state last derived by check_full_status()
  // 本机最近计算的等级，可能领先于监视器发布的标志。
  full_state_t full_state = full_state_t::none;

  /// the name of 'state', for logging
  static std::string_view full_state_name(full_state_t state);

  /**
   * Derive the fullness state from the store's usage, as classic's
   * OSDService::recalc_full_state() does.
   *
   * The thresholds are the osdmap's nearfull, backfillfull and full ratios,
   * and osd_failsafe_full_ratio (read by get_failsafe_full_ratio(), as the
   * store's local full limit is). As in classic, the osdmap ratios take
   * precedence: no threshold is lower than the one before it, and the
   * failsafe ratio is raised to the full ratio if that is higher.
   *
   * \param ratio the used fraction of the whole store (all its shards)
   * \param any_shard_full true if any store shard is past its local full
   *   limit, at which it rejects writes. The state is then 'failsafe',
   *   whatever 'ratio' is.
   */
  // 比较使用率和单分片拒写信号，返回触发的最严重等级。
  full_state_t calc_full_state(double ratio, bool any_shard_full) const;

  /**
   * Called on every tick with the store's statfs: recompute full_state,
   * log the changes (a cluster log error when failsafe engages or
   * disengages), and tell the monitor if its record of this OSD differs
   * (send_full_update()).
   *
   * Does nothing before the OSD has an osdmap.
   */
  // 容量或地图不可用时跳过，否则检查本地等级并尝试上报。
  seastar::future<> check_full_status(store_statfs_t st);

  /**
   * Send the monitor an MOSDFull with the flag that matches full_state
   * (CEPH_OSD_FULL for full and failsafe, CEPH_OSD_BACKFILLFULL,
   * CEPH_OSD_NEARFULL, or none), if the osdmap holds a different one for
   * this OSD. As classic's OSD::send_full_update(), with the comparison of
   * OSDService::need_fullness_update().
   *
   * Only an active (up) OSD sends it. It is sent again on every tick until
   * the osdmap shows the new state.
   */
  // 地图尚未反映目标标志时按轮次重发。
  seastar::future<> send_full_update();

  void check_debug_levels();
  // 为管理器组装统计消息，同时刷新信标使用的清洁下界。
  seastar::future<MessageURef> get_stats() final;

  // AuthHandler methods
  // 解析回调携带的权限，当前实现不向连接写入解析结果。
  void handle_authentication(const EntityName& name,
			     const AuthCapsInfo& caps) final;

  // 各核通过此映射查找 PG 执行核及存储索引。
  seastar::sharded<PGShardMapping> pg_to_shard_mappings;
  // 仅在主核启动，集中保存元数据集合和全局地图等状态。
  seastar::sharded<OSDSingletonState> osd_singleton_state;
  // 每核各有一份运行阶段和等待激活的通知。
  seastar::sharded<OSDState> osd_states;
  // 每个执行核管理自己的 PG、操作登记表和地图门。
  seastar::sharded<ShardServices> shard_services;

  // 主核正在消费的共享地图引用，各 PG 另有推进进度。
  OSDMapService::cached_map_t osdmap;

  // 负责跨核转交操作以及汇总各核的 PG 工作。
  crimson::osd::PGShardManager pg_shard_manager;

  // 按当前放置关系维护本机需要探测的对端。
  std::unique_ptr<Heartbeat> heartbeat;
  // 一轮维护的心跳刷新结束后再按秒安排下一轮。
  seastar::timer<seastar::lowres_clock> tick_timer;
  // 从零向上累计维护轮数，达到周期后归零并发起汇总。
  uint_fast16_t trim_queue_length_countdown = 0;
  /// caching the total snap trim queue length across all PGs,
  /// updated periodically by the tick_timer
  // 缓存主 PG 的待裁剪快照队列长度之和，异步采样间隔内沿用旧值。
  uint64_t snap_trim_queue_total = 0;

  /// the epochs (start, last] asked of the monitor by the pending
  /// purged-snaps request, and when it was (last) sent
  // 保存一次补取的固定边界，使迟到的首发回包也能满足重发。
  struct purged_snaps_request_t {
    // 已覆盖的末版，本次从它的下一版开始。
    epoch_t start = 0;
    // 发起请求时已知的最高版本，重发不会扩大它。
    epoch_t last = 0;
    // 低精度时钟记录最近发送时刻，供三十秒重试判断使用。
    seastar::lowres_clock::time_point sent;
  };
  // 为空表示未登记待匹配的回包。
  std::optional<purged_snaps_request_t> purged_snaps_request;
  // 主核在首次让出执行权前置位，防止重叠扫描。
  bool purged_snaps_scrub_running = false;
  /// held by the purged snaps scrub. Closed (i.e. waited for) before the
  /// PGs are stopped - unlike 'gate', which stop() only waits for after
  /// the PGs are stopped.
  // 独立等待仍需访问 PG 的扫描，停机顺序早于通用任务门。
  seastar::gate purged_snaps_scrub_gate;

  DebugLevelGuard debug_level_guard;

  seastar::timer<seastar::lowres_clock> stats_timer;
  std::vector<ShardServices::shard_stats_t> shard_stats;
  // collect per-shard stats and log reactor utilization; a member coroutine
  // so its captures (this) live in the frame, since it runs as a detached
  // gated task a capturing lambda coroutine would dangle (see report_osd_stats).
  seastar::future<> report_osd_stats();

  // 声明需要动态响应的信标和核查配置。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 调整主核信标周期，并按需向各核广播核查配置变化。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string> &changed) final;

  // admin-socket
  seastar::lw_shared_ptr<crimson::admin::AdminSocket> asok;

public:
  // 在主核接入外部存储和四个通信端，具体启动由独立协程完成。
  OSD(int id, uint32_t nonce,
      seastar::abort_source& abort_source,
      crimson::os::FuturizedStore& store,
      crimson::net::MessengerRef cluster_msgr,
      crimson::net::MessengerRef client_msgr,
      crimson::net::MessengerRef hb_front_msgr,
      crimson::net::MessengerRef hb_back_msgr);
  // 撤销配置观察者，避免配置代理保留悬空指针。
  ~OSD() final;

  // 借用负责 PG 映射和跨核操作的管理器。
  auto &get_pg_shard_manager() {
    return pg_shard_manager;
  }

  // 正常启动打开既有元数据集合并登记其后端。
  seastar::future<> open_meta_coll();
  // 初始化时允许缺少集合，建集合操作随首次超级块写入提交。
  static seastar::future<OSDMeta> open_or_create_meta_coll(
    crimson::os::FuturizedStore &store
  );
  // 初始化存储身份和元数据，退出前停止已启动的存储分片。
  static seastar::future<> mkfs(
    crimson::os::FuturizedStore &store,
    unsigned whoami,
    uuid_d osd_uuid,
    uuid_d cluster_fsid,
    std::string osdspec_affinity);

  // 恢复本地状态并发起上线，等待地图确认后才激活。
  seastar::future<> start();
  // 协调下线并排空在途工作，再卸载存储和释放分片服务。
  seastar::future<> stop();

  void dump_status(Formatter*) const;
  void print(std::ostream&) const;

  /// @return the seq id of the pg stats being sent
  // 触发管理器后台上报并返回本机统计序号。
  seastar::future<uint64_t> send_pg_stats();

  /// fetch the newest osdmap from the mon, and wait until it is
  /// applied by all PGs
  /// @return the epoch of that map
  // 以监视器查询结果为下限等待本核地图门，返回值可能更高。
  seastar::future<epoch_t> wait_for_latest_osdmap();

  // 只返回调用核的服务，目标 PG 可能需要另行跨核查找。
  auto &get_shard_services() {
    return shard_services.local();
  }

private:
  // 校验旧身份或在超级块缺失时创建元数据集合和首个对象。
  static seastar::future<> _write_superblock(
    crimson::os::FuturizedStore &store,
    OSDMeta meta,
    OSDSuperblock superblock);
  // 优先保存显式密钥，缺省时再尝试配置的文件。
  static seastar::future<> _write_key_meta(
    crimson::os::FuturizedStore &store
  );
  // 进入预启动阶段并向监视器取得可用地图区间。
  seastar::future<> start_boot();
  // 按协商所需的特性在每核建立集群通信通道。
  seastar::future<> start_cluster_lanes(uint64_t osd_required);
  // 判断能否立即上线，落后过多时先补订地图。
  seastar::future<> _preboot(version_t oldest_osdmap, version_t newest_osdmap);
  // 发送前复查仍在等待上线，避免重发过期的实例信息。
  seastar::future<> _send_boot();
  // 新监视器会话建立后按运行阶段决定补发内容。
  void on_mon_session_opened();
  // 依次重发服务报告、心跳故障和信标。
  seastar::future<> send_mon_reports_again();
  // 按配置更新放置位置和权重，监视器拒绝时启动失败。
  seastar::future<> _add_me_to_crush();
  // 配置允许时提交设备类别并推导调度器使用的介质类型。
  seastar::future<> _add_device_class();

  // 此处仅声明订阅接口，当前补图调用通过分片服务发起。
  seastar::future<> osdmap_subscribe(version_t epoch, bool force_request);

  seastar::future<> start_asok_admin();

  // 预留的事务写入声明，当前地图路径通过元数据集合写超级块。
  void write_superblock(ceph::os::Transaction& t);
  // 预留的读取声明，启动协程直接等待元数据集合的读取结果。
  seastar::future<> read_superblock();

  // 串行化主核收到的地图批次，锁覆盖提交和消费。
  seastar::future<> handle_osd_map(Ref<MOSDMap> m);
  // 调用方须持有独占锁，缺版时可能只重订而不提交。
  seastar::future<> _handle_osd_map(Ref<MOSDMap> m);
  // 将批量建组通知拆为带历史信息的对等事件。
  seastar::future<> handle_pg_create(crimson::net::ConnectionRef conn,
                                     Ref<MOSDPGCreate2> m);
  // 启动客户端操作，交回其完成信号而非操作编号。
  seastar::future<> handle_osd_op(crimson::net::ConnectionRef conn,
                                  Ref<MOSDOp> m);
  // 将复制写请求交给已有副本 PG。
  seastar::future<> handle_rep_op(crimson::net::ConnectionRef conn,
                                  Ref<MOSDRepOp> m);
  // 将副本确认送回跟踪在途事务的 PG。
  seastar::future<> handle_rep_op_reply(crimson::net::ConnectionRef conn,
                                        Ref<MOSDRepOpReply> m);
  // 把协议消息转换成目标 PG 的对等事件。
  seastar::future<> handle_peering_op(crimson::net::ConnectionRef conn,
                                      Ref<MOSDPeeringOp> m);
  // 并行投递各目标的删除起始事件并汇合结果。
  seastar::future<> handle_pg_remove(crimson::net::ConnectionRef conn,
				     Ref<MOSDPGRemove> m);
  // 把恢复或回填子请求送往已有 PG。
  seastar::future<> handle_recovery_subreq(crimson::net::ConnectionRef conn,
                                           Ref<MOSDFastDispatchOp> m);
  // 校验集群身份后并行发起指定 PG 的核查。
  seastar::future<> handle_scrub_command(crimson::net::ConnectionRef conn,
					 Ref<MOSDScrub2> m);
  // 按消息最低版本和 PG 分片路由副本间核查。
  seastar::future<> handle_scrub_message(crimson::net::ConnectionRef conn,
					 Ref<MOSDFastDispatchOp> m);
  // 仅预停机期间接收显式下线确认。
  seastar::future<> handle_mark_me_down(crimson::net::ConnectionRef conn,
                                        Ref<MOSDMarkMeDown> m);

  // 元数据事务完成后逐版更新分片视图，再按末版决定运行阶段。
  seastar::future<> committed_osd_maps(epoch_t first,
                                       epoch_t last,
                                       Ref<MOSDMap> m);

  // 最低发行版要求变化时写入存储元数据。
  seastar::future<> check_osdmap_features();

  seastar::future<> handle_command(crimson::net::ConnectionRef conn,
                                   Ref<MCommand> m);
  // 将缺失集合与日志更新请求交给目标 PG。
  seastar::future<> handle_update_log_missing(crimson::net::ConnectionRef conn,
                                              Ref<MOSDPGUpdateLogMissing> m);
  // 交回对应的日志更新确认。
  seastar::future<> handle_update_log_missing_reply(
    crimson::net::ConnectionRef conn,
    Ref<MOSDPGUpdateLogMissingReply> m);
  // 将提交进度通知交给复制后端所在的 PG。
  seastar::future<> handle_pg_pct(
    crimson::net::ConnectionRef conn,
    Ref<MOSDPGPCT> m);
  // 纠删码子请求和回复共用入口，启动后不等待操作结束。
  template <class MessageRefT>
  seastar::future<> handle_some_ec_messages(
    crimson::net::ConnectionRef conn,
    MessageRefT&& m);

  std::vector<DaemonHealthMetric> get_health_metrics();

  // 在各核安装可用查询并保存完整的报告限制。
  seastar::future<> set_perf_queries(const ConfigPayload &config_payload);
  seastar::future<MetricPayload> get_perf_reports();
private:
  // 按收包核跟踪后台工作，关闭后等待在途处理链退出。
  crimson::common::gate_per_shard gate;

  // 缓存上次发起写入的最低版本要求，未知值促使首次同步。
  ceph_release_t last_require_osd_release{ceph_release_t::unknown};

  // shared_promise so got_stop_ack() can check available() and stay
  // idempotent: both handle_mark_me_down and committed_osd_maps may
  // fire in the PRESTOP window.
  // 显式下线回包与地图下线通知都可兑现这一个承诺。
  seastar::shared_promise<> stop_acked;
  // 在主核忽略第二次及后续确认。
  void got_stop_ack(const char* from);
  // 在线时限时请求下线，超时仍继续停机。
  seastar::future<> prepare_to_stop();
  // 判断地图中在线状态和两个网络地址是否仍匹配。
  bool should_restart() const;
  // 重设本次上线基准并重新发起协商。
  seastar::future<> restart();
  // 通过外部退出源通知主循环执行关闭流程。
  seastar::future<> shutdown();
  // 从目标和实际服务集合汇总心跳对端。
  seastar::future<> update_heartbeat_peers();
  friend class PGAdvanceMap;

  // --- purged snaps (see osd/purged_snaps.h)

  /// add to 't' the update of the purged_snaps rows with 'new_purged'
  /// (the first update creates the purged_snaps object).
  /// handle_osd_map_lock must be held until 't' is committed.
  // 将已清理区间与旧行合并，调用方在锁内负责提交。
  seastar::future<> record_purged_snaps(
    ceph::os::Transaction& t,
    const ceph::osd::purged_snaps::by_epoch_t& new_purged);

  /// called on every tick: if the purged snaps of some epochs are not
  /// recorded (superblock.purged_snaps_last is behind the current epoch),
  /// ask the monitor for them. A request that is not answered in time is
  /// re-sent. Note that booting does not wait for this.
  // 按缺口与重发间隔决定是否发起后台补取。
  void maybe_get_purged_snaps();
  /// ask the monitor for the purged snaps of the epochs not yet recorded
  // 将请求范围登记在发送之前，重发沿用原上界。
  seastar::future<> get_purged_snaps();
  // 锁内校验回包起点并提交，解锁后继续补取剩余范围。
  seastar::future<> handle_get_purged_snaps_reply(
    Ref<MMonGetPurgedSnapsReply> m);

  /// called on every tick: scrub the purged snaps once per scrub interval
  // 已追上地图且超过随机化间隔时调度一次扫描。
  void maybe_scrub_purged_snaps();

public:
  // 激活期间向监视器报告清洁下界和扫描时间。
  seastar::future<> send_beacon();
  /// find the clones still mapped to purged snaps (in all PGs), and
  /// requeue those snaps for trimming
  // 读取一致的清理索引并让各 PG 重新排队残留快照。
  seastar::future<> scrub_purged_snaps();
  /// forget which purged snaps were recorded: they are all fetched
  /// again from the monitor (see maybe_get_purged_snaps())
  // 把连续进度归零以重新补取，保留现有区间行。
  seastar::future<> reset_purged_snaps_last();
  seastar::future<double> run_bench(int64_t count,
    int64_t bsize,
    int64_t osize,
    int64_t onum);

private:
  // 将本机日志通道接入监视器会话。
  LogClient log_client;
  // 持有集群日志通道，供容量保护变化等事件上报。
  LogChannelRef clog;
};

inline std::ostream& operator<<(std::ostream& out, const OSD& osd) {
  osd.print(out);
  return out;
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::OSD> : fmt::ostream_formatter {};
#endif
