// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <memory>
#include <optional>

#include <boost/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics.hh>

#include "include/common_fwd.h"
#include "osd_operation.h"
#include "osd/osd_types_fmt.h"
#include "msg/MessageRef.h"
#include "crimson/common/exception.h"
#include "crimson/common/shared_lru.h"
#include "crimson/os/futurized_collection.h"
#include "osd/PeeringState.h"
#include "crimson/common/log.h"
#include "crimson/osd/heartbeat.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_meta.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/state.h"
#include "crimson/osd/scrub/scrub_scheduler.h"
#include "common/AsyncReserver.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "mgr/OSDPerfMetricTypes.h"
#include "osd/ECExtentCache.h"

namespace crimson::mgr {
  class Client;
}

namespace crimson::mon {
  class Client;
}

namespace crimson::os {
  class FuturizedStore;
}

class OSDMap;
class PeeringCtx;
class BufferedRecoveryMessages;

namespace crimson::osd {

class PGShardManager;

/**
 * PerShardState
 *
 * Per-shard state holding instances local to each shard.
 */
// 本核 PG、操作和地图视图的共同归属点，跨核请求须先切换到对应实例。
class PerShardState {
  friend class ShardServices;
  friend class PGShardManager;
  friend class OSD;
  // 可由不同核持有的地图引用，用于当前版本和跨核返回。
  using cached_map_t = OSDMapService::cached_map_t;
  // 仅在缓存所属核管理引用计数的地图类型。
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  // 固定构造时的反应器编号，后续断言只检查归属，不提供跨核互斥。
  const core_id_t core = seastar::this_shard_id();
#define assert_core() ceph_assert(seastar::this_shard_id() == core);

  // 本进程的 OSD 编号，各执行核共享这个集群身份。
  const int whoami;
  // 保存后端及实际存储核，具体集合所在的索引按 PG 补入。
  crimson::os::BackendStore b_store;
  // 供本核 PG 调用依赖 Ceph 上下文的公共代码。
  crimson::common::CephContext cct;

  // This is an extent cache for the erasure coding. Specifically, this acts as
  // a least-recently-used cache invalidator, allowing for cache shards to last
  // longer than the most recent IO in each object.
  // Declared before pg_map and registry, which can drop the last PG ref:
  // ~ECExtentCache() uses it. See: https://tracker.ceph.com/issues/84446
  // 逆序析构时此淘汰表须晚于可能释放最后一个 PG 引用的成员销毁。
  ECExtentCache::LRU ec_extent_cache_lru;

  // 借用本分片的 OSD 生命周期状态，供请求等待活跃和巡检判断停机。
  OSDState &osd_state;
  // 在查找 PG 路由前等待所需地图版本，广播路径在各核推进后才放行。
  OSD_OSDMapGate osdmap_gate;

  // 客户端类别的分片流水线，实际等 PG 的顺序还由 PGMap 按 PG 管理。
  PerShardPipeline client_request_pipeline;
  // 对等请求在此串行进入可创建 PG 的阶段。
  PerShardPipeline peering_request_pipeline;
  // 复制请求使用单独的分片阶段，与对等请求分开排队。
  PerShardPipeline replicated_request_pipeline;

  // 借用 OSD 级操作计数器，生命周期由外部管理。
  PerfCounters *perf = nullptr;
  // 供对等状态机记录恢复状态开销的计数器。
  PerfCounters *recoverystate_perf = nullptr;

  // 读取集群允许裁剪到的版本边界，返回引用随本地超级块更新。
  const epoch_t& get_osdmap_tlb() {
    return per_shard_superblock.cluster_osdmap_trim_lower_bound;
  }

  // the epochs of the osdmaps in the store. There may be gaps in them: see
  // OSD::_handle_osd_map()
  // 返回本地留存地图的区间副本，不能用首尾版本推断中间都存在。
  interval_set<epoch_t> get_stored_osdmap_epochs() const {
    return per_shard_superblock.get_maps();
  }

  // Op Management
  // 跟踪归本核执行的操作，跨核移交时由分片管理器切换登记。
  OSDOperationRegistry registry;
  // 本核调度器控制前后台操作准入及并发名额。
  OperationThrottler throttler;

  seastar::future<> dump_ops_in_flight(Formatter *f) const;

  // 本次上线对应的地图版本，初值零表示尚未写入。
  epoch_t up_epoch = 0;
  // 本核已安装的当前地图，PG 自己推进到的版本可能落后。
  OSDMapService::cached_map_t osdmap;
  // 只在所属核借用当前引用，需要跨等待点固定版本时应另持副本。
  const auto &get_osdmap() const {
    assert_core();
    return osdmap;
  }
  // 用广播来的引用替换当前视图，已有 PG 的推进另行调度。
  void update_map(OSDMapService::cached_map_t new_osdmap) {
    assert_core();
    osdmap = std::move(new_osdmap);
  }
  // 保存上线版本供后续请求区分本次运行与旧实例。
  void set_up_epoch(epoch_t epoch) {
    assert_core();
    up_epoch = epoch;
  }

  // prevent creating new osd operations when system is shutting down,
  // this is necessary because there are chances that a new operation
  // is created, after the interruption of all ongoing operations, and
  // creats and waits on a new and may-never-resolve future, in which
  // case the shutdown may never succeed.
  // 只封住本地操作启动入口，与 OSD 整体停止状态分开维护。
  bool stopping = false;
  // 先阻止补建操作，再按限流器、注册表的顺序停止。
  seastar::future<> stop_registry() {
    assert_core();
    auto& logger = crimson::get_logger(ceph_subsys_osd);
    logger.info("PerShardState::{}", __func__);
    // 在首次异步等待前关闭入口，防止清理期间出现新的等待者。
    stopping = true;

    // First throttler stop and then call registry stop
    // 限流器先唤醒后台循环并中止待调度请求，结束后再清理注册表。
    return throttler.stop().then([this, &logger] {
      logger.debug("Throttler stopped for shard {}", seastar::this_shard_id());
      // 将注册表的停止结果交给分片管理器等待。
      return registry.stop();
    });
  }

  // PGMap state
  // 按含分片号的 PG 标识管理已发布实例和未完成的创建等待。
  PGMap pg_map;

  // 等待本核当前登记的所有 PG 停止。
  seastar::future<> stop_pgs();
  // 仅返回已发布统计的主 PG，供主核按逻辑 PG 合并。
  std::map<pg_t, pg_stat_t> get_pg_stats();
  // 为本地各 PG 发起到指定版本的推进并汇合执行结果。
  seastar::future<> broadcast_map_to_pgs(
    ShardServices &shard_services,
    epoch_t epoch);

  // 立即查找本核实例，查不到时返回空引用。
  Ref<PG> get_pg(spg_t pgid);
  // 同步遍历当前表，回调应在本核使用传入的标识和引用。
  template <typename F>
  void for_each_pg(F &&f) const {
    assert_core();
    // 各条目只调用一次，遍历本身不会等待回调返回的异步任务。
    for (auto &pg : pg_map.get_pgs()) {
      std::invoke(f, pg.first, pg.second);
    }
  }

  // 在本核登记普通操作，分别交出操作引用和启动链的完成结果。
  template <typename T, typename... Args>
  auto start_operation(Args&&... args) {
    assert_core();
    // 停机标志已置位时同步抛错，避免注册一个无法再被唤醒的操作。
    if (__builtin_expect(stopping, false)) {
      throw crimson::common::system_shutdown_exception();
    }
    // 先登记再让出执行权，调用方可在真正启动前取得操作引用。
    auto op = registry.create_operation<T>(std::forward<Args>(args)...);
    crimson::get_logger(ceph_subsys_osd).info(
      "PerShardState::{}, {}", __func__, *op);
    // 让出当前反应器执行机会后才调用操作入口。
    auto fut = seastar::yield().then([op] {
      // 启动后继续持有引用直到成功或异常收尾，避免仅靠调度回调保活。
      return op->start().finally([op /* by copy */] {
	// ensure the op's lifetime is appropriate. It is not enough to
	// guarantee it's alive at the scheduling stages (i.e. `then()`
	// calling) but also during the actual execution (i.e. when passed
	// lambdas are actually run).
      });
    });
    // 第一项供追踪操作，等待第二项才能观察启动链结果。
    return std::make_pair(std::move(op), std::move(fut));
  }

  // 在调用方的中断上下文中调度操作，例如由 PG 发起的快照清理。
  template <typename InterruptorT, typename T, typename... Args>
  auto start_operation_may_interrupt(Args&&... args) {
    assert_core();
    // 停机拒绝发生在登记之前，与让出后检查到的中断分开。
    if (__builtin_expect(stopping, false)) {
      throw crimson::common::system_shutdown_exception();
    }
    // 创建并登记本核运行的实例，让中断检查前也有有效引用。
    auto op = registry.create_operation<T>(std::forward<Args>(args)...);
    crimson::get_logger(ceph_subsys_osd).info(
      "PerShardState::{}, {}", __func__, *op);
    // 把让出执行权的等待纳入中断检查，恢复时可能跳过启动回调。
    auto fut = InterruptorT::make_interruptible(
      seastar::yield()
    ).then_interruptible([op] {
      // 一旦进入启动分支就持有引用到异步链结束，包括失败路径。
      return op->start().finally([op /* by copy */] {
	// ensure the op's lifetime is appropriate. It is not enough to
	// guarantee it's alive at the scheduling stages (i.e. `then()`
	// calling) but also during the actual execution (i.e. when passed
	// lambdas are actually run).
      });
    });
    // 调用者通过第二项接续可中断等待，第一项仍是操作引用。
    return std::make_pair(std::move(op), std::move(fut));
  }

  // tids for ops i issue, prefixed with core id to ensure uniqueness
  // 初值高八位取自核号，低位供本核发起的操作递增使用。
  ceph_tid_t next_tid;
  // 在本核取号后递增，无需向主核逐次申请。
  ceph_tid_t get_tid() {
    assert_core();
    return next_tid++;
  }

  // 为同一对端返回共享的心跳时间记录。
  HeartbeatStampsRef get_hb_stamps(int peer);
  // 以对端 OSD 编号为键，让本核不同 PG 复用时间样本。
  std::map<int, HeartbeatStampsRef> heartbeat_stamps;

  // 替换本核超级块副本，不负责写入存储。
  seastar::future<> update_shard_superblock(OSDSuperblock superblock);

  // Time state
  // 固定单调时钟基点，避免墙上时间调整影响经过时长。
  const ceph::mono_time startup_time;
  // 返回相对启动时刻的有符号时长，供对等租约计算。
  ceph::signedspan get_mnow() const {
    assert_core();
    return ceph::mono_clock::now() - startup_time;
  }

  // 保存最近分发的超级块，提供地图留存范围和裁剪下界。
  OSDSuperblock per_shard_superblock;
  std::list<OSDPerfMetricQuery> m_perf_queries;
  std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> m_perf_limits;

public:
  // 由分片服务注入 OSD 身份、共用计数器、后端和本核生命周期状态。
  PerShardState(
    int whoami,
    PerfCounters *perf,
    PerfCounters *recoverystate_perf,
    crimson::os::FuturizedStore &store,
    OSDState& osd_state);

  // 介质类型确定后再建立本核调度器。
  void initialize_scheduler(CephContext* cct, bool is_rotational) {
    // 结合是否为旋转介质、本地配置及 OSD 编号设置调度参数。
    throttler.initialize_scheduler(cct, crimson::common::local_conf(), is_rotational, whoami);
    // 初始化结束才开始调度等待中的操作。
    throttler.start();
 }

};

/**
 * OSDSingletonState
 *
 * OSD-wide singleton holding instances that need to be accessible
 * from all PGs.
 */
// 主核集中维护跨 PG 共享的地图、监视器报告和资源预约。
class OSDSingletonState : public md_config_obs_t {
  friend class ShardServices;
  friend class PGShardManager;
  friend class OSD;
  // 当前视图需要能向其他核共享，历史缓存内部使用下方的本地引用。
  using cached_map_t = OSDMapService::cached_map_t;
  // 缓存内的解码对象由主核持有并管理引用计数。
  using local_cached_map_t = OSDMapService::local_cached_map_t;
  // 增量读取沿用存储层的错误集合，组包时可统一改读全图。
  using read_errorator = crimson::os::FuturizedStore::Shard::read_errorator;

public:
  // 借用 OSD 已建立的两类通信实例以及监视器和管理器客户端。
  OSDSingletonState(
    int whoami,
    crimson::net::Messenger &cluster_msgr,
    crimson::net::Messenger &public_msgr,
    crimson::mon::Client &monc,
    crimson::mgr::Client &mgrc);

private:
  // 本 OSD 的集群编号，用来查询自身的存活版本。
  const int whoami;

  // 为全局预约器和计数器提供共同上下文。
  crimson::common::CephContext cct;
  // 由单例构造并供各分片借用的 OSD 操作计数器。
  PerfCounters *perf = nullptr;
  // 恢复状态计数与普通操作分开登记。
  PerfCounters *recoverystate_perf = nullptr;

  // 按版本共享已解码地图，缓存下界也约束磁盘裁剪。
  SharedLRU<epoch_t, OSDMap> osdmaps;
  // 完整编码供历史地图解码、增量重建和网络分享复用。
  SimpleLRU<epoch_t, bufferlist, false> map_bl_cache;
  // 同版本的增量单独缓存，缺失时分享路径可改用完整编码。
  SimpleLRU<epoch_t, bufferlist, false> inc_map_bl_cache;

  // 主核用于检查对端状态和生成报告的当前版本。
  cached_map_t osdmap;
  // 借用主核当前引用，按值接收可固定本次检查的版本。
  cached_map_t &get_osdmap() { return osdmap; }
  // 主核替换当前地图，各分片视图另行分发。
  void update_map(cached_map_t new_osdmap) {
    osdmap = std::move(new_osdmap);
  }

  // 集群网实例负责主核代发和向其他 OSD 分享地图。
  crimson::net::Messenger &cluster_msgr;
  // 保留面向公共网络的通信实例引用。
  crimson::net::Messenger &public_msgr;

  // 依据消息起始版本过滤已经重启或下线的对端。
  seastar::future<> send_to_osd(int peer, MessageURef m, epoch_t from_epoch);

  // 统一持有订阅和发送 PG 状态报告所需的监视器客户端引用。
  crimson::mon::Client &monc;
  // 从指定版本请求一次地图，强制标志允许订阅未变时仍续订。
  seastar::future<> osdmap_subscribe(version_t epoch, bool force_request);

  // 借用 OSD 连接管理器的客户端。
  crimson::mgr::Client &mgrc;

  // 最近一次汇总的 OSD 状态，包括容量和心跳对端。
  osd_stat_t osd_stat;
  // 每次更新递增的三十二位计数，组成报告序号低半部。
  uint32_t osd_stat_seq = 0;
  // 按值返回快照，避免调用者持有可变的单例字段。
  osd_stat_t get_osd_stat() {
    return osd_stat;
  }
  // 按上线版本、当前心跳对端和存储容量刷新报告。
  void update_osd_stat(
    epoch_t up_epoch,
    const Heartbeat::osds_t& peers,
    const store_statfs_t& st);
  // 每次确认一处分片修复时累计到 OSD 统计。
  void inc_osd_stat_repaired() {
    osd_stat.num_shards_repaired++;
  }

  // 元数据集合就绪后才创建的访问器，管理地图、超级块和池末次信息。
  std::unique_ptr<OSDMeta> meta_coll;
  // 用调用者打开的集合等参数建立主核元数据访问入口。
  template <typename... Args>
  void init_meta_coll(Args&&... args) {
    meta_coll = std::make_unique<OSDMeta>(std::forward<Args>(args)...);
  }
  // 访问前必须已完成初始化，不能在此隐式创建集合。
  OSDMeta &get_meta_coll() {
    assert(meta_coll);
    return *meta_coll;
  }

  // 主核保存的超级块副本，记录历史地图边界。
  OSDSuperblock superblock;
  // 安装外层给出的副本，写盘由外层事务负责。
  void set_singleton_superblock(OSDSuperblock _superblock) {
    superblock = std::move(_superblock);
  }

  // 构造一批地图编码，实际覆盖范围受裁剪边界和消息预算限制。
  seastar::future<MURef<MOSDMap>> build_incremental_map_msg(
    epoch_t first,
    epoch_t last);

  // 借用现有连接发送，连接须存活到组包和发送结束。
  seastar::future<> send_incremental_map(
    crimson::net::Connection &conn,
    epoch_t first);

  // 按目标 OSD 查址并分享地图，目标下线时跳过。
  seastar::future<> send_incremental_map_to_osd(int osd, epoch_t first);

  // 地图已无池定义时读取删除前保存的池配置、名称和纠删码参数。
  auto get_pool_info(int64_t poolid) {
    return get_meta_coll().load_final_pool_info(poolid);
  }

  // global pg temp state
  // 一项临时布局请求对应一个逻辑 PG。
  struct pg_temp_t {
    // 希望监视器采用的有序 acting 成员列表。
    std::vector<int> acting;
    // 强制请求可以绕过与待确认布局相同的去重判断。
    bool forced = false;
  };
  // 尚待组包的布局，以 PG 为键合并本轮变更。
  std::map<pg_t, pg_temp_t> pg_temp_wanted;
  // 已进入发送流程的记录，用于去重和新会话重发，不代表监视器确认。
  std::map<pg_t, pg_temp_t> pg_temp_pending;
  friend std::ostream& operator<<(std::ostream&, const pg_temp_t&);

  // 根据已发记录和强制标志决定是否更新待发请求。
  void queue_want_pg_temp(pg_t pgid, const std::vector<int>& want,
			  bool forced = false);
  // 同时撤销该 PG 的待发及重发记录。
  void remove_want_pg_temp(pg_t pgid);
  // 监视器重连时把旧请求并回待发队列，冲突时保留待发值。
  void requeue_pg_temp();

  // 报告一个 PG 对应的迁移目标池。
  seastar::future<> send_pg_migrated_pool(int64_t migration_target, pg_t pgid);

  // 按强制与普通两类分别组包并等待发送。
  seastar::future<> send_pg_temp();

  // 保留仍可能需要重报创建完成的逻辑 PG。
  std::set<pg_t> pg_created;
  // 登记并报告单个新建 PG。
  seastar::future<> send_pg_created(pg_t pgid);
  // 按保留集合重发创建通知。
  seastar::future<> send_pg_created();
  // 池消失或退出初始创建后停止重报。
  void prune_pg_created();

  // 将预约器的通知直接交给上下文，跨核转交由包装回调负责。
  struct DirectFinisher {
    // 预约器先登记在用项，再同步触发包装回调，原核通知另行调度。
    void queue(Context *c) {
      c->complete(0);
    }
  } finisher;
  // 本 OSD 主动发起恢复所用的全局名额，按含分片号的 PG 标识登记。
  AsyncReserver<spg_t, DirectFinisher> local_reserver;
  // 为其他 OSD 提供恢复的名额与本地主导的恢复分开计算。
  AsyncReserver<spg_t, DirectFinisher> remote_reserver;
  // 限制同时清理快照的 PG 数。
  AsyncReserver<spg_t, DirectFinisher> snap_reserver;
  // 各核巡检共同竞争此预约器的名额。
  AsyncReserver<spg_t, DirectFinisher> scrub_reserver;

  // 各 PG 请求的最高存活版本，零表示尚无更高需求。
  epoch_t up_thru_wanted = 0;
  // 仅对超过历史需求且地图尚未满足的版本发送存活报告。
  seastar::future<> send_alive(epoch_t want);
  /// send again the reports to the mon that are sent only once
  // 监视器重新建立会话后按当前状态补发一次性报告。
  seastar::future<> send_reports_again();

  // 声明需要动态跟踪的并发上限和恢复优先级配置。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 只更新受本轮配置变更影响的预约条件。
  void handle_conf_change(
    const ConfigProxy& conf,
    const std::set <std::string> &changed) final;

  // 获取主核本地共享引用，跨核返回前还需包装。
  seastar::future<local_cached_map_t> get_local_map(epoch_t e);
  // 解码成独占对象，允许应用增量而不改动共享历史版本。
  seastar::future<std::unique_ptr<OSDMap>> load_map(epoch_t e);
  // 按版本读取完整地图的编码缓冲。
  seastar::future<bufferlist> load_map_bl(epoch_t e);
  // 读取增量时保留类型化错误，交由批量加载路径决定回退。
  read_errorator::future<ceph::bufferlist> load_inc_map_bl(epoch_t e);
  // 按闭区间加载带编码类型的版本表，优先增量。
  seastar::future<OSDMapService::bls_map_t>
  load_map_bls(epoch_t first, epoch_t last);
  // 完整编码写入传入的事务并更新缓存。
  void store_map_bl(ceph::os::Transaction& t,
                    epoch_t e, bufferlist&& bl);
  // 增量编码写入独立对象，提交权仍归事务调用者。
  void store_inc_map_bl(ceph::os::Transaction& t,
                    epoch_t e, bufferlist&& bl);
  /// store the maps of 'm' (from 'start'), and collect the snaps they
  /// report as newly purged into 'new_purged'
  // 顺序追加地图写操作，返回本批新清理的快照信息供外层检查连续性。
  seastar::future<> store_maps(
    ceph::os::Transaction& t,
    epoch_t start,
    Ref<MOSDMap> m,
    ceph::osd::purged_snaps::by_epoch_t& new_purged);
  // 同时更新事务和传入的版本集合，保留仍可能被 PG 使用的地图。
  void trim_maps(ceph::os::Transaction& t, OSDSuperblock& superblock);

  // -- PG merging --
  // 以源 PG 为键记录其可合并版本。
  std::map<pg_t, eversion_t> ready_to_merge_source;
  // 目标值依次保存版本、上次启动和上次干净的地图版本。
  std::map<pg_t,std::tuple<eversion_t,epoch_t,epoch_t>> ready_to_merge_target;
  // 明确否决合并的源可单独触发报告。
  std::set<pg_t> not_ready_to_merge_source;
  // 目标否决按目标索引，值指向应上报给监视器的源。
  std::map<pg_t,pg_t> not_ready_to_merge_target;
  // 肯定与否定消息都按源去重，发送前就登记。
  std::set<pg_t> sent_ready_to_merge_source;
  // 已请求或已确认禁止合并的池，避免每个跨核源重复报告。
  std::set<int64_t> pools_merge_stopped_reported;
  // 登记源版本并尝试匹配其父 PG。
  seastar::future<> set_ready_to_merge_source(pg_t pgid,
                                 eversion_t version);
  // 登记目标历史，重新检查等待该目标的各源。
  seastar::future<> set_ready_to_merge_target(pg_t pgid,
                                 eversion_t version,
                                 epoch_t last_epoch_started,
                                 epoch_t last_epoch_clean);
  // 源未就绪时无需先取得目标版本。
  seastar::future<> set_not_ready_to_merge_source(pg_t source);
  // 指定目标否决涉及的源，报告仍以源为键。
  seastar::future<> set_not_ready_to_merge_target(pg_t target, pg_t source);
  // 清掉以该 PG 为键的就绪、否决及发送记录。
  void clear_ready_to_merge(pg_t pgid);
  // 优先收集否决，再为两端都就绪的源生成消息。
  seastar::future<> send_ready_to_merge();
  // 为跨核冲突向监视器请求关闭整个池的合并。
  seastar::future<> send_stop_pool_pg_merge(int64_t pool, pg_t pgid);
  // 仅清发送标记，保留配对信息供重发。
  void clear_sent_ready_to_merge();
  // 池删除或重新允许合并后释放池级去重记录。
  void prune_pools_merge_stopped_reported();
  // 根据当前地图移除已经不存在的源 PG 的发送标记。
  void prune_sent_ready_to_merge();
};

/**
 * Represents services available to each PG
 */
// 向 PG 提供本核服务和主核代理，调用者按接口选择直接访问或异步移交。
class ShardServices : public OSDMapService,
                      public seastar::peering_sharded_service<ShardServices> {
  friend class PGShardManager;
  friend class OSD;
  // PG 可以持有的跨核共享地图句柄。
  using cached_map_t = OSDMapService::cached_map_t;
  // 主核缓存内部的本地引用，跨核前须交给外部指针管理。
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  // 与此服务实例同核构造，本地 PG 查找无需跨核调用。
  PerShardState local_state;
  // 经分片容器定位只在主核使用的 OSD 级状态。
  seastar::sharded<OSDSingletonState> &osd_singleton_state;
  // 将含分片号的 PG 标识映射到执行核及存储索引。
  PGShardMapping& pg_to_shard_mapping;
  // 保存后端分片数，执行核数与这个数量可以不同。
  uint32_t store_shard_nums = 0;

  // 低分辨率定时器按秒触发本核的巡检准备。
  seastar::timer<seastar::lowres_clock> scrub_timer;
  /// Keeps prepare_scrub() alive across stop(): it is a coroutine capturing
  /// this and suspending on cross-shard calls, so the timer alone cannot
  /// guarantee it has finished before *this is destroyed.
  // 在途准备协程跨核挂起时仍持有门闩，停止时据此等待它们退出。
  seastar::gate scrub_gate;
  // 本核选择待巡检 PG，跨核额度由单例预约器统一管理。
  ScrubScheduler scrub_scheduler;

  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_local{};
  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_remote{};
  std::array<uint64_t,
    static_cast<size_t>(OperationTypeCode::last_op)> pg_op_shard_executed{};
  // 每次进入 PG 处理都独立计数，旧实例中断收尾与新实例重排可能交错。
  int64_t client_ops_in_flight = 0;
  seastar::metrics::metric_groups metrics;
  void register_metrics();

  // This reactor's own cluster messenger. send_to_osd() sends on it
  // instead of on reactor 0's.
  // 本核独立的集群通信实例，未建立时可由主核代发。
  crimson::net::MessengerRef cluster_lane_msgr;

  // 把函数和参数交到主核执行，调用方通过返回值等待结果或异常。
  template <typename F, typename... Args>
  auto with_singleton(F &&f, Args&&... args) {
    // 在单例所在核访问共享表，调用核不直接解引用其内部状态。
    return osd_singleton_state.invoke_on(
      PRIMARY_CORE,
      std::forward<F>(f),
      std::forward<Args>(args)...
    );
  }
  // 读全局恢复状态后尝试本核调度，定时器通过门闩跟踪此过程。
  seastar::future<> prepare_scrub();

public:
  /**
   * singleton_orderer_t
   *
   * schedule_for_singleton/run_orderer allows users to queue a sequence
   * of operations on the OSDSingleton instance and run them as an ordered
   * batch.  The user may rely on operations being completed in the order
   * submitted.
   *
   * Generally, users will declare a singleton_orderer_t instance, pass it
   * by reference to ShardServices methods implemented with
   * schedule_for_singleton or the QUEUE_FOR_OSD_SINGLETON_* macros,
   * and finally call run_orderer to submit the batch.
   */
  // PG 在一次对等处理期间积累的主核调用批次，顺序保证限于本批。
  struct singleton_orderer_t {
    // 每个队列项接收主核单例并返回自身的完成信号。
    using remote_func_t = std::function<seastar::future<>(OSDSingletonState&)>;
    // 追加次序就是执行次序，批次交出前不会调用这些函数。
    std::vector<remote_func_t> queue;

    // 每轮对等处理可从空批次开始收集动作。
    singleton_orderer_t() = default;
    // 允许把待执行队列整体移交给主核。
    singleton_orderer_t(singleton_orderer_t &&) = default;
    singleton_orderer_t &operator=(singleton_orderer_t &&) = default;

    // 禁止复制，避免同一组预约或撤销被重复执行。
    singleton_orderer_t(const singleton_orderer_t &) = delete;
    singleton_orderer_t &operator=(const singleton_orderer_t &) = delete;
  };

  // 消费整个批次，逐项等待完成后才在主核执行下一项。
  seastar::future<> run_orderer(singleton_orderer_t &&orderer) {
    // 只跨核提交一次，批内操作都使用同一个单例。
    return with_singleton([](auto &singleton, auto &&orderer) {
      // 异步遍历结束前保留队列和其中捕获的参数。
      return seastar::do_with(
	std::move(orderer),
	[&singleton](auto &orderer) {
	  // 前一项失败会使顺序遍历失败，后面的动作不会继续执行。
	  return seastar::do_for_each(
	    orderer.queue,
	    [&singleton](auto &func) {
	      // 返回当前调用的完成信号，不把函数已调用视为执行结束。
	      return std::invoke(func, singleton);
	    });
	});
    }, std::move(orderer));
  }

private:
  // 将函数和调用参数保存到本批队尾，实际执行要等 run_orderer。
  template <typename F, typename... Args>
  void schedule_for_singleton(
    singleton_orderer_t &orderer, F &&f, Args&&... args) {
    // 此处只追加闭包，构造队列时不会访问主核状态。
    orderer.queue.push_back(
      [f=std::forward<F>(f),
       // 以元组保存延迟调用所需的参数，显式引用仍须由调用者保证存活。
       args=std::make_tuple(
	 std::forward<Args>(args)...)](OSDSingletonState &state) -> seastar::future<> {
	// 将同步返回和异步返回统一成可供顺序遍历等待的结果。
	return seastar::futurize_apply<>(
	  std::move(f),
	  // 在执行时补入单例引用并消费已保存的参数。
	  std::tuple_cat(std::make_tuple(std::ref(state)), std::move(args)));
      });
  }

// 只读转发直接调用本核成员，保持调用入口的常量限定。
#define FORWARD_CONST(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) const {			\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

// 普通转发保留实参的值类别，不额外安排跨核任务。
#define FORWARD(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) {				\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

// 将同名方法绑定到此服务拥有的本核状态。
#define FORWARD_TO_LOCAL(METHOD) FORWARD(METHOD, METHOD, local_state)
#define FORWARD_TO_LOCAL_CONST(METHOD) FORWARD_CONST(	\
    METHOD, METHOD, local_state)			\

// 单例转发立即提交到主核，调用方可等待返回的异步结果。
#define FORWARD_TO_OSD_SINGLETON_TARGET(METHOD, TARGET)		\
  template <typename... Args>					\
  auto METHOD(Args&&... args) {				        \
    return with_singleton(                                      \
      [](auto &local_state, auto&&... args) {                   \
        return local_state.TARGET(                              \
	  std::forward<decltype(args)>(args)...);		\
      }, std::forward<Args>(args)...);				\
  }
#define FORWARD_TO_OSD_SINGLETON(METHOD) \
  FORWARD_TO_OSD_SINGLETON_TARGET(METHOD, METHOD)

// 排队版本只记录动作，随后由 PG 在提交批次时统一移交。
#define QUEUE_FOR_OSD_SINGLETON_TARGET(METHOD, TARGET)			\
  template <typename... Args>						\
  auto METHOD(singleton_orderer_t &orderer, Args&&... args) {		\
    return schedule_for_singleton(					\
      orderer,								\
      [](auto &local_state, auto&&... args) {				\
        return local_state.TARGET(					\
	  std::forward<decltype(args)>(args)...);			\
      }, std::forward<Args>(args)...);					\
  }
#define QUEUE_FOR_OSD_SINGLETON(METHOD) \
  QUEUE_FOR_OSD_SINGLETON_TARGET(METHOD, METHOD)

public:
  // 为每个执行核创建服务实例，接入路由表并启动周期巡检。
  template <typename... PSSArgs>
  ShardServices(
    seastar::sharded<OSDSingletonState> &osd_singleton_state,
    PGShardMapping& pg_to_shard_mapping,
    uint32_t store_shard_nums,
    PSSArgs&&... args)
    // 先构造分片状态，再保留共享服务和映射的访问入口。
    : local_state(std::forward<PSSArgs>(args)...),
      osd_singleton_state(osd_singleton_state),
      pg_to_shard_mapping(pg_to_shard_mapping),
      store_shard_nums(store_shard_nums),
      // 定时回调捕获当前实例，停止时必须同时处理定时器和已启动的协程。
      scrub_timer{[this] {
        // 关闭开始后不再接纳新的准备任务。
        if (!scrub_gate.is_closed()) {
          // 让门闩持有异步工作直到结束，定时器自身无需等待跨核查询。
          std::ignore = seastar::with_gate(scrub_gate, [this] {
            return prepare_scrub();
          // 本轮异常在定时回调处消费，后续时钟周期仍可重试。
          }).handle_exception([](std::exception_ptr) {
            // gate closed underneath us, or prepare_scrub() failed; the next
            // tick retries.  Consumed so it is not reported as an ignored
            // exceptional future.
          });
        }
        // 以秒为单位重新设定下一次触发，不等待上一轮巡检准备结束。
        scrub_timer.arm(std::chrono::seconds(SCRUB_TICK_INTERVAL));
      }},
      scrub_scheduler(*this) {
        // 调度器构造完毕后才安排第一次触发。
        scrub_timer.arm(std::chrono::seconds(SCRUB_TICK_INTERVAL));
        register_metrics();
  }
  /// Called by seastar::sharded<ShardServices>::stop() before the instances
  /// are destroyed, so an in-flight prepare_scrub() cannot resume into a
  /// destroyed ShardServices.
  // 先取消未来触发，再等所有已进入门闩的准备任务结束。
  seastar::future<> stop() {
    // 取消定时器无法撤回已经挂起的协程。
    scrub_timer.cancel();
    // 返回关闭结果，使外层等到在途任务全部离开才销毁服务。
    return scrub_gate.close();
  }
  // 析构时取消剩余定时事件，异步排空依赖此前的 stop。
  ~ShardServices() {
    scrub_timer.cancel();
  }
  // 仅向本核 PG 暴露本地巡检调度器。
  ScrubScheduler &get_scrub_scheduler() {
    return scrub_scheduler;
  }
  // 汇总所有分片各自记录的巡检数。
  seastar::future<int> get_scrubs_total() const {
    // 在各调度器所属核取值，以零为起点相加。
    return container().map_reduce0(
      [] (auto &s) {
        return s.scrub_scheduler.get_scrubs_local();
      },
      0,
      [](auto a, auto b) { return a + b; }
    );
  }

  // 通过本核或主核通道发往对端，版本过旧时允许丢弃并正常完成。
  seastar::future<> send_to_osd(int peer, MessageURef m, epoch_t from_epoch);

  // 配置本核集群地址、协议特性和认证分派，等待绑定启动完成。
  seastar::future<> start_cluster_lane(
    uint32_t nonce,
    entity_addrvec_t addrs,
    uint64_t osd_required,
    crimson::net::Dispatcher &dispatcher,
    crimson::auth::AuthClient *auth_client,
    crimson::auth::AuthServer *auth_server);
  // 对已启用的本核通道发出同步停止调用。
  void stop_cluster_lane();
  // 等待独立通道异步关闭结束。
  seastar::future<> shutdown_cluster_lane();
  // 按对端地址断开本通道上的所有相关端口。
  seastar::future<> mark_down_cluster_lane(entity_addr_t addr);

  // 客户端请求进入一次 PG 处理实例时在执行核记账。
  void client_op_started() {
    ++client_ops_in_flight;
  }
  // 正常和中断路径都在收尾时减一，这一步不负责完成客户端应答。
  void client_op_finished() {
    --client_ops_in_flight;
  }

  // 为指定存储索引生成后端描述，保留数据实际所在核。
  crimson::os::BackendStore get_store(store_index_t store_index) const {
    // 复制本核模板再填写索引，避免不同 PG 相互覆盖。
    auto store = local_state.b_store;
    store.store_index = store_index;
    return store;
  }

  // Fullness when this reactor hosts the store. nullopt when the store
  // lives on another reactor: the local SeaStore shard is inactive, and
  // get_sharded_store() would abort. Call is_storage_full() for that case.
  // 空值表示需跨核查询，不能解释为存储仍有空间。
  std::optional<bool> resident_storage_full(store_index_t store_index) const;
  // Fullness of the store that holds this PG's data. May submit to the
  // owning reactor.
  // 异步取实际后端的容量状态，允许 PG 执行核与存储核不同。
  seastar::future<bool> is_storage_full(store_index_t store_index) const;

  /// the OSD is shutting down
  // 查询 OSD 整体状态，用于长循环在下一轮前停止。
  bool is_stopping() const {
    return local_state.osd_state.is_stopping();
  }

  /**
   * scan the snap-mappers of the local active primary PGs for clones
   * still mapped to purged snaps, and requeue those snaps for trimming.
   * \returns the number of (PG, snap) pairs requeued
   */
  // 返回已重新排队的 PG 与快照组合数，删除完成另由清理流程跟踪。
  seastar::future<std::size_t> scrub_purged_snaps(
    const ceph::osd::purged_snaps::index_t& purged);

  struct shard_stats_t {
    double reactor_utilization;
  };
  shard_stats_t report_stats() {
    return {get_reactor_utilization()};
  }

  auto dump_store_shards(Formatter *f) const {
    return pg_to_shard_mapping.dump_store_shards(f);
  }

  /// Whether this OSD is the up primary of pgid (and, for EC, holds the
  /// primary shard), according to the current osdmap. Used to place the pg.
  // 依据 up 主 OSD 和纠删码位置判定首次映射要计入的角色。
  bool is_mapping_primary(spg_t pgid) const;

  // 分裂时传入父 PG 的执行核和存储索引，并按子 PG 自身布局计入负载。
  auto create_split_pg_mapping(spg_t pgid, core_id_t core, store_index_t store_index) {
    return pg_to_shard_mapping.get_or_create_pg_mapping(
      pgid, core, store_index, is_mapping_primary(pgid));
  }

  // 查找或分配路由，只把执行核交给需要跨核定位的调用者。
  seastar::future<core_id_t> get_pg_mapping(spg_t pgid) {
    return pg_to_shard_mapping.get_or_create_pg_mapping(
      // 不指定核与索引，已有映射可直接复用，缺失时不按主角色申请。
      pgid, NULL_CORE, NULL_STORE_INDEX, false).then(
      [](std::pair<core_id_t, store_index_t> mapping) {
        // 丢弃存储索引，此结果只用于定位服务实例。
        return mapping.first;
      });
  }

  /// Returns the (core_id, store_index) mapping for the PG that owns pgid.
  /// Callers should use crimson::submit_to(core, ...) to run store operations
  /// on the correct reactor rather than dispatching cross-shard.
  seastar::future<std::pair<core_id_t, store_index_t>> get_pg_core_and_store(
    spg_t pgid) {
    return pg_to_shard_mapping.get_or_create_pg_mapping(
      pgid, NULL_CORE, NULL_STORE_INDEX, false);
  }

  // 对等区间改变时更新映射器的角色负载，仍为主时客户端重排由 PG 另行发起。
  seastar::future<> set_pg_primary(spg_t pgid, bool is_primary) {
    return pg_to_shard_mapping.set_pg_primary(pgid, is_primary);
  }

  // 先从本核撤下 PG，再返回路由表清理的完成信号。
  auto remove_pg(spg_t pgid) {
    // 本核查找立即失效，其他持有强引用的路径仍可保留对象。
    local_state.pg_map.remove_pg(pgid);
    // 等待跨核映射删除后才算完成路由撤销。
    return pg_to_shard_mapping.remove_pg_mapping(pgid);
  }

  // 返回本核已发布的实例，允许缺失且不会触发创建。
  Ref<PG> get_pg(spg_t pgid);

  // 取得本核上下文供依赖公共 Ceph 接口的 PG 组件使用。
  crimson::common::CephContext *get_cct() {
    return &(local_state.cct);
  }

  // 启动已确定归属的本地操作，返回引用和执行结果。
  template <typename T, typename... Args>
  auto start_operation(Args&&... args) {
    return local_state.start_operation<T>(std::forward<Args>(args)...);
  }

  // 将当前中断机制传给本核启动流程，保留可中断的完成链。
  template <typename InterruptorT, typename T, typename... Args>
  auto start_operation_may_interrupt(Args&&... args) {
    return local_state.start_operation_may_interrupt<
      InterruptorT, T>(std::forward<Args>(args)...);
  }

  // 返回本核注册表，跨核移交时应使用目标核的实例。
  auto &get_registry() { return local_state.registry; }

  // Loggers
  PerfCounters &get_recoverystate_perf_logger() {
    return *local_state.recoverystate_perf;
  }
  PerfCounters &get_perf_logger() {
    return *local_state.perf;
  }

  // Diagnostics
  FORWARD_TO_LOCAL_CONST(dump_ops_in_flight);

  // Local PG Management
  // 用指定地图和集合构造 PG，创建模式决定申请新句柄还是打开旧集合。
  seastar::future<Ref<PG>> make_pg(
    cached_map_t create_map,
    spg_t pgid,
    store_index_t store_index,
    bool do_create);
  // 接管创建信息，校验归属后初始化，过期请求通过 PGMap 取消。
  seastar::future<Ref<PG>> handle_pg_create_info(
    store_index_t store_index,
    std::unique_ptr<PGCreateInfo> info);

  // 跟随 PGMap 的取消错误约定，让等待者能区分撤销与成功发布。
  using get_or_create_pg_ertr = PGMap::wait_for_pg_ertr;
  // 成功结果携带本核 PG 引用，无创建信息的即时查询可能为空。
  using get_or_create_pg_ret = get_or_create_pg_ertr::future<Ref<PG>>;
  // 带创建信息时复用已有创建或发起一次新建，无信息时只查表。
  get_or_create_pg_ret get_or_create_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&&,
    spg_t pgid,
    store_index_t store_index,
    std::unique_ptr<PGCreateInfo> info);

  // 只等待的调用同样可能因创建依据失效而收到取消。
  using wait_for_pg_ertr = PGMap::wait_for_pg_ertr;
  // 返回共享发布结果，持有引用的请求可继续进入 PG。
  using wait_for_pg_ret = wait_for_pg_ertr::future<Ref<PG>>;
  // 为不能主动创建 PG 的请求登记等待和阻塞追踪。
  wait_for_pg_ret wait_for_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&&, spg_t pgid);
  // 让分裂流程占用子 PG 的创建标志并取得发布通知。
  wait_for_pg_ret create_split_pg(
    PGMap::PGCreationBlockingEvent::TriggerI&& trigger,
    spg_t pgid);

  // 按磁盘记录的地图版本恢复 PG，交由分片管理器发布。
  seastar::future<Ref<PG>> load_pg(spg_t pgid, store_index_t store_index);

  /// Dispatch and reset ctx transaction
  // 接管对等事务，空事务也要完成已登记的回调。
  seastar::future<> dispatch_context_transaction(
    crimson::os::CollectionRef col, PeeringCtx &ctx, store_index_t store_index);

  /// Dispatch and reset ctx messages
  // 消费按对端缓冲的消息，等待所有发送分支结束。
  seastar::future<> dispatch_context_messages(
    BufferedRecoveryMessages &&ctx);

  /// Dispatch ctx and dispose of context
  // 同时移交消息和集合事务，返回两路的汇合结果。
  seastar::future<> dispatch_context(
    store_index_t store_index,
    crimson::os::CollectionRef col,
    PeeringCtx &&ctx);

  /// Dispatch ctx and dispose of ctx, transaction must be empty
  // 无集合时要求事务为空，派发器只启动消息分支。
  seastar::future<> dispatch_context(
    store_index_t store_index,
    PeeringCtx &&ctx) {
    return dispatch_context(store_index, {}, std::move(ctx));
  }

  // 提供客户端类别的分片阶段，常规客户端等待还经过按 PG 排序的队列。
  PerShardPipeline &get_client_request_pipeline() {
    return local_state.client_request_pipeline;
  }

  // 对等操作可在此进入有序的创建或等待阶段。
  PerShardPipeline &get_peering_request_pipeline() {
    return local_state.peering_request_pipeline;
  }

  // 复制类操作通过独立入口取得对应的分片流水线。
  PerShardPipeline &get_replicated_request_pipeline() {
    return local_state.replicated_request_pipeline;
  }

  /// Return per-core tid
  // 从当前执行核分配事务编号，供异步回复匹配原操作。
  ceph_tid_t get_tid() { return local_state.get_tid(); }

  /// Return core-local pg count * number of cores
  // 实际返回本核已发布表的大小，此处没有乘执行核数。
  unsigned get_num_local_pgs() const {
    return local_state.pg_map.get_pg_count();
  }

  // OSDMapService
  // 直接复制本核当前地图句柄，无需排队访问主核。
  cached_map_t get_map() const final { return local_state.get_osdmap(); }
  // 返回本次上线的版本，区别于持续推进的当前版本。
  epoch_t get_up_epoch() const final { return local_state.up_epoch; }
  // 按指定版本向主核缓存取地图，并在调用核建立可共享句柄。
  seastar::future<cached_map_t> get_map(epoch_t e) final {
    // 只有缓存所属核负责查询或从元数据加载历史地图。
    return with_singleton(
      [](auto &sstate, epoch_t e) {
	return sstate.get_local_map(
	  e
	).then([](auto lmap) {
	  // 将主核本地引用包入跨核指针，让最终释放回到所属核。
	  return seastar::foreign_ptr<local_cached_map_t>(lmap);
	});
      }, e).then([](auto fmap) {
	// 回到调用核后共享这份包装，多个 PG 可在本核复制引用。
	return make_local_shared_foreign(std::move(fmap));
      });
  }

  // 同核纠删码缓存共用一份淘汰顺序。
  ECExtentCache::LRU &lookup_ec_extent_cache_lru() {
    return local_state.ec_extent_cache_lru;
  }

  // 摘除源 PG 的登记和路由，同时保留对象供合并移交。
  seastar::future<Ref<PG>> extract_pg(spg_t pgid);
  // Hand the source PG off to the target PG's rendezvous, hopping shards
  // if needed. The consumer side (target PG) waits via
  // PG::collect_merge_sources(); cleanup happens when the target drops the
  // local_shared_foreign_ptr it received.
  // 等目标登记源引用后返回，收齐所有源由目标 PG 负责。
  seastar::future<> register_merge_source(spg_t target, spg_t source);

  // 根据本地后端配置决定是否施加 SeaStore 合并限制。
  static bool is_seastore_objectstore();

  // True if every merge source is co-located on the target PG's shard
  // (Seastore only). Uses the full sibling set so one source cannot commit
  // while another would abort.
  // 检查全部源与目标的执行核，冲突时先撤销报告再返回失败。
  seastar::future<bool> seastore_merge_shards_ok(
    spg_t target, const std::set<spg_t>& merge_sources);

  // 在主核登记源版本，尝试与目标历史配对。
  FORWARD_TO_OSD_SINGLETON(set_ready_to_merge_source)
  // 把目标版本及历史集中到主核等待源就绪。
  FORWARD_TO_OSD_SINGLETON(set_ready_to_merge_target)
  // 转交源端否决，阻止本轮继续发送肯定结论。
  FORWARD_TO_OSD_SINGLETON(set_not_ready_to_merge_source)
  // 由目标指定受否决影响的源 PG。
  FORWARD_TO_OSD_SINGLETON(set_not_ready_to_merge_target)
  // 撤销旧结论，允许下一轮重新判定。
  FORWARD_TO_OSD_SINGLETON(clear_ready_to_merge)
  // 根据主核现有记录发送尚未报告的合并决定。
  FORWARD_TO_OSD_SINGLETON(send_ready_to_merge)
  // 清除按源去重的发送历史以允许重报。
  FORWARD_TO_OSD_SINGLETON(clear_sent_ready_to_merge)
  // 按新地图回收过期的合并报告标记。
  FORWARD_TO_OSD_SINGLETON(prune_sent_ready_to_merge)
  // 池结束创建后从主核重发集合移除其 PG。
  FORWARD_TO_OSD_SINGLETON(prune_pg_created)
  // 监视器会话恢复时统一补发一次性报告。
  FORWARD_TO_OSD_SINGLETON(send_reports_again)

  // 从主核元数据取得删除前保存的池配置。
  FORWARD_TO_OSD_SINGLETON(get_pool_info)
  // 客户端在可中断等待中申请前台额度，持有返回的守卫直到本轮受限工作结束。
  FORWARD(get_throttle, get_throttle, local_state.throttler)

  // 交由主核按其地图缓存和预算组包。
  FORWARD_TO_OSD_SINGLETON(build_incremental_map_msg)
  // 用给定连接发送主核组装的地图。
  FORWARD_TO_OSD_SINGLETON(send_incremental_map)
  // 由主核选择目标 OSD 的地址并发送地图。
  FORWARD_TO_OSD_SINGLETON(send_incremental_map_to_osd)

  // 各核通过同一监视器客户端更新地图订阅需求。
  FORWARD_TO_OSD_SINGLETON(osdmap_subscribe)
  // 将临时布局的变更排入 PG 批次，确保它先于随后入队的发送。
  QUEUE_FOR_OSD_SINGLETON(queue_want_pg_temp)
  // 把撤销请求放入同一批次，保持与之前更新的顺序。
  QUEUE_FOR_OSD_SINGLETON(remove_want_pg_temp)
  // 将旧会话中的布局请求恢复为待发状态。
  FORWARD_TO_OSD_SINGLETON(requeue_pg_temp)
  // 延迟报告 PG 创建完成，随对等批次提交。
  QUEUE_FOR_OSD_SINGLETON(send_pg_created)
  // 将推进存活版本的需求加入批次，由主核合并各 PG 的需求。
  QUEUE_FOR_OSD_SINGLETON(send_alive)
  // 按入队次序发送此前累积的临时布局。
  QUEUE_FOR_OSD_SINGLETON(send_pg_temp)
  // 让迁移报告与同批 PG 状态变更顺序一致。
  QUEUE_FOR_OSD_SINGLETON(send_pg_migrated_pool)
  // 通过主核获取 OSD 级统计副本。
  FORWARD_TO_OSD_SINGLETON(get_osd_stat)
  // 将本次上线版本和容量等信息汇入主核快照。
  FORWARD_TO_OSD_SINGLETON(update_osd_stat)
  // 在主核累计修复数量，避免各分片独立改写总数。
  FORWARD_TO_OSD_SINGLETON(inc_osd_stat_repaired)
  // 读取本核单调时钟相对起点的经过时长。
  FORWARD_TO_LOCAL_CONST(get_mnow)
  // 在本核按对端复用心跳时间记录。
  FORWARD_TO_LOCAL(get_hb_stamps)
  // 将分发的超级块安装到本核视图。
  FORWARD_TO_LOCAL(update_shard_superblock)
  // 提供集群裁剪下界，不能用它推断所有本地版本都连续存在。
  FORWARD_TO_LOCAL(get_osdmap_tlb)
  // 返回实际保存版本的区间集合。
  FORWARD_TO_LOCAL_CONST(get_stored_osdmap_epochs)

  // 发布新 PG 并唤醒本核等待者，此时对等事务可能尚未完成。
  FORWARD(pg_created, pg_created, local_state.pg_map)

  FORWARD_TO_OSD_SINGLETON_TARGET(
    snap_dump_reservations,
    snap_reserver.dump)

  // 只检查当前级别是否能立即准入，查询本身不占用额度。
  bool throttle_available(
    crimson::osd::scheduler::throttle_level_t level) const {
    return local_state.throttler.available(level);
  }

  // 查询恢复预约是否正在使用，供巡检调度判断资源冲突。
  auto is_recovery_active() {
    LOG_PREFIX(ShardServices::is_recovery_active);
    SUBDEBUG(osd, "sending to singleton");
    if (crimson::common::local_conf()->osd_debug_pretend_recovery_active) {
      return seastar::make_ready_future<bool>(true);
    }
    // 在主核读取两组预约器的在用集合，单纯排队不算活跃。
    return with_singleton(
      [FNAME](auto &singleton) {
      SUBDEBUG(osd, "on singleton");
      // 本地主导或为远端提供的恢复只要有一侧占用名额就返回真。
      return singleton.local_reserver.has_reservation() || singleton.remote_reserver.has_reservation();
    });
  }
  // 将本地恢复的优先级调整排在同批已有操作之后。
  auto local_update_priority(
    singleton_orderer_t &orderer,
    spg_t pgid, unsigned newprio) {
    LOG_PREFIX(ShardServices::local_update_priority);
    SUBDEBUG(osd, "sending to singleton pgid {} newprio {}", pgid, newprio);
    // 捕获 PG 和新优先级，等批次到主核后再改变预约状态。
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid, newprio](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {} newprio {}", pgid, newprio);
	// 由预约器在内部锁下调整排队项或在用项的优先级。
	return singleton.local_reserver.update_priority(pgid, newprio);
      });
  }
  // 将本地恢复撤销排入相同批次，避免越过此前的申请。
  auto local_cancel_reservation(
    singleton_orderer_t &orderer,
    spg_t pgid) {
    LOG_PREFIX(ShardServices::local_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", pgid);
    // 延迟到主核批次执行时才撤销该 PG 的本地名额。
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {}", pgid);
	// 排队项被移除，在用项则释放名额，后续等待者可获准。
	return singleton.local_reserver.cancel_reservation(pgid);
      });
  }
  FORWARD_TO_OSD_SINGLETON_TARGET(
    local_dump_reservations,
    local_reserver.dump)

  // 在远端恢复名额池中调整指定 PG 的优先级。
  auto remote_update_priority(
    singleton_orderer_t &orderer,
    spg_t pgid, unsigned newprio) {
    LOG_PREFIX(ShardServices::remote_update_priority);
    SUBDEBUG(osd, "sending to singleton pgid {} newprio {}", pgid, newprio);
    // 保存本次调整，按批内顺序与申请和释放串行执行。
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid, newprio](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {} newprio {}", pgid, newprio);
	// 只改变远端预约器的记录，不影响本地主导的恢复。
	return singleton.remote_reserver.update_priority(pgid, newprio);
      });
  }
  // 将远端恢复预约的取消与同一轮对等动作一起提交。
  auto remote_cancel_reservation(
    singleton_orderer_t &orderer,
    spg_t pgid) {
    LOG_PREFIX(ShardServices::remote_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", pgid);
    // 先保存标识，主核执行到此项时才检查实际预约状态。
    return schedule_for_singleton(
      orderer,
      [FNAME, pgid](auto &singleton) {
	SUBDEBUG(osd, "on singleton pgid {}", pgid);
	// 撤销仍在排队的申请或释放远端恢复正在使用的名额。
	return singleton.remote_reserver.cancel_reservation(pgid);
      });
  }
  FORWARD_TO_OSD_SINGLETON_TARGET(
    remote_dump_reservations,
    remote_reserver.dump)

  // 包装来自 PG 的完成上下文，使预约器在主核触发后回到指定核执行。
  Context *invoke_context_on_core(core_id_t core, Context *c) {
    // 未提供回调时保留空指针，尤其不能凭空启用抢占通知。
    if (!c) return nullptr;
    // 包装层只保存原指针及目标核，触发时透传结果码。
    return new LambdaContext([core, c](int code) {
      // 提交后即返回，主核批次完成不保证 PG 核的通知已经运行。
      std::ignore = seastar::smp::submit_to(
	core,
	[c, code] {
	  // 回到原核才调用完成入口，让回调能安全访问所属 PG。
	  c->complete(code);
	});
    });
  }
  // 为本地主导的恢复排队申请名额，并把获准和抢占通知送回发起核。
  void local_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::local_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    // 将申请放入 PG 的有序批次，此刻还没有占到名额。
    return schedule_for_singleton(
      orderer,
      [FNAME, item, prio](
	OSDSingletonState &singleton,
	Context *wrapped_on_reserved, Context *wrapped_on_preempt) {
	SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
	// 主核预约器按 PG 和优先级登记，名额可用时才触发获准通知。
	return singleton.local_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio,
	  wrapped_on_preempt);
      },
      // 在切换前记录当前核，两个通知均须在原 PG 所属核运行。
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }
  // 为对端发起的恢复申请独立额度，仍由本地 PG 接收结果。
  void remote_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::remote_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    // 预约与后续优先级变更或撤销共享提交顺序。
    return schedule_for_singleton(
      orderer,
      [FNAME, item, prio](
	OSDSingletonState &singleton,
	Context *wrapped_on_reserved, Context *wrapped_on_preempt) {
	SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
	// 由远端预约器竞争名额，回调触发时再切回申请核。
	return singleton.remote_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio,
	  wrapped_on_preempt);
      },
      // 在调用核分别包装获准与可选抢占通知。
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }
  // 将快照清理预约加入批次，此接口只提供获准通知。
  void snap_request_reservation(
    singleton_orderer_t &orderer,
    spg_t item,
    Context *on_reserved,
    unsigned prio) {
    // 保留 PG 标识和优先级，等待对等批次实际提交。
    return schedule_for_singleton(
      orderer,
      [item, prio](OSDSingletonState &singleton,
		   Context *wrapped_on_reserved) {
	// 用快照清理专属上限控制并行 PG 数。
	return singleton.snap_reserver.request_reservation(
	  item,
	  wrapped_on_reserved,
	  prio);
      },
      // 将获准通知送回启动清理的核。
      invoke_context_on_core(seastar::this_shard_id(), on_reserved));
  }

  // 立即向主核提交巡检预约，返回值只跟踪登记过程。
  seastar::future<> scrub_local_request_reservation(
    spg_t item,
    Context *on_reserved,
    unsigned prio,
    Context *on_preempt) {
    LOG_PREFIX(ShardServices::scrub_local_request_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {} prio {}", item, prio);
    // 直接访问单例，无需等 PG 的对等批次提交。
    return with_singleton(
      [FNAME, item, prio](
        OSDSingletonState &singleton,
        Context *wrapped_on_reserved,
        Context *wrapped_on_preempt) {
        SUBDEBUG(osd, "on singleton pgid {} prio {}", item, prio);
        // 预约器可先排队，真正获准或被抢占由两个通知分别表示。
        singleton.scrub_reserver.request_reservation(
          item,
          wrapped_on_reserved,
          prio,
          wrapped_on_preempt);
        // 主核登记结束即可返回，不等待巡检开始。
        return seastar::now();
      },
      // 让巡检状态机在发起核接收获准与抢占结果。
      invoke_context_on_core(seastar::this_shard_id(), on_reserved),
      invoke_context_on_core(seastar::this_shard_id(), on_preempt));
  }

  // 只尝试立即取得巡检额度，容量不足时返回假且不留下等待项。
  seastar::future<bool> scrub_local_request_reservation_or_fail(spg_t item) {
    LOG_PREFIX(ShardServices::scrub_local_request_reservation_or_fail);
    SUBDEBUG(osd, "sending to singleton pgid {}", item);
    // 在同一个全局预约器上判断，避免各核各自使用完整上限。
    return with_singleton(
      [FNAME, item](OSDSingletonState &singleton) {
        SUBDEBUG(osd, "on singleton pgid {}", item);
        // 预约器在内部锁下检查上限并占位，返回真时调用者已经持有名额。
        return seastar::make_ready_future<bool>(
          singleton.scrub_reserver.request_reservation_or_fail(item));
      });
  }

  // 撤销排队中的巡检或释放已占用的巡检额度。
  seastar::future<> scrub_local_cancel_reservation(spg_t item) {
    LOG_PREFIX(ShardServices::scrub_local_cancel_reservation);
    SUBDEBUG(osd, "sending to singleton pgid {}", item);
    // 将取消交给维护全局巡检名额的主核。
    return with_singleton(
      [FNAME, item](OSDSingletonState &singleton) {
        SUBDEBUG(osd, "on singleton pgid {}", item);
        // 等预约器处理完该项才返回，其他获准回调可能仍在跨核途中。
        singleton.scrub_reserver.cancel_reservation(item);
        return seastar::now();
      });
  }

private:
  // 在目标执行核撤销正在等待源 PG 的合并状态。
  seastar::future<> reset_target_merge_rendezvous(spg_t target);
  // 请求主核按冲突源所在池发送停止合并报告。
  seastar::future<> send_stop_pool_merge(pg_t source_pgid);
  // 按给定源集合撤销就绪信息，可选择同时重置目标等待状态。
  seastar::future<> abort_seastore_cross_shard_merge(
    spg_t target,
    pg_t source_pgid,
    const std::set<spg_t>* all_sources,
    bool reset_target_rendezvous);

#undef FORWARD_CONST
#undef FORWARD
#undef FORWARD_TO_OSD_SINGLETON
#undef FORWARD_TO_LOCAL
#undef FORWARD_TO_LOCAL_CONST
};
} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::OSDSingletonState::pg_temp_t> : fmt::ostream_formatter {};
#endif
