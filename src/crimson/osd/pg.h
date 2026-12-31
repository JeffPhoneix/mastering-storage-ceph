// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string_view>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>

#include <fmt/ostream.h>

#include "common/dout.h"
#include "common/ostream_temp.h"
#include "include/interval_set.h"
#include "crimson/net/Fwd.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDOpReply.h"
#include "os/Transaction.h"
#include "osd/ECCommon.h"
#include "osd/osd_types.h"
#include "osd/osd_types_fmt.h"
#include "osd/purged_snaps.h"
#include "crimson/osd/object_context.h"
#include "osd/PeeringState.h"
#include "osd/SnapMapper.h"
#include "osd/DynamicPerfStats.h"

#include "crimson/common/interruptible_future.h"
#include "crimson/common/gated.h"
#include "crimson/common/log.h"
#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/backfill_state.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/projected_log.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/logmissing_request.h"
#include "crimson/osd/osd_operations/logmissing_request_reply.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/replicated_request.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/pg_activation_blocker.h"
#include "crimson/osd/pg_recovery.h"
#include "crimson/osd/pg_recovery_listener.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/scrub/pg_scrubber.h"
#include "crimson/osd/send_in_order.h"

class MQuery;
class OSDMap;
class ECBackend;
class PGPeeringEvent;
class osd_op_params_t;

namespace recovery {
  class Context;
}

namespace crimson::net {
  class Messenger;
}

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
class PG;
}

// declared ahead of the class so the consteval {fmt} check can see it from
// PG's own inline logging methods (which format *this) above the class.
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PG> : fmt::ostream_formatter {};
#endif

namespace crimson::osd {
class OpsExecuter;
class SnapTrimEvent;
class PglogBasedRecovery;
class PGBackend;
class ReplicatedBackend;

// 在归属执行分片上维护一个放置组，引用计数本身不支持跨线程并发修改。
class PG
: public boost::intrusive_ref_counter<PG, boost::thread_unsafe_counter>,
  public PGRecoveryListener,
  public ECListener,
  PeeringState::PeeringListener,
  DoutPrefixProvider
{
  // 按名称传递纠删码插件的配置项。
  using ec_profile_t = std::map<std::string,std::string>;
  // 持有指定版本映射，供对等状态机比较新旧成员。
  using cached_map_t = OSDMapService::cached_map_t;

  // 本组请求共用的处理阶段，约束进入对象操作前的顺序。
  CommonPGPipeline request_pg_pipeline;
  // 复制请求独立安排提交、等待持久化和回执阶段。
  PGRepopPipeline repop_pipeline;
  // 对等事件和映射推进共用本组对等流水线。
  PGPeeringPipeline peering_request_pg_pipeline;

  // 跟踪在途客户端请求及按头对象排队的准入顺序，换区间时据此重排。
  ClientRequest::Orderer client_request_orderer;

  // 组标识包含池内组号和纠删码分块号。
  spg_t pgid;
  // 本地副本的 OSD 与分块身份，区别于执行核编号。
  pg_shard_t pg_whoami;
  // 持有本组集合，异步事务以它限定存储范围。
  crimson::os::CollectionRef coll_ref;
  // 用来选择后端存储实例，数据可能位于另一执行核。
  store_index_t store_index;
  // 本组信息、日志和缺失记录共用的元数据对象。
  ghobject_t pgmeta_oid;

  // 旧区间读权限可能失效时触发复查。
  seastar::timer<seastar::lowres_clock> check_readable_timer;
  // 为当前对等区间安排下一次租约续期。
  seastar::timer<seastar::lowres_clock> renew_lease_timer;

public:
  // 中断条件持有 PG 引用，启动版本早于当前区间起点或 PG 正在停止时中断延续。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;

  // 用已选定的集合、存储和分片服务创建 PG，角色由后续初始化确定。
  PG(spg_t pgid,
     pg_shard_t pg_shard,
     store_index_t store_index,
     crimson::os::CollectionRef coll_ref,
     pg_pool_t&& pool,
     std::string&& name,
     cached_map_t osdmap,
     ShardServices &shard_services,
     ec_profile_t profile);

  // 异步停机由调用者预先执行，析构只负责成员销毁。
  ~PG();

  // ECListener begins
  // 向纠删码后端提供本组已推进到的映射。
  const OSDMapRef& pgb_get_osdmap() const override final {
    return peering_state.get_osdmap();
  }
  // 子请求按本组映射版本标记发送时点。
  epoch_t pgb_get_osdmap_epoch() const override final {
    return get_osdmap_epoch();
  }
  // 取消拉取的监听接口当前没有执行动作。
  void cancel_pull(const hobject_t &soid) override {
    // TODO
  }
  // 返回当前实际服务的副本集合。
  const std::set<pg_shard_t> &get_acting_shards() const override {
    return get_actingset();
  }
  // 单独列出需要回填的目标分块。
  const std::set<pg_shard_t> &get_backfill_shards() const override {
    return peering_state.get_backfill_targets();
  }
  // 借用状态机保存的各对端组信息。
  const std::map<pg_shard_t, pg_info_t> &get_shard_info() const override {
    return peering_state.get_peer_info();
  }
  // 按副本身份选择本组信息或已收集的对端信息。
  const pg_info_t &get_shard_info(pg_shard_t peer) const override {
    // 查询主分块时直接使用本地组信息。
    if (peer == get_primary()) {
      return get_info();
    } else {
      std::map<pg_shard_t, pg_info_t>::const_iterator i =
        get_shard_info().find(peer);
      // 其他分块必须已在对等过程中登记。
      ceph_assert(i != get_shard_info().end());
      return i->second;
    }
  }
  // 由分片服务分配消息和回复共用的事务号。
  ceph_tid_t get_tid() override final {
    return shard_services.get_tid();
  }
  // 让纠删码后端取得当前本地分块身份。
  pg_shard_t whoami_shard() const override {
    return get_pg_whoami();
  }
  // 按批次顺序转交集群消息，防止下一操作的消息插队。
  void send_message_osd_cluster(std::vector<std::pair<int, Message*>>& messages,
				epoch_t from_epoch) override final {
    // the whole batch must go out before the next op's
    send_all_in_order(messages, [this, from_epoch](int osd_id, Message* msg) {
      // 将消息所有权交给分片服务，同时保留原发送版本。
      return shard_services.send_to_osd(osd_id, MessageURef{msg}, from_epoch);
    });
  }
  // 推送到本机时可直接进入本地纠删码恢复后端。
  void send_message_osd_cluster(
    int osd, MOSDPGPush* msg, epoch_t from_epoch) override;
  std::ostream& gen_dbg_prefix(std::ostream& out) const override final {
    return gen_prefix(out);
  }
  // 提供当前映射对应的池参数。
  const pg_pool_t &get_pool() const override {
    return peering_state.get_pgpool().info;
  }
  // 返回写入需要考虑的服务、恢复和回填成员。
  const std::set<pg_shard_t> &get_acting_recovery_backfill_shards() const override {
    return get_acting_recovery_backfill();
  }

  // 用当前主分块号构造消息目标组标识。
  spg_t primary_spg_t() const override {
    return spg_t(get_info().pgid.pgid, get_primary().shard);
  }
  // 提供正式日志，尚在预计日志中的请求需另查。
  const PGLog &get_log() const override {
    return peering_state.get_pg_log();
  }
  // 在后端登记恢复期间创建的临时对象。
  void add_temp_obj(const hobject_t &oid) override {
    get_backend().add_temp_obj(oid);
  }
  // 完成使用后从后端跟踪集合撤销临时对象。
  void clear_temp_obj(const hobject_t &oid) override {
    get_backend().clear_temp_obj(oid);
  }

  // 让本地恢复的元数据修改加入推送方持有的事务。
  void on_local_recover(
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info,
    ObjectContextRef obc,
    bool is_delete,
    ceph::os::Transaction *t
    ) final;
  // 对象全局恢复后向协调器报告统计差额及删除语义。
  void on_global_recover(
    const hobject_t &oid,
    const object_stat_sum_t &stat_diff,
    bool is_delete
    ) final {
    get_recovery_handler()->on_global_recover(
      oid, stat_diff, is_delete);
  }
  // 按目标副本报告该对象的恢复进度。
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info) final {
    get_recovery_handler()->on_peer_recover(peer, oid, recovery_info);
  }
  // 拉取失败时保留来源集合和所需版本，供恢复协调器处理。
  void on_failed_pull(
    const std::set<pg_shard_t> &from,
    const hobject_t &soid,
    const eversion_t &v
    ) final {
    get_recovery_handler()->on_failed_recover(from, soid, v);
  }

  // 区分修复流程和一般恢复。
  bool pg_is_repair() const override {
    return get_peering_state().is_repair();
  }

  // 当前未实现保护性满盘检查，返回假不能证明存储仍有空间。
  bool check_failsafe_full() final {
    // not implemented yet
    return false;
  }

  // nullopt when this PG's data lives on another reactor.
  // 仅同步查询本核存储，空值表示需要跨核查询。
  std::optional<bool> resident_store_full() const {
    return shard_services.resident_storage_full(get_store_index());
  }
  // May submit to the reactor that owns the store.
  // 需要确定答复时等待实际持有数据的存储返回。
  seastar::future<bool> is_store_full() const {
    return shard_services.is_storage_full(get_store_index());
  }

  // 提供过滤旧恢复消息的最近重置版本。
  epoch_t get_last_peering_reset_epoch() const final {
    return get_last_peering_reset();
  }

  // 返回主副本的 OSD 和分块身份。
  pg_shard_t primary_shard() const final {
    return get_primary();
  }
  // 判断调用后端的本地 PG 是否承担主角色。
  bool pgb_is_primary() const final {
    return is_primary();
  }

  // 用目标对象和恢复版本构造临时对象标识。
  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version) final {
    return get_recovery_handler()->get_temp_recovery_object(target, version);
  }
  // 异步累加 OSD 级修复计数，当前回调不等待结果。
  void inc_osd_stat_repaired() final {
    std::ignore = shard_services.inc_osd_stat_repaired();
  }
  // ECListener ends

  // 返回本组在本地的副本身份引用。
  const pg_shard_t& get_pg_whoami() const final {
    return pg_whoami;
  }

  // 返回含分块号的完整 PG 标识。
  const spg_t& get_pgid() const final {
    return pgid;
  }

  // 供访问存储时选择集合所属实例。
  unsigned get_store_index() const {
    return store_index;
  }
  // 借用本组独占持有的数据后端执行操作。
  PGBackend& get_backend() {
    return *backend;
  }
  // 只读调用也可查询后端能力。
  const PGBackend& get_backend() const {
    return *backend;
  }
  // EpochSource
  // 提供本组已处理的映射版本，可能落后于 OSD 收到的最新版本。
  epoch_t get_osdmap_epoch() const final {
    return peering_state.get_osdmap_epoch();
  }

  // 读取按当前进度选出的日志裁剪边界。
  eversion_t get_pg_trim_to() const {
    return peering_state.get_pg_trim_to();
  }

  // 读取组级已提交版本，用于约束日志裁剪。
  eversion_t get_pg_committed_to() const {
    return peering_state.get_pg_committed_to();
  }

  // 借用状态机中的本地组信息，跨等待需要固定的值应先复制。
  const pg_info_t& get_info() const final {
    return peering_state.get_info();
  }

  // 获取当前池配置及其对等状态。
  const auto& get_pgpool() const {
    return peering_state.get_pgpool();
  }

  // DoutPrefixProvider
  std::ostream& gen_prefix(std::ostream& out) const final {
    return out << *this;
  }
  crimson::common::CephContext *get_cct() const final {
    return shard_services.get_cct();
  }
  unsigned get_subsys() const final {
    return ceph_subsys_osd;
  }

  // 返回集合引用副本，使异步调用可持有集合。
  crimson::os::CollectionRef get_collection_ref() {
    return coll_ref;
  }

  // PeeringListener
  // 把需持久化的组信息和日志编码进外层事务。
  void prepare_write(
    pg_info_t &info,
    pg_info_t &last_written_info,
    PastIntervals &past_intervals,
    PGLog &pglog,
    bool dirty_info,
    bool dirty_big_info,
    bool need_write_epoch,
    ceph::os::Transaction &t) final;

  // 返回排队的快照编号数量，重复清理集合不另计数。
  uint64_t get_snap_trimq_size() const final {
    return std::size(snap_trimq);
  }

  /**
   * complete_rctx
   *
   * complete_rctx is responsible for submitting writes and messages
   * resulting from processing a PeeringState event as well as resolving
   * any asyncronous actions initiated by the PeeringState::Listener
   * callbacks below.  The caller is responsible for calling complete_rctx
   * and waiting for the future to resolve before exiting the
   * PGPeeringPipeline::process stage (see osd_operations/peering_event.h).
   *
   * orderer below ensures that operations submitted on the OSD-wide
   * OSDSingleton instance are completed in the order initiated.  This is
   * specifically important for operations on the local and remote async
   * reserver instances, as well as setting and clearing pg_temp mapping
   * requests.
   */
  // 暂存本轮事件对 OSD 单例的有序操作。
  ShardServices::singleton_orderer_t orderer;
  // 退出对等处理阶段前等待事件上下文和有序操作两路结束。
  seastar::future<> complete_rctx(PeeringCtx &&rctx) {
    // 将待发临时放置请求加入本轮顺序队列。
    shard_services.send_pg_temp(orderer);
    // 需要推进存活版本时按本区间起点上报。
    if (get_need_up_thru()) {
      shard_services.send_alive(orderer, get_same_interval_since());
    }

    ShardServices::singleton_orderer_t o;
    // 换出本轮队列，使后续回调使用新的空队列。
    std::swap(o, orderer);
    // 并行等待两路结束，末尾延续未逐个取出子任务结果。
    return seastar::when_all(
      // 将事件产生的消息和集合事务移交分片服务。
      shard_services.dispatch_context(
        store_index,
	get_collection_ref(),
	std::move(rctx)),
      // 单例操作按登记顺序执行。
      shard_services.run_orderer(std::move(o))
    ).then([](auto) {});
  }

  // 直接转交单条集群消息，不经过本组单例操作队列。
  void send_cluster_message(
    int osd, MessageURef m,
    epoch_t epoch, bool share_map_update=false) final {
    LOG_PREFIX(PG::send_cluster_message);
    SUBDEBUGDPP(
      osd, "message {} to {} share_map_update {}",
      *this, *m, osd, share_map_update);
    /* We don't bother to queue this one in the orderer because capturing the
     * message ref in std::function is problematic as it isn't copyable.  This
     * is solvable, but it's not quite worth the effort at the moment as we
     * aren't worried about ordering of message send events except between
     * messages to the same target within an interval, which doesn't really
     * happen while processing a single event.  It'll probably be worth
     * generalizing the orderer structure to fix this in the future, probably
     * by using std::move_only_function once widely available. */
    // 移交消息且不等待发送完成，此处未向发送接口传递共享映射标志。
    std::ignore = shard_services.send_to_osd(osd, std::move(m), epoch);
  }

  // 按本轮事件顺序登记组创建通知。
  void send_pg_created(pg_t pgid) final {
    LOG_PREFIX(PG::send_pg_created);
    SUBDEBUGDPP(osd, "pgid {}", *this, pgid);
    shard_services.send_pg_created(orderer, pgid);
  }

  // 本实现始终异步冲刷，返回假让状态机暂缓发出恢复消息。
  bool try_flush_or_schedule_async() final;

  // 将冲刷完成通知绑定到现有事务的提交回调。
  void start_flush_on_transaction(
    ceph::os::Transaction &t) final {
    t.register_on_commit(
      new LambdaContext([this](int r){
	// 由事务回调推进状态机的冲刷进度。
	peering_state.complete_flush();
    }));
  }

  // 当前空回调不会主动唤醒等待请求。
  void on_flushed() final {
    // will be needed for unblocking IO operations/peering
  }

  // 将事件包装为本地操作，延迟以秒传入，零表示立即安排。
  template <typename T>
  void start_peering_event_operation(T &&evt, float delay = 0) {
    LOG_PREFIX(PG::start_peering_event_operations);
    SUBDEBUGDPP(osd, "event {} delay {}", *this, evt.get_desc(), delay);
    // 事件通过分片服务排队，避免在当前状态机调用栈内递归分派。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      delay,
      std::forward<T>(evt));
  }

  // 将事件内容移入延迟任务，原引用不再负责分派。
  void schedule_event_after(
    PGPeeringEventRef event,
    float delay) final {
    start_peering_event_operation(std::move(*event), delay);
  }
  // 由对等状态机给出逐个恢复副本的顺序。
  std::vector<pg_shard_t> get_replica_recovery_order() const final {
    return peering_state.get_replica_recovery_order();
  }
  // 按优先级申请本地后台资源，获准和被抢占分别触发事件。
  void request_local_background_io_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) final {
    LOG_PREFIX(PG::request_local_background_io_reservation);
    SUBDEBUGDPP(
      osd, "priority {} on_grant {} on_preempt {}",
      *this, priority, on_grant->get_desc(), on_preempt->get_desc());
    // 将预约编入本轮单例队列，和后续取消保持顺序。
    shard_services.local_request_reservation(
      orderer,
      pgid,
      // 授权回调接管事件，获得额度时才移交本地流水线。
      on_grant ? make_lambda_context([this, on_grant=std::move(on_grant)] (int) {
	start_peering_event_operation(std::move(*on_grant));
      }) : nullptr,
      priority,
      // 抢占回调单独保留撤销后应触发的事件。
      on_preempt ? make_lambda_context(
	[this, on_preempt=std::move(on_preempt)] (int) {
	  start_peering_event_operation(std::move(*on_preempt));
	}) : nullptr
    );
  }

  // 调整已登记的本地后台预约优先级。
  void update_local_background_io_priority(
    unsigned priority) final {
    LOG_PREFIX(PG::update_local_background_io_priority);
    SUBDEBUGDPP(osd, "priority {}", *this, priority);
    shard_services.local_update_priority(
      orderer,
      pgid,
      priority);
  }

  // 按组标识排入本地预约撤销操作。
  void cancel_local_background_io_reservation() final {
    LOG_PREFIX(PG::cancel_local_background_io_reservation);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.local_cancel_reservation(
      orderer,
      pgid);
  }

  // 为远端恢复申请资源，回调仍转为本组对等事件。
  void request_remote_recovery_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) final {
    LOG_PREFIX(PG::request_remote_recovery_reservation);
    SUBDEBUGDPP(
      osd, "priority {} on_grant {} on_preempt {}",
      *this, priority, on_grant->get_desc(), on_preempt->get_desc());
    // 远端预约和释放通过同一有序队列提交。
    shard_services.remote_request_reservation(
      orderer,
      pgid,
      // 获准后将保留的事件重新排入本地执行。
      on_grant ? make_lambda_context([this, on_grant=std::move(on_grant)] (int) {
	start_peering_event_operation(std::move(*on_grant));
      }) : nullptr,
      priority,
      // 被抢占时投递独立事件，通知状态机暂停工作。
      on_preempt ? make_lambda_context(
	[this, on_preempt=std::move(on_preempt)] (int) {
	  start_peering_event_operation(std::move(*on_preempt));
      }) : nullptr
    );
  }

  // 撤销本组在远端恢复预约器上的请求。
  void cancel_remote_recovery_reservation() final {
    LOG_PREFIX(PG::cancel_remote_recovery_reservation);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.remote_cancel_reservation(orderer, pgid);
  }

  // 延后分派依赖事务提交的对等事件。
  void schedule_event_on_commit(
    ceph::os::Transaction &t,
    PGPeeringEventRef on_commit) final {
    LOG_PREFIX(PG::schedule_event_on_commit);
    SUBDEBUGDPP(osd, "on_commit {}", *this, on_commit->get_desc());

    // 事务持有回调，回调接管事件引用但只借用 PG，提交时再把事件移入本地操作。
    t.register_on_commit(
      make_lambda_context(
	[this, on_commit=std::move(on_commit)](int) {
	  start_peering_event_operation(std::move(*on_commit));
	}));
  }

  // 当前接口未将心跳对端变化下发给分片服务。
  void update_heartbeat_peers(std::set<int> peers) final {
    // Not needed yet
  }
  // 此处尚未维护额外的对等探测目标。
  void set_probe_targets(const std::set<pg_shard_t> &probe_set) final {
    // Not needed yet
  }
  // 清空探测目标的回调也没有附加操作。
  void clear_probe_targets() final {
    // Not needed yet
  }
  // 以逻辑组号登记所需的临时成员列表。
  void queue_want_pg_temp(const std::vector<int> &wanted) final {
    LOG_PREFIX(PG::queue_want_pg_temp);
    SUBDEBUGDPP(osd, "wanted {}", *this, wanted);
    shard_services.queue_want_pg_temp(orderer, pgid.pgid, wanted);
  }
  // 撤回此前排队的临时放置请求。
  void clear_want_pg_temp() final {
    LOG_PREFIX(PG::clear_want_pg_temp);
    SUBDEBUGDPP(osd, "", *this);
    shard_services.remove_want_pg_temp(orderer, pgid.pgid);
  }
  // 将已迁移组及目标池登记到单例通知队列。
  void send_pg_migrated_pool() final {
    LOG_PREFIX(PG::send_pg_migrated_pool);
    SUBDEBUGDPP(osd, "", *this);
    std::optional<int64_t> migration_target = get_pgpool().info.migration_target;
    // 池配置必须指定目标，才能生成完成通知。
    ceph_assert(migration_target.has_value());
    shard_services.send_pg_migrated_pool(orderer,
                                         *migration_target,
                                         pgid.pgid);
  }
  // 新映射到达后复查在途拉取的来源是否仍在线。
  void check_recovery_sources(const OSDMapRef& newmap) final {
    LOG_PREFIX(PG::check_recovery_sources);
    // 逐一检查恢复等待者，保留此次映射供回调读取。
    recovery_backend->for_each_recovery_waiter(
      [newmap, FNAME, this](auto &, auto &waiter) {
        // 仅在实际拉取且来源已下线时发起重试。
        if (waiter->is_pulling() &&
            newmap->is_down(waiter->pull_info->from.osd)) {
          SUBDEBUGDPP(
            osd,
            " repeating pulling for {}, due to osd {} down",
            *this,
            waiter->pull_info->soid,
            waiter->pull_info->from.osd);
          // 唤起该对象的重新拉取流程。
          waiter->repeat_pull();
        }
      });
  }
  // 按当前封禁列表检查缓存中已建立的订阅。
  void check_blocklisted_watchers() final;
  // 退出主角色时使恢复回调失效并清除主副本临时记录。
  void clear_primary_state() final {
    recovery_finisher = nullptr;
    // 旧预计日志不能作为新区间的重复请求依据。
    projected_log.clear();
    // 清除本区间额外登记的重清标志。
    snap_trimq_repeat.clear();
  }

  // 延迟复查携带最初的重置版本，以便过滤过期事件。
  void queue_check_readable(epoch_t last_peering_reset,
			    ceph::timespan delay) final;
  // 根据旧区间上界和当前租约复查读权限。
  void recheck_readable() final;

  // 按本分片所管组数分配日志条目预算。
  unsigned get_target_pg_log_entries() const final;

  // 将池选项异步应用到现有集合。
  void init_collection_pool_opts();
  // 池变化时刷新集合配置。
  void on_pool_change();
  // 此回调本身不承担区间变化时的请求重排。
  void on_role_change() final {
    // Not needed yet
  }
  // 区间变化时中断旧工作并根据当前角色重排或取消请求。
  void on_change(ceph::os::Transaction &t) final;
  // 激活时接收权威待清理集合并初始化预计版本。
  void on_activate(interval_set<snapid_t> to_trim) final;
  // 从副本激活时切换校验器状态。
  void on_replica_activate() final;
  // 区间记录完成后按实际活跃状态决定是否唤醒客户端。
  void on_activate_complete(HBHandle *handle) final;
  // 新区间不再接受上一轮恢复收尾回调。
  void on_new_interval() final {
    recovery_finisher = nullptr;
  }
  // 返回干净状态持久化后执行的收尾上下文。
  Context *on_clean() final;

  // 从副本提交激活记录后仍需验证能否服务。
  void on_activate_committed(HBHandle *handle) final {
    // As in on_activate_complete(): ActivateCommitted may have left
    // the PG in PG_STATE_PEERED (acting_set_writeable() returned
    // false) rather than PG_STATE_ACTIVE.  Only unblock when we
    // actually became ACTIVE.
    // 仅活跃从副本由此放行，主副本另走激活完成回调。
    if (!is_primary() && peering_state.is_active()) {
      wait_for_active_blocker.unblock();
    }
  }
  // 离开活跃态时此接口没有额外清理。
  void on_active_exit() final {
    // Not needed yet
  }

  // 等当前事务提交再启动分批删除。
  void on_removal(ceph::os::Transaction &t) final;

  // 丢弃旧区间内按事务号登记的日志确认。
  void clear_log_entry_maps();

  // 按游标删除一批，布尔值表示是否继续枚举。
  std::pair<ghobject_t, bool>
  do_delete_work(ceph::os::Transaction &t, ghobject_t _next) final;

  // Per-PG rendezvous used to collect source PGs converging on this PG
  // during a merge. Producers (source-side coroutines on other shards)
  // push entries via add_merge_source(); the target-side coroutine waits
  // via collect_merge_sources(n).
  // 将源组出生核与可在目标核共享的跨核引用配对。
  using merge_source_entry_t =
    std::pair<core_id_t, crimson::local_shared_foreign_ptr<Ref<PG>>>;
  // 按包含分块号的源组标识去重。
  using merge_source_map_t = std::map<spg_t, merge_source_entry_t>;

  // Producer side: called on the target's shard with the foreign PG
  // already wrapped. The first registration for a given source signals
  // the semaphore; duplicate registrations (e.g. from replay) are no-ops.
  // 在目标核接收源组，首次登记才计入到达数。
  void add_merge_source(
    spg_t source,
    core_id_t birth_shard,
    seastar::foreign_ptr<Ref<PG>> source_pg);

  // Consumer side: wait until `n` distinct sources have arrived, then
  // return them and clear the rendezvous state.  Returns an empty map if
  // reset_merge_rendezvous() breaks the wait (e.g. PG stop or merge cancel).
  // 等齐指定数量后接管所有源组，等待被打断时得到空表。
  seastar::future<merge_source_map_t> collect_merge_sources(std::size_t n);

  // Drop in-flight handoffs and reset the semaphore.  Call on PG stop or
  // after Seastore cross-shard cancel so a failed try cannot leave stale
  // sources for the next epoch.
  // 停机或取消合并时唤醒等待者并释放未消费的引用。
  void reset_merge_rendezvous();

  // 把源状态合入本组，磁盘变更留在调用方事件事务中。
  void merge_from(
      merge_source_map_t& sources,
      PeeringCtx &rctx,
      unsigned split_bits,
      const pg_merge_meta_t& last_pg_merge_meta);

  // 异步撤销合并就绪标志，停机时等待通知结束。
  void clear_ready_to_merge() final {
    LOG_PREFIX(PG::clear_ready_to_merge);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "clear_ready_to_merge", *this,
      [this] {
        return shard_services.clear_ready_to_merge(pgid.pgid);
      });
  }
  // 标记指定目标与来源尚未满足合并条件。
  void set_not_ready_to_merge_target(pg_t pgid, pg_t src) final {
    LOG_PREFIX(PG::set_not_ready_to_merge_target);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_not_ready_to_merge_target", *this,
      [this, pgid, src] {
        return shard_services.set_not_ready_to_merge_target(pgid, src);
      });
  }
  // 撤销指定源组的合并就绪状态。
  void set_not_ready_to_merge_source(pg_t pgid) final {
    LOG_PREFIX(PG::set_not_ready_to_merge_source);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_not_ready_to_merge_source", *this,
      [this, pgid] {
        return shard_services.set_not_ready_to_merge_source(pgid);
      });
  }
  // 通知目标已就绪，同时带上最后更新、启动和干净版本。
  void set_ready_to_merge_target(eversion_t lu, epoch_t les, epoch_t lec) final {
    LOG_PREFIX(PG::set_ready_to_merge_target);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_ready_to_merge_target", *this,
      // 按值保留判定就绪时的进度，避免发送时重新取值。
      [this, lu, les, lec] {
        return shard_services.set_ready_to_merge_target(pgid.pgid, lu, les, lec);
      });
  }
  // 发布源组就绪时的最后更新版本。
  void set_ready_to_merge_source(eversion_t lu) final {
    LOG_PREFIX(PG::set_ready_to_merge_source);
    SUBDEBUGDPP(osd, "", *this);
    merge_notify_gate.dispatch_in_background(
      "set_ready_to_merge_source", *this,
      [this, lu] {
        return shard_services.set_ready_to_merge_source(pgid.pgid, lu);
      });
  }

  // 激活映射后尝试启动快照清理。
  void on_active_actmap() final;
  // 推进映射时同步待删和已确认清除的快照。
  void on_active_advmap(const OSDMapRef &osdmap) final;

  // 查询集群映射裁剪下界，供状态机决定历史保留范围。
  epoch_t cluster_osdmap_trim_lower_bound() final {
    return shard_services.get_osdmap_tlb();
  }

  // 获得回填额度后通知恢复协调器。
  void on_backfill_reserved() final {
    recovery_handler->on_backfill_reserved();
  }
  // 额度撤销时暂停正在进行的回填。
  void on_backfill_suspended() final {
    recovery_handler->backfill_suspended();
  }

  // 将迁移源获准事件转交恢复协调器。
  void on_pool_migration_source_reserved() final {
    recovery_handler->on_pool_migration_source_reserved();
  }
  // 通知协调器暂停迁移源工作。
  void on_pool_migration_source_suspended() final {
    recovery_handler->on_pool_migration_source_suspended();
  }
  // 迁移目标获准后由协调器接续。
  void on_pool_migration_target_reserved(HBHandle *handle) final {
    recovery_handler->on_pool_migration_target_reserved();
  }
  // 保留是否因目标过满而暂停的原因。
  void on_pool_migration_target_suspended(bool toofull) final {
    recovery_handler->on_pool_migration_target_suspended(toofull);
  }
  // 当前未实现迁移目标预约，误入会终止进程。
  void pool_migration_request_target_reservation() final {
    // TODO - Crimson stub - not implemented yet
    ceph_abort("pool_migration_request_target_reservation not implemented in crimson");
  }
  // 对应的迁移目标释放接口也尚不可用。
  void pool_migration_release_target_reservation() final {
    // TODO - Crimson stub - not implemented yet
    ceph_abort("pool_migration_release_target_reservation not implemented in crimson");
  }

  // 恢复取消时通知已登记的日志恢复操作。
  void on_recovery_cancelled() final {
    cancel_pglog_based_recovery_op();
  }

  // 获得恢复预约后启动基于日志的恢复。
  void on_recovery_reserved() final {
    recovery_handler->start_pglogbased_recovery();
  }


  // 当前忽略字节数和对象数，返回真并未实际预留空间。
  bool try_reserve_recovery_space(
    int64_t primary_num_bytes, int64_t local_num_bytes, int64_t num_objects,
    bool pool_migration) final {
    // TODO
    return true;
  }
  // 与未执行的空间预留配对，此处无资源可释放。
  void unreserve_recovery_space() final {}

  // 在同一事务删除对象及其可能存在的快照索引。
  void remove_maybe_snapmapped_object(
    ceph::os::Transaction &t,
    const hobject_t &soid);

  // 将通用日志访问器的清理请求转换为本组存储操作。
  struct PGLogEntryHandler : public PGLog::LogEntryHandler {
    // 借用所属组以访问集合和池后端。
    PG *pg;
    // 借用外层事务，清理动作随此次日志处理一起提交。
    ceph::os::Transaction *t;
    // 将处理器绑定到本次操作的组与事务。
    PGLogEntryHandler(PG *pg, ceph::os::Transaction *t) : pg(pg), t(t) {}

    // LogEntryHandler
    // 回滚移除对象时同时维护快照索引。
    void remove(const hobject_t &soid) override;
    // 暂存旧对象版本的接口当前为空。
    void try_stash(const hobject_t &hoid, version_t v) override {
      // TODO
    }
    // 此接口尚未按日志条目执行回滚。
    void rollback(const pg_log_entry_t &entry) override {
      // TODO
    }
    // 前滚时释放不再需要的回滚材料。
    void rollforward(const pg_log_entry_t &entry) override;
    // 裁剪普通条目所关联的后端数据。
    void trim(const pg_log_entry_t &entry) override;
    // 对对象已删除的条目执行专门清理。
    void trim_after_remove(const pg_log_entry_t &entry) override;
    // 更新各非主分块的部分写连续版本范围。
    void partial_write(pg_info_t *info,
                       eversion_t previous_version,
                       const pg_log_entry_t &entry
      ) override;

    // the backend interface of the visitors in osd/PGLogTrimmer.h
    // 允许裁剪访问器取得所属 PG。
    PG *get_parent() {
      return pg;
    }
    // 按代次精确删除回滚副本。
    void trim_rollback_object(
      const hobject_t &hoid,
      version_t gen,
      ceph::os::Transaction *t);
    // 提供纠删码布局以解释条带操作。
    const ECUtil::stripe_info_t &ec_get_sinfo();
    // 查询后端记录的对象映射代次。
    std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid);
    // 提交后才清除读路径仍需使用的映射日志条目。
    bool remove_ec_omap_journal_entry(
      const hobject_t &hoid,
      const ECOmapJournalEntry &entry);
    // 由纠删码后端按版本裁剪删除记录。
    void omap_trim_delete_from_journal(
      const hobject_t &hoid,
      const version_t version);
    // 仅丢失删除路径需要此接口，当前调用会终止。
    bool object_exists(const ghobject_t &oid);
  };
  // 新建绑定到调用方事务的日志处理器。
  PGLog::LogEntryHandlerRef get_log_handler(
    ceph::os::Transaction &t) final {
    return std::make_unique<PG::PGLogEntryHandler>(this, &t);
  }

  // Crimson 不支持从此入口重建带删除记录的缺失集合。
  void rebuild_missing_set_with_deletes(PGLog &pglog) final {
    ceph_assert(0 == "Impossible for crimson");
  }

  PerfCounters &get_peering_perf() final {
    return shard_services.get_recoverystate_perf_logger();
  }
  PerfCounters &get_perf_logger() final {
    return shard_services.get_perf_logger();
  }

  void log_state_enter(const char *state) final;
  void log_state_exit(
    const char *state_name, utime_t enter_time,
    uint64_t events, utime_t event_dur) final;

  void dump_recovery_info(Formatter *f) const final {
  }

  OstreamTemp get_clog_info() final {
    // not needed yet: replace with not a stub (needs to be wired up to monc)
    return OstreamTemp(CLOG_INFO, nullptr);
  }
  OstreamTemp get_clog_debug() final {
    // not needed yet: replace with not a stub (needs to be wired up to monc)
    return OstreamTemp(CLOG_DEBUG, nullptr);
  }
  OstreamTemp get_clog_warn() {
    // not needed yet: replace with not a stub (needs to be wired up to monc)
    return OstreamTemp(CLOG_WARN, nullptr);
  }
  OstreamTemp get_clog_error() final {
    // not needed yet: replace with not a stub (needs to be wired up to monc)
    return OstreamTemp(CLOG_ERROR, nullptr);
  }

  // 租约比较使用分片服务提供的单调时间。
  ceph::signedspan get_mnow() const final;
  // 按对端编号取得心跳测时信息。
  HeartbeatStampsRef get_hb_stamps(int peer) final;
  // 延迟续租使用安排时的对等重置版本。
  void schedule_renew_lease(epoch_t plr, ceph::timespan delay) final;


  // Utility
  // 查询指定的 PG 状态位。
  bool state_test(uint64_t m) const {
    return peering_state.state_test(m);
  }
  // 撤销状态机中的指定标记。
  void state_clear(uint64_t m) {
    peering_state.state_clear(m);
  }
  // 在状态机中登记新的状态标记。
  void state_set(uint64_t m) {
    peering_state.state_set(m);
  }
  // 判断本组是否已进入干净状态。
  bool is_clean() const {
    return peering_state.is_clean();
  }
  // 检查激活条件，完成对等协商后仍可能为假。
  bool is_active() const {
    return peering_state.is_active();
  }
  // 快照清理等工作要求同时活跃且干净。
  bool is_active_clean() const {
    return peering_state.is_active() && peering_state.is_clean();
  }
  // 根据当前角色判断本地是否为主副本。
  bool is_primary() const final {
    return peering_state.is_primary();
  }
  // 按状态机的非主角色判定处理从副本工作。
  bool is_nonprimary() const {
    return peering_state.is_nonprimary();
  }
  // 查询对等状态，调用者仍须单独核实活跃条件。
  bool is_peered() const final {
    return peering_state.is_peered();
  }
  // 查询基于缺失记录的恢复是否正在进行。
  bool is_recovering() const final {
    return peering_state.is_recovering();
  }
  // 判断是否处于回填阶段。
  bool is_backfilling() const final {
    return peering_state.is_backfilling();
  }
  // 映射推进据此跳过已完成删除标记的组。
  bool is_deleted() const {
    return peering_state.is_deleted();
  }
  // 读取回复使用的用户版本，与内部日志版本分开维护。
  uint64_t get_last_user_version() const {
    return get_info().last_user_version;
  }
  // 指示对等推进是否仍需向监视器报告存活。
  bool get_need_up_thru() const {
    return peering_state.get_need_up_thru();
  }
  // 返回假时复制后端仍向该成员发送日志并等待确认。
  bool should_send_op(pg_shard_t peer, const hobject_t &hoid) final;
  // 返回当前对等区间起始映射版本。
  epoch_t get_same_interval_since() const {
    return get_info().history.same_interval_since;
  }

  // 获取实际主副本的 OSD 和分块编号。
  pg_shard_t get_primary() const {
    return peering_state.get_primary();
  }

  // 返回已连续完整的版本，可能落后于最新更新。
  eversion_t get_last_complete() const {
    return peering_state.get_info().last_complete;
  }

  // 汇总写完成通知时防止乱序回复使提交边界倒退。
  void complete_write(eversion_t v, eversion_t lc) {
    // Crimson can finish different client writes out of at_version order
    // (repop replies / local vs remote). PeeringState::complete_write()
    // assigns pg_committed_to and last_complete_ondisk unconditionally, so a
    // late older completion would move those watermarks backwards and can
    // trip ceph_assert(trim_to <= get_pg_committed_to()) in log_operation().
    // A higher all-shard commit already covers every lower version, so drop
    // the stale completion instead of applying it.
    // See https://tracker.ceph.com/issues/72342
    // 仅丢弃严格落后于已提交进度的通知。
    if (v < peering_state.get_pg_committed_to()) {
      LOG_PREFIX(PG::complete_write);
      SUBDEBUGDPP(osd, "dropping stale completion v {} lc {} pct {}",
		  *this, v, lc, peering_state.get_pg_committed_to());
      return;
    }
    // 将本次写版本和对应的完整版本一并交给状态机。
    peering_state.complete_write(v, lc);
  }

  // 记录指定副本回报的磁盘完整版本。
  void update_peer_last_complete_ondisk(
    pg_shard_t fromosd,
    eversion_t lcod) {
    peering_state.update_peer_last_complete_ondisk(fromosd, lcod);
  }

  // 优先使用池中显式指定的正校验优先级。
  unsigned get_scrub_priority();
  // 新组初始化可追加调用方事务，须等返回任务结束再使用该事务。
  /// initialize created PG
  seastar::future<> init(
    int role,
    const std::vector<int>& up,
    int up_primary,
    const std::vector<int>& acting,
    int acting_primary,
    const pg_history_t& history,
    const PastIntervals& pim,
    ceph::os::Transaction &t);

  // 从已有集合恢复状态并安排初始化事件。
  seastar::future<> read_state(crimson::os::BackendStore store);

  // 过滤过期事件并将其余事件的写入留在上下文中。
  void do_peering_event(PGPeeringEvent& evt, PeeringCtx &rctx);

  // 安装下一版成员关系后推进本组映射等待点。
  void handle_advance_map(cached_map_t next_map, PeeringCtx &rctx);
  // 激活映射并把状态变化交给本轮上下文。
  void handle_activate_map(PeeringCtx &rctx);
  // 使用后续激活共用的上下文初始化状态机。
  void handle_initialize(PeeringCtx &rctx);

  // 组数变化后更新快照索引的对象前缀范围。
  void update_snap_mapper_bits(uint32_t bits) {
    snap_mapper.update_bits(bits);
  }

  // 拆分前让状态机为子组准备统计分配结果。
  void start_split_stats(const std::set<spg_t>& childpgs, std::vector<object_stat_sum_t> *out) {
    peering_state.start_split_stats(childpgs, out);
  }

  // 将分配后的统计随拆分事务写回。
  void finish_split_stats(const object_stat_sum_t& stats, ObjectStore::Transaction &t) {
    peering_state.finish_split_stats(stats, t);
  }

  // 等待父组索引可读后，将对象和对应索引键同批迁移。
  /**
   * Split the PG's collection: move the objects that belong to 'child'
   * into the child's collection, together with their snap mapper keys.
   */
  seastar::future<> split_colls(
    spg_t child,
    int split_bits,
    int seed,
    const pg_pool_t *pool,
    ObjectStore::Transaction &t);

  // 在内存中拆分状态并让子组继承未完成的快照工作。
  void split_into(pg_t child_pgid, Ref<PG> child, unsigned split_bits) {
    peering_state.split_into(child_pgid, &child->peering_state, split_bits);
    // 子组必须按新位数筛选自己负责的克隆。
    child->update_snap_mapper_bits(split_bits);
    // 普通队列和重清标记一起复制，避免重复上报已清除快照。
    child->snap_trimq = snap_trimq;
    child->snap_trimq_repeat = snap_trimq_repeat;
  }

  // 将快照目录标识归一到对应头对象。
  static hobject_t get_oid(const hobject_t& hobj);
  // 由已解析的操作能力决定读、写或独占模式。
  static RWState::State get_lock_type(const OpInfo &op_info);

  // 对象加载区分不存在和元数据损坏。
  using load_obc_ertr = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::object_corrupted>;
  // 在加载错误之外还可因区间改变或停机中断。
  using load_obc_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_obc_ertr>;
  // 由同一中断条件包装本组异步操作和循环。
  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;

public:
  // 对象访问回调持有两个上下文引用并异步返回加载相关错误。
  using with_obc_func_t =
    std::function<load_obc_iertr::future<> (ObjectContextRef, ObjectContextRef)>;

  // 从副本交回提交等待及预制回复，二者的就绪时点不同。
  using handle_rep_op_ret = std::tuple<
    interruptible_future<>, // resolves upon commit
    MURef<MOSDRepOpReply>     // reply message
    >;
  // 外层完成表示事务已发出，内层完成才可回执。
  // outer future resolves upon submission
  using handle_rep_op_fut = interruptible_future<handle_rep_op_ret>;
  // 在本地副本接收并提交复制事务。
  handle_rep_op_fut handle_rep_op(Ref<MOSDRepOp> m);
  // 从主副本消息更新本地组统计。
  void update_stats(const pg_stat_t &stat);
  // 把日志涉及的克隆索引变更加入现有事务。
  interruptible_future<> update_snap_map(
    const std::vector<pg_log_entry_t> &log_entries,
    ObjectStore::Transaction& t);
  // 合入正式日志时分别传入是否有实际对象写和是否异步恢复。
  void log_operation(
    std::vector<pg_log_entry_t>&& logv,
    const std::optional<pg_hit_set_history_t> &hset_history,
    const eversion_t &trim_to,
    const eversion_t &roll_forward_to,
    const eversion_t &pg_commited_to,
    bool transaction_applied,
    ObjectStore::Transaction &txn,
    bool async = false);
  // 清除复制写影响的头对象及全部克隆缓存。
  void clear_repop_obc(
    const std::vector<pg_log_entry_t> &logv);
  // 仅将仍有效的回复送入复制后端。
  void handle_rep_op_reply(const MOSDRepOpReply& m);
  // 写入日志更新后沿跨核连接答复原发送者。
  interruptible_future<> do_update_log_missing(
    Ref<MOSDPGUpdateLogMissing> m,
    crimson::net::ConnectionXcoreRef conn);
  // 核销指定副本的错误日志持久化确认。
  interruptible_future<> do_update_log_missing_reply(
                         Ref<MOSDPGUpdateLogMissingReply> m);


  void print(std::ostream& os) const;
  void dump_primary(Formatter*);
  // 本地错误日志成功后等待尚未确认的其他成员。
  interruptible_future<> complete_error_log(const ceph_tid_t& rep_tid,
                                       const eversion_t& version);
  // 为失败写分配日志版本，本地提交后返回该版本，远端确认由 complete_error_log 收齐。
  interruptible_future<eversion_t> submit_error_log(
    Ref<MOSDOp> m,
    const OpInfo &op_info,
    ObjectContextRef obc,
    const std::error_code e,
    ceph_tid_t rep_tid);
  // 扫描集合并分批清理遗留的临时对象。
  seastar::future<> clear_temp_objects();

  // 纠删码子写的提交信号与预制回复成对返回。
  using handle_rep_write_op_ret = std::tuple<
    interruptible_future<>,          // resolves upon commit
    MURef<MOSDECSubOpWriteReply>     // reply message
    >;
  // 外层完成时子写已入日志，持久化仍须等待内层信号。
  // outer future resolves once the sub-write is in the log
  interruptible_future<handle_rep_write_op_ret> handle_rep_write_op(
    Ref<MOSDECSubOpWrite>);
  // 将远端完整版本和子写结果分别交给状态机与纠删码后端。
  interruptible_future<> handle_rep_write_reply(Ref<MOSDECSubOpWriteReply>);
  // 读取本地分块后将结果发回主分块。
  interruptible_future<> handle_rep_read_op(Ref<MOSDECSubOpRead>);

private:

  // 用每组一把锁互斥快照清理与校验范围预约。
  struct BackgroundProcessLock {
    // 快照事件先进入有序等待阶段，随后再竞争实际锁。
    struct Wait : OrderedConcurrentPhaseT<Wait> {
      static constexpr auto type_name = "PG::BackgroundProcessLock::wait";
    } wait;
    // 两条后台路径均取独占锁，避免清理与校验同时修改或读取同一范围。
    seastar::shared_mutex mutex;

    // 快照清理可能持锁等待子任务的限流额度。
    interruptible_future<> lock_with_op(SnapTrimEvent &st_event) noexcept;
    // 校验先取此锁再申请限流额度，避免与快照清理相互等待。
    interruptible_future<> lock() noexcept;

    // 校验未登记范围就退出时由局部清理器解锁，登记后改由释放范围的路径解锁。
    void unlock() noexcept {
      mutex.unlock();
    }
  } background_process_lock;

  // 合并对象操作自身错误与满池检查的配额、重试和空间错误。
  using run_executer_ertr = crimson::compound_errorator_t<
    OpsExecuter::osd_op_errorator,
    crimson::errorator<
      crimson::ct_error::edquot,
      crimson::ct_error::eagain,
      crimson::ct_error::enospc
      >
    >;
  // 执行过程中还需响应区间变化和关闭异常。
  using run_executer_iertr = crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    run_executer_ertr>;
  // 成功表示子操作执行和容量检查结束，写入仍待提交。
  using run_executer_fut = run_executer_iertr::future<>;
  // 共用执行器顺序执行子操作，失败时还原已修改的对象上下文。
  run_executer_fut run_executer(
    OpsExecuter &ox,
    ObjectContextRef obc,
    const OpInfo &op_info,
    std::vector<OSDOp>& ops);

  // 对象写、错误日志、快照清理和校验摘要修正共用此锁，使版本分配与提交顺序一致。
  seastar::shared_mutex submit_lock;
  // 前一个信号允许释放提交锁，后一个供请求在应答前等待。
  using submit_executer_ret = std::tuple<
    // 提交阶段结束后允许下一操作提交。
    interruptible_future<>,
    // 全部完成后请求才可进入应答阶段。
    interruptible_future<>>;
  // 外层返回两个可分别等待的阶段信号。
  using submit_executer_fut = interruptible_future<
    submit_executer_ret>;
  // 提交延续接管解锁责任，完成延续可能仍借用执行器，调用方须保留它直到完成。
  submit_executer_fut submit_executer(
    OpsExecuter &&ox,
    const std::vector<OSDOp>& ops);

  // 内部请求借此提供与消息相同的执行参数接口。
  struct do_osd_ops_params_t;

  // 执行组级子操作并返回尚未发送的应答。
  interruptible_future<MURef<MOSDOpReply>> do_pg_ops(Ref<MOSDOp> m);

public:
  int do_scrub_ls(const MOSDOp *m, OSDOp *osd_op) const;
  // 首个信号决定何时允许下一笔提交，第二个信号供调用者等待后端完成。
  using rep_op_fut_t = std::tuple<interruptible_future<>,
                                  interruptible_future<>>;
  // 在提交锁内登记预计日志，再将事务及相关对象上下文转交池后端。
  interruptible_future<rep_op_fut_t>
  submit_transaction(
    // 普通客户端写不另传头对象，快照清理同时修改克隆和头对象时才传入 head_obc。
    ObjectContextRef&& obc,
    ObjectContextRef&& new_clone,
    ObjectContextRef&& rollback_to,
    ObjectContextRef&& head_obc,
    ceph::os::Transaction&& txn,
    osd_op_params_t&& oop,
    std::vector<pg_log_entry_t>&& log_entries);

  // 仅活跃主副本接收残留克隆对应的重清请求。
  /// Trim again snaps that were already purged, but still have clones
  /// mapped to them (as found by the OSD's purged-snaps scrub).
  /// Ignored unless the PG is an active primary.
  void queue_snap_retrim(std::span<const snapid_t> snaps);
  // 扫描本组前缀，按快照编号返回去重后的已清除残留项。
  /// the snaps that were purged (according to 'purged'), but still have
  /// clones mapped to them in this PG's snap-mapper. Sorted and unique.
  /// Mappings of clones that are not in this PG (left behind by a PG
  /// split) are ignored.
  seastar::future<std::vector<snapid_t>> find_purged_strays(
    const ceph::osd::purged_snaps::index_t& purged);

private:
  // 主副本将待修对象登记为本地缺失并等待紧急恢复。
  interruptible_future<> repair_object(
    const hobject_t& oid,
    eversion_t& v);
  // 装入头对象时按持久记录重建断线订阅。
  /// rebuild obc->watchers from the persisted oi.watchers (active primary only)
  void populate_obc_watchers(ObjectContextRef &obc);
  // 分批处理一个快照，返回是否停止外层清理循环。
  interruptible_future<seastar::stop_iteration> trim_snap(
    snapid_t to_trim,
    bool needs_pause);
  // 将本组清除记录持久化后共享给其他副本。
  /// record a trimmed snap in the PG's info.purged_snaps (persisted,
  /// and shared with the replicas)
  interruptible_future<> mark_snap_purged(snapid_t snap);
  // 监视器确认全池已清除后缩减本组待上报集合。
  /// remove from info.purged_snaps the snaps that the monitor marked as
  /// purged in this osdmap (as Classic's PG::on_active_advmap()). Without
  /// this, the snaps recorded by mark_snap_purged() are never removed.
  /// The change is persisted with the peering context of the map advance.
  void drop_purged_snaps(const OSDMap &osdmap);
  // 另起启动操作以免嵌套当前中断条件。
  /// Re-trigger snap trimming, e.g. after scrub completion (snap trimming
  /// is deferred while the PG is scrubbing) or after new snaps were
  /// queued for trimming. Spawns a SnapTrimInitiate operation to avoid
  /// nesting interrupt conditions.
  void kick_snap_trim(std::string_view reason);
  // 统一核验活跃、干净和校验占用条件后消费队列。
  /// Initiate the snap trim loop with all state checks. Called from
  /// SnapTrimInitiate and on_active_actmap().
  void initiate_snap_trim();

private:
  // 等待本 PG 安装所需映射版本的请求汇集于此。
  PG_OSDMapGate osdmap_gate;
  // 借用归属执行分片的服务，跨核存储访问按索引另行分派。
  ShardServices &shard_services;


public:
  // 复制映射引用，便于异步调用保留当前版本。
  cached_map_t get_osdmap() const { return peering_state.get_osdmap(); }
  // 以当前映射和预计末尾的下一序号构造版本，调用本身不推进计数。
  eversion_t get_next_version() {
    return eversion_t(get_osdmap_epoch(),
		      projected_last_update.version + 1);
  }
  // 提供创建本组操作和转发消息的分片服务。
  ShardServices& get_shard_services() final {
    return shard_services;
  }
  DoutPrefixProvider* get_dpp() final {
    return this;
  }
  // 发出停机信号并等待通知和各后端结束。
  seastar::future<> stop();
private:
  // 对应一轮恢复的事务完成回调，执行时需排除过期通知。
  class C_PG_FinishRecovery : public Context {
  public:
    // 绑定发起该轮恢复的组。
    explicit C_PG_FinishRecovery(PG &pg) : pg(pg) {}
    // 仍干净且回调身份有效时才执行最终通知。
    void finish(int r) override;
  private:
    // 借用 PG，回调自身不增加组的引用计数。
    PG& pg;
  };
  // 本组拥有的复制或纠删码数据后端。
  std::unique_ptr<PGBackend> backend;
  // 执行对象拉取、推送并维护在途恢复等待者。
  std::unique_ptr<RecoveryBackend> recovery_backend;
  // 协调日志恢复和回填，使用上面的恢复后端。
  std::unique_ptr<PGRecovery> recovery_handler;
  // 仅记录当前有效回调的身份，切换区间时清空。
  C_PG_FinishRecovery *recovery_finisher;

  // 记录已分配的末尾版本，可能领先于组级提交进度。
  eversion_t projected_last_update;

public:
  // 本组对等状态、日志、成员与缺失信息的共同来源。
  PeeringState peering_state;

  // 等待对象恢复，真表示仍找不到来源，假表示可继续。
  interruptible_future<bool> do_recover_missing(
    const hobject_t& soid,
    const osd_reqid_t& reqid);

  // scrub state
  friend class ScrubScan;
  friend class ScrubFindRange;
  friend class ScrubReserveRange;
  friend class ScrubSleep;
  friend class ScrubDigestUpdate;
  friend class ScrubSnapMapperRepair;
  friend class scrub::PGScrubber;
  template <typename T> friend class RemoteScrubEventBaseT;

  // 管理本组校验计划、范围占用和待持久化写入。
  scrub::PGScrubber scrubber;

  // 结合候选级别和 OSD 限制返回本次调度结果。
  seastar::future<scrub::schedule_result_t> start_scrubbing(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions osd_restrictions);
  // 显式校验请求由校验器直接接收，此监听入口不可达。
  void scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type) final;
  // 池参数改变时刷新未排队的主副本校验任务。
  void on_scrub_schedule_input_change();

  // 按对象标识保存可复用的上下文和订阅状态。
  ObjectContextRegistry obc_registry;
  // 负责加载和协调对象访问，区间变化时通知在途使用者。
  ObjectContextLoader obc_loader;

private:
  // 把快照索引读写适配到本组集合与存储事务。
  OSDriver osdriver;
  // 维护快照到克隆对象的映射并按本组哈希前缀筛选。
  SnapMapper snap_mapper;
public:
  // PeeringListener
  // 生成主副本供 OSD 采集的统计快照。
  void publish_stats_to_osd() final;
  // 废弃已发布快照和待刷新标记。
  void clear_publish_stats() final;
  // 没有已发布快照时返回空值，有增量时先刷新已有缓存。
  /// the stats last published by this PG, or nullopt if there are none
  /// (e.g. at the start of a new interval, before peering publishes them)
  std::optional<pg_stat_t> get_stats();
  // 将单个对象操作的统计差额计入组状态和校验。
  void apply_stats(
    const hobject_t &soid,
    const object_stat_sum_t &delta_stats) final;

private:
  // 最近一次生成的上报内容，空值表示目前无可采集快照。
  std::optional<pg_stat_t> pg_stats;
  // 合并高频写的统计变化，采集或达到发布间隔时刷新。
  bool stats_publish_dirty = false;
  // 低精度时钟记录上次发布尝试，主动刷新间隔为五百毫秒。
  seastar::lowres_clock::time_point last_stats_publish =
    seastar::lowres_clock::time_point::min();
  DynamicPerfStats dp_stats;

public:
  void add_client_request_lat(
    const ClientRequest& req,
    size_t inb,
    size_t outb,
    const utime_t &lat) {
    if (dp_stats.is_enabled()) {
      dp_stats.add(pg_whoami.osd, get_info(), req, inb, outb, lat);
    }
  }
  void set_dynamic_perf_stats_queries(
    const std::list<OSDPerfMetricQuery> &queries) {
    dp_stats.set_queries(queries);
  }
  void get_dynamic_perf_stats(DynamicPerfStats *stats) {
    std::swap(dp_stats, *stats);
  }
  // 为恢复操作提供包装同一事务的存储驱动。
  OSDriver &get_osdriver() final {
    return osdriver;
  }
  // 借用本组快照索引以维护克隆映射。
  SnapMapper &get_snap_mapper() final {
    return snap_mapper;
  }
  // 获取实际执行恢复传输的后端，所有权仍在 PG。
  RecoveryBackend* get_recovery_backend() final {
    return recovery_backend.get();
  }
  // 获取推进恢复任务的协调器。
  PGRecovery* get_recovery_handler() final {
    return recovery_handler.get();
  }
  // 提供本组内嵌校验器以同步在途写状态。
  scrub::PGScrubber* get_scrubber() final {
    return &scrubber;
  }
  // 恢复流程借此更新对等状态。
  PeeringState& get_peering_state() final {
    return peering_state;
  }
  // 只读路径可直接查询对等状态而不转移所有权。
  const PeeringState& get_peering_state() const {
    return peering_state;
  }
  // 判断是否已建立回填状态，再读取扫描进度。
  bool has_backfill_state() const {
    return (bool)(recovery_handler->backfill_state);
  }
  // 调用前必须确认当前存在回填状态。
  const BackfillState& get_backfill_state() const {
    return *recovery_handler->backfill_state;
  }
  // 返回已开始处理的位置，推送可能仍在途中。
  hobject_t get_last_backfill_started() const {
    return get_backfill_state().get_last_backfill_started();
  }
  // 判断指定映射版本之后是否发生过对等重置。
  bool has_reset_since(epoch_t epoch) const final {
    return peering_state.pg_has_reset_since(epoch);
  }

  // 从本地日志取得当前缺失记录。
  const pg_missing_tracker_t& get_local_missing() const {
    return peering_state.get_pg_log().get_missing();
  }
  // 返回最近一次对等重置的映射版本。
  epoch_t get_last_peering_reset() const final {
    return peering_state.get_last_peering_reset();
  }
  // 获取当前写入涉及的服务和恢复成员。
  const std::set<pg_shard_t> &get_acting_recovery_backfill() const {
    return peering_state.get_acting_recovery_backfill();
  }
  // 仅需分块编号时直接使用状态机维护的编号集。
  const shard_id_set &get_acting_recovery_backfill_shard_id_set() const {
    return peering_state.get_acting_recovery_backfill_shard_id_set();
  }
  // 判断指定副本是否接收回填。
  bool is_backfill_target(pg_shard_t osd) const {
    return peering_state.is_backfill_target(osd);
  }
  // it's also ECListener's method
  // 通知状态机开始为指定副本恢复此对象。
  void begin_peer_recover(pg_shard_t peer, const hobject_t oid) final {
    peering_state.begin_peer_recover(peer, oid);
  }
  // 编码复制事务时以对端共同支持的特性为限。
  uint64_t min_peer_features() const {
    return peering_state.get_min_peer_features();
  }
  // 按缺失对象查询可能提供恢复数据的分块集合。
  const std::map<hobject_t, std::set<pg_shard_t>>&
  get_missing_loc_shards() const {
    return peering_state.get_missing_loc().get_missing_locs();
  }
  // 反向按对端身份查其尚缺哪些对象。
  const std::map<pg_shard_t, pg_missing_t> &get_shard_missing() const {
    return peering_state.get_peer_missing();
  }
  // 中断条件用当前区间起点与任务启动版本比较。
  epoch_t get_interval_start_epoch() const {
    return get_info().history.same_interval_since;
  }
  // 查询指定分块的缺失视图，未知远端允许返回空指针。
  const pg_missing_const_i* maybe_get_shard_missing(pg_shard_t shard) const {
    // 本地记录直接来自本地日志。
    if (shard == pg_whoami) {
      return &get_local_missing();
    } else {
      auto it = peering_state.get_peer_missing().find(shard);
      // 未收集对端信息时不能将未知当作没有缺失。
      if (it == peering_state.get_peer_missing().end()) {
	return nullptr;
      } else {
	return &it->second;
      }
    }
  }
  // 要求缺失视图已存在的调用方使用此接口。
  const pg_missing_const_i &get_shard_missing(pg_shard_t peer) const override {
    auto m = maybe_get_shard_missing(peer);
    assert(m);
    return *m;
  }

  // 重复请求可复用的版本和总返回码，不包含逐项输出。
  struct complete_op_t {
    // 客户端可见的用户版本。
    const version_t user_version;
    // 关联原写入提交进度的内部版本。
    const eversion_t version;
    // 原操作总返回码，失败写也可命中。
    const int err;
  };
  // 保存已分配但尚未转入正式日志的条目。
  ProjectedLog projected_log;
  // 请求号未命中返回空值，命中后是否等待在途提交取决于池后端。
  interruptible_future<std::optional<complete_op_t>>
  already_complete(const osd_reqid_t& reqid);
  // 仅查日志并填充结果，不等待复制完成。
  bool check_in_progress_op(
    const osd_reqid_t& reqid,
    eversion_t *version,
    version_t *user_version,
    int *return_code,
    std::vector<pg_log_op_return_item_t> *op_returns) const;
  // 取得调度恢复操作所用的优先级。
  int get_recovery_op_priority() const {
    return peering_state.get_recovery_op_priority();
  }
  // 按本组统计估算每个对象的平均字节数。
  int64_t get_average_object_size() {
    const auto& stats = get_info().stats.stats.sum;
    auto num_objects = stats.num_objects;
    auto num_bytes =   stats.num_bytes;

    // 对象计数非正时无法估算，返回零。
    if (num_objects <= 0)
      return 0;

    // 整数相除舍弃不足一字节的余数。
    return num_bytes / num_objects;
  }
  // 当前直接返回就绪，未把找不到的对象标记为丢失。
  seastar::future<> mark_unfound_lost(int) {
    // TODO: see PrimaryLogPG::mark_all_unfound_lost()
    return seastar::now();
  }
  // 按任务启动版本发起缺失来源探询。
  interruptible_future<> find_unfound(epoch_t epoch_started);
  // 检查是否仍有无法定位来源的对象。
  bool have_unfound() const {
    return peering_state.have_unfound();
  }

  // 请求或回复任一早于重置都视为过期。
  bool old_peering_msg(epoch_t reply_epoch, epoch_t query_epoch) const;

  // 对自带映射版本的复制消息直接取其版本过滤。
  template <typename MsgType>
  bool can_discard_replica_op(const MsgType& m) const {
    return can_discard_replica_op(m, m.get_map_epoch());
  }

  // 记录当前可取消的日志恢复操作。
  void set_pglog_based_recovery_op(PglogBasedRecovery *op) final;
  // 只清空登记，不对任务发送取消。
  void reset_pglog_based_recovery_op() final;
  // 先取消仍登记的任务再清空指针。
  void cancel_pglog_based_recovery_op();

private:
  // instead of seastar::gate, we use a boolean flag to indicate
  // whether the system is shutting down, as we don't need to track
  // continuations here.
  // 供中断条件和异步入口查询，单独设置它不会排空任务。
  bool stopping = false;

  // Rendezvous state owned by the target PG of a pending merge.
  // sources is keyed by source pgid so re-registration is naturally
  // idempotent; arrivals is signaled exactly once per first insert.
  // 合并目标在本核维护一轮源组交接状态。
  struct merge_rendezvous_t {
    // 每个源组只保留一个跨核引用和出生核。
    merge_source_map_t sources;
    // 从零开始，每个新来源增加一个许可。
    seastar::semaphore arrivals{0};
  };
  // 合并取消后整组替换，避免下一轮消费遗留许可。
  merge_rendezvous_t merge_rendezvous;

  // PeeringListener merge callbacks must remain void, but they trigger async
  // mon notifies in ShardServices. Gate them here so failures are logged and
  // PG::stop() waits for them to drain.
  // 跟踪合并就绪通知，停机时等待已启动的发送结束。
  crimson::common::Gated merge_notify_gate;
  // 单独跟踪向映射服务发布主角色的后台任务。
  crimson::common::Gated pg_mapping_notify_gate;

  // 客户端在本组可服务前等待，区间切换也会唤醒以检查中断。
  PGActivationBlocker wait_for_active_blocker;
  // 非拥有指针，空值表示当前未登记日志恢复操作。
  PglogBasedRecovery* pglog_based_recovery_op = nullptr;

  friend std::ostream& operator<<(std::ostream&, const PG& pg);
  friend class ECRepRequest;
  friend class ClientRequest;
  friend struct CommonClientRequest;
  friend class PGAdvanceMap;
  template <class T>
  friend class PeeringEvent;
  friend class RepRequest;
  friend class RecoverySubRequest;
  friend class LogMissingRequest;
  friend class LogMissingRequestReply;
  friend class PGPCTRequest;
  friend struct PGFacade;
  friend class InternalClientRequest;
  friend class WatchTimeoutRequest;
  friend class SnapTrimEvent;
  friend class SnapTrimObjSubEvent;
  friend class SnapTrimInitiate;
  friend ECBackend;
private:

  // 为可能被扫描跳过的对象补排独立推送。
  void enqueue_push_for_backfill(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);
  // 为回填目标补排指定版本的删除。
  void enqueue_delete_for_backfill(
    const hobject_t &obj,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers);

  // 按来源下线版本和最近对等重置过滤副本消息。
  bool can_discard_replica_op(const Message& m, epoch_t m_map_epoch) const;
  // 判断客户端是否会因换主、直读区间变化或拆分而重新发送。
  bool can_discard_op(const MOSDOp& m) const;
  // 摘除缓存对象上的订阅，再丢弃旧连接状态。
  void context_registry_on_change();
  // 仅检查本地日志跟踪的缺失对象。
  bool is_missing_object(const hobject_t& soid) const final {
    return get_local_missing().is_missing(soid);
  }
  // 本地缺失或现有服务成员不能满足后端可读条件时返回真。
  bool is_unreadable_object(const hobject_t &oid,
			    eversion_t* v = 0) const final {
    // 本地已缺失时短路，后面的可选版本输出不会被填充。
    return is_missing_object(oid) ||
      !peering_state.get_missing_loc().readable_with_acting(
	oid, get_actingset(), v);
  }

  // check if any head or clone of this object is missing
  // 头对象和任一克隆都纳入同一次缺失检查。
  bool is_missing_head_and_clones(const hobject_t &hoid);

  // 按指定对端的缺失表核实对象是否尚未送达。
  bool is_missing_on_peer(
    const pg_shard_t &peer,
    const hobject_t &soid) const {
    return peering_state.get_peer_missing(peer).is_missing(soid);
  }
  // 判断同步副本缺失或在途回填是否影响当前对象。
  bool is_degraded_or_backfilling_object(const hobject_t& soid) const;
  // 取实际服务成员供可读性判定。
  const std::set<pg_shard_t> &get_actingset() const {
    return peering_state.get_actingset();
  }
  // 异步恢复目标通过新日志事件更新本地缺失状态。
  void add_local_next_event(const pg_log_entry_t& e) override {
    peering_state.add_local_next_event(e);
  }
  // 向对等状态机报告本地写入已应用。
  void op_applied(const eversion_t &applied_version) override;
  // 纠删码子写应用后通知等待该版本的校验器。
  void on_sub_write_applied(const eversion_t &at_version) override {
    scrubber.on_log_update(at_version);
  }

private:
  friend class IOInterruptCondition;
  friend class ReplicatedBackend;
  // 保存一笔错误日志更新尚未满足的确认条件。
  struct log_update_t {
    // 本地和每个目标副本各占一个集合项，顺序不影响计数。
    std::set<pg_shard_t> waiting_on;
    // 本地先完成时由最后到达的远端确认唤醒等待者。
    seastar::shared_promise<> all_committed;
  };

  // 以复制事务号区分并行更新，区间改变时清空。
  std::map<ceph_tid_t, log_update_t> log_entry_update_waiting_on;
  // snap trimming
  // 按快照编号区间组织待清理任务，成功后才移除。
  interval_set<snapid_t> snap_trimq;
  /// snaps in snap_trimq that were queued again by queue_snap_retrim().
  /// The monitor has already purged them: once trimmed, they are not to
  /// be reported as purged (i.e. added to info.purged_snaps).
  /// Note that such a snap is usually no longer in info.purged_snaps:
  /// on activation, that set is limited to the snaps that are still in
  /// the pool's removed_snaps_queue.
  // 待清理集合中已被监视器确认的子集，完成后不重复上报。
  std::set<snapid_t> snap_trimq_repeat;

  // 当前迁移边界计算未实现，调用者得到空值。
  std::optional<hobject_t> consider_updating_migration_watermark(
    std::set<hobject_t> &deleted, const eversion_t &version) override;
};

// 为内部对象操作提供执行器所需的消息访问接口。
struct PG::do_osd_ops_params_t {
  // 返回借用的跨核连接引用。
  crimson::net::ConnectionXcoreRef &get_connection() const {
    return conn;
  }
  // 提供内部操作使用的请求标识。
  osd_reqid_t get_reqid() const {
    return reqid;
  }
  // 读取构造内部操作时指定的修改时间。
  utime_t get_mtime() const {
    return mtime;
  };
  // 返回该请求记录的映射版本。
  epoch_t get_map_epoch() const {
    return map_epoch;
  }
  // 取得发起实体的名称和地址。
  entity_inst_t get_orig_source_inst() const {
    return orig_source_inst;
  }
  // 读取内部请求声明的协议能力位。
  uint64_t get_features() const {
    return features;
  }
  // Only used by InternalClientRequest, no op flags
  // 内部请求不携带客户端标志，任意查询都为假。
  bool has_flag(uint32_t flag) const {
    return false;
  }

  // Only used by ExecutableMessagePimpl
  // 执行器需要来源名称时从原始实体中提取。
  entity_name_t get_source() const {
    return orig_source_inst.name;
  }

  // 返回本次内部操作携带的快照编号。
  snapid_t get_snapid() const {
    return snapid;
  }

  // 引用调用方持有的连接，参数对象自身不接管连接变量。
  crimson::net::ConnectionXcoreRef &conn;
  // 供执行器标识本次操作的请求号。
  osd_reqid_t reqid;
  // 记录内部操作的修改时间。
  utime_t mtime;
  // 保留构造请求时的映射版本。
  epoch_t map_epoch;
  // 原始发起实体，订阅超时时来自订阅者记录。
  entity_inst_t orig_source_inst;
  // 供执行器解释请求能力的位掩码。
  uint64_t features;
  // 选择操作涉及的快照视图。
  snapid_t snapid;
};

std::ostream& operator<<(std::ostream&, const PG& pg);

// 使用非线程安全的侵入式计数增加本地 PG 引用。
inline void intrusive_ptr_add_ref(const PG* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_add_ref(
    static_cast<const boost::intrusive_ref_counter<
      PG, boost::thread_unsafe_counter>*>(p));
}
// 在引用所属执行环境释放计数，最后一个引用负责销毁对象。
inline void intrusive_ptr_release(const PG* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_release(
    static_cast<const boost::intrusive_ref_counter<
      PG, boost::thread_unsafe_counter>*>(p));
}

}
