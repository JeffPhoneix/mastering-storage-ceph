// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "pg.h"

#include <algorithm>
#include <functional>

#include <boost/range/adaptor/filtered.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <boost/range/algorithm/max_element.hpp>
#include <boost/range/numeric.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>

#include <seastar/util/defer.hh>

#include "include/utime_fmt.h"

#include "common/hobject.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"

#include "osd/OSDMap.h"
#include "osd/PGLogTrimmer.h"
#include "osd/osd_types_fmt.h"

#include "os/Transaction.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/pg_meta.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/osd_operations/osdop_params.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/background_recovery.h"
#include "crimson/osd/osd_operations/snaptrim_event.h"
#include "crimson/osd/pg_recovery.h"
#include "crimson/osd/replicated_recovery_backend.h"
#include "crimson/osd/watch.h"
#include "osd/scrubber_common.h"

using std::ostream;
using std::set;
using std::string;
using std::vector;

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace std::chrono {
std::ostream& operator<<(std::ostream& out, const signedspan& d)
{
  auto s = std::chrono::duration_cast<std::chrono::seconds>(d).count();
  auto ns = std::abs((d % 1s).count());
  fmt::print(out, "{}{}s", s, ns ? fmt::format(".{:0>9}", ns) : "");
  return out;
}
}

namespace crimson::osd {

using crimson::common::local_conf;

// 在所属执行分片上组装一个 PG，副本身份和存储索引由调用方分别传入。
PG::PG(
  spg_t pgid,
  pg_shard_t pg_shard,
  store_index_t store_index,
  crimson::os::CollectionRef coll_ref,
  pg_pool_t&& pool,
  std::string&& name,
  cached_map_t osdmap,
  ShardServices &shard_services,
  ec_profile_t profile)
  : pgid{pgid},
    // 调用方用本地 OSD 编号和组标识中的分块号构造副本身份。
    pg_whoami{pg_shard},
    coll_ref{coll_ref},
    // 后续事务按此索引选择存储实例，集合引用限定操作范围。
    store_index{store_index},
    // 将 PG 日志和状态定位到本组专用的元数据对象。
    pgmeta_oid{pgid.make_pgmeta_oid()},
    osdmap_gate("PG::osdmap_gate"),
    shard_services{shard_services},
    // 按池类型创建数据后端，交给它同一集合及本 PG 的回调接口。
    backend(
      PGBackend::create(
	pgid.pgid,
	pg_shard,
	pool,
        *this,
	coll_ref,
	shard_services,
	profile,
	*this,
	*this)),
    // 恢复后端复用数据后端和集合，按池的冗余方式重建对象。
    recovery_backend(
       RecoveryBackend::create(
	pool,
	*this,
        shard_services,
        coll_ref,
        backend.get())),
    // 由 PGRecovery 协调缺失对象的恢复进度。
    recovery_handler(
      std::make_unique<PGRecovery>(this)),
    // 用初始映射和本地副本身份建立对等状态机，事件产生的动作回调本 PG。
    peering_state(
      shard_services.get_cct(),
      pg_shard,
      pgid,
      PGPool(
	osdmap,
	pgid.pool(),
	pool,
	name),
      osdmap,
      PG_FEATURE_CRIMSON_ALL,
      this,
      this),
    scrubber(*this),
    // 对象上下文缓存采用当前执行分片的配置。
    obc_registry{
      local_conf()},
    // 加载器从后端读取元数据，装入上下文时重建持久订阅对应的内存状态。
    obc_loader{
      obc_registry,
      *backend.get(),
      *this,
      [this](ObjectContextRef &obc) { populate_obc_watchers(obc); }},
    // 快照索引通过同一存储实例上的专用对象读写。
    osdriver(
      shard_services.get_store(store_index),
      coll_ref,
      pgid.make_snapmapper_oid()),
    // 用池、分块和当前拆分位数限定本组负责的快照索引范围。
    snap_mapper(
      this->shard_services.get_cct(),
      &osdriver,
      pgid.ps(),
      pgid.get_split_bits(pool.get_pg_num()),
      pgid.pool(),
      pgid.shard),
    wait_for_active_blocker(this)
{
  // 启动校验状态机，使其能接收后续激活通知。
  scrubber.initiate();
  // MissingLoc takes ownership of the predicates.
  // 将可读和可恢复的判定交给缺失位置追踪器，两种条件由池后端定义。
  peering_state.set_backend_predicates(
    backend->get_is_readable_predicate(),
    backend->get_is_recoverable_predicate());
  // 允许等待初始版本及更早映射的操作继续。
  osdmap_gate.got_map(osdmap->get_epoch());
}

PG::~PG() {}

// 推进映射发现新增封禁项后，检查已加载对象上的订阅者。
void PG::check_blocklisted_watchers()
{
  logger().debug("{}", __func__);
  // 遍历缓存中的对象上下文，无需扫描集合中的全部对象。
  obc_registry.for_each([this](ObjectContextRef obc) {
    assert(obc);
    // 同一对象可以有多个订阅，逐个核实归属和连接地址。
    for (const auto& [key, watch] : obc->watchers) {
      assert(watch->get_pg() == this);
      const auto& ea = watch->get_peer_addr();
      logger().debug("watch: Found {} cookie {}. Checking entity_add_t {}",
                     watch->get_entity(), watch->get_cookie(), ea);
      // 地址被封禁时走订阅超时路径，由该路径清理订阅。
      if (get_osdmap()->is_blocklisted(ea)) {
        logger().info("watch: Found blocklisted watcher for {}", ea);
        // 超时路径先留存连接再发起取消订阅，完成时有原连接才发送断开通知。
        watch->do_watch_timeout();
      }
    }
  });
}

// 对等重置时用空事务异步冲刷集合，完成后解除恢复消息的发送阻塞。
bool PG::try_flush_or_schedule_async() {
  logger().debug("PG::try_flush_or_schedule_async: flush ...");
  // 排在先前事务之后提交，调用方无需在此等待存储返回。
  (void)crimson::os::with_store_do_transaction(
    shard_services.get_store(store_index),
    coll_ref, ceph::os::Transaction{}
  ).then(
    // 按值保存发起时的映射版本，避免把旧事务的完成通知算到新区间。
    [this, epoch=get_osdmap_epoch()]() {
    // 空事务成功后才投递事件，若期间已重置，do_peering_event 会丢弃它。
    return shard_services.start_operation<LocalPeeringEvent>(
	this,
	pg_whoami,
	pgid,
	epoch,
	epoch,
	PeeringState::IntervalFlush());
    });
  // 返回假让状态机暂缓发出恢复消息，收到有效的 IntervalFlush 后再放行。
  return false;
}

// 刷新主副本供 OSD 采集的统计快照，并处理统计计算引起的状态变化。
void PG::publish_stats_to_osd()
{
  LOG_PREFIX(PG::publish_stats_to_osd);
  // 先撤销待发布标记并记录本次尝试的时间。
  stats_publish_dirty = false;
  last_stats_publish = seastar::lowres_clock::now();
  // 从副本不生成主副本的上报内容。
  if (!is_primary())
    return;

  // 将当前校验计划写入统计，避免这次更新再次触发调度。
  peering_state.update_stats_wo_resched(
    [this](pg_history_t& hist,
           pg_stat_t& info) mutable -> void {
      info.scrub_sched_status = scrubber.get_schedule();
    });

  // 记录计算前是否已有待写状态，以识别本次新产生的变化。
  const bool was_dirty = peering_state.debug_has_dirty_state();
  // 对照上次快照准备统计，没有新值时保留原缓存。
  if (auto new_pg_stats = peering_state.prepare_stats_for_publish(
        pg_stats,
        object_stat_collection_t());
      new_pg_stats.has_value()) {
    pg_stats = std::move(new_pg_stats);
  }

  // 只有本次从干净变为脏时才需要另找事务承载写入。
  if (was_dirty || !peering_state.debug_has_dirty_state()) {
    return;
  }

  // 对等事件正在分派时复用其事务，避免抢在集合创建之前写元数据。
  if (peering_state.is_dispatching_peering_event()) {
    // The peering-event dispatch currently in progress
    // (do_peering_event()/handle_advance_map()/handle_activate_map())
    // flushes dirty state into its PeeringCtx transaction, which
    // complete_rctx() submits.  A brand-new PG's collection-creation
    // transaction may still be pending in that rctx, so a standalone
    // transaction here could reach the store before it.
    DEBUGDPP("deferring a new vulnerability/rebuild latch transition "
             "to the current peering event dispatch's write_if_dirty()",
             *this);
    return;
  }

  // Not every caller has a transaction in flight to carry this write
  // (e.g. an op completion callback), so write it now.
  DEBUGDPP("forcing an immediate write for a new vulnerability/rebuild "
           "latch transition", *this);
  ceph::os::Transaction t;
  // 事件外把新状态编码到独立事务。
  peering_state.write_if_dirty(t);
  // 有实际写入才异步提交，函数返回时不等待持久化。
  if (!t.empty()) {
    (void) crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref,
      std::move(t));
  }
}

// 撤销上报快照，同时取消延后刷新的请求。
void PG::clear_publish_stats()
{
  pg_stats.reset();
  stats_publish_dirty = false;
}

// OSD 采集已有快照时补齐上次发布以来的变化。
std::optional<pg_stat_t> PG::get_stats()
{
  // 本区间尚无快照时保持空值，采集端会跳过本组以免上报全零统计。
  if (stats_publish_dirty && pg_stats.has_value()) {
    publish_stats_to_osd();
  }
  return pg_stats;
}

// 把对象操作的统计增量同时交给对等状态机和在线校验。
void PG::apply_stats(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats)
{
  peering_state.apply_op_stats(soid, delta_stats);
  // 校验期间需要按对象跟踪并发修改造成的差额。
  scrubber.handle_op_stats(soid, delta_stats);
  // 仅主副本负责合并频繁的发布请求。
  if (is_primary()) {
    stats_publish_dirty = true;
    // 首次立即生成快照，后续操作距上次发布至少五百毫秒才主动刷新。
    if (!pg_stats.has_value() ||
        seastar::lowres_clock::now() - last_stats_publish >=
          std::chrono::milliseconds(500)) {
      publish_stats_to_osd();
    }
  }
}

// 安排一次带对等重置版本的可读性复查。
void PG::queue_check_readable(epoch_t last_peering_reset, ceph::timespan delay)
{
  // handle the peering event in the background
  logger().debug(
    "{}: PG::queue_check_readable lpr: {}, delay: {}",
    *this, last_peering_reset, delay);
  // 取消旧期限，避免旧回调按过时的租约重新检查。
  check_readable_timer.cancel();
  check_readable_timer.set_callback([last_peering_reset, this] {
    logger().debug(
      "{}: PG::queue_check_readable callback lpr: {}",
      *this, last_peering_reset);
    // 到期后经本地事件队列重入状态机，保留安排时的区间标识。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      last_peering_reset,
      last_peering_reset,
      PeeringState::CheckReadable{});
    });
  // 将相对等待时长换算成低精度定时器的刻度。
  check_readable_timer.arm(
    std::chrono::duration_cast<seastar::lowres_clock::duration>(delay));
}

// 为尚未找到来源的缺失对象探询其他副本。
PG::interruptible_future<> PG::find_unfound(epoch_t epoch_started)
{
  // 没有待查对象时直接完成，不创建对等上下文。
  if (!have_unfound()) {
    return interruptor::now();
  }
  PeeringCtx rctx;
  // 无法再发起探询时按当前任务类型报告停滞。
  if (!peering_state.discover_all_missing(rctx)) {
    if (peering_state.state_test(PG_STATE_BACKFILLING)) {
      logger().debug(
        "{} {} no luck, giving up on this pg for now (in backfill)",
        *this, __func__);
      // 回填路径按启动版本通知状态机，避免影响新区间。
      std::ignore = get_shard_services().start_operation<LocalPeeringEvent>(
        this,
        get_pg_whoami(),
        get_pgid(),
        epoch_started,
        epoch_started,
        PeeringState::UnfoundBackfill());
    // 普通恢复停滞有独立事件，和回填互斥选择。
    } else if (peering_state.state_test(PG_STATE_RECOVERING)) {
      logger().debug(
        "{} {} no luck, giving up on this pg for now (in recovery)",
        *this, __func__);
      std::ignore = get_shard_services().start_operation<LocalPeeringEvent>(
        this,
        get_pg_whoami(),
        get_pgid(),
        epoch_started,
        epoch_started,
        PeeringState::UnfoundRecovery());
    }
  }
  // 将探询生成的消息和事务移交分片服务，返回其完成信号。
  return get_shard_services().dispatch_context(store_index, get_collection_ref(), std::move(rctx));
}

// 分别检查旧区间读权限是否已过期和本区间读租约是否有效。
void PG::recheck_readable()
{
  bool changed = false;
  // 两个期限都与同一次单调时钟采样比较。
  const auto mnow = shard_services.get_mnow();
  if (peering_state.state_test(PG_STATE_WAIT)) {
    auto prior_readable_until_ub = peering_state.get_prior_readable_until_ub();
    // 旧副本仍可能合法读取时，按剩余时长重新排队。
    if (mnow < prior_readable_until_ub) {
      logger().info(
	"{}: {} will wait (mnow {} < prior_readable_until_ub {})",
	*this, __func__, mnow, prior_readable_until_ub);
      queue_check_readable(
	peering_state.get_last_peering_reset(),
	prior_readable_until_ub - mnow);
    } else {
      logger().info(
	"{}:{} no longer wait (mnow {} >= prior_readable_until_ub {})",
	*this, __func__, mnow, prior_readable_until_ub);
      // 到达上界后撤销等待状态并清除旧期限。
      peering_state.state_clear(PG_STATE_WAIT);
      peering_state.clear_prior_readable_until_ub();
      changed = true;
    }
  }
  // 旧区间等待结束也可能仍缺本区间的有效租约。
  if (peering_state.state_test(PG_STATE_LAGGY)) {
    auto readable_until = peering_state.get_readable_until();
    // 零期限表示尚无可用读期限，保持滞后状态。
    if (readable_until == readable_until.zero()) {
      logger().info(
	"{}:{} still laggy (mnow {}, readable_until zero)",
	*this, __func__, mnow);
    // 恰好到期也不能放行，须等新租约。
    } else if (mnow >= readable_until) {
      logger().info(
	"{}:{} still laggy (mnow {} >= readable_until {})",
	*this, __func__, mnow, readable_until);
    } else {
      logger().info(
	"{}:{} no longer laggy (mnow {} < readable_until {})",
	*this, __func__, mnow, readable_until);
      // 仅在当前时间严格早于读期限时清除滞后。
      peering_state.state_clear(PG_STATE_LAGGY);
      changed = true;
    }
  }
  // 状态改变才刷新统计，下面尚未实现等待读请求的重新排队。
  if (changed) {
    publish_stats_to_osd();
    if (!peering_state.state_test(PG_STATE_WAIT) &&
	!peering_state.state_test(PG_STATE_LAGGY)) {
      // TODO: requeue ops waiting for readable
    }
  }
}

// 计算本 PG 希望保留的日志条数。
unsigned PG::get_target_pg_log_entries() const
{
  const unsigned local_num_pgs = shard_services.get_num_local_pgs();
  // 先将整个 OSD 的条目预算均分到执行分片。
  const unsigned local_target =
    local_conf()->osd_target_pg_log_entries_per_osd /
    seastar::this_smp_shard_count();
  const unsigned min_pg_log_entries =
    local_conf()->osd_min_pg_log_entries;
  // 本地有组且分片预算非零时再按组均分。
  if (local_num_pgs > 0 && local_target > 0) {
    // target an even spread of our budgeted log entries across all
    // PGs.  note that while we only get to control the entry count
    // for primary PGs, we'll normally be responsible for a mix of
    // primary and replica PGs (for the same pool(s) even), so this
    // will work out.
    const unsigned max_pg_log_entries =
      local_conf()->osd_max_pg_log_entries;
    // 用配置的每组上下限约束整数均分结果。
    return std::clamp(local_target / local_num_pgs,
		      min_pg_log_entries,
		      max_pg_log_entries);
  } else {
    // fall back to a per-pg value.
    // 无法均分时采用每组最低保留量。
    return min_pg_log_entries;
  }
}

// 等删除状态提交成功后再分批移除集合内容。
void PG::on_removal(ceph::os::Transaction &t) {
  // 删除前不得遗留等待日志确认的事务。
  ceph_assert(log_entry_update_waiting_on.empty());
  // 把首轮删除事件挂到当前事务的提交回调。
  t.register_on_commit(
    new LambdaContext(
      [this](int r) {
      // 提交失败触发断言，成功才延迟投递 DeleteSome。
      ceph_assert(r == 0);
      (void)shard_services.start_operation<LocalPeeringEvent>(
        this, pg_whoami, pgid, float(0.001), get_osdmap_epoch(),
        get_osdmap_epoch(), PeeringState::DeleteSome());
  }));
}

// 区间切换时丢弃旧事务的日志确认记录。
void PG::clear_log_entry_maps()
{
  log_entry_update_waiting_on.clear();
}

// 将本地恢复的异步工作交还纠删码推送路径等待。
void PG::on_local_recover(
  const hobject_t &oid,
  const ObjectRecoveryInfo &recovery_info,
  ObjectContextRef obc,
  bool is_delete,
  ceph::os::Transaction *t)
{
  // Only the EC recovery backend gets here; its handle_push() waits for this
  // before it commits *t. See: https://tracker.ceph.com/issues/84440
  // 后端收集返回的任务，在提交同一事务前等待恢复元数据就绪。
  static_cast<ECRecoveryBackend&>(*recovery_backend).add_local_recover(
    get_recovery_handler()->on_local_recover(
      oid, recovery_info, is_delete, *t));
}

// 激活时用新权威状态重建待清理快照和版本分配起点。
void PG::on_activate(interval_set<snapid_t> snaps)
{
  logger().debug("{}: {} snaps={}", *this, __func__, snaps);
  snap_trimq = std::move(snaps);
  // 上个区间积累的重复清理请求不再沿用。
  snap_trimq_repeat.clear();
  // 后续写入从已知最后更新版本继续分配。
  projected_last_update = peering_state.get_info().last_update;
}

// 从副本激活后通知校验器切换角色。
void PG::on_replica_activate()
{
  logger().debug("{}: {}", *this, __func__);
  scrubber.on_replica_activate();
}

// 区间记录完成后分别决定客户请求能否继续以及需要哪种恢复。
void PG::on_activate_complete(HBHandle *handle)
{
  /* Confusingly, on_activate_complete is invoked when the primary and replicas
   * have recorded the current interval.  At that point, the PG may either become
   * ACTIVE or PEERED, depending on whether the acting set is eligible for client
   * IO.  Only unblock wait_for_active_blocker if we actually became ACTIVE */
  // 仅真正进入活跃态才唤醒请求，完成对等协商仍可能无法服务。
  if (peering_state.is_active()) {
    wait_for_active_blocker.unblock();
  }

  // 优先按缺失记录恢复对象。
  if (peering_state.needs_recovery()) {
    logger().info("{}: requesting recovery",
                  __func__);
    // 延迟投递本地恢复事件，让当前激活回调先退出。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::DoRecovery{});
  // 无需普通恢复时再检查是否需要回填。
  } else if (peering_state.needs_backfill()) {
    logger().info("{}: requesting backfill",
                  __func__);
    // 按当前映射版本申请回填。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::RequestBackfill{});
  } else {
    logger().debug("{}: no need to recover or backfill, AllReplicasRecovered",
		   " for pg: {}", __func__, pgid);
    // 两种工作都不需要时显式报告所有副本已恢复。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      float(0.001),
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      PeeringState::AllReplicasRecovered{});
  }
  // 刷新激活后的统计并通知恢复协调器。
  publish_stats_to_osd();
  recovery_handler->on_activate_complete();
}

// 将 PG 状态、日志和缺失集合的修改并入调用方事务。
void PG::prepare_write(pg_info_t &info,
		       pg_info_t &last_written_info,
		       PastIntervals &past_intervals,
		       PGLog &pglog,
		       bool dirty_info,
		       bool dirty_big_info,
		       bool need_write_epoch,
		       ceph::os::Transaction &t)
{
  std::map<string,bufferlist> km;
  std::string key_to_remove;
  // 普通信息或大块历史信息有变化时才重新编码状态键。
  if (dirty_big_info || dirty_info) {
    // 对照上次写入值生成待写键及失效键，按标志决定是否记录映射版本。
    int ret = prepare_info_keymap(
      shard_services.get_cct(),
      &km,
      &key_to_remove,
      get_osdmap_epoch(),
      info,
      last_written_info,
      past_intervals,
      dirty_big_info,
      need_write_epoch,
      true,
      nullptr,
      this);
    // 编码失败无法形成一致的元数据更新。
    ceph_assert(ret == 0);
  }
  // 即使状态信息未变，日志和缺失集合也可能有独立增量。
  pglog.write_log_and_missing(
    t, &km, coll_ref->get_cid(), pgmeta_oid,
    peering_state.get_pgpool().info.require_rollback());
  // 聚合写入元数据对象的非空键集。
  if (!km.empty()) {
    t.omap_setkeys(coll_ref->get_cid(), pgmeta_oid, km);
  }
  // 编码方式改变时按准备阶段给出的键名删除旧值。
  if (!key_to_remove.empty()) {
    t.omap_rmkey(coll_ref->get_cid(), pgmeta_oid, key_to_remove);
  }
}

// 从上轮游标继续删除，返回下一位置和是否还需分批处理。
std::pair<ghobject_t, bool>
PG::do_delete_work(ceph::os::Transaction &t, ghobject_t _next)
{
  LOG_PREFIX(PG::do_delete_work);
  DEBUGDPP("removing pg {}", *this, pgid);
  // 将集合枚举纳入当前中断条件，每批最多取配置的目标条数。
  auto fut = interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
      shard_services.get_store(store_index),
      coll_ref,
      _next,
      ghobject_t::get_max(),
      local_conf()->osd_target_transaction_size,
      0));

  // 取得本批对象和续扫位置后才能决定是否拆除集合。
  auto [objs_to_rm, next] = fut.get();
  // 枚举为空才进入最后一笔删除事务。
  if (objs_to_rm.empty()) {
    DEBUGDPP("all objs removed, removing coll for {}", *this, pgid);
    // 先移除快照索引和本组元数据，再移除集合本身。
    t.remove(coll_ref->get_cid(), pgid.make_snapmapper_oid());
    t.remove(coll_ref->get_cid(), pgmeta_oid);
    t.remove_collection(coll_ref->get_cid());
    /*
     * Mark the PG as fully deleted *before* dispatching the final
     * RMCOLL transaction.  A PGAdvanceMap may already have been queued
     * (with a Ref<PG>) by an earlier broadcast_map_to_pgs while this
     * PG was still in pg_map, and is now sitting behind these
     * DeleteSome events on the peering pipeline.  Setting the deleted
     * flag now lets that queued PGAdvanceMap detect the situation and
     * skip itself instead of issuing ops on a collection that is
     * about to disappear.
     */
    // 在提交前标记删除完成，使已排队的映射推进跳过此组。
    peering_state.set_delete_complete();
    // 接管并清空调用方事务，防止外层再次提交。
    (void) crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref,
      t.claim_and_reset()).then([this] {
      // 存储成功后才从分片服务移除该 PG。
      return shard_services.remove_pg(pgid);
    });
    // 停止继续枚举，此时异步移除仍可能在途。
    return {next, false};
  } else {
    DEBUGDPP("pg {}, removing {} objects in this batch",
        *this, pgid, objs_to_rm.size());
    // 本批只把普通对象的删除加入事务。
    for (auto &obj : objs_to_rm) {
      // 本组元数据和内部对象留给最终收尾。
      if (obj == pgmeta_oid || obj.is_internal_pg_local()) {
        continue;
      }
      // 其他类似元数据的残留对象仅告警，仍会删除。
      if (obj.is_pgmeta()) {
	WARNDPP("pg {} found stray pgmeta-like {} during PG removal", *this, pgid, obj);
      }
      TRACEDPP("pg {}, removing obj {}", *this, pgid, obj);
      t.remove(coll_ref->get_cid(), obj);
    }
    // 下一轮必须等本批提交成功，以限制在途删除量。
    t.register_on_commit(
      new LambdaContext([this, FNAME](int r) {
      ceph_assert(r == 0);
      DEBUGDPP("triggering more pg delete {}", *this, pgid);
      // 通过本地事件继续，避免在提交回调里直接递归枚举。
      (void) shard_services.start_operation<LocalPeeringEvent>(
        this,
        pg_whoami,
        pgid,
        float(0.001),
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::DeleteSome{});
    }));
    // 保存下批起点并报告尚未结束。
    return {next, true};
  }
}

// 进入干净状态时通知恢复与校验组件，返回事务完成后执行的回调。
Context *PG::on_clean()
{
  recovery_handler->on_pg_clean();
  scrubber.on_primary_active_clean();
  // 留下回调身份，区间改变后可识别失效的完成通知。
  recovery_finisher = new C_PG_FinishRecovery(*this);
  return recovery_finisher;
}

// 分页扫描并清除临时对象，保留正常对象。
seastar::future<> PG::clear_temp_objects()
{
  logger().info("{} {}", __func__, pgid);
  ghobject_t _next;
  ceph::os::Transaction t;
  // 同一配置分别限制枚举条数和累计删除操作数。
  auto max_size = local_conf()->osd_target_transaction_size;
  while(true) {
    // 从上次返回的位置继续，等待本页对象列表。
    auto [objs, next] = co_await crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
      shard_services.get_store(store_index),
      coll_ref, _next, ghobject_t::get_max(), max_size, 0);
    // 枚举结束时提交不足一批的剩余删除。
    if (objs.empty()) {
      if (!t.empty()) {
        co_await crimson::os::with_store_do_transaction(
          shard_services.get_store(store_index),
          coll_ref, std::move(t));
      }
      break;
    }
    for (auto &obj : objs) {
      // 只把临时命名空间的对象加入删除事务。
      if (obj.hobj.is_temp()) {
        t.remove(coll_ref->get_cid(), obj);
      }
    }
    // 即使整页没有临时对象也要推进游标。
    _next = next;
    // 达到上限就移交当前操作，等待完成后复用清空的事务。
    if (t.get_num_ops() >= max_size) {
      co_await crimson::os::with_store_do_transaction(
        shard_services.get_store(store_index),
        coll_ref, t.claim_and_reset());
    }
  }
}

// 逐批清理同一快照，返回值控制外层是否继续处理其他快照。
PG::interruptible_future<seastar::stop_iteration> PG::trim_snap(
  snapid_t to_trim,
  bool needs_pause)
{
  // 内层重复到事件要求停止，暂停策略沿用本轮入参。
  return interruptor::repeat([this, to_trim, needs_pause] {
    logger().debug("{}: going to start SnapTrimEvent, to_trim={}",
                   *this, to_trim);
    // 把索引和目标快照交给可中断操作，等待其结果。
    return shard_services.start_operation_may_interrupt<
      interruptor, SnapTrimEvent>(
      this,
      snap_mapper,
      to_trim,
      needs_pause
    ).second.handle_error_interruptible(
      // 找不到所需条目时设置错误并停止本快照的批处理。
      crimson::ct_error::enoent::handle([this] {
        logger().error("{}: ENOENT saw, trimming stopped", *this);
        peering_state.state_set(PG_STATE_SNAPTRIM_ERROR);
        // 立即公布错误，让外层据此保留队列项。
        publish_stats_to_osd();
        return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
      })
    );
  }).then_interruptible([this, trimmed=to_trim]
                        -> interruptible_future<seastar::stop_iteration> {
    // Trim failed (corrupt clone or ENOENT). Leave the snap queued and
    // stop. Classic snap trimming goes to NotTrimming and keeps the error.
    // 即便内层正常结束也须复查错误位，失败时停止整轮。
    if (peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
      logger().debug("{}: snaptrim_error, leaving snap {} queued",
                     *this, trimmed);
      return interruptor::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::yes);
    }
    logger().debug("{}: trimmed snap={}", *this, trimmed);
    // 确认成功后才移出待清理集合。
    snap_trimq.erase(trimmed);
    // 重清标记随成功一起消耗，监视器已确认的快照无需再报。
    if (snap_trimq_repeat.erase(trimmed) ||
        peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
      // a re-trimmed snap was already purged by the monitor: not to be
      // reported as purged again
      return interruptor::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::no);
    }
    // 普通快照等本地记录写入并发起信息共享后再处理下一项。
    return mark_snap_purged(trimmed).then_interruptible([] {
      return seastar::stop_iteration::no;
    });
  });
}

// 记录本组已清除的快照，供监视器汇总全池进度。
PG::interruptible_future<> PG::mark_snap_purged(snapid_t snap)
{
  // as Classic: the monitor considers a snap purged once all PGs of the
  // pool report it in their purged_snaps
  peering_state.adjust_purged_snaps([snap](auto& purged_snaps) {
    // 区间集合中已有该编号时避免重复插入。
    if (!purged_snaps.contains(snap)) {
      purged_snaps.insert(snap);
    }
  });
  logger().debug("{}: purged_snaps now {}, snap_trimq now {}",
                 *this, peering_state.get_info().purged_snaps, snap_trimq);
  ceph::os::Transaction t;
  // 把清除进度随脏状态编码到集合事务。
  peering_state.write_if_dirty(t);
  // 将异步写入纳入区间中断检查。
  return interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(t))
  ).then_interruptible([this] {
    // 事务成功且仍可继续时才向其他副本共享组信息。
    peering_state.share_pg_info();
  });
}

// 活跃期间激活新映射时尝试消费快照队列。
void PG::on_active_actmap()
{
  logger().debug("{}: {}", *this, __func__);
  initiate_snap_trim();
}

// 检查恢复和校验状态后启动一轮可中断的快照清理。
void PG::initiate_snap_trim()
{
  logger().debug("{}: {} snap_trimq={}", *this, __func__, snap_trimq);

  // Kick snap trim if active and clean
  // 仅活跃且干净的组可以启动。
  if (peering_state.is_active() && peering_state.is_clean()) {
    // 已有清理任务时不能再启动第二个消费者。
    if (peering_state.state_test(PG_STATE_SNAPTRIM)) {
      logger().debug("{}: {} already trimming.", *this, __func__);
      return;
    }
    // Note: testing PG_STATE_SCRUBBING would not do. The scrubber claims the
    // PG some time before setting that flag, and may yield in between.
    // The trimming is resumed by PGScrubber::clear_queued_or_active().
    // 校验刚排队也要让路，其释放占用时会重新触发。
    if (scrubber.is_queued_or_active()) {
      logger().info("{}: {} scrubbing, deferring snap trim", *this, __func__);
      return;
    }
    // 空队列不清除上次失败标志。
    if (snap_trimq.empty()) {
      return;
    }
    // Clear only when a new trim run starts. A map can arrive while a
    // failed run is still in trim_snap(), and clearing the flag there
    // makes that run drop the snap. on_change() is the other clearer,
    // and it interrupts the run.
    // 真正开始新一轮时才重置错误，防止旧任务误删失败项。
    peering_state.state_clear(PG_STATE_SNAPTRIM_ERROR);
    Ref<PG> pg_ref = this;
    // 用当前 PG 和映射版本约束后台循环的有效期。
    std::ignore = interruptor::with_interruption([this] {
      return interruptor::repeat(
        [this]() -> interruptible_future<seastar::stop_iteration> {
          // 每轮重新检查队列和错误，任一终止条件成立就退出。
          if (snap_trimq.empty()
              || peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
            return seastar::make_ready_future<seastar::stop_iteration>(
              seastar::stop_iteration::yes);
          }
          // 先标记正在清理并发布，再异步处理队首。
          peering_state.state_set(PG_STATE_SNAPTRIM);
          publish_stats_to_osd();
          // 取最小编号，此时尚未出队，暂停判断也包含当前项。
          const auto to_trim = snap_trimq.range_start();
          const auto needs_pause = !snap_trimq.empty();
          return trim_snap(to_trim, needs_pause);
        }
      ).then_interruptible([this] {
        logger().debug("{}: PG::initiate_snap_trim() finished trimming",
                       *this);
        // 循环正常退出时清除运行位，错误位留给下次启动处理。
        peering_state.state_clear(PG_STATE_SNAPTRIM);
        // Leave SNAPTRIM_ERROR set. It was cleared when this attempt
        // started, and a clean finish does not set it.
        if (peering_state.state_test(PG_STATE_SNAPTRIM_ERROR)) {
          logger().info("{}: snap trimming stopped with snaptrim_error",
                        *this);
        }
        return seastar::now();
      });
    // 区间中断不继续旧循环，状态重置由区间变化路径负责。
    }, [this](std::exception_ptr eptr) {
      logger().debug("{}: snap trimming interrupted", *this);
    // 最终回调持有 PG 引用，正常退出和中断后都刷新统计。
    }, pg_ref, pg_ref->get_osdmap_epoch()).finally([pg_ref, this] {
      publish_stats_to_osd();
    });
  } else {
    logger().debug("pg not clean, skipping snap trim");
    // 非活跃或不干净时不应仍标有清理任务。
    ceph_assert(!peering_state.state_test(PG_STATE_SNAPTRIM));
  }
}

// 校验结束或补入快照时按条件重新排队。
void PG::kick_snap_trim(std::string_view reason)
{
  // Scrub completion may try to resume snaptrim during PG shutdown, or
  // earlier in the OSD shutdown, when no new operation may be started.
  // PG 或整个分片服务正在停止时禁止启动新操作。
  if (stopping || shard_services.is_stopping()) {
    return;
  }
  // 仅为活跃干净、队列非空且尚未运行的组投递启动任务。
  if (peering_state.is_active() && peering_state.is_clean()
      && !snap_trimq.empty()
      && !peering_state.state_test(PG_STATE_SNAPTRIM)) {
    logger().info("{}: {}, retriggering snap trim", *this, reason);
    (void) shard_services.start_operation<SnapTrimInitiate>(this);
  }
}

// 将监视器已确认清除却仍有克隆的快照交回主副本清理。
void PG::queue_snap_retrim(std::span<const snapid_t> snaps)
{
  // 停止中或失去活跃主副本身份就忽略本次请求。
  if (stopping || !is_active() || !is_primary()) {
    logger().debug("{}: {} not an active primary", *this, __func__);
    return;
  }
  const auto queued_before = snap_trimq.size();
  // 按编号去重，已有普通任务不改成重复清理。
  std::ranges::for_each(snaps, [this](snapid_t snap) {
    if (!snap_trimq.contains(snap)) {
      snap_trimq.insert(snap);
      // already purged by the monitor: see snap_trimq_repeat
      // 同时登记重清标志，成功后跳过再次上报。
      snap_trimq_repeat.insert(snap);
    }
  });
  // 队列大小不变说明没有新增工作。
  if (snap_trimq.size() == queued_before) {
    logger().debug("{}: {} all of {} already queued",
                   *this, __func__, snaps);
    return;
  }
  logger().info("{}: {} requeued purged snaps {}, snap_trimq now {}",
                *this, __func__, snaps, snap_trimq);
  // 有新增项时尝试唤起清理流程。
  kick_snap_trim("purged snaps requeued");
}

// 分块核对快照索引，找出本组仍有克隆的已清除快照。
seastar::future<std::vector<snapid_t>> PG::find_purged_strays(
  const ceph::osd::purged_snaps::index_t& purged)
{
  namespace purged_snaps = ceph::osd::purged_snaps;
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  LOG_PREFIX(PG::find_purged_strays);

  std::vector<snapid_t> strays;
  // 本池没有已清除记录时省去整次索引扫描。
  if (purged.pool_view(pgid.pool()).empty()) {
    DEBUGDPP("no purged snaps in pool {}", *this, pgid.pool());
    co_return strays;
  }

  // The mapping keys are sorted by snap, and each snap is looked up
  // once. The keys are read in chunks, to keep each of the store's read
  // transactions short (and less likely to conflict with snap trimming
  // or with clones being created).
  // 每次读至多检查一千零二十四个映射键。
  constexpr std::size_t keys_per_chunk = 1024;
  // The snap-mapper object may hold keys of clones that are not in this
  // PG: a PG split leaves the keys of the clones that moved to the child
  // in the parent's object. Snap trimming never sees such keys (it only
  // looks under the PG's hash prefixes), so they must not be reported.
  // Hence, a snap is a stray only if one of its keys is under one of the
  // PG's prefixes.
  // 跨块保留同一快照的查找结果和去重状态。
  struct snap_state_t {
    // 用空值区分首个键和前一块末尾的快照。
    std::optional<snapid_t> snap;  ///< the snap of the last key seen
    // 缓存该编号是否已被监视器确认清除。
    bool purged{false};            ///< is that snap a purged one?
    // 一旦命中本组对象，同一快照不再追加。
    bool recorded{false};          ///< was it already added to 'strays'?
  };
  snap_state_t prev;
  // 从映射键前缀开始，后续各块严格越过上次末键。
  std::string last_key{purged_snaps::mapping_prefix};
  std::size_t total_keys = 0;
  // the OSD stops the store before stopping the PGs: also check the
  // OSD's state between chunks
  // 每块之间复查两个停止标志，停机时返回已收集的部分结果。
  for (bool more = true; more && !stopping && !shard_services.is_stopping();) {
    // the state at the start of the chunk, for restarting it on a conflict
    // 保存块首输出长度和去重状态，供读冲突重试时回退。
    const auto strays_at_start = strays.size();
    const auto prev_at_start = prev;
    // a copy, as the callback may run outside of the reactor thread, and
    // a split might update the prefixes between the chunks
    // 每块复制一次当前前缀，存储侧回调不直接访问可变的 PG 索引。
    const auto& own_prefixes = snap_mapper.get_object_prefixes();
    const std::vector<std::string> prefixes(
      own_prefixes.begin(), own_prefixes.end());
    std::string chunk_last_key = last_key;
    std::size_t keys = 0;
    // the callbacks may run on the store's core or thread: they only
    // collect the malformed keys, which are logged once the chunk is done
    std::size_t malformed = 0;
    std::string first_malformed;

    // 顺序迭代只需解析键，值不参与归属判断。
    auto check = [&](std::string_view key, std::string_view) {
      // 离开有序的映射键范围后无需再开下一块。
      if (!key.starts_with(purged_snaps::mapping_prefix)) {
        more = false;
        return omap_iter_ret_t::STOP;
      }
      // 即使键损坏也推进游标，避免反复读取。
      chunk_last_key = key;
      if (const auto mapping = purged_snaps::parse_mapping_key(key); !mapping) {
        // 只保留首个坏键作为样本，累计本块错误数。
        if (malformed++ == 0) {
          first_malformed = key;
        }
      } else {
        // 切换快照时重新查询清除索引并重置已记录标记。
        if (mapping->snap != prev.snap) {
          prev = snap_state_t{
            mapping->snap,
            purged.find(mapping->pool, mapping->snap).has_value()};
        }
        // 仅对尚未收录的已清除快照核实克隆归属。
        if (prev.purged && !prev.recorded) {
          const auto object = purged_snaps::mapping_key_object(key);
          // 任一本组哈希前缀匹配即可排除拆分后留给子组的键。
          if (std::ranges::any_of(prefixes, [object](const auto& prefix) {
                return object.starts_with(prefix);
              })) {
            strays.push_back(mapping->snap);
            prev.recorded = true;
          }
        }
      }
      // 达到块上限暂停本次迭代，外层仍可续读。
      return ++keys < keys_per_chunk ? omap_iter_ret_t::NEXT
                                     : omap_iter_ret_t::STOP;
    };
    // 读冲突重启时撤销本块追加项及临时计数。
    auto restart = [&] {
      strays.resize(strays_at_start);
      prev = prev_at_start;
      chunk_last_key = last_key;
      keys = 0;
      malformed = 0;
      first_malformed.clear();
      // 恢复继续扫描标记，防止失败尝试提前截断范围。
      more = true;
      return omap_iter_ret_t::NEXT;
    };

    // 等待存储侧完成本块迭代后再读取回调收集的结果。
    const auto ret = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_iterate>(
        shard_services.get_store(get_store_index()),
        coll_ref,
        pgid.make_snapmapper_oid(),
        // 从上一个已处理键的严格后继开始。
        ObjectStore::omap_iter_seek_t{
          last_key,
          ObjectStore::omap_iter_seek_t::UPPER_BOUND},
        std::move(check), 0, std::move(restart)
    ).handle_error(
      // 快照索引对象不存在视作读到末尾，其他错误走断言。
      crimson::ct_error::enoent::handle([] {
        // no snap-mapper object (yet, or anymore)
        return omap_iter_ret_t::NEXT;
      }),
      crimson::ct_error::assert_all("snap-mapper omap_iterate error"));
    // 回调未主动停止而迭代返回继续，说明已遍历到末尾。
    if (ret == omap_iter_ret_t::NEXT) {
      more = false;  // reached the end of the omap
    }
    if (malformed > 0) {
      WARNDPP("ignoring {} malformed mapping key(s), the first: '{}'",
              *this, malformed, first_malformed);
    }
    total_keys += keys;
    // 本块结束才更新下一次读取的起点。
    last_key = std::move(chunk_last_key);
  }

  DEBUGDPP("{} mapping keys checked, {} purged snaps with clones: {}",
           *this, total_keys, strays.size(), strays);
  co_return strays;
}

// 活跃组推进映射时合入本池新增的待删快照。
void PG::on_active_advmap(const OSDMapRef &osdmap)
{
  const auto new_removed_snaps = osdmap->get_new_removed_snaps();
  // 只消费本组所属池的增量。
  if (auto it = new_removed_snaps.find(get_pgid().pool());
      it != new_removed_snaps.end()) {
    [[maybe_unused]] bool bad = false;
    // 每个区间由起始编号和长度表示。
    for (auto j : it->second) {
      // 发现重复范围时先求交记录异常，再取并集保留未覆盖部分。
      if (snap_trimq.intersects(j.first, j.second)) {
	decltype(snap_trimq) added, overlap;
	added.insert(j.first, j.second);
	overlap.intersection_of(snap_trimq, added);
        logger().error("{}: {} removed_snaps already contains {}",
                       *this, __func__, overlap);
	bad = true;
	snap_trimq.union_of(added);
      } else {
	// 无交集时直接插入整段。
	snap_trimq.insert(j.first, j.second);
      }
    }
    logger().info("{}: {} new removed snaps {}, snap_trimq now{}",
                  *this, __func__, it->second, snap_trimq);
    // 开启缓存一致性检查时重复范围会触发断言。
    assert(!bad || !local_conf().get_val<bool>("osd_debug_verify_cached_snaps"));
  }
  // 即使本轮无新增删除也要消费全池清除确认。
  drop_purged_snaps(*osdmap);
}

// 从本地待上报集合移除监视器已确认的快照段。
void PG::drop_purged_snaps(const OSDMap &osdmap)
{
  LOG_PREFIX(PG::drop_purged_snaps);
  const auto& new_purged_snaps = osdmap.get_new_purged_snaps();
  const auto it = new_purged_snaps.find(get_pgid().pool());
  // 本池没有确认增量就保持原集合。
  if (it == new_purged_snaps.end()) {
    return;
  }
  for (const auto& [first, len] : it->second) {
    // 整段都在本地时直接按起点和长度删除。
    if (peering_state.get_info().purged_snaps.contains(first, len)) {
      peering_state.adjust_purged_snaps([first, len](auto& purged) {
        purged.erase(first, len);
      });
      continue;
    }
    // As Classic: this may happen in the normal course of events. Adding
    // a snap to purged_snaps neither bumps the PG version nor adds a log
    // entry, so the addition may not reach a new primary.
    interval_set<snapid_t> rm, overlap;
    rm.insert(first, len);
    // 换主后可能只记录了一部分，只能扣除实际交集。
    overlap.intersection_of(peering_state.get_info().purged_snaps, rm);
    INFODPP("purged_snaps does not contain {}, only {}", *this, rm, overlap);
    if (!overlap.empty()) {
      peering_state.adjust_purged_snaps([&overlap](auto& purged) {
        purged.subtract(overlap);
      });
    }
  }
  DEBUGDPP("new purged snaps {}, purged_snaps now {}",
           *this, it->second, peering_state.get_info().purged_snaps);
}

// 主副本在对象操作前等待必要恢复，返回真表示仍找不到来源。
PG::interruptible_future<bool> PG::do_recover_missing(
  const hobject_t& soid,
  const osd_reqid_t& reqid)
{
  LOG_PREFIX(PG::do_recover_missing);
  DEBUGDPP(
    "reqid {} check for recovery, {}",
    *this, reqid, soid);
  // 依赖主副本掌握的缺失位置和所需版本。
  assert(is_primary());
  eversion_t ver;
  auto &missing_loc = peering_state.get_missing_loc();
  bool needs_recovery_or_backfill = false;

  // 不可读对象必须能从缺失记录取得目标版本。
  if (is_unreadable_object(soid)) {
    DEBUGDPP(
      "reqid {}, {} is unreadable",
      *this, reqid, soid);
    ceph_assert(missing_loc.needs_recovery(soid, &ver));
    needs_recovery_or_backfill = true;
  }

  // 降级或处于回填范围还要核实是否确有版本待恢复。
  if (is_degraded_or_backfilling_object(soid)) {
    DEBUGDPP(
      "reqid {}, {} is degraded or backfilling",
      *this, reqid, soid);
    if (missing_loc.needs_recovery(soid, &ver)) {
      needs_recovery_or_backfill = true;
    }
  }

  // 无需恢复时允许请求继续。
  if (!needs_recovery_or_backfill) {
    DEBUGDPP(
      "reqid {} nothing to recover {}",
      *this, reqid, soid);
    co_return false;
  }

  // 找不到来源时返回真，客户端请求会登记到恢复后端等待来源出现。
  if (peering_state.get_missing_loc().is_unfound(soid)) {
    co_return true;
  }
  DEBUGDPP(
    "reqid {} need to wait for recovery, {} version {}",
    *this, reqid, soid, ver);
  // 同一对象已有恢复任务时共享其完成通知。
  if (recovery_backend->is_recovering(soid)) {
    DEBUGDPP(
      "reqid {} object {} version {}, already recovering",
      *this, reqid, soid, ver);
    // 等待期间仍可因区间变化中断。
    co_await PG::interruptor::make_interruptible(
      recovery_backend->get_recovering(
	soid).wait_for_recovered());
    co_return false;
  } else {
    DEBUGDPP(
      "reqid {} object {} version {}, starting recovery",
      *this, reqid, soid, ver);
    // 首个等待者按所需版本和当前映射启动紧急恢复。
    auto [op, fut] =
      shard_services.start_operation<UrgentRecovery>(
        soid, ver, this, shard_services, get_osdmap_epoch());
    // 等恢复操作结束才返回假，调用者可继续访问对象。
    co_await PG::interruptor::make_interruptible(std::move(fut));
    co_return false;
  }
}

// 汇总映射、池和后端限制，将候选校验任务交给校验器裁决。
seastar::future<scrub::schedule_result_t> PG::start_scrubbing(
    const scrub::SchedEntry& candidate,
    scrub::OSDRestrictions osd_restrictions)
{
  LOG_PREFIX(PG::start_scrubbing);
  DEBUGDPP(
    "starting scrubbing {}, {}+{} (env restrictions:{})", *this,
    candidate, (is_active() ? "<active>" : "<not-active>"),
    (is_clean() ? "<clean>" : "<not-clean>"), osd_restrictions);

  scrub::ScrubPGPreconds pg_cond{};
  // 全局或池任一禁止普通校验即关闭该选项。
  pg_cond.allow_shallow =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NOSCRUB) ||
	      peering_state.get_pgpool().info.has_flag(pg_pool_t::FLAG_NOSCRUB));
  // 深度校验单独检查两级禁止标志。
  pg_cond.allow_deep =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB) ||
	      peering_state.get_pgpool().info.has_flag(pg_pool_t::FLAG_NODEEP_SCRUB));
  // 自动修复同时要求配置开启和数据后端支持。
  pg_cond.can_autorepair =
      (crimson::common::local_conf().get_val<bool>("osd_scrub_auto_repair") &&
       get_backend().auto_repair_supported());

  // 返回调度结果，实际校验可能尚未开始。
  return scrubber.start_scrub(
      candidate.level, osd_restrictions, pg_cond);
}

// Crimson 直接向校验器递交请求，误入此状态机接口会触发断言。
void PG::scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type)
{
  /* We don't actually route the scrub request message into the state machine.
   * Instead, we handle it directly in PGScrubber::handle_scrub_requested).
   */
  ceph_assert(0 == "impossible in crimson");
}

// 校验调度参数变化时更新尚未被占用的主副本任务。
void PG::on_scrub_schedule_input_change()
{
  LOG_PREFIX(PG::on_scrub_schedule_input_change);
  // 此处仅检查主副本身份和校验占用情况。
  if (is_primary() && !scrubber.is_queued_or_active()) {
    DEBUGDPP("active/primary and not scrubbing, updating scrub job", *this);
    scrubber.update_scrub_job();
  } else {
    DEBUGDPP("inactive, non-primary, or already scrubbing - skipping update", *this);
  }
}

void PG::log_state_enter(const char *state) {
  logger().info("Entering state: {}", state);
}

void PG::log_state_exit(
  const char *state_name, utime_t enter_time,
  uint64_t events, utime_t event_dur) {
  logger().info(
    "Exiting state: {}, entered at {}, {} spent on {} events",
    state_name,
    enter_time,
    event_dur,
    events);
}

// 从本分片服务取得读租约使用的单调时间。
ceph::signedspan PG::get_mnow() const
{
  return shard_services.get_mnow();
}

// 按对端 OSD 取得心跳时间戳，供状态机估算时钟差。
HeartbeatStampsRef PG::get_hb_stamps(int peer)
{
  return shard_services.get_hb_stamps(peer);
}

// 用一次性定时器安排本区间的续租事件。
void PG::schedule_renew_lease(epoch_t last_peering_reset, ceph::timespan delay)
{
  // handle the peering event in the background
  // 替换先前的续租期限，回调捕获安排时的重置版本。
  renew_lease_timer.cancel();
  renew_lease_timer.set_callback([last_peering_reset, this] {
    // 到期后投递带原版本的事件，由状态机入口过滤过期续租。
    (void) shard_services.start_operation<LocalPeeringEvent>(
      this,
      pg_whoami,
      pgid,
      last_peering_reset,
      last_peering_reset,
      RenewLease{});
    });
  // 把相对延迟转换为低精度时钟单位后启动。
  renew_lease_timer.arm(
    std::chrono::duration_cast<seastar::lowres_clock::duration>(delay));
}


// 创建 PG 时初始化成员角色和历史，并补齐快照索引对象。
seastar::future<> PG::init(
  int role,
  const vector<int>& newup, int new_up_primary,
  const vector<int>& newacting, int new_acting_primary,
  const pg_history_t& history,
  const PastIntervals& pi,
  ObjectStore::Transaction &t)
{
  // 将期望集合与实际集合各自的主节点及历史交给状态机。
  peering_state.init(
    role, newup, new_up_primary, newacting,
    new_acting_primary, history, pi, t);
  assert(coll_ref);
  // 在指定存储上检查索引对象是否存在。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::exists>(
    shard_services.get_store(store_index),
    get_collection_ref(), pgid.make_snapmapper_oid(), 0
  ).safe_then([&t, this](bool existed) {
    // 仅在缺失时向调用方仍持有的事务追加创建操作。
    if (!existed) {
      t.touch(coll_ref->get_cid(), pgid.make_snapmapper_oid());
    }
  },
  // 读取失败不能当成对象缺失，按意外存储错误处理。
  ::crimson::ct_error::assert_all(
    "{} {} unexpected eio", std::cref(*this), __func__)
);
}

// 重开已有 PG 时先还原磁盘状态，再按映射重算角色。
seastar::future<> PG::read_state(crimson::os::BackendStore store)
{
  // 已在停机则返回关闭异常，避免继续访问存储。
  if (__builtin_expect(stopping, false)) {
    return seastar::make_exception_future<>(
	crimson::common::system_shutdown_exception());
  }

  // 保持元数据读取器存活到异步加载完成。
  return seastar::do_with(PGMeta(store, pgid), [] (auto& pg_meta) {
    return pg_meta.load();
  }).then([this, store](auto&& ret) {
    auto [pg_info, past_intervals] = std::move(ret);
    // 把组信息和历史区间交给状态机，随后按该信息解释日志。
    return peering_state.init_from_disk_state(
	std::move(pg_info),
	std::move(past_intervals),
	[this, store] (PGLog &pglog) {
	  // 从本组元数据对象恢复日志和本地缺失集合。
	  return pglog.read_log_and_missing_crimson(
	    store,
	    coll_ref,
	    peering_state.get_info(),
	    pgmeta_oid);
      });
  }).then([this]() {
    int primary, up_primary;
    vector<int> acting, up;
    // 根据当前映射重新计算期望成员和实际服务成员。
    peering_state.get_osdmap()->pg_to_up_acting_osds(
	pgid.pgid, &up, &up_primary, &acting, &primary);
    // 同时安装两套成员和各自主节点。
    peering_state.init_primary_up_acting(
	up,
	acting,
	up_primary,
	primary);
    // 按本地副本在实际集合中的位置恢复角色。
    int rr = OSDMap::calc_pg_role(pg_whoami, acting);
    peering_state.set_role(rr);

    epoch_t epoch = get_osdmap_epoch();
    // 异步排入初始化事件，此处不等待 PG 激活。
    (void) shard_services.start_operation<LocalPeeringEvent>(
	this,
	pg_whoami,
	pgid,
	epoch,
	epoch,
	PeeringState::Initialize());

    return seastar::now();
  }).then([this, store]() {
    logger().debug("{} setting collection options", __func__);
    // 返回集合选项设置的完成信号。
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::set_collection_opts>(
          store,
          coll_ref,
          get_pgpool().info.opts);
  });
}

// 校验对等事件所属区间，将有效事件的修改汇入本次事务。
void PG::do_peering_event(
  PGPeeringEvent& evt, PeeringCtx &rctx)
{
  // 请求发起或发送后只要发生过重置就丢弃事件。
  if (peering_state.pg_has_reset_since(evt.get_epoch_requested()) ||
      peering_state.pg_has_reset_since(evt.get_epoch_sent())) {
    logger().debug("{} ignoring {} -- pg has reset", __func__, evt.get_desc());
  } else {
    logger().debug("{} handling {} for pg: {}", __func__, evt.get_desc(), pgid);
    // 保存外层分派状态，嵌套调用结束后仍能恢复原值。
    bool saved_dispatching = peering_state.is_dispatching_peering_event();
    peering_state.set_dispatching_peering_event(true);
    // 处理期间统计发布可将写入推迟给本次事件。
    peering_state.handle_event(
      evt.get_event(),
      &rctx);
    peering_state.set_dispatching_peering_event(saved_dispatching);
    // 事件结束时统一收集脏状态，由上层提交上下文。
    peering_state.write_if_dirty(rctx.transaction);
  }
}

// 推进本组映射并唤醒等待相应版本的操作。
void PG::handle_advance_map(
  cached_map_t next_map, PeeringCtx &rctx)
{
  LOG_PREFIX(PG::handle_advance_map);
  vector<int> newup, newacting;
  int up_primary, acting_primary;
  // 从新映射分别求出期望和实际放置结果。
  next_map->pg_to_up_acting_osds(
    pgid.pgid,
    &newup, &up_primary,
    &newacting, &acting_primary);

  // 留下旧版本以判断推进范围内是否涉及池配置变化。
  epoch_t range_starts_at = peering_state.get_osdmap()->get_epoch();

  // 先让状态机比较两版映射并处理成员变化。
  peering_state.advance_map(
    next_map,
    peering_state.get_osdmap(),
    newup,
    up_primary,
    newacting,
    acting_primary,
    rctx);
  // 状态机更新后才允许目标版本已满足的请求继续。
  osdmap_gate.got_map(next_map->get_epoch());

  // If pool.info changed during this map update, invoke
  // on_scrub_schedule_input_change() as pool.info contains scrub scheduling
  // parameters.
  const auto& pool = get_pgpool();
  // 池变更版本落在本次范围内时重算校验计划。
  if (pool.info.last_change >= range_starts_at) {
    DEBUGDPP("pool info changed (last_change={} >= range_starts_at={}), updating scrub schedule",
             *this, pool.info.last_change, range_starts_at);
    on_scrub_schedule_input_change();
  }
}

// 让对等状态机激活已推进的映射，继续使用同一事件上下文。
void PG::handle_activate_map(PeeringCtx &rctx)
{
  peering_state.activate_map(rctx);
}

// 新组初始化与后续激活共用事务，避免提前独立写入。
void PG::handle_initialize(PeeringCtx &rctx)
{
  // handle_activate_map() follows in the same rctx and writes if dirty
  bool saved_dispatching = peering_state.is_dispatching_peering_event();
  // 分派期间抑制统计路径另开事务，结束后恢复原标记。
  peering_state.set_dispatching_peering_event(true);
  peering_state.handle_event(PeeringState::Initialize{}, &rctx);
  peering_state.set_dispatching_peering_event(saved_dispatching);
}

// 异步向本组所在存储下发池的集合选项。
void PG::init_collection_pool_opts()
{
  std::ignore = crimson::os::with_store<&crimson::os::FuturizedStore::Shard::set_collection_opts>(
    shard_services.get_store(store_index), coll_ref, get_pgpool().info.opts);
}

// 池配置改变后将新选项同步到已有集合。
void PG::on_pool_change()
{
  init_collection_pool_opts();
}


void PG::print(ostream& out) const
{
  out << peering_state << " ";
}

void PG::dump_primary(Formatter* f)
{
  peering_state.dump_peering_state(f);

  f->open_array_section("recovery_state");
  PeeringState::QueryState q(f);
  peering_state.handle_event(q, 0);
  f->close_section();

  // TODO: snap_trimq

  // Dump scrubber state
  if (is_primary() && is_active()) {
    scrubber.dump_scrub_metrics(f);
  }

  // TODO: agent state
}

std::ostream& operator<<(std::ostream& os, const PG& pg)
{
  os << " pg_epoch " << pg.get_osdmap_epoch() << " ";
  pg.print(os);
  return os;
}

// 将指定版本和目标副本加入独立回填推送队列。
void PG::enqueue_push_for_backfill(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers)
{
  assert(recovery_handler);
  // 只有回填状态仍存在时才能接纳额外推送。
  assert(recovery_handler->backfill_state);
  auto backfill_state = recovery_handler->backfill_state.get();
  backfill_state->enqueue_standalone_push(obj, v, peers);
}

// 给需要补做删除的回填目标登记对象版本。
void PG::enqueue_delete_for_backfill(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers)
{
  assert(recovery_handler);
  // 删除同样依赖当前回填状态维护进度。
  assert(recovery_handler->backfill_state);
  auto backfill_state = recovery_handler->backfill_state.get();
  backfill_state->enqueue_standalone_delete(obj, v, peers);
}

// 接收执行器生成的事务，先登记预计版本，再向后端移交复制工作。
PG::interruptible_future<PG::rep_op_fut_t>
PG::submit_transaction(
  ObjectContextRef&& obc,
  ObjectContextRef&& new_clone,
  ObjectContextRef&& rollback_to,
  ObjectContextRef&& head_obc,
  ceph::os::Transaction&& txn,
  osd_op_params_t&& osd_op_p,
  std::vector<pg_log_entry_t>&& log_entries)
{
  // 停机时通过提交信号报告异常，第二个信号无需等待任何副本。
  if (__builtin_expect(stopping, false)) {
    co_return std::make_tuple(
        interruptor::make_interruptible(seastar::make_exception_future<>(
          crimson::common::system_shutdown_exception())),
        interruptor::now());
  }

  // 固定本次提交的映射版本和操作版本。
  epoch_t map_epoch = get_osdmap_epoch();
  auto at_version = osd_op_p.at_version;

  // 先更新对等状态中的对象及副本缺失记录，供后端选择发送内容。
  peering_state.pre_submit_op(obc->obs.oi.soid, log_entries, at_version);
  // 根据最新进度重算可裁剪日志的上界。
  peering_state.update_trim_to();
  // OpsExecuter captured pg_trim_to before update_trim_to() ran; use the
  // fresh value so this op applies the trim it just computed
  // 覆盖执行器先前保存的旧边界，使本次事务就能应用裁剪。
  osd_op_p.pg_trim_to = peering_state.get_pg_trim_to();

  // 写事务必须有日志，末项版本不得落后于已分配进度。
  ceph_assert(!log_entries.empty());
  ceph_assert(log_entries.rbegin()->version >= projected_last_update);
  // 先推进预计版本，下一次分配无需等本次持久化。
  projected_last_update = log_entries.rbegin()->version;

  // 登记所有在途条目，使并发校验能看到尚未完成的写入。
  for (const auto& entry: log_entries) {
    projected_log.add(entry);
  }

  // 外层等待只取回两个阶段的信号，事务此时仍可能在途。
  auto [submitted, all_completed] = co_await backend->submit_transaction(
      // 复制池按整个集合计数，包含本地和只收日志的回填或异步恢复目标。
      peering_state.get_acting_recovery_backfill(),
      // 复制后端用上下文更新属性缓存，纠删码后端将这些引用移入读改写操作。
      std::move(obc),
      std::move(new_clone),
      std::move(rollback_to),
      std::move(head_obc),
      std::move(txn),
      std::move(osd_op_p),
      // 同时传递区间重置版本和发送版本，供接收方判断消息是否过期。
      peering_state.get_last_peering_reset(),
      map_epoch,
      std::move(log_entries),
      get_log());
  // 复制池的首个信号只等远端发送完成，第二个信号汇合本地提交和远端确认。
  // 纠删码池启动读改写后首个信号立即就绪，队首的提交和缓存操作都结束才触发完成回调。
  co_return std::make_tuple(
    std::move(submitted),
    std::move(all_completed)
  );
}

// 主副本主动把损坏对象标为缺失并发起紧急修复。
PG::interruptible_future<> PG::repair_object(
  const hobject_t& oid,
  eversion_t& v) 
{
  // see also PrimaryLogPG::rep_repair_primary_object()
  assert(is_primary());
  logger().debug("{}: {} peers osd.{}", __func__, oid, get_acting_recovery_backfill());
  // Add object to PG's missing set if it isn't there already
  // 已经缺失的对象应复用恢复流程，不能在这里重复登记。
  assert(!get_local_missing().is_missing(oid));
  // 按给定版本登记本地缺失，随后启动当前映射下的恢复。
  peering_state.force_object_missing(pg_whoami, oid, v);
  auto [op, fut] = get_shard_services().start_operation<UrgentRecovery>(
    oid, v, this, get_shard_services(), get_osdmap_epoch());
  // 返回恢复任务的完成信号。
  return std::move(fut);
}

// 将后台互斥锁的等待纳入 PG 中断条件。
PG::interruptible_future<>
PG::BackgroundProcessLock::lock() noexcept
{
  return interruptor::make_interruptible(mutex.lock());
}

// We may need to rollback the ObjectContext on failed op execution.
// Snapshot obs and snapset by value (avoiding a per-op heap allocation of
// SnapSetContext and hobject_t copy); allocate a fresh SnapSetContext only
// on the rare rollback path.
// 保存执行前可能被子操作修改的对象数据。
struct obc_backup_t {
  // 对象状态按值保存，防止后续原地修改污染备份。
  ObjectState obs;
  // 无快照上下文时不构造快照集合副本。
  std::optional<SnapSet> snapset;
  // 单独保留快照上下文中的存在标志。
  bool ssc_exists = false;
};

// 在执行首个子操作前复制可回滚字段。
obc_backup_t
duplicate_obc_data(const ObjectContextRef &obc) {
  obc_backup_t backup{obc->obs, std::nullopt, false};
  // 仅在关联了快照上下文时复制其内容。
  if (obc->ssc) {
    backup.snapset.emplace(obc->ssc->snapset);
    backup.ssc_exists = obc->ssc->exists;
  }
  return backup;
}

// 本地错误日志提交后与可能先到的远端确认汇合。
PG::interruptible_future<> PG::complete_error_log(const ceph_tid_t& rep_tid,
                                         const eversion_t& version)
{
  auto result = interruptor::now();
  // 固定本次完成通知对应的完整版本，避免异步等待期间取到后续值。
  auto last_complete = peering_state.get_info().last_complete;
  // 发送前必须已经按复制事务号建立等待记录。
  ceph_assert(log_entry_update_waiting_on.contains(rep_tid));
  auto& log_update = log_entry_update_waiting_on[rep_tid];
  // 本地确认只能消费一次。
  ceph_assert(log_update.waiting_on.contains(pg_whoami));
  log_update.waiting_on.erase(pg_whoami);
  // 本地最后完成时直接移除记录并推进写完成进度。
  if (log_update.waiting_on.empty()) {
    log_entry_update_waiting_on.erase(rep_tid);
    complete_write(version, last_complete);
    logger().debug("complete_error_log: write complete,"
                   " erasing rep_tid {}", rep_tid);
  } else {
    logger().debug("complete_error_log: rep_tid {} awaiting update from {}",
                   rep_tid, log_update.waiting_on);
    // 仍缺远端确认时等待最后一个回复兑现共享承诺。
    result = interruptor::make_interruptible(
      log_update.all_committed.get_shared_future()
    ).then_interruptible([this, last_complete, rep_tid, version] {
      logger().debug("complete_error_log: rep_tid {} awaited ", rep_tid);
      // 远端路径已移除等待记录，再用先前保存的版本完成写入。
      complete_write(version, last_complete);
      ceph_assert(!log_entry_update_waiting_on.contains(rep_tid));
      return seastar::now();
    });
  }
  return result;
}

// 为需要去重的失败写入复制错误日志，保留原请求的返回结果。
PG::interruptible_future<eversion_t> PG::submit_error_log(
  Ref<MOSDOp> m,
  const OpInfo &op_info,
  ObjectContextRef obc,
  const std::error_code e,
  ceph_tid_t rep_tid)
{
  // 错误日志持锁等到本地提交，退出协程后由 complete_error_log 汇集剩余确认。
  auto unlocker = seastar::defer([this] {
    submit_lock.unlock();
  });
  // as with submit_executer, need to ensure that log numbering and submission
  // are atomic
  // 与正常写共用 PG 提交锁，避免错误条目的版本顺序和提交顺序相反。
  co_await interruptor::make_interruptible(submit_lock.lock());
  // EC: keep this entry after an earlier local sub-write. Hold the units
  // until t is submitted, or a crash could leave a hole in the log.
  std::optional<seastar::semaphore_units<>> ec_log_order;
  // 纠删码还须排在更早的本地分块写之后，避免日志出现空洞。
  if (auto *ec_backend = dynamic_cast<crimson::osd::ECBackend*>(&get_backend())) {
    ec_log_order = co_await ec_backend->order_local_log();
  }
  LOG_PREFIX(PG::submit_error_log);
  DEBUGDPP("{} rep_tid: {} error: {}",
	   *this, *m, rep_tid, e);
  const osd_reqid_t &reqid = m->get_reqid();
  mempool::osd_pglog::list<pg_log_entry_t> log_entries;
  // 错误条目占用新版本，以请求号和负错误码供重试查询。
  log_entries.push_back(pg_log_entry_t(pg_log_entry_t::ERROR,
                                       obc->obs.oi.soid,
                                       get_next_version(),
                                       eversion_t(), 0,
                                       reqid, utime_t(),
                                       -e.value()));
  // 客户端允许逐项返回时同时保存子操作结果。
  if (op_info.allows_returnvec()) {
    log_entries.back().set_op_returns(m->ops);
  }
  ceph_assert(is_primary());
  ceph_assert(!log_entries.empty());
  // 失败写入也要单调推进预计日志末尾。
  ceph_assert(log_entries.rbegin()->version >= projected_last_update);
  projected_last_update = log_entries.rbegin()->version;
  ceph::os::Transaction t;
  // 把错误条目和相关裁剪进度合入本地事务。
  peering_state.merge_new_log_entries(
    log_entries, t, peering_state.get_pg_trim_to(),
    peering_state.get_pg_committed_to());

  set<pg_shard_t> waiting_on;

  // 先计入本地提交，防止远端先回齐时提前完成。
  waiting_on.insert(pg_whoami);

  // preapre log_entry_update_waiting_on prior to sending requests
  // 遍历参与恢复和回填的副本，跳过已计入的自己。
  for (const auto &peer: get_acting_recovery_backfill()) {
    if (peer == pg_whoami) {
      continue;
    }
    // 远端必须已有缺失集合和组信息才能参与本轮更新。
    ceph_assert(peering_state.get_peer_missing().count(peer));
    ceph_assert(peering_state.has_peer_info(peer));
    waiting_on.insert(peer);
  }

  DEBUGDPP("inserting rep_tid {} waiting on {}", *this, rep_tid, waiting_on);
  // 在第一次异步发送前登记完整集合，快速回复也能找到事务。
  log_entry_update_waiting_on.insert(
    std::make_pair(rep_tid,
                   log_update_t{std::move(waiting_on)}));

  // Send missing_requests to peers
  // 逐个发送日志更新，本地条目由下方存储事务处理。
  for (const auto &peer: get_acting_recovery_backfill()) {
    if (peer == pg_whoami) {
      continue;
    }
    ceph_assert(peering_state.get_peer_missing().count(peer));
    ceph_assert(peering_state.has_peer_info(peer));
    // 消息按目标分块寻址，携带区间、事务号及日志边界。
    auto log_m = crimson::make_message<MOSDPGUpdateLogMissing>(
      log_entries,
      spg_t(peering_state.get_info().pgid.pgid, peer.shard),
      pg_whoami.shard,
      get_osdmap_epoch(),
      get_last_peering_reset(),
      rep_tid,
      peering_state.get_pg_trim_to(),
      peering_state.get_pg_committed_to());

    DEBUGDPP("sending log missing_request (rep_tid: {} entries: {}) to osd {}",
	     *this, rep_tid, log_entries, peer.osd);
    // 等待本次发送，远端提交另由回复路径确认。
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
	peer.osd,
	std::move(log_m),
	get_osdmap_epoch()));
  }

  // 发出本地事务并留下完成信号。
  auto committed = interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      get_collection_ref(), std::move(t)
    ));
  // t is submitted: let the next local sub-write go
  // 提交后即可释放纠删码排序许可，无需等到持久化。
  ec_log_order.reset();
  // 等本地完成后再更新裁剪边界并返回错误条目版本。
  co_await std::move(committed);

  peering_state.update_trim_to();
  co_return projected_last_update;
}

// 按请求顺序执行子操作，整组成功且通过容量检查才保留内存变化。
PG::run_executer_fut PG::run_executer(
  OpsExecuter &ox,
  ObjectContextRef obc,
  const OpInfo &op_info,
  std::vector<OSDOp>& ops)
{
  LOG_PREFIX(PG::run_executer);
  // 用执行前的快照构造回滚动作，供退出时按修改情况调用。
  auto rollbacker = ox.create_rollbacker(
    [FNAME, obc_data = duplicate_obc_data(obc), &ox, this](auto &obc) mutable {
      // First, revert the OBC state
      // 先恢复对象状态，再处理关联的快照集合。
      obc->obs = std::move(obc_data.obs);
      // 备份和当前上下文都存在时重建独立的快照上下文。
      if (obc_data.snapset && obc->ssc) {
        SnapSetContextRef restored = new SnapSetContext(obc->ssc->oid);
        restored->snapset = std::move(*obc_data.snapset);
        restored->exists = obc_data.ssc_exists;
        obc->ssc = std::move(restored);
      }
      // Then clean up any prepared clone OBCs
      // 已准备克隆时还要撤销新建的缓存项。
      if (ox.has_cloning_ctx()) {
        const auto coid = ox.get_cloning_coid();
        DEBUGDPP("cleaning up clone OBC for {} reqid={}",
        FNAME, coid, ox.get_message().get_reqid());
        // Use single-key clear by passing [coid, coid] to avoid impacting other clones
        // 用相同的起止键只清除本次克隆，保留其他版本。
        this->obc_registry.clear_range(coid, coid);
        // Reset the cloning context directly
        // 释放执行器对待建克隆的引用。
        ox.reset_cloning_ctx();
      }
    });
  // 后续任一步错误退出都检查是否需要回滚。
  auto rollback_on_error = seastar::defer([&rollbacker] {
    rollbacker.rollback_obc_if_modified();
  });

  // 子操作共享同一执行器，前一项完成后才执行下一项。
  for (auto &op: ops) {
    DEBUGDPP("object {} handle op {}", *this, ox.get_target(), op);
    co_await ox.execute_op(op);
  }
  DEBUGDPP("object {} all operations successful", *this, ox.get_target());

  // check for full
  // 满池限制只拦截字节数或对象数实际增加的请求。
  if ((ox.delta_stats.num_bytes > 0 ||
       ox.delta_stats.num_objects > 0) &&
      get_pgpool().info.has_flag(pg_pool_t::FLAG_FULL)) {
    const auto& m = ox.get_message();
    // 元数据服务请求或显式强制写可继续。
    if (m.get_reqid().name.is_mds() ||   // FIXME: ignore MDS for now
	m.has_flag(CEPH_OSD_FLAG_FULL_FORCE)) {
      INFODPP("full, but proceeding due to FULL_FORCE, or MDS", *this);
    // 允许试写的客户端需要收到具体失败原因。
    } else if (m.has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
      // they tried, they failed.
      INFODPP("full, replying to FULL_TRY op", *this);
      // 配额耗尽返回配额错误，其他满池情况返回空间不足。
      if (get_pgpool().info.has_flag(pg_pool_t::FLAG_FULL_QUOTA)) {
	co_await run_executer_fut(
	  crimson::ct_error::edquot::make());
      } else {
	co_await run_executer_fut(
	  crimson::ct_error::enospc::make());
      }
    } else {
      // drop request
      INFODPP("full, dropping request (bad client)", *this);
      // EAGAIN 触发回滚且不记错误日志，ClientRequest 在客户端映射落后时先发增量映射再回错。
      co_await run_executer_fut(
	crimson::ct_error::eagain::make());
    }
  }
  // 所有检查通过才撤销回滚保护，留给提交阶段消费。
  rollback_on_error.cancel();
}

// 将日志编号和事务提交串行化，复制完成可在解锁后继续等待。
PG::submit_executer_fut PG::submit_executer(
  OpsExecuter &&ox,
  const std::vector<OSDOp>& ops) {
  LOG_PREFIX(PG::submit_executer);
  DEBUGDPP("", *this);

  // 先建立解锁动作，成功路径将其移交给提交信号的延续。
  auto unlocker = seastar::defer([this] {
    submit_lock.unlock();
  });
  // we need to build the pg log entries and submit the transaction
  // atomically to ensure log ordering
  // 同一 PG 的正常写和错误日志不能交叉编号提交。
  co_await interruptor::make_interruptible(submit_lock.lock());

  // 执行器仅在对象事务非空时分配版本并回调本组提交，纯读仍会更新统计。
  auto [submitted, completed] = co_await std::move(
    ox
  ).flush_changes_and_submit(
    ops,
    snap_mapper,
    osdriver
  );
  // 首个延续销毁时释放提交锁，后续写可在本次请求等待全部完成期间提交。
  // 执行器若登记了操作副作用，第二个信号还要等它们在后端完成后逐项执行。
  co_return std::make_tuple(
    std::move(submitted).then_interruptible([unlocker=std::move(unlocker)] {}),
    std::move(completed));
}

// 处理直接作用于放置组的请求，返回由调用方发送的应答。
PG::interruptible_future<MURef<MOSDOpReply>> PG::do_pg_ops(Ref<MOSDOp> m)
{
  // 停机时抛出关闭异常，不再创建执行器。
  if (__builtin_expect(stopping, false)) {
    throw crimson::common::system_shutdown_exception();
  }

  // 组级执行器只读访问 PG 和消息，输出写入各子操作。
  auto ox = std::make_unique<PgOpsExecuter>(std::as_const(*this),
                                            std::as_const(*m));
  // 逐项等待执行结果，后续延续持有执行器和请求。
  return interruptor::do_for_each(m->ops, [ox = ox.get()](OSDOp& osd_op) {
    logger().debug("will be handling pg op {}", ceph_osd_op_name(osd_op.op.op));
    return ox->execute_op(osd_op);
  }).then_interruptible([m, this, ox = std::move(ox)] {
    // 全部成功后构造同时带确认及落盘标志的回复。
    auto reply = crimson::make_message<MOSDOpReply>(m.get(), 0, get_osdmap_epoch(),
                                           CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
                                           false);
    // 移交子操作输出，并附上组更新版本和用户版本。
    reply->claim_op_out_data(m->ops);
    reply->set_reply_versions(peering_state.get_info().last_update,
      peering_state.get_info().last_user_version);
    return seastar::make_ready_future<MURef<MOSDOpReply>>(std::move(reply));
  // 将此类 OSD 错误转为负错误码回复，其他异常继续传播。
  }).handle_exception_type_interruptible([=, this](const crimson::osd::error& e) {
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), -e.code().value(), get_osdmap_epoch(), 0, false);
    reply->set_enoent_reply_versions(peering_state.get_info().last_update,
				     peering_state.get_info().last_user_version);
    return seastar::make_ready_future<MURef<MOSDOpReply>>(std::move(reply));
  });
}

int PG::do_scrub_ls(const MOSDOp *m, OSDOp *osd_op) const
{
  if (m->get_pg() != get_info().pgid.pgid) {
    logger().debug("scrubls pg={} != {}", m->get_pg(), get_info().pgid);
    return -EINVAL;
  }

  auto bp = osd_op->indata.cbegin();
  scrub_ls_arg_t arg;
  try {
    arg.decode(bp);
  } catch (ceph::buffer::error&) {
    logger().warn("corrupted scrub_ls_arg_t");
    return -EINVAL;
  }

  int r = 0;
  scrub_ls_result_t result = {.interval = get_info().history.same_interval_since};

  if (arg.interval != 0 && arg.interval != get_info().history.same_interval_since) {
    r = -EAGAIN;
  } else {
    bool store_queried = scrubber.get_store_errors(arg, result);
    if (store_queried) {
      encode(result, osd_op->outdata);
    } else {
      // the scrubber's store is not initialized
      r = -ENOENT;
    }
  }

  return r;
}

// 快照目录请求定位到头对象，普通对象和克隆保持原标识。
hobject_t PG::get_oid(const hobject_t& hobj)
{
  return hobj.snap == CEPH_SNAPDIR ? hobj.get_head() : hobj;
}

// 根据读写排序要求选择对象上下文锁模式。
RWState::State PG::get_lock_type(const OpInfo &op_info)
{
  // 必须先完成请求标志解析。
  ceph_assert(op_info.get_flags());
  // 需要写排序且还要读时独占对象，避免读取并发写的中间状态。
  if (op_info.rwordered() && op_info.may_read()) {
    return RWState::RWEXCL;
  // 只需写排序时使用写模式。
  } else if (op_info.rwordered()) {
    return RWState::RWWRITE;
  } else {
    // 剩余请求必须允许读，使用共享读模式。
    ceph_assert(op_info.may_read());
    return RWState::RWREAD;
  }
}

// 用磁盘对象信息恢复断线订阅，供客户端重连前暂存通知。
void PG::populate_obc_watchers(
  ObjectContextRef &obc)
{
  // Only an active primary serves watch/notify. Watches are registered on
  // head objects only.
  // 只有活跃主副本的头对象负责维护订阅。
  if (!is_primary() || !is_active() || !obc->is_head()) {
    return;
  }
  // 已有内存订阅时不重复创建或重置连接。
  if (!obc->watchers.empty()) {
    return;
  }
  // The in-memory watchers do not survive an interval change (see
  // context_registry_on_change()), while the persisted oi.watchers do. Rebuild
  // them as disconnected watches: a notify arriving before the client
  // reconnects is then buffered, and replayed by Watch::connect(). A watch
  // whose client never reconnects expires on the timer armed by disconnect().
  // Mirrors PrimaryLogPG::populate_obc_watchers().
  // 逐项按持久化的订阅键和客户端身份重建。
  for (auto &[src, winfo] : obc->obs.oi.watchers) {
    auto watch = crimson::osd::Watch::create(
      obc, winfo, src.second, this);
    // 初始按断线处理，未重连的客户端由超时机制清退。
    watch->disconnect();
    [[maybe_unused]] auto [it, emplaced] =
      obc->watchers.emplace(src, std::move(watch));
    // 每个订阅键在当前对象内必须唯一。
    assert(emplaced);
    logger().debug("added watch for obj {}, client {}",
      obc->get_oid(), src.second);
  }
  // Drop the watches of blocklisted clients. Collect them first: the timeout
  // removes the watch from obc->watchers.
  std::vector<seastar::shared_ptr<crimson::osd::Watch>> blocklisted;
  // 先保留被封禁订阅的强引用，避免超时移除干扰遍历。
  for (const auto& [key, watch] : obc->watchers) {
    if (get_osdmap()->is_blocklisted(watch->get_peer_addr())) {
      blocklisted.emplace_back(watch);
    }
  }
  // 遍历结束后再逐个触发超时清理。
  for (auto& watch : blocklisted) {
    logger().info("watch: Found blocklisted watcher for {}",
      watch->get_peer_addr());
    watch->do_watch_timeout();
  }
}

// 用主副本传来的统计覆盖本地副本统计。
void PG::update_stats(const pg_stat_t &stat) {
  peering_state.update_stats(
    [&stat] (auto& history, auto& stats) {
      stats = stat;
      // 返回假使这次从副本统计更新不请求对外发布。
      return false;
    }
  );
}

// 从副本把数据和日志并入同一事务，向上层分别返回提交等待和回复。
PG::handle_rep_op_fut PG::handle_rep_op(Ref<MOSDRepOp> req)
{
  LOG_PREFIX(PG::handle_rep_op);
  DEBUGDPP("{}", *this, *req);

  // a chunk scan in progress is of no use if it covers the object written
  // 写入可能使正在扫描的对象范围失效，先让校验器判断是否抢占。
  scrubber.maybe_preempt_replica_scrub(req->poid, req->version);

  ceph::os::Transaction txn;
  auto encoded_txn_p = req->get_middle().cbegin();
  auto encoded_txn_d = req->get_data().cbegin();
  // 有独立参数段时从中解码事务，否则从数据段读取。
  txn.decode(req->get_middle().length() != 0 ? encoded_txn_p : encoded_txn_d,
             encoded_txn_d);
  auto p = req->logbl.cbegin();
  std::vector<pg_log_entry_t> log_entries;
  // 单独解码日志，即使没有对象数据也要处理这些条目。
  decode(log_entries, p);
  // 同步主副本携带的统计快照。
  update_stats(req->pg_stats);

  // 在移走日志前保存末项版本，空日志以零版本表示。
  const eversion_t last_log_version =
    log_entries.empty() ? eversion_t{} : log_entries.rbegin()->version;

  // A non-empty txn means the primary considers us at/before last_backfill
  // and not async-missing this object (see should_send_op()). Otherwise we
  // only get the log entries; the object (and its snap mappings) arrive
  // later via push. Must be computed before update_snap_map() appends to txn.
  // 在追加索引和日志前判断主副本是否实际发送对象事务。
  const bool transaction_applied = !txn.empty();

  // flag set to true during async recovery
  bool async = false;
  // 本地仍缺对象时按异步恢复目标处理。
  if (is_missing_object(req->poid)) {
    async = true;
    DEBUGDPP("{} is missing locally, async recovery target", *this, req->poid);
    // 逐条推进本地缺失记录，保留恢复所需的最新版本。
    for (const auto &e : log_entries) {
      DEBUGDPP("add_next_event entry {} is_delete {}", *this, e, e.is_delete());
      add_local_next_event(e);
    }
  }

  // 仅随实际对象写入更新快照映射，纯日志更新等后续推送。
  if (transaction_applied) {
    co_await update_snap_map(
      log_entries,
      txn);
  }

  // 把裁剪边界、提交进度和缺失状态一并送入日志处理。
  log_operation(std::move(log_entries),
                req->updated_hit_set_history,
                req->pg_trim_to,
                req->version,
                req->pg_committed_to,
                transaction_applied,
                txn,
                async);
  DEBUGDPP("{} do_transaction", *this, *req);

  // Notify the scrubber that this transaction is in-flight before
  // submitting it.  on_rep_op_submitted() records the version in
  // pending_writes so that await_update() cannot be satisfied by a
  // later-versioned commit until this write is also durable.
  // 提交前登记在途版本，避免后续写先完成时误放行校验。
  scrubber.on_rep_op_submitted(last_log_version);

  // 提交集合事务并保留可中断的完成信号。
  auto commit_fut = interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(txn))
  ).then_interruptible([this, last_log_version] {
    // Only now is the write actually durable in the local object store;
    // safe to let a waiting scrub chunk scan proceed.
    // 非零日志版本在本地写成功后才通知校验器。
    if (last_log_version != eversion_t{}) {
      scrubber.on_log_update(last_log_version);
    }
  });

  // 此处在等待提交前就记录完整版本并准备回复。
  const auto &lcod = peering_state.get_info().last_complete;
  peering_state.update_last_complete_ondisk(lcod);
  const auto map_epoch = get_osdmap_epoch();
  // 先构造落盘应答，复制请求会在等待提交阶段暂存它。
  auto reply = crimson::make_message<MOSDRepOpReply>(
    req.get(), pg_whoami, 0,
    map_epoch, req->get_min_epoch(), CEPH_OSD_FLAG_ONDISK);
  reply->set_last_complete_ondisk(lcod);
  // 调用者仍须等待提交成功才能发送带落盘标志的应答。
  co_return handle_rep_op_ret(std::move(commit_fut), std::move(reply));
}

// 按日志顺序将克隆的快照映射变化写入同一对象事务。
PG::interruptible_future<> PG::update_snap_map(
  const std::vector<pg_log_entry_t> &log_entries,
  ObjectStore::Transaction& t)
{
  LOG_PREFIX(PG::update_snap_map);
  DEBUGDPP("", *this);
  return interruptor::do_for_each(
    log_entries,
    [this, &t](const auto& entry) mutable {
    // 跳过头对象等特殊快照编号。
    if (entry.soid.snap < CEPH_MAXSNAP) {
      // TODO: avoid seastar::async https://tracker.ceph.com/issues/67704
      // 在可中断异步上下文中使用存储驱动包装原事务。
      return interruptor::async(
        [this, entry, _t=osdriver.get_transaction(&t)]() mutable {
        snap_mapper.update_snap_map(entry, &_t);
      });
    }
    return interruptor::now();
  });
}

// 更新内存日志并追加事务操作，实际提交由调用者负责。
void PG::log_operation(
  std::vector<pg_log_entry_t>&& logv,
  const std::optional<pg_hit_set_history_t> &hset_history,
  const eversion_t &trim_to,
  const eversion_t &roll_forward_to,
  const eversion_t &pg_committed_to,
  bool transaction_applied,
  ObjectStore::Transaction &txn,
  bool async) {
  LOG_PREFIX(PG::log_operation);
  DEBUGDPP("", *this);
  // 主副本裁剪边界不得超过已确认的提交进度。
  if (is_primary()) {
    ceph_assert(trim_to <= peering_state.get_pg_committed_to());
  }
  // 消息携带命中集合历史时才覆盖原记录。
  if (hset_history) {
    peering_state.update_hset(*hset_history);
  }
  // 主副本把即将进入正式日志的条目从预计日志中移除。
  if (is_primary() && !logv.empty()) {
    DEBUGDPP("on primary, trimming projected log", *this);
    projected_log.trim(logv.back().version);
  }

  // 从副本直接应用外来事务，须使旧对象缓存失效。
  if (!is_primary()) { // && !is_ec_pg()
    DEBUGDPP("on replica, clearing obc", *this);
    clear_repop_obc(logv);
  }
  /* Note: scrubber.on_log_update() must NOT be called here.  At this point
   * the log entries have only been appended to the in-memory pg log / the
   * transaction has not yet been submitted to the object store.  Signalling
   * the scrubber here would let a concurrent scrub chunk scan proceed and
   * read the collection before this write is actually durable, causing the
   * scrubber to see a missing/incomplete object.  Callers are responsible
   * for invoking scrubber.on_log_update() themselves once the transaction
   * has committed. */
  // 交由状态机合入日志并区分是否实际写对象及是否异步恢复。
  peering_state.append_log(std::move(logv),
                           trim_to,
                           roll_forward_to,
                           pg_committed_to,
                           txn,
                           transaction_applied,
                           async);
}

// 从副本在提交事务前清除共享快照集合的旧缓存。
void PG::clear_repop_obc(
  const std::vector<pg_log_entry_t> &logv) {
  LOG_PREFIX(PG::clear_repop_obc);
  DEBUGDPP("clearing obc for {} log entries", *this, logv.size());
  // 每个日志对象都可能影响其头对象和其他克隆。
  for (auto &&e: logv) {
    DEBUGDPP("clearing entry for {} from: {} to: {}",
	     *this,
	     e.soid,
	     e.soid.get_object_boundary(),
	     e.soid.get_head());
    /* Have to blast all clones, they share a snapset */
    // 清除从对象边界到头对象的整个范围。
    obc_registry.clear_range(
      e.soid.get_object_boundary(), e.soid.get_head());
  }
}

// 过滤无效复制回复后交给后端核销在途写入。
void PG::handle_rep_op_reply(const MOSDRepOpReply& m)
{
  // 过期回复不能计入当前事务的确认数。
  if (!can_discard_replica_op(m)) {
    backend->got_rep_op_reply(m);
  }
}

// 处理纠删码分块写，分别返回持久化信号和给主分块的回复。
PG::interruptible_future<PG::handle_rep_write_op_ret>
PG::handle_rep_write_op(Ref<MOSDECSubOpWrite> m)
{
  logger().debug("{}", __func__);
  // 非主分块才接收消息中的统计，避免覆盖主分块本地进度。
  if (!is_primary()) {
    peering_state.update_stats([&new_stats=m->op.stats](auto&, auto &stats) {
      stats = new_stats;
      return false;
    });
  }
  // a chunk scan in progress is of no use if it covers the object written
  // 按对象和版本检查是否需要中止当前校验范围。
  scrubber.maybe_preempt_replica_scrub(m->op.soid, m->op.at_version);

  // 此类消息只允许由纠删码后端接收。
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  // 移交消息前保存事务号，以便主分块关联应答。
  const auto tid = m->op.tid;
  // 后端把子写纳入日志后交回独立的提交信号。
  auto [committed] = co_await ec_backend->handle_rep_write_op(
    std::move(m),
    *this);
  // as handle_rep_op() does, once this sub-write is in the log
  // 固定本次入日志时的完整版本，防止后续写改变回复内容。
  const auto then_lcod = peering_state.get_info().last_complete;
  auto r = crimson::make_message<MOSDECSubOpWriteReply>();
  // 按主分块寻址并带上当前映射和区间起点。
  r->pgid = spg_t(peering_state.get_info().pgid.pgid, get_primary().shard);
  r->map_epoch = get_osdmap_epoch();
  r->min_epoch = peering_state.get_info().history.same_interval_since;
  r->op.tid = tid;
  r->op.last_complete = then_lcod;
  // 预填完成标志，实际发送仍由上层等待提交。
  r->op.committed = true;
  r->op.applied = true;
  r->op.from = pg_whoami;
  r->set_priority(CEPH_MSG_PRIO_HIGH);
  co_return handle_rep_write_op_ret(
    // 提交成功后才用保存的版本推进本地磁盘进度。
    std::move(committed).then_interruptible([this, then_lcod] {
      peering_state.update_last_complete_ondisk(then_lcod);
    }),
    std::move(r));
}

// 汇总纠删码子写确认并交还后端推进写流程。
PG::interruptible_future<> PG::handle_rep_write_reply(Ref<MOSDECSubOpWriteReply> m)
{
  // 只有提交确认可以更新磁盘进度。
  if (const auto& op = m->op; op.committed) {
    // TODO: trace.event("sub write committed");
    // 本地分块进度由本地提交路径维护。
    if (op.from != pg_whoami) {
      peering_state.update_peer_last_complete_ondisk(op.from, op.last_complete);
    }
  }
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  // 将子操作结果移交后端，未预期错误按断言处理。
  return ec_backend->handle_rep_write_reply(
    std::move(m->op)
  ).handle_error_interruptible(crimson::ct_error::assert_all("unexpected error"));
}

// 委托纠删码后端读取分块，再向主分块返回数据。
PG::interruptible_future<> PG::handle_rep_read_op(Ref<MOSDECSubOpRead> m)
{
  auto* ec_backend=dynamic_cast<crimson::osd::ECBackend*>(&get_backend());
  assert(ec_backend);
  // 移交请求并等待后端生成读取结果。
  return ec_backend->handle_rep_read_op(
    std::move(m)
  ).si_then([then_lcod=peering_state.get_info().last_complete,
             this](auto&& rep) {
    auto reply = crimson::make_message<MOSDECSubOpReadReply>();
    // 以当前主分块及区间版本封装应答。
    reply->pgid = spg_t(peering_state.get_info().pgid.pgid, get_primary().shard);
    reply->map_epoch = get_osdmap_epoch();
    reply->min_epoch = get_interval_start_epoch();
    reply->op = std::move(rep);
    // 返回实际发送的等待信号，意外错误触发断言。
    return shard_services.send_to_osd(
      get_primary().osd, std::move(reply), get_osdmap_epoch());
  }).handle_error_interruptible(crimson::ct_error::assert_all("unexpected error"));
}

// 从副本合入日志及缺失变化，提交后向原连接回执。
PG::interruptible_future<> PG::do_update_log_missing(
  Ref<MOSDPGUpdateLogMissing> m,
  crimson::net::ConnectionXcoreRef conn)
{
  // 停机时以关闭异常结束，避免追加新事务。
  if (__builtin_expect(stopping, false)) {
    return seastar::make_exception_future<>(
      crimson::common::system_shutdown_exception());
  }

  ceph_assert(m->get_type() == MSG_OSD_PG_UPDATE_LOG_MISSING);
  ObjectStore::Transaction t;
  std::optional<eversion_t> op_trim_to, op_pg_committed_to;
  // 零裁剪版本表示消息未指定该边界。
  if (m->pg_trim_to != eversion_t())
    op_trim_to = m->pg_trim_to;
  // 提交边界也只在非零时传给状态机。
  if (m->pg_committed_to != eversion_t())
    op_pg_committed_to = m->pg_committed_to;
  logger().debug("op_trim_to = {}, op_pg_committed_to = {}",
    op_trim_to.has_value() ? *op_trim_to : eversion_t(),
    op_pg_committed_to.has_value() ? *op_pg_committed_to : eversion_t());

  // 将条目和缺失记录的修改编码到同一事务。
  peering_state.append_log_entries_update_missing(
    m->entries, t, op_trim_to, op_pg_committed_to);

  // 等待本地集合写入，捕获本次对应的完整版本。
  return interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(store_index),
      coll_ref, std::move(t))).then_interruptible(
    [m, conn, lcod=peering_state.get_info().last_complete, this] {
    // 提交期间若已重置则省略旧区间的进度更新和回复。
    if (!peering_state.pg_has_reset_since(m->get_epoch())) {
      peering_state.update_last_complete_ondisk(lcod);
      // 以原事务号和本地完整版本生成确认。
      auto reply =
        crimson::make_message<MOSDPGUpdateLogMissingReply>(
          spg_t(peering_state.get_info().pgid.pgid, get_primary().shard),
          pg_whoami.shard,
          m->get_epoch(),
          m->min_epoch,
          m->get_tid(),
          lcod);
      reply->set_priority(CEPH_MSG_PRIO_HIGH);
      // 沿收到更新的连接发送高优先级回复。
      return conn->send(std::move(reply));
    }
    return seastar::now();
  });
}


// 主副本按复制事务号汇集错误日志的远端确认。
PG::interruptible_future<> PG::do_update_log_missing_reply(
  Ref<MOSDPGUpdateLogMissingReply> m)
{
  logger().debug("{}: got reply from {}", __func__, m->get_from());

  // 先定位本次更新的等待集合。
  auto it = log_entry_update_waiting_on.find(m->get_tid());
  if (it != log_entry_update_waiting_on.end()) {
    // 只移除尚未确认的发送方，重复回复不能重复计数。
    if (it->second.waiting_on.count(m->get_from())) {
      it->second.waiting_on.erase(m->get_from());
      // 非零版本才可推进该副本的磁盘完整进度。
      if (m->last_complete_ondisk != eversion_t()) {
        peering_state.update_peer_last_complete_ondisk(
	  m->get_from(), m->last_complete_ondisk);
      }
    } else {
      logger().error("{} : {} got reply {} from shard we are not waiting for ",
        __func__, peering_state.get_info().pgid, *m, m->get_from());
    }

    // 本地及所有远端都已确认时唤醒等待者。
    if (it->second.waiting_on.empty()) {
      it->second.all_committed.set_value();
      // 兑现承诺后清空并删除事务记录。
      it->second.all_committed = {};
      logger().debug("{}: erasing rep_tid {}",
                     __func__, m->get_tid());
      log_entry_update_waiting_on.erase(it);
    }
  } else {
   // 未知事务号与已知事务的重复发送方不同，此处直接终止。
   ceph_abort_msg(fmt::format(
     "{} : {} got reply {} on unknown tid {}",
     __func__, peering_state.get_info().pgid, *m, m->get_tid()));
  }
  return seastar::now();
}

// 检查查询或对应回复是否跨过最近一次对等重置。
bool PG::old_peering_msg(
  const epoch_t reply_epoch,
  const epoch_t query_epoch) const
{
  // 只有严格早于重置版本的消息才过期。
  if (const epoch_t lpr = peering_state.get_last_peering_reset();
      lpr > reply_epoch || lpr > query_epoch) {
    logger().debug("{}: pg changed {} lpr {}, reply_epoch {}, query_epoch {}",
                   __func__, get_info().history, lpr, reply_epoch, query_epoch);
    return true;
  }
  return false;
}

// 结合来源 OSD 的下线历史和本组区间过滤复制消息。
bool PG::can_discard_replica_op(const Message& m, epoch_t m_map_epoch) const
{
  // if a repop is replied after a replica goes down in a new osdmap, and
  // before the pg advances to this new osdmap, the repop replies before this
  // repop can be discarded by that replica OSD, because the primary resets the
  // connection to it when handling the new osdmap marking it down, and also
  // resets the messenger sesssion when the replica reconnects. to avoid the
  // out-of-order replies, the messages from that replica should be discarded.
  const auto osdmap = peering_state.get_osdmap();
  const int from_osd = m.get_source().num();
  // 当前已下线的来源可能留下乱序回复。
  if (osdmap->is_down(from_osd)) {
    return true;
  }
  // Mostly, this overlaps with the old_peering_msg
  // condition.  An important exception is pushes
  // sent by replicas not in the acting set, since
  // if such a replica goes down it does not cause
  // a new interval.
  // 即使已经重新上线，也丢弃上次下线版本及以前发出的消息。
  if (osdmap->get_down_at(from_osd) >= m_map_epoch) {
    return true;
  }
  // same pg?
  //  if pg changes *at all*, we reset and repeer!
  // 来源有效时仍须检查本 PG 是否已经重置。
  return old_peering_msg(m_map_epoch, m_map_epoch);
}

// 停止接收新工作，排空通知后依次停止恢复和数据后端。
seastar::future<> PG::stop()
{
  logger().info("PG {} {}", pgid, __func__);
  // 先令异步入口能观察到停机，再清理关联资源。
  stopping = true;

  // 断开旧对象上的内存订阅并撤销主副本状态。
  context_registry_on_change();
  clear_primary_state();
  // 仅主副本需要撤销已发布的合并就绪状态。
  if (is_primary()) {
    clear_ready_to_merge();
  }

  // 解除等待合并源的操作并释放已收集的源引用。
  reset_merge_rendezvous();

  // 将本地和远端预约的撤销请求加入有序队列，此处不等待撤销完成。
  cancel_local_background_io_reservation();
  cancel_remote_recovery_reservation();
  // 取消读期限复查和续租定时器。
  check_readable_timer.cancel();
  renew_lease_timer.cancel();
  // 按不再担任主副本通知后端中止旧集合工作。
  backend->on_actingset_changed(false);

  // 等待已派发的合并及角色通知退出。
  co_await merge_notify_gate.close();
  co_await pg_mapping_notify_gate.close();
  // 结束映射和激活等待，再以关闭异常取消请求。
  co_await osdmap_gate.stop();
  co_await wait_for_active_blocker.stop();
  client_request_orderer.clear_and_cancel(*this,
    std::make_exception_ptr(crimson::common::system_shutdown_exception{}));
  // 先停止校验与恢复协调器，再停止它们依赖的后端。
  scrubber.stop();
  co_await recovery_handler->stop();
  co_await recovery_backend->stop();
  co_await backend->stop();
}

// 对等区间改变时废弃旧副本集合的工作，并按新角色处置请求。
void PG::on_change(ceph::os::Transaction &t) {
  logger().debug("{} {}:", *this, __func__);
  // 旧事务的确认集合和内存订阅均不能跨区间沿用。
  clear_log_entry_maps();
  context_registry_on_change();
  // 将当前角色传给对象加载器，通知在途对象访问。
  obc_loader.notify_on_change(is_primary());
  // 恢复后端可将清理操作追加到区间切换事务。
  recovery_backend->on_peering_interval_change(t);
  // 复制后端以 actingset_changed 唤醒共享等待者并清表，纠删码后端在此清空内存中的 omap 日志。
  backend->on_actingset_changed(is_primary());
  // 通过可排空的后台任务发布此刻的主副本身份。
  pg_mapping_notify_gate.dispatch_in_background(
    "set_pg_primary", *this,
    [this, primary=is_primary()] {
      return shard_services.set_pg_primary(pgid, primary);
    });
  // 唤醒旧等待者以便检查中断，唤醒本身不代表已激活。
  wait_for_active_blocker.unblock();
  // 仍是主副本时让原请求重新进入新区间的处理流程。
  if (is_primary()) {
    logger().debug("{} {}: requeueing", *this, __func__);
    // 排序器取消旧准入等待，重建请求实例后重新进入映射和激活检查。
    client_request_orderer.requeue(this);
  } else {
    logger().debug("{} {}: dropping requests", *this, __func__);
    // 失去主角色时以角色变化异常取消准入并结束旧请求。
    client_request_orderer.clear_and_cancel(*this,
      std::make_exception_ptr(crimson::common::actingset_changed(false)));
  }
  // 终止旧区间校验并使缓存中的对象上下文失效。
  scrubber.on_interval_change();
  obc_registry.invalidate_on_interval_change();
  // snap trim events are all going to be interrupted,
  // clearing PG_STATE_SNAPTRIM/PG_STATE_SNAPTRIM_ERROR here
  // is save and in time.
  // 旧清理任务将被中断，运行位和错误位在此一并重置。
  peering_state.state_clear(PG_STATE_SNAPTRIM);
  peering_state.state_clear(PG_STATE_SNAPTRIM_ERROR);
  // 将快照索引后端的刷新和重置纳入切换事务。
  auto _t = osdriver.get_transaction(&t);
  snap_mapper.flush_and_reset_backend(&_t);
  // 解除旧日志恢复任务的登记。
  reset_pglog_based_recovery_op();
  // 当前主副本还须取消原有回填流程。
  if (is_primary()) {
    recovery_handler->cancel_backfill();
  }
}

// 在区间切换或停机时拆除对象与订阅的内存关联。
void PG::context_registry_on_change() {
  std::vector<seastar::shared_ptr<crimson::osd::Watch>> watchers;
  // 从每个缓存对象中摘下订阅，先用临时强引用保活。
  obc_registry.for_each([&watchers](ObjectContextRef obc) {
    assert(obc);
    for (auto j = obc->watchers.begin();
         j != obc->watchers.end();
         // 擦除后用返回的后继迭代器继续。
         j = obc->watchers.erase(j)) {
      watchers.emplace_back(j->second);
    }
  });

  // 全部摘除后再释放订阅状态，避免回调扰动对象遍历。
  for (auto &watcher : watchers) {
    watcher->discard_state();
  }
}

// 查询头对象或任一克隆是否缺失，命中其中之一即为真。
bool PG::is_missing_head_and_clones(const hobject_t &hoid) {
  return peering_state.is_missing_any_head_or_clone_of(hoid);
}

// 根据客户端发送时的映射判断请求是否已由重发机制接管。
bool PG::can_discard_op(const MOSDOp& m) const {
  // 请求早于当前主副本任期时可丢弃。
  if (m.get_map_epoch() <
      peering_state.get_info().history.same_primary_since) {
    logger().debug("{} changed after {} dropping {} ",
                   __func__ , m.get_map_epoch(), m);
    return true;
  }

  // 发往从副本的直读还要检查区间变化，即使主副本未变。
  if ((m.get_flags() & CEPH_OSD_FLAGS_DIRECT_READ)
    && !is_primary()
    && (m.get_map_epoch() <
        peering_state.get_info().history.same_interval_since))
    {
      // Note: the Objecter will resend on interval change without the primary
      // changing if it actually sent to a replica.  If the primary hasn't
      // changed since the send epoch, we got it, and we're primary, it won't
      // have resent even if the interval did change as it sent it to the primary
      // (us).
      return true;
    }

  // Note: the Objecter will resend on pg split
  // hence we can discard ops here.
  // Refer: https://github.com/ceph/ceph/pull/13235
  // 拆分前的请求可能已属于子组，客户端会重新定位。
  if (m.get_map_epoch() < peering_state.get_info().history.last_epoch_split) {
    logger().debug("{} pg split in {} dropping!", __func__,
        peering_state.get_info().history.last_epoch_split);
    return true;
  }
  // 其余路径再次按主副本任期给出结果。
  return __builtin_expect(m.get_map_epoch()
      < peering_state.get_info().history.same_primary_since, false);
}

// 判断对象是否因本地缺失、同步副本缺失或正在回填而受限。
bool PG::is_degraded_or_backfilling_object(const hobject_t& soid) const {
  /* The conditions below may clear (on_local_recover, before we queue
   * the transaction) before we actually requeue the degraded waiters
   * in on_global_recover after the transaction completes.
   */
  // 本地缺失直接判为降级，无须先查远端。
  if (peering_state.get_pg_log().get_missing().get_items().count(soid))
    return true;
  ceph_assert(!get_acting_recovery_backfill().empty());
  // 逐个检查参与副本，主副本已由本地路径检查。
  for (auto& peer : get_acting_recovery_backfill()) {
    if (peer == get_primary()) continue;
    auto peer_missing_entry = peering_state.get_peer_missing().find(peer);
    // If an object is missing on an async_recovery_target, return false.
    // This will not block the op and the object is async recovered later.
    // 只有存在该副本的缺失记录且包含目标对象才进入此分支。
    if (peer_missing_entry != peering_state.get_peer_missing().end() &&
	peer_missing_entry->second.get_items().count(soid)) {
      // 异步恢复目标可稍后补齐，跳过它仍需检查其他副本。
      if (peering_state.is_async_recovery_target(peer)) {
	continue;
      }
      return true;
    }
    // Object is degraded if after last_backfill AND
    // we are backfilling it
    // 回填目标还须同时命中已开始而未越过的范围，且对象正在恢复。
    if (is_backfill_target(peer) &&
        peering_state.get_peer_info(peer).last_backfill <= soid &&
        recovery_handler->backfill_state &&
	recovery_handler->backfill_state->get_last_backfill_started() >= soid &&
	recovery_backend->is_recovering(soid)) {
      return true;
    }
  }
  return false;
}

// 初筛能否发送对象事务，复制后端创建克隆时还要确认对端不缺作为源的头对象。
bool PG::should_send_op(
  pg_shard_t peer,
  const hobject_t &hoid)
{
  // 主副本直接应用本地事务。
  if (peer == get_primary())
    return true;
  // 本池对象先按对端已完成位置和本地已启动位置判断是否覆盖。
  bool should_send =
    (hoid.pool != (int64_t)get_info().pgid.pool() ||
     // An object has been fully pushed to the backfill target if and only if
     // hoid is not in the peer's missing set and either of the following
     // conditions is met:
     // 1. peer_info.last_backfill has passed "hoid"
     // 2. last_backfill_started has passed "hoid"
     hoid <= peering_state.get_peer_info(peer).last_backfill ||
     (has_backfill_state() && hoid <= get_last_backfill_started()));
  // 超过对端完成位置且仍在恢复时，实际写可能赶在推送之前。
  if (should_send &&
      hoid > peering_state.get_peer_info(peer).last_backfill &&
      recovery_backend->is_recovering(hoid)) {
    // last_backfill_started only marks that a push for "hoid" has been
    // enqueued, not that it has actually landed on the peer; until
    // peer_info.last_backfill itself passes "hoid" the push may still
    // be in flight, so ship an empty op rather than racing ahead of it.
    should_send = false;
  }
  // 因回填进度被挡住的副本应当是回填目标。
  if (unlikely(!should_send)) {
    ceph_assert(is_backfill_target(peer));
    logger().debug("{} issue_repop shipping empty opt to osd."
                   "{}, object {} beyond std::max(last_backfill_started, "
                   "peer_info[peer].last_backfill {})",
                   __func__, peer, hoid,
                   peering_state.get_peer_info(peer).last_backfill);
    return should_send;
  }
  // 异步恢复目标仍缺对象时也只发空操作，稍后再补数据。
  if (peering_state.is_async_recovery_target(peer) &&
      peering_state.get_peer_missing(peer).get_items().count(hoid)) {
    should_send = false;
    logger().info("{}: {} shipping empty opt to osd.{}, object {}"
                  " which is pending recovery in async_recovery_targets",
                  *this, __func__, peer, hoid);
  }
  return should_send;
}

// 将本地已经应用的版本报告给状态机。
void PG::op_applied(const eversion_t &applied_version)
{
  logger().info("{}: op_applied version {}", __func__, applied_version);
  // 已应用版本须非零且不能越过本地最新更新。
  assert(applied_version != eversion_t());
  assert(applied_version <= peering_state.get_info().last_update);
  peering_state.local_write_applied(applied_version);

#if 0
  if (is_primary() && m_scrubber) {
    // if there's a scrub operation waiting for the selected chunk to be fully updated -
    // allow it to continue
    m_scrubber->on_applied_when_primary(recovery_state.get_last_update_applied());
  }
#endif
}

// 按请求号识别重试，命中后由池后端决定何时可以复用结果。
PG::interruptible_future<std::optional<PG::complete_op_t>>
PG::already_complete(const osd_reqid_t& reqid)
{
  eversion_t version;
  version_t user_version;
  int ret;
  std::vector<pg_log_op_return_item_t> op_returns;

  // 同时查在途和正式日志，取回原请求的版本与结果。
  if (check_in_progress_op(
        reqid, &version, &user_version, &ret, &op_returns)) {
    // 此处只返回用户版本、内部版本和总返回码。
    complete_op_t dupinfo{
      user_version,
      version,
      ret};
    // 复制后端按版本找到仍缺确认的事务才共享其等待信号，纠删码后端在此直接返回就绪。
    return backend->request_committed(reqid, version).then([dupinfo] {
      return seastar::make_ready_future<std::optional<complete_op_t>>(dupinfo);
    });
  } else {
    // 未命中返回空值，调用方继续正常执行。
    return seastar::make_ready_future<std::optional<complete_op_t>>(std::nullopt);
  }
}

// 将本地对象删除与可能存在的快照反向索引删除合并。
void PG::remove_maybe_snapmapped_object(
  ceph::os::Transaction &t,
  const hobject_t &soid)
{
  // 按当前分块删除无额外代次的对象。
  t.remove(
    coll_ref->get_cid(),
    ghobject_t{soid, ghobject_t::NO_GEN, pg_whoami.shard});
  // 只有普通快照编号需要清理映射。
  if (soid.snap < CEPH_MAXSNAP) {
    OSDriver::OSTransaction _t(osdriver.get_transaction(&t));
    // 通过原事务的驱动包装删除索引项。
    int r = snap_mapper.remove_oid(soid, &_t);
    // 索引已不存在也满足删除目标，其他失败不可忽略。
    if (!(r == 0 || r == -ENOENT)) {
      logger().debug("{}: remove_oid returned {}", __func__, cpp_strerror(r));
      ceph_abort();
    }
  }
}

// 日志回滚删除对象时同时清理快照映射。
void PG::PGLogEntryHandler::remove(const hobject_t &soid) {
  LOG_PREFIX(PG::PGLogEntryHandler::remove);
  DEBUGDPP("remove {} on pglog rollback", *pg, soid);
  pg->remove_maybe_snapmapped_object(*t, soid);
}

// 前滚条目时交给通用日志裁剪器处理回滚材料。
void PG::PGLogEntryHandler::rollforward(const pg_log_entry_t &entry) {
  LOG_PREFIX(PG::PGLogEntryHandler::rollforward);
  DEBUGDPP("entry={}", *pg, entry);
  pg_log_trim::rollforward(this, entry, t);
}

// 将普通日志裁剪产生的操作写入当前事务。
void PG::PGLogEntryHandler::trim(const pg_log_entry_t &entry) {
  pg_log_trim::trim(this, entry, t);
}

// 对已移除对象使用专门的后续裁剪路径。
void PG::PGLogEntryHandler::trim_after_remove(const pg_log_entry_t &entry) {
  pg_log_trim::trim_after_remove(this, entry, t);
}

// 按回滚代次删除本地分块保留的旧对象。
void PG::PGLogEntryHandler::trim_rollback_object(
  const hobject_t &hoid,
  version_t gen,
  ceph::os::Transaction *t)
{
  LOG_PREFIX(PG::PGLogEntryHandler::trim_rollback_object);
  // 临时对象不能作为此处的回滚副本。
  ceph_assert(!hoid.is_temp());
  DEBUGDPP("trim {} {}", *pg, hoid, gen);
  t->remove(
    pg->coll_ref->get_cid(),
    ghobject_t{hoid, gen, pg->pg_whoami.shard});
}

// 获取日志回滚所需的纠删码接口，后端类型不符即失败。
static crimson::osd::ECBackend &get_ec_backend(PG &pg) {
  // only the log entries of EC pools have rollback info
  auto* ec_backend = dynamic_cast<crimson::osd::ECBackend*>(&pg.get_backend());
  ceph_assert(ec_backend);
  return *ec_backend;
}

// 为日志裁剪器提供当前池的条带布局。
const ECUtil::stripe_info_t &PG::PGLogEntryHandler::ec_get_sinfo() {
  return get_ec_backend(*pg).ec_get_sinfo();
}

// 从纠删码后端读取指定对象的映射代次信息。
std::pair<gen_t, bool> PG::PGLogEntryHandler::omap_get_generation(
  const hobject_t &hoid)
{
  return get_ec_backend(*pg).omap_get_generation(hoid);
}

// 延迟移除纠删码映射日志，覆盖新值尚未对读可见的窗口。
bool PG::PGLogEntryHandler::remove_ec_omap_journal_entry(
  const hobject_t &hoid,
  const ECOmapJournalEntry &entry)
{
  // The trimmer puts the entry's updates in t. Unlike BlueStore, the
  // crimson stores do not show t to reads before it commits, so keep the
  // entry for the reads until then.
  // 将删除动作绑定到事务提交，回调持有 PG 和条目副本。
  t->register_on_commit(
    new LambdaContext([pg=Ref<PG>(pg), hoid, entry](int) {
      get_ec_backend(*pg).remove_ec_omap_journal_entry(hoid, entry);
    }));
  // 返回真表示已安排延迟清理。
  return true;
}

// 按对象和版本裁去映射日志中的删除记录。
void PG::PGLogEntryHandler::omap_trim_delete_from_journal(
  const hobject_t &hoid,
  const version_t version)
{
  get_ec_backend(*pg).omap_trim_delete_from_journal(hoid, version);
}

// 丢失删除路径尚不支持，不能用同步接口推断对象存在性。
bool PG::PGLogEntryHandler::object_exists(const ghobject_t &oid) {
  // The trimmer asks this only for an object of a lost delete in the
  // ECOmapJournal. Crimson does not implement mark_unfound_lost (see
  // PG::mark_unfound_lost()), so it never makes a lost delete. The
  // handler is synchronous and cannot stat the store: when crimson
  // supports lost deletes, it must find out first if the object exists.
  ceph_abort_msg("crimson does not support lost deletes");
}

// 登记当前基于日志的恢复任务，同一时间只允许一个。
void PG::set_pglog_based_recovery_op(PglogBasedRecovery *op) {
  ceph_assert(!pglog_based_recovery_op);
  pglog_based_recovery_op = op;
}

// 仅解除任务登记，调用方另行决定是否取消。
void PG::reset_pglog_based_recovery_op() {
  pglog_based_recovery_op = nullptr;
}

// 有活动任务时先请求取消，再移除登记。
void PG::cancel_pglog_based_recovery_op() {
  if (pglog_based_recovery_op) {
    pglog_based_recovery_op->cancel();
    reset_pglog_based_recovery_op();
  }
}

// 恢复完成回调须重新确认 PG 状态和回调身份。
void PG::C_PG_FinishRecovery::finish(int r) {
  LOG_PREFIX(PG::C_PG_FinishRecovery::finish);
  auto &peering_state = pg.get_peering_state();
  // 已进入删除或又变为不干净时跳过收尾。
  if (peering_state.is_deleting() || !peering_state.is_clean()) {
    DEBUGDPP("raced with delete or repair", pg);
    return;
  }
  // When recovery is initiated by a repair, that flag is left on
  // 清除修复触发恢复时遗留的状态位。
  peering_state.state_clear(PG_STATE_REPAIR);
  // 只有当前登记的回调才能清除多余副本并通知校验器。
  if (this == pg.recovery_finisher) {
    peering_state.purge_strays();
    // 撤销登记后刷新统计并通知恢复结束。
    pg.recovery_finisher = nullptr;
    pg.publish_stats_to_osd();
    pg.scrubber.recovery_completed();
  } else {
    DEBUGDPP("stale recovery finsher", pg);
  }
}
// 按请求号从两阶段日志中查找原操作的版本和结果。
bool PG::check_in_progress_op(
  const osd_reqid_t& reqid,
  eversion_t *version,
  version_t *user_version,
  int *return_code,
  std::vector<pg_log_op_return_item_t> *op_returns
  ) const
{
  return (
    // 先查预计日志以覆盖正式入日志前的窗口。
    projected_log.get_request(reqid, version, user_version, return_code,
                              op_returns) ||
    // 在途未命中再查对等状态机持有的正式日志。
    peering_state.get_pg_log().get_log().get_request(
      reqid, version, user_version, return_code, op_returns));
}

// 按目标是否为本机选择纠删码推送路径。
void PG::send_message_osd_cluster(int osd, MOSDPGPush* msg, epoch_t from_epoch)
{
  logger().debug("{}: MOSDPGPush from_epoch {} to osd.{}",
                 __func__, from_epoch, osd);
  // 本机直接交给恢复后端，返回时异步处理可能尚未结束。
  if (whoami_shard().osd == osd) {
    // the rest of handle_push() may finish after this returns
    std::ignore =
      static_cast<ECRecoveryBackend&>(*recovery_backend).handle_push(msg);
  } else {
    // 远端消息包装为目标列表，沿通用集群发送接口转交。
    std::vector wrapped_msg {
      std::make_pair(osd, static_cast<Message*>(msg))
    };
    send_message_osd_cluster(wrapped_msg, from_epoch);
  }
}

// 按非主分块维护部分写入跳过的连续版本范围。
void PG::PGLogEntryHandler::partial_write(pg_info_t *info,
                                          eversion_t previous_version,
                                          const pg_log_entry_t &entry)
{
  assert(info != nullptr);
  // 本条没有分块限制且没有历史范围时无需更新。
  if (entry.written_shards.empty() && info->partial_writes_last_complete.empty()) {
    return;
  }
  logger().debug("{}: version version={} written_shards={}"
                 " pwlc={} previous_version={}",
                 __func__,
                 entry.version,
                 entry.written_shards,
                 info->partial_writes_last_complete,
                 previous_version);
  const pg_pool_t &pool = pg->get_pool();
  // 遍历池中的非主分块，进度表按实际分块号索引。
  for (shard_id_t shard : pool.nonprimary_shards) {
    // written_shards holds relative shard ids
    auto pwlc_iter = info->partial_writes_last_complete.find(shard);
    // 日志用相对分块号，先转换再判断该分块是否被跳过。
    if (!entry.is_written_shard(pool.get_relative_shard(shard))) {
      // 第一次跳过时以前一版本和当前版本建立范围。
      if (pwlc_iter == info->partial_writes_last_complete.end()) {
	// 1st partial write since all logs were updated
	info->partial_writes_last_complete[shard] =
	  std::pair(previous_version, entry.version);

	continue;
      }
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // 两端相等时先检查记录是否允许开启新的范围。
      if (old_v == new_v) {
        // 最大版本标记回填或异步恢复中的无效进度。
        if (old_v.version == eversion_t::max().version) {
	  // shard is backfilling or in async recovery, pwlc is
	  // invalid
          logger().debug("{}: pwlc invalid {}", __func__, shard);
	// 已在对等阶段推进到当前或更高序号时保留原纪元。
	} else if (old_v.version >= entry.version.version) {
	  // Abnormal case - consider_adjusting_pwlc may advance pwlc
	  // during peering because all shards have updates but these
	  // have not been marked complete. At the end of peering
	  // partial_write catches up with these entries - these need
	  // to be ignored to preserve old_v.epoch
          logger().debug("{}: pwlc is ahead of entry {}", __func__, shard);
	} else {
	  // 从上一版本重新展开连续区间。
	  old_v = previous_version;
	  new_v = entry.version;
	}
      // 已有范围恰好接到上一版本时只扩展右端。
      } else if (new_v == previous_version) {
	// Subsequent partial write, contiguous versions
	new_v = entry.version;
      } else {
	// Subsequent partial write, discontiguous versions
        // 版本不连续时不能越过缺口推进。
        logger().debug("{}: cannot update shard {}", __func__, shard);
      }
    // 本次写到该分块时仅需收拢已有记录。
    } else if (pwlc_iter != info->partial_writes_last_complete.end()) {
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // Log updated or shard absent, partial write entry is a no-op
      // 无效标记和领先于当前条目的进度仍须保留。
      if (old_v.version == eversion_t::max().version) {
	// shard is backfilling or in async recovery, pwlc is invalid
        logger().debug("{}: pwlc invalid {}", __func__, shard);
      } else if (old_v.version >= entry.version.version) {
	// Abnormal case - see above
        logger().debug("{}: pwlc is ahead of entry {}", __func__, shard);
      } else {
	// 将两个端点同时推进到本次写入版本。
	old_v = new_v = entry.version;
      }
    }
  }
  logger().debug("{}: after pwlc={}",
                 __func__, info->partial_writes_last_complete);
}

// 选择校验优先级，数值越大越优先。
unsigned PG::get_scrub_priority()
{
  // a higher value -> a higher priority
  int64_t pool_scrub_priority =
    get_pgpool().info.opts.value_or(pool_opts_t::SCRUB_PRIORITY, (int64_t)0);
  // 池级配置为正才覆盖本地 OSD 默认值。
  return pool_scrub_priority > 0 ? pool_scrub_priority :
    crimson::common::local_conf().get_val<uint64_t>("osd_scrub_priority");
}

// 拆分集合时将子组克隆的快照索引键一起迁移。
seastar::future<> PG::split_colls(
  spg_t child,
  int split_bits,
  int seed,
  const pg_pool_t *pool,
  ObjectStore::Transaction &t)
{
  LOG_PREFIX(PG::split_colls);
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  // 父子集合的拆分事务在父组对应的存储上执行。
  auto store = shard_services.get_store(store_index);
  const coll_t parent_coll = coll_ref->get_cid();
  const coll_t child_coll{child};
  const auto parent_mapper_oid = pgid.make_snapmapper_oid();
  const auto child_mapper_oid = child.make_snapmapper_oid();

  // Each PG has a snap mapper object of its own. The split moves the
  // clones that belong to the child, and the snap mapper keys of those
  // clones must follow: otherwise the child is not able to trim them,
  // while the parent is left with keys of objects it no longer holds.
  //
  // The keys are read from the store. So, first wait for the snap mapper
  // updates that were already submitted to be readable. No new ones are
  // expected: the split starts a new interval, and the client and the
  // snap-trim operations of the previous one were interrupted.
  // 等先前提交的索引更新可读，再从父组扫描。
  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::flush>(store, coll_ref);

  // 按拆分位数、种子、池和分块构造子组的对象前缀。
  const auto child_prefixes = SnapMapper::make_object_prefixes(
    split_bits, seed, child.pool(), child.shard);
  std::map<std::string, ceph::bufferlist> child_keys;
  auto select = [&](std::string_view key, std::string_view value) {
    // 只复制归属子组的键值，回调结束后不能继续借用视图。
    if (SnapMapper::is_key_under_prefixes(key, child_prefixes)) {
      ceph::bufferlist bl;
      bl.append(value);
      // 同键覆盖使存储重试时重复看到的键只保留一份。
      child_keys.insert_or_assign(std::string{key}, std::move(bl));
    }
    return omap_iter_ret_t::NEXT;
  };
  // No 'on_conflict' handler is used, and the keys collected are never
  // discarded: when the store retries the read, it either continues
  // from where the previous attempt stopped (SeaStore's btree omap), or
  // starts over. Both are fine here: the keys are not being modified,
  // and a key that is seen twice is entered once.
  // 从父组索引开头遍历，收集完成后才修改两端。
  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store,
      coll_ref,
      parent_mapper_oid,
      ObjectStore::omap_iter_seek_t::min_lower_bound(),
      std::move(select), 0, nullptr
  ).handle_error(
    // 索引对象不存在表示没有键可迁移，其他错误触发断言。
    crimson::ct_error::enoent::handle([] {
      // no snap mapper object: no keys to move
      return omap_iter_ret_t::NEXT;
    }),
    crimson::ct_error::assert_all("snap mapper omap_iterate error"));
  DEBUGDPP("child {}: moving {} snap mapper keys",
           *this, child, child_keys.size());

  // 先创建子集合，再按同一位数和种子拆分对象。
  create_pg_collection(t, child, split_bits);
  t.split_collection(
    parent_coll,
    split_bits,
    seed,
    child_coll);
  // 初始化子组磁盘结构，即使没有克隆也创建索引对象。
  init_pg_ondisk(t, child, pool);
  t.touch(child_coll, child_mapper_oid);
  // 仅有命中键时才构造父组待删键集。
  if (!child_keys.empty()) {
    std::set<std::string> moved;
    for (const auto& [key, _] : child_keys) {
      moved.insert(key);
    }
    // 在同一事务向子组写入键值并从父组删除对应键。
    t.omap_setkeys(child_coll, child_mapper_oid, child_keys);
    t.omap_rmkeys(parent_coll, parent_mapper_oid, moved);
  }
  // 等拆分事务完成后才返回。
  co_await crimson::os::with_store_do_transaction(
    store, coll_ref, std::move(t));
}

// 在目标分片登记合并源及其原执行分片。
void PG::add_merge_source(
    spg_t source,
    core_id_t birth_shard,
    seastar::foreign_ptr<Ref<PG>> source_pg)
{
  LOG_PREFIX(PG::add_merge_source);
  // 包装跨核引用，让目标分片可共享持有源组。
  auto wrapped =
    crimson::make_local_shared_foreign<Ref<PG>>(std::move(source_pg));
  // 按源组标识去重，避免重复到达多占一个名额。
  auto [_, inserted] = merge_rendezvous.sources.emplace(
    source, std::make_pair(birth_shard, std::move(wrapped)));
  if (inserted) {
    DEBUG("target {} source {} arrived from shard {} ({} total)",
          get_pgid(), source, birth_shard,
          merge_rendezvous.sources.size());
    // 仅首次插入才增加到达计数。
    merge_rendezvous.arrivals.signal(1);
  } else {
    DEBUG("target {} source {} already registered, ignoring",
          get_pgid(), source);
  }
}

// 等齐指定数量的不同源组后一次性交出引用。
seastar::future<PG::merge_source_map_t>
PG::collect_merge_sources(std::size_t n)
{
  LOG_PREFIX(PG::collect_merge_sources);
  DEBUG("target {} waiting for {} sources ({} already arrived)",
        get_pgid(), n, merge_rendezvous.sources.size());
  try {
    // 消费已到达和后续到达的共计指定数量的许可。
    co_await merge_rendezvous.arrivals.wait(n);
  // 重置打断等待时返回空集合，调用者可放弃本次合并。
  } catch (const seastar::broken_semaphore&) {
    DEBUG("target {} merge rendezvous broken, aborting wait", get_pgid());
    co_return merge_source_map_t{};
  }
  // 计数必须与登记表一致，再移交全部源组。
  ceph_assert(merge_rendezvous.sources.size() == n);
  auto sources = std::move(merge_rendezvous.sources);
  merge_rendezvous.sources.clear();
  co_return sources;
}

// 打断本轮等待并为下一次合并建立空的登记表和计数器。
void PG::reset_merge_rendezvous()
{
  // Unblock any waiter in collect_merge_sources() with broken(); then
  // replace the semaphore so the next merge attempt starts at zero signals.
  merge_rendezvous.arrivals.broken();
  merge_rendezvous = merge_rendezvous_t{};
}

// 同步合并源组状态，并把集合变更追加到对等事务。
void PG::merge_from(
    merge_source_map_t& sources,
    PeeringCtx &rctx,
    unsigned split_bits,
    const pg_merge_meta_t& last_pg_merge_meta)
{
  LOG_PREFIX(PG::merge_from);
  DEBUG("target {}", get_pgid());

  std::map<spg_t, PeeringState*> source_states;
  // 借用仍由源引用持有的状态机，按源组编号建立索引。
  for (auto& [pgid, entry] : sources) {
    auto& src_pg = entry.second;
    source_states.emplace(pgid, &src_pg->peering_state);
  }

  // Updates the target's PeeringState and stats (Synchronous)
  // 先汇总历史和统计，再安排磁盘集合合并。
  peering_state.merge_from(source_states, rctx, split_bits, last_pg_merge_meta);

  // We iterate through each source and move its objects into the target collection
  // 逐个取得源集合和共同的目标集合。
  for (auto& [pgid, entry] : sources) {
    auto& src_pg = entry.second;
    auto src_coll = src_pg->get_collection_ref()->get_cid();
    auto dst_coll = coll_ref->get_cid();
    DEBUG("merging source {}", pgid);

    // Remove source-specific metadata objects that are no longer needed
    // now that the collections are being collapsed.
    // 合并前删除源组专属索引对象和元数据对象。
    rctx.transaction.remove(src_coll, src_pg->get_pgid().make_snapmapper_oid());
    rctx.transaction.remove(src_coll, src_pg->pgmeta_oid);
    // Move source collection into target collection.
    // 只登记集合合并操作，提交由外层事件负责。
    rctx.transaction.merge_collection(src_coll, dst_coll, split_bits);
  }

  // Adjust the collection and snap_mapper to reflect the
  // new, smaller PG count (reducing bitmask).
  // 同步收窄目标集合及快照索引的哈希位数。
  rctx.transaction.collection_set_bits(coll_ref->get_cid(), split_bits);
  snap_mapper.update_bits(split_bits);
}

// 当前尚未计算迁移进度，调用者始终得到空值。
std::optional<hobject_t> PG::consider_updating_migration_watermark(
  std::set<hobject_t> &deleted, const eversion_t &version) {
  // TODO: Implement migration watermark logic
  return std::nullopt;  // For now, return empty
}

}
