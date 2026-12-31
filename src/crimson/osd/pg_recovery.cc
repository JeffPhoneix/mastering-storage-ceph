// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <utility>

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/common/type_helpers.h"
#include "crimson/osd/backfill_facades.h"
#include "crimson/osd/osd_operations/background_recovery.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_recovery.h"

#include "messages/MOSDPGRecoveryDelete.h"
#include "osd/osd_types.h"
#include "osd/PeeringState.h"

SET_SUBSYS(osd);

using std::map;
using std::set;

namespace crimson::osd {

// 扫描和受限流的对象恢复都按成本一、优先级零的后台尽力服务类别排队。
static constexpr crimson::osd::scheduler::params_t backfill_throttle_params{
  1, 0, 0, SchedulerClass::background_best_effort
};

// 为当前 PG 启动按缺失日志推进的后台循环。
void PGRecovery::start_pglogbased_recovery()
{
  // 在所属核注册操作，由后台任务自行重复执行恢复批次。
  auto [op, fut] = pg->get_shard_services().start_operation<PglogBasedRecovery>(
    static_cast<crimson::osd::PG*>(pg),
    pg->get_shard_services(),
    // 固定启动纪元，供每轮判断先前的对等状态是否仍有效。
    pg->get_osdmap_epoch(),
    // 延迟参数以秒计，此处首次执行前等待一毫秒。
    float(0.001));
  // 将操作指针登记到 PG 供取消使用，这里不等待整个恢复循环。
  pg->set_pglog_based_recovery_op(op.get());
}

// 组织一批对象任务，待本批结束后决定继续、转回填或结束恢复。
PGRecovery::interruptible_future<seastar::stop_iteration>
PGRecovery::start_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  PglogBasedRecovery &recover_op,
  size_t max_to_start)
{
  LOG_PREFIX(PGRecovery::start_recovery_ops);
  DEBUGDPP("{} max {}", *pg->get_dpp(), recover_op, max_to_start);

  // 只有完成对等协商的主副本才能安排这批恢复。
  assert(pg->is_primary());
  assert(pg->is_peered());

  // 起始纪元已失效或操作被主动取消时停止循环，不投递完成事件。
  if (pg->has_reset_since(recover_op.get_epoch_started()) ||
      recover_op.is_cancelled()) {
    DEBUGDPP("recovery {} cancelled.", *pg->get_dpp(), recover_op);
    co_return seastar::stop_iteration::yes;
  }
  // 排除过期任务后，当前 PG 应仍处于日志恢复阶段。
  ceph_assert(pg->is_recovering());

  // in ceph-osd the do_recovery() path handles both the pg log-based
  // recovery and the backfill, albeit they are separated at the layer
  // of PeeringState. In crimson-osd backfill has been cut from it, so
  // and do_recovery() is actually solely for pg log-based recovery.
  // At the time of writing it's considered to move it to FSM and fix
  // the naming as well.
  // 本循环不与回填或删除阶段共用一批任务。
  assert(!pg->is_backfilling());
  assert(!pg->get_peering_state().is_deleting());

  // 收集新任务和复用的在途等待，二者都占用本批名额。
  std::vector<interruptible_future<>> started;
  started.reserve(max_to_start);
  // 优先补本地缺失，使主副本获得向其他副本推送所需的数据。
  max_to_start -= start_primary_recovery_ops(trigger, max_to_start, &started);
  // 剩余名额才分给对端，避免超过每轮上限。
  if (max_to_start > 0) {
    max_to_start -= start_replica_recovery_ops(trigger, max_to_start, &started);
  }

  // 等待本批任务全部成功，未被内部消费的失败会阻止后续完成判断。
  co_await interruptor::when_all_succeed(std::move(started));

  //TODO: maybe we should implement a recovery race interruptor in the future
  // 挂起期间可能重置或取消，恢复执行后须再次核实任务身份。
  if (pg->has_reset_since(recover_op.get_epoch_started()) ||
      recover_op.is_cancelled()) {
    DEBUGDPP("recovery {} cancelled.", *pg->get_dpp(), recover_op);
    co_return seastar::stop_iteration::yes;
  }
  // 仍有效的任务才能按日志恢复阶段的状态继续判断。
  ceph_assert(pg->is_recovering());
  ceph_assert(!pg->is_backfilling());

  // 以当前缺失状态判断是否结束，不能仅凭本批没有启动新操作。
  if (!pg->get_peering_state().needs_recovery()) {
    /* Clear PG_STATE_RECOVERING before posting recovery completion events
     * to prevent race condition with DeferRecovery. 
     * See https://tracker.ceph.com/issues/73314.
     *
     * This matches the Classic OSD approach in PrimaryLogPG::start_recovery_ops().
     * When DeferRecovery arrives, it checks !state_test(PG_STATE_RECOVERING)
     * and discards itself if the flag is already clear, preventing the crash
     * that occurs when AllReplicasRecovered arrives at NotRecovering state. */
    // 先清除恢复中标志，使随后到达的推迟恢复事件能识别阶段已结束。
    pg->get_peering_state().state_clear(PG_STATE_RECOVERING);
    // 同时撤销本轮强制恢复标志。
    pg->get_peering_state().state_clear(PG_STATE_FORCED_RECOVERY);

    // 日志缺失已补齐后，仍可能有目标需要按对象范围回填。
    if (pg->get_peering_state().needs_backfill()) {
      DEBUGDPP("recovery done, queuing backfill", *pg->get_dpp());
      // 请求对等状态机进入回填流程，实际扫描须等取得预留。
      request_backfill();
    } else {
      DEBUGDPP("recovery done, no backfill", *pg->get_dpp());
      // 无需回填时直接报告所有副本恢复完成。
      all_replicas_recovered();
    }
    // 清除 PG 上的当前操作指针并终止后台循环。
    pg->reset_pglog_based_recovery_op();
    co_return seastar::stop_iteration::yes;
  }
  // 仍有缺失时让后台操作再次选择恢复对象。
  co_return seastar::stop_iteration::no;
}

// 从主副本的缺失版本索引选择本批可执行的任务。
size_t PGRecovery::start_primary_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  size_t max_to_start,
  std::vector<PGRecovery::interruptible_future<>> *out)
{
  LOG_PREFIX(PGRecovery::start_primary_recovery_ops);
  // 离开日志恢复阶段后不再占用本批名额。
  if (!pg->is_recovering()) {
    return 0;
  }

  // 本地无缺失时可把内存中的完成版本追到最新更新版本。
  if (!pg->get_peering_state().have_missing()) {
    pg->get_peering_state().local_recovery_complete();
    return 0;
  }

  // 用日志缺失表同时查询版本顺序和每个对象的所需版本。
  const auto &missing = pg->get_peering_state().get_pg_log().get_missing();

  DEBUGDPP("recovering {} in pg {}, missing {}",
           *pg->get_dpp(),
           pg->get_recovery_backend()->total_recovering(),
           *static_cast<crimson::osd::PG*>(pg),
           missing);

  // 分别累计加入批次的任务和阻止扫描游标前进的跳过项。
  unsigned started = 0;
  int skipped = 0;

  // 用纪元零和上次请求的版本号构造包含下界的查找键。
  auto p = missing.get_rmissing().lower_bound(
    eversion_t(0, pg->get_peering_state().get_pg_log().get_log().last_requested));
  // 沿缺失版本索引前进，名额用尽或到达表尾即停。
  while (started < max_to_start && p != missing.get_rmissing().end()) {
    // TODO: chain futures here to enable yielding to scheduler?
    hobject_t soid;
    // 保留当前索引版本，后面推进迭代器后仍要用它更新游标。
    eversion_t v = p->first;

    // 尝试从日志的对象索引取得该对象最新一条记录。
    auto it_objects = pg->get_peering_state().get_pg_log().get_log().objects.find(p->second);
    // 尚有对应日志时，以更新或删除记录中的对象标识为准。
    if (it_objects != pg->get_peering_state().get_pg_log().get_log().objects.end()) {
      // look at log!
      pg_log_entry_t *latest = it_objects->second;
      assert(latest->is_update() || latest->is_delete());
      soid = latest->soid;
    } else {
      // 日志索引没有该项时仍可使用缺失表中的标识。
      soid = p->second;
    }

    // 快照克隆的恢复还依赖头对象。
    hobject_t head = soid.get_head();

    // 找不到对象的恢复来源时保留缺口，继续尝试后面的对象。
    if (pg->get_peering_state().get_missing_loc().is_unfound(soid)) {
      DEBUGDPP("object {} unfound", *pg->get_dpp(), soid);
      ++skipped;
      ++p;
      continue;
    }
    // 头对象没有可用来源时也推迟依赖它的克隆。
    if (pg->get_peering_state().get_missing_loc().is_unfound(head)) {
      DEBUGDPP("head object {} unfound", *pg->get_dpp(), soid);
      ++skipped;
      ++p;
      continue;
    }

    // 取出所需版本后先推进迭代器，后续分支无需重复推进。
    const pg_missing_item& item = missing.get_items().find(p->second)->second;
    ++p;

    // 本地缺头对象时要先恢复头对象。
    bool head_missing = missing.is_missing(head);
    DEBUGDPP(
      "{} item.need {} {} {} {} {}",
      *pg->get_dpp(),
      soid,
      item.need,
      missing.is_missing(soid) ? " (missing)":"",
      head_missing ? " (missing head)":"",
      pg->get_recovery_backend()->is_recovering(soid) ? " (recovering)":"",
      pg->get_recovery_backend()->is_recovering(head) ? " (recovering head)":"");

    // TODO: handle lost/unfound
    // 同一对象已有任务时共享其整体恢复结果，避免重复传输。
    if (pg->get_recovery_backend()->is_recovering(soid)) {
      auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
      // 把已有等待计入本批，下一轮判断须等它结束。
      out->emplace_back(recovery_waiter.wait_for_recovered(trigger));
      ++started;
    // 仅头对象在恢复时暂缓依赖它的对象，不另占名额。
    } else if (pg->get_recovery_backend()->is_recovering(head)) {
      ++skipped;
    } else {
      // 头对象也在缺失表中时改用它自己的所需版本。
      if (head_missing) {
	auto it = missing.get_items().find(head);
	assert(it != missing.get_items().end());
	auto head_need = it->second.need;
	// 后台恢复开启限流，并留下跳过标记以便重访当前项。
	out->emplace_back(recover_missing(trigger, head, head_need, true));
	++skipped;
      } else {
	// 头对象齐备时按当前缺失项的版本直接发起恢复。
	out->emplace_back(recover_missing(trigger, soid, item.need, true));
      }
      // 无论实际补头对象还是当前对象，均只加入一个任务。
      ++started;
    }

    // 本轮一旦跳过任何条目，后续启动成功也不能越过此前缺口。
    if (!skipped)
      // 仅保存索引中的版本号，下一轮从包含该版本的下界查起。
      pg->get_peering_state().set_last_requested(v.version);
  }

  DEBUGDPP("started {} skipped {}", *pg->get_dpp(), started, skipped);

  // 返回占用的名额数，供调用方计算对端可用余额。
  return started;
}

// 按 PG 给出的副本顺序，从各自最旧的缺失版本开始补齐。
size_t PGRecovery::start_replica_recovery_ops(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  size_t max_to_start,
  std::vector<PGRecovery::interruptible_future<>> *out)
{
  LOG_PREFIX(PGRecovery::start_replica_recovery_ops);
  // 不在恢复阶段时忽略剩余名额。
  if (!pg->is_recovering()) {
    return 0;
  }
  uint64_t started = 0;

  // 副本选择依赖非空的参与恢复和回填的分片集合。
  assert(!pg->get_peering_state().get_acting_recovery_backfill().empty());

  // 由对等状态决定先检查哪些副本。
  auto recovery_order = get_replica_recovery_order();
  // 各副本共用同一批名额，主副本不应出现在此列表。
  for (auto &peer : recovery_order) {
    assert(peer != pg->get_peering_state().get_primary());
    // 每轮只读取这个目标自己的缺失记录。
    const auto& pm = pg->get_peering_state().get_peer_missing(peer);

    DEBUGDPP("peer osd.{} missing {} objects", *pg->get_dpp(), peer, pm.num_missing());
    TRACEDPP("peer osd.{} missing {}", *pg->get_dpp(), peer, pm.get_items());

    // recover oldest first
    // 按缺失版本递增遍历，达到全批上限即停止选择。
    for (auto p = pm.get_rmissing().begin();
	 p != pm.get_rmissing().end() && started < max_to_start;
	 ++p) {
      const auto &soid = p->second;

      // 尚未找到恢复来源的对象留待后续重新定位。
      if (pg->get_peering_state().get_missing_loc().is_unfound(soid)) {
	DEBUGDPP("object {} still unfound", *pg->get_dpp(), soid);
	continue;
      }

      // 对照该副本的回填边界区分日志恢复和回填负责的范围。
      const pg_info_t &pi = pg->get_peering_state().get_peer_info(peer);
      // 边界之后的缺失项应已由在途恢复覆盖。
      if (soid > pi.last_backfill) {
	// 若连在途记录也没有，则状态不一致，不能悄悄跳过。
	if (!pg->get_recovery_backend()->is_recovering(soid)) {
	  ERRORDPP(
	    "object {} in missing set for backfill (last_backfill {})"
	    " but not in recovering",
	    *pg->get_dpp(),
	    soid,
	    pi.last_backfill);
	  ceph_abort_msg("start_replica_recovery_ops error");
	}
	// 边界外已有任务时不再从日志路径重复发起。
	continue;
      }

      // 边界内已在恢复的对象通过共享等待加入本批。
      if (pg->get_recovery_backend()->is_recovering(soid)) {
	DEBUGDPP("already recovering object {}", *pg->get_dpp(), soid);
	auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
	// 等对象整体恢复，避免为另一个缺失副本重复推送。
	out->emplace_back(recovery_waiter.wait_for_recovered(trigger));
	started++;
	continue;
      }

      // 缺少的是删除操作时直接传播删除版本，无需读取对象内容。
      if (pg->get_peering_state().get_missing_loc().is_deleted(soid)) {
	DEBUGDPP("soid {} is a delete, removing", *pg->get_dpp(), soid);
	map<hobject_t,pg_missing_item>::const_iterator r =
	  pm.get_items().find(soid);
	started++;
	// 从目标缺失项取得应当补齐的删除版本。
	out->emplace_back(
	  prep_object_replica_deletes(trigger, soid, r->second.need));
	continue;
      }

      // 克隆的头对象仍在主副本缺失时，先等本地恢复。
      if (soid.is_snap() &&
	  pg->get_peering_state().get_pg_log().get_missing().is_missing(
	    soid.get_head())) {
	DEBUGDPP("head {} still missing on primary", *pg->get_dpp(), soid.get_head());
	continue;
      }

      // 主副本自身尚无对象时也无法提供推送数据。
      if (pg->get_peering_state().get_pg_log().get_missing().is_missing(soid)) {
	DEBUGDPP("soid {} still missing on primary", *pg->get_dpp(), soid);
	continue;
      }

      DEBUGDPP("recover_object_replicas({})", *pg->get_dpp(), soid);
      // 从副本缺失表中取得它要求的版本。
      map<hobject_t,pg_missing_item>::const_iterator r = pm.get_items().find(
	soid);
      started++;
      // 将受限流的推送任务加入批次，由外层统一等待。
      out->emplace_back(
	prep_object_replica_pushes(trigger, soid, r->second.need));
    }
  }

  // 返回所有副本合计占用的任务数。
  return started;
}

// 按对象合并本地恢复请求，只有首次登记者启动后端任务。
PGRecovery::interruptible_future<>
PGRecovery::recover_missing(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t &soid,
  eversion_t need,
  bool with_throttle)
{
  LOG_PREFIX(PGRecovery::recover_missing);
  DEBUGDPP("{} v {}", *pg->get_dpp(), soid, need);
  // 在可能等待限流前建立在途记录，让其他请求可以加入等待。
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  // 新登记的调用方负责选择删除恢复或数据恢复。
  if (added) {
    DEBUGDPP("{} v {}, new recovery", *pg->get_dpp(), soid, need);
    // 最新状态为删除时恢复删除结果，无需拉取旧数据。
    if (pg->get_peering_state().get_missing_loc().is_deleted(soid)) {
      // 跟踪删除任务的阻塞期，并在任务结束前保持等待对象存活。
      return recovering.wait_track_blocking(
	trigger,
	pg->get_recovery_backend()->recover_delete(soid, need));
    } else {
      // 将数据恢复和它的异常收尾都关联到本次阻塞事件。
      return recovering.wait_track_blocking(
	trigger,
	// 后台任务申请限流名额，紧急恢复传入假值直接调用后端。
	(with_throttle
	  ? recover_object_with_throttle(soid, need)
	  : recover_object(soid, need)
	).handle_exception_interruptible(
	  [=, this, soid = std::move(soid)] (auto e) {
	  // 此处只传本机标识，失败回调会跳过本机，不会据此标记远端缺失。
	  on_failed_recover({ pg->get_pg_whoami() }, soid, need);
	  // 消费到达此处理器的普通异常，任务就绪并不证明缺失已消除。
	  return seastar::make_ready_future<>();
	})
      );
    }
  } else {
    // 重复请求等待先前登记者发出的整体恢复通知。
    return recovering.wait_for_recovered();
  }
}

// 合并同一对象的副本删除，待需要删除的对端回复后再检查本地状态。
RecoveryBackend::interruptible_future<> PGRecovery::prep_object_replica_deletes(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::prep_object_replica_deletes);
  DEBUGDPP("soid {} need v {}", *pg->get_dpp(), soid, need);
  // 与数据恢复共用按对象索引的在途表。
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  // 只有新建等待项的调用方负责发送删除。
  if (added) {
    DEBUGDPP("soid {} v {}, new recovery", *pg->get_dpp(), soid, need);
    // 让阻塞跟踪覆盖对端确认和后续完成处理。
    return recovering.wait_track_blocking(
      trigger,
      // 后端向缺失该对象的分片发送删除并等待对应回执。
      pg->get_recovery_backend()->push_delete(soid, need).then_interruptible(
	[=, this] {
        // 主副本也不再缺失时，才能把这次删除计为整体完成。
        if (!pg->get_peering_state().get_pg_log().get_missing().is_missing(soid)) {
          object_stat_sum_t stat_diff;
          // 按对象计一次恢复，避免按回复的副本数累加。
          stat_diff.num_objects_recovered = 1;
          // 删除完成路径无需清理数据对象的恢复读标记。
          on_global_recover(soid, stat_diff, true);
        }
	return seastar::make_ready_future<>();
      })
    );
  } else {
    // 已有任务时复用其完成信号。
    return recovering.wait_for_recovered();
  }
}

// 为副本缺失的数据加入一次受限流的恢复。
RecoveryBackend::interruptible_future<> PGRecovery::prep_object_replica_pushes(
  RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::prep_object_replica_pushes);
  DEBUGDPP("soid {} v {}", *pg->get_dpp(), soid, need);
  // 先以对象标识登记，多个副本的需求可以共用这次传输。
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(soid);
  // 首个登记者负责启动并跟踪推送。
  if (added) {
    DEBUGDPP("soid {} v {}, new recovery", *pg->get_dpp(), soid, need);
    return recovering.wait_track_blocking(
      trigger,
      // 取得恢复名额后才调用后端。
      recover_object_with_throttle(soid, need)
      .handle_exception_interruptible(
	[=, this, soid = std::move(soid)] (auto e) {
	// 以本机为来源的普通异常不会将某个远端误标为缺失。
	on_failed_recover({ pg->get_pg_whoami() }, soid, need);
	// 结束此次等待，是否仍需恢复由外层重新查缺失状态。
	return seastar::make_ready_future<>();
      })
    );
  } else {
    // 后来的调用者只等待已有任务整体完成。
    return recovering.wait_for_recovered();
  }
}

// 把本地恢复引起的快照索引和日志变化加入调用方事务。
RecoveryBackend::interruptible_future<>
PGRecovery::on_local_recover(
  const hobject_t& soid,
  const ObjectRecoveryInfo& recovery_info,
  const bool is_delete,
  ceph::os::Transaction& t,
  bool is_repair)
{
  LOG_PREFIX(PGRecovery::on_local_recover);
  DEBUGDPP("{}", *pg->get_dpp(), soid);
  // 非删除数据若早于本地所需版本，要核对是否属于丢失回退。
  if (const auto &log = pg->get_peering_state().get_pg_log();
      !is_delete &&
      log.get_missing().is_missing(recovery_info.soid) &&
      log.get_missing().get_items().find(recovery_info.soid)->second.need > recovery_info.version) {
    // 此版本差异分支只允许在主副本出现。
    assert(pg->is_primary());
    // 查最新日志操作，遇到尚未支持的丢失回退直接终止。
    if (const auto* latest = log.get_log().objects.find(recovery_info.soid)->second;
        latest->op == pg_log_entry_t::LOST_REVERT) {
      ceph_abort_msg("mark_unfound_lost (LOST_REVERT) is not implemented yet");
    }
  }

  // 异步执行本地状态更新，调用方须让恢复信息和事务存活到异步任务结束。
  return RecoveryBackend::interruptor::async(
    [soid, &recovery_info, is_delete, &t, is_repair, FNAME, this] {
    // 仅快照克隆需要同步重建快照到对象的映射。
    if (soid.is_snap()) {
      // 复用对象恢复事务，使索引修改与对象变更一起提交。
      OSDriver::OSTransaction _t(pg->get_osdriver().get_transaction(&t));
      // 先撤掉旧映射，避免保留已不属于该克隆的快照。
      [[maybe_unused]] int r = pg->get_snap_mapper().remove_oid(soid, &_t);
      // 原本没有映射也允许继续，其他错误违反预期。
      assert(r == 0 || r == -ENOENT);

      // 删除只需移除索引，恢复数据才要重新添加。
      if (!is_delete) {
        set<snapid_t> snaps;
        // 用克隆的快照号查找恢复信息记录的关联快照。
        auto p = recovery_info.ss.clone_snaps.find(soid.snap);
        // 仅在找到克隆关系时重建索引，缺失时记录错误并继续。
        if (p != recovery_info.ss.clone_snaps.end()) {
          // 将关联快照去重后随原事务写回映射。
          snaps.insert(p->second.begin(), p->second.end());
          pg->get_snap_mapper().add_oid(recovery_info.soid, snaps, &_t);
        } else {
          ERRORDPP("{} had no clone_snaps", *pg->get_dpp(), soid);
        }
      }
    }

    // 按实际恢复版本更新日志缺失状态，事务提交仍由调用方负责。
    pg->get_peering_state().recover_got(soid,
      recovery_info.version, is_delete, t);

    // Increment OSD-level repair counter when this OSD recovers an object during repair
    // 只有修复操作才增加本机的修复计数。
    if (is_repair) {
      pg->inc_osd_stat_repaired();
    }

    // 主副本负责刷新在途对象上下文并通知等待读取的请求。
    if (pg->is_primary()) {
      // 删除路径不把对象重新标为存在。
      if (!is_delete) {
        // 从在途恢复项取得本次传输关联的对象上下文。
        auto& obc = pg->get_recovery_backend()->get_recovering(soid).obc; //TODO: move to pg backend?
        // 先更新存在性和对象信息，再判断是否可以放行读请求。
        obc->obs.exists = true;
        obc->obs.oi = recovery_info.oi;
      }
      // 本地缺失已消除且当前参与集合足以读取时才通知。
      if (!pg->is_unreadable_object(soid)) {
        // 这里只唤醒可读等待者，整体恢复另有完成信号。
        pg->get_recovery_backend()->get_recovering(soid).set_readable();
      }
      // 将本地进度变化发布给 OSD。
      pg->publish_stats_to_osd();
    }
  });
}

// 汇总对象级恢复结果，先更新统计再通知等待者并撤销登记。
void PGRecovery::on_global_recover (
  const hobject_t& soid,
  const object_stat_sum_t& stat_diff,
  const bool is_delete)
{
  LOG_PREFIX(PGRecovery::on_global_recover);
  DEBUGDPP("{}", *pg->get_dpp(), soid);

  // Increment num_objects_repaired if this is a repair operation
  // 复制后端给出的增量，避免修改调用方的统计对象。
  object_stat_sum_t adjusted_stat_diff = stat_diff;
  // 修复阶段按对象增加一次修复数，不按副本回复数累加。
  if (pg->get_peering_state().is_repair()) {
    adjusted_stat_diff.num_objects_repaired++;
  }

  // 将调整后的统计和对象完成状态交给对等状态机。
  pg->get_peering_state().object_recovered(soid, adjusted_stat_diff);
  // 先发布更新后的统计，再结束客户端可能等待的恢复。
  pg->publish_stats_to_osd();
  // 必须在删除在途表项前取得并使用其中的等待对象。
  auto& recovery_waiter = pg->get_recovery_backend()->get_recovering(soid);
  // 非删除路径清除恢复读标记，实际读锁由复制后端的 with_obc 管理。
  if (!is_delete)
    recovery_waiter.obc->drop_recovery_read();
  // 兑现等待整体恢复的共享承诺。
  recovery_waiter.set_recovered();
  // 唤醒后撤销在途项，后续请求可为新版本重新登记。
  pg->get_recovery_backend()->remove_recovering(soid);
  // 若还有等待定位该对象的请求，也一并唤醒并移除记录。
  pg->get_recovery_backend()->found_and_remove(soid);
}

// 记录不能提供所需版本的远端来源，拉取等待由后端另行结束。
void PGRecovery::on_failed_recover(
  const set<pg_shard_t>& from,
  const hobject_t& soid,
  const eversion_t& v)
{
  // 逐个核对失败来源，避免影响其余仍可提供对象的副本。
  for (auto pg_shard : from) {
    // 跳过本机，只有远端来源才在这里被重新标记为缺失。
    if (pg_shard != pg->get_pg_whoami()) {
      // 把所需版本写入对端缺失状态，供再次选择来源时参考。
      pg->get_peering_state().force_object_missing(pg_shard, soid, v);
    }
  }
}

// 按单个副本的恢复结果更新进度。
void PGRecovery::on_peer_recover(
  pg_shard_t peer,
  const hobject_t &oid,
  const ObjectRecoveryInfo &recovery_info)
{
  LOG_PREFIX(PGRecovery::on_peer_recover);
  DEBUGDPP("{}, {} on {}", *pg->get_dpp(), oid, recovery_info.version, peer);
  // 使用实际恢复版本更新对端记录，整体统计留给全局完成回调。
  pg->get_peering_state().on_peer_recover(peer, oid, recovery_info.version);

  // Note: num_objects_repaired is incremented in on_global_recover()
  // to avoid counting the same object multiple times (once per peer)
}

// 提交回调只允许仍然有效的恢复推进磁盘完成进度。
void PGRecovery::_committed_pushed_object(epoch_t epoch,
			      eversion_t last_complete)
{
  LOG_PREFIX(PGRecovery::_committed_pushed_object);
  // 异步提交期间发生过对等重置时忽略旧结果。
  if (!pg->has_reset_since(epoch)) {
    // 将该次提交对应的完整版本交给对等状态机记账。
    pg->get_peering_state().recovery_committed_to(last_complete);
  } else {
    DEBUGDPP("pg has changed, not touching last_complete_ondisk", *pg->get_dpp());
  }
}

// 为对端扫描取得名额并发送摘要请求，结果由独立的消息回调接收。
PGRecovery::interruptible_future<>
PGRecovery::do_request_replica_scan(
  pg_shard_t target,
  hobject_t begin,
  hobject_t end)
{
  LOG_PREFIX(PGRecovery::do_request_replica_scan);
  DEBUGDPP("target.osd={}", *pg->get_dpp(), target.osd);
  try {
    // 没有可用名额时挂起，期间可能发生区间中断。
    auto releaser = co_await get_backfill_throttle();
    // 同一目标只保留一份扫描凭据，替换前先释放旧名额。
    replica_scan_throttle_releasers.erase(target);
    // 把凭据移出协程，使发送结束后仍占用名额直到回复或重置。
    replica_scan_throttle_releasers.emplace(target, std::move(releaser));
    // 发起发送后不等待发送结果，不能据此判断对端扫描已完成。
    std::ignore = pg->get_shard_services().send_to_osd(
      target.osd,
      crimson::make_message<MOSDPGScan>(
        // 请求对端列出扫描范围内的对象版本摘要。
        MOSDPGScan::OP_SCAN_GET_DIGEST,
        pg->get_pg_whoami(),
        // 同时携带当前地图纪元和本轮对等重置的纪元。
        pg->get_osdmap_epoch(),
        pg->get_last_peering_reset(),
        // 保留 PG 编号，目标分片号取自被扫描的副本。
        spg_t(pg->get_pgid().pgid, target.shard),
        begin,
        end),
      pg->get_osdmap_epoch());
  // 区间变化或停止导致的中断结束本次扫描申请。
  } catch (const crimson::common::interruption& e) {
    DEBUGDPP("replica scan interrupted: {}", *pg->get_dpp(), e.what());
    co_return;
  // 此协程捕获的其他异常被视为不可恢复的扫描错误。
  } catch (...) {
    ceph_abort_msg(fmt::format(
      "got unexpected exception on backfill's replica scan for {}: {}",
      pg->get_pgid(), std::current_exception()));
  }
}

// 将状态机借用的目标和边界按值交给可挂起的扫描协程。
void PGRecovery::request_replica_scan(
  const pg_shard_t& target,
  const hobject_t& begin,
  const hobject_t& end)
{
  // 同步接口立即返回，摘要到达后再由事件继续回填。
  std::ignore = do_request_replica_scan(target, begin, end);
}

// 在主副本扫描一批对象，并把结果移交给仍存活的回填状态机。
PGRecovery::interruptible_future<>
PGRecovery::do_request_primary_scan(hobject_t begin)
{
  LOG_PREFIX(PGRecovery::do_request_primary_scan);
  DEBUGDPP("begin {}", *pg->get_dpp(), begin);
  using crimson::common::local_conf;
  try {
    // 用局部凭据覆盖扫描和结果投递，离开作用域时归还名额。
    auto releaser = co_await get_backfill_throttle();
    // 从指定对象起点向后端请求本地回填区间。
    auto bi = co_await pg->get_recovery_backend()->scan_for_backfill_primary(
      begin,
      // 扫描上下限以对象数计，同时传入本轮回填目标集合。
      local_conf()->osd_backfill_scan_min,
      local_conf()->osd_backfill_scan_max,
      pg->get_peering_state().get_backfill_targets());
    // 扫描期间可能完成回填并销毁状态机，恢复后先判空。
    if (!backfill_state) {
      // Backfill may finish (and tear down backfill_state) while this
      // coroutine is suspended in scan_for_backfill_primary().
      DEBUGDPP("primary scan result discarded, backfill finished",
               *pg->get_dpp());
      // 放弃迟到的结果，协程退出时仍会释放名额。
      co_return;
    }
    using BackfillState = crimson::osd::BackfillState;
    // 将扫描区间移入事件，让状态机继续比较主副本和目标内容。
    backfill_state->process_event(
      BackfillState::PrimaryScanned{ std::move(bi) }.intrusive_from_this());
    // releaser destroyed here as the coroutine frame unwinds
  // 正常中断时结束本轮，不向状态机伪造扫描完成。
  } catch (const crimson::common::interruption& e) {
    DEBUGDPP("primary scan interrupted: {}", *pg->get_dpp(), e.what());
    co_return;
  // 其他异常直接终止，不能按空扫描区间继续。
  } catch (...) {
    ceph_abort_msg(fmt::format(
      "got unexpected exception on backfill's primary scan for {}: {}",
      pg->get_pgid(), std::current_exception()));
  }
}

// 供回填状态机发起本地扫描而无需同步等待数据。
void PGRecovery::request_primary_scan(
  const hobject_t& begin)
{
  // 协程按值保存起点，后续由扫描事件带回结果。
  std::ignore = do_request_primary_scan(begin);
}

// 为一次扫描或对象传输取得恢复级别的限流凭据。
PGRecovery::interruptible_future<OperationThrottler::ThrottleReleaser>
PGRecovery::get_backfill_throttle()
{
  // The retry reservation belongs to the next backfill operation. Transfer
  // it to a scan rather than waiting for another slot while holding this one.
  // 取走预留的同时清空成员，防止两个操作重复使用同一名额。
  if (auto reserved = std::exchange(budget_retry_releaser, std::nullopt)) {
    // 已有预留时直接移动凭据，不重新排队计费。
    return interruptor::make_ready_future<OperationThrottler::ThrottleReleaser>(
      std::move(*reserved));
  }
  // 没有预留时把分片服务的限流等待接入可中断调用链。
  return interruptor::make_interruptible(
    pg->get_shard_services().get_throttle(
      backfill_throttle_params,
      // 按恢复依赖层级申请容量，调度类别另由参数指定。
      crimson::osd::scheduler::throttle_level_t::recovery));
}

// 在后端对象恢复的整个异步执行期内占用一个名额。
PGRecovery::interruptible_future<>
PGRecovery::recover_object_with_throttle(
  hobject_t soid,
  eversion_t need)
{
  LOG_PREFIX(PGRecovery::recover_object_with_throttle);
  DEBUGDPP("{} {}", *pg->get_dpp(), soid, need);
  // 先取得凭据，挂起等待后端时由协程帧继续持有。
  auto releaser = co_await get_backfill_throttle();
  DEBUGDPP("got throttle: {} {}", *pg->get_dpp(), soid, need);
  // 等后端任务结束再退出作用域，异常展开也会归还名额。
  co_await pg->get_recovery_backend()->recover_object(soid, need);
}

// 把回填状态机选出的对象交给后端异步推送。
void PGRecovery::enqueue_push(
  const hobject_t& obj,
  const eversion_t& v,
  const std::vector<pg_shard_t> &peers)
{
  LOG_PREFIX(PGRecovery::enqueue_push);
  DEBUGDPP("obj={} v={} peers={}", *pg->get_dpp(), obj, v, peers);
  // 查询当前对等状态以登记本轮目标缺失。
  auto &peering_state = pg->get_peering_state();
  // 先登记在途对象，避免与其他恢复路径重复启动。
  auto [recovering, added] = pg->get_recovery_backend()->add_recovering(obj);
  // 已有任务时不再次修改缺失记录或申请限流。
  if (!added)
    return;
  // 在异步传输之前标记哪些目标需要这个版本。
  peering_state.prepare_backfill_for_missing(obj, v, peers);
  // get_backfill_throttle() transfers any retry reservation to this push.
  // Releasing it here would make the same work acquire and pay for QoS twice.
  // 由异步链负责取得名额、执行恢复并投递完成事件。
  std::ignore = recover_object_with_throttle(obj, v).\
  handle_exception_interruptible([] (auto) {
    // 到达该处理器的普通推送异常直接终止，不能报告对象已推送。
    ceph_abort_msg("got exception on backfill's push");
    return seastar::make_ready_future<>();
  }).then_interruptible([this, FNAME, obj] {

    DEBUGDPP("enqueue_push", *pg->get_dpp());
    using BackfillState = crimson::osd::BackfillState;
    // 后端可能同步完成，此时状态机可能仍在处理触发本次推送的事件。
    if (backfill_state->is_triggered()) {
      // 已在事件处理中就先排队，避免递归进入状态机。
      backfill_state->post_event(
       BackfillState::ObjectPushed(std::move(obj)).intrusive_from_this());
    } else {
      // 当前没有事件在处理时直接通知状态机推进对象进度。
      backfill_state->process_event(
       BackfillState::ObjectPushed(std::move(obj)).intrusive_from_this());
    }
  });
}

// 将目标上多余的对象按分片合并到待发送的删除消息。
void PGRecovery::enqueue_drop(
  const pg_shard_t& target,
  const hobject_t& obj,
  const eversion_t& v)
{
  LOG_PREFIX(PGRecovery::update_peers_last_backfill);
  DEBUGDPP("obj={} v={} target={}", *pg->get_dpp(), obj, v, target);
  // release the budget_retry_releaser now that we're dispatching work
  // (same as enqueue_push) -- slot was held to guarantee Enqueuing
  // found budget available, drops don't need their own throttle slot
  // 删除批次不另占传输名额，立即归还重试预留。
  budget_retry_releaser.reset();
  // allocate a pair if target is seen for the first time
  // 以目标分片为键复用本批消息。
  auto& req = backfill_drop_requests[target];
  // 首次为该目标排队时才分配消息并记录当前纪元。
  if (!req) {
    req = crimson::make_message<MOSDPGBackfillRemove>(
      spg_t(pg->get_pgid().pgid, target.shard), pg->get_osdmap_epoch());
  }
  // 每项同时保留对象标识和版本，等批次刷新时一起发送。
  req->ls.emplace_back(obj, v);
}

// 对回填期间被删除的在途对象，向相关副本传播删除并登记回执。
void PGRecovery::send_recovery_deletes(
  const hobject_t& obj,
  const std::vector<pg_shard_t>& peers)
{
  LOG_PREFIX(PGRecovery::send_recovery_deletes);
  DEBUGDPP("obj={}", *pg->get_dpp(), obj);
  // 没有在途恢复项就没有可挂接的推送等待，直接退出。
  if (!pg->get_recovery_backend()->is_recovering(obj)) {
    DEBUGDPP("obj={} is not recovering, exiting early", *pg->get_dpp(), obj); 
    return;
  }
  auto& peering_state = pg->get_peering_state();
  // 用最近一次对等重置纪元限定消息所属的恢复区间。
  epoch_t min_epoch = pg->get_last_peering_reset();
  // 后端可通过同一等待对象汇合各对端的删除回复。
  auto& recovering = pg->get_recovery_backend()->get_recovering(obj);
  // 逐个核对目标，不能假定所有副本缺失同一版本。
  for (const auto& peer : peers) {
    pg_missing_item item;
    // 只给仍缺失该对象的对端发送恢复删除。
    if (peering_state.get_peer_missing(peer).is_missing(obj, &item)) {
      // 发送前建立该分片的回复承诺，避免响应先于登记到达。
      std::ignore = recovering.wait_for_pushes(peer);
      // 组合本 PG 编号和目标分片号用于远端投递。
      spg_t target_pg(pg->get_pgid().pgid, peer.shard);
      auto msg = crimson::make_message<MOSDPGRecoveryDelete>(
        pg->get_pg_whoami(), target_pg, pg->get_osdmap_epoch(), min_epoch);
      // 删除消息使用该目标缺失记录中的所需版本。
      msg->objects.push_back(std::make_pair(obj, item.need));
      // 此处只发起发送，后端通过已登记的等待项跟踪回复。
      std::ignore = pg->get_shard_services().send_to_osd(
        peer.osd, std::move(msg), pg->get_osdmap_epoch());
    }
  }
}

// 刷新各目标累积的批量删除消息。
void PGRecovery::maybe_flush()
{
  // 每个目标只发送一条包含本批对象列表的消息。
  for (auto& [target, req] : backfill_drop_requests) {
    // 移交消息所有权后继续处理其他目标，不在此等待远端执行。
    std::ignore = pg->get_shard_services().send_to_osd(
      target.osd,
      std::move(req),
      pg->get_osdmap_epoch());
  }
  // 清空已移交的批次，下次入队重新构造消息。
  backfill_drop_requests.clear();
}

// 只向落后于新边界的目标发布回填进度。
void PGRecovery::update_peers_last_backfill(
  const hobject_t& new_last_backfill)
{
  LOG_PREFIX(PGRecovery::update_peers_last_backfill);
  DEBUGDPP("new_last_backfill={}", *pg->get_dpp(), new_last_backfill);
  // If new_last_backfill == MAX, then we will send OP_BACKFILL_FINISH to
  // all the backfill targets.  Otherwise, we will move last_backfill up on
  // those targets need it and send OP_BACKFILL_PROGRESS to them.
  // 不同目标原有进度可能不同，必须分别比较。
  for (const auto& bt : pg->get_peering_state().get_backfill_targets()) {
    // 相等或已领先的目标无需重复通知，也不能回退。
    if (const pg_info_t& pinfo = pg->get_peering_state().get_peer_info(bt);
        new_last_backfill > pinfo.last_backfill) {
      // 先推进本地保存的对端进度，后面通过同一引用读取新值。
      pg->get_peering_state().update_peer_last_backfill(bt, new_last_backfill);
      // 按更新后的边界选择消息类型，最大对象标识代表扫描到末尾。
      auto m = crimson::make_message<MOSDPGBackfill>(
        pinfo.last_backfill.is_max() ? MOSDPGBackfill::OP_BACKFILL_FINISH
                                     : MOSDPGBackfill::OP_BACKFILL_PROGRESS,
        // 消息带上当前纪元和对等重置纪元以标明所属区间。
        pg->get_osdmap_epoch(),
        pg->get_last_peering_reset(),
        spg_t(pg->get_pgid().pgid, bt.shard));
      // Use default priority here, must match sub_op priority
      // TODO: if pinfo.last_backfill.is_max(), then
      //       start_recovery_op(hobject_t::get_max());
      // 一起发送边界和对应的目标统计。
      m->last_backfill = pinfo.last_backfill;
      m->stats = pinfo.stats;
      // 完成消息发出后仍需目标回执才能扣减未完成目标数。
      std::ignore = pg->get_shard_services().send_to_osd(
        bt.osd, std::move(m), pg->get_osdmap_epoch());
      DEBUGDPP("peer {} num_objects now {} / {}",
               *pg->get_dpp(),
               bt,
               pinfo.stats.stats.sum.num_objects,
               pg->get_info().stats.stats.sum.num_objects);
    }
  }
}

// 判断回填能否继续入队，优先检查重试已经保留的容量。
bool PGRecovery::budget_available() const
{
  // the slot held by budget_retry_releaser is the budget for the operation
  // being enqueued
  // 已经持有的名额可直接使用，即使服务当前没有空闲容量。
  if (budget_retry_releaser.has_value()) {
    return true;
  }
  auto &ss = pg->get_shard_services();
  // 只查询恢复层级当前是否可用，此查询本身不占用名额。
  return ss.throttle_available(
    crimson::osd::scheduler::throttle_level_t::recovery);
}

// 没有在途工作能唤醒状态机时，主动等一个恢复名额。
PGRecovery::interruptible_future<>
PGRecovery::do_request_budget_retry()
{
  LOG_PREFIX(PGRecovery::do_request_budget_retry);
  DEBUGDPP("budget unavailable with nothing in flight, "
           "waiting for throttle slot", *pg->get_dpp());
  // 等待容量期间保留重试标志，防止重复申请。
  auto releaser = co_await get_backfill_throttle();
  // 等待已结束，接下来由凭据表示实际持有的容量。
  budget_retry_in_flight = false;
  // 等待时若回填已清理，退出即可让局部凭据归还名额。
  if (!backfill_state) {
    DEBUGDPP("backfill_state is null, skipping BudgetAvailable "
             "(pg cleaned or interval changed)", *pg->get_dpp());
    co_return;
  }
  // hold the releaser so the slot stays acquired until Enqueuing
  // 通知状态机之前先保存凭据，使下一次入队能看到已占用的容量。
  budget_retry_releaser.emplace(std::move(releaser));
  // 取得名额可能同步完成，需避免重入当前事件处理。
  if (backfill_state->is_triggered()) {
    // 把容量可用事件排在当前事件之后。
    backfill_state->post_event(
      BackfillState::BudgetAvailable{}.intrusive_from_this());
  } else {
    // 状态机空闲时直接触发重试。
    backfill_state->process_event(
      BackfillState::BudgetAvailable{}.intrusive_from_this());
  }
}

// 多次缺少预算的通知只启动一次等待。
void PGRecovery::request_budget_retry()
{
  LOG_PREFIX(PGRecovery::request_budget_retry);
  // 已有等待时由它负责通知状态机。
  if (budget_retry_in_flight) {
    DEBUGDPP("budget retry already in flight, skipping", *pg->get_dpp());
    return;
  }
  // 先置位再启动协程，防止同步完成后又写回过期标志。
  budget_retry_in_flight = true;
  // 状态机通过容量事件恢复推进，无需在当前回调等待。
  std::ignore = do_request_budget_retry();
}

// 清理回填状态和限流凭据，供结束及区间取消共用。
void PGRecovery::reset_backfill_state()
{
  // 销毁各目标的扫描凭据，迟到的回复不再持有这些名额。
  replica_scan_throttle_releasers.clear();
  // 归还已取得但尚未移交给实际工作的名额。
  budget_retry_releaser.reset();
  // 清除等待标志本身不会取消已经发出的异步调用。
  budget_retry_in_flight = false;
  // 最后销毁状态机，挂起的扫描和预算等待恢复后需检查它是否存在。
  backfill_state.reset();
}

// PG 已干净时结束本轮回填资源的生命周期。
void PGRecovery::on_pg_clean()
{
  // 与取消路径共用名额回收和状态清理。
  reset_backfill_state();
}

// 对等区间变化使旧目标和进度失效。
void PGRecovery::cancel_backfill()
{
  LOG_PREFIX(PGRecovery::cancel_backfill);
  DEBUGDPP("cancelling backfill state on interval change", *pg->get_dpp());
  // 丢弃本轮状态，后续获得预留时再建立新状态机。
  reset_backfill_state();
}

// PGListener wrapper to PG::start_peering_event_operation
// 把恢复结果转换为 PG 可调度的对等事件。
template <typename T>
void PGRecovery::start_peering_event_operation_listener(T &&evt, float delay) {
  // 将事件所有权交给宿主，延迟参数以秒为单位。
  (void) pg->schedule_event_after(PGPeeringEventRef(
    std::make_shared<PGPeeringEvent>(
      // 本地事件的发送纪元和请求纪元都取当前地图版本。
      pg->get_osdmap_epoch(),
      pg->get_osdmap_epoch(),
      std::forward<T>(evt))), delay);
}

// 回填状态机完成后通知对等状态机。
void PGRecovery::backfilled()
{
  LOG_PREFIX(PGRecovery::backfilled);
  DEBUGDPP("", *pg->get_dpp());
  // 投递完成事件，实际状态转换由 PG 事件处理路径执行。
  start_peering_event_operation_listener(PeeringState::Backfilled());
}

// 日志恢复结束但仍需范围同步时申请回填。
void PGRecovery::request_backfill()
{
  LOG_PREFIX(PGRecovery::request_backfill);
  DEBUGDPP("", *pg->get_dpp());
  // 先请求回填，等待资源预留成功的回调再开始扫描。
  start_peering_event_operation_listener(PeeringState::RequestBackfill());
}


// 日志已补齐且无回填需求时通知对等状态机。
void PGRecovery::all_replicas_recovered()
{
  LOG_PREFIX(PGRecovery::all_replicas_recovered);
  DEBUGDPP("posting AllReplicasRecovered event", *pg->get_dpp());
  // 将副本恢复完成事件交给 PG 调度。
  start_peering_event_operation_listener(PeeringState::AllReplicasRecovered());

}

// 回填被暂停时保留当前状态机和进度。
void PGRecovery::backfill_suspended()
{
  LOG_PREFIX(PGRecovery::backfill_suspended);
  DEBUGDPP("", *pg->get_dpp());
  using BackfillState = crimson::osd::BackfillState;
  // 投递暂停事件，后续重新获准时可从保留状态继续。
  backfill_state->process_event(
    BackfillState::SuspendBackfill{}.intrusive_from_this());
}

// 把后端收到的回填事件送入当前状态机。
void PGRecovery::dispatch_backfill_event(
  boost::intrusive_ptr<const boost::statechart::event_base> evt)
{
  LOG_PREFIX(PGRecovery::dispatch_backfill_event);
  DEBUGDPP("", *pg->get_dpp());
  // 调用方必须保证仍有回填状态机接收事件。
  assert(backfill_state);
  // 只有对端扫描返回的事件携带需要归还扫描名额的来源。
  if (auto* scanned =
        dynamic_cast<const BackfillState::ReplicaScanned*>(evt.get())) {
    // 按回复来源释放凭据，使状态机处理结果时能再次申请容量。
    replica_scan_throttle_releasers.erase(scanned->from);
  }
  // 在名额处理完毕后同步交付事件。
  backfill_state->process_event(evt);
  // TODO: Do we need to worry about cases in which the pg has
  //       been through both backfill cancellations and backfill
  //       restarts between the sendings and replies of
  //       ReplicaScan/ObjectPush requests? Seems classic OSDs
  //       doesn't handle these cases.
}

// PG 完成新一轮激活时清理上轮回填上下文。
void PGRecovery::on_activate_complete()
{
  LOG_PREFIX(PGRecovery::on_activate_complete);
  DEBUGDPP("backfill_state={}", *pg->get_dpp(), fmt::ptr(backfill_state.get()));
  // 先归还远端扫描和预算重试留下的名额。
  replica_scan_throttle_releasers.clear();
  budget_retry_releaser.reset();
  // 清除重试标记并销毁旧状态机，等待本轮回填许可。
  budget_retry_in_flight = false;
  backfill_state.reset();
}

// 对等状态机授予回填资源后才触发回填执行。
void PGRecovery::on_backfill_reserved()
{
  LOG_PREFIX(PGRecovery::on_backfill_reserved);
  DEBUGDPP("", *pg->get_dpp());
  // 预留成功回调要求 PG 已经进入回填阶段。
  ceph_assert(pg->get_peering_state().is_backfilling());
  // let's be lazy with creating the backfill stuff
  using BackfillState = crimson::osd::BackfillState;
  // 首次获准时创建状态机，再次获准时复用暂停现场。
  if (!backfill_state) {
    // PIMP and depedency injection for the sake of unittestability.
    // I'm not afraid about the performance here.
    // 由当前调度器接收扫描、推送和删除等动作。
    backfill_state = std::make_unique<BackfillState>(
      *this,
      // 分别提供对等状态和宿主 PG 的访问接口。
      std::make_unique<crimson::osd::PeeringFacade>(pg->get_peering_state()),
      std::make_unique<crimson::osd::PGFacade>(
        *static_cast<crimson::osd::PG*>(pg)));
  }
  // it may be we either start a completely new backfill (first
  // event since last on_activate_complete()) or to resume already
  // (but stopped one).
  // 同一个触发事件既可开始首次回填，也可恢复已暂停的进度。
  backfill_state->process_event(
    BackfillState::Triggered{}.intrusive_from_this());
}

// 为指定对象版本取得本轮恢复使用的临时对象标识。
hobject_t PGRecovery::get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version)
{
  // 后端命名还会纳入区间起点和快照号，以区分不同恢复上下文。
  return pg->get_recovery_backend()->get_temp_recovery_object(
    target,
    version);
}

// 迁移源暂停目前只记录通知，未驱动回填状态机。
void PGRecovery::on_pool_migration_source_suspended()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_source_suspended);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

// 迁移源获准后尚未启动数据迁移。
void PGRecovery::on_pool_migration_source_reserved()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_source_reserved);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

// 迁移目标暂停时尚未按空间不足标志区分处理。
void PGRecovery::on_pool_migration_target_suspended(bool toofull)
{
  LOG_PREFIX(PGRecovery::on_pool_migration_target_suspended);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

// 迁移目标获得预留后的工作仍待实现。
void PGRecovery::on_pool_migration_target_reserved()
{
  LOG_PREFIX(PGRecovery::on_pool_migration_target_reserved);
  DEBUGDPP("", *pg->get_dpp());
  // TODO
}

} // namespace crimson::osd
