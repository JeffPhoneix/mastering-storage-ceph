// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/ceph_assert.h"

#include "crimson/osd/pg.h"
#include "pg_scrubber.h"

namespace crimson::osd::scrub {

// 预约器的包装回调把完成通知投回申请时的 Seastar 分片，再由这里访问 PG。
void ReplicaActive::RtReservationCB::finish(int)
{
  // 共享标志随旧状态失效，回调本身仍持有申请时复制的参数。
  if (!*alive) {
    // The ReplicaActive that submitted this reservation request has been
    // destroyed (e.g. due to an interval change) before the reserver granted
    // the slot.  AsyncReserver::do_queues() inserts the item into in_progress
    // before invoking this callback, so cancel_reservation() here correctly
    // finds and removes it, preventing a leaked entry that would later trigger
    // the ceph_assert(!in_progress.count(item)) in request_reservation().
    //
    // Note: AsyncReserver uses ceph::dummy_mutex in crimson, so this re-entrant
    // call from within do_queues() is safe (no real locking).
    // 名额已被预约器记为占用，按原分片 PG 标识向单例发起取消。
    std::ignore = pg.get_shard_services().scrub_local_cancel_reservation(
      res_data.pgid);
    // 取消已提交，不能再把过期授权交给新状态。
    return;
  }
  // 由所属 PG 注入本地授权事件，核对序号后才向主端发消息。
  pg.scrubber.send_granted_by_reserver(res_data);
}

#define DECLARE_LOCALS                                           \
  auto& machine = context<ScrubMachine>();			 \
  std::ignore = machine;					 \
  PGScrubber* m_scrbr = machine.m_scrbr;		 \
  std::ignore = m_scrbr;                                           \
  auto pg_id = m_scrbr->get_pg_id();					 \
  std::ignore = pg_id;                                      \
  auto &pg = m_scrbr->get_pg();					 \
  std::ignore = pg;


// 主端选好对象区间后，先限制并发写，再确定扫描所需的版本。
WaitUpdate::WaitUpdate(my_context ctx) : ScrubState(ctx)
{
  DECLARE_LOCALS;

  // Check for abort before reserving range
  // 禁扫条件可能在异步选区期间改变，交给控制器判断是否中止并安排重排。
  if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
    // Abort detected, post abort event to transition to AwaitScrub
    // 构造期间先排入中止事件，避免在状态尚未建好时直接迁移。
    post_event(events::abort_t{});
    return;
  }

  auto &cs = context<ChunkState>();
  // 先让块退出路径承担释放责任，实际后台锁可能仍在等待中。
  cs.range_reserved = true;
  // 只有选区完成事件填好两个边界后才能申请。
  assert(cs.range);
  // 可中断的预约操作先取 PG 后台锁再取限流名额，登记区间后归还名额并等待此前放行的写记入日志或退出。
  get_scrub_context().reserve_range(cs.range->start, cs.range->end);
}

// 接收从 projected_log 或 PG 日志查到的区间目标版本。
sc::result WaitUpdate::react(const ScrubContext::reserve_range_complete_t &e)
{
  DECLARE_LOCALS;

  // Check if scrub should abort before transitioning to ScanRange
  // 等待旧写登记撤销期间也可能触发禁扫，先处理整轮中止。
  if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
    // Abort detected, post abort event to transition to AwaitScrub
    // 让外层退出本轮并释放区间，当前完成事件不再向上传递。
    post_event(events::abort_t{});
    return discard_event();
  }

  // 等待期间若已放行冲突写，零版本可能只表示抢占，不能据此直接扫描。
  if (get_scrub_context().get_preemptor().was_preempted()) {
    // A client write to an object in the chunk was let through while the
    // range was being reserved. The version reported is of no use: this
    // attempt at the chunk is abandoned (to be re-tried after the write
    // was logged).
    LOG_PREFIX(WaitUpdate::react(reserve_range_complete_t));
    SUBDEBUGDPP(osd, "PREEMPTED! (while reserving the range)", dpp);
    // 记录本次作废的块，剩余次数在重新选区时扣减。
    context<ChunkState>().on_preempted();
    // 保持扫描起点不变，退出块时解除后台锁再等待重试。
    return transit<PendingTimer>();
  }

  // 保存本次目标，随后发往各副本的请求都携带这一版本。
  context<ChunkState>().version = e.value;

  // Don't scan until every write in the reserved range (including in-flight
  // local transactions found in projected_log) is durable in the object
  // store; otherwise the scan can see a not-yet-committed object as
  // SHARD_MISSING.  If we must wait, PGScrubber::on_log_update() will post
  // await_update_complete_t.
  // 即使更高版本先提交，仍须等已登记且不高于目标的在途写全部提交。
  if (!get_scrub_context().await_update(e.value)) {
    // 控制器已记下等待版本，留在本状态等提交回调发事件。
    return discard_event();
  }
  // 本地持久化条件已满足，可直接分发扫描。
  return transit<ScanRange>();
}

// 本地事务提交回调确认等待条件成立后恢复块处理。
sc::result WaitUpdate::react(const ScrubContext::await_update_complete_t &)
{
  DECLARE_LOCALS;

  // 等待版本期间 PG 的禁扫条件可能改变，恢复后先复查。
  if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
    // 中止整轮时无需再为这个版本发扫描。
    post_event(events::abort_t{});
    return discard_event();
  }

  // 版本达标只能说明旧写完成，等待期间新放行的写仍可使本块失效。
  if (get_scrub_context().get_preemptor().was_preempted()) {
    // preempted while we were waiting for the last update to be applied.
    // No scan was requested yet. Re-try the chunk.
    LOG_PREFIX(WaitUpdate::react(await_update_complete_t));
    SUBDEBUGDPP(osd, "PREEMPTED! (while waiting for updates)", dpp);
    // 此时尚未分发扫描，记一次抢占即可直接重选。
    context<ChunkState>().on_preempted();
    return transit<PendingTimer>();
  }
  // 只有未被抢占的区间才进入多分片扫描。
  return transit<ScanRange>();
}

// 主端为当前实际参与的每个 PG 分片发起一次扫描。
ScanRange::ScanRange(my_context ctx) : ScrubState(ctx)
{
  DECLARE_LOCALS;

  // Check for abort before scanning range
  // 分发前最后检查是否应中止，避免只发出部分扫描。
  if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
    // Abort detected, post abort event to transition to AwaitScrub
    // 由外层统一收尾，此次不会产生待收结果。
    post_event(events::abort_t{});
    return;
  }

  // 后续所有请求共享同一对已选定的边界。
  ceph_assert(context<ChunkState>().range);
  auto &cs = context<ChunkState>();
  const auto &range = cs.range.value();
  // 同步遍历实际成员集合，其中也包含主端自己。
  get_scrub_context(
  ).foreach_id_to_scrub([this, &range, &cs](const auto &id) {
    // 本地操作先让出执行权再启动，远端通过消息接收版本、深度、区间和抢占许可。
    get_scrub_context().scan_range(
      id, cs.version,
      context<Scrubbing>().deep,
      range.start, range.end);
    // 每项请求对应一份待收结果，被抢占的答复也要扣减计数。
    cs.waiting_on++;
  });
}

// 收齐同一块的扫描结果后决定校验、重试或放弃本轮。
sc::result ScanRange::react(const ScrubContext::scan_range_complete_t &event)
{
  DECLARE_LOCALS;
  LOG_PREFIX(ScanRange::react(scan_range_complete_t));
  auto &cs = context<ChunkState>();
  auto &preemptor = get_scrub_context().get_preemptor();

  // 任意一端提前停止都使整组结果失去可比性。
  if (event.value.preempted) {
    // The scan was cut short. Whatever our own state is, the chunk cannot
    // be completed. (if it was the local scan - the flag is already set)
    SUBDEBUGDPP(
      osd, "the scan by {} was preempted, setting flag",
      dpp, event.value.from);
    // 把远端观察到的抢占合入本地标记，供后续写和收尾共同判断。
    preemptor.replica_preempted();
  }

  // 按 PG 分片标识收图，同一来源重复返回会触发断言。
  auto [_, inserted] = maps.insert(event.value.to_pair());
  ceph_assert(inserted);
  // 确认仍有未回请求再扣减，避免无符号计数下溢。
  ceph_assert(cs.waiting_on > 0);
  --cs.waiting_on;

  // 尚有结果在途时不能复用本块的等待计数。
  if (cs.waiting_on > 0) {
    // 此时也可能是主端写请求先设置了抢占标记。
    if (preemptor.was_preempted()) {
      // we were preempted, either directly or by a replica. The maps
      // collected are of no use, but we must wait for the scans still in
      // progress.
      SUBDEBUGDPP(osd, "preempted!!!", dpp);
      // 退出收图状态丢掉已有图，外层块保留剩余数量。
      return transit<DrainReplMaps>();
    }
    // 没有抢占就继续收集其余分片的图。
    return discard_event();
  } else {
    // Check if scrub should abort after completing a chunk
    // 最后一份到达后先判断整轮是否仍可继续。
    if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
      // Abort detected, post abort event to transition to AwaitScrub
      // 已收齐也可以中止，此时不累计本块统计。
      post_event(events::abort_t{});
      return discard_event();
    }

    // Got all the maps. Were we preempted? If not - no write will be
    // allowed to preempt this chunk from now on (a test & set)
    // 在所属执行分片上连续关闭抢占并读旧标记，之后的冲突写须等待区间释放。
    if (preemptor.disable_and_test()) {
      SUBDEBUGDPP(osd, "got all maps. PREEMPTED!", dpp);
      // 所有请求已返回，计入抢占后无需再排空回包。
      cs.on_preempted();
      // GetRange will handle the preemption: the same chunk (but smaller)
      // is re-tried
      // 不推进游标，让下一次选区按剩余预算缩小上限。
      return transit<PendingTimer>();
    }

    ceph_assert(context<ChunkState>().range);
    {
      // 按本轮策略对比同一区间内各分片的对象信息。
      auto results = validate_chunk(
        get_scrub_context().get_dpp(),
        context<Scrubbing>().policy,
        maps);
      // 只把通过抢占检查的块纳入全 PG 汇总。
      context<Scrubbing>().stats.add(results.stats);
      // 交出校验结果并登记待更新摘要，此时更新尚未完成。
      get_scrub_context().emit_chunk_result(
        *(context<ChunkState>().range),
        std::move(results));
    }
    // The chunk's maps were found to be usable. Verify the local SnapMapper
    // against the snapsets in the primary's map. WaitDigestUpdate waits for
    // these checks (and the repairs they may perform), and then for the
    // digest updates recorded by emit_chunk_result(). Those are started
    // only when the checks are done, as they, too, modify the SnapMapper.
    // 以本地分片标识查找主端图，缺图时跳过本地快照核对。
    if (auto it = maps.find(pg.get_pg_whoami()); it != maps.end()) {
      // 先核查快照映射，避免与后续摘要更新同时修改映射。
      m_scrbr->scan_snaps(it->second);
    }
    // 等待映射和摘要操作收尾后才能放行被阻塞的写。
    return transit<WaitDigestUpdate>();
  }
}

// 抢占已确定但扫描尚未全部返回，进入只收尾的状态。
DrainReplMaps::DrainReplMaps(my_context ctx) : ScrubState(ctx)
{
  LOG_PREFIX(DrainReplMaps::DrainReplMaps);
  auto &cs = context<ChunkState>();
  SUBDEBUGDPP(
    osd, "the chunk was preempted. Waiting for {} scan(s) still in progress",
    dpp, cs.waiting_on);
  // 每个被放弃的块在进入时计一次，余下回包不再重复计数。
  cs.on_preempted();
}

// 消耗旧块在途的扫描答复，不再保存或比较图。
sc::result DrainReplMaps::react(const ScrubContext::scan_range_complete_t &event)
{
  DECLARE_LOCALS;
  LOG_PREFIX(DrainReplMaps::react(scan_range_complete_t));
  auto &cs = context<ChunkState>();

  // the map itself is discarded
  // 此处只核对剩余数量，依赖每个在途扫描仅完成一次。
  ceph_assert(cs.waiting_on > 0);
  --cs.waiting_on;

  // 最后一份到来前保持当前块，防止旧结果混入重试。
  if (cs.waiting_on > 0) {
    SUBDEBUGDPP(
      osd, "got a map from {}. Still draining incoming maps: {} to go",
      dpp, event.value.from, cs.waiting_on);
    return discard_event();
  }

  // 排空期间若已要求中止，就放弃整轮而非重试这一块。
  if (!m_scrbr->verify_against_abort(pg.get_osdmap_epoch())) {
    post_event(events::abort_t{});
    return discard_event();
  }

  SUBDEBUGDPP(osd, "got the last map (from {})", dpp, event.value.from);
  // GetRange will handle the preemption that brought us to this state
  // 回包已全部消耗，可以释放旧区间并从同一起点重试。
  return transit<PendingTimer>();
}

// 按快照映射检查、摘要更新的次序完成块内写操作。
WaitDigestUpdate::WaitDigestUpdate(my_context ctx) : ScrubState(ctx)
{
  DECLARE_LOCALS;

  // 共享待完成计数非零时由最后一个检查回调接手续发。
  if (m_scrbr->has_pending_digest_updates()) {
    // SnapMapper checks are in progress. The digest updates are started
    // when the last of them completes.
    return;
  }
  // 返回假表示当前没有尚待完成的摘要操作。
  if (!m_scrbr->start_digest_updates()) {
    // nothing to wait for
    // 无异步回调时自行排入完成事件，复用同一条收尾路径。
    post_event(ScrubContext::digest_updates_complete_t{});
  }
}

// 仅在块内后续更新结束后推进进度或完成整轮。
sc::result WaitDigestUpdate::react(
  const ScrubContext::digest_updates_complete_t &)
{
  DECLARE_LOCALS;

  ceph_assert(context<ChunkState>().range);
  LOG_PREFIX(WaitDigestUpdate::react);
  // 右边界为最大对象哨兵才表示本轮已覆盖到末尾。
  bool is_last = context<ChunkState>().range->end.is_max();
  SUBDEBUGDPP(osd, "digest updates complete, is_last_chunk={}", dpp, is_last);

  // the chunk is done. The preemptions budget is per chunk: reload it.
  // 成功完成一块后恢复原尺寸与抢占次数，重试路径不会经过这里。
  get_scrub_context().get_preemptor().reset();

  // 最后一块不再安排下一次选区。
  if (is_last) {
    SUBDEBUGDPP(osd, "last chunk, completing scrub", dpp);
    auto& scrubbing = context<Scrubbing>();
    // 把深度和累计统计交给 PG 控制器处理整轮结果。
    get_scrub_context().emit_scrub_result(
      scrubbing.deep,
      scrubbing.stats);
    // 指标可用时统计从进入会话起算的耗时，包含副本预约。
    if (auto* metrics = scrubbing.get_metrics()) {
      auto duration = ScrubClock::now() - scrubbing.scrub_start_time;
      // 以整毫秒累加，舍去不足一毫秒的部分。
      auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        duration).count();
      // 这里统计走完流程的次数，发现对象不一致也可能走到这里。
      metrics->inc_successful(elapsed_ms);
    }
    // 重新进入主端活动态，退出旧会话并重新登记调度。
    return transit<PrimaryActive>();
  }

  // 保存右开边界，作为下一块包含的起点。
  auto range_end = context<ChunkState>().range->end;
  SUBDEBUGDPP(osd, "chunk complete at range end {}, advancing to next chunk", dpp, range_end);
  // 先推进统计分界，再退出当前块释放被阻塞的写。
  context<Scrubbing>().advance_current(range_end);
  // 下一个块仍属于本轮，无需重新预约副本。
  return transit<PendingTimer>();
}

// 创建跨块共享的校验策略并开始本轮计时。
Scrubbing::Scrubbing(my_context ctx)
  : ScrubState(ctx),
    m_scrub_context(get_scrub_context()),
    policy(m_scrub_context.get_policy())
{
  DECLARE_LOCALS;

  // Record scrub start time for elapsed time calculation (using ScrubClock like classic)
  // 时间起点早于首个副本预约，区别于单次预约耗时。
  scrub_start_time = ScrubClock::now();

  // Increment started counter (metrics already registered in PGScrubber constructor)
  // 启动计数包含随后可能被拒绝的会话。
  if (m_scrbr->m_last_scrub_metrics) {
    m_scrbr->m_last_scrub_metrics->inc_started();
  }
}

// 各块和预约阶段共用所属 PG 的指标对象。
ScrubMetrics* Scrubbing::get_metrics()
{
  DECLARE_LOCALS;
  return m_scrbr->get_scrub_metrics();
}

// 进入预约阶段便由会话持有预约器，授权在离开此阶段后仍需保留。
ReservingReplicas::ReservingReplicas(my_context ctx) : ScrubState(ctx)
{
  LOG_PREFIX(ReservingReplicas::ReservingReplicas);
  SUBDEBUGDPP(osd, "entering ReservingReplicas state", dpp);
  DECLARE_LOCALS;
  auto &scrubbing = context<Scrubbing>();

  // 借用主端状态的序号，构造时按紧急程度决定是否发首个请求。
  scrubbing.m_reservations.emplace(
      *m_scrbr, context<PrimaryActive>().last_request_sent_nonce, *scrubbing.get_metrics());

  // 未发请求既可能没有副本，也可能是本次策略允许跳过预约。
  if (!scrubbing.m_reservations->get_last_sent()) {
    // no replicas to reserve
    SUBDEBUGDPP(osd, "no replicas to reserve, transitioning immediately", dpp);
    // can't transit directly from here
    // 等状态构造结束再走无需等待回包的分支。
    post_event(events::remotes_reserved_t{});
  }
}

// 处理主端收到的单个授权，只有最后一份有效授权会推进状态。
sc::result ReservingReplicas::react(const events::replica_grant_t &event)
{
  LOG_PREFIX(ReservingReplicas::react(replica_grant_t));
  SUBDEBUGDPP(osd, "received grant from {}", dpp, event.m_from);
  DECLARE_LOCALS;
  // 事件借用原消息，本次同步校验其请求序号和来源。
  auto &m = *const_cast<MOSDScrubReserve*>(static_cast<const MOSDScrubReserve*>(&event.m));

  auto &scrubbing = context<Scrubbing>();
  // 预约对象由外层会话保存，当前反应必须仍能访问它。
  ceph_assert(scrubbing.m_reservations);
  // 有效授权会续发下一份申请，返回真才表示所有申请完成。
  if (scrubbing.m_reservations->handle_reserve_grant(m, event.m_from)) {
    // we are done with the reservation process
    // Note: elapsed time tracking is handled by ReplicaReservations::log_success_and_duration()
    // 若有指标则记录通过预约阶段的会话。
    if (auto* metrics = scrubbing.get_metrics()) {
      // Count the number of secondaries (replicas) we reserved
      // This is the size of the acting set minus the primary
      // 从实际成员数扣除主端，得到参与扫描的副本数。
      auto num_secondaries = get_scrub_context().get_ids_to_scrub().size() - 1;
      metrics->set_rsv_secondaries_num(num_secondaries);
      // Now that reservations are complete, scrubbing is "active"
      // 此刻尚未选区，计数只表示可以进入块调度。
      metrics->inc_active_started();
    }
    LOG_PREFIX(ReservingReplicas::react);
    SUBDEBUGDPP(osd, "reservations complete, transitioning to PendingTimer", dpp);
    // Transition to PendingTimer which will sleep before first chunk
    // 首块与后续块共用等待调度事件的入口。
    return transit<PendingTimer>();
  }
  // 过期授权或仍有下一份申请时留在预约阶段。
  return discard_event();

}

// 主端收到拒绝后区分迟到回包与必须结束的预约。
sc::result ReservingReplicas::react(const events::replica_reject_t &event)
{
  LOG_PREFIX(ReservingReplicas::react(replica_reject_t));
  SUBWARNDPP(osd, "received rejection from {}", dpp, event.m_from);
  DECLARE_LOCALS;

  auto& scrubbing = context<Scrubbing>();
  // 仅在本轮预约对象仍存在时处理拒绝消息。
  ceph_assert(scrubbing.m_reservations);
  auto &m = *const_cast<MOSDScrubReserve*>(static_cast<const MOSDScrubReserve*>(&event.m));

    // Verify that the message is from the replica we were expecting a reply from,
  // and that the message is not stale. If all is well - this is a real rejection:
  // - log required details;
  // - manipulate the 'next to reserve' iterator to exclude
  //   the rejecting replica from the set of replicas requiring release
  // 非零序号失配才忽略，来源异常但序号可接受时仍会报告失败。
  if (!scrubbing.m_reservations->handle_reserve_rejection(m, event.m_from)) {
    // stale or unexpected
    return discard_event();
  }

  // The rejection was carrying the correct reservation_nonce. It was
  // logged by handle_reserve_rejection().
  // Set 'reservation failure' as the scrub termination cause (affecting
  // the rescheduling of this PG)
  // 有活动目标时请求延期重排并清空该目标，另一层级若更紧急则保留原排期。
  m_scrbr->flag_reservations_failure();

  // 预约对象已计过拒绝，指标可用时此处还会再次递增。
  if (auto* metrics = scrubbing.get_metrics()) {
    metrics->inc_rsv_rejected();
  }

  // 退出会话释放此前申请的名额，保持主端角色等待下一轮。
  return transit<AwaitScrub>();
}

// 未发远端申请时由本地事件完成预约阶段。
sc::result ReservingReplicas::react(const events::remotes_reserved_t &)
{
  DECLARE_LOCALS;
  LOG_PREFIX(ReservingReplicas::react(remotes_reserved_t));
  SUBDEBUGDPP(osd, "no replicas to reserve, transitioning to PendingTimer", dpp);

  // Increment active_started counter since we're about to start scrubbing
  auto &scrubbing = context<Scrubbing>();
  // 跳过预约和没有副本的会话也计入进入扫描阶段的次数。
  if (auto* metrics = scrubbing.get_metrics()) {
    metrics->inc_active_started();
  }

  // Transition to PendingTimer which will sleep before first chunk
  // 不等待网络授权，直接安排首块。
  return transit<PendingTimer>();
}

// -------- for replicas -----------------------------------------------------

// ----------------------- ReplicaActive --------------------------------

// 副本角色存续期间保留 PG 引用与本地分片标识，供跨块预约和退出清理使用。
ReplicaActive::ReplicaActive(my_context ctx)
  : ScrubState(ctx)
  , m_pg(context<ScrubMachine>().m_scrbr->get_pg())
  , m_pg_id(context<ScrubMachine>().m_scrbr->get_pg_id())
{}

// 离开副本角色时使旧回调失效并申请撤销名额。
ReplicaActive::~ReplicaActive()
{
  // Mark this object as destroyed so any in-flight cancel-and-rerequest
  // future chain (which captures m_alive) will not access *this after it
  // has been freed.
  // 先置失效标志，后续回调只能使用自身保存的数据。
  *m_alive = false;
  // 丢弃取消结束后原本要补发的申请。
  discard_pending_rerequest();
  // 析构不等待单例取消完成，空闲时也无需提示。
  std::ignore = clear_remote_reservation(false);
}
// 副本接收主端预约，已有申请时先串行撤销再替换。
sc::result ReplicaActive::react(const events::replica_reserve_request_t &event)
{
  LOG_PREFIX(ReplicaActive::react(replica_reserve_request_t));
  SUBDEBUGDPP(osd, "received reservation request from {}", dpp, event.m_from);
  DECLARE_LOCALS;
  // 从借用的消息复制来源、地图版本、请求序号和排队许可，避免异步延续引用消息。
  const auto &m = static_cast<const MOSDScrubReserve&>(event.m);
  const auto from = event.m_from;
  const auto map_epoch = m.map_epoch;
  const auto reservation_nonce = m.reservation_nonce;
  const auto wait_for_resources = m.wait_for_resources;

  // 排队中与已授权都占用同一注册键，不能直接重复申请。
  if (m_reservation_status != reservation_status_t::unreserved) {
    // We must wait until cancellation removes the PG from AsyncReserver
    // before submitting the replacement request.
    SUBDEBUGDPP(
      osd,
      "unexpected request. discarding existing reservation "
      "(was granted?:{}). incoming request: {}",
      dpp,
      reservation_granted,
      m);

    // Always update with the latest request parameters so the in-flight
    // chain uses the most recent values.
    // 取消期间若再收到请求，就用最新参数覆盖待补发内容。
    m_pending_rerequest_params = PendingRerequestParams{
      from, map_epoch, reservation_nonce, wait_for_resources};

    // 只有第一份替换请求负责启动取消链。
    if (!m_pending_rerequest) {
      // No cancel-and-rerequest chain is in flight yet; start one.
      // If additional requests arrive before this chain completes they
      // will only update m_pending_rerequest_params (above) and skip
      // this branch, preventing a double-registration in AsyncReserver.
      // 先标记已有延续，防止让出执行权后重复启动。
      m_pending_rerequest = true;
      // 等单例删除旧键再尝试注册，不能只等取消请求发出。
      std::ignore = clear_remote_reservation(true).then(
        [this, alive = m_alive] {
          // ReplicaActive may have been destroyed (e.g. via reset_t) while
          // this future was in flight.  Skip accessing *this if so.
          // 若角色已退出，不再通过捕获的指针访问旧状态。
          if (!*alive) {
            return;
          }
          // 确认仍由本链负责补发，然后允许下一次替换。
          ceph_assert(m_pending_rerequest);
          m_pending_rerequest = false;
          // Use the latest stored parameters (may have been updated by
          // subsequent requests that arrived while we were cancelling).
          // react(replica_release_t) resets m_pending_rerequest_params
          // before calling clear_remote_reservation(), so p may be empty
          // if the reservation was released during the async cancel.
          // 取走当前参数并清空可选值，释放消息可能已将其撤销。
          auto p = std::move(m_pending_rerequest_params);
          m_pending_rerequest_params.reset();
          // Guard: if m_reservation_status is already requested_or_granted
          // a fresh request arrived and registered the pg_id while we were
          // in the async cancel; do not register a second time.
          // 同时要求仍有待发申请且名额空闲，避免覆盖取消期间已登记的新请求。
          if (p && m_reservation_status == reservation_status_t::unreserved) {
            // 用最新请求自己的版本和排队策略重新申请。
            handle_reservation_request(
              p->from, p->map_epoch, p->reservation_nonce,
              p->wait_for_resources);
          }
        });
    }
  } else {
    // 空闲时无需先往返单例取消旧键。
    handle_reservation_request(
      from, map_epoch, reservation_nonce, wait_for_resources);
  }
  // 当前事件已消费，授权结果通过后续回调处理。
  return discard_event();
}

// 按双方排队许可选择等待名额或立即获取判定。
void ReplicaActive::handle_reservation_request(
  pg_shard_t from,
  epoch_t map_epoch,
  MOSDScrubReserve::reservation_nonce_t reservation_nonce,
  bool wait_for_resources)
{
  LOG_PREFIX(ReplicaActive::handle_reservation_request);
  DECLARE_LOCALS;

  // 读取当前执行分片的配置，禁用排队时只能尝试一次。
  const auto async_disabled = crimson::common::local_conf().get_val<bool>(
    "osd_scrub_disable_reservation_queuing");
  // 主端允许等待且本端未禁用时才提交排队申请。
  const bool async_request = !async_disabled && wait_for_resources;

  SUBDEBUGDPP(
    osd,
    "handling reservation request. async_request: {}, async_disabled: {}, "
    "m.wait_for_resources: {}",
    dpp, async_request, async_disabled, wait_for_resources);

  // 在跨分片调用前先标记退出时需要撤销，尚未表明获得授权。
  m_reservation_status = reservation_status_t::requested_or_granted;
  // 排队路径由预约器选中后另行触发完成回调。
  if (async_request) {
    // 复制回复所需信息，保留请求时的地图版本。
    AsyncScrubResData request_details(
      pg_id, from, map_epoch, reservation_nonce);

    SUBDEBUGDPP(
      osd,
      "queuing async reservation request with details: {}",
      dpp, request_details);

    // 保存待授权序号，迟到的旧回调不能确认新申请。
    pending_reservation_nonce = reservation_nonce;
    // 回调携带独立存活标志，单例侧包装后投回申请所在的执行分片。
    auto *reservation_cb = new RtReservationCB(pg, request_details, m_alive);

    // 以优先级零提交且不提供抢占回调，提交完成不代表名额已授予。
    std::ignore = pg.get_shard_services().scrub_local_request_reservation(
      pg_id,
      reservation_cb,
      /*prio=*/0,
      nullptr);

    // 这里不发主端答复，等待本地授权事件。
    return;
  }

  // 先保存应答双方的 PG 分片身份，跨单例调用结束后用于构造消息。
  auto pg_whoami = pg.get_pg_whoami();
  auto primary_shard = pg.get_primary().shard;
  // 不排队也需异步访问单例，布尔结果由返回后的延续消费。
  std::ignore = pg.get_shard_services().scrub_local_request_reservation_or_fail(
    pg_id
  ).then([this, alive = m_alive, &pg, pg_id, pg_whoami, primary_shard, from,
          map_epoch, reservation_nonce](bool granted) {
    LOG_PREFIX(ReplicaActive::handle_reservation_request);
    // Guard: ReplicaActive may have been destroyed (e.g. via reset_t) while
    // the singleton-crossing future was in flight.
    // 等待期间若旧角色已销毁，跳过状态写入和网络回复。
    if (!*alive) {
      return;
    }
    // 记录单例实际判定，供后续释放或替换使用。
    reservation_granted = granted;

    MessageURef reply;
    // 成功保留注册状态，直到主端释放或角色退出。
    if (granted) {
      SUBDEBUGDPP(
        osd,
        "immediately granting reservation request from {}",
        dpp,
        from);
      // 向主端所在的 PG 分片回送原序号，标明授予方身份。
      reply = make_message<MOSDScrubReserve>(
        spg_t(pg_id.pgid, primary_shard),
        map_epoch,
        MOSDScrubReserve::GRANT,
        pg_whoami,
        reservation_nonce);
    } else {
      SUBDEBUGDPP(
        osd,
        "immediately rejecting reservation request from {}",
        dpp,
        from);
      // 申请失败没有待释放名额，下一份请求可以直接登记。
      m_reservation_status = reservation_status_t::unreserved;
      // 拒绝同样回显请求序号，供主端过滤旧答复。
      reply = make_message<MOSDScrubReserve>(
        spg_t(pg_id.pgid, primary_shard),
        map_epoch,
        MOSDScrubReserve::REJECT,
        pg_whoami,
        reservation_nonce);
    }

    // 将消息所有权交给发送路径，此处不等待对方接收。
    std::ignore = pg.get_shard_services().send_to_osd(from.osd, std::move(reply), map_epoch);
    return;
  });
}

// 排队名额获批后在副本状态机内匹配原申请。
sc::result ReplicaActive::react(const events::reserver_granted_t &event)
{
  LOG_PREFIX(ReplicaActive::react(reserver_granted_t));
  const auto &reservation = event.value;
  SUBDEBUGDPP(osd, "reservation granted: {}", dpp, reservation);

  DECLARE_LOCALS;  // 'scrbr' & 'pg_id' aliases

  // 只接受与当前待授权序号相等的回调，失配不发送授权。
  if (reservation.nonce != pending_reservation_nonce) {
    SUBDEBUGDPP(
      osd,
      "reservation_nonce mismatch: {} != {}",
      dpp,
      reservation.nonce,
      pending_reservation_nonce);
    return discard_event();
  }

  // 从等待切换为已授予，清零待匹配序号但保留释放义务。
  reservation_granted = true;
  pending_reservation_nonce = 0;

  // notify the primary
  // 按当前主分片构造回复，沿用申请时的地图版本和序号。
  auto grant_msg = make_message<MOSDScrubReserve>(
      spg_t(pg_id.pgid, pg.get_primary().shard), reservation.request_epoch,
            MOSDScrubReserve::GRANT, pg.get_pg_whoami(), reservation.nonce);
  // 向请求来源提交发送，副本继续保留本地名额。
  std::ignore = pg.get_shard_services().send_to_osd(reservation.from.osd, std::move(grant_msg), reservation.request_epoch);
  return discard_event();
}

// 返回可供替换请求等待的取消结果，参数仅控制空闲时的提示。
seastar::future<> ReplicaActive::clear_remote_reservation(bool warn_if_no_reservation)
{
  LOG_PREFIX(ReplicaActive::clear_remote_reservation);
  SUBDEBUGDPP(
    osd,
    "pending_reservation_nonce {}, reservation_granted {}",
    dpp,
    pending_reservation_nonce,
    reservation_granted);

  // 排队项和已授予项都按同一个本地 PG 键撤销。
  if (m_reservation_status != reservation_status_t::unreserved) {
    // 单例完成删除后再把本状态改为空闲。
    return m_pg.get_shard_services().scrub_local_cancel_reservation(
      m_pg_id
    ).then([this, alive = m_alive] {
      // Guard against the case where ReplicaActive was destroyed (e.g. via
      // reset_t / destructor) while this cancel future was in flight.
      // 析构发起的取消也会到达此处，失效后不能回写成员。
      if (!*alive) {
        return;
      }
      // 清除已授予标记及等待序号，避免旧回调继续应答。
      reservation_granted = false;
      pending_reservation_nonce = 0;
      // 此延续预期登记仍存在，重复转为空闲会触发断言。
      ceph_assert(m_reservation_status != reservation_status_t::unreserved);
      // 后续补发链此时才能用同一键重新注册。
      m_reservation_status = reservation_status_t::unreserved;
    });
  }
  // 空闲分支仅按调用者要求记录提示。
  if (warn_if_no_reservation) {
    SUBDEBUGDPP(osd, "not reserved!", dpp);
  }
  // 没有要取消的项，调用者可立即继续。
  return seastar::now();
}

// 主端释放请求同时撤销已登记项与尚未补发的申请。
sc::result ReplicaActive::react(const events::replica_release_t &event)
{
  LOG_PREFIX(ReplicaActive::react(replica_release_t));
  SUBDEBUGDPP(osd, "received release from {}", dpp, event.m_from);
  // Discard any pending re-request parameters so that an in-flight
  // cancel-and-rerequest chain (from react(replica_reserve_request_t))
  // does not issue a spurious request_reservation after the release.
  // 清空参数即可阻止补发，仍由原延续复位在途标志。
  discard_pending_rerequest();
  // 提交取消后消费当前事件，名额状态由完成延续更新。
  std::ignore = clear_remote_reservation(true);
  return discard_event();
}

// 空闲副本收到扫描请求时先处理异常悬挂的预约。
sc::result ReplicaIdle::react(const events::replica_scan_t &event)
{
    LOG_PREFIX(ScrubState::ReplicaIdle::react(events::replica_scan_t));
    SUBDEBUGDPP(osd, "event.value: {}", get_scrub_context().get_dpp(), event.value);
    DECLARE_LOCALS;

  // if we are waiting for a reservation grant from the reserver (an
  // illegal scenario!), that reservation must be cleared.
  // 非零待授权序号说明主端开始扫描时本地仍在等名额。
  if (context<ReplicaActive>().pending_reservation_nonce) {
    SUBDEBUGDPP(osd, "osd.{} pg[{}]: new chunk request while still waiting for reservation",
      dpp, pg.get_pg_whoami(), pg.get_pgid());

    // Also discard any queued re-request so the in-flight chain does not
    // issue a spurious request_reservation once it fires.
    // 先撤掉可能在取消后重新注册的参数。
    context<ReplicaActive>().discard_pending_rerequest();
    // 异步清理异常预约，此处不等待取消完成才转入扫描。
    std::ignore = context<ReplicaActive>().clear_remote_reservation(true);
  }
  // 把原请求排给即将建立的块状态，保留全部扫描参数。
  post_event(event);
  // 新块默认先等待本地写追上目标版本。
  return transit<ReplicaChunkState>();
}

// 在副本登记扫描区间并决定是否等待事务提交。
sc::result ReplicaChunkState::react(const events::replica_scan_t &event) {
    LOG_PREFIX(ScrubState::ReplicaChunkState::react(events::replica_scan_t));
    SUBDEBUGDPP(osd, "event.value: {}", get_scrub_context().get_dpp(), event.value);
    DECLARE_LOCALS;
    // 保存请求副本，供后续进入扫描状态时读取。
    to_scan = event.value;
    // Must be noted before we (possibly) start waiting for updates: a
    // replicated write to the range that arrives while we are waiting
    // preempts the scan just as one arriving later would.
    // 先安装区间、版本和主端给定的抢占许可，让等待期间的复制写也可使扫描失效。
    m_scrbr->on_replica_scan_request(
      to_scan.start, to_scan.end, to_scan.version, to_scan.allow_preemption);
    // 未达到持久化条件时由日志更新回调发送完成事件。
    if (get_scrub_context().await_update(event.value.version)) {
      // 已满足条件时也经事件触发，与异步唤醒共用同一迁移。
      post_event(ScrubContext::await_update_complete_t{});
    }
    return discard_event();
}

// 副本块退出时撤销复制写路径使用的扫描登记。
void ReplicaChunkState::exit()
{
  DECLARE_LOCALS;
  // 清除本块范围，后续复制写不再按旧边界判定抢占。
  m_scrbr->on_replica_scan_done();
}
// 扫描期间收到释放时退出整块并重新进入副本活动态。
sc::result ReplicaChunkState::react(const events::replica_release_t& event)
{
  LOG_PREFIX(ScrubState::ReplicaChunkState::react(events::replica_release_t));
  SUBDEBUGDPP(osd, "received release from {}", get_scrub_context().get_dpp(), event.m_from);
  // 旧副本状态析构负责取消名额，新状态从空闲开始。
  return transit<ReplicaActive>();
}

// 副本达到目标版本后启动可中断的本地扫描。
ReplicaScanChunk::ReplicaScanChunk(my_context ctx) : ScrubState(ctx)
{
  // 从外层读取此前保存的主端请求，等待过程无需持有网络消息。
  auto &to_scan = context<ReplicaChunkState>().to_scan;
  // 使用副本模式生成结果，本地完成事件与向主端发送结果分开。
  get_scrub_context().generate_and_submit_chunk_result(
    to_scan.start,
    to_scan.end,
    to_scan.deep);
}
// ----------------------- PendingTimer -----------------------------------

// 为首块、正常后继块和被抢占的重试统一安排等待。
PendingTimer::PendingTimer(my_context ctx) : ScrubState(ctx) {
  DECLARE_LOCALS;
  LOG_PREFIX(PendingTimer::PendingTimer);
  SUBDEBUGDPP(osd, "entering PendingTimer state", dpp);

  // Start the sleep operation which will post internal_sched_scrub_t when done
  // 启动可中断的休眠操作，收到内部调度事件后才开始选区。
  m_scrbr->start_chunk_sleep();
}

std::optional<pg_scrubbing_status_t> ScrubMachine::get_reservation_status() const
{
  const auto resv_state = state_cast<const ReservingReplicas*>();
  if (!resv_state) {
    return std::nullopt;
  }
  const auto scrubbing = state_cast<const Scrubbing*>();
  if (!scrubbing || !scrubbing->m_reservations) {
    return std::nullopt;
  }
  const auto req = scrubbing->m_reservations->get_last_sent();
  pg_scrubbing_status_t s;
  s.m_osd_to_respond = req ? req->osd : 0;
  s.m_ordinal_of_requested_replica = scrubbing->m_reservations->active_requests_cnt();
  s.m_num_to_reserve = m_scrbr->get_pg().get_peering_state().get_actingset().size() - 1;
  s.m_duration_seconds = std::chrono::ceil<std::chrono::seconds>(m_scrbr->get_time_scrubbing()).count();
  return s;
}

};
