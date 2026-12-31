// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>

#include "crimson/common/log.h"
#include "crimson/common/coroutine.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd_connection_priv.h"
#include "messages/MOSDRepScrubMap.h"
#include "scrub_events.h"
#include "crimson/os/futurized_store.h"
#include "osd/osd_types.h"
#include "osd/SnapMapper.h"
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>

SET_SUBSYS(osd);

namespace crimson::osd {

// 与对等协商共用目标 PG 的独占阶段，按该 PG 排序。
template <class T>
PGPeeringPipeline &RemoteScrubEventBaseT<T>::get_peering_pipeline(PG &pg)
{
  return pg.peering_request_pg_pipeline;
}

// 外部命令在连接所属核上使用对等协商队列。
template <class T>
ConnectionPipeline &RemoteScrubEventBaseT<T>::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).peering_request_conn_pipeline;
}

// 按参数取得目标核的对等协商管线，非创建操作另由 PG 排序器交接。
template <class T>
PerShardPipeline &RemoteScrubEventBaseT<T>::get_pershard_pipeline(
  ShardServices &shard_services)
{
  return shard_services.get_peering_request_pipeline();
}

// 命令和协议消息汇合到这里，按事件携带的版本检查区间。
template <class T>
seastar::future<> RemoteScrubEventBaseT<T>::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  LOG_PREFIX(RemoteEventBaseT::with_pg);
  // 各续体持有 PG 引用，中断时跳过后续事件投递。
  return interruptor::with_interruption([FNAME, this, pg] {
    DEBUGDPP("{} pg present", *pg, *that());
    // 先在本 PG 的映射等待阶段排队。
    return this->template enter_stage<interruptor>(
      get_peering_pipeline(*pg).await_map
    ).then_interruptible([this, pg] {
      // 把真正等待映射推进的时间登记到 PG 映射门。
      return this->template with_blocking_event<
	PG_OSDMapGate::OSDMapBlocker::BlockingEvent
	>([this, pg](auto &&trigger) {
	  // 命令等请求版本，副本消息等其最低版本。
	  return pg->osdmap_gate.wait_for_map(
	    std::move(trigger), get_epoch());
	});
    }).then_interruptible([this, pg](auto) {
      // 映射满足后再排入独占处理阶段，避免等待期间占住处理位置。
      return this->template enter_stage<interruptor>(
	get_peering_pipeline(*pg).process);
    }).then_interruptible([this, pg] {
      // 由派生类型决定是排队请求还是消费协议消息。
      return handle_event(*pg);
    });
  // 区间变化或停机时结束这次投递，不向新区间重放。
  }, [FNAME, pg, this](std::exception_ptr ep) {
    DEBUGDPP("{} interrupted with {}", *pg, *that(), ep);
  }, pg, epoch);
}

// 操作员请求先交调度器选择启动时机。
ScrubRequested::ifut<> ScrubRequested::handle_event(PG &pg)
{
  // Operator-requested scrubs (via MOSDScrub2 message) should be enqueued
  // for the scheduler to pick up, not started immediately.
  // The scheduler will call start_scrub() which sets m_active_target before
  // calling handle_scrub_requested().
  // 一起传递深度和修复选项，返回就绪只代表入队调用结束。
  pg.scrubber.enqueue_scrub_requested(deep, repair);
  return seastar::now();
}

// 将收到的巡检协议消息交给当前 PG 的巡检器。
ScrubMessage::ifut<> ScrubMessage::handle_event(PG &pg)
{
  // 同步分派消息，后续扫描和回包可由独立任务完成。
  pg.scrubber.handle_scrub_message(*m);
  return seastar::now();
}

template class RemoteScrubEventBaseT<ScrubRequested>;
template class RemoteScrubEventBaseT<ScrubMessage>;

// 持有 PG 引用并记下是否由公共入口负责限流。
template <typename T>
ScrubAsyncOpT<T>::ScrubAsyncOpT(Ref<PG> pg, bool scheduled)
  : pg(pg), scheduled(scheduled) {}

// 向 PG 所属核的调度器申请指定依赖层级的巡检额度。
static auto get_scrub_throttle(PG& pg, scheduler::throttle_level_t level)
{
  // 按平均对象字节数估算代价，缺少对象统计时至少计一。
  const auto cost = static_cast<int>(
    std::max<int64_t>(1, pg.get_average_object_size()));
  // 把额度等待接入当前 PG 的中断条件。
  return InterruptibleOperation::interruptor::make_interruptible(
    pg.get_shard_services().get_throttle(
      // 采用 PG 的巡检优先级和统一归属零，按后台尽力服务调度。
      scheduler::params_t{cost, pg.get_scrub_priority(), 0,
                          SchedulerClass::background_best_effort},
      level));
}

// 按具体任务是否还要等待下层复制操作来分配额度。
template <typename T>
typename ScrubAsyncOpT<T>::template ifut<> ScrubAsyncOpT<T>::start()
{
  LOG_PREFIX(ScrubAsyncOpT::start);
  DEBUGDPP("{} starting", *pg, *this);
  // 休眠不取额度，范围预留要等后台锁到手后自行申请。
  if (!scheduled) {
    return run(*pg);
  }

  // Digest updates submit a replicated transaction and wait for its leaf ops.
  // 摘要写回会等待叶级复制写，其他受调度的巡检工作使用叶级。
  constexpr auto level = std::is_same_v<T, ScrubDigestUpdate>
    ? scheduler::throttle_level_t::recovery : scheduler::throttle_level_t::leaf;
  // 拿到额度才运行任务，避免排队时提前发起存储请求。
  return get_scrub_throttle(*pg, level).then_interruptible([this](auto releaser) {
    // 把释放凭据移入收尾回调，成功或失败都等任务结束再归还。
    return run(*pg).finally([releaser = std::move(releaser)] {});
  });
}

// 确定下一块的半开区间并把边界交给巡检状态机。
ScrubFindRange::ifut<> ScrubFindRange::run(PG &pg)
{
  LOG_PREFIX(ScrubFindRange::run);
  using crimson::common::local_conf;

  // As in the classic OSD: the chunk size limits depend on the scrub level
  // (osd_scrub_chunk_{min,max} for deep scrubs, osd_shallow_scrub_chunk_*
  // for shallow ones). The maximum is halved each time the chunk is
  // preempted, down to the minimum.
  // 按当前巡检深度选取不同的对象数上下限。
  const bool is_deep = pg.scrubber.m_is_deep;
  const auto min_from_conf = local_conf().get_val<int64_t>(
    is_deep ? "osd_scrub_chunk_min" : "osd_shallow_scrub_chunk_min");
  const auto max_from_conf = local_conf().get_val<int64_t>(
    is_deep ? "osd_scrub_chunk_max" : "osd_shallow_scrub_chunk_max");
  // 抢占记录提供缩小本次枚举上限的除数。
  const auto divisor = static_cast<int64_t>(
    pg.scrubber.m_preemption_data.chunk_divisor());
  // 下限至少为三个对象，缩小后的上限也不能低于它。
  const auto min_chunk_sz = std::max<int64_t>(3, min_from_conf);
  const auto max_chunk_sz = std::max(min_chunk_sz, max_from_conf / divisor);
  DEBUGDPP("select_range: Min: {} Max: {} Div: {}",
	   pg, min_chunk_sz, max_chunk_sz, divisor);

  // 只取枚举返回的下一位置，真正扫描会按最终边界重新列举。
  auto [_, next] = co_await pg.backend->list_objects(begin, max_chunk_sz);

  // We rely on seeing an entire set of snapshots in a single chunk
  // 把上界推到该对象的所有克隆和头对象之后，最大哨兵保持不变。
  auto end = next.get_max_object_boundary();

  DEBUGDPP("got next: {}, returning begin, end: {}, {}",
	   pg, next, begin, end);
  // 报告选定范围，后续仍需预留才能扫描。
  pg.scrubber.machine.process_event(
    scrub::ScrubContext::request_range_complete_t{begin, end});
}

template class ScrubAsyncOpT<ScrubFindRange>;

// 在快照清理与巡检互斥的前提下，确定范围内最后一次写的版本。
ScrubReserveRange::ifut<> ScrubReserveRange::run(PG &pg)
{
  LOG_PREFIX(ScrubReserveRange::run);
  DEBUGDPP("", pg);
  DEBUGDPP("waiting for pg background_process_lock", pg);
  // Snaptrim can hold this lock while waiting for a throttled suboperation.
  // Wait for the lock before taking a slot.
  // 先等 PG 后台锁，避免占着快照清理子操作需要的额度等它解锁。
  co_await pg.background_process_lock.lock();
  // 立即登记退出清理，覆盖随后等待额度时发生的中断。
  auto unlock = seastar::defer([this, &pg] {
    // 尚未发布范围才由本协程解锁，发布后改由巡检器释放。
    if (!blocked_set) {
      pg.background_process_lock.unlock();
    }
  });
  auto &scrubber = pg.scrubber;
  uint64_t serial = 0;
  {
    // 仅在登记范围的短作用域内持有叶级额度。
    auto throttle = co_await get_scrub_throttle(
      pg, scheduler::throttle_level_t::leaf);
    // 同一个 PG 只能有一个生效的阻塞范围。
    ceph_assert(!scrubber.blocked);
    // 发布半开区间，使新到的范围内写进入抢占或等待逻辑。
    scrubber.blocked = scrub::blocked_range_t{begin, end};
    // 同时保存本地和公开序号，唤醒后可识别边界相同的新预留。
    serial = scrubber.blocked->serial = ++scrubber.m_last_range_serial;
    // 将后台锁的释放责任交给巡检器的范围释放路径。
    blocked_set = true;
    // the throttle slot is not held across the wait below
  }

  // No new write to the range is let through the scrub gate from here on.
  // But a write that had passed the gate before the range was reserved
  // might not have had its log entry created yet. Such a write would be
  // missed by the log search below, and the shards might then scan its
  // object on either side of it. Wait for those writes to be logged (or
  // to give up). See scrub::write_admission_t.
  //
  // A write arriving while we are waiting here preempts the chunk (or - if
  // the chunk cannot be preempted - is held at the gate, which is what
  // guarantees this wait is bounded). There is no point in going on waiting
  // for a preempted chunk.
  auto &preemptor = scrubber.m_preemption_data;
  // 只要本次预留仍有效、未被抢占且范围内还有已放行未记日志的写，就继续等待。
  while (scrubber.is_range_reserved(serial) &&
         !preemptor.was_preempted() &&
         scrubber.has_inflight_writes(begin, end)) {
    DEBUGDPP("waiting for in-flight writes to [{}, {})", pg, begin, end);
    // 写登记撤销、抢占或释放都能唤醒此处，每次醒来重新检查三个条件。
    co_await interruptor::make_interruptible(
      scrubber.m_inflight_writes_cv.wait());
  }
  // 旧预留已释放时不能替新一轮发送完成事件或再次解锁。
  if (!scrubber.is_range_reserved(serial)) {
    // The chunk was abandoned (e.g. the scrub was aborted) while we were
    // waiting, and the range - and the background_process_lock - were
    // released then.
    DEBUGDPP("[{}, {}) is no longer reserved", pg, begin, end);
    co_return;
  }
  // 仍持有预留但已被抢占时，通知状态机放弃本轮。
  if (preemptor.was_preempted()) {
    // the scrub machine will abandon this attempt at the chunk. The
    // version we report is of no importance.
    DEBUGDPP("[{}, {}) preempted while being reserved", pg, begin, end);
    // 零版本只作占位，抢占状态决定此次结果不可用。
    scrubber.machine.process_event(
      scrub::ScrubContext::reserve_range_complete_t{eversion_t{}});
    co_return;
  }

  // Search projected_log first (in-flight writes whose log entries have been
  // assigned but whose transactions haven't yet committed), then fall back to
  // the committed log.  This mirrors classic OSD's search_log_for_updates()
  // and ensures we wait for any in-flight write in the scrub range before
  // starting the scan, closing the race between wait_scrub() and log_operation().
  // 先检查已分配版本但可能尚未提交的日志，防止只看到较早的更新。
  const auto& projected = pg.projected_log;
  // 从最新项倒查，首个落在半开区间的对象给出版本门槛。
  auto pi = std::find_if(
    projected.crbegin(), projected.crend(),
    [this](const auto& e) -> bool {
	return e.soid >= begin && e.soid < end;
    });
  // 命中预计日志即可报告，无需再查较旧的 PG 日志。
  if (pi != projected.crend()) {
    scrubber.machine.process_event(
	scrub::ScrubContext::reserve_range_complete_t{pi->version});
    co_return;
  }

  // 预计日志没有命中时，再取 PG 日志中的更新。
  auto& log = pg.peering_state.get_pg_log().get_log().log;
  // 同样从尾部倒查，排除恰在右边界的对象。
  auto p = find_if(
    log.crbegin(), log.crend(),
    [this](const auto& e) -> bool {
	return e.soid >= begin && e.soid < end;
    });

  // 两处都未命中时报告零版本，无额外日志版本需要等待。
  if (p == log.crend()) {
    scrubber.machine.process_event(
	scrub::ScrubContext::reserve_range_complete_t{eversion_t{}});
  } else {
    // 以范围内最新日志版本作为扫描前的等待目标。
    scrubber.machine.process_event(
	scrub::ScrubContext::reserve_range_complete_t{p->version});
  }
}

template class ScrubAsyncOpT<ScrubReserveRange>;

// 扫描本分片的对象，锁定抢占结果后再选择本地交付或远端回包。
ScrubScan::ifut<> ScrubScan::run(PG &pg)
{
  LOG_PREFIX(ScrubScan::start);
  // legacy value, unused
  ret.valid_through = pg.get_info().last_update;

  DEBUGDPP("begin: {}, end: {}", pg, begin, end);
  // 按已确定的左右边界列举，保留同一快照组中的全部对象。
  auto [objects, _] = co_await pg.backend->list_objects(begin, end);

  DEBUGDPP("listed {} objects", pg, objects);

  // The chunk might be preempted while we are scanning it: on the primary -
  // by a client write passing the scrub gate (PGScrubber::wait_scrub());
  // on a replica - by a replicated write to an object in the range. Neither
  // can stop us, as both can only run while this operation is suspended,
  // waiting for the object store. They set a flag, which is polled here
  // (and in deep_scan_object(), before each of its steps). Once it is set,
  // the map being built is of no use.
  auto &preemptor = pg.scrubber.m_preemption_data;
  unsigned scanned = 0;
  // 依次扫描枚举结果，前一个对象挂起期间可能有写请求抢占。
  for (const auto &object: objects) {
    // 一旦抢占就停止读取剩余对象，保留不完整标记供接收方丢弃。
    if (preemptor.was_preempted()) {
      break;
    }
    // 用本 PG 的分片号构造存储对象标识，等待单对象读取结束。
    co_await scan_object(
      pg,
      ghobject_t(object, ghobject_t::NO_GEN, pg.get_pgid().shard));
    ++scanned;
  }

  // The flag is latched here: it is the scrubber's, and - on a replica - is
  // cleared as soon as the scrubber is notified, below, that the scan is
  // done.
  // 在通知状态机前保存抢占标记，副本完成事件可能清除原标记。
  const bool preempted = preemptor.was_preempted();
  if (preempted) {
    DEBUGDPP("preempted!!! ({} of the {} objects in [{}, {}) were scanned)",
	     pg, scanned, objects.size(), begin, end);
  }

  // The SnapMapper is a local index, and is to be verified (and repaired)
  // by each shard, against the snapsets in that shard's map.
  // The primary does that only when it has all the maps of the chunk (see
  // ScanRange::react()), and then waits for the repairs to complete before
  // it releases the chunk.
  // A replica must do it here, and must not reply to the primary before
  // the repairs are done: the primary does not know of them, and nothing
  // else would keep, for example, the snap trimmer away from the entries
  // being fixed. The repairs are performed one by one, as part of this
  // operation: waiting for separately-throttled operations, while holding
  // on to our throttle slot, might deadlock.
  // The map of a preempted scan is incomplete, and is not to be used.
  // 仅未被抢占的副本扫描在这里修复索引，主副本等收齐各图再检查。
  if (!local && !preempted) {
    // 根据本分片快照集合提取克隆及其应有的快照编号。
    auto clones = pg.scrubber.clones_to_check(ret);
    // 复用当前额度逐个等待修复，避免持有额度再等待同层任务。
    for (auto &[clone, snaps] : clones) {
      co_await ScrubSnapMapperRepair::check_and_repair(
        pg, std::move(clone), std::move(snaps));
    }
  }

  // 本地主副本直接投递扫描结果，无需编码网络消息。
  if (local) {
    DEBUGDPP("complete, submitting local event", pg);
    // 连同来源分片与抢占状态移交巡检图。
    pg.scrubber.handle_event(
      scrub::ScrubContext::scan_range_complete_t(
        pg.get_pg_whoami(),
        std::move(ret),
        preempted));
  } else {
    DEBUGDPP("complete, sending response to primary", pg);
    // 远端结果发往主副本的分片号，消息另带本分片身份和当前映射版本。
    auto m = crimson::make_message<MOSDRepScrubMap>(
      spg_t(pg.get_pgid().pgid, pg.get_primary().shard),
      pg.get_osdmap_epoch(),
      pg.get_pg_whoami());
    // must be set from our own copy: the scrubber's flag is cleared by the
    // notification that follows.
    // Note that the (incomplete) map is still sent, as is done by the
    // classic OSD. The primary discards it.
    // 即便发送了部分结果，主副本也可凭该标记排除它。
    m->preempted = preempted;
    if (preempted) {
      DEBUGDPP("replica scrub job preempted", pg);
    }
    // 先把巡检图编码进消息，避免完成事件改变待发送的状态。
    encode(ret, m->get_data());
    // 先通知本地状态机生成完毕，此时网络发送尚未完成。
    pg.scrubber.handle_event(
      scrub::ScrubContext::generate_and_submit_chunk_result_complete_t{});
    // 通过本核分片服务等待发往主副本的发送操作。
    co_await interruptor::make_interruptible(
      pg.shard_services.send_to_osd(
        pg.get_primary().osd,
        std::move(m),
        pg.get_osdmap_epoch()));
  }
}

// 读取单个对象的元数据，把存储错误留在结果项供后续比对。
ScrubScan::ifut<> ScrubScan::scan_object(
  PG &pg,
  const ghobject_t &obj)
{
  LOG_PREFIX(ScrubScan::scan_object);
  DEBUGDPP("obj: {}", pg, obj);
  // 以不含存储分片号的对象键汇总本分片结果。
  auto &entry = ret.objects[obj.hobj];
  // 从 PG 对应的存储分片和集合读取对象状态。
  return interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
      pg.shard_services.get_store(pg.get_store_index()),
      pg.get_collection_ref(),
      obj,
      0)
  ).safe_then_interruptible([FNAME, &pg, &obj, &entry](struct stat obj_stat) {
    DEBUGDPP("obj: {}, stat complete, size {}", pg, obj, obj_stat.st_size);
    // 记录对象字节数，再从同一存储位置读取全部属性。
    entry.size = obj_stat.st_size;
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
      pg.shard_services.get_store(pg.get_store_index()),
      pg.get_collection_ref(),
      obj,
      0);
  }).safe_then_interruptible([FNAME, &pg, &obj, &entry](auto &&attrs) {
    DEBUGDPP("obj: {}, got {} attrs", pg, obj, attrs.size());
    // 逐个整理属性缓冲区，保留属性名与内容的对应关系。
    for (auto &i : attrs) {
      i.second.rebuild();
      // 即便值为空也要建立条目，让比较方能区分空值和缺失。
      if (i.second.length() == 0) {
	entry.attrs[i.first];
      } else {
	// 非空值与属性名一起保存到对象结果。
	entry.attrs.emplace(i.first, i.second);
      }
    }
  }).handle_error_interruptible(
    ct_error::all_same_way([FNAME, &pg, &obj, &entry](auto e) {
      DEBUGDPP("obj: {} stat error", pg, obj);
      // 状态或属性读取失败都记为元数据错误，转成就绪结果继续扫描。
      entry.stat_error = true;
      return seastar::now();
    })
  ).then_interruptible([FNAME, this, &pg, &obj] {
    // 深度模式即便已标记元数据错误也会尝试读取内容。
    if (deep) {
      DEBUGDPP("obj: {} doing deep scan", pg, obj);
      return deep_scan_object(pg, obj);
    } else {
      // 浅层模式到此结束，不读对象数据和对象映射。
      return interruptor::now();
    }
  });

}

// 按数据、对象映射头和键值三步累计单对象的深度巡检结果。
ScrubScan::ifut<> ScrubScan::deep_scan_object(
  PG &pg,
  const ghobject_t &obj)
{
  LOG_PREFIX(ScrubScan::deep_scan_object);
  DEBUGDPP("obj: {}", pg, obj);
  using crimson::common::local_conf;
  auto &entry = ret.objects[obj.hobj];
  // 每个对象独立保存偏移和两份摘要，跨异步等待继续累积。
  obj_scrub_progress_t progress;

  // Note: a loop, and not a coroutine lambda passed to interruptor::repeat().
  // repeat() moves the lambda once it is suspended, while the suspended
  // coroutine still refers to the captures at their original location.
  // 每轮只执行当前未完成的一步，下轮先检查是否还需要继续。
  while (true) {
    if (const auto debug_sleep =
          local_conf().get_val<double>("osd_debug_deep_scrub_sleep");
        debug_sleep > 0) {
      // (a test aid) slow down the deep scrub, making it easier to induce
      // preemptions. As in the classic OSD: the delay is injected before
      // each deep-scrub step.
      DEBUGDPP("op: {}, obj: {} sleeping for {}", pg, *this, obj, debug_sleep);
      co_await interruptor::make_interruptible(
        seastar::sleep(
          std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::duration<double>(debug_sleep))));
    }

    // 写入已使整块结果失效时直接返回，不为半读对象补齐摘要。
    if (pg.scrubber.m_preemption_data.was_preempted()) {
      // The chunk was preempted. The object's entry is left incomplete, as
      // the whole map is to be discarded. See ScrubScan::run().
      DEBUGDPP("op: {}, obj: {}, progress: {} preempted",
                pg, *this, obj, progress);
      co_return;
    }

    // 每次调用只读取从当前字节偏移开始的一段数据。
    auto store_read = [FNAME, this, &progress, &obj, &entry, &pg]()
      -> interruptible_future<>
    {
      DEBUGDPP("op: {}, obj: {}, progress: {} scanning data",
                pg, *this, obj, progress);
      // 配置步长以字节计，决定本次最多读取的长度。
      const auto stride = local_conf().get_val<Option::size_t>(
        "osd_deep_scrub_stride");
      // 向该 PG 的存储分片发起按偏移读取。
      return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
        pg.shard_services.get_store(pg.get_store_index()),
        pg.get_collection_ref(),
        obj,
        *(progress.offset),
        stride,
        0
      ).safe_then([this, FNAME, stride, &obj, &progress, &entry, &pg](auto bl) {
        size_t offset = *progress.offset;
        DEBUGDPP("op: {}, obj: {}, progress: {} got offset {}",
                  pg, *this, obj, progress, offset);
        // 先计入本次返回的数据，末尾短读的内容也参与摘要。
        progress.data_hash << bl;
        // 短读表示到达末尾，长度恰好整除步长时要再读一次才结束。
        if (bl.length() < stride) {
          // 清空偏移并发布完整数据摘要，下一轮转向对象映射。
          progress.offset = std::nullopt;
          entry.digest = progress.data_hash.digest();
          entry.digest_present = true;
        } else {
          // 读满时只推进字节偏移，保留累计状态供下一段使用。
          ceph_assert(stride == bl.length());
          *(progress.offset) += stride;
        }
      }).handle_error(
        ct_error::all_same_way([&progress, &entry](auto e) {
          // 读取失败结束数据阶段并标错，不把部分摘要标成有效。
          entry.read_error = true;
          progress.offset = std::nullopt;
          return seastar::now();
        })
      );
    };

    // 键值遍历之前单独读取对象映射头。
    auto get_header = [FNAME, this, &progress, &obj, &entry, &pg]()
      -> interruptible_future<>
   {
      DEBUGDPP("op: {}, obj: {}, progress: {} scanning omap header",
                pg, *this, obj, progress);
      // 读取本对象的映射头，后续键值沿用同一个摘要状态。
      return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_header>(
        pg.shard_services.get_store(pg.get_store_index()),
        pg.get_collection_ref(),
        obj,
        0
      ).safe_then([&progress](auto bl) {
        // 头部原始内容先于所有键值计入摘要。
        progress.omap_hash << bl;
      }).handle_error(
        // 没有头部属于允许的情况，其他失败记为读取错误。
        ct_error::enodata::handle([] { return seastar::now(); }),
        ct_error::all_same_way([&entry](auto e) {
          entry.read_error = true;
          return seastar::now();
        })
      ).then([&progress] {
        // 无论读到头部、缺失还是出错，都只尝试这一次。
        progress.header_done = true;
      });
    };

    // 未提供续读键时以空字符串为起点，从严格大于起点的键开始。
    ObjectStore::omap_iter_seek_t start_from;
    start_from.seek_position =  progress.next_key.has_value() ?
                                progress.next_key.value() : std::string{};
    start_from.seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND;

    // 迭代回调逐对累计摘要与大对象映射判定所需的统计量。
    std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
      [&progress, &entry] (std::string_view key, std::string_view value)
    {
      bufferlist bl;
      // 按键在前、值在后的编码顺序累计，保留各自长度信息。
      encode(key, bl);
      encode(value, bl);
      progress.omap_hash << bl;
      // 每项计一个键，字节总量只累加值的长度。
      entry.object_omap_keys++;
      entry.object_omap_bytes += value.length();
      // 继续遍历到末尾，不在回调内分批暂停。
      return ObjectStore::omap_iter_ret_t::NEXT;
    };

    // 把起点和回调按值带入本轮遍历。
    auto get_keys = [FNAME, this, &progress, &obj, &entry, &pg, start_from, callback]()
      -> interruptible_future<>
    {
      DEBUGDPP("op: {}, obj: {}, progress: {} scanning omap keys",
                pg, *this, obj, progress);
      // 交给目标存储分片按键序遍历对象映射。
      return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
        pg.shard_services.get_store(pg.get_store_index()),
        pg.get_collection_ref(),
        obj,
        start_from,
        callback,
        0,
	nullptr
      ).safe_then([FNAME, this, &obj, &progress, &entry, &pg](auto result) {
        // 回调始终要求继续，成功结束时不应带有提前停止状态。
        assert(result == ObjectStore::omap_iter_ret_t::NEXT);
        DEBUGDPP("op: {}, obj: {}, progress: {} omap done",
                  pg, *this, obj, progress);
        // 遍历结束后发布累计的映射摘要，读取错误标记独立保留。
        progress.keys_done = true;
        entry.omap_digest = progress.omap_hash.digest();
        entry.omap_digest_present = true;

        // 键数或值的总字节数任一严格超过对应阈值就标记为大对象映射。
        if ((entry.object_omap_keys >
             local_conf().get_val<uint64_t>(
             "osd_deep_scrub_large_omap_object_key_threshold")) ||
            (entry.object_omap_bytes >
             local_conf().get_val<Option::size_t>(
             "osd_deep_scrub_large_omap_object_value_sum_threshold"))) {
          // 同时记录对象的键数和整张巡检图的异常标志。
          entry.large_omap_object_found = true;
          entry.large_omap_object_key_count = entry.object_omap_keys;
          ret.has_large_omap_object_errors = true;
        }
      }).handle_error(
        ct_error::all_same_way([FNAME, this, &obj, &progress, &entry, &pg]
          (auto e)
        {
          DEBUGDPP("op: {}, obj: {}, progress: {} error reading omap {}",
                    pg, *this, obj, progress, e);
          // 遍历失败也停止键值阶段，保留错误且不发布映射摘要。
          progress.keys_done = true;
          entry.read_error = true;
          return seastar::now();
        })
      );
    };

    // 偏移有值就继续读数据，偏移零同样有效。
    if (progress.offset) {
      co_await store_read();
    } else if (!progress.header_done) {
      // 数据阶段结束后仅尝试一次头部读取。
      co_await get_header();
    } else if (!progress.keys_done) {
      // 头部处理完再遍历键值，保持摘要输入顺序。
      co_await get_keys();
    } else {
      DEBUGDPP("op: {}, obj: {}, progress: {} done",
                pg, *this, obj, progress);
      // 三步均已结束，调用方可转到下一个对象。
      co_return;
    }
  }
}

template class ScrubAsyncOpT<ScrubScan>;

// 在两块工作之间等待，并在唤醒后重新检查中止条件。
ScrubSleep::ifut<> ScrubSleep::run(PG &pg)
{
  LOG_PREFIX(ScrubSleep::run);
  // 由巡检器按当前策略给出毫秒等待时长。
  auto sleep_time = pg.scrubber.get_scrub_sleep_time();
  DEBUGDPP("sleeping for {} ms", pg, sleep_time.count());

  // 让出执行核，只有未被 PG 中断的续体才继续调度。
  return interruptor::make_interruptible(seastar::sleep(sleep_time)
  ).then_interruptible([FNAME, &pg] {
    DEBUGDPP("sleep complete, checking abort conditions", pg);
    // 用唤醒时的映射版本复查当前巡检是否还能继续。
    if (!pg.scrubber.verify_against_abort(pg.get_osdmap_epoch())) {
      DEBUGDPP("aborting scrub after sleep", pg);
      // 条件失效时向状态机投递中止事件。
      pg.scrubber.machine.process_event(scrub::events::abort_t{});
    } else {
      // 仍可继续时请求状态机调度下一步。
      pg.scrubber.machine.process_event(
        scrub::events::internal_sched_scrub_t{});
    }
  });
}

template class ScrubAsyncOpT<ScrubSleep>;

// 加载对象上下文，将核实过的摘要写入复制事务。
ScrubDigestUpdate::ifut<> ScrubDigestUpdate::run(PG &pg)
{
  LOG_PREFIX(ScrubDigestUpdate::run);
  DEBUGDPP("oid: {}", pg, oid);

  // 提前登记按代次结算的回调，加载失败和提前返回也要扣减有效批次的待办数。
  auto notify_complete = seastar::defer([&pg, generation = generation] {
    pg.scrubber.on_digest_update_complete(generation);
  });

  // Use a fresh orderer scoped to this operation
  // 通过排序器持有头对象上下文，此处没有进入对象处理阶段。
  auto obc_orderer = pg.obc_loader.get_obc_orderer(oid);
  // 直接按指定对象加载，不把快照编号重新解析为其他克隆。
  auto obc_manager = pg.obc_loader.get_obc_manager(
    obc_orderer, oid, false /* resolve_clone */);

  bool load_failed = false;
  // 请求写模式，头对象按请求加锁，直接加载克隆时加载器对头和克隆保留读锁。
  co_await pg.obc_loader.load_and_lock(
    obc_manager, RWState::RWWRITE
  ).handle_error_interruptible(
    // 对象已不存在时跳过本次修正。
    crimson::ct_error::enoent::handle([&load_failed] {
      load_failed = true;
      return seastar::now();
    }),
    // 上下文损坏同样不能据此重写对象属性。
    crimson::ct_error::object_corrupted::handle([&load_failed] {
      load_failed = true;
      return seastar::now();
    })
  );

  // 两类可处理的加载失败都在访问上下文之前结束。
  if (load_failed) {
    ERRORDPP("failed to load obc for {}, skipping digest update", pg, oid);
    co_return;
  }

  // 加载成功后仍需判断缓存状态是否代表实际存在的对象。
  auto obc = obc_manager.get_obc();
  if (!obc->obs.exists) {
    DEBUGDPP("object {} no longer exists, skipping digest update", pg, oid);
    co_return;
  }
  // 后续事务和日志都使用锁定上下文中的实际对象标识。
  const auto& soid = obc->obs.oi.soid;
  if (soid != oid) {
    DEBUGDPP("digest update oid remapped from {} to {}", pg, oid, soid);
  }
  const std::vector<snapid_t>* clone_snaps = nullptr;
  // 克隆的修改日志还要携带其覆盖的快照列表。
  if (soid.snap < CEPH_MAXSNAP) {
    auto it = obc->ssc->snapset.clone_snaps.find(soid.snap);
    // 没有可靠的快照归属就放弃修改，避免传播不完整的克隆日志。
    if (it == obc->ssc->snapset.clone_snaps.end() || it->second.empty()) {
      ERRORDPP("missing clone snap mapping for {}, skipping digest update", pg, soid);
      co_return;
    }
    // 借用受对象锁保护的列表，稍后编码到日志项。
    clone_snaps = &it->second;
  }

  // Hold submit_lock around version assignment + transaction submission
  // 持有对象锁后再取 PG 提交锁，防止其他写在分配版本和提交之间插入。
  co_await interruptor::make_interruptible(pg.submit_lock.lock());
  // 先设置异常退出的解锁动作，正常提交后再改为手工释放。
  auto unlock_submit = seastar::defer([&pg] {
    pg.submit_lock.unlock();
  });

  // Apply the digest updates to oi
  auto &oi = obc->obs.oi;
  // 只有提供了数据摘要才覆盖原值。
  if (data_digest) {
    oi.set_data_digest(*data_digest);
    DEBUGDPP("set data_digest=0x{:x} on {}", pg, *data_digest, oid);
  }
  // 对象映射摘要独立更新，缺值时不清除已有摘要。
  if (omap_digest) {
    oi.set_omap_digest(*omap_digest);
    DEBUGDPP("set omap_digest=0x{:x} on {}", pg, *omap_digest, oid);
  }

  // Build the transaction: write updated OI_ATTR
  ceph::os::Transaction txn;
  {
    ceph::bufferlist bl;
    // 按当前 OSD 特性编码含新摘要的对象信息，此时尚未分配下方的新版本。
    oi.encode(bl, pg.get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
    // 将已编码的属性写入同一集合中的目标对象。
    txn.setattr(
      pg.get_collection_ref()->get_cid(),
      ghobject_t{soid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD},
      OI_ATTR,
      bl);
  }

  // Build MODIFY log entry (mirrors PrimaryLogScrub::submit_digest_fixes)
  osd_op_params_t osd_op_p;
  // 在提交锁内领取 PG 日志版本并记录本次修改时间。
  osd_op_p.at_version = pg.get_next_version();
  osd_op_p.mtime = ceph_clock_now();

  // 保存旧版本并推进内存中的对象版本，供修改日志连接前后版本。
  eversion_t prior_version = oi.version;
  oi.prior_version = prior_version;
  oi.version = osd_op_p.at_version;

  std::vector<pg_log_entry_t> log_entries;
  // 构造针对实际对象的修改项，沿用用户版本且不关联客户端请求。
  log_entries.emplace_back(
    pg_log_entry_t::MODIFY,
    soid,
    oi.version,
    prior_version,
    oi.user_version,
    osd_reqid_t(),
    osd_op_p.mtime,
    0);

  // 仅克隆把先前核对过的快照列表附到日志。
  if (clone_snaps) {
    encode(*clone_snaps, log_entries.back().snaps);
  }

  // 把属性事务、操作参数和日志一起交给 PG，取回提交和全部完成两个等待点。
  auto [submitted, all_completed] = co_await pg.submit_transaction(
    ObjectContextRef(obc),
    nullptr,  // new_clone: a digest fixup never creates a clone
    nullptr,  // rollback_to: nor does it roll back to one
    nullptr,  // head_obc: nor does it change another object
    std::move(txn),
    std::move(osd_op_p),
    std::move(log_entries));
  // 复制后端先等所有发送完成，后续写即可按版本顺序接续。
  co_await std::move(submitted);

  DEBUGDPP("digest update submitted for {}", pg, oid);

  // Release submit_lock before waiting for all_completed
  // 撤销兜底解锁并立即释放提交锁，避免持锁等待其他副本。
  unlock_submit.cancel();
  pg.submit_lock.unlock();

  // 等待全部完成后再离开对象锁作用域并触发批次通知。
  co_await std::move(all_completed);
  DEBUGDPP("digest update complete for {}", pg, oid);
}

template class ScrubAsyncOpT<ScrubDigestUpdate>;

// 主副本把一次克隆索引检查计入当前块的修复进度。
ScrubSnapMapperRepair::ifut<> ScrubSnapMapperRepair::run(PG &pg)
{
  // the chunk being scrubbed is waiting for us
  // 退出时按代次通知，旧块迟到的完成不会扣减新块计数。
  auto notify_complete = seastar::defer([&pg, generation = generation] {
    pg.scrubber.on_digest_update_complete(generation);
  });
  // 等待本地检查及必要的事务结束后再结算本项。
  co_await check_and_repair(pg, hoid, expected_snaps);
}

// 以快照集合为准核对本地克隆索引，主副本和其他副本共用此实现。
ScrubSnapMapperRepair::ifut<> ScrubSnapMapperRepair::check_and_repair(
  PG &pg,
  hobject_t hoid,
  std::set<snapid_t> expected_snaps)
{
  LOG_PREFIX(ScrubSnapMapperRepair::check_and_repair);
  DEBUGDPP("snap mapper check for {} expected: {}", pg, hoid, expected_snaps);

  // All blocking KV I/O happens inside interruptor::async so it never
  // executes on the Seastar reactor thread.
  // We capture expected_snaps and hoid by value into the async closure.
  // 共享事务跨越索引检查和后续异步提交，闭包另持对象与预期集合的副本。
  auto txn = std::make_shared<ceph::os::Transaction>();
  const auto hoid_copy = hoid;
  const auto expected_copy = expected_snaps;

  // need_write is heap-allocated so it's safe to capture by pointer into
  // the async lambda (local references are unsafe across co_await).
  // 默认无需写入，只有生成修复操作后才置位。
  auto need_write = std::make_shared<bool>(false);

  // 把同步索引访问放入可挂起的异步上下文，返回后再决定是否提交。
  co_await interruptor::async(
    [&pg, txn, hoid_copy, expected_copy, need_write]() mutable {
      using result_t = Scrub::SnapMapReaderI::result_t;

      // Read current snap mapper entry (blocking KV I/O)
      // 读取克隆当前的快照集合并检查索引一致性。
      auto cur_snaps = pg.snap_mapper.get_snaps_check_consistency(hoid_copy);

      Scrub::snap_mapper_op_t fix_op;
      std::set<snapid_t> bogus_snaps;

      // 没有可用集合时按读取错误区分缺项和需要重建的条目。
      if (!cur_snaps) {
        switch (auto e = cur_snaps.error(); e.code) {
          case result_t::code_t::not_found:
            // 条目缺失可直接补建，无需先删除。
            fix_op = Scrub::snap_mapper_op_t::add;
            break;
          case result_t::code_t::inconsistent:
          default:
            // 不一致及其他未单列错误都选择覆盖路径。
            fix_op = Scrub::snap_mapper_op_t::overwrite;
            break;
        }
      // 实际集合与预期一致时直接退出闭包，保持无需提交。
      } else if (*cur_snaps == expected_copy) {
        // Already correct — nothing to do
        return;
      } else {
        // 集合可读但内容有差异，保存旧值并安排替换。
        fix_op = Scrub::snap_mapper_op_t::update;
        bogus_snaps = std::move(*cur_snaps);
      }

      // Log the error (matches classic OSD pg_scrubber.cc log format)
      const auto pgid = pg.get_pgid();
      const auto whoami = pg.get_pg_whoami();
      if (fix_op != Scrub::snap_mapper_op_t::add) {
        auto errorstr = fmt::format(
          "osd.{} found snap mapper error on pg {} oid {} snaps in mapper: {}, "
          "oi: {} ...repaired",
          whoami.osd, pgid, hoid_copy, bogus_snaps, expected_copy);
        crimson::get_logger(ceph_subsys_osd).error("{}", errorstr);
        pg.get_clog_error() << errorstr;
      } else {
        auto errorstr = fmt::format(
          "osd.{} found snap mapper error on pg {} oid {} snaps missing in "
          "mapper, should be: {} ...repaired",
          whoami.osd, pgid, hoid_copy, expected_copy);
        crimson::get_logger(ceph_subsys_osd).error("{}", errorstr);
        pg.get_clog_error() << errorstr;
      }

      // Apply the fix
      // 把索引的删除和添加记录进同一个本地对象存储事务。
      OSDriver::OSTransaction _t(pg.osdriver.get_transaction(txn.get()));
      // 只有更新或覆盖才先清理旧索引。
      if (fix_op != Scrub::snap_mapper_op_t::add) {
        int r = pg.snap_mapper.remove_oid(hoid_copy, &_t);
        // 旧项已经不存在可忽略，其他删除错误记录后仍继续添加。
        if (r < 0 && r != -ENOENT) {
          crimson::get_logger(ceph_subsys_osd).error(
            "ScrubSnapMapperRepair: remove_oid {} returned {}",
            hoid_copy, cpp_strerror(r));
        }
      }
      // 使用预期集合重建索引，并告知外层有事务待提交。
      pg.snap_mapper.add_oid(hoid_copy, expected_copy, &_t);
      *need_write = true;
    });

  // 索引原本正确时跳过存储写入。
  if (*need_write) {
    // 等待本 PG 所在存储分片应用本地事务，完成后才允许调用方继续。
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        pg.shard_services.get_store(pg.store_index),
        pg.get_collection_ref(),
        std::move(*txn)));
    DEBUGDPP("snap mapper repair complete for {}", pg, hoid);
  } else {
    DEBUGDPP("snap mapper ok for {}", pg, hoid);
  }
}

template class ScrubAsyncOpT<ScrubSnapMapperRepair>;

}

