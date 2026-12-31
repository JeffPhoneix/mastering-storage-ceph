// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>
#include <fmt/ostream.h>

#include "crimson/osd/osd_operations/recovery_subrequest.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd_connection_priv.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::RecoverySubRequest> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

SET_SUBSYS(osd);

namespace crimson::osd {

// 在目标核分别决定复制写顺序和恢复限流，随后把消息交给 PG 的恢复后端。
RecoverySubRequest::interruptible_future<>
RecoverySubRequest::with_pg_interruptible(
  ShardServices &shard_services, Ref<PG> pgref)
{
  LOG_PREFIX(RecoverySubRequest::with_pg_interruptible);
  DEBUGI("{}: {}", "RecoverySubRequest::with_pg", *this);

  // Keep the order of arrival with the replicated writes, as classic does
  // with its op queue. See: https://tracker.ceph.com/issues/85711
  // Exit at once: waiting for the throttle must not block later client writes.
  // 仅副本接收推送或恢复删除时与复制写排队，主副本收到的推送可能是拉取响应。
  if (!pgref->is_primary() &&
      (m->get_type() == MSG_OSD_PG_PUSH ||
       m->get_type() == MSG_OSD_PG_RECOVERY_DELETE)) {
    // 借用复制写的独占阶段对齐到达顺序，对应经典 OSD 操作队列的排序点。
    co_await enter_stage<interruptor>(pgref->repop_pipeline.process);
    // 立即让后续写进入，排序只覆盖到这里，后端完成顺序不受此阶段约束。
    handle.exit();
  }

  // skip throttle for backfill control messages to avoid deadlock:
  // OP_BACKFILL_FINISH/PROGRESS/ACK must not be throttled since
  // primary waits for finish_ack which can never arrive if stuck
  // in throttle queue when crimson_osd_scheduler_concurrency is set.
  // Only throttle actual data ops (push, pull, delete).
  // 回填、移除、扫描和两类恢复应答绕过额度等待，让持有额度的工作能收到响应。
  const bool needs_throttle =
    m->get_type() != MSG_OSD_PG_BACKFILL &&
    m->get_type() != MSG_OSD_PG_BACKFILL_REMOVE &&
    m->get_type() != MSG_OSD_PG_SCAN &&
    m->get_type() != MSG_OSD_PG_PUSH_REPLY &&
    m->get_type() != MSG_OSD_PG_RECOVERY_DELETE_REPLY;

  // 空值表示没有占用额度，获得额度后由协程栈负责归还。
  std::optional<OperationThrottler::ThrottleReleaser> throttle;
  // 只有未被排除的消息需要向本核调度器排队。
  if (needs_throttle) {
    // use message priority matching classic OSD's PGRecoveryMsg::get_scheduler_class()
    // which calls priority_to_scheduler_class(op->get_req()->get_priority())
    auto recovery_prio = static_cast<int>(m->get_priority());
    // 达到降级恢复优先级的请求进入后台恢复类，其余按尽力服务调度。
    auto kclass = (recovery_prio >= PeeringState::recovery_msg_priority_t::DEGRADED)
      ? SchedulerClass::background_recovery
      : SchedulerClass::background_best_effort;
    // 按叶级依赖申请额度，恢复执行前仍受 PG 区间变化中断。
    auto releaser = co_await interruptor::make_interruptible(
      shard_services.get_throttle(
        scheduler::params_t{
          // 按 PG 统计的平均对象字节数估算开销，空 PG 至少计一。
          std::max<int>(pgref->get_average_object_size(), 1),
          static_cast<unsigned>(recovery_prio),
          // 恢复消息统一使用调度归属零，调度类由上面的优先级决定。
          0,
          kclass},
        scheduler::throttle_level_t::leaf));
    // 移交释放凭据，使额度跨越后端等待和正常的阶段收尾。
    throttle.emplace(std::move(releaser));
  }
  // 传入可跨核使用的原连接，等待相应恢复处理函数返回。
  co_await pgref->get_recovery_backend()->handle_recovery_op(
    m, get_remote_connection());
  DEBUGI("{}: complete", *this);
  // 正常路径等阶段完成，异常展开也会销毁局部额度凭据。
  co_await interruptor::make_interruptible(handle.complete());
  // throttle destructs here -> release_throttle()
}

// 保留 PG 和操作引用，直到中断或后端完成后的退出回调执行。
seastar::future<> RecoverySubRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pgref)
{
  track_event<StartEvent>();
  IRef opref = this;
  // 以进入目标 PG 时的映射版本检测后续区间变化。
  return interruptor::with_interruption([this, pgref, &shard_services] {
    return with_pg_interruptible(shard_services, pgref);
  }, [](std::exception_ptr) {
    // 遇到区间切换或停机就结束这次分派，不在此重试恢复。
    return seastar::now();
  }, pgref, pgref->get_osdmap_epoch()).finally([this, opref=std::move(opref), pgref] {
    logger().debug("{}: exit", *this);
    track_event<CompletionEvent>();
    // 即使协程在完成阶段前中断，也退出仍占用的阶段。
    handle.exit();
  });
}

// 常规连接接口复用对等协商管线，活动 PG 快速分派不经此处。
ConnectionPipeline &RecoverySubRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).peering_request_conn_pipeline;
}

// 按调用者传入的分片服务选取对等协商管线。
PerShardPipeline &RecoverySubRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_peering_request_pipeline();
}

}
