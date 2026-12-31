// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "logmissing_request.h"

#include "common/Formatter.h"

#include "crimson/osd/osd.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/pg.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

SET_SUBSYS(osd);

namespace crimson::osd {

// 将连接交给跨核操作基类，消息由更新请求持有至异步处理结束。
LogMissingRequest::LogMissingRequest(crimson::net::ConnectionRef&& conn,
		       Ref<MOSDPGUpdateLogMissing> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void LogMissingRequest::print(std::ostream& os) const
{
  os << "LogMissingRequest("
     << "from=" << req->from
     << " req=" << *req
     << ")";
}

void LogMissingRequest::dump_detail(Formatter *f) const
{
  f->open_object_section("LogMissingRequest");
  f->dump_stream("req_tid") << req->get_tid();
  f->dump_stream("pgid") << req->get_spg();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->dump_stream("entries") << req->entries;
  f->dump_stream("from") << req->from;
  f->close_section();
}

// 接口返回连接私有的复制队列，已有 PG 的快速入口直接按映射分派。
ConnectionPipeline &LogMissingRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).replicated_request_conn_pipeline;
}

// 若经分片流水线调度，复用目标核的复制队列。
PerShardPipeline &LogMissingRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// 从目标 PG 取得普通复制写也要进入的有序流水线。
PGRepopPipeline &LogMissingRequest::repop_pipeline(PG &pg)
{
  return pg.repop_pipeline;
}

// 更新日志和缺失集时必须先确定日志顺序，再等待配额。
LogMissingRequest::interruptible_future<>
LogMissingRequest::with_pg_interruptible(
  ShardServices &shard_services, Ref<PG> pg)
{
  LOG_PREFIX(LogMissingRequest::with_pg_interruptible);
  DEBUGI("{}: pg present", *this);

  // enter process first -- ordering is preserved by the pipeline;
  // taking the throttle before process causes out-of-order log entries
  // (https://tracker.ceph.com/issues/80205)
  // 先占住处理位置，避免后到的更高版本抢先追加。
  co_await this->template enter_stage<interruptor>(
    repop_pipeline(*pg).process);

  // 在该位置可中断地等待目标 PG 自己的映射推进。
  co_await interruptor::make_interruptible(
  this->template with_blocking_event<
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent
  >([this, pg](auto &&trigger) {
    // 等到消息要求的最低版本，发送版本另用于判旧。
    return pg->osdmap_gate.wait_for_map(
      std::move(trigger), req->min_epoch);
  }));

  // 来源当前下线、最近下线版本不早于发送版本，或发送版本早于 PG 重置时丢弃。
  if (pg->can_discard_replica_op(*req)) {
    co_return;
  }

  // acquire throttle AFTER process stage -- ordering preserved by pipeline
  // process stage serializes repops/log missing in correct log entry order
  // throttle before process stage causes out-of-order log entries (assert v > last_update)
  // 顺序确定后才按消息优先级申请立即类别的叶级配额。
  auto throttle = co_await interruptor::make_interruptible(
    shard_services.get_throttle(
      scheduler::params_t{
        1,
        static_cast<unsigned>(req->get_priority()),
        0,
        SchedulerClass::immediate},
      scheduler::throttle_level_t::leaf));

  // PG 追加日志并更新缺失集，保存此时的 last_complete，等本地事务完成再复查发送以来是否重置。
  // 未重置才更新落盘进度并经原连接回执，沿用请求的事务号和映射版本。
  co_await pg->do_update_log_missing(req, get_remote_connection());
  logger().debug("{}: complete", *this);
  // 等正常阶段退出后再由局部句柄归还配额。
  co_await interruptor::make_interruptible(handle.complete());
  // throttle destructs here
}

// 用目标 PG 当前版本约束更新，旧区间被打断时不重排。
seastar::future<> LogMissingRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  LOG_PREFIX(LogMissingRequest::with_pg);
  DEBUGI("{}: LogMissingRequest::with_pg", *this);

  // 将操作引用保留到最后的阶段清理。
  IRef ref = this;
  // 把更新等待纳入 PG 停机和区间变化检查。
  return interruptor::with_interruption
    ([this, pg, &shard_services] {
      return with_pg_interruptible(shard_services, pg);
  // 中断作为本地结束处理，不补发成功回执。
  }, [](std::exception_ptr) {
    return seastar::now();
  }, pg, pg->get_osdmap_epoch()).finally([this, ref=std::move(ref)] {
    logger().debug("{}: exit", *this);
    // 早退或中断可能没有调用正常完成路径，在此退出残留阶段。
    handle.exit();
  });
}

}
