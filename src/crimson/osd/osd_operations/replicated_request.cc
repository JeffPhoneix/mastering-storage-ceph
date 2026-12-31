// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "replicated_request.h"

#include "common/Formatter.h"

#include "crimson/common/coroutine.h"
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

// 接管主副本的连接和请求，跨核后仍可沿来路回复。
RepRequest::RepRequest(crimson::net::ConnectionRef&& conn,
		       Ref<MOSDRepOp> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void RepRequest::print(std::ostream& os) const
{
  os << "RepRequest("
     << "from=" << req->from
     << " req=" << *req
     << ")";
}

void RepRequest::dump_detail(Formatter *f) const
{
  f->open_object_section("RepRequest");
  f->dump_stream("reqid") << req->reqid;
  f->dump_stream("pgid") << req->get_spg();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->dump_stream("oid") << req->poid;
  f->dump_stream("from") << req->from;
  f->close_section();
}

// 连接级复制队列属于收包连接，快速分派直接按 PG 映射选核。
ConnectionPipeline &RepRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_connection()
  ).replicated_request_conn_pipeline;
}

// 若调用分片管线接口，使用目标核传入的服务。
PerShardPipeline &RepRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// 同一 PG 的所有复制写共享一组处理、提交等待和应答阶段。
PGRepopPipeline &RepRequest::repop_pipeline(PG &pg)
{
  return pg.repop_pipeline;
}

// 在副本所属核上把日志顺序、存储提交和网络确认分成三个阶段。
RepRequest::interruptible_future<> RepRequest::with_pg_interruptible(
  Ref<PG> pg)
{
  LOG_PREFIX(RepRequest::with_pg_interruptible);
  DEBUGI("{}", *this);
  // 路由只需消息头，此时再解出对象、版本和日志等剩余字段。
  req->finish_decode();

  // 独占处理阶段，防止后来的日志项先提交。
  co_await this->template enter_stage<interruptor>(repop_pipeline(*pg).process);
  // 将 PG 映射等待纳入中断检查，避免沿用已失效的区间。
  co_await interruptor::make_interruptible(this->template with_blocking_event<
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent
    >([this, pg](auto &&trigger) {
      // 以最低映射版本为门槛，随后再按发送版本判断消息有效性。
      return pg->osdmap_gate.wait_for_map(
	std::move(trigger), req->min_epoch);
    }));

  // 来源已下线、发送后曾下线或消息属于旧区间时，跳过事务和应答。
  if (pg->can_discard_replica_op(*req)) {
    co_return;
  }

  // acquire throttle AFTER process stage -- ordering preserved by pipeline
  // process stage serializes repops in correct log entry order
  // throttle before process stage causes out-of-order log entries (assert v > last_update)
  // 保序后才申请叶级额度，协程离开作用域时归还。
  auto throttle = co_await interruptor::make_interruptible(
    pg->shard_services.get_throttle(
      scheduler::params_t{
        // 按数据段字节数计费，只有日志的空数据段也至少计一。
        std::max<int>(req->get_cost(), 1),
        req->get_priority(),
        // 以发送 OSD 为调度归属，复制写使用即时调度类。
        static_cast<uint64_t>(req->from.osd),
        SchedulerClass::immediate},
      scheduler::throttle_level_t::leaf));
  // PG 已发起本地事务并构造应答，返回的提交结果仍需单独等待。
  // 主副本也可能只发日志，此时副本不会在这里更新对象的快照索引。
  auto [commit_fut, reply] = co_await pg->handle_rep_op(req);

  // Transitions from OrderedExclusive->OrderedConcurrent cannot block
  // 同步让出独占阶段，允许后续写提交并与本次存储等待重叠。
  this->enter_stage_sync(repop_pipeline(*pg).wait_commit);

  // 本地事务成功持久化后才可发送带落盘标志的应答。
  co_await std::move(commit_fut);

  // 按进入提交等待阶段的顺序交接到独占回包阶段。
  co_await this->template enter_stage<interruptor>(
    repop_pipeline(*pg).send_reply);

  // Reply on the connection the repop came in on: the primary sent it from
  // the PG's reactor, so the reply lands there without a hop.
  // 等待原连接的限流发送完成，主副本收到后还要汇总其他确认。
  co_await interruptor::make_interruptible(
    get_foreign_connection().send_with_throttling(std::move(reply))
  );
  // throttle destructs here -> release_throttle()
}

// 以当前 PG 区间约束本次复制写的异步续体。
seastar::future<> RepRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  LOG_PREFIX(RepRequest::with_pg);
  DEBUGI("{}", *this);
  // 把操作自身保留到管线完成，避免异步退出时句柄已销毁。
  IRef ref = this;
  return interruptor::with_interruption([this, pg] {
    return with_pg_interruptible(pg);
  }, [](std::exception_ptr) {
    // 新区间或停机中断在这里结束，不补发旧事务的确认。
    return seastar::now();
  }, pg, pg->get_osdmap_epoch()
  ).finally([this, pg, ref=std::move(ref)]() mutable {
    logger().debug("{}: exit", *this);
    // 早退、异常和正常回复都结束所占阶段，内层清理继续持有 PG 和操作。
    return handle.complete(
    ).finally([ref=std::move(ref), pg=std::move(pg)] {});
  });
}

}
