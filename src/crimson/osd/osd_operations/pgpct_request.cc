// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "logmissing_request.h"

#include "common/Formatter.h"

#include "crimson/osd/osd.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/replicated_backend.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// 让远程操作管理连接，消息引用随操作一起转到 PG 所在核。
PGPCTRequest::PGPCTRequest(crimson::net::ConnectionRef&& conn,
		       Ref<MOSDPGPCT> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void PGPCTRequest::print(std::ostream& os) const
{
  os << "PGPCTRequest("
     << " req=" << *req
     << ")";
}

void PGPCTRequest::dump_detail(Formatter *f) const
{
  f->open_object_section("PGPCTRequest");
  f->dump_stream("pgid") << req->get_spg();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->dump_stream("pg_committed_to") << req->pg_committed_to;
  f->close_section();
}

// 常规连接阶段复用客户端请求队列，当前活动 PG 入口不调用此接口。
ConnectionPipeline &PGPCTRequest::get_connection_pipeline()
{
  return get_osd_priv(
    &get_local_connection()
  ).client_request_conn_pipeline;
}

// 按传入的分片服务取复制管线，避免引用收包核的分片状态。
PerShardPipeline &PGPCTRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// 把提交版本通知与同一 PG 的复制写串行处理。
PGPCTRequest::interruptible_future<> PGPCTRequest::with_pg_interruptible(
  PG &pg)
{
  LOG_PREFIX(PGPCTRequest::with_pg_interruptible);
  DEBUGDPP("{}", pg, *this);
  // 先占用独占处理阶段，等待映射期间后续复制写不能越过本通知。
  co_await this->template enter_stage<interruptor>(pg.repop_pipeline.process);

  {
    // 把等待归到本操作的 PG 映射阻塞事件。
    auto fut = this->template with_blocking_event<
      PG_OSDMapGate::OSDMapBlocker::BlockingEvent
      >([this, &pg](auto &&trigger) {
	// 只要求本地 PG 推进到消息给出的最低版本。
	return pg.osdmap_gate.wait_for_map(
	  std::move(trigger), req->min_epoch);
      });
    // 恢复执行前检查 PG 是否停止或已进入新区间。
    co_await interruptor::make_interruptible(std::move(fut));
  }

  // This *must* be a replicated backend, ec doesn't have pct messages
  // 复制后端直接用消息值更新 peering 状态，此处没有对象事务或回包。
  static_cast<ReplicatedBackend&>(*(pg.backend)).do_pct(*req);
}

// 用目标 PG 当前的映射版本作为本轮中断检查的起点。
seastar::future<> PGPCTRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pgref)
{
  LOG_PREFIX(PGPCTRequest::with_pg);
  DEBUGDPP("{}", *pgref, *this);

  PG &pg = *pgref;
  // 自引用与 PG 引用一起保留到管线收尾，保护协程借用的对象。
  IRef ref = this;
  return interruptor::with_interruption([this, &pg] {
    return with_pg_interruptible(pg);
  }, [](std::exception_ptr) {
    // 区间变化或 PG 停止时结束本次通知，不在这里重新排队。
    return seastar::now();
  }, pgref, pgref->get_osdmap_epoch()).finally(
    [FNAME, this, ref=std::move(ref), pgref=std::move(pgref)]() mutable {
      DEBUGDPP("exit", *pgref, *this);
      // 无论处理结果如何都完成当前阶段，续体持有两个引用直到等待结束。
      return handle.complete(
      ).then([ref=std::move(ref), pgref=std::move(pgref)] {});
    });
}

}
