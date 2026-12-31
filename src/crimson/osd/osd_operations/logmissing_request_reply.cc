// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "logmissing_request_reply.h"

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

namespace crimson::osd {

// 保留副本回执，连接由远程操作基类负责移交。
LogMissingRequestReply::LogMissingRequestReply(
  crimson::net::ConnectionRef&& conn,
  Ref<MOSDPGUpdateLogMissingReply> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void LogMissingRequestReply::print(std::ostream& os) const
{
  os << "LogMissingRequestReply("
     << "from=" << req->from
     << " req=" << *req
     << ")";
}

void LogMissingRequestReply::dump_detail(Formatter *f) const
{
  f->open_object_section("LogMissingRequestReply");
  f->dump_stream("rep_tid") << req->get_tid();
  f->dump_stream("pgid") << req->get_spg();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->dump_stream("from") << req->from;
  f->close_section();
}

// 通用接口提供复制连接队列，快速入口无需重走连接排队。
ConnectionPipeline &LogMissingRequestReply::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).replicated_request_conn_pipeline;
}

// 返回目标核服务维护的复制请求队列。
PerShardPipeline &LogMissingRequestReply::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// 在主分片直接推进等待集合，不申请更新请求持有的叶级槽位。
seastar::future<> LogMissingRequestReply::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  logger().debug("{}: LogMissingRequestReply::with_pg", *this);

  // 确保异步等待及清理期间仍可访问回执和句柄。
  IRef ref = this;
  // 以收到回执时目标 PG 的映射版本监测区间变化。
  return interruptor::with_interruption([this, pg] {
    // PG 只移除仍在等待的来源，非零落盘版本才更新对端进度。
    // 若远端先回齐，集合还留着本地项，由主分片的 complete_error_log 收尾。
    // 事务仍在表中时重复来源只记错，找不到事务号则触发致命错误。
    return pg->do_update_log_missing_reply(req
    ).then_interruptible([this] {
      logger().debug("{}: complete", *this);
      // 本回执处理完即可结束自身阶段，无需等待其他副本。
      return handle.complete();
    });
  // 区间变化或停机时停止处理该回执。
  }, [](std::exception_ptr) {
    return seastar::now();
  }, pg, pg->get_osdmap_epoch()).finally([this, ref=std::move(ref)] {
    logger().debug("{}: exit", *this);
    // 在最终清理中退出中断路径可能遗留的阶段。
    handle.exit();
  });
}

}
