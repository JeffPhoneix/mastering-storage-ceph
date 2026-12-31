// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "replicated_request_reply.h"

#include "common/Formatter.h"

#include "crimson/osd/pg.h"
#include "crimson/osd/replicated_backend.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// 让确认消息和连接随操作一起移交给主副本所在核。
ReplicatedRequestReply::ReplicatedRequestReply(
  crimson::net::ConnectionRef&& conn,
  Ref<MOSDRepOpReply> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void ReplicatedRequestReply::print(std::ostream& os) const
{
  os << "ReplicatedRequestReply("
     << " req=" << *req
     << ")";
}

void ReplicatedRequestReply::dump_detail(Formatter *f) const
{
  f->open_object_section("ReplicatedRequestReply");
  f->dump_stream("pgid") << req->get_spg();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->close_section();
}

// 在已有 PG 上同步登记一条复制确认。
seastar::future<> ReplicatedRequestReply::with_pg(
  ShardServices &shard_services, Ref<PG> pgref)
{
  LOG_PREFIX(ReplicatedRequestReply::with_pg);
  DEBUGDPP("{}", *pgref, *this);
  // 路由完成后补解码来源和落盘进度等应答字段。
  req->finish_decode();
  // PG 先过滤过期消息，复制后端再按事务号和来源分片匹配，未命中就返回。
  pgref->handle_rep_op_reply(*req);
  // 此处只结束消息分派，主副本本地提交和对端确认都计入后端的待完成数。
  return seastar::now();
}

}
