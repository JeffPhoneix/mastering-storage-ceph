// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/net/Connection.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/pg_map.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 在主分片核对日志更新回执，推进对应事务的等待集合。
class LogMissingRequestReply final :
    public PhasedOperationT<LogMissingRequestReply>,
    public RemoteOperation {
public:
  // 单独登记回执类别，避免和副本更新请求混淆。
  static constexpr OperationTypeCode type = OperationTypeCode::logmissing_request_reply;
  // 接管回执和来源连接以供分片移交。
  LogMissingRequestReply(crimson::net::ConnectionRef&&, Ref<MOSDPGUpdateLogMissingReply>&&);

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 已删除的 PG 不会因迟到的回执而重建。
  static constexpr bool can_create() { return false; }
  // 目标为接收回执的主分片，用于定位执行核。
  spg_t get_pgid() const {
    return req->get_spg();
  }
  // 返回操作自己的阶段句柄，供结束时清理。
  PipelineHandle &get_handle() { return handle; }
  // 返回原更新要求的最低映射版本。
  epoch_t get_epoch() const { return req->get_min_epoch(); }
  // 回执沿用原更新的映射版本，不能据此推断副本回复时已推进到哪个版本。
  epoch_t get_epoch_sent_at() const {
    return req->get_map_epoch();
  }

  // 提供与复制请求一致的连接流水线接口。
  ConnectionPipeline &get_connection_pipeline();

  // 提供目标核的复制消息流水线接口。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 已有 PG 的快速入口直接交给事务等待表处理。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 只声明定位阶段的等待事件，回执不进入日志写入阶段。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent
  > tracking_events;

private:
  // must be after `conn` to ensure the ConnectionPipeline's is alive
  // 在连接引用释放前结束尚未退出的阶段。
  PipelineHandle handle;
  // 保存事务号、回复分片和对端落盘进度。
  Ref<MOSDPGUpdateLogMissingReply> req;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::LogMissingRequestReply> : fmt::ostream_formatter {};
#endif
