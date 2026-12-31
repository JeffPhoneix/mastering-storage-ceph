// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/net/Connection.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/pg_map.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDPGUpdateLogMissing.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 承接主分片发来的日志和缺失集更新，与复制写共用日志顺序。
class LogMissingRequest final :
    public PhasedOperationT<LogMissingRequest>,
    public RemoteOperation {
public:
  // 作为日志更新请求登记，和返回主分片的确认消息区分。
  static constexpr OperationTypeCode type = OperationTypeCode::logmissing_request;
  // 接管接收连接和待追加的日志消息。
  LogMissingRequest(crimson::net::ConnectionRef&&, Ref<MOSDPGUpdateLogMissing>&&);

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 日志增量只能应用于已有 PG。
  static constexpr bool can_create() { return false; }
  // 按消息指定的目标分片查找执行核。
  spg_t get_pgid() const {
    return req->get_spg();
  }
  // 复制流水线使用此句柄保持阶段位置。
  PipelineHandle &get_handle() { return handle; }
  // 消息最低版本也是副本实际应用日志前的等待门槛。
  epoch_t get_epoch() const { return req->get_min_epoch(); }
  // 发送方映射版本用于识别旧区间的复制操作。
  epoch_t get_epoch_sent_at() const {
    return req->get_map_epoch();
  }

  // 提供接收连接上的复制请求队列接口。
  ConnectionPipeline &get_connection_pipeline();

  // 提供执行核上的复制请求队列接口。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 快速分派找到已有 PG 后才进入此中断边界。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 提供调度与日志处理的等待事件，其中 PG 映射门由更新路径显式等待。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGRepopPipeline::Process::BlockingEvent,
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent
  > tracking_events;

private:
  // 与普通复制操作共享同一 PG 的日志处理阶段。
  PGRepopPipeline &repop_pipeline(PG &pg);

  // must be after `conn` to ensure the ConnectionPipeline's is alive
  // 持有阶段位置直至更新完成或中断清理。
  PipelineHandle handle;
  // 保留日志条目、发送版本和用于回复的事务号。
  Ref<MOSDPGUpdateLogMissing> req;
  // 在有序阶段内等映射、判旧、获取容量并提交更新。
  interruptible_future<> with_pg_interruptible(ShardServices &shard_services, Ref<PG> pg);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::LogMissingRequest> : fmt::ostream_formatter {};
#endif
