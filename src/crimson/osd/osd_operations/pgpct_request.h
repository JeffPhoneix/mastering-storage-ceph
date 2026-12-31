// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/net/Connection.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/pg_map.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDPGPCT.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 接收主副本单独通告的 PG 提交版本，按目标 PG 所在核分派。
class PGPCTRequest final :
    public PhasedOperationT<PGPCTRequest>,
    public RemoteOperation {
public:
  // 分片按此类型统计提交版本通知的本地和跨核执行次数。
  static constexpr OperationTypeCode type = OperationTypeCode::pgpct_request;
  // 接管收到通知的连接和消息，供跨核移交。
  PGPCTRequest(crimson::net::ConnectionRef&&, Ref<MOSDPGPCT>&&);

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 通知不能创建 PG，快速分派找不到目标时直接结束。
  static constexpr bool can_create() { return false; }
  // 用消息中的完整 PG 分片标识查找执行核。
  spg_t get_pgid() const {
    return req->get_spg();
  }
  // 跨核提交前由分派器完成源核上的阶段。
  PipelineHandle &get_handle() { return handle; }
  // 最低映射版本也是目标 PG 等待的门槛。
  epoch_t get_epoch() const { return req->get_min_epoch(); }
  // 发送方的映射版本与最低要求分开保留。
  epoch_t get_epoch_sent_at() const { return req->get_map_epoch(); }

  // 提供连接上的客户端请求管线，当前快速入口跳过连接排队。
  ConnectionPipeline &get_connection_pipeline();

  // 按接口返回复制请求管线，快速入口直接查找已有 PG。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 目标核在持有 PG 引用期间执行通知并收尾。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 在可中断的复制处理阶段等待映射并更新提交版本。
  interruptible_future<> with_pg_interruptible(
    PG& pg);

  // 为阶段跟踪预留事件槽，实际经过的阶段由分派入口决定。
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
  // must be after `conn` to ensure the ConnectionPipeline is alive
  // 记录当前阶段，析构时连接仍须存活。
  PipelineHandle handle;
  // 保留提交版本和最低映射版本，直到目标核处理完通知。
  Ref<MOSDPGPCT> req;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PGPCTRequest> : fmt::ostream_formatter {};
#endif
