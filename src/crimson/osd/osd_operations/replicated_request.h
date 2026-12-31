// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/net/Connection.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDRepOp.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 在目标副本上执行主副本发来的复制事务，并沿原连接回送确认。
class RepRequest final :
    public PhasedOperationT<RepRequest>,
    public RemoteOperation {
public:
  // 分派器用复制写类型区分各核的请求计数。
  static constexpr OperationTypeCode type = OperationTypeCode::replicated_request;
  // 把接收连接和分段解码的复制消息一并交给操作。
  RepRequest(crimson::net::ConnectionRef&&, Ref<MOSDRepOp>&&);

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 复制写依赖已存在的 PG，不能凭一条事务创建它。
  static constexpr bool can_create() { return false; }
  // 消息指定的是接收端 PG 分片，用它定位执行核。
  spg_t get_pgid() const {
    return req->get_spg();
  }
  // 跨核时先结束源核阶段，目标核再使用同一操作进入 PG 管线。
  PipelineHandle &get_handle() { return handle; }
  // 目标 PG 至少要看到此版本的映射才能检查请求。
  epoch_t get_epoch() const { return req->get_min_epoch(); }
  // 保留发送时的映射版本，供判断消息是否过期。
  epoch_t get_epoch_sent_at() const {
    return req->get_map_epoch();
  }

  // 声明复制写的连接队列，活动 PG 快速分派跳过该队列。
  ConnectionPipeline &get_connection_pipeline();

  // 提供分片级复制队列，快速入口无需等待建 PG。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 按序发起事务，允许多笔事务并发等待持久化，再按序回包。
  interruptible_future<> with_pg_interruptible(
    Ref<PG> pg);

  // 绑定目标 PG 的中断条件，并负责所有退出路径的管线收尾。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 记录可跟踪的等待点，区分提交前排队、等待持久化和回包排队。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGRepopPipeline::Process::BlockingEvent,
    PGRepopPipeline::WaitCommit::BlockingEvent,
    PGRepopPipeline::SendReply::BlockingEvent,
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent
  > tracking_events;

private:
  // 从目标 PG 取出各次阶段切换共用的复制管线。
  PGRepopPipeline &repop_pipeline(PG &pg);

  // 只跟踪本请求当前占用的阶段，管线本身归 PG 所有。
  PipelineHandle handle;
  // 延迟解码的事务和日志由消息引用保活。
  Ref<MOSDRepOp> req;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::RepRequest> : fmt::ostream_formatter {};
#endif
