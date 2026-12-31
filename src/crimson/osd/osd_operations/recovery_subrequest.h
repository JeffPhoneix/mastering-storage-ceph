// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_op_util.h"
#include "crimson/net/Connection.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDFastDispatchOp.h"

namespace crimson::osd {

class PG;

// 把恢复数据、控制消息和应答分派给目标 PG 的恢复后端。
class RecoverySubRequest final :
    public PhasedOperationT<RecoverySubRequest>,
    public RemoteOperation {
public:
  // 按恢复子请求单独统计各核的操作。
  static constexpr OperationTypeCode type =
    OperationTypeCode::background_recovery_sub;

  // 接管连接并保留通用消息引用，具体类型留给后端分派。
  RecoverySubRequest(
    crimson::net::ConnectionRef conn,
    Ref<MOSDFastDispatchOp>&& m)
    : RemoteOperation(std::move(conn)), m(m) {}

  void print(std::ostream& out) const final
  {
    out << *m;
  }

  void dump_detail(Formatter *f) const final
  {
  }

  // 恢复依赖现有 PG，快速入口在目标消失时丢弃消息。
  static constexpr bool can_create() { return false; }
  // 根据消息中的目标 PG 分片选择执行核。
  spg_t get_pgid() const {
    return m->get_spg();
  }
  // 跨核分派和 PG 内排序共用本次操作的阶段句柄。
  PipelineHandle &get_handle() { return handle; }
  // 暴露消息的最低映射版本，活动 PG 入口不另等连接映射门。
  epoch_t get_epoch() const { return m->get_min_epoch(); }
  // 发送时的映射版本可与最低版本不同。
  epoch_t get_epoch_sent_at() const {
    return m->get_map_epoch();
  }

  // 提供连接的对等协商队列，快速入口跳过此阶段。
  ConnectionPipeline &get_connection_pipeline();

  // 返回分片上的对等协商队列，当前恢复入口直接查已有 PG。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 用接收 PG 的当前区间限定恢复工作并统一退出阶段。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 预留恢复消息的等待事件，其中副本推送和删除才进入复制排序阶段。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    PGRepopPipeline::Process::BlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent,
    CompletionEvent
  > tracking_events;

private:
  // must be after `conn` to ensure the ConnectionPipeline's is alive
  // 连接比阶段句柄后析构，以便退出时仍能访问连接管线。
  PipelineHandle handle;
  // 调度和后端分派都读取这条消息的类型。
  Ref<MOSDFastDispatchOp> m;
  // 按角色和消息类型决定是否排序及申请调度额度。
  interruptible_future<> with_pg_interruptible(
    ShardServices &shard_services, Ref<PG> pgref);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::RecoverySubRequest> : fmt::ostream_formatter {};
#endif
