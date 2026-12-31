// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <seastar/core/future.hh>

#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "osd/osd_types.h"
#include "osd/PGPeeringEvent.h"
#include "osd/PeeringState.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class OSD;
class ShardServices;
class PG;

// 远端消息和本地事件共用映射等待、状态机处理和上下文收尾。
template <class T>
class PeeringEvent : public PhasedOperationT<T> {
  // 通过具体类型取得各自持有的阶段句柄。
  T* that() {
    return static_cast<T*>(this);
  }
  // 只读访问时保持派生事件的常量限定。
  const T* that() const {
    return static_cast<const T*>(this);
  }

public:
  // 两种来源都登记为对等协商操作。
  static constexpr OperationTypeCode type = OperationTypeCode::peering_event;

protected:
  // 选取与映射推进共享的 PG 独占处理阶段。
  PGPeeringPipeline &peering_pp(PG &pg);

  // 收集本次状态机转换产生的事务和待发送消息。
  PeeringCtx ctx;
  // 事件来源包含 OSD 编号及其 PG 分片号。
  pg_shard_t from;
  // 即使目标 PG 缺席，也保留构造空查询回复所需的标识。
  spg_t pgid;
  // 本地事件开始前延迟的秒数，零表示立即进入处理链。
  float delay = 0;
  // 事件携带发送和请求版本以及可选的创建信息。
  PGPeeringEvent evt;

  // 发送版本用作等待映射及中断判断的基准。
  epoch_t get_epoch_sent_at() const {
    return evt.get_epoch_sent();
  }

  // 返回发起对等协商的分片身份。
  const pg_shard_t get_from() const {
    return from;
  }

  // 取得事件目标，无需先解引用 PG。
  const spg_t get_pgid() const {
    return pgid;
  }

  // 借用原事件供缺席路径判断是否需要应答查询。
  const PGPeeringEvent &get_event() const {
    return evt;
  }

  // 默认丢弃没有目标的事件，远端查询可覆盖此行为。
  virtual void on_pg_absent(ShardServices &);

  // 有 PG 时由它接手状态机生成的上下文。
  virtual typename PeeringEvent::template interruptible_future<>
  complete_rctx(ShardServices &, Ref<PG>);

  // 默认没有缺席回复，远端实现会发送已排入上下文的消息。
  virtual seastar::future<> complete_rctx_no_pg(
    ShardServices &shard_services
  ) { return seastar::now();}

public:
  // 将事件参数转交给状态机事件对象，默认没有启动延迟。
  template <typename... Args>
  PeeringEvent(
    const pg_shard_t &from, const spg_t &pgid,
    Args&&... args) :
    from(from),
    pgid(pgid),
    evt(std::forward<Args>(args)...)
  {}
  // 保留本地定时事件的等待时间，其余参数仍构造原事件。
  template <typename... Args>
  PeeringEvent(
    const pg_shard_t &from, const spg_t &pgid,
    float delay, Args&&... args) :
    from(from),
    pgid(pgid),
    delay(delay),
    evt(std::forward<Args>(args)...)
  {}

  // 是否依赖实体 PG 由具体事件声明，和是否携带创建信息分开。
  bool requires_pg() const final {
    return evt.requires_pg;
  }

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;
  // 接受可能为空的 PG，分别执行缺席处理或有序状态机转换。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);
};

// 远端事件需从接收连接转交到目标 PG 所在分片。
class RemotePeeringEvent :
    public PeeringEvent<RemotePeeringEvent>,
    public RemoteOperation {
protected:
  // must be after conn due to ConnectionPipeline's life-time
  // 在连接仍有效时退出连接阶段，再衔接 PG 阶段。
  PipelineHandle handle;

  // 目标不存在时仍为查询构造空日志或空通知。
  void on_pg_absent(ShardServices &) final;
  // 根据是否有 PG 选择完整上下文提交或仅发送消息。
  PeeringEvent::interruptible_future<> complete_rctx(
    ShardServices &shard_services,
    Ref<PG> pg) override;
  // 缺席分支直接调用此接口，无需建立 PG 中断条件。
  seastar::future<> complete_rctx_no_pg(
    ShardServices &shard_services
  ) override;

public:
  // 把事件参数和连接分别移交给事件基类与远程操作基类。
  template <typename... Args>
  RemotePeeringEvent(crimson::net::ConnectionRef conn, Args&&... args) :
    PeeringEvent(std::forward<Args>(args)...),
    RemoteOperation(std::move(conn))
  {}

  // 远端路径还会经过连接排队、分片定位及可能的创建等待。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    PGPeeringPipeline::AwaitMap::BlockingEvent,
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
    PGPeeringPipeline::Process::BlockingEvent,
    CompletionEvent
  > tracking_events;

  // 允许调度器检查创建信息，具体消息未必要求创建。
  static constexpr bool can_create() { return true; }
  // 创建信息只能移交一次，空指针使服务仅查现有 PG。
  auto get_create_info() { return std::move(evt.create_info); }
  // 用事件目标定位 PG 执行核。
  spg_t get_pgid() const {
    return pgid;
  }
  // 供分片调度器及公共处理链操作同一阶段句柄。
  PipelineHandle &get_handle() { return handle; }
  // 远端事件等待发送版本，不能改用查询发起版本。
  epoch_t get_epoch() const { return evt.get_epoch_sent(); }

  // 在来源核取得对等协商专用连接队列。
  ConnectionPipeline &get_connection_pipeline();

  // 在执行核取得对等协商的分片队列。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);
};

// 本地事件已经绑定 PG，跳过网络接收及跨核查找。
class LocalPeeringEvent final : public PeeringEvent<LocalPeeringEvent> {
protected:
  // 持有 PG 直至延迟与事件处理结束。
  Ref<PG> pg;
  // 保存本地事件的映射等待和处理阶段位置。
  PipelineHandle handle;

public:
  // 将本地目标引用与描述状态机转换的事件一并保留。
  template <typename... Args>
  LocalPeeringEvent(Ref<PG> pg, Args&&... args) :
    PeeringEvent(std::forward<Args>(args)...),
    pg(pg)
  {}

  // 可选延迟结束后直接进入公共 PG 处理入口。
  seastar::future<> start();
  // 成员按逆序释放，阶段句柄先于 PG 引用销毁。
  virtual ~LocalPeeringEvent();

  // 公共事件处理通过此句柄退出本地排队阶段。
  PipelineHandle &get_handle() { return handle; }

  // 本地路径只需跟踪 PG 映射等待和状态机处理。
  std::tuple<
    StartEvent,
    PGPeeringPipeline::AwaitMap::BlockingEvent,
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
    PGPeeringPipeline::Process::BlockingEvent,
    CompletionEvent
  > tracking_events;
};


}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::LocalPeeringEvent> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::osd::RemotePeeringEvent> : fmt::ostream_formatter {};
template <class T> struct fmt::formatter<crimson::osd::PeeringEvent<T>> : fmt::ostream_formatter {};
#endif
