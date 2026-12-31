// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <variant>

#include "crimson/net/Connection.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/pg_map.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"


namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 统一承接纠删码分片读写及其回执，定位 PG 后再按实际消息分派。
class ECRepRequest final : public PhasedOperationT<ECRepRequest> {
public:
  // 四类消息共用同一个分片操作登记类别。
  static constexpr OperationTypeCode type = OperationTypeCode::ecrep_request;

  // 接管接收核连接并保留具体消息类型，供后续访问器选择分支。
  template <class MessageRefT>
  ECRepRequest(crimson::net::ConnectionRef&& conn,
               MessageRefT &&req)
    : l_conn{std::move(conn)},
      req{std::forward<MessageRefT>(req)}
  {}

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 纠删码子操作不能凭消息创建 PG。
  static constexpr bool can_create() { return false; }
  // 从当前消息读取带分片号的目标 PG，作为执行核映射的键。
  spg_t get_pgid() const {
    return std::visit([] (const auto& concrete_req) {
      return concrete_req->get_spg();
    }, req);
  }
  // 用最低映射版本决定调度时需要等待到哪里。
  epoch_t get_epoch() const {
    return std::visit([] (const auto& concrete_req) {
      return concrete_req->get_min_epoch();
    }, req);
  }

  // 单独保留发送方所用映射版本，可能高于最低要求。
  epoch_t get_epoch_sent_at() const {
    return std::visit([] (const auto& concrete_req) {
      return concrete_req->get_map_epoch();
    }, req);
  }

  // 调度器在移交操作前通过句柄退出来源阶段。
  PipelineHandle &get_handle() { return handle; }

  // 接收侧与复制请求共用连接流水线。
  ConnectionPipeline &get_connection_pipeline();

  // 保留复制队列接口，当前调度器对不可创建 PG 的子操作直接查找或按 PG 排队。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 连接转换前才能直接访问接收核上的本地引用。
  crimson::net::Connection &get_local_connection() {
    assert(l_conn);
    assert(!r_conn);
    return *l_conn;
  };

  // 转换后通过跨核引用访问连接，原本地引用必须已经清空。
  crimson::net::Connection &get_foreign_connection() {
    assert(r_conn);
    assert(!l_conn);
    return *r_conn;
  };

  // 来源核交出本地引用，即使目标恰好同核也采用同一转换协议。
  crimson::net::ConnectionFFRef prepare_remote_submission() {
    assert(l_conn);
    assert(!r_conn);
    // 外层包装使底层引用可回到所属核释放。
    auto ret = seastar::make_foreign(std::move(l_conn));
    // 清空来源槽，防止继续从本地入口取连接。
    l_conn.reset();
    return ret;
  }
  // 在目标核建立可共享的跨核连接引用。
  void finish_remote_submission(crimson::net::ConnectionFFRef conn) {
    assert(conn);
    assert(!l_conn);
    assert(!r_conn);
    // 转换只安装一次，不能覆盖先前持有的连接。
    r_conn = make_local_shared_foreign(std::move(conn));
  }

  // 在目标 PG 上建立区间中断边界并负责阶段收尾。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 注册定位和复制各阶段的等待点，只有写请求走完整提交路径。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGRepopPipeline::Process::BlockingEvent,
    PGRepopPipeline::WaitCommit::BlockingEvent,
    PGRepopPipeline::SendReply::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent
  > tracking_events;

private:
  // 移交前由接收核持有的连接。
  crimson::net::ConnectionRef l_conn;
  // 移交后由执行核持有的连接包装。
  crimson::net::ConnectionXcoreRef r_conn;
  // must be after `conn` to ensure the ConnectionPipeline's is alive
  // 先销毁阶段句柄，再释放提供连接阶段的引用。
  PipelineHandle handle;
  // 每次只保存一种请求或回执，避免依赖外部类型标签分派。
  std::variant<
    Ref<MOSDECSubOpWrite>,
    Ref<MOSDECSubOpWriteReply>,
    Ref<MOSDECSubOpRead>,
    Ref<MOSDECSubOpReadReply>
  > req;
  // 区分需要叶级配额的请求和必须直接推进的回执。
  interruptible_future<> with_pg_interruptible(
    ShardServices &shard_services,
    Ref<PG> pg,
    ECBackend *ec_backend);
  // 写子操作需要独立维持日志顺序与回复顺序。
  interruptible_future<> with_write(
    ShardServices &shard_services,
    Ref<PG> pg,
    Ref<MOSDECSubOpWrite> m);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::ECRepRequest> : fmt::ostream_formatter {};
#endif
