// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <optional>

#include <seastar/core/future.hh>

#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/shard_services.h"


#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGScan.h"
#include "osd/ECCommon.h"
#include "osd/recovery_types.h"
#include "osd/osd_types.h"

class PGBackend;

namespace crimson::osd {
class PG;

// 以 Crimson 的 PG 恢复接口驱动共享纠删码恢复状态机。
class ECRecoveryBackend : public crimson::osd::RecoveryBackend,
			  private ECCommon::RecoveryBackend {
public:
  // 借用同一 PG 的存储集合和纠删码后端，复用其读流水线。
  ECRecoveryBackend(crimson::osd::PG& pg,
		    crimson::osd::ShardServices& shard_services,
		    crimson::os::CollectionRef coll,
		    ECBackend* backend);

  // 按消息类型分派推送与确认，其他类型交回通用恢复后端。
  interruptible_future<> handle_recovery_op(
    Ref<MOSDFastDispatchOp> m,
    crimson::net::ConnectionXcoreRef conn) final;

  // 启动指定版本的对象恢复，最终完成由恢复等待者另行通知。
  interruptible_future<> recover_object(
    const hobject_t& soid,
    eversion_t need) final;

  // 停止钩子立即就绪，此处没有等待推送应答。
  seastar::future<> on_stop() final {
    return seastar::now();
  }

  // 顺序接收一批推送，等待各自的本地恢复回调后再派发。
  interruptible_future<> handle_push(
    Ref<MOSDPGPush> m);

  /// The on_local_recover() of the current push, which handle_push() waits for.
  // PG 将当前推送触发的异步工作交回接收协程。
  void add_local_recover(interruptible_future<>&& f) {
    // 单个推送只允许登记一个尚未取走的等待项。
    ceph_assert(!local_recover);
    local_recover.emplace(std::move(f));
  }

private:
  // 空值表示当前没有待接管的本地恢复任务。
  std::optional<interruptible_future<>> local_recover;

  // 将共享状态机的同步提交入口转给后台协程。
  void commit_txn_send_replies(
    ceph::os::Transaction&& txn,
    std::map<int, MOSDPGPushReply*> replies) override;
  // 按值持有事务及按目标节点分组的回复，直到提交后分发。
  seastar::future<> do_commit_txn_send_replies(
    ceph::os::Transaction txn,
    std::map<int, MOSDPGPushReply*> replies);

  // 从恢复操作收集的属性重建已分配的对象上下文。
  void maybe_load_obc(
    const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
    RecoveryOp &op) final;

  // 逐对象核销来源分片的确认并派发后续工作。
  interruptible_future<> handle_push_reply(
    Ref<MOSDPGPushReply> m);
};

} // namespace crimson::osd
