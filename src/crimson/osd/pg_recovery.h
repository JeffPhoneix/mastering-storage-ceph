// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "crimson/osd/backfill_state.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg_recovery_listener.h"
#include "crimson/osd/scheduler/scheduler.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/recovery_backend.h"

#include "osd/object_state.h"

class MOSDPGBackfillRemove;

namespace crimson::osd {
class UrgentRecovery;
class PglogBasedRecovery;
class PGBackend;

// 协调日志恢复批次，并把回填状态机的动作交给分片服务和恢复后端。
class PGRecovery : public crimson::osd::BackfillState::BackfillListener {
public:
  // 让恢复续接遵循 PG 区间变化和停止条件。
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  // 与恢复后端共用可中断的 future，便于组合对象任务。
  template <typename T = void>
  using interruptible_future = RecoveryBackend::interruptible_future<T>;
  // 借用宿主提供的接口，恢复期间宿主须保持有效。
  PGRecovery(PGRecoveryListener* pg) : pg(pg) {}
  // 成员随调度器析构，异步工作的停止由外层协调。
  virtual ~PGRecovery() {}
  // 登记一个按 PG 日志循环推进的后台操作。
  void start_pglogbased_recovery();

  // 在本批名额内先补主副本再补其他副本，返回是否结束循环。
  interruptible_future<seastar::stop_iteration> start_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    crimson::osd::PglogBasedRecovery &recover_op,
    size_t max_to_start);
  // 新一轮激活完成时丢弃先前的回填状态和预留名额。
  void on_activate_complete();
  // 获准回填后启动新状态机或恢复暂停的状态机。
  void on_backfill_reserved();
  // 迁移源暂停通知目前仅保留入口。
  void on_pool_migration_source_suspended();
  // 迁移源获得预留资源后尚无执行逻辑。
  void on_pool_migration_source_reserved();
  // 迁移目标暂停时可传入空间不足标志，当前实现未使用。
  void on_pool_migration_target_suspended(bool toofull);
  // 迁移目标获准执行的回调尚未实现。
  void on_pool_migration_target_reserved();
  // 向存活的回填状态机转交后端返回的事件。
  void dispatch_backfill_event(
    boost::intrusive_ptr<const boost::statechart::event_base> evt);
  // 每个目标完成时扣减剩余目标数，最后一个触发完成事件。
  void backfill_target_finished() {
    backfill_state->backfill_target_done();
  }

  // 此接口立即就绪，本身不等待后端任务排空。
  seastar::future<> stop() { return seastar::now(); }
  // PG 恢复干净状态后释放回填资源。
  void on_pg_clean();
  // 为指定副本组登记缺失版本并异步推送对象。
  void enqueue_push(
    const hobject_t& obj,
    const eversion_t& v,
    const std::vector<pg_shard_t> &peers) final;
  // 区间变化时撤销当前回填状态。
  void cancel_backfill();  // called from PG::on_change()
private:
  // 非拥有指针用于回查 PG 当前角色和恢复资源。
  PGRecoveryListener* pg;
  // 从本地缺失表选择任务，将等待结果追加到批次并返回占用数。
  size_t start_primary_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    size_t max_to_start,
    std::vector<interruptible_future<>> *out);
  // 用剩余名额处理对端缺失，复用在途等待也计入本批。
  size_t start_replica_recovery_ops(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    size_t max_to_start,
    std::vector<interruptible_future<>> *out);

  // 沿用宿主对副本恢复顺序的选择。
  std::vector<pg_shard_t> get_replica_recovery_order() const {
    return pg->get_replica_recovery_order();
  }
  // 向后端取得特定对象版本的临时恢复标识。
  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version);
  // 合并同对象的恢复，布尔参数控制数据恢复是否另取限流名额。
  RecoveryBackend::interruptible_future<> recover_missing(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI&,
    const hobject_t &soid,
    eversion_t need,
    bool with_throttle);
  // 把缺失的删除版本传播给副本。
  RecoveryBackend::interruptible_future<> prep_object_replica_deletes(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
    const hobject_t& soid,
    eversion_t need);
  // 为需要数据的副本安排受限流的对象恢复。
  RecoveryBackend::interruptible_future<> prep_object_replica_pushes(
    RecoveryBackend::RecoveryBlockingEvent::TriggerI& trigger,
    const hobject_t& soid,
    eversion_t need);

  // 在调用方的事务中更新本地恢复记录，修复标志默认关闭。
  RecoveryBackend::interruptible_future<> on_local_recover(
    const hobject_t& soid,
    const ObjectRecoveryInfo& recovery_info,
    bool is_delete,
    ceph::os::Transaction& t,
    bool is_repair = false);
  // 对象整体恢复后统一发布统计并结束在途等待。
  void on_global_recover (
    const hobject_t& soid,
    const object_stat_sum_t& stat_diff,
    bool is_delete);
  // 将失败来源中的远端分片重新标为缺少指定版本。
  void on_failed_recover(
    const std::set<pg_shard_t>& from,
    const hobject_t& soid,
    const eversion_t& v);
  // 单个副本确认后按实际恢复版本更新其进度。
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info);
  // 提交回调以先前记录的纪元判断能否推进磁盘完成版本。
  void _committed_pushed_object(epoch_t epoch,
				eversion_t last_complete);
  // 允许后端在传输和提交完成时调用私有恢复回调。
  friend class RecoveryBackend;
  // 复制后端可分别通知本地、对端及整体恢复结果。
  friend class ReplicatedRecoveryBackend;
  // 紧急恢复可直接请求补齐阻塞客户端的对象。
  friend class crimson::osd::UrgentRecovery;

  // 优先移交重试已取得的名额，否则异步申请恢复名额。
  interruptible_future<OperationThrottler::ThrottleReleaser>
  get_backfill_throttle();

  // 持有限流名额直到后端对象操作结束。
  interruptible_future<> recover_object_with_throttle(
    hobject_t soid,
    eversion_t need);

  // 从给定对象位置扫描主副本，并把结果送回状态机。
  interruptible_future<> do_request_primary_scan(hobject_t begin);
  // 向指定对端请求区间摘要，等待回复期间保留其名额。
  interruptible_future<> do_request_replica_scan(
    pg_shard_t target,
    hobject_t begin,
    hobject_t end);

  // 紧急路径可直接委托后端，无需再走这里的限流包装。
  interruptible_future<> recover_object(
    const hobject_t &soid,
    eversion_t need) {
    // 在当前 PG 上定位负责传输的恢复后端。
    auto backend = pg->get_recovery_backend();
    assert(backend);
    // 将所需版本传给后端，由其判定是否先拉取再推送。
    return backend->recover_object(soid, need);
  }

  // 等到可用名额后保留它并通知回填状态机。
  interruptible_future<> do_request_budget_retry();

  // backfill begin
  // 首次获得回填许可才创建，暂停时保留进度。
  std::unique_ptr<crimson::osd::BackfillState> backfill_state;
  // 按目标分片累积待发送的批量删除消息。
  std::map<pg_shard_t,
           MURef<MOSDPGBackfillRemove>> backfill_drop_requests;
  // 每个扫描目标持有一份限流凭据，收到摘要或重置时释放。
  std::map<pg_shard_t,
           OperationThrottler::ThrottleReleaser> replica_scan_throttle_releasers;
  // 重试取得的名额暂存在这里，供下一次扫描或推送接手。
  std::optional<OperationThrottler::ThrottleReleaser> budget_retry_releaser;
  // 此处仅声明按事件启动回填的模板，实际预留回调直接驱动状态机。
  template <class EventT>
  void start_backfill_recovery(
    const EventT& evt);
  // 通知状态机暂停，保留后续恢复所需的上下文。
  void backfill_suspended();
  // 从同步监听接口发起异步对端扫描。
  void request_replica_scan(
    const pg_shard_t& target,
    const hobject_t& begin,
    const hobject_t& end) final;
  // 从指定起点发起本地主副本扫描。
  void request_primary_scan(
    const hobject_t& begin) final;
  // 把目标上多余的对象和版本加入待删除批次。
  void enqueue_drop(
    const pg_shard_t& target,
    const hobject_t& obj,
    const eversion_t& v) final;
  // 向仍缺少删除版本的对端发送带回执跟踪的恢复删除。
  void send_recovery_deletes(
    const hobject_t& obj,
    const std::vector<pg_shard_t>& peers) final;
  // 发出已积累的各目标删除批次并清空队列。
  void maybe_flush() final;
  // 只向回填边界落后的目标通告进度或完成。
  void update_peers_last_backfill(
    const hobject_t& new_last_backfill) final;
  // 查询已有预留或当前可用容量，不主动等待。
  bool budget_available() const final;
  // 无法继续入队时至多启动一个名额等待。
  void request_budget_retry() final;

  // 将恢复事件包装成带当前纪元的对等事件，延迟以秒计。
  template <typename T>
  void start_peering_event_operation_listener(T &&evt, float delay = 0);
  // 通知对等状态机回填阶段完成。
  void backfilled() final;
  // 日志恢复完成后请求转入回填。
  void request_backfill();
  // 无需回填时报告副本恢复完成。
  void all_replicas_recovered();
  // 释放扫描和重试名额并销毁回填状态机。
  void reset_backfill_state();  // common reset logic

  // 允许回填适配层访问恢复调度器内部状态。
  friend crimson::osd::BackfillState::PGFacade;
  // 宿主 PG 可直接驱动暂停等生命周期回调。
  friend crimson::osd::PG;
  // 仅表示已有名额申请在等待，取得后的名额由可选凭据保存。
  bool budget_retry_in_flight = false;
  // backfill end
};

}
