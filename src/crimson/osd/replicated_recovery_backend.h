// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/common/interruptible_future.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/object_metadata_helper.h"

#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "os/ObjectStore.h"

namespace crimson::osd {

// 复制池通过拉取补齐本机，再按缺失记录向其他成员分块推送。
class ReplicatedRecoveryBackend : public RecoveryBackend {
public:
  // 恢复读写与当前 PG 的正常对象操作使用同一个存储索引。
  ReplicatedRecoveryBackend(crimson::osd::PG& pg,
			    crimson::osd::ShardServices& shard_services,
			    crimson::os::CollectionRef coll,
			    PGBackend* backend);
  // 检查消息时效并按 PG 角色解释推送，通用消息交给基类。
  interruptible_future<> handle_recovery_op(
    Ref<MOSDFastDispatchOp> m,
    crimson::net::ConnectionXcoreRef conn) final;

  // 调用者先登记对象，正常路径串联拉取和推送，加载错误被忽略时不会通知全局完成。
  interruptible_future<> recover_object(
    const hobject_t& soid,
    eversion_t need) final;

protected:
  // 作为数据源逐项响应拉取请求，找不到对象时返回空版本。
  interruptible_future<> handle_pull(
    Ref<MOSDPGPull> m);
  // 主端消化拉取响应，决定重试、请求下一块或结束拉取。
  interruptible_future<> handle_pull_response(
    Ref<MOSDPGPush> m);
  // 副本应用主端推来的一个块，事务完成后才回确认。
  interruptible_future<> handle_push(
    Ref<MOSDPGPush> m);
  // 主端收到块确认后仅在有后续数据时再次发包。
  interruptible_future<> handle_push_reply(
    Ref<MOSDPGPushReply> m);
  // 按目标缺失情况及回填位置选出可复用的克隆区间。
  interruptible_future<PushOp> prep_push_to_replica(
    const hobject_t& soid,
    eversion_t need,
    pg_shard_t pg_shard);
  // 保存此目标的恢复计划与读锁，构造第一块数据。
  interruptible_future<PushOp> prep_push(
    const hobject_t& soid,
    eversion_t need,
    pg_shard_t pg_shard,
    const crimson::osd::subsets_t& subsets,
    const SnapSet push_info_ss,
    std::vector<ObjectContextLoader::Manager>&& clone_locks = {});
  // 从非空来源集合取首项，初始请求与本地状态均留待首块确定版本。
  void prepare_pull(
    const crimson::osd::ObjectContextRef &head_obc,
    PullOp& pull_op,
    pull_info_t& pull_info,
    const hobject_t& soid,
    eversion_t need);
  // 把可传输的恢复描述和仅留在本机的锁一起返回。
  struct pull_recovery_info_t {
    // 描述目标对象、大小、传输范围和可克隆范围。
    ObjectRecoveryInfo recovery_info;
    // 管理器使选中的本地来源在拉取过程中保持可读。
    std::vector<ObjectContextLoader::Manager> clone_locks;
  };
  // 根据本地缺失范围和对象头快照集合制定拉取计划。
  pull_recovery_info_t set_recovery_info(
    const hobject_t& soid,
    const crimson::osd::SnapSetContextRef ssc);
  // 仅返回已取得来源读锁的克隆方案。
  struct clone_overlap_commit_t {
    // 将待传输字节与按来源分组的本地复制范围分开。
    subsets_t subsets;
    // 与选中来源一同移交读锁，失败候选不保留管理器。
    std::vector<ObjectContextLoader::Manager> clone_locks;
  };
  // 按新旧两个方向分别尝试候选，未锁定的范围仍需传输。
  /// Lock the first usable candidate from each preference list and
  /// build final recovery subsets.  Lock policy stays in the backend.
  clone_overlap_commit_t commit_clone_overlap_plan(clone_overlap_plan_t plan);
  // 筛选本机以外仍将该对象记为缺失的成员。
  std::vector<pg_shard_t> get_shards_to_push(
    const hobject_t& soid) const;
  // 从当前进度构造一块，可选统计指针用于累计恢复量。
  interruptible_future<PushOp> build_push_op(
    const ObjectRecoveryInfo& recovery_info,
    const ObjectRecoveryProgress& progress,
    object_stat_sum_t* stat);
  // 返回本块是否完成拉取，未完成时填好下一轮请求。
  /// @returns true if this push op is the last push op for
  ///          recovery @c pop.soid
  interruptible_future<bool> _handle_pull_response(
    pg_shard_t from,
    PushOp& push_op,
    PullOp* response);
  // 首块到达后按最新缺失情况重算克隆范围并替换锁。
  void recalc_subsets(
    pull_info_t& pull_info,
    crimson::osd::SnapSetContextRef ssc);
  // 同步裁剪对象区间和紧密排列的载荷，保持两者顺序一致。
  std::pair<interval_set<uint64_t>, ceph::bufferlist> trim_pushed_data(
    const interval_set<uint64_t> &copy_subset,
    const interval_set<uint64_t> &intervals_received,
    ceph::bufferlist data_received);
  // 把本块的数据、空洞和元数据追加到调用者的事务中。
  interruptible_future<> submit_push_data(
    const ObjectRecoveryInfo &recovery_info,
    bool first,
    bool complete,
    bool clear_omap,
    interval_set<uint64_t> data_zeros,
    interval_set<uint64_t> intervals_included,
    ceph::bufferlist data_included,
    ceph::bufferlist omap_header,
    const std::map<std::string, bufferlist, std::less<>> &attrs,
    std::map<std::string, bufferlist> omap_entries,
    ceph::os::Transaction *t);
  // 在最终对象名下补齐从其他克隆复用的范围。
  void submit_push_complete(
    const ObjectRecoveryInfo &recovery_info,
    ObjectStore::Transaction *t);
  // 依据目标的已发送进度处理确认，有下一块时才返回操作。
  interruptible_future<std::optional<PushOp>> _handle_push_reply(
    pg_shard_t peer,
    const PushReplyOp &op);
  // 基类已通知各阶段等待者，复制实现直接返回，不在此等待在途存储或发送结束。
  seastar::future<> on_stop() final {
    return seastar::now();
  }
private:
  // 仅本地缺失才发起拉取，来源失效时允许重新准备。
  /// pull missing object from peer
  interruptible_future<> maybe_pull_missing_obj(
    const hobject_t& soid,
    eversion_t need);

  // 声明对象上下文加载可表达的对象损坏错误。
  /// load object context for recovery if it is not ready yet
  using load_obc_ertr = crimson::errorator<
    crimson::ct_error::object_corrupted>;
  // 为加载错误集合叠加 PG 区间及停机中断。
  using load_obc_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_obc_ertr>;

  // 并行等待各目标的末块确认，再选择一份统计上报全局完成。
  interruptible_future<> maybe_push_shards(
    const crimson::osd::ObjectContextRef &head_obc,
    const hobject_t& soid,
    eversion_t need);

  // 首块读取映射头和对象属性，续块沿用已有版本。
  /// read the data attached to given object. the size of them is supposed to
  /// be relatively small.
  ///
  /// @return @c oi.version
  interruptible_future<eversion_t> read_metadata_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    eversion_t ver,
    PushOp* push_op);
  // 按剩余字节额度读取实际分配的区间，返回逻辑字节游标。
  /// read the remaining extents of object to be recovered and fill push_op
  /// with them
  ///
  /// @param oid object being recovered
  /// @param copy_subset extents we want
  /// @param offset the offset in object from where we should read
  /// @return the new offset
  interruptible_future<uint64_t> read_object_for_push_op(
    const hobject_t& oid,
    const interval_set<uint64_t>& copy_subset,
    uint64_t offset,
    uint64_t max_len,
    PushOp* push_op);
  // 先装入映射键值并扣减共享字节预算，余量供对象数据使用。
  interruptible_future<> read_omap_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    uint64_t& max_len,
    PushOp* push_op);
  // 首块选择原对象或临时对象，后续块复用临时标识。
  interruptible_future<hobject_t> prep_push_target(
    const ObjectRecoveryInfo &recovery_info,
    bool first,
    bool complete,
    bool clear_omap,
    ObjectStore::Transaction* t,
    const std::map<std::string, bufferlist, std::less<>> &attrs,
    bufferlist omap_header);
  // 读写与网络等待都沿用所属 PG 的中断条件。
  using interruptor = crimson::interruptible::interruptor<
    crimson::osd::IOInterruptCondition>;

  // 从首块属性解码对象信息和可选的快照集合。
  std::pair<object_info_t, crimson::osd::SnapSetContextRef>
  get_md_from_push_op(PushOp &push_op);
};

}
