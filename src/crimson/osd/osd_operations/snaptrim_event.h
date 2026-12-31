// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <seastar/core/future.hh>

#include "common/fmt_common.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/common/subop_blocker.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_activation_blocker.h"
#include "osd/osd_types.h"
#include "osd/PGPeeringEvent.h"
#include "osd/PeeringState.h"

namespace ceph {
  class Formatter;
}

class SnapMapper;

namespace crimson::osd {

class OSD;
class ShardServices;

// trim up to `max` objects for snapshot `snapid
// 每次为一个待清理快照挑选一批克隆，是否继续由返回值和 PG 错误位共同决定。
class SnapTrimEvent final : public PhasedOperationT<SnapTrimEvent> {
public:
  // 对象或必要快照记录缺失时向上报告条目不存在。
  using remove_or_update_ertr =
    crimson::errorator<crimson::ct_error::enoent>;
  // 批次还受 PG 区间变化和停机中断。
  using remove_or_update_iertr =
    crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, remove_or_update_ertr>;
  // 批次沿用对象清理的错误集合，便于外层统一停止。
  using snap_trim_iertr = remove_or_update_iertr;
  // 返回是否停止对同一快照的批次循环。
  using snap_trim_event_ret_t =
    snap_trim_iertr::future<seastar::stop_iteration>;
  // 单对象子任务只报告完成或错误，不决定下一批。
  using snap_trim_obj_subevent_ret_t =
      remove_or_update_iertr::future<>;

  // 区分整批清理和逐对象工作的操作类型。
  static constexpr OperationTypeCode type = OperationTypeCode::snaptrim_event;

  // 持有 PG 并借用其索引，固定本批快照号和批后暂停策略。
  SnapTrimEvent(Ref<PG> pg,
                SnapMapper& snap_mapper,
                const snapid_t snapid,
                const bool needs_pause)
    : pg(std::move(pg)),
      snap_mapper(snap_mapper),
      snapid(snapid),
      needs_pause(needs_pause) {}

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;
  // 在后台锁内选取并等待本批子任务，锁外按需休眠。
  snap_trim_event_ret_t start();

private:
  // 提供 PG 请求管线，当前批次实际等待的是后台锁阶段。
  CommonPGPipeline& client_pp();

  // 保存已启动子操作的编号和完成结果，批量启动后再等待。
  SubOpBlocker<snap_trim_obj_subevent_ret_t> subop_blocker;

  // 让批次使用的锁、分片服务和索引在等待期间保持有效。
  Ref<PG> pg;
  // 记录批次在后台锁等待阶段的位置。
  PipelineHandle handle;
  // 借用所属 PG 的快照索引来枚举候选对象。
  SnapMapper& snap_mapper;
  // 当前清理的快照号可能与克隆自身编号不同。
  const snapid_t snapid;
  // 为真才在非空且未报错的批次之后暂停。
  const bool needs_pause;

public:
  // 供后台锁通过本操作进入等待阶段。
  PipelineHandle& get_handle() { return handle; }

  // 批次跟踪后台锁等待，单对象等待另行记录。
  std::tuple<
    StartEvent,
    PG::BackgroundProcessLock::Wait::BlockingEvent,
    CompletionEvent
  > tracking_events;

  // 允许后台锁以本批次作为进入阶段的操作。
  friend class PG::BackgroundProcessLock;
};

// remove single object. a SnapTrimEvent can create multiple subrequests.
// the division of labour is needed because of the restriction that an Op
// cannot revisite a pipeline's stage it already saw.
// 每个候选克隆单独进入头对象管线，合并提交克隆和头对象变更。
class SnapTrimObjSubEvent : public PhasedOperationT<SnapTrimObjSubEvent> {
public:
  // 缺少克隆或快照元数据时可向批次返回条目不存在。
  using remove_or_update_ertr =
    crimson::errorator<crimson::ct_error::enoent>;
  // 对象清理等待同时响应 PG 中断和显式错误。
  using remove_or_update_iertr =
    crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, remove_or_update_ertr>;
  // 返回给批次等待器的单对象异步结果。
  using snap_trim_obj_subevent_ret_t =
      remove_or_update_iertr::future<>;

  // 用独立类型跟踪每个克隆的处理与复制等待。
  static constexpr OperationTypeCode type =
    OperationTypeCode::snaptrimobj_subevent;

  // 复制候选对象键和本轮要剔除的快照编号。
  SnapTrimObjSubEvent(
    Ref<PG> pg,
    const hobject_t& coid,
    snapid_t snap_to_trim)
  : pg(std::move(pg)),
    coid(coid),
    snap_to_trim(snap_to_trim) {
  }

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;
  // 从取得调度额度到等待后端全部完成都属于该子操作。
  snap_trim_obj_subevent_ret_t start();

  // 返回 PG 请求管线，实际排序使用头对象的管线。
  CommonPGPipeline& client_pp();

private:
  // 累计本次克隆和头对象变更引起的数量及字节差额。
  object_stat_sum_t delta_stats;

  // 没有快照再引用时删除克隆并重算较旧克隆的重叠范围。
  snap_trim_obj_subevent_ret_t remove_clone(
    ObjectContextRef obc,
    ObjectContextRef head_obc,
    ceph::os::Transaction& txn);
  // 最后一个克隆移除后可一并删除头对象的白化标记。
  void remove_head_whiteout(
    ObjectContextRef obc,
    ObjectContextRef head_obc,
    ceph::os::Transaction& txn);
  // 仍有引用时保留克隆，并把新快照集合写进日志。
  interruptible_future<> adjust_snaps(
    ObjectContextRef obc,
    ObjectContextRef head_obc,
    const std::set<snapid_t>& new_snaps,
    ceph::os::Transaction& txn);
  // 将新快照集合和对象版本一起写回头对象。
  void update_head(
    ObjectContextRef obc,
    ObjectContextRef head_obc,
    ceph::os::Transaction& txn);

  // 校验头对象记录，按剩余引用构造一笔包含两条日志的事务。
  remove_or_update_iertr::future<ceph::os::Transaction>
  remove_or_update(ObjectContextRef obc, ObjectContextRef head_obc);

  // 用当前分配的版本追加日志，调用者另给旧版本与操作结果。
  pg_log_entry_t& add_log_entry(
    int _op,
    const hobject_t& _soid,
    const eversion_t& pv,
    version_t uv,
    const osd_reqid_t& rid,
    const utime_t& mt,
    int return_code) {
    // 克隆项和头对象项按调用先后保存在同一日志向量。
    log_entries.emplace_back(
      _op,
      _soid,
      osd_op_p.at_version,
      pv,
      uv,
      rid,
      mt,
      return_code);
    // 返回新项供调用者立即附加快照信息。
    return log_entries.back();
  }

  // 持有提供对象加载器、提交锁和后端的 PG。
  Ref<PG> pg;
  // 启动时取得头对象上下文，维持同一对象族的管线寿命。
  std::optional<ObjectContextLoader::Orderer> obc_orderer;
  // 跟踪从独占对象处理切换到并发复制等待的过程。
  PipelineHandle handle;
  // 当前版本先用于克隆，再递增一次用于头对象。
  osd_op_params_t osd_op_p;
  // 索引选出的具体克隆键，加载时无需再次解析快照。
  const hobject_t coid;
  // 本次必须从克隆引用中剔除的快照号。
  const snapid_t snap_to_trim;
  // 按克隆在前、头对象在后的顺序随事务移交。
  std::vector<pg_log_entry_t> log_entries;

public:
  // 供阶段切换和退出时结束本对象的排队位置。
  PipelineHandle& get_handle() { return handle; }

  // 分别跟踪独占处理和等待复制的阻塞。
  std::tuple<
    StartEvent,
    CommonOBCPipeline::Process::BlockingEvent,
    CommonOBCPipeline::WaitRepop::BlockingEvent,
    CompletionEvent
  > tracking_events;
};

// 把重新触发清理的请求交给 PG 自行检查启动条件。
class SnapTrimInitiate final : public PhasedOperationT<SnapTrimInitiate> {
public:
  // 区分启动请求和后续实际清理批次。
  static constexpr OperationTypeCode type =
    OperationTypeCode::snap_trim_initiate;

  // 在分片调度启动操作期间保留 PG。
  SnapTrimInitiate(Ref<PG> pg) : pg(std::move(pg)) {}

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;
  // 只触发启动检查，返回时可能仍有批次在运行。
  seastar::future<> start();

  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "SnapTrimInitiate(pgid={})",
                          pg->get_pgid());
  }

private:
  // 启动时访问该 PG 的待清理队列和巡检状态。
  Ref<PG> pg;
  // 满足分阶段操作接口，启动检查本身不进入对象管线。
  PipelineHandle handle;

public:
  // 向操作框架提供本次触发对应的句柄。
  PipelineHandle& get_handle() { return handle; }

  // 只记录触发操作的起止，后续批次有各自的跟踪事件。
  std::tuple<
    StartEvent,
    CompletionEvent
  > tracking_events;
};

} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::SnapTrimEvent> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::osd::SnapTrimObjSubEvent> : fmt::ostream_formatter {};
#endif
