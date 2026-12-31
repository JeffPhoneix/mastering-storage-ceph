// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/Formatter.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/scrub/pg_scrubber.h"
#include "osd/osd_types.h"
#include "osd/SnapMapReaderI.h"
#include "peering_event.h"

namespace crimson::osd {

class PG;

// 把外部巡检命令和副本巡检消息接入同一套 PG 对等协商阶段。
template <typename T>
class RemoteScrubEventBaseT :
    public PhasedOperationT<T>,
    public RemoteOperation {
  // 取回具体事件类型，供基类按派生操作访问。
  T* that() {
    return static_cast<T*>(this);
  }
  // 只读访问时保留派生事件的常量限定。
  const T* that() const {
    return static_cast<const T*>(this);
  }

  // 保存连接到 PG 各阶段间的排队位置。
  PipelineHandle handle;

  // 目标含 PG 分片号，分派器据此确定执行核。
  spg_t pgid;

protected:
  // 等待映射或处理事件时检查 PG 区间变化与停机。
  using interruptor = InterruptibleOperation::interruptor;
  // 命令传入请求版本，副本消息传入最低映射版本，兼作中断起点。
  epoch_t epoch;

  // 派生事件返回沿用当前 PG 中断条件的异步结果。
  template <typename U=void>
  using ifut = InterruptibleOperation::interruptible_future<U>;

  // 在独占处理阶段把事件交给本 PG 的巡检器。
  virtual ifut<> handle_event(PG &pg) = 0;
public:
  // 将连接移交给远程操作，另存跨核路由和等待所需的标识。
  RemoteScrubEventBaseT(
    crimson::net::ConnectionRef conn, epoch_t epoch, spg_t pgid)
    : RemoteOperation(std::move(conn)), pgid(pgid), epoch(epoch) {}

  // 与 PG 对等协商事件共享映射和处理顺序。
  PGPeeringPipeline &get_peering_pipeline(PG &pg);

  // 常规命令在收包连接上等待 OSD 就绪和映射。
  ConnectionPipeline &get_connection_pipeline();

  // 提供分片的对等协商管线接口，非创建路径按 PG 排队。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 巡检不能创建 PG，命令可等待已有的创建流程。
  static constexpr bool can_create() { return false; }

  // 分派前可直接取得目标，无需访问 PG 对象。
  spg_t get_pgid() const {
    return pgid;
  }

  // 移交执行核前通过该句柄退出源核阶段。
  PipelineHandle &get_handle() { return handle; }
  // 提供 PG 映射门必须达到的版本。
  epoch_t get_epoch() const { return epoch; }

  // 在目标核完成映射等待和事件投递。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 记录从连接等待到 PG 处理的可能阻塞位置，快速入口只经过其中一部分。
  std::tuple<
    class TrackableOperationT<T>::StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    PGPeeringPipeline::AwaitMap::BlockingEvent,
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
    PGPeeringPipeline::Process::BlockingEvent,
    class TrackableOperationT<T>::CompletionEvent
  > tracking_events;

  // 通过基类销毁时同时释放派生事件持有的消息。
  virtual ~RemoteScrubEventBaseT() = default;
};

// 每个被点名的 PG 对应一个操作员巡检请求。
class ScrubRequested final : public RemoteScrubEventBaseT<ScrubRequested> {
  // 请求深度巡检时还需读取数据和对象映射。
  bool deep = false;
  // 将修复意图独立传给巡检调度器。
  bool repair = false;
protected:
  // 只把命令加入待调度队列。
  ifut<> handle_event(PG &pg) final;

public:
  // 分派统计区分人工命令和副本协议消息。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_requested;

  // 复制命令中的两个选项，其余连接和路由参数转交基类。
  template <typename... Args>
  ScrubRequested(bool deep, bool repair, Args&&... base_args)
    : RemoteScrubEventBaseT<ScrubRequested>(std::forward<Args>(base_args)...),
      deep(deep), repair(repair) {}

  // 常规分派发现 PG 已迁走时据此决定是否补发增量映射。
  epoch_t get_epoch_sent_at() const {
    return epoch;
  }

  void print(std::ostream &out) const final {
    out << "(deep=" << deep << ", repair=" << repair << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_bool("deep", deep);
    f->dump_bool("repair", repair);
  }

};

// 承载 OSD 之间的巡检协议消息，快速分派只查已有 PG。
class ScrubMessage final : public RemoteScrubEventBaseT<ScrubMessage> {
  // 持有原消息直到目标核的巡检器读完。
  MessageRef m;
protected:
  // 把协议消息送入本地巡检状态机的消息处理入口。
  ifut<> handle_event(PG &pg) final;

public:
  // 标识副本巡检协议操作。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_message;

  // 从通用消息和分派参数构造目标 PG 事件。
  template <typename... Args>
  ScrubMessage(MessageRef m, Args&&... base_args)
    : RemoteScrubEventBaseT<ScrubMessage>(std::forward<Args>(base_args)...),
      m(m) {
    // 构造时排除巡检器无法识别的消息类型。
    ceph_assert(scrub::PGScrubber::is_scrub_message(*m));
  }

  // 此入口传给基类的是消息最低版本，快速分派不依赖它补发映射。
  epoch_t get_epoch_sent_at() const {
    return epoch;
  }

  void print(std::ostream &out) const final {
    out << "(m=" << *m << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_stream("m") << *m;
  }

};

// 本地巡检子任务共用 PG 生命周期和调度额度管理。
template <typename T>
class ScrubAsyncOpT : public TrackableOperationT<T> {
  // 异步排队和执行期间持有目标 PG。
  Ref<PG> pg;
  // 为真时由公共入口先申请额度，为假时由任务决定等待顺序。
  const bool scheduled;

public:
  // 子任务沿用 PG 的可中断等待机制。
  using interruptor = InterruptibleOperation::interruptor;
  // 统一各步骤的异步返回类型，默认只传递完成状态。
  template <typename U=void>
  using ifut = InterruptibleOperation::interruptible_future<U>;

  // 默认先经调度，预留范围和休眠显式关闭这一步。
  ScrubAsyncOpT(Ref<PG> pg, bool scheduled = true);

  // 按派生任务的依赖层级申请额度并启动工作。
  ifut<> start();

  // 允许通过公共接口清理具体任务的状态。
  virtual ~ScrubAsyncOpT() = default;

protected:
  // 派生类用持有的 PG 执行一次巡检步骤。
  virtual ifut<> run(PG &pg) = 0;
};

// 按当前抢占次数选取下一块的扫描边界。
class ScrubFindRange : public ScrubAsyncOpT<ScrubFindRange> {
  // 从该对象键开始向后枚举。
  hobject_t begin;
public:
  // 标识选取范围的后台操作。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_find_range;

  // 复制起点，避免异步查找依赖状态机临时参数。
  template <typename... Args>
  ScrubFindRange(const hobject_t &begin, Args&&... args)
    : ScrubAsyncOpT(std::forward<Args>(args)...), begin(begin) {}

  void print(std::ostream &out) const final {
    out << "(begin=" << begin << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_stream("begin") << begin;
  }


protected:
  // 把扩展到完整快照组的范围交还状态机。
  ifut<> run(PG &pg) final;
};

// 阻挡范围内的新写并查出扫描需要等待的更新版本。
class ScrubReserveRange : public ScrubAsyncOpT<ScrubReserveRange> {
  // 预留范围包含此起点。
  hobject_t begin;
  // 此上界及之后的写不属于本块。
  hobject_t end;

  /// see run(), used to unlock background_io_mutex on interval change
  // 发布范围后由巡检器释放后台锁，发布前退出由本任务释放。
  bool blocked_set = false;
public:
  // 标识等待后台锁和写入登记的预留操作。
  static constexpr OperationTypeCode type =
    OperationTypeCode::scrub_reserve_range;

  // 跳过统一限流，必须先取得与快照清理共用的锁。
  ScrubReserveRange(const hobject_t &begin, const hobject_t &end, Ref<PG> pg)
    : ScrubAsyncOpT(pg, false), begin(begin), end(end) {}

  void print(std::ostream &out) const final {
    out << "(begin=" << begin << ", end=" << end << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_stream("begin") << begin;
    f->dump_stream("end") << end;
  }


protected:
  // 预留失效时静默退出，仍有效时报告版本或抢占结果。
  ifut<> run(PG &pg) final;
};

// 在本 PG 分片上生成一块巡检图并按角色交付。
class ScrubScan : public ScrubAsyncOpT<ScrubScan> {
  /// deep or shallow scrub
  // 深度模式在元数据之外计算内容摘要。
  const bool deep;

  /// true: send event locally, false: send result to primary
  // 主副本直接投递事件，其他副本通过消息报告。
  const bool local;

  /// object range to scan: [begin, end)
  // 枚举包含的第一个对象键。
  const hobject_t begin;
  // 枚举排除的右边界。
  const hobject_t end;

  /// result, see local
  // 按对象汇集属性、摘要和错误标记，抢占后结果不完整。
  ScrubMap ret;

  // 记录单个对象的大小及扩展属性，按需追加深度扫描。
  ifut<> scan_object(PG &pg, const ghobject_t &obj);
  // 跨多次存储读取累计数据和对象映射摘要。
  ifut<> deep_scan_object(PG &pg, const ghobject_t &obj);

public:
  // 标识实际访问存储的范围扫描任务。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_scan;

  void print(std::ostream &out) const final {
    out << "(deep=" << deep
	<< ", local=" << local
	<< ", begin=" << begin
	<< ", end=" << end
	<< ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_bool("deep", deep);
    f->dump_bool("local", local);
    f->dump_stream("begin") << begin;
    f->dump_stream("end") << end;
  }

  // 冻结本次任务的深度、结果去向和范围。
  ScrubScan(
    Ref<PG> pg, bool deep, bool local,
    const hobject_t &begin, const hobject_t &end)
    : ScrubAsyncOpT(pg), deep(deep), local(local), begin(begin), end(end) {}

protected:
  // 逐对象检查抢占，在副本回包前完成本地映射修复。
  ifut<> run(PG &pg) final;
};

// 在两次巡检调度之间让出执行时间。
class ScrubSleep : public ScrubAsyncOpT<ScrubSleep> {
public:
  // 单独标识等待下一次调度的任务。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_sleep;

  // 计时不占用巡检的调度额度。
  ScrubSleep(Ref<PG> pg)
    : ScrubAsyncOpT(pg, false) {}

  void print(std::ostream &out) const final {
    out << "()";
  }
  void dump_detail(ceph::Formatter *f) const final {
  }

protected:
  // 醒来后重新判断能否继续巡检。
  ifut<> run(PG &pg) final;
};

// 通过 PG 复制事务更新一个对象的摘要属性。
class ScrubDigestUpdate : public ScrubAsyncOpT<ScrubDigestUpdate> {
  // 按扫描得到的对象标识获取对象上下文。
  hobject_t oid;
  // 缺值时保留原数据摘要，零也是可写入的摘要值。
  std::optional<uint32_t> data_digest;
  // 独立指示是否改写对象映射摘要。
  std::optional<uint32_t> omap_digest;
  // 完成时用于排除已作废批次的迟到通知。
  uint64_t generation;

public:
  // 调度入口据具体任务类型为复制写保留下层容量。
  static constexpr OperationTypeCode type = OperationTypeCode::scrub_digest_update;

  // 保存本块的修正值与代次，供排队后使用。
  ScrubDigestUpdate(
    Ref<PG> pg,
    const hobject_t &oid,
    std::optional<uint32_t> data_digest,
    std::optional<uint32_t> omap_digest,
    uint64_t generation)
    : ScrubAsyncOpT(pg), oid(oid),
      data_digest(data_digest), omap_digest(omap_digest),
      generation(generation) {}

  void print(std::ostream &out) const final {
    out << "(oid=" << oid << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_stream("oid") << oid;
  }

protected:
  // 加载并锁定对象后提交摘要修正，退出时通知本块。
  ifut<> run(PG &pg) final;
};

/**
 * ScrubSnapMapperRepair
 *
 * Background operation that validates and repairs a single clone's snap mapper
 * entry.  Spawned on the primary by PGScrubber::scan_snaps() for each clone
 * found in the scrub map.  The scrubber is notified when the operation is
 * done (PGScrubber::on_digest_update_complete()), as the chunk is not
 * complete before that.
 *
 * A replica performs the same check as part of its chunk scan, calling
 * check_and_repair() directly (see ScrubScan::run()).
 *
 * All blocking KV reads and writes happen inside interruptor::async
 * so they never run on the Seastar reactor thread.
 */
// 主副本为每个克隆调度一次本地快照索引检查。
class ScrubSnapMapperRepair : public ScrubAsyncOpT<ScrubSnapMapperRepair> {
  // 唯一标识待核对的克隆对象。
  hobject_t hoid;
  // 从快照集合属性提取的正确快照集合。
  std::set<snapid_t> expected_snaps;  ///< canonical snaps from snapset SS_ATTR
  // 与摘要更新共用同一批次的完成计数。
  uint64_t generation;  ///< identifies the chunk to the scrubber

public:
  // 将本地索引修复与需要复制的摘要更新分开调度。
  static constexpr OperationTypeCode type =
    OperationTypeCode::scrub_snap_mapper_repair;

  // 复制预期集合，避免任务排队期间借用巡检图。
  ScrubSnapMapperRepair(
    Ref<PG> pg,
    const hobject_t &hoid,
    const std::set<snapid_t> &expected_snaps,
    uint64_t generation)
    : ScrubAsyncOpT(pg), hoid(hoid), expected_snaps(expected_snaps),
      generation(generation) {}

  /**
   * Compare the SnapMapper entry of clone 'hoid' with 'expected_snaps',
   * and rewrite that entry if the two differ. The returned future resolves
   * once the fix, if one was needed, was applied by the object store.
   */
  // 两种角色共用此入口，只有索引不符才等待本地修复事务。
  static ifut<> check_and_repair(
    PG &pg,
    hobject_t hoid,
    std::set<snapid_t> expected_snaps);

  void print(std::ostream &out) const final {
    out << "(hoid=" << hoid << ")";
  }
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_stream("hoid") << hoid;
  }

protected:
  // 主副本另需在任务结束时归还本批次的待完成计数。
  ifut<> run(PG &pg) final;
};

// 单个对象的深度扫描进度跨存储等待保留在协程中。
struct obj_scrub_progress_t {
  // nullopt once complete
  // 从字节偏移零开始，空值表示数据读取已结束或失败。
  std::optional<uint64_t> offset = 0;
  // 用全一初值按读取顺序累计数据摘要。
  ceph::buffer::hash data_hash{std::numeric_limits<uint32_t>::max()};

  // 头部读取尝试结束后置位，缺少头部也可继续枚举。
  bool header_done = false;
  // 可选的排他起始键，当前遍历一次走完，未写入续读键。
  std::optional<std::string> next_key;
  // 键值遍历成功或出错后都停止重试。
  bool keys_done = false;
  // 用独立初值先累计头部，再累计编码后的键值对。
  ceph::buffer::hash omap_hash{std::numeric_limits<uint32_t>::max()};
};

}

namespace crimson {

template <>
struct EventBackendRegistry<osd::ScrubRequested> {
  static std::tuple<> get_backends() {
    return {};
  }
};

template <>
struct EventBackendRegistry<osd::ScrubMessage> {
  static std::tuple<> get_backends() {
    return {};
  }
};

template <>
struct EventBackendRegistry<osd::ScrubDigestUpdate> {
  static std::tuple<> get_backends() {
    return {};
  }
};

template <>
struct EventBackendRegistry<osd::ScrubSnapMapperRepair> {
  static std::tuple<> get_backends() {
    return {};
  }
};

}

template <>
struct fmt::formatter<crimson::osd::obj_scrub_progress_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const crimson::osd::obj_scrub_progress_t &progress,
	      FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "obj_scrub_progress_t(offset: {}, "
      "header_done: {}, next_key: {}, keys_done: {})",
      progress.offset.has_value() ? *progress.offset : 0,
      progress.header_done,
      progress.next_key.has_value() ? *progress.next_key : "",
      progress.keys_done);
  }
};

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::ScrubRequested>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubMessage>
  : fmt::ostream_formatter {};

template <typename T>
struct fmt::formatter<crimson::osd::ScrubAsyncOpT<T>>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubFindRange>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubReserveRange>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubScan>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubSleep>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubDigestUpdate>
  : fmt::ostream_formatter {};

template <> struct fmt::formatter<crimson::osd::ScrubSnapMapperRepair>
  : fmt::ostream_formatter {};

#endif
