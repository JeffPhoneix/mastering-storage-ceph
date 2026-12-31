// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <optional>
#include <ostream>
#include <string>

#include "include/types.h"
#include "osd/osd_types_fmt.h"
#include "osd/OpRequest.h"
#include "osd/PG.h"
#include "osd/PGPeeringEvent.h"
#include "common/mclock_common.h"
#include "common/WorkQueue.h" // for class ThreadPool


class OSD;
struct OSDShard;

namespace ceph::osd::scheduler {

// 把调度元数据和实际工作一起移动，出队后仍可由 PG 槽位接管等待。
class OpSchedulerItem {
public:
  // Abstraction for operations queueable in the op queue
  // 各种工作通过同一接口提供排序键、缺少 PG 时的处理条件和执行入口。
  class OpQueueable {
  public:
    // 每项独占一个执行对象，队列之间转移时无需复制具体任务。
    using Ref = std::unique_ptr<OpQueueable>;

    /// Items with the same queue token will end up in the same shard
    // 提供队列标记，当前 ShardedOpWQ 直接调用排序键的 hash_to_shard 选择分片。
    virtual uint32_t get_queue_token() const = 0;

    /* Items will be dequeued and locked atomically w.r.t. other items with the
       * same ordering token */
    // 同一完整 PG 分片标识共用一个槽位，工作线程拿到 PG 锁后再取槽首。
    virtual const spg_t& get_ordering_token() const = 0;

    // 只有携带消息的任务能为误投处理提供连接和发送方版本。
    virtual std::optional<OpRequestRef> maybe_get_op() const {
      return std::nullopt;
    }

    // 普通工作没有占用恢复推送名额，被丢弃时无需返还。
    virtual uint64_t get_reserved_pushes() const {
      return 0;
    }

    // 默认进入普通等待队列，只有对等事件按映射版本分组等待。
    virtual bool is_peering() const {
      return false;
    }
    // 仅当上面的判定为真才允许查询能否在没有 PG 时执行。
    virtual bool peering_requires_pg() const {
      // 对普通任务作此查询说明调用方漏掉了事件类型检查。
      ceph_abort();
    }
    // 缺少创建信息时，分片不能据此任务创建 PG。
    virtual const PGCreateInfo *creates_pg() const {
      return nullptr;
    }

    virtual std::ostream &print(std::ostream &rhs) const = 0;
    /// and a version geared towards fmt::format use:
    virtual std::string print() const = 0;

    // 已有 PG 时由具体实现或其下游解锁，无 PG 的查询则在分片锁下执行。
    virtual void run(OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) = 0;
    // 提供 mClock 服务类别，数值优先级还可另行触发严格调度。
    virtual SchedulerClass get_scheduler_class() const = 0;
    // 没有单独记录排队时刻的任务返回零时间。
    virtual utime_t get_time_queued() const {
      return utime_t();
    }

    // 允许队列丢弃未执行的派生对象并释放其持有的资源。
    virtual ~OpQueueable() {}
    friend std::ostream& operator<<(std::ostream& out, const OpQueueable& q) {
      return q.print(out);
    }

  };

private:
  // 具体工作随队列项移动，移出后不能再经此指针执行。
  OpQueueable::Ref qitem;
  // 保存调用方估算的原始开销，mClock 换算时另存结果。
  int cost;
  // WPQ 和 mClock 都把达到各自分界值的任务送入严格队列。
  unsigned priority;
  // 消息首次封装时沿用接收时间，内部事件也可以传零时间。
  utime_t start_time;
  // 消息取来源实体编号供 WPQ 分组，内部对等事件可传零。
  uint64_t owner;  ///< global id (e.g., client.XXX)
  // 缺 PG 时与分片映射比较，已有 PG 的普通消息还会在 PG 内检查自身的最低版本。
  epoch_t map_epoch;    ///< an epoch we expect the PG to exist in

  /**
   * qos_cost
   *
   * Set by mClockScheduler iff queued into mclock proper and not the
   * high/immediate queues.  Represents mClockScheduler's adjusted
   * cost value.
   */
  // 零表示尚未写入折算成本，已折算的任务移到前插队列时仍保留原值。
  uint32_t qos_cost = 0;

  /// True iff queued via mclock proper, not the high/immediate queues
  // 非零值表明曾经进入受控队列，不能据此判断当前所在队列。
  bool was_queued_via_mclock() const {
    return qos_cost > 0;
  }

public:
  // 接管任务并保存这次入队使用的优先级、来源、计时起点和映射版本。
  OpSchedulerItem(
    OpQueueable::Ref &&item,
    int cost,
    unsigned priority,
    utime_t start_time,
    uint64_t owner,
    epoch_t e)
    : qitem(std::move(item)),
      cost(cost),
      priority(priority),
      start_time(start_time),
      owner(owner),
      map_epoch(e) {}
  // 允许从调度器移到槽位，再从槽位移回调度器。
  OpSchedulerItem(OpSchedulerItem &&) = default;
  // 禁止复制，避免同一份工作被两个队列分别执行。
  OpSchedulerItem(const OpSchedulerItem &) = delete;
  // 前插时可把槽尾任务移回原变量，给更早的任务腾出槽首。
  OpSchedulerItem &operator=(OpSchedulerItem &&) = default;
  // 赋值也必须移交唯一的执行对象。
  OpSchedulerItem &operator=(const OpSchedulerItem &) = delete;

  friend struct fmt::formatter<OpSchedulerItem>;

  // 转发任务提供的队列标记，PG 类任务返回放置种子。
  uint32_t get_queue_token() const {
    return qitem->get_queue_token();
  }
  // 返回执行对象内的排序键，调用方需在对象存活期间使用。
  const spg_t& get_ordering_token() const {
    return qitem->get_ordering_token();
  }
  // 让分片在丢弃误投消息前有机会向来源分享映射。
  std::optional<OpRequestRef> maybe_get_op() const {
    return qitem->maybe_get_op();
  }
  // 汇总被丢弃的工作所占名额时，无需识别具体恢复类型。
  uint64_t get_reserved_pushes() const {
    return qitem->get_reserved_pushes();
  }
  // 槽位选定可执行项后，将 PG 引用和当前线程的超时管理句柄一起交给它。
  void run(OSD *osd, OSDShard *sdata,PGRef& pg, ThreadPool::TPHandle &handle) {
    qitem->run(osd, sdata, pg, handle);
  }
  // 取出原优先级，重排仍按这个值与分界比较。
  unsigned get_priority() const { return priority; }
  // 返回原始成本，供 WPQ 或 mClock 的成本换算使用。
  int get_cost() const { return cost; }
  // 读出调用方提供的起点，可能早于执行对象的构造时间。
  utime_t get_start_time() const { return start_time; }
  // 取出 WPQ 分组键，mClock 另按服务类别选择配置。
  uint64_t get_owner() const { return owner; }
  // 分片用此版本决定是否暂存无 PG 的任务或推迟对等事件。
  epoch_t get_map_epoch() const { return map_epoch; }

  // 决定缺 PG 时是否进入对等事件专用分支。
  bool is_peering() const {
    return qitem->is_peering();
  }

  // 借用事件持有的创建参数，分片还要核对映射，来自监视器的创建要求本机是主副本。
  const PGCreateInfo *creates_pg() const {
    return qitem->creates_pg();
  }

  // 仅为对等事件判断能否跳过 PG 创建直接运行。
  bool peering_requires_pg() const {
    return qitem->peering_requires_pg();
  }

  // 让调度器从任务类型及消息属性得出服务类别。
  SchedulerClass get_scheduler_class() const {
    return qitem->get_scheduler_class();
  }

  // 仅在进入 mClock 受控队列前记下本次折算值。
  void set_qos_cost(uint32_t scaled_cost) {
    qos_cost = scaled_cost;
  }

  // 移交执行对象后仍可安全查询时间，此时按无时间戳处理。
  utime_t get_time_queued() const {
    return qitem ? qitem->get_time_queued() : utime_t();
  }

  friend std::ostream& operator<<(std::ostream& out, const OpSchedulerItem& item) {
    out << "OpSchedulerItem("
        << item.get_ordering_token() << " " << *item.qitem;

    out << " class_id " << item.get_scheduler_class();

    out << " prio " << item.get_priority();

    if (item.was_queued_via_mclock()) {
      out << " qos_cost " << item.qos_cost;
    }

    out << " cost " << item.get_cost()
        << " e" << item.get_map_epoch();

    if (item.get_reserved_pushes()) {
      out << " reserved_pushes " << item.get_reserved_pushes();
    }

    return out << ")";
  }
}; // class OpSchedulerItem


/// Implements boilerplate for operations queued for the pg lock
// 将一份完整的 PG 分片标识同时用于定位工作目标和串行化同一 PG 的任务。
class PGOpQueueable : public OpSchedulerItem::OpQueueable {
  // 按值保存目标，排队期间无需一直持有 PG 实例。
  spg_t pgid;
protected:
  // 为派生任务提供与排序键一致的目标标识。
  const spg_t& get_pgid() const {
    return pgid;
  }

  // 恢复任务和部分纠删码读请求共用优先级到服务类别的转换。
  static SchedulerClass priority_to_scheduler_class(int priority) {
    // 先截出高优先级工作，让它绕过 mClock 的配额队列。
    if (priority >= CEPH_MSG_PRIO_HIGH) {
      return SchedulerClass::immediate;
    // 其余任务达到降级恢复优先级时使用恢复配额。
    } else if (priority >= PeeringState::recovery_msg_priority_t::DEGRADED) {
      return SchedulerClass::background_recovery;
    } else {
      // 低于降级恢复级别的工作使用尽力而为的后台配额。
      return SchedulerClass::background_best_effort;
    }
  }

public:
  // 在工作排队前固定目标，即使此时本地还没有对应的 PG。
  explicit PGOpQueueable(spg_t pg) : pgid(pg) {}
  // 放置种子只提供部分标识，不能单独用来区分不同池的槽位。
  uint32_t get_queue_token() const final {
    return get_pgid().ps();
  }

  // 工作队列用此标识的放置种子对分片数取余，再用完整标识查找分片内的槽位。
  const spg_t& get_ordering_token() const final {
    return get_pgid();
  }
};

// 封装常规消息，也用于 PG 等到映射后重新提交请求。
class PGOpItem : public PGOpQueueable {
  // 从本次封装开始计时，重新构造时会重新取时。
  utime_t time_queued;
  // 保留请求引用，PG 若需延迟处理还可另存引用。
  OpRequestRef op;

public:
  // 记录当前时刻并接管请求，外层仍可保留最初的消息接收时间。
  PGOpItem(spg_t pg, OpRequestRef op)
    : PGOpQueueable(pg), time_queued(ceph_clock_now()), op(std::move(op)) {}

  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGOpItem(op=" << *(op->get_req()) << ")";
  }

  std::string print() const override {
    return fmt::format("PGOpItem(op={})", *(op->get_req()));
  }

  // 暴露消息引用供分片在尚未进入 PG 时处理误投。
  std::optional<OpRequestRef> maybe_get_op() const final {
    return op;
  }

  // 先按消息类型划分服务类别，再对纠删码读细分优先级。
  SchedulerClass get_scheduler_class() const final {
    switch (op->get_req()->get_type()) {
    // 客户端操作和退避消息共享客户端类别。
    case CEPH_MSG_OSD_OP:
    case CEPH_MSG_OSD_BACKOFF:
      return SchedulerClass::client;
    /**
     * EC SubOp reads for mClock are now classed based on their priority.
     * The primary reason is to prevent subOps from overwhelming the
     * 'immediate' queue during OSD events like failures, removal,
     * reweight and any operation that trigger recovery/backfills. A sudden
     * and long enough sustained burst of subOps in the 'immediate' could
     * result in slow ops since client ops are preempted due to ops in the
     * higher priority 'immediate' queue.
     *
     * The new classification described below improves the scheduling
     * of client and other classes of operation during recovery/backfill as
     * they are no longer preempted by recovery EC subOps in the 'immediate'
     * queue. EC SubOps are now handled as follows:
     *
     *  - EC SubOp reads generated during recovery will either go into the
     *    'background_recovery' or 'background_best_effort' class based on
     *    the recovery priority set for the op. EC SubOp reads generated due
     *    to client will continue to be classified as 'immediate'.
     *
     *  - EC SubOp writes generated as a result of client operations will
     *    continue to be classified as 'immediate'.
     *
     *  - EC SubOp replies are considered high priority and therefore
     *    continue to be classed as 'immediate'.
     *
     *  Note: The 'cost' for EC subOp read operation is set according to
     *  the amount of data to be read/written.
     */
    // 纠删码读可能来自恢复，也可能由前台请求触发。
    case MSG_OSD_EC_READ: {
      auto prio = op->get_req()->get_priority();
      // 不超过强制恢复优先级才复用恢复分类规则。
      if (prio <= PeeringState::recovery_msg_priority_t::FORCED) {
        return priority_to_scheduler_class(prio);
      }
      // 更高优先级的读与未单列的消息一样走即时类别。
      [[fallthrough]];
    }
    // 其余消息包括纠删码写和应答，均绕过受控队列。
    default:
      return SchedulerClass::immediate;
    }
  }

  // 返回此次封装的起点，供调度器计算排队耗时。
  utime_t get_time_queued() const final{
    return time_queued;
  }

  // 持有目标 PG 锁调用 OSD，返回后由本项解锁。
  void run(OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
};

// 对等事件可以携带创建参数，也可能允许在 PG 缺席时执行。
class PGPeeringItem : public PGOpQueueable {
  // 记录对等事件进入调度流程的时间。
  utime_t time_queued;
  // 保持事件及其可选创建信息存活到执行或丢弃。
  PGPeeringEventRef evt;
public:
  // 将事件绑定到目标槽位并记录本次排队起点。
  PGPeeringItem(spg_t pg, PGPeeringEventRef e)
    : PGOpQueueable(pg), time_queued(ceph_clock_now()), evt(e) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGPeeringEvent(" << evt->get_desc() << ")";
  }
  std::string print() const final {
    return fmt::format("PGPeeringEvent({})", evt->get_desc());
  }
  // 交给 OSD 推进映射和对等状态，允许传入空 PG 的特例由事件决定。
  void run(OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 分片据此把等待中的事件按版本放入独立队列。
  bool is_peering() const override {
    return true;
  }
  // 返回事件自身的约束，为假时可在分片锁下直接处理。
  bool peering_requires_pg() const override {
    return evt->requires_pg;
  }
  // 只借出创建信息，事件仍拥有它。
  const PGCreateInfo *creates_pg() const override {
    return evt->create_info.get();
  }
  // mClock 将对等事件放进最高优先级桶，以便推进等待中的 PG。
  SchedulerClass get_scheduler_class() const final {
    return SchedulerClass::immediate;
  }
  // 提供事件排队起点供出队时结算。
  utime_t get_time_queued() const final{
    return time_queued;
  }
};

// 把快照清理作为目标 PG 的后台工作调度。
class PGSnapTrim : public PGOpQueueable {
  // 用排队版本识别等待期间发生的 PG 重置。
  epoch_t epoch_queued;
public:
  // 固定清理目标和发起清理时的版本。
  PGSnapTrim(
    spg_t pg,
    epoch_t epoch_queued)
    : PGOpQueueable(pg), epoch_queued(epoch_queued) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGSnapTrim(pgid=" << get_pgid()
	       << " epoch_queued=" << epoch_queued
	       << ")";
  }
  std::string print() const final {
    return fmt::format(
	"PGSnapTrim(pgid={} epoch_queued={})", get_pgid(), epoch_queued);
  }
  // 持锁触发快照清理状态机，过期工作可由 PG 忽略。
  void run(
    OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 快照清理默认与其他尽力而为的后台工作共享配额。
  SchedulerClass get_scheduler_class() const final {
    return SchedulerClass::background_best_effort;
  }
};

// 表示一次常规巡检的启动请求。
class PGScrub : public PGOpQueueable {
  // 巡检器收到的是发起时的版本，可能早于执行时的版本。
  epoch_t epoch_queued;
public:
  // 将启动请求绑定到发起巡检的 PG 和映射版本。
  PGScrub(
    spg_t pg,
    epoch_t epoch_queued)
    : PGOpQueueable(pg), epoch_queued(epoch_queued) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGScrub(pgid=" << get_pgid()
	       << "epoch_queued=" << epoch_queued
	       << ")";
  }
  std::string print() const final {
    return fmt::format(
	"PGScrub(pgid={} epoch_queued={})", get_pgid(), epoch_queued);
  }
  // 通过 PG 向巡检器转发启动事件。
  void run(
    OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 常规巡检使用后台尽力而为类别。
  SchedulerClass get_scheduler_class() const final {
    return SchedulerClass::background_best_effort;
  }
};

// 巡检开始后的各类通知共用版本信息，副本任务还可携带激活令牌。
class PGScrubItem : public PGOpQueueable {
 protected:
  // 保存事件产生时的映射版本，转发时交给巡检器核对。
  epoch_t epoch_queued;
  // 区分副本巡检的不同激活轮次，无令牌的构造路径填零。
  Scrub::act_token_t activation_index;
  // 借用派生类传入的字符串字面量，生命周期覆盖排队过程。
  std::string_view message_name;
  // 只按版本转发的通知无需提供激活令牌。
  PGScrubItem(spg_t pg, epoch_t epoch_queued, std::string_view derivative_name)
      : PGOpQueueable{pg}
      , epoch_queued{epoch_queued}
      , activation_index{0}
      , message_name{derivative_name}
  {}
  // 副本启动和续调保留原令牌，避免旧任务推进新一轮巡检。
  PGScrubItem(spg_t pg,
	      epoch_t epoch_queued,
	      Scrub::act_token_t op_index,
	      std::string_view derivative_name)
      : PGOpQueueable{pg}
      , epoch_queued{epoch_queued}
      , activation_index{op_index}
      , message_name{derivative_name}
  {}
  std::ostream& print(std::ostream& rhs) const final
  {
    return rhs << message_name << "(pgid=" << get_pgid()
	       << "epoch_queued=" << epoch_queued
	       << " scrub-token=" << activation_index << ")";
  }
  std::string print() const override {
    return fmt::format(
	"{}(pgid={} epoch_queued={} scrub-token={})", message_name, get_pgid(),
	epoch_queued, activation_index);
  }
  // 由派生类决定向巡检器投递哪一种状态变化。
  void run(OSD* osd,
	   OSDShard* sdata,
	   PGRef& pg,
	   ThreadPool::TPHandle& handle) override = 0;
  // 各种巡检通知共用后台类别，数值优先级仍可能使其进入严格队列。
  SchedulerClass get_scheduler_class() const final
  {
    return SchedulerClass::background_best_effort;
  }
};

// 将巡检续调排入工作队列，给其他 PG 留出调度机会。
class PGScrubResched : public PGScrubItem {
 public:
  // 续调沿用发起该事件的版本。
  PGScrubResched(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubResched"}
  {}
  // 重新获得 PG 锁后通知巡检器继续。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 活动推送数变化时唤起巡检器，让它重新判断能否继续。
class PGScrubPushesUpdate : public PGScrubItem {
 public:
  // 记录推送状态变化所对应的 PG 和版本。
  PGScrubPushesUpdate(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubPushesUpdate"}
  {}
  // 由巡检器重新检查推送等待条件。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 标记本地更新应用进度发生变化。
class PGScrubAppliedUpdate : public PGScrubItem {
 public:
  // 保留通知产生时的版本，供巡检器识别过期事件。
  PGScrubAppliedUpdate(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubAppliedUpdate"}
  {}
  // 将更新已应用的通知交回巡检状态机。
  void run(OSD* osd,
	   OSDShard* sdata,
	   PGRef& pg,
	   [[maybe_unused]] ThreadPool::TPHandle& handle) final;
};

// 表示阻碍巡检继续的条件已解除。
class PGScrubUnblocked : public PGScrubItem {
 public:
  // 将解除阻塞事件归入原 PG 的排序槽位。
  PGScrubUnblocked(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubUnblocked"}
  {}
  // 在 PG 锁下转发解阻通知。
  void run(OSD* osd,
	   OSDShard* sdata,
	   PGRef& pg,
	   [[maybe_unused]] ThreadPool::TPHandle& handle) final;
};

// 让摘要更新的进度通过工作队列回到巡检器。
class PGScrubDigestUpdate : public PGScrubItem {
 public:
  // 保存摘要更新所属的 PG 和版本。
  PGScrubDigestUpdate(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubDigestUpdate"}
  {}
  // 通知巡检器检查摘要更新是否满足推进条件。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 表示副本巡检结果图已就绪。
class PGScrubGotReplMaps : public PGScrubItem {
 public:
  // 绑定收到副本结果时使用的版本。
  PGScrubGotReplMaps(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubGotReplMaps"}
  {}
  // 由目标 PG 转发结果就绪事件。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 把副本侧巡检启动工作交给分片调度。
class PGRepScrub : public PGScrubItem {
 public:
  // 绑定本次副本任务的激活令牌和版本。
  PGRepScrub(spg_t pg, epoch_t epoch_queued, Scrub::act_token_t op_token)
      : PGScrubItem{pg, epoch_queued, op_token, "PGRepScrub"}
  {}
  // 将启动请求连同令牌送入副本巡检流程。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 表示需要再次调度同一轮副本巡检。
class PGRepScrubResched : public PGScrubItem {
 public:
  // 续调沿用原令牌，排队期间可能已经切换到另一轮。
  PGRepScrubResched(spg_t pg, epoch_t epoch_queued, Scrub::act_token_t op_token)
      : PGScrubItem{pg, epoch_queued, op_token, "PGRepScrubResched"}
  {}
  // 向巡检器发出副本续调事件。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 表示副本侧等待的推送状态发生变化。
class PGScrubReplicaPushes : public PGScrubItem {
 public:
  // 这类通知只传版本，不附加副本启动令牌。
  PGScrubReplicaPushes(spg_t pg, epoch_t epoch_queued)
      : PGScrubItem{pg, epoch_queued, "PGScrubReplicaPushes"}
  {}
  // 转发副本推送进度，交由巡检器决定是否继续。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 把巡检结束通知排回 PG 所在分片。
class PGScrubScrubFinished : public PGScrubItem {
 public:
  // 保存待结束巡检对应的映射版本。
  PGScrubScrubFinished(spg_t pg, epoch_t epoch_queued)
    : PGScrubItem{pg, epoch_queued, "PGScrubScrubFinished"}
  {}
  // 执行时才向巡检器投递结束事件。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 请求巡检状态机选择下一个对象区间。
class PGScrubGetNextChunk : public PGScrubItem {
 public:
  // 后续区间选择仍关联原 PG 和发起版本。
  PGScrubGetNextChunk(spg_t pg, epoch_t epoch_queued)
    : PGScrubItem{pg, epoch_queued, "PGScrubGetNextChunk"}
  {}
  // 取得 PG 锁后再请求下一段巡检工作。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 标记选中的巡检区间仍忙。
class PGScrubChunkIsBusy : public PGScrubItem {
 public:
  // 将区间忙的判断结果与当时的版本一起排队。
  PGScrubChunkIsBusy(spg_t pg, epoch_t epoch_queued)
    : PGScrubItem{pg, epoch_queued, "PGScrubChunkIsBusy"}
  {}
  // 把忙状态交给巡检器决定后续等待。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 标记已选巡检区间可以使用。
class PGScrubChunkIsFree : public PGScrubItem {
 public:
  // 记录区间可用通知所属的 PG 和版本。
  PGScrubChunkIsFree(spg_t pg, epoch_t epoch_queued)
    : PGScrubItem{pg, epoch_queued, "PGScrubChunkIsFree"}
  {}
  // 重新持锁后向巡检器报告区间可用。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle) final;
};

// 本地恢复任务携带已预留的推送名额，丢弃和执行都要处理这笔预留。
class PGRecovery : public PGOpQueueable {
  // 记录本次恢复工作进入队列的时刻。
  utime_t time_queued;
  // 执行前用于判断 PG 在排队期间是否重置。
  epoch_t epoch_queued;
  // 按可启动的推送数量计，分片丢弃此项时也要归还。
  uint64_t reserved_pushes;
  // 恢复优先级用于分类，延时重排时还要原样传递。
  int priority;
public:
  // 把恢复预算、发起版本和优先级一起保留到选中目标 PG。
  PGRecovery(
    spg_t pg,
    epoch_t epoch_queued,
    uint64_t reserved_pushes,
    int priority)
    : PGOpQueueable(pg),
      time_queued(ceph_clock_now()),
      epoch_queued(epoch_queued),
      reserved_pushes(reserved_pushes),
      priority(priority) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGRecovery(pgid=" << get_pgid()
	       << " epoch_queued=" << epoch_queued
	       << " reserved_pushes=" << reserved_pushes
	       << ")";
  }
  std::string print() const final {
    return fmt::format(
	"PGRecovery(pgid={} epoch_queued={} reserved_pushes={})", get_pgid(),
	epoch_queued, reserved_pushes);
  }
  // 让未进入执行阶段的恢复工作也能由分片结算预留数。
  uint64_t get_reserved_pushes() const final {
    return reserved_pushes;
  }
  // 提供本轮排队的计时起点。
  utime_t get_time_queued() const final {
    return time_queued;
  }
  // 交由 OSD 决定立即启动恢复还是延时重排。
  void run(
    OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 按恢复优先级区分即时、降级恢复和尽力而为的任务。
  SchedulerClass get_scheduler_class() const final {
    return priority_to_scheduler_class(priority);
  }
};

// 将需要在 PG 锁下运行的恢复回调排入分片。
class PGRecoveryContext : public PGOpQueueable {
  // 从接管回调起计算等待时间。
  utime_t time_queued;
  // 未执行就丢弃时由智能指针销毁，执行时交由回调自行销毁。
  std::unique_ptr<GenContext<ThreadPool::TPHandle&>> c;
  // 保存回调排队版本，此项的执行入口只向回调传递线程句柄。
  epoch_t epoch;
  // 用提交者指定的恢复优先级选择服务类别。
  int priority;
public:
  // 接管裸指针的所有权，调用方不能再独立完成此回调。
  PGRecoveryContext(spg_t pgid,
		    GenContext<ThreadPool::TPHandle&> *c, epoch_t epoch,
		    int priority)
    : PGOpQueueable(pgid),
      time_queued(ceph_clock_now()),
      c(c), epoch(epoch), priority(priority) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGRecoveryContext(pgid=" << get_pgid()
	       << " c=" << c.get() << " epoch=" << epoch
	       << ")";
  }
  std::string print() const final {
    return fmt::format(
	"PGRecoveryContext(pgid={} c={} epoch={})", get_pgid(), (void*)c.get(), epoch);
  }
  // 回调等待时间与实际执行耗时分开计算。
  utime_t get_time_queued() const final {
    return time_queued;
  }
  // 用当前工作线程的句柄完成回调并释放 PG 锁。
  void run(
    OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 回调与同优先级的恢复工作使用相同分类规则。
  SchedulerClass get_scheduler_class() const final {
    return priority_to_scheduler_class(priority);
  }
};

// 把分批删除 PG 的工作放入分片，与同一 PG 的其他任务排序。
class PGDelete : public PGOpQueueable {
  // 用于构造删除事件的发送版本和请求版本。
  epoch_t epoch_queued;
public:
  // 固定删除目标及本次删除工作的版本。
  PGDelete(
    spg_t pg,
    epoch_t epoch_queued)
    : PGOpQueueable(pg),
      epoch_queued(epoch_queued) {}
  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGDelete(" << get_pgid()
	       << " e" << epoch_queued
	       << ")";
  }
  std::string print() const final {
    return fmt::format(
	"PGDelete(pgid={} epoch_queued={})", get_pgid(), epoch_queued);
  }
  // 交给 OSD 转成对等状态机的删除事件。
  void run(
    OSD *osd, OSDShard *sdata, PGRef& pg, ThreadPool::TPHandle &handle) final;
  // 删除任务本身按尽力而为类别调度。
  SchedulerClass get_scheduler_class() const final {
    return SchedulerClass::background_best_effort;
  }
};

// 封装来自网络的恢复消息，和本地预留推送名额的任务分开调度。
class PGRecoveryMsg : public PGOpQueueable {
  // 记录消息被封装为恢复工作项的时刻。
  utime_t time_queued;
  // 请求引用维持消息存活，直到移交 PG 或被丢弃。
  OpRequestRef op;

public:
  // 在 OSD 首次入队时接管恢复消息并开始计算队列延迟。
  PGRecoveryMsg(spg_t pg, OpRequestRef op)
    : PGOpQueueable(pg), time_queued(ceph_clock_now()), op(std::move(op)) {}

  // OSD 根据这份消息类型清单选择恢复包装或普通包装。
  static bool is_recovery_msg(OpRequestRef &op) {
    switch (op->get_req()->get_type()) {
    // 推送、推送应答和拉取都属于恢复数据交换。
    case MSG_OSD_PG_PUSH:
    case MSG_OSD_PG_PUSH_REPLY:
    case MSG_OSD_PG_PULL:
    // 回填、回填删除和扫描也使用恢复消息入口。
    case MSG_OSD_PG_BACKFILL:
    case MSG_OSD_PG_BACKFILL_REMOVE:
    case MSG_OSD_PG_SCAN:
      return true;
    // 其他类型交给普通消息项，纠删码读在该项内另行分类。
    default:
      return false;
    }
  }

  std::ostream &print(std::ostream &rhs) const final {
    return rhs << "PGRecoveryMsg(op=" << *(op->get_req()) << ")";
  }

  std::string print() const final {
    return fmt::format("PGRecoveryMsg(op={})", *(op->get_req()));
  }

  // 误投时分片仍可通过请求取得连接和发送版本。
  std::optional<OpRequestRef> maybe_get_op() const final {
    return op;
  }

  // 直接使用消息的优先级选择恢复服务类别。
  SchedulerClass get_scheduler_class() const final {
    return priority_to_scheduler_class(op->get_req()->get_priority());
  }

  // 让调度器取得本次恢复消息的排队起点。
  utime_t get_time_queued() const final {
    return time_queued;
  }

  // 选中后复用普通消息的 PG 分派入口。
  void run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle)
      final;
};

}  // namespace ceph::osd::scheduler

template <>
struct fmt::formatter<ceph::osd::scheduler::OpSchedulerItem> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(
      const ceph::osd::scheduler::OpSchedulerItem& opsi,
      FormatContext& ctx) const
  {
    // matching existing op_scheduler_item_t::operator<<() format
    using class_t =
	std::underlying_type_t<SchedulerClass>;
    const auto qos_cost = opsi.was_queued_via_mclock()
			      ? fmt::format(" qos_cost {}", opsi.qos_cost)
			      : "";
    const auto pushes =
	opsi.get_reserved_pushes()
	    ? fmt::format(" reserved_pushes {}", opsi.get_reserved_pushes())
	    : "";

    return fmt::format_to(
	ctx.out(), "OpSchedulerItem({} {} class_id {} prio {}{} cost {} e{}{})",
	opsi.get_ordering_token(), opsi.qitem->print(),
	static_cast<class_t>(opsi.get_scheduler_class()), opsi.get_priority(),
	qos_cost, opsi.get_cost(), opsi.get_map_epoch(), pushes);
  }
};
