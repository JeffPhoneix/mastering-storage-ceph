// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/statechart/event_base.hpp>

#include "crimson/net/Connection.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/common/type_helpers.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg.h"

namespace crimson::osd {
class PG;
class ShardServices;

// 共用启动延迟和区间中断边界，具体恢复策略决定是否继续下一轮。
template <class T>
class BackgroundRecoveryT : public PhasedOperationT<T> {
public:
  // 紧急恢复和日志恢复共用操作类别，调度类别另行保存。
  static constexpr OperationTypeCode type = OperationTypeCode::background_recovery;

  // 固定启动时的映射版本，延迟后仍按原版本判断是否过期。
  BackgroundRecoveryT(
    Ref<PG> pg,
    ShardServices &ss,
    epoch_t epoch_started,
    SchedulerClass scheduler_class, float delay = 0);

  virtual void print(std::ostream &) const;
  // 返回整个循环的结束信号，中断也会结束循环。
  seastar::future<> start();

protected:
  // 强引用确保等待期间可以检查同一个 PG 的区间。
  Ref<PG> pg;
  // 各轮共用的起始映射版本，不能随新映射刷新。
  const epoch_t epoch_started;
  // 首轮前等待的秒数，零表示直接开始。
  float delay = 0;

private:
  virtual void dump_detail(Formatter *f) const;
  // 按当前 PG 的平均对象大小估算单次调度成本。
  crimson::osd::scheduler::params_t get_scheduler_params() const {
    // 用本 PG 的总字节数除以对象数，对象数为零或均值不足一字节时取一。
    int cost = static_cast<int>(std::max<int64_t>(1, pg->get_average_object_size()));
    // 恢复优先级取自 PG，所有者编号固定为零。
    unsigned priority = pg->get_recovery_op_priority();

    return {
      cost, // cost
      priority, // priority
      0, // owner
      scheduler_class
    };
  }
  // 可中断结果中的停止标志决定外层循环是否再调用一次。
  using do_recovery_ret_t = typename PhasedOperationT<T>::template interruptible_future<seastar::stop_iteration>;
  // 派生类负责发起一次单对象恢复或一批日志恢复。
  virtual do_recovery_ret_t do_recovery() = 0;
  // 借用启动操作的分片服务，启动循环本身没有用它申请配额。
  ShardServices &ss;
  // 保存构造时选择的调度类别，供组装参数使用。
  const SchedulerClass scheduler_class;
};

/// represent a recovery initiated for serving a client request
///
/// unlike @c PglogBasedRecovery, @c UrgentRecovery is not throttled
/// by the scheduler. and it utilizes @c RecoveryBackend directly to
/// recover the unreadable object.
class UrgentRecovery final : public BackgroundRecoveryT<UrgentRecovery> {
public:
  // 绑定阻塞客户端的具体对象和所需版本。
  UrgentRecovery(
    const hobject_t& soid,
    const eversion_t& need,
    Ref<PG> pg,
    ShardServices& ss,
    epoch_t epoch_started);
  void print(std::ostream&) const final;

  // 将本次对象恢复的等待关联到紧急请求。
  std::tuple<
    RecoveryBackend::RecoveryBlockingEvent
  > tracking_events;

private:
  void dump_detail(Formatter* f) const final;
  // 只尝试指定对象，完成后不扫描其余缺失项。
  interruptible_future<seastar::stop_iteration> do_recovery() override;
  // 复制对象标识，避免异步恢复依赖调用者的局部变量。
  const hobject_t soid;
  // 缺失记录要求恢复到的对象版本，与映射版本分开。
  const eversion_t need;
};

// 按 PG 缺失日志分批恢复，回填另有执行路径。
class PglogBasedRecovery final : public BackgroundRecoveryT<PglogBasedRecovery> {
public:
  // 允许启动方指定第一批之前的等待时间。
  PglogBasedRecovery(
    Ref<PG> pg,
    ShardServices &ss,
    epoch_t epoch_started,
    float delay = 0);

  // 每批恢复向后端传递此操作的等待触发器。
  std::tuple<
    RecoveryBackend::RecoveryBlockingEvent
  > tracking_events;

  // 只设置协作取消标志，已发出的恢复仍由处理器等待。
  void cancel() {
    cancelled = true;
  }

  // 批次处理器在发起前和等待结束后检查取消状态。
  bool is_cancelled() const {
    return cancelled;
  }

  // 供恢复处理器复查启动以来 PG 是否已重置。
  epoch_t get_epoch_started() const {
    return epoch_started;
  }
private:
  // 返回本批处理结果，由基类决定是否再跑一批。
  interruptible_future<seastar::stop_iteration> do_recovery() override;
  // 新操作默认可执行，取消后不在此实例上复位。
  bool cancelled = false;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PglogBasedRecovery> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::osd::UrgentRecovery> : fmt::ostream_formatter {};
template <class T> struct fmt::formatter<crimson::osd::BackgroundRecoveryT<T>> : fmt::ostream_formatter {};
#endif
