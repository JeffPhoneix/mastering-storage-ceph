// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>

#include "messages/MOSDOp.h"

#include "crimson/osd/pg.h"
#include "crimson/osd/shard_services.h"
#include "common/Formatter.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/osd_operations/background_recovery.h"

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::UrgentRecovery> {
    static std::tuple<> get_backends() {
      return {};
    }
  };

  template <>
  struct EventBackendRegistry<osd::PglogBasedRecovery> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

SET_SUBSYS(osd);

namespace crimson::osd {

// 保存 PG、起始版本和调度选项，构造阶段还没有发起对象恢复。
template <class T>
BackgroundRecoveryT<T>::BackgroundRecoveryT(
  Ref<PG> pg,
  ShardServices &ss,
  epoch_t epoch_started,
  SchedulerClass scheduler_class,
  float delay)
  : pg(pg),
    epoch_started(epoch_started),
    delay(delay),
    ss(ss),
    scheduler_class(scheduler_class)
{}

template <class T>
void BackgroundRecoveryT<T>::print(std::ostream &lhs) const
{
  lhs << "BackgroundRecovery(" << pg->get_pgid() << ")";
}

template <class T>
void BackgroundRecoveryT<T>::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg->get_pgid();
  f->open_object_section("recovery_detail");
  {
    // TODO pg->dump_recovery_state(f);
  }
  f->close_section();
}

// 在可选延迟之后反复运行派生策略，每轮沿用同一中断基准。
template <class T>
seastar::future<> BackgroundRecoveryT<T>::start()
{
  // 以具体操作类型的强引用覆盖休眠和后续异步循环。
  typename T::IRef ref = static_cast<T*>(this);
  using interruptor = typename T::interruptor;

  LOG_PREFIX(BackgroundRecoveryT<T>::start);
  DEBUGDPPI("{}: start", *pg, *this);
  // 零延迟时使用已就绪结果，直接衔接首轮。
  auto maybe_delay = seastar::now();
  // 非零延迟只生效一次，按秒换算并四舍五入到毫秒。
  if (delay) {
    maybe_delay = seastar::sleep(
      std::chrono::milliseconds(std::lround(delay * 1000)));
  }
  // 休眠结束才建立每轮中断边界，期间 PG 可能已经重置。
  return maybe_delay.then([ref, this] {
    // 只有本轮返回继续标志才会再调用恢复策略。
    return seastar::repeat([ref, this] {
      // 停机或跨入新区间会打断按旧版本开始的恢复。
      return interruptor::with_interruption([this] {
       // 具体策略决定本轮等待单个对象还是一批对象。
       return do_recovery();
      // 将区间或停机中断转为停止循环，不能据此推断对象已经恢复。
      }, [](std::exception_ptr) {
       return seastar::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::yes);
      }, pg, epoch_started);
    });
  });
}

// 客户端等待的恢复使用立即类别，默认不延迟。
UrgentRecovery::UrgentRecovery(
    const hobject_t& soid,
    const eversion_t& need,
    Ref<PG> pg,
    ShardServices& ss,
    epoch_t epoch_started)
  : BackgroundRecoveryT{pg, ss, epoch_started,
                        SchedulerClass::immediate},
    soid{soid}, need(need)
{
}

// 在仍有效的区间内尝试一次指定版本的对象恢复。
UrgentRecovery::interruptible_future<seastar::stop_iteration>
UrgentRecovery::do_recovery()
{
  LOG_PREFIX(UrgentRecovery::do_recovery);
  DEBUGDPPI("{}: {}", *pg, __func__, *this);
  // PG 已删除或启动版本早于最近重置时，不能再按旧缺失信息恢复。
  if (pg->has_reset_since(epoch_started)) {
    return seastar::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::yes);
  }

  // 先由 PG 查找未知来源，再进入可中断的对象恢复回调。
  return pg->find_unfound(epoch_started
  ).then_interruptible([this] {
    // 将本轮等待挂到恢复后端的阻塞事件上。
    return with_blocking_event<RecoveryBackend::RecoveryBlockingEvent,
			       interruptor>([this] (auto&& trigger) {
      // 已有恢复就共用等待，新任务若要恢复删除记录则走 recover_delete，普通对象传 false 跳过后台限流。
      return pg->get_recovery_handler()->recover_missing(
	trigger, soid, need, false);
    }).then_interruptible([] {
      // 普通对象恢复的异常可被 recover_missing 吸收，这里只结束本次尝试，不重试。
      return seastar::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::yes);
    });
  });
}

void UrgentRecovery::print(std::ostream &lhs) const
{
  lhs << "UrgentRecovery(" << pg->get_pgid() << ", "
    << soid << ", v" << need << ", epoch_started: "
    << epoch_started << ")";
}

void UrgentRecovery::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg->get_pgid();
  f->open_object_section("recovery_detail");
  {
    f->dump_stream("oid") << soid;
    f->dump_stream("version") << need;
  }
  f->close_section();
}

// 将日志驱动的恢复标为后台类别，并沿用调用方给出的启动延迟。
PglogBasedRecovery::PglogBasedRecovery(
  Ref<PG> pg,
  ShardServices &ss,
  const epoch_t epoch_started,
  float delay)
  : BackgroundRecoveryT(
      std::move(pg),
      ss,
      epoch_started,
      SchedulerClass::background_recovery,
      delay)
{}

// 让恢复处理器按批次上限选择主分片和副本的缺失项。
PglogBasedRecovery::interruptible_future<seastar::stop_iteration>
PglogBasedRecovery::do_recovery()
{
  LOG_PREFIX(PglogBasedRecovery::do_recovery);
  DEBUGDPPI("{}: {}", *pg, __func__, *this);
  // 每批开始都复查 PG 是否已删除或重置，防止继续使用旧缺失集。
  if (pg->has_reset_since(epoch_started)) {
    return seastar::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::yes);
  }
  // 先分派查找缺失来源所需的消息，无需等所有未知对象都有来源才启动本批。
  return pg->find_unfound(epoch_started
  ).then_interruptible([this] {
    // 让批内后端等待归属本次日志恢复操作。
    return with_blocking_event<RecoveryBackend::RecoveryBlockingEvent,
			       interruptor>([this] (auto&& trigger) {
      // 主分片先用批次额度，余量留给副本，处理器在整批等待前后检查重置和取消。
      // 正常批次仍有缺失才继续，否则由处理器请求回填或通知所有副本已恢复。
      return pg->get_recovery_handler()->start_recovery_ops(
	trigger,
	*this,
	// 配置限制单批启动的恢复数量，不是字节数。
	crimson::common::local_conf()->osd_recovery_max_single_start);
    });
  });
}

template class BackgroundRecoveryT<UrgentRecovery>;
template class BackgroundRecoveryT<PglogBasedRecovery>;

} // namespace crimson::osd
