// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include "include/types.h"
#include "crimson/common/errorator.h"
#include "crimson/common/exception.h"
#include "crimson/common/type_helpers.h"

namespace crimson::osd {

class PG;

/**
 * IOInterruptCondition
 *
 * Encapsulates logic for determining whether a continuation chain
 * started at <epoch_started> should be halted for once of two reasons:
 * 1. PG instance is stopping (includes if OSD is shutting down)
 * 2. A map advance has caused an interval change since <epoch_started>
 *
 * <epoch_started> should be the epoch at which the operation was logically
 * started, which may or may not pg->get_osdmap_epoch() at the time at which
 * with_interruption is actually invoked.
 */
// 每次续接异步操作前，用所属 PG 和逻辑起点判断原执行条件是否仍成立。
class IOInterruptCondition {
public:
  // 调用方提供这次操作开始时的地图版本。
  IOInterruptCondition(Ref<PG>& pg, epoch_t epoch_started);
  // 在能看到完整 PG 定义的实现文件中释放引用。
  ~IOInterruptCondition();

  /**
   * new_interval_created()
   *
   * Returns true iff the pg has entered a new interval since <epoch_started>
   * (<epoch_started> < pg->get_interval_start_epoch())
   */
  // 只有本次操作早于当前区间起点才算跨区间。
  bool new_interval_created();

  /// true iff pg->stopping
  // 查询宿主是否进入停止流程。
  bool is_stopping();

  /**
   * is_primary
   *
   * True iff the pg is still primary.  Used to populate
   * ::crimson::common::actingset_changed upon interval change
   * to indicate whether client IOs should be requeued.
   */
  // 为区间变化异常提供当前主副本身份。
  bool is_primary();

  // 有中断时返回携带异常的 future，供框架跳过原回调。
  template <typename Fut>
  std::optional<Fut> may_interrupt() {
    // 区间变化和停止同时成立时优先报告区间变化。
    if (new_interval_created()) {
      // 将此刻是否仍为主副本传给异常处理方。
      return seastar::futurize<Fut>::make_exception_future(
        ::crimson::common::actingset_changed(is_primary()));
    }
    // 未跨区间也可能因 PG 停止而失去继续执行的条件。
    if (is_stopping()) {
      return seastar::futurize<Fut>::make_exception_future(
        ::crimson::common::system_shutdown_exception());
    }
    // 空值允许框架继续执行原回调。
    return std::optional<Fut>();
  }

  // 编译期只把这两种异常类型归为本条件的中断。
  template <typename T>
  static constexpr bool is_interruption_v =
    std::is_same_v<T, ::crimson::common::actingset_changed>
    || std::is_same_v<T, ::crimson::common::system_shutdown_exception>;

  // 只有异常指针时按实际类型识别中断，普通业务错误走原错误路径。
  static bool is_interruption(std::exception_ptr& eptr) {
    return (*eptr.__cxa_exception_type() ==
            typeid(::crimson::common::actingset_changed) ||
            *eptr.__cxa_exception_type() ==
            typeid(::crimson::common::system_shutdown_exception));
  }

private:
  // 持有强引用，保证挂起后仍可读取同一 PG 的状态。
  Ref<PG> pg;
  // 以地图纪元为单位保存逻辑起点，后续检查不随地图推进而更新。
  epoch_t epoch_started;
};

} // namespace crimson::osd
