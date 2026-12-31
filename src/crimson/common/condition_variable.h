// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/loop.hh>

#include "crimson/common/interruptible_future.h"

namespace crimson {

// 在可中断循环中等待条件成立，通知只触发复查。
class condition_variable : public seastar::condition_variable {
public:
  // 谓词同步检查可执行条件，动作须返回携带中断条件和错误集的异步结果。
  template <typename Pred, typename Func>
  auto wait(
    Pred&& pred,
    Func&& action) noexcept {
    // 从动作的返回类型推导循环允许传播的错误和中断。
    using func_result_t = std::invoke_result_t<Func>;
    using intr_errorator_t = typename func_result_t::interrupt_errorator_type;
    using intr_cond_t = typename func_result_t::interrupt_cond_type;
    using interruptor = crimson::interruptible::interruptor<intr_cond_t>;
    // 循环持有谓词和动作，跨越多次唤醒仍能复用。
    return interruptor::repeat(
      [this, pred=std::forward<Pred>(pred),
      action=std::forward<Func>(action)]()
      -> typename intr_errorator_t::template future<seastar::stop_iteration> {
      // 条件尚未满足时只登记等待，不提前调用动作。
      if (!pred()) {
	// 普通等待完成后继续下一轮，多个等待者被唤醒时各自重新判断。
	return seastar::condition_variable::wait().then([] {
	  return seastar::make_ready_future<
	    seastar::stop_iteration>(seastar::stop_iteration::no);
	});
      } else {
	// 条件成立就启动动作，仅在其成功后结束循环，失败沿链上传。
	return action().si_then([] {
	  return seastar::make_ready_future<
	    seastar::stop_iteration>(seastar::stop_iteration::yes);
	});
      }
    });
  }
};

} // namespace crimson
