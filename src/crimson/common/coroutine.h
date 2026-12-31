// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/coroutine.hh>

#include "crimson/common/errorator.h"
#include "crimson/common/interruptible_future.h"


namespace crimson {
namespace internal {

// 根据协程是否可中断、是否声明错误集，选出调用方收到的异步结果类型。
template <typename Interruptor, typename Errorator>
struct to_future {
  // 两种约束同时存在时把中断条件包在带错误集的结果之外。
  template <typename T>
  using future = crimson::interruptible::interruptible_future_detail<
    typename Interruptor::condition,
    typename Errorator::template future<T>>;
};

// 无中断条件时只保留错误集对返回值的约束。
template <typename Errorator>
struct to_future<void, Errorator> {
  template <typename T>
  using future = typename Errorator::template future<T>;
};


// 只检查中断时，内部结果沿用普通的 Seastar 异步值。
template <typename Interruptor>
struct to_future<Interruptor, void> {
  template <typename T>
  using future = ::crimson::interruptible::interruptible_future<
    typename Interruptor::condition, T>;
};

// 两项约束均为空时直接使用原生异步结果。
template <>
struct to_future<void, void> {
  template <typename T>
  using future = seastar::future<T>;
};


// 让等待器能检查外层协程的中断条件，无需知道具体条件类型。
template <typename Future>
struct cond_checker {
  // 捕获到的检查器由等待器独占，恢复取值后随等待器释放。
  using ref = std::unique_ptr<cond_checker>;
  // 空结果表示继续取原值，有值时用它替代原操作结果。
  virtual std::optional<Future> may_interrupt() = 0;
  // 允许通过抽象接口释放持有具体条件的对象。
  virtual ~cond_checker() = default;
};

// 在挂起点保存当前中断上下文，供恢复任务和等待器分别使用。
template <typename Interruptor>
struct interrupt_cond_capture {
  // 条件类型决定访问哪一份当前执行上下文。
  using InterruptCond = typename Interruptor::condition;
  // 协程帧保留条件引用，恢复执行前要重新安装它。
  interruptible::InterruptCondRef<InterruptCond> cond;

  // 把具体中断检查转换成等待器要求的结果类型。
  template <typename Future>
  struct type_erased_cond_checker final : cond_checker<Future> {
    // 单独持有挂起时的条件，避免恢复时误用其他任务留下的状态。
    interruptible::InterruptCondRef<InterruptCond> cond;

    // 从捕获的上下文取得一份条件引用。
    template <typename T>
    type_erased_cond_checker(T &&t) : cond(std::forward<T>(t)) {}

    // 让具体条件决定是否返回失败，例如 PG 已进入新区间。
    std::optional<Future> may_interrupt() final {
      return cond->template may_interrupt<Future>();
    }
  };

  // 挂起时同时准备恢复上下文和取值前的中断检查。
  template <typename Future>
  typename cond_checker<Future>::ref capture_and_get_checker() {
    // 可中断协程必须在已安装条件的执行范围内挂起。
    ceph_assert(interruptible::interrupt_cond<InterruptCond>.interrupt_cond);
    // 保存当前条件，后续任务切换不会改变这份引用。
    cond = interruptible::interrupt_cond<InterruptCond>.interrupt_cond;
    // 检查器按被等待结果的类型生成替代结果。
    return typename cond_checker<Future>::ref{
      new type_erased_cond_checker<Future>{cond}
    };
  }

  // 恢复用户代码前把原条件装回当前执行环境。
  void restore() {
    // 只有挂起阶段成功捕获条件才允许恢复。
    ceph_assert(cond);
    interruptible::interrupt_cond<InterruptCond>.set(cond);
  }

  // 退出一层中断上下文，嵌套计数降到零才清空当前条件。
  void reset() {
    interruptible::interrupt_cond<InterruptCond>.reset();
  }
};

// 不可中断的外层协程无需保留条件。
template <>
struct interrupt_cond_capture<void> {
  template <typename Future>
  typename cond_checker<Future>::ref capture_and_get_checker() {
    // 空检查器使恢复路径直接消费原结果。
    return nullptr;
  }
};

// 可中断协程限制到调度任务基类的外部转换，内部显式提供任务指针。
template <typename Interruptor>
struct seastar_task_ancestor : protected seastar::task {};

// 无中断上下文时允许直接作为普通调度任务使用。
template <>
struct seastar_task_ancestor<void> : public seastar::task {};

// 协程帧中的承诺对象同时承担结果交付和恢复调度。
template <typename Interruptor, typename Errorator, typename T>
class promise_base : public seastar_task_ancestor<Interruptor> {
protected:
  // 调用方等待的值和异常最终都写入这一个承诺。
  seastar::promise<T> _promise;

public:
  // 保存本协程挂起前的条件，供调度恢复时使用。
  interrupt_cond_capture<Interruptor> cond;

  // 等待器用外层错误集判断能否传播内层错误。
  using errorator_type = Errorator;
  // 保留中断策略类型以构造匹配的返回包装。
  using interruptor = Interruptor;
  // 错误集参数缺省时无需进行错误集合包含检查。
  static constexpr bool is_errorated = !std::is_void<Errorator>::value;
  // 只有配置中断策略才在任务切换时恢复和撤出条件。
  static constexpr bool is_interruptible = !std::is_void<Interruptor>::value;

  // 把协程的两项策略绑定到返回类型选择器。
  using _to_future =  to_future<Interruptor, Errorator>;

  // 允许同一策略组合用于有值和无值的异步结果。
  template <typename U=void>
  using future = typename _to_future::template future<U>;

  // 承诺随协程帧原地构造，已登记的恢复任务依赖其地址稳定。
  promise_base() = default;
  promise_base(promise_base&&) = delete;
  promise_base(const promise_base&) = delete;

  // 把已有异常直接送到调用方持有的异步结果。
  void set_exception(std::exception_ptr&& eptr) noexcept {
    _promise.set_exception(std::move(eptr));
  }

  // 协程体没有捕获的异常也通过承诺传给等待方。
  void unhandled_exception() noexcept {
    _promise.set_exception(std::current_exception());
  }

  // 创建协程时先把承诺对应的结果交给返回类型包装。
  future<T> get_return_object() noexcept {
    return _promise.get_future();
  }

  // 创建后立即进入协程体，直到遇到真正需要挂起的等待点。
  std::suspend_never initial_suspend() noexcept { return { }; }
  // 完成后不在最终挂起点保留协程帧。
  std::suspend_never final_suspend() noexcept { return { }; }

  // 反应器调度到本任务时恢复协程，直到再次挂起或结束。
  void run_and_dispose() noexcept final {
    // 可中断路径先恢复原条件，供协程内嵌套调用继承。
    if constexpr (is_interruptible) {
      cond.restore();
    }
    // 从帧内承诺找回协程句柄并继续执行。
    auto handle = std::coroutine_handle<promise_base>::from_promise(*this);
    handle.resume();
    // 本次执行已经交回控制权，配对释放恢复时增加的那层引用。
    if constexpr (is_interruptible) {
      cond.reset();
    }
  }

  // 向调度器暴露正在等待本协程结果的下游任务。
  seastar::task *waiting_task() noexcept override {
    return _promise.waiting_task();
  }
  // 把当前承诺作为待唤醒任务交给被等待的结果。
  seastar::task *get_seastar_task() { return this; }
};

// 有返回值的协程把返回表达式转交给承诺。
template <typename Interruptor, typename Errorator, typename T=void>
class coroutine_traits {
public:
  // 编译器用这个具体承诺类型连接协程体与公共调度逻辑。
  class promise_type final : public promise_base<Interruptor, Errorator, T> {
    using base = promise_base<Interruptor, Errorator, T>;
  public:
    // 正常返回时原样转发值，唤醒等待结果的一方。
    template <typename... U>
    void return_value(U&&... value) {
      base::_promise.set_value(std::forward<U>(value)...);
    }
  };
};


// 无返回值的协程只需交付成功完成信号。
template <typename Interruptor, typename Errorator>
class coroutine_traits<Interruptor, Errorator> {
public:
  // 沿用相同的异常传播和任务恢复机制，结果类型为空。
  class promise_type final : public promise_base<Interruptor, Errorator, void> {
    using base = promise_base<Interruptor, Errorator, void>;
  public:
    // 执行空返回时令承诺成功完成。
    void return_void() noexcept {
      base::_promise.set_value();
    }
  };
};

// 等待器接管异步结果，决定能否直接取值以及挂起后如何恢复。
template <typename Interruptor, typename Errorator,
	  bool CheckPreempt, typename T=void>
struct awaiter {
  // 带错误集的结果需验证外层能承接所有声明错误。
  static constexpr bool is_errorated = !std::is_void<Errorator>::value;
  // 中断策略参与等待结果的类型选择，实际检查器由外层承诺提供。
  static constexpr bool is_interruptible = !std::is_void<Interruptor>::value;

  // 按被等待操作的策略还原其具体结果类型。
  template <typename U=void>
  using future = typename to_future<Interruptor, Errorator>::template future<U>;

  // 保留原操作的结果直到恢复时决定是否采用它。
  future<T> _future;

  // 仅经过挂起路径才可能取得检查器，直接就绪时保持为空。
  typename cond_checker<future<T>>::ref checker;
public:
  // 移动接管唯一的取值机会，等待期间不再复制或搬动等待器。
  explicit awaiter(future<T>&& f) noexcept : _future(std::move(f)) { }

  awaiter(const awaiter&) = delete;
  awaiter(awaiter&&) = delete;

  // 结果已就绪且无需让出执行权时跳过挂起，失败也属于已就绪。
  bool await_ready() const noexcept {
    return _future.available() && (!CheckPreempt || !seastar::need_preempt());
  }

  // 挂起时校验错误边界，并把恢复任务交给结果或调度队列。
  template <typename U>
  void await_suspend(std::coroutine_handle<U> hndl) noexcept {
    // 有声明错误时，外层协程的错误集必须覆盖被等待操作的错误集。
    if constexpr (is_errorated) {
      using dest_errorator_t  = typename U::errorator_type;
      static_assert(dest_errorator_t::template contains_once_v<Errorator>,
		    "conversion is possible to more-or-eq errorated future!");
    }

    // 从外层承诺捕获条件，即使本次仅因调度让步而挂起也要检查。
    checker =
      hndl.promise().cond.template capture_and_get_checker<future<T>>();
    // 结果尚未就绪时登记恢复任务，由结果完成触发调度。
    if (!CheckPreempt || !_future.available()) {
      _future.set_coroutine(*hndl.promise().get_seastar_task());
    } else {
      // 结果已经可取但需要让步，直接重新排队，无需等待新的完成通知。
      ::seastar::schedule(hndl.promise().get_seastar_task());
    }
  }

  // 恢复取值时优先采用检查器返回的中断结果。
  T await_resume() {
    // 未挂起或外层没有条件时跳过检查，继续使用原结果。
    if (auto maybe_fut = checker ? checker->may_interrupt() : std::nullopt) {
      // silence warning that we are discarding an exceptional future
      // 中断覆盖原失败前先消费原异常，避免留下未处理的失败结果。
      if (_future.failed()) _future.get_exception();
      // 带错误集的包装通过底层取值接口把中断传入协程。
      if constexpr (is_errorated) {
	return (T)maybe_fut->unsafe_get();
      } else {
	// 普通结果按标准取值路径抛出中断。
	return (T)maybe_fut->get();
      }
    } else {
      // 没有中断时取回原值，带错误集的失败在此进入协程异常路径。
      if constexpr (is_errorated) {
	return (T)_future.unsafe_get();
      } else {
	// 普通等待直接交付原操作的成功值或异常。
	return (T)_future.get();
      }
    }
  }
};

}
}

// 带错误集的等待从包装中提取声明类型，并启用调度让步检查。
template <template <typename> typename Container, typename T>
auto operator co_await(
  Container<crimson::errorated_future_marker<T>> f) noexcept {
  using Errorator = typename seastar::futurize<decltype(f)>::errorator_type;
  return crimson::internal::awaiter<void, Errorator, true, T>(std::move(f));
}

// 仅含中断条件的等待保留条件类型，无需声明额外业务错误。
template <typename InterruptCond, typename T>
auto operator co_await(
  crimson::interruptible::interruptible_future_detail<
    InterruptCond, seastar::future<T>
  > f) noexcept {
  return crimson::internal::awaiter<
    crimson::interruptible::interruptor<InterruptCond>, void, true, T>(
  std::move(f));
}

// 同时带中断和错误集时拆出基础错误集，避免重复包装中断。
template <template <typename> typename Container,
	  typename InterruptCond, typename T>
auto operator co_await(
  crimson::interruptible::interruptible_future_detail<
    InterruptCond, Container<crimson::errorated_future_marker<T>>
  > f) noexcept {
  using Errorator = typename seastar::futurize<decltype(f)>::errorator_type;
  return crimson::internal::awaiter<
    crimson::interruptible::interruptor<InterruptCond>,
    typename Errorator::base_ertr, true, T>(
  std::move(f));
}

namespace std {

// 让编译器为只声明错误集的返回类型选择相应承诺。
template <template <typename> typename Container,
	  typename T, typename... Args>
class coroutine_traits<Container<crimson::errorated_future_marker<T>>, Args...> :
    public crimson::internal::coroutine_traits<
      void,
      typename seastar::futurize<
	Container<crimson::errorated_future_marker<T>>
	>::errorator_type,
  T> {};

// 可中断的普通结果需要保存中断条件，无须再套错误集。
template <typename InterruptCond,
	  typename T, typename... Args>
class coroutine_traits<
  crimson::interruptible::interruptible_future_detail<
    InterruptCond, seastar::future<T>
    >, Args...> : public crimson::internal::coroutine_traits<
  crimson::interruptible::interruptor<InterruptCond>,
  void,
  T> {};

// 组合返回类型同时保留中断策略和基础错误集，供嵌套等待校验。
template <template <typename> typename Container,
	  typename InterruptCond,
	  typename T, typename... Args>
class coroutine_traits<
  crimson::interruptible::interruptible_future_detail<
    InterruptCond, Container<crimson::errorated_future_marker<T>>
    >, Args...> :
    public crimson::internal::coroutine_traits<
      crimson::interruptible::interruptor<InterruptCond>,
      typename seastar::futurize<
        crimson::interruptible::interruptible_future_detail<
	  InterruptCond,
          Container<crimson::errorated_future_marker<T>>
	  >
      >::errorator_type::base_ertr,
      T> {};
}
