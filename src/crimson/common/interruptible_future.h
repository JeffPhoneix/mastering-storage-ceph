// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future-util.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/thread.hh>

#include "crimson/common/log.h"
#include "crimson/common/errorator.h"
#ifndef NDEBUG
#define INTR_FUT_DEBUG(FMT_MSG, ...) crimson::get_logger(\
  ceph_subsys_crimson_interrupt).trace(FMT_MSG, ##__VA_ARGS__)
#else
#define INTR_FUT_DEBUG(FMT_MSG, ...)
#endif

// The interrupt condition generally works this way:
//
//  1. It is created by call_with_interruption_impl method, and is recorded in the thread
//     local global variable "::crimson::interruptible::interrupt_cond".
//  2. Any continuation that's created within the execution of the continuation
//     that calls the call_with_interruption_impl method will capture the "interrupt_cond";
//     and when they starts to run, they will put that capture interruption condition
//     into "::crimson::interruptible::interrupt_cond" so that further continuations
//     created can also capture the interruption condition;
//  3. At the end of the continuation run, the global "interrupt_cond" will be cleared
//     to prevent other continuations that are not supposed to be interrupted wrongly
//     capture an interruption condition.
// With this approach, continuations capture the interrupt condition at their creation,
// restore the interrupt conditions at the beginning of their execution and clear those
// interrupt conditions at the end of their execution. So the global "interrupt_cond"
// only hold valid interrupt conditions when the corresponding continuations are actually
// running after which it gets cleared. Since continuations can't be executed simultaneously,
// different continuation chains won't be able to interfere with each other.
//
// The global "interrupt_cond" can work as a signal about whether the continuation
// is supposed to be interrupted, the reason that the global "interrupt_cond"
// exists is that there may be this scenario:
//
//     Say there's some method PG::func1(), in which the continuations created may
//     or may not be supposed to be interrupted in different situations. If we don't
//     have a global signal, we have to add an extra parameter to every method like
//     PG::func1() to indicate whether the current run should create to-be-interrupted
//     continuations or not.
//
// interruptor::with_interruption() and helpers can be used by users to wrap a future in
// the interruption machinery.

namespace crimson::os::seastore {
  // 存储事务冲突有独立的条件类型，可与上层请求的中断条件并存。
  class TransactionConflictCondition;
}

namespace crimson::osd {
  // 请求链用此条件判断所属 PG 是否已换区间或正在停止。
  class IOInterruptCondition;
}

// GCC tries to instantiate
// seastar::lw_shared_ptr<crimson::os::seastore::TransactionConflictCondition>.
// but we *may* not have the definition of TransactionConflictCondition at this moment,
// a full specialization for lw_shared_ptr_accessors helps to bypass the default
// lw_shared_ptr_accessors implementation, where std::is_base_of<.., T> is used.
namespace seastar::internal {
  // 条件类型尚未完整定义时，避免通过基类关系推导共享指针访问方式。
  template<>
  struct lw_shared_ptr_accessors<::crimson::os::seastore::TransactionConflictCondition, void>
    : lw_shared_ptr_accessors_no_esft<::crimson::os::seastore::TransactionConflictCondition>
  {};
}

namespace crimson::interruptible {
  // 由中断条件和底层结果类型共同选择回调包装实现。
  template<typename InterruptCond, typename FutureType>
  class interruptible_future_detail;
}
namespace seastar::impl {
  // 让汇合工具识别可中断结果后继续检查元组的其余成员。
  template <typename InterruptCond, typename FutureType, typename... Rest>
  struct is_tuple_of_futures<std::tuple<crimson::interruptible::interruptible_future_detail<InterruptCond, FutureType>, Rest...>>
    : is_tuple_of_futures<std::tuple<Rest...>> {};
}

namespace crimson::interruptible {

// 区分直接构造成功结果与接管已有失败状态的入口。
struct ready_future_marker {};
// 用此标记选择异常构造路径，避免把异常当成正常值。
struct exception_future_marker {};

// 按条件类型声明可访问包装内部状态的构造器。
template <typename InterruptCond>
class interruptible_future_builder;

// 同一条件类型的入口、循环和等待共用一组操作。
template <typename InterruptCond>
struct interruptor;

// 同一分片上的后续回调共享条件对象，挂起期间由捕获的引用维持其寿命。
template <typename InterruptCond>
using InterruptCondRef = seastar::lw_shared_ptr<InterruptCond>;

// 维护当前线程正在执行的同类回调所处的中断上下文。
template <typename InterruptCond>
struct interrupt_cond_t {
  // 仅在执行期间提供给新注册的回调捕获。
  InterruptCondRef<InterruptCond> interrupt_cond;
  // 计数表示同步嵌套的进入深度，未运行的回调不占这一层。
  uint64_t ref_count = 0;
  // 进入执行段时安装条件，允许已就绪的后续回调同步重入。
  void set(
    InterruptCondRef<InterruptCond>& ic) {
    INTR_FUT_DEBUG(
      "{}: going to set interrupt_cond: {}, ic: {}",
      __func__,
      (void*)interrupt_cond.get(),
      (void*)ic.get());
    // 最外层进入才写入线程槽，内层沿用已有对象。
    if (!interrupt_cond) {
      interrupt_cond = ic;
    }
    // 同类型条件不能在嵌套调用中悄悄换成另一笔请求。
    assert(interrupt_cond.get() == ic.get());
    // 每次进入都要与一次退出配对。
    ref_count++;
    INTR_FUT_DEBUG(
      "{}: interrupt_cond: {}, ref_count: {}",
      __func__,
      (void*)interrupt_cond.get(),
      ref_count);
  }
  // 退出当前执行层，仍有外层调用时保留它的条件。
  void reset() {
    // 防止未进入就退出造成无符号计数下溢。
    assert(ref_count >= 1);
    // 只有最后一层退出才清除线程上的可见条件。
    if (--ref_count == 0) {
      INTR_FUT_DEBUG(
	"{}: clearing interrupt_cond: {},{}",
        __func__,
	(void*)interrupt_cond.get(),
	typeid(InterruptCond).name());
      // 后续回调依靠各自捕获的引用恢复上下文。
      interrupt_cond.release();
    } else {
      INTR_FUT_DEBUG(
	"{}: end without clearing interrupt_cond: {},{}, ref_count: {}",
        __func__,
	(void*)interrupt_cond.get(),
	typeid(InterruptCond).name(),
	ref_count);
    }
  }
};

// 按线程和条件类型隔离活动槽，同一分片轮流运行的请求仍须显式切换。
template <typename InterruptCond>
thread_local interrupt_cond_t<InterruptCond> interrupt_cond;

// PG 请求使用独立实例保存当前执行段的区间条件。
extern template thread_local interrupt_cond_t<crimson::osd::IOInterruptCondition>
interrupt_cond<crimson::osd::IOInterruptCondition>;

// 事务冲突的嵌套计数与 PG 区间检查分开维护。
extern template thread_local interrupt_cond_t<crimson::os::seastore::TransactionConflictCondition>
interrupt_cond<crimson::os::seastore::TransactionConflictCondition>;

// 具体行为由普通结果和带错误集合的结果两种特化提供。
template <typename InterruptCond, typename FutureType>
class [[nodiscard]] interruptible_future_detail {};

// 默认把未包装的返回类型交给后续适配逻辑。
template <typename FutureType>
struct is_interruptible_future : public std::false_type {};

// 识别已绑定中断条件的结果，防止再套一层包装。
template <typename InterruptCond, typename FutureType>
struct is_interruptible_future<
  interruptible_future_detail<
    InterruptCond,
    FutureType>>
  : public std::true_type {};
// 用类型约束区分可中断结果与其他值。
template <typename FutureType>
concept IsInterruptibleFuture = is_interruptible_future<FutureType>::value;
// 在实际调用前推导回调的结果是否已携带中断语义。
template <typename Func, typename... Args>
concept InvokeReturnsInterruptibleFuture =
  IsInterruptibleFuture<std::invoke_result_t<Func, Args...>>;

namespace internal {

// 在回调即将执行时检查捕获的条件，决定继续调用还是直接返回失败。
template <typename InterruptCond, typename Func, typename... Args>
auto call_with_interruption_impl(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func, Args&&... args)
{
  // 中断分支须产生与正常调用兼容的异步结果。
  using futurator_t = seastar::futurize<std::invoke_result_t<Func, Args...>>;
  // there might be a case like this:
  // 	with_interruption([] {
  // 		interruptor::do_for_each([] {
  // 			...
  // 			return interruptible_errorated_future();
  // 		}).safe_then_interruptible([] {
  // 			...
  // 		});
  // 	})
  // In this case, as crimson::do_for_each would directly do futurize_invoke
  // for "call_with_interruption", we have to make sure this invocation would
  // not errorly release ::crimson::interruptible::interrupt_cond<InterruptCond>

  // If there exists an interrupt condition, which means "Func" may not be
  // permitted to run as a result of the interruption, test it. If it does
  // need to be interrupted, return an interruption; otherwise, restore the
  // global "interrupt_cond" with the interruption condition, and go ahead
  // executing the Func.
  // 进入此路径前须已从所属调用链捕获条件。
  assert(interrupt_condition);
  // 例如请求起始版本早于当前 PG 区间起点时，区间条件会返回失败结果。
  auto fut = interrupt_condition->template may_interrupt<
    typename futurator_t::type>();
  INTR_FUT_DEBUG(
    "call_with_interruption_impl: may_interrupt: {}, "
    "local interrupt_condition: {}, "
    "global interrupt_cond: {},{}",
    (bool)fut,
    (void*)interrupt_condition.get(),
    (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
    typeid(InterruptCond).name());
  // 命中中断就跳过业务回调，底层已经发出的操作不会在此被撤销。
  if (fut) {
    return std::move(*fut);
  }
  // 临时安装捕获的条件，供回调内新接入的异步步骤继承。
  interrupt_cond<InterruptCond>.set(interrupt_condition);

  // 将同步返回、抛出和异步返回统一成可传递的结果。
  auto fut2 = seastar::futurize_invoke(
      std::forward<Func>(func),
      std::forward<Args>(args)...);
  // Clear the global "interrupt_cond" to prevent it from interfering other
  // continuation chains.
  // 回调交出结果就退出这一层，不等返回的异步操作完成。
  interrupt_cond<InterruptCond>.reset();
  return fut2;
}

}

// 接收整个前驱结果时，先区分已有中断和可交给回调的普通失败。
template <typename InterruptCond, typename Func, seastar::Future Ret>
requires (!InterruptCond::template is_interruption_v<Ret>)
auto call_with_interruption(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func, Ret&& fut)
{
  // 透传中断时也要使用下游回调的结果类型。
  using Result = std::invoke_result_t<Func, Ret>;
  // if "T" is already an interrupt exception, return it directly;
  // otherwise, upper layer application may encounter errors executing
  // the "Func" body.
  // 失败状态需要先取出异常才能按动态类型判断。
  if (fut.failed()) {
    std::exception_ptr eptr = fut.get_exception();
    // 已有中断直接穿过回调，保留最初的中断原因。
    if (interrupt_condition->is_interruption(eptr)) {
      return seastar::futurize<Result>::make_exception_future(std::move(eptr));
    }
    // 普通失败被取出后重建为失败结果，再检查当前条件是否仍允许回调。
    return internal::call_with_interruption_impl(
	      interrupt_condition,
	      std::forward<Func>(func),
	      seastar::futurize<Ret>::make_exception_future(
		std::move(eptr)));
  }
  // 前驱成功也要复查等待期间可能变化的条件。
  return internal::call_with_interruption_impl(
	    interrupt_condition,
	    std::forward<Func>(func),
	    std::move(fut));
}

// 参数类型已明确表示中断时，直接构造下游异常结果。
template <typename InterruptCond, typename Func, typename T>
requires (InterruptCond::template is_interruption_v<T>)
auto call_with_interruption(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func, T&& arg)
{
  using Result = std::invoke_result_t<Func, T>;
  // if "T" is already an interrupt exception, return it directly;
  // otherwise, upper layer application may encounter errors executing
  // the "Func" body.
  // 把中断对象交给异常通道，不执行本应接收普通参数的函数。
  return seastar::futurize<Result>::make_exception_future(
      std::get<0>(std::tuple(std::forward<T>(arg))));
}

// 单个普通参数保留原有值类别，统一交给执行前检查。
template <typename InterruptCond, typename Func, typename T>
requires (!InterruptCond::template is_interruption_v<T>) && (!seastar::Future<T>)
auto call_with_interruption(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func, T&& arg)
{
  return internal::call_with_interruption_impl(
	    interrupt_condition,
	    std::forward<Func>(func),
	    std::forward<T>(arg));
}

// 无参数回调也要使用注册时的条件。
template <typename InterruptCond, typename Func,
	  typename Result = std::invoke_result_t<Func>>
auto call_with_interruption(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func)
{
  return internal::call_with_interruption_impl(
	    interrupt_condition,
	    std::forward<Func>(func));
}

// 同步回调须保持原返回类型，中断通过抛出异常传递。
template <typename InterruptCond, typename Func, typename... T,
	  typename Result = std::invoke_result_t<Func, T...>>
Result non_futurized_call_with_interruption(
  InterruptCondRef<InterruptCond> interrupt_condition,
  Func&& func, T&&... args)
{
  // 同步调用同样依赖已捕获的有效条件。
  assert(interrupt_condition);
  // 只需要中断原因，探测时使用无值结果。
  auto fut = interrupt_condition->template may_interrupt<seastar::future<>>();
  INTR_FUT_DEBUG(
    "non_futurized_call_with_interruption may_interrupt: {}, "
    "interrupt_condition: {}, interrupt_cond: {},{}",
    (bool)fut,
    (void*)interrupt_condition.get(),
    (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
    typeid(InterruptCond).name());
  // 条件已失效就直接抛出，此时尚未增加嵌套深度。
  if (fut) {
    std::rethrow_exception(fut->get_exception());
  }
  // 进入同步执行段，让内部注册的回调继承条件。
  interrupt_cond<InterruptCond>.set(interrupt_condition);
  try {
    // 无返回值时直接调用，结束后配对退出。
    if constexpr (std::is_void_v<Result>) {
      std::invoke(std::forward<Func>(func), std::forward<T>(args)...);

      // Clear the global "interrupt_cond" to prevent it from interfering other
      // continuation chains.
      // 在返回调用方前撤下本层条件。
      interrupt_cond<InterruptCond>.reset();
      return;
    } else {
      // 有值时先保留调用结果，以便清理后按原类型返回。
      auto&& err = std::invoke(std::forward<Func>(func), std::forward<T>(args)...);
      // 转交结果前先恢复外层深度。
      interrupt_cond<InterruptCond>.reset();
      return std::forward<Result>(err);
    }
  // 此分支只捕获标准异常，其他抛出类型不经过这里。
  } catch (std::exception& e) {
    INTR_FUT_DEBUG(
      "non_futurized_call_with_interruption catched exception: {}, "
      "interrupt_condition: {}, interrupt_cond: {},{}",
      e,
      (void*)interrupt_condition.get(),
      (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
      typeid(InterruptCond).name());
    // Clear the global "interrupt_cond" to prevent it from interfering other
    // continuation chains.
    // 先撤下本层条件，再保留原始异常向上传播。
    interrupt_cond<InterruptCond>.reset();
    throw;
  }
}

// 将中断条件和业务错误集合组合为同一套结果接口。
template <typename InterruptCond, typename Errorator>
struct interruptible_errorator;

// 并行遍历只需要全部完成的信号，丢弃各项的成功值。
template <typename T>
struct parallel_for_each_ret {
  static_assert(seastar::Future<T>);
  using type = seastar::future<>;
};

// 带类型化错误的遍历只清除成功值类型，保留原错误集合。
template <template <typename...> typename ErroratedFuture, typename T>
struct parallel_for_each_ret<
  ErroratedFuture<
    ::crimson::errorated_future_marker<T>>> {
  using type = ErroratedFuture<::crimson::errorated_future_marker<void>>;
};

// 用一个可重复挂接的回调收齐并行任务，失败时也等待其余任务结束。
template <typename InterruptCond, typename FutureType>
class parallel_for_each_state final : private seastar::continuation_base<> {
  // 先取得元素任务的底层类型，避免嵌套包装。
  using elem_ret_t = std::conditional_t<
    IsInterruptibleFuture<FutureType>,
    typename FutureType::core_type,
    FutureType>;
  // 汇合结果沿用同一条件，并把成功类型归一为空。
  using future_t = interruptible_future_detail<
    InterruptCond,
    typename parallel_for_each_ret<elem_ret_t>::type>;
  // 保存仍需观察的任务，从尾端逐个取走。
  std::vector<future_t> _incomplete;
  // 所有任务都被消费后才兑现调用方持有的结果。
  seastar::promise<> _result;
  // 仅保留一个异常，后观察到的失败可以覆盖此前的失败。
  std::exception_ptr _ex;
private:
  // 先同步收取已就绪的尾项，遇到未完成项才挂起。
  void wait_for_one() noexcept {
    // 每轮只检查当前尾项，其他任务可独立推进。
    while (!_incomplete.empty() && _incomplete.back().available()) {
      // 取走失败原因并继续排空，避免遗漏其他任务的异常。
      if (_incomplete.back().failed()) {
	_ex = _incomplete.back().get_exception();
      }
      // 已观察的结果不再参与下一轮等待。
      _incomplete.pop_back();
    }
    // 有未就绪项时把当前状态对象交给该项作为完成回调。
    if (!_incomplete.empty()) {
      // 移交等待关系，任务就绪后从运行入口继续收取。
      seastar::internal::set_callback(std::move(_incomplete.back()),
		                      static_cast<continuation_base<>*>(this));
      // 移走后立即出栈，恢复时不会重复等待同一项。
      _incomplete.pop_back();
      return;
    }
    // 队列已空才向调用方交付保留的异常。
    if (__builtin_expect(bool(_ex), false)) {
      _result.set_exception(std::move(_ex));
    } else {
      // 全部成功时兑现无值结果。
      _result.set_value();
    }
    // 已无任务会再唤醒此回调，释放堆上分配的汇合状态。
    delete this;
  }
  // 被等待项完成后复用同一回调处理剩余任务。
  virtual void run_and_dispose() noexcept override {
    // 先保存刚唤醒回调的失败原因。
    if (_state.failed()) {
      _ex = std::move(_state).get_exception();
    }
    // 清空本次完成状态再挂接下一项。
    _state = {};
    // 此调用可能释放自身，返回后不能再访问成员。
    wait_for_one();
  }
  // 将等待关系转发给最终结果的等待任务。
  task* waiting_task() noexcept override { return _result.waiting_task(); }
public:
  // 按预计剩余任务数预留空间，减少收集时扩容。
  parallel_for_each_state(size_t n) {
    _incomplete.reserve(n);
  }
  // 接管一个未完成或需要提取异常的结果。
  void add_future(future_t&& f) {
    _incomplete.push_back(std::move(f));
  }
  // 先取得返回给调用者的句柄，再启动可能同步结束的收取过程。
  future_t get_future() {
    auto ret = _result.get_future();
    // 全部就绪时此处即可兑现承诺并销毁状态。
    wait_for_one();
    return ret;
  }
  // 没有需要收集的项时直接返回成功。
  static future_t now() {
    return seastar::now();
  }
};

// 私有继承普通异步结果，业务回调通过带条件检查的接口接入。
template <typename InterruptCond, typename T>
class [[nodiscard]] interruptible_future_detail<InterruptCond, seastar::future<T>>
  : private seastar::future<T> {
public:
  // 底层结果负责保存值、异常和等待者。
  using core_type = seastar::future<T>;
  // 将下游返回类型适配到当前条件下的异步结果。
  template <typename U>
  using interrupt_futurize_t =
    typename interruptor<InterruptCond>::template futurize_t<U>;
  // 保留底层构造和消费结果的接口，显式忽略时也可消费已就绪状态。
  using core_type::get;
  using core_type::core_type;
  using core_type::get_exception;
  using core_type::ignore_ready_future;

  // 移入已有结果的等待关系，包装动作本身不触发条件检查。
  [[gnu::always_inline]]
  interruptible_future_detail(seastar::future<T>&& base)
    : core_type(std::move(base))
  {}

  // 将协程恢复任务登记到底层结果上。
  void set_coroutine(seastar::task& coroutine) noexcept {
    core_type::set_coroutine(coroutine);
  }

  // 沿用底层值和元组表示，供统一的返回类型推导使用。
  using value_type = typename seastar::future<T>::value_type;
  using tuple_type = typename seastar::future<T>::tuple_type;

  // 同步取值只在实际需要等待时切换上下文并复查中断。
  [[gnu::always_inline]]
  value_type&& get() {
    // 已就绪则直接取值或抛出原错误，不经过等待后的中断检查。
    if (core_type::available()) {
      return core_type::get();
    }
    // destined to wait!
    // 保存本链引用，等待时同一线程可能执行其他请求。
    auto interruption_condition = interrupt_cond<InterruptCond>.interrupt_cond;
    INTR_FUT_DEBUG(
      "interruptible_future_detail::get() waiting, interrupt_cond: {},{}",
      (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
      typeid(InterruptCond).name());
    // 让出执行权前退出本层，防止无关回调捕获当前请求的条件。
    interrupt_cond<InterruptCond>.reset();
    try {
      // 底层等待结束可能先抛出操作自身的异常。
      auto&& value = core_type::get();
      // 成功取得值后再查等待期间条件是否失效。
      auto ifut = interruption_condition->template may_interrupt<seastar::future<>>();
      // 新中断优先于刚取得的成功值，通过异常分支恢复上下文。
      if (ifut) {
        std::rethrow_exception(ifut->get_exception());
      }

      // 交还成功值前让当前执行段重新拥有原条件。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
        "interruptible_future_detail::get() got, interrupt_cond: {},{}",
        (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
        typeid(InterruptCond).name());
      return std::move(value);
    } catch (std::exception &e) {
      // 标准异常路径同样先恢复条件，再交由外层处理失败。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
        "interruptible_future_detail::get() error {}, interrupt_cond: {},{}",
        e,
        (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
        typeid(InterruptCond).name());
      throw;
    }
  }

  // 就绪与失败查询直接观察底层状态，不主动探测中断。
  using core_type::available;
  using core_type::failed;

  // 给需要查看完整前驱结果的回调接入中断检查。
  template <typename Func,
	    typename Result = interrupt_futurize_t<
		std::invoke_result_t<Func, seastar::future<T>>>>
  [[gnu::always_inline]]
  Result then_wrapped_interruptible(Func&& func) {
    // 注册时必须处于有效条件范围，稍后执行时线程槽可能已清空。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 成功与失败都会到达包装回调，由它区分普通错误和中断。
    return core_type::then_wrapped(
      [func=std::move(func),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (auto&& fut) mutable {
      // 将保存的条件与本次结果一并移交，已有中断可直接穿透。
      return call_with_interruption(
		std::move(interrupt_condition),
		std::forward<Func>(func),
		std::move(fut));
    });
  }

  // 只为成功结果安装后续步骤，前驱失败由底层继续传播。
  template <typename Func>
  [[gnu::always_inline]]
  auto then_interruptible(Func&& func) {
    // 捕获注册时的条件，不能等调度恢复后再查线程槽。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 无值结果只向下游传递完成事件。
    if constexpr (std::is_void_v<T>) {
      auto fut = core_type::then(
	[func=std::move(func),
	 interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	() mutable {
	// 在真正执行无参回调之前复查条件。
	return call_with_interruption(
		  interrupt_condition,
		  std::move(func));
      });
      // 将后续结果重新包装以允许继续串接可中断操作。
      return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
    } else {
      // 有值结果由闭包接管回调和条件，等待前驱交付参数。
      auto fut = core_type::then(
	[func=std::move(func),
	 interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	(T&& arg) mutable {
	// 检查通过后才将成功值转交业务函数。
	return call_with_interruption(
		  interrupt_condition,
		  std::move(func),
		  std::forward<T>(arg));
      });
      // 保留回调产生的返回类型和当前链的中断语义。
      return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
    }
  }

  // 先利用成功回调完成中断检查，再把元组展开成多个参数。
  template <typename Func>
  [[gnu::always_inline]]
  auto then_unpack_interruptible(Func&& func) {
    return then_interruptible([func=std::forward<Func>(func)](T&& tuple) mutable {
      // 将元组中各元素移交给原回调。
      return std::apply(std::forward<Func>(func), std::move(tuple));
    });
  }

  // 对失败结果提供接收异常指针的处理器，处理器自身也受中断约束。
  template <typename Func,
	    typename Result =interrupt_futurize_t<
		std::result_of_t<Func(std::exception_ptr)>>>
  [[gnu::always_inline]]
  Result handle_exception_interruptible(Func&& func) {
    // 在注册异常处理时固定所属链的条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    return core_type::then_wrapped(
      [func=std::forward<Func>(func),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (auto&& fut) mutable {
      // 成功值直接向后传递，无需调用错误处理器。
      if (!fut.failed()) {
	return seastar::make_ready_future<T>(fut.get());
      } else {
	// 取出异常指针作为普通参数，执行处理器前重新判断条件。
	return call_with_interruption(
		  interrupt_condition,
		  std::move(func),
		  fut.get_exception());
      }
    });
  }

  // 选择收尾回调是否还受当前条件约束。
  template <bool may_interrupt = true, typename Func,
	    typename Result = interrupt_futurize_t<
		std::result_of_t<Func()>>>
  [[gnu::always_inline]]
  Result finally_interruptible(Func&& func) {
    // 默认分支接收整个前驱结果，但返回的是受检查的收尾调用结果。
    if constexpr (may_interrupt) {
      ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
      return core_type::then_wrapped(
	[func=std::forward<Func>(func),
	 interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	(auto&& fut) mutable {
	  // 若此时条件已失效，收尾函数也可能被跳过。
	  return call_with_interruption(
		    interrupt_condition,
		    std::move(func));
      });
    } else {
      // 关闭检查时使用底层收尾语义，适用于必须执行的清理。
      return core_type::finally(std::forward<Func>(func));
    }
  }

  // 根据处理器唯一参数的类型筛选需要处理的异常。
  template <typename Func,
	    typename Result = interrupt_futurize_t<
		std::result_of_t<Func(
		  typename seastar::function_traits<Func>::template arg<0>::type)>>>
  [[gnu::always_inline]]
  Result handle_exception_type_interruptible(Func&& func) {
    // 在当前链中捕获处理器执行所需的条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    using trait = seastar::function_traits<Func>;
    // 只允许一个形参作为待捕获的异常类型。
    static_assert(trait::arity == 1, "func can take only one parameter");
    using ex_type = typename trait::template arg<0>::type;
    return core_type::then_wrapped(
      [func=std::forward<Func>(func),
      interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (auto&& fut) mutable -> Result {
      // 正常结果绕过异常匹配，原值继续向下游传递。
      if (!fut.failed()) {
	return seastar::make_ready_future<T>(fut.get());
      } else {
	try {
	  // 重新抛出以使用语言的类型匹配规则，未匹配异常继续传播。
	  std::rethrow_exception(fut.get_exception());
	} catch (ex_type& ex) {
	  // 匹配后调用处理器仍须通过中断检查。
	  return call_with_interruption(
		    interrupt_condition,
		    std::move(func), ex);
	}
      }
    });
  }


  // 保留当前完整包装类型作为普通收尾接口的返回类型。
  using my_type = interruptible_future_detail<InterruptCond, seastar::future<T>>;

  // 直接委托底层收尾，不为清理函数额外设置中断检查点。
  template <typename Func>
  [[gnu::always_inline]]
  my_type finally(Func&& func) {
    return core_type::finally(std::forward<Func>(func));
  }
private:
  // 在可中断作用域出口只接管本条件认可的中断。
  template <typename Func>
  [[gnu::always_inline]]
  auto handle_interruption(Func&& func) {
    return core_type::then_wrapped(
      [func=std::move(func)](auto&& fut) mutable {
	// 先消费失败结果，按异常实际类型选择出口。
	if (fut.failed()) {
	  std::exception_ptr ex = fut.get_exception();
	  // 仅把当前条件定义的中断交给专门处理器。
	  if (InterruptCond::is_interruption(ex)) {
	    // 客户端请求在这里接收中断，是否重排由 PG 的区间变化路径另行决定。
	    return seastar::futurize_invoke(std::move(func), std::move(ex));
	  } else {
	    // 普通失败保持原异常，避免被中断处理器吞掉。
	    return seastar::make_exception_future<T>(std::move(ex));
	  }
	} else {
	  // 成功时把值交还普通调用链。
	  return seastar::make_ready_future<T>(fut.get());
	}
      });
  }

  // 移出底层结果，供不再需要这层包装的组合函数接管。
  seastar::future<T> to_future() {
    return static_cast<core_type&&>(std::move(*this));
  }
  // this is only supposed to be invoked by seastar functions
  // 为底层组合工具提供整结果回调，同时捕获当前条件。
  template <typename Func,
	    typename Result = interrupt_futurize_t<
		std::result_of_t<Func(seastar::future<T>)>>>
  [[gnu::always_inline]]
  Result then_wrapped(Func&& func) {
    return core_type::then_wrapped(
      [func=std::move(func),
      interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (auto&& fut) mutable {
      // 内部回调也通过相同入口识别前驱中断并恢复上下文。
      return call_with_interruption(
		interrupt_condition,
		std::forward<Func>(func),
		std::move(fut));
    });
  }
  // 允许作用域管理器和构造器访问私有的结果转换入口。
  friend interruptor<InterruptCond>;
  friend class interruptible_future_builder<InterruptCond>;
  // 允许底层结果适配工具接管私有基类中的完成状态。
  template <typename U>
  friend struct ::seastar::futurize;
  template <typename>
  friend class ::seastar::future;
  // 允许生命周期管理工具持有参数直到异步操作结束。
  template <typename HeldState, typename Future>
  friend class seastar::internal::do_with_state;
  template<typename TX, typename F>
  friend inline auto ::seastar::internal::do_with_impl(TX&& rvalue, F&& f);
  template<typename T1, typename T2, typename T3_or_F, typename... More>
  friend inline auto ::seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, T3_or_F&& rv3, More&&... more);
  template <typename T1, typename T2, typename... More>
  friend auto seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, More&&... more);
  // 允许错误分派器和集合工具访问包装内的结果。
  template <typename, typename>
  friend class ::crimson::maybe_handle_error_t;
  template <typename>
  friend class ::seastar::internal::extract_values_from_futures_vector;
  template <typename, typename>
  friend class interruptible_future_detail;
  // 允许多任务汇合工具接收底层完成通知。
  template <typename ResolvedVectorTransform, typename Future>
  friend inline typename ResolvedVectorTransform::future_type
  seastar::internal::complete_when_all(
      std::vector<Future>&& futures,
      typename std::vector<Future>::iterator pos) noexcept;
  template <typename>
  friend class ::seastar::internal::when_all_state_component;
  // 锁管理与并行收取需要把释放和唤醒回调挂到底层结果上。
  template <typename Lock, typename Func>
  friend inline auto seastar::with_lock(Lock& lock, Func&& f);
  template <typename IC, typename FT>
  friend class parallel_for_each_state;
};

// 把可传播的业务错误集合与执行前检查的中断条件绑定。
template <typename InterruptCond, typename Errorator>
struct interruptible_errorator {
  // 底层错误集合决定哪些失败可以通过类型检查。
  using base_ertr = Errorator;
  // 保留条件类型供组合接口选择同一线程槽。
  using intr_cond_t = InterruptCond;

  // 为指定成功值生成同时携带错误集合和中断条件的结果。
  template <typename ValueT = void>
  using future = interruptible_future_detail<InterruptCond,
	typename Errorator::template future<ValueT>>;

  // 追加允许向上传播的错误类型，保持原中断条件。
  template <class... NewAllowedErrorsT>
  using extend = interruptible_errorator<
    InterruptCond,
    typename Errorator::template extend<NewAllowedErrorsT...>>;

  // 合并另一个错误集合，让调用方能够接收两条路径的失败。
  template <class Ertr>
  using extend_ertr = interruptible_errorator<
    InterruptCond,
    typename Errorator::template extend_ertr<Ertr>>;

  // 从成功值构造已就绪结果，仍允许后续接入类型化错误处理。
  template <typename ValueT = void, typename... A>
  static interruptible_future_detail<
    InterruptCond,
    typename Errorator::template future<ValueT>>
  make_ready_future(A&&... value) {
    // 先通过底层错误集合创建成功结果，再添加中断包装。
    return interruptible_future_detail<
      InterruptCond, typename Errorator::template future<ValueT>>(
	Errorator::template make_ready_future<ValueT>(
	  std::forward<A>(value)...));
  }

  // 接管已有异步结果，转换是否合法由目标结果的构造函数检查。
  template <template <typename> typename FutureType, typename ValueT>
  static future<ValueT> make_interruptible(FutureType<ValueT> &&fut) {
    return std::move(fut);
  }

  // 生成无值的立即成功结果，常用于无需等待的分支。
  static interruptible_future_detail<
    InterruptCond,
    typename Errorator::template future<>> now() {
    return interruptible_future_detail<
      InterruptCond, typename Errorator::template future<>>(
	Errorator::now());
  }

  // 保留底层的错误透传策略，供未在此处恢复的错误继续上行。
  using pass_further = typename Errorator::pass_further;
};

// 为带错误集合的结果同时约束成功回调、错误访问器和作用域出口。
template <typename InterruptCond,
	  template <typename...> typename ErroratedFuture,
	  typename T>
class [[nodiscard]] interruptible_future_detail<
  InterruptCond,
  ErroratedFuture<::crimson::errorated_future_marker<T>>>
  : private ErroratedFuture<::crimson::errorated_future_marker<T>>
{
public:
  // 底层类型保留原先的错误分派规则。
  using core_type = ErroratedFuture<crimson::errorated_future_marker<T>>;
  // 直接取值接口沿用底层约定，调用者须自行承担失败处理。
  using core_type::unsafe_get;
  // 用原错误集合推导回调组合后仍可能产生的错误。
  using errorator_type = typename core_type::errorator_type;
  // 在生成新的错误结果时保持同一中断条件。
  using interrupt_errorator_type =
    interruptible_errorator<InterruptCond, errorator_type>;
  // 对外提供当前条件类型以便组合不同结果。
  using interrupt_cond_type = InterruptCond;

  // 将回调返回值转换成同一条件下的异步结果。
  template <typename U>
  using interrupt_futurize_t =
    typename interruptor<InterruptCond>::template futurize_t<U>;

  // 就绪、失败与异常提取均观察底层状态。
  using core_type::available;
  using core_type::failed;
  using core_type::core_type;
  using core_type::get_exception;

  // 对外使用底层成功值类型，空值可能由占位类型表示。
  using value_type = typename core_type::value_type;

  // 从普通异步结果接管已有值或等待状态。
  interruptible_future_detail(seastar::future<T>&& fut)
    : core_type(std::move(fut))
  {}

  // 将兼容的类型化结果移入目标基类，不重新发起操作。
  template <template <typename...> typename ErroratedFuture2,
	    typename... U>
  [[gnu::always_inline]]
  interruptible_future_detail(
    ErroratedFuture2<::crimson::errorated_future_marker<U...>>&& fut)
    : core_type(std::move(fut)) {}

  // 同一条件之间转换时只允许目标覆盖原有错误集合。
  template <template <typename...> typename ErroratedFuture2,
	    typename... U>
  [[gnu::always_inline]]
  interruptible_future_detail(
    interruptible_future_detail<InterruptCond,
      ErroratedFuture2<::crimson::errorated_future_marker<U...>>>&& fut)
    : core_type(static_cast<typename std::decay_t<decltype(fut)>::core_type&&>(fut)) {
    // 从源结果提取错误集合，防止转换后丢失某条失败路径。
    using src_errorator_t = \
      typename ErroratedFuture2<
	::crimson::errorated_future_marker<U...>>::errorator_type;
    // 编译期拒绝缩小允许传播的错误范围。
    static_assert(core_type::errorator_type::template contains_once_v<
		    src_errorator_t>,
		  "conversion is only possible from less-or-eq errorated future!");
  }

  // 从相同条件的普通包装移出底层结果，再交给错误集合管理。
  [[gnu::always_inline]]
  interruptible_future_detail(
    interruptible_future_detail<InterruptCond, seastar::future<T>>&& fut)
    : core_type(static_cast<seastar::future<T>&&>(fut)) {}

  // 成功标记将构造参数直接转给已就绪值。
  template <class... A>
  [[gnu::always_inline]]
  interruptible_future_detail(ready_future_marker, A&&... a)
    : core_type(::seastar::make_ready_future<typename core_type::value_type>(
		  std::forward<A>(a)...)) {
  }
  // 接管已有的失败状态，避免把异常误当作正常返回值。
  [[gnu::always_inline]]
  interruptible_future_detail(exception_future_marker, ::seastar::future_state_base&& state) noexcept
    : core_type(::seastar::futurize<core_type>::make_exception_future(std::move(state))) {
  }
  // 从异常指针构造失败结果，保留异常实际类型。
  [[gnu::always_inline]]
  interruptible_future_detail(exception_future_marker, std::exception_ptr&& ep) noexcept
    : core_type(::seastar::futurize<core_type>::make_exception_future(std::move(ep))) {
  }

  // 将协程恢复任务交给底层结果登记。
  void set_coroutine(seastar::task& coroutine) noexcept {
    core_type::set_coroutine(coroutine);
  }

  // 显式关闭中断检查时，成功和失败回调都直接交给底层分派。
  template<bool interruptible = true, typename ValueInterruptCondT, typename ErrorVisitorT,
	   std::enable_if_t<!interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc, ErrorVisitorT&& errfunc) {
    auto fut = core_type::safe_then(
	std::forward<ValueInterruptCondT>(valfunc),
	std::forward<ErrorVisitorT>(errfunc));
    // 当前步骤跳过检查，返回结果仍可继续接入可中断回调。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 简写入口完整转发成功函数和可选错误处理器。
  template <typename... Args>
  auto si_then(Args&&... args) {
    return safe_then_interruptible(std::forward<Args>(args)...);
  }

  // 仅消费成功值，保留原来的失败传播路径。
  auto discard_result() noexcept {
    return si_then([](auto &&) {});
  }

  // 前驱有值时，成功函数和错误访问器分别捕获同一条件。
  template<bool interruptible = true, typename ValueInterruptCondT, typename ErrorVisitorT,
	   typename U = T, std::enable_if_t<!std::is_void_v<U> && interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc, ErrorVisitorT&& errfunc) {
    // 注册两条分支前必须已有活动条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 由底层按前驱状态选中一个分支，另一分支不会执行。
    auto fut = core_type::safe_then(
      [func=std::move(valfunc),
      interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (T&& args) mutable {
      // 成功时先检查条件，再把前驱值移交回调。
      return call_with_interruption(
		interrupt_condition,
		std::move(func),
		std::forward<T>(args));
      }, [func=std::move(errfunc),
	  interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	  (auto&& err) mutable -> decltype(auto) {
	  // 访问器必须给出明确结果，供错误集合推导后续类型。
	  static_assert(!std::is_void_v<
	    std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>);
	  // 识别底层用于断言等不产生正常返回值的标记。
	  constexpr bool is_assert = std::is_same_v<
	    std::decay_t<std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>,
	    ::crimson::no_touch_error_marker>;
	  // 检查访问器是否直接返回需要继续传播的错误对象。
	  constexpr bool return_err = ::crimson::is_error_v<
	    std::decay_t<std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>>;
	  // 错误对象和特殊标记须保持原类型，不能提前包装成异步值。
	  if constexpr (return_err || is_assert) {
	    return non_futurized_call_with_interruption(
		      interrupt_condition,
		      std::move(func),
		      std::move(err));
	  } else {
	    // 其他返回类型可统一转成异步结果，中断时直接返回失败。
	    return call_with_interruption(
		      interrupt_condition,
		      std::move(func),
		      std::move(err));
	  }
      });
    // 为组合后的结果恢复中断包装，保留底层推导出的错误范围。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 前驱无值时成功函数无需参数，错误分支仍接收具体错误。
  template<bool interruptible = true, typename ValueInterruptCondT, typename ErrorVisitorT,
	   typename U = T, std::enable_if_t<std::is_void_v<U> && interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc, ErrorVisitorT&& errfunc) {
    // 在安装无参回调前确认能捕获当前条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 分别保存成功和失败处理器，待底层选定执行路径。
    auto fut = core_type::safe_then(
      [func=std::move(valfunc),
      interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      () mutable {
      // 即使没有成功值，也要检查等待期间发生的中断。
      return call_with_interruption(
		interrupt_condition,
		std::move(func));
      }, [func=std::move(errfunc),
	  interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	  (auto&& err) mutable -> decltype(auto) {
	  // 错误访问器不能以空返回隐去错误处理结果。
	  static_assert(!std::is_void_v<
	    std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>);
	  // 判断是否需要原样保留断言处理器的特殊标记。
	  constexpr bool is_assert = std::is_same_v<
	    std::decay_t<std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>,
	    ::crimson::no_touch_error_marker>;
	  // 直接返回错误时，底层还需要其具体类型来计算错误集合。
	  constexpr bool return_err = ::crimson::is_error_v<
	    std::decay_t<std::invoke_result_t<ErrorVisitorT,
	      std::decay_t<decltype(err)>>>>;
	  // 同步路径保留错误或标记的类型，条件失效时以异常退出。
	  if constexpr (return_err || is_assert) {
	    return non_futurized_call_with_interruption(
		      interrupt_condition,
		      std::move(func),
		      std::move(err));
	  } else {
	    // 可异步恢复的错误处理器通过统一入口执行。
	    return call_with_interruption(
		      interrupt_condition,
		      std::move(func),
		      std::move(err));
	  }
      });
    // 把无值前驱处理后的新结果交回同一中断链。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 仅提供无参成功函数时，普通错误由底层默认策略向后传递。
  template <bool interruptible = true, typename ValueInterruptCondT,
	    typename U = T, std::enable_if_t<std::is_void_v<T> && interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc) {
    // 注册时保存当前执行链的条件，供成功通知到达时使用。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    auto fut = core_type::safe_then(
      [func=std::move(valfunc),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      () mutable {
      // 完成通知到达后复查条件，再决定是否调用无参函数。
      return call_with_interruption(
		interrupt_condition,
		std::move(func));
    });
    // 保留新回调可能引入的值类型和错误集合。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 成功元组通过检查后展开，失败时另交指定访问器。
  template <typename ValFuncT, typename ErrorFuncT>
  [[gnu::always_inline]]
  auto safe_then_unpack_interruptible(ValFuncT&& func, ErrorFuncT&& errfunc) {
    return safe_then_interruptible([func=std::forward<ValFuncT>(func)](T&& tuple) mutable {
      // 将各元组成员按原顺序传给成功函数。
      return std::apply(std::forward<ValFuncT>(func), std::move(tuple));
    }, std::forward<ErrorFuncT>(errfunc));
  }

  // 未提供错误访问器时只展开成功元组，失败沿用默认透传。
  template <typename ValFuncT>
  [[gnu::always_inline]]
  auto safe_then_unpack_interruptible(ValFuncT&& func) {
    return safe_then_interruptible([func=std::forward<ValFuncT>(func)](T&& tuple) mutable {
      return std::apply(std::forward<ValFuncT>(func), std::move(tuple));
    });
  }

  // 有值且只提供成功函数时，让底层自动传递未处理错误。
  template <bool interruptible = true, typename ValueInterruptCondT,
	    typename U = T, std::enable_if_t<!std::is_void_v<T> && interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc) {
    // 要求调用方在活动的可中断执行段内注册。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    auto fut = core_type::safe_then(
      [func=std::move(valfunc),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (T&& arg) mutable {
      // 待条件允许后再把前驱值转交成功函数。
      return call_with_interruption(
		interrupt_condition,
		std::move(func),
		std::forward<T>(arg));
    });
    // 将底层组合结果转回可中断类型。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 显式关闭检查的单回调路径仍使用底层的类型化成功分派。
  template <bool interruptible = true, typename ValueInterruptCondT,
	    std::enable_if_t<!interruptible, int> = 0>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc) {
    auto fut = core_type::safe_then(std::forward<ValueInterruptCondT>(valfunc));
    // 只跳过当前回调的检查，不移除后续链的中断能力。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

  // 多个错误处理器先组合成一个访问器，再复用双回调入口。
  template <typename ValueInterruptCondT,
	    typename ErrorVisitorHeadT,
	    typename... ErrorVisitorTailT>
  [[gnu::always_inline]]
  auto safe_then_interruptible(ValueInterruptCondT&& valfunc,
			       ErrorVisitorHeadT&& err_func_head,
			       ErrorVisitorTailT&&... err_func_tail) {
    // 保留成功函数，由组合访问器匹配具体错误类型。
    return safe_then_interruptible(
	std::forward<ValueInterruptCondT>(valfunc),
	::crimson::composer(std::forward<ErrorVisitorHeadT>(err_func_head),
			    std::forward<ErrorVisitorTailT>(err_func_tail)...));
  }

  // 元组入口同样组合错误访问器，成功参数在这里保持完整。
  template <typename ValueInterruptCondT,
	    typename ErrorVisitorHeadT,
	    typename... ErrorVisitorTailT>
  [[gnu::always_inline]]
  auto safe_then_interruptible_tuple(ValueInterruptCondT&& valfunc,
			       ErrorVisitorHeadT&& err_func_head,
			       ErrorVisitorTailT&&... err_func_tail) {
    return safe_then_interruptible(
	std::forward<ValueInterruptCondT>(valfunc),
	::crimson::composer(std::forward<ErrorVisitorHeadT>(err_func_head),
			    std::forward<ErrorVisitorTailT>(err_func_tail)...));
  }

  // 需要多个成功参数时，额外包装一层元组展开。
  template <typename ValFuncT,
	    typename ErrorVisitorHeadT,
	    typename... ErrorVisitorTailT>
  [[gnu::always_inline]]
  auto safe_then_unpack_interruptible_tuple(
      ValFuncT&& valfunc,
      ErrorVisitorHeadT&& err_func_head,
      ErrorVisitorTailT&&... err_func_tail) {
    // 成功与错误仍共享同一套中断检查。
    return safe_then_interruptible_tuple(
      [valfunc=std::forward<ValFuncT>(valfunc)](T&& tuple) mutable {
      // 仅在成功分支把元组移入原函数。
      return std::apply(std::forward<ValFuncT>(valfunc), std::move(tuple));
    },
    ::crimson::composer(std::forward<ErrorVisitorHeadT>(err_func_head),
			std::forward<ErrorVisitorTailT>(err_func_tail)...));
  }

  // 只安装错误处理器，成功路径保留已有结果。
  template <bool interruptible = true, typename ErrorFunc>
  auto handle_error_interruptible(ErrorFunc&& errfunc) {
    // 默认在错误处理器执行前检查中断，可由模板参数关闭。
    if constexpr (interruptible) {
      // 捕获条件前先确认调用链仍处于作用域内。
      ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
      // 让底层选择实际错误类型，再决定如何调用处理器。
      auto fut = core_type::handle_error(
	[errfunc=std::move(errfunc),
	 interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	(auto&& err) mutable -> decltype(auto) {
	  // 处理器须明确返回恢复结果、转发错误或特殊标记。
	  static_assert(!std::is_void_v<
	    std::invoke_result_t<ErrorFunc,
	      std::decay_t<decltype(err)>>>);
	  // 检查返回类型是否要求保留底层断言语义。
	  constexpr bool is_assert = std::is_same_v<
	    std::decay_t<std::invoke_result_t<ErrorFunc,
	      std::decay_t<decltype(err)>>>,
	    ::crimson::no_touch_error_marker>;
	  // 识别直接转交的错误对象，避免把它包装成成功值。
	  constexpr bool return_err = ::crimson::is_error_v<
	    std::decay_t<std::invoke_result_t<ErrorFunc,
	      std::decay_t<decltype(err)>>>>;
	  // 特殊标记和错误对象走同步调用，以保留静态类型。
	  if constexpr (return_err || is_assert) {
	    return non_futurized_call_with_interruption(
		      interrupt_condition,
		      std::move(errfunc),
		      std::move(err));
	  } else {
	    // 其余处理器可返回异步恢复结果，执行前仍检查条件。
	    return call_with_interruption(
		      interrupt_condition,
		      std::move(errfunc),
		      std::move(err));
	  }
	});
      // 已检查的分支继续提供可中断接口。
      return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
    } else {
      // 显式关闭检查时直接返回底层错误处理结果。
      return core_type::handle_error(std::forward<ErrorFunc>(errfunc));
    }
  }

  // 多个错误处理器共用一个捕获的中断条件。
  template <typename ErrorFuncHead,
	    typename... ErrorFuncTail>
  auto handle_error_interruptible(ErrorFuncHead&& error_func_head,
				  ErrorFuncTail&&... error_func_tail) {
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 除首个处理器外至少还需一个，否则应走单处理器重载。
    static_assert(sizeof...(ErrorFuncTail) > 0);
    // 合并各错误处理函数后交给统一的类型分派路径。
    return this->handle_error_interruptible(
      ::crimson::composer(
	std::forward<ErrorFuncHead>(error_func_head),
	std::forward<ErrorFuncTail>(error_func_tail)...));
  }

  // 收尾直接由底层安排，避免清理函数被额外的中断检查跳过。
  template <typename Func>
  [[gnu::always_inline]]
  auto finally(Func&& func) {
    auto fut = core_type::finally(std::forward<Func>(func));
    // 清理后的结果重新进入可中断链。
    return (interrupt_futurize_t<decltype(fut)>)(std::move(fut));
  }

private:
  // 底层串接入口仅在内部使用。
  using core_type::_then;
  // 作用域出口识别中断，并合并原操作与恢复函数可能返回的错误。
  template <typename Func>
  [[gnu::always_inline]]
  auto handle_interruption(Func&& func) {
    // see errorator.h safe_then definition
    // 先推导接收异常指针的恢复函数会返回什么。
    using func_result_t =
      typename std::invoke_result<Func, std::exception_ptr>::type;
    // 提取恢复函数可能新增的错误类型。
    using func_ertr_t =
      typename core_type::template get_errorator_t<func_result_t>;
    // 原操作的普通业务错误仍可能绕过恢复函数。
    using this_ertr_t = typename core_type::errorator_type;
    // 合并两侧错误范围，确保任一分支的失败均可向外传递。
    using ret_ertr_t = typename this_ertr_t::template extend_ertr<func_ertr_t>;
    // 用合并后的错误集合统一表示正常完成、中断恢复和普通失败。
    using futurator_t = typename ret_ertr_t::template futurize<func_result_t>;
    // 观察完整结果，避免只在成功时运行出口逻辑。
    return core_type::then_wrapped(
      [func=std::move(func),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (auto&& fut) mutable
      -> typename futurator_t::type {
	// 仅失败时才需取出异常判断是否属于本条件。
	if (fut.failed()) {
	  std::exception_ptr ex = fut.get_exception();
	  // 匹配中断则调用专用处理器，此处不再以相同条件拦截恢复动作。
	  if (InterruptCond::is_interruption(ex)) {
	    return futurator_t::invoke(std::move(func), std::move(ex));
	  } else {
	    // 其他错误保留原异常并转换到合并后的结果类型。
	    return futurator_t::make_exception_future(std::move(ex));
	  }
	} else {
	  // 成功直接移交底层结果，不重新执行回调。
	  return std::move(fut);
	}
      });
  }

  // 移出带错误集合的结果，供底层循环接管。
  ErroratedFuture<::crimson::errorated_future_marker<T>>
  to_future() {
    return static_cast<core_type&&>(std::move(*this));
  }

  // 开放给作用域入口和构造器，以便移交私有基类中的结果。
  friend class interruptor<InterruptCond>;
  friend class interruptible_future_builder<InterruptCond>;
  // 允许底层类型适配和结果转发使用包装内部状态。
  template <typename U>
  friend struct ::seastar::futurize;
  template <typename>
  friend class ::seastar::future;
  // 允许生命周期工具将临时对象保留到类型化结果完成。
  template<typename TX, typename F>
  friend inline auto ::seastar::internal::do_with_impl(TX&& rvalue, F&& f);
  template<typename T1, typename T2, typename T3_or_F, typename... More>
  friend inline auto ::seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, T3_or_F&& rv3, More&&... more);
  template <typename T1, typename T2, typename... More>
  friend auto seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, More&&... more);
  template <typename HeldState, typename Future>
  friend class seastar::internal::do_with_state;
  // 错误分派器及其他包装特化需要访问底层错误状态。
  template <typename, typename>
  friend class ::crimson::maybe_handle_error_t;
  template <typename, typename>
  friend class interruptible_future_detail;
  // 让锁释放和并行汇合使用底层的完成回调。
  template <typename Lock, typename Func>
  friend inline auto seastar::with_lock(Lock& lock, Func&& f);
  template <typename IC, typename FT>
  friend class parallel_for_each_state;
};

// 普通可中断结果默认只携带完成信号。
template <typename InterruptCond, typename T = void>
using interruptible_future =
  interruptible_future_detail<InterruptCond, seastar::future<T>>;

// 需要静态约束业务失败时同时指定错误集合。
template <typename InterruptCond, typename Errorator, typename T = void>
using interruptible_errorated_future =
  interruptible_future_detail<
    InterruptCond,
    typename Errorator::template future<T>>;

// 按条件类型组织作用域、回调、循环及协作式等待。
template <typename InterruptCond>
struct interruptor
{
public:
  // 供调用方查询这一组工具使用的中断条件。
  using condition = InterruptCond;

  // 用同一条件生成承载不同成功值的结果。
  template <typename T>
  using future = interruptible_future<InterruptCond, T>;

  // 只借出当前条件的地址标识，作用域外可能为空。
  static const void *get_interrupt_cond() {
    return (const void*)interrupt_cond<InterruptCond>.interrupt_cond.get();
  }

  // 接管已有结果以接入后续检查，不改变底层任务的调度位置。
  template <typename FutureType>
  [[gnu::always_inline]]
  static interruptible_future_detail<InterruptCond, FutureType>
  make_interruptible(FutureType&& fut) {
    return interruptible_future_detail<InterruptCond, FutureType>(std::move(fut));
  }

  // 无需等待时提供可直接串接的空成功结果。
  [[gnu::always_inline]]
  static interruptible_future_detail<InterruptCond, seastar::future<>> now() {
    return interruptible_future_detail<
	      InterruptCond,
	      seastar::future<>>(seastar::now());
  }

  // 从给定参数构造已就绪值，供同步分支与异步分支统一返回。
  template <typename ValueT = void, typename... A>
  [[gnu::always_inline]]
  static interruptible_future_detail<InterruptCond, seastar::future<ValueT>>
  make_ready_future(A&&... value) {
    return interruptible_future_detail<InterruptCond, seastar::future<ValueT>>(
	seastar::make_ready_future<ValueT>(std::forward<A>(value)...));
  }

  // 先按底层规则把普通返回类型转成异步结果，再加条件包装。
  template <typename T>
  struct futurize {
    using type = interruptible_future_detail<
      InterruptCond, typename seastar::futurize<T>::type>;
  };

  // 已携带同一条件的返回值直接沿用，避免双重检查包装。
  template <typename FutureType>
  struct futurize<interruptible_future_detail<InterruptCond, FutureType>> {
    using type = interruptible_future_detail<InterruptCond, FutureType>;
  };

  // 为回调签名推导提供统一的结果类型。
  template <typename T>
  using futurize_t = typename futurize<T>::type;

  // 容器入口借用首尾迭代器，异步遍历结束前须保持区间有效。
  template <typename Container, typename AsyncAction>
  [[gnu::always_inline]]
  static auto do_for_each(Container& c, AsyncAction&& action) {
    return do_for_each(std::begin(c), std::end(c),
	      std::forward<AsyncAction>(action));
  }

  // 用给定条件启动一条调用链，将额外参数直接传给业务函数。
  template <typename OpFunc, typename OnInterrupt,
	    typename... Params>
  static inline auto with_interruption_cond(
    OpFunc&& opfunc, OnInterrupt&& efunc, InterruptCond &&cond, Params&&... params) {
    // 把条件移入共享对象，后续回调可在初次调用返回后继续持有。
    auto ic = seastar::make_lw_shared<InterruptCond>(std::move(cond));
    INTR_FUT_DEBUG(
      "with_interruption_cond: interrupt_cond: {}, ic: {}",
      (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
      (void*)ic.get());
    // 首次调用也要检查条件，已失效时不会进入业务函数。
    return internal::call_with_interruption_impl(
      std::move(ic),
      std::forward<OpFunc>(opfunc),
      std::forward<Params>(params)...
    // 在整条链的出口安装中断处理器，普通失败沿原通道返回。
    ).handle_interruption(std::move(efunc));
  }

  // 从入口参数构造条件，例如客户端请求传入所属 PG 与起始映射版本。
  template <typename OpFunc, typename OnInterrupt,
	    typename... InterruptCondParams>
  static inline auto with_interruption(
    OpFunc&& opfunc, OnInterrupt&& efunc, InterruptCondParams&&... params) {
    // 将构造好的条件与业务函数、出口处理器交给同一作用域入口。
    return with_interruption_cond(
      std::forward<OpFunc>(opfunc),
      std::forward<OnInterrupt>(efunc),
      InterruptCond(std::forward<InterruptCondParams>(params)...));
  }

  // 将指定条件引发的中断统一转为调用者选定的业务错误。
  template <typename Error,
	    typename Func,
	    typename... Params>
  static inline auto with_interruption_to_error(
    Func &&f, InterruptCond &&cond, Params&&... params) {
    // 先从业务函数的实际参数推导原有结果和错误集合。
    using func_result_t = std::invoke_result_t<Func, Params...>;
    using func_ertr_t =
      typename seastar::template futurize<
	func_result_t>::core_type::errorator_type;
    // 把转换后的错误加入允许向外返回的错误范围。
    using with_trans_ertr =
      typename func_ertr_t::template extend_ertr<errorator<Error>>;

    // 保持正常成功值类型，底层空值占位需还原为无值接口。
    using value_type = typename func_result_t::value_type;
    using ftype = typename std::conditional_t<
      std::is_same_v<value_type, seastar::internal::monostate>,
      typename with_trans_ertr::template future<>,
      typename with_trans_ertr::template future<value_type>>;

    // 仅作用域出口识别出的中断才走转换函数。
    return with_interruption_cond(
      std::forward<Func>(f),
      [](auto e) -> ftype {
	// 例如 SeaStore 的事务作用域在此把冲突转换为可重试的临时错误。
	return Error::make();
      },
      std::forward<InterruptCond>(cond),
      std::forward<Params>(params)...);
  }

  // 将当前条件封入可延后执行的无参函数。
  template <typename Func>
  [[gnu::always_inline]]
  static auto wrap_function(Func&& func) {
    // 创建闭包时同时保存函数和条件，避免执行时误用其他请求的线程槽。
    return [func=std::forward<Func>(func),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
	      // 延后调用仍要重新判断原条件是否有效。
	      return call_with_interruption(
		  interrupt_condition,
		  std::forward<Func>(func));
	    };
  }

  // 在等待锁之前捕获条件，取得锁后才决定能否进入临界区。
  template <typename Lock, typename Func>
  [[gnu::always_inline]]
  static auto with_lock(Lock& lock, Func&& func) {
    // 底层取得锁后执行回调，并在其结果成功或失败时解锁，具体保护范围由调用方决定。
    return seastar::with_lock(
      lock,
      [func=std::move(func),
       interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
      // 等锁期间若发生中断，返回失败并由外层释放已取得的锁。
      return call_with_interruption(interrupt_condition, func);
    });
  }

  // 顺序遍历已返回可中断结果的动作，每项完成后才推进。
  template <typename Iterator,
	    InvokeReturnsInterruptibleFuture<typename Iterator::reference> AsyncAction>
  [[gnu::always_inline]]
  static auto do_for_each(Iterator begin, Iterator end, AsyncAction&& action) {
    using Result = std::invoke_result_t<AsyncAction, typename Iterator::reference>;
    // 依据剥去包装后的结果类型选择适配的循环实现。
    if constexpr (seastar::Future<typename Result::core_type>) {
      // 用整个循环的完成结果恢复外层中断接口。
      return make_interruptible(
	  ::seastar::do_for_each(begin, end,
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	    (typename Iterator::reference x) mutable {
	    // 每项开始前复查条件，移出底层结果供循环等待。
	    return call_with_interruption(
		      interrupt_condition,
		      action,
		      std::forward<decltype(*begin)>(x)).to_future();
	  })
      );
    } else {
      // 另一分支使用支持业务错误集合的遍历实现。
      return make_interruptible(
	  ::crimson::do_for_each(begin, end,
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	    (typename Iterator::reference x) mutable {
	    // 各轮共享原条件，交还底层结果时保留类型化失败。
	    return call_with_interruption(
		      interrupt_condition,
		      action,
		      std::forward<decltype(*begin)>(x)).to_future();
	  })
      );
    }
  }

  // 为尚未包装的动作补上逐项检查，避免重复剥离结果。
  template <typename Iterator, typename AsyncAction>
  requires (!InvokeReturnsInterruptibleFuture<AsyncAction, typename Iterator::reference>)
  [[gnu::always_inline]]
  static auto do_for_each(Iterator begin, Iterator end, AsyncAction&& action) {
    // 能由底层直接等待的返回类型走通用顺序循环。
    if constexpr (seastar::InvokeReturnsAnyFuture<AsyncAction, typename Iterator::reference>) {
      return make_interruptible(
	  ::seastar::do_for_each(begin, end,
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	    (typename Iterator::reference x) mutable {
	    // 调用动作前恢复遍历开始时捕获的条件。
	    return call_with_interruption(
		      interrupt_condition,
		      action,
		      std::forward<decltype(*begin)>(x));
	  })
      );
    } else {
      // 其余返回类型由 Crimson 循环适配，外层仍得到可中断结果。
      return make_interruptible(
	  ::crimson::do_for_each(begin, end,
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
	    (typename Iterator::reference x) mutable {
	    // 直接交还检查后的动作结果，失败时循环不再启动后续项。
	    return call_with_interruption(
		      interrupt_condition,
		      action,
		      std::forward<decltype(*begin)>(x));
	  })
      );
    }
  }

  // 反复执行可中断动作，直到返回停止标志或产生失败。
  template <InvokeReturnsInterruptibleFuture AsyncAction>
  [[gnu::always_inline]]
  static auto repeat(AsyncAction&& action) {
    using Result = std::invoke_result_t<AsyncAction>;
    // 按动作的底层结果类型选用相应循环。
    if constexpr (seastar::Future<typename Result::core_type>) {
      return make_interruptible(
	  ::seastar::repeat(
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
	    // 每轮都重新探测条件，再把停止标志交给底层循环。
	    return call_with_interruption(
		      interrupt_condition,
		      action).to_future();
	  })
      );
    } else {
      // 需要保留错误集合时使用 Crimson 的重复执行接口。
      return make_interruptible(
	  ::crimson::repeat(
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
	    // 把当前轮的底层结果和错误交给循环决定是否继续。
	    return call_with_interruption(
		      interrupt_condition,
		      action).to_future();
	  })
      );
    }
  }

  // 仅对可重试的临时错误再次执行动作，成功即结束。
  template <InvokeReturnsInterruptibleFuture AsyncAction>
  [[gnu::always_inline]]
  static auto repeat_eagain(AsyncAction&& action) {
    // 让同一个动作对象存活到整个重试循环退出。
    return seastar::do_with(
      std::forward<AsyncAction>(action),
      [] (auto &f) {
      // 每次重试都经过外层循环的中断检查。
      return repeat([&f] {
	// 调用保存的动作，等待本轮成功或返回具体错误。
	return std::invoke(f
	).si_then([] {
	  // 正常完成后无需再试。
	  return seastar::stop_iteration::yes;
	}).handle_error_interruptible(
	  // 只有临时不可用错误明确要求再执行一轮。
	  [](const crimson::ct_error::eagain &e) {
	    return seastar::stop_iteration::no;
	  },
	  // 其他业务错误原样上送，避免把永久失败变成无限重试。
	  crimson::ct_error::pass_further_all{}
	);
      });
    });
  }

  // 对未包装的动作在每轮入口补上条件检查。
  template <typename AsyncAction>
  requires (!InvokeReturnsInterruptibleFuture<AsyncAction>)
  [[gnu::always_inline]]
  static auto repeat(AsyncAction&& action) {
    // 通用异步动作直接交给底层循环判断停止标志。
    if constexpr (seastar::InvokeReturnsAnyFuture<AsyncAction>) {
      return make_interruptible(
	  ::seastar::repeat(
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
	    // 每次启动前恢复保存的条件，失效时返回失败。
	    return call_with_interruption(
		      interrupt_condition,
		      action);
	  })
      );
    } else {
      // 其余类型由 Crimson 循环接收并保留其错误传播方式。
      return make_interruptible(
	  ::crimson::repeat(
	    [action=std::move(action),
	    interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]() mutable {
	    // 复用动作对象和最初捕获的条件，避免每轮更换上下文。
	    return call_with_interruption(
		      interrupt_condition,
		      action);
	  })
      );
    }
  }

  // 不等待上一项就启动下一项，最后汇合所有需要观察的结果。
  template <typename Iterator, typename Func>
  static inline auto parallel_for_each(
    Iterator begin,
    Iterator end,
    Func&& func
  ) noexcept {
    // 从单项回调推导汇合状态需要保留的错误类型。
    using ResultType = std::invoke_result_t<Func, typename Iterator::reference>;
    // 初始不分配状态，全部立即成功时无需额外等待。
    parallel_for_each_state<InterruptCond, ResultType>* s = nullptr;
    // 所有元素共用一个包装函数，捕获遍历开始时的条件。
    auto decorated_func =
      [func=std::forward<Func>(func),
      interrupt_condition=interrupt_cond<InterruptCond>.interrupt_cond]
      (decltype(*Iterator())&& x) mutable {
	// 每次调用前检查条件，已启动的其他任务仍可继续运行。
	return call_with_interruption(
		  interrupt_condition,
		  std::forward<Func>(func),
		  std::forward<decltype(*begin)>(x));
      };
    // Process all elements, giving each future the following treatment:
    //   - available, not failed: do nothing
    //   - available, failed: collect exception in ex
    //   - not available: collect in s (allocating it if needed)
    // 逐个启动整个区间，即使某项立即失败也继续收集其余结果。
    while (begin != end) {
      // 取出本轮元素并推进迭代器，将同步抛出也纳入结果。
      auto f = seastar::futurize_invoke(decorated_func, *begin++);
      // 立即成功无需保存，未完成和已失败两类都要交给汇合状态。
      if (!f.available() || f.failed()) {
	// 首次需要收集时才创建共享的等待状态。
	if (!s) {
	  // 估计剩余元素数量时要加回刚被取出的当前项。
	  auto n = (seastar::internal::iterator_range_estimate_vector_capacity(
		begin, end) + 1);
	  // 堆上状态由最终排空任务的回调负责释放。
	  s = new parallel_for_each_state<InterruptCond, ResultType>(n);
	}
	// 转交本项结果，稍后统一取出异常或等待完成。
	s->add_future(std::move(f));
      }
    }
    // If any futures were not available, hand off to parallel_for_each_state::start().
    // Otherwise we can return a result immediately.
    // 有待收取的任务时由状态对象接管后续唤醒。
    if (s) {
      // s->get_future() takes ownership of s (and chains it to one of the futures it contains)
      // so this isn't a leak
      // 先取得汇合结果再开始等待，状态可能在本次调用内释放。
      return s->get_future();
    }
    // 空区间或全部同步成功都可立即结束。
    return parallel_for_each_state<InterruptCond, ResultType>::now();
  }

  // 容器重载按完整区间派发，元素引用的寿命由调用方保证。
  template <typename Container, typename Func>
  static inline auto parallel_for_each(Container& container, Func&& func) noexcept {
    return parallel_for_each(
	    std::begin(container),
	    std::end(container),
	    std::forward<Func>(func));
  }

  // 启动一组映射操作，用共享累积值收取各个完成回调的结果。
  template <typename Iterator, typename Mapper, typename Initial, typename Reduce>
  static inline interruptible_future<InterruptCond, Initial> map_reduce(
    Iterator begin, Iterator end, Mapper&& mapper, Initial initial, Reduce&& reduce) {
    // 将累积值和归约函数放在同一个跨回调状态中。
    struct state {
      // 初值也是空区间直接交付的结果。
      Initial result;
      // 所有映射完成回调使用同一归约函数。
      Reduce reduce;
    };
    // 由最终回调持有共享引用，中间步骤只捕获裸指针。
    auto s = seastar::make_lw_shared(state{std::move(initial), std::move(reduce)});
    // 用已成功的空结果作为等待链起点。
    interruptible_future<InterruptCond> ret = seastar::make_ready_future<>();
    // 每轮启动一个映射，将前一轮等待链移入本轮闭包。
    while (begin != end) {
        // 映射结果就绪后才进入受条件检查的归约回调。
        ret = seastar::futurize_invoke(mapper, *begin++).then_wrapped_interruptible(
	    [s = s.get(), ret = std::move(ret)] (auto f) mutable {
            try {
                // 在等待此前链之前就更新累积值，不能据此假定按输入顺序归约。
                s->result = s->reduce(std::move(s->result), std::move(f).get());
                // 返回此前的等待链，让最终完成信号涵盖先前操作。
                return std::move(ret);
            } catch (...) {
                // 取值或归约抛出时保存当前异常，继续观察先前链的结果。
                return std::move(ret).then_wrapped_interruptible([ex = std::current_exception()] (auto f) {
                    // 此回调获准执行后消费先前结果，向外返回本次异常。
                    f.ignore_ready_future();
                    return seastar::make_exception_future<>(ex);
                });
            }
        });
    }
    // 最终成功回调持有状态，整条等待链成功后才移出累积值。
    return ret.then_interruptible([s] {
        return seastar::make_ready_future<Initial>(std::move(s->result));
    });
  }
  // 区间重载把首尾位置、初值与归约函数一并交给迭代器实现。
  template <typename Range, typename Mapper, typename Initial, typename Reduce>
  static inline interruptible_future<InterruptCond, Initial> map_reduce(
    Range&& range, Mapper&& mapper, Initial initial, Reduce&& reduce) {
    return map_reduce(std::begin(range), std::end(range), std::forward<Mapper>(mapper),
		      std::move(initial), std::move(reduce));
  }

  // 已经启动的异步结果直接移交汇合工具。
  template<typename Fut>
  requires seastar::Future<Fut> || IsInterruptibleFuture<Fut>
  static auto futurize_invoke_if_func(Fut&& fut) noexcept {
	return std::forward<Fut>(fut);
  }

  // 对传入的可调用对象先发起调用，将返回值或异常统一成异步结果。
  template<typename Func>
  requires (!seastar::Future<Func>) && (!IsInterruptibleFuture<Func>)
  static auto futurize_invoke_if_func(Func&& func) noexcept {
	return seastar::futurize_invoke(std::forward<Func>(func));
  }

  // 等所有输入就绪并保留各项结果，供上层逐项检查失败。
  template <typename... FutOrFuncs>
  static inline auto when_all(FutOrFuncs&&... fut_or_funcs) noexcept {
    return ::seastar::internal::when_all_impl(
	futurize_invoke_if_func(std::forward<FutOrFuncs>(fut_or_funcs))...);
  }

  // 全部成功才提取各项成功值，失败由底层汇合接口传播。
  template <typename... FutOrFuncs>
  static inline auto when_all_succeed(FutOrFuncs&&... fut_or_funcs) noexcept {
    return ::seastar::internal::when_all_succeed_impl(
	futurize_invoke_if_func(std::forward<FutOrFuncs>(fut_or_funcs))...);
  }

  // This is a simpler implemation than seastar::when_all_succeed.
  // We are not using ::seastar::internal::complete_when_all
  // 向量重载借用并行遍历汇合完成信号，不在此构造值向量。
  template <typename T>
  static inline auto when_all_succeed(std::vector<interruptible_future<InterruptCond, T>>&& futures) noexcept {
    // 遍历时逐项移交已有结果，由同一套收取逻辑等待。
    return interruptor::parallel_for_each(futures,
    [] (auto&& ifut) -> interruptible_future<InterruptCond, T> {
      // 移动原句柄，不会重新启动对应任务。
      return std::move(ifut);
    });
  }


  // 在协作线程中运行同步函数，显式传递原调用链的条件。
  template <typename Func,
	    typename Result = futurize_t<std::invoke_result_t<Func>>>
  static inline Result async(Func&& func) {
    // 启动前保存条件引用，避免线程切换时丢失。
    auto interruption_condition = interrupt_cond<InterruptCond>.interrupt_cond;
    INTR_FUT_DEBUG(
      "interruptible_future_detail::async() yielding out, "
      "interrupt_cond {},{} cleared",
      (void*)interruption_condition.get(),
      typeid(InterruptCond).name());
    // 暂时退出调用方这一层，防止新线程继承错误的嵌套深度。
    interrupt_cond<InterruptCond>.reset();
    // 让新线程闭包独立持有函数和条件。
    auto ret = seastar::async([func=std::forward<Func>(func),
			       interruption_condition] () mutable {
      // 新执行段先检查条件，若已失效则以同步异常退出。
      return non_futurized_call_with_interruption(
	  interruption_condition, std::forward<Func>(func));
    });
    // 获得异步句柄后立即恢复调用方上下文，无需等任务结束。
    interrupt_cond<InterruptCond>.set(interruption_condition);
    INTR_FUT_DEBUG(
      "interruptible_future_detail::async() yield back, interrupt_cond: {},{}",
      (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
      typeid(InterruptCond).name());
    return ret;
  }

  // 在协作线程等待外部结果时暂时撤下当前条件。
  template <class FutureT>
  static decltype(auto) green_get(FutureT&& fut) {
    // 已就绪的结果直接取出，不触发等待后的复查。
    if (fut.available()) {
      return fut.get();
    }
    // destined to wait!
    // 保存当前条件以便等待结束后重新进入。
    auto interruption_condition = interrupt_cond<InterruptCond>.interrupt_cond;
    INTR_FUT_DEBUG(
      "green_get() waiting, interrupt_cond: {},{}",
      (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
      typeid(InterruptCond).name());
    // 挂起前撤下本层条件，避免其他任务误用。
    interrupt_cond<InterruptCond>.reset();
    try {
      // 先等待底层操作，若其失败则直接进入异常恢复路径。
      auto&& value = fut.get();
      // 获取成功值后再判断等待期间是否出现中断。
      auto ifut = interruption_condition->template may_interrupt<future<void>>();
      // 条件已失效时抛出中断，跳过成功值交付。
      if (ifut) {
        std::rethrow_exception(ifut->get_exception());
      }
      // 交回结果前恢复原执行段的条件。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
        "green_get() got, interrupt_cond: {},{}",
        (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
        typeid(InterruptCond).name());
      return std::move(value);
    } catch (std::exception &e) {
      // 底层失败或中断抛出标准异常时也须恢复条件再向外抛出。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
        "green_get() error {}, interrupt_cond: {},{}",
        e,
        (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
        typeid(InterruptCond).name());
      throw;
    }
  }

  // 主动让出执行权，重新获得调度后检查当前链能否继续。
  static void yield() {
    // 只有活动作用域才能配对撤下和恢复条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 让出期间以局部引用保留原条件对象。
    auto interruption_condition = interrupt_cond<InterruptCond>.interrupt_cond;
    INTR_FUT_DEBUG(
      "interruptible_future_detail::yield() yielding out, "
      "interrupt_cond {},{} cleared",
      (void*)interruption_condition.get(),
      typeid(InterruptCond).name());
    // 调度其他任务前退出本层执行上下文。
    interrupt_cond<InterruptCond>.reset();
    try {
      // 当前协作线程暂停，其他任务可在同一分片推进。
      seastar::thread::yield();
      // 再次运行时先恢复条件，后续回调才可继承原链。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
	"interruptible_future_detail::yield() yield back, interrupt_cond: {},{}",
	(void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
	typeid(InterruptCond).name());
    } catch (std::exception &e) {
      // 让出操作抛出标准异常时恢复原条件再传递失败。
      interrupt_cond<InterruptCond>.set(interruption_condition);
      INTR_FUT_DEBUG(
	"interruptible_future_detail::yield() error {}, interrupt_cond: {},{}",
	e,
	(void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
	typeid(InterruptCond).name());
      throw;
    }
    // 恢复后读取当前条件，覆盖暂停期间发生的状态变化。
    auto &interrupt_condition = *interrupt_cond<InterruptCond>.interrupt_cond;
    auto fut = interrupt_condition.template may_interrupt<future<void>>();
    // 若已中断，同步抛出而不继续执行让出点之后的业务。
    if (fut) {
      std::rethrow_exception(fut->get_exception());
    }
  }

  // 仅在调度器建议让出时切换上下文并检查中断。
  static void maybe_yield() {
    // 即使本次无需让出，调用也要求存在活动条件。
    ceph_assert(interrupt_cond<InterruptCond>.interrupt_cond);
    // 无需让出时直接返回，本次不会调用中断探测。
    if (seastar::thread::should_yield()) {
      // 暂存当前链引用，确保调度回来时能恢复同一对象。
      auto interruption_condition = interrupt_cond<InterruptCond>.interrupt_cond;
      INTR_FUT_DEBUG(
	"interruptible_future_detail::may_yield() yielding out, "
	"interrupt_cond {},{} cleared",
	(void*)interruption_condition.get(),
	typeid(InterruptCond).name());
      // 让同分片接下来运行的任务不继承本层条件。
      interrupt_cond<InterruptCond>.reset();
      try {
	// 交出当前协作线程的执行机会。
	seastar::thread::yield();
	// 恢复运行后重新登记本层条件。
	interrupt_cond<InterruptCond>.set(interruption_condition);
	INTR_FUT_DEBUG(
	  "interruptible_future_detail::may_yield() yield back, interrupt_cond: {},{}",
	  (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
	  typeid(InterruptCond).name());
      } catch (std::exception &e) {
	// 若调度抛出标准异常，先平衡之前的退出操作。
	interrupt_cond<InterruptCond>.set(interruption_condition);
	INTR_FUT_DEBUG(
	  "interruptible_future_detail::may_yield() error {}, interrupt_cond: {},{}",
	  e,
	  (void*)interrupt_cond<InterruptCond>.interrupt_cond.get(),
	  typeid(InterruptCond).name());
        throw;
      }
      // 只有实际让出过才检查业务前提是否仍然成立。
      auto &interrupt_condition = *interrupt_cond<InterruptCond>.interrupt_cond;
      auto fut = interrupt_condition.template may_interrupt<future<void>>();
      // 将检测到的中断转换为同步异常交给上层。
      if (fut) {
        std::rethrow_exception(fut->get_exception());
      }
    }
  }
};

} // namespace crimson::interruptible

namespace seastar {

// 让底层异步框架识别普通可中断结果并保留原包装。
template <typename InterruptCond, typename... T>
struct futurize<::crimson::interruptible::interruptible_future_detail<
  InterruptCond, seastar::future<T...>>> {
  // 适配后的结果仍使用调用链选定的条件类型。
  using type = ::crimson::interruptible::interruptible_future_detail<
    InterruptCond, seastar::future<T...>>;

  // 同时提供成功值与元组表示以匹配底层构造入口。
  using value_type = typename type::value_type;
  using tuple_type = typename type::tuple_type;

  // 从可转移的元组直接构造已就绪结果。
  static type from_tuple(tuple_type&& value) {
    return type(set_from_tuple_ready_future_marker(), std::move(value));
  }
  // 对借用的只读元组使用保留源内容的构造路径。
  static type from_tuple(const tuple_type& value) {
    return type(set_from_tuple_ready_future_marker(), value);
  }
  // 单个值走普通成功标记并转移所有权。
  static type from_tuple(value_type&& value) {
    return type(set_ready_future_marker(), std::move(value));
  }
  // 只读单值用常量引用交给成功结果构造器。
  static type from_tuple(const value_type& value) {
    return type(set_ready_future_marker(), value);
  }

  // 调用返回可中断结果的函数，把同步异常归入相同结果类型。
  template <typename Func, typename... FuncArgs>
  [[gnu::always_inline]]
  static inline type invoke(Func&& func, FuncArgs&&... args) noexcept {
    try {
      return func(std::forward<FuncArgs>(args)...);
    } catch (...) {
      // 保留当前异常供后续失败回调消费。
      return make_exception_future(std::current_exception());
    }
  }

  // 底层空值占位表示业务函数无需实参。
  template <typename Func>
  [[gnu::always_inline]]
  static type invoke(Func&& func, seastar::internal::monostate) noexcept {
    try {
      // 去掉占位参数后按无参形式执行函数。
      return ::seastar::futurize_invoke(std::forward<Func>(func));
    } catch (...) {
      // 无参调用发生异常时也交由异步失败通道传播。
      return make_exception_future(std::current_exception());
    }
  }

  // 从异常对象或指针构造与原成功类型匹配的失败结果。
  template <typename Arg>
  static inline type make_exception_future(Arg&& arg) noexcept {
    return seastar::make_exception_future<T...>(std::forward<Arg>(arg));
  }

  // 已有失败状态可直接移交内部构造器。
  static inline type make_exception_future(future_state_base&& state) noexcept {
    return seastar::internal::make_exception_future<T...>(std::move(state));
  }

  // 将函数返回结果转发给等待方的承诺，完成时间由该结果决定。
  template<typename PromiseT, typename Func>
  static void satisfy_with_result_of(PromiseT&& pr, Func&& func) {
    func().forward_to(std::move(pr));
  }
};

// 为带业务错误集合的可中断结果提供独立适配。
template <typename InterruptCond,
	  template <typename...> typename ErroratedFuture,
	  typename... T>
struct futurize<
  ::crimson::interruptible::interruptible_future_detail<
    InterruptCond,
    ErroratedFuture<::crimson::errorated_future_marker<T...>>
  >
> {
  // 外部结果保留中断条件和业务错误标记。
  using type = ::crimson::interruptible::interruptible_future_detail<
    InterruptCond,
    ErroratedFuture<::crimson::errorated_future_marker<T...>>>;
  // 底层类型用于访问原有错误构造规则。
  using core_type = ErroratedFuture<
      ::crimson::errorated_future_marker<T...>>;
  // 为后续组合保留中断条件和允许传播的错误集合。
  using errorator_type =
    ::crimson::interruptible::interruptible_errorator<
      InterruptCond,
      typename ErroratedFuture<
	::crimson::errorated_future_marker<T...>>::errorator_type>;

  // 调用类型化回调，正常返回值直接沿既定接口转交。
  template<typename Func, typename... FuncArgs>
  static inline type invoke(Func&& func, FuncArgs&&... args) noexcept {
    try {
        return func(std::forward<FuncArgs>(args)...);
    } catch (...) {
        // 同步抛出时通过错误集合的异常构造路径保留失败。
        return make_exception_future(std::current_exception());
    }
  }

  // 类型化无值前驱也须去掉底层占位参数。
  template <typename Func>
  [[gnu::always_inline]]
  static type invoke(Func&& func, seastar::internal::monostate) noexcept {
    try {
      // 让无参函数按自身返回类型生成异步结果。
      return ::seastar::futurize_invoke(std::forward<Func>(func));
    } catch (...) {
      // 将无参调用抛出的异常封入匹配的类型化结果。
      return make_exception_future(std::current_exception());
    }
  }

  // 委托原错误集合创建失败结果，避免丢失业务错误类型。
  template <typename Arg>
  static inline type make_exception_future(Arg&& arg) noexcept {
    return core_type::errorator_type::template make_exception_future2<T...>(
	std::forward<Arg>(arg));
  }

  // 将类型化函数的最终完成状态转给现有等待方。
  template<typename PromiseT, typename Func>
  static void satisfy_with_result_of(PromiseT&& pr, Func&& func) {
    func().forward_to(std::move(pr));
  }

};

// 沿用底层结果的回调基类，使包装结果能接入原有调度机制。
template <typename InterruptCond, typename FutureType>
struct continuation_base_from_future<
  ::crimson::interruptible::interruptible_future_detail<InterruptCond, FutureType>> {
  using type = typename seastar::continuation_base_from_future<FutureType>::type;
};

// 将包装类型标记为异步结果，避免通用工具把它当作普通成功值。
template <typename InterruptCond, typename FutureType>
struct is_future<
  ::crimson::interruptible::interruptible_future_detail<
    InterruptCond,
    FutureType>>
 : std::true_type {};
} // namespace seastar
