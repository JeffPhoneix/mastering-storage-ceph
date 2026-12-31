// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <exception>
#include <system_error>

#include <seastar/core/future-util.hh>

#include "common/fmt_common.h"
#include "crimson/common/utility.h"
#include "include/ceph_assert.h"

class transaction_manager_test_t;

namespace crimson::interruptible {

// 可中断并行收集器也需要访问带错误集的底层完成状态。
template <typename, typename>
class parallel_for_each_state;

// 中断包装在原结果外增加条件检查，保留其业务错误类型。
template <typename, typename>
class interruptible_future_detail;

}

namespace crimson {

// crimson::do_for_each_state is the mirror of seastar::do_for_each_state with FutureT
// 串行遍历首次等待或让步后，由这个回调接手剩余区间。
template <typename Iterator, typename AsyncAction, typename FutureT>
class do_for_each_state final : public seastar::continuation_base<> {
  // 始终指向尚未发起动作的下一项。
  Iterator _begin;
  // 尾后迭代器限定剩余范围，调用方须保持区间有效。
  Iterator _end;
  // 跨多次调度保留同一个动作及其捕获状态。
  AsyncAction _action;
  // 向外部等待者交付整轮遍历的首个失败或最终成功。
  seastar::promise<> _pr;

public:
  // 接管剩余迭代器和动作，同时等待已发起的这一项。
  do_for_each_state(Iterator begin, Iterator end, AsyncAction action,
      FutureT&& first_unavailable)
    : _begin(std::move(begin)), _end(std::move(end)), _action(std::move(action)) {
      // 把自身登记到当前结果上，完成后再检查是否继续。
      seastar::internal::set_callback(std::move(first_unavailable), this);
  }
  // 每次被唤醒都先检查上一项，再尽量同步推进。
  virtual void run_and_dispose() noexcept override {
    // 默认离开回调就释放状态，只有重新登记时才交出所有权。
    std::unique_ptr<do_for_each_state> zis(this);
    // 上一项异步失败时直接移交失败状态，不再启动后续动作。
    if (_state.failed()) {
      _pr.set_urgent_state(std::move(_state));
      return;
    }
    // 按原顺序处理剩余元素，每次只启动一个动作。
    while (_begin != _end) {
      // 把动作的直接异常也转换成可检查的异步失败。
      auto f = seastar::futurize_invoke(_action, *_begin);
      // 先推进游标，恢复后不会重复处理当前元素。
      ++_begin;
      // 已知失败直接转交总承诺，剩余元素不再执行。
      if (f.failed()) {
        f._forward_to(std::move(_pr));
        return;
      }
      // 操作未完成或反应器需要让步时都通过回调续跑。
      if (!f.available() || seastar::need_preempt()) {
        // 清空上次收到的完成状态，再用同一对象等待本次结果。
        _state = {};
	seastar::internal::set_callback(std::move(f), this);
        // 已登记的回调还要访问本对象，退出时暂不销毁。
        zis.release();
        return;
      }
    }
    // 此前每项均成功且区间耗尽，才通知整轮完成。
    _pr.set_value();
  }
  // 把总承诺的等待者交给调度器追踪。
  task* waiting_task() noexcept override {
    return _pr.waiting_task();
  }
  // 向调用方返回带原动作错误集的整轮结果。
  FutureT get_future() {
    return _pr.get_future();
  }
};

// 在当前执行片段内先顺序推进，首次需要暂停时才分配回调状态。
template<typename Iterator, typename AsyncAction,
  typename FutureT = std::invoke_result_t<AsyncAction, typename Iterator::reference>>
inline FutureT do_for_each_impl(Iterator begin, Iterator end, AsyncAction action) {
  // 逐个启动半开区间内的动作，前一项成功才处理下一项。
  while (begin != end) {
    auto f = seastar::futurize_invoke(action, *begin);
    // 保存下一项位置，即使当前结果需要等待也不重复发起。
    ++begin;
    // 同步失败时直接保留该项错误返回。
    if (f.failed()) {
      return f;
    }
    // 未就绪或需要让出执行权时把剩余工作移至堆上。
    if (!f.available() || seastar::need_preempt()) {
      // s will be freed by run_and_dispose()
      // 当前结果连同动作一起移交，后续由回调自行管理生命周期。
      auto* s = new crimson::do_for_each_state<Iterator, AsyncAction, FutureT>{
        std::move(begin), std::move(end), std::move(action), std::move(f)};
        return s->get_future();
    }
  }
  // 空区间或全程同步成功都无需再排队。
  return seastar::make_ready_future<>();
}

// 以迭代器指定串行范围，动作的返回类型决定错误集。
template<typename Iterator, typename AsyncAction>
inline auto do_for_each(Iterator begin, Iterator end, AsyncAction action) {
  return ::crimson::do_for_each_impl(begin, end, std::move(action));
}

// 容器重载只借用首尾迭代器，异步遍历期间容器须有效。
template<typename Container, typename AsyncAction>
inline auto do_for_each(Container& c, AsyncAction action) {
  return ::crimson::do_for_each(std::begin(c), std::end(c), std::move(action));
}

// 重复调用动作，直到收到停止标志或本轮失败。
template<typename AsyncAction>
inline auto repeat(AsyncAction action) {
  // 从动作结果提取错误集，循环结束时仅去掉停止标志。
  using errorator_t =
    typename ::seastar::futurize_t<std::invoke_result_t<AsyncAction>>::errorator_type;

  // 同步完成且要求继续的轮次在当前调用中直接执行。
  while (true) {
    auto f = ::seastar::futurize_invoke(action);
    // 失败立即停止，把原异常交给不带循环标志的结果。
    if (f.failed()) {
      return errorator_t::template make_exception_future2<>(
        f.get_exception()
      );
    } else if (f.available()) {
      // 已就绪时直接读取停止标志，为否则进入下一轮。
      if (auto done = f.get()) {
        return errorator_t::template make_ready_future<>();
      }
    } else {
      // 未就绪时把动作移入成功回调，当前失败将跳过续跑。
      return std::move(f)._then(
        [action = std::move(action)] (auto stop) mutable {
          // 异步收到停止标志后交付空成功结果。
          if (stop == seastar::stop_iteration::yes) {
            return errorator_t::template make_ready_future<>();
          }
          // 只有明确要求继续才把同一动作移交下一轮。
          return ::crimson::repeat(
            std::move(action));
        });
    }
  }
}

// define the interface between error types and errorator
// 为固定错误码和带状态异常提供统一的类型识别与转换入口。
template <class ConcreteErrorT>
class error_t {
  // 取得实际存入异常指针的类型，用于精确匹配。
  static constexpr const std::type_info& get_exception_ptr_type_info() {
    return ConcreteErrorT::exception_ptr_type_info();
  }

  // 匹配后按具体错误的表示方式恢复处理器入参。
  decltype(auto) static from_exception_ptr(std::exception_ptr ep) {
    return ConcreteErrorT::from_exception_ptr(std::move(ep));
  }

  template <class... AllowedErrorsT>
  friend struct errorator;

  template <class ErrorVisitorT, class FuturatorT>
  friend class maybe_handle_error_t;

protected:
  // 通过派生类型选择共享载体或该次失败自己的异常指针。
  std::exception_ptr to_exception_ptr() const {
    const auto* concrete_error = static_cast<const ConcreteErrorT*>(this);
    return concrete_error->to_exception_ptr();
  }

public:
  // 按具体错误支持的回调签名包装用户处理函数。
  template <class Func>
  static decltype(auto) handle(Func&& func) {
    return ConcreteErrorT::handle(std::forward<Func>(func));
  }
};

// 标记会终止执行的处理器，分派器无需用其返回值替换原结果。
struct no_touch_error_marker {};

// unthrowable_wrapper ensures compilation failure when somebody
// would like to `throw make_error<...>)()` instead of returning.
// returning allows for the compile-time verification of future's
// AllowedErrorsV and also avoid the burden of throwing.
// 把固定错误值编码进类型，让调用方用返回值传播可检查的错误。
template <class ErrorT, ErrorT ErrorV>
struct unthrowable_wrapper : error_t<unthrowable_wrapper<ErrorT, ErrorV>> {

  // 处理器看到的底层错误值类型由模板参数确定。
  using error_type_t = ErrorT;

  // 禁止复制单例，避免把工厂返回的引用直接复制成抛出对象。
  unthrowable_wrapper(const unthrowable_wrapper&) = delete;
  // 同一种固定错误只需一个只读实例。
  [[nodiscard]] static const auto& make() {
    static constexpr unthrowable_wrapper instance{};
    return instance;
  }

  // 取得该错误类型共用的异常载体，便于直接构造失败结果。
  static auto exception_ptr() {
    return make().to_exception_ptr();
  }

  // 按处理器可接受的参数选择调用方式，优先保留继续转发的能力。
  template<class Func>
  static auto handle(Func&& func) {
    return [
      func = std::forward<Func>(func)
    ] (const unthrowable_wrapper& raw_error) mutable -> decltype(auto) {
      // 双参数处理器同时得到底层错误和可原样返回的包装。
      if constexpr (std::is_invocable_v<Func, ErrorT, decltype(raw_error)>) {
	// check whether the handler wants to take the raw error object which
	// would be the case if it wants conditionally handle-or-pass-further.
        return std::invoke(std::forward<Func>(func),
                           ErrorV,
                           std::move(raw_error));
      } else if constexpr (std::is_invocable_v<Func, ErrorT>) {
        // 只关心原因时传入类型绑定的固定错误值。
        return std::invoke(std::forward<Func>(func), ErrorV);
      } else {
        // 无需查看错误内容时直接调用无参处理器。
        return std::invoke(std::forward<Func>(func));
      }
    };
  }

  // 把该类型的错误原样留给下一层处理。
  struct pass_further {
    decltype(auto) operator()(const unthrowable_wrapper& e) {
      return e;
    }
  };

  // 空动作自身返回空类型，不能通过下方禁止空返回的分派检查。
  struct discard {
    decltype(auto) operator()(const unthrowable_wrapper&) {
    }
  };

  // 为不应发生的固定错误生成带现场信息的终止回调。
  template <typename... Args>
  static auto assert_failure(fmt::format_string<Args...> fmt_str, Args&&... args) {
    fmt::string_view sv = fmt_str;
    // 保留格式视图和参数，只有命中这类错误才生成消息。
    return [sv, ...captured = std::forward<Args>(args)](const unthrowable_wrapper& raw_error) mutable
        -> no_touch_error_marker {
      // 取出底层错误说明，连同调用方提供的原因中止进程。
      handle([&] (auto&& error_v) {
        ceph_abort_msg(fmt::format("{}: {}",
          fmt::vformat(sv, fmt::make_format_args(captured...)),
          error_v.message()));
      })(raw_error);
      return no_touch_error_marker{};
    };
  }

private:
  // can be used only to initialize the `instance` member
  // 限制构造入口，使普通调用方通过单例取得固定错误。
  explicit unthrowable_wrapper() = default;

  // implement the errorable interface
  // 每个固定值有独立的可抛载体类型，分派时无需比较运行时数值。
  struct throwable_carrier{};
  // 所有同类型失败共享这一份异常指针。
  static std::exception_ptr carrier_instance;

  // 匹配时比较载体类型，底层错误码类型可能被多个值共用。
  static constexpr const std::type_info& exception_ptr_type_info() {
    return typeid(throwable_carrier);
  }
  // 复制共享异常引用即可传递固定错误。
  auto to_exception_ptr() const {
    // error codes don't need to instantiate `std::exception_ptr` each
    // time as the code is actually a part of the type itself.
    // `std::make_exception_ptr()` on modern enough GCCs is quite cheap
    // (see the Gleb Natapov's patch eradicating throw/catch there),
    // but using one instance per type boils down the overhead to just
    // ref-counting.
    return carrier_instance;
  }
  // 类型已确定错误值，恢复时无需读取异常对象内容。
  static const auto& from_exception_ptr(std::exception_ptr) {
    return make();
  }

  friend class error_t<unthrowable_wrapper<ErrorT, ErrorV>>;
};

// 每个模板实例初始化一次载体，后续失败复用它。
template <class ErrorT, ErrorT ErrorV>
std::exception_ptr unthrowable_wrapper<ErrorT, ErrorV>::carrier_instance = \
  std::make_exception_ptr<
    unthrowable_wrapper<ErrorT, ErrorV>::throwable_carrier>({});


// 需要区分同类型的不同运行时值时，为每次失败保存异常对象。
template <class ErrorT>
struct stateful_error_t : error_t<stateful_error_t<ErrorT>> {

  // 回调按实际保存的异常类型接收错误内容。
  using error_type_t = ErrorT;

  // 创建时把本次错误值装入异常指针，跨异步边界保留其状态。
  template <class... Args>
  explicit stateful_error_t(Args&&... args)
    : ep(std::make_exception_ptr<ErrorT>(std::forward<Args>(args)...)) {
  }

  // 为有状态错误适配无参、读取内容或条件转发三种处理方式。
  template<class Func>
  static auto handle(Func&& func) {
    return [
      func = std::forward<Func>(func)
    ] (stateful_error_t<ErrorT>&& e) mutable -> decltype(auto) {
      // 无参处理器不依赖异常内容，可跳过重新抛出。
      if constexpr (std::is_invocable_v<Func>) {
        return std::invoke(std::forward<Func>(func));
      }
      try {
        // 需访问具体值时重新抛出并按原类型捕获。
        std::rethrow_exception(e.ep);
      } catch (const ErrorT& obj) {
        // 同时传出异常内容和包装，让回调能选择继续传播。
        if constexpr (std::is_invocable_v<Func, decltype(obj), decltype(e)>) {
          return std::invoke(std::forward<Func>(func), obj, e);
	} else if constexpr (std::is_invocable_v<Func, decltype(obj)>) {
          // 只请求内容时借用捕获到的异常对象。
          return std::invoke(std::forward<Func>(func), obj);
	}
      }
      // 未能走到支持的返回路径时中止，避免伪造成功结果。
      ceph_abort_msg("exception type mismatch -- impossible!");
    };
  }

  // 为携带运行时消息的错误生成不可恢复的失败处理器。
  template <typename... Args>
  static auto assert_failure(fmt::format_string<Args...> fmt_str, Args&&... args) {
    fmt::string_view sv = fmt_str;
    return [sv, ...captured = std::forward<Args>(args)](stateful_error_t<ErrorT>&& raw_error) mutable
        -> no_touch_error_marker {
      // 解出本次异常的消息后与调用方描述一起报告并终止。
      handle([&] (auto&& error_v) {
        ceph_abort_msg(fmt::format("{}: {}",
          fmt::vformat(sv, fmt::make_format_args(captured...)),
          error_v.message()));
      })(std::move(raw_error));
      return no_touch_error_marker{};
    };
  }

  // 向需要重新抛出错误的调用者提供原始异常引用。
  auto exception_ptr() {
    return ep;
  }

private:
  // 该指针拥有本次失败的具体状态。
  std::exception_ptr ep;

  // 从已有失败恢复包装时直接接管异常指针。
  explicit stateful_error_t(std::exception_ptr ep) : ep(std::move(ep)) {}

  // 按保存的实际错误类型匹配，无需额外固定值载体。
  static constexpr const std::type_info& exception_ptr_type_info() {
    return typeid(ErrorT);
  }
  // 把原异常引用交给异步失败状态。
  auto to_exception_ptr() const {
    return ep;
  }
  // 从失败结果恢复包装时保留原对象和错误内容。
  static stateful_error_t<ErrorT> from_exception_ptr(std::exception_ptr ep) {
    return stateful_error_t<ErrorT>(std::move(ep));
  }

  friend class error_t<stateful_error_t<ErrorT>>;
};

namespace _impl {
  // 让依赖模板参数的失败检查延后到实例化时判断。
  template <class T> struct always_false : std::false_type {};
};

// 逐一尝试声明的错误类型，未匹配时保留原失败。
template <class ErrorVisitorT, class FuturatorT>
class maybe_handle_error_t {
  // 记录原异常的动态类型，供每次候选检查使用。
  const std::type_info& type_info;
  // 初始结果保存原异常，匹配后才改成处理器返回的结果。
  typename FuturatorT::type result;
  // 保存本次分派使用的错误访问器。
  ErrorVisitorT errfunc;

public:
  // NOTE: `__cxa_exception_type()` is an extension of the language.
  // It should be available both in GCC and Clang but a fallback
  // (based on `std::rethrow_exception()` and `catch`) can be made
  // to handle other platforms if necessary.
  // 先读出异常类型再移交指针，未声明的异常仍有传播路径。
  maybe_handle_error_t(ErrorVisitorT&& errfunc, std::exception_ptr ep)
    : type_info(*ep.__cxa_exception_type()),
      result(FuturatorT::make_exception_future(std::move(ep))),
      errfunc(std::forward<ErrorVisitorT>(errfunc)) {
  }

  // 针对一个候选错误校验接口，只有实际类型一致才消费异常。
  template <class ErrorT>
  void handle() {
    // 每个声明的错误都必须存在可调用的处理分支。
    static_assert(std::is_invocable<ErrorVisitorT, ErrorT>::value,
                  "provided Error Visitor is not exhaustive");

    // Forbid any error handlers that are returning void.
    // See: https://tracker.ceph.com/issues/69406
    using return_t = std::invoke_result_t<ErrorVisitorT, ErrorT>;
    // 禁止用空返回隐式吞掉错误，终止分支须返回专用标记。
    static_assert(!std::is_same_v<return_t, void>,
                  "error handlers mustn't return void");

    // The code below checks for exact match only while
    // `catch` would allow to match against a base class as well.
    // However, this shouldn't be a big issue for `errorator` as
    // ErrorVisitorT are already checked for exhaustiveness at compile-time.
    // TODO: why/when is this possible?
    // 仅接受完全相同的异常类型，基类匹配不会在此接管。
    if (type_info != ErrorT::error_t::get_exception_ptr_type_info()) {
        return;
    }

    // 取走原失败再写入新结果，避免覆盖尚未消费的异常。
    auto ep = take_exception_from_future();

    // Any assert_* handler we have:
    // assert_failure, assert_all, and assert_all_func_t
    // are expected to return void since we actually abort in them.
    // This is why we need a way to diffreciate between them and between
    // non-aborting error handlers (e.g handle) - for that we use the dedicated
    // label of: no_touch_error_marker. Otherwise we would fail the above
    // static assertion.
    // 终止处理器只执行副作用，标记不会被当作正常业务值。
    if constexpr (std::is_same_v<return_t, no_touch_error_marker>) {
      std::ignore = std::invoke(std::forward<ErrorVisitorT>(errfunc),
                                ErrorT::error_t::from_exception_ptr(std::move(ep)));
    } else {
      // In C++ throwing an exception isn't the sole way to signal
      // error with it. This approach nicely fits cold, infrequent cases
      // but when applied to a hot one, it will likely hurt performance.
      //
      // Alternative approach is to create `std::exception_ptr` on our
      // own and place it in the future via `make_exception_future()`.
      // When it comes to handling, the pointer can be interrogated for
      // pointee's type with `__cxa_exception_type()` instead of costly
      // re-throwing (via `std::rethrow_exception()`) and matching with
      // `catch`. The limitation here is lack of support for hierarchies
      // of exceptions.

       // TODO: add missing explanation
      // 处理器的结果能直接赋给目标时保留其原有异步状态。
      if constexpr (std::is_assignable_v<decltype(result), return_t>) {
        result = std::invoke(std::forward<ErrorVisitorT>(errfunc),
                             ErrorT::error_t::from_exception_ptr(std::move(ep)));
      } else {
        // 其他返回形式通过目标适配器归一为同一种异步结果。
        result = FuturatorT::invoke(
          std::forward<ErrorVisitorT>(errfunc),
          ErrorT::error_t::from_exception_ptr(std::move(ep)));
      }
    }
  }

  // 所有候选检查完毕后一次性移走结果。
  auto get_result() && {
    return std::move(result);
  }

  // seastar::future::get_exception()&& calls take_exception() internally.
  // This will result in the future state to be "state::invalid".
  // That way when using seastar::future `operator=()`,
  // report_failed_future() won't be called.
  // 以右值提取异常，使原结果失效并可安全重新赋值。
  std::exception_ptr take_exception_from_future() {
    auto&& ep = std::move(result).get_exception();
    return ep;
  }
};

// 按传入顺序选择首个可接受当前参数的处理器，通用兜底应排在最后。
template <class FuncHead, class... FuncTail>
static constexpr auto composer(FuncHead&& head, FuncTail&&... tail) {
  return [
    head = std::forward<FuncHead>(head),
    // perfect forwarding in lambda's closure isn't available in C++17
    // using tuple as workaround; see: https://stackoverflow.com/a/49902823
    // 把尚未尝试的处理器保存在闭包中，留给递归匹配。
    tail = std::make_tuple(std::forward<FuncTail>(tail)...)
  ] (auto&&... args) mutable -> decltype(auto) {
    // 首项签名匹配就直接调用，不再尝试后续处理器。
    if constexpr (std::is_invocable_v<FuncHead, decltype(args)...>) {
      return std::invoke(std::forward<FuncHead>(head),
                         std::forward<decltype(args)>(args)...);
    } else if constexpr (sizeof...(FuncTail) > 0) {
      using next_composer_t = decltype(composer<FuncTail...>);
      // 当前项不适用时展开剩余处理器，保持原有优先次序。
      auto&& next = std::apply<next_composer_t>(composer<FuncTail...>,
                                                std::move(tail));
      return std::invoke(std::move(next),
                         std::forward<decltype(args)>(args)...);
    } else {
      // 候选耗尽仍不匹配时在编译期拒绝该组合。
      static_assert(
	std::is_invocable_v<FuncHead, decltype(args)...> ||
	(sizeof...(FuncTail) > 0),
      "composition is not exhaustive");
      return no_touch_error_marker{};
    }
  };
}

// 把成功值类型嵌入统一标记，供不同错误集共用异步适配特化。
template <class ValueT>
struct errorated_future_marker{};

// 并行收集状态按允许的错误集实例化，实现在辅助头文件中。
template <class... AllowedErrors>
class parallel_for_each_state;

// 只接受继承相应错误接口的包装，普通错误数值不能直接加入集合。
template <class T>
static inline constexpr bool is_error_v = std::is_base_of_v<error_t<T>, T>;

// 用类型参数列出调用方需要处理的业务错误。
template <typename... AllowedErrors>
struct errorator;

// 并行区间入口保留给定错误集，成功时不返回逐项值。
template <typename Iterator, typename Func, typename... AllowedErrors>
static inline typename errorator<AllowedErrors...>::template future<>
parallel_for_each(Iterator first, Iterator last, Func&& func) noexcept;

// 通过返回类型约束错误传播，并在连接回调时重新计算剩余错误集。
template <class... AllowedErrors>
struct errorator {

  // 逐项验证声明的错误都提供统一的转换接口。
  static_assert((... && is_error_v<AllowedErrors>),
                "errorator expects presence of ::is_error in all error types");

  // 单个类型须恰好出现一次，缺失和重复都不满足约束。
  template <class ErrorT>
  struct contains_once {
    static constexpr bool value =
      (0 + ... + std::is_same_v<ErrorT, AllowedErrors>) == 1;
  };
  // 对另一错误集逐项检查包含关系，用于校验结果转换方向。
  template <class... Errors>
  struct contains_once<errorator<Errors...>> {
    static constexpr bool value = (... && contains_once<Errors>::value);
  };
  // 统一提供单项检查和子集检查的编译期结果。
  template <class T>
  static constexpr bool contains_once_v = contains_once<T>::value;

  // 拒绝重复错误，避免同一失败被多个相同分支消费。
  static_assert((... && contains_once_v<AllowedErrors>),
                "no error type in errorator can be duplicated");

  // 区分直接构造成功值和接管现有异步状态的入口。
  struct ready_future_marker{};
  // 选择由异常指针或失败状态构造的重载。
  struct exception_future_marker{};

private:
  // see the comment for `using future = _future` below.
  // 用外层错误集限定内部模板，具体实现只匹配成功值标记。
  template <class>
  class [[nodiscard]] _future {};
  // 私有继承底层结果，选择性开放能保留错误约束的操作。
  template <class ValueT>
  class [[nodiscard]] _future<::crimson::errorated_future_marker<ValueT>>
    : private seastar::future<ValueT> {
    // 底层只存成功值或异常，允许的错误集合由外层类型携带。
    using base_t = seastar::future<ValueT>;
    // we need the friendship for the sake of `get_exception() &&` when
    // `safe_then()` is going to return an errorated future as a result of
    // chaining. In contrast to `seastar::future`, errorator<T...>::future`
    // has this member private.
    template <class ErrorVisitor, class Futurator>
    friend class maybe_handle_error_t;

    // any `seastar::futurize` specialization must be able to access the base.
    // see : `satisfy_with_result_of()` far below.
    template <typename>
    friend struct seastar::futurize;

    template <typename T1, typename T2, typename... More>
    friend auto seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, More&&... more);

    // 普通值和原生异步结果没有额外声明的业务错误。
    template <class, class = std::void_t<>>
    struct get_errorator {
      // generic template for non-errorated things (plain types and
      // vanilla seastar::future as well).
      using type = errorator<>;
    };
    // 回调返回带错误约束的结果时提取其声明集合。
    template <class FutureT>
    struct get_errorator<FutureT,
                         std::void_t<typename FutureT::errorator_type>> {
      using type = typename FutureT::errorator_type;
    };
    // 统一表示回调结果新增的错误集。
    template <class T>
    using get_errorator_t = typename get_errorator<T>::type;

    // 以成功分支的错误集为起点，逐一合并错误处理器可能返回的失败。
    template <class ValueFuncErroratorT, class... ErrorVisitorRetsT>
    struct make_errorator {
      // NOP. The generic template.
    };
    // 每步只分析一个处理器的返回形式，再把累积结果交给下一步。
    template <class... ValueFuncAllowedErrors,
              class    ErrorVisitorRetsHeadT,
              class... ErrorVisitorRetsTailT>
    struct make_errorator<errorator<ValueFuncAllowedErrors...>,
                          ErrorVisitorRetsHeadT,
                          ErrorVisitorRetsTailT...> {
    private:
      // 保留本步之前已经归入的错误类型。
      using step_errorator = errorator<ValueFuncAllowedErrors...>;
      // add ErrorVisitorRetsHeadT only if 1) it's an error type and
      // 2) isn't already included in the errorator's error set.
      // It's enough to negate contains_once_v as any errorator<...>
      // type is already guaranteed to be free of duplications.
      // 直接返回错误包装时，仅在尚未出现过该类型时追加。
      using _next_errorator = std::conditional_t<
        is_error_v<ErrorVisitorRetsHeadT> &&
          !step_errorator::template contains_once_v<ErrorVisitorRetsHeadT>,
        typename step_errorator::template extend<ErrorVisitorRetsHeadT>,
        step_errorator>;
      // 处理器也可能返回异步结果，需要合并其中声明的整个错误集。
      using maybe_head_ertr = get_errorator_t<ErrorVisitorRetsHeadT>;
      using next_errorator =
	typename _next_errorator::template extend_ertr<maybe_head_ertr>;

    public:
      // 带着去重后的集合继续处理剩余分支。
      using type = typename make_errorator<next_errorator,
                                           ErrorVisitorRetsTailT...>::type;
    };
    // finish the recursion
    // 处理器返回类型耗尽时交付最终集合。
    template <class... ValueFuncAllowedErrors>
    struct make_errorator<errorator<ValueFuncAllowedErrors...>> {
      using type = ::crimson::errorator<ValueFuncAllowedErrors...>;
    };
    // 让成功和失败两条路径复用同一套结果推导。
    template <class... Args>
    using make_errorator_t = typename make_errorator<Args...>::type;

    // 内部复用底层构造能力，对外用下方接口限制转换。
    using base_t::base_t;

    // 仅在上游失败时进入独立分派路径，成功路径无需检查异常类型。
    template <class Futurator, class Future, class ErrorVisitor>
    [[gnu::noinline]]
    static auto _safe_then_handle_errors(Future&& future,
                                         ErrorVisitor&& errfunc) {
      // 取走上游异常并以原失败初始化分派器。
      maybe_handle_error_t<ErrorVisitor, Futurator> maybe_handle_error(
        std::forward<ErrorVisitor>(errfunc),
        std::move(future).get_exception()
      );
      // 遍历已声明的错误类型，只有精确匹配的分支才会调用访问器。
      (maybe_handle_error.template handle<AllowedErrors>() , ...);
      // 交回恢复值、转发的错误或未匹配的原异常。
      return std::move(maybe_handle_error).get_result();
    }

  protected:
    friend class ::transaction_manager_test_t;
  public:
    // 允许聚合器和协程显式消费原异常。
    using base_t::get_exception;
    // 向调用方暴露本结果承诺传播的业务错误集合。
    using errorator_type = ::crimson::errorator<AllowedErrors...>;
    // 完成通知仍使用原生承诺，成功值类型不变。
    using promise_type = seastar::promise<ValueT>;

    // 就绪检查包含成功与失败，是否失败需另行查询。
    using base_t::available;
    using base_t::failed;
    // need this because of the legacy in PG::do_osd_ops().
    // 为仍按异常类型处理的调用点保留原生入口。
    using base_t::handle_exception_type;

    // 接管已有原生结果，此转换本身不检查运行时异常类型。
    [[gnu::always_inline]]
    _future(base_t&& base)
      : base_t(std::move(base)) {
    }

    // 显式移走底层结果后，调用方不再受此包装的错误集约束。
    base_t to_base() && {
      return std::move(*this);
    }

    // 用成功标记直接构造可立即消费的值。
    template <class... A>
    [[gnu::always_inline]]
    _future(ready_future_marker, A&&... a)
      : base_t(::seastar::make_ready_future<ValueT>(std::forward<A>(a)...)) {
    }
    // 复用上游失败状态，无须先提取再封装异常。
    [[gnu::always_inline]]
    _future(exception_future_marker, ::seastar::future_state_base&& state) noexcept
      : base_t(::seastar::futurize<base_t>::make_exception_future(std::move(state))) {
    }
    // 已有异常指针时可直接构造同成功值类型的失败结果。
    [[gnu::always_inline]]
    _future(exception_future_marker, std::exception_ptr&& ep) noexcept
      : base_t(::seastar::futurize<base_t>::make_exception_future(std::move(ep))) {
    }

    // 允许把同一成功值转到能容纳全部原错误的另一种结果。
    template <template <class...> class ErroratedFuture,
              class = std::void_t<
                typename ErroratedFuture<
                  ::crimson::errorated_future_marker<ValueT>>::errorator_type>>
    operator ErroratedFuture<errorated_future_marker<ValueT>> () && {
      using dest_errorator_t = \
        typename ErroratedFuture<
          ::crimson::errorated_future_marker<ValueT>>::errorator_type;
      // 目标集合若漏掉任一源错误，编译期拒绝这次转换。
      static_assert(dest_errorator_t::template contains_once_v<errorator_type>,
                    "conversion is possible to more-or-eq errorated future!");
      // 错误集只影响静态类型，转换时移动原有完成状态。
      return static_cast<base_t&&>(*this);
    }

    // initialize future as failed without throwing. `make_exception_future()`
    // internally uses `std::make_exception_ptr()`. cppreference.com shouldn't
    // be misinterpreted when it says:
    //
    //   "This is done as if executing the following code:
    //     try {
    //         throw e;
    //     } catch(...) {
    //         return std::current_exception();
    //     }",
    //
    // the "as if" is absolutely crucial because modern GCCs employ optimized
    // path for it. See:
    //   * https://gcc.gnu.org/git/?p=gcc.git;a=commit;h=cce8e59224e18858749a2324bce583bcfd160d6c,
    //   * https://gcc.gnu.org/ml/gcc-patches/2016-08/msg00373.html.
    //
    // This behavior, combined with `__cxa_exception_type()` for inspecting
    // exception's type, allows for throw/catch-free handling of stateless
    // exceptions (which is fine for error codes). Stateful jumbos would be
    // actually a bit harder as `_M_get()` is private, and thus rethrowing is
    // necessary to get to the state inside. However, it's not unthinkable to
    // see another extension bringing operator*() to the exception pointer...
    //
    // TODO: we don't really need to `make_exception_ptr` each time. It still
    // allocates memory underneath while can be replaced with single instance
    // per type created on start-up.
    // 把声明过的业务错误直接作为失败返回，调用点无需抛出异常。
    template <class ErrorT,
              class DecayedT = std::decay_t<ErrorT>,
              bool IsError = is_error_v<DecayedT>,
              class = std::enable_if_t<IsError>>
    _future(ErrorT&& e)
      : base_t(
          seastar::make_exception_future<ValueT>(
            errorator_type::make_exception_ptr(e))) {
      // 即使符合错误包装接口，也必须属于当前声明集合。
      static_assert(errorator_type::contains_once_v<DecayedT>,
                    "ErrorT is not enlisted in errorator");
    }

    // 把挂起协程登记到底层结果，完成时由调度器恢复。
    void set_coroutine(seastar::task& coroutine) noexcept {
      base_t::set_coroutine(coroutine);
    }

    // 连接成功和失败回调，返回类型覆盖两边仍可能传播的错误。
    template <class ValueFuncT, class ErrorVisitorT>
    auto safe_then(ValueFuncT&& valfunc, ErrorVisitorT&& errfunc) {
      // 要求访问器对每一种声明错误都可调用，即使本次最终成功。
      static_assert((... && std::is_invocable_v<ErrorVisitorT,
                                                AllowedErrors>),
                    "provided Error Visitor is not exhaustive");
      // 无值成功调用无参函数，有值成功则交付该值。
      static_assert(std::is_void_v<ValueT> ? std::is_invocable_v<ValueFuncT>
		                           : std::is_invocable_v<ValueFuncT, ValueT>,
                    "Value Func is not invocable with future's value");
      // 只实例化与成功值形态相符的调用结果。
      using value_func_result_t =
        typename std::conditional_t<std::is_void_v<ValueT>,
				    std::invoke_result<ValueFuncT>,
				    std::invoke_result<ValueFuncT, ValueT>>::type;
      // recognize whether there can be any error coming from the Value
      // Function.
      // 先提取成功回调自己可能带来的业务失败。
      using value_func_errorator_t = get_errorator_t<value_func_result_t>;
      // mutate the Value Function's errorator to harvest errors coming
      // from the Error Visitor. Yes, it's perfectly fine to fail error
      // handling at one step and delegate even broader set of issues
      // to next continuation.
      // 合并各个错误处理分支返回的包装或异步错误集。
      using return_errorator_t = make_errorator_t<
        value_func_errorator_t,
        std::decay_t<std::invoke_result_t<ErrorVisitorT, AllowedErrors>>...>;
      // OK, now we know about all errors next continuation must take
      // care about. If Visitor handled everything and the Value Func
      // doesn't return any, we'll finish with errorator<>::future
      // which is just vanilla seastar::future – that's it, next cont
      // finally could use `.then()`!
      // 按合并后的错误集选择适配器，集合为空时恢复原生结果。
      using futurator_t = \
        typename return_errorator_t::template futurize<value_func_result_t>;
      // `seastar::futurize`, used internally by `then_wrapped()`, would
      // wrap any non-`seastar::future` type coming from Value Func into
      // `seastar::future`. As we really don't want to end with things
      // like `seastar::future<errorator::future<...>>`, we need either:
      //   * convert the errorated future into plain in the lambda below
      //     and back here or
      //   * specialize the `seastar::futurize<T>` to get proper kind of
      //     future directly from `::then_wrapped()`.
      // As C++17 doesn't guarantee copy elision when non-same types are
      // involved while examination of assemblies from GCC 8.1 confirmed
      // extra copying, switch to the second approach has been made.
      // 将两个回调都留到上游就绪，再按实际状态选择其一。
      return this->then_wrapped(
        [ valfunc = std::forward<ValueFuncT>(valfunc),
          errfunc = std::forward<ErrorVisitorT>(errfunc)
        ] (auto&& future) mutable noexcept {
          // 失败只交给错误分派器，跳过依赖成功值的动作。
          if (__builtin_expect(future.failed(), false)) {
            return _safe_then_handle_errors<futurator_t>(
              std::move(future), std::forward<ErrorVisitorT>(errfunc));
          } else {
            // NOTE: using `seastar::future::get()` here is a bit bloaty
            // as the method rechecks availability of future's value and,
            // if it's unavailable, does the `::do_wait()` path (yes, it
            // targets `seastar::thread`). Actually this is dead code as
            // `then_wrapped()` executes the lambda only when the future
            // is available (which means: failed or ready). However, GCC
            // hasn't optimized it out:
            //
            //          if (__builtin_expect(future.failed(), false)) {
            //    ea25:       48 83 bd c8 fe ff ff    cmpq   $0x2,-0x138(%rbp)
            //    ea2c:       02
            //    ea2d:       0f 87 f0 05 00 00       ja     f023 <ceph::osd::
            // ...
            //    /// If get() is called in a \ref seastar::thread context,
            //    /// then it need not be available; instead, the thread will
            //    /// be paused until the future becomes available.
            //    [[gnu::always_inline]]
            //    std::tuple<T...> get() {
            //        if (!_state.available()) {
            //    ea3a:       0f 85 1b 05 00 00       jne    ef5b <ceph::osd::
            //    }
            // ...
            //
            // I don't perceive this as huge issue. Though, it cannot be
            // claimed errorator has 0 overhead on hot path. The perfect
            // solution here would be mark the `::get_available_state()`
            // as `protected` and use dedicated `get_value()` exactly as
            // `::then()` already does.
            // 此时结果已就绪且成功，移走值并把回调返回值归一为目标类型。
            return futurator_t::invoke(std::forward<ValueFuncT>(valfunc),
                                       std::move(future).get());
          }
        });
    }

    /**
     * unsafe_thread_get
     *
     * Only valid within a seastar_thread.  Ignores errorator protections
     * and throws any contained exceptions.
     *
     * Should really only be used within test code
     * (see test/crimson/gtest_seastar.h).
     */
    // 协程等待器在就绪后走此入口取值，失败会直接抛出。
    auto &&unsafe_get() {
      return seastar::future<ValueT>::get();
    }
    void unsafe_wait() {
      seastar::future<ValueT>::wait();
    }

    // 无论上游成败都执行收尾，最后仍交付原结果。
    template <class FuncT>
    _future finally(FuncT &&func) {
      return this->then_wrapped(
        [func = std::forward<FuncT>(func)](auto &&result) mutable noexcept {
        // 异步收尾要等其完成，期间由内层回调保留原结果。
        if constexpr (seastar::InvokeReturnsAnyFuture<FuncT>) {
          return ::seastar::futurize_invoke(std::forward<FuncT>(func)).then_wrapped(
            [result = std::move(result)](auto&& f_res) mutable {
            // TODO: f_res.failed()
            // 丢弃收尾结果，收尾失败也不会覆盖上游结果。
            (void)f_res.discard_result();
            return std::move(result);
          });
        } else {
          try {
            // 同步收尾直接执行，捕获到的异常在此分支不会重新抛出。
            func();
          } catch (...) {
            // TODO: rethrow
          }
          return std::move(result);
        }
      });
    }

    // 丢弃成功值但继续传播错误，适合只关心完成的调用者。
    _future<::crimson::errorated_future_marker<void>>
    discard_result() noexcept {
      return safe_then([](auto&&) {});
    }

    // taking ErrorFuncOne and ErrorFuncTwo separately from ErrorFuncTail
    // to avoid SFINAE
    // 把多个错误处理器按参数顺序组合，再复用单访问器版本。
    template <class ValueFunc,
              class ErrorFuncHead,
              class... ErrorFuncTail>
    auto safe_then(ValueFunc&& value_func,
                   ErrorFuncHead&& error_func_head,
                   ErrorFuncTail&&... error_func_tail) {
      // 本重载要求至少两个错误处理器。
      static_assert(sizeof...(ErrorFuncTail) > 0);
      return safe_then(
        std::forward<ValueFunc>(value_func),
        composer(std::forward<ErrorFuncHead>(error_func_head),
                 std::forward<ErrorFuncTail>(error_func_tail)...));
    }

    // 只提供成功回调时，所有声明错误都交由下游继续处理。
    template <class ValueFunc>
    auto safe_then(ValueFunc&& value_func) {
      return safe_then(std::forward<ValueFunc>(value_func),
                       errorator_type::pass_further{});
    }

    // 仅在成功时把元组拆成独立实参，错误处理方式保持不变。
    template <class ValueFunc,
              class... ErrorFuncs>
    auto safe_then_unpack(ValueFunc&& value_func,
                          ErrorFuncs&&... error_funcs) {
      return safe_then(
        [value_func=std::move(value_func)] (ValueT&& tuple) mutable {
          // 展开前检查捕获的回调仍可移动，再一次性交出元组成员。
          assert_moveable(value_func);
          return std::apply(std::move(value_func), std::move(tuple));
        },
        std::forward<ErrorFuncs>(error_funcs)...
      );
    }

    // 禁用普通成功续接入口，要求调用者保留错误集推导。
    template <class Func>
    void then(Func&&) = delete;

    // 只转换失败路径，成功时沿用原值及其类型。
    template <class ErrorVisitorT>
    auto handle_error(ErrorVisitorT&& errfunc) {
      // 所有声明错误都须有对应处理器。
      static_assert((... && std::is_invocable_v<ErrorVisitorT,
                                                AllowedErrors>),
                    "provided Error Visitor is not exhaustive");
      // 成功路径不增加错误，从空集开始汇总失败处理器的返回类型。
      using return_errorator_t = make_errorator_t<
        errorator<>,
        std::decay_t<std::invoke_result_t<ErrorVisitorT, AllowedErrors>>...>;
      using futurator_t = \
        typename return_errorator_t::template futurize<::seastar::future<ValueT>>;
      // 回调取得已完成状态，成功与失败最终都转为推导出的同一类型。
      return this->then_wrapped(
        [ errfunc = std::forward<ErrorVisitorT>(errfunc)
        ] (auto&& future) mutable noexcept {
          // 只有原结果失败才消费异常并尝试恢复。
          if (__builtin_expect(future.failed(), false)) {
            return _safe_then_handle_errors<futurator_t>(
              std::move(future), std::forward<ErrorVisitorT>(errfunc));
          } else {
            // 成功时直接移动已有状态，避免重新构造值。
            return typename futurator_t::type{ std::move(future) };
          }
        });
    }

    // 按给定次序组合多个失败分支，由首个匹配者处理。
    template <class ErrorFuncHead,
              class... ErrorFuncTail>
    auto handle_error(ErrorFuncHead&& error_func_head,
                      ErrorFuncTail&&... error_func_tail) {
      static_assert(sizeof...(ErrorFuncTail) > 0);
      return this->handle_error(
        composer(std::forward<ErrorFuncHead>(error_func_head),
                 std::forward<ErrorFuncTail>(error_func_tail)...));
    }

  private:
    // for ::crimson::do_for_each
    // 内部循环在已约束返回类型时可直接使用底层的成功回调。
    template <class Func>
    auto _then(Func&& func) {
      return base_t::then(std::forward<Func>(func));
    }
    // 串行遍历发现失败后，把完成状态移交给整轮承诺。
    template <class T>
    auto _forward_to(T&& pr) {
      return base_t::forward_to(std::forward<T>(pr));
    }
    template<typename Iterator, typename AsyncAction>
    friend inline auto ::crimson::do_for_each(Iterator begin,
                                              Iterator end,
                                              AsyncAction action);

    template <typename Iterator, typename AsyncAction, typename FutureT>
    friend class ::crimson::do_for_each_state;

    template<typename AsyncAction>
    friend inline auto ::crimson::repeat(AsyncAction action);

    template <typename Result>
    friend class ::seastar::future;

    // let seastar::do_with_impl to up-cast us to seastar::future.
    template<typename T, typename F>
    friend inline auto ::seastar::internal::do_with_impl(T&& rvalue, F&& f);
    template<typename T1, typename T2, typename T3_or_F, typename... More>
    friend inline auto ::seastar::internal::do_with_impl(T1&& rv1, T2&& rv2, T3_or_F&& rv3, More&&... more);
    // 允许中断包装和并行收集器直接接续底层状态。
    template<typename, typename>
    friend class ::crimson::interruptible::interruptible_future_detail;
    friend class ::crimson::parallel_for_each_state<AllowedErrors...>;
    template <typename IC, typename FT>
    friend class ::crimson::interruptible::parallel_for_each_state;
  };

  // 作为启用受限处理器重载时的占位类型。
  class Enabler {};

  // 去掉引用和限定符后检查错误是否属于当前集合。
  template <typename T>
  using EnableIf = typename std::enable_if<contains_once_v<std::decay_t<T>>, Enabler>::type;

  // 让同一个处理函数接收集合内不同包装解出的底层错误。
  template <typename ErrorFunc>
  struct all_same_way_t {
    // 保留用户回调，等待具体错误类型确定后再做参数适配。
    ErrorFunc func;
    // 构造访问器时按传入形式保存处理函数。
    all_same_way_t(ErrorFunc &&error_func)
      : func(std::forward<ErrorFunc>(error_func)) {}

    // 只有本集合中的错误才参与该重载的匹配。
    template <typename ErrorT, EnableIf<ErrorT>...>
    decltype(auto) operator()(ErrorT&& e) {
      using decayed_t = std::decay_t<decltype(e)>;
      // 用具体错误自己的适配器决定传入错误值、包装还是空参数。
      return decayed_t::error_t::handle(std::forward<ErrorFunc>(func))
                                       (std::forward<ErrorT>(e));
    }
  };

public:
  // HACK: `errorated_future_marker` and `_future` is just a hack to
  // specialize `seastar::futurize` for category of class templates:
  // `future<...>` from distinct errorators. Such tricks are usually
  // performed basing on SFINAE and `std::void_t` to check existence
  // of a trait/member (`future<...>::errorator_type` in our case).
  // Unfortunately, this technique can't be applied as the `futurize`
  // lacks the optional parameter. The problem looks awfully similar
  // to following SO item:  https://stackoverflow.com/a/38860413.
  // 对外只指定成功值类型，允许的错误由所属集合决定。
  template <class ValueT=void>
  using future = _future<::crimson::errorated_future_marker<ValueT>>;

  // the visitor that forwards handling of all errors to next continuation
  // 把本集合内的失败交给下一个回调，不转换错误内容。
  struct pass_further {
    // 转发时保留引用类别，固定错误单例不需要复制。
    template <class ErrorT, EnableIf<ErrorT>...>
    decltype(auto) operator()(ErrorT&& e) {
      static_assert(contains_once_v<std::decay_t<ErrorT>>,
                    "passing further disallowed ErrorT");
      return std::forward<ErrorT>(e);
    }
  };

  // 给原生结果附上本集合的静态约束，底层状态直接移入。
  template <typename T>
  static future<T> make_errorator_future(seastar::future<T>&& fut) {
    return std::move(fut);
  }

  // 为本集合中预期不会发生的失败生成统一中止动作。
  template <typename... Args>
  static auto assert_all(fmt::format_string<Args...> fmt_str, Args&&... args) {
    // Extract string_view before the lambda: the consteval format-string check
    // already ran at the call site; re-passing fmt_str into fmt::format()
    // inside a lambda would re-trigger the consteval constructor at runtime.
    fmt::string_view sv = fmt_str;
    // 把格式参数留到真正触发失败时再使用。
    return assert_all_func(
      [sv, ...captured = std::forward<Args>(args)](const auto&) mutable {
        ceph_abort_msg(fmt::vformat(sv, fmt::make_format_args(captured...)));
      });
  }

  // 用类型受限的访问器包装中止前要执行的自定义动作。
  template <typename Func>
  class assert_all_func_t {
  public:
    // 保存自定义动作以便错误到达后调用。
    assert_all_func_t(Func &&f)
      : f(std::forward<Func>(f)) {}

    // 仅匹配集合内的包装，终止标记不会作为成功值传递。
    template <class ErrorT, EnableIf<ErrorT>...>
    no_touch_error_marker operator()(ErrorT&& e) {
      static_assert(contains_once_v<std::decay_t<ErrorT>>,
                    "discarding disallowed ErrorT");
      try {
        // 重新抛出载体，只有能按底层错误类型捕获时才调用自定义动作。
        std::rethrow_exception(e.exception_ptr());
      } catch(const typename std::decay_t<ErrorT>::error_type_t& err) {
        f(err);
      }
      // 即使自定义动作正常返回也必须中止。
      ceph_abort();
      return no_touch_error_marker{};
    }

  private:
    // 回调随访问器保存，调用时借用捕获到的错误对象。
    Func f;
  };

  // 把自定义终止动作绑定到当前错误集。
  template <typename Func>
  static auto assert_all_func(Func &&f) {
    return assert_all_func_t<Func>{std::forward<Func>(f)};
  }

  // 对本集合所有错误使用同一个可恢复处理函数。
  template <class ErrorFunc>
  static decltype(auto) all_same_way(ErrorFunc&& error_func) {
    return all_same_way_t<ErrorFunc>{std::forward<ErrorFunc>(error_func)};
  };

  // get a new errorator by extending current one with new errors
  // 直接追加新类型，不在这里去重，重复项会触发集合自身的检查。
  template <class... NewAllowedErrorsT>
  using extend = errorator<AllowedErrors..., NewAllowedErrorsT...>;

  // get a new errorator by summing and deduplicating error set of
  // the errorator `unify<>` is applied on with another errorator
  // provided as template parameter.
  // 通过特化合并另一错误集，只保留每个类型的一份。
  template <class OtherErroratorT>
  struct unify {
    // 1st: generic NOP template
  };
  // 从另一集合取出首项，逐步缩短待合并的类型列表。
  template <class    OtherAllowedErrorsHead,
            class... OtherAllowedErrorsTail>
  struct unify<errorator<OtherAllowedErrorsHead,
                         OtherAllowedErrorsTail...>> {
  private:
    // 2nd: specialization for errorators with non-empty error set.
    //
    // split error set of other errorator, passed as template param,
    // into head and tail. Mix error set of this errorator with head
    // of the other one only if it isn't already present in the set.
    // 当前集合缺少首项时才追加，已有类型沿用原顺序。
    using step_errorator = std::conditional_t<
      contains_once_v<OtherAllowedErrorsHead> == false,
      errorator<AllowedErrors..., OtherAllowedErrorsHead>,
      errorator<AllowedErrors...>>;
    // 余下类型构成下一步待处理的集合。
    using rest_errorator = errorator<OtherAllowedErrorsTail...>;

  public:
    // 用扩充后的集合继续合并余项。
    using type = typename step_errorator::template unify<rest_errorator>::type;
  };
  // 输入集合为空时结束递归，结果就是当前累积集合。
  template <class... EmptyPack>
  struct unify<errorator<EmptyPack...>> {
    // 3rd: recursion finisher
    static_assert(sizeof...(EmptyPack) == 0);
    using type = errorator<AllowedErrors...>;
  };

  // get a new errorator by extending current one with another errorator
  // 提供按集合扩展并去重的类型入口。
  template <class E>
  using extend_ertr = typename unify<E>::type;

  // 把成功值直接装入已就绪结果，保留当前错误集。
  template <typename T=void, typename... A>
  static future<T> make_ready_future(A&&... value) {
    return future<T>(ready_future_marker(), std::forward<A>(value)...);
  }

  // 已有异常指针时移动它，避免重新构造错误对象。
  template <typename T=void>
  static
  future<T> make_exception_future2(std::exception_ptr&& ex) noexcept {
    return future<T>(exception_future_marker(), std::move(ex));
  }
  // 从底层失败状态转交异常，供异步适配器使用。
  template <typename T=void>
  static
  future<T> make_exception_future2(seastar::future_state_base&& state) noexcept {
    return future<T>(exception_future_marker(), std::move(state));
  }
  // 只有异常对象时先生成指针，再复用指针重载。
  template <typename T=void, typename Exception>
  static
  future<T> make_exception_future2(Exception&& ex) noexcept {
    return make_exception_future2<T>(std::make_exception_ptr(std::forward<Exception>(ex)));
  }

  // 无需再等待任何动作时返回空成功结果。
  static auto now() {
    return make_ready_future<>();
  }

  // 对容器中所有元素发起动作，聚合结果沿用当前声明错误集。
  template <typename Container, typename Func>
  static inline auto parallel_for_each(Container&& container, Func&& func) noexcept {
    return crimson::parallel_for_each<decltype(std::begin(container)), Func, AllowedErrors...>(
        std::begin(container),
        std::end(container),
        std::forward<Func>(func));
  }

  // 只遍历指定半开区间，完成信号覆盖所有已发起动作。
  template <typename Iterator, typename Func>
  static inline errorator<AllowedErrors...>::future<>
  parallel_for_each(Iterator first, Iterator last, Func&& func) noexcept {
    return crimson::parallel_for_each<Iterator, Func, AllowedErrors...>(
      first,
      last,
      std::forward<Func>(func));
  }
private:
  // 把普通值或原生异步结果适配为携带当前错误集的结果。
  template <class T>
  class futurize {
    // 先借助原生规则推导实际存储的成功值类型。
    using vanilla_futurize = seastar::futurize<T>;

    // explicit specializations for nested type is not allowed unless both
    // the member template and the enclosing template are specialized. see
    // section temp.expl.spec, N4659
    // 普通存储类型直接成为带错误集结果的成功值。
    template <class Stored, int Dummy = 0>
    struct stored_to_future {
      using type = future<Stored>;
    };
    // 底层空值占位需要还原为无返回值的异步结果。
    template <int Dummy>
    struct stored_to_future <seastar::internal::monostate, Dummy> {
      using type = future<>;
    };

  public:
    // 按实际存储类型选择输出，避免再包装一层异步对象。
    using type =
      typename stored_to_future<typename vanilla_futurize::value_type>::type;

    // 带实参调用回调，越过原生适配层的同步异常也转为失败。
    template <class Func, class... Args>
    static type invoke(Func&& func, Args&&... args) {
      try {
        return vanilla_futurize::invoke(std::forward<Func>(func),
                                        std::forward<Args>(args)...);
      } catch (...) {
        return make_exception_future(std::current_exception());
      }
    }

    // 上游只有空值占位时不把它传给业务回调。
    template <class Func>
    static type invoke(Func&& func, seastar::internal::monostate) {
      try {
        return vanilla_futurize::invoke(std::forward<Func>(func));
      } catch (...) {
        return make_exception_future(std::current_exception());
      }
    }

    // 沿用原生失败构造，再转换为当前集合的返回类型。
    template <typename Arg>
    static type make_exception_future(Arg&& arg) {
      return vanilla_futurize::make_exception_future(std::forward<Arg>(arg));
    }
  };
  // 回调本身返回带错误集的结果时，保留成功值并换用合并后的集合。
  template <template <class...> class ErroratedFutureT,
            class ValueT>
  class futurize<ErroratedFutureT<::crimson::errorated_future_marker<ValueT>>> {
  public:
    // 输出只保留一层异步状态，避免把异步结果当作成功值。
    using type = ::crimson::errorator<AllowedErrors...>::future<ValueT>;

    // 用原生调用适配器执行动作，再按目标错误集交付结果。
    template <class Func, class... Args>
    static type invoke(Func&& func, Args&&... args) {
      try {
        return ::seastar::futurize_invoke(std::forward<Func>(func),
                                          std::forward<Args>(args)...);
      } catch (...) {
        return make_exception_future(std::current_exception());
      }
    }

    // 空输入调用无参动作，调用异常仍进入同一失败路径。
    template <class Func>
    static type invoke(Func&& func, seastar::internal::monostate) {
      try {
        return ::seastar::futurize_invoke(std::forward<Func>(func));
      } catch (...) {
        return make_exception_future(std::current_exception());
      }
    }

    // 用目标错误集创建失败，确保两条返回路径的类型一致。
    template <typename Arg>
    static type make_exception_future(Arg&& arg) {
      return ::crimson::errorator<AllowedErrors...>::make_exception_future2<ValueT>(std::forward<Arg>(arg));
    }
  };

  // 保留外层中断条件，只对内部异步结果重新推导错误集。
  template <typename InterruptCond, typename FutureType>
  class futurize<
	  ::crimson::interruptible::interruptible_future_detail<
	    InterruptCond, FutureType>> {
  public:
    // 在适配后的内部结果上重新套用原中断条件。
    using type = ::crimson::interruptible::interruptible_future_detail<
	    InterruptCond, typename futurize<FutureType>::type>;

    // 有参数时调用可中断动作，直接抛出的异常也使用中断包装。
    template <typename Func, typename... Args>
    static type invoke(Func&& func, Args&&... args) {
      try {
	return ::seastar::futurize_invoke(std::forward<Func>(func),
					  std::forward<Args>(args)...);
      } catch(...) {
	return seastar::futurize<
	  ::crimson::interruptible::interruptible_future_detail<
	    InterruptCond, FutureType>>::make_exception_future(
		std::current_exception());
      }
    }
    // 无返回值的上游只触发动作，不向它传入占位对象。
    template <typename Func>
    static type invoke(Func&& func, seastar::internal::monostate) {
      try {
	return ::seastar::futurize_invoke(std::forward<Func>(func));
      } catch(...) {
	return seastar::futurize<
	  ::crimson::interruptible::interruptible_future_detail<
	    InterruptCond, FutureType>>::make_exception_future(
		std::current_exception());
      }
    }
    // 失败也须由可中断结果的适配器构造，保留外层检查能力。
    template <typename Arg>
    static type make_exception_future(Arg&& arg) {
      return ::seastar::futurize<
	::crimson::interruptible::interruptible_future_detail<
	  InterruptCond, FutureType>>::make_exception_future(
	      std::forward<Arg>(arg));
    }
  };

  // 借助统一错误接口取得具体包装选择的异常载体。
  template <class ErrorT>
  static std::exception_ptr make_exception_ptr(ErrorT&& e) {
    // calling via interface class due to encapsulation and friend relations.
    return e.error_t<std::decay_t<ErrorT>>::to_exception_ptr();
  }

  // needed because of:
  //  * return_errorator_t::template futurize<...> in `safe_then()`,
  //  * conversion to `std::exception_ptr` in `future::future(ErrorT&&)`.
  // the friendship with all errorators is an idea from Kefu to fix build
  // issues on GCC 9. This version likely fixes some access violation bug
  // we were exploiting before.
  template <class...>
  friend class errorator;
  template<typename, typename>
  friend class ::crimson::interruptible::interruptible_future_detail;
}; // class errorator, generic template

// no errors? errorator<>::future is plain seastar::future then!
// 没有剩余声明错误时退回原生结果，仍可能携带普通异常。
template <>
class errorator<> {
public:
  // 用原生规则展开返回类型，避免额外的空错误包装。
  template <class ValueT=void>
  using future = ::seastar::futurize_t<ValueT>;

  // 后续回调由原生适配器负责调用和异常转换。
  template <class T>
  using futurize = ::seastar::futurize<T>;

  // get a new errorator by extending current one with errors
  // 从空集开始追加时直接使用新声明的类型。
  template <class... NewAllowedErrors>
  using extend = errorator<NewAllowedErrors...>;

  // get a new errorator by extending current one with another errorator
  // 空集与另一集合合并无需遍历，直接沿用对方。
  template <class E>
  using extend_ertr = E;

  // errorator with empty error set never contains any error
  // 空集没有可供按类型转发的业务错误。
  template <class T>
  static constexpr bool contains_once_v = false;
}; // class errorator, <> specialization


// 把多个操作的错误集合并成调用方需要承接的总集合。
template <class    ErroratorOne,
          class    ErroratorTwo,
          class... FurtherErrators>
struct compound_errorator {
private:
  // generic template. Empty `FurtherErrators` are handled by
  // the specialization below.
  static_assert(sizeof...(FurtherErrators) > 0);
  // 先归并前两组，得到无重复的中间集合。
  using step =
    typename compound_errorator<ErroratorOne, ErroratorTwo>::type;

public:
  // 用中间集合依次吸收其余各组。
  using type =
    typename compound_errorator<step, FurtherErrators...>::type;
};
// 只剩两组时直接调用集合合并，终止外层递归。
template <class ErroratorOne,
          class ErroratorTwo>
struct compound_errorator<ErroratorOne, ErroratorTwo>  {
  // specialization for empty `FurtherErrators` arg pack
  using type =
    typename ErroratorOne::template unify<ErroratorTwo>::type;
};
// 对外暴露合并后的错误集类型。
template <class... Args>
using compound_errorator_t = typename compound_errorator<Args...>::type;

// this is conjunction of two nasty features: C++14's variable template
// and inline global variable of C++17. The latter is crucial to ensure
// the variable will get the same address across all translation units.
// 为同一错误编号提供跨编译单元地址一致的通用类别错误码。
template <int ErrorV>
inline std::error_code ec = std::error_code(ErrorV, std::generic_category());

// 用共享错误码的引用作模板参数，让不同编号拥有不同包装类型。
template <int ErrorV>
using ct_error_code = unthrowable_wrapper<const std::error_code&, ec<ErrorV>>;

namespace ct_error {
  // 目标不存在时可单独匹配，调用方可据此决定是否创建。
  using enoent = ct_error_code<static_cast<int>(std::errc::no_such_file_or_directory)>;
  // 目标缺少所需数据，与目标本身不存在分开报告。
  using enodata = ct_error_code<static_cast<int>(std::errc::no_message_available)>;
  // 请求参数无效时使用，便于上层转换为参数错误。
  using invarg =  ct_error_code<static_cast<int>(std::errc::invalid_argument)>;
  // 底层读写失败可经此类型传递到请求处理层。
  using input_output_error = ct_error_code<static_cast<int>(std::errc::io_error)>;
  // 对象损坏借用非法字节序列错误码，与普通读写失败分开。
  using object_corrupted = ct_error_code<static_cast<int>(std::errc::illegal_byte_sequence)>;
  // 访问权限不足时保留拒绝原因。
  using permission_denied = ct_error_code<static_cast<int>(std::errc::permission_denied)>;
  // 实现不支持所请求的操作时使用。
  using operation_not_supported =
    ct_error_code<static_cast<int>(std::errc::operation_not_supported)>;
  // 需要连接的动作在未连接状态下失败。
  using not_connected = ct_error_code<static_cast<int>(std::errc::not_connected)>;
  // 等待超过期限时返回，重试由上层决定。
  using timed_out = ct_error_code<static_cast<int>(std::errc::timed_out)>;
  // 结果超出允许范围时单独报告。
  using erange =
    ct_error_code<static_cast<int>(std::errc::result_out_of_range)>;
  // 文件描述符不可用时保留对应错误。
  using ebadf =
    ct_error_code<static_cast<int>(std::errc::bad_file_descriptor)>;
  // 设备空间不足时请求层可直接回错，跳过写入错误日志条目的步骤。
  using enospc =
    ct_error_code<static_cast<int>(std::errc::no_space_on_device)>;
  // 数值超过目标表示范围时使用。
  using value_too_large = ct_error_code<static_cast<int>(std::errc::value_too_large)>;
  // 客户端请求执行遇到此错误会直接回复，是否重试由上层决定。
  using eagain =
    ct_error_code<static_cast<int>(std::errc::resource_unavailable_try_again)>;
  // 文件大小超过限制时与设备空间不足分开处理。
  using file_too_large =
    ct_error_code<static_cast<int>(std::errc::file_too_large)>;
  // 绑定的地址已被占用。
  using address_in_use = ct_error_code<static_cast<int>(std::errc::address_in_use)>;
  // 所选地址在当前环境中不可用。
  using address_not_available = ct_error_code<static_cast<int>(std::errc::address_not_available)>;
  // 操作被取消时可通过业务错误集返回。
  using ecanceled = ct_error_code<static_cast<int>(std::errc::operation_canceled)>;
  // 操作仍在进行，调用方不能据此认定已经完成。
  using einprogress = ct_error_code<static_cast<int>(std::errc::operation_in_progress)>;
  // 名称长度超过允许范围。
  using enametoolong = ct_error_code<static_cast<int>(std::errc::filename_too_long)>;
  // 要求目标不存在的操作遇到了已有目标。
  using eexist = ct_error_code<static_cast<int>(std::errc::file_exists)>;
  // 配额耗尽固定使用编号一百二十二。
  using edquot = ct_error_code<int(122)>;
  // 比较不匹配时用此编号通知请求层，首个差异位置另编码在子操作返回值中。
  constexpr int cmp_fail_error_value = 4095;
  // 请求层识别此错误后从子操作取实际负返回值写入应答。
  using cmp_fail = ct_error_code<int(cmp_fail_error_value)>;

  // 通用兜底访问器不预先绑定某一个错误集。
  struct pass_further_all {
    // 保持收到的错误包装和值类别，交给下游处理。
    template <class ErrorT>
    decltype(auto) operator()(ErrorT&& e) {
      return std::forward<ErrorT>(e);
    }
  };

  // 为任意未单独处理的错误生成统一中止回调。
  template <typename... Args>
  static auto assert_all(fmt::format_string<Args...> fmt_str, Args&&... args) {
    fmt::string_view sv = fmt_str;
    return [sv, ...captured = std::forward<Args>(args)](auto&&) mutable
        -> no_touch_error_marker {
      // 只有选中该分支时才展开捕获的参数并终止。
      ceph_abort_msg(fmt::vformat(sv, fmt::make_format_args(captured...)));
      return no_touch_error_marker{};
    };
  }

  // 请求执行器可用同一回调把不同包装还原成错误码，交给应答路径判断。
  template <class ErrorFunc>
  static decltype(auto) all_same_way(ErrorFunc&& error_func) {
    return [
      error_func = std::forward<ErrorFunc>(error_func)
    ] (auto&& e) mutable -> decltype(auto) {
      using decayed_t = std::decay_t<decltype(e)>;
      // 由实际命中的包装解出底层值，再调用保存的函数。
      return decayed_t::error_t::handle(std::forward<ErrorFunc>(error_func))
                                       (std::forward<decltype(e)>(e));
    };
  };
}

// 错误枚举值运行时才确定时，随异常保存枚举。
using stateful_errc = stateful_error_t<std::errc>;
// 保留每次失败携带的整数，具体含义由调用方约定。
using stateful_errint = stateful_error_t<int>;
// 需要同时传递运行时错误编号和类别时保存完整错误码。
using stateful_ec = stateful_error_t<std::error_code>;

// 默认把没有成功值标记的类型视为普通结果。
template <typename F>
struct is_errorated_future {
  static constexpr bool value = false;
};
// 匹配内部成功值标记即可识别不同错误集的异步结果。
template <template <class...> class ErroratedFutureT,
	  class ValueT>
struct is_errorated_future<
  ErroratedFutureT<::crimson::errorated_future_marker<ValueT>>
  > {
  static constexpr bool value = true;
};
// 供模板分支在编译期选择是否走错误集适配路径。
template <typename T>
constexpr bool is_errorated_future_v = is_errorated_future<T>::value;

} // namespace crimson


// open the `seastar` namespace to specialize `futurize`. This is not
// pretty for sure. I just hope it's not worse than e.g. specializing
// `hash` in the `std` namespace. The justification is copy avoidance
// in `future<...>::safe_then()`. See the comments there for details.
namespace seastar {

// Container is a placeholder for errorator::_future<> template
// 让原生续接机制识别带错误集的结果，避免重复包装。
template <template <class> class Container,
          class Value>
struct futurize<Container<::crimson::errorated_future_marker<Value>>> {
  // 从具体容器取回声明集合，供协程和循环推导。
  using errorator_type = typename Container<
    ::crimson::errorated_future_marker<Value>>::errorator_type;

  // 保持同一成功值和错误集合，不改变已有异步结果的层次。
  using type = typename errorator_type::template future<Value>;
  // 按原生存储规则表示成功值，包括空值占位。
  using value_type = seastar::internal::future_stored_type_t<Value>;

  // 展开元组参数调用回调，同步抛出时返回同类型失败。
  template<typename Func, typename... FuncArgs>
  [[gnu::always_inline]]
  static type apply(Func&& func, std::tuple<FuncArgs...>&& args) noexcept {
    try {
      return std::apply(
	std::forward<Func>(func),
	std::forward<std::tuple<FuncArgs...>>(args));
    } catch (...) {
      return make_exception_future(std::current_exception());
    }
  }

  // 直接转交参数，回调返回的异步结果无需再次封装。
  template<typename Func, typename... FuncArgs>
  [[gnu::always_inline]]
  static inline type invoke(Func&& func, FuncArgs&&... args) noexcept {
    try {
      return func(std::forward<FuncArgs>(args)...);
    } catch (...) {
      // 将同步异常写入失败结果，避免越过无抛出调用边界。
      return make_exception_future(std::current_exception());
    }
  }

  // 遇到底层空值占位时以无参形式调用回调。
  template <class Func>
  [[gnu::always_inline]]
  static type invoke(Func&& func, seastar::internal::monostate) noexcept {
    try {
      return func();
    } catch (...) {
      return make_exception_future(std::current_exception());
    }
  }

  // 委托原错误集构造失败，保持声明的成功值类型。
  template <typename Arg>
  [[gnu::always_inline]]
  static type make_exception_future(Arg&& arg) {
    return errorator_type::template make_exception_future2<Value>(std::forward<Arg>(arg));
  }

private:
  // 把回调产生的异步结果连接到下游承诺。
  template<typename PromiseT, typename Func>
  static void satisfy_with_result_of(PromiseT&& pr, Func&& func) {
    // this may use the protected variant of `seastar::future::forward_to()`
    // because:
    //   1. `seastar::future` established a friendship with with all
    //      specializations of `seastar::futurize`, including this
    //      one (we're in the `seastar` namespace!) WHILE
    //   2. any errorated future declares now the friendship with any
    //      `seastar::futurize<...>`.
    // 移交完成责任，等待方在该结果实际完成后收到值或异常。
    func().forward_to(std::move(pr));
  }
  template <typename U>
  friend class future;
};

// 按成功值类型选择原生续接基类，使回调能接收底层完成状态。
template <template <class> class Container,
          class Value>
struct continuation_base_from_future<Container<::crimson::errorated_future_marker<Value>>> {
  using type = continuation_base<Value>;
};

} // namespace seastar
