// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/future.hh>

#include "crimson/common/errorator.h"


namespace crimson {
// 并行发起动作后，用一个可重复登记的回调收齐所有结果。
template <class... AllowedErrors>
class parallel_for_each_state final : private seastar::continuation_base<> {
  // 各项以同一错误集报告成败，不收集成功值。
  using future_t = typename errorator<AllowedErrors...>::template future<>;
  // 按加入顺序保存未就绪或已失败的项，从尾部逐个取走。
  std::vector<future_t> _incomplete;
  // 仅在全部项都已消费后通知总等待方。
  seastar::promise<> _result;
  // 保留最近一次收取的异常，多个失败时不按实际发生时间排序。
  std::exception_ptr _ex;
private:
  // 先同步收走尾部已就绪的项，遇到未完成项才交出控制权。
  void wait_for_one() noexcept {
    // 每轮只查看尾项，前面的动作仍可独立完成。
    while (!_incomplete.empty() && _incomplete.back().available()) {
      // 失败也要消费并继续收集，防止其他在途动作被遗弃。
      if (_incomplete.back().failed()) {
        _ex = _incomplete.back().get_exception();
      }
      // 销毁已经检查过的结果，避免再次登记。
      _incomplete.pop_back();
    }
    // 还有未完成项时把当前对象挂为该项的回调。
    if (!_incomplete.empty()) {
      seastar::internal::set_callback(std::move(_incomplete.back()),
                                      static_cast<continuation_base<>*>(this));
      // 回调已接管尾项，下一次恢复从剩余项继续。
      _incomplete.pop_back();
      return;
    }
    // 所有项收齐后，只要曾记录失败就用保存的异常结束。
    if (__builtin_expect(bool(_ex), false)) {
      _result.set_exception(std::move(_ex));
    } else {
      // 未记录任何异常才报告整批成功。
      _result.set_value();
    }
    // 最终通知后没有待唤醒的回调，由状态对象自行释放。
    delete this;
  }
  // 已登记项完成后，调度器把结果放入继承的状态再调用此处。
  virtual void run_and_dispose() noexcept override {
    // 本项失败时覆盖先前保存的异常。
    if (_state.failed()) {
      _ex = std::move(_state).get_exception();
    }
    // 清空本次状态后才能复用同一回调等待下一项。
    _state = {};
    wait_for_one();
  }
  // 把等待整批结果的任务暴露给调度器。
  task* waiting_task() noexcept override { return _result.waiting_task(); }
public:
  // 按剩余元素的估计数量预留容器空间。
  parallel_for_each_state(size_t n) {
    _incomplete.reserve(n);
  }
  // 接管需要统一收尾的结果，暂不等待，以便继续发起后续动作。
  void add_future(future_t&& f) {
    _incomplete.push_back(std::move(f));
  }
  // 先取得总结果再开始收集，全部已就绪时收集过程可能立即释放自身。
  future_t get_future() {
    auto ret = _result.get_future();
    wait_for_one();
    return ret;
  }
};

// 遍历半开区间并发起全部动作，单项失败不会截断后续发起。
template <typename Iterator, typename Func, typename... AllowedErrors>
static inline typename errorator<AllowedErrors...>::template future<>
parallel_for_each(Iterator first, Iterator last, Func&& func) noexcept {
  // 全程同步成功时无需分配收集状态。
  parallel_for_each_state<AllowedErrors...>* s = nullptr;
  // Process all elements, giving each future the following treatment:
  //   - available, not failed: do nothing
  //   - available, failed: collect exception in ex
  //   - not available: collect in s (allocating it if needed)
  // 每个元素只发起一次，直接抛出的异常也转作失败结果。
  for (;first != last; ++first) {
    auto f = seastar::futurize_invoke(std::forward<Func>(func), *first);
    // 仅同步成功可以跳过，已失败项同样要进入收集器。
    if (!f.available() || f.failed()) {
      // 首次遇到需要保留的结果才估算容量并创建状态。
      if (!s) {
        auto n = (seastar::internal::iterator_range_estimate_vector_capacity(
              first, last) + 1);
        s = new parallel_for_each_state<AllowedErrors...>(n);
      }
      // 移交当前结果后继续遍历，不在循环内串行等待。
      s->add_future(std::move(f));
    }
  }
  // If any futures were not available, hand off to parallel_for_each_state::start().
  // Otherwise we can return a result immediately.
  // 有收集状态时由它负责通知和释放，包括全部同步失败的情况。
  if (s) {
    // s->get_future() takes ownership of s (and chains it to one of the futures it contains)
    // so this isn't a leak
    return s->get_future();
  }
  // 空区间和全部同步成功都可立即返回。
  return seastar::make_ready_future<>();
}

// ErrorHelper -- facilitate transformation of `std::error_code` (and
// similar) into an immediately failed errorated `future` with extra
// checking to ensure we the carried error is within AllowedErrors.
// 按调用方声明的错误集选择运行时错误码转换器。
template <class>
struct ErrorHelper;
// 把固定错误包装和底层错误值相互映射。
template <class... AllowedErrors>
struct ErrorHelper<crimson::errorator<AllowedErrors...>>
{
  // wrapped error to raw errror
  // 从类型绑定的常量构造原始错误值，供后端进行比较。
  template <class ErrorT, const ErrorT& ErrorV>
  static auto to_error(const unthrowable_wrapper<const ErrorT&, ErrorV>&)
  {
    return ErrorT{ErrorV};
  }

  // raw_error to failed future carrying this error OR assert
  // 将运行时错误匹配到声明集合，生成指定成功值类型的失败结果。
  template <class FutureValueT,
            class UnexpectedErrorT>
  static auto from_error(UnexpectedErrorT raw_ec)
  {
    // 空指针代表尚未找到允许的错误。
    std::exception_ptr ep;
    // 按声明顺序比较，首次匹配就停止展开后续检查。
    (... || [&] mutable {
      if (const auto& err = AllowedErrors::make(); to_error(err) == raw_ec) {
        // 复用匹配类型的异常载体，保留上层按类型分派的能力。
        ep = AllowedErrors::exception_ptr();
        return true; // done
      }
      return false; //  continue
    }());
    // 找不到对应类型属于接口契约错误，不能当作成功返回。
    ceph_assert_always(ep);
    // 移交异常指针，不在转换现场抛出底层错误。
    return errorator<AllowedErrors...>\
      ::template make_exception_future2<FutureValueT>(std::move(ep));
  }
};

} // namespace crimson
