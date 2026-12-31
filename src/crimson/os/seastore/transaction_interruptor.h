// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/os/seastore/transaction.h"

namespace crimson::os::seastore {

// 在可中断异步链上检查绑定事务所读的实例是否仍然有效。
struct TransactionConflictCondition {
  // 用专用异常标识读视图冲突，避免把普通业务异常误当成中断。
  class transaction_conflict final : public std::exception {
  public:
    // 为异常报告提供固定原因，实际分流按异常类型判断。
    const char* what() const noexcept final {
      return "transaction conflict detected";
    }
  };

public:
  // 同时绑定事务引用并增加引用计数，让挂起后的检查仍可访问事务。
  TransactionConflictCondition(Transaction &t) : t(t), tref(&t) {}

  // 在后续回调执行前检查冲突，按调用方指定的异步结果类型报告中断。
  template <typename Fut>
  std::optional<Fut> may_interrupt() {
    // 读视图已过期时跳过原回调，改为传播带冲突异常的失败结果。
    if (is_conflicted()) {
      return seastar::futurize<Fut>::make_exception_future(
	transaction_conflict());
    } else {
      // 空可选值表示允许原操作继续，不代表该操作已经完成。
      return std::optional<Fut>();
    }
  }

  // 编译期只把专用冲突类型归入本条件的中断。
  template <typename T>
  static constexpr bool is_interruption_v =
    std::is_same_v<T, transaction_conflict>;


  // 异常已被封装时，按运行时类型区分事务冲突和其他失败。
  static bool is_interruption(std::exception_ptr& eptr) {
    return *eptr.__cxa_exception_type() == typeid(transaction_conflict);
  }

private:
  // 查询会更新读者的校验代次，并记住已经发现的冲突。
  bool is_conflicted() const;

  // 直接借用绑定事务做校验，避免查到另一笔事务的读集合。
  Transaction &t;
  // 持有同一事务的强引用，直至中断条件被释放。
  TransactionRef tref;
};

// 将通用中断机制绑定到 SeaStore 的读视图检查。
using trans_intr = crimson::interruptible::interruptor<
  TransactionConflictCondition
  >;

// 保留原错误集合，并让异步回调接受事务冲突检查。
template <typename E>
using trans_iertr =
  crimson::interruptible::interruptible_errorator<
    TransactionConflictCondition,
    E
  >;

// 为基础存储错误集合提供可中断的返回类型。
using base_iertr = trans_iertr<base_ertr>;

// 在事务边界把冲突转换成可重试错误，是否重做由上层决定。
template <typename F, typename... Args>
auto with_trans_intr(Transaction &t, F &&f, Args&&... args) {
  // 遇到事务中断时返回 eagain，其他声明的业务错误仍沿原路径传播。
  return trans_intr::with_interruption_to_error<crimson::ct_error::eagain>(
    std::forward<F>(f),
    // 条件和业务回调使用同一事务，额外参数按原值类别转交。
    TransactionConflictCondition(t),
    t,
    std::forward<Args>(args)...);
}

// 给可中断操作原有的错误集合补上边界转换产生的 eagain。
template <typename T>
using with_trans_ertr = typename T::base_ertr::template extend<crimson::ct_error::eagain>;

} // namespace crimson::os::seastore
