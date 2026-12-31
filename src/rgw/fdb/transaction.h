// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_FDB_TRANSACTION_H
 #define CEPH_FDB_TRANSACTION_H

#include "base.h"

#include <array>
#include <optional>
#include <string_view>
#include <tuple>

#include <algorithm>
#include <iterator>

#include <concepts>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

namespace ceph::libfdb {

// 区分事务体执行失败和提交返回失败，供重试策略分别决策。
enum struct transaction_phase { body, commit };

// 将一次失败的错误来源和发生阶段一起交给策略。
struct transaction_failure final
{
 // 错误类别决定能否把数值交给 FDB 的原生恢复接口。
 std::error_code code;
 // 提交阶段的错误已由提交逻辑收尾版本戳。
 transaction_phase phase;
};

// Own one decision callable per logical invocation. Class template argument
// deduction keeps retry_if(callable) typed, including mutable/move-only state.
// 每次逻辑调用持有一个策略对象，多轮尝试共用其可变状态。
template <typename FnT = void>
class retry_if final
{
 // 直接保存可调用对象，空策略可与其他成员共用空间。
 [[no_unique_address]] FnT fn;

 public:
 // 接管策略，要求它能依据只读失败信息返回布尔决定。
 explicit retry_if(FnT fn)
 requires std::invocable<FnT&, const transaction_failure&> and
          std::same_as<bool, std::invoke_result_t<FnT&, const transaction_failure&>>
  : fn(std::move(fn))
 {}

 public:
 // 策略返回真仅允许进入原生恢复流程，仍可能被 FDB 拒绝。
 bool operator()(const transaction_failure& failure)
 noexcept(std::is_nothrow_invocable_v<FnT&, const transaction_failure&>)
 {
  return std::invoke(fn, failure);
 }

};

// The ordinary path stores no policy state; native preparation decides eligibility.
// 未指定策略时不额外限制原生重试。
template <>
struct retry_if<void> final
{
 // 默认允许所有通过错误类别检查的失败进入恢复准备。
 bool operator()(const transaction_failure&) const noexcept
 {
  return true;
 }

};

namespace detail {

// 普通参数默认不参与逐轮暂存和成功回写。
template <typename T>
inline constexpr bool is_staged_proxy = false;

// 选择从原目标复制初值，或为每轮尝试新建默认值。
enum struct staged_initialization { copy_target, in_place };

// 将代理的重置和回写权限集中给内部访问器。
struct staged_access;

} // namespace detail

namespace concepts {

// Publication must not fail after the database commits:
// 复制模式需要能从原值构造副本，且提交后移动赋值不能抛错。
template <typename T>
concept stageable =
 std::copy_constructible<T> and
 std::is_nothrow_move_assignable_v<T>;

// 原地模式可支持仅移动类型，每轮都须能默认构造新值。
template <typename T>
concept in_place_stageable =
 std::move_constructible<T> and std::default_initializable<T> and
 std::is_nothrow_move_assignable_v<T>;

} // namespace concepts

namespace detail {

// 根据初始化方式检查目标类型，避免强制原地模式也能复制。
template <typename T, staged_initialization Initialization>
concept stageable_with =
 (staged_initialization::copy_target == Initialization and
  concepts::stageable<T>) or
 (staged_initialization::in_place == Initialization and
  concepts::in_place_stageable<T>);

} // namespace detail

// 暂存代理的类型记录初始化方式，默认按需复制原目标。
template <typename T,
          detail::staged_initialization Initialization =
            detail::staged_initialization::copy_target>
requires detail::stageable_with<T, Initialization>
class staged_proxy;

// 绑定调用方的输出对象，首次访问时才复制其内容。
template <concepts::stageable T>
[[nodiscard]] staged_proxy<T> staged(T& target);

// 显式选择每轮从默认值开始，不继承目标原有内容。
template <concepts::in_place_stageable T>
[[nodiscard]] auto staged(T& target, std::in_place_t)
 -> staged_proxy<T, detail::staged_initialization::in_place>;

// A transaction-attempt-local view of a value supplied through staged(). It is
// also the compile-time binding stored by a transactor invocation.
// 代理在多次尝试之间保留输出绑定，每轮独立维护待发布值。
template <typename T, detail::staged_initialization Initialization>
requires detail::stageable_with<T, Initialization>
class staged_proxy final
{
 // 借用外部目标，调用方须保证它活到事务调用结束。
 std::reference_wrapper<T> target;
 // 无值表示尚无可回写内容，失败轮次的暂存值不会自动发布。
 std::optional<T> attempt_value;

 private:
 // 为需要读改写的操作取得本轮值，同一轮内复用已有修改。
 T& materialize()
 {
  // 已有暂存值时不能再从原目标覆盖它。
  if (not attempt_value) {
   // 复制模式以调用方当前值为基础，复制成本延迟到首次使用。
   if constexpr (detail::staged_initialization::copy_target == Initialization) {
    attempt_value.emplace(target.get());
   }

   // 原地模式缺少暂存值时直接默认构造。
   if constexpr (detail::staged_initialization::in_place == Initialization) {
    attempt_value.emplace();
   }
  }

  return *attempt_value;
 }

 // 每次执行事务体前清除上一轮的局部修改。
 void prepare_attempt()
 noexcept(detail::staged_initialization::copy_target == Initialization or
          std::is_nothrow_default_constructible_v<T>)
 {
  // 复制模式先留空，本轮若完全不访问就不必回写。
  if constexpr (detail::staged_initialization::copy_target == Initialization) {
   attempt_value.reset();
  }

  // 原地模式立即新建值，即使本轮没有修改，成功时也会覆盖目标。
  if constexpr (detail::staged_initialization::in_place == Initialization) {
   attempt_value.emplace();
  }
 }

 private:
 // 创建绑定只记住目标，初始化时机由执行器控制。
 explicit staged_proxy(T& value)
  : target(value)
 {}

 public:
 // 禁止复制代理，移动构造用于把绑定交给调用参数元组。
 staged_proxy(const staged_proxy&) = delete;
 staged_proxy(staged_proxy&&) noexcept(std::is_nothrow_move_constructible_v<T>) = default;

 // 禁止通过代理赋值改变已经选定的输出目标。
 staged_proxy& operator=(const staged_proxy&) = delete;
 staged_proxy& operator=(staged_proxy&&) = delete;

 public:
 // 整值替换可直接构造待发布值，无需复制原目标。
 staged_proxy& operator=(T replacement)
 {
  attempt_value.emplace(std::move(replacement));

  return *this;
 }

 // 累加前先取本轮已有值，使同一轮的多次修改连续生效。
 template <typename U>
 requires requires(T& active_target, U&& value) {
  active_target += std::forward<U>(value);
 }
 staged_proxy& operator+=(U&& value)
 {
  materialize() += std::forward<U>(value);

  return *this;
 }

 // 只清空本轮容器，事务失败时原容器仍保留原内容。
 void clear()
 requires requires(T& active_target) { active_target.clear(); }
 {
  materialize().clear();
 }

 // 将元素追加到本轮副本，重试时不会沿用失败轮次的追加结果。
 template <typename U>
 requires requires(T& active_target, U&& value) {
  active_target.push_back(std::forward<U>(value));
 }
 void push_back(U&& value)
 {
  materialize().push_back(std::forward<U>(value));
 }

 // 转发构造参数，在暂存容器尾部直接创建元素。
 template <typename ...ArgTs>
 requires requires(T& active_target, ArgTs&& ...args) {
  active_target.emplace_back(std::forward<ArgTs>(args)...);
 }
 void emplace_back(ArgTs&& ...args)
 {
  materialize().emplace_back(std::forward<ArgTs>(args)...);
 }

 // 同键更新只作用于本轮映射，提交前不改外部目标。
 template <typename KeyT, typename ValueT>
 requires requires(T& active_target, KeyT&& key, ValueT&& value) {
  active_target.insert_or_assign(std::forward<KeyT>(key),
                                 std::forward<ValueT>(value));
 }
 void insert_or_assign(KeyT&& key, ValueT&& value)
 {
  materialize().insert_or_assign(std::forward<KeyT>(key),
                                 std::forward<ValueT>(value));
 }

 // Escape hatch for an operation outside the intentionally small proxy API;
 // this returns attempt-local state, not the original target:
 // 借出本轮局部值供自定义操作使用，重置或发布后引用失效。
 [[nodiscard]] T& get_target() &
 {
  return materialize();
 }

 // 禁止从临时代理取得可能立即悬空的引用。
 T& get_target() && = delete;

 private:
 // 仅内部访问器能执行逐轮准备和最终发布。
 friend struct detail::staged_access;

 // 允许复制模式工厂建立私有绑定。
 template <concepts::stageable U>
 friend staged_proxy<U> staged(U& target);

 // 允许原地模式工厂为无需复制的输出建立绑定。
 template <concepts::in_place_stageable U>
 friend auto staged(U& target, std::in_place_t)
  -> staged_proxy<U, detail::staged_initialization::in_place>;
};

namespace detail {

// 两种初始化方式的代理都需要参与逐轮准备和发布。
template <typename T, staged_initialization Initialization>
requires stageable_with<T, Initialization>
inline constexpr bool is_staged_proxy<staged_proxy<T, Initialization>> = true;

// 去掉引用和限定符后识别元组中的暂存参数。
template <typename T>
concept staged_argument = is_staged_proxy<std::remove_cvref_t<T>>;

// 将事务执行器对代理的访问限制在准备、发布和目标查重。
struct staged_access final
{
 // 按代理自己的初始化方式开始新一轮尝试。
 template <staged_argument ProxyT>
 static void prepare_attempt(ProxyT& proxy)
 noexcept(noexcept(proxy.prepare_attempt()))
 {
  proxy.prepare_attempt();
 }

 // 成功后用不抛异常的移动赋值将本轮值交给外部目标。
 template <staged_argument ProxyT>
 static void publish(ProxyT& proxy) noexcept
 {
  // 未触及的延迟复制参数无需改写原对象。
  if (not proxy.attempt_value) {
   return;
  }

  // 直接更新调用方绑定的对象，避免在确认提交后重新复制。
  proxy.target.get() = std::move(*proxy.attempt_value);
  // 销毁移走后的局部值，防止重复发布。
  proxy.attempt_value.reset();
 }

 // 取原对象的真实地址，两个不同代理也可能绑定同一对象。
 template <staged_argument ProxyT>
 [[nodiscard]] static const void *target_address(
   const ProxyT& proxy) noexcept
 {
  return std::addressof(proxy.target.get());
 }

};

} // namespace detail

namespace concepts {

// 回调可无返回值或返回可移动的值，禁止直接带出引用和暂存代理。
template <typename T>
concept supported_invocation_result =
 std::is_void_v<T> or
 (not detail::is_staged_proxy<std::remove_cvref_t<T>> and
  not std::is_reference_v<T> and
  std::constructible_from<std::remove_cvref_t<T>, T> and
  std::move_constructible<std::remove_cvref_t<T>>);

// 需要实际保存结果的接口还要求返回类型非空。
template <typename T>
concept storable_invocation_result =
 not std::is_void_v<T> and supported_invocation_result<T>;

} // namespace concepts

namespace detail {

// 普通参数以空指针占位，不参与暂存目标的重复判断。
inline const void *staged_target_address(const auto&) noexcept
{
 return nullptr;
}

// 代理按外部目标地址比较，不能按代理自身地址比较。
template <staged_argument ProxyT>
const void *staged_target_address(const ProxyT& proxy) noexcept
{
 return staged_access::target_address(proxy);
}

// 在执行任何事务操作前排除同一输出被多个代理覆盖的歧义。
template <typename ...ArgTs>
void validate_staged_arguments(const ArgTs& ...arguments)
{
 // 参数中没有暂存代理时编译掉整个查重过程。
 if constexpr ((is_staged_proxy<std::remove_cvref_t<ArgTs>> or ...)) {
  // 从各参数提取地址，普通参数的空占位可以重复。
  std::array addresses {staged_target_address(arguments)...};
  // 排序让指向同一目标的地址相邻。
  std::ranges::sort(addresses);
  const auto same_target = [](const void *lhs, const void *rhs) {
   // 只将相同的非空地址视为重复绑定。
   return nullptr != lhs and lhs == rhs;
  };

  // 发现重复即拒绝调用，避免提交后按发布顺序相互覆盖。
  if (std::ranges::adjacent_find(addresses, same_target) != std::ranges::end(addresses)) {
   throw libfdb_exception(std::errc::invalid_argument, "cannot stage one target more than once");
  }
 }
}

// 普通参数跨轮复用，执行器不会撤销回调对它的修改。
inline void prepare_bound_argument(auto&) noexcept
{}

// 暂存参数在每轮进入事务体之前重新准备局部值。
template <staged_argument ProxyT>
void prepare_bound_argument(ProxyT& proxy)
noexcept(noexcept(staged_access::prepare_attempt(proxy)))
{
 staged_access::prepare_attempt(proxy);
}

// 普通参数没有延后发布步骤。
inline void publish_bound_argument(auto&) noexcept
{}

// 只有暂存代理需要在成功路径上回写目标。
template <staged_argument ProxyT>
void publish_bound_argument(ProxyT& proxy) noexcept
{
 staged_access::publish(proxy);
}

// 将回调与整组参数绑定一次，让重放时仍能访问它们。
template <typename FnT, typename ...ArgTs>
struct bound_invocation final
{
 // 保存可调用对象或其引用包装，跨轮沿用同一份回调状态。
 FnT fn;
 // 元组按值保存衰减后的参数，代理内部仍借用原输出对象。
 std::tuple<ArgTs...> arguments;

 public:
 // 逐个准备参数，只有代理会丢弃失败轮次的修改。
 void prepare_attempt()
 noexcept((noexcept(prepare_bound_argument(std::declval<ArgTs&>())) and ...))
 {
  // 展开元组并按参数顺序初始化各个暂存值。
  std::apply([](auto& ...argument) {
    (prepare_bound_argument(argument), ...);
  }, arguments);
 }

 // 成功后依次回写所有代理，整个过程要求不抛异常。
 void publish() noexcept
 {
  // 以引用访问元组成员，确保发布的是回调实际修改的代理。
  std::apply([](auto& ...argument) noexcept {
    (publish_bound_argument(argument), ...);
  }, arguments);
 }

 // 把当前事务放在首参，后续参数均以左值交给回调。
 decltype(auto) operator()(transaction_handle& txn)
 {
  return std::apply([this, &txn](auto& ...argument) -> decltype(auto) {
    // 保留回调的返回类型，交给外层统一暂存结果。
    return std::invoke(fn, txn, argument...);
  }, arguments);
 }

};

// 直接传入的回调没有可由执行器重置的绑定参数。
template <typename FnT>
void prepare_invocation(FnT&) noexcept
{}

// 已绑定调用在每轮重放前重新初始化暂存输出。
template <typename FnT, typename ...ArgTs>
void prepare_invocation(bound_invocation<FnT, ArgTs...>& invocation)
noexcept(noexcept(invocation.prepare_attempt()))
{
 invocation.prepare_attempt();
}

// 未绑定参数的回调无需执行额外发布步骤。
template <typename FnT>
void publish_invocation(FnT&) noexcept
{}

// 绑定调用成功后将回写动作交给参数元组。
template <typename FnT, typename ...ArgTs>
void publish_invocation(bound_invocation<FnT, ArgTs...>& invocation) noexcept
{
 invocation.publish();
}

// 按元组中实际存储类型的左值引用推导调用签名。
template <typename T>
using bound_argument_t = std::decay_t<T>&;

// 推导加入事务首参后回调真正返回的类型。
template <typename FnT, typename ...ArgTs>
using bound_transaction_result_t =
 std::invoke_result_t<std::decay_t<FnT>&,
                      transaction_handle&,
                      bound_argument_t<ArgTs>...>;

} // namespace detail

// Mark a bound transactor argument as local output. Each attempt gets isolated
// state; the target is updated only after a confirmed commit:
// 创建按需复制的代理，原对象的生命周期由调用方负责。
template <concepts::stageable T>
[[nodiscard]] staged_proxy<T> staged(T& target)
{
 return staged_proxy<T> {target};
}

// Construct fresh attempt-local state instead of copying the target:
// 选择默认构造模式，适合成功时整份替换的输出。
template <concepts::in_place_stageable T>
[[nodiscard]] auto staged(T& target, std::in_place_t)
 -> staged_proxy<T, detail::staged_initialization::in_place>
{
 return staged_proxy<T, detail::staged_initialization::in_place> {target};
}

// 在指定数据库上创建共享事务句柄，采用默认选项。
inline transaction_handle make_transaction(database_handle dbh)
{
 return std::make_shared<transaction>(std::move(dbh));
}

// 将显式配置交给事务保存，以便恢复后重新应用。
inline transaction_handle make_transaction(database_handle dbh, transaction_options opts)
{
 return std::make_shared<transaction>(std::move(dbh), std::move(opts));
}

namespace detail {

// Owns everything needed to create consistently configured transactions:
// 保存创建事务所需的上下文，让多次调用能各自创建事务。
class transaction_source final
{
 // 持有数据库句柄，延迟执行的扫描仍可创建后续事务。
 database_handle dbh;
 // 保存事务选项副本，后续创建不依赖调用方配置的寿命。
 transaction_options options;

 public:
 // 仅指定数据库时保留默认事务配置。
 explicit transaction_source(database_handle database)
  : dbh(std::move(database))
 {}

 // 复制指定选项，使同一来源创建的事务使用相同配置。
 transaction_source(database_handle database, const transaction_options& opts)
  : dbh(std::move(database)),
    options(opts)
 {}

 public:
 // 每次创建独立事务，已有事务的读版本和未提交写入不会被复用。
 [[nodiscard]] transaction_handle make() const
 {
  return make_transaction(dbh, options);
 }

};

} // namespace detail

// Submit once, without retry preparation. Commit-future errors are returned as values;
// waiting, precondition, and local failures may throw. Use reset_for_replay before replay.
// 单次提交把提交结果错误作为返回值，等待或前置检查失败仍会抛出。
[[nodiscard]] inline auto commit(with_result_t, const transaction_handle& txn)
 -> std::expected<void, std::error_code>
{
 // 同时检查共享指针和底层事务句柄，避免对无效对象提交。
 if (not txn or not *txn) {
  throw libfdb_exception(std::errc::invalid_argument, "commit() requires a transaction");
 }

 // 由底层等待提交结果并处理已登记的版本戳。
 return txn->commit(with_result);
}

// 提供异常式单次提交，失败时由调用方决定是否重放。
inline void commit(const transaction_handle& txn)
{
 // 仅将返回值中的错误转成异常，等待时抛出的异常直接传播。
 if (const auto result = commit(with_result, txn); not result) {
  throw libfdb_exception(result.error());
 }
}

// 在同一次提交中登记版本戳，提交结果和戳的结果分别报告。
[[nodiscard]] inline auto commit(with_result_t, const transaction_handle& txn, const versionstamp& stamp)
 -> std::expected<void, std::error_code>
{
 // 登记版本戳前先拒绝空指针或无效事务。
 if (not txn or not *txn) {
  throw libfdb_exception(std::errc::invalid_argument, "commit() requires a transaction");
 }

 // 提交启动前将戳绑定到事务，已解析或属于另一事务的戳会被拒绝。
 txn->mark_version(stamp);

 // 复用普通提交路径，提交成功后取戳失败只反映在戳上。
 return commit(with_result, txn);
}

// 带版本戳的异常式入口将提交错误抛给调用方。
inline void commit(const transaction_handle& txn, const versionstamp& stamp)
{
 // 不在这里重新提交，避免对结果不明的写入自行重放。
 if (const auto result = commit(with_result, txn, stamp); not result) {
  throw libfdb_exception(result.error());
 }
}

// 在指定读取模式下解析键选择器，等待成功后复制实际键字节。
[[nodiscard]] inline std::string get_key(transaction_handle txn, const key_selector& selector,
                                       const read_mode mode = read_mode::serializable)
{
 // 先核对等待及操作错误，再在结果句柄释放前取出键。
 return detail::extract_byte_string(
          detail::block_until_ready(detail::transaction_get_key(txn, selector, mode)));
}

// 查询已提交事务的版本，底层也会拒绝没有有效提交版本的结果。
[[nodiscard]] inline std::int64_t committed_version(const transaction_handle& txn)
{
 return txn->committed_version();
}

// 等待 FDB 返回该事务使用的读版本。
[[nodiscard]] inline std::int64_t read_version(const transaction_handle& txn)
{
 return txn->read_version();
}

// 取得事务预计提交的字节数，用于估量本轮写入规模。
[[nodiscard]] inline std::int64_t approximate_commit_bytes(const transaction_handle& txn)
{
 return txn->approximate_commit_bytes();
}

// 将指定版本交给原生事务，供后续读取使用。
inline void set_read_version(const transaction_handle& txn, const std::int64_t version)
{
 txn->set_read_version(version);
}

// Prepare an uncommitted transaction for replay after a native failure:
// 仅为未提交事务准备重放，调用方仍需再次执行事务体。
inline void reset_for_replay(const transaction_handle& txn, std::error_code error);

// 为给定键申请监听句柄，返回时并未等待键发生变化。
[[nodiscard]] inline watch_handle make_watch(transaction_handle txn,
                                             const concepts::libfdb_key auto& key)
{
 // 将键按字节传给原生监听接口，由返回句柄持有等待结果。
 return txn->make_watch(detail::as_byte_view(key));
}

namespace detail {

// Native on_error remains authoritative once the policy requests preparation.
// 先结束失败轮次的版本戳，再筛选可交给原生恢复的错误。
template <typename PolicyT>
std::optional<fdb_error_t> retryable_error(const transaction_failure failure,
                                         const transaction_handle& txn,
                                         retry_if<PolicyT>& policy)
noexcept(std::is_nothrow_invocable_v<retry_if<PolicyT>&, const transaction_failure&>)
{
 // 事务体失败没有经过提交收尾，必须主动通知等待版本戳的调用方。
 if (transaction_phase::body == failure.phase) {
  finish_version_stamps(*txn, failure.code);
 }

 // 非 FDB 错误短路跳过策略，策略也可否决原生错误的重试。
 if (failure.code.category() != ::ceph::libfdb::fdb_error_category() or
     not policy(failure)) {
  return std::nullopt;
 }

 // 这里只返回待交给原生恢复的错误号，尚未确认可以重放。
 return failure.code.value();
}

// 将事务体捕获的库异常标为执行阶段，区别于提交返回的错误。
template <typename PolicyT>
std::optional<fdb_error_t> retryable_error(const libfdb_exception& error,
                                         const transaction_handle& txn,
                                         retry_if<PolicyT>& policy)
noexcept(std::is_nothrow_invocable_v<retry_if<PolicyT>&, const transaction_failure&>)
{
 return retryable_error(transaction_failure {error.code(), transaction_phase::body},
                       txn, policy);
}

// 按重放时实际传入的左值参数推导事务体结果。
template <typename FnT, typename ...ArgTs>
using transaction_invocation_result_t =
 std::invoke_result_t<FnT&, transaction_handle&, ArgTs&...>;

// 直接调用既要接受事务句柄，也要能安全带出结果。
template <typename FnT, typename ...ArgTs>
concept transaction_op =
 std::invocable<FnT&, transaction_handle&, ArgTs&...> &&
 concepts::supported_invocation_result<
   transaction_invocation_result_t<FnT, ArgTs...>>;

// 绑定调用还要求回调和参数能放入跨轮保存的存储中。
template <typename FnT, typename ...ArgTs>
concept bound_transaction_op =
 std::constructible_from<std::decay_t<FnT>, FnT> &&
 (std::constructible_from<std::decay_t<ArgTs>, ArgTs> && ...) &&
 std::invocable<std::decay_t<FnT>&,
                transaction_handle&,
                bound_argument_t<ArgTs>...> &&
 concepts::supported_invocation_result<bound_transaction_result_t<FnT, ArgTs...>>;

// Bind the callable and arguments once so replays see stable state:
// 将回调和参数一次性绑定，避免重放反复移动同一个输入。
template <typename FnT, typename ...ArgTs>
auto bind_transaction_invocation(FnT&& fn, ArgTs&& ...args)
{
 // 先查重再转移参数，拒绝多个代理写回同一对象。
 validate_staged_arguments(args...);

 // 保存衰减后的对象，显式引用包装仍然指向原对象。
 return bound_invocation<std::decay_t<FnT>, std::decay_t<ArgTs>...> {
  .fn = std::forward<FnT>(fn),
  .arguments = {
   std::forward<ArgTs>(args)...
  }
 };
}

// 统一对外返回类型，无结果时保留空返回语义。
template <typename FnT>
using operation_result_t =
 std::conditional_t<std::is_void_v<transaction_invocation_result_t<FnT>>,
                    void,
                    std::remove_cvref_t<transaction_invocation_result_t<FnT>>>;

// Only native libfdb_exception needs an origin marker to bypass recovery.
// Other thrown types propagate without allocating an extra exception object:
// 标记经用户回调边界抛出的原生错误，避免误触数据库恢复。
struct user_callback_failure final
{
 // 保存原异常对象以便离开重试循环后原样抛出。
 std::exception_ptr cause;
};

// 只对经过此入口的回调区分用户异常和库自身的读写错误。
template <typename FnT, typename ...ArgTs>
requires std::invocable<FnT&, ArgTs...>
decltype(auto) invoke_user_callback(FnT& fn, ArgTs&& ...arguments)
try
{
 // 按原值类别转发参数，保留用户回调的返回值。
 return std::invoke(fn, std::forward<ArgTs>(arguments)...);
}
catch (const libfdb_exception& error)
{
 // 非原生错误本来就不会进入 FDB 恢复，无需包装。
 if (error.code().category() != ::ceph::libfdb::fdb_error_category()) {
  throw;
 }

 // 包装带原生错误码的用户异常，使其绕过事务体的库异常分支。
 throw user_callback_failure {std::current_exception()};
}

// 创建持有回调的适配器，供逐行匹配等延迟调用路径使用。
template <typename FnT>
auto invoke_user_callback(std::in_place_t, FnT fn)
{
 return [fn = std::move(fn)](auto&& ...arguments) mutable -> decltype(auto)
 requires std::invocable<FnT&, decltype(arguments)...>
 {
  // 每次实际调用都在相同的异常来源边界内执行。
  return invoke_user_callback(fn, std::forward<decltype(arguments)>(arguments)...);
 };
}

// 执行事务体并尝试提交，按策略决定是否准备重放。
template <transaction_op FnT, typename PolicyT = void>
auto maybe_retry(transaction_handle txn, FnT&& fn, retry_if<PolicyT> policy = {})
 -> operation_result_t<FnT>;

// 显式事务只执行一次，是否连同已有操作一起提交由参数决定。
template <transaction_op FnT>
auto commit_noreplay(transaction_handle txn,
                     commit_after_op commit_after,
                     FnT&& fn) -> operation_result_t<FnT>;

// 数据库句柄入口自行创建事务并负责提交和恢复。
template <transaction_op FnT>
auto in_transaction(database_handle dbh, FnT&& fn) -> operation_result_t<FnT>;

// 数据库只读入口允许重试，成功后无需提交。
template <transaction_op FnT>
auto in_read_transaction(database_handle dbh, FnT&& fn)
 -> operation_result_t<FnT>;

// 从预存配置创建只读事务，使重试使用相同的选项。
template <transaction_op FnT>
auto in_read_transaction(const transaction_source& source, FnT&& fn) -> operation_result_t<FnT>;

} // namespace detail

/* A "transactor" is a function-like wrapper for running replayable transactions.
 * It defers transaction creation until called, commits after the user function
 * returns, and replays when FoundationDB requests replay. Calls throw when
 * recovery fails or retries are exhausted. Arguments wrapped with staged()
 * publish only after a confirmed commit. Plus, the name is pretty cool. */
// 可复用的事务执行器在每次调用时创建事务，成功后才发布暂存参数。
class transactor final
{
 // 保存创建配置，多次调用之间不共享进行中的事务。
 detail::transaction_source source;

 private:
 // 仅保存数据库，直到调用运算符执行才创建事务。
 explicit transactor(database_handle database)
  : source(std::move(database))
 {}

 // 保留调用方选定的事务配置供后续调用复用。
 transactor(database_handle database, const transaction_options& options)
  : source(std::move(database), options)
 {}

 public:
 // 无额外参数时直接将回调交给默认重试流程。
 template <typename FnT>
 requires detail::transaction_op<FnT>
 decltype(auto) operator()(FnT&& fn) const
 {
  return detail::maybe_retry(source.make(), std::forward<FnT>(fn));
 }

 // 带参调用借用回调并持有参数，整个同步重试过程共用一次绑定。
 template <typename FnT, typename ...ArgTs>
 requires (0 < sizeof...(ArgTs) &&
           detail::bound_transaction_op<std::reference_wrapper<std::remove_reference_t<FnT>>,
                                        ArgTs...>)
 decltype(auto) operator()(FnT&& fn, ArgTs&& ...args) const
 {
  // 用引用包装保留原回调的状态，即使回调本身不可复制。
  auto bound = detail::bind_transaction_invocation(
    std::ref(fn), std::forward<ArgTs>(args)...);

  // 将绑定对象作为单个事务体执行，启用逐轮准备和成功回写。
  return (*this)(bound);
 }

 // 自定义策略随本次调用移入重试循环，允许提前停止。
 template <typename PolicyT, typename FnT>
 requires detail::transaction_op<FnT>
 decltype(auto) operator()(retry_if<PolicyT> policy, FnT&& fn) const
 {
  return detail::maybe_retry(source.make(), std::forward<FnT>(fn), std::move(policy));
 }

 // 同时需要重试决策和暂存输出时，策略与参数分别保存。
 template <typename PolicyT, typename FnT, typename ...ArgTs>
 requires (0 < sizeof...(ArgTs) &&
           detail::bound_transaction_op<std::reference_wrapper<std::remove_reference_t<FnT>>,
                                        ArgTs...>)
 decltype(auto) operator()(retry_if<PolicyT> policy, FnT&& fn, ArgTs&& ...args) const
 {
  // 只绑定业务参数，策略不会作为普通参数交给事务体。
  auto bound = detail::bind_transaction_invocation(
   std::ref(fn), std::forward<ArgTs>(args)...);

  // 复用带策略的单回调入口，避免重放时重新绑定参数。
  return (*this)(std::move(policy), bound);
 }

 private:
 // 工厂通过私有构造器建立默认配置的执行器。
 friend inline transactor make_transactor(database_handle dbh);
 // 带选项的工厂保留显式事务配置。
 friend inline transactor make_transactor(database_handle dbh, const transaction_options& opts);
};

// 返回延迟创建事务的执行器，调用工厂本身不会提交。
inline transactor make_transactor(database_handle dbh)
{
 return transactor(std::move(dbh));
}

// 用给定选项构造可多次调用的事务执行器。
inline transactor make_transactor(database_handle dbh, const transaction_options& opts)
{
 return transactor(std::move(dbh), opts);
}

// 等待原生错误恢复完成，失败时抛出并阻止本轮重放。
inline void reset_for_replay(const transaction_handle& txn, const std::error_code error)
{
 // 原生恢复可能退避或拒绝重试，等待和结果检查都须成功。
 auto preparation = detail::block_until_ready(detail::reset_for_replay_if_needed(txn, error));
 // 重新应用事务选项后才将事务恢复为可执行状态。
 detail::transaction_replay_ready(*txn);
}

namespace detail {

// 将回调执行和结果交付拆开，失败的尝试可以整体丢弃结果。
template <typename ResultT>
struct invocation_result_traits final
{
 // 按值保存本轮结果，生命周期覆盖提交等待。
 using stored_t = std::remove_cvref_t<ResultT>;

 // 调用事务体并暂存返回值，尚不向外返回。
 template <typename FnT>
 static stored_t store(transaction_handle& txn, FnT&& fn)
 {
  return std::invoke(std::forward<FnT>(fn), txn);
 }

 // 成功后才移出结果，此时发生的移动异常不会触发事务重放。
 static stored_t take(stored_t&& result)
 {
  return std::move(result);
 }

};

// 无返回值的事务体也走相同的准备、提交和发布流程。
template <>
struct invocation_result_traits<void> final
{
 // 空元组用于表示事务体已正常执行且没有业务返回值。
 using stored_t = std::tuple<>;

 // 先运行无返回值回调，正常完成才生成占位值。
 template <typename FnT>
 static stored_t store(transaction_handle& txn, FnT&& fn)
 {
  std::invoke(std::forward<FnT>(fn), txn);

  return {};
 }

 // 成功退出时丢弃占位值，对外仍返回空。
 static void take(stored_t&&)
 {}

};

// 统一管理执行、恢复和结果发布，由传入的提交函数区分读写路径。
template <typename FnT, typename CommitFnT, typename PolicyT = void,
          typename ResultT = std::invoke_result_t<FnT&, transaction_handle&>>
auto invoke_with_retry(transaction_handle& txn, FnT&& fn, CommitFnT&& commit_fn,
                       retry_if<PolicyT> policy = {})
 -> operation_result_t<FnT>
try
{
 // 使用结果适配器让有值和无值回调共用同一循环。
 using stored_result_t = typename invocation_result_traits<ResultT>::stored_t;

 // Native on_error() honors FDB_TR_OPTION_RETRY_LIMIT and FDB_TR_OPTION_TIMEOUT.
 // A retry_if predicate can stop replay earlier:
 // 每轮从头执行事务体，原生恢复和调用方策略共同决定能否继续。
 for (;;) {
  // 结果只属于本轮，重试跳转会销毁尚未交付的值。
  std::optional<stored_result_t> result;

  try {
   // 清理上轮暂存输出，普通参数和回调捕获的外部修改不会回滚。
   prepare_invocation(fn);
   // 在提交之前保存事务体返回值，失败时不向外发布。
   result.emplace(invocation_result_traits<ResultT>::store(txn, fn));
  } catch (const libfdb_exception& e) {
   // 按事务体阶段结束版本戳，并检查错误类别和调用方策略。
   if (const auto replay_error = retryable_error(e, txn, policy)) {
    // 等待原生恢复成功才从头执行，恢复异常会直接离开循环。
    reset_for_replay(txn, std::error_code(*replay_error, ::ceph::libfdb::fdb_error_category()));
    continue;
   }

   // 策略拒绝或错误不属于 FDB 时保留原异常。
   throw;
  } catch (...) {
   // 其他异常以取消状态结束待定版本戳，再继续向外抛出。
   finish_version_stamps(*txn, std::make_error_code(std::errc::operation_canceled));

   throw;
  }

  // 写路径等待提交，读路径直接返回成功，此调用抛出的异常不进入事务体重试分支。
  const auto commit_state = std::invoke(commit_fn, txn);

  // 只有提交函数返回的失败值才进入提交阶段的策略判断。
  if (not commit_state) {
   // 提交逻辑已处理版本戳，策略可按提交阶段单独决定是否重放。
   if (const auto replay_error = retryable_error(
         transaction_failure {commit_state.error(), transaction_phase::commit}, txn, policy)) {
    // 重置成功后丢弃本轮结果并重跑整个事务体。
    reset_for_replay(txn, std::error_code(*replay_error, ::ceph::libfdb::fdb_error_category()));
    continue;
   }

   // 不再重试时向调用方抛出提交错误，跳过暂存回写。
   throw libfdb_exception(commit_state.error());
  }

  // 成功路径先回写暂存参数，再把本轮结果移交给调用方。
  publish_invocation(fn);

  // 返回值移动发生在提交和回写之后，不能据此逆推数据库是否已提交。
  return invocation_result_traits<ResultT>::take(std::move(*result));
 }
}
// 在恢复边界之外还原用户回调最初抛出的异常。
catch (const user_callback_failure& failure)
{
 std::rethrow_exception(failure.cause);
}

// 为可重放的写操作接入返回错误值的单次提交函数。
template <transaction_op FnT, typename PolicyT>
auto maybe_retry(transaction_handle txn, FnT&& fn, retry_if<PolicyT> policy)
 -> operation_result_t<FnT>
{
 return invoke_with_retry(txn, std::forward<FnT>(fn),
          [](transaction_handle& active_txn) {
           // 每轮只提交当前事务一次，重试由外层统一控制。
           return ::ceph::libfdb::commit(with_result, active_txn);
          }, std::move(policy));
}

// 只读重试以成功占位替代提交，读取失败仍走原生恢复。
template <transaction_op FnT>
auto retry_without_commit(transaction_handle txn, FnT&& fn) -> operation_result_t<FnT>
{
 // 复用同一事务句柄和重试循环，不会提交其中的写入。
 return invoke_with_retry(txn, std::forward<FnT>(fn),
          [](transaction_handle&) { return std::expected<void, std::error_code> {}; });
}

// 为数据库级写操作新建事务，再交给可重放的提交路径。
template <transaction_op FnT>
auto in_transaction(database_handle dbh, FnT&& fn) -> operation_result_t<FnT>
{
 return maybe_retry(make_transaction(std::move(dbh)), std::forward<FnT>(fn));
}

// 以默认选项创建只读事务，成功后直接带出回调结果。
template <transaction_op FnT>
auto in_read_transaction(database_handle dbh, FnT&& fn)
 -> operation_result_t<FnT>
{
 return retry_without_commit(make_transaction(std::move(dbh)), std::forward<FnT>(fn));
}

// 由配置来源创建只读事务，成功时无需额外提交请求。
template <transaction_op FnT>
auto in_read_transaction(const transaction_source& source, FnT&& fn) -> operation_result_t<FnT>
{
 // Successful read-only transactions can simply be destroyed without commit:
 return retry_without_commit(source.make(), std::forward<FnT>(fn));
}

// Commit only once; the caller is responsible for transaction replay:
// 显式事务不自动重放，避免只重做调用方整笔事务中的最后一步。
template <transaction_op FnT>
auto commit_noreplay(transaction_handle txn,
                     const commit_after_op commit_after,
                     FnT&& fn) -> operation_result_t<FnT>
{
 // 不要求提交时直接执行，保留事务给调用方继续组合操作。
 if (commit_after_op::commit != commit_after) {
  return std::invoke(fn, txn);
 }

 // 单次提交路径也先初始化绑定的暂存参数。
 prepare_invocation(fn);
 // 将本次执行结果留到提交成功后交付。
 auto result = invocation_result_traits<operation_result_t<FnT>>::store(txn, fn);
 // 提交异常直接传播，后续暂存输出不会发布。
 ::ceph::libfdb::commit(txn);
 // 确认成功后才更新代理绑定的外部对象。
 publish_invocation(fn);

 // 移出唯一一次尝试的结果，不在这里接管失败恢复。
 return invocation_result_traits<operation_result_t<FnT>>::take(std::move(result));
}

} // namespace detail

} // namespace ceph::libfdb

#endif
