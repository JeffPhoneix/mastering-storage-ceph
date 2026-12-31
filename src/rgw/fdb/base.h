// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- // vim: ts=8 sw=2 smarttab ft=cpp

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

#ifndef CEPH_FDB_BASE_H
 #define CEPH_FDB_BASE_H

#include "fdb_errors.h"

// Ceph uses libfmt rather than <format>:
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <array>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <variant>
#include <vector>

#include <algorithm>
#include <iterator>
#include <ranges>

#include <bit>
#include <compare>
#include <concepts>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <type_traits>
#include <utility>

#include <mutex>
#include <thread>

#ifdef __cpp_lib_flat_map
 #include <flat_map>
 template <typename ...Args>
 using flat_map = std::flat_map<Args...>;
#else
 #include <boost/container/flat_map.hpp>
 template <typename ...Args>
 using flat_map = boost::container::flat_map<Args...>;
#endif

// Wrangle some forward declarations:
namespace ceph::libfdb {

namespace query {

// 提前声明区间类型，待版本戳等基础类型就绪后再引入查询定义。
struct interval;

} // namespace query

// 范围操作共用查询层的端点和选项表示。
using select = query::interval;

// 用标签选择把结果错误交给调用方检查的重载。
struct with_result_t final {};
// 传入此常量即可选择返回 expected 的接口。
inline constexpr with_result_t with_result;

// 版本戳在提交前可先登记为输出。
struct versionstamp;
// 监听句柄接管单次监听请求的结果。
struct watch_handle;

// 选择器描述相对某个键的位置，由事务解析。
class key_selector;

// 数据库对象管理原生数据库句柄。
class database;
// 事务对象持有一组待提交操作及其输出。
class transaction;

// 事务保留数据库的共享引用，延长原生数据库的寿命。
using database_handle = std::shared_ptr<database>;
// 多个接口可共享同一事务，引用计数不负责串行化操作。
using transaction_handle = std::shared_ptr<transaction>;

// Serializable reads add FDB read conflicts; snapshot reads do not:
// 普通读取登记读冲突，快照读取跳过该登记。
enum struct read_mode { serializable, snapshot };

// 用数据库句柄按默认事务选项创建新事务。
extern transaction_handle make_transaction(database_handle dbh);

} // namespace ceph::libfdb

namespace ceph::libfdb::from {

// 从已有字节恢复版本戳时也要遵守输出的所有权约束。
inline void convert(const std::span<const std::uint8_t>& from, ::ceph::libfdb::versionstamp& to);

} // namespace ceph::libfdb::from

// Helpers used by the mostly opaque transaction type:
namespace ceph::libfdb::detail {

// 按字节借用只读数据，长度不依赖零终止符。
using byte_view = std::span<const std::uint8_t>;

// 一次提交尝试分别跟踪提交结果和可选版本戳结果。
class commit_attempt;
// 将原生异步结果的销毁责任随对象移动。
struct future_value;

// 原生重置成功后恢复选项，才允许下一轮提交。
inline void transaction_replay_ready(transaction& txn);
// 异常退出时通知尚待完成的版本戳持有者。
inline void finish_version_stamps(transaction& txn, std::error_code error) noexcept;

// 在指定事务内登记已编码的键值，提交由外层安排。
inline void transaction_set_kv_bytes(const transaction_handle& txn,
                                     byte_view key,
                                     byte_view value);

// 按原生变更类型解释参数字节并登记原子操作。
inline void transaction_atomic_op(const transaction_handle& txn,
                                  byte_view key,
                                  byte_view param,
                                  FDBMutationType type);

// 将单键删除加入当前事务。
inline void transaction_clear_key_bytes(const transaction_handle& txn,
                                        byte_view key);

// 按区间端点登记批量删除。
inline void transaction_clear_range(const transaction_handle& txn,
                                    const ::ceph::libfdb::select& key_range);

// 显式标记要参与读或写冲突检测的键区间。
inline void transaction_mark_conflict_range(const transaction_handle& txn,
                                            const ::ceph::libfdb::select& key_range,
                                            FDBConflictRangeType type);

// 按每段目标字节数异步请求分割键。
inline future_value transaction_get_range_split_points(const transaction_handle& txn,
                                                       std::span<const std::uint8_t> bytes_begin,
                                                       std::span<const std::uint8_t> bytes_end,
                                                       std::int64_t target_bytes);

// 异步估算选中区间的字节量。
inline future_value transaction_get_estimated_range_size(const transaction_handle& txn,
                                                         const ::ceph::libfdb::select& selection);

// 在给定读取模式下解析相邻键的位置。
inline future_value transaction_get_key(const transaction_handle& txn,
                                        const key_selector& selector,
                                        read_mode mode);

// 等待并检查操作结果，成功后移交仍持有数据的对象。
inline future_value block_until_ready(future_value&& fv);

// 消费已就绪的有符号数结果，如读版本或估算大小。
[[nodiscard]] inline std::int64_t extract_int64(future_value result_owner);
// 按无符号类型提取结果以保留最高位。
[[nodiscard]] inline std::uint64_t extract_uint64(future_value result_owner);

// 在释放原生结果前复制返回的字节串。
[[nodiscard]] inline std::string extract_byte_string(future_value result_owner);

// 验证原生错误来源后启动重置，返回值仍需等待。
[[nodiscard]] inline future_value reset_for_replay_if_needed(const transaction_handle& txn,
                                                            std::error_code error);

} // namespace ceph::libfdb::detail

namespace ceph::libfdb::concepts {

// Note that "stringlikes" are not all "stringview-likes"-- such as when they can be written to:
// 要求能从只读引用取得字符串视图，无需转移输入所有权。
template <typename StringViewLikeT>
concept stringview_convertible =
 std::convertible_to<std::remove_reference_t<StringViewLikeT> const&, std::string_view>;

// 识别已经是字符串视图的键，避免再次走通用转换。
template <typename KeyViewT>
concept libfdb_key_view = std::same_as<std::remove_cvref_t<KeyViewT>, std::string_view>;

} // namespace ceph::libfdb::concepts

namespace ceph::libfdb::detail {

// 为普通字符串提供默认键视图，不额外序列化。
constexpr std::string_view libfdb_key_view(const concepts::stringview_convertible auto& key)
{
 return std::string_view(key);
}

// 允许自定义键通过同名函数暴露准确的二进制视图。
template <typename KeyT>
concept libfdb_key_like =
 requires(const KeyT& key) {
  { libfdb_key_view(key) } -> std::same_as<std::string_view>;
 };

// 非限定调用让分段键能通过参数相关查找提供自己的编码。
template <libfdb_key_like KeyT>
constexpr std::string_view as_libfdb_key_view(const KeyT& key)
{
 return libfdb_key_view(key);
}

} // namespace ceph::libfdb::detail

namespace ceph::libfdb::concepts {

// 键接口只依赖可读取的键字节，无需了解具体键类型。
template <typename KeyT>
concept libfdb_key = ::ceph::libfdb::detail::libfdb_key_like<KeyT>;

// 先判断对象是否接受原始值视图，避免误入解码分支。
template <typename FnT>
concept value_invocable =
 std::invocable<FnT&, std::span<const std::uint8_t>>;

// 原始值回调必须返回空类型，命中与否另由读取接口报告。
template <typename FnT>
concept value_callback =
 value_invocable<FnT> &&
 std::is_void_v<std::invoke_result_t<FnT&, std::span<const std::uint8_t>>>;

// 解码目标须为可修改的对象左值，并排除能直接消费字节的回调。
template <typename T>
concept decoded_value_sink =
 not value_invocable<std::remove_reference_t<T>> and
 std::is_lvalue_reference_v<T> and
 not std::is_const_v<std::remove_reference_t<T>> and
 std::is_object_v<std::remove_reference_t<T>>;

} // namespace ceph::libfdb::concepts

// libfdb_exception represents libfdb operation failures.
// Library-generated contract failures use this type too; application exceptions retain their type.
namespace ceph::libfdb {

/* FoundationDB key selectors navigate among stored keys. Prefer the named
 * factory functions below; arbitrary offsets are an advanced FDB feature. */
// 用参照键、是否允许相等和相对位移描述待查位置，构造时不读库。
class key_selector final
{
 // 保存参照键副本，使选择器可在输入视图失效后继续使用。
 std::string key;

 // 为真时基准取最后一个小于等于参照键的键，否则要求严格小于。
 bool or_equal;
 // 从基准按键的个数移动，零留在原位，一取紧邻后继。
 int offset;

 public:
 // 复制保留独立的键串和相同的位置参数。
 key_selector(const key_selector&) = default;
 key_selector& operator=(const key_selector&) = default;
 // 移动时连同参照键一起转交定位条件。
 key_selector(key_selector&&) noexcept = default;
 key_selector& operator=(key_selector&&) noexcept = default;

 private:
 // 仅由下列工厂组合相等条件与偏移，构造时复制视图内容。
 constexpr key_selector(std::string_view key_,
                        const bool or_equal_,
                        const int offset_)
  : key(key_),
    or_equal(or_equal_),
    offset(offset_)
 {}

 private:
 // 严格前驱不把相等键纳入基准。
 template <concepts::libfdb_key KeyT>
 friend constexpr key_selector lower(const KeyT& key);

 // 向下取界允许返回参照键本身。
 template <concepts::libfdb_key KeyT>
 friend constexpr key_selector floor(const KeyT& key);

 // 向上取界从严格前驱前进一步。
 template <concepts::libfdb_key KeyT>
 friend constexpr key_selector ceiling(const KeyT& key);

 // 严格后继要越过可能存在的相等键。
 template <concepts::libfdb_key KeyT>
 friend constexpr key_selector higher(const KeyT& key);

 // 仅事务需要将内部三项参数传给原生查键接口。
 friend class transaction;
};

// 取严格小于参照键的最后一个键，基准无需移动。
template <concepts::libfdb_key KeyT>
[[nodiscard]] constexpr key_selector lower(const KeyT& key)
{
 return key_selector(detail::as_libfdb_key_view(key), false, 0);
}

// 取小于等于参照键的最后一个键，存在同名键时选中它。
template <concepts::libfdb_key KeyT>
[[nodiscard]] constexpr key_selector floor(const KeyT& key)
{
 return key_selector(detail::as_libfdb_key_view(key), true, 0);
}

// 从严格小于的位置前进一步，得到首个大于等于参照键的键。
template <concepts::libfdb_key KeyT>
[[nodiscard]] constexpr key_selector ceiling(const KeyT& key)
{
 return key_selector(detail::as_libfdb_key_view(key), false, 1);
}

// 从允许相等的基准前进一步，得到首个严格大于参照键的键。
template <concepts::libfdb_key KeyT>
[[nodiscard]] constexpr key_selector higher(const KeyT& key)
{
 return key_selector(detail::as_libfdb_key_view(key), true, 1);
}

// Should we commit after the (possibly) mutating operation?
// 显式事务可选择本次操作后提交，或继续累积其他变更。
enum struct commit_after_op { commit, no_commit };
// 监听正常返回只区分变化和操作取消，其他错误经异常传递。
enum struct watch_event { changed, cancelled };

namespace detail {

// One stateless policy for native owners; non-final permits unique_ptr compression.
// 将不同原生资源的销毁函数绑定到各自的独占指针类型。
template <auto fn>
struct deleter
{
 // 由独占指针在释放所持句柄时调用对应的 C 接口。
 void operator()(auto *handle) const noexcept
 {
  fn(handle);
 }

};

// 独占一个异步结果，借出的键值内存依赖该结果的寿命。
struct future_value final
{
 private:
 // 销毁或替换时由独占指针释放原生结果。
 std::unique_ptr<FDBFuture, deleter<fdb_future_destroy>> future_ptr;

 public:
 // 接管 C 接口返回的指针，空值留到实际使用时检查。
 explicit future_value(FDBFuture *future_handle)
  : future_ptr(future_handle)
 {}

 public:
 // 借用可空指针供轮询和取消，调用者不取得销毁权。
 FDBFuture *raw_handle() const noexcept { return future_ptr.get(); }

 // 请求取消时不再等待结果，也不主动释放句柄。
 void cancel() noexcept
 {
  // 移走后的空句柄无事可做。
  if (auto *future = raw_handle(); nullptr != future) {
   // Cancellation may complete a callback inline, so this call remains last:
   // 取消可能同步触发回调并释放持有者，调用后不再访问成员。
   fdb_future_cancel(future);
  }
 }

 // 对必须有结果对象的操作，在进入 C 接口前检查指针。
 FDBFuture *raw_ptr_or_throw() const
 {
  // 非空仅表示句柄可用，仍须单独判断就绪和错误。
  if (auto *future = raw_handle(); nullptr != future) {
   return future;
  }

  // 将无效句柄作为本地参数错误报告。
  throw libfdb_exception(std::errc::invalid_argument, "invalid FDB pointer");
 }

};

// 复用字符串存储并保留完整字节数，包括内嵌零。
inline byte_view as_byte_view(concepts::libfdb_key_view auto key)
{
 return byte_view(reinterpret_cast<const std::uint8_t *>(key.data()), key.size());
}

} // namespace detail

// watch_handle can only be constructed by calling make_watch():
// 持有一次监听的结果，持续监听需在变化后重新登记。
class watch_handle final
{
 private:
 // 监听对象拥有结果，事务句柄无需存放在这里。
 detail::future_value watch_future;

 // 由事务把原生监听的唯一所有权移入句柄。
 explicit watch_handle(detail::future_value future)
  : watch_future(std::move(future))
 {}

 // 禁止无来源构造和复制，避免多个对象负责释放同一监听。
 watch_handle() = delete;
 watch_handle(const watch_handle&) = delete;
 watch_handle& operator=(const watch_handle&) = delete;

 public:
 // 允许把监听移交给等待方，原对象随后不再持有结果。
 watch_handle(watch_handle&&) noexcept = default;
 watch_handle& operator=(watch_handle&&) noexcept = default;

 // 轮询只判断是否结束，取消和失败也可能就绪。
 [[nodiscard]] bool ready() const noexcept
 {
  auto *future = watch_future.raw_handle();
  // 空句柄短路返回假，避免向原生接口传空指针。
  return nullptr != future && fdb_future_is_ready(future);
 }

 // 转发取消请求，实际事件由等待方检查。
 void cancel() noexcept
 {
  watch_future.cancel();
 }

 // Block until the watch reports an event:
 // 阻塞等待一次监听，区分等待失败、操作失败和正常事件。
 [[nodiscard]] watch_event wait_for_event()
 {
  // 移走后的句柄无法等待，在调用原生阻塞接口前拒绝。
  auto *future = watch_future.raw_ptr_or_throw();

  // 阻塞调用本身失败就抛出，不能据此判断键是否变化。
  if (auto block_error = fdb_future_block_until_ready(future);
      0 != block_error) {
   throw libfdb_exception(std::error_code(block_error, ::ceph::libfdb::fdb_error_category()));
  }

  // 已就绪后仍需读取监听操作自身的错误码。
  switch (const auto error = fdb_future_get_error(future))
   {
    // 其他原生错误保留类别和数值，包括独立的 watch_cancelled。
    default: throw libfdb_exception(std::error_code(error, ::ceph::libfdb::fdb_error_category()));

    // 成功只报告发生变化，调用者需另行读取新值。
    case 0:
          return watch_event::changed;

    // 只有 operation_cancelled 被折叠为可正常返回的取消事件。
    case std::to_underlying(fdb_error_code::operation_cancelled):
          return watch_event::cancelled;
   }
 }

 // 将停止请求接入同一监听，最终以原生结果区分变化和取消。
 [[nodiscard]] watch_event wait_for_event(std::stop_token stop_token)
 {
  // 回调只在本次等待期间登记，若已请求停止则注册时即可触发。
  std::stop_callback cancel_watch_on_stop(stop_token, [this] {
   cancel();
  });

  // 复用无令牌路径，返回或抛出时局部回调自动注销。
  return wait_for_event();
 }

 // Block until the watched key changes:
 // 只允许变化正常返回，取消按原生错误抛给调用方。
 void wait()
 {
  // 把事件形式的取消重新转换为异常。
  if (watch_event::cancelled == wait_for_event()) {
   throw libfdb_exception(fdb_error_code::operation_cancelled);
  }
 }

 // 带令牌的等待同样要求成功观察到变化。
 void wait(std::stop_token stop_token)
 {
  // 停止请求若最终导致取消，就向上抛出取消错误。
  if (watch_event::cancelled == wait_for_event(stop_token)) {
   throw libfdb_exception(fdb_error_code::operation_cancelled);
  }
 }

 private:
 // 事务负责把新建监听的结果交给私有构造函数。
 friend class transaction;
};

namespace detail {

// 对自定义键先取得编码视图，再借用其中的字节。
inline byte_view as_byte_view(const concepts::libfdb_key auto& key)
requires (!concepts::libfdb_key_view<decltype(key)>)
{
 return as_byte_view(as_libfdb_key_view(key));
}

} // namespace ceph::libfdb::detail

// 版本戳副本共享提交输出，提交方可在登记之后统一填入结果。
struct versionstamp final
{
 // FoundationDB versionstamps are 10 bytes: 8 bytes of committed
 // database version followed by 2 bytes of transaction batch order.
 // 固定十字节中前八字节为数据库版本，后两字节区分同批事务。
 using versionstamp_data_t = std::array<std::uint8_t, 10>;

 private:
 // 将结果和登记关系放在同一对象中，复制版本戳时两者保持一致。
 struct result_state final
 {
  // 空状态表示未解析，另外两种状态分别保存成功字节和失败原因。
  std::variant<std::monostate, versionstamp_data_t, std::error_code> value;

  // 仅用事务地址标识谁有权完成输出，解除登记时清空。
  const transaction *owner = nullptr;
 };

 // 每个新戳分配独立状态，后续副本共同观察该状态。
 std::shared_ptr<result_state> result = std::make_shared<result_state>();

 // 从读取结果填入已有戳时需防止覆盖事务正在等待的输出。
 void store_result(const std::span<const std::uint8_t> versionstamp_result);

 public:
 // 只有成功解析为十字节的状态才可直接取值。
 bool has_value() const noexcept
 {
  // 移走后的空指针和错误结果都返回假。
  return result and std::holds_alternative<versionstamp_data_t>(result->value);
 }

 // 就绪包含成功与失败，不能代替取值检查。
 bool is_ready() const noexcept
 {
  // 共享状态存在且已离开初始空状态才算完成。
  return result and not std::holds_alternative<std::monostate>(result->value);
 }

 // 借用成功结果或返回记录的错误，未完成时仍属调用时机错误。
 auto resolved_bytes(with_result_t) const&
  -> std::expected<std::span<const std::uint8_t, 10>, std::error_code>
 {
  // 未登记完成或对象已被移走时，没有可交付的结果。
  if (not is_ready()) {
   throw libfdb_exception(std::errc::invalid_argument, "attempt to access unresolved version stamp");
  }

  // 已记录失败时保留原错误类别，交给调用方检查。
  if (const auto *error = std::get_if<std::error_code>(&result->value)) {
   return std::unexpected(*error);
  }

  // 固定长度视图引用共享状态内部的数组。
  return std::span<const std::uint8_t, 10>(std::get<versionstamp_data_t>(result->value));
 }

 // 无标签重载以异常报告失败，成功时返回数组引用。
 const versionstamp_data_t& resolved_bytes() const&
 {
  // 先走同一就绪检查，再把返回的错误提升为异常。
  if (const auto bytes = resolved_bytes(with_result); not bytes) {
   throw libfdb_exception(bytes.error());
  }

  return std::get<versionstamp_data_t>(result->value);
 }

 // 禁止从临时版本戳借用数组或视图，避免最后一个持有者随即销毁。
 const versionstamp_data_t& resolved_bytes() const&& = delete;
 auto resolved_bytes(with_result_t) const&&
  -> std::expected<std::span<const std::uint8_t, 10>, std::error_code> = delete;

 // Versionstamps become orderable only after commit resolution.
 // 比较实际解析字节，任一端未成功解析都会抛出。
 bool operator==(const versionstamp& rhs) const
 {
  return resolved_bytes() == rhs.resolved_bytes();
 }

 // 按版本在前、批内顺序在后的字节排列比较。
 auto operator<=>(const versionstamp& rhs) const
 {
  return resolved_bytes() <=> rhs.resolved_bytes();
 }

 private:
 // 事务管理登记关系并完成所有共享输出。
 friend class transaction;
 // 提交尝试需要访问版本戳内部的结果表示。
 friend class detail::commit_attempt;
 // 只授权对应的转换重载写入读取到的戳。
 friend void ::ceph::libfdb::from::convert(const std::span<const std::uint8_t>&,
                                         ::ceph::libfdb::versionstamp&);
};

// versioned_bytes can only be constructed by calling versioned():
// It carries data in transaction-correct version stamp encoding:
// 将含占位符的变更参数与接收提交结果的版本戳配对。
struct versioned_bytes final
{
 private:
 // 缓冲区含前缀、十字节占位、后缀和末尾偏移。
 std::vector<std::uint8_t> encoding_buffer;
 // 提交时通过此副本把结果传回原持有者。
 versionstamp stamp;

 // 一并接管编码与输出，供事务选择替换键或值中的占位符。
 versioned_bytes(std::vector<std::uint8_t> buffer, versionstamp version)
  : encoding_buffer(std::move(buffer)),
    stamp(std::move(version))
 {}

 public:
 // 禁止生成缺少占位编码的默认对象。
 versioned_bytes() = delete;

 // 复制时编码独立而戳状态共享，移动时两者一并转交。
 versioned_bytes(const versioned_bytes&) = default;
 versioned_bytes(versioned_bytes&&) noexcept = default;

 // 赋值同时替换变更字节和对应的结果引用。
 versioned_bytes& operator=(const versioned_bytes&) = default;
 versioned_bytes& operator=(versioned_bytes&&) noexcept = default;

 private:
 // 事务读取私有编码并登记配套的输出。
 friend class transaction;

 // 单前缀入口把占位符放在有效内容末尾。
 template <concepts::stringview_convertible PrefixT>
 friend versioned_bytes versioned(const PrefixT& prefix, versionstamp stamp);

 // 双段入口允许在占位符之后保留后缀。
 template <concepts::stringview_convertible PrefixT, concepts::stringview_convertible SuffixT>
 friend versioned_bytes versioned(const PrefixT& prefix, const SuffixT& suffix, versionstamp stamp);
};

namespace detail {

// 按整数原宽度生成小端字节，用于原生选项和版本戳偏移。
constexpr auto little_endian_bytes(std::integral auto value) noexcept
{
 // 只接受可明确判定为大端或小端的主机布局。
 static_assert(std::endian::little == std::endian::native or
               std::endian::big == std::endian::native);

 // 大端主机先交换字节，小端主机直接保留原值。
 if constexpr (std::endian::big == std::endian::native) {
  value = std::byteswap(value);
 }

 // 按对象表示取出全部字节，不做数值截断。
 return std::bit_cast<std::array<std::uint8_t, sizeof value>>(value);
}

// 为原生带版本戳变更准备占位区及其定位信息。
inline std::vector<std::uint8_t> make_versioned_encoding(std::string_view prefix, std::string_view suffix)
{
 // 从结果类型取得占位宽度，保持编码和回填长度一致。
 constexpr auto versionstamp_byte_count = std::tuple_size_v<versionstamp::versionstamp_data_t>;

 std::vector<std::uint8_t> out;
 // 容量还需包含末尾四字节的偏移字段。
 out.reserve(prefix.size() + versionstamp_byte_count + suffix.size() + sizeof(std::uint32_t));

 // 先写前缀，使当前字节数恰好等于占位起点。
 std::ranges::copy(prefix, std::back_inserter(out));

 // 超出无符号四字节范围时拒绝编码，避免偏移截断。
 if (not std::in_range<std::uint32_t>(out.size())) {
  throw libfdb_exception(std::errc::invalid_argument, "version-stamped prefix is too large");
 }

 // 记录相对缓冲区开头的字节偏移，再扩展占位区。
 const auto versionstamp_offset = static_cast<std::uint32_t>(out.size());
 out.resize(out.size() + versionstamp_byte_count);

 // 后缀放在占位区之后，替换版本戳时保留它。
 std::ranges::copy(suffix, std::back_inserter(out));

 // FDB expects a little-endian uint32 offset to the 10-byte placeholder:
 // 把小端偏移放在参数末尾，供原生变更定位待替换的十字节。
 std::ranges::copy(little_endian_bytes(versionstamp_offset),
                   std::back_inserter(out));

 return out;
}

} // namespace detail

// 用两段输入夹住待回填位置，并携带共享结果。
template <concepts::stringview_convertible PrefixT, concepts::stringview_convertible SuffixT>
versioned_bytes versioned(const PrefixT& prefix, const SuffixT& suffix, versionstamp stamp)
{
 return versioned_bytes {
  // 编码只复制前后缀和预留空间，此时尚无提交版本。
  detail::make_versioned_encoding(std::string_view(prefix), std::string_view(suffix)),
  std::move(stamp)
 };
}

// 不带后缀时沿用同一布局，偏移字段紧跟占位区。
template <concepts::stringview_convertible PrefixT>
versioned_bytes versioned(const PrefixT& prefix, versionstamp stamp)
{
 return versioned(prefix, std::string_view {}, std::move(stamp));
}

// 从已有字节解析版本戳，重复写入仅允许结果完全相同。
inline void versionstamp::store_result(const std::span<const std::uint8_t> versionstamp_result)
{
 // Make sure we don't overwrite stamps with pending output or a recorded failure.
 // A nonnull owner means there's pending transaction output:
 // 拒绝空对象、仍由事务登记的输出以及已经记录失败的输出。
 if (not result or nullptr != result->owner or (is_ready() and not has_value())) {
  throw libfdb_exception(std::errc::invalid_argument,
    "attempt to overwrite registered or failed version stamp output");
 }

 // 长度必须恰好等于固定数组大小，避免截断或部分填充。
 if (versionstamp_result.size() != std::tuple_size_v<versionstamp_data_t>) {
  throw libfdb_exception(std::errc::invalid_argument, "invalid version stamp size");
 }

 versionstamp_data_t result_value;
 // 在输入失效前复制到本地数组，以便保存或逐字节核对。
 std::ranges::copy(versionstamp_result, std::begin(result_value));

 // 首次成功解析时直接发布到共享状态。
 if (not has_value()) {
  result->value.emplace<versionstamp_data_t>(result_value);
  return;
 }

 // 已有结果只允许幂等重放，值不一致时保留原值并报错。
 if (std::get<versionstamp_data_t>(result->value) != result_value) {
  throw libfdb_exception(std::errc::invalid_argument, "attempt to overwrite resolved version stamp");
 }
}

} // namespace ceph::libfdb

// 查询层的区间定义就绪后才能按端点开闭规则转换范围。
#include "query.h"

namespace ceph::libfdb {

// Helpers for selectors:
namespace detail {

// ...i.e. the next FoundationDB key (lexicographical match):
// 在键尾补零得到字节序上的紧邻后继，无需查询库中实际存在的键。
inline std::string key_after(std::string_view key)
{
 return std::string(key) + '\0';
}

// 将端点统一为原生范围操作需要的左闭右开形式。
inline select as_half_open_select(const select& selection)
{
 auto half_open = select {
  // 开左端向后移一个字节序位置，精确排除原起点。
  selection.begin_inclusive ? selection.begin_key : key_after(selection.begin_key),
  // 闭右端向后移以保留原终点，不会连带纳入其更长扩展键。
  selection.end_inclusive ? key_after(selection.end_key) : selection.end_key
 };

 // 仅变换边界，保留原查询携带的选项。
 half_open.options = selection.options;

 return half_open;
}

} // namespace detail

// Flag-only options are indicated with an explicit option_flag, as they have
// no actual value:
// 无参数选项单独建模，使其与数值零区分开。
struct option_flag_t final {};
// 调用方用此常量声明只需启用的选项。
inline constexpr option_flag_t option_flag;

// 保存选项的实际类型以决定后续是否需要小端转换。
using option_value = std::variant<option_flag_t, std::int64_t, std::string, std::vector<std::uint8_t>>;

// i.e. option /code/ to the value of the option itself (e.g. FDB_FOO, 42):
// 配置按选项码索引，同一码在表中对应一个值。
template <typename OptionCodeT>
using option_map = flat_map<OptionCodeT, option_value>; 

// 网络级选项在进程首次初始化时应用。
using network_options = option_map<FDBNetworkOption>;
// 数据库级选项绑定到新建的数据库句柄。
using database_options = option_map<FDBDatabaseOption>;
// 事务级选项随事务保存，供重放时恢复。
using transaction_options = option_map<FDBTransactionOption>;

// Caller-supplied database sources are tagged so paths and connection strings
// cannot be confused:
// 用构造参数类型区分集群文件路径和直接连接串。
struct connection_source final
{
 private:
 // 来源标签决定数据库构造时选用哪个原生入口。
 enum struct source_kind {
  cluster_file,
  connection_string
 };

 // 保存来源类别，避免靠字符串内容猜测路径。
 source_kind kind;
 // 自持文本，保证调用原生构造函数时字符指针仍有效。
 std::string value;

 public:
 // 文件系统路径明确选择集群文件入口。
 explicit connection_source(std::filesystem::path path)
  : kind(source_kind::cluster_file),
    value(path.string())
 {
  // 显式传入空路径会报错，默认来源需走无来源的数据库构造。
  if (std::empty(value)) {
   throw libfdb_exception(std::errc::invalid_argument,
     "connection_source requires non-empty cluster file path");
  }
 }

 // 字符串直接作为连接串保存，即使内容看起来像文件路径。
 explicit connection_source(std::string value_)
  : kind(source_kind::connection_string),
    value(std::move(value_))
 {
  // 缺少连接内容时在进入原生客户端前拒绝。
  if (std::empty(value)) {
   throw libfdb_exception(std::errc::invalid_argument,
     "connection_source requires non-empty connection string");
  }
 }

 // 复制视图内容，避免来源对象依赖外部存储。
 explicit connection_source(const std::string_view value_)
  : connection_source(std::string(value_))
 {}

 // 空字符指针先转为空视图，再由连接串构造统一拒绝。
 explicit connection_source(const char *value_)
  : connection_source(value_ ? std::string_view(value_) : std::string_view())
 {}

 // 直接传空指针字面量时在编译期拒绝。
 connection_source(std::nullptr_t) = delete;

 private:
 // 由数据库读取标签与文本并配对创建函数。
 friend class database;
};

namespace detail {

// 将输入长度收窄为原生接口要求的有符号整数。
constexpr int checked_fdb_size(const std::size_t size)
{
 // 超过可表示范围时先抛错，避免把截断长度传给客户端。
 if (not std::in_range<int>(size)) {
  throw libfdb_exception(std::errc::value_too_large, "value is too large for the FoundationDB C API");
 }

 return static_cast<int>(size);
}

// 将原生返回的有符号数量转换为容器长度。
constexpr std::size_t checked_result_size(const int size)
{
 // 负值属于无效结果，不能转换为巨大的无符号长度。
 if (0 > size) {
  throw libfdb_exception(libfdb_error_code::invalid_result,
                         "FoundationDB returned a negative result size");
 }

 return static_cast<std::size_t>(size);
}

// FoundationDB returns arrays as a pointer and signed element count:
// 为结果数组建立只读视图，计数单位为元素。
template <typename T>
constexpr std::span<const T> result_span(const T *data, const int count)
{
 // 先检查数量符号，再校验指针与数量的组合。
 const auto size = checked_result_size(count);

 // 仅在元素数为零时允许返回空指针。
 if (0 != size and nullptr == data) {
  throw libfdb_exception(libfdb_error_code::invalid_result,
                         "FoundationDB returned a NULL result buffer");
 }

 // 视图不复制元素，使用期间须保留结果所有者。
 return {data, size};
}

// FoundationDB's C interface represents every byte range as a pointer and a
// checked int length:
// 将借用地址和通过范围检查的长度一起传给 C 接口。
struct fdb_bytes final
{
 // 指向调用方的原始数据，结构体不负责释放。
 const std::uint8_t *data;
 // 长度单位为字节，不额外计入字符串结束符。
 int length;
};

// 从字节视图构造原生参数，统一检查长度上限。
constexpr fdb_bytes as_fdb_bytes(const byte_view bytes)
{
 return {
  .data = bytes.data(),
  .length = checked_fdb_size(bytes.size())
 };
}

// 先取得键的原始编码，再复用字节长度检查。
inline fdb_bytes as_fdb_bytes(const concepts::libfdb_key auto& key)
{
 return as_fdb_bytes(as_byte_view(key));
}

// 字节缓冲区和普通结果数组共用指针与计数校验。
constexpr byte_view result_bytes(const std::uint8_t *data, const int length)
{
 return result_span(data, length);
}

// 把只读字节视作字符序列，保留其中的零。
inline std::string_view as_string_view(const byte_view bytes) noexcept
{
 // 空输入直接返回空视图，不要求存在可解引用的地址。
 if (bytes.empty()) {
  return {};
 }

 return std::string_view(
  reinterpret_cast<const char *>(bytes.data()), bytes.size());
}

// 读取单键或键值行中的键，视图仍依赖原生结果。
inline std::string_view key_view(const auto& result)
{
 return as_string_view(result_bytes(result.key, result.key_length));
}

// 按值字段自己的长度借用数据，留给解码器解释。
inline byte_view value_view(const FDBKeyValue& pair)
{
 return result_bytes(pair.value, pair.value_length);
}

// 从就绪结果提取有符号版本或大小，退出时释放结果。
[[nodiscard]] inline std::int64_t extract_int64(future_value result_owner)
{
 std::int64_t value = 0;

 // 提取接口另有错误码，失败时不能把初始化的零当作结果。
 if (const auto ec =
       fdb_future_get_int64(result_owner.raw_ptr_or_throw(), &value);
     0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 return value;
}

// 以原生无符号接口提取完整的六十四位数。
[[nodiscard]] inline std::uint64_t extract_uint64(future_value result_owner)
{
 std::uint64_t value = 0;

 // 即使等待成功也要检查提取是否成功。
 if (const auto ec =
       fdb_future_get_uint64(result_owner.raw_ptr_or_throw(), &value);
     0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 return value;
}

// 消费原生字节串结果，返回不依赖异步句柄的副本。
[[nodiscard]] inline std::string extract_byte_string(future_value result_owner)
{
 const std::uint8_t *data = nullptr;
 int size = 0;

 // 只有取键成功后才可使用输出地址和长度。
 if (const auto ec =
       fdb_future_get_key(result_owner.raw_ptr_or_throw(), &data, &size);
     0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 // 校验返回范围并在销毁结果前按长度复制。
 return std::string(as_string_view(result_bytes(data, size)));
}

// 二进制选项直接借用数组，不改变字节排列。
inline byte_view option_bytes(const std::vector<std::uint8_t>& value) noexcept
{
 return value;
}

// 字符串选项按实际长度传递，不附加结束符。
inline byte_view option_bytes(const std::string& value) noexcept
{
 return as_byte_view(std::string_view(value));
}

// 无参数标志以空指针和零长度传给设置接口。
inline byte_view option_bytes(const option_flag_t&) noexcept
{
 return {};
}

// 整数选项统一编码成八字节小端值。
inline auto apply_option_value(auto& set_option,
                               const auto code,
                               const std::int64_t value)
{
 // 将字节数组保留到设置调用返回，避免传入临时存储的地址。
 const auto bytes = little_endian_bytes(value);
 const auto input = as_fdb_bytes(byte_view(bytes));

 // 把原生错误码交给外层统一关联选项编号。
 return std::invoke(set_option, code, input.data, input.length);
}

// 非整数选项按标志、字符串或字节数组的各自规则取视图。
template <typename ValueT>
requires (not std::same_as<std::int64_t, std::remove_cvref_t<ValueT>>)
inline auto apply_option_value(auto& set_option,
                               const auto code,
                               const ValueT& value)
{
 // 在调用选项接口前检查字节数可由原生长度表示。
 const auto input = as_fdb_bytes(option_bytes(value));

 // 设置函数由调用方绑定到当前网络、数据库或事务。
 return std::invoke(set_option, code, input.data, input.length);
}

// 逐项应用配置，首次失败即停止，已设置的项在此处不回滚。
inline void apply_options(auto&& option_map, auto&& set_option)
{
 // 每轮取出一个选项码及其带类型的值。
 std::ranges::for_each(option_map, [&set_option](const auto& option) {
    // 固定本轮的编号，再按实际值类型选择编码重载。
    const auto apply = [&set_option, code = option.first](const auto& value) {
      return apply_option_value(set_option, code, value);
    };

    // 非零结果附带失败的选项编号抛出，保留原生错误类别。
    if (const auto ec = std::visit(apply, option.second); 0 != ec) {
      throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()),
                             fmt::format("while setting option {}",
                                         std::to_underlying(option.first)));
    }
  });
}

// FoundationDB retains only these transaction options across on_error():
// 判断原生错误恢复后哪些事务选项仍有效。
constexpr bool transaction_option_is_persistent(const FDBTransactionOption option) noexcept
{
 switch (option) {
   // 未列出的选项一律由重放准备阶段重新应用。
   default:
          return false;

   // 超时、重试限制、最大重试延迟及授权令牌由原生客户端保留。
   case FDB_TR_OPTION_TIMEOUT:
   case FDB_TR_OPTION_RETRY_LIMIT:
   case FDB_TR_OPTION_MAX_RETRY_DELAY:
   case FDB_TR_OPTION_AUTHORIZATION_TOKEN:
          return true;
 }
}

// The global DB state and management thread:
// 所有数据库共享进程级网络，关闭须由应用在使用结束后协调。
namespace database_system {
// 记录网络线程已启动且尚未完成关闭，不用于探测线程健康。
inline bool was_initialized = false;
// 关闭后保留终止标记，拒绝后续数据库创建。
inline bool was_shutdown = false;

// 仅串行化首次网络初始化，不保护与关闭并发的访问。
inline std::once_flag fdb_was_initialized;

// 后台线程运行客户端网络循环，关闭时由调用方等待退出。
inline std::jthread fdb_network_thread;

// 网络线程写入退出码，关闭方在线程汇合后读取。
inline fdb_error_t fdb_network_error = 0;

// 按选择版本、配置网络、建立网络和启动线程的顺序初始化。
inline void initialize_fdb(const network_options& options)
{
 // This must be called before ANY other API function-- the structure
 // of fdb_database_system accomplishes this:
 // 版本选择失败立即中止，后续调用依赖已选定的接口版本。
 if (const auto ec = fdb_select_api_version(FDB_API_VERSION); 0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 // Zero or more calls to this may now be made:
 // 在网络建立前应用首个成功初始化调用所传的网络选项。
 apply_options(options, fdb_network_set_option);

 // This must be called before any other API function (besides >= 0 calls to fdb_network_set_option()):
 // 网络设置失败时不启动运行循环。
 if (const auto ec = fdb_setup_network(); 0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 // Launch network thread:
 // 清除退出码后再把运行循环交给后台线程。
 fdb_network_error = 0;
 fdb_network_thread = std::jthread {[] {
  // 原生循环退出才产生结果，启动方不会在此等待网络结束。
  fdb_network_error = fdb_run_network();
 }};

 // Okie-dokie, we're all set (distinct from fdb_was_initialized):
 // 线程创建成功后才发布初始化标记。
 was_initialized = true;
 was_shutdown = false;
}

// 读取本地生命周期标记，不向集群发起探测。
inline bool initialized() noexcept { return was_initialized; }

// 在应用停止使用客户端后关闭全局网络并回收线程。
inline void shutdown_fdb()
{
 // 未启动或已经关闭时无需重复停止。
 if (not initialized() or was_shutdown) {
   return;
 }

 // 先请求原生循环退出，即使返回错误也继续执行线程收尾。
 const auto stop_error = fdb_stop_network();

 // 仅对可汇合线程等待退出，使其写入的退出码对当前线程可见。
 if (fdb_network_thread.joinable()) {
  fdb_network_thread.join();
 }

 // 报错之前先记录终止状态，后续关闭调用可以直接返回。
 was_shutdown = true;
 was_initialized = false;

 // 停止调用失败时优先报告该错误。
 if (0 != stop_error) {
  throw libfdb_exception(std::error_code(stop_error, ::ceph::libfdb::fdb_error_category()));
 }

 // 停止成功后仍检查后台循环自身的退出错误。
 if (0 != fdb_network_error) {
  throw libfdb_exception(std::error_code(fdb_network_error, ::ceph::libfdb::fdb_error_category()));
 }
}

} // namespace database_system

} // namespace ceph::libfdb::detail

// 独占一个数据库句柄，多个实例共享进程级网络。
class database final
{
 private:
 // 文件路径与连接串创建函数共用同一调用签名。
 using create_db_fn_t = decltype(&fdb_create_database);

 // 最后一个数据库所有者释放时销毁原生数据库，网络另行关闭。
 std::unique_ptr<FDBDatabase, detail::deleter<fdb_database_destroy>> db_handle;

 // 在全局网络就绪后按指定来源打开独立数据库。
 static FDBDatabase *create_database_ptr(const char *source,
                                         const create_db_fn_t create_db_fn,
                                         const network_options& network_opts)
 {
  // 并发创建只执行一次成功初始化，后续网络选项不会重复应用。
  std::call_once(detail::database_system::fdb_was_initialized,
                 detail::database_system::initialize_fdb,
                 network_opts);

  // 关闭不会重置一次性标记，必须显式拒绝再次打开。
  if (detail::database_system::was_shutdown) {
   throw libfdb_exception(libfdb_error_code::client_shutdown);
  }

  FDBDatabase *database = nullptr;

  // 调用来源对应的创建函数，失败保持原生错误码。
  if (const auto ec = create_db_fn(source, &database); 0 != ec) {
   throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
  }

  // 将新指针交给数据库成员接管。
  return database;
 }

 // 先把句柄交给独占指针，随后设置选项失败也能自动释放。
 database(const char *source,
          const create_db_fn_t create_db_fn,
          const ::ceph::libfdb::database_options& db_opts,
          const network_options& network_opts)
  : db_handle(create_database_ptr(source, create_db_fn, network_opts))
 {
  // 数据库选项只作用于本次创建的句柄。
  detail::apply_options(
    db_opts,
    [handle = raw_handle()](auto option_code, auto data, auto size) {
      // 每项设置结果返回给统一的错误检查逻辑。
      return fdb_database_set_option(handle, option_code, data, size);
    });
 }

 // 为新事务申请独立的原生事务句柄。
 FDBTransaction *create_transaction()
 {
  FDBTransaction *txn = nullptr;

  // 创建失败立即抛出，阻止后续事务选项应用。
  if (const auto ec = fdb_database_create_transaction(raw_handle(), &txn);
      0 != ec) {
   throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
  }

  // 成功后由事务的独占指针负责销毁。
  return txn;
 }

 public:
 // 由来源标签选择集群文件或直接连接串入口。
 database(connection_source source,
          const ::ceph::libfdb::database_options& db_opts,
          const network_options& network_opts)
  : database(source.value.c_str(),
             connection_source::source_kind::cluster_file == source.kind
              ? fdb_create_database
              : fdb_create_database_from_connection_string,
             db_opts,
             network_opts)
 {}

 // 显式来源也可只传数据库选项，网络选项表默认为空。
 database(connection_source source, const ::ceph::libfdb::database_options& db_opts)
  : database(std::move(source), db_opts, {})
 {}

 // 未指定来源时传空路径指针，让客户端选择默认集群文件。
 database(const ::ceph::libfdb::database_options& db_opts, const ::ceph::libfdb::network_options& net_opts)
  : database(nullptr, fdb_create_database, db_opts, net_opts)
 {}

 // 仅配置数据库时沿用默认来源和空网络选项。
 database(const ::ceph::libfdb::database_options& db_opts)
  : database(db_opts, {})
 {}

 // 默认构造不覆盖任何网络或数据库选项。
 database()
  : database(database_options {}, network_options {})
 {}

 // 布尔值仅反映是否持有原生句柄。
 explicit operator bool() const noexcept { return nullptr != raw_handle(); }

 // 借出原生指针，不移交销毁责任。
 FDBDatabase *raw_handle() const noexcept { return db_handle.get(); }

 // FDB client-network load: zero is idle; one or greater is saturated.
 [[nodiscard]] double client_network_load() const
 {
  return fdb_database_get_main_thread_busyness(raw_handle());
 }

 [[nodiscard]] std::uint64_t server_protocol(const std::uint64_t expected_version = 0) const
 {
  return detail::extract_uint64(
           detail::block_until_ready(
            detail::future_value(
             fdb_database_get_server_protocol(raw_handle(), expected_version))));
 }

 [[nodiscard]] std::string client_status_json() const
 {
  return detail::extract_byte_string(
           detail::block_until_ready(
            detail::future_value(fdb_database_get_client_status(raw_handle()))));
 }

 void reboot_worker(std::string_view address, const bool check, const int duration) const
 {
  const auto address_bytes = detail::as_fdb_bytes(address);

  detail::block_until_ready(
   detail::future_value(
    fdb_database_reboot_worker(raw_handle(),
                               address_bytes.data,
                               address_bytes.length,
                               true == check,
                               duration)));
 }

 void force_recovery_with_data_loss(std::string_view dcid) const
 {
  const auto dcid_bytes = detail::as_fdb_bytes(dcid);

  detail::block_until_ready(
   detail::future_value(
    fdb_database_force_recovery_with_data_loss(raw_handle(),
                                               dcid_bytes.data,
                                               dcid_bytes.length)));
 }

 void create_snapshot(std::string_view uid, std::string_view snap_command) const
 {
  const auto uid_bytes = detail::as_fdb_bytes(uid);
  const auto snap_command_bytes = detail::as_fdb_bytes(snap_command);

  detail::block_until_ready(
   detail::future_value(
    fdb_database_create_snapshot(raw_handle(),
                                 uid_bytes.data,
                                 uid_bytes.length,
                                 snap_command_bytes.data,
                                 snap_command_bytes.length)));
 }

 private:
 // 事务可通过私有入口从当前数据库申请原生句柄。
 friend transaction;
};

namespace detail {

// 返回可借用的数据库引用，调用方须维持共享句柄寿命。
[[nodiscard]] inline ::ceph::libfdb::database& database_or_throw(const ::ceph::libfdb::database_handle& dbh)
{
 // 先检查共享指针，再检查数据库内部的原生句柄。
 if (dbh and *dbh) {
  return *dbh;
 }

 // 两种缺失都归为本地参数错误。
 throw libfdb_exception(std::errc::invalid_argument, "invalid database handle");
}

} // namespace detail

// 管理一个原生事务及各次尝试之间必须保留的选项和输出登记。
class transaction final
{
 // 提交或恢复期间为非活动态，只有提交结果成功才进入已提交态。
 enum struct state_t { active, inactive, committed };

 // 持有数据库直至原生事务销毁之后。
 database_handle dbh;
 // 原生事务只由此成员释放，重放仍使用同一原生句柄。
 std::unique_ptr<FDBTransaction, detail::deleter<fdb_transaction_destroy>> txn_handle;

 // 缓存初始配置，以便重置后补回未保留的选项。
 transaction_options options;
 // 保存本次尝试登记的共享输出，完成或放弃时统一通知。
 std::vector<versionstamp> version_stamps;

 // 新事务可立即登记版本戳或发起提交。
 state_t state = state_t::active;

 // 在成员初始化期间校验数据库共享指针。
 static database_handle require_database(database_handle dbh)
 {
  // 空指针无法用于创建原生事务，先报参数错误。
  if (not dbh) {
   throw libfdb_exception(std::errc::invalid_argument, "transaction requires a database handle");
  }

  return dbh;
 }

 // State guards provide consistent handling without repetition:
 // 版本戳登记和发起提交都要求本轮仍处于活动态。
 void require_active(const std::string_view operation) const
 {
  // 状态不符或缺失句柄时带上操作名报错。
  if (state_t::active != state || nullptr == raw_handle()) {
   throw libfdb_exception(std::errc::invalid_argument,
     fmt::format("{} requires active transaction", operation));
  }
 }

 // 读取已提交版本前先确认本地已观察到提交成功。
 void require_committed(const std::string_view operation) const
 {
  // 尚未确认提交或原生句柄失效时拒绝读取。
  if (state_t::committed != state || nullptr == raw_handle()) {
   throw libfdb_exception(std::errc::invalid_argument,
     fmt::format("{} requires committed transaction", operation));
  }
 }

 // 原生错误恢复完成后补回会丢失的事务选项。
 void restore_options()
 {
  // 从缓存配置中筛出需要重设的条目。
  auto nonpersistent = options | std::views::filter([](const auto& option) {
   // 排除重置后仍然有效的选项，保留原生重试限制。
   return not detail::transaction_option_is_persistent(option.first);
  });

  // 逐项重设，任何失败都会阻止事务重新进入活动态。
  detail::apply_options(nonpersistent,
   [handle = raw_handle()](auto option, auto data, auto size) {
    // 选项仍应用在重置过的原生事务上。
    return fdb_transaction_set_option(handle, option, data, size);
   });
 }

 // 用同一版本戳或错误结束本轮所有登记。
 template <typename ResultT>
 void finish_version_stamps(const ResultT& completion) noexcept
 {
  // 遍历登记副本，写入共享状态使外部持有者也能看到完成。
  for (auto& stamp : version_stamps) {
   // 仅填充尚未完成的输出，避免覆盖已有结果。
   if (not stamp.is_ready()) {
    stamp.result->value.emplace<ResultT>(completion);
   }

   // 即使已有结果也解除归属，避免留下事务地址。
   stamp.result->owner = nullptr;
  }

  // 移除本轮引用，下一轮需要重新登记。
  version_stamps.clear();
 }

 // 启动原生错误恢复，返回的异步结果决定能否继续重放。
 detail::future_value reset_for_replay(const fdb_error_t error)
 {
  // 已确认提交的事务不能重放，缺失句柄也无法调用原生恢复。
  if (state_t::committed == state or nullptr == raw_handle()) {
   throw libfdb_exception(std::errc::invalid_argument,
     "reset_for_replay() requires an uncommitted transaction");
  }

  // 先用本轮错误结束旧输出，避免把下一轮结果误发给旧登记。
  finish_version_stamps(std::error_code(error, ::ceph::libfdb::fdb_error_category()));
  // 恢复等待期间禁止再次提交。
  state = state_t::inactive;

  // 将错误交给原生客户端判断是否重置以及等待多久。
  return detail::future_value(fdb_transaction_on_error(raw_handle(), error));
 }

 // 单键读以布尔值报告命中，仅命中时向回调借出值。
 bool get_single_value_from_transaction(
  detail::byte_view key,
  concepts::value_callback auto&& write_output_fn,
  read_mode mode);

 public:
 // 未显式配置时使用空事务选项表。
 transaction(database_handle database)
  : transaction(std::move(database), transaction_options {})
 {}

 // 先保留数据库，再创建原生事务并接管配置。
 transaction(database_handle database, transaction_options opts)
  : dbh(require_database(std::move(database))),
    txn_handle(dbh->create_transaction()),
    options(std::move(opts))
 {
  // 首次创建应用全部选项，重放时才按持久性筛选。
  detail::apply_options(options,
    [handle = raw_handle()](auto option, auto data, auto size) {
      // 将每个设置结果交给外层检查，构造失败由成员释放句柄。
      return fdb_transaction_set_option(handle, option, data, size);
    });
 }

 // 事务销毁时结束仍由它负责的版本戳输出。
 ~transaction()
 {
  // 仍有登记说明输出尚未清理，用通用取消错误通知持有者。
  if (not std::empty(version_stamps)) {
   finish_version_stamps(std::make_error_code(std::errc::operation_canceled));
  }
 }

 // 句柄完整性不代表事务仍处于活动态。
 explicit operator bool() const noexcept { return dbh and nullptr != raw_handle(); }

 // 借用原生指针，事务本身继续负责释放。
 FDBTransaction *raw_handle() const noexcept { return txn_handle.get(); }

 private:
 // 把已编码的键值加入当前事务，此处不等待提交。
 void set(detail::byte_view key, detail::byte_view value)
 {
  // 两个长度都要先检查，任一超限就不登记写入。
  const auto key_bytes = detail::as_fdb_bytes(key);
  const auto value_bytes = detail::as_fdb_bytes(value);

  // 原生设置调用只接收本轮变更，提交结果由后续异步请求报告。
  fdb_transaction_set(raw_handle(),
                      key_bytes.data, key_bytes.length,
                      value_bytes.data, value_bytes.length);
 }

 // 登记由变更类型指定的原子操作，参数按该类型的格式解释。
 void atomic_op(detail::byte_view key,
                detail::byte_view param,
                const FDBMutationType type)
 {
  // 分别校验目标键和操作数的字节数。
  const auto key_bytes = detail::as_fdb_bytes(key);
  const auto param_bytes = detail::as_fdb_bytes(param);

  // 将操作数与类型一同交给原生事务，无需在这里读出旧值。
  fdb_transaction_atomic_op(raw_handle(),
                            key_bytes.data, key_bytes.length,
                            param_bytes.data, param_bytes.length,
                            type);
 }

 // 为本轮提交登记共享版本戳，同一输出只登记一次。
 void mark_version(const versionstamp& stamp)
 {
  // 提交开始后不再接受新的输出登记。
  require_active("version stamp registration");

  // 拒绝移走后的空状态和已有成功结果的戳。
  if (not stamp.result or stamp.has_value()) {
   throw libfdb_exception(std::errc::invalid_argument, "attempt to reuse resolved version stamp");
  }

  // 同一事务重复使用该戳时复用原登记。
  if (this == stamp.result->owner) {
   return;
  }

  // 其他事务仍持有登记权时禁止抢占，避免两次提交争写同一结果。
  if (nullptr != stamp.result->owner) {
   throw libfdb_exception(std::errc::invalid_argument, "version stamp belongs to another transaction");
  }

  // 先保存共享副本，容器扩容失败时不会留下虚假的归属。
  version_stamps.push_back(stamp);
  // 允许重新登记已解除归属的失败戳，此时清掉旧错误。
  stamp.result->value.emplace<std::monostate>();
  // 标记当前事务为本轮唯一完成方。
  stamp.result->owner = this;
 }

 // 共享带版本戳的写入流程，由模板参数决定替换键还是值。
 template <FDBMutationType MutationKind>
 void set_versioned_data(detail::byte_view key,
                         detail::byte_view value,
                         const versionstamp& stamp)
 {
  // 先验证两侧长度，避免参数错误后留下无对应变更的登记。
  const auto key_bytes = detail::as_fdb_bytes(key);
  const auto value_bytes = detail::as_fdb_bytes(value);

  // 登记成功后才能把带占位符的操作交给事务。
  mark_version(stamp);

  // 提交时由原生变更按末尾偏移定位并替换占位区。
  fdb_transaction_atomic_op(raw_handle(),
                            key_bytes.data, key_bytes.length,
                            value_bytes.data, value_bytes.length,
                            MutationKind);
 }

 // 键内含占位符时使用带版本戳键变更，值按普通字节传递。
 void set(const versioned_bytes& key, detail::byte_view value)
 {
  set_versioned_data<FDB_MUTATION_TYPE_SET_VERSIONSTAMPED_KEY>(
    detail::byte_view(key.encoding_buffer), value, key.stamp);
 }

 // 值内含占位符时保留原键并登记值携带的输出。
 void set(detail::byte_view key, const versioned_bytes& value)
 {
  set_versioned_data<FDB_MUTATION_TYPE_SET_VERSIONSTAMPED_VALUE>(
    key, detail::byte_view(value.encoding_buffer), value.stamp);
 }

 // 将读取模式与接收方交给单键读取，直接返回是否存在。
 bool get(const detail::byte_view key,
          concepts::value_callback auto&& value_collector,
          const read_mode mode)
 {
  return get_single_value_from_transaction(key, value_collector, mode);
 }

 // 登记精确键删除，无需先判断键是否存在。
 void erase(detail::byte_view key)
 {
  // 按实际字节长度传键，保留内嵌零。
  const auto key_bytes = detail::as_fdb_bytes(key);

  // 删除与本事务的其他变更一同等待提交。
  fdb_transaction_clear(raw_handle(), key_bytes.data, key_bytes.length);
 }

 // 把选中区间作为一次范围删除加入事务。
 void erase(const ::ceph::libfdb::select& key_range)
 {
  // 先统一开闭规则，再从局部区间借用两个端点。
  const auto half_open_range = detail::as_half_open_select(key_range);
  const auto bytes_begin = detail::as_fdb_bytes(half_open_range.begin_key);
  const auto bytes_end = detail::as_fdb_bytes(half_open_range.end_key);

  // 原生删除只接收首尾边界，扫描条数限制不参与删除。
  fdb_transaction_clear_range(
    raw_handle(),
    bytes_begin.data, bytes_begin.length,
    bytes_end.data, bytes_end.length);
 }

 // 显式加入读写冲突范围，不在该范围内直接修改值。
 void mark_conflict(const ::ceph::libfdb::select& key_range, const FDBConflictRangeType type)
 {
  // 在统一的半开表示下判断实际覆盖范围。
  const auto half_open_range = detail::as_half_open_select(key_range);

  // 起点必须严格早于终点，空区间和反向区间都拒绝。
  if (not (half_open_range.begin_key < half_open_range.end_key)) {
   throw libfdb_exception(std::errc::invalid_argument, "conflict range must be non-empty");
  }

  // 读冲突先确定读取基准版本，写冲突跳过这一步。
  if (FDB_CONFLICT_RANGE_TYPE_READ == type) {
   std::ignore = read_version(); // anchor the conflict to a read version
  }

  // 校验并借用规范化后的两个边界。
  const auto bytes_begin = detail::as_fdb_bytes(half_open_range.begin_key);
  const auto bytes_end = detail::as_fdb_bytes(half_open_range.end_key);

  // 按给定类型登记冲突，原生拒绝时立即抛出。
  if (const auto ec = fdb_transaction_add_conflict_range(raw_handle(),
        bytes_begin.data, bytes_begin.length,
        bytes_end.data, bytes_end.length,
        type);
      0 != ec) {
   throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
  }
 }

 // 在当前事务上创建单次监听，提交与等待由外层分别驱动。
 [[nodiscard]] watch_handle make_watch(detail::byte_view key)
 {
  // 将监听目标转换为完整二进制键。
  const auto key_bytes = detail::as_fdb_bytes(key);

  // 把异步结果直接移交给监听句柄，此时尚未观察到变化。
  return watch_handle {
   detail::future_value {
    fdb_transaction_watch(raw_handle(), key_bytes.data, key_bytes.length)
   }
  };
 }

 // 按目标字节量请求范围分割点，供上层拆分读取。
 detail::future_value get_range_split_points(detail::byte_view bytes_begin,
                                             detail::byte_view bytes_end,
                                             const std::int64_t target_bytes)
 {
  // 原样使用调用方给定的两个字节边界并检查长度。
  const auto fdb_begin = detail::as_fdb_bytes(bytes_begin);
  const auto fdb_end = detail::as_fdb_bytes(bytes_end);

  // 返回持有结果的对象，分割点数组由扫描层等待后提取。
  return detail::future_value {
   fdb_transaction_get_range_split_points(raw_handle(),
    fdb_begin.data, fdb_begin.length,
    fdb_end.data, fdb_end.length,
    target_bytes)
  };
 }

 // 请求选中范围的估算字节数，不逐行读取或统计。
 detail::future_value get_estimated_range_size(const select& selection)
 {
  // 将包含或排除端点的语义转换成原生半开范围。
  const auto half_open_range = detail::as_half_open_select(selection);
  const auto bytes_begin = detail::as_fdb_bytes(half_open_range.begin_key);
  const auto bytes_end = detail::as_fdb_bytes(half_open_range.end_key);

  // 异步提交估算请求，由调用方等待并提取整数。
  return detail::future_value {
   fdb_transaction_get_estimated_range_size_bytes(raw_handle(),
    bytes_begin.data, bytes_begin.length,
    bytes_end.data, bytes_end.length)
  };
 }

 // 在当前事务的读取视图中解析选择器，返回键而非对应的值。
 detail::future_value get_key(const key_selector& selector,
                              const read_mode mode)
 {
  // 参照键来自选择器持有的副本。
  const auto key = detail::as_fdb_bytes(selector.key);
  // 仅快照模式置位，普通模式让读取参与冲突检测。
  const fdb_bool_t snapshot = read_mode::snapshot == mode;

  // 原生接口结合相等标志和按键计数的偏移确定位置。
  return detail::future_value {
   fdb_transaction_get_key(raw_handle(),
                           key.data, key.length,
                           selector.or_equal, selector.offset,
                           snapshot)
  };
 }

 // 检查键是否存在时丢弃值，仍使用相同读取模式和错误检查。
 bool key_exists(detail::byte_view key, const read_mode mode)
 {
  return get_single_value_from_transaction(key, [](auto) {}, mode);
 }

 // 提取已确认提交的数据库版本，拒绝无有效版本的结果。
 [[nodiscard]] std::int64_t committed_version() const
 {
  // 先检查本地提交状态，避免在提交仍在途时取版本。
  require_committed("committed_version()");

  std::int64_t version = 0;

  // 原生查询失败时传播原始错误。
  if (const auto ec = fdb_transaction_get_committed_version(raw_handle(), &version); 0 != ec) {
   throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
  }

  // 即使调用成功也拒绝负版本，例如没有写入版本的只读提交。
  if (0 > version) {
   throw libfdb_exception(std::errc::invalid_argument,
     "committed_version() requires a committed transaction");
  }

  return version;
 }

 // 等待原生读版本就绪并提取有符号版本号。
 [[nodiscard]] std::int64_t read_version() const
 {
  return detail::extract_int64(
           detail::block_until_ready(
            detail::future_value(fdb_transaction_get_read_version(raw_handle()))));
 }

 // 读取当前事务的估算提交字节数，区别于键区间的存量大小。
 [[nodiscard]] std::int64_t approximate_commit_bytes() const
 {
  return detail::extract_int64(
           detail::block_until_ready(
            detail::future_value(fdb_transaction_get_approximate_size(raw_handle()))));
 }

 // 将指定版本交给原生事务作为读取基准，此处不发起读取。
 void set_read_version(const std::int64_t version)
 {
  fdb_transaction_set_read_version(raw_handle(), version);
 }

 // 提交操作错误通过结果返回，等待失败仍可能抛出异常。
 std::expected<void, std::error_code> commit(with_result_t);

 // Friends implement the public free-function interface while keeping the transaction handle opaque:
 // (In C++26, it will be a lot easier to express this!)
 // 普通事务写可由调用方决定是否随操作提交。
 friend inline void set(transaction_handle,
                        const concepts::libfdb_key auto&,
                        const auto&,
                        const commit_after_op);
 // 数据库写由外层创建事务并负责提交。
 friend inline void set(database_handle, const concepts::libfdb_key auto&, const auto&);
 // 显式事务可把带版本戳的键与其他变更放在同一提交中。
 friend inline void set(transaction_handle, const versioned_bytes&, const auto&, const commit_after_op);
 // 数据库重载为带版本戳的键管理整次事务。
 friend inline void set(database_handle, const versioned_bytes&, const auto&);
 // 带版本戳的值通过独立重载选择原生变更类型。
 friend inline void set(transaction_handle, const concepts::libfdb_key auto&, const versioned_bytes&, const commit_after_op);
 // 数据库入口在内部事务中登记值携带的输出。
 friend inline void set(database_handle, const concepts::libfdb_key auto&, const versioned_bytes&);

 // 指定读取模式时，接收端可为原始字节回调或可写解码目标。
 template <typename OutputTargetOrFnT>
 requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
          concepts::decoded_value_sink<OutputTargetOrFnT&&>
 friend inline bool get(::ceph::libfdb::transaction_handle,
                        const concepts::libfdb_key auto&,
                        OutputTargetOrFnT&&,
                        read_mode,
                        const commit_after_op);

 // 省略读取模式时沿用默认读取语义，仍可单独选择提交时机。
 template <typename OutputTargetOrFnT>
 requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
          concepts::decoded_value_sink<OutputTargetOrFnT&&>
 friend inline bool get(::ceph::libfdb::transaction_handle,
                        const concepts::libfdb_key auto&,
                        OutputTargetOrFnT&&,
                        const commit_after_op);

 // 存在性查询保留读取冲突模式和操作后提交选项。
 friend inline bool key_exists(transaction_handle txn,
                               const concepts::libfdb_key auto& k,
                               read_mode mode,
                               const commit_after_op commit_after);

 // 向显式提交接口开放单次尝试的结果。
 friend inline std::expected<void, std::error_code> commit(with_result_t, const transaction_handle& txn);
 // 附带版本戳时先登记输出再发起同一次提交。
 friend inline std::expected<void, std::error_code> commit(with_result_t, const transaction_handle& txn,
                                                         const versionstamp& stamp);
 // 已提交版本入口受事务状态约束。
 friend inline std::int64_t committed_version(const transaction_handle& txn);
 // 读取当前事务使用的版本基准。
 friend inline std::int64_t read_version(const transaction_handle& txn);
 // 估算待提交变更的字节量。
 friend inline std::int64_t approximate_commit_bytes(const transaction_handle& txn);
 // 原生错误经校验后才进入事务重置流程。
 friend inline auto ::ceph::libfdb::detail::reset_for_replay_if_needed(
   const transaction_handle&, std::error_code) -> detail::future_value;
 // 等待恢复成功的一方负责重新激活事务。
 friend inline void ::ceph::libfdb::detail::transaction_replay_ready(transaction&);
 // 事务体异常时也能统一结束登记输出。
 friend inline void ::ceph::libfdb::detail::finish_version_stamps(transaction&, std::error_code) noexcept;
 // 显式指定后续读取所用的数据库版本。
 friend inline void set_read_version(const transaction_handle& txn, std::int64_t version);
 // 事务级监听将句柄交还给负责提交的调用者。
 friend inline watch_handle make_watch(transaction_handle txn, const concepts::libfdb_key auto& key);
 // 单次提交尝试负责推进状态并发布版本戳。
 friend class ::ceph::libfdb::detail::commit_attempt;
 // 让通用写入回调复用已编码的键值。
 friend inline void ::ceph::libfdb::detail::transaction_set_kv_bytes(
   const transaction_handle&, detail::byte_view, detail::byte_view);
 // 原子操作从外层取得与变更类型配套的参数。
 friend inline void ::ceph::libfdb::detail::transaction_atomic_op(
   const transaction_handle&, detail::byte_view, detail::byte_view, FDBMutationType);
 // 单键清除入口接受已转换的键字节。
 friend inline void ::ceph::libfdb::detail::transaction_clear_key_bytes(
   const transaction_handle&, detail::byte_view);
 // 范围清除入口保留区间开闭信息。
 friend inline void ::ceph::libfdb::detail::transaction_clear_range(
   const transaction_handle&, const ::ceph::libfdb::select&);
 // 冲突登记同时传递区间和冲突方向。
 friend inline void ::ceph::libfdb::detail::transaction_mark_conflict_range(
   const transaction_handle&, const ::ceph::libfdb::select&, FDBConflictRangeType);
 // 扫描层可取得分割点请求的异步结果。
 friend inline auto ::ceph::libfdb::detail::transaction_get_range_split_points(
  const transaction_handle&, std::span<const std::uint8_t>, std::span<const std::uint8_t>, std::int64_t)
  -> ::ceph::libfdb::detail::future_value;
 // 范围大小估算将等待时机交给调用方。
 friend inline auto ::ceph::libfdb::detail::transaction_get_estimated_range_size(
  const transaction_handle&, const ::ceph::libfdb::select&)
  -> ::ceph::libfdb::detail::future_value;
 // 选择器查键保留调用方指定的读取模式。
 friend inline auto ::ceph::libfdb::detail::transaction_get_key(
  const transaction_handle&, const key_selector&, read_mode)
  -> ::ceph::libfdb::detail::future_value;

};

namespace detail {

// Owns the futures for one native commit submission and optional stamp result.
// Recovery is an explicit operation performed by the caller or transactor.
// 一次尝试只提交一次，等待版本戳时不重复提交事务。
class commit_attempt final
{
 // 先等提交，再按需等版本戳，完成后不得继续推进。
 enum struct phase { commit, versionstamp, complete };

 // 借用发起提交的事务，调用方需维持其寿命直至尝试结束。
 transaction& txn;

 // 仅有登记输出时才需要独立的版本戳结果。
 std::optional<future_value> versionstamp_future;
 // 提交结果单独持有，不能由取戳成功与否代替。
 future_value commit_future;

 // 即使预先取得了戳请求，也要先确认提交结果。
 phase current_phase = phase::commit;

 // 在原生提交之前冻结登记并按需申请本轮版本戳。
 static std::optional<future_value> make_versionstamp_future(transaction& txn)
 {
  // 拒绝从非活动状态发起第二次提交。
  txn.require_active("commit()");
  // 先退出活动态，阻止后续登记和再次提交。
  txn.state = transaction::state_t::inactive;

  // 没有等待输出的持有者时省去取戳请求。
  if (std::empty(txn.version_stamps)) {
   return std::nullopt;
  }

  // 整轮登记共用一个原生版本戳结果。
  return std::optional<future_value> {
   std::in_place, fdb_transaction_get_versionstamp(txn.raw_handle())
  };
 }

 // 已确认提交后，单独向所有已登记的戳发布字节或错误。
 void publish_versionstamp(const fdb_error_t error)
 {
  const std::uint8_t *data = nullptr;
  int size = 0;

  // 等待出错时直接使用该错误，否则向已就绪的结果借用字节。
  if (const auto ec = 0 != error ? error : fdb_future_get_key(
        versionstamp_future->raw_handle(), &data, &size); 0 != ec) {
   // 取戳失败只结束登记输出，保留事务已提交状态。
   txn.finish_version_stamps(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
   return;
  }

  // 按版本戳数组的固定宽度校验原生返回值。
  constexpr auto expected_size =
   std::tuple_size_v<versionstamp::versionstamp_data_t>;

  // 长度不符或指针为空时，以封装层结果错误结束全部登记。
  if (expected_size != static_cast<std::size_t>(size) or nullptr == data) {
   txn.finish_version_stamps(make_error_code(libfdb_error_code::invalid_result));
   return;
  }

  versionstamp::versionstamp_data_t bytes;
  // 在异步结果释放前复制十字节，解除对原生内存的依赖。
  std::ranges::copy(std::span(data, expected_size), std::begin(bytes));

  // 将同一份提交戳分发给本轮所有尚未完成的输出。
  txn.finish_version_stamps(bytes);
 }

 public:
 // 成员按声明顺序初始化，确保先请求版本戳再提交。
 explicit commit_attempt(transaction& transaction)
  : txn(transaction),
    versionstamp_future(make_versionstamp_future(txn)),
    // 此处只发起提交，是否成功由提交结果决定。
    commit_future(fdb_transaction_commit(txn.raw_handle()))
 {}

 // 尝试提前销毁时收尾尚未交付的版本戳。
 ~commit_attempt()
 {
  // 只有未完成路径才需要兜底，已发布结果不会再次处理。
  if (phase::complete != current_phase) {
   // Abandon unresolved versionstamp results; this does not imply anything about the actual commit:
   // 取消的是本地输出等待，无法据此判定数据库是否已提交。
   txn.finish_version_stamps(std::make_error_code(std::errc::operation_canceled));
  }
 }

 // 禁止复制和移动，避免多个析构路径争相结束同一批登记。
 commit_attempt(const commit_attempt&) = delete;
 commit_attempt(commit_attempt&&) = delete;

 // 禁止赋值覆盖仍负责收尾的尝试。
 commit_attempt& operator=(const commit_attempt&) = delete;
 commit_attempt& operator=(commit_attempt&&) = delete;

 public:
 // 借出当前阶段需等待的原生结果，所有权仍留在本次尝试。
 [[nodiscard]] FDBFuture *pending_future() const
 {
  switch (current_phase) {
   // 第一轮只观察提交结果。
   case phase::commit:
    return commit_future.raw_ptr_or_throw();

   // 只有确认存在取戳请求后才进入此阶段。
   case phase::versionstamp:
    return versionstamp_future->raw_ptr_or_throw();

   // 终态没有可等待的结果，外层必须停止循环。
   case phase::complete:
    std::unreachable();
  }

  std::unreachable();
 }

 // Failure to observe a commit is distinct from the commit future's result.
 // 推进一次等待，外层可选值为空表示还需等待另一个结果。
 [[nodiscard]] auto advance(const fdb_error_t wait_error = 0)
  -> std::optional<std::expected<void, std::error_code>>
 {
  // 完成后不能再次发布或重新判断提交。
  if (phase::complete == current_phase) {
   std::unreachable();
  }

  // 第二阶段开始时提交已成功，取戳失败不改变提交返回值。
  if (phase::versionstamp == current_phase) {
   // The commit succeeded; error here applies only to versionstamp results:
   // 等待错误和提取错误都由版本戳输出承接。
   publish_versionstamp(wait_error);
   current_phase = phase::complete;
   // 即使某个戳携带错误，此处仍向提交方返回成功。
   return std::expected<void, std::error_code> {};
  }

  // 等待提交本身失败时无法确定提交结果，不能按普通提交错误返回。
  if (0 != wait_error) {
   const auto error = std::error_code(wait_error, ::ceph::libfdb::fdb_error_category());
   // 先通知所有戳并标记完成，避免析构时改成取消。
   txn.finish_version_stamps(error);
   current_phase = phase::complete;
   // 以异常离开等待路径，保留观察失败的原生原因。
   throw libfdb_exception(error);
  }

  // 等待成功后再检查提交操作本身的结果。
  if (const auto future_error = fdb_future_get_error(commit_future.raw_ptr_or_throw());
      0 != future_error) {
   const auto error = std::error_code(future_error, ::ceph::libfdb::fdb_error_category());
   // 让登记的戳收到与提交方相同的原生错误。
   txn.finish_version_stamps(error);
   current_phase = phase::complete;
   // 把提交错误返回上层，由重试策略决定是否准备重放。
   return std::expected<void, std::error_code>(std::unexpected(error));
  }

  // 只有原生提交结果成功才更新本地状态。
  txn.state = transaction::state_t::committed;

  // 无戳请求时已完成全部工作，可立即报告提交成功。
  if (not versionstamp_future) {
   current_phase = phase::complete;
   return std::expected<void, std::error_code> {};
  }

  // 有戳请求则切换待等对象，空返回值驱动下一轮等待。
  current_phase = phase::versionstamp;
  return std::nullopt;
 }

};

// 原生重置已成功，此处完成再次执行事务体前的准备。
inline void transaction_replay_ready(transaction& txn)
{
 // 先恢复易失选项，设置失败时保持非活动状态。
 txn.restore_options();
 // 配置全部恢复后才允许再次登记和提交。
 txn.state = transaction::state_t::active;
}

// 将外层执行失败传给事务，统一解除版本戳登记。
inline void finish_version_stamps(transaction& txn, const std::error_code error) noexcept
{
 txn.finish_version_stamps(error);
}

// Since lambdas cannot be friend-functions, we use a named helper:
// 为事务回调转发已编码键值，此处不负责提交。
inline void transaction_set_kv_bytes(const transaction_handle& txn,
                                     byte_view key,
                                     byte_view value)
{
 txn->set(key, value);
}

// 原样转交变更类型和操作数字节，保留原生操作语义。
inline void transaction_atomic_op(const transaction_handle& txn,
                                  byte_view key,
                                  byte_view param,
                                  const FDBMutationType type)
{
 txn->atomic_op(key, param, type);
}

// 将精确键删除加入调用方现有的事务。
inline void transaction_clear_key_bytes(const transaction_handle& txn,
                                        byte_view key)
{
 txn->erase(key);
}

// 交由事务转换区间端点并登记范围删除。
inline void transaction_clear_range(const transaction_handle& txn,
                                    const ::ceph::libfdb::select& key_range)
{
 txn->erase(key_range);
}

// 把读写方向传给事务，由事务决定是否先取读版本。
inline void transaction_mark_conflict_range(const transaction_handle& txn,
                                            const ::ceph::libfdb::select& key_range,
                                            const FDBConflictRangeType type)
{
 txn->mark_conflict(key_range, type);
}

// 向扫描层移交异步分割点结果，目标大小以字节计。
inline future_value transaction_get_range_split_points(const transaction_handle& txn,
                                                       std::span<const std::uint8_t> bytes_begin,
                                                       std::span<const std::uint8_t> bytes_end,
                                                       const std::int64_t target_bytes)
{
 return txn->get_range_split_points(bytes_begin, bytes_end, target_bytes);
}

// 保留区间定义并交回尚需等待的大小估算。
inline future_value transaction_get_estimated_range_size(const transaction_handle& txn,
                                                         const ::ceph::libfdb::select& selection)
{
 return txn->get_estimated_range_size(selection);
}

// 按读取模式解析相对位置，交回持有键字节的结果对象。
inline future_value transaction_get_key(const transaction_handle& txn,
                                        const key_selector& selector,
                                        const read_mode mode)
{
 return txn->get_key(selector, mode);
}

// 仅将有效事务上的非零原生错误交给客户端准备重放。
[[nodiscard]] inline future_value reset_for_replay_if_needed(const transaction_handle& txn,
                                                             const std::error_code error)
{
 // 同时检查两层句柄、错误值与类别，避免把同号本地错误当作原生错误。
 if (not txn or not *txn or not error or error.category() != ::ceph::libfdb::fdb_error_category()) {
  throw libfdb_exception(std::errc::invalid_argument,
    "reset_for_replay() requires a transaction and nonzero native error");
 }

 // 交出原生恢复请求，调用方仍需等待并恢复选项。
 return txn->reset_for_replay(error.value());
}

} // namespace detail

// 在异步结果存活期间同步交付单键读到的值。
inline bool ceph::libfdb::transaction::get_single_value_from_transaction(
  const detail::byte_view key,
  concepts::value_callback auto&& write_output,
  const read_mode mode)
{
 // 仅快照读跳过本次读取的读冲突登记。
 const fdb_bool_t is_snapshot = read_mode::snapshot == mode;
 // 先检查键字节数可由原生接口表示。
 const auto key_bytes = detail::as_fdb_bytes(key);

 // 发起读取并等待操作成功，局部对象保持返回缓冲区有效。
 auto fv = detail::block_until_ready(detail::future_value(
  fdb_transaction_get(raw_handle(),
                      key_bytes.data,
                      key_bytes.length,
                      is_snapshot)));
 // 后续取值只借用句柄，所有权仍在局部对象中。
 auto *future = fv.raw_ptr_or_throw();

 // 单独接收存在标志，零长度值也可能是命中。
 fdb_bool_t key_was_found = false;
 const std::uint8_t *out_buffer = nullptr;
 int out_len = 0;

 // 同时提取存在标志、地址和长度，提取出错时不调用接收方。
 if (const auto ec = fdb_future_get_value(
       future, &key_was_found, &out_buffer, &out_len);
     0 != ec) {
  throw libfdb_exception(std::error_code(ec, ::ceph::libfdb::fdb_error_category()));
 }

 // 键缺失时直接返回假，保留接收方原有内容。
 if (0 == key_was_found) {
  return false;
 }

 // 命中后校验缓冲区并同步交付，回调返回后不能依赖该视图继续有效。
 std::invoke(write_output, detail::result_bytes(out_buffer, out_len));

 // 只有接收方正常返回才报告命中，异常沿栈传播并释放结果。
 return true;
}

// 将一次原生提交及可选的取戳等待封装为同步调用。
inline std::expected<void, std::error_code> ceph::libfdb::transaction::commit(with_result_t)
{
 // 在循环外发起唯一一次提交，尝试对象负责异常收尾。
 detail::commit_attempt attempt {*this};

 // 每轮只等待当前阶段，最多再为版本戳等待一次。
 for (;;) {
  // 阻塞调用的错误交由当前阶段解释。
  const auto ec = fdb_future_block_until_ready(attempt.pending_future());

  // 外层可选值有内容即结束，无论其中是提交成功还是提交错误。
  if (auto result = attempt.advance(ec)) {
   return *result;
  }
 }
}

} // namespace ceph::libfdb

// Future-wrangling and tricky retry-handling:
namespace ceph::libfdb::detail {

// 通用等待同时校验阻塞调用和异步操作本身。
inline future_value block_until_ready(future_value&& fv)
{
 // 借用前先拒绝空结果句柄。
 auto *future = fv.raw_ptr_or_throw();

 // 阻塞失败时直接抛出，不能继续读取尚未确认就绪的结果。
 if (fdb_error_t r = fdb_future_block_until_ready(future); 0 != r) {
  throw libfdb_exception(std::error_code(r, ::ceph::libfdb::fdb_error_category()));
 }

 // Note that fdb_future_block_until_ready() does not by itself check for errors
 // with the value; so, we need to do this separately:
 // 就绪只表示操作结束，还需检查其自身错误码。
 fdb_error_t r = fdb_future_get_error(future);

 // 操作失败保留原生类别，阻止调用方提取无效数据。
 if (0 != r) {
  throw libfdb_exception(std::error_code(r, ::ceph::libfdb::fdb_error_category()));
 }

 // 将结果所有权移回调用方，保证后续读取期间原生内存仍有效。
 return fv;
}


} // namespace ceph::libfdb::detail

#endif
