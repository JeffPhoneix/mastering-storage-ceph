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

#ifndef CEPH_FDB_INTERFACE_H
 #define CEPH_FDB_INTERFACE_H

#include "conversion.h"
#include "transaction.h"

#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <algorithm>
#include <iterator>
#include <ranges>

#include <concepts>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <type_traits>
#include <utility>

namespace ceph::libfdb {

namespace concepts {

// 批量写入只要求能逐项读取键值对，键须能转成库支持的字节视图。
template <typename IteratorT>
concept key_value_iterator =
 std::input_iterator<IteratorT> and
 requires(std::iter_reference_t<IteratorT> kv) {
  requires libfdb_key<decltype(kv.first)>;
  requires std::is_object_v<std::remove_reference_t<decltype(kv.second)>>;
 };

// 显式事务只消费一次输入，允许遍历后无法回退的范围。
template <typename RangeT>
concept key_value_range =
 std::ranges::input_range<RangeT> and
 key_value_iterator<std::ranges::iterator_t<RangeT>>;

// 自动重试必须能从同一起点再次读取整批键值。
template <typename RangeT>
concept key_value_forward_range =
 std::ranges::forward_range<RangeT> and
 key_value_iterator<std::ranges::iterator_t<RangeT>>;

} // namespace concepts

/* This should be called when the application is all done with FoundationDB: */
// 应用结束使用所有数据库后再停用共享网络并等待网络线程退出。
inline void shutdown_libfdb()
{
 ::ceph::libfdb::detail::database_system::shutdown_fdb();
}

// By default, libfdb applies its internal database defaults:
// 用默认连接和选项创建共享句柄，事务可持有同一数据库。
inline database_handle create_database()
{
 return std::make_shared<database>();
}

// 接管调用方指定的连接来源，数据库选项沿用默认值。
inline database_handle create_database(connection_source source)
{
 return std::make_shared<database>(std::move(source), database_options {});
}

// 把连接来源、数据库配置和网络初始化配置分别传给构造函数。
inline database_handle create_database(connection_source source,
                                       const database_options& dbopts,
                                       const network_options& netopts)
{
 return std::make_shared<database>(std::move(source), dbopts, netopts);
}

// 保留默认连接来源，允许独立配置数据库与网络。
inline database_handle create_database(const database_options& dbopts,
                                       const network_options& netopts)
{
 return std::make_shared<database>(dbopts, netopts);
}

// 仅指定数据库配置时补齐默认网络选项。
inline database_handle create_database(const database_options& opts)
{
 return create_database(opts, network_options{});
}

// 将自选连接与数据库配置交给统一的三参数入口。
inline database_handle create_database(connection_source source,
                                       const database_options& dbopts)
{
 return create_database(std::move(source), dbopts, network_options{});
}

namespace api {

// 读取本地客户端库的版本串，无需打开数据库连接。
[[nodiscard]] inline std::string client_version()
{
 const auto *version = fdb_get_client_version();

 // 空指针表示客户端未提供有效结果，不能据此构造字符串。
 if (nullptr == version) {
  throw libfdb_exception(libfdb_error_code::invalid_result, "invalid FDB client version");
 }

 // 复制版本文本，使返回值独立于客户端持有的存储。
 return std::string(version);
}

// 查询客户端支持的最高接口版本，当前选用的版本可能更低。
[[nodiscard]] inline int max_version() noexcept
{
 return fdb_get_max_api_version();
}

} // namespace api

namespace system {

[[nodiscard]] inline double client_network_load(database_handle dbh)
{
 return detail::database_or_throw(dbh).client_network_load();
}

[[nodiscard]] inline std::string client_status_json(database_handle dbh)
{
 return detail::database_or_throw(dbh).client_status_json();
}

[[nodiscard]] inline std::uint64_t server_protocol(
  database_handle dbh,
  const std::uint64_t expected_version = 0)
{
 return detail::database_or_throw(dbh).server_protocol(expected_version);
}

inline void reboot_worker(database_handle dbh,
                          std::string_view address,
                          const bool check,
                          const int duration)
{
 detail::database_or_throw(dbh).reboot_worker(address, check, duration);
}

inline void force_recovery_with_data_loss(database_handle dbh,
                                          std::string_view dcid)
{
 detail::database_or_throw(dbh).force_recovery_with_data_loss(dcid);
}

inline void create_snapshot(database_handle dbh,
                            std::string_view uid,
                            std::string_view snap_command)
{
 detail::database_or_throw(dbh).create_snapshot(uid, snap_command);
}

} // namespace system

namespace detail {

// Scalar writes share string-view normalization and checked serialization:
// 暂存单个值的编码字节，批量写时可复用已分配的容量。
using scalar_encoding_buffer = std::vector<std::uint8_t>;

// 转换器先清空缓冲再编码，失败抛异常，成功返回借用该缓冲的视图。
inline auto encode_scalar_value(const auto& value, scalar_encoding_buffer& buffer)
{
 return ::ceph::libfdb::to::convert(value, buffer);
}

// String-like values share the length-prefixed byte encoding, including literals:
// 将字面量等统一为字符串视图，按字符串长度和内容编码。
inline auto encode_scalar_value(const concepts::stringview_convertible auto& value,
                                scalar_encoding_buffer& buffer)
{
 return ::ceph::libfdb::to::convert(std::string_view(value), buffer);
}

// 把需要解码的输出对象适配成底层单键读取所需的回调。
template <typename OutValuesT>
struct value_collector_t final
{
 // 借用调用方的目标，命中时直接写回原对象。
 OutValuesT& out_values;

 // 输入字节由读取结果持有，应在回调返回前完成转换。
 void operator()(std::span<const std::uint8_t> out_data) const;
};

// 已能接收原始字节的回调直接转发，允许自定义解码。
template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>>
decltype(auto) get_output_for(OutputTargetOrFnT&& output_target_or_fn)
{
 return std::forward<OutputTargetOrFnT>(output_target_or_fn);
}

// 普通输出参数由收集器按目标类型解码。
template <typename OutputTargetOrFnT>
requires (not concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>>)
auto get_output_for(OutputTargetOrFnT&& output_target_or_fn)
{
 return value_collector_t {output_target_or_fn};
}

} // namespace detail

// 用独立事务登记一次监听，提交成功后才把监听句柄交给调用方。
[[nodiscard]] inline watch_handle make_watch(database_handle dbh,
                                             const concepts::libfdb_key auto& key)
{
 return detail::in_transaction(std::move(dbh),
          [&key](transaction_handle& txn) {
            // 每次重试都在本轮事务上重新登记同一个键。
            return make_watch(txn, key);
          });
}

// 按选择器定位键名，默认采用可串行化读取，返回值不含键对应的数据。
[[nodiscard]] inline std::string get_key(database_handle dbh,
                                         const key_selector& selector,
                                         const read_mode mode = read_mode::serializable)
{
 // 只读路径可重试，成功后直接结束事务，无需提交。
 return detail::in_read_transaction(dbh,
          [&selector, mode](transaction_handle& txn) {
            // 在本轮读版本上解析选择器并等待键名结果。
            return get_key(txn, selector, mode);
          });
}

// 通知回调只接收键名视图，返回值不参与循环控制。
template <typename FnT>
concept watch_callback =
 std::invocable<FnT&, std::string_view> &&
 std::is_void_v<std::invoke_result_t<FnT&, std::string_view>>;

// 每轮登记一次监听并阻塞等待，取消结束循环，其他错误向外传播。
void watched_loop(database_handle dbh,
                  const concepts::libfdb_key auto& key,
                  std::stop_token stop_token,
                  watch_callback auto&& fn)
{
 // 保存一份键名，后续登记和回调都借用这份稳定存储。
 std::string watched_key(detail::as_libfdb_key_view(key));

 // 登记前先检查停止请求，等待期间由停止回调取消当前监听。
 while (not stop_token.stop_requested() &&
        watch_event::changed ==
          make_watch(dbh, watched_key).wait_for_event(stop_token)) {
  // 仅变更事件触发回调，回调结束后才重新登记，期间的写入未必逐次通知。
  std::invoke(fn, std::string_view(watched_key));
 }
}

/* watched_loop() runs until the watch is cancelled or an exception escapes.
 * For more complex stop behavior, see make_watch(), ready(), cancel(), and
 * wait_for_event(): */
// 未提供停止令牌时使用不可请求停止的令牌，共用同一等待逻辑。
void watched_loop(database_handle dbh,
                  const concepts::libfdb_key auto& key,
                  watch_callback auto&& fn)
{
 watched_loop(std::move(dbh), key,
              std::stop_token {}, std::forward<decltype(fn)>(fn));
}

// 在已有事务中写入一个编码值，调用方决定是否立即提交整个事务。
inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k, const auto& v,
                const commit_after_op commit_after)
{
 // 这里只执行一次，提交失败时由事务所有者决定如何重放。
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), &v](const transaction_handle& active_txn) {
            // 缓冲必须活到下方写入调用消费完编码视图。
            detail::scalar_encoding_buffer encoded;

            // 键沿用原始字节，值编码成功后才加入事务写集。
            return detail::transaction_set_kv_bytes(
              active_txn, key, detail::encode_scalar_value(v, encoded));
          });
}

// If someone gives us an explicit transaction handle, they almost certainly don't want to commit
// it (though they can always specify otherwise):
// 缺省保留事务，让后续修改能与本次写入一起提交。
inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const auto& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

// ...conversely, with a database handle given, we can assume they DO want to auto-commit:
// 只给数据库句柄时，由库创建事务并在写入后提交。
inline void set(database_handle dbh,
                const concepts::libfdb_key auto& k, const auto& v)
{
 // 外层负责提交和重试，内层将回调抛出的数据库异常与提交错误隔离。
 return detail::in_transaction(std::move(dbh),
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            // 每轮只登记写入，避免在外层提交前提前结束事务。
            return set(txn, k, v, commit_after_op::no_commit);
          }));
}

// 将半开迭代范围写入同一事务，整批执行完才按参数决定是否提交。
template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
inline void set(transaction_handle txn,
                IteratorT b, SentinelT e,
                const commit_after_op commit_after)
{
 // 单遍输入无法自行回退，出错时先前登记的写入不会在此撤销。
 return detail::commit_noreplay(txn, commit_after,
          [&b, &e](const transaction_handle& active_txn) {
            // 各项依次编码并交给底层，下一项可以复用同一个缓冲。
            detail::scalar_encoding_buffer encoded;

            // 从当前位置逐项消费，遇到尾哨兵即停止。
            for (; b != e; ++b) {
             const auto& kv = *b;
             // 值编码失败会中断本批，后续键不会进入写集。
             detail::transaction_set_kv_bytes(active_txn,
                       detail::as_byte_view(kv.first),
                       detail::encode_scalar_value(kv.second, encoded));
            }
          });
}

// 默认把整批写入留在调用方事务内。
template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
inline void set(transaction_handle txn, IteratorT b, SentinelT e)
{
 return set(std::move(txn), std::move(b), std::move(e), commit_after_op::no_commit);
}

// 自动提交可能重放整批，因此要求迭代器副本可以独立前进。
template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
requires std::forward_iterator<IteratorT>
inline void set(database_handle dbh, IteratorT b, SentinelT e)
{
 return detail::in_transaction(std::move(dbh),
          // 按值保存原始起止位置，每次调用再复制给单遍写入循环。
          detail::invoke_user_callback(std::in_place, [b, e](transaction_handle& txn) {
            return set(txn, b, e, commit_after_op::no_commit);
          }));
}

// 取范围两端交给批量入口，提交策略作用于整笔事务。
inline void set(transaction_handle txn,
                concepts::key_value_range auto&& kvs,
                const commit_after_op commit_after)
{
 return set(txn,
            std::ranges::begin(kvs),
            std::ranges::end(kvs),
            commit_after);
}

// 显式事务接收范围时允许继续追加其他操作。
inline void set(transaction_handle txn, concepts::key_value_range auto&& kvs)
{
 return set(txn, kvs, commit_after_op::no_commit);
}

// 让数据库入口保存可重复遍历的起点，以便提交失败后重放。
inline void set(database_handle dbh,
                concepts::key_value_forward_range auto&& kvs)
{
 // Database-handle operations may replay on retry, so the range must be multipass.
 return set(std::move(dbh), std::ranges::begin(kvs), std::ranges::end(kvs));
}

// 键内预留版本戳位置，值仍使用普通标量编码。
inline void set(transaction_handle txn,
                const versioned_bytes& k,
                const auto& v,
                const commit_after_op commit_after)
{
 // 显式事务只登记一次版本戳写入，是否提交由参数控制。
 return detail::commit_noreplay(txn, commit_after,
          [&k, &v](const transaction_handle& active_txn) {
            detail::scalar_encoding_buffer encoded;

            // 选择带版本戳的键写入，由底层登记版本戳并发出对应原子操作。
            return active_txn->set(k, detail::encode_scalar_value(v, encoded));
          });
}

// 默认等外层事务提交时再确定键中的版本戳。
inline void set(transaction_handle txn,
                const versioned_bytes& k,
                const auto& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

// 用数据库句柄写版本化键时，由事务封装管理提交和重试。
inline void set(database_handle dbh,
                const versioned_bytes& k, const auto& v)
{
 return detail::in_transaction(std::move(dbh),
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            // 每轮沿用键模板，重新编码值并交给当前事务。
            return set(txn, k, v, commit_after_op::no_commit);
          }));
}

// Version-stamped keys and values are strictly an either/or choice for a single set():
// 显式指定提交策略也不允许一次写入同时给键和值填版本戳。
inline void set(transaction_handle,
                const versioned_bytes&,
                const versioned_bytes&,
                const commit_after_op) = delete;

// 禁止双版本戳参数落入默认不提交的泛型重载。
inline void set(transaction_handle,
                const versioned_bytes&,
                const versioned_bytes&) = delete;

// 自动提交入口同样在编译期拒绝双版本戳写入。
inline void set(database_handle,
                const versioned_bytes&,
                const versioned_bytes&) = delete;

// 固定键名，把待填版本戳的值作为原子操作参数。
inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v,
                const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), &v](const transaction_handle& active_txn) {
            // 保留值内的占位和偏移信息，跳过普通标量序列化。
            return active_txn->set(key, v);
          });
}

// 默认只登记带版本戳的值，提交权留给调用方。
inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

// 数据库入口在事务重试时重新登记同一份值模板。
inline void set(database_handle dbh,
                const concepts::libfdb_key auto& k, const versioned_bytes& v)
{
 return detail::in_transaction(std::move(dbh),
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            return set(txn, k, v, commit_after_op::no_commit);
          // 内层只写入，外层提交决定版本戳结果。
          }));
}

} // namespace ceph::libfdb

namespace ceph::libfdb::detail {

// 原生整数操作需要明确的字节宽度，排除布尔类型。
template <typename ValueT>
concept fdb_integer_value =
 std::integral<ValueT> and
 not std::same_as<std::remove_cv_t<ValueT>, bool>;

// 将原子操作使用的小端字节还原为目标整数。
template <fdb_integer_value ValueT>
constexpr auto little_endian_integer(const std::span<const std::uint8_t> bytes)
{
 // 输入比目标类型更宽时拒绝截断，即使多出的高位全为零。
 if (sizeof(ValueT) < std::size(bytes)) {
  throw libfdb_exception {std::errc::invalid_argument, "FoundationDB integer value is too large"};
 }

 // 用无符号类型移位，短输入从零开始拼接，高位补零。
 using unsigned_t = std::make_unsigned_t<ValueT>;

 unsigned_t out = 0;

 // 逆序从最高有效字节开始，每轮左移八位再放入下一字节。
 for (auto byte : bytes | std::views::reverse) {
  out <<= 8;
  out |= static_cast<unsigned_t>(byte);
 }

 // 完整拼出位模式后才转换为调用方请求的整数类型。
 return static_cast<ValueT>(out);
}

} // namespace ceph::libfdb::detail

namespace ceph::libfdb {

// Atomic operations enqueue FoundationDB server-side value mutations:
namespace atomic {

namespace detail {

// 字符串操作数直接借用内容字节，不附加标量编码的长度前缀。
inline auto byte_span(const std::string_view bytes)
{
 return ::ceph::libfdb::detail::as_byte_view(bytes);
}

// 其他连续字节容器通过只读视图传给原子操作。
template <typename FDBBytesT>
requires (not concepts::stringview_convertible<FDBBytesT>)
inline auto byte_span(const FDBBytesT& bytes)
{
 return std::span<const std::uint8_t>(bytes);
}

// 数值参数按其类型宽度生成小端字节，供服务端做整数运算。
inline constexpr auto integral_param =
 []<typename ValueT>(const ValueT value)
 requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
 {
  return ::ceph::libfdb::detail::little_endian_bytes(value);
 };

// 字节操作保留输入原貌，视图只在原数据有效时可用。
inline constexpr auto byte_param =
 []<typename FDBBytesT>(const FDBBytesT& value)
 requires requires(const FDBBytesT& x) { byte_span(x); }
 {
  return byte_span(value);
 };

// 把操作种类和参数编码方式配对，将一次原子修改加入指定事务。
template <FDBMutationType MutationKind, auto MaterializeParam, typename ParamT>
requires requires(const ParamT& value) { MaterializeParam(value); }
inline void atomic_op(transaction_handle txn,
                      const concepts::libfdb_key auto& k,
                      const ParamT& param,
                      const commit_after_op commit_after)
{
 // 先取得键视图和操作数，再按提交策略执行一次，失败不在此重放。
 return ::ceph::libfdb::detail::commit_noreplay(txn, commit_after,
          [key = ::ceph::libfdb::detail::as_byte_view(k),
           value = MaterializeParam(param)](const transaction_handle& active_txn) {
            // 将原始参数和操作码一并下发，无需先在客户端读出旧值。
            return ::ceph::libfdb::detail::transaction_atomic_op(
             active_txn, key, std::span<const std::uint8_t>(value), MutationKind);
          });
}

// 数据库入口在每次事务尝试中重新准备原子操作参数。
template <FDBMutationType MutationKind, auto MaterializeParam, typename ParamT>
requires requires(const ParamT& value) { MaterializeParam(value); }
inline void atomic_op(database_handle dbh,
                              const concepts::libfdb_key auto& k, const ParamT& param)
{
 return ::ceph::libfdb::detail::in_transaction(std::move(dbh),
          [&k, &param](transaction_handle& txn) {
            // 内层不提交，由外层统一处理提交结果和可重试错误。
            return atomic_op<MutationKind, MaterializeParam>(
             txn, k, param, commit_after_op::no_commit);
          });
}

} // namespace detail

// 在当前事务累加指定宽度的整数，默认等待调用方提交。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void add(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_ADD, detail::integral_param>(
  txn, k, value, commit_after);
}

// 独立提交一次加法请求，接口不返回相加后的数值。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void add(database_handle dbh,
                const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_ADD, detail::integral_param>(
  std::move(dbh), k, value);
}

// 用无符号整数参与最小值比较，操作数按小端编码。
template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void min(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MIN, detail::integral_param>(
  txn, k, value, commit_after);
}

// 由数据库入口提交数值取小操作，无需调用方持有事务。
template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void min(database_handle dbh,
                const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MIN, detail::integral_param>(
  std::move(dbh), k, value);
}

// 将无符号数值取大操作与当前事务的其他修改一起登记。
template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void max(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MAX, detail::integral_param>(
  txn, k, value, commit_after);
}

// 独立提交数值取大操作，比较方式由整数操作码决定。
template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void max(database_handle dbh,
                const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MAX, detail::integral_param>(
  std::move(dbh), k, value);
}

// 在事务中用整数掩码做按位与，掩码中的零位用于清位。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_and(transaction_handle txn,
                    const concepts::libfdb_key auto& k,
                    const ValueT value,
                    const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_AND, detail::integral_param>(
  txn, k, value, commit_after);
}

// 通过自动提交事务应用按位与掩码。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_and(database_handle dbh,
                    const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_AND, detail::integral_param>(
  std::move(dbh), k, value);
}

// 在事务中登记按位或，掩码中为一的位用于置位。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_or(transaction_handle txn,
                   const concepts::libfdb_key auto& k,
                   const ValueT value,
                   const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_OR, detail::integral_param>(
  txn, k, value, commit_after);
}

// 由库创建并提交应用按位或掩码的事务。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_or(database_handle dbh,
                   const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_OR, detail::integral_param>(
  std::move(dbh), k, value);
}

// 登记按位异或，掩码中为一的位会翻转对应位。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_xor(transaction_handle txn,
                    const concepts::libfdb_key auto& k,
                    const ValueT value,
                    const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_XOR, detail::integral_param>(
  txn, k, value, commit_after);
}

// 自动提交异或请求，重复执行相同掩码会再次翻转相应位。
template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_xor(database_handle dbh,
                    const concepts::libfdb_key auto& k, const ValueT value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_XOR, detail::integral_param>(
  std::move(dbh), k, value);
}

// 按字节串顺序取较小值，参数不按小端整数解释。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_min(transaction_handle txn,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value,
                     const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MIN, detail::byte_param>(
  txn, k, value, commit_after);
}

// 独立提交字节串取小操作，保留原始字节顺序。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_min(database_handle dbh,
                     const concepts::libfdb_key auto& k, const FDBBytesT& value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MIN, detail::byte_param>(
  std::move(dbh), k, value);
}

// 让服务端按字节串顺序取较大值，默认与当前事务一起提交。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_max(transaction_handle txn,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value,
                     const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MAX, detail::byte_param>(
  txn, k, value, commit_after);
}

// 自动提交字节串取大操作，无需读取并解码当前值。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_max(database_handle dbh,
                     const concepts::libfdb_key auto& k, const FDBBytesT& value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MAX, detail::byte_param>(
  std::move(dbh), k, value);
}

// 仅当追加后仍符合值大小限制时才追加原始字节。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void append_if_fits(transaction_handle txn,
                           const concepts::libfdb_key auto& k,
                           const FDBBytesT& value,
                           const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_APPEND_IF_FITS, detail::byte_param>(
  txn, k, value, commit_after);
}

// 自动提交只报告事务结果，无法由返回值判断是否实际追加。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void append_if_fits(database_handle dbh,
                           const concepts::libfdb_key auto& k, const FDBBytesT& value)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_APPEND_IF_FITS, detail::byte_param>(
  std::move(dbh), k, value);
}

// 登记条件清除，只有现值与期望字节完全匹配才删除键。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void compare_and_clear(transaction_handle txn,
                              const concepts::libfdb_key auto& k,
                              const FDBBytesT& expected,
                              const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_COMPARE_AND_CLEAR, detail::byte_param>(
  txn, k, expected, commit_after);
}

// 独立提交比较清除请求，未匹配也不会返回删除计数。
template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void compare_and_clear(database_handle dbh,
                              const concepts::libfdb_key auto& k, const FDBBytesT& expected)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_COMPARE_AND_CLEAR, detail::byte_param>(
  std::move(dbh), k, expected);
}

} // namespace atomic

} // namespace ceph::libfdb

namespace ceph::libfdb {
// erase() in libfdb is clear() in FDB parlance:
// 对表达式展开的各个区间登记范围清除，整组共用一个事务。
inline void erase(::ceph::libfdb::transaction_handle txn, const query::expression auto& selection,
                  const commit_after_op commit_after)
{
 // 可选提交发生在遍历结束后，途中异常由调用方处理。
 return detail::commit_noreplay(txn, commit_after,
          [&selection](const transaction_handle& active_txn) {
            // 选择结果为空时没有清除操作，仍按指定策略处理事务。
            query::for_each_interval(selection, [&active_txn](const ::ceph::libfdb::select& interval) {
              // 底层将开闭端点换算成左闭右开的字节范围再交给数据库。
              detail::transaction_clear_range(active_txn, interval);
            });
          });
}

// 默认保留事务，允许将范围清除和替换写入一起提交。
inline void erase(::ceph::libfdb::transaction_handle txn, const query::expression auto& selection)
{
 return erase(txn, selection, commit_after_op::no_commit);
}

// 由数据库入口统一提交，重试时重新展开整个选择表达式。
inline void erase(::ceph::libfdb::database_handle dbh,
                  const query::expression auto& selection)
{
 return detail::in_transaction(std::move(dbh),
          [&selection](transaction_handle& txn) {
            return erase(txn, selection, commit_after_op::no_commit);
          });
}

// 对单个确切键登记清除，不把同前缀的其他键纳入范围。
inline void erase(::ceph::libfdb::transaction_handle txn, const concepts::libfdb_key auto& k,
                  const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k)](const transaction_handle& active_txn) {
            // 将键的原始字节交给当前事务，清除请求无需读取旧值。
            return detail::transaction_clear_key_bytes(active_txn, key);
          });
}

// 默认只把单键清除加入已有事务。
inline void erase(::ceph::libfdb::transaction_handle txn, const concepts::libfdb_key auto& k)
{
 return erase(txn, k, commit_after_op::no_commit);
}

// 使用独立事务清除单键，由外层处理提交失败。
inline void erase(::ceph::libfdb::database_handle dbh,
                  const concepts::libfdb_key auto& k)
{
 return detail::in_transaction(std::move(dbh),
          [&k](transaction_handle& txn) {
            return erase(txn, k, commit_after_op::no_commit);
          });
}

namespace detail {

// 把选择表达式拆成当前事务需要登记的读或写冲突范围。
inline void mark_conflict(transaction_handle txn,
                          const query::expression auto& selection,
                          const FDBConflictRangeType type)
{
 // 用标记区分没有产生区间与成功登记至少一个区间。
 bool marked = false;

 // 每段沿用相同冲突类型，所有标记都附属于传入事务。
 query::for_each_interval(selection, [&txn, &marked, type](const ::ceph::libfdb::select& interval) {
  // 底层检查半开范围非空，读冲突还需取得事务读版本。
  transaction_mark_conflict_range(txn, interval, type);
  // 只有登记成功才计入，失败异常直接中断遍历。
  marked = true;
 });

 // 空表达式无法建立任何冲突约束，按无效参数报错。
 if (not marked) {
  throw libfdb_exception(std::errc::invalid_argument,
    "conflict expression must contain a non-empty range");
 }
}

} // namespace detail

// Mark explicit conflict ranges when transaction correctness depends on data
// that was not read or written through the ordinary libfdb operation path:
// 声明事务依赖这些键的读版本，供提交时检查并发写入。
inline void mark_conflict_read(transaction_handle txn,
                               const query::expression auto& selection)
{
 return detail::mark_conflict(txn, selection, FDB_CONFLICT_RANGE_TYPE_READ);
}

// 声明写冲突范围，使其他事务的相应读依赖可检测到冲突。
inline void mark_conflict_write(transaction_handle txn,
                                const query::expression auto& selection)
{
 return detail::mark_conflict(txn, selection, FDB_CONFLICT_RANGE_TYPE_WRITE);
}

// 两键形式按左闭右开区间登记读依赖。
inline void mark_conflict_read(transaction_handle txn,
                               const concepts::libfdb_key auto& lower_key,
                               const concepts::libfdb_key auto& upper_key)
{
 return mark_conflict_read(txn, query::between(lower_key, upper_key));
}

// 写冲突从下界开始，到上界之前为止。
inline void mark_conflict_write(transaction_handle txn,
                                const concepts::libfdb_key auto& lower_key,
                                const concepts::libfdb_key auto& upper_key)
{
 return mark_conflict_write(txn, query::between(lower_key, upper_key));
}

// 只为指定键登记读冲突，同前缀的更长键不在其中。
inline void mark_conflict_read(transaction_handle txn,
                               const concepts::libfdb_key auto& key)
{
 return mark_conflict_read(txn, query::singleton(key));
}

// 用单点区间声明写冲突，操作本身不修改值。
inline void mark_conflict_write(transaction_handle txn,
                                const concepts::libfdb_key auto& key)
{
 return mark_conflict_write(txn, query::singleton(key));
}

// 单键读命中时交付字节或解码到目标，缺键返回假且不调用输出端。
template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode, const commit_after_op commit_after)
{
 // 读回调先于可选提交执行，后续提交失败不会撤销回调副作用。
 return detail::commit_noreplay(
   txn, commit_after,
   [key = detail::as_byte_view(key),
    &output_target_or_fn,
    mode](const transaction_handle& active_txn) {
     // 底层等待结果就绪后才调用输出端，快照模式由读取参数决定。
     return active_txn->get(
       key, detail::get_output_for(output_target_or_fn), mode);
   });
}

// 仅指定提交策略时按可串行化模式读取。
template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const commit_after_op commit_after)
{
 return get(txn, key, std::forward<OutputTargetOrFnT>(output_target_or_fn),
            read_mode::serializable, commit_after);
}

// 已有事务默认读完不提交，可继续基于同一事务作判断。
template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode = read_mode::serializable)
{
 return get(txn, key, std::forward<OutputTargetOrFnT>(output_target_or_fn),
            mode, commit_after_op::no_commit);
}

// 数据库句柄发起独立只读事务，默认采用可串行化读取。
template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::database_handle dbh,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode = read_mode::serializable)
{
 // 可重试的读取错误由外层处理，成功无需提交。
 return detail::in_read_transaction(dbh,
          [&key, &output_target_or_fn, mode](transaction_handle& txn) {
            // 在本轮读取期间保持输出适配器有效。
            auto&& output = detail::get_output_for(output_target_or_fn);

            // 按引用调用输出端，其抛出的数据库异常会原样传出，避免误触发读取重试。
            return get(txn, key,
                       detail::invoke_user_callback(std::in_place, std::ref(output)),
                       mode,
                       commit_after_op::no_commit);
          });
}

// Adapt "out" to FDB's raw little-endian representation used by numeric atomic
// mutations, bypassing libfdb's ordinary decoding. With get(), a missing key
// leaves "out" unchanged; a value wider than ValueT throws:
// 为原生整数构造借用输出变量的回调，调用方须保持变量有效。
template <detail::fdb_integer_value ValueT>
[[nodiscard]] constexpr auto as_fdb_integer(ValueT& out) noexcept
{
 return [&out](const std::span<const std::uint8_t> bytes) {
  // 转换成功后才赋值，过宽输入抛错时保留旧值。
  out = detail::little_endian_integer<ValueT>(bytes);
 };
}

} // namespace ceph::libfdb

namespace ceph::libfdb {

// Does a key exist?
// 用单键读取的存在标志判断命中，零字节值也算存在。
inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode,
                       const commit_after_op commit_after)
{
 // 若要求提交，存在性结果须等整笔事务提交成功才返回。
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), mode](const transaction_handle& active_txn) {
            // 底层丢弃值内容，读取错误仍抛异常，不能当作缺键。
            return active_txn->key_exists(key, mode);
          });
}

// 省略读模式时按可串行化读取检查存在性。
inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const commit_after_op commit_after)
{
 return key_exists(txn, k, read_mode::serializable, commit_after);
}

// 默认保留当前事务，让调用方可在检查后继续写入。
inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode = read_mode::serializable)
{
 return key_exists(txn, k, mode, commit_after_op::no_commit);
}

// 数据库句柄只负责本次查询，后续独立写入与该检查不构成原子操作。
inline bool key_exists(database_handle dbh,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode = read_mode::serializable)
{
 // 在可重试的只读事务内查询，成功后无需提交。
 return detail::in_read_transaction(dbh,
          [&k, mode](transaction_handle& txn) {
            return key_exists(txn, k, mode, commit_after_op::no_commit);
          });
}

namespace detail {

// 趁读取结果的字节仍有效，按目标类型解码到调用方提供的对象。
template <typename OutValuesT>
void value_collector_t<OutValuesT>::operator()(std::span<const std::uint8_t> out_data) const
{
 ::ceph::libfdb::from::convert(out_data, out_values);
}

} // namespace detail

} // namespace ceph::libfdb

#endif
