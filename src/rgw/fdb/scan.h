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

#ifndef CEPH_FDB_SCAN_H
#define CEPH_FDB_SCAN_H

#include "conversion.h"
#include "transaction.h"

#include "common/container_concepts.h"

#include <boost/container/small_vector.hpp>

#include <initializer_list>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <algorithm>
#include <generator>
#include <iterator>
#include <ranges>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace ceph::libfdb {

namespace concepts {

// 输出迭代器必须能接收一对独立持有的键和值字符串。
template <typename IteratorT>
concept string_pair_output_iterator =
 std::output_iterator<IteratorT, std::pair<std::string, std::string>>;

// 容器输出要求能追加键值对，排除不能增长的原生数组。
template <typename RangeT>
concept string_pair_output_range =
 not std::is_array_v<std::remove_reference_t<RangeT>> and
 std::ranges::range<RangeT> and
 ::ceph::concepts::can_append<RangeT, std::pair<std::string, std::string>>;

// 数据库级读取需能另建同类型临时容器，并在重试成功后移出。
template <typename RangeT>
concept materializable_string_pair_output_range =
 string_pair_output_range<RangeT> and
 std::default_initializable<std::remove_cvref_t<RangeT>> and
 std::move_constructible<std::remove_cvref_t<RangeT>>;

} // namespace concepts

namespace detail {

// 将单个选择器裁剪为普通键空间内的零段或一段。
inline auto intervals(select selection)
{
 // Raw selectors still execute in the ordinary FDB keyspace:
 // 常见的单段结果直接存放在容器内部。
 boost::container::small_vector<select, 1> out;
 // 与普通键全集求交，保留原选择器的执行配置。
 auto interval = query::intersection(std::move(selection), query::universal());

 // 空段无需进入游标，也不会产生范围读取请求。
 if (not query::is_empty(interval)) {
  out.push_back(std::move(interval));
 }

 return out;
}

// 展开复合表达式并按请求的扫描方向排列各段。
template <query::non_interval_expression QueryT>
inline auto intervals(const QueryT& query)
{
 boost::container::small_vector<select, 1> out;

 // 同步收集算法给出的各段，游标随后会独立修改端点。
 query::for_each_interval(query, [&out](select interval) {
  out.push_back(std::move(interval));
 });

 // 逆序时还要倒排区间，否则只有每段内部按降序返回。
 if (not std::empty(out) and out.front().options.reverse_order) {
  std::ranges::reverse(out);
 }

 return out;
}

// Owns an FDB range result while exposing the returned key/value array:
// 一个读取窗口同时管理原生结果的寿命和可遍历的记录视图。
struct query_window final
{
 // 持有就绪的异步结果，键和值的底层字节随它释放。
 future_value result_owner;
 // 仅在原生记录地址未对齐时保存对齐后的元数据副本。
 std::unique_ptr<FDBKeyValue[]> aligned_storage;

 // 视图指向原生数组或对齐副本，不单独拥有记录。
 std::span<const FDBKeyValue> result_pairs;

 // 表示当前区间可能还有后续批次，不表示其他区间是否存在。
 bool more_available = false;
};

// Owns an FDB split-point result while exposing the returned keys:
// 分割点数组借用原生结果，在构造独立区间前须保留其所有者。
struct split_point_result final
{
 // 持有返回分割键的原生异步结果。
 future_value result_owner;

 // 只读视图按相邻键配对生成分区。
 std::span<const FDBKey> result_keys;
};

// 将原生记录缓冲区变为可安全按结构体访问的视图。
inline std::span<const FDBKeyValue> aligned_result_pairs(const void *data, const int count,
                                                         std::unique_ptr<FDBKeyValue[]>& storage)
{
 // 先拒绝负计数，再用无符号元素数构造视图。
 const auto size = checked_result_size(count);

 // 空结果无需解引用缓冲区，允许空指针。
 if (0 == size) {
  return {};
 }

 // 非零记录数必须有实际存储，异常结果不能当作空批次。
 if (nullptr == data) {
  throw libfdb_exception(libfdb_error_code::invalid_result,
                         "FoundationDB returned a NULL result buffer");
 }

 // 未按记录类型对齐的地址不能直接作为结构体数组遍历。
 if (0 != reinterpret_cast<std::uintptr_t>(data) % alignof(FDBKeyValue)) {
  // Read-your-writes results can have unaligned metadata. Copy only the
  // records; their key/value byte ranges remain owned by the ready future.
  // 为全部记录分配对齐空间，后续按字节复制元数据。
  storage = std::make_unique_for_overwrite<FDBKeyValue[]>(size);
  // 复制长度按记录数乘结构体字节数计算，内部指针仍借用原生结果。
  std::memcpy(storage.get(), data, size * sizeof(FDBKeyValue));

  return {storage.get(), size};
 }

 // 已对齐时直接引用原数组，省去分配和复制。
 return {static_cast<const FDBKeyValue *>(data), size};
}

// 从就绪结果同时取出键值数组、行数和服务器续读标志。
inline query_window extract_result_pairs(future_value result_owner)
{
 fdb_bool_t more_available = false;
 int out_count = 0;
 const FDBKeyValue *out_kvs = nullptr;

 // 一次读取取得同一批的记录及后续状态，出错时不发布窗口。
 if (fdb_error_t r =
       fdb_future_get_keyvalue_array(result_owner.raw_ptr_or_throw(),
                                     &out_kvs,
                                     &out_count,
                                     &more_available);
     0 != r) {
  // 保留原生错误类别，让托管读取能按 FDB 策略恢复。
  throw libfdb_exception(std::error_code(r, ::ceph::libfdb::fdb_error_category()));
 }

 std::unique_ptr<FDBKeyValue[]> storage;
 // 校验行数和地址，必要时为元数据建立对齐副本。
 const auto rows = aligned_result_pairs(out_kvs, out_count, storage);

 // 将两种可能的存储与视图一起移交，保证返回后指针仍有效。
 return query_window {
  .result_owner = std::move(result_owner),
  .aligned_storage = std::move(storage),
  .result_pairs = rows,
  .more_available = 0 != more_available
 };
}

// 从分割点请求中取出原生键数组并保留所有权。
inline split_point_result extract_split_points(future_value result_owner)
{
 const FDBKey *result_keys = nullptr;
 int result_count = 0;

 // 读取分割键数量和起始地址，原生错误交给外层事务处理。
 if (const auto error = fdb_future_get_key_array(
       result_owner.raw_ptr_or_throw(), &result_keys, &result_count);
     0 != error) {
  throw libfdb_exception(std::error_code(error, ::ceph::libfdb::fdb_error_category()));
 }

 // 将持有者和经过计数校验的键视图一起返回。
 return split_point_result {
  .result_owner = std::move(result_owner),
  .result_keys = result_span(result_keys, result_count)
 };
}

/* FoundationDB range reads are stateless requests: callers must advance their
 * selectors and iteration number between requests. See
 * validate_and_update_parameters() in FoundationDB's fdb_c.cpp for the exact
 * selector interpretation: */
// 用当前区间和从一开始的轮次发出一次范围读，返回待等待的结果。
inline future_value get_range_future_from_transaction(
  transaction& txn,
  const select& selection,
  const int iteration,
  const read_mode mode = read_mode::serializable)
{
 // 每次请求都重新携带该段的行数、字节目标、流式模式和方向。
 const auto& options = selection.options;
 // 将两端转换为指针和字节长度，键内零字节不会截断范围。
 const auto bytes_begin = as_fdb_bytes(selection.begin_key);
 const auto bytes_end = as_fdb_bytes(selection.end_key);

 // 正向第二批起，下界已替换为上一批末键。
 const bool continuing_forward = !options.reverse_order && 1 < iteration;
 // 反向第二批起，上一批末键充当新的排他上界。
 const bool continuing_reverse = options.reverse_order && 1 < iteration;

 // 偏移为一时真表示首个严格大于下界的键，续读必须跳过末键。
 const fdb_bool_t begin_or_eq = continuing_forward || !selection.begin_inclusive;
 // 从下界选择器确定的位置向后取第一项。
 const int begin_offset = 1;
 // 结束位置本身不返回，闭上界须定位到首个更大键，反向续读则定位到首个大于等于末键的键。
 const fdb_bool_t end_or_eq = !continuing_reverse && selection.end_inclusive;
 // 两端采用相同偏移，开闭差异由各自的相等标志表达。
 const int end_offset = 1;
 // 仅快照读设置快照标志，可串行化读保留读取冲突检查。
 const fdb_bool_t is_snapshot = read_mode::snapshot == mode;

 // Hold your breath-- this call is a bit of a Swiss army knife!
 // It really helps to see the fdb_c reference, some of these are gnarly.
 // 这里只发起本批读取，结果有效性由等待和提取阶段分别检查。
 return future_value(fdb_transaction_get_range(
   txn.raw_handle(),
   bytes_begin.data,
   bytes_begin.length,
   begin_or_eq,
   begin_offset,
   bytes_end.data,
   bytes_end.length,
   end_or_eq,
   end_offset,
   options.result_limit,
   options.target_bytes,
   options.streaming_mode,
   iteration,
   is_snapshot,
   options.reverse_order));
}

// 同步取得一批数据，任一等待或提取错误都会阻止游标前移。
inline query_window read_query_window(transaction& txn,
                                      const select& key_range,
                                      const int iteration,
                                      const read_mode mode = read_mode::serializable)
{
 // 先等待原生操作并检查错误，再解析键值数组。
 return extract_result_pairs(block_until_ready(
   get_range_future_from_transaction(txn, key_range, iteration, mode)));
}

// 以本批最后一条记录为游标，只收紧扫描前进方向的一端。
inline bool continue_range_after(select& key_range, const bool more_available,
                                 const std::span<const FDBKeyValue> result_pairs)
{
 // 服务器未提示更多或本批没有可用末键时停止本段，避免原地重复请求。
 if (not more_available or std::empty(result_pairs)) {
  return false;
 }

 // 取返回顺序中的末键，反向时它是本批最小键。
 const auto& last_key = result_pairs.back();
 // 视图借用本批字节，须在窗口销毁前复制到选择器。
 const auto cursor = key_view(last_key);

 // 反向下一批只取严格小于当前末键的记录。
 if (key_range.options.reverse_order) {
  // 将末键复制为高端边界，并排除已返回的这一键。
  key_range.end_key = cursor;
  key_range.end_inclusive = false;
  return true;
 }

 // 正向续读改用开下界，保留原终点不变。
 key_range.begin_key = cursor;
 key_range.begin_inclusive = false;

 return true;
}

// 用区间下标和段内轮次记录下次无状态范围请求的位置。
class query_cursor final
{
 // 为单段扫描保留内联空间，同时支持多个不相交区间。
 using selections_t = boost::container::small_vector<select, 1>;

 // 按扫描顺序持有各段，当前段的端点会随批次更新。
 selections_t selections;
 // 从零开始指向待读区间，等于段数时已耗尽。
 std::size_t selection_index = 0;

 // FDB iterator streaming uses a one-based count, reset for each interval:
 // 每段首个请求的流式迭代编号为一。
 int iteration = 1;

 // 仅在当前段有效时借出可变选择器供续读修改。
 select& current_selection() noexcept
 {
  return selections[selection_index];
 }

 // 将下标置于末尾，使移走后的游标不能再发请求。
 void mark_exhausted() noexcept
 {
  selection_index = std::size(selections);
  iteration = 1;
 }

 public:
 // 从查询表达式生成按方向排列的自持区间列表。
 template <query::expression SelectionT>
 explicit query_cursor(SelectionT selection)
  : selections(intervals(std::move(selection)))
 {}

 // 接收已调整批量的区间列表，避免再次展开查询。
 explicit query_cursor(selections_t selected_ranges)
  : selections(std::move(selected_ranges))
 {}

 // 移动时连同段内轮次和当前下标一起转移读取进度。
 query_cursor(query_cursor&& other) noexcept
  : selections(std::move(other.selections)),
    selection_index(other.selection_index),
    iteration(other.iteration)
 {
  // 将源游标标记为耗尽，避免使用已移走的区间。
  other.mark_exhausted();
 }

 // 禁止复制一份独立进度去重复消费同一游标。
 query_cursor(const query_cursor&) = delete;

 // 用另一游标的剩余区间及轮次替换当前进度。
 query_cursor& operator=(query_cursor&& other) noexcept
 {
  // 自移动时保留原进度，避免把自身置为耗尽。
  if (this == std::addressof(other)) {
   return *this;
  }

  // 区间与下标、轮次必须来自同一游标。
  selections = std::move(other.selections);
  selection_index = other.selection_index;
  iteration = other.iteration;
  // 转移完成后源游标的布尔检查应当失败。
  other.mark_exhausted();

  return *this;
 }

 // 赋值也只能转移进度，不能复制。
 query_cursor& operator=(const query_cursor&) = delete;

 // 还有待请求的区间就返回真，不保证下一批一定有行。
 [[nodiscard]] explicit operator bool() const noexcept
 {
  return selection_index < std::size(selections);
 }

 // 借出当前段供请求使用，调用前须先确认游标未耗尽。
 [[nodiscard]] const select& current() const noexcept
 {
  return selections[selection_index];
 }

 // 返回当前段下一次请求所需的迭代编号。
 [[nodiscard]] int fdb_iteration() const noexcept { return iteration; }

 // 用已成功取得的批次决定继续当前段还是开始下一段。
 void advance(const std::span<const FDBKeyValue> rows, const bool more_available)
 {
  // 能用末键推进时保留段下标，只增加流式请求轮次。
  if (continue_range_after(current_selection(), more_available, rows)) {
   ++iteration;
   return;
  }

  // 当前段完成后切换到下一段，重新按首次请求解释端点。
  ++selection_index;
  iteration = 1;
 }

 // 读取并推进一批，空窗口和游标耗尽分别用不同结果表示。
 std::optional<query_window> read_next(transaction& txn,
                                       const read_mode mode = read_mode::serializable)
 {
  // 没有区间时返回空可选值，不再访问事务。
  if (not *this) {
   return std::nullopt;
  }

  // 等待读取成功前保持原进度，失败重试仍从原边界开始。
  auto window = read_query_window(txn, current(), iteration, mode);

  // 趁窗口仍持有原生字节时复制续读键。
  advance(window.result_pairs, window.more_available);

  // 将窗口所有权交给消费者，游标已指向下一批。
  return {std::move(window)};
 }

};

/* The transaction must outlive the returned FDB-owned window. */
// 托管读取只重试当前窗口，已交付的其他窗口不会重放。
inline std::optional<query_window> read_query_window_with_retry(transaction_handle& txn,
                                                                query_cursor& cursor,
                                                                const read_mode mode)
{
 // 在原生恢复循环中复用游标，成功读取无需提交。
 return retry_without_commit(
   txn, [&cursor, mode](transaction_handle& active_txn) {
     // 首次读取和恢复后重试共用游标，失败的请求不会跳过当前批次。
     return cursor.read_next(*active_txn, mode);
   });
}

// 为按窗口另建事务的扫描设置默认单次行数限制。
template <query::expression SelectionT>
inline query_cursor make_managed_query_cursor(SelectionT selection)
{
 // 先展开所有区间，再逐段调整各自的读取配置。
 auto selected_ranges = intervals(std::move(selection));

 // Keep managed transactions substantial but bounded unless the caller chose
 // an explicit range-read limit:
 // 未显式限量时托管扫描每次最多请求四千零九十六行。
 constexpr auto default_result_limit = 4096;

 // 每段都需要自己的批量参数，切换区间后也会重新发请求。
 for (auto& range : selected_ranges) {
  // 只替换零值，调用方已指定的非零限制优先。
  if (0 == range.options.result_limit) {
   range.options.result_limit = default_result_limit;
  }
 }

 // 将调整后的区间整体移入游标，后续各窗口共享这份进度。
 return query_cursor {std::move(selected_ranges)};
}

/* Returned spans remain valid only while the coroutine retains the owning FDB
 * future. Consumers must copy their contents before advancing the generator: */
// 在调用方事务中按需逐批产生借用视图，事务须覆盖整个迭代期。
template <query::expression SelectionT>
inline auto generate_FDB_pairs(transaction& txn, SelectionT selection,
                               const read_mode mode = read_mode::serializable)
 -> std::generator<std::span<const FDBKeyValue>>
{
 // 协程帧保存跨挂起点使用的区间和续读进度。
 query_cursor cursor(std::move(selection));

 // 每次恢复后才请求下一批，耗尽时结束生成器。
 while (auto window = cursor.read_next(txn, mode)) {
  // 挂起期间窗口仍持有字节，继续迭代前须取走所需内容。
  co_yield window->result_pairs;
 }
}

// 构造惰性解码视图，遍历结束前仍需保留原窗口。
template <typename ValueT = std::string>
inline auto decode_pairs(std::span<const FDBKeyValue> pairs)
{
 return pairs | std::views::transform(to_decoded_kv_pair<ValueT>);
}

// 在同一事务中逐批访问原生记录并累计行数。
template <query::expression SelectionT>
inline std::size_t for_each_result_pair(transaction& txn, SelectionT selection, const read_mode mode,
                                        auto&& fn)
{
 // 为本次遍历单独保存游标，跨窗口延续读取位置。
 query_cursor cursor(std::move(selection));
 // 计数单位为实际处理的键值对，空查询返回零。
 std::size_t nread = 0;

 // 逐批取到游标耗尽，中途异常直接终止遍历。
 while (auto window = cursor.read_next(txn, mode)) {
  // 借用同一个回调对象，在窗口释放前逐行调用。
  std::ranges::for_each(window->result_pairs, std::ref(fn));
  // 本批全部访问成功后才累加其行数。
  nread += std::size(window->result_pairs);
 }

 return nread;
}

// 为字符串输出接口把原生记录解码成独立的键值对。
template <query::expression SelectionT>
inline std::size_t for_each_decoded_kv_pair(transaction& txn, SelectionT selection,
                                            const read_mode mode, auto&& fn)
{
 // 复用原生遍历的批次管理和计数。
 return for_each_result_pair(
  txn, std::move(selection), mode, [&fn](const FDBKeyValue& pair) {
   // 在借用字节失效前复制键并按字符串编码解出值。
   std::invoke(fn, to_decoded_kv_pair<std::string>(pair));
  });
}

// 将解码结果逐行交给输出迭代器，保留前进后的位置。
template <typename OutIterT, query::expression SelectionT>
requires std::output_iterator<OutIterT,
                              std::pair<std::string, std::string>>
inline std::size_t get_value_range_from_transaction(transaction& txn, SelectionT selection,
                                                    const read_mode mode, OutIterT& out_iter)
{
 // 在当前事务直接遍历，后续失败不会撤销此前的输出。
 return for_each_decoded_kv_pair(
   txn, std::move(selection), mode,
   [&out_iter](auto&& kv) {
     // 每写入一个键值对就将输出位置推进一格。
     *out_iter++ = std::forward<decltype(kv)>(kv);
   });
}

// 直接向调用方容器追加本事务读到的键值对。
template <query::expression SelectionT>
inline std::size_t get_value_range_from_transaction(transaction& txn, SelectionT selection,
                                                    const read_mode mode,
                                                    concepts::string_pair_output_range auto& out)
{
 // 将逐批读取和字符串解码交给统一遍历路径。
 return for_each_decoded_kv_pair(
   txn, std::move(selection), mode,
   [&out](auto&& kv) {
     // 按容器支持的插入方式接收当前行，不清空已有结果。
     ::ceph::util::push_back(out, std::forward<decltype(kv)>(kv));
   });
}

// 将相邻分割点配成连续区间，并保留父区间的扫描约定。
inline std::vector<select> select_ranges_from_split_points(
  std::span<const FDBKey> keys,
  const select& parent)
{
 // 少于两个边界无法形成一段，交给调用方回退到原范围。
 if (2 > std::size(keys)) {
  return {};
 }

 std::vector<select> ranges;
 // 每两个相邻键产生一段，段数比分割点数少一。
 ranges.reserve(std::size(keys) - 1);

 // 从第二个分割键开始，与前一键组成左闭右开区间。
 for (std::size_t i = 1; i < std::size(keys); ++i) {
  // 复制分割键，使子区间脱离原生分割点结果后仍可使用。
  ranges.emplace_back(key_view(keys[i - 1]), key_view(keys[i]));
  // 每段继承父查询的限量、字节目标和方向。
  ranges.back().options = parent.options;
 }

 // 只修正最外侧两个端点，内部分界键归右侧区间。
 ranges.front().begin_inclusive = parent.begin_inclusive;
 ranges.back().end_inclusive = parent.end_inclusive;

 // 先按字典序恢复外端点，再按逆序请求调整分区顺序。
 if (parent.options.reverse_order) {
  std::ranges::reverse(ranges);
 }

 return ranges;
}

// 按目标字节数向 FDB 请求一个区间的近似分割位置。
inline std::vector<select> partition_interval(const transaction_handle& txn,
                                              select selector, const std::int64_t target_bytes)
{
 // 开下界或闭上界通过在对应键后追加零字节转换为半开范围。
 auto split_selector = as_half_open_select(selector);
 // 借用规范化后的两端字节，供原生分割请求使用。
 const auto bytes_begin = as_byte_view(split_selector.begin_key);
 const auto bytes_end = as_byte_view(split_selector.end_key);

 // 等待分割点就绪并检查原生错误，保留结果直到子区间复制完毕。
 auto split_points = extract_split_points(block_until_ready(
   transaction_get_range_split_points(txn, bytes_begin, bytes_end, target_bytes)));
 // 根据相邻分割键生成可独立执行的选择器。
 auto ranges = select_ranges_from_split_points(split_points.result_keys, split_selector);

 // 未获得有效分段时保留整段，避免遗漏这一范围。
 if (std::empty(ranges)) {
  ranges.push_back(std::move(split_selector));
 }

 return ranges;
}

// 对每个非空区间分别规划分区，保留区间间原有的空隙。
template <query::expression SelectionT>
inline std::vector<select> plan_partitions(const transaction_handle& txn,
                                           SelectionT selection, const std::int64_t target_bytes)
{
 std::vector<select> out;

 // 按实际扫描顺序处理查询展开的各段。
 for (auto& interval : intervals(std::move(selection))) {
  // 每段单独请求分割点，目标大小以字节计。
  auto planned = partition_interval(txn, std::move(interval), target_bytes);

  // 第一批直接接管已有向量，省去逐段搬移。
  if (std::empty(out)) {
   out = std::move(planned);
   continue;
  }

  // 后续分区按顺序追加，不跨越原查询的间隙合并。
  std::ranges::move(planned, std::back_inserter(out));
 }

 return out;
}

// 将简写的键列表解析为前缀选择或显式范围。
inline select select_from_initializer_list(
  std::initializer_list<std::string_view> keys)
{
 const auto first = std::begin(keys);

 // 单个键表示整个前缀范围，可能返回多行。
 if (1 == std::size(keys)) {
  return select(*first);
 }

 // 两个键依次作为包含的下界和排除的上界。
 if (2 == std::size(keys)) {
  return select(*first, *std::next(first));
 }

 // 空列表或超过两个键都不能表达这种选择器。
 throw libfdb_exception(std::errc::invalid_argument,
   "range selection initializer list requires one or two keys");
}

// 同时保存可移交的结果容器和本次成功读取的行数。
template <typename OutT>
struct materialized_string_pair_output final
{
 // 临时容器隔离失败尝试，避免重放向调用方重复追加。
 OutT values;
 // 记录读到的行数，容器去重时可能大于新增元素数。
 std::size_t nread = 0;
};

// 将成功尝试的完整结果并入调用方已有容器。
template <typename ContainerT>
inline void publish_string_pair_results(ContainerT& out, ContainerT&& tmp)
{
 // 只有支持判空和移动赋值的容器才能走整体接管路径。
 if constexpr (::ceph::concepts::has_empty<ContainerT> &&
               std::assignable_from<ContainerT&, ContainerT&&>) {
  // 目标为空时直接移入临时容器，不会覆盖既有元素。
  if (std::empty(out)) {
   out = std::move(tmp);
   return;
  }
 }

 // 支持节点合并时遵循容器自身的重复键规则。
 if constexpr (requires { out.merge(tmp); }) {
  out.merge(tmp);
  return;
 }

 // 其余容器从临时结果逐项移动追加，保留目标原内容。
 ::ceph::util::append_range(out, std::views::as_rvalue(tmp));
}

// 在一次读取尝试内完整收集结果，失败时局部容器随栈销毁。
template <typename OutT, query::expression SelectionT>
requires concepts::materializable_string_pair_output_range<OutT>
inline auto materialize_string_pair_selection(
  transaction& txn,
  const SelectionT& selection,
  const read_mode mode) -> materialized_string_pair_output<OutT>
{
 // 每轮都从新的容器和零计数开始。
 materialized_string_pair_output<OutT> result;
 // 读完所有窗口后同时保留实际行数与该轮数据。
 result.nread = get_value_range_from_transaction(
   txn, selection, mode, result.values);

 return result;
}

} // namespace detail

// get() with a selector writes key/value pairs to its output and returns the
// number of pairs emitted:
// 显式事务向迭代器直接输出，按参数决定是否在末尾提交一次。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_iterator auto out_iter,
                       const read_mode mode, const ::ceph::libfdb::commit_after_op commit_after)
{
 // 此处不重放，读取或提交失败时已写出的行仍可能保留。
 return detail::commit_noreplay(txn, commit_after,
          [&selection, out_iter, mode](const transaction_handle& active_txn) mutable {
            // 在调用方的同一事务中读完选择范围并推进输出位置。
            return detail::get_value_range_from_transaction(*active_txn, selection, mode, out_iter);
          });
}

// 仅指定提交策略时，迭代器输出默认采用可串行化读取。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_iterator auto out_iter,
                       const ::ceph::libfdb::commit_after_op commit_after)
{
 return get(txn, selection, out_iter, read_mode::serializable, commit_after);
}

// 仅指定读取模式时，显式事务留给调用方继续使用或提交。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_iterator auto out_iter,
                       const read_mode mode = read_mode::serializable)
{
 return get(txn, selection, out_iter, mode, commit_after_op::no_commit);
}

// 数据库级迭代器输出先收集完整结果，重试不会重复写出失败轮次的行。
inline std::size_t get(::ceph::libfdb::database_handle dbh,
                       const query::expression auto& selection,
                       concepts::string_pair_output_iterator auto out_iter,
                       const read_mode mode = read_mode::serializable)
{
 // 在可恢复的只读事务中完成整次范围读取。
 auto result = detail::in_read_transaction(dbh,
          [&selection, mode](transaction_handle& txn) {
            // 用向量暂存键值对，避免要求外部迭代器支持回退。
            using out_t = std::vector<std::pair<std::string, std::string>>;
            // 若本轮读取失败，下一轮从原始查询重新收集。
            return detail::materialize_string_pair_selection<out_t>(*txn, selection, mode);
          });

 // 离开重试循环后才向外部迭代器移动结果。
 std::ranges::move(result.values, out_iter);

 // 返回成功轮次读到的行数。
 return result.nread;
}

// 显式事务直接向已有容器追加，调用方可要求读完后提交。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_range auto& out,
                       const read_mode mode, const ::ceph::libfdb::commit_after_op commit_after)
{
 // 单次执行包含容器写入，提交失败不会自动撤销这些本地修改。
 return detail::commit_noreplay(txn, commit_after,
          [&selection, &out, mode](const transaction_handle& active_txn) {
            // 在当前事务中将解码行直接交给外部容器。
            return detail::get_value_range_from_transaction(*active_txn, selection, mode, out);
          });
}

// 只指定提交策略时按可串行化模式读取到容器。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_range auto& out,
                       const ::ceph::libfdb::commit_after_op commit_after)
{
 return get(txn, selection, out, read_mode::serializable, commit_after);
}

// 默认只读出结果，显式事务中的其他操作仍由调用方决定何时提交。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       const query::expression auto& selection,
                       concepts::string_pair_output_range auto& out,
                       const read_mode mode = read_mode::serializable)
{
 return get(txn, selection, out, mode, commit_after_op::no_commit);
}

// 数据库级容器输出隔离每轮读取，成功后才与原容器合并。
inline std::size_t get(::ceph::libfdb::database_handle dbh,
                       const query::expression auto& selection,
                       concepts::materializable_string_pair_output_range auto& out,
                       const read_mode mode = read_mode::serializable)
{
 // 用目标容器的实际类型创建临时存储。
 using out_t = std::remove_cvref_t<decltype(out)>;

 // 以整次选择为重试单位，读取中途失败时丢弃临时结果。
 auto result = detail::in_read_transaction(dbh,
          [&selection, mode](transaction_handle& txn) {
            // 每次尝试从同一个选择条件重新执行。
            return detail::materialize_string_pair_selection<out_t>(*txn, selection, mode);
          });

 // 在重试范围外合并结果，合并异常不会触发数据库重读。
 detail::publish_string_pair_results(out, std::move(result.values));

 // 返回读取数，目标已有重复键时不等于容器增长量。
 return result.nread;
}

// 显式事务的列表入口同时支持读取模式和提交策略。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       std::initializer_list<std::string_view> keys,
                       concepts::string_pair_output_range auto& out,
                       const read_mode mode, const ::ceph::libfdb::commit_after_op commit_after)
{
 // 先验证列表长度并构造选择器，再开始读取。
 return get(txn, detail::select_from_initializer_list(keys), out, mode, commit_after);
}

// 列表只指定提交行为时沿用可串行化读取。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       std::initializer_list<std::string_view> keys,
                       concepts::string_pair_output_range auto& out,
                       const ::ceph::libfdb::commit_after_op commit_after)
{
 return get(txn, keys, out, read_mode::serializable, commit_after);
}

// 列表只指定读取模式时默认不代调用方提交。
inline std::size_t get(::ceph::libfdb::transaction_handle txn,
                       std::initializer_list<std::string_view> keys,
                       concepts::string_pair_output_range auto& out,
                       const read_mode mode = read_mode::serializable)
{
 return get(txn, keys, out, mode, commit_after_op::no_commit);
}

// 数据库列表入口也要求容器能承接重试成功后的整批数据。
inline std::size_t get(::ceph::libfdb::database_handle dbh,
                       std::initializer_list<std::string_view> keys,
                       concepts::materializable_string_pair_output_range auto& out,
                       const read_mode mode = read_mode::serializable)
{
 // 先将借用键列表转成自持区间，再进入数据库级重试路径。
 return get(std::move(dbh),
            detail::select_from_initializer_list(keys), out, mode);
}

// Sum FoundationDB's approximate byte estimates over a selection's canonical,
// nonoverlapping intervals. An empty selection is zero; disjoint estimates are
// submitted in bounded batches through one transaction before each batch is read:
// 在同一事务中分批估算各不重叠区间的总字节数。
template <query::expression SelectionT>
[[nodiscard]] inline std::int64_t approximate_range_size(transaction_handle txn,
                                                         const SelectionT& selection)
{
 // Four covers the common few-interval selection without allocating while
 // placing a modest bound on outstanding FoundationDB futures:
 // 每批最多保留四个未收取结果的估算请求。
 constexpr std::size_t pipeline_width = 4;

 // 暂存已发出的异步请求，批满后统一等待。
 boost::container::small_vector<detail::future_value, pipeline_width> pending;
 // 累计单位为字节，选择范围为空时保持零。
 std::int64_t out = 0;

 // 收取当前批的全部估算值，任何一项失败都会中断求和。
 const auto finish_batch = [&pending, &out] {
  // 逐个等待此前已经发出的请求。
  for (auto& result : pending) {
   // 检查等待与原生结果错误后提取有符号整数并累加。
   out += detail::extract_int64(detail::block_until_ready(std::move(result)));
  }

  // 清掉已消费的句柄，腾出下一批请求的位置。
  pending.clear();
 };

 // 逐段估算，不将分离区间之间的空隙计入总量。
 query::for_each_interval(selection, [&txn, &pending, &finish_batch](const select& interval) {
  // 先保存异步结果句柄，此处不立即等待。
  pending.emplace_back(detail::transaction_get_estimated_range_size(txn, interval));

  // 达到并发上限就收完本批，再继续发请求。
  if (pipeline_width == std::size(pending)) {
   finish_batch();
  }
 });

 // 补收最后不足四个的请求，空批次不会改变累计值。
 finish_batch();

 return out;
}

// 数据库入口将整次估算置于可重试的只读事务中。
template <query::expression SelectionT>
[[nodiscard]] inline std::int64_t approximate_range_size(database_handle dbh,
                                                         SelectionT selection)
{
 // 每轮重新计算总和，失败轮次的部分累计值不会带入下一轮。
 return detail::in_read_transaction(dbh,
          [selection = std::move(selection)](transaction_handle& txn) {
            return approximate_range_size(txn, selection);
          });
}

// For ordinary range scans inside one explicit transaction, scan() is usually
// the right default:
// 显式事务的惰性扫描在同一事务中逐行解码，由调用方负责恢复。
template <typename ValueT = std::string,
          query::expression SelectionT>
inline auto scan(::ceph::libfdb::transaction_handle txn, SelectionT selection,
                 const read_mode mode = read_mode::serializable)
  -> std::generator<std::pair<std::string, ValueT>>
{
 // 协程持有事务句柄，先逐批取得借用视图，再展平成逐行输入。
 auto decoded_pairs = detail::generate_FDB_pairs(
                        *txn, std::move(selection), mode)
                   | std::views::join
                   | std::views::transform(
                       detail::to_decoded_kv_pair<ValueT>);

 // 按消费进度交付解码行，提前停止时无需读完其余窗口。
 co_yield std::ranges::elements_of(decoded_pairs);
}

// Compatibility name retained for existing callers:
// 旧的逐行生成器入口沿用显式事务的扫描和读取模式。
template <typename ValueT = std::string,
          query::expression SelectionT>
inline auto pair_generator(::ceph::libfdb::transaction_handle txn, SelectionT selection,
                           const read_mode mode = read_mode::serializable)
  -> std::generator<std::pair<std::string, ValueT>>
{
 return scan<ValueT>(txn, std::move(selection), mode);
}

// 页大小控制调用方最多收到的行数，另留一行用于探测后续数据。
struct page final
{
 // 原生行数限制使用有符号整数，减一为额外探测行留空间。
 static constexpr uint64_t max_size =
  static_cast<uint64_t>(std::numeric_limits<int>::max()) - 1;

 // FDB range limit convention: 0 means unlimited.
 // 零表示收集全部结果，正数表示页内行数上限。
 uint64_t size = 0;

 public:
 // 默认页不限制返回条数。
 constexpr page() noexcept = default;

 // 接收无符号行数，构造时检查能否安全转换成原生请求限制。
 explicit constexpr page(uint64_t size_)
  : size(size_)
 {
  // 超过可表示上限时立即拒绝，避免加一后窄化溢出。
  if (max_size < size) {
   throw libfdb_exception(std::errc::value_too_large, "page size exceeds FoundationDB range limit");
  }
 }

};

// 一页拥有返回行及续页提示，探测用的额外行不放入页内。
template <typename RowT>
struct page_result final
{
 // 仅保存实际要交付的行，脱离原生窗口后仍可遍历。
 std::vector<RowT> rows;

 // 提示可能还有数据，非空页可沿扫描方向排除末键后续读。
 bool has_more = false;

 public:
 // 可变页允许从第一行开始修改结果。
 auto begin() noexcept { return std::begin(rows); }
 // 只读页从首行提供常量访问。
 auto begin() const noexcept { return std::begin(rows); }

 // 可变遍历在实际保存的末行之后终止。
 auto end() noexcept { return std::end(rows); }
 // 只读遍历同样不包含探测行。
 auto end() const noexcept { return std::end(rows); }

 // 判空只看本页保存的行，与续页提示分开。
 bool empty() const noexcept
 {
  return std::empty(rows);
 }

 // 返回实际行数，可能小于请求的页大小。
 std::size_t size() const noexcept
 {
  return std::size(rows);
 }

};

namespace detail {

// 将页大小换算为包括一条探测记录的原生行数限制。
constexpr int range_limit_for(page p)
{
 // 无上限时保留 FDB 的零值约定。
 if (0 == p.size) {
  return 0;
 }

 // 有限页多请求一行，满页时据此区分是否还有数据。
 return static_cast<int>(p.size + 1);
}

// 每行固定持有字符串键，值按调用方指定类型解码。
template <typename ValueT>
using row_t = std::pair<std::string, ValueT>;

// 按右值行推导转换结果，供输出迭代器和结果容器检查。
template <typename ValueT, typename FnT>
using row_transform_result_t =
 std::invoke_result_t<FnT&, row_t<ValueT>&&>;

// 转换回调须能接收可移动的整行。
template <typename FnT, typename ValueT>
concept row_invocable = std::invocable<FnT&, row_t<ValueT>&&>;

// 消费回调只产生副作用，不接受需要收集的返回值。
template <typename FnT, typename ValueT>
concept row_consumer =
 requires(FnT& fn, row_t<ValueT>&& row) {
  { std::invoke(fn, std::move(row)) } -> std::same_as<void>;
 };

// 删除谓词只读访问解码行，判断是否清除对应键。
template <typename PredT, typename ValueT>
concept row_predicate = std::predicate<PredT&, const row_t<ValueT>&>;

} // namespace detail

// 从任意输入范围收集一页，实际看到额外一行才报告还有数据。
template <std::ranges::input_range RangeT>
[[nodiscard]] auto collect(RangeT&& rows, page p)
{
 using row_type = std::ranges::range_value_t<RangeT>;

 page_result<row_type> out;
 // 有限页按行数预留容量，零值不会限制容器增长。
 if (p.size) {
  out.rows.reserve(p.size);
 }

 // 逐行消费输入，允许单遍生成器前进到探测行。
 for (auto&& row : rows) {
  // 已满且又取得一行时只设置续页标志，不把该行放入结果。
  if (p.size && std::size(out.rows) == p.size) {
   out.has_more = true;
   break;
  }

  // 保留输入的值类别，允许从生成器移动行。
  out.rows.emplace_back(std::forward<decltype(row)>(row));
 }

 return out;
}

// 单段分页在有限页时只读一个原生窗口，可能不足请求行数。
template <typename ValueT = std::string>
[[nodiscard]] auto scan(::ceph::libfdb::transaction_handle txn,
                        ::ceph::libfdb::select selector, page p,
                        const read_mode mode = read_mode::serializable)
{
 using row_type = std::pair<std::string, ValueT>;

 // 零大小改走完整生成器，跨窗口收集直到耗尽。
 if (0 == p.size) {
  return collect(scan<ValueT>(std::move(txn), std::move(selector), mode), p);
 }

 // 在选择器副本上覆盖单次限量，为探测多取一行。
 selector.options.result_limit = detail::range_limit_for(p);
 // 只请求首批，不为填满短页而继续发起范围读。
 auto window = detail::read_query_window(*txn, selector, 1, mode);

 page_result<row_type> out;
 // 按页容量预留空间，不为额外探测行分配结果位置。
 out.rows.reserve(p.size);
 // 多取到一行或服务器提示仍有数据，任一成立就允许续页。
 out.has_more = p.size < std::size(window.result_pairs) ||
                window.more_available;

 // 只解码页内记录，额外行留待调用方按末键续读。
 for (const auto& raw_pair : window.result_pairs | std::views::take(p.size)) {
  out.rows.emplace_back(detail::to_decoded_kv_pair<ValueT>(raw_pair));
 }

 return out;
}

// 数据库级分页允许整页重试，不跨调用持有同一事务。
template <typename ValueT = std::string>
[[nodiscard]] auto scan(::ceph::libfdb::database_handle dbh,
                        ::ceph::libfdb::select selector, page p,
                        const read_mode mode = read_mode::serializable)
{
 // 在只读重试范围内创建完整页面，失败时不交付部分页。
 return detail::in_read_transaction(
  dbh,
  [selector = std::move(selector), p, mode](auto& txn) {
   // 每轮按值传入原选择器，局部限量调整不污染下一轮。
   return scan<ValueT>(txn, selector, p, mode);
  });
}

namespace detail {

// 在独立事务中取得一个窗口，并在返回前解码为自持容器。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>>
AssocT materialize_managed_block(const transaction_source& source,
                                 query_cursor& cursor,
                                 const read_mode mode)
{
 // 本块新建事务，前一块的读版本不会自动沿用。
 auto txn = source.make();
 // 只对原生窗口读取进行恢复，后续解码位于重试循环之外。
 auto window = read_query_window_with_retry(txn, cursor, mode);

 // 游标耗尽时返回空容器，不再做解码。
 if (not window) {
  return {};
 }

 // 在事务和原生结果释放前遍历惰性视图并收集所有行。
 return ::ceph::util::collect_as<AssocT>(decode_pairs<ValueT>(window->result_pairs));
}

// 逐次生成独立容器，调用方消费块时无需保留原生窗口。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>>
auto blocks_selector(transaction_source source, query_cursor cursor, const read_mode mode)
 -> std::generator<AssocT>
{
 // 游标还有剩余区间时继续，每次只处理一个窗口。
 while (cursor) {
  // Release the FDB-owned window before publishing its owning materialization:
  // 辅助函数返回时本轮事务和窗口已释放。
  auto block = materialize_managed_block<ValueT, AssocT>(source, cursor, mode);

  // 空块可能只是当前区间没有记录，仍需检查后续区间。
  if (std::empty(block)) {
   continue;
  }

  // 将非空块交给消费者，恢复迭代后才开始下一块。
  co_yield std::move(block);
 }
}

// 托管逐行扫描在窗口之间更换事务，跨窗口不保证同一读版本。
template <typename ValueT = std::string,
          query::expression SelectionT>
inline auto managed_scan_selector(transaction_source source, SelectionT selection,
                                  const read_mode mode)
 -> std::generator<std::pair<std::string, ValueT>>
{
 // 先设置托管批量，单个游标贯穿所有窗口。
 auto cursor = make_managed_query_cursor(std::move(selection));

 // 每轮读取一批，进度由游标携带到下一事务。
 while (cursor) {
  // 新窗口重新创建事务，避免一个事务覆盖整个长扫描。
  auto txn = source.make();
  // 读取失败只重试当前窗口，之前已交付的行不会重新由此循环发出。
  auto window = read_query_window_with_retry(txn, cursor, mode);

  // 未取得窗口表示游标耗尽，结束整个协程。
  if (not window) {
   co_return;
  }

  // 在本轮事务和窗口仍存活时依次访问借用记录。
  for (const auto& pair : window->result_pairs) {
   // 每次挂起前解码一行，窗口要保留到本批遍历结束。
   co_yield to_decoded_kv_pair<ValueT>(pair);
  }
 }
}

} // namespace detail

// Suggest approximately byte-sized, algebra-compatible ranges for callers
// that want to schedule independent work explicitly:
// 在给定事务中只规划近似等字节分区，具体调度由调用方负责。
template <typename ResultT = std::vector<select>,
          query::expression SelectionT>
requires std::ranges::range<ResultT> and
         std::same_as<std::ranges::range_value_t<ResultT>, select> and
         requires(std::vector<select> source) {
          { std::ranges::to<ResultT>(std::move(source)) } ->
            std::same_as<ResultT>;
         }
[[nodiscard]] ResultT partitions(const transaction_handle& txn,
                                 SelectionT selection, const std::int64_t target_bytes)
{
 // 分区目标必须是正字节数，零在这里没有不限量的含义。
 if (0 >= target_bytes) {
  throw libfdb_exception(std::errc::invalid_argument, "partition target byte size must be positive");
 }

 // 发起分割请求前同时检查共享句柄和底层事务。
 if (not txn or not *txn) {
  throw libfdb_exception(std::errc::invalid_argument, "invalid FoundationDB transaction");
 }

 // 将分区计划转换成调用方指定的选择器容器。
 return std::ranges::to<ResultT>(detail::plan_partitions(txn, std::move(selection), target_bytes));
}

// 数据库级分区规划可整轮重试，结果容器转换在重试结束后执行。
template <typename ResultT = std::vector<select>,
          query::expression SelectionT>
requires std::ranges::range<ResultT> and
         std::same_as<std::ranges::range_value_t<ResultT>, select> and
         requires(std::vector<select> source) {
          { std::ranges::to<ResultT>(std::move(source)) } ->
            std::same_as<ResultT>;
         }
[[nodiscard]] ResultT partitions(database_handle dbh,
                                 SelectionT selection, const std::int64_t target_bytes)
{
 // 建立只读事务前拒绝非正的分区字节目标。
 if (0 >= target_bytes) {
  throw libfdb_exception(std::errc::invalid_argument, "partition target byte size must be positive");
 }

 // 用一个只读事务规划所有范围，失败时重新生成整份计划。
 auto planned = detail::in_read_transaction(
   dbh,
   [selection = std::move(selection), target_bytes](transaction_handle& txn) {
     // 原选择条件按值保留，重放时不会从部分计划继续。
     return detail::plan_partitions(txn, selection, target_bytes);
   });

 // 只把成功轮次的分区移入最终容器。
 return std::ranges::to<ResultT>(std::move(planned));
}

/* blocks() materializes bounded managed windows; use scan(txn, ...) for direct
 * scans in a caller-owned transaction. Use partitions() when independently
 * scheduling a large range earns the additional planning overhead. */
// 按托管窗口返回已解码的非空块，每块使用独立事务。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>,
          query::expression SelectionT>
auto blocks(::ceph::libfdb::database_handle dbh,
            SelectionT selection, const read_mode mode = read_mode::serializable)
 -> std::generator<AssocT>
{
 // 生成器接管数据库来源和已设置批量的游标，按需读取后续块。
 return detail::blocks_selector<ValueT, AssocT>(
  detail::transaction_source(std::move(dbh)),
  detail::make_managed_query_cursor(std::move(selection)), mode);
}

// Compatibility name retained for existing callers:
// 兼容入口将容器类型和读取模式原样交给分块扫描。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>,
          query::expression SelectionT>
auto block_generator(::ceph::libfdb::database_handle dbh,
                     SelectionT selection, const read_mode mode = read_mode::serializable)
 -> std::generator<AssocT>
{
 return blocks<ValueT, AssocT>(
  std::move(dbh), std::move(selection), mode);
}

// Managed scans decode directly from independently retried result windows.
// 数据库句柄的逐行扫描按窗口重试，消费过程中可能跨越多个读版本。
template <typename ValueT = std::string,
          query::expression SelectionT>
inline auto scan(::ceph::libfdb::database_handle dbh,
                 SelectionT selection, const read_mode mode = read_mode::serializable)
  -> std::generator<std::pair<std::string, ValueT>>
{
 // 生成器持有事务来源和选择条件，迭代时再创建各窗口事务。
 return detail::managed_scan_selector<ValueT>(
  detail::transaction_source(std::move(dbh)),
  std::move(selection), mode);
}

// 在指定事务内消费完整行流，收集成调用方选择的容器。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>,
          query::expression SelectionT>
inline AssocT collect(::ceph::libfdb::transaction_handle txn, SelectionT selection,
                      const read_mode mode = read_mode::serializable)
{
 return ::ceph::util::collect_as<AssocT>(scan<ValueT>(txn, std::move(selection), mode));
}

// 通过托管扫描收集所有行，结果容器可跨窗口累积。
template <typename ValueT = std::string,
          typename AssocT = std::vector<std::pair<std::string, ValueT>>,
          query::expression SelectionT>
inline AssocT collect(::ceph::libfdb::database_handle dbh,
                      SelectionT selection, const read_mode mode = read_mode::serializable)
{
 return ::ceph::util::collect_as<AssocT>(
  scan<ValueT>(std::move(dbh), std::move(selection), mode));
}

namespace detail {

// Native I/O remains outside the matcher, so only user work gets an origin marker.
// 在扫描事务内逐行判断并登记单键删除，返回登记数。
template <query::expression SelectionT, typename MatchT>
std::size_t erase_matching_rows(const transaction_handle& txn, SelectionT selection, MatchT&& matches)
{
 // 计数只覆盖已发出清除操作的匹配键，尚未确认提交。
 std::size_t removed = 0;
 // 用可串行化读取检查待删记录，让并发修改参与提交冲突检测。
 for_each_result_pair(*txn, std::move(selection), read_mode::serializable,
  [&](const FDBKeyValue& pair) {
   // 仅谓词命中的原生记录才进入清除路径。
   if (std::invoke(matches, pair)) {
    // 使用窗口中的原始键字节登记删除，避免重新编码解码后的值。
    transaction_clear_key_bytes(txn, as_byte_view(key_view(pair)));
    // 清除调用正常返回后才把该键计入本轮结果。
    ++removed;
   }
  });
 return removed;
}

// Scan generators yield owning rows; consumers borrow their callable for the call.
// 消费生成器中的解码行，回调由外层同步调用借用。
template <typename RowT, typename FnT>
std::size_t for_each_row(std::generator<RowT> rows, FnT&& fn)
{
 // 从零统计完整执行过回调的行数。
 std::size_t count = 0;

 // 逐行驱动生成器，回调抛错会停止后续读取。
 for (auto&& row : rows) {
  // 将当前行作为右值传出，允许回调接管键和值。
  std::invoke(fn, std::move(row));
  // 仅在回调正常完成后计数。
  ++count;
 }

 return count;
}

} // namespace detail

// 以指定模式遍历显式事务中的行，返回回调完成次数。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_consumer<FnT, ValueT>
inline std::size_t for_each(transaction_handle txn, SelectionT selection, const read_mode mode,
                            FnT&& fn)
{
 return detail::for_each_row(scan<ValueT>(std::move(txn), std::move(selection), mode), fn);
}

// 显式事务未指定模式时使用可串行化读取。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_consumer<FnT, ValueT>
inline std::size_t for_each(transaction_handle txn, SelectionT selection, FnT&& fn)
{
 return for_each<ValueT>(std::move(txn), std::move(selection), read_mode::serializable,
                         std::forward<FnT>(fn));
}

// 托管逐行消费在窗口读取的重试范围外执行用户回调。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_consumer<FnT, ValueT>
inline std::size_t for_each(database_handle dbh, SelectionT selection, const read_mode mode,
                            FnT&& fn)
{
 return detail::for_each_row(scan<ValueT>(std::move(dbh), std::move(selection), mode), fn);
}

// 数据库入口默认每个窗口使用可串行化读取，窗口间仍为独立事务。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_consumer<FnT, ValueT>
inline std::size_t for_each(database_handle dbh, SelectionT selection, FnT&& fn)
{
 return for_each<ValueT>(std::move(dbh), std::move(selection), read_mode::serializable,
                         std::forward<FnT>(fn));
}

// 在显式事务中逐行转换并写入外部迭代器，返回推进后的位置。
template <typename ValueT = std::string, typename FnT, typename OutIterT,
          query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::output_iterator<OutIterT, detail::row_transform_result_t<ValueT, FnT>>
inline OutIterT transform(transaction_handle txn, SelectionT selection, OutIterT out,
                          const read_mode mode, FnT&& fn)
{
 // 同步驱动当前事务的扫描，转换异常不会撤回已写出的值。
 detail::for_each_row(scan<ValueT>(std::move(txn), std::move(selection), mode),
                      [&fn, &out](auto&& row) {
                       // 每行调用一次转换函数，并把结果交给下一输出位置。
                       *out++ = std::invoke(fn, std::move(row));
                      });

 // 调用方可从这个迭代器继续追加结果。
 return out;
}

// 省略模式时按可串行化方式将显式事务的转换结果写到迭代器。
template <typename ValueT = std::string, typename FnT, typename OutIterT,
          query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::output_iterator<OutIterT, detail::row_transform_result_t<ValueT, FnT>>
inline OutIterT transform(transaction_handle txn, SelectionT selection, OutIterT out, FnT&& fn)
{
 return transform<ValueT>(std::move(txn), std::move(selection), std::move(out),
                          read_mode::serializable, std::forward<FnT>(fn));
}

// 在同一事务中把转换返回值按扫描顺序收集到向量。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::constructible_from<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>,
           detail::row_transform_result_t<ValueT, FnT>> and
         std::move_constructible<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>>
[[nodiscard]] auto transform(transaction_handle txn, SelectionT selection, const read_mode mode,
                             FnT&& fn)
{
 // 去掉引用和限定符，使向量按值存储转换结果。
 using result_t = std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>;

 std::vector<result_t> out;
 // 复用迭代器重载向局部向量尾部追加，完成后才返回整份结果。
 transform<ValueT>(std::move(txn), std::move(selection), std::back_inserter(out), mode,
                   std::forward<FnT>(fn));

 return out;
}

// 默认按可串行化模式收集显式事务的逐行转换结果。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::constructible_from<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>,
           detail::row_transform_result_t<ValueT, FnT>> and
         std::move_constructible<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>>
[[nodiscard]] auto transform(transaction_handle txn, SelectionT selection, FnT&& fn)
{
 return transform<ValueT>(std::move(txn), std::move(selection), read_mode::serializable,
                          std::forward<FnT>(fn));
}

// 托管扫描逐行写入外部迭代器，转换本身不参与窗口读取重试。
template <typename ValueT = std::string, typename FnT, typename OutIterT,
          query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::output_iterator<OutIterT, detail::row_transform_result_t<ValueT, FnT>>
inline OutIterT transform(database_handle dbh, SelectionT selection, OutIterT out,
                          const read_mode mode, FnT&& fn)
{
 // 按需取得各事务窗口中的行，再同步调用转换函数。
 detail::for_each_row(scan<ValueT>(std::move(dbh), std::move(selection), mode),
                      [&fn, &out](auto&& row) {
                       // 立即交付当前转换结果，后续窗口失败不会回滚此前输出。
                       *out++ = std::invoke(fn, std::move(row));
                      });

 // 返回跨所有窗口推进后的输出位置。
 return out;
}

// 托管迭代器输出默认对各窗口使用可串行化读取。
template <typename ValueT = std::string, typename FnT, typename OutIterT,
          query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::output_iterator<OutIterT, detail::row_transform_result_t<ValueT, FnT>>
inline OutIterT transform(database_handle dbh, SelectionT selection, OutIterT out, FnT&& fn)
{
 return transform<ValueT>(std::move(dbh), std::move(selection), std::move(out),
                          read_mode::serializable, std::forward<FnT>(fn));
}

// 逐窗口转换托管扫描结果，将所有返回值收集在一个向量中。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::constructible_from<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>,
           detail::row_transform_result_t<ValueT, FnT>> and
         std::move_constructible<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>>
[[nodiscard]] auto transform(database_handle dbh, SelectionT selection, const read_mode mode,
                             FnT&& fn)
{
 // 用去除引用和限定符后的结果类型保存每行的转换值。
 using result_t = std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>;

 std::vector<result_t> out;
 // 通过尾插迭代器累积各窗口结果，途中异常会销毁局部向量。
 transform<ValueT>(std::move(dbh), std::move(selection), std::back_inserter(out), mode,
                   std::forward<FnT>(fn));

 return out;
}

// 省略读取模式时按托管扫描的默认可串行化方式收集转换值。
template <typename ValueT = std::string, typename FnT, query::expression SelectionT>
requires detail::row_invocable<FnT, ValueT> and
         std::constructible_from<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>,
           detail::row_transform_result_t<ValueT, FnT>> and
         std::move_constructible<
           std::remove_cvref_t<detail::row_transform_result_t<ValueT, FnT>>>
[[nodiscard]] auto transform(database_handle dbh, SelectionT selection, FnT&& fn)
{
 return transform<ValueT>(std::move(dbh), std::move(selection), read_mode::serializable,
                          std::forward<FnT>(fn));
}

// 显式事务只登记匹配键的清除操作，调用方负责提交和失败恢复。
template <typename ValueT = std::string, typename PredT, query::expression SelectionT>
requires detail::row_predicate<PredT, ValueT>
inline std::size_t erase_if(::ceph::libfdb::transaction_handle txn,
                            SelectionT selection, PredT&& pred)
{
 // 在传入事务上完成扫描与删除，中途抛错时此前登记的操作仍属于该事务。
 return detail::erase_matching_rows(txn, std::move(selection),
  [&pred](const FDBKeyValue& pair) {
   // 将原生记录解码成只读行，供调用方按业务值判断。
   const auto row = detail::to_decoded_kv_pair<ValueT>(pair);
   // 谓词为真才清除该行对应的原始键。
   return bool(std::invoke(pred, row));
  });
}

// 数据库级删除在同一事务内完成扫描和清除，提交成功后返回本轮数量。
template <typename ValueT = std::string, typename PredT, query::expression SelectionT>
requires detail::row_predicate<PredT, ValueT>
inline std::size_t erase_if(::ceph::libfdb::database_handle dbh,
                            SelectionT selection, PredT&& pred)
{
 // 原生读写或提交失败可使整个扫描重放，谓词可能被多次调用。
 return detail::in_transaction(std::move(dbh),
  [selection = std::move(selection), &pred](auto& txn) {
   // 每轮从原选择范围开始，删除计数也从零重新计算。
   return detail::erase_matching_rows(txn, selection,
    // 只包装解码和用户判断，防止其中抛出的原生错误被误当成数据库故障重试。
    detail::invoke_user_callback(std::in_place, [&pred](const FDBKeyValue& pair) {
     // 在原生窗口有效期间生成谓词需要的只读键值对。
     const auto row = detail::to_decoded_kv_pair<ValueT>(pair);
     // 将判断结果交给外层清除逻辑，实际数据库操作留在包装之外。
     return bool(std::invoke(pred, row));
    }));
  });
}

} // namespace ceph::libfdb

#endif
