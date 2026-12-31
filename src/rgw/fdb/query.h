// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_FDB_QUERY_H
#define CEPH_FDB_QUERY_H

#include "common/container_concepts.h"
#include "interval.h"
#include "fdb_errors.h"

#include <string>
#include <vector>
#include <optional>
#include <stdexcept>
#include <string_view>

#include <cstddef>
#include <utility>
#include <compare>
#include <concepts>
#include <functional>
#include <type_traits>

/* libfdb queries are small expression trees over FoundationDB's lexicographic
 * keyspace. The interval algebra is generic and option-free; this header adapts
 * it to executable FoundationDB ranges and preserves select compatibility. */
namespace ceph::libfdb::query {

// 复用通用区间运算，只在转换为扫描区间时处理 FDB 的边界和选项。
namespace core = ::ceph::libfdb::interval;

/* These options are passed through to FoundationDB. result_limit is a range-read
 * limit requested from the server, not a local post-filter limit. */
// 同一表达式产生的各段共用一组范围读取参数。
struct query_options final
{
 // 每次请求最多取多少行，零表示不设上限，游标仍可继续翻页。
 int result_limit = 0;          // FDB range-read limit (0 == unlimited)

 // 单次读取的目标字节数，零表示不指定目标。
 int target_bytes = 0;          // FDB range-read target bytes (0 == unlimited)

 // 逆序时既要倒排各段，也要从每段的高端开始读。
 bool reverse_order = false;

 // 默认由迭代模式结合当前段的请求轮次控制批量。
 FDBStreamingMode streaming_mode = FDB_STREAMING_MODE_ITERATOR;

 // 交集与并集合并配置时逐项比较，方向和流式模式也参与判断。
 constexpr bool operator==(const query_options&) const noexcept = default;
};

// 给区间算法提供二进制键的比较、前缀和普通键空间边界。
struct byte_string_domain final
{
 // 用带长度的字符串保存键，内部零字节也参与比较。
 using value_type = std::string;

 // Ordinary FDB keys occupy the closed-open byte interval ["", "\xFF").
 // 空串本身是普通键空间中可包含的最小键。
 static constexpr std::string minimum_key()
 {
  return {};
 }

 // 单字节 FF 是普通键的排他上界，视图借用静态字面量。
 static constexpr std::string_view keyspace_limit_view()
 {
  return std::string_view("\xFF", 1);
 }

 // 构造需要自行持有端点的区间时复制上界。
 static constexpr std::string keyspace_limit()
 {
  return std::string(keyspace_limit_view());
 }

 // Keys beginning with 0xFF belong to FoundationDB's reserved keyspace:
 // 只检查首字节，键中间的 FF 不会使其成为保留键。
 static constexpr bool is_reserved_key(const std::string_view key) noexcept
 {
  return key.starts_with('\xFF');
 }

 // 按字节字典序比较，公共部分相同时较短的键排在前面。
 static constexpr std::strong_ordering compare(const std::string_view lhs,
                                               const std::string_view rhs) noexcept
 {
  return lhs <=> rhs;
 }

 // 空前缀匹配所有键，交给上层决定实际扫描范围。
 static constexpr bool empty_prefix(const std::string_view prefix) noexcept
 {
  return prefix.empty();
 }

 // 求整个前缀集合的排他上界，例如字节串 61 FF 的上界是 62。
 static constexpr std::optional<std::string> successor(const std::string_view prefix)
 {
  constexpr unsigned char max_byte = 0xFF;

  // 从末尾寻找能加一的字节，越过的尾部在新上界中全部舍去。
  for (auto i = prefix.rbegin(); i != prefix.rend(); ++i) {
   // 转为无符号值，避免高位字节在比较和进位时被当成负数。
   const auto byte = static_cast<unsigned char>(*i);

   // FF 已无更大的单字节值，只能向左进位。
   if (max_byte == byte) {
    continue;
   }

   // 反向迭代器的基位置恰好位于要递增的字节之后。
   auto out = std::string(prefix.begin(), i.base());
   // 递增保留下来的末字节，使所有同前缀扩展都排在上界之前。
   out.back() = static_cast<char>(1 + byte);

   return out;
  }

  // 空串或全 FF 串找不到可进位的位置。
  return std::nullopt;
 }
};

// 自持键值的边界可独立于输入区间保存。
using boundary = core::boundary<byte_string_domain>;
// 借用边界只在原键仍有效时使用。
using boundary_ref = core::boundary_ref<byte_string_domain>;
// 纯区间只描述键集合，执行选项由外层另行携带。
using core_interval = core::query<byte_string_domain>;

// User-facing query helpers are clamped to ordinary FDB keyspace:
// 把通用区间的讨论范围限定到包含空键、排除 FF 的普通键空间。
constexpr core_interval keyspace()
{
 return core_interval::closed_open(byte_string_domain::minimum_key(),
                                   byte_string_domain::keyspace_limit());
}

// Return the finite byte-string successor when one exists:
// 给单前缀构造器提供必有值的上界，无法表示时抛出参数错误。
constexpr std::string successor(const std::string_view prefix)
{
 // 空前缀按普通键全集处理，直接在保留区之前停止。
 if (prefix.empty()) {
  return byte_string_domain::keyspace_limit();
 }

 // 非空前缀先按字节进位，此处尚未裁剪保留区。
 if (auto upper = byte_string_domain::successor(prefix)) {
  return std::move(*upper);
 }

 // 非空且全为 FF 时不能构造有限上界。
 throw libfdb_exception(std::errc::invalid_argument, "requested prefix has no finite successor");
}

// 将端点字节和是否包含该键一起传给区间构造器。
struct interval_bound final
{
 // 复制键内容，使端点可以比输入视图活得更久。
 std::string key;
 // 为真时与该端点相等的键也满足这一侧的条件。
 bool inclusive;

 // 接受库支持的不同键类型，统一按字节视图复制。
 explicit constexpr interval_bound(const concepts::libfdb_key auto& key_value,
                                   const bool is_inclusive)
  : key(::ceph::libfdb::detail::as_libfdb_key_view(key_value)),
    inclusive(is_inclusive)
 {}

 // 同一个键的开端点和闭端点代表不同的约束。
 constexpr bool operator==(const interval_bound&) const noexcept = default;
};

// 闭端点允许取到给定键。
constexpr interval_bound closed(const concepts::libfdb_key auto& key)
{
 return interval_bound(key, true);
}

// 开端点排除给定键本身。
constexpr interval_bound open(const concepts::libfdb_key auto& key)
{
 return interval_bound(key, false);
}

// 前置声明使内部工厂可以按值返回扫描区间。
struct interval;

// 内部转换可直接保留已算好的边界，跳过公开构造器的裁剪。
constexpr interval detail_make_interval(std::string begin_key,
                                        std::string end_key,
                                        bool begin_inclusive,
                                        bool end_inclusive);

// 一段可交给范围读取的选择条件同时持有两个键和执行选项。
struct interval final
{
 // 声明键域，供通用算法检查两个操作数能否组合。
 using domain_type = byte_string_domain;
 // 向区间算法提供借用视图，避免每次比较都复制键。
 using boundary_type = boundary_ref;

 // 下界在逆序扫描时仍是字典序较小的一端。
 std::string begin_key;
 // 上界在逆序续读时随上一批末键向低端移动。
 std::string end_key;
 // 默认包含起点，正向续读时改为排除已返回的末键。
 bool begin_inclusive = true;
 // 默认排除终点，相邻半开区间可以共享分界键。
 bool end_inclusive = false;
 // 每段独立保存读取参数，游标可在副本上调整批量。
 query_options options;

 // 接管两端的字符串，并分别保留调用方指定的开闭性。
 constexpr interval(std::string lower,
                    std::string upper,
                    const bool includes_begin,
                    const bool includes_end)
  : begin_key(std::move(lower)),
    end_key(std::move(upper)),
    begin_inclusive(includes_begin),
    end_inclusive(includes_end)
 {
  // 即使调用方给出保留区内的闭上界，也只能读到普通键末尾。
  normalize_keyspace();
 }

 // 从显式端点同时接收键和包含标志。
 constexpr interval(interval_bound lower, interval_bound upper)
  : begin_key(std::move(lower.key)),
    end_key(std::move(upper.key)),
    begin_inclusive(lower.inclusive),
    end_inclusive(upper.inclusive)
 {
  // 对显式端点同样执行普通键空间限制。
  normalize_keyspace();
 }

 // 两个裸键按左闭右开解释，便于连续切分。
 constexpr interval(const concepts::libfdb_key auto& lower,
                    const concepts::libfdb_key auto& upper)
  : interval(closed(lower), open(upper))
 {}

 // 只指定上端开闭性时，下端仍包含给定键。
 constexpr interval(const concepts::libfdb_key auto& lower,
                    interval_bound upper)
  : interval(closed(lower), std::move(upper))
 {}

 // 只指定下端开闭性时，上端仍排除给定键。
 constexpr interval(interval_bound lower,
                    const concepts::libfdb_key auto& upper)
  : interval(std::move(lower), open(upper))
 {}

 // 单个键按前缀展开，包含前缀本身及其所有普通键扩展。
 constexpr explicit interval(const concepts::libfdb_key auto& prefix)
  : begin_key(::ceph::libfdb::detail::as_libfdb_key_view(prefix)),
    end_key(successor(::ceph::libfdb::detail::as_libfdb_key_view(prefix)))
 {
  // 前缀进位可能刚好到达 FF，须将该端点保持为开界。
  normalize_keyspace();
 }

 // 借用区间保存的下界键，按包含标志构造边界视图。
 constexpr boundary_ref lower() const& noexcept
 {
  // 闭下界允许扫描从完全相等的键开始。
  if (begin_inclusive) {
   return boundary_ref::closed(begin_key);
  }

  // 开下界要求第一个键严格大于起点。
  return boundary_ref::open(begin_key);
 }

 // 禁止从即将析构的临时区间借出下界。
 boundary_ref lower() const&& = delete;

 // 让区间运算看到与扫描一致的上界开闭性。
 constexpr boundary_ref upper() const& noexcept
 {
  // 闭上界保留恰好等于终点的键。
  if (end_inclusive) {
   return boundary_ref::closed(end_key);
  }

  // 开上界在终点键之前停止。
  return boundary_ref::open(end_key);
 }

 // 临时区间销毁后上界视图会悬空。
 boundary_ref upper() const&& = delete;

 // 即使键集合相同，读取参数不同的两个选择器也不相等。
 constexpr bool operator==(const interval& rhs) const noexcept
 {
  return begin_key == rhs.begin_key and
         end_key == rhs.end_key and
         begin_inclusive == rhs.begin_inclusive and
         end_inclusive == rhs.end_inclusive and
         options == rhs.options;
 }

 private:
 // 用私有标签区分内部直接构造与公开的边界规范化。
 struct unchecked_select_t final {};

 // 原样接收四个端点分量，供已处理边界的转换路径使用。
 constexpr interval(unchecked_select_t,
                    std::string lower,
                    std::string upper,
                    const bool includes_begin,
                    const bool includes_end)
  : begin_key(std::move(lower)),
    end_key(std::move(upper)),
    begin_inclusive(includes_begin),
    end_inclusive(includes_end)
 {}

 // 将免裁剪构造限制在此友元入口，选项由转换方补上。
 friend constexpr interval detail_make_interval(std::string lower,
                                                std::string upper,
                                                bool includes_begin,
                                                bool includes_end)
 {
  return interval(unchecked_select_t {},
                  std::move(lower),
                  std::move(upper),
                  includes_begin,
                  includes_end);
 }

 // 只收紧上界，起点落入保留区时由后续判空淘汰该段。
 constexpr void normalize_keyspace()
 {
  // 所有以 FF 开头的终点都折回同一条保留区分界。
  if (byte_string_domain::is_reserved_key(end_key)) {
   end_key = byte_string_domain::keyspace_limit();
   // 必须排除分界键本身，避免闭上界读入保留区。
   end_inclusive = false;
  }
 }
};

// 识别具体选择器，让单段查询可以走直接转换路径。
template <typename T>
concept query_interval =
 std::same_as<std::remove_cvref_t<T>, interval>;

// 限制通用表达式使用相同的字节键域。
template <typename T>
concept byte_interval_expression =
 core::expression<T> &&
 std::same_as<core::expression_domain_t<T>, byte_string_domain>;

// 检查包装类型能否同时提供字节区间表达式和读取选项。
template <typename T>
concept configured_expression =
 requires(const std::remove_cvref_t<T>& configured) {
  typename std::remove_cvref_t<T>::interval_expression_type;
  typename std::remove_cvref_t<T>::domain_type;
  requires byte_interval_expression<
             typename std::remove_cvref_t<T>::interval_expression_type>;
  requires std::same_as<typename std::remove_cvref_t<T>::domain_type,
                        byte_string_domain>;
  { configured.expression } ->
   std::same_as<const typename std::remove_cvref_t<T>::interval_expression_type&>;
  { configured.options } -> std::same_as<const query_options&>;
 };

// 将执行配置附在表达式外层，集合运算只处理内部键范围。
template <byte_interval_expression ExprT>
struct configured final
{
 // 保留内部表达式的具体类型，便于编译期分派。
 using interval_expression_type = ExprT;
 // 对外仍按字节串域参与组合。
 using domain_type = byte_string_domain;

 // 按值持有表达式，后续枚举时才展开各段。
 ExprT expression;
 // 展开后把同一份配置复制到每个结果区间。
 query_options options;
};

// 对外查询接口同时接受裸表达式和带选项的包装。
template <typename T>
concept expression =
 byte_interval_expression<T> || configured_expression<T>;

// 排除具体单段类型，避免和单段重载竞争。
template <typename T>
concept non_interval_expression =
 expression<T> and not query_interval<T>;

namespace detail {

// 借用输入键的字节序列，只供输入仍存活的路径使用。
constexpr std::string_view key_view(const concepts::libfdb_key auto& key)
{
 return ::ceph::libfdb::detail::as_libfdb_key_view(key);
}

// 为需要跨调用保存的端点建立独立键副本。
constexpr std::string key_string(const concepts::libfdb_key auto& key)
{
 return std::string(key_view(key));
}

// Clamp an executable selector to ordinary FDB keyspace:
// 执行前在副本上重新约束上界，覆盖直接修改公开字段的情况。
constexpr interval clamp_to_keyspace(interval x)
{
 // 上界进入保留区时统一截断为不含 FF 的终点。
 if (byte_string_domain::is_reserved_key(x.end_key)) {
  x.end_key = byte_string_domain::keyspace_limit();
  x.end_inclusive = false;
 }

 return x;
}

// 根据端点顺序和开闭标志判断选择器是否为空。
constexpr bool is_empty_select(const interval& x)
{
 const auto order =
  byte_string_domain::compare(std::string_view(x.begin_key),
                              std::string_view(x.end_key));

 // 两端不等时，只有下界大于上界才按倒置区间处理。
 if (std::strong_ordering::equal != order) {
  return std::strong_ordering::greater == order;
 }

 // 两端相同须同时闭合才留下一个键。
 return not (x.begin_inclusive and x.end_inclusive);
}

// 将通用边界转为自持键的选择器，有限端点在此原样保留。
template <core::boundary_view_for<byte_string_domain> LowerT,
          core::boundary_view_for<byte_string_domain> UpperT>
constexpr interval to_unchecked_select(const LowerT& lower,
                                       const UpperT& upper,
                                       const query_options& options)
{
 // Core infinity is algebraic; libfdb lowers it to ordinary FDB keyspace.
 // 负无穷映射到闭合空键，正无穷映射到排他的 FF。
 auto out = ::ceph::libfdb::query::detail_make_interval(
  lower.finite() ? std::string(lower.finite_key()) : std::string(),
  upper.finite() ? std::string(upper.finite_key()) : byte_string_domain::keyspace_limit(),
  core::boundary_kind::negative_infinity == lower.kind() || lower.inclusive(),
  upper.finite() && upper.inclusive());
 // 复制表达式的读取配置，避免丢失反向或限量要求。
 out.options = options;

 return out;
}

// 从两个边界生成选择器时再截断落入保留区的上界。
template <core::boundary_view_for<byte_string_domain> LowerT,
          core::boundary_view_for<byte_string_domain> UpperT>
constexpr interval to_select(const LowerT& lower,
                             const UpperT& upper,
                             const query_options& options)
{
 return clamp_to_keyspace(to_unchecked_select(lower, upper, options));
}

// 将通用区间视图转换为带指定选项的单段查询。
template <core::interval_view IntervalT>
constexpr interval to_select(const IntervalT& x, const query_options& options)
{
 // 空集统一表示为左闭右开的同一空键，保留原读取选项。
 if (core::is_empty(x)) {
  return to_select(boundary::closed(""), boundary::open(""), options);
 }

 // 非空时分别读取两端，保留各自的开闭性。
 return to_select(x.lower(), x.upper(), options);
}

// 提取执行配置，让纯代数表达式也可参与选项合并。
template <expression ExprT>
constexpr query_options options_of(const ExprT& expr)
{
 // 只有携带匹配类型的选项成员时才读取它。
 if constexpr (requires { { expr.options } -> std::same_as<const query_options&>; }) {
  return expr.options;
 }

 // 裸表达式按默认配置参与组合。
 return {};
}

// 交集和并集需要为整个结果确定一套一致的读取配置。
template <expression LHS_T, expression RHS_T>
constexpr query_options combined_options(const LHS_T& lhs, const RHS_T& rhs)
{
 const auto left = options_of(lhs);
 const auto right = options_of(rhs);

 // 双方一致或右侧未配置时沿用左侧。
 if (left == right or right == query_options {}) {
  return left;
 }
 // 左侧未配置时允许右侧决定扫描行为。
 if (left == query_options {}) {
  return right;
 }

 // 两套不同的非默认配置不能逐字段拼接。
 throw libfdb_exception(std::errc::invalid_argument,
   "conflicting query options; configure operands consistently");
}

// 解开配置包装并保留值类别，让右值的内部表达式可被移走。
template <expression ExprT>
requires configured_expression<std::remove_cvref_t<ExprT>>
constexpr decltype(auto) core_expression_of(ExprT&& expr)
{
 return (std::forward<ExprT>(expr).expression);
}

// 未包装的查询本身就能交给区间算法。
template <expression ExprT>
requires (!configured_expression<std::remove_cvref_t<ExprT>>)
constexpr decltype(auto) core_expression_of(ExprT&& expr)
{
 return std::forward<ExprT>(expr);
}

// 未知表达式形状默认不能证明已限制在普通键空间。
template <typename ExprT>
struct is_keyspace_bounded : std::false_type {};

// 将公开选择器视为已受普通键上界约束。
template <>
struct is_keyspace_bounded<interval> : std::true_type {};

// 附加读取配置不会扩大键集合。
template <byte_interval_expression ExprT>
struct is_keyspace_bounded<configured<ExprT>> : is_keyspace_bounded<ExprT> {};

// 差集只能删去左侧的键，沿用左侧的范围保证。
template <byte_interval_expression LHS_T, byte_interval_expression RHS_T>
struct is_keyspace_bounded<core::detail::difference_expr<LHS_T, RHS_T>>
 : is_keyspace_bounded<LHS_T>
{};

// 交集是任一操作数的子集，一侧有界即可。
template <byte_interval_expression LHS_T, byte_interval_expression RHS_T>
struct is_keyspace_bounded<core::detail::intersection_expr<LHS_T, RHS_T>>
 : std::bool_constant<is_keyspace_bounded<LHS_T>::value ||
                      is_keyspace_bounded<RHS_T>::value>
{};

// 并集可能保留任一侧的键，两侧都须有界。
template <byte_interval_expression LHS_T, byte_interval_expression RHS_T>
struct is_keyspace_bounded<core::detail::set_union_expr<LHS_T, RHS_T>>
 : std::bool_constant<is_keyspace_bounded<LHS_T>::value &&
                      is_keyspace_bounded<RHS_T>::value>
{};

// 忽略引用和限定符后选择关系判断的快捷路径。
template <typename ExprT>
inline constexpr bool is_keyspace_bounded_v =
 is_keyspace_bounded<std::remove_cvref_t<ExprT>>::value;

// 覆盖外层配置时只保留一层包装。
template <expression ExprT>
constexpr auto configure(ExprT&& expr, const query_options& options)
{
 // 先取出内部表达式，再让新包装独立持有它。
 auto core_expr = core_expression_of(std::forward<ExprT>(expr));

 return configured<std::remove_cvref_t<decltype(core_expr)>> {
  .expression = std::move(core_expr),
  .options = options
 };
}

// 将原查询的执行参数带到新算出的键集合上。
template <expression OptionsT, byte_interval_expression ExprT>
constexpr auto with_options_of(const OptionsT& options_source, ExprT&& expr)
{
 return configure(std::forward<ExprT>(expr), options_of(options_source));
}

// 把通用算法逐段输出的边界适配为扫描选择器。
template <typename SinkT>
struct select_interval_sink final
{
 // 同步借用调用方的接收器，让各段写入同一份状态。
 std::remove_reference_t<SinkT>& sink;
 // 保存本轮枚举共用的读取参数。
 query_options options;

 // 收到完整区间时复制两端并立即交给接收器。
 template <core::interval_view IntervalT>
 constexpr void operator()(const IntervalT& x)
 {
  std::invoke(sink, to_unchecked_select(x.lower(), x.upper(), options));
 }

 // 算法直接给出两个边界时可省去中间区间对象。
 template <core::boundary_view_for<byte_string_domain> LowerT,
           core::boundary_view_for<byte_string_domain> UpperT>
 constexpr void emit_interval(const LowerT& lower, const UpperT& upper)
 {
  std::invoke(sink, to_unchecked_select(lower, upper, options));
 }
};

} // namespace detail

// 复制下端点，供脱离源区间后重新组合。
constexpr interval_bound begin_bound(const interval& x)
{
 return interval_bound(x.begin_key, x.begin_inclusive);
}

// 复制上端点并保留是否包含终点的约束。
constexpr interval_bound end_bound(const interval& x)
{
 return interval_bound(x.end_key, x.end_inclusive);
}

// 先将上界限制到普通键空间，再判断剩余范围。
constexpr bool is_empty(const interval& x)
{
 return detail::is_empty_select(detail::clamp_to_keyspace(x));
}

// 用同键左闭右开表示空集，连空键也不匹配。
constexpr interval empty()
{
 return interval(closed(""), open(""));
}

// 全集只覆盖普通键，保留区从排他上界开始。
constexpr interval universal()
{
 // libfdb user-facing "universal" lowers the algebraic meaning to FDB key-space:
 return detail_make_interval(byte_string_domain::minimum_key(),
                             byte_string_domain::keyspace_limit(),
                             true,
                             false);
}

// 只认标准全集的端点形状，读取方向和限量不影响判断。
constexpr bool is_universal(const interval& x)
{
 // This is a selector-shape check, not full expression normalization.
 return x.begin_key.empty() and x.end_key == byte_string_domain::keyspace_limit_view() and
        x.begin_inclusive and not x.end_inclusive;
}

// 精确匹配单个键，不扩展到共享前缀的其他键。
constexpr interval singleton(const concepts::libfdb_key auto& key)
{
 const auto key_view = detail::key_view(key);

 // 保留键没有对应的普通键单点区间。
 if (byte_string_domain::is_reserved_key(key_view)) {
  return empty();
 }

 // 上下界同时闭合才能保留这一键。
 return interval(closed(key_view), closed(key_view));
}

// 将前缀查询转换成一次左闭右开的字节范围选择。
constexpr interval prefix(const concepts::libfdb_key auto& key)
{
 const auto key_view = detail::key_view(key);

 // 空前缀覆盖全部普通键，包括空键。
 if (key_view.empty()) {
  return universal();
 }

 // 保留前缀直接返回空集，全 FF 输入也不会调用抛错的上界函数。
 if (byte_string_domain::is_reserved_key(key_view)) {
  return empty();
 }

 // 找到有限上界时排除这个刚刚进位得到的键。
 if (auto upper = byte_string_domain::successor(key_view)) {
  // Prefix math is pure byte-string math; the final selector is keyspace-clamped.
  return interval(closed(key_view), open(*upper));
 }

 // 无法形成有限区间时不发出任何选择范围。
 return empty();
}

// 按两个显式端点建段，并把空结果规范为标准空区间。
constexpr interval between(interval_bound lower, interval_bound upper)
{
 return detail::to_select(interval(std::move(lower), std::move(upper)), {});
}

// 裸键对采用包含起点、排除终点的默认约定。
constexpr interval between(const concepts::libfdb_key auto& begin_key,
                           const concepts::libfdb_key auto& end_key)
{
 return between(closed(begin_key), open(end_key));
}

// 在单段副本上替换整组参数，保持端点不变。
constexpr interval with_options(interval x, const query_options& options)
{
 x.options = options;
 return x;
}

// 复合查询只替换外层配置，无须先枚举所有分段。
template <expression ExprT>
requires (!query_interval<ExprT>)
constexpr auto with_options(ExprT&& expr, const query_options& options)
{
 return detail::configure(std::forward<ExprT>(expr), options);
}

// 两个单段的交集至多一段，可立即转换并合并选项。
constexpr interval intersection(interval lhs, const interval& rhs)
{
 return detail::to_select(core::intersection(lhs, rhs), detail::combined_options(lhs, rhs));
}

// 含复合操作数时保留区间表达式，以便稍后逐段展开。
template <typename LHS_T, typename RHS_T>
requires expression<LHS_T> and expression<RHS_T> and
        (not (query_interval<LHS_T> and query_interval<RHS_T>))
constexpr auto intersection(LHS_T&& lhs, RHS_T&& rhs)
{
 // 在转发操作数前检查配置冲突。
 const auto options = detail::combined_options(lhs, rhs);
 // 内层只求交，外层保存两侧协商出的选项。
 return detail::configure(
  core::intersection(detail::core_expression_of(std::forward<LHS_T>(lhs)),
                     detail::core_expression_of(std::forward<RHS_T>(rhs))), options);
}

// 从左侧扣除右侧覆盖的键，剩余各段沿用左侧配置。
template <typename LHS_T, typename RHS_T>
requires expression<LHS_T> and expression<RHS_T>
constexpr auto difference(LHS_T&& lhs, RHS_T&& rhs)
{
 // Query options are execution options for compiled ranges, not part of
 // interval algebra; rhs shapes the result but does not emit ranges, so its
 // options wouldn't have a job to do here:
 return detail::with_options_of(lhs,
  core::difference(detail::core_expression_of(std::forward<LHS_T>(lhs)),
                   detail::core_expression_of(std::forward<RHS_T>(rhs))));
}

// 并集按统一配置扫描，重叠范围由区间算法合并。
template <typename LHS_T, typename RHS_T>
requires expression<LHS_T> and expression<RHS_T>
constexpr auto set_union(LHS_T&& lhs, RHS_T&& rhs)
{
 // 先拒绝方向或批量等配置冲突，再组合两个键集合。
 const auto options = detail::combined_options(lhs, rhs);
 return detail::configure(
  core::set_union(detail::core_expression_of(std::forward<LHS_T>(lhs)),
                  detail::core_expression_of(std::forward<RHS_T>(rhs))), options);
}

// 从普通键全集扣除输入范围，补集仍沿用输入的读取选项。
template <expression ExprT>
constexpr auto complement(ExprT&& expr)
{
 // Complements are relative to public libfdb key-space, not algebraic +/-infinity.
 return detail::with_options_of(expr,
  core::difference(universal(),
                   detail::core_expression_of(std::forward<ExprT>(expr))));
}

// 单段查询只在裁剪后非空时调用一次接收器。
template <typename SinkT>
constexpr void for_each_interval(const interval& expr, SinkT&& sink)
{
 // 在副本上截断上界，保留原选择器以便再次执行。
 auto selection = detail::clamp_to_keyspace(expr);

 // 倒置或开闭性导致的空段无需发起范围读取。
 if (detail::is_empty_select(selection)) {
  return;
 }

 // 将可执行段移交给接收器保存或直接使用。
 std::invoke(std::forward<SinkT>(sink), std::move(selection));
}

// 复合查询由通用算法枚举，再逐段附加执行参数。
template <non_interval_expression ExprT, typename SinkT>
constexpr void for_each_interval(const ExprT& expr, SinkT&& sink)
{
 // 让所有输出段复用同一个接收器和同一组选项。
 detail::select_interval_sink<SinkT> emit { sink, detail::options_of(expr) };

 // 展开内部集合表达式，接收器直接转换算法给出的边界。
 core::for_each_interval(detail::core_expression_of(expr), emit);
}

// 将逐段输出收集成动态数组，便于后续多次遍历。
template <expression ExprT>
constexpr auto compile_intervals(const ExprT& expr)
{
 std::vector<interval> out;
 // 按表达式形状预留空间，预留数不会限制实际段数。
 out.reserve(core::interval_view<ExprT> ? 1 : 4);

 // 每发出一段就移入结果，保留算法的枚举顺序。
 for_each_interval(expr, [&out](interval x) {
  ceph::util::emplace_append(out, std::move(x));
 });

 return out;
}

// 固定容量版本以段数为上限，超限时整次编译失败。
template <std::size_t Capacity, expression ExprT>
constexpr auto compile_intervals(const ExprT& expr)
{
 // 空区间用于初始化存储槽，不计入已输出段数。
 core::static_interval_set<byte_string_domain, Capacity, interval> out {empty()};

 // 逐段尝试追加，容量耗尽时不返回截断结果。
 for_each_interval(expr, [&out](interval x) {
  try {
   ceph::util::emplace_append(out, std::move(x));
  // 将容器长度异常转成库可识别的数值过大错误。
  } catch (const std::length_error& error) {
   throw libfdb_exception(std::errc::value_too_large, error.what());
  }
 });

 return out;
}

// 只统计枚举出的区间个数，无须读取数据库中的行。
template <expression ExprT>
constexpr std::size_t interval_count(const ExprT& expr)
{
 std::size_t count = 0;

 for_each_interval(expr, [&count](const interval&) { ++count; });

 return count;
}

// Relationship predicates are bounded to ordinary FoundationDB keyspace.
// Common expression shapes are answered structurally; others use the same
// canonical interval stream as query execution:
// 判断表达式是否没有可输出的区间。
template <expression ExprT>
constexpr bool is_empty_expression(const ExprT& expr)
{
 // 已知范围受限时直接使用核心算法的判空逻辑。
 if constexpr (detail::is_keyspace_bounded_v<ExprT>) {
  return core::is_empty_expression(detail::core_expression_of(expr));
 }

 // 其他形状通过实际枚举的段数判断。
 return 0 == interval_count(expr);
}

// 检查单个键是否属于查询范围，与服务器限量无关。
template <expression ExprT>
constexpr bool contains(const ExprT& expr, const concepts::libfdb_key auto& key)
{
 const auto key_view = detail::key_view(key);

 // 即使通用表达式覆盖保留区，也拒绝保留键。
 if (byte_string_domain::is_reserved_key(key_view)) {
  return false;
 }

 // 用借用键视图检查内部表达式，无须生成所有扫描段。
 return core::contains(detail::core_expression_of(expr), key_view);
}

// 判断两组键是否有公共部分。
template <expression LHS_T, expression RHS_T>
constexpr bool intersects(const LHS_T& lhs, const RHS_T& rhs)
{
 // 两侧均受限时直接比较内部表达式，跳过配置合并。
 if constexpr (detail::is_keyspace_bounded_v<LHS_T> &&
               detail::is_keyspace_bounded_v<RHS_T>) {
  return core::intersects(detail::core_expression_of(lhs), detail::core_expression_of(rhs));
 }

 // 回退路径构造交集再判空，组合时还会检查选项冲突。
 return not is_empty_expression(intersection(lhs, rhs));
}

// 两个集合没有任何交点才算互斥。
template <expression LHS_T, expression RHS_T>
constexpr bool is_disjoint(const LHS_T& lhs, const RHS_T& rhs)
{
 return not intersects(lhs, rhs);
}

// 判断内层集合是否完全被外层覆盖。
template <expression LHS_T, expression RHS_T>
constexpr bool encloses(const LHS_T& outer, const RHS_T& inner)
{
 // 两侧均受限时由通用算法直接判断包含关系。
 if constexpr (detail::is_keyspace_bounded_v<LHS_T> &&
               detail::is_keyspace_bounded_v<RHS_T>) {
  return core::encloses(detail::core_expression_of(outer), detail::core_expression_of(inner));
 }

 // 从内层扣除外层后若有剩余，就存在未覆盖的键。
 return is_empty_expression(difference(inner, outer));
}

// 构造持有键副本的通用闭边界。
constexpr boundary closed_bound(const concepts::libfdb_key auto& key)
{
 return boundary::closed(detail::key_string(key));
}

// 构造持有键副本的通用开边界。
constexpr boundary open_bound(const concepts::libfdb_key auto& key)
{
 return boundary::open(detail::key_string(key));
}

// 生成可用作下限的端点，允许等于给定键。
constexpr auto lower_at_or_after(const concepts::libfdb_key auto& key)
{
 return core::lower_at_or_after<byte_string_domain>(detail::key_string(key));
}

// 生成严格下限，续读时可跳过已消费的键。
constexpr auto lower_after(const concepts::libfdb_key auto& key)
{
 return core::lower_after<byte_string_domain>(detail::key_string(key));
}

// 生成允许等于给定键的上限端点。
constexpr auto upper_at_or_before(const concepts::libfdb_key auto& key)
{
 return core::upper_at_or_before<byte_string_domain>(detail::key_string(key));
}

// 生成严格上限，排除分界键。
constexpr auto upper_before(const concepts::libfdb_key auto& key)
{
 return core::upper_before<byte_string_domain>(detail::key_string(key));
}

// 用有方向的端点构造区间后转换到普通键空间。
constexpr auto between(core::lower_endpoint<byte_string_domain> lower,
                       core::upper_endpoint<byte_string_domain> upper)
{
 return detail::to_select(core::between(std::move(lower), std::move(upper)), {});
}

// 只给下限时向上延伸至保留区之前。
constexpr auto from(core::lower_endpoint<byte_string_domain> lower)
{
 // The missing upper side means public libfdb universal, not algebraic +infinity.
 return detail::to_select(core::from(std::move(lower)), {});
}

// 只给上限时从普通键空间的最小键开始。
constexpr auto until(core::upper_endpoint<byte_string_domain> upper)
{
 // The missing lower side means public libfdb universal, not algebraic -infinity.
 return detail::to_select(core::until(std::move(upper)), {});
}

// 精确选中一个普通键，保留键得到空集。
constexpr auto at(const concepts::libfdb_key auto& key)
{
 return singleton(key);
}

// 选取从给定键开始的后缀范围，包含起点。
constexpr auto at_or_after(const concepts::libfdb_key auto& key)
{
 return from(lower_at_or_after(key));
}

// 只选严格大于给定键的部分。
constexpr auto after(const concepts::libfdb_key auto& key)
{
 return from(lower_after(key));
}

// 选取直到给定键为止的范围，包含终点。
constexpr auto at_or_before(const concepts::libfdb_key auto& key)
{
 return until(upper_at_or_before(key));
}

// 只选严格小于给定键的部分。
constexpr auto before(const concepts::libfdb_key auto& key)
{
 return until(upper_before(key));
}

// 两端均允许相等，端点相同时可形成单点。
constexpr auto closed_between(const concepts::libfdb_key auto& lower,
                              const concepts::libfdb_key auto& upper)
{
 return between(lower_at_or_after(lower), upper_at_or_before(upper));
}

// 两端都排除，只保留严格位于中间的键。
constexpr auto open_between(const concepts::libfdb_key auto& lower,
                            const concepts::libfdb_key auto& upper)
{
 return between(lower_after(lower), upper_before(upper));
}

// 用闭下限收窄已有查询，不会把起点之前的键带入结果。
template <expression ExprT>
constexpr auto starting_at(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return intersection(std::forward<ExprT>(expr), at_or_after(key));
}

// 与严格下限求交，正向翻页时跳过上一页末键。
template <expression ExprT>
constexpr auto starting_after(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return intersection(std::forward<ExprT>(expr), after(key));
}

// 将结果截到指定键并允许保留该键。
template <expression ExprT>
constexpr auto ending_at(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return intersection(std::forward<ExprT>(expr), at_or_before(key));
}

// 反向续读可用严格上限去掉已返回的末键。
template <expression ExprT>
constexpr auto ending_before(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return intersection(std::forward<ExprT>(expr), before(key));
}

// 只移除精确键，同前缀的更长键仍可保留。
template <expression ExprT>
constexpr auto without(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return difference(std::forward<ExprT>(expr), at(key));
}

// 一并去掉前缀本身及其所有扩展键。
template <expression ExprT>
constexpr auto without_prefix(ExprT&& expr, const concepts::libfdb_key auto& key)
{
 return difference(std::forward<ExprT>(expr), prefix(key));
}

// 在前缀范围内从游标处开始，游标命中时保留该行。
constexpr auto prefix_starting_at(const concepts::libfdb_key auto& prefix_key,
                                  const concepts::libfdb_key auto& cursor)
{
 return starting_at(prefix(prefix_key), cursor);
}

// 在前缀范围内排除游标及之前的键，避免跨页重复。
constexpr auto prefix_starting_after(const concepts::libfdb_key auto& prefix_key,
                                     const concepts::libfdb_key auto& cursor)
{
 return starting_after(prefix(prefix_key), cursor);
}

} // namespace ceph::libfdb::query

namespace ceph::libfdb {

// 兼容接口沿用携带开闭标志的端点类型。
using range_endpoint = query::interval_bound;
// 扫描入口的选择器就是附有读取选项的单段区间。
using select = query::interval;

// 将旧接口的包含语义映射为闭端点。
constexpr range_endpoint inclusive(const concepts::libfdb_key auto& key)
{
 return query::closed(key);
}

// 将旧接口的排除语义映射为开端点。
constexpr range_endpoint exclusive(const concepts::libfdb_key auto& key)
{
 return query::open(key);
}

} // namespace ceph::libfdb

#endif
