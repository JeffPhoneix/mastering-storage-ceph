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

#ifndef CEPH_FDB_INTERVAL_H
#define CEPH_FDB_INTERVAL_H

#include "common/container_concepts.h"

#include <array>
#include <vector>
#include <optional>

#include <ranges>
#include <iterator>
#include <algorithm>

#include <cstddef>
#include <cstdint>
#include <utility>
#include <compare>
#include <concepts>
#include <stdexcept>
#include <functional>
#include <type_traits>

// Defines a pure interval algebra used to wrangle ranges over ordered domains; the
// query layer supplies the FoundationDB-specific key domain:
namespace ceph::libfdb::interval {

// 有序域提供可复制的键和强序比较，区间算法无需了解键的编码。
template <typename DomainT>
concept ordered_domain =
 requires(const typename DomainT::value_type& lhs,
          const typename DomainT::value_type& rhs) {
  typename DomainT::value_type;
  requires std::copy_constructible<typename DomainT::value_type>;
  { DomainT::compare(lhs, rhs) } -> std::same_as<std::strong_ordering>;
 };

// 前缀查询还需域提供排他上界，空结果表示没有这样的有限上界。
template <typename DomainT>
concept successor_domain =
 ordered_domain<DomainT> &&
 requires(const typename DomainT::value_type& value) {
  { DomainT::successor(value) } -> std::same_as<std::optional<typename DomainT::value_type>>;
 };

namespace detail {

// 用标记识别尚未展开为单个区间的集合表达式。
struct expression_tag {};

// 上下界检查的比较方向相反，域必须支持键与待查值双向比较。
template <typename DomainT, typename ValueT>
concept comparable_value =
 ordered_domain<DomainT> &&
 requires(const typename DomainT::value_type& key, const ValueT& value) {
  { DomainT::compare(key, value) } -> std::same_as<std::strong_ordering>;
  { DomainT::compare(value, key) } -> std::same_as<std::strong_ordering>;
 };

} // namespace detail

// 枚举顺序参与位置比较，所有有限键都排在两个无穷端之间。
enum struct boundary_kind : std::uint8_t
{
 // 负无穷表示向左无界。
 negative_infinity,
 // 有限位置另由键值和开闭标志描述。
 finite,
 // 正无穷表示向右无界。
 positive_infinity
};

// 预先声明持有键的边界类型，供视图转换时构造结果。
template <ordered_domain DomainT>
class boundary;

namespace detail {

// 让持有键和借用键的边界共用同一套开闭判断。
struct boundary_view_ops
{
 // 基类没有状态，派生类的默认比较仍可比较基类部分。
 constexpr bool operator==(const boundary_view_ops&) const = default;

 // 只有有限端点允许读取对应的键。
 constexpr bool finite(this const auto& self) noexcept
 {
  return boundary_kind::finite == self.kind();
 }

 // 把当前端点当作下界，判断候选值能否通过左侧限制。
 template <typename SelfT, typename ValueT>
 requires comparable_value<typename std::remove_cvref_t<SelfT>::domain_type, ValueT>
 constexpr bool allows_after(this const SelfT& self, const ValueT& value)
 {
  using domain_type = typename std::remove_cvref_t<SelfT>::domain_type;

  // 负无穷下界放行所有有限值。
  if (boundary_kind::negative_infinity == self.kind()) {
   return true;
  }

  // 没有有限值能越过正无穷下界。
  if (boundary_kind::positive_infinity == self.kind()) {
   return false;
  }

  // 下界严格小于候选值时放行，同值时仅闭端放行。
  const auto order = domain_type::compare(self.finite_key(), value);
  return std::strong_ordering::less == order ||
         (std::strong_ordering::equal == order && self.inclusive());
 }

 // 把当前端点当作上界，判断候选值能否通过右侧限制。
 template <typename SelfT, typename ValueT>
 requires comparable_value<typename std::remove_cvref_t<SelfT>::domain_type, ValueT>
 constexpr bool allows_before(this const SelfT& self, const ValueT& value)
 {
  using domain_type = typename std::remove_cvref_t<SelfT>::domain_type;

  // 正无穷上界不限制有限值。
  if (boundary_kind::positive_infinity == self.kind()) {
   return true;
  }

  // 负无穷上界排除所有有限值。
  if (boundary_kind::negative_infinity == self.kind()) {
   return false;
  }

  // 先比较候选值与上界，只有闭上界允许取等。
  const auto order = domain_type::compare(value, self.finite_key());
  return std::strong_ordering::less == order ||
         (std::strong_ordering::equal == order && self.inclusive());
 }

 // 在同一位置生成持有键的新边界，原视图保持不变。
 template <typename SelfT>
 constexpr auto with_inclusive(this const SelfT& self, const bool inclusive)
 {
  using domain_type = typename std::remove_cvref_t<SelfT>::domain_type;

  // 无穷端没有可包含的键，忽略传入的开闭标志。
  if (boundary_kind::negative_infinity == self.kind()) {
   return boundary<domain_type>::negative_infinity();
  }

  // 正无穷也直接保留方向，不能解引用键。
  if (boundary_kind::positive_infinity == self.kind()) {
   return boundary<domain_type>::positive_infinity();
  }

  // 要求包含有限端点时复制为闭边界。
  if (inclusive) {
   return boundary<domain_type>::closed(self.finite_key());
  }

  // 排除该键时保留位置并改为开边界。
  return boundary<domain_type>::open(self.finite_key());
 }
};

} // namespace detail

// 自持有边界用于保存区间结果，脱离原始视图后仍可比较。
template <ordered_domain DomainT>
class boundary final : public detail::boundary_view_ops
{
 public:
 // 域决定比较规则，值类型决定有限端点的存储形式。
 using domain_type = DomainT;
 using value_type = typename DomainT::value_type;

 private:
 // 位置种类区分两个无穷方向与普通键。
 boundary_kind bound_kind = boundary_kind::finite;
 // 仅有限边界保存键，空键值仍可与无穷端区分。
 std::optional<value_type> key;
 // 同键是否通过边界检查由该标志决定。
 bool includes_key = false;

 public:
 // 构造没有有限下限的边界。
 static constexpr boundary negative_infinity() noexcept
 {
  return boundary(boundary_kind::negative_infinity, std::nullopt, false);
 }

 // 构造没有有限上限的边界。
 static constexpr boundary positive_infinity() noexcept
 {
  return boundary(boundary_kind::positive_infinity, std::nullopt, false);
 }

 // 接管键并允许候选值等于它。
 static constexpr boundary closed(value_type key)
 {
  return boundary(boundary_kind::finite, std::move(key), true);
 }

 // 接管键但排除端点本身。
 static constexpr boundary open(value_type key)
 {
  return boundary(boundary_kind::finite, std::move(key), false);
 }

 // 返回位置种类，供比较时先处理无穷端。
 constexpr boundary_kind kind() const noexcept
 {
  return bound_kind;
 }

 // 调用方须先确认有限性，返回引用随边界存活。
 constexpr const value_type& finite_key() const noexcept
 {
  return *key;
 }

 // 查询同一位置的键是否计入区间。
 constexpr bool inclusive() const noexcept
 {
  return includes_key;
 }

 // 相等要求方向、键和开闭状态全部一致。
 constexpr bool operator==(const boundary&) const = default;

 private:
 // 限制构造入口，由工厂保持种类、可选键和开闭状态一致。
 constexpr boundary(const boundary_kind kind,
                    std::optional<value_type> key_value,
                    const bool inclusive)
  : bound_kind(kind),
    key(std::move(key_value)),
    includes_key(inclusive)
 {}
};

// 借用已有键构造轻量边界，使用期间原键必须保持有效。
template <ordered_domain DomainT>
class boundary_ref final : public detail::boundary_view_ops
{
 public:
 // 与持有型边界共享域和值类型，允许两者混合比较。
 using domain_type = DomainT;
 using value_type = typename DomainT::value_type;

 private:
 // 用种类区分空指针对应的两个无穷方向。
 boundary_kind bound_kind = boundary_kind::finite;

 // Infinities cannot be keys, so the non-owning pointer is NULL for them.
 // 有限端点仅保存外部键的地址，复制视图不会延长键的寿命。
 const value_type *key = nullptr;

 // 开闭信息独立于借用的键，可单独保存。
 bool includes_key = false;

 public:
 // 无下限视图无需借用键。
 static constexpr boundary_ref negative_infinity() noexcept
 {
  return boundary_ref(boundary_kind::negative_infinity, nullptr, false);
 }

 // 无上限视图也不依赖外部存储。
 static constexpr boundary_ref positive_infinity() noexcept
 {
  return boundary_ref(boundary_kind::positive_infinity, nullptr, false);
 }

 // 借用给定键并将相等的值计入范围。
 static constexpr boundary_ref closed(const value_type& key) noexcept
 {
  return boundary_ref(boundary_kind::finite, &key, true);
 }

 // 借用定位键但不接纳相等的值。
 static constexpr boundary_ref open(const value_type& key) noexcept
 {
  return boundary_ref(boundary_kind::finite, &key, false);
 }

 // 禁用直接绑定普通临时键的两种工厂，避免表达式结束后留下悬空指针。
 static constexpr boundary_ref closed(value_type&&) = delete;
 static constexpr boundary_ref open(value_type&&) = delete;

 // 返回边界方向或有限位置标记。
 constexpr boundary_kind kind() const noexcept
 {
  return bound_kind;
 }

 // 仅当视图有限且原键仍存活时才能解引用。
 constexpr const value_type& finite_key() const noexcept
 {
  return *key;
 }

 // 返回视图记录的端点包含性。
 constexpr bool inclusive() const noexcept
 {
  return includes_key;
 }

 private:
 // 构造借用视图时统一约束无穷端不能闭合。
 constexpr boundary_ref(const boundary_kind kind,
                        const value_type *key_value,
                        const bool inclusive) noexcept
  : bound_kind(kind),
    key(key_value),
    includes_key(boundary_kind::finite == kind and inclusive)
 {}
};

// 要求两种存储形式都能按指定域提供位置、键引用和开闭状态。
template <typename BoundT, typename DomainT>
concept boundary_view_for =
 requires(const std::remove_cvref_t<BoundT>& bound) {
  typename std::remove_cvref_t<BoundT>::domain_type;
  requires std::same_as<typename std::remove_cvref_t<BoundT>::domain_type, DomainT>;
  { bound.kind() } -> std::same_as<boundary_kind>;
  { bound.finite() } -> std::same_as<bool>;
  { bound.finite_key() } -> std::same_as<const typename DomainT::value_type&>;
  { bound.inclusive() } -> std::same_as<bool>;
 };

// 从边界自身推导域，再核实该域有序且接口匹配。
template <typename BoundT>
concept boundary_view =
 requires {
  typename std::remove_cvref_t<BoundT>::domain_type;
  requires ordered_domain<typename std::remove_cvref_t<BoundT>::domain_type>;
  requires boundary_view_for<BoundT, typename std::remove_cvref_t<BoundT>::domain_type>;
 };

// 去除视图的引用与常量限定后取出比较域。
template <boundary_view BoundT>
using boundary_domain_t = typename std::remove_cvref_t<BoundT>::domain_type;

// 按指定开闭状态把任意边界视图转换成独立结果。
template <boundary_view BoundT>
constexpr auto materialize_boundary(const BoundT& bound, const bool inclusive)
{
 using domain_type = boundary_domain_t<BoundT>;

 // 负无穷没有键可复制，直接构造同向边界。
 if (boundary_kind::negative_infinity == bound.kind()) {
  return boundary<domain_type>::negative_infinity();
 }

 // 正无穷保留无上限语义。
 if (boundary_kind::positive_infinity == bound.kind()) {
  return boundary<domain_type>::positive_infinity();
 }

 // 有限且需保留端点本身时复制为闭边界。
 if (inclusive) {
  return boundary<domain_type>::closed(bound.finite_key());
 }

 // 否则复制键并排除相等位置。
 return boundary<domain_type>::open(bound.finite_key());
}

// 未指定新开闭状态时完整保留原视图的语义。
template <boundary_view BoundT>
constexpr auto materialize_boundary(const BoundT& bound)
{
 return materialize_boundary(bound, bound.inclusive());
}

// 将域值移入闭边界，供包含端点的查询使用。
template <ordered_domain DomainT>
constexpr auto closed_bound(typename DomainT::value_type key)
{
 return boundary<DomainT>::closed(std::move(key));
}

// 将域值移入开边界，供排除端点的查询使用。
template <ordered_domain DomainT>
constexpr auto open_bound(typename DomainT::value_type key)
{
 return boundary<DomainT>::open(std::move(key));
}

// 单个区间保存两端及显式空标志，构造时允许传入倒置边界。
template <ordered_domain DomainT>
class query final : public detail::expression_tag
{
 public:
 // 区间的值和持有型边界都由同一个比较域决定。
 using domain_type = DomainT;
 using value_type = typename DomainT::value_type;
 using boundary_type = boundary<DomainT>;

 private:
 // 默认从负无穷开始，不限制最小键。
 boundary_type begin_bound = boundary_type::negative_infinity();
 // 默认延伸到正无穷，不限制最大键。
 boundary_type end_bound = boundary_type::positive_infinity();
 // 显式空集可具有与全集相同的端点，判空时必须另查此位。
 bool is_empty = false;

 public:
 // 默认区间覆盖整个有序域。
 constexpr query() = default;

 // 接管两端但不交换位置，保留反向区间的空集语义。
 constexpr query(boundary_type lower, boundary_type upper)
  : begin_bound(std::move(lower)),
    end_bound(std::move(upper))
 {}

 // 不依赖域中存在特定哨兵键即可表示空集。
 static constexpr query empty() noexcept
 {
  query out;
  // 即使两端无界也让后续遍历跳过本区间。
  out.is_empty = true;

  return out;
 }

 // 使用默认无界且未标空的区间表示全集。
 static constexpr query universal() noexcept
 {
  return query {};
 }

 // 用同键的两个闭端点表示只含一个值的集合。
 static constexpr query singleton(value_type key)
 {
  // 移动下界前先复制一份键供上界持有。
  auto upper_key = key;

  return query(boundary_type::closed(std::move(key)),
               boundary_type::closed(std::move(upper_key)));
 }

 // 构造包含起止键的闭区间，两键相同时保留单点。
 static constexpr query closed(value_type begin_key, value_type end_key)
 {
  return query(boundary_type::closed(std::move(begin_key)),
               boundary_type::closed(std::move(end_key)));
 }

 // 构造两端均排除的开区间。
 static constexpr query open(value_type begin_key, value_type end_key)
 {
  return query(boundary_type::open(std::move(begin_key)),
               boundary_type::open(std::move(end_key)));
 }

 // 构造左闭右开区间，便于相邻范围共用分界键。
 static constexpr query closed_open(value_type begin_key, value_type end_key)
 {
  return query(boundary_type::closed(std::move(begin_key)),
               boundary_type::open(std::move(end_key)));
 }

 // 接收已经持有键的两端，直接移动到结果中。
 static constexpr query between(boundary_type lower, boundary_type upper)
 {
  return query(std::move(lower), std::move(upper));
 }

 // 两端也可来自不同视图，分别复制以解除对原键的借用。
 template <boundary_view_for<DomainT> LowerT,
           boundary_view_for<DomainT> UpperT>
 static constexpr query between(const LowerT& lower, const UpperT& upper)
 {
  return query(materialize_boundary(lower),
               materialize_boundary(upper));
 }

 // 由域定义前缀的上界，计算过程不访问数据库。
 static constexpr query prefix(value_type prefix)
 requires successor_domain<DomainT>
 {
  // 存在后继时从前缀本身开始，在后继之前截止。
  if (auto successor = DomainT::successor(prefix)) {
   return closed_open(std::move(prefix), std::move(*successor));
  }

  // 无有限后继时保留下界并向正无穷延伸，具体键空间限制由适配层处理。
  return query(boundary_type::closed(std::move(prefix)),
               boundary_type::positive_infinity());
 }

 // 借用区间起点，避免每次比较都复制键。
 constexpr const boundary_type& lower() const noexcept
 {
  return begin_bound;
 }

 // 借用区间终点，引用的有效期受区间约束。
 constexpr const boundary_type& upper() const noexcept
 {
  return end_bound;
 }

 // 只查询显式标志，端点倒置等情况还需由通用判空逻辑识别。
 constexpr bool explicitly_empty() const noexcept
 {
  return is_empty;
 }

 // 按存储表示比较，两个都判空的区间也可能具有不同端点。
 constexpr bool operator==(const query& rhs) const
 {
  return begin_bound == rhs.begin_bound and
         end_bound == rhs.end_bound and
         is_empty == rhs.is_empty;
 }
};

// Adapters may retain their interval representation, including execution metadata.
// 用固定容量保存同域区间，允许适配层保留自己的执行选项。
template <ordered_domain DomainT, std::size_t Capacity, typename IntervalT = query<DomainT>>
requires std::same_as<typename IntervalT::domain_type, DomainT>
class static_interval_set final
{
 public:
 // 元素类型由适配层指定，对外只暴露只读迭代器。
 using value_type = IntervalT;
 using const_iterator = typename std::array<value_type, Capacity>::const_iterator;

 private:
 // 数组预留全部槽位，只有开头已追加的部分参与遍历。
 std::array<value_type, Capacity> intervals {};
 // 记录已使用的区间个数，同时指向下一次追加的位置。
 std::size_t interval_count = 0;

 // 按下标序列为每个槽位复制初始对象，逻辑长度仍为零。
 template <std::size_t ...Indices>
 constexpr static_interval_set(const value_type& initial, std::index_sequence<Indices...>)
  : intervals {((void)Indices, initial)...}
 {}

 public:
 // 元素可默认构造时直接创建空集合。
 constexpr static_interval_set() = default;

 // Initialize unused slots without requiring an adapter's default interval.
 // 使用给定样本填充存储，样本本身不计入结果。
 explicit constexpr static_interval_set(const value_type& initial)
  : static_interval_set(initial, std::make_index_sequence<Capacity> {})
 {}

 // 在有效区间序列末尾追加一段。
 constexpr void push_back(value_type value)
 {
  // 达到容量时抛长度异常，禁止静默截掉后续区间。
  if (Capacity == interval_count) {
   throw std::length_error { "static interval set capacity exceeded" };
  }

  // 取当前计数作为写入下标并推进计数。
  intervals[interval_count++] = std::move(value);
 }

 // 即使预留了槽位，尚未追加任何区间也算空。
 constexpr bool empty() const noexcept
 {
  return 0 == interval_count;
 }

 // 返回已收集段数，不含未用容量。
 constexpr std::size_t size() const noexcept
 {
  return interval_count;
 }

 // 下标访问不检查逻辑长度，调用者应保证下标小于已用段数。
 constexpr const value_type& operator[](const std::size_t index) const noexcept
 {
  return intervals[index];
 }

 // 从首个槽位开始只读遍历。
 constexpr const_iterator begin() const noexcept
 {
  return std::begin(intervals);
 }

 // 将尾迭代器限制在已用段之后，隐藏未使用的槽位。
 constexpr const_iterator end() const noexcept
 {
  return std::next(std::begin(intervals),
                   static_cast<std::ptrdiff_t>(interval_count));
 }

 // 只比较有效序列，填充槽位的初值不影响相等性。
 constexpr bool operator==(const static_interval_set& rhs) const
 {
  return std::ranges::equal(*this, rhs);
 }

};

namespace detail {

// 访问器返回左值时保留引用，返回临时边界时按值保存以免悬空。
template <typename BoundT>
using boundary_storage =
 std::conditional_t<std::is_lvalue_reference_v<BoundT>,
                    BoundT,
                    std::remove_cvref_t<BoundT>>;

// 兼容没有独立空集标志的外部区间类型。
template <typename T>
constexpr bool explicitly_empty(const T& x)
{
 // 仅在接口提供布尔判定时读取显式空标志。
 if constexpr (requires { { x.explicitly_empty() } -> std::same_as<bool>; }) {
  return x.explicitly_empty();
 }

 // 无标志时仍须检查端点，不能直接判为非空。
 return false;
}

// 缓存一次上下界访问的结果，供同一轮判断复用。
template <typename IntervalT>
struct interval_bounds final
{
 // 分别推导两端的返回类型，允许两端采用不同存储形式。
 using domain_type = typename std::remove_cvref_t<IntervalT>::domain_type;
 using lower_result = decltype(std::declval<const IntervalT&>().lower());
 using upper_result = decltype(std::declval<const IntervalT&>().upper());

 private:
 // 下界按访问器的返回类别决定借用还是持有。
 boundary_storage<lower_result> lower_bound;
 // 上界独立保存，避免引用已经销毁的临时视图对象。
 boundary_storage<upper_result> upper_bound;

 public:
 // 一次提取两端，若保存引用则原区间必须保持有效。
 constexpr explicit interval_bounds(const IntervalT& interval)
  : lower_bound(interval.lower()),
    upper_bound(interval.upper())
 {}

 // 在缓存寿命内只读访问已提取的下界。
 constexpr const auto& lower() const noexcept
 {
  return lower_bound;
 }

 // 后续比较复用同一个上界对象。
 constexpr const auto& upper() const noexcept
 {
  return upper_bound;
 }
};

// 统一包装自持有区间和适配层视图的端点。
template <typename IntervalT>
constexpr auto bounds_of(const IntervalT& x)
{
 return interval_bounds<IntervalT> { x };
}

} // namespace detail

// 任意能提供同域上下界的类型均可作为单区间参与运算。
template <typename T>
concept interval_view =
 requires(const std::remove_cvref_t<T>& x) {
  typename std::remove_cvref_t<T>::domain_type;
  requires ordered_domain<typename std::remove_cvref_t<T>::domain_type>;
  { x.lower() } ->
   boundary_view_for<typename std::remove_cvref_t<T>::domain_type>;
  { x.upper() } ->
   boundary_view_for<typename std::remove_cvref_t<T>::domain_type>;
 };

// 仅将本层的具体查询类型识别为标准区间，便于选择直接遍历路径。
template <typename T>
concept canonical_interval =
 interval_view<T> &&
 std::same_as<std::remove_cvref_t<T>,
              query<typename std::remove_cvref_t<T>::domain_type>>;

// 表达式可以是可直接读取边界的叶子，也可以是带标记的组合节点。
template <typename T>
concept expression =
 requires {
  typename std::remove_cvref_t<T>::domain_type;
  requires ordered_domain<typename std::remove_cvref_t<T>::domain_type>;
 } &&
 (std::derived_from<std::remove_cvref_t<T>, detail::expression_tag> ||
  interval_view<T>);

// 二元集合运算要求两边使用同一个域，避免混用不同的排序规则。
template <typename LHS_T, typename RHS_T>
concept same_expression_domain =
 expression<LHS_T> &&
 expression<RHS_T> &&
 std::same_as<typename std::remove_cvref_t<LHS_T>::domain_type,
              typename std::remove_cvref_t<RHS_T>::domain_type>;

namespace detail {

// 差集节点保存两侧表达式，遍历时才拆出剩余段。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
struct difference_expr final : expression_tag
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;

 // 左侧提供可能保留的范围。
 LHS_T lhs;
 // 右侧给出应从左侧扣除的部分。
 RHS_T rhs;
};

// 交集节点延迟求取两侧共同覆盖的范围。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
struct intersection_expr final : expression_tag
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;

 // 左侧提供待裁剪的区间序列。
 LHS_T lhs;
 // 右侧限定左侧各段可保留的部分。
 RHS_T rhs;
};

// 并集节点在展开时排序并合并可连成一段的范围。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
struct set_union_expr final : expression_tag
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;

 // 左侧是第一组候选段，未必排在键序前端。
 LHS_T lhs;
 // 右侧候选段也可能覆盖左侧已有的键。
 RHS_T rhs;
};

} // namespace detail

// 标准区间最多向接收端交付一次。
template <ordered_domain DomainT, typename SinkT>
constexpr void for_each_interval(const query<DomainT>& x, SinkT&& sink);

// 适配层区间可保留原类型交给接收端。
template <interval_view IntervalT, typename SinkT>
requires (!canonical_interval<IntervalT>)
constexpr void for_each_interval(const IntervalT& x, SinkT&& sink);

// 差集遍历按键序输出扣除后的非空片段。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::difference_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink);

// 交集遍历只交付两侧共有的部分。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::intersection_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink);

// 并集遍历负责消除可合并的重复覆盖。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::set_union_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink);

namespace detail {

// 同位置端点的开闭合并规则取决于集合运算。
enum struct inclusivity_merge : std::uint8_t
{
 // 交集要求双方都接纳该键。
 all,
 // 并集只需一方接纳该键。
 any
};

// 位置相同才按指定规则合成一个包含标志。
constexpr bool merge_inclusive(const bool lhs,
                               const bool rhs,
                               const inclusivity_merge merge) noexcept
{
 return inclusivity_merge::all == merge ? lhs && rhs : lhs || rhs;
}

// 仅比较端点位置，开闭差异交给具体运算处理。
template <boundary_view LHS_T, boundary_view RHS_T>
requires std::same_as<boundary_domain_t<LHS_T>, boundary_domain_t<RHS_T>>
constexpr std::strong_ordering compare_position(const LHS_T& lhs, const RHS_T& rhs)
{
 // 种类不同时直接使用负无穷、有限、正无穷的枚举顺序。
 if (lhs.kind() != rhs.kind()) {
  return lhs.kind() <=> rhs.kind();
 }

 // 同方向无穷端位置相等，无需读取键。
 if (!lhs.finite()) {
  return std::strong_ordering::equal;
 }

 // 两端都有限时才按域定义的顺序比较键。
 return boundary_domain_t<LHS_T>::compare(lhs.finite_key(), rhs.finite_key());
}

// 根据端点次序和开闭性判空，不探测两键之间是否存在实际记录。
template <boundary_view LowerT, boundary_view UpperT>
requires std::same_as<boundary_domain_t<LowerT>, boundary_domain_t<UpperT>>
constexpr bool empty_bounds(const LowerT& lower, const UpperT& upper)
{
 const auto order = compare_position(lower, upper);

 // 位置不同时仅倒置的范围判空。
 if (std::strong_ordering::equal != order) {
  return std::strong_ordering::greater == order;
 }

 // 同位置必须两端都闭合才能留下单点。
 return !(lower.inclusive() && upper.inclusive());
}

// 从缓存取出两端，复用同一套位置判定。
template <typename BoundsT>
constexpr bool empty_bounds(const BoundsT& bounds)
{
 return empty_bounds(bounds.lower(), bounds.upper());
}

// 先尊重显式空标志，再识别由端点形成的空区间。
template <typename IntervalT, typename BoundsT>
constexpr bool empty_interval(const IntervalT& interval, const BoundsT& bounds)
{
 return explicitly_empty(interval) || empty_bounds(bounds);
}

// 将一对边界交给接收端，允许适配层直接使用视图。
template <typename SinkT, boundary_view LowerT, boundary_view UpperT>
requires std::same_as<boundary_domain_t<LowerT>, boundary_domain_t<UpperT>>
constexpr void emit_bounds(SinkT&& sink, const LowerT& lower, const UpperT& upper)
{
 using domain_type = boundary_domain_t<LowerT>;

 // 裁剪后若没有可输出的区间就不触发回调。
 if (empty_bounds(lower, upper)) {
  return;
 }

 // The "else" branch here is a case where it's truly needed and as far as I can
 // grok, significantly simpler than alternatives:
 // 能直接接收端点时跳过中间区间对象的构造。
 if constexpr (requires(SinkT&& s) { std::forward<SinkT>(s).emit_interval(lower, upper); }) {
  std::forward<SinkT>(sink).emit_interval(lower, upper);
 } 
 else {
  // 普通回调需要一个独立区间，先把两端转换成持有型边界。
  std::invoke(std::forward<SinkT>(sink), query<domain_type>::between(lower, upper));
 }
}

// 选择位置较小的边界，供交集上界或并集下界使用。
template <boundary_view LHS_T, boundary_view RHS_T>
requires std::same_as<boundary_domain_t<LHS_T>, boundary_domain_t<RHS_T>>
constexpr auto min_bound(const LHS_T& lhs, const RHS_T& rhs, const inclusivity_merge merge)
{
 const auto order = compare_position(lhs, rhs);

 // 左端点较小时保留其原有开闭性。
 if (std::strong_ordering::less == order) {
  return materialize_boundary(lhs);
 }

 // 右端点较小时直接复制右侧边界。
 if (std::strong_ordering::greater == order) {
  return materialize_boundary(rhs);
 }

 // 位置相同才合并双方对该键的包含条件。
 return materialize_boundary(lhs, merge_inclusive(lhs.inclusive(), rhs.inclusive(), merge));
}

// 选择位置较大的边界，供交集下界或并集上界使用。
template <boundary_view LHS_T, boundary_view RHS_T>
requires std::same_as<boundary_domain_t<LHS_T>, boundary_domain_t<RHS_T>>
constexpr auto max_bound(const LHS_T& lhs, const RHS_T& rhs, const inclusivity_merge merge)
{
 const auto order = compare_position(lhs, rhs);

 // 右侧位置更大时沿用其包含标志。
 if (std::strong_ordering::less == order) {
  return materialize_boundary(rhs);
 }

 // 左侧位置更大时无需考虑右侧的开闭性。
 if (std::strong_ordering::greater == order) {
  return materialize_boundary(lhs);
 }

 // 同位置按交集或并集规则确定结果是否包含该键。
 return materialize_boundary(lhs, merge_inclusive(lhs.inclusive(), rhs.inclusive(), merge));
}

} // namespace detail

// 从表达式中提取域，供构造同域的裁剪条件。
template <typename ExpressionT>
using expression_domain_t = typename std::remove_cvref_t<ExpressionT>::domain_type;

// 取出域内键的存储类型，避免绑定具体数据库类型。
template <typename ExpressionT>
using expression_value_t = typename expression_domain_t<ExpressionT>::value_type;

// 对单区间同时检查显式标志和上下界。
template <interval_view IntervalT>
constexpr bool is_empty(const IntervalT& x)
{
 return detail::empty_interval(x, detail::bounds_of(x));
}

// 判断给定值是否落在单个区间内，无需先把值复制成域键。
template <interval_view IntervalT, typename ValueT>
requires detail::comparable_value<expression_domain_t<IntervalT>, ValueT>
constexpr bool contains(const IntervalT& x, const ValueT& value)
{
 const auto bounds = detail::bounds_of(x);

 // 空集拒绝所有候选值，包括两端无界的显式空集。
 if (detail::empty_interval(x, bounds)) {
  return false;
 }

 // 候选值必须同时通过下界和上界的开闭检查。
 return bounds.lower().allows_after(value) &&
        bounds.upper().allows_before(value);
}

// 声明差集的逐值判断，递归时可直接检查子表达式。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::difference_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value);

// 声明交集成员判断，允许左侧未命中时短路。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::intersection_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value);

// 声明并集成员判断，允许左侧命中时短路。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::set_union_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value);

// 没有专用判断的组合表达式通过遍历输出区间查找候选值。
template <expression ExprT, typename ValueT>
requires (!interval_view<ExprT>) &&
 detail::comparable_value<expression_domain_t<ExprT>, ValueT>
constexpr bool contains(const ExprT& expression, const ValueT& value)
{
 bool found = false;

 // 接收每个输出段，首次命中后继续遍历但跳过后续成员比较。
 interval::for_each_interval(expression, [&found, &value](const auto& x) {
  found = found || interval::contains(x, value);
 });

 return found;
}

// 只有左侧包含而右侧不包含的值才留在差集中。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::difference_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value)
{
 return interval::contains(expression.lhs, value) &&
        !interval::contains(expression.rhs, value);
}

// 交集要求同一个值在两侧都命中。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::intersection_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value)
{
 return interval::contains(expression.lhs, value) &&
        interval::contains(expression.rhs, value);
}

// 并集只需任意一侧命中即可返回真。
template <expression LHS_T, expression RHS_T, typename ValueT>
requires detail::comparable_value<expression_domain_t<LHS_T>, ValueT>
constexpr bool contains(const detail::set_union_expr<LHS_T, RHS_T>& expression,
                        const ValueT& value)
{
 return interval::contains(expression.lhs, value) ||
        interval::contains(expression.rhs, value);
}

// 两个单区间的交集至多一段，可立即计算。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr auto intersection(const LHS_T& lhs, const RHS_T& rhs)
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;
 // 缓存两侧边界，判空与选取端点共用这些结果。
 const auto lhs_bounds = detail::bounds_of(lhs);
 const auto rhs_bounds = detail::bounds_of(rhs);

 // 任一输入为空就直接返回显式空集。
 if (detail::empty_interval(lhs, lhs_bounds) ||
     detail::empty_interval(rhs, rhs_bounds)) {
  return query<domain_type>::empty();
 }

 // 取较晚的起点和较早的终点，同位置必须双方都包含才闭合。
 auto out = query<domain_type>::between(
  detail::max_bound(lhs_bounds.lower(), rhs_bounds.lower(), detail::inclusivity_merge::all),
  detail::min_bound(lhs_bounds.upper(), rhs_bounds.upper(), detail::inclusivity_merge::all));

 // 两个非空输入也可能彼此错开，将倒置或相接但不相交的结果统一标空。
 if (interval::is_empty(out)) {
  return query<domain_type>::empty();
 }

 return out;
}

namespace detail {

// 判断左段是否在右段之前且中间留有缺口，供合并和差集使用。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool definitely_before(const LHS_T& lhs, const RHS_T& rhs)
{
 const auto lhs_bounds = detail::bounds_of(lhs);
 const auto rhs_bounds = detail::bounds_of(rhs);
 // 只需比较左段终点与右段起点。
 const auto order = compare_position(lhs_bounds.upper(), rhs_bounds.lower());

 // 位置不同时，左段先结束就按有间隔处理。
 if (std::strong_ordering::equal != order) {
  return std::strong_ordering::less == order;
 }

 // 相接处只有两边都排除该键才有缺口，一开一闭仍可合并。
 return !lhs_bounds.upper().inclusive() && !rhs_bounds.lower().inclusive();
}

// 判断左段是否在右段之前且没有交集，允许两段无缝相接。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool disjoint_before(const LHS_T& lhs, const RHS_T& rhs)
{
 const auto lhs_bounds = bounds_of(lhs);
 const auto rhs_bounds = bounds_of(rhs);
 const auto order = compare_position(lhs_bounds.upper(), rhs_bounds.lower());

 // 终点严格早于起点时两段不可能相交。
 if (std::strong_ordering::equal != order) {
  return std::strong_ordering::less == order;
 }

 // 相接时任一侧开就不相交，例如左闭右开的相邻两段可以合并却没有共同键。
 return !lhs_bounds.upper().inclusive() || !rhs_bounds.lower().inclusive();
}

// 对调输入复用带缺口的先后判断。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool definitely_after(const LHS_T& lhs, const RHS_T& rhs)
{
 return definitely_before(rhs, lhs);
}

// 两个非空段在任一方向都没有缺口时才可用单段表示其并集。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool can_coalesce(const LHS_T& lhs, const RHS_T& rhs)
{
 return !definitely_before(lhs, rhs) &&
        !definitely_after(lhs, rhs);
}

// 已确认可合并时取最外侧两端，调用者须先排除中间有缺口的情形。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr auto coalesce(const LHS_T& lhs, const RHS_T& rhs)
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;
 const auto lhs_bounds = detail::bounds_of(lhs);
 const auto rhs_bounds = detail::bounds_of(rhs);
 // 先检查两侧是否为空，防止空集的占位边界扩大结果。
 const auto lhs_empty = detail::empty_interval(lhs, lhs_bounds);
 const auto rhs_empty = detail::empty_interval(rhs, rhs_bounds);

 // 两侧均空时保留显式空集表示。
 if (lhs_empty && rhs_empty) {
  return query<domain_type>::empty();
 }

 // 只有右段有效时复制它的实际边界。
 if (lhs_empty) {
  return query<domain_type>::between(rhs_bounds.lower(), rhs_bounds.upper());
 }

 // 只有左段有效时忽略右侧占位边界。
 if (rhs_empty) {
  return query<domain_type>::between(lhs_bounds.lower(), lhs_bounds.upper());
 }

 // 取较早下界和较晚上界，同位置只要一侧包含就保留该键。
 return query<domain_type>::between(
  min_bound(lhs_bounds.lower(), rhs_bounds.lower(), inclusivity_merge::any),
  max_bound(lhs_bounds.upper(), rhs_bounds.upper(), inclusivity_merge::any));
}

// 删除段起点变成左侧残段的终点，反转开闭性以免丢键或重复保留。
template <boundary_view BoundT>
constexpr auto difference_end_before(const BoundT& removed_begin)
{
 return materialize_boundary(removed_begin, !removed_begin.inclusive());
}

// 删除段终点变成右侧残段的起点，原来排除的端点要留给残段。
template <boundary_view BoundT>
constexpr auto difference_begin_after(const BoundT& removed_end)
{
 return materialize_boundary(removed_end, !removed_end.inclusive());
}

// 统一整理多段结果，按序向接收端输出合并后的区间。
template <ordered_domain DomainT, typename SinkT>
constexpr void emit_coalesced_intervals(std::vector<query<DomainT>> intervals, SinkT&& sink);

// 两个单区间相减最多剩下左右两段，可直接按端点切分。
template <interval_view LHS_T, interval_view RHS_T, typename SinkT>
requires same_expression_domain<LHS_T, RHS_T>
constexpr void emit_difference(const LHS_T& lhs, const RHS_T& rhs, SinkT&& sink)
{
 const auto lhs_bounds = bounds_of(lhs);
 const auto rhs_bounds = bounds_of(rhs);

 // 被减集合为空时不产生回调。
 if (empty_interval(lhs, lhs_bounds)) {
  return;
 }

 // 删除段为空或与原段明确隔开时原样交付左段。
 if (empty_interval(rhs, rhs_bounds) ||
     definitely_before(rhs, lhs) ||
     definitely_after(rhs, lhs)) {
  interval::for_each_interval(lhs, std::forward<SinkT>(sink));
  return;
 }

 // 先输出删除起点之前的部分，若切点早于原下界则跳过空片段。
 emit_bounds(sink, lhs_bounds.lower(), difference_end_before(rhs_bounds.lower()));
 // 再输出删除终点之后的部分，保留原区间的上界限制。
 emit_bounds(std::forward<SinkT>(sink),
             difference_begin_after(rhs_bounds.upper()), lhs_bounds.upper());
}

} // namespace detail

// 构造延迟差集，左右次序决定从哪个集合扣除。
template <typename LHS_T, typename RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr auto difference(LHS_T&& lhs, RHS_T&& rhs)
{
 using lhs_type = std::remove_cvref_t<LHS_T>;
 using rhs_type = std::remove_cvref_t<RHS_T>;

 // 去掉引用限定后按值保存两个操作数，左值复制、右值移动。
 return detail::difference_expr<lhs_type, rhs_type> {
  .lhs = std::forward<LHS_T>(lhs),
  .rhs = std::forward<RHS_T>(rhs)
 };
}

// 至少一侧可能展开为多段时，先保存交集表达式。
template <typename LHS_T, typename RHS_T>
requires same_expression_domain<LHS_T, RHS_T> &&
        (!interval_view<LHS_T> || !interval_view<RHS_T>)
constexpr auto intersection(LHS_T&& lhs, RHS_T&& rhs)
{
 using lhs_type = std::remove_cvref_t<LHS_T>;
 using rhs_type = std::remove_cvref_t<RHS_T>;

 // 保留两棵子表达式，遍历时再选择逐段裁剪或两两求交。
 return detail::intersection_expr<lhs_type, rhs_type> {
  .lhs = std::forward<LHS_T>(lhs),
  .rhs = std::forward<RHS_T>(rhs)
 };
}

// 建立并集节点，构造阶段无需排序或分配区间列表。
template <typename LHS_T, typename RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr auto set_union(LHS_T&& lhs, RHS_T&& rhs)
{
 using lhs_type = std::remove_cvref_t<LHS_T>;
 using rhs_type = std::remove_cvref_t<RHS_T>;

 // 按值保存两个来源，输出次序由展开时的键序决定。
 return detail::set_union_expr<lhs_type, rhs_type> {
  .lhs = std::forward<LHS_T>(lhs),
  .rhs = std::forward<RHS_T>(rhs)
 };
}

// 用整个有序域减去输入得到补集，数据库的普通键空间另由查询层限定。
template <expression ExprT>
constexpr auto complement(ExprT&& expression)
{
 using domain_type = typename std::remove_cvref_t<ExprT>::domain_type;

 return difference(query<domain_type>::universal(), std::forward<ExprT>(expression));
}

// 直接遍历持有两端的标准区间。
template <ordered_domain DomainT, typename SinkT>
constexpr void for_each_interval(const query<DomainT>& x, SinkT&& sink)
{
 // 显式为空或端点判空时不向下游发出任何段。
 if (interval::is_empty(x)) {
  return;
 }

 // 非空时把原区间交给回调，无需重新构造边界。
 std::invoke(std::forward<SinkT>(sink), x);
}

// 对外部区间视图沿用原类型，以保留适配层附加的信息。
template <interval_view IntervalT, typename SinkT>
requires (!canonical_interval<IntervalT>)
constexpr void for_each_interval(const IntervalT& x, SinkT&& sink)
{
 // 先取得可能按值返回的边界，供本次判空使用。
 const auto bounds = detail::bounds_of(x);

 // 适配层的显式空标志与端点判空均可阻止输出。
 if (detail::empty_interval(x, bounds)) {
  return;
 }

 // 判空通过后交付原对象，避免丢失执行选项。
 std::invoke(std::forward<SinkT>(sink), x);
}

namespace detail {

// 计算一对单段的交集，再借助单段遍历过滤空结果。
template <interval_view LHS_T, interval_view RHS_T, typename SinkT>
requires same_expression_domain<LHS_T, RHS_T>
constexpr void emit_intersection(const LHS_T& lhs, const RHS_T& rhs, SinkT&& sink)
{
 interval::for_each_interval(interval::intersection(lhs, rhs), std::forward<SinkT>(sink));
}

// 把视图的两端复制到标准区间中，供回调结束后继续使用。
template <typename OutT, interval_view IntervalT>
constexpr void append_materialized_interval(OutT& out, const IntervalT& interval)
{
 using domain_type = typename std::remove_cvref_t<IntervalT>::domain_type;

 ceph::util::emplace_append(out, query<domain_type>::between(interval.lower(), interval.upper()));
}

} // namespace detail

// 按左段逐一扣除右侧覆盖，游标记录当前段尚未处理的起点。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::difference_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink)
{
 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;

 // 两边都是单段时直接切分，无需维护跨段游标。
 if constexpr (interval_view<LHS_T> && interval_view<RHS_T>) {
  detail::emit_difference(expression.lhs, expression.rhs, std::forward<SinkT>(sink));
  return;
 }

 // 右侧是单段时可在遍历左侧前判空。
 if constexpr (interval_view<RHS_T>) {
  // 减去空集保留左侧全部输出段。
  if (interval::is_empty(expression.rhs)) {
   interval::for_each_interval(expression.lhs, std::forward<SinkT>(sink));
   return;
  }
 }

 // 每进入一个新左段，都从该段起点重新扫描右侧。
 interval::for_each_interval(expression.lhs, [&](const auto& lhs) {
  // 游标持有自己的边界，后续会移到每个重叠段之后。
  auto cursor = materialize_boundary(lhs.lower());
  // 记录本段尾部是否已经输出或耗尽，避免重复交付。
  bool emitted_tail = false;

  // 右段按起点顺序到达，每次只处理尚未裁掉的左段后缀。
  auto emit_remaining = [&sink, &lhs, &cursor, &emitted_tail](const auto& rhs) {
   // 本段已结束时忽略后续右段，外层遍历仍可继续。
   if (emitted_tail) {
    return;
   }

   // 以可移动的游标和不变的左段上界组成待处理范围。
   const auto remaining = query<domain_type>::between(cursor, lhs.upper());

   // 无剩余范围时标记结束，避免循环结束后再次输出。
   if (interval::is_empty(remaining)) {
    emitted_tail = true;
    return;
   }

   // 右段完全落在游标之前时跳过，保留当前位置。
   if (detail::definitely_before(rhs, remaining)) {
    return;
   }

   // 当前右段已越过剩余范围，排在后面的右段也无法再删键。
   if (detail::definitely_after(rhs, remaining)) {
    // 立即交付整个后缀并标记已收尾。
    std::invoke(sink, remaining);
    emitted_tail = true;
    return;
   }

   // 先截出真实重叠部分，防止删除范围越过原段边界。
   const auto overlap = interval::intersection(remaining, rhs);

   // 两段可能只在开端点相接，此时没有要扣除的键。
   if (interval::is_empty(overlap)) {
    return;
   }

   // 交付游标到重叠起点之间的保留段，边界包含性取反。
   detail::emit_bounds(sink, cursor, detail::difference_end_before(overlap.lower()));

   // 跨过重叠区后再处理下一个右段，保留被排除的末端键。
   cursor = detail::difference_begin_after(overlap.upper());
  };

  // 用同一游标依次消费本轮所有删除段。
  interval::for_each_interval(expression.rhs, emit_remaining);

  // 尾段已交付或耗尽时直接转向下一个左段。
  if (emitted_tail) {
   return;
  }

  // 右侧遍历结束后补发剩余部分，右侧无输出时即为整个左段。
  detail::emit_bounds(std::forward<SinkT>(sink), cursor, lhs.upper());
 });
}

// 根据哪一侧是单区间选择遍历方式，尽量直接交付交集。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::intersection_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink)
{
 // 右侧是适配层视图时先经其遍历判空，再用于裁剪左侧。
 if constexpr (interval_view<RHS_T> && !canonical_interval<RHS_T>) {
  interval::for_each_interval(expression.rhs, [&sink, &expression](const auto& rhs) {
   // 每个左段仅与该右段求交，空交集不会传给接收端。
   interval::for_each_interval(expression.lhs, [&sink, &rhs](const auto& lhs) {
    detail::emit_intersection(lhs, rhs, sink);
   });
  });

  return;
 }

 // 右侧是标准单段时直接用它过滤左侧每个输出段。
 if constexpr (interval_view<RHS_T>) {
  interval::for_each_interval(expression.lhs, [&sink, &expression](const auto& lhs) {
   detail::emit_intersection(lhs, expression.rhs, sink);
  });
  return;
 }

 // 左侧是适配层视图时先展开它，空视图无需遍历右侧。
 if constexpr (interval_view<LHS_T> && !canonical_interval<LHS_T>) {
  interval::for_each_interval(expression.lhs, [&sink, &expression](const auto& lhs) {
   // 保持左段有效，逐个接收右段并输出交集。
   interval::for_each_interval(expression.rhs, [&sink, &lhs](const auto& rhs) {
    detail::emit_intersection(lhs, rhs, sink);
   });
  });
  return;
 }

 // 左侧是标准单段时复用它裁剪右侧各段。
 if constexpr (interval_view<LHS_T>) {
  interval::for_each_interval(expression.rhs, [&sink, &expression](const auto& rhs) {
   detail::emit_intersection(expression.lhs, rhs, sink);
  });
  return;
 }

 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;
 // 两边都可能是多段，先保存右侧供每个左段重复使用。
 std::vector<query<domain_type>> rhs_intervals;

 // 复制右侧边界，避免缓存回调期间才有效的引用。
 interval::for_each_interval(expression.rhs, [&rhs_intervals](const auto& rhs) {
  detail::append_materialized_interval(rhs_intervals, rhs);
 });

 // 右侧没有输出段时交集必空，跳过左侧遍历。
 if (rhs_intervals.empty()) {
  return;
 }

 // 暂存所有非空交集，稍后按键序整理。
 std::vector<query<domain_type>> overlaps;

 // 左侧逐段展开，不需要同时保留全部左段。
 interval::for_each_interval(expression.lhs, [&rhs_intervals, &overlaps](const auto& lhs) {
  // 为当前左段检查每一个缓存的右段。
  for (const auto& rhs : rhs_intervals) {
   // 只有两侧确实相交才把结果加入待合并列表。
   if (auto overlap = interval::intersection(lhs, rhs);
       !interval::is_empty(overlap)) {
    ceph::util::emplace_append(overlaps, std::move(overlap));
   }
  }
 });

 // 将两两求交得到的片段统一排序合并后再交付。
 detail::emit_coalesced_intervals(std::move(overlaps), std::forward<SinkT>(sink));
}

namespace detail {

// 为合并扫描建立确定次序，先比较起点再比较终点。
template <ordered_domain DomainT>
constexpr bool interval_less(const query<DomainT>& lhs, const query<DomainT>& rhs)
{
 const auto begin_order = compare_position(lhs.lower(), rhs.lower());

 // 不同起点按键位置升序排列。
 if (std::strong_ordering::equal != begin_order) {
  return std::strong_ordering::less == begin_order;
 }

 // 同起点让闭端排在开端之前，以便先覆盖分界键。
 if (lhs.lower().inclusive() != rhs.lower().inclusive()) {
  return lhs.lower().inclusive();
 }

 // 起点和包含性都相同时改用终点位置区分。
 const auto end_order = compare_position(lhs.upper(), rhs.upper());

 // 终点靠前的区间先参与合并。
 if (std::strong_ordering::equal != end_order) {
  return std::strong_ordering::less == end_order;
 }

 // 同终点仍让闭端优先，完全相同的区间互不小于。
 return lhs.upper().inclusive() && !rhs.upper().inclusive();
}

// 排序后只需维护一个待输出段，遇到缺口再交付。
template <ordered_domain DomainT, typename SinkT>
constexpr void emit_coalesced_intervals(std::vector<query<DomainT>> intervals, SinkT&& sink)
{
 // 空列表没有首段，直接结束。
 if (intervals.empty()) {
  return;
 }

 // 按下界递增排列，后续区间无法回填已经越过的缺口。
 std::ranges::sort(intervals, interval_less<DomainT>);

 // 用首段初始化当前覆盖范围，暂缓输出直到知道是否可继续延伸。
 auto current = std::move(intervals.front());

 // 从第二段开始逐一比较，避免重复合并首段。
 for (auto& next : intervals | std::views::drop(1)) {
  // 重叠或相接且没有缺键时扩展当前段，继续寻找下一段。
  if (can_coalesce(current, next)) {
   current = coalesce(current, next);
   continue;
  }

  // 出现缺口后当前段已确定，先交付再以新段开始下一轮。
  interval::for_each_interval(current, sink);
  current = std::move(next);
 }

 // 最后一段没有后继触发输出，循环结束时单独交付。
 interval::for_each_interval(current, std::forward<SinkT>(sink));
}

// 两个单段求并集时可直接确定输出段数和顺序。
template <interval_view LHS_T, interval_view RHS_T, typename SinkT>
requires same_expression_domain<LHS_T, RHS_T>
constexpr void emit_union(const LHS_T& lhs, const RHS_T& rhs, SinkT&& sink)
{
 // 左段为空时只遍历右段，两侧都空也不会输出。
 if (interval::is_empty(lhs)) {
  interval::for_each_interval(rhs, std::forward<SinkT>(sink));
  return;
 }

 // 右段为空时保留左段。
 if (interval::is_empty(rhs)) {
  interval::for_each_interval(lhs, std::forward<SinkT>(sink));
  return;
 }

 // 没有缺口时仅交付合并后的外边界。
 if (can_coalesce(lhs, rhs)) {
  interval::for_each_interval(coalesce(lhs, rhs), std::forward<SinkT>(sink));
  return;
 }

 // 两段分离且左段靠前，按原顺序交付。
 if (definitely_before(lhs, rhs)) {
  interval::for_each_interval(lhs, sink);
  interval::for_each_interval(rhs, std::forward<SinkT>(sink));
  return;
 }

 // 右段更早时交换交付次序，保持结果有序。
 interval::for_each_interval(rhs, sink);
 interval::for_each_interval(lhs, std::forward<SinkT>(sink));
}

} // namespace detail

// 展开并集时区分可直接比较的两段与需要全局排序的组合结果。
template <expression LHS_T, expression RHS_T, typename SinkT>
constexpr void for_each_interval(const detail::set_union_expr<LHS_T, RHS_T>& expression,
                                 SinkT&& sink)
{
 // 两个单区间走直接合并路径，避免创建动态列表。
 if constexpr (interval_view<LHS_T> && interval_view<RHS_T>) {
  detail::emit_union(expression.lhs, expression.rhs, std::forward<SinkT>(sink));
  return;
 }

 using domain_type = typename std::remove_cvref_t<LHS_T>::domain_type;
 // 将来自两边的候选段存入同一个容器。
 std::vector<query<domain_type>> intervals;
 // 四段只是预留空间，更多结果仍可扩容。
 intervals.reserve(4);

 // 收集时把借用边界转换成可独立保存的标准区间。
 auto collect = [&intervals](const auto& x) {
  detail::append_materialized_interval(intervals, x);
 };

 // 两侧各自有序仍可能互相穿插，须先收齐两侧结果。
 interval::for_each_interval(expression.lhs, collect);
 interval::for_each_interval(expression.rhs, collect);

 // 统一消除重叠并按键序交给下游。
 detail::emit_coalesced_intervals(std::move(intervals), std::forward<SinkT>(sink));
}

// 将表达式展开为可重复遍历的动态区间列表。
template <expression ExprT>
constexpr auto compile_intervals(const ExprT& expression)
{
 using domain_type = typename std::remove_cvref_t<ExprT>::domain_type;
 std::vector<query<domain_type>> out;
 // 单段最多输出一次，组合表达式先预留四个位置。
 out.reserve(interval_view<ExprT> ? 1 : 4);

 // 按回调次序复制每个非空段，返回后无需保留原表达式。
 interval::for_each_interval(expression, [&out](const auto& interval) {
  detail::append_materialized_interval(out, interval);
 });

 return out;
}

// 以编译期容量限制输出段数，超出时由追加操作抛出长度异常。
template <std::size_t Capacity, expression ExprT>
constexpr auto compile_intervals(const ExprT& expression)
{
 using domain_type = typename std::remove_cvref_t<ExprT>::domain_type;
 static_interval_set<domain_type, Capacity> out;

 // 使用同一遍历规则，只把结果容器替换为固定长度存储。
 interval::for_each_interval(expression, [&out](const auto& interval) {
  detail::append_materialized_interval(out, interval);
 });

 return out;
}

// 统计展开后的区间段数，不统计每段内的键数。
template <expression ExprT>
constexpr std::size_t interval_count(const ExprT& expression)
{
 std::size_t count = 0;

 // 每次收到非空段才加一，合并前的重复覆盖不会单独计数。
 interval::for_each_interval(expression, [&count](const auto&) { ++count; });

 return count;
}

// 声明通用判空入口，允许并集对子表达式递归判空。
template <expression ExprT>
constexpr bool is_empty_expression(const ExprT& expression);

// 并集只有在左右都为空时才空，左侧非空即可短路。
template <expression LHS_T, expression RHS_T>
constexpr bool is_empty_expression(const detail::set_union_expr<LHS_T, RHS_T>& expression)
{
 return interval::is_empty_expression(expression.lhs) &&
        interval::is_empty_expression(expression.rhs);
}

// 按表达式类型选择直接检查边界或统计展开段数。
template <expression ExprT>
constexpr bool is_empty_expression(const ExprT& expression)
{
 // 单区间无需构造结果序列即可判空。
 if constexpr (interval_view<ExprT>) {
  return interval::is_empty(expression);
 }

 // 其他表达式没有输出段时才视为空集。
 return 0 == interval::interval_count(expression);
}

// 用具名枚举明确端点相等时是否放行。
enum struct endpoint_inclusion : std::uint8_t
{
 // 排除定位键本身。
 excluded,
 // 允许取到定位键。
 included
};

namespace detail {

// 将具名选项转换为构造边界所需的包含标志。
constexpr bool includes_endpoint(const endpoint_inclusion inclusion) noexcept
{
 return endpoint_inclusion::included == inclusion;
}

// 限制输入必须可直接构造域内的键值。
template <typename DomainT, typename ValueT>
concept domain_value_source =
 std::constructible_from<typename DomainT::value_type, ValueT>;

// 按原值类别构造域值，统一后续端点使用的键类型。
template <ordered_domain DomainT, typename ValueT>
requires domain_value_source<DomainT, ValueT>
constexpr auto value_for(ValueT&& value)
{
 return typename DomainT::value_type(std::forward<ValueT>(value));
}

// 把定位键和包含选项转换成持有键的有限边界。
template <ordered_domain DomainT>
constexpr auto boundary_for(const typename DomainT::value_type& value,
                            const endpoint_inclusion inclusion)
{
 using boundary_type = boundary<DomainT>;

 // 允许取等时生成闭端点。
 if (includes_endpoint(inclusion)) {
  return boundary_type::closed(value);
 }

 // 排除相等值时生成开端点。
 return boundary_type::open(value);
}

// 用同一转换逻辑构造有方向的下界或上界参数。
template <typename EndpointT, ordered_domain DomainT, typename ValueT>
requires domain_value_source<DomainT, ValueT>
constexpr EndpointT endpoint_for(ValueT&& value, const endpoint_inclusion inclusion)
{
 return EndpointT {
  // 将输入转换为域值，并保留调用方选择的开闭语义。
  .value = value_for<DomainT>(std::forward<ValueT>(value)),
  .inclusion = inclusion
 };
}

} // namespace detail

// 用独立类型表示下界，构造范围时可在编译期区分方向。
template <ordered_domain DomainT>
struct lower_endpoint final
{
 using domain_type = DomainT;
 using value_type = typename DomainT::value_type;
 using boundary_type = boundary<DomainT>;

 // 保存比较下限所需的键。
 value_type value;
 // 下界默认接纳定位键。
 endpoint_inclusion inclusion = endpoint_inclusion::included;

 // 生成区间使用的边界，复制键并带上包含选项。
 constexpr boundary_type as_boundary() const
 {
  return detail::boundary_for<DomainT>(value, inclusion);
 }
};

// 上界参数与下界分型，避免构造区间时颠倒方向。
template <ordered_domain DomainT>
struct upper_endpoint final
{
 using domain_type = DomainT;
 using value_type = typename DomainT::value_type;
 using boundary_type = boundary<DomainT>;

 // 保存比较上限所需的键。
 value_type value;
 // 上界默认排除定位键，与默认下界组成左闭右开范围。
 endpoint_inclusion inclusion = endpoint_inclusion::excluded;

 // 将上限位置和开闭选项转换为持有型边界。
 constexpr boundary_type as_boundary() const
 {
  return detail::boundary_for<DomainT>(value, inclusion);
 }
};

// 构造允许等于给定键的下界。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto lower_at_or_after(ValueT&& value)
{
 return detail::endpoint_for<lower_endpoint<DomainT>, DomainT>(
  std::forward<ValueT>(value),
  endpoint_inclusion::included);
}

// 构造严格大于给定键的下界，适合跳过已消费的游标。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto lower_after(ValueT&& value)
{
 return detail::endpoint_for<lower_endpoint<DomainT>, DomainT>(
  std::forward<ValueT>(value),
  endpoint_inclusion::excluded);
}

// 构造包含最后一个允许键的上界。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto upper_at_or_before(ValueT&& value)
{
 return detail::endpoint_for<upper_endpoint<DomainT>, DomainT>(
  std::forward<ValueT>(value),
  endpoint_inclusion::included);
}

// 构造以首个不允许键为界的开上界。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto upper_before(ValueT&& value)
{
 return detail::endpoint_for<upper_endpoint<DomainT>, DomainT>(
  std::forward<ValueT>(value),
  endpoint_inclusion::excluded);
}

// 保留两个有方向端点各自的开闭选择来构造区间。
template <ordered_domain DomainT>
constexpr auto between(lower_endpoint<DomainT> lower, upper_endpoint<DomainT> upper)
{
 return query<DomainT>::between(lower.as_boundary(), upper.as_boundary());
}

// 只给下界时让区间向正无穷延伸。
template <ordered_domain DomainT>
constexpr auto from(lower_endpoint<DomainT> lower)
{
 return query<DomainT>::between(lower.as_boundary(),
                                boundary<DomainT>::positive_infinity());
}

// 只给上界时从负无穷开始取值。
template <ordered_domain DomainT>
constexpr auto until(upper_endpoint<DomainT> upper)
{
 return query<DomainT>::between(boundary<DomainT>::negative_infinity(),
                                upper.as_boundary());
}

// 将输入转换为域键后只选取该键本身。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto at(ValueT&& value)
{
 return query<DomainT>::singleton(
  detail::value_for<DomainT>(std::forward<ValueT>(value)));
}

// 从给定键开始选择，包括该键。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto at_or_after(ValueT&& value)
{
 return from(lower_at_or_after<DomainT>(std::forward<ValueT>(value)));
}

// 从给定键之后开始选择，排除同值位置。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto after(ValueT&& value)
{
 return from(lower_after<DomainT>(std::forward<ValueT>(value)));
}

// 选择不晚于给定键的全部位置。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto at_or_before(ValueT&& value)
{
 return until(upper_at_or_before<DomainT>(std::forward<ValueT>(value)));
}

// 选择严格早于给定键的位置。
template <ordered_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto before(ValueT&& value)
{
 return until(upper_before<DomainT>(std::forward<ValueT>(value)));
}

// 直接传入两个值时默认包含下限、排除上限。
template <ordered_domain DomainT, typename LowerT, typename UpperT>
requires detail::domain_value_source<DomainT, LowerT> &&
         detail::domain_value_source<DomainT, UpperT>
constexpr auto between(LowerT&& lower, UpperT&& upper)
{
 return between(lower_at_or_after<DomainT>(std::forward<LowerT>(lower)),
                upper_before<DomainT>(std::forward<UpperT>(upper)));
}

// 两端都计入，适合以最后一个允许键指定上限。
template <ordered_domain DomainT, typename LowerT, typename UpperT>
requires detail::domain_value_source<DomainT, LowerT> &&
         detail::domain_value_source<DomainT, UpperT>
constexpr auto closed_between(LowerT&& lower, UpperT&& upper)
{
 return between(lower_at_or_after<DomainT>(std::forward<LowerT>(lower)),
                upper_at_or_before<DomainT>(std::forward<UpperT>(upper)));
}

// 同时排除两端，仅保留严格位于其间的值。
template <ordered_domain DomainT, typename LowerT, typename UpperT>
requires detail::domain_value_source<DomainT, LowerT> &&
         detail::domain_value_source<DomainT, UpperT>
constexpr auto open_between(LowerT&& lower, UpperT&& upper)
{
 return between(lower_after<DomainT>(std::forward<LowerT>(lower)),
                upper_before<DomainT>(std::forward<UpperT>(upper)));
}

// 将前缀转换成域值，按域提供的规则确定覆盖范围。
template <successor_domain DomainT, typename ValueT>
requires detail::domain_value_source<DomainT, ValueT>
constexpr auto prefix(ValueT&& value)
{
 auto prefix_value = detail::value_for<DomainT>(std::forward<ValueT>(value));

 // 仅在域定义了空前缀判定时启用全集快捷路径。
 if constexpr (requires {
                { DomainT::empty_prefix(prefix_value) } -> std::same_as<bool>;
               }) {
  // 空前缀匹配全域，无需计算后继。
  if (DomainT::empty_prefix(prefix_value)) {
   return query<DomainT>::universal();
  }
 }

 // 其他前缀交给单区间工厂计算排他上界。
 return query<DomainT>::prefix(std::move(prefix_value));
}

// 与闭下界求交，在原选择内保留游标本身及其后的值。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto starting_at(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return intersection(std::forward<ExprT>(expression),
                     at_or_after<domain_type>(std::forward<ValueT>(value)));
}

// 与开下界求交，续读时跳过已经处理过的游标键。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto starting_after(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return intersection(std::forward<ExprT>(expression),
                     after<domain_type>(std::forward<ValueT>(value)));
}

// 在原范围内截到给定键，允许保留该键。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto ending_at(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return intersection(std::forward<ExprT>(expression),
                     at_or_before<domain_type>(std::forward<ValueT>(value)));
}

// 用开上界截断原表达式，去掉指定键及之后的部分。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto ending_before(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return intersection(std::forward<ExprT>(expression),
                     before<domain_type>(std::forward<ValueT>(value)));
}

// 减去单点，只剔除指定键，可能把原段切成两段。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto without(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return difference(std::forward<ExprT>(expression),
                   at<domain_type>(std::forward<ValueT>(value)));
}

// 减去整个前缀对应的范围，保留其余键。
template <expression ExprT, typename ValueT>
requires detail::domain_value_source<expression_domain_t<ExprT>, ValueT>
constexpr auto without_prefix(ExprT&& expression, ValueT&& value)
{
 using domain_type = expression_domain_t<ExprT>;

 return difference(std::forward<ExprT>(expression),
                   prefix<domain_type>(std::forward<ValueT>(value)));
}

// 先限定前缀，再从游标处开始，游标不会扩大前缀范围。
template <successor_domain DomainT, typename PrefixT, typename CursorT>
requires detail::domain_value_source<DomainT, PrefixT> &&
         detail::domain_value_source<DomainT, CursorT>
constexpr auto prefix_starting_at(PrefixT&& prefix_value, CursorT&& cursor)
{
 return starting_at(prefix<DomainT>(std::forward<PrefixT>(prefix_value)),
                    std::forward<CursorT>(cursor));
}

// 从前缀范围内严格晚于游标的位置继续读取。
template <successor_domain DomainT, typename PrefixT, typename CursorT>
requires detail::domain_value_source<DomainT, PrefixT> &&
         detail::domain_value_source<DomainT, CursorT>
constexpr auto prefix_starting_after(PrefixT&& prefix_value, CursorT&& cursor)
{
 return starting_after(prefix<DomainT>(std::forward<PrefixT>(prefix_value)),
                       std::forward<CursorT>(cursor));
}

// 声明同域表达式的相交判断，供组合节点递归调用。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool intersects(const LHS_T& lhs, const RHS_T& rhs);

// 两个单段可直接检查是否相交，无需构造交集结果。
template <interval_view LHS_T, interval_view RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool intersects(const LHS_T& lhs, const RHS_T& rhs)
{
 const auto lhs_bounds = detail::bounds_of(lhs);
 const auto rhs_bounds = detail::bounds_of(rhs);

 // 空段与任意范围均无交集。
 if (detail::empty_interval(lhs, lhs_bounds) ||
     detail::empty_interval(rhs, rhs_bounds)) {
  return false;
 }

 // 两个方向都不能证明分离时才相交，相接键须被两边同时包含。
 return !detail::disjoint_before(lhs, rhs) &&
        !detail::disjoint_before(rhs, lhs);
}

namespace detail {

// 将两边展开为有序区间序列，用两个迭代器寻找首个交集。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool canonical_intersects(const LHS_T& lhs, const RHS_T& rhs)
{
 // 分别保存两侧结果，以便每轮只推进较早结束的一方。
 const auto lhs_intervals = interval::compile_intervals(lhs);
 const auto rhs_intervals = interval::compile_intervals(rhs);
 auto lhs_it = std::begin(lhs_intervals);
 auto rhs_it = std::begin(rhs_intervals);

 // 任一序列耗尽就没有新的候选对。
 while (lhs_it != std::end(lhs_intervals) &&
        rhs_it != std::end(rhs_intervals)) {
  // 左段早于右段且不相交，也不会命中更晚的右段。
  if (disjoint_before(*lhs_it, *rhs_it)) {
   ++lhs_it;
   continue;
  }

  // 右段更早时保留左段，只推进右侧。
  if (disjoint_before(*rhs_it, *lhs_it)) {
   ++rhs_it;
   continue;
  }

  // 两个方向均未分离，找到一对重叠段即可结束。
  return true;
 }

 // 扫描耗尽仍未命中，两个表达式互斥。
 return false;
}

// 逐段确认内层集合都被外层覆盖，外层游标只向前移动。
template <expression OuterT, expression InnerT>
requires same_expression_domain<OuterT, InnerT>
constexpr bool canonical_encloses(const OuterT& outer, const InnerT& inner)
{
 // 两侧先展开并合并，跨越外层缺口的内段不可能被单段覆盖。
 const auto outer_intervals = interval::compile_intervals(outer);
 const auto inner_intervals = interval::compile_intervals(inner);
 auto outer_it = std::begin(outer_intervals);
 const auto outer_end = std::end(outer_intervals);

 // 检查每个内段，内层为空时自然满足包含关系。
 return std::ranges::all_of(inner_intervals, [&outer_it, outer_end](const auto& inner_interval) {
  // 跳过与当前内段有明确间隔且更早的外段。
  while (outer_it != outer_end && definitely_before(*outer_it, inner_interval)) {
   ++outer_it;
  }

  // 必须仍有候选外段，并且从内段扣除它后没有残留。
  return outer_it != outer_end &&
         interval::is_empty_expression(interval::difference(inner_interval, *outer_it));
 });
}

} // namespace detail

// 左侧是并集时任一分支命中右段即可判为相交。
template <expression LHS_T, expression RHS_T, interval_view OtherT>
requires same_expression_domain<LHS_T, OtherT>
constexpr bool intersects(const detail::set_union_expr<LHS_T, RHS_T>& lhs, const OtherT& rhs)
{
 return interval::intersects(lhs.lhs, rhs) ||
        interval::intersects(lhs.rhs, rhs);
}

// 右侧是并集时分别与左段比较，首个命中即可短路。
template <interval_view OtherT, expression LHS_T, expression RHS_T>
requires same_expression_domain<OtherT, LHS_T>
constexpr bool intersects(const OtherT& lhs, const detail::set_union_expr<LHS_T, RHS_T>& rhs)
{
 return interval::intersects(lhs, rhs.lhs) ||
        interval::intersects(lhs, rhs.rhs);
}

// 其余组合表达式统一交给有序区间扫描。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool intersects(const LHS_T& lhs, const RHS_T& rhs)
{
 return detail::canonical_intersects(lhs, rhs);
}

// 对相交结论取反，空集也与自身不相交。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool is_disjoint(const LHS_T& lhs, const RHS_T& rhs)
{
 return !interval::intersects(lhs, rhs);
}

// 声明有方向的包含关系，先传覆盖范围再传待验证集合。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool encloses(const LHS_T& outer, const RHS_T& inner);

// 单区间包含等价于从内段扣掉外段后不剩任何部分。
template <interval_view OuterT, interval_view InnerT>
requires same_expression_domain<OuterT, InnerT>
constexpr bool encloses(const OuterT& outer, const InnerT& inner)
{
 return interval::is_empty_expression(interval::difference(inner, outer));
}

// 外段要包含整个并集，就必须同时包含它的两个分支。
template <interval_view OuterT, expression LHS_T, expression RHS_T>
requires same_expression_domain<OuterT, LHS_T>
constexpr bool encloses(const OuterT& outer, const detail::set_union_expr<LHS_T, RHS_T>& inner)
{
 return interval::encloses(outer, inner.lhs) &&
        interval::encloses(outer, inner.rhs);
}

// 复杂包含关系通过按序扫描合并后的区间验证。
template <expression LHS_T, expression RHS_T>
requires same_expression_domain<LHS_T, RHS_T>
constexpr bool encloses(const LHS_T& outer, const RHS_T& inner)
{
 return detail::canonical_encloses(outer, inner);
}

} // namespace ceph::libfdb::interval

#endif
