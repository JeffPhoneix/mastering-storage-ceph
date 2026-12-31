// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_COMMON_CONTAINER_CONCEPTS_H
 #define CEPH_COMMON_CONTAINER_CONCEPTS_H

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

#include <ranges>
#include <cstddef>
#include <utility>
#include <concepts>
#include <iterator>
#include <algorithm>
#include <type_traits>

/* A helpful collection of C++ Concepts that aren't available in the C++23
* standard. The goal here is to provide common and practical concepts and
* capability queries.
*
* Some of the material is derived from:
*  - https://eel.is/c++draft/range.utility.conv
*  - https://en.cppreference.com/w/cpp/ranges/to
*
* The facilities provided by this mini-library include:
*   - some Concepts not in C++ (such as associative_container and
*   unordered_associative_container);
*   - a local name for some exposition-only C++ concepts used by the standard (such as
*   container_compatible_range);
*
*   - capability query predicates, which make metaprogramming tasks more straightforward
*   and are very useful in a variety of algorithms;
*
*   - end()/begin() style function forms for some container operations (like clear());
*
*   - utility functions for capturing common cases like optionally clearing a container
*   based on whether or not the operation is supported by its concrete type;
*
*   - append helpers that construct values through the container's natural
*   insertion operation, including stateful appenders for forward-only containers;
*
*   - range materialization helpers for building containers without requiring
*   std::ranges::to support from the local standard library;
*
*   Note that a number of the things you might wish were in here are already in implemented
*   in the Standard Library-- as a guide (depending on your mental model!) this may be helpful:
*   - ceph::concepts::sequence -> std::ranges::input_range
*   - ceph::concepts::contiguous_sequence -> std::ranges::contiguous_range
*   - ceph::util::erase_if -> std::erase_if
*   - ceph::util::size -> std::ranges::size
*   - ceph::util::empty -> std::ranges::empty
*
* Capability predicates such as can_erase_if and has_size are not direct
* operation wrappers; keep them when they make generic constraints clearer.
*
* This header also keeps local names for useful C++23 exposition-only
* constraints from ranges::to, including reservable_container and
* container_appendable.
*/

// General Concepts:
namespace ceph::concepts {

// 在编译期判断目标类型是否与候选列表中的任一类型完全相同。
template <typename T, typename ...Ts>
concept same_as_any = (std::same_as<T, Ts> || ...);

// 用有序关联容器的比较器和边界查询能力筛选模板实参。
template <typename ContainerT>
concept associative_container = requires(ContainerT& c, const ContainerT& cc,
                                         const typename ContainerT::key_type& key) {
  // 先要求能遍历容器，再核对键和值的相关类型。
  requires std::ranges::range<ContainerT>;

  typename ContainerT::key_type;
  typename ContainerT::value_type;
  // 键比较和值比较可用不同类型，后续分别核对返回值。
  typename ContainerT::key_compare;
  typename ContainerT::value_compare;
  // 可写与只读查询各自应返回对应的迭代器。
  typename ContainerT::iterator;
  typename ContainerT::const_iterator;
  typename ContainerT::size_type;

  // 只读容器也要能取出声明的两个比较器。
  { cc.key_comp() } -> std::same_as<typename ContainerT::key_compare>;
  { cc.value_comp() } -> std::same_as<typename ContainerT::value_compare>;
  // 同一个键须能在两种常量限定下用于查找。
  { c.find(key) } -> std::same_as<typename ContainerT::iterator>;
  { cc.find(key) } -> std::same_as<typename ContainerT::const_iterator>;
  // 计数允许转换为容器的大小类型。
  { c.count(key) } -> std::convertible_to<typename ContainerT::size_type>;
  // 下界与上界查询都须保留容器的常量限定。
  { c.lower_bound(key) } -> std::same_as<typename ContainerT::iterator>;
  { cc.lower_bound(key) } -> std::same_as<typename ContainerT::const_iterator>;
  { c.upper_bound(key) } -> std::same_as<typename ContainerT::iterator>;
  { cc.upper_bound(key) } -> std::same_as<typename ContainerT::const_iterator>;
  // 等价区间这里只要求调用成立，不限定返回类型。
  { c.equal_range(key) };
  { cc.equal_range(key) };
};

// 以散列器、键相等判定和桶数量识别无序关联容器。
template <typename ContainerT>
concept unordered_associative_container = requires(ContainerT& c, const ContainerT& cc,
                                                   const typename ContainerT::key_type& key) {
  // 仍需能遍历元素，散列查找能力不能替代范围接口。
  requires std::ranges::range<ContainerT>;

  typename ContainerT::key_type;
  typename ContainerT::value_type;
  // 散列器负责选桶，等价判定用于区分冲突的键。
  typename ContainerT::hasher;
  typename ContainerT::key_equal;
  typename ContainerT::iterator;
  typename ContainerT::const_iterator;
  typename ContainerT::size_type;

  // 只读实例必须能取出与声明类型一致的散列及比较对象。
  { cc.hash_function() } -> std::same_as<typename ContainerT::hasher>;
  { cc.key_eq() } -> std::same_as<typename ContainerT::key_equal>;
  // 分别检查可写和只读查找返回的迭代器。
  { c.find(key) } -> std::same_as<typename ContainerT::iterator>;
  { cc.find(key) } -> std::same_as<typename ContainerT::const_iterator>;
  // 允许键对应多个元素，只检查计数和等价范围接口。
  { c.count(key) } -> std::convertible_to<typename ContainerT::size_type>;
  { c.equal_range(key) };
  { cc.equal_range(key) };
  // 桶数量需能用容器大小类型表示。
  { c.bucket_count() } -> std::convertible_to<typename ContainerT::size_type>;
};

// 以实际解引用结果判断输入范围能否隐式提供目标元素。
template <typename RangeT, typename T>
concept container_compatible_range =
  std::ranges::input_range<RangeT> && std::convertible_to<std::ranges::range_reference_t<RangeT>, T>;

// 预留容量的完整约束要求可取范围大小且容量类型与之相同。
template <typename ContainerT>
concept reservable_container =
  std::ranges::sized_range<ContainerT> &&
  requires(ContainerT& c, std::ranges::range_size_t<ContainerT> n) {
    // 预留参数沿用范围的大小类型，容量和最大规模也必须精确匹配。
    c.reserve(n);
    { c.capacity() } -> std::same_as<decltype(n)>;
    { c.max_size() } -> std::same_as<decltype(n)>;
  };

// 以下任一尾部操作可用即可接收给定引用类别的单个值。
template <typename ContainerT, typename RefT>
concept container_appendable = requires(ContainerT& c, RefT&& ref) {
  requires
    // 优先列出不需要位置参数的尾部操作。
    requires { c.emplace_back(std::forward<RefT>(ref)); } ||
    requires { c.push_back(std::forward<RefT>(ref)); } ||
    // 带位置的原位构造还要求返回与尾迭代器相同的类型。
    requires { { c.emplace(c.end(), std::forward<RefT>(ref)) } -> std::same_as<decltype(c.end())>; } ||
    requires { c.insert(c.end(), std::forward<RefT>(ref)); };
};

} // namespace ceph::concepts

// Capability Queries:
namespace ceph::concepts {

// 检查构造参数包能否直接转发到容器尾部。
template <typename ContainerT, typename... ArgsT>
concept has_emplace_back = requires(ContainerT& c, ArgsT&&... args) {
  c.emplace_back(std::forward<ArgsT>(args)...);
};

// 检查现有元素能否按给定值类别追加到尾部。
template <typename ContainerT, typename T>
concept has_push_back = requires(ContainerT& c, T&& v) {
  c.push_back(std::forward<T>(v));
};

// 要求以尾迭代器为位置原位构造后返回容器迭代器。
template <typename ContainerT, typename... ArgsT>
concept has_emplace_append = requires(ContainerT& c, ArgsT&&... args) {
  { c.emplace(std::end(c), std::forward<ArgsT>(args)...) } ->
    std::same_as<typename ContainerT::iterator>;
};

// 检查能否把一个现成值插到尾位置。
template <typename ContainerT, typename T>
concept has_insert_append = requires(ContainerT& c, T&& v) {
  c.insert(std::end(c), std::forward<T>(v));
};

// 供映射解码选择下标路径，移动键后必须取得可写的映射值引用。
template <typename ContainerT>
concept has_subscript_operator = requires(ContainerT& c, typename ContainerT::key_type& key) {
  { c[std::move(key)] } -> std::same_as<typename ContainerT::mapped_type&>;
};

// 供保留原表的解码路径检查仅凭键插入并取得迭代器和插入结果的能力。
template <typename ContainerT>
concept has_try_emplace_key = requires(ContainerT& c, typename ContainerT::key_type& key) {
  { c.try_emplace(std::move(key)) } ->
    std::same_as<std::pair<typename ContainerT::iterator, bool>>;
};

// 检查单向容器能否在给定前驱之后直接构造元素。
template <typename ContainerT, typename IteratorT, typename... ArgsT>
concept has_emplace_after = requires(ContainerT& c, IteratorT pos, ArgsT&&... args) {
  c.emplace_after(pos, std::forward<ArgsT>(args)...);
};

// 检查能否在前驱位置之后插入已有值。
template <typename ContainerT, typename IteratorT, typename T>
concept has_insert_after = requires(ContainerT& c, IteratorT pos, T&& v) {
  c.insert_after(pos, std::forward<T>(v));
};

// 检查容器是否直接接受整个范围作为追加参数。
template <typename ContainerT, typename RangeT>
concept has_append_range = requires(ContainerT& c, RangeT&& range) {
  c.append_range(std::forward<RangeT>(range));
};

// 检查能否在尾位置使用范围插入接口。
template <typename ContainerT, typename RangeT>
concept has_insert_range_append = requires(ContainerT& c, RangeT&& range) {
  c.insert_range(std::end(c), std::forward<RangeT>(range));
};

// 允许通过传统首尾迭代器重载把输入范围插到末尾。
template <typename ContainerT, typename RangeT>
concept has_insert_iterator_range_append = requires(ContainerT& c, RangeT&& range) {
  requires std::ranges::input_range<RangeT>;

  // 以具名范围取两端，要求这对实参能匹配插入重载。
  c.insert(std::end(c), std::begin(range), std::end(range));
};

// 检查任意给定位置是否可直接接收范围。
template <typename ContainerT, typename IteratorT, typename RangeT>
concept has_insert_range = requires(ContainerT& c, IteratorT pos, RangeT&& range) {
  c.insert_range(pos, std::forward<RangeT>(range));
};

// 检查任意位置是否可接收输入范围的首尾迭代器。
template <typename ContainerT, typename IteratorT, typename RangeT>
concept has_insert_iterator_range = requires(ContainerT& c, IteratorT pos, RangeT&& range) {
  requires std::ranges::input_range<RangeT>;

  c.insert(pos, std::begin(range), std::end(range));
};

// 检查能否用单个值在容器头部直接构造。
template <typename ContainerT, typename T>
concept has_emplace_front = requires(ContainerT& c, T&& v) {
  c.emplace_front(std::forward<T>(v));
};

// 检查头部压入接口是否接受当前值类别。
template <typename ContainerT, typename T>
concept has_push_front = requires(ContainerT& c, T&& v) {
  c.push_front(std::forward<T>(v));
};

// 检查起始位置原位构造能否返回容器迭代器。
template <typename ContainerT, typename T>
concept has_emplace_at_begin = requires(ContainerT& c, T&& v) {
  { c.emplace(std::begin(c), std::forward<T>(v)) } -> std::same_as<typename ContainerT::iterator>;
};

// 检查是否可借助起始迭代器完成头插。
template <typename ContainerT, typename T>
concept has_insert_at_begin = requires(ContainerT& c, T&& v) {
  c.insert(std::begin(c), std::forward<T>(v));
};

// 检查能否直接弹出首元素，容器非空仍由调用方保证。
template <typename ContainerT>
concept has_pop_front = requires(ContainerT& c) {
  c.pop_front();
};

// 检查能否按起始迭代器删除首元素。
template <typename ContainerT>
concept has_erase_begin = requires(ContainerT& c) {
  c.erase(std::begin(c));
};

// 由实参类型决定探测按键还是按位置删除。
template <typename ContainerT, typename ArgT>
concept has_erase = requires(ContainerT& c, ArgT&& v) {
  c.erase(std::forward<ArgT>(v));
};

// 检查删除区间能否接受给定迭代器和结束标记组合。
template <typename ContainerT, typename IteratorT, typename SentinelT>
concept has_erase_range = requires(ContainerT& c, IteratorT first, SentinelT last) {
  c.erase(first, last);
};

// 检查容器自身能否按谓词移除元素。
template <typename ContainerT, typename PredicateT>
concept has_remove_if = requires(ContainerT& c, PredicateT pred) {
  c.remove_if(pred);
};

// 检查是否支持一次移除所有元素。
template <typename ContainerT>
concept has_clear = requires(ContainerT& c) {
  c.clear();
};

// 解码器据此决定能否按待读元素数提前预留空间。
template <typename ContainerT>
concept has_reserve = requires(ContainerT& c, std::size_t n) {
  c.reserve(n);
};

// 只要求只读容量结果能转换为元素数量。
template <typename ContainerT>
concept has_capacity = requires(const ContainerT& c) {
  { c.capacity() } -> std::convertible_to<std::size_t>;
};

// 检查容器可表示的最大元素数能否转为本机大小类型。
template <typename ContainerT>
concept has_max_size = requires(const ContainerT& c) {
  { c.max_size() } -> std::convertible_to<std::size_t>;
};

// 检查只读实例能否通过成员函数提供当前元素数。
template <typename ContainerT>
concept has_size = requires(const ContainerT& c) {
  { c.size() } -> std::convertible_to<std::size_t>;
};

// 检查判空结果能否隐式转换为布尔值。
template <typename ContainerT>
concept has_empty = requires(const ContainerT& c) {
  { c.empty() } -> std::convertible_to<bool>;
};

// 检查容器能否按元素数调整逻辑大小。
template <typename ContainerT>
concept has_resize = requires(ContainerT& c, std::size_t n) {
  c.resize(n);
};

} // namespace ceph::concepts

// Helpers for composing aggregate capability checks:
namespace ceph::concepts::detail {

// 整段追加也可由尾位置的范围或迭代器对插入实现。
template <typename ContainerT, typename RangeT>
concept can_append_with_insert =
  ceph::concepts::has_insert_range_append<ContainerT, RangeT> || ceph::concepts::has_insert_iterator_range_append<ContainerT, RangeT>;

} // namespace ceph::concepts::detail

// Aggregate Capability Checks:
namespace ceph::concepts {

// 复用单值追加约束，供通用尾插接口筛选重载。
template <typename ContainerT, typename T>
concept can_append =
  container_appendable<ContainerT, T>;

// 接受直接原位构造，也接受先构造元素再追加的容器。
template <typename ContainerT, typename... ArgsT>
concept can_emplace_append =
  has_emplace_back<ContainerT, ArgsT...> ||
  has_emplace_append<ContainerT, ArgsT...> ||
  // 回退路径同时要求能构造临时值且能把它交给容器。
  (std::constructible_from<typename ContainerT::value_type, ArgsT...> &&
   can_append<ContainerT, typename ContainerT::value_type>);

// 在前驱后添加单值可选原位构造或普通插入。
template <typename ContainerT, typename IteratorT, typename T>
concept can_insert_after =
  has_emplace_after<ContainerT, IteratorT, T> ||
  has_insert_after<ContainerT, IteratorT, T>;

// 多个构造参数无法直接传入时，允许先构造完整元素。
template <typename ContainerT, typename IteratorT, typename... ArgsT>
concept can_emplace_after =
  has_emplace_after<ContainerT, IteratorT, ArgsT...> ||
  (std::constructible_from<typename ContainerT::value_type, ArgsT...> &&
   can_insert_after<ContainerT, IteratorT, typename ContainerT::value_type>);

// 输入范围可整段追加、整段插入或逐元素构造。
template <typename ContainerT, typename RangeT>
concept can_append_range =
  std::ranges::input_range<RangeT> &&
  (has_append_range<ContainerT, RangeT> ||
   detail::can_append_with_insert<ContainerT, RangeT> ||
   // 逐项路径用实际引用类型判断可行性，兼顾代理引用。
   can_emplace_append<ContainerT, std::ranges::range_reference_t<RangeT>>);

// 任意位置插入要求范围接口或迭代器对接口至少一个成立。
template <typename ContainerT, typename IteratorT, typename RangeT>
concept can_insert_any_range =
  has_insert_range<ContainerT, IteratorT, RangeT> || has_insert_iterator_range<ContainerT, IteratorT, RangeT>;

// 头部操作可以借助专用接口或把起始迭代器作为插入位置。
template <typename ContainerT, typename T>
concept can_prepend =
  has_emplace_front<ContainerT, T> ||
  has_push_front<ContainerT, T> ||
  has_emplace_at_begin<ContainerT, T> ||
  has_insert_at_begin<ContainerT, T>;

// 检查能否组合标准移除算法和尾段删除来按条件清理。
template <typename ContainerT, typename PredicateT>
concept can_erase_remove_if = requires(ContainerT& c, PredicateT pred) {
  // 传统算法需要起点和终点是同一种迭代器。
  requires std::ranges::common_range<ContainerT>;
  // 算法只重排保留元素，容器还须能删除剩余区间。
  requires has_erase_range<ContainerT,
                           std::ranges::iterator_t<ContainerT>,
                           std::ranges::sentinel_t<ContainerT>>;

  // 此处只探测调用表达式，不执行谓词或修改容器。
  std::remove_if(std::begin(c), std::end(c), pred);
};

// 按条件删除可由容器成员或移除再擦除两步实现。
template <typename ContainerT, typename PredicateT>
concept can_erase_if =
  has_remove_if<ContainerT, PredicateT> || can_erase_remove_if<ContainerT, PredicateT>;

// 首元素既可直接弹出，也可按位置删除。
template <typename ContainerT>
concept can_remove_front =
  has_pop_front<ContainerT> || has_erase_begin<ContainerT>;

} // namespace ceph::concepts

// Helpers:
//  - most of these try to "do the right thing" with the underlying container
//  as-appropriate; use some caution in performance-sensitive situations (although
//  the answer may be far from cut and dried as cache locality and other features
//  of modern CPUs can produce extremely counterintuitive results vis-a-vis O(n),
//  n may need to be surprisingly large before inserting at the head of a list is
//  *actually* faster than shifting an array, for instance):
namespace ceph::util {

// 为单个值按固定优先级选择一种尾部写入操作。
template <typename ContainerT, typename T>
requires ceph::concepts::can_append<ContainerT, T>
constexpr void push_back(ContainerT& c, T&& v)
{
  // 优先在尾部直接构造，成功调用后立即结束以免重复写入。
  if constexpr (ceph::concepts::has_emplace_back<ContainerT, T>) {
    c.emplace_back(std::forward<T>(v));
    return;
  }

  // 缺少直接构造接口时尝试普通尾部压入。
  if constexpr (ceph::concepts::has_push_back<ContainerT, T>) {
    c.push_back(std::forward<T>(v));
    return;
  }

  // 没有专用尾插接口时把末端迭代器交给原位构造。
  if constexpr (ceph::concepts::has_emplace_append<ContainerT, T>) {
    c.emplace(std::end(c), std::forward<T>(v));
    return;
  }

  // 最后用普通位置插入，关联容器可将末端当作提示。
  if constexpr (ceph::concepts::has_insert_append<ContainerT, T>) {
    c.insert(std::end(c), std::forward<T>(v));
    return;
  }
}

// Note: emplace_back() can return a reference, hence decltype(auto):
// 直接转发原生尾部构造并保留返回类型及引用限定。
template <typename ContainerT, typename... ArgsT>
constexpr decltype(auto) emplace_back(ContainerT& c, ArgsT&&... args)
{
  return c.emplace_back(std::forward<ArgsT>(args)...);
}

// 将任意构造参数追加为一个元素，统一丢弃底层返回值。
template <typename ContainerT, typename... ArgsT>
requires ceph::concepts::can_emplace_append<ContainerT, ArgsT...>
constexpr void emplace_append(ContainerT& c, ArgsT&&... args)
{
  // 有专用尾部构造时直接转发整组参数。
  if constexpr (ceph::concepts::has_emplace_back<ContainerT, ArgsT...>) {
    c.emplace_back(std::forward<ArgsT>(args)...);
    return;
  }

  // 其次在末端位置构造，避免先创建临时元素。
  if constexpr (ceph::concepts::has_emplace_append<ContainerT, ArgsT...>) {
    c.emplace(std::end(c), std::forward<ArgsT>(args)...);
    return;
  }

  // 回退时先构造目标值，再复用单值尾插选择逻辑。
  if constexpr (std::constructible_from<typename ContainerT::value_type, ArgsT...>) {
    push_back(c, typename ContainerT::value_type(std::forward<ArgsT>(args)...));
  }
}

// 将输入范围并入已有容器，保留原有元素。
template <typename ContainerT, typename RangeT>
requires ceph::concepts::can_append_range<ContainerT, RangeT>
constexpr void append_range(ContainerT& c, RangeT&& range)
{
  // 原生整段追加可直接接收转发后的范围。
  if constexpr (ceph::concepts::has_append_range<ContainerT, RangeT>) {
    c.append_range(std::forward<RangeT>(range));
    return;
  }

  // 其次将整个范围插入容器末端。
  if constexpr (ceph::concepts::has_insert_range_append<ContainerT, RangeT>) {
    c.insert_range(std::end(c), std::forward<RangeT>(range));
    return;
  }

  // 传统容器可用输入范围的首尾迭代器完成批量插入。
  if constexpr (ceph::concepts::has_insert_iterator_range_append<ContainerT, RangeT>) {
    c.insert(std::end(c), std::begin(range), std::end(range));
    return;
  }

  // 仅有单值接口时逐项追加，无需先把输入物化为临时容器。
  if constexpr (ceph::concepts::can_emplace_append<ContainerT, std::ranges::range_reference_t<RangeT>>) {
    // 保留每次解引用产生的值类别，避免强制移动左值元素。
    for (auto&& v : range) {
      emplace_append(c, std::forward<decltype(v)>(v));
    }
    return;
  }
}

// 在指定位置插入整段输入，位置有效性由调用方保证。
template <typename ContainerT, typename IteratorT, typename RangeT>
requires ceph::concepts::can_insert_any_range<ContainerT, IteratorT, RangeT>
constexpr void insert_range(ContainerT& c, IteratorT pos, RangeT&& range)
{
  // 优先直接转发范围和插入位置。
  if constexpr (ceph::concepts::has_insert_range<ContainerT, IteratorT, RangeT>) {
    c.insert_range(pos, std::forward<RangeT>(range));
    return;
  }

  // 缺少范围接口时再传入首尾迭代器。
  if constexpr (ceph::concepts::has_insert_iterator_range<ContainerT, IteratorT, RangeT>) {
    c.insert(pos, std::begin(range), std::end(range));
    return;
  }
}

// 在给定前驱之后插入并返回底层结果，供调用方推进位置。
template <typename ContainerT, typename IteratorT, typename T>
requires ceph::concepts::can_insert_after<ContainerT, IteratorT, T>
constexpr auto insert_after(ContainerT& c, IteratorT pos, T&& v)
{
  // 优先原位建立新节点并返回其位置。
  if constexpr (ceph::concepts::has_emplace_after<ContainerT, IteratorT, T>) {
    return c.emplace_after(pos, std::forward<T>(v));
  }

  // 只有普通后插接口时沿用其返回值。
  if constexpr (ceph::concepts::has_insert_after<ContainerT, IteratorT, T>) {
    return c.insert_after(pos, std::forward<T>(v));
  }
}

// 将一组构造参数转换为前驱之后的新元素。
template <typename ContainerT, typename IteratorT, typename... ArgsT>
requires ceph::concepts::can_emplace_after<ContainerT, IteratorT, ArgsT...>
constexpr auto emplace_after(ContainerT& c, IteratorT pos, ArgsT&&... args)
{
  // 能直接原位构造时无需临时值。
  if constexpr (ceph::concepts::has_emplace_after<ContainerT, IteratorT, ArgsT...>) {
    return c.emplace_after(pos, std::forward<ArgsT>(args)...);
  }

  // 否则先构造元素，再交给单值后插接口。
  if constexpr (std::constructible_from<typename ContainerT::value_type, ArgsT...>) {
    return insert_after(c, pos, typename ContainerT::value_type(std::forward<ArgsT>(args)...));
  }
}

// Fills a role similar to back_inserter(), but calling emplace_append().
// 为常规容器提供不保存迭代器的连续追加入口。
template <typename ContainerT>
struct container_appender final {
  // 借用目标容器，调用方须让它活得比追加器久。
  ContainerT& container;

 public:
  // 只绑定现有容器，不清空已有元素。
  explicit constexpr container_appender(ContainerT& c)
    : container(c) {}

 public:
  // 每次调用重新选择尾插操作，扩容后也不依赖旧迭代器。
  template <typename... ArgsT>
  requires ceph::concepts::can_emplace_append<ContainerT, ArgsT...>
  constexpr void emplace(ArgsT&&... args)
  {
    emplace_append(container, std::forward<ArgsT>(args)...);
  }
};

// 为仅能向前遍历的容器保存上次插入的位置。
template <typename ContainerT>
struct emplace_after_appender final {
  // 所有插入都直接修改借用的容器。
  ContainerT& container;
  // 前驱游标在两次插入之间必须保持有效。
  std::ranges::iterator_t<ContainerT> pos;

 public:
  // 从首元素之前开始，非空容器中新序列会位于旧元素之前。
  explicit constexpr emplace_after_appender(ContainerT& c)
    : container(c),
      pos(c.before_begin()) {}

 public:
  // 将新节点插在前一次结果之后，保持输入次序。
  template <typename... ArgsT>
  requires ceph::concepts::can_emplace_after<ContainerT,
                                             std::ranges::iterator_t<ContainerT>,
                                             ArgsT...>
  constexpr void emplace(ArgsT&&... args)
  {
    // 每次保存新节点位置，避免反复从表头查找或倒置顺序。
    pos = emplace_after(container, pos, std::forward<ArgsT>(args)...);
  }
};

// 根据遍历方向和前置哨兵接口选择追加器类型。
template <typename ContainerT>
constexpr auto make_appender(ContainerT& c)
{
  // 只为可前向但不可双向遍历且有首前位置的范围启用游标。
  constexpr auto inserts_after =
    std::ranges::forward_range<ContainerT> &&
    !std::ranges::bidirectional_range<ContainerT> &&
    requires (ContainerT& container) {
      container.before_begin();
    };

  // 单向链表使用带前驱状态的追加器。
  if constexpr (inserts_after) {
    return emplace_after_appender<ContainerT> { c };
  }

  // 其余容器在实际写入时再选择尾部接口。
  if constexpr (!inserts_after) {
    return container_appender<ContainerT> { c };
  }
}

// 转发单个键或迭代器并交回对应删除结果。
template <typename ContainerT, typename ArgT>
constexpr auto erase(ContainerT& c, ArgT&& v)
{
  return c.erase(std::forward<ArgT>(v));
}

// 将整个待删区间一次交给底层容器。
template <typename ContainerT, typename IteratorT, typename SentinelT>
constexpr auto erase(ContainerT& c, IteratorT first, SentinelT last)
{
  return c.erase(first, last);
}

// 在首元素之前添加一个值，多种接口可用时只执行第一种。
template <typename ContainerT, typename T>
requires ceph::concepts::can_prepend<ContainerT, T>
constexpr void push_front(ContainerT& c, T&& v)
{
  // 优先通过头部专用接口原位构造。
  if constexpr (ceph::concepts::has_emplace_front<ContainerT, T>) {
    c.emplace_front(std::forward<T>(v));
    return;
  }

  // 其次直接压入给定值。
  if constexpr (ceph::concepts::has_push_front<ContainerT, T>) {
    c.push_front(std::forward<T>(v));
    return;
  }

  // 无专用头插操作时尝试在起始位置构造。
  if constexpr (ceph::concepts::has_emplace_at_begin<ContainerT, T>) {
    c.emplace(std::begin(c), std::forward<T>(v));
    return;
  }

  // 最后以起始迭代器为位置插入现有值。
  if constexpr (ceph::concepts::has_insert_at_begin<ContainerT, T>) {
    c.insert(std::begin(c), std::forward<T>(v));
    return;
  }
}

// 移除首元素前调用方须确保容器非空。
template <typename ContainerT>
requires ceph::concepts::can_remove_front<ContainerT>
constexpr void pop_front(ContainerT& c)
{
  // 有专用弹出操作时不必显式获取迭代器。
  if constexpr (ceph::concepts::has_pop_front<ContainerT>) {
    c.pop_front();
    return;
  }

  // 其他受支持的容器通过删除起始位置完成移除。
  if constexpr (ceph::concepts::has_erase_begin<ContainerT>) {
    c.erase(std::begin(c));
    return;
  }
}

// 按元素个数返回已分配容量，与实际大小区分。
template <typename ContainerT>
constexpr std::size_t capacity(const ContainerT& c)
{
  return c.capacity();
}

// 获取容器可容纳的理论最大元素数。
template <typename ContainerT>
constexpr std::size_t max_size(const ContainerT& c)
{
  return c.max_size();
}

// 按元素数改变逻辑长度，缩小时移除多余元素。
template <typename ContainerT>
constexpr void resize(ContainerT& c, std::size_t n)
{
  c.resize(n);
}

// 调用容器自身的清空操作，不额外请求释放容量。
template <typename ContainerT>
constexpr void clear(ContainerT& c)
{
  c.clear();
}

// It's often handy to be able to easily resize if possible,
// but continue along either way-- so, here we are:
// 只对支持调整长度的容器改变元素数。
template <typename ContainerT>
constexpr void maybe_resize(ContainerT& c, std::size_t n)
{
  // 无对应接口时编译期跳过，容器保持原状。
  if constexpr (ceph::concepts::has_resize<ContainerT>) {
    c.resize(n);
  }
}

// reserve() also is frequently "nice to have" in some algorithms:
// 按预期元素数尝试预留空间，无需所有容器都支持容量管理。
template <typename ContainerT>
constexpr void maybe_reserve(ContainerT& c, std::size_t n)
{
  // 仅在成员调用成立时申请容量，不提前构造元素。
  if constexpr (ceph::concepts::has_reserve<ContainerT>) {
    c.reserve(n);
  }
}

// 将输入范围收集到新建的目标容器，插入顺序和去重规则由容器决定。
template <typename ContainerT, std::ranges::input_range RangeT>
requires ceph::concepts::can_append_range<ContainerT, RangeT>
constexpr ContainerT collect_as(RangeT&& range)
{
  // 输出从默认构造的容器开始，不借用输入容器本身。
  ContainerT out;

  // 仅在可直接获取大小时预留，避免为计数先消耗一遍输入。
  if constexpr (std::ranges::sized_range<RangeT>) {
    // 以输入元素数作为容量提示，目标类型不支持时跳过。
    maybe_reserve(out, std::ranges::size(range));
  }

  // 复用整段或逐项追加路径完成实际写入。
  append_range(out, std::forward<RangeT>(range));

  // 返回填充后的容器，元素数量可能因关联容器去重而减少。
  return out;
}

} // namespace ceph::util

#endif
