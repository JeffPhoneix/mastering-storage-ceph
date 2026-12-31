// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <optional>
#include <type_traits>
#include <utility>

#ifndef CEPH_COMMON_CONVENIENCE_H
#define CEPH_COMMON_CONVENIENCE_H

namespace ceph {
// std::optional is wonderful! Unfortunately it lacks a function for
// the thing you would most obviously want to do with it: apply a
// function to its contents.

// There are two obvious candidates. The first is a function that
// takes a function and an optional value and returns an optional
// value, either holding the return value of the function or holding
// nothing.
//
// I'd considered making more overloads for mutable lvalue
// references, but those are going a bit beyond likely use cases.
//
// 只对存在的可选值执行变换，并用可选值包装结果。
template<typename T, typename F>
auto maybe_do(const std::optional<T>& t, F&& f) ->
  std::optional<std::invoke_result_t<F, const std::decay_t<T>>>
{
  // 有值时通过常量引用传入原内容，保持函数对象的转发类别。
  if (t)
    return { std::forward<F>(f)(*t) };
  else
    // 缺值时不调用函数，直接传播空状态。
    return std::nullopt;
}

// The other obvious function takes an optional but returns an
// ‘unwrapped’ value, either the result of evaluating the function or
// a provided alternate value.
//
// 将变换结果和缺值时的备用值统一为函数返回类型。
template<typename T, typename F, typename U>
auto maybe_do_or(const std::optional<T>& t, F&& f, U&& u) ->
  std::invoke_result_t<F, const std::decay_t<T>>
{
  // 编译期要求备用值能够转换为所推导的结果类型。
  static_assert(std::is_convertible_v<U, std::invoke_result_t<F, T>>,
		"Alternate value must be convertible to function return type.");
  // 有值时执行变换，直接返回未包装的结果。
  if (t)
    return std::forward<F>(f)(*t);
  else
    // 缺值时转发调用方已经传入的备用值。
    return std::forward<U>(u);
}

namespace _convenience {
// 只读元组和常量回调配合，按下标顺序展开各字段。
template<typename... Ts, typename F,  std::size_t... Is>
inline void for_each_helper(const std::tuple<Ts...>& t, const F& f,
			    std::index_sequence<Is...>) {
  // 逗号折叠顺序调用各项并丢弃结果，空元组也无需特判。
  (f(std::get<Is>(t)), ..., void());
}
// 可写元组允许解码回调逐项填入字段。
template<typename... Ts, typename F,  std::size_t... Is>
inline void for_each_helper(std::tuple<Ts...>& t, const F& f,
			    std::index_sequence<Is...>) {
  // 每次都把对应元素传给同一个回调，便于连续推进解码游标。
  (f(std::get<Is>(t)), ..., void());
}
// 遍历只读元组时允许回调自身积累状态。
template<typename... Ts, typename F,  std::size_t... Is>
inline void for_each_helper(const std::tuple<Ts...>& t, F& f,
			    std::index_sequence<Is...>) {
  // 保留回调引用，使前一项产生的状态能被下一项读取。
  (f(std::get<Is>(t)), ..., void());
}
// 同时允许修改元组字段和回调内部状态。
template<typename... Ts, typename F,  std::size_t... Is>
inline void for_each_helper(std::tuple<Ts...>& t, F& f,
			    std::index_sequence<Is...>) {
  // 按元组声明次序处理异构字段，所有调用共用一个函数对象。
  (f(std::get<Is>(t)), ..., void());
}
}

// 编码只读元组时根据字段数生成从零开始的下标序列。
template<typename... Ts, typename F>
inline void for_each(const std::tuple<Ts...>& t, const F& f) {
  _convenience::for_each_helper(t, f, std::index_sequence_for<Ts...>{});
}
// 解码可写元组时按相同次序定位每个目标字段。
template<typename... Ts, typename F>
inline void for_each(std::tuple<Ts...>& t, const F& f) {
  _convenience::for_each_helper(t, f, std::index_sequence_for<Ts...>{});
}
// 为读取字段且需要更新自身状态的回调保留可写引用。
template<typename... Ts, typename F>
inline void for_each(const std::tuple<Ts...>& t, F& f) {
  _convenience::for_each_helper(t, f, std::index_sequence_for<Ts...>{});
}
// 把可写元组和有状态回调一起交给下标展开函数。
template<typename... Ts, typename F>
inline void for_each(std::tuple<Ts...>& t, F& f) {
  _convenience::for_each_helper(t, f, std::index_sequence_for<Ts...>{});
}
}

#endif // CEPH_COMMON_CONVENIENCE_H
