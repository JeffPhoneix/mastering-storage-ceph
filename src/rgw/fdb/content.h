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

#ifndef CEPH_FDB_CONTENT_H
#define CEPH_FDB_CONTENT_H

#include "base.h"

#include <string>
#include <string_view>

#include <algorithm>

#include <cstddef>
#include <utility>
#include <compare>

namespace ceph::libfdb::layer::content {

namespace detail {

// Includes the Tuple byte-string type code, segment terminator, and embedded-NUL
// escape bytes.
// 计算单段编码后的字节数，须与下方两条写入路径一致。
constexpr std::size_t encoded_string_segment_size(const std::string_view segment)
{
 // 每个内嵌零字节都需要一个额外转义字节。
 const auto embedded_nuls =
  static_cast<std::size_t>(std::ranges::count(segment, '\0'));

 // 即使空段也要保留类型码和结束符两个字节。
 return 2 + std::size(segment) + embedded_nuls;
}

// 追加一个完整字节串段，使不同分段方式产生不同编码。
constexpr void append_encoded_string_segment(std::string& out, const std::string_view segment)
{
 // FoundationDB's Tuple-layer byte-string type code makes the NUL-FF escape
 // distinguishable from a segment terminator followed by an FF byte:
 // 每段以 01 开头，上一段的结束符后不会直接出现 FF。
 out.push_back('\x01');

 // User-readable key segments take the common bulk-append path.
 // 无内嵌零时整段复制并封尾即可，跳过逐字节转义。
 if (!segment.contains('\0')) {
  out.append(segment);
  out.push_back('\0');
  return;
 }

 // 有内嵌零时按输入顺序逐字节写入。
 for (const char c : segment) {
  out.push_back(c);

  // 仅将数据中的零扩为 00 FF，使其区别于单独的段尾零。
  if ('\0' == c) {
   out.push_back('\xFF');
  }
 }

 // 数据转义完毕后再写未转义的结束符。
 out.push_back('\0');
}

// JFW: we should see how often this gets called in practice-- it may not "earn its keep", but we'll
// find out.
// 单独检查键空间的根，子段允许为空。
constexpr void require_valid_keyspace_root(const std::string_view segment)
{
 // 空根在组装前即被判为参数错误。
 if (segment.empty()) {
  throw ::ceph::libfdb::libfdb_exception(std::errc::invalid_argument,
    "content key assembly requires a non-empty keyspace root");
 }
}

// 字符数组按带终止符的字面量解释，数组长度包含末尾的零。
template <std::size_t N>
constexpr std::string_view segment_view(const char (&segment)[N])
{
 // Char array overloads model NUL-terminated string literals; raw byte arrays
 // should use std::string_view so that the intended size is explicit.
 // 末尾缺零时直接缩短长度会丢失有效字节，因此拒绝该数组。
 if ('\0' != segment[N - 1]) {
  throw ::ceph::libfdb::libfdb_exception(std::errc::invalid_argument, "segment must be NUL-terminated");
 }

 // 只去掉最后一个零，内部的零仍参与编码。
 return std::string_view(segment, N - 1);
}

// 普通视图按自身长度取段，保留范围内所有字节。
constexpr std::string_view segment_view(const concepts::stringview_convertible auto& segment)
{
 return std::string_view(segment);
}

// 提取参数包首段供非空校验，其余段留给编码阶段。
constexpr std::string_view first_segment_view(const auto& first, const auto&...)
{
 return segment_view(first);
}

// 为已有前缀和全部新增段一次预留容量。
constexpr void reserve_encoded_string_segments(std::string& out, const auto& ...segments)
{
 // 逐段累加转义后长度，空参数包的增量为零。
 out.reserve(out.size() +
             (encoded_string_segment_size(segment_view(segments)) +
              ... + std::size_t{0}));
}

// 逗号折叠按参数顺序写入各层键段。
constexpr void append_encoded_string_segments(std::string& out, const auto& ...segments)
{
 (append_encoded_string_segment(out, segment_view(segments)), ...);
}

} // namespace detail

// 至少提供根段，且每一段都能转换为字符串视图。
template <typename ...Segments>
concept key_segments = 0 < sizeof...(Segments) && (concepts::stringview_convertible<Segments> && ...);

// 预声明组装函数返回的自持有键类型。
class compiled_key;

// 统一由受段类型约束的组装模板创建初始键。
template <typename ...Segments>
requires key_segments<Segments...>
constexpr compiled_key assemble(const Segments& ...segments);

// 保存可直接传给 FDB 的分段编码，追加子段时无需重编码前缀。
class compiled_key final
{
 // 输入段销毁后，键仍持有整串二进制数据。
 std::string encoded_bytes;

 public:
 // 禁止绕过根校验构造空键。
 compiled_key() = delete;

 private:
 // 私有构造只接管已完成编码的缓冲区。
 explicit constexpr compiled_key(std::string bytes)
  : encoded_bytes(std::move(bytes))
 {}

 public:
 // 返回含转义和分隔开销的实际键字节数。
 constexpr std::size_t size() const noexcept
 {
  return encoded_bytes.size();
 }

 // 按传给 FDB 的编码字节排序。
 constexpr auto operator<=>(const compiled_key& rhs) const noexcept
 {
  return encoded_bytes <=> rhs.encoded_bytes;
 }

 // 比较整串编码，段边界也参与相等判断。
 constexpr bool operator==(const compiled_key& rhs) const noexcept = default;

 // 左键按值传递，左值保留原前缀，右值可交出原缓冲区。
 template <typename Segment>
 requires concepts::stringview_convertible<Segment>
 friend constexpr compiled_key operator/(compiled_key lhs, const Segment& segment)
 {
  // 追加时沿用数组和视图各自的长度规则。
  const auto segment_bytes = detail::segment_view(segment);

  // 在现有编码长度上增加新段所需空间。
  detail::reserve_encoded_string_segments(lhs.encoded_bytes, segment_bytes);
  // 即使追加空段也写入完整的类型码和结束符。
  detail::append_encoded_string_segment(lhs.encoded_bytes, segment_bytes);

  return lhs;
 }

 // 供键接口通过参数相关查找借用编码，视图依赖键的存储寿命。
 friend constexpr std::string_view libfdb_key_view(const compiled_key& key) noexcept
 {
  return key.encoded_bytes;
 }

 private:
 // 授权组装模板在校验后封装编码字节。
 template <typename ...Segments>
 requires key_segments<Segments...>
 friend constexpr compiled_key assemble(const Segments& ...segments);
};

// 从根和可选子段一次构造完整键。
template <typename ...Segments>
requires key_segments<Segments...>
constexpr compiled_key assemble(const Segments& ...segments)
{
 // Only the root is constrained; later segments are user/domain data.
 // 只验证首段非空，后续用户数据不受此限制。
 detail::require_valid_keyspace_root(detail::first_segment_view(segments...));

 std::string out;
 // 先计算容量，再按同一组段顺序编码。
 detail::reserve_encoded_string_segments(out, segments...);
 detail::append_encoded_string_segments(out, segments...);

 // 把缓冲区移交给结果，解除对输入段的依赖。
 return compiled_key(std::move(out));
}

// 用显式长度的视图建立可继续追加的根键。
constexpr compiled_key keyspace(const std::string_view segment)
{
 return assemble(segment);
}

// 字面量入口在编译期排除仅含终止符的数组。
template <std::size_t N>
constexpr compiled_key keyspace(const char (&segment)[N])
{
 static_assert(1 < N, "content keyspace literal must not be empty");

 // 组装时仍检查末尾零并保留内部零。
 return assemble(segment);
}

// 多段快捷入口沿用统一的根校验和转义规则。
template <typename ...Segments>
requires key_segments<Segments...>
constexpr compiled_key key(const Segments& ...segments)
{
 return assemble(segments...);
}

// 以完整编码为左闭端、前缀后继为右开端，涵盖键本身及其扩展键。
inline select prefix(const compiled_key& key_prefix)
{
 return select(key_prefix);
}

} // namespace ceph::libfdb::layer::content

#endif
