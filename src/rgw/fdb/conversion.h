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

#ifndef CEPH_FDB_CONVERSION_H
#define CEPH_FDB_CONVERSION_H

#include "base.h"

#include "zpp_bits.h"

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <concepts>
#include <cstdint>
#include <cstring>
#include <functional>
#include <system_error>
#include <type_traits>

/* This is the conversion boundary between C++ values and FoundationDB byte
 * buffers. Serialization is delegated to zpp_bits; this layer adapts callback
 * outputs, translates errors, and leaves a clean extension point for future
 * caller-owned memory or a different serializer. */

namespace ceph::libfdb::to {

// 将单个值编码到调用方的缓冲区，返回借用该存储的视图。
inline auto convert(const auto& from,
                    std::vector<std::uint8_t>& out_data)
 -> std::span<const std::uint8_t>
{
 // 清除上一项并保留容量，避免把相邻的值串接起来。
 out_data.clear();

 // 归档器直接写入目标数组。
 zpp::bits::out out(out_data);
 // 编码失败按通用错误抛出，残留字节不能作为完整值使用。
 if (const auto status = out(from); zpp::bits::failure(status)) {
  throw libfdb_exception(std::make_error_code(static_cast<std::errc>(status)),
                         "unable to encode value");
 }

 // 复用或释放数组前应消费完返回的视图。
 return out_data;
}

// 需要独立保存编码时由此重载分配并交出数组。
inline auto convert(const auto& from) -> std::vector<std::uint8_t>
{
 std::vector<std::uint8_t> out_data;
 // 复用同一编码路径和错误映射。
 convert(from, out_data);

 return out_data;
}

} // namespace ceph::libfdb::to

/* Map from FDB inputs from FDB TYPE to CONCRETE (i.e. copyable) userland types. Do NOT add
non-FDB input sources here (or any non-matching user output sources). Do NOT add
non-owning targets, lest Antevorda be angered!: */
namespace ceph::libfdb::from {

namespace detail {

// 输出函数必须能接收字符指针和字节数，且无返回值。
template <typename OutputFunction>
concept output_function =
 requires(OutputFunction& write_output_fn, const char *data, std::size_t size) {
  { std::invoke(write_output_fn, data, size) } -> std::same_as<void>;
};

} // namespace detail

// 版本戳直接接收原始十字节，由目标检查长度与登记状态。
inline void convert(const std::span<const std::uint8_t>& from, versionstamp& to)
{
 to.store_result(from);
}

// 排除能接收指针和长度的对象，避免把回调本身当作解码目标。
template <typename ToT>
requires (!std::invocable<ToT&, const char *, std::size_t>)
inline void convert(const std::span<const std::uint8_t>& from, ToT& to)
{
 // 只在给定字节范围内读取归档。
 zpp::bits::in zpp_in(from);
 // 直接解码到目标，失败抛出异常且这里不回滚已写字段。
 if (const auto status = zpp_in(to); zpp::bits::failure(status)) {
  throw libfdb_exception(std::make_error_code(static_cast<std::errc>(status)),
                         "unable to decode value");
 }
}

// 回调重载原样交付输入字节，由接收方解释内容。
template <typename OutputFunction>
requires detail::output_function<OutputFunction>
inline void convert(const std::span<const std::uint8_t>& in,
                    OutputFunction& write_output_fn)
{
 // 仅变换指针类型，保留输入长度及可能存在的归档前缀。
 const auto input = ::ceph::libfdb::detail::as_string_view(in);

 // 在输入有效期间同步调用一次，需留存数据时由回调复制。
 std::invoke(write_output_fn, input.data(), input.size());
}

} // namespace ceph::libfdb::from

namespace ceph::libfdb::detail {

// 扫描字符串值时直接校验长度前缀并复制正文。
inline std::string decode_zpp_string_value(const std::span<const std::uint8_t> from)
{
 // 以归档库默认长度类型的宽度确定正文起点。
 constexpr auto size_prefix = sizeof(zpp::bits::default_size_type);

 // 先拒绝连长度字段都不完整的输入，避免越界读取。
 if (from.size() < size_prefix) {
  throw libfdb_exception(std::make_error_code(std::errc::illegal_byte_sequence),
                         "unable to decode string value");
 }

 zpp::bits::default_size_type size = 0;
 // 按字节复制长度字段，无需输入地址按整数对齐。
 std::memcpy(&size, from.data(), size_prefix);

 // 声明长度必须恰好覆盖剩余字节，截断或多余尾部都会报错。
 if (from.size() - size_prefix != size) {
  throw libfdb_exception(std::make_error_code(std::errc::illegal_byte_sequence),
                         "unable to decode string value");
 }

 // 跳过长度字段后才是字符串正文。
 const auto data = reinterpret_cast<const char *>(from.data() + size_prefix);

 // 按明确长度复制，保留正文中的零字节。
 return std::string(data, static_cast<std::string::size_type>(size));
}

// 将扫描窗口中的一行转换为独立持有的键值对。
template <typename ValueT>
inline std::pair<std::string, ValueT> to_decoded_kv_pair(const FDBKeyValue& kv)
{
 std::pair<std::string, ValueT> r;

 // 按原始字节复制键，保留可能存在的分段编码。
 r.first = key_view(kv);
 // 值按指定类型解码，失败时不返回半成品。
 ::ceph::libfdb::from::convert(value_view(kv), r.second);

 return r;
}

// 字符串特化仍原样复制键，只对值使用带长度检查的快速路径。
template <>
inline std::pair<std::string, std::string> to_decoded_kv_pair<std::string>(const FDBKeyValue& kv)
{
 return {
  std::string(key_view(kv)),
  decode_zpp_string_value(value_view(kv))
 };
}

} // namespace ceph::libfdb::detail

#endif
