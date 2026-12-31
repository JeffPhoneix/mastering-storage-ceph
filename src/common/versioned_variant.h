// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <concepts>
#include <limits>
#include <list>
#include <variant>

#include <boost/mp11/algorithm.hpp> // for mp_with_index
#include "include/encoding.h"

/// \file
/// \brief Contains binary encoding strategies for std::variant.

namespace ceph {

// null encoding for std::monostate
// 空分支没有负载，外层版本头已经记录了分支身份。
inline void encode(const std::monostate&, bufferlist& bl) {}
// 解码空分支不消耗字节，下一字段仍从当前游标开始。
inline void decode(std::monostate&, bufferlist::const_iterator& p) {}

// largest value that can be represented by `__u8 struct_v`
// 结构版本字段只有一个字节，分支编号必须能由它表示。
inline constexpr size_t max_version = std::numeric_limits<__u8>::max();

/// \namespace versioned_variant
/// \brief A backward-compatible binary encoding for std::variant.
///
/// The variant index is encoded in struct_v so the correct decoder can be
/// selected. This means that existing variant types cannot be changed or
/// removed without breaking the decode of earlier ceph versions. New types
/// can only be added to the end of the variant.
///
/// In addition to struct_v, the variant index is also encoded in compatv. As
/// the variant is extended, this means that existing decoders can continue to
/// decode the types they recognize, but reject the encodings of new types they
/// don't.
///
/// The variant types themselves are free to change their encodings, provided
/// they manage their own versioning. The types must be default-constructible
/// so they can be constructed before decode.
///
/// The contained encode/decode functions won't be found by argument-dependent
/// lookup, so you must either qualify the calls with `versioned_variant::` or
/// add `using namespace versioned_variant` to the calling scope.
// 直接把下标用作线上的版本号，已发布的分支顺序必须保持不变。
namespace versioned_variant {

// Requirements for the list of types for versioned std::variant encoding.
// 解码先原位构造目标分支，因此每个候选类型都要能默认构造。
template <typename ...Ts>
concept valid_types = requires {
    // 下面两项只检查比较表达式是否合法，不要求类型数量实际落在范围内。
    sizeof...(Ts) > 0; // variant cannot be empty
    sizeof...(Ts) <= max_version; // index must fit in u8
    // 嵌套要求才会逐个检查默认构造条件是否为真。
    requires (std::default_initializable<Ts> && ...); // default-constructible
  };

/// \brief A versioned_variant encoder.
///
/// Example:
/// \code
/// struct example {
///   std::variant<int, bool> value;
///
///   void encode(bufferlist& bl) const {
///     ENCODE_START(0, 0, bl);
///     ceph::versioned_variant::encode(value, bl);
///     ...
/// \endcode
// 为当前分支追加独立的版本头和负载，接口中的 features 未传给内部编码器。
template <typename ...Ts> requires valid_types<Ts...>
void encode(const std::variant<Ts...>& v, bufferlist& bl, uint64_t features=0)
{
  // encode the variant index in struct_v and compatv
  // 从零开始编号，例如 RGW 桶信息的用户和账户所有者分别使用 0 和 1。
  const uint8_t ver = static_cast<uint8_t>(v.index());
  // 用同一下标声明版本和最低兼容版本，预留头部让旧读端能拒绝未知分支。
  ENCODE_START(ver, ver, bl);
  // use the variant type's encoder
  // 同步借用目标缓冲链，直接追加当前对象的编码，无需复制整个变体。
  std::visit([&bl] (const auto& value) mutable {
      encode(value, bl);
    }, v);
  // 负载写完后按新增字节数回填结构长度和版本字段。
  ENCODE_FINISH(bl);
}

/// \brief A versioned_variant decoder.
///
/// Example:
/// \code
/// struct example {
///   std::variant<int, bool> value;
///
///   void decode(bufferlist::const_iterator& bl) const {
///     DECODE_START(0, bl);
///     ceph::versioned_variant::decode(value, bl);
///     ...
/// \endcode
// 根据外层版本恢复分支，成功后游标位于此结构之后。
template <typename ...Ts> requires valid_types<Ts...>
void decode(std::variant<Ts...>& v, bufferlist::const_iterator& p)
{
  // 读端能识别的最大下标是候选类型数减一。
  constexpr uint8_t max_version = sizeof...(Ts) - 1;
  // 读取头部并检查最低兼容版本和剩余长度，失败时尚未替换原值。
  DECODE_START(max_version, p);
  // use struct_v as an index into the variant after converting it into a
  // compile-time index I
  // 分派依赖写端将版本与兼容版本设为同一下标，头部兼容检查只比较后者。
  const uint8_t index = struct_v;
  // 把运行时下标转换为编译期常量，才能调用按下标选择的 emplace。
  boost::mp11::mp_with_index<sizeof...(Ts)>(index, [&v, &p] (auto I) {
      // default-construct the type at index I and call its decoder
      // 先销毁原分支再原位解码，若读取负载抛异常，原值和游标都不会自动恢复。
      decode(v.template emplace<I>(), p);
    });
  // 读过声明末尾会抛异常，未读完则跳到下一字段。
  DECODE_FINISH(p);
}

} // namespace versioned_variant


/// \namespace converted_variant
/// \brief A std::variant<T, ...> encoding that is backward-compatible with T.
///
/// The encoding works the same as versioned_variant, except that a block of
/// version numbers are reserved for the first type T to allow its encoding
/// to continue evolving. T must itself use versioned encoding (ie
/// ENCODE_START/FINISH).
///
/// This encoding strategy allows a serialized type T to be transparently
/// converted into a variant that can represent other types too.
// 原字段升级为变体时沿用首个类型的旧编码，其他类型另分配版本号。
namespace converted_variant {

// For converted variants, reserve the first 128 versions for the original
// type. Variant types after the first use the version numbers above this.
// 读端把版本 128 也归入旧类型，新分支从 129 开始。
inline constexpr uint8_t converted_max_version = 128;

// Requirements for the list of types for converted std::variant encoding.
// 除默认构造外，首个类型还须自行读写版本头，这一点由调用方保证。
template <typename ...Ts>
concept valid_types = requires {
    // 两条比较在此只要求表达式合法，类型数量仍须由定义方控制以免版本号截断。
    sizeof...(Ts) > 0; // variant cannot be empty
    sizeof...(Ts) <= (max_version - converted_max_version); // index must fit in u8
    // 所有分支都通过原位默认构造接收解码结果。
    requires (std::default_initializable<Ts> && ...); // default-constructible
  };

/// \brief A converted_variant encoder.
///
/// Example:
/// \code
/// struct example {
///   std::variant<int, bool> value; // replaced `int value`
///
///   void encode(bufferlist& bl) const {
///     ENCODE_START(1, 0, bl);
///     ceph::converted_variant::encode(value, bl);
///     ...
/// \endcode
// 根据当前分支决定是否额外封装结构头，两条路径都未转发 features。
template <typename ...Ts> requires valid_types<Ts...>
void encode(const std::variant<Ts...>& v, bufferlist& bl, uint64_t features=0)
{
  // 下标零对应变更前的字段类型，例如桶入口原有的 rgw_user。
  const uint8_t index = static_cast<uint8_t>(v.index());
  if (index == 0) {
    // encode the first type with its own versioning scheme
    // 让原类型直接写出自己的头和负载，旧读端仍可按原布局读取。
    encode(std::get<0>(v), bl);
    // 首个类型已完成整个字段的编码，无需再回填外层头。
    return;
  }

  // encode the variant index in struct_v and compatv
  // 给非零下标加上保留区偏移，例如账户所有者下标 1 编成版本 129。
  const uint8_t ver = converted_max_version + index;
  // 兼容版本也使用偏移后的编号，防止旧类型解码器误读新负载。
  ENCODE_START(ver, ver, bl);
  // use the variant type's encoder
  // 访问实际持有的分支，将其负载接在预留头部之后。
  std::visit([&bl] (const auto& value) mutable {
      encode(value, bl);
    }, v);
  // 回填本字段的版本与负载字节数，后续字段可继续追加到同一缓冲链。
  ENCODE_FINISH(bl);
}

/// \brief A converted_variant decoder.
///
/// Example:
/// \code
/// struct example {
///   std::variant<int, bool> value; // replaced `int value`
///
///   void decode(bufferlist::const_iterator& bl) {
///     DECODE_START(1, bl);
///     ceph::converted_variant::decode(value, bl);
///     ...
/// \endcode
// 先读头部辨别旧布局和新分支，再交给对应的解码器。
template <typename ...Ts> requires valid_types<Ts...>
void decode(std::variant<Ts...>& v, bufferlist::const_iterator& p)
{
  // save the iterator position so the first type can restart decode
  // 只保存迭代器位置，回退时仍读取同一条缓冲链。
  const bufferlist::const_iterator prev = p;

  // 最高可识别版本包含保留区偏移，最后一个下标为类型数减一。
  constexpr uint8_t max_version = converted_max_version + sizeof...(Ts) - 1;
  // 先消费结构头并校验兼容性与长度，旧布局稍后要重新读取这个头。
  DECODE_START(max_version, p);
  // 版本恰为 128 时也按首个类型解析，由它判断自身能否兼容。
  if (struct_v <= converted_max_version) {
    // 退回字段起点，否则原类型会把负载开头误当成版本头。
    p = prev; // rewind and use type 0's DECODE_START/FINISH
    // 替换成首个分支，由它独立消费原始结构头和负载。
    decode(v.template emplace<0>(), p);
    // 原解码器已完成收尾，直接返回，避免再次按外层结构推进。
    return;
  }

  // use struct_v as an index into the variant after converting it into a
  // compile-time index I
  // 新布局减去保留区偏移得到非零下标，依赖编码端写入匹配的兼容版本。
  const uint8_t index = struct_v.v - converted_max_version;
  // 将还原的下标分派给相应的编译期分支。
  boost::mp11::mp_with_index<sizeof...(Ts)>(index, [&v, &p] (auto I) {
      // default-construct the type at index I and call its decoder
      // 先替换旧值再从头部之后读负载，异常不会触发上面的旧布局回退。
      decode(v.template emplace<I>(), p);
    });
  // 检查新分支是否越界，并跳过声明长度内尚未消费的尾部。
  DECODE_FINISH(p);
}

} // namespace converted_variant


/// \brief Generate a list with a default-constructed variant of each type.
///
/// This can be used in generate_test_instances() for types that contain
/// variants to ensure that an encoding of each type is present in the
/// ceph-object-corpus. This allows the ceph-dencoder tests to catch any
/// breaking changes to the variant types that are present in encodings.
template <typename ...Ts>
void generate_test_instances(std::list<std::variant<Ts...>>& instances)
{
  // use an immediately-invoked lambda to get a parameter pack of variant indices
  [&instances] <std::size_t ...I> (std::index_sequence<I...>) {
    // use a fold expression to call emplace_back() for each index in the pack
    // use in_place_index to default-construct a variant of the type at index I
    (instances.emplace_back(std::in_place_index<I>), ...);
  } (std::make_index_sequence<sizeof...(Ts)>{});
}

} // namespace ceph
