// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_JSON_H
#define CEPH_JSON_H

#include <strings.h>

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <deque>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <iostream>
#include <filesystem>

#include <ranges>
#include <concepts>

#include <type_traits>
#include <typeindex>
#include <stdexcept>

#include <include/types.h>
#include <include/utime.h>

#include "glaze/glaze.hpp"

#include <boost/optional.hpp>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include <boost/algorithm/string/predicate.hpp>

#include <include/types.h>
#include <include/ceph_fs.h>

#include "common/strtol.h"
#include "common/ceph_time.h"

#include <fmt/format.h>

#include "JSONFormatter.h"

#include "include/encoding.h"

class utime_t;

class JSONObj;
class JSONFormattable;

class JSONParser;

// 直接解析接口和兼容解码器共用此异常，调用方可统一捕获。
struct JSONDecoderErr : std::runtime_error {
  using runtime_error::runtime_error;
};

namespace ceph_json {

// 每次解析都可选择是否检查首个值之后的内容。
struct parse_options {
  // Reject non-whitespace after the first complete JSON value:
  // 默认拒绝尾随杂项，关闭时仍需成功读出第一个值。
  bool validate_trailing_whitespace = true;
};

namespace detail {

// 用专门的异常把嵌套对象的重键冲突传回文档入口。
struct duplicate_object_key {};

// Glaze normally treats a repeated object member as another assignment.
// ceph_json rejects ambiguous objects, so flag repeats during parsing:
// 直接接口借助映射大小判断本次取槽是否撞上已有键。
template <typename T>
struct duplicate_rejecting_map : glz::ordered_small_map<T> {
  using base = glz::ordered_small_map<T>;

  // Glaze 写入成员前先经此下标操作取得目标槽。
  template <typename KeyT>
  T& operator[](KeyT&& key)
  {
    // 插入前记下数量，避免为了判重再做一次键查找。
    const auto previous_size = base::size();
    auto& value = base::operator[](std::forward<KeyT>(key));

    // 数量没变说明取到了旧成员，在覆盖前中断解析。
    if (previous_size == base::size()) {
      throw duplicate_object_key {};
    }

    return value;
  }
};

// JSONParser callers validate repeated members themselves. Retain every member
// in input order instead of overwriting it through Glaze's map interface:
// 兼容树以键值对序列保存原始成员，允许同一名字出现多次。
template <typename T>
struct duplicate_preserving_map final : std::vector<std::pair<std::string, T>>
{
  // 顺序存储负责持有键和值，下面的别名供映射接口识别。
  using base = std::vector<std::pair<std::string, T>>;
  using key_type = std::string;
  using mapped_type = T;

public:
  // 沿输入次序找第一个同名成员，允许修改命中项。
  auto find(std::string_view key)
  {
    return std::ranges::find(*this, key, &std::pair<std::string, T>::first);
  }

  // 常量访问也只返回第一个匹配位置。
  auto find(std::string_view key) const
  {
    return std::ranges::find(*this, key, &std::pair<std::string, T>::first);
  }

  // 即便键已存在也在末尾建立独立成员。
  auto emplace(std::string key, T value)
  {
    base::emplace_back(std::move(key), std::move(value));
    // 返回新位置并报告插入成功，避免上层改写先前的值。
    return std::pair {std::prev(base::end()), true};
  }

  // 接收完整键值对时仍沿用追加语义。
  auto insert(typename base::value_type member)
  {
    return emplace(std::move(member.first), std::move(member.second));
  }

  // 下标访问专供读入新成员，每次都会增加一个默认值。
  T& operator[](std::string_view key)
  {
    return emplace(std::string {key}, T {}).first->second;
  }
};

// 兼容树保留重复键，整数优先按无符号六十四位表示。
using tree_value = glz::generic_json<glz::num_mode::u64, duplicate_preserving_map>;

} // namespace detail

// Avoid referring to the library type in our user-facing code:
// 直接接口使用拒绝重键的对象类型，适用于按唯一键取值的调用方。
using value = glz::generic_json<glz::num_mode::u64, detail::duplicate_rejecting_map>;

namespace detail {

// Glaze's generic variant tries every alternative when it has multiple numeric
// types. In bounded mode that includes copying input for integer readers even
// on strings and containers. Select the reader by token, retaining Glaze's
// uint64_t, int64_t, double order for numbers.
// 两种树共用按首字节分派的读取逻辑，各自保留对象插入规则。
template <typename Value>
struct generic_json_reader {
  // 取出当前树类型允许的所有值分支。
  using variant = typename Value::val_t;

  // Read a complete decimal integer in place. Glaze handles other numeric
  // forms, including decimals, exponents, and values outside the integer range.
  // 只在确认读完一个整数时推进游标，失败可从原位置重试其他数字格式。
  template <typename Integer>
  static bool read_integer(Value& value, const char*& it, const char* end)
  {
    // 有符号快路径只在首字节为负号时进入，需额外预留符号位。
    constexpr auto sign_size = std::is_signed_v<Integer> ? 1 : 0;
    constexpr auto max_length = std::numeric_limits<Integer>::digits10 + 1 + sign_size;
    // 扫描上界取剩余字节与该整数最大文本宽度的较小者。
    const auto limit = it + std::min<std::ptrdiff_t>(end - it, max_length);
    Integer number;
    // 转换失败或溢出时保留原游标交给通用读取器。
    const auto [next, error] = std::from_chars(it, limit, number);
    if (error != std::errc {}) {
      return false;
    }

    // 跳过可能的负号后检查数字部分的前导零。
    const auto digits = it + sign_size;
    if (*digits == '0' && next - digits > 1) {
      return false;
    }
    // 未到视图末尾时还要确认整数之后确实是分隔符。
    if (next != end) {
      switch (*next) {
      // 空白和容器分隔符留给外层解析。
      case ' ': case '\t': case '\n': case '\r':
      case ',': case ']': case '}':
        break;
      default:
        // 小数点或指数等后缀不能被截成整数前缀。
        return false;
      }
    }
    // 确认完整匹配后才同时更新值类型和输入位置。
    value.data.template emplace<Integer>(number);
    it = next;
    return true;
  }

  // 根据输入是否有终止符选择读取方式。
  template <auto Options>
  static void op(Value& value, glz::is_context auto& ctx, auto& it, auto end)
  {
    // 有终止符时直接使用库的变体读取器。
    if constexpr (Options.null_terminated) {
      glz::from<glz::JSON, variant>::template op<Options>(value.data, ctx, it, end);
    } else {
      // 有界视图只在上层尚未跳过空白时扫描空白。
      if constexpr (!glz::check_ws_handled(Options)) {
        if (glz::skip_ws<Options>(ctx, it, end)) {
          // 期待字段值时只读到空白就结束属于输入截断。
          if (ctx.error == glz::error_code::end_reached) {
            ctx.error = glz::error_code::unexpected_end;
          }
          return;
        }
      }
      // 取首字节前再次确认视图仍有内容。
      if (it == end) [[unlikely]] {
        ctx.error = glz::error_code::unexpected_end;
        return;
      }

      // 标记空白已处理，避免各类型读取器重复扫描。
      constexpr auto opts = glz::ws_handled<Options>();
      auto read_as = [&]<typename T> {
        // 当前分支类型不符时才构造目标，已有同类型容器可能被复用。
        if (!std::holds_alternative<T>(value.data)) {
          value.data.template emplace<T>();
        }
        // 具体读取器共享上下文，嵌套深度和错误可传回文档入口。
        glz::parse<glz::JSON>::template op<opts>(std::get<T>(value.data), ctx, it, end);
      };

      // 容器、字符串和固定字面量各自有明确的起始字符。
      switch (*it) {
      case '{': read_as.template operator()<typename Value::object_t>(); break;
      case '[': read_as.template operator()<typename Value::array_t>(); break;
      case '"': read_as.template operator()<std::string>(); break;
      case 't':
      case 'f': read_as.template operator()<bool>(); break;
      case 'n': read_as.template operator()<std::nullptr_t>(); break;
      default:
        // 负数尝试有符号整数，非负数保留完整无符号范围。
        if (*it == '-' ? read_integer<int64_t>(value, it, end)
                       : read_integer<uint64_t>(value, it, end)) {
          return;
        }
        // 快路径没有消费输入时继续尝试库支持的数字类型。
        glz::process_variant_alternatives<variant, glz::is_variant_num>::template op<opts>(
          value.data, ctx, it, end);
        break;
      }
    }
  }
};

} // namespace detail
} // namespace ceph_json

// 为直接值接入专用读取器，嵌套对象仍执行判重。
template <>
struct glz::from<glz::JSON, ceph_json::value>
  : ceph_json::detail::generic_json_reader<ceph_json::value> {};

// 兼容节点沿用同一读取器，成员由可重复映射接收。
template <>
struct glz::from<glz::JSON, ceph_json::detail::tree_value>
  : ceph_json::detail::generic_json_reader<ceph_json::detail::tree_value> {};

namespace ceph_json {
namespace detail {

// 把重复键归入语法错误，同时给异常接口保留具体原因。
constexpr glz::error_ctx duplicate_key_error {
  .ec = glz::error_code::syntax_error,
  .custom_error_message = "duplicate object key"
};

// 在给定字节范围内读取文档，返回错误上下文供两套接口转换。
template <typename ValueT>
inline glz::error_ctx read_json(std::string_view input, ValueT& out, parse_options options)
try
{
  // Glaze reuses an existing object value, so start each document afresh:
  // 丢弃旧根避免把上一份文档的键误判为重复，失败时不会恢复原值。
  out = nullptr;

  // A view can end inside another allocation or at an inaccessible page. Its
  // length, rather than a NUL outside that range, must bound every read.
  // 禁止假设视图末尾还有可读的零字节。
  constexpr glz::opts bounded {.null_terminated = false};
  glz::context context;
  // 按调用方策略决定是否验证第一个值之后的剩余输入。
  auto error = options.validate_trailing_whitespace
    ? glz::read<glz::opts_validate {bounded}>(out, input, context)
    : glz::read<bounded>(out, input, context);

  // Glaze 7.6 can report success at a bounded end inside an unclosed container.
  // 读取器虽报成功但仍有未闭合层级时，补报意外结束。
  if (!error && 0 != context.depth) {
    error.ec = glz::error_code::unexpected_end;
  }

  return error;
}
// 只转换重键异常，兼容树保留同名成员时不会走到这里。
catch (const duplicate_object_key&)
{
  return duplicate_key_error;
}

// 借用缓冲链的连续字节，视图使用期间底层存储必须保持有效。
inline std::string_view as_string_view(ceph::buffer::list& buffers)
{
  const auto length = buffers.length();

  // 空链直接返回空视图，避开空数据指针。
  if (0 == length) {
    return {};
  }

  // 多段有效数据可能触发重建，长度仍取原始字节数。
  auto input = std::string_view {buffers.c_str(), length};

  // Some callers include the terminator in the buffer length; this isn't valid
  // JSON, but the implementation has historically been forgiving of a single
  // trailing NUL character:
  // 只从视图末尾剔除一个零字节，内嵌零和其他尾部字节仍参与解析。
  if (input.ends_with('\0')) {
    input.remove_suffix(1);
  }

  return input;
}

} // namespace detail

/* Direct API: avoids constructing the legacy JSONObj compatibility tree. */
// 通过布尔值报告成功，失败时不能依赖输出仍保留旧值。
inline bool parse(std::string_view input, value& out, parse_options options = {})
{
  return !detail::read_json(input, out, options);
}

// 按值返回独立文档，语法失败改为抛出带输入上下文的异常。
inline value parse(std::string_view input, parse_options options = {})
{
  value out;

  // 结合输入视图生成错误位置，便于上层报告解析失败。
  if (auto ec = detail::read_json(input, out, options); ec) {
    throw JSONDecoderErr(glz::format_error(ec, input));
  }

  return out;
}

// 缓冲链先转为有界视图，再走布尔返回的读取入口。
inline bool parse(ceph::buffer::list& buffers, value& out, parse_options options = {})
{
  return parse(detail::as_string_view(buffers), out, options);
}

// 从缓冲链构造直接值，调用方需捕获文档解析异常。
inline value parse(ceph::buffer::list& buffers, parse_options options = {})
{
  return parse(detail::as_string_view(buffers), options);
}

// 借用对象分支，类型不符时返回空指针。
inline const value::object_t *object(const value& json) noexcept
{
  return json.get_if<value::object_t>();
}

// 借用数组分支，空数组本身仍有有效地址。
inline const value::array_t *array(const value& json) noexcept
{
  return json.get_if<value::array_t>();
}

// 仅借用元素范围，数组销毁或重分配后视图失效。
inline std::span<const value> array_view(const value::array_t& values) noexcept
{
  return values;
}

// 宽松访问把非数组也映射为空范围。
inline std::span<const value> array_view(const value& json) noexcept
{
  const value::array_t *values = array(json);

  return values ? array_view(*values) : std::span<const value> {};
}

// 按键借用成员，非对象和缺键均返回空指针。
inline const value *find_value(const value& json, std::string_view name) noexcept
{
  const value::object_t *members = object(json);
  // 先检查容器类型，标量上不能查找对象键。
  if (!members) {
    return nullptr;
  }

  // 查找不会补建缺失成员，显式空值仍有自己的地址。
  const auto i = members->find(name);

  return std::end(*members) == i ? nullptr : &i->second;
}

// 将已有 JSON 值转入调用方类型，转换错误统一抛解码异常。
template <typename ValueT>
void decode_value(const value& json, ValueT& out)
{
  if (auto ec = glz::read_json(out, json); ec) {
    throw JSONDecoderErr(glz::format_error(ec));
  }
}

// 按值解码需要目标支持默认构造，成功后才交出局部结果。
template <std::default_initializable ValueT>
ValueT decode_value(const value& json)
{
  ValueT out;
  decode_value(json, out);

  return out;
}

// 可选字段只把查找失败映射为空，存在但无法转换仍会抛错。
template <std::default_initializable ValueT>
std::optional<ValueT> field(const value& json, std::string_view name)
{
  const value *item = find_value(json, name);
  // 找不到成员时不构造目标值。
  if (!item) {
    return std::nullopt;
  }

  try {
    // 对存在的成员执行类型转换，包括显式 JSON 空值。
    return decode_value<ValueT>(*item);
  } catch (const JSONDecoderErr& e) {
    // 给底层错误加字段名，便于区分嵌套位置。
    throw JSONDecoderErr(fmt::format("{}: {}", name, e.what()));
  }
}

// 必填字段在可选读取的基础上将缺失也视为错误。
template <std::default_initializable ValueT>
ValueT require(const value& json, std::string_view name)
{
  auto out = field<ValueT>(json, name);
  // 判断的是字段是否存在，布尔值为假也能成功返回。
  if (out) {
    return *out;
  }

  throw JSONDecoderErr(fmt::format("missing mandatory field {}", name));
}

// 强制当前值是对象，成功时借用内部映射。
inline const value::object_t& require_object(const value& json)
{
  const value::object_t *out = object(json);
  if (!out) {
    throw JSONDecoderErr("expected object");
  }

  return *out;
}

// 要求命名成员存在且为对象，分别报告缺失与类型错误。
inline const value& require_object(const value& json, std::string_view name)
{
  const value *out = find_value(json, name);
  if (!out) {
    throw JSONDecoderErr(fmt::format("missing mandatory field {}", name));
  }
  // 成员存在后再检查类型，保留完整节点供下一级查找。
  if (!out->is_object()) {
    throw JSONDecoderErr(fmt::format("{}: expected object", name));
  }

  return *out;
}

// 强制当前值为数组，空数组可正常返回空视图。
inline std::span<const value> require_array(const value& json)
{
  const value::array_t *out = array(json);
  if (!out) {
    throw JSONDecoderErr("expected array");
  }

  return array_view(*out);
}

// 读取必填数组成员，返回范围仍依赖原文档。
inline std::span<const value> require_array(const value& json,
                                            std::string_view name)
{
  const value *out = find_value(json, name);
  // 缺键时先报字段缺失，不能用空范围代替。
  if (!out) {
    throw JSONDecoderErr(fmt::format("missing mandatory field {}", name));
  }

  // 找到成员后再验证数组类型，拒绝把标量当作空数组。
  const value::array_t *values = array(*out);
  if (!values) {
    throw JSONDecoderErr(fmt::format("{}: expected array", name));
  }

  return array_view(*values);
}

} // namespace ceph_json

namespace ceph_json::detail {

// 编译期判断目标是否属于需单独编码的一组字符类型。
template <typename T, typename ...Ts>
consteval bool is_any_of()
{
 return (std::is_same_v<T, Ts> || ...);
}

/* Note: std::is_integer<> will also pick up bool, which in our
case we need to count as a non-integer type as the JSON codecs treat
it differently ("https://en.cppreference.com/w/cpp/types/is_integral").

From the extant code, the same rules should be applied to char, etc., 
so I've also done so here:
*/
// 整数编解码排除布尔和列出的字符类型，避免抢占专用重载。
template <typename T>
concept json_integer = requires
{
 requires std::is_integral_v<T>;
 requires !std::is_same_v<T, bool>;
 requires !is_any_of<T, char, char8_t, char16_t, char32_t, wchar_t>();
};

// 兼容旧字段文本中的首尾空白、正号和无符号负数转换。
template <json_integer IntegerT>
std::optional<IntegerT> parse_legacy_integer(std::string_view input)
{
  constexpr std::string_view whitespace = " \t\n\r\f\v";
  const auto first = input.find_first_not_of(whitespace);
  // 空串或全空白不能当作零。
  if (first == std::string_view::npos) {
    return std::nullopt;
  }
  // 只缩短借用范围，数字内部的空白仍交给转换器检查。
  input = input.substr(first, input.find_last_not_of(whitespace) - first + 1);

  // 手动去掉正号，并要求后面立即出现数字。
  if (input.starts_with('+')) {
    input.remove_prefix(1);
    if (input.empty() || input.front() < '0' || input.front() > '9') {
      return std::nullopt;
    }
  }

  // strtoul/strtoull negated at their native width before checking narrower outputs:
  // 无符号目标先按旧转换函数的宽度读数，再检查目标位宽。
  using parsed_type = std::conditional_t<std::is_unsigned_v<IntegerT>,
    std::conditional_t<(sizeof(IntegerT) <= sizeof(unsigned long)),
                       unsigned long, unsigned long long>, IntegerT>;
  // 有符号目标保留负号，无符号目标单独记录取负意图。
  const bool negative = std::is_unsigned_v<IntegerT> && input.starts_with('-');
  if (negative) {
    input.remove_prefix(1);
  }
  // 转换失败时返回空结果，不把合法零与失败混淆。
  auto result = ceph::parse<parsed_type>(input);
  if (!result) {
    return std::nullopt;
  }
  if constexpr (std::is_unsigned_v<IntegerT>) {
    // 在中间类型的无符号宽度上执行模减法。
    if (negative) {
      *result = parsed_type {} - *result;
    }
  }
  // 回绕结果仍需能装入目标类型，避免窄化时再次截断。
  if (!std::in_range<IntegerT>(*result)) {
    return std::nullopt;
  }

  return static_cast<IntegerT>(*result);
}

// 有符号整数选择保留负号的格式化接口。
template <typename T>
concept json_signed_integer = requires 
{
 requires json_integer<T> && std::signed_integral<T>; 
};

// 无符号整数选择能容纳完整正数范围的接口。
template <typename T>
concept json_unsigned_integer = requires
{
 requires json_integer<T> && std::unsigned_integral<T>;
};

/* Distinguish between containers with a value that's an associative kv-pair (a mapped type) and
those which are a "single" value. Note that this is not the same as the AssociativeContainer
named concept, as the rule there is that the container is key-indexed, and it does not necessarily
have to be a pair (e.g. std::set<> is an AssociativeContainer). Similarly, for sequence types
we don't want to capture standard strings and the like, even if we otherwise could consider them
a value sequence:
*/
// 依据键比较器和映射类型等成员识别按键值对编码的容器。
template <typename ContainerT>
concept json_mapped_kv_seq = requires
{
 typename ContainerT::key_type;
 typename ContainerT::key_compare;

 typename ContainerT::value_type;
 typename ContainerT::mapped_type;
};

// 排除映射和可转字符串的类型，其余候选按单值序列处理。
template <typename ContainerT>
concept json_val_seq = requires
{
 typename ContainerT::value_type;

 requires !json_mapped_kv_seq<ContainerT>;
 requires !std::convertible_to<ContainerT, std::string>;
};

} // namespace ceph_json::detail

// 借用父节点的子项区间，遍历期间不能销毁或重排该索引。
class JSONObjIter final {

  // 迭代器指向持有唯一指针的索引项，本身不拥有节点。
  using map_iter_t = boost::container::flat_multimap<std::string, std::unique_ptr<JSONObj>, std::less<>>::iterator;

  // 当前待取的子项，抵达末端后不能解引用。
  map_iter_t cur;
  // 尾后位置可限定在同名成员组末尾，也可指向整个索引末尾。
  map_iter_t last;

private:
  // 由节点查询接口构造半开区间。
  JSONObjIter(const JSONObjIter::map_iter_t& cur_, const JSONObjIter::map_iter_t& end_) 
   : cur(cur_),
     last(end_)
  {}

public:
  // 默认游标可在取得实际范围后再设置。
  JSONObjIter() = default;

public:
  // 同时更新当前位置和终点，避免混用两个查询范围。
  void set(const JSONObjIter::map_iter_t &cur_, const JSONObjIter::map_iter_t &end_) {
	cur = cur_;
	last = end_;
  }

  // 到达尾后位置就停止推进。
  void operator++() { if (cur != last) ++cur; }

  // IMPORTANT: The returned pointer is intended as NON-OWNING (i.e. JSONObjIter 
  // is responsible for it):
  // 返回的裸指针由父节点的 children 持有，销毁迭代器不会释放它。
  JSONObj *operator*() { return cur->second.get(); }

  // 先检查终点再取值，空区间从一开始就结束。
  bool end() const { return (cur == last); }

private:
  friend JSONObj;
};

// 兼容节点同时保存结构化值、字段文本和可按名称检索的子树。
class JSONObj 
{
  // 根没有父节点，子节点只借用父地址以免形成所有权环。
  JSONObj *parent = nullptr;

public:
  // 文本之外单独记录引号，区分字符串与同样拼写的数字等字面量。
  struct data_val {
    // 保存字符串内容或重新编码的 JSON 文本。
    std::string str;
    // 真值表示回写时按字符串转义并加引号。
    bool quoted{false};

    // 复制视图内容并同步类型标记，调用后无需保留原缓冲。
    void set(std::string_view s, bool q) {
      str = s;
      quoted = q;
    }
  };

protected:
  // 对象成员保存字段名，数组元素约定使用空名。
  std::string name; // corresponds to obj_type in XMLObj

  // 持有本节点的结构化值，类型判断和数组遍历直接读取它。
  ceph_json::detail::tree_value data;

  // 旧解码器从这里读取文本与实际使用的引号标志。
  data_val val;

  // 此标志独立于 val.quoted，当前取值接口读取后者。
  bool data_quoted{false};

  // 按名称排序并允许同名项，每个子节点只有一个拥有者。
  boost::container::flat_multimap<std::string, std::unique_ptr<JSONObj>, std::less<>> children;

  // 从结构化容器递归填充索引，标量没有下级成员。
  void handle_value(const ceph_json::detail::tree_value& v);

public:
  // 默认构造供解析器作为无父节点的根使用。
  JSONObj() = default;

  // 复制子树和键名，并为旧接口缓存一份可读取的文本。
  JSONObj(JSONObj *parent_node, std::string_view name_in, const ceph_json::detail::tree_value& data_in)
   : parent { parent_node },
     name { name_in },
     data(data_in)
  {
	// 先递归建索引，嵌套成员可从本节点直接继续查找。
	handle_value(data);
	
	// 字符串保留实际内容，去掉的外围引号由标志记录。
	if (data_in.is_string())
         val.set(data_in.as<std::string>(), true);
	else {
         std::string json_data;
	 // 非字符串连同容器重新编码，失败时已建的成员自动析构。
	 if(auto ec = glz::write_json(data, json_data); ec) {
          throw JSONDecoderErr(fmt::format("failed to parse JSON input: {}", glz::format_error(ec, name)));
         }
         // 此文本已是完整 JSON 值，回写时无需再包引号。
         val.set(json_data, false);
        }

  }

  // 析构索引会递归释放子节点，外部借用指针同时失效。
  virtual ~JSONObj() = default;

public:
  // 返回节点自身的名称引用，修改它不会同步重排父索引。
  std::string& get_name() noexcept { return name; }
  // 解码时间等类型时需要同时检查文本与引号。
  data_val& get_data_val() noexcept { return val; }

  // 借用缓存文本，生命周期受当前节点限制。
  const std::string& get_data() const noexcept { return val.str; }

  // 复制一个同名子项的文本和引号，缺键时保持输出不变。
  bool get_data(std::string_view key, data_val *dest) {

	  JSONObj *obj = find_obj(key);
	  // 未命中时不能解引用子指针。
	  if (!obj)
	    return false;
	
	  // 命中后调用方持有独立副本。
	  *dest = obj->get_data_val();
	
	  return true;
  }

  // 沿非拥有指针向上回溯，根返回空指针。
  JSONObj *get_parent() const noexcept { return parent; };

  // 属性查询匹配当前节点自己的名字，不遍历子节点。
  bool get_attr(std::string_view attr_name, data_val& attr) {
	if (name != attr_name)
	 return false;

	attr = val;
	return true;
 }

 // 返回同名成员的范围，便于逐项核对重复字段。
 JSONObjIter find(std::string_view name) {
	auto fst = children.find(name); 

	// 命中后以上界截断区间，不让遍历进入下一个键。
	if(end(children) != fst) {
	  return { fst, children.upper_bound(name) };
        }

	// 未命中时起点与终点相同。
	return { fst, std::end(children) };
  }

  // 遍历整个子索引，对象按键序访问。
  JSONObjIter find_first() { 
	return { children.begin(), children.end() };
  }

  // 从命中位置一直遍历到索引末尾，后面可能包含其他名字。
  JSONObjIter find_first(std::string_view name) { 
	return { children.find(name), children.end() };
  }

  // 只取一个匹配节点，缺键时以空指针表示。
  JSONObj *find_obj(std::string_view name) {
	JSONObjIter i = this->find(name);
	return i.end() ? nullptr : *i;
  }

  friend std::ostream& operator<<(std::ostream &out,
                                  const JSONObj &obj); // does not work, FIXME

  // 从值类型识别数组，空数组也能识别。
  bool is_array() const noexcept  { return data.is_array(); }
  // 判断对象无需依赖子项数量。
  bool is_object() const noexcept { return data.is_object(); }

  // 返回各元素独立的 JSON 文本，非数组返回空向量。
  std::vector<std::string> get_array_elements();
};

inline std::ostream& operator<<(std::ostream &out, const JSONObj::data_val& dv) {
  const char *q = (dv.quoted ? "\"" : "");
   out << q << dv.str << q;
   return out;
}

// 解析器自身就是兼容树的根，借出的节点随它一起销毁。
class JSONParser final : public JSONObj
{
  // 此计数初值为零，前缀入口实际以字符串长度检查边界。
  int buf_len = 0;
  // 无参和长度重载读取此缓冲，外部视图入口不把输入复制到这里。
  std::string json_buffer;
  // 固定本实例读取文档时使用的尾随校验策略。
  ceph_json::parse_options options;

public:
  // 未传选项时要求首个完整值之后只剩空白。
  explicit JSONParser(ceph_json::parse_options options = {})
    : options(options) {}

  // 销毁解析器也会释放基类持有的整棵树。
  ~JSONParser() override = default;

  // operate on the internal buffer:
  // 尝试解析内部缓冲的全部内容。
  bool parse();
  // 只读内部缓冲前若干字节，负数和过长前缀都失败。
  bool parse(int len);

  // operate on a string/stringlike range or object:
  // 直接消费给定范围，根为标量时也会填充文本。
  bool parse(std::string_view sv);

  // 按调用方提供的字节数读取，无需末尾零字符。
  bool parse(const char *buffer, int length)
  {
    // 先拒绝空指针和负长度，避免构造无效视图。
    if (!buffer || 0 > length) {
      return false;
    }

    // 保留范围中可能存在的零字节，交给解析器判断。
    return parse(std::string_view {
      buffer, static_cast<std::string_view::size_type>(length)});
  }

  // 借用缓冲链的连续视图，兼容末尾计入长度的单个零字节。
  bool parse(ceph::buffer::list& buffers)
  {
    return parse(ceph_json::detail::as_string_view(buffers));
  }

  // 旧文件入口用布尔值报告读取或解析失败。
  [[deprecated("this may not be reliable")]] bool parse_file(const std::filesystem::path file_name); 

public:
  // 只暴露内部缓冲，不能据此取回传给视图重载的原文。
  const char *get_json() const noexcept{ return json_buffer.c_str(); }
};

// 将文档解析和按字段解码统一到同一异常类型。
class JSONDecoder final {
public:
  // 保留旧异常名称，直接接口抛出的错误也可用它捕获。
  using err = JSONDecoderErr;

  // 解析树随解码器持有，字段节点只供借用。
  JSONParser parser;

  // 构造期间同步读取缓冲，失败时不会交出半初始化解码器。
  JSONDecoder(ceph::buffer::list& buffers, ceph_json::parse_options options = {})
    : parser(options)
  {
    // 将解析入口的假值转换成文档级异常。
    if (!parser.parse(buffers)) {
      throw JSONDecoder::err("failed to parse JSON input");
    }
  }

  // 普通字段缺失默认返回假，必填时抛错。
  template<class T>
  static bool decode_json(std::string_view name, T& val, JSONObj *obj, bool mandatory = false);

  // 容器由回调逐项填入，即使缺字段也会先清空。
  template<class C>
  static bool decode_json(std::string_view name, C& container, void (*cb)(C&, JSONObj *obj), JSONObj *obj, bool mandatory = false);

  // 缺字段使用指定默认值，解码异常时恢复默认值并继续抛错。
  template<class T>
  static void decode_json(std::string_view name, T& val, const T& default_val, JSONObj *obj);

  // Boost 可选值用空状态表示非必填字段缺失。
  template<class T>
  static bool decode_json(std::string_view name, boost::optional<T>& val, JSONObj *obj, bool mandatory = false);

  // 标准可选值只在找到字段后原位构造目标。
  template<class T>
  static bool decode_json(std::string_view name, std::optional<T>& val, JSONObj *obj, bool mandatory = false);
};


// 先完成兼容整数转换再赋值，非法文本不会覆盖旧整数。
template <typename IntegerT>
requires ceph_json::detail::json_integer<IntegerT> 
void decode_json_obj(IntegerT& val, JSONObj *obj)
{
 auto r = ceph_json::detail::parse_legacy_integer<IntegerT>(obj->get_data());

 // 空结果代表转换失败，数值零仍是有效结果。
 if(!r)
  throw JSONDecoder::err(fmt::format("failed to parse number from JSON"));

 val = *r;
}

// 自定义类型自行从当前节点解出内部字段。
template<class T>
void decode_json_obj(T& val, JSONObj *obj)
{
  val.decode_json(obj);
}

// 取缓存文本时舍去引号属性。
inline void decode_json_obj(std::string& val, JSONObj *obj)
{
  val = obj->get_data();
}

// 需要保留标量类型时连同引号标志一起复制。
inline void decode_json_obj(JSONObj::data_val& val, JSONObj *obj)
{
  val = obj->get_data_val();
}

// 布尔字段先忽略大小写识别真假文本，再尝试整数规则。
inline void decode_json_obj(bool& val, JSONObj *obj)
{
 std::string_view sv(obj->get_data());

 // 真值文本直接返回，无需进入数字转换。
 if (boost::iequals(sv, "true"))
  {
	val = true;
	return;
  }

 // 假值文本也视为已成功解码。
 if (boost::iequals(sv, "false"))
  {
	val = false;
	return;
  }

 // For 1, 0, anything else:
 int i;
 // 其余内容必须能解成 int，任一非零整数都转为真。
 decode_json_obj(i, obj); 
 val = static_cast<bool>(i);
}

// 把字段中的 Base64 文本还原成二进制并追加至目标链。
inline void decode_json_obj(bufferlist& val, JSONObj *obj)
{
  bufferlist bl;

  std::string_view sv = obj->get_data();

  // 将节点文本复制到临时输入链供解码器读取。
  bl.append(sv);

  try {
    // 成功后新数据段归目标链所有，原有内容不会被清空。
    val.decode_base64(bl);

  // 将缓冲层错误转换为字段解码器能够补充名称的异常。
  } catch (ceph::buffer::error& err) {
   throw JSONDecoder::err("failed to decode base64");
  }
}

namespace ceph_json::detail {

// 日期字符串和数值秒共用纳秒时长作为中间结果。
std::optional<ceph::timespan> decode_time(JSONObj* obj);

} // namespace ceph_json::detail

// 旧时间结构的整秒字段只有三十二位。
inline void decode_json_obj(utime_t& val, JSONObj *obj)
{
  const auto time = ceph_json::detail::decode_time(obj);
  // 纳秒换算成功后仍需单独检查整秒上限。
  if (!time || std::chrono::duration_cast<std::chrono::seconds>(*time).count() >
                 std::numeric_limits<uint32_t>::max()) {
    throw JSONDecoder::err("failed to decode utime_t");
  }

  // 确认两个范围都合法后才更新目标。
  val = utime_t{*time};
}

// 将纪元时长构造成实时时钟上的时间点。
inline void decode_json_obj(ceph::real_time& val, JSONObj *obj)
{
  const auto time = ceph_json::detail::decode_time(obj);
  // 换算失败时保留旧时间并向字段层报告错误。
  if (!time) {
    throw JSONDecoder::err("failed to decode real_time");
  }

  val = ceph::real_time{*time};
}

// 粗粒度时钟也从同一纪元时长构造。
inline void decode_json_obj(ceph::coarse_real_time& val, JSONObj *obj)
{
  const auto time = ceph_json::detail::decode_time(obj);
  // 解析失败不能用纪元零点代替。
  if (!time) {
    throw JSONDecoder::err("failed to decode coarse_real_time");
  }

  val = ceph::coarse_real_time{*time};
}

// 按目录布局协议依次读取散列算法和三个保留字段。
inline void decode_json_obj(ceph_dir_layout& i, JSONObj *obj)
{
    unsigned tmp;
    // 散列算法必填，后续字段出错不会撤销已写入的值。
    JSONDecoder::decode_json("dir_hash", tmp, obj, true);
    i.dl_dir_hash = tmp;
    // 即便字段保留未用，缺失仍会触发必填检查。
    JSONDecoder::decode_json("unused1", tmp, obj, true);
    i.dl_unused1 = tmp;
    // 复用临时整数前先将上一项写入对应成员。
    JSONDecoder::decode_json("unused2", tmp, obj, true);
    i.dl_unused2 = tmp;
    // 最后一项同样要求存在，全部成功才完成布局读取。
    JSONDecoder::decode_json("unused3", tmp, obj, true);
    i.dl_unused3 = tmp;
}

// 从当前节点的子项重建单值容器。
template <ceph_json::detail::json_val_seq SeqT>
void decode_json_obj(SeqT& seq, JSONObj *obj)
{
 // 先清除旧内容，中途失败会留下已插入的前缀。
 seq.clear();

 // 遍历全部子节点，本层没有强制检查数组类型。
 for (auto iter = obj->find_first(); !iter.end(); ++iter) {
    typename SeqT::value_type val;
    JSONObj *o = *iter;
    // 元素完整解码后才交给容器。
    decode_json_obj(val, o);

    // 支持尾插的序列保留遍历顺序，集合则按自身规则插入。
    if constexpr (requires { seq.emplace_back(val); })
     seq.emplace_back(val);
    else
     seq.emplace(val);
 }
}

// 按每项含 key 和 val 的结构恢复映射。
template <ceph_json::detail::json_mapped_kv_seq KVSeqT>
void decode_json_obj(KVSeqT& kvs, JSONObj *obj)
{
  // 重建前清空原映射，后续异常不会自动回滚。
  kvs.clear();

  // 每个子节点描述一对键和值。
  for (auto iter = obj->find_first(); !iter.end(); ++iter) {
    typename KVSeqT::key_type key;
    typename KVSeqT::mapped_type val;
    JSONObj *o = *iter;
    // 两个字段都沿用非必填规则，缺失时可默认构造的类型会被重置。
    JSONDecoder::decode_json("key", key, o);
    JSONDecoder::decode_json("val", val, o);
  
    // 支持下标赋值时后值覆盖同键旧值，否则由插入规则决定。
    if constexpr(requires { kvs[key] = val; }) 
     kvs[key] = val; // i.e. insert_or_assign()
    else
     kvs.insert({key, val}); 
  }
}

// 自定义容器由同步回调决定如何接收每个子项。
template<class C>
void decode_json_obj(C& container, void (*cb)(C&, JSONObj *obj), JSONObj *obj)
{
  // 先清空目标，回调抛错时已经写入的内容仍在。
  container.clear();

  // 每轮只借出一个节点，回调没有取得节点所有权。
  for (auto iter = obj->find_first(); !iter.end(); ++iter) {
    JSONObj *o = *iter;
    cb(container, o);
  }
}

// 按名称解码一个成员，返回值表示是否找到并成功解码。
template<class T>
bool JSONDecoder::decode_json(std::string_view name, T& val, JSONObj *obj, bool mandatory)
{
  // 只消费一个匹配项，此入口不检查重名。
  JSONObjIter iter = obj->find_first(name);
  if (iter.end()) {
    // 缺必填字段时直接抛错，不执行下面的默认赋值。
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    // 非必填字段缺失时仅对可默认构造的类型重置输出。
    if constexpr (std::is_default_constructible_v<T>) {
      val = T();
    }
    return false;
  }

  try {
    // 依据目标类型选择标量、容器或业务对象的解码入口。
    decode_json_obj(val, *iter);
  } catch (const err& e) {
    // 在原异常前加当前字段名，递归调用可逐层标出错误位置。
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 查找指定容器字段，再对它的各个子项调用回调。
template<class C>
bool JSONDecoder::decode_json(std::string_view name, C& container, void (*cb)(C&, JSONObj *), JSONObj *obj, bool mandatory)
{
  // 查找之前就丢弃旧内容，必填缺失抛错时容器也已为空。
  container.clear();

  JSONObjIter iter = obj->find_first(name);
  if (iter.end()) {
    // 只有非必填缺失才返回假。
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    return false;
  }

  try {
    // 找到字段后同步遍历，空容器也算成功。
    decode_json_obj(container, cb, *iter);
  } catch (const err& e) {
    // 回调抛出的解码错误附上外层字段名再传播。
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 指定默认值时，缺失和内容错误都会恢复默认值。
template<class T>
void JSONDecoder::decode_json(std::string_view name, T& val, const T& default_val, JSONObj *obj)
{
  JSONObjIter iter = obj->find_first(name);
  // 缺失是正常回退，赋默认值后直接结束。
  if (iter.end()) {
    val = default_val;
    return;
  }

  try {
    // 存在的字段仍需通过实际类型转换。
    decode_json_obj(val, *iter);
  } catch (const err& e) {
    // 解码失败先覆盖可能的部分结果，再带字段名抛错。
    val = default_val;
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }
}

// 将字段存在性映射到 Boost 可选值的状态。
template<class T>
bool JSONDecoder::decode_json(std::string_view name, boost::optional<T>& val, JSONObj *obj, bool mandatory)
{
  JSONObjIter iter = obj->find_first(name);
  if (iter.end()) {
    // 必填缺失先抛错，此时尚未改变旧值。
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    // 可选缺失才清空原值并返回假。
    val = boost::none;
    return false;
  }

  try {
    // 用新构造的目标替换旧内容，然后解码到其中。
    val.reset(T());
    decode_json_obj(val.get(), *iter);
  } catch (const err& e) {
    // 清掉未完成的对象，将带字段名的异常交给调用方。
    val.reset();
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 标准可选值区分缺失、成功和字段转换异常。
template<class T>
bool JSONDecoder::decode_json(std::string_view name, std::optional<T>& val, JSONObj *obj, bool mandatory)
{
  JSONObjIter iter = obj->find_first(name);
  if (iter.end()) {
    // 必填缺失时保留原状态并抛异常。
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    // 非必填缺失会销毁旧对象。
    val.reset();
    return false;
  }

  try {
    // 命中后原位构造新对象，再递归解码。
    val.emplace();
    decode_json_obj(*val, *iter);
  } catch (const err& e) {
    // 解码异常时释放部分构造的内容并补充字段名。
    val.reset();
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 让格式化器按值的运行时类型选择自定义输出方式。
class JSONEncodeFilter
{
public:
  // 统一登记不同类型的处理器，调用时用无类型指针借用原值。
  class HandlerBase {
  public:
    // 允许持有方经基类指针销毁派生处理器。
    virtual ~HandlerBase() = default;

    // 返回注册表使用的类型键。
    virtual std::type_index get_type() = 0;
    // 处理器按登记类型解释地址，并负责写出整个命名值。
    virtual void encode_json(const char *name, const void *pval, ceph::Formatter *) const = 0;
  };

  // 由模板参数提供类型键，具体写法留给派生类。
  template <class T>
  class Handler : public HandlerBase {
  public:
    std::type_index get_type() override {
      return std::type_index(typeid(const T&));
    }
  };

private:
  // 注册表只保存裸指针，调用期间处理器须由外部保持存活。
  boost::container::flat_map<std::type_index, HandlerBase *> handlers;

public:
  // 同一类型重新注册会替换指针，不会释放旧处理器。
  void register_type(HandlerBase *h) {
    handlers[h->get_type()] = h;
  }

  // 返回真表示处理器已输出该值，外层应跳过默认编码。
  template <class T>
  bool encode_json(const char *name, const T& val, ceph::Formatter *f) {
    auto iter = handlers.find(std::type_index(typeid(val)));
    // 未注册时交回默认路径，避免丢失字段。
    if (iter == handlers.end()) {
      return false;
    }

    // 同步传入原值地址，此处不复制对象。
    iter->second->encode_json(name, (const void *)&val, f);
    return true;
  }
};

// 有符号整数保留负数语义。
void encode_json(const char *name, ceph_json::detail::json_signed_integer auto val, Formatter *f)
{
 f->dump_int(name, val);
}

// 无符号整数经专用入口输出，避免先缩到有符号范围。
void encode_json(const char *name, ceph_json::detail::json_unsigned_integer auto val, Formatter *f)
{
 f->dump_unsigned(name, val);
}

// 对提供 dump 的业务类型，在外围补上命名对象区段。
template<class T>
requires requires(const T& val, ceph::Formatter *f) { val.dump(f); }
void encode_json_impl(const char *name, const T& val, ceph::Formatter *f)
{
  f->open_object_section(name);
  // 对象只负责写内部字段，写完后关闭本层。
  val.dump(f);
  f->close_section();
}

// 对有默认实现的类型先尝试格式化器附带的过滤器。
template<class T>
requires requires(const T& val, ceph::Formatter *f) { encode_json_impl("", val, f); }
void encode_json(const char *name, const T& val, ceph::Formatter *f)
{
  // 从当前格式化器借用登记表，未安装时得到空指针。
  JSONEncodeFilter *filter = static_cast<JSONEncodeFilter *>(f->get_external_feature_handler("JSONEncodeFilter"));

  // 未安装或无人接管该类型时才调用默认实现。
  if (!filter ||
      !filter->encode_json(name, val, f)) {
    encode_json_impl(name, val, f);
  }
}

// 按视图长度写字符串，转义和引号由格式化器负责。
inline void encode_json(const char *name, std::string_view val, Formatter *f)
{
  f->dump_string(name, val);
}

// 字符串对象直接交给格式化器，避免当作字符序列逐项编码。
inline void encode_json(const char *name, const std::string& val, Formatter *f)
{
  f->dump_string(name, val);
}

// 字符指针按零结尾字符串读取。
inline void encode_json(const char *name, const char *val, Formatter *f)
{
  f->dump_string(name, val);
}

// 用布尔接口保留真假类型，避免写成整数。
inline void encode_json(const char *name, bool val, Formatter *f)
{
  f->dump_bool(name, val);
}

// 通过字段输出流写入 UTC 时间文本。
inline void encode_json(const char *name, const utime_t& val, Formatter *f)
{
  val.gmtime(f->dump_stream(name));
}

// 实时时间先换成旧时间结构以复用相同的输出格式。
inline void encode_json(const char *name, const ceph::real_time& val, Formatter *f)
{
  encode_json(name, utime_t{val}, f);
}

// 粗粒度时间也沿用旧时间结构的文本表示。
inline void encode_json(const char *name, const ceph::coarse_real_time& val, Formatter *f)
{
  encode_json(name, utime_t{val}, f);
}

// 二进制先编码成 Base64，再作为字符串字段输出。
inline void encode_json(const char *name, const bufferlist& bl, Formatter *f)
{
  /* need to copy data from bl, as it is const bufferlist */
  // 复制链描述以便使用可变接口，底层缓冲可共享。
  bufferlist src = bl;

  bufferlist b64;
  // 编码结果由局部链持有，与原二进制分开。
  src.encode_base64(b64);

  // 视图借用编码链的连续内容，必须在局部链销毁前使用。
  std::string_view sv(b64.c_str(), b64.length());

  encode_json(name, sv, f);
}

// 空可选值省略整个字段，不写显式空值。
template <class T>
void encode_json(const char *name, const std::optional<T>& o, ceph::Formatter *f)
{
  if (!o) {
    return;
  }
  // 非空时按内部类型选择编码规则。
  encode_json(name, *o, f);
}

// 根据缓存的引号标志恢复字符串或原始字面量。
inline void encode_json(const char *name, const JSONObj::data_val& v, Formatter *f)
{
  if (v.quoted) {
    encode_json(name, v.str, f);
  } else {
    // 无引号分支直接写文本，调用方需确保它可作 JSON 值。
    f->dump_format_unquoted(name, "%s", v.str.c_str());
  }
}

// 提前声明动态节点的编码入口，供后续容器递归调用。
inline void encode_json(const char *name, const JSONFormattable& v, Formatter *f);

// 简化映射输出按键序只写值，键本身不会进入数组。
template<class K, class V>
void encode_json_map(const char *name, const std::map<K, V>& m, ceph::Formatter *f)
{
  f->open_array_section(name);
   // 每个值按自身类型编码为一个元素。
   std::ranges::for_each(m, [&f](const auto& kv) { encode_json("obj", kv.second, f); });
  f->close_section();
}

// 按调用方指定的层次和字段名把映射写成数组。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name,
                     const char *object_name, const char *value_name,
                     void (*cb)(const char *, const V&, ceph::Formatter *, void *), void *parent,
                     const std::map<K, V>& m, ceph::Formatter *f)
{
  f->open_array_section(name);
  // 每个映射项独立开闭可选的包装层。
  for (auto iter = m.cbegin(); iter != m.cend(); ++iter) {
    // 提供索引名时用外层对象同时容纳键和值。
    if (index_name) {
      f->open_object_section("key_value");
      f->dump_string(index_name, iter->first);
    }

    // 提供对象名时再为值打开一层对象。
    if (object_name) {
      f->open_object_section(object_name);
    }

    // 回调可借用父上下文定制值的输出。
    if (cb) {
      cb(value_name, iter->second, f, parent);
    } else {
      // 没有回调时按值的类型递归编码。
      encode_json(value_name, iter->second, f);
    }

    // 按打开的逆序关闭值对象和键值外层。
    if (object_name) {
      f->close_section();
    }
    // 只有写过索引的项才有外层对象。
    if (index_name) {
      f->close_section();
    }
  }
  f->close_section(); 
}

// 保留两层命名选项，使用默认值编码器。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name,
                     const char *object_name, const char *value_name,
                     const std::map<K, V>& m, ceph::Formatter *f)
{
  encode_json_map<K, V>(name, index_name, object_name, value_name, nullptr, nullptr, m, f);
}

// 省略值对象包装，让值与索引处在同一层。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name, const char *value_name,
                     const std::map<K, V>& m, ceph::Formatter *f)
{
  encode_json_map<K, V>(name, index_name, nullptr, value_name, nullptr, nullptr, m, f);
}

// 平坦映射的简化入口也只把值写入数组。
template <class K, class V>
void encode_json_map(const char *name, const boost::container::flat_map<K, V>& m, ceph::Formatter *f)
{
  f->open_array_section(name);
  // 顺着容器现有键序取值，输出不携带键。
  for (auto iter = m.cbegin(); iter != m.cend(); ++iter) {
    encode_json("obj", iter->second, f);
  }
  f->close_section();
}

// 平坦映射支持指定索引名、值对象名和同步编码回调。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name,
                     const char *object_name, const char *value_name,
                     void (*cb)(const char *, const V&, ceph::Formatter *, void *), void *parent,
                     const boost::container::flat_map<K, V>& m, ceph::Formatter *f)
{
  f->open_array_section(name);
  // 每轮将一个键值项写入当前数组。
  for (auto iter = m.cbegin(); iter != m.cend(); ++iter) {
    // 有索引名时先在本项外层写出字符串键。
    if (index_name) {
      f->open_object_section("key_value");
      f->dump_string(index_name, iter->first);
    }

    // 可选内层对象包住随后写出的值。
    if (object_name) {
      f->open_object_section(object_name);
    }

    // 指定回调时连同原父上下文传入当前值。
    if (cb) {
      cb(value_name, iter->second, f, parent);
    } else {
      // 未提供回调时沿用普通字段编码。
      encode_json(value_name, iter->second, f);
    }

    // 如果打开了值对象，先回到它的外层。
    if (object_name) {
      f->close_section();
    }
    // 配对关闭包含索引的对象，避免下一项写入本项。
    if (index_name) {
      f->close_section();
    }
  }
  f->close_section(); 
}

// 平坦映射保留命名层次并省去自定义回调。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name,
                     const char *object_name, const char *value_name,
                     const boost::container::flat_map<K, V>& m, ceph::Formatter *f)
{
  encode_json_map<K, V>(name, index_name, object_name, value_name, nullptr, nullptr, m, f);
}

// 平坦映射的短入口把值直接放入索引所在层。
template<class K, class V>
void encode_json_map(const char *name, const char *index_name, const char *value_name,
                     const boost::container::flat_map<K, V>& m, ceph::Formatter *f)
{
  encode_json_map<K, V>(name, index_name, nullptr, value_name, nullptr, nullptr, m, f);
}

// 单值序列统一写成数组，空容器仍输出数组边界。
void encode_json(const char *name, const ceph_json::detail::json_val_seq auto& val, Formatter *f)
{
  f->open_array_section(name);
   // 按遍历次序递归编码每个元素。
   std::ranges::for_each(val, [&f](const auto &obj) {
    encode_json("obj", obj, f);
  		});
  f->close_section();
}

// 通用映射使用与解码器配对的键值对象数组。
void encode_json(const char *name, const ceph_json::detail::json_mapped_kv_seq auto& val, Formatter *f)
{
  f->open_array_section(name);
   // 每项单独打开对象，键和值分别按实际类型编码。
   std::ranges::for_each(val, [&f](const auto& kv) {
		    f->open_object_section("entry");
		     encode_json("key", kv.first, f);
		     encode_json("val", kv.second, f);
		    f->close_section();
		});
  f->close_section();
}

// 在生成 JSON 输出的同时保存可查询、可修改的配置树。
class JSONFormattable : public ceph::JSONFormatter {

  // 标量保存文本及是否按字符串输出。
  JSONObj::data_val value;
  // 数组按下标拥有各个子节点。
  std::vector<JSONFormattable> arr;
  // 对象按名称拥有成员，同名字段共用一个位置。
  std::map<std::string, JSONFormattable> obj;

  // 栈内指针借用树中节点，栈底初始指向根。
  std::vector<JSONFormattable *> enc_stack;
  // 当前打开的容器决定下一次写入落在哪里。
  JSONFormattable *cur_enc;

protected:
  // 记录标量后让基类继续写出文本。
  bool handle_value(std::string_view name, std::string_view s, bool quoted) override;
  // 同步进入数组或对象区段，命名空间不参与树中寻址。
  bool handle_open_section(std::string_view name, const char *ns, bool section_is_array) override;
  // 回退到上一层容器，保留栈底。
  bool handle_close_section() override;

public:
  // 将排版选项交给基类，树从当前对象开始构造。
  JSONFormattable(bool p = false) 
   : JSONFormatter(p) {
    cur_enc = this;
    // 预置根使关闭最外层后仍有可用的写入位置。
    enc_stack.push_back(cur_enc);
  }

  // 标签选择当前生效的存储，单独改标签不会清理其他成员。
  enum Type {
    // 未设值时允许读取默认值，编码时跳过。
    FMT_NONE,
    // 标量由文本和引号标志共同表示。
    FMT_VALUE,
    // 数组按位置遍历和写入。
    FMT_ARRAY,
    // 对象按成员名查找和输出。
    FMT_OBJ,
  } type{FMT_NONE};

  // 只切换类型，旧数组或映射仍由本节点持有。
  void set_type(Type t) {
    type = t;
  }

  // 根据兼容树的实际类型递归填入动态配置节点。
  void decode_json(JSONObj *jo) {
    // 数组走序列解码，先清空旧数组再逐项填入。
    if (jo->is_array()) {
      set_type(JSONFormattable::FMT_ARRAY);
      decode_json_obj(arr, jo);
    // 对象逐键更新，原映射里本次未出现的键不会自动移除。
    } else if (jo->is_object()) {
      set_type(JSONFormattable::FMT_OBJ);
      auto iter = jo->find_first();
      // 遍历全部子项，同名成员会再次解码到同一位置。
      for (;!iter.end(); ++iter) {
        JSONObj *field = *iter;
        decode_json_obj(obj[field->get_name()], field);
      }
    } else {
      set_type(JSONFormattable::FMT_VALUE);
      // 标量复制引号信息，保留字符串与数字的区别。
      decode_json_obj(value, jo);
    }
  }

  // 将带版本的节点记录追加到缓冲链。
  void encode(ceph::buffer::list& bl) const;
  // 从当前记录恢复节点并推进调用方的迭代器。
  void decode(ceph::buffer::list::const_iterator& bl);

  // 按当前标签向格式化器输出带固定区段名的内容。
  void dump(ceph::Formatter *f) const {
    switch (type) {
      case FMT_VALUE:
        // 带引号的文本交给字符串接口处理转义。
        if (value.quoted) {
          f->dump_string("value", value.str);
        } else {
          // 其他标量作为已有字面量直接写出。
          f->dump_format_unquoted("value", "%s", value.str.c_str());
        }
        break;
      case FMT_ARRAY:
        // 数组打开一次区段，子节点依次递归输出。
        f->open_array_section("array");
        for (auto& i : arr) {
          i.dump(f);
        }
        f->close_section();
        break;
      case FMT_OBJ:
        // 对象成员按键名交给格式化器包装。
        f->open_object_section("object");
        for (auto& i : obj) {
          f->dump_object(i.first.c_str(), i.second);
        }
        f->close_section();
        break;
      // 未定型节点没有可输出内容。
      default:
        break;
    }
  }

  // 按值返回映射副本，调用方遍历的是独立快照。
  const std::map<std::string, JSONFormattable> object() const { return obj; }

  // 数组只借出只读引用，依赖当前节点存活。
  const std::vector<JSONFormattable>& array() const noexcept { return arr; }

  // 缺键时借用共享占位对象，不会自动创建成员。
  JSONFormattable& operator[](const std::string& name);
  // 常量查询也可借助占位对象继续链式取值。
  const JSONFormattable& operator[](const std::string& name) const;

  // 越界不追加元素，勿通过返回引用写入缺失项。
  JSONFormattable& operator[](size_t index);
  // 常量下标越界时返回只读占位引用。
  const JSONFormattable& operator[](size_t index) const;

  // 借用标量文本，调用方自行判断当前节点类型。
  const std::string& val() const noexcept { return value.str; }
  // 按十进制前缀读取整数，无法转换也可能得到零。
  int val_int() const			  { return atoi(value.str.c_str()); }
  // 长整数访问同样不报告尾随字符。
  long val_long() const			  { return atol(value.str.c_str()); }
  // 按 long long 的宽度读取前缀，不提供独立错误状态。
  long long val_long_long() const	  { return atoll(value.str.c_str()); }
  // 仅将配置约定的真值文本解释为真。
  bool val_bool() const;

  // 隐式字符串转换会复制当前文本。
  operator std::string() const		{ return value.str; }
  // 显式整数转换沿用宽松的前缀规则。
  explicit operator int() const		{ return val_int(); }
  // 转为 long 时使用对应宽度的文本读取入口。
  explicit operator long() const	{ return val_long(); }
  // 转为 long long 时直接从文本读取，避免先经过 int。
  explicit operator long long() const	{ return val_long_long(); }
  // 布尔转换判断文本内容，不能用来判断键是否存在。
  explicit operator bool() const	{ return val_bool(); }

  // 仅未定型节点使用默认字符串，已设空串原样返回。
  std::string def(const std::string& def_val) const	{ return FMT_NONE == type ? def_val : val(); }
  // 已设但不可转换的文本仍走整数读取，不回退到默认值。
  int def(int def_val) const				{ return FMT_NONE == type ? def_val : val_int(); }
  // 明确的假值不会触发默认值替换。
  bool def(bool def_val) const				{ return FMT_NONE == type ? def_val : val_bool(); }

  // 将字符指针转成字符串，选择文本默认值重载。
  std::string operator ()(const char *def_val) const 	{ return def(std::string(def_val)); }
  // 整数调用形式沿用未定型判断。
  int operator()(int def_val) const			{ return def(def_val); }
  // 布尔调用形式保留显式假值。
  bool operator()(bool def_val) const			{ return def(def_val); }

  // 检查映射是否含键，不检查对应节点的类型。
  bool exists(const std::string& name) const noexcept	{ return obj.contains(name); }
  // 扩容补出的未定型位置也算存在。
  bool exists(size_t index) const noexcept		{ return (index < arr.size()); }

  // 命中时复制成员文本，未命中保持调用方输出不变。
  bool find(const std::string& name, std::string *val) const {
	if (auto i = obj.find(name); end(obj) != i)
	 return (*val = i->second.val()), true;	

	return false;
  }

  // 按名称取文本，缺失时由占位节点提供默认值语义。
  std::string get(const std::string& name, const std::string& def_val) const	{ return (*this)[name].def(def_val); }
  // 按名称读取整数，默认值无法替代格式校验。
  int get_int(const std::string& name, int def_val) const			{ return (*this)[name].def(def_val); }
  // 按名称读取配置布尔值，缺失时使用调用方默认值。
  bool get_bool(const std::string& name, bool def_val) const			{ return (*this)[name].def(def_val); }

  // 按点分路径设置节点，数组步骤支持负数和空括号追加。
  int set(const std::string& name, const std::string& val);
  // 删除目标路径，空路径重置整个节点。
  int erase(const std::string& name);

  // 从上层配置复制本层尚未定义的成员。
  void derive_from(const JSONFormattable& jf);

  // 按给定名字写出节点，保留嵌套对象的实际键名。
  void encode_json(const char *name, ceph::Formatter *f) const;

  // 通过标签区分空数组与尚未定型的节点。
  bool is_array() const { return type == FMT_ARRAY; }

  // Intrusive test support:
  private:
  template <typename> friend class DencoderBase;
  static std::list<JSONFormattable> generate_test_instances();
  static void generate_test_instances(std::list<JSONFormattable*>& o);
};
WRITE_CLASS_ENCODER(JSONFormattable)

// 让动态节点参与普通字段及容器元素的重载分派。
inline void encode_json(const char *name, const JSONFormattable& v, Formatter *f)
{
  v.encode_json(name, f);
}

// 根据当前标签选择命名值的实际输出方式。
inline void JSONFormattable::encode_json(const char *name, Formatter *f) const
{
  switch (type) {
    case JSONFormattable::FMT_VALUE:
      // 标量交给带引号信息的全局重载。
      ::encode_json(name, value, f);
      break;
    case JSONFormattable::FMT_ARRAY:
      // 数组复用序列编码器，元素递归回到节点入口。
      ::encode_json(name, arr, f);
      break;
    case JSONFormattable::FMT_OBJ:
      // 对象直接以成员名写出各值，避免通用映射的键值对数组布局。
      f->open_object_section(name);
      for (auto iter : obj) {
        ::encode_json(iter.first.c_str(), iter.second, f);
      }
      f->close_section();
      break;
    // 未设值的节点不生成字段。
    case JSONFormattable::FMT_NONE:
      break;
  }
}

#endif
