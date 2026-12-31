// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <optional>
#include <type_traits>

/**
 * \file default fmtlib formatters for specifically-tagged types
 */
#include <fmt/compile.h>
#include <fmt/core.h>
#include <fmt/format.h>

/**
 * an implementation note:
 * not including fmt/ranges.h here because it grabs every structure that
 * has a begin()/end() method pair. This is a problem because we have
 * such classes in Crimson.
 */

// 旧版 fmt 缺少同名概念时，去掉引用后用已有类型特征判断能否格式化。
#if FMT_VERSION < 110000
// TODO: drop me once fmt v11 is required
namespace fmt {
  template <typename T, typename Char = char>
  concept formattable = is_formattable<std::remove_reference_t<T>, Char>::value;
}
#endif

// 旧版对引用包装的适配沿用被引用类型的格式规则，输出时通过 get 访问原对象。
#if FMT_VERSION < 110100
// TODO: drop me once fmt v11.1 is required
namespace fmt {

template <typename T, typename Char>
  requires formattable<std::remove_cv_t<T>, Char>
struct formatter<std::reference_wrapper<T>, Char>
  : formatter<std::remove_cv_t<T>, Char> {
  template <typename FormatContext>
  auto format(std::reference_wrapper<T> ref, FormatContext& ctx) const
      -> decltype(ctx.out()) {
    return formatter<std::remove_cv_t<T>, Char>::format(ref.get(), ctx);
  }
};

} // namespace fmt
#endif

/**
 * Tagging classes that provide support for default fmtlib formatting,
 * by having either
 * std::string fmt_print() const
 * *or*
 * std::string alt_fmt_print(bool short_format) const
 * as public member functions.
 * *or*
 * auto fmt_print_ctx(auto &ctx) -> decltype(ctx.out());
 */
// 识别直接返回字符串的成员接口，返回类型必须精确匹配。
template<class T>
concept has_fmt_print = requires(T t) {
  { t.fmt_print() } -> std::same_as<std::string>;
};
// 识别可接收布尔开关并返回字符串的成员接口。
template<class T>
concept has_alt_fmt_print = requires(T t) {
  { t.alt_fmt_print(bool{}) } -> std::same_as<std::string>;
};
// 按 fmt 版本选取缓冲上下文，要求直接写入接口返回与输出位置相同的迭代器类型。
#if FMT_VERSION >= 110000
template<class T>
concept has_fmt_print_ctx = requires(
  T t, fmt::buffered_context<char> &ctx) {
  { t.fmt_print_ctx(ctx) } -> std::same_as<decltype(ctx.out())>;
};
#else
template<class T>
concept has_fmt_print_ctx = requires(
  T t, fmt::buffer_context<char> &ctx) {
  { t.fmt_print_ctx(ctx) } -> std::same_as<decltype(ctx.out())>;
};
#endif

namespace fmt {

// 将类型自身生成的字符串写入调用方提供的输出位置。
template <has_fmt_print T>
struct formatter<T> {
  // 不消费额外格式选项，交由外层检查剩余字符。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  // 用默认字符串格式追加成员函数的结果，并返回新的写入位置。
  template <typename FormatContext>
  auto format(const T& k, FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "{}", k.fmt_print());
  }
};

// 为可切换输出形式的类型保存本次格式串选择的模式。
template <has_alt_fmt_print T>
struct formatter<T> {
  // 只识别一个小写 s，其余字符留给外层格式解析。
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx) {
    auto it = ctx.begin();
    // 确认迭代器未到末尾再检查选项，命中后切换到简略模式。
    if (it != ctx.end() && *it == 's') {
      verbose = false;
      // 消耗已识别的选项，避免外层再次解析它。
      ++it;
    }
    return it;
  }
  // 将解析阶段保存的模式传给对象，由对象决定具体文本。
  template <typename FormatContext>
  auto format(const T& k, FormatContext& ctx) const {
    // 默认向 alt_fmt_print 传入 true，显式指定 s 时传入 false。
    if (verbose) {
      return fmt::format_to(ctx.out(), "{}", k.alt_fmt_print(true));
    }
    return fmt::format_to(ctx.out(), "{}", k.alt_fmt_print(false));
  }
  // 未提供格式选项时保留详细模式。
  bool verbose{true};
};

// 允许对象直接写入格式化上下文，无需先构造完整字符串。
template <has_fmt_print_ctx T>
struct formatter<T> {
  // 此适配器不解析额外的展示选项。
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx) { return ctx.begin(); }
  // 将当前上下文交给成员函数，并透传它推进后的输出位置。
  template <typename FormatContext>
  auto format(const T& k, FormatContext& ctx) const {
    return k.fmt_print_ctx(ctx);
  }
};

// 对可选值统一区分有值和缺值两种输出。
template <typename T>
struct formatter<std::optional<T>> {
  // 包装层不向内部值转发自定义格式选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
  // 只有存在值时才解引用并调用内部类型的默认格式化器。
  template <typename FormatContext>
  auto format(const std::optional<T> &v, FormatContext& ctx) const {
    // 判断的是值是否存在，因此零和假也按实际内容输出。
    if (v.has_value()) {
      return fmt::format_to(ctx.out(), "{}", *v);
    }
    // 缺值输出固定占位文本，与已存在的空字符串区分。
    return fmt::format_to(ctx.out(), "<null>");
  }
};

}  // namespace fmt
