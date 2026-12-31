// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <errno.h>
#include <stdlib.h>
#include <limits.h>
#include <string_view>
#include <string>
#include <stdexcept>

#include <boost/container/small_vector.hpp>

// 供有序容器把仅大小写不同的键视为同一个键。
struct ltstr_nocase
{
  // 只判断比较结果是否小于零，等价的两个键互相都不小于对方。
  bool operator()(const std::string& s1, const std::string& s2) const
  {
    return strcasecmp(s1.c_str(), s2.c_str()) < 0;
  }
};

// 按以零结尾的内容忽略大小写比较，保留负、零、正三种结果。
static inline int stringcasecmp(const std::string& s1, const std::string& s2)
{
  return strcasecmp(s1.c_str(), s2.c_str());
}

// 允许直接比较固定头名，右侧必须是有效的零结尾字符串。
static inline int stringcasecmp(const std::string& s1, const char *s2)
{
  return strcasecmp(s1.c_str(), s2);
}

// 从首串的字节偏移处最多比较指定字节数，调用方须保证偏移有效。
static inline int stringcasecmp(const std::string& s1, int ofs, int size, const std::string& s2)
{
  return strncasecmp(s1.c_str() + ofs, s2.c_str(), size);
}

// 按十进制读取有符号整数，检查失败时不写输出参数。
static inline int stringtoll(const std::string& s, int64_t *val)
{
  char *end;

  // 记录转换终点，空串会停在原位置且得到零。
  long long result = strtoll(s.c_str(), &end, 10);
  // 直接拒绝最大值，未按错误号区分合法上界和溢出。
  if (result == LLONG_MAX)
    return -EINVAL;

  // 数字后仍有非零字节就失败，尾随空格也不接受。
  if (*end)
    return -EINVAL;

  // 通过上述检查才写回，未单独检查负向溢出。
  *val = (int64_t)result;

  return 0;
}

// 读取无符号十进制值，符号的解释沿用系统转换函数。
static inline int stringtoull(const std::string& s, uint64_t *val)
{
  char *end;

  // 转换终点用于识别未被数字解析消耗的后缀。
  unsigned long long result = strtoull(s.c_str(), &end, 10);
  // 无论是否溢出，最大无符号值都映射为参数错误。
  if (result == ULLONG_MAX)
    return -EINVAL;

  // 这里只检查终点字符，因此空串也能通过并写入零。
  if (*end)
    return -EINVAL;

  // 仅在未命中哨兵且没有剩余字符时更新结果。
  *val = (uint64_t)result;

  return 0;
}

// 先按平台的长整数宽度解析，再转为有符号三十二位结果。
static inline int stringtol(const std::string& s, int32_t *val)
{
  char *end;

  long result = strtol(s.c_str(), &end, 10);
  // 拒绝的是平台长整数最大值，未核对目标类型的上下界。
  if (result == LONG_MAX)
    return -EINVAL;

  // 十进制数字后若有单位等后缀则保持原输出不变。
  if (*end)
    return -EINVAL;

  // 平台长整数更宽时，这一步可能发生窄化。
  *val = (int32_t)result;

  return 0;
}

// 用无符号长整数接收十进制文本，成功后才写入三十二位目标。
static inline int stringtoul(const std::string& s, uint32_t *val)
{
  char *end;

  unsigned long result = strtoul(s.c_str(), &end, 10);
  // 最大值一律返回参数错误，即使文本恰好表示该值。
  if (result == ULONG_MAX)
    return -EINVAL;

  // 末尾必须已到字符串终止符，未要求至少读到一位数字。
  if (*end)
    return -EINVAL;

  // 这里直接转换，超出三十二位的高位不会保留。
  *val = (uint32_t)result;

  return 0;
}

/* A converter between std::string_view and null-terminated C-strings.
 * It copies memory while trying to utilize the local memory instead of
 * issuing dynamic allocations. */
// 把可能没有结尾零的视图复制到自持缓冲区，内联容量包含终止符。
template<std::size_t N = 128>
static inline boost::container::small_vector<char, N>
sview2cstr(const std::string_view& sv)
{
  boost::container::small_vector<char, N> cstr;
  // 一次预留正文和末尾零字节的位置。
  cstr.reserve(sv.size() + sizeof('\0'));

  // 按视图边界复制，嵌入的零仍占用缓冲区空间。
  cstr.assign(std::begin(sv), std::end(sv));
  // 显式补零后才能将返回容器的数据指针传给字符串接口。
  cstr.push_back('\0');

  return cstr;
}

/* std::strlen() isn't guaranteed to be computable at compile-time. Although
 * newer GCCs actually do that, Clang doesn't. Please be aware this function
 * IS NOT A DROP-IN REPLACEMENT FOR STRLEN -- it returns a different result
 * for strings having \0 in the middle. */
// 假定数组最后一个位置是终止符，长度计算保留中间的零。
template<size_t N>
static inline constexpr size_t sarrlen(const char (&arr)[N]) {
  return N - 1;
}

namespace detail {

// variadic sum() to add up string lengths for reserve()
// 没有剩余字符串时，预留长度的贡献为零。
static inline constexpr size_t sum() { return 0; }
// 逐项累加字节数，在拼接前算出总容量。
template <typename... Args>
constexpr size_t sum(size_t v, Args... args) { return v + sum(args...); }

// traits for string_size()
// 普通字符串和视图使用自身记录的长度，允许正文含零。
template <typename T>
struct string_traits {
  static constexpr size_t size(const T& s) { return s.size(); }
};
// specializations for char*/const char* use strlen()
// 裸指针没有边界信息，须一直读到首个终止符。
template <>
struct string_traits<const char*> {
  static size_t size(const char* s) { return std::strlen(s); }
};
// 可写字符指针沿用只读指针的长度规则。
template <>
struct string_traits<char*> : string_traits<const char*> {};
// constexpr specializations for char[]/const char[]
// 字符数组保留编译期边界，查找终止符时不能越过数组。
template <std::size_t N>
struct string_traits<const char[N]> {
  // 逐字节递进，找到首个零便返回其下标，耗尽数组则抛错。
  static constexpr size_t size_(const char* s, size_t i) {
    return i < N ? (*(s + i) == '\0' ? i : size_(s, i + 1))
        : throw std::invalid_argument("Unterminated string constant.");
  }
  // 从下标零开始，允许第一个字符就结束字符串。
  static constexpr size_t size(const char(&s)[N]) { return size_(s, 0); }
};
// 可写数组同样需要在已知范围内找到零。
template <std::size_t N>
struct string_traits<char[N]> : string_traits<const char[N]> {};

// helpers for string_cat_reserve()
// 参数耗尽时保留已拼好的正文。
static inline void append_to(std::string& s) {}
// 按参数顺序追加各段，不在段之间插入字符。
template <typename... Args>
void append_to(std::string& s, const std::string_view& v, const Args&... args)
{
  // 使用视图首尾迭代器，避免越过子串边界。
  s.append(v.begin(), v.end());
  append_to(s, args...);
}

// helpers for string_join_reserve()
// 最后一段之后不再追加分隔符。
static inline void join_next(std::string& s, const std::string_view& d) {}
// 从第二段开始，每段正文之前先写一次分隔符。
template <typename... Args>
void join_next(std::string& s, const std::string_view& d,
               const std::string_view& v, const Args&... args)
{
  s.append(d.begin(), d.end());
  s.append(v.begin(), v.end());
  // 余下各段继续沿用同一分隔符。
  join_next(s, d, args...);
}

// 没有输入段时结果保持为空。
static inline void join(std::string& s, const std::string_view& d) {}
// 第一段直接写入，避免结果以多余分隔符开头。
template <typename... Args>
void join(std::string& s, const std::string_view& d,
          const std::string_view& v, const Args&... args)
{
  s.append(v.begin(), v.end());
  // 首段即使为空也已占一个位置，余下各段仍需分隔。
  join_next(s, d, args...);
}

} // namespace detail

// 按实参类型选择计长方式，使预留容量与后续追加范围对应。
/// return the length of a c string, string literal, or string type
template <typename T>
constexpr size_t string_size(const T& s)
{
  return detail::string_traits<T>::size(s);
}

// 将多段字符串合并为独立结果，先汇总长度再分配。
/// concatenates the given string arguments, returning as a std::string that
/// gets preallocated with reserve()
template <typename... Args>
std::string string_cat_reserve(const Args&... args)
{
  size_t total_size = detail::sum(string_size(args)...);
  std::string result;
  // 预留容量不改变当前长度，正文由后续逐段追加写入。
  result.reserve(total_size);
  detail::append_to(result, args...);
  return result;
}

// 把各段之间的分隔符也计入预留量。
/// joins the given string arguments with a delimiter, returning as a
/// std::string that gets preallocated with reserve()
template <typename... Args>
std::string string_join_reserve(const std::string_view& delim,
                                const Args&... args)
{
  // 相邻两段之间才需要分隔符，单段时额外长度为零。
  size_t delim_size = delim.size() * std::max<ssize_t>(0, sizeof...(args) - 1);
  size_t total_size = detail::sum(string_size(args)...) + delim_size;
  std::string result;
  result.reserve(total_size);
  // 首段和后续段分开追加，空参数包也有对应重载。
  detail::join(result, delim, args...);
  return result;
}
// 将单字符作为长度为一的视图同步使用，无需结尾零。
template <typename... Args>
std::string string_join_reserve(char delim, const Args&... args)
{
  return string_join_reserve(std::string_view{&delim, 1}, args...);
}


// 此位由匹配实现转换为系统的大小写折叠选项。
/// use case-insensitive comparison in match_wildcards()
static constexpr uint32_t MATCH_CASE_INSENSITIVE = 0x01;

// 默认区分大小写，调用者按具体策略字段选择是否放宽。
/// attempt to match the given input string with the pattern, which may contain
/// the wildcard characters * and ?
extern bool match_wildcards(const std::string& pattern,
                            const std::string& input,
                            uint32_t flags = 0);
