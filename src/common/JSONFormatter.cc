// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "JSONFormatter.h"
#include "common/escape.h"
#include "common/StackStringStream.h"
#include "include/ceph_assert.h"

#include <boost/container/small_vector.hpp>

#include <cmath> // for std::isfinite(), std::isnan()
#include <limits>
#include <utility>

#define LARGE_SIZE 1024

namespace ceph {

// 输出当前 JSON 片段，保留跨片段的嵌套关系和元素计数。
void JSONFormatter::flush(std::ostream& os)
{
  // 先把借给调用方的流内容编码成最后一个字符串值。
  finish_pending_string();
  // 将主缓冲交给目标流，这一步不负责网络发送。
  os << m_ss.str();
  // 显式开启时每次刷新都追加换行，包括空片段。
  if (m_line_break_enabled)
    os << "\n";
  // 清除流状态和已输出的文本，下一片段仍可从原数组继续。
  m_ss.clear();
  m_ss.str("");
}

// 丢弃结构栈及两个流的内容，保留输出风格。
void JSONFormatter::reset()
{
  // 下一次开节将从根层开始。
  m_stack.clear();
  m_ss.clear();
  m_ss.str("");
  // 这里只清除流内容，未撤销待写标记或名字。
  m_pending_string.clear();
  m_pending_string.str("");
}

// 根据当前层已有元素数决定分隔符，并为美化输出定位下一项。
void JSONFormatter::print_comma(json_formatter_stack_entry_d& entry)
{
  // 通过虚函数选取内存流或文件流。
  auto& ss = get_ss();
  // 首项前不写逗号，后续项即使跨过刷新也要分隔。
  if (entry.size) {
    // 美化模式将下一项移到新行。
    if (m_pretty) {
      ss << ",\n";
      // 每个外层容器贡献四个空格，当前层另算。
      for (unsigned i = 1; i < m_stack.size(); i++)
        ss << "    ";
    } else {
      // 紧凑模式只写分隔符。
      ss << ",";
    }
  // 美化模式的首项也要换行并对齐外层。
  } else if (m_pretty) {
    ss << "\n";
    for (unsigned i = 1; i < m_stack.size(); i++)
      ss << "    ";
  }
  // 数组没有字段名前缀，在这里补齐当前层缩进。
  if (m_pretty && entry.is_array)
    ss << "    ";
}

// 将字符串值转义后放进引号，避免内容改变 JSON 结构。
void JSONFormatter::print_quoted_string(std::string_view s)
{
  auto& ss = get_ss();
  ss << '\"' << json_stream_escaper(s) << '\"';
}

// 在值或子容器之前完成父层分隔、命名和计数。
void JSONFormatter::print_name(std::string_view name)
{
  auto& ss = get_ss();
  // 在判断是否为首项之前先计入前一个流字段。
  finish_pending_string();
  // 根值没有父对象，省略调用者给出的名字。
  if (m_stack.empty())
    return;
  // 只修改最内层计数，父层在打开子容器时已经计过一次。
  struct json_formatter_stack_entry_d& entry = m_stack.back();
  // 按递增前的数量确定是否已有前项。
  print_comma(entry);
  // 数组只按位置识别元素，对象才输出键和冒号。
  if (!entry.is_array) {
    if (m_pretty) {
      ss << "    ";
    }
    // 键名直接写入双引号之间，调用方须提供可直接嵌入的名字。
    ss << "\"" << name << "\"";
    if (m_pretty)
      ss << ": ";
    else
      ss << ':';
  }
  // 数组元素和对象字段各占当前层一个位置。
  ++entry.size;
}

// 先把新节登记为父层的一项，再建立自己的计数。
void JSONFormatter::open_section(std::string_view name, const char *ns, bool is_array)
{
  auto& ss = get_ss();
  // 派生类返回真表示已接管开节，跳过文本和默认栈更新。
  if (handle_open_section(name, ns, is_array)) {
    return;
  }
  // 非空命名空间与名字用空格拼成一个键，数组内仍忽略该键。
  if (ns) {
    std::ostringstream oss;
    oss << name << " " << ns;
    print_name(oss.str().c_str());
  } else {
    // 没有命名空间时按原名处理父层前缀。
    print_name(name);
  }
  // 开括号决定本层是按位置还是按键组织。
  if (is_array)
    ss << '[';
  else
    ss << '{';

  // 新栈项从零开始，不继承父层的逗号状态。
  json_formatter_stack_entry_d n;
  n.is_array = is_array;
  m_stack.push_back(n);
}

// 普通数组不向父键追加命名空间。
void JSONFormatter::open_array_section(std::string_view name)
{
  open_section(name, nullptr, true);
}

// 为数组保留可选的父键后缀。
void JSONFormatter::open_array_section_in_ns(std::string_view name, const char *ns)
{
  open_section(name, ns, true);
}

// 使用对象语义，内部字段需要具名。
void JSONFormatter::open_object_section(std::string_view name)
{
  open_section(name, nullptr, false);
}

// 将命名空间用于外层对象键，内部字段仍各自命名。
void JSONFormatter::open_object_section_in_ns(std::string_view name, const char *ns)
{
  open_section(name, ns, false);
}

// 完成最后一个字段并按栈顶类型写出配对括号。
void JSONFormatter::close_section()
{
  auto& ss = get_ss();
  // 已接管闭节的派生类自行维护对应状态。
  if (handle_close_section()) {
    return;
  }
  // 多余的闭节属于调用错误，不能从空栈读取括号类型。
  ceph_assert(!m_stack.empty());
  // 必须在出栈前写入流字段，才能计入正确的容器。
  finish_pending_string();

  struct json_formatter_stack_entry_d& entry = m_stack.back();
  // 空容器保持括号相邻，非空容器才另起一行。
  if (m_pretty && entry.size) {
    ss << "\n";
    // 闭括号与本层开头对齐，只缩进外层深度。
    for (unsigned i = 1; i < m_stack.size(); i++)
      ss << "    ";
  }
  // 先使用栈顶类型，再弹出该项恢复父层。
  ss << (entry.is_array ? ']' : '}');
  m_stack.pop_back();
  // 美化模式在根容器结束时另加换行，与刷新选项独立。
  if (m_pretty && m_stack.empty())
    ss << "\n";
}

// 将多次流插入合并成一个需要转义的字符串值。
void JSONFormatter::finish_pending_string()
{
  // 以标记判断是否待写，空字符串也要成为一个值。
  if (m_is_pending_string) {
    // 先撤销标记，防止写值时经字段名前缀再次进入此处。
    m_is_pending_string = false;
    // 用暂存的名字和完整内容走普通字符串路径。
    add_value(m_pending_name.c_str(), m_pending_string.str(), true);
    // 保留流对象供下一字段复用。
    m_pending_string.str("");
  }
}

// 将双精度数转换为 JSON 能表达的字面量。
void JSONFormatter::add_value(std::string_view name, double val) {
  CachedStackStringStream css;
  // 无穷大和非数都写成空值，避免产生非法数字。
  if (!std::isfinite(val) || std::isnan(val)) {
    *css << "null";
  } else {
    // 有限值选用足以往返转换的十进制有效位数。
    css->precision(std::numeric_limits<double>::max_digits10);
    *css << val;
  }
  // 在流归还前同步消费视图，数字和空值都不加引号。
  add_value(name, css->strv(), false);
}

// 通过临时流把整数等值转成未加引号的文本。
template <class T>
void JSONFormatter::add_value(std::string_view name, T val)
{
  CachedStackStringStream css;
  // 精度随类型选择，整数仍按整数字符输出。
  css->precision(std::numeric_limits<T>::max_digits10);
  *css << val;
  // 复用统一入口处理父层分隔和派生类钩子。
  add_value(name, css->strv(), false);
}

// 将值交给扩展钩子，必要时继续生成 JSON 文本。
void JSONFormatter::add_value(std::string_view name, std::string_view val, bool quoted)
{
  auto& ss = get_ss();
  // 返回假时即使派生类已记录值，也继续写主输出。
  if (handle_value(name, val, quoted)) {
    return;
  }
  // 字段前缀先于值写入，数组内只产生必要的分隔。
  print_name(name);
  // 字面量直接写入，调用者负责内容合法性。
  if (!quoted) {
    ss << val;
  } else {
    // 字符串路径统一转义并补齐双引号。
    print_quoted_string(val);
  }
}

// 空值经模板输出裸字面量，区别于字符串形式的同名文本。
void JSONFormatter::dump_null(std::string_view name)
{
  add_value(name, "null");
}

// 保持无符号类型，避免高位被解释成负号。
void JSONFormatter::dump_unsigned(std::string_view name, uint64_t u)
{
  add_value(name, u);
}

// 将符号随整数一起写入数字文本。
void JSONFormatter::dump_int(std::string_view name, int64_t s)
{
  add_value(name, s);
}

// 双精度重载负责过滤非有限值。
void JSONFormatter::dump_float(std::string_view name, double d)
{
  add_value(name, d);
}

// 显式要求字符串语义，即使内容看起来像数字也保留引号。
void JSONFormatter::dump_string(std::string_view name, std::string_view s)
{
  add_value(name, s, true);
}

// 借出独立暂存流，推迟到下一个字段或刷新时统一转义。
std::ostream& JSONFormatter::dump_stream(std::string_view name)
{
  // 先完成上一项，避免两次借用拼成同一个值。
  finish_pending_string();
  // 复制名字以跨越调用方视图的生命周期。
  m_pending_name = name;
  // 即使调用方没有插入字符，也保留空字段。
  m_is_pending_string = true;
  return m_pending_string;
}

// 将可变参数格式化后按引号选项写入，字段名不拼命名空间。
void JSONFormatter::dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap)
{
  // 短文本先使用内置的 1024 字节空间。
  auto buf = boost::container::small_vector<char, LARGE_SIZE>{
      LARGE_SIZE, boost::container::default_init};

  va_list ap_copy;
  // 首次仅消耗参数副本，以便截断后用原参数重写。
  va_copy(ap_copy, ap);
  int len = vsnprintf(buf.data(), buf.size(), fmt, ap_copy);
  // 结束副本遍历，后续只使用原列表。
  va_end(ap_copy);

  // 返回长度不含末尾零字节，恰好等于容量时也需要扩容。
  if (std::cmp_greater_equal(len, buf.size())) {
    // output was truncated, allocate a buffer large enough
    // 为完整内容及终止符重新分配空间。
    buf.resize(len + 1, boost::container::default_init);
    vsnprintf(buf.data(), buf.size(), fmt, ap);
  }

  // 按零结尾字符串读取，内嵌零之后的内容不会进入字段。
  add_value(name, buf.data(), quoted);
}

// 返回内存主流的写位置，尚未合并的流字段不在其中。
int JSONFormatter::get_len() const
{
  return m_ss.tellp();
}

// 原样写入当前输出流，不自动补分隔符或更新元素数。
void JSONFormatter::write_raw_data(const char *data)
{
  get_ss() << data;
}

}
