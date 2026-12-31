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

#include "TableFormatter.h"
#include "common/escape.h"
#include "common/StackStringStream.h"
#include "include/buffer.h"

#include <boost/container/small_vector.hpp>
#include <fmt/format.h>

#include <algorithm>
#include <set>
#include <limits>
#include <utility>

#define LARGE_SIZE 1024

namespace ceph {

// 选定普通表格或键值模式，并初始化列宽与层次计数。
TableFormatter::TableFormatter(bool keyval) : m_keyval(keyval)
{
  reset();
}

// 先按整批数据估算列宽，再逐行输出并释放已消费的内容。
void TableFormatter::flush(std::ostream& os)
{
  // 将尚未归入行的流字段也纳入本轮宽度计算。
  finish_pending_string();
  // 从上批保留的宽度开始，局部副本用于判断是否需要重印表头。
  std::vector<size_t> column_size = m_column_size;
  std::vector<std::string> column_name = m_column_name;

  // 集合记录候选行号，实际打印表头时只查询首行。
  std::set<int> need_header_set;

  // auto-sizing columns
  // 外层索引遍历缓冲的各行，内层索引定位该行的单元格。
  for (size_t i = 0; i < m_vec.size(); i++) {
    for (size_t j = 0; j < m_vec[i].size(); j++) {
      // 两个局部向量都按当前行的列数调整，较短的行可能截去尾列。
      column_size.resize(m_vec[i].size());
      column_name.resize(m_vec[i].size());
      // 从第二行起才有上一行可供比较。
      if (i > 0) {
        // 比较的是整个名值对，且假定上一行同一列存在。
        if (m_vec[i - 1][j] != m_vec[i][j]) {
          // changing row labels require to show the header
          // 即使只有值改变，也会记录当前行号。
          need_header_set.insert(i);
          // 此处用行号索引按列数分配的向量，行号达到列数时有越界风险。
          column_name[i] = m_vec[i][j].first;
        }
      } else {
        // 首行各列反复写同一位置，后面打印表头直接取行内名字。
        column_name[i] = m_vec[i][j].first;
      }

      // 文本长度按字节计算，先检查单元格的值。
      if (m_vec[i][j].second.length() > column_size[j])
        column_size[j] = m_vec[i][j].second.length();
      // 同一列还要能容纳字段名，以两者较长者为准。
      if (m_vec[i][j].first.length() > column_size[j])
        column_size[j] = m_vec[i][j].first.length();
    }
  }

  bool need_header = false;
  // 列数不变时逐列检查宽度是否与上次输出一致。
  if ((column_size.size() == m_column_size.size())) {
    for (size_t i = 0; i < column_size.size(); i++) {
      // 任意一列变化就需要新表头，无需比较后续列。
      if (column_size[i] != m_column_size[i]) {
        need_header = true;
        break;
      }
    }
  } else {
    // 列数不同也要重新生成表头。
    need_header = true;
  }

  // 将宽度变化转换为首行的表头请求。
  if (need_header) {
    // first row always needs a header if there wasn't one before
    need_header_set.insert(0);
  }

  // 记录本轮列宽，供排版和下一批比较使用。
  m_column_size = column_size;
  // 第二次遍历才向调用方的流写入内容。
  for (size_t i = 0; i < m_vec.size(); i++) {
    // 只有首行会进入表头分支，后续行的候选标记不会触发打印。
    if (i == 0) {
      // 延续相同列宽的批次可以省略表头。
      if (need_header_set.count(i)) {
        // print the header
        // 键值模式每项自带名字，无需额外输出表头。
        if (!m_keyval) {
          os << "+";
          // 按首行列数绘制边界，每列另留三个字符的间距。
          for (size_t j = 0; j < m_vec[i].size(); j++) {
            for (size_t v = 0; v < m_column_size[j] + 3; v++)
              os << "-";
            os << "+";
          }
          os << "\n";
          os << "|";

          // 名字取自首行，按已计算的列宽左对齐。
          for (size_t j = 0; j < m_vec[i].size(); j++) {
            os << fmt::format(" {:<{}}|",
                              m_vec[i][j].first, m_column_size[j] + 2);
          }
          os << "\n";
          os << "+";
          // 在列名和数据之间重复相同宽度的分隔线。
          for (size_t j = 0; j < m_vec[i].size(); j++) {
            for (size_t v = 0; v < m_column_size[j] + 3; v++)
              os << "-";
            os << "+";
          }
          os << "\n";
        }
      }
    }
    // print body
    // 普通模式在每行的首列前补上左边界。
    if (!m_keyval)
      os << "|";
    // 按缓冲时的顺序逐个输出本行名值对。
    for (size_t j = 0; j < m_vec[i].size(); j++) {
      if (!m_keyval)
        os << " ";
      // 键值模式逐项写出名字和带引号的值，内容不另行转义。
      if (m_keyval) {
        os << "key::";
        os << m_vec[i][j].first;
        os << "=";
        os << "\"";
        os << m_vec[i][j].second;
        os << "\" ";
      } else {
        // 普通模式只写值，按对应列宽补齐后添加竖线。
        os << fmt::format("{:<{}}|", m_vec[i][j].second, m_column_size[j] + 2);
      }
    }

    os << "\n";
    // 键值行以换行结束，普通表格还可能需要底边。
    if (!m_keyval) {
      // 仅最后一行之后绘制底边，避免在数据行之间重复输出。
      if (i == (m_vec.size() - 1)) {
        // print trailer
        os << "+";
        for (size_t j = 0; j < m_vec[i].size(); j++) {
          for (size_t v = 0; v < m_column_size[j] + 3; v++)
            os << "-";
          os << "+";
        }
        os << "\n";
      }
    }
    // 当前行写完即清除名值对，此处没有按流错误保留重试副本。
    m_vec[i].clear();
  }
  // 移除整批行，列宽仍保留给下次刷新。
  m_vec.clear();
}

// 重置临时流和计数，已缓存的行、节名栈及待写名字未在此清空。
void TableFormatter::reset()
{
  m_ss.clear();
  m_ss.str("");
  // 字段下标和列宽从头计算。
  m_section_cnt.clear();
  m_column_size.clear();
  // 后续字段是否带下标由此计数决定。
  m_section_open = 0;
}

// 普通对象通过前缀表示层次，不额外生成一行。
void TableFormatter::open_object_section(std::string_view name)
{
  open_section_in_ns(name, NULL, NULL);
}

// 对象属性不参与列名构造，只保留对象名。
void TableFormatter::open_object_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
{
  open_section_in_ns(name, NULL, NULL);
}

// 命名空间不会进入对象的列名前缀。
void TableFormatter::open_object_section_in_ns(std::string_view name, const char *ns)
{
  open_section_in_ns(name, NULL, NULL);
}

// 数组沿用对象的前缀规则，不单独写数组边界。
void TableFormatter::open_array_section(std::string_view name)
{
  open_section_in_ns(name, NULL, NULL);
}

// 数组属性被忽略，字段仍按节名编号。
void TableFormatter::open_array_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
{
  open_section_in_ns(name, NULL, NULL);
}

// 带命名空间的数组也只保存原数组名。
void TableFormatter::open_array_section_in_ns(std::string_view name, const char *ns)
{
  open_section_in_ns(name, NULL, NULL);
}

// 将节名复制到路径栈，供以后生成单元格的完整名字。
void TableFormatter::open_section_in_ns(std::string_view name, const char *ns, const FormatterAttrs *attrs)
{
  m_section.push_back(std::string(name));
  // 增加打开层数，使本层字段开始带序号。
  m_section_open++;
}

// 退出一层前缀，调用方须保持开闭操作配对。
void TableFormatter::close_section()
{
  //
  // 计数先递减，空栈判断只保护后面的栈访问。
  m_section_open--;
  // 有节名时才可取出末项。
  if (m_section.size()) {
    // 清零的是节名对应的键，带路径的字段计数可能仍保留。
    m_section_cnt[m_section.back()] = 0;
    m_section.pop_back();
  }
}

// 根据传入名字决定沿用最后一行还是新建一行。
size_t TableFormatter::m_vec_index(std::string_view name)
{
  std::string key(name);

  // 非空时定位末行，空表则从下标零开始。
  size_t i = m_vec.size();
  if (i)
    i--;

  // make sure there are vectors to push back key/val pairs
  // 第一个字段到来时才分配首行。
  if (!m_vec.size())
    m_vec.resize(1);

  if (m_vec.size()) {
    // 当前行须已有单元格才能比较首列键。
    if (m_vec[i].size()) {
      // 比较保存的完整首列名与传入的原名，带前缀时两者可能不同。
      if (m_vec[i][0].first == key) {
        // start a new column if a key is repeated
        // 匹配时扩展外层行向量，下一项成为新行首列。
        m_vec.resize(m_vec.size() + 1);
        i++;
      }
    }
  }

  // 返回行下标供调用方追加名值对。
  return i;
}

// 将嵌套节名和出现次数编码进列名。
std::string TableFormatter::get_section_name(std::string_view name)
{
  std::string t_name{name};
  // 按入栈顺序逐个前插，最内层名字最终出现在最左侧。
  for (const auto &i : m_section) {
    t_name.insert(0, ":");
    t_name.insert(0, i);
  }
  // 只有层数非零时才给完整名字加方括号序号。
  if (m_section_open) {
    std::stringstream lss;
    lss << t_name;
    lss << "[";
    // 按尚未加下标的完整名字分别计数，首次使用零再递增。
    lss << m_section_cnt[t_name]++;
    lss << "]";
    return lss.str();
  } else {
    // 无打开层次时直接返回拼接结果。
    return t_name;
  }
}

// 将标量转换成文本并连同列名存入对应行。
template <class T>
void TableFormatter::add_value(std::string_view name, T val) {
  // 必须先收齐上一流字段，再判断当前字段是否另开一行。
  finish_pending_string();
  // 选行时使用原始字段名。
  size_t i = m_vec_index(name);
  // 共用双精度往返所需的有效位数，整数仍按整数写入。
  m_ss.precision(std::numeric_limits<double>::max_digits10);
  m_ss << val;

  // 入行时才展开节名并保存当前文本副本。
  m_vec[i].push_back(std::make_pair(get_section_name(name), m_ss.str()));
  // 清除共享流的状态和内容，避免下一字段继承前缀。
  m_ss.clear();
  m_ss.str("");
}

// 将空值保存为可显示的文本，表中不额外记录类型。
void TableFormatter::dump_null(std::string_view name)
{
  add_value(name, "null");
}

// 按无符号范围将计数转成单元格文本。
void TableFormatter::dump_unsigned(std::string_view name, uint64_t u)
{
  add_value(name, u);
}

// 保留整数符号后与其他字段共用选行规则。
void TableFormatter::dump_int(std::string_view name, int64_t s)
{
  add_value(name, s);
}

// 按标量路径设定浮点精度后存入当前行。
void TableFormatter::dump_float(std::string_view name, double d)
{
  add_value(name, d);
}

// 将字符串视图复制成独立单元格，刷新前无需保留源数据。
void TableFormatter::dump_string(std::string_view name, std::string_view s)
{
  // 先归入上一个延迟字段，保持调用顺序。
  finish_pending_string();
  // 原名决定行号，写入时才生成带层次的列名。
  size_t i = m_vec_index(name);
  m_ss << s;

  // 将名字和值一起保存，随后清空临时流。
  m_vec[i].push_back(std::make_pair(get_section_name(name), m_ss.str()));
  m_ss.clear();
  m_ss.str("");
}

// 把属性和字符串合成一个单元格，属性位于正文之前。
void TableFormatter::dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs)
{
  // 先排空待写流，防止其内容混入属性前缀。
  finish_pending_string();
  size_t i = m_vec_index(name);

  std::string attrs_str;
  // 拼出带前导空格的属性名值对。
  get_attrs_str(&attrs, attrs_str);
  m_ss << attrs_str << s;

  // 复制合并后的文本，再为下一字段清空流。
  m_vec[i].push_back(std::make_pair(get_section_name(name), m_ss.str()));
  m_ss.clear();
  m_ss.str("");
}

// 格式化单元格内容，可选命名空间作为值的前缀。
void TableFormatter::dump_format_va(std::string_view name,
				    const char *ns, bool quoted,
				    const char *fmt, va_list ap)
{
  // 复用临时流前完成上一项。
  finish_pending_string();
  auto buf = boost::container::small_vector<char, LARGE_SIZE>{
      LARGE_SIZE, boost::container::default_init};

  va_list ap_copy;
  // 使用参数副本探测长度，保留原列表应对截断。
  va_copy(ap_copy, ap);
  int len = vsnprintf(buf.data(), buf.size(), fmt, ap_copy);
  // 首轮结束后不再使用副本。
  va_end(ap_copy);

  // 返回长度达到缓冲大小时，还需为结尾零字节扩容。
  if (std::cmp_greater_equal(len, buf.size())) {
    // output was truncated, allocate a buffer large enough
    buf.resize(len + 1, boost::container::default_init);
    // 改用未经遍历的原列表生成完整文本。
    vsnprintf(buf.data(), buf.size(), fmt, ap); 
  }

  // 行号只受字段名影响，命名空间不参与选行。
  size_t i = m_vec_index(name);
  // 有命名空间时用点号连接前缀和值，忽略引号选项。
  if (ns) {
    m_ss << ns << "." << buf.data();
  } else {
    // 无前缀时按零结尾的字符串读取格式化结果。
    m_ss << buf.data();
  }

  // 将完整列名与拼好的值入行，随后重用共享流。
  m_vec[i].push_back(std::make_pair(get_section_name(name), m_ss.str()));
  m_ss.clear();
  m_ss.str("");
}

// 暂存字段名并将共享流借给调用方继续写入。
std::ostream& TableFormatter::dump_stream(std::string_view name)
{
  // 连续借流时先把上一字段转成普通字符串单元格。
  finish_pending_string();
  // we don't support this
  // 空名字等同于没有待写项，后续收尾依赖非空名字。
  m_pending_name = name;
  return m_ss;
}

// 最终宽度在刷新时才确定，返回零不能据此判定表为空。
int TableFormatter::get_len() const
{
  // we don't know the size until flush is called
  return 0;
}

// 表格只接收结构化字段，原始片段不会进入行缓冲。
void TableFormatter::write_raw_data(const char *data) {
  // not supported
}

// 将属性按出现顺序转换为单元格前缀。
void TableFormatter::get_attrs_str(const FormatterAttrs *attrs, std::string& attrs_str) const
{
  CachedStackStringStream css;

  // 每个属性独立添加前导空格及包围值的引号。
  for (const auto &p : attrs->attrs) {
    *css << " " << p.first << "=" << "\"" << p.second << "\"";
  }

  // 在归还线程缓存流之前复制拼接结果。
  attrs_str = css->strv();
}

// 将借出流积累的内容转换成一个普通字符串字段。
void TableFormatter::finish_pending_string()
{
  // 用非空字段名判断是否存在待完成的单元格。
  if (m_pending_name.length()) {
    // 先保存文本再清空共享流，避免再次写入时重复拼接。
    std::string ss = m_ss.str();
    m_ss.clear();
    m_ss.str("");
    // 保留字段名副本供重新进入字符串路径使用。
    std::string pending_name = m_pending_name;
    // 先撤销待写标记，防止下一行调用递归收尾。
    m_pending_name = "";
    // 重新按当前节路径选行和编号，借流后改变层次会影响列名。
    dump_string(pending_name.c_str(), ss);
  }
}

}
