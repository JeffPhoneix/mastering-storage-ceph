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

#include "XMLFormatter.h"
#include "common/escape.h"
#include "common/StackStringStream.h"
#include "include/ceph_assert.h"

#include <boost/container/small_vector.hpp>

#include <algorithm>
#include <limits>
#include <utility>

#define LARGE_SIZE 1024

namespace ceph {

// 文档头声明版本和字符编码，写入时不执行字符集转换。
const char *XMLFormatter::XML_1_DTD =
  "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";

// 固定本实例的排版和元素名转换选项。
XMLFormatter::XMLFormatter(bool pretty, bool lowercased, bool underscored)
: m_pretty(pretty),
  m_lowercased(lowercased),
  m_underscored(underscored)
{
  // 初始化空文档状态，使首次请求文档头时可以写入声明。
  reset();
}

// 交付当前 XML 片段，未闭合的元素仍可在后续片段中续写。
void XMLFormatter::flush(std::ostream& os)
{
  // 先补齐流字段的文本和闭标签，避免拆散单个字段。
  finish_pending_string();
  // 保存本次文本副本，用同一份内容判断是否需要换行。
  std::string m_ss_str = m_ss.str();
  os << m_ss_str;
  /* There is a small catch here. If the rest of the formatter had NO output,
   * we should NOT output a newline. This primarily triggers on HTTP redirects */
  // 美化模式只为非空片段追加换行。
  if (m_pretty && !m_ss_str.empty())
    os << "\n";
  // 显式换行选项也能使空片段输出换行符。
  else if (m_line_break_enabled)
    os << "\n";
  // 只清除主流状态和内容，保留节栈与文档头标志。
  m_ss.clear();
  m_ss.str("");
}

// 丢弃当前文档的缓冲和层次，保留构造时的命名选项。
void XMLFormatter::reset()
{
  // 清除主流错误状态并移除已编码文本。
  m_ss.clear();
  m_ss.str("");
  // 同时抛弃尚未转义的流字段内容。
  m_pending_string.clear();
  m_pending_string.str("");
  // 丢弃所有未闭合标签及待写字段名。
  m_sections.clear();
  m_pending_string_name.clear();
  // 下一个文档可以重新输出声明。
  m_header_done = false;
}

// 同一文档的多次开头请求只生成一次声明。
void XMLFormatter::output_header()
{
  // 中途刷新不会清除此标志，避免声明出现在后续片段中。
  if(!m_header_done) {
    m_header_done = true;
    // 声明本身是标记，须绕过正文转义。
    write_raw_data(XMLFormatter::XML_1_DTD);
    if (m_pretty)
      m_ss << "\n";
  }
}

// 将未配平的容器从内向外依次闭合。
void XMLFormatter::output_footer()
{
  // 每次闭节弹出栈尾，已经闭合的文档不会再产生标签。
  while(!m_sections.empty()) {
    close_section();
  }
}

// 用无属性且无命名空间的元素包裹对象字段。
void XMLFormatter::open_object_section(std::string_view name)
{
  open_section_in_ns(name, NULL, NULL);
}

// 在对象开始标签中加入调用方提供的属性。
void XMLFormatter::open_object_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
{
  open_section_in_ns(name, NULL, &attrs);
}

// 为对象及其后代声明默认命名空间。
void XMLFormatter::open_object_section_in_ns(std::string_view name, const char *ns)
{
  open_section_in_ns(name, ns, NULL);
}

// XML 数组用容器元素包裹各项，与对象共用标签逻辑。
void XMLFormatter::open_array_section(std::string_view name)
{
  open_section_in_ns(name, NULL, NULL);
}

// 将数组属性写在外层元素上，内部各项单独输出。
void XMLFormatter::open_array_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
{
  open_section_in_ns(name, NULL, &attrs);
}

// 将命名空间应用到整个数组容器。
void XMLFormatter::open_array_section_in_ns(std::string_view name, const char *ns)
{
  open_section_in_ns(name, ns, NULL);
}

// 复制名字后逐字符转换，避免修改调用方的视图。
std::string XMLFormatter::get_xml_name(std::string_view name) const
{
  std::string e(name);
  // 开闭标签使用同一套空格替换和大小写规则。
  std::transform(e.begin(), e.end(), e.begin(),
      [this](char c) { return this->to_lower_underscore(c); });
  return e;
}

// 结束当前容器，恢复父元素的缩进深度。
void XMLFormatter::close_section()
{
  // 空栈意味着闭节没有匹配的开始标签。
  ceph_assert(!m_sections.empty());
  // 最后一个流字段必须先在当前元素内部结束。
  finish_pending_string();

  // 栈中保存原名，弹出前按开节时的规则重建标签名。
  auto section = get_xml_name(m_sections.back());
  // 先弹栈再缩进，使闭标签与开始标签处于同一深度。
  m_sections.pop_back();
  print_spaces();
  m_ss << "</" << section << ">";
  if (m_pretty)
    m_ss << "\n";
}

// 将标量直接写入同名起止标签之间。
template <class T>
void XMLFormatter::add_value(std::string_view name, T val)
{
  // 只转换一次名字，供首尾标签共用。
  auto e = get_xml_name(name);
  // 先收齐上一字段，再按层次缩进。
  print_spaces();
  // 根据数值类型设置精度，双精度数保留往返所需的有效位。
  m_ss.precision(std::numeric_limits<T>::max_digits10);
  m_ss << "<" << e << ">" << val << "</" << e << ">";
  if (m_pretty)
    m_ss << "\n";
}

// 用带空值标记的自闭合元素区分空值和空文本。
void XMLFormatter::dump_null(std::string_view name)
{
  // 开始新元素前结束可能待写的流字段。
  print_spaces();
  m_ss << "<" << get_xml_name(name) << " xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:nil=\"true\" />";
  if (m_pretty)
    m_ss << "\n";
}

// 保持无符号类型，完整输出非负计数。
void XMLFormatter::dump_unsigned(std::string_view name, uint64_t u)
{
  add_value(name, u);
}

// 让数值流保留负数的符号。
void XMLFormatter::dump_int(std::string_view name, int64_t s)
{
  add_value(name, s);
}

// 双精度值直接使用流表示，此处没有 JSON 的非有限值替换。
void XMLFormatter::dump_float(std::string_view name, double d)
{
  add_value(name, d);
}

// 将文本作为元素内容转义，防止正文被解析成标签。
void XMLFormatter::dump_string(std::string_view name, std::string_view s)
{
  auto e = get_xml_name(name);
  // 在本字段之前完成上一个流字段。
  print_spaces();
  // 只对正文执行转义，元素名来自独立的名字转换。
  m_ss << "<" << e << ">" << xml_stream_escaper(s) << "</" << e << ">";
  if (m_pretty)
    m_ss << "\n";
}

// 将属性放入开始标签，正文仍按普通文本处理。
void XMLFormatter::dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs)
{
  auto e = get_xml_name(name);
  std::string attrs_str;
  // 先拼出包含前导空格的属性串，空列表不会增加内容。
  get_attrs_str(&attrs, attrs_str);
  print_spaces();
  // 属性串直接嵌入标签，正文单独经过转义器。
  m_ss << "<" << e << attrs_str << ">" << xml_stream_escaper(s) << "</" << e << ">";
  if (m_pretty)
    m_ss << "\n";
}

// 先写开始标签，借出暂存流收集尚未转义的文本。
std::ostream& XMLFormatter::dump_stream(std::string_view name)
{
  // 再次借流前须结束上一字段，防止覆盖其名字。
  print_spaces();
  // 此路径直接使用原名，空名会与无待写字段的标记冲突。
  m_pending_string_name = name;
  m_ss << "<" << m_pending_string_name << ">";
  // 返回成员流，下一字段、闭节或刷新时才写入正文。
  return m_pending_string;
}

// 将格式化结果作为元素文本，是否加引号不改变 XML 转义。
void XMLFormatter::dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap)
{
  // 首次尝试使用内置的 1024 字节字符区。
  auto buf = boost::container::small_vector<char, LARGE_SIZE>{
      LARGE_SIZE, boost::container::default_init};

  va_list ap_copy;
  // 首轮使用参数副本，为长文本保留完整的原参数列表。
  va_copy(ap_copy, ap);
  int len = vsnprintf(buf.data(), buf.size(), fmt, ap_copy);
  // 首次调用后立即结束副本的遍历。
  va_end(ap_copy);

  // 返回长度不含终止符，达到容量即须重写，此处未单独处理负返回值。
  if (std::cmp_greater_equal(len, buf.size())) {
    // output was truncated, allocate a buffer large enough
    // 多留一字节存放末尾零，再用原参数重新格式化。
    buf.resize(len + 1, boost::container::default_init);
    vsnprintf(buf.data(), buf.size(), fmt, ap);
  }

  // 将字段名转换为首尾共用的元素名。
  auto e = get_xml_name(name);

  // 进入新字段前结束暂存文本并计算缩进。
  print_spaces();
  // 命名空间存在时附加默认声明，正文按返回长度构造视图并转义。
  if (ns) {
    m_ss << "<" << e << " xmlns=\"" << ns << "\">" << xml_stream_escaper(std::string_view(buf.data(), len)) << "</" << e << ">";
  } else {
    // 无命名空间时省略声明，仍按显式长度读取正文。
    m_ss << "<" << e << ">" << xml_stream_escaper(std::string_view(buf.data(), len)) << "</" << e << ">";
  }

  if (m_pretty)
    m_ss << "\n";
}

// 统计主流已有字节，尚未合并的正文和刷新附加的换行不在内。
int XMLFormatter::get_len() const
{
  return m_ss.str().size();
}

// 原样追加以零结尾的片段，不调整节栈。
void XMLFormatter::write_raw_data(const char *data)
{
  m_ss << data;
}

// 绕过文本插入运算符，按指定字节数写入含零数据。
void XMLFormatter::write_bin_data(const char* buff, int buf_len)
{
  std::stringbuf *pbuf = m_ss.rdbuf();
  // 直接写底层缓冲，此处未检查实际写入字节数。
  pbuf->sputn(buff, buf_len);
  // 调整的是读位置，参数相对流起点，并非累加写入量。
  m_ss.seekg(buf_len);
}

// 按传入顺序把属性拼成可附加到开始标签的文本。
void XMLFormatter::get_attrs_str(const FormatterAttrs *attrs, std::string& attrs_str) const
{
  CachedStackStringStream css;

  // 每对属性自带前导空格，名字和值均原样插入。
  for (const auto &p : attrs->attrs) {
    *css << " " << p.first << "=" << "\"" << p.second << "\"";
  }

  // 在临时流归还前将视图内容复制到输出字符串。
  attrs_str = css->strv();
}

// 统一生成容器开始标签并记住闭节所需的原名。
void XMLFormatter::open_section_in_ns(std::string_view name, const char *ns, const FormatterAttrs *attrs)
{
  // 在改变深度前按父层缩进，并结束上一流字段。
  print_spaces();
  std::string attrs_str;

  // 只有提供了属性对象才遍历名值对。
  if (attrs) {
    get_attrs_str(attrs, attrs_str);
  }

  // 与闭节共用同一个名字转换函数。
  auto e = get_xml_name(name);

  // 非空指针表示需要声明默认命名空间。
  if (ns) {
    m_ss << "<" << e << attrs_str << " xmlns=\"" << ns << "\">";
  } else {
    // 无声明时仍保留已拼好的属性。
    m_ss << "<" << e << attrs_str << ">";
  }
  if (m_pretty)
    m_ss << "\n";
  // 开始标签写完再压入名字副本，使后续字段深一层。
  m_sections.push_back(std::string(name));
}

// 把暂存流补成完整元素，供 XML 字段与 HTML 列表项共用。
void XMLFormatter::finish_pending_string()
{
  // 非空标签名表示开始标签已写出，即使内容为空也须闭合。
  if (!m_pending_string_name.empty()) {
    // 对累计的整段文本转义一次，再使用保存的标签名收尾。
    m_ss << xml_stream_escaper(m_pending_string.str())
      << "</" << m_pending_string_name << ">";
    // 清除待写标记和文本，重复刷新不会再输出该字段。
    m_pending_string_name.clear();
    m_pending_string.str(std::string());
    if (m_pretty) {
      m_ss << "\n";
    }
  }
}

// 在新标签前结束待写内容，并按当前深度插入空格。
void XMLFormatter::print_spaces()
{
  // 紧凑模式也要收尾，不能把这一步放进美化分支。
  finish_pending_string();
  if (m_pretty) {
    // 每个尚未关闭的容器贡献一个空格。
    std::string spaces(m_sections.size(), ' ');
    m_ss << spaces;
  }
}

// 按构造选项转换单个标签名字符。
char XMLFormatter::to_lower_underscore(char c) const
{
  // 启用下划线选项时优先替换空格。
  if (m_underscored && c == ' ') {
      return '_';
  // 其余字符只在开启小写转换时改变大小写。
  } else if (m_lowercased) {
    return std::tolower(c);
  }
  // 两条规则都未命中时保留原字符。
  return c;
}

}
