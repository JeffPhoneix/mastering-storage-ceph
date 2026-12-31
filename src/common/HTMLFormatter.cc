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

#define LARGE_SIZE 1024

#include "HTMLFormatter.h"
#include "Formatter.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string>
#include <string.h>     // for strdup
#include <boost/container/small_vector.hpp>
#include <utility>  // for std::cmp_greater_equal

#include "common/escape.h"

// -----------------------
namespace ceph {

// 复用 XML 的输出缓冲与节栈，初始尚无响应状态说明。
HTMLFormatter::HTMLFormatter(bool pretty)
: XMLFormatter(pretty), m_status(0), m_status_name(NULL)
{
}

// 对象销毁时归还最后一次复制的状态说明。
HTMLFormatter::~HTMLFormatter()
{
  // 只有持有副本时才需要与复制操作配对释放。
  if (m_status_name) {
    free((void*)m_status_name);
    m_status_name = NULL;
  }
}

// 开始下一份响应前同时清理继承的文档状态和本地状态。
void HTMLFormatter::reset()
{
  // 丢弃尚未输出的标签、文本及待写流字段。
  XMLFormatter::reset();
  // 恢复未写头和零状态码，允许新响应重新生成标题。
  m_header_done = false;
  m_status = 0;
  // 释放旧说明后清空指针，防止析构时重复释放。
  if (m_status_name) {
    free((void*)m_status_name);
    m_status_name = NULL;
  }
}

// 保存生成响应标题所需的状态码和可选说明。
void HTMLFormatter::set_status(int status, const char* status_name)
{
  // 无论是否提供说明都更新数字状态码。
  m_status = status;
  // 空指针不会清除已有说明，复用时须留意旧文本。
  if (status_name) {
    // 替换非空说明前先释放上次持有的副本。
    if (m_status_name) {
      free((void*)m_status_name);
    }
    // 复制调用方的字符串以供稍后输出，分配失败时指针为空。
    m_status_name = strdup(status_name);
  }
};

// 用同一份状态文本生成文档标题和正文标题，并打开列表容器。
void HTMLFormatter::output_header() {
  // 分段刷新保留此标记，避免重复写入外层标签。
  if (!m_header_done) {
    m_header_done = true;
    char buf[16];
    // 将整数状态码转为十进制前缀。
    snprintf(buf, sizeof(buf), "%d", m_status);
    std::string status_line(buf);
    // 仅在持有说明时加入空格及说明正文。
    if (m_status_name) {
      status_line += " ";
      status_line += m_status_name;
    }
    // 外层元素经过基类开节，文档结束时可由继承的尾部逻辑依次关闭。
    open_object_section("html");
    print_spaces();
    // 状态行直接嵌入标题，未经过字段值的转义器。
    m_ss << "<head><title>" << status_line << "</title></head>";
    if (m_pretty)
      m_ss << "\n";
    // 正文与外层文档保持打开，供后续列表项使用。
    open_object_section("body");
    print_spaces();
    m_ss << "<h1>" << status_line << "</h1>";
    if (m_pretty)
      m_ss << "\n";
    // 将列表也登记在节栈内，最终先于正文关闭。
    open_object_section("ul");
  }
}

// 统一写入一个列表项，字符串参数需要提前包装转义器。
template <typename T>
void HTMLFormatter::dump_template(std::string_view name, T arg)
{
  // 通过基类结束上一项的流内容，再定位本项缩进。
  print_spaces();
  // 名字直接作为标签内文本，值按传入类型插入。
  m_ss << "<li>" << name << ": " << arg << "</li>";
  if (m_pretty)
    m_ss << "\n";
}

// 保持无符号计数范围并复用列表项布局。
void HTMLFormatter::dump_unsigned(std::string_view name, uint64_t u)
{
  dump_template(name, u);
}

// 由输出流在列表项中保留整数符号。
void HTMLFormatter::dump_int(std::string_view name, int64_t u)
{
  dump_template(name, u);
}

// 使用当前流精度插入浮点数，不经过 XML 数值模板。
void HTMLFormatter::dump_float(std::string_view name, double d)
{
  dump_template(name, d);
}

// 先为字符串值选用转义器，再交给通用列表项模板。
void HTMLFormatter::dump_string(std::string_view name, std::string_view s)
{
  dump_template(name, xml_stream_escaper(s));
}

// 在列表项内容中将属性文本追加到字段值之后。
void HTMLFormatter::dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs)
{
  std::string e(name);
  std::string attrs_str;
  // 沿用基类名值拼接规则，不将这些属性附到开始标签上。
  get_attrs_str(&attrs, attrs_str);
  print_spaces();
  // 值经过转义，附加的属性文本直接插入。
  m_ss << "<li>" << e << ": " << xml_stream_escaper(s) << attrs_str << "</li>";
  if (m_pretty)
    m_ss << "\n";
}

// 立即输出列表项前缀，把正文留给调用方分次写入。
std::ostream& HTMLFormatter::dump_stream(std::string_view name)
{
  // 先结束上个待写项，避免新前缀落进旧正文。
  print_spaces();
  // 基类收尾时需要关闭列表项，因此保存标签名而非字段名。
  m_pending_string_name = "li";
  m_ss << "<li>" << name << ": ";
  // 基类在下次收尾时统一转义暂存流内容。
  return m_pending_string;
}

// 把格式串的结果作为列表正文，命名空间仅修饰列表项。
void HTMLFormatter::dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap)
{
  // 先尝试在内置的 1024 字节缓冲中生成文本。
  auto buf = boost::container::small_vector<char, LARGE_SIZE>{
      LARGE_SIZE, boost::container::default_init};

  va_list ap_copy;
  // 保存参数副本，首次格式化实际消耗的是原列表。
  va_copy(ap_copy, ap);
  // 返回值转为无符号长度，负错误码不会作为负数保留。
  size_t len = vsnprintf(buf.data(), buf.size(), fmt, ap);
  // 此处已结束副本的有效期，后面的扩容路径仍引用该副本。
  va_end(ap_copy);

  // 长度不含终止符，达到容量就需要更多空间。
  if(std::cmp_greater_equal(len, buf.size())){
    buf.resize(len + 1, boost::container::default_init);
    // 重写使用的是已结束遍历的参数副本，长文本结果不能据此保证。
    vsnprintf(buf.data(), buf.size(), fmt, ap_copy);
  }

  std::string e(name);
  // 写入新列表项之前先完成上一个流字段。
  print_spaces();
  // 提供命名空间时在列表项上声明，正文仍按指定长度转义。
  if (ns) {
    m_ss << "<li xmlns=\"" << ns << "\">" << e << ": "
	 << xml_stream_escaper(std::string_view(buf.data(), len)) << "</li>";
  } else {
    // 无命名空间时直接输出字段名和转义后的值。
    m_ss << "<li>" << e << ": "
	 << xml_stream_escaper(std::string_view(buf.data(), len)) << "</li>";
  }

  if (m_pretty)
    m_ss << "\n";
}

} // namespace ceph
