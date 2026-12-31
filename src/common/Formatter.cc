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

#include "Formatter.h"
#include "JSONFormatter.h"
#include "HTMLFormatter.h"
#include "TableFormatter.h"
#include "XMLFormatter.h"
#include "common/escape.h"
#include "common/StackStringStream.h"
#include "include/buffer.h"

#include <fmt/format.h>
#include <algorithm>
#include <set>
#include <limits>

// -----------------------
namespace ceph {

// 按十进制位拆分无符号整数，避免浮点换算损失低位。
std::string
fixed_u_to_string(uint64_t num, int scale)
{
  // 第一条流保存完整数字，供两个子视图同时引用。
  CachedStackStringStream css;

  // 例如数值 7、三位小数先补成 0007，给整数部分留一位。
  css->fill('0');
  css->width(scale + 1);
  *css << num;
  // 以实际长度定位小数点，大数可以超过最小宽度。
  auto len = css->strv().size();

  // 另借一条流拼接，避免写入时使源视图失效。
  CachedStackStringStream css2;
  // 从右侧保留指定的位数，即使位数为零也会输出小数点。
  *css2 << css->strv().substr(0, len - scale)
        << "."
        << css->strv().substr(len - scale);
  // 在归还两条流之前复制结果。
  return css2->str();
}

// 分开处理符号和数字，避免负号占用补零宽度。
std::string
fixed_to_string(int64_t num, int scale)
{
  CachedStackStringStream css;

  // 取反要求绝对值可用原类型表示，最小负数不满足此前提。
  bool neg = num < 0;
  if (neg) num = -num;

  // 至少保留一位整数，其余空位在数字左侧补零。
  css->fill('0');
  css->width(scale + 1);
  *css << num;
  auto len = css->strv().size();

  // 在另一条流中先写符号再拼接整数和小数。
  CachedStackStringStream css2;
  *css2 << (neg ? "-" : "")
        << css->strv().substr(0, len - scale)
        << "."
        << css->strv().substr(len - scale);
  // 返回自有字符串，调用方不必持有临时流。
  return css2->str();
}

/*
 * FormatterAttrs(const char *attr, ...)
 *
 * Requires a list of attrs followed by NULL. The attrs should be char *
 * pairs, first one is the name, second one is the value. E.g.,
 *
 * FormatterAttrs("name1", "value1", "name2", "value2", NULL);
 */
// 将可变参数复制为有序属性对。
FormatterAttrs::FormatterAttrs(const char *attr, ...)
{
  const char *s = attr;
  va_list ap;
  va_start(ap, attr);
  // 首个名字来自固定参数，每轮先取与当前名字配对的值。
  do {
    const char *val = va_arg(ap, char *);
    // 缺值时停止，已配对的属性仍保留。
    if (!val)
      break;

    // 拷贝名字和值，允许调用方随后释放字符缓冲。
    attrs.emplace_back(s, val);
    // 下一个名字为空指针时不再读取对应值。
    s = va_arg(ap, char *);
  } while (s);
  // 结束本次参数遍历。
  va_end(ap);
}

// 基类默认丢弃二进制输入，需要派生类覆盖才能写入。
void Formatter::write_bin_data(const char*, int){}

// 按格式名创建独立实例，成功时由调用方接管。
Formatter *Formatter::create(std::string_view type,
			     std::string_view default_type,
			     std::string_view fallback)
{
  std::string_view mytype(type);
  // 只有空类型才使用默认值，未知的非空类型走回退分支。
  if (mytype.empty()) {
    mytype = default_type;
  }

  // 普通与美化版本共用编码器，构造参数控制缩进和换行。
  if (mytype == "json")
    return new JSONFormatter(false);
  else if (mytype == "json-pretty")
    return new JSONFormatter(true);
  else if (mytype == "xml")
    return new XMLFormatter(false);
  else if (mytype == "xml-pretty")
    return new XMLFormatter(true);
  // 表格的布尔参数切换键值模式，含义与美化开关不同。
  else if (mytype == "table")
    return new TableFormatter();
  else if (mytype == "table-kv")
    return new TableFormatter(true);
  // HTML 复用 XML 的节栈，另行生成状态标题和列表项。
  else if (mytype == "html")
    return new HTMLFormatter(false);
  else if (mytype == "html-pretty")
    return new HTMLFormatter(true);
  // 重试时清空默认值和回退值，防止反复递归。
  else if (fallback != "")
    return create(fallback, "", "");
  else
    // 仍未匹配时由调用方决定如何处理空指针。
    return (Formatter *) NULL;
}


// 将具体后端写入流的字节追加到已有缓冲链。
void Formatter::flush(bufferlist &bl)
{
  // 临时流只在本次同步调用期间借用。
  CachedStackStringStream css;
  // 通过虚函数让后端输出当前片段。
  flush(*css);
  // 按视图长度复制并保留内嵌零字节，随后即可归还流。
  bl.append(css->strv());
}

// 将普通格式串的结果作为字符串值交给后端。
void Formatter::dump_format(std::string_view name, const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  // 空指针表示无命名空间，真值要求 JSON 加引号并转义。
  dump_format_va(name, NULL, true, fmt, ap);
  // 返回后结束参数遍历，后端不能留待异步使用。
  va_end(ap);
}

// 将命名空间随格式化文本传给具体编码器。
void Formatter::dump_format_ns(std::string_view name, const char *ns, const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  // 保留字符串语义，允许 XML 在字段上写命名空间声明。
  dump_format_va(name, ns, true, fmt, ap);
  va_end(ap);

}

// 让调用方提供可直接作为字面量输出的内容。
void Formatter::dump_format_unquoted(std::string_view name, const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  // JSON 会原样写入结果，调用方须保证它是合法的值。
  dump_format_va(name, NULL, false, fmt, ap);
  va_end(ap);
}

}
