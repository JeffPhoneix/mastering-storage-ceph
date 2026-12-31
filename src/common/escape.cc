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

#include "common/escape.h"

#include <stdio.h>
#include <string.h>
#include <iomanip>
#include <boost/optional.hpp>

/*
 * Some functions for escaping RGW responses
 */

/* Static string length */
#define SSTRL(x) ((sizeof(x)/sizeof(x[0])) - 1)

#define LESS_THAN_XESCAPE		"&lt;"
#define AMPERSAND_XESCAPE		"&amp;"
#define GREATER_THAN_XESCAPE		"&gt;"
#define SGL_QUOTE_XESCAPE		"&apos;"
#define DBL_QUOTE_XESCAPE		"&quot;"

// 预计算 XML 属性所需字节数，分支须与实际写入保持一致。
size_t escape_xml_attr_len(const char *buf)
{
	const char *b;
	size_t ret = 0;
	// 按零结尾串扫描，内嵌零之后的输入不计入容量。
	for (b = buf; *b; ++b) {
		unsigned char c = *b;
		// 五种保留字符分别累加实体正文长度，实体自身的终止符不占位。
		switch (c) {
		case '<':
			ret += SSTRL(LESS_THAN_XESCAPE);
			break;
		case '&':
			ret += SSTRL(AMPERSAND_XESCAPE);
			break;
		case '>':
			ret += SSTRL(GREATER_THAN_XESCAPE);
			break;
		// 两种引号都可能用作属性边界，分别计入对应实体。
		case '\'':
			ret += SSTRL(SGL_QUOTE_XESCAPE);
			break;
		case '"':
			ret += SSTRL(DBL_QUOTE_XESCAPE);
			break;
		default:
			// Escape control characters.
			// 保留制表和换行，回车等其余低位控制字符及 DEL 需要数字引用。
			if (((c < 0x20) && (c != 0x09) && (c != 0x0a)) ||
				    (c == 0x7f)) {
				// 两位十六进制数字连同前缀和分号共六个字节。
				ret += 6;
			}
			else {
				// 普通字节原样复制，多字节字符按各自字节累计。
				ret++;
			}
		}
	}
	// leave room for null terminator
	// 只有整段结果末尾需要一个零字节。
	ret++;
	return ret;
}

// 按预估容量写入调用方缓冲，函数本身不接收容量参数。
void escape_xml_attr(const char *buf, char *out)
{
	char *o = out;
	const char *b;
	// 输出游标按实体长度前进，输入每轮只消费一个字节。
	for (b = buf; *b; ++b) {
		unsigned char c = *b;
		switch (c) {
		// 左尖括号写成实体，避免被当作标签起点。
		case '<':
			memcpy(o, LESS_THAN_XESCAPE, SSTRL(LESS_THAN_XESCAPE));
			o += SSTRL(LESS_THAN_XESCAPE);
			break;
		// 原始与号必须转义，避免和后续文本组成实体。
		case '&':
			memcpy(o, AMPERSAND_XESCAPE, SSTRL(AMPERSAND_XESCAPE));
			o += SSTRL(AMPERSAND_XESCAPE);
			break;
		// 右尖括号与计长阶段使用相同的实体常量。
		case '>':
			memcpy(o, GREATER_THAN_XESCAPE, SSTRL(GREATER_THAN_XESCAPE));
			o += SSTRL(GREATER_THAN_XESCAPE);
			break;
		// 单引号写成实体，避免提前结束单引号属性。
		case '\'':
			memcpy(o, SGL_QUOTE_XESCAPE, SSTRL(SGL_QUOTE_XESCAPE));
			o += SSTRL(SGL_QUOTE_XESCAPE);
			break;
		// 双引号属性也需要保护对应的定界符。
		case '"':
			memcpy(o, DBL_QUOTE_XESCAPE, SSTRL(DBL_QUOTE_XESCAPE));
			o += SSTRL(DBL_QUOTE_XESCAPE);
			break;
		default:
			// Escape control characters.
			// 控制字符集合要与计长分支完全一致。
			if (((c < 0x20) && (c != 0x09) && (c != 0x0a)) ||
				    (c == 0x7f)) {
				// 临时写入六字节引用和一个零，下一次从这个零的位置接着写。
				snprintf(o, 7, "&#x%02x;", c);
				o += 6;
			}
			else {
				// 其他字节保持原值，不在此处验证字符编码。
				*o++ = c;
			}
			break;
		}
	}
	// null terminator
	// 即使输入为空也要交付一个已终止的串。
	*o = '\0';
}

// applies hex formatting on construction, restores on destruction
// 按作用域保存并恢复流的进制与填充设置。
struct hex_formatter {
  // 借用调用方的流，转义完成后仍要继续写其他字段。
  std::ostream& out;
  // 保存改成补零之前的填充字符。
  const char old_fill;
  // 保存切换进制前的格式标志。
  const std::ostream::fmtflags old_flags;

  // 设置函数返回旧状态，构造时一次完成保存与切换。
  explicit hex_formatter(std::ostream& out)
    : out(out),
      old_fill(out.fill('0')),
      old_flags(out.setf(out.hex, out.basefield))
  {}
  // 正常返回或异常展开时恢复原配置，避免影响后续数字。
  ~hex_formatter() {
    out.fill(old_fill);
    out.flags(old_flags);
  }
};

// 将 XML 视图逐字节写入原流，不建立完整中间字符串。
std::ostream& operator<<(std::ostream& out, const xml_stream_escaper& e)
{
  // 只有遇到需要数字引用的字节才改变流格式。
  boost::optional<hex_formatter> fmt;

  // 按视图长度遍历，零字节也会进入控制字符分支。
  for (unsigned char c : e.str) {
    // 标签分隔符、与号和两种引号直接写出命名实体。
    switch (c) {
    case '<':
      out << LESS_THAN_XESCAPE;
      break;
    case '&':
      out << AMPERSAND_XESCAPE;
      break;
    case '>':
      out << GREATER_THAN_XESCAPE;
      break;
    case '\'':
      out << SGL_QUOTE_XESCAPE;
      break;
    case '"':
      out << DBL_QUOTE_XESCAPE;
      break;
    default:
      // Escape control characters.
      // 制表和换行保留，其他低位控制字符及 DEL 改用数字引用。
      if (((c < 0x20) && (c != 0x09) && (c != 0x0a)) || (c == 0x7f)) {
        // 本次写出只在第一次使用时保存原格式。
        if (!fmt) {
          fmt.emplace(out); // enable hex formatting
        }
        // 转为整数以输出数值，每次插入前重新指定最小位宽。
        out << "&#x" << std::setw(2) << static_cast<unsigned int>(c) << ';';
      } else {
        // 普通字节直接送入流，保持原多字节序列。
        out << c;
      }
      break;
    }
  }
  return out;
}

#define DBL_QUOTE_JESCAPE "\\\""
#define BACKSLASH_JESCAPE "\\\\"
#define TAB_JESCAPE "\\t"
#define NEWLINE_JESCAPE "\\n"

// 计算 JSON 字符串内容所需容量，不含外围引号。
size_t escape_json_attr_len(const char *buf, size_t src_len)
{
	const char *b;
	size_t i, ret = 0;
	// 扫描指定字节数，零字节按控制字符计长。
	for (i = 0, b = buf; i < src_len; ++i, ++b) {
		unsigned char c = *b;
		// 双引号、反斜杠、制表和换行都有两字节短转义。
		switch (c) {
		case '"':
			ret += SSTRL(DBL_QUOTE_JESCAPE);
			break;
		case '\\':
			ret += SSTRL(BACKSLASH_JESCAPE);
			break;
		case '\t':
			ret += SSTRL(TAB_JESCAPE);
			break;
		case '\n':
			ret += SSTRL(NEWLINE_JESCAPE);
			break;
		default:
			// Escape control characters.
			// 剩余低位控制字符及 DEL 需要反斜杠、字母和四位十六进制数。
			if ((c < 0x20) || (c == 0x7f)) {
				ret += 6;
			}
			else {
				// 普通字节无需扩展，直接计入一个输出位置。
				ret++;
			}
		}
	}
	// leave room for null terminator
	// 调用方分配的总长度还包含末尾零字节。
	ret++;
	return ret;
}

// 写入与计长规则一致的 JSON 内容，输出空间由调用方提供。
void escape_json_attr(const char *buf, size_t src_len, char *out)
{
	char *o = out;
	const char *b;
	size_t i;
	// 输入按长度计数，输出位置随转义后的字节数移动。
	for (i = 0, b = buf; i < src_len; ++i, ++b) {
		unsigned char c = *b;
		switch (c) {
		// 双引号加反斜杠，避免结束外层字符串。
		case '"':
			// cppcheck-suppress invalidFunctionArg
			memcpy(o, DBL_QUOTE_JESCAPE, SSTRL(DBL_QUOTE_JESCAPE));
			o += SSTRL(DBL_QUOTE_JESCAPE);
			break;
		// 原有反斜杠也要转义，避免改变下一个字符的含义。
		case '\\':
			// cppcheck-suppress invalidFunctionArg
			memcpy(o, BACKSLASH_JESCAPE, SSTRL(BACKSLASH_JESCAPE));
			o += SSTRL(BACKSLASH_JESCAPE);
			break;
		// 制表符用短转义替代原始控制字节。
		case '\t':
			// cppcheck-suppress invalidFunctionArg
			memcpy(o, TAB_JESCAPE, SSTRL(TAB_JESCAPE));
			o += SSTRL(TAB_JESCAPE);
			break;
		// 换行写成两个可见字节，保持字符串处于同一行。
		case '\n':
			// cppcheck-suppress invalidFunctionArg
			memcpy(o, NEWLINE_JESCAPE, SSTRL(NEWLINE_JESCAPE));
			o += SSTRL(NEWLINE_JESCAPE);
			break;
		default:
			// Escape control characters.
			// 内嵌零也进入四位十六进制转义分支。
			if ((c < 0x20) || (c == 0x7f)) {
				// 七字节空间包含临时终止符，实际游标只推进六字节。
				snprintf(o, 7, "\\u%04x", c);
				o += 6;
			}
			else {
				// 其余字节原样写入，不做 UTF-8 合法性检查。
				*o++ = c;
			}
			break;
		}
	}
	// null terminator
	// 将最后一个位置留给输出串的终止符。
	*o = '\0';
}

// 向 JSON 格式化器的流写入字符串正文，由外层添加双引号。
std::ostream& operator<<(std::ostream& out, const json_stream_escaper& e)
{
  // 延迟构造格式守卫，纯文本路径无需修改流状态。
  boost::optional<hex_formatter> fmt;

  // 视图的长度界定输入，内嵌零不会提前终止。
  for (unsigned char c : e.str) {
    // 优先使用短转义，保持与缓冲写入路径相同的字符选择。
    switch (c) {
    case '"':
      out << DBL_QUOTE_JESCAPE;
      break;
    case '\\':
      out << BACKSLASH_JESCAPE;
      break;
    case '\t':
      out << TAB_JESCAPE;
      break;
    case '\n':
      out << NEWLINE_JESCAPE;
      break;
    default:
      // Escape control characters.
      // 其余控制字节和 DEL 改写为四位十六进制形式。
      if ((c < 0x20) || (c == 0x7f)) {
        // 首次需要补零时启用十六进制，后续控制字节复用该设置。
        if (!fmt) {
          fmt.emplace(out); // enable hex formatting
        }
        // 每次重新设置宽度，转为整数避免按单个字符插入。
        out << "\\u" << std::setw(4) << static_cast<unsigned int>(c);
      } else {
        // 未命中的字节直接输出，不额外添加字符串终止符。
        out << c;
      }
      break;
    }
  }
  return out;
}
