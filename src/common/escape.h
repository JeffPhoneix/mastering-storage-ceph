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

#ifndef CEPH_RGW_ESCAPE_H
#define CEPH_RGW_ESCAPE_H

#include <ostream>
#include <string_view>

/* Returns the length of a buffer that would be needed to escape 'buf'
 * as an XML attribute
 */
// 输入在首个零字节结束，返回容量包含输出末尾的零字节。
size_t escape_xml_attr_len(const char *buf);

/* Escapes 'buf' as an XML attribute. Assumes that 'out' is at least long
 * enough to fit the output. You can find out the required length by calling
 * escape_xml_attr_len first.
 */
// 调用方按同一输入预分配可写空间，函数只写转义内容和终止符。
void escape_xml_attr(const char *buf, char *out);

/* Returns the length of a buffer that would be needed to escape 'buf'
 * as an JSON attribute
 */
// 按指定字节数计入内嵌零的转义开销，并为输出终止符另留一字节。
size_t escape_json_attr_len(const char *buf, size_t src_len);

/* Escapes 'buf' as an JSON attribute. Assumes that 'out' is at least long
 * enough to fit the output. You can find out the required length by calling
 * escape_json_attr_len first.
 */
// 使用与计长时相同的输入范围，外围 JSON 引号由调用方添加。
void escape_json_attr(const char *buf, size_t src_len, char *out);

/* Note: we escape control characters. Although the XML spec doesn't actually
 * require this, Amazon does it in their XML responses.
 */

// stream output operators that write escaped text without making a copy
// usage:
//   std::string xml_input = ...;
//   std::cout << xml_stream_escaper(xml_input) << std::endl;

// 把 XML 转义推迟到插入输出流时执行。
struct xml_stream_escaper {
  // 只借用原始字节，输出完成前源存储必须有效。
  std::string_view str;
  // 保留完整长度，内嵌零也会送去转义。
  xml_stream_escaper(std::string_view str) : str(str.data(), str.size()) {}
};
// 写入实体后返回原流，调用方可继续拼接标签。
std::ostream& operator<<(std::ostream& out, const xml_stream_escaper& e);

// JSON 格式化器用此包装写出引号之间的内容。
struct json_stream_escaper {
  // 视图不拥有字节，不能比源字符串活得更久。
  std::string_view str;
  // 构造时仅记录范围，实际写出时才扫描控制字符。
  json_stream_escaper(std::string_view str) : str(str.data(), str.size()) {}
};
// 只写转义后的内容，不在流中追加终止符。
std::ostream& operator<<(std::ostream& out, const json_stream_escaper& e);

#endif
