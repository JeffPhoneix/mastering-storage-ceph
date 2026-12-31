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

#ifndef CEPH_CONFUTILS_H
#define CEPH_CONFUTILS_H

#include <deque>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "include/buffer_fwd.h"

/*
 * Ceph configuration file support.
 *
 * This class loads an INI-style configuration from a file or bufferlist, and
 * holds it in memory. In general, an INI configuration file is composed of
 * sections, which contain key/value pairs. You can put comments on the end of
 * lines by using either a hash mark (#) or the semicolon (;).
 *
 * You can get information out of ConfFile by calling get_key or by examining
 * individual sections.
 *
 * This class could be extended to support modifying configuration files and
 * writing them back out without too much difficulty. Currently, this is not
 * implemented, and the file is read-only.
 */
// 保存一个配置项的自有字符串，解析结束后不依赖输入缓冲区。
struct conf_line_t  {
  // 供语法规则先创建空属性，再填入解析结果。
  conf_line_t() = default;
  // 构造时统一键的拼写并去掉值两端的空白。
  conf_line_t(const std::string& key, const std::string& val);
  // 段内按键判等，值不同也会触发重复项替换。
  bool operator<(const conf_line_t& rhs) const;
  // 可与配置模式中使用下划线的选项名匹配。
  std::string key;
  // 保存文本值，具体类型和取值范围由配置消费者校验。
  std::string val;
};

std::ostream &operator<<(std::ostream& oss, const conf_line_t& line);

// 每个段以有序集合保存各键的最终值，原始行序不再保留。
class conf_section_t : public std::set<conf_line_t> {
public:
  // 默认段没有标题和配置项。
  conf_section_t() = default;
  // 按输入顺序折叠同段内的重复键。
  conf_section_t(const std::string& heading,
		 const std::vector<conf_line_t>& lines);
  // 标题用作外层映射的键，不套用选项名的空白转换。
  std::string heading;
  friend std::ostream& operator<<(std::ostream& os, const conf_section_t&);
};

// 按段名组织解析结果，段之间的查找优先级由调用方决定。
class ConfFile : public std::map<std::string, conf_section_t, std::less<>> {
  // 透明比较器允许用字符串视图直接定位段。
  using base_type = std::map<std::string, conf_section_t, std::less<>>;
public:
  // 空配置没有预建的全局段。
  ConfFile()
    : ConfFile{std::vector<conf_section_t>{}}
  {}
  // 语法接受的单条无段名赋值归到全局段。
  ConfFile(const conf_line_t& line)
    : ConfFile{{conf_section_t{"global", {line}}}}
  {}
  // 重复段逐键合并，后段未提及的旧键仍然存在。
  ConfFile(const std::vector<conf_section_t>& sections);
  // 先清空旧段，调用方须提供可写的错误流，失败返回负错误码。
  int parse_file(const std::string &fname, std::ostream *warnings);
  // 按缓冲区字节数同步解析，允许传空指针省略错误输出。
  int parse_bufferlist(ceph::bufferlist *bl, std::ostream *warnings);
  // 借用输入视图和必需的错误流，返回假时不能把对象当成有效解析结果。
  bool parse_buffer(std::string_view buf, std::ostream* warning);
  // 只查指定段，命中才写出值，缺段和缺键均返回负的 ENOENT。
  int read(std::string_view section, std::string_view key,
	   std::string &val) const;
  // 读写两侧共用同一规范形式，保留字母大小写。
  static std::string normalize_key_name(std::string_view key);
  // print warnings to os if any old-style section name is found
  //
  // consider a section name as old-style name if it starts with any of the
  // given prefixes, but does not follow with a "."
  // 按三字符实体前缀检查旧式段名，仅向流报告，不修改映射。
  void check_old_style_section_names(const std::vector<std::string>& prefixes,
				     std::ostream& os);

};

std::ostream &operator<<(std::ostream& oss, const ConfFile& cf);

#endif
