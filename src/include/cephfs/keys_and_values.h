// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <boost/spirit/include/qi.hpp>

#include <map>
#include <string>

// parse a map of keys/values.
namespace qi = boost::spirit::qi;

// 客户端检查布局中的数据池，MDS 解析布局和配额时也用这套键值语法。
template <typename Iterator>
struct keys_and_values
  : qi::grammar<Iterator, std::map<std::string, std::string>()>
{
    // 把整组属性作为入口，解析结果直接写入调用方的字符串映射。
    keys_and_values()
      : keys_and_values::base_type(query)
    {
      // 至少需要一对，相邻两对之间只匹配一个空格，调用方还要检查是否读到末尾。
      query =  pair >> *(qi::lit(' ') >> pair);
      // 等号两侧不自动跳过空白，键和值分别交给对应规则。
      pair  =  key >> '=' >> value;
      // 首字符限英文字母或下划线，后续才允许数字。
      key   =  qi::char_("a-zA-Z_") >> *qi::char_("a-zA-Z_0-9");
      // 值不能为空，数字转换和池名校验留给具体属性的处理函数。
      value = +qi::char_("a-zA-Z0-9-_.");
    }
  // 调用方按键遍历结果，不能依赖输入中的排列顺序。
  qi::rule<Iterator, std::map<std::string, std::string>()> query;
  // 每次成功匹配产生一个键值对，供外层规则插入映射。
  qi::rule<Iterator, std::pair<std::string, std::string>()> pair;
  // 两个分量都保留字符串形式，便于兼容数值和名称。
  qi::rule<Iterator, std::string()> key, value;
};
