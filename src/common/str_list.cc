// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2010 Dreamhost
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/str_list.h"

using std::string;
using std::vector;
using std::list;
using ceph::for_each_substr;

// 用调用方指定的分隔字符集合拆分字符串，按出现顺序重建链表。
void get_str_list(const string& str, const char *delims, list<string>& str_list)
{
  // 清除上一轮结果，输入为空时也不保留旧项。
  str_list.clear();
  // 分词器跳过连续分隔符，只为非空片段调用一次回调。
  for_each_substr(str, delims, [&str_list] (auto token) {
      // 从借用范围复制字符串，链表元素不依赖输入存活。
      str_list.emplace_back(token.begin(), token.end());
    });
}

// 未指定分隔符时使用配置列表的默认字符集合。
void get_str_list(const string& str, list<string>& str_list)
{
  // 分号、逗号、等号、空格和制表符都能单独分隔，换行不在其中。
  const char *delims = ";,= \t";
  get_str_list(str, delims, str_list);
}

// 返回独立链表，复用输出参数版本的分词规则。
list<string> get_str_list(const string& str, const char *delims)
{
  list<string> result;
  // 将片段直接写入待返回的本地容器。
  get_str_list(str, delims, result);
  return result;
}

// 按视图给定的字节范围分词，逐项复制到向量。
void get_str_vec(std::string_view str, const char *delims, vector<string>& str_vec)
{
  // 先清空输出，因此输入视图不能依赖即将销毁的元素。
  str_vec.clear();
  // 仅分隔字符之间的非空范围会进入回调。
  for_each_substr(str, delims, [&str_vec] (auto token) {
      // 拷贝片段本身，不保留指向输入的迭代器。
      str_vec.emplace_back(token.begin(), token.end());
    });
}

// 默认向量入口使用与链表入口相同的分隔规则。
void get_str_vec(std::string_view str, vector<string>& str_vec)
{
  const char *delims = ";,= \t";
  // 委托显式分隔符版本重建输出，重复词仍按顺序保留。
  get_str_vec(str, delims, str_vec);
}

// 从借用视图构造拥有各词内容的新向量。
vector<string> get_str_vec(std::string_view str, const char *delims)
{
  vector<string> result;
  // 同步遍历全部非空片段，局部结果只在本次调用中被回调引用。
  for_each_substr(str, delims, [&result] (auto token) {
      // 按迭代器范围复制，片段内的零字节也能保留。
      result.emplace_back(token.begin(), token.end());
    });
  return result;
}
