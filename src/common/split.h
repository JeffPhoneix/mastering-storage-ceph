// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <string_view>

namespace ceph {

// a forward iterator over the parts of a split string
// 按需在原串中定位非空片段，迭代器不拥有字符存储。
class spliterator {
  // 原串必须在迭代及使用切片期间保持有效。
  std::string_view str; // full string
  // 每个字符都能单独分隔字段，分隔符集合也按视图借用。
  std::string_view delims; // delimiters

  using size_type = std::string_view::size_type;
  // 当前片段在原串中的起始字节偏移，耗尽时为无效位置。
  size_type pos = 0; // start position of current part
  // 解引用返回此成员的引用，递增会改写它。
  std::string_view part; // view of current part

  // return the next part after the given position
  // 从上一段末尾寻找下一段，不为连续分隔符产生空项。
  std::string_view next(size_type end) {
    // 跳过起始位置处的所有分隔字符。
    pos = str.find_first_not_of(delims, end);
    // 余下全是分隔符或已到末尾时返回与结束迭代器相同的空视图。
    if (pos == str.npos) {
      return {};
    }
    // 未找到下一个分隔符时，子串操作会将长度截到原串末尾。
    return str.substr(pos, str.find_first_of(delims, pos) - pos);
  }
 public:
  // types required by std::iterator_traits
  using difference_type = int;
  using value_type = std::string_view;
  using pointer = const value_type*;
  using reference = const value_type&;
  using iterator_category = std::forward_iterator_tag;

  // 默认片段为空，用作范围结束标记。
  spliterator() = default;

  // 构造时就定位首段，使空输入的起点直接等于终点。
  spliterator(std::string_view str, std::string_view delims)
    : str(str), delims(delims), pos(0), part(next(0))
  {}

  // 前置递增从当前片段尾后继续，返回更新后的迭代器。
  spliterator& operator++() {
    part = next(pos + part.size());
    return *this;
  }
  // 后置递增先保存旧片段位置，推进自身后返回副本。
  spliterator operator++(int) {
    spliterator tmp = *this;
    part = next(pos + part.size());
    return tmp;
  }

  // 引用指向迭代器内部，需跨步保存时应复制视图。
  reference operator*() const { return part; }
  // 返回视图成员的地址以便访问其长度等信息。
  pointer operator->() const { return &part; }

  // 按起始地址和长度比较位置，内容相同的不同片段仍可区分。
  friend bool operator==(const spliterator& lhs, const spliterator& rhs) {
    return lhs.part.data() == rhs.part.data()
        && lhs.part.size() == rhs.part.size();
  }
  // 地址或跨度不同就还未到达指定位置。
  friend bool operator!=(const spliterator& lhs, const spliterator& rhs) {
    return lhs.part.data() != rhs.part.data()
        || lhs.part.size() != rhs.part.size();
  }
};

// represents an immutable range of split string parts
//
// ranged-for loop example:
//
//   for (std::string_view s : split(input)) {
//     ...
//
// container initialization example:
//
//   auto parts = split(input);
//
//   std::vector<std::string> strings;
//   strings.assign(parts.begin(), parts.end());
//
// 用两个借用视图提供可重复遍历的分词范围。
class split {
  // 保存待分割字符区间，不复制输入内容。
  std::string_view str; // full string
  // 自定义分隔符的存储也需覆盖整个遍历过程。
  std::string_view delims; // delimiters
 public:
  // 默认同时识别分号、逗号、等号和列出的空白字符。
  split(std::string_view str, std::string_view delims = ";,= \t\n")
    : str(str), delims(delims) {}

  // 普通迭代和常量迭代都只提供只读片段。
  using iterator = spliterator;
  using const_iterator = spliterator;

  // 每次从头创建独立游标。
  iterator begin() const { return {str, delims}; }
  // 常量遍历同样跳过开头的分隔符。
  const_iterator cbegin() const { return {str, delims}; }

  // 用默认迭代器匹配扫描耗尽后的空视图。
  iterator end() const { return {}; }
  // 常量遍历共用相同的结束判据。
  const_iterator cend() const { return {}; }
};

} // namespace ceph
