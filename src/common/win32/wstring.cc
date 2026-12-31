/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "wstring.h"

#include <boost/locale/encoding_utf.hpp>

using boost::locale::conv::utf_to_utf;

// 为宽字符系统调用准备 UTF-16 命令行。
std::wstring to_wstring(const std::string& str)
{
  // 结束指针按输入字节数计算，转换覆盖内嵌空字符，排除末尾附加的终止符。
  return utf_to_utf<wchar_t>(str.c_str(), str.c_str() + str.size());
}

// 将宽字符参数转回 Ceph 使用的 UTF-8 字符串。
std::string to_string(const std::wstring& str)
{
  // 这里的长度按宽字符单元计，输出字节数由实际编码决定。
  return utf_to_utf<char>(str.c_str(), str.c_str() + str.size());
}
