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

#pragma once

#include <string>

// 把 UTF-8 字节串转换成 Windows 宽字符串，返回值持有自己的存储。
std::wstring to_wstring(const std::string& str);
// 把 Windows 宽字符串转换成 UTF-8 字节串，转换范围由输入长度决定。
std::string to_string(const std::wstring& wstr);
