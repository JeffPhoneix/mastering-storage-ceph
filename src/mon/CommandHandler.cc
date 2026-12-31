// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat Ltd
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "CommandHandler.h"

#include "common/strtol.h"
#include "include/ceph_assert.h"

#include <ostream>
#include <string>
#include <string_view>

// 把命令中的文本开关和十进制开关统一转成布尔值。
int CommandHandler::parse_bool(std::string_view str, bool* result, std::ostream& ss)
{
  // 调用者必须提供结果位置，空指针属于接口误用。
  ceph_assert(result != nullptr);

  // 转换失败也可能返回零，必须保留错误串才能区分合法的零。
  std::string interr;
  // 传入的是底层指针，数字解析会读到空字符，不能依赖子视图长度截断。
  int64_t n = strict_strtoll(str.data(), 10, &interr);

  // 小写否定词可直接匹配，数字零则必须通过完整转换。
  if (str == "false" || str == "no"
      || (interr.length() == 0 && n == 0)) {
    *result = false;
    return 0;
  // 数字按值比较，所以 01 也会开启选项。
  } else if (str == "true" || str == "yes"
      || (interr.length() == 0 && n == 1)) {
    *result = true;
    return 0;
  } else {
    // 其他整数和无法识别的文本都保留调用者原值，交由命令层决定如何回复。
    ss << "value must be false|no|0 or true|yes|1";
    return -EINVAL;
  }
}
