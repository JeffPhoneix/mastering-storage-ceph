// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- 
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 Kefu Chai <tchaikov@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 *
 */
#ifndef _CEPH_VARIANT_PRINT_H
#define _CEPH_VARIANT_PRINT_H

#include <ostream>
#include <variant>

// 让存储池选项等变体直接写入流，所有候选类型都必须支持流输出。
template <typename T, typename... Ts>
std::ostream& operator<<(std::ostream& out, const std::variant<T, Ts...>& v) {
  // 同步访问当前持有的值，若变体因异常而无值，visit 会抛出 bad_variant_access。
  std::visit([&out](const auto& value) {
    // 按实际类型沿用原流的格式设置，只写值，不附带类型下标。
    out << value;
  }, v);
  // 返回同一条流，后续插入操作可继续使用其格式和错误状态。
  return out;
}

#endif
