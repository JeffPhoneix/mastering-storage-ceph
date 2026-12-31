// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "error.h"

namespace rgw::dbstore::sqlite {

// 为打开数据库和执行语句返回的数值提供同一个 SQLite 错误类别。
const std::error_category& error_category()
{
  // 将类别实现限制在函数内，调用方只需通过标准接口解释结果码。
  struct category : std::error_category {
    // 输出错误码时用类别名标明数值来自 DBStore 的 SQLite 后端。
    const char* name() const noexcept override {
      return "dbstore:sqlite";
    }
    // 只凭结果码取得通用说明，无需保留出错时的数据库连接。
    std::string message(int ev) const override {
      return ::sqlite3_errstr(ev);
    }
    // 取低八位作为主结果码，意在让同一类扩展错误共用一个判断条件。
    std::error_condition default_error_condition(int code) const noexcept override {
      // 注意这里构造了临时类别，返回的条件在临时对象销毁后会持有悬空的类别指针。
      return {code & 0xFF, category()};
    }
  };
  // 标准错误类别按对象身份比较，静态实例让各调用点取得同一地址。
  static category instance;
  return instance;
}

} // namespace rgw::dbstore::sqlite
