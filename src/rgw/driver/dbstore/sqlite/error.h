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

#pragma once

#include <system_error>
#include <sqlite3.h>

namespace rgw::dbstore::sqlite {

// error category for sqlite extended result codes:
//   https://www.sqlite.org/rescode.html
// 为结果码和比较条件提供共享类别，避免把同值的系统错误当作 SQLite 错误。
const std::error_category& error_category();


// sqlite exception type that carries the extended error code and message
// 语句层抛出此异常，配置存储按结果码选择返回值并可通过 what() 读取详情。
class error : public std::runtime_error {
  // 保留原始类别和完整数值，便于调用方区分同一主结果码下的约束类型。
  std::error_code ec;
 public:
  // 在语句重置或连接归还前复制错误文本，异常无需继续持有 SQLite 的字符指针。
  error(const char* errmsg, std::error_code ec)
      : runtime_error(errmsg), ec(ec) {}
  // 已有错误码时只从连接读取最近一次错误的具体说明。
  error(sqlite3* db, std::error_code ec) : error(::sqlite3_errmsg(db), ec) {}
  // 调用方传入 SQLite 的整数返回值时，为它补上对应类别。
  error(sqlite3* db, int result) : error(db, {result, error_category()}) {}
  // 没有显式返回码时读取连接当前的扩展码，例如按名称查找绑定参数失败时。
  error(sqlite3* db) : error(db, ::sqlite3_extended_errcode(db)) {}
  // 按值交给捕获方，错误分类无需解析消息文本。
  std::error_code code() const { return ec; }
};


// sqlite error conditions for primary and extended result codes
//
// 'primary' error_conditions will match 'primary' error_codes as well as any
// 'extended' error_codes whose lowest 8 bits match that primary code. for
// example, the error_condition for SQLITE_CONSTRAINT will match the error_codes
// SQLITE_CONSTRAINT and SQLITE_CONSTRAINT_*
// 语句层和配置存储共用这些比较条件，主码匹配扩展码的限制见默认条件实现。
enum class errc {
  // primary result codes
  // 预编译、绑定或直接执行成功时检查此值。
  ok = SQLITE_OK,
  // 数据库忙时配置存储可返回 -EBUSY，本层不安排重试。
  busy = SQLITE_BUSY,
  // 约束冲突的主码本身无法指出冲突的是哪种键。
  constraint = SQLITE_CONSTRAINT,
  // 查询已产生一行，调用方此时可以读取各列。
  row = SQLITE_ROW,
  // 无结果行的写语句以此为成功，要求一行的查询首步遇到它则表示未命中。
  done = SQLITE_DONE,

  // extended result codes
  // 独占创建 realm 时用此码识别已占用的标识符。
  primary_key_constraint = SQLITE_CONSTRAINT_PRIMARYKEY,
  // 外键约束失败可与自身键值重复分开处理。
  foreign_key_constraint = SQLITE_CONSTRAINT_FOREIGNKEY,
  // 创建 realm 时即使标识符不同，名称重复也会触发唯一约束。
  unique_constraint = SQLITE_CONSTRAINT_UNIQUE,

  // ..add conditions as needed
};

// 显式构造带 SQLite 类别的错误码，保留枚举中的扩展位。
inline std::error_code make_error_code(errc e)
{
  return {static_cast<int>(e), error_category()};
}

// 构造比较目标时也保留全部位，允许调用方指定某一种约束冲突。
inline std::error_condition make_error_condition(errc e)
{
  return {static_cast<int>(e), error_category()};
}

} // namespace rgw::dbstore::sqlite

namespace std {

// enable implicit conversions from sqlite::errc to std::error_condition
// 让 e.code() 与枚举比较时自动构造错误条件，按标准库的等价规则判断。
template<> struct is_error_condition_enum<
    rgw::dbstore::sqlite::errc> : public true_type {};

} // namespace std
