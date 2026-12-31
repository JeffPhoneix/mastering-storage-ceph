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

#include <memory>
#include <sqlite3.h>

#include <fmt/format.h>

#include "statement.h"

class DoutPrefixProvider;

namespace rgw::dbstore::sqlite {

// owning sqlite3 pointer
// 为 SQLite 分配的句柄配套关闭操作，供独占指针销毁时调用。
struct db_deleter {
  // 未释放的语句可能让关闭返回忙，此处不检查返回码，也不重试。
  void operator()(sqlite3* p) const { ::sqlite3_close(p); }
};
// 移动指针时一并转移关闭责任，借用原始句柄的语句不负责关闭数据库。
using db_ptr = std::unique_ptr<sqlite3, db_deleter>;


// open the database file or throw on error
// 按 flags 打开文件或 URI，成功交出句柄所有权，打开失败抛出 std::system_error。
db_ptr open_database(const char* filename, int flags);


// 连接池将数据库句柄和在它上面预编译的语句一起借出、归还。
struct Connection {
  // 句柄先声明，逆序析构时缓存中的语句会先于数据库关闭而释放。
  db_ptr db;
  // map of statements, prepared on first use
  // 键只借用操作名的字符，调用方用常量字符串区分插入、更新等不同语句。
  std::map<std::string_view, stmt_ptr> statements;

  // 接管新句柄并从空缓存开始，归还连接后再借出时可复用已有语句。
  explicit Connection(db_ptr db) : db(std::move(db)) {}
};

// sqlite connection factory for ConnectionPool
// 配置存储的单连接池没有空闲连接且尚未达到容量时，才调用工厂建连。
class ConnectionFactory {
  // 工厂持有 URI 副本，延迟建连时无需依赖调用方字符串的寿命。
  std::string uri;
  // 配置存储允许读写、建库和解析 URI，并用独占借用避免并发使用无互斥的连接。
  int flags;
 public:
  // 构造时只保存打开参数，首次借用才会访问数据库。
  ConnectionFactory(std::string uri, int flags)
      : uri(std::move(uri)), flags(flags) {}

  // 池持锁调用工厂，成功返回后才增加连接计数，日志前缀参数在这里未使用。
  auto operator()(const DoutPrefixProvider* dpp)
    -> std::unique_ptr<Connection>
  {
    // 打开异常直接传回借用方，池在异常展开时释放互斥锁。
    auto db = open_database(uri.c_str(), flags);
    // 将句柄移入连接对象，若分配对象失败，局部独占指针仍会清理句柄。
    return std::make_unique<Connection>(std::move(db));
  }
};

} // namespace rgw::dbstore::sqlite
