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

#include "common/dout.h"
#include "connection.h"
#include "error.h"

namespace rgw::dbstore::sqlite {

// 为配置存储打开一个连接，表结构迁移由调用方借到连接后执行。
db_ptr open_database(const char* filename, int flags)
{
  // SQLite 通过输出参数交回句柄，是否打开成功仍要看返回码。
  sqlite3* db = nullptr;
  // 原样传入文件名和打开标志，最后一个空指针表示此处不指定文件系统实现。
  const int result = ::sqlite3_open_v2(filename, &db, flags, nullptr);
  // 打开失败也可能得到非空句柄，此分支未将它交给 db_ptr，也未显式关闭。
  if (result != SQLITE_OK) {
    // 将打开错误作为标准异常向上传播，配置存储初始化入口会捕获该异常。
    throw std::system_error(result, sqlite::error_category());
  }
  // request extended result codes
  // 让后续语句可区分主键与唯一约束冲突，这里忽略启用扩展码的返回值。
  (void) ::sqlite3_extended_result_codes(db, 1);
  // 从这里起由独占指针在所有权结束时负责关闭连接。
  return db_ptr{db};
}

} // namespace rgw::dbstore::sqlite
