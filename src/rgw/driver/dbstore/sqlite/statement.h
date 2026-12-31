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
#include <span>
#include <string>

#include <sqlite3.h>

class DoutPrefixProvider;

namespace rgw::dbstore::sqlite {

// owning sqlite3_stmt pointer
// 连接缓存移除语句时才需要销毁编译结果。
struct stmt_deleter {
  // 释放语句占用的 SQLite 资源，析构路径不回传最后一次执行的状态。
  void operator()(sqlite3_stmt* p) const { ::sqlite3_finalize(p); }
};
// Connection::statements 持有语句，连接关闭前先销毁这些句柄。
using stmt_ptr = std::unique_ptr<sqlite3_stmt, stmt_deleter>;

// non-owning sqlite3_stmt pointer that clears binding state on destruction
// 一轮绑定共用一个清理器，中途抛错也会清掉已经填入的参数。
struct stmt_binding_deleter {
  // 将所有参数恢复为 SQL NULL，同时解除对外部文本缓冲区的引用。
  void operator()(sqlite3_stmt* p) const { ::sqlite3_clear_bindings(p); }
};
// 从缓存借用语句，在首次绑定前创建，生命周期覆盖本轮执行。
using stmt_binding = std::unique_ptr<sqlite3_stmt, stmt_binding_deleter>;

// non-owning sqlite3_stmt pointer that clears execution state on destruction
// 读到部分结果就返回时也要让下次执行从头开始。
struct stmt_execution_deleter {
  // 复位游标仍保留参数，复位的返回码在此丢弃。
  void operator()(sqlite3_stmt* p) const { ::sqlite3_reset(p); }
};
// 配置库在绑定后创建此守卫，离开作用域时先复位执行状态，再清参数。
using stmt_execution = std::unique_ptr<sqlite3_stmt, stmt_execution_deleter>;


// prepare the sql statement or throw on error
// 只编译首条语句，输入仅含空白或注释时可成功返回空句柄。
stmt_ptr prepare_statement(const DoutPrefixProvider* dpp,
                           sqlite3* db, std::string_view sql);

// bind a NULL input for the given parameter name
// 用带前缀的参数名指定空值，调用方决定何时把空字符串映射为 NULL。
void bind_null(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
               const char* name);

// bind an input string for the given parameter name
// 文本按引用绑定，原字节须保持有效且不变，直到重新绑定、清除绑定或销毁语句。
void bind_text(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
               const char* name, std::string_view value);

// bind an input integer for the given parameter name
// 按有符号 32 位整数绑定，传入分页容量时调用方需确保数值可表示。
void bind_int(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
              const char* name, int value);

// evaluate a prepared statement, expecting no result rows
// 只接受 SQLITE_DONE，条件更新是否命中仍需调用方检查受影响行数。
void eval0(const DoutPrefixProvider* dpp, const stmt_execution& stmt);

// evaluate a prepared statement, expecting a single result row
// 停在首行供调用方取列，空结果抛出携带 SQLITE_DONE 的异常，不检查第二行。
void eval1(const DoutPrefixProvider* dpp, const stmt_execution& stmt);

// return the given column as an integer
// 列号从零开始，整数转换会把 SQL NULL 和整数零都读成零。
int column_int(const stmt_execution& stmt, int column);

// return the given column as text, or an empty string on NULL
// 返回当前行指定列的独立副本，游标复位后仍可使用。
std::string column_text(const stmt_execution& stmt, int column);

// read the text column from each result row into the given entries, and return
// the sub-span of entries that contain results
// 每行只取首列，返回视图借用调用方的数组，填满时不探测下一行。
auto read_text_rows(const DoutPrefixProvider* dpp,
                    const stmt_execution& stmt,
                    std::span<std::string> entries)
  -> std::span<std::string>;

// execute a raw query without preparing a statement. the optional callback
// can be used to read results
// 同步执行以空字符结尾的 SQL 串，可含多条语句，逐行回调以 arg 为上下文。
void execute(const DoutPrefixProvider* dpp, sqlite3* db, const char* query,
             sqlite3_callback callback, void* arg);

} // namespace rgw::dbstore::sqlite
