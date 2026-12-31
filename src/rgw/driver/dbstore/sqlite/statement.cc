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
#include "error.h"
#include "statement.h"

#define dout_subsys ceph_subsys_rgw_dbstore

namespace rgw::dbstore::sqlite {

// owning pointer to arbitrary memory allocated and returned by sqlite3
// 展开的 SQL 和执行错误消息都由 SQLite 分配。
struct sqlite_deleter {
  // 用分配方提供的释放函数归还缓冲区。
  template <typename T>
  void operator()(T* p) { ::sqlite3_free(p); }
};
// 接管需要调用方释放的内存，抛出异常时也随作用域回收。
template <typename T>
using sqlite_ptr = std::unique_ptr<T, sqlite_deleter>;


// 配置库首次使用某条 SQL 时在当前连接上编译，后续从该连接的缓存取用。
stmt_ptr prepare_statement(const DoutPrefixProvider* dpp,
                           sqlite3* db, std::string_view sql)
{
  // 输出指针初始为空，空 SQL 也可能不产生语句。
  sqlite3_stmt* stmt = nullptr;
  // 按视图的字节数读取，无需末尾空字符，最后一个空指针表示忽略剩余 SQL。
  int result = ::sqlite3_prepare_v2(db, sql.data(), sql.size(), &stmt, nullptr);
  // 保留 SQLite 返回码，供上层按主错误或扩展错误分类。
  auto ec = std::error_code{result, sqlite::error_category()};
  // 编译失败时没有可交给缓存的语句，从本次编译所用的连接取错误说明。
  if (ec != sqlite::errc::ok) {
    const char* errmsg = ::sqlite3_errmsg(db);
    ldpp_dout(dpp, 1) << "preparation failed: " << errmsg
        << " (" << ec << ")\nstatement: " << sql << dendl;
    // 异常复制连接持有的消息，避免后续调用覆盖它。
    throw sqlite::error(errmsg, ec);
  }
  // 将最终释放语句的责任移交给持有返回值的一方。
  return stmt_ptr{stmt};
}

// 将配置 SQL 中形如“:1”的完整占位符名解析为当前语句的参数序号。
static int bind_index(const DoutPrefixProvider* dpp,
                      const stmt_binding& stmt, const char* name)
{
  // 参数按首次出现的位置编号，同名占位符共用一个序号。
  const int index = ::sqlite3_bind_parameter_index(stmt.get(), name);
  // 有效序号从一开始，查不到名称时返回零，不能继续绑定。
  if (index <= 0) {
    ldpp_dout(dpp, 1) << "binding failed on parameter name="
        << name << dendl;
    // 查找只返回序号，异常取连接当前的扩展错误码，未必能表明缺少哪个参数。
    sqlite3* db = ::sqlite3_db_handle(stmt.get());
    throw sqlite::error(db);
  }
  return index;
}

// 配置库可将缺省的可选字段显式写成 SQL NULL。
void bind_null(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
               const char* name)
{
  // 即使值为空，也要验证 SQL 确实声明了该参数。
  const int index = bind_index(dpp, stmt, name);

  // 覆盖该位置已有的值，避免用空文本代替数据库空值。
  int result = ::sqlite3_bind_null(stmt.get(), index);
  auto ec = std::error_code{result, sqlite::error_category()};
  // 设置空值失败就中断本轮绑定，外层守卫清除其余参数。
  if (ec != sqlite::errc::ok) {
    ldpp_dout(dpp, 1) << "binding failed on parameter name="
        << name << dendl;
    sqlite3* db = ::sqlite3_db_handle(stmt.get());
    throw sqlite::error(db, ec);
  }
}

// 把配置标识、名称或分页标记直接绑定到缓存语句。
void bind_text(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
               const char* name, std::string_view value)
{
  // 按 SQL 中的名称定位，绑定顺序可以不同于占位符出现的顺序。
  const int index = bind_index(dpp, stmt, name);

  // 长度以字节计，SQLITE_STATIC 允许 SQLite 借用原存储，单独复位游标不会解除借用。
  // 数据指针为空时 SQLite 绑定 NULL，非空指针配零长度才表示空文本。
  int result = ::sqlite3_bind_text(stmt.get(), index, value.data(),
                                   value.size(), SQLITE_STATIC);
  auto ec = std::error_code{result, sqlite::error_category()};
  // 绑定失败时保留本次返回码，连接只提供对应的错误消息。
  if (ec != sqlite::errc::ok) {
    ldpp_dout(dpp, 1) << "binding failed on parameter name="
        << name << " value=" << value << dendl;
    sqlite3* db = ::sqlite3_db_handle(stmt.get());
    throw sqlite::error(db, ec);
  }
}

// 版本号和分页上限等数值直接按整数参与 SQL 比较或限制行数。
void bind_int(const DoutPrefixProvider* dpp, const stmt_binding& stmt,
              const char* name, int value)
{
  // 名称不存在时先抛错，避免把无效序号传给整数绑定接口。
  const int index = bind_index(dpp, stmt, name);

  // SQLite 接收整数值本身，调用方无需保留原变量。
  int result = ::sqlite3_bind_int(stmt.get(), index, value);
  auto ec = std::error_code{result, sqlite::error_category()};
  // 参数未能写入时直接抛错，阻止调用方用不完整的条件执行更新。
  if (ec != sqlite::errc::ok) {
    ldpp_dout(dpp, 1) << "binding failed on parameter name="
        << name << " value=" << value << dendl;
    sqlite3* db = ::sqlite3_db_handle(stmt.get());
    throw sqlite::error(db, ec);
  }
}

// 执行预期不返回行的语句，是否命中配置版本条件由写入方另查。
void eval0(const DoutPrefixProvider* dpp, const stmt_execution& stmt)
{
  sqlite_ptr<char> sql;
  if (dpp->get_cct()->_conf->subsys.should_gather<dout_subsys, 20>()) {
    sql.reset(::sqlite3_expanded_sql(stmt.get()));
  }

  // 绑定只准备输入，到此才在连接上执行一次。
  const int result = ::sqlite3_step(stmt.get());
  auto ec = std::error_code{result, sqlite::error_category()};
  sqlite3* db = ::sqlite3_db_handle(stmt.get());

  // 返回数据行也违反此接口的约定，不能当作更新已结束。
  if (ec != sqlite::errc::done) {
    const char* errmsg = ::sqlite3_errmsg(db);
    ldpp_dout(dpp, 20) << "evaluation failed: " << errmsg
        << " (" << ec << ")\nstatement: " << (sql ? sql.get() : "") << dendl;
    // 原样上抛执行状态，让配置写入方区分连接繁忙和约束冲突。
    throw sqlite::error(errmsg, ec);
  }
  ldpp_dout(dpp, 20) << "evaluation succeeded: " << (sql ? sql.get() : "") << dendl;
}

// 为按标识查询配置的调用方取得一行，保留游标供其读取各列。
void eval1(const DoutPrefixProvider* dpp, const stmt_execution& stmt)
{
  sqlite_ptr<char> sql;
  if (dpp->get_cct()->_conf->subsys.should_gather<dout_subsys, 20>()) {
    sql.reset(::sqlite3_expanded_sql(stmt.get()));
  }

  // 只推进一次，结果的唯一性依赖查询条件和表约束。
  const int result = ::sqlite3_step(stmt.get());
  auto ec = std::error_code{result, sqlite::error_category()};
  // 首次推进就结束说明没有匹配行，按标识读取 realm 时上层将其映射为 -ENOENT。
  if (ec != sqlite::errc::row) {
    sqlite3* db = ::sqlite3_db_handle(stmt.get());
    const char* errmsg = ::sqlite3_errmsg(db);
    ldpp_dout(dpp, 1) << "evaluation failed: " << errmsg << " (" << ec
        << ")\nstatement: " << (sql ? sql.get() : "") << dendl;
    // 保留无行或执行失败的具体状态，离开调用方作用域时由守卫复位。
    throw sqlite::error(errmsg, ec);
  }
  ldpp_dout(dpp, 20) << "evaluation succeeded: " << (sql ? sql.get() : "") << dendl;
}

// 从当前结果行读取配置的纪元或版本等数值字段。
int column_int(const stmt_execution& stmt, int column)
{
  // 直接采用 SQLite 的 32 位整数转换，不另查列的原始类型。
  return ::sqlite3_column_int(stmt.get(), column);
}

// 在继续推进或复位语句前把当前列的 UTF-8 文本复制出来。
std::string column_text(const stmt_execution& stmt, int column)
{
  // 返回的指针由 SQLite 管理，只在当前行的列数据有效时借用。
  const unsigned char* text = ::sqlite3_column_text(stmt.get(), column);
  // may be NULL
  // 先确认有可读缓冲区，再取转换后的字节长度。
  if (text) {
    // 长度不含结尾的空字符，按长度复制可保留文本内部的零字节。
    const std::size_t size = ::sqlite3_column_bytes(stmt.get(), column);
    return {reinterpret_cast<const char*>(text), size};
  } else {
    // 空指针统一映射为空串，调用方无法据此区分 NULL 和空文本。
    return {};
  }
}

// 把名称查询的结果写入调用方提供的一页空间，由上层生成续查标记。
auto read_text_rows(const DoutPrefixProvider* dpp,
                    const stmt_execution& stmt,
                    std::span<std::string> entries)
  -> std::span<std::string>
{
  sqlite_ptr<char> sql;
  if (dpp->get_cct()->_conf->subsys.should_gather<dout_subsys, 20>()) {
    sql.reset(::sqlite3_expanded_sql(stmt.get()));
  }

  // 已填行数同时指向下一个可写位置。
  std::size_t count = 0;
  // 先检查容量，空页不执行查询，满页不额外消耗一行。
  while (count < entries.size()) {
    // 每轮从同一语句继续取下一行。
    const int result = ::sqlite3_step(stmt.get());
    auto ec = std::error_code{result, sqlite::error_category()};
    // 容量尚有剩余就读完，配置列表据此清空续查标记。
    if (ec == sqlite::errc::done) {
      break;
    }
    // 其他状态表示查询失败，不能把已填的部分结果当成末页返回。
    if (ec != sqlite::errc::row) {
      sqlite3* db = ::sqlite3_db_handle(stmt.get());
      const char* errmsg = ::sqlite3_errmsg(db);
      ldpp_dout(dpp, 1) << "evaluation failed: " << errmsg << " (" << ec
          << ")\nstatement: " << (sql ? sql.get() : "") << dendl;
      // 已写入调用方数组的字符串仍在，异常路径不返回有效区间。
      throw sqlite::error(errmsg, ec);
    }
    // 列表查询把名称放在第零列，先完成复制再计入有效行数。
    entries[count] = column_text(stmt, 0);
    ++count;
  }
  ldpp_dout(dpp, 20) << "statement evaluation produced " << count
      << " results: " << (sql ? sql.get() : "") << dendl;

  // 只暴露本轮填好的前缀，非空页恰好填满时上层用末项续查，下一页仍可能为空。
  return entries.first(count);
}

// 配置库迁移用此入口执行整段 SQL，事务边界由传入的语句指定。
void execute(const DoutPrefixProvider* dpp, sqlite3* db, const char* query,
             sqlite3_callback callback, void* arg)
{
  // 接收 SQLite 单独分配的错误消息，成功时保持为空。
  char* errmsg = nullptr;
  // 回调可通过 arg 写回模式版本，回调返回非零会中止后续执行。
  const int result = ::sqlite3_exec(db, query, callback, arg, &errmsg);
  auto ec = std::error_code{result, sqlite::error_category()};
  // 在检查结果前接管消息，异常构造完成后也能释放原缓冲区。
  auto ptr = sqlite_ptr<char>{errmsg}; // free on destruction
  // 失败时向迁移方报告错误，此处不额外发出回滚语句。
  if (ec != sqlite::errc::ok) {
    ldpp_dout(dpp, 1) << "query execution failed: " << errmsg << " (" << ec
        << ")\nquery: " << query << dendl;
    throw sqlite::error(errmsg, ec);
  }
  ldpp_dout(dpp, 20) << "query execution succeeded: " << query << dendl;
}

} // namespace rgw::dbstore::sqlite
