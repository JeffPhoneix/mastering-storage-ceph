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

#include <charconv>
#include <initializer_list>
#include <map>

#include <fmt/format.h>

#include <sqlite3.h>

#include "include/buffer.h"
#include "include/encoding.h"
#include "common/dout.h"
#include "common/random_string.h"
#include "rgw_realm_watcher.h"

#include "rgw/rgw_zone.h"

#include "driver/dbstore/common/connection_pool.h"
#include "driver/dbstore/sqlite/connection.h"
#include "driver/dbstore/sqlite/error.h"
#include "driver/dbstore/sqlite/statement.h"
#include "sqlite_schema.h"
#include "sqlite.h"

#define dout_subsys ceph_subsys_rgw_dbstore

namespace rgw::dbstore::config {

struct Prefix : DoutPrefixPipe {
  std::string_view prefix;
  Prefix(const DoutPrefixProvider& dpp, std::string_view prefix)
      : DoutPrefixPipe(dpp), prefix(prefix) {}
  unsigned get_subsys() const override { return dout_subsys; }
  void add_prefix(std::ostream& out) const override {
    out << prefix;
  }
};

namespace {

// parameter names for prepared statement bindings
// 格式化 SQL 时只填入参数名，实际值等语句准备好后再绑定。
static constexpr const char* P1 = ":1";
static constexpr const char* P2 = ":2";
static constexpr const char* P3 = ":3";
static constexpr const char* P4 = ":4";
static constexpr const char* P5 = ":5";
static constexpr const char* P6 = ":6";

// bind as text unless value is empty
// 将可选的域标识映射到可空的 RealmID 列。
void bind_text_or_null(const DoutPrefixProvider* dpp,
                       const sqlite::stmt_binding& stmt,
                       const char* name, std::string_view value)
{
  // 空标识表示没有所属域，绑定 NULL 可避开对空串域键的外键查找。
  if (value.empty()) {
    sqlite::bind_null(dpp, stmt, name);
  } else {
    // 非空值按原始字节长度绑定，调用者须保持其存储有效直至清除绑定。
    sqlite::bind_text(dpp, stmt, name, value);
  }
}

// 把单列查询结果写入调用方的非空缓冲区，并生成下一页游标。
void read_text_rows(const DoutPrefixProvider* dpp,
                    const sqlite::stmt_execution& stmt,
                    std::span<std::string> entries,
                    sal::ListResult<std::string>& result)
{
  // 底层逐行复制第零列，返回的视图只覆盖实际写入的元素。
  result.entries = sqlite::read_text_rows(dpp, stmt, entries);
  // 未装满说明已读到查询末尾，清除上次调用留下的游标。
  if (result.entries.size() < entries.size()) { // end of listing
    result.next.clear();
  } else {
    // 满页时未额外探测下一行，即使恰好读完也会给出末项供续查。
    result.next = result.entries.back();
  }
}

// 将同一行的域配置与条件写凭据一起带出查询。
struct RealmRow {
  // 域身份和当前周期交给站点加载逻辑。
  RGWRealm info;
  // 记录读取时的行版本，区别于域自身的纪元。
  int ver;
  // 随机标签用于区分版本号相同的不同次创建。
  std::string tag;
};

// 按 Realms 的建表顺序取列，默认域联表查询也只投影这一组列。
void read_realm_row(const sqlite::stmt_execution& stmt, RealmRow& row)
{
  // 首两列分别供按标识更新和按名称校验身份。
  row.info.id = sqlite::column_text(stmt, 0);
  row.info.name = sqlite::column_text(stmt, 1);
  // 尚未关联周期时，列读取函数把 NULL 转为空串。
  row.info.current_period = sqlite::column_text(stmt, 2);
  // 域纪元用于比较周期切换顺序，并非 SQLite 行版本。
  row.info.epoch = sqlite::column_int(stmt, 3);
  // 最后两列由写入器在下一次修改时一同核对。
  row.ver = sqlite::column_int(stmt, 4);
  row.tag = sqlite::column_text(stmt, 5);
}

// 从周期行的完整编码恢复配置，前三列仅用于筛选和关联。
void read_period_row(const sqlite::stmt_execution& stmt, RGWPeriod& row)
{
  // just read the Data column and decode everything else from that
  // 按字节数复制第四列，保留编码中可能出现的零字节。
  std::string data = sqlite::column_text(stmt, 3);

  // 缓冲链借用局部字符串，须在字符串销毁前解码。
  bufferlist bl = bufferlist::static_from_string(data);
  auto p = bl.cbegin();
  // 解码直接写入调用方的周期对象，失败由外层转换为读取错误。
  decode(row, p);
}

// 区域组查询同时保留配置快照和数据库中的行版本。
struct ZoneGroupRow {
  // 成员区域等详细配置来自 Data。
  RGWZoneGroup info;
  // 修改时用此值匹配旧行，避免覆盖并发更新。
  int ver;
  // 同标识被重新创建后，旧标签无法匹配新行。
  std::string tag;
};

// 从区域组行分开读取编码内容和条件更新所需的两列。
void read_zonegroup_row(const sqlite::stmt_execution& stmt, ZoneGroupRow& row)
{
  // 名称列只参与检索，此处不会用它覆盖编码中的名称。
  std::string data = sqlite::column_text(stmt, 3);
  // 在语句复位前复制版本号和标签，写入器无需持有游标。
  row.ver = sqlite::column_int(stmt, 4);
  row.tag = sqlite::column_text(stmt, 5);

  // 用字符串的存储构造临时缓冲链，避免再复制整份区域组配置。
  bufferlist bl = bufferlist::static_from_string(data);
  auto p = bl.cbegin();
  // 解码失败时外层放弃临时行，不交付写入器。
  decode(row.info, p);
}

// 区域行将本地参数和修改这些参数所需的版本放在一起。
struct ZoneRow {
  // 站点加载使用的区域参数来自序列化内容。
  RGWZoneParams info;
  // 保存本次命中行的版本号。
  int ver;
  // 标签变化时即使行版本重新从一开始也不能沿用旧凭据。
  std::string tag;
};

// 按 Zones 表的列顺序恢复区域配置及其版本。
void read_zone_row(const sqlite::stmt_execution& stmt, ZoneRow& row)
{
  // 前三列用于查询，区域身份也从第四列的编码中恢复。
  std::string data = sqlite::column_text(stmt, 3);
  // 版本和标签独立于参数编码，供后续条件更新使用。
  row.ver = sqlite::column_int(stmt, 4);
  row.tag = sqlite::column_text(stmt, 5);

  // 借用局部字符串保存的字节，解码期间保持其有效。
  bufferlist bl = bufferlist::static_from_string(data);
  auto p = bl.cbegin();
  // 区域读取入口只捕获 SQLite 异常，缓冲区解码异常会继续向外传播。
  decode(row.info, p);
}

// 为一次创建或覆盖生成新的版本标签，使旧写入器不能只凭版本号命中新行。
std::string generate_version_tag(CephContext* cct)
{
  // 标签长度按字母数字字符个数计。
  static constexpr auto TAG_LEN = 24;
  return gen_rand_alphanumeric(cct, TAG_LEN);
}

// 借用句柄析构时归还连接，异常退出也走同一路径。
using SQLiteConnectionHandle = ConnectionHandle<sqlite::Connection>;

// 连接工厂负责首次打开数据库，连接池管理后续借还。
using SQLiteConnectionPool = ConnectionPool<
    sqlite::Connection, sqlite::ConnectionFactory>;

} // anonymous namespace

// 将池的同步借用接口封装在配置存储的私有实现中。
class SQLiteImpl : public SQLiteConnectionPool {
 public:
  // 沿用连接池构造参数，由工厂指定打开方式和连接上限。
  using SQLiteConnectionPool::SQLiteConnectionPool;
};


// 接管已经迁移完毕的池，后续操作复用该连接上的预编译语句。
SQLiteConfigStore::SQLiteConfigStore(std::unique_ptr<SQLiteImpl> impl)
  : impl(std::move(impl))
{
}

// 在实现类型完整处销毁独占指针，同时释放池内连接。
SQLiteConfigStore::~SQLiteConfigStore() = default;


// Realm

// 域写入器跨调用保存版本快照，每次修改时才重新借连接。
class SQLiteRealmWriter : public sal::RealmWriter {
  // 借用配置存储持有的池，冲突或删除后置空表示失效。
  SQLiteImpl* impl;
  // 与表中版本同步递增，避免下一次写入误用旧版本。
  int ver;
  // 创建时确定的标签用于识别同一标识下的新旧域。
  std::string tag;
  // 固定目标主键，删除无需调用方再次传入域。
  std::string realm_id;
  // 保存构造时名称，普通写入和改名都会核对此值。
  std::string realm_name;
 public:
  // 复制身份字符串并接收标签所有权，使写入器独立于原查询行。
  SQLiteRealmWriter(SQLiteImpl* impl, int ver, std::string tag,
                    std::string_view realm_id, std::string_view realm_name)
    : impl(impl), ver(ver), tag(std::move(tag)),
      realm_id(realm_id), realm_name(realm_name)
  {}

  // 在旧版本仍有效时更新域的当前周期和纪元。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWRealm& info) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:realm_write "}; dpp = &prefix;

    // 写入器一旦失效，必须重新获取才能继续修改。
    if (!impl) {
      return -EINVAL; // can't write after a conflict or delete
    }
    // 禁止用更新周期的接口替换域身份，改名须单独执行。
    if (realm_id != info.id || realm_name != info.name) {
      return -EINVAL; // can't modify realm id or name directly
    }

    try {
      // 池中唯一连接被借出时其他调用同步等待，池锁不跨越 SQL 执行。
      auto conn = impl->get(dpp);
      // 缓存属于连接，借用期间其他调用不能重绑这条语句。
      auto& stmt = conn->statements["realm_upd"];
      // 首次使用才编译带版本条件的更新语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::realm_update5,
                                            P1, P2, P3, P4, P5);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      // 离开作用域时先复位执行状态，再清除绑定，最后归还连接。
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 按固定主键选行，写入上层选定的周期标识和域纪元。
      sqlite::bind_text(dpp, binding, P1, info.id);
      sqlite::bind_text(dpp, binding, P2, info.current_period);
      sqlite::bind_int(dpp, binding, P3, info.epoch);
      // 旧版本与标签放进同一条更新的条件，避免先查后改之间被抢写。
      sqlite::bind_int(dpp, binding, P4, ver);
      sqlite::bind_text(dpp, binding, P5, tag);

      // 即使执行抛错，局部句柄也会复位语句以供下次复用。
      auto reset = sqlite::stmt_execution{stmt.get()};
      // 无结果行语句执行结束后还要核实实际修改行数。
      sqlite::eval0(dpp, reset);

      // 行已删除或版本不再匹配时，语句仍可执行成功但不会改动任何行。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        // our version is no longer consistent, so later writes would fail too
        // 废弃当前快照并通知调用方重新读取，原地重试无法修复冲突。
        impl = nullptr;
        // 上层切换当前周期失败时，先前单独创建的周期行不会由这次更新撤销。
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "realm update failed: " << e.what() << dendl;
      // 此处分流外键错误，当前建表语句并未给 CurrentPeriod 声明外键。
      if (e.code() == sqlite::errc::foreign_key_constraint) {
        return -EINVAL; // refers to nonexistent CurrentPeriod
      } else if (e.code() == sqlite::errc::busy) {
        // 数据库忙时保留原凭据，调用方可稍后重试。
        return -EBUSY;
      }
      // 其余数据库错误统一报告为输入输出错误。
      return -EIO;
    }
    // 仅在确认命中后跟进 SQL 已递增的版本号。
    ++ver;
    return 0;
  }

  // 按原身份核验调用方快照，再用条件更新占用新域名。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWRealm& info, std::string_view new_name) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:realm_rename "}; dpp = &prefix;

    // 已失效的写入器不能凭新名称恢复使用。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    // 调用前仍须保留旧名，新名只由单独的参数传入。
    if (realm_id != info.id || realm_name != info.name) {
      return -EINVAL; // can't modify realm id or name directly
    }
    // 空串不能用作改名后的查找键。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "realm cannot have an empty name" << dendl;
      return -EINVAL;
    }

    try {
      // 借用连接直至检查完本次改名的影响行数。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["realm_rename"];
      // 改名只更新名称和版本，单独缓存以免混用周期更新语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::realm_rename4,
                                            P1, P2, P3, P4);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 目标由原主键确定，新名称由唯一约束仲裁。
      sqlite::bind_text(dpp, binding, P1, realm_id);
      sqlite::bind_text(dpp, binding, P2, new_name);
      // 将读取时的版本号和标签作为改名条件。
      sqlite::bind_int(dpp, binding, P3, ver);
      sqlite::bind_text(dpp, binding, P4, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 执行后先检查行数，再修改调用方持有的域名。
      sqlite::eval0(dpp, reset);

      // 零行说明原快照不能再修改目标，后续调用会被拒绝。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        impl = nullptr;
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "realm rename failed: " << e.what() << dendl;
      // 新名称已被占用时保留旧身份，允许另选名称。
      if (e.code() == sqlite::errc::unique_constraint) {
        return -EEXIST; // Name already taken
      } else if (e.code() == sqlite::errc::busy) {
        // 暂时无法写库时不推进本地版本。
        return -EBUSY;
      }
      return -EIO;
    }
    // 调用方得到新名，但写入器保存的 realm_name 仍是旧名。
    info.name = std::string{new_name};
    // 版本已同步，再用改名后的对象写入仍会遇到名称校验。
    ++ver;
    return 0;
  }

  // 仅删除与快照一致的域，默认指向由另一接口管理。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:realm_remove "}; dpp = &prefix;

    // 拒绝重复删除或使用已经发生冲突的写入器。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    try {
      // 借出连接以便在同一连接上检查删除结果。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["realm_del"];
      // 首次删除时准备带主键和双重版本条件的语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::realm_delete3, P1, P2, P3);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 删除使用写入器保存的身份，无需重新按名称查找。
      sqlite::bind_text(dpp, binding, P1, realm_id);
      sqlite::bind_int(dpp, binding, P2, ver);
      sqlite::bind_text(dpp, binding, P3, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 依赖表仍引用该域时，外键检查可能在此阻止删除。
      sqlite::eval0(dpp, reset);

      // 语句执行完成后无论是否命中，都不再允许沿用这个写入器。
      impl = nullptr; // prevent any further writes after delete
      // 零行表示目标已消失或被改写，按版本冲突返回。
      if (!::sqlite3_changes(conn->db.get())) {
        return -ECANCELED; // VersionNumber/Tag mismatch
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "realm delete failed: " << e.what() << dendl;
      // 数据库忙发生在失效标记之前，仍可重试删除。
      if (e.code() == sqlite::errc::busy) {
        return -EBUSY;
      }
      // 包括外键阻止删除在内的其他错误统一返回此码。
      return -EIO;
    }
    return 0;
  }
}; // SQLiteRealmWriter


// 通过固定主键的单行映射设置全局默认域。
int SQLiteConfigStore::write_default_realm_id(const DoutPrefixProvider* dpp,
                                              optional_yield y, bool exclusive,
                                              std::string_view realm_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:write_default_realm_id "}; dpp = &prefix;

  // 默认指向必须有具体标识，清空选择应调用删除接口。
  if (realm_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a realm id" << dendl;
    return -EINVAL;
  }

  try {
    // 从当前连接的缓存中选择本次写入模式对应的语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占设置只插入，已有默认值时交由主键约束拒绝。
    if (exclusive) {
      stmt = &conn->statements["def_realm_ins"];
      // 首次为该连接准备固定空串键的插入语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_realm_insert1, P1);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 允许覆盖时使用另一条语句，冲突时只改目标标识。
      stmt = &conn->statements["def_realm_ups"];
      // 缓存未命中才编译带冲突更新的 SQL。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_realm_upsert1, P1);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 绑定的只是目标标识，默认表没有校验目标域存在的外键。
    sqlite::bind_text(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 执行一次映射写入，不改动域配置行。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default realm insert failed: " << e.what() << dendl;
    // 同一固定键已被设置，向独占创建者报告已存在。
    if (e.code() == sqlite::errc::primary_key_constraint) {
      return -EEXIST;
    } else if (e.code() == sqlite::errc::busy) {
      // 锁竞争时由调用方决定是否重试设置。
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 直接查询默认域标识，允许读取到尚无对应域行的指向。
int SQLiteConfigStore::read_default_realm_id(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string& realm_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_realm_id "}; dpp = &prefix;

  try {
    // 在借到的连接上复用无参数查询。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_realm_sel"];
    // 首次准备时只投影标识列，无需联表。
    if (!stmt) {
      static constexpr std::string_view sql = schema::default_realm_select0;
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto reset = sqlite::stmt_execution{stmt.get()};
    // 要求返回一行，空表会由 eval1 抛出完成状态。
    sqlite::eval1(dpp, reset);

    // 在游标复位前复制标识给调用方。
    realm_id = sqlite::column_text(reset, 0);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default realm select failed: " << e.what() << dendl;
    // 仅单独映射数据库忙，空表时 eval1 抛出的完成状态会转为输入输出错误。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 清除默认域设置，并区分已经为空的情况。
int SQLiteConfigStore::delete_default_realm_id(const DoutPrefixProvider* dpp,
                                               optional_yield y)

{
  Prefix prefix{*dpp, "dbconfig:sqlite:delete_default_realm_id "}; dpp = &prefix;

  try {
    // 在同一连接上完成删除与计数检查。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_realm_del"];
    // 默认表整体清空，语句不需要绑定域标识。
    if (!stmt) {
      static constexpr std::string_view sql = schema::default_realm_delete0;
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto reset = sqlite::stmt_execution{stmt.get()};
    // 删除映射后仍可按名称或标识查找原域。
    sqlite::eval0(dpp, reset);

    // 语句成功但没有行可删时报告默认项不存在。
    if (!::sqlite3_changes(conn->db.get())) {
      return -ENOENT;
    }
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default realm delete failed: " << e.what() << dendl;
    // 忙时没有取得删除结果，向上层返回可重试错误。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// 写入域身份和初始版本，当前周期由上层随后通过写入器设置。
int SQLiteConfigStore::create_realm(const DoutPrefixProvider* dpp,
                                    optional_yield y, bool exclusive,
                                    const RGWRealm& info,
                                    std::unique_ptr<sal::RealmWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:create_realm "}; dpp = &prefix;

  // 主键缺失时无法建立周期对域的引用。
  if (info.id.empty()) {
    ldpp_dout(dpp, 0) << "realm cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 名称也必须可用于唯一查找。
  if (info.name.empty()) {
    ldpp_dout(dpp, 0) << "realm cannot have an empty name" << dendl;
    return -EINVAL;
  }

  // 即使非独占覆盖也从版本一开始，用新标签区分原有记录。
  int ver = 1;
  auto tag = generate_version_tag(dpp->get_cct());

  try {
    // 独占插入与允许覆盖分别使用连接上的两个缓存项。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占创建要求标识和名称都未被占用。
    if (exclusive) {
      stmt = &conn->statements["realm_ins"];
      // 第一次插入才准备四参数语句，不包含周期列。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::realm_insert4,
                                            P1, P2, P3, P4);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 同标识允许更新名称和版本凭据，已有周期关联保持原值。
      stmt = &conn->statements["realm_ups"];
      // 覆盖语句的冲突目标仅为主键。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::realm_upsert4,
                                            P1, P2, P3, P4);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 两个身份列分别支持按标识和按名称访问。
    sqlite::bind_text(dpp, binding, P1, info.id);
    sqlite::bind_text(dpp, binding, P2, info.name);
    // 将交给写入器的版本号和标签与身份写入同一行。
    sqlite::bind_int(dpp, binding, P3, ver);
    sqlite::bind_text(dpp, binding, P4, tag);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 成功仅表示域行已写入，后续创建周期另行执行。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm insert failed: " << e.what() << dendl;
    // 主键冲突表示该标识已存在。
    if (e.code() == sqlite::errc::primary_key_constraint) {
      return -EEXIST; // ID already taken
    } else if (e.code() == sqlite::errc::unique_constraint) {
      // 其他域占用此名称时，即使允许覆盖也会失败。
      return -EEXIST; // Name already taken
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙时尚未交付写入器。
      return -EBUSY;
    }
    return -EIO;
  }

  // 只有调用者需要继续写入时才移交本次创建的版本凭据。
  if (writer) {
    *writer = std::make_unique<SQLiteRealmWriter>(
        impl.get(), ver, std::move(tag), info.id, info.name);
  }
  return 0;
}

// 按已知主键读取域，供从区域所属域反查等路径使用。
int SQLiteConfigStore::read_realm_by_id(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view realm_id,
                                        RGWRealm& info,
                                        std::unique_ptr<sal::RealmWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_realm_by_id "}; dpp = &prefix;

  // 空标识属于参数错误，不转入默认域查询。
  if (realm_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a realm id" << dendl;
    return -EINVAL;
  }

  // 先用临时行收齐配置与版本，查询失败时不替换输出对象。
  RealmRow row;
  try {
    // 借用连接直至该行所有列复制完毕。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["realm_sel_id"];
    // 缓存未命中时准备按主键查整行的语句。
    if (!stmt) {
      const std::string sql = fmt::format(schema::realm_select_id1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 将外部标识作为值绑定，不拼进 SQL 文本。
    sqlite::bind_text(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 单行查询必须先取得有效行才能访问列。
    sqlite::eval1(dpp, reset);

    // 按固定列序同时取出周期关联和版本信息。
    read_realm_row(reset, row);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "realm decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm select failed: " << e.what() << dendl;
    // 到达结果末尾仍未读到行时报告该域不存在。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 锁竞争时返回忙，调用者不能据此判定域不存在。
      return -EBUSY;
    }
    return -EIO;
  }

  // 查询完成并释放连接后再交付域对象。
  info = std::move(row.info);
  // 需要修改时复用同一行的版本，避免再读一次产生不同快照。
  if (writer) {
    *writer = std::make_unique<SQLiteRealmWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 复用按名称查域的单行查询，调用者负责借连接和转换异常。
static void realm_select_by_name(const DoutPrefixProvider* dpp,
                                 sqlite::Connection& conn,
                                 std::string_view realm_name,
                                 RealmRow& row)
{
  auto& stmt = conn.statements["realm_sel_name"];
  // 当前连接首次按域名查询时编译唯一键查找语句。
  if (!stmt) {
    const std::string sql = fmt::format(schema::realm_select_name1, P1);
    stmt = sqlite::prepare_statement(dpp, conn.db.get(), sql);
  }
  auto binding = sqlite::stmt_binding{stmt.get()};
  // 精确绑定名称，不对输入进行通配符匹配。
  sqlite::bind_text(dpp, binding, P1, realm_name);

  auto reset = sqlite::stmt_execution{stmt.get()};
  // 没有匹配项时通过异常将完成状态交给两个调用入口。
  sqlite::eval1(dpp, reset);

  // 在归还语句前复制整行，标识查询也使用这一快照。
  read_realm_row(reset, row);
}

// 读取显式指定的域名，站点加载时可省略写入器。
int SQLiteConfigStore::read_realm_by_name(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view realm_name,
                                          RGWRealm& info,
                                          std::unique_ptr<sal::RealmWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_realm_by_name "}; dpp = &prefix;

  // 空名不能表示默认选择，默认查询另有入口。
  if (realm_name.empty()) {
    ldpp_dout(dpp, 0) << "requires a realm name" << dendl;
    return -EINVAL;
  }

  RealmRow row;
  try {
    // 持有连接期间完成名称解析与行复制。
    auto conn = impl->get(dpp);
    // 共享查询同时返回身份、周期和写入凭据。
    realm_select_by_name(dpp, *conn, realm_name, row);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "realm decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm select failed: " << e.what() << dendl;
    // 指定名称缺失时返回未找到，由站点加载方决定是否继续。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙不能据此判定名称不存在。
      return -EBUSY;
    }
    return -EIO;
  }

  // 成功后将完整配置移给调用者。
  info = std::move(row.info);
  // 仅为请求修改的调用方保留查询时的版本信息。
  if (writer) {
    *writer = std::make_unique<SQLiteRealmWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 站点未指定域名时，通过默认指向和域表的内连接读取配置。
int SQLiteConfigStore::read_default_realm(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          RGWRealm& info,
                                          std::unique_ptr<sal::RealmWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_realm "}; dpp = &prefix;

  RealmRow row;
  try {
    // 在同一次查询中解析映射和目标行，避免分两次读取。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["realm_sel_def"];
    // 默认域为全局选择，联表语句没有域键参数。
    if (!stmt) {
      static constexpr std::string_view sql = schema::realm_select_default0;
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto reset = sqlite::stmt_execution{stmt.get()};
    // 默认项缺失和指向已删除的域都会使查询得不到行。
    sqlite::eval1(dpp, reset);

    // 只解析联表结果中属于域表的列。
    read_realm_row(reset, row);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "realm decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm select failed: " << e.what() << dendl;
    // 上层可把默认域缺失视为无域配置继续加载。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 忙时应传播错误，不能触发无域回退。
      return -EBUSY;
    }
    return -EIO;
  }

  // 将联表选中的域交给站点配置加载流程。
  info = std::move(row.info);
  // 写入器绑定具体域，默认指向后续改变不会改变其目标。
  if (writer) {
    *writer = std::make_unique<SQLiteRealmWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 将域名解析为标识，不保留后续写入能力。
int SQLiteConfigStore::read_realm_id(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_name,
                                     std::string& realm_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_realm_id "}; dpp = &prefix;

  // 空名称不能作为反查键。
  if (realm_name.empty()) {
    ldpp_dout(dpp, 0) << "requires a realm name" << dendl;
    return -EINVAL;
  }

  try {
    // 复用连接上的按名查询缓存。
    auto conn = impl->get(dpp);

    RealmRow row;
    // 读取同一套域列，保证名称匹配规则与完整查询一致。
    realm_select_by_name(dpp, *conn, realm_name, row);

    // 只移出标识，其余列随临时行释放。
    realm_id = std::move(row.info.id);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "realm decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm select failed: " << e.what() << dendl;
    // 无匹配行时不改写输出标识。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 查询遇忙时由调用方稍后重试解析。
      return -EBUSY;
    }
    return -EIO;
  }

  return 0;
}

// 此后端没有周期变更广播渠道，明确返回不支持。
int SQLiteConfigStore::realm_notify_new_period(const DoutPrefixProvider* dpp,
                                               optional_yield y,
                                               const RGWPeriod& period)
{
  return -ENOTSUP;
}

// 不注册域监听器，也没有等待异步通知的对象。
auto SQLiteConfigStore::create_realm_watcher(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             const RGWRealm& realm)
  -> std::unique_ptr<RGWRealmWatcher>
{
  return nullptr;
}

// 按域名升序列出一页，游标表示上一页最后返回的名称。
int SQLiteConfigStore::list_realm_names(const DoutPrefixProvider* dpp,
                                        optional_yield y, const std::string& marker,
                                        std::span<std::string> entries,
                                        sal::ListResult<std::string>& result)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:list_realm_names "}; dpp = &prefix;

  try {
    // 在同一借用期内完成游标绑定和结果复制。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["realm_sel_names"];
    // 首次准备带严格下界和行数上限的名称查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::realm_select_names2, P1, P2);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 排除游标本身，空串起点可覆盖所有合法非空名称。
    sqlite::bind_text(dpp, binding, P1, marker);
    // 上限按字符串槽位数计，调用者需提供至少一个槽位。
    sqlite::bind_int(dpp, binding, P2, entries.size());

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 结果视图借用调用者的缓冲区，连接归还后仍可访问。
    read_text_rows(dpp, reset, entries, result);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "realm select failed: " << e.what() << dendl;
    // 忙时本页未成功完成，不应用部分结果推进游标。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// Period

// 单独保存某一期的完整周期快照，不在此处切换域的当前周期。
int SQLiteConfigStore::create_period(const DoutPrefixProvider* dpp,
                                     optional_yield y, bool exclusive,
                                     const RGWPeriod& info)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:create_period "}; dpp = &prefix;

  // 缺少周期标识时即使有期号也无法定位联合键。
  if (info.id.empty()) {
    ldpp_dout(dpp, 0) << "period cannot have an empty id" << dendl;
    return -EINVAL;
  }

  bufferlist bl;
  // 先编码整个周期，读取方仅凭 Data 就能恢复配置。
  encode(info, bl);
  // 视图显式携带字节长度，底层缓冲区保持到语句清除绑定之后。
  const auto data = std::string_view{bl.c_str(), bl.length()};

  try {
    // 按是否允许覆盖选择连接上的周期写入语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占模式允许同一标识新增期号，禁止重复写同一期。
    if (exclusive) {
      stmt = &conn->statements["period_ins"];
      // 首次插入时为联合键、所属域和编码数据准备四个参数。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::period_insert4,
                                            P1, P2, P3, P4);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 非独占写只替换联合键对应的那一期。
      stmt = &conn->statements["period_ups"];
      // 缓存缺失才编译冲突时更新所属域和数据的语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::period_upsert4,
                                            P1, P2, P3, P4);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 标识与期号一起决定本次写入的目标行。
    sqlite::bind_text(dpp, binding, P1, info.id);
    sqlite::bind_int(dpp, binding, P2, info.epoch);
    // 所属域列受外键约束，完整配置按编码字节数写入。
    sqlite::bind_text(dpp, binding, P3, info.realm_id);
    sqlite::bind_text(dpp, binding, P4, data);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 创建初始周期时，写入完成后上层还需另行切换域的当前周期。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period insert failed: " << e.what() << dendl;
    // 所属域不存在导致的外键失败按参数错误返回。
    if (e.code() == sqlite::errc::foreign_key_constraint) {
      return -EINVAL; // refers to nonexistent RealmID
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙时不在当前调用内重试。
      return -EBUSY;
    }
    // 此处未单独转换联合主键冲突，独占重写同一期也会返回通用错误。
    return -EIO;
  }
  return 0;
}

// 在借入的连接上按周期标识和指定期号精确查询。
static void period_select_epoch(const DoutPrefixProvider* dpp,
                                sqlite::Connection& conn,
                                std::string_view id, uint32_t epoch,
                                RGWPeriod& row)
{
  auto& stmt = conn.statements["period_sel_epoch"];
  // 首次准备同时限定两个键列的查询。
  if (!stmt) {
    const std::string sql = fmt::format(schema::period_select_epoch2, P1, P2);
    stmt = sqlite::prepare_statement(dpp, conn.db.get(), sql);
  }
  auto binding = sqlite::stmt_binding{stmt.get()};
  // 两个参数都参与等值匹配，不允许用较新期替代缺失的期号。
  sqlite::bind_text(dpp, binding, P1, id);
  sqlite::bind_int(dpp, binding, P2, epoch);

  auto reset = sqlite::stmt_execution{stmt.get()};
  // 要求至少命中这一期，否则将完成状态抛给外层。
  sqlite::eval1(dpp, reset);

  // 从命中行解码完整快照，出错时由调用入口收尾。
  read_period_row(reset, row);
}

// 通过期号降序取首行来确定某一周期的最新快照。
static void period_select_latest(const DoutPrefixProvider* dpp,
                                 sqlite::Connection& conn,
                                 std::string_view id, RGWPeriod& row)
{
  auto& stmt = conn.statements["period_sel_latest"];
  // 最新期查询与指定期号查询使用不同的语句缓存项。
  if (!stmt) {
    const std::string sql = fmt::format(schema::period_select_latest1, P1);
    stmt = sqlite::prepare_statement(dpp, conn.db.get(), sql);
  }
  auto binding = sqlite::stmt_binding{stmt.get()};
  // 仅限定周期标识，最大期号由数据库在该标识内选取。
  sqlite::bind_text(dpp, binding, P1, id);

  auto reset = sqlite::stmt_execution{stmt.get()};
  // 该标识没有任何期号时无法取得首行。
  sqlite::eval1(dpp, reset);

  // 直接解码排序选中的行，无需再按期号查询。
  read_period_row(reset, row);
}

// 根据可选期号选择历史快照或当前可查的最新一期。
int SQLiteConfigStore::read_period(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view period_id,
                                   std::optional<uint32_t> epoch,
                                   RGWPeriod& info)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_period "}; dpp = &prefix;

  // 不能跨所有周期直接求最大期号。
  if (period_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a period id" << dendl;
    return -EINVAL;
  }

  try {
    // 两条查询路径均在借出的连接上同步执行。
    auto conn = impl->get(dpp);
    // 判断可选值是否存在，显式传零也会精确查询零。
    if (epoch) {
      period_select_epoch(dpp, *conn, period_id, *epoch, info);
    } else {
      // 站点加载当前周期时省略期号，按存量行选择最新一期。
      period_select_latest(dpp, *conn, period_id, info);
    }
  // 找到行但配置解码失败，不能当作周期不存在。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "period decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period select failed: " << e.what() << dendl;
    // 空结果映射为未找到，站点加载可据此尝试本地区域组。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙需要向上传播，不能触发配置回退。
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 移除指定周期的所有期号，域表中的当前周期字段不随之清空。
int SQLiteConfigStore::delete_period(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view period_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:delete_period "}; dpp = &prefix;

  // 拒绝用空标识发起整组删除。
  if (period_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a period id" << dendl;
    return -EINVAL;
  }

  try {
    // 保持连接独占直到取出本次删除的计数。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["period_del"];
    // 删除语句只需要一个标识参数。
    if (!stmt) {
      const std::string sql = fmt::format(schema::period_delete1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 不附加期号限制，覆盖该周期的所有快照。
    sqlite::bind_text(dpp, binding, P1, period_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 同一条语句完成整组删除。
    sqlite::eval0(dpp, reset);

    // 只要有一期被删除就算成功，零行才报告不存在。
    if (!::sqlite3_changes(conn->db.get())) {
      return -ENOENT;
    }
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period delete failed: " << e.what() << dendl;
    // 忙时交由上层重试，不在持有连接期间循环。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 此占位实现没有写库，成功返回也不代表维护了独立的最新期号记录。
int SQLiteConfigStore::update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                           std::string_view period_id, uint32_t epoch)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_latest_epoch "}; dpp = &prefix;
  // TODO: implement it later
  return 0;
}

// 按周期表的行分页返回标识，同一周期的多个期号可能重复出现。
int SQLiteConfigStore::list_period_ids(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       const std::string& marker,
                                       std::span<std::string> entries,
                                       sal::ListResult<std::string>& result)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:list_period_ids "}; dpp = &prefix;

  try {
    // 借出的连接仅用于读取当前页，跨页不保持事务。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["period_sel_ids"];
    // 初次准备按标识排序的查询，未使用去重或分组。
    if (!stmt) {
      const std::string sql = fmt::format(schema::period_select_ids2, P1, P2);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 严格大于游标会跳过上页末标识的其余同名行。
    sqlite::bind_text(dpp, binding, P1, marker);
    // 上限按行数计算，重复标识也占用缓冲区槽位。
    sqlite::bind_int(dpp, binding, P2, entries.size());

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 复制当前页并按是否填满决定续查标识。
    read_text_rows(dpp, reset, entries, result);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period select failed: " << e.what() << dendl;
    // 忙时不应把本次读取当作列表结束。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// ZoneGroup

// 用区域组行的身份和版本限制后续修改，避免覆盖其他调用已保存的配置。
class SQLiteZoneGroupWriter : public sal::ZoneGroupWriter {
  // 指向存储持有的连接池，置空后禁止再次修改。
  SQLiteImpl* impl;
  // 保存取得写入器时的版本，当前实现成功更新后未同步递增此值。
  int ver;
  // 用创建时生成的标签识别相同主键下的不同次创建。
  std::string tag;
  // 保存删除目标，调用方无需再次提供区域组信息。
  std::string zonegroup_id;
  // 保留原名称，用于阻止通过普通参数写入直接改名。
  std::string zonegroup_name;
 public:
  // 将传入的身份视图复制到写入器，查询行释放后仍能校验。
  SQLiteZoneGroupWriter(SQLiteImpl* impl, int ver, std::string tag,
                        std::string_view zonegroup_id,
                        std::string_view zonegroup_name)
    : impl(impl), ver(ver), tag(std::move(tag)),
      zonegroup_id(zonegroup_id), zonegroup_name(zonegroup_name)
  {}

  // 在行版本仍匹配时整体替换区域组配置和所属域。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneGroup& info) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zonegroup_write "}; dpp = &prefix;

    // 冲突或删除后的写入器不再访问连接池。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    // 编码前先核对身份，避免主键或名称与原目标不一致。
    if (zonegroup_id != info.id || zonegroup_name != info.name) {
      return -EINVAL; // can't modify zonegroup id or name directly
    }

    bufferlist bl;
    // 将成员区域等配置编码为可由读取端直接恢复的字节序列。
    encode(info, bl);
    // 按字节长度借用缓冲链，直到本次绑定被清除。
    const auto data = std::string_view{bl.c_str(), bl.length()};

    try {
      // 借出唯一连接，确保执行与读取影响行数之间没有其他操作插入。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zonegroup_upd"];
      // 首次编译的更新语句在匹配旧版本时将数据库版本加一。
      if (!stmt) {
        const std::string sql = fmt::format(schema::zonegroup_update5,
                                            P1, P2, P3, P4, P5);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 主键确定目标，所属域为空时写入 NULL。
      sqlite::bind_text(dpp, binding, P1, info.id);
      bind_text_or_null(dpp, binding, P2, info.realm_id);
      // 同一次更新写入编码内容，避免与所属域列分两步变化。
      sqlite::bind_text(dpp, binding, P3, data);
      // 核对版本号和创建标签，防止覆盖更新或同标识重建的行。
      sqlite::bind_int(dpp, binding, P4, ver);
      sqlite::bind_text(dpp, binding, P5, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 执行结束仍需检查是否有行满足条件。
      sqlite::eval0(dpp, reset);

      // 零行说明目标已消失或版本失配，须重新读取配置。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        // 使旧写入器失效，防止继续提交同一版本。
        impl = nullptr;
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zonegroup update failed: " << e.what() << dendl;
      // 外键拒绝不存在的所属域，调用方需要修正域标识。
      if (e.code() == sqlite::errc::foreign_key_constraint) {
        return -EINVAL; // refers to nonexistent RealmID
      } else if (e.code() == sqlite::errc::busy) {
        // 遇忙时版本凭据保留，可稍后再尝试。
        return -EBUSY;
      }
      return -EIO;
    }
    // 数据库版本已递增而本地 ver 未变，再次沿用原版本会失配。
    return 0;
  }

  // 通过独立语句修改可检索的区域组名。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneGroup& info, std::string_view new_name) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zonegroup_rename "}; dpp = &prefix;

    // 先拒绝已经作废的版本快照。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    // 调用者应传入改名前的身份，新名另行绑定。
    if (zonegroup_id != info.get_id() || zonegroup_name != info.get_name()) {
      return -EINVAL; // can't modify zonegroup id or name directly
    }
    // 拒绝把名称列改成无法用于按名读取的空串。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "zonegroup cannot have an empty name" << dendl;
      return -EINVAL;
    }

    try {
      // 在同一连接上完成改名和影响行数检查。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zonegroup_rename"];
      // 首次按名称列编译更新语句，该语句不重写 Data。
      if (!stmt) {
        const std::string sql = fmt::format(schema::zonegroup_rename4,
                                            P1, P2, P3, P4);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 主键指定原区域组，新名接受唯一约束检查。
      sqlite::bind_text(dpp, binding, P1, info.id);
      sqlite::bind_text(dpp, binding, P2, new_name);
      // 仅允许改动取得写入器时看到的版本。
      sqlite::bind_int(dpp, binding, P3, ver);
      sqlite::bind_text(dpp, binding, P4, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 执行名称列更新，编码内的旧名称仍可能被读出。
      sqlite::eval0(dpp, reset);

      // 未命中时停止使用该快照，不修改调用方对象。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        impl = nullptr;
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zonegroup rename failed: " << e.what() << dendl;
      // 名称被占用时可换用其他名称，原写入器未失效。
      if (e.code() == sqlite::errc::unique_constraint) {
        return -EEXIST; // Name already taken
      } else if (e.code() == sqlite::errc::busy) {
        // 数据库忙时只返回错误，不修改内存中的名称。
        return -EBUSY;
      }
      return -EIO;
    }
    // 这里只修改调用方的名称，写入器保存的旧名和版本均未更新。
    info.name = std::string{new_name};
    return 0;
  }

  // 依据保存的主键和版本删除区域组定义。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zonegroup_remove "}; dpp = &prefix;

    // 删除或冲突后再次调用会在借连接前失败。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    try {
      // 借用结束前读取本次删除计数，避免被其他语句覆盖。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zonegroup_del"];
      // 首次准备同时匹配身份和版本的删除语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::zonegroup_delete3,
                                            P1, P2, P3);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 使用构造时的主键，名称变化由版本条件检测。
      sqlite::bind_text(dpp, binding, P1, zonegroup_id);
      // 版本号和标签共同限制可删除的行。
      sqlite::bind_int(dpp, binding, P2, ver);
      sqlite::bind_text(dpp, binding, P3, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 删除定义不会连带清除默认映射表中的目标标识。
      sqlite::eval0(dpp, reset);

      // 删除已执行就丢弃写入能力，即使原行已被别人移除。
      impl = nullptr;
      // 零行按快照冲突报告，区别于重复使用失效写入器。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zonegroup delete failed: " << e.what() << dendl;
      // 执行遇忙时尚未清空池指针，允许调用方重试。
      if (e.code() == sqlite::errc::busy) {
        return -EBUSY;
      }
      return -EIO;
    }
    return 0;
  }
}; // SQLiteZoneGroupWriter


// 按域登记默认区域组，映射表不校验目标区域组是否存在。
int SQLiteConfigStore::write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                  optional_yield y, bool exclusive,
                                                  std::string_view realm_id,
                                                  std::string_view zonegroup_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:write_default_zonegroup_id "}; dpp = &prefix;

  try {
    // 从当前连接选取符合覆盖策略的映射语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占模式下已有相同非空域键会阻止插入。
    if (exclusive) {
      stmt = &conn->statements["def_zonegroup_ins"];
      // 首次准备双参数插入，分别接收域键和目标标识。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_zonegroup_insert2,
                                            P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 非独占模式用域键冲突触发目标更新。
      stmt = &conn->statements["def_zonegroup_ups"];
      // 替换语句与独占插入分别缓存，避免改变调用方的覆盖策略。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_zonegroup_upsert2,
                                            P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 无域时绑定 NULL，多个 NULL 不会触发普通文本主键冲突。
    bind_text_or_null(dpp, binding, P1, realm_id);
    // 目标标识直接绑定，此入口未检查区域组标识是否为空。
    sqlite::bind_text(dpp, binding, P2, zonegroup_id);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 只写默认选择，不创建或修改区域组定义。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zonegroup insert failed: " << e.what() << dendl;
    // 忙时单独返回，其余错误包括独占插入冲突均归为输入输出错误。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 按域查询默认区域组标识，无需解码区域组内容。
int SQLiteConfigStore::read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                 optional_yield y,
                                                 std::string_view realm_id,
                                                 std::string& zonegroup_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_zonegroup_id "}; dpp = &prefix;

  try {
    // 复用当前连接的单列查询。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_zonegroup_sel"];
    // 首次准备带域键等值条件的语句。
    if (!stmt) {
      const std::string sql = fmt::format(schema::default_zonegroup_select1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 空域会绑定为 NULL，等号条件无法匹配表中的 NULL。
    bind_text_or_null(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 单行查询没有结果时不会读取输出列。
    sqlite::eval1(dpp, reset);

    // 复制映射表的目标值，即使它已没有对应的区域组。
    zonegroup_id = sqlite::column_text(reset, 0);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zonegroup select failed: " << e.what() << dendl;
    // 没有满足域条件的映射时报告未找到。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 遇忙时保留输出标识，不将其视为无默认值。
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 删除指定域的默认区域组选择，保留区域组配置。
int SQLiteConfigStore::delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                   optional_yield y,
                                                   std::string_view realm_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:delete_default_zonegroup_id "}; dpp = &prefix;

  try {
    // 在同一连接上执行删除并核实是否命中。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_zonegroup_del"];
    // 首次按域键准备映射删除语句。
    if (!stmt) {
      const std::string sql = fmt::format(schema::default_zonegroup_delete1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 这里同样用等号比较，空域传入的 NULL 不会命中空值行。
    bind_text_or_null(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 删除仅作用于映射表，无需取得区域组写入器。
    sqlite::eval0(dpp, reset);

    // 无映射被删除时返回未找到。
    if (!::sqlite3_changes(conn->db.get())) {
      return -ENOENT;
    }
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zonegroup delete failed: " << e.what() << dendl;
    // 暂时无法删除时向调用方报告数据库忙。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// 创建或覆盖区域组，将可查询列与完整编码保存在同一行。
int SQLiteConfigStore::create_zonegroup(const DoutPrefixProvider* dpp,
                                        optional_yield y, bool exclusive,
                                        const RGWZoneGroup& info,
                                        std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:create_zonegroup "}; dpp = &prefix;

  // 缺少主键就无法确定覆盖目标。
  if (info.id.empty()) {
    ldpp_dout(dpp, 0) << "zonegroup cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 缺少名称时不能建立按名称查找的入口。
  if (info.name.empty()) {
    ldpp_dout(dpp, 0) << "zonegroup cannot have an empty name" << dendl;
    return -EINVAL;
  }

  // 新行和覆盖写都从版本一开始，以新标签隔离旧写入器。
  int ver = 1;
  auto tag = generate_version_tag(dpp->get_cct());

  bufferlist bl;
  // 编码整份区域组配置，包含按名查询时也会恢复的身份信息。
  encode(info, bl);
  // 显式携带字节长度，保证二进制内容不被零字节截断。
  const auto data = std::string_view{bl.c_str(), bl.length()};

  try {
    // 在借用的连接中按写入策略选择缓存项。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占创建不允许替换已有区域组。
    if (exclusive) {
      stmt = &conn->statements["zonegroup_ins"];
      // 第一次使用才为六列插入准备语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::zonegroup_insert6,
                                            P1, P2, P3, P4, P5, P6);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 允许覆盖时仅在主键相同时更新已有行。
      stmt = &conn->statements["zonegroup_ups"];
      // 首次准备覆盖语句，同时替换配置与版本凭据。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::zonegroup_upsert6,
                                            P1, P2, P3, P4, P5, P6);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 将主键和名称单独绑定，支持不解码就能检索。
    sqlite::bind_text(dpp, binding, P1, info.id);
    sqlite::bind_text(dpp, binding, P2, info.name);
    // 可空域关联与整份区域组数据一并写入。
    bind_text_or_null(dpp, binding, P3, info.realm_id);
    sqlite::bind_text(dpp, binding, P4, data);
    // 数据库和待返回的写入器使用相同的版本与标签。
    sqlite::bind_int(dpp, binding, P5, ver);
    sqlite::bind_text(dpp, binding, P6, tag);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 确认本次插入或覆盖完成后才可交付修改凭据。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup insert failed: " << e.what() << dendl;
    // 非空域必须能通过外键校验。
    if (e.code() == sqlite::errc::foreign_key_constraint) {
      return -EINVAL; // refers to nonexistent RealmID
    } else if (e.code() == sqlite::errc::primary_key_constraint) {
      // 独占插入命中已有标识时拒绝覆盖。
      return -EEXIST; // ID already taken
    } else if (e.code() == sqlite::errc::unique_constraint) {
      // 即使主键不同，名称唯一约束也会阻止重名。
      return -EEXIST; // Name already taken
    } else if (e.code() == sqlite::errc::busy) {
      // 忙时不产生供后续修改的写入器。
      return -EBUSY;
    }
    return -EIO;
  }

  // 仅在请求输出时转交本次版本和身份，连接已可归还池中。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneGroupWriter>(
        impl.get(), ver, std::move(tag), info.id, info.name);
  }
  return 0;
}

// 根据区域组标识读取配置和同一行的版本快照。
int SQLiteConfigStore::read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string_view zonegroup_id,
                                            RGWZoneGroup& info,
                                            std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_zonegroup_by_id "}; dpp = &prefix;

  // 拒绝空主键，默认查询需走独立入口。
  if (zonegroup_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a zonegroup id" << dendl;
    return -EINVAL;
  }

  ZoneGroupRow row;
  try {
    // 在借用期内完成取行与解码。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zonegroup_sel_id"];
    // 缓存缺失时准备按区域组主键筛选的查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zonegroup_select_id1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 标识作为独立参数绑定，不依赖名称是否改变。
    sqlite::bind_text(dpp, binding, P1, zonegroup_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 命中后才能按表列顺序访问编码和版本。
    sqlite::eval1(dpp, reset);

    // 在临时行中解码，避免失败时交付不完整配置。
    read_zonegroup_row(reset, row);
  // 数据损坏按读取错误上报，区别于查不到主键。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup select failed: " << e.what() << dendl;
    // 无结果行表示区域组标识不存在。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 锁竞争时让调用方稍后重查。
      return -EBUSY;
    }
    return -EIO;
  }

  // 仅在解码成功后移交区域组配置。
  info = std::move(row.info);
  // 写入器与刚返回的配置共享同一次查询的版本依据。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneGroupWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 按唯一名称定位区域组，返回内容取自编码列。
int SQLiteConfigStore::read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                              optional_yield y,
                                              std::string_view zonegroup_name,
                                              RGWZoneGroup& info,
                                              std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_zonegroup_by_name "}; dpp = &prefix;

  // 显式名称查询不接受空串。
  if (zonegroup_name.empty()) {
    ldpp_dout(dpp, 0) << "requires a zonegroup name" << dendl;
    return -EINVAL;
  }

  ZoneGroupRow row;
  try {
    // 借用连接直到名称匹配行解析完毕。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zonegroup_sel_name"];
    // 初次编译按名称筛选的全列查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zonegroup_select_name1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 这里比较 Name 列，未检查编码中的名称是否相同。
    sqlite::bind_text(dpp, binding, P1, zonegroup_name);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 要求取得一条匹配记录，空结果交由异常分支处理。
    sqlite::eval1(dpp, reset);

    // 从 Data 恢复配置，改名只改名称列时可能读出旧名。
    read_zonegroup_row(reset, row);
  // 编码解析错误不应触发按其他名称重查。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup select failed: " << e.what() << dendl;
    // 名称未命中时向调用方报告缺失。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙时无法判断该名称是否存在。
      return -EBUSY;
    }
    return -EIO;
  }

  // 输出的是解码结果，未用查询参数覆盖其中的名称。
  info = std::move(row.info);
  // 可选写入器也以解码所得身份作为后续校验依据。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneGroupWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 通过默认映射直接读取区域组，当前查询未使用传入的域标识。
int SQLiteConfigStore::read_default_zonegroup(const DoutPrefixProvider* dpp,
                                              optional_yield y,
                                              std::string_view realm_id,
                                              RGWZoneGroup& info,
                                              std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_zonegroup "}; dpp = &prefix;

  ZoneGroupRow row;
  try {
    // 在一个连接中联表取得定义和版本。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zonegroup_sel_def"];
    // SQL 没有域参数，多条默认映射命中时只取其中一条。
    if (!stmt) {
      static constexpr std::string_view sql = schema::zonegroup_select_default0;
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto reset = sqlite::stmt_execution{stmt.get()};
    // 映射不存在或找不到对应定义都可能导致空结果。
    sqlite::eval1(dpp, reset);

    // 只解码联表投影出的区域组行。
    read_zonegroup_row(reset, row);
  // 损坏的配置按读取失败返回，不能视为未设置默认项。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup select failed: " << e.what() << dendl;
    // 无可关联的默认区域组时报告未找到。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 忙时不回退到其他区域组。
      return -EBUSY;
    }
    return -EIO;
  }

  // 将实际选中的配置移出临时行。
  info = std::move(row.info);
  // 可选写入器约束具体区域组，不负责更新默认映射。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneGroupWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 分页读取区域组的名称列，无需解析完整配置。
int SQLiteConfigStore::list_zonegroup_names(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            const std::string& marker,
                                            std::span<std::string> entries,
                                            sal::ListResult<std::string>& result)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:list_zonegroup_names "}; dpp = &prefix;

  try {
    // 每页独立借用连接，两页之间可以发生改名。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zonegroup_sel_names"];
    // 缓存按名称严格递增且限制行数的查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zonegroup_select_names2, P1, P2);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    // 两个局部句柄分别负责清除参数和复位游标，异常退出时也生效。
    auto binding = sqlite::stmt_binding{stmt.get()};
    auto reset = sqlite::stmt_execution{stmt.get()};

    // 上一页末名作为排他下界，容量按可写的名称个数计。
    sqlite::bind_text(dpp, binding, P1, marker);
    sqlite::bind_int(dpp, binding, P2, entries.size());

    // 将命中的名称复制到调用方空间，并返回有效区间与续查键。
    read_text_rows(dpp, reset, entries, result);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zonegroup select failed: " << e.what() << dendl;
    // 忙时本页没有成功交付，不能认定已经遍历完毕。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// Zone

// 区域写入器用读取时的身份和版本校验后续参数变更。
class SQLiteZoneWriter : public sal::ZoneWriter {
  // 借用存储的连接池，置空表示此写入器不能再提交修改。
  SQLiteImpl* impl;
  // 记录下次条件更新应匹配的版本号。
  int ver;
  // 以随机标签区分同一标识被覆盖或重建前后的区域。
  std::string tag;
  // 固定区域主键，删除时直接使用。
  std::string zone_id;
  // 记住原名称，普通写入不得借修改参数绕过改名接口。
  std::string zone_name;
 public:
  // 复制区域身份并接管版本标签，不持有读取时的连接。
  SQLiteZoneWriter(SQLiteImpl* impl, int ver, std::string tag,
                   std::string_view zone_id, std::string_view zone_name)
    : impl(impl), ver(ver), tag(std::move(tag)),
      zone_id(zone_id), zone_name(zone_name)
  {}

  // 用条件更新保存本地区域参数和可选的所属域。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneParams& info) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zone_write "}; dpp = &prefix;

    // 先阻止使用已冲突或已删除的快照。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    // 标识或名称被直接改动时不允许写入整份编码。
    if (zone_id != info.id || zone_name != info.name) {
      return -EINVAL; // can't modify zone id or name directly
    }

    bufferlist bl;
    // 编码区域参数，后续读取从这份数据恢复配置。
    encode(info, bl);
    // 保持编码缓冲区存活，供 SQLite 按指定字节数借用。
    const auto data = std::string_view{bl.c_str(), bl.length()};

    try {
      // 持有连接直到读出本次更新影响的行数。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zone_upd"];
      // 首次准备按旧版本匹配并递增版本的参数更新语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::zone_update5,
                                            P1, P2, P3, P4, P5);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 按区域标识定位，所属域为空时允许解除关联。
      sqlite::bind_text(dpp, binding, P1, info.id);
      bind_text_or_null(dpp, binding, P2, info.realm_id);
      // 在同一次更新中保存完整编码，避免与关联列分开写。
      sqlite::bind_text(dpp, binding, P3, data);
      // 绑定旧版本与创建标签，过期写入无法命中当前行。
      sqlite::bind_int(dpp, binding, P4, ver);
      sqlite::bind_text(dpp, binding, P5, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 执行完成只说明语句结束，还要核对是否实际更新。
      sqlite::eval0(dpp, reset);

      // 零行时将快照作废，调用方需重新读取后再修改。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        impl = nullptr;
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zone update failed: " << e.what() << dendl;
      // 外键失败表明所选域无效，应修正所属域。
      if (e.code() == sqlite::errc::foreign_key_constraint) {
        return -EINVAL; // refers to nonexistent RealmID
      } else if (e.code() == sqlite::errc::busy) {
        // 数据库忙时未推进本地版本，保留重试机会。
        return -EBUSY;
      }
      return -EIO;
    }
    // 成功命中后跟进数据库版本，允许该写入器继续修改参数。
    ++ver;
    return 0;
  }

  // 尝试按旧版本改名，当前参数名排列与四参数模板不一致。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneParams& info, std::string_view new_name) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zone_rename "}; dpp = &prefix;

    // 已经失效的写入器不能再发起改名。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    // 调用者传入的参数仍须保留原身份。
    if (zone_id != info.id || zone_name != info.name) {
      return -EINVAL; // can't modify zone id or name directly
    }
    // 新名称必须可供后续按名查询。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "zonegroup cannot have an empty name" << dendl;
      return -EINVAL;
    }

    try {
      // 借用连接并查找独立的区域改名语句。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zone_rename"];
      // 仅在本连接第一次改名时展开 SQL 模板。
      if (!stmt) {
        // 此处重复传入 P2，使名称与版本共用占位符，标签位置变为 P3。
        const std::string sql = fmt::format(schema::zone_rename4, P1, P2, P2, P3);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 前两项按主键和新名称绑定。
      sqlite::bind_text(dpp, binding, P1, info.id);
      sqlite::bind_text(dpp, binding, P2, new_name);
      // 此时 P3 实际对应标签条件，接下来的 P4 在语句中不存在。
      sqlite::bind_int(dpp, binding, P3, ver);
      // 底层查不到 P4 会抛出异常，当前路径在执行更新前就退出。
      sqlite::bind_text(dpp, binding, P4, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 只有全部参数绑定成功才会真正改写名称列。
      sqlite::eval0(dpp, reset);

      // 若执行后没有匹配行，废弃原版本并报告冲突。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        impl = nullptr;
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zone rename failed: " << e.what() << dendl;
      // 名称唯一约束失败时保留原名称。
      if (e.code() == sqlite::errc::unique_constraint) {
        return -EEXIST; // Name already taken
      } else if (e.code() == sqlite::errc::busy) {
        // 单独传递数据库忙，普通绑定错误落入下方通用错误。
        return -EBUSY;
      }
      return -EIO;
    }
    // 只有更新命中后才改调用方名称并推进版本，缓存的 zone_name 未改。
    info.name = std::string{new_name};
    ++ver;
    return 0;
  }

  // 用写入器持有的身份和版本删除区域定义。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    Prefix prefix{*dpp, "dbconfig:sqlite:zone_remove "}; dpp = &prefix;

    // 先拒绝已失效的删除凭据。
    if (!impl) {
      return -EINVAL; // can't write after conflict or delete
    }
    try {
      // 借连接以保证下方计数来自本次删除。
      auto conn = impl->get(dpp);
      auto& stmt = conn->statements["zone_del"];
      // 缓存未命中时编译含版本校验的删除语句。
      if (!stmt) {
        const std::string sql = fmt::format(schema::zone_delete3, P1, P2, P3);
        stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
      auto binding = sqlite::stmt_binding{stmt.get()};
      // 固定主键和两列版本条件共同限定目标。
      sqlite::bind_text(dpp, binding, P1, zone_id);
      sqlite::bind_int(dpp, binding, P2, ver);
      sqlite::bind_text(dpp, binding, P3, tag);

      auto reset = sqlite::stmt_execution{stmt.get()};
      // 执行删除不会清理单独保存的默认区域指向。
      sqlite::eval0(dpp, reset);

      // 语句正常结束后即使没有删到行也不再复用此写入器。
      impl = nullptr;
      // 零行时将已删除和版本失配统一视为快照冲突。
      if (!::sqlite3_changes(conn->db.get())) { // VersionNumber/Tag mismatch
        return -ECANCELED;
      }
    } catch (const sqlite::error& e) {
      ldpp_dout(dpp, 20) << "zone delete failed: " << e.what() << dendl;
      // 遇忙时尚未执行失效赋值，可再次尝试。
      if (e.code() == sqlite::errc::busy) {
        return -EBUSY;
      }
      return -EIO;
    }
    return 0;
  }
}; // SQLiteZoneWriter


// 为域登记默认区域标识，映射和区域定义分别维护。
int SQLiteConfigStore::write_default_zone_id(const DoutPrefixProvider* dpp,
                                             optional_yield y, bool exclusive,
                                             std::string_view realm_id,
                                             std::string_view zone_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:write_default_zone_id "}; dpp = &prefix;

  // 目标区域标识必须非空，取消选择走删除接口。
  if (zone_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a zone id" << dendl;
    return -EINVAL;
  }

  try {
    // 按本次覆盖策略取用连接上的预编译语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占写只插入，不切换已有非空域键的目标。
    if (exclusive) {
      stmt = &conn->statements["def_zone_ins"];
      // 首次准备接收域键和区域标识的插入语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_zone_insert2, P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 非独占写在域键冲突时改为更新目标。
      stmt = &conn->statements["def_zone_ups"];
      // 覆盖语句另行缓存，不能复用独占插入的冲突策略。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::default_zone_upsert2, P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 空域键写作 NULL，不会像非空键一样触发唯一冲突。
    bind_text_or_null(dpp, binding, P1, realm_id);
    // 目标列没有指向区域表的外键，此处不验证定义是否存在。
    sqlite::bind_text(dpp, binding, P2, zone_id);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 完成本次默认映射写入，不更改区域参数。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zone insert failed: " << e.what() << dendl;
    // 仅数据库忙单独转换，主键冲突等其余错误返回通用错误。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 读取指定域的默认区域标识，查询结果仅来自映射表。
int SQLiteConfigStore::read_default_zone_id(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string_view realm_id,
                                            std::string& zone_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_zone_id "}; dpp = &prefix;

  try {
    // 每次读取独立借用连接，不跨调用保留游标。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_zone_sel"];
    // 首次编译以域键为等值条件的单列查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::default_zone_select1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 空域绑定 NULL，等号不会选出域键为 NULL 的记录。
    bind_text_or_null(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 未取得行时通过完成状态通知异常分支。
    sqlite::eval1(dpp, reset);

    // 复制目标标识，不验证该区域是否仍存在。
    zone_id = sqlite::column_text(reset, 0);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zone select failed: " << e.what() << dendl;
    // 条件未匹配与目标区域被删除是两种情况，此处只判断前者。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 遇忙时无法取得默认标识，留给调用者重试。
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 取消指定域的默认区域选择，区域参数仍可单独读取。
int SQLiteConfigStore::delete_default_zone_id(const DoutPrefixProvider* dpp,
                                              optional_yield y,
                                              std::string_view realm_id)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:delete_default_zone_id "}; dpp = &prefix;

  try {
    // 在连接归还前完成删除与结果判定。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["def_zone_del"];
    // 首次准备只按域键删除映射的语句。
    if (!stmt) {
      const std::string sql = fmt::format(schema::default_zone_delete1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 空域键在等值删除条件下也不会命中 NULL 行。
    bind_text_or_null(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 执行映射删除无需获取目标区域的版本。
    sqlite::eval0(dpp, reset);

    // 没有对应选择时以未找到结束。
    if (!::sqlite3_changes(conn->db.get())) {
      return -ENOENT;
    }
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "default zone delete failed: " << e.what() << dendl;
    // 数据库忙与映射缺失分别返回。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// 创建或覆盖区域参数，并为后续修改建立新的版本凭据。
int SQLiteConfigStore::create_zone(const DoutPrefixProvider* dpp,
                                   optional_yield y, bool exclusive,
                                   const RGWZoneParams& info,
                                   std::unique_ptr<sal::ZoneWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:create_zone "}; dpp = &prefix;

  // 需要稳定的区域标识作为插入或覆盖的主键。
  if (info.id.empty()) {
    ldpp_dout(dpp, 0) << "zone cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 区域名必须非空才能用于站点的按名加载。
  if (info.name.empty()) {
    ldpp_dout(dpp, 0) << "zone cannot have an empty name" << dendl;
    return -EINVAL;
  }

  // 新版本号从一开始，覆盖原行时用新标签隔离旧快照。
  int ver = 1;
  auto tag = generate_version_tag(dpp->get_cct());

  bufferlist bl;
  // 先编码包括身份在内的整份参数，读取时无需逐列拼装。
  encode(info, bl);
  // 保留缓冲链拥有的存储，视图按字节长度传递给绑定函数。
  const auto data = std::string_view{bl.c_str(), bl.length()};

  try {
    // 在同一连接上选择插入或覆盖所用的缓存语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占创建要求区域标识和名称均可用。
    if (exclusive) {
      stmt = &conn->statements["zone_ins"];
      // 第一次插入时为查询列、编码和版本准备六个参数。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::zone_insert6,
                                            P1, P2, P3, P4, P5, P6);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 非独占写允许按区域标识替换整份配置。
      stmt = &conn->statements["zone_ups"];
      // 覆盖语句只处理主键冲突，仍受名称唯一约束限制。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::zone_upsert6,
                                            P1, P2, P3, P4, P5, P6);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 身份分列保存，支持直接按标识或名称查询。
    sqlite::bind_text(dpp, binding, P1, info.id);
    sqlite::bind_text(dpp, binding, P2, info.name);
    // 无所属域时使用 NULL，完整参数按原编码写入。
    bind_text_or_null(dpp, binding, P3, info.realm_id);
    sqlite::bind_text(dpp, binding, P4, data);
    // 将初始版本和标签一起存入区域行。
    sqlite::bind_int(dpp, binding, P5, ver);
    sqlite::bind_text(dpp, binding, P6, tag);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 写入成功是返回对应写入器的前提。
    sqlite::eval0(dpp, reset);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zone insert failed: " << e.what() << dendl;
    // 非空域键没有对应域时返回参数错误。
    if (e.code() == sqlite::errc::foreign_key_constraint) {
      return -EINVAL; // refers to nonexistent RealmID
    } else if (e.code() == sqlite::errc::primary_key_constraint) {
      // 已有主键阻止独占创建。
      return -EEXIST; // ID already taken
    } else if (e.code() == sqlite::errc::unique_constraint) {
      // 其他区域占用名称时也向调用者报告已存在。
      return -EEXIST; // Name already taken
    } else if (e.code() == sqlite::errc::busy) {
      // 暂时无法写入时不返回新的版本凭据。
      return -EBUSY;
    }
    return -EIO;
  }

  // 仅在调用者需要时交付写入器，内部复制身份并接收标签。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneWriter>(
        impl.get(), ver, std::move(tag), info.id, info.name);
  }
  return 0;
}

// 按主键读取区域参数，可同时取得同一快照的写入器。
int SQLiteConfigStore::read_zone_by_id(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view zone_id,
                                       RGWZoneParams& info,
                                       std::unique_ptr<sal::ZoneWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_zone_by_id "}; dpp = &prefix;

  // 空主键不会触发默认区域选择。
  if (zone_id.empty()) {
    ldpp_dout(dpp, 0) << "requires a zone id" << dendl;
    return -EINVAL;
  }

  ZoneRow row;
  try {
    // 借用连接直到完整参数和版本都已从行内取出。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zone_sel_id"];
    // 缓存缺失时准备按标识读取区域全列的查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zone_select_id1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 使用主键定位，不依赖区域的当前名称。
    sqlite::bind_text(dpp, binding, P1, zone_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 必须命中一行后才能读取编码内容。
    sqlite::eval1(dpp, reset);

    // 在临时行解码，下面只转换 SQLite 错误，解码异常可向外传播。
    read_zone_row(reset, row);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zone select failed: " << e.what() << dendl;
    // 没有此主键时保持调用方输出不变。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙时不能判定区域不存在。
      return -EBUSY;
    }
    return -EIO;
  }

  // 行解析成功后才移交区域参数。
  info = std::move(row.info);
  // 若要继续修改，用这次读取的标签和版本构造写入器。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 站点显式指定区域名时从名称列查找对应参数。
int SQLiteConfigStore::read_zone_by_name(const DoutPrefixProvider* dpp,
                                         optional_yield y,
                                         std::string_view zone_name,
                                         RGWZoneParams& info,
                                         std::unique_ptr<sal::ZoneWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_zone_by_name "}; dpp = &prefix;

  // 空名称不在此处解析为默认区域。
  if (zone_name.empty()) {
    ldpp_dout(dpp, 0) << "requires a zone name" << dendl;
    return -EINVAL;
  }

  ZoneRow row;
  try {
    // 取出连接上的名称查询，游标只在此次借用期间有效。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zone_sel_name"];
    // 首次按唯一名称准备整行查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zone_select_name1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 将区域名作为等值条件，不添加所属域过滤。
    sqlite::bind_text(dpp, binding, P1, zone_name);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 单行查询未命中时由异常分支转换结果。
    sqlite::eval1(dpp, reset);

    // 从编码内容取得实际参数，此入口未捕获缓冲区解码异常。
    read_zone_row(reset, row);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zone select failed: " << e.what() << dendl;
    // 显式指定的名称缺失时返回未找到。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 无法读取时单独报告数据库忙，避免误判名称缺失。
      return -EBUSY;
    }
    return -EIO;
  }

  // 返回的名称来自编码列，未用检索键重写。
  info = std::move(row.info);
  // 写入器使用本次解析出的身份和同一行的版本。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 站点可传入域标识请求默认区域，当前联表查询不使用该参数。
int SQLiteConfigStore::read_default_zone(const DoutPrefixProvider* dpp,
                                         optional_yield y,
                                         std::string_view realm_id,
                                         RGWZoneParams& info,
                                         std::unique_ptr<sal::ZoneWriter>* writer)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_default_zone "}; dpp = &prefix;

  ZoneRow row;
  try {
    // 在同一次查询中解析默认指向及对应的区域定义。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zone_sel_def"];
    // 语句没有域占位符，也没有规定多个有效映射的选择顺序。
    if (!stmt) {
      static constexpr std::string_view sql = schema::zone_select_default0;
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto reset = sqlite::stmt_execution{stmt.get()};
    // 只需取得首个联表结果，没有可关联的区域就进入缺失分支。
    sqlite::eval1(dpp, reset);

    // 直接解码区域行，缓冲区异常不在下方 SQLite 捕获范围内。
    read_zone_row(reset, row);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zone select failed: " << e.what() << dendl;
    // 无有效默认项时返回未找到，站点可按是否显式指定域决定回退。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 忙时不应据此创建新的默认区域。
      return -EBUSY;
    }
    return -EIO;
  }

  // 只交付查询实际选中的区域参数。
  info = std::move(row.info);
  // 后续条件写作用于该区域本身，不改变默认映射。
  if (writer) {
    *writer = std::make_unique<SQLiteZoneWriter>(
        impl.get(), row.ver, std::move(row.tag), info.id, info.name);
  }
  return 0;
}

// 按区域名称列分页，列举过程无需解码参数。
int SQLiteConfigStore::list_zone_names(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       const std::string& marker,
                                       std::span<std::string> entries,
                                       sal::ListResult<std::string>& result)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:list_zone_names "}; dpp = &prefix;

  try {
    // 每次只借连接读取一页，页间不保留数据库快照。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["zone_sel_names"];
    // 首次准备按名称排序且限定行数的查询。
    if (!stmt) {
      const std::string sql = fmt::format(schema::zone_select_names2, P1, P2);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 从上页末名之后开始，以缓冲区的元素个数限制行数。
    sqlite::bind_text(dpp, binding, P1, marker);
    sqlite::bind_int(dpp, binding, P2, entries.size());

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 将名称写入调用方缓冲区，满页时记录续查起点。
    read_text_rows(dpp, reset, entries, result);
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "zone select failed: " << e.what() << dendl;
    // 遇忙时本页未成功结束，不能把部分输出当作完整一页。
    if (e.code() == sqlite::errc::busy) {
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}


// PeriodConfig

// 按域读取单独保存的周期配置，与按期号选择周期快照分开。
int SQLiteConfigStore::read_period_config(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view realm_id,
                                          RGWPeriodConfig& info)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:read_period_config "}; dpp = &prefix;

  try {
    // 在借出的连接上查找只返回编码列的语句。
    auto conn = impl->get(dpp);
    auto& stmt = conn->statements["period_conf_sel"];
    // 首次查询时用参数名填入模板中的域键位置。
    if (!stmt) {
      const std::string sql = fmt::format(schema::period_config_select1, P1);
      stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
    }
    auto binding = sqlite::stmt_binding{stmt.get()};
    // 域键直接按文本绑定，未调用空串转 NULL 的辅助函数。
    sqlite::bind_text(dpp, binding, P1, realm_id);

    auto reset = sqlite::stmt_execution{stmt.get()};
    // 要求存在对应的配置行，再访问其数据列。
    sqlite::eval1(dpp, reset);

    // 投影只有 Data，故从第零列按字节数复制编码。
    std::string data = sqlite::column_text(reset, 0);
    // 临时缓冲链借用字符串的存储，解码在该存储释放前完成。
    bufferlist bl = bufferlist::static_from_string(data);
    auto p = bl.cbegin();
    // 直接解码到输出对象，调用方应在返回成功后才使用结果。
    decode(info, p);

  // 配置行存在但不能解码时报告读取错误。
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "period config decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period config select failed: " << e.what() << dendl;
    // 找不到该域的周期配置时返回未找到。
    if (e.code() == sqlite::errc::done) {
      return -ENOENT;
    } else if (e.code() == sqlite::errc::busy) {
      // 暂时无法查询时不把配置视作缺失。
      return -EBUSY;
    }
    return -EIO;
  }
  return 0;
}

// 为域独占创建或整体覆盖一份周期配置。
int SQLiteConfigStore::write_period_config(const DoutPrefixProvider* dpp,
                                           optional_yield y, bool exclusive,
                                           std::string_view realm_id,
                                           const RGWPeriodConfig& info)
{
  Prefix prefix{*dpp, "dbconfig:sqlite:write_period_config "}; dpp = &prefix;

  bufferlist bl;
  // 编码发生在下方异常捕获范围之外。
  encode(info, bl);
  // 按实际字节长度借用序列化结果，保留其中的零字节。
  const auto data = std::string_view{bl.c_str(), bl.length()};

  try {
    // 按写入模式从连接缓存中取得对应语句。
    auto conn = impl->get(dpp);
    sqlite::stmt_ptr* stmt = nullptr;
    // 独占创建时由域主键判定是否已经存在。
    if (exclusive) {
      stmt = &conn->statements["period_conf_ins"];
      // 未缓存时准备仅含域键和配置数据的插入语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::period_config_insert2, P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    } else {
      // 非独占写按域键替换原有编码内容。
      stmt = &conn->statements["period_conf_ups"];
      // 仅首次覆盖时编译冲突更新语句。
      if (!*stmt) {
        const std::string sql = fmt::format(schema::period_config_upsert2, P1, P2);
        *stmt = sqlite::prepare_statement(dpp, conn->db.get(), sql);
      }
    }
    auto binding = sqlite::stmt_binding{stmt->get()};
    // 域标识作为主键，编码内容作为单列值整体绑定。
    sqlite::bind_text(dpp, binding, P1, realm_id);
    sqlite::bind_text(dpp, binding, P2, data);

    auto reset = sqlite::stmt_execution{stmt->get()};
    // 语句完成表示域级配置已写入，不会推进任何周期的期号。
    sqlite::eval0(dpp, reset);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 20) << "period config decode failed: " << e.what() << dendl;
    return -EIO;
  } catch (const sqlite::error& e) {
    ldpp_dout(dpp, 20) << "period config insert failed: " << e.what() << dendl;
    // 独占创建命中已有配置时向上层报告冲突。
    if (e.code() == sqlite::errc::primary_key_constraint) {
      return -EEXIST;
    } else if (e.code() == sqlite::errc::busy) {
      // 数据库忙时交由调用者重试。
      return -EBUSY;
    }
    // 其他数据库错误包括域外键约束失败都走此返回值。
    return -EIO;
  }
  return 0;
}

namespace {

// 作为同步查询回调，将表结构版本写回迁移函数的局部变量。
int version_cb(void* user, int count, char** values, char** names)
{
  // 只接受单列结果，回调返回非零会让 SQLite 中止执行。
  if (count != 1) {
    return EINVAL;
  }
  // 在访问值之前确认首列确实是用户版本号。
  std::string_view name = names[0];
  if (name != "user_version") {
    return EINVAL;
  }
  // 从结果文本解析无符号整数，输出指针由发起查询的一方提供。
  std::string_view value = values[0];
  auto result = std::from_chars(value.begin(), value.end(),
                                *reinterpret_cast<uint32_t*>(user));
  // 数值无效或越界时终止查询，此处只检查错误码。
  if (result.ec != std::errc{}) {
    return static_cast<int>(result.ec);
  }
  // 返回零允许执行器正常结束本次查询。
  return 0;
}

// 在交付连接池前，将缺少的表结构变更放在同一事务内执行。
void apply_schema_migrations(const DoutPrefixProvider* dpp, sqlite3* db)
{
  // 外键开关按连接生效，须在开始迁移事务之前开启。
  sqlite::execute(dpp, db, "PRAGMA foreign_keys = ON", nullptr, nullptr);

  // initiate a transaction and read the current schema version
  // 新库从零开始，版本值表示已应用的迁移数量。
  uint32_t version = 0;
  // 开启事务并同步回填版本，回调期间局部变量始终有效。
  sqlite::execute(dpp, db, "BEGIN; PRAGMA user_version", version_cb, &version);

  // 保留起始值，用于判断本次是否真的执行了变更。
  const uint32_t initial_version = version;
  ldpp_dout(dpp, 4) << "current schema version " << version << dendl;

  // use the version as an index into schema::migrations
  // 直接按版本跳过已应用项，前提是库版本未超过迁移列表长度。
  auto m = std::next(schema::migrations.begin(), version);

  // 每成功执行一项才前进并累计版本，直到所有待升级项都完成。
  for (; m != schema::migrations.end(); ++m, ++version) {
    try {
      // 执行当前项的整组升级语句，暂不单独提交。
      sqlite::execute(dpp, db, m->up, nullptr, nullptr);
    } catch (const sqlite::error&) {
      ldpp_dout(dpp, -1) << "ERROR: schema migration failed on v" << version
          << ": " << m->description << dendl;
      // 失败时向工厂传播异常，跳过提交，未提交事务随连接关闭而回滚。
      throw;
    }
  }

  // 只有执行过新迁移才需要改写数据库版本。
  if (version > initial_version) {
    // update the user_version and commit the transaction
    // 版本标记与表结构在同一事务提交，避免只推进其中一方。
    const auto commit = fmt::format("PRAGMA user_version = {}; COMMIT", version);
    // 提交失败也会抛出异常，工厂不会交付尚未初始化完成的存储。
    sqlite::execute(dpp, db, commit.c_str(), nullptr, nullptr);

    ldpp_dout(dpp, 4) << "upgraded database schema to version " << version << dendl;
  } else {
    // nothing to commit
    // 没有待执行项时回滚只读事务，结束本次版本检查。
    sqlite::execute(dpp, db, "ROLLBACK", nullptr, nullptr);
  }
}

} // anonymous namespace


// 建立独享单连接的配置存储，并在首次借用时完成初始化。
auto create_sqlite_store(const DoutPrefixProvider* dpp, const std::string& uri)
  -> std::unique_ptr<config::SQLiteConfigStore>
{
  Prefix prefix{*dpp, "dbconfig:sqlite:create_sqlite_store "}; dpp = &prefix;

  // build the connection pool
  // 以 URI 方式读写打开，允许新建，单个连接不使用 SQLite 内部连接互斥。
  int flags = SQLITE_OPEN_CREATE | SQLITE_OPEN_URI | SQLITE_OPEN_READWRITE |
      SQLITE_OPEN_NOMUTEX;
  // 先保存打开参数，真正打开推迟到连接池首次借用。
  auto factory = sqlite::ConnectionFactory{uri, flags};

  // sqlite does not support concurrent writers. we enforce this limitation by
  // using a connection pool of size=1
  // 此池内读写都串行，其他存储实例或进程仍可能造成数据库忙。
  static constexpr size_t max_connections = 1;
  // 池锁保护连接借还，无空闲连接时等待者释放锁，被唤醒后重新检查。
  auto impl = std::make_unique<SQLiteImpl>(std::move(factory), max_connections);

  // open a connection to apply schema migrations
  // 首次借用触发打开数据库，失败则异常直接传给外层工厂调用者。
  auto conn = impl->get(dpp);
  // 迁移使用后续请求将复用的同一连接，外键设置也随之保留。
  apply_schema_migrations(dpp, conn->db.get());

  // 先将池移入存储，返回时局部借用句柄析构并把连接归还给该池。
  return std::make_unique<SQLiteConfigStore>(std::move(impl));
}

} // namespace rgw::dbstore::config
