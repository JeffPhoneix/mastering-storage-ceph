// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <errno.h>
#include <stdlib.h>
#include <string>
#include <sqlite3.h>
#include "rgw/driver/dbstore/common/dbstore.h"

using namespace rgw::store;

// 把 DBStore 的操作接口接到 SQLite，库实例管理连接，各操作实例复用连接并缓存自己的语句。
class SQLiteDB : public DB, virtual public DBOp {
  private:
    // 此指针在本实现中未用于加锁，执行宏使用的是 DBOp 的互斥锁。
    sqlite3_mutex *mutex = NULL;

  protected:
    // 借用网关上下文，创建库级和桶级操作时继续向下传递。
    CephContext *cct;

  public:
    // 基类留出的语句槽，具体操作通常声明自己的同名成员。
    sqlite3_stmt *stmt = NULL;
    // 保存命名占位符模板，每次准备或绑定先复制再使用。
    DBOpPrepareParams PrepareParams;

    // 操作实例接收已打开的句柄，同时保留数据库名用于推导表名。
    SQLiteDB(sqlite3 *dbi, std::string db_name, CephContext *_cct) : DB(db_name, _cct), cct(_cct) {
      db = (void*)dbi;
    }
    // 库实例先保存名称和上下文，初始化时再打开文件。
    SQLiteDB(std::string db_name, CephContext *_cct) : DB(db_name, _cct), cct(_cct) {
    }
    // 此析构体不关闭连接，显式销毁路径调用 closeDB。
    ~SQLiteDB() {}

    // 返回长度限制的类别编号，DB 构造时初始化 ObjChunkSize 调用的是基类实现。
    uint64_t get_blob_limit() override { return SQLITE_LIMIT_LENGTH; }
    // 以可创建文件的读写模式打开连接，返回保存在 db 中的句柄。
    void *openDB(const DoutPrefixProvider *dpp) override;
    // 尝试关闭后清空句柄，返回值不反映 SQLite 的关闭错误。
    int closeDB(const DoutPrefixProvider *dpp) override;
    // 注册账户、用户、桶和生命周期操作，桶内对象另行注册。
    int InitializeDBOps(const DoutPrefixProvider *dpp) override;

    // 按请求中的显式名称或库级默认值填充模板，有桶名才补对象相关名称。
    int InitPrepareParams(const DoutPrefixProvider *dpp, DBOpPrepareParams &p_params,
                          DBOpParams* params) override;

    // 直接执行 SQL，可选回调接收文本列，错误保留 SQLite 状态码。
    int exec(const DoutPrefixProvider *dpp, const char *schema,
        int (*callback)(void*,int,char**,char**));
    // 有回调时逐行同步传入语句和请求，只有 SQLITE_DONE 才返回成功。
    int Step(const DoutPrefixProvider *dpp, DBOpInfo &op, sqlite3_stmt *stmt,
        int (*cbk)(const DoutPrefixProvider *dpp, DBOpInfo &op, sqlite3_stmt *stmt));
    // 清空旧参数并复位游标，保留已编译的语句供下次绑定。
    int Reset(const DoutPrefixProvider *dpp, sqlite3_stmt *stmt);
    /* default value matches with sqliteDB style */

    // 初始化账户、用户、桶和配额表，不包含每桶对象表。
    int createTables(const DoutPrefixProvider *dpp) override;
    // 建立以账户编号为键的账户配置表。
    int createAccountTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 建立按桶名定位的父表，供对象和尾块引用。
    int createBucketTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 保存用户信息以及可检索的单组访问密钥列。
    int createUserTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 为指定桶建立对象头表，列桶与点查共用这张表。
    int createObjectTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 为该桶建立按写入标识、分段和块号区分的正文表。
    int createObjectDataTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 此入口选取 ObjectView 分支，建桶流程未调用它。
    int createObjectView(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 为插入的对象行计算同名版本的排序序号。
    int createObjectTableTrigger(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 建立独立配额表，账户和用户表仍各有配额列。
    int createQuotaTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 此处仅声明对象参数填充接口，本文件的准备流程实际使用 InitPrepareParams。
    void populate_object_params(const DoutPrefixProvider *dpp,
                                struct DBOpPrepareParams& p_params,
                                struct DBOpParams* params, bool data);

    // 分别建立生命周期任务表与扫描进度表。
    int createLCTables(const DoutPrefixProvider *dpp) override;

    // 删除指定账户表的全部内容及定义。
    int DeleteAccountTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 删除桶表本身，单桶删除另走 SQLRemoveBucket。
    int DeleteBucketTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 整表移除用户记录，不按用户编号筛选。
    int DeleteUserTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 以请求中的表名移除整个桶的对象头表。
    int DeleteObjectTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 移除桶的尾块表，不检查对象引用和等待期。
    int DeleteObjectDataTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 清理独立配额表的定义及记录。
    int DeleteQuotaTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 删除生命周期任务表，建头表失败时也会调用。
    int DeleteLCEntryTable(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 整表清除各索引的扫描进度。
    int DeleteLCHeadTable(const DoutPrefixProvider *dpp, DBOpParams *params);

    int ListAllBuckets(const DoutPrefixProvider *dpp, DBOpParams *params) override;
    int ListAllUsers(const DoutPrefixProvider *dpp, DBOpParams *params) override;
    int ListAllObjects(const DoutPrefixProvider *dpp, DBOpParams *params) override;
};

// 将一个桶的对象头、版本列表和尾块操作组织为一组。
class SQLObjectOp : public ObjectOp {
  private:
    // 保留连接变量的地址，组内操作借用同一连接。
    sqlite3 **sdb = NULL;
    // 用于构造各个对象操作的共享上下文。
    CephContext *cct;

  public:
    // 先接收连接和上下文，映射确认桶尚未注册时才初始化操作组。
    SQLObjectOp(sqlite3 **sdbi, CephContext *_cct) : sdb(sdbi), cct(_cct) {};
    // 组内操作由基类的共享指针管理，析构时不关闭连接。
    ~SQLObjectOp() {}

    // 创建各操作实例，实际 SQL 等到首次执行才准备。
    int InitializeObjectOps(std::string db_name, const DoutPrefixProvider *dpp);
};

// 以账户编号为冲突键写入整份账户配置。
class SQLInsertAccount : public SQLiteDB, public InsertAccountOp {
  private:
    // 借用库实例的连接地址，准备账户语句时解引用。
    sqlite3 **sdb = NULL;
    // 复用账户替换语句，具体账户值逐次绑定。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 将通用连接转为 SQLite 句柄，并保存原句柄槽供准备时检查。
    SQLInsertAccount(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 仅在已准备过账户写入时释放语句。
    ~SQLInsertAccount() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 确定目标账户表并编译整行替换语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 执行账户写入，返回状态而不回读记录。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 填入身份、联系信息、两级配额与各项数量上限。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按账户主键移除一行，保留账户表。
class SQLRemoveAccount : public SQLiteDB, public RemoveAccountOp {
  private:
    // 指向执行账户删除的共享连接。
    sqlite3 **sdb = NULL;
    // 缓存只带账户编号条件的删除语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 复用已打开的库，无需为删除账户另开连接。
    SQLRemoveAccount(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放删除语句，未使用的空槽可直接跳过。
    ~SQLRemoveAccount() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备账户编号等值删除。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 执行结束不报告命中行数。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 从账户信息中只取编号作为删除条件。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 支持从编号、名称或邮箱查找账户。
class SQLGetAccount : public SQLiteDB, public GetAccountOp {
  private:
    // 三种查询都借用这个连接地址。
    sqlite3 **sdb = NULL;
    // 保存默认的账户主键查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement
    // 名称筛选与编号筛选使用不同的命名参数。
    sqlite3_stmt *name_stmt = NULL; // Prepared statement to query by account name
    // 邮箱查询单独缓存，避免复用其他条件的语句。
    sqlite3_stmt *email_stmt = NULL; // Prepared statement to query by email

  public:
    // 将三种查找方式关联到同一数据库。
    SQLGetAccount(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 只释放实际准备过的查询，三种句柄可能分别为空。
    ~SQLGetAccount() {
      if (stmt)
        sqlite3_finalize(stmt);
      if (name_stmt)
        sqlite3_finalize(name_stmt);
      if (email_stmt)
        sqlite3_finalize(email_stmt);
    }
    // 根据请求类型编译一个查询分支。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 逐行回填同一账户输出，无匹配时不会触发行回调。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 选择对应的名称、邮箱或编号作为参数。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 将用户身份、权限、凭据和版本按用户编号写入。
class SQLInsertUser : public SQLiteDB, public InsertUserOp {
  private:
    // 通过库实例的句柄槽访问用户表所在连接。
    sqlite3 **sdb = NULL;
    // 缓存插入或替换用户整行的 SQL。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从库级分派表接收数据库名及连接。
    SQLInsertUser(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 结束已编译的用户写入语句，不释放共享连接。
    ~SQLInsertUser() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备按用户编号替换的语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 在操作锁内绑定并执行一次用户写入。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 保存完整密钥映射，另取首项填入单值检索列。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按用户编号删除用户行。
class SQLRemoveUser : public SQLiteDB, public RemoveUserOp {
  private:
    // 从共享连接准备用户删除操作。
    sqlite3 **sdb = NULL;
    // 缓存不带租户条件的删除语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接入库级用户操作，连接仍归原库管理。
    SQLRemoveUser(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 清理该操作持有的删除句柄。
    ~SQLRemoveUser() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 将目标用户表固定在预编译语句中。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 删除零行也可能成功，调用方不能据此判定用户曾存在。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定用户标识中的编号部分。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 通过不同检索列读取相同的用户投影。
class SQLGetUser : public SQLiteDB, public GetUserOp {
  private:
    // 指向提供用户查询的库连接。
    sqlite3 **sdb = NULL;
    // 缺省分支按 UserID 查找。
    sqlite3_stmt *stmt = NULL; // Prepared statement
    // 邮箱分支只匹配 UserEmail。
    sqlite3_stmt *email_stmt = NULL; // Prepared statement to query by useremail
    // 访问密钥分支只检索单值编号列，不遍历编码集合。
    sqlite3_stmt *ak_stmt = NULL; // Prepared statement to query by access_key_id
    // 显式 user_id 使用独立句柄，即使缺省查询也按编号查。
    sqlite3_stmt *userid_stmt = NULL; // Prepared statement to query by user_id

  public:
    // 初始化查询所需的连接引用，暂不编译各分支。
    SQLGetUser(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 分别释放曾用到的用户查询，空分支没有资源需要回收。
    ~SQLGetUser() {
      if (stmt)
        sqlite3_finalize(stmt);
      if (email_stmt)
        sqlite3_finalize(email_stmt);
      if (ak_stmt)
        sqlite3_finalize(ak_stmt);
      if (userid_stmt)
        sqlite3_finalize(userid_stmt);
    }
    // 只准备本次检索类型对应的句柄。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 由用户行回调填充详情并追加列表项。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 按类型提供邮箱、首个访问密钥编号或用户编号。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按用户编号升序获取一页用户信息。
class SQLListUsers : public SQLiteDB, public ListUsersOp {
  private:
    // 借用用户表所在连接供分页读取。
    sqlite3 **sdb = NULL;
    // 缓存包含起始编号及数量上限的分页语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 在库级操作注册时接收连接，页参数随后提供。
    SQLListUsers(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 最后一位持有者销毁该操作时释放分页语句。
    ~SQLListUsers() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备包含起始用户的范围查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 逐行将本页用户追加到用户列表。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定用户编号下界和最大行数。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};


// 写桶记录，并为该桶建立对象操作组和存储表。
class SQLInsertBucket : public SQLiteDB, public InsertBucketOp {
  private:
    // 把连接地址传给新桶的对象操作组。
    sqlite3 **sdb = NULL;
    // 仅缓存桶行写入，建对象表使用直接执行接口。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从库实例取得共享连接及表名所需的库名。
    SQLInsertBucket(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放桶写入语句，桶操作组由映射另行管理。
    ~SQLInsertBucket() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译按桶名插入或替换的语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 先登记操作组再写桶行，后续建表错误不计入返回码。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 将桶配置、所有者、统计摘要和版本写入参数槽。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按指定列集更新已有桶，三个模式均以桶名选行。
class SQLUpdateBucket : public SQLiteDB, public UpdateBucketOp {
  private:
    // 三种更新语句共用的数据库连接地址。
    sqlite3 **sdb = NULL;
    // 完整模式覆盖放置、配额、网站及同步等配置。
    sqlite3_stmt *info_stmt = NULL; // Prepared statement
    // 属性模式还会写所有者、版本号与修改时间。
    sqlite3_stmt *attrs_stmt = NULL; // Prepared statement
    // 所有者模式比属性模式多写创建时间。
    sqlite3_stmt *owner_stmt = NULL; // Prepared statement

  public:
    // 使用同一库名生成各模式的桶表引用。
    SQLUpdateBucket(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 根据各模式是否已准备分别释放语句。
    ~SQLUpdateBucket() {
      if (info_stmt)
        sqlite3_finalize(info_stmt);
      if (attrs_stmt)
        sqlite3_finalize(attrs_stmt);
      if (owner_stmt)
        sqlite3_finalize(owner_stmt);
    }
    // 只为已识别的更新模式生成 SQL。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 未知模式返回失败，已知模式不验证影响行数。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定模式特有列及共有的桶名、所有者、属性和版本信息。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 移除桶的内存操作组和数据库中的桶行。
class SQLRemoveBucket : public SQLiteDB, public RemoveBucketOp {
  private:
    // 持有原库连接地址，以便准备桶删除语句。
    sqlite3 **sdb = NULL;
    // 缓存按桶名删除父记录的语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接收库级连接和用于生成桶表名的库名。
    SQLRemoveBucket(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放删除桶行的预编译资源。
    ~SQLRemoveBucket() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译桶表删除条件，未生成逐对象删除语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 先删除映射，数据库操作失败时不会在此重建映射。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定桶名，实例编号不作为附加约束。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 查询单桶详情，并为重启后的对象分派补建内存映射。
class SQLGetBucket : public SQLiteDB, public GetBucketOp {
  private:
    // 同时提供桶查询和候选对象操作组使用的连接。
    sqlite3 **sdb = NULL;
    // 缓存返回桶摘要及详细配置的点查语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接入当前数据库，桶名在每次查询时确定。
    SQLGetBucket(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 仅释放点查语句，已注册的对象组仍归映射管理。
    ~SQLGetBucket() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 为桶名等值查询准备完整投影。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 在查到桶行之前就尝试登记对象组。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 以请求中的桶名定位父表记录。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按所有者或全库范围分页列桶。
class SQLListUserBuckets : public SQLiteDB, public ListUserBucketsOp {
  private:
    // 两种列表都在该库的桶表上执行。
    sqlite3 **sdb = NULL;
    // 默认查询带所有者约束。
    sqlite3_stmt *stmt = NULL; // Prepared statement
    // 全库查询只需要桶名标记和数量上限。
    sqlite3_stmt *all_stmt = NULL; // Prepared statement

  public:
    // 将两类列表查询绑定到同一连接来源。
    SQLListUserBuckets(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 每种列表语句独立按需准备，也分别回收。
    ~SQLListUserBuckets() {
      if (stmt)
        sqlite3_finalize(stmt);
      if (all_stmt)
        sqlite3_finalize(all_stmt);
    }
    // 按是否跨所有者选取查询模板。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 逐行追加桶摘要，详细配置随当前行更新。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 按模式绑定所有者，并设置排他桶名下界及页大小。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 写入一条可供对象点查与列桶读取的头记录。
class SQLPutObject : public SQLiteDB, public PutObjectOp {
  private:
    // 借用所属桶操作组传来的连接地址。
    sqlite3 **sdb = NULL;
    // 缓存针对该桶对象表的整行写入语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 通用入口从不透明句柄中取得 SQLite 连接。
    SQLPutObject(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组已有具体连接类型，可直接传递其地址。
    SQLPutObject(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 回收头行写入语句，尾块写入使用独立资源。
    ~SQLPutObject() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 固定桶对象表，准备插入或替换同一实例的头行。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 头行同时提供内联正文和列桶候选项，写入后无需再提交独立的桶索引操作。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定对象键、目录摘要、关联尾块的标识和头部正文。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 删除一个对象实例的头行，尾块由独立路径处理。
class SQLDeleteObject : public SQLiteDB, public DeleteObjectOp {
  private:
    // 通过桶所属连接访问对象头表。
    sqlite3 **sdb = NULL;
    // 缓存按桶、对象名和实例匹配的删除语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 支持从通用数据库句柄构造头行删除操作。
    SQLDeleteObject(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组用已有 SQLite 连接创建该删除实例。
    SQLDeleteObject(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 释放删除语句，不在析构时执行数据清理。
    ~SQLDeleteObject() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译仅作用于对象表的删除语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 执行头行删除，刷新尾块时间由上层另行发起。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 将空实例转成约定的文本值，再绑定完整主键。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 读取一个确定实例的对象头，包含内联正文。
class SQLGetObject : public SQLiteDB, public GetObjectOp {
  private:
    // 借用查询所属桶的 SQLite 连接。
    sqlite3 **sdb = NULL;
    // 缓存与对象列表共用列布局的精确查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从通用连接取得用于读取头行的句柄。
    SQLGetObject(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 由桶操作组直接传入 SQLite 连接地址。
    SQLGetObject(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 销毁查询语句，已复制到请求中的状态仍由请求持有。
    ~SQLGetObject() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 为该桶准备按实例查询的投影。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 命中时填充状态和目录项，调用方检查 exists 判断是否存在。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 指定精确实例，未在此解析最新版本。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 在已有对象行上分别支持映射、属性、完整元数据和分段清单更新。
class SQLUpdateObject : public SQLiteDB, public UpdateObjectOp {
  private:
    // 各更新模式在所属桶的同一连接上执行。
    sqlite3 **sdb = NULL;
    // 保存整份键值映射和修改时间的更新。
    sqlite3_stmt *omap_stmt = NULL; // Prepared statement
    // 保存属性集和修改时间的更新。
    sqlite3_stmt *attrs_stmt = NULL; // Prepared statement
    // 完整模式还可替换内联正文、排序号和尾块标识。
    sqlite3_stmt *meta_stmt = NULL; // Prepared statement
    // 分段模式只改分段列表和修改时间。
    sqlite3_stmt *mp_stmt = NULL; // Prepared statement

  public:
    // 允许从通用连接创建对象更新实例。
    SQLUpdateObject(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组传入具体连接，模式由请求逐次指定。
    SQLUpdateObject(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 当前析构只释放前三种语句，未对 mp_stmt 调用 finalize。
    ~SQLUpdateObject() {
      if (omap_stmt)
        sqlite3_finalize(omap_stmt);
      if (attrs_stmt)
        sqlite3_finalize(attrs_stmt);
      if (meta_stmt)
        sqlite3_finalize(meta_stmt);
    }

    // 按本次模式编译相应列集的 UPDATE。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 选择一个句柄执行，模式无效时直接失败。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 各模式都绑定对象主键及修改时间，再绑定需要覆盖的列。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 从对象头表读取一页按名称和版本排列的目录候选项。
class SQLListBucketObjects : public SQLiteDB, public ListBucketObjectsOp {
  private:
    // 借用桶所在连接，不另开列表连接。
    sqlite3 **sdb = NULL;
    // 缓存带名称下界、前缀和行数限制的查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 可从通用数据库句柄建立列桶操作。
    SQLListBucketObjects(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 按桶注册时直接沿用操作组的连接地址。
    SQLListBucketObjects(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 释放列桶语句，已追加的目录项保存在请求中。
    ~SQLListBucketObjects() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译名称升序、同名版本序号降序的查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 保留删除标记和旧版本供上层按列表模式过滤。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定包含起点的名称范围、LIKE 模式和候选行数。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按版本序号从大到小列出一个名字的实例。
class SQLListVersionedObjects : public SQLiteDB, public ListVersionedObjectsOp {
  private:
    // 与同桶点查共享连接，但不共用语句。
    sqlite3 **sdb = NULL;
    // 缓存精确匹配对象名且不限定实例的查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接收通用连接以准备单对象版本枚举。
    SQLListVersionedObjects(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组用具体句柄建立版本查询实例。
    SQLListVersionedObjects(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 释放版本枚举语句，不影响独立的对象点查。
    ~SQLListVersionedObjects() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 以排序号降序准备同名查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 按查询顺序返回候选项，首项可能是删除标记。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 限定桶名、对象名和最多读取的版本数。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 将正文尾块写到独立数据表，单次调用不产生目录项。
class SQLPutObjectData : public SQLiteDB, public PutObjectDataOp {
  private:
    // 指向写入该桶尾块所用的连接。
    sqlite3 **sdb = NULL;
    // 缓存按尾块复合键插入或替换的语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接受通用句柄，为写块保留连接地址。
    SQLPutObjectData(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组直接传入具体连接，不与写头共享语句。
    SQLPutObjectData(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 释放写块句柄，不撤销已经执行的写入。
    ~SQLPutObjectData() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 以本桶数据表为目标准备替换语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 同步返回单块写入状态，DBAtomicWriter 在 complete 阶段另写对象头。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定写入标识、分段及块号、字节范围、正文和时间。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 删除头行后用于刷新相关尾块的修改时间。
class SQLUpdateObjectData : public SQLiteDB, public UpdateObjectDataOp {
  private:
    // 使用原桶的数据表连接。
    sqlite3 **sdb = NULL;
    // 缓存只写 Mtime 的批量更新语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 接收通用连接，为尾块时间更新保留句柄。
    SQLUpdateObjectData(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组用具体连接建立独立的时间更新操作。
    SQLUpdateObjectData(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 回收修改时间更新语句，不释放连接。
    ~SQLUpdateObjectData() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 为同一对象标识下的所有块准备更新。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 返回时间刷新结果，不能恢复已删除的头记录。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 用对象名、实例、桶和写入标识选行，另传新时间。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 读取某一代对象的尾块结果，范围复制由上层完成。
class SQLGetObjectData : public SQLiteDB, public GetObjectDataOp {
  private:
    // 指向数据表所在的共享连接。
    sqlite3 **sdb = NULL;
    // 缓存按分段标识和块号排序的尾块查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从通用句柄取得尾块查询所用的连接。
    SQLGetObjectData(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶内注册时直接保存 SQLite 连接地址。
    SQLGetObjectData(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 回收尾块查询语句，结果缓冲区由请求持有。
    ~SQLGetObjectData() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备返回尾块定位列、时间和编码正文的查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 多行共用单个 obj_data 输出，回调不建立逐块列表。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 按对象写入标识过滤，没有按块号或读取偏移过滤。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 直接删除指定写入的全部尾块，区别于定期清理。
class SQLDeleteObjectData : public SQLiteDB, public DeleteObjectDataOp {
  private:
    // 从桶连接取得数据表删除句柄所需的数据库。
    sqlite3 **sdb = NULL;
    // 缓存不带时间限制的定向删除。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 支持由通用句柄建立尾块删除操作。
    SQLDeleteObjectData(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶操作组把共享连接地址传给定向删除实例。
    SQLDeleteObjectData(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 释放语句本身，删除数据需显式执行。
    ~SQLDeleteObjectData() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备按对象写入标识匹配的删除语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 删除匹配的尾块，不改对象头记录。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定桶、名称、实例和对象标识，覆盖该次写入的各分段。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 清理没有对应头行且满足时间条件的尾块。
class SQLDeleteStaleObjectData : public SQLiteDB, public DeleteStaleObjectDataOp {
  private:
    // 通过同一连接关联本桶的对象表与数据表。
    sqlite3 **sdb = NULL;
    // 缓存排除仍有头行引用的尾块的删除语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从通用数据库句柄接入尾块清理。
    SQLDeleteStaleObjectData(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 桶级注册时接收连接，截止时间由每轮回收提供。
    SQLDeleteStaleObjectData(sqlite3 **sdbi, std::string db_name, CephContext *cct) : SQLiteDB(*sdbi, db_name, cct), sdb(sdbi) {}

    // 回收本桶清理语句，未在析构中启动回收。
    ~SQLDeleteStaleObjectData() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 用两张表的名称构造引用检查和删除条件。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 执行一轮清理，操作锁不覆盖其他对象读写。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定上层扣除最短等待期后得到的截止时间。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按生命周期索引和桶保存任务状态。
class SQLInsertLCEntry : public SQLiteDB, public InsertLCEntryOp {
  private:
    // 从库级连接访问生命周期条目表。
    sqlite3 **sdb = NULL;
    // 缓存同一索引和桶的任务替换语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 注册任务写入时借用库连接和上下文。
    SQLInsertLCEntry(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 回收已使用的任务写入语句。
    ~SQLInsertLCEntry() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译生命周期任务的插入或替换语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 写回一条任务，不同时写扫描位置。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 填入索引、桶名、状态和任务开始时间。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按复合键移除单个生命周期任务。
class SQLRemoveLCEntry : public SQLiteDB, public RemoveLCEntryOp {
  private:
    // 借用任务表所属数据库的连接地址。
    sqlite3 **sdb = NULL;
    // 缓存同时匹配索引和桶名的删除语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 在库级注册时取得生命周期任务删除所需的连接。
    SQLRemoveLCEntry(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放条目删除语句，未准备时直接跳过。
    ~SQLRemoveLCEntry() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 选定任务表并准备精确删除。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 执行单桶任务删除，保留该索引的扫描头。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定两部分任务键，不比较状态。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 支持读取一个桶的任务或扫描标记之后的任务。
class SQLGetLCEntry : public SQLiteDB, public GetLCEntryOp {
  private:
    // 精确查询和后继扫描使用同一库连接。
    sqlite3 **sdb = NULL;
    // 默认语句按索引和桶名精确匹配。
    sqlite3_stmt *stmt = NULL; // Prepared statement
    // 后继语句按桶名严格大于标记筛选，没有单行上限。
    sqlite3_stmt *next_stmt = NULL; // Prepared statement

  public:
    // 创建任务查找实例，按调用类型延迟准备语句。
    SQLGetLCEntry(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 精确查找与后继扫描可独立使用，分别检查并释放。
    ~SQLGetLCEntry() {
      if (stmt)
        sqlite3_finalize(stmt);
      if (next_stmt)
        sqlite3_finalize(next_stmt);
    }
    // 按查询类型选择桶名比较方式。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 命中多行时当前条目被覆盖，列表保留所有命中项。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 同一个桶字段可表示目标桶或排他标记。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 分页扫描一个生命周期索引下的桶任务。
class SQLListLCEntries : public SQLiteDB, public ListLCEntriesOp {
  private:
    // 借用任务表所在库的连接以读取多页。
    sqlite3 **sdb = NULL;
    // 保存按桶名升序且带数量限制的查询。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 从库级操作表取得连接，页标记由请求传递。
    SQLListLCEntries(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放任务分页语句，不改已保存的扫描头。
    ~SQLListLCEntries() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 编译从指定标记之后开始的分页查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 将命中的任务依次追加到本页结果。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 指定索引、排他桶名标记和最多返回的任务数。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 写入一个生命周期索引的扫描进度。
class SQLInsertLCHead : public SQLiteDB, public InsertLCHeadOp {
  private:
    // 使用库级连接更新进度表。
    sqlite3 **sdb = NULL;
    // 缓存按索引替换扫描头的语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 建立进度写入实例，连接仍由库管理。
    SQLInsertLCHead(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 回收写入进度的语句句柄。
    ~SQLInsertLCHead() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 为每个索引一行的头表准备替换操作。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 一次写入标记和日期，不更新任务表。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 绑定索引和标记，日期按有符号 64 位整数编码。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 移除单个生命周期索引的扫描头。
class SQLRemoveLCHead : public SQLiteDB, public RemoveLCHeadOp {
  private:
    // 借用保存扫描进度的数据库连接。
    sqlite3 **sdb = NULL;
    // 缓存按索引删除头记录的语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 将扫描头删除操作注册到现有连接。
    SQLRemoveLCHead(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 释放头记录删除语句，未执行过时无需清理。
    ~SQLRemoveLCHead() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 针对头表编译单索引删除语句。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 删除进度记录，保留各桶任务状态。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 只需索引即可定位要移除的扫描头。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};

// 按索引恢复生命周期扫描位置和开始日期。
class SQLGetLCHead : public SQLiteDB, public GetLCHeadOp {
  private:
    // 从共享连接读取扫描头表。
    sqlite3 **sdb = NULL;
    // 缓存按唯一索引键查询进度的语句。
    sqlite3_stmt *stmt = NULL; // Prepared statement

  public:
    // 复用库实例的连接，查询时再指定索引。
    SQLGetLCHead(void **db, std::string db_name, CephContext *cct) : SQLiteDB((sqlite3 *)(*db), db_name, cct), sdb((sqlite3 **)db) {}
    // 结束扫描头查询句柄的生命周期。
    ~SQLGetLCHead() {
      if (stmt)
        sqlite3_finalize(stmt);
    }
    // 准备返回索引、标记和起始日期的查询。
    int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 先清空旧扫描头，无匹配行时保持默认值。
    int Execute(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 将请求索引绑定到头表主键条件。
    int Bind(const DoutPrefixProvider *dpp, DBOpParams *params);
};
