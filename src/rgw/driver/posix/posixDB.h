// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "driver/rados/rgw_bucket.h"

#include <errno.h>
#include <stdlib.h>
#include <string>
#include <stdio.h>
#include <iostream>
#include <mutex>
#include <condition_variable>
#include "fmt/format.h"
#include <map>
#include "rgw_sal_store.h"
#include "rgw_common.h"
#include "driver/dbstore/sqlite/sqliteDB.h"
#include "driver/dbstore/common/dbstore.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "common/ceph_context.h"
#include "rgw_multi.h"

#include "driver/rados/rgw_obj_manifest.h" // FIXME: subclass dependency

namespace rgw { namespace store {

// 为驱动提供用户、账户和生命周期元数据的数据库适配层。
class POSIXDB;

// 用户操作沿用通用用户信息布局，没有附加文件系统字段。
struct POSIXDBOpUserInfo : DBOpUserInfo {};

// 汇总操作数据时保留通用数据库的参数结构。
struct POSIXDBOpInfo : DBOpInfo {};

// 用户语句的预备信息沿用基类定义。
struct POSIXDBOpUserPrepareInfo : DBOpUserPrepareInfo {};

// 复用各类操作共享的语句预备信息。
struct POSIXDBOpPrepareInfo : DBOpPrepareInfo {};

// 预备参数未增加此驱动专用的绑定项。
struct POSIXDBOpPrepareParams : DBOpPrepareParams {};

// 账户资料使用通用账户操作的表示。
struct POSIXDBOpAccountInfo : DBOpAccountInfo {};

// 账户预备参数直接继承通用参数集合。
struct POSIXDBOpAccountPrepareParams : DBOpPrepareParams {};

// 此派生类型未新增操作槽，下面的数据库成员仍声明为基类集合。
struct POSIXDBOps : DBOps {};

// 声明本地建表文本，实际初始化由继承的数据库后端注册操作。
class POSIXDBOp : public DBOp {
  private:
    // 账户表只按账户标识判重，租户列不参与主键，配额以二进制保存。
    static constexpr std::string_view CreateAccountTableQ =
      /* Corresponds to RGWAccountInfo
       *
       * AccountID is made Primary key.
       * If multiple tenants are stored in single .db handle, should
       * make both (AccountID, Tenant) as Primary Key.
       *
       * XXX:
       * - Quota stored as blob .. should be linked to quota table.
       */
      "CREATE TABLE IF NOT EXISTS '{}' (	\
      AccountID TEXT NOT NULL UNIQUE,		\
      Tenant TEXT ,		\
      AccountName TEXT , \
      Email TEXT ,	\
      Quota BLOB ,	\
      BucketQuota BLOB ,	\
      MaxUsers INTEGER ,	\
      MaxRoles INTEGER ,	\
      MaxGroups INTEGER ,	\
      MaxBuckets INTEGER ,	\
      MaxAccessKeys INTEGER ,	\
      PRIMARY KEY (AccountID) \n);";

    // 用户表以用户标识为主键，单列的访问键字段供查询，集合另存为二进制。
    static constexpr std::string_view CreateUserTableQ =
      /* Corresponds to rgw::sal::User
       *
       * For now only UserID is made Primary key.
       * If multiple tenants are stored in single .db handle, should
       * make both (UserID, Tenant) as Primary Key.
       *
       * XXX:
       * - AccessKeys, SwiftKeys, Subusers (map<>) are stored as blob.
       *   To enable easy query, first accesskey is stored in separate fields
       *   AccessKeysID, AccessKeysSecret.
       *   In future, may be have separate table to store these keys and
       *   query on that table.
       * - Quota stored as blob .. should be linked to quota table.
       */
      "CREATE TABLE IF NOT EXISTS '{}' (	\
      UserID TEXT NOT NULL UNIQUE,		\
      Tenant TEXT ,		\
      NS TEXT ,		\
      DisplayName TEXT , \
      UserEmail TEXT ,	\
      AccessKeysID TEXT ,	\
      AccessKeysSecret TEXT ,	\
      AccessKeys BLOB ,	\
      SwiftKeys BLOB ,	\
      SubUsers BLOB ,		\
      Suspended INTEGER ,	\
      MaxBuckets INTEGER ,	\
      OpMask	INTEGER ,	\
      UserCaps BLOB ,		\
      Admin	INTEGER ,	\
      System INTEGER , 	\
      PlacementName TEXT , 	\
      PlacementStorageClass TEXT , 	\
      PlacementTags BLOB ,	\
      BucketQuota BLOB ,	\
      TempURLKeys BLOB ,	\
      UserQuota BLOB ,	\
      TYPE INTEGER ,		\
      MfaIDs BLOB ,	\
      AssumedRoleARN TEXT , \
      UserAttrs   BLOB,   \
      UserVersion   INTEGER,    \
      UserVersionTag TEXT,      \
      PRIMARY KEY (UserID) \n);";

  public:
    // 只初始化通用操作状态，此处没有执行建表语句。
    POSIXDBOp() : DBOp() {}
    // 析构不额外清理数据库连接。
    virtual ~POSIXDBOp() {}
    // 此锁预留给同一操作的预备语句，以下派生操作直接继承各自的数据库实现。
    std::mutex mtx; // to protect prepared stmt
};

// 账户插入沿用已有的关系库操作实现。
class InsertPOSIXAccountOp : public SQLInsertAccount {};

// 删除账户未增加目录或列表缓存清理步骤。
class RemovePOSIXAccountOp: public SQLRemoveAccount {};

// 账户查询沿用通用查询条件和返回结构。
class GetPOSIXAccountOp: public SQLGetAccount {};

// 用户插入沿用已有的语句绑定与执行流程。
class InsertPOSIXUserOp : public SQLInsertUser {};

// 用户删除复用原有数据库操作。
class RemovePOSIXUserOp: public SQLRemoveUser {};

// 驱动持有此对象，桶内对象名的有序列表另由桶缓存维护。
class POSIXDB : public SQLiteDB {
  private:
    // 保存驱动传入的数据库路径前缀。
    const std::string db_name;
    // 按数据库名派生生命周期任务头表名。
    const std::string lc_head_table;
    // 生命周期各条任务记录使用独立的明细表名。
    const std::string lc_entry_table;
    // 此处声明驱动指针，当前构造和操作路径没有使用它。
    rgw::sal::Driver* driver;

  protected:
    // 保存打开操作返回的句柄副本，与基类同名成员分开。
    void *db;
    // 借用驱动上下文供初始化和调用方查询。
    CephContext *cct;
    // 使用该上下文构造本后端的日志前缀。
    const DoutPrefix dp;
    // Below mutex is to protect objectmap and other shared
    // objects if any.
    // 此处声明的锁与通用数据库销毁对象表时使用的基类锁不同。
    std::mutex mtx;

  public:
    // 保存基类操作表的副本，槽内共享同一批操作对象。
    struct DBOps dbops;

    // 同一数据库名用于初始化底层连接配置和派生两张生命周期表名。
    POSIXDB(std::string db_name, CephContext *_cct) : SQLiteDB(db_name, _cct),
		db_name(db_name),
		lc_head_table(db_name+"_lc_head_table"),
		lc_entry_table(db_name+"_lc_entry_table"),
		cct(_cct),
		dp(_cct, ceph_subsys_rgw, "rgw POSIXDBStore backend: ")
                // 将借用的上下文同步给通用数据库层。
                { DB::set_context(cct); }

    // 驱动工厂检查负返回值，失败时不交出驱动。
    int Initialize(std::string logfile, int loglevel);
    // 按名字查找操作并转交参数，找不到操作返回负一。
    int ProcessOp(const DoutPrefixProvider *dpp, std::string_view Op, DBOpParams *params);
    // 将连接与对象表清理交给通用数据库层。
    int Destroy(const DoutPrefixProvider *dpp);

    // 返回构造时传入的上下文，不转移所有权。
    CephContext* ctx() { return this->cct; }

    // 此覆盖直接报告成功，不填充调用方的预备参数。
    virtual int InitPrepareParams(const DoutPrefixProvider *dpp,
                                  DBOpPrepareParams &p_params,
                                  DBOpParams* params) override { return 0; }
    // 生命周期表的创建和返回码均交由底层实现。
    virtual int createLCTables(const DoutPrefixProvider *dpp) override { return SQLiteDB::createLCTables(dpp); }
    // 提供任务头表名供操作参数绑定。
    const std::string getLCHeadTable() { return lc_head_table; }
    // 提供明细表名以定位生命周期条目。
    const std::string getLCEntryTable() { return lc_entry_table; }

    // 此接口只返回成功，不向参数写入桶集合。
    virtual int ListAllBuckets(const DoutPrefixProvider *dpp, DBOpParams *params) override { return 0; }
    // 全量用户接口未执行查询，不能据返回值推断用户数量。
    virtual int ListAllUsers(const DoutPrefixProvider *dpp, DBOpParams *params) override { return 0; }
    // 全量对象接口没有枚举文件，实际桶列举由桶缓存完成。
    virtual int ListAllObjects(const DoutPrefixProvider *dpp, DBOpParams *params) override { return 0; }
};

} } // namespace rgw::store
