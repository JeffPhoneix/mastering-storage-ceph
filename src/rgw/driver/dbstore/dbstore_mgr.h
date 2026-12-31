// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <cerrno>
#include <cstdlib>
#include <string>
#include <cstdio>
#include <iostream>
#include <vector>

#include "common/ceph_context.h"
#include "common/dbstore.h"
#include "log/Log.h"
#include "sqlite/sqliteDB.h"

using namespace rgw::store;
using DB = rgw::store::DB;

/* XXX: Should be a dbstore config option */
// 默认库以这个非空租户名登记，空租户查询则直接走默认指针。
const static std::string default_tenant = "default_ns";

// 管理租户到数据库实例的映射，交给驱动的指针只在对应实例存活期间可用。
class DBStoreManager {
private:
  // 以租户原名为键持有各实例，查找、插入和清理之间没有内部锁。
  std::map<std::string, DB*> DBStoreHandles;
  // 缓存构造时创建的默认实例，创建失败时为空，删除表项不会同步更新它。
  DB *default_db = nullptr;
  // 借用调用方的上下文，后续创建的各个数据库实例共用它。
  CephContext *cct;

public:
  // 驱动工厂在构造后立即检查默认库，首次对象请求无需再打开数据库。
  DBStoreManager(CephContext *_cct): DBStoreHandles() {
    // 创建默认库时就要把上下文传给后端。
    cct = _cct;
    // 保留创建结果，失败时由 newDBStore 检查空指针并清理。
	default_db = createDB(default_tenant);
  };
  DBStoreManager(CephContext *_cct, std::string logfile, int loglevel): DBStoreHandles() {
    /* No ceph context. Create one with log args provided */
    cct = _cct;
    cct->_log->set_log_file(logfile);
    cct->_log->reopen_log_file();
    cct->_conf->subsys.set_log_level(ceph_subsys_rgw, loglevel);
    default_db = createDB(default_tenant);
  };
  // 若驱动已在 finalize 中清空映射，析构时不会再次释放这些实例。
  ~DBStoreManager() { destroyAllHandles(); };

  /* XXX: TBD based on testing
   * 1)  Lock to protect DBStoreHandles map.
   * 2) Refcount of each DBStore to protect from
   * being deleted while using it.
   */
  // 返回构造时保存的默认句柄，初始化失败后不会在这里重试。
  DB* getDB () { return default_db; };
  // 非空租户未命中时仅在 create 为真时尝试创建，空租户始终取默认指针。
  DB* getDB (std::string tenant, bool create);
  // 直接初始化新实例，再按租户登记，遇到重复键时返回原有实例。
  DB* createDB (std::string tenant);
  // 按非空租户名移除并关闭句柄，调用前须结束对它的借用。
  void deleteDB (std::string tenant);
  // 用实例的数据库名查租户表，名称与租户键不一致时可能找不到该实例。
  void deleteDB (DB* db);
  // 在驱动停止使用数据库后释放全部登记实例，原有借用指针随之失效。
  void destroyAllHandles();
};
