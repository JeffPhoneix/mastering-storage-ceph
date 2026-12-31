// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "dbstore_mgr.h"
#include "common/dbstore_log.h"

#include <filesystem>

static constexpr auto dout_subsys = ceph_subsys_rgw;

using namespace std;


/* Given a tenant, find and return the DBStore handle.
 * If not found and 'create' set to true, create one
 * and return
 */
// 按租户借用数据库句柄，SAL 的带租户查询传入 false，只查已登记的实例。
DB *DBStoreManager::getDB (string tenant, bool create)
{
  map<string, DB*>::iterator iter;
  DB *dbs = nullptr;
  pair<map<string, DB*>::iterator,bool> ret;

  // 空名绕过映射，即使允许创建也不会重试构造时失败的默认库。
  if (tenant.empty())
    return default_db;

  // 空表与指定租户缺失共用同一套创建判断。
  if (DBStoreHandles.empty())
    goto not_found;

  // 查找不插入空表项，以免后续创建被同名键挡住。
  iter = DBStoreHandles.find(tenant);

  // 命中时直接复用已有连接，不为本次借用增加引用计数。
  if (iter != DBStoreHandles.end())
    return iter->second;

not_found:
  // 只查映射时返回空指针，磁盘上即使已有数据库文件也不会打开。
  if (!create)
    return nullptr;

  // 把初始化结果原样返回，调用方需检查空指针。
  dbs = createDB(tenant);

  return dbs;
}

/* Create DBStore instance */
// 先打开后端并初始化数据库操作，再把实例登记到租户表。
DB *DBStoreManager::createDB(std::string tenant) {
  DB *dbs = nullptr;
  pair<map<string, DB*>::iterator,bool> ret;
  // 从全局配置取存放目录，文件基名由配置前缀和租户名拼成。
  const auto& db_path = g_conf().get_val<std::string>("dbstore_db_dir");
  const auto& db_name = g_conf().get_val<std::string>("dbstore_db_name_prefix") + "-" + tenant;

  // DB 保存含目录的库名，SQLite 打开文件时再由 getDBfile 追加 .db。
  auto db_full_path = std::filesystem::path(db_path) / db_name;
  ldout(cct, 0) << "DB initialization full db_path("<<db_full_path<<")" << dendl;

  /* Create the handle */
  // 编译时选择具体后端，两条分支都把库名和管理器借用的上下文传给实例。
#ifdef SQLITE_ENABLED
  dbs = new SQLiteDB(db_full_path.string(), cct);
#else
  dbs = new DB(db_full_path.string(), cct);
#endif

  /* API is DB::Initialize(string logfile, int loglevel);
   * If none provided, by default write in to dbstore.log file
   * created in current working directory with loglevel L_EVENT.
   * XXX: need to align these logs to ceph location
   */
  // 空文件名和负日志级别让 Initialize 沿用上下文的日志设置，这里只判负值为失败。
  if (dbs->Initialize("", -1) < 0) {
    ldout(cct, 0) << "DB initialization failed for tenant("<<tenant<<")" << dendl;

    // 初始化操作集失败时 Initialize 已调用 closeDB，此处释放未登记的实例，允许下次重试。
    delete dbs;
    return nullptr;
  }

  /* XXX: Do we need lock to protect this map?
  */
  // 插入保留原有同名项，返回值只能判断键是否重复，不能保护并发读写映射。
  ret = DBStoreHandles.insert(pair<string, DB*>(tenant, dbs));

  /*
   * Its safe to check for already existing entry (just
   * incase other thread raced and created the entry)
   */
  // 直接重复调用 createDB 也会走到这里，此时新实例已经初始化。
  if (ret.second == false) {
    /* Entry already created by another thread */
    // 此处只析构新实例，未调用正常关闭连接所需的 Destroy。
    delete dbs;

    // 插入失败时迭代器指向原表项，调用方继续借用旧实例。
    dbs = ret.first->second;
  }

  return dbs;
}

// 按租户撤销登记并释放实例，关闭连接不会删除数据库文件。
void DBStoreManager::deleteDB(string tenant) {
  map<string, DB*>::iterator iter;
  DB *dbs = nullptr;

  // 删除时空名不代表默认库，空表也没有可释放的实例。
  if (tenant.empty() || DBStoreHandles.empty())
    return;

  /* XXX: Check if we need to perform this operation under a lock */
  // 从查找到释放都没有持有映射锁，调用方需排除并发查找和删除。
  iter = DBStoreHandles.find(tenant);

  // 未登记或已经移除的租户无需再次关闭。
  if (iter == DBStoreHandles.end())
    return;

  // 先保存实例指针，擦除后迭代器即失效。
  dbs = iter->second;

  // 这里只移除映射，若删除的是 default_ns，default_db 仍指向即将释放的实例。
  DBStoreHandles.erase(iter);
  // Destroy 停止已有的回收线程并关闭连接，还会清空 DB 类共享的桶操作映射。
  dbs->Destroy(dbs->get_def_dpp());
  // 此处不等待借用者归还指针。
  delete dbs;

  return;
}

// 指针重载按库名委托给字符串重载，没有按指针身份反查租户。
void DBStoreManager::deleteDB(DB *dbs) {
  // 空指针没有可供查找的库名。
  if (!dbs)
    return;

  // getDBname 返回带目录和前缀的库名，通常与登记用的租户原名不同，查找会落空。
  (void)deleteDB(dbs->getDBname());
}


// 驱动收尾和管理器析构共用此路径，遍历期间不能再借用表内实例。
void DBStoreManager::destroyAllHandles(){
  map<string, DB*>::iterator iter;
  DB *dbs = nullptr;

  // 构造时未成功登记任何实例或已清理过时直接返回。
  if (DBStoreHandles.empty())
    return;

  // 默认库也在表中，随其他租户逐一释放，无需单独删除 default_db。
  for (iter = DBStoreHandles.begin(); iter != DBStoreHandles.end();
      ++iter) {
    dbs = iter->second;
    // 实例仍存活时取其日志上下文，等待已有回收线程退出并关闭连接。
    dbs->Destroy(dbs->get_def_dpp());
    // 删除实例后暂留表项，循环只推进迭代器，不再解引用该指针。
    delete dbs;
  }

  // 统一移除失效表项，管理器和驱动缓存的默认指针都不会在这里置空。
  DBStoreHandles.clear();

  return;
}


