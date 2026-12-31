// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// FreelistManager 管理键值库中的空间记录，设备上的具体选段由内存分配器完成。
// 构造时借用运行上下文，BlueStore 关闭时先调用 shutdown 再经虚析构释放对象。
// 静态 create 按类型创建管理器，未知类型返回空指针，实例 create 则把初始容量和粒度写入传入事务。
// setup_merge_operators 必须在打开数据库前为位图前缀注册异或合并。
// init 根据只读标志和配置读取回调加载元数据，sync 按只读方式核对数据库容量记录。
// enumerate_reset 清除扫描位置，enumerate_next 成功时输出下一段空闲空间的字节偏移和长度。
// allocate 和 release 把占用或释放变化加入调用方事务，返回时不能据此判断设备写入完成。
// get_size 给出管理字节数，get_alloc_size 是每块字节数，get_alloc_units 是可管理的整块数。
// expand 更新容量及尾部位图，get_meta 按目标容量导出供 BlueStore 保存的元数据键值对。
// validate 检查最小分配量与位图粒度是否兼容，空管理模式跳过两种粒度的整倍数比较。
// null_manager 初始为假，set_null_manager 启用后，调用方可用 is_null_manager 判断是否跳过逐段位图更新。
#ifndef CEPH_OS_BLUESTORE_FREELISTMANAGER_H
#define CEPH_OS_BLUESTORE_FREELISTMANAGER_H

#include <string>
#include <vector>
#include <mutex>
#include <ostream>
#include "kv/KeyValueDB.h"
#include "bluestore_types.h"

class FreelistManager {
  bool         null_manager = false;
public:
  CephContext* cct;
  explicit FreelistManager(CephContext* cct) : cct(cct) {}
  virtual ~FreelistManager() {}

  static FreelistManager *create(
    CephContext* cct,
    std::string type,
    std::string prefix);

  static void setup_merge_operators(KeyValueDB *db, const std::string &type);

  virtual int create(uint64_t size, uint64_t granularity,
		     KeyValueDB::Transaction txn) = 0;

  virtual int init(KeyValueDB *kvdb, bool db_in_read_only,
    std::function<int(const std::string&, std::string*)> cfg_reader) = 0;
  virtual void sync(KeyValueDB* kvdb) = 0;
  virtual void shutdown() = 0;

  virtual void dump(KeyValueDB *kvdb) = 0;

  virtual void enumerate_reset() = 0;
  virtual bool enumerate_next(KeyValueDB *kvdb, uint64_t *offset, uint64_t *length) = 0;

  virtual void allocate(
    uint64_t offset, uint64_t length,
    KeyValueDB::Transaction txn) = 0;
  virtual void release(
    uint64_t offset, uint64_t length,
    KeyValueDB::Transaction txn) = 0;

  virtual uint64_t get_size() const = 0;
  virtual uint64_t get_alloc_units() const = 0;
  virtual uint64_t get_alloc_size() const = 0;

  virtual int expand(uint64_t new_size, KeyValueDB* db) = 0;
  virtual void get_meta(uint64_t target_size,
  std::vector<std::pair<std::string, std::string>>*) const = 0;

  virtual bool validate(uint64_t min_alloc_size) const = 0;

  void set_null_manager() {
    null_manager = true;
  }
  bool is_null_manager() const {
    return null_manager;
  }
};


#endif
