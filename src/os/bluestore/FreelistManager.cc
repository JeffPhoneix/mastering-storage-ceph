// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FreelistManager.h"
#include "BitmapFreelistManager.h"

// 为 BlueStore 创建持久空间记录管理器，返回对象由调用方关闭并销毁。
FreelistManager *FreelistManager::create(
  CephContext* cct,
  std::string type,
  std::string prefix)
{
  // a bit of a hack... we hard-code the prefixes here.  we need to
  // put the freelistmanagers in different prefixes because the merge
  // op is per prefix, has to done pre-db-open, and we don't know the
  // freelist type until after we open the db.
  // 大写前缀固定存放容量等元数据，小写前缀单独存放可异或的位图。
  ceph_assert(prefix == "B");
  // 普通位图模式将分配和释放变化写入调用方的键值事务。
  if (type == "bitmap") {
    return new BitmapFreelistManager(cct, "B", "b");
  }
  // 空管理模式仍保留位图实现的容量和配置接口。
  if (type == "null") {
    // use BitmapFreelistManager with the null option to stop allocations from going to RocksDB
    auto *fm = new BitmapFreelistManager(cct, "B", "b");
    // 在交出对象前禁用逐段位图更新，内存分配器仍独立管理空闲段。
    fm->set_null_manager();
    return fm;
  }

  // 不认识的类型不回退到其他格式，由打开方处理创建失败。
  return NULL;
}

// 打开键值库前登记合并规则，此时尚不能从库中取得管理器类型。
void FreelistManager::setup_merge_operators(KeyValueDB *db,
					    const std::string& type)
{
  // 仅为小写位图前缀注册按位异或，元数据前缀不参与翻转。
  BitmapFreelistManager::setup_merge_operator(db, "b");
}
