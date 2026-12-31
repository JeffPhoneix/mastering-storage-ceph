// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

//
#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"

namespace crimson::os::seastore::collection_manager {

// 这个工厂固定创建平铺目录，分片初始化也可直接构造同一实现。
CollectionManagerRef create_coll_manager(TransactionManager &trans_manager) {
  // 目录通过借用的事务管理器分配、读取和替换根区间。
  return CollectionManagerRef(new FlatCollectionManager(trans_manager));
}

}
