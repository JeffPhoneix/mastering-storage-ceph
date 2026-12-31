// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "node_extent_manager.h"

#include "node_extent_manager/dummy.h"
#include "node_extent_manager/seastore.h"

namespace crimson::os::seastore::onode {

NodeExtentManagerURef NodeExtentManager::create_dummy(bool is_sync)
{
  if (is_sync) {
    return NodeExtentManagerURef(new DummyNodeExtentManager<true>());
  } else {
    return NodeExtentManagerURef(new DummyNodeExtentManager<false>());
  }
}

// 集合树在创建时绑定本分片的事务管理器，后续操作再传入各自的事务。
NodeExtentManagerURef NodeExtentManager::create_seastore(
    TransactionManager &tm,
    coll_t cid,
    CollectionManager &collection_manager,
    laddr_t min_laddr)
{
  // 将集合标识和集合管理器一同交给后端，以便读写该集合的树根。
  return NodeExtentManagerURef(
      new SeastoreNodeExtentManager(
          tm, min_laddr, cid, collection_manager));
}

}
