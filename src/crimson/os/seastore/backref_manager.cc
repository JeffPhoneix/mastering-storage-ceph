// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/backref/btree_backref_manager.h"

namespace crimson::os::seastore {

// 事务管理器把同一份缓存交给反向索引，重放和后台合并都从这里取增量。
BackrefManagerRef create_backref_manager(
  Cache &cache)
{
  // 返回独占的树实现，缓存的生命周期由外层管理。
  return BackrefManagerRef(
    new backref::BtreeBackrefManager(cache));
}

} // namespace crimson::os::seastore::backref

