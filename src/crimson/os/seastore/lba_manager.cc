// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/lba/btree_lba_manager.h"

namespace crimson::os::seastore {

// 工厂把逻辑映射实现固定为 B 树，设备后端在事务管理器中另行选择。
LBAManagerRef lba::create_lba_manager(Cache &cache, store_index_t store_index) {
  // 将同一分片的缓存和存储索引传给树，管理器所有权交给调用方。
  return LBAManagerRef(new lba::BtreeLBAManager(cache, store_index));
}

}
