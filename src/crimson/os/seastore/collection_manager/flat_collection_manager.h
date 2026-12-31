// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/ceph_assert.h"

#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"

namespace crimson::os::seastore::collection_manager {

// 将分片的集合目录存放在单个可扩容的逻辑块中。
class FlatCollectionManager : public CollectionManager {
  // 借用分片的事务管理器，集合块与上层操作共用同一事务。
  TransactionManager &tm;

  // 将管理器和当前事务按引用传给节点，调用期间两者都须存活。
  coll_context_t get_coll_context(Transaction &t) {
    return coll_context_t{tm, t};
  }

  // 根块读取沿用事务管理器的读错误集合。
  using get_root_iertr = base_iertr;
  // 读取成功后交付持有具体节点的缓存引用。
  using get_root_ret = get_root_iertr::future<FlatCollectionNodeRef>;
  // 用根描述中的逻辑地址和字节长度读取本事务可见的集合表。
  get_root_ret get_coll_root(const coll_root_t &coll_root, Transaction &t);

public:
  // 创建管理器时绑定负责该分片的事务管理器。
  explicit FlatCollectionManager(TransactionManager &tm);

  // 向 onode 管理器提供查询和回填树根所需的通用节点接口。
  get_coll_node_ret get_coll_node(const coll_root_t &coll_root, Transaction &t) final;

  // 为新存储分配初始集合块，返回需由调用方写入根块的描述。
  mkfs_ret mkfs(Transaction &t) final;

  // 创建时可能替换整个集合块，调用者须检查根描述是否需要写回。
  create_ret create(coll_root_t &coll_root, Transaction &t, coll_t cid,
                    coll_info_t info) final;

  // 在给定事务视图中列出集合及各自的分裂位数和树根。
  list_ret list(const coll_root_t &coll_root, Transaction &t) final;

  // 擦除集合项后保留原块容量，树跟踪由上层另行清理。
  remove_ret remove(const coll_root_t &coll_root, Transaction &t, coll_t cid) final;

  // 替换已有集合的完整信息，无需改变集合表的位置。
  update_ret update(const coll_root_t &coll_root, Transaction &t, coll_t cid, coll_info_t info) final;
};
// 分片通过独占指针管理集合管理器的生命周期。
using FlatCollectionManagerRef = std::unique_ptr<FlatCollectionManager>;
}
