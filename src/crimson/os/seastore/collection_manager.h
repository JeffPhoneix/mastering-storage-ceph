// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "osd/osd_types.h"

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/logical_child_node.h"

namespace crimson::os::seastore {

// 目录枚举把每个集合标识与这两项可持久化信息配对。
struct coll_info_t {
  // 分裂位数决定集合对应的对象哈希范围。
  unsigned split_bits;
  // root of this collection's onode tree (see FLTreeOnodeManager)
  // 记录该集合对象索引的逻辑根地址，建树前可为空。
  laddr_t onode_root;

  // 两项都相等才表示目录信息一致。
  bool operator==(const coll_info_t &rhs) const = default;
};

namespace collection_manager {
// 目录节点变更需要同时知道由谁申请可写版本以及修改属于哪笔事务。
struct coll_context_t {
  // 借用当前分片的区间管理入口。
  TransactionManager &tm;
  // 保持目录更新与对象树更新处在同一事务视图。
  Transaction &t;
};

// 平铺目录以集合标识为键，值按固定顺序编码。
struct coll_value_t {
  // 持久化分裂位数，零表示没有按这些位继续细分。
  uint32_t bits = 0;
  // 空地址让新目录项可先于对象树根建立。
  laddr_t onode_root = L_ADDR_NULL;

  // 编解码共用同一字段顺序，以版本一封装目录值。
  DENC(coll_value_t, v, p) {
    DENC_START(1, 1, p);
    // 先保存分裂位数，再保存对象树的逻辑地址。
    denc(v.bits, p);
    denc(v.onode_root, p);
    DENC_FINISH(p);
  }
};
}
}
WRITE_CLASS_DENC(crimson::os::seastore::collection_manager::coll_value_t)

namespace crimson::os::seastore {

/// Interface for a collection's persisted onode-tree root node.
// 一个平铺节点可容纳多个集合，元数据集合的对象树根另由事务管理器保存。
struct CollectionNode : LogicalChildNode {
  // 持有缓存节点引用，避免异步访问期间节点被释放。
  using CollectionNodeRef = TCachedExtentRef<CollectionNode>;

  // 从已有区间接管缓冲区，供读取持久化目录使用。
  explicit CollectionNode(ceph::bufferptr &&ptr)
    : LogicalChildNode(std::move(ptr)) {}
  // 新建或扩容时按字节长度准备节点。
  explicit CollectionNode(extent_len_t length)
    : LogicalChildNode(length) {}

  // 平铺节点对缺失的集合触发断言，返回的引用仅在该目录记录有效时可用。
  virtual const collection_manager::coll_value_t &get_value(coll_t cid) const = 0;
  // 允许调用方先检查成员关系再取值。
  virtual bool contains(coll_t cid) const = 0;
  // 调用方先取得本事务的可写节点，再用原分裂位数和新对象树根更新目录项。
  virtual void update_value(
    collection_manager::coll_context_t cc, coll_t coll,
    collection_manager::coll_value_t value) = 0;
};
// 对外统一使用带缓存引用计数的节点句柄。
using CollectionNodeRef = CollectionNode::CollectionNodeRef;

/// Interface for maintaining set of collections
// 管理集合目录及其根位置，对象条目的增删由各集合的对象树承担。
class CollectionManager {
public:
  // 目录读取继承事务管理器的区间读取错误。
  using base_iertr = TransactionManager::read_extent_iertr;

    /// Initialize collection manager instance for an empty store
  // 建空目录需要分配逻辑区间，失败沿分配错误通道返回。
  using mkfs_iertr = TransactionManager::alloc_extent_iertr;
  using mkfs_ret = mkfs_iertr::future<coll_root_t>;
  // 返回新目录的位置和大小，由格式化调用方写进事务根。
  virtual mkfs_ret mkfs(
    Transaction &t) = 0;

  /// Get the collection's persisted root node
  // 读取结果持有整个目录节点，后续可按不同集合标识查询。
  using get_coll_node_iertr = base_iertr;
  using get_coll_node_ret = get_coll_node_iertr::future<CollectionNode::CollectionNodeRef>;
  // 用根中记录的逻辑位置和字节长度读取当前事务版本。
  virtual get_coll_node_ret get_coll_node(
    const coll_root_t &coll_root,
    Transaction &t) = 0;

  /// Create collection
  // 创建成功只表示目录项已写入事务，根变化通过引用传回。
  using create_iertr = base_iertr;
  using create_ret = create_iertr::future<>;
  // 平铺节点溢出时按两倍大小迁移，调用者须保留根到异步完成，再按 must_update() 写回。
  // 扩容到 4 MiB 或更大时断言失败，分配返回 ENOSPC 也不会在这里重试。
  virtual create_ret create(
    coll_root_t &root,
    Transaction &t,
    coll_t cid,
    coll_info_t info
  ) = 0;

  // 枚举结果逐项保留集合标识及其分裂位数和对象树根。
  /// List collections with info
  using list_iertr = base_iertr;
  using list_ret_bare = std::vector<std::pair<coll_t, coll_info_t>>;
  using list_ret = list_iertr::future<list_ret_bare>;
  // 在同一事务视图中读取目录，供分片恢复集合信息。
  virtual list_ret list(
    const coll_root_t &root,
    Transaction &t) = 0;

  /// Remove cid
  // 删除目录项只返回完成状态，树缓存由上层另行清理。
  using remove_iertr = base_iertr;
  using remove_ret = remove_iertr::future<>;
  // 删除目录项后，分片只从内存摘掉对象树，当前实现会遗留该树的根区间。
  virtual remove_ret remove(
    const coll_root_t &coll_root,
    Transaction &t,
    coll_t cid) = 0;

  /// Update info for cid
  // 更新沿用目录访问的错误通道。
  using update_iertr = base_iertr;
  using update_ret = base_iertr::future<>;
  // 用整份集合信息替换旧值，只改分裂位数时也要传回原树根。
  virtual update_ret update(
    const coll_root_t &coll_root,
    Transaction &t,
    coll_t cid,
    coll_info_t info
  ) = 0;

  // 允许通过接口销毁平铺目录实现。
  virtual ~CollectionManager() {}
};
// 分片独占目录管理器，对象管理器借用它定位集合。
using CollectionManagerRef = std::unique_ptr<CollectionManager>;

namespace collection_manager {
/* creat CollectionMapManager for Collection  */
// 将目录操作绑定到指定分片的事务管理器。
CollectionManagerRef create_coll_manager(
  TransactionManager &trans_manager);

}

}
