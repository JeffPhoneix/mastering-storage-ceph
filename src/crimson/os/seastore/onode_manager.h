// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "common/hobject.h"
#include "osd/osd_types.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/onode.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/osd/exceptions.h"

namespace crimson::os::seastore {

// 按集合选择对象索引，返回的节点引用关联当前事务看到的树记录。
class OnodeManager {
public:
  // 格式化与后续建树都由调用方负责提交。
  using mkfs_iertr = base_iertr;
  using mkfs_ret = mkfs_iertr::future<>;
  // 平铺目录建好之前先建立元数据集合的空对象树。
  virtual mkfs_ret mkfs(Transaction &t) = 0;

  // 普通集合的建树操作沿用事务错误通道。
  using create_tree_iertr = base_iertr;
  using create_tree_ret = create_tree_iertr::future<>;
  // 普通集合先建目录项再初始化树根，元数据集合在格式化时已建树，创建目录项后跳过此步。
  virtual create_tree_ret create_tree(Transaction &t, coll_t cid) = 0;

  // FLTree 只从内存表摘掉树实例，既不删除目录项，也不回收持久化根区间。
  virtual void remove_tree(coll_t cid) = 0;

  // 存在性查询把未找到作为正常布尔结果。
  using contains_onode_iertr = base_iertr;
  using contains_onode_ret = contains_onode_iertr::future<bool>;
  // 仅在指定集合的树中判断完整对象键是否存在。
  virtual contains_onode_ret contains_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) = 0;

  // 读取已有节点时，缺键通过独立错误返回。
  using get_onode_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  using get_onode_ret = get_onode_iertr::future<
    OnodeRef>;
  // 成功时交出对象引用，调用者可继续读取这一版本的布局。
  virtual get_onode_ret get_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) = 0;

  // 插入可能超出树允许的大小，调用者须保留该错误。
  using get_or_create_onode_iertr = base_iertr::extend<
    crimson::ct_error::value_too_large>;
  using get_or_create_onode_ret = get_or_create_onode_iertr::future<
    OnodeRef>;
  // 命中时用已有记录构造节点引用，新建时再查找同一对象的其他版本以复用本地对象标识。
  virtual get_or_create_onode_ret get_or_create_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) = 0;

  // 批量操作与单键插入共享大小限制。
  using get_or_create_onodes_iertr = base_iertr::extend<
    crimson::ct_error::value_too_large>;
  using get_or_create_onodes_ret = get_or_create_onodes_iertr::future<
    std::vector<OnodeRef>>;
  // 实现按输入顺序逐项取得节点，全部成功后才返回引用向量。
  virtual get_or_create_onodes_ret get_or_create_onodes(
    Transaction &trans,
    const coll_t &cid,
    const std::vector<ghobject_t> &hoids) = 0;

  // 删除完成表示本事务的索引修改结束。
  using erase_onode_iertr = base_iertr;
  using erase_onode_ret = erase_onode_iertr::future<>;
  // 实现先将节点标为已删除再从树中移除，其他持有者也须检查存活状态。
  virtual erase_onode_ret erase_onode(
    Transaction &trans,
    const coll_t &cid,
    OnodeRef &onode) = 0;

  // 列表以对象个数限制本批大小。
  using list_onodes_iertr = base_iertr;
  // 第二项给出首个未返回的键、请求终点或树末尾的最大键哨兵。
  using list_onodes_bare_ret = std::tuple<std::vector<ghobject_t>, ghobject_t>;
  using list_onodes_ret = list_onodes_iertr::future<list_onodes_bare_ret>;
  // 从不小于起点的键开始，遇到排他终点、树尾或数量上限即停。
  virtual list_onodes_ret list_onodes(
    Transaction &trans,
    const coll_t cid,
    const ghobject_t start,
    const ghobject_t end,
    uint64_t limit) = 0;

  // 允许分片通过接口销毁其对象索引实现。
  virtual ~OnodeManager() {}
};
// 管理器由分片独占，单个节点另由侵入式引用持有。
using OnodeManagerRef = std::unique_ptr<OnodeManager>;

}
