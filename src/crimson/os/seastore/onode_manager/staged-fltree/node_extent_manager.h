// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"
#include "crimson/common/type_helpers.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/transaction_manager.h"

#include "fwd.h"
#include "node_extent_mutable.h"
#include "node_types.h"
#include "stages/node_stage_layout.h"
#include "super.h"

namespace crimson::os::seastore {
class CollectionManager;
}

/**
 * node_extent_manager.h
 *
 * Contains general interfaces for different backends (Dummy and Seastore).
 */

namespace crimson::os::seastore::onode {

// 树节点以逻辑区间接入缓存，布局层只借用当前版本的字节。
class NodeExtent : public LogicalChildNode {
 public:
  virtual ~NodeExtent() = default;
  // 直接从区间起始处读节点头，加载与重放据此选择同一布局。
  const node_header_t& get_header() const {
    return *reinterpret_cast<const node_header_t*>(get_read());
  }
  // 返回缓冲区首地址，切换到事务副本后要重新取得。
  const char* get_read() const {
    return get_bptr().c_str();
  }
  // 普通写入只能从可变区间取得写视图。
  NodeExtentMutable get_mutable() {
    assert(is_mutable());
    return do_get_mutable();
  }

  // 返回区间持有的记录器，新块为空，稳定块可能保留重放用的空记录器。
  virtual DeltaRecorder* get_recorder() const = 0;
  // 后端接管记录器并返回本事务应继续访问的节点版本。
  virtual NodeExtentRef mutate(context_t, DeltaRecorderURef&&) = 0;

 protected:
  // 将缓冲区、长度或复制构造参数交给逻辑子节点基类。
  template <typename... T>
  NodeExtent(T&&... t) : LogicalChildNode(std::forward<T>(t)...) {}

  // 重放也从这里包装整块内存，范围以缓存区间的字节长度为准。
  NodeExtentMutable do_get_mutable() {
    return NodeExtentMutable(get_bptr().c_str(), get_length());
  }

  std::ostream& print_detail_l(std::ostream& out) const final {
    return out << ", fltree_header=" << get_header();
  }

  /**
   * Abstracted interfaces to implement:
   * - CacheExtent::duplicate_for_write() -> CachedExtentRef
   * - CacheExtent::get_type() -> extent_types_t
   * - CacheExtent::get_delta() -> ceph::bufferlist
   * - LogicalCachedExtent::apply_delta(const ceph::bufferlist) -> void
   */
};

using crimson::os::seastore::TransactionManager;
// 将树的节点操作接到后端，同一次树修改沿用调用方的事务。
class NodeExtentManager {
 public:
  virtual ~NodeExtentManager() = default;

  // 决定根跟踪器能否跨事务共享同一个根对象。
  virtual bool is_read_isolated() const = 0;

  // 读节点还可能遇到地址参数、映射缺失或范围错误。
  using read_iertr = base_iertr::extend<
    crimson::ct_error::invarg,
    crimson::ct_error::enoent,
    crimson::ct_error::erange>;
  // SeaStore 要求节点直接映射且未克隆，返回区间的逻辑地址须与请求一致。
  virtual read_iertr::future<NodeExtentRef> read_extent(
      Transaction&, laddr_t) = 0;

  // 分配接口沿用基础输入输出错误类型，SeaStore 把意外的空间不足视为致命错误。
  using alloc_iertr = base_iertr;
  // 按字节申请新节点，地址提示不保证等于分配结果。
  virtual alloc_iertr::future<NodeExtentRef> alloc_extent(
      Transaction&, laddr_hint_t hint, extent_len_t) = 0;

  // 退役时可能找不到原映射，树层会把这种情况视为异常。
  using retire_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  // SeaStore 要求映射引用计数减至零，提交回调才对退役集调用 mark_space_free。
  virtual retire_iertr::future<> retire_extent(
      Transaction&, NodeExtentRef) = 0;

  // 普通集合未登记时返回空入口，读取失败仍走错误通道。
  using getsuper_iertr = base_iertr;
  // Returns null if the tree does not exist: its collection is not
  // registered (removed, or not created yet).
  // 元数据集合从专用根字段取址，普通集合从集合记录取址。
  virtual getsuper_iertr::future<Super::URef> get_super(
      Transaction&, RootNodeTracker&) = 0;

  virtual std::ostream& print(std::ostream& os) const = 0;

  static NodeExtentManagerURef create_dummy(bool is_sync);
  // 每棵集合树独占一个后端实例，借用分片的两个管理器。
  static NodeExtentManagerURef create_seastore(
      TransactionManager &tm,
      coll_t cid,
      crimson::os::seastore::CollectionManager &collection_manager,
      laddr_t min_laddr = L_ADDR_MIN);
};
inline std::ostream& operator<<(std::ostream& os, const NodeExtentManager& nm) {
  return nm.print(os);
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::onode::NodeExtent> : fmt::ostream_formatter {};
#endif
