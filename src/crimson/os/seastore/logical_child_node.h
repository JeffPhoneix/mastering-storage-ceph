// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/linked_tree_node.h"
#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"

namespace crimson::os::seastore {

// 逻辑区作为地址映射树叶节点的孩子，按逻辑起点定位父槽。
class LogicalChildNode : public LogicalCachedExtent,
			 public ChildNode<lba::LBALeafNode,
					  LogicalChildNode,
					  laddr_t> {
  // 显式选取负责叶节点反向链接的基类。
  using lba_child_node_t = ChildNode<
    lba::LBALeafNode, LogicalChildNode, laddr_t>;
public:
  // 将缓冲区或长度等构造参数转交逻辑缓存区。
  template <typename... T>
  LogicalChildNode(T&&... t) : LogicalCachedExtent(std::forward<T>(t)...) {}

  // 派生类型可在父链接解除后清理自己的事务状态。
  virtual void lcn_on_invalidated(Transaction &t) {}

  // 失效入口统一先断开对父节点的引用。
  void on_invalidated(Transaction &t) final {
    // 放下共享跟踪器，避免失效版本继续保活父节点。
    this->lba_child_node_t::on_invalidated();
    // 保留触发失效的事务上下文供派生类收尾。
    lcn_on_invalidated(t);
  }

  // 析构时只允许实际占有稳定父槽的版本清空它。
  virtual ~LogicalChildNode() {
    // 待提交版本随事务清理，影子区也不占主区的父槽。
    if (this->is_stable() && !is_shadow_extent()) {
      // 按逻辑起点找到父槽并撤下裸指针。
      lba_child_node_t::destroy();
    }
  }

  // 逻辑区在地址映射树中始终位于叶节点之下。
  bool is_btree_root() const {
    return false;
  }

  // 父槽的键取本区起始逻辑地址。
  laddr_t get_begin() const {
    return get_laddr();
  }

  // 将字节长度加到起点，要求排他终点仍落在逻辑地址单位边界。
  laddr_t get_end() const {
    return (get_laddr() + get_length()).checked_to_laddr();
  }

  // 返回持有引用，允许调用者在检查或迁移期间保留影子区。
  TCachedExtentRef<LogicalChildNode> get_shadow() const {
    return shadow;
  }

  // 为当前主区关联一个影子版本。
  void set_shadow(TCachedExtentRef<LogicalChildNode> &s) {
    // 已有关联必须先解除，不能直接覆盖。
    assert(!shadow);
    // 复制引用让调用者与主区共同持有影子区。
    shadow = s;
  }
  
  // 解除本区的关联，其他引用仍可延长影子区寿命。
  void reset_shadow() {
    shadow.reset();
  }

protected:
  // 替换旧版本时按事务来源决定是否接管旧父槽。
  void on_replace_prior(Transaction &t) final {
    // 此回调要求新版本可供用户访问。
    assert(is_seen_by_users());
    // 清理、升降层等重写事务跳过普通修改的父槽接管。
    if (!is_rewrite_transaction(t.get_src())) {
      // 普通修改沿用旧父跟踪器并把父槽改指新版本。
      lba_child_node_t::on_replace_prior();
    }
    // 两条路径都继续执行具体区类型的替换动作。
    do_on_replace_prior(t);
  }
  // 默认没有额外的派生类链接需要修正。
  virtual void do_on_replace_prior(Transaction &t) {}
  // 该基类不接受独立的数据提交回调，误入即终止。
  void on_data_commit() final {
    ceph_abort("impossible");
  }
private:
  // 空引用表示当前主区没有挂接影子区。
  TCachedExtentRef<LogicalChildNode> shadow;
};
// 用同一引用类型承载不同具体类型的逻辑孩子。
using LogicalChildNodeRef = TCachedExtentRef<LogicalChildNode>;
} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::LogicalChildNode> : fmt::ostream_formatter {};
#endif
