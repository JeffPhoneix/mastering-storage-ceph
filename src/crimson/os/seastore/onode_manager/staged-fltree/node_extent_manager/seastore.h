// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/collection_manager.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_delta_recorder.h"

/**
 * seastore.h
 *
 * Seastore backend implementations.
 */

namespace crimson::os::seastore::onode {

// 将事务所见的树根与保存根地址的元数据关联起来，供换根时写回。
class SeastoreSuper final: public Super {
 public:
  // meta collection: root lives in root_t::meta_onode_root, no coll_node.
  // 元集合直接借用事务管理器访问根块，保留空的集合节点引用。
  SeastoreSuper(Transaction& t, RootNodeTracker& tracker,
                laddr_t root_addr, TransactionManager& tm)
    : Super(t, tracker), root_addr{root_addr}, tm{tm} {}
  // root lives in that collection's coll_info_t
  // 普通集合连同节点引用和分裂位数一起保存，换根时需要重写整条集合值。
  SeastoreSuper(Transaction& t, RootNodeTracker& tracker,
                laddr_t root_addr, TransactionManager& tm, coll_t cid,
                CollectionNode::CollectionNodeRef coll_node,
                unsigned split_bits)
    : Super(t, tracker), root_addr{root_addr}, tm{tm}, cid{cid},
      coll_node{std::move(coll_node)}, split_bits{split_bits} {}
  // 集合节点引用随句柄释放，基类负责解除根跟踪。
  ~SeastoreSuper() override = default;
 protected:
  // 同一事务换根后直接读到新地址，无需再次查询集合。
  laddr_t get_root_laddr() const override {
    return root_addr;
  }
  // 在修改树结构的同一事务中更新根入口，持久化由外层提交完成。
  void write_root_laddr(context_t c, laddr_t addr) override {
    LOG_PREFIX(OTree::Seastore);
    // 先同步当前句柄，后续访问沿新的逻辑地址寻根。
    root_addr = addr;
    // 只有普通集合的根入口位于集合节点内。
    if (coll_node) {
      SUBDEBUGT(seastore_onode, "update coll {} onode root {} ...",
                c.t, cid, addr);
      // 保存的引用可能早于本事务对集合节点的其他修改，先取当前可见版本。
      auto view = tm.get_etvr().peek_extent_viewable_by_trans(c.t, coll_node);
      // 保留事务的可写版本，避免直接修改其他事务仍可读取的节点。
      coll_node = tm.get_mutable_extent(c.t, view->cast<CollectionNode>())
        ->cast<CollectionNode>();
      // 按集合标识替换根地址，同时保留读取该条目时的分裂位数。
      coll_node->update_value(
        collection_manager::coll_context_t{tm, c.t}, cid,
        collection_manager::coll_value_t{split_bits, addr});
    } else {
      SUBDEBUGT(seastore_onode, "update meta onode root {} ...", c.t, addr);
      // 元集合改写根块可写副本中的专用字段。
      tm.write_meta_onode_root(c.t, addr);
    }
  }
 private:
  // 当前事务中这棵树的根逻辑地址。
  laddr_t root_addr;
  // 借用创建句柄的管理器，根更新与节点修改走同一事务。
  TransactionManager &tm;
  // 普通集合在集合节点中的查找键。
  coll_t cid;
  // 持有普通集合所在的节点，空引用标识元集合路径。
  CollectionNode::CollectionNodeRef coll_node;
  // 普通集合从条目取得该位数，元集合不使用默认零值。
  unsigned split_bits = 0;
};

// 将树节点接入缓存的写时复制、日志增量提取和恢复接口。
class SeastoreNodeExtent final: public NodeExtent {
 public:
  // 接管已有缓冲区，节点头和各级键都从这段内存读取。
  explicit SeastoreNodeExtent(ceph::bufferptr &&ptr)
    : NodeExtent(std::move(ptr)) {}
  // 按字节数构造区间，节点内容由后续读入或初始化提供。
  explicit SeastoreNodeExtent(extent_len_t length)
    : NodeExtent(length) {}
  // 复制节点基类状态，新版本不继承原版本的增量记录器。
  SeastoreNodeExtent(const SeastoreNodeExtent& other)
    : NodeExtent(other) {}
  // 事务放弃时允许随副本销毁尚未提交的增量。
  ~SeastoreNodeExtent() override = default;

  // 缓存按这个类型标识构造分阶段布局的树节点。
  constexpr static extent_types_t TYPE = extent_types_t::ONODE_BLOCK_STAGED;
  // 通过缓存基类访问时仍报告与分配模板一致的类型。
  extent_types_t get_type() const override {
    return TYPE;
  }

 protected:
  // 从只读节点切换到事务可写版本，并接管访问器创建的编码器。
  NodeExtentRef mutate(context_t, DeltaRecorderURef&&) override;

  // 访问器只借用记录器，尚未安装时返回空指针。
  DeltaRecorder* get_recorder() const override {
    return recorder.get();
  }

  // 缓存需要独立写副本时保留节点的具体类型。
  CachedExtentRef duplicate_for_write(Transaction&) override {
    return CachedExtentRef(new SeastoreNodeExtent(*this));
  }
  // 缓存准备日志记录时取走本轮修改编码。
  ceph::bufferlist get_delta() override {
    // 增量写必须已安装记录器，缺失时不能用空增量代替。
    assert(recorder);
    // 移交编码缓冲区，重复提取无法再次取得同一批操作。
    return recorder->get_delta();
  }
  // 恢复时按节点布局把日志操作应用到已有内容上。
  void apply_delta(const ceph::bufferlist&) override;

 private:
  // 节点独占记录器，正常修改时编码，恢复时可复用空的解码器。
  DeltaRecorderURef recorder;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::onode::SeastoreNodeExtent> : fmt::ostream_formatter {};
#endif

namespace crimson::os::seastore::onode {

// 让节点从上下文的通用管理器引用取得所属的事务管理器。
class TransactionManagerHandle : public NodeExtentManager {
 public:
  // 绑定树创建时传入的管理器，不转移其所有权。
  TransactionManagerHandle(TransactionManager &tm) : tm{tm} {}
  // 节点申请可写副本时也通过此引用访问缓存。
  TransactionManager &tm;
};

// 每个集合的树各有一个管理器，节点共用事务管理器的逻辑地址空间。
class SeastoreNodeExtentManager final: public TransactionManagerHandle {
 public:
  // 固定集合标识和访问集合元数据所需的服务，具体事务由每次调用传入。
  SeastoreNodeExtentManager(
      TransactionManager &tm, laddr_t min,
      coll_t cid, CollectionManager &collection_manager)
      : TransactionManagerHandle(tm), addr_min{min},
        cid{cid}, collection_manager{collection_manager} {}

  // 销毁树的管理器不会移除持久化节点，移除须显式进入事务。
  ~SeastoreNodeExtentManager() override = default;

 protected:
  // 树据此按事务分别跟踪根，避免共享另一事务尚未提交的根。
  bool is_read_isolated() const override { return true; }

  // 按逻辑地址读取本事务可见的树节点，只接受直接且未克隆的映射。
  read_iertr::future<NodeExtentRef> read_extent(
      Transaction& t, laddr_t addr) override {
    SUBTRACET(seastore_onode, "reading at {} ...", t, addr);
    // 等事务管理器完成映射查询和节点读取，失败时跳过成功回调。
    return tm.read_extent<SeastoreNodeExtent>(t, addr
    ).si_then([addr, &t](auto maybe_indirect_extent)
              -> read_iertr::future<NodeExtentRef> {
      // 取出节点引用，返回前仍需核对外层映射信息。
      auto e = maybe_indirect_extent.extent;
      SUBTRACET(seastore_onode,
          "read {}B at {} -- {}",
          t, e->get_length(), e->get_laddr(), *e);
      // 树中的地址直接指向完整节点，无需按间接映射截取子区间。
      assert(!maybe_indirect_extent.is_indirect());
      // 节点不走克隆共享路径，移除映射前预期只有一个引用。
      assert(!maybe_indirect_extent.is_clone);
      // 节点自身的逻辑地址必须与树层请求的地址一致。
      assert(e->get_laddr() == addr);
      std::ignore = addr;
      // 将持有节点的引用交给树层，映射包装可随回调结束释放。
      return read_iertr::make_ready_future<NodeExtentRef>(e);
    });
  }

  // 为新节点申请逻辑元数据区间，返回后由树层初始化布局。
  alloc_iertr::future<NodeExtentRef> alloc_extent(
      Transaction& t, laddr_hint_t hint, extent_len_t len) override {
    SUBTRACET(seastore_onode, "allocating {}B with hint {} ...", t, len, hint);
    // 透传逻辑地址提示和字节长度，等待管理器分配缓冲区并建立映射。
    return tm.alloc_non_data_extent<SeastoreNodeExtent>(t, hint, len
    ).si_then([len, &t](auto extent) {
      SUBDEBUGT(seastore_onode,
          "allocated {}B at {} -- {}",
          t, extent->get_length(), extent->get_laddr(), *extent);
      // 树层将直接初始化整块内容，拿到非首次待写的版本就终止。
      if (!extent->is_initial_pending()) {
        SUBERRORT(seastore_onode,
            "allocated {}B but got invalid extent: {}",
            t, len, *extent);
        ceph_abort_msg("fatal error");
      }
      // 节点布局按请求的字节数计算边界，实际长度必须一致。
      assert(extent->get_length() == len);
      std::ignore = len;
      // 交回可初始化的节点，分配完成时事务仍待提交。
      return NodeExtentRef(extent);
    }).handle_error_interruptible(
      // 此接口把空间不足视为意外错误，其余契约内错误继续上抛。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      alloc_iertr::pass_further{}
    );
  }

  // 在当前事务中撤销节点映射，物理空间的释放记账留到提交完成阶段。
  retire_iertr::future<> retire_extent(
      Transaction& t, NodeExtentRef _extent) override {
    // 按节点引用调用移除接口，让管理器定位对应的直接映射。
    LogicalChildNodeRef extent = _extent;
    auto addr = extent->get_laddr();
    auto len = extent->get_length();
    SUBDEBUGT(seastore_onode,
        "retiring {}B at {} -- {} ...",
        t, len, addr, *extent);
    // 管理器递减映射引用计数，归零时把节点交给缓存退役。
    return tm.remove(t, extent).si_then([addr, len, &t] (unsigned cnt) {
      // 返回值是剩余映射引用数，树节点不应再由其他映射持有。
      assert(cnt == 0);
      SUBTRACET(seastore_onode, "retired {}B at {} ...", t, len, addr);
    });
  }

  // 为当前事务取得根句柄，普通集合尚未登记或已删除时返回空句柄。
  getsuper_iertr::future<Super::URef> get_super(
      Transaction& t, RootNodeTracker& tracker) override {
    SUBTRACET(seastore_onode, "get root ...", t);
    // 元集合在根块中有专用入口，跳过普通集合目录。
    if (cid == coll_t::meta()) {
      // 等待读出事务可见的元集合树根地址。
      auto root_addr = co_await tm.read_meta_onode_root(t);
      SUBTRACET(seastore_onode, "meta got root {}", t, root_addr);
      // 构造不带集合节点的句柄，后续换根也走根块路径。
      co_return Super::URef(new SeastoreSuper(t, tracker, root_addr, tm));
    }
    // 先定位集合目录，目录根与目标集合的树根是两个地址。
    auto coll_root = co_await tm.read_collection_root(t);
    // 用同一事务读取目录节点，读取失败不能当作集合缺失。
    auto coll_node = co_await collection_manager.get_coll_node(coll_root, t
    ).handle_error_interruptible(
      // 只透传取根接口声明的错误，其余错误触发断言。
      getsuper_iertr::pass_further{},
      crimson::ct_error::assert_all(
        "SeastoreNodeExtentManager::get_super: unexpected error reading "
        "collection node"));
    // 查询可能早于集合创建，此时允许树对象存在但没有根。
    if (!coll_node->contains(cid)) {
      SUBDEBUGT(seastore_onode, "coll {} does not exist", t, cid);
      // 上层据空句柄结束查找，不会继续读取根节点。
      co_return Super::URef();
    }
    // 确认条目存在后，从同一条目取得根地址和分裂位数。
    auto &value = coll_node->get_value(cid);
    SUBTRACET(seastore_onode, "coll {} got root {}", t, cid, value.onode_root);
    // 让句柄持有目录节点引用，供后续换根时取得可写版本。
    co_return Super::URef(new SeastoreSuper(
      t, tracker, value.onode_root, tm, cid, coll_node, value.bits));
  }

  std::ostream& print(std::ostream& os) const override {
    os << "SeastoreNodeExtentManager";
    return os;
  }

 private:
  static LOG_PREFIX(OTree::Seastore);

  // 保存构造时传入的逻辑地址下界，本类分配时直接使用调用方的提示。
  const laddr_t addr_min;

  // collection_manager of this cid.
  // 树所属的集合，决定从根块还是集合目录寻根。
  const coll_t cid;
  // 借用集合管理器，把目录根解析为可查找集合条目的节点。
  CollectionManager &collection_manager;
};

}
