// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cached_extent.h"

namespace crimson::os::seastore {

// 根块以完整根值作为日志增量，恢复无需另找独立的根块磁盘位置。
/**
 * RootBlock
 *
 * Holds the physical addresses of all metadata roots.
 * In-memory values may be
 * - absolute: reference to block which predates the current transaction
 * - record_relative: reference to block updated in this transaction
 *   if !pending()
 *
 * Journal replay only considers deltas and must always discover the most
 * recent value for the RootBlock.  Because the contents of root_t above are
 * very small, it's simplest to stash the entire root_t value into the delta
 * and never actually write the RootBlock to a physical location (safe since
 * nothing references the location of the RootBlock).
 *
 * As a result, Cache treats the root differently in a few ways including:
 * - state will only ever be DIRTY or MUTATION_PENDING
 * - RootBlock's never show up in the transaction fresh or dirty lists --
 *   there's a special Transaction::root member for when the root needs to
 *   be mutated.
 *
 * TODO: Journal trimming will need to be aware of the most recent RootBlock
 * delta location, or, even easier, just always write one out with the
 * mutation which changes the journal trim bound.
 */
struct RootBlock : CachedExtent {
  // 名义大小为 4 KiB，日志载荷长度另按根结构计算。
  constexpr static extent_len_t SIZE = 4<<10;
  // 用带类型的缓存引用维持根块及其事务版本的寿命。
  using Ref = TCachedExtentRef<RootBlock>;

  // 只有这份根值写入增量，下面两个内存指针不参与持久化。
  root_t root;

  // 借用逻辑地址树的缓存根节点，空值表示尚未建立该链接。
  CachedExtent* lba_root_node = nullptr;
  // 反向引用树独立维护根链接，两棵树可分别发生替换。
  CachedExtent* backref_root_node = nullptr;

  // 使用缓存区间的根专用构造路径，无需为普通数据块准备载荷。
  RootBlock() : CachedExtent(root_construct_t()) {};

  // 复制事务版本时保留根值，清空树指针以免沿用旧版本的链接。
  RootBlock(const RootBlock &rhs)
    : CachedExtent(rhs),
      root(rhs.root),
      // 新版本的两棵树在建立新链接或替换旧版本时各自接回。
      lba_root_node(nullptr),
      backref_root_node(nullptr)
  {}

  // 根自身不走普通数据区间的物理重写回调。
  void on_rewrite(Transaction&, CachedExtent&, extent_len_t) final {}

  // 为事务写时复制独立根值，原版本仍可由既有引用访问。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    return CachedExtentRef(new RootBlock(*this));
  };

  // 静态类型标记让缓存按根块特例组织增量。
  static constexpr extent_types_t TYPE = extent_types_t::ROOT;
  // 经基类访问时也返回根类型，供提交和恢复分派。
  extent_types_t get_type() const final {
    return extent_types_t::ROOT;
  }

  // 替换旧根块时重新连接需要沿用的树根。
  void on_replace_prior(Transaction &t) final;

  // 生成可独立覆盖旧值的完整根增量，不依赖逐字段修改历史。
  /// dumps root as delta
  ceph::bufferlist get_delta() final {
    ceph::bufferlist bl;
    // 仅为根结构分配载荷，不把缓存基类和节点指针写入日志。
    ceph::buffer::ptr bptr(sizeof(root_t));
    // 将当前根值复制到独立缓冲区，保留尚待修正的相对地址。
    *reinterpret_cast<root_t*>(bptr.c_str()) = root;
    // 缓冲链持有这份快照，后续内存根修改不影响已生成的增量。
    bl.append(bptr);
    return bl;
  }

  // 重放时用日志快照覆盖根值，再解析其中的记录相对地址。
  /// overwrites root
  void apply_delta_and_adjust_crc(paddr_t base, const ceph::bufferlist &_bl) final {
    // 必须恰好包含一个完整根结构，不能按部分更新解释。
    assert(_bl.length() == sizeof(root_t));
    // 复制缓冲链描述，在本地整理分片而不修改调用方的链。
    ceph::bufferlist bl = _bl;
    // 合并为连续内存后才能从首片读取整个结构。
    bl.rebuild();
    // 先恢复写入时的原始根值，再结合所在记录的位置修正。
    root = *reinterpret_cast<const root_t*>(bl.front().c_str());
    // 只换算逻辑地址树和反向引用树中的相对根地址，绝对地址保持原值。
    root.adjust_addrs_from_base(base);
  }

  // 正常提交获得记录数据基址后，对内存根执行与重放一致的换算。
  /// Patches relative addrs in memory based on record commit addr
  void on_delta_write(paddr_t record_block_offset) final {
    root.adjust_addrs_from_base(record_block_offset);
  }

  // 没有独立物理根块可加载，误入普通加载完成路径即终止。
  complete_load_ertr::future<> complete_load() final {
    ceph_abort_msg("Root is only written via deltas");
  }

  // 首次保存根值也必须走增量路径，不能按普通新块完成写入。
  void on_initial_write() final {
    ceph_abort_msg("Root is only written via deltas");
  }

  // 借出当前版本的根值，写入者须在正确的事务副本上操作。
  root_t &get_root() { return root; }

  std::ostream &print_detail(std::ostream &out) const final {
    return out << ", root_block(lba_root_node=" << (void*)lba_root_node
	       << ", backref_root_node=" << (void*)backref_root_node
	       << ")";
  }
};
// 对外保留具体根块类型，便于链接器持有父节点引用。
using RootBlockRef = RootBlock::Ref;

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::RootBlock> : fmt::ostream_formatter {};
#endif
