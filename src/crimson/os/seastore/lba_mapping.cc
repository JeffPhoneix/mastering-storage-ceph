// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/lba_mapping.h"
#include "crimson/os/seastore/lba/btree_lba_manager.h"

namespace crimson::os::seastore {

std::ostream &operator<<(std::ostream &out, const LBAMapping &rhs)
{
  if (rhs.is_end()) {
    return out << "LBAMapping(END)";
  }
  out << "LBAMapping(" << rhs.get_key()
      << "~0x" << std::hex << rhs.get_length();
  if (rhs.is_complete()) {
    out << std::dec
	<< "->" << rhs.get_val();
  } else {
    out << std::dec << "->" << rhs.indirect_cursor->iter.get_val();
  }
  if (rhs.is_complete_indirect()) {
    out << ",indirect(" << rhs.get_intermediate_base()
        << "~0x" << std::hex << rhs.get_intermediate_length()
        << "@0x" << rhs.get_intermediate_offset() << std::dec
        << ")";
  }
  out << ")";
  return out;
}

std::ostream &operator<<(std::ostream &out, const lba_mapping_list_t &rhs)
{
  bool first = true;
  out << '[';
  for (const auto &i: rhs) {
    out << (first ? "" : ",") << i;
    first = false;
  }
  return out << ']';
}

using lba::LBALeafNode;

// 从直接映射的叶槽查询逻辑子节点，未链接时把后续挂接所需的位置交给调用方。
get_child_ret_t<LBALeafNode, LogicalChildNode>
LBAMapping::get_logical_extent(Transaction &t) const
{
  // 只有间接键时还不知道数据所在的叶槽，须先解析到直接项。
  assert(is_linked_direct());
  // 叶已失效、槽位发生变动或事务视图已切换时，旧游标不能用于查子节点。
  ceph_assert(direct_cursor->is_viewable());
  // 槽位来自游标绑定的事务，禁止拿它查询另一事务的缓存版本。
  ceph_assert(direct_cursor->ctx.trans.get_trans_id()
	      == t.get_trans_id());
  // 树尾也用直接游标表示，但没有对应的数据项。
  assert(!direct_cursor->is_end());
  auto &i = *direct_cursor;
  // 必须有实际叶内下标才能访问子指针数组。
  assert(i.get_pos() != BTREENODE_POS_NULL);
  ceph_assert(t.get_trans_id() == i.ctx.trans.get_trans_id());
  // 叶节点同时维护映射条目和按槽排列的缓存子指针。
  auto p = direct_cursor->parent->cast<LBALeafNode>();
  // 命中时返回事务可见版本的异步结果，待提交叶缺少链接时还会按键回查稳定叶。
  return p->template get_child<LogicalChildNode>(
    t, i.ctx.cache, i.get_pos(), i.get_laddr());
}

// 查询子区间能否跨事务共享，CLEAN 和 DIRTY 都算稳定，仍可能有在途 I/O。
bool LBAMapping::is_stable() const {
  // 状态属于直接项指向的区间，须在当前事务可见的非尾槽上查询。
  assert(is_linked_direct());
  ceph_assert(direct_cursor->is_viewable());
  assert(!direct_cursor->is_end());
  auto leaf = direct_cursor->parent->cast<LBALeafNode>();
  // 叶按槽位和逻辑键查事务视图，未找到缓存子区间时也返回真。
  return leaf->is_child_stable(
    direct_cursor->ctx,
    direct_cursor->get_pos(),
    direct_cursor->get_laddr());
}

// 判断数据是否已不可变，允许映射元数据仍待提交。
bool LBAMapping::is_data_stable() const {
  // 即使查询的是间接子范围，也要用已解析且仍可见的直接项定位数据。
  assert(is_linked_direct());
  ceph_assert(direct_cursor->is_viewable());
  assert(!direct_cursor->is_end());
  auto leaf = direct_cursor->parent->cast<LBALeafNode>();
  // 仅检查数据时还接受 EXIST_CLEAN，未缓存子区间时同样按稳定处理。
  return leaf->is_child_data_stable(
    direct_cursor->ctx,
    direct_cursor->get_pos(),
    direct_cursor->get_laddr());
}

// 沿调用方查询的逻辑键顺序前进一步，返回下一项或树尾标记。
base_iertr::future<LBAMapping> LBAMapping::next()
{
  LOG_PREFIX(LBAMapping::next);
  // 在异步刷新前保留操作上下文，后续遍历继续使用同一事务和缓存。
  auto ctx = get_effective_cursor().ctx;
  // 前序写入可能已移动叶槽，先按原键重新定位再前进。
  auto mapping = co_await refresh();
  SUBDEBUGT(seastore_lba, "{}", ctx.trans, mapping);
  // 让树操作持有映射，直到异步迭代成功后把更新的映射移回协程。
  mapping = co_await with_btree_state<lba::LBABtree, LBAMapping>(
    ctx.cache,
    ctx,
    std::move(mapping),
    [ctx](auto &btree, auto &mapping) mutable {
    // 间接映射从别名所在的槽继续扫描，沿目标直接项前进会跳到另一段键空间。
    auto &cursor = mapping.get_effective_cursor();
    auto iter = btree.make_partial_iter(ctx, cursor);
    // 跨叶查找可能挂起，只有成功取得后继才替换映射，错误沿异步链上传。
    return iter.next(ctx).si_then([ctx, &mapping](auto iter) {
      // 树尾没有值可读，只有值指向逻辑地址的条目才需要后续解析。
      if (!iter.is_end() && iter.get_val().pladdr.is_laddr()) {
        // 遍历只保留间接游标，读取数据时再查目标直接项。
	mapping = LBAMapping::create_indirect(nullptr, iter.get_cursor(ctx));
      } else {
        // 普通直接项与树尾共用单游标表示。
	mapping = LBAMapping::create_direct(iter.get_cursor(ctx));
      }
    });
  });
  co_return mapping;
}

// 返回刷新后的映射副本，调用方无需让原映射存活到异步查找完成。
base_iertr::future<LBAMapping> LBAMapping::refresh()
{
  // 所持游标都可见时直接复制引用，无需重新访问树。
  if (is_viewable()) {
    return base_iertr::make_ready_future<LBAMapping>(*this);
  }
  // 两个引用由异步操作保管，游标本身仍与其他映射副本共享。
  return seastar::do_with(
    direct_cursor,
    indirect_cursor,
    [](auto &direct_cursor, auto &indirect_cursor) {
    return seastar::futurize_invoke([&direct_cursor] {
      // 先刷新已有的直接项，尚未解析的间接映射跳过这一步。
      if (direct_cursor) {
	return direct_cursor->refresh();
      }
      return base_iertr::now();
    // 前一步成功后才刷新间接项，直接项的刷新失败会原样传出。
    }).si_then([&indirect_cursor] {
      if (indirect_cursor) {
	return indirect_cursor->refresh();
      }
      return base_iertr::now();
    }).si_then([&direct_cursor, &indirect_cursor] {
      // 仅在所有已有游标刷新成功后构造结果，缺失的直接项仍留空。
      return LBAMapping(direct_cursor, indirect_cursor);
    });
  });
}

// 在当前映射上逐个等待游标刷新，调用方须保持映射存活到协程结束。
base_iertr::future<> LBAMapping::co_refresh()
{
  // 可见性覆盖所有已持有的游标，未解析的间接项也可能直接返回。
  if (is_viewable()) {
    co_return;
  }
  // 直接项刷新失败会中止协程，间接项尚未开始刷新。
  if (direct_cursor) {
    co_await direct_cursor->refresh();
  }
  // 间接项刷新失败时，已完成的直接游标更新不会在此回滚。
  if (indirect_cursor) {
    co_await indirect_cursor->refresh();
  }
}

// 区分等待首次写入的区间与在已有数据上累积修改的区间。
bool LBAMapping::is_initial_pending() const {
  // 必须通过当前可见的直接叶槽判断，树尾没有可检查的子区间。
  assert(is_linked_direct());
  ceph_assert(direct_cursor->is_viewable());
  assert(!direct_cursor->is_end());
  auto leaf = direct_cursor->parent->cast<LBALeafNode>();
  // 仅查到 INITIAL_WRITE_PENDING 才返回真，未缓存时不能据此选择原地合并。
  return leaf->is_child_initial_pending(
    direct_cursor->ctx,
    direct_cursor->get_pos(),
    direct_cursor->get_laddr());
}

} // namespace crimson::os::seastore
