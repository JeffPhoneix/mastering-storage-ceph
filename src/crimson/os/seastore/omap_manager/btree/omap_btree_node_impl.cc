// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <string.h>
#include "include/buffer.h"
#include "include/byteorder.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "seastar/core/thread.hh"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"

SET_SUBSYS(seastore_omap);

namespace crimson::os::seastore::omap_manager {

std::ostream &operator<<(std::ostream &out, const omap_inner_key_t &rhs)
{
  return out << "omap_inner_key (" << rhs.key_off<< " - " << rhs.key_len
             << " - " << rhs.block_offset << ")";
}

std::ostream &operator<<(std::ostream &out, const omap_leaf_key_t &rhs)
{
  return out << "omap_leaf_key_t (" << rhs.key_off<< " - " << rhs.key_len
             << " - " << rhs.val_len << ")";
}

std::ostream &OMapInnerNode::print_detail_l(std::ostream &out) const
{
  out << ", size=" << get_size()
      << ", depth=" << get_meta().depth
      << ", is_root=" << is_btree_root();
  if (get_size() > 0) {
    out << ", begin=" << get_begin()
	<< ", end=" << get_end();
  }
  return out;
}

// 解除引用只向树层报告是否完成，剩余引用数由事务管理器处理。
using dec_ref_iertr = base_iertr;
using dec_ref_ret = dec_ref_iertr::future<>;
// 同一入口接受单个逻辑地址或一组待替换的旧地址。
template <typename T>
dec_ref_ret dec_ref(omap_context_t oc, T&& addr) {
  // 在当前事务中减少映射引用，不能把返回成功当成物理空间已释放。
  return oc.tm.remove(oc.t, std::forward<T>(addr)).handle_error_interruptible(
    // 透传声明的事务错误，其他错误按违反内部约定处理。
    dec_ref_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in OMapInnerNode helper dec_ref"
    )
  // 丢弃剩余引用计数，保留异步完成和错误信号。
  ).discard_result();
}

/**
 * make_split_insert
 *
 * insert an  entry at iter, with the address of key.
 * will result in a split outcome encoded in the returned mutation_result_t
 */
// 当前内部块已容不下新路由，先分裂原表再补入待接的孩子。
OMapInnerNode::make_split_insert_ret
OMapInnerNode::make_split_insert(
  omap_context_t oc,
  internal_const_iterator_t iter,
  std::string key,
  OMapNodeRef &node)
{
  LOG_PREFIX(OMapInnerNode::make_split_insert);
  DEBUGT("this: {}, key: {}", oc.t, *this, key);
  // 分配和拆分完成前，回调保留插入位置、分隔键和孩子引用。
  return make_split_children(oc).si_then(
    [FNAME, oc, iter=std::move(iter),
    key=std::move(key), node, this] (auto tuple) {
    // 分裂结果的分隔键界定右半块的起点。
    auto [left, right, pivot] = tuple;
    DEBUGT("this: {}, key: {}, pivot {}", oc.t, *this, key, pivot);
    // 两个半开范围首尾相接，合起来仍覆盖原键域。
    left->init_range(get_begin(), pivot);
    right->init_range(pivot, get_end());
    // 新路由键严格小于分界才落在左块。
    if (pivot > key) {
      // 左块保留原表起点，可直接沿用原槽下标。
      auto liter = left->iter_idx(iter.get_offset());
      // 先在内存子数组中腾出新槽并挂入孩子。
      left->insert_child_ptr(
	liter.get_offset(),
	dynamic_cast<base_child_t*>(node.get()));
      // 将相同位置的键和逻辑块偏移写进路由布局。
      left->journal_inner_insert(liter, node->get_laddr().get_offset_blocks(), key,
                                 left->maybe_get_delta_buffer());
    } else {  //right
      // 右块下标要扣掉分给左块的路由数。
      auto riter = right->iter_idx(iter.get_offset() - left->get_node_size());
      // 右侧同样按换算后的槽位置插入内存指针。
      right->insert_child_ptr(
	riter.get_offset(),
	dynamic_cast<base_child_t*>(node.get()));
      // 记录右块中的路由，使重读时可按偏移找到孩子。
      right->journal_inner_insert(riter, node->get_laddr().get_offset_blocks(), key,
                                  right->maybe_get_delta_buffer());
    }
    // 重新登记稳定来源与两块新副本的对应关系，供提交时接管孩子。
    this->adjust_copy_src_dest_on_split(oc.t, *left, *right);
    // 一块换两块，本事务区间数净增一。
    ++(oc.t.get_omap_tree_stats().extents_num_delta);
    // 把两块和分界交给上一层，旧块减引用由本函数的调用者安排。
    return make_split_insert_ret(
           interruptible::ready_future_marker{},
           mutation_result_t(mutation_status_t::WAS_SPLIT, tuple, std::nullopt));
  });

}


// 接收子树分裂结果，在父节点改接左右两个孩子。
OMapInnerNode::handle_split_ret
OMapInnerNode::handle_split(
  omap_context_t oc,
  internal_const_iterator_t iter,
  mutation_result_t mresult)
{
  LOG_PREFIX(OMapInnerNode::handle_split);
  DEBUGT("this: {}",  oc.t, *this);
  // 共享版本不能直接改路由，先取得事务可写副本。
  if (!is_mutable()) {
    auto mut = oc.tm.get_mutable_extent(oc.t, this)->cast<OMapInnerNode>();
    // 迭代器绑定原布局，只把槽下标带到副本中。
    auto mut_iter = mut->iter_idx(iter.get_offset());
    // 在可写版本上继续，避免两次接入同一分裂结果。
    return mut->handle_split(oc, mut_iter, mresult);
  }
  // 只有子层报告分裂时才有这组三元数据。
  auto [left, right, pivot] = *(mresult.split_tuple);
  DEBUGT("this: {} {} {}",  oc.t, *left, *right, pivot);
  //update operation will not cause node overflow, so we can do it first.
  // 左侧继承旧下界，原槽只需替换内存指针和固定宽度地址。
  this->update_child_ptr(
    iter.get_offset(),
    dynamic_cast<base_child_t*>(left.get()));
  // 布局使用子地址的块偏移，存在增量缓冲时同步记录更新。
  journal_inner_update(iter, left->get_laddr().get_offset_blocks(), maybe_get_delta_buffer());
  // 额外空间来自右侧的新分隔键及其路由槽。
  bool overflow = extent_will_overflow(pivot.size(), std::nullopt);
  // 新右孩子排在被替换的旧槽之后。
  auto right_iter = iter + 1;
  // 父块放得下时在本层吸收分裂。
  if (!overflow) {
    // 内存子数组先按新顺序插入右孩子。
    this->insert_child_ptr(
      right_iter.get_offset(),
      dynamic_cast<base_child_t*>(right.get()));
    // 在同一槽写入分隔键与偏移，完成后无需上层调整。
    journal_inner_insert(right_iter, right->get_laddr().get_offset_blocks(), pivot,
                         maybe_get_delta_buffer());
    return insert_ret(
           interruptible::ready_future_marker{},
           mutation_result_t(mutation_status_t::SUCCESS, std::nullopt, std::nullopt));
  } else {
    // 父块也满了，先拆开已更新左指针的路由表再插入右项。
    return make_split_insert(
      oc, right_iter, pivot, right
    ).si_then([this, oc] (auto m_result) {
      // 两个替代块就绪后解除旧父块的映射引用。
      return dec_ref(oc, get_laddr()
      ).si_then([m_result = std::move(m_result)] {
	// 等减引用成功再把本层分裂结果交给祖先。
	return insert_ret(
	       interruptible::ready_future_marker{},
	       m_result);
      });
    });
  }
}

// 点查只进入覆盖目标键的一个孩子。
OMapInnerNode::get_value_ret
OMapInnerNode::get_value(
  omap_context_t oc,
  std::string key)
{
  LOG_PREFIX(OMapInnerNode::get_value);
  DEBUGT("key = {}, this: {}", oc.t, key, *this);
  // 先取得事务可见的孩子，根不应再次出现在下行路径中。
  auto extent = co_await get_child_node(oc, key);
  ceph_assert(!extent->is_btree_root());
  // 将叶层返回的可选值原样送回上层。
  co_return co_await extent->get_value(oc, key);
}

// 内部层保留路由槽，以便子树分裂后就地修复。
OMapInnerNode::insert_ret
OMapInnerNode::insert(
  omap_context_t oc,
  std::string key,
  ceph::bufferlist value)
{
  LOG_PREFIX(OMapInnerNode::insert);
  DEBUGT("{} -> 0x{:x} value, this: {}", oc.t, key, value.length(), *this);
  // 先确定目标键所属的子范围。
  auto child_pt = get_containing_child(key);
  // 下探前检查键能否作为内部路由，超限则返回尺寸错误。
  if (exceeds_max_kv_limit(key, value)) {
    co_await insert_iertr::future<>(crimson::ct_error::value_too_large::make());
  }
  // 只有尺寸检查通过才需要等待孩子的事务视图。
  auto extent = co_await get_child_node(oc, child_pt);
  ceph_assert(!extent->is_btree_root());
  // 等待更低层完成键值写入并给出结构状态。
  auto mresult = co_await extent->insert(oc, key, value);
  // 子树已自行吸收改动时不必复制当前节点。
  if (mresult.status == mutation_status_t::SUCCESS) {
    co_return mresult;
  // 只有分裂需要增加路由，并可能继续向上传播。
  } else if (mresult.status == mutation_status_t::WAS_SPLIT) {
    co_return co_await handle_split(oc, child_pt, mresult);
  } else {
    // 其余返回状态在插入路径归为成功，异步错误不会进入这里。
    co_return mutation_result_t(mutation_status_t::SUCCESS, std::nullopt, std::nullopt);
  }
}

// 单键删除根据子层结果决定是否需要修改当前路由。
OMapInnerNode::rm_key_ret
OMapInnerNode::rm_key(omap_context_t oc, std::string key)
{
  LOG_PREFIX(OMapInnerNode::rm_key);
  DEBUGT("key={}, this: {}", oc.t, key, *this);
  // 保留原槽，随后可据此寻找兄弟或替换分裂后的孩子。
  auto child_pt = get_containing_child(key);
  // 取孩子时使用同一事务，不能在子树内重新读根。
  auto extent = co_await get_child_node(oc, child_pt);
  ceph_assert(!extent->is_btree_root());
  // 等待删除结果再选修复方式。
  auto mresult = co_await extent->rm_key(oc, key);
  switch (mresult.status) {
    // 删除成功且结构不变或未找到键，都原样传回。
    case mutation_status_t::SUCCESS:
    case mutation_status_t::FAIL: {
      co_return mresult;
    }
    case mutation_status_t::NEED_MERGE: {
      // 当前父节点至少有两个槽时才有兄弟可供调整。
      if (get_node_size() >1)
        co_return co_await merge_entry(oc, child_pt, *(mresult.need_merge));
      else
        // 唯一孩子即使欠满也留在原处，本层返回成功。
        co_return mutation_result_t(mutation_status_t::SUCCESS,
                                    std::nullopt, std::nullopt);
    }
    // 下层重平衡可能使分隔键变长，引发向上的分裂。
    case mutation_status_t::WAS_SPLIT:
      co_return co_await handle_split(oc, child_pt, mresult
          ).handle_error_interruptible(
	          // 删除接口只透传基础错误，其他分裂错误触发断言。
	          rm_key_iertr::pass_further{},
	          crimson::ct_error::assert_all("unexpected error")
	  );
    default:
      co_return mresult;
  }
}

// 每轮删除一个叶范围，回溯时先找后继再改路由。
OMapInnerNode::rm_key_range_ret
OMapInnerNode::rm_key_range(omap_context_t oc, key_range_t &key_range)
{
  LOG_PREFIX(OMapInnerNode::rm_key_range);
  DEBUGT("key range={}-{}, this: {}", oc.t, key_range.first, key_range.last, *this);
  // 共享起点可能已被上一轮推进，要按当前树重新定位。
  auto child_pt = get_containing_child(key_range.first);
  // 固定本轮孩子，等待其更新游标和结构状态。
  auto extent = co_await get_child_node(oc, child_pt);
  ceph_assert(!extent->is_btree_root());
  // 逐层传递同一份范围，叶层可请求祖先寻找后继。
  auto mresult = co_await extent->rm_key_range(oc, key_range);
  // 只有尚未结束且下层找不到后继时才检查右邻槽。
  if (!key_range.total_complete && key_range.get_next) {
    auto next_iter = child_pt + 1;
    // 同层还有下一槽时，用其包含性下界作为下一轮起点。
    if (next_iter != iter_cend()) {
      key_range.first = (next_iter).get_key();
      // 新起点达到排除性上界后不必再下树。
      if (!key_range.last.empty() && key_range.first >= key_range.last) {
        key_range.total_complete = true;
      }
      // 已处理后继请求，避免更高祖先再次跳过一个范围。
      key_range.get_next = false;
    } else {
      // 最右路径回溯到根仍无后继，说明全树已到末尾。
      if (get_meta().depth == key_range.root_depth) {
        key_range.total_complete = true;
      } else {
        // 此层没有右邻，保留请求交给更高一层。
        key_range.get_next = true;
      }
    }
  }
  DEBUGT("key range after rm_key_range: {}-{}, get_next: {}, total_complete: {}",
         oc.t, key_range.first, key_range.last,
         key_range.get_next, key_range.total_complete);
  // 后继位置已保存，接下来才允许合并或拆分原路由。
  switch (mresult.status) {
    // 成功与空范围都无需改动父节点。
    case mutation_status_t::SUCCESS:
    case mutation_status_t::FAIL:
      co_return mresult;
    case mutation_status_t::NEED_MERGE: {
      // 至少另有一个孩子时才能为欠满节点选择兄弟。
      if (get_node_size() >1) {
        co_return co_await merge_entry(oc, child_pt, *(mresult.need_merge));
      } else {
        // 缺少同父兄弟就保留唯一孩子，游标仍按前面的判断推进。
        co_return mutation_result_t(mutation_status_t::SUCCESS,
                                    std::nullopt, std::nullopt);
      }
    }
    // 子层若已分裂，须在返回前接上新的左右范围。
    case mutation_status_t::WAS_SPLIT:
      co_return co_await handle_split(oc, child_pt, mresult
          ).handle_error_interruptible(
	          // 范围删除没有单键超限的正常错误分支。
	          rm_key_range_iertr::pass_further{},
	          crimson::ct_error::assert_all("unexpected error")
          );
    default:
      co_return mresult;
  }
}

// 按子树顺序迭代，共享定位对象承接前一叶的停止位置。
OMapInnerNode::iterate_ret
OMapInnerNode::iterate(
  omap_context_t oc,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(OMapInnerNode::iterate);
  DEBUGT("{}, this: {}", oc.t, start_from, *this);

  // 首次只访问包含定位键的子树，之后顺序向右。
  auto start_iter = get_containing_child(start_from.seek_position);
  // 由异步作用域持有迭代器和最近一次回调结果，初值允许继续。
  return seastar::do_with(
    iter_t(start_iter),
    ObjectStore::omap_iter_ret_t{ObjectStore::omap_iter_ret_t::NEXT},
    [this, &start_from, oc, callback]
    (auto &iter, auto &ret)
  {
    // 每轮等当前子树遍历结束才决定是否进入下一槽。
    return trans_intr::repeat(
      [&start_from, &iter, &ret, oc, callback, this]()
      -> iterate_iertr::future<seastar::stop_iteration>
    {
      // 到达本节点尾槽时返回最近的结果，无需继续读孩子。
      if (iter == iter_cend()) {
        return iterate_iertr::make_ready_future<seastar::stop_iteration>(
               seastar::stop_iteration::yes);
      }
      // 在事务上下文中取得当前槽的孩子。
      return get_child_node(oc, iter
      ).si_then([&start_from, &iter, &ret, callback, oc] (auto &&extent) {
        // 让下一层更新定位对象并返回回调的停止决定。
        return extent->iterate(oc, start_from, callback
        ).si_then([&ret, &iter](auto &&child_ret) mutable {
          // 保存子层返回值，停止信号必须传到最外层。
          ret = child_ret;
          // 收到停止即结束循环，不再推进到右邻槽。
          if (child_ret == ObjectStore::omap_iter_ret_t::STOP) {
            return iterate_iertr::make_ready_future<seastar::stop_iteration>(
                   seastar::stop_iteration::yes);
          }
          // 当前子树完整扫完才移动到下一棵。
          ++iter;
          return iterate_iertr::make_ready_future<seastar::stop_iteration>(
                 seastar::stop_iteration::no);
        });
      });
    // 末尾回调持有当前节点引用，使循环里的槽迭代器保持有效。
    }).si_then([&ret, ref = OMapNodeRef(this)] {
      return iterate_iertr::make_ready_future<ObjectStore::omap_iter_ret_t>(std::move(ret));
    });
  });
}

// 列举连续子范围，把各子树返回的有序映射汇成一页。
OMapInnerNode::list_ret
OMapInnerNode::list(
  omap_context_t oc,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  omap_list_config_t config)
{
  LOG_PREFIX(OMapInnerNode::list);
  // 两端同时给出时起点不能晚于终点。
  if (first && last) {
    DEBUGT("first: {}, last: {}, this: {}", oc.t, *first, *last, *this);
    assert(*first <= *last);
  } else if (first) {
    DEBUGT("first: {}, this: {}", oc.t, *first, *this);
  } else if (last) {
    DEBUGT("last: {}, this: {}", oc.t, *last, *this);
  } else {
    DEBUGT("this: {}", oc.t, *this);
  }

  // 起点缺省就从首槽开始，否则先找包含起点的子树。
  auto first_iter = first ?
    get_containing_child(*first) :
    iter_cbegin();
  // 候选范围包含终点所在的子树，具体是否取等由叶层判断。
  auto last_iter = last ?
    get_containing_child(*last) + 1:
    iter_cend();
  // 有效起点必须能路由到一个实际孩子。
  assert(first_iter != iter_cend());

  // 异步作用域同时保存固定首尾、移动游标与累计结果。
  return seastar::do_with(
    first_iter,
    last_iter,
    iter_t(first_iter),
    list_bare_ret(false, {}),
    [this, &first, &last, oc, config](
      auto &fiter,
      auto &liter,
      auto &iter,
      auto &ret)
    {
      // 单独引用完成标志和结果集合，让各轮共享同一页。
      auto &complete = std::get<0>(ret);
      auto &result = std::get<1>(ret);
      // 每轮至多读取一棵子树，并从总限额中扣除已收集条数。
      return trans_intr::repeat(
        [&, config, oc, this]() -> list_iertr::future<seastar::stop_iteration>
      {
        // 扫完候选子树范围后，整段列举标记为完成。
        if (iter == liter) {
          complete = true;
          return list_iertr::make_ready_future<seastar::stop_iteration>(
            seastar::stop_iteration::yes);
        }
	// 未到末尾就进入下一轮时，页内必须还有空位。
	assert(result.size() < config.max_result_size);
        // 取得本轮子节点后再构造它负责的局部范围。
        return get_child_node(oc, iter
        ).si_then([&, config, oc](auto &&extent) {
	  ceph_assert(!extent->is_btree_root());
	  // 仅首棵保留下界，仅末棵保留上界，中间子树不设端点。
	  return seastar::do_with(
	    iter == fiter ? first : std::optional<std::string>(std::nullopt),
	    iter == liter - 1 ? last : std::optional<std::string>(std::nullopt),
	    [&result, extent = std::move(extent), config, oc](
	      auto &nfirst,
	      auto &nlast) {
	    // 局部端点由异步作用域保留到孩子返回。
	    return extent->list(
	      oc,
	      nfirst,
	      nlast,
	      // 下传剩余条数，避免各子树分别用完整页大小取值。
	      config.with_reduced_max(result.size()));
	  }).si_then([&, config](auto &&child_ret) mutable {
	    boost::ignore_unused(config);   // avoid clang warning;
            // 同时取出孩子是否扫完和本次实际返回的条目。
            auto &[child_complete, child_result] = child_ret;
            // 相邻非空结果必须严格递增，防止路由重叠造成重复键。
            if (result.size() && child_result.size()) {
              assert(child_result.begin()->first > result.rbegin()->first);
            }
            // 首棵有结果时检查首键与下界的包含规则。
            if (child_result.size() && first && iter == fiter) {
	      if (config.first_inclusive) {
		assert(child_result.begin()->first >= *first);
	      } else {
		assert(child_result.begin()->first > *first);
	      }
            }
            // 末棵有结果时取最后一键核对上界。
            if (child_result.size() && last && iter == liter - 1) {
	      [[maybe_unused]] auto biter = --(child_result.end());
	      // 包含终点才允许最后一键等于它。
	      if (config.last_inclusive) {
		assert(biter->first <= *last);
	      } else {
		assert(biter->first < *last);
	      }
            }
            // 按有序映射合入子结果，不再逐个复制键值。
            result.merge(std::move(child_result));
	    // 恰好满页便停止，这里直接沿用当前孩子的完成标记。
	    if (result.size() == config.max_result_size) {
	      complete = child_complete;
	      return list_iertr::make_ready_future<seastar::stop_iteration>(
		seastar::stop_iteration::yes);
	    }
            // 未满页才继续，要求前一孩子已扫完其局部范围。
            ++iter;
            assert(child_complete);
            return list_iertr::make_ready_future<seastar::stop_iteration>(
              seastar::stop_iteration::no);
          });
        });
      // 保留本节点至循环收尾，再移交累计结果和完成标记。
      }).si_then([&ret, ref = OMapNodeRef(this)] {
        return list_iertr::make_ready_future<list_bare_ret>(std::move(ret));
      });
    });
}

// 清空内部节点时从下往上减引用，当前节点本身由调用方移除。
OMapInnerNode::clear_ret
OMapInnerNode::clear(omap_context_t oc)
{
  LOG_PREFIX(OMapInnerNode::clear);
  DEBUGT("this: {}", oc.t, *this);
  // 逐槽等待清理完成，出错时不再继续处理后续孩子。
  return trans_intr::do_for_each(iter_begin(), iter_end(),
    [oc, this](auto iter) {
    // 取根地址前缀并替换块偏移，得到待移除的子地址。
    auto laddr = oc.root.with_offset_by_blocks(iter->get_val());
    // 深度减一后即可判断孩子是否还有自己的后代。
    auto ndepth = get_meta().depth - 1;
    // 内部孩子须先读出路由，才能找到所有下级映射。
    if (ndepth > 1) {
      return get_child_node(oc, iter
      ).si_then([oc](auto &&extent) {
	ceph_assert(!extent->is_btree_root());
	// 等待后代全部清空后才可撤去通向它们的内部节点。
	return extent->clear(oc);
      }).si_then([oc, laddr] {
	// 本轮负责解除当前孩子自身的逻辑映射引用。
	return dec_ref(oc, laddr);
      // 捕获父引用，确保异步操作结束前遍历所用的布局仍在。
      }).si_then([ref = OMapNodeRef(this)] {
	return clear_iertr::now();
      });
    } else {
      // 叶没有后代，直接按地址减引用，省去读取键值块。
      assert(ndepth == 1);
      return dec_ref(oc, laddr
      ).si_then([ref = OMapNodeRef(this)] {
	return clear_iertr::now();
      });
    }
  });
}

// 把内部节点拆成同层的两块，返回新路由所需的分隔键。
OMapInnerNode::split_children_ret
OMapInnerNode::make_split_children(omap_context_t oc)
{
  LOG_PREFIX(OMapInnerNode::make_split_children);
  DEBUGT("this: {}", oc.t, *this);
  // 按当前对象的分配提示一次申请两个固定长度的内部区间。
  return oc.tm.alloc_extents<OMapInnerNode>(oc.t, oc.hint,
    OMAP_INNER_BLOCK_SIZE, 2)
    .si_then([this, oc] (auto &&ext_pair) {
      LOG_PREFIX(OMapInnerNode::make_split_children);
      // 将分配结果首尾分别作为左块和右块。
      auto left = ext_pair.front();
      auto right = ext_pair.back();
      DEBUGT("this: {}, split into: l {} r {}", oc.t, *this, *left, *right);
      // 先按布局分界分配子指针，再拆分路由字节。
      this->split_child_ptrs(oc.t, *left, *right);
      return split_children_ret(
             interruptible::ready_future_marker{},
             // 分裂布局返回右块首键，随两个新引用一并交出。
             std::make_tuple(left, right, split_into(*left, *right)));
  }).handle_error_interruptible(
    // 空间不足按意外错误断言，允许的其余错误交给上层。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    split_children_iertr::pass_further{}
  );
}

// 两个内部兄弟可容入一块时，构造替代节点。
OMapInnerNode::full_merge_ret
OMapInnerNode::make_full_merge(omap_context_t oc, OMapNodeRef right)
{
  LOG_PREFIX(OMapInnerNode::make_full_merge);
  DEBUGT("", oc.t);
  // 分配独立的新块，两个源节点仍供后续复制使用。
  return oc.tm.alloc_non_data_extent<OMapInnerNode>(oc.t, oc.hint,
    OMAP_INNER_BLOCK_SIZE)
    .si_then([this, right, oc] (auto &&replacement) {
      // 把左右子指针按路由顺序并到替代节点。
      replacement->merge_child_ptrs(
	oc.t, *this, *right->cast<OMapInnerNode>());
      // 按同一顺序拼接两个内部布局，保持子槽一一对应。
      replacement->merge_from(*this, *right->cast<OMapInnerNode>());
      return full_merge_ret(
        interruptible::ready_future_marker{},
        // 转移新块引用，父层负责设置范围并撤下旧节点。
        std::move(replacement));
  }).handle_error_interruptible(
    // 空间不足触发断言，其他约定错误终止本次合并。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    full_merge_iertr::pass_further{}
  );
}

// 在两个新内部块上按指定槽下标重新分配路由。
OMapInnerNode::make_balanced_ret
OMapInnerNode::make_balanced(
  omap_context_t oc, OMapNodeRef _right, uint32_t pivot_idx)
{
  LOG_PREFIX(OMapInnerNode::make_balanced);
  DEBUGT("l: {}, r: {}", oc.t, *this, *_right);
  // 右邻也必须使用内部布局，才能共同换算槽位。
  ceph_assert(_right->get_type() == TYPE);
  auto &right = *_right->cast<OMapInnerNode>();
  // 成对分配替代区间，分配期间调用链需保留右邻引用。
  return oc.tm.alloc_extents<OMapInnerNode>(oc.t, oc.hint,
    OMAP_INNER_BLOCK_SIZE, 2)
    .si_then([this, &right, pivot_idx, oc] (auto &&replacement_pair){
      // 新左右块沿用原来的键序。
      auto replacement_left = replacement_pair.front();
      auto replacement_right = replacement_pair.back();
      // 指针数组与路由布局必须使用同一个分界下标。
      this->balance_child_ptrs(oc.t, *this, right, pivot_idx,
			       *replacement_left, *replacement_right);
      return make_balanced_ret(
             interruptible::ready_future_marker{},
             std::make_tuple(replacement_left, replacement_right,
                             // 重排布局并把新右块首键一起返回给父层。
                             balance_into_new_nodes(*this, right, pivot_idx,
                               *replacement_left, *replacement_right)));
  }).handle_error_interruptible(
    // 此处不自行重试分配，空间不足被视为意外错误。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    make_balanced_iertr::pass_further{}
  );
}

// 把相邻两个子槽缩成一个，随后复查当前层是否也欠满。
OMapInnerNode::merge_entry_ret
OMapInnerNode::do_merge(
  omap_context_t oc,
  internal_const_iterator_t liter,
  internal_const_iterator_t riter,
  OMapNodeRef l,
  OMapNodeRef r)
{
  LOG_PREFIX(OMapInnerNode::do_merge);
  // 只有事务可写版本可以改变父节点的槽数。
  if (!is_mutable()) {
    // 取得可写副本并按原下标重建两个迭代器。
    auto mut = oc.tm.get_mutable_extent(oc.t, this)->cast<OMapInnerNode>();
    auto mut_liter = mut->iter_idx(liter->get_offset());
    auto mut_riter = mut->iter_idx(riter->get_offset());
    // 后续路由删除和更新都在副本上进行。
    return mut->do_merge(oc, mut_liter, mut_riter, l, r);
  }
  DEBUGT("make_full_merge l {} r {} liter {} riter {}",
    oc.t, *l, *r, liter->get_key(), riter->get_key());
  // 先构造合并块，回调持有两个源节点直至取完旧地址。
  return l->make_full_merge(oc, r
  ).si_then([liter=liter, riter=riter, l=l, r=r, oc, this, FNAME]
	    (auto &&replacement) {
    DEBUGT("to update parent: {}", oc.t, *this);
    // 复用左槽和它的下界，将内存指针改到合并块。
    this->update_child_ptr(
      liter.get_offset(),
      dynamic_cast<base_child_t*>(replacement.get()));
    // 在左槽记录替代块的偏移，保留原路由键。
    journal_inner_update(
      liter,
      replacement->get_laddr().get_offset_blocks(),
      maybe_get_delta_buffer());
    // 右侧原范围已并入左侧，同时撤销子指针和布局项。
    this->remove_child_ptr(riter.get_offset());
    journal_inner_remove(riter, maybe_get_delta_buffer());
    //retire extent
    // 两个旧地址都要减引用，不能只撤下被删槽的右块。
    std::vector<laddr_t> dec_laddrs {l->get_laddr(), r->get_laddr()};
    // 删除右项后重新取后继，原右槽位置的内容已改变。
    auto next = liter + 1;
    // 没有后继时合并范围一直延伸到父节点上界。
    auto end = next == iter_cend() ? get_end() : next.get_key();
    // 新范围应恰好止于原右孩子的末端。
    assert(end == r->get_end());
    // 设置合并块键域，覆盖全树的替代块由此取得根身份。
    replacement->init_range(liter.get_key(), std::move(end));
    // 父深度超过二时替代块还管理孙节点。
    if (get_meta().depth > 2) { // replacement is an inner node
      auto &rep = *replacement->template cast<OMapInnerNode>();
      // 合并两侧复制来源，供提交时正确接管稳定子指针。
      rep.adjust_copy_src_dest_on_merge(
	oc.t,
	*l->template cast<OMapInnerNode>(),
	*r->template cast<OMapInnerNode>());
    }
    // 两条旧映射减引用成功后才汇报本层的结构状态。
    return dec_ref(oc, dec_laddrs
    ).si_then([this, oc, r=std::move(replacement)] {
      // 两块换一块，区间数量净减一。
      --(oc.t.get_omap_tree_stats().extents_num_delta);
      // 父层少了一条路由，若自身也欠满则将当前可写版本传上去。
      if (extent_is_below_min()) {
	return merge_entry_ret(
	       interruptible::ready_future_marker{},
	       mutation_result_t(mutation_status_t::NEED_MERGE,
				 std::nullopt, this));
      } else {
	// 当前层仍足够满，合并到此结束。
	return merge_entry_ret(
	       interruptible::ready_future_marker{},
	       mutation_result_t(mutation_status_t::SUCCESS,
		 std::nullopt, std::nullopt));
      }
    });
  });
}

// 两个孩子不能合成一块时，尝试移动边界来均衡占用。
OMapInnerNode::merge_entry_ret
OMapInnerNode::do_balance(
  omap_context_t oc,
  internal_const_iterator_t liter,
  internal_const_iterator_t riter,
  OMapNodeRef l,
  OMapNodeRef r)
{
  LOG_PREFIX(OMapInnerNode::do_balance);
  // 可选下标区分实际移动边界与沿用原分界。
  std::optional<uint32_t> pivot_idx = 0;
  // 依据父层深度选择计算孩子字节占用的布局。
  if (get_meta().depth > 2) {
    // 内部孩子按路由键和槽的布局计算候选位置。
    pivot_idx = OMapInnerNode::get_balance_pivot_idx(
      static_cast<OMapInnerNode&>(*l), static_cast<OMapInnerNode&>(*r));
  } else {
    // 叶孩子的变长区还包含值，使用叶布局计算。
    pivot_idx = OMapLeafNode::get_balance_pivot_idx(
      static_cast<OMapLeafNode&>(*l), static_cast<OMapLeafNode&>(*r));
  }
  // 候选与原分界重合时无需复制父块或替换孩子。
  if (!pivot_idx) {
    return merge_entry_ret(
	   interruptible::ready_future_marker{},
	   mutation_result_t(mutation_status_t::SUCCESS,
	     std::nullopt, std::nullopt));
  }
  // 确实需要移动分界才取得父节点的可写版本。
  if (!is_mutable()) {
    auto mut = oc.tm.get_mutable_extent(oc.t, this)->cast<OMapInnerNode>();
    // 以原来的两个槽下标在新布局上重定位。
    auto mut_liter = mut->iter_idx(liter->get_offset());
    auto mut_riter = mut->iter_idx(riter->get_offset());
    // 在可写副本上完成重平衡和后续路由替换。
    return mut->do_balance(oc, mut_liter, mut_riter, l, r);
  }
  DEBUGT("balanced l {} r {} liter {} riter {}",
    oc.t, *l, *r, liter->get_key(), riter->get_key());
  // 按选定分界构造两个替代节点，等待布局和分隔键就绪。
  return l->make_balanced(oc, r, *pivot_idx
  ).si_then([FNAME, pivot_idx=*pivot_idx, liter=liter, riter=riter, l=l, r=r, oc, this](auto tuple) {
    // 保留原来的两个外边界，只移动共同的内部边界。
    auto [replacement_l, replacement_r, replacement_pivot] = tuple;
    replacement_l->init_range(l->get_begin(), replacement_pivot);
    replacement_r->init_range(replacement_pivot, r->get_end());
    DEBUGT("to update parent: {} {} {}",
      oc.t, *this, *replacement_l, *replacement_r);
    // 若孩子也是内部节点，还要转移其下级节点的复制关系。
    if (get_meta().depth > 2) { // l and r are inner nodes
      auto &left = *l->template cast<OMapInnerNode>();
      auto &right = *r->template cast<OMapInnerNode>();
      auto &rep_left = *replacement_l->template cast<OMapInnerNode>();
      auto &rep_right = *replacement_r->template cast<OMapInnerNode>();
      // 依据同一分界匹配旧来源和新目标，避免提交时接错孩子。
      this->adjust_copy_src_dest_on_balance(
	oc.t, left, right, pivot_idx, rep_left, rep_right);
    }

    //update operation will not cuase node overflow, so we can do it first
    // 左路由下界不变，先替换内存指针。
    this->update_child_ptr(
      liter.get_offset(),
      dynamic_cast<base_child_t*>(replacement_l.get()));
    // 更新固定宽度的左块偏移，不会增加父块占用。
    journal_inner_update(
      liter,
      replacement_l->get_laddr().get_offset_blocks(),
      maybe_get_delta_buffer());
    // 在移除旧右项前按新键的完整插入开销判断空间。
    bool overflow = extent_will_overflow(replacement_pivot.size(),
      std::nullopt);
    // 当前空闲足够时直接在原父块内重建右项。
    if (!overflow) {
      // 右槽序号不变，替换指针后再改变长分隔键。
      this->update_child_ptr(
	riter.get_offset(),
	dynamic_cast<base_child_t*>(replacement_r.get()));
      // 先删旧布局项，再在同一位置写入新的下界和偏移。
      journal_inner_remove(riter, maybe_get_delta_buffer());
      journal_inner_insert(
	riter,
	replacement_r->get_laddr().get_offset_blocks(),
	replacement_pivot,
	maybe_get_delta_buffer());
      // 两个新孩子已接好，只需解除两个旧孩子的引用。
      std::vector<laddr_t> dec_laddrs{l->get_laddr(), r->get_laddr()};
      return dec_ref(oc, dec_laddrs
      ).si_then([] {
	// 两块换两块且父层未分裂，不再向上请求调整。
	return merge_entry_ret(
	       interruptible::ready_future_marker{},
	       mutation_result_t(mutation_status_t::SUCCESS,
		 std::nullopt, std::nullopt));
      });
    } else {
      DEBUGT("balanced and split {} r {} riter {}",
	oc.t, *l, *r, riter.get_key());
      //use remove and insert to instead of replace,
      //remove operation will not cause node split, so we can do it first
      // 预判空间不足时先移除右侧旧指针和路由，保留插入位置。
      this->remove_child_ptr(riter.get_offset());
      journal_inner_remove(riter, maybe_get_delta_buffer());
      // 拆分父层后插入新分隔键，删除路径也会由此返回分裂。
      return make_split_insert(
	oc, riter, replacement_pivot, replacement_r
      ).si_then([this, oc, l = l, r = r](auto mresult) {
	// 除两个旧孩子外，被拆开的旧父节点也要减引用。
	std::vector<laddr_t> dec_laddrs{
	  l->get_laddr(),
	  r->get_laddr(),
	  get_laddr()};
	// 等三个旧映射处理完，再把父层分裂结果继续上交。
	return dec_ref(oc, dec_laddrs
	).si_then([mresult = std::move(mresult)] {
	  return merge_entry_ret(
		 interruptible::ready_future_marker{}, mresult);
	});
      });
    }
  });
}

// 为欠满孩子选同父兄弟，优先组合成一个块。
OMapInnerNode::merge_entry_ret
OMapInnerNode::merge_entry(
  omap_context_t oc,
  internal_const_iterator_t iter,
  OMapNodeRef entry)
{
  LOG_PREFIX(OMapInnerNode::merge_entry);
  DEBUGT("{}, parent: {}", oc.t, *entry, *this);
  // 当前孩子已在最右端时才向左借邻居，否则取右邻。
  auto is_left = (iter + 1) == iter_cend();
  // 调用方已检查至少有两个槽，因此所选相邻位置有效。
  auto donor_iter = is_left ? iter - 1 : iter + 1;
  // 先取得兄弟的事务视图，再比较实际空间占用。
  return get_child_node(oc, donor_iter
  ).si_then([=, this](auto &&donor) mutable {
    ceph_assert(!donor->is_btree_root());
    // 无论欠满的是哪侧，后续都按键从小到大排列两节点。
    auto [l, r] = is_left ?
      std::make_pair(donor, entry) : std::make_pair(entry, donor);
    // 路由迭代器也须与排好序的左右节点配对。
    auto [liter, riter] = is_left ?
      std::make_pair(donor_iter, iter) : std::make_pair(iter, donor_iter);
    // 只有合计占用不超过单块容量才走完全合并。
    if (l->can_merge(r)) {
      assert(entry->extent_is_below_min());
      // 合并会减少父层槽数，可能继续触发上层修复。
      return do_merge(oc, liter, riter, l, r);
    } else { // !l->can_merge(r)
      // 两块内容放不进一块时尝试重新划分键域。
      return do_balance(oc, liter, riter, l, r);
    }
  });
}

// 找到包含目标键的路由项，要求本节点已有覆盖目标的下界。
OMapInnerNode::internal_const_iterator_t
OMapInnerNode::get_containing_child(const std::string &key)
{
  // 先找严格大于目标的首项，回退一格即可保留恰好相等的分隔键。
  auto iter = string_upper_bound(key);
  iter--;
  // 核查选出的半开区间确实覆盖该键。
  assert(iter.contains(key));
  return iter;
}

std::ostream &OMapLeafNode::print_detail_l(std::ostream &out) const
{
  if (is_fully_loaded()) {
    out << ", size=" << get_size()
	<< ", depth=" << get_meta().depth
	<< ", is_root=" << is_btree_root();
    if (get_size() > 0) {
      out << ", begin=" << get_begin()
	  << ", end=" << get_end();
    }
  }
  if (this->child_node_t::is_parent_valid())
    return out << ", parent=" << (void*)this->child_node_t::peek_parent_node().get();
  else
    return out;
}

// 在叶布局中做精确查找，区分缺键与空值。
OMapLeafNode::get_value_ret
OMapLeafNode::get_value(omap_context_t oc, std::string key)
{
  LOG_PREFIX(OMapLeafNode::get_value);
  DEBUGT("key = {}, this: {}", oc.t, *this, key);
  // 找不到完全相等的键时返回尾迭代器。
  auto ite = find_string_key(key);
  // 命中后按槽中记录的长度提取值。
  if (ite != iter_end()) {
    co_return ite->get_val();
  } else {
    // 空可选值表示缺键，不属于读取失败。
    co_return std::nullopt;
  }
}

// 叶写入先按单项上限和整项空间判断，再区分插入与覆盖。
OMapLeafNode::insert_ret
OMapLeafNode::insert(
  omap_context_t oc,
  std::string key,
  ceph::bufferlist value)
{
  LOG_PREFIX(OMapLeafNode::insert);
  DEBUGT("{} -> 0x{:x} value, this: {}", oc.t, key, value.length(), *this);
  // 键值总长超过可用容量四分之一时直接报错，分裂不能绕过限制。
  if (exceeds_max_kv_limit(key, value)) {
    co_await insert_iertr::future<>(crimson::ct_error::value_too_large::make());
  }
  // 按新增完整槽和键值的开销预判，此时还没有扣除同名旧值。
  bool overflow = extent_will_overflow(key.size(), value.length());
  // 空间足够时可在一个事务版本内完成写入。
  if (!overflow) {
    // 稳定叶不能直接修改，先取得本事务的可写版本。
    if (!is_mutable()) {
      auto mut = oc.tm.get_mutable_extent(oc.t, this)->cast<OMapLeafNode>();
      // 在副本上重新定位键，避免使用原布局的迭代器。
      co_return co_await mut->insert(oc, key, value);
    }
    // 精确查找决定是覆盖旧值还是增加条目。
    auto replace_pt = find_string_key(key);
    if (replace_pt != iter_end()) {
      // 同名写入只计一次更新，不增加键数。
      ++(oc.t.get_omap_tree_stats().num_updates);
      // 覆盖原值时，增量依次记录删除旧键和插入新键值。
      journal_leaf_update(replace_pt, key, value, maybe_get_delta_buffer());
    } else {
      // 缺键时计作插入，在第一个不小于目标键的位置腾出新槽。
      ++(oc.t.get_omap_tree_stats().num_inserts);
      auto insert_pt = string_lower_bound(key);
      // 按槽位插入键值，增量保存键和值供重放时重新定位。
      journal_leaf_insert(insert_pt, key, value, maybe_get_delta_buffer());

      DEBUGT("inserted {}, this: {}", oc.t, insert_pt.get_key(), *this);
    }
    // 叶地址和键域未变，父层无需修改。
    co_return mutation_result_t(mutation_status_t::SUCCESS, std::nullopt, std::nullopt);
  } else {
    // 当前叶预计放不下，先将已有条目拆到两个新叶。
    auto tuple = co_await make_split_children(oc);
    auto [left, right, pivot] = tuple;
    // 左侧不含分隔键，右侧从分隔键开始。
    left->init_range(get_begin(), pivot);
    right->init_range(pivot, get_end());
    // 在原叶查找旧槽，新叶的下标可由原位置换算。
    auto replace_pt = find_string_key(key);
    if (replace_pt != iter_end()) {
      // 即使换了叶块，覆盖已有键仍计为更新。
      ++(oc.t.get_omap_tree_stats().num_updates);
      // 分界左边保留原来的槽序号。
      if (key < pivot) {  //left
        auto mut_iter = left->iter_idx(replace_pt->get_offset());
        // 在新左叶覆盖旧值，不再改动即将撤下的原叶。
        left->journal_leaf_update(mut_iter, key, value, left->maybe_get_delta_buffer());
      // 等于分隔键的记录属于右叶。
      } else if (key >= pivot) { //right
        // 扣除左叶条数，得到旧键在右叶中的位置。
        auto mut_iter = right->iter_idx(replace_pt->get_offset() - left->get_node_size());
        // 在右侧替代块上执行同名更新。
        right->journal_leaf_update(mut_iter, key, value, right->maybe_get_delta_buffer());
      }
    } else {
      // 原叶缺键时按新增项记账。
      ++(oc.t.get_omap_tree_stats().num_inserts);
      // 原有键序决定插入点，分裂只改变位置所属的块。
      auto insert_pt = string_lower_bound(key);
      if (key < pivot) {  //left
        // 左叶插入点可以直接复用原下标。
        auto mut_iter = left->iter_idx(insert_pt->get_offset());
        left->journal_leaf_insert(mut_iter, key, value, left->maybe_get_delta_buffer());
      } else {
        // 右叶下标从零开始，须减去左侧保留的项数。
        auto mut_iter = right->iter_idx(insert_pt->get_offset() - left->get_node_size());
        right->journal_leaf_insert(mut_iter, key, value, right->maybe_get_delta_buffer());
      }
    }
    // 两个新叶替换一个旧叶，净增一个区间。
    ++(oc.t.get_omap_tree_stats().extents_num_delta);
    // 先等待旧叶映射减引用，再把新叶和分隔键交给父层。
    co_await dec_ref(oc, get_laddr());
    co_return mutation_result_t(mutation_status_t::WAS_SPLIT, tuple, std::nullopt);
  }
}

// 删除精确命中的单键，按删除后的占用决定是否请求合并。
OMapLeafNode::rm_key_ret
OMapLeafNode::rm_key(omap_context_t oc, std::string key)
{
  LOG_PREFIX(OMapLeafNode::rm_key);
  DEBUGT("{}, this: {}", oc.t, key, *this);
  // 先查键再申请可写版本，避免缺键也复制整叶。
  auto rm_pt = find_string_key(key);
  // 命中且当前叶不可写时才需要切到私有副本。
  if (!is_mutable() && rm_pt != iter_end()) {
    auto mut =  oc.tm.get_mutable_extent(oc.t, this)->cast<OMapLeafNode>();
    // 副本中重新查找该键并返回实际删除结果。
    co_return co_await mut->rm_key(oc, key);
  }

  // 只有找到目标时才更新统计和叶布局。
  if (rm_pt != iter_end()) {
    ++(oc.t.get_omap_tree_stats().num_erases);
    // 移除槽和键值之前，先按需将待删键写入增量。
    journal_leaf_remove(rm_pt, maybe_get_delta_buffer());
    // 空闲超过一半时传回当前叶，父层再决定如何修复。
    if (extent_is_below_min()) {
      co_return mutation_result_t(mutation_status_t::NEED_MERGE, std::nullopt,
                                  this->cast<OMapNode>());
    } else {
      // 占用仍足够，无需重建父层路由。
      co_return mutation_result_t(mutation_status_t::SUCCESS, std::nullopt,
                                  std::nullopt);
    }
  } else {
    // 缺键是普通结果状态，管理器不会将它转成事务错误。
    co_return mutation_result_t(mutation_status_t::FAIL, std::nullopt, std::nullopt);
  }
}

// 删除当前叶内的一段连续键，并更新跨叶遍历状态。
OMapLeafNode::rm_key_range_ret
OMapLeafNode::rm_key_range(omap_context_t oc,
                           key_range_t &key_range)
{
  LOG_PREFIX(OMapLeafNode::rm_key_range);
  DEBUGT("remove kyes: {}--{}, this: {}", oc.t, key_range.first, key_range.last, *this);

  // 起点取首个不小于下界的键，空起点从本叶首项开始。
  auto fiter = key_range.first.empty() ? iter_begin() : string_lower_bound(key_range.first);  //include the first key
  // 终点同样取下界位置，确保相等的终点键被排除。
  auto liter = key_range.last.empty() ? iter_end() : string_lower_bound(key_range.last);  //not include the last key

  DEBUGT("list from {} to {}, begin off {} to end off {}, this: {}", oc.t,
      fiter != iter_end() ? fiter->get_key() : "<end>",
      liter != iter_end() ? liter->get_key() : "<end>",
      fiter != iter_end() ? fiter->get_offset() : get_node_size(),
      liter != iter_end() ? liter->get_offset() : get_node_size(),
      *this);
  // 起点落到叶尾或两端重合时，当前实现直接结束整段删除。
  if (fiter == iter_end() || fiter == liter) {  //out of range or needn't remove anything
    key_range.total_complete = true;
    // 以未删除状态返回，此分支不会请求祖先寻找后继。
    return rm_key_range_ret(
           interruptible::ready_future_marker{},
           mutation_result_t(mutation_status_t::FAIL, std::nullopt, std::nullopt));
  }
  // 确有待删项时才复制不可写叶。
  if (!is_mutable() && fiter != iter_end()) {
    auto mut =  oc.tm.get_mutable_extent(oc.t, this)->cast<OMapLeafNode>();
    // 在新版本上重建两端位置，仍使用同一范围游标。
    return mut->rm_key_range(oc, key_range);
  }

  // 清除上一轮的完成和后继请求，按本次终点重新判断。
  key_range.total_complete = false;
  key_range.get_next = false;
  // 本轮删到叶尾时，可能还需访问下一棵子树。
  if (liter == iter_end()) {
    // 叶深等于根深说明全树只有这一叶。
    if (get_meta().depth == key_range.root_depth) {
        key_range.total_complete = true;
    } else {
        // 非根叶请求祖先寻找下个路由下界，暂时清空旧起点。
        key_range.get_next = true;
        key_range.first = "";
    }
  } else {
    // liter != iter_end()
    // 终点落在叶内，后面的叶已超出请求范围。
    key_range.total_complete = true;
  }

  // 在布局移动前计算实际删除条数，按键数累计统计。
  auto dist = liter - fiter;
  (oc.t.get_omap_tree_stats().num_erases) += dist;
  // 布局一次移除整段槽，启用增量时则逐键记录删除。
  journal_leaf_remove_range(fiter, liter, maybe_get_delta_buffer());

  // 游标完成与节点欠满相互独立，最后一轮也可能需要合并。
  if (extent_is_below_min()) {
    return rm_key_range_ret(
           interruptible::ready_future_marker{},
           mutation_result_t(mutation_status_t::NEED_MERGE, std::nullopt, this->cast<OMapNode>()));
  } else {
    // 占用未低于阈值时只依靠共享游标决定是否继续。
    return rm_key_range_ret(
           interruptible::ready_future_marker{},
           mutation_result_t(mutation_status_t::SUCCESS, std::nullopt, std::nullopt));
  }
}

// 从指定定位方式开始逐项回调，并保存本叶的结束位置。
OMapLeafNode::iterate_ret
OMapLeafNode::iterate(
  omap_context_t oc,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(OMapLeafNode::iterate);
  DEBUGT("{}, this: {}", oc.t, start_from, *this);

  // 没有可访问项时默认允许父层继续遍历。
  auto ret = ObjectStore::omap_iter_ret_t::NEXT;
  // 下界查找包含定位键，上界查找跳过恰好相等的键。
  auto iter = start_from.seek_type == ObjectStore::omap_iter_seek_t::LOWER_BOUND ?
                string_lower_bound(start_from.seek_position) :
                string_upper_bound(start_from.seek_position);

  std::string key;
  // 依键序同步访问本叶剩余记录，直到回调要求停止。
  for(; iter != iter_end(); iter++) {
    // 用显式字节长度构造值字符串，保留值内的零字节。
    ceph::bufferlist bl = iter->get_val();
    std::string result(bl.c_str(), bl.length());
    // 保留当前键供停止后写回定位位置。
    key = iter->get_key();
    // 本次回调结果决定是否还能推进迭代器。
    ret = callback(key, result);
    // 停止时保留当前槽，不能先移到下一个键。
    if (ret == ObjectStore::omap_iter_ret_t::STOP) {
      break;
    }
  }
  // 自然走到叶尾时以本叶上界衔接下一叶。
  if (iter == iter_end()) {
    start_from.seek_position = get_end();
  } else {
    // 提前停止则记录刚刚传给回调的键。
    start_from.seek_position = key;
  }
  // 后续定位统一包含保存的位置，停止键也可能再次被访问。
  start_from.seek_type = ObjectStore::omap_iter_seek_t::LOWER_BOUND;

  // 返回最后一次回调决定，父层据此结束或转向下一叶。
  return iterate_iertr::make_ready_future<ObjectStore::omap_iter_ret_t>(std::move(ret));
}

// 将端点的包含规则转换为叶内的半开迭代区间。
OMapLeafNode::list_ret
OMapLeafNode::list(
  omap_context_t oc,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  omap_list_config_t config)
{
  LOG_PREFIX(OMapLeafNode::list);
  DEBUGT(
    "first {} last {}  max_result_size {} first_inclusive {} \
    last_inclusive {}, this: {}",
    oc.t,
    first ? first->c_str() : "",
    last ? last->c_str() : "",
    config.max_result_size,
    config.first_inclusive,
    config.last_inclusive,
    *this
  );
  // 完成标记先置为假，等待扫描后按实际停点判断。
  auto ret = list_bare_ret(false, {});
  auto &[complete, result] = ret;
  // 包含首键时取下界，否则从严格大于首键处开始。
  auto iter = first ?
    (config.first_inclusive ?
     string_lower_bound(*first) :
     string_upper_bound(*first)) :
    iter_begin();
  // 包含末键时取上界作为停止位置，缺省时读到叶尾。
  auto liter = last ?
    (config.last_inclusive ?
     string_upper_bound(*last) :
     string_lower_bound(*last)) :
    iter_end();

  // 每加入一对键值消耗一个名额，达到条数上限便停。
  for (; iter != liter && result.size() < config.max_result_size; iter++) {
    result.emplace(std::make_pair(iter->get_key(), iter->get_val()));
    DEBUGT("found key {}", oc.t, iter->get_key());
  }

  // 恰好满页也可能扫完本叶请求范围，取决于是否抵达停止位置。
  complete = (iter == liter);

  return list_iertr::make_ready_future<list_bare_ret>(
    std::move(ret));
}

// 叶没有需要递归解除的下级映射，直接通知调用者继续移除本叶。
OMapLeafNode::clear_ret
OMapLeafNode::clear(omap_context_t oc)
{
  return clear_iertr::now();
}

// 申请两个与源叶等长的块，承接分裂后的有序键值。
OMapLeafNode::split_children_ret
OMapLeafNode::make_split_children(omap_context_t oc)
{
  LOG_PREFIX(OMapLeafNode::make_split_children);
  DEBUGT("this: {}", oc.t, *this);
  // 沿用实际叶长度，使不同树类型的块尺寸在分裂前后一致。
  return oc.tm.alloc_extents<OMapLeafNode>(oc.t, oc.hint, get_len(), 2)
    .si_then([this] (auto &&ext_pair) {
      // 分配完成后按左右顺序取出目标叶。
      auto left = ext_pair.front();
      auto right = ext_pair.back();
      return split_children_ret(
             interruptible::ready_future_marker{},
             // 将已有内容分到两叶，返回右侧首键供上层路由。
             std::make_tuple(left, right, split_into(*left, *right)));
  }).handle_error_interruptible(
    // 分配空间不足被视作异常，其他允许的错误继续传递。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    split_children_iertr::pass_further{}
  );
}

// 将已确认能放入同一块的相邻叶合为新叶。
OMapLeafNode::full_merge_ret
OMapLeafNode::make_full_merge(omap_context_t oc, OMapNodeRef right)
{
  // 右节点必须是叶，不能把内部路由当成键值复制。
  ceph_assert(right->get_type() == TYPE);
  LOG_PREFIX(OMapLeafNode::make_full_merge);
  DEBUGT("this: {}", oc.t, *this);
  // 申请单个等长替代块，保留右叶引用至合并完毕。
  return oc.tm.alloc_non_data_extent<OMapLeafNode>(oc.t, oc.hint, get_len())
    .si_then([this, right] (auto &&replacement) {
      // 按左右顺序重排键值和块尾偏移。
      replacement->merge_from(*this, *right->cast<OMapLeafNode>());
      return full_merge_ret(
        interruptible::ready_future_marker{},
        // 将替代叶交给父层，旧映射由父层统一减引用。
        std::move(replacement));
  }).handle_error_interruptible(
    // 空间不足触发断言，分配出错不会进入复制回调。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    full_merge_iertr::pass_further{}
  );
}

// 保留两个叶块，用新的分隔位置重新分配键值。
OMapLeafNode::make_balanced_ret
OMapLeafNode::make_balanced(
  omap_context_t oc, OMapNodeRef _right, uint32_t pivot_idx)
{
  // 先确认兄弟节点使用相同的叶布局。
  ceph_assert(_right->get_type() == TYPE);
  LOG_PREFIX(OMapLeafNode::make_balanced);
  DEBUGT("this: {}",  oc.t, *this);
  // 按当前叶长度分配两个新块，回调持有右叶和分界下标。
  return oc.tm.alloc_extents<OMapLeafNode>(oc.t, oc.hint, get_len(), 2)
    .si_then([this, _right, pivot_idx] (auto &&replacement_pair) {
      // 取出左右目标块和原右叶，原左叶由当前对象提供。
      auto replacement_left = replacement_pair.front();
      auto replacement_right = replacement_pair.back();
      auto &right = *_right->cast<OMapLeafNode>();
      return make_balanced_ret(
             interruptible::ready_future_marker{},
             std::make_tuple(
               replacement_left, replacement_right,
               // 以拼接后的槽下标切分数据，并返回更新后的右叶首键。
               balance_into_new_nodes(
                 *this, right, pivot_idx,
                 *replacement_left, *replacement_right)));
  }).handle_error_interruptible(
    // 分配错误按基础接口传递，空间不足按意外情况断言。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    make_balanced_iertr::pass_further{}
  );
}

// 由父槽取得事务可见的孩子，未挂接时回退到逻辑地址读取。
OMapInnerNode::get_child_node_ret
OMapInnerNode::get_child_node(
  omap_context_t oc,
  internal_const_iterator_t child_pt)
{
  // 只有内部层才有可下探的子节点。
  assert(get_meta().depth > 1);
  // 先留空父槽位置，仅在未命中时由查找结果补齐。
  child_pos_t<OMapInnerNode> child_pos(nullptr, 0);
  // 用路由项替换根地址中的块偏移，保留地址前缀。
  auto laddr = oc.root.with_offset_by_blocks(child_pt->get_val());
  // 后继键决定孩子的排除性上界，末槽则继承本节点上界。
  auto next = child_pt + 1;
  // 深度为二时下一层必为叶节点。
  if (get_meta().depth == 2) {
    // 同时传入槽下标和下界，让父节点解析该事务的叶视图。
    auto ret = this->get_child<OMapLeafNode>(
      oc.t, oc.tm.get_etvr(), child_pt.get_offset(), child_pt.get_key());
    // 已有关联孩子时仍需等待视图就绪，再转为通用节点引用。
    if (ret.has_child()) {
      return ret.get_child_fut(
      ).si_then([](auto extent) {
	return extent->template cast<OMapNode>();
      });
    } else {
      // 未命中时保留查找返回的挂接位置，供读取回调使用。
      child_pos = ret.get_child_pos();
    }
    // 按叶布局读取对应区间，传入父槽界定的完整键域。
    return omap_load_extent<OMapLeafNode>(
      oc,
      laddr,
      get_meta().depth - 1,
      child_pt->get_key(),
      // 最右叶没有下一条分隔键，因而继承父范围的终点。
      next == iter_cend()
	? this->get_end()
	: next->get_key(),
      // 移交父槽信息，让首次访问回调建立内存链接。
      std::move(child_pos)
    ).si_then([](auto extent) {
      return extent->template cast<OMapNode>();
    });
  } else {
    // 更深的树在下一层仍需按内部节点取得事务视图。
    auto ret = this->get_child<OMapInnerNode>(
      oc.t, oc.tm.get_etvr(), child_pt.get_offset(), child_pt.get_key());
    // 命中内部孩子时复用返回的异步引用，无需重新解析逻辑地址。
    if (ret.has_child()) {
      return ret.get_child_fut(
      ).si_then([](auto extent) {
	return extent->template cast<OMapNode>();
      });
    } else {
      // 没有现成孩子就保存用于挂接内部节点的父槽。
      child_pos = ret.get_child_pos();
    }
    // 用内部块尺寸读取，子范围从当前路由键开始。
    return omap_load_extent<OMapInnerNode>(
      oc,
      laddr,
      get_meta().depth - 1,
      child_pt->get_key(),
      // 相邻路由的起点或父节点上界构成本次读取的右边界。
      next == iter_cend()
	? this->get_end()
	: next->get_key(),
      // 把槽位置交给加载路径，读完后统一返回基类引用。
      std::move(child_pos)
    ).si_then([](auto extent) {
      return extent->template cast<OMapNode>();
    });
  }
}

// 按树类型选择叶区间的字节数。
extent_len_t get_leaf_size(omap_type_t type) {
  // 日志类型使用专用叶尺寸，此判断本身不决定上层管理器的选择。
  if (type == omap_type_t::LOG) {
    return LOG_LEAF_BLOCK_SIZE;
  }
  // 其余只接受普通对象映射和扩展属性，两者共用叶尺寸。
  ceph_assert(type == omap_type_t::OMAP ||
	      type == omap_type_t::XATTR);
  return OMAP_LEAF_BLOCK_SIZE;
}

// 向存储层报告普通叶能接收的单项键值总字节上限。
uint64_t get_max_kv_length() {
  // Same rule as OMapLeafNode::exceeds_max_kv_limit()
  // 扣除固定头后取四分之一，与叶插入检查保持一致。
  return (OMAP_LEAF_BLOCK_SIZE - StringKVLeafNodeLayout::header_size()) / 4;
}

// 对外报告可充当内部路由分隔键的最大字节数。
uint64_t get_max_key_length() {
  // Same rule as OMapInnerNode::exceeds_max_kv_limit()
  // 从内部块可用容量的四分之一中再扣除逻辑地址预算。
  return (OMAP_INNER_BLOCK_SIZE - StringKVInnerNodeLayout::header_size()) / 4
    - sizeof(laddr_le_t);
}

}
