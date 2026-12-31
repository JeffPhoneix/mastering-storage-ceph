// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/backref/btree_backref_manager.h"

SET_SUBSYS(seastore_backref);

namespace crimson::os::seastore {

// 将通用树操作的统计量记入本事务的反向树计数。
template<>
Transaction::tree_stats_t& get_tree_stats<
  crimson::os::seastore::backref::BackrefBtree>(Transaction &t) {
  return t.get_backref_tree_stats();
}

// 通用树通过此特化读写根块中反向树专属的位置和深度。
template<>
phy_tree_root_t& get_phy_tree_root<
  crimson::os::seastore::backref::BackrefBtree>(root_t &r) {
  return r.backref_root;
}

// 先查根块的内存链接，返回值首项表示能否沿已有链接取得根节点。
template<>
const get_phy_tree_root_node_ret get_phy_tree_root_node<
  crimson::os::seastore::backref::BackrefBtree>(
  const RootBlockRef &root_block, op_context_t c) {
  // 根块中的节点指针与持久化的根地址分开维护。
  auto backref_root = root_block->backref_root_node;
  // 当前根块已挂接节点时优先使用这条路径。
  if (backref_root) {
    // 待提交根块直接挂接的新根应处于初次写入状态，稳定根块不能挂接这种新根。
    ceph_assert(backref_root->is_initial_pending()
      == root_block->is_pending());
    // 命中指针后仍由缓存选取事务可见的版本，调用者须等待返回的异步结果。
    return {true,
            c.cache.get_extent_viewable_by_trans(c.trans, backref_root)};
  // 待提交根块可能只复制了根描述，还需回查上一版本的链接。
  } else if (root_block->is_pending()) {
    auto &prior = static_cast<RootBlock&>(*root_block->get_prior_instance());
    // 从旧根块借用入口，不在这里改写当前根块。
    backref_root = prior.backref_root_node;
    // 旧链接也要经过当前事务的可见性检查。
    if (backref_root) {
      return {true,
              c.cache.get_extent_viewable_by_trans(c.trans, backref_root)};
    } else {
      // 两版都没有链接时让通用树按根地址加载节点。
      return {false,
              Cache::get_extent_iertr::make_ready_future<CachedExtentRef>()};
    }
  } else {
    // 稳定根块没有链接即为缓存未命中，空结果不代表树中没有映射。
    return {false,
            Cache::get_extent_iertr::make_ready_future<CachedExtentRef>()};
  }
}

// 为反向树实现根块与内存根节点之间的链接操作。
template <typename RootT>
class TreeRootLinker<RootBlock, RootT> {
public:
  // 树根建立或换层后同时设置向下入口和向上回指。
  static void link_root(RootBlockRef &root_block, RootT* backref_root) {
    root_block->backref_root_node = backref_root;
    // 挂接必须传入有效节点，解除入口另走专门接口。
    ceph_assert(backref_root != nullptr);
    // 根节点通过回指找到持有根描述的根块。
    backref_root->parent_of_root = root_block;
  }
  // 仅清空根块的内存入口，磁盘根位置由树操作另行维护。
  static void unlink_root(RootBlockRef &root_block) {
    root_block->backref_root_node = nullptr;
  }
};

// 树高超过一层时由内部节点充当根。
template class TreeRootLinker<RootBlock, backref::BackrefInternalNode>;
// 空树或单层树直接把叶节点挂在根块上。
template class TreeRootLinker<RootBlock, backref::BackrefLeafNode>;

}

namespace crimson::os::seastore::backref {

// 格式化时把新建反向树的根描述写入同一事务的根块。
BtreeBackrefManager::mkfs_ret
BtreeBackrefManager::mkfs(
  Transaction &t)
{
  LOG_PREFIX(BtreeBackrefManager::mkfs);
  INFOT("start", t);

  // 等待缓存给出格式化事务所用的根块。
  auto croot = co_await cache.get_root(t);
  // 建树成功后才赋值，后续由事务管理器统一提交各棵树。
  croot->get_root().backref_root =
    co_await BackrefBtree::mkfs(croot, get_context(t)
    ).handle_error_interruptible(
      // 向上传递接口声明的错误，出现其他错误则触发断言。
      mkfs_iertr::pass_further{},
      crimson::ct_error::assert_all(
        "Invalid error in BtreeBackrefManager::mkfs"
      )
    );
}

// 按映射起点精确查树，不接受仅覆盖该地址的前一条映射。
BtreeBackrefManager::get_mapping_ret
BtreeBackrefManager::get_mapping(
  Transaction &t,
  paddr_t offset)
{
  LOG_PREFIX(BtreeBackrefManager::get_mapping);
  TRACET("{}", t, offset);
  // 把查找和结果游标绑定到同一个事务视图。
  auto c = get_context(t);
  // 由通用封装取得根块，并保持树对象存活到异步查找结束。
  return with_btree<BackrefBtree>(
    cache,
    c,
    [c, offset](auto &btree) {
    // 定位首个不小于目标地址的键，随后还需验证相等。
    return btree.lower_bound(
      c, offset
    ).si_then([offset, c](auto iter) -> get_mapping_ret {
      LOG_PREFIX(BtreeBackrefManager::get_mapping);
      // 到达树尾或越过目标起点都表示缺少这个键。
      if (iter.is_end() || iter.get_key() != offset) {
	ERRORT("{} doesn't exist", c.trans, offset);
        // 精确查找以不存在错误结束，调用方不会收到空游标。
	return crimson::ct_error::enoent::make();
      } else {
	TRACET("{} got {}, {}",
	       c.trans, offset, iter.get_key(), iter.get_val());
        // 命中后只保留叶游标及其引用，无需把整条查找路径交给调用方。
	return get_mapping_ret(
	  interruptible::ready_future_marker{},
	  BackrefMapping::create(iter.get_cursor(c)));
      }
    });
  });
}

// 从反向树收集与查询区间相交的映射，缓存增量由回收方另行叠加。
BtreeBackrefManager::get_mappings_ret
BtreeBackrefManager::get_mappings(
  Transaction &t,
  paddr_t offset,
  paddr_t end)
{
  LOG_PREFIX(BtreeBackrefManager::get_mappings);
  TRACET("{}~{}", t, offset, end);
  auto c = get_context(t);
  // 让结果列表跨越换叶时的异步读取，扫描成功后整体交回。
  return with_btree_state<BackrefBtree, backref_mapping_list_t>(
    cache,
    c,
    [c, offset, end](auto &btree, auto &ret) {
      // 逐项推进有序迭代器，直到回调指示停止。
      return BackrefBtree::iterate_repeat(
	c,
        // 若前一条的右端越过左界，也要从这条映射开始。
	btree.upper_bound_right(c, offset),
	[&ret, offset, end, c](auto &pos) {
	  LOG_PREFIX(BtreeBackrefManager::get_mappings);
          // 右界本身不属于查询区间，后续更大的键也不可能命中。
	  if (pos.is_end() || pos.get_key() >= end) {
	    TRACET("{}~{} done with {} results",
	           c.trans, offset, end, ret.size());
	    return BackrefBtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::yes);
	  }
	  TRACET("{}~{} got {}, {}, repeat ...",
	         c.trans, offset, end, pos.get_key(), pos.get_val());
          // 用起点加字节长度校验右端，刚好贴住左界的映射应已被跳过。
	  ceph_assert((pos.get_key().add_offset(pos.get_val().len)) > offset);
          // 把当前槽转为持有叶引用的映射，再让遍历器前进。
	  ret.emplace_back(BackrefMapping::create(pos.get_cursor(c)));
	  return BackrefBtree::iterate_repeat_ret_inner(
	    interruptible::ready_future_marker{},
	    seastar::stop_iteration::no);
	});
    });
}

// 按已经分配好的物理地址建反向映射，不能为避开冲突而移动起点。
BtreeBackrefManager::new_mapping_ret
BtreeBackrefManager::new_mapping(
  Transaction &t,
  paddr_t key,
  extent_len_t len,
  laddr_t addr,
  extent_types_t type)
{
  // 分段地址按段内偏移、随机块地址按设备偏移检查缓存块对齐。
  ceph_assert(
    is_aligned(
      key.is_absolute_segmented() ?
	key.as_seg_paddr().get_segment_off() :
	key.as_blk_paddr().get_device_off(),
      cache.get_block_size()));
  // 跨异步边界保存定位结果和实际插入后的新位置。
  struct state_t {
    // 本次始终以传入的物理键为起点，检查空隙时不会向右试探。
    paddr_t last_end;

    // 定位完成才有插入位置，允许它指向树尾。
    std::optional<BackrefBtree::iterator> insert_iter;
    // 插入可能分裂节点，返回游标必须使用插入后的位置。
    std::optional<BackrefBtree::iterator> ret;

    // 用调用方指定的起点初始化区间左界。
    state_t(paddr_t hint) : last_end(hint) {}
  };

  LOG_PREFIX(BtreeBackrefManager::new_mapping);
  DEBUGT("{}~{}, paddr={}", t, addr, len, key);
  // 将字节长度、逻辑地址和区间类型一起存入叶值。
  backref_map_val_t val{len, addr, type};
  auto c = get_context(t);
  //++stats.num_alloc_extents;
  //auto lookup_attempts = stats.num_alloc_extents_iter_nexts;
  // 将物理键传给状态构造函数，让定位和写入共用同一组状态。
  return crimson::os::seastore::with_btree_state<BackrefBtree, state_t>(
    cache,
    c,
    key,
    [val, c, key, len, addr, /*lookup_attempts,*/ &t]
    (auto &btree, auto &state) {
      // 只检查首个可能相交的区间，合法分支都会立即结束查找。
      return BackrefBtree::iterate_repeat(
	c,
        // 回看跨越新起点的前驱，避免只检查后继而漏掉覆盖冲突。
	btree.upper_bound_right(c, key),
	[&state, len, addr, &t, key/*, lookup_attempts*/](auto &pos) {
	  LOG_PREFIX(BtreeBackrefManager::new_mapping);
	  //++stats.num_alloc_extents_iter_nexts;
          // 到达树尾说明没有前驱覆盖起点，也没有后继限制长度。
	  if (pos.is_end()) {
	    DEBUGT("{}~{}, paddr={}, state: end, insert at {}",
                   t, addr, len, key,
                   //stats.num_alloc_extents_iter_nexts - lookup_attempts,
                   state.last_end);
            // 保存尾位置供追加使用。
	    state.insert_iter = pos;
	    return BackrefBtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::yes);
          // 后继起点等于新区间右端时两者相邻，仍允许插入。
	  } else if (pos.get_key() >= (state.last_end.add_offset(len))) {
	    DEBUGT("{}~{}, paddr={}, state: {}~{}, "
		   "insert at {} -- {}",
                   t, addr, len, key,
                   pos.get_key(), pos.get_val().len,
                   //stats.num_alloc_extents_iter_nexts - lookup_attempts,
                   state.last_end,
                   pos.get_val());
            // 保留后继槽位，新条目应排在它之前。
	    state.insert_iter = pos;
	    return BackrefBtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::yes);
	  } else {
	    ERRORT("{}~{}, paddr={}, state: {}~{}, repeat ... -- {}",
                   t, addr, len, key,
                   pos.get_key(), pos.get_val().len,
                   pos.get_val());
            // 物理区间重叠破坏反向索引约束，直接终止而不尝试换址。
	    ceph_abort_msg("not possible for the backref tree");
	    return BackrefBtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::no);
	  }
	}).si_then([c, addr, len, key, &btree, &state, val] {
          // 在已验证的槽位插入，反向树叶值没有关联子节点，末参传空。
	  return btree.insert(
	    c,
	    *state.insert_iter,
	    state.last_end,
	    val,
            nullptr
	  ).si_then([&state, c, addr, len, key](auto &&p) {
	    LOG_PREFIX(BtreeBackrefManager::new_mapping);
            // 树返回调整后的迭代器和是否实际新增的标记。
	    auto [iter, inserted] = std::move(p);
	    TRACET("{}~{}, paddr={}, inserted at {}, leaf {}",
	           c.trans, addr, len, key, state.last_end, *iter.get_leaf_node());
            // 前面已排除重叠，此处若复用已有键就违反插入前提。
	    ceph_assert(inserted);
            // 将分裂后仍有效的位置传给外层完成回调。
	    state.ret = iter;
	  });
	});
    }).si_then([c](auto &&state) {
      // 树操作成功才构造事务内映射，此时尚未提交日志。
      return new_mapping_iertr::make_ready_future<BackrefMapping>(
	BackrefMapping::create(state.ret->get_cursor(c)));
    });
}

// 把缓存中的分配和释放记录按日志顺序应用到裁剪事务，返回可交给提交路径的序号。
BtreeBackrefManager::merge_cached_backrefs_ret
BtreeBackrefManager::merge_cached_backrefs(
  Transaction &t,
  const journal_seq_t &limit,
  const uint64_t max)
{
  LOG_PREFIX(BtreeBackrefManager::merge_cached_backrefs);
  DEBUGT("insert up to {}", t, limit);
  // 让序号上限的副本存活到所有异步树操作结束。
  return seastar::do_with(
    limit,
    JOURNAL_SEQ_NULL,
    [this, &t, max](auto &limit, auto &inserted_to) {
    // 借用按日志序号排序的增量组，归并期间不在此处删除缓存记录。
    auto &backref_entryrefs_by_seq = cache.get_backref_entryrefs_by_seq();
    // 内层独立保存迭代器和进度，未处理任何组时进度保持空序号。
    return seastar::do_with(
      backref_entryrefs_by_seq.begin(),
      JOURNAL_SEQ_NULL,
      [this, &t, &limit, &backref_entryrefs_by_seq, max](auto &iter, auto &inserted_to) {
      // 每轮尝试一个完整日志组，事务中断或树操作出错时停止向后推进。
      return trans_intr::repeat(
        [&iter, this, &t, &limit, &backref_entryrefs_by_seq, max, &inserted_to]()
        -> merge_cached_backrefs_iertr::future<seastar::stop_iteration> {
        // 空缓存或已处理完最后一组时直接结束，避免解引用尾迭代器。
        if (iter == backref_entryrefs_by_seq.end()) {
          return seastar::make_ready_future<seastar::stop_iteration>(
            seastar::stop_iteration::yes);
        }
        // 序号决定裁剪边界，同序号的所有变更共享该进度。
        auto &seq = iter->first;
        auto &backref_entry_refs = iter->second;
        LOG_PREFIX(BtreeBackrefManager::merge_cached_backrefs);
        DEBUGT("seq {}, limit {}, num_fresh_backref {}"
          , t, seq, limit, t.get_num_fresh_backref());
        // 序号上限可取等号，新增节点字节预算只在组前检查，整组可能使其超限。
        if (seq <= limit && t.get_num_fresh_backref() * BACKREF_NODE_SIZE < max) {
          // 先暂记本组序号，只有全组成功且循环正常结束才会返回它。
          inserted_to = seq;
          // 依次等待组内各项完成，保留同一物理地址先释放再分配的顺序。
          return trans_intr::do_for_each(
            backref_entry_refs,
            [this, &t](auto &backref_entry_ref) {
            LOG_PREFIX(BtreeBackrefManager::merge_cached_backrefs);
            // 引用由缓存组持有，本轮只读取其中的变更内容。
            auto &backref_entry = *backref_entry_ref;
            // 有效逻辑地址表示分配，空逻辑地址是普通区间的释放标记。
            if (backref_entry.laddr != L_ADDR_NULL) {
              DEBUGT("new mapping: {}~{} -> {}",
                t,
                backref_entry.paddr,
                backref_entry.len,
                backref_entry.laddr);
              // 按增量中的原始地址、字节长度和类型新增树项。
              return new_mapping(
                t,
                backref_entry.paddr,
                backref_entry.len,
                backref_entry.laddr,
                backref_entry.type).si_then([](auto &&pin) {
                // 归并只需确认新增完成，不向下一项传递映射游标。
                return seastar::now();
              });
            } else {
              DEBUGT("remove mapping: {}", t, backref_entry.paddr);
              // 释放记录按物理起点删除，命中时还要核对原区间类型。
              return remove_mapping(
                t,
                backref_entry.paddr,
                backref_entry.type
              ).si_then([](auto&&) {
                // 删除结果中的旧映射无需再写回缓存。
                return seastar::now();
              }).handle_error_interruptible(
                // 读写错误向上传递，删除接口若抛出不存在错误则违反这里的预期。
                crimson::ct_error::input_output_error::pass_further(),
                crimson::ct_error::assert_all("no enoent possible")
              );
            }
          }).si_then([&iter] {
            // 整个序号组成功后才推进迭代器，并重新检查下一组的预算。
            iter++;
            return seastar::make_ready_future<seastar::stop_iteration>(
              seastar::stop_iteration::no);
          });
        }
        // 越过目标序号或已用完预算时保留剩余组，等待后续裁剪。
        return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
      }).si_then([&inserted_to] {
        // 裁剪方只在进度非空时提交，实际清除缓存组发生在提交的准备阶段。
        return seastar::make_ready_future<journal_seq_t>(
          std::move(inserted_to));
      });
    });
    // 前面已直接返回内层异步结果，这条外层返回语句不可达。
    return merge_cached_backrefs_iertr::make_ready_future<journal_seq_t>(
      std::move(inserted_to));
  });
}

// 按树内基线、日志增量、树节点自身的顺序重建物理空间占用。
BtreeBackrefManager::scan_mapped_space_ret
BtreeBackrefManager::scan_mapped_space(
  Transaction &t,
  BtreeBackrefManager::scan_mapped_space_func_t &&f)
{
  LOG_PREFIX(BtreeBackrefManager::scan_mapped_space);
  DEBUGT("scan backref tree", t);
  auto c = get_context(t);
  // 接管访问函数，使三轮异步扫描都能安全引用同一回调。
  return seastar::do_with(
    std::move(f),
    [this, c, FNAME](auto &scan_visitor)
  {
    // 使用缓存实际块大小校验区间长度，不能拿树节点大小替代。
    auto block_size = cache.get_block_size();
    // traverse leaf-node entries
    // 第一轮只读取叶值表示的已分配区间。
    return with_btree<BackrefBtree>(
      cache, c,
      [c, &scan_visitor, block_size, FNAME](auto &btree)
    {
      // 由最小物理键开始逐叶遍历，覆盖全部设备。
      return BackrefBtree::iterate_repeat(
	c,
	btree.lower_bound(
	  c,
	  P_ADDR_MIN),
	[c, &scan_visitor, block_size, FNAME](auto &pos) {
          // 树尾结束第一轮，空树也要继续处理后续增量和树根。
	  if (pos.is_end()) {
	    return BackrefBtree::iterate_repeat_ret_inner(
	      interruptible::ready_future_marker{},
	      seastar::stop_iteration::yes);
	  }
	  TRACET("tree value {}~{} {}~{} {} used",
		 c.trans,
		 pos.get_key(),
		 pos.get_val().len,
		 pos.get_val().laddr,
		 pos.get_val().len,
		 pos.get_val().type);
          // 空间记账需要绝对起点及非零、整块的字节长度。
	  ceph_assert(pos.get_key().is_absolute());
	  ceph_assert(pos.get_val().len > 0 &&
		      pos.get_val().len % block_size == 0);
          // 树自身的节点单独扫描，普通叶值也不能带释放标记。
	  ceph_assert(!is_backref_node(pos.get_val().type));
	  ceph_assert(pos.get_val().laddr != L_ADDR_NULL);
          // 普通区间没有反向树节点的路由键，第二个地址传空。
	  scan_visitor(
	      pos.get_key(),
	      P_ADDR_NULL,
	      pos.get_val().len,
	      pos.get_val().type,
	      pos.get_val().laddr);
          // 同步访问完成后继续取下一条树内映射。
	  return BackrefBtree::iterate_repeat_ret_inner(
	    interruptible::ready_future_marker{},
	    seastar::stop_iteration::no);
	}
      );
    }).si_then([this, &scan_visitor, c, FNAME, block_size] {
      // traverse alloc-deltas in order
      // 树内基线全部上报后，再按日志序号补上尚未并入树的分配变更。
      auto &backref_entryrefs = cache.get_backref_entryrefs_by_seq();
      // 按序号从旧到新遍历，不能先按物理位置合并同址记录。
      for (auto &[seq, refs] : backref_entryrefs) {
	boost::ignore_unused(seq);
	DEBUGT("scan {} backref entries", c.trans, refs.size());
        // 同组内也保留记录顺序，让后一次变更作用于前一次记账结果。
	for (auto &backref_entry : refs) {
	  if (backref_entry->laddr == L_ADDR_NULL) {
	    TRACET("backref entry {}~{} {} free",
		   c.trans,
		   backref_entry->paddr,
		   backref_entry->len,
		   backref_entry->type);
	  } else {
	    TRACET("backref entry {}~{} {}~{} {} used",
		   c.trans,
		   backref_entry->paddr,
		   backref_entry->len,
		   backref_entry->laddr,
		   backref_entry->len,
		   backref_entry->type);
	  }
          // 增量同样必须能按物理块记账，但允许逻辑地址为空。
	  ceph_assert(backref_entry->paddr.is_absolute());
	  ceph_assert(backref_entry->len > 0 &&
		      backref_entry->len % block_size == 0);
          // 反向树节点的占用不能混进普通分配增量。
	  ceph_assert(!is_backref_node(backref_entry->type));
          // 原样传递逻辑地址，挂载回调以空值释放空间、以非空值标记占用。
	  scan_visitor(
	    backref_entry->paddr,
	    P_ADDR_NULL,
	    backref_entry->len,
	    backref_entry->type,
	    backref_entry->laddr);
	}
      }
    }).si_then([this, &scan_visitor, block_size, c, FNAME] {
      // 最后适配树路径访问器，补报叶值中没有记录的树节点本身。
      BackrefBtree::mapped_space_visitor_t f =
	[&scan_visitor, block_size, FNAME, c](
	  paddr_t paddr, paddr_t key, extent_len_t len,
	  depth_t depth, extent_types_t type, BackrefBtree::iterator&) {
	TRACET("tree node {}~{} {}, depth={} used",
	       c.trans, paddr, len, type, depth);
        // 节点自身的物理地址和长度必须可以直接交给空间管理器。
	ceph_assert(paddr.is_absolute());
	ceph_assert(len > 0 && len % block_size == 0);
        // 叶层深度从一开始，内部层更高，二者都必须属于反向树。
	ceph_assert(depth >= 1);
	ceph_assert(is_backref_node(type));
        // 节点用子树起始键定位，逻辑地址虽为空，挂载方按节点类型记为占用。
	return scan_visitor(paddr, key, len, type, L_ADDR_NULL);
      };
      // 将路径访问器保持到首次定位及后续跨节点遍历全部完成。
      return seastar::do_with(
	std::move(f),
	[this, c](auto &tree_visitor)
      {
	// traverse internal-node entries
        // 重新打开树并在下行路径上访问节点，避免再次上报普通叶值。
	return with_btree<BackrefBtree>(
	  cache, c,
	  [c, &tree_visitor](auto &btree)
	{
	  return BackrefBtree::iterate_repeat(
	    c,
            // 首次查找也传访问器，才能覆盖根节点和最左路径。
	    btree.lower_bound(
	      c,
	      P_ADDR_MIN,
	      &tree_visitor),
	    [](auto &pos) {
              // 到达尾位置时结束，否则继续移动以触发后续路径访问。
	      if (pos.is_end()) {
		return BackrefBtree::iterate_repeat_ret_inner(
		  interruptible::ready_future_marker{},
		  seastar::stop_iteration::yes);
	      }
	      return BackrefBtree::iterate_repeat_ret_inner(
		interruptible::ready_future_marker{},
		seastar::stop_iteration::no);
	    },
            // 跨叶推进时沿用同一访问器，补上新进入的子树。
	    &tree_visitor
	  );
	});
      });
    });
  });
}

// 从指定设备上的起点扫描树中候选项，以缓存最后一次变更过滤过期映射。
BtreeBackrefManager::scan_device_ret
BtreeBackrefManager::scan_device(
  Transaction &t,
  paddr_t paddr,
  scan_device_func_t &f)
{
  LOG_PREFIX(BtreeBackrefManager::scan_device);
  // 整个扫描和跨叶读取共用调用方的事务。
  auto c = get_context(t);
  // 等待当前根块就绪，再在协程内持有树和迭代器。
  auto croot = co_await cache.get_root(t);
  auto btree = BackrefBtree(croot);
  // 按起点定位，不回退到覆盖该地址的前驱。
  auto iter = co_await btree.lower_bound(c, paddr);
  // 扫描以树中已有键为准，仅在缓存中新建的键不会单独触发回调。
  while (!iter.is_end()) {
    // 用树项的物理起点查缓存，避免按逻辑地址混淆不同副本。
    auto key = iter.get_key();
    // 缓存对同址多条变更返回最后一条，未命中时沿用树值。
    auto bentry = cache.get_cached_backref_entry(key);
    if (bentry) {
      // 缓存命中必须是同一个键，不能误用下一个区间的变更。
      assert(bentry->paddr == key);
      DEBUGT("found in cache: {} {}", t, bentry->paddr, bentry->laddr);
    }
    // 最后一条变更已释放此处时跳过旧树项。
    if (bentry && bentry->laddr == L_ADDR_NULL) {
      DEBUGT("{} is removed", t, bentry->paddr);
      // 跳过前先等待迭代器前进，避免反复检查同一已释放区间。
      iter = co_await iter.next(c);
      continue;
    }
    // 只把起始设备上的候选映射提交给回调。
    if (key.get_device_id() == paddr.get_device_id()) {
      auto val = iter.get_val();
      // 同址改映到别的逻辑地址时跳过旧值，这里也不代为上报新值。
      if (bentry && bentry->laddr != val.laddr) {
        DEBUGT("{} changed from {} to {}",
          t, bentry->paddr, val.laddr, bentry->laddr);
        // 继续检查后面的树键，不能再用当前槽的长度和类型。
        iter = co_await iter.next(c);
        continue;
      }
      DEBUGT("scanned {}, {}", t, key, val.laddr);
      // 等待调用方处理完这一项，回调可以按本轮迁移量要求停止。
      auto ret = co_await f(key, val.len, val.type, val.laddr);
      // 收到停止信号后不再预读下一个区间。
      if (ret == seastar::stop_iteration::yes) {
	break;
      }
    // 物理键有序，进入编号更大的设备后无需再找目标设备。
    } else if (key.get_device_id() > paddr.get_device_id()) {
      break;
    }
    // 正常处理完一项再推进，跨叶读取失败会结束协程。
    iter = co_await iter.next(c);
  }
  co_return;
}

// 把树返回的存活判断写到外层持有的结果槽，使树回调只需返回完成信号。
base_iertr::future<> _init_cached_extent(
  op_context_t c,
  const CachedExtentRef &e,
  BackrefBtree &btree,
  bool &ret)
{
  // 按节点起始键重走路径，内部节点按深度比对实例，叶节点直接比对叶实例。
  return btree.init_cached_extent(c, e
  ).si_then([&ret](bool is_alive) {
    // 仅在查找成功后写入布尔值，读取错误不会被转成节点失效。
    ret = is_alive;
  });
}

// 挂载重放后检查反向树缓存项，缓存层会移除已不可达的实例。
BtreeBackrefManager::init_cached_extent_ret BtreeBackrefManager::init_cached_extent(
  Transaction &t,
  CachedExtentRef e)
{
  LOG_PREFIX(BtreeBackrefManager::init_cached_extent);
  TRACET("{}", t, *e);
  // 为异步检查保留结果槽，并按值捕获待核验的节点引用。
  return seastar::do_with(bool(), [this, e, &t](bool &ret) {
    auto c = get_context(t);
    // 从本事务的根块打开树，检查期间保持树对象和节点引用有效。
    return with_btree<BackrefBtree>(cache, c, [c, e, &ret](auto &btree)
      -> base_iertr::future<> {
      LOG_PREFIX(BtreeBackrefManager::init_cached_extent);
      DEBUGT("extent {}", c.trans, *e);
      // 等路径检查写回结果，再由外层成功回调取出存活标记。
      return _init_cached_extent(c, e, btree, ret);
    }).si_then([&ret] { return ret; });
  });
}

// 将回收选中的反向树节点迁到新位置，保留其覆盖的键区间。
BtreeBackrefManager::rewrite_extent_ret
BtreeBackrefManager::rewrite_extent(
  Transaction &t,
  CachedExtentRef extent)
{
  auto c = get_context(t);
  // 在调用方事务中取得当前树根，并持有待迁移节点直至重写结束。
  return with_btree<BackrefBtree>(
    cache,
    c,
    [c, extent](auto &btree) mutable {
    // 通用树分配新节点，空间暂缺时等待后台再试，修正父项或根后才退役旧节点。
    return btree.rewrite_extent(c, extent);
  });
}

// 释放增量只删除起点相符的整条映射，成功时带回删除前的区间信息。
BtreeBackrefManager::remove_mapping_ret
BtreeBackrefManager::remove_mapping(
  Transaction &t,
  paddr_t addr,
  extent_types_t type)
{
  auto c = get_context(t);
  // 定位和删除共用同一树对象，避免在两个事务视图之间传递迭代器。
  return with_btree<BackrefBtree>(
    cache,
    c,
    [c, addr, type](auto &btree) mutable {
      // 查找首个不小于待删地址的键，不能删除仅覆盖该地址的前驱。
      return btree.lower_bound(
	c, addr
      ).si_then([&btree, c, addr, type](auto iter)
		-> remove_mapping_ret {
        // 到达尾部或遇到更大键时均无精确匹配，不能误删后继。
	if (iter.is_end() || iter.get_key() != addr) {
	  LOG_PREFIX(BtreeBackrefManager::remove_mapping);
	  WARNT("paddr={} doesn't exist, state: {}, leaf {}",
	    c.trans, addr, iter.get_key(), *iter.get_leaf_node());
          // 未命中分支使用空物理地址、零长度和空逻辑地址表示未删除。
	  return remove_mapping_iertr::make_ready_future<
	    remove_mapping_result_t>(remove_mapping_result_t());
	}

        // 先读取原值，删除后原槽可能已移位或随叶合并而消失。
	auto val = iter.get_val();
        // 同一地址的释放记录必须与树中区间类型一致。
        ceph_assert(type == val.type);
        // 保存原物理起点、字节长度和逻辑地址供成功回调返回。
	auto ret = remove_mapping_result_t{
	  iter.get_key(),
	  val.len,
	  val.laddr};
        // 等待树完成删除及必要的结构调整，失败时不返回刚保存的结果。
	return btree.remove(
	  c,
	  iter
	).si_then([ret](auto) {
          // 只交回已删除映射的副本，不暴露删除后的迭代器。
	  return ret;
	});
      });
    });
}

// 给段回收方提供尚未写入反向树的区间变更。
Cache::backref_entry_query_mset_t
BtreeBackrefManager::get_cached_backref_entries_in_range(
  paddr_t start,
  paddr_t end)
{
  // 缓存按两端的下界复制半开区间内的记录，保留同址的分配和释放。
  return cache.get_backref_entries_in_range(start, end);
}

// 挂载扫描发现反向树节点后，补建按节点物理地址查询的索引。
void BtreeBackrefManager::cache_new_backref_extent(
  paddr_t paddr,
  paddr_t key,
  extent_types_t type)
{
  // 以存放地址登记唯一节点，另存子树起始键和类型以便后续回查。
  return cache.add_backref_extent(paddr, key, type);
}

// 为回收范围内的反向树节点取回缓存引用，和普通映射分开收集。
BtreeBackrefManager::retrieve_backref_extents_in_range_ret
BtreeBackrefManager::retrieve_backref_extents_in_range(
  Transaction &t,
  paddr_t start,
  paddr_t end)
{
  // 缓存以右端的上界截取节点集合，因此恰好位于 end 的节点也会入选。
  auto backref_extents = cache.get_backref_extents_in_range(start, end);
  // 把候选集合和结果向量保留到所有异步查找结束。
  return seastar::do_with(
      std::vector<CachedExtentRef>(),
      std::move(backref_extents),
      [this, &t](auto &extents, auto &backref_extents) {
    // 不同节点可并发查找，结果按回调完成顺序追加。
    return trans_intr::parallel_for_each(
      backref_extents,
      [this, &extents, &t](auto &ent) {
      // only the gc fiber which is single can rewrite backref extents,
      // so it must be alive
      // 候选索引只允许反向树节点，不能用普通映射的类型选择查找层级。
      assert(is_backref_node(ent.type));
      LOG_PREFIX(BtreeBackrefManager::retrieve_backref_extents_in_range);
      DEBUGT("getting backref extent of type {} at {}, key {}",
	t,
	ent.type,
	ent.paddr,
	ent.key);

      // 所有并发查找沿用这次回收读取的事务视图。
      auto c = get_context(t);
      // 分别取得根块并保持树对象，候选项由外层集合持有。
      return with_btree<BackrefBtree>(
	cache,
	c,
	[c, &ent](auto &btree) {
        // 内部节点可能出现在多个深度，需沿起始键对应的路径逐层核对物理地址。
	if (ent.type == extent_types_t::BACKREF_INTERNAL) {
	  return btree.get_internal_if_live(
	    c, ent.paddr, ent.key, BACKREF_NODE_SIZE);
	} else {
	  assert(ent.type == extent_types_t::BACKREF_LEAF);
          // 叶节点只需比较该键落到的叶页地址，长度参数使用固定节点字节数。
	  return btree.get_leaf_if_live(
	    c, ent.paddr, ent.key, BACKREF_NODE_SIZE);
	}
      }).si_then([&extents](auto ext) {
        // 这里依赖单一回收协程重写节点的前提，查不到候选节点会触发断言。
	ceph_assert(ext);
        // 把已验证节点的引用移入结果，供后续回收事务重写。
	extents.emplace_back(std::move(ext));
      });
    }).si_then([&extents] {
      // 全部查找成功后才移交向量，任一异步错误都会跳过这一步。
      return std::move(extents);
    });
  });
}

} // namespace crimson::os::seastore::backref
