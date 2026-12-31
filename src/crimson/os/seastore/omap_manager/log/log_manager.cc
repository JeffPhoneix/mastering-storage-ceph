// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#include <ranges>
#include <string>
#include <string_view>
#include <vector>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "log_manager.h"
#include "log_node.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"

SET_SUBSYS(seastore_omap);

namespace crimson::os::seastore::log_manager{

// 从主链头读取另一条链的入口，调用方须传入有效主根。
base_iertr::future<laddr_t> LogManager::get_dup_addr_from_root(Transaction &t, laddr_t addr) {
  // 在同一事务中装入主头，以便看到此前对 dup 链的改链。
  auto ext = co_await log_load_extent<LogNode>(
    t, addr, BEGIN_KEY, END_KEY);
  // 主头应当存在，返回的是 dup 逻辑地址而非该节点本身。
  assert(ext);
  co_return ext->get_dup_head_addr();
}

// 每次操作借用 SeaStore 分片现有的事务管理器。
LogManager::LogManager(
  TransactionManager &tm)
  : tm(tm) {}

// 为待接入的新头选择前驱，避免把再无存活项的旧头留在链内。
LogManager::omap_set_key_iertr::future<laddr_t>
LogManager::link_new_node_to(Transaction &t, LogNodeRef node)
{
  LOG_PREFIX(LogManager::link_new_node_to);
  // 仍有存活项时旧头必须继续可达，新头直接指向它。
  if (!node->is_removable()) {
    co_return node->get_laddr();
  }
  // No live entries: nothing will ever remove an entry of the node, so it
  // would stay in its chain for good. The new node takes its place.
  DEBUGT("unlink empty {}", t, *node);
  // 移除空头前先保留较旧节点的地址，空地址意味着新头也将是链尾。
  laddr_t prev = node->get_prev_addr();
  // 等待本事务内的逻辑映射减引用，物理空间记账还需等待提交。
  co_await tm.remove(t, node->get_laddr()
  ).handle_error_interruptible(
    // 接口允许的错误向上传递，其余视为不符合移除契约。
    omap_set_key_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in link_new_node_to")
  );
  // 只有移除成功才交回绕过旧头后的链接目标。
  co_return prev;
}

// 在调用方事务内创建两条空链，根由上层写回 Onode。
LogManager::initialize_omap_ret
LogManager::initialize_omap(
  Transaction &t,
  laddr_hint_t hint,
  omap_type_t omap_type)
{
  LOG_PREFIX(LogManager::initialize_omap);
  DEBUGT("hint: {}", t, hint);
  // 用对象元数据地址提示分配 16 KiB 的主链头。
  auto extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    // 此处将空间不足视为断言失败，其他约定的分配错误继续上传。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  // for dup list
  // 使用相同提示另分配一个节点，让 dup 链能独立增长。
  auto d_extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    // 第二次分配也不在本层重试，失败时不会返回新根。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  // 两次分配都成功后才把 dup 入口挂到主头。
  extent->set_dup_head_addr(d_extent->get_laddr());

  omap_root_t omap_root;
  // 根只指向主头，初始深度为一，类型固定为 LOG。
  omap_root.update(extent->get_laddr(), 1, hint,
    omap_type_t::LOG);
  // 这里对本事务的 OMAP 区间数增量只加一，实际分配了两个节点。
  t.get_omap_tree_stats().extents_num_delta++;
  co_return std::move(omap_root);
}

// 按键类型和批量大小选择写入方式，在同一事务内处理旧值和链头变化。
LogManager::omap_set_keys_ret
LogManager::omap_set_keys(
  omap_root_t &log_root,
  Transaction &t, std::map<std::string, ceph::bufferlist> kvs)
{
  LOG_PREFIX(LogManager::omap_set_keys);
  DEBUGT("enter kv size {}", t, kvs.size());
  // SeaStore 已按根类型分派，此处只能解释 LOG 布局。
  assert(log_root.get_type() == omap_type_t::LOG);

  // SeaStore 写批次从创建事务到提交持有分片写入许可，等待节点期间其他写事务不能改链。
  // 首次读出主链头，后续写入可能使这个引用落后于事务内副本。
  auto ext = co_await log_load_extent<LogNode>(
    t, log_root.addr, BEGIN_KEY, END_KEY);
  ceph_assert(ext);
  // 同一地址发生写时复制后，重新取得事务当前可见的版本。
  auto resync_log_node = [&](LogNodeRef e)
    -> log_load_extent_iertr::future<CachedExtentRef> {
    CachedExtentRef node;
    // Look for a mutable version already tracked by this transaction.
    // 按物理地址探测事务缓存，避免用旧引用覆盖前一次修改。
    auto ret = t.get_extent(e->get_paddr(), &node);
    // ABSENT is expected when the target LogNode was newly created and is
    // not yet tracked in the transaction's extent cache; fall through to a
    // full reload below. RETIRED would mean the caller is resyncing an
    // extent already removed in this transaction, which is a real logic bug.
    // 已退役的节点不再是合法写入目标，不能当作缓存未命中。
    ceph_assert(ret != Transaction::get_extent_ret::RETIRED);
    // 未取得缓存引用时改按逻辑地址走完整读取路径。
    if (!node) {
      // Do full reload if not cached
      node = co_await log_load_extent<LogNode>(
	t, e->get_laddr(), BEGIN_KEY, END_KEY);
    }
    ceph_assert(node);
    // 把版本引用交给后续写入，保持缓冲区跨等待点有效。
    co_return std::move(node);
  };
  // 小批量每次写一个键，外层负责在换头后切换目标链节点。
  auto set_log_node_entry = [&](const std::string &k, const bufferlist &v) 
    -> omap_set_key_ret {
    // 写前同步当前头，即使根地址不变也可能已有可写副本。
    CachedExtentRef node = co_await resync_log_node(ext);
    LogNodeRef log_node = node->template cast<LogNode>();
    // If multiple blocks are needed to store the kv pair
    // 比较空节点能容纳的最大值，只有单块装不下才必须分片。
    if (log_node->get_max_val_length(k.size()) < v.length()) {
      // 分片路径自行更新链入口，完成后不能再追加一份普通值。
      co_await _log_set_multi_block_key(log_root, t, log_node, k, v);
      co_return;
    }
    // 单块值交给普通路径判断当前头是否还放得下。
    co_await _log_set_key(log_root, t, log_node, k, v);
    co_return;
  };
  // 为快速路径和大批次创建已接好同链前驱的新头。
  auto alloc_log_node = [&](laddr_t prev_laddr)
    -> omap_set_key_iertr::future<LogNodeRef> {
    // 继承根上的地址提示，按固定节点大小申请非数据区间。
    return tm.alloc_non_data_extent<LogNode>(
      t, log_root.hint, LOG_NODE_BLOCK_SIZE
    ).handle_error_interruptible(
      // 空间不足触发断言，允许的其他错误不会进入成功回调。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      omap_set_key_iertr::pass_further{}
    // 按值保留前驱地址，等分配完成再写入新节点。
    ).si_then([prev_laddr](auto ext) {
      assert(ext);
      // 先接回旧链再把节点引用交给追加方。
      ext->set_prev_addr(prev_laddr);
      return omap_set_key_iertr::make_ready_future<LogNodeRef>(ext);
    });
  };
  /*
   * Fast path:
   * During a normal write transaction, pgmeta_oid receives two key–value pairs:
   * _fastinfo and pg_log_entry. Unlike pg_log_entry, _fastinfo is likely to be
   * overwritten in the near future. Storing _fastinfo in an append-only manner
   * within a LogNode causes unnecessary space overhead and requires garbage
   * collection.
   * To mitigate this, LogManager adjusts the write sequence of _fastinfo and
   * pg_log_entry by placing _fastinfo at the last position of the LogNode.
   * As a result, _fastinfo can be overwritten by the next pg_log_entry, and a new
   * _fastinfo is appended afterward.
   *
   * | pg_log_entry #1 | _fastinfo #1 | ->
   * | pg_log_entry #1 | pg_log_entry #2 | _fastinfo #2 |
   *
   * Furthermore, if we ensure that the last entry of each LogNode is always
   * _fastinfo, garbage collection is unnecessary, because the new _fastinfo
   * will be appended to a new LogNode.
   *
   * The same applies to a LogNode created in this transaction, because
   * several client writes to the same collection can be merged into one
   * transaction. If a pg_log_entry cannot go over the _fastinfo (it does not
   * fit, or it needs multiple blocks), the old _fastinfo is marked removed
   * before the entry goes to a new LogNode. Otherwise the old LogNode keeps a
   * live entry and is never freed.
   */
  // 有序表必须恰好由主链版本键和 _fastinfo 组成，才能按这个顺序复用末项。
  if (kvs.size() == OW_SIZE &&
      is_pg_log_key(kvs.begin()->first) &&
      is_ow_key(kvs.rbegin()->first)) {
    // 在两次写入间保留最新主链头，第二次可能写到新节点。
    LogNodeRef cur = ext;
    // 末项无法覆盖时，旧 _fastinfo 仍可能位于更早的位置。
    if (!cur->can_ow()) {
      // 从主头开始删除旧值，避免新旧元数据同时存活。
      co_await remove_kv(t, log_root.addr, get_ow_key(), nullptr);
      // 删除可能重置链头或产生可写副本，须重新取得当前版本。
      CachedExtentRef node = co_await resync_log_node(cur);
      cur = node->template cast<LogNode>();
    }
    // 按键序先写版本记录，再把新 _fastinfo 放到末尾。
    for (auto &[key, val] : kvs) {
      // 只有写日志键这一轮才允许占用原有的存活末项。
      const bool ends_with_ow_key = is_log_key(key) &&
	cur->get_size() > 0 && cur->can_ow();
      // 分片必须从新节点起写，不能占用普通末项。
      const bool multi_block =
	cur->get_max_val_length(key.size()) < val.length();
      // 复用时只需验证比原末项多出的字节是否放得下。
      const bool can_reuse_ow_slot = ends_with_ow_key && !multi_block &&
	!cur->expect_overflow(key, val.length(), true);
      // 旧末项有效却无法复用时，要在离开该节点前将其标删。
      if (ends_with_ow_key && !can_reuse_ow_slot) {
	// 本事务新建的节点可直接修改，已有节点需经缓存取得可写版本。
	if (!cur->is_initial_pending()) {
	  cur = tm.get_mutable_extent(t, cur)->template cast<LogNode>();
	}
	// 只置末项删除位，不移动前面的日志条目。
	cur->remove_last_entry();
      }
      // 超过单块容量时由分片写入负责换头。
      if (multi_block) {
	co_await _log_set_multi_block_key(log_root, t, cur, key, val);
	// 从更新后的主根取得最后一片所在节点，供下一轮继续追加。
	cur = co_await log_load_extent<LogNode>(
	  t, log_root.addr, BEGIN_KEY, END_KEY);
	continue;
      }
      // 无法覆盖时按新增槽位检查空间，_fastinfo 还会预估下一项。
      if (!can_reuse_ow_slot &&
	  cur->expect_overflow(key, val.length(), false)) {
	// 旧头可能在接链时被移除，先保留 dup 入口。
	laddr_t dup_addr = cur->get_dup_head_addr();
	// 先确认应继承的旧链地址，再异步分配并连接新头。
	cur = co_await alloc_log_node(co_await link_new_node_to(t, cur));
	// 新主头接管 dup 入口，调用方只需保存新的主根。
	cur->set_dup_head_addr(dup_addr);
	// 换头只更新地址，保留原有深度、分配提示和类型。
	log_root.update(cur->get_laddr(), log_root.depth,
	  log_root.hint, log_root.type);
      }
      // 复用已有头时通过事务管理器取得可写副本。
      if (!cur->is_initial_pending()) {
	cur = tm.get_mutable_extent(t, cur)->template cast<LogNode>();
      }
      // 复用末项保持条目数不变，普通追加则消耗一个新槽位。
      if (can_reuse_ow_slot) {
	cur->overwrite_kv(t, key, val);
      } else {
	// 新 _fastinfo 也从这里追加，供下次成对写入复用。
	cur->append_kv(t, key, val);
      }
    }
    // 两次写入都已进入事务，跳过后面的通用去重流程。
    co_return;
  }

  /*
   * A non-log key must not be left duplicated in the chain, so the previous
   * instance of every such key has to be removed before the new one is
   * appended. Do all of them up front in a single backward traversal:
   * removing them one at a time rescans the chain per key - and a key that is
   * not there at all always walks it to the end - which is O(keys * chain
   * length). A pgmeta transaction setting thousands of missing/... keys pays
   * that cost in full.
   */
  // kvs was moved into this coroutine's frame and std::map keys are stable,
  // so views into them stay valid for the traversal.
  // 从有序表筛出可能被重复设置的普通元数据键。
  auto non_log = kvs | std::views::keys
		     | std::views::filter([](const auto &k) {
			 return !is_log_key(k);
		       });
  // 只收集视图，原键由当前协程持有到所有删除完成。
  std::vector<std::string_view> non_log_keys(non_log.begin(), non_log.end());

  // 纯日志批次无需为普通键扫描旧链。
  if (!non_log_keys.empty()) {
    // 待查集合记录首次命中，分片键名单独保存到扫描结束。
    pending_keys_t pending(std::move(non_log_keys));
    std::vector<std::string> multi_block_keys;
    // 一次遍历标删单块旧值，分片节点留给逐键路径拆除。
    co_await remove_kv_set(t, log_root.addr, pending, multi_block_keys, nullptr);
    // TODO: multi-block values are still unlinked one key at a time, each
    // rescanning the chain from its head. The batching above deliberately
    // leaves them out - the run of LogNodes holding such a value has to be
    // taken apart by remove_kv() - so this path keeps the old O(keys * chain
    // length) cost. It is only paid for keys whose value does not fit in a
    // single node, which is rare for the pgmeta keys this change targets.
    // 每个跨块旧值重新从主链头查找，移除全部相关分片。
    for (const auto &key : multi_block_keys) {
      co_await remove_kv(t, log_root.addr, key, nullptr);
    }
    // reload ext, it may have been mutated by the removals above
    // 地址虽未改变，头部的位图与前驱可能已经改变。
    CachedExtentRef node = co_await resync_log_node(ext);
    ext = node->template cast<LogNode>();
  }

  // 小批次暂存 dup 键，待主链处理完再一次切换目标。
  std::map<std::string, ceph::bufferlist> dup_kvs;
  // 超过 50 个键时分别持有两条链的写入位置，减少反复装入。
  if (kvs.size() > BATCH_CREATE_SIZE) {
    // e 跟踪主头，dup_e 到首次写 dup 键时才创建。
    LogNodeRef e = ext;
    LogNodeRef dup_e;
    // 预存原 dup 入口，即使主链中途换头也能在末尾接回。
    laddr_t dup_head = co_await get_dup_addr_from_root(t, ext->get_laddr());
    // 每轮默认从最新主头写入，再根据键前缀切换。
    for (auto &[key, val] : kvs) {
      LogNodeRef cur = e;
      // dup 键独立增长，不能把它追加到主头。
      if (is_dup_log_key(key)) {
	// 本批首次遇到 dup 键时为它建立新的写入头。
	if (!dup_e) {
	  // 读旧 dup 头以判断是否仍有内容需要保留。
	  auto old_head = co_await log_load_extent<LogNode>(
	    t, dup_head, BEGIN_KEY, END_KEY);
	  // 新 dup 头按旧头存活情况直接接入或跳过旧头。
	  dup_e = co_await alloc_log_node(
	    co_await link_new_node_to(t, old_head));
	}
	// 后续 dup 键复用本批最近的 dup 节点。
	cur = dup_e;
      }
      // 两链节点容量相同，按当前键长度判断单块上限。
      if (e->get_max_val_length(key.size()) < val.length()) {
	// 在选中的链上拆分值，最后一片会改变该链入口。
	co_await _log_set_multi_block_key(log_root, t, cur, key, val);
	// 普通键分片后从主根刷新主链写入位置。
	if (!is_dup_log_key(key)) {
	  e = co_await log_load_extent<LogNode>(
	    t, log_root.addr, BEGIN_KEY, END_KEY);
	} else {
	  // dup 分片只改主头内的入口，先解析它再刷新 dup 写入位置。
	  dup_e = co_await log_load_extent<LogNode>(
	    t, co_await get_dup_addr_from_root(t, log_root.addr),
	    BEGIN_KEY, END_KEY);
	}
	// 分片已经写完，不再执行单块追加。
	continue;
      }
      // 当前节点缺槽位或字节不足时需要新头。
      if (cur->expect_overflow(key.size(), val.length())) {
	// 跳过已空的旧头，否则保留它作为新头前驱。
	cur = co_await alloc_log_node(co_await link_new_node_to(t, cur));
	// 主链换头立即更新根，dup 跨链链接在批次末尾统一核对。
	if (!is_dup_log_key(key)) {
	  e = cur;
	  log_root.update(e->get_laddr(), log_root.depth,
	    log_root.hint, log_root.type);
	} else {
	  // 保存新 dup 头供同批后续键继续追加。
	  dup_e = cur;
	}
      }
      // 新分配节点已经属于当前事务，直接写入整块缓冲区。
      if (cur->is_initial_pending()) {
	cur->append_kv(t, key, val);
      } else {
	// 批量 dup 路径总从新节点开始，只有主链会修改已有头。
	assert(!is_dup_log_key(key));
	// 通过缓存取得事务副本，追加时同步记录增量。
	auto mut = tm.get_mutable_extent(t, cur)->cast<LogNode>();
	mut->append_kv(t, key, val);
	// 保留副本供下一轮检查真实剩余空间。
	e = mut;
      }
    }
    // 未写 dup 键时仍需把原入口带到可能已更换的主头。
    laddr_t new_dup_head = dup_e ? dup_e->get_laddr() : dup_head;
    // 入口已正确时跳过写入，避免无意义的节点变更。
    if (e->get_dup_head_addr() != new_dup_head) {
      // 新主头直接保存地址，已有主头通过可写副本记录改链。
      if (e->is_initial_pending()) {
	e->set_dup_head_addr(new_dup_head);
      } else {
	// 将最终 dup 地址记入主头的事务增量。
	tm.get_mutable_extent(t, e)->cast<LogNode>()->set_dup_head_addr(new_dup_head);
      }
    }
    // 两条链的入口已协调完毕，返回上层决定是否更新 Onode。
    co_return;
  }

  // 小批量先连续处理主链键，避免每个键都重新解析 dup 地址。
  for (auto &[key, val] : kvs) {
    // 暂存 dup 键并跳过本轮主链写入。
    if (is_dup_log_key(key)) {
      dup_kvs[key] = val;
      continue;
    }
    // 保存写前根地址，用于识别单块溢出或分片引起的换头。
    laddr_t last_addr = log_root.addr;
    // 等待当前键完成后才能决定下一键写入哪个节点。
    co_await set_log_node_entry(key, val);
    // 仅主根变动时需要按新地址重新读取，原址副本由写前同步取得。
    if (last_addr != log_root.addr) {
      ext = co_await log_load_extent<LogNode>(
	t, log_root.addr, BEGIN_KEY, END_KEY);
      last_addr = log_root.addr;
    }
  }

  // 有暂存的 dup 键才切换到第二条链。
  if (!dup_kvs.empty()) {
    // 从最终主头读取 dup 地址并将共享写入目标改为 dup 头。
    laddr_t last_addr = ext->get_dup_head_addr();
    ext = co_await log_load_extent<LogNode>(t, last_addr, BEGIN_KEY, END_KEY);
    // 依次写入已分组的重复请求记录。
    for (auto &[key, val]: dup_kvs) {
      co_await set_log_node_entry(key, val);
      // 最后一键之后不再需要为下一轮刷新地址。
      if (&key != &dup_kvs.rbegin()->first) {
	// dup 换头不会改变主根地址，每次都要从主头读取当前入口。
	laddr_t current_addr = co_await get_dup_addr_from_root(t, log_root.addr);
	// 地址变化时同步节点引用和比较基准，避免继续写旧头。
	if (last_addr != current_addr) {
	  ext = co_await log_load_extent<LogNode>(t, current_addr, BEGIN_KEY, END_KEY);
	  last_addr = current_addr;
	}
      }
    }
  }
  co_return;
}

// 单键写入封装为一项批次，复用两链分派和旧值清理逻辑。
LogManager::omap_set_key_ret 
LogManager::omap_set_key(
  omap_root_t &log_root,
  Transaction &t,
  std::string key, ceph::bufferlist value)
{
  LOG_PREFIX(LogManager::omap_set_key);
  DEBUGT("enter k={}", t, key);
  // 调用方须已创建 LOG 根，单键入口不负责初始化。
  assert(log_root.get_type() == omap_type_t::LOG);

  // 以有序表持有输入，移交给批量协程直至写入结束。
  std::map<std::string, ceph::bufferlist> kvs;
  kvs.emplace(key, value);
  // 透传批量操作结果，提交仍由外层事务负责。
  co_return co_await omap_set_keys(log_root, t, std::move(kvs));
}

// 按原值的字节顺序分片并逐个向链头插入新节点。
LogManager::omap_set_key_ret
LogManager::_log_set_multi_block_key(omap_root_t &log_root,
  Transaction &t, LogNodeRef head,
  const std::string &key, const ceph::bufferlist &value)
{
  LOG_PREFIX(LogManager::_log_set_multi_block_key);
  DEBUGT("enter key={}", t, key);
  // 总长度和偏移均以字节计，每片都要另存一份键。
  size_t length = value.length();
  size_t max_val_length = head->get_max_val_length(key.size());
  // 空节点至少要能容纳一个值字节，循环才能前进。
  assert(max_val_length > 0);
  // 分片从一编号，零留给普通单块条目。
  uint16_t idx = 1;
  size_t offset = 0;
  LogNodeRef cur_extent = head;
  // 首片接到仍需保留的旧链，后续片接到刚写好的前一片。
  laddr_t link = co_await link_new_node_to(t, head);

  // 每轮消耗一段连续值字节，最后一片允许不足单片上限。
  while (offset < length) {
    size_t chunk_len = std::min(max_val_length, length - offset);
      ceph::bufferlist chunk;
    // 每片独占新节点的首槽，避免为既有节点编码分片追加增量。
    auto extent = co_await tm.alloc_non_data_extent<LogNode>(
      t, log_root.hint, LOG_NODE_BLOCK_SIZE
    ).handle_error_interruptible(
      // 分配错误按写入契约处理，未完成全部分片时不发布最终入口。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      omap_set_key_iertr::pass_further{}
    );
    assert(extent);
    // 按当前字节偏移和实际片长取出本片内容。
    chunk.substr_of(value, offset, chunk_len);
    DEBUGT("offset={}, chunk_len={}, idx={}, value length={}",
         t, offset, chunk_len, idx, value.length());
    // 记录相同键名和递增序号，读取时可逆向追到第一片。
    extent->append_multi_block_kv(t, key, chunk, idx);
    // 先接回前一片，再让下一片以本节点为前驱。
    extent->set_prev_addr(link);
    link = extent->get_laddr();
    // 保留最终节点引用，按已写字节数推进输入位置。
    cur_extent = extent;
    offset += chunk_len;
    idx++;
  }
  // 全部分片写好后，最高序号所在节点成为所选链的新头。
  if (!is_dup_log_key(key)) {
    // 主链分片直接更新根，继承旧主头记录的 dup 入口。
    log_root.update(cur_extent->get_laddr(), log_root.depth,
      log_root.hint, log_root.type);
    cur_extent->set_dup_head_addr(head->get_dup_head_addr());
  } else {
    // dup 分片只需改写主头内的跨链地址。
    auto ext = co_await log_load_extent<LogNode>(
      t, log_root.addr, BEGIN_KEY, END_KEY);
    // 取得主头可写版本后记录最后一片的逻辑地址。
    auto mut = tm.get_mutable_extent(t, ext)->cast<LogNode>();
    mut->set_dup_head_addr(cur_extent->get_laddr());
  }
  co_return;
}

// 写入能装入单个节点的条目，按当前头的容量决定是否换头。
LogManager::omap_set_key_ret
LogManager::_log_set_key(omap_root_t &log_root,
  Transaction &t, LogNodeRef head,
  const std::string &key, const ceph::bufferlist &value)
{
  LOG_PREFIX(LogManager::_log_set_key);
  DEBUGT("enter key={}", t, key);
  assert(head);
  // 字节和位图槽位都充足时沿用原地址。
  if (!head->expect_overflow(key.size(), value.length())) {
    // 由缓存选择本事务可写版本，避免直接修改共享的已提交内容。
    auto mut = tm.get_mutable_extent(t, head)->cast<LogNode>();
    // 追加完成即可返回，两个入口均保持不变。
    mut->append_kv(t, key, value);
    co_return;
  }

  // 旧头放不下时按根提示为同一条链分配一个新节点。
  auto extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, log_root.hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    // 空间不足视作异常断言，其余允许的错误交给调用方。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    omap_set_key_iertr::pass_further{}
  );
  assert(extent);
  // 根据键前缀选择更新主根还是主头中的 dup 地址。
  if (!is_dup_log_key(key)) {
    // Normal log key:
    // Advance the log_root to the new head extent.
    // Preserve the existing dup head by inheriting it from the previous head.
    // 主链换头保留原根元数据，只替换逻辑地址。
    log_root.update(extent->get_laddr(), log_root.depth,
      log_root.hint, log_root.type);
    // 主头必须已有有效的 dup 入口，换头不能丢失该链。
    assert(head->get_dup_head_addr() != L_ADDR_NULL);
    extent->set_dup_head_addr(head->get_dup_head_addr());
  } else {
    // Dup log key:
    // Update the dup head pointer in the current log head
    //   to point to the newly created dup extent.
    // dup 换头时重新定位主头，不能把 dup 地址写进 Onode 根。
    auto ext = co_await log_load_extent<LogNode>(
      t, log_root.addr, BEGIN_KEY, END_KEY);
    // 通过主头的事务副本保存新 dup 入口。
    auto mut = tm.get_mutable_extent(t, ext)->cast<LogNode>();
    mut->set_dup_head_addr(extent->get_laddr());
  }
  // 新节点首项写完后，再按旧头是否为空确定同链前驱。
  extent->append_kv(t, key, value);
  // 等待可能发生的旧头移除，成功后才结束本次改链。
  extent->set_prev_addr(co_await link_new_node_to(t, head));
  co_return;
}

std::ostream &LogNode::print_detail_l(std::ostream &out) const
{
  laddr_t l = this->get_prev_addr();
  out << ", prev=" << l
      << ", num=" << this->get_size()
      << ", used_space=" << this->use_space()
      << ", capacity=" << this->get_capacity()
      << ", last_pos=" << this->get_last_pos()
      << ", first_key=" << this->iter_cbegin().get_key()
      << ", last_key=" << this->get_last_key();
  if (has_laddr()) {
    out << ", begin=" << get_begin()
	<< ", end=" << get_end();
  }
  return out;
}

// 统一从事务逻辑地址装入日志节点，并限制可接受的映射类型。
template <typename T>
requires std::is_same_v<LogNode, T>
LogManager::log_load_extent_iertr::future<TCachedExtentRef<T>> 
LogManager::log_load_extent(
  Transaction &t,
  laddr_t laddr,
  std::string begin,
  std::string end)
{
  LOG_PREFIX(LogManager::log_load_extent);
  DEBUGT("laddr={}", t, laddr);
  // 装入范围不得超过日志节点的上界哨兵。
  assert(end <= END_KEY);
  auto size = LOG_NODE_BLOCK_SIZE;
  // 按固定块长请求事务可见版本，范围字符串随初始化回调保留。
  auto maybe_indirect_extent = co_await tm.read_extent<T>(t, laddr, size,
    [begin=std::move(begin), end=std::move(end)](T &extent) mutable {
      // 只允许在节点首次交给用户前设置范围，避免覆盖已有视图。
      assert(!extent.is_seen_by_users());
      extent.init_range(std::move(begin), std::move(end));
    }
  ).handle_error_interruptible(
    // 将基础错误传出，其余未约定错误触发断言。
    log_load_extent_iertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error in log_load_extent" )
  );

  // 日志节点要求直接且非克隆的映射，才能直接移交区间引用。
  assert(!maybe_indirect_extent.is_indirect());
  assert(!maybe_indirect_extent.is_clone);
  co_return std::move(maybe_indirect_extent.extent);
}

// 根据键前缀选择唯一的点查起点。
LogManager::omap_get_value_ret
LogManager::omap_get_value(
  const omap_root_t &log_root, Transaction &t, std::string key)
{
  LOG_PREFIX(LogManager::omap_get_value);
  DEBUGT("key={}", t, key);
  // 只有 LOG 类型的根地址能按主链节点解释。
  assert(log_root.get_type() == omap_type_t::LOG);
  // 普通元数据和版本记录都从主链最新节点开始。
  if (!is_dup_log_key(key)) {
    co_return co_await find_kv(t, log_root.addr, key);
  }
  // dup 键先经主头间接定位，不遍历主链的旧节点。
  co_return co_await find_kv(t, 
    co_await get_dup_addr_from_root(t, log_root.addr), key);
}

// 把两条链的范围结果汇总为按键排序的返回表。
LogManager::omap_list_ret
LogManager::omap_list(
  const omap_root_t &log_root,
  Transaction &t,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  OMapManager::omap_list_config_t config)
{
  LOG_PREFIX(LogManager::omap_list);
  DEBUGT("first={}, last={}", t, first, last);
  // 根类型决定读取布局，这里只处理 LOG 链。
  assert(log_root.get_type() == omap_type_t::LOG);
  std::map<std::string, bufferlist> kvs;
  // 先收集主链中的日志和普通元数据。
  co_await find_kvs(t, log_root.addr, first, last, kvs);
  // for dup list
  // 再按相同边界收集 dup 链，复用同一个结果表。
  co_await find_kvs(t,
    co_await get_dup_addr_from_root(t, log_root.addr), first, last, kvs);
  // 当前实现未按 config 分页，完成标志初始化为假后没有再修改。
  auto ret = omap_list_bare_ret(false, {});
  auto &[complete, result] = ret;
  // 将两链汇总结果交给调用方，标志仍保留初值。
  result.insert(kvs.begin(), kvs.end());
  co_return std::move(ret);
}

// 从给定节点沿前驱递归列举，结果表贯穿整条链。
LogManager::omap_list_iertr::future<>
LogManager::find_kvs(Transaction &t, laddr_t dst,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs)
{
  LOG_PREFIX(LogManager::find_kvs);
  DEBUGT("first={}, last={}, dst={}", t, first, last, dst);
  // 空逻辑地址表示已越过最旧节点，保留此前收集的结果。
  if (dst == L_ADDR_NULL) {
    co_return;
  }
  // 等待当前节点可读后再检查分片标志。
  auto extent = co_await log_load_extent<LogNode>(
    t, dst, BEGIN_KEY, END_KEY);
  // 返回空引用时结束此链，读取错误仍由等待路径传递。
  if (extent == nullptr) {
    co_return;
  }
  // 首项为存活分片时由专门路径接管本节点和后续遍历。
  if (extent->has_multi_block_kv()) {
    co_await find_multi_block_kvs(t, extent, first, last, kvs);
    co_return;
  }
  // 普通节点先筛选存活条目，再继续向旧节点收集。
  extent->list(first, last, kvs);
  // 跨节点共享结果表，链尾返回后本层无需再合并。
  co_await find_kvs(t, extent->get_prev_addr(), first, last, kvs);
  co_return;
}

// 列举分片节点时同样收集其后可能存在的普通条目。
LogManager::omap_list_iertr::future<>
LogManager::find_multi_block_kvs(Transaction &t, LogNodeRef extent,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs)
{
  LOG_PREFIX(LogManager::find_multi_block_kvs);
  DEBUGT("first={}, last={}, dst={}", t, first, last, extent->get_laddr());
  // 节点内的分片会前插到已收集的同键字节之前。
  extent->list(first, last, kvs);
  // 没有前驱时整条链已列举完毕。
  if (extent->get_prev_addr() == L_ADDR_NULL) {
    co_return;
  }
  // 读取较旧节点，决定下一步是否仍按分片节点遍历。
  auto prev_extent = co_await log_load_extent<LogNode>(
    t, extent->get_prev_addr(), BEGIN_KEY, END_KEY);
  // 连续分片节点复用已读引用，具体键名由节点列举时区分。
  if (prev_extent->has_multi_block_kv()) {
    co_await find_multi_block_kvs(t, prev_extent, first, last, kvs);
  } else {
    // 遇到普通节点后交回通用遍历，继续收集剩余旧键。
    co_await find_kvs(t, prev_extent->get_laddr(), first, last, kvs);
  }
  co_return;
}

// 优先查较新的节点，命中目标后停止跨节点搜索。
LogManager::omap_get_value_ret
LogManager::find_kv(Transaction &t, laddr_t dst, const std::string &key)
{
  LOG_PREFIX(LogManager::find_kv);
  DEBUGT("key={}, dst={}", t, key, dst);

  // 读取当前逻辑地址对应的事务版本。
  auto extent = co_await log_load_extent<LogNode>(
    t, dst, BEGIN_KEY, END_KEY);
  // 空引用以未命中返回，区别于存在但值为空的条目。
  if (extent == nullptr) {
    co_return std::nullopt;
  }
  // 首槽必须是目标键的存活分片，才可进入递归拼接。
  if (extent->has_multi_block_kv(key)) {
    bufferlist buf;
    // 等所有较早分片按序追加完成后再交出完整值。
    co_await find_multi_block_kv(t, key, extent, buf);
    co_return std::move(buf);
  }

  // 普通点查只检查当前节点未标删的条目。
  auto e = co_await extent->get_value(key);
  // 当前节点缺失才需要判断是否还有旧节点。
  if (e == std::nullopt) {
    // 到链尾仍未找到时返回空可选值，上层可转换成无数据错误。
    if(extent->get_prev_addr() == L_ADDR_NULL) {
      co_return std::nullopt;
    }
    // 非尾节点继续沿同链前驱寻找，直接传回递归结果。
    auto ret = co_await find_kv(t, extent->get_prev_addr(), key);
    co_return ret;
  }
  // 本节点已命中，无需再检查更旧版本。
  co_return std::move(e);
}

// 先沿前驱找到第一片，再在递归返回时按原顺序拼接。
LogManager::omap_get_value_iertr::future<>
LogManager::find_multi_block_kv(Transaction &t, const std::string &key,
  LogNodeRef extent, bufferlist &buf)
{
  LOG_PREFIX(LogManager::find_multi_block_kv);
  DEBUGT("key={}, dst={}", t, key, extent->get_laddr());
  // 保留当前片的值跨越后续读取，分片判断已保证键应存在。
  auto e = co_await extent->get_value(key);
  assert(e);
  // 编号一是原值开头，到此终止回溯。
  if (extent->is_first_multi_block(key)) {
    buf.append(*e);
    co_return;
  } 
  // 其余分片必须有较早的节点可读。
  assert(extent->get_prev_addr() != L_ADDR_NULL);
  auto prev_extent = co_await log_load_extent<LogNode>(
    t, extent->get_prev_addr(), BEGIN_KEY, END_KEY);
  // 前驱须以同一个键的有效分片开头，才能继续拼接。
  if (prev_extent->has_multi_block_kv(key)) {
    co_await find_multi_block_kv(t, key, prev_extent, buf);
  } else {
    // 分片链断裂违反布局约束，不能把残缺值当作未命中。
    assert(0 == "impossible");
  }
  assert(e);
  // 较低编号都已放入缓冲区，此时才追加本片。
  buf.append(*e);
  co_return;
}

// 删除后按是否存在较新邻居选择重置链头或摘除内部节点。
LogManager::omap_rm_key_ret
LogManager::remove_node(Transaction &t, LogNodeRef mut, LogNodeRef next)
{
  LOG_PREFIX(LogManager::remove_node);
  // 没有较新邻居表示外部入口仍指向此节点，必须保留地址。
  if (next == nullptr) {
    // This is the head, so just reinitialize the LogNode.
    // A LogNode for the pg log should preserve the dup head.
    // 重置会清空两条链接，先保存同链前驱和可能存在的 dup 入口。
    laddr_t prev_addr = mut->get_prev_addr();
    laddr_t dup_head_addr = mut->get_dup_head_addr();
    // 清除槽位和删除状态，再按原值恢复两条链接。
    mut->set_init_vars();
    mut->set_prev_addr(prev_addr);
    mut->set_dup_head_addr(dup_head_addr);
    // 原地址仍可用于下一次追加，无需移除映射。
    co_return;
  }
  assert(mut);
  DEBUGT("mut={}, next={}", t, *mut, *next);
  // 内部节点被摘除后，较新邻居应指向此处保存的旧前驱。
  laddr_t prev_addr = mut->get_prev_addr();
  // 在事务中减少映射引用，等成功后才修改较新邻居。
  co_await tm.remove(t, mut->get_laddr()
  ).handle_error_interruptible(
    // 约定内的错误继续向上传递，失败时不执行后续改链。
    omap_rm_key_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in remove_node")
  );
  // 获取较新节点的可写版本，让旁路链接随事务提交。
  auto mut_next = tm.get_mutable_extent(t, next)->template cast<LogNode>();
  assert(mut_next);
  // 新前驱也可能为空，此时较新节点成为链尾。
  mut_next->set_prev_addr(prev_addr);
  co_return;
}

// 单键删除遇到分片时继续向旧节点查找，单块命中则结束。
LogManager::omap_rm_key_ret
LogManager::remove_kv(Transaction &t, laddr_t dst, const std::string &key, LogNodeRef next)
{
  LOG_PREFIX(LogManager::remove_kv);
  DEBUGT("key={}, dst={}", t, key, dst);

  // 到达空地址表示没有更多副本，删除缺失键也成功。
  if (dst == L_ADDR_NULL) {
    co_return;
  }
  // 装入当前节点，next 保留指向它的较新邻居。
  auto extent = co_await log_load_extent<LogNode>(
    t, dst, BEGIN_KEY, END_KEY);
  // 空引用直接结束，不尝试修改位图。
  if (extent == nullptr) {
    co_return;
  }

  // 先识别同名分片，避免按单块命中提前结束。
  if (extent->has_multi_block_kv(key)) {
    // 在事务可写版本中标记本节点的同名槽位。
    auto mut = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
    mut->remove_entry(key);
    // The node of the last chunk can hold more entries, appended after it.
    // 最后一片之后可能还有普通条目，只有全部失效才可清理节点。
    if (mut->is_removable()) {
      // 清空头部或摘除内部节点，等待链接更新完成。
      co_await remove_node(t, mut, next);
      // 内部节点已被绕过且还有前驱时，须重新取得较新邻居的最新版本。
      if (next != nullptr && mut->get_prev_addr() != L_ADDR_NULL) {
	mut = co_await log_load_extent<LogNode>(
	  t, next->get_laddr(), BEGIN_KEY, END_KEY);
      }
    }
    // 从保留节点的前驱继续删除，不以分片编号一作为查删终点。
    co_await remove_kv(t, mut->get_prev_addr(), key, mut);
    co_return;
  }

  // 只需判断键是否存活，选择节点的 SHALLOW 取值路径。
  auto e = co_await extent->get_value(key, LogNode::copy_t::SHALLOW);
  // 未命中时保持当前节点作为下一层的较新邻居。
  if (e == std::nullopt) {
    // 最旧节点也未命中，按删除成功返回。
    if(extent->get_prev_addr() == L_ADDR_NULL) {
      co_return;
    }
    // 递归查找下一节点，供命中时修正当前节点的链接。
    co_await remove_kv(t, extent->get_prev_addr(), key, extent);
    co_return;
  }

  // 单块值已命中，取得可写副本后标记同名项。
  auto mut = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
  mut->remove_entry(key);
  // 若不再有存活项则清理节点，单块命中后不继续回溯。
  if (mut->is_removable()) {
    co_await remove_node(t, mut, next);
  }
  co_return;
}

// 沿一条链迭代匹配离散键，把分片键留给逐键删除。
LogManager::omap_rm_key_ret
LogManager::remove_kv_set(
  Transaction &t,
  laddr_t dst,
  pending_keys_t &keys,
  std::vector<std::string> &multi_block_keys,
  LogNodeRef next)
{
  LOG_PREFIX(LogManager::remove_kv_set);
  DEBUGT("key size={}, dst={}", t, keys.size(), dst);

  // Iterative rather than recursive: the chain can hold a hundred nodes or
  // more, and there is nothing to do on the way back up.
  // 每轮复用视图数组，只临时借用当前节点里的普通键。
  std::vector<std::string_view> found;
  // 到链尾或所有待查键都已命中时结束，缺失键不报错。
  while (dst != L_ADDR_NULL && !keys.empty()) {
    // 每轮只装入当前目标节点，匹配前不申请写副本。
    auto extent = co_await log_load_extent<LogNode>(
      t, dst, BEGIN_KEY, END_KEY);
    // 无节点可读时保留已归类的结果并返回。
    if (extent == nullptr) {
      co_return;
    }
    // 保存原前驱，避免摘链或重置后丢失下一轮地址。
    laddr_t prev_addr = extent->get_prev_addr();

    // One pass over the node answers the lookup for every key still pending.
    // found holds views into the node's buffer, which extent keeps alive;
    // removing an entry only flips bits in the deletion bitmap, so they stay
    // valid while we act on them below.
    //
    // The node of a value's last chunk can also hold plain entries, such as
    // _fastinfo: a chunk key goes to remove_kv(), a plain key is removed here.
    // 清除上一节点的借用视图，保留数组容量。
    found.clear();
    // 只检查存活槽位，以免旧删除标记抢先消耗待查键。
    extent->for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
      auto key = ent.get_key_view();
      // 首次命中才从待查集合划掉，重复分片不重复登记。
      if (keys.take(key)) {
	// 跨块键复制键名交给调用方，节点释放后仍能重新查删。
	if (ent.get_chunk_idx() >= 1) {
	  multi_block_keys.emplace_back(key);
	} else {
	  // 普通键只需在本轮使用，可直接保存视图。
	  found.push_back(key);
	}
      }
      // 最后一个待查键命中后无需继续扫描当前节点。
      return keys.empty();
    });
    // 默认保留原节点作为下一轮较新邻居。
    LogNodeRef p = extent;
    // 只有实际命中单块键时才创建可写版本。
    if (!found.empty()) {
      auto mut = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
      // 多个命中共用同一副本，逐键更新删除位。
      for (const auto &key : found) {
	// Non-log keys are never duplicated across the chain, so the entry
	// removed here is the only one - which is why take() above could
	// strike the key off before we got here.
	mut->remove_entry(key);
      }
      DEBUGT("removed {} keys from {}, {} remaining",
	t, found.size(), *mut, keys.size());
      // 后续改链必须基于已标删的版本。
      p = mut;
      // 所有项都失效时才重置或摘除这个节点。
      if (mut->is_removable()) {
	co_await remove_node(t, mut, next);
	// 摘除内部节点后，重新取回刚修改过链接的较新邻居。
	if (next != nullptr) {
	  p = co_await log_load_extent<LogNode>(
	    t, next->get_laddr(), BEGIN_KEY, END_KEY);
	}
      }
    }
    // 保存实际仍在链上的邻居，下一轮前往原先记录的前驱。
    next = p;
    dst = prev_addr;
  }
  co_return;
}

// 按键区间逐节点删除，利用日志键的顺序跳过范围外节点。
LogManager::omap_rm_key_ret
LogManager::remove_kvs(Transaction &t, laddr_t dst,
  std::optional<std::string> first, 
  std::optional<std::string> last,
  LogNodeRef next)
{
  LOG_PREFIX(LogManager::remove_kvs);
  DEBUGT("first={}, last={}, dst={}", t, first, last, dst);
      
  // 空地址或缺失下界均直接结束，传入空字符串下界则仍会继续。
  if (dst == L_ADDR_NULL || first == std::nullopt) {
    co_return;
  }

  // 在当前事务中装入节点，先判断范围再申请可写副本。
  auto extent = co_await log_load_extent<LogNode>(
    t, dst, BEGIN_KEY, END_KEY);
  // 无节点时结束该链的区间扫描。
  if (extent == nullptr) {
    co_return;
  }
  // 保留原参数供递归使用，本轮单独规范化上界。
  auto l = last;
  // 空字符串上界转成缺省值，后续预查按无上界处理。
  if (l && (*l).empty()) {
    l = std::nullopt;
  }

  // 摘除当前节点前保存下一步要访问的逻辑地址。
  laddr_t prev_addr = extent->get_prev_addr();

  // 仅日志形态的下界启用按时间顺序剪枝。
  if (is_log_key(*first)) {
    // skip to search due to out of range
    // 最小存活日志键尚大于上界时跳过当前节点，仍需向旧链查找。
    if (l != std::nullopt && extent->log_has_larger_than(*last)) {
      co_await remove_kvs(t, prev_addr, first, last, extent);
      co_return;
    }
    // If time-seris log, we don't need traversal anymore
    // 若日志键全低于下界，按有序假设更旧节点也无需访问。
    if (*first != std::string() && extent->log_less_than(*first)) {
      co_return;
    }
  }

  // 按物理键预查交集，避免为没有匹配项的节点创建可写副本。
  LogNode::range_t r = extent->has_between(first, l);
  // 当前节点默认作为下一次递归的较新邻居。
  LogNodeRef p = extent;
  // 物理槽位有命中才在事务副本上标记删除。
  if (r == LogNode::range_t::HAS_BETWEEN) {
    auto mut = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
    assert(mut);
    // 此处传入规范化上界，但 remove_entries 会直接解引用它，缺省时存在风险。
    auto ret = mut->remove_entries(first, l);
    // 断言仅检查返回的可选值是否有值。
    assert(ret);
    DEBUGT("remove {}, extent's last key of deleted entries={}",
      t, *extent, extent->get_last_key());
    // 保留修改后的节点，以便递归删除时继续更新它的前驱。
    p = mut;
    // 位图覆盖所有物理项后才允许重置或摘链。
    if (mut->is_removable()) {
      co_await remove_node(t, mut, next);
      // 内部节点被移除后要从事务重新取得已改链的较新邻居。
      if (next != nullptr) {
	p = co_await log_load_extent<LogNode>(
	  t, next->get_laddr(), BEGIN_KEY, END_KEY);
      }
    }
  }
  // 带着仍在链上的邻居和原边界继续处理更旧的节点。
  co_await remove_kvs(t, prev_addr, first, last, p);
  co_return;
}

// 单键删除只需访问按前缀选中的一条链。
LogManager::omap_rm_key_ret 
LogManager::omap_rm_key(
  omap_root_t &log_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(LogManager::omap_rm_key);
  DEBUGT("key={}", t, key);
  // 根须使用日志布局，首次调用没有较新邻居。
  assert(log_root.get_type() == omap_type_t::LOG);
  // 非 dup 键从主头开始查删。
  if (!is_dup_log_key(key)) {
    co_await remove_kv(t, log_root.addr, key, nullptr);
  } else {
    // dup 键先解析独立链头，再按同样规则删除。
    co_await remove_kv(t, 
      co_await get_dup_addr_from_root(t, log_root.addr), key, nullptr);
  }
  co_return;
}

// 在固定宽度字符串的数字位上做十进制加法，非数字位保持原样。
static inline bool add_decimal_string(std::string& s, size_t add)
{
  size_t carry = add;
  // 从低位向高位逐位消耗加数和进位，进位清零即可停止。
  for (int i = (int)s.size() - 1; i >= 0 && carry > 0; --i) {
    char c = s[i];
    // 跳过前缀等非数字字符，不消耗当前进位。
    if (c < '0' || c > '9')
      continue;
    // 当前位只加剩余加数的个位，再把溢出的十位并到高位。
    int sum = (c - '0') + (int)(carry % 10);
    carry /= 10;
    s[i] = char('0' + (sum % 10));
    carry += (size_t)(sum / 10);
  }
  // 仍有进位表示原宽度不足，不能据此推断连续区间。
  return carry == 0;
}

// 以非空有序集合的端点和键数估算连续性，不逐个验证相邻键。
bool is_continuous_fixed_width(const std::set<std::string>& keys)
{
  // 首尾取自字典序，依赖调用方使用定宽格式。
  const auto& first = *keys.begin();
  const auto& last  = *keys.rbegin();

  auto dot1 = first.find('.');
  auto dot2 = last.find('.');
  // 任一端点缺少分隔点时退回精确集合删除。
  if (dot1 == std::string::npos || dot2 == std::string::npos) return false;

  // 从首键序号加上键数减一，得到连续情况下应有的末序号。
  std::string seq = first.substr(dot1 + 1);
  // 序号超出原宽度时不采用区间路径。
  if (!add_decimal_string(seq, keys.size() - 1)) return false;

  // 末序号吻合后才检查纪元部分。
  if (seq == last.substr(dot2 + 1)) {
    // First we check equality (same epoch),
    // then we increment it by 1 to check the rollover case.
    std::string_view before_dot2 = std::string_view(last).substr(0, dot2);
    std::string before_dot1 = first.substr(0, dot1);
    // 同一纪元可直接接受端点推断。
    if (before_dot1 == before_dot2) {
      return true;
    }
    // 也允许末键纪元递增一次，进位溢出则拒绝。
    if (!add_decimal_string(before_dot1, 1)) return false;
    // 只接受恰好相邻的纪元前缀。
    if (before_dot1 == before_dot2) {
      return true;
    }
  }
  // 端点不符合这两种关系时仍逐键匹配。
  return false;
}

// 将一批删除请求按所属链拆开，各自选择范围或集合扫描。
LogManager::omap_rm_keys_ret
LogManager::omap_rm_keys(
  omap_root_t& log_root,
  Transaction& t,
  std::set<std::string> keys)
{
  LOG_PREFIX(LogManager::omap_rm_keys);
  DEBUGT("key size={}", t, keys.size());
  // 输入根必须能解析主链和 dup 链的公共入口。
  assert(log_root.get_type() == omap_type_t::LOG);

  // 以字典序中紧跟下划线的反引号划定 dup_ 前缀的右开边界。
  std::set<std::string> dup_keys;
  auto begin = keys.lower_bound("dup_");
  auto end   = keys.lower_bound("dup`");
  // 逐个转移有序集合节点，先推进迭代器再摘出当前位置。
  while (begin != end) {
    auto nh = keys.extract(begin++);
    // 复用键的存储，主集合最终只留下非 dup 键。
    dup_keys.insert(std::move(nh));
  }

  // Deletion of pg_log_entry_t entries is performed by omap_rm_keys using a set.
  // For example, omap_rm_keys might be called with a set containing
  // pg_log_entry_t entries ranging from 0011.0001 to 0011.0010.
  // In this case, calling omap_rm_key individually for each entry is inefficient,
  // because each call triggers a traversal of the entire list.
  // 对每组键使用其对应链头，首次查删没有较新邻居。
  auto remove_key_set = [&](auto& key_set, laddr_t addr) -> omap_rm_key_ret {
    // 空组无需访问首尾键，也不启动链扫描。
    if (key_set.empty())
      co_return;

    // 依据端点和数量推断能否用一个闭区间覆盖本组。
    bool continuous = is_continuous_fixed_width(key_set);
    // 推断连续时直接删除首尾之间的所有键。
    if (continuous) {
      // fast path
      // 两端都来自待删集合，末键也在删除范围内。
      co_await remove_kvs(
	t, addr,
	*key_set.begin(),
	*key_set.rbegin(),
	nullptr);
    } else {
      // Not a range, but still only one traversal: remove_kv_set() matches
      // the whole set as it walks the chain.
      // 离散集合借用原键字符串，在本协程等待期间保持有效。
      pending_keys_t pending(
	std::vector<std::string_view>(key_set.begin(), key_set.end()));
      std::vector<std::string> multi_block_keys;
      // 一轮扫描删除单块键并收集分片键。
      co_await remove_kv_set(t, addr, pending, multi_block_keys, nullptr);
      // 每个分片键从链头重走，确保相关节点均被处理。
      for (auto& p : multi_block_keys) {
	co_await remove_kv(t, addr, p, nullptr);
      }
    }
  };
  // 先完成主链删除，主头即使清空也保留原地址。
  co_await remove_key_set(keys, log_root.addr);
  // 从当前主头重新解析 dup 地址，再处理另一组键。
  co_await remove_key_set(dup_keys,
    co_await get_dup_addr_from_root(t, log_root.addr));
  co_return;
}

// 显式范围删除把相同边界分别交给两条链。
LogManager::omap_rm_key_range_ret 
LogManager::omap_rm_key_range(
  omap_root_t &log_root,
  Transaction &t,
  const std::string &first,
  const std::string &last)
{
  LOG_PREFIX(LogManager::omap_rm_key_range);
  DEBUGT("first={}, last={}", t, first, last);
  // 只按 LOG 布局遍历，两个入口都从主根解析。
  assert(log_root.get_type() == omap_type_t::LOG);
  // 主链先处理普通元数据和日志条目。
  co_await remove_kvs(t, log_root.addr, first, last, nullptr);
  // for dup list
  // 主链处理结束后经保留的主头找到 dup 链。
  co_await remove_kvs(t, 
    co_await get_dup_addr_from_root(t, log_root.addr),
    first, last, nullptr);
  co_return;
}

// 清空操作先调用两链范围删除，再依次移除两个头映射并置空根。
LogManager::omap_clear_ret
LogManager::omap_clear(omap_root_t &root, Transaction &t)
{
  LOG_PREFIX(LogManager::omap_clear);
  DEBUGT("enter", t);
  // 传入的根必须属于日志链，后续仍需通过它解析 dup 头。
  assert(root.get_type() == omap_type_t::LOG);
  // 这里传的是无值下界，remove_kvs 会早退，未沿主链遍历旧节点。
  co_await remove_kvs(t, root.addr,
    std::optional<std::string>(),
    std::optional<std::string>(std::nullopt), nullptr);
  // 解析 dup 头后也以无值下界调用，旧 dup 节点同样不会在此遍历。
  co_await remove_kvs(t, 
    co_await get_dup_addr_from_root(t, root.addr),
    std::optional<std::string>(),
    std::optional<std::string>(std::nullopt), nullptr);
  // 先减去 dup 头映射引用，此时仍可通过主头取得它的地址。
  co_await tm.remove(t, co_await get_dup_addr_from_root(t, root.addr)
  ).handle_error_interruptible(
    // 移除失败时传播约定错误，不继续移除主头。
    omap_clear_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in omap_clear")
  );
  // 再移除主根对应的逻辑映射，等待成功后才改写根描述。
  co_await tm.remove(t, root.get_location()
  ).handle_error_interruptible(
    // 意外错误触发断言，允许的错误由外层事务处理。
    omap_clear_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in omap_clear")
  );
  // 保留根类型，地址置空、深度归零并恢复固定的最小地址提示。
  root.update(
    L_ADDR_NULL,
    0,
    laddr_hint_t::create_as_fixed(L_ADDR_MIN),
    root.get_type());
  co_return;
}

// 先汇总两条链的结果，再按键序同步调用迭代回调。
LogManager::omap_iterate_ret 
LogManager::omap_iterate(
  const omap_root_t &log_root,
  Transaction &t,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(LogManager::omap_iterate);
  DEBUGT("start={}", t, start_from.seek_position);
  // 迭代使用 LOG 根，起点键复制到协程内供两次查询共用。
  assert(log_root.get_type() == omap_type_t::LOG);

  std::string s = start_from.seek_position;
  std::map<std::string, bufferlist> kvs;
  // 先按包含起点且无上界的范围收集主链。
  co_await find_kvs(t, log_root.addr, std::optional<std::string>(s),
    std::optional<std::string>(std::nullopt), kvs);
  // dup 链沿用相同下界，合入同一有序表。
  co_await find_kvs(t,
    co_await get_dup_addr_from_root(t, log_root.addr),
    std::optional<std::string>(s),
    std::optional<std::string>(std::nullopt), kvs);
  // 严格大于起点的语义通过删除恰好等于起点的结果实现。
  if (start_from.seek_type == ObjectStore::omap_iter_seek_t::UPPER_BOUND) {
    auto it = kvs.find(s);
    // 起点不存在时已有结果全部大于它，无需再跳过首项。
    if (it != kvs.end()) {
      kvs.erase(it);
    }
  }

  // if kvs is empty, the loop never runs and never sets ret
  // 空结果没有回调，默认返回继续迭代。
  auto ret = ObjectStore::omap_iter_ret_t::NEXT;
  // 有序表统一两链顺序，回调停止只能省去后续回调，读取已经完成。
  for (auto &[key, val] : kvs) {
    // 按实际长度构造临时字符串，保留值内嵌的零字节。
    std::string result(val.c_str(), val.length());
    // 同步接收本次回调决定，临时值只在本轮有效。
    ret = callback(key, result);
    // 收到停止信号后不再交付余下键。
    if (ret == ObjectStore::omap_iter_ret_t::STOP) {
      break;
    }
  }
  // 将最后一次回调的决定或空表默认值包装为就绪结果。
  co_return co_await omap_iterate_iertr::make_ready_future<
    ObjectStore::omap_iter_ret_t>(std::move(ret));
}


}
