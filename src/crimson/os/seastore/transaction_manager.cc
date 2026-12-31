// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "include/denc.h"
#include "include/intarith.h"

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/journal/circular_bounded_journal.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "crimson/os/seastore/omap_manager/log/log_node.h"

/*
 * TransactionManager logs
 *
 * levels:
 * - INFO: major initiation, closing operations
 * - DEBUG: major extent related operations, INFO details
 * - TRACE: DEBUG details
 * - seastore_t logs
 */
SET_SUBSYS(seastore_tm);

namespace crimson::os::seastore {

// 接管分片的存储组件，并把后台回收和前台提交接到同一事务管理器。
TransactionManager::TransactionManager(
  JournalRef _journal,
  CacheRef _cache,
  LBAManagerRef _lba_manager,
  ExtentPlacementManagerRef &&_epm,
  BackrefManagerRef&& _backref_manager,
  shard_stats_t& _shard_stats)
  : cache(std::move(_cache)),
    lba_manager(std::move(_lba_manager)),
    journal(std::move(_journal)),
    epm(std::move(_epm)),
    backref_manager(std::move(_backref_manager)),
    // 默认没有冷热索引，只有分层设备才从放置管理器借用。
    logical_bucket(nullptr),
    // 保存全区间校验配置，读子区间时据此决定是否扩大读取范围。
    full_extent_integrity_check(
      crimson::common::get_conf<bool>(
        "seastore_full_integrity_check")),
    shard_stats(_shard_stats)
{
  // 后台扫描、重写和提交都经此回调访问本分片的事务视图。
  epm->set_extent_callback(this);
  // 日志写入与完成阶段沿用提交者的排序流水线。
  journal->set_write_pipeline(&write_pipeline);
  // 有冷层时才需要按对象前缀跟踪热度。
  if (epm->has_cold_tier()) {
    logical_bucket = epm->get_logical_bucket();
    // 分层配置必须实际提供可用的逻辑桶。
    assert(support_logical_bucket());
  }
}

// 用一笔写事务建立各棵树的初始根，提交成功后关闭本次格式化会话。
TransactionManager::mkfs_ertr::future<> TransactionManager::mkfs()
{
  LOG_PREFIX(TransactionManager::mkfs);
  INFO("...");
  // 先挂载放置层，使日志初始化能够使用设备空间。
  return epm->mount(
  ).safe_then([this] {
    // 新建日志并取得首个可写序号。
    return journal->open_for_mkfs();
  }).safe_then([this](auto start_seq) {
    // 空日志从起点初始化脏尾，仅在维护反向引用时同时初始化分配尾。
    journal->get_trimmer().update_journal_tails(start_seq, start_seq);
    // 将写头放在同一位置，初始待清理跨度为零。
    journal->get_trimmer().set_journal_head(start_seq);
    // 开放写入后才为各棵树分配首批区间。
    return epm->open_for_write();
  }).safe_then([this, FNAME]() {
    // 格式化绕过客户端入口，需自行登记这笔在途写。
    ++(shard_stats.io_num);
    ++(shard_stats.pending_io_num);
    // For submit_transaction_direct()
    // 直接提交仍会在准备记录后把写请求转入下一阶段计数。
    ++(shard_stats.processing_inlock_io_num);
    ++(shard_stats.repeat_io_num);

    // 以写事务持有分片写权限，所有根共享一次提交结果。
    return with_transaction_intr(
      Transaction::src_t::MUTATE,
      "mkfs_tm",
      CACHE_HINT_TOUCH,
      [this, FNAME](auto& t)
    {
      // 先建立缓存内部状态，再创建承载各树入口的根块。
      cache->init();
      return cache->mkfs(t
      ).si_then([this, &t] {
        // 在同一根视图上初始化逻辑地址树。
        return lba_manager->mkfs(t);
      }).si_then([this, &t] {
        // 建立供物理地址反查使用的树根。
        return backref_manager->mkfs(t);
      }).si_then([this, &t] {
        // 分配根元数据块并把逻辑地址写回根块。
        return init_root_meta(t);
      }).si_then([this, FNAME, &t] {
        INFOT("submitting mkfs transaction", t);
        // 初始事务直接进入写入流程，跳过普通客户端的额度预留。
        return submit_transaction_direct(t);
      });
    }).handle_error(
      // 此写事务不接受冲突重试，出现重试信号即触发断言。
      crimson::ct_error::eagain::handle([] {
        ceph_assert(0 == "eagain impossible");
        return mkfs_ertr::now();
      }),
      // 其余声明过的错误向格式化调用方传播。
      mkfs_ertr::pass_further{}
    // 无论事务结果如何都撤销在途计数。
    ).finally([this] {
      assert(shard_stats.pending_io_num);
      --(shard_stats.pending_io_num);
      // XXX: it's wrong to assume no failure,
      // but failure leads to fatal error
      // 此处按已越过准备阶段扣账，早期致命失败没有独立的计数恢复路径。
      --(shard_stats.processing_postlock_io_num);
    });
  }).safe_then([this] {
    // 只有格式化链成功才顺序关闭，后续正常挂载会重新回放。
    return close();
  }).safe_then([FNAME] {
    INFO("done");
  });
}

// 从日志恢复缓存，再用有效映射重建空间占用，最后放行后台事务。
TransactionManager::mount_ertr::future<>
TransactionManager::mount()
{
  LOG_PREFIX(TransactionManager::mount);
  INFO("...");
  // 回放增量前先初始化接收它们的缓存。
  cache->init();
  // 设备挂载成功后才能从日志读取记录。
  return epm->mount(
  ).safe_then([this] {
    // 对日志交付的每条增量分别恢复其事务位置和修改时间。
    return journal->replay(
      [this](
	const auto &offsets,
	const auto &e,
	const journal_seq_t &dirty_tail,
	const journal_seq_t &alloc_tail,
	sea_time_point modify_time)
      {
	// 同一记录的增量共享写入起点，记录块基址另用于解析相对地址。
	auto start_seq = offsets.write_result.start_seq;
	// 缓存分别依据脏数据尾和分配尾筛选仍需应用的增量。
	return cache->replay_delta(
	  start_seq,
	  offsets.record_block_base,
	  e,
	  dirty_tail,
	  alloc_tail,
	  modify_time);
      });
  }).safe_then([this] {
    // 回放结束后取得续写位置，避免用新记录覆盖待恢复内容。
    return journal->open_for_mount();
  }).safe_then([this](auto start_seq) {
    // 让裁剪器从恢复出的写头计算日志跨度。
    journal->get_trimmer().set_journal_head(start_seq);
    // 挂载期间用弱事务遍历恢复结果，不参与普通写事务的互斥。
    return with_transaction_weak(
      "mount",
      CACHE_HINT_TOUCH,
      [this](auto &t)
    {
      // 校验回放进缓存的区间是否仍被当前树引用。
      return cache->init_cached_extents(t, [this](auto &t, auto &e) {
        // 反向索引节点由其所属树验证并接回缓存。
        if (is_backref_node(e->get_type())) {
          return backref_manager->init_cached_extent(t, e);
        } else {
          // 其余节点通过逻辑地址树确认有效性。
          return lba_manager->init_cached_extent(t, e);
        }
      }).si_then([this, &t] {
        // 先切换到空间扫描阶段，再逐条恢复分配状态。
        epm->start_scan_space();
        // 纯随机块布局且未强制维护反向索引时，直接扫描逻辑地址树恢复占用。
        if (can_drop_backref()) {
          return lba_manager->scan_mapped_space(
            t,
            [this](
              paddr_t paddr,
              extent_len_t len,
              extent_types_t type,
              laddr_t laddr) {
            // 空间记账需要设备绝对地址，不能保留记录内偏移。
            assert(paddr.is_absolute());
            // 同步恢复各类型区间数量和对应字节范围的占用。
            cache->update_tree_extents_num(type, 1);
            epm->mark_space_used(paddr, len);
            // 仅把非冷设备上的对象前缀放回热度队列。
            if (support_logical_bucket() &&
                !epm->is_cold_device(paddr.get_device_id())) {
              logical_bucket->move_to_top(laddr.get_object_prefix());
            }
          });
        } else {
          // 需要反向索引时，扫描结果还包含索引节点自身及释放记录。
          return backref_manager->scan_mapped_space(
            t,
            [this](
              paddr_t paddr,
              paddr_t backref_key,
              extent_len_t len,
              extent_types_t type,
              laddr_t laddr) {
            assert(paddr.is_absolute());
            // 反向树节点没有对象逻辑地址，另用树键定位。
            if (is_backref_node(type)) {
              assert(laddr == L_ADDR_NULL);
              assert(backref_key.is_absolute() || backref_key == P_ADDR_MIN);
              // 记录节点物理位置与键的关系，供后续回收反查。
              backref_manager->cache_new_backref_extent(
                paddr, backref_key, type);
              // 索引自身占用的空间也要计入已用范围。
              cache->update_tree_extents_num(type, 1);
              epm->mark_space_used(paddr, len);
            // 排除索引节点后，空逻辑地址表示撤销先前的占用。
            } else if (laddr == L_ADDR_NULL) {
              assert(backref_key == P_ADDR_NULL);
              // 同步抵消区间数和物理空间，避免恢复出已释放的数据。
              cache->update_tree_extents_num(type, -1);
              epm->mark_space_free(paddr, len);
            } else {
              // 普通有效映射由逻辑地址标识，不携带反向树节点键。
              assert(backref_key == P_ADDR_NULL);
              cache->update_tree_extents_num(type, 1);
              // 按物理起点和字节长度恢复占用。
              epm->mark_space_used(paddr, len);
              // 冷层数据不因挂载扫描而被提升为热对象。
              if (support_logical_bucket() &&
                !epm->is_cold_device(paddr.get_device_id())) {
                logical_bucket->move_to_top(laddr.get_object_prefix());
              }
            }
          });
        }
      });
    });
  }).safe_then([this] {
    // 完成整个空间扫描后才能开放新的分配。
    return epm->open_for_write();
  }).safe_then([FNAME, this] {
    // start_background() may run a background cycle right away (e.g.
    // trim_dirty rewriting replayed dirty extents, retiring their absent
    // shadow copies): the cache must be out of its boot mode by then.
    // 后台可能立即淘汰未加载的影子副本，必须先结束缓存启动状态。
    cache->boot_done();
    // 此后裁剪和回收可提交自己的事务。
    epm->start_background();
    INFO("done");
  }).handle_error(
    // 挂载接口允许的错误交给上层，未列出的错误触发断言。
    mount_ertr::pass_further{},
    crimson::ct_error::assert_all("unhandled error")
  );
}

// 先停用后台事务，再按缓存、日志和放置层的依赖顺序关闭。
TransactionManager::close_ertr::future<>
TransactionManager::close() {
  LOG_PREFIX(TransactionManager::close);
  INFO("...");
  // 等待后台循环退出，避免关闭期间再通过回调访问缓存。
  return epm->stop_background(
  ).then([this] {
    // 停止后台访问后清理缓存持有的区间。
    return cache->close();
  }).safe_then([this] {
    cache->dump_contents();
    // 缓存关闭成功后才结束日志写入。
    return journal->close();
  }).safe_then([this] {
    // 最后释放日志所依赖的放置层资源。
    return epm->close();
  }).safe_then([FNAME] {
    INFO("done");
    return seastar::now();
  });
}

// 按已加载节点减少直接映射引用，仅最后一个引用连同影子副本一起退役。
TransactionManager::ref_ret TransactionManager::remove(
  Transaction &t,
  LogicalChildNodeRef ref)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} ...", t, *ref);
  // 由节点找回本事务可见的直接游标。
  auto cursor = co_await lba_manager->get_cursor(t, *ref);
  assert(cursor->is_direct());
  // 游标即将移交给更新操作，先保存计数和退役所需的范围。
  extent_ref_count_t refcount = cursor->get_refcount();
  auto laddr = cursor->get_laddr();
  auto length = cursor->get_length();
  paddr_t shadow_addr = P_ADDR_NULL;
  // 物理影子地址可能存在，即使影子对象尚未加载。
  if (cursor->has_shadow_paddr()) {
    shadow_addr = cursor->get_shadow_paddr();
  }
  assert(refcount > 0);
  // 预先算出调用者应看到的剩余引用数。
  --refcount;
  // 由逻辑地址树应用减量并在归零时删除条目。
  co_await lba_manager->update_mapping_refcount(
    t, std::move(cursor), -1);
  // 仍有共享者时必须保留原区间和影子。
  if (refcount == 0) {
    LogicalChildNodeRef shadow;
    // 修改中的副本从前一实例取已关联的影子。
    if (ref->is_mutation_pending()) {
      auto &prior = static_cast<LogicalChildNode&>(*ref->get_prior_instance());
      shadow = prior.get_shadow();
    } else {
      // 其余状态直接使用当前节点的关联。
      shadow = ref->get_shadow();
    }
    // 把主区间放入本事务的退役集合，提交完成后再结算空间。
    cache->retire_extent(t, ref);
    // 只有映射记录了影子地址才有第二份空间需要退役。
    if (shadow_addr != P_ADDR_NULL) {
      // 已加载的影子可以直接随主区间退役。
      if (shadow) {
        cache->retire_extent(t, shadow);
      } else {
        auto laddr = ref->get_laddr();
        // 未加载时按地址和类型登记退役，无须读取整份数据。
        cache->retire_absent_extent_addr_by_type(
          t, laddr, shadow_addr, length, ref->get_type(),
          [ref, laddr](auto &extent) {
            auto lextent = extent.template cast<LogicalChildNode>();
            assert(extent.is_logical());
            assert(!lextent->has_laddr());
            assert(!extent.has_been_invalidated());
            // 为缓存创建的占位节点补齐逻辑身份并挂回主节点。
            lextent->set_laddr(laddr);
            extent.set_shadow_extent(true);
            ref->set_shadow(lextent);
          });
      }
    }
  }
  DEBUGT("removed {}~0x{:x} refcount={} -- {}",
	 t, laddr, length,
	 refcount, *ref);
  co_return refcount;
}

// 按逻辑地址删除一次引用，返回入口游标原计数减一。
TransactionManager::ref_ret TransactionManager::remove(
  Transaction &t,
  laddr_t offset)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} ...", t, offset);
  // 先取入口条目，间接条目的计数与底层共享计数可能不同。
  auto cursor = co_await lba_manager->get_cursor(t, offset);
  auto refcount = cursor->get_refcount();
  // 先验证入口还有引用，避免返回计数时出现无符号下溢。
  ceph_assert(refcount > 0);
  // 解析出实际承载数据的映射后再决定是否退役。
  auto mapping = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  // 等待树更新成功才返回计数。
  mapping = co_await _remove(t, std::move(mapping));
  co_return refcount - 1;
}

// 按现有映射删除引用，并向范围遍历者返回更新后的游标位置。
TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::remove(
  Transaction &t,
  LBAMapping mapping)
{
  // 此前的树修改可能已改变叶节点，先刷新映射。
  mapping = co_await mapping.refresh();
  mapping = co_await _remove(t, std::move(mapping));
  co_return mapping;
}

// 只拆除间接入口，保留底层直接引用供重映射接续使用。
TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::_remove_indirect_mapping_only(
  Transaction &t,
  LBAMapping mapping)
{
  assert(mapping.is_indirect());
  // 只向间接游标应用减量，避免连带释放共享数据。
  auto ret_cursor = co_await lba_manager->update_mapping_refcount(
    t, std::move(mapping.indirect_cursor), -1
  );
  // 把树更新返回的位置重新解析成可遍历映射。
  co_return co_await resolve_cursor_to_mapping(
    t,
    ret_cursor);
}

// 先根据最后引用判断缓存退役范围，再更新间接和直接条目。
TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::_remove(
  Transaction &t,
  LBAMapping mapping)
{
  LOG_PREFIX(TransactionManager::_remove);
  DEBUGT("{}", t, mapping);
  // 不完整的间接映射需要先找到其底层直接游标。
  mapping = co_await complete_mapping(t, mapping);

  // 零预留没有物理数据，共享区间也不能随本次删除退役。
  if (!mapping.is_zero_reserved() &&
      mapping.direct_cursor->get_refcount() == 1) {
    // 在树条目消失前取得子节点或可用于挂接占位节点的位置。
    auto maybe_mapped_extent = get_extent_if_linked(t, *(mapping.direct_cursor));
    // 已链接的子节点可能仍在读取，等其就绪再取影子。
    if (maybe_mapped_extent.has_child()) {
      DEBUGT("waiting for child fut for {}", t, mapping);
      auto extent = co_await maybe_mapped_extent.get_child_fut_as<
	LogicalChildNode
	>();
      ceph_assert(extent);
      LogicalChildNodeRef shadow;
      // 修改副本的原有影子关系保存在前一版本。
      if (extent->is_mutation_pending()) {
        auto &prior = static_cast<LogicalChildNode&>(
          *extent->get_prior_instance());
        shadow = prior.get_shadow();
      } else {
        shadow = extent->get_shadow();
      }
      // 先在本事务登记主区间退役。
      cache->retire_extent(t, extent);
      // 映射有影子地址才需清理第二份物理范围。
      if (mapping.has_shadow_val()) {
        // 命中影子对象时沿用已有缓存身份。
        if (shadow) {
          cache->retire_extent(t, shadow);
        } else {
          // 间接引用可能只覆盖一段，退役必须使用完整直接区间。
          auto laddr = mapping.get_intermediate_base();
          // 按底层长度登记未加载的影子。
          std::ignore = cache->retire_absent_extent_addr_by_type(
            t, laddr,
            mapping.get_shadow_val(),
            mapping.get_intermediate_length(),
            mapping.get_extent_type(),
            [extent, laddr](auto &ext) {
              auto lextent = ext.template cast<LogicalChildNode>();
              assert(ext.is_logical());
              assert(!lextent->has_laddr());
              assert(!ext.has_been_invalidated());
              // 初始化占位影子的地址和角色，使主节点能追踪它。
              lextent->set_laddr(laddr);
              ext.set_shadow_extent(true);
              extent->set_shadow(lextent);
            });
        }
      }
    } else {
      // 未链接时保留叶槽位置，供同步初始化回调建立父子关系。
      auto &child_pos = maybe_mapped_extent.get_child_pos();
      auto laddr = mapping.get_intermediate_base();
      // 按完整物理范围退役主区间并保留返回的节点引用。
      auto ext = cache->retire_absent_extent_addr_by_type(
	t, laddr,
	mapping.get_val(),
	mapping.get_intermediate_length(),
        mapping.get_extent_type(),
        [&child_pos, laddr](auto &extent) mutable {
          auto lextent = extent.template cast<LogicalChildNode>();
          assert(extent.is_logical());
          assert(!lextent->has_laddr());
          assert(!extent.has_been_invalidated());
          // 将新占位节点接回原槽，使其他视图仍能识别旧映射。
          child_pos.link_child(lextent.get());
          lextent->set_laddr(laddr);
        }
      )->template cast<LogicalChildNode>();
      // 主节点未命中也不能遗漏磁盘上的影子范围。
      if (mapping.has_shadow_val()) {
        std::ignore = cache->retire_absent_extent_addr_by_type(
          t, mapping.get_intermediate_base(),
          mapping.get_shadow_val(),
          mapping.get_intermediate_length(),
          mapping.get_extent_type(),
          [laddr, ext](auto &extent) {
            auto lextent = extent.template cast<LogicalChildNode>();
            assert(extent.is_logical());
            assert(!lextent->has_laddr());
            assert(!extent.has_been_invalidated());
            // 用同一逻辑基址把影子占位节点关联到主占位节点。
            lextent->set_laddr(laddr);
            extent.set_shadow_extent(true);
            ext->set_shadow(lextent);
          });
      }
    }
  }

  // 单独保存间接入口的后继，避免遍历跳到共享数据所在的地址段。
  LBACursorRef indirect_cursor;
  // 间接映射需要先移除入口自身。
  if (mapping.is_indirect()) {
    DEBUGT("removing indirect mapping {}~0x{:x} refcount={} -- offset={}",
	   t,
	   mapping.indirect_cursor->get_intermediate_key(),
	   mapping.indirect_cursor->get_length(),
	   mapping.indirect_cursor->get_refcount(),
	   mapping.indirect_cursor->get_laddr());
    // 间接入口只允许一个引用，共享数记录在直接条目上。
    ceph_assert(mapping.indirect_cursor->get_refcount() == 1);
    // 删除入口并取得树返回的下一位置。
    indirect_cursor = co_await lba_manager->update_mapping_refcount(
      t, mapping.indirect_cursor, -1);
    // 入口删除可能使直接游标所在叶发生变化。
    co_await mapping.direct_cursor->refresh();
    // 若后继恰为即将更新的直接条目，后续只采用直接更新的返回值。
    if (unlikely(indirect_cursor->get_key() ==
          mapping.direct_cursor->get_key())) {
      // indirect_cursor points to the same mapping as direct_cursor,
      // no need to keep it
      indirect_cursor.reset();
    }
  }

  DEBUGT("removing direct mapping {}~0x{:x} refcount={} -- offset={}",
	 t,
	 mapping.direct_cursor->get_paddr(),
	 mapping.direct_cursor->get_length(),
	 mapping.direct_cursor->get_refcount(),
	 mapping.direct_cursor->get_laddr());

  // 直接映射至少还包含当前要释放的引用。
  ceph_assert(mapping.direct_cursor->get_refcount() >= 1);

  // 无论入口类型如何，底层引用都只扣一次。
  LBACursorRef direct_cursor = co_await lba_manager->update_mapping_refcount(
    t, mapping.direct_cursor, -1);

  // 第二次树修改后重新验证保留的间接后继。
  if (indirect_cursor) {
    co_await indirect_cursor->refresh();
  }

  // 优先从原入口的后继继续遍历，否则采用直接更新返回的位置。
  auto ret = co_await resolve_cursor_to_mapping(
    t,
    indirect_cursor ? std::move(indirect_cursor) : std::move(direct_cursor)
  );
  DEBUGT("returning {}", t, ret);
  // 交给调用者的映射必须能在当前事务中查看。
  ceph_assert(ret.is_viewable());
  co_return ret;
}

// 游标解析沿用基础事务错误集，允许查树失败向上传递。
using resolve_cursor_to_mapping_iertr = base_iertr;
// 将单个入口恢复成直接映射、间接映射或遍历终点。
resolve_cursor_to_mapping_iertr::future<LBAMapping>
TransactionManager::resolve_cursor_to_mapping(
  Transaction &t,
  LBACursorRef cursor)
{
  LOG_PREFIX(TransactionManager::resolve_cursor_to_mapping);
  // 先同步到当前树版本再判断游标类型。
  co_await cursor->refresh();
  // 终点没有可追踪的目标，和直接条目一样只需包装一个游标。
  if (cursor->is_end() || !cursor->is_indirect()) {
    auto ret = co_await LBAMapping::create_direct(cursor).refresh();
    DEBUGT("{} -> {}", t, *cursor, ret);
    co_return ret;
  }

  // 间接入口只记录转向关系，数据校验值属于直接条目。
  assert(cursor->get_refcount() == EXTENT_DEFAULT_REF_COUNT);
  assert(cursor->get_checksum() == 0);

  // 用中间地址和入口长度查找覆盖该子范围的底层条目。
  auto direct_cursors = co_await lba_manager->get_cursors(
    t,
    cursor->get_intermediate_key(),
    cursor->get_length()
  );

  // 一个间接入口不能跨越多个直接区间。
  ceph_assert(direct_cursors.size() == 1);
  auto& direct_cursor = direct_cursors.front();
  [[maybe_unused]] auto intermediate_key = cursor->get_intermediate_key();
  // 禁止再次间接跳转，并要求直接区间完整包含请求范围。
  assert(!direct_cursor->is_indirect());
  assert(direct_cursor->get_laddr() <= intermediate_key);
  assert(direct_cursor->get_laddr() + direct_cursor->get_length()
	 >= intermediate_key + cursor->get_length());
  // 同时保留入口和底层游标，以便区分可见长度与实际存储长度。
  auto ret = co_await LBAMapping::create_indirect(
    std::move(direct_cursor),
    cursor).refresh();
  DEBUGT("{} -> {}", t, *cursor, ret);
  co_return ret;
}

// 在同一事务内按输入顺序删除多个地址并逐项返回剩余引用数。
TransactionManager::refs_ret TransactionManager::remove(
  Transaction &t,
  std::vector<laddr_t> offsets)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} offsets ...", t, offsets.size());
  // 让地址数组和结果数组都活到异步遍历结束。
  return seastar::do_with(std::move(offsets), std::vector<unsigned>(),
    [this, &t, FNAME](auto &&offsets, auto &refcnts) {
    // 依次修改同一棵树，后一项能看到前一项的引用变化。
    return trans_intr::do_for_each(offsets.begin(), offsets.end(),
      [this, &t, &refcnts](auto &laddr) {
      // 每个地址复用单项删除的映射解析和退役规则。
      return this->remove(t, laddr
      ).si_then([&refcnts](auto ref) {
        // 仅成功删除后追加计数，保持与输入下标对应。
        refcnts.push_back(ref);
        return ref_iertr::now();
      });
    }).si_then([&refcnts, &t, FNAME] {
      DEBUGT("removed {} offsets", t, refcnts.size());
      // 全部成功后将结果所有权交给调用者。
      return ref_iertr::make_ready_future<std::vector<unsigned>>(std::move(refcnts));
    });
  });
}

// 改变直接区间的逻辑归属，能复用原物理范围时不复制数据。
base_iertr::future<LogicalChildNodeRef>
TransactionManager::relocate_logical_extent(
  Transaction &t, LBAMapping mapping, laddr_t new_laddr)
{
  LOG_PREFIX(TransactionManager::relocate_logical_extent);
  SUBDEBUGT(seastore_tm, "relocate {}", t, mapping);
  // 这里只接受可见且有实际存储的直接映射。
  assert(!mapping.is_indirect());
  assert(!mapping.is_zero_reserved());
  assert(mapping.is_viewable());
  // 查询旧叶槽，区分未加载、已稳定和事务内新建的节点。
  auto v = get_extent_if_linked(t, *(mapping.direct_cursor));
  // 未加载时先为原地址建立退役记录。
  if (!v.has_child()) {
    auto &child_pos = v.get_child_pos();
    auto laddr = mapping.get_key();
    // 利用映射保存的类型和长度构造旧区间占位节点。
    auto extent = cache->retire_absent_extent_addr_by_type(
      t,
      laddr,
      mapping.get_val(),
      mapping.get_length(),
      mapping.get_extent_type(),
      [laddr, &child_pos](auto &extent) {
        auto lextent = extent.template cast<LogicalChildNode>();
        assert(extent.is_logical());
        assert(!lextent->has_laddr());
        assert(!extent.has_been_invalidated());
        // 在旧槽建立关联，使事务仍能辨认被替换的节点。
        child_pos.link_child(lextent.get());
        lextent->set_laddr(laddr);
      }
    )->cast<LogicalChildNode>();
    // 旧映射的影子也要随主区间更换逻辑身份。
    if (mapping.has_shadow_val()) {
      std::ignore = cache->retire_absent_extent_addr_by_type(
        t, laddr,
        mapping.get_shadow_val(),
        mapping.get_intermediate_length(),
        mapping.get_extent_type(),
        [extent, laddr](auto &ext) {
          auto lextent = ext.template cast<LogicalChildNode>();
          assert(ext.is_logical());
          assert(!lextent->has_laddr());
          assert(!ext.has_been_invalidated());
          // 影子占位节点共享旧逻辑地址，但不占用主节点的叶槽。
          lextent->set_laddr(laddr);
          ext.set_shadow_extent(true);
          extent->set_shadow(lextent);
        });
    }
  } else {
    // 等待已链接的子节点就绪再判断可否直接改址。
    auto extent = co_await v.get_child_fut_as<LogicalChildNode>();

    // 已稳定的干净节点仍代表旧地址，先登记退役再创建新视图。
    if (extent->is_stable_clean()) {
      cache->retire_extent(t, extent);
    } else {
      // A stable-dirty extent may hold un-flushed deltas -- callers must
      // relocate it via move_region()'s alloc-and-copy path instead.
      // 稳定脏块的最新内容还依赖增量，调用者须复制数据，不能只换逻辑键。
      assert(!extent->is_stable_dirty());
      //TODO: relocating logical extents doesn't support
      //      mutation pending extents yet.
      // 仅新分配或本事务引入的干净节点允许直接修改逻辑地址。
      assert(extent->is_initial_pending() || extent->is_exist_clean());
      extent->set_laddr(new_laddr);
      // 同步移动其影子，避免主副本分属不同逻辑范围。
      if (mapping.has_shadow_val()) {
        assert(extent->get_shadow());
        extent->get_shadow()->set_laddr(new_laddr);
      }
      // 已复用当前节点，无须再建重映射对象。
      co_return extent;
    }
  }
  // 保留完整物理范围，用新逻辑地址建立主节点。
  auto remapped_extent = cache->alloc_remapped_extent_by_type(
    t, mapping.get_extent_type(), new_laddr,
    mapping.get_val(), 0, mapping.get_length(), std::nullopt
  )->cast<LogicalChildNode>();
  // 影子按相同长度和新逻辑地址重新挂接。
  if (mapping.has_shadow_val()) {
    auto remapped_shadow = cache->alloc_remapped_extent_by_type(
      t, mapping.get_extent_type(), new_laddr,
      mapping.get_shadow_val(), 0, mapping.get_length(), std::nullopt
    )->cast<LogicalChildNode>();
    // 单独标明影子身份，防止把它当作第二个主节点。
    remapped_shadow->set_shadow_extent(true);
    remapped_extent->set_shadow(remapped_shadow);
  }
  co_return remapped_extent;
}

// 降层时把原冷层影子转作主区间，返回空引用表示本轮跳过。
base_iertr::future<LogicalChildNodeRef>
TransactionManager::relocate_shadow_extent(
  Transaction &t, LBAMapping mapping)
{
  LOG_PREFIX(TransactionManager::relocate_shadow_extent);
  SUBDEBUGT(seastore_tm, "relocate {}", t, mapping);
  // 仅降层事务可对有影子的有效直接映射执行此转换。
  assert(mapping.has_shadow_val());
  assert(!mapping.is_zero_reserved());
  assert(mapping.is_viewable());
  assert(!mapping.is_indirect());
  assert(t.get_src() == transaction_type_t::DEMOTE);
  // 先查热层主节点，判断冷副本是否仍可代表当前内容。
  auto v = get_extent_if_linked(t, *mapping.direct_cursor);
  LogicalChildNodeRef extent;
  auto laddr = mapping.get_intermediate_base();
  LogicalChildNodeRef shadow;
  // 主节点缺席时，按物理地址记录热层退役范围。
  if (!v.has_child()) {
    auto &child_pos = v.get_child_pos();
    extent = cache->retire_absent_extent_addr_by_type(
      t,
      laddr,
      mapping.get_val(),
      mapping.get_length(),
      mapping.get_extent_type(),
      [laddr, &child_pos](auto &extent) {
        auto lextent = extent.template cast<LogicalChildNode>();
        assert(extent.is_logical());
        assert(!lextent->has_laddr());
        assert(!extent.has_been_invalidated());
        // 把热层占位节点接到原叶槽以保存旧版本关系。
        child_pos.link_child(lextent.get());
        lextent->set_laddr(laddr);
      }
    )->template cast<LogicalChildNode>();
  } else {
    // 已链接的主节点要等待加载完成才能判断脏状态。
    extent = co_await std::move(v.get_child_fut());
    ceph_assert(extent->is_stable());
    // 脏主节点可能比影子更新，保留原映射供后续处理。
    if (extent->is_stable_dirty()) {
      // the extent is dirty, skip it.
      DEBUGT("skipping dirty extent: {}", t, *extent);
      co_return LogicalChildNodeRef();
    }
    // 先保留影子引用，再登记热层主节点退役。
    shadow = extent->get_shadow();
    cache->retire_extent(t, extent);
  }
  // 已有影子对象时撤销它的旧身份。
  if (shadow) {
    cache->retire_extent(t, shadow);
  } else {
    auto shadow_paddr = mapping.get_shadow_val();
    // 影子未加载时也要按冷层物理范围登记退役。
    std::ignore = cache->retire_absent_extent_addr_by_type(
      t, laddr, shadow_paddr, mapping.get_length(), mapping.get_extent_type(),
      [laddr, extent](auto &ext) {
        auto lextent = ext.template cast<LogicalChildNode>();
        assert(ext.is_logical());
        assert(!lextent->has_laddr());
        assert(!ext.has_been_invalidated());
        // 补全影子标识和关联，使旧主节点仍能找到原副本。
        lextent->set_laddr(laddr);
        ext.set_shadow_extent(true);
        extent->set_shadow(lextent);
      }
    );
  }
  // 直接以冷层物理地址重建主节点，避免重写相同内容。
  auto nextent =  cache->alloc_remapped_extent_by_type(
    t, mapping.get_extent_type(), laddr,
    mapping.get_shadow_val(), 0, mapping.get_length(), std::nullopt
  )->cast<LogicalChildNode>();
  // 保留旧主节点和已提交校验值，供提交阶段替换缓存版本。
  nextent->set_prior_instance(extent);
  nextent->set_last_committed_crc(extent->get_last_committed_crc());
  co_return nextent;
}

// 根据本次实际放置需求结算预留额度，再进入共同提交流程。
TransactionManager::submit_transaction_iertr::future<>
TransactionManager::submit_transaction(
  Transaction &t,
  const io_usage_t *reserved)
{
  LOG_PREFIX(TransactionManager::submit_transaction);
  SUBDEBUGT(seastore_t, "start, entering reserve_projected_usage", t);
  auto reserve_start = std::chrono::steady_clock::now();
  // 排序句柄先进入预留阶段，等待期间允许事务中断。
  co_await trans_intr::make_interruptible(
    t.get_handle().enter(write_pipeline.reserve_projected_usage)
  );

  // 分派延迟分配的区间后才能知道内联、主层和冷层各自的开销。
  auto dispatch_result = epm->dispatch_delayed_extents(t);
  auto projected_usage = dispatch_result.usage;
  // 调用者已在取得写权限前预留额度，持有期间不能阻塞等待后台回收。
  if (reserved) {
    // The caller holds the writer gate and must not wait for space. Cover
    // what its estimate missed only if available right away, otherwise
    // overcommit: reservations block at thresholds below the journal or
    // device being actually full (e.g. RBM max_journal_bytes is half the
    // journal).
    // 只计算各项超出原预留的字节数，避免无符号减法下溢。
    auto excess = [](std::size_t used, std::size_t have) {
      return used > have ? used - have : 0;
    };
    io_usage_t extra;
    // 日志内联空间与两层清理额度分别补差，不能互相抵扣。
    extra.inline_usage =
      excess(projected_usage.inline_usage, reserved->inline_usage);
    extra.cleaner_usage.main_usage = excess(
      projected_usage.cleaner_usage.main_usage,
      reserved->cleaner_usage.main_usage);
    extra.cleaner_usage.cold_ool_usage = excess(
      projected_usage.cleaner_usage.cold_ool_usage,
      reserved->cleaner_usage.cold_ool_usage);
    // 三项都未超出时无需再向放置层申请。
    bool has_extra = extra.inline_usage ||
      extra.cleaner_usage.main_usage ||
      extra.cleaner_usage.cold_ool_usage;
    // 只尝试立即补足，失败时允许超过预留阈值继续提交。
    if (has_extra && !epm->try_reserve_projected_usage(extra)) {
      ++(shard_stats.writer_overcommits);
      if (!warned_overcommit) {
        warned_overcommit = true;
        SUBWARNT(seastore_t, "overcommit {}: projected {} exceeds reserved {}",
                 t, extra, projected_usage, *reserved);
      }
      // 放置层已回滚本次补差中获批的各项，退出时不能再归还差额。
      has_extra = false;
    }
    t.get_phase_durations().reserve +=
      std::chrono::steady_clock::now() - reserve_start;
    // 协程退出时只归还成功补到的额度，原预留由外层负责。
    auto release_extra = seastar::defer([this, extra, has_extra] {
      if (has_extra) {
        epm->release_projected_usage(extra);
      }
    });
    // 移交分派结果并等待日志提交，避免再次走全额预留分支。
    co_await do_submit_transaction(t, std::move(dispatch_result));
    co_return;
  }

  // 未带预留的写权限持有者同样不能等待依赖该权限的清理事务。
  if (unlikely(writer_gate.is_held_by(t))) {
    // A gate holder must not wait for space, see writer_gate_t.
    // 此路径无法立即取得全额空间就终止，不享受已有预留的超额策略。
    if (!epm->try_reserve_projected_usage(projected_usage)) {
      SUBERRORT(seastore_t,
                "no space to submit while holding the writer gate: {}",
                t, projected_usage);
      ceph_abort_msg("submitting unreserved while holding the writer gate");
    }
  } else {
    SUBTRACET(seastore_t, "waiting for projected_usage: {}", t, projected_usage);
    // 未持有写权限才可挂起等待放置层放行。
    co_await trans_intr::make_interruptible(
      epm->reserve_projected_usage(
        projected_usage
      )
    );
  }
  t.get_phase_durations().reserve +=
    std::chrono::steady_clock::now() - reserve_start;
  // 全额预留成功后登记清理动作，正常返回或异常展开都释放额度。
  auto release_usage = seastar::defer([this, FNAME, projected_usage, &t] {
    SUBTRACET(seastore_t, "releasing projected_usage: {}", t, projected_usage);
    epm->release_projected_usage(projected_usage);
  });

  // 在预留有效期内完成区间写入和日志提交。
  co_await do_submit_transaction(t, std::move(dispatch_result));
}

// 格式化和后台事务直接分派延迟区间，可附带分配记录的裁剪界限。
TransactionManager::submit_transaction_direct_ret
TransactionManager::submit_transaction_direct(
  Transaction &tref,
  std::optional<journal_seq_t> trim_alloc_to)
{
  // 直接路径跳过普通预留，仍使用同一写入和提交顺序。
  return do_submit_transaction(
    tref,
    epm->dispatch_delayed_extents(tref),
    trim_alloc_to);
}

// 在最终地址已知后更新逻辑映射，随后计算包含这些更新的物理节点校验值。
TransactionManager::update_lba_mappings_ret
TransactionManager::update_lba_mappings(
  Transaction &t,
  std::vector<CachedExtentRef> &pre_allocated_extents)
{
  LOG_PREFIX(TransactionManager::update_lba_mappings);
  SUBTRACET(seastore_t, "update extent lba mappings", t);
  // 让两类待处理节点的引用跨越异步映射更新。
  return seastar::do_with(
    std::list<LogicalChildNodeRef>(),
    std::list<CachedExtentRef>(),
    [this, &t, &pre_allocated_extents](auto &lextents, auto &pextents) {
    // 汇集来自不同分配路径的区间，统一按最终设备的校验策略处理。
    auto chksum_func = [&lextents, &pextents, this](auto &extent) {
      // 无效或未完整加载的区间不在这里计算整块校验值。
      if (!extent->is_valid() ||
          !extent->is_fully_loaded() ||
          // EXIST_MUTATION_PENDING extents' crc will be calculated when
          // preparing records
          // 已有区间的待提交修改要等准备记录时再计算。
          extent->is_exist_mutation_pending()) {
        return;
      }
      // 逻辑节点的校验值需要随物理地址写入逻辑树叶。
      if (extent->is_logical()) {
        assert(is_logical_type(extent->get_type()));
        // last_committed_crc should have been set if the extents are purely
        // rewritten and not supposed to be modified, like in TRIM_DIRTY and
        // CLEANER trnasactions, because the crc of the original extent may
        // be reused.
        // also see rewrite_logical_extent()
	// 目标设备需要校验时可复用未修改重写块的已有校验值。
	if (get_checksum_needed(extent->get_paddr())) {
	  // 未带可复用值时才对完整内容计算校验。
	  if (!extent->get_last_committed_crc()) {
	    extent->set_last_committed_crc(extent->calc_crc32c());
	  }
	  assert(extent->get_last_committed_crc() == extent->calc_crc32c());
	} else {
	  // 目标设备免校验时清除可能从源设备继承的值。
	  extent->set_last_committed_crc(CRC_NULL);
	}
        // 保留节点引用以批量更新叶条目。
        lextents.emplace_back(extent->template cast<LogicalChildNode>());
      } else {
        assert(is_physical_type(extent->get_type()));
        // 物理节点暂缓到逻辑树内容确定后再计算。
        pextents.emplace_back(extent);
      }
    };

    // For delayed-ool fresh logical extents, update lba-leaf crc and paddr.
    // For other fresh logical extents, update lba-leaf crc.
    // 新分配块此时已有内联相对地址或日志外写入地址。
    t.for_each_finalized_fresh_block(chksum_func);
    // For existing-clean logical extents, update lba-leaf crc.
    // 重映射引入的已有块也可能需要更新叶中校验值。
    t.for_each_existing_block(chksum_func);
    // For pre-allocated fresh logical extents, update lba-leaf crc.
    // For inplace-rewrite dirty logical extents, update lba-leaf crc.
    // 纳入预分配块和原地重写块，避免遗漏日志外数据。
    std::for_each(
      pre_allocated_extents.begin(),
      pre_allocated_extents.end(),
      chksum_func);

    // 等所有逻辑地址和校验值写回后再处理物理树节点。
    return lba_manager->update_mappings(
      t, lextents
    ).si_then([&pextents, this] {
      // 逐个处理仍然有效的物理节点，其内容可能刚被上一步修改。
      for (auto &extent : pextents) {
        assert(!extent->is_logical() && extent->is_valid());
        // for non-logical extents, we update its last_committed_crc
        // and in-extent checksum fields
        // For pre-allocated fresh physical extents, update in-extent crc.
	checksum_t crc;
	// 按物理节点所在设备选择实际校验值或空标记。
	if (get_checksum_needed(extent->get_paddr())) {
	  crc = extent->calc_crc32c();
	} else {
	  crc = CRC_NULL;
	}
	// 同步更新缓存保存的值与节点内随数据写出的字段。
	extent->set_last_committed_crc(crc);
	extent->update_in_extent_chksum_field(crc);
      }
    });
  });
}

// 串联日志外写入、映射修正、记录准备及日志完成回调。
TransactionManager::submit_transaction_direct_ret
TransactionManager::do_submit_transaction(
  Transaction &tref,
  ExtentPlacementManager::dispatch_result_t dispatch_result,
  std::optional<journal_seq_t> trim_alloc_to)
{
  LOG_PREFIX(TransactionManager::do_submit_transaction);
  // 缺少本事务的写权限只触发记录，此处不会补取写权限。
  if (unlikely(!writer_gate.is_held_by(tref))) {
    // Always counted, logged once: tests and tools submit their own
    // transactions directly.
    ++(shard_stats.writer_ungated_commits);
    if (!warned_ungated_commit) {
      warned_ungated_commit = true;
      SUBERRORT(seastore_t, "committing without the writer gate, src={}",
                tref, tref.get_src());
    }
  }
  SUBDEBUGT(seastore_t, "start, entering ool_writes", tref);
  // 日志外写入和映射更新阶段本身无序，分片写事务的互斥由外层写权限保证。
  co_await trans_intr::make_interruptible(
    tref.get_handle().enter(write_pipeline.ool_writes_and_lba_updates)
  );

  SUBTRACET(seastore_t, "write delayed ool extents", tref);
  auto ool_start = std::chrono::steady_clock::now();
  // 等延迟区间写出并获得物理地址，后续叶条目才能指向正确位置。
  co_await epm->write_delayed_ool_extents(
    tref, dispatch_result.alloc_map
  );
  tref.get_phase_durations().ool_write +=
    std::chrono::steady_clock::now() - ool_start;

  // 筛掉事务执行期间已失效的预分配区间。
  auto allocated_extents = tref.get_valid_pre_alloc_list();
  auto lba_start = std::chrono::steady_clock::now();
  // 在写预分配节点之前把最终地址和校验值写入映射。
  co_await update_lba_mappings(tref, allocated_extents);
  tref.get_phase_durations().lba_update +=
    std::chrono::steady_clock::now() - lba_start;

  auto num_extents = allocated_extents.size();
  SUBTRACET(seastore_t, "process {} allocated extents", tref, num_extents);
  ool_start = std::chrono::steady_clock::now();
  // 等预分配数据及更新后的物理节点写完再准备日志。
  co_await epm->write_preallocated_ool_extents(tref, allocated_extents);
  tref.get_phase_durations().ool_write +=
    std::chrono::steady_clock::now() - ool_start;

  SUBTRACET(seastore_t, "entering prepare", tref);
  auto prepare_enter_start = std::chrono::steady_clock::now();
  // 排队进入记录准备阶段，避免后续提交越过本次树更新。
  co_await trans_intr::make_interruptible(
    tref.get_handle().enter(write_pipeline.prepare)
  );

  tref.get_phase_durations().prepare_enter +=
    std::chrono::steady_clock::now() - prepare_enter_start;

  // 只有有效的分配裁剪序号才允许清理对应的反向引用缓冲。
  if (trim_alloc_to && *trim_alloc_to != JOURNAL_SEQ_NULL) {
    SUBTRACET(seastore_t, "trim backref_bufs to {}", tref, *trim_alloc_to);
    // 删除序号小于或等于合并边界的缓冲条目，保留更晚的反向引用。
    cache->trim_backref_bufs(*trim_alloc_to);
  }

  auto prepare_record_start = std::chrono::steady_clock::now();
  // 用当前写头和脏尾构造记录，此时还没有本次写入的最终位置。
  auto record = cache->prepare_record(
    tref,
    journal->get_trimmer().get_journal_head(),
    journal->get_trimmer().get_dirty_tail());
  tref.get_phase_durations().prepare_record +=
    std::chrono::steady_clock::now() - prepare_record_start;

  // 仅普通修改事务切换前台阶段计数，此处不释放分片写权限。
  if (tref.get_src() == Transaction::src_t::MUTATE) {
    --(shard_stats.processing_inlock_io_num);
    ++(shard_stats.processing_postlock_io_num);
  }

  SUBTRACET(seastore_t, "submitting record", tref);
  auto journal_start = std::chrono::steady_clock::now();
  // 记录移交日志，句柄仍归事务所有，外层须保持事务存活直到提交返回。
  co_await journal->submit_record(
    std::move(record),
    tref.get_handle(),
    tref.get_src(),
    // 两种日志都在写入成功并进入完成阶段后回调，此时才能用实际记录位置记账。
    [this, FNAME, &tref](record_locator_t submit_result) {
    SUBDEBUGT(seastore_t, "committed with {}", tref, submit_result);
    auto start_seq = submit_result.write_result.start_seq;
    // 用此次写入的起始序号推进裁剪器的日志头。
    journal->get_trimmer().set_journal_head(start_seq);
    // 缓存用记录基址解析内联地址，并结算退役空间和新版本。
    cache->complete_commit(
      tref,
      submit_result.record_block_base,
      start_seq);
    // 空集合回退到本次起点，最老脏块仍待提交时传空序号，裁剪器保留原脏尾。
    // 启用分配尾时取两尾中较早者作为回收边界，否则只看脏尾。
    journal->get_trimmer().update_journal_tails(
      cache->get_oldest_dirty_from().value_or(start_seq),
      cache->get_oldest_backref_dirty_from().value_or(start_seq));
    // 分层模式仅在提交回调中提升本事务触碰的对象前缀。
    if (support_logical_bucket()) {
      for (auto &prefix : tref.get_touched_laddr_prefix()) {
	logical_bucket->move_to_top(prefix.get_object_prefix());
      }
    }
    }).handle_error(
      // 设备读写错误向上传递，日志返回的范围错误触发断言，此处不重提记录。
      submit_transaction_iertr::pass_further{},
      crimson::ct_error::assert_all("Hit error submitting to journal")
    );
  tref.get_phase_durations().journal +=
    std::chrono::steady_clock::now() - journal_start;

  // 环形日志的裁剪事务还要在回调后更新日志尾，整个提交成功才能完成句柄。
  co_await trans_intr::make_interruptible(
    tref.get_handle().complete()
  );
}

// 分片先提交空事务，再用独立句柄走到准备阶段，后续等待取决于日志后端。
seastar::future<> TransactionManager::flush(OrderingHandle &handle)
{
  LOG_PREFIX(TransactionManager::flush);
  SUBDEBUG(seastore_t, "H{} start", (void*)&handle);
  // 从预留阶段开始排队，避免越过尚在申请空间的写。
  return handle.enter(write_pipeline.reserve_projected_usage
  ).then([this, &handle] {
    // 经过无序的日志外写入阶段，这一步本身不等待其他写入完成。
    return handle.enter(write_pipeline.ool_writes_and_lba_updates);
  }).then([this, &handle] {
    // 在日志刷新前排到记录准备阶段。
    return handle.enter(write_pipeline.prepare);
  }).then([this, &handle] {
    // 分段日志继续进入设备提交和完成阶段，环形日志的刷新接口直接返回。
    return journal->flush(handle);
  }).then([FNAME, &handle] {
    SUBDEBUG(seastore_t, "H{} completed", (void*)&handle);
  });
}

// 按日志序号和字节预算向缓存取得下一批待重写脏区间。
TransactionManager::get_next_dirty_extents_ret
TransactionManager::get_next_dirty_extents(
  Transaction &t,
  journal_seq_t seq,
  size_t max_bytes)
{
  LOG_PREFIX(TransactionManager::get_next_dirty_extents);
  DEBUGT("max_bytes=0x{:x}B, seq={}", t, max_bytes, seq);
  // 仅选起脏序号严格早于目标的整块，最后一块可能让累计字节数超过预算。
  return cache->get_next_dirty_extents(t, seq, max_bytes);
}

// 为仍有效的逻辑区间分配替代位置，并把新节点绑定到原逻辑范围。
TransactionManager::rewrite_extent_iertr::future<
  std::vector<CachedExtentRef>>
TransactionManager::rewrite_logical_extent(
  Transaction& t,
  LogicalChildNodeRef extent,
  paddr_t paddr_hint)
{
  LOG_PREFIX(TransactionManager::rewrite_logical_extent);
  // 已失效的对象不再代表可迁移内容，此处直接终止。
  if (extent->has_been_invalidated()) {
    ERRORT("extent has been invalidated -- {}", t, *extent);
    ceph_abort();
  }

  // 仅热层中已被逻辑桶跟踪的对象继承跟踪状态。
  bool is_tracked =
    support_logical_bucket() &&
    // lextent is from hot tier
    !epm->is_cold_device(extent->get_paddr().get_device_id()) &&
    // lextent is cached by non volatile cache
    logical_bucket->is_cached(
      extent->get_laddr().get_object_prefix());

  // 元数据必须完整加载，重写后仍由一个节点承载。
  if (get_extent_category(extent->get_type()) == data_category_t::METADATA) {
    assert(extent->is_fully_loaded());
    // 先登记旧版本退役，再以原类型和目标代次申请替代节点。
    cache->retire_extent(t, extent);
    LogicalChildNodeRef nextent;
    // 分配返回重试信号时保持空引用，由等待策略决定能否再试。
    while (!nextent) {
      try {
        // 传入原放置提示、重写代次和相邻物理地址建议。
        nextent = cache->alloc_new_non_data_extent_by_type(
          t,
          extent->get_type(),
          extent->get_length(),
          extent->get_user_hint(),
          // get target rewrite generation
          extent->get_rewrite_generation(),
          paddr_hint,
          is_tracked)->cast<LogicalChildNode>();
      } catch (crimson::ct_error::eagain&) {}
      // 分配未成功才请求后台推进，持有写权限时该等待会触发终止。
      if (!nextent) {
        co_await wait_background_for_alloc(t);
      }
    }
    // 后台重写不走客户端直写策略，从源节点起点重建内容。
    assert(nextent->get_write_policy() != write_policy_t::WRITE_THROUGH);
    nextent->rewrite(t, *extent, 0, false);

    DEBUGT("rewriting meta -- {} to {}", t, *extent, *nextent);

    // 原内容未改变时可沿用已提交校验值。
    auto crc = extent->get_last_committed_crc();
    // 仅在源设备启用校验且已有值时验证它与当前内容一致。
    if (crc != CRC_NULL && get_checksum_needed(extent->get_paddr())) {
      assert(crc == extent->calc_crc32c());
    }
    // 目标地址尚未确定时只保留可信的源校验值，最终策略留给提交。
    if (nextent->get_paddr().is_delayed()) {
      // Delayed OOL rewrite: update_lba_mappings() will compute (or clear)
      // last_committed_crc using the final destination paddr.
      nextent->set_last_committed_crc(
        get_checksum_needed(extent->get_paddr()) ? crc : CRC_NULL);
    // 地址已知且目标需要校验时补算缺失值。
    } else if (get_checksum_needed(nextent->get_paddr())) {
      if (crc == CRC_NULL) {
        crc = nextent->calc_crc32c();
      }
      nextent->set_last_committed_crc(crc);
    } else {
      // 目标不需要校验时避免遗留源设备的校验值。
      nextent->set_last_committed_crc(CRC_NULL);
    }
    /* This update_mapping is, strictly speaking, unnecessary for delayed_alloc
     * extents since we're going to do it again once we either do the ool write
     * or allocate a relative inline addr.  TODO: refactor AsyncCleaner to
     * avoid this complication. */
    // 查找旧节点的当前游标，存活节点缺少映射属于异常。
    auto cursor = co_await lba_manager->get_cursor(
      t, *extent
    ).handle_error_interruptible(
      rewrite_extent_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected enoent")
    );
    // 用原长度和物理地址核对被替换条目，再指向新节点。
    co_await lba_manager->update_mapping(
      t,
      std::move(cursor),
      extent->get_length(),
      extent->get_paddr(),
      *nextent
    );
    // 统一返回区间列表，供批量重写计算下一物理位置。
    co_return std::vector<CachedExtentRef>{nextent};
  } else {
    assert(get_extent_category(extent->get_type()) == data_category_t::DATA);

    auto length = extent->get_length();
    // 数据可能只缓存了局部字节，迁移前先补齐整段。
    extent = co_await cache->read_extent_maybe_partial(
      t, std::move(extent), 0, length);
    assert(extent->is_fully_loaded());
    // 在事务中退役完整旧块，分配结果可以是多个新块。
    cache->retire_extent(t, extent);
    std::vector<CachedExtentRef> extents;
    // 反复申请直到取得数据区间，重试仅针对临时分配失败。
    while (extents.empty()) {
      try {
        // 沿用原放置属性并强制采用后台回写策略。
        extents = cache->alloc_new_data_extents_by_type(
          t,
          extent->get_type(),
          extent->get_length(),
          {
            extent->get_user_hint(),
            // get target rewrite generation
            extent->get_rewrite_generation(),
            is_tracked,
            paddr_hint,
            // WRITH_THROUGH is only effective for client io, so
            // always set the write policy to WRITE_BACK here
            write_policy_t::WRITE_BACK
          });
      } catch (crimson::ct_error::eagain&) {}
      // 未取得任何区间时按写权限状态决定是否允许等待。
      if (extents.empty()) {
        co_await wait_background_for_alloc(t);
      }
    }
    // 用已复制字节数定位源切片，剩余长度限制每次复制。
    extent_len_t off = 0;
    auto left = extent->get_length();
    extent_ref_count_t refcount = 0;
    // 按分配顺序把一条旧映射拆为连续的新映射。
    for (auto &_nextent : extents) {
      auto nextent = _nextent->template cast<LogicalChildNode>();
      assert(nextent->get_write_policy() != write_policy_t::WRITE_THROUGH);
      bool first_extent = (off == 0);
      ceph_assert(left >= nextent->get_length());
      // 从累计字节偏移复制当前片段，并用同一偏移推导它的逻辑地址。
      nextent->rewrite(t, *extent, off, false);
      DEBUGT("rewriting data -- {} to {}", t, *extent, *nextent);

      /* This update_mapping is, strictly speaking, unnecessary for delayed_alloc
       * extents since we're going to do it again once we either do the ool write
       * or allocate a relative inline addr.  TODO: refactor AsyncCleaner to
       * avoid this complication. */
      // 首块复用旧逻辑起点，负责取得原共享计数。
      if (first_extent) {
	assert(off == 0);
	// 旧块应仍能在本事务的逻辑树中定位。
	auto cursor = co_await lba_manager->get_cursor(
	  t, *extent
	).handle_error_interruptible(
	  rewrite_extent_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected enoent")
	);
	// 替换首条映射并保存返回的引用数供后续块继承。
	refcount = co_await lba_manager->update_mapping(
	  t,
	  std::move(cursor),
	  extent->get_length(),
	  extent->get_paddr(),
	  *nextent
	).handle_error_interruptible(
	  rewrite_extent_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected enoent")
	);
      } else {
	// 后续分片必须继承非零引用数。
	ceph_assert(refcount != 0);
	// 固定在源逻辑起点加累计偏移处，防止分配器另选空洞。
	auto cursor = co_await lba_manager->alloc_extent(
	  t,
          laddr_hint_t::create_as_fixed(
            (extent->get_laddr() + off).checked_to_laddr()),
	  *nextent,
	  refcount
	);
	// 核对新条目的逻辑连续性及实际物理指向。
	ceph_assert(cursor->get_laddr() == extent->get_laddr() + off);
	ceph_assert(cursor->get_paddr() == nextent->get_paddr());
      }
      // 两个字节计数同步推进，下一轮从当前片末尾继续。
      off += nextent->get_length();
      left -= nextent->get_length();
    }
    co_return std::move(extents);
  }
}

// 按当前事务版本、脏状态和节点归属选择单区间重写方式。
TransactionManager::rewrite_extent_ret TransactionManager::rewrite_extent(
  Transaction &t,
  CachedExtentRef extent,
  rewrite_gen_t target_generation,
  sea_time_point modify_time)
{
  LOG_PREFIX(TransactionManager::rewrite_extent);

  {
    // 清理候选可能已在本事务中被替换，先获取最新实例。
    auto updated = cache->update_extent_from_transaction(t, extent);
    // 已退役的候选无需重复迁移，按成功跳过。
    if (!updated) {
      DEBUGT("target={} {} already retired, skipping -- {}", t,
             rewrite_gen_printer_t{target_generation},
             sea_time_point_printer_t{modify_time},
             *extent);
      return rewrite_extent_iertr::now();
    }

    // 后续所有判断均针对事务内版本。
    extent = updated;
    DEBUGT("target={} {} -- {} ...", t,
           rewrite_gen_printer_t{target_generation},
           sea_time_point_printer_t{modify_time},
           *extent);
  }

  assert(extent->is_valid() && !extent->is_initial_pending());
  // 有修改或稳定脏数据时，重写要合并已有增量。
  if (extent->has_mutation() || extent->is_stable_dirty()) {
    assert(extent->get_version() > 0);
    // 根块独立重写，不参与普通脏块版本统计。
    if (is_root_type(extent->get_type())) {
      // pass
    // 首次修改与累积多个版本的脏块分开记账。
    } else if (extent->get_version() == 1 && extent->has_mutation()) {
      t.get_rewrite_stats().account_n_dirty();
    } else {
      // extent->get_version() > 1 or DIRTY
      t.get_rewrite_stats().account_dirty(extent->get_version());
    }
    // 分段写入器拒绝原地覆盖，随机块写入器还要检查稳定脏块的类型。
    if (extent->is_stable_dirty()
        && epm->can_inplace_rewrite(t, extent)) {
      // 登记到原地重写集合，实际写入留给提交流程。
      t.add_inplace_rewrite_extent(extent);
      extent->set_inplace_rewrite_generation();
      DEBUGT("rewritten as inplace rewrite -- {}", t, *extent);
      return rewrite_extent_iertr::now();
    }
    // 不能原地覆盖的脏块从初始代次重新放置。
    extent->set_target_rewrite_generation(INIT_GENERATION);
  } else {
    assert(!is_root_type(extent->get_type()));
    // 干净块使用回收器给出的目标代次和有效修改时间。
    extent->set_target_rewrite_generation(target_generation);
    ceph_assert(modify_time != NULL_TIME);
    extent->set_modify_time(modify_time);
    assert(extent->get_version() == 0);
    t.get_rewrite_stats().account_n_dirty();
  }

  // 根块通过事务写副本产生新记录，无须普通地址映射。
  if (is_root_type(extent->get_type())) {
    cache->duplicate_for_write(t, extent);
    DEBUGT("rewritten root {}", t, *extent);
    return rewrite_extent_iertr::now();
  }

  auto fut = rewrite_extent_iertr::now();
  // 逻辑块由本管理器更新映射，单块调用不传连续分配提示。
  if (extent->is_logical()) {
    assert(is_logical_type(extent->get_type()));
    fut = rewrite_logical_extent(
      t, extent->cast<LogicalChildNode>(), P_ADDR_NULL
    ).discard_result();
  // 反向树节点的父子关系由反向索引管理器修正。
  } else if (is_backref_node(extent->get_type())) {
    fut = backref_manager->rewrite_extent(t, extent);
  } else {
    // 其余物理节点必须属于逻辑地址树，由该树完成重写。
    assert(is_lba_node(extent->get_type()));
    fut = lba_manager->rewrite_extent(t, extent);
  }
  return fut.si_then([FNAME, &t] {
    DEBUGT("rewritten", t);
  });
}

// 在目标固定逻辑范围内分配数据块，并按块长顺序填入源字节。
TransactionManager::move_region_iertr::future<>
TransactionManager::alloc_and_copy_data_extents(
  Transaction &t,
  laddr_t dst_key,
  extent_len_t length,
  LBAMapping &dst,
  ceph::bufferlist bl)
{
  // 利用目标游标定位插入位置，允许一次分配返回多个区间。
  auto extents = co_await alloc_data_extents<ObjectDataBlock>(
    t, laddr_hint_t::create_as_fixed(dst_key), length, dst
  ).handle_error_interruptible(
    move_region_iertr::pass_further(),
    crimson::ct_error::assert_all("invalid error"));
  // 保持源迭代器跨块推进，用累计字节数检查复制边界。
  auto iter = bl.begin();
  extent_len_t off = 0;
  // 每个目标块消费连续的一段源数据。
  for (auto &extent : extents) {
    auto &ext = *extent;
    assert(off + ext.get_length() <= length);
    // 复制当前块的完整长度，下一块从迭代器新位置继续。
    iter.copy(ext.get_length(), ext.get_bptr().c_str());
    off += ext.get_length();
  }
}

// 把同一元数据前缀下的映射搬到空目标区域，保留各条目的相对偏移。
TransactionManager::move_region_ret
TransactionManager::move_region(
  Transaction &t,
  LBAMapping src,
  LBAMapping dst,
  laddr_t dst_prefix,
  bool move_indirect)
{
  LOG_PREFIX(TransactionManager::move_region);
  DEBUGT("src: {}, dst: {}, prefix: {}", t, src, dst, dst_prefix);
  // 固定原前缀作为遍历终点，目标插入游标应位于目标前缀之外。
  auto src_prefix = src.get_key().get_metadata_prefix();
  assert(dst.get_key().get_metadata_prefix() != dst_prefix);
  // 每轮按当前源键到原前缀的字节距离构造目标键。
  auto calc_dst_key = [&src, dst_prefix] {
    auto key = src.get_key();
    auto offset = key.get_byte_distance<loffset_t>(key.get_metadata_prefix());
    return (dst_prefix + offset).checked_to_laddr();
  };

  assert(src.is_viewable());
  assert(dst.is_viewable());
  // move mapping from src to dst
  // 源游标离开原前缀时结束，每条路径都要更新两端位置。
  while (src.get_key().get_metadata_prefix() == src_prefix) {
    // 间接入口可按调用方要求保留共享关系或复制成独立数据。
    if (src.is_indirect()) {
      // 允许迁移间接关系时只移动树条目。
      if (move_indirect) {
        auto ret = co_await lba_manager->move_indirect_mapping(
          t,
          src.get_effective_cursor_ref(),
          calc_dst_key(),
          dst.get_effective_cursor_ref());
        // 从树返回的两个游标恢复后续源位置和目标插入位置。
        src = co_await resolve_cursor_to_mapping(t, std::move(ret.src));
        dst = co_await resolve_cursor_to_mapping(t, std::move(ret.dest));
      } else {
        using namespace crimson::os::seastore::omap_manager;
        // 需要解除共享时先固定本轮目标地址，避免源游标变化影响定位。
        auto this_dst_key = calc_dst_key();
        // 按实际节点类型读取间接映射可见的内容。
        switch (src.get_extent_type()) {
        case extent_types_t::OBJECT_DATA_BLOCK:
          {
            // 数据块只复制间接入口对应的切片。
            auto maybe_indirect_extent = co_await read_pin<ObjectDataBlock>(
              t, src);
            // 目标数据可分成多块，按本次入口长度分配。
            co_await alloc_and_copy_data_extents(
              t, this_dst_key, src.get_length(), dst,
              maybe_indirect_extent.get_bl());
            // alloc_and_copy_data_extents() above inserted a new mapping
            // 插入可能改变原叶节点，删除前刷新源映射。
            src = co_await src.refresh();
          }
          break;
        case extent_types_t::OMAP_LEAF:
          {
            // 叶节点按其具体类型读取并完整复制到目标。
            auto maybe_indirect_extent = co_await read_pin<OMapLeafNode>(
              t, src);
            co_await alloc_and_copy_non_data_extent<OMapLeafNode>(
              t, this_dst_key, src.get_length(),
              *maybe_indirect_extent.extent);
          }
          break;
        case extent_types_t::OMAP_INNER:
          {
            // 内部节点保留自己的节点布局，不能按对象数据切片。
            auto maybe_indirect_extent = co_await read_pin<OMapInnerNode>(
              t, src);
            co_await alloc_and_copy_non_data_extent<OMapInnerNode>(
              t, this_dst_key, src.get_length(),
              *maybe_indirect_extent.extent);
          }
          break;
        default:
          // 未支持的间接节点类型不能继续执行源删除。
          ceph_abort("unexpected extent type");
          break;
        }
        // 复制完成后先移除间接入口并保存后继。
        auto cursor = co_await lba_manager->update_mapping_refcount(
          t, src.indirect_cursor, -1
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        // Mirror _remove: decrement the target direct's refcount too,
        // undoing the increment that clone_mapping did when creating this indirect.
        // 删除入口后重新定位共享目标，防止沿用失效叶槽。
        co_await src.direct_cursor->refresh();
        // 再释放底层的一次引用，最后一个共享者消失时一并退役数据。
        co_await _remove(t, LBAMapping::create_direct(std::move(src.direct_cursor))
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        // 根据删除返回的位置继续扫描原前缀。
        src = co_await resolve_cursor_to_mapping(t, std::move(cursor));
        // dst can alias src's own entry (just erased above via the
        // update_mapping_refcount() call) whenever src and dst are the
        // only two related mappings in the tree.
        // 原目标游标可能正是已删源条目，改由新键重新查找。
        auto fresh_dst = co_await get_pin(t, this_dst_key
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        // 使用新插入条目的后继作为下次插入位置。
        dst = co_await fresh_dst.next();
      }
    // 有实际内容的直接映射要区分能否复用原物理字节。
    } else if (!src.is_zero_reserved()) {
      // A loaded, stable-dirty extent may hold un-flushed deltas -- copy
      // its current content into a fresh extent rather than relocate paddr.
      // 先检查叶槽是否已有缓存版本，避免无条件读盘。
      auto v = get_extent_if_linked(t, *(src.direct_cursor));
      LogicalChildNodeRef loaded_extent;
      // 已链接时等待读取完成再判断脏状态。
      if (v.has_child()) {
        loaded_extent = co_await v.get_child_fut_as<LogicalChildNode>();
      }
      // 稳定脏块的增量可能只在日志和缓存中，必须复制最新内容。
      if (loaded_extent && loaded_extent->is_stable_dirty()) {
        using namespace crimson::os::seastore::omap_manager;
        using namespace crimson::os::seastore::log_manager;
        // 此复制路径要求源映射没有影子副本。
        ceph_assert(!src.has_shadow_val());
        auto this_dst_key = calc_dst_key();
        auto category = get_extent_category(src.get_extent_type());
        // 只有数据节点允许局部加载，复制前补齐缺失范围。
        if (!loaded_extent->is_fully_loaded()) {
          ceph_assert(category == data_category_t::DATA);
          auto data_ext = co_await cache->read_extent_maybe_partial(
            t, loaded_extent->cast<ObjectDataBlock>(), 0,
            loaded_extent->get_length());
          loaded_extent = data_ext->cast<LogicalChildNode>();
        }
        // 按节点类型构造目标，使最新修改随完整内容迁移。
        switch (src.get_extent_type()) {
        case extent_types_t::OBJECT_DATA_BLOCK:
          {
            ceph::bufferlist bl;
            // 将当前缓冲交给按目标块长度拆分的复制逻辑。
            bl.append(loaded_extent->get_bptr());
            co_await alloc_and_copy_data_extents(
              t, this_dst_key, src.get_length(), dst, bl);
          }
          break;
        case extent_types_t::OMAP_LEAF:
          // 用叶节点的完整缓存内容创建新叶。
          co_await alloc_and_copy_non_data_extent<OMapLeafNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<OMapLeafNode>());
          break;
        case extent_types_t::OMAP_INNER:
          // 内部节点按原类型保留子树索引内容。
          co_await alloc_and_copy_non_data_extent<OMapInnerNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<OMapInnerNode>());
          break;
        case extent_types_t::LOG_NODE:
          // 日志节点同样要复制已合并增量的内容。
          co_await alloc_and_copy_non_data_extent<LogNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<LogNode>());
          break;
        default:
          // 不支持的类型没有安全的复制路径。
          ceph_abort("unexpected extent type");
          break;
        }
        // 目标分配可能重排树，先刷新再删除源引用。
        src = co_await src.refresh();
        src = co_await remove(t, std::move(src)
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        // 从新目标键重新获取插入后继，不再依赖删除前的叶槽。
        auto fresh_dst = co_await get_pin(t, this_dst_key
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        dst = co_await fresh_dst.next();
      } else {
        auto laddr = calc_dst_key();
        // 可复用物理内容时只调整缓存节点的逻辑归属。
        auto extent = co_await relocate_logical_extent(t, src, laddr);
        assert(extent->get_laddr() == laddr);
        // 同步移动树条目，使新逻辑键指向已改址节点。
        auto ret = co_await lba_manager->move_direct_mapping(
          t, src.get_effective_cursor_ref(),
          laddr, dst.get_effective_cursor_ref(), *extent);
        // 重新解析两端的后继供下一轮继续移动。
        src = co_await resolve_cursor_to_mapping(t, std::move(ret.src));
        dst = co_await resolve_cursor_to_mapping(t, std::move(ret.dest));
      }
    } else { // src is direct mapping
      // 零预留只需迁移长度和类型，无须读取或复制数据。
      auto len = src.get_length();
      auto dst_key = calc_dst_key();
      auto type = src.get_extent_type();
      // 刷新插入位置后在目标重建等长的零预留。
      dst = co_await dst.refresh();
      auto insert = co_await reserve_region(
        t, std::move(dst), dst_key, len, type
      ).handle_error_interruptible(
        move_region_iertr::pass_further(),
        crimson::ct_error::assert_all("invalid error"));
      // 插入后重新定位源预留，再扣减旧入口引用。
      src = co_await src.refresh();
      auto cursor = co_await lba_manager->update_mapping_refcount(
        t, src.get_effective_cursor_ref(), -1
      ).handle_error_interruptible(
        move_region_iertr::pass_further(),
        crimson::ct_error::assert_all("invalid error"));
      // 从删除结果和新预留分别取得下一轮游标。
      src = co_await resolve_cursor_to_mapping(t, std::move(cursor));
      dst = co_await insert.next();
    }
    // 两端都必须在当前事务中可见才能继续迭代。
    assert(src.is_viewable());
    assert(dst.is_viewable());
  }
  co_return;
}

// 将冷层逻辑区间复制到热层，同时保留对应冷层范围作为影子。
TransactionManager::promote_extent_ret
TransactionManager::promote_extent(
  Transaction &t,
  CachedExtentRef extent)
{
  LOG_PREFIX(TransactionManager::promote_extent);
  // 只有冷设备上的逻辑节点才适用此提升流程。
  assert(epm->is_cold_device(extent->get_paddr().get_device_id()));
  DEBUGT("promote extent: {}", t, *extent);
  ceph_assert(extent->is_logical());

  std::vector<LogicalChildNodeRef> promoted_extents;
  auto orig_ext = extent->cast<LogicalChildNode>();
  // fill extent if it's not fully loaded
  // 部分加载的对象数据必须先补齐，才能生成一致的热副本。
  if (!extent->is_fully_loaded()) {
    ceph_assert(extent->get_type() == extent_types_t::OBJECT_DATA_BLOCK);
    extent = co_await cache->read_extent_maybe_partial(
      t, extent->cast<ObjectDataBlock>(), 0, extent->get_length());
  }

  // 退役原冷层主节点，后面以影子身份重新引用其物理空间。
  cache->retire_extent(t, extent);

  // 数据提升允许热层按实际可用空间分片。
  if (get_extent_category(extent->get_type()) == data_category_t::DATA) {
    std::vector<CachedExtentRef> promoted_raw_extents;
    // 尚未取得热层区间时继续尝试分配。
    while (promoted_raw_extents.empty()) {
      try {
        // 以热放置提示、初始代次和回写策略创建受跟踪的数据块。
        promoted_raw_extents = cache->alloc_new_data_extents_by_type(
          t,
          orig_ext->get_type(),
          orig_ext->get_length(),
          {
            placement_hint_t::HOT,
            INIT_GENERATION,
            true,
            P_ADDR_NULL,
            write_policy_t::WRITE_BACK
          });
      } catch (crimson::ct_error::eagain&) {}
      // 临时分配失败后统一检查是否能等待后台释放空间。
      if (promoted_raw_extents.empty()) {
        co_await wait_background_for_alloc(t);
      }
    }
    // 记录被提升的对象前缀，提交时再更新热度队列。
    t.touch_laddr_prefix(orig_ext->get_laddr().get_object_prefix());

    promoted_extents.reserve(promoted_raw_extents.size());

    // 偏移以字节累计，同时定位原逻辑范围和冷层物理切片。
    extent_len_t offset = 0;
    auto orig_laddr = orig_ext->get_laddr();
    auto orig_paddr = orig_ext->get_paddr();
    auto orig_length = orig_ext->get_length();
    // 每个新热块都必须有一段对应的冷层影子。
    for (auto &extent : promoted_raw_extents) {
      auto slice_laddr = (orig_laddr + offset).checked_to_laddr();
      auto slice_length = extent->get_length();
      // 从源节点相应位置重建当前切片。
      extent->rewrite(t, *orig_ext, offset, false);
      // 已取得绝对地址的提升结果必须位于热层。
      if (extent->get_paddr().is_absolute()) {
        assert(!cache->is_on_cold_tier(extent->get_paddr()));
      }

      auto lext = extent->cast<LogicalChildNode>();
      // 目标逻辑地址保持与源切片一致。
      lext->set_laddr(slice_laddr);
      //TODO: this memory copy should be saved
      // 重写已复制内容，这里再次复制当前切片并单独计算校验值。
      orig_ext->get_bptr().copy_out(
        offset, slice_length, lext->get_bptr().c_str());
      lext->set_last_committed_crc(lext->calc_crc32c());

      // 按逻辑顺序保存目标节点，供后续一次更新映射。
      promoted_extents.push_back(lext);

      // 沿用冷层原地址加切片偏移，不为影子另写一份数据。
      auto remapped_cold_extent = cache->alloc_remapped_extent_by_type(
        t,
        orig_ext->get_type(),
        slice_laddr,
        orig_paddr.add_offset(offset),
        offset,
        slice_length,
        std::nullopt);
      // 将重映射的冷块标为影子并挂到对应热块。
      remapped_cold_extent->set_shadow_extent(true);
      auto lremapped = remapped_cold_extent->template cast<LogicalChildNode>();
      lext->set_shadow(lremapped);

      // 下一片紧接当前片，最终必须正好覆盖原区间。
      offset += slice_length;
    }
    ceph_assert(offset == orig_length);
  } else {
    CachedExtentRef promoted_extent;
    // 元数据提升保持单块布局，直到取得等长热块。
    while (!promoted_extent) {
      try {
        // 保留节点类型和长度，用热层初始代次重新放置。
        promoted_extent = cache->alloc_new_non_data_extent_by_type(
          t,
          orig_ext->get_type(),
          orig_ext->get_length(),
          placement_hint_t::HOT,
          INIT_GENERATION,
          P_ADDR_NULL,
          true);
      } catch (crimson::ct_error::eagain&) {}
      // 无可用节点时沿用写事务的等待限制。
      if (!promoted_extent) {
        co_await wait_background_for_alloc(t);
      }
    }
    auto lext = promoted_extent->cast<LogicalChildNode>();
    // 元数据保留原逻辑键，从源节点起点完整重建。
    lext->set_laddr(orig_ext->get_laddr());
    lext->rewrite(t, *orig_ext, 0, false);
    // 若放置地址已经确定，核实它不在冷层。
    if (lext->get_paddr().is_absolute()) {
      assert(!cache->is_on_cold_tier(lext->get_paddr()));
    }
    // 登记对象前缀以便提交后更新热度。
    t.touch_laddr_prefix(orig_ext->get_laddr().get_object_prefix());
    //TODO: this memory copy should be saved
    // 重写后再复制整块原始内容，覆盖目标缓冲。
    orig_ext->get_bptr().copy_out(
      0,
      orig_ext->get_length(),
      lext->get_bptr().c_str());
    promoted_extents.push_back(lext);
    // 把原冷层整块重新登记为新热节点的影子。
    auto remapped_cold_extent = cache->alloc_remapped_extent_by_type(
      t,
      orig_ext->get_type(),
      orig_ext->get_laddr(),
      orig_ext->get_paddr(),
      0,
      orig_ext->get_length(),
      std::nullopt);
    // 标识冷块角色并保留从热节点到它的引用。
    remapped_cold_extent->set_shadow_extent(true);
    auto lremapped = remapped_cold_extent->template cast<LogicalChildNode>();
    lext->set_shadow(lremapped);
  }

  // 所有热块与影子配对后才查找待替换的原映射。
  auto cursor = co_await lba_manager->get_cursor(
    t, *orig_ext
  ).handle_error_interruptible(
    promote_extent_iertr::pass_further(),
    crimson::ct_error::assert_all("invalid error"));
  // 提升操作针对承载物理地址的直接条目。
  auto mapping = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  assert(!mapping.is_indirect());
  // 将有序热块列表移交逻辑树，一并更新主地址和影子地址。
  co_return co_await lba_manager->promote_extent(
    t, *mapping.direct_cursor, std::move(promoted_extents));
}

TransactionManager::promote_extent_ret
TransactionManager::promote_extents_from_disk(
  Transaction &t,
  paddr_t paddr)
{
  using scan_device_func_t = BackrefManager::scan_device_func_t;
  std::size_t size = 0;
  scan_device_func_t func = [this, &t, &size](
    paddr_t paddr, extent_len_t length, extent_types_t type, laddr_t laddr)
      -> base_iertr::future<seastar::stop_iteration> {
    if (type != extent_types_t::OBJECT_DATA_BLOCK) {
      co_return seastar::stop_iteration::no;
    }
    auto cursor = co_await lba_manager->get_cursor(t, laddr
      ).handle_error_interruptible(
        crimson::ct_error::enoent::handle([](auto e) {
          // Another no_conflict transaction should have removed
          // the mapping between the backref retrieval and the
          // lba search, ignore it.
          return seastar::make_ready_future<LBACursorRef>();
        }),
        crimson::ct_error::pass_further_all{}
      );
    if (!cursor || cursor->is_end() ||
        !cursor->get_paddr().is_absolute() ||
        !cache->is_on_cold_tier(cursor->get_paddr())) {
      // the mapping has been modified and the extent is
      // either removed or already on the hot tier, skip it.
      co_return seastar::stop_iteration::no;
    }
    assert(cursor->is_direct());
    assert(!cursor->has_shadow_paddr());
    auto extent = co_await read_cursor_by_type(t, std::move(cursor), type);
    if (extent->is_stable_dirty()) {
      // dirty extents shouldn't be promoted as is in
      // the real world
      co_return seastar::stop_iteration::no;
    }
    auto &pinboard = *cache->get_extent_pinboard();
    pinboard.remove(*extent);
    extent->set_pin_state(extent_pin_state_t::Promoting);
    co_await promote_extent(t, extent);
    size += length;
    if (size >= crimson::common::get_conf<
        Option::size_t>("seastore_lbc_promote_size")) {
      co_return seastar::stop_iteration::yes;
    } else {
      co_return seastar::stop_iteration::no;
    }
  };
  co_await backref_manager->scan_device(t, paddr, func);
}

// 批量重写回收候选，并为逻辑连续的区间传递物理放置建议。
TransactionManager::rewrite_extents_ret TransactionManager::rewrite_extents(
  Transaction &t,
  std::vector<CachedExtentRef> &extents,
  rewrite_gen_t target_generation,
  placement_hint_t hint,
  sea_time_point modify_time)
{
  LOG_PREFIX(TransactionManager::rewrite_extents);
  // 让下一逻辑起点和物理地址提示跨异步迭代保存，初始均为空。
  return seastar::do_with(
    P_ADDR_NULL,
    L_ADDR_NULL,
    [this, &t, target_generation, modify_time, &extents, FNAME, hint]
    (auto &paddr_hint, auto &next_laddr) {
    // 按候选顺序逐个重写，使后一项能使用前一项的结果。
    return trans_intr::do_for_each(
      extents,
      [this, &t, target_generation, modify_time, FNAME,
      &paddr_hint, &next_laddr, hint](auto &extent) {
      {
        // 前面的重写可能已经替换或退役当前候选。
        auto updated = cache->update_extent_from_transaction(t, extent);
        // 已退役的区间不再占用本轮重写工作。
        if (!updated) {
          DEBUGT("extent is already retired, skipping -- {}", t, *extent);
          return rewrite_extent_iertr::now();
        }
        // 用事务内最新版本替换列表中的旧引用。
        extent = updated;
      }
      // the extent may be concurrently being loaded/written by another
      // transaction, wait for that IO to complete before rewriting it
      // to avoid racing with it
      // 等待在途读写结束后再使用节点内容，中断沿事务链传播。
      return trans_intr::make_interruptible(
        extent->wait_io()
      ).then_interruptible(
        [this, &t, target_generation, modify_time, FNAME,
        &paddr_hint, &next_laddr, hint, &extent]() mutable
        -> rewrite_extent_iertr::future<> {
      // 恢复执行时要求节点有效且并非尚待首次提交的新块。
      assert(extent->is_valid() && !extent->is_initial_pending());
      // 只有稳定脏块才询问写入器能否原地覆盖，分段写入器始终拒绝。
      if (extent->is_stable_dirty()) {
        if (epm->can_inplace_rewrite(t, extent)) {
          DEBUGT("delta overwriting extent -- {}", t, *extent);
          // 登记原地重写并结束本轮，不再为该块申请新地址。
          t.add_inplace_rewrite_extent(extent);
          extent->set_inplace_rewrite_generation();
          return rewrite_extent_iertr::now();
        }
	// 非原地路径区分首次修改与已有脏版本的统计。
	if (extent->get_version() == 1 && extent->has_mutation()) {
	  t.get_rewrite_stats().account_n_dirty();
	} else {
	  // extent->get_version() > 1 or DIRTY
	  t.get_rewrite_stats().account_dirty(extent->get_version());
	}
        // 合并增量后的脏块重新从初始代次放置。
        extent->set_target_rewrite_generation(INIT_GENERATION);
      } else {
        // 干净块采用调用方指定的代次、冷热提示和修改时间。
        extent->set_target_rewrite_generation(target_generation, hint);
        ceph_assert(modify_time != NULL_TIME);
        extent->set_modify_time(modify_time);
      }

      // 反向树节点交由所属树维护物理引用。
      if (is_backref_node(extent->get_type())) {
        DEBUGT("rewriting backref extent -- {}", t, *extent);
        return backref_manager->rewrite_extent(t, extent);
      }

      // 根块只需在事务内生成可写副本。
      if (extent->get_type() == extent_types_t::ROOT) {
        DEBUGT("rewriting root extent -- {}", t, *extent);
        cache->duplicate_for_write(t, extent);
        return rewrite_extent_iertr::now();
      }

      // 逻辑区间可利用上一块的物理末尾作为放置建议。
      if (extent->is_logical()) {
        auto ext = extent->template cast<LogicalChildNode>();
        // 逻辑地址不连续就清空建议，避免沿用上一段的位置。
        if (next_laddr != ext->get_laddr()) {
          paddr_hint = P_ADDR_NULL;
        }
        // 保存当前逻辑末尾供下一轮判断连续性。
        next_laddr = (ext->get_laddr() + ext->get_length()).checked_to_laddr();
        // 等本轮分配完成后才计算下一物理地址。
        return rewrite_logical_extent(t, ext, paddr_hint
        ).si_then([&paddr_hint](auto nlextents) {
          // 重写可能拆成多块，最终保留最后一块的末尾。
          for (auto &nlextent : nlextents) {
            paddr_hint = nlextent->get_paddr() + nlextent->get_length();
          }
        });
      } else {
        DEBUGT("rewriting physical extent -- {}", t, *extent);
        // 其余物理索引节点由逻辑地址树重写。
        return lba_manager->rewrite_extent(t, extent);
      }
      });
    });
  });
}
// 在对象前缀内按字节预算降层，分别累计复用影子和重新写出的长度。
TransactionManager::demote_region_ret
TransactionManager::demote_region(
  Transaction &t,
  laddr_t start,
  loffset_t max_proceed_size)
{
  LOG_PREFIX(TransactionManager::demote_region);
  // 以对象前缀限制本轮扫描，避免跨对象驱逐。
  auto prefix = start.get_object_prefix();
  DEBUGT("start demote {}", t, prefix);
  // 从右端越过起点的首个候选开始，覆盖起点落在区间内部的情况。
  auto cursor = co_await lba_manager->upper_bound_right(
    t, start
  ).handle_error_interruptible(
    // 原对象可能已改名，找不到候选时按空范围完成。
    crimson::ct_error::enoent::handle([](auto) {
      // It's possible that there has been no lba mappings left
      // when demoting a region, for example, a temp recovering
      // object may have been renamed, which makes the lba mappings
      // in its own region moved.
      return seastar::make_ready_future<LBACursorRef>();
    }),
    demote_region_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected enoent"));
  // 两种字节计数从零开始，预算耗尽本身不代表已扫完整个对象。
  demote_region_res_t ret{0, 0, false};
  // 没有游标就无需安排任何重写。
  if (!cursor) {
    ret.complete = true;
    co_return ret;
  }
  // 先解析首条映射，另存需要实际迁移的热块。
  auto it = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  std::vector<CachedExtentRef> extents;
  // 每轮开始检查两类累计字节数，最后一个整块可能超过预算。
  while ((ret.demoted_size + ret.evicted_size) < max_proceed_size) {
    // 只有到达树尾或离开对象前缀才标记扫描完成。
    if (it.is_end() || it.get_key().get_object_prefix() != prefix) {
      ret.complete = true;
      break;
    }
    // 跳过间接入口，避免对共享目标重复降层。
    if (it.is_indirect()) {
      it = co_await it.next();
      continue;
    }
    // 已有冷影子时优先复用其物理范围。
    if (it.has_shadow_val()) {
      DEBUGT("demote shadow {}", t, it);
      // 由缓存版本判断影子能否替代热层主节点。
      auto extent = co_await relocate_shadow_extent(t, it);
      // 脏主块无法直接切换到影子，越过该条目继续扫描。
      if (!extent) {
        DEBUGT("{} can't be demoted", t, it);
        it = co_await it.next();
        continue;
      }
      // 复用影子的字节单独记账，再切换树中的主映射。
      ret.demoted_size += extent->get_length();
      auto cursor = co_await lba_manager->demote_extent(
        t, *it.direct_cursor, *extent);
      // 从更新后的条目取得后继，避免继续使用旧叶槽。
      auto nit = co_await resolve_cursor_to_mapping(t, std::move(cursor));
      it = co_await nit.next();
    // 只为没有影子的热层实体安排重写，零预留和冷层实体跳过。
    } else if (!it.is_indirect() && !it.is_zero_reserved() &&
      !epm->is_cold_device(it.get_val().get_device_id())) {
      DEBUGT("demote hot {}", t, it);
      // 按实际区间类型取得可供重写的缓存节点。
      auto extent = co_await read_cursor_by_type(
        t, it.direct_cursor, it.get_extent_type());
      // 累计待驱逐字节并保留引用，扫描结束后批量写出。
      ret.evicted_size += extent->get_length();
      extents.push_back(extent);
      it = co_await it.next();
    } else {
      DEBUGT("skip {}", t, it);
      // 无需迁移的映射也必须推进游标。
      it = co_await it.next();
    }
  }

  // 以超过最高热代次的目标和冷提示提交重写请求，脏块另按重写规则处理。
  co_await rewrite_extents(
    t, extents, epm->get_max_hot_gen() + 1,
    placement_hint_t::COLD,
    seastar::lowres_system_clock::now());

  co_return ret;
}

// 回收分段时核对旧记录仍有多少区间被当前映射引用。
TransactionManager::get_extents_if_live_ret
TransactionManager::get_extents_if_live(
  Transaction &t,
  extent_types_t type,
  paddr_t paddr,
  laddr_t laddr,
  extent_len_t len)
{
  LOG_PREFIX(TransactionManager::get_extents_if_live);
  DEBUGT("{} {}~0x{:x} {} ...", t, type, laddr, len, paddr);

  // This only works with segments to check if alive,
  // as parallel transactions may split the extent at the same time.
  // 此存活检查依赖段标识，随机块地址不能进入。
  ceph_assert(paddr.is_absolute_segmented());

  // 先查本事务可见的缓存，命中可省去树遍历。
  auto extent = co_await cache->get_extent_if_cached(t, paddr, len, type);
  std::list<CachedExtentRef> res;
  // 命中完整的原区间时直接保留该引用。
  if (extent) {
    DEBUGT("{} {}~0x{:x} {} is cached and alive -- {}",
	   t, type, laddr, len, paddr, *extent);
    assert(extent->get_length() == len);
    res.emplace_back(std::move(extent));
  // 逻辑区间可能已被拆分，按原逻辑范围重新枚举当前映射。
  } else if (is_logical_type(type)) {
    auto pin_list = co_await lba_manager->get_cursors(
      t,
      laddr,
      len
    );
    // 记录待清理段号，逐一筛选仍在该段的直接映射。
    auto paddr_seg_id = paddr.as_seg_paddr().get_segment_id();
    for (auto &pin : pin_list) {
      ceph_assert(pin->is_direct());
      DEBUGT("got pin, try read in parallel ... -- {}", t, *pin);
      auto pin_paddr = pin->get_paddr();
      // 已迁往其他地址类型的区间不再占用这个段。
      if (!pin_paddr.is_absolute_segmented()) {
	continue;
      }
      auto &pin_seg_paddr = pin_paddr.as_seg_paddr();
      auto pin_paddr_seg_id = pin_seg_paddr.get_segment_id();
      // auto pin_len = pin->get_length();
      // 段号不同说明当前映射已不属于本次清理目标。
      if (pin_paddr_seg_id != paddr_seg_id) {
	continue;
      }

      // pin may be out of the range paddr~len, consider the following scene:
      // 1. Trans.A writes the final record of Segment S, in which it overwrite
      //    another extent E in the same segment S;
      // 2. Before Trans.A "complete_commit", Trans.B tries to rewrite new
      //    records and roll the segments, which closes Segment S;
      // 3. Before Trans.A "complete_commit", a new cleaner Transaction C tries
      //    to clean the segment;
      //
      // In this scenario, C might see a part of extent E's laddr space mapped
      // to another location within the same segment S.
      //
      // FIXME: this assert should be re-enabled once we have space reclaiming
      //        recognize committed segments: https://tracker.ceph.com/issues/66941
      // ceph_assert(pin_seg_paddr >= paddr &&
      //             pin_seg_paddr.add_offset(pin_len) <= paddr.add_offset(len));
      // 段关闭可能早于末笔提交记账，故同段候选按当前游标读取，不限定旧物理子范围。
      auto ret = co_await read_cursor_by_type(t, std::move(pin), type);
      res.emplace_back(std::move(ret));
    }
    DEBUGT("{} {}~0x{:x} {} is alive as {} extents",
	   t, type, laddr, len, paddr, res.size());
  } else {
    // 物理树节点由逻辑地址管理器按树结构验证是否仍被引用。
    auto ext = co_await lba_manager->get_physical_extent_if_live(
      t,
      type,
      paddr,
      laddr,
      len
    );
    // 仅把验证存活的物理节点交给重写阶段。
    if (ext) {
      DEBUGT("{} {}~0x{:x} {} is absent and alive as physical extent -- {}",
	     t, type, laddr, len, paddr, *ext);
      res.emplace_back(std::move(ext));
    } else {
      DEBUGT("{} {}~0x{:x} {} is not alive as physical extent",
	     t, type, laddr, len, paddr);
    }
  }
  // 空列表表示这次核对没有需要搬走的区间。
  co_return res;
}

// 显式关闭由调用者等待，析构本身只依赖成员释放资源。
TransactionManager::~TransactionManager() {}

// 根据数据层和可选缓存层的设备后端装配分片事务管理器。
TransactionManagerRef make_transaction_manager(
    Device *primary_device,
    const std::vector<Device*> &cache_devices,
    const std::vector<Device*> &data_devices,
    shard_stats_t& shard_stats,
    store_index_t store_index,
    bool is_test)
{
  LOG_PREFIX(make_transaction_manager);
  // 分别读取热层和冷层的重写代次数，用于划分放置范围。
  rewrite_gen_t hot_tier_generations = crimson::common::get_conf<uint64_t>(
    "seastore_cache_device_generations");
  rewrite_gen_t cold_tier_generations = crimson::common::get_conf<uint64_t>(
    "seastore_data_device_generations");
  // 放置管理器按分片索引管理两层资源。
  auto epm = std::make_unique<ExtentPlacementManager>(
    hot_tier_generations, cold_tier_generations, store_index);
  // 缓存使用同一放置层，逻辑树和反向树共享此缓存。
  auto cache = std::make_unique<Cache>(*epm, store_index);
  auto lba_manager = lba::create_lba_manager(*cache, store_index);
  // 为分段和随机块设备分别准备数据层管理器组。
  auto sms = std::make_unique<SegmentManagerGroup>();
  auto rbs = std::make_unique<RBMDeviceGroup>();
  auto backref_manager = create_backref_manager(*cache);
  // 缓存层设备组按需创建，空指针表示未选用该组。
  SegmentManagerGroupRef cache_sms = nullptr;
  RBMDeviceGroupRef cache_rbs = nullptr;
  // 以设备编号登记分段空间提供者，初始各槽为空。
  std::vector<SegmentProvider*> segment_providers_by_id{DEVICE_ID_MAX, nullptr};
  // 尚未遇到数据设备时后端未定，段长零表示还没有参照值。
  backend_type_t data_backend_type = backend_type_t::NONE;
  segment_off_t segment_size = 0;
  // 遍历数据设备，首台确定本层后端，其余设备必须一致。
  for (auto &device : data_devices) {
    auto d_backend_type = device->get_backend_type();
    if (data_backend_type == backend_type_t::NONE) {
      data_backend_type = d_backend_type;
    }
    ceph_assert(data_backend_type == d_backend_type);
    INFO("data device backend: {}", d_backend_type);

    // 分段设备直接加入段管理器组。
    if (d_backend_type == backend_type_t::SEGMENTED) {
      auto sm = static_cast<SegmentManager*>(device);
      // 首段长度作为本层基准，禁止同层混用不同段长。
      if (segment_size == 0) {
        segment_size = sm->get_segment_size();
      }
      ceph_assert(segment_size == sm->get_segment_size());
      sms->add_segment_manager(sm);
    } else {
      assert(d_backend_type != backend_type_t::NONE);
      // 随机块设备各自包装为块管理器，再移交设备组。
      auto rbm = std::make_unique<BlockRBManager>(
        static_cast<RBMDevice*>(device), "", is_test);
      rbs->add_rb_manager(std::move(rbm));
    }
  }

  // 缓存层独立选型，重新确定本层的段长基准。
  backend_type_t cache_backend_type = backend_type_t::NONE;
  segment_size = 0;
  // 逐台核对缓存设备类型和后端是否符合组内约束。
  for (auto &dev : cache_devices) {
    auto dtype = dev->get_device_type();
    ceph_assert(dtype == device_type_t::SSD ||
                dtype == device_type_t::EPHEMERAL_MAIN);
    auto c_backend_type = dev->get_backend_type();
    // 第一台缓存设备决定日志优先采用的后端。
    if (cache_backend_type == backend_type_t::NONE) {
      cache_backend_type = c_backend_type;
    }
    ceph_assert(cache_backend_type == c_backend_type);
    // 分段缓存层在首台设备到来时创建独立管理器组。
    if (c_backend_type == backend_type_t::SEGMENTED) {
      if (!cache_sms) {
        cache_sms = std::make_unique<SegmentManagerGroup>();
      }
      INFO("add {} to cache segment backend", device_id_printer_t{dev->get_device_id()});
      auto sm = static_cast<SegmentManager*>(dev);
      // 缓存设备间段长必须相同，无须沿用数据层段长。
      if (segment_size == 0) {
        segment_size = sm->get_segment_size();
      }
      ceph_assert(segment_size == sm->get_segment_size());
      // 把该设备加入热层分段分配范围。
      cache_sms->add_segment_manager(sm);
    } else {
      assert(c_backend_type != backend_type_t::NONE);
      // 随机块缓存设备也逐台建立独立块管理器。
      auto rbm = std::make_unique<BlockRBManager>(
      static_cast<RBMDevice*>(dev), "", is_test);
      // 仅存在随机块缓存设备时才创建对应设备组。
      if (!cache_rbs) {
        cache_rbs = std::make_unique<RBMDeviceGroup>();
      }
      INFO("add {} to cache rbm backend", device_id_printer_t{dev->get_device_id()});
      // 设备组接管块管理器的生命周期。
      cache_rbs->add_rb_manager(std::move(rbm));
    }
  }

  // 有缓存层就由缓存层承载日志，否则使用数据层后端。
  auto journal_backend_type =
    (cache_backend_type == backend_type_t::NONE)
      ? data_backend_type : cache_backend_type;
  // 裁剪器以字节表示一次滚动的容量和起始偏移。
  device_off_t roll_size;
  device_off_t roll_start;
  // 分段日志按日志所在层的一整个段滚动。
  if (journal_backend_type == backend_type_t::SEGMENTED) {
    // 优先读取缓存组段长，无缓存时取数据组段长。
    if (!cache_devices.empty()) {
      roll_size = static_cast<SegmentManager*>(
        cache_devices.front())->get_segment_size();
    } else {
      roll_size = static_cast<SegmentManager*>(
        data_devices.front())->get_segment_size();
    }
    // 分段地址的段内偏移从零开始。
    roll_start = 0;
  } else {
    random_block_device::RBMDevice* rbm_dev = nullptr;
    // 环形日志从实际承载日志的设备组读取分片布局。
    if (!cache_devices.empty()) {
      rbm_dev = static_cast<random_block_device::RBMDevice*>(
        cache_devices.front());
    } else {
      rbm_dev = static_cast<random_block_device::RBMDevice*>(
        data_devices.front());
    }

    // 首块存放日志头，记录区容量须扣除这个块。
    roll_size = rbm_dev->get_journal_size() - rbm_dev->get_block_size();
    // see CircularBoundedJournal::get_records_start()
    // 分片日志起点越过头块后才是记录回绕位置。
    roll_start = rbm_dev->get_shard_journal_start() + rbm_dev->get_block_size();
    // 校验容量可表示、记录区不越界且起点和长度均按设备块对齐。
    ceph_assert_always(roll_size <= DEVICE_OFF_MAX);
    ceph_assert_always((std::size_t)roll_size + roll_start <=
                       rbm_dev->get_available_size());
    ceph_assert(roll_size % rbm_dev->get_block_size() == 0);
    ceph_assert(roll_start % rbm_dev->get_block_size() == 0);
  }

  bool cleaner_is_detailed;
  SegmentCleaner::config_t cleaner_config;
  JournalTrimmerImpl::config_t trimmer_config;
  if (is_test) {
    cleaner_is_detailed = true;
    cleaner_config = SegmentCleaner::config_t::get_test();
    trimmer_config = JournalTrimmerImpl::config_t::get_test(
        roll_size, journal_backend_type);
  } else {
    // 生产路径使用默认清理配置，裁剪阈值按日志容量及后端确定。
    cleaner_is_detailed = false;
    cleaner_config = SegmentCleaner::config_t::get_default();
    trimmer_config = JournalTrimmerImpl::config_t::get_default(
        roll_size, journal_backend_type);
  }

  // 数据层为随机块且缓存层缺省或同为随机块时才是纯随机块布局。
  bool pure_rbm_backend =
    (cache_backend_type == backend_type_t::RANDOM_BLOCK ||
     cache_backend_type == backend_type_t::NONE) &&
    (data_backend_type == backend_type_t::RANDOM_BLOCK);
  // 混合布局仍需分配尾，只有未强制维护反向引用的纯随机块布局才只看脏尾。
  auto journal_trimmer = JournalTrimmerImpl::create(
      store_index,
      *backref_manager, trimmer_config,
      journal_backend_type, roll_start, roll_size,
      !pure_rbm_backend
        || crimson::common::get_conf<bool>(
            "seastore_lbc_test_stress")
    );

  // 数据回收器和日志分别构造，可选缓存层另持一个回收器。
  AsyncCleanerRef cleaner;
  JournalRef journal;

  AsyncCleanerRef cache_cleaner = nullptr;

  // 数据层独立选择回收方式，即使日志在另一层也要建立回收器。
  if (data_backend_type == backend_type_t::SEGMENTED) {
    ceph_assert(sms);
    // 分段回收器接管数据段组，使用放置层的日志外段序号分配器。
    cleaner = SegmentCleaner::create(
      store_index,
      cleaner_config,
      std::move(sms),
      *backref_manager,
      epm->get_ool_segment_seq_allocator(),
      // 无缓存时数据层覆盖热代次，有缓存时其最高代次计入冷层。
      ((cache_backend_type == backend_type_t::NONE)
        ? hot_tier_generations - 1
        : hot_tier_generations + cold_tier_generations - 1),
      cleaner_is_detailed,
      !cache_devices.empty() /*if we have cache devices, data devices are
                               considered cold*/);
    auto segment_cleaner = static_cast<SegmentCleaner*>(cleaner.get());
    // 为该组每台设备登记同一个分段回收器。
    for (auto id : segment_cleaner->get_device_ids()) {
      segment_providers_by_id[id] =
        static_cast<SegmentProvider*>(segment_cleaner);
    }
    // 无缓存时数据层同时承担日志空间管理。
    if (cache_backend_type == backend_type_t::NONE) {
      segment_cleaner->set_journal_trimmer(*journal_trimmer);
      // 分段日志从该回收器取得段，并共享裁剪进度。
      journal = journal::make_segmented(
        store_index,
        *segment_cleaner,
        *journal_trimmer,
        // 此分支已确认没有缓存层，启动分配扫描参数为假。
        cache_backend_type == backend_type_t::RANDOM_BLOCK);
    }
  } else {
    ceph_assert(rbs);
    // 随机块回收器接管块设备组，并借用两棵地址树。
    cleaner = RBMCleaner::create(
      store_index,
      std::move(rbs),
      *backref_manager,
      *lba_manager,
      cleaner_is_detailed,
      !cache_devices.empty() /*if we have cache devices, data devices are
                               considered cold*/);
    // 没有缓存层时直接在主随机块设备上创建有界环形日志。
    if (cache_backend_type == backend_type_t::NONE) {
      journal = journal::make_circularbounded(
        store_index,
        *journal_trimmer,
        static_cast<random_block_device::RBMDevice*>(primary_device),
        "");
    }
  }

  // 分段缓存组与随机块缓存组互斥，缓存层存在时接管日志。
  if (cache_sms) {
    assert(!cache_rbs);
    // 缓存分段回收器只覆盖热层的代次范围。
    auto segment_cleaner = SegmentCleaner::create(
      store_index,
      cleaner_config,
      std::move(cache_sms),
      *backref_manager,
      epm->get_ool_segment_seq_allocator(),
      hot_tier_generations - 1,
      cleaner_is_detailed,
      false);
    // 按缓存设备编号登记热层段提供者。
    for (auto id : segment_cleaner->get_device_ids()) {
      segment_providers_by_id[id] =
        static_cast<SegmentProvider*>(segment_cleaner.get());
    }
    // 把裁剪器挂到真正提供日志段的热层回收器。
    segment_cleaner->set_journal_trimmer(*journal_trimmer);
    // 热层使用分段日志，数据层为随机块时启用启动分配扫描。
    journal = journal::make_segmented(
      store_index,
      *segment_cleaner,
      *journal_trimmer,
      data_backend_type == backend_type_t::RANDOM_BLOCK);
    // 转移回收器所有权，日志继续引用同一实例。
    cache_cleaner = std::move(segment_cleaner);
  // 随机块缓存层配套独立的块回收器和环形日志。
  } else if (cache_rbs) {
    cache_cleaner = RBMCleaner::create(
      store_index,
      std::move(cache_rbs),
      *backref_manager,
      *lba_manager,
      cleaner_is_detailed,
      false);
    // 环形日志绑定主设备，布局由前面计算的分片记录区决定。
    journal = journal::make_circularbounded(
      store_index,
      *journal_trimmer,
      static_cast<random_block_device::RBMDevice*>(primary_device),
      "");
  }
  // 有缓存层时按主层、冷层顺序移交两个回收器。
  if (cache_backend_type != backend_type_t::NONE) {
    epm->init(std::move(journal_trimmer),
              std::move(cache_cleaner),
              std::move(cleaner),
              cache->get_extent_pinboard());
  } else {
    // 单层布局只传数据回收器，冷层位置留空。
    epm->init(std::move(journal_trimmer),
              std::move(cleaner),
              nullptr,
              cache->get_extent_pinboard());
  }
  // 记录主设备供后续查询块大小和选择放置位置。
  epm->set_primary_device(primary_device);

  INFO("main backend type: {}, cold tier: {}",
    epm->get_main_backend_type(), (bool)cache_cleaner);
  // 返回独占各组件的管理器，分片统计仍由外层持有。
  return std::make_unique<TransactionManager>(
    std::move(journal),
    std::move(cache),
    std::move(lba_manager),
    std::move(epm),
    std::move(backref_manager),
    shard_stats);
}

// 跨对象克隆时复制指定字节范围，并返回最后一个新映射的后继。
TransactionManager::clone_iertr::future<LBAMapping>
TransactionManager::copy_extent_range(
  Transaction &t,
  LBAMapping mapping,
  LBAMapping pos,
  laddr_t dst_laddr,
  extent_len_t clone_offset,
  extent_len_t clone_len)
{
  LOG_PREFIX(TransactionManager::copy_extent_range);
  // 仅支持对象数据块，切片不得越过入口的可见长度。
  ceph_assert(mapping.get_extent_type() ==
              extent_types_t::OBJECT_DATA_BLOCK);
  ceph_assert(clone_offset + clone_len <= mapping.get_length());
  SUBDEBUGT(seastore_tm,
    "copy {} 0x{:x}~0x{:x} -> {}",
    t, mapping, clone_offset, clone_len, dst_laddr);
  // 指定映射内偏移读取，间接入口由读路径换算底层位置。
  auto read = co_await read_pin<ObjectDataBlock>(
    t, mapping, clone_offset, clone_len);
  // 取出恰好需要复制的字节，避免带入同一底层块的其他内容。
  auto bl = read.get_range(clone_offset, clone_len);
  ceph_assert(bl.length() == clone_len);
  // 在目标固定地址按设备块对齐要求分配独立存储。
  auto exts = co_await alloc_data_extents<ObjectDataBlock>(
    t,
    laddr_hint_t::create_as_fixed(dst_laddr, get_block_size()),
    clone_len,
    std::move(pos)
  ).handle_error_interruptible(
    clone_iertr::pass_further{},
    // 此调用约定空间应已满足，空间不足按断言失败处理。
    crimson::ct_error::enospc::assert_failure(
      "unexpected enospc during cross-object clone_range")
  );
  auto iter = bl.cbegin();
  extent_len_t copied = 0;
  // 按分配顺序填充目标块，每个块都应紧接已复制范围。
  for (auto &extent : exts) {
    ceph_assert(extent->get_laddr() ==
                (dst_laddr + copied).checked_to_laddr());
    // 从同一缓冲迭代器连续消费当前块长度的字节。
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
    copied += extent->get_length();
  }
  // 核对所有目标块正好容纳请求长度。
  ceph_assert(copied == clone_len);
  // 以最后一个新节点重查树位置，刚分配的条目必须存在。
  auto last = co_await get_pin(t, *exts.back()
  ).handle_error_interruptible(
    clone_iertr::pass_further{},
    crimson::ct_error::enoent::assert_failure(
      "cloned extent missing")
  );
  // 返回其后继，供下一段继续插入。
  co_return co_await last.next();
}

// 在源和目标基址的相同偏移处逐段克隆，并报告是否共享过实体直接映射。
TransactionManager::clone_ret TransactionManager::clone_range(
  Transaction &t,
  laddr_t src_base,
  laddr_t dst_base,
  extent_len_t offset,
  extent_len_t len,
  LBAMapping pos,
  LBAMapping mapping,
  bool updateref)
{
  LOG_PREFIX(TransactionManager::clone_range);
  // 先刷新目标插入位置和源映射，消除前序树修改的影响。
  co_await pos.co_refresh();
  mapping = co_await mapping.refresh();
  SUBDEBUGT(seastore_tm,
    "src_base={}, dst_base={}, {}~{}, mapping={}, pos={}, updateref={}",
    t, src_base, dst_base, offset, len, mapping, pos, updateref);
  // 剩余字节控制循环，克隆进度从请求偏移而非零开始。
  auto left = len;
  bool shared_direct = false;
  auto cloned_to = offset;
  // 每轮只处理当前源映射与剩余请求重合的一段。
  while (left != 0) {
    // 将相对源基址的进度换算成映射内字节偏移。
    auto src_offset = src_base.template get_byte_distance<
      extent_len_t>(mapping.get_key());
    ceph_assert(cloned_to >= src_offset);
    extent_len_t clone_offset = cloned_to - src_offset;
    extent_len_t clone_len = mapping.get_length() - clone_offset;
    // 尾段截到请求末尾，不能把整个源块都克隆过去。
    clone_len = std::min(clone_len, left);
    left -= clone_len;
    // 目标键使用对象内累计偏移，保持源和目标布局对应。
    auto dst_laddr = (dst_base + cloned_to).checked_to_laddr();
    // 零映射只复制预留语义，无须分配实体或增加共享引用。
    if (!mapping.is_indirect() && mapping.get_val().is_zero()) {
      // 在目标插入等长、同类型的零预留。
      auto r = co_await reserve_region(
        t,
        std::move(pos),
        dst_laddr,
        clone_len,
        mapping.get_extent_type()
      ).handle_error_interruptible(
        clone_iertr::pass_further{},
        crimson::ct_error::assert_all("unexpected error")
      );
      assert(dst_laddr == r.get_key());
      // 预留成功后推进字节进度和两端游标。
      cloned_to += clone_len;
      pos = co_await r.next();
      mapping = co_await mapping.next();
      continue;
    }
    // An indirect mapping records only a local_clone_id. Rebuilding its
    // source laddr (pladdr_t::build_laddr) keeps the destination's object
    // id, so it can point at another snapshot of the same object and at
    // nothing else. EC rollback clones a head ghobject onto a generation
    // ghobject; those get different local_object_ids, and the rebuilt key
    // falls outside the source extent (get_intermediate_offset asserts).
    // Copy the bytes into a direct mapping instead of sharing.
    // 对象前缀不同时间接键无法表示源对象，改走独立复制。
    if (mapping.get_key().get_object_prefix() !=
        dst_laddr.get_object_prefix()) {
      // 复制返回新的目标插入位置，源仍按原映射前进。
      pos = co_await copy_extent_range(
        t, mapping, std::move(pos), dst_laddr, clone_offset, clone_len);
      cloned_to += clone_len;
      mapping = co_await mapping.next();
      continue;
    }
    // 只有同对象共享路径遇到实体直接条目才置位此结果。
    if (mapping.is_real()) {
      shared_direct = true;
    }
    // 在同对象内建立间接入口，是否增加底层引用由调用者决定。
    auto ret = co_await clone_pin(
      t, std::move(pos), std::move(mapping),
      (dst_base + cloned_to).checked_to_laddr(),
      clone_offset, clone_len, updateref);
    // 使用克隆操作返回的两个新视图继续遍历。
    cloned_to += clone_len;
    pos = co_await ret.cloned_mapping.next();
    mapping = co_await ret.orig_mapping.next();
  }
  // 将共享标记与下一插入位置一并交还调用者。
  co_return clone_range_ret_t{shared_direct, std::move(pos)};
}

// 删除完全落入指定范围的条目，返回停止处的映射。
TransactionManager::punch_mappings_ret TransactionManager::remove_mappings_in_range(
  Transaction &t,
  laddr_t start,
  objaddr_t unaligned_len,
  LBAMapping first_mapping,
  remove_mappings_param_t params)
{
  LOG_PREFIX(TransactionManager::remove_mappings_in_range);
  // 调用方已定位首条候选，先刷新到当前树版本。
  auto mapping = co_await first_mapping.refresh();
  SUBDEBUGT(seastore_tm, "{}~{}, first_mapping: {}",
    t, start, unaligned_len, mapping);
  // 从起点及其右侧逐条检查，遇到树尾即停。
  while (!mapping.is_end()) {
    assert(mapping.get_key() >= start);
    auto mapping_end = (mapping.get_key() + mapping.get_length()
      ).checked_to_laddr();
    // 跨越未对齐右边界的条目留给调用者做局部处理。
    if (mapping_end > start + unaligned_len) {
      break;
    }
    // 保留实体直接映射时只移动游标，不改变引用数。
    if (params.skip_direct_mapping && mapping.is_real()) {
      mapping = co_await mapping.next();
      continue;
    }
    // 级联删除同时处理底层引用，零预留也通过普通删除路径清除。
    if (params.cascade_remove_on_indirect ||
 mapping.is_zero_reserved()) {
      // 删除结果已包含下一位置，不能再额外前进一步。
      mapping = co_await remove(t, std::move(mapping)
      ).handle_error_interruptible(
 punch_mappings_iertr::pass_further{},
 crimson::ct_error::assert_all(
   "remove_mappings_in_range hit invalid error"
 )
      );
    } else {
      // 非级联路径要求当前条目为间接入口，保留底层计数。
      mapping = co_await _remove_indirect_mapping_only(
 t, std::move(mapping)
      ).handle_error_interruptible(
 punch_mappings_iertr::pass_further{},
 crimson::ct_error::assert_all(
   "remove_mappings_in_range hit invalid error"
 )
      );
    }
  }
  // 返回首条未覆盖的映射或树尾，便于调用方继续处理。
  co_return mapping;
}

}
