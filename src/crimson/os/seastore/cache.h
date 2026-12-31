// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <unordered_map>

#include "seastar/core/shared_future.hh"

#include "include/buffer.h"

#include "crimson/common/errorator.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/backref_entry.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/extent_placement_manager.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/root_block.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/segment_manager.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/linked_tree_node.h"
#include "crimson/os/seastore/extent_pinboard.h"

namespace crimson::os::seastore::backref {
class BtreeBackrefManager;
}

namespace crimson::os::seastore {

class BackrefManager;
class SegmentProvider;

/**
 * Cache
 *
 * This component is responsible for buffer management, including
 * transaction lifecycle.
 *
 * Seastore transactions are expressed as an atomic combination of
 * 1) newly written blocks
 * 2) logical mutations to existing physical blocks
 *
 * See record_t
 *
 * As such, any transaction has 3 components:
 * 1) read_set: references to extents read during the transaction
 *       See Transaction::read_set
 * 2) write_set: references to extents to be written as:
 *    a) new physical blocks, see Transaction::fresh_block_list
 *    b) mutations to existing physical blocks,
 *       see Transaction::mutated_block_list
 * 3) retired_set: extent refs to be retired either due to 2b or
 *    due to releasing the extent generally.

 * In the case of 2b, the CachedExtent will have been copied into
 * a fresh CachedExtentRef such that the source extent ref is present
 * in the read set and the newly allocated extent is present in the
 * write_set.
 *
 * A transaction has 3 phases:
 * 1) construction: user calls Cache::get_transaction() and populates
 *    the returned transaction by calling Cache methods
 * 2) submission: user calls Cache::try_start_transaction().  If
 *    succcessful, the user may construct a record and submit the
 *    transaction to the journal.
 * 3) completion: once the transaction is durable, the user must call
 *    Cache::complete_commit() with the block offset to complete
 *    the transaction.
 *
 * Internally, in phase 1, the fields in Transaction are filled in.
 * - reads may block if the referenced extent is being written
 * - once a read obtains a particular CachedExtentRef for a paddr_t,
 *   it'll always get the same one until overwritten
 * - once a paddr_t is overwritten or written, subsequent reads of
 *   that addr will get the new ref
 *
 * In phase 2, if all extents in the read set are valid (not expired),
 * we can commit (otherwise, we fail and the user must retry).
 * - Expire all extents in the retired_set (they must all be valid)
 * - Remove all extents in the retired_set from Cache::extents
 * - Mark all extents in the write_set wait_io(), add promises to
 *   transaction
 * - Merge Transaction::write_set into Cache::extents_index
 *
 * After phase 2, the user will submit the record to the journal.
 * Once complete, we perform phase 3:
 * - For each CachedExtent in block_list, call
 *   CachedExtent::complete_initial_write(paddr_t) with the block's
 *   final offset (inferred from the extent's position in the block_list
 *   and extent lengths).
 * - For each block in mutation_list, call
 *   CachedExtent::delta_written(paddr_t) with the address of the start
 *   of the record
 * - Complete all promises with the final record start paddr_t
 *
 *
 * Cache logs
 *
 * levels:
 * - INFO: major initiation, closing operations
 * - DEBUG: major extent related operations, INFO details
 * - TRACE: DEBUG details
 * - seastore_t logs
 */
// 缓存为事务选择可见版本，在日志准备与完成之间协调区间引用、读写等待和空间记账。
class Cache : public ExtentTransViewRetriever {
public:
  // 借用分片的放置管理器，存储实例编号用于区分同一分片上的缓存。
  Cache(ExtentPlacementManager &epm, store_index_t store_index);
  // 销毁前应已解除启动索引中的所有链接。
  ~Cache();

  cache_stats_t get_stats(bool report_detail, double seconds) const;

  /// Creates empty transaction by source
  // 创建带来源、缓存提示和独立标识的事务，弱模式仅供只读使用。
  TransactionRef create_transaction(
      Transaction::src_t src,
      const char* name,
      cache_hint_t cache_hint,
      bool is_weak) {
    LOG_PREFIX(Cache::create_transaction);

    ++(get_by_src(stats.trans_created_by_src, src));

    // 初始使用占位排序句柄，事务同时持有析构时回调缓存的闭包。
    auto ret = boost::intrusive_ptr(new Transaction(
      get_dummy_ordering_handle(),
      is_weak,
      src,
      // 缓存须比事务活得更久，最后一份事务引用释放时仍会回到这里。
      [this](Transaction& t) {
        return on_transaction_destruct(t);
      },
      // 先递增再分配标识，区间据此区分不同事务的私有视图。
      ++next_id,
      cache_hint)
    );
    // 记录当前失效代数，普通读者只在代数变化后重新检查已读对象。
    ret->set_invalidation_epoch(&invalidation_epoch);
    SUBDEBUGT(seastore_t, "created name={}, source={}, is_weak={}",
              *ret, name, src, is_weak);
    assert(!is_weak || src == Transaction::src_t::READ);
    return ret;
  }

  /// Declare ref retired in t
  // 让事务按区间状态撤销私有写入，或登记待提交时退役的稳定版本。
  void retire_extent(Transaction &t, CachedExtentRef ref) {
    LOG_PREFIX(Cache::retire_extent);
    SUBDEBUGT(seastore_cache, "retire extent -- {}", t, *ref);
    t.add_present_to_retired_set(ref);
  }

  // 已知旧地址却没有缓存对象时，用具体类型的占位对象表达退役。
  template <typename T, typename Func>
  TCachedExtentRef<T> retire_absent_extent_addr(
    Transaction &t,
    laddr_t laddr,
    paddr_t paddr,
    extent_len_t length,
    Func &&extent_init_func) {
    LOG_PREFIX(Cache::retire_absent_extent_addr);
    SUBDEBUGT(seastore_cache, "retire {}~0x{:x} laddr={}",
      t, paddr, length, laddr);
    // 初始化原映射所需的链接并登记访问，无需读取这段物理内容。
    auto ext = alloc_absent_extent<T>(
      t, paddr, length, 0, length, std::move(extent_init_func));
    SUBDEBUGT(seastore_cache, "retire {}", t, *ext);
    // The placeholder is visible to concurrent transactions (it is added to
    // the read set and, for the direct extent, linked into the LBA tree), so
    // mirror it in the laddr index; the retire commit erases it again.
    // Extents that are not is_laddr_indexed() and shadow copies are skipped
    // by laddr_index_insert.
    // 初始化回调可把占位对象标为影子，此时逻辑地址入口仍留给直接映射。
    laddr_index_insert(laddr, ext);
    // 本事务从此按退役处理，空间释放要等日志回调。
    retire_extent(t, ext);
    return ext;
  }

  /**
   * get_root
   *
   * returns ref to current root or t.root if modified in t
   */
  // 读取根沿用可中断的事务错误通道。
  using get_root_iertr = base_iertr;
  // 异步返回强引用，保证访问期间根对象存活。
  using get_root_ret = get_root_iertr::future<RootBlockRef>;
  // 首次读取固定事务根，返回前等待该版本的在途操作。
  get_root_ret get_root(Transaction &t);

  /**
   * get_root_fast
   *
   * returns t.root and assume it is already present/read in t
   */
  // 仅供事务已经绑定根的路径同步取引用，这里不再等待写入。
  RootBlockRef get_root_fast(Transaction &t) {
    LOG_PREFIX(Cache::get_root_fast);
    SUBTRACET(seastore_cache, "root already on t -- {}", t, *t.root);
    assert(t.root);
    return t.root;
  }

  /**
   * get_extent_if_cached
   *
   * Returns extent at offset if in cache
   */
  // 缓存探测可能要补读已有对象，保留读取错误和事务中断语义。
  using get_extent_if_cached_iertr = base_iertr;
  // 空引用表示没有符合地址和长度条件的可用对象。
  using get_extent_if_cached_ret =
    get_extent_if_cached_iertr::future<CachedExtentRef>;
  // 探测现有区间，允许补齐已有对象的内容，但不为缺失地址创建对象。
  get_extent_if_cached_ret get_extent_if_cached(
    Transaction &t,
    paddr_t paddr,
    extent_len_t len,
    extent_types_t type) {
    LOG_PREFIX(Cache::get_extent_if_cached);
    const auto t_src = t.get_src();
    CachedExtentRef ret;
    // 事务先查写集再查退役集，同址重映射时优先使用新映射。
    auto result = t.get_extent(paddr, &ret);
    cache_access_stats_t& access_stats = get_by_ext(
      get_by_src(stats.access_by_src_ext, t_src),
      type);
    // 已退役时不能回退到共享缓存，否则会重新暴露旧版。
    if (result == Transaction::get_extent_ret::RETIRED) {
      SUBDEBUGT(seastore_cache,
        "{} {}~0x{:x} is retired on t",
        t, type, paddr, len);
      return get_extent_if_cached_iertr::make_ready_future<CachedExtentRef>();
    } else if (result == Transaction::get_extent_ret::PRESENT) {
      // 起点相同但长度不同不能作为本次整段命中。
      if (ret->get_length() != len) {
        SUBDEBUGT(seastore_cache,
          "{} {}~0x{:x} is present on t with inconsistent length 0x{:x} -- {}",
          t, type, paddr, len, ret->get_length(), *ret);
        return get_extent_if_cached_iertr::make_ready_future<CachedExtentRef>();
      }

      // 长度匹配后还要求类型吻合，后续将按该类型解释内容。
      ceph_assert(ret->get_type() == type);

      if (ret->is_stable()) {
        if (ret->is_stable_dirty()) {
          ++access_stats.trans_dirty;
          ++stats.access.trans_dirty;
        } else {
          assert(ret->is_stable_clean());
          ++access_stats.trans_lru;
          ++stats.access.trans_lru;
        }
      } else {
        ++access_stats.trans_pending;
        ++stats.access.trans_pending;
      }

      // 命中对象可能只装入部分数据，这个接口需要补齐整个区间。
      if (!ret->is_fully_loaded()) {
        SUBDEBUGT(seastore_cache,
          "{} {}~0x{:x} is present on t without fully loaded -- {}",
          t, type, paddr, len, *ret);
        // 补读期间允许事务被中断，底层读取持有区间引用。
        return trans_intr::make_interruptible(
          do_read_extent_maybe_partial<CachedExtent>(
            ret->cast<CachedExtent>(), 0, ret->get_length(), &t_src));
      }

      SUBTRACET(seastore_cache,
        "{} {}~0x{:x} is present on t -- {}",
        t, type, paddr, len, *ret);
      // 缓冲区已覆盖全长也可能仍在填充，等共享通知后再返回。
      return ret->wait_io().then([ret] {
        return get_extent_if_cached_iertr::make_ready_future<CachedExtentRef>(ret);
      });
    } // result == Transaction::get_extent_ret::ABSENT

    // 事务没有该地址时，只用绝对地址探测启动索引。
    assert(paddr.is_absolute());
    // get_extent_ret::ABSENT from transaction
    ret = query_cache(paddr);
    // 物理索引未命中就返回空，调用方决定是否另走读取路径。
    if (!ret) {
      SUBDEBUGT(seastore_cache,
        "{} {}~0x{:x} is absent in cache",
        t, type, paddr, len);
      return get_extent_if_cached_iertr::make_ready_future<CachedExtentRef>();
    }

    // 索引按起始位置查询，仍须单独核实映射长度。
    if (ret->get_length() != len) {
      SUBDEBUGT(seastore_cache,
        "{} {}~0x{:x} is present in cache with inconsistent length 0x{:x} -- {}",
        t, type, paddr, len, ret->get_length(), *ret);
      return get_extent_if_cached_iertr::make_ready_future<CachedExtentRef>();
    }

    ceph_assert(ret->get_type() == type);

    if (ret->is_stable_dirty()) {
      ++access_stats.cache_dirty;
      ++stats.access.cache_dirty;
    } else {
      assert(ret->is_stable_clean());
      ++access_stats.cache_lru;
      ++stats.access.cache_lru;
    }

    // 在等待之前跟踪稳定版本，使并发替换能被普通读者发现。
    t.add_to_read_set(ret);
    // 用本次事务的缓存提示更新完整范围的驻留策略。
    touch_extent_fully(*ret, &t_src, t.get_cache_hint());
    // 索引命中只保证对象存在，缺失的字节仍须从设备读取。
    if (!ret->is_fully_loaded()) {
      SUBDEBUGT(seastore_cache,
        "{} {}~0x{:x} is present without fully loaded in cache -- {}",
        t, type, paddr, len, *ret);
      return trans_intr::make_interruptible(
        do_read_extent_maybe_partial<CachedExtent>(
          ret->cast<CachedExtent>(), 0, ret->get_length(), &t_src));
    }

    // present in cache(fully loaded)
    SUBDEBUGT(seastore_cache,
      "{} {}~0x{:x} is present in cache -- {}",
      t, type, paddr, len, *ret);
    // 持有当前版本直到在途操作结束，避免等待期间引用消失。
    return ret->wait_io().then([ret] {
      return get_extent_if_cached_iertr::make_ready_future<
        CachedExtentRef>(ret);
    });
  }

  /**
   * get_caching_extent
   *
   * returns ref to extent at offset~length of type T either from
   * - t if modified by t
   * - extent_set if already in cache
   * - disk
   *
   * t *must not* have retired offset
   *
   * Note, the current implementation leverages parent-child
   * pointers in LBA instead, so it should only be called in tests.
   *
   * This path won't be accounted by the cache_access_stats_t.
   */
  // 区间读取使用事务可中断的错误类型。
  using get_extent_iertr = base_iertr;
  // 按已知具体类型取得完整区间，允许从设备加载缺失内容。
  template <typename T>
  get_extent_iertr::future<TCachedExtentRef<T>>
  get_caching_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length) {
    CachedExtentRef ret;
    LOG_PREFIX(Cache::get_caching_extent);
    const auto t_src = t.get_src();
    // 优先查看事务私有映射，再考虑启动索引或设备。
    auto result = t.get_extent(offset, &ret);
    // 本接口要求地址仍可访问，读已退役对象属于调用错误。
    if (result == Transaction::get_extent_ret::RETIRED) {
      SUBERRORT(seastore_cache, "{} {}~0x{:x} is retired on t -- {}",
                t, T::TYPE, offset, length, *ret);
      ceph_abort_msg("impossible");
    } else if (result == Transaction::get_extent_ret::PRESENT) {
      assert(ret->get_length() == length);
      // 已有完整缓冲区时仍需等当前读写操作完成。
      if (ret->is_fully_loaded()) {
        SUBTRACET(seastore_cache, "{} {}~0x{:x} is present on t -- {}",
                  t, T::TYPE, offset, length, *ret);
        return ret->wait_io().then([ret] {
	  return seastar::make_ready_future<TCachedExtentRef<T>>(
            ret->cast<T>());
        });
      } else {
        SUBDEBUGT(seastore_cache,
            "{} {}~0x{:x} is present on t without fully loaded, reading ... -- {}",
            t, T::TYPE, offset, length, *ret);
        // 对已有部分内容的对象补读全长，复用先前装入的字节。
        return do_read_extent_maybe_partial<T>(ret->cast<T>(), 0, length, &t_src);
      }
    } else {
      SUBTRACET(seastore_cache, "{} {}~0x{:x} is absent on t, query cache ...",
                t, T::TYPE, offset, length);
      // 无论物理索引命中还是新建对象，都在发起等待前登记访问。
      auto f = [&t, this, t_src](CachedExtent &ext) {
        t.add_to_read_set(CachedExtentRef(&ext));
        touch_extent_fully(ext, &t_src, t.get_cache_hint());
      };
      // 交给底层按类型读取，外层把等待纳入事务中断检查。
      return trans_intr::make_interruptible(
        do_get_caching_extent<T>(
          offset, length, [](T &){}, std::move(f), &t_src)
      );
    }
  }

  /*
   * prepare_absent_extent
   *
   * Prepare the extent that's absent in Cache, this is for later
   * batch reads.
   */
  // 为已知缺失的区间预建对象，批量读取可稍后统一下发请求。
  template <typename T, typename Func>
  TCachedExtentRef<T> prepare_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length,
    extent_len_t partial_off,
    extent_len_t partial_len,
    Func &&extent_init_func) {
    // 以完整区间长度建立对象，局部偏移和长度描述本次需要的字节。
    auto ret = alloc_absent_extent<T>(
      t,
      offset,
      length,
      partial_off,
      partial_len,
      std::forward<Func>(extent_init_func));
    const auto t_src = t.get_src();
    cache_access_stats_t& access_stats = get_by_ext(
      get_by_src(stats.access_by_src_ext, t_src),
      T::TYPE);
    ++access_stats.load_absent;
    ++stats.access.load_absent;
    // 仅将请求范围交给驻留策略，避免把尚未请求的部分算作访问。
    touch_extent_by_range(
      *ret, &t_src, t.get_cache_hint(),
      partial_off, partial_len);
    return ret;
  }

  /*
   * get_absent_extent
   *
   * The extent in query is supposed to be absent in Cache.
   * partially load buffer from partial_off~partial_len if not present.
   */
  // 创建缺失对象并读取区间内指定范围，映射校验值可省略。
  template <typename T, typename Func>
  get_extent_iertr::future<TCachedExtentRef<T>> get_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length,
    extent_len_t partial_off,
    extent_len_t partial_len,
    Func &&extent_init_func,
    uint32_t pin_crc = CRC_NULL) {
    LOG_PREFIX(Cache::get_absent_extent);
    SUBTRACET(seastore_cache, "{} {}~0x{:x}", t, T::TYPE, offset, length);

    // 先建立事务跟踪和缓存关系，再交给异步读取持有。
    auto ret = prepare_absent_extent<T>(
      t, offset, length, partial_off, partial_len, std::move(extent_init_func));
    const auto t_src = t.get_src();
    // 传入校验值供整块就绪时使用，局部内容不能单独验证整块。
    return trans_intr::make_interruptible(
      read_extent<T>(std::move(ret), partial_off, partial_len, &t_src, pin_crc));
  }

  /*
   * get_absent_extent
   *
   * Mostly the same as Cache::get_extent(), with the only difference
   * that get_absent_extent won't search the transaction's context for
   * the specific CachedExtent
   *
   * The extent in query is supposed to be absent in Cache.
   *
   * User is responsible to call get_extent_viewable_by_trans()
   * *atomically* prior to call this method.
   */
  // 无需挂接额外关系时用空初始化回调读取整块。
  template <typename T>
  get_extent_iertr::future<TCachedExtentRef<T>> get_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length) {
    return get_absent_extent<T>(t, offset, length, [](T &){});
  }

  // 保留调用者的初始化动作，以零偏移和完整字节数发起读取。
  template <typename T, typename Func>
  get_extent_iertr::future<TCachedExtentRef<T>> get_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length,
    Func &&extent_init_func) {
    return get_absent_extent<T>(t, offset, length, 0, length,
      std::forward<Func>(extent_init_func));
  }

  // 树上未找到对象时，启动阶段还要检查重放创建的物理索引。
  template <typename T, typename Func>
  get_extent_iertr::future<TCachedExtentRef<T>> maybe_get_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length,
    Func &&extent_init_func) {
    LOG_PREFIX(Cache::maybe_get_absent_extent);
    // 挂载时树链接可能尚未重建，同一物理地址已有缓存对象也能走到这里。
    if (unlikely(booting)) {
#ifndef NDEBUG
      CachedExtentRef ret;
      auto r = t.get_extent(offset, &ret);
      if (r != Transaction::get_extent_ret::ABSENT) {
	SUBERRORT(seastore_cache, "unexpected non-absent extent {}", t, *ret);
	ceph_abort();
      }
#endif

      SUBTRACET(seastore_cache, "{} {}~0x{:x} is absent on t, query cache ...",
		t, T::TYPE, offset, length);
      const auto t_src = t.get_src();
      // 对复用或新建的对象统一登记本事务的访问。
      auto f = [&t, this, t_src](CachedExtent &ext) {
	// XXX: is_stable_dirty() may not be linked in lba tree
	assert(ext.is_stable());
	assert(T::TYPE == ext.get_type());
	cache_access_stats_t& access_stats = get_by_ext(
	  get_by_src(stats.access_by_src_ext, t_src),
	  T::TYPE);
	++access_stats.load_absent;
	++stats.access.load_absent;

	// 在让出执行权前完成读者跟踪和驻留更新。
	t.add_to_read_set(CachedExtentRef(&ext));
	touch_extent_fully(ext, &t_src, t.get_cache_hint());
      };
      // 走可查物理索引的路径，避免为重放过的地址重复建对象。
      return trans_intr::make_interruptible(
	do_get_caching_extent<T>(
	  offset, length, 0, length,
	  std::forward<Func>(extent_init_func), std::move(f), &t_src)
      );
    }
    // 启动结束后物理索引已清空，按缺失地址直接创建。
    return get_absent_extent<T>(t, offset, length, 0, length,
      std::forward<Func>(extent_init_func));
  }

  // 只选择当前事务可见的实例，调用者必须保证它未被本事务退役。
  CachedExtentRef peek_extent_viewable_by_trans(
    Transaction &t,
    CachedExtentRef extent) final
  {
    assert(extent);
    // 稳定对象上可能已经挂有本事务的写副本。
    auto ext = extent->maybe_get_transactional_view(t);
    ceph_assert(ext);
    return ext;
  }

  // 对已选定且缓冲区完整的版本登记访问，并等待它真正可读。
  get_extent_iertr::future<> maybe_wait_accessible(
    Transaction &t,
    CachedExtent &extent) final {
    // as of now, only lba tree nodes can go in here,
    // so it must be fully loaded.
    assert(extent.is_valid());
    assert(extent.is_fully_loaded());
    const auto t_src = t.get_src();
    auto ext_type = extent.get_type();
    cache_access_stats_t& access_stats = get_by_ext(
      get_by_src(stats.access_by_src_ext, t_src),
      ext_type);
    // 稳定对象可以与其他事务共享，需要区分首次访问和事务内重复访问。
    if (extent.is_stable()) {
      // stable from trans-view
      bool needs_touch = false, needs_step_2 = false;
      assert(!extent.is_pending_in_trans(t.get_trans_id()));
      // 同一分片的写事务由写门串行化，区间只需记住最后一个写者的访问标识。
      // 普通读者各自保留引用，每次访问都可更新驻留顺序，弱读跳过登记。
      auto ret = t.maybe_add_to_read_set(&extent);
      // 本次需要登记访问时才考虑更新缓存驻留顺序。
      if (ret.added) {
	if (extent.is_stable_dirty()) {
	  ++access_stats.cache_dirty;
	  ++stats.access.cache_dirty;
	} else {
	  ++access_stats.cache_lru;
	  ++stats.access.cache_lru;
	}
	// 已有绝对地址才能交给驻留管理器，否则等内联地址解析后再做。
	if (ret.is_paddr_known) {
	  touch_extent_fully(extent, &t_src, t.get_cache_hint());
	} else {
	  needs_touch = true;
	}
      } else {
	// already exists
	if (extent.is_stable_dirty()) {
	  ++access_stats.trans_dirty;
	  ++stats.access.trans_dirty;
	} else {
	  ++access_stats.trans_lru;
	  ++stats.access.trans_lru;
	}
      }
      // step 2 maybe reordered after wait_io(),
      // always try step 2 if paddr unknown
      // 是否补登记取决于地址是否确定，与是否需要更新驻留顺序分开记录。
      needs_step_2 = !ret.is_paddr_known;

      // 跨越异步等待持有强引用，不能只捕获入参引用。
      auto target_extent = CachedExtentRef(&extent);
      return trans_intr::make_interruptible(
	extent.wait_io()
      ).then_interruptible([target_extent, needs_touch,
			    needs_step_2, &t, this, t_src] {
	// 内联区间已经取得最终地址时，再走事务的第二步读者跟踪。
	if (needs_step_2) {
	  t.maybe_add_to_read_set_step_2(target_extent.get());
	}
	// 只补做先前因地址未定而推迟的缓存访问。
	if (needs_touch) {
	  touch_extent_fully(*target_extent, &t_src, t.get_cache_hint());
	}
	return get_extent_iertr::now();
      });
    } else {
      // 本事务可写对象没有共享写入等待，可立即继续。
      assert(extent.is_mutable());
      assert(!extent.is_pending_io());
      assert(extent.is_pending_in_trans(t.get_trans_id()));
      ++access_stats.trans_pending;
      ++stats.access.trans_pending;
      return get_extent_iertr::now();
    }
  }

  // 同步选择事务视图，不负责等待设备或日志完成。
  CachedExtentRef get_extent_viewable_by_trans_sync(
    Transaction &t,
    CachedExtentRef extent) final {
    assert(extent->is_valid());

    CachedExtent* p_extent = nullptr;
    if (extent->is_stable()) {
      // 从共享对象查出本事务的替代版本，已退役的视图不能传给此接口。
      p_extent = extent->maybe_get_transactional_view(t);
      ceph_assert(p_extent);
      // 返回不同实例时必须属于本事务，其他写者的副本不可见。
      if (p_extent != extent.get()) {
        assert(p_extent->is_pending_in_trans(t.get_trans_id()));
        assert(!p_extent->is_pending_io());
        // 可写实例必须全量就绪，既有干净映射则可能尚缺内容。
        if (p_extent->is_mutable()) {
          assert(p_extent->is_fully_loaded());
          assert(!p_extent->is_pending_io());
        } else {
          assert(p_extent->is_exist_clean());
        }
      } else {
        // stable from trans-view
        assert(!p_extent->is_pending_in_trans(t.get_trans_id()));
      }
    } else {
      // 直接传入私有实例时，仅既有干净映射允许仍在读取。
      assert(!extent->is_pending_io() || extent->is_exist_clean());
      assert(extent->is_pending_in_trans(t.get_trans_id()));
      if (extent->is_mutable()) {
        assert(extent->is_fully_loaded());
      } else {
        assert(extent->is_exist_clean());
      }
      p_extent = extent.get();
    }
    return p_extent;
  }

  // 取得可见引用并等待在途操作，逻辑区间仍可能需要按范围补读。
  get_extent_iertr::future<CachedExtentRef>
  get_extent_viewable_by_trans(
    Transaction &t,
    CachedExtentRef extent) final
  {
    assert(extent->is_valid());

    const auto t_src = t.get_src();
    auto ext_type = extent->get_type();
    cache_access_stats_t& access_stats = get_by_ext(
      get_by_src(stats.access_by_src_ext, t_src),
      ext_type);

    CachedExtent* p_extent;
    bool needs_step_2 = false;
    bool needs_touch = false;
    // 共享入口可能指向本事务已修改的旧版，先沿视图关系选出目标。
    if (extent->is_stable()) {
      p_extent = extent->maybe_get_transactional_view(t);
      ceph_assert(p_extent);
      // 找到私有版本就不再把共享旧对象当作本次访问目标。
      if (p_extent != extent.get()) {
        assert(p_extent->is_pending_in_trans(t.get_trans_id()));
        assert(!p_extent->is_pending_io());
        ++access_stats.trans_pending;
        ++stats.access.trans_pending;
        // 可写副本已完整且没有在途操作，可直接返回。
        if (p_extent->is_mutable()) {
          assert(p_extent->is_fully_loaded());
          assert(!p_extent->is_pending_io());
          return get_extent_iertr::make_ready_future<CachedExtentRef>(
            CachedExtentRef(p_extent));
        } else {
          // 既有干净映射继续走下方统一的等待路径。
          assert(p_extent->is_exist_clean());
        }
      } else {
        // stable from trans-view
        assert(!p_extent->is_pending_in_trans(t.get_trans_id()));
        // 仍使用稳定对象时，登记读者并判断本次是否需要触碰缓存。
        auto ret = t.maybe_add_to_read_set(p_extent);
        if (ret.added) {
          if (p_extent->is_stable_dirty()) {
            ++access_stats.cache_dirty;
            ++stats.access.cache_dirty;
          } else {
            assert(p_extent->is_stable_clean());
            ++access_stats.cache_lru;
            ++stats.access.cache_lru;
          }
          // 物理地址尚为记录内偏移时，不能提前用它更新驻留位置。
          if (ret.is_paddr_known) {
            touch_extent_fully(*p_extent, &t_src, t.get_cache_hint());
          } else {
            needs_touch = true;
          }
        } else {
          // already exists
          if (p_extent->is_stable_dirty()) {
            ++access_stats.trans_dirty;
            ++stats.access.trans_dirty;
          } else {
            assert(p_extent->is_stable_clean());
            ++access_stats.trans_lru;
            ++stats.access.trans_lru;
          }
        }
        // step 2 maybe reordered after wait_io(),
        // always try step 2 if paddr unknown
        // 即使没有新的缓存访问，也要独立记录地址是否仍待解析。
        needs_step_2 = !ret.is_paddr_known;
      }
    } else {
      // 非稳定对象只能属于当前事务，不能用作共享缓存命中。
      assert(!extent->is_pending_io() || extent->is_exist_clean());
      assert(extent->is_pending_in_trans(t.get_trans_id()));
      ++access_stats.trans_pending;
      ++stats.access.trans_pending;
      // 私有可写对象无需再查视图或等待其他事务。
      if (extent->is_mutable()) {
        assert(extent->is_fully_loaded());
        return get_extent_iertr::make_ready_future<CachedExtentRef>(extent);
      } else {
        assert(extent->is_exist_clean());
        p_extent = extent.get();
      }
    }

    // for logical extents, handle partial load in TM::read_pin(),
    // also see read_extent_maybe_partial() and get_absent_extent()
    // 物理节点要求整块可用，逻辑对象允许只准备部分内容。
    assert(is_logical_type(p_extent->get_type()) ||
           p_extent->is_fully_loaded());

    // 固定实际选出的目标，避免等待结束后改用另一版。
    auto target_extent = CachedExtentRef(p_extent);
    return trans_intr::make_interruptible(
      p_extent->wait_io()
    ).then_interruptible([target_extent, needs_touch, needs_step_2, &t, this, t_src] {
      auto p_extent = target_extent.get();
      // 地址确定后再跟踪一次，普通读事务会合并对同一对象的连续登记。
      if (needs_step_2) {
	t.maybe_add_to_read_set_step_2(p_extent);
      }
      // 对推迟的首次访问按原事务的缓存提示更新驻留。
      if (needs_touch) {
	touch_extent_fully(*p_extent, &t_src, t.get_cache_hint());
      }
      return get_extent_iertr::make_ready_future<CachedExtentRef>(
        CachedExtentRef(p_extent));
    });
  }

  // wait extent io or do partial reads
  // 为逻辑区间补齐指定字节范围，不要求其他部分也已加载。
  template <typename T>
  get_extent_iertr::future<TCachedExtentRef<T>>
  read_extent_maybe_partial(
    Transaction &t,
    TCachedExtentRef<T> extent,
    extent_len_t partial_off,
    extent_len_t partial_len) {
    assert(is_logical_type(extent->get_type()));
    // 仅在请求范围尚有空洞时才进入补读流程。
    if (!extent->is_range_loaded(partial_off, partial_len)) {
      LOG_PREFIX(Cache::read_extent_maybe_partial);
      SUBDEBUGT(seastore_cache,
        "{} {}~0x{:x} is present on t without range 0x{:x}~0x{:x}, reading ... -- {}",
        t, extent->get_type(), extent->get_paddr(), extent->get_length(),
        partial_off, partial_len, *extent);
      const auto t_src = t.get_src();
      cache_access_stats_t& access_stats = get_by_ext(
        get_by_src(stats.access_by_src_ext, t_src),
        extent->get_type());
      ++access_stats.load_present;
      ++stats.access.load_present;
      // 复用已有区间，由底层协调与其他在途读的先后顺序。
      return trans_intr::make_interruptible(
        do_read_extent_maybe_partial(
          std::move(extent), partial_off, partial_len, &t_src));
    } else {
      // TODO(implement fine-grained-wait):
      // the range might be already loaded, but we don't know
      // 范围已登记可能只是预分配了缓冲区，仍需等待填充完成。
      return trans_intr::make_interruptible(
        extent->wait_io()
      ).then_interruptible([extent] {
        return get_extent_iertr::make_ready_future<TCachedExtentRef<T>>(extent);
      });
    }
  }

  // 返回缓存所借用的放置管理器，设备读写与空间登记共用它。
  ExtentPlacementManager& get_epm() {
    return epm;
  }

  // 读取对齐使用放置层给出的块大小，单位为字节。
  extent_len_t get_block_size() const {
    return epm.get_block_size();
  }

  // 暴露驻留管理器的借用指针，所有权仍在缓存。
  ExtentPinboard *get_extent_pinboard() {
    return pinboard.get();
  }

// Interfaces only for tests.
public:
  CachedExtentRef test_query_cache(paddr_t offset) {
    assert(offset.is_absolute());
    return query_cache(offset);
  }

  // 主层和可选冷层均为随机块后端且未强制保留反向映射时，挂载可直接扫描逻辑地址树。
  bool can_drop_backref() const {
    return epm.is_pure_rbm() && !force_backref;
  }

  void update_read_ratio(Transaction &t) {
    stats.read_hit_hot += t.read_hit_hot;
    stats.read_hit_cold += t.read_hit_cold;
  }

  // A logical extent of type ext is being read by laddr.
  void account_laddr_lookup(Transaction &t, extent_types_t ext) {
    ++get_by_ext(get_by_src(stats.laddr_lookups_by_src_ext, t.get_src()), ext);
  }

  // An omap tree root of type ext was found in t's root table, without
  // read_extent. Not counted in laddr_lookups.
  void account_omap_root_txn_hit(Transaction &t, extent_types_t ext) {
    ++get_by_ext(get_by_src(stats.omap_root_txn_hits_by_src_ext, t.get_src()), ext);
  }

  // laddr index: laddr -> cached metadata extent, to skip the LBA walk.
  // Any change to the mapping invalidates the extent, so a valid entry is safe.
  // LogicalCachedExtent::is_laddr_indexed() selects the extents in the index.

  // Returns the indexed extent at laddr viewable by t, or null if it isn't
  // indexed or t retired it.
  // 用逻辑地址快速定位缓存元数据，未命中时调用方仍可遍历逻辑地址树。
  get_extent_iertr::future<CachedExtentRef> laddr_index_lookup(
    Transaction &t,
    extent_types_t type,
    laddr_t laddr) {
    // 先排除不支持此索引的类型，避免把相同键误当成目标节点。
    if (!LogicalCachedExtent::can_be_laddr_indexed(type)) {
      return get_extent_iertr::make_ready_future<CachedExtentRef>();
    }
    // 该表只覆盖部分驻留节点，无条目不能推出映射不存在。
    auto it = laddr_index.find(laddr);
    if (it == laddr_index.end()) {
      return get_extent_iertr::make_ready_future<CachedExtentRef>();
    }
    LogicalCachedExtent &extent = *it;
    // Invalid extents are unlinked when replaced (laddr_index_replace) or
    // retired (laddr_index_erase), both of which run before the extent is
    // invalidated. So a linked extent is always valid.
    assert(extent.is_valid());
    // Pending extents are transaction-local and must never be in the shared
    // index; insert/replace only link stable (CLEAN/DIRTY) extents.
    assert(extent.is_stable());
    // 本事务可能已退役旧对象并把同一地址用于另一类型，先判断可见性再核对类型。
    if (!extent.maybe_get_transactional_view(t)) {
      // t retired it. The retired extent stays linked until t commits, and
      // t may already have a new extent of another type at this laddr: an
      // omap root merge can allocate the new root at the laddr of a node
      // that it removed. So check the type only for an extent t can see.
      return get_extent_iertr::make_ready_future<CachedExtentRef>();
    }
    assert(extent.get_type() == type);
    ++get_by_ext(get_by_src(stats.laddr_index_hits_by_src_ext, t.get_src()), type);
    // 命中共享入口后还要选择私有版本并等待必要的读写。
    return get_extent_viewable_by_trans(t, CachedExtentRef(&extent));
  }

  // Links a stable extent for which is_laddr_indexed() is true into the
  // index; other extents are skipped. Called on a read-path lookup miss,
  // on fresh-extent commit, and when building an absent retire-by-paddr
  // placeholder (retire_absent_extent_addr) so it is visible to concurrent
  // lookups by laddr and erased again on the retire commit. Mutations update
  // the index via laddr_index_replace; retires via laddr_index_erase.
  //
  // Shadow copies are skipped: they alias the direct extent's laddr, so only
  // the direct extent owns the index slot.
  //
  // Invariant: while an extent is linked into the index, its key is get_laddr().
  // 为符合条件的稳定对象链接唯一逻辑地址入口，不额外持有引用。
  void laddr_index_insert(laddr_t laddr, CachedExtentRef extent) {
    // 影子与直接映射共用键，失效对象和事务私有对象也不能占用共享入口。
    if (!LogicalCachedExtent::can_be_laddr_indexed(extent->get_type()) ||
        extent->is_shadow_extent() ||
        !extent->is_valid() ||
        !extent->is_stable()) {
      return;
    }
    auto &lext = static_cast<LogicalCachedExtent&>(*extent);
    // 类型符合仍需检查具体节点资格，例如同一类节点中只有部分需要索引。
    if (!lext.is_laddr_indexed()) {
      return;
    }
    assert(lext.get_laddr() == laddr);
    // 重复登记只能指向原对象，不能悄悄覆盖同键的另一版本。
    if (lext.laddr_index_hook.is_linked()) {
      assert(&*laddr_index.find(laddr) == &lext);
      return;
    }
    // 首次插入必须成功，键冲突表示旧入口尚未正确撤下。
    [[maybe_unused]] auto [it, inserted] = laddr_index.insert(lext);
    // A different extent at this laddr would mean replace/erase was skipped.
    assert(inserted);
  }

  // On mutation commit: point the index entry from prev to next.
  // An is_laddr_indexed() extent only reaches commit_replace_extent after
  // being read via read_extent, which links the stable extent into the index
  // on an LBA-walk miss, or after it committed as a fresh or existing extent.
  // So prev is always linked here. next is a copy of prev, so it is indexed too.
  // 在提交修改时将同一逻辑地址从稳定旧版切换到新版。
  void laddr_index_replace(CachedExtentRef next, CachedExtentRef prev) {
    // Shadow copies are never indexed (see laddr_index_insert).
    // 不维护索引的类型和影子副本没有共享入口需要接替。
    if (!LogicalCachedExtent::can_be_laddr_indexed(prev->get_type()) ||
        prev->is_shadow_extent()) {
      return;
    }
    auto &lprev = static_cast<LogicalCachedExtent&>(*prev);
    auto &lnext = static_cast<LogicalCachedExtent&>(*next);
    // 原位修改不得改变节点是否入索引的资格。
    assert(lnext.is_laddr_indexed() == lprev.is_laddr_indexed());
    if (!lprev.is_laddr_indexed()) {
      assert(!lprev.laddr_index_hook.is_linked());
      return;
    }
    // 接替前旧版必须占有该键，新版尚未挂接且键值一致。
    assert(lprev.laddr_index_hook.is_linked());
    assert(!lnext.laddr_index_hook.is_linked());
    assert(lnext.get_laddr() == lprev.get_laddr());
    // 先释放旧挂钩，避免唯一键约束拒绝新实例。
    lprev.laddr_index_hook.unlink();
    [[maybe_unused]] auto [it, ok] = laddr_index.insert(lnext);
    assert(ok);
  }

  // On retire commit: the extent is no longer reachable by laddr.
  // Shadow copies are never indexed (see laddr_index_insert). Anything
  // reachable by laddr is linked (read, fresh commit, or absent placeholder),
  // so a retired indexed extent should be linked. The exception is the prior
  // of a rewrite, which is retired without having been read by laddr, e.g.
  // a dirty extent added by replay; the rewritten extent is indexed by
  // complete_commit().
  // 退役只摘除该对象自己的逻辑挂钩，不能按键误删其他实例。
  void laddr_index_erase(
      [[maybe_unused]] const Transaction &t, CachedExtentRef ref) {
    // 影子从未占用直接映射的入口，退役时也不应改动它。
    if (!LogicalCachedExtent::can_be_laddr_indexed(ref->get_type()) ||
        ref->is_shadow_extent()) {
      return;
    }
    auto &lref = static_cast<LogicalCachedExtent&>(*ref);
    // 无索引资格的具体节点须一直保持未链接状态。
    if (!lref.is_laddr_indexed()) {
      assert(!lref.laddr_index_hook.is_linked());
      return;
    }
    // 重写可能直接选中重放得到的脏对象，它未必经过逻辑地址查找。
    assert(lref.laddr_index_hook.is_linked() ||
           is_rewrite_transaction(t.get_src()));
    // 只解除实际挂入的对象，允许重写跳过未建索引的旧版。
    if (lref.laddr_index_hook.is_linked()) {
      // O(1), no laddr re-hash
      lref.laddr_index_hook.unlink();
    }
  }

  // For tests. O(n): the auto_unlink hooks do not allow a constant-time size.
  // 返回当前可按逻辑地址直接查找的节点数量。
  size_t get_laddr_index_size() const {
    return laddr_index.size();
  }

  // 重建根或关闭前统一解除逻辑索引关系。
  void laddr_index_clear() {
    // auto_unlink hooks: clear() resets each entry's hook to unlinked.
    laddr_index.clear();
  }

private:
  /**
   * maybe_page_aligned_bptr
   *
   * Return a page-aligned buffer covering src[offset, length).
   * If the slice is already page-aligned (and uniquely owned when
   * share_ok is false), share it and skip the copy.
   */
  // 返回页对齐切片，禁止共享时只复用切片前独占的底层内存。
  ceph::bufferptr maybe_page_aligned_bptr(
    const ceph::bufferptr &src,
    extent_len_t offset,
    extent_len_t length,
    bool share_ok
#ifdef CRIMSON_DETAILED_SAMPLING
    , uint64_t &copy_counter
    , uint64_t &skip_counter
#endif
    );

  // 底层设备读使用普通错误通道，事务中断由外层包装。
  using get_extent_ertr = base_ertr;
  // 成功结果保留调用者要求的具体区间类型。
  template <typename T>
  using read_extent_ret = get_extent_ertr::future<TCachedExtentRef<T>>;
  /// Implements exclusive call to read_extent() for the extent
  // 同一区间的补读共用一个等待点，前一轮结束后再判断还有哪些字节缺失。
  template <typename T>
  read_extent_ret<T> do_read_extent_maybe_partial(
    TCachedExtentRef<T>&& extent,
    extent_len_t partial_off,
    extent_len_t partial_len,
    const Transaction::src_t* p_src)
  {
    LOG_PREFIX(Cache::do_read_extent_maybe_partial);
    // They must be atomic:
    // 1. checking missing range and wait io
    // 2. checking missing range and read
    // because the extents in Caches can be accessed concurrently
    //
    // TODO(implement fine-grained-wait)
    // 入口要求范围有缺口且内容处于可从盘读取的稳定状态。
    assert(!extent->is_range_loaded(partial_off, partial_len));
    assert(extent->is_data_stable());
    // 已有操作时先等它结束，不能同时改动该对象的加载范围。
    if (extent->is_pending_io()) {
      std::optional<Transaction::src_t> src;
      // 来源指针可能指向调用栈，跨等待时按值保存可选来源。
      if (p_src) {
        src = *p_src;
      }
      // 先取等待对象，再把强引用移动到延续回调中。
      auto* p_extent = extent.get();
      return p_extent->wait_io(
      ).then([extent=std::move(extent), partial_off, partial_len, this, FNAME, src]() mutable
             -> read_extent_ret<T> {
        // 等待期间其他读者可能已经补齐本次所需的范围。
        if (extent->is_range_loaded(partial_off, partial_len)) {
          SUBDEBUG(seastore_cache,
            "{} {}~0x{:x} got range 0x{:x}~0x{:x} ... -- {}",
            extent->get_type(), extent->get_paddr(), extent->get_length(),
            partial_off, partial_len, *extent);
          // we don't know whether the target range is loading or not
          // 若又有读写接手了缓冲区，仍要等待新的完成通知。
          if (extent->is_pending_io()) {
            auto* p_extent = extent.get();
            return p_extent->wait_io(
            ).then([extent=std::move(extent)]() mutable {
              return seastar::make_ready_future<TCachedExtentRef<T>>(std::move(extent));
            });
          } else {
            // 覆盖范围满足且没有在途操作，可直接交还引用。
            return seastar::make_ready_future<TCachedExtentRef<T>>(std::move(extent));
          }
        } else { // range not loaded
          SUBDEBUG(seastore_cache,
            "{} {}~0x{:x} without range 0x{:x}~0x{:x} ... -- {}",
            extent->get_type(), extent->get_paddr(), extent->get_length(),
            partial_off, partial_len, *extent);
          // 从回调保存的副本恢复可空来源，重放路径可不提供来源。
          Transaction::src_t* p_src = (src.has_value() ? &src.value() : nullptr);
          // 仍有缺口时重新检查在途状态，避免与刚启动的另一轮补读重叠。
          return do_read_extent_maybe_partial(
              std::move(extent), partial_off, partial_len, p_src);
        }
      });
    } else {
      SUBDEBUG(seastore_cache,
        "{} {}~0x{:x} is not pending without range 0x{:x}~0x{:x}, reading ... -- {}",
        extent->get_type(), extent->get_paddr(), extent->get_length(),
        partial_off, partial_len, *extent);
      // 无在途操作才能划定缺失范围并下发设备读。
      return read_extent<T>(
        std::move(extent), partial_off, partial_len, p_src);
    }
  }

  /**
   */
  // 构造未加载内容的干净对象，供缺页读取和直接退役两条路径共用。
  template <typename T, typename Func>
  TCachedExtentRef<T> alloc_absent_extent(
    Transaction &t,
    paddr_t offset,
    extent_len_t length,
    extent_len_t partial_off,
    extent_len_t partial_len,
    Func &&extent_init_func) {
    LOG_PREFIX(Cache::alloc_absent_extent);
#ifndef NDEBUG
    {
      CachedExtentRef ret;
      auto r = t.get_extent(offset, &ret);
      if (r != Transaction::get_extent_ret::ABSENT) {
	SUBERRORT(seastore_cache, "unexpected non-absent extent {}", t, *ret);
	ceph_abort();
      }
    }
#endif

    SUBTRACET(seastore_cache, "{} {}~0x{:x}", t, T::TYPE, offset, length);
    // 启动期间必须先排查重放索引，不能直接假设物理地址缺失。
    ceph_assert(!booting);

    // partial read
    // 按完整长度创建对象，局部读取范围不改变映射边界。
    TCachedExtentRef<T> ret = CachedExtent::make_cached_extent_ref<T>(length);
    // 使用已有物理位置初始化，不给它分配新写入代次或写事务。
    ret->init(CachedExtent::extent_state_t::CLEAN,
	      offset,
	      PLACEMENT_HINT_NULL,
	      NULL_GENERATION,
	      nullptr,
	      write_policy_t::WRITE_BACK);
    SUBDEBUGT(seastore_cache,
	"{} {}~0x{:x} is absent, add extent and reading range 0x{:x}~0x{:x} ... -- {}",
	t, T::TYPE, offset, length, partial_off, partial_len, *ret);
    // 经过统一登记入口，正常运行期不会插入启动索引。
    add_extent(ret);
    // 执行调用方提供的初始化动作，让上层有机会补齐树链接。
    extent_init_func(*ret);
    // 在返回对象前建立事务访问关系，退役占位路径到此也无需设备读。
    t.add_to_read_set(ret);
    return ret;
  }

  /**
   * do_get_caching_extent
   *
   * returns ref to extent at offset~length of type T either from
   * - extent_set if already in cache
   * - disk
   * only load partial_off~partial_len
   */
  // 用事务来源和区间类型组成访问分类。
  using src_ext_t = std::pair<Transaction::src_t, extent_types_t>;
  // 按物理地址查找或创建区间，只保证指定的字节范围完成读取。
  template <typename T, typename Func, typename OnCache>
  read_extent_ret<T> do_get_caching_extent(
    paddr_t offset,                ///< [in] starting addr
    extent_len_t length,           ///< [in] length
    extent_len_t partial_off,      ///< [in] offset of piece in extent
    extent_len_t partial_len,      ///< [in] length of piece in extent
    Func &&extent_init_func,       ///< [in] init func for extent
    OnCache &&on_cache,
    const Transaction::src_t* p_src
  ) {
    LOG_PREFIX(Cache::do_get_caching_extent);
    assert(offset.is_absolute());
    // 查询启动期间维护的物理索引，重放可复用先前读入的基块。
    auto cached = query_cache(offset);
    if (!cached) {
      // partial read
      // 未命中时按实际类型和整块长度分配未加载对象。
      TCachedExtentRef<T> ret = CachedExtent::make_cached_extent_ref<T>(length);
      ret->init(CachedExtent::extent_state_t::CLEAN,
                offset,
                PLACEMENT_HINT_NULL,
                NULL_GENERATION,
		nullptr,
		write_policy_t::WRITE_BACK);
      SUBDEBUG(seastore_cache,
          "{} {}~0x{:x} is absent, add extent and reading range 0x{:x}~0x{:x} ... -- {}",
          T::TYPE, offset, length, partial_off, partial_len, *ret);
      // 先登记对象再初始化，初始化回调只对新建实例运行一次。
      add_extent(ret);
      extent_init_func(*ret);
      // touch_extent() should be included in on_cache,
      // required by add_extent()
      // 访问回调在命中和缺失两条路径都运行，随后才发起异步读。
      on_cache(*ret);
      return read_extent<T>(
	std::move(ret), partial_off, partial_len, p_src);
    }

    // extent PRESENT in cache
    // 命中时复用同一对象，调用方必须保证地址对应的具体类型正确。
    auto ret = TCachedExtentRef<T>(static_cast<T*>(cached.get()));
    on_cache(*ret);
    // 已登记全部请求范围时只需等共享操作结束。
    if (ret->is_range_loaded(partial_off, partial_len)) {
      SUBTRACE(seastore_cache,
          "{} {}~0x{:x} is present with range 0x{:x}~0x{:x} ... -- {}",
          T::TYPE, offset, length, partial_off, partial_len, *ret);
      return ret->wait_io().then([ret] {
        // ret may be invalid, caller must check
        return seastar::make_ready_future<TCachedExtentRef<T>>(ret);
      });
    } else {
      SUBDEBUG(seastore_cache,
          "{} {}~0x{:x} is present without range 0x{:x}~0x{:x}, reading ... -- {}",
          T::TYPE, offset, length, partial_off, partial_len, *ret);
      // 对部分命中转入补读，避免重新装入整个区间。
      return do_read_extent_maybe_partial(
          std::move(ret), partial_off, partial_len, p_src);
    }
  }

  // 整块读取把范围展开为从零开始的全部字节，并转交两个回调。
  template <typename T, typename Func, typename OnCache>
  read_extent_ret<T> do_get_caching_extent(
    paddr_t offset,                ///< [in] starting addr
    extent_len_t length,           ///< [in] length
    Func &&extent_init_func,       ///< [in] init func for extent
    OnCache &&on_cache,
    const Transaction::src_t* p_src
  ) {
    return do_get_caching_extent<T>(offset, length, 0, length,
      std::forward<Func>(extent_init_func),
      std::forward<OnCache>(on_cache),
      p_src);
  }

  // This is a workaround std::move_only_function not being available,
  // not really worth generalizing at this time.
  // 用独占包装器在运行时类型分派中传递可移动的区间回调。
  class extent_init_func_t {
    // 通过基类引用统一调用不同捕获类型的初始化函数。
    struct callable_i {
      // 回调直接修改调用者提供的对象，不接管其所有权。
      virtual void operator()(CachedExtent &extent) = 0;
      // 允许经接口指针销毁具体闭包及其捕获的资源。
      virtual ~callable_i() = default;
    };
    // 按推导出的可调用类型保存并转发初始化操作。
    template <typename Func>
    struct callable_wrapper final : callable_i {
      // 保存具体闭包或转发得到的引用。
      Func func;
      // 保留传入对象的值类别，允许移动仅能转移所有权的闭包。
      callable_wrapper(Func &&func) : func(std::forward<Func>(func)) {}
      // 调用时把同一缓存对象交还给原闭包。
      void operator()(CachedExtent &extent) final {
	return func(extent);
      }
      // 释放包装对象时一并销毁所持有的闭包。
      ~callable_wrapper() final = default;
    };
  public:
    // 独占接口对象，分派时无需复制闭包。
    std::unique_ptr<callable_i> wrapped;
    // 在进入非模板分派前把具体回调封装为统一接口。
    template <typename Func>
    extent_init_func_t(Func &&func) : wrapped(
      std::make_unique<callable_wrapper<Func>>(std::forward<Func>(func)))
    {}
    // 由当前包装器转发对区间的同步初始化。
    void operator()(CachedExtent &extent) {
      return (*wrapped)(extent);
    }
  };

  // 按类型加载整个区间，新建回调和访问回调各自保留独立语义。
  get_extent_ertr::future<CachedExtentRef>
  do_get_caching_extent_by_type(
    extent_types_t type,
    paddr_t offset,
    laddr_t laddr,
    extent_len_t length,
    extent_init_func_t &&extent_init_func,
    extent_init_func_t &&on_cache,
    const Transaction::src_t* p_src);

  /**
   * get_caching_extent_by_type
   *
   * Note, the current implementation leverages parent-child
   * pointers in LBA instead, so it should only be called in tests.
   *
   * This path won't be accounted by the cache_access_stats_t.
   */
  // 运行时分派沿用带事务中断的区间读取错误类型。
  using get_extent_by_type_iertr = get_extent_iertr;
  // 不同具体区间统一以上层可持有的基类引用返回。
  using get_extent_by_type_ret = get_extent_by_type_iertr::future<
    CachedExtentRef>;
  // 按运行时类型读取完整对象，优先尊重事务内同址替换或退役。
  get_extent_by_type_ret get_caching_extent_by_type(
    Transaction &t,
    extent_types_t type,
    paddr_t offset,
    laddr_t laddr,
    extent_len_t length,
    extent_init_func_t &&extent_init_func
  ) {
    LOG_PREFIX(Cache::get_caching_extent_by_type);
    const auto t_src = t.get_src();
    CachedExtentRef ret;
    // 写集中的新映射优先于同址的旧退役项。
    auto status = t.get_extent(offset, &ret);
    // 仍被判定为退役说明本事务已无可读版本，不能重新从盘载入。
    if (status == Transaction::get_extent_ret::RETIRED) {
      SUBERRORT(seastore_cache, "{} {}~0x{:x} {} is retired on t -- {}",
                t, type, offset, length, laddr, *ret);
      ceph_abort_msg("impossible");
    } else if (status == Transaction::get_extent_ret::PRESENT) {
      assert(ret->get_length() == length);
      // 事务已持有完整对象时，只等当前操作完成。
      if (ret->is_fully_loaded()) {
        SUBTRACET(seastore_cache, "{} {}~0x{:x} {} is present on t -- {}",
                  t, type, offset, length, laddr, *ret);
        return ret->wait_io().then([ret] {
	  return seastar::make_ready_future<CachedExtentRef>(ret);
        });
      } else {
        SUBDEBUGT(seastore_cache,
            "{} {}~0x{:x} {} is present on t without fully loaded, reading ... -- {}",
            t, type, offset, length, laddr, *ret);
        // 部分加载的既有对象需从零到末尾补齐缺口。
        return do_read_extent_maybe_partial<CachedExtent>(
          std::move(ret), 0, length, &t_src);
      }
    } else {
      SUBTRACET(seastore_cache, "{} {}~0x{:x} {} is absent on t, query cache ...",
                t, type, offset, length, laddr);
      // 未在事务内找到时，用访问回调跟踪读者并更新驻留顺序。
      auto f = [&t, this, t_src](CachedExtent &ext) {
	t.add_to_read_set(CachedExtentRef(&ext));
	touch_extent_fully(ext, &t_src, t.get_cache_hint());
      };
      // 将初始化动作交给具体类型分支，整个异步等待可被事务中断。
      return trans_intr::make_interruptible(
	do_get_caching_extent_by_type(
	  type, offset, laddr, length,
	  std::move(extent_init_func), std::move(f), &t_src)
      );
    }
  }

  // 仅用于已确认缺失的地址，按类型构造对象并传入整块校验依据。
  get_extent_by_type_ret _get_absent_extent_by_type(
    Transaction &t,
    extent_types_t type,
    paddr_t offset,
    laddr_t laddr,
    extent_len_t length,
    extent_init_func_t &&extent_init_func,
    uint32_t pin_crc);

  // 按日志起始序号持有尚未裁剪的反向条目，同序号允许多项。
  backref_entryrefs_by_seq_t backref_entryrefs_by_seq;
  // 按物理地址链接同一批对象，保留同址先退役再分配的次序。
  backref_entry_mset_t backref_entry_mset;

  // 查询结果按值复制并保留重复地址，不依赖原条目的挂钩寿命。
  using backref_entry_query_mset_t = std::multiset<
      backref_entry_t, backref_entry_t::cmp_t>;
  // 选取起始地址位于左闭右开区间内的分配和退役记录。
  backref_entry_query_mset_t get_backref_entries_in_range(
    paddr_t start,
    paddr_t end) {
    // 起点取首个不小于起始地址的条目。
    auto start_iter = backref_entry_mset.lower_bound(
      start,
      backref_entry_t::cmp_t());
    // 终点也取下界，因此恰好从结束地址开始的项不在结果中。
    auto end_iter = backref_entry_mset.lower_bound(
      end,
      backref_entry_t::cmp_t());
    backref_entry_query_mset_t res;
    // 逐项复制地址、长度和类型，保留同址的多次变化。
    for (auto it = start_iter;
	 it != end_iter;
	 it++) {
      res.emplace(it->paddr, it->laddr, it->len, it->type);
    }
    return res;
  }

  // 返回指定物理起点最后一条缓存变化，结果本身可能代表退役。
  std::optional<backref_entry_t> get_cached_backref_entry(paddr_t addr) {
    auto it = backref_entry_mset.lower_bound(
      addr,
      backref_entry_t::cmp_t());
    // 下界已越过末项时没有该地址的记录。
    if (it == backref_entry_mset.end()) {
      return std::nullopt;
    }
    // 沿相同物理地址前进，只取这一组最后的操作。
    while (it->paddr == addr) {
      auto &backref_entry = *it;
      ++it;
      // 先判断末尾再读取下一地址，避免越界解引用。
      if (it == backref_entry_mset.end() ||
          it->paddr != addr) {
        return backref_entry;
      }
    }
    // 下界直接落在更大地址时同样表示未命中。
    return std::nullopt;
  }

  // 借用按地址排列的变化集合供扫描，调用者不能借此延长条目寿命。
  const backref_entry_mset_t& get_backref_entry_mset() {
    return backref_entry_mset;
  }

  // 提供按提交顺序分组的条目，供反向树按序合并。
  backref_entryrefs_by_seq_t& get_backref_entryrefs_by_seq() {
    return backref_entryrefs_by_seq;
  }

  // 用段号中的设备编号查找提供者，缺少提供者时返回空指针。
  const segment_info_t* get_segment_info(segment_id_t sid) {
    auto provider = segment_providers_by_device_id[sid.device_id()];
    if (provider) {
      // 返回提供者维护的当前段信息，调用者借此核对段序号与用途。
      return &provider->get_seg_info(sid);
    } else {
      return nullptr;
    }
  }

public:
  /*
   * get_absent_extent_by_type
   *
   * Based on type, instantiate the correct concrete type
   * and read in the extent at location offset~length.
   *
   * The extent in query is supposed to be absent in Cache.
   *
   * User is responsible to call get_extent_viewable_by_trans()
   * *atomically* prior to call this method.
   */
  // 把具体初始化回调封装后交给运行时分派，可附带映射中的校验值。
  template <typename Func>
  get_extent_by_type_ret get_absent_extent_by_type(
    Transaction &t,             ///< [in] transaction
    extent_types_t type,        ///< [in] type tag
    paddr_t offset,             ///< [in] starting addr
    laddr_t laddr,              ///< [in] logical address if logical
    extent_len_t length,        ///< [in] length
    Func &&extent_init_func,    ///< [in] extent init func
    uint32_t pin_crc = CRC_NULL ///< [in] pin checksum (See: pin_to_extent)
  ) {
    return _get_absent_extent_by_type(
      t,
      type,
      offset,
      laddr,
      length,
      extent_init_func_t(std::forward<Func>(extent_init_func)),
      pin_crc);
  }

  // 不需要额外初始化时用空回调，沿用缺省的空校验标记。
  get_extent_by_type_ret get_absent_extent_by_type(
    Transaction &t,
    extent_types_t type,
    paddr_t offset,
    laddr_t laddr,
    extent_len_t length
  ) {
    return get_absent_extent_by_type(
      t, type, offset, laddr, length, [](CachedExtent &) {});
  }

  // 移除已合并到指定序号为止的反向条目，边界序号也在本批。
  void trim_backref_bufs(const journal_seq_t &trim_to) {
    LOG_PREFIX(Cache::trim_backref_bufs);
    SUBDEBUG(seastore_cache, "trimming to {}", trim_to);
    // 空集合无须定位裁剪边界，非空时不能越过最后一组。
    if (!backref_entryrefs_by_seq.empty()) {
      SUBDEBUG(seastore_cache, "backref_entryrefs_by_seq {} ~ {}, size={}",
               backref_entryrefs_by_seq.rbegin()->first,
               backref_entryrefs_by_seq.begin()->first,
               backref_entryrefs_by_seq.size());
      assert(backref_entryrefs_by_seq.rbegin()->first >= trim_to);
      // 以上界作为擦除终点，恰好保留所有更晚的分组。
      auto iter = backref_entryrefs_by_seq.upper_bound(trim_to);
      // 释放分组持有的引用，条目销毁时自动从地址集合脱钩。
      backref_entryrefs_by_seq.erase(backref_entryrefs_by_seq.begin(), iter);
    }
    if (backref_entryrefs_by_seq.empty()) {
      SUBDEBUG(seastore_cache, "backref_entryrefs_by_seq all trimmed");
    }
  }

  // 复用放置层的分配选项，避免缓存另行决定落点。
  using alloc_option_t = ExtentPlacementManager::alloc_option_t;
  /**
   * alloc_new_non_data_extent
   *
   * Allocates a fresh extent. if delayed is true, addr will be alloc'd later.
   * Note that epaddr can only be fed by the btree lba unittest for now
   */
  // 申请单个元数据区间，成功后由当前事务跟踪初始写入。
  template <typename T>
  TCachedExtentRef<T> alloc_new_non_data_extent(
    Transaction &t,         ///< [in, out] current transaction
    extent_len_t length,    ///< [in] length
    alloc_option_t opt      ///< [in] allocation options
  ) {
    LOG_PREFIX(Cache::alloc_new_non_data_extent);
    SUBTRACET(seastore_cache, "allocate {} 0x{:x}B, opt.hint={}, gen={}",
              t, T::TYPE, length, opt.hint, rewrite_gen_printer_t{opt.gen});
    // 放置层根据类型、字节数和提示选择地址、缓冲区与重写代次。
    auto result = epm.alloc_new_non_data_extent(t, T::TYPE, length, opt);
    // 无分配结果时进一步区分容量耗尽和等待降层两种情况。
    if (!result) {
      if (epm.is_full()) {
        SUBERRORT(seastore_cache, "insufficient space", t);
        // 放置层判定已满，向调用方报告空间不足。
        std::rethrow_exception(crimson::ct_error::enospc::exception_ptr());
      } else {
        SUBERRORT(seastore_cache, "insufficient space, wait for demoting", t);
        // 尚未判满时抛出 EAGAIN，若传到 run_writer_once 会触发断言。
        std::rethrow_exception(crimson::ct_error::eagain::exception_ptr());
      }
    }
    // 接管放置层返回的缓冲区并验证实际代次在允许范围内。
    auto ret = CachedExtent::make_cached_extent_ref<T>(std::move(result->bp));
    assert(is_rewrite_generation(
      result->gen,
      epm.dynamic_max_rewrite_generation));
    // 元数据初次写入固定采用回写策略，提交前归当前事务所有。
    ret->init(CachedExtent::extent_state_t::INITIAL_WRITE_PENDING,
              result->paddr,
              opt.hint,
              result->gen,
	      &t,
	      write_policy_t::WRITE_BACK);
    // 按返回的地址形态登记新块，供后续放置与日志准备使用。
    t.add_fresh_extent(ret);
    SUBDEBUGT(seastore_cache,
              "allocated {} 0x{:x}B extent at {}, hint={}, gen={} -- {}",
              t, T::TYPE, length, result->paddr,
              opt.hint, rewrite_gen_printer_t{result->gen}, *ret);
    return ret;
  }
  /**
   * alloc_new_data_extents
   *
   * Allocates a fresh extent. if delayed is true, addr will be alloc'd later.
   * Note that epaddr can only be fed by the btree lba unittest for now
   */
  // 按请求的总字节数申请数据区间，结果允许拆分成多块。
  template <typename T>
  std::vector<TCachedExtentRef<T>> alloc_new_data_extents(
    Transaction &t,         ///< [in, out] current transaction
    extent_len_t length,    ///< [in] length
    alloc_option_t opt      ///< [in] allocation options
  ) {
    LOG_PREFIX(Cache::alloc_new_data_extents);
    SUBTRACET(seastore_cache, "allocate {} 0x{:x}B, hint={}, gen={}",
              t, T::TYPE, length, opt.hint, rewrite_gen_printer_t{opt.gen});
    // 由放置层决定每段的实际地址、长度及代次。
    auto results = epm.alloc_new_data_extents(t, T::TYPE, length, opt);
    // 空结果表示本次未能分配，不能把它作为零块成功返回。
    if (results.empty()) {
      // 已满时抛出 ENOSPC，否则抛出 EAGAIN，缓存不会在这里等待降层或重试。
      if (epm.is_full()) {
        SUBERRORT(seastore_cache, "insufficient space", t);
        std::rethrow_exception(crimson::ct_error::enospc::exception_ptr());
      } else {
        SUBERRORT(seastore_cache, "insufficient space, wait for demoting", t);
        std::rethrow_exception(crimson::ct_error::eagain::exception_ptr());
      }
    }
    std::vector<TCachedExtentRef<T>> extents;
    // 按返回顺序逐块接管缓冲区，每块分别检查实际重写代次。
    for (auto &result : results) {
      auto ret = CachedExtent::make_cached_extent_ref<T>(std::move(result.bp));
      assert(is_rewrite_generation(
	result.gen,
	epm.dynamic_max_rewrite_generation));
      // 数据块保留调用者指定的写策略，并标明所属事务。
      ret->init(CachedExtent::extent_state_t::INITIAL_WRITE_PENDING,
                result.paddr,
                opt.hint,
                result.gen,
                &t,
		opt.write_policy);
      // 每个数据区间单独登记，事务可分别决定如何完成其初始写入。
      t.add_fresh_extent(ret);
      SUBDEBUGT(seastore_cache,
                "allocated {} 0x{:x}B extent at {}, hint={}, gen={} -- {}",
                t, T::TYPE, length, result.paddr,
                opt.hint, rewrite_gen_printer_t{result.gen}, *ret);
      // 结果向量保持分配顺序，供调用方逐段建立映射。
      extents.emplace_back(std::move(ret));
    }
    return extents;
  }

  /**
   * alloc_remapped_extent
   *
   * Allocates an EXIST_CLEAN extent. Use the buffer to fill the new extent
   * if buffer exists.
   */
  // 为原有物理范围创建新的逻辑映射，不向放置层申请另一份空间。
  template <typename T>
  TCachedExtentRef<T> alloc_remapped_extent(
    Transaction &t,
    laddr_t remap_laddr,
    paddr_t remap_paddr,
    extent_len_t remap_offset,
    extent_len_t remap_length,
    const std::optional<ceph::bufferptr> &original_bptr) {
    LOG_PREFIX(Cache::alloc_remapped_extent);
    TCachedExtentRef<T> ext;
    // 已有源缓冲区时直接从原内容中取出保留范围。
    if (original_bptr.has_value()) {
      // Remap leftovers are block-aligned and SeaStore block_size is a
      // multiple of CEPH_PAGE_SIZE after mkfs, so the leftover slice must
      // already be page-aligned. share_ok is true here, so skip and
      // page-aligned are the same; we share the parent buffer.
      // 源地址、源长度和切片的字节偏移及长度均须满足页对齐约束。
      ceph_assert(original_bptr->is_page_aligned());
      ceph_assert(original_bptr->is_n_page_sized());
      ceph_assert(remap_offset % CEPH_PAGE_SIZE == 0);
      ceph_assert(remap_length % CEPH_PAGE_SIZE == 0);
      // 干净切片允许共享底层内存，第一次修改时才需要隔离。
      auto nbp = maybe_page_aligned_bptr(
        *original_bptr,
        remap_offset,
        remap_length,
        true /* share_ok */
#ifdef CRIMSON_DETAILED_SAMPLING
        , stats.remap_bptr_copy
        , stats.remap_bptr_skip
#endif
        );
      // ExtentPlacementManager::alloc_new_extent will make a new
      // (relative/temp) paddr, so make extent directly
      ext = CachedExtent::make_cached_extent_ref<T>(std::move(nbp));
    } else {
      // 没有源内容时只记录映射长度，实际字节由后续读取补齐。
      ext = CachedExtent::make_cached_extent_ref<T>(remap_length);
    }

    // 使用既有干净状态保留真实物理位置，区别于需要写入新内容的对象。
    ext->init(CachedExtent::extent_state_t::EXIST_CLEAN,
	      remap_paddr,
	      PLACEMENT_HINT_NULL,
	      NULL_GENERATION,
              &t,
	      write_policy_t::WRITE_BACK);

    auto extent = ext->template cast<T>();
    // 先绑定新的逻辑起点，再让事务将它归入既有区间列表。
    extent->set_laddr(remap_laddr);
    t.add_fresh_extent(ext);
    SUBTRACET(seastore_cache, "allocated {} 0x{:x}B, hint={}, has ptr? {} -- {}",
      t, T::TYPE, remap_length, remap_laddr, original_bptr.has_value(), *extent);
    return extent;
  }

  // 按逻辑类型重映射旧范围，源缓冲区可缺省。
  CachedExtentRef alloc_remapped_extent_by_type(
    Transaction &t,
    extent_types_t type,
    laddr_t remap_laddr,
    paddr_t remap_paddr,
    extent_len_t remap_offset,
    extent_len_t remap_length,
    const std::optional<ceph::bufferptr> &original_bptr);

  /**
   * alloc_new_non_data_extent_by_type
   *
   * Allocates a fresh non data extent.  addr will be relative until commit.
   */
  // 将元数据放置提示、期望代次、地址提示与跟踪标志交给具体分配器。
  CachedExtentRef alloc_new_non_data_extent_by_type(
    Transaction &t,        ///< [in, out] current transaction
    extent_types_t type,   ///< [in] type tag
    extent_len_t length,   ///< [in] length
    placement_hint_t hint, ///< [in] user hint
    rewrite_gen_t gen,     ///< [in] rewrite generation
    paddr_t paddr_hint,
    bool is_tracked
    );

  /**
   * alloc_new_data_extents_by_type
   *
   * Allocates fresh data extents.  addr will be relative until commit.
   */
  // 按数据类型分派，返回覆盖本次分配的全部区间引用。
  std::vector<CachedExtentRef> alloc_new_data_extents_by_type(
    Transaction &t,        ///< [in, out] current transaction
    extent_types_t type,   ///< [in] type tag
    extent_len_t length,   ///< [in] length
    alloc_option_t opt     ///< [in] allocation options
    );

  /**
   * retire_absent_extent_addr_by_type
   *
   * Construct a fresh extent, and add it to the retired_set of the transaction.
   */
  // 未加载的旧映射也能通过类型和地址构造占位对象并登记退役。
  CachedExtentRef retire_absent_extent_addr_by_type(
    Transaction &t,
    laddr_t laddr,
    paddr_t addr,
    extent_len_t length,
    extent_types_t type,
    extent_init_func_t &&extent_init_func);

  /**
   * Allocates mutable buffer from extent_set on offset~len
   *
   * TODO: Note, currently all implementations literally copy the
   * buffer.  This needn't be true, CachedExtent implementations could
   * choose to refer to the same buffer unmodified until commit and just
   * buffer the mutations in an ancillary data structure.
   *
   * @param current transaction
   * @param extent to duplicate
   * @return mutable extent
   */
  // 返回本事务可修改的对象，调用方应使用返回值继续写入。
  CachedExtentRef duplicate_for_write(
    Transaction &t,    ///< [in, out] current transaction
    CachedExtentRef i  ///< [in] ref to existing extent
  );

  /**
   * set_segment_provider
   *
   * Set to provide segment information to help identify out-dated delta.
   *
   * FIXME: This is specific to the segmented implementation
   */
  // 接管按设备编号排列的提供者指针数组，提供者本身由外部管理。
  void set_segment_providers(std::vector<SegmentProvider*> &&providers) {
    segment_providers_by_device_id = std::move(providers);
  }

  /**
   * prepare_record
   *
   * Construct the record for Journal from transaction.
   */
  // 根据事务各列表生成待提交记录，返回时共享版本可能仍在等待日志。
  record_t prepare_record(
    Transaction &t, ///< [in, out] current transaction
    const journal_seq_t &journal_head,
    const journal_seq_t &journal_dirty_tail
  );

  /**
   * complete_commit
   *
   * Must be called upon completion of write.  Releases blocks on mutating
   * extents, fills in addresses, and calls relevant callbacks on fresh
   * and mutated exents.
   */
  // 日志写成功并进入 finalize 后调用，记录基址用于解析内联地址，起始序号标记日志依赖。
  void complete_commit(
    Transaction &t,            ///< [in, out] current transaction
    paddr_t final_block_start, ///< [in] offset of initial block
    journal_seq_t seq          ///< [in] journal commit seq
  );

  /**
   * init
   */
  // 建立专用脏根，供格式化或挂载重放继续填充。
  void init();

  /**
   * mkfs
   *
   * Alloc initial root node and add to t.  The intention is for other
   * components to use t to adjust the resulting root ref prior to commit.
   */
  // 格式化阶段的根访问沿用事务错误通道。
  using mkfs_iertr = base_iertr;
  // 将根修改登记到调用者的事务，调用者另行提交。
  mkfs_iertr::future<> mkfs(Transaction &t);

  /**
   * close
   *
   * TODO: should flush dirty blocks
   */
  // 关闭接口声明可报告输入输出错误。
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 释放缓存持有的引用，不在此处提交剩余事务。
  close_ertr::future<> close();

  /**
   * replay_delta
   *
   * Intended for use in Journal::delta. For each delta, should decode delta,
   * read relevant block from disk or cache (using correct type), and call
   * CachedExtent::apply_delta marking the extent dirty.
   *
   * Returns whether the delta is applied.
   */
  // 重放读取基块时可能向挂载流程返回输入输出错误。
  using replay_delta_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 布尔值表示是否应用，分配增量成功时也可以没有区间引用。
  using replay_delta_ret = replay_delta_ertr::future<
    std::pair<bool, CachedExtentRef>>;
  // 用各自的恢复起点筛选分配与内容增量，以记录基址解释相对地址。
  replay_delta_ret replay_delta(
    journal_seq_t seq,
    paddr_t record_block_base,
    const delta_info_t &delta,
    const journal_seq_t &dirty_tail,
    const journal_seq_t &alloc_tail,
    sea_time_point modify_time);

  /**
   * init_cached_extents
   *
   * Calls passed lambda for each dirty cached block.  Intended for use
   * after replay to allow lba_manager (or w/e) to read in any ancestor
   * blocks.
   */
  // 挂载验证回调通过事务错误通道报告失败。
  using init_cached_extents_iertr = base_iertr;
  // 所有候选完成存活判定后只返回完成信号。
  using init_cached_extents_ret = init_cached_extents_iertr::future<>;
  // 让映射管理器逐项确认重放对象是否仍被当前树引用。
  template <typename F>
  init_cached_extents_ret init_cached_extents(
    Transaction &t,
    F &&f)
  {
    LOG_PREFIX(Cache::init_cached_extents);
    SUBINFOT(seastore_cache,
        "start with {}(0x{:x}B) extents, {} dirty, dirty_from={}, alloc_from={}",
        t,
        extents_index.size(),
        extents_index.get_bytes(),
        dirty.size(),
        get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
        get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL));

    // journal replay should has been finished at this point,
    // Cache::root should have been inserted to the dirty list
    assert(root->is_stable_dirty());
    // 保留启动索引中的全部对象，验证期间允许从原索引删除无效项。
    std::vector<CachedExtentRef> _dirty;
    for (auto &e : extents_index) {
      _dirty.push_back(CachedExtentRef(&e));
    }
    // 将回调和强引用快照托管到整个异步遍历结束。
    return seastar::do_with(
      std::forward<F>(f),
      std::move(_dirty),
      [this, FNAME, &t](auto &f, auto &refs) mutable
    {
      // 顺序等待每项验证，避免持有跨等待可能失效的索引迭代器。
      return trans_intr::do_for_each(
        refs,
        [this, FNAME, &t, &f](auto &e)
      {
        SUBTRACET(seastore_cache, "inspecting extent ... -- {}", t, *e);
        // 调用方按节点类型交给反向树或逻辑地址树核实存活性。
        return f(t, e
        ).si_then([this, FNAME, &t, e](bool is_alive) {
          // 仅在验证成功且确认不再存活时才撤下缓存对象。
          if (!is_alive) {
            SUBDEBUGT(seastore_cache, "extent is not alive, remove extent -- {}", t, *e);
            // 先按原状态出队，再置失效并推进读者验证代数。
            remove_extent(e, nullptr);
	    e->set_invalid(t);
	    ++invalidation_epoch;
          } else {
            SUBDEBUGT(seastore_cache, "extent is alive -- {}", t, *e);
          }
        });
      });
    }).handle_error_interruptible(
      // 验证错误向挂载方传播，不能把读取失败解释为对象已死。
      init_cached_extents_iertr::pass_further{},
      crimson::ct_error::assert_all(
        "Invalid error in Cache::init_cached_extents"
      )
    ).si_then([this, FNAME, &t] {
      SUBINFOT(seastore_cache,
          "finish with {}(0x{:x}B) extents, {} dirty, dirty_from={}, alloc_from={}",
          t,
          extents_index.size(),
          extents_index.get_bytes(),
          dirty.size(),
          get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
          get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL));
    });
  }

  /**
   * update_extent_from_transaction
   *
   * Updates passed extent based on t.  If extent has been retired,
   * a null result will be returned.
   */
  // 从已有引用恢复当前事务应使用的版本，根有独立的事务入口。
  CachedExtentRef update_extent_from_transaction(
    Transaction &t,
    CachedExtentRef extent) {
    // 根优先使用本事务先前绑定的版本，包括已经取得的写副本。
    if (extent->get_type() == extent_types_t::ROOT) {
      if (t.root) {
	return t.root;
      } else {
	// 首次遇到根时记录读取并固定该引用。
	t.add_to_read_set(extent);
	t.root = extent->cast<RootBlock>();
	return extent;
      }
    } else {
      // 只有共享稳定对象需要经事务登记访问。
      if (extent->is_stable()) {
	std::ignore = t.maybe_add_to_read_set(extent);
      }
      // 返回私有替代版本或稳定原件，已退役时可能为空。
      return extent->maybe_get_transactional_view(t);
    }
  }

  /**
   * print
   *
   * Dump summary of contents (TODO)
   */
  std::ostream &print(
    std::ostream &out) const {
    return out;
  }

  /**
   * get_next_dirty_extents
   *
   * Returns extents with get_dirty_from() < seq and adds to read set of
   * t.
   */
  // 裁剪候选的等待允许事务中断。
  using get_next_dirty_extents_iertr = base_iertr;
  // 以强引用向重写阶段移交本批仍有效的对象。
  using get_next_dirty_extents_ret = get_next_dirty_extents_iertr::future<
    std::vector<CachedExtentRef>>;
  // 只选目标序号之前的整块，普通候选由结果持有，根还要绑定到裁剪事务。
  get_next_dirty_extents_ret get_next_dirty_extents(
    Transaction &t,
    journal_seq_t seq,
    size_t max_bytes);

  /// returns std::nullopt if no pending alloc-infos
  // 最早尚未裁剪的反向条目决定分配日志的恢复起点。
  std::optional<journal_seq_t> get_oldest_backref_dirty_from() const {
    LOG_PREFIX(Cache::get_oldest_backref_dirty_from);
    // 无分组时提交回调回退到本次起始序号，裁剪器仅在启用分配尾时采用它。
    if (backref_entryrefs_by_seq.empty()) {
      SUBDEBUG(seastore_cache, "backref_oldest: null");
      return std::nullopt;
    }
    // 有序分组的首键必须是真实提交序号。
    auto oldest = backref_entryrefs_by_seq.begin()->first;
    SUBDEBUG(seastore_cache, "backref_oldest: {}", oldest);
    ceph_assert(oldest != JOURNAL_SEQ_NULL);
    return oldest;
  }

  /// returns std::nullopt if no dirty extents
  /// returns JOURNAL_SEQ_NULL if the oldest dirty extent is still pending
  // 读取脏链表的最早依赖，区分空链表与队首尚未取得序号。
  std::optional<journal_seq_t> get_oldest_dirty_from() const {
    LOG_PREFIX(Cache::get_oldest_dirty_from);
    // 空链表没有需要保留的脏增量。
    if (dirty.empty()) {
      SUBDEBUG(seastore_cache, "dirty_oldest: null");
      return std::nullopt;
    } else {
      // 队首尚未定序时返回有值的 JOURNAL_SEQ_NULL，裁剪器保留原脏尾。
      auto oldest = dirty.begin()->get_dirty_from();
      if (oldest == JOURNAL_SEQ_NULL) {
	SUBDEBUG(seastore_cache, "dirty_oldest: pending");
      } else {
	SUBDEBUG(seastore_cache, "dirty_oldest: {}", oldest);
      }
      return oldest;
    }
  }

  /// Dump live extents
  void dump_contents();

  /**
   * backref_extent_entry_t
   *
   * All the backref extent entries have to be indexed by paddr in memory,
   * so they can be retrived by range during cleaning.
   *
   * See BtreeBackrefManager::retrieve_backref_extents_in_range()
   */
  // 单独记录反向树节点所在位置，让回收扫描能从物理位置找回树键。
  struct backref_extent_entry_t {
    // 同时保存节点物理位置、所管键域起点和具体节点类型。
    backref_extent_entry_t(
      paddr_t paddr,
      paddr_t key,
      extent_types_t type)
      : paddr(paddr), key(key), type(type) {}
    // 节点自身的物理起点，也是集合排序键。
    paddr_t paddr = P_ADDR_NULL;
    // 节点负责的最小物理地址键，不要求等于节点自身位置。
    paddr_t key = P_ADDR_NULL;
    // 标识反向树的内部节点或叶节点。
    extent_types_t type = extent_types_t::ROOT;
    // 比较时只看节点物理位置，允许直接用物理地址查询。
    struct cmp_t {
      // 启用异构查找，省去构造临时节点记录。
      using is_transparent = paddr_t;
      // 同址记录在集合中等价，即使树键不同也不能重复占位。
      bool operator()(
	const backref_extent_entry_t &l,
	const backref_extent_entry_t &r) const {
	return l.paddr < r.paddr;
      }
      // 以查询地址作为左操作数时和节点起点比较。
      bool operator()(
	const paddr_t &l,
	const backref_extent_entry_t &r) const {
	return l < r.paddr;
      }
      // 以记录作为左操作数时沿用同一排序规则。
      bool operator()(
	const backref_extent_entry_t &l,
	const paddr_t &r) const {
	return l.paddr < r;
      }
    };
  };

  void update_tree_extents_num(extent_types_t type, int64_t delta) {
    switch (type) {
    case extent_types_t::LADDR_INTERNAL:
      [[fallthrough]];
    case extent_types_t::DINK_LADDR_LEAF:
      [[fallthrough]];
    case extent_types_t::LADDR_LEAF:
      stats.lba_tree_extents_num += delta;
      ceph_assert(stats.lba_tree_extents_num >= 0);
      return;
    case extent_types_t::OMAP_INNER:
      [[fallthrough]];
    case extent_types_t::OMAP_LEAF:
      stats.omap_tree_extents_num += delta;
      ceph_assert(stats.lba_tree_extents_num >= 0);
      return;
    case extent_types_t::ONODE_BLOCK_STAGED:
      stats.onode_tree_extents_num += delta;
      ceph_assert(stats.onode_tree_extents_num >= 0);
      return;
    case extent_types_t::BACKREF_INTERNAL:
      [[fallthrough]];
    case extent_types_t::BACKREF_LEAF:
      stats.backref_tree_extents_num += delta;
      ceph_assert(stats.backref_tree_extents_num >= 0);
      return;
    default:
      return;
    }
  }

  uint64_t get_omap_tree_depth() {
    return stats.omap_tree_depth;
  }

  // 挂载完成后停用并清空物理索引，后续不再靠它维护运行期视图。
  void boot_done() {
    booting = false;
    extents_index.clear();
  }

  // 描述一次局部读取，同一区间可以对应多个字节范围。
  template <typename T>
  struct read_extent_t {
    // 保留目标对象，异步读取期间缓冲区仍归该对象管理。
    TCachedExtentRef<T> extent;
    // 从区间起点开始计算的字节偏移。
    const extent_len_t offset = 0;
    // 本次需要覆盖的字节数，不能超出目标区间。
    const extent_len_t length = 0;
  };
  // 先区分已有读写和可批量下发的缺失范围，再等待两组操作。
  template <typename T>
  get_extent_iertr::future<> read_extents_maybe_partial(
    Transaction &t,
    std::vector<read_extent_t<T>> &&exts)
  {
    LOG_PREFIX(Cache::read_extents_maybe_partial);
    // 把请求向量移入协程，跨越等待持有所有区间。
    auto extents = std::move(exts);
    // 保存必须单独等待的命中或在途操作。
    std::vector<get_extent_iertr::future<>> read_extent_futs;
    // 收集尚未被其他操作占用的缺失范围，稍后合并连续读取。
    std::vector<read_extent_t<T>> absent_extents;
    // 每个请求都先按当前加载状态分类，不能只看对象是否存在。
    for (auto &ext : extents) {
      auto &extent = ext.extent;
      SUBDEBUGT(seastore_cache, "reading extent {} 0x{:x}~0x{:x} ...",
	       t, *extent, ext.offset, ext.length);
      // 请求起点和长度按设备块大小对齐，目标必须已取得绝对地址。
      assert(is_aligned(ext.offset, get_block_size()));
      assert(is_aligned(ext.length, get_block_size()));
      assert(extent->get_paddr().is_absolute());
      // 范围已有缓冲区时只等完成通知，无需再发起设备读。
      if (extent->is_range_loaded(ext.offset, ext.length)) {
	// the range of the extent has already been loaded, just do wait_io
	SUBDEBUG(seastore_cache, "extent loaded");
	read_extent_futs.emplace_back(
	  trans_intr::make_interruptible(
	    extent->wait_io()
	  ).then_interruptible([] { return get_extent_iertr::now(); }));
	continue;
      }
      // 同一区间正在读写时走单独补读路径，等待后重新判断缺口。
      if (extent->is_pending_io()) {
	// the extent is pending on an outstanding io,
	// fallback to single extent loading
	read_extent_futs.emplace_back(
	  read_extent_maybe_partial(t, extent, ext.offset, ext.length
	  ).discard_result());
	continue;
      }
      // 只有空闲的干净对象可直接加入这轮批量读取。
      assert(extent->state == CachedExtent::extent_state_t::EXIST_CLEAN ||
	     extent->state == CachedExtent::extent_state_t::CLEAN);
      absent_extents.emplace_back(ext);
    }
    // 合并读取成功后才汇合先前已启动的等待，任一组失败都不能报告整批成功。
    co_await read_absent_extents_maybe_partial(t, std::move(absent_extents));
    co_await trans_intr::parallel_for_each(
      read_extent_futs, [](auto &fut) { return std::move(fut); });
  }

  // 按物理地址所属设备判断层级，不能从缓存命中状态推断冷热。
  bool is_on_cold_tier(paddr_t paddr) const {
    return epm.is_cold_device(paddr.get_device_id());
  }
private:
  // 全量访问用零偏移和区间总字节数更新驻留策略。
  void touch_extent_fully(
      CachedExtent &ext,
      const Transaction::src_t* p_src,
      cache_hint_t hint)
  {
    touch_extent_by_range(ext, p_src, hint, 0, ext.get_length());
  }

  /// Update extent pinboard for access to ref
  ///
  /// The extent must be touched before read_extent(), otherwise it is
  /// incorrect to detect sequential read using load_start and load_length.
  // 按本次访问的字节范围决定是否调整干净区间的驻留位置。
  void touch_extent_by_range(
      CachedExtent &ext,
      const Transaction::src_t* p_src,
      cache_hint_t hint,
      extent_len_t load_start,
      extent_len_t load_length)
  {
    assert(ext.get_paddr().is_absolute());
    // 影子副本不独立参与驻留排序。
    if (ext.is_shadow_extent()) {
      return;
    }
    // 不缓存提示只在这里排除逻辑区间，物理节点仍可参与缓存。
    if (hint == CACHE_HINT_NOCACHE && is_logical_type(ext.get_type())) {
      return;
    }
    // 脏版本由脏链表持有，只有稳定干净的对象进入驻留队列。
    if (ext.is_stable_clean()) {
      pinboard->move_to_top(ext, p_src, load_start, load_length);
    }
  }

  // 借用分片放置层，提供地址分配、设备读取和空间记账。
  ExtentPlacementManager& epm;
  // when delta-based overwrite is enabled, RANDOM_BLOCK data extents may be
  // mutated in place, leaving their LBA-leaf crc stale; see _read_extent().
  // 覆写配置非零时，随机块原地更新可能使映射中的校验值暂时滞后。
  const bool delta_based_overwrite_enabled;
  // When true, compute and verify full-block prev_crc/final_crc on every
  // metadata journal delta commit.
  // 是否为通常可推迟校验的增量也计算整块校验值。
  const bool delta_crc_check;
  // 当前共享根，事务可另持尚未发布的私有根。
  RootBlockRef root;               ///< ref to current root
  // 启动时按物理地址串联重放版本，挂载完成后清空。
  ExtentIndex extents_index;             ///< set of live extents

  // FIXME: This is specific to the segmented implementation
  // 以设备编号为下标借用段信息提供者，空槽表示没有可查的段信息。
  std::vector<SegmentProvider*> segment_providers_by_device_id;

  // 从零开始先递增再分配，标识本缓存创建的事务。
  transaction_id_t next_id = 0;

  /// See Transaction::is_reader_stale()
  // 每次共享版本失效时推进，读事务据此避免无变化时反复扫描。
  uint64_t invalidation_epoch = 0;

  // 强制保留反向映射时，即使全部设备使用随机块后端也不省略。
  const bool force_backref = false;

  // Fixed bucket array backing laddr_index. The intrusive set never rehashes,
  // so this is sized generously; if the index outgrows it, lookups just get
  // slower (longer chains), never incorrect. Each bucket is one pointer.
  // 桶数固定为二的幂，条目增多只会延长冲突链。
  static constexpr std::size_t LADDR_INDEX_BUCKETS = 8192; // power of 2
  // 由缓存直接持有桶存储，生命周期覆盖下方的侵入式索引。
  laddr_extent_index_t::bucket_type laddr_index_buckets[LADDR_INDEX_BUCKETS];

  // doesn't hold refs, so it never keeps an evicted extent alive; evicted
  // extents self-unlink via their auto_unlink hook, see ~LogicalCachedExtent()
  // 从逻辑地址定位符合条件的稳定对象，索引挂钩不延长对象寿命。
  laddr_extent_index_t laddr_index;

  /**
   * dirty
   *
   * holds refs to dirty extents.  Ordered by CachedExtent::get_dirty_from().
   */
  // 按恢复所需的最早日志位置排列并持有脏区间，队首约束脏日志尾。
  CachedExtent::primary_ref_list dirty;

  // 以反向树节点自身的物理起点排序并去重。
  using backref_extent_entry_query_set_t =
    std::set<
      backref_extent_entry_t,
      backref_extent_entry_t::cmp_t>;
  // 保存反向树节点位置，独立于普通区间的反向条目。
  backref_extent_entry_query_set_t backref_extents;

  // 在挂载扫描或新节点提交时登记绝对地址和节点键。
  void add_backref_extent(
    paddr_t paddr,
    paddr_t key,
    extent_types_t type) {
    assert(paddr.is_absolute());
    // 同一物理地址只允许一个有效反向树节点。
    auto [iter, inserted] = backref_extents.emplace(paddr, key, type);
    boost::ignore_unused(inserted);
    assert(inserted);
  }

  // 退役时按节点物理地址删除，未找到则无需更新。
  void remove_backref_extent(paddr_t paddr) {
    auto iter = backref_extents.find(paddr);
    if (iter != backref_extents.end())
      backref_extents.erase(iter);
  }

  // 复制物理起点在指定闭区间内的反向树节点记录。
  backref_extent_entry_query_set_t get_backref_extents_in_range(
    paddr_t start,
    paddr_t end) {
    auto start_iter = backref_extents.lower_bound(start);
    // 终点使用上界，包含起点恰好等于结束地址的节点。
    auto end_iter = backref_extents.upper_bound(end);
    backref_extent_entry_query_set_t res;
    res.insert(start_iter, end_iter);
    return res;
  }

  // 允许树实现直接使用缓存中的反向变化和节点位置。
  friend class crimson::os::seastore::backref::BtreeBackrefManager;
  // 反向映射管理接口可访问按提交序号组织的待合并条目。
  friend class crimson::os::seastore::BackrefManager;

  // 持有干净区间的驻留管理器，脏区间另由链表保活。
  ExtentPinboardRef pinboard;

  btree_cursor_stats_t cursor_stats;
  struct invalid_trans_efforts_t {
    io_stat_t read;
    io_stat_t mutate;
    uint64_t mutate_delta_bytes = 0;
    io_stat_t retire;
    io_stat_t fresh;
    io_stat_t fresh_ool_written;
    counter_by_extent_t<uint64_t> num_trans_invalidated;
    uint64_t total_trans_invalidated = 0;
    uint64_t num_ool_records = 0;
    uint64_t ool_record_bytes = 0;
  };

  struct commit_trans_efforts_t {
    counter_by_extent_t<io_stat_t> read_by_ext;
    counter_by_extent_t<io_stat_t> mutate_by_ext;
    counter_by_extent_t<uint64_t> delta_bytes_by_ext;
    counter_by_extent_t<io_stat_t> retire_by_ext;
    counter_by_extent_t<io_stat_t> fresh_invalid_by_ext; // inline but is already invalid (retired)
    counter_by_extent_t<io_stat_t> fresh_inline_by_ext;
    counter_by_extent_t<io_stat_t> fresh_ool_by_ext;
    uint64_t num_trans = 0; // the number of inline records
    uint64_t num_ool_records = 0;
    uint64_t ool_record_metadata_bytes = 0;
    uint64_t ool_record_data_bytes = 0;
    uint64_t inline_record_metadata_bytes = 0; // metadata exclude the delta bytes
  };

  struct success_read_trans_efforts_t {
    io_stat_t read;
    uint64_t num_trans = 0;
  };

  struct tree_efforts_t {
    uint64_t num_inserts = 0;
    uint64_t num_erases = 0;
    uint64_t num_updates = 0;

    void increment(const Transaction::tree_stats_t& incremental) {
      num_inserts += incremental.num_inserts;
      num_erases += incremental.num_erases;
      num_updates += incremental.num_updates;
    }
  };

  /// Reader tracking is not bounded, see Transaction::reader_extents.
  /// Only counted, to tell whether big readers happen.
  static constexpr std::size_t LARGE_READER_EXTENTS = 1024;

  static constexpr std::size_t NUM_SRC_COMB =
      TRANSACTION_TYPE_MAX * (TRANSACTION_TYPE_MAX + 1) / 2;

  struct {
    counter_by_src_t<uint64_t> trans_created_by_src;
    counter_by_src_t<commit_trans_efforts_t> committed_efforts_by_src;
    counter_by_src_t<invalid_trans_efforts_t> invalidated_efforts_by_src;
    success_read_trans_efforts_t success_read_efforts;
    /// READ transactions that tracked more than LARGE_READER_EXTENTS entries
    uint64_t large_read_trans = 0;

    uint64_t dirty_bytes = 0;
    counter_by_extent_t<cache_size_stats_t> dirty_sizes_by_ext;
    dirty_io_stats_t dirty_io;
    counter_by_src_t<counter_by_extent_t<dirty_io_stats_t> >
      dirty_io_by_src_ext;

    cache_access_stats_t access;
    counter_by_src_t<uint64_t> cache_absent_by_src;
    counter_by_src_t<counter_by_extent_t<cache_access_stats_t> >
      access_by_src_ext;
    counter_by_src_t<counter_by_extent_t<uint64_t> >
      laddr_lookups_by_src_ext;
    counter_by_src_t<counter_by_extent_t<uint64_t> >
      laddr_index_hits_by_src_ext;
    counter_by_src_t<counter_by_extent_t<uint64_t> >
      omap_root_txn_hits_by_src_ext;

    uint64_t onode_tree_depth = 0;
    int64_t onode_tree_extents_num = 0;
    counter_by_src_t<tree_efforts_t> committed_onode_tree_efforts;
    counter_by_src_t<tree_efforts_t> invalidated_onode_tree_efforts;

    uint64_t omap_tree_depth = 0;
    int64_t omap_tree_extents_num = 0;
    counter_by_src_t<tree_efforts_t> committed_omap_tree_efforts;
    counter_by_src_t<tree_efforts_t> invalidated_omap_tree_efforts;

    uint64_t lba_tree_depth = 0;
    int64_t lba_tree_extents_num = 0;
    counter_by_src_t<tree_efforts_t> committed_lba_tree_efforts;
    counter_by_src_t<tree_efforts_t> invalidated_lba_tree_efforts;

    uint64_t backref_tree_depth = 0;
    int64_t backref_tree_extents_num = 0;
    counter_by_src_t<tree_efforts_t> committed_backref_tree_efforts;
    counter_by_src_t<tree_efforts_t> invalidated_backref_tree_efforts;

    std::array<uint64_t, NUM_SRC_COMB> trans_conflicts_by_srcs;
    counter_by_src_t<uint64_t> trans_conflicts_by_unknown;

    uint64_t write_hit_hot = 0;
    uint64_t write_hit_cold = 0;
    uint64_t read_hit_hot = 0;
    uint64_t read_hit_cold = 0;

  #ifdef CRIMSON_DETAILED_SAMPLING
    uint64_t remap_bptr_copy = 0;
    uint64_t remap_bptr_skip = 0;
    uint64_t exist_mutate_bptr_copy = 0;
    uint64_t exist_mutate_bptr_skip = 0;
  #endif

    rewrite_stats_t trim_rewrites;
    rewrite_stats_t reclaim_rewrites;
    rewrite_stats_t promote_rewrites;
    rewrite_stats_t demote_rewrites;
  } stats;

  mutable dirty_io_stats_t last_dirty_io;
  mutable counter_by_src_t<counter_by_extent_t<dirty_io_stats_t> >
    last_dirty_io_by_src_ext;
  mutable rewrite_stats_t last_trim_rewrites;
  mutable rewrite_stats_t last_reclaim_rewrites;
  mutable rewrite_stats_t last_promote_rewrites;
  mutable rewrite_stats_t last_demote_rewrites;
  mutable cache_access_stats_t last_access;
  mutable counter_by_src_t<uint64_t> last_cache_absent_by_src;
  mutable counter_by_src_t<counter_by_extent_t<cache_access_stats_t> >
    last_access_by_src_ext;

  void account_conflict(Transaction::src_t src1, Transaction::src_t src2) {
    assert(src1 < Transaction::src_t::MAX);
    assert(src2 < Transaction::src_t::MAX);
    if (src1 > src2) {
      std::swap(src1, src2);
    }
    // impossible combinations
    // should be consistent with trans_srcs_invalidated in register_metrics()
    assert(!(src1 == Transaction::src_t::READ &&
             src2 == Transaction::src_t::READ));
    assert(!(src1 == Transaction::src_t::TRIM_DIRTY &&
             src2 == Transaction::src_t::TRIM_DIRTY));
    assert(!(src1 == Transaction::src_t::CLEANER_MAIN &&
	     src2 == Transaction::src_t::CLEANER_MAIN));
    assert(!(src1 == Transaction::src_t::CLEANER_COLD &&
	     src2 == Transaction::src_t::CLEANER_COLD));
    assert(!(src1 == Transaction::src_t::PROMOTE &&
	     src2 == Transaction::src_t::PROMOTE));
    assert(!(src1 == Transaction::src_t::DEMOTE &&
	     src2 == Transaction::src_t::DEMOTE));
    assert(!(src1 == Transaction::src_t::TRIM_ALLOC &&
             src2 == Transaction::src_t::TRIM_ALLOC));

    auto src1_value = static_cast<std::size_t>(src1);
    auto src2_value = static_cast<std::size_t>(src2);
    auto num_srcs = static_cast<std::size_t>(Transaction::src_t::MAX);
    auto conflict_index = num_srcs * src1_value + src2_value -
        src1_value * (src1_value + 1) / 2;
    assert(conflict_index < NUM_SRC_COMB);
    ++stats.trans_conflicts_by_srcs[conflict_index];
  }

  seastar::metrics::metric_group metrics;
  void register_metrics(store_index_t store_index);

  // 把每条变化链接到物理地址集合，引用仍由传入容器持有。
  void apply_backref_mset(
      backref_entry_refs_t& backref_entries) {
    for (auto& entry : backref_entries) {
      backref_entry_mset.insert(*entry);
    }
  }

  // 将整批条目的所有权转入日志序号分组，同序号按顺序追加。
  void apply_backref_byseq(
      backref_entry_refs_t&& backref_entries,
      const journal_seq_t& seq);

  // 对已经取得提交序号的变化同时建立两种查询关系。
  void commit_backref_entries(
      backref_entry_refs_t&& backref_entries,
      const journal_seq_t& seq) {
    // 先借用条目建立地址链接，再移动持有它们的容器。
    apply_backref_mset(backref_entries);
    apply_backref_byseq(std::move(backref_entries), seq);
  }

  /// Add extent to extents handling dirty and refcounting
  ///
  /// Note, it must follows with add_to_dirty() or touch_extent().
  // 启动阶段登记稳定对象，运行期调用不会重建物理索引。
  void add_extent(CachedExtentRef ref);

  /// Mark exising extent ref dirty -- mainly for replay
  // 重放时仅首次变脏需要从干净缓存转入脏链表。
  void mark_dirty(CachedExtentRef ref);

  /// Add dirty extent to dirty list
  // 在队尾持有完整脏版本，空来源表示不计入事务流量。
  void add_to_dirty(
      CachedExtentRef ref,
      const Transaction::src_t* p_src);

  /// Replace the prev dirty extent by next
  // 保留旧位置和最早日志依赖，只更换链表持有的对象。
  void replace_dirty(
      CachedExtentRef next,
      CachedExtentRef prev,
      const Transaction::src_t& src);

  /// Remove from dirty list
  // 摘下脏区间并释放链表引用，按可选来源登记流出。
  void remove_from_dirty(
      CachedExtentRef ref,
      const Transaction::src_t* p_src);

  // 关闭时清空脏链表并核对剩余字节为零。
  void clear_dirty();

  /// Remove extent from extents handling dirty and refcounting
  // 移除驻留及物理索引关系，保留对象状态供调用者后续处理。
  void remove_extent(
      CachedExtentRef ref,
      const Transaction::src_t* p_src);

  /// Retire extent
  // 撤下退役版本并使读者可检测其失效，暂不释放设备空间。
  void commit_retire_extent(Transaction& t, CachedExtentRef ref);

  /**
  * commit_replace_extent()
  * replace-and-invalidate path (to be deprecated..)
  *
  * Invalidates `prev` for readers (conflict-and-retry) and replaces it with `next`.
  */
  // 将旧版本的共享入口交给待提交的新版本。
  void commit_replace_extent(Transaction& t, CachedExtentRef next, CachedExtentRef prev);

  /// Invalidate extent and mark affected transactions
  // 同时更新对象状态和读者检查所依赖的失效代数。
  void invalidate_extent(Transaction& t, CachedExtent& extent);

  /// Introspect transaction when it is being destructed
  // 事务释放时核对只读约束并区分陈旧读者。
  void on_transaction_destruct(Transaction& t);

  // 比较实际整块校验值与映射中的期望值，不一致时终止。
  static void check_full_extent_integrity(
    uint32_t ref_crc, uint32_t pin_crc);

  /// Read the extent in range offset~length,
  /// must be called exclusively for an extent,
  /// also see do_read_extent_maybe_partial().
  ///
  /// May return an invalid extent due to transaction conflict.
  // 为干净区间填充缺失字节，并在成功路径完成必要校验后通知共享读者。
  get_extent_ertr::future<CachedExtentRef> _read_extent(
    CachedExtentRef &&extent,
    extent_len_t offset,
    extent_len_t length,
    const Transaction::src_t *p_src,
    uint32_t pin_crc)
  {
    LOG_PREFIX(Cache::read_extent);
    // 仅允许普通干净版本和复用原内容的既有干净版本从盘补读。
    assert(extent->state == CachedExtent::extent_state_t::EXIST_CLEAN ||
           extent->state == CachedExtent::extent_state_t::CLEAN);
    assert(!extent->is_range_loaded(offset, length));
    // 偏移和长度都按设备块对齐，物理起点必须已确定。
    assert(is_aligned(offset, get_block_size()));
    assert(is_aligned(length, get_block_size()));
    assert(extent->get_paddr().is_absolute());
    // 在扩展缓冲区之前建立共享等待，防止其他读者把预留范围当作已完成。
    extent->set_io_wait(extent->state);
    auto old_length = extent->get_loaded_length();
    // 按请求范围分配尚缺的缓冲片段，只返回需要下发的读操作。
    load_ranges_t to_read = extent->load_ranges(offset, length);
    auto new_length = extent->get_loaded_length();
    // 保存本轮扩展后是否覆盖整块，决定完成时能否计算完整校验值。
    bool extent_fully_loaded = extent->is_fully_loaded();
    assert(new_length > old_length);
    // 仅按新增的驻留字节记账，重叠部分不能重复累加。
    pinboard->increase_cached_size(*extent, new_length - old_length, p_src);
    // 让范围容器存活到所有异步读结束，回调同时保留目标对象。
    return seastar::do_with(to_read.ranges, [extent, this, FNAME](auto &read_ranges) {
      // 不相交的缺失片段可并行填充，全部成功后才处理整个对象。
      return ExtentPlacementManager::read_ertr::parallel_for_each(
          read_ranges, [extent, this, FNAME](auto &read_range) {
        SUBDEBUG(seastore_cache, "reading extent {} 0x{:x}~0x{:x} ...",
                 extent->get_paddr(), read_range.offset, read_range.get_length());
        assert(is_aligned(read_range.offset, get_block_size()));
        assert(is_aligned(read_range.get_length(), get_block_size()));
        // 用区间物理起点加片内字节偏移，将数据读入该片预留的缓冲区。
        return epm.read(
          extent->get_paddr() + read_range.offset,
          read_range.get_length(),
          read_range.ptr);
      });
    }).safe_then(
      [this, FNAME, extent=std::move(extent), offset, length,
      pin_crc, extent_fully_loaded]() mutable {
        ceph_assert(extent->state == CachedExtent::extent_state_t::EXIST_CLEAN
          || extent->state == CachedExtent::extent_state_t::CLEAN
          || !extent->is_valid());
        // 等待时对象可能已退役，失效版本跳过内容解析和校验。
        if (extent->is_valid()) {
          // 只有本次读取补齐整块后，才具备计算整块校验值的条件。
          if (extent_fully_loaded) {
            // crc will be checked against LBA leaf entry for logical extents,
            // or check against in-extent crc for physical extents.
            // 按目标设备的校验要求计算原始内容校验值，未启用时留下空标记。
            if (epm.get_checksum_needed(extent->get_paddr())) {
              extent->last_committed_crc = extent->calc_crc32c();
            } else {
              extent->last_committed_crc = CRC_NULL;
            }
            // on_clean_read() may change the content, call after calc_crc32c()
            // 类型回调可能修改内存表示，必须放在原始内容校验值计算之后。
            extent->on_clean_read();
            SUBDEBUG(seastore_cache, "read extent 0x{:x}~0x{:x} done -- {}",
              offset, length, *extent);

            // 仅当调用者带来非空映射校验值时才考虑额外比对。
            if (pin_crc != CRC_NULL) {
              // a RANDOM_BLOCK data extent that delta-based overwrite may have
              // mutated in place has a stale LBA-leaf crc: its content and its
              // leaf crc are updated through separate, non-atomic paths, so a
              // cold read can see the new content against the old leaf crc.
              // such extents are verified via the delta chain instead (see
              // replay_delta()), so skip the leaf-crc check for them.
              // 同时满足增量覆写已启用、随机块地址和可原地重写时，叶项校验值可能过时。
              bool inplace_delta_overwrite =
                delta_based_overwrite_enabled &&
                extent->get_paddr().is_absolute_random_block() &&
                can_inplace_rewrite(extent->get_type());
              // 其他情况必须在唤醒并发读者前完成整块比对。
              if (!inplace_delta_overwrite) {
                SUBDEBUG(seastore_cache, "read extent 0x{:x}~0x{:x} verifying integrity -- {}",
                  offset, length, *extent);
                // We must check the integrity here prior to complete_io.
                // Previously, concurrent transaction could have checked
                // crc of non matching extent data.
                // See: https://tracker.ceph.com/issues/73790
                assert(extent->is_fully_loaded());
                check_full_extent_integrity(extent->last_committed_crc, pin_crc);
              }
            }
          } else {
            // 部分内容无法代表完整区间，明确清除整块校验值。
            extent->last_committed_crc = CRC_NULL;
            SUBDEBUG(seastore_cache, "read extent 0x{:x}~0x{:x} done (partial) -- {}",
              offset, length, *extent);
          }
        } else {
          SUBDEBUG(seastore_cache, "read extent 0x{:x}~0x{:x} done (invalidated) -- {}",
            offset, length, *extent);
        }
        // 成功读完即解除共享等待，期间失效的对象也要通知等待者。
        extent->complete_io();
        return get_extent_ertr::make_ready_future<CachedExtentRef>(
          std::move(extent));
      },
      // 设备错误沿发起者的 future 上报，此分支不会调用 complete_io 或重新下发读取。
      get_extent_ertr::pass_further{},
      crimson::ct_error::assert_all(
        "Cache::read_extent: invalid error"
      )
    );
  }

  // 将通用读取返回的引用恢复为调用者请求的具体类型。
  template <typename T>
  read_extent_ret<T> read_extent(
    TCachedExtentRef<T>&& extent,
    extent_len_t offset,
    extent_len_t length,
    const Transaction::src_t* p_src,
    uint32_t pin_crc = CRC_NULL
  ) {
    return _read_extent(std::move(extent), offset, length, p_src, pin_crc
    ).safe_then([](auto extent) {
      return extent->template cast<T>();
    });
  }

  // 收集各区间缺失片段，按输入次序把物理相邻的片段合成向量读。
  template <typename T>
  get_extent_ertr::future<> read_absent_extents_maybe_partial(
    Transaction &t,
    std::vector<read_extent_t<T>> &&exts)
  {
    LOG_PREFIX(Cache::read_absent_extents_maybe_partial);
    // 接管调用者筛出的空闲对象，保持它们存活到批量读取结束。
    auto extents = std::move(exts);
#ifndef NDEBUG
    for (auto &ext : extents) {
      assert(!ext.extent->is_pending_io());
    }
#endif
    // 将一次实际缺失范围与设备读取起点配对。
    struct range_to_read_t {
      // 物理起点已包含区间内的字节偏移。
      paddr_t addr = P_ADDR_NULL;
      // 保存将由设备填充的缓冲区和片内范围。
      load_range_t range;
    };
    // 为一组连续出现的同一区间保存完成阶段所需的信息。
    struct extent_read_t {
      // 持有目标引用，避免设备请求完成前释放对象。
      TCachedExtentRef<T> extent;
      // 记录规划范围后是否覆盖整块，初值表示尚未确认。
      bool fully_loaded = false;
    };
    // 按请求顺序保存实际要读的片段，不另做地址排序。
    std::vector<range_to_read_t> ranges_to_read;
    // 保存按对象收尾所需的引用和覆盖状态。
    std::vector<extent_read_t> extents_read;
    std::vector<get_extent_iertr::future<>> read_extent_futs;
    const auto t_src = t.get_src();
    // get all the ranges of extents that are to be loaded
    // 逐项扩展目标缓冲区，前面请求已预留的字节无需再次下发。
    for (auto &ext : extents) {
      auto &extent = ext.extent;
      SUBDEBUGT(seastore_cache, "reading extent {} 0x{:x}~0x{:x} ...",
	       t, *extent, ext.offset, ext.length);
      assert(extent->state == CachedExtent::extent_state_t::EXIST_CLEAN ||
	     extent->state == CachedExtent::extent_state_t::CLEAN);
      // 只合并相邻的同对象请求，切换对象时另建一项收尾记录。
      if (extents_read.empty() ||
          extents_read.back().extent != extent) {
        extents_read.emplace_back(extent, false);
      }
      // 重叠范围可能已被本批前一请求覆盖，只更新整块标记。
      if (extent->is_range_loaded(ext.offset, ext.length)) {
        extents_read.back().fully_loaded = extent->is_fully_loaded();
        continue;
      }
      // 同一对象的多个片段共享一次等待，避免重复创建完成通知。
      if (!extent->is_pending_io()) {
        extent->set_io_wait(extent->state);
      }
      auto old_length = extent->get_loaded_length();
      // 仅为剩余空洞取得读缓冲，并按实际增长量调整驻留字节。
      load_ranges_t to_read = extent->load_ranges(ext.offset, ext.length);
      auto new_length = extent->get_loaded_length();
      ceph_assert(new_length >= old_length);
      // 只有新增字节才计入缓存，零增长时不应存在设备读取范围。
      if (new_length > old_length) {
        pinboard->increase_cached_size(*extent, new_length - old_length, &t_src);
      } else {
        // duplicate request should not schedule additional reads
        ceph_assert(to_read.ranges.empty());
      }
      // 将片内偏移换算成绝对地址，供后面跨区间判断物理连续性。
      for (auto &range : to_read.ranges) {
	auto range_paddr = extent->get_paddr() + range.offset;
	ranges_to_read.emplace_back(range_to_read_t{range_paddr, range});
      }
      // 每次扩展后更新这一组的最终覆盖状态。
      extents_read.back().fully_loaded = extent->is_fully_loaded();
    }
    // 空地址表示尚未开始一批连续读取。
    paddr_t off = P_ADDR_NULL;
    // 累计本批字节长度，用于计算下一个连续物理地址。
    extent_len_t len = 0;
    // 收集已下发的向量读，统一等待并传播设备错误。
    std::vector<ExtentPlacementManager::read_ertr::future<>> futs;
    // 每个缓冲区对应连续物理范围中的一段，保持目标顺序。
    std::vector<bufferptr> batch;
    // load ranges that are successive in the paddr space with
    // a single readv request
    // 顺序比较下一段起点和当前批次末端，不跨空洞合并。
    for (auto &range : ranges_to_read) {
      // 第一段确定本批的物理起点和初始长度。
      if (off == P_ADDR_NULL) {
	off = range.addr;
	len += range.range.ptr.length();
	batch.emplace_back(std::move(range.range.ptr));
      // 恰好相邻时累加字节数，并把目标缓冲区追加到同一批。
      } else if (off + len == range.addr) {
	len += range.range.ptr.length();
	batch.emplace_back(std::move(range.range.ptr));
      } else {
	// 遇到不连续地址先移交上一批，再以当前片段开新批。
	futs.emplace_back(epm.readv(off, std::move(batch)));
	len = range.range.ptr.length();
	off = range.addr;
	batch.emplace_back(std::move(range.range.ptr));
      }
    }
    // 循环结束时最后一批还未遇到断点，非空才需补发。
    if (!batch.empty()) {
      futs.emplace_back(epm.readv(off, std::move(batch)));
      len = 0;
      off = P_ADDR_NULL;
    }

    // TODO: when_all_succeed should be utilized here, however, it doesn't
    // 	   actually work with interruptible errorated futures for now.
    // 汇合所有已发出的读取，成功前不能按对象完成等待。
    co_await ExtentPlacementManager::read_ertr::parallel_for_each(
      futs, [](auto &fut) { return std::move(fut);
    }).handle_error(
      // 设备错误向上传播，整批跳过下方的完成循环，已读完的片段也不单独通知。
      get_extent_ertr::pass_further{},
      crimson::ct_error::assert_all(
	"Cache::read_extent: invalid error"
      )
    );
    // 读取全部成功后按记录逐组收尾，期间对象可能已经失效。
    for (auto &ext : extents_read) {
      auto &extent = ext.extent;
      ceph_assert(extent->state == CachedExtent::extent_state_t::EXIST_CLEAN
	|| extent->state == CachedExtent::extent_state_t::CLEAN
	|| !extent->is_valid());
      // 先检查规划时的整块标志，它只描述覆盖范围，不代表版本仍有效。
      if (ext.fully_loaded) {
	// 再核实当前缓冲区仍覆盖全长，才按设备要求计算校验值。
	if (extent->is_fully_loaded()) {
	  // crc will be checked against LBA leaf entry for logical extents,
	  // or check against in-extent crc for physical extents.
	  if (epm.get_checksum_needed(extent->get_paddr())) {
	    extent->last_committed_crc = extent->calc_crc32c();
	  } else {
	    extent->last_committed_crc = CRC_NULL;
	  }
	  // on_clean_read() may change the content,
	  // call after calc_crc32c()
	  // 原始字节的校验值确定后才能让区间解析或调整内存表示。
	  extent->on_clean_read();
	  SUBDEBUGT(seastore_cache, "read extent done -- {}", t, *extent);
	} else {
	  // 规划时完整但当前不完整时，不保留整块校验值。
	  extent->last_committed_crc = CRC_NULL;
	  SUBDEBUGT(seastore_cache,
	    "read extent done (partial) -- {}", t, *extent);
	}
      } else {
	SUBDEBUGT(seastore_cache,
	  "read extent done (invalidated) -- {}", t, *extent);
      }
      // 同一对象可能有多项收尾记录，仅在仍有等待时兑现一次。
      if (extent->is_pending_io()) {
        extent->complete_io();
      }
    }
  }

  // 按物理偏移查找启动索引，命中后以强引用保留稳定对象。
  CachedExtentRef query_cache(paddr_t offset) {
    if (auto iter = extents_index.find_offset(offset);
        iter != extents_index.end()) {
      assert(iter->is_stable());
      return CachedExtentRef(&*iter);
    } else {
      // 索引中没有该项时返回空，由上层决定是否发起读取。
      return CachedExtentRef();
    }
  }

  // 初始开启物理索引，挂载完成后由事务管理器关闭此模式。
  bool booting = true;
};
// 事务管理器独占缓存实例，其他组件通过借用引用共享它。
using CacheRef = std::unique_ptr<Cache>;

}
