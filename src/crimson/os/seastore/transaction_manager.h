// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <optional>
#include <vector>
#include <utility>
#include <functional>

#include <boost/intrusive_ptr.hpp>
#include <boost/iterator/counting_iterator.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/util/defer.hh>

#include "include/ceph_assert.h"
#include "include/buffer.h"

#include "crimson/common/coroutine.h"

#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/logical_bucket.h"
#include "crimson/os/seastore/root_meta.h"
#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/extent_placement_manager.h"
#include "crimson/os/seastore/device.h"

class transaction_manager_test_t;
class object_data_handler_test_t;

namespace crimson::os::seastore {
// 日志后端负责记录提交与恢复，具体类型由分片工厂选择。
class Journal;

// 仅遇到 EAGAIN 才再次调用同一回调，每轮所需的新事务由回调创建。
template <typename F>
auto repeat_eagain(F &&f) {
  // 把回调生命周期延长到整个异步重复过程结束。
  return seastar::do_with(
    std::forward<F>(f),
    [](auto &f)
  {
    // 每轮重新调用同一个操作，成功即结束循环。
    return crimson::repeat([&f] {
      return std::invoke(f
      ).safe_then([] {
        return seastar::stop_iteration::yes;
      }).handle_error(
        // 只有重试错误会转成继续迭代，其他错误原样传播。
        [](const crimson::ct_error::eagain &e) {
          return seastar::stop_iteration::no;
        },
        crimson::ct_error::pass_further_all{}
      );
    });
  });
}

/**
 * run_writer_once
 *
 * A writer holds the writer gate and can't be interrupted, so eagain
 * reaching it is a bug, not a reason to retry.
 */
// 持有分片写权限的操作只执行一次，冲突信号违反写事务约定。
template <typename F>
auto run_writer_once(F &&f) {
  // 调用方负责取得写权限，此包装只检查返回错误。
  return std::invoke(std::forward<F>(f)).handle_error(
    crimson::ct_error::eagain::assert_failure("eagain in a writer"),
    crimson::ct_error::pass_further_all{});
}

/**
 * TransactionManager
 *
 * Abstraction hiding reading and writing to persistence.
 * Exposes transaction based interface with read isolation.
 */
// 为分片提供事务视图，并实现后台裁剪、回收和冷热迁移所需的回调。
class TransactionManager : public ExtentCallbackInterface {
public:
  // 接管日志、缓存、两棵地址树及放置层，借用分片统计对象。
  TransactionManager(
    JournalRef journal,
    CacheRef cache,
    LBAManagerRef lba_manager,
    ExtentPlacementManagerRef &&epm,
    BackrefManagerRef&& backref_manager,
    shard_stats_t& shard_stats);

  /// Writes initial metadata to disk
  // 格式化可能因建立初始元数据时空间不足而失败。
  using mkfs_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  // 建立初始根并提交，完成后需重新挂载才能提供服务。
  mkfs_ertr::future<> mkfs();

  /// Reads initial metadata from disk
  // 挂载除基础错误外还可报告空间不足。
  using mount_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  // 回放日志并重建占用状态，成功后后台任务已可运行。
  mount_ertr::future<> mount();

  /// Closes transaction_manager
  // 关闭链沿用存储层基础错误集。
  using close_ertr = base_ertr;
  // 调用者应等待后台、缓存、日志和放置层依次关闭。
  close_ertr::future<> close();

  device_stats_t get_device_stats(
      bool report_detail, double seconds) const {
    writer_stats_t journal_stats = journal->get_writer_stats();
    return epm->get_device_stats(journal_stats, report_detail, seconds);
  }

  cache_stats_t get_cache_stats(bool report_detail, double seconds) const {
    return cache->get_stats(report_detail, seconds);
  }

  /**
   * relocate_logical_extent
   *
   * Make a new logical extent to update its laddr. The caller is
   * responsible to update the corresponding lba mapping.
   */
  // 在新逻辑地址准备节点，调用者还需同步移动树中的直接条目。
  base_iertr::future<LogicalChildNodeRef> relocate_logical_extent(
    Transaction &t,
    LBAMapping mapping,
    laddr_t new_laddr);

  // 降层时尝试复用冷影子，脏主块会返回空引用。
  base_iertr::future<LogicalChildNodeRef> relocate_shadow_extent(
    Transaction &t,
    LBAMapping mapping);

  /**
   * get_pin
   *
   * Get the logical pin at offset
   */
  // 精确查找和包含查找均可用不存在错误表示未命中。
  using get_pin_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  // 成功时返回携带当前事务游标的逻辑映射。
  using get_pin_ret = get_pin_iertr::future<LBAMapping>;
  // 按映射起始键精确查找，不能用区间内部地址替代。
  get_pin_ret get_pin(
    Transaction &t,
    laddr_t offset) {
    LOG_PREFIX(TransactionManager::get_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, offset);
    // 关闭包含匹配，只接受起点等于请求地址的条目。
    auto cursor = co_await lba_manager->get_cursor(t, offset, false);
    // 解析间接目标，使调用者可以访问底层物理范围。
    auto pin = co_await resolve_cursor_to_mapping(t, std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, pin);
    co_return pin;
  }

  /**
   * get_containing_pin
   *
   * Get the logical pin containing laddr
   */
  // 查找包含给定逻辑地址的映射，允许地址位于区间中部。
  get_pin_ret get_containing_pin(
    Transaction &t,
    laddr_t laddr) {
    LOG_PREFIX(TransactionManager::get_containing_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, laddr);
    // 启用包含匹配，命中的起始键可能小于请求地址。
    auto cursor = co_await lba_manager->get_cursor(t, laddr, true);
    // 补齐共享目标后仍保留原入口的可见边界。
    auto pin = co_await resolve_cursor_to_mapping(t, std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, pin);
    co_return pin;
  }

  // 从已知逻辑节点反查直接映射，避免把克隆入口当作节点归属。
  get_pin_ret get_pin(Transaction &t, LogicalChildNode &extent) {
    LOG_PREFIX(TransactionManager::get_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, extent);
    // 由节点身份查找当前事务中的叶游标。
    auto cursor = co_await lba_manager->get_cursor(t, extent);
    // 实体节点必须由直接条目承载，可直接包装返回。
    ceph_assert(cursor->is_direct());
    auto ret = LBAMapping::create_direct(std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, ret);
    co_return ret;
  }

  /**
   * get_pins
   *
   * Get logical pins overlapping offset~length
   */
  // 范围查询允许结果为空，沿用基础事务错误集。
  using get_pins_iertr = base_iertr;
  // 返回与请求范围相交的映射列表。
  using get_pins_ret = get_pins_iertr::future<lba_mapping_list_t>;
  // 从逻辑起点按字节长度批量查找，保留树的遍历顺序。
  get_pins_ret get_pins(
    Transaction &t,
    laddr_t offset,
    extent_len_t length) {
    LOG_PREFIX(TransactionManager::get_pins);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} ...", t, offset, length);
    // 先取所有重叠条目的游标，再逐一解析间接关系。
    auto cursors = co_await lba_manager->get_cursors(t, offset, length);
    std::list<LBAMapping> ret;
    // 按原顺序追加解析结果，不合并共享同一底层块的不同入口。
    for (auto &cursor: cursors) {
      ret.emplace_back(co_await resolve_cursor_to_mapping(t, cursor));
    }
    SUBDEBUGT(seastore_tm, "got {} pins", t, ret.size());
    co_return ret;
  }

  // 返回起始键不小于指定地址的第一条映射或树尾。
  base_iertr::future<LBAMapping> lower_bound_pin(
    Transaction &t,
    laddr_t laddr) {
    // 先定位下界，再把游标转换成可继续遍历的映射。
    auto cursor = co_await lba_manager->lower_bound(t, laddr);
    co_return co_await resolve_cursor_to_mapping(t, cursor);
  }

  /**
   * maybe_indirect_extent_t
   *
   * Contains necessary information in case the extent is loaded from an
   * indirect pin.
   */
  // 描述间接入口在底层直接块内可见的字节窗口。
  struct indirect_info_t {
    // 从底层区间起点到窗口起点的字节偏移。
    extent_len_t intermediate_offset = 0;
    // 入口允许访问的总字节数，可能小于底层块长。
    extent_len_t length = 0;
  };
  // 把底层节点与入口可见范围一并返回，便于统一读取直接和间接数据。
  template <typename T>
  struct maybe_indirect_extent_t {
    // 持有实际存放数据的类型化缓存节点。
    TCachedExtentRef<T> extent;
    // 仅间接入口需要从底层缓冲中截取窗口。
    std::optional<indirect_info_t> maybe_indirect_info;
    // 标志直接条目是否有多个引用，间接入口本身不置位。
    bool is_clone = false;

    // 由窗口是否存在判断后续访问需不需要换算偏移。
    bool is_indirect() const {
      return maybe_indirect_info.has_value();
    }

    // 取入口全部可见内容，间接入口不能暴露窗口之外的字节。
    ceph::bufferlist get_bl() const {
      // 间接入口从窗口的相对零点开始读取。
      if (is_indirect()) {
        return do_get_indirect_range(0, maybe_indirect_info->length);
      } else {
        // 直接返回整块缓冲前必须确认全部内容已加载。
        assert(extent->is_fully_loaded());
        bufferlist bl;
        // 把底层缓冲加入结果列表，保留其存储引用。
        bl.append(extent->get_bptr());
        return bl;
      }
    }

    // 按入口相对偏移和字节长度提取子范围。
    ceph::bufferlist get_range(
        extent_len_t offset, extent_len_t length) const {
      // 间接请求先换算到直接区间，直接请求可沿用原偏移。
      if (is_indirect()) {
        return do_get_indirect_range(offset, length);
      } else {
        return extent->get_range(offset, length);
      }
    }
  private:
    // 在确认为间接入口后检查两层边界并转换读取位置。
    ceph::bufferlist do_get_indirect_range(
        extent_len_t offset, extent_len_t length) const {
      assert(is_indirect());
      // 换算后的末尾必须落在底层节点内。
      assert(maybe_indirect_info->intermediate_offset + offset + length <=
             extent->get_length());
      // 即使底层还有空间，也不能跨过入口自己的右边界。
      assert(offset + length <= maybe_indirect_info->length);
      // 只在访问底层缓冲时加一次中间偏移。
      return extent->get_range(
          maybe_indirect_info->intermediate_offset + offset,
          length);
    }
  };

  void update_hit_ratio(Transaction& t, device_id_t id) {
    if (epm->is_cold_device(id)) {
      t.write_hit_cold++;
    } else {
      t.write_hit_hot++;
    }
  }

  void update_read_ratio(Transaction& t, device_id_t id) {
    if (epm->is_cold_device(id)) {
      t.read_hit_cold++;
    } else {
      t.read_hit_hot++;
    }
  }

  void submit_read_ratio(Transaction& t) {
    if (cache) {
      cache->update_read_ratio(t);
    }
  }

  // 用户首次看到节点时调用的初始化函数，接收可修改的节点引用。
  template <typename T>
  using lextent_init_func_t = std::function<void (T&)>;
  // 读取可能在定位映射时返回不存在错误。
  using read_extent_iertr = get_pin_iertr;
  // 类型化读取结果同时保留间接窗口与直接条目的共享标记。
  template <typename T>
  using read_extent_ret =
    read_extent_iertr::future<maybe_indirect_extent_t<T>>;
  /**
   * read_indexed_extent
   *
   * Read extent of type T at laddr from the cache's laddr index, skipping the
   * LBA walk. Returns null if it isn't indexed or t can't use it.
   */
  // 尝试用逻辑地址索引取得事务可见节点，空引用让上层回退查树。
  template <typename T>
  read_extent_iertr::future<TCachedExtentRef<T>> read_indexed_extent(
    Transaction &t,
    laddr_t laddr,
    lextent_init_func_t<T> &maybe_init) {
    // laddr_index_lookup returns the extent already viewable by t
    // (same as read_pin() for a linked child)
    // 按节点类型和逻辑地址查索引，由缓存挑选当前事务可见版本。
    auto ext = co_await cache->laddr_index_lookup(t, T::TYPE, laddr);
    // 索引不适用时保留查树机会，不在此报告映射缺失。
    if (!ext) {
      co_return TCachedExtentRef<T>();
    }
    auto extent = ext->template cast<T>();
    // An absent retire-by-paddr placeholder is indexed before its content is
    // loaded; load any missing range before the user sees it.
    // 索引中的退役占位节点可能还没有内容。
    if (!extent->is_fully_loaded()) {
      auto length = extent->get_length();
      // 从零偏移补齐整个节点后才能交给用户初始化。
      extent = co_await cache->read_extent_maybe_partial(
        t, std::move(extent), 0, length);
    }
    // 后台曾加载过的节点也可能尚未做过用户侧初始化。
    if (!extent->is_seen_by_users()) {
      maybe_init(*extent);
      // 初始化完成后置位，后续读取跳过该回调。
      extent->set_seen_by_users();
    }
#ifndef NDEBUG
    // the LBA walk must reach the same extent
    auto pin = co_await get_pin(t, laddr);
    auto walked = co_await read_pin<T>(t, std::move(pin));
    assert(!walked.is_indirect());
    assert(walked.extent == extent);
#endif
    co_return extent;
  }

  /**
   * read_extent
   *
   * Read extent of type T at offset~length
   */
  // 按指定起点和期望长度读取节点，查树回退路径会核对映射长度。
  template <typename T>
  read_extent_ret<T> read_extent(
    Transaction &t,
    laddr_t offset,
    extent_len_t length,
    lextent_init_func_t<T> maybe_init = [](T&) {}) {
    LOG_PREFIX(TransactionManager::read_extent);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} {} ...",
              t, offset, length, T::TYPE);
    cache->account_laddr_lookup(t, T::TYPE);
    // 优先走逻辑地址索引，未命中时仍可使用同一初始化回调。
    auto indexed = co_await read_indexed_extent<T>(
      t, offset, maybe_init);
    // 索引命中直接返回节点，不核对传入长度，也不查树推算共享标记。
    if (indexed) {
      co_return maybe_indirect_extent_t<T>{
        std::move(indexed), std::nullopt, false};
    }
    // 回退到精确键查找以取得物理位置和共享信息。
    auto pin = co_await get_pin(t, offset);
    // 区间长度不符或缺少真实存储位置都违反整块读取约定。
    if (length != pin.get_length() || !pin.get_val().is_real_location()) {
      SUBERRORT(seastore_tm, "{}~0x{:x} {} got wrong pin {}",
		t, offset, length, T::TYPE, pin);
      ceph_abort_msg("Impossible");
    }
    // 将映射和初始化回调交给用户读路径。
    auto ret = co_await this->read_pin<T>(
      t, std::move(pin), std::move(maybe_init));
    // Index the extent by its own (direct) laddr. A read through an
    // indirect mapping (a clone's omap tree) can mark the direct extent as
    // an omap root, so it must be linked too.
    // 索引使用底层节点自己的键，避免以克隆入口地址重复登记。
    cache->laddr_index_insert(ret.extent->get_laddr(), ret.extent);
    co_return ret;
  }

  /**
   * read_extent
   *
   * Read extent of type T at offset
   */
  // 未给出期望长度时直接采用命中节点或映射的可见长度。
  template <typename T>
  read_extent_ret<T> read_extent(
    Transaction &t,
    laddr_t offset,
    lextent_init_func_t<T> maybe_init = [](T&) {}) {
    LOG_PREFIX(TransactionManager::read_extent);
    SUBDEBUGT(seastore_tm, "{} {} ...",
              t, offset, T::TYPE);
    cache->account_laddr_lookup(t, T::TYPE);
    // 先尝试无需遍历逻辑树的缓存索引。
    auto indexed = co_await read_indexed_extent<T>(
      t, offset, maybe_init);
    // 索引命中不附加间接窗口，共享标记固定为假，不能据此推断引用数。
    if (indexed) {
      co_return maybe_indirect_extent_t<T>{
        std::move(indexed), std::nullopt, false};
    }
    // 索引未命中才按起始地址查映射。
    auto pin = co_await get_pin(t, offset);
    // 此接口要求映射指向可读内容，零预留不能作为节点读取。
    if (!pin.get_val().is_real_location()) {
      SUBERRORT(seastore_tm, "{} {} got wrong pin {}",
		t, offset, T::TYPE, pin);
      ceph_abort_msg("Impossible");
    }
    // 按完整入口范围读取并执行首次用户初始化。
    auto ret = co_await this->read_pin<T>(
      t, std::move(pin), std::move(maybe_init));
    // Index the extent by its own (direct) laddr. A read through an
    // indirect mapping (a clone's omap tree) can mark the direct extent as
    // an omap root, so it must be linked too.
    // 以实际节点逻辑地址登记索引，供后续直接查找。
    cache->laddr_index_insert(ret.extent->get_laddr(), ret.extent);
    co_return ret;
  }

  // 一项批读请求保存入口、读取范围及异步准备阶段产生的结果。
  template <typename T>
  struct read_pin_t {
    // 入口刷新后仍需保留，用于还原间接窗口。
    LBAMapping mapping;
    // 相对入口起点的字节偏移，尚未加中间偏移。
    const extent_len_t partial_off = 0;
    // 本次所需字节数，完整校验时底层读取可扩大。
    const extent_len_t partial_len = 0;
    // 接管映射并固定本次局部读取的边界。
    read_pin_t(
      LBAMapping mapping,
      extent_len_t partial_off,
      extent_len_t partial_len)
    : mapping(std::move(mapping)),
      partial_off(partial_off),
      partial_len(partial_len) {}
    // 批读完成后把底层节点包装回调用方所见的入口视图。
    maybe_indirect_extent_t<T> get_result() const {
      // 直接条目的共享标记与是否经间接入口访问分开保存。
      bool is_clone = mapping.is_clone();
      std::optional<indirect_info_t> maybe_indirect_info;
      // 间接窗口记录整个入口长度，不能缩成此次请求的局部长度。
      if (mapping.is_indirect()) {
	auto intermediate_offset = mapping.get_intermediate_offset();
	maybe_indirect_info = indirect_info_t{
	  intermediate_offset, mapping.get_length()};
      }
      // 返回底层引用和窗口描述，不复制数据内容。
      return maybe_indirect_extent_t<T>{
	extent, std::move(maybe_indirect_info), is_clone};
    }
  private:
    // 准备阶段填入节点引用，零预留不安排实体读取。
    TCachedExtentRef<T> extent;
    // 已链接节点的首次用户初始化推迟到整批读取成功后执行。
    std::function<void (T &)> on_read;

    // 将请求偏移转换为相对底层直接区间的字节位置。
    inline extent_len_t maybe_get_direct_partial_off() const {
      extent_len_t direct_partial_off = partial_off;
      // 只有间接入口才要加上它在底层块中的起始偏移。
      if (mapping.is_indirect()) {
	auto intermediate_offset = mapping.get_intermediate_offset();
	direct_partial_off = intermediate_offset + partial_off;
      }
      return direct_partial_off;
    }
    // 根据完整校验开关选择整块范围或换算后的局部范围。
    Cache::read_extent_t<T> get_read_extent_param(bool full_extent) const {
      return Cache::read_extent_t<T>{
	extent,
	full_extent ? 0 : maybe_get_direct_partial_off(),
	full_extent ? extent->get_length() : partial_len};
    }
    // 读取成功后执行准备阶段安装的可选回调。
    void read_succeeded() {
      // 新建节点在挂接时初始化，只有留有回调的请求需要补做。
      if (on_read) {
	on_read(*extent);
      }
    }
    // 仅事务管理器填充私有结果并触发完成回调。
    friend class TransactionManager;
  };
  // 并行准备各入口，再一次交给缓存读取，调用者应保持请求数组存活。
  template <typename T, typename U>
  requires std::is_base_of_v<read_pin_t<T>, U>
  base_iertr::future<> read_pins(
    Transaction &t,
    std::vector<U> &pins,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    LOG_PREFIX(TransactionManager::read_pins);
    // 模板只接受逻辑节点，叶槽用于关联这些节点。
    static_assert(is_logical_type(T::TYPE));
    // 各请求独立定位叶槽，全部准备好后才组装批读参数。
    co_await trans_intr::parallel_for_each(
      pins,
      seastar::coroutine::lambda(
	[this, &t, FNAME, maybe_init=std::move(maybe_init)](auto &pin)
	-> get_child_iertr::future<> {
	// 请求偏移和长度均须按设备块大小对齐。
	assert(is_aligned(pin.partial_off, get_block_size()));
	assert(is_aligned(pin.partial_len, get_block_size()));
	// must be user-oriented required by maybe_init
	// 初始化回调面向用户事务，后台读取另走按类型加载的路径。
	assert(is_user_transaction(t.get_src()));
	// 零预留没有物理内容，不创建缓存节点。
	if (pin.mapping.is_zero_reserved()) {
	  co_return;
	}

	// 刷新入口后再判断是否需要补查底层直接条目。
	pin.mapping = co_await pin.mapping.refresh();
	if (pin.mapping.is_indirect()) {
	  // 补齐间接目标才能取得正确的叶槽和物理范围。
	  pin.mapping = co_await complete_mapping(t, std::move(pin.mapping));
	}
	SUBTRACET(seastore_tm, "{} {}~{}",
	  t, pin.mapping, pin.partial_off, pin.partial_len);
	// 以直接游标查找当前事务可见的子节点。
	auto ret = get_extent_if_linked(t, *(pin.mapping.direct_cursor));
	// 已有关联时等待节点就绪并保留本批读取的引用。
	if (ret.has_child() == 1) {
	  auto extent = co_await ret.template get_child_fut_as<T>();
	  pin.extent = std::move(extent);
	  // 延后检查用户可见标志，避免批读失败时提前调用初始化函数。
	  pin.on_read = [maybe_init=std::move(maybe_init)](auto &extent) {
	    // 多个入口可能共用同一节点，首次初始化后其余入口跳过。
	    if (!extent.is_seen_by_users()) {
	      maybe_init(extent);
	      extent.set_seen_by_users();
	    }
	  };
	  co_return;
	} else {
	  // 缺席时先准备底层节点和请求范围，实际批读在后面发起。
	  pin.extent = cache->prepare_absent_extent<T>(
	    t,
	    pin.mapping.get_val(),
	    pin.mapping.get_intermediate_length(),
	    pin.maybe_get_direct_partial_off(),
	    pin.partial_len,
	    // 闭包接管叶槽并保存直接基址，准备节点时就会调用它，无须等待整批读完。
	    [laddr=pin.mapping.get_intermediate_base(),
	     maybe_init=std::move(maybe_init),
	     child_pos=std::move(ret.get_child_pos())]
	    (T &extent) mutable {
	      assert(extent.is_logical());
	      assert(!extent.has_laddr());
	      assert(!extent.has_been_invalidated());
	      // 先建立父子关系和逻辑身份，再让用户初始化节点。
	      child_pos.link_child(&extent);
	      extent.set_laddr(laddr);
	      maybe_init(extent);
	      // 记录已执行初始化，后续命中同一节点时无须重复。
	      extent.set_seen_by_users();
	    });
	  co_return;
	}
      })
    );
    // 收集已准备好的实体请求，保持输入顺序。
    std::vector<Cache::read_extent_t<T>> extents;
    for (auto &pin : pins) {
      // 零预留没有节点引用，不能构造缓存读参数。
      if (pin.mapping.is_zero_reserved()) {
	continue;
      }
      // 完整校验时把读取范围扩大为整个直接节点。
      extents.emplace_back(pin.get_read_extent_param(
	full_extent_integrity_check));
    }
    // 等所有缓存读取成功后才进入批次完成通知。
    co_await cache->read_extents_maybe_partial(t, std::move(extents));
    // 逐项执行已链接节点留下的成功回调。
    for (auto &pin : pins) {
      pin.read_succeeded();
    }
  }

  // 在用户事务中读取映射的一段，返回带原入口边界的底层节点。
  template <typename T>
  base_iertr::future<maybe_indirect_extent_t<T>> read_pin(
    Transaction &t,
    LBAMapping pin,
    extent_len_t partial_off,
    extent_len_t partial_len,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    LOG_PREFIX(TransactionManager::read_pin);
    // 仅支持逻辑节点，局部请求的起点和长度都要块对齐。
    static_assert(is_logical_type(T::TYPE));
    assert(is_aligned(partial_off, get_block_size()));
    assert(is_aligned(partial_len, get_block_size()));
    // must be user-oriented required by maybe_init
    assert(is_user_transaction(t.get_src()));

    // 等待映射刷新后再解释游标和范围。
    co_await pin.co_refresh();

    // 间接入口可能只持有入口游标，先补齐直接目标。
    if (pin.is_indirect()) {
      pin = co_await complete_mapping(t, std::move(pin));
    }

    // for an indirect pin, the intermediate offset is applied internally below.
    // A caller passing an intermediate/direct offset here would double-apply it.
    // 调用方提供入口内偏移，范围不能越过入口末尾。
    assert(partial_off + partial_len <= pin.get_length());

    // 直接入口沿用请求偏移，同时保存直接条目的共享状态。
    extent_len_t direct_partial_off = partial_off;
    bool is_clone = pin.is_clone();
    std::optional<indirect_info_t> maybe_indirect_info;
    // 间接访问把请求位置平移到底层，结果仍需携带原窗口。
    if (pin.is_indirect()) {
      auto intermediate_offset = pin.get_intermediate_offset();
      direct_partial_off = intermediate_offset + partial_off;
      maybe_indirect_info = indirect_info_t{
        intermediate_offset, pin.get_length()};
    }

    SUBDEBUGT(seastore_tm, "{} {} 0x{:x}~0x{:x} direct_off=0x{:x} ...",
              t, T::TYPE, pin, partial_off, partial_len, direct_partial_off);


    // checking the lba child must be atomic with creating
    // and linking the absent child
    // 检查叶槽与缺席时的创建挂接之间不能让出执行权，否则可能重复创建。
    auto ret = get_extent_if_linked(t, *(pin.direct_cursor));
    TCachedExtentRef<T> extent;
    // 已有子节点时先等待其事务视图可用。
    if (ret.has_child()) {
      extent = co_await ret.template get_child_fut_as<T>();
      // 仅向缓存请求直接区间内所需的字节范围。
      extent = co_await cache->read_extent_maybe_partial(
	t, std::move(extent), direct_partial_off, partial_len);
      // 读取成功且用户尚未见过该节点时执行初始化。
      if (!extent->is_seen_by_users()) {
	maybe_init(*extent);
	extent->set_seen_by_users();
      }
    } else {
      // 缺席时把叶槽和回调一并交给新节点的读取过程。
      extent = co_await this->pin_to_extent<T>(
	t, std::move(pin), std::move(ret.get_child_pos()),
	direct_partial_off, partial_len,
	std::move(maybe_init));
    }
    if (maybe_indirect_info.has_value()) {
      SUBDEBUGT(seastore_tm, "got indirect +0x{:x}~0x{:x} is_clone={} {}",
		t, maybe_indirect_info->intermediate_offset,
		maybe_indirect_info->length, is_clone, *extent);
    } else {
      SUBDEBUGT(seastore_tm, "got direct is_clone={} {}",
		t, is_clone, *extent);
    }
    // 同一底层节点可对应不同入口，返回时还原本次读取的视图信息。
    co_return maybe_indirect_extent_t<T>{extent, maybe_indirect_info, is_clone};
  }

  // 整入口读取以可见长度为准，间接映射不默认读取底层全部字节。
  template <typename T>
  base_iertr::future<maybe_indirect_extent_t<T>> read_pin(
    Transaction &t,
    LBAMapping pin,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    // 移交映射前保存长度，再从入口偏移零调用局部读路径。
    auto len = pin.get_length();
    return read_pin<T>(
      t, std::move(pin), 0, len,
      std::move(maybe_init));
  }

  /// Obtain mutable copy of extent
  // 通过缓存取得本事务的可写版本，避免直接修改其他读者所见的实例。
  LogicalChildNodeRef get_mutable_extent(Transaction &t, LogicalChildNodeRef ref) {
    return cache->duplicate_for_write(t, ref)->cast<LogicalChildNode>();
  }

  // 引用更新与逻辑地址管理器共享同一错误契约。
  using ref_iertr = LBAManager::ref_iertr;
  // 单次删除返回扣减后的入口引用数。
  using ref_ret = ref_iertr::future<extent_ref_count_t>;

  /** 
   * remove
   *
   * Remove the extent and the corresponding lba mapping,
   * users must make sure that lba mapping's refcount > 1
   */
  // 已有节点时直接减少其映射计数，实现也处理最后一次引用归零。
  ref_ret remove(
    Transaction &t,
    LogicalChildNodeRef ref);

  // 按键解析入口并释放一次引用，间接入口还会影响底层计数。
  ref_ret remove(
    Transaction &t,
    laddr_t offset);

  // 返回树更新后的遍历位置，供连续删除使用。
  ref_iertr::future<LBAMapping> remove(
    Transaction &t,
    LBAMapping mapping);

  /// remove refcount for list of offset
  // 批量删除的计数结果按输入地址顺序排列。
  using refs_ret = ref_iertr::future<std::vector<unsigned>>;
  // 在同一事务中依次处理所有地址，任一失败即停止。
  refs_ret remove(
    Transaction &t,
    std::vector<laddr_t> offsets);

  /**
   * wait_background_for_alloc
   *
   * A writer holding the writer gate can't wait for background work to free
   * space, that work needs the gate: abort instead of hanging the shard.
   * The usage reserved before taking the gate should make this unreachable.
   * Transactions without the gate (tests, tools) keep waiting.
   */
  // 分配暂时失败时先检查能否等待后台事务释放空间。
  auto wait_background_for_alloc(Transaction &t) {
    // 后台清理也要取得同一分片写权限，当前持有者若等待会阻塞双方。
    if (writer_gate.is_held_by(t)) {
      LOG_PREFIX(TransactionManager::wait_background_for_alloc);
      SUBERRORT(seastore_tm,
                "allocation failed while holding the writer gate", t);
      ceph_abort_msg("allocation failed while holding the writer gate");
    }
    // 未持有写权限时尝试唤醒后台，并可中断地等候进展。
    epm->maybe_wake_background();
    // 后台就绪且不再需要阻塞时才通知等待者，唤醒后仍需重新分配。
    return trans_intr::make_interruptible(epm->wait_background());
  }

  /**
   * alloc_non_data_extent
   *
   * Allocates a new block of type T with the minimum lba range of size len
   * greater than laddr_hint.
   */
  // 非中断分配接口在基础存储错误外还可报告空间耗尽。
  using alloc_extent_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  // 事务内分配同时保留中断和空间不足的传播路径。
  using alloc_extent_iertr = base_iertr::extend<
    crimson::ct_error::enospc>;
  // 单节点分配成功后返回受引用计数保护的类型化节点。
  template <typename T>
  using alloc_extent_ret = alloc_extent_iertr::future<TCachedExtentRef<T>>;
  // 分配单个逻辑元数据块，并在当前事务中建立初始引用。
  template <typename T>
  alloc_extent_ret<T> alloc_non_data_extent(
    Transaction &t,
    laddr_hint_t laddr_hint,
    extent_len_t len,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    // 数据块允许拆分，不能使用这个单节点分配接口。
    static_assert(is_logical_metadata_type(T::TYPE));
    LOG_PREFIX(TransactionManager::alloc_non_data_extent);
    SUBDEBUGT(seastore_tm, "{} hint {}~0x{:x} phint={} ...",
              t, T::TYPE, laddr_hint, len, placement_hint);
    TCachedExtentRef<T> ext;
    // 只捕获暂时分配失败的 EAGAIN，缓存判定空间已满时 ENOSPC 直接向上传递。
    while (!ext) {
      try {
        // 使用指定冷热提示和初始代次为元数据分配空间。
        ext = cache->alloc_new_non_data_extent<T>(
          t, len, {placement_hint, INIT_GENERATION});
      } catch(crimson::ct_error::eagain&) {}
      // 空引用表明尚未成功，等待策略会拒绝写权限持有者挂起。
      if (!ext) {
        co_await wait_background_for_alloc(t);
      }
    }
    // user must initialize the logical extent themselves.
    // 用户事务负责填充新块，避免后续读取再次初始化。
    assert(is_user_transaction(t.get_src()));
    ext->set_seen_by_users();
    // 按地址提示建立逻辑映射，引用数从默认值开始。
    co_await lba_manager->alloc_extent(
      t,
      laddr_hint,
      *ext,
      EXTENT_DEFAULT_REF_COUNT);
    SUBDEBUGT(seastore_tm, "allocated {}", t, *ext);
    co_return ext;
  }

  /**
   * alloc_data_extents
   *
   * Allocates a new block of type T with the minimum lba range of size len
   * greater than laddr_hint.
   */
  // 多块分配沿用单块分配的空间不足和中断语义。
  using alloc_extents_iertr = alloc_extent_iertr;
  // 结果按逻辑顺序保存，物理分片数由放置层决定。
  template <typename T>
  using alloc_extents_ret = alloc_extents_iertr::future<
    std::vector<TCachedExtentRef<T>>>;
  // 为一段对象数据分配一个或多个区间，可利用已知插入位置。
  template <typename T>
  alloc_extents_ret<T> alloc_data_extents(
    Transaction &t,
    laddr_hint_t laddr_hint,
    extent_len_t len,
    std::optional<LBAMapping> pos = std::nullopt,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    // 此路径只接受允许按块拆分的数据类型。
    static_assert(is_data_type(T::TYPE));
    LOG_PREFIX(TransactionManager::alloc_data_extents);
    SUBDEBUGT(seastore_tm, "{} hint {}~0x{:x} phint={} ...",
              t, T::TYPE, laddr_hint, len, placement_hint);
    std::vector<TCachedExtentRef<T>> exts;
    // 分配返回 EAGAIN 才检查能否等待，ENOSPC 不在此循环重试。
    while (exts.empty()) {
      try {
        // 按总字节数和放置提示分配，初始不指定相邻物理地址。
        exts = cache->alloc_new_data_extents<T>(
          t, len,
          {
            placement_hint, INIT_GENERATION, false, P_ADDR_NULL,
            // 由放置层结合类型和长度决定写入策略。
            epm->get_write_policy(T::TYPE, len)
          });
      } catch (crimson::ct_error::eagain&) {}
      // 没取得区间时先检查等待后台是否会阻塞当前写事务。
      if (exts.empty()) {
        co_await wait_background_for_alloc(t);
      }
    }
    // user must initialize the logical extent themselves
    assert(is_user_transaction(t.get_src()));
    // 每个新块都由用户负责初始化，逐一设置已交付标志。
    for (auto& ext : exts) {
      ext->set_seen_by_users();
    }
    // 提供插入游标时必须已经确定逻辑起点。
    if (pos) {
      // laddr_hint is determined
      assert(laddr_hint.condition == laddr_conflict_condition_t::all_at_never);
      auto off = laddr_hint.addr;
      // 逐块填写逻辑地址，按块的实际字节长度向右推进。
      for (auto &extent : exts) {
	extent->set_laddr(off);
	off = (off + extent->get_length()).checked_to_laddr();
      }
    }
    // 已知位置时复用刷新后的有效游标批量插入。
    if (pos) {
      auto npos = co_await pos->refresh();
      co_await lba_manager->alloc_extents(
	t,
	npos.get_effective_cursor_ref(),
	std::vector<LogicalChildNodeRef>(
	  exts.begin(), exts.end()));
    } else {
      // 没有游标时由逻辑树按提示定位，并为新条目建立默认引用。
      co_await lba_manager->alloc_extents(
	t,
	laddr_hint,
	std::vector<LogicalChildNodeRef>(
	  exts.begin(), exts.end()),
	EXTENT_DEFAULT_REF_COUNT);
    }
    // 用首块的放置策略判断本次分配是否应更新对象热度。
    auto &front = exts.front();
    // 仅非直写且代次仍在热层范围内时登记前缀。
    if (front->get_write_policy() != write_policy_t::WRITE_THROUGH &&
        front->get_rewrite_generation() <= epm->get_max_hot_gen()) {
      auto prefix = front->get_laddr().get_object_prefix();
      // 先记录事务触碰的对象，提交后再更新逻辑桶。
      t.touch_laddr_prefix(prefix);
      // 临时池对象还需登记对应逻辑池的前缀。
      if (auto pool = prefix.get_pool();
          unlikely(hobject_t::is_temp_pool(pool))) {
        prefix.set_pool(hobject_t::get_logical_pool(pool));
        t.touch_laddr_prefix(prefix);
      }
    }
    for (auto &ext : exts) {
      SUBDEBUGT(seastore_tm, "allocated {}", t, *ext);
    }
    co_return exts;
  }

  // 等长替换接口只声明基础事务错误。
  using replace_data_extent_iertr = base_iertr;
  // 替换成功后返回新节点，旧节点已在事务中登记退役。
  template <typename T>
  using replace_data_extent_ret =
    replace_data_extent_iertr::future<TCachedExtentRef<T>>;

  /**
   * replace_data_extent
   *
   * Atomically replaces an exact-match, direct, unshared, non-pending,
   * non-shadowed data mapping in place in its LBA leaf node, avoiding
   * separate LBA remove + insert operations and leaf memmoves.
   */
  // 对象覆盖路径仅在对齐写恰好覆盖一个设备块且映射独占、无影子时复用叶槽。
  template <typename T>
  replace_data_extent_ret<T> replace_data_extent(
    Transaction &t,
    LBAMapping mapping,
    const bufferlist &bl,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    static_assert(is_data_type(T::TYPE));
    LOG_PREFIX(TransactionManager::replace_data_extent);
    // 要求稳定的实体直接条目，且没有共享引用、影子或长度变化。
    assert(mapping.is_real());
    assert(!mapping.is_pending());
    assert(!mapping.is_clone());
    assert(!mapping.has_shadow_val());
    assert(mapping.get_length() == bl.length());
    // 在可能挂起之前保存原逻辑键、字节长度和物理地址。
    const laddr_t laddr = mapping.get_key();
    const extent_len_t len = mapping.get_length();
    const paddr_t prev_addr = mapping.get_val();
    SUBDEBUGT(seastore_tm, "{} {}~0x{:x} prev_paddr={} ...",
              t, T::TYPE, laddr, len, prev_addr);

    // 只有绝对地址才能按原设备区分冷热命中。
    if (prev_addr.is_absolute()) {
      update_hit_ratio(t, prev_addr.get_device_id());
    }

    // 替换前先找旧条目的子节点，保留其退役所需的缓存身份。
    auto maybe_mapped_extent = get_extent_if_linked(t, *(mapping.direct_cursor));
    // 已链接时等节点就绪后直接退役旧实例。
    if (maybe_mapped_extent.has_child()) {
      auto old_ext = co_await maybe_mapped_extent.get_child_fut_as<
        LogicalChildNode>();
      ceph_assert(old_ext);
      cache->retire_extent(t, old_ext);
    } else {
      // 未加载时按旧物理范围建立退役占位节点，省去读取旧内容。
      auto &child_pos = maybe_mapped_extent.get_child_pos();
      std::ignore = cache->retire_absent_extent_addr_by_type(
        t,
        laddr,
        prev_addr,
        len,
        mapping.get_extent_type(),
        [&child_pos, laddr](auto &extent) mutable {
          auto lextent = extent.template cast<LogicalChildNode>();
          assert(extent.is_logical());
          assert(!lextent->has_laddr());
          assert(!extent.has_been_invalidated());
          // 将旧占位节点挂到原叶槽并补齐逻辑键。
          child_pos.link_child(lextent.get());
          lextent->set_laddr(laddr);
        });
    }

    std::vector<TCachedExtentRef<T>> exts;
    // 反复尝试为完整覆盖的数据申请替代区间。
    while (exts.empty()) {
      try {
        // 保留放置提示，按本次长度重新选择写策略。
        ExtentPlacementManager::alloc_option_t opt{
          placement_hint, INIT_GENERATION, false, P_ADDR_NULL,
          epm->get_write_policy(T::TYPE, len)};
        // 只捕获临时分配失败，其他分配错误不会进入等待循环。
        exts = cache->alloc_new_data_extents<T>(t, len, opt);
      } catch (crimson::ct_error::eagain&) {}
      // 这里直接唤醒并等待后台，没有经过通用分配等待函数的写权限检查。
      if (exts.empty()) {
        epm->maybe_wake_background();
        // 等待共享唤醒信号时此函数不释放调用方持有的写权限，恢复后重新分配。
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    // 复用单个叶槽要求分配结果恰为一个新块。
    ceph_assert(exts.size() == 1);
    auto new_ext = std::move(exts.front());
    assert(is_user_transaction(t.get_src()));
    // 新块由本次写入直接填充，并沿用原逻辑起点。
    new_ext->set_seen_by_users();
    new_ext->set_laddr(laddr);
    auto iter = bl.cbegin();
    // 等长复制覆盖整块，无须合并旧字节。
    iter.copy(len, new_ext->get_bptr().c_str());

    // 异步等待后刷新直接游标，并核对它仍指向原位置。
    co_await mapping.direct_cursor->refresh();
    assert(mapping.direct_cursor->get_paddr() == prev_addr);
    // 在原叶槽更新物理指向，避免先删后插导致条目移动。
    co_await lba_manager->update_mapping(
      t,
      mapping.direct_cursor,
      len,
      prev_addr,
      *new_ext);

    // 替换后仅为热层非直写块登记对象访问。
    if (new_ext->get_write_policy() != write_policy_t::WRITE_THROUGH &&
        new_ext->get_rewrite_generation() <= epm->get_max_hot_gen()) {
      auto prefix = new_ext->get_laddr().get_object_prefix();
      t.touch_laddr_prefix(prefix);
      // 临时池还要同步登记正式池中的对应前缀。
      if (auto pool = prefix.get_pool();
          unlikely(hobject_t::is_temp_pool(pool))) {
        prefix.set_pool(hobject_t::get_logical_pool(pool));
        t.touch_laddr_prefix(prefix);
      }
    }
    SUBDEBUGT(seastore_tm, "replaced with {}", t, *new_ext);
    co_return new_ext;
  }

  // 从逻辑键取得独占、等长且数据稳定的节点写副本。
  template <typename T>
  get_pin_iertr::future<TCachedExtentRef<T>>
  get_mutable_extent_by_laddr(
      Transaction &t,
      laddr_t laddr,
      extent_len_t len) {
    LOG_PREFIX(TransactionManager::get_mutable_extent_by_laddr);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} ...", t, laddr, len);
    // 精确定位条目，不能对零预留或共享块直接发起修改。
    return get_pin(t, laddr
    ).si_then([this, &t, len](auto pin) {
      // 读取前验证数据状态和期望长度，避免改写错误的范围。
      ceph_assert(pin.is_data_stable() && !pin.is_zero_reserved());
      ceph_assert(!pin.is_clone());
      ceph_assert(pin.get_length() == len);
      // 先取得完整用户视图，等待加载和初始化完成。
      return this->read_pin<T>(t, std::move(pin));
    }).si_then([this, &t, FNAME](auto maybe_indirect_extent) {
      // 只有直接且独占的节点才能沿此路径复制为可写实例。
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      // 向缓存申请当前事务的写版本并恢复具体节点类型。
      auto ext = get_mutable_extent(
          t, maybe_indirect_extent.extent)->template cast<T>();
      SUBDEBUGT(seastore_tm, "got mutable {}", t, *ext);
      return read_extent_iertr::make_ready_future<TCachedExtentRef<T>>(
	std::move(ext));
    });
  }

  // 零预留仍需在逻辑地址树中分配条目，可能遇到空间不足。
  using reserve_extent_iertr = alloc_extent_iertr;
  // 返回的映射代表逻辑范围，无须为零内容读取数据。
  using reserve_extent_ret = reserve_extent_iertr::future<LBAMapping>;
  // 按地址提示、字节数和区间类型创建零预留。
  reserve_extent_ret reserve_region(
    Transaction &t,
    laddr_hint_t hint,
    extent_len_t len,
    extent_types_t type) {
    LOG_PREFIX(TransactionManager::reserve_region);
    SUBDEBUGT(seastore_tm, "hint {}~0x{:x} {} ...", t, hint, len, type);
    // 让逻辑树按提示选择预留位置。
    auto pin = co_await lba_manager->reserve_region(
      t,
      hint,
      len,
      type
    );
    SUBDEBUGT(seastore_tm, "reserved {}", t, *pin);
    // 零预留使用直接条目表示，物理值为零标记。
    co_return LBAMapping::create_direct(std::move(pin));
  }

  // 已有插入位置时在指定逻辑起点创建预留。
  reserve_extent_ret reserve_region(
    Transaction &t,
    LBAMapping pos,
    laddr_t hint,
    extent_len_t len,
    extent_types_t type) {
    LOG_PREFIX(TransactionManager::reserve_region);
    SUBDEBUGT(seastore_tm, "hint {}~0x{:x} {} ...", t, hint, len, type);
    // 插入前重新验证位置，避免使用此前树修改留下的旧游标。
    pos = co_await pos.refresh();
    // 使用入口的有效游标定位插入槽，并保留请求类型与长度。
    auto pin = co_await lba_manager->reserve_region(
      t,
      pos.get_effective_cursor_ref(),
      hint,
      len,
      type
    );
    // 把新条目包装成可继续遍历的直接映射。
    co_return LBAMapping::create_direct(std::move(pin));
  }

  /*
   * clone_mapping
   *
   * create an indirect lba mapping pointing to the direct
   * lba mapping whose key is intermediate_key. Resort to btree_lba_manager.h
   * for the definition of "indirect lba mapping" and "direct lba mapping".
   * Note that the cloned extent must be stable
   */
  // 同时返回克隆入口与更新后的源映射，使两端都能继续遍历。
  struct clone_pin_ret {
    // 目标条目通过间接键引用底层直接映射。
    LBAMapping cloned_mapping;
    // 源若本来就是间接入口，仍保留它自己的入口游标。
    LBAMapping orig_mapping;
  };
  // 单条克隆使用基础事务错误集。
  using clone_extent_iertr = base_iertr;
  // 克隆完成时交还树修改后的两个映射视图。
  using clone_extent_ret = clone_extent_iertr::future<clone_pin_ret>;
  // 从稳定源入口的一段建立间接引用，可选择是否增加底层计数。
  clone_extent_ret clone_pin(
    Transaction &t,
    LBAMapping pos,
    LBAMapping mapping,
    laddr_t hint,
    extent_len_t offset,
    extent_len_t len,
    bool updateref) {
    LOG_PREFIX(TransactionManager::clone_pin);
    SUBDEBUGT(seastore_tm, "{} clone to hint {} ... pos={}, updateref={}",
      t, mapping, hint, pos, updateref);
    // 先刷新目标位置，再补齐源入口指向的直接游标。
    pos = co_await pos.refresh();
    mapping = co_await complete_mapping(t, mapping);
    // 若源已经间接引用，沿用其中间键，避免再增加一层跳转。
    laddr_t inter_key = mapping.is_indirect() ?
      mapping.get_intermediate_key() :
      mapping.get_key();
    // 在已有中间键上加本次切片的入口内字节偏移。
    inter_key = (inter_key + offset).checked_to_laddr();
    // 交给逻辑树插入目标入口，按参数决定是否给直接条目增引用。
    auto ret = co_await lba_manager->clone_mapping(
      t,
      pos.get_effective_cursor_ref(),
      std::move(mapping.direct_cursor),
      hint,
      inter_key,
      len,
      updateref
    );
    SUBDEBUGT(seastore_tm, "cloned as {}", t, *ret.cloned_mapping);
    // 新条目可能改变源间接入口所在的叶槽，返回前须刷新。
    if (mapping.indirect_cursor) {
      co_await mapping.indirect_cursor->refresh();
    }
    // 两个视图复用更新后的直接游标，分别配上各自的入口。
    co_return clone_pin_ret{
      LBAMapping::create_indirect(ret.orig_mapping, ret.cloned_mapping),
      LBAMapping(ret.orig_mapping, std::move(mapping.indirect_cursor))
    };
  }

  // 范围克隆同时报告共享情况和下次插入的位置。
  struct clone_range_ret_t {
    // 只有实际共享过实体直接映射才为真，纯复制或零预留不会置位。
    bool shared_direct_mapping = false;
    // 指向目标已克隆范围之后的映射或树尾。
    LBAMapping next_mapping;
  };
  // clone the mappings in range base~len, returns true if there exists
  // direct mappings that are cloned.
  // 范围克隆沿用基础事务错误，特殊分配失败在复制路径检查。
  using clone_iertr = base_iertr;
  // 结果保留共享标志，调用者无需再次扫描源范围。
  using clone_ret = clone_iertr::future<clone_range_ret_t>;
  // 在两个基址的相同字节偏移处克隆，跨对象时复制实际内容。
  clone_ret clone_range(
    Transaction &t,
    laddr_t src_base,
    laddr_t dst_base,
    extent_len_t offset,
    extent_len_t len,
    LBAMapping pos,
    LBAMapping mapping,
    bool updateref);

  /**
   * copy_extent_range
   *
   * Copy clone_len bytes of mapping, starting at clone_offset, into a new
   * direct mapping at dst_laddr. Used when clone_range cannot share the
   * source extent, because an indirect mapping can only name another
   * snapshot of the same object. Returns the mapping after the copy.
   */
  // 将指定入口内的字节复制成独立直接映射，返回目的范围后继。
  clone_iertr::future<LBAMapping> copy_extent_range(
    Transaction &t,
    LBAMapping mapping,
    LBAMapping pos,
    laddr_t dst_laddr,
    extent_len_t clone_offset,
    extent_len_t clone_len);

  // 区域移动会访问源和目标树条目，错误随当前事务传播。
  using move_region_iertr = base_iertr;
  // 移动结果体现在事务的映射变化中，不额外返回游标。
  using move_region_ret = move_region_iertr::future<>;
  // 保留前缀内偏移移动区域，关闭间接迁移时把共享数据复制到目标。
  move_region_ret move_region(
    Transaction &t,
    LBAMapping src,
    LBAMapping dst,
    laddr_t dst_prefix,
    bool move_indirect);

  /**
   * alloc_and_copy_non_data_extent
   *
   * Used by move_region() to relocate a single-extent metadata mapping
   * (OMAP_LEAF/OMAP_INNER) by content rather than by paddr.
   */
  // 把单个元数据节点的当前内容复制到固定目标键。
  template <typename T>
  move_region_iertr::future<> alloc_and_copy_non_data_extent(
    Transaction &t,
    laddr_t dst_key,
    extent_len_t length,
    T &src_extent) {
    // 按原长度在目标分配同类型节点，目标位置不能漂移。
    auto extent = co_await alloc_non_data_extent<T>(
      t, laddr_hint_t::create_as_fixed(dst_key), length
    ).handle_error_interruptible(
      move_region_iertr::pass_further(),
      crimson::ct_error::assert_all("invalid error"));
    // 允许目标后续修改，重建时不直接继承源校验值。
    extent->rewrite(t, src_extent, 0, true);
    // 重写会从源节点推导逻辑地址，此处必须改回目标键。
    extent->set_laddr(dst_key);
  }

  /**
   * alloc_and_copy_data_extents
   *
   * Same as alloc_and_copy_non_data_extent(), for OBJECT_DATA_BLOCK,
   * which may span multiple destination extents.
   */
  // 把连续源缓冲写入目标位置，允许数据分散到多个区间。
  move_region_iertr::future<> alloc_and_copy_data_extents(
    Transaction &t,
    laddr_t dst_key,
    extent_len_t length,
    LBAMapping &dst,
    ceph::bufferlist bl);

  /* alloc_extents
   *
   * allocates more than one new blocks of type T.
   */
   // 按相同提示依次分配指定数量的等长元数据节点。
   template<class T>
   alloc_extents_iertr::future<std::vector<TCachedExtentRef<T>>>
   alloc_extents(
     Transaction &t,
     laddr_hint_t hint,
     extent_len_t len,
     int num) {
     LOG_PREFIX(TransactionManager::alloc_extents);
     SUBDEBUGT(seastore_tm, "hint {}~({} * 0x{:x}) ...",
               t, hint, num, len);
     // 让结果容器在整个异步分配序列中保持有效。
     return seastar::do_with(std::vector<TCachedExtentRef<T>>(),
       [this, &t, hint, len, num, FNAME](auto &extents) {
       // 计数区间从零到指定数量之前，每轮分配一个节点。
       return trans_intr::do_for_each(
                       boost::make_counting_iterator(0),
                       boost::make_counting_iterator(num),
         [this, &t, len, hint, &extents] (auto i) {
         // 每次重新用地址提示查找合适位置，不承诺物理连续。
         return alloc_non_data_extent<T>(t, hint, len).si_then(
           [&extents](auto &&node) {
           // 仅把已成功建立逻辑映射的节点加入结果。
           extents.push_back(node);
         });
       }).si_then([&extents, &t, FNAME] {
         SUBDEBUGT(seastore_tm, "allocated {} extents", t, extents.size());
         // 所有分配成功后移交整个节点数组。
         return alloc_extents_iertr::make_ready_future
                <std::vector<TCachedExtentRef<T>>>(std::move(extents));
       });
     });
  }

  // non-trivial method, should only be used in DEBUG build
  bool is_prefix_cached(laddr_t prefix) {
    if (!logical_bucket) {
      return true;
    }
    return logical_bucket->is_cached(prefix);
  }

  // 读取触碰对象时按对象前缀更新冷热顺序。
  void update_logical_bucket_for_read(laddr_t prefix) {
    // 未配置逻辑桶的单层布局不维护该队列。
    if (logical_bucket) {
      logical_bucket->move_to_top(prefix.get_object_prefix());
    }
  }

  // 由放置层按设备编号判断区间是否位于冷层。
  bool is_cold_device(device_id_t id) const {
    return epm->is_cold_device(id);
  }

  /**
   * submit_transaction
   *
   * Atomically submits transaction to persistence
   *
   * reserved: usage already reserved through reserve_writer_usage(). The
   * submit then never waits for space (see writer_gate_t).
   */
  // 提交错误随可中断事务链向调用方返回。
  using submit_transaction_iertr = base_iertr;
  // 提交期间借用事务和可选的预留量，调用方保留原额度并负责最终归还。
  submit_transaction_iertr::future<> submit_transaction(
    Transaction &,
    const io_usage_t *reserved = nullptr);

  /**
   * reserve_writer_usage
   *
   * Reserves the space a writer will consume, before it takes the writer
   * gate. May wait for background work, so it must not be called while
   * holding the gate. Reservations are serialized.
   */
  // 取得分片写权限前串行申请额度，等待空间时后台仍能写入。
  seastar::future<> reserve_writer_usage(io_usage_t usage) {
    // 单个信号量单位保护预留申请过程，协程退出或异常展开即归还。
    auto units = co_await seastar::get_units(reserve_lock, 1);
    // 放置层被唤醒后会重试整笔预留，等待期间仍持有预留锁，返回后额度归调用方。
    co_await epm->reserve_projected_usage(usage);
  }

  // 调用者在写事务结束时归还原申请额度，无须重新取得预留锁。
  void release_writer_usage(const io_usage_t &usage) {
    epm->release_projected_usage(usage);
  }

  /**
   * flush
   *
   * Block until all outstanding IOs on handle are committed.
   * Note, flush() machinery must go through the same pipeline
   * stages and locks as submit_transaction.
   */
  // 刷新借用调用方的句柄，准备阶段之后是否继续排队由具体日志决定。
  seastar::future<> flush(OrderingHandle &handle);

  /*
   * ExtentCallbackInterface
   */

  // 后台事务与前台请求共用所属分片的记账对象。
  shard_stats_t& get_shard_stats() {
    return shard_stats;
  }

  // 提供分片唯一的写权限入口，后台写与客户端写在此互斥。
  writer_gate_t& get_writer_gate() final {
    return writer_gate;
  }

  /// weak transaction should be type READ
  // 以来源、名称和缓存提示创建事务，弱事务仅供读取。
  TransactionRef create_transaction(
      Transaction::src_t src,
      const char* name,
      cache_hint_t cache_hint = CACHE_HINT_TOUCH,
      bool is_weak=false) final {
    // 由缓存生成事务身份，写权限的获取和持有者登记由外层完成。
    return cache->create_transaction(src, name, cache_hint, is_weak);
  }

  // 直接提交沿用后台回调约定的完成类型。
  using ExtentCallbackInterface::submit_transaction_direct_ret;
  // 跳过普通空间预留并可携带本次已合并的分配日志边界。
  submit_transaction_direct_ret submit_transaction_direct(
    Transaction &t,
    std::optional<journal_seq_t> seq_to_trim = std::nullopt) final;

  // 脏区间结果由缓存引用组成，供裁剪事务继续重写。
  using ExtentCallbackInterface::get_next_dirty_extents_ret;
  // 取起脏序号早于指定值的候选，按整块累计字节预算。
  get_next_dirty_extents_ret get_next_dirty_extents(
    Transaction &t,
    journal_seq_t seq,
    size_t max_bytes) final;

  // 单块重写完成只代表修改已放入事务，仍需由外层提交。
  using ExtentCallbackInterface::rewrite_extent_ret;
  // 为单个存活节点安排重写，干净节点使用指定代次和修改时间。
  rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent,
    rewrite_gen_t target_generation,
    sea_time_point modify_time) final;

  // 批量重写沿用后台回调的事务完成类型。
  using ExtentCallbackInterface::rewrite_extents_ret;
  // 异步遍历会用事务内的新版本替换候选，调用方须保留数组直到返回。
  rewrite_extents_ret rewrite_extents(
    Transaction &t,
    std::vector<CachedExtentRef> &extents,
    rewrite_gen_t target_generation,
    placement_hint_t hint,
    sea_time_point modify_time) final;

  // 提升回调完成后，冷热映射变化仍属于本次事务。
  using ExtentCallbackInterface::promote_extent_ret;
  // 将冷层逻辑节点提升到热层，原物理范围仍作影子使用。
  promote_extent_ret promote_extent(
    Transaction &t,
    CachedExtentRef extent) final;

  promote_extent_ret promote_extents_from_disk(
    Transaction &t,
    paddr_t paddr) final;

  // 降层结果分别统计复用影子和驱逐热块的字节数及扫描完成状态。
  using ExtentCallbackInterface::demote_region_res_t;
  // 异步返回本轮进度，供逻辑桶判断是否还需继续降层。
  using ExtentCallbackInterface::demote_region_ret;
  // 按对象前缀扫描到预算耗尽或前缀结束，整块处理可超出预算。
  demote_region_ret demote_region(
    Transaction &t,
    laddr_t start,
    std::size_t max_proceed_size) final;

  // 脏区间重写前登记旧影子退役，防止后续复用过时内容。
  maybe_remove_shadow_ret maybe_remove_shadow(
    Transaction &t,
    CachedExtent &e) {
    // 物理树节点不参与逻辑映射的影子机制。
    if (!e.is_logical()) {
      co_return;
    }
    auto &extent = static_cast<LogicalChildNode&>(e);
    // 按逻辑节点查直接游标，读取错误可上传，映射缺失属于异常。
    auto cursor = co_await lba_manager->get_cursor(t, extent
    ).handle_error_interruptible(
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::enoent::assert_failure("unexpected enoent")
    );
    // 以当前事务可见的直接条目为准，即使影子尚未加载也要检查其地址。
    if (cursor->has_shadow_paddr()) {
      // 已关联影子对象时直接加入本事务的退役集合。
      if (auto shadow = extent.get_shadow(); shadow) {
        cache->retire_extent(t, shadow);
      } else {
        auto laddr = cursor->get_laddr();
        // 未关联时用映射记录的地址、长度及类型登记缺席影子。
        std::ignore = cache->retire_absent_extent_addr_by_type(
          t, laddr,
          cursor->get_shadow_paddr(),
          cursor->get_length(),
          cursor->get_extent_type(),
          [&extent, laddr](auto &ext) {
            auto lextent = ext.template cast<LogicalChildNode>();
            assert(ext.is_logical());
            assert(!lextent->has_laddr());
            assert(!ext.has_been_invalidated());
            // 为占位节点恢复逻辑键和影子身份，再交给主节点持有。
            lextent->set_laddr(laddr);
            ext.set_shadow_extent(true);
            extent.set_shadow(lextent);
          }
        );
      }
    }
  }

  // 旧区间被拆分后可以对应多个存活节点，也可能一个都没有。
  using ExtentCallbackInterface::get_extents_if_live_ret;
  // 分段回收时按物理位置和原逻辑范围筛出仍需重写的节点。
  get_extents_if_live_ret get_extents_if_live(
    Transaction &t,
    extent_types_t type,
    paddr_t paddr,
    laddr_t laddr,
    extent_len_t len) final;

  /**
   * read_root_meta
   *
   * Read root block meta entry for key.
   */
  // 读取根元数据的设备错误随事务传递。
  using read_root_meta_iertr = base_iertr;
  // 用空可选值表示键不存在，区别于键存在但值为空字符串。
  using read_root_meta_bare = std::optional<std::string>;
  // 异步结果包含可选字符串，读取失败单独走错误通道。
  using read_root_meta_ret = read_root_meta_iertr::future<
    read_root_meta_bare>;
  // 在本事务根视图中查找指定元数据键。
  read_root_meta_ret read_root_meta(
    Transaction &t,
    const std::string &key) {
    // 先读取根块以取得元数据节点当前的逻辑地址。
    return cache->get_root(
      t
    ).si_then([&t, this](auto root) {
      // 按根中保存的地址加载元数据块。
      return read_extent<RootMetaBlock>(t, root->root.meta);
    }).si_then([key, &t](auto maybe_indirect_extent) {
      LOG_PREFIX(TransactionManager::read_root_meta);
      // 根元数据必须由独占的直接节点承载。
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      auto& mblock = maybe_indirect_extent.extent;
      // 取出键值表，按完整键查找用户要求的条目。
      auto meta = mblock->get_meta();
      auto iter = meta.find(key);
      // 缺键是正常读取结果，不等同于承载元数据的映射丢失。
      if (iter == meta.end()) {
        SUBDEBUGT(seastore_tm, "{} -> nullopt", t, key);
	return seastar::make_ready_future<read_root_meta_bare>(std::nullopt);
      } else {
        SUBDEBUGT(seastore_tm, "{} -> {}", t, key, iter->second);
	// 命中时把值复制到异步结果中，避免引用局部表项。
	return seastar::make_ready_future<read_root_meta_bare>(iter->second);
      }
    }).handle_error_interruptible(
      // 只透传设备读写错误，根引用失效等意外情况触发断言。
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * init_root_meta
   *
   * create the root meta block
   */
  // 初始化根元数据对外保留基础事务错误。
  using init_root_meta_iertr = base_iertr;
  // 初始化成功仅表示根引用已在当前事务中设置。
  using init_root_meta_ret = init_root_meta_iertr::future<>;
  // 格式化时建立空元数据表及从根块到它的引用。
  init_root_meta_ret init_root_meta(Transaction &t) {
    // 在最小逻辑地址分配固定大小的根元数据块。
    return alloc_non_data_extent<RootMetaBlock>(
      t, laddr_hint_t::create_as_fixed(L_ADDR_MIN), RootMetaBlock::SIZE
    ).si_then([this, &t](auto meta) {
      // 将内容初始化为空表，随后取得同一事务的根块。
      meta->set_meta(RootMetaBlock::meta_t{});
      return cache->get_root(t
      ).si_then([this, &t, meta](auto root) {
	// 只改写事务自己的根副本，避免覆盖其他视图。
	auto mroot = cache->duplicate_for_write(
	  t, root)->template cast<RootBlock>();
	// 保存新块的逻辑地址，物理迁移时无需改动这个入口。
	mroot->root.meta = meta->get_laddr();
	return seastar::now();
      });
    }).handle_error_interruptible(
      // 初始化仅放行设备错误，其余失败按约定外错误处理。
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * update_root_meta
   *
   * Update root block meta entry for key to value.
   */
  // 根键值更新沿用基础事务错误集。
  using update_root_meta_iertr = base_iertr;
  // 调用者仍需提交事务才能持久化更新。
  using update_root_meta_ret = update_root_meta_iertr::future<>;
  // 在已有根元数据表中插入或覆盖一个键值对。
  update_root_meta_ret update_root_meta(
    Transaction& t,
    const std::string& key,
    const std::string& value) {
    LOG_PREFIX(TransactionManager::update_root_meta);
    SUBDEBUGT(seastore_tm, "seastore_tm, {} -> {} ...", t, key, value);
    // 从当前根视图取得元数据入口，避免使用旧地址。
    return cache->get_root(
      t
    ).si_then([this, &t](RootBlockRef root) {
      // 读取现有表以保留其他键值。
      return read_extent<RootMetaBlock>(t, root->root.meta);
    }).si_then([this, key, value, &t](auto maybe_indirect_extent) {
      // 更新要求根元数据既非间接入口也未被共享。
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      auto& mblock = maybe_indirect_extent.extent;
      // 获取可写副本后才修改表，保留原节点供其他视图使用。
      mblock = get_mutable_extent(t, mblock
	)->template cast<RootMetaBlock>();

      // 在表副本上插入或覆盖指定键，其他键保持不变。
      auto meta = mblock->get_meta();
      meta[key] = value;

      // 将完整新表写回事务内的元数据节点。
      mblock->set_meta(meta);
      return seastar::now();
    }).handle_error_interruptible(
      // 传递设备错误，意外的映射缺失不能按普通缺键处理。
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * read_meta_onode_root
   *
   * Get the meta collection's onode-tree root logical address.
   */
  // 读取元数据集合的对象索引根可能等待根块加载。
  using read_meta_onode_root_iertr = base_iertr;
  // 返回树根的逻辑地址，不加载树中节点。
  using read_meta_onode_root_ret = read_meta_onode_root_iertr::future<laddr_t>;
  // 从当前事务的根块提取元数据集合的对象索引入口。
  read_meta_onode_root_ret read_meta_onode_root(Transaction &t) {
    // 等缓存返回可见根版本后再取地址字段。
    return cache->get_root(t).si_then([&t](auto croot) {
      LOG_PREFIX(TransactionManager::read_meta_onode_root);
      laddr_t ret = croot->get_root().meta_onode_root;
      SUBTRACET(seastore_tm, "{}", t, ret);
      return ret;
    });
  }

  /**
   * write_meta_onode_root
   *
   * Write the meta collection's onode-tree root logical address, must be
   * called after read.
   */
  // 调用方已读过根块时，同步更新元数据集合的对象索引地址。
  void write_meta_onode_root(Transaction &t, laddr_t addr) {
    LOG_PREFIX(TransactionManager::write_meta_onode_root);
    SUBDEBUGT(seastore_tm, "{}", t, addr);
    // 快速读取依赖本事务已取得根块，无需再发起异步加载。
    auto croot = cache->get_root_fast(t);
    // 在可写根版本上替换地址，随本事务提交。
    croot = cache->duplicate_for_write(t, croot)->cast<RootBlock>();
    croot->get_root().meta_onode_root = addr;
  }

  /**
   * read_collection_root
   *
   * Get collection root addr
   */
  // 集合根读取通过基础事务错误返回加载失败。
  using read_collection_root_iertr = base_iertr;
  // 集合根描述同时携带位置和大小。
  using read_collection_root_ret = read_collection_root_iertr::future<
    coll_root_t>;
  // 读取当前事务可见的集合根描述。
  read_collection_root_ret read_collection_root(Transaction &t) {
    // 从缓存取得根版本后再提取集合入口。
    return cache->get_root(t).si_then([&t](auto croot) {
      LOG_PREFIX(TransactionManager::read_collection_root);
      // 返回集合根的值副本，调用者无需持有根块引用。
      auto ret = croot->get_root().collection_root.get();
      SUBTRACET(seastore_tm, "{}~0x{:x}",
                t, ret.get_location(), ret.get_size());
      return ret;
    });
  }

  /**
   * write_collection_root
   *
   * Update collection root addr
   */
  // 在已加载的根块中同时更新集合入口位置和大小。
  void write_collection_root(Transaction &t, coll_root_t cmroot) {
    LOG_PREFIX(TransactionManager::write_collection_root);
    SUBDEBUGT(seastore_tm, "{}~0x{:x}",
              t, cmroot.get_location(), cmroot.get_size());
    // 快速路径复用本事务先前取得的根版本。
    auto croot = cache->get_root_fast(t);
    // 取得写副本后更新整个集合根描述。
    croot = cache->duplicate_for_write(t, croot)->cast<RootBlock>();
    croot->get_root().collection_root.update(cmroot);
  }

  // 返回放置层的块大小，单位为字节，用于读写和切分对齐。
  extent_len_t get_block_size() const {
    return epm->get_block_size();
  }

  // 从放置层取得当前存储容量和使用情况。
  store_statfs_t store_stat() const {
    return epm->get_stat();
  }

  // 查询放置层的存储已满判定，区别于单次预留暂时受阻。
  bool is_storage_full() const {
    return epm->is_storage_full();
  }

  // 借用缓存提供的事务视图查询接口，不移交缓存所有权。
  ExtentTransViewRetriever& get_etvr() {
    return *cache;
  }

  // 每个保留片段用原映射内字节偏移、长度及可选节点描述。
  using remap_entry_t = LBAManager::remap_entry_t;
  // 重映射在事务内修改地址树，基础错误向调用者传递。
  using remap_mappings_iertr = base_iertr;
  // 结果按片段返回新的映射视图。
  using remap_mappings_ret = remap_mappings_iertr::future<
    std::vector<LBAMapping>>;
  // 以指定保留片段替换一条映射，零预留无需建立数据节点。
  template <typename T, std::size_t N>
  remap_mappings_ret remap_mappings(
    Transaction &t,
    LBAMapping mapping,
    std::array<TransactionManager::remap_entry_t, N> remaps)
  {
    LOG_PREFIX(TransactionManager::remap_mappings);
    // 只有直接零条目才走先删除再逐片预留的路径。
    if (!mapping.is_indirect() && mapping.is_zero_reserved()) {
      SUBDEBUGT(seastore_tm, "zero reserved, mapping {}, {} remaps",
		t, mapping, remaps);
      // 零预留没有可切分的影子物理范围。
      ceph_assert(!mapping.has_shadow_val());
      //TODO: drop this assert
      assert(mapping.get_extent_type() == extent_types_t::OBJECT_DATA_BLOCK);
      auto type = mapping.get_extent_type();
      std::vector<LBAMapping> ret;
      // 删除前保留原逻辑起点，片段偏移都相对于它。
      auto orig_laddr = mapping.get_key();
      // 删除原预留并用返回位置开始重新插入。
      auto pos = co_await remove(
	t, std::move(mapping)
      ).handle_error_interruptible(
	remap_mappings_iertr::pass_further{},
	crimson::ct_error::assert_all("unexpected error")
      );
      // 每轮把一个保留片段还原成同类型的零预留。
      for (auto &remap : remaps) {
	auto laddr = (orig_laddr + remap.offset).checked_to_laddr();
	// 在原起点加片段偏移处预留指定字节数。
	auto new_mapping = co_await this->reserve_region(
	  t,
	  std::move(pos),
	  laddr,
	  remap.len,
          type
	).handle_error_interruptible(
	  remap_mappings_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected error")
	);
	// 保存新入口，并用它的后继定位下一片。
	ret.emplace_back(new_mapping);
	pos = co_await new_mapping.next();
      }
      co_return ret;
    } else {
      SUBDEBUGT(
	seastore_tm,
	"not zero reserved, calling remap_pin, mapping {}, {} remaps",
	t, mapping, remaps);
      // 实体或间接入口还需处理底层节点和共享引用。
      co_return co_await remap_pin<T, N>(
	t, std::move(mapping), std::move(remaps));
    }
  }

  /*
   * punch_hole_in_mapping
   *
   * punch an lba hole inside a single mapping, this requires laddr~len
   * is within the mapping.
   *
   * Return: the position for later inserts, e.g. the mapping next to
   * 	     the hole
   */
  // 打孔沿用基础事务错误集。
  using punch_mappings_iertr = base_iertr;
  // 成功结果为孔右侧映射或树尾，可直接用于后续插入。
  using punch_mappings_ret = punch_mappings_iertr::future<LBAMapping>;
  // 从一条非待提交映射中移除对齐子范围，按边界决定保留哪些片段。
  template <typename T>
  punch_mappings_ret punch_hole_in_mapping(
    Transaction &t,
    laddr_t laddr,
    objaddr_t aligned_len,
    LBAMapping mapping)
  {
    LOG_PREFIX(TransactionManager::punch_hole_in_mapping);
    SUBDEBUGT(seastore_tm, "{}~{} {}", t, laddr, aligned_len, mapping);
    // 要求整个孔位于当前映射内，跨条目范围由上层拆开。
    assert(!mapping.is_pending());
    assert(laddr >= mapping.get_key() &&
	laddr + aligned_len <= mapping.get_key() + mapping.get_length());
    // 起点位于映射内部时一定保留左片。
    if (laddr > mapping.get_key()) {
      // 右端也在内部时需同时留下左右两片。
      if (laddr + aligned_len < mapping.get_key() + mapping.get_length()) {
	// 计算孔两端到原起点的字节距离，用于描述保留范围。
	auto offset1 = laddr.template get_byte_distance<
	  extent_len_t>(mapping.get_key());
	auto offset2 = (laddr + aligned_len).template get_byte_distance<
	  extent_len_t>(mapping.get_key());
	auto len2 = mapping.get_length() - offset2;
	// 一次重映射同时保留左前缀和右后缀。
	return remap_mappings<T, 2>(
	  t,
	  std::move(mapping),
	  std::array{
	    remap_entry_t{0, offset1},
	    remap_entry_t{offset2, len2}}
	).si_then([](auto ret) {
	  assert(ret.size() == 2);
	  // 右片紧邻孔尾，作为下一次插入的定位条目。
	  return std::move(ret.back());
	});
      } else {
	// 孔延伸到末尾时只留左片，返回它的后继。
	return cut_mapping<T>(t, laddr, std::move(mapping), true
	).si_then([](auto mapping) {
	  return mapping.next();
	});
      }
    // 孔从起点开始但未覆盖末尾，只保留孔右侧。
    } else if (laddr + aligned_len < mapping.get_key() + mapping.get_length()) {
      return cut_mapping<T>(
	t, (laddr + aligned_len).checked_to_laddr(), std::move(mapping), false);
    } else {
      // 整条删除前仅对已知绝对设备地址的条目记录命中。
      if (mapping.is_linked_direct() && mapping.get_val().is_absolute()) {
	update_hit_ratio(t, mapping.get_val().get_device_id());
      }
      // 整条覆盖时释放一次引用，直接采用删除返回的后继。
      return remove(t, std::move(mapping)
      ).handle_error_interruptible(
	punch_mappings_iertr::pass_further{},
	crimson::ct_error::assert_all("impossible")
      );
    }
  }

  /*
   * cut_mapping
   *
   * remove the left/right part of the mapping
   *
   * Return: the remaining part of the mapping
   */
  // 此别名沿用打孔操作的异步结果类型。
  using cut_mapping_iertr = punch_mappings_ret;
  // 切分返回唯一保留片段的映射。
  using cut_mapping_ret = punch_mappings_ret;
  // 以严格位于内部的逻辑地址为界，按布尔参数保留左侧或右侧。
  template <typename T>
  cut_mapping_ret cut_mapping(
    Transaction &t,
    laddr_t pivot,
    LBAMapping mapping,
    bool keep_left)
  {
    LOG_PREFIX(TransactionManager::cut_mapping);
    SUBDEBUGT(seastore_tm, "{} {} {}",
      t, pivot, mapping, keep_left ? "LEFT" : "RIGHT");
    // 直接条目要求数据稳定，间接条目可单独调整入口范围。
    assert(mapping.is_indirect() || mapping.is_data_stable());
    assert(pivot > mapping.get_key() &&
      pivot < mapping.get_key() + mapping.get_length());
    // 留左片从原起点开始，留右片则跳过切点之前的字节。
    auto offset = keep_left
      ? 0
      : pivot.template get_byte_distance<extent_len_t>(mapping.get_key());
    // 保留长度分别取切点到原左端或原右端的距离。
    auto len = keep_left
      ? pivot.template get_byte_distance<
	extent_len_t>(mapping.get_key())
      : pivot.template get_byte_distance<
	extent_len_t>(mapping.get_key() + mapping.get_length());
    // 以单片重映射复用零预留、实体和间接条目的拆分逻辑。
    return remap_mappings<T, 1>(
      t,
      std::move(mapping),
      std::array{remap_entry_t{offset, len}}
    ).si_then([] (auto ret) {
      // 调用方要求只剩一片，取出对应映射继续操作。
      assert(ret.size() == 1);
      return std::move(ret.back());
    });
  }

  // 控制批量删除是否保留共享底层引用或跳过实体条目。
  struct remove_mappings_param_t {
    // 默认移除间接入口时同步扣减其直接目标的引用。
    bool cascade_remove_on_indirect = true;
    // 置位后保留实体直接条目，零预留仍可删除。
    bool skip_direct_mapping = false;
  };
  /*
   * remove_mappings_in_range
   *
   * remove the mappings that are completely inside the range start~unaligned_len
   *
   * Return: the mapping next to the right boundary of the range
   */
  // 从已定位的首项开始删除整条覆盖的映射，跨右界者留给上层。
  punch_mappings_ret remove_mappings_in_range(
    Transaction &t,
    laddr_t start,
    objaddr_t unaligned_len,
    LBAMapping first_mapping,
    remove_mappings_param_t params);

  // 同时具备冷层和可用逻辑桶才启用对象热度跟踪。
  bool support_logical_bucket() const {
    return epm->has_cold_tier() && logical_bucket != nullptr;
  }

  // 析构不发起异步关闭，调用方应先等待关闭链结束。
  ~TransactionManager();

private:
  // 允许事务对象访问其管理器的内部状态。
  friend class Transaction;

  // 持有分片缓存，负责事务版本、脏块和提交记账。
  CacheRef cache;
  // 管理逻辑地址到物理范围的映射及共享引用数。
  LBAManagerRef lba_manager;
  // 持有按主层设备选定的日志后端，承担回放和提交。
  JournalRef journal;
  // 统一管理区间放置、空间预留及后台清理任务。
  ExtentPlacementManagerRef epm;
  // 管理物理位置到逻辑归属的反向索引，供回收扫描使用。
  BackrefManagerRef backref_manager;

  // 写请求和刷新请求共用各阶段的排序机制，日志也借用它。
  WritePipeline write_pipeline;
  // 借用放置层的对象热度索引，单层配置下为空。
  LogicalBucket *logical_bucket;

  // 构造时由配置覆盖，决定缺席读取和重映射是否要求完整内容。
  bool full_extent_integrity_check = true;

  // 借用所属分片的统计对象，生命周期由分片维护。
  shard_stats_t& shard_stats;

  // 分片内写事务互斥，读和弱事务不排队，写许可析构时先清除持有者再释放信号量。
  writer_gate_t writer_gate;
  // 单位数为一的信号量只串行化写前预留，不能代替写权限。
  seastar::semaphore reserve_lock{1};
  // 记录是否已经报告过缺少写权限的提交，后续仍累计次数。
  bool warned_ungated_commit = false;
  // 控制补差失败告警只输出一次，不影响后续超额计数。
  bool warned_overcommit = false;

  // 与缓存使用同一判定，纯随机块且未强制维护反向索引时可跳过。
  bool can_drop_backref() const {
    return cache->can_drop_backref();
  }

  // use memory addresses as the key for comparing extents,
  // this makes sure that mutexes of extents are always
  // acquired in the same order, avoiding dead locks.
  // 用节点实例地址定义统一顺序，供需要依序取得多个互斥量的路径使用。
  struct mem_addr_cmp_t {
    // 比较底层对象指针，不依赖可能随重写变化的物理位置。
    bool operator()(const CachedExtentRef &lhs,
                    const CachedExtentRef &rhs) const {
      return lhs.get() < rhs.get();
    }
  };


  // 解析可能需要再次查树，沿用基础事务错误。
  using resolve_cursor_to_mapping_iertr = base_iertr;
  // 将当前入口解析为完整映射，树尾直接保留为终点。
  resolve_cursor_to_mapping_iertr::future<LBAMapping>
  resolve_cursor_to_mapping(
    Transaction &t,
    LBACursorRef cursor);

  // 补全映射可能因刷新游标或查询底层条目而失败。
  using complete_mapping_iertr = base_iertr;
  // 返回携带当前事务可见游标的映射。
  using complete_mapping_ret = complete_mapping_iertr::future<LBAMapping>;
  // 已有直接游标时仅刷新，否则沿间接入口补查目标。
  complete_mapping_ret complete_mapping(
    Transaction &t,
    LBAMapping mapping) {
    // 完整映射也可能因叶节点变化需要刷新。
    if (mapping.is_complete()) {
      co_return co_await mapping.refresh();
    } else {
      // 不完整映射必须保有间接游标，才能恢复直接目标。
      ceph_assert(mapping.indirect_cursor);
      co_return co_await resolve_cursor_to_mapping(
	t,
	std::move(mapping.indirect_cursor));
    }
  }

  // 逻辑子节点的父槽位于逻辑地址树叶节点。
  using LBALeafNode = lba::LBALeafNode;
  // 从指定叶槽取事务可见子节点，缺席时返回可挂接位置。
  get_child_ret_t<LBALeafNode, LogicalChildNode> get_extent_if_linked(
    Transaction &t,
    LBACursor &cursor)
  {
    // 游标必须可见且属于同一事务，不能跨事务复用父节点位置。
    ceph_assert(cursor.is_viewable());
    ceph_assert(cursor.ctx.trans.get_trans_id()
		== t.get_trans_id());
    // 树尾和无效槽号都不能用来访问子节点。
    assert(!cursor.is_end());
    assert(cursor.get_pos() != BTREENODE_POS_NULL);
    ceph_assert(t.get_trans_id() == cursor.ctx.trans.get_trans_id());
    // 以叶节点、槽号及键共同取得子节点视图。
    auto p = cursor.parent->cast<LBALeafNode>();
    auto v = p->template get_child<LogicalChildNode>(
      t, cursor.ctx.cache, cursor.get_pos(), cursor.key);
    // 已链接时在读取完成后检查关联影子的状态。
    if (v.has_child()) {
      return v.get_child_fut_as<LogicalChildNode>(
      ).si_then([&t](auto lext) {
        // 稳定影子也要尝试纳入事务读集，跟踪主副本之外的失效。
        if (auto shadow = lext->get_shadow();\
            shadow && shadow->is_stable()) {
          std::ignore = t.maybe_add_to_read_set(shadow);
        }
        return lext;
      });
    }
    // 未链接则原样返回空槽位置，调用方负责立即创建并挂接。
    return v;
  }

  // 后台按运行时类型加载直接游标对应的完整逻辑节点。
  base_iertr::future<LogicalChildNodeRef> read_cursor_by_type(
    Transaction &t,
    LBACursorRef cursor,
    extent_types_t type)
  {
    // 即使底层节点被共享，此处也必须传入直接游标。
    assert(cursor->is_direct());
    // Note: pin might be a clone
    // 同步检查叶槽，缺席路径要紧接着建立关联。
    auto v = get_extent_if_linked(t, *cursor);
    // checking the lba child must be atomic with creating
    // and linking the absent child
    // 已链接时等待当前版本，再补齐整块缺失的内容。
    if (v.has_child()) {
      auto extent = co_await v.get_child_fut_as<LogicalChildNode>();
      auto len = extent->get_length();
      // 从零偏移请求完整节点，读取后核实实际类型。
      auto ext = co_await cache->read_extent_maybe_partial(
	t, std::move(extent), 0, len);
      ceph_assert(ext->get_type() == type);
      co_return ext;
    } else {
      // 缺席时传递叶槽位置，由按类型加载的路径完成挂接。
      auto extent = co_await cursor_to_extent_by_type(
	t, cursor, v.get_child_pos(), type);
      co_return extent;
    }
  }

  /**
   * remap_pin
   *
   * Remap original extent to new extents.
   * Return the pins of new extent.
   */
  // 实体和间接条目的重映射共用基础事务错误集。
  using remap_pin_iertr = base_iertr;
  // 每个保留片段对应一个刷新后的映射。
  using remap_pin_ret = remap_pin_iertr::future<std::vector<LBAMapping>>;
  // 将数据入口切为保留片段，直接条目重建节点，间接条目复用目标。
  template <typename T, std::size_t N>
  remap_pin_ret remap_pin(
    Transaction &t,
    LBAMapping pin,
    std::array<remap_entry_t, N> remaps) {
    // 只允许用户事务拆分逻辑数据节点，零预留由上层单独处理。
    static_assert(std::is_base_of_v<LogicalChildNode, T>);
    // data extents don't need maybe_init yet, currently,
    static_assert(is_data_type(T::TYPE));
    // must be user-oriented required by (the potential) maybe_init
    assert(is_user_transaction(t.get_src()));
    assert(pin.is_indirect() || !pin.is_zero_reserved());

    LOG_PREFIX(TransactionManager::remap_pin);
#ifndef NDEBUG
    std::sort(remaps.begin(), remaps.end(),
      [](remap_entry_t x, remap_entry_t y) {
        return x.offset < y.offset;
    });
    auto original_len = pin.get_length();
    extent_len_t total_remap_len = 0;
    extent_len_t last_offset = 0;
    extent_len_t last_len = 0;

    for (auto &remap : remaps) {
      auto remap_offset = remap.offset;
      auto remap_len = remap.len;
      assert(remap_len > 0);
      total_remap_len += remap.len;
      assert(remap_offset >= (last_offset + last_len));
      last_offset = remap_offset;
      last_len = remap_len;
    }
    if (remaps.size() == 1) {
      assert(total_remap_len < original_len);
    } else {
      assert(total_remap_len <= original_len);
    }
#endif

    // 切分前刷新入口，避免使用此前插入造成的旧位置。
    co_await pin.co_refresh();
    // 间接入口仅需补齐底层目标，无须退役共享数据块。
    if (pin.is_indirect()) {
      SUBDEBUGT(seastore_tm, "{} into {} remaps ...",
        t, pin, remaps.size());
      pin = co_await complete_mapping(t, std::move(pin));
    } else {
      // 直接条目先保留原逻辑起点和字节长度，供各片段定位。
      laddr_t original_laddr = pin.get_key();
      extent_len_t original_len = pin.get_length();
      paddr_t original_paddr = pin.get_val();
      SUBDEBUGT(seastore_tm, "{}~0x{:x} {} into {} remaps ... {}",
        t, original_laddr, original_len, original_paddr, remaps.size(), pin);
      // 直接拆分要求独占，不能改变其他克隆所依赖的物理布局。
      ceph_assert(!pin.is_clone());

      TCachedExtentRef<T> extent;
      // 完整校验模式需要源块全部内容以便对子范围重新计算校验。
      if (full_extent_integrity_check) {
        SUBTRACET(seastore_tm, "{} reading pin...", t, pin);
        // read the entire extent from disk (See: pin_to_extent)
        // 通过用户读路径取得整块，确认其仍是独占直接节点。
        auto maybe_indirect_extent = co_await read_pin<T>(t, pin);
        assert(!maybe_indirect_extent.is_indirect());
        assert(!maybe_indirect_extent.is_clone);
        extent = maybe_indirect_extent.extent;
      } else {
	// 无须完整校验时先查叶槽，可免去为重映射专门读取旧数据。
	auto ret = get_extent_if_linked(t, *(pin.direct_cursor));
        // 已关联则等待节点就绪，后面按实际加载程度决定能否沿用缓冲。
        if (ret.has_child()) {
          SUBTRACET(seastore_tm, "getting linked child...", t);
          extent = co_await ret.template get_child_fut_as<T>();
          // 数据块无需额外初始化，但要记下已经过用户路径。
          if (!extent->is_seen_by_users()) {
            // Note, no maybe_init available for data extents
            extent->set_seen_by_users();
          }
        } else {
          SUBTRACET(seastore_tm, "retire extent place holder...", t);
          // 未关联时保留旧叶槽，直接按地址退役原物理范围。
          auto &child_pos = ret.get_child_pos();
          auto laddr = pin.get_key();
          auto ext = cache->retire_absent_extent_addr_by_type(
            t, laddr, pin.get_val(), original_len, pin.get_extent_type(),
            [&child_pos, laddr](auto &extent) mutable {
              auto lextent = extent.template cast<LogicalChildNode>();
              assert(extent.is_logical());
              assert(!lextent->has_laddr());
              assert(!extent.has_been_invalidated());
              // 挂接旧主块占位节点，使事务能够跟踪其失效。
              child_pos.link_child(lextent.get());
              lextent->set_laddr(laddr);
            }
          )->template cast<LogicalChildNode>();
          // 主块未加载也可能有冷影子，需一并登记原长度的退役范围。
          if (pin.has_shadow_val()) {
            cache->retire_absent_extent_addr_by_type(
              t, pin.get_key(), pin.get_shadow_val(),
              original_len, pin.get_extent_type(),
              [laddr, ext](auto &extent) {
                auto lextent = extent.template cast<LogicalChildNode>();
                assert(extent.is_logical());
                assert(!lextent->has_laddr());
                assert(!extent.has_been_invalidated());
                // 用旧逻辑键标识影子占位节点，并将其挂回主节点。
                lextent->set_laddr(laddr);
                extent.set_shadow_extent(true);
                ext->set_shadow(lextent);
              }
            );
          }

        }
      }

      // 启用完整校验时不允许缺席或局部加载的源节点通过。
      if (full_extent_integrity_check) {
        ceph_assert(extent && extent->is_fully_loaded());
        // CRC_NULL shouldn't be possible when full extent
        // integrity checks are enabled.
        assert(extent->calc_crc32c() != CRC_NULL);
      }

      // 可选缓冲为空时，新映射只复用物理位置。
      std::optional<ceph::bufferptr> original_bptr;
      // TODO: preserve the bufferspace if partially loaded
      // 只有完全加载且稳定的原数据才能向各片段提供缓冲。
      if (extent && extent->is_fully_loaded()) {
        SUBDEBUGT(seastore_tm, "extent fully loaded...", t);
        ceph_assert(extent->is_data_stable());
        ceph_assert(extent->get_length() >= original_len);
        // 核对物理位置未变后保留缓冲引用，供后续切片复用。
        ceph_assert(extent->get_paddr() == pin.get_val());
        original_bptr = extent->get_bptr();
      }
      // 命中缓存的主节点在保留可用缓冲后才登记退役。
      if (extent) {
        SUBTRACET(seastore_tm, "retire extent...", t);
        assert(extent->is_seen_by_users());
        cache->retire_extent(t, extent);
        // 有影子地址时同步撤销原来覆盖整块的影子身份。
        if (pin.has_shadow_val()) {
          // 已加载的影子直接退役，未加载则按地址构造占位节点。
          if (auto shadow = extent->get_shadow()) {
            cache->retire_extent(t, shadow);
          } else {
            auto laddr = pin.get_key();
            // 影子占位使用原完整长度，后续再为保留范围分别建映射。
            cache->retire_absent_extent_addr_by_type(
              t, laddr, pin.get_shadow_val(),
              original_len, pin.get_extent_type(),
              [laddr, extent](auto &ext) {
                auto lextent = ext.template cast<LogicalChildNode>();
                assert(ext.is_logical());
                assert(!lextent->has_laddr());
                assert(!ext.has_been_invalidated());
                // 给占位节点设置影子角色，避免把它链接为第二个主节点。
                lextent->set_laddr(laddr);
                ext.set_shadow_extent(true);
                extent->set_shadow(lextent);
              }
            );
          }
        }
      }
      // 逐个构造保留片段，未列入的范围不再建立新映射。
      for (auto &remap : remaps) {
        auto remap_offset = remap.offset;
        auto remap_len = remap.len;
        // 逻辑和物理起点都按同一字节偏移推进。
        auto remap_laddr = (original_laddr + remap_offset).checked_to_laddr();
        auto remap_paddr = pin.get_val().add_offset(remap_offset);
        auto shadow_paddr = P_ADDR_NULL;
        // 影子存在时同步切到相同位置，否则保留空地址标记。
        if (pin.has_shadow_val()) {
          assert(pin.get_shadow_val() != P_ADDR_NULL);
          shadow_paddr = pin.get_shadow_val().add_offset(remap_offset);
        }
        SUBDEBUGT(seastore_tm, "remap direct pin into {}~0x{:x} {} ...",
                  t, remap_laddr, remap_len, remap_paddr);
        // 每片必须非空、小于原块且完全位于原范围内。
        ceph_assert(remap_len < original_len);
        ceph_assert(remap_offset + remap_len <= original_len);
        ceph_assert(remap_len != 0);
        // 偏移和长度都要满足底层块对齐要求。
        ceph_assert(remap_offset % cache->get_block_size() == 0);
        ceph_assert(remap_len % cache->get_block_size() == 0);
        // 在原物理子范围创建新逻辑节点，可复用已经保存的完整缓冲。
        auto remapped_extent = cache->alloc_remapped_extent<T>(
          t,
          remap_laddr,
          remap_paddr,
          remap_offset,
          remap_len,
          original_bptr);
        // 有冷影子的片段必须建立一一对应的冷层子范围。
        if (shadow_paddr != P_ADDR_NULL) {
          SUBTRACET(seastore_tm, "remap shadow {}", t, shadow_paddr);
          // 冷层节点只保留物理范围，不传入主块的内存缓冲。
          auto cold_ext = cache->alloc_remapped_extent<T>(
            t,
            remap_laddr,
            shadow_paddr,
            remap_offset,
            remap_len,
            std::nullopt);
          // 将冷层子块标成影子并挂到当前主片段。
          cold_ext->set_shadow_extent(true);
          auto &lremapped = static_cast<
            LogicalChildNode&>(*remapped_extent);
          auto lcold_ext = cold_ext->template cast<LogicalChildNode>();
          lremapped.set_shadow(lcold_ext);
        }
        // user must initialize the logical extent themselves.
        // 标记用户路径已接触此节点，把节点指针交给树更新使用。
        remapped_extent->set_seen_by_users();
        remap.extent = remapped_extent.get();
      }
    }

    // 以原入口的有效游标一次替换映射，间接入口沿用共享目标。
    auto cursors = co_await lba_manager->remap_mappings(
      t,
      pin.get_effective_cursor_ref(),
      std::vector<remap_entry_t>(remaps.begin(), remaps.end())
    ).handle_error_interruptible(
      // 传递基础错误，其他返回值违反重映射约定。
      remap_pin_iertr::pass_further{},
      crimson::ct_error::assert_all(
	"TransactionManager::remap_pin hit invalid error"
      )
    );

    std::vector<LBAMapping> ret;
    // 间接拆分后各新入口仍指向同一直接条目。
    if (pin.is_indirect()) {
      // 树已修改，先刷新底层游标再与各新入口配对。
      co_await pin.direct_cursor->refresh();
      // 每个新间接游标独立描述一个保留窗口。
      for (auto &cursor : cursors) {
	ret.push_back(
	  LBAMapping::create_indirect(
	    pin.direct_cursor,
	    cursor));
      }
    } else {
      // 直接拆分的返回游标各自承载物理范围，可逐个直接包装。
      for (auto &cursor : cursors) {
	ret.push_back(
	  LBAMapping::create_direct(
	    cursor));
      }
    }
    // 间接入口由一条拆为两条时多出一次共享引用。
    if (remaps.size() > 1 && pin.is_indirect()) {
      assert(pin.direct_cursor->is_viewable());
      // 这里固定增加一次引用，单片裁切不会改变底层计数。
      co_await lba_manager->update_mapping_refcount(
	t, pin.direct_cursor, 1);
    }
    // 所有树修改结束后并行刷新各结果，避免返回旧叶槽。
    co_await trans_intr::parallel_for_each(
      ret,
      [](auto &remapped_mapping) {
	return remapped_mapping.refresh(
	).si_then([&remapped_mapping](auto mapping) {
	  // 用刷新后的视图替换数组中的原条目。
	  remapped_mapping = std::move(mapping);
	});
      });
    SUBDEBUGT(seastore_tm, "remapped {} pins", t, ret.size());
    co_return ret;
  }

  // 删除入口并扣减底层引用，最后一次引用同时触发缓存退役。
  ref_iertr::future<LBAMapping> _remove(
    Transaction &t,
    LBAMapping mapping);

  // 只删除间接入口，调用方负责保证保留底层引用符合后续用途。
  ref_iertr::future<LBAMapping>
  _remove_indirect_mapping_only(
    Transaction &t,
    LBAMapping mapping);

  // 按物理地址提示重写逻辑节点，数据拆分时返回多个新块。
  rewrite_extent_iertr::future<std::vector<CachedExtentRef>>
  rewrite_logical_extent(
    Transaction& t,
    LogicalChildNodeRef extent,
    paddr_t hint);

  // 承接已分派的区间，完成日志外写入、日志回调和流水线收尾。
  submit_transaction_direct_ret do_submit_transaction(
    Transaction &t,
    ExtentPlacementManager::dispatch_result_t dispatch_result,
    std::optional<journal_seq_t> seq_to_trim = std::nullopt);

  // 更新映射沿用逻辑树批量更新的完成类型。
  using update_lba_mappings_ret = LBAManager::update_mappings_ret;
  // 汇集待提交节点并同步逻辑树及物理节点的校验字段。
  update_lba_mappings_ret update_lba_mappings(
    Transaction &t,
    std::vector<CachedExtentRef> &pre_allocated_extents);

  /**
   * pin_to_extent
   *
   * Get extent mapped at pin.
   * partially load buffer from direct_partial_off~partial_len if not present.
   */
  // 缺席读取可能等待设备，失败沿基础事务通道传播。
  using pin_to_extent_iertr = base_iertr;
  // 返回实际加载的类型化直接节点，间接窗口由外层保存。
  template <typename T>
  using pin_to_extent_ret = pin_to_extent_iertr::future<
    TCachedExtentRef<T>>;
  // 对未挂接的用户节点按底层偏移读入数据并建立叶槽关联。
  template <typename T>
  pin_to_extent_ret<T> pin_to_extent(
    Transaction &t,
    LBAMapping pin,
    child_pos_t<LBALeafNode> child_pos,
    extent_len_t direct_partial_off,
    extent_len_t partial_len,
    lextent_init_func_t<T> &&maybe_init) {
    LOG_PREFIX(TransactionManager::pin_to_extent);
    SUBDEBUGT(seastore_tm, "getting absent extent from pin {}, 0x{:x}~0x{:x} ...",
              t, pin, direct_partial_off, partial_len);
    // 只接受用户事务中可见的逻辑节点映射。
    static_assert(is_logical_type(T::TYPE));
    // must be user-oriented required by maybe_init
    assert(is_user_transaction(t.get_src()));
    assert(pin.is_viewable());
    // 以直接节点总长描述缓存范围，间接窗口可能仅覆盖其中一部分。
    auto direct_length = pin.get_intermediate_length();
    // 要求完整校验时从零开始读取整个直接节点。
    if (full_extent_integrity_check) {
      direct_partial_off = 0;
      partial_len = direct_length;
    }

    // are we reading the entire extent?
    bool is_full_extent = (direct_partial_off == 0 &&
                           partial_len == direct_length);
    SUBDEBUGT(seastore_tm, "getting absent extent from pin {}, 0x{:x}~0x{:x} full extent: {}...",
              t, pin, direct_partial_off, partial_len, is_full_extent);

    // 传入物理位置、完整长度和实际读取范围，由缓存创建缺席节点。
    auto ref = co_await cache->get_absent_extent<T>(
      t,
      pin.get_val(),
      direct_length,
      direct_partial_off,
      partial_len,
      // extent_init_func
      seastar::coroutine::lambda(
        // 将底层逻辑键、用户回调和叶槽一起保存在初始化闭包内。
        [laddr=pin.get_intermediate_base(),
        maybe_init=std::move(maybe_init),
        child_pos=std::move(child_pos)] (T &extent) mutable {
          assert(extent.is_logical());
          assert(!extent.has_laddr());
          assert(!extent.has_been_invalidated());
          // 新节点尚无逻辑归属，先挂接再写入直接基址。
          child_pos.link_child(&extent);
          extent.set_laddr(laddr);
          // 执行首次用户初始化后置位，避免下次命中重复初始化。
          maybe_init(extent);
          extent.set_seen_by_users();
      }),
      // 用映射携带的校验值供缓存核对读取内容。
      pin.get_checksum()
    );

    SUBDEBUGT(seastore_tm, "got extent -- {} fully_loaded: {}",
              t, *ref, ref->is_fully_loaded());

    co_return std::move(ref);
  }

  /**
   * cursor_to_extent_by_type
   *
   * Get extent mapped at cursor.
   */
  // 后台动态选择节点类型，统一返回逻辑子节点引用。
  using cursor_to_extent_by_type_ret = pin_to_extent_iertr::future<
    LogicalChildNodeRef>;
  // 按运行时类型加载后台回收需要的缺席节点，不执行用户初始化。
  cursor_to_extent_by_type_ret cursor_to_extent_by_type(
      Transaction &t,
      LBACursorRef cursor,
      child_pos_t<LBALeafNode> child_pos,
      extent_types_t type)
  {
    LOG_PREFIX(TransactionManager::cursor_to_extent_by_type);
    SUBTRACET(seastore_tm, "getting absent extent from cursor {} type {} ...",
              t, *cursor, type);
    // 后台入口要求逻辑类型和直接游标，不能直接使用间接切片。
    assert(is_logical_type(type));
    assert(is_background_transaction(t.get_src()));
    ceph_assert(cursor->is_direct());
    // 保留直接键与完整长度，按物理地址读取整个节点。
    laddr_t direct_key = cursor->get_laddr();
    extent_len_t direct_length = cursor->get_length();
    // 由缓存根据实际类型构造节点，重写前必须得到完整内容。
    auto ref = co_await cache->get_absent_extent_by_type(
      t,
      type,
      cursor->get_paddr(),
      direct_key,
      direct_length,
      // extent_init_func
      seastar::coroutine::lambda(
      // 转移叶槽所有权，回调执行时仍能把新节点挂回原位置。
      [direct_key, child_pos=std::move(child_pos)]
      (CachedExtent &extent) mutable {
        assert(extent.is_logical());
        auto &lextent = static_cast<LogicalChildNode&>(extent);
        assert(!lextent.has_laddr());
        assert(!lextent.has_been_invalidated());
        // 建立叶槽和逻辑键关联，首次用户初始化留给前台读取。
        child_pos.link_child(&lextent);
        lextent.set_laddr(direct_key);
        // No change to extent::seen_by_user because this path is only
        // for background cleaning.
      }
    ),
    // 传入直接条目的校验值供加载时核对。
    cursor->get_checksum());
    SUBDEBUGT(seastore_tm, "got extent -- {} fully_loaded: {}",
              t, *ref, ref->is_fully_loaded());
    // 后台调用者需要整块内容，返回前确认不存在未加载范围。
    assert(ref->is_fully_loaded());
    co_return ref->template cast<LogicalChildNode>();
  }

  // 依据数据最终所在位置选择校验策略。
  bool get_checksum_needed(paddr_t paddr) {
    // 记录内相对地址还没有独立设备位置，使用日志后端策略。
    if (paddr.is_record_relative()) {
      return journal->is_checksum_needed();
    }
    // 其他地址由放置层判断对应设备是否需要校验。
    return epm->get_checksum_needed(paddr);
  }

  friend class ::transaction_manager_test_t;
  friend class ::object_data_handler_test_t;
public:
  // Testing interfaces
  auto get_epm() {
    return epm.get();
  }

  auto get_lba_manager() {
    return lba_manager.get();
  }

  auto get_backref_manager() {
    return backref_manager.get();
  }

  auto get_cache() {
    return cache.get();
  }
  auto get_journal() {
    return journal.get();
  }
};
// 分片独占事务管理器，后台回调仅借用它。
using TransactionManagerRef = std::unique_ptr<TransactionManager>;

// 按主设备、缓存组和数据组装配分片级事务管理器及日志后端。
TransactionManagerRef make_transaction_manager(
    Device *primary_device,
    const std::vector<Device*> &cache_devices,
    const std::vector<Device*> &data_devices,
    shard_stats_t& shard_stats,
    store_index_t store_index,
    bool is_test);
}
