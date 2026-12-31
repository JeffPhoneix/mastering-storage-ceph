// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/extent_pinboard.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_manager.h"

#include <boost/unordered/unordered_flat_map.hpp>

SET_SUBSYS(seastore_cache);

namespace crimson::os::seastore {

/**
 * ExtentQueue
 *
 * A fixed-capacity queue for storing extents in memory. The implementation
 * holds references to stored extents(increasing their refcount) to prevent
 * release even when no transactions hold them. This queue serves as the
 * underlying implementation for ExtentPinboard.
 */
// 常驻队列用强引用保留干净区间，队首最先淘汰，队尾接纳新项。
class ExtentQueue {
  // max size (bytes)
  // 容量限制按缓冲覆盖的字节数计算。
  const std::size_t capacity = 0;

  // current size (bytes)
  // 累计当前队列中各区间已加载的字节数。
  std::size_t current_size = 0;

  counter_by_extent_t<cache_size_stats_t> sizes_by_ext;
  cache_io_stats_t overall_io;
  counter_by_src_t<counter_by_extent_t<cache_io_stats_t> >
    trans_io_by_src_ext;

  mutable cache_io_stats_t last_overall_io;
  mutable counter_by_src_t<counter_by_extent_t<cache_io_stats_t> >
    last_trans_io_by_src_ext;

  // 链表使用区间的主钩子，引用计数须由入队和出队显式配对。
  CachedExtent::primary_ref_list list;

  // 统一执行摘链、扣减字节和释放引用，来源为空时不归入具体事务。
  void do_remove_from_list(
    CachedExtent &extent,
    const Transaction::src_t* p_src) {
    // 只有挂在本队列中的稳定干净版才能在此移除。
    assert(extent.is_stable_clean());
    assert(extent.is_linked_to_list());
    assert(list.size() > 0);
    // 退出时按当前覆盖量结算，包含入队后新增的局部缓冲。
    auto extent_loaded_length = extent.get_loaded_length();
    assert(current_size >= extent_loaded_length);

    // 先解除侵入式链接，再归还该项占用的容量。
    list.erase(list.s_iterator_to(extent));
    current_size -= extent_loaded_length;
    get_by_ext(sizes_by_ext, extent.get_type()).account_out(extent_loaded_length);
    overall_io.out_sizes.account_in(extent_loaded_length);
    if (p_src) {
      get_by_ext(
        get_by_src(trans_io_by_src_ext, *p_src),
        extent.get_type()
      ).out_sizes.account_in(extent_loaded_length);
    }
    // 最后释放队列引用，此后若无其他持有者对象即可析构。
    intrusive_ptr_release(&extent);
  }

  // 按队首顺序淘汰至容量内，并把被淘汰对象交给上层策略。
  std::list<CachedExtentRef> trim_to_capacity(
    const Transaction::src_t* p_src) {
    std::list<CachedExtentRef> ret;
    // 一个大区间可能挤出多项，等于容量时无需再删。
    while (current_size > capacity) {
      // 先取得强引用，避免下一步释放队列引用后无法检查迁移条件。
      ret.push_back(&list.front());
      // 每轮移除最旧的一项并更新剩余占用。
      do_remove_from_list(list.front(), p_src);
    }
    return ret;
  }

public:
  // 构造时固定该队列独享的字节预算。
  explicit ExtentQueue(std::size_t capacity) : capacity(capacity) {}

  // 返回常驻缓冲允许占用的字节上限。
  std::size_t get_capacity_bytes() const {
    return capacity;
  }

  // 返回实际已计入的缓冲字节，未读部分不占预算。
  std::size_t get_current_size_bytes() const {
    return current_size;
  }

  // 链表节点数包含已触碰但尚未分配缓冲的区间。
  std::size_t get_current_num_extents() const {
    return list.size();
  }

  void get_stats(
    std::string_view queue_name,
    cache_stats_t &stats,
    bool report_detail,
    double seconds) const ;

  // 主动撤销驻留时直接释放队列引用，不经过容量淘汰流程。
  void remove(CachedExtent &extent) {
    assert(extent.is_linked_to_list());

    // 此处没有触发淘汰的访问来源。
    do_remove_from_list(extent, nullptr);
  }

  // 将未挂链的干净区间放到队尾，并返回本次挤出的区间。
  std::list<CachedExtentRef> add_to_top(
    CachedExtent &extent,
    const Transaction::src_t* p_src) {
    // 先检查版本和主钩子，防止同时占用脏链或迁移队列。
    assert(extent.is_stable_clean());
    assert(!extent.is_linked_to_list());

    // absent, add to top (back)
    // 触碰可能早于设备读取，首次加入时只计已经分配的缓冲。
    auto extent_loaded_length = extent.get_loaded_length();
    // 尚未加载时仍需挂链，字节留给后续扩容路径补记。
    if (extent_loaded_length > 0) {
      current_size += extent_loaded_length;
      overall_io.in_sizes.account_in(extent_loaded_length);
      if (p_src) {
        get_by_ext(
          get_by_src(trans_io_by_src_ext, *p_src),
          extent.get_type()
        ).in_sizes.account_in(extent_loaded_length);
      }
    } // else: the extent isn't loaded upon touch_extent()/on_cache(),
      //       account the io later in increase_cached_size() upon read_extent()
    get_by_ext(sizes_by_ext, extent.get_type()).account_in(extent_loaded_length);
    // 在链表接管前增加一次引用，让事务结束后区间仍能驻留。
    intrusive_ptr_add_ref(&extent);
    // 新项放到最晚淘汰的一端。
    list.push_back(extent);
    // 新项也可能超过整个预算，裁剪结果交给具体缓存算法。
    return trim_to_capacity(p_src);
  }

  // 命中时把原节点移到队尾，保持引用计数和容量不变。
  void move_to_top(
    CachedExtent &extent,
    const Transaction::src_t* p_src) {
    // 仅已驻留的稳定干净版允许就地重排。
    assert(extent.is_stable_clean());
    assert(extent.is_linked_to_list());

    // present, move to top (back)
    assert(list.size() > 0);
    assert(current_size >= extent.get_loaded_length());
    // 同一主钩子须先从原位置摘下才能再次插入。
    list.erase(list.s_iterator_to(extent));
    list.push_back(extent);
  }

  // 补读只增加字节占用，已有节点不重复入队。
  std::list<CachedExtentRef> increase_cached_size(
    CachedExtent &extent,
    extent_len_t increased_length,
    const Transaction::src_t* p_src) {
    // 只有仍挂在常驻队列的稳定干净版才在这里补记容量。
    assert(extent.is_data_stable());
    assert(extent.is_linked_to_list());
    assert(extent.is_stable_clean());

    // present, increase size
    assert(list.size() > 0);
    // 调用者传入新旧覆盖量之差，不能再累加整块长度。
    current_size += increased_length;
    get_by_ext(sizes_by_ext, extent.get_type()).account_parital_in(increased_length);
    overall_io.in_sizes.account_in(increased_length);
    if (p_src) {
      get_by_ext(
        get_by_src(trans_io_by_src_ext, *p_src),
        extent.get_type()
      ).in_sizes.account_in(increased_length);
    }

    // 新增缓冲可能使队列超限，即使没有新节点也要裁剪。
    return trim_to_capacity(p_src);
  }

  // 关闭时释放全部常驻引用，不再派生迁移任务。
  void clear() {
    LOG_PREFIX(ExtentQueue::clear);
    // 逐个走统一移除路径，以便扣减实际占用。
    for (auto iter = list.begin(); iter != list.end();) {
      SUBDEBUG(seastore_cache, "clearing {}", *iter);
      // 摘链可能释放最后的引用，先推进迭代器再移除当前项。
      do_remove_from_list(*(iter++), nullptr);
    }
  }

  // 析构时也释放仍由队列持有的区间。
  ~ExtentQueue() {
    clear();
  }
};

void ExtentQueue::get_stats(
  std::string_view queue_name,
  cache_stats_t &stats,
  bool report_detail,
  double seconds) const
{
  LOG_PREFIX(ExtentQueue::get_stats);

  stats.pinboard_sizes = cache_size_stats_t{current_size, list.size()};
  stats.pinboard_io = overall_io;
  stats.pinboard_io.minus(last_overall_io);

  if (report_detail && seconds != 0) {
    counter_by_src_t<counter_by_extent_t<cache_io_stats_t> >
      _trans_io_by_src_ext = trans_io_by_src_ext;
    counter_by_src_t<cache_io_stats_t> trans_io_by_src;
    cache_io_stats_t trans_io;
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      const auto& last_io_by_ext = get_by_src(last_trans_io_by_src_ext, src);
      auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        auto& extent_io = get_by_ext(io_by_ext, ext);
        const auto& last_extent_io = get_by_ext(last_io_by_ext, ext);
        extent_io.minus(last_extent_io);
        trans_io_per_src.add(extent_io);
      }
      trans_io.add(trans_io_per_src);
    }
    cache_io_stats_t other_io = stats.pinboard_io;
    other_io.minus(trans_io);

    std::ostringstream oss;
    oss << "\n" << queue_name << " total" << stats.pinboard_sizes;
    cache_size_stats_t data_sizes;
    cache_size_stats_t mdat_sizes;
    cache_size_stats_t phys_sizes;
    for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
      auto ext = static_cast<extent_types_t>(_ext);
      const auto& extent_sizes = get_by_ext(sizes_by_ext, ext);
      if (is_data_type(ext)) {
        data_sizes.add(extent_sizes);
      } else if (is_logical_metadata_type(ext)) {
        mdat_sizes.add(extent_sizes);
      } else if (is_physical_type(ext)) {
        phys_sizes.add(extent_sizes);
      }
    }
    oss << "\n  data" << data_sizes
        << "\n  mdat" << mdat_sizes
        << "\n  phys" << phys_sizes;

    oss << "\n" << queue_name << " io: trans-"
        << cache_io_stats_printer_t{seconds, trans_io}
        << "; other-"
        << cache_io_stats_printer_t{seconds, other_io};
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      const auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      if (trans_io_per_src.is_empty()) {
        continue;
      }
      cache_io_stats_t data_io;
      cache_io_stats_t mdat_io;
      cache_io_stats_t phys_io;
      const auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        const auto extent_io = get_by_ext(io_by_ext, ext);
        if (is_data_type(ext)) {
          data_io.add(extent_io);
        } else if (is_logical_metadata_type(ext)) {
          mdat_io.add(extent_io);
        } else if (is_physical_type(ext)) {
          phys_io.add(extent_io);
        }
      }
      oss << "\n  " << src << ": "
          << cache_io_stats_printer_t{seconds, trans_io_per_src}
          << "\n    data: "
          << cache_io_stats_printer_t{seconds, data_io}
          << "\n    mdat: "
          << cache_io_stats_printer_t{seconds, mdat_io}
          << "\n    phys: "
          << cache_io_stats_printer_t{seconds, phys_io};
    }

    INFO("{}", oss.str());

    last_trans_io_by_src_ext = trans_io_by_src_ext;
  }

  last_overall_io = overall_io;
}

// 收集从内存队列淘汰的冷设备区间，交给后台事务迁往热层。
class ExtentPromoter {
public:
  // 候选容量与常驻缓存预算独立，设备归属由放置管理器判断。
  ExtentPromoter(
    size_t promotion_size,
    ExtentPlacementManager &epm)
    : promotion_size(promotion_size),
      epm(epm),
      test_workload(crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress"))
  {}

  // 销毁时撤销尚未移交给后台事务的候选引用。
  ~ExtentPromoter() {
    clear();
  }

  // 只有安装区间事务回调后才能执行迁移。
  bool enabled() const {
    return ecb != nullptr;
  }

  // 先判断迁移是否启用，再按物理地址的设备编号筛选冷层数据。
  bool should_promote_extent(const CachedExtent &extent) {
    return enabled() && epm.is_cold_device(extent.get_paddr().get_device_id());
  }

  // 后台预留空间时按完整区间长度汇总本批需求。
  size_t get_promotion_size() const {
    if (unlikely(test_workload)) {
      return current_contents >= promotion_size
        ? current_contents
        : promotion_size;
    } else {
      // 常规路径返回当前候选的实际总字节数。
      return current_contents;
    }
  }

  // 登记负责唤醒迁移循环的后台监听器。
  void set_background_callback(BackgroundListener *l) {
    listener = l;
  }

  // 借用事务管理接口创建迁移事务、重写区间并提交。
  void set_extent_callback(ExtentCallbackInterface *cb) {
    ecb = cb;
  }

  // 常规路径要求回调可用且候选字节数达到门槛。
  bool should_run_promote() const {
    return enabled() &&
      (current_contents >= promotion_size
       || test_workload);
  }

  std::size_t get_promoted_size() const {
    return promoted_size;
  }

  std::size_t get_promoted_count() const {
    return promoted_count;
  }

  // 将已从常驻队列摘下的干净区间转入待迁移队列。
  void add_extent(CachedExtent &extent) {
    // 主链表钩子不能仍被原队列占用。
    assert(!extent.is_linked_to_list());
    assert(extent.is_stable_clean());
    // 标记为尚可撤回的候选，再把节点接到队尾。
    extent.set_pin_state(extent_pin_state_t::PendingPromote);
    list.push_back(extent);
    // 即使只读过一部分，迁移也按完整区间字节数预留空间。
    current_contents += extent.get_length();
    // 接手淘汰清单持有的对象，确保清单释放后候选仍有效。
    intrusive_ptr_add_ref(&extent);
    // 超过上限时按先进先出撤销候选，裁剪后可能又低于触发门槛。
    while (current_contents > promotion_size) {
      // 被挤出的候选恢复普通状态，过大的单项也可能被移除。
      remove_extent(list.front(), extent_pin_state_t::Fresh);
    }
    // 用裁剪后的总量判断是否需要通知后台。
    if (should_run_promote()) {
      assert(listener);
      // 这里只请求唤醒，后台取得主层空间预留后才会真正迁移。
      listener->maybe_wake_promote();
    }
  }

  // 从候选队列转出，目标状态由撤销、重新驻留或开始迁移的调用方指定。
  void remove_extent(CachedExtent &extent, extent_pin_state_t new_state) {
    assert(extent.is_linked_to_list());
    // 只有尚未交给后台事务的候选才能从此链摘除。
    assert(extent.get_pin_state() == extent_pin_state_t::PendingPromote);
    assert(current_contents >= extent.get_length());
    // 先设置下一阶段状态，再解除候选链表链接。
    extent.set_pin_state(new_state);
    list.erase(list.s_iterator_to(extent));
    // 按入队时的整块长度退还候选额度。
    current_contents -= extent.get_length();
    // 如需继续使用该实例，调用方必须已经持有其他引用。
    intrusive_ptr_release(&extent);
  }

  // 放弃尚未启动的候选，不触碰已在事务中的批次。
  void clear() {
    // 先保存下一位置，再释放当前候选引用并恢复初始状态。
    for (auto iter = list.begin(); iter != list.end();) {
      remove_extent(*(iter++), extent_pin_state_t::Fresh);
    }
  }

  // 将迁移和提交过程中的错误交回外层写事务包装器。
  using run_promote_ret = base_iertr::future<>;
  // 在同一事务内依次处理仍有效的迁移项，最后统一提交。
  run_promote_ret run_promote(
    Transaction &t,
    std::list<CachedExtentRef> &promoting_extents)
  {
    LOG_PREFIX(ExtentPromoter::run_promote);
    // 只累计本轮实际交给迁移回调的完整区间字节数。
    std::size_t promote_size = 0;
    DEBUGT("start promote", t);
    if (unlikely(test_workload &&
                 current_contents < promotion_size &&
                 // if promoting_extents is not empty, it means the last
                 // round of promotion was not a test workload and was
                 // interrupted, so this round shouldn't be a test workload
                 // too.
                 promoting_extents.empty())) {
      auto id = epm.get_cold_device_id();
      paddr_t start = P_ADDR_NULL;
      if (device_id_to_paddr_type(id) == paddr_types_t::SEGMENT) {
	start = paddr_t::make_seg_paddr(id, 0, 0);
      } else {
	start = paddr_t::make_blk_paddr(id, 0);
      }
      co_await ecb->promote_extents_from_disk(t, start);
    } else {
      // 先复制强引用形成快照，避免遍历侵入式链表时同时摘链。
      std::list<CachedExtentRef> extents;
      // 逐个确认候选仍为待迁移的稳定干净版。
      for (auto &extent : list) {
        DEBUGT("promote {} to the hot tier", t, extent);
        ceph_assert(extent.is_stable_clean());
        ceph_assert(extent.get_pin_state() == extent_pin_state_t::PendingPromote);
        // 快照接住引用，下一轮摘链不会销毁对象。
        extents.emplace_back(&extent);
      }
      // 遍历快照而非原链表，把候选所有权交给本批操作。
      for (auto &extent : extents) {
        // 进入迁移中状态后，普通触碰不能再把该项拉回驻留队列。
        remove_extent(*extent, extent_pin_state_t::Promoting);
      }
      // 外层批次持有强引用，跨过后续各次异步等待。
      promoting_extents.insert(
        promoting_extents.end(),
        extents.begin(),
        extents.end());
      // 逐项串行迁移，上一项等待期间后面的区间可能已失效。
      for (auto it = promoting_extents.begin();
           it != promoting_extents.end();) {
        auto &extent = *it;
        // 已失效的来源不再重写，也不计入成功批次。
        if (!extent->is_valid()) {
          // 删除时取得后继，本轮不能再次递增迭代器。
          it = promoting_extents.erase(it);
          continue;
        }
        // 按完整数据量统计，局部加载的对象由事务管理器补读。
        promote_size += extent->get_length();
        // 先等现有读写完成，等待过程纳入事务中断机制。
        co_await trans_intr::make_interruptible(extent->wait_io());
        // 回调补齐局部数据并安排热层重写和映射变更，此时尚未提交。
        // 持有分片写入许可时若分配失败，事务管理器会终止，避免等待同样需要许可的后台任务。
        co_await ecb->promote_extent(t, extent);
        it++;
      }
    }
    // existing extents in lru will be retired after transaction submitted
    // 所有区间处理完才提交，等待日志与缓存提交路径返回。
    co_await ecb->submit_transaction_direct(t);
    // 只有提交成功才累计本批有效区间数和字节数。
    promoted_count += promoting_extents.size();
    promoted_size += promote_size;
    DEBUGT("finish promoting {} {}B extents",
      t, promoting_extents.size(), promote_size);
    co_return;
  }

  // 后台预留成功后发起一次迁移，返回的异步结果覆盖整个提交过程。
  seastar::future<> promote() {
    // 必须先有可创建事务和处理区间的回调。
    assert(enabled());
    // 批次由外层协程持有，直到异步事务退出才释放引用。
    std::list<CachedExtentRef> promoting_extents;
    // 写事务只执行一次，逃逸到这一层的重试错误会触发断言。
    co_await run_writer_once([this, &promoting_extents] {
      // 先取得分片独占写入许可，再创建迁移事务，直到异步事务退出才归还许可。
      return ecb->with_transaction_intr(
        // 使用迁移来源并禁止逻辑区间因后台补读重新进入缓存队列。
        Transaction::src_t::PROMOTE,
	"promote", cache_hint_t::get_nocache(),
        [this, &promoting_extents](auto &t) {
	  // 将批次引用传入本次事务，外层等待其返回后再退出。
	  return run_promote(t, promoting_extents);
	});
    // 其余未处理错误由断言收尾，此处没有重新入队逻辑。
    }).handle_error(crimson::ct_error::assert_all("error occupied during promotion"));
  }

private:
  // 按完整区间字节计的候选上限，同时用作常规迁移触发门槛。
  const size_t promotion_size = 0;
  // 借用放置管理器识别物理地址所在的设备层级。
  ExtentPlacementManager &epm;
  // 空指针表示尚未启用迁移事务。
  ExtentCallbackInterface *ecb = nullptr;
  // 借用后台监听器，满足触发条件后通知其尝试预留空间。
  BackgroundListener *listener = nullptr;
  // 候选使用与常驻队列相同的钩子，移交时必须先摘链。
  CachedExtent::primary_ref_list list;
  // 当前尚未移交的整块字节总数，摘链即扣减。
  size_t current_contents = 0;

  // 累计成功提交批次中的有效区间数。
  size_t promoted_count = 0;
  // 累计成功批次迁移的完整字节数。
  size_t promoted_size = 0;
  bool test_workload = false;
};

// 单队列策略按最近访问顺序保留干净区间。
class ExtentPinboardLRU : public ExtentPinboard {
  // 常驻队列按已加载字节计费。
  ExtentQueue lru;
  // 候选队列独立持有符合冷层迁移条件的淘汰项。
  ExtentPromoter promoter;
  seastar::metrics::metric_group metrics;

  // hit and miss indicates if an extent is linked when touching it
  uint64_t hit = 0;
  uint64_t miss = 0;

public:
  // 将常驻容量与迁移批量分别交给两个队列管理。
  ExtentPinboardLRU(std::size_t capacity, size_t promotion_size, ExtentPlacementManager &epm)
      : lru(capacity), promoter(promotion_size, epm) {
    LOG_PREFIX(ExtentPinboardLRU::ExtentPinboardLRU);
    INFO("created, lru_capacity=0x{:x}B, promotion_size=0x{:x}B",
	 capacity, promotion_size);
  }

  // 仅返回普通驻留队列的容量上限。
  std::size_t get_capacity_bytes() const {
    return lru.get_capacity_bytes();
  }

  // 迁移候选的整块预算不计入常驻缓冲用量。
  std::size_t get_current_size_bytes() const final {
    return lru.get_current_size_bytes();
  }

  // 只统计仍在普通队列中的节点。
  std::size_t get_current_num_extents() const final {
    return lru.get_current_num_extents();
  }

  void register_metrics(store_index_t store_index) final {
    namespace sm = seastar::metrics;
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "lru_size_bytes",
          [this] {
            return get_current_size_bytes();
          },
          sm::description("total bytes pinned by the lru"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "lru_num_extents",
          [this] {
            return get_current_num_extents();
          },
          sm::description("total extents pinned by the lru"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "lru_hit", hit,
          sm::description("total count of the extents that are linked to lru when touching them"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "lru_miss", miss,
          sm::description("total count of the extents that are not linked to lru when touching them"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
    if (promoter.enabled()) {
      metrics.add_group(
	"cache",
	{
	  sm::make_counter(
	    "promoted_size",
	    [this] {
	      return promoter.get_promoted_size();
	    },
	    sm::description("total bytes promoted by the lru"),
            {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	  sm::make_counter(
	    "promoted_count",
	    [this] {
	      return promoter.get_promoted_count();
	    },
	    sm::description("total extents promoted by the lru"),
            {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	});
    }
  }

  void get_stats(
    cache_stats_t &stats,
    bool report_detail,
    double seconds) const final {
    lru.get_stats("LRU", stats, report_detail, seconds);
  }

  // 结合挂链情况与状态区分普通驻留和待迁移。
  void remove(CachedExtent &extent) final {
    auto s = extent.get_pin_state();
    // 同一个主钩子可能属于两条队列中的任意一条。
    if (extent.is_linked_to_list()) {
      // 普通 LRU 中的驻留节点也使用初始状态。
      if (s == extent_pin_state_t::Fresh) {
	// 主动移除无需再筛选迁移候选。
	lru.remove(extent);
      } else {
	// 仍在候选队列时撤回迁移并归还候选额度。
	promoter.remove_extent(extent, extent_pin_state_t::Fresh);
      }
    } else {
      // 未挂链的实例可能已经由后台事务接手。
      ceph_assert(s == extent_pin_state_t::Fresh ||
                  s == extent_pin_state_t::Promoting);
    }
  }

  // 新增常驻项后检查本次淘汰结果，按设备归属挑选迁移候选。
  void add_to_top(
    CachedExtent &extent,
    const Transaction::src_t* p_src) {
    // 入队时先满足常驻字节上限，返回清单暂时保活被移出的对象。
    auto trimmed = lru.add_to_top(extent, p_src);
    // 没有事务回调时清单离开作用域即可释放引用。
    if (promoter.enabled()) {
      // 遍历所有被挤出的区间，单次加入可能导致多项淘汰。
      for (auto &extent : trimmed) {
	// 只有冷设备上的项需要跨层迁移。
	if (promoter.should_promote_extent(*extent)) {
	  // 由候选链表接手引用并检查唤醒条件。
	  promoter.add_extent(*extent);
	}
      }
    }
  }

  // 普通 LRU 只考虑访问顺序，不用本次读取范围判断顺序访问。
  void move_to_top(
    CachedExtent &extent,
    const Transaction::src_t* p_src,
    extent_len_t /*load_start*/,
    extent_len_t /*load_length*/) final {
    // 迁移已开始时不再挂链或改变批次归属。
    if (auto s = extent.get_pin_state();
        s == extent_pin_state_t::Promoting) {
      assert(!extent.is_linked_to_list());
    // 已挂链表示命中常驻项或尚可撤回的迁移候选。
    } else if (extent.is_linked_to_list()) {
      assert(s <= extent_pin_state_t::PendingPromote);
      // 普通命中仅重排节点，不重复计算容量。
      if (s == extent_pin_state_t::Fresh) {
	lru.move_to_top(extent, p_src);
      } else {
	// 再次访问尚未迁移的候选，先撤销候选引用和额度。
	promoter.remove_extent(extent, extent_pin_state_t::Fresh);
	// 重新进入常驻队列时也可能挤出其他冷设备区间。
	add_to_top(extent, p_src);
      }
      hit++;
    } else {
      // 未挂链的普通区间首次参与本轮驻留。
      add_to_top(extent, p_src);
      miss++;
    }
  }

  // 将补读字节归入仍在普通队列中的区间。
  void increase_cached_size(
    CachedExtent &extent,
    extent_len_t increased_length,
    const Transaction::src_t* p_src) final {
    // 单看初始状态无法区分未入队和已经驻留。
    if (extent.is_linked_to_list() &&
	extent.get_pin_state() == extent_pin_state_t::Fresh) {
      // 此处不接收裁剪清单，因此扩容淘汰项不会再转入迁移队列。
      lru.increase_cached_size(extent, increased_length, p_src);
    } else {
      // promoter take the complete extent size for content size calculation
      // 待迁移项已按整块计费，未挂链项也无需补记常驻容量。
      assert(extent.get_pin_state() <= extent_pin_state_t::Promoting);
    }
  }

  // 关闭时分别释放常驻引用和待迁移引用。
  void clear() final {
    lru.clear();
    // 候选清空时恢复初始状态并退还整块额度。
    promoter.clear();
  }

  // 把后台唤醒接口转交给候选队列。
  void set_background_callback(BackgroundListener *listener) final {
    promoter.set_background_callback(listener);
  }

  // 通过事务回调启用冷设备区间迁移。
  void set_extent_callback(ExtentCallbackInterface *cb) final {
    promoter.set_extent_callback(cb);
  }

  // 返回后台申请主层空间所需的候选字节数。
  std::size_t get_promotion_size() const final {
    return promoter.get_promotion_size();
  }

  // 由候选队列检查启用条件和批量门槛。
  bool should_promote() const final {
    return promoter.should_run_promote();
  }

  // 把整批提交的异步结果直接交回后台循环。
  seastar::future<> promote() final {
    return promoter.promote();
  }

  // 策略销毁时统一清理两个队列。
  ~ExtentPinboardLRU() {
    clear();
  }
};

// For A1_out queue(warm_out in ExtentPinboardTwoQ) in 2q algorithm
// 保存近期淘汰的逻辑地址和访问边界，不持有区间数据。
class IndexedFifoQueue {
public:
  // 历史窗口按淘汰时的覆盖字节量限额。
  explicit IndexedFifoQueue(std::size_t capacity)
      : capacity(capacity), current_size(0) {
    // 按每项 4 KiB 预估哈希表容量，实际淘汰仍按字节计。
    index.reserve(capacity >> 12);
  }

  // 销毁时同步清除顺序记录和地址索引。
  ~IndexedFifoQueue() {
    clear();
  }

  // 根据历史是否命中及读起点是否衔接来选择下一条队列。
  enum class AccessMode {
    // 窗口内找不到该逻辑地址。
    Missing,
    // 新访问正好从上次结束处继续，按顺序读对待。
    ContinueFromLastEnd,
    // 有历史但访问不连续，可据此进入热队列。
    Again
  };

  // 查询并消费一条历史，避免后续访问重复使用同一淘汰记录。
  AccessMode accessed_recently(laddr_t laddr, extent_len_t load_start) {
    // 用逻辑地址匹配，物理搬迁不参与比较。
    auto iter = index.find(laddr);
    // 没有记录时无法据此认定为重复访问。
    if (iter == index.end()) {
      return AccessMode::Missing;
    }
    // Current read start offset is same as the last access end offset,
    // we treat this access as sequential read.
    // 读取淘汰前最后一次触碰的排他结束偏移。
    auto &last_end = iter->second->last_access_end;
    assert(last_end != 0);
    // 只有两个偏移恰好相等才算续读，重叠访问也归为再次访问。
    auto ret = last_end == load_start
	? AccessMode::ContinueFromLastEnd
	: AccessMode::Again;
    // 两类命中都立即移除旧记录，下次淘汰才能登记新边界。
    remove(iter);
    return ret;
  }

  // 将新淘汰的非空逻辑区间追加到历史窗口。
  void add(laddr_t laddr,
	   extent_len_t loaded_length,
	   extent_len_t access_end) {
    // 逻辑地址必须已绑定，长度和访问结束位置都不能为零。
    assert(laddr != L_ADDR_NULL);
    assert(loaded_length != 0);
    assert(access_end != 0);
    // 同一逻辑地址上次留下的记录应已在再访问时消费。
    assert(!index.contains(laddr));
    // 将队尾新节点的迭代器存入哈希表，便于命中时直接删除。
    index[laddr] = queue.emplace(
      queue.end(), laddr, loaded_length, access_end);
    // 按当时已加载的字节更新窗口权重。
    current_size += loaded_length;
    // 超出窗口预算时优先遗忘最早的淘汰记录。
    trim_to(capacity);
  }

  // 返回仍可按逻辑地址查询的历史项数量。
  std::size_t get_tracked_num_extents() const {
    return index.size();
  }

  // 返回历史所代表的字节数，不代表元数据自身的内存开销。
  std::size_t get_tracked_size_bytes() const {
    return current_size;
  }

  // 利用每条记录权重为正的约束，将窗口裁剪到空。
  void clear() {
    trim_to(0);
  }

private:
  // 每条历史只保留识别再次访问与计算容量所需的信息。
  struct entry_t {
    // 在入队时固定历史快照，之后无需访问原对象。
    entry_t(laddr_t laddr,
	    extent_len_t loaded_length,
	    extent_len_t access_end)
	: laddr(laddr),
	  loaded_length(loaded_length),
	  last_access_end(access_end) {}

    // 后续读用来查询该条历史的逻辑起点。
    laddr_t laddr;
    // 淘汰时的缓冲覆盖字节数，决定这条记录的窗口权重。
    extent_len_t loaded_length;
    // 上次访问结束后的第一个字节偏移，用于识别续读。
    extent_len_t last_access_end;
  };

  // 链表维持淘汰先后顺序，中间删除不影响其他节点的迭代器。
  using entry_queue_t = std::list<entry_t>;
  // 通过逻辑起点直接定位对应历史节点。
  using entry_index_t = boost::unordered_flat_map<
    laddr_t, entry_queue_t::iterator>;

  // 访问命中和容量裁剪共用同一删除过程。
  void remove(entry_index_t::iterator iter) {
    // 必须同时找到地址索引项及其对应的有效链表节点。
    assert(iter != index.end());
    assert(iter->second != queue.end());
    assert(current_size >= iter->second->loaded_length);
    // 先扣除权重，删除节点后将无法再读取该长度。
    current_size -= iter->second->loaded_length;
    // 先根据迭代器摘除历史，再删除保存该迭代器的索引项。
    queue.erase(iter->second);
    index.erase(iter);
  }

  // 按历史权重裁剪到指定字节数，目标为零时彻底清空。
  void trim_to(std::size_t target) {
    // 只要还超限就从最早加入的记录开始逐项删除。
    while (current_size > target) {
      assert(!queue.empty());
      // 每条历史应恰有一个可反查的索引项。
      assert(queue.size() == index.size());
      // 用队首逻辑地址定位索引，统一更新两种容器和总权重。
      remove(index.find(queue.front().laddr));
    }
    // 零预算下不应残留任何无权重的记录。
    if (target == 0) {
      assert(current_size == 0);
      assert(queue.empty());
      assert(index.empty());
    }
  }

  // 窗口允许代表的最大字节数。
  const std::size_t capacity;
  // 所有仍保留的历史项权重之和。
  std::size_t current_size;
  // 队首始终是下一条因容量不足而被遗忘的记录。
  entry_queue_t queue;
  // 哈希表与顺序队列保持一一对应。
  entry_index_t index;
};

// 将首次访问和反复访问分开管理，借助淘汰历史识别顺序读。
class ExtentPinboardTwoQ : public ExtentPinboard {
public:
  // 两个驻留队列、历史窗口与迁移候选分别使用各自的容量。
  ExtentPinboardTwoQ(
    std::size_t warm_in_capacity,
    std::size_t warm_out_capacity,
    std::size_t hot_capacity,
    std::size_t promotion_size,
    ExtentPlacementManager &epm)
      : warm_in(warm_in_capacity),
	warm_out(warm_out_capacity),
	hot(hot_capacity),
	promoter(promotion_size, epm),
        test_workload(crimson::common::get_conf<bool>(
          "seastore_lbc_test_stress")),
        TwoQ_promote_probability(crimson::common::get_conf<double>(
          "seastore_lbc_test_2q_promote_probability"))
  {
    LOG_PREFIX(ExtentPinboardTwoQ::ExtentPinboardTwoQ);
    INFO("created, warm_in_capacity=0x{:x}B, warm_out_capacity=0x{:x}B, "
	 "hot_capacity=0x{:x}B, promotion_size=0x{:x}B",
	 warm_in_capacity, warm_out_capacity, hot_capacity, promotion_size);
  }

  // 常驻预算只由新项队列和热队列组成。
  std::size_t get_capacity_bytes() const {
    return warm_in.get_capacity_bytes() + hot.get_capacity_bytes();
  }

  // 汇总两条驻留队列实际覆盖的字节，不重复计入淘汰历史。
  std::size_t get_current_size_bytes() const final {
    return warm_in.get_current_size_bytes() + hot.get_current_size_bytes();
  }

  // 只计算实际驻留的节点，不计历史记录或迁移候选。
  std::size_t get_current_num_extents() const final {
    return warm_in.get_current_num_extents() + hot.get_current_num_extents();
  }

  void register_metrics(store_index_t store_index) final;

  void get_stats(
    cache_stats_t &stats,
    bool report_detail,
    double seconds) const final;

  // 根据驻留阶段找到主钩子所属的队列并撤销对应引用。
  void remove(CachedExtent &extent) final {
    auto s = extent.get_pin_state();
    // 挂链时必须恰好属于新项、迁移候选或热队列之一。
    if (extent.is_linked_to_list()) {
      // 主动撤销新项时无需留下容量淘汰历史。
      if (s == extent_pin_state_t::WarmIn) {
	warm_in.remove(extent);
      // 尚未移交的迁移候选可直接撤回。
      } else if (s == extent_pin_state_t::PendingPromote) {
	promoter.remove_extent(extent, extent_pin_state_t::Fresh);
      } else {
	// 排除前两种情况后只能从热队列摘除。
	ceph_assert(s == extent_pin_state_t::Hot);
	hot.remove(extent);
      }
      // 恢复为未归队状态，后续触碰可重新选择队列。
      extent.set_pin_state(extent_pin_state_t::Fresh);
    } else {
      // 已经开始迁移的区间由在途批次持有，不在上述链表里。
      ceph_assert(s == extent_pin_state_t::Fresh ||
                  s == extent_pin_state_t::Promoting);
    }
  }

  // 在读入前依据当前队列和历史访问边界决定本次驻留位置。
  void move_to_top(
    CachedExtent &extent,
    const Transaction::src_t* p_src,
    extent_len_t load_start,
    extent_len_t load_length) final {
    // 保存访问前状态，后续转队可能立即触发新的淘汰。
    auto state = extent.get_pin_state();
    auto type = extent.get_type();
    // 已交给后台事务的区间不再参与驻留或更新访问边界。
    if (state == extent_pin_state_t::Promoting) {
      assert(!extent.is_linked_to_list());
      return;
    }
    // 已挂链时按所在队列处理，不查询淘汰历史。
    if (extent.is_linked_to_list()) {
      // 热队列每次命中都将该项移到最近使用端。
      if (state == extent_pin_state_t::Hot) {
	hot.move_to_top(extent, p_src);
	hit_queue(overall_hits.hot_hits, p_src, type);
      // 仍在等待迁移的项被再次访问时，撤销候选并恢复热驻留。
      } else if (state == extent_pin_state_t::PendingPromote) {
	// 先释放候选钩子和整块额度，再按实际加载量进热队列。
	promoter.remove_extent(extent, extent_pin_state_t::Hot);
	// 重新入队可能挤出其他热项。
	auto trimmed_extents = hot.add_to_top(extent, p_src);
	// 立即筛选这批被挤出的区间，决定是否改作迁移候选。
	on_update_hot(trimmed_extents);
	hit_queue(overall_hits.hot_hits, p_src, type);
      } else {
	// 新项队列保持先进先出，驻留期间再次触碰不提前升入热队列。
	ceph_assert(state == extent_pin_state_t::WarmIn);
	hit_queue(overall_hits.warm_in_hits, p_src, type);
	// warm_in is a FIFO queue, do nothing here
	// In the standard 2Q algorithm, the extent won't be considerred
	// hot until it is evicted to the warm out queue and accessed once
	// again.
      }
      hit++;
    // 物理区间没有可供历史匹配的逻辑键，直接进入热队列。
    } else if (!is_logical_type(extent.get_type())) {
      // put physical extents to hot queue directly
      ceph_assert(state == extent_pin_state_t::Fresh);
      // 在挂链前标明热队列归属，以便后续移除或补记容量。
      extent.set_pin_state(extent_pin_state_t::Hot);
      // 按已加载字节加入，超限时从热队首裁剪。
      auto trimmed_extents = hot.add_to_top(extent, p_src);
      // 将被裁掉的项交给热队列淘汰路径。
      on_update_hot(trimmed_extents);
      hit_queue(overall_hits.absent, p_src, type);
      miss++;
    } else { // the logical extent which is not in warm_in and not in hot
      // 未挂链的逻辑区间必须从初始状态重新选择驻留队列。
      ceph_assert(state == extent_pin_state_t::Fresh);
      // 取得强引用后才能按逻辑地址查询历史。
      auto lext = extent.cast<LogicalCachedExtent>();
      // 用当前读起点和上次淘汰前的访问终点判断是否为续读。
      auto m = warm_out.accessed_recently(lext->get_laddr(), load_start);
      using AccessMode = IndexedFifoQueue::AccessMode;
      // 只有历史命中且未顺序接续的访问才直接进入热队列。
      if (m == AccessMode::Again) {
	// This extent was accessed recently, consider it's hot enough to
	// promote to hot queue.
	// 这次升入内存热队列本身不会改写设备映射。
	extent.set_pin_state(extent_pin_state_t::Hot);
	// 在热队尾取得常驻引用，同时取回超预算的旧项。
	auto trimmed_extents = hot.add_to_top(extent, p_src);
	// 对热队列的淘汰结果执行冷设备筛选。
	on_update_hot(trimmed_extents);
	hit_queue(overall_hits.hot_absent, p_src, type);
      } else {
	// This extent didn't be accessed recently, put it warm_in queue
	// by default.
	// 没有历史和顺序续读都从新项队列开始。
	extent.set_pin_state(extent_pin_state_t::WarmIn);
	// 新项按到达顺序排队，容量不足时先淘汰最早加入的项。
	auto trimmed_extents = warm_in.add_to_top(extent, p_src);
	// 将非空淘汰项的访问边界交给历史窗口。
	on_update_warm_in(trimmed_extents);
	if (m == AccessMode::Missing) {
	  hit_queue(overall_hits.absent, p_src, type);
	} else { // m == AccessMode::ContinueFromLastEnd
	  hit_queue(overall_hits.sequential_absent, p_src, type);
	}
      }
      miss++;
    }
    // 保存本次请求的排他结束偏移，不能用累计覆盖长度代替。
    auto end = load_start + load_length;
    assert(end != 0);
    // The last end update should be in the same continuation with touching
    // extent, subsequent touch will cover the prior touch end.
    // 在本次触碰路径内更新，供下一次淘汰记录使用。
    extent.set_last_touch_end(end);
  }

  // 补读分配缓冲后，按当前归属补记本次新增的字节。
  void increase_cached_size(
    CachedExtent &extent,
    extent_len_t increased_length,
    const Transaction::src_t* p_src) final {
    // 触碰时可能已被淘汰，未挂链时没有常驻额度要更新。
    if (extent.is_linked_to_list()) {
      auto state = extent.get_pin_state();
      // 新项扩容后仍按先进先出顺序裁剪。
      if (state == extent_pin_state_t::WarmIn) {
	auto trimmed_extents = warm_in.increase_cached_size(
	  extent, increased_length, p_src);
	// 将这次扩容挤出的新项也纳入历史处理。
	on_update_warm_in(trimmed_extents);
      // 热队列扩容只影响自己的容量预算。
      } else if (state == extent_pin_state_t::Hot) {
	auto trimmed_extents = hot.increase_cached_size(
	  extent, increased_length, p_src);
	// 热项即使因补读被挤出，也要检查是否进入迁移队列。
	on_update_hot(trimmed_extents);
      } else {
	// 剩余的挂链状态只能是候选，其整块长度早已计入迁移预算。
	ceph_assert(extent.get_pin_state() ==
		    extent_pin_state_t::PendingPromote);
      }
    }
  }

  // 关闭时清理两条常驻队列、历史索引及未启动的迁移候选。
  void clear() final {
    LOG_PREFIX(ExtentPinboardTwoQ::clear);
    INFO("close with warm_in: {}({}B), traced by warm_out: {}({}B), hot: {}({}B)",
	 warm_in.get_current_num_extents(), warm_in.get_current_size_bytes(),
	 warm_out.get_tracked_num_extents(), warm_out.get_tracked_size_bytes(),
	 hot.get_current_num_extents(), hot.get_current_size_bytes());
    // 直接释放新项引用，关闭时不再生成淘汰历史。
    warm_in.clear();
    // 清空地址历史及其累计权重。
    warm_out.clear();
    // 释放热项时不再触发迁移筛选。
    hot.clear();
    // 撤销尚未交给事务的候选。
    promoter.clear();
  }

  // 将请求唤醒后台循环的接口交给迁移管理对象。
  void set_background_callback(BackgroundListener *listener) final {
    promoter.set_background_callback(listener);
  }
  // 安装执行区间重写和提交的事务回调。
  void set_extent_callback(ExtentCallbackInterface *cb) final {
    promoter.set_extent_callback(cb);
  }
  // 后台按候选整块字节数申请空间，与两条驻留队列用量分开。
  std::size_t get_promotion_size() const final {
    return promoter.get_promotion_size();
  }
  // 检查候选是否具备启动条件，空间预留由调用方完成。
  bool should_promote() const final {
    return promoter.should_run_promote();
  }
  // 等待本批事务完成的责任随返回结果交给后台循环。
  seastar::future<> promote() final {
    return promoter.promote();
  }

  // 销毁时释放仍保留的常驻和候选引用。
  ~ExtentPinboardTwoQ() {
    clear();
  }
private:
  // 对热队列裁剪出的每个区间决定是否继续持有。
  void on_update_hot(std::list<CachedExtentRef> &extents) {
    // 淘汰清单保证循环中即使已摘链也能读取设备地址。
    for (auto extent : extents) {
      // 已启用迁移且数据位于冷设备时才转入候选队列。
      if (promoter.should_promote_extent(*extent)) {
	// 候选队列接手引用并按完整长度计费。
	promoter.add_extent(*extent);
      } else {
	// 无需迁移的项恢复初始状态，清单释放后不再受该策略保留。
	extent->set_pin_state(extent_pin_state_t::Fresh);
      }
    }
  }
  // 新项淘汰后按逻辑地址留下访问历史，供后续触碰分类。
  void on_update_warm_in(std::list<CachedExtentRef> &extents) {
    // 遍历本轮所有淘汰项，记录历史前先撤销原驻留标记。
    for (auto extent : extents) {
      // 物理区间应直接进入热队列，不能进入这条依赖逻辑键的路径。
      ceph_assert(is_logical_type(extent->get_type()));
      extent->set_pin_state(extent_pin_state_t::Fresh);
      // 历史权重按实际覆盖量计算，拆分或重映射后可能为零。
      auto len = extent->get_loaded_length();
      // 空项不写入历史，否则窗口按字节裁剪时无法正确清空。
      if (len == 0) {
        // The extent is possibly empty after being initially split/remapped
        // by the ObjectDataHandler, we should only record non-empty extents
        // to the warm out queue.
        continue;
      }
      if (promoter.should_promote_extent(*extent)
	  && test_workload
	  && (double(std::rand() % 100) / 100.0) <= TwoQ_promote_probability) {
	promoter.add_extent(*extent);
	continue;
      }
      // 从逻辑实例提取键，历史窗口无需持有区间引用。
      auto lext = extent->cast<LogicalCachedExtent>();
      auto laddr = lext->get_laddr();
      // 记录最后一次访问的终点，供再次访问时识别连续读取。
      auto end = extent->get_last_touch_end();
      // the extents evicted from warm_in queue will be recorded
      // in warm_out FIFO queue as recently accessed extents.
      // 只交给历史队列地址、权重和边界，原缓冲可以独立释放。
      warm_out.add(laddr, len, end);
    }
  }
  // 2Q cache algorithm:
  // - warm_in: FIFO queue for new logical extents (for first insertion)
  // - warm_out: FIFO queue for tracking recently evicted extents from warm_in
  // - hot: LRU queue for frequently accessed extents
  //
  // Workflow:
  // 1. New non-logical extents enter warm_in first, physical extents
  //    are placed into hot queue directly
  // 2. On warm_in eviction, add extent's metadata(laddr, loaded length and
  //    last access end) to warm_out queue
  // 3. If the extent in warm_out is accessed again and the load start doesn't
  //    match the last accessed end recorded in the warm_out, promote extent
  //    to the hot queue, otherwise add add extent to warm_in queue
  // 4. Hot queue manages extents using LRU algorithm
  // 实际先进入此队列的是未判为热项的逻辑区间，物理区间直接进入热队列。
  ExtentQueue warm_in;
  // 仅按逻辑地址保留新项淘汰历史，不占常驻缓冲预算。
  IndexedFifoQueue warm_out;
  // 热队列按最近访问顺序管理反复访问的逻辑区间和物理区间。
  ExtentQueue hot;
  // 后台迁移候选另行持有冷设备区间，与内存热队列相互独立。
  ExtentPromoter promoter;
  seastar::metrics::metric_group metrics;

  struct QueueCounter {
    struct summary_t {
      uint64_t data;
      uint64_t mdat;
      uint64_t phys;

      bool empty() const {
	return data == 0 && mdat == 0 && phys == 0;
      }

      void minus(const summary_t &o) {
	data -= o.data;
	mdat -= o.mdat;
	phys -= o.phys;
      }
    };

    summary_t &get_summary_via_src(Transaction::src_t src) {
      if (src == Transaction::src_t::MAX) {
	return other_hits;
      }
      return get_by_src(trans_hits, src);
    }
    counter_by_src_t<summary_t> trans_hits;
    summary_t other_hits;
  };
  void hit_queue(
    QueueCounter &hits,
    const Transaction::src_t *p_src,
    extent_types_t type)
  {
    auto &summary =
	(p_src == nullptr)
	? hits.other_hits
	: get_by_src(hits.trans_hits, *p_src);
    if (is_data_type(type)) {
      summary.data++;
    } else if (is_logical_metadata_type(type)) {
      summary.mdat++;
    } else if (is_physical_type(type)) {
      summary.phys++;
    } else {
      ceph_abort("invalid extent type: {}", type);
    }
  }
  struct hit_stats_t {
    QueueCounter warm_in_hits;
    QueueCounter hot_hits;
    QueueCounter absent;
    QueueCounter hot_absent;
    QueueCounter sequential_absent;
  };
  mutable hit_stats_t overall_hits;
  mutable hit_stats_t last_hits;

  // hit and miss indicates if an extent is linked when touching it
  uint64_t hit = 0;
  uint64_t miss = 0;
  bool test_workload = false;
  double TwoQ_promote_probability = 0;
};

void ExtentPinboardTwoQ::get_stats(
  cache_stats_t &stats,
  bool report_detail,
  double seconds) const
{
  LOG_PREFIX(ExtentPinboardTwoQ::get_stats);
  hot.get_stats("2Q_Hot", stats, report_detail, seconds);
  cache_stats_t warm;
  warm_in.get_stats("2Q_WarmIn", warm, report_detail, seconds);
  stats.add(warm);

  if (!report_detail || seconds == 0) {
    return;
  }

  std::ostringstream oss;
  bool output_src_type = true;

  auto header = [&output_src_type, &oss](Transaction::src_t src) {
    if (!output_src_type) {
      return;
    }
    if (src == Transaction::src_t::MAX) {
      oss << "\nOTHER:";
    } else {
      oss << '\n' << src << ':';
    }
    output_src_type = false;
  };

  auto handle_queue_counter = [&oss, &header, seconds]
      (QueueCounter &cur_qc, QueueCounter &other_qc,
       std::string_view name, Transaction::src_t src)
  {
    auto cur = cur_qc.get_summary_via_src(src);
    auto &last = other_qc.get_summary_via_src(src);
    cur.minus(last);
    if (cur.empty()) {
      return;
    }
    header(src);
    oss << "\n  " << name << "\n   ";
    if (cur.data != 0) {
      oss << " data: " << double(cur.data) / seconds << "ps";
    }
    if (cur.mdat != 0) {
      oss << " mdat: " << double(cur.mdat) / seconds << "ps";
    }
    if (cur.phys != 0) {
      oss << " phys: " << double(cur.phys) / seconds << "ps";
    }
  };

  // TRANSACTION_TYPE_MAX refers to QueueCounter::other_hits
  for (uint8_t _src = 0; _src <= TRANSACTION_TYPE_MAX; _src++) {
    auto src = static_cast<Transaction::src_t>(_src);
    output_src_type = true;
    handle_queue_counter(
      overall_hits.hot_hits, last_hits.hot_hits,
      "2Q_hot", src);
    handle_queue_counter(
      overall_hits.warm_in_hits, last_hits.warm_in_hits,
      "2Q_warm_in", src);
    handle_queue_counter(
      overall_hits.absent, last_hits.absent,
      "2Q_absent", src);
    handle_queue_counter(
      overall_hits.hot_absent, last_hits.hot_absent,
      "2Q_hot_absent", src);
    handle_queue_counter(
      overall_hits.sequential_absent, last_hits.sequential_absent,
      "2Q_sequential_absent", src);
  }

  INFO("{}", oss.str());
  last_hits = overall_hits;
}

void ExtentPinboardTwoQ::register_metrics(store_index_t store_index) {
  namespace sm = seastar::metrics;
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "2q_warm_in_size_bytes",
        [this] {
          return warm_in.get_current_size_bytes();
        },
        sm::description("total bytes pinned by the 2q warm_in queue"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "2q_warm_in_num_extents",
        [this] {
          return warm_in.get_current_num_extents();
        },
        sm::description("total extents pinned by the 2q warm_in queue"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "2q_hot_size_bytes",
        [this] {
          return hot.get_current_size_bytes();
        },
        sm::description("total bytes pinned by the 2q hot queue"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "2q_hot_num_extents",
        [this] {
          return hot.get_current_num_extents();
        },
        sm::description("total extents pinned by the 2q hot queue"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "2q_hit", hit,
        sm::description("total count of the extents that are linked to 2Q when touching them"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "2q_miss", miss,
        sm::description("total count of the extents that are not linked to 2Q when touching them"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
  if (promoter.enabled()) {
    metrics.add_group(
      "cache",
      {
	sm::make_counter(
	  "promoted_size",
	  [this] {
	    return promoter.get_promoted_size();
	  },
	  sm::description("total bytes promoted by the lru"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	sm::make_counter(
	  "promoted_count",
	  [this] {
	    return promoter.get_promoted_count();
	  },
	  sm::description("total extents promoted by the lru"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}),
      });
  }
}

// 缓存创建时选择内存驻留算法，设备和日志后端由事务管理器另行选择。
ExtentPinboardRef create_extent_pinboard(std::size_t capacity, ExtentPlacementManager *epm) {
  using crimson::common::get_conf;
  // 读取以字节计的迁移批量，两个驻留算法共用此配置。
  size_t promotion_size = get_conf<Option::size_t>("seastore_lbc_promote_size");
  // 按配置字符串精确分派策略实现。
  auto algorithm = get_conf<std::string>("seastore_cachepin_type");
  // 单队列策略使用全部常驻容量。
  if (algorithm == "LRU") {
    return std::make_unique<ExtentPinboardLRU>(capacity, promotion_size, *epm);
  // 双队列策略分别配置新项占比和历史窗口权重。
  } else if (algorithm == "2Q") {
    // 新项占比决定常驻预算在新项与热项之间如何划分。
    auto warm_in_ratio = get_conf<double>("seastore_cachepin_2q_in_ratio");
    // 历史比例独立计算，不从热队列的常驻预算中扣除。
    auto warm_out_ratio = get_conf<double>("seastore_cachepin_2q_out_ratio");
    // 两个比例都必须严格位于零和一之间。
    ceph_assert(0 < warm_in_ratio && warm_in_ratio < 1);
    ceph_assert(0 < warm_out_ratio && warm_out_ratio < 1);
    // 将各比例换算成字节容量，传入整数参数时会舍去小数部分。
    return std::make_unique<ExtentPinboardTwoQ>(
      capacity * warm_in_ratio,
      capacity * warm_out_ratio,
      // 热项使用新项占比之外的剩余比例。
      capacity * (1 - warm_in_ratio),
      promotion_size, *epm);
  } else {
    // 未知算法会直接终止初始化，没有默认回退策略。
    ceph_abort("invalid seastore_cachepin_type(LRU or 2Q)");
    return nullptr;
  }
}

} // namespace crimson::os::seastore
