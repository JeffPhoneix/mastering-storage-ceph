// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>

#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/journal/segment_allocator.h"
#include "crimson/os/seastore/journal/record_submitter.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/extent_pinboard.h"
#include "crimson/os/seastore/logical_bucket.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/block_rb_manager.h"
#include "crimson/os/seastore/randomblock_manager_group.h"

class transaction_manager_test_t;

namespace crimson::os::seastore {

class Cache;

// 按字节限制行外写入带宽，允许大于桶容量的请求分多轮获得令牌。
class TokenBucket {
  // 每个排队请求保存尚未满足的字节数和独立完成通知。
  struct Blocker {
    // 这里只记扣除已有令牌后的缺口，补充时继续递减。
    uint64_t size = 0;
    // 缺口清零时兑现，等待写入的协程才可继续。
    seastar::promise<> pr;
  };
public:
  // 初始余额等于容量，容量为零表示关闭限速。
  TokenBucket(uint64_t mt) :
    tokens(mt), max_tokens(mt), timer() {}

  // 启用限速时从满桶开始，周期补充已消耗的额度。
  void start() {
    // 零限额不启动定时器，取令牌时直接放行。
    if (max_tokens != 0) {
      tokens = max_tokens;
      // 定时回调复用桶对象，关闭写入器前需停止定时器。
      timer.set_callback([this] {
        // 余额已满时无须再补充。
        if (tokens == max_tokens) {
          return;
        }
        assert(tokens < max_tokens);
        // 每次最多补容量的十分之一再加一字节，同时不能超过剩余容量。
        tokens += std::min(
          max_tokens / 10 + 1,
          max_tokens - tokens);
        // 补入的字节优先抵扣排队请求的缺口。
        do_wake();
      });
      // 避免重复启动，每隔一百毫秒执行一次补充。
      if (!timer.armed()) {
        timer.arm_periodic(std::chrono::milliseconds(100));
      }
    }
  }

  // 停机时解除带宽等待，让已进入写入门控的请求能够退出。
  void stop() {
    if (max_tokens != 0) {
      // 先取消周期补充，再以最大余额推动队列，避免等待下一次计时。
      timer.cancel();
      tokens = std::numeric_limits<uint64_t>::max();
      do_wake();
    }
  }

  // 申请整批写入的字节额度，返回结果就绪才表示可以继续。
  seastar::future<> get(uint64_t size) {
    // 禁用限速时不消耗令牌。
    if (max_tokens == 0) {
      return seastar::now();
    }
    // 余额不足则先用尽现有令牌，余量由后续多次补充承担。
    if (tokens < size) {
      size -= tokens;
      tokens = 0;
      // 将缺口放在队尾，返回该请求自己的完成结果。
      blockers.emplace_back(size);
      return blockers.back().pr.get_future();
    } else {
      // 足额时立即扣除，不创建等待对象。
      tokens -= size;
      return seastar::now();
    }
  }

  // 写入异常时按申请字节数返还额度，返还量受桶容量限制。
  void release(uint64_t size) {
    // 满桶或者未限速时无需再加余额。
    if (tokens == max_tokens) {
      return;
    }
    assert(tokens < max_tokens);
    // 只补到容量上限，随后尝试满足排队请求。
    tokens += std::min(size, max_tokens - tokens);
    do_wake();
  }

private:
  // 从队首依次分配令牌，余额不足时留下未完成的队首。
  void do_wake() {
    // 一次补充可能足以唤醒多个请求。
    while (!blockers.empty()) {
      auto &next = blockers.front();
      // 队首尚有缺口时把本轮余额全部给它，后续请求继续等待。
      if (tokens < next.size) {
        next.size -= tokens;
        tokens = 0;
        break;
      } else {
        // 先扣足余额再通知请求，并移除已经兑现的承诺。
        tokens -= next.size;
        next.pr.set_value();
        blockers.pop_front();
      }
    }
  }
  // 可立即消费的字节数，等待中的部分已从余额扣除。
  uint64_t tokens;
  // 固定桶容量也决定每次定时补充的上限。
  const uint64_t max_tokens;
  // 用单调时钟驱动周期补充，停止时取消。
  seastar::timer<seastar::steady_clock_type> timer;
  // 按入队顺序保存尚未凑齐配额的请求。
  std::list<Blocker> blockers;
};

// 放置管理器独占令牌桶，写入器只借用引用。
using TokenBucketRef = std::unique_ptr<TokenBucket>;

/**
 * ExtentOolWriter
 *
 * Write the extents as out-of-line and allocate the physical addresses.
 * Different writers write extents to different locations.
 */
// 行外写入接口统一分段延迟分配和随机块预分配两种路径。
class ExtentOolWriter {
public:
  // 管理器可经基类指针销毁具体写入器。
  virtual ~ExtentOolWriter() {}

  // 返回实际后端，分派时用于核对地址分配阶段。
  virtual backend_type_t get_type() const = 0;

  virtual writer_stats_t get_stats() const = 0;

  // 打开写入器除基础错误外还可能报告空间不足。
  using open_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  // 打开完成后才可向该实例提交行外写入。
  virtual open_ertr::future<> open() = 0;

  // 为单个区间取得地址，分段实现可先返回延迟占位符。
  virtual paddr_t alloc_paddr(extent_len_t length) = 0;

  // 按字节长度申请一组区间，随机块实现还可利用物理位置提示。
  virtual std::list<alloc_paddr_result> alloc_paddrs(
    extent_len_t length,
    paddr_t hint) = 0;

  // 记录和设备写入沿用基础错误集合。
  using alloc_write_ertr = base_ertr;
  // 将写入等待纳入当前事务的中断机制。
  using alloc_write_iertr = trans_iertr<alloc_write_ertr>;
  // 等待整组行外写入，调用者需保持事务和可消费列表有效。
  virtual alloc_write_iertr::future<> alloc_write_ool_extents(
    Transaction &t,
    std::list<CachedExtentRef> &extents) = 0;

  // 关闭时还可能收到提交器收尾产生的错误。
  using close_ertr = base_ertr;
  // 禁止新请求进入并等待本实例在途写入退出。
  virtual close_ertr::future<> close() = 0;

  // 按后端能力、事务来源和区间状态判定能否覆盖现有位置。
  virtual bool can_inplace_rewrite(Transaction& t,
    CachedExtentRef extent) = 0;

#ifdef UNIT_TESTS_BUILT
  virtual void prefill_fragmented_devices() {}
#endif
};
// 写入器由管理器独占，代次索引不持有所有权。
using ExtentOolWriterRef = std::unique_ptr<ExtentOolWriter>;

/**
 * SegmentedOolWriter
 *
 * Different writers write extents to different out-of-line segments provided
 * by the SegmentProvider.
 */
// 分段实现按类别与代次追加完整记录，在提交时确定最终地址。
class SegmentedOolWriter : public ExtentOolWriter {
public:
  // 段提供者决定落入哪层，共用的序号分配器为行外段编号。
  SegmentedOolWriter(store_index_t store_index,
                     data_category_t category,
                     rewrite_gen_t gen,
                     SegmentProvider &sp,
                     SegmentSeqAllocator &ssa,
                     TokenBucket &buckets);

  // 延迟分配阶段只接受此后端的写入器。
  backend_type_t get_type() const final {
    return backend_type_t::SEGMENTED;
  }

  writer_stats_t get_stats() const final {
    return record_submitter.get_stats();
  }

  // 以非格式化模式打开提交器，只向上层传递就绪或失败。
  open_ertr::future<> open() final {
    return record_submitter.open(store_index, false).discard_result();
  }

  // 消费组内区间并回填事务写集合，日志提交仍由事务管理器负责。
  alloc_write_iertr::future<> alloc_write_ool_extents(
    Transaction &t,
    std::list<CachedExtentRef> &extents) final;

  // 关闭分段写入前先排空门控，避免提交器仍被续写回调访问。
  close_ertr::future<> close() final {
    // 关闭门控阻止后续请求进入，等待已登记操作结束。
    return write_guard.close().then([this] {
      // 门控排空后再关闭记录提交器。
      return record_submitter.close();
    }).safe_then([this] {
      // 仅在关闭成功后重建门控，供重新打开使用。
      write_guard = seastar::gate();
    });
  }

  // 单项申请先返回延迟地址，实际位置取决于后续组批结果。
  paddr_t alloc_paddr(extent_len_t length) final {
    return make_delayed_temp_paddr(0);
  }

  // 分段后端忽略位置提示，先把整个长度作为一个待分配范围返回。
  std::list<alloc_paddr_result> alloc_paddrs(extent_len_t length, paddr_t) final {
    return {alloc_paddr_result{make_delayed_temp_paddr(0), length}};
  }

  // 追加式段不允许覆盖原位置，重写需要另选地址。
  bool can_inplace_rewrite(Transaction& t,
    CachedExtentRef extent) final {
    return false;
  }

private:
  // 尝试组装一条记录，遇到换段或满批时保留剩余列表继续处理。
  alloc_write_iertr::future<> do_write(
    Transaction& t,
    std::list<CachedExtentRef> &extent);

  // 提交一条记录并回填同序区间，布尔值指明下一步是否紧接换段。
  alloc_write_ertr::future<> write_record(
    Transaction& t,
    record_t&& record,
    std::list<LogicalCachedExtentRef> &&extents,
    bool with_atomic_roll_segment=false);

  // 打开记录提交器时使用所属存储实例的索引。
  store_index_t store_index;
  // 负责该类别和代次的段选择，必须比引用它的提交器活得更久。
  journal::SegmentAllocator segment_allocator;
  // 管理当前批次、在途深度和换段等待者。
  journal::RecordSubmitter record_submitter;
  // 门控跟踪在途操作供关闭等待，不串行化各事务写入。
  seastar::gate write_guard;
  // 借用共享的带宽预算，异常退出时向同一桶返还额度。
  TokenBucket &token_bucket;
};


// 随机块实现先取得物理地址，写出时可合并相邻请求或更新局部块。
class RandomBlockOolWriter : public ExtentOolWriter {
public:
  // 借用所在层的块清理器和管理器持有的带宽桶。
  RandomBlockOolWriter(RBMCleaner* rb_cleaner, TokenBucket &bucket) :
    rb_cleaner(rb_cleaner), token_bucket(bucket) {}

  // 预分配写入路径用此类型判定地址应当已经确定。
  backend_type_t get_type() const final {
    return backend_type_t::RANDOM_BLOCK;
  }

  writer_stats_t get_stats() const final {
    writer_stats_t ret = w_stats;
    ret.minus(last_w_stats);
    last_w_stats = w_stats;
    return ret;
  }

  // 与通用写入器共用打开错误类型。
  using open_ertr = ExtentOolWriter::open_ertr;
  // 地址由块管理器提供，打开时重置计数后可直接就绪。
  open_ertr::future<> open() final {
    w_stats = {};
    last_w_stats = {};
    return open_ertr::now();
  }

  // 对已有地址的区间组限速，等待所有块请求完成。
  alloc_write_iertr::future<> alloc_write_ool_extents(
    Transaction &t,
    std::list<CachedExtentRef> &extents) final;

  // 等门控内的设备写完成后重建门控，允许后续再次使用。
  close_ertr::future<> close() final {
    return write_guard.close().then([this] {
      write_guard = seastar::gate();
      return close_ertr::now();
    });
  }

  // 单个连续地址由本层随机块清理器分配。
  paddr_t alloc_paddr(extent_len_t length) final {
    assert(rb_cleaner);
    return rb_cleaner->alloc_paddr(length);
  }

  // 多段申请保留位置提示，交给清理器选择可用范围。
  std::list<alloc_paddr_result> alloc_paddrs(
    extent_len_t length, paddr_t hint) final {
    assert(rb_cleaner);
    return rb_cleaner->alloc_paddrs(length, hint);
  }

  // 原地更新需同时满足区间状态、后台事务来源和类型限制。
  bool can_inplace_rewrite(Transaction& t,
    CachedExtentRef extent) final {
    // 未处于稳定脏状态的区间不能走局部覆盖路径。
    if (!extent->is_stable_dirty()) {
      return false;
    }
    // 断言调用来自脏数据裁剪、降层或升层事务。
    assert((t.get_src() == transaction_type_t::TRIM_DIRTY) ||
           (t.get_src() == transaction_type_t::DEMOTE) ||
           (t.get_src() == transaction_type_t::PROMOTE));
    // 除根类型外必须已经有可直接寻址的物理位置。
    ceph_assert_always(is_root_type(extent->get_type()) ||
	extent->get_paddr().is_absolute());
    // 最后由区间类型的允许列表决定能否覆盖。
    return crimson::os::seastore::can_inplace_rewrite(extent->get_type());
  }

#ifdef UNIT_TESTS_BUILT
  void prefill_fragmented_devices() final {
    LOG_PREFIX(RandomBlockOolWriter::prefill_fragmented_devices);
    SUBDEBUG(seastore_epm, "");
    return rb_cleaner->prefill_fragmented_devices();
  }
#endif
private:
  // 一个设备写请求可以先保存单片，也可积累多个相邻片段。
  struct write_info_t {
    // 首个待写字节的物理地址，原地写时已加上对齐后的偏移。
    paddr_t offset;
    // 单片时直接下发，合并后改为连续缓冲区。
    ceph::bufferptr bp;
    // 借用管理起始地址所在设备的块管理器。
    RandomBlockManager* rbm;
    // 首次合并时连同原片段按顺序保存，复制完成后清空。
    std::list<ceph::bufferptr> mergeable_bps;

    // 返回当前请求覆盖的字节数，供下一项判断是否紧邻。
    extent_len_t get_mergeable_length() const {
      // 尚未合并时以实际选中的缓冲区长度为准。
      if (mergeable_bps.size() == 0) {
	return bp.length();
      }
      extent_len_t len = 0;
      // 已合并时列表包含第一片，不能再次累计单片缓冲区。
      for (auto &p : mergeable_bps) {
	len += p.length();
      }
      return len;
    }
  };
  // 按设备块边界选取修改范围，组织相邻请求并并发写出。
  alloc_write_iertr::future<> do_write(
    Transaction& t,
    std::list<CachedExtentRef> &extent);

  // 本层清理器负责地址分配和物理地址到块管理器的查找。
  RBMCleaner* rb_cleaner;
  // 关闭等待范围包括令牌排队和整组设备写入。
  seastar::gate write_guard;
  writer_stats_t w_stats;
  mutable writer_stats_t last_w_stats;
  // 共享令牌桶按原始区间字节数计费。
  TokenBucket &token_bucket;
};

// 分层保存一次操作为设备空间申请的预计字节数。
struct cleaner_usage_t {
  // The size of all extents write to the main devices, including inline extents
  // and out-of-line extents.
  // 主层预算同时覆盖内联与主层行外区间。
  std::size_t main_usage = 0;
  // The size of extents write to the cold devices
  // 冷层只计目标位于冷代的行外区间。
  std::size_t cold_ool_usage = 0;
};

// 分开记录两层预留结果，以便只撤销成功部分。
struct reserve_cleaner_result_t {
  // 主层申请是否成功，默认没有失败。
  bool reserve_main_success = true;
  // 未配置冷层时零需求也视作成功。
  bool reserve_cold_success = true;

  // 两层必须同时成功，才能持有整组设备额度。
  bool is_successful() const {
    return reserve_main_success &&
      reserve_cold_success;
  }
};

/**
 * io_usage_t
 *
 * io_usage_t describes the space usage consumed by client IO.
 */
// 前台提交分别向日志裁剪器和设备清理器申请空间。
struct io_usage_t {
  // The total size of all inlined extents, not including deltas and other metadata
  // produced by Cache::prepare_record.
  // 仅统计内联区间的字节数，不含准备日志时新增的开销。
  std::size_t inline_usage = 0;
  // 设备预算已包含内联数据，不能与日志预算相加当成落盘总量。
  cleaner_usage_t cleaner_usage;
  friend std::ostream &operator<<(std::ostream &out, const io_usage_t &usage) {
    return out << "io_usage_t("
               << "inline_usage=0x" << std::hex << usage.inline_usage
               << ", main_cleaner_usage=0x" << usage.cleaner_usage.main_usage
               << ", cold_cleaner_usage=0x" << usage.cleaner_usage.cold_ool_usage << std::dec
               << ")";
  }
};

// 日志与设备可独立失败，调用方需要完整结果来回滚。
struct reserve_io_result_t {
  // 标明是否取得日志内联额度。
  bool reserve_inline_success = true;
  // 保留两层设备的独立结果，便于判断阻塞来源。
  reserve_cleaner_result_t cleaner_result;

  // 只有日志和全部设备均获准时才能结束联合预留。
  bool is_successful() const {
    return reserve_inline_success &&
      cleaner_result.is_successful();
  }
};

// 连接事务分配、行外写入和后台空间回收，按设备层和代次选择去向。
class ExtentPlacementManager {
public:
  // 构造时保存配置，实际代次上限须等初始化时确认冷层是否存在。
  ExtentPlacementManager(
    rewrite_gen_t hot_tier_generations,
    rewrite_gen_t cold_tier_generations,
    store_index_t store_index)
    : hot_tier_generations(hot_tier_generations),
      cold_tier_generations(cold_tier_generations),
      dynamic_max_rewrite_generation(cold_tier_generations),
      store_index(store_index),
      // 为所有分段行外写入器建立独立于日志段的序号分配器。
      ool_segment_seq_allocator(
          std::make_unique<SegmentSeqAllocator>(segment_type_t::OOL)),
      // 读取单个数据区间的字节上限，零值允许整段分配。
      max_data_allocation_size(crimson::common::get_conf<Option::size_t>(
	  "seastore_max_data_allocation_size")),
      // 读取双层数据写入选择直写策略的长度阈值。
      write_through_size(crimson::common::get_conf<Option::size_t>(
	  "seastore_lbc_write_through_size")),
      test_workload(crimson::common::get_conf<bool>(
          "seastore_lbc_test_stress")),
      write_through_probability(crimson::common::get_conf<double>(
          "seastore_lbc_test_write_through_probability"))
  {
    LOG_PREFIX(ExtentPlacementManager::ExtentPlacementManager);
    // 先将所有设备编号槽置空，初始化时逐一登记。
    devices_by_id.resize(DEVICE_ID_MAX, nullptr);
    SUBINFO(seastore_epm, "cold_tier_generations={}, hot_tier_generations={}",
      cold_tier_generations, hot_tier_generations);
  }

  // 接管日志裁剪器和各层清理器，双层配置还借用缓存的升层候选表。
  void init(JournalTrimmerImplRef &&, AsyncCleanerRef &&, AsyncCleanerRef &&,
            ExtentPinboard *pinboard);

  // 返回所有行外段共用的序号分配器，供恢复时衔接已有段序号。
  SegmentSeqAllocator &get_ool_segment_seq_allocator() const {
    return *ool_segment_seq_allocator;
  }

  // 从已登记设备中指定唯一主设备。
  void set_primary_device(Device *device);

  // 按最终存储层的存活空间比例判断是否接近满载。
  bool is_full() const {
    return background_process.is_full();
  }

  // 空间或日志状态变化后，按需唤醒常驻后台循环。
  void maybe_wake_background() {
    background_process.maybe_wake_background();
  }

  // 订阅下一次前台放行通知，醒来仍需重试实际申请。
  seastar::future<> wait_background() {
    return background_process.wait_background();
  }

  // 安装事务管理器提供的区间访问与重写回调。
  void set_extent_callback(ExtentCallbackInterface *cb) {
    background_process.set_extent_callback(cb);
  }

  // 以初始行外代的写入器判断当前区间能否原地重写。
  bool can_inplace_rewrite(Transaction& t, CachedExtentRef extent) {
    // 按区间类别选择主层写入器，此处不按现有物理地址路由。
    auto writer = get_writer(placement_hint_t::REWRITE,
      get_extent_category(extent->get_type()),
      OOL_GENERATION);
    // 最终资格由后端结合事务和区间状态决定。
    return writer->can_inplace_rewrite(t, extent);
  }

  // 查询日志裁剪器所用的后端类型。
  backend_type_t get_backend_type() const {
    return background_process.get_backend_type();
  }

  // 主设备登记完成后才能取得块大小，单位为字节。
  extent_len_t get_block_size() const {
    assert(primary_device != nullptr);
    // assume all the devices have the same block size
    return primary_device->get_block_size();
  }

  // 返回主设备的借用引用，调用者不接管设备。
  Device& get_primary_device() {
    assert(primary_device != nullptr);
    return *primary_device;
  }

  // 汇总主层和可选冷层的存储空间信息。
  store_statfs_t get_stat() const {
    return background_process.get_stat();
  }

  device_stats_t get_device_stats(
    const writer_stats_t &journal_stats,
    bool report_detail,
    double seconds) const;

  // 取得双层降层索引，单层配置可能返回空指针。
  LogicalBucket *get_logical_bucket() {
    return background_process.get_logical_bucket();
  }

  // 挂载向调用方报告设备输入输出错误。
  using mount_ertr = crimson::errorator<
      crimson::ct_error::input_output_error>;
  // 挂载完成仅表示相关组件已恢复，尚未启动后台循环。
  using mount_ret = mount_ertr::future<>;
  // 将存储实例索引传给后台挂载流程。
  mount_ret mount() {
    return background_process.mount(store_index);
  }

  // 打开阶段沿用写入器可报告的空间不足等错误。
  using open_ertr = ExtentOolWriter::open_ertr;
  // 等待数据和元数据两张表中的写入器就绪。
  open_ertr::future<> open_for_write();

  // 挂载后切换到空间扫描状态，开始接受物理空间记账。
  void start_scan_space() {
    return background_process.start_scan_space();
  }

  // 空间重建结束后启动常驻清理和可选升层任务。
  void start_background() {
    return background_process.start_background();
  }

  // 一次分配的输入策略，最终代次仍需按实际后端调整。
  struct alloc_option_t {
    // 放置提示区分普通写、重写和显式冷写。
    placement_hint_t hint;
    // 初始代表示由管理器选址，重写可携带目标代次。
    rewrite_gen_t gen;
    // 已跟踪区间的普通写可能被限制在热层。
    bool is_tracked;
    // 随机块多段申请使用的位置提示，空地址表示未指定。
    paddr_t paddr_hint = P_ADDR_NULL;
    // 默认回写，双层数据可按策略直接选择冷层。
    write_policy_t write_policy = write_policy_t::WRITE_BACK;
#ifdef UNIT_TESTS_BUILT
    std::optional<paddr_t> external_paddr = std::nullopt;
#endif
  };
  // 每个分配结果将物理位置、内存和调整后的代次绑定在一起。
  struct alloc_result_t {
    // 可能是记录相对地址、延迟占位地址或已分配的绝对地址。
    paddr_t paddr;
    // 新区间的零初始化缓冲区，长度给出本项字节数。
    bufferptr bp;
    // 写出分组时使用最终代次，不能再用原始提示代次。
    rewrite_gen_t gen;
  };
  // 为非数据区间申请一个地址和等长缓冲区，地址申请失败返回空结果。
  std::optional<alloc_result_t> alloc_new_non_data_extent(
    Transaction& t,
    extent_types_t type,
    extent_len_t length,
    alloc_option_t opt
  ) {
    // 先校验提示和目标代次范围，避免后面按非法代次查表。
    assert(opt.hint < placement_hint_t::NUM_HINTS);
    assert(is_target_rewrite_generation(opt.gen, dynamic_max_rewrite_generation));
    // 只有重写或显式冷写可以带入非初始代次。
    assert(opt.gen == INIT_GENERATION ||
           opt.hint == placement_hint_t::REWRITE ||
           opt.hint == placement_hint_t::COLD);

    // 从类型确定类别，再结合后端与跟踪状态修正放置代次。
    data_category_t category = get_extent_category(type);
    opt.gen = adjust_generation(
      category, type, opt.hint, opt.gen, opt.write_policy, opt.is_tracked);

    paddr_t addr;
#ifdef UNIT_TESTS_BUILT
    if (unlikely(opt.external_paddr.has_value())) {
      assert(opt.external_paddr->is_fake());
      addr = *opt.external_paddr;
    } else
#endif
      // 内联代不经过行外写入器，先用记录内相对偏移零占位。
      if (opt.gen == INLINE_GENERATION) {
      addr = make_record_relative_paddr(0);
    } else {
      // 行外分支只接收元数据，交由对应代次的写入器决定地址形式。
      assert(category == data_category_t::METADATA);
      addr = get_writer(opt.hint, category, opt.gen)->alloc_paddr(length);
    }
    // 数据区间可能需要拆分，必须走多结果接口。
    assert(!(category == data_category_t::DATA));

    // 空地址表示未分配成功，此时不再申请缓冲区。
    if (addr.is_null()) {
      return std::nullopt;
    }

    // XXX: bp might be extended to point to different memory (e.g. PMem)
    // according to the allocator.
    // 按请求字节数创建清零缓冲区，避免暴露未初始化内容。
    auto bp = create_extent_ptr_zero(length);

    // 把已选地址、缓冲区所有权和实际代次一起交给缓存。
    return alloc_result_t{addr, std::move(bp), opt.gen};
  }

  // 数据分配先按后端取得范围，再按配置上限拆成一个或多个区间。
  std::list<alloc_result_t> alloc_new_data_extents(
    Transaction& t,
    extent_types_t type,
    extent_len_t length,
    alloc_option_t opt
  ) {
    LOG_PREFIX(ExtentPlacementManager::alloc_new_data_extents);
    // 确认提示合法且目标代次没有超出当前设备布局。
    assert(opt.hint < placement_hint_t::NUM_HINTS);
    assert(is_target_rewrite_generation(opt.gen, dynamic_max_rewrite_generation));
    // 普通新写必须让放置策略从初始代开始选择。
    assert(opt.gen == INIT_GENERATION ||
           opt.hint == placement_hint_t::REWRITE ||
           opt.hint == placement_hint_t::COLD);

    data_category_t category = get_extent_category(type);
    // 根据写策略和跟踪状态确定数据应落入的层。
    opt.gen = adjust_generation(
      category, type, opt.hint, opt.gen, opt.write_policy, opt.is_tracked);
    // 数据路径要求行外代，不能使用日志内联地址。
    assert(opt.gen != INLINE_GENERATION);

    // XXX: bp might be extended to point to different memory (e.g. PMem)
    // according to the allocator.
    // 顺序收集各段结果，后端没有返回范围时列表为空。
    std::list<alloc_result_t> allocs;
#ifdef UNIT_TESTS_BUILT
    if (unlikely(opt.external_paddr.has_value())) {
      assert(opt.external_paddr->is_fake());
      auto bp = create_extent_ptr_zero(length);
      allocs.emplace_back(alloc_result_t{*opt.external_paddr, std::move(bp), opt.gen});
    } else
#endif
    {
      assert(category == data_category_t::DATA);
      // 将总字节数和位置提示传给选定写入器，允许后端返回不连续范围。
      auto addrs = get_writer(opt.hint, category, opt.gen)->alloc_paddrs(
        length, opt.paddr_hint);
      // 每个后端范围单独拆分，不能把两个不连续范围拼成一个区间。
      for (auto &ext : addrs) {
        auto left = ext.len;
        // 每轮从本范围剩余字节中切出一项，直到耗尽。
        while (left > 0) {
          auto len = left;
          // 非零上限限制本项长度，零值表示不再切小。
          if (max_data_allocation_size) {
            len = std::min(max_data_allocation_size, len);
          }
          // 每个片段单独持有对应长度的零初始化缓冲区。
          auto bp = create_extent_ptr_zero(len);
          // 延迟项沿用占位符，只有真实地址才按本段已分配字节数递增。
          auto start = ext.start.is_delayed()
                        ? ext.start
                        : ext.start + (ext.len - left);
          // 按切分顺序保存结果，所有片段继承同一个放置代次。
          allocs.emplace_back(alloc_result_t{start, std::move(bp), opt.gen});
          SUBDEBUGT(seastore_epm,
                    "allocated {} 0x{:x}B extent at {}, opt.hint={}, opt.gen={}",
                    t, type, len, start, opt.hint, opt.gen);
          // 只扣除本轮实际分出的长度，下一次据此计算物理偏移。
          left -= len;
        }
      }
    }
    return allocs;
  }

  // 按设备层数、区间类型和写入长度选择初始写策略。
  write_policy_t get_write_policy(extent_types_t type, extent_len_t length) const {
    // 只有双层布局的数据区间才参与直写选择。
    if (has_cold_tier() &&  is_data_type(type)) {
      // 达到字节阈值即选直写，最终放置还要经过代次调整。
      if (length >= write_through_size
          || (test_workload
              && (double(std::rand() % 100) / 100.0) <=
                  write_through_probability))
      {
        return write_policy_t::WRITE_THROUGH;
      }
    }
    // 单层、非数据和未命中条件的请求走回写策略。
    return write_policy_t::WRITE_BACK;
  }

#ifdef UNIT_TESTS_BUILT
  void prefill_fragmented_devices() {
    LOG_PREFIX(ExtentPlacementManager::prefill_fragmented_devices);
    SUBDEBUG(seastore_epm, "");
    for (auto &writer : writer_refs) {
      writer->prefill_fragmented_devices();
    }
  }

  void set_max_extent_size(extent_len_t len) {
    max_data_allocation_size = len;
  }

  extent_len_t get_max_extent_size() const {
    return max_data_allocation_size;
  }
#endif

  /**
   * dispatch_result_t
   *
   * ool extents are placed in alloc_map and passed to
   * EPM::write_delayed_ool_extents,
   * delayed_extents is used to update lba mapping.
   * usage is used to reserve projected space
   */
  // 按写入器实例分组，同一实例可以对应多个代次。
  using extents_by_writer_t =
    std::map<ExtentOolWriter*, std::list<CachedExtentRef>>;
  // 一次分派同时产生待写队列、有效区间引用和空间预算。
  struct dispatch_result_t {
    // 每个写入器持有一组按原遍历顺序排列的待写项。
    extents_by_writer_t alloc_map;
    // 保存从事务取出的有效延迟项，分组列表被消费后仍持有引用。
    std::vector<CachedExtentRef> delayed_extents;
    // 分开记录日志和各层设备的预计用量，供提交前预留。
    io_usage_t usage;
  };

  /**
   * dispatch_delayed_extents
   *
   * Performs delayed allocation
   */
  // 消费事务的延迟列表并登记写入去向，此步尚未下发设备写。
  dispatch_result_t dispatch_delayed_extents(Transaction& t);

  /**
   * write_delayed_ool_extents
   *
   * Do writes for out-of-line extents.
   */
  // 后续写入可传播设备错误或事务中断。
  using alloc_paddr_iertr = ExtentOolWriter::alloc_write_iertr;
  // 分组写入分段后端，完成后事务才能按最终地址更新映射。
  alloc_paddr_iertr::future<> write_delayed_ool_extents(
    Transaction& t,
    extents_by_writer_t& alloc_map);

  /**
   * write_preallocated_ool_extents
   *
   * Performs ool writes for extents with pre-allocated addresses.
   * See Transaction::pre_alloc_list
   */
  // 在映射更新后写出已分配的随机块区间。
  alloc_paddr_iertr::future<> write_preallocated_ool_extents(
    Transaction &t,
    std::vector<CachedExtentRef>& extents);

  // 请求后台循环停止并等待其在途周期退出。
  seastar::future<> stop_background() {
    return background_process.stop_background();
  }

  // 关闭操作沿用行外写入器的错误集合。
  using close_ertr = ExtentOolWriter::close_ertr;
  // 先停止限速，再依次关闭数据和元数据写入器。
  close_ertr::future<> close();

  // 读路径直接传递目标设备的错误。
  using read_ertr = Device::read_ertr;
  // 按物理地址中的设备编号读取指定字节数到调用方缓冲区。
  read_ertr::future<> read(
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out
  ) {
    // 地址必须指向已登记设备，不能把延迟地址交给读路径。
    assert(devices_by_id[addr.get_device_id()] != nullptr);
    return devices_by_id[addr.get_device_id()]->read(addr, len, out);
  }

  // 将一组缓冲区移交同一设备执行向量读取。
  read_ertr::future<> readv(
    paddr_t addr,
    std::vector<bufferptr> ptrs) {
    // 先核对设备槽，再移动缓冲区列表以覆盖异步读取。
    assert(devices_by_id[addr.get_device_id()] != nullptr);
    return devices_by_id[addr.get_device_id()]->readv(addr, std::move(ptrs));
  }

  // 把物理区间的占用登记到所属层，长度以字节计。
  void mark_space_used(paddr_t addr, extent_len_t len) {
    background_process.mark_space_used(addr, len);
  }

  // 释放指定物理范围，交给所属层更新可用空间。
  void mark_space_free(paddr_t addr, extent_len_t len) {
    background_process.mark_space_free(addr, len);
  }

  // 确认已提交区间的分配，随机块后端需要完成预分配。
  void commit_space_used(paddr_t addr, extent_len_t len) {
    return background_process.commit_space_used(addr, len);
  }

  // 前台写入在取得写门控前串行预留，额度不足时可等待后台再试。
  seastar::future<> reserve_projected_usage(io_usage_t usage) {
    return background_process.reserve_projected_usage(usage);
  }

  // 已持写门控的提交方不能等待空间，补充预留失败时只撤回本次取得的额度。
  bool try_reserve_projected_usage(const io_usage_t &usage) {
    return background_process.try_reserve_projected_usage(usage);
  }

  // 提交作用域退出时按原预算归还额度，区别于释放物理区间。
  void release_projected_usage(const io_usage_t &usage) {
    background_process.release_projected_usage(usage);
  }

  // 查询主清理器的存储满状态，尚未安装清理器时返回假。
  bool is_storage_full() const {
    auto *cleaner = background_process.get_main_cleaner();
    return cleaner ? cleaner->is_storage_full() : false;
  }

  // 正常配置从后台日志后端取得主层类型。
  backend_type_t get_main_backend_type() const {
    if (!background_process.is_no_background()) {
      return background_process.get_main_backend_type();
    } 
    // for test
    // 后台组件缺失时要求已有主设备，直接使用设备报告的类型。
    assert(primary_device);
    return primary_device->get_backend_type();
  }

  // 主层和存在的冷层都必须采用随机块，才能按纯随机块布局处理。
  bool is_pure_rbm() const {
    return get_main_backend_type() == backend_type_t::RANDOM_BLOCK &&
      (!background_process.has_cold_tier() ||
       (background_process.get_cold_tier_backend_type() ==
        backend_type_t::RANDOM_BLOCK));
  }

  // 以冷层清理器是否存在判断分层能力。
  bool has_cold_tier() const {
    return background_process.has_cold_tier();
  }

  // 按设备编号查归属，不能从主层后端类型推断。
  bool is_cold_device(device_id_t id) const {
    return background_process.is_cold_device(id);
  }

  // Testing interfaces

  void test_init_no_background(Device *test_device) {
    assert(test_device->get_backend_type() == backend_type_t::SEGMENTED);
    add_device(test_device);
    set_primary_device(test_device);
  }

  bool check_usage() {
    return background_process.check_usage();
  }

  seastar::future<> run_background_work_until_halt() {
    return background_process.run_until_halt();
  }

  // 分片主动回收在暂停后台后调用此入口，等待主层压力解除。
  seastar::future<> run_cleaner_until_done() {
    return background_process.run_cleaner_until_done();
  }

  // 按实际存放设备判断是否需要软件校验。
  bool get_checksum_needed(paddr_t addr) {
    // checksum offloading only for blocks physically stored in the device
#ifdef UNIT_TESTS_BUILT
    if (addr.is_fake()) {
      return true;
    }
#endif
    // 只有绝对地址才能确定设备是否提供端到端保护。
    assert(addr.is_absolute());
    // 设备未提供端到端保护时才要求上层计算校验值。
    return !devices_by_id[addr.get_device_id()]->is_end_to_end_data_protection();
  }

  // 热层最后一代紧邻冷层起始代次。
  rewrite_gen_t get_max_hot_gen() const {
    return hot_tier_generations - 1;
  }

  // 从冷层清理器的设备集合中取得首个编号。
  device_id_t get_cold_device_id() const {
    return background_process.get_cold_device_id();
  }

private:
  // 先处理强制放置规则，再修正重写代次、跟踪约束和上限。
  rewrite_gen_t adjust_generation(
      data_category_t category,
      extent_types_t type,
      placement_hint_t hint,
      rewrite_gen_t gen,
      write_policy_t policy,
      bool is_tracked) {
    // 仅真实区间类型参与放置，根区间始终随日志内联。
    assert(is_real_type(type));
    if (is_root_type(type)) {
      gen = INLINE_GENERATION;
    // 分段主层的映射树和反向引用树节点也固定内联。
    } else if (get_main_backend_type() == backend_type_t::SEGMENTED &&
               is_lba_backref_node(type)) {
      gen = INLINE_GENERATION;
    // 显式冷写先于普通初始代策略判断。
    } else if (hint == placement_hint_t::COLD) {
      // 有冷层时直接选首个冷代，无冷层则从最小重写代开始。
      if (background_process.has_cold_tier()) {
        gen = hot_tier_generations;
      } else {
        gen = MIN_REWRITE_GENERATION;
      }
    // 未指定目标代次的新写按元数据与数据分别决策。
    } else if (gen == INIT_GENERATION) {
      // 元数据的初始位置取决于主层是否能按段追加。
      if (category == data_category_t::METADATA) {
        if (get_main_backend_type() == backend_type_t::SEGMENTED) {
          // with SEGMENTED, default not to ool metadata extents to reduce
          // padding overhead.
          // TODO: improve padding so we can default to the ool path.
          // 分段主层的新元数据随事务记录写出。
          gen = INLINE_GENERATION;
        } else {
          // with RBM, all extents must be OOL
          // 随机块主层为普通元数据选择首个行外代。
          assert(get_main_backend_type() ==
                 backend_type_t::RANDOM_BLOCK);
          gen = OOL_GENERATION;
        }
      } else {
        assert(category == data_category_t::DATA);
        // 双层数据直写从首个冷代起步，后续仍受跟踪规则限制。
        if (background_process.has_cold_tier() &&
            policy == write_policy_t::WRITE_THROUGH) {
          gen = hot_tier_generations;
        } else {
          // 普通回写数据先进入热层的初始行外代。
          assert(policy != write_policy_t::WRITE_THROUGH);
          gen = OOL_GENERATION;
        }
      }
    // 已带目标代次的双层重写先应用后台驱逐策略。
    } else if (background_process.has_cold_tier()) {
      gen = background_process.adjust_generation(gen);
      // 直写至少进入首个冷代，已有更高冷代时保持原值。
      if (gen <= hot_tier_generations &&
          policy == write_policy_t::WRITE_THROUGH) {
        gen = hot_tier_generations;
      }
    }

    // 跟踪中的普通写即使选到冷层也退回最后热代，显式重写和冷写除外。
    if (is_tracked && gen >= hot_tier_generations &&
        hint != placement_hint_t::REWRITE &&
        hint != placement_hint_t::COLD) {
      gen = hot_tier_generations - 1;
    }

    // 重写代次超过已配置范围时饱和到最后一代，避免查表越界。
    if (gen > dynamic_max_rewrite_generation) {
      gen = dynamic_max_rewrite_generation;
    }

    return gen;
  }

  // 建立设备编号到实例的直接索引，用于读取和校验能力查询。
  void add_device(Device *device) {
    auto device_id = device->get_device_id();
    // 一个编号只能登记一次，禁止不同层覆盖彼此的设备。
    ceph_assert(devices_by_id[device_id] == nullptr);
    devices_by_id[device_id] = device;
    // 统计实际登记数量，设备编号空间可能包含空槽。
    ++num_devices;
  }

  /**
   * dispatch_delayed_extent
   *
   * Specify the extent inline or ool
   * return true indicates inline otherwise ool
   */
  // 返回真表示改走内联，当前实现对所有延迟项都选行外。
  bool dispatch_delayed_extent(CachedExtentRef& extent) {
    // TODO: all delayed extents are ool currently
    boost::ignore_unused(extent);
    return false;
  }

  // 提示只做合法性校验，写入器由已调整的类别和代次决定。
  ExtentOolWriter* get_writer(placement_hint_t hint,
                              data_category_t category,
                              rewrite_gen_t gen) {
    assert(hint < placement_hint_t::NUM_HINTS);
    // TODO: might worth considering the hint
    // 复用不含提示的查表路径，避免再次改变放置代次。
    return get_writer(category, gen);
  }

  // 用非内联代次定位对应类别的行外写入器。
  ExtentOolWriter* get_writer(data_category_t category,
                              rewrite_gen_t gen) {
    // 代次必须有效且位于已初始化的行外范围。
    assert(is_rewrite_generation(gen, dynamic_max_rewrite_generation));
    assert(gen != INLINE_GENERATION);
    assert(gen <= dynamic_max_rewrite_generation);
    ExtentOolWriter* ret = nullptr;
    // 数据与元数据分表索引，随机块布局中两表可指向同一对象。
    if (category == data_category_t::DATA) {
      ret = data_writers_by_gen[generation_to_writer(gen)];
    } else {
      // 非数据分支只接受元数据类别。
      assert(category == data_category_t::METADATA);
      ret = md_writers_by_gen[generation_to_writer(gen)];
    }
    // 初始化须为每个可选代次填入实际写入器。
    assert(ret != nullptr);
    return ret;
  }

  // 只读访问按相同的类别和代次索引返回写入器。
  const ExtentOolWriter* get_writer(data_category_t category,
                                    rewrite_gen_t gen) const {
    // 内联代没有写入器槽，调用前须排除。
    assert(is_rewrite_generation(gen, dynamic_max_rewrite_generation));
    assert(gen != INLINE_GENERATION);
    assert(gen <= dynamic_max_rewrite_generation);
    ExtentOolWriter* ret = nullptr;
    // 数据类查数据表，其余合法类别查元数据表。
    if (category == data_category_t::DATA) {
      ret = data_writers_by_gen[generation_to_writer(gen)];
    } else {
      assert(category == data_category_t::METADATA);
      ret = md_writers_by_gen[generation_to_writer(gen)];
    }
    // 空槽意味着写入器初始化与代次范围不一致。
    assert(ret != nullptr);
    return ret;
  }

  /**
   * BackgroundProcess
   *
   * Background process to schedule background transactions.
   *
   * TODO: device tiering
   */
  // 统一接收日志、清理器与分层迁移通知，协调后台工作与前台预留。
  class BackgroundProcess : public BackgroundListener {
  public:
    // 初始状态为停止，组件引用须在挂载前装配。
    BackgroundProcess() = default;

    // 接管各层回收组件，并把它们的唤醒通知接回同一个后台对象。
    void init(JournalTrimmerImplRef &&_trimmer,
              AsyncCleanerRef &&_cleaner,
              AsyncCleanerRef &&_cold_cleaner,
              rewrite_gen_t hot_tier_generations,
              ExtentPinboard *_pinboard) {
      // 保存日志裁剪器，使日志空间变化能触发后台决策。
      trimmer = std::move(_trimmer);
      trimmer->set_background_callback(this);
      // 主清理器始终存在，负责主设备层空间压力。
      main_cleaner = std::move(_cleaner);
      main_cleaner->set_background_callback(this);
      // 仅双层布局需要冷层回调和按设备编号分派的清理器表。
      if (_cold_cleaner) {
        cold_cleaner = std::move(_cold_cleaner);
        cold_cleaner->set_background_callback(this);

        // 先清空全部编号槽，单层路径无需访问此表。
        cleaners_by_device_id.resize(DEVICE_ID_MAX, nullptr);
        // 将主层各设备的记账请求路由到主清理器。
        for (auto id : main_cleaner->get_device_ids()) {
          cleaners_by_device_id[id] = main_cleaner.get();
        }
        // 冷层设备由另一清理器维护，不能混算两层占用。
        for (auto id : cold_cleaner->get_device_ids()) {
          cleaners_by_device_id[id] = cold_cleaner.get();
        }

        using crimson::common::get_conf;
        // 以停止、常规和快速驱逐阈值及热层代数初始化策略。
        eviction_state.init(
          crimson::common::get_conf<double>(
            "seastore_cold_evict_stop_ratio"),
          crimson::common::get_conf<double>(
            "seastore_cold_evict_start_ratio"),
          crimson::common::get_conf<double>(
            "seastore_cold_evict_fast_ratio"),
          hot_tier_generations);

        // 借用缓存的升层候选表，双层配置要求它在后台运行期间有效。
        pinboard = _pinboard;
        ceph_assert(pinboard != nullptr);
        // 让候选表在满足升层条件时唤醒独立循环。
        pinboard->set_background_callback(this);

        // 保存每轮降层的字节预算，执行前还要据此预留冷层空间。
        logical_bucket_demote_size_per_cycle =
          get_conf<Option::size_t>("seastore_lbc_demote_size_per_cycle");
        // 用索引内存限额和每轮迁移量创建逻辑桶。
        logical_bucket = create_logical_bucket(
          get_conf<Option::size_t>("seastore_lbc_index_memory"),
          logical_bucket_demote_size_per_cycle);
        // 逻辑桶可在达到降层条件时请求后台重新调度。
        logical_bucket->set_background_callback(this);
      }
      LOG_PREFIX(BackgroundProcess::init);
      test_workload = crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress");
      force_process_half_life = crimson::common::get_conf<uint64_t>(
        "seastore_lbc_test_force_background_period");
      force_background_timer.set_callback([this] { wake_half_life(); });
      write_through_probability = crimson::common::get_conf<double>(
        "seastore_lbc_test_write_through_probability");
      SUBINFO(seastore_epm, "crimson test workload supported, enabled: {}", test_workload);
      if (test_workload) {
        set_next_force_process();
      }
    }

    // 返回降层索引的借用指针，单层时为空。
    LogicalBucket *get_logical_bucket() {
      return logical_bucket.get();
    }

    // 日志裁剪器记录的是主层采用的日志后端。
    backend_type_t get_backend_type() const {
      return trimmer->get_backend_type();
    }

    // 查询主层的段信息，随机块清理器可能没有对应段表。
    const segments_info_t* get_segments_info() const {
      assert(main_cleaner);
      return main_cleaner->get_segments_info();
    }

    // 冷层存在性取决于清理器所有权，配置代数本身不足以判断。
    bool has_cold_tier() const {
      return cold_cleaner.get() != nullptr;
    }

    // 只有存在冷层时才能查询它独立的后端类型。
    backend_type_t get_cold_tier_backend_type() const {
      assert(cold_cleaner);
      return cold_cleaner->get_backend_type();
    }

    // 通过清理器归属判断设备层次，单层无需查表。
    bool is_cold_device(device_id_t id) const {
      if (!has_cold_tier()) {
        return false;
      }
      // 双层只接受已登记编号，归属非主清理器即为冷层。
      assert(cleaners_by_device_id[id]);
      return cleaners_by_device_id[id] != main_cleaner.get();
    }

    // 将事务管理器的区间操作入口分发给所有可能发起后台事务的组件。
    void set_extent_callback(ExtentCallbackInterface *cb) {
      // 日志裁剪与主层回收都需要访问事务中的存活区间。
      trimmer->set_extent_callback(cb);
      main_cleaner->set_extent_callback(cb);
      // 双层还需为冷层回收和双向迁移安装同一回调。
      if (has_cold_tier()) {
        cold_cleaner->set_extent_callback(cb);
        pinboard->set_extent_callback(cb);
        logical_bucket->set_extent_callback(cb);
      }
    }

    // 以主层空间统计为基础，双层时加上冷层统计。
    store_statfs_t get_stat() const {
      auto stat = main_cleaner->get_stat();
      if (has_cold_tier()) {
        stat.add(cold_cleaner->get_stat());
      }
      return stat;
    }

    // 在扫描存活区间之前恢复日志裁剪器和设备清理器。
    ExtentPlacementManager::mount_ret mount(store_index_t store_index);

    // 进入空间重建阶段，要求两层用量均从空状态开始。
    void start_scan_space() {
      // 只允许从挂载态进入扫描，避免重复累计已有区间。
      ceph_assert(state == state_t::MOUNT);
      state = state_t::SCAN_SPACE;
      // 先核实主层为空，存在冷层时还要独立核实冷层。
      ceph_assert(main_cleaner->check_usage_is_empty());
      ceph_assert(!has_cold_tier() ||
                  cold_cleaner->check_usage_is_empty());
    }

    // 在扫描结束且日志位置就绪后启动常驻循环。
    void start_background();

    // 按物理地址登记存活区间，扫描前的重放阶段暂不记账。
    void mark_space_used(paddr_t addr, extent_len_t len) {
      // 尚未开始扫描时直接跳过，后续统一重建占用。
      if (state < state_t::SCAN_SPACE) {
        return;
      }

      // 单层直接交给主清理器，无须维护编号路由表。
      if (!has_cold_tier()) {
        assert(main_cleaner);
        main_cleaner->mark_space_used(addr, len);
      } else {
        // 双层从实际地址提取编号，检查范围及对应清理器是否有效。
        auto id = addr.get_device_id();
        assert(id < cleaners_by_device_id.size());
        auto cleaner = cleaners_by_device_id[id];
        assert(cleaner);
        // 只在目标设备所属层增加该区间的占用。
        cleaner->mark_space_used(addr, len);
      }
    }

    // 将不再使用的物理范围归还原设备层。
    void mark_space_free(paddr_t addr, extent_len_t len) {
      // 扫描前没有可抵扣的空间记录，忽略提前到达的释放。
      if (state < state_t::SCAN_SPACE) {
        return;
      }

      // 单层释放由主清理器更新空间状态。
      if (!has_cold_tier()) {
        assert(main_cleaner);
        main_cleaner->mark_space_free(addr, len);
      } else {
        // 双层按旧地址归属查表，不能使用重写后新副本的层次。
        auto id = addr.get_device_id();
        assert(id < cleaners_by_device_id.size());
        auto cleaner = cleaners_by_device_id[id];
        assert(cleaner);
        // 交给该层清理器释放对应字节范围。
        cleaner->mark_space_free(addr, len);
      }
    }

    // 提交后确认分配，分段实现登记占用，随机块实现完成块分配。
    void commit_space_used(paddr_t addr, extent_len_t len) {
      // 扫描开始前不在恢复过程中重复确认空间。
      if (state < state_t::SCAN_SPACE) {
        return;
      }

      // 单层把提交结果直接交给主清理器。
      if (!has_cold_tier()) {
        assert(main_cleaner);
        main_cleaner->commit_space_used(addr, len);
      } else {
        // 双层按提交所用的最终设备地址选择清理器。
        auto id = addr.get_device_id();
        assert(id < cleaners_by_device_id.size());
        auto cleaner = cleaners_by_device_id[id];
        assert(cleaner);
        // 只确认对应层的物理分配，不改变预计用量的预留。
        cleaner->commit_space_used(addr, len);
      }
    }

    // 后台驱逐策略仅干预具有冷层的分段主层。
    rewrite_gen_t adjust_generation(rewrite_gen_t gen) {
      if (has_cold_tier() &&
          get_main_backend_type() == backend_type_t::SEGMENTED) {
        // 满足条件时按当前驱逐模式修正迁移目标。
        return eviction_state.adjust_generation_with_eviction(gen);
      } else {
        // 其余布局保持调用方给出的重写代次。
        return gen;
      }
    }


    // 取冷层编号集合的第一项，调用前须确认存在冷层。
    device_id_t get_cold_device_id() const {
      assert(has_cold_tier());
      return *cold_cleaner->get_device_ids().begin();
    }

    // 尝试联合预留，失败时等待后台释放空间并重新检查。
    seastar::future<> reserve_projected_usage(io_usage_t usage);

    // 不允许等待的提交路径只尝试一次，失败后不保留部分额度。
    bool try_reserve_projected_usage(const io_usage_t &usage) {
      // 运行或暂停之前尚未启用空间节流，直接允许继续。
      if (!is_ready()) {
        return true;
      }
      // 一次取得日志和两层设备的独立申请结果。
      auto res = try_reserve_io(usage);
      // 任一份额不足都视为整组失败，先归还已成功部分再返回假。
      if (!res.is_successful()) {
        abort_io_usage(usage, res);
        return false;
      }
      // 成功后由调用方在提交作用域结束时释放预算。
      return true;
    }

    // 按申请时相同的三项用量释放成功持有的联合预留。
    void release_projected_usage(const io_usage_t &usage) {
      // 只在已启用预留的阶段执行归还。
      if (is_ready()) {
        // 日志内联预算和主层设备预算分别归还，二者不能互相替代。
        trimmer->release_inline_usage(usage.inline_usage);
        main_cleaner->release_projected_usage(usage.cleaner_usage.main_usage);
        // 只有配置冷层才有独立的冷层预留可释放。
        if (has_cold_tier()) {
          cold_cleaner->release_projected_usage(usage.cleaner_usage.cold_ool_usage);
        }
      }
    }

    // 唤醒并等待运行中的回收与升层任务，避免关闭后继续使用设备。
    seastar::future<> stop_background();
    // 主层与日志使用相同后端，冷层需单独查询。
    backend_type_t get_main_backend_type() const {
      return get_backend_type();
    }

    // Testing interfaces

    bool check_usage() {
      return main_cleaner->check_usage(has_cold_tier()) &&
        (!has_cold_tier() || cold_cleaner->check_usage(true));
    }

    seastar::future<> run_until_halt();

    // 暂停后供分片主动回收使用，退出依据是主清理器的清理条件。
    seastar::future<> run_cleaner_until_done();

    // 裁剪器或主清理器缺失时，后台尚不能提供完整的后端信息。
    bool is_no_background() const {
      return !trimmer || !main_cleaner;
    }

    // 双层看冷层、单层看主层，存活比例达到百分之九十九即判满。
    bool is_full() const {
      // 双层以最终承载数据的冷层判断，热层压力另由驱逐处理。
      if (has_cold_tier()) {
        return cold_cleaner->get_alive_ratio() >= 0.99;
      }
      return main_cleaner->get_alive_ratio() >= 0.99;
    }

    // 只读借用主清理器，初始化完成前可能为空。
    const AsyncCleaner* get_main_cleaner() const {
      return main_cleaner.get();
    }

    // 仅在常驻循环运行且当前确有后台需求时发出唤醒。
    void maybe_wake_background() final {
      // 停止或暂停后不再调度常驻循环。
      if (!is_running()) {
        return;
      }
      // 先刷新驱逐判断，再决定是否兑现休眠通知。
      if (background_should_run()) {
        do_wake_background();
      }
    }

    // 多个分配调用者可以等待同一轮空间放行信号。
    seastar::future<> wait_background() {
      // 只在首个等待者到来时建立承诺，后续等待者复用。
      if (!blocking_io) {
        blocking_io = seastar::shared_promise<>();
      }
      // 返回的是重试机会，调用者尚未取得所需字节额度。
      return blocking_io->get_shared_future();
    }

  protected:
    // 供监听接口判断就绪阶段，暂停态仍满足就绪条件。
    state_t get_state() const final {
      return state;
    }

    // 日志或设备空间变化时重新检查所有阻塞条件。
    void maybe_wake_blocked_io() final;

    // 升层通知独立于普通回收通知，只有候选满足条件才唤醒。
    void maybe_wake_promote() final {
      // 就绪前不能依赖候选表触发迁移。
      if (!is_ready()) {
        return;
      }
      // 单层没有候选表，双层也须有待提升的数据。
      if (pinboard && pinboard->should_promote()) {
        do_wake_promote();
      }
    }

  private:
    // reserve helpers
    // 按字节尝试预留冷层空间，单层只允许零需求。
    bool try_reserve_cold(std::size_t usage);
    // 查询并预占主层可供当前操作使用的空间。
    bool try_reserve_main(std::size_t usage);
    // 用申请结果控制是否归还冷层预算。
    void abort_cold_usage(std::size_t usage, bool success);
    // 主层申请未成功时跳过归还，避免多释放。
    void abort_main_usage(std::size_t usage, bool success);

    // 分别取得两层设备的申请结果，供上游判断受阻层次。
    reserve_cleaner_result_t try_reserve_cleaner(const cleaner_usage_t &usage);
    // 对照各层结果回滚设备预算，不触碰日志额度。
    void abort_cleaner_usage(const cleaner_usage_t &usage,
                             const reserve_cleaner_result_t &result);

    // 前台申请额外包含日志内联预算。
    reserve_io_result_t try_reserve_io(const io_usage_t &usage);
    // 逐项撤销联合申请中实际成功的份额。
    void abort_io_usage(const io_usage_t &usage,
                        const reserve_io_result_t &result);

    // 运行状态与主循环完成结果必须配对，便于停止时接管等待。
    bool is_running() const {
      // 已运行时必须持有可等待的主循环结果。
      if (state == state_t::RUNNING) {
        assert(process_join);
        return true;
      } else {
        // 非运行态不应再由成员持有主循环完成结果。
        assert(!process_join);
        return false;
      }
    }

    void log_state(const char *caller) const;

    // 常驻任务在后台周期与休眠等待之间切换。
    seastar::future<> run();

    // 唤醒当前休眠的后台任务，正在执行时无需累积通知。
    void do_wake_background() {
      // 只有存在等待承诺时才兑现，随即清空以免下次重复通知。
      if (blocking_background) {
	blocking_background->set_value();
	blocking_background = std::nullopt;
      }
    }

    // 单独唤醒升层循环，无候选时它会重新等待。
    void do_wake_promote() {
      // 一次唤醒只对应当前承诺，后续等待会创建新承诺。
      if (blocking_promote) {
        blocking_promote->set_value();
        blocking_promote = std::nullopt;
      }
    }

    // background_should_run() should be atomic with do_background_cycle()
    // to make sure the condition is consistent.
    // 汇总两层清理、日志裁剪和逻辑降层需求。
    bool background_should_run() {
      assert(is_ready());
      // 先按主层占用更新模式，后续快速驱逐判断必须看到新值。
      maybe_update_eviction_mode();
      // 任一工作源需要推进即可启动一个后台周期。
      return main_cleaner_should_run()
        || cold_cleaner_should_run()
        || trimmer->should_trim()
        || demote_should_run();
    }

    // 快速驱逐要求有冷层，且主层可清理或逻辑桶有可降层数据。
    bool main_cleaner_should_fast_evict() const {
      return has_cold_tier() &&
          (main_cleaner->can_clean_space() ||
           (logical_bucket && logical_bucket->could_demote())) &&
         eviction_state.is_fast_mode();
    }

    // 常规清理阈值未触发时，快速驱逐仍可要求主层工作。
    bool main_cleaner_should_run() const {
      assert(is_ready());
      return main_cleaner->should_clean_space() ||
        main_cleaner_should_fast_evict();
    }

    // 冷层存在且自身需要清理时才主动调度冷层。
    bool cold_cleaner_should_run() const {
      assert(is_ready());
      return has_cold_tier() &&
        cold_cleaner->should_clean_space();
    }

    // 降层首先要有可迁移对象，快速模式可越过普通降层触发条件。
    bool demote_should_run() const {
      return has_cold_tier() &&
        logical_bucket->could_demote() &&
        (eviction_state.is_fast_mode() ||
         logical_bucket->should_demote());
    }

    // 日志或任一设备层仍有阻塞压力时，不通知前台重试。
    bool should_block_io() const {
      assert(is_ready());
      // 先查日志和主层，只在冷层存在时才检查它的清理压力。
      return trimmer->should_block_io_on_trim() ||
             main_cleaner->should_block_io_on_clean() ||
             (has_cold_tier() &&
              cold_cleaner->should_block_io_on_clean());
    }

    // 双层布局根据主层原始空间使用比例调整驱逐力度。
    void maybe_update_eviction_mode() {
      if (has_cold_tier()) {
        // 这里使用主层统计的原始空间占比，与判满时的存活比例来源不同。
        auto main_alive_ratio = main_cleaner->get_stat().get_used_raw_ratio();
        eviction_state.maybe_update_eviction_mode(main_alive_ratio);
      }
    }

    // 保留上一轮驱逐模式，使阈值之间的转换具有滞回。
    struct eviction_state_t {
      // 模式按驱逐力度递增排列，更新逻辑依赖枚举的大小关系。
      enum class eviction_mode_t {
        // 停止模式在代次调整时拦住刚好到达首个冷代的重写。
        STOP,     // generation greater than or equal to MIN_COLD_GENERATION
                  // will be set to MIN_COLD_GENERATION - 1, which means
                  // no extents will be evicted.
        // 常规模式沿用传入代次。
        DEFAULT,  // generation incremented with each rewrite. Extents will
                  // be evicted when generation reaches MIN_COLD_GENERATION.
        // 快速模式把符合条件的热层重写直接推到首个冷代。
        FAST,     // map all generations located in
                  // [MIN_REWRITE_GENERATION, MIN_COLD_GENERATIOIN) to
                  // MIN_COLD_GENERATION.
      };

      // 当前驱逐模式跨周期间保留，由主层使用比例驱动。
      eviction_mode_t eviction_mode;
      // 占用降到此比例或更低时停止驱逐。
      double stop_evict_ratio;
      // 从停止转为常规需超过此值，快速退回常规则要降到此值或以下。
      double default_evict_ratio;
      // 只有严格超过这一比例才进入快速模式。
      double fast_evict_ratio;
      // 热层代数同时给出首个冷代编号。
      rewrite_gen_t hot_tier_generations;

      // 校验三个比例的范围和顺序，从停止模式开始决策。
      void init(double stop_ratio,
                double default_ratio,
                double fast_ratio,
                rewrite_gen_t hot_tier_generations) {
        // 比例限定在零到一之间，阈值严格递增以保留转换区间。
        ceph_assert(0 <= stop_ratio);
        ceph_assert(stop_ratio < default_ratio);
        ceph_assert(default_ratio < fast_ratio);
        ceph_assert(fast_ratio <= 1);
        // 初始不主动驱逐，后续由主层使用率触发转换。
        eviction_mode = eviction_mode_t::STOP;
        // 分别保存停止、常规和快速三条边界。
        stop_evict_ratio = stop_ratio;
        default_evict_ratio = default_ratio;
        fast_evict_ratio = fast_ratio;
        // 保留冷热层分界，供重写目标代次换算。
        this->hot_tier_generations = hot_tier_generations;
      }

      // 判断当前是否阻止重写跨过热层末代。
      bool is_stop_mode() const {
        return eviction_mode == eviction_mode_t::STOP;
      }

      // 判断是否按调用方给出的代次正常迁移。
      bool is_default_mode() const {
        return eviction_mode == eviction_mode_t::DEFAULT;
      }

      // 快速模式允许提前触发清理和降层。
      bool is_fast_mode() const {
        return eviction_mode == eviction_mode_t::FAST;
      }

      // 仅改变特定边界上的重写代次，其他目标保持原值。
      rewrite_gen_t adjust_generation_with_eviction(rewrite_gen_t gen) {
        rewrite_gen_t ret = gen;
        switch(eviction_mode) {
        // 停止模式只回退恰好等于首个冷代的目标，更高冷代不会被拉回。
        case eviction_mode_t::STOP:
          if (gen == hot_tier_generations) {
            // 将本次即将跨层的重写留在热层最后一代。
            ret = hot_tier_generations - 1;
          }
          break;
        // 常规模式不在这里额外增加代次。
        case eviction_mode_t::DEFAULT:
          break;
        // 快速模式只提前迁出达到最小重写代的热层区间。
        case eviction_mode_t::FAST:
          if (gen >= MIN_REWRITE_GENERATION && gen < hot_tier_generations) {
            // 直接选择首个冷代，跳过其余热层重写代次。
            ret = hot_tier_generations;
          }
          break;
        default:
          // 未定义的驱逐模式无法确定目标，立即终止。
          ceph_abort_msg("impossible");
        }
        return ret;
      }

      // We change the state of eviction_mode according to the alive ratio
      // of the main cleaner.
      //
      // Use A, B, C, D to represent the state of alive ratio:
      //   A: alive ratio <= stop_evict_ratio
      //   B: alive ratio <= default_evict_ratio
      //   C: alive ratio <= fast_evict_ratio
      //   D: alive ratio >  fast_evict_ratio
      //
      // and use X, Y, Z to shorten the state of eviction_mode_t:
      //   X: STOP
      //   Y: DEFAULT
      //   Z: FAST
      //
      // Then we can use a form like (A && X) to describe the current state
      // of the main cleaner, which indicates the alive ratio is less than or
      // equal to stop_evict_ratio and current eviction mode is STOP.
      //
      // all valid state transitions show as follow:
      //   (A && X) => (B && X) => (C && Y) => (D && Z) =>
      //   (C && Z) => (B && Y) => (A && X)
      //                      `--> (C && Y) => ...
      //
      // when the system restarts, the init state is (_ && X), the
      // transitions should be:
      // (_ && X) -> (A && X) => normal transition
      //          -> (B && X) => normal transition
      //          -> (C && X) => (C && Y) => normal transition
      //          -> (D && X) => (D && Z) => normal transition
      // 按当前占用和上次模式决定转换，避免单个阈值附近频繁切换。
      void maybe_update_eviction_mode(double main_alive_ratio) {
        // 达到停止线或更低时，无论之前是什么模式都停止驱逐。
        if (main_alive_ratio <= stop_evict_ratio) {
          eviction_mode = eviction_mode_t::STOP;
        } else if (main_alive_ratio <= default_evict_ratio) {
          // 在停止线与常规线之间仅将快速降至常规，原有停止状态保持。
          if (eviction_mode > eviction_mode_t::DEFAULT) {
            eviction_mode = eviction_mode_t::DEFAULT;
          }
        } else if (main_alive_ratio <= fast_evict_ratio) {
          // 高于常规线但未超过快速线时只提升停止模式，已在快速模式则保持。
          if (eviction_mode < eviction_mode_t::DEFAULT) {
            eviction_mode = eviction_mode_t::DEFAULT;
          }
        } else {
          // 严格超过快速线才无条件切换到快速驱逐。
          assert(main_alive_ratio > fast_evict_ratio);
          eviction_mode = eviction_mode_t::FAST;
        }
      }
    };

    // 执行一次裁剪或并发清理与降层，并在收尾时归还本轮预留。
    seastar::future<> do_background_cycle();
    // 双层独立运行升层循环，主层预算不足时等待下一次通知。
    seastar::future<> run_promote();

    void register_metrics(store_index_t store_index);

    struct {
      uint64_t io_blocking_num = 0;
      uint64_t io_count = 0;
      uint64_t io_blocked_count = 0;
      uint64_t io_blocked_count_trim = 0;
      uint64_t io_blocked_count_clean = 0;
      uint64_t io_retried_blocked_count_trim = 0;
      uint64_t io_retried_blocked_count_clean = 0;
      uint64_t io_blocked_sum = 0;
      uint64_t io_blocked_time = 0;
    } stats;
    seastar::metrics::metric_group metrics;

    // 持有日志裁剪器，负责内联额度和日志尾部推进。
    JournalTrimmerImplRef trimmer;
    // 持有主层清理器，单层时也由它接收全部空间更新。
    AsyncCleanerRef main_cleaner;
    // 借用缓存的升层候选表，单层时保持为空。
    ExtentPinboard *pinboard = nullptr;
    // 双层布局持有按逻辑地址组织的降层候选索引。
    LogicalBucketRef logical_bucket;
    // 每轮降层申请的冷层字节上限，初始化前为零。
    std::size_t logical_bucket_demote_size_per_cycle = 0;

    /*
     * cold tier (optional, see has_cold_tier())
     */
    // 可选冷层清理器，空指针表示没有第二层。
    AsyncCleanerRef cold_cleaner;
    // 双层按设备编号索引实际清理器，未注册槽为空。
    std::vector<AsyncCleaner*> cleaners_by_device_id;

    // 持有常驻主循环的完成结果，停止时移出等待。
    std::optional<seastar::future<>> process_join;
    // 主循环空闲时保存一次性通知，唤醒后立即清空。
    std::optional<seastar::promise<>> blocking_background;
    // 多个空间等待者共享同一次放行信号，之后各自复查。
    std::optional<seastar::shared_promise<>> blocking_io;
    // Set by maybe_wake_blocked_io() whenever it actually unblocks a
    // user IO; consumed by run() to yield exactly once on that edge,
    // giving the woken continuation a chance to retry the reservation
    // before the next background cycle.
    // 前台被唤醒后置位，由主循环清除并让出一次执行权。
    bool pending_user_io_wake = false;
    // 保存升层循环的完成结果，单层启动时只设就绪占位。
    std::optional<seastar::future<>> promote_process_join;
    // 升层循环没有候选或主层额度不足时等待此通知。
    std::optional<seastar::promise<>> blocking_promote;
    bool is_running_until_halt = false;
    // 从停止开始，经挂载和空间扫描进入运行，暂停后仍可显式清理。
    state_t state = state_t::STOP;
    // 双层共享的驱逐模式决定主层清理与跨层重写策略。
    eviction_state_t eviction_state;

    enum class ForceProcessState : uint8_t{
      STOP,
      TRIM,
      CLEAN,
    };
    bool test_workload = false;
    double write_through_probability = 0;
    ForceProcessState force_process_state = ForceProcessState::STOP;
    ForceProcessState last_process_state = ForceProcessState::STOP;
    seastar::timer<seastar::steady_clock_type> force_background_timer;
    int force_process_half_life;

    void set_next_force_process() {
      assert(test_workload);
      force_background_timer.rearm(
        seastar::steady_clock_type::now() +
        std::chrono::seconds(force_process_half_life));
    }

    void wake_half_life() {
      assert(test_workload);
      if (last_process_state == ForceProcessState::TRIM) {
        force_process_state = ForceProcessState::CLEAN;
      } else {
        force_process_state = ForceProcessState::TRIM;
      }

      do_wake_background();
    }

    void maybe_reschedule_force_process() {
      if (unlikely(test_workload &&
                   force_process_state != ForceProcessState::STOP)) {
        last_process_state = force_process_state;
        force_process_state = ForceProcessState::STOP;
        set_next_force_process();
      }
    }

    bool should_force_trim() const {
      return test_workload && force_process_state == ForceProcessState::TRIM;
    }

    bool should_force_clean() const {
      return test_workload && force_process_state == ForceProcessState::CLEAN;
    }

    bool force_run_background() const {
      return test_workload && force_process_state != ForceProcessState::STOP
        && (logical_bucket && logical_bucket->could_demote());
    }
    friend class ::transaction_manager_test_t;
  };

  // 独占实际写入器对象，保证各代次表中的借用指针有效。
  std::vector<ExtentOolWriterRef> writer_refs;
  // 以换算后的代次为下标，同层随机块代次可指向同一写入器。
  std::vector<ExtentOolWriter*> data_writers_by_gen;
  // gen 0 METADATA writer is the journal writer
  // 元数据另设索引，使分段后端能把两类数据写到不同段。
  std::vector<ExtentOolWriter*> md_writers_by_gen;
  // 持有带宽桶，双层按缓存、数据的顺序创建。
  std::vector<TokenBucketRef> token_buckets;

  // 按物理设备编号直接定位设备，空槽表示尚未登记。
  std::vector<Device*> devices_by_id;
  // 借用唯一主设备，用来查询块大小及设备能力。
  Device* primary_device = nullptr;
  // 保存登记过的实例数，与编号索引的容量分开。
  std::size_t num_devices = 0;

  // without cold tier, the largest generation is less than hot_tier_generations
  // 热层代数决定最后热代及首个冷代的分界。
  const rewrite_gen_t hot_tier_generations = NULL_GENERATION;
  // 存在冷层时将其代数计入可用重写范围。
  const rewrite_gen_t cold_tier_generations = NULL_GENERATION;
  // 初始化后保存可用的最大代次编号，重写时在此封顶。
  rewrite_gen_t dynamic_max_rewrite_generation = NULL_GENERATION;
  // 负责后台周期、前台空间预留和清理器生命周期。
  BackgroundProcess background_process;
  // 将存储实例索引传递给各写入器和后台组件。
  store_index_t store_index = 0;
  // TODO: drop once paddr->journal_seq_t is introduced
  // 所有行外段共用序号来源，独立于事务日志段。
  SegmentSeqAllocatorRef ool_segment_seq_allocator;
  // 单个数据区间的最大字节数，零表示不按此项切分。
  extent_len_t max_data_allocation_size = 0;
  // 双层数据达到此字节数时选直写策略。
  std::size_t write_through_size = 0;
  bool test_workload = false;
  double write_through_probability = 0;

  friend class ::transaction_manager_test_t;
  friend class Cache;
};

// 事务管理器独占放置管理器，缓存借用其分配和读写接口。
using ExtentPlacementManagerRef = std::unique_ptr<ExtentPlacementManager>;

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::io_usage_t> : fmt::ostream_formatter {};
#endif
