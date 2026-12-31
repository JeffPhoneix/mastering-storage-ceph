// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <chrono>
#include <seastar/core/sleep.hh>

#include "crimson/os/seastore/extent_placement_manager.h"

#include "crimson/common/errorator-utils.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_epm);

namespace crimson::os::seastore {

// 每个分段写入器固定服务一个类别和代次，多个写入器共用段序号分配器。
SegmentedOolWriter::SegmentedOolWriter(
  store_index_t store_index,
  data_category_t category,
  rewrite_gen_t gen,
  SegmentProvider& sp,
  SegmentSeqAllocator &ssa,
  TokenBucket &bucket)
  : store_index(store_index),
    // 由指定层的段提供者分配行外段，类别和代次随段记录。
    segment_allocator(nullptr, category, gen, sp, ssa),
    // 用在途深度、批容量、刷写字节数和期望填充率约束记录提交。
    record_submitter(crimson::common::get_conf<uint64_t>(
                       "seastore_journal_iodepth_limit"),
                     crimson::common::get_conf<uint64_t>(
                       "seastore_journal_batch_capacity"),
                     crimson::common::get_conf<Option::size_t>(
                       "seastore_journal_batch_flush_size"),
                     crimson::common::get_conf<double>(
                       "seastore_journal_batch_preferred_fullness"),
                     segment_allocator),
    // 借用管理器持有的令牌桶，同桶写入器共同消耗带宽。
    token_bucket(bucket)
{
}

// 将一条行外记录交给提交器，先确定区间地址，再等待写入结果。
SegmentedOolWriter::alloc_write_ertr::future<>
SegmentedOolWriter::write_record(
  Transaction& t,
  record_t&& record,
  std::list<LogicalCachedExtentRef>&& extents,
  bool with_atomic_roll_segment)
{
  LOG_PREFIX(SegmentedOolWriter::write_record);
  // 待回填列表必须非空且与记录中的完整区间逐项对应。
  assert(extents.size());
  assert(extents.size() == record.extents.size());
  // 增量属于事务日志，不能混入这批连续的行外数据。
  assert(!record.deltas.size());

  // account transactional ool writes before write()
  // 按提交前的记录大小累计事务开销，失败时这里没有冲销统计。
  auto& stats = t.get_ool_write_stats();
  stats.extents.num += extents.size();
  // 数据字节数与未对齐的元数据开销分别记账。
  stats.extents.bytes += record.size.dlength;
  stats.md_bytes += record.size.get_raw_mdlength();
  stats.num_records += 1;

  // 提交器同时返回预计起点和完成通知，紧接换段时由换段路径接管等待者。
  auto ret = record_submitter.submit(
    std::move(record),
    with_atomic_roll_segment);
  DEBUGT("{} start at {} with {} extents ...",
         t, segment_allocator.get_name(),
         ret.record_base_regardless_md,
         extents.size());
  // 行外记录不写前置元数据，首个区间从提交器给出的起点开始。
  paddr_t extent_addr = ret.record_base_regardless_md.offset;
  // 按装入记录的顺序回填，顺序改变会让逻辑区间指向其他数据。
  for (auto& extent : extents) {
    TRACET("{} extent will be written at {} -- {}",
           t, segment_allocator.get_name(),
           extent_addr, *extent);
    // 事务先从写集合移除旧键，再以绝对地址重插并标记映射待更新。
    t.update_delayed_ool_extent_addr(extent, extent_addr);
    // 在同一段内按本项字节长度推进到下一项。
    extent_addr = extent_addr.as_seg_paddr().add_offset(
        extent->get_length());
  }
  // 只有写入成功才核对实际位置，失败沿返回的异步结果传播。
  return std::move(ret.future
  ).safe_then([this, FNAME, &t,
               record_base=ret.record_base_regardless_md
              ](record_locator_t ret) {
    TRACET("{} finish {}=={}",
           t, segment_allocator.get_name(), ret, record_base);
    // ool won't write metadata, so the paddrs must be equal
    // 实际数据基址必须与先前用于回填的地址一致。
    assert(ret.record_block_base == record_base.offset);
  });
}

// 从待写列表头组装记录，跨越换段或满批边界时续写剩余项。
SegmentedOolWriter::alloc_write_iertr::future<>
SegmentedOolWriter::do_write(
  Transaction& t,
  std::list<CachedExtentRef>& extents)
{
  LOG_PREFIX(SegmentedOolWriter::do_write);
  // 调用方已过滤空列表，重入时也必须还有待写项。
  assert(!extents.empty());
  // 提交器换段或等待刷写期间不能试算新记录。
  if (!record_submitter.is_available()) {
    DEBUGT("{} extents={} wait ...",
           t, segment_allocator.get_name(),
           extents.size());
    // 将可用性等待纳入事务中断范围，期间保留原列表。
    return trans_intr::make_interruptible(
      record_submitter.wait_available()
    ).si_then([this, &t, &extents] {
      // 其他提交也可能被唤醒，重新检查可用性后再组批。
      return do_write(t, extents);
    });
  }
  // 按事务来源构造行外记录，另存同序对象引用用于地址回填。
  record_t record(record_type_t::OOL, t.get_src());
  std::list<LogicalCachedExtentRef> pending_extents;
  // 本次组批只取一次时间，供没有修改时间的区间共用。
  auto commit_time = seastar::lowres_system_clock::now();

  // 每轮先试算队首区间，只有真正装入记录后才移除它。
  for (auto it = extents.begin(); it != extents.end();) {
    auto& ext = *it;
    // 延迟写入需要逻辑地址和可更新映射的逻辑对象。
    assert(ext->is_logical());
    auto extent = ext->template cast<LogicalCachedExtent>();
    // 在大小副本上计入候选数据，换段时原记录仍可直接提交。
    record_size_t wouldbe_rsize = record.size;
    wouldbe_rsize.account_extent(extent->get_bptr().length());
    using action_t = journal::RecordSubmitter::action_t;
    // 提交器结合当前批和段剩余空间判断能否容纳候选项。
    action_t action = record_submitter.check_action(wouldbe_rsize);
    // 装入候选项会跨段，保留该项供新段重新试算。
    if (action == action_t::ROLL) {
      auto num_extents = pending_extents.size();
      DEBUGT("{} extents={} submit {} extents and roll, unavailable ...",
             t, segment_allocator.get_name(),
             extents.size(), num_extents);
      // 若第一项就放不下，只换段即可，无须写空记录。
      auto fut_write = alloc_write_ertr::now();
      // 已收集的前缀仍能放入旧段，必须在切换前提交。
      if (num_extents > 0) {
        assert(record_submitter.check_action(record.size) !=
               action_t::ROLL);
        // 指明随后立即换段，避免满载时另启一条等待刷写的路径。
        fut_write = write_record(
            t, std::move(record), std::move(pending_extents),
            true/* with_atomic_roll_segment */);
      }
      // 先发起换段以推动旧批刷写，再等待前缀写入的结果。
      return trans_intr::make_interruptible(
        record_submitter.roll_segment(
        ).safe_then([fut_write=std::move(fut_write)]() mutable {
          // 换段成功后仍须传播旧记录可能发生的写错误。
          return std::move(fut_write);
        })
      ).si_then([this, &t, &extents] {
        // 两步成功后从刚才未消费的候选项继续。
        return do_write(t, extents);
      });
    }

    TRACET("{} extents={} add extent to record -- {}",
           t, segment_allocator.get_name(),
           extents.size(), *extent);
    ceph::bufferlist bl;
    // 准备区间的写出内容，再把缓冲区引用加入记录。
    extent->prepare_write();
    bl.append(extent->get_bptr());
    // 试算长度与实际数据长度必须一致，否则后续物理偏移会错位。
    assert(bl.length() == extent->get_length());
    auto modify_time = extent->get_modify_time();
    // 保留已有修改时间，只为未设置时间的区间补值。
    if (modify_time == NULL_TIME) {
      modify_time = commit_time;
    }
    // 将类型、逻辑地址、数据和修改时间作为同一条目加入记录。
    record.push_back(
      extent_t{
        extent->get_type(),
        extent->get_laddr(),
        std::move(bl)},
      modify_time);
    // 同步维护回填顺序，移除输入引用后对象仍由待写列表持有。
    pending_extents.push_back(extent);
    it = extents.erase(it);

    // 用真实记录复核试算结果，满批时立即交给提交器。
    assert(record_submitter.check_action(record.size) == action);
    if (action == action_t::SUBMIT_FULL) {
      DEBUGT("{} extents={} submit {} extents ...",
             t, segment_allocator.get_name(),
             extents.size(), pending_extents.size());
      // 等待当前记录写完，失败或事务中断都不会进入后续组批。
      return trans_intr::make_interruptible(
        write_record(t, std::move(record), std::move(pending_extents))
      ).si_then([this, &t, &extents] {
        // 只有剩余列表非空才递归，恰好满批时直接结束。
        if (!extents.empty()) {
          return do_write(t, extents);
        } else {
          return alloc_write_iertr::now();
        }
      });
    }
    // SUBMIT_NOT_FULL: evaluate the next extent
  }

  auto num_extents = pending_extents.size();
  DEBUGT("{} submit the rest {} extents ...",
         t, segment_allocator.get_name(),
         num_extents);
  // 到达列表尾部时还有一个未触发满批提交的非空前缀。
  assert(num_extents > 0);
  // 将尾批的完成通知直接交回上层，避免遗留未提交数据。
  return trans_intr::make_interruptible(
    write_record(t, std::move(record), std::move(pending_extents)));
}

// 为同一写入器的整组区间申请带宽，并让关闭操作等待这次写入。
SegmentedOolWriter::alloc_write_iertr::future<>
SegmentedOolWriter::alloc_write_ool_extents(
  Transaction& t,
  std::list<CachedExtentRef>& extents)
{
  // 空组无需进入关闭门控或等待令牌。
  if (extents.empty()) {
    co_return;
  }
  // 门控计数覆盖限速等待和所有续写步骤，退出时自动释放。
  co_await seastar::with_gate(
    write_guard,
    [this, &t, &extents] -> alloc_write_iertr::future<> {
    uint64_t size = 0;
    // 在组批消耗列表前按完整区间长度累计一次字节预算。
    for (auto &e : extents) {
      size += e->get_length();
    }
    try {
      // 可中断地等待整组配额，成功消耗的令牌靠定时器补充。
      co_await trans_intr::make_interruptible(
        token_bucket.get(size));
      // 保持事务和列表引用有效直到最后一批结束。
      co_await do_write(t, extents);
    } catch (...) {
      // 等待或写入抛错时按申请量返还令牌，继续向上抛出原异常。
      token_bucket.release(size);
      throw;
    }
  });
}

// 按主层和可选冷层的实际后端建立写入器索引，再移交后台组件的所有权。
void ExtentPlacementManager::init(
    JournalTrimmerImplRef &&trimmer,
    AsyncCleanerRef &&cleaner,
    AsyncCleanerRef &&cold_cleaner,
    ExtentPinboard *pinboard)
{
  LOG_PREFIX(ExtentPlacementManager::init);
  // 写入器由引用容器独占，各代次表只保存借用指针。
  writer_refs.clear();
  // 代次从零起算，单层上限是热层代数减一。
  dynamic_max_rewrite_generation = hot_tier_generations - 1;
  // 只有实际提供冷层清理器才扩展可用代次范围。
  if (cold_cleaner) {
    dynamic_max_rewrite_generation = hot_tier_generations + cold_tier_generations - 1;
  }
  DEBUG("dynamic_max_rewrite_generation: {}, "
        "hot_tier_generations{} , cold_tier_generations {}",
        dynamic_max_rewrite_generation, hot_tier_generations,
        cold_tier_generations);
  // 最大代次须为后续重写留出空间。
  ceph_assert(dynamic_max_rewrite_generation > MIN_REWRITE_GENERATION);

  // 分开读取缓存设备与数据设备的带宽预算。
  auto cache_bw_limit = crimson::common::get_conf<
    Option::size_t>("seastore_cache_device_bw_throttle");
  auto data_bw_limit = crimson::common::get_conf<
    Option::size_t>("seastore_data_device_bw_throttle");

  // 双层先启动缓存桶再启动数据桶，下方构造写入器均取末尾的桶。
  if (cold_cleaner) {
    token_buckets.emplace_back(std::make_unique<TokenBucket>(cache_bw_limit));
    token_buckets.back()->start();
    token_buckets.emplace_back(std::make_unique<TokenBucket>(data_bw_limit));
    token_buckets.back()->start();
  } else {
    // 单层只配置数据设备桶，限额为零时不限速。
    token_buckets.emplace_back(std::make_unique<TokenBucket>(data_bw_limit));
    token_buckets.back()->start();
  }

  // 主层按日志裁剪器的后端选型，并核对清理器的具体类型。
  if (trimmer->get_backend_type() == backend_type_t::SEGMENTED) {
    DEBUG("initiating SegmentCleaner");
    auto segment_cleaner = dynamic_cast<SegmentCleaner*>(cleaner.get());
    ceph_assert(segment_cleaner != nullptr);
    // 对最大代次的后一位换算下标，得到包含冷层的总槽数。
    auto num_writers = generation_to_writer(dynamic_max_rewrite_generation + 1);
    DEBUG("num_writers {}", num_writers);

    // DATA
    // 数据表先留出全部槽位，本轮只填热层的行外代次。
    data_writers_by_gen.resize(num_writers, nullptr);
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      // 每个热层数据代次单独持有分段写入器，共享行外段序号。
      writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
	    data_category_t::DATA, gen, *segment_cleaner,
            *ool_segment_seq_allocator, *token_buckets.back()));
      // 以代次换算的下标关联刚创建的对象。
      data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }

    // METADATA
    // 元数据与数据使用不同段，即使代次相同也独立组批。
    md_writers_by_gen.resize(num_writers, {});
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      // 元数据写入器仍向同一主层清理器申请段。
      writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
	    data_category_t::METADATA, gen, *segment_cleaner,
            *ool_segment_seq_allocator, *token_buckets.back()));
      md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }

    // 遍历主层段管理器，登记物理地址可寻址的设备。
    for (auto *device : segment_cleaner->get_segment_manager_group()
				       ->get_segment_managers()) {
      add_device(device);
    }
  } else {
    DEBUG("initiating RBMCleaner cleaner");
    // 另一种主层实现必须提供随机块分配和回收接口。
    assert(trimmer->get_backend_type() == backend_type_t::RANDOM_BLOCK);
    auto rb_cleaner = dynamic_cast<RBMCleaner*>(cleaner.get());
    ceph_assert(rb_cleaner != nullptr);
    auto num_writers = generation_to_writer(dynamic_max_rewrite_generation + 1);
    DEBUG("num_writers {}", num_writers);
    // 两张表都为可用代次预留位置，但本层只创建一个随机块写入器。
    data_writers_by_gen.resize(num_writers, nullptr);
    md_writers_by_gen.resize(num_writers, {});
    writer_refs.emplace_back(std::make_unique<RandomBlockOolWriter>(
	    rb_cleaner, *token_buckets.back()));
    // TODO: implement eviction in RBCleaner and introduce further writers
    // 数据和元数据的初始行外代次共用同一对象。
    data_writers_by_gen[generation_to_writer(OOL_GENERATION)] = writer_refs.back().get();
    md_writers_by_gen[generation_to_writer(OOL_GENERATION)] = writer_refs.back().get();
    // 从每个块管理器取出底层设备加入读路径索引。
    for (auto *rb : rb_cleaner->get_rb_group()->get_rb_managers()) {
      add_device(rb->get_device());
    }
    // 热层其余数据代次也复用该写入器。
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }
    // 元数据同样按代次查表，多个槽可以指向同一实例。
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }
  }

  // 冷层独立检查后端，不能根据主层类型推断。
  if (cold_cleaner) {
    if (cold_cleaner->get_backend_type() == backend_type_t::SEGMENTED) {
      auto cold_segment_cleaner = static_cast<SegmentCleaner*>(cold_cleaner.get());
      // 冷层数据从热层代数对应的首个冷代开始，包含动态上限。
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
              data_category_t::DATA, gen, *cold_segment_cleaner,
              *ool_segment_seq_allocator, *token_buckets.back()));
        data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      // 冷层元数据按相同边界单独建段，避免混入数据写入流。
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
              data_category_t::METADATA, gen, *cold_segment_cleaner,
              *ool_segment_seq_allocator, *token_buckets.back()));
        md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      // 把冷层段设备纳入同一个设备编号空间。
      for (auto *device : cold_segment_cleaner->get_segment_manager_group()
                                              ->get_segment_managers()) {
        add_device(device);
      }
    } else {
      // 非分段冷层须由随机块清理器提供预分配地址。
      ceph_assert(cold_cleaner->get_backend_type() == backend_type_t::RANDOM_BLOCK);
      auto rb_cleaner = static_cast<RBMCleaner*>(cold_cleaner.get());
      ceph_assert(rb_cleaner);
      // 冷层各代共享自己的随机块写入器，与主层分开分配。
      writer_refs.emplace_back(std::make_unique<RandomBlockOolWriter>(rb_cleaner, *token_buckets.back()));
      // 填满冷层数据槽，确保最末代也有目标。
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      // 冷层元数据槽指向同一个块写入器。
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      // 登记冷层块设备以支持按物理地址读取。
      for (auto *rb : rb_cleaner->get_rb_group()->get_rb_managers()) {
        add_device(rb->get_device());
      }
     }
   }

  // 移动所有权前记下是否传入冷层，用于核对初始化结果。
  auto cold_cleaner_ = cold_cleaner.get();
  // 后台对象接管日志裁剪器和清理器，写入器继续借用其资源。
  background_process.init(std::move(trimmer),
                          std::move(cleaner),
                          std::move(cold_cleaner),
                          hot_tier_generations,
                          pinboard);
  // 主层必须可用，后台检测到的层数须与传入对象一致。
  ceph_assert(get_main_backend_type() != backend_type_t::NONE);
  if (cold_cleaner_) {
    ceph_assert(background_process.has_cold_tier());
  } else {
    ceph_assert(!background_process.has_cold_tier());
  }
}

// 主设备只能指定一次，且必须已经按设备编号注册。
void ExtentPlacementManager::set_primary_device(Device *device)
{
  ceph_assert(primary_device == nullptr);
  primary_device = device;
  // 校验编号对应同一个设备实例，避免主设备与读路径不一致。
  ceph_assert(devices_by_id[device->get_device_id()] == device);
}

device_stats_t
ExtentPlacementManager::get_device_stats(
  const writer_stats_t &journal_stats,
  bool report_detail,
  double seconds) const
{
  LOG_PREFIX(ExtentPlacementManager::get_device_stats);

  /*
   * RecordSubmitter::get_stats() isn't reentrant.
   * And refer to EPM::init() for the writers.
   */

  writer_stats_t main_stats = journal_stats;
  std::vector<writer_stats_t> main_writer_stats;
  using enum data_category_t;
  if (get_main_backend_type() == backend_type_t::SEGMENTED) {
    // 0. oolmdat
    main_writer_stats.emplace_back(
        get_writer(METADATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
    // 1. ooldata
    main_writer_stats.emplace_back(
        get_writer(DATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
    // 2. mainmdat
    main_writer_stats.emplace_back();
    for (rewrite_gen_t gen = MIN_REWRITE_GENERATION; gen < hot_tier_generations; ++gen) {
      const auto &writer = get_writer(METADATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      main_writer_stats.back().add(writer->get_stats());
    }
    main_stats.add(main_writer_stats.back());
    // 3. maindata
    main_writer_stats.emplace_back();
    for (rewrite_gen_t gen = MIN_REWRITE_GENERATION; gen < hot_tier_generations; ++gen) {
      const auto &writer = get_writer(DATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      main_writer_stats.back().add(writer->get_stats());
    }
    main_stats.add(main_writer_stats.back());
  } else { // RBM
    ceph_assert(get_main_backend_type() == backend_type_t::RANDOM_BLOCK);
    // In RBM, md_writer and data_wrtier share a single writer, so we only register
    // md_writer's writer here.
    main_writer_stats.emplace_back(
        get_writer(METADATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
  }

  writer_stats_t cold_stats = {};
  std::vector<writer_stats_t> cold_writer_stats;
  bool has_cold_tier = background_process.has_cold_tier();
  if (has_cold_tier) {
    // 0. coldmdat
    cold_writer_stats.emplace_back();
    for (rewrite_gen_t gen = hot_tier_generations;
        gen <= dynamic_max_rewrite_generation;
        ++gen) {
      const auto &writer = get_writer(METADATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      cold_writer_stats.back().add(writer->get_stats());
    }
    cold_stats.add(cold_writer_stats.back());
    // 1. colddata
    cold_writer_stats.emplace_back();
    for (rewrite_gen_t gen = hot_tier_generations;
        gen <= dynamic_max_rewrite_generation;
        ++gen) {
      const auto &writer = get_writer(DATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      cold_writer_stats.back().add(writer->get_stats());
    }
    cold_stats.add(cold_writer_stats.back());
  }

  if (report_detail && seconds != 0) {
    std::ostringstream oss;
    auto report_writer_stats = [seconds, &oss](
        const char* name,
        const writer_stats_t& stats) {
      oss << "\n" << name << ": " << writer_stats_printer_t{seconds, stats};
    };
    report_writer_stats("tier-main", main_stats);
    report_writer_stats("  inline", journal_stats);
    if (get_main_backend_type() == backend_type_t::SEGMENTED) {
      report_writer_stats("  oolmdat", main_writer_stats[0]);
      report_writer_stats("  ooldata", main_writer_stats[1]);
      report_writer_stats("  mainmdat", main_writer_stats[2]);
      report_writer_stats("  maindata", main_writer_stats[3]);
    } else { // RBM
      report_writer_stats("  ool", main_writer_stats[0]);
    }
    if (has_cold_tier) {
      report_writer_stats("tier-cold", cold_stats);
      report_writer_stats("  coldmdat", cold_writer_stats[0]);
      report_writer_stats("  colddata", cold_writer_stats[1]);
    }

    auto report_by_src = [seconds, has_cold_tier, &oss,
                          &journal_stats,
                          &main_writer_stats,
                          &cold_writer_stats](transaction_type_t src) {
      auto t_stats = get_by_src(journal_stats.stats_by_src, src);
      for (const auto &writer_stats : main_writer_stats) {
        t_stats += get_by_src(writer_stats.stats_by_src, src);
      }
      for (const auto &writer_stats : cold_writer_stats) {
        t_stats += get_by_src(writer_stats.stats_by_src, src);
      }
      if (src == transaction_type_t::READ) {
        ceph_assert(t_stats.is_empty());
        return;
      }
      oss << "\n" << src << ": "
          << tw_stats_printer_t{seconds, t_stats};

      auto report_tw_stats = [seconds, src, &oss](
          const char* name,
          const writer_stats_t& stats) {
        const auto& tw_stats = get_by_src(stats.stats_by_src, src);
        if (tw_stats.is_empty()) {
          return;
        }
        oss << "\n  " << name << ": "
            << tw_stats_printer_t{seconds, tw_stats};
      };
      report_tw_stats("inline", journal_stats);
      report_tw_stats("oolmdat", main_writer_stats[0]);
      report_tw_stats("ooldata", main_writer_stats[1]);
      report_tw_stats("mainmdat", main_writer_stats[2]);
      report_tw_stats("maindata", main_writer_stats[3]);
      if (has_cold_tier) {
        report_tw_stats("coldmdat", cold_writer_stats[0]);
        report_tw_stats("colddata", cold_writer_stats[1]);
      }
    };
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      report_by_src(src);
    }

    INFO("{}", oss.str());
  }

  main_stats.add(cold_stats);
  return {main_stats.io_depth_stats.num_io,
          main_stats.io_depth_stats.num_io_grouped,
          main_stats.get_total_bytes()};
}

// 打开各代写入器前检查主设备，生产构建还会在空段不足时返回空间不足。
ExtentPlacementManager::open_ertr::future<>
ExtentPlacementManager::open_for_write()
{
  LOG_PREFIX(ExtentPlacementManager::open_for_write);
  DEBUG("started with {} devices", num_devices);
  // 主设备必须先完成登记，后续写入才能使用其块大小。
  ceph_assert(primary_device != nullptr);

#ifndef UNIT_TESTS_BUILT
  auto total_writers_num =
    data_writers_by_gen.size() + md_writers_by_gen.size();
  if (auto segments = background_process.get_segments_info();
      segments && // Only valid for SegmentCleaner
      std::cmp_less(segments->get_num_empty(), total_writers_num)) {
    ERROR("Not enough EMPTY segments! "
          "Consider increasing the device size (needed {} got {})",
          total_writers_num, segments->get_num_empty());
    co_await open_ertr::future<>(crimson::ct_error::enospc::make());
  }
#endif

  DEBUG("opening DATA writers", num_devices);
  // 先逐槽打开数据写入器，跳过未绑定的槽位。
  for (auto& writer : data_writers_by_gen) {
    if (writer) {
      // 等待当前写入器就绪，打开失败时停止后续遍历。
      co_await writer->open();
    }
  }
  DEBUG("opening METADATA writers", num_devices);
  // 数据表全部成功后再处理元数据表，随机块槽可能重复指向同一实例。
  for (auto& writer : md_writers_by_gen) {
    if (writer) {
      // 元数据写入器也须全部打开才能完成此阶段。
      co_await writer->open();
    }
  }
}

// 在事务预留空间前确定延迟区间的去向，并分别估算日志和设备用量。
ExtentPlacementManager::dispatch_result_t
ExtentPlacementManager::dispatch_delayed_extents(Transaction &t)
{
  dispatch_result_t res;
  // 取走仍有效的延迟项，事务原有的延迟分配列表随之清空。
  res.delayed_extents = t.get_delayed_alloc_list();

  // init projected usage
  // 先核算已经选定内联写入的区间，跳过事务内已作废的项。
  for (auto& extent : t.get_inline_block_list()) {
    if (extent->is_valid()) {
      // 内联数据既占日志额度，也占主层设备空间。
      res.usage.inline_usage += extent->get_length();
      res.usage.cleaner_usage.main_usage += extent->get_length();
    }
  }

  // 逐项确定延迟分配的记账层和写入队列。
  for (auto& extent : res.delayed_extents) {
    // 当前策略固定返回假，保留的内联分支不会接收延迟项。
    if (dispatch_delayed_extent(extent)) {
      res.usage.inline_usage += extent->get_length();
      res.usage.cleaner_usage.main_usage += extent->get_length();
      // 若改选内联，事务会用记录相对地址替换延迟地址。
      t.mark_delayed_extent_inline(extent);
    } else {
      // 热层代数是首个冷代，低于它的行外数据只计入主层。
      if (extent->get_rewrite_generation() < hot_tier_generations) {
        res.usage.cleaner_usage.main_usage += extent->get_length();
      } else {
        // 冷代必须有对应清理器，按区间字节数累计冷层用量。
        assert(background_process.has_cold_tier());
        res.usage.cleaner_usage.cold_ool_usage += extent->get_length();
      }
      // 先登记到事务行外列表，后续映射更新会遍历这批对象。
      t.mark_delayed_extent_ool(extent);
      // 根据类别与最终代次查找实际写入器。
      auto writer_ptr = get_writer(
          extent->get_user_hint(),
          get_extent_category(extent->get_type()),
          extent->get_rewrite_generation());
      // 同一写入器按遇到的顺序收集，供连续组批和地址回填。
      res.alloc_map[writer_ptr].emplace_back(extent);
    }
  }
  // 返回分组和预估值，此时延迟项仍未获得绝对地址。
  return res;
}

// 事务进入行外写入阶段后，依次等待各组分段写入完成。
ExtentPlacementManager::alloc_paddr_iertr::future<>
ExtentPlacementManager::write_delayed_ool_extents(
    Transaction& t,
    extents_by_writer_t& alloc_map) {
  // 按写入器逐组执行，任一组报错或事务中断就停止遍历。
  return trans_intr::do_for_each(alloc_map, [&t](auto& p) {
    auto writer = p.first;
    auto& extents = p.second;
#ifndef NDEBUG
    std::for_each(
      extents.begin(),
      extents.end(),
      [](auto &extent) {
      assert(extent->is_valid());
    });
#endif
    // 延迟地址只交给分段实现，随机块地址在分配时已经确定。
    assert(writer->get_type() == backend_type_t::SEGMENTED);
    // 写入器可消费组内列表，事务仍持有对应的行外区间。
    return writer->alloc_write_ool_extents(t, extents);
  });
}

// 映射更新后，把已取得物理地址的区间交给随机块写入器。
ExtentPlacementManager::alloc_paddr_iertr::future<>
ExtentPlacementManager::write_preallocated_ool_extents(
    Transaction& t,
    std::vector<CachedExtentRef>& extents)
{
  LOG_PREFIX(ExtentPlacementManager::write_preallocated_ool_extents);
  DEBUGT("start with {} allocated extents",
         t, extents.size());
  assert(writer_refs.size());
  // 让分组容器存活到异步遍历结束，避免回调引用栈上临时列表。
  return seastar::do_with(
      std::map<ExtentOolWriter*, std::list<CachedExtentRef>>(),
      [this, &t, &extents](auto& alloc_map) {
    // 依次按类别和代次选择写入器，保留同组输入顺序供相邻写合并。
    for (auto& extent : extents) {
      auto writer_ptr = get_writer(
          extent->get_user_hint(),
          get_extent_category(extent->get_type()),
          extent->get_rewrite_generation());
      // 不同代次可能共用同一个随机块写入器。
      alloc_map[writer_ptr].emplace_back(extent);
    }
    // 组间串行，组内独立的设备请求由写入器并发提交。
    return trans_intr::do_for_each(alloc_map, [&t](auto& p) {
      auto writer = p.first;
      auto& extents = p.second;
      // 预分配路径要求随机块后端，分段对象应已在前一阶段写完。
      assert(writer->get_type() == backend_type_t::RANDOM_BLOCK);
      // 返回该组的完成结果，事务管理器等待全部成功才进入准备阶段。
      return writer->alloc_write_ool_extents(t, extents);
    });
  });
}

// 先解除带宽等待，再排空写入器，避免关停时仍有请求等候补充令牌。
ExtentPlacementManager::close_ertr::future<>
ExtentPlacementManager::close()
{
  LOG_PREFIX(ExtentPlacementManager::close);
  INFO("started");
  // 停止所有令牌桶的定时器并唤醒排队请求。
  for (auto &token_bucket : token_buckets) {
    token_bucket->stop();
  }
  // 按数据代次表逐槽关闭，空槽直接返回已完成结果。
  return crimson::do_for_each(data_writers_by_gen, [](auto &writer) {
    if (writer) {
      // 等待门控内的异步写入退出后才能继续关闭。
      return writer->close();
    }
    return close_ertr::now();
  }).safe_then([this] {
    // 数据表关闭成功后才遍历元数据表。
    return crimson::do_for_each(md_writers_by_gen, [](auto &writer) {
      // 只关闭已绑定的槽，随机块实现关闭后会重建门控。
      if (writer) {
	return writer->close();
      }
      return close_ertr::now();
    });
  });
}

void ExtentPlacementManager::BackgroundProcess::log_state(const char *caller) const
{
  LOG_PREFIX(BackgroundProcess::log_state);
  DEBUG("caller {}, {}, {}",
        caller,
        JournalTrimmerImpl::stat_printer_t{*trimmer, true},
        AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    DEBUG("caller {}, cold_cleaner: {}",
          caller,
          AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
}

// 挂载时先重置日志裁剪状态，再按主层、冷层顺序恢复清理器。
ExtentPlacementManager::mount_ret ExtentPlacementManager::BackgroundProcess::mount(store_index_t store_index) {
  LOG_PREFIX(BackgroundProcess::mount);
  DEBUG("start");
  // 只允许从停止状态挂载，进入挂载态后尚未开始空间记账。
  ceph_assert(state == state_t::STOP);
  state = state_t::MOUNT;
  // 清除上次挂载的裁剪进度，等待日志恢复提供有效位置。
  trimmer->reset();
  stats = {};
  register_metrics(store_index);
  // 双层配置还需挂载用于降层的逻辑桶索引。
  if (logical_bucket) {
    logical_bucket->mount(store_index);
  }
  DEBUG("mounting main cleaner");
  // 主层挂载出错会直接向上传播，冷层尚未开始。
  co_await main_cleaner->mount();
  // 只有配置了冷层才等待第二个清理器完成挂载。
  if (has_cold_tier()) {
    DEBUG("mounting cold cleaner");
    co_await cold_cleaner->mount();
  }
}

// 空间扫描完成后启动回收循环，双层配置另起升层循环。
void ExtentPlacementManager::BackgroundProcess::start_background()
{
  LOG_PREFIX(BackgroundProcess::start_background);
  INFO("{}, {}",
       JournalTrimmerImpl::stat_printer_t{*trimmer, true},
       AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    INFO("cold_cleaner: {}",
         AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
  // 裁剪器必须已有可用的日志位置，且后台状态仍处于扫描阶段。
  ceph_assert(trimmer->check_is_ready());
  ceph_assert(state == state_t::SCAN_SPACE);
  assert(!is_running());
  // 先设置就绪占位结果，保证协程同步启动时能通过运行状态检查。
  process_join = seastar::now();
  promote_process_join = seastar::now();
  // 在调用循环前发布运行状态，循环入口会立即检查它。
  state = state_t::RUNNING;
  assert(is_running());
  // 保留循环的完成结果，停止时才能等待其退出。
  process_join = run();
  // 只有冷层存在时才有需要提升到主层的副本。
  if (has_cold_tier()) {
    promote_process_join = run_promote();
  }
}

// 停止请求先改变状态并唤醒睡眠中的循环，再等待在途周期结束。
seastar::future<>
ExtentPlacementManager::BackgroundProcess::stop_background()
{
  LOG_PREFIX(BackgroundProcess::stop_background);
  // 若没有运行中的循环，则无须接管完成结果。
  if (!is_running()) {
    // 已暂停时保留暂停态，其他未启动完毕的状态回到停止态。
    if (state != state_t::HALT) {
      INFO("isn't RUNNING or HALT, STOP");
      state = state_t::STOP;
    } else {
      INFO("isn't RUNNING, already HALT");
    }
    co_return;
  }
  INFO("is RUNNING, going to HALT...");
  std::vector<seastar::future<>> futs;
  // 将主循环完成结果移到局部容器，清空成员以匹配即将进入的暂停态。
  futs.emplace_back(std::move(*process_join));
  process_join.reset();
  // 一并接管升层循环的结果，单层时可能只是就绪占位。
  if (promote_process_join) {
    futs.emplace_back(std::move(*promote_process_join));
    promote_process_join.reset();
  }
  // 暂停态仍允许空间管理回调，但循环下一轮会退出。
  state = state_t::HALT;
  assert(!is_running());
  // 分别唤醒空闲的回收与升层循环，让它们观察状态改变。
  do_wake_background();
  do_wake_promote();
  // 等待两个结果都就绪，此处没有逐一提取内部结果。
  co_await seastar::when_all(futs.begin(), futs.end());
  INFO("done, {}, {}",
       JournalTrimmerImpl::stat_printer_t{*trimmer, true},
       AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    INFO("done, cold_cleaner: {}",
         AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
  co_return;
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::run_until_halt()
{
  // unit test only
  LOG_PREFIX(BackgroundProcess::run_until_halt);
  ceph_assert(state == state_t::HALT);
  assert(!is_running());
  if (is_running_until_halt) {
    WARN("already running");
    return seastar::now();
  }
  INFO("started...");
  is_running_until_halt = true;
  return seastar::do_until(
    [this] {
      log_state("run_until_halt");
      assert(is_running_until_halt);
      if (background_should_run()) {
        return false;
      } else {
        is_running_until_halt = false;
        return true;
      }
    },
    [this] {
      return do_background_cycle();
    }
  ).finally([FNAME] {
    INFO("finished");
  });
}

// 分片主动执行垃圾回收时，在常驻循环暂停后单独推进主层清理。
seastar::future<>
ExtentPlacementManager::BackgroundProcess::run_cleaner_until_done()
{
  LOG_PREFIX(BackgroundProcess::run_cleaner_until_done);
  // 必须先等待常驻后台退出，避免同时调度同一清理器。
  ceph_assert(state == state_t::HALT);
  assert(!is_running());
  INFO("started...");
  return seastar::do_until(
    [this] {
      // 主层不再要求清理即结束，无须等到所有段都为空。
      return !main_cleaner->should_clean_space();
    },
    [this] {
      // 每次等待一轮清理，再重新判断剩余压力。
      return main_cleaner->clean_space(
      ).handle_error(
        // 这里将清理错误视为断言失败，没有本地重试分支。
        crimson::ct_error::assert_all(
          "run_cleaner_until_done encountered error in clean_space"
        )
      );
    }
  ).finally([FNAME] {
    INFO("finished");
  });
}

// 为一次提交联合预留日志和设备用量，失败时撤回部分成功项再等待。
seastar::future<>
ExtentPlacementManager::BackgroundProcess::reserve_projected_usage(
    io_usage_t usage)
{
  // 尚未进入运行或暂停阶段时不参与空间预留。
  if (!is_ready()) {
    co_return;
  }
  // The pipeline configuration prevents another IO from entering
  // prepare until the prior one exits and clears this.
  ++stats.io_count;

  // 先同步尝试全部额度，成功就直接交给提交方持有。
  auto res = try_reserve_io(usage);
  if (res.is_successful()) {
    co_return;
  } else {
    LOG_PREFIX(BackgroundProcess::reserve_projected_usage);
    DEBUG("blocked: inline={}, main={}, cold={}, usage={}",
          res.reserve_inline_success,
          res.cleaner_result.reserve_main_success,
          res.cleaner_result.reserve_cold_success,
          usage);
    // 等待前释放已取得的份额，避免占住后台回收所需的空间。
    abort_io_usage(usage, res);
    if (!res.reserve_inline_success) {
      ++stats.io_blocked_count_trim;
    }
    if (!res.cleaner_result.is_successful()) {
      ++stats.io_blocked_count_clean;
    }
    ++stats.io_blocking_num;
    ++stats.io_blocked_count;
    stats.io_blocked_sum += stats.io_blocking_num;

    auto begin_time = seastar::lowres_system_clock::now();
    // IO blocked -> needs cleaner -> cleaner sleeping -> nothing runs -> deadlock.
    // Kick the background so it can free space and call maybe_wake_blocked_io().
    // 先准备共享通知再唤醒后台，避免后台检查时找不到等待者。
    auto arm_blocking_io_and_wake = [this] {
      // 已有等待者时共用同一轮通知，不能覆盖尚未兑现的承诺。
      if (!blocking_io) {
        blocking_io = seastar::shared_promise<>();
      }
      // 即使后台正在休眠也要让它重新检查空间。
      do_wake_background();
    };
    // 首次失败后立即登记等待并触发后台检查。
    arm_blocking_io_and_wake();
    // we just blocked this IO, now wait until
    // maybe_wake_blocked_io will set value to blocking_io
    // 唤醒只表示可以重试，直至本次所需的所有额度同时满足才退出。
    while (true) {
      // 同一轮等待者都可收到通知，恢复执行时额度可能已被占用。
      co_await blocking_io->get_shared_future();
      // 重新尝试整组预留，不能沿用上一次成功的部分。
      auto res = try_reserve_io(usage);
      if (res.is_successful()) {
        DEBUG("unblocked");
        // 前台写入经事务管理器的预留信号量串行申请，此处预期只有一个计入阻塞统计的请求。
        assert(stats.io_blocking_num == 1);
        --stats.io_blocking_num;
        auto end_time = seastar::lowres_system_clock::now();
        auto duration = end_time - begin_time;
        stats.io_blocked_time += std::chrono::duration_cast<
        std::chrono::milliseconds>(duration).count();
        break;
      } else {
        DEBUG("blocked again: inline={}, main={}, cold={}, usage={}",
              res.reserve_inline_success,
              res.cleaner_result.reserve_main_success,
              res.cleaner_result.reserve_cold_success,
              usage);
        // 重试仍失败也要撤销刚取得的额度。
        abort_io_usage(usage, res);
        if (!res.reserve_inline_success) {
          ++stats.io_retried_blocked_count_trim;
        }
          if (!res.cleaner_result.is_successful()) {
          ++stats.io_retried_blocked_count_clean;
        }
        // 重新登记下一轮通知并推动后台，防止等待已兑现的旧结果。
        arm_blocking_io_and_wake();
      }
    }
  }
}

// 后台释放空间后，在各方都不再要求阻塞时通知等待者重试。
void
ExtentPlacementManager::BackgroundProcess::maybe_wake_blocked_io()
{
  // 挂载和扫描阶段尚不能按正常运行阈值判断空间压力。
  if (!is_ready()) {
    return;
  }
  LOG_PREFIX(ExtentPlacementManager::maybe_wake_blocked_io);
  // 日志、主层和可选冷层均放行且确有等待者才发出通知。
  if (!should_block_io() && blocking_io) {
    DEBUG("");
    // 兑现本轮共享结果后清空槽位，后续失败者可以重新登记。
    blocking_io->set_value();
    blocking_io = std::nullopt;
    // Remember that we just woke a blocked IO; run() yields once on
    // this edge so the woken continuation has a chance to retry the
    // reservation before the cleaner spins another cycle and consumes
    // the projected_avail headroom we just freed.
    // 记录已唤醒用户请求，让后台在本轮结束后主动让出执行机会。
    pending_user_io_wake = true;
  }
}

// 常驻回收循环在有工作时推进一个周期，无工作时等待显式唤醒。
seastar::future<>
ExtentPlacementManager::BackgroundProcess::run()
{
  assert(is_running());
  // 每轮重新检查运行状态，暂停请求不会强行取消已经开始的周期。
  while (is_running()) {
    // 根据当前空间和日志压力判断是否需要启动本轮工作。
    if (background_should_run()
        || force_run_background()) {
      log_state("run(background)");
      // 等待本轮动作结束再重新评估，避免重叠调度多个周期。
      co_await do_background_cycle();
      // Edge-triggered: yield only when a blocked IO was actually woken, so the
      // resumed continuation retries try_reserve_io() before the next cycle runs.
      // 若本轮通知过前台，先清标志再让出执行权，给预留重试机会。
      if (pending_user_io_wake) {
        pending_user_io_wake = false;
        co_await seastar::yield();
      }
      // Adaptive threshold hook: each cleaner has its own state and floor.
      // 主层依据本轮进展重新评估清理阈值。
      if (main_cleaner) {
        main_cleaner->maybe_adjust_thresholds();
      }
      // 冷层存在时独立调整其阈值。
      if (cold_cleaner) {
        cold_cleaner->maybe_adjust_thresholds();
      }
      maybe_reschedule_force_process();
    } else {
      log_state("run(block)");
      // 主循环同时只能有一个尚未兑现的睡眠通知。
      assert(!blocking_background);
      if (unlikely(test_workload)) {
        set_next_force_process();
      }
      // 保存一次性承诺，等待空间事件或停止请求将其唤醒。
      blocking_background = seastar::promise<>();
      co_await blocking_background->get_future();
      // After waking (typically because arm_blocking_io_and_wake() kicked us),
      // give any blocked user IO a chance to proceed. Without this call the
      // loop would go straight back to sleep if background_should_run() is
      // still false, but the space condition (should_block_io) may already be
      // satisfied, leaving blocked IO stuck with no future trigger to re-check.
      // 即便下一轮无需清理，也要复查能否放行等待中的用户请求。
      maybe_wake_blocked_io();
    }
  }
  log_state("run(exit)");
}

/**
 * Reservation Process
 *
 * Most of transctions need to reserve its space usage before performing the
 * ool writes and committing transactions. If the space reservation is
 * unsuccessful, the current transaction is blocked, and waits for new
 * background transactions to finish.
 *
 * The following are the reservation requirements for each transaction type:
 * 1. MUTATE transaction:
 *      (1) inline usage on the trimmer,
 *      (2) inline usage with OOL usage on the main cleaner,
 *      (3) cold OOL usage to the cold cleaner(if it exists).
 * 2. TRIM_DIRTY/TRIM_ALLOC transaction:
 *      (1) all extents usage on the main cleaner,
 *      (2) usage on the cold cleaner(if it exists)
 * 3. CLEANER_MAIN:
 *      (1) cleaned extents size on the cold cleaner(if it exists).
 * 4. CLEANER_COLD transction does not require space reservation.
 *
 * The reserve implementation should satisfy the following conditions:
 * 1. The reservation should be atomic. If a reservation involves several reservations,
 *    such as the MUTATE transaction that needs to reserve space on both the trimmer
 *    and cleaner at the same time, the successful condition is that all of its
 *    sub-reservations succeed. If one or more operations fail, the entire reservation
 *    fails, and the successful operation should be reverted.
 * 2. The reserve/block relationship should form a DAG to avoid deadlock. For example,
 *    TRIM_ALLOC transaction might be blocked by cleaner due to the failure of reserving
 *    on the cleaner. In such cases, the cleaner must not reserve space on the trimmer
 *    since the trimmer is already blocked by itself.
 *
 * Finally the reserve relationship can be represented as follows:
 *
 *    +-------------------------+----------------+
 *    |                         |                |
 *    |                         v                v
 * MUTATE ---> TRIM_* ---> CLEANER_MAIN ---> CLEANER_COLD
 *              |                                ^
 *              |                                |
 *              +--------------------------------+
 */
// 尝试在冷层预留指定字节数，单层配置只接受零需求。
bool ExtentPlacementManager::BackgroundProcess::try_reserve_cold(std::size_t usage)
{
  if (has_cold_tier()) {
    // 把是否有余量的判断交给实际冷层后端。
    return cold_cleaner->try_reserve_projected_usage(usage);
  } else {
    // 没有冷层时零用量视作成功，便于统一合并两层结果。
    assert(usage == 0);
    return true;
  }
}
// 撤销冷层预留时同时核实层是否存在以及该次是否真的扣过额度。
void ExtentPlacementManager::BackgroundProcess::abort_cold_usage(
  std::size_t usage, bool success)
{
  // 失败的申请没有持有额度，不能重复释放。
  if (has_cold_tier() && success) {
    cold_cleaner->release_projected_usage(usage);
  }
}

// 主层预留由主清理器按本层空间状况决定。
bool ExtentPlacementManager::BackgroundProcess::try_reserve_main(
  std::size_t usage)
{
  return main_cleaner->try_reserve_projected_usage(usage);
}

// 两层分别尝试并保留结果，即使主层失败也要知道冷层是否受阻。
reserve_cleaner_result_t
ExtentPlacementManager::BackgroundProcess::try_reserve_cleaner(
  const cleaner_usage_t &usage)
{
  return {
    // 主层按预计落入该层的字节数申请。
    try_reserve_main(usage.main_usage),
    // 冷层仅申请单独核算的行外部分。
    try_reserve_cold(usage.cold_ool_usage)
  };
}

// 只归还成功取得的主层预留，失败标志表示没有可退的额度。
void ExtentPlacementManager::BackgroundProcess::abort_main_usage(
  std::size_t usage, bool success)
{
  if (success) {
    main_cleaner->release_projected_usage(usage);
  }
}

// 按各层独立的成功标志回滚，允许只撤销其中一层。
void ExtentPlacementManager::BackgroundProcess::abort_cleaner_usage(
  const cleaner_usage_t &usage,
  const reserve_cleaner_result_t &result)
{
  // 主层用量与主层申请结果必须成对传递。
  abort_main_usage(usage.main_usage, result.reserve_main_success);
  // 冷层按本次申请的行外字节数归还。
  abort_cold_usage(usage.cold_ool_usage, result.reserve_cold_success);
}

// 前台同时检查日志窗口和清理器空间，返回各项结果供失败回滚。
reserve_io_result_t
ExtentPlacementManager::BackgroundProcess::try_reserve_io(
  const io_usage_t &usage)
{
  return {
    // 裁剪器只接收内联字节预算。
    trimmer->try_reserve_inline_usage(usage.inline_usage),
    // 设备侧另行核算包含内联数据在内的各层需求。
    try_reserve_cleaner(usage.cleaner_usage)
  };
}

// 联合预留失败时恢复各自的预算，事务仍未获得写入许可。
void ExtentPlacementManager::BackgroundProcess::abort_io_usage(
  const io_usage_t &usage,
  const reserve_io_result_t &result)
{
  // 只有日志预留成功才归还内联额度。
  if (result.reserve_inline_success) {
    trimmer->release_inline_usage(usage.inline_usage);
  }
  // 即使日志预留失败，设备申请仍可能成功，必须逐层检查。
  abort_cleaner_usage(usage.cleaner_usage, result.cleaner_result);
}

// 每轮优先尝试裁剪日志，若空间不足则推动阻塞它的设备清理。
seastar::future<>
ExtentPlacementManager::BackgroundProcess::do_background_cycle()
{
  LOG_PREFIX(BackgroundProcess::do_background_cycle);
  assert(is_ready());
  // 区分日志是否需要裁剪与本轮是否已有足够空间执行裁剪。
  bool should_trim = trimmer->should_trim();
  bool proceed_trim = false;
  // 用单轮裁剪量估算重写开销，事务构造前还不知道实际落入哪层。
  auto trim_size = trimmer->get_trim_size_per_cycle();
  cleaner_usage_t trim_usage{
    trim_size,
    // We take a cautious policy here that the trimmer also reserves
    // the max value on cold cleaner even if no extents will be rewritten
    // to the cold tier. Cleaner also takes the same policy.
    // The reason is that we don't know the exact value of reservation until
    // the construction of trimmer transaction completes after which the reservation
    // might fail then the trimmer is possible to be invalidated by cleaner.
    // Reserving the max size at first could help us avoid these trouble.
    // 有冷层时也按整轮上限预留，单层则无需冷层额度。
    has_cold_tier() ? trim_size : 0
  };

  // 保留每层申请结果，后面据此决定优先清理哪一层。
  reserve_cleaner_result_t trim_reserve_res;
  // 日志未达到裁剪条件时不占用清理器预算。
  if (should_trim) {
    // 同时尝试主层和冷层，只有全部满足才能正常启动裁剪。
    trim_reserve_res = try_reserve_cleaner(trim_usage);
    if (trim_reserve_res.is_successful()) {
      proceed_trim = true;
    } else {
      // 撤回已成功的部分，后续清理不能被本轮申请占住空间。
      abort_cleaner_usage(trim_usage, trim_reserve_res);
    }
  }

  bool force_trim = false;
  bool should_abort_cleaner_usage = true;
  if (unlikely(should_force_trim())) {
    if (!proceed_trim) {
      should_abort_cleaner_usage = false;
    }
    proceed_trim = true;
    force_trim = true;
  }

  // 裁剪获准后直接返回它的完成结果，本轮不再并发启动清理。
  if (proceed_trim) {
    DEBUG("started trimming...");
    // 交给裁剪器推进日志尾部，结束时通过收尾回调归还预留。
    return trimmer->trim(force_trim
    ).finally([this, trim_usage, should_abort_cleaner_usage, FNAME] {
      DEBUG("finished trimming");
      // 仅当本轮持有清理器额度时才释放两层预算。
      if (should_abort_cleaner_usage) {
        abort_cleaner_usage(trim_usage, {true, true});
      }
    });
  } else {
    assert(!proceed_trim);
    // 主层预留失败本身就是清理理由，即使尚未触发常规阈值。
    bool should_clean_main_for_trim =
      should_trim && !trim_reserve_res.reserve_main_success;
    // 合并主层自身压力、快速驱逐和裁剪受阻的需求。
    bool should_clean_main =
      main_cleaner_should_run() || should_clean_main_for_trim;
    bool proceed_clean_main = false;
    // 主层清理可能迁出存活数据，按单轮回收量估计冷层需求。
    auto main_cold_usage = main_cleaner->get_reclaim_size_per_cycle();
    // 确有清理需求时才为迁出数据申请空间。
    if (should_clean_main) {
      if (has_cold_tier()) {
        // 冷层申请失败则暂缓主层清理，先让冷层腾出空间。
        proceed_clean_main = try_reserve_cold(main_cold_usage);
      } else {
        // 单层清理没有下游冷层依赖，可直接启动。
        proceed_clean_main = true;
      }
    }

    // 裁剪也可能单独被冷层空间卡住。
    bool should_clean_cold_for_trim =
      should_trim && !trim_reserve_res.reserve_cold_success;
    // 主层有清理需求却拿不到迁出预算时也需要冷层清理。
    bool should_clean_cold_for_main =
      should_clean_main && !proceed_clean_main;
    bool proceed_clean_cold = false;
    // 冷层自身压力或任一上游受阻都可触发清理，无须反向申请主层额度。
    if (has_cold_tier() &&
        (cold_cleaner->should_clean_space() ||
         should_clean_cold_for_trim ||
         should_clean_cold_for_main)) {
      proceed_clean_cold = true;
    }

    bool proceed_demote = false;
    // 逻辑桶降层与段清理分别决策，允许同轮推进。
    if (demote_should_run()) {
      proceed_demote = true;
    }

    bool abort_cold_cleaner_usage = true;
    if (unlikely(should_force_clean())) {
      if (!proceed_clean_main) {
        abort_cold_cleaner_usage = false;
      }
      proceed_clean_main = main_cleaner->can_clean_space();
      if (has_cold_tier()) {
        proceed_clean_cold = cold_cleaner->can_clean_space();
      }
      if (logical_bucket) {
        proceed_demote = logical_bucket->could_demote();
      }
    }

    // 降层单独申请每轮冷层预算，不能复用主层清理的预留。
    if (proceed_demote &&
        !try_reserve_cold(logical_bucket_demote_size_per_cycle)) {
      // 失败标志使释放操作跳过扣账，本轮取消降层。
      abort_cold_usage(logical_bucket_demote_size_per_cycle, false);
      proceed_demote = false;
    }

    // 已进入工作周期却没有任何动作能推进时，直接终止以免空转。
    if (!proceed_clean_main && !proceed_clean_cold && !proceed_demote) {
      // abort when the system is full, following the enospc handling
      // in ObjectDataHandler
      ceph_abort_msg("no background process will start, "
                     "this probably means the underlying disks are full");
    }
    // 同时发起可执行的清理和降层任务，等待各分支都结束。
    return seastar::when_all(
      [this, FNAME, proceed_clean_main, abort_cold_cleaner_usage,
       should_clean_main_for_trim, main_cold_usage] {
        // 主层没有获准时返回就绪结果，不影响其他分支。
        if (!proceed_clean_main) {
          return seastar::now();
        }
        DEBUG("started clean main... "
              "should_clean={}, for_trim={}, for_fast_evict={}",
              main_cleaner->should_clean_space(),
              should_clean_main_for_trim,
              main_cleaner_should_fast_evict());
        // 分段清理器每轮只推进一段范围，整段迁移完成并释放后才标空，清理错误触发断言。
        return main_cleaner->clean_space(
        ).handle_error(
          crimson::ct_error::assert_all(
            "do_background_cycle encountered invalid error in main clean_space"
          )
        ).finally([this, main_cold_usage, abort_cold_cleaner_usage, FNAME] {
          DEBUG("finished clean main");
          // 收尾只归还为本轮主层迁出而实际取得的冷层预算。
          if (abort_cold_cleaner_usage) {
            abort_cold_usage(main_cold_usage, true);
          }
        });
      },
      [this, FNAME, proceed_clean_cold,
       should_clean_cold_for_trim, should_clean_cold_for_main] {
        // 无冷层清理需求时跳过该分支。
        if (!proceed_clean_cold) {
          return seastar::now();
        }
        DEBUG("started clean cold... "
              "should_clean={}, for_trim={}, for_main={}",
              cold_cleaner->should_clean_space(),
              should_clean_cold_for_trim,
              should_clean_cold_for_main);
        // 冷层调用自身后端的清理入口，随机块实现当前直接返回就绪结果。
        return cold_cleaner->clean_space(
        ).handle_error(
          crimson::ct_error::assert_all(
            "do_background_cycle encountered invalid error in cold clean_space"
          )
        ).finally([FNAME] {
          DEBUG("finished clean cold");
        });
      },
      [this, proceed_demote] {
        // 未获降层预算时不启动逻辑桶迁移。
        if (!proceed_demote) {
          return seastar::now();
        }
        // 发起降层后，无论异步结果如何都执行预算归还。
        return logical_bucket->demote(
        ).finally([this] {
          // 归还整轮预留上限，与实际迁出字节数无关。
          abort_cold_usage(logical_bucket_demote_size_per_cycle, true);
        });
      }
    // 汇合后丢弃各分支结果，外层不会逐项读取它们。
    ).discard_result();
  }
}

// 独立升层循环从候选表取需求，先向主层申请容纳副本的空间。
seastar::future<> ExtentPlacementManager::BackgroundProcess::run_promote()
{
  assert(pinboard);
  assert(is_running());
  // 每轮先检查是否仍在运行，停止唤醒后也从这里退出。
  return seastar::repeat([this] {
    if (!is_running()) {
      return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
    }

    // 将立即返回和异步等待统一为同一轮的完成结果。
    return seastar::futurize_invoke([this] {
      // 仅在候选表达到升层条件时查询本批所需字节数。
      if (pinboard->should_promote()) {
        auto usage = pinboard->get_promotion_size();
        // 主层额度不足时不持有部分预留，也不立即忙等重试。
        auto reserved = try_reserve_main(usage);
        if (reserved) {
          // 升层结束后归还主层预算，异常完成也执行收尾。
          return pinboard->promote(
          ).finally([this, usage] {
            abort_main_usage(usage, true);
          });
        } else {
          // reserve usage failed, block
          // 申请失败时没有额度可退，随后进入等待路径。
          abort_main_usage(usage, false);
        }
      } // shouldn't promote, block

      // 无候选或主层不足都只保留一个升层等待者。
      ceph_assert(!blocking_promote);
      blocking_promote = seastar::promise<>();
      // 等待候选变化或停机唤醒，恢复后重新检查运行状态。
      return blocking_promote->get_future();
    }).then([this] {
      if (unlikely(test_workload)) {
        return seastar::sleep(std::chrono::seconds(
          force_process_half_life));
      }
      return seastar::now();
    }).then([] {
      // 正常完成本轮后继续循环，下一轮重新评估候选和空间。
      return seastar::stop_iteration::no;
    });
  });
}

void ExtentPlacementManager::BackgroundProcess::register_metrics(store_index_t store_index)
{
  namespace sm = seastar::metrics;
  metrics.add_group("background_process", {
    sm::make_counter("io_count", stats.io_count,
                     sm::description("the sum of IOs"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count", stats.io_blocked_count,
                     sm::description("IOs that are blocked by gc"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count_trim", stats.io_blocked_count_trim,
                     sm::description("IOs that are blocked by trimming"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_retried_blocked_count_clean", stats.io_blocked_count_clean,
                     sm::description("Retried IOs that are blocked by cleaning"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_retried_blocked_count_trim", stats.io_blocked_count_trim,
                     sm::description("Retried IOs that are blocked by trimming"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count_clean", stats.io_blocked_count_clean,
                     sm::description("IOs that are blocked by cleaning"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_sum", stats.io_blocked_sum,
                     sm::description("the sum of blocking IOs"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_time", stats.io_blocked_time,
                     sm::description("the sum of the time(ms) in which IOs are blocked"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

// 随机块写入使用已有地址，整组限速后才组织设备请求。
RandomBlockOolWriter::alloc_write_iertr::future<>
RandomBlockOolWriter::alloc_write_ool_extents(
  Transaction& t,
  std::list<CachedExtentRef>& extents)
{
  // 没有预分配区间时直接完成，避免无意义的带宽等待。
  if (extents.empty()) {
    co_return;
  }
  // 关闭写入器时须等待门控内的限速和并发设备请求结束。
  co_await seastar::with_gate(
    write_guard,
    [this, &t, &extents] -> alloc_write_iertr::future<> {
    uint64_t size = 0;
    // 按完整区间累计令牌需求，局部原地重写也在选取切片前计入。
    for (auto &extent : extents) {
      size += extent->get_length();
    }
    try {
      // 令牌等待可被事务中断，取得预算后再访问设备。
      co_await trans_intr::make_interruptible(
        token_bucket.get(size));
      // 等待整组写入完成，成功路径由令牌桶定时补充额度。
      co_await do_write(t, extents);
    } catch (...) {
      // 异常时按整组申请量返还令牌并重新抛出，不撤销已完成的设备写入。
      token_bucket.release(size);
      throw;
    }
  });
}

// 将已分配区间转换为设备写请求，先合并相邻数据再并发下发。
RandomBlockOolWriter::alloc_write_iertr::future<>
RandomBlockOolWriter::do_write(
  Transaction& t,
  std::list<CachedExtentRef>& extents)
{
  LOG_PREFIX(RandomBlockOolWriter::do_write);
  assert(!extents.empty());
  DEBUGT("start with {} allocated extents",
         t, extents.size());
  // 保存待写请求，组装期间只与最后一个请求尝试合并。
  std::vector<write_info_t> writes;
  // 沿输入顺序遍历，每个区间都必须已有绝对物理地址。
  for (auto& ex : extents) {
    auto paddr = ex->get_paddr();
    assert(paddr.is_absolute());
    // 由物理地址找到负责该设备的块管理器。
    RandomBlockManager * rbm = rb_cleaner->get_rbm(paddr); 
    assert(rbm);
    TRACE("write extent {}, paddr {} ...",
          fmt::ptr(ex.get()), paddr);
    // 事务按原区间统计数量和字节数，设备请求数要等合并后才确定。
    auto& stats = t.get_ool_write_stats();
    stats.extents.num += 1;
    stats.extents.bytes += ex->get_length();
    // 先准备写出内容，再按重写资格决定取整个缓冲区还是修改片段。
    ex->prepare_write();

    bufferptr bp;
    // 可原地重写的逻辑区间必须有已记录的修改范围。
    if (can_inplace_rewrite(t, ex)) {
      assert(ex->is_logical());
      // 取相对区间起点的修改偏移和长度，单位均为字节。
      auto r = ex->template cast<LogicalCachedExtent>()->get_modified_region();
      ceph_assert(r.has_value());
      // 起点向下按设备块对齐，避免遗漏首块中被修改的字节。
      extent_len_t offset = p2align(r->offset, rbm->get_block_size());
      // 末端向上取整后再减去对齐起点，覆盖修改涉及的全部块。
      extent_len_t len =
	p2roundup(r->offset + r->len, rbm->get_block_size()) - offset;
      // 缓冲区切片与设备地址使用相同偏移，保持数据和目标位置对应。
      bp = ceph::bufferptr(ex->get_bptr(), offset, len);
      paddr = ex->get_paddr() + offset;
    } else {
      // 普通写入取完整缓冲区，并按事务来源累计写入量。
      bp = ex->get_bptr();
      auto& trans_stats = get_by_src(w_stats.stats_by_src, t.get_src());
      trans_stats.data_bytes += ex->get_length();
      w_stats.data_bytes += ex->get_length();
    }

    // 新分配且尚待提交的区间加入事务行外列表。
    if (ex->is_initial_pending()) {
      t.mark_allocated_extent_ool(ex);
    // 已有脏区间的原地重写单独登记，提交时可与新分配区间区分。
    } else if (can_inplace_rewrite(t, ex)) {
      assert(ex->is_logical());
      t.mark_inplace_rewrite_extent_ool(
        ex->template cast<LogicalCachedExtent>());
    } else {
      // 此处传给断言的是非空字符串常量，不能依靠它拒绝其他状态。
      ceph_assert("impossible");
    }

    // TODO : allocate a consecutive address based on a transaction
    // 仅当上一请求末端恰好等于本次起点时才沿原顺序合并。
    if (writes.size() != 0 &&
	writes.back().offset + writes.back().get_mergeable_length() == paddr) {
      // We can write both the currrent extent and the previous one at once
      // if the extents are located in a row
      // 第一次合并须先收录前一请求原本持有的缓冲区。
      if (writes.back().mergeable_bps.size() == 0) {
	 writes.back().mergeable_bps.push_back(writes.back().bp);
      }
      // 这里追加的是当前区间的完整缓冲区，可能与上面选出的原地写切片不同。
      writes.back().mergeable_bps.push_back(ex->get_bptr());
    } else {
      // Write a single extent in the existing way
      // 不相邻时新建独立请求，保存本次选定的地址、设备和缓冲区。
      write_info_t w_info;
      w_info.offset = paddr;
      w_info.rbm = rbm;
      w_info.bp = bp;
      writes.push_back(w_info);
    }
    TRACE("current extent: {}~0x{:x},\
      maybe-merged current extent: {}~0x{:x}",
      paddr, ex->get_length(), writes.back().offset, writes.back().bp.length());
  }

  // 遍历已分组请求，只为存在多个片段的请求构造连续缓冲区。
  for (auto &w : writes) {
    if (w.mergeable_bps.size() > 0) {
      extent_len_t len = 0;
      // 先累计各片段的实际字节长度，确定一次分配所需容量。
      for (auto &b : w.mergeable_bps) {
	len += b.length();
      }
      // 为合并请求分配目标缓冲区，下一轮复制会覆盖全部字节。
      w.bp = create_extent_ptr_rand(len);
      extent_len_t cursor = 0;
      // 按物理顺序拷贝各片段，游标累计已经写入的字节数。
      for (auto &b : w.mergeable_bps) {
	w.bp.copy_in(cursor, b.length(), b.c_str());
	cursor += b.length();
      }
      // 连续缓冲区已包含全部内容，释放分散片段的引用。
      w.mergeable_bps.clear();
    }
  }

  // 将整批异步设备操作纳入事务中断范围。
  return trans_intr::make_interruptible(
    // 把请求向量移入异步作用域，保持各请求有效直到并发遍历结束。
    seastar::do_with(std::move(writes),
      [&t, this](auto& writes) {
      auto& stats = t.get_ool_write_stats();
      // 以合并后的请求数统计记录数，可能少于原始区间数。
      stats.num_records += writes.size();
      auto& trans_stats = get_by_src(w_stats.stats_by_src, t.get_src());
      trans_stats.num_records += writes.size();
      // 并发下发各个独立请求，调用方等待整批结果。
      return alloc_write_ertr::parallel_for_each(writes,
        [](auto& info) {
        // 把缓冲区所有权移交对应块管理器，按请求起点写入。
        return info.rbm->write(info.offset, std::move(info.bp)
        ).handle_error(
          // 允许的写错误向上层传播，其他错误触发断言。
          alloc_write_ertr::pass_further{},
          crimson::ct_error::assert_all(
            "Invalid error when writing record")
        );
      });
    })
  );
}

}
