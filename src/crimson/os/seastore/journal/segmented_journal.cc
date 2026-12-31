// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <iostream>

#include <boost/iterator/counting_iterator.hpp>

#include "include/intarith.h"

#include "segmented_journal.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_journal);

/*
 * format:
 * - H<handle-addr> information
 *
 * levels:
 * - INFO:  major initiation, closing, rolling and replay operations
 * - DEBUG: INFO details, major submit operations
 * - TRACE: DEBUG details
 */

namespace crimson::os::seastore::journal {

// 为日志建立独立的段序号空间，并将按段分配器接入共享提交器。
SegmentedJournal::SegmentedJournal(
  store_index_t store_index,
  SegmentProvider &segment_provider,
  JournalTrimmer &trimmer,
  bool scan_alloc_on_startup)
  : store_index(store_index),
    // 日志段的序号由回放恢复，独立于段外写序号。
    segment_seq_allocator(
      new SegmentSeqAllocator(segment_type_t::JOURNAL)),
    // 传入裁剪器使分配器写日志段，采用元数据类别和内联代。
    journal_segment_allocator(&trimmer,
                              data_category_t::METADATA,
                              INLINE_GENERATION,
                              segment_provider,
                              *segment_seq_allocator),
    // 按配置限定并发写数、批内条数、编码字节数和有效载荷占比。
    record_submitter(crimson::common::get_conf<uint64_t>(
                       "seastore_journal_iodepth_limit"),
                     crimson::common::get_conf<uint64_t>(
                       "seastore_journal_batch_capacity"),
                     crimson::common::get_conf<Option::size_t>(
                       "seastore_journal_batch_flush_size"),
                     crimson::common::get_conf<double>(
                       "seastore_journal_batch_preferred_fullness"),
                     journal_segment_allocator),
    sm_group(*segment_provider.get_segment_manager_group()),
    trimmer{trimmer},
    // 保存工厂根据设备组合给出的地址预扫描开关。
    scan_alloc_on_startup(scan_alloc_on_startup)
{
}

// 创建首个日志段，段头将两条初始尾定位到本段。
SegmentedJournal::open_for_mkfs_ret
SegmentedJournal::open_for_mkfs()
{
  return record_submitter.open(store_index, true);
}

// 使用回放恢复的下一段序号和裁剪进度打开新段。
SegmentedJournal::open_for_mount_ret
SegmentedJournal::open_for_mount()
{
  return record_submitter.open(store_index, false);
}

// 交由提交器核验写入已排空并封闭最后一段。
SegmentedJournal::close_ertr::future<> SegmentedJournal::close()
{
  LOG_PREFIX(Journal::close);
  INFO("closing, committed_to={}",
       record_submitter.get_committed_to());
  return record_submitter.close();
}

// 从设备发现的段头中筛出仍须回放的有序区间。
SegmentedJournal::prep_replay_segments_fut
SegmentedJournal::prep_replay_segments(
  std::vector<std::pair<segment_id_t, segment_header_t>> segments)
{
  LOG_PREFIX(Journal::prep_replay_segments);
  // 没有日志段就无法取得恢复边界，挂载按输入输出错误失败。
  if (segments.empty()) {
    ERROR("no journal segments for replay");
    return crimson::ct_error::input_output_error::make();
  }
  // 物理段可重复使用，必须按段头逻辑序号确定新旧。
  std::sort(
    segments.begin(),
    segments.end(),
    [](const auto &lt, const auto &rt) {
      return lt.second.segment_seq <
	rt.second.segment_seq;
    });

  // 下一次开段从现有最大序号之后开始，避免重用旧序号。
  segment_seq_allocator->set_next_segment_seq(
    segments.rbegin()->second.segment_seq + 1);
  // 逐段核实发现位置和段头自述的物理身份。
  std::for_each(
    segments.begin(),
    segments.end(),
    [FNAME](auto &seg)
  {
    // 物理段号不符或混入段外数据段时直接终止。
    if (seg.first != seg.second.physical_segment_id ||
        seg.second.get_type() != segment_type_t::JOURNAL) {
      ERROR("illegal journal segment for replay -- {}", seg.second);
      ceph_abort();
    }
  });

  // 最新段头提供开段时的尾快照，段内还可能有更新的裁剪记录。
  auto last_segment_id = segments.rbegin()->first;
  auto last_header = segments.rbegin()->second;
  // 等最新段扫描成功后再确定需要保留的起始段。
  return scan_last_segment(last_segment_id, last_header
  ).safe_then([this, FNAME, segments=std::move(segments)] {
    INFO("dirty_tail={}, alloc_tail={}",
         get_dirty_tail(),
         get_alloc_tail());
    // 由裁剪器决定有效日志尾是否还要考虑分配尾。
    auto journal_tail = trimmer.get_journal_tail();
    auto journal_tail_paddr = journal_tail.offset;
    // 后续定位要求尾序号有效且使用绝对分段地址。
    ceph_assert(journal_tail != JOURNAL_SEQ_NULL);
    ceph_assert(journal_tail_paddr.is_absolute_segmented());
    // 按物理段号定位起始段，此处假定它在发现列表中。
    auto from = std::find_if(
      segments.begin(),
      segments.end(),
      [&journal_tail_paddr](const auto &seg) -> bool {
        auto& seg_addr = journal_tail_paddr.as_seg_paddr();
        return seg.first == seg_addr.get_segment_id();
      });
    // 同一物理段若已换代，段头序号就无法匹配，不能据此回放。
    if (from->second.segment_seq != journal_tail.segment_seq) {
      ERROR("journal_tail {} does not match {}",
            journal_tail, from->second);
      ceph_abort();
    }

    // 只保留从尾所在段到最新段的连续列表后缀。
    auto num_segments = segments.end() - from;
    INFO("{} segments to replay", num_segments);
    replay_segments.resize(num_segments);
    // 为每段建立扫描起点，默认跳过占一块的段头。
    std::transform(
      from, segments.end(), replay_segments.begin(),
      [this](const auto &p) {
        auto ret = journal_seq_t{
          p.second.segment_seq,
          paddr_t::make_seg_paddr(
            p.first,
            sm_group.get_block_size())
        };
        return std::make_pair(ret, p.second);
      });
    // 首段可能只需要后半段，改用实际日志尾偏移。
    replay_segments[0].first.offset = journal_tail_paddr;
    return prep_replay_segments_fut(
      replay_ertr::ready_future_marker{});
  });
}

// 用最新段头初始化裁剪器，再合并开段以来记录的尾更新。
SegmentedJournal::scan_last_segment_ertr::future<>
SegmentedJournal::scan_last_segment(
  const segment_id_t &segment_id,
  const segment_header_t &segment_header)
{
  LOG_PREFIX(SegmentedJournal::scan_last_segment);
  assert(segment_id == segment_header.physical_segment_id);
  // 先恢复段头快照，即使段中没有记录也有可用边界。
  trimmer.update_journal_tails(
      segment_header.dirty_tail, segment_header.alloc_tail);
  // 从零偏移建立游标，设备组初始化时会跳过段头。
  auto seq = journal_seq_t{
    segment_header.segment_seq,
    paddr_t::make_seg_paddr(segment_id, 0)
  };
  INFO("scanning journal tail deltas -- {}", segment_header);
  // 让游标和处理回调保持到整段异步扫描完成。
  return seastar::do_with(
    scan_valid_records_cursor(seq),
    SegmentManagerGroup::found_record_handler_t(
      [FNAME, this](
        record_locator_t locator,
        const record_group_header_t& record_group_header,
        const bufferlist& mdbuf
      ) -> SegmentManagerGroup::scan_valid_records_ertr::future<>
    {
      DEBUG("decoding {} at {}", record_group_header, locator);
      bool has_tail_delta = false;
      // 先只解析记录头，以免对纯前台事务组展开全部增量。
      auto maybe_headers = try_decode_record_headers(
          record_group_header, mdbuf);
      // 有效组无法解析记录头时视为不变量破坏并终止。
      if (!maybe_headers) {
        // This should be impossible, we did check the crc on the mdbuf
        ERROR("unable to decode headers from {} at {}",
              record_group_header, locator);
        ceph_abort();
      }
      // 逐条检查事务类型，只要存在后台事务就要查找尾增量。
      for (auto &record_header : *maybe_headers) {
        ceph_assert(is_valid_transaction(record_header.type));
        // 后台事务可能推进回收进度，不能只依赖段头快照。
        if (is_background_transaction(record_header.type)) {
          has_tail_delta = true;
        }
      }
      // 纯前台组跳过增量解码，继续扫描下一组。
      if (has_tail_delta) {
        bool found_delta = false;
        // 按组内各记录的基址解码全部增量。
        auto maybe_record_deltas_list = try_decode_deltas(
          record_group_header, mdbuf, locator.record_block_base);
        // 最新段的尾恢复不能忽略解码失败，此处直接终止。
        if (!maybe_record_deltas_list) {
          ERROR("unable to decode deltas from {} at {}",
                record_group_header, locator);
          ceph_abort();
        }
        // 依记录顺序遍历组内增量，使较晚的尾更新最后生效。
        for (auto &record_deltas : *maybe_record_deltas_list) {
          for (auto &[ctime, delta] : record_deltas.deltas) {
            // 此轮只处理日志尾，数据修改留给正式回放。
            if (delta.type == extent_types_t::JOURNAL_TAIL) {
              found_delta = true;
              journal_tail_delta_t tail_delta;
              // 从增量负载取出同时保存的脏尾和分配尾。
              decode(tail_delta, delta.bl);
              auto start_seq = locator.write_result.start_seq;
              DEBUG("got {}, at {}", tail_delta, start_seq);
              // 两条尾均有效才可交给裁剪器。
              ceph_assert(tail_delta.dirty_tail != JOURNAL_SEQ_NULL);
              ceph_assert(tail_delta.alloc_tail != JOURNAL_SEQ_NULL);
              // 合并本组记录的进度，供稍后筛选回放段。
              trimmer.update_journal_tails(
                  tail_delta.dirty_tail, tail_delta.alloc_tail);
            }
          }
        }
        // 发现后台事务的组必须至少包含一条尾增量。
        ceph_assert(found_delta);
      }
      return seastar::now();
    }),
    [this, nonce=segment_header.segment_nonce](auto &cursor, auto &handler)
  {
    // 用最新段头标记筛除旧数据，不以字节预算提前截断。
    return sm_group.scan_valid_records(
      cursor,
      nonce,
      std::numeric_limits<std::size_t>::max(),
      handler);
  });
}

// 依次展开一个段中的有效记录组、记录和增量。
SegmentedJournal::replay_ertr::future<>
SegmentedJournal::replay_segment(
  journal_seq_t seq,
  segment_header_t header,
  scan_delta_handler_t &handler)
{
  LOG_PREFIX(Journal::replay_segment);
  INFO("starting at {} -- {}", seq, header);
  // 持有本段游标及组处理器直到扫描结束。
  return seastar::do_with(
    scan_valid_records_cursor(seq),
    SegmentManagerGroup::found_record_handler_t(
      [&handler, this](
      record_locator_t locator,
      const record_group_header_t& header,
      const bufferlist& mdbuf)
      -> SegmentManagerGroup::scan_valid_records_ertr::future<>
    {
      LOG_PREFIX(Journal::replay_segment);
      ++stats.num_record_groups;
      // 根据组内元数据和数据基址解出每条记录的增量。
      auto maybe_record_deltas_list = try_decode_deltas(
          header, mdbuf, locator.record_block_base);
      // 正式回放解码失败时返回输入输出错误，停止后续段的处理。
      if (!maybe_record_deltas_list) {
        // This should be impossible, we did check the crc on the mdbuf
        ERROR("unable to decode deltas for record {} at {}",
              header, locator);
        return crimson::ct_error::input_output_error::make();
      }

      // 将解码列表移入异步作用域，保证各层遍历引用有效。
      return seastar::do_with(
        std::move(*maybe_record_deltas_list),
        [write_result=locator.write_result,
         this,
         FNAME,
         &handler](auto& record_deltas_list)
      {
        // 按组内编码顺序等待每条记录完成。
        return crimson::do_for_each(
          record_deltas_list,
          [write_result,
           this,
           FNAME,
           &handler](record_deltas_t& record_deltas)
        {
          ++stats.num_records;
          // 本条使用独立的数据基址，写入范围仍取整组结果。
          auto locator = record_locator_t{
            record_deltas.record_block_base,
            write_result
          };
          DEBUG("processing {} deltas at block_base {}",
                record_deltas.deltas.size(),
                locator);
          // 前一个增量成功返回后才向处理器交付下一个。
          return crimson::do_for_each(
            record_deltas.deltas,
            [locator,
             &handler](auto &p)
          {
	    auto& modify_time = p.first;
	    auto& delta = p.second;
            // 保留修改时间，忽略是否应用的返回值但继续传播错误。
            return handler(locator, delta, modify_time).discard_result();
          });
        });
      });
    }),
    [=, this](auto &cursor, auto &dhandler) {
      // 使用该段头中的标记扫描到有效记录末端。
      return sm_group.scan_valid_records(
	cursor,
	header.segment_nonce,
	std::numeric_limits<size_t>::max(),
	dhandler
      ).handle_error(
	replay_ertr::pass_further{},
	crimson::ct_error::assert_all(
	  "shouldn't meet with any other error other replay_ertr"
	)
      );
    }
  );
}

// 顺序复用准备好的各段起点，传入的尾参数不再参与定位。
SegmentedJournal::replay_ret
SegmentedJournal::scan_valid_record_delta(
  scan_delta_handler_t &&delta_handler,
  journal_seq_t tail)
{
  // 移入处理器，保证跨段异步等待时引用仍有效。
  auto handler = std::move(delta_handler);
  // 同一处理器依次接收各段增量，出错后不继续下一段。
  for (auto &[seq, header] : replay_segments) {
    co_await replay_segment(seq, header, handler);
  }
}

// 发现日志段、恢复裁剪边界，再向缓存交付仍适用的增量。
SegmentedJournal::replay_ret SegmentedJournal::replay(
  delta_handler_t &&delta_handler)
{
  LOG_PREFIX(Journal::replay);
  auto handler = std::move(delta_handler);
  // 从设备组收集日志段头，随后按逻辑序号重排。
  auto segment_headers = co_await sm_group.find_journal_segment_headers();
  INFO("got {} segments", segment_headers.size());
  // 准备阶段已扫描最新段并定位实际起始偏移。
  co_await prep_replay_segments(std::move(segment_headers));
  alloc_map_t alloc_map;
  // 分段缓存配随机块数据时，工厂要求先扫描地址清除历史。
  if (scan_alloc_on_startup) {
    // 记录每个物理地址最后一次清除所在的组起点。
    alloc_map = co_await scan_alloc_map();
  }
  auto d_handler = [&handler, this, &alloc_map](
    const record_locator_t &locator,
    const delta_info_t &delta,
    sea_time_point modify_time) -> replay_ertr::future<bool> {
    // 只过滤严格早于同地址清除记录的增量，同组记录仍交给上层。
    if (auto it = alloc_map.find(delta.paddr);
        it != alloc_map.end() &&
        it->second > locator.write_result.start_seq) {
      co_return true;
    }
    // 将组位置、两条裁剪边界和修改时间传给缓存回放路径。
    auto ret = co_await handler(
      locator,
      delta,
      get_dirty_tail(),
      get_alloc_tail(),
      modify_time);
    auto [is_applied, ext] = ret;
    // 只有上层实际应用的增量才进入分类计数。
    if (is_applied) {
      // see Cache::replay_delta()
      // 日志尾已在准备阶段恢复，不能当成缓存修改再次应用。
      assert(delta.type != extent_types_t::JOURNAL_TAIL);
      if (delta.type == extent_types_t::ALLOC_INFO) {
        ++stats.num_alloc_deltas;
      } else {
        ++stats.num_dirty_deltas;
      }
    }
    co_return true;
  };
  // 按接口传入两条尾的较早者，具体扫描仍使用预先定位的段列表。
  journal_seq_t tail = get_dirty_tail() <= get_alloc_tail() ?
    get_dirty_tail() : get_alloc_tail();
  // 返回整轮扫描结果，任何段的回放错误都会传到挂载路径。
  co_return co_await scan_valid_record_delta(std::move(d_handler), tail);
  INFO("replay done, record_groups={}, records={}, "
       "alloc_deltas={}, dirty_deltas={}",
       stats.num_record_groups,
       stats.num_records,
       stats.num_alloc_deltas,
       stats.num_dirty_deltas);
}

// 刷新通过排序句柄等待前序提交通过流水线。
seastar::future<> SegmentedJournal::flush(OrderingHandle &handle)
{
  LOG_PREFIX(SegmentedJournal::flush);
  DEBUG("H{} flush ...", (void*)&handle);
  assert(write_pipeline);
  // 先进入有序并发的设备阶段，和正常日志写共享排队顺序。
  return handle.enter(write_pipeline->device_submission
  ).then([this, &handle] {
    // 再进入有序独占的收尾阶段，此处没有额外设备刷盘调用。
    return handle.enter(write_pipeline->finalize);
  }).then([FNAME, &handle] {
    DEBUG("H{} flush done", (void*)&handle);
  });
}

// 在记录尚未移交前处理等待和换段，成功写入后按序完成提交。
SegmentedJournal::submit_record_ertr::future<>
SegmentedJournal::do_submit_record(
  record_t &&record,
  OrderingHandle &handle,
  on_submission_func_t &&on_submission)
{
  LOG_PREFIX(SegmentedJournal::do_submit_record);
  // 待刷批阻塞或正在换段时，先等待提交器放行。
  if (!record_submitter.is_available()) {
    DEBUG("H{} wait ...", (void*)&handle);
    // 将记录和回调移入续体，等待失败不会执行后续提交。
    return record_submitter.wait_available(
    ).safe_then([this, record=std::move(record), &handle,
		 on_submission=std::move(on_submission)]() mutable {
      // 唤醒后其他请求可能已占用资源，重新判断可用性。
      return do_submit_record(
	std::move(record), handle, std::move(on_submission));
    });
  }
  // 以当前待写批加新记录的总长度判断是否换段。
  auto action = record_submitter.check_action(record.size);
  // 本段容纳不了整组时先发出旧批并切换到新段。
  if (action == RecordSubmitter::action_t::ROLL) {
    DEBUG("H{} roll, unavailable ...", (void*)&handle);
    // 只有换段成功才用保留下来的记录和回调重试。
    return record_submitter.roll_segment(
    ).safe_then([this, record=std::move(record), &handle,
		 on_submission=std::move(on_submission)]() mutable {
      // 新段写点和批次可能已变，不能复用此前的动作判断。
      return do_submit_record(
	std::move(record), handle, std::move(on_submission));
    });
  } else { // SUBMIT_FULL/NOT_FULL
    DEBUG("H{} submit {} ...",
          (void*)&handle,
          action == RecordSubmitter::action_t::SUBMIT_FULL ?
          "FULL" : "NOT_FULL");
    // 两种可提交动作都交给提交器决定立即写或暂存。
    auto submit_ret = record_submitter.submit(std::move(record));
    // submit_ret.record_base_regardless_md is wrong for journaling
    // 进入有序并发阶段后等待设备结果，不再独占准备阶段。
    return handle.enter(write_pipeline->device_submission
    ).then([submit_fut=std::move(submit_ret.future)]() mutable {
      // 写失败时跳过下面的收尾和事务回调。
      return std::move(submit_fut);
    }).safe_then([FNAME, this, &handle, on_submission=std::move(on_submission)
		 ](record_locator_t result) mutable {
      // 设备可能乱序完成，进入有序独占阶段后才能推进提交边界。
      return handle.enter(write_pipeline->finalize
      ).then([FNAME, this, result, &handle,
	      on_submission=std::move(on_submission)] {
        DEBUG("H{} finish with {}", (void*)&handle, result);
        // 同一批内的记录共用写入末端，允许重复确认该序号。
        auto new_committed_to = result.write_result.get_end_seq();
        record_submitter.update_committed_to(new_committed_to);
        // 由事务管理器按本条实际数据基址完成缓存提交并更新裁剪进度。
        std::invoke(on_submission, result);
	return seastar::now();
      });
    });
  }
}

// 在任何等待和换段之前排除连空段也放不下的记录。
SegmentedJournal::submit_record_ertr::future<>
SegmentedJournal::submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission)
{
  LOG_PREFIX(SegmentedJournal::submit_record);
  DEBUG("H{} {} start ...", (void*)&handle, record);
  // 提交前必须由上层绑定排序流水线。
  assert(write_pipeline);
  // 按单条独立成组计算大小，计入组头和设备块对齐。
  auto expected_size = record_group_size_t(
      record.size,
      journal_segment_allocator.get_block_size()
  ).get_encoded_length();
  // 以扣除段头尾后的新段容量作为硬上限。
  auto max_record_length = journal_segment_allocator.get_max_write_length();
  // 超限时直接返回范围错误，避免反复换段仍然放不下。
  if (expected_size > max_record_length) {
    ERROR("H{} {} exceeds max record size 0x{:x}",
          (void*)&handle, record, max_record_length);
    return crimson::ct_error::erange::make();
  }

  // 此后只需判断当前段余量和组批状态。
  return do_submit_record(
    std::move(record), handle, std::move(on_submission));
}

}
