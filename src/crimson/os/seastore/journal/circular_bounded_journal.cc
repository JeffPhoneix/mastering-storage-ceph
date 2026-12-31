// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/iterator/counting_iterator.hpp>

#include "crimson/common/errorator-utils.h"
#include "include/intarith.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/journal/circular_bounded_journal.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/journal/circular_journal_space.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore::journal {

// 将随机块设备封装成固定环形空间，交给通用记录提交器分配写点。
CircularBoundedJournal::CircularBoundedJournal(
    store_index_t store_index,
    JournalTrimmer &trimmer,
    RBMDevice* device,
    const std::string &path)
  : store_index(store_index),
    trimmer(trimmer), path(path),
  cjs(device),
  // 分别按在途写数、每批记录数、编码字节阈值和有效字节占比控制组批。
  record_submitter(crimson::common::get_conf<uint64_t>(
      "seastore_journal_iodepth_limit"),
    crimson::common::get_conf<uint64_t>(
      "seastore_journal_batch_capacity"),
    crimson::common::get_conf<Option::size_t>(
      "seastore_journal_batch_flush_size"),
    crimson::common::get_conf<double>(
      "seastore_journal_batch_preferred_fullness"),
    cjs)
{
  register_metrics();
}

// 格式化时先让分配器建立并写出空日志头。
CircularBoundedJournal::open_for_mkfs_ret
CircularBoundedJournal::open_for_mkfs()
{
  // 传入新建标志，成功后才返回记录区首个可写序号。
  return record_submitter.open(store_index, true
  ).safe_then([this](auto ret) {
    return open_for_mkfs_ret(
      open_for_mkfs_ertr::ready_future_marker{},
      get_written_to());
  });
}

// 挂载在回放之后打开，接续最后一个有效记录组。
CircularBoundedJournal::open_for_mount_ret
CircularBoundedJournal::open_for_mount()
{
  // 关闭新建分支，防止重置从设备恢复的两条尾。
  return record_submitter.open(store_index, false
  ).safe_then([this](auto ret) {
    return open_for_mount_ret(
      open_for_mount_ertr::ready_future_marker{},
      get_written_to());
  });
}

// 由提交器检查在途写已清空，再交给环形空间写头。
CircularBoundedJournal::close_ertr::future<> CircularBoundedJournal::close()
{
  return record_submitter.close();
}

// 在当前流水线句柄下提交一条事务记录并按序通知事务管理器。
CircularBoundedJournal::submit_record_ertr::future<>
CircularBoundedJournal::submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission)
{
  LOG_PREFIX(CircularBoundedJournal::submit_record);
  DEBUG("H{} {} start ...", (void*)&handle, record);
  // 进入设备提交和收尾阶段都依赖外部注入的流水线。
  assert(write_pipeline);

  stats.submit_record_count++;
  stats.submit_record_size += record.size.get_raw_mdlength();
  auto start = ceph::mono_clock::now();

  RecordSubmitter::action_t action;
  bool waited = false;
  bool rolled = false;
  // 每次异步等待后重新判断可用性和整组长度，此前尚未移走记录。
  while (true) {
    // 换圈或满深度待刷时暂停接收，已有切换错误也从等待路径返回。
    if (!record_submitter.is_available()) {
      DEBUG("H{} wait ...", (void*)&handle);

      auto wait_start = ceph::mono_clock::now();

      // 唤醒只表示状态有变化，其他提交可能已再次占用资源。
      co_await record_submitter.wait_available();

      if (!waited) {
	stats.submit_record_wait_count++;
	waited = true;
      }
      stats.submit_record_wait_latency_total +=
	ceph::mono_clock::now() - wait_start;
      continue;
    }
    // 将现有待写记录和新记录一起估算，避免整组跨越环尾。
    action = record_submitter.check_action(record.size);
    // 放不下时先处理旧批，当前记录留到新圈重新评估。
    if (action == RecordSubmitter::action_t::ROLL) {

      auto roll_start = ceph::mono_clock::now();

      // 等待换圈流程放行，错误会阻止当前记录进入提交器。
      co_await record_submitter.roll_segment();

      if (!rolled) {
	stats.submit_record_roll_count++;
	rolled = true;
      }
      stats.submit_record_roll_latency_total +=
	ceph::mono_clock::now() - roll_start;
      continue;
    }
    break;
  }

  DEBUG("H{} submit {} ...",
	(void*)&handle,
	action == RecordSubmitter::action_t::SUBMIT_FULL ?
	"FULL" : "NOT_FULL");
  // 移交记录并取得完成通知，记录可能仍在待写批中。
  auto submit_ret = record_submitter.submit(std::move(record));
  // submit_ret.record_base_regardless_md is wrong for journaling
  // 先进入设备提交阶段，让后续准备工作可以继续。
  co_await handle.enter(write_pipeline->device_submission);

  // 等到整组写成功才有本条数据基址，失败不会执行提交回调。
  record_locator_t result = co_await std::move(submit_ret.future);

  // 按流水线顺序收尾，避免设备乱序完成导致提交边界倒退。
  co_await handle.enter(write_pipeline->finalize);

  DEBUG("H{} finish with {}", (void*)&handle, result);
  // 同批记录共用组末端，后续组头可引用这条提交边界。
  auto new_committed_to = result.write_result.get_end_seq();
  record_submitter.update_committed_to(new_committed_to);
  // 事务管理器在回调中完成缓存提交并重新计算两条尾。
  std::invoke(on_submission, result);

  stats.submit_record_latency_total += ceph::mono_clock::now() - start;

  // 只有裁剪事务在此等待头块更新，普通提交不逐次写头。
  if (is_trim_transaction(t_src)) {
    // 回调后再取裁剪进度，纯随机块配置可关闭分配尾跟踪，此时分配尾可能为空。
    co_await update_journal_tail(
      trimmer.get_dirty_tail(),
      trimmer.get_alloc_tail());
  }
}

// 扫描一段连续记录，把组级写入范围和记录各自的数据基址交给回放。
Journal::replay_ret CircularBoundedJournal::replay_segment(
   scan_delta_handler_t &handler, scan_valid_records_cursor& cursor)
{
  LOG_PREFIX(Journal::replay_segment);
  // 让扫描回调存活到本次异步扫描结束。
  return seastar::do_with(
    RecordScanner::found_record_handler_t(
      [this, &handler, FNAME](
      record_locator_t locator,
      const record_group_header_t& r_header,
      const bufferlist& mdbuf)
      -> RecordScanner::scan_valid_records_ertr::future<>
    {
      // 依据组元数据和数据区起点解出各记录的增量列表。
      auto maybe_record_deltas_list = try_decode_deltas(
        r_header, mdbuf, locator.record_block_base);
      // 已通过扫描却无法解码的记录按输入输出错误终止回放。
      if (!maybe_record_deltas_list) {
        // This should be impossible, we did check the crc on the mdbuf
        ERROR("unable to decode deltas for record {} at {}",
              r_header, locator.record_block_base);
        return crimson::ct_error::input_output_error::make();
      }
      assert(locator.write_result.start_seq != JOURNAL_SEQ_NULL);
      auto cursor_addr = convert_paddr_to_abs_addr(locator.write_result.start_seq.offset);
      DEBUG("{} at {}", r_header, cursor_addr);
      journal_seq_t start_seq = locator.write_result.start_seq;
      // 组长度同时包含对齐后的元数据与数据字节。
      auto write_result = write_result_t{
	start_seq,
        r_header.mdlength + r_header.dlength
      };
      auto expected_seq = locator.write_result.start_seq.segment_seq;
      // 从组起点推进整个编码长度以恢复下一次追加地址。
      cursor_addr += (r_header.mdlength + r_header.dlength);
      // 到达物理末端时转到下一圈首块，并调整下发的写入起点。
      if (cursor_addr >= get_journal_end()) {
        cursor_addr = get_records_start();
        ++expected_seq;
        paddr_t addr = convert_abs_addr_to_paddr(
          cursor_addr,
          get_device_id());
        write_result.start_seq.offset = addr;
        write_result.start_seq.segment_seq = expected_seq;
      }
      paddr_t addr = convert_abs_addr_to_paddr(
        cursor_addr,
        get_device_id());
      // 更新写点先于增量处理，即使上层过滤本组也要越过它。
      set_written_to(
        journal_seq_t{expected_seq, addr});
      // 持有解码结果，直到组内所有异步处理结束。
      return seastar::do_with(
        std::move(*maybe_record_deltas_list),
        [write_result,
        &handler,
        FNAME](auto& record_deltas_list) {
        // 依次处理组中每条记录，保持编码顺序。
        return crimson::do_for_each(
          record_deltas_list,
          [write_result,
          &handler, FNAME](record_deltas_t& record_deltas) {
          // 各记录的数据基址不同，但共享组级写入结果。
          auto locator = record_locator_t{
            record_deltas.record_block_base,
            write_result
          };
          DEBUG("processing {} deltas at block_base {}",
              record_deltas.deltas.size(),
              locator);
          // 同一记录的增量也逐个等待，避免后续修改抢先应用。
          return crimson::do_for_each(
            record_deltas.deltas,
            [locator,
            &handler](auto& p) {
            auto& modify_time = p.first;
            auto& delta = p.second;
            // 传递修改时间并忽略是否应用的布尔值，错误仍会中止遍历。
            return handler(
              locator,
              delta,
              modify_time).discard_result();
          });
        });
      });
    }),
    [=, this, &cursor](auto &dhandler) {
      // 使用头块标记校验记录，字节预算取最大值以扫描完整区间。
      return scan_valid_records(
        cursor,
	cjs.get_cbj_header().magic,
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


// 保持同一个扫描游标，从给定尾部追到可能绕回后的有效末端。
Journal::replay_ret CircularBoundedJournal::scan_valid_record_delta(
   scan_delta_handler_t &&handler, journal_seq_t tail)
{
  LOG_PREFIX(Journal::scan_valid_record_delta);
  INFO("starting at {} ", tail);
  // 游标、处理器和是否已绕回的标志跨轮保留。
  return seastar::do_with(
    scan_valid_records_cursor(tail),
    std::move(handler),
    bool(false),
    [this] (auto &cursor, auto &handler, auto &rolled) {
    return crimson::repeat([this, &handler, &cursor, &rolled]()
    -> replay_ertr::future<seastar::stop_iteration>
    {
      // 先扫描当前地址到本圈有效记录末端。
      return replay_segment(handler, cursor
      ).safe_then([this, &cursor, &rolled] {
        // 首轮清除结束标记，允许继续探测物理起点的下一圈记录。
        if (!rolled) {
          cursor.last_valid_header_found = false;
        }
        // 游标未结束时换到首块，下一轮用递增的圈号排除旧记录。
        if (!cursor.is_complete()) {
          try_read_rolled_header(cursor);
	  rolled = true;
          return replay_ertr::make_ready_future<
            seastar::stop_iteration>(seastar::stop_iteration::no);
        }
        // 扫描器已确认结束且没有待处理记录时退出。
        return replay_ertr::make_ready_future<
          seastar::stop_iteration>(seastar::stop_iteration::yes);
      });
    });
  });
}

// 将通用扫描器的物理地址转换为随机块设备读请求。
RecordScanner::read_ret CircularBoundedJournal::read(paddr_t start, size_t len) 
{
  LOG_PREFIX(CircularBoundedJournal::read);
  rbm_abs_addr addr = convert_paddr_to_abs_addr(start);
  DEBUG("reading data from addr {} read length {}", addr, len);
  // 按要求的字节数分配设备缓冲并由完成回调持有。
  auto bptr = bufferptr(cjs.get_device().alloc_io_buffer(len));
  // 读成功后把缓冲交回扫描器，读错误跳过成功分支。
  return cjs.read(addr, bptr 
  ).safe_then([bptr=std::move(bptr)]() {
    return read_ret(
      RecordScanner::read_ertr::ready_future_marker{},
      std::move(bptr)
    );
  });
}

// 根据记录所在位置校验组头引用的已提交圈号。
bool CircularBoundedJournal::is_record_segment_seq_invalid(
  scan_valid_records_cursor &cursor,
  record_group_header_t &r_header) 
{
  LOG_PREFIX(CircularBoundedJournal::is_record_segment_seq_invalid);
  auto print_invalid = [FNAME](auto &r_header) {
    DEBUG("invalid header: {}", r_header);
    return true;
  };
  // 环首组只能引用上一圈的提交进度，首圈还需处理空序号。
  if (cursor.seq.offset == convert_abs_addr_to_paddr(
      get_records_start(), get_device_id())) {
    if ((r_header.committed_to.segment_seq == NULL_SEG_SEQ &&
	cursor.seq.segment_seq != 0) ||
	r_header.committed_to.segment_seq != cursor.seq.segment_seq - 1) {
      return print_invalid(r_header);
    }
  // 非首组通常引用本圈，落后时还要检查在途写造成的例外。
  } else if (r_header.committed_to.segment_seq != cursor.seq.segment_seq) {
    /*
     * Assuing that seastore issues several records using submit_recods() 
     * as shown in the following example. 
     *
     * Example )
     * 	a. submit_record(a);
     * 	b. submit_record(b);
     *  c. submit_record(c);
     *  d. roll to begin
     *  e. submit_record(d);
     *  f. submit_record(e);
     *  g. submit_record(f);
     *
     * In this example, we need to consider the two cases.
     * case 1)
     * 	records a - e were issued in a batch manner
     * case 2)
     *  When starts to submit_record(e) at step 6, submit(b) has completed its finalize phase, 
     *  so the header of e's committed_to points to the end of b.
     *
     * To handle these cases correctly, the following condition is added.
     */
    // 允许继续引用上一圈，但必须与上次提交同圈且偏移不倒退。
    if ((r_header.committed_to.offset >= cursor.last_committed.offset &&
	r_header.committed_to.segment_seq == cursor.last_committed.segment_seq) &&
	r_header.committed_to.segment_seq == cursor.seq.segment_seq - 1) {
      return false;
    }
    // 其他圈号不匹配的记录视为残留，不能继续按当前圈回放。
    return print_invalid(r_header);
  }
  return false;
}

// 从头块恢复候选起点，按尾部更新、地址释放和实际应用三步回放。
Journal::replay_ret CircularBoundedJournal::replay(
    delta_handler_t &&delta_handler)
{
  /*
   * read records from last applied record prior to written_to, and replay
   */
  // 将调用者的处理器移入协程，供最后一轮扫描使用。
  auto d_handler = std::move(delta_handler);
  LOG_PREFIX(CircularBoundedJournal::replay);
  // 先读固定头，设备或解码错误由挂载错误路径接收。
  auto p = co_await cjs.read_header().handle_error(
    open_for_mount_ertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error read_header"));
  // 此处直接解引用可选值，未单独处理头校验不符返回的空值。
  auto &[head, bl] = *p;
  // 将读出的边界和格式化标记安装到分配器后再开始扫描。
  cjs.set_cbj_header(head);
  DEBUG("header : {}", cjs.get_cbj_header());
  cjs.set_initialized(true);
  std::map<paddr_t, std::pair<CachedExtentRef, uint32_t>> crc_info;
  // 取较早的尾，避免遗漏另一类尚需恢复的增量。
  auto tail = get_dirty_tail() <= get_alloc_tail() ?
    get_dirty_tail() : get_alloc_tail();
  // 以起点作为空扫描的写点，每发现一组有效记录再推进。
  set_written_to(tail);
  // the first pass to find the real journal tail.
  auto find_tail = [this](
    const auto&,
    const auto &e,
    sea_time_point) {
    // 首轮只从尾部增量中提取比头块更新的裁剪进度。
    if (e.type == extent_types_t::JOURNAL_TAIL) {
      journal_tail_delta_t tails;
      decode(tails, e.bl);
      // 两条边界各自向前合并，此时不覆盖设备头。
      cjs.update_journal_tail_on_startup(
        tails.dirty_tail, tails.alloc_tail);
    }
    return replay_ertr::make_ready_future<bool>(true);
  };
  // 从头块给出的旧起点扫描，找出日志内已记录的新尾。
  co_await scan_valid_record_delta(std::move(find_tail), tail);
  // The second pass to build the paddr->journal_seq_t map
  // from extent allocations
  // 用更新后的较早尾建立物理地址到最近清除序号的映射。
  alloc_map_t map = co_await scan_alloc_map();
  auto call_d_handler_if_valid = [this, &map, &d_handler, &crc_info](
    const auto &offsets,
    const auto &e,
    sea_time_point modify_time)
  {
    // 地址没有清除记录或本组不早于清除时才允许交给上层。
    if (map.find(e.paddr) == map.end() ||
        map[e.paddr] <= offsets.write_result.start_seq) {
      // 将恢复后的两条尾一同传给增量处理器，由它判断是否实际应用。
      return d_handler(
        offsets,
        e,
        get_dirty_tail(),
        get_alloc_tail(),
        modify_time
      ).safe_then([&e, &crc_info](auto ret) {
        auto [applied, ext] = ret;
        // 只保留已应用且支持原地重写的区间，后一次覆盖同地址的期望值。
        if (applied && ext && can_inplace_rewrite(
            ext->get_type())) {
          crc_info[ext->get_paddr()] =
            std::make_pair(ext, e.final_crc);
        }
        return replay_ertr::make_ready_future<bool>(applied);
      });
    }
    // 更晚的清除已使该地址的旧增量失效，跳过并继续扫描。
    return replay_ertr::make_ready_future<bool>(true);
  };
  // The third pass to replay deltas
  // 实际分发仍从最初保存的起点开始，过滤依据已是新边界。
  co_await scan_valid_record_delta(std::move(call_d_handler_if_valid), tail);
  // 全部增量应用后再逐地址核对最终校验值，避免拿中间版本比较。
  for (auto p : crc_info) {
    ceph_assert_always(p.second.first->get_last_committed_crc() == p.second.second);	
  }
  // 释放为校验而保留的缓存区间引用。
  crc_info.clear();
  // make sure that committed_to is JOURNAL_SEQ_NULL if jounal is the initial state
  // 空环保持提交序号为空，首个组头需要这一初始状态。
  if (get_written_to() != 
      journal_seq_t{0,
        convert_abs_addr_to_paddr(get_records_start(),
        get_device_id())}) {
    // 非空环将恢复出的下一写位置作为后续组头的已提交边界。
    record_submitter.update_committed_to(get_written_to());
  }
  // 将回放确定的两条尾发布给裁剪器，供挂载后的空间管理使用。
  trimmer.update_journal_tails(
    get_dirty_tail(),
    get_alloc_tail());
}

void CircularBoundedJournal::register_metrics()
{
  namespace sm = seastar::metrics;
  metrics.add_group(
    "seastore_cbj",
    {
      sm::make_gauge(
	"submit_record_count",
	[this] {
	  return stats.submit_record_count;
	}
      ),
      sm::make_gauge(
	"submit_record_size",
	[this] {
	  return stats.submit_record_size;
	}
      ),
      sm::make_gauge(
	"submit_record_latency_total",
	[this] {
	  return stats.submit_record_latency_total.count();
	}
      ),
      sm::make_gauge(
	"submit_record_latency_average",
	[this] {
	  return stats.submit_record_count > 0 ?
	    stats.submit_record_latency_total.count() /
	    stats.submit_record_count : 0.0;
	}
      ),
      sm::make_gauge(
	"submit_record_size_average",
	[this] {
	  return stats.submit_record_count > 0 ?
	    stats.submit_record_size /
	    stats.submit_record_count : 0;
	}
      ),
      sm::make_gauge(
	"submit_record_roll_count",
	[this] {
	  return stats.submit_record_roll_count;
	}
      ),
      sm::make_gauge(
	"submit_record_roll_latency_total",
	[this] {
	  return stats.submit_record_roll_latency_total.count();
	}
      ),
      sm::make_gauge(
	"submit_record_roll_latency_average",
	[this] {
	  return stats.submit_record_roll_count > 0 ?
	    stats.submit_record_roll_latency_total.count() /
	    stats.submit_record_roll_count : 0.0;
	}
      ),
      sm::make_gauge(
	"submit_record_wait_count",
	[this] {
	  return stats.submit_record_wait_count;
	}
      ),
      sm::make_gauge(
	"submit_record_wait_latency_total",
	[this] {
	  return stats.submit_record_wait_latency_total.count();
	}
      ),
      sm::make_gauge(
	"submit_record_wait_latency_average",
	[this] {
	  return stats.submit_record_wait_count > 0 ?
	    stats.submit_record_wait_latency_total.count() /
	    stats.submit_record_wait_count : 0.0;
	}
      )
    }
  );
}

}
