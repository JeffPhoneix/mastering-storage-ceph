// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "include/buffer.h"
#include "include/denc.h"

#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/segment_manager_group.h"
#include "crimson/os/seastore/ordering_handle.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/osd/exceptions.h"
#include "segment_allocator.h"
#include "crimson/os/seastore/segment_seq_allocator.h"
#include "record_submitter.h"

namespace crimson::os::seastore::journal {
/**
 * Manages stream of atomically written records to a SegmentManager.
 */
// 将事务记录顺序追加到日志段，挂载时按逻辑段序号重建回放范围。
class SegmentedJournal : public Journal {
public:
  // 借用段提供者和裁剪器，工厂决定启动时是否额外扫描地址释放记录。
  SegmentedJournal(
      store_index_t store_index,
      SegmentProvider &segment_provider,
      JournalTrimmer &trimmer,
      bool scan_alloc_on_startup);
  // 析构不执行异步封段，调用方需显式关闭。
  ~SegmentedJournal() {}

  // 返回事务管理器和分配器共用的裁剪进度。
  JournalTrimmer &get_trimmer() final {
    return trimmer;
  }

  writer_stats_t get_writer_stats() const final {
    return record_submitter.get_stats();
  }

  // 新建首段，返回第一个记录可用的位置。
  open_for_mkfs_ret open_for_mkfs() final;

  // 回放恢复序号和两条尾后另开新段。
  open_for_mount_ret open_for_mount() final;

  // 在提交器空闲后写段尾并关闭当前段。
  close_ertr::future<> close() final;

  // 检查单条记录上限，通过后将记录和完成回调交给提交路径。
  submit_record_ertr::future<> submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission) final;

  // 让同一排序句柄依次经过设备提交和独占收尾阶段。
  seastar::future<> flush(OrderingHandle &handle) final;

  // 先恢复裁剪边界，再按记录顺序交付可用增量。
  replay_ret replay(delta_handler_t &&delta_handler) final;

  // 绑定外部流水线，使提交和刷新使用相同的排序阶段。
  void set_write_pipeline(WritePipeline *_write_pipeline) final {
    write_pipeline = _write_pipeline;
  }

  // 供上层识别按段追加的后端。
  backend_type_t get_type() final {
    return backend_type_t::SEGMENTED;
  }

  // 此后端始终要求软件校验。
  bool is_checksum_needed() final {
    // segmented journal always requires checksum
    return true;
  }

  // 单组长度上限由新段扣除段头尾后的空间决定。
  extent_len_t get_max_write_length() const final {
    return journal_segment_allocator.get_max_write_length();
  }

private:
  // 在等待可用和换段后重新试算，写成功才执行回调。
  submit_record_ertr::future<> do_submit_record(
    record_t &&record,
    OrderingHandle &handle,
    on_submission_func_t &&on_submission);

  // 打开提交器时传入的分片内存储实例编号。
  store_index_t store_index;
  // 持有日志专用序号分配器，回放后从最大序号的下一号继续。
  SegmentSeqAllocatorRef segment_seq_allocator;
  // 管理活动日志段与下一写点，向提交器提供空间。
  SegmentAllocator journal_segment_allocator;
  // 控制批次和并发深度，并保存有序确认的写入末端。
  RecordSubmitter record_submitter;
  // 借用设备组查找段头和扫描有效记录。
  SegmentManagerGroup &sm_group;
  // 维护脏尾与分配尾，开新段和回放共用。
  JournalTrimmer &trimmer;
  // 由事务管理器注入，提交和刷新前必须有效。
  WritePipeline* write_pipeline = nullptr;

  /// return ordered vector of segments to replay
  // 准备结果保存在成员列表中，异步结果只传递完成或错误。
  using prep_replay_segments_fut = replay_ertr::future<>;
  // 按段序号排序并裁去有效日志尾之前的段。
  prep_replay_segments_fut prep_replay_segments(
    std::vector<std::pair<segment_id_t, segment_header_t>> segments);

  /// scan the last segment for tail deltas
  // 最后一个段的扫描沿用日志回放错误集合。
  using scan_last_segment_ertr = replay_ertr;
  // 用最新段头和段内后台事务恢复两条尾。
  scan_last_segment_ertr::future<> scan_last_segment(
      const segment_id_t&, const segment_header_t&);

  struct replay_stats_t {
    std::size_t num_record_groups = 0;
    std::size_t num_records = 0;
    std::size_t num_alloc_deltas = 0;
    std::size_t num_dirty_deltas = 0;
  } stats;

  // 分段缓存承载随机块数据的日志时，启动需额外识别已清除地址。
  const bool scan_alloc_on_startup = false;
  // 每项绑定该段的扫描起点和用于验证记录的段头。
  using replay_segments_t = std::vector<
    std::pair<journal_seq_t, segment_header_t>>;
  // 按逻辑序号排列，供地址预扫描和正式回放复用。
  replay_segments_t replay_segments;

  /// replays records starting at start through end of segment
  // 从指定段内偏移开始，逐组解码并按序调用增量处理器。
  replay_ertr::future<>
  replay_segment(
    journal_seq_t start,             ///< [in] starting addr, seq
    segment_header_t header,         ///< [in] segment header
    scan_delta_handler_t &delta_handler  ///< [in] processes deltas in order
  );

  // 读取最后一段扫描后确定的脏数据恢复边界。
  journal_seq_t get_dirty_tail() const final {
    return trimmer.get_dirty_tail();
  }

  // 读取分配信息恢复边界，供构造释放映射和应用增量。
  journal_seq_t get_alloc_tail() const final {
    return trimmer.get_alloc_tail();
  }

  // 实际起点已写入回放列表，调用时不再用尾参数重新定位。
  replay_ret scan_valid_record_delta(
    scan_delta_handler_t &&delta_handler,
    journal_seq_t tail) final;
};

}
