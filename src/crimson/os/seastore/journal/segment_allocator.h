// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <optional>
#include <seastar/core/circular_buffer.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_future.hh>

#include "include/buffer.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/segment_manager_group.h"
#include "crimson/os/seastore/segment_seq_allocator.h"
#include "crimson/os/seastore/journal/record_submitter.h"
#include "crimson/os/seastore/async_cleaner.h"

namespace crimson::os::seastore {
  class SegmentProvider;
  class JournalTrimmer;
}

namespace crimson::os::seastore::journal {

/**
 * SegmentAllocator
 *
 * Maintain an available segment for writes.
 */
// 为日志和段外数据共用顺序分配逻辑，负责写段头、追加和封段。
class SegmentAllocator : public JournalAllocator {

 public:
  // SegmentAllocator specific methods
  // 裁剪器非空时分配日志段，另由调用方提供类别、重写代和序号来源。
  SegmentAllocator(JournalTrimmer *trimmer,
                   data_category_t category,
                   rewrite_gen_t gen,
                   SegmentProvider &sp,
                   SegmentSeqAllocator &ssa);

  // 只有段头写成功且尚未开始封段时才能查询当前段号。
  segment_id_t get_segment_id() const {
    assert(can_write());
    return current_segment->get_segment_id();
  }

  // 新段容纳单个记录组的最大字节数要扣除对齐后的段头和段尾。
  extent_len_t get_max_write_length() const {
    return sm_group.get_segment_size() -
           sm_group.get_rounded_header_length() -
           sm_group.get_rounded_tail_length();
  }

 public:
  // overriding methods
  // 返回包含设备组、数据类别和重写代的写入目标名称。
  const std::string& get_name() const final {
    return print_name;
  }

  // 使用段管理器组的块长对齐元数据及段头尾。
  extent_len_t get_block_size() const final {
    return sm_group.get_block_size();
  }

  // 当前段引用移出后立即停止接受新写。
  bool can_write() const final {
    return !!current_segment;
  }

  // 取当前段头使用的标记，供组头编码及回放校验。
  segment_nonce_t get_nonce() const final {
    assert(can_write());
    return current_segment_nonce;
  }

  // returns true iff the current segment has insufficient space
  // 判断整个编码组能否落在段尾预留区之前。
  bool needs_roll(std::size_t length) const final {
    assert(can_write());
    assert(current_segment->get_write_capacity() ==
           sm_group.get_segment_size());
    // 从段容量中扣除封段时必须写入的尾块。
    auto write_capacity = current_segment->get_write_capacity() -
                          sm_group.get_rounded_tail_length();
    // 写到预留区起点恰好合法，超过才需要换段。
    return length + written_to > std::size_t(write_capacity);
  }

  // open for write and generate the correct print name
  // 新建和挂载都打开新段，只有初始日志段自行建立两条尾。
  open_ret open(bool is_mkfs) final;

  // close the current segment and initialize next one
  // 只有旧段成功关闭后才分配下一段。
  roll_ertr::future<> roll() final;

  // 将当前逻辑段序号和段内下一写偏移组合返回。
  journal_seq_t get_written_to() const final;

  // write the buffer, return the write result
  //
  // May be called concurrently, but writes may complete in any order.
  // If rolling/opening, no write is allowed.
  // 发出前预占连续空间，完成顺序不改变已分配的位置。
  write_ertr::future<> write(ceph::bufferlist&& to_write) final;

  using close_ertr = base_ertr;
  // 有活动段时先封段，成功或失败都会重置本地状态。
  close_ertr::future<> close() final;

  // 在记录入批时按区间数量汇总修改时间，供封段写入段尾。
  void update_modify_time(record_t& record) final {
    segment_provider.update_modify_time(
      get_segment_id(),
      record.modify_time,
      record.extents.size());
  }

 private:
  // 分配物理段并写头，成功结果指向头块之后。
  open_ret do_open(bool is_mkfs);

  // 撤销活动段引用并清空其专属的偏移和标记。
  void reset() {
    current_segment.reset();
    written_to = 0;

    current_segment_nonce = 0;
  }

  using close_segment_ertr = base_ertr;
  // 把写指针推进到固定尾块，写尾并关闭后通知段提供者。
  close_segment_ertr::future<> close_segment();

  // device id is not available during construction,
  // so generate the print_name later.
  // 打开前仅有类别和代，打开时补入设备编号。
  std::string print_name;
  // 日志段需要记录裁剪边界，段外数据段不携带有效尾序号。
  const segment_type_t type; // JOURNAL or OOL
  // 分配段时传入的数据类别，同时记录到段头。
  const data_category_t category;
  // 此写入器负责的重写代，换段后保持不变。
  const rewrite_gen_t gen;
  // 借用提供者分配段并维护剩余空间、修改时间和关闭状态。
  SegmentProvider &segment_provider;
  // 使用提供者所属的设备组打开段并分配对齐缓冲。
  SegmentManagerGroup &sm_group;
  // 非空代表已完成写头的活动段，封段流程会接管此引用。
  SegmentRef current_segment;
  // 下一次分配的段内字节偏移，已发出的写尚未完成也计入。
  segment_off_t written_to;
  // 借用调用者的序号分配器，为每次打开分配新逻辑序号。
  SegmentSeqAllocator &segment_seq_allocator;
  // 段头、记录组和段尾共用本次打开生成的标记。
  segment_nonce_t current_segment_nonce;
  // 仅日志路径提供裁剪器，段外写传空指针。
  JournalTrimmer *trimmer;
};

}
