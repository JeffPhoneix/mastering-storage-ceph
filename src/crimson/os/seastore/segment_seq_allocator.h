// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {
class AsyncCleaner;
}

namespace crimson::os::seastore::journal {
class SegmentedJournal;
}

namespace crimson::os::seastore {

// 为同类段维护下一次分配使用的序列，物理段号复用时仍可区分写入次序。
class SegmentSeqAllocator {
public:
  // 固定段类型，恢复时日志段和独立数据段采用不同的回退检查。
  SegmentSeqAllocator(segment_type_t type)
    : type(type) {}
  // 开新段时先返回当前序列再自增，一次调用只消耗一个编号。
  segment_seq_t get_and_inc_next_segment_seq() {
    return next_segment_seq++;
  }
private:
  // 挂载恢复时用已发现的段序列校准分配起点。
  void set_next_segment_seq(segment_seq_t seq) {
    LOG_PREFIX(SegmentSeqAllocator::set_next_segment_seq);
    SUBDEBUG(
      seastore_journal,
      "{}, next={}, cur={}",
      type,
      segment_seq_printer_t{seq},
      segment_seq_printer_t{next_segment_seq});
    // 日志按排序后的最大序列加一恢复，不允许传入更小值。
    assert(type == segment_type_t::JOURNAL
      ? seq >= next_segment_seq
      : true);
    // 独立数据段可乱序发现，只采纳更大的候选值，这里不额外加一。
    if (seq > next_segment_seq)
      next_segment_seq = seq;
  }
  // 初值为零，恢复或首次领号前尚未推进。
  segment_seq_t next_segment_seq = 0;
  // 区分日志与独立数据段，构造参数覆盖空类型。
  segment_type_t type = segment_type_t::NULL_SEG;
  // 日志重放准备阶段可设置后续开段起点。
  friend class journal::SegmentedJournal;
  // 回收器在挂载扫描独立数据段时更新序列。
  friend class SegmentCleaner;
};

// 分配器由持有者独占，开段路径按引用访问。
using SegmentSeqAllocatorRef =
  std::unique_ptr<SegmentSeqAllocator>;

};
