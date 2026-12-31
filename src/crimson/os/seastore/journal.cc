// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal.h"
#include "journal/segmented_journal.h"
#include "journal/circular_bounded_journal.h"

namespace crimson::os::seastore {

// 重放前先建立物理起点到清除记录位置的索引，供后续过滤旧增量。
Journal::scan_alloc_map_ret
Journal::scan_alloc_map() {
  // 结果表保存在协程内，等待扫描结束后才交给重放方。
  alloc_map_t map;
  // 取脏数据和分配信息两条保留边界中较早的一条，覆盖两类恢复需求。
  journal_seq_t tail = get_dirty_tail() <= get_alloc_tail() ?
    get_dirty_tail() : get_alloc_tail();
  // 回调借用本次扫描的表，以记录位置判定先后，修改时间不参与排序。
  auto build_paddr_seq_map = [&map](
    const auto &offsets,
    const auto &e,
    sea_time_point modify_time)
  {
    // 只对分配信息解码，普通数据增量留给正式重放。
    if (e.type == extent_types_t::ALLOC_INFO) {
      alloc_delta_t alloc_delta;
      // 从增量载荷恢复操作类型及涉及的物理区间。
      decode(alloc_delta, e.bl);
      // 仅清除操作使同一地址更早的内容失效，分配操作不覆盖这张表。
      if (alloc_delta.op == alloc_delta_t::op_types_t::CLEAR) {
        // 一条清除记录可涉及多个区间，逐个登记其起点。
        for (auto &alloc_blk : alloc_delta.alloc_blk_ranges) {
          // 同一键再次出现时用后遇到的记录起始序列覆盖，不展开区间内部地址。
          map[alloc_blk.paddr] = offsets.write_result.start_seq;
        }
      }
    }
    // 无论是否更新索引都返回真，扫描回调本身没有失败。
    return replay_ertr::make_ready_future<bool>(true);
  };
  // build the paddr->journal_seq_t map from extent allocations
  // 等待具体日志遍历有效增量，读取失败时不会返回半张表。
  co_await scan_valid_record_delta(std::move(build_paddr_seq_map), tail);
  co_return map;
}

namespace journal {

// 由段提供者分配日志段，并把启动时是否预扫清除记录的选择传下去。
JournalRef make_segmented(
  store_index_t store_index,
  SegmentProvider &provider,
  JournalTrimmer &trimmer,
  bool scan_alloc_on_boot)
{
  // 新日志借用段提供者和裁剪器，构造本身尚未打开写入。
  return std::make_unique<SegmentedJournal>(
    store_index, provider, trimmer, scan_alloc_on_boot);
}

// 在随机块设备的预留区域上构造有界环形日志。
JournalRef make_circularbounded(
  store_index_t store_index,
  JournalTrimmer &trimmer,
  crimson::os::seastore::random_block_device::RBMDevice* device,
  std::string path)
{
  // 将存储索引和设备指针交给环形实现，日志对象不接管设备所有权。
  return std::make_unique<CircularBoundedJournal>(store_index, trimmer, device, path);
}

} // namespace journal

} // namespace crimson::os::seastore
