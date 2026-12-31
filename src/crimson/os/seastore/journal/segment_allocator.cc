// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "segment_allocator.h"

#include <fmt/format.h>
#include <fmt/os.h>

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/async_cleaner.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore::journal {

// 绑定写入类别、重写代与设备组，日志和段外写共享同一套分段流程。
SegmentAllocator::SegmentAllocator(
  JournalTrimmer *trimmer,
  data_category_t category,
  rewrite_gen_t gen,
  SegmentProvider &sp,
  SegmentSeqAllocator &ssa)
  : print_name{fmt::format("{}_G{}", category, gen)},
    // 段外写入器不传裁剪器，据此选择段类型和段头内容。
    type{trimmer == nullptr ?
         segment_type_t::OOL :
         segment_type_t::JOURNAL},
    category{category},
    gen{gen},
    segment_provider{sp},
    sm_group{*sp.get_segment_manager_group()},
    segment_seq_allocator(ssa),
    trimmer{trimmer}
{
  // 构造后先置为无活动段，实际分配在打开时发生。
  reset();
}

// 将段类型、逻辑序号和存储实例标识混合为本次段标记。
segment_nonce_t calc_new_nonce(
  segment_type_t type,
  uint32_t crc,
  unsigned char const *data,
  unsigned length)
{
  // 先腾出种子最高位存放段类型，再计算并设置段标记掩码。
  crc &= std::numeric_limits<uint32_t>::max() >> 1;
  crc |= static_cast<uint32_t>(type) << 31;
  return (ceph_crc32c(crc, data, length) | SEGMENT_NONCE_MASK);
}

// 申请新段并写入恢复所需的头块，完成后才对外开放追加。
SegmentAllocator::open_ret
SegmentAllocator::do_open(bool is_mkfs)
{
  LOG_PREFIX(SegmentAllocator::do_open);
  // 必须先移交旧段，避免新段覆盖仍在使用的写入目标。
  ceph_assert(!current_segment);
  // 先消耗逻辑序号，后续打开失败也未在这里退还。
  segment_seq_t new_segment_seq =
    segment_seq_allocator.get_and_inc_next_segment_seq();
  auto meta = sm_group.get_meta();
  // 使用存储实例标识与本次序号区分物理段的不同使用周期。
  current_segment_nonce = calc_new_nonce(
    type,
    new_segment_seq,
    reinterpret_cast<const unsigned char *>(meta.seastore_id.bytes()),
    sizeof(meta.seastore_id.uuid));
  // 由提供者按段类型、数据类别和重写代选取物理段。
  auto new_segment_id = segment_provider.allocate_segment(
      new_segment_seq, type, category, gen);
  // 返回空段号违反分配前提，此处没有等待回收的分支。
  ceph_assert(new_segment_id != NULL_SEG_ID);
  // 打开底层段，失败跳过写头并向上返回声明过的错误。
  return sm_group.open(new_segment_id
  ).handle_error(
    open_ertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SegmentAllocator::do_open open"
    )
  ).safe_then([this, is_mkfs, FNAME, new_segment_seq](auto sref) {
    // initialize new segment
    segment_id_t segment_id = sref->get_segment_id();
    journal_seq_t dirty_tail;
    journal_seq_t alloc_tail;
    // 只有日志段把当前脏尾和分配尾保存为恢复起点。
    if (type == segment_type_t::JOURNAL) {
      dirty_tail = trimmer->get_dirty_tail();
      alloc_tail = trimmer->get_alloc_tail();
      // 创建首个日志段时裁剪器尚无边界，两条尾都必须为空。
      if (is_mkfs) {
        ceph_assert(dirty_tail == JOURNAL_SEQ_NULL);
        ceph_assert(alloc_tail == JOURNAL_SEQ_NULL);
        // 初始尾指向段内零偏移，扫描器遇到零会跳过头块。
        auto mkfs_seq = journal_seq_t{
          new_segment_seq,
          paddr_t::make_seg_paddr(segment_id, 0)
        };
        dirty_tail = mkfs_seq;
        alloc_tail = mkfs_seq;
      } else {
        // 挂载或换段前必须已经从回放或提交路径取得有效边界。
        ceph_assert(dirty_tail != JOURNAL_SEQ_NULL);
        ceph_assert(alloc_tail != JOURNAL_SEQ_NULL);
      }
    } else { // OOL
      // 段外写不走日志格式化流程，头中两条尾均设为空。
      ceph_assert(!is_mkfs);
      dirty_tail = JOURNAL_SEQ_NULL;
      alloc_tail = JOURNAL_SEQ_NULL;
    }
    // 把逻辑序号、物理段号、两条尾和本次标记一起固化在段头。
    auto header = segment_header_t{
      timepoint_to_mod(seastar::lowres_system_clock::now()),
      new_segment_seq,
      segment_id,
      dirty_tail,
      alloc_tail,
      current_segment_nonce,
      type,
      category,
      gen};
    INFO("{} writing header {}", print_name, header);

    // 为头部保留完整一块，首个记录从下一块开始。
    auto header_length = get_block_size();
    bufferlist bl;
    encode(header, bl);
    // 使用设备组分配的缓冲并清零编码内容之外的填充。
    bufferptr bp(sm_group.alloc_io_buffer(header_length));
    bp.zero();
    auto iter = bl.cbegin();
    iter.copy(bl.length(), bp.c_str());
    bl.clear();
    bl.append(bp);

    // 新段只能从零开始写头。
    ceph_assert(sref->get_write_ptr() == 0);
    assert((unsigned)header_length == bl.length());
    // 先按头块长度预占空间，计算首个记录的可写地址。
    written_to = header_length;
    auto new_journal_seq = journal_seq_t{
      new_segment_seq,
      paddr_t::make_seg_paddr(segment_id, written_to)};
    // 写头之前就将这部分占用计入提供者的可用空间。
    segment_provider.update_segment_avail_bytes(
        type, new_journal_seq.offset);
    // 异步写入零偏移，失败不会进入安装活动段的成功分支。
    return sref->write(0, std::move(bl)
    ).handle_error(
      open_ertr::pass_further{},
      crimson::ct_error::assert_all(
        "Invalid error in SegmentAllocator::do_open write"
      )
    ).safe_then([this,
                 FNAME,
                 new_journal_seq,
                 sref=std::move(sref)]() mutable {
      ceph_assert(!current_segment);
      // 保留到写头成功的段引用此时才交给后续追加路径。
      current_segment = std::move(sref);
      DEBUG("{} rolled new segment id={}",
            print_name, current_segment->get_segment_id());
      // 核对提供者登记的序号与将要返回的写点属于同一次分配。
      ceph_assert(new_journal_seq.segment_seq ==
        segment_provider.get_seg_info(current_segment->get_segment_id()).seq);
      return new_journal_seq;
    });
  });
}

// 取得设备组信息后建立写入器名称并打开首段。
SegmentAllocator::open_ret
SegmentAllocator::open(bool is_mkfs)
{
  LOG_PREFIX(SegmentAllocator::open);
  auto& device_ids = sm_group.get_device_ids();
  // 至少需要一台设备才能提供写入目标。
  ceph_assert(device_ids.size());
  std::ostringstream oss;
  for (auto& device_id : device_ids) {
    oss << device_id_printer_t{device_id} << "_";
  }
  oss << fmt::format("{}_G{}", category, gen);
  print_name = oss.str();

  DEBUG("{}", print_name);
  // 新建标志只影响日志段初始尾的生成。
  return do_open(is_mkfs);
}

// 顺序完成封段和开段，失败会使提交器停止接收新记录。
SegmentAllocator::roll_ertr::future<>
SegmentAllocator::roll()
{
  ceph_assert(can_write());
  // 旧段未成功关闭时不得分配下一段。
  return close_segment().safe_then([this] {
    // 换段沿用已有裁剪进度，调用者随后从分配器重新取址。
    return do_open(false).discard_result();
  });
}

// 从提供者取当前段的逻辑序号，配上本地已预占的字节偏移。
journal_seq_t
SegmentAllocator::get_written_to() const
{
  return journal_seq_t{
    segment_provider.get_seg_info(
      current_segment->get_segment_id()).seq,
    paddr_t::make_seg_paddr(
      current_segment->get_segment_id(),
      written_to)
  };
}

// 在当前段预占连续字节，再把缓冲交给底层异步写入。
SegmentAllocator::write_ertr::future<>
SegmentAllocator::write(ceph::bufferlist&& to_write)
{
  LOG_PREFIX(SegmentAllocator::write);
  assert(can_write());
  auto write_length = to_write.length();
  // 保存本组起点，后面的记账会改变下一写偏移。
  auto write_start_offset = written_to;
  if (unlikely(LOCAL_LOGGER.is_enabled(seastar::log_level::trace))) {
    TRACE("{} {}~0x{:x}", print_name, get_written_to(), write_length);
  }
  // 只接受非空、整块对齐且不侵入段尾的记录组。
  assert(write_length > 0);
  assert((write_length % get_block_size()) == 0);
  assert(!needs_roll(write_length));

  // 先推进写点，再发起可能乱序完成的设备写。
  written_to += write_length;
  // 将新的段内末端同步给提供者，避免重复计算已分配空间。
  segment_provider.update_segment_avail_bytes(
    type,
    paddr_t::make_seg_paddr(
      current_segment->get_segment_id(), written_to)
  );
  // 在原起点写入，错误向上传递且此处不回退已推进的偏移。
  return current_segment->write(
    write_start_offset, std::move(to_write)
  ).handle_error(
    write_ertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SegmentAllocator::write"
    )
  // 无论成败都持有原段引用到写结束，即使期间已经开始换段。
  ).finally([cs=current_segment] {});
}

// 显式关闭允许没有活动段，最后统一清空本地状态。
SegmentAllocator::close_ertr::future<>
SegmentAllocator::close()
{
  return [this] {
    LOG_PREFIX(SegmentAllocator::close);
    // 有活动段时必须走完整写尾和关闭流程。
    if (current_segment) {
      DEBUG("{} close current segment", print_name);
      return close_segment();
    } else {
      INFO("{} no current segment", print_name);
      // 未安装活动段时无需发起设备操作。
      return close_segment_ertr::now();
    }
  }().finally([this] {
    // 封段失败也会清理本地引用、偏移和标记。
    reset();
  });
}

// 在预留尾块记录段汇总信息，底层关闭成功后才更新提供者状态。
SegmentAllocator::close_segment_ertr::future<>
SegmentAllocator::close_segment()
{
  LOG_PREFIX(SegmentAllocator::close_segment);
  assert(can_write());
  // Note: make sure no one can access the current segment once closing
  // 移出活动引用以禁止新写，末尾回调持有它直到异步链结束。
  auto seg_to_close = std::move(current_segment);
  auto close_segment_id = seg_to_close->get_segment_id();
  // 取得本次封段时的序号和修改时间汇总快照。
  auto close_seg_info = segment_provider.get_seg_info(close_segment_id);
  // 空段应同时没有修改时间和区间，非空时两者必须一起有效。
  ceph_assert((close_seg_info.modify_time == NULL_TIME &&
               close_seg_info.num_extents == 0) ||
              (close_seg_info.modify_time != NULL_TIME &&
               close_seg_info.num_extents != 0));
  // 尾块重复标识本次分配，并保存按区间汇总的时间和数量。
  auto tail = segment_tail_t{
    close_seg_info.seq,
    close_segment_id,
    current_segment_nonce,
    type,
    timepoint_to_mod(close_seg_info.modify_time),
    close_seg_info.num_extents};
  ceph::bufferlist bl;
  encode(tail, bl);
  INFO("{} close segment {}, written_to=0x{:x}",
       print_name,
       tail,
       written_to);

  // 按设备块长分配并清零填充，组成固定长度的段尾。
  bufferptr bp(sm_group.alloc_io_buffer(get_block_size()));
  bp.zero();
  auto iter = bl.cbegin();
  iter.copy(bl.length(), bp.c_str());
  bl.clear();
  bl.append(bp);

  // 实际尾块长度须与追加时预留的空间吻合。
  assert(bl.length() == sm_group.get_rounded_tail_length());

  auto p_seg_to_close = seg_to_close.get();
  // 跳过未用的段内余量，把顺序写指针推进到固定尾部。
  return p_seg_to_close->advance_wp(
    sm_group.get_segment_size() - sm_group.get_rounded_tail_length()
  ).safe_then([this, FNAME, bl=std::move(bl), p_seg_to_close]() mutable {
    DEBUG("Writing tail info to segment {}", p_seg_to_close->get_segment_id());
    // 推进成功后才允许向预留位置写尾。
    return p_seg_to_close->write(
      sm_group.get_segment_size() - sm_group.get_rounded_tail_length(),
      std::move(bl));
  }).safe_then([p_seg_to_close] {
    // 等待尾块写完再关闭底层段。
    return p_seg_to_close->close();
  }).safe_then([this, seg_to_close=std::move(seg_to_close)] {
    // 关闭成功才通知提供者，前面任一步失败均跳过此状态变更。
    segment_provider.close_segment(seg_to_close->get_segment_id());
  }).handle_error(
    close_segment_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error in SegmentAllocator::close_segment"));

}

}
