// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Writer.h"
#include "common/debug.h"
#include "include/intarith.h"
#include "BlueStore_components.h"
#include "BlueStore_inlines.h"
#include "Allocator.h"

std::ostream& operator<<(std::ostream& out, const BlueStore::Writer::blob_data_printer& printer)
{
  out << std::hex;
  uint32_t lof = printer.base_position;
  for (const auto& q: printer.blobs) {
    out << " " << lof << "~" << q.real_length;
    if (q.is_compressed()) {
      out << "(" << q.compressed_length << ")";
    }
    lof += q.real_length;
  }
  out << std::dec;
  return out;
}

// 为整块普通写一次建立全部引用，省去逐段增加引用的过程。
inline void bluestore_blob_use_tracker_t::init_and_ref(
  uint32_t full_length,
  uint32_t tracked_chunk)
{
  // 完整写要求每个跟踪单元都被填满。
  ceph_assert(p2phase(full_length, tracked_chunk) == 0);
  // 以释放粒度划分引用计数，单位为字节。
  uint32_t _num_au = full_length / tracked_chunk;
  au_size = tracked_chunk;
  // 多个单元需要独立计数，便于日后只释放其中一部分。
  if ( _num_au > 1) {
    // 分配逐单元计数表，并把每项初始化为满引用。
    allocate(_num_au);
    for (uint32_t i = 0; i < num_au; i++) {
      bytes_per_au[i] = tracked_chunk;
    }
  } else {
    // 单个单元直接记总字节数，无须额外数组。
    total_bytes = full_length;
  }
}

// 压缩流整体释放，引用计数跟踪原文字节而非磁盘长度。
inline void bluestore_blob_use_tracker_t::init_and_ref_compressed(
  uint32_t logical_length)
{
  // 用整个逻辑长度作为释放粒度，零个数组项表示只用总计数。
  au_size = logical_length;
  num_au = 0;
  alloc_au = 0;
  total_bytes = logical_length;
}

// 将完整物理区间表转入新块，同时记录对象侧的逻辑长度。
inline void bluestore_blob_t::allocated_full(
  uint32_t length,
  PExtentVector&& allocs)
{
  // 此路径不能覆盖已有物理映射。
  ceph_assert(extents.size() == 0);
  // 交换后由块持有物理区间，压缩时区间总长可与逻辑长度不同。
  extents.swap(allocs);
  logical_length = length;
}

// split data
// 取走指定字节数的前缀，调用方继续处理剩余后缀。
inline bufferlist split_left(bufferlist& data, uint32_t split_pos)
{
  bufferlist left;
  // 先保留前缀视图，再从输入链摘掉相同范围。
  left.substr_of(data, 0, split_pos);
  data.splice(0, split_pos);
  return left;
}
// 从指定位置起移走后缀，原缓冲只留下前缀。
inline bufferlist split_right(bufferlist& data, uint32_t split_pos)
{
  bufferlist right;
  data.splice(split_pos, data.length() - split_pos, &right);
  return right;
}

// should _maybe_expand_blob go to Blob ?
// 复用已有块时只扩展逻辑尾部，物理分配留给后续放置。
inline void BlueStore::Writer::_maybe_expand_blob(
  Blob* blob,
  uint32_t new_blob_size)
{
  // 新建空块须走初始化路径，不能沿用尚未建立的跟踪粒度。
  ceph_assert(blob->get_blob().get_logical_length() > 0);
  // 原长度足够时保留现有尾部和引用信息。
  if (blob->get_blob().get_logical_length() < new_blob_size) {
    // 沿用原有最小释放粒度，同步扩展块及引用跟踪范围。
    uint32_t min_release_size = blob->get_blob_use_tracker().au_size;
    blob->add_tail(new_blob_size, min_release_size);
  }
}

#define dout_context bstore->cct
#define dout_subsys ceph_subsys_bluestore

//general levels:
// 10 init, fundamental state changes (not present here)
// 15 key functions, important params
// 20 most functions, most params
// 25 all functions, key variables
// 30 prints passing data (not used here)
// modifiers of extent, blob, onode printout:
// +0 nick + sdisk + suse
// +1 nick + sdisk + suse + sbuf
// +2 nick + sdisk + suse + sbuf + schk + attrs
// +3 ptr + disk + use + buf
// +4 ptr + disk + use + chk + buf + attrs
using exmp_it = bluestore::extent_map_t::iterator;

uint16_t BlueStore::Writer::debug_level_to_pp_mode(CephContext* cct) {
  static constexpr uint16_t modes[5] = {
    P::NICK + P::SDISK + P::SUSE,
    P::NICK + P::SDISK + P::SUSE + P::SBUF,
    P::NICK + P::SDISK + P::SUSE + P::SBUF + P::SCHK + P::ATTRS,
    P::PTR + P::DISK + P::USE + P::BUF,
    P::PTR + P::DISK + P::USE + P::BUF + P::CHK + P::ATTRS
  };
  int level = cct->_conf->subsys.get_gather_level(dout_subsys);
  if (level >= 30) return modes[4];
  if (level <= 15) return modes[0];
  return modes[level % 5];
}


// 从挖洞右侧游标向前寻找适合放置首段的可变块。
inline bluestore::extent_map_t::iterator BlueStore::Writer::_find_mutable_blob_left(
  bluestore::extent_map_t::iterator it,
  uint32_t search_begin, // only interested in blobs that are
  uint32_t search_end,   // within range [begin - end)
  uint32_t mapmust_begin,// for 'unused' case: the area
  uint32_t mapmust_end)  // [begin - end) must be mapped
{
  bluestore::extent_map_t& map = onode->extent_map.extent_map;
  // 若已在首段或表为空，则没有左邻可查。
  if (it == map.begin()) {
    return map.end();
  }
  // 从前驱起反向遍历，起点早于窗口后可停止搜索。
  do {
    --it;
    if (it->logical_offset < search_begin) break;
    // 要求整个候选块都在搜索窗口内，不能只看存活的映射。
    if (search_begin > it->blob_start()) continue;
    if (it->blob_end() > search_end) continue;
    // 块可以扩尾，但无法向前覆盖其起点之前的数据。
    if (it->blob_start() > mapmust_begin) continue;
    auto bblob = it->blob->get_blob();
    // 只允许修改可变块，其他候选交给后续查找。
    if (!bblob.is_mutable()) continue;
    // 开启校验时须同时满足块内起点和尾后位置的对齐要求。
    if (bblob.has_csum()) {
      // 合并两端低位，一次检查任一端是否落在校验单元内部。
      uint32_t mask = (mapmust_begin - it->blob_start()) |
        (mapmust_end - it->blob_start());
      if (p2phase(mask, bblob.get_csum_chunk_size()) != 0) continue;
    }
    // 存在未用位图时采取严格限制，写到块尾也跳过。
    if (bblob.has_unused()) {
      // very difficult to expand blob with unused (our unused logic is ekhm)
      if (it->blob_end() <= mapmust_end) continue;
    }
    // 首个合格映射提供目标块及计算相对偏移的基准。
    return it;
  } while (it != map.begin());
  // 查找失败由调用方尝试右侧或新建块。
  return map.end();
}

// 从挖洞后第一段向右寻找可容纳尾段的块。
inline bluestore::extent_map_t::iterator BlueStore::Writer::_find_mutable_blob_right(
  bluestore::extent_map_t::iterator it,
  uint32_t search_begin,  // only interested in blobs that are
  uint32_t search_end,    // within range [begin - end)
  uint32_t mapmust_begin, // for 'unused' case: the area
  uint32_t mapmust_end)   // [begin - end) must be mapped
{
  bluestore::extent_map_t& map = onode->extent_map.extent_map;
  // 按对象起点递增检查，达到窗口右界就不再向后找。
  for (;it != map.end();++it) {
    if (it->logical_offset >= search_end) break;
    // 只接受整块跨度落在窗口内的候选。
    if (search_begin > it->blob_start()) continue;
    if (it->blob_end() > search_end) continue;
    // 待写起点必须能换算为非负块内偏移。
    if (it->blob_start() > mapmust_begin) continue;
    auto bblob = it->blob->get_blob();
    // 不可变块不能接收新的局部写。
    if (!bblob.is_mutable()) continue;
    // 有校验时将两个块内边界的低位合并检查。
    if (bblob.has_csum()) {
      uint32_t mask = (mapmust_begin - it->blob_start()) |
        (mapmust_end - it->blob_start());
      // 任一端未对齐都会要求重算缺失的邻接数据，跳过该块。
      if (p2phase(mask, bblob.get_csum_chunk_size()) != 0) continue;
    }
    // 未用位图限制尾部扩展，要求写入终点严格早于块尾。
    if (bblob.has_unused()) {
      // very difficult to expand blob with unused (our unused logic is ekhm)
      if (it->blob_end() <= mapmust_end) continue;
    }
    // 返回首个满足全部条件的映射。
    return it;
  };
  // 无合适右邻时由后续新建块承接尾段。
  return map.end();
}

// 顺序切取已备好的物理空间，多个块共享同一个消费游标。
void BlueStore::Writer::_get_disk_space(
  uint32_t length,
  PExtentVector& dst)
{
  // 每轮消耗当前区间的剩余部分或满足全部请求，以较小者为准。
  while (length > 0) {
    // 调用方应已备足空间，当前区间必须非空。
    ceph_assert(disk_allocs.it->length > 0);
    uint32_t s = std::min(length, disk_allocs.it->length - disk_allocs.pos);
    length -= s;
    // 以物理起点加已消费量生成实际分配给本块的区间。
    dst.emplace_back(disk_allocs.it->offset + disk_allocs.pos, s);
    disk_allocs.pos += s;
    // 本区间用尽才推进游标，否则保留段内位置供下一次取用。
    if (disk_allocs.it->length == disk_allocs.pos) {
      ++disk_allocs.it;
      disk_allocs.pos = 0;
    }
  }
}

// 将整单位分配的区间副本裁成实际需要传输的范围。
inline void BlueStore::Writer::_crop_allocs_to_io(
  PExtentVector& disk_extents,
  uint32_t crop_front,
  uint32_t crop_back)
{
  // 头部空余只占首个物理区间的一部分，裁后起点和长度一起变。
  if (crop_front > 0) {
    ceph_assert(disk_extents.front().length > crop_front);
    disk_extents.front().offset += crop_front;
    disk_extents.front().length -= crop_front;
  }
  // 尾部只缩短末段，若首尾同段则基于已裁短的长度检查。
  if (crop_back > 0) {
    ceph_assert(disk_extents.back().length > crop_back);
    disk_extents.back().length -= crop_back;
  }
}

/*
1. _blob_put_data (tool)
  Modifies existing blob to contain specific data, does not care
  for allocations. Does not check anything.

2. _blob_put_data_subau
  Modifies existing blob on range that is allocated, but 'unused'.
  Data is block aligned. No ref++;

3. _blob_put_data_allocate
  Modifies existing blob on unallocated range, puts allocations.
  Data is au aligned. No ref++;

4. _blob_put_data_combined
  No reason to combine 2 + 3.

5. _blob_create_with_data
  Create new blob with wctx specs.
  Gives blob allocation units. Puts data to blob. Sets unused.
  No ref++.

6. _blob_create_full
  Create new blob with wctx specs.
  Gives blob allocation units. Puts data to blob. No unused.
  Full ref++ done.
*/

// 更新块内已写内容的元数据，暂不把对齐填充算成引用。
inline void BlueStore::Writer::_blob_put_data(
  Blob* blob,
  uint32_t in_blob_offset,
  bufferlist disk_data)
{
  // 取得可修改的块描述，按实际磁盘流计算覆盖终点。
  auto& bblob = blob->dirty_blob();
  uint32_t in_blob_end = in_blob_offset + disk_data.length();
  // update csum, used_in_blob and unused
  // 只有启用校验的块才需要重算本次覆盖的校验项。
  if (bblob.has_csum()) {
    // calc_csum has fallback for csum == NONE, but is not inlined
    bblob.calc_csum(in_blob_offset, disk_data);
  }
  // 清除相应未用标记，后续覆盖不能再凭旧位图直写。
  bblob.mark_used(in_blob_offset, in_blob_end - in_blob_offset);
  // do not update ref, we do not know how much of the data is actually used
}

/// Modifies blob to accomodate new data.
/// For partial AU overwrites only.
/// Requirements:
/// - target range is block aligned
/// - has unused
/// - target range is 'unused'
/// By extension:
/// - csum & tracker are large enough
/// No ref++.
/// Similar to _blob_put_data_allocate, but does not put new allocations
// 校验已有分配上的局部写边界，原地写策略留给持有旧位图的调用者。
inline void BlueStore::Writer::_blob_put_data_subau(
  Blob* blob,
  uint32_t in_blob_offset,
  bufferlist disk_data)
{
  auto& bblob = blob->dirty_blob();
  uint32_t in_blob_end = in_blob_offset + disk_data.length();
  // 此路径只能改写可变块，不能改动压缩流的一部分。
  ceph_assert(bblob.is_mutable());
  //TODO WHY? - ceph_assert(bblob.has_unused());
  //TODO WHY? - ceph_assert(bblob.is_unused(in_blob_offset, in_blob_end - in_blob_offset));
  // 起止位置都要对齐设备块和校验共同要求的粒度。
  uint32_t chunk_size = bblob.get_chunk_size(bstore->block_size);
  ceph_assert(p2phase(in_blob_offset, chunk_size) == 0);
  ceph_assert(p2phase(in_blob_end, chunk_size) == 0);
  // 此路径不扩尾，目标必须落在现有逻辑长度内。
  ceph_assert(bblob.get_logical_length() >= in_blob_end);
  // 更新校验及使用状态，物理地址仍沿用原分配。
  _blob_put_data(blob, in_blob_offset, disk_data);
}


/// Modifies blob to accomodate new data.
/// For AU aligned operations only.
/// Requirements:
/// - blob is mutable
/// - target range is AU aligned
/// - csum and tracker are large enough
/// Calculates csum, clears unused.
/// Moves disk space from disk_allocs to blob.
/// No ref++.
// 将按分配单位对齐的数据装入已有块的未分配区间。
inline void BlueStore::Writer::_blob_put_data_allocate(
  Blob* blob,
  uint32_t in_blob_offset,
  bufferlist disk_data)
{
  dout(25) << __func__ << "@" << std::hex << in_blob_offset
    << "~" << disk_data.length() << std::dec << " -> " << blob->print(pp_mode) << dendl;
  auto& bblob = blob->dirty_blob();
  uint32_t in_blob_end = in_blob_offset + disk_data.length();
  // 要求可变、首尾均按分配单位对齐且已经扩到足够长度。
  ceph_assert(bblob.is_mutable());
  ceph_assert(p2phase(in_blob_offset, (uint32_t)bstore->min_alloc_size) == 0);
  ceph_assert(p2phase(in_blob_end, (uint32_t)bstore->min_alloc_size) == 0);
  ceph_assert(bblob.get_logical_length() >= in_blob_end);
  // 先按块内偏移更新校验和使用标志。
  _blob_put_data(blob, in_blob_offset, disk_data);
  PExtentVector blob_allocs;
  // 从本次写选定的空间来源取出等长物理段。
  _get_disk_space(in_blob_end - in_blob_offset, blob_allocs);
  // 将这些物理段绑定到块内空缺位置。
  bblob.allocated(in_blob_offset, in_blob_end - in_blob_offset, blob_allocs);
  // 整单位都要传输，无须裁掉首尾。
  _schedule_io(blob_allocs, disk_data);

  dout(25) << __func__ << " 0x" << std::hex << disk_data.length()
    << "@" << in_blob_offset << std::dec << " -> "
    << blob->print(pp_mode) << " no ref yet" << dendl;
}

/// Modifies blob to accomodate new data.
/// Only operates on new AUs. Takes those AUs from 'disk_allocs'.
/// Requirements:
/// - blob is mutable
/// - target range is csum and tracker aligned
/// - csum and tracker are large enough
/// No AU alignment requirement.
/// Calculates csum, clears unused.
/// No ref++.
/// Very similiar to _blob_put_data_allocate, but also allows for partial AU writes.
/// to newly allocated AUs
// 给已有块补分配完整单位，同时允许实际写入只占首尾的一部分。
inline void BlueStore::Writer::_blob_put_data_subau_allocate(
  Blob* blob,
  uint32_t in_blob_offset,
  bufferlist disk_data)
{
  dout(25) << __func__ << "@" << std::hex << in_blob_offset
    << "~" << disk_data.length() << std::dec << " -> " << blob->print(pp_mode) << dendl;
  auto& bblob = blob->dirty_blob();
  uint32_t au_size = bstore->min_alloc_size;
  uint32_t in_blob_end = in_blob_offset + disk_data.length();
  // 校验和设备粒度约束数据范围，分配粒度另算。
  uint32_t chunk_size = bblob.get_chunk_size(bstore->block_size);
  // 目标必须可变且已经覆盖所有待写校验单元。
  ceph_assert(bblob.is_mutable());
  ceph_assert(p2phase(in_blob_offset, chunk_size) == 0);
  ceph_assert(p2phase(in_blob_end, chunk_size) == 0);
  ceph_assert(bblob.get_logical_length() >= in_blob_end);
  // 将块内首尾分别向外取整，得到应占有的物理范围。
  uint32_t in_blob_alloc_offset = p2align(in_blob_offset, au_size);
  uint32_t in_blob_alloc_end = p2roundup(in_blob_end, au_size);
  // 校验仅覆盖有输入数据的部分。
  _blob_put_data(blob, in_blob_offset, disk_data);
  PExtentVector blob_allocs;
  // 按完整分配范围消费物理空间。
  _get_disk_space(in_blob_alloc_end - in_blob_alloc_offset, blob_allocs);
  // 先保存完整映射，避免后续裁剪使未传输部分失去归属。
  bblob.allocated(in_blob_alloc_offset, in_blob_alloc_end - in_blob_alloc_offset, blob_allocs);
  PExtentVector& disk_extents = blob_allocs;
  // 裁掉首尾空余，调度时只传输实际输入字节。
  _crop_allocs_to_io(disk_extents, in_blob_offset - in_blob_alloc_offset,
    in_blob_alloc_end - in_blob_offset - disk_data.length());
  // 按裁剪后的物理区间安排直写或延迟写。
  _schedule_io(disk_extents, disk_data);
  dout(25) << __func__ << " 0x" << std::hex << disk_data.length()
    << "@" << in_blob_offset << std::dec << " -> "
    << blob->print(pp_mode) << " no ref yet" << dendl;
}


/// Create new blob with wctx specs.
/// Allowed for block and AU alignments.
/// Requirements:
/// - target range is block aligned
/// Calculates csum, sets unused.
/// Moves disk space from disk_allocs to blob.
/// No ref++.
// 创建带局部数据的新块，保留未写位置供后续复用。
BlueStore::BlobRef BlueStore::Writer::_blob_create_with_data(
  uint32_t in_blob_offset,
  bufferlist& disk_data)
{
  uint32_t block_size = bstore->block_size;
  uint32_t min_alloc_size = bstore->min_alloc_size;
  // 允许不对齐分配单位，但偏移和长度都须对齐设备块。
  ceph_assert(p2phase(in_blob_offset, block_size) == 0);
  ceph_assert(p2phase(disk_data.length(), block_size) == 0);
  // 从目标集合取得新块，后续映射会持有它。
  BlobRef blob = onode->c->new_blob();
  bluestore_blob_t &bblob = blob->dirty_blob();
  uint32_t data_length = disk_data.length();
  // 起点前的整分配单位无需占有，块的逻辑长度仍从零算起。
  uint32_t alloc_offset = p2align(in_blob_offset, min_alloc_size);
  uint32_t blob_length = p2roundup(in_blob_offset + data_length, min_alloc_size);
  uint32_t tracked_unit = min_alloc_size;
  // 偏移与长度按位或后的尾零数给出两者共同支持的最大对齐阶数。
  uint32_t csum_length_mask = in_blob_offset | data_length; //to find 2^n common denominator
  uint32_t csum_order = // conv 8 -> 32 so "<<" does not overflow
    std::min<uint32_t>(wctx->csum_order, std::countr_zero(csum_length_mask));
  // 仅启用校验时才分配覆盖整块的校验表。
  if (wctx->csum_type != Checksummer::CSUM_NONE) {
    bblob.init_csum(wctx->csum_type, csum_order, blob_length);
    // 对实际传输的部分计算校验，未写部分没有输入。
    bblob.calc_csum(in_blob_offset, disk_data);
    // 释放单元不能小于校验粒度，否则可能拆开一个校验单元。
    tracked_unit = std::max(1u << csum_order, min_alloc_size);
  }
  // 此时只初始化跟踪范围，调用者随后按有效字节增加引用。
  blob->dirty_blob_use_tracker().init(blob_length, tracked_unit);
  PExtentVector blob_allocs;
  // 跳过前面的整单位空洞，只取覆盖数据所需的物理空间。
  _get_disk_space(blob_length - alloc_offset, blob_allocs);
  // 绑定完整分配区间并确定逻辑尾端。
  bblob.allocated(alloc_offset, blob_length - alloc_offset, blob_allocs);
  //^sets also logical_length = blob_length
  // 分配单位大于设备块才可能留下可单独直写的未用部分。
  if (min_alloc_size != block_size) {
    // 先将整块标为未用，随后仅清除实际写入的位。
    bblob.add_unused_all();
  }
  dout(25) << __func__ << " @0x" << std::hex << in_blob_offset
    << "~" << disk_data.length()
    << " alloc_offset=" << alloc_offset
    << " -> " << blob->print(pp_mode) << dendl;
  PExtentVector& disk_extents = blob_allocs;
  // 从传输列表中移除两端空余，块内分配记录保持完整。
  _crop_allocs_to_io(disk_extents, in_blob_offset - alloc_offset,
    blob_length - in_blob_offset - disk_data.length());
  // 将裁剪后的区间和数据交给事务写路径。
  _schedule_io(disk_extents, disk_data);
  // 后续覆盖这些位置时不能再按从未写过处理。
  bblob.mark_used(in_blob_offset, data_length);
  return blob;
}

/// Create new blob with wctx specs, fill with data.
/// Requirements:
/// - data is AU aligned
/// Calculates csum, sets unused.
/// Moves disk space from disk_allocs to blob.
/// Full ref done.
// 完整普通块可以同时建立所有引用，无须另行裁短逻辑范围。
BlueStore::BlobRef BlueStore::Writer::_blob_create_full(
  bufferlist& disk_data)
{
  uint32_t min_alloc_size = bstore->min_alloc_size;
  uint32_t blob_length = disk_data.length();
  // 整块路径要求数据长度本身已经按分配单位对齐。
  ceph_assert(p2phase<uint32_t>(blob_length, bstore->min_alloc_size) == 0);
  // 为整段原文创建独立块。
  BlobRef blob = onode->c->new_blob();
  bluestore_blob_t &bblob = blob->dirty_blob();
  uint32_t tracked_unit = min_alloc_size;
  // 校验粒度不能超过配置值，也必须整除整块长度。
  uint32_t csum_order = // conv 8 -> 32 so "<<" does not overflow
    std::min<uint32_t>(wctx->csum_order, std::countr_zero(blob_length));
  // 启用校验时从块首计算全部数据的校验值。
  if (wctx->csum_type != Checksummer::CSUM_NONE) {
    bblob.init_csum(wctx->csum_type, csum_order, blob_length);
    bblob.calc_csum(0, disk_data);
    // 按校验与分配两种粒度中的较大者跟踪释放。
    tracked_unit = std::max(1u << csum_order, min_alloc_size);
  }
  // 整块数据都进入对象映射，直接初始化满引用。
  blob->dirty_blob_use_tracker().init_and_ref(blob_length, tracked_unit);
  PExtentVector blob_allocs;
  // 取足整块空间，转移区间表所有权之前先安排写入。
  _get_disk_space(blob_length, blob_allocs);
  _schedule_io(blob_allocs, disk_data); //have to do before move()
  // 块接管物理区间，所有位置均已使用。
  bblob.allocated_full(blob_length, std::move(blob_allocs));
  bblob.mark_used_all();
  return blob;
}

// 复用同一块时根据对象位置决定延展旧映射还是另建一段。
inline void BlueStore::Writer::_place_extent_in_blob(
  Extent* ex,
  uint32_t map_begin,
  uint32_t map_end,
  uint32_t in_blob_offset)
{
  // 新范围在目标映射右侧，两者按挖洞后的布局互不重叠。
  if (ex->logical_end() <= map_begin) {
    // we are adding to right side of the target
    // 首尾相接即可向右延长，引用已由调用者增加。
    if (ex->logical_end() == map_begin) {
      // we can just expand existing Extent
      ex->length += map_end - map_begin;
      dout(20) << __func__ << " expanded extent " << ex->print(pp_mode) << dendl;
      // 原映射起点也须纳入调用方稍后标脏的范围。
      left_affected_range = std::min(left_affected_range, ex->logical_offset);
    } else {
      // disjointed, new extent needed
      // 中间有间隙时另建映射，不能把空洞并入旧段。
      Extent *le = new Extent(
        map_begin, in_blob_offset, map_end - map_begin, ex->blob);
      dout(20) << __func__ << " new extent " << le->print(pp_mode) << dendl;
      // 插入同块的新段并把它的起点计入影响范围。
      onode->extent_map.extent_map.insert(*le);
      left_affected_range = std::min(left_affected_range, le->logical_offset);
    }
  // 新范围位于目标左侧时改为考察能否向前延展。
  } else if (ex->logical_offset >= map_end) {
    // we are adding to left side of target
    // 恰好相接时同步前移对象起点和块内起点，保持两者差值。
    if (ex->logical_offset == map_end) {
      // we can just expand existing Extent
      //ceph_assert(ref_end == want_subau_end);
      ex->logical_offset -= (map_end - map_begin);
      ex->blob_offset -= (map_end - map_begin);
      ex->length += (map_end - map_begin);
      dout(20) << __func__ << " expanded extent " << ex->print(pp_mode) << dendl;
      // 合并后原段末端可能超出本次数据范围，需一并标脏。
      right_affected_range = std::max(right_affected_range, ex->logical_end());
    } else {
      // disjointed, new extent needed
      // 不相接时保留间隙，按传入的块内偏移建立独立引用。
      Extent *le = new Extent(
        map_begin, in_blob_offset, map_end - map_begin, ex->blob);
      dout(20) << __func__ << " new extent " << le->print(pp_mode) << dendl;
      // 插入新段并更新最右受影响位置。
      onode->extent_map.extent_map.insert(*le);
      right_affected_range = std::max(right_affected_range, le->logical_end());
    }
  }
}

// Iterator it can be invalidated.
// 首尾放置结束后，再检查挖洞右邻与前驱是否可合为一段。
void BlueStore::Writer::_maybe_meld_with_prev_extent(exmp_it it)
{
  // 尾后位置没有右段，首位置没有前驱。
  if (it == onode->extent_map.extent_map.end())   return; // can't merge with non-existent
  if (it == onode->extent_map.extent_map.begin()) return; // can't merge when there is only 1 extent
  // 右段末端达到分片上界就放弃合并。
  if (it->logical_end() >= right_shard_bound)     return; // not allowed to escape shard range
  auto it_p = it;
  --it_p;
  // 前驱可能在已载入范围之外，不能修改更早分片的映射。
  if (it_p->logical_offset < left_shard_bound) return; // we could jump here behind our inserted range
  // 同块且对象偏移和块内偏移分别连续，才能用一段表示。
  if (it_p->blob == it->blob &&
      it_p->logical_end() == it->logical_offset &&
      it_p->blob_offset + it_p->length == it->blob_offset) // this one is specifc, currently is always true
  {
    // 把右段长度并入前驱，删除冗余映射但不改变数据引用总量。
    it_p->length += it->length;
    onode->extent_map.rm(it);
    // 合并影响原来的两个映射，标脏范围覆盖完整结果。
    left_affected_range = std::min(left_affected_range, it_p->logical_offset);
    right_affected_range = std::max(right_affected_range, it_p->logical_end());
  }
}

// 为压缩流分别记录物理占用、有效流长度和原文覆盖量。
BlueStore::BlobRef BlueStore::Writer::_blob_create_full_compressed(
  bufferlist& disk_data,
  uint32_t compressed_length,
  bufferlist& object_data)
{
  // 磁盘长度含补零，逻辑长度取自原文。
  uint32_t disk_length = disk_data.length();
  uint32_t object_length = object_data.length();
  // 试压阶段应已将含头的磁盘流补齐到整分配单位。
  ceph_assert(p2phase<uint32_t>(disk_length, bstore->min_alloc_size) == 0);
  // 为该独立压缩流创建新块。
  BlobRef blob = onode->c->new_blob();

  bluestore_blob_t &bblob = blob->dirty_blob();
  // 按磁盘流长度选择能整除它的校验粒度。
  uint32_t csum_order = // conv 8 -> 32 so "<<" does not overflow
    std::min<uint32_t>(wctx->csum_order, std::countr_zero(disk_length));
  // 校验覆盖实际写出的头、载荷和填充。
  if (wctx->csum_type != Checksummer::CSUM_NONE) {
    bblob.init_csum(wctx->csum_type, csum_order, disk_length);
    bblob.calc_csum(0, disk_data);
  }
  // 记录原文长度和不含填充的有效压缩长度供读端使用。
  bblob.set_compressed(object_length, compressed_length);
  // 引用按原文字节递减，整块失去引用才能回收压缩流。
  blob->dirty_blob_use_tracker().init_and_ref_compressed(object_length);
  PExtentVector blob_allocs;
  // 按含填充的长度取空间，并在转交区间表前安排写入。
  _get_disk_space(disk_length, blob_allocs);
  _schedule_io(blob_allocs, disk_data); //have to do before move()
  //todo: we are setting blob's logical length twice
  // 接管磁盘区间时仍以原文长度定义块的对象范围。
  bblob.allocated_full(object_length, std::move(blob_allocs));
  //no unused in compressed //bblob.mark_used(0, disk_length);
  // 分开统计实际占用、原文大小和有效压缩流字节数。
  statfs_delta.compressed_allocated() += disk_length;
  statfs_delta.compressed_original() += object_length;
  statfs_delta.compressed() += compressed_length;
  return blob;
}

/**
 * Note from developer
 * This module tries to keep naming convention:
 * 1) Data location in object is named "position/location/begin", not "offset".
 * 2) Data location within blob is named "offset".
 * 3) Disk location is named "position/location", not "offset".
 */

/*
  note for myself
  I decided to not mix sub-au writes and normal writes.
  When there is sub-au write to blob there are 2 cases:
  a) entire write region is "unused"
     In this case we do speed up direct write
  b) some part is "used"
     1) read block-wise and do deferred
     2) read au-wise and have choice deferred / direct
  end note for myself

  Let's treat case of 'unused' as special.
  If such thing happens, move execution of it outside
  optimization logic.
  So, before going to main processing we do 'unused'.
  Then we crop the data and continue with rest.
  It is only first and last blob that can be unused.

  The real use case of unused is when AU is 64k, block is 4k.
  There is a difference in expected size of deferred on appends:
  without its avg ~32k, with it only ~2k.
  The unused feature would be useful if ZERO_OP could reset used->unused,
  but this one is not easy.
  This is why we do not bother with considering unused
  in non-head / non-tail blobs.
  Which change of default AU 64k->4k, its importance dwindles.

  note for myself
  The presence of blobs with unused makes impact on alignment restrictions?
  It seems reasonable that expand-read should be to block size.
  Even if we allocate larger AU, there is no need to write to empty.
  Overwrite must be deferred or to unused.
  Can I just make a determination that unused is an excuse not to do deferred?
  Or is writing to unused just a signal that reallocation is not an option?
  Clearly if something is unused, then it does exist.
  So write-selection function could make a determination what to do.
  But having limitations complicates optimization alg
  If I sacrifice optimization of defered, will I be done?

*/

/**
 * Transfer to disk modulated by unused() bits
 *
 * Blob can have unused() bits; it encodes which disk blocks are allocated,
 * but have never been used. Those bits determine if we can do direct or
 * deferred write is required.
 * Function has \ref Writer::test_write_divertor bypass for testing purposes.
 *
 * disk_position - Location must be disk block aligned.
 * data          - Data to write.
 * mask          - Set of unused() bits, starting from bit 0.
 * chunk_size    - Size covered by one "mask" bit.
 */
// 根据更新前的未用位图，逐个传输单元决定能否直接覆盖。
inline void BlueStore::Writer::_schedule_io_masked(
  uint64_t disk_position,
  bufferlist data,
  uint64_t mask,
  uint32_t chunk_size)
{
  if (test_write_divertor == nullptr) {
    // 剩余量按字节计算，每轮消费一个完整的传输单元。
    int32_t data_left = data.length();
    while (data_left > 0) {
      // 最低位为一表示整个单元此前未使用，零位按可能有旧数据处理。
      bool chunk_is_unused = (mask & 1) != 0;
      bufferlist ddata;
      // 从输入头部摘取与当前位对应的数据。
      data.splice(0, chunk_size, &ddata);
      // 未用位置不会破坏旧映射依赖的数据，可交给设备直写路径。
      if (chunk_is_unused) {
        // 请求归入事务的 I/O 上下文，待提交的请求由状态机统一提交。
        bstore->bdev->aio_write(disk_position, ddata, &txc->ioc, false);
        bstore->logger->inc(l_bluestore_write_small_unused);
      } else {
        // 旧位置可能仍被已提交的映射引用，先在事务中追加延迟操作。
        // 提交回调入队后，状态机才把延迟事务交给设备写队列，未清理的日志可供重放。
        bluestore_deferred_op_t *op = bstore->_get_deferred_op(txc, ddata.length());
        // 保存写类型、物理目标和对应内容，供提交后的写入或恢复重放使用。
        op->op = bluestore_deferred_op_t::OP_WRITE;
        op->extents.emplace_back(bluestore_pextent_t(disk_position, chunk_size));
        op->data = ddata;
      }
      // 物理地址和输入同时前进一个单元，右移后低位对应下一段。
      disk_position += chunk_size;
      data_left -= chunk_size;
      mask >>= 1;
    }
    // 调用方必须已将起止边界对齐，不能剩下半个单元。
    ceph_assert(data_left == 0);
  } else {
    int32_t data_left = data.length();
    while (data_left > 0) {
      bool chunk_is_unused = (mask & 1) != 0;
      bufferlist ddata;
      data.splice(0, chunk_size, &ddata);
      test_write_divertor->write(disk_position, ddata, !chunk_is_unused);
      disk_position += chunk_size;
      data_left -= chunk_size;
      mask >>= 1;
    }
    ceph_assert(data_left == 0);
  }
}

/**
 * Transfer to disk
 *
 * Initiates transfer of data to disk.
 * Depends on \ref Writer::do_deferred to select direct or deferred action.
 * If \ref Writer::test_write_divertor bypass is set it overrides default path.
 *
 * disk_extents   - Target disk blocks
 * data           - Data.
 */
// 按本轮空间来源调度整段，返回时不代表设备已完成。
inline void BlueStore::Writer::_schedule_io(
  const PExtentVector& disk_extents,
  bufferlist data)
{
  if (test_write_divertor == nullptr) {
    // 复用刚挖出的物理空间时，不能在新元数据提交前破坏旧数据。
    if (do_deferred) {
      // 在事务中追加一项，随后由提交入口连同元数据编码到键值库。
      bluestore_deferred_op_t *op = bstore->_get_deferred_op(txc, data.length());
      op->op = bluestore_deferred_op_t::OP_WRITE;
      // 保存完整区间序列及对应字节流，延迟执行时再按区间拆分。
      op->extents = disk_extents;
      op->data = data;
    } else {
      // 新分配空间可直接写，每个物理区间对应输入中的下一段。
      for (const auto& loc : disk_extents) {
        bufferlist data_chunk;
        // 按当前区间长度移出前缀，保持数据顺序与分配顺序一致。
        data.splice(0, loc.length, &data_chunk);
        // 将设备写关联到本事务，挂起的请求由准备阶段提交并等待。
        bstore->bdev->aio_write(loc.offset, data_chunk, &txc->ioc, false);
      }
      // 所有物理段应恰好消耗完整输入。
      ceph_assert(data.length() == 0);
    }
  } else {
    for (const auto& loc: disk_extents) {
      bufferlist data_chunk;
      data.splice(0, loc.length, &data_chunk);
      test_write_divertor->write(loc.offset, data_chunk, do_deferred);
    }
    ceph_assert(data.length() == 0);
  }
}

/**
 * Read part of own data
 *
 * Rados protocol allows for byte aligned writes. Disk blocks are larger and
 * we need to read data that is around to form whole block.
 *
 * If \ref Writer::test_read_divertor is set it overrides default.
 */
// 读回写边界附近的对象原文，补足设备或校验要求的粒度。
inline bufferlist BlueStore::Writer::_read_self(
  uint32_t position,
  uint32_t length)
{
  if (test_read_divertor == nullptr) {
    bufferlist result;
    int r;
    // 通过对象读路径取得旧内容，必须在挖掉原映射前完成。
    r = bstore->_do_read(onode->c, onode, position, length, result);
    // 负错误码或超长结果触发断言，不能把读失败当成空洞补零。
    ceph_assert(r >= 0 && r <= (int)length);
    // 对象末端可能导致短读，只给缺失的尾部补零。
    size_t zlen = length - r;
    if (zlen) {
      // 返回给拼接方的缓冲长度仍等于请求长度。
      result.append_zero(zlen);
      bstore->logger->inc(l_bluestore_write_pad_bytes, zlen);
    }
    bstore->logger->inc(l_bluestore_write_small_pre_read);
    return result;
  } else {
    return test_read_divertor->read(position, length);
  }
}

// used to put data to blobs that does not require allocation
// crops data from bufferlist,
// returns disk pos and length and mask
// or updates wctx does deferred/direct
// 尝试借用左邻仍有分配的单元，成功时只消耗首段的一个前缀。
void BlueStore::Writer::_try_reuse_allocated_l(
  exmp_it after_punch_it,   // hint, we could have found it ourselves
  uint32_t& logical_offset, // will fix value if something consumed
  uint32_t ref_end_offset,  // limit to ref, if data was padded
  blob_data_t& bd)            // modified when consumed
{
  // 查找范围取目标块左界和已载入分片左界中较晚者。
  uint32_t search_stop = p2align(logical_offset, (uint32_t)wctx->target_blob_size);
  search_stop = std::max(left_shard_bound, search_stop);
  uint32_t au_size = bstore->min_alloc_size;
  uint32_t block_size = bstore->block_size;
  // 此优化只适用于普通数据落在分配单位内部的起点。
  ceph_assert(!bd.is_compressed());
  ceph_assert(p2phase<uint32_t>(logical_offset, au_size) != 0);
  bluestore::ExtentMap& emap = onode->extent_map;
  auto it = after_punch_it;
  // 从挖洞后的前驱开始，逐个检查可能跨进写区的左邻块。
  while (it != emap.extent_map.begin()) {
    --it;
    // first of all, check it we can even use the blob here
    // 块尾早于搜索下限时结束，未伸入写区的候选则跳过。
    if (it->blob_end() < search_stop) break;
    if (it->blob_end() <= logical_offset) continue; // need at least something
    Blob* b = it->blob.get();
    dout(25) << __func__ << " trying " << b->print(pp_mode) << dendl;
    // 保留修改前的块描述，后面要从中取得未用位图。
    bluestore_blob_t bb = b->dirty_blob();
    // 不可变块不能接收局部覆盖。
    if (!bb.is_mutable()) continue;
    // all offsets must be aligned to blob chunk_size,
    // which is larger of csum and device block granularity
    bufferlist& data = bd.disk_data;
    // 取设备块和校验共同要求的粒度，起点不合格时换一个候选。
    uint32_t chunk_size = it->blob->get_blob().get_chunk_size(block_size);
    if (p2phase(logical_offset, chunk_size) != 0) continue;
    // this blob can handle required granularity
    // the blob might, or might not be allocated where we need it
    // note we operate on 1 AU max
    // 首段最多用到所在分配单位的尾后位置。
    uint32_t blob_offset = it->blob_start();
    uint32_t want_subau_begin = logical_offset; //it is chunk_size aligned
    uint32_t want_subau_end = p2roundup(logical_offset, au_size);
    // 输入不足一个前缀时以实际数据结尾为准，仍须满足传输对齐。
    if (logical_offset + data.length() < want_subau_end) {
      // we do not have enough data to cut at AU, try chunk
      want_subau_end = logical_offset + data.length();
      if (p2phase(want_subau_end, chunk_size) !=0) continue;
    }
    // 先确认起点落在该块内，避免相减得到无效的块内偏移。
    if (want_subau_begin < it->blob_start()) continue;
    if (want_subau_begin >= it->blob_end()) continue;
    uint32_t in_blob_offset = want_subau_begin - blob_offset;
    // 查出对应物理地址，没有实际分配就留给后面的分配路径。
    uint64_t subau_disk_offset = bb.get_allocation_at(in_blob_offset);
    if (subau_disk_offset == bluestore_blob_t::NO_ALLOCATION) continue;
    dout(25) << __func__ << " 0x" << std::hex << want_subau_begin << "-"
      << want_subau_end << std::dec << " -> " << b->print(pp_mode) << dendl;
    // 确认可以复用后才切走前缀，并扣减剩余片段长度。
    uint32_t data_size = want_subau_end - want_subau_begin;
    bufferlist data_at_left = split_left(data, data_size);
    bd.real_length -= data_size;
    // 在标记已用之前按传输粒度取得原位图，无法表示时保守走延迟写。
    uint64_t mask = bb.get_unused_mask(in_blob_offset, data_size, chunk_size);
    // 刷新该范围的校验与使用标志，保留原物理分配。
    _blob_put_data_subau(b, in_blob_offset, data_at_left);
    // transfer do disk
    // 用旧位图区分可直写位置和必须延迟的覆盖位置。
    _schedule_io_masked(subau_disk_offset, data_at_left, mask, chunk_size);

    // 磁盘前缀可能已包含尾部补零，引用不能超过有效末端。
    uint32_t ref_end = std::min(ref_end_offset, want_subau_end);
    //fixme/improve - need something without stupid extras - that is without coll
    // 只增加对象实际映射的字节引用。
    b->get_ref(onode->c, in_blob_offset, ref_end - want_subau_begin);
    // 接回左邻映射或在间隙后插入同块的新段。
    _place_extent_in_blob(&*it, want_subau_begin, ref_end, in_blob_offset);
    // 按已安排写入的长度推进待写起点，命中一次就停止。
    logical_offset += data_size;
    break;
  }
}

// used to put data to blobs that does not require allocation
// crops data from bufferlist,
// returns disk pos and length and mask
// or updates wctx does deferred/direct
// AU | AU                    | AU
//    |bl|bl|bl|bl|bl|bl|bl|bl|
//    |csum |csum |csum |csum |
// datadatadatadatada           case A - input rejected
//       tadatadat              case B - input rejected
// 尝试把最后一个分配单位内的普通后缀放入右邻已有空间。
void BlueStore::Writer::_try_reuse_allocated_r(
  exmp_it after_punch_it,   // hint, we could have found it ourselves
  uint32_t& end_offset,     // will fix value if something consumed
  uint32_t ref_end_offset,  // limit to ref, if data was padded
  blob_data_t& bd)            // modified when consumed
{
  // this function should be called only when its applicable
  // that is, data is not compressed and is not AU aligned
  uint32_t au_size = bstore->min_alloc_size;
  uint32_t block_size = bstore->block_size;
  uint32_t blob_size = wctx->target_blob_size;
  // 将候选搜索限制在目标块和已载入分片的右界以内。
  uint32_t search_end = p2roundup(end_offset, blob_size);
  search_end = std::min(right_shard_bound, search_end);
  // 压缩流和已按分配单位对齐的末端不走局部复用。
  ceph_assert(!bd.is_compressed());
  ceph_assert(p2phase<uint32_t>(end_offset, au_size) != 0);
  bluestore::ExtentMap& emap = onode->extent_map;
  // 从挖洞后第一段开始向右寻找，达到搜索上界即停止。
  for (auto& it = after_punch_it; it != emap.extent_map.end(); ++it) {
    // first of all, check it we can even use the blob here
    if (it->logical_offset >= search_end) break;
    Blob* b = it->blob.get();
    dout(25) << __func__ << " trying " << b->print(pp_mode) << dendl;
    // 保存原块状态，不可变块直接跳过。
    bluestore_blob_t bb = b->dirty_blob();
    if (!bb.is_mutable()) continue;

    // all offsets must be aligned to blob chunk_size,
    // which is larger of csum and device block granularity
    bufferlist& data = bd.disk_data;
    // 数据尾后位置必须对齐该块要求的传输粒度。
    uint32_t chunk_size = it->blob->get_blob().get_chunk_size(block_size);
    if (p2phase(end_offset, chunk_size) != 0) continue; //case A
    uint32_t blob_offset = it->blob_start();
    // 最多回退到末端所在分配单位的起点。
    uint32_t want_subau_begin = p2align(end_offset, au_size); //we operate on 1 AU max
    uint32_t want_subau_end = end_offset; //it is chunk_size aligned
    // 若输入更短则改用输入起点，不能从前一段借字节凑齐。
    if (data.length() < end_offset - want_subau_begin) {
      // we do not have enough data to cut at AU, fallback to chunk
      want_subau_begin = end_offset - data.length();
      // 新起点仍要落在完整校验单元的边界。
      if (p2phase(want_subau_begin, chunk_size) != 0) continue; //case B
    }
    // 起点必须落在候选块内，才能转换为块内偏移。
    if (want_subau_begin < it->blob_start()) continue;
    if (want_subau_begin >= it->blob_end()) continue;
    uint32_t in_blob_offset = want_subau_begin - blob_offset;
    // 检查该位置是否实际有盘区，逻辑跨度本身不能证明已经分配。
    uint64_t subau_disk_offset = bb.get_allocation_at(in_blob_offset);
    if (subau_disk_offset == bluestore_blob_t::NO_ALLOCATION) continue;
    dout(25) << __func__ << " 0x" << std::hex << want_subau_begin << "-"
      << want_subau_end << std::dec << " -> " << b->print(pp_mode) << dendl;
    // 命中后从末段移走后缀，保留未被消费的前缀。
    uint32_t data_size = want_subau_end - want_subau_begin;
    bufferlist data_at_right = split_right(data, data.length() - data_size);
    bd.real_length -= data_size;
    // 保留覆盖前的未用信息，否则更新标志后会失去直写依据。
    uint64_t mask = bb.get_unused_mask(in_blob_offset, data_size, chunk_size);
    // 在原物理空间上更新校验与使用状态。
    _blob_put_data_subau(b, in_blob_offset, data_at_right);
    // transfer to disk
    // 按旧位图逐单元调度，未用部分可与延迟覆盖并存。
    _schedule_io_masked(subau_disk_offset, data_at_right, mask, chunk_size);

    // 裁掉只为磁盘对齐附加的末尾字节，避免增加虚假引用。
    uint32_t ref_end = std::min(ref_end_offset, want_subau_end);
    //fixme/improve - need something without stupid extras - that is without coll
    // 增加有效范围的引用，再把它接到对象映射。
    b->get_ref(onode->c, in_blob_offset, ref_end - want_subau_begin);
    _place_extent_in_blob(&*it, want_subau_begin, ref_end, in_blob_offset);
    // 只回退剩余数据的末端，原引用上限仍由调用方保留。
    end_offset -= data_size;
    break;
  }
}

/**
 * Export some data to neighboring blobs.
 *
 * Sometimes punch_hole_2 will clear only part of AU.
 * Example: AU = 64K, DiskBlock = 4K, CSUM = 16K.
 * Punch_hole_2 will always align to max(DiskBlock, CSUM) and get rid of whole AUs,
 * but the boundary ones might need to leave some data intact, leaving some
 * space unused. This function tries to use that space.
 *
 * If possible function cuts portions of data from first and last
 * element of blob_data_t sequence. Params logical_offset, end_offset and
 * ref_end_offset are updated to reflect data truncation.
 * Only uncompressed input data is eligiable for being moved to other blobs.
 *
 * logical_offset - In-object offset of first byte in bd.
 * end_offset     - Offset of last byte in bd.
 * ref_end_offset - Last byte that should be part of object; ref_end_offset <= end_offset.
 * bd             - Continous sequence of data blocks to be put to object.
 * after_punch_it - Hint from punch_hole_2.
 *                  Blobs to modify will be either left of it (for left search),
 *                  or right of it (for right side search).
 */
// 从普通首尾段中先剥离能原地写入的部分，缩小后续分配需求。
void BlueStore::Writer::_try_put_data_on_allocated(
  uint32_t& logical_offset,
  uint32_t& end_offset,
  uint32_t& ref_end_offset,
  blob_vec& bd,
  exmp_it after_punch_it)
{
  const char* func_name = __func__;
  auto print = [&](const char* caption) {
    dout(25) << func_name << caption << std::hex << logical_offset << ".."
      << end_offset << " ref_end=" << ref_end_offset << " bd=";
    uint32_t lof = logical_offset;
    for (const auto& q: bd) {
      *_dout << " " << lof << "~" << q.disk_data.length();
      lof += q.disk_data.length();
    }
    *_dout << std::dec << dendl;
  };
  print(" IN ");
  // 分配单位与设备块等大时，没有更小的整块边缘可单独复用。
  ceph_assert(bstore->min_alloc_size != bstore->block_size);
  ceph_assert(bd.size() >= 1);
  // 只有普通首段且起点未按分配单位对齐才向左找空间。
  if (!bd[0].is_compressed() &&
    p2phase<uint32_t>(logical_offset, bstore->min_alloc_size) != 0) {
    // check if we have already allocated space to fill
    // 成功会同时推进起点和缩短首段，未命中则保留原数据。
    _try_reuse_allocated_l(after_punch_it, logical_offset, ref_end_offset, bd[0]);
  }
  // 首段被全部消耗后移除空项，后面可能还要处理新的尾项。
  if (bd[0].real_length == 0) {
    bd.erase(bd.begin());
  }
  // 整笔写可能都落在同一已有单元内，此时不能再取尾项。
  if (logical_offset == end_offset) {
    // it is possible that we already consumed all
    goto out;
  }
  print(" MID ");
  {
    // 左侧裁剪可能改变向量，重新取得当前最后一段。
    ceph_assert(bd.size() >= 1);
    auto &bd_back = bd.back();
    // 普通尾段末端未对齐才尝试向右借用已有分配。
    if (!bd_back.is_compressed() &&
      p2phase<uint32_t>(end_offset, bstore->min_alloc_size) != 0) {
      // check if we have some allocated space to fill
      // 右侧成功时回退数据末端，引用上限仍按原值传入。
      _try_reuse_allocated_r(after_punch_it, end_offset, ref_end_offset, bd_back);
    }
    // 空尾段不再参与后续占用计算。
    if (bd_back.real_length == 0) {
      bd.erase(bd.end() - 1);
    }
  }
  out:
  print(" OUT ");
}

/**
 * Puts data to onode by creating new blobs/extents.
 *
 * Does not check if data can be merged into other blobs are done.
 * Requires that the target region is already emptied (\ref punch_hole_2).
 *
 * Input data is a continous sequence of blob_data_t segments
 * that starts at logical_offset.
 * This is the final step in processing write op.
 *
 * logical_offset - Offset of first blob_data_t element.
 * ref_end_offset - Actual data end, it might be earlier then last blob_data_t.
 *                  It happens because we pad data to disk block alignment,
 *                  while we preserve logical range of put data.
 * bd_it..bd_end  - Sequence of blob_data_t to put.
 */
// 按顺序为未被邻块接收的各段创建独立映射。
void BlueStore::Writer::_do_put_new_blobs(
  uint32_t logical_offset,
  uint32_t ref_end_offset,
  blob_vec::iterator& bd_it,
  blob_vec::iterator bd_end)
{
  bluestore::extent_map_t& emap = onode->extent_map.extent_map;
  uint32_t blob_size = wctx->target_blob_size;
  // 每轮生成一条映射，推进对象位置和调用者的输入游标。
  while (bd_it != bd_end) {
    Extent* le = nullptr;
    // 普通段按对象位置与目标块边界的差值确定块内偏移。
    if (!bd_it->is_compressed()) {
      // only 1st blob to write can have blob_location != logical_offset
      uint32_t blob_location = p2align(logical_offset, blob_size);
      BlobRef new_blob;
      uint32_t in_blob_offset = logical_offset - blob_location;
      // 只映射有效引用范围，磁盘缓冲末尾可能含对齐补零。
      uint32_t ref_end = std::min(ref_end_offset, logical_offset + bd_it->disk_data.length());
      // 从块首开始且数据与引用都覆盖目标大小时可一次建立满引用。
      if (blob_location == logical_offset &&
          bd_it->disk_data.length() >= blob_size &&
          ref_end_offset - blob_location >= blob_size) {
        // 整块创建已完成引用记账，不能重复增加。
        new_blob = _blob_create_full(bd_it->disk_data);
        // all already ref'ed
      } else {
        // 局部块按实际传输范围分配，允许两端保留未用空间。
        new_blob = _blob_create_with_data(in_blob_offset, bd_it->disk_data);
        // 仅把有效逻辑字节记入引用跟踪器。
        new_blob->get_ref(onode->c, in_blob_offset, ref_end - blob_location - in_blob_offset);
      }
      // 用对象起点、块内起点和有效长度表达新映射。
      le = new Extent(
        logical_offset, in_blob_offset, ref_end - logical_offset, new_blob);
      dout(20) << __func__ << " new extent+blob " << le->print(pp_mode) << dendl;
      // 将新映射插入已挖空的范围，以下一有效位置继续。
      emap.insert(*le);
      logical_offset = ref_end;
    } else {
      // compressed
      // 压缩段按整条压缩流分配，另传原文和有效压缩长度。
      BlobRef new_blob = _blob_create_full_compressed(
        bd_it->disk_data, bd_it->compressed_length, bd_it->object_data);
      // 对象映射从解压后数据的开头开始，长度与磁盘占用无关。
      le = new Extent(
        logical_offset, 0, bd_it->real_length, new_blob);
      dout(20) << __func__ << " new compressed extent+blob " << le->print(pp_mode) << dendl;
      // 插入压缩映射后按原文字节数推进对象游标。
      emap.insert(*le);
      logical_offset += bd_it->real_length;
    }
    bstore->logger->inc(l_bluestore_write_big);
    bstore->logger->inc(l_bluestore_write_big_bytes, le->length);
    // 让调用者能从指定区间的尾后位置继续处理。
    ++bd_it;
  }
}

// 在已经备好空间后，尝试将首尾段放入现有块的空缺位置。
void BlueStore::Writer::_do_put_blobs(
  uint32_t logical_offset,
  uint32_t data_end_offset,
  uint32_t ref_end_offset,
  blob_vec& bd,
  exmp_it after_punch_it)
{
  Collection* coll = onode->c;
  bluestore::extent_map_t& emap = onode->extent_map.extent_map;
  uint32_t au_size = bstore->min_alloc_size;
  uint32_t blob_size = wctx->target_blob_size;
  auto bd_it = bd.begin();
  exmp_it to_it;
  // 按首字节所在目标块划定左邻查找窗口。
  uint32_t left_bound = p2align(logical_offset, blob_size);
  uint32_t right_bound = p2roundup(logical_offset, blob_size);
  // Try to put first data pack to already existing blob
  // 只有普通段可以与其他映射共享一个可变块。
  if (!bd_it->is_compressed()) {
    // it is thinkable to put the data to some blob
    // 从挖洞位置向左，要求候选能按首段的两个边界更新校验。
    exmp_it left_b = _find_mutable_blob_left(
      after_punch_it, left_bound, right_bound,
      logical_offset, logical_offset + bd_it->disk_data.length());
    // 查到合适的块才把对象位置换算成块内范围。
    if (left_b != emap.end()) {
      uint32_t in_blob_offset = logical_offset - left_b->blob_start();
      uint32_t in_blob_end = in_blob_offset + bd_it->disk_data.length();
      // 此处的局部末端仅指首段，不能用整批末端计算它的引用。
      uint32_t data_end_offset = logical_offset + bd_it->disk_data.length();
      // 先扩展到覆盖首段的分配边界，再向块内补入物理区间。
      _maybe_expand_blob(left_b->blob.get(), p2roundup(in_blob_end, au_size));
      // 消耗已备空间并只传输首段数据。
      _blob_put_data_subau_allocate(
        left_b->blob.get(), in_blob_offset, bd_it->disk_data);
      // 取首段末端与有效引用上限的较小值，排除尾部填充。
      uint32_t ref_end = std::min(ref_end_offset, data_end_offset);
      //fixme/improve - need something without stupid extras - that is without coll
      // 新增引用后再延展旧映射或插入独立段。
      left_b->blob->get_ref(coll, in_blob_offset, ref_end - logical_offset);
      _place_extent_in_blob(&*left_b, logical_offset, ref_end, in_blob_offset);
      bstore->logger->inc(l_bluestore_write_small);
      bstore->logger->inc(l_bluestore_write_small_bytes, ref_end - logical_offset);
      // 首段已放置，剩余输入从下一段及新的对象位置开始。
      logical_offset = ref_end;
      ++bd_it;
    } else {
      // it is still possible to use first bd and put it into
      // blob after punch_hole
      // can blob before punch_hole be different then blob after punch_hole ?
    }
  }
  // 仍有输入时才检查尾段，单段写也可能在左侧未命中后到达这里。
  if (bd_it != bd.end()) {
    // still something to process
    auto back_it = bd.end() - 1;
    // 压缩尾段必须单独建块，不能嵌入右邻。
    if (!back_it->is_compressed()) {
      // it is thinkable to put the data to some after
      // 用本批数据末端定位右侧目标窗口。
      uint32_t left_bound = p2align(data_end_offset, blob_size);
      uint32_t right_bound = p2roundup(data_end_offset, blob_size);
      // 从挖洞后首段开始，按尾段实际范围检查候选。
      exmp_it right_b = _find_mutable_blob_right(
          after_punch_it, left_bound, right_bound,
          data_end_offset - back_it->disk_data.length(), data_end_offset);
      // 找到右邻后预留最后一段，先按对象顺序消费前面的空间。
      if (right_b != emap.end()) {
        // Before putting last blob, put all previous;
        // it is nicer to have AUs in order.
        // 当前游标尚未到尾段时，仅为尾段之前的片段建块。
        if (bd_it != back_it) {
          // Last blob will be merged, we put blobs without the last.
          // 调用会推进输入游标，返回时它指向预留的尾段。
          _do_put_new_blobs(logical_offset, ref_end_offset, bd_it, back_it);
        }
        // 从数据末端反推尾段起点，再转换成右邻块内偏移。
        uint32_t data_begin_offset = data_end_offset - back_it->disk_data.length();
        uint32_t in_blob_offset = data_begin_offset - right_b->blob_start();
        // 确保块长度足够，再为尾段绑定新取出的物理空间。
        _maybe_expand_blob(right_b->blob.get(), in_blob_offset + bd_it->disk_data.length());
        _blob_put_data_subau_allocate(
          right_b->blob.get(), in_blob_offset, back_it->disk_data);
        // 限制尾段有效长度，磁盘对齐字节不能扩大对象。
        uint32_t ref_end = std::min(ref_end_offset, data_begin_offset + back_it->disk_data.length());
        //fixme - need something without stupid extras
        // 为有效部分增加引用，并将这段关联到右邻块。
        right_b->blob->get_ref(coll, in_blob_offset, ref_end - data_begin_offset);
        _place_extent_in_blob(&*right_b, data_begin_offset, ref_end, in_blob_offset);
        // 移除已安排写入的尾段，避免再次创建独立块。
        bd.erase(back_it); //TODO - or other way of limiting end
        bstore->logger->inc(l_bluestore_write_small);
        bstore->logger->inc(l_bluestore_write_small_bytes, ref_end - data_begin_offset);
      }
    }
  }

  // that's it about blob reuse, now is the time to full blobs
  // 此处比较剩余输入游标与末尾，右邻接收尾段时需留意删除对游标的影响。
  if (bd_it != bd.end()) {
    _do_put_new_blobs(logical_offset, ref_end_offset, bd_it, bd.end());
  }
}

/**
 * The idea is to give us a chance to reuse blob.
 * To do so, we must have enough to for block/csum/au.
 * The decision is to either read or to pad with zeros.
 * We return pair:
 * first: true = pad with 0s, false = read the region
 * second: new logical offset for data
 * NOTE: Unlike _write_expand_r expanded punch_hole region
 *       is always equal to ref'ed region.
 * NOTE2: This function can be called without split_at(logical_offset)
 * NOTE3: If logical_offset is AU aligned, some blobs have larger csum.
 *        We ignore them, in result not even wanting to expand.
 */
// 判断普通写向左补齐到哪里，以及补入部分是否必须读回。
std::pair<bool, uint32_t> BlueStore::Writer::_write_expand_l(
  uint32_t logical_offset)
{
  uint32_t block_size = bstore->block_size;
  // 初始查找下限为当前分配单位的起点。
  uint32_t off_stop = p2align<uint32_t>(logical_offset, bstore->min_alloc_size);
  // no need to go earlier then one AU
  // 已按分配单位对齐的写入由上层跳过。
  ceph_assert(off_stop != logical_offset); // to prevent superfluous invocation
  // 没有邻块约束时只需向下对齐设备块，默认缺口可补零。
  uint32_t min_off = p2align(logical_offset, block_size);
  uint32_t new_data_off = min_off;
  bool     new_data_pad = true; // unless otherwise stated, we pad
  // 先找覆盖起点或位于其后的映射，起点可能还没有切开。
  exmp_it it = onode->extent_map.seek_lextent(logical_offset);
  // it can be extent in which we are interested in
  // 若没有覆盖起点左侧的内容，退到前驱寻找应保留的数据。
  if (it == onode->extent_map.extent_map.end() ||
    it->logical_offset >= logical_offset) {
    // 已在表首就没有更早的段，沿用设备块对齐结果。
    if (it == onode->extent_map.extent_map.begin()) {
      goto done;
    }
    --it; //step back to the first extent to consider
  }
  // 反向检查可能落在扩展区间内的旧映射。
  do {
    // 当前段末端已早于查找下限，更早的段也无需考虑。
    if (it->logical_end() < off_stop) {
      // Nothing before this point will be interesting.
      // Not found blob to adapt to.
      break;
    }
    // 不可变块不能接收写入，保守要求读回旧内容。
    if (!it->blob->get_blob().is_mutable()) {
      new_data_pad = false; // we have to read data here
      // 已到首段则停止，否则向前继续查找。
      if (it == onode->extent_map.extent_map.begin()) break;
      --it;
      continue;
    }
    // we take first blob that we can
    // 依据可变块的校验和设备粒度重新计算对齐起点。
    uint32_t can_off = p2align<uint32_t>(logical_offset, it->blob->get_blob().get_chunk_size(block_size));
    // ^smallest stop point that blob can accomodate
    // 新起点同时作为后续检查旧映射的下限。
    off_stop = can_off;
    new_data_off = can_off;
    // the blob is mapped, so it has space for at least up to begin of AU@logical_offset
    // 写起点切入旧映射内部，左侧原文必须保留。
    if (it->logical_offset < logical_offset && logical_offset < it->logical_end()) {
      // ^ this only works for the first extent we check
      new_data_pad = false;
    } else {
      // 旧映射在对齐起点前结束时，沿用此前的读回判断。
      if (it->logical_end() <= can_off) {
        // we have a fortunate area in blob that was mapped but not used
        // the new_data_pad here depends on whether we have visited immutable blobs
      } else {
        // interested in using this blob, but there is data, must read
        // 否则补入区间与旧数据相交，不能直接填零。
        new_data_pad = false;
        //^ read means we must expand punch_hole / ref, but not outside object size
      }
    }
  } while ((it != onode->extent_map.extent_map.begin()) && (--it, true));
  done:
  dout(25) << __func__ << std::hex << " logical_offset=0x" << logical_offset
    << " -> 0x" << new_data_off << (new_data_pad ? " pad" : " read") << dendl;
  // 返回补零标志与新的对象起点，尚未执行读取。
  return std::make_pair(new_data_pad, new_data_off);
}

/**
 * The idea is to give us a chance to reuse blob.
 * To do so, we must have enough to for block/csum/au.
 * The decision is to either read or to pad with zeros.
 * We return pair:
 * first: true = pad with 0s, false = read the region
 * second: new end offset for data
 * NOTE: When we pad with 0s, we do not expand ref range.
 *       When we read, we expand ref range.
 *       Ref range cannot to outside object size.
 * NOTE2: This function can be called without split_at(end_offset)
 * NOTE3: If logical_offset is AU aligned, some blobs have larger csum.
 *       We ignore them, in result not even wanting to expand.
 */
// 根据右侧旧映射选择传输尾后位置及是否需要保留原文。
std::pair<bool, uint32_t> BlueStore::Writer::_write_expand_r(
  uint32_t end_offset)
{
  uint32_t block_size = bstore->block_size;
  // 初始搜索上界取当前分配单位的尾后位置。
  uint32_t end_stop = p2roundup<uint32_t>(end_offset, bstore->min_alloc_size);
  // no need to go further then one AU, since new blob it if happens can allocate one AU
  // 已经对齐的末端无须额外寻找右邻。
  ceph_assert(end_stop != end_offset); // to prevent superfluous invocation
  // 默认只补到设备块边界，尚未发现旧数据时允许补零。
  uint32_t min_end = p2roundup(end_offset, block_size);
  uint32_t new_data_end = min_end;
  bool     new_data_pad = true; // unless otherwise stated, we pad
  // 从覆盖原末端或紧随其后的映射开始检查。
  exmp_it it = onode->extent_map.seek_lextent(end_offset);
  // 按起点递增遍历，达到当前右界后后续段都不再相交。
  for (; it != onode->extent_map.extent_map.end(); ++it) {
    if (it->logical_offset >= end_stop) {
      // nothing beyond this point is interesting
      // no blob should have an free AU outside its logical mapping
      // This is failure in reuse search.
      break;
    }
    // 遇到不可变块先保留读回要求，继续寻找可用的对齐粒度。
    if (!it->blob->get_blob().is_mutable()) {
      new_data_pad = false; //must read...
      continue;
    }
    // if at end_offset is something then this blob certainly qualifies
    // we take first blob that we can
    // 按可变块的校验和设备要求向上取整数据末端。
    uint32_t can_end = p2roundup<uint32_t>(end_offset, it->blob->get_blob().get_chunk_size(block_size));
    // ^smallest stop point that blob can accomodate
    // 同步更新后续搜索上界和返回给调用方的末端。
    end_stop = can_end;
    new_data_end = can_end;
    // the blob is mapped, so it has space for at least up to end of AU@end_offset
    // 原末端落在旧段中时，扩入部分可能仍有有效数据。
    if (it->logical_offset <= end_offset && end_offset < it->logical_end()) {
      // ^ this only works for the first extent we check
      new_data_pad = false;
      //^ read means we must expand punch_hole / ref, but not outside object size
    } else {
      // 对齐末端未碰到当前映射就保留先前判断。
      if (can_end <= it->logical_offset) {
        // we have a fortunate area in blob that was mapped but not used
        // the new_data_pad here depends on whether we have visited immutable blobs
      } else {
        // interested in using this blob, but there is data, must read
        // 扩展区间覆盖了后续映射的开头，必须读回。
        new_data_pad = false;
        //^ read means we must expand punch_hole / ref, but not outside object size
      }
    }
  }
  dout(25) << __func__ << std::hex << " end_offset=0x" << end_offset
    << " -> 0x" << new_data_end << (new_data_pad ? " pad" : " read") << dendl;
  // 真表示可补零，最终对象引用上限还要由调用方裁定。
  return std::make_pair(new_data_pad, new_data_end);
}



// This function is a centralized place to make a decision on
// whether to use deferred or direct writes.
// The assumption behind it is that having parts of write executed as
// deferred and other parts as direct is suboptimal in any case.
// 为边缘复用后剩下的全部数据选择物理空间和写入方式。
void BlueStore::Writer::_defer_or_allocate(uint32_t need_size)
{
  // make a deferred decision
  uint32_t released_size = 0;
  // 统计本次挖洞实际释放的物理字节，不能用逻辑覆盖长度代替。
  for (const auto& r : released) {
    released_size += r.length;
  }
  uint32_t au_size = bstore->min_alloc_size;
  // 旧空间必须够用且释放总量严格低于偏好阈值，才整体延迟写。
  do_deferred = need_size <= released_size && released_size < bstore->prefer_deferred_size;
  dout(15) << __func__ << " released=0x" << std::hex << released_size
    << " need=0x" << need_size << std::dec
    << (do_deferred ? " deferred" : " direct") << dendl;

  // 原地覆盖从释放列表头部取空间，未用完的尾部稍后才登记释放。
  if (do_deferred) {
    disk_allocs.it = released.begin();
    // 挖洞已扣过原分配量，把重新占用的字节加回。
    statfs_delta.allocated() += need_size;
    disk_allocs.pos = 0;
  } else {
    // 直写路径按最小分配粒度向分配器申请整笔空间。
    int64_t new_alloc_size = bstore->alloc->allocate(need_size, au_size, 0, 0, &allocated);
    // 短分配或负错误码触发断言，这里没有拆单重试或回滚分支。
    ceph_assert(need_size == new_alloc_size);
    // 按分配结果增加占用，后续从新分配列表首字节开始取。
    statfs_delta.allocated() += new_alloc_size;
    disk_allocs.it = allocated.begin();
    disk_allocs.pos = 0;
  }
}

// data (input) is split into chunks bd (output)
// data is emptied as a result
// 按对象中的目标块边界切分普通写，逐段移走输入。
void BlueStore::Writer::_split_data(
  uint32_t location,
  bufferlist& data,
  blob_vec& bd)
{
  // 输出必须为空，预留容量时为可能不完整的首尾各留一项。
  ceph_assert(bd.empty());
  bd.reserve(data.length() / wctx->target_blob_size + 2);
  auto lof = location;
  // 在输入被逐步移空前固定对象尾后位置。
  uint32_t end_offset = location + data.length();
  // 每轮最多取到下一个目标块边界，最后一段以剩余量为限。
  while (lof < end_offset) {
    uint32_t p = p2remain<uint32_t>(lof, wctx->target_blob_size);
    if (p > end_offset - lof) p = end_offset - lof;
    bufferlist tmp;
    // 从输入头部摘取本段，原始输入随之缩短。
    data.splice(0, p, &tmp);
    // 有效压缩长度为零，磁盘与对象缓冲起初指向相同内容。
    bd.emplace_back(blob_data_t{p, 0, tmp, tmp});
    lof += p;
  }
}

// 在挖洞前补齐普通首尾段，读回仍有效的邻接字节。
void BlueStore::Writer::_align_to_disk_block(
  uint32_t& location,
  uint32_t& data_end,
  blob_vec& blobs)
{
  // 非空输入才能分别访问首段与尾段，两者可能是同一个元素。
  ceph_assert(!blobs.empty());
  uint32_t au_size = bstore->min_alloc_size;
  bool left_do_pad;
  bool right_do_pad;
  uint32_t left_location;
  uint32_t right_location;
  // 起点在分配单位内部时才考虑向左扩展。
  if (p2phase(location, au_size) != 0) {
    blob_data_t& first_blob = blobs.front();
    // 压缩流已有独立填充，不能往编码流前拼入原文字节。
    if (!first_blob.is_compressed()) {
      // try to make at least disk block aligned
      // 先确定左侧需要保留的数据及对齐位置。
      std::tie(left_do_pad, left_location) = _write_expand_l(location);
      // 对齐起点确实前移才需要拼接前缀。
      if (left_location < location) {
        bufferlist tmp;
        // 前缀可丢弃时用零补足，否则必须从旧映射读回。
        if (left_do_pad) {
          tmp.append_zero(location - left_location);
          bstore->logger->inc(l_bluestore_write_pad_bytes, location - left_location);
        } else {
          // 只读取原请求之前的缺口，不覆盖新输入。
          tmp = _read_self(left_location, location - left_location);
        }
        // 把原首段接到前缀后，替换待传输缓冲。
        tmp.claim_append(first_blob.disk_data);
        first_blob.disk_data.swap(tmp);
        // 先按原起点计算增量，再更新对象起点。
        first_blob.real_length += location - left_location;
        location = left_location;
      }
    }
  }
  // 对尾后位置独立判断，即使首尾同段也保留左侧已拼入的数据。
  if (p2phase(data_end, au_size) != 0) {
    blob_data_t& last_blob = blobs.back();
    // 只扩展普通尾段，压缩流的物理长度已在试压阶段确定。
    if (!last_blob.is_compressed()) {
    // try to make at least disk block aligned
      // 用旧映射确定右侧对齐位置和补零条件。
      std::tie(right_do_pad, right_location) = _write_expand_r(data_end);
      // 仅当需要额外字节时才扩展缓冲。
      if (data_end < right_location) {
        // TODO - when we right-expand because of some blob csum restriction, it is possible
        // we will be left-blob-csum-unaligned. It is wasted space.
        // Think if we want to fix it.
        // 右侧无须保留旧内容时直接追加对齐零。
        if (right_do_pad) {
          last_blob.disk_data.append_zero(right_location - data_end);
          bstore->logger->inc(l_bluestore_write_pad_bytes, right_location - data_end);
        } else {
          bufferlist tmp;
          // 读回被扩展区间覆盖的原文，短读由读取函数补齐。
          tmp = _read_self(data_end, right_location - data_end);
          last_blob.disk_data.append(tmp);
        }
        // 更新传输覆盖量，是否增加有效引用由外层另算。
        last_blob.real_length += right_location - data_end;
      }
      // 回传对齐后的数据末端，可能超过对象大小。
      data_end = right_location;
    }
  }
}

// Writes uncompressed data.
// 处理普通写及试压未节省空间时的原文回退。
void BlueStore::Writer::do_write(
  uint32_t location,
  bufferlist& data)
{
  // 默认没有整批延迟写，边缘若消耗全部数据则不会再分配。
  do_deferred = false;
  // 将空分配游标置于末尾，让无需分配的写也能走统一收尾。
  disk_allocs.it = allocated.end();
  disk_allocs.pos = 0;
  dout(20) << __func__ << " 0x" << std::hex << location << "~" << data.length() << dendl;
  dout(25) << "on: " << onode->print(pp_mode) << dendl;
  blob_vec bd;
  // 先保存输入的有效末端，分段会移空原缓冲。
  uint32_t ref_end = location + data.length();
  uint32_t data_end = location + data.length();
  // 按目标块切段，随后只补齐可能不对齐的首尾。
  _split_data(location, data, bd);
  // 在旧映射仍可读时拼入边缘数据并调整传输范围。
  _align_to_disk_block(location, data_end, bd);
  // 原请求在对象内部结束时，可把扩入的旧内容重新纳入映射。
  if (ref_end < onode->onode.size) {
    // 最多引用到原对象末尾，不能让对齐填充凭空扩展对象。
    ref_end = std::min<uint32_t>(data_end, onode->onode.size);
  }
  // 与压缩写共用挖洞、缓存、分配和事务记账流程。
  do_write_with_blobs(location, data_end, ref_end, bd);
}

// 在集合写锁保护下替换对象映射，把后续设备和提交工作留给事务。
void BlueStore::Writer::do_write_with_blobs(
  uint32_t location,
  uint32_t data_end,
  uint32_t ref_end,
  blob_vec& bd)
{
  dout(20) << "blobs to put:" << blob_data_printer(bd, location) << dendl;
  // 新存储量只算有效引用，旧映射的扣减由挖洞同步完成。
  statfs_delta.stored() += ref_end - location;
  // 保存挖洞后首个未删除的游标，作为左右复用及合并的定位点。
  exmp_it after_punch_it =
    // 按传输范围移除旧引用，共享空间还须经过共享引用表才能释放。
    onode->extent_map.punch_hole_2(onode->c, onode, location, data_end - location,
      released, pruned_blobs, txc->shared_blobs, statfs_delta);
  dout(25) << "after punch_hole_2: " << std::endl << onode->print(pp_mode) << dendl;
  // 记录对齐后的影响范围，调用方据此标记映射分片并检查是否重分片。
  left_affected_range = std::min(left_affected_range, location);
  right_affected_range = std::max(right_affected_range, data_end);
  // todo: if we align to disk block before splitting, we could do it in one go
  // 缓存按对象偏移排列，必须在边缘复用裁短输入前登记完整内容。
  uint32_t pos = location;
  // 逐段将可供读取的内容登记为本事务正在写入的缓冲。
  for (auto& b : bd) {
    // 压缩写缓存压缩前的原始输入，不能把磁盘编码流当成对象内容。
    if (b.is_compressed()) {
      // 缓存分片锁保护重叠缓冲的替换，禁止留存标志在事务收尾时生效。
      bstore->_buffer_cache_write(this->txc, onode, pos, b.object_data,
        wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);
      // 缓存位置按原文长度推进，与压缩后占用无关。
      pos += b.object_data.length();
    } else {
      // 普通段的磁盘缓冲已拼入边缘数据，缓存要使用同一份完整内容。
      bstore->_buffer_cache_write(this->txc, onode, pos, b.disk_data,
        wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);
      pos += b.disk_data.length();
    }
  }
  // 缓存覆盖范围应与本次挖洞范围完全吻合。
  // 事务收尾时只清理仍属于本事务的在写缓冲，避免误删后来的覆盖写。
  ceph_assert(pos == data_end);

  uint32_t au_size = bstore->min_alloc_size;
  // 分配单位大于设备块时，边缘单元可能仍有可复用的物理空间。
  if (au_size != bstore->block_size) {
    // 先安排这些局部写并缩小待分配范围，避免重复申请。
    _try_put_data_on_allocated(location, data_end, ref_end, bd, after_punch_it);
  }
  // 若仍有数据，先汇总整批占用再统一选择空间来源。
  if (location != data_end) {
    // make a deferred decision
    uint32_t need_size = 0;
    uint32_t location_tmp = location;
    // 沿对象位置逐段推进，物理用量则按各段的表示分别计算。
    for (auto& i : bd) {
      uint32_t location_end = location_tmp + i.real_length;
      // 压缩段由自身磁盘流长度决定占用，与对象起点是否对齐无关。
      if (i.is_compressed()) {
        need_size += p2roundup(i.disk_data.length(), au_size);
      } else {
        // 普通段需覆盖首尾所在的整个分配单位。
        need_size += p2roundup(location_end, au_size) - p2align(location_tmp, au_size);
      }
      location_tmp = location_end;
    }
    // 选定从旧空间复用或新申请，初始化统一取用游标。
    _defer_or_allocate(need_size);
    // 绑定物理空间、调度写入并在挖洞处重建对象映射。
    _do_put_blobs(location, data_end, ref_end, bd, after_punch_it);
  } else {
    // Unlikely, but we just put everything.
    // 边缘复用已覆盖全部数据时，不应再有待放置片段。
    ceph_assert(bd.size() == 0);
  }
  // 只在有效范围越过原末端时扩展对象，覆盖写不会缩短对象。
  if (onode->onode.size < ref_end)
    onode->onode.size = ref_end;
  // 将净释放与新增分配交给事务，尚未把旧空间直接归还分配器。
  _collect_released_allocated();
  // update statfs
  // 把本区域的逻辑、物理和压缩统计增量并入同一事务。
  txc->statfs_delta += statfs_delta;
  // Note: compress extent is mostly not needed; _try_reuse_allocated_* joins extents if possible;
  // same is done after _blob_put_data_subau_allocate (allocate more to existing blob).
  // New blobs cannot be joined with existing ones.
  // The only case that adjecent extents can be meld together is on the boundary.
  // More specific, since we are operating left side first, right side later
  // the only non-joined extent is between after_punch_it - 1 and after_punch_it.
  // 最后尝试合并边界两段，之后不再使用可能失效的右邻游标。
  _maybe_meld_with_prev_extent(after_punch_it);
  dout(25) << "result: " << std::endl << onode->print(pp_mode) << dendl;
}

/**
 * Move allocated and released regions to txc.
 * NOTE: Consider in future to directly use variables in txc.
 */
// 把物理空间变化登记到事务，扣除原地延迟写重新使用的部分。
void BlueStore::Writer::_collect_released_allocated()
{
  // 整批未借用释放列表时，挖洞得到的区间全部交给事务释放。
  if (!do_deferred) {
    // When we do direct all released is really released.
    // 逐段登记物理起点和字节数，具体释放时机由事务收尾决定。
    for (const auto& e : released) {
      txc->released.insert(e.offset, e.length);
    }
    // We do not accept allocating more than really using later.
    // 直写申请的空间必须全部被新映射消费。
    ceph_assert(disk_allocs.it == allocated.end());
  } else {
    // When when we do deferred it is possible to not use all.
    // Release the unused rest.
    // 延迟写已用掉列表前缀，首个剩余区间可能也只剩尾部。
    uint32_t pos = disk_allocs.pos;
    // 从消费游标继续直到释放列表结束，跳过已复用的物理字节。
    while (disk_allocs.it != released.end()) {
      auto& e = *disk_allocs.it;
      dout(15) << "Deferred, some left unused location=0x"
        << std::hex << e.offset + pos << "~" << e.length - pos << std::dec << dendl;
      // 只登记当前区间尚未消费的后缀。
      txc->released.insert(e.offset + pos, e.length - pos);
      // 后续区间均未消费，从各自首字节开始登记。
      pos = 0;
      ++disk_allocs.it;
    }
  }
  // 新申请的物理空间单独记录，复用旧位置不会再记为新分配。
  for (auto e : allocated) {
    txc->allocated.insert(e.offset, e.length);
  }
  // 事务已经保存区间值，写入器可以清空本地列表。
  released.clear();
  allocated.clear();
}

/**
 * Debug function that extracts data from BufferSpace buffers.
 * Typically it is useless - it is not guaranteed that buffers will not be evicted.
 */
void BlueStore::Writer::debug_iterate_buffers(
  std::function<void(uint32_t offset, const bufferlist& data)> data_callback)
{
  for (const auto& b : onode->bc.buffer_map) {
    data_callback(b.offset, b.data);
  }
}
