// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "BitmapAllocator.h"
#include <cstdint>
#include "include/types.h" // for byte_u_t

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << "fbmap_alloc " << this << " "

// 用相同的设备粒度初始化接口层与实际位图。
BitmapAllocator::BitmapAllocator(CephContext* _cct,
					 int64_t capacity,
					 int64_t alloc_unit,
					 std::string_view name) :
    AllocatorBase(name, capacity, alloc_unit),
    AllocatorLevel02<AllocatorLevel01Loose>(_cct, name),
    cct(_cct)
{
  ldout(cct, 10) << __func__ << " 0x" << std::hex << capacity << "/"
		 << alloc_unit << std::dec << dendl;
  // 传入假值使各级空闲标志初始清零，等待上层导入可用范围。
  _init(capacity, alloc_unit, false);
}

// 把底层按输出参数累计的分配量转换为分配器的返回约定。
int64_t BitmapAllocator::allocate(
  uint64_t want_size, uint64_t alloc_unit, uint64_t max_alloc_size,
  int64_t hint, PExtentVector *extents)
{
  // 从零累计本次字节数，向量里原有的物理段不算本次成果。
  uint64_t allocated = 0;
  size_t old_size = extents->size();
  ldout(cct, 10) << __func__ << std::hex << " 0x" << want_size
		 << "/" << alloc_unit << "," << max_alloc_size << "," << hint
		 << std::dec << dendl;
    
    
  // 底层持锁按二级摘要筛选候选区域，更新细粒度位图并扣减实际分配量。
  _allocate_l2(want_size, alloc_unit, max_alloc_size, hint,
    &allocated, extents);
  // 可用量不足一个请求单位或没有合适段时向上报告空间不足。
  if (!allocated) {
    return -ENOSPC;
  }
  if (cct->_conf->subsys.should_gather<dout_subsys, 10>()) {
    for (auto i = old_size; i < extents->size(); ++i) {
      auto& e = (*extents)[i];
      ldout(cct, 10) << __func__
                     << " extent: 0x" << std::hex << e.offset << "~" << e.length
		     << "/" << alloc_unit << "," << max_alloc_size << "," << hint
		     << std::dec << dendl;
    }
  }
  // 已取到的部分仍归调用者，要求足额时须检查返回值并负责回退。
  return int64_t(allocated);
}

// 将整批归还交给多级位图，避免对每段单独获取底层锁。
void BitmapAllocator::release(
  const interval_set<uint64_t>& release_set)
{
  if (cct->_conf->subsys.should_gather<dout_subsys, 10>()) {
    for (auto& [offset, len] : release_set) {
      ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << len
                     << std::dec << dendl;
      ceph_assert(offset + len <= (uint64_t)device_size.load());
    }
  }
  // 底层恢复各段空闲位并更新上层摘要，最终按实际释放量增加可用字节。
  _free_l2(release_set);
  ldout(cct, 10) << __func__ << " done" << dendl;
}


// 将底层按窗口枚举的回调结果收集到调用方提供的向量。
uint64_t BitmapAllocator::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t* out)
{
  // 底层先按块向外覆盖窗口，再裁剪回字节边界并返回续扫偏移。
  return get_free_extents_internal(
    range_begin, range_end, max_count,
    [out](uint64_t offset, uint64_t length) {
      // 长度保留为 64 位，枚举超长空闲段时无需按物理映射拆分。
      out->emplace_back(offset, length);
    });
}

// 在指定窗口内精确取走空闲块，保留既有分配。
int64_t BitmapAllocator::claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector* extents)
{
  // 空窗口不触发底层枚举或参数断言。
  if (length == 0) {
    return 0;
  }
  // 不允许通过对齐扩大占用范围，先检查两端及设备上界。
  check_claim_range_args(offset, length);
  // 底层在同一把锁内找出空闲段、置为占用并刷新摘要和可用量。
  return claim_range_internal(offset, length, extents);
}

// 初始化或扩容时只将范围内完整覆盖的基础块置为空闲。
void BitmapAllocator::init_add_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
		  << std::dec << dendl;

  // 使用位图自身的最小粒度，不能拿单次请求的较大单位换算块号。
  auto mas = get_min_alloc_size();
  // 起点向上取整以跳过不足一块的前缀。
  uint64_t offs = round_up_to(offset, mas);
  // 用原右端扣除新起点后向下取整，无符号减法要求右端不早于新起点。
  uint64_t l = p2align(offset + length - offs, mas);
  // 以对齐后的尾后位置核对当前容量。
  ceph_assert(offs + l <= (uint64_t)device_size.load());

  // 底层持锁更新可用量并标出包含这些空闲块的二级区域。
  _mark_free(offs, l);
  ldout(cct, 10) << __func__ << " done" << dendl;
}
// 重建时按与导入相同的边界规则从空闲图扣除完整块。
void BitmapAllocator::init_rm_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
		 << std::dec << dendl;
  // 以基础块计算实际起点，保留未被完整覆盖的边缘。
  auto mas = get_min_alloc_size();
  uint64_t offs = round_up_to(offset, mas);
  // 原右端须覆盖对齐后的起点，再截去不足一块的尾部。
  uint64_t l = p2align(offset + length - offs, mas);
  // 扣减前检查对齐后的范围没有超过设备边界。
  ceph_assert(offs + l <= (uint64_t)device_size.load());
  // 底层按实际变化扣减余量，并从一级状态重新汇总受影响区域。
  _mark_allocated(offs, l);
  ldout(cct, 10) << __func__ << " done" << dendl;
}

// 串行完成容量发布和位图扩展，不自动开放新增地址。
void BitmapAllocator::expand(int64_t new_size)
{
  // 先取得扩容锁再读旧值，避免两个扩容者从同一旧边界计算增量。
  std::lock_guard l(expand_lock);
  int64_t old_size = get_capacity();
  // 不能缩小位图，否则可能丢掉仍在使用的块。
  ceph_assert(new_size >= old_size);

  // 容量不变时无需改动索引，离开作用域自动解锁。
  if (new_size == old_size) {
    return;
  }

  ldout(cct, 1) << __func__ << " expanding from 0x" << std::hex << old_size
                << " to 0x" << new_size << std::dec << dendl;

  // 先更新对外可见的字节上界，此时空闲计数尚未增加。
  Allocator::expand(new_size);
  // 再由底层持位图锁扩展存储，BlueStore 扣除新标签后才导入可用段。
  AllocatorLevel02::expand(new_size, old_size);

  ldout(cct, 1) << __func__ << " expansion complete, available=0x"
                << std::hex << get_available() << std::dec << dendl;
}

// 底层关闭只重置搜索游标，位图数组保留到对象销毁。
void BitmapAllocator::shutdown()
{
  ldout(cct, 1) << __func__ << dendl;
  // 此调用不提交键值事务，也不把已分配块标为空闲。
  _shutdown();
}

void BitmapAllocator::dump()
{
  // bin -> interval count
  std::map<size_t, size_t> bins_overall;
  collect_stats(bins_overall);
  auto it = bins_overall.begin();
  while (it != bins_overall.end()) {
    ldout(cct, 0) << __func__
                  << " bin " << it->first
                  << "(< " << byte_u_t((1 << (it->first + 1)) * get_min_alloc_size()) << ")"
                  << " : " << it->second << " extents"
                  << dendl;
    ++it;
  }
}
