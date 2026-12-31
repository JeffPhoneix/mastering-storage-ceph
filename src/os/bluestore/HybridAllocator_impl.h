// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "HybridAllocator.h"

#define dout_context (T::get_context())
#define dout_subsys ceph_subsys_bluestore
#undef  dout_prefix
#define dout_prefix *_dout << (std::string(this->get_type()) + "::")

// 先选择一个来源，再用另一来源补足本次请求。
template <typename T>
int64_t HybridAllocatorBase<T>::allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  dout(10) << __func__ << std::hex
    << " 0x" << want
    << "/" << unit
    << "," << max_alloc_size
    << "," << hint
    << std::dec << dendl;
  // 按二次幂粒度分配，请求量必须是粒度的整数倍。
  ceph_assert(std::has_single_bit(unit));
  ceph_assert(want % unit == 0);

  // 未指定单段限制时以总需求为上限。
  if (max_alloc_size == 0) {
    max_alloc_size = want;
  }
  // 段长必须能放入三十二位字段，超限时向下取整块。
  if (constexpr auto cap = std::numeric_limits<uint32_t>::max();
    max_alloc_size >= cap) {
    max_alloc_size = p2align(uint64_t(cap), (uint64_t)T::get_block_size());
  }

  auto lock_wait_start = mono_clock::now();

  // 主锁覆盖选择、尝试、回滚和补分配，避免区间同时在两层流转。
  std::lock_guard l(T::get_lock());

  auto lock_acquired = mono_clock::now();

  // try bitmap first to avoid unneeded contiguous extents split if
  // desired amount is less than shortes range in AVL or Btree2
  // 只有位图有余额且需求严格小于树中最短段时才先用位图。
  bool primary_first = !(bmap_alloc &&
                         bmap_alloc->get_free() &&
                         want < T::_lowest_size_available());

  // 首次尝试将负值转成零并撤销该次追加，方便换层继续。
  int64_t res = _allocate_or_rollback(primary_first,
    want, unit, max_alloc_size, hint, extents);
  // 这里收到的结果只能是零或实际交付量。
  ceph_assert(res >= 0);
  // 首层未满足全部需求时保留已取得的段。
  if ((uint64_t)res < want) {
    // 记下第二次尝试前的向量长度，用于验证失败没有遗留条目。
    auto orig_size = extents->size();
    int64_t res2 = 0;
    // try alternate allocator
    // 位图先行时由主树补足余量，内部入口沿用当前主锁。
    if (!primary_first) {
      res2 = T::_allocate(want - res, unit, max_alloc_size, hint, extents);
    } else if (bmap_alloc) {
      // 主树先行且已有位图时才有第二个来源可查。
      res2 =
        // 后备层只接收缺额，避免重复申请已取得的字节。
        bmap_alloc->allocate(want - res, unit, max_alloc_size, hint, extents);
    }
    // 第二次即使短分配也计入本次总量。
    if (res2 >= 0) {
      res += res2;
    } else {
      // allocator shouldn't return new extents on error
      // 第二次调用没有回滚包装，报错时要求输出向量长度未变。
      ceph_assert(orig_size == extents->size());
    }
  }
  this->logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
  this->logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);
  // 任一层有进展就返回实得量，两层均无进展才报空间不足。
  return res ? res : -ENOSPC;
}

template <typename T>
void HybridAllocatorBase<T>::dump()
{
  std::lock_guard l(T::get_lock());
  T::_dump();
  if (bmap_alloc) {
    bmap_alloc->dump();
  }
  dout(0) << __func__
    << " avl_free: " << T::_get_free()
    << " bmap_free: " << (bmap_alloc ? bmap_alloc->get_free() : 0)
    << dendl;
}

// 初始化时从两层完整扣除指定范围。
template <typename T>
void HybridAllocatorBase<T>::init_rm_free(uint64_t offset, uint64_t length)
{
  // 空请求无需进入主树的非空删除路径。
  if (!length)
    return;
  // 持主锁完成主树切分和缺口处理，阻止中途迁移。
  std::lock_guard l(T::get_lock());
  dout(10) << __func__ << std::hex
    << " offset 0x" << offset
    << " length 0x" << length
    << std::dec << dendl;
  // 按主树覆盖情况拆分请求，回调逐段执行。
  T::_try_remove_from_tree(offset, length,
    [&](uint64_t o, uint64_t l, bool found) {
      // 命中部分已从主树移除，只有缺口还需查位图。
      if (!found) {
        // 已有位图时将缺口按偏移和长度交给它扣除。
        if (bmap_alloc) {
          bmap_alloc->init_rm_free(o, l);
        } else {
          derr << __func__ << " lambda " << std::hex
            << "Uexpected extent: "
            << " 0x" << o << "~" << l
            << std::dec << dendl;
          // 没有位图能够接管缺口，初始化前提被破坏。
          ceph_assert(false);
        }
      }
    });
}

// 领取两层当前空闲的交集，允许窗口内已有占用。
template <typename T>
int64_t HybridAllocatorBase<T>::claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // 零长度直接返回零，不修改输出。
  if (length == 0) {
    return 0;
  }
  // 先核对块对齐和设备边界，再进入持锁路径。
  T::check_claim_range_args(offset, length);

  // 让两次领取期间的主树和位图迁移串行执行。
  std::lock_guard l(T::get_lock());
  // 主层先追加自己的命中段，分桶树还会排空缓存。
  int64_t claimed = T::_claim_range(offset, length, extents);
  // 主层操作可能产生迁出段，此时再判断位图是否存在。
  if (bmap_alloc) {
    // 对同一窗口追加位图命中段，合计两层实际领取量。
    claimed += bmap_alloc->claim_range(offset, length, extents);
  }
  return claimed;
}

// 接收主层迁出的空闲段，按需建立同一设备上的后备位图。
template <typename T>
void HybridAllocatorBase<T>::_spillover_range(uint64_t start, uint64_t end)
{
  // 主树传入排他终点，位图接口需要字节长度。
  auto size = end - start;
  dout(20) << __func__
    << std::hex << " "
    << start << "~" << size
    << std::dec
    << dendl;
  // 零长度不能作为迁出条目。
  ceph_assert(size);
  // 首次迁出才承担位图的存储开销。
  if (!bmap_alloc) {
    dout(1) << __func__
      << " constructing fallback allocator"
      << dendl;
    // 复用当前容量和块大小，让两层解释相同的设备偏移。
    bmap_alloc = std::make_unique<BitmapAllocator>(T::get_context(),
      T::get_capacity(),
      T::get_block_size(),
      T::get_name() + ".fallback");
  }
  // 只有此次迁出的范围被登记为空闲。
  bmap_alloc->init_add_free(start, size);
}

// 主树搜索中途尝试从位图取段，沿用调用方持有的主锁。
template <typename T>
uint64_t HybridAllocatorBase<T>::_spillover_allocate(uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  // 固定选择后备层，失败时撤销本次追加并返回零。
  return _allocate_or_rollback(false,
    want,
    unit,
    max_alloc_size,
    hint,
    extents);
}

// 以主层有序结果划分空隙，穿插输出后备位图的空闲段。
template <typename T>
uint64_t HybridAllocatorBase<T>::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t* out)
{
  // 没有后备层时直接沿用主层的数量限制和游标。
  if (!bmap_alloc) {
    return T::get_free_extents(range_begin, range_end, max_count, out);
  }

  // 暂存主层结果，为更低地址的位图段留出输出位置。
  free_extent_vector_t primary_out;
  // 两层分别查询，这里没有覆盖整个归并过程的主锁。
  T::get_free_extents(range_begin, range_end, max_count, &primary_out);

  // 主层无命中时整个窗口都交给位图查询。
  if (primary_out.empty()) {
    return bmap_alloc->get_free_extents(range_begin, range_end, max_count, out);
  }

  // 数量为零表示不限，不能把耗尽配额的零再传成不限。
  const bool unbounded = (max_count == 0);
  size_t n = 0;
  // 首个空隙从查询左界开始，之后从上一主层段末尾开始。
  uint64_t prev_end = range_begin;
  free_extent_vector_t bmap_out;

  // 多循环一次以覆盖最后一个主层段之后的尾部。
  for (size_t i = 0; i <= primary_out.size(); ++i) {
    // 当前主层段起点或窗口终点就是本次空隙右界。
    uint64_t gap_end = (i < primary_out.size()) ? primary_out[i].offset : range_end;

    // 每次清空暂存区，只让位图使用剩余条目配额。
    bmap_out.clear();
    uint64_t bmap_cursor = bmap_alloc->get_free_extents(
      prev_end, gap_end, unbounded ? 0 : (max_count - n), &bmap_out);
    // 在当前主层段之前追加低地址的位图段。
    out->insert(out->end(), bmap_out.begin(), bmap_out.end());
    n += bmap_out.size();

    // 位图耗尽配额时由位图游标指示续扫位置。
    if (!unbounded && n >= max_count) {
      return bmap_cursor;
    }
    // 尾部查询完成后已经没有主层段需要插入。
    if (i == primary_out.size()) {
      return bmap_cursor;  // tail edge done, nothing left to interleave
    }

    // 当前空隙已处理完，追加紧随其后的主层段。
    out->push_back(primary_out[i]);
    n++;
    // 用排他终点作为下一个空隙起点。
    prev_end = primary_out[i].offset + primary_out[i].length;

    // 主层段刚好用完配额时从其终点续查。
    if (!unbounded && n >= max_count) {
      return prev_end;
    }
  }
  return range_end;
}


// 将所选来源的负返回值转成可重试的零进展。
template <typename PrimaryAllocator>
uint64_t HybridAllocatorBase<PrimaryAllocator>::_allocate_or_rollback(
  bool primary,
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  int64_t res = 0;
  // 回滚依赖可修改的结果向量。
  ceph_assert(extents);
  // preserve original 'extents' vector state
  // 保存已有条目数，避免失败时释放调用方此前持有的段。
  auto orig_size = extents->size();
  // 主层使用内部入口，外层已经持有主锁。
  if (primary) {
    res = PrimaryAllocator::_allocate(want, unit, max_alloc_size, hint, extents);
  } else if (bmap_alloc) {
    // 已建位图时调用其分配入口，未创建则保持零进展。
    res = bmap_alloc->allocate(want, unit, max_alloc_size, hint, extents);
  }
  // 仅负值触发回滚，正数短分配仍归调用方。
  if (res < 0) {
    // got a failure, release already allocated
    PExtentVector local_extents;
    // 原向量若起初为空，可直接用它归还所有新增段。
    PExtentVector* e = extents;
    // 已有前缀时只复制本次追加的后缀。
    if (orig_size) {
      local_extents.insert(
        local_extents.end(), extents->begin() + orig_size, extents->end());
      e = &local_extents;
    }

    // 没有残留段时无需调用释放路径。
    if (e->size()) {
      // 归还给本次尝试的来源，主层释放还会重新判断邻段合并。
      if(primary) {
        PrimaryAllocator::_release(*e);
      } else if (bmap_alloc) {
        // 位图失败时由位图回收新增物理段。
        bmap_alloc->release(*e);
      }
    }
    // 归还后恢复原长度，让下一次尝试沿用调用前的前缀。
    extents->resize(orig_size);
    // 向上层报告本次没有留下可用结果。
    res = 0;
  }
  return (uint64_t)res;
}
