// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "HybridAllocator.h"

#define dout_context (T::get_context())
#define dout_subsys ceph_subsys_bluestore
#undef  dout_prefix
#define dout_prefix *_dout << (std::string(this->get_type()) + "::").c_str()

/*
 * class HybridAvlAllocator
 *
 *
 */
// 工厂中的混合类型以平衡树为主索引。
const char* HybridAvlAllocator::get_type() const
{
  return "hybrid";
}

/*
 * class HybridBtree2Allocator
 *
 *
 */
// 区分采用分桶树和缓存的混合实现。
const char* HybridBtree2Allocator::get_type() const
{
  return "hybrid_btree2";
}

// 在进入跨层分配前先尝试精确长度的缓存段。
int64_t HybridBtree2Allocator::allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint, // unused and likely unneeded for btree2 allocator
  PExtentVector* extents)
{
  ldout(get_context(), 10) << __func__ << std::hex
    << " want 0x" << want
    << " unit 0x" << unit
    << " max_alloc_size 0x" << max_alloc_size
    << " hint 0x" << hint
    << std::dec << dendl;
  // 请求粒度必须为二次幂，总字节数须包含整数个单元。
  ceph_assert(std::has_single_bit(unit));
  ceph_assert(want % unit == 0);

  uint64_t cached_chunk_offs = 0;
  // 快路径按总量取段，命中时已扣主层余额，尚未套用单段上限。
  if (try_get_from_cache(&cached_chunk_offs, want)) {
    // 直接追加整段，不再取主锁或查询位图。
    extents->emplace_back(cached_chunk_offs, want);
    return want;
  }
  // 未命中才由模板统一限制段长并选择先查哪一层。
  return HybridAllocatorBase<Btree2Allocator>::allocate(want,
    unit, max_alloc_size, hint, extents);
}
// 小批归还优先放缓存，剩余区间才参与跨层合并。
void HybridBtree2Allocator::release(const release_set_t& release_set)
{
  // 无缓存或批量达到数组容量时由主分配器整批接收。
  if (!has_cache() || release_set.num_intervals() >= pextent_array_size) {
    // 继承的释放入口负责取主锁并调用可覆盖的合并路径。
    HybridAllocatorBase<Btree2Allocator>::release(release_set);
    return;
  }
  // 只暂存输入条目指针，生命周期不超过本次调用。
  PExtentArray to_release;
  size_t count = 0;
  auto p = release_set.begin();
  // 逐个尝试缓存，成功项已经恢复主层余额。
  while (p != release_set.end()) {
    // 保存未接收的条目，避免稍后重复归还命中项。
    if (!try_put_cache(p.get_start(), p.get_len())) {
      to_release[count++] = &*p;// bluestore_pextent_t(p.get_start(), p.get_len());
    }
    ++p;
  }
  // 全部命中缓存时无需竞争主锁。
  if (count > 0) {
    // 取主锁后再从位图取回邻段并合并到树。
    std::lock_guard l(get_lock());
    // 传递实际失败数，数组尾部未填充的指针不可读。
    _release(count, &to_release.at(0));
  }
}

#include "HybridAllocator_impl.h"
