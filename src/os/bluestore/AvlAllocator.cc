// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "AvlAllocator.h"

#include <bit>
#include <limits>

#include "common/config_proxy.h"
#include "common/debug.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef  dout_prefix
#define dout_prefix *_dout << "AvlAllocator "

// 空闲段节点的动态存储计入分配器内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(range_seg_t, range_seg_t, bluestore_alloc);

namespace {
  // a light-weight "range_seg_t", which only used as the key when searching in
  // range_tree and range_size_tree
  // 查找键只携带端点，不需要构造两个树挂钩。
  struct range_t {
    // 地址比较用此字节起点排除已经结束的区间。
    uint64_t start;
    // 按长度查找时用尾后位置减起点得到目标大小。
    uint64_t end;
  };
}

/*
 * This is a helper function that can be used by the allocator to find
 * a suitable block to allocate. This will search the specified AVL
 * tree looking for a block that matches the specified criteria.
 */
// 从游标附近顺序寻找可容纳整段请求的第一个节点。
uint64_t AvlAllocator::_pick_block_after(uint64_t *cursor,
					 uint64_t size,
					 uint64_t align)
{
  // 复用地址树的区间比较规则，查找只需判断已有段是否结束于游标之前或恰好结束于游标。
  const auto compare = range_tree.key_comp();
  uint32_t search_count = 0;
  uint64_t search_bytes = 0;
  // 找到右端超过游标的首段，游标在段内时仍从段首尝试。
  auto rs_start = range_tree.lower_bound(range_t{*cursor, size}, compare);
  // 先扫至树尾，只有正常走完才考虑回绕。
  for (auto rs = rs_start; rs != range_tree.end(); ++rs) {
    uint64_t offset = rs->start;
    // 即使本段过短也推进游标，保留本次尝试的预期终点。
    *cursor = offset + size;
    // 直接采用已有段首，传入的对齐参数没有在这里再次调整地址。
    if (offset + size <= rs->end) {
      return offset;
    }
    // 只统计未命中，超过非零次数预算时交给长度树继续找。
    if (max_search_count > 0 && ++search_count > max_search_count) {
      return -1ULL;
    }
    // 距离按当前段与首个候选的起点差计算，包含中间的占用区。
    if (search_bytes = rs->start - rs_start->start;
	max_search_bytes > 0 && search_bytes > max_search_bytes) {
      return -1ULL;
    }
  }

  // 游标仍为零时无需再从树首扫描。
  if (*cursor == 0) {
    // If we already started from beginning, don't bother with searching from beginning
    return -1ULL;
  }
  // If we reached end, start from beginning till cursor.
  // 回绕只补查第一轮起点之前的节点，不重复检查后半段。
  for (auto rs = range_tree.begin(); rs != rs_start; ++rs) {
    uint64_t offset = rs->start;
    // 回绕后同样记录尝试的终点，命中时作为下次续搜位置。
    *cursor = offset + size;
    if (offset + size <= rs->end) {
      return offset;
    }
    // 两轮沿用同一个未命中计数，回绕不会重置预算。
    if (max_search_count > 0 && ++search_count > max_search_count) {
      return -1ULL;
    }
    // 回绕后的跨度用第一轮已扫距离加当前绝对偏移估算。
    if (max_search_bytes > 0 && search_bytes + rs->start > max_search_bytes) {
      return -1ULL;
    }
  }
  // 地址搜索没有结果，调用者仍可按长度搜索。
  return -1ULL;
}

// 按段长递增寻找最佳适配，等长时优先低地址。
uint64_t AvlAllocator::_pick_block_fits(uint64_t size,
					uint64_t align)
{
  // instead of searching from cursor, just pick the smallest range which fits
  // the needs
  const auto compare = range_size_tree.key_comp();
  // 以零起点构造目标长度的下界，保留所有恰好等长的候选。
  auto rs_start = range_size_tree.lower_bound(range_t{0, size}, compare);
  for (auto rs = rs_start; rs != range_size_tree.end(); ++rs) {
    uint64_t offset = rs->start;
    // 返回能直接容纳请求的段首，此处也不额外舍入偏移。
    if (offset + size <= rs->end) {
      return offset;
    }
  }
  // 没有足够长的段，外层可缩小单次请求重试。
  return -1ULL;
}

// 将新空闲范围并入地址树，并按合并后的长度更新另一棵树。
void AvlAllocator::_add_to_tree(uint64_t start, uint64_t size)
{
  // 空区间无法作为独立的空闲段插入。
  ceph_assert(size != 0);

  uint64_t end = start + size;

  // 定位起点不小于新区间右端的首个节点，作为可能的右邻。
  auto rs_after = range_tree.upper_bound(range_t{start, end},
					 range_tree.key_comp());

  /* Make sure we don't overlap with either of our neighbors */
  auto rs_before = range_tree.end();
  // 只有后继不在树首时才存在可检查的左邻。
  if (rs_after != range_tree.begin()) {
    rs_before = std::prev(rs_after);
  }

  // 与已有空闲区重叠可能意味着重复释放，先记录现场再检查不变量。
  if ((rs_before != range_tree.end() && rs_before->end > start) ||
      (rs_after != range_tree.end() && rs_after->start < end)) {
    derr << __func__ << " inconsistent tree state " << std::hex
         << " 0x" << start << "~" << end - start
         << std::dec << dendl;
    _dump();
  }
  // 两侧允许端点相接，不能有任何字节重复记账。
  ceph_assert(rs_before == range_tree.end() || rs_before->end <= start);
  ceph_assert(rs_after == range_tree.end() || rs_after->start >= end);

  // 分别判断两端能否拼接，决定复用哪个节点。
  bool merge_before = (rs_before != range_tree.end() && rs_before->end == start);
  bool merge_after = (rs_after != range_tree.end() && rs_after->start == end);

  // 新段填平两邻之间的空洞，先从长度树扣除两份旧记录。
  if (merge_before && merge_after) {
    _range_size_tree_rm(*rs_before);
    _range_size_tree_rm(*rs_after);
    // 右节点扩展到原左端，左节点不再独立存在。
    rs_after->start = rs_before->start;
    range_tree.erase_and_dispose(rs_before, dispose_rs{});
    // 以完整合并长度重新记账，净增量正好是新归还的字节数。
    _range_size_tree_try_insert(*rs_after);
  // 仅左侧相接时保留原起点，修改右端前先撤销旧长度。
  } else if (merge_before) {
    _range_size_tree_rm(*rs_before);
    rs_before->end = end;
    // 用扩展后的长度恢复索引和字节计数。
    _range_size_tree_try_insert(*rs_before);
  // 仅右侧相接时将后继起点前移，地址顺序保持不变。
  } else if (merge_after) {
    _range_size_tree_rm(*rs_after);
    rs_after->start = start;
    // 以更新后的起点和长度参与后续最佳适配。
    _range_size_tree_try_insert(*rs_after);
  } else {
    // 孤立区间需要新节点，内存预算不足时可能改由位图接收。
    _try_insert_range(start, end, &rs_after);
  }
}

// 在一个已确认覆盖目标的节点内删除区间，并保留两侧剩余空间。
void AvlAllocator::_process_range_removal(uint64_t start, uint64_t end,
  AvlAllocator::range_tree_t::iterator& rs)
{
  // 两端分别比较可区分中间切开、单侧截短和整段取走。
  bool left_over = (rs->start != start);
  bool right_over = (rs->end != end);

  // 无论留下几段，都先按原长从长度索引撤账。
  _range_size_tree_rm(*rs);

  // 从中间取走时需把同一空闲段拆成两个独立候选。
  if (left_over && right_over) {
    auto old_right_end = rs->end;
    auto insert_pos = rs;
    ceph_assert(insert_pos != range_tree.end());
    // 先保存右半段的插入位置，原节点缩成左半段。
    ++insert_pos;
    rs->end = start;

    // Insert tail first to be sure insert_pos hasn't been disposed.
    // This woulnd't dispose rs though since it's out of range_size_tree.
    // Don't care about a small chance of 'not-the-best-choice-for-removal' case
    // which might happen if rs has the lowest size.
    // 先插右半段，此时左半段尚未重入长度树，不会被选作淘汰对象。
    _try_insert_range(end, old_right_end, &insert_pos);
    // 左半段重新竞争树内名额，必要时移入备用位图。
    _range_size_tree_try_insert(*rs);

  // 取走后缀时保留左边界，缩短后再记账。
  } else if (left_over) {
    rs->end = start;
    _range_size_tree_try_insert(*rs);
  // 取走前缀时把剩余段起点移到请求尾后。
  } else if (right_over) {
    rs->start = end;
    _range_size_tree_try_insert(*rs);
  } else {
    // 没有剩余字节，直接从地址树销毁已撤账的节点。
    range_tree.erase_and_dispose(rs, dispose_rs{});
  }
}

// 严格删除用于已选定的分配结果或初始化时已知空闲的范围。
void AvlAllocator::_remove_from_tree(uint64_t start, uint64_t size)
{
  uint64_t end = start + size;

  // 总空闲量只是必要条件，后面还要确认连续覆盖。
  ceph_assert(size != 0);
  ceph_assert(size <= num_free);

  //FIXME minor: techically this is wrong since find should return end()
  // if exact matching offset isn't found. Which might be the case when we're
  // trying to remove a subchunk from the middle of existing chunk.
  // But it looks like avl containers tolerate this thing and return the chunk
  // before the 'start' offset.
  // 相交只提供候选，查询起点可以落在更长的空闲段内部。
  auto rs = range_tree.find(range_t{start, end}, range_tree.key_comp());
  /* Make sure we completely overlap with someone */
  // 找不到节点或节点只覆盖一部分时，树状态不满足严格删除的前提。
  if (rs == range_tree.end() ||
      rs->start > start ||
      rs->end < end) {
    derr << __func__ << " inconsistent tree state " << std::hex
         << " 0x" << rs->start << "~" << rs->end - rs->start
         << std::dec << dendl;
    _dump();
  }
  // 这里要求单段完整覆盖，不能跨过已占用的空洞。
  ceph_assert(rs != range_tree.end());
  ceph_assert(rs->start <= start);
  ceph_assert(rs->end >= end);

  // 把核实过的两个端点交给拆分逻辑。
  _process_range_removal(start, end, rs);
}

// 扫描目标窗口，同时向调用方报告取出的空闲段和未在树中找到的缺口。
void AvlAllocator::_try_remove_from_tree(uint64_t start, uint64_t size,
  std::function<void(uint64_t, uint64_t, bool)> cb)
{
  uint64_t end = start + size;

  ceph_assert(size != 0);

  // range_tree is ordered by an overlap comparator (lhs.end <= rhs.start), so
  // every free run overlapping [start, end) compares equal to the key.
  // boost::intrusive's find() is implemented as lower_bound() followed by an
  // equality check, so it returns the leftmost overlapping run, which is where
  // the forward walk below must begin.
  // 从最左相交段开始，避免跳过窗口开头的空闲字节。
  auto rs = range_tree.find(range_t{ start, end },
    range_tree.key_comp());

  // 整个窗口不在主树时只报告一次缺口，混合实现还可查备用位图。
  if (rs == range_tree.end() || rs->start >= end) {
    cb(start, size, false);
    return;
  }

  do {

    // 当前节点可能被销毁，先保存后继供下一轮使用。
    auto next_rs = rs;
    ++next_rs;

    // 节点前的空洞没有从树中移除，回调用假值区分。
    if (start < rs->start) {
      cb(start, rs->start - start, false);
      // 推进到实际交集起点，避免将缺口算入新占用字节。
      start = rs->start;
    }
    // 取节点尾与窗口尾中较小者，保留窗口外的后缀。
    auto range_end = std::min(rs->end, end);
    // 先修改空闲索引，再把确实取出的交集报告给调用方。
    _process_range_removal(start, range_end, rs);
    cb(start, range_end - start, true);
    // 下轮从本次交集尾后继续，已报告区间不再重复处理。
    start = range_end;

    rs = next_rs;
  } while (rs != range_tree.end() && rs->start < end && start < end);
  // 最后一个相交段之后仍在窗口内的部分也是缺口。
  if (start < end) {
    cb(start, end - start, false);
  }
}

// 在一次持锁期间逐段尝试，累加本次实际分配的字节数。
int64_t AvlAllocator::_allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  uint64_t allocated = 0;
  // 只有尚有需求时才发起下一次连续段查找。
  while (allocated < want) {
    uint64_t offset, length;
    // 每轮目标同时受单段上限和剩余请求量限制。
    int r = _allocate(std::min(max_alloc_size, want - allocated),
      unit, hint, &offset, &length);
    // 后续失败时保留已从树中取走的前几段，回退由调用方决定。
    if (r < 0) {
      // Allocation failed.
      break;
    }
    // 按实际长度追加，单段可能因碎片而小于本轮目标。
    extents->emplace_back(offset, length);
    allocated += length;
  }
  // 一段都没取得才返回空间不足，正数也可能小于请求。
  return allocated ? allocated : -ENOSPC;
}

// 根据最大可用段和余量选择搜索方式，成功后立即从树中扣除。
int AvlAllocator::_allocate(
  uint64_t size,
  uint64_t unit,
  int64_t  hint,
  uint64_t *offset,
  uint64_t *length)
{
  uint64_t max_size = 0;
  // 长度树尾给出连续空间上限，空树保持零值。
  if (auto p = range_size_tree.rbegin(); p != range_size_tree.rend()) {
    max_size = p->end - p->start;
  }

  bool force_range_size_alloc = false;
  // 最大段不足时先判断能否至少交付一个请求单位。
  if (max_size < size) {
    // 即使所有碎片之和足够，没有一个完整单位也无法继续。
    if (max_size < unit) {
      return -ENOSPC;
    }
    // 将本轮目标缩到最大段容得下的整单位长度。
    size = p2align(max_size, unit);
    ceph_assert(size > 0);
    // 缩短后直接按长度查找，避免遍历大量更小的节点。
    force_range_size_alloc = true;
  }

  // 按当前树的空闲字节计算整数百分比，不含备用位图。
  const int free_pct = num_free * 100 / device_size;
  uint64_t start = 0;
  // If we're running low on space, find a range by size by looking up in the size
  // sorted tree (best-fit), instead of searching in the area pointed by cursor
  // 已缩短、最大段过小或整体余量偏低时跳过地址搜索。
  if (force_range_size_alloc ||
      max_size < range_size_alloc_threshold ||
      free_pct < range_size_alloc_free_pct) {
    start = -1ULL;
  } else {
    /*
     * Find the largest power of 2 block size that evenly divides the
     * requested size. This is used to try to allocate blocks with similar
     * alignment from the same area (i.e. same cursor bucket) but it does
     * not guarantee that other allocations sizes may exist in the same
     * region.
     */
    // 最低有效位决定游标组，例如 12 KiB 与 4 KiB 共用一组。
    uint64_t align = size & -size;
    ceph_assert(align != 0);
    // 显式提示只改变本次临时游标，负一才会读写实例的续搜槽。
    uint64_t dummy_cursor = (uint64_t)hint;
    uint64_t* cursor =
      hint == -1 ? &lbas[cbits(align) - 1] : &dummy_cursor;
    // 优先尝试附近地址，提示不保证成为最终起点。
    start = _pick_block_after(cursor, size, unit);
    dout(20) << __func__
             << std::hex << " first fit params: 0x" << start << "~" << size
             << std::dec << dendl;
  }
  // 主动跳过或顺序搜索失败都转入最佳适配路径。
  if (start == -1ULL) {
    do {
      // 从长度树取能满足当前目标的最短候选。
      start = _pick_block_fits(size, unit);
      dout(20) << __func__
               << std::hex << " best fit params: 0x" << start << "~" << size
               << std::dec << dendl;
      // 已找到可容纳的区间，无需再缩小本轮长度。
      if (start != uint64_t(-1ULL)) {
        break;
      }
      // try to collect smaller extents as we could fail to retrieve
      // that large block due to misaligned extents
      // 未命中时减半并向下对齐，低于一个单位即停止。
      size = p2align(size >> 1, unit);
    } while (size >= unit);
  }
  // 两种方式都未选出位置时不修改空闲树和输出参数。
  if (start == -1ULL) {
    return -ENOSPC;
  }
  dout(20) << __func__ << " allocated 0x" << std::hex
           << start << "~" << size
           << std::dec << dendl;
  // 持锁扣除选中范围，避免另一请求在返回前领到同一段。
  _remove_from_tree(start, size);

  // 只有成功才写出物理位置和本轮实际长度。
  *offset = start;
  *length = size;
  return 0;
}

// 精确占用指定窗口中尚空闲的部分，不改变已占用字节的归属。
int64_t AvlAllocator::claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // 空窗口无需校验地址或访问索引。
  if (length == 0) {
    return 0;
  }
  // 非空请求必须整块对齐且完全位于设备内。
  check_claim_range_args(offset, length);

  // 锁覆盖查找和摘除，避免检查后被并发分配抢走。
  std::lock_guard l(lock);
  return _claim_range(offset, length, extents);
}

// 将实际取走的空闲交集整理成长度字段可表示的物理段。
int64_t AvlAllocator::_claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // bluestore_pextent_t::length is 32 bit, so a longer run has to be reported
  // as several extents. Round down and align - the cap itself is not a
  // multiple of block_size.
  constexpr auto cap =
    std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
  // 取不超过字段上限的最大整块长度，保证拆分后的地址仍对齐。
  const uint64_t max_extent_len = p2align(uint64_t(cap), (uint64_t)block_size);

  uint64_t sum = 0;
  // 允许窗口含有多个空闲段以及任意数量的已占用缺口。
  _try_remove_from_tree(offset, length,
    [&](uint64_t o, uint64_t l, bool found){
      // 仅命中部分由本次调用接管，不能把缺口列入后续释放清单。
      if (found) {
        sum += l;
        // 每输出一个上限长度的段，就推进起点并扣减待输出字节。
        while (l > max_extent_len) {
          extents->emplace_back(o, max_extent_len);
          o += max_extent_len;
          l -= max_extent_len;
        }
        // 追加最后一段，恰好等于上限时也在这里输出。
        extents->emplace_back(o, l);
      }
  });
  // 返回新增占用总量，原本全部占用时返回零。
  return sum;
}

// 持锁按区间集合逐段归还，合并方式由实际分配器决定。
void AvlAllocator::_release(const release_set_t& release_set)
{
  for (auto p = release_set.begin(); p != release_set.end(); ++p) {
    const auto offset = p.get_start();
    const auto length = p.get_len();
    // 归还范围必须落在当前设备容量内。
    ceph_assert(offset + length <= uint64_t(device_size));
    ldout(cct, 20) << __func__ << std::hex
      << " 0x" << offset
      << "~" << length
      << std::dec << dendl;
    // 经虚入口插回，混合实现可先回收位图中相邻的空闲块。
    _add_to_tree(offset, length);
  }
}

// 混合分配回退时直接使用已取得的物理段向量。
void AvlAllocator::_release(const PExtentVector& release_set) {
  for (auto& e : release_set) {
    ldout(cct, 20) << __func__ << std::hex
      << " 0x" << e.offset
      << "~" << e.length
      << std::dec << dendl;
    // 重新插入每个实际领取的段，恢复对应空闲字节。
    _add_to_tree(e.offset, e.length);
  }
}

// 关闭时先脱开长度挂钩，再由地址树统一销毁共享节点。
void AvlAllocator::_shutdown()
{
  range_size_tree.clear();
  // 此处仅拆除索引，不把旧计数重置为新设备状态。
  range_tree.clear_and_dispose(dispose_rs{});
}

// 为独立树和混合树初始化相同的搜索策略及设备参数。
AvlAllocator::AvlAllocator(CephContext* cct,
                           int64_t device_size,
                           int64_t block_size,
                           uint64_t max_mem,
                           std::string_view name) :
  AllocatorBase(name, device_size, block_size),
  AllocatorPerf(cct, name),
  cct(cct),
  // 读取最佳适配的连续段阈值与空闲百分比阈值。
  range_size_alloc_threshold(
    cct->_conf.get_val<uint64_t>("bluestore_avl_alloc_bf_threshold")),
  range_size_alloc_free_pct(
    cct->_conf.get_val<uint64_t>("bluestore_avl_alloc_bf_free_pct")),
  // 首次适配分别限制检查次数和地址跨度。
  max_search_count(
    cct->_conf.get_val<uint64_t>("bluestore_avl_alloc_ff_max_search_count")),
  max_search_bytes(
    cct->_conf.get_val<Option::size_t>("bluestore_avl_alloc_ff_max_search_bytes")),
  // 预算按完整节点向下折算，结果为零时不限制节点数。
  range_count_cap(max_mem / sizeof(range_seg_t))
{
  ldout(cct, 10) << __func__ << " 0x" << std::hex << get_capacity() << "/"
                 << get_block_size() << std::dec << dendl;
}

// 独立实现传零预算，不会触发需要派生类接管的溢出。
AvlAllocator::AvlAllocator(CephContext* cct,
			   int64_t device_size,
			   int64_t block_size,
			   std::string_view name) :
  AvlAllocator(cct, device_size, block_size, 0 /* max_mem */, name)
{
  ldout(cct, 10) << __func__ << " 0x" << std::hex << get_capacity() << "/"
                 << get_block_size() << std::dec << dendl;
}

// 析构时即使调用者未提前关闭也会拆除节点。
AvlAllocator::~AvlAllocator()
{
  shutdown();
}

// 检查请求单位和单段上限后，在主锁内完成本次多段分配。
int64_t AvlAllocator::allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  ldout(cct, 10) << __func__ << std::hex
                 << " 0x" << want
                 << "/" << unit
                 << "," << max_alloc_size
                 << "," << hint
                 << std::dec << dendl;
  // 位运算对齐要求单位是二次幂，需求总量也必须能按单位整分。
  ceph_assert(std::has_single_bit(unit));
  ceph_assert(want % unit == 0);

  // 零上限表示调用者允许整笔请求合成一段。
  if (max_alloc_size == 0) {
    max_alloc_size = want;
  }
  // 物理段长度字段有限，过大的单段上限按基础块向下取整。
  if (constexpr auto cap = std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
      max_alloc_size >= cap) {
    max_alloc_size = p2align(uint64_t(cap), (uint64_t)block_size);
  }
  auto lock_wait_start = mono_clock::now();

  // 从查找首段到扣除末段都排斥并发分配、归还和精确占用。
  std::lock_guard l(lock);

  auto lock_acquired = mono_clock::now();

  // 原样保留短分配结果，让上层判断是否需要归还已取区间。
  auto ret = _allocate(want, unit, max_alloc_size, hint, extents);

  logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
  logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);

  return ret;
}

// 一次持锁完成整批插入，避免分配线程在相邻段合并间隙取走其中一段。
void AvlAllocator::release(const release_set_t& release_set) {
  std::lock_guard l(lock);
  _release(release_set);
}

// 与双树更新共用互斥锁，读者不会看到撤账后尚未重插的瞬间值。
uint64_t AvlAllocator::get_free()
{
  std::lock_guard l(lock);
  return num_free;
}

// 锁内同时读取段数和字节数，使分子分母来自同一布局。
double AvlAllocator::get_fragmentation()
{
  std::lock_guard l(lock);
  return _get_fragmentation();
}

void AvlAllocator::dump()
{
  std::lock_guard l(lock);
  _dump();
}

void AvlAllocator::_dump() const
{
  ldout(cct, 0) << __func__ << " range_tree: " << dendl;
  for (auto& rs : range_tree) {
    ldout(cct, 0) << std::hex
      << "0x" << rs.start << "~" << rs.end
      << std::dec
      << dendl;
  }
  ldout(cct, 0) << __func__ << " range_size_tree: " << dendl;
  for (auto& rs : range_size_tree) {
    ldout(cct, 0) << std::hex
      << "0x" << rs.start << "~" << rs.end
      << std::dec
      << dendl;
  }
}

// 全量遍历持锁执行回调，访问者不能再进入需要同一把锁的方法。
void AvlAllocator::foreach(
  std::function<void(uint64_t offset, uint64_t length)> notify)
{
  std::lock_guard l(lock);
  _foreach(notify);
}

// 已持锁的调用者只遍历地址树，避免重复报告长度树中的同一节点。
void AvlAllocator::_foreach(
  std::function<void(uint64_t offset, uint64_t length)> notify) const
{
  for (auto& rs : range_tree) {
    // 将尾后偏移换算成回调要求的字节长度。
    notify(rs.start, rs.end - rs.start);
  }
}

// 返回一批按地址排序的窗口交集，批间仅传递数值游标。
uint64_t AvlAllocator::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t* out)
{
  // 空窗口可以直接结束，反向窗口属于调用错误。
  ceph_assert(range_begin <= range_end);
  // Empty window: nothing to enumerate, already fully covered.
  if (range_begin == range_end) {
    return range_end;
  }

  // 在同一临界区内定位、复制和计算续扫位置，解锁后不保留迭代器。
  std::lock_guard l(lock);
  // 依据节点右端查找可能覆盖窗口左界的首个候选。
  auto it = range_tree.lower_bound(range_t{range_begin, range_begin},
				   range_tree.key_comp());
  // An extent starting before range_begin may still straddle it; step back
  // one to include it so its left edge can be clipped by the lo= max() below.
  if (it != range_tree.begin()) {
    auto prev = std::prev(it);
    // 仅当前驱确实伸入窗口时才允许回退，端点相接不算交集。
    if (prev->end > range_begin) {
      it = prev;
    }
  }
  size_t n = 0;
  // 无符号减一把正上限转换成最后一个允许的下标，零则回绕为不限量。
  max_count--;  // if 0, wraps to SIZE_MAX so n <= max_count is always true (unbounded)
  // 同时受树尾、右边界和本批数量限制，已有输出不计入本批。
  while (it != range_tree.end() && it->start < range_end &&
         (n <= max_count)) {
    // 两端分别裁剪，保证跨越窗口的长段只输出窗口内字节。
    uint64_t lo = std::max(it->start, range_begin);
    uint64_t hi = std::min(it->end, range_end);
    out->emplace_back(lo, hi - lo);
    ++it;
    ++n;
  }
  // 已无窗口内的后继时直接返回终点，避免多取一批。
  if (it == range_tree.end() || it->start >= range_end) {
    // Window fully enumerated.
    return range_end;
  }
  // Stopped on the count cap: resume from the next, not-yet-emitted extent.
  // 额度用完时以未输出段的起点续扫，期间新释放的更低地址可能被略过。
  return it->start;
}

// 初始化时把已知空闲范围合并进当前索引。
void AvlAllocator::init_add_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << std::hex
                 << " 0x" << offset
                 << "~" << length
                 << std::dec << dendl;
  // 零长度无需建节点，非空区间与正常归还共用锁和边界约束。
  if (!length)
    return;
  std::lock_guard l(lock);
  ceph_assert(offset + length <= uint64_t(device_size));
  // 复用归还时的邻段合并及混合溢出策略。
  _add_to_tree(offset, length);
}

// 从已导入的空闲图中扣掉预留或已使用的范围。
void AvlAllocator::init_rm_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << std::hex
                 << " 0x" << offset
                 << "~" << length
                 << std::dec << dendl;
  // 空区间可直接跳过，非空区间在锁内核对设备上界。
  if (!length)
    return;
  std::lock_guard l(lock);
  ceph_assert(offset + length <= uint64_t(device_size));
  // 严格移除要求整段可用，不能用它试探部分已占用的窗口。
  _remove_from_tree(offset, length);
}

// 排斥仍在访问两棵树的操作后拆除索引。
void AvlAllocator::shutdown()
{
  std::lock_guard l(lock);
  _shutdown();
}
